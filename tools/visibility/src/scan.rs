//! A second parse of the source files of a crate. After macro expansion, the
//! driver cannot see the `keep_visibility` attributes, the code that `cfg`
//! removes, the code in doc comments, or the bodies of `macro_rules!` macros.
//! This parse finds them.

use std::collections::BTreeSet;

use rustc_ast::token::{self, Delimiter};
use rustc_ast::tokenstream::{TokenStream, TokenTree};
use rustc_ast::visit::{AssocCtxt, Visitor};
use rustc_ast::{self as ast};
use rustc_data_structures::fx::FxHashMap;
use rustc_hir::def_id::LOCAL_CRATE;
use rustc_middle::ty::TyCtxt;
use rustc_parse::parser::{ExpTokenPair, TokenType};
use rustc_session::config::Cfg;
use rustc_span::source_map::SourceMap;
use rustc_span::{kw, sym, BytePos, FileName, Span};

use crate::names::{add_names, doctest_code};

/// What the parse finds.
#[derive(Default)]
pub(crate) struct Scan {
    /// The span of each `keep_visibility` attribute, by the start of the
    /// `pub...` of its item. A private field has no `pub...`, so the start of
    /// the field is the key.
    pub(crate) markers: FxHashMap<BytePos, Span>,
    /// The names in code that `cfg` removes, with and without `cfg(test)`.
    pub(crate) unseen: BTreeSet<String>,
    /// The names in code that other crates compile: the doctests and the
    /// exported macros.
    pub(crate) external: BTreeSet<String>,
}

/// Parses the source files of the crate again. `library` is false for a crate
/// that other crates cannot use.
pub(crate) fn scan(tcx: TyCtxt<'_>, library: bool) -> Scan {
    let source_map = tcx.sess.source_map();
    let files: Vec<_> = source_map
        .files()
        .iter()
        .filter(|file| file.cnum == LOCAL_CRATE)
        .cloned()
        .collect();
    let mut scanner = Scanner {
        source_map,
        config: &tcx.sess.psess.config,
        library,
        scan: Scan::default(),
    };
    for file in files {
        let FileName::Real(name) = &file.name else {
            continue;
        };
        let Some(path) = name.local_path() else {
            continue;
        };
        if path.extension().is_none_or(|extension| extension != "rs") {
            continue;
        }
        let mut parser = match rustc_parse::new_parser_from_file(&tcx.sess.psess, path, None) {
            Ok(parser) => parser,
            Err(diags) => {
                diags.into_iter().for_each(|diag| diag.cancel());
                continue;
            }
        };
        let eof = ExpTokenPair {
            tok: &token::TokenKind::Eof,
            token_type: TokenType::Eof,
        };
        match parser.parse_mod(eof) {
            Ok((attrs, items, _)) => {
                scanner.add_doctests(&attrs);
                // `#![cfg(..)]` at the start of a module file removes the
                // module.
                if scanner.is_removed(&attrs) {
                    if let Some(src) = &file.src {
                        add_names(src, &mut scanner.scan.unseen);
                    }
                    continue;
                }
                items.iter().for_each(|item| scanner.visit_item(item));
            }
            Err(diag) => diag.cancel(),
        }
    }
    scanner.scan
}

struct Scanner<'a> {
    source_map: &'a SourceMap,
    /// The `cfg` options of the build.
    config: &'a Cfg,
    library: bool,
    scan: Scan,
}

impl<'ast> Visitor<'ast> for Scanner<'_> {
    fn visit_item(&mut self, item: &'ast ast::Item) {
        self.add_doctests(&item.attrs);
        if self.skip(&item.attrs, item.span) {
            return;
        }
        if let ast::ItemKind::MacroDef(.., def) = &item.kind {
            self.check_tokens(&def.body.tokens, item.span);
            // Other crates can expand the macro, so its paths can name the
            // items that other crates reach.
            let exported = item
                .attrs
                .iter()
                .any(|attr| attr.has_name(sym::macro_export));
            if self.library && def.macro_rules && exported {
                if let Ok(code) = self.source_map.span_to_snippet(item.span) {
                    add_names(&code, &mut self.scan.external);
                }
            }
        }
        self.add_marker(&item.attrs, &item.vis);
        rustc_ast::visit::walk_item(self, item);
    }

    fn visit_assoc_item(&mut self, item: &'ast ast::AssocItem, ctxt: AssocCtxt) {
        self.add_doctests(&item.attrs);
        if self.skip(&item.attrs, item.span) {
            return;
        }
        self.add_marker(&item.attrs, &item.vis);
        rustc_ast::visit::walk_assoc_item(self, item, ctxt);
    }

    fn visit_foreign_item(&mut self, item: &'ast ast::ForeignItem) {
        self.add_doctests(&item.attrs);
        if self.skip(&item.attrs, item.span) {
            return;
        }
        self.add_marker(&item.attrs, &item.vis);
        rustc_ast::visit::walk_item(self, item);
    }

    fn visit_field_def(&mut self, field: &'ast ast::FieldDef) {
        self.add_doctests(&field.attrs);
        if self.skip(&field.attrs, field.span) {
            return;
        }
        self.add_marker(&field.attrs, &field.vis);
        rustc_ast::visit::walk_field_def(self, field);
    }

    fn visit_variant(&mut self, variant: &'ast ast::Variant) {
        self.add_doctests(&variant.attrs);
        if self.skip(&variant.attrs, variant.span) {
            return;
        }
        rustc_ast::visit::walk_variant(self, variant);
    }

    fn visit_stmt(&mut self, stmt: &'ast ast::Stmt) {
        if let ast::StmtKind::MacCall(mac) = &stmt.kind {
            if self.skip(&mac.attrs, stmt.span) {
                return;
            }
        }
        rustc_ast::visit::walk_stmt(self, stmt);
    }

    fn visit_local(&mut self, local: &'ast ast::Local) {
        if !self.skip(&local.attrs, local.span) {
            rustc_ast::visit::walk_local(self, local);
        }
    }

    fn visit_expr(&mut self, expr: &'ast ast::Expr) {
        if !self.skip(&expr.attrs, expr.span) {
            rustc_ast::visit::walk_expr(self, expr);
        }
    }

    fn visit_arm(&mut self, arm: &'ast ast::Arm) {
        if !self.skip(&arm.attrs, arm.span) {
            rustc_ast::visit::walk_arm(self, arm);
        }
    }

    fn visit_expr_field(&mut self, field: &'ast ast::ExprField) {
        if !self.skip(&field.attrs, field.span) {
            rustc_ast::visit::walk_expr_field(self, field);
        }
    }

    fn visit_pat_field(&mut self, field: &'ast ast::PatField) {
        if !self.skip(&field.attrs, field.span) {
            rustc_ast::visit::walk_pat_field(self, field);
        }
    }

    fn visit_param(&mut self, param: &'ast ast::Param) {
        if !self.skip(&param.attrs, param.span) {
            rustc_ast::visit::walk_param(self, param);
        }
    }

    fn visit_mac_call(&mut self, mac: &'ast ast::MacCall) {
        self.check_tokens(&mac.args.tokens, mac.span());
        rustc_ast::visit::walk_mac(self, mac);
    }
}

impl Scanner<'_> {
    /// Adds the names in the code of the doc comments in `attrs`.
    fn add_doctests(&mut self, attrs: &[ast::Attribute]) {
        if !self.library {
            return;
        }
        let doc: Vec<String> = attrs
            .iter()
            .filter_map(|attr| attr.doc_str())
            .map(|doc| doc.to_string())
            .collect();
        if !doc.is_empty() {
            add_names(&doctest_code(&doc.join("\n")), &mut self.scan.external);
        }
    }

    /// Returns true if `cfg` removes the node in all builds. Then the names in
    /// the node are unseen, and the scan skips the node.
    fn skip(&mut self, attrs: &[ast::Attribute], span: Span) -> bool {
        let removed = self.is_removed(attrs);
        if removed {
            self.add_unseen(span);
        }
        removed
    }

    fn is_removed(&self, attrs: &[ast::Attribute]) -> bool {
        attrs.iter().any(|attr| {
            let ast::AttrKind::Normal(normal) = &attr.kind else {
                return false;
            };
            let ast::AttrArgs::Delimited(args) = &normal.item.args else {
                return false;
            };
            normal.item.path == sym::cfg && !self.may_hold(&args.tokens)
        })
    }

    /// The tool cannot know which tokens of a macro call or of a macro
    /// definition a `cfg` attribute removes. Thus if it removes some code,
    /// all names in the tokens are unseen.
    fn check_tokens(&mut self, tokens: &TokenStream, span: Span) {
        if self.has_removed_code(tokens) {
            self.add_unseen(span);
        }
    }

    fn add_unseen(&mut self, span: Span) {
        if let Ok(code) = self.source_map.span_to_snippet(span) {
            add_names(&code, &mut self.scan.unseen);
        }
    }

    /// Returns true if the tokens have a `cfg` attribute that removes code in
    /// all builds.
    fn has_removed_code(&self, tokens: &TokenStream) -> bool {
        let trees: Vec<&TokenTree> = tokens.iter().collect();
        trees.iter().enumerate().any(|(i, tree)| {
            let TokenTree::Delimited(_, _, delimiter, inner) = tree else {
                return false;
            };
            let is_attribute = *delimiter == Delimiter::Bracket
                && match trees[..i] {
                    [.., TokenTree::Token(pound, _), TokenTree::Token(bang, _)]
                        if bang.kind == token::Bang =>
                    {
                        pound.kind == token::Pound
                    }
                    [.., TokenTree::Token(pound, _)] => pound.kind == token::Pound,
                    _ => false,
                };
            if is_attribute {
                let attr: Vec<&TokenTree> = inner.iter().collect();
                if let [TokenTree::Token(name, _), TokenTree::Delimited(_, _, Delimiter::Parenthesis, predicate)] =
                    attr[..]
                {
                    if name.is_ident_named(sym::cfg) && !self.may_hold(predicate) {
                        return true;
                    }
                }
            }
            self.has_removed_code(inner)
        })
    }

    /// Returns true if a build of the tool compiles the code under
    /// `cfg(<predicate>)`. The tool compiles the crates with and without
    /// `cfg(test)`.
    fn may_hold(&self, predicate: &TokenStream) -> bool {
        let [predicate] = &split_commas(predicate)[..] else {
            return false;
        };
        [false, true]
            .into_iter()
            .any(|test| self.eval(predicate, test) == Some(true))
    }

    /// Evaluates a `cfg` predicate. `None` if the tool cannot evaluate it, for
    /// example a predicate with a macro variable.
    fn eval(&self, predicate: &[&TokenTree], test: bool) -> Option<bool> {
        let (&first, rest) = predicate.split_first()?;
        let TokenTree::Token(first, _) = first else {
            return None;
        };
        let (name, _) = first.ident()?;
        let name = name.name;
        match rest {
            [] if name == sym::test => Some(test),
            [] if name == kw::True => Some(true),
            [] if name == kw::False => Some(false),
            [] => Some(self.config.contains(&(name, None))),
            [TokenTree::Token(eq, _), TokenTree::Token(value, _)] if eq.kind == token::Eq => {
                let token::Literal(value) = value.kind else {
                    return None;
                };
                Some(self.config.contains(&(name, Some(value.symbol))))
            }
            [TokenTree::Delimited(_, _, Delimiter::Parenthesis, args)] => {
                let values: Vec<Option<bool>> = split_commas(args)
                    .iter()
                    .map(|arg| self.eval(arg, test))
                    .collect();
                match name {
                    sym::all if values.contains(&Some(false)) => Some(false),
                    sym::any if values.contains(&Some(true)) => Some(true),
                    sym::all | sym::any if values.contains(&None) => None,
                    sym::all => Some(true),
                    sym::any => Some(false),
                    sym::not => match values[..] {
                        [value] => value.map(|value| !value),
                        _ => None,
                    },
                    _ => None,
                }
            }
            _ => None,
        }
    }

    /// The attribute macros accept `keep_visibility` on a private field, but
    /// not on other private items.
    fn add_marker(&mut self, attrs: &[ast::Attribute], vis: &ast::Visibility) {
        let marker = attrs.iter().find(|attr| match &attr.kind {
            ast::AttrKind::Normal(normal) => normal
                .item
                .path
                .segments
                .last()
                .is_some_and(|s| s.ident.name.as_str() == "keep_visibility"),
            ast::AttrKind::DocComment(..) => false,
        });
        if let Some(attr) = marker {
            self.scan.markers.insert(vis.span.lo(), attr.span);
        }
    }
}

/// Splits the tokens at the commas that are not in a group.
fn split_commas(tokens: &TokenStream) -> Vec<Vec<&TokenTree>> {
    let mut parts = vec![Vec::new()];
    for tree in tokens.iter() {
        match tree {
            TokenTree::Token(token, _) if token.kind == token::Comma => parts.push(Vec::new()),
            tree => parts.last_mut().expect("one part or more").push(tree),
        }
    }
    // A comma at the end gives an empty part.
    if parts.last().is_some_and(Vec::is_empty) {
        parts.pop();
    }
    parts
}
