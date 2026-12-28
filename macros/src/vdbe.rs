//! The parser and the code generator of the `vdbe!` and `vdbe_expr!` macros.
//!
//! The macros read a small language for VDBE code and generate Rust code
//! that builds the tree of `turso_core::translate::code`. They do not emit
//! instructions. The tree is lowered to instructions later, when the
//! caller has put all the pieces of a program together.
//!
//! The grammar:
//!
//! ```text
//! code   := stmt*
//! stmt   := "let" name "=" expr ";"
//!         | "for" name "in" rust "{" code "}"
//!         | "if" expr "{" code "}" [ "else" "{" code "}" ]
//!         | "if" "let" rust_pattern "=" rust_expr "{" code "}"
//!               [ "else" "{" code "}" ]
//!         | "continue" ";"
//!         | "break" ";"
//!         | "delete" name ";"
//!         | "insert" "into" rust "values" "(" exprs ")" ";"
//!         | "update" name "to" "(" exprs ")" [ "uncounted" ] ";"
//!         | rust ";"
//! exprs  := expr ( "," expr )*
//! expr   := and ( "||" and )*
//! and    := cmp ( "&&" cmp )*
//! cmp    := atom [ ( "==" | "!=" | "<" | "<=" | ">" | ">=" ) atom ]
//! atom   := name "[" integer "]" | string | integer | "null"
//!         | "count" "(" rust ")" | "cast" "(" expr "as" affinity ")"
//!         | rust | "(" expr ")"
//! rust   := "&"* path ( "." member | "(" rust_args ")" )*
//! ```
//!
//! A `rust` is a Rust expression that is a path with field reads and
//! calls, such as `table_name`, `index.name.as_str()` or `f(row, 1)`. It
//! gives a cursor after `in`, a value in an expression, and a `Code` as a
//! statement. A variable of the language is a Rust local too, so the name
//! of a variable is also a `rust`.
//!
//! `insert` adds a row with a new rowid to the table of a cursor. `update`
//! stores new column values in the current row of a loop, and
//! `uncounted` keeps the write out of `changes()` and `total_changes()`.
//! `count` is the number of rows of the table of a cursor.
//!
//! `if let` is a Rust `if let`. Rust decides which block the code gets
//! when it builds the tree, and the program has no branch for it.

use proc_macro2::TokenStream;
use quote::{quote, ToTokens};
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::{braced, bracketed, parenthesized, token, Ident, LitInt, LitStr, Token};

mod kw {
    syn::custom_keyword!(delete);
    syn::custom_keyword!(insert);
    syn::custom_keyword!(into);
    syn::custom_keyword!(values);
    syn::custom_keyword!(update);
    syn::custom_keyword!(to);
    syn::custom_keyword!(uncounted);
    syn::custom_keyword!(null);
    syn::custom_keyword!(count);
    syn::custom_keyword!(cast);
}

/// Expands `vdbe! { code }` to a Rust expression of type `Code`.
pub(crate) fn expand_code(input: TokenStream) -> TokenStream {
    match syn::parse2::<Block>(input) {
        Ok(block) => block.generate(None),
        Err(err) => err.to_compile_error(),
    }
}

/// The path of the module that holds the tree types.
fn tree() -> TokenStream {
    quote!(crate::translate::code)
}

/// A sequence of statements.
struct Block(Vec<Stmt>);

impl Parse for Block {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let mut stmts = Vec::new();
        while !input.is_empty() {
            stmts.push(input.parse()?);
        }
        Ok(Self(stmts))
    }
}

impl Block {
    /// Parses a block that is in braces.
    fn parse_braced(input: ParseStream) -> syn::Result<Self> {
        let content;
        braced!(content in input);
        content.parse()
    }

    /// Parses `else { code }` when it is there.
    fn parse_else(input: ParseStream) -> syn::Result<Option<Self>> {
        if input.peek(Token![else]) {
            input.parse::<Token![else]>()?;
            Ok(Some(Self::parse_braced(input)?))
        } else {
            Ok(None)
        }
    }

    /// Generates a Rust block that builds the `Code` of the statements.
    ///
    /// Each variable of the language is also a Rust local of type `Var`
    /// with the same name, from the place that declares it to the end of
    /// its block. The code can thus give the variable to a Rust function.
    /// `loop_row` is the row variable of the `for` loop that owns this
    /// block.
    fn generate(&self, loop_row: Option<&Ident>) -> TokenStream {
        let row_handle = loop_row.map(var_handle);
        let stmts = self.0.iter().map(Stmt::generate);
        let tree = tree();
        quote! {{
            let mut __code = #tree::Code::new();
            #row_handle
            #(#stmts)*
            __code
        }}
    }
}

/// Generates the Rust local that is the handle of the variable `name`.
fn var_handle(name: &Ident) -> TokenStream {
    let text = name.to_string();
    let tree = tree();
    quote! {
        #[allow(unused_variables)]
        let #name = #tree::Var(#text);
    }
}

enum Stmt {
    Let {
        name: Ident,
        value: Expr,
    },
    For {
        row: Ident,
        cursor: RustValue,
        body: Block,
    },
    If {
        cond: Expr,
        then: Block,
        otherwise: Option<Block>,
    },
    Continue,
    Break,
    Delete {
        row: Ident,
    },
    Insert {
        cursor: RustValue,
        values: Vec<Expr>,
    },
    Update {
        row: Ident,
        values: Vec<Expr>,
        uncounted: bool,
    },
    /// A Rust `if let` that selects a block when the tree is built.
    IfLet {
        pattern: Box<syn::Pat>,
        value: Box<syn::Expr>,
        then: Block,
        otherwise: Option<Block>,
    },
    /// A Rust expression that gives a `Code`.
    Rust(RustValue),
}

impl Parse for Stmt {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        if input.peek(Token![let]) {
            input.parse::<Token![let]>()?;
            let name = input.parse()?;
            input.parse::<Token![=]>()?;
            let value = input.parse()?;
            input.parse::<Token![;]>()?;
            Ok(Self::Let { name, value })
        } else if input.peek(Token![for]) {
            input.parse::<Token![for]>()?;
            let row = input.parse()?;
            input.parse::<Token![in]>()?;
            let cursor = input.parse()?;
            let body = Block::parse_braced(input)?;
            Ok(Self::For { row, cursor, body })
        } else if input.peek(Token![if]) {
            input.parse::<Token![if]>()?;
            if input.peek(Token![let]) {
                input.parse::<Token![let]>()?;
                let pattern = Box::new(input.call(syn::Pat::parse_multi_with_leading_vert)?);
                input.parse::<Token![=]>()?;
                let value = Box::new(input.call(syn::Expr::parse_without_eager_brace)?);
                let then = Block::parse_braced(input)?;
                let otherwise = Block::parse_else(input)?;
                return Ok(Self::IfLet {
                    pattern,
                    value,
                    then,
                    otherwise,
                });
            }
            let cond = input.parse()?;
            let then = Block::parse_braced(input)?;
            let otherwise = Block::parse_else(input)?;
            Ok(Self::If {
                cond,
                then,
                otherwise,
            })
        } else if input.peek(Token![continue]) {
            input.parse::<Token![continue]>()?;
            input.parse::<Token![;]>()?;
            Ok(Self::Continue)
        } else if input.peek(Token![break]) {
            input.parse::<Token![break]>()?;
            input.parse::<Token![;]>()?;
            Ok(Self::Break)
        } else if input.peek(kw::delete) && input.peek2(Ident) {
            input.parse::<kw::delete>()?;
            let row = input.parse()?;
            input.parse::<Token![;]>()?;
            Ok(Self::Delete { row })
        } else if input.peek(kw::insert) && input.peek2(kw::into) {
            input.parse::<kw::insert>()?;
            input.parse::<kw::into>()?;
            let cursor = input.parse()?;
            input.parse::<kw::values>()?;
            let values = Expr::parse_list(input)?;
            input.parse::<Token![;]>()?;
            Ok(Self::Insert { cursor, values })
        } else if input.peek(kw::update) && input.peek2(Ident) && input.peek3(kw::to) {
            input.parse::<kw::update>()?;
            let row = input.parse()?;
            input.parse::<kw::to>()?;
            let values = Expr::parse_list(input)?;
            let uncounted = input.peek(kw::uncounted);
            if uncounted {
                input.parse::<kw::uncounted>()?;
            }
            input.parse::<Token![;]>()?;
            Ok(Self::Update {
                row,
                values,
                uncounted,
            })
        } else if RustValue::starts(input) {
            let value = input.parse()?;
            input.parse::<Token![;]>()?;
            Ok(Self::Rust(value))
        } else {
            Err(input.error(
                "expected a statement: `let`, `for`, `if`, `continue`, `break`, `delete`, `insert`, `update` or a Rust expression that gives a `Code`",
            ))
        }
    }
}

impl Stmt {
    /// Generates Rust statements that add this statement to `__code`.
    fn generate(&self) -> TokenStream {
        let tree = tree();
        match self {
            Self::Let { name, value } => {
                let text = name.to_string();
                let value = value.generate();
                let handle = var_handle(name);
                quote! {
                    __code.push(#tree::Stmt::Let { name: #text, value: #value });
                    #handle
                }
            }
            Self::For { row, cursor, body } => {
                let text = row.to_string();
                let body = body.generate(Some(row));
                quote! {
                    __code.push(#tree::Stmt::Scan {
                        row: #text,
                        source: #tree::ScanSource::from(#cursor),
                        body: #body,
                    });
                }
            }
            Self::If {
                cond,
                then,
                otherwise,
            } => {
                let cond = cond.generate();
                let then = then.generate(None);
                let otherwise = match otherwise {
                    Some(block) => {
                        let block = block.generate(None);
                        quote!(Some(#block))
                    }
                    None => quote!(None),
                };
                quote! {
                    __code.push(#tree::Stmt::If {
                        cond: #cond,
                        then: #then,
                        otherwise: #otherwise,
                    });
                }
            }
            Self::Continue => quote!(__code.push(#tree::Stmt::Continue);),
            Self::Break => quote!(__code.push(#tree::Stmt::Break);),
            Self::Delete { row } => {
                quote!(__code.push(#tree::Stmt::Delete { row: #tree::Var::name(#row) });)
            }
            Self::Insert { cursor, values } => {
                let values = values.iter().map(Expr::generate);
                quote! {
                    __code.push(#tree::Stmt::Insert {
                        cursor: #cursor,
                        values: ::std::vec![#(#values),*],
                    });
                }
            }
            Self::Update {
                row,
                values,
                uncounted,
            } => {
                let values = values.iter().map(Expr::generate);
                quote! {
                    __code.push(#tree::Stmt::Update {
                        row: #tree::Var::name(#row),
                        values: ::std::vec![#(#values),*],
                        counted: !#uncounted,
                    });
                }
            }
            Self::IfLet {
                pattern,
                value,
                then,
                otherwise,
            } => {
                let then = then.generate(None);
                let otherwise = otherwise.as_ref().map(|block| {
                    let block = block.generate(None);
                    quote!(else { __code.push(#tree::Stmt::Block(#block)); })
                });
                quote! {
                    if let #pattern = #value {
                        __code.push(#tree::Stmt::Block(#then));
                    } #otherwise
                }
            }
            Self::Rust(value) => quote! {
                __code.push(#tree::Stmt::Block(#tree::Code::from(#value)));
            },
        }
    }
}

/// A Rust expression that is a path with field reads and calls. It can
/// stand before `{`, `==` and the other tokens of the language, because it
/// does not contain them outside the parentheses of a call.
struct RustValue(TokenStream);

impl RustValue {
    /// Returns true when the next tokens can start a [RustValue].
    fn starts(input: ParseStream) -> bool {
        input.peek(Token![&]) || input.peek(Ident) || input.peek(Token![::])
    }
}

impl Parse for RustValue {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let mut tokens = TokenStream::new();
        while input.peek(Token![&]) {
            input.parse::<Token![&]>()?.to_tokens(&mut tokens);
        }
        input
            .call(syn::Path::parse_mod_style)?
            .to_tokens(&mut tokens);
        loop {
            if input.peek(Token![.]) {
                input.parse::<Token![.]>()?.to_tokens(&mut tokens);
                input.parse::<syn::Member>()?.to_tokens(&mut tokens);
            } else if input.peek(token::Paren) {
                input.parse::<proc_macro2::Group>()?.to_tokens(&mut tokens);
            } else {
                return Ok(Self(tokens));
            }
        }
    }
}

impl ToTokens for RustValue {
    fn to_tokens(&self, tokens: &mut TokenStream) {
        self.0.to_tokens(tokens);
    }
}

enum Expr {
    Column { row: Ident, index: LitInt },
    Text(LitStr),
    Integer(LitInt),
    Null,
    Count(RustValue),
    Cast(Box<Expr>, Ident),
    Rust(RustValue),
    Binary(Box<Expr>, BinaryOp, Box<Expr>),
}

#[derive(Clone, Copy)]
enum BinaryOp {
    Or,
    And,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl Parse for Expr {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let mut lhs = Self::parse_and(input)?;
        while input.peek(Token![||]) {
            input.parse::<Token![||]>()?;
            let rhs = Self::parse_and(input)?;
            lhs = Self::Binary(Box::new(lhs), BinaryOp::Or, Box::new(rhs));
        }
        Ok(lhs)
    }
}

impl Expr {
    /// Parses `( expr, expr, .. )`.
    fn parse_list(input: ParseStream) -> syn::Result<Vec<Self>> {
        let content;
        parenthesized!(content in input);
        let exprs = Punctuated::<Self, Token![,]>::parse_terminated(&content)?;
        Ok(exprs.into_iter().collect())
    }

    fn parse_and(input: ParseStream) -> syn::Result<Self> {
        let mut lhs = Self::parse_comparison(input)?;
        while input.peek(Token![&&]) {
            input.parse::<Token![&&]>()?;
            let rhs = Self::parse_comparison(input)?;
            lhs = Self::Binary(Box::new(lhs), BinaryOp::And, Box::new(rhs));
        }
        Ok(lhs)
    }

    fn parse_comparison(input: ParseStream) -> syn::Result<Self> {
        let lhs = Self::parse_atom(input)?;
        // `<=` and `>=` come before `<` and `>`, which are their prefixes.
        let op = if input.peek(Token![==]) {
            input.parse::<Token![==]>()?;
            BinaryOp::Eq
        } else if input.peek(Token![!=]) {
            input.parse::<Token![!=]>()?;
            BinaryOp::Ne
        } else if input.peek(Token![<=]) {
            input.parse::<Token![<=]>()?;
            BinaryOp::Le
        } else if input.peek(Token![>=]) {
            input.parse::<Token![>=]>()?;
            BinaryOp::Ge
        } else if input.peek(Token![<]) {
            input.parse::<Token![<]>()?;
            BinaryOp::Lt
        } else if input.peek(Token![>]) {
            input.parse::<Token![>]>()?;
            BinaryOp::Gt
        } else {
            return Ok(lhs);
        };
        let rhs = Self::parse_atom(input)?;
        Ok(Self::Binary(Box::new(lhs), op, Box::new(rhs)))
    }

    fn parse_atom(input: ParseStream) -> syn::Result<Self> {
        if input.peek(token::Paren) {
            let content;
            parenthesized!(content in input);
            content.parse()
        } else if input.peek(LitStr) {
            Ok(Self::Text(input.parse()?))
        } else if input.peek(LitInt) {
            Ok(Self::Integer(input.parse()?))
        } else if input.peek(Ident) && input.peek2(token::Bracket) {
            let row = input.parse()?;
            let content;
            bracketed!(content in input);
            let index = content.parse()?;
            Ok(Self::Column { row, index })
        } else if input.peek(kw::null) {
            input.parse::<kw::null>()?;
            Ok(Self::Null)
        } else if input.peek(kw::count) && input.peek2(token::Paren) {
            input.parse::<kw::count>()?;
            let content;
            parenthesized!(content in input);
            Ok(Self::Count(content.parse()?))
        } else if input.peek(kw::cast) && input.peek2(token::Paren) {
            input.parse::<kw::cast>()?;
            let content;
            parenthesized!(content in input);
            let value = content.parse()?;
            content.parse::<Token![as]>()?;
            let affinity = content.parse()?;
            Ok(Self::Cast(Box::new(value), affinity))
        } else if RustValue::starts(input) {
            Ok(Self::Rust(input.parse()?))
        } else {
            Err(input.error("expected a column, a literal or a Rust expression"))
        }
    }

    /// Generates a Rust expression of type `Expr`.
    fn generate(&self) -> TokenStream {
        let tree = tree();
        match self {
            Self::Column { row, index } => {
                quote!(#tree::Expr::Column { row: #tree::Var::name(#row), index: #index })
            }
            Self::Text(text) => quote!(#tree::Expr::Text(::std::string::String::from(#text))),
            Self::Integer(value) => quote!(#tree::Expr::Integer(#value)),
            Self::Null => quote!(#tree::Expr::Null),
            Self::Count(cursor) => quote!(#tree::Expr::Count(#cursor)),
            Self::Cast(value, affinity) => {
                let value = value.generate();
                let variant = match affinity.to_string().as_str() {
                    "text" => quote!(Text),
                    "integer" => quote!(Integer),
                    "real" => quote!(Real),
                    "numeric" => quote!(Numeric),
                    "blob" => quote!(Blob),
                    _ => {
                        return syn::Error::new(
                            affinity.span(),
                            "expected `text`, `integer`, `real`, `numeric` or `blob`",
                        )
                        .to_compile_error()
                    }
                };
                quote! {
                    #tree::Expr::Cast(
                        ::std::boxed::Box::new(#value),
                        crate::vdbe::affinity::Affinity::#variant,
                    )
                }
            }
            Self::Rust(value) => quote!(#tree::Expr::from(#value)),
            Self::Binary(lhs, op, rhs) => {
                let lhs = lhs.generate();
                let rhs = rhs.generate();
                let args = quote!(::std::boxed::Box::new(#lhs), ::std::boxed::Box::new(#rhs));
                let compare =
                    |op: TokenStream| quote!(#tree::Expr::Compare(#tree::CompareOp::#op, #args));
                match op {
                    BinaryOp::Or => quote!(#tree::Expr::Or(#args)),
                    BinaryOp::And => quote!(#tree::Expr::And(#args)),
                    BinaryOp::Eq => compare(quote!(Eq)),
                    BinaryOp::Ne => compare(quote!(Ne)),
                    BinaryOp::Lt => compare(quote!(Lt)),
                    BinaryOp::Le => compare(quote!(Le)),
                    BinaryOp::Gt => compare(quote!(Gt)),
                    BinaryOp::Ge => compare(quote!(Ge)),
                }
            }
        }
    }
}
