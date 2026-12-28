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
//!         | "let" "mut" name [ "=" expr ] ";"
//!         | "let" "mut" name "[" rust_expr "]" ";"
//!         | target "=" expr ";"
//!         | "reg" "(" rust_expr ")" "=" expr ";"
//!         | "for" name "in" rust_expr "{" code "}"
//!         | "if" expr "{" code "}" [ "else" "{" code "}" ]
//!         | "if" "let" rust_pattern "=" rust_expr "{" code "}"
//!               [ "else" "{" code "}" ]
//!         | "continue" ";"
//!         | "break" ";"
//!         | "labels" target ( "," target )* ";"
//!         | target ":"
//!         | "goto" target ";"
//!         | "delete" name [ "uncounted" ] ";"
//!         | "insert" "into" rust "values" "(" exprs ")" [ "uncounted" ] ";"
//!         | "update" name "to" "(" exprs ")" [ "uncounted" ] ";"
//!         | insn ";"
//!         | "emit" "(" rust_closure ")" ";"
//!         | rust ";"
//! target := name [ "[" rust_expr "]" ]
//! exprs  := expr ( "," expr )*
//! expr   := and ( "||" and )*
//! and    := cmp ( "&&" cmp )*
//! cmp    := sum [ op sum [ "collate" rust ] ]
//! sum    := atom [ "+" integer ]
//! op     := "==" | "!=" | "<" | "<=" | ">" | ">=" | "is" | "is" "not"
//! atom   := target | string | integer | "null"
//!         | "cast" "(" expr "as" affinity ")"
//!         | "call" rust_path "(" exprs ")"
//!         | "reg" "(" rust_expr ")"
//!         | "emit" "(" rust_closure ")"
//!         | [ "!" ] insn
//!         | rust | "{" rust_expr "}" | "(" expr ")"
//! insn   := "Insn" "::" name [ "{" field ( "," field )* "}" ]
//! field  := name [ ":" ( "_" | target | rust_expr ) ]
//! rust   := "&"* path ( "." member | "(" rust_args ")" | "[" rust_expr "]" )*
//! ```
//!
//! A `rust` is a Rust expression that is a path with field reads, calls
//! and indexes, such as `table_name`, `index.name.as_str()` or
//! `f(row, 1)`. It gives a cursor after `in`, a value in an expression,
//! and a `Code` as a statement. `{ rust_expr }` is any Rust expression as
//! a value. A variable of the language is a Rust local too, so the name of
//! a variable is also a `rust`.
//!
//! Variables. `let` gives a name to a value that does not change.
//! `let mut` makes a register that an assignment can change, and
//! `let mut name[n]` makes `n` registers that are next to each other.
//! `name[i]` is register `i` of such a variable, or column `i` when `name`
//! is the row of a loop.
//!
//! Loops. `for row in cursor` runs its body for each row of a cursor.
//! `for i in 0..n` is a Rust loop: the code gets the body one time for
//! each `i`, and the program has no loop for it.
//!
//! Jumps. `labels` declares labels, `name:` puts a label before the next
//! statement, and `goto` jumps to it. Use them only for control flow that
//! loops and `if` cannot give, such as a jump into the middle of a loop.
//!
//! Values. `is` and `is not` compare with NULL equal to NULL. `collate`
//! gives a comparison its collation. `call f(..)` calls the SQL function
//! `f`, a Rust value of type `Func`. `reg(r)` is the register `r` that Rust
//! code allocated, and the code can assign to it. `value + 1` adds an
//! integer, and the result is an integer.
//!
//! Instructions. An `insn` is one instruction, written as the Rust struct
//! literal of its variant of `Insn`. It is the way to use an instruction
//! that the language has no word for. The value of a field is a Rust
//! expression, or a name of the language, which gives its register (the
//! first register for an array). `_` is the part that the lowering fills:
//!
//! - An instruction with no `_` is a statement:
//!   `Insn::Close { cursor_id };`.
//! - As a value, `_` is the register of the result:
//!   `let id = Insn::RowId { cursor_id, dest: _ };`.
//! - As the condition of an `if`, or a side of `&&` or `||`, `_` is the
//!   target of the jump. The condition is true when the instruction
//!   jumps. With `!` before the instruction, it is true when the
//!   instruction does not jump:
//!   `if !Insn::Rewind { cursor_id, pc_if_empty: _ } { .. }`.
//!
//! A Rust function can give a name to such an instruction: it returns an
//! `Expr`, and the code calls it as a `rust` value. `rewind(cursor)`,
//! `next(cursor)`, `count(cursor)`, `rowid(row)` and `column(cursor, i)` of
//! `turso_core::translate::code` are functions of this kind.
//!
//! Rust emitters. `emit(|program| ..)` is a value that Rust code computes
//! with instructions of its own, when the code is lowered. The Rust code
//! returns `Result<usize>`, the register of the value. With
//! `emit(|program, dest| ..)` it returns `Result<()>` and computes the value
//! into the register `dest`. Use them for an emitter that is not written in
//! the language. The Rust code is a `move` closure. As a statement,
//! `emit(|program| ..);` gives no value, and the Rust code returns
//! `Result<()>`.
//!
//! Conditions that Rust knows. A Rust `bool` in `{ }` is a condition that
//! is known when the code is built: `if {has_index} { .. }`. The program
//! gets only the block that runs, and no jump. In `&&` and `||`, such a
//! condition removes itself or the other side.
//!
//! Rows. `insert` adds a row with a new rowid to the table of a cursor.
//! `update` stores new column values in the current row of a loop, and
//! `delete` removes that row. `uncounted` keeps the write out of
//! `changes()` and `total_changes()`.
//!
//! `if let` is a Rust `if let`. Rust decides which block the code gets
//! when it builds the tree, and the program has no branch for it.

use proc_macro2::TokenStream;
use quote::{quote, ToTokens};
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::spanned::Spanned;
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
    syn::custom_keyword!(reg);
    syn::custom_keyword!(emit);
    syn::custom_keyword!(cast);
    syn::custom_keyword!(is);
    syn::custom_keyword!(not);
    syn::custom_keyword!(collate);
    syn::custom_keyword!(call);
    syn::custom_keyword!(goto);
    syn::custom_keyword!(labels);
}

/// Expands `vdbe! { code }` to a Rust expression of type `Code`.
pub(crate) fn expand_code(input: TokenStream) -> TokenStream {
    match syn::parse2::<Block>(input) {
        Ok(block) => block.generate(),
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
    fn generate(&self) -> TokenStream {
        let stmts = self.0.iter().map(Stmt::generate);
        let tree = tree();
        quote! {{
            let mut __code = #tree::Code::new();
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

/// A name with an optional index: a variable, a register of a variable, a
/// column of a row, or a label.
struct Target {
    name: Ident,
    index: Option<syn::Expr>,
}

impl Parse for Target {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let name = input.parse()?;
        let index = if input.peek(token::Bracket) {
            let content;
            bracketed!(content in input);
            Some(content.parse()?)
        } else {
            None
        };
        Ok(Self { name, index })
    }
}

impl Target {
    /// Returns true when the next tokens are a target and then `punct`,
    /// and `punct` is not the start of the longer token `longer`.
    fn before<P: syn::parse::Peek + Copy, L: syn::parse::Peek + Copy>(
        input: ParseStream,
        punct: P,
        longer: L,
    ) -> bool {
        if !input.peek(Ident) {
            return false;
        }
        if input.peek2(token::Bracket) {
            input.peek3(punct) && !input.peek3(longer)
        } else {
            input.peek2(punct) && !input.peek2(longer)
        }
    }

    /// Generates the `Option<usize>` of the index.
    fn index_tokens(&self) -> TokenStream {
        match &self.index {
            Some(index) => quote!(::std::option::Option::Some(#index)),
            None => quote!(::std::option::Option::None),
        }
    }

    /// Generates a Rust expression of type `LabelRef`.
    fn label(&self) -> TokenStream {
        let text = self.name.to_string();
        let index = self.index_tokens();
        let tree = tree();
        quote!(#tree::LabelRef { name: #text, index: #index })
    }
}

enum Stmt {
    Let {
        name: Ident,
        mutable: bool,
        len: Option<syn::Expr>,
        value: Option<Expr>,
    },
    Assign {
        target: Target,
        value: Expr,
    },
    /// An assignment to a register that Rust code allocated.
    Store {
        register: syn::Expr,
        value: Expr,
    },
    Labels(Vec<Target>),
    Place(Target),
    Goto(Target),
    For {
        row: Ident,
        source: Box<syn::Expr>,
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
        uncounted: bool,
    },
    /// One instruction that has no hole.
    Insn(InsnLiteral),
    /// Rust code that emits instructions of its own.
    Emit(syn::ExprClosure),
    Insert {
        cursor: RustValue,
        values: Vec<Expr>,
        uncounted: bool,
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
            let mutable = input.peek(Token![mut]);
            if mutable {
                input.parse::<Token![mut]>()?;
            }
            let Target { name, index: len } = input.parse()?;
            let value = if input.peek(Token![=]) {
                input.parse::<Token![=]>()?;
                Some(input.parse()?)
            } else {
                None
            };
            input.parse::<Token![;]>()?;
            if value.is_none() && !mutable {
                return Err(syn::Error::new(
                    name.span(),
                    "a `let` with no value needs `mut`",
                ));
            }
            if len.is_some() && value.is_some() {
                return Err(syn::Error::new(
                    name.span(),
                    "a `let` of several registers has no value",
                ));
            }
            Ok(Self::Let {
                name,
                mutable,
                len,
                value,
            })
        } else if input.peek(Token![for]) {
            input.parse::<Token![for]>()?;
            let row = input.parse()?;
            input.parse::<Token![in]>()?;
            let source = Box::new(input.call(syn::Expr::parse_without_eager_brace)?);
            let body = Block::parse_braced(input)?;
            Ok(Self::For { row, source, body })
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
        } else if input.peek(kw::goto) && input.peek2(Ident) {
            input.parse::<kw::goto>()?;
            let target = input.parse()?;
            input.parse::<Token![;]>()?;
            Ok(Self::Goto(target))
        } else if input.peek(kw::labels) && input.peek2(Ident) {
            input.parse::<kw::labels>()?;
            let labels = Punctuated::<Target, Token![,]>::parse_separated_nonempty(input)?;
            input.parse::<Token![;]>()?;
            Ok(Self::Labels(labels.into_iter().collect()))
        } else if Target::before(input, Token![:], Token![::]) {
            let target = input.parse()?;
            input.parse::<Token![:]>()?;
            Ok(Self::Place(target))
        } else if Target::before(input, Token![=], Token![==]) {
            let target = input.parse()?;
            input.parse::<Token![=]>()?;
            let value = input.parse()?;
            input.parse::<Token![;]>()?;
            Ok(Self::Assign { target, value })
        } else if starts_store(input) {
            input.parse::<kw::reg>()?;
            let content;
            parenthesized!(content in input);
            let register = content.parse()?;
            input.parse::<Token![=]>()?;
            let value = input.parse()?;
            input.parse::<Token![;]>()?;
            Ok(Self::Store { register, value })
        } else if input.peek(kw::emit) && input.peek2(token::Paren) {
            input.parse::<kw::emit>()?;
            let content;
            parenthesized!(content in input);
            let mut closure: syn::ExprClosure = content.parse()?;
            closure.capture = Some(Token![move](closure.or1_token.span));
            if closure.inputs.len() != 1 {
                return Err(syn::Error::new_spanned(
                    &closure.inputs,
                    "expected `|program|`: Rust code that is a statement emits instructions and gives no value",
                ));
            }
            input.parse::<Token![;]>()?;
            Ok(Self::Emit(closure))
        } else if InsnLiteral::starts(input) {
            let insn: InsnLiteral = input.parse()?;
            if let Some(hole) = insn.holes().next() {
                return Err(syn::Error::new(
                    hole.span(),
                    "an instruction that is a statement has no `_`",
                ));
            }
            input.parse::<Token![;]>()?;
            Ok(Self::Insn(insn))
        } else if input.peek(kw::delete) && input.peek2(Ident) {
            input.parse::<kw::delete>()?;
            let row = input.parse()?;
            let uncounted = parse_uncounted(input)?;
            input.parse::<Token![;]>()?;
            Ok(Self::Delete { row, uncounted })
        } else if input.peek(kw::insert) && input.peek2(kw::into) {
            input.parse::<kw::insert>()?;
            input.parse::<kw::into>()?;
            let cursor = input.parse()?;
            input.parse::<kw::values>()?;
            let values = Expr::parse_list(input)?;
            let uncounted = parse_uncounted(input)?;
            input.parse::<Token![;]>()?;
            Ok(Self::Insert {
                cursor,
                values,
                uncounted,
            })
        } else if input.peek(kw::update) && input.peek2(Ident) && input.peek3(kw::to) {
            input.parse::<kw::update>()?;
            let row = input.parse()?;
            input.parse::<kw::to>()?;
            let values = Expr::parse_list(input)?;
            let uncounted = parse_uncounted(input)?;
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
                "expected a statement: `let`, an assignment, `for`, `if`, `continue`, `break`, `labels`, a label, `goto`, `delete`, `insert`, `update` or a Rust expression that gives a `Code`",
            ))
        }
    }
}

impl Stmt {
    /// Generates Rust statements that add this statement to `__code`.
    fn generate(&self) -> TokenStream {
        let tree = tree();
        match self {
            Self::Let {
                name,
                mutable,
                len,
                value,
            } => {
                let text = name.to_string();
                let option = |tokens: Option<TokenStream>| match tokens {
                    Some(tokens) => quote!(::std::option::Option::Some(#tokens)),
                    None => quote!(::std::option::Option::None),
                };
                let len = option(len.as_ref().map(ToTokens::to_token_stream));
                let value = option(value.as_ref().map(Expr::generate));
                let handle = var_handle(name);
                quote! {
                    __code.push(#tree::Stmt::Let {
                        name: #text,
                        mutable: #mutable,
                        len: #len,
                        value: #value,
                    });
                    #handle
                }
            }
            Self::Store { register, value } => {
                let value = value.generate();
                quote! {
                    __code.push(#tree::Stmt::Store {
                        register: #register,
                        value: #value,
                    });
                }
            }
            Self::Assign { target, value } => {
                let name = &target.name;
                let index = target.index_tokens();
                let value = value.generate();
                quote! {
                    __code.push(#tree::Stmt::Assign {
                        name: #tree::Var::name(#name),
                        index: #index,
                        value: #value,
                    });
                }
            }
            Self::Labels(labels) => {
                let labels = labels.iter().map(|label| {
                    let text = label.name.to_string();
                    let count = label.index_tokens();
                    quote!(__code.push(#tree::Stmt::Labels { name: #text, count: #count });)
                });
                quote!(#(#labels)*)
            }
            Self::Place(target) => {
                let label = target.label();
                quote!(__code.push(#tree::Stmt::Place(#label));)
            }
            Self::Goto(target) => {
                let label = target.label();
                quote!(__code.push(#tree::Stmt::Goto(#label));)
            }
            Self::For { row, source, body } => {
                let text = row.to_string();
                let body = body.generate();
                quote! {
                    __code.push(#tree::LoopSource::build(
                        #source,
                        #text,
                        |#[allow(unused_variables)] #row| #body,
                    ));
                }
            }
            Self::If {
                cond,
                then,
                otherwise,
            } => {
                let cond = cond.generate_condition();
                let then = then.generate();
                let otherwise = match otherwise {
                    Some(block) => {
                        let block = block.generate();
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
            Self::Delete { row, uncounted } => quote! {
                __code.push(#tree::Stmt::Delete {
                    row: #tree::Var::name(#row),
                    counted: !#uncounted,
                });
            },
            Self::Insn(insn) => {
                let insn = insn.generate();
                quote!(__code.push(#tree::Stmt::Insn(#insn));)
            }
            Self::Emit(closure) => {
                quote!(__code.push(#tree::Stmt::Emit(#tree::EmitCode::new(#closure)));)
            }
            Self::Insert {
                cursor,
                values,
                uncounted,
            } => {
                let values = values.iter().map(Expr::generate);
                quote! {
                    __code.push(#tree::Stmt::Insert {
                        cursor: #cursor,
                        values: ::std::vec![#(#values),*],
                        counted: !#uncounted,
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
                let then = then.generate();
                let otherwise = otherwise.as_ref().map(|block| {
                    let block = block.generate();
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

/// Returns true when the next tokens are `reg(..) =`, the start of an
/// assignment to a register of Rust code.
fn starts_store(input: ParseStream) -> bool {
    let ahead = input.fork();
    ahead.parse::<kw::reg>().is_ok()
        && ahead.parse::<proc_macro2::Group>().is_ok()
        && ahead.peek(Token![=])
        && !ahead.peek(Token![==])
}

/// Reads the optional word `uncounted` at the end of a row write, and returns
/// true when it is there.
fn parse_uncounted(input: ParseStream) -> syn::Result<bool> {
    let uncounted = input.peek(kw::uncounted);
    if uncounted {
        input.parse::<kw::uncounted>()?;
    }
    Ok(uncounted)
}

/// An instruction, written as the Rust struct literal of its variant of
/// `Insn`. The value of a field is a Rust expression, a name of the
/// language, which gives its register, or `_`, which the lowering fills.
struct InsnLiteral {
    path: syn::Path,
    fields: Vec<(Ident, InsnField)>,
}

enum InsnField {
    /// `_`.
    Hole(Token![_]),
    /// `name[index]`, a register of an array of the language.
    Element(Target),
    Rust(syn::Expr),
}

impl InsnLiteral {
    /// Returns true when the next tokens start an instruction: `Insn::`.
    fn starts(input: ParseStream) -> bool {
        let ahead = input.fork();
        ahead.parse::<Ident>().is_ok_and(|first| first == "Insn") && ahead.peek(Token![::])
    }

    fn holes(&self) -> impl Iterator<Item = &Token![_]> {
        self.fields.iter().filter_map(|(_, value)| match value {
            InsnField::Hole(hole) => Some(hole),
            _ => None,
        })
    }

    /// Generates a Rust expression of type `InsnOf`. The instruction is
    /// built when the code is lowered, because only then the registers of
    /// the names are known.
    fn generate(&self) -> TokenStream {
        let tree = tree();
        let path = &self.path;
        let fields = self.fields.iter().map(|(name, value)| {
            let value = match value {
                InsnField::Hole(_) => quote!(__hole),
                InsnField::Element(target) => {
                    let array = &target.name;
                    let index = target.index.as_ref().expect("an element has an index");
                    quote!(__scope.register_at(#array, #index)?)
                }
                // Only a name can be a name of the language. Another Rust
                // expression is the field as it is, so that Rust can
                // find its type from the field.
                InsnField::Rust(value) if !is_local_name(value) => {
                    return quote!(#name: #value);
                }
                InsnField::Rust(value) => value.to_token_stream(),
            };
            quote!(#name: #tree::Operand::resolve(#value, __scope)?)
        });
        let fields = fields.collect::<Vec<_>>();
        let body = (!fields.is_empty()).then(|| quote!({ #(#fields),* }));
        quote! {
            #tree::InsnOf::new(move |__scope: &#tree::Scope, __hole| {
                ::std::result::Result::Ok(#path #body)
            })
        }
    }
}

/// Returns true when `value` is one name that starts with a lowercase
/// letter: a Rust local, or a name of the language.
fn is_local_name(value: &syn::Expr) -> bool {
    let syn::Expr::Path(path) = value else {
        return false;
    };
    path.path.get_ident().is_some_and(|name| {
        name.to_string()
            .starts_with(|first: char| first.is_lowercase() || first == '_')
    })
}

impl Parse for InsnLiteral {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let path = input.call(syn::Path::parse_mod_style)?;
        let mut fields = Vec::new();
        if !input.peek(token::Brace) {
            // An instruction that has no field.
            return Ok(Self { path, fields });
        }
        let content;
        braced!(content in input);
        while !content.is_empty() {
            let name: Ident = content.parse()?;
            let value = if !content.peek(Token![:]) {
                // `name` alone is the Rust value or the name of the
                // language with that name.
                InsnField::Rust(syn::parse_quote!(#name))
            } else {
                content.parse::<Token![:]>()?;
                if content.peek(Token![_]) {
                    InsnField::Hole(content.parse()?)
                } else if content.peek(Ident)
                    && content.peek2(token::Bracket)
                    && (content.peek3(Token![,]) || {
                        let ahead = content.fork();
                        ahead.parse::<Target>().is_ok() && ahead.is_empty()
                    })
                {
                    InsnField::Element(content.parse()?)
                } else {
                    InsnField::Rust(content.parse()?)
                }
            };
            fields.push((name, value));
            if content.is_empty() {
                break;
            }
            content.parse::<Token![,]>()?;
        }
        Ok(Self { path, fields })
    }
}

/// A Rust expression that is a path with field reads, calls and indexes. It can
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
            } else if input.peek(token::Paren) || input.peek(token::Bracket) {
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
    /// `name[index]`.
    Target(Target),
    Text(LitStr),
    Integer(LitInt),
    Null,
    Register(syn::Expr),
    /// One instruction with one `_`. As a value, `_` is the register of
    /// the result. As a condition, `_` is the target of the jump, and `!`
    /// before the instruction makes the condition true when the
    /// instruction does not jump.
    Insn {
        insn: InsnLiteral,
        negated: bool,
    },
    Emit(syn::ExprClosure),
    Add(Box<Expr>, LitInt),
    Cast(Box<Expr>, Ident),
    Call {
        func: syn::Path,
        args: Vec<Expr>,
    },
    Rust(RustValue),
    /// `{ rust_expr }`.
    RustBlock(syn::Expr),
    Binary(Box<Expr>, BinaryOp, Box<Expr>),
    Compare {
        lhs: Box<Expr>,
        op: Ident,
        rhs: Box<Expr>,
        collation: Option<RustValue>,
    },
}

#[derive(Clone, Copy)]
enum BinaryOp {
    Or,
    And,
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
        let lhs = Self::parse_sum(input)?;
        let span = input.span();
        // `<=` and `>=` come before `<` and `>`, which are their prefixes.
        let op = if input.peek(Token![==]) {
            input.parse::<Token![==]>()?;
            "Eq"
        } else if input.peek(Token![!=]) {
            input.parse::<Token![!=]>()?;
            "Ne"
        } else if input.peek(Token![<=]) {
            input.parse::<Token![<=]>()?;
            "Le"
        } else if input.peek(Token![>=]) {
            input.parse::<Token![>=]>()?;
            "Ge"
        } else if input.peek(Token![<]) {
            input.parse::<Token![<]>()?;
            "Lt"
        } else if input.peek(Token![>]) {
            input.parse::<Token![>]>()?;
            "Gt"
        } else if input.peek(kw::is) {
            input.parse::<kw::is>()?;
            if input.peek(kw::not) {
                input.parse::<kw::not>()?;
                "IsNot"
            } else {
                "Is"
            }
        } else {
            return Ok(lhs);
        };
        let rhs = Self::parse_sum(input)?;
        let collation = if input.peek(kw::collate) {
            input.parse::<kw::collate>()?;
            Some(input.parse()?)
        } else {
            None
        };
        Ok(Self::Compare {
            lhs: Box::new(lhs),
            op: Ident::new(op, span),
            rhs: Box::new(rhs),
            collation,
        })
    }

    fn parse_sum(input: ParseStream) -> syn::Result<Self> {
        let value = Self::parse_atom(input)?;
        if input.peek(Token![+]) {
            input.parse::<Token![+]>()?;
            return Ok(Self::Add(Box::new(value), input.parse()?));
        }
        Ok(value)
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
            Ok(Self::Target(input.parse()?))
        } else if input.peek(kw::call) && (input.peek2(Ident) || input.peek2(Token![::])) {
            input.parse::<kw::call>()?;
            let func = input.call(syn::Path::parse_mod_style)?;
            let args = Self::parse_list(input)?;
            Ok(Self::Call { func, args })
        } else if input.peek(token::Brace) {
            let content;
            braced!(content in input);
            Ok(Self::RustBlock(content.parse()?))
        } else if input.peek(kw::null) {
            input.parse::<kw::null>()?;
            Ok(Self::Null)
        } else if input.peek(kw::reg) && input.peek2(token::Paren) {
            input.parse::<kw::reg>()?;
            let content;
            syn::parenthesized!(content in input);
            Ok(Self::Register(content.parse()?))
        } else if input.peek(kw::emit) && input.peek2(token::Paren) {
            input.parse::<kw::emit>()?;
            let content;
            parenthesized!(content in input);
            let mut closure: syn::ExprClosure = content.parse()?;
            // The closure runs when the code is lowered, which can be after
            // the function that builds the code returns.
            closure.capture = Some(Token![move](closure.or1_token.span));
            if !matches!(closure.inputs.len(), 1 | 2) {
                return Err(syn::Error::new_spanned(
                    &closure.inputs,
                    "expected `|program|`, for code that returns its register, or `|program, dest|`, for code that writes the register `dest`",
                ));
            }
            Ok(Self::Emit(closure))
        } else if input.peek(Token![!]) || InsnLiteral::starts(input) {
            let negated = input.peek(Token![!]);
            if negated {
                input.parse::<Token![!]>()?;
            }
            let insn: InsnLiteral = input.parse()?;
            if insn.holes().count() != 1 {
                return Err(syn::Error::new(
                    insn.path.span(),
                    "an instruction that is a value or a condition has one `_`: the register of its result, or the target of its jump",
                ));
            }
            Ok(Self::Insn { insn, negated })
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

    /// Generates a Rust expression of type `Expr` for the condition of an
    /// `if`, or for a side of `&&` or `||`. There, an instruction is a
    /// jump and not a value.
    fn generate_condition(&self) -> TokenStream {
        let Self::Insn { insn, negated } = self else {
            return self.generate();
        };
        let tree = tree();
        let insn = insn.generate();
        quote! {
            #tree::Expr::Jump {
                insn: #insn,
                true_when_it_jumps: !#negated,
            }
        }
    }

    /// Generates a Rust expression of type `Expr`.
    fn generate(&self) -> TokenStream {
        let tree = tree();
        match self {
            Self::Target(target) => {
                let name = &target.name;
                let index = &target.index;
                quote!(#tree::Expr::Index { name: #tree::Var::name(#name), index: #index })
            }
            Self::Call { func, args } => {
                let args = args.iter().map(Self::generate);
                quote! {
                    #tree::Expr::Call(#tree::Call {
                        func: #func,
                        args: ::std::vec![#(#args),*],
                    })
                }
            }
            Self::RustBlock(value) => quote!(#tree::Expr::from(#value)),
            Self::Text(text) => quote!(#tree::Expr::Text(::std::string::String::from(#text))),
            Self::Integer(value) => quote!(#tree::Expr::Integer(#value)),
            Self::Null => quote!(#tree::Expr::Null),
            Self::Register(register) => quote!(#tree::Expr::Register(#register)),
            Self::Emit(closure) => {
                let constructor = if closure.inputs.len() == 1 {
                    quote!(register)
                } else {
                    quote!(into)
                };
                quote!(#tree::Expr::Emit(#tree::Emit::#constructor(#closure)))
            }
            Self::Insn { insn, negated } => {
                if *negated {
                    return syn::Error::new(
                        insn.path.span(),
                        "`!` is for an instruction that is a condition",
                    )
                    .to_compile_error();
                }
                let insn = insn.generate();
                quote!(#tree::Expr::Insn(#insn))
            }
            Self::Add(value, amount) => {
                let value = value.generate();
                quote!(#tree::Expr::Add(::std::boxed::Box::new(#value), #amount))
            }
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
                let lhs = lhs.generate_condition();
                let rhs = rhs.generate_condition();
                let args = quote!(::std::boxed::Box::new(#lhs), ::std::boxed::Box::new(#rhs));
                match op {
                    BinaryOp::Or => quote!(#tree::Expr::Or(#args)),
                    BinaryOp::And => quote!(#tree::Expr::And(#args)),
                }
            }
            Self::Compare {
                lhs,
                op,
                rhs,
                collation,
            } => {
                let lhs = lhs.generate();
                let rhs = rhs.generate();
                let collation = match collation {
                    Some(collation) => quote!(::std::option::Option::Some(#collation)),
                    None => quote!(::std::option::Option::None),
                };
                quote! {
                    #tree::Expr::Compare {
                        op: #tree::CompareOp::#op,
                        lhs: ::std::boxed::Box::new(#lhs),
                        rhs: ::std::boxed::Box::new(#rhs),
                        collation: #collation,
                    }
                }
            }
        }
    }
}
