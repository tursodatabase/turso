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
//!         | "yield" ";"
//!         | "break" ";"
//!         | "labels" target ( "," target )* ";"
//!         | target ":"
//!         | "goto" target ";"
//!         | "label" "(" rust_expr ")" ":"
//!         | "goto" "label" "(" rust_expr ")" ";"
//!         | "delete" name [ "uncounted" ] ";"
//!         | "insert" "into" rust "values" "(" exprs ")" [ "uncounted" ] ";"
//!         | "update" name "to" "(" exprs ")" [ "uncounted" ] ";"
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
//!         | "!" atom
//!         | rust_path "(" [ arg ( "," arg )* ] ")"
//!         | rust | "{" rust_expr "}" | "(" expr ")"
//! arg    := expr | "[" [ expr ( "," expr )* ] "]"
//! rust   := "&"* path ( "." member | "(" rust_args ")" | "[" rust_expr "]" )*
//! ```
//!
//! A `rust` is a Rust expression that is a path with field reads, calls
//! and indexes, such as `table_name`, `index.name.as_str()` or
//! `f(row, 1)`. It gives the rows of a loop after `in`, a value in an expression,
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
//! Loops. The value after `in` says which rows the loop reads, as a Rust
//! iterator does. `for row in cursor.scan()` runs its body for each row of
//! a cursor, from the first row. Methods change the rows:
//! `cursor.scan().rev_if(true)` starts at the last row, and
//! `cursor.scan().first()` gives only the first row, so the body runs one
//! time or not at all. `cursor.scan().full()` says that no key limits the
//! rows, and `cursor.scan().positioned()` starts at the row that the
//! cursor is on, after Rust code moved it there.
//! `cursor.scan().starting_at(key)` starts at the row that a seek with the
//! key in registers finds, and reads the rows from there. The body leaves
//! the loop when a row is past the last key that it wants:
//! `if index_key_reached(..) { break; }`. `.before_rows(code)` runs code
//! one time after the seek and before the first row.
//! `cursor.row_at(rowid)` gives the row of a table
//! that has this rowid, or no row. `rowset(r)` gives the rowids of the
//! RowSet in the register `r`, and the loop variable is a value, not a
//! row. `for i in 0..n` is a Rust loop: the code gets the
//! body one time for each `i`, and the program has no loop for it.
//!
//! Jumps. `labels` declares labels, `name:` puts a label before the next
//! statement, and `goto` jumps to it. Use them only for control flow that
//! loops and `if` cannot give, such as a jump into the middle of a loop.
//! `label(l)` is the label `l` that Rust code allocated, as `reg(r)` is a
//! register of Rust code: `label(l):` puts it before the next statement,
//! and `goto label(l);` jumps to it. Use it for a jump from or to code
//! that is not in the language yet.
//!
//! Code around other code. `yield;` is the place of code that the piece
//! does not know, such as the body of a loop that a caller gives.
//! `Code::open` emits the piece up to `yield`. Then the caller emits its
//! own code, and `OpenCode::close` emits the rest of the piece. So one
//! piece says what is before and what is after the code of the caller,
//! and the names and the loops of the piece are the same on both sides. A
//! piece has `yield` at one place. When the code of the caller jumps to
//! the start, the step or the end of a loop, give its labels to the loop:
//! `rowset(r).labeled(start, next, end)` or
//! `cursor.scan().labeled(start, next, end)`.
//!
//! Values. `is` and `is not` compare with NULL equal to NULL. `collate`
//! gives a comparison its collation. `call f(..)` calls the SQL function
//! `f`, a Rust value of type `Func`. `reg(r)` is the register `r` that Rust
//! code allocated, and the code can assign to it. `value + 1` adds an
//! integer, and the result is an integer.
//!
//! Functions. `f(a, b)` calls the Rust function `f`. An argument is a
//! value of the language, which the function gets as an `Expr`, or a list
//! of values `[a, b]`, which it gets as a `Vec<Expr>`. An argument that is
//! a `rust`, a `{ rust_expr }`, a string or an integer stays the Rust
//! value that it is, such as a cursor or the number of a column. A function returns an `Expr` when the call is a value or a
//! condition, and a `Code` when the call is a statement. The operations
//! of the VDBE are functions of this kind in
//! `turso_core::translate::code`: `record`, `new_rowid`, `max`, `rowid`,
//! `count`, `insert_row`, `halt` and others. The code of a translator
//! names an operation, and does not write an instruction.
//!
//! `!cond` is true when `cond` is false. It is for a condition that is
//! true or false and not NULL: a function such as `rewind`, or a
//! condition that Rust knows.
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
//! The code is built before any Rust emitter runs, so two emitters cannot
//! both capture one mutable reference. An emitter with a parameter
//! `resolver` after `program` gets the `Resolver` when it runs instead:
//! `emit(|program, resolver| ..)` and `emit(|program, resolver, dest| ..)`.
//! The caller lowers the code with `code.emit_with(program, resolver)`,
//! and each such emitter gets that resolver in its turn. The names
//! `resolver` and `dest` say what a parameter is.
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
use syn::parse::discouraged::Speculative;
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
    syn::custom_keyword!(reg);
    syn::custom_keyword!(emit);
    syn::custom_keyword!(cast);
    syn::custom_keyword!(is);
    syn::custom_keyword!(not);
    syn::custom_keyword!(collate);
    syn::custom_keyword!(call);
    syn::custom_keyword!(goto);
    syn::custom_keyword!(labels);
    syn::custom_keyword!(label);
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
    /// `label(l):`, for a label `l` that Rust code allocated.
    PlaceRust(syn::Expr),
    /// `goto label(l);`
    GotoRust(syn::Expr),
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
    Yield,
    Break,
    Delete {
        row: Ident,
        uncounted: bool,
    },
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
    Rust(Expr),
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
        } else if input.peek(Token![yield]) {
            input.parse::<Token![yield]>()?;
            input.parse::<Token![;]>()?;
            Ok(Self::Yield)
        } else if input.peek(Token![break]) {
            input.parse::<Token![break]>()?;
            input.parse::<Token![;]>()?;
            Ok(Self::Break)
        } else if input.peek(kw::goto) && input.peek2(kw::label) && input.peek3(token::Paren) {
            input.parse::<kw::goto>()?;
            input.parse::<kw::label>()?;
            let content;
            parenthesized!(content in input);
            input.parse::<Token![;]>()?;
            Ok(Self::GotoRust(content.parse()?))
        } else if input.peek(kw::label) && input.peek2(token::Paren) && input.peek3(Token![:]) {
            input.parse::<kw::label>()?;
            let content;
            parenthesized!(content in input);
            input.parse::<Token![:]>()?;
            Ok(Self::PlaceRust(content.parse()?))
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
            if EmitterParams::of(&closure)?.dest {
                return Err(syn::Error::new_spanned(
                    &closure.inputs,
                    "expected `|program|` or `|program, resolver|`: Rust code that is a statement emits instructions and gives no value",
                ));
            }
            input.parse::<Token![;]>()?;
            Ok(Self::Emit(closure))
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
            let value = Expr::parse_rust(input)?;
            input.parse::<Token![;]>()?;
            Ok(Self::Rust(value))
        } else {
            Err(input.error(
                "expected a statement: `let`, an assignment, `for`, `if`, `continue`, `break`, `yield`, `labels`, a label, `goto`, `delete`, `insert`, `update` or a Rust expression that gives a `Code`",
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
            Self::PlaceRust(label) => quote!(__code.push(#tree::Stmt::PlaceOffset(#label));),
            Self::GotoRust(label) => quote!(__code.push(#tree::Stmt::GotoOffset(#label));),
            Self::Goto(target) => {
                let label = target.label();
                quote!(__code.push(#tree::Stmt::Goto(#label));)
            }
            Self::For { row, source, body } => {
                let text = row.to_string();
                let body = body.generate();
                // A range is a Rust loop. The code gets the body one time
                // for each item, and the program has no loop.
                if matches!(**source, syn::Expr::Range(_)) {
                    return quote! {
                        #[allow(unused_variables)]
                        for #row in #source {
                            __code.push(#tree::Stmt::Block(#body));
                        }
                    };
                }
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
                let cond = cond.generate();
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
            Self::Yield => quote!(__code.push(#tree::Stmt::Yield);),
            Self::Break => quote!(__code.push(#tree::Stmt::Break);),
            Self::Delete { row, uncounted } => quote! {
                __code.push(#tree::Stmt::Delete {
                    row: #tree::Var::name(#row),
                    counted: !#uncounted,
                });
            },
            Self::Emit(closure) => {
                let new = if closure.inputs.len() == 2 {
                    // The parser accepted only `|program, resolver|`.
                    quote!(with_resolver)
                } else {
                    quote!(new)
                };
                quote!(__code.push(#tree::Stmt::Emit(#tree::EmitCode::#new(#closure)));)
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
            Self::Rust(value) => {
                let value = value.rust_tokens();
                quote!(__code.push(#tree::Stmt::Block(#tree::Code::from(#value)));)
            }
        }
    }
}

/// What the Rust code of an `emit(..)` gets, which the names of its
/// parameters say: `|program|`, then `resolver`, then `dest`.
struct EmitterParams {
    resolver: bool,
    dest: bool,
}

impl EmitterParams {
    fn of(closure: &syn::ExprClosure) -> syn::Result<Self> {
        let error = || {
            syn::Error::new_spanned(
                &closure.inputs,
                "expected `|program|`, then `resolver` for code that needs the resolver, then `dest` for code that writes the register `dest`",
            )
        };
        let mut names = closure.inputs.iter().map(|input| match input {
            syn::Pat::Ident(name) => Ok(name.ident.to_string()),
            _ => Err(error()),
        });
        // The first parameter is the program, with any name.
        names.next().ok_or_else(error)??;
        let mut params = Self {
            resolver: false,
            dest: false,
        };
        for name in names {
            match name?.trim_start_matches('_') {
                "resolver" if !params.resolver && !params.dest => params.resolver = true,
                "dest" if !params.dest => params.dest = true,
                _ => return Err(error()),
            }
        }
        Ok(params)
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
    /// `!cond`.
    Not(Box<Expr>),
    /// A call of a Rust function whose arguments are values of the
    /// language.
    Apply {
        func: syn::Path,
        args: Vec<Expr>,
    },
    /// `[a, b]`, a list of values as the argument of a function.
    List(Vec<Expr>),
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
            EmitterParams::of(&closure)?;
            Ok(Self::Emit(closure))
        } else if input.peek(Token![!]) {
            input.parse::<Token![!]>()?;
            Ok(Self::Not(Box::new(Self::parse_atom(input)?)))
        } else if input.peek(token::Bracket) {
            let content;
            bracketed!(content in input);
            let values = Punctuated::<Self, Token![,]>::parse_terminated(&content)?;
            Ok(Self::List(values.into_iter().collect()))
        } else if input.peek(kw::cast) && input.peek2(token::Paren) {
            input.parse::<kw::cast>()?;
            let content;
            parenthesized!(content in input);
            let value = content.parse()?;
            content.parse::<Token![as]>()?;
            let affinity = content.parse()?;
            Ok(Self::Cast(Box::new(value), affinity))
        } else if RustValue::starts(input) {
            Self::parse_rust(input)
        } else {
            Err(input.error("expected a column, a literal or a Rust expression"))
        }
    }

    /// Reads a `rust` value. `f(a, b)` with nothing after it is a call
    /// whose arguments are values of the language, when the arguments
    /// read as such values.
    fn parse_rust(input: ParseStream) -> syn::Result<Self> {
        let ahead = input.fork();
        if let Ok(apply) = Self::parse_apply(&ahead) {
            input.advance_to(&ahead);
            return Ok(apply);
        }
        Ok(Self::Rust(input.parse()?))
    }

    fn parse_apply(input: ParseStream) -> syn::Result<Self> {
        let func = input.call(syn::Path::parse_mod_style)?;
        let content;
        parenthesized!(content in input);
        let args = Punctuated::<Self, Token![,]>::parse_terminated(&content)?;
        if input.peek(Token![.]) || input.peek(token::Bracket) || input.peek(token::Paren) {
            return Err(input.error("a Rust expression goes on after the call"));
        }
        Ok(Self::Apply {
            func,
            args: args.into_iter().collect(),
        })
    }

    /// Generates the Rust expression of a `rust` value, as the code wrote
    /// it. An argument of a call that is a `rust` value stays as it is, so
    /// that it can be a cursor or another Rust value. Another argument is
    /// an `Expr`.
    fn rust_tokens(&self) -> TokenStream {
        match self {
            Self::Rust(value) => value.to_token_stream(),
            Self::RustBlock(value) => value.to_token_stream(),
            Self::Text(text) => text.to_token_stream(),
            Self::Integer(value) => value.to_token_stream(),
            Self::Apply { func, args } => {
                let args = args.iter().map(Self::rust_tokens);
                quote!(#func(#(#args),*))
            }
            Self::List(values) => {
                let values = values.iter().map(Self::generate);
                quote!(::std::vec![#(#values),*])
            }
            other => other.generate(),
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
                let params = EmitterParams::of(closure)
                    .expect("the parser checked the parameters of the closure");
                let constructor = match (params.resolver, params.dest) {
                    (false, false) => quote!(register),
                    (false, true) => quote!(into),
                    (true, false) => quote!(register_with_resolver),
                    (true, true) => quote!(into_with_resolver),
                };
                quote!(#tree::Expr::Emit(#tree::Emit::#constructor(#closure)))
            }
            Self::Not(cond) => {
                let cond = cond.generate();
                quote!(#tree::Expr::Not(::std::boxed::Box::new(#cond)))
            }
            Self::Apply { .. } => {
                let value = self.rust_tokens();
                quote!(#tree::Expr::from(#value))
            }
            Self::List(_) => syn::Error::new(
                proc_macro2::Span::call_site(),
                "a list of values is the argument of a function",
            )
            .to_compile_error(),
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
                let lhs = lhs.generate();
                let rhs = rhs.generate();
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
