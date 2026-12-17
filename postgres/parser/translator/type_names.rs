//! Type names: from the parse tree of PostgreSQL to the AST.
//!
//! The translation keeps a type name as the grammar of PostgreSQL gives it.
//! The grammar turns each SQL spelling into the name of the `pg_type` row:
//! `integer` is `int4`, `character varying(4)` is `varchar` with the modifier
//! 4, `char` is `bpchar` with the modifier 1. A name that is not a keyword of
//! the grammar passes through as the statement writes it. The lookup of the
//! name, and each check of its modifiers, is the work of the typer.

use super::PostgreSQLTranslator;
use crate::names::extract_key_columns;
use crate::ParseError;
use turso_ast as ast;
use turso_pg_catalog::errcodes::ERRCODE_SYNTAX_ERROR;

impl PostgreSQLTranslator {
    /// The type that `type_name` names.
    ///
    /// `Type::name` is the name without a schema. `Type::size` holds the
    /// modifiers in the order of the statement, each as the expression that
    /// the statement writes. `Type::array_dimensions` is 1 for an array type
    /// and 0 for any other type: PostgreSQL has one array type for each
    /// element type, and `LookupTypeName` gives that type for `int[]`,
    /// `int[][]` and `int ARRAY[3]` alike.
    pub(crate) fn translate_type_name(
        &self,
        type_name: &pg_query::protobuf::TypeName,
    ) -> Result<ast::Type, ParseError> {
        if type_name.pct_type {
            // FIXME(pg-catalog): `table.column%TYPE` names the type of a column, which `LookupTypeName` reads from pg_attribute. The AST has no node for a type that a column gives, so the name is refused.
            return Err(ParseError::not_supported("%TYPE in a type name"));
        }
        if type_name.setof {
            // FIXME(pg-setof): The grammar accepts SETOF in each type name. PostgreSQL reads it only in the result type of a function, refuses it for a column (42P16), and ignores it in a cast: `CAST(1 AS SETOF int)` is 1. `ast::Type` has no place for the keyword, so a statement that the translator does not refuse first with the error of PostgreSQL is refused here. A flag in `ast::Type` would replace this refusal.
            return Err(ParseError::not_supported("SETOF in a type name"));
        }
        let names = extract_key_columns(&type_name.names)?;
        // A name with a schema names the type of that schema only: the typer
        // calls `LookupExplicitNamespace` for it, as `LookupTypeName` does.
        let (namespace, name) = match names.as_slice() {
            [name] => (None, name),
            [schema, name] => (Some(schema.clone()), name),
            [_, _, _] => return Err(ParseError::not_supported("a cross-database reference")),
            _ => {
                return Err(ParseError::sqlstate(
                    ERRCODE_SYNTAX_ERROR,
                    format!(
                        "improper qualified name (too many dotted names): {}",
                        names.join(".")
                    ),
                ))
            }
        };
        let mut modifiers = type_name
            .typmods
            .iter()
            .map(|modifier| self.translate_expr(modifier).map(Box::new));
        let size = match (modifiers.next(), modifiers.next(), modifiers.next()) {
            (None, ..) => None,
            (Some(first), None, _) => Some(ast::TypeSize::MaxSize(first?)),
            (Some(first), Some(second), None) => Some(ast::TypeSize::TypeSize(first?, second?)),
            // FIXME(pg-catalog): PostgreSQL gives each modifier to the typmodin function of the type (typenameTypeMod), and each of the ten such functions of pg_catalog refuses three modifiers with 22023. A type that has no such function refuses each modifier with 42601. `ast::TypeSize` holds two modifiers. A list of modifiers in `ast::Type` would replace this refusal.
            (Some(_), Some(_), Some(_)) => {
                return Err(ParseError::not_supported(format!(
                    "more than two type modifiers on {name}"
                )))
            }
        };
        Ok(ast::Type {
            namespace,
            name: name.clone(),
            size,
            array_dimensions: u32::from(!type_name.array_bounds.is_empty()),
        })
    }
}
