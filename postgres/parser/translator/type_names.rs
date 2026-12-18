//! Translates type names from PostgreSQL's parse tree to the AST.
//! The grammar already turns SQL spellings into pg_type names (`integer` is `int4`).
//! The typer looks up the name and checks its modifiers.

use super::PostgreSQLTranslator;
use crate::names::extract_key_columns;
use crate::ParseError;
use turso_ast as ast;
use turso_pg_catalog::errcodes::ERRCODE_SYNTAX_ERROR;

impl PostgreSQLTranslator {
    /// The type that `type_name` names. `array_dimensions` is 1 for any array type, because
    /// `int[]`, `int[][]` and `int ARRAY[3]` are the same type in PostgreSQL.
    pub(crate) fn translate_type_name(
        &self,
        type_name: &pg_query::protobuf::TypeName,
    ) -> Result<ast::Type, ParseError> {
        if type_name.pct_type {
            // FIXME(pg-catalog): `table.column%TYPE` names a column's type (pg_attribute). The
            // AST has no node for it.
            return Err(ParseError::not_supported("%TYPE in a type name"));
        }
        if type_name.setof {
            // FIXME(pg-setof): PostgreSQL accepts SETOF in a result type and ignores it in a
            // cast. `ast::Type` has no place for it. A flag in `ast::Type` replaces this refusal.
            return Err(ParseError::not_supported("SETOF in a type name"));
        }
        let names = extract_key_columns(&type_name.names)?;
        // A qualified name names a type of that schema only.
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
            // FIXME(pg-catalog): the type's typmodin decides how many modifiers it takes.
            // `ast::TypeSize` holds two. A list of modifiers in `ast::Type` replaces this.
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
