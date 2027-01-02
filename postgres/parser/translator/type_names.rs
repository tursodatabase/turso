//! Translates type names from PostgreSQL's parse tree to the AST.
//! The grammar already turns SQL spellings into pg_type names (`integer` is `int4`).
//! The typer looks up the name and checks its modifiers.

use super::PostgreSQLTranslator;
use crate::errcodes::ERRCODE_SYNTAX_ERROR;
use crate::names::extract_key_columns;
use crate::pg_query;
use crate::ParseError;
use turso_ast as ast;

impl PostgreSQLTranslator {
    /// The type of a column or of a field of a composite type. `array_dimensions` is `attndims`,
    /// the number of array bounds, though the type ignores it.
    pub(crate) fn translate_attribute_type_name(
        &self,
        type_name: &pg_query::protobuf::TypeName,
    ) -> Result<ast::Type, ParseError> {
        let mut ty = self.translate_type_name(type_name)?;
        ty.array_dimensions = u32::try_from(type_name.array_bounds.len())
            .ok()
            .filter(|dimensions| *dimensions <= ast::MAX_ARRAY_DIMENSIONS)
            // FIXME(pg-array-dims): PostgreSQL takes any number of array bounds. Core
            // keeps at most MAX_ARRAY_DIMENSIONS. A wider attndims removes this.
            .ok_or_else(|| {
                ParseError::not_supported(format!(
                    "a column type with more than {} array bounds",
                    ast::MAX_ARRAY_DIMENSIONS
                ))
            })?;
        Ok(ty)
    }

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
            .map(|modifier| self.translate_expr(modifier).map(Box::new))
            .collect::<Result<Vec<_>, _>>()?;
        let size = match modifiers.len() {
            0 => None,
            1 => modifiers.pop().map(ast::TypeSize::MaxSize),
            2 => {
                let second = modifiers.pop().expect("two modifiers");
                let first = modifiers.pop().expect("two modifiers");
                Some(ast::TypeSize::TypeSize(first, second))
            }
            _ => Some(ast::TypeSize::Modifiers(modifiers)),
        };
        Ok(ast::Type {
            namespace,
            name: name.clone(),
            size,
            array_dimensions: u32::from(!type_name.array_bounds.is_empty()),
        })
    }
}
