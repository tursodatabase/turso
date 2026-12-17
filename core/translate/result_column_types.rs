//! The type information `Statement::get_column_type_info` reports for each result
//! column. It is worked out while the statement is compiled, when the tables,
//! registers and types the result columns refer to are known.

use crate::ast;

use super::emitter::Resolver;
use super::expr::expr_dialect_type;
use super::expr::expr_type::{type_of, BuiltinType, ExprType, TypeEnv};
use super::plan::{ResultSetColumn, TableReferences};
use crate::schema::{Schema, Table};
use crate::statement::{ColumnTypeInfo, ColumnTypeKind};

pub(crate) fn result_column_types(
    result_columns: &[ResultSetColumn],
    table_references: &TableReferences,
    resolver: &Resolver,
) -> Vec<Option<ColumnTypeInfo>> {
    let env = TypeEnv::new(Some(table_references), resolver);
    result_columns
        .iter()
        .map(|result_column| {
            let info = if let Some(ty) = &result_column.values_type {
                expression_type(ty, resolver.schema())
            } else {
                match &result_column.expr {
                    ast::Expr::Column { table, column, .. }
                        if !reads_subquery(*table, table_references) =>
                    {
                        table_column_type(*table, *column, table_references, resolver.schema())
                    }
                    expr => expression_type(&type_of(expr, &env), resolver.schema()),
                }
            };
            let dialect_type =
                expr_dialect_type(&result_column.expr, Some(table_references), resolver);
            match info {
                Some(info) => Some(ColumnTypeInfo {
                    dialect_type,
                    ..info
                }),
                None => {
                    assert!(
                        dialect_type.is_none(),
                        "a column with a dialect type has a type name"
                    );
                    None
                }
            }
        })
        .collect()
}

/// The type information of result columns whose types are `types`, the
/// types that the typer of the statement gave them.
pub(super) fn typed_result_column_types(types: &[ast::ValueType]) -> Vec<Option<ColumnTypeInfo>> {
    types
        .iter()
        .map(|value_type| {
            // FIXME(pg-catalog): the name of the type is the dialect's
            // (format_type in PostgreSQL), and the typer has no method
            // that gives it. A client of a dialect that types reads
            // `dialect_type`.
            Some(ColumnTypeInfo {
                declared_name: String::new(),
                array_dimensions: 0,
                base_type: None,
                kind: ColumnTypeKind::Builtin,
                dialect_type: Some(value_type.ty),
            })
        })
        .collect()
}
