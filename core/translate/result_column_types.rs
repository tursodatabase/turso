//! The type information `Statement::get_column_type_info` reports for each result
//! column. It is worked out while the statement is compiled, when the tables,
//! registers and types the result columns refer to are known.

use crate::ast;

use crate::statement::ColumnTypeInfo;

/// The type information of result columns with the typer's `types`.
pub(super) fn typed_result_column_types(types: &[ast::ValueType]) -> Vec<Option<ColumnTypeInfo>> {
    types
        .iter()
        .map(|value_type| {
            Some(ColumnTypeInfo {
                dialect_type: Some(value_type.ty),
            })
        })
        .collect()
}
