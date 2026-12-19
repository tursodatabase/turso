//! The type information `Statement::get_column_type_info` reports for each result
//! column. Worked out at compile time, when the result column types are known.

use crate::ast;

use crate::statement::{ColumnTypeInfo, ColumnTypeKind};

/// The type information of result columns with typer types `types`.
pub(super) fn typed_result_column_types(types: &[ast::ValueType]) -> Vec<Option<ColumnTypeInfo>> {
    types
        .iter()
        .map(|value_type| {
            // FIXME(pg-catalog): the type name is the dialect's (format_type), and the typer
            // does not return it. A typed dialect's client reads `dialect_type`.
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
