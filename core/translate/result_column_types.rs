//! The type information `Statement::get_column_type_info` reports for each result
//! column. It is worked out while the statement is compiled, when the types
//! of the result columns are known.

use crate::ast;

use crate::statement::{ColumnTypeInfo, ColumnTypeKind};

/// The type information of result columns whose types are `types`, the
/// types that the typer of the statement gave them.
pub(super) fn typed_result_column_types(types: &[ast::ValueType]) -> Vec<Option<ColumnTypeInfo>> {
    types
        .iter()
        .map(|value_type| {
            // FIXME(pg-catalog): the type name is the dialect's (format_type), and the typer
            // cannot give it. A typed dialect's client reads `dialect_type`.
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
