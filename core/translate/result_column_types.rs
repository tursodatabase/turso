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
