use crate::ast;
use crate::ast::TableInternalId;
use crate::translate::expr::{walk_expr, WalkControl};
use crate::translate::plan::{ColumnUsedMask, JoinedTable, TableReferences};
use crate::util::schema_expr_is_equivalent;
use crate::{schema::Index, sync::Arc, Result};

/// Find the selected index key that stores this complete expression.
///
/// GROUP BY and expression translation must use the same match rules.
pub(super) fn selected_expression_index<'a>(
    expr: &ast::Expr,
    table_references: &'a TableReferences,
) -> Option<(&'a JoinedTable, &'a Arc<Index>, usize)> {
    let (table_id, _) = single_table_column_usage(expr)?;
    let table = table_references.find_joined_table_by_internal_id(table_id)?;
    let index = table.op.index()?;
    let expression_position = index_expression_position(index, expr, table)?;
    Some((table, index, expression_position))
}

/// The position of the key of `index` that stores `expr`, a bound expression
/// of `table_reference`.
pub(super) fn index_expression_position(
    index: &Index,
    expr: &ast::Expr,
    table_reference: &JoinedTable,
) -> Option<usize> {
    // The key of a virtual generated column holds the column value, which
    // can differ from the value of its expression (by affinity or custom type
    // encoding). As in SQLite's whereIndexExprTrans, only a reference to the
    // column reads that key, so only key expressions are compared here.
    (0..index.columns.len())
        .position(|pos| schema_expr_is(index.bound_key_expr(pos), expr, table_reference))
}

/// Whether `schema_expr`, a stored bound expression of `table_reference`'s
/// schema, is the bound expression `expr` of the statement.
pub(super) fn schema_expr_is(
    schema_expr: Option<&ast::Expr>,
    expr: &ast::Expr,
    table_reference: &JoinedTable,
) -> bool {
    schema_expr.is_some_and(|schema_expr| {
        schema_expr_is_equivalent(schema_expr, table_reference.internal_id, expr)
    })
}

/// Determine whether an expression references columns from exactly one table
/// and, if so, which specific columns are used.
///
/// The optimizer only treats an expression index as covering if every column
/// required to compute that expression is satisfied by the index key itself.
/// This helper tells us:
///
/// - `a + b` on table `t` -> returns table `t` plus a mask for `a` and `b`.
/// - `t.a + u.b` -> returns `None` so we do not mis-apply a single-table expression index.
pub(super) fn single_table_column_usage(
    expr: &ast::Expr,
) -> Option<(TableInternalId, ColumnUsedMask)> {
    let mut table_id: Option<TableInternalId> = None;
    let mut columns = ColumnUsedMask::default();
    let mut ok = true;
    let _ = walk_expr(expr, &mut |e: &ast::Expr| -> Result<WalkControl> {
        if let ast::Expr::Column { table, column, .. } = e {
            if let Some(existing) = table_id {
                if existing != *table {
                    ok = false;
                    return Ok(WalkControl::SkipChildren);
                }
            } else {
                table_id = Some(*table);
            }
            columns.set(*column)?;
        }
        Ok(WalkControl::Continue)
    });

    if ok {
        table_id.map(|id| (id, columns))
    } else {
        None
    }
}

/// The columns that `expr`, a bound expression of one table, reads.
pub(super) fn expression_index_column_usage(expr: &ast::Expr) -> ColumnUsedMask {
    single_table_column_usage(expr)
        .map(|(_, columns_mask)| columns_mask)
        .unwrap_or_default()
}
