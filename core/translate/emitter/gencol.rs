use crate::schema::{BTreeTable, ColumnsTopologicalSort};
use crate::translate::expr::{emit_stored_column, maybe_apply_affinity, translate_expr};
use crate::vdbe::builder::{DmlColumnContext, SelfTableContext};
use crate::{Arc, Result};

use super::{ProgramBuilder, Resolver};

/// Read the row at `cursor_id` into `column_regs`: each stored column once, then each
/// virtual column, computed from those registers in dependency order.
pub(in crate::translate) fn emit_row_from_cursor(
    program: &mut ProgramBuilder,
    table: &Arc<BTreeTable>,
    cursor_id: usize,
    column_regs: &[usize],
    resolver: &Resolver,
) -> Result<()> {
    let columns = table.columns();
    for (idx, column) in columns.iter().enumerate() {
        if !column.is_virtual_generated() {
            emit_stored_column(program, cursor_id, idx, column_regs[idx]);
            maybe_apply_affinity(column, column_regs[idx], program);
        }
    }
    if !table.has_virtual_columns() {
        return Ok(());
    }
    let dml_ctx = DmlColumnContext::from_column_reg_mapping(
        columns.iter().zip(column_regs.iter().copied()),
        None,
    );
    compute_virtual_columns(
        program,
        &table.columns_topo_sort()?,
        &dml_ctx,
        resolver,
        table,
    )
}

/// Emit bytecode to compute the generated columns of a row being written, in dependency order.
///
/// INSERT, UPDATE and UPSERT use it to compute every generated column of the new row, also the
/// virtual columns that nothing reads:
///
/// - Possible optimization: skip a virtual column that no index, CHECK, NOT NULL, foreign key,
///   trigger or RETURNING reads.
/// - Why we do not skip it: SQLite computes every generated column of the new row before the
///   BEFORE triggers fire, and an error in one of them stops the statement. With
///   `d AS (abs(a))`, `INSERT INTO t(a) VALUES (-9223372036854775808)` fails with "integer
///   overflow", also when nothing reads `d`. The `gencol_error_order_*` tests check this.
/// - How to skip safely: skip such a column only if its expression cannot fail, for example
///   column references, literals, arithmetic, comparisons, CASE, COALESCE and CAST. JSON
///   functions can fail, so a column that extracts a field from a JSON document is still
///   computed.
#[turso_macros::trace_stack]
pub(in crate::translate) fn compute_generated_columns(
    program: &mut ProgramBuilder,
    columns: &ColumnsTopologicalSort<'_>,
    dml_ctx: &DmlColumnContext,
    resolver: &Resolver,
    table: &Arc<BTreeTable>,
) -> Result<()> {
    emit_generated_columns(
        program,
        columns,
        dml_ctx,
        resolver,
        table,
        GeneratedColumns::All,
    )
}

/// Emit bytecode to compute virtual generated columns for a row.
#[turso_macros::trace_stack]
pub(in crate::translate) fn compute_virtual_columns(
    program: &mut ProgramBuilder,
    columns: &ColumnsTopologicalSort<'_>,
    dml_ctx: &DmlColumnContext,
    resolver: &Resolver,
    table: &Arc<BTreeTable>,
) -> Result<()> {
    emit_generated_columns(
        program,
        columns,
        dml_ctx,
        resolver,
        table,
        GeneratedColumns::VirtualOnly,
    )
}

/// Which generated columns a step reads or writes.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::translate) enum GeneratedColumns {
    All,
    /// Only the VIRTUAL generated columns. SQLite checks their types when it
    /// computes them, and the types of the STORED ones at the conversion of
    /// the whole row ([super::new_values::RowConversion::row]).
    VirtualOnly,
}

fn emit_generated_columns(
    program: &mut ProgramBuilder,
    columns: &ColumnsTopologicalSort<'_>,
    dml_ctx: &DmlColumnContext,
    resolver: &Resolver,
    table: &Arc<BTreeTable>,
    which: GeneratedColumns,
) -> Result<()> {
    let ctx = SelfTableContext::ForDML {
        dml_ctx: dml_ctx.clone(),
        table: Arc::clone(table),
    };
    resolver.with_self_table_context(program, Some(&ctx), |program, _| {
        for (idx, column) in columns.iter() {
            let Some(expr) = column
                .bound_generated_expr()
                .filter(|_| column.is_virtual_generated() || which == GeneratedColumns::All)
            else {
                continue;
            };
            let target_reg = dml_ctx.to_column_reg(idx);
            translate_expr(program, None, expr, target_reg, resolver)?;
            program.emit_column_affinity(target_reg, column.affinity());
        }
        Ok(())
    })
}
