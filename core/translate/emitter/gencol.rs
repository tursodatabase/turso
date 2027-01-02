use crate::schema::{BTreeTable, ColumnsTopologicalSort};
use crate::translate::expr::{
    emit_stored_column, maybe_apply_affinity, translate_expr, translate_expr_no_constant_opt,
    NoConstantOptReason,
};
use crate::vdbe::builder::{DmlColumnContext, SelfTableContext};
use crate::{Arc, Result};

use super::new_values::emit_generated_column_type_check;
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

/// Writes the generated columns of NEW, whose registers `new_row` maps, before a statement
/// fires its BEFORE triggers on a row of `table`. When the dialect computes them before the
/// triggers ([crate::dialect::WriteFacts::computes_generated_columns_before_triggers]), as SQLite
/// does, this computes them and checks their types. `start_reg` is the register of the first
/// column of the row. Else NEW holds NULL for them, as in PostgreSQL, and
/// [emit_generated_columns_after_before_triggers] computes them.
pub(in crate::translate) fn emit_generated_columns_before_triggers(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table: &Arc<BTreeTable>,
    new_row: &DmlColumnContext,
    start_reg: usize,
) -> Result<()> {
    if !table.has_generated_columns() {
        return Ok(());
    }
    if resolver
        .facts()
        .writes
        .computes_generated_columns_before_triggers
    {
        compute_generated_columns(
            program,
            &table.columns_topo_sort()?,
            new_row,
            resolver,
            table,
        )?;
        return emit_generated_column_type_check(program, table, start_reg);
    }
    for (idx, column) in table.columns().iter().enumerate() {
        if column.is_generated() {
            program.emit_null(new_row.to_column_reg(idx), None);
        }
    }
    Ok(())
}

/// Computes the generated columns of the row, whose registers `row` maps, after a statement
/// fires its BEFORE triggers on a row of `table`, when the dialect computes them only then, as
/// PostgreSQL does. So they come before the NOT NULL and CHECK constraints of the row, as in
/// PostgreSQL. The statement computes them again with the rest of the row, as in SQLite.
pub(in crate::translate) fn emit_generated_columns_after_before_triggers(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table: &Arc<BTreeTable>,
    row: &DmlColumnContext,
) -> Result<()> {
    if !table.has_generated_columns()
        || resolver
            .facts()
            .writes
            .computes_generated_columns_before_triggers
    {
        return Ok(());
    }
    // The registers held NULL in the triggers, and a trigger can assign a
    // generated column, so a constant expression is loaded for each row.
    emit_generated_columns(
        program,
        &table.columns_topo_sort()?,
        row,
        resolver,
        table,
        GeneratedColumns::All,
        Some(NoConstantOptReason::GeneratedAfterTriggers),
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
        None,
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
        None,
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum GeneratedColumns {
    All,
    VirtualOnly,
}

/// Computes the generated columns that `which` selects. A constant expression is loaded one time
/// for the program, unless `no_constant_opt` gives the reason to load it for each row.
fn emit_generated_columns(
    program: &mut ProgramBuilder,
    columns: &ColumnsTopologicalSort<'_>,
    dml_ctx: &DmlColumnContext,
    resolver: &Resolver,
    table: &Arc<BTreeTable>,
    which: GeneratedColumns,
    no_constant_opt: Option<NoConstantOptReason>,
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
            match no_constant_opt {
                Some(reason) => {
                    translate_expr_no_constant_opt(
                        program, None, expr, target_reg, resolver, reason,
                    )?;
                }
                None => {
                    translate_expr(program, None, expr, target_reg, resolver)?;
                }
            }
            program.emit_column_affinity(target_reg, column.affinity());
        }
        Ok(())
    })
}
