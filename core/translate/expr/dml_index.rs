use super::*;

/// Evaluate an index expression in a DML context (INSERT/UPDATE/UPSERT) from
/// the row's stored values in the registers that `row` gives for each column,
/// and its rowid in `rowid_reg`.
pub(crate) fn emit_dml_expr_index_value<'a>(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    expr: &ast::Expr,
    row: impl Iterator<Item = (&'a Column, usize)>,
    rowid_reg: usize,
    table: &Arc<BTreeTable>,
    dest_reg: usize,
) -> Result<()> {
    with_dml_row(program, resolver, row, rowid_reg, table, |program| {
        translate_expr(program, None, expr, dest_reg, resolver)?;
        Ok(())
    })
}

/// Evaluate the WHERE clause `expr` of a partial index in a DML context, as
/// [emit_dml_expr_index_value()] evaluates an index expression. `dest_reg` is
/// set to 1 when the row belongs in the index, and to 0 when the clause is
/// false or NULL. As in SQLite, the clause is coded as jumps, so an AND or OR
/// does not run an operand that cannot change its result.
pub(crate) fn emit_dml_partial_index_where<'a>(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    expr: &ast::Expr,
    row: impl Iterator<Item = (&'a Column, usize)>,
    rowid_reg: usize,
    table: &Arc<BTreeTable>,
    dest_reg: usize,
) -> Result<()> {
    with_dml_row(program, resolver, row, rowid_reg, table, |program| {
        emit_schema_condition_flag(
            program,
            &TableReferences::new_empty(),
            expr,
            dest_reg,
            resolver,
        )
    })
}

/// Runs `emit` with the columns of a schema expression reading the row in
/// the registers that `row` gives for each column, and in `rowid_reg`.
fn with_dml_row<'a>(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    row: impl Iterator<Item = (&'a Column, usize)>,
    rowid_reg: usize,
    table: &Arc<BTreeTable>,
    emit: impl FnOnce(&mut ProgramBuilder) -> Result<()>,
) -> Result<()> {
    let ctx = SelfTableContext::ForDML {
        dml_ctx: DmlColumnContext::from_column_reg_mapping(
            row,
            Some(rowid_reg),
            DmlRowForm::Stored,
        ),
        table: Arc::clone(table),
    };
    resolver.with_self_table_context(program, Some(&ctx), |program, _| emit(program))
}
