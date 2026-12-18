use super::*;

/// Evaluate an index expression in INSERT, UPDATE or UPSERT from the row's stored values
/// (`row`) and its rowid (`rowid_reg`).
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

/// Evaluate a partial index WHERE in a DML context. `dest_reg` gets 1 when the row
/// belongs in the index, else 0. As in SQLite, AND and OR short-circuit.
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

/// Runs `emit` with schema expression columns reading the row from `row` and `rowid_reg`.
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
