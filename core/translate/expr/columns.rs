use super::*;

/// Read a single column from a BTreeTable cursor, transparently computing
/// virtual generated columns inline instead of hitting `emit_column`.
/// All bulk column-reading call sites should use this instead of
/// `emit_column_or_rowid` directly.
#[expect(clippy::too_many_arguments)]
pub fn emit_table_column(
    program: &mut ProgramBuilder,
    cursor_id: CursorID,
    table_ref_id: TableInternalId,
    referenced_tables: &TableReferences,
    column: &Column,
    column_index: usize,
    target_register: usize,
    resolver: &Resolver,
) -> Result<()> {
    if column.is_virtual_generated() {
        return emit_virtual_column(
            program,
            cursor_id,
            table_ref_id,
            referenced_tables,
            column,
            target_register,
            resolver,
        );
    }
    emit_stored_column(program, cursor_id, column_index, target_register);
    maybe_apply_affinity(column, target_register, program);
    Ok(())
}

/// Computes a virtual generated column of the row under `cursor_id`.
pub(super) fn emit_virtual_column(
    program: &mut ProgramBuilder,
    cursor_id: CursorID,
    table_ref_id: TableInternalId,
    referenced_tables: &TableReferences,
    column: &Column,
    target_register: usize,
    resolver: &Resolver,
) -> Result<()> {
    let expr = column
        .bound_generated_expr()
        .expect("the column is generated");
    let end = program.allocate_label();
    program.emit_insn(Insn::IfNullRow {
        cursor_id,
        target_pc: end,
        dest: target_register,
    });
    let self_table_context = SelfTableContext::ForSelect {
        table_ref_id,
        referenced_tables: referenced_tables.clone(),
    };
    resolver.with_self_table_context(program, Some(&self_table_context), |program, _| {
        translate_expr_no_constant_opt(
            program,
            Some(referenced_tables),
            expr,
            target_register,
            resolver,
            NoConstantOptReason::RegisterReuse,
        )?;
        Ok(())
    })?;
    program.emit_column_affinity(target_register, column.affinity());
    program.preassign_label_to_next_insn(end);
    Ok(())
}

#[turso_macros::funnel(id = "table-column-read")]
pub fn emit_stored_column(
    program: &mut ProgramBuilder,
    cursor_id: CursorID,
    column_index: usize,
    target_register: usize,
) {
    program.emit_column_or_rowid(cursor_id, column_index, target_register);
}
