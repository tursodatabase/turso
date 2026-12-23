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
    do_emit_table_column(
        program,
        cursor_id,
        &SelfTableContext::ForSelect {
            table_ref_id,
            referenced_tables: referenced_tables.clone(),
        },
        Some(referenced_tables),
        column,
        column_index,
        target_register,
        resolver,
    )
}

#[inline(always)]
#[expect(clippy::too_many_arguments)]
pub(super) fn do_emit_table_column(
    program: &mut ProgramBuilder,
    cursor_id: CursorID,
    self_table_context: &SelfTableContext,
    referenced_tables: Option<&TableReferences>,
    column: &Column,
    column_index: usize,
    target_register: usize,
    resolver: &Resolver,
) -> Result<()> {
    match column.generated_type() {
        GeneratedType::Virtual { .. } => {
            let expr = column
                .bound_generated_expr()
                .expect("the column is generated");
            let end_column_emission = match self_table_context {
                SelfTableContext::ForSelect { .. } => {
                    let end = program.allocate_label();
                    program.emit_insn(Insn::IfNullRow {
                        cursor_id,
                        target_pc: end,
                        dest: target_register,
                    });
                    Some(end)
                }
                SelfTableContext::ForDML { .. } => None,
            };
            resolver.with_self_table_context(program, Some(self_table_context), |program, _| {
                if end_column_emission.is_some() {
                    translate_expr_no_constant_opt(
                        program,
                        referenced_tables,
                        expr,
                        target_register,
                        resolver,
                        NoConstantOptReason::RegisterReuse,
                    )?;
                } else {
                    translate_expr(program, referenced_tables, expr, target_register, resolver)?;
                }
                Ok(())
            })?;
            program.emit_column_affinity(target_register, column.affinity());
            if let Some(end) = end_column_emission {
                program.preassign_label_to_next_insn(end);
            }
        }
        _ => {
            emit_stored_column(program, cursor_id, column_index, target_register);
            maybe_apply_affinity(column, target_register, program);
        }
    }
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
