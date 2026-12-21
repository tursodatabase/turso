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
            emit_stored_column(program, cursor_id, column_index, target_register, resolver)?;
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
    resolver: &Resolver,
) -> Result<()> {
    let table = program.btree_table_from_cursor(cursor_id).map(Arc::clone);
    // A row written before ADD COLUMN reads the column's default, which must be
    // turned into what the column stores: an array is stored as a record blob,
    // and a custom type stores what its ENCODE and COERCE return.
    let encoded_default = match table.as_ref() {
        Some(table) => {
            let column = &table.columns()[column_index];
            let custom_type = match column.value_type() {
                // The typer gave the column its type, so it has no SQLite custom type.
                Some(_) => None,
                None => resolver
                    .schema()
                    .resolve_type(&column.ty_str, table.is_strict)?,
            };
            // Only a row written before ADD COLUMN lacks the column, and ADD
            // COLUMN leaves only a constant default unstored. Every row stores
            // a column with another default, so that default is not compiled
            // here. Its compilation can fail when the rows are fine: a
            // dialect can change what a function that the default calls
            // stands for.
            let unstored_default = column.bound_default().filter(|_| {
                column
                    .default
                    .as_ref()
                    .is_some_and(|default| add_column_leaves_default_unstored(default))
            });
            match (unstored_default, custom_type) {
                (Some(default_expr), Some(_)) => Some((table, column, default_expr)),
                (Some(default_expr), None) if column.is_array() => {
                    Some((table, column, default_expr))
                }
                // A plain column's default is stored as written; without a
                // DEFAULT, a row written before ADD COLUMN reads NULL.
                (Some(_), None) | (None, _) => None,
            }
        }
        None => None,
    };
    let Some((table, column, default_expr)) = encoded_default else {
        program.emit_column_or_rowid(cursor_id, column_index, target_register);
        return Ok(());
    };
    program.flags.set_suppress_column_default(true);
    program.emit_column_or_rowid(cursor_id, column_index, target_register);
}
