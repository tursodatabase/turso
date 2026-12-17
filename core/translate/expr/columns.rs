use super::*;
use crate::translate::alter::add_column_leaves_default_unstored;
use crate::translate::emitter::gencol::emit_virtual_column_store;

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
            let table = match self_table_context {
                SelfTableContext::ForSelect {
                    table_ref_id,
                    referenced_tables,
                } => referenced_tables
                    .find_table_by_internal_id(*table_ref_id)
                    .and_then(|(_, table)| table.btree())
                    .expect("a virtual column read in a query belongs to a btree table in it"),
                SelfTableContext::ForDML { table, .. } => Arc::clone(table),
            };
            let source = super::expr_type::cast_source_of(
                expr,
                &super::expr_type::TypeEnv::new(referenced_tables, resolver),
                resolver.schema(),
            );
            emit_virtual_column_store(program, resolver, column, target_register, &table, source)?;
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
                // The typer gave the column its type, so it has no custom
                // type of the engine.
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
                (Some(default_expr), None) if column.is_engine_array() => {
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
    let has_field_label = program.allocate_label();
    program.emit_column_has_field(cursor_id, column_index, has_field_label);
    emit_encoded_default(
        program,
        column,
        default_expr,
        &table.name.key(),
        DefaultTarget::Register(target_register),
        resolver,
    )?;
    program.preassign_label_to_next_insn(has_field_label);
    Ok(())
}

/// The place where emit_encoded_default writes a DEFAULT.
pub(crate) enum DefaultTarget<'a> {
    /// A register that holds only the DEFAULT.
    Register(usize),
    /// The register of column `column_index` in an INSERT row that starts at
    /// `start_reg`. The DEFAULT replaces a NULL, so it also gets the input
    /// type check that a value of the statement gets.
    Row {
        table: &'a Arc<BTreeTable>,
        start_reg: usize,
        column_index: usize,
    },
}

/// Evaluates the DEFAULT of a custom-type column into `target` and encodes it
/// as the type stores it.
pub(crate) fn emit_encoded_default(
    program: &mut ProgramBuilder,
    column: &Column,
    default_expr: &ast::Expr,
    table_name: &str,
    target: DefaultTarget,
    resolver: &Resolver,
) -> Result<()> {
    let target_register = match &target {
        DefaultTarget::Register(register) => *register,
        DefaultTarget::Row {
            table,
            start_reg,
            column_index,
        } => table
            .column_layout()?
            .to_register(*start_reg, *column_index),
    };
    translate_expr_no_constant_opt(
        program,
        None,
        default_expr,
        target_register,
        resolver,
        NoConstantOptReason::RegisterReuse,
    )?;
    let source = super::expr_type::cast_source_of(
        default_expr,
        &super::expr_type::TypeEnv::new(None, resolver),
        resolver.schema(),
    );
    match target {
        DefaultTarget::Row {
            table,
            start_reg,
            column_index,
        } => {
            let mut only_this_column = ColumnMask::default();
            only_this_column.set(column_index)?;
            let mut sources = vec![crate::dialect::CastSource::Unnamed; table.columns().len()];
            sources[column_index] = source;
            crate::translate::emitter::new_values::emit_input_conversion(
                program,
                resolver,
                table,
                start_reg,
                &table.column_layout()?,
                crate::translate::emitter::new_values::StatementValues::Only(&only_this_column),
                &sources,
            )?;
        }
        DefaultTarget::Register(_) => {
            resolver.typing.refuse_engine_assignment()?;
            crate::translate::emitter::new_values::emit_assignment_cast(
                program,
                resolver,
                column,
                target_register,
                &|| source.clone(),
            )?
        }
    }
    emit_custom_type_encode_columns(
        program,
        resolver,
        std::slice::from_ref(column),
        target_register,
        None,
        table_name,
        &ColumnLayout::Identity { column_count: 1 },
    )
}
