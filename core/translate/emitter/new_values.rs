use std::num::NonZeroUsize;

use crate::ast;
use crate::dialect::{CastContext, CastDecision, CastSource};
use crate::schema::{BTreeTable, Column, ColumnLayout};
use crate::translate::expr::{translate_expr_no_constant_opt, NoConstantOptReason};
use crate::translate::plan::ColumnMask;
use crate::vdbe::affinity::Affinity;
use crate::vdbe::insn::Insn;
use crate::{Arc, Result};

use super::{ProgramBuilder, Resolver};

/// Which columns of a row hold a value that the statement gave. The other
/// columns hold stored values.
pub(crate) enum StatementValues<'a> {
    /// Every column, as in an INSERT.
    All,
    /// The columns of the mask, as the SET columns of an UPDATE.
    Only(&'a ColumnMask),
    /// The columns of the mask, which an assignment to NEW in a trigger
    /// gave. The dialect converts them as a procedural language converts an
    /// assigned value (see [CastContext::ProceduralAssignment]).
    Assigned(&'a ColumnMask),
    /// No column: the statement copies stored rows.
    Stored,
}

impl StatementValues<'_> {
    /// The values of a row that an INSERT writes.
    pub(crate) fn of_insert(program: &ProgramBuilder) -> Self {
        if program.flags.writes_stored_values() {
            Self::Stored
        } else {
            Self::All
        }
    }
}

// FIXME: Each statement still emits its own NOT NULL checks, ENCODE and last type check. INSERT, UPDATE and ON CONFLICT DO UPDATE order them differently, also on a table with no custom type, so one order for all would change which error SQLite reports first.
/// Converts the values that a statement gave for a row of `table`, in the
/// registers that start at `start_reg`, to the input types of their columns:
/// affinity, or for a STRICT table the dialect's cast on assignment and then
/// the type check, which needs the converted values. For
/// [StatementValues::Assigned], the cast is the one of an assignment in a
/// procedural language. `sources` has the source
/// of the value of each column of the table, and a column past its end has a
/// value with no known source type.
// INSERT, UPDATE, UPSERT and ALTER convert new values only here and in
// assignment_cast, so the cast, the type check and their order are the same
// for each statement (PR 12382). Insn::TypeCheck is not banned: the check
// after ENCODE (BTreeTable::type_check_table_ref) is a different step.
#[turso_macros::funnel(
    id = "input-conversion",
    bans = ["$T::input_type_check_table_ref($$$)", "CastContext::Assignment"],
    scope = ["core/translate/**/*.rs"],
)]
pub(crate) fn emit_input_conversion(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table: &Arc<BTreeTable>,
    start_reg: usize,
    layout: &ColumnLayout,
    values: StatementValues,
    sources: &[CastSource],
) -> Result<()> {
    if table.is_strict {
        let (only_columns, context) = match values {
            StatementValues::Stored => return Ok(()),
            StatementValues::All => (None, CastContext::Assignment),
            StatementValues::Only(columns) => (Some(columns), CastContext::Assignment),
            StatementValues::Assigned(columns) => {
                (Some(columns), CastContext::ProceduralAssignment)
            }
        };
        for (i, column) in table.columns().iter().enumerate() {
            let statement_gave_value = match only_columns {
                Some(columns) => columns.get(i),
                None => !column.is_generated(),
            };
            if statement_gave_value {
                let source = || sources.get(i).cloned().unwrap_or(CastSource::Unnamed);
                let reg = layout.to_register(start_reg, i);
                emit_cast(program, resolver, column, reg, &source, context)?;
            }
        }
        program.emit_insn(Insn::TypeCheck {
            start_reg,
            count: layout.num_non_virtual_cols(),
            check_generated: false,
            table_reference: BTreeTable::input_type_check_table_ref(
                table,
                resolver.schema(),
                only_columns,
            )?,
        });
        return Ok(());
    }
    if let StatementValues::Only(_) | StatementValues::Assigned(_) = values {
        // UPDATE and an assignment give the new values their affinity
        // themselves, earlier.
        return Ok(());
    }
    let affinities = table
        .columns()
        .iter()
        .filter(|column| !column.is_virtual_generated())
        .map(|column| column.affinity());
    if affinities
        .clone()
        .all(|affinity| affinity == Affinity::Blob)
    {
        return Ok(());
    }
    if let Ok(count) = NonZeroUsize::try_from(layout.num_non_virtual_cols()) {
        program.emit_insn(Insn::Affinity {
            start_reg,
            count,
            affinities: affinities.map(|affinity| affinity.aff_mask()).collect(),
        });
    }
    Ok(())
}

/// Emits a value for column `column_index` of `table` with `emit_value`, which
/// writes the register that it gets and returns the source of the value, and
/// converts the value from the type of that source to the input type of the
/// column, as [emit_input_conversion] converts an assigned value. Returns the
/// register of the converted value.
pub(crate) fn emit_converted_value(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table: &Arc<BTreeTable>,
    column_index: usize,
    emit_value: impl FnOnce(&mut ProgramBuilder, usize) -> Result<CastSource>,
) -> Result<usize> {
    if !table.is_strict {
        let reg = program.alloc_register();
        emit_value(program, reg)?;
        let affinity = table.columns()[column_index].affinity();
        if affinity != Affinity::Blob {
            program.emit_insn(Insn::Affinity {
                start_reg: reg,
                count: NonZeroUsize::MIN,
                affinities: std::iter::once(affinity.aff_mask()).collect(),
            });
        }
        return Ok(reg);
    }
    // emit_input_conversion converts a row, so the value goes into a row of
    // registers of its own, in the register of its column. The conversion
    // reads only that register.
    let layout = table.column_layout()?;
    let row_start = program.alloc_registers(table.columns().len());
    let value_reg = layout.to_register(row_start, column_index);
    let source = emit_value(program, value_reg)?;
    let mut column = ColumnMask::default();
    column.set(column_index)?;
    let mut sources = vec![CastSource::Unnamed; table.columns().len()];
    sources[column_index] = source;
    emit_input_conversion(
        program,
        resolver,
        table,
        row_start,
        &layout,
        StatementValues::Assigned(&column),
        &sources,
    )?;
    Ok(value_reg)
}

/// Converts the value in `reg` to the type of `column` as the dialect does a
/// cast on assignment. `source` gives the source of the value.
#[turso_macros::funnel(id = "input-conversion")]
pub(crate) fn emit_assignment_cast(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    column: &Column,
    reg: usize,
    source: &dyn Fn() -> CastSource,
) -> Result<()> {
    emit_cast(
        program,
        resolver,
        column,
        reg,
        source,
        CastContext::Assignment,
    )
}

/// Converts the value in `reg` to the type of `column` as the dialect does a
/// cast in `context`. `source` gives the source of the value.
fn emit_cast(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    column: &Column,
    reg: usize,
    source: &dyn Fn() -> CastSource,
    context: CastContext,
) -> Result<()> {
    let converted = if column.is_array() {
        None
    } else {
        cast_on_assignment(&ast::Expr::register(reg), source, column, resolver, context)?
    };
    let Some(converted) = converted else {
        crate::translate::expr::emit_output_for_assignment(
            program,
            source(),
            column,
            reg,
            resolver,
        )?;
        return Ok(());
    };
    translate_expr_no_constant_opt(
        program,
        None,
        &converted,
        reg,
        resolver,
        NoConstantOptReason::RegisterReuse,
    )?;
    Ok(())
}

/// `value`, an element of an array that `column` holds, converted to the type
/// of its elements as the dialect does a cast on assignment, or None when the
/// dialect leaves it to the rules of the engine. An element is a text that
/// nothing has read yet.
#[turso_macros::funnel(id = "input-conversion")]
pub(crate) fn element_assignment_cast(
    value: &ast::Expr,
    column: &Column,
    resolver: &Resolver,
) -> Result<Option<ast::Expr>> {
    cast_on_assignment(
        value,
        &|| CastSource::Untyped,
        column,
        resolver,
        CastContext::Assignment,
    )
}

/// `value` converted to the type of `column` as the dialect does a cast on
/// assignment, or None when the dialect leaves the value to the rules of the
/// engine: the type check and the ENCODE of the column.
#[turso_macros::funnel(id = "input-conversion")]
pub(crate) fn assignment_cast(
    value: &ast::Expr,
    source: &dyn Fn() -> CastSource,
    column: &Column,
    resolver: &Resolver,
) -> Result<Option<ast::Expr>> {
    if column.is_array() {
        return Ok(None);
    }
    cast_on_assignment(value, source, column, resolver, CastContext::Assignment)
}

/// `value` converted to the type of `column` as the dialect does a cast in
/// `context`, or None when the dialect leaves the value to the rules of the
/// engine.
#[turso_macros::funnel(id = "input-conversion")]
fn cast_on_assignment(
    value: &ast::Expr,
    source: &dyn Fn() -> CastSource,
    column: &Column,
    resolver: &Resolver,
    context: CastContext,
) -> Result<Option<ast::Expr>> {
    if column.ty_str.is_empty() {
        return Ok(None);
    }
    let target = crate::translate::expr::expr_type::type_ref_of_name(
        &column.ty_str,
        0,
        crate::translate::expr::expr_type::column_modifiers(column),
        resolver.schema(),
    );
    let applied = resolver
        .catalog
        .dialect
        .apply_cast(value, source, &target, context)?;
    Ok(match applied {
        CastDecision::Applied(converted) => Some(converted),
        CastDecision::EngineRules => None,
    })
}
