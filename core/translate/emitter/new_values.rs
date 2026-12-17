use std::num::NonZeroUsize;

use crate::ast;
use crate::dialect::{CastContext, CastDecision, CastSource, Untyped};
use crate::schema::{BTreeTable, Column, ColumnLayout};
use crate::translate::expr::{
    emit_custom_type_encode_columns, translate_expr_no_constant_opt, NoConstantOptReason,
};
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

// FIXME: Each statement still emits its own NOT NULL checks, ENCODE and last type check. INSERT, UPDATE and ON CONFLICT DO UPDATE order them differently, also on a table with no array column, so one order for all would change which error SQLite reports first.
/// Converts the values that a statement gave for a row of `table`, in the
/// registers that start at `start_reg`, to the input types of their columns:
/// affinity, or for a STRICT table the cast on assignment and then
/// the type check, which needs the converted values.
// INSERT, UPDATE, UPSERT and ALTER convert new values only here, so the
// cast, the type check and their order are the same for each statement
// (PR 12382). Insn::TypeCheck is not banned: the check
// after ENCODE (BTreeTable::type_check_table_ref) is a different step.
#[turso_macros::funnel(
    id = "input-conversion",
    bans = ["$T::input_type_check_table_ref($$$)"],
    scope = ["core/translate/**/*.rs"],
)]
pub(in crate::translate) fn emit_input_conversion(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table: &Arc<BTreeTable>,
    start_reg: usize,
    layout: &ColumnLayout,
    values: StatementValues,
) -> Result<()> {
    if table.is_strict {
        // The typer of a statement converts each value to the type of its
        // column when the statement is bound (StatementTyper::assign). It
        // has no rule for the cast and the type check of a STRICT table.
        // What holds this: core refuses a STRICT table whose columns get
        // their types from a typer (declared_value_type in core/schema.rs),
        // so a STRICT table is a table of the engine. The PostgreSQL
        // frontend refuses INSERT, UPDATE and DELETE on its own STRICT
        // catalog tables by the name of the target of the statement.
        // Not proven: that no trigger and no foreign key action of a typed
        // statement writes a STRICT table of the engine, and that a typed
        // statement of another dialect that types writes no such table.
        resolver.typing.assert_untyped(
            "a statement with a typer writes no STRICT table: core refuses a typed STRICT table, and the dialect refuses a write to a table of the engine",
        );
        let only_columns = match values {
            StatementValues::Stored => return Ok(()),
            StatementValues::All => None,
            StatementValues::Only(columns) => Some(columns),
        };
        for (i, column) in table.columns().iter().enumerate() {
            let statement_gave_value = match only_columns {
                Some(columns) => columns.get(i),
                None => !column.is_generated(),
            };
            if statement_gave_value {
                let source = || sources.get(i).cloned().unwrap_or(CastSource::Unnamed);
                let reg = layout.to_register(start_reg, i);
                emit_assignment_cast(program, resolver, column, reg, &source)?;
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
    if let StatementValues::Only(_) = values {
        // UPDATE gives the new values their affinity itself, earlier.
        return Ok(());
    }
    let affinities = table
        .columns()
        .iter()
        .filter(|column| !column.is_virtual_generated())
        .map(|column| column.affinity());
    // A column with a type of a dialect has no affinity
    // (Column::set_value_type): the typer of the statement converted its
    // value when the statement was bound.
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

/// Checks the types of the generated columns of a STRICT `table` in the row
/// of registers at `start_reg`, as the type check after ENCODE does. A
/// statement calls this after it computes the generated columns in the stored
/// form for its BEFORE triggers: SQLite checks the types of the row before it
/// fires them, so a generated value of a wrong type fails before a trigger
/// runs.
pub(in crate::translate) fn emit_generated_column_type_check(
    program: &mut ProgramBuilder,
    table: &Arc<BTreeTable>,
    start_reg: usize,
) -> Result<()> {
    if !table.is_strict {
        return Ok(());
    }
    let mut generated = ColumnMask::default();
    for (index, column) in table.columns().iter().enumerate() {
        if column.is_generated() {
            generated.set(index)?;
        }
    }
    if generated.is_empty() {
        return Ok(());
    }
    // The check reads only the generated columns: the row keeps the text of
    // an array that the statement gives until the array is encoded after
    // the triggers, and this check refuses that text. The other values
    // were converted already or come from the table.
    program.emit_insn(Insn::TypeCheck {
        start_reg,
        count: table.columns().len(),
        check_generated: true,
        table_reference: BTreeTable::type_check_table_ref(table, Some(&generated)),
    });
    Ok(())
}
