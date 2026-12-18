use std::num::NonZeroUsize;

use crate::schema::{BTreeTable, ColumnLayout};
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
        resolver.typing.assert_untyped(
            "STRICT tables are a SQLite feature. Typed dialects cannot have STRICT tables.",
        );
        let only_columns = match values {
            StatementValues::Stored => return Ok(()),
            StatementValues::All => None,
            StatementValues::Only(columns) => Some(columns),
        };
        program.emit_insn(Insn::TypeCheck {
            start_reg,
            count: layout.num_non_virtual_cols(),
            check_generated: false,
            table_reference: BTreeTable::input_type_check_table_ref(table, only_columns)?,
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
    // Typed columns have no affinity. The typer already converted their values.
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
