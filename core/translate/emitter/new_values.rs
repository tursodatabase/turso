use std::num::NonZeroUsize;

use crate::schema::{BTreeTable, ColumnLayout};
use crate::vdbe::affinity::Affinity;
use crate::vdbe::insn::Insn;
use crate::{turso_assert, Arc, Result};

use super::{ProgramBuilder, Resolver};

/// Which columns of a row hold a value that the statement gave. The other
/// columns hold stored values.
pub(in crate::translate) enum StatementValues {
    /// Every column, as in an INSERT.
    All,
    /// Some of the columns, as the SET columns of an UPDATE.
    Part,
    /// No column: the statement copies stored rows.
    Stored,
}

impl StatementValues {
    /// The values of a row that an INSERT writes.
    pub(in crate::translate) fn of_insert(program: &ProgramBuilder) -> Self {
        if program.flags.writes_stored_values() {
            Self::Stored
        } else {
            Self::All
        }
    }
}

/// Converts the values that a statement gave for a row of `table`, in the
/// registers that start at `start_reg`, to the input types of their columns:
/// affinity, or for a STRICT table the cast on assignment and then the type check.
pub(in crate::translate) fn emit_input_conversion(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table: &Arc<BTreeTable>,
    start_reg: usize,
    layout: &ColumnLayout,
    values: StatementValues,
) -> Result<()> {
    if table.is_strict {
        resolver.typing.assert_no_typer(
            "STRICT tables are a SQLite feature. Typed dialects cannot have STRICT tables.",
        );
        if let StatementValues::Stored = values {
            return Ok(());
        }
        program.emit_insn(Insn::TypeCheck {
            start_reg,
            count: layout.num_non_virtual_cols(),
            check_generated: false,
            table_reference: Arc::clone(table),
        });
        return Ok(());
    }
    if let StatementValues::Part = values {
        // UPDATE calls emit_row_affinity itself, earlier.
        return Ok(());
    }
    emit_row_affinity(program, table, start_reg, layout);
    Ok(())
}

/// Gives each value of a row of `table`, in the registers that start at `start_reg`, the affinity
/// of its column. The table is not STRICT.
pub(super) fn emit_row_affinity(
    program: &mut ProgramBuilder,
    table: &BTreeTable,
    start_reg: usize,
    layout: &ColumnLayout,
) {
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
        return;
    }
    if let Ok(count) = NonZeroUsize::try_from(layout.num_non_virtual_cols()) {
        program.emit_insn(Insn::Affinity {
            start_reg,
            count,
            affinities: affinities.map(|affinity| affinity.aff_mask()).collect(),
        });
    }
}

/// Emits a value for column `column_index` of `table` with `emit_value`, which
/// writes the register that it gets, and converts the value to the column's
/// input type, as [emit_input_conversion] converts the values of a row. Returns
/// the register of the value.
pub(in crate::translate) fn emit_converted_value(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table: &Arc<BTreeTable>,
    column_index: usize,
    emit_value: impl FnOnce(&mut ProgramBuilder, usize) -> Result<()>,
) -> Result<usize> {
    turso_assert!(
        table.columns()[column_index].value_type().is_none(),
        "the typer casts a value for a typed column"
    );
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
    emit_value(program, value_reg)?;
    emit_input_conversion(
        program,
        resolver,
        table,
        row_start,
        &layout,
        StatementValues::Part,
    )?;
    Ok(value_reg)
}

/// Checks the types of the generated columns of a STRICT `table` in the row
/// of registers at `start_reg`, as the type check before the write does. A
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
    if !table.columns().iter().any(|column| column.is_generated()) {
        return Ok(());
    }
    program.emit_insn(Insn::TypeCheck {
        start_reg,
        count: table.columns().len(),
        check_generated: true,
        table_reference: Arc::clone(table),
    });
    Ok(())
}
