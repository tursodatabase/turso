use std::num::NonZeroUsize;

use crate::schema::{BTreeTable, Column, ColumnLayout};
use crate::vdbe::affinity::Affinity;
use crate::vdbe::insn::{Insn, TypeCheckColumns};
use crate::{turso_assert, Arc, Result};

use super::{ProgramBuilder, Resolver};

/// Where the values of a new row come from.
#[derive(Clone, Copy)]
pub(in crate::translate) enum StatementValues {
    /// The statement gives the values of some or all of the columns.
    Given,
    /// The statement copies stored rows.
    Stored,
}

impl StatementValues {
    /// The values of a row that an INSERT writes.
    pub(in crate::translate) fn of_insert(program: &ProgramBuilder) -> Self {
        if program.flags.writes_stored_values() {
            Self::Stored
        } else {
            Self::Given
        }
    }
}

/// The point at which a statement converts a new row to the types of its
/// columns: SQLite's `sqlite3TableAffinity`, which gives the affinity or, in a
/// STRICT table, checks the types. The points are in the order in which the
/// statement gets to them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::translate) enum RowConversionPoint {
    BeforeNotNullChecks,
    /// After the NOT NULL checks and before the CHECK constraints, also when
    /// the statement evaluates none.
    BeforeCheckConstraints,
    /// After the conflict check of the rowid and before the first index, so
    /// that a conflict can skip a row that has a value of a wrong type.
    AfterRowidCheck,
}

/// What [row_conversion] must know about the statement that writes a row.
#[derive(Clone, Copy)]
pub(in crate::translate) struct RowWrite {
    /// Whether BEFORE triggers read the registers of the row itself. The
    /// BEFORE triggers of an INSERT read a converted copy of the row, as in
    /// SQLite, unless they assign NEW, which SQLite triggers cannot do.
    pub(in crate::translate) before_triggers_read_row: bool,
    pub(in crate::translate) evaluates_checks: bool,
    /// Whether a conflict check of the rowid runs that can use a row that is
    /// not converted yet: it skips the row or fails, and it runs before every
    /// index check.
    pub(in crate::translate) checks_rowid_first: bool,
}

/// When a statement converts a new row to the types of its columns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::translate) struct RowConversion {
    /// Whether the statement converts the values that it gives before the NOT
    /// NULL checks, because generated columns or BEFORE triggers read them.
    pub(in crate::translate) given_values_before_not_null: bool,
    /// The point at which the whole row is converted, as SQLite's
    /// `bAffinityDone`. In a STRICT table, the types of the STORED generated
    /// columns are checked here, as SQLite does from 3.51.
    pub(in crate::translate) row: RowConversionPoint,
}

/// When a statement converts a new row of `table`, as in SQLite.
///
/// In SQLite, sqlite3GenerateConstraintChecks converts the whole row before
/// the first CHECK constraint that it evaluates or, without one, before the
/// first index that it writes or before the record (`bAffinityDone`). The
/// given values are converted earlier when a step before these checks reads
/// them: the generated columns (sqlite3ComputeGeneratedColumns, which does not
/// check the STORED generated columns yet) and the BEFORE triggers of an
/// UPDATE.
pub(in crate::translate) fn row_conversion(
    resolver: &Resolver,
    table: &BTreeTable,
    write: RowWrite,
) -> RowConversion {
    let row = if resolver.facts().writes.converts_new_row_before_constraints {
        RowConversionPoint::BeforeNotNullChecks
    } else if write.evaluates_checks || !write.checks_rowid_first {
        RowConversionPoint::BeforeCheckConstraints
    } else {
        RowConversionPoint::AfterRowidCheck
    };

    RowConversion {
        given_values_before_not_null: row == RowConversionPoint::BeforeNotNullChecks
            || write.before_triggers_read_row
            || table.columns().iter().any(Column::is_generated),
        row,
    }
}

/// Converts the whole row of `table` in the registers at `start_reg`, at
/// [RowConversion::row]. In a STRICT table, this checks the types of the
/// STORED generated columns too, and of the VIRTUAL ones unless
/// `virtual_checked_early`: [emit_virtual_column_type_check] checked them when
/// they were computed.
#[expect(clippy::too_many_arguments)]
pub(in crate::translate) fn emit_row_conversion(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table: &Arc<BTreeTable>,
    start_reg: usize,
    layout: &ColumnLayout,
    values: StatementValues,
    conversion: RowConversion,
    virtual_checked_early: bool,
) -> Result<()> {
    if table.is_strict {
        let columns = if virtual_checked_early {
            TypeCheckColumns::ExceptVirtualGenerated
        } else {
            TypeCheckColumns::All
        };
        emit_type_check(program, table, start_reg, columns);
        return Ok(());
    }

    if conversion.given_values_before_not_null {
        return Ok(());
    }

    emit_input_conversion(program, resolver, table, start_reg, layout, values)
}

/// Converts the values that a statement gave for a row of `table`, in the
/// registers that start at `start_reg`, to the input types of their columns:
/// affinity, or for a STRICT table the cast on assignment and then the type check.
/// A table that is not STRICT gives each stored column its affinity, whatever
/// `values` is, as sqlite3TableAffinity does for a whole row; a stored value
/// keeps its type under its affinity.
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

        emit_type_check(program, table, start_reg, TypeCheckColumns::Given);
        return Ok(());
    }

    // Typed columns have no affinity. The typer already converted their values.
    if table
        .columns()
        .iter()
        .filter(|column| !column.is_virtual_generated())
        .all(|column| column.affinity() == Affinity::Blob)
    {
        return Ok(());
    }
    if let Ok(count) = NonZeroUsize::try_from(layout.num_non_virtual_cols()) {
        program.emit_insn(Insn::Affinity {
            start_reg,
            count,
            affinities: layout.record_affinities(table.columns()),
        });
    }
    Ok(())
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
        StatementValues::Given,
    )?;
    Ok(value_reg)
}

/// Checks the types of the generated columns of `table` in the row of
/// registers at `start_reg`, before the BEFORE triggers of a statement fire.
/// SQLite checks the types of the row before it fires them, so a generated
/// value of a wrong type fails before a trigger runs. As in SQLite, the
/// VIRTUAL columns are checked first.
pub(in crate::translate) fn emit_generated_column_type_checks(
    program: &mut ProgramBuilder,
    table: &Arc<BTreeTable>,
    start_reg: usize,
) {
    emit_virtual_column_type_check(program, table, start_reg);

    if table.is_strict && table.columns().iter().any(Column::is_stored_generated) {
        // The columns that are not generated were converted already, so the
        // check does not change them.
        emit_type_check(
            program,
            table,
            start_reg,
            TypeCheckColumns::ExceptVirtualGenerated,
        );
    }
}

/// Checks the types of the VIRTUAL generated columns of `table`, if it is
/// STRICT, in the row of registers at `start_reg`.
pub(in crate::translate) fn emit_virtual_column_type_check(
    program: &mut ProgramBuilder,
    table: &Arc<BTreeTable>,
    start_reg: usize,
) {
    if table.is_strict && table.columns().iter().any(Column::is_virtual_generated) {
        emit_type_check(
            program,
            table,
            start_reg,
            TypeCheckColumns::VirtualGenerated,
        );
    }
}

fn emit_type_check(
    program: &mut ProgramBuilder,
    table: &Arc<BTreeTable>,
    start_reg: usize,
    columns: TypeCheckColumns,
) {
    // The VIRTUAL columns are after the other ones in the registers of a row.
    let count = match columns {
        TypeCheckColumns::All | TypeCheckColumns::VirtualGenerated => table.columns().len(),
        TypeCheckColumns::Given | TypeCheckColumns::ExceptVirtualGenerated => table
            .columns()
            .iter()
            .filter(|column| !column.is_virtual_generated())
            .count(),
    };
    program.emit_insn(Insn::TypeCheck {
        start_reg,
        count,
        columns,
        table_reference: Arc::clone(table),
    });
}

/// Whether a STRICT `table` checks its VIRTUAL generated columns when it
/// computes them, apart from the type check of the whole row. This is needed
/// only when a check that SQLite runs after them could otherwise fail or skip
/// the row first: the NOT NULL check of a generated column, a conflict check
/// of the rowid before the type check of the whole row, or the type check of a
/// STORED generated column, which is part of the type check of the whole row.
pub(in crate::translate) fn checks_virtual_generated_early(
    table: &BTreeTable,
    conversion: RowConversion,
) -> bool {
    table.is_strict
        && table.columns().iter().any(Column::is_virtual_generated)
        && (conversion.row == RowConversionPoint::AfterRowidCheck
            || table.columns().iter().any(|column| {
                column.is_stored_generated() || (column.is_generated() && column.notnull())
            }))
}
