use std::num::NonZeroUsize;

use crate::schema::{BTreeTable, Column, ColumnLayout};
use crate::translate::plan::ColumnMask;
use crate::vdbe::affinity::Affinity;
use crate::vdbe::insn::Insn;
use crate::{turso_assert, Arc, Result};

use super::gencol::GeneratedColumns;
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

/// The step before which a statement converts a new row to the types of its
/// columns: SQLite's `sqlite3TableAffinity`, which gives the affinity or, in a
/// STRICT table, checks the types. The steps are in the order in which the
/// statement gets to them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::translate) enum RowConversionPoint {
    /// Before the NOT NULL checks of the row.
    NotNullChecks,
    /// After the NOT NULL checks, before the first CHECK constraint.
    CheckConstraints,
    /// Before the uniqueness check of the first index, or before the record
    /// when the statement checks no index. The rowid conflict check comes
    /// before this point, so a conflict can skip a row that has a value of a
    /// wrong type. In these cases the row is converted before that check:
    /// - An index is checked before the rowid, as in SQLite: the first ON
    ///   CONFLICT clause of the upsert names an index, or the INTEGER PRIMARY
    ///   KEY itself has ON CONFLICT REPLACE and no clause of the statement
    ///   overrides it.
    /// - The conflict runs a DO UPDATE, which reads the converted row as
    ///   `excluded` (SQLite from 3.55).
    /// - The check REPLACEs. Turso deletes the conflicting row there, so it
    ///   converts the row before the delete.
    /// - The table is WITHOUT ROWID. Its PRIMARY KEY is an index.
    UniqueChecks,
}

/// The statement that writes a new row, for [row_conversion].
#[derive(Clone, Copy)]
pub(in crate::translate) enum RowWrite {
    Insert {
        has_before_triggers: bool,
        /// Whether a BEFORE trigger assigns a column of NEW, which SQLite
        /// triggers cannot do.
        triggers_assign_new: bool,
    },
    /// An UPDATE, or the DO UPDATE of an upsert.
    Update { has_before_triggers: bool },
}

/// When a statement converts a new row to the types of its columns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::translate) struct RowConversion {
    /// The step before which the statement converts the values that it gives.
    pub(in crate::translate) values: RowConversionPoint,
    /// The step before which the statement converts the whole row, as
    /// SQLite's `bAffinityDone`. In a STRICT table, the types of the STORED
    /// generated columns are checked here, as SQLite does from 3.51. This
    /// step is not before `values`.
    pub(in crate::translate) row: RowConversionPoint,
}

/// When a statement converts a new row of `table`, as in SQLite.
/// `evaluated_checks` are the CHECK constraints that the statement evaluates:
/// all of them for an INSERT, and for an UPDATE the ones that read a changed
/// column, or the rowid when it changes.
///
/// In SQLite, sqlite3GenerateConstraintChecks converts the whole row before
/// the first CHECK constraint that it evaluates or, without one, before the
/// first index that it writes or before the record (`bAffinityDone`). The
/// callers convert the given values earlier when a step before these checks
/// reads them: the generated columns (sqlite3ComputeGeneratedColumns, which
/// does not check the STORED generated columns yet) and the BEFORE triggers of
/// an UPDATE. The BEFORE triggers of an INSERT read a converted copy of the
/// row, so they do not move the conversion of the row.
pub(in crate::translate) fn row_conversion(
    resolver: &Resolver,
    connection: &crate::Connection,
    table: &BTreeTable,
    write: RowWrite,
    evaluated_checks: &[crate::schema::CheckConstraint],
) -> RowConversion {
    let row = if resolver.facts().writes.converts_new_row_before_checks {
        RowConversionPoint::NotNullChecks
    } else if !connection.check_constraints_ignored() && !evaluated_checks.is_empty() {
        RowConversionPoint::CheckConstraints
    } else {
        RowConversionPoint::UniqueChecks
    };
    let before_triggers_read_row = match write {
        RowWrite::Update {
            has_before_triggers,
        } => has_before_triggers,
        // Turso-specific: a BEFORE INSERT trigger reads and writes the row
        // itself, not a copy, when it assigns NEW.
        RowWrite::Insert {
            has_before_triggers,
            triggers_assign_new,
        } => has_before_triggers && triggers_assign_new,
    };
    let values = if table.columns().iter().any(Column::is_generated) || before_triggers_read_row {
        RowConversionPoint::NotNullChecks
    } else {
        row
    };
    RowConversion { values, row }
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
        program.emit_insn(Insn::TypeCheck {
            start_reg,
            count: layout.num_non_virtual_cols(),
            check_generated: false,
            table_reference: Arc::clone(table),
        });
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

/// Checks the types of the `which` generated columns of a STRICT `table` in
/// the row of registers at `start_reg`, as the type check before the write
/// does. A statement calls this after it computes the generated columns: for
/// its BEFORE triggers, SQLite checks the types of the row before it fires
/// them, so a generated value of a wrong type fails before a trigger runs.
pub(in crate::translate) fn emit_generated_column_type_check(
    program: &mut ProgramBuilder,
    table: &Arc<BTreeTable>,
    start_reg: usize,
    which: GeneratedColumns,
) -> Result<()> {
    if !table.is_strict {
        return Ok(());
    }
    let mut checked = ColumnMask::default();
    for (index, column) in table.columns().iter().enumerate() {
        let selected = match which {
            GeneratedColumns::All => column.is_generated(),
            GeneratedColumns::VirtualOnly => column.is_virtual_generated(),
        };
        if selected {
            checked.set(index)?;
        }
    }
    if checked.is_empty() {
        return Ok(());
    }
    // For all the generated columns the check reads the whole row, which
    // changes nothing: the other values were converted already. For the
    // VIRTUAL ones it reads only them: the STORED generated columns wait for
    // the conversion of the whole row.
    let table_reference = match which {
        GeneratedColumns::All => Arc::clone(table),
        GeneratedColumns::VirtualOnly => BTreeTable::type_check_table_of_columns(table, &checked),
    };
    program.emit_insn(Insn::TypeCheck {
        start_reg,
        count: table.columns().len(),
        check_generated: true,
        table_reference,
    });
    Ok(())
}

/// Checks the types of the whole row of a STRICT `table` in the registers at
/// `start_reg`, at the conversion of the whole row ([RowConversion::row]). It
/// checks the STORED generated columns too, and the VIRTUAL ones unless
/// `virtual_checked_early`: [emit_generated_column_type_check] with
/// [GeneratedColumns::VirtualOnly] checked them when they were computed.
pub(in crate::translate) fn emit_whole_row_type_check(
    program: &mut ProgramBuilder,
    table: &Arc<BTreeTable>,
    start_reg: usize,
    virtual_checked_early: bool,
) -> Result<()> {
    if !table.is_strict {
        return Ok(());
    }
    let table_reference = match columns_except_virtual_generated(table)? {
        Some(columns) if virtual_checked_early => {
            BTreeTable::type_check_table_of_columns(table, &columns)
        }
        Some(_) | None => Arc::clone(table),
    };
    program.emit_insn(Insn::TypeCheck {
        start_reg,
        count: table.columns().len(),
        check_generated: true,
        table_reference,
    });
    Ok(())
}

/// The columns of `table` other than its VIRTUAL generated columns, or `None`
/// when the table has no VIRTUAL generated column.
fn columns_except_virtual_generated(table: &BTreeTable) -> Result<Option<ColumnMask>> {
    if !table.columns().iter().any(Column::is_virtual_generated) {
        return Ok(None);
    }
    let mut columns = ColumnMask::default();
    for (index, column) in table.columns().iter().enumerate() {
        if !column.is_virtual_generated() {
            columns.set(index)?;
        }
    }
    Ok(Some(columns))
}

/// Whether a STRICT `table` checks its VIRTUAL generated columns when it
/// computes them, apart from the type check of the whole row. This is needed
/// only when a check that SQLite runs after them could otherwise fail or skip
/// the row first: the NOT NULL check of a generated column, a rowid conflict
/// check that comes before the type check of the whole row
/// (`rowid_checked_before_row`), or the type check of a STORED generated
/// column, which is part of the type check of the whole row.
pub(in crate::translate) fn checks_virtual_generated_early(
    table: &BTreeTable,
    rowid_checked_before_row: bool,
) -> bool {
    table.is_strict
        && table.columns().iter().any(Column::is_virtual_generated)
        && (rowid_checked_before_row
            || table.columns().iter().any(|column| {
                column.is_stored_generated() || (column.is_generated() && column.notnull())
            }))
}
