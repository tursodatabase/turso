use std::num::NonZeroUsize;

use crate::ast::{Expr, ResolveType};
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

/// The two passes of the NOT NULL checks of a new row, as in
/// sqlite3GenerateConstraintChecks. Between them, the statement converts each
/// DEFAULT that the first pass put in the row, and computes the generated
/// columns again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::translate) enum NotNullPass {
    /// Checks the columns that are not generated. A check that REPLACEs puts
    /// the DEFAULT of the column in place of a NULL.
    First,
    /// Checks the generated columns, and the columns that can hold a DEFAULT of
    /// the first pass: a DEFAULT can be NULL, which aborts the statement.
    Second,
}

impl NotNullPass {
    /// Whether this pass checks `column`, whose NOT NULL constraint has the
    /// conflict resolution `on_conflict`.
    pub(in crate::translate) fn checks(self, column: &Column, on_conflict: ResolveType) -> bool {
        match self {
            Self::First => !column.is_generated(),
            Self::Second => {
                column.is_generated() || null_replacement(column, on_conflict).is_some()
            }
        }
    }
}

/// The DEFAULT that the NOT NULL check of `column` puts in place of a NULL, if
/// it does so.
pub(in crate::translate) fn null_replacement(
    column: &Column,
    on_conflict: ResolveType,
) -> Option<&Expr> {
    match on_conflict {
        ResolveType::Replace => column.bound_default(),
        ResolveType::Rollback | ResolveType::Abort | ResolveType::Fail | ResolveType::Ignore => {
            None
        }
    }
}

/// When a statement converts a new row to the types of its columns: SQLite's
/// `sqlite3TableAffinity`, which gives the affinity or, in a STRICT table,
/// checks the types. Only some statements need an early conversion; each one
/// has a final conversion.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::translate) struct ConversionPlan {
    /// Whether an early conversion converts the values that the statement gives
    /// before the NOT NULL checks, because the dialect says so, or because
    /// generated columns or BEFORE triggers read them.
    pub(in crate::translate) converts_before_not_null: bool,
    /// Whether a STRICT table checks its VIRTUAL generated columns when it
    /// computes them, apart from the final conversion. This is needed only when
    /// a check that SQLite runs after them could otherwise fail or skip the row
    /// first: a NOT NULL check, a conflict check of the rowid before the final
    /// conversion, or the type check of a STORED generated column, which is
    /// part of the final conversion.
    pub(in crate::translate) checks_virtual_early: bool,
    pub(in crate::translate) final_conversion: FinalConversion,
}

/// The point at which the whole row is converted, as SQLite's `bAffinityDone`.
/// In a STRICT table, the types of the STORED generated columns are checked
/// here, as SQLite does from 3.51.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::translate) enum FinalConversion {
    /// After the NOT NULL checks and before the CHECK constraints, also when
    /// the statement evaluates none.
    BeforeCheckConstraints,
    /// After the conflict check of the rowid and before the first index, so
    /// that a conflict can skip a row that has a value of a wrong type.
    AfterRowidCheck,
}

/// The facts about a statement that decide its [ConversionPlan].
#[derive(Clone, Copy)]
pub(in crate::translate) struct ConversionFacts {
    /// Whether BEFORE triggers read the registers of the row itself. The
    /// BEFORE triggers of an INSERT read a converted copy of the row, as in
    /// SQLite, unless they assign NEW, which SQLite triggers cannot do.
    pub(in crate::translate) before_triggers_read_row: bool,
    pub(in crate::translate) evaluates_checks: bool,
    /// Whether the statement has a conflict check of the rowid that can run on
    /// a row that is not converted yet: it reads only the rowid, it skips the
    /// row or fails, and it runs before every index check.
    pub(in crate::translate) rowid_check_can_precede_conversion: bool,
}

/// Plans when a statement converts a new row of `table`, as in SQLite.
///
/// In SQLite, sqlite3GenerateConstraintChecks converts the whole row before
/// the first CHECK constraint that it evaluates or, without one, before the
/// first index that it writes or before the record (`bAffinityDone`). The
/// given values are converted earlier when a step before these checks reads
/// them: the generated columns (sqlite3ComputeGeneratedColumns, which does not
/// check the STORED generated columns yet) and the BEFORE triggers of an
/// UPDATE.
pub(in crate::translate) fn plan_conversion(
    resolver: &Resolver,
    table: &BTreeTable,
    facts: ConversionFacts,
) -> ConversionPlan {
    let dialect_converts_first = resolver.facts().writes.converts_new_row_before_constraints;
    let final_conversion = if !dialect_converts_first
        && !facts.evaluates_checks
        && facts.rowid_check_can_precede_conversion
    {
        FinalConversion::AfterRowidCheck
    } else {
        FinalConversion::BeforeCheckConstraints
    };

    let columns = table.columns();
    let checks_virtual_early = table.is_strict
        && columns.iter().any(Column::is_virtual_generated)
        && (final_conversion == FinalConversion::AfterRowidCheck
            || columns.iter().any(|column| {
                column.is_stored_generated() || (column.notnull() && !column.is_rowid_alias())
            }));

    ConversionPlan {
        converts_before_not_null: dialect_converts_first
            || facts.before_triggers_read_row
            || columns.iter().any(Column::is_generated),
        checks_virtual_early,
        final_conversion,
    }
}

/// Emits the final conversion of the row of `table` in the registers at
/// `start_reg`, as `plan` says. In a STRICT table, this checks the types of the
/// STORED generated columns too, and of the VIRTUAL ones unless
/// [emit_virtual_column_type_check] checked them when they were computed.
pub(in crate::translate) fn emit_final_conversion(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table: &Arc<BTreeTable>,
    start_reg: usize,
    layout: &ColumnLayout,
    values: StatementValues,
    plan: ConversionPlan,
) -> Result<()> {
    if table.is_strict {
        let columns = if plan.checks_virtual_early {
            TypeCheckColumns::ExceptVirtualGenerated
        } else {
            TypeCheckColumns::All
        };
        emit_type_check(program, table, start_reg, columns);
        return Ok(());
    }

    if plan.converts_before_not_null {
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

        emit_type_check(program, table, start_reg, TypeCheckColumns::NotGenerated);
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
        TypeCheckColumns::NotGenerated | TypeCheckColumns::ExceptVirtualGenerated => table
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
