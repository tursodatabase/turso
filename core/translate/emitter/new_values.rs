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

// FIXME: Each statement still emits its own NOT NULL checks, ENCODE and last type check. INSERT, UPDATE and ON CONFLICT DO UPDATE order them differently, also on a table with no custom type, so one order for all would change which error SQLite reports first.
/// Converts the values that a statement gave for a row of `table`, in the
/// registers that start at `start_reg`, to the input types of their columns:
/// affinity, or for a STRICT table the dialect's cast on assignment and then
/// the type check, which needs the converted values. `sources` has the source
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
        // The typer of a statement converts each value to the type of its
        // column when the statement is bound (StatementTyper::coerce_to_column). It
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

/// Emits a value for column `column_index` of `table` with `emit_value`, which
/// writes the register that it gets, converts the value to the input type of
/// the column, as [emit_input_conversion] converts the values of a row, and
/// makes it the stored value of the column (see [emit_stored_values]). The
/// value has no known source type. Returns the register of the value.
pub(crate) fn emit_converted_value(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table: &Arc<BTreeTable>,
    column_index: usize,
    emit_value: impl FnOnce(&mut ProgramBuilder, usize) -> Result<()>,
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
    emit_value(program, value_reg)?;
    let mut column = ColumnMask::default();
    column.set(column_index)?;
    emit_input_conversion(
        program,
        resolver,
        table,
        row_start,
        &layout,
        StatementValues::Only(&column),
        &[],
    )?;
    emit_stored_values(
        program,
        resolver,
        table,
        row_start,
        &layout,
        StatementValues::Only(&column),
    )?;
    Ok(value_reg)
}

/// Checks the types of the generated columns of a STRICT `table` in the row
/// of registers at `start_reg`, as the type check after ENCODE does. A
/// statement calls this after it computes the generated columns in the stored
/// form for its BEFORE triggers: SQLite checks the types of the row before it
/// fires them, so a generated value of a wrong type fails before a trigger
/// runs.
pub(crate) fn emit_generated_column_type_check(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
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
    // On a table with custom types, the check reads only the generated
    // columns: the row keeps the text of an array that the statement gives
    // (see emit_stored_values), which this check refuses. On another table it
    // reads the whole row, which changes nothing: the other values were
    // converted already or come from the table.
    program.emit_insn(Insn::TypeCheck {
        start_reg,
        count: table.columns().len(),
        check_generated: true,
        table_reference: BTreeTable::type_check_table_ref(
            table,
            resolver.schema(),
            Some(&generated),
        ),
    });
    Ok(())
}

/// Runs the ENCODE of the columns of `table` that `values` names on the row
/// of registers at `start_reg`, so that the registers hold the stored values
/// of the columns, the values that a read of the row gives.
///
/// A statement calls this before its BEFORE triggers run. NEW then holds
/// stored values, as OLD does, and a trigger reads a column of NEW as a query
/// reads a column: an enum is the id of its label. PostgreSQL also converts
/// the values to the types of their columns before the triggers run, so a
/// value that its type refuses fails before them. The ENCODE of the
/// statement after the triggers keeps a stored value as it is, as
/// `UPDATE t SET c = c` needs.
///
/// An array keeps the value that the statement gives (see the FIXME below).
pub(crate) fn emit_stored_values(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table: &BTreeTable,
    start_reg: usize,
    layout: &ColumnLayout,
    values: StatementValues,
) -> Result<()> {
    // Only a STRICT table has custom types.
    if !table.is_strict {
        return Ok(());
    }
    let mut given_columns = ColumnMask::default();
    for (index, column) in table.columns().iter().enumerate() {
        let statement_gave_value = match values {
            StatementValues::All => !column.is_generated(),
            StatementValues::Only(columns) => columns.get(index),
            StatementValues::Stored => false,
        };
        // FIXME: A cast of a stored array to text gives the bytes of the
        // stored record, also in a query, and a comparison of a stored array
        // of NEW with a text literal is false. NEW kept the text of an array
        // that the statement gave, which these reads handle, so an array
        // keeps it. So the type modifiers of its elements, such as the length
        // of varchar(3)[], apply only in the ENCODE after the triggers, where
        // PostgreSQL applies them before, and a subscript of the array in NEW
        // reads NULL. When the reads of a stored array work, an array can be
        // stored here too.
        if statement_gave_value && !column.is_array() {
            given_columns.set(index)?;
        }
    }
    if given_columns.is_empty() {
        return Ok(());
    }
    emit_custom_type_encode_columns(
        program,
        resolver,
        table.columns(),
        start_reg,
        Some(&given_columns),
        table.name.as_str(),
        layout,
    )
}

/// Converts the value in `reg` to the type of `column` as the dialect does a
/// cast on assignment. `source` gives the source of the value.
pub(crate) fn emit_assignment_cast(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    column: &Column,
    reg: usize,
    source: &dyn Fn() -> CastSource,
) -> Result<()> {
    let Some(converted) = assignment_cast(&ast::Expr::register(reg), source, column, resolver)?
    else {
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
pub(crate) fn element_assignment_cast(
    value: &ast::Expr,
    column: &Column,
    resolver: &Resolver,
) -> Result<Option<ast::Expr>> {
    cast_on_assignment(
        value,
        &|| CastSource::Untyped,
        column,
        0,
        DomainTarget::Domain,
        resolver,
    )
}

/// `value` converted to the type of `column` as the dialect does a cast on
/// assignment, or None when the dialect leaves the value to the rules of the
/// engine: the type check and the ENCODE of the column.
pub(crate) fn assignment_cast(
    value: &ast::Expr,
    source: &dyn Fn() -> CastSource,
    column: &Column,
    resolver: &Resolver,
) -> Result<Option<ast::Expr>> {
    cast_on_assignment(
        value,
        source,
        column,
        column.array_dimensions(),
        DomainTarget::BaseType,
        resolver,
    )
}

/// The type that a cast on assignment to a column of a domain converts to.
#[derive(Clone, Copy)]
enum DomainTarget {
    /// The type the domain is based on, as PostgreSQL casts a value that a
    /// domain takes.
    BaseType,
    /// The domain itself, which leaves the value to the rules of the engine.
    /// An element of an array value is already in the stored form of the base
    /// type, which a cast from text to the base type cannot read.
    Domain,
}

#[turso_macros::funnel(id = "input-conversion")]
fn cast_on_assignment(
    value: &ast::Expr,
    source: &dyn Fn() -> CastSource,
    column: &Column,
    array_dimensions: u32,
    domain_target: DomainTarget,
    resolver: &Resolver,
) -> Result<Option<ast::Expr>> {
    if column.ty_str.is_empty() {
        return Ok(None);
    }
    if let Some(converted) = dialect_assignment_cast(value, source, column, resolver)? {
        return Ok(Some(converted));
    }

    let declared = crate::translate::expr::expr_type::type_ref_of_name(
        &column.ty_str,
        array_dimensions,
        crate::translate::expr::expr_type::column_modifiers(column),
        resolver.schema(),
    );
    let target = match domain_target {
        DomainTarget::BaseType => {
            crate::translate::expr::expr_type::cast_target_of(declared, resolver.schema())?
        }
        DomainTarget::Domain => declared,
    };
    let applied =
        resolver
            .catalog
            .dialect
            .apply_cast(value, source, &target, CastContext::Assignment)?;
    Ok(match applied {
        CastDecision::Applied(converted) => Some(converted),
        CastDecision::EngineRules => None,
    })
}

/// `value` converted to the type that the dialect assigns to `column`, when
/// the dialect typed the expression of `value` and converts it. None when the
/// dialect lets the engine's rules convert it.
// FIXME(pg-catalog): a value that the typer did not type, or a conversion it
// does not support, falls back to the dialect's apply_cast. Return SQLSTATE
// 0A000 instead once the typer covers every node.
#[turso_macros::funnel(id = "input-conversion")]
fn dialect_assignment_cast(
    value: &ast::Expr,
    source: &dyn Fn() -> CastSource,
    column: &Column,
    resolver: &Resolver,
) -> Result<Option<ast::Expr>> {
    let typing = resolver.catalog.dialect.typing();
    let (CastSource::Typed(_, Some(from)), Some(to)) = (
        source(),
        crate::translate::expr::column_dialect_type(column, resolver),
    ) else {
        typing.untyped(Untyped::Assignment)?;
        return Ok(None);
    };
    let engine = crate::translate::expr::typing_context(None, resolver);
    let converted = typing.coerce(value, from, to, CastContext::Assignment, &engine);
    if converted.is_none() {
        typing.untyped(Untyped::Conversion {
            from,
            to,
            context: CastContext::Assignment,
        })?;
    }
    Ok(converted)
}
