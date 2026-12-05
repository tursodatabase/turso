use crate::alloc::StatementAllocationSite;
use crate::ast::{self, Expr, TableInternalId, TriggerEvent, TriggerTime};
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::schema::{BTreeTable, Column, Table, Trigger};
use crate::sync::Arc;
use crate::translate::collate::column_collation;
use crate::translate::emitter::RegisterColumn;
use crate::translate::subquery::{
    emit_non_from_clause_subquery, plan_subqueries_in_expr_without_from_clause,
};
use crate::translate::{
    build_program,
    emitter::Resolver,
    expr::{
        expr_type::column_custom_type_names, resolve_qualified_on_ref, translate_expr, BindScope,
        QualifiedMatch,
    },
    new_program_builder, translate_inner, ProgramBuilder, ProgramBuilderOpts,
};
use crate::turso_assert;
use crate::vdbe::insn::{Insn, Subprogram};
use crate::vdbe::BranchOffset;
use crate::{QueryMode, Result};
use std::cell::RefCell;
use std::num::NonZero;

/// Context for trigger execution
#[derive(Debug)]
pub struct TriggerContext {
    /// Table the trigger is attached to
    pub table: Arc<BTreeTable>,
    /// NEW row registers (for INSERT/UPDATE). The last element is always the rowid.
    pub new_registers: Option<Vec<usize>>,
    /// OLD row registers (for UPDATE/DELETE). The last element is always the rowid.
    pub old_registers: Option<Vec<usize>>,
    /// Override conflict resolution for statements within this trigger.
    /// When set, all INSERT/UPDATE statements in the trigger will use this
    /// conflict resolution instead of their specified OR clause.
    /// This is needed for UPSERT DO UPDATE triggers where SQLite requires
    /// that nested OR IGNORE/REPLACE clauses do not suppress errors.
    pub override_conflict: Option<ast::ResolveType>,
}

impl TriggerContext {
    pub fn new(
        table: Arc<BTreeTable>,
        new_registers: Option<Vec<usize>>,
        old_registers: Option<Vec<usize>>,
    ) -> Self {
        Self {
            table,
            new_registers,
            old_registers,
            override_conflict: None,
        }
    }

    /// The same context with a conflict resolution override. Used for UPSERT
    /// DO UPDATE triggers where nested OR IGNORE/REPLACE clauses should not
    /// suppress errors.
    pub fn with_override_conflict(self, override_conflict: ast::ResolveType) -> Self {
        Self {
            override_conflict: Some(override_conflict),
            ..self
        }
    }
}

/// Convert TriggerCmd to Stmt, with the trigger's conflict override and the
/// database of its target tables (for subprogram compilation).
///
/// It returns the statement in a [Box] and it is not inlined, so that the frames
/// on the recursive path of nested programs keep only the [Box] (see
/// [crate::translate::translate_inner]).
#[turso_macros::trace_stack(detail = trigger_command_kind(cmd))]
#[inline(never)]
fn trigger_cmd_to_stmt_for_subprogram(
    cmd: &ast::TriggerCmd,
    override_conflict: Option<ast::ResolveType>,
    db_name: &Option<ast::Name>,
) -> Box<ast::Stmt> {
    use ast::{InsertBody, QualifiedName};

    match cmd {
        ast::TriggerCmd::Insert {
            or_conflict,
            tbl_name,
            col_names,
            select,
            upsert,
            returning,
        } => {
            let body = InsertBody::Select(select.clone(), upsert.clone());
            // If override_conflict is set (e.g., in UPSERT DO UPDATE context),
            // use it instead of the command's or_conflict to ensure errors propagate.
            let effective_or_conflict = override_conflict.or(*or_conflict);
            Box::new(ast::Stmt::Insert {
                overriding_system_value: false,
                with: None,
                or_conflict: effective_or_conflict,
                tbl_name: QualifiedName {
                    namespace: db_name.clone(),
                    name: tbl_name.clone(),
                    alias: None,
                },
                columns: col_names.clone(),
                body,
                returning: returning.clone(),
            })
        }
        ast::TriggerCmd::Update {
            or_conflict,
            tbl_name,
            sets,
            from,
            where_clause,
        } => {
            // If override_conflict is set (e.g., in UPSERT DO UPDATE context),
            // use it instead of the command's or_conflict to ensure errors propagate.
            let effective_or_conflict = override_conflict.or(*or_conflict);
            Box::new(ast::Stmt::Update(ast::Update {
                with: None,
                or_conflict: effective_or_conflict,
                tbl_name: QualifiedName {
                    namespace: db_name.clone(),
                    name: tbl_name.clone(),
                    alias: None,
                },
                indexed: None,
                sets: sets.clone(),
                from: from.clone(),
                where_clause: where_clause.clone(),
                returning: vec![],
            }))
        }
        ast::TriggerCmd::Delete {
            tbl_name,
            where_clause,
        } => Box::new(ast::Stmt::Delete {
            tbl_name: QualifiedName {
                namespace: db_name.clone(),
                name: tbl_name.clone(),
                alias: None,
            },
            where_clause: where_clause.clone(),
            returning: vec![],
            indexed: None,
            with: None,
            truncate: false,
        }),
        ast::TriggerCmd::Select(select) => Box::new(ast::Stmt::Select(select.clone())),
    }
}

/// Execute trigger commands by compiling them as a subprogram and emitting Program instruction
/// Returns true if there are triggers that will fire.
#[turso_macros::trace_stack(detail = trigger_event_kind(&trigger.event))]
fn execute_trigger_commands(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    trigger: &Arc<Trigger>,
    ctx: &TriggerContext,
    connection: &Arc<crate::Connection>,
    namespace: NamespaceRef,
    ignore_jump_target: BranchOffset,
) -> Result<bool> {
    struct TriggerCompilationGuard {
        connection: Arc<crate::Connection>,
    }

    impl Drop for TriggerCompilationGuard {
        fn drop(&mut self) {
            self.connection.compiling_triggers.pop();
        }
    }

    if connection.compiling_triggers.contains(trigger) {
        // Do not recursively compile the same trigger
        tracing::debug!("Trigger is already compiling: {}", trigger.name);
        return Ok(false);
    }
    let Some(depth) = program.nested_subprogram_depth() else {
        return Ok(true);
    };
    connection.compiling_triggers.push(trigger.clone());
    let _trigger_compilation_guard = TriggerCompilationGuard {
        connection: connection.clone(),
    };

    // Ordinary non-main triggers need unqualified DML targets rewritten into the
    // trigger's schema. Temp-backed triggers intentionally keep unqualified names
    // unresolved so they can follow SQLite's normal temp/main lookup rules.
    let db_name = if namespace == NamespaceRef::root_of(crate::MAIN_DB_ID)
        || namespace == NamespaceRef::root_of(crate::TEMP_DB_ID)
    {
        None
    } else {
        resolver.name_of_namespace(namespace).map(ast::Name::exact)
    };
    // The binder allocates a parameter index for each NEW or OLD column that
    // the body reads. So the Program instruction maps only those caller
    // registers.
    let rows = TriggerRows::new(ctx, resolver.schema(), true);
    // Only the scopes made from this root scope can read the rows. A nested
    // trigger, and a foreign key action, start from a root scope of their own.
    let root = BindScope {
        trigger_rows: Some(&rows),
        ..BindScope::default()
    };
    // The compilation of nested triggers recurses one time for each level, so
    // new_program_builder makes the large builder in its own stack frame, and
    // not in the frame of this function.
    let mut subprogram_builder = new_program_builder(
        connection,
        StatementAllocationSite::TriggerProgramBuilder,
        || {
            ProgramBuilder::new_for_trigger(
                QueryMode::Normal,
                program.capture_data_changes_info().clone(),
                ProgramBuilderOpts::new(1, 32, 2),
                trigger.clone(),
                program.is_mvcc_enabled(),
                depth,
            )
        },
    )?;
    // If we have an override_conflict (e.g. from UPSERT DO UPDATE context),
    // propagate it to the subprogram so that nested trigger firing will also use it.
    if let Some(override_conflict) = ctx.override_conflict {
        subprogram_builder.set_trigger_conflict_override(override_conflict);
    }
    // Restrict table resolution to the trigger's database during subprogram compilation.
    // Temp triggers live in TEMP_DB_ID, regardless of which database the target table is in.
    let trigger_namespace = if trigger.temporary {
        NamespaceRef::root_of(crate::TEMP_DB_ID)
    } else {
        namespace
    };
    // `resolver` is reborrowed as `&mut Resolver` on every trigger command
    // below (`translate_inner` needs it), so the scope closure takes
    // `resolver` as a parameter rather than capturing the outer binding -
    // see `Resolver::with_database_scope_mut`.
    subprogram_builder.prologue();
    // Whether any command of the trigger body may raise an ABORT. SQLite
    // codes a trigger body with the firing statement as its top-level parse,
    // so the sqlite3MayAbort() calls made for the body set the firing
    // statement's mayAbort flag (trigger.c codeRowTrigger). A trigger whose
    // body cannot abort does not make the firing statement use a statement
    // journal.
    let mut body_may_abort = false;
    resolver.with_trigger_scope(trigger_namespace, trigger.name.clone(), |resolver| {
        for command in trigger.commands.iter() {
            let stmt = trigger_cmd_to_stmt_for_subprogram(command, ctx.override_conflict, &db_name);
            // The translation of an INSERT, UPDATE or DELETE sets the flag from
            // its own analysis, or keeps this conservative value. A SELECT
            // does not set it: it may abort only through the function calls
            // and RAISE(ABORT) expressions that the builder records itself.
            subprogram_builder.set_may_abort(!matches!(command, ast::TriggerCmd::Select(_)));
            translate_inner(
                stmt,
                resolver,
                &mut subprogram_builder,
                connection,
                "trigger subprogram",
                &root,
            )?;
            body_may_abort |= subprogram_builder.may_abort();
            if matches!(
                command,
                ast::TriggerCmd::Insert { .. }
                    | ast::TriggerCmd::Update { .. }
                    | ast::TriggerCmd::Delete { .. }
            ) {
                subprogram_builder.emit_insn(Insn::ResetCount);
            }
        }
        Ok(())
    })?;
    subprogram_builder.epilogue(resolver.schema());
    if body_may_abort {
        program.mark_may_abort();
    }
    let built_subprogram =
        build_program(subprogram_builder, connection, true, "trigger subprogram")?;
    emit_trigger_program_call(
        program,
        resolver,
        rows.take_param_registers(),
        built_subprogram,
        ignore_jump_target,
    )?;
    Ok(true)
}

/// Emits the Program instruction that runs a built trigger program, for
/// [execute_trigger_commands]. It also starts the transactions that the
/// trigger program needs, and gives the program the registers of the NEW and
/// OLD columns that it reads.
///
/// This function is not inlined, so that its values are not in the stack frame
/// of [execute_trigger_commands], which is on the recursive path of nested
/// programs (see [crate::translate::translate_inner]).
#[inline(never)]
fn emit_trigger_program_call(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    param_registers: Vec<usize>,
    built_subprogram: crate::Program,
    ignore_jump_target: BranchOffset,
) -> Result<()> {
    let subprogram_prepared = built_subprogram.prepared();

    // Trigger subprograms do not emit Transaction opcodes, so the parent statement
    // must acquire any attached/temp database transactions the trigger body needs
    // before OP_Program enters the subprogram.
    for db_id in &subprogram_prepared.write_databases {
        if db_id == crate::MAIN_DB_ID {
            program.begin_write_operation()?;
        } else {
            let schema_cookie = resolver.with_schema(db_id, |s| s.schema_version);
            program.begin_write_on_database(db_id, schema_cookie)?;
        }
    }
    for db_id in &subprogram_prepared.read_databases {
        if subprogram_prepared.write_databases.get(db_id) {
            continue;
        }
        if db_id == crate::MAIN_DB_ID {
            program.begin_read_operation()?;
        } else {
            let schema_cookie = resolver.with_schema(db_id, |s| s.schema_version);
            program.begin_read_on_database(db_id, schema_cookie)?;
        }
    }

    program.emit_insn(Insn::Program {
        param_registers: param_registers.into(),
        program: Subprogram::PreparedProgram(built_subprogram.prepared().clone()),
        ignore_jump_target,
    });
    Ok(())
}

/// Check if there are any triggers for a given event (regardless of time).
/// This is used during plan preparation to determine if materialization is needed.
pub fn has_relevant_triggers_type_only(
    schema: &crate::schema::Schema,
    namespace: NamespaceId,
    event: TriggerEvent,
    updated_column_names: Option<&[ast::Name]>,
    table: &BTreeTable,
) -> bool {
    let mut triggers = schema.get_triggers_for_table(namespace, table.name.as_str());
    triggers.any(|trigger| trigger_fires_on_event(trigger, &event, updated_column_names))
}

/// Check if there are any triggers for a given event (regardless of time).
/// This is used during plan preparation to determine if materialization is needed.
pub fn get_relevant_triggers_type_and_time<'a>(
    schema: &'a crate::schema::Schema,
    namespace: NamespaceId,
    event: TriggerEvent,
    time: TriggerTime,
    updated_column_names: Option<&'a [ast::Name]>,
    table: &'a BTreeTable,
) -> impl Iterator<Item = Arc<Trigger>> + 'a + Clone {
    let triggers = schema.get_triggers_for_table(namespace, table.name.as_str());

    // Filter triggers by event
    triggers
        .filter(move |trigger| {
            trigger_fires_on_event(trigger, &event, updated_column_names) && trigger.time == time
        })
        .cloned()
}

/// Like SQLite, compares the names as written, so `SET rowid = ...` fires
/// `UPDATE OF rowid` but not `UPDATE OF oid` or `UPDATE OF <INTEGER PRIMARY KEY column>`.
/// Unrecognized column names in UPDATE OF therefore never match.
fn any_trigger_column_updated(trigger_cols: &[ast::Name], updated_cols: &[ast::Name]) -> bool {
    trigger_cols.iter().any(|trigger_col| {
        updated_cols
            .iter()
            .any(|set_col| set_col.as_str().eq_ignore_ascii_case(trigger_col.as_str()))
    })
}

/// Like [`get_relevant_triggers_type_and_time`], but also searches the temp
/// schema when the table is not in the temp database. Temp triggers on a
/// non-temp table are stored in the temp schema, so both schemas must be
/// consulted for DML on any table. Returns a combined, de-duplicated list.
pub fn get_triggers_including_temp(
    resolver: &Resolver,
    namespace: NamespaceRef,
    event: TriggerEvent,
    time: TriggerTime,
    updated_column_names: Option<&[ast::Name]>,
    table: &BTreeTable,
    connection: &crate::Connection,
) -> Vec<Arc<Trigger>> {
    let database_id = namespace.database_id;
    // Non-TEMP triggers are dropped entirely when triggers are off, same as
    // SQLite's SQLITE_DBCONFIG_ENABLE_TRIGGER=0 (trigger.c, triggersReallyExist).
    // Triggers that live in the TEMP schema (database_id == TEMP_DB_ID) always
    // fire; they are collected below, separately from this table's own schema.
    let mut triggers: Vec<Arc<Trigger>> =
        if database_id != crate::TEMP_DB_ID && !connection.triggers_enabled() {
            Vec::new()
        } else {
            resolver.with_schema(database_id, |s| {
                get_relevant_triggers_type_and_time(
                    s,
                    namespace.id,
                    event.clone(),
                    time,
                    updated_column_names,
                    table,
                )
                .filter(|trigger| {
                    // In the temp schema, triggers may target a different database.
                    // Only include triggers whose target matches this database.
                    match trigger.target_database_id {
                        Some(target_db) => target_db == database_id,
                        None => true, // unqualified → targets this schema's own table
                    }
                })
                .collect()
            })
        };
    if database_id != crate::TEMP_DB_ID && resolver.has_temp_database() {
        let temp_triggers: Vec<Arc<Trigger>> = resolver.with_schema(crate::TEMP_DB_ID, |s| {
            get_relevant_triggers_type_and_time(
                s,
                NamespaceId::ROOT,
                event,
                time,
                updated_column_names,
                table,
            )
            .filter(|trigger| match trigger.target_database_id {
                // Explicit qualifier: include if it matches this database.
                Some(target_db) => target_db == database_id,
                // Unqualified: the trigger targets the temp schema's table if one
                // exists, otherwise it targets main/attached. Include it only when
                // no temp table with that name shadows it.
                None => s
                    .get_table(NamespaceId::ROOT, &trigger.table_name)
                    .is_none(),
            })
            .collect()
        });
        // TEMP triggers fire before the table's own triggers, and among
        // themselves in creation order. SQLite builds its trigger list by
        // walking the temp schema's trigger hash — which iterates newest
        // first — and prepending each hit onto the table's own list
        // (sqlite3TriggerList in trigger.c), so the temp group nets out
        // oldest-first at the front. Mirror that exactly: push each temp
        // trigger onto the front in the same newest-first walk. The order is
        // observable whenever one trigger's changes feed another.
        let mut list: std::collections::VecDeque<Arc<Trigger>> = triggers.into();
        for trigger in temp_triggers {
            list.push_front(trigger);
        }
        triggers = list.into();
    }
    triggers
}

/// Like [`has_relevant_triggers_type_only`], but also checks the temp schema.
/// Gated on `connection.triggers_enabled()` the same way as
/// [`get_triggers_including_temp`], so the two agree on whether a table has
/// triggers that will actually fire.
pub fn has_triggers_including_temp(
    resolver: &Resolver,
    namespace: NamespaceRef,
    event: TriggerEvent,
    updated_column_names: Option<&[ast::Name]>,
    table: &BTreeTable,
    connection: &crate::Connection,
) -> bool {
    let database_id = namespace.database_id;
    let found = if database_id != crate::TEMP_DB_ID && !connection.triggers_enabled() {
        false
    } else {
        resolver.with_schema(database_id, |s| {
            has_relevant_triggers_type_only(
                s,
                namespace.id,
                event.clone(),
                updated_column_names,
                table,
            )
        })
    };
    if found {
        return true;
    }
    if database_id != crate::TEMP_DB_ID && resolver.has_temp_database() {
        // Check temp schema for triggers that target this database.
        let has_temp = resolver.with_schema(crate::TEMP_DB_ID, |s| {
            s.get_triggers_for_table(NamespaceId::ROOT, table.name.as_str())
                .filter(|trigger| trigger_fires_on_event(trigger, &event, updated_column_names))
                .any(|trigger| match trigger.target_database_id {
                    Some(target_db) => target_db == database_id,
                    None => s
                        .get_table(NamespaceId::ROOT, &trigger.table_name)
                        .is_none(),
                })
        });
        if has_temp {
            return true;
        }
    }
    false
}

/// Returns true when `trigger` fires for a statement of kind `event` that
/// assigns the columns `updated_column_names`.
fn trigger_fires_on_event(
    trigger: &Trigger,
    event: &TriggerEvent,
    updated_column_names: Option<&[ast::Name]>,
) -> bool {
    match (&trigger.event, event) {
        (TriggerEvent::Delete, TriggerEvent::Delete) => true,
        (TriggerEvent::Insert, TriggerEvent::Insert) => true,
        (TriggerEvent::Update, TriggerEvent::Update) => true,
        (TriggerEvent::UpdateOf(trigger_cols), TriggerEvent::Update) => {
            // For UPDATE OF, we need to check if any of the specified columns
            // are in the UPDATE SET clause
            let updated_cols =
                updated_column_names.expect("UPDATE should contain some updated columns");
            any_trigger_column_updated(trigger_cols, updated_cols)
        }
        _ => false,
    }
}

#[turso_macros::trace_stack(detail = trigger_event_kind(&trigger.event))]
pub fn fire_trigger(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    trigger: Arc<Trigger>,
    ctx: &TriggerContext,
    connection: &Arc<crate::Connection>,
    namespace: NamespaceRef,
    ignore_jump_target: BranchOffset,
) -> Result<()> {
    let saved_register_columns = std::mem::take(&mut resolver.register_columns);
    populate_trigger_register_columns(resolver, ctx);
    let result = (|| -> Result<()> {
        // A trigger body is inlined and re-executed once per affected row. Any
        // run-once block inside it (an uncorrelated subquery, a hash or
        // ephemeral-index build) is guarded by Insn::Once, whose "already ran"
        // state otherwise persists across firings and would reuse a value
        // cached during an earlier firing. Clear that state at the start of
        // each firing so every firing re-evaluates from the current table
        // state, the same fresh start SQLite gets from a per-invocation trigger
        // sub-program.
        let firing_end = program.allocate_label();
        program.emit_insn(Insn::ResetOnce {
            region_end: firing_end,
        });

        // Evaluate WHEN clause if present. The code jumps over the trigger
        // commands when it is false or NULL.
        let skip_label = match &trigger.when_clause {
            Some(when_clause) => Some(emit_trigger_when_clause(
                program,
                resolver,
                ctx,
                connection,
                when_clause,
            )?),
            None => None,
        };

        execute_trigger_commands(
            program,
            resolver,
            &trigger,
            ctx,
            connection,
            namespace,
            ignore_jump_target,
        )?;

        if let Some(skip_label) = skip_label {
            program.preassign_label_to_next_insn(skip_label);
        }

        // Marks the end of this firing's instruction range for ResetOnce above.
        program.preassign_label_to_next_insn(firing_end);
        Ok(())
    })();
    resolver.register_columns = saved_register_columns;
    result
}

/// Emits the WHEN clause of a trigger for [fire_trigger], and a jump to the
/// returned label when the clause is false or NULL. The caller assigns the
/// label after the trigger commands.
///
/// This function is not inlined, so that the values of the WHEN clause are not
/// in the stack frame of [fire_trigger], which is on the recursive path of nested
/// programs (see [crate::translate::translate_inner]).
#[inline(never)]
fn emit_trigger_when_clause(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    ctx: &TriggerContext,
    connection: &Arc<crate::Connection>,
    when_clause: &ast::Expr,
) -> Result<BranchOffset> {
    crate::stack::trace_stack!("when_clause");
    let mut when_expr = when_clause.clone();
    // Plan and emit any subqueries in the WHEN clause (e.g. IN (SELECT ...), EXISTS, scalar subqueries).
    // This transforms InSelect/Exists/Subquery nodes into SubqueryResult nodes that translate_expr can handle.
    // As in SQLite, the clause is bound with no FROM items, so a name in it
    // can read the trigger rows only when it is qualified.
    let mut subqueries = Vec::new();
    let rows = TriggerRows::new(ctx, resolver.schema(), false);
    plan_subqueries_in_expr_without_from_clause(
        program,
        &mut subqueries,
        &mut when_expr,
        &BindScope {
            trigger_rows: Some(&rows),
            ..BindScope::default()
        },
        resolver,
        connection,
    )?;
    // Emit the planned subqueries so their results are available when we evaluate the WHEN expression.
    // Always treat these as correlated (no `Once` caching) because the WHEN clause is evaluated
    // per-row, and trigger bodies may modify the tables referenced by the subquery between evaluations.
    for subquery in &mut subqueries {
        let plan = subquery.consume_plan(crate::translate::plan::EvalAt::BeforeLoop);
        emit_non_from_clause_subquery(
            program,
            resolver,
            *plan,
            &subquery.query_type,
            true, // always re-evaluate: trigger WHEN is checked per-row
        )?;
    }

    let when_reg = program.alloc_register();
    translate_expr(program, None, &when_expr, when_reg, resolver)?;

    let skip_label = program.allocate_label();
    program.emit_insn(Insn::IfNot {
        reg: when_reg,
        jump_if_null: true,
        target_pc: skip_label,
    });
    Ok(skip_label)
}

/// The result of looking up a qualified name in the trigger rows.
pub(crate) enum TriggerRowMatch {
    /// The qualifier does not name a trigger row.
    NoRow,
    /// The qualifier names a trigger row, but the row does not have the
    /// column. The row then counts as a possible rowid match, which can make
    /// a rowid name ambiguous (SQLite: resolve.c lookupName).
    NoColumn,
    /// The column of the row that the name reads.
    Found(TriggerColumn),
}

/// A column of the NEW or OLD row that a name such as `new.x` reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TriggerColumn {
    pub(crate) row: TriggerRow,
    /// The index of the column in the trigger table, or None for the rowid.
    pub(crate) column: Option<usize>,
}

/// The NEW or OLD row of a trigger.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TriggerRow {
    New,
    Old,
}

/// Look up column `column` of the row that the normalized `qualifier` names,
/// in a trigger on `table`. `has_row` tells which rows the trigger has. This
/// needs no registers, so code that does not run the trigger can use it too.
pub(crate) fn lookup_trigger_column(
    table: &Table,
    has_row: impl Fn(TriggerRow) -> bool,
    qualifier: &str,
    column: &str,
) -> Result<TriggerRowMatch> {
    let row = if qualifier.eq_ignore_ascii_case("new") {
        TriggerRow::New
    } else if qualifier.eq_ignore_ascii_case("old") {
        TriggerRow::Old
    } else {
        return Ok(TriggerRowMatch::NoRow);
    };
    if !has_row(row) {
        return Ok(TriggerRowMatch::NoRow);
    }
    let column = match resolve_qualified_on_ref(table, TableInternalId::SELF_TABLE, column)? {
        Some(QualifiedMatch::Column { col_idx, .. }) => Some(col_idx),
        Some(QualifiedMatch::RowId) => None,
        None => return Ok(TriggerRowMatch::NoColumn),
    };
    Ok(TriggerRowMatch::Found(TriggerColumn { row, column }))
}

/// The NEW and OLD rows that a qualified name such as `new.x` in a trigger
/// can read. The binder looks here only when no declared column of a FROM
/// item matches the name (SQLite: resolve.c lookupName).
#[derive(Debug)]
pub(crate) struct TriggerRows {
    /// The table of the trigger.
    table: Table,
    /// The custom type of each column. NEW and OLD hold decoded values, so
    /// the expressions that read them say which custom type they hold.
    column_types: Vec<Option<Box<ast::Type>>>,
    /// The NEW row registers: one per column, then the rowid.
    new_registers: Option<Vec<usize>>,
    /// The OLD row registers: one per column, then the rowid.
    old_registers: Option<Vec<usize>>,
    /// For the trigger body, which is a separate program, the parameters
    /// that give it the registers that it reads. None for the WHEN clause,
    /// which reads the registers directly.
    params: Option<RefCell<ParamAllocator>>,
}

impl TriggerRows {
    /// The rows of `ctx`. With `in_subprogram`, a name reads a parameter of
    /// the trigger body program, else it reads a register.
    fn new(ctx: &TriggerContext, schema: &crate::schema::Schema, in_subprogram: bool) -> Self {
        let params = in_subprogram.then(|| {
            RefCell::new(ParamAllocator {
                new: vec![None; ctx.new_registers.as_ref().map_or(0, Vec::len)],
                old: vec![None; ctx.old_registers.as_ref().map_or(0, Vec::len)],
                param_registers: Vec::new(),
            })
        });
        Self {
            table: Table::BTree(ctx.table.clone()),
            column_types: column_custom_type_names(
                ctx.table.columns(),
                ctx.table.is_strict,
                schema,
            ),
            new_registers: ctx.new_registers.clone(),
            old_registers: ctx.old_registers.clone(),
            params,
        }
    }

    /// Look up column `column` of the row that the normalized `qualifier`
    /// names. A rowid name and the INTEGER PRIMARY KEY column read the rowid.
    pub(crate) fn lookup(&self, qualifier: &str, column: &str) -> Result<TriggerRowMatch> {
        lookup_trigger_column(
            &self.table,
            |row| self.registers(row).is_some(),
            qualifier,
            column,
        )
    }

    /// The expression that reads `found`: the register for the WHEN clause,
    /// or a parameter of the trigger body program. The body gets a parameter
    /// only for the columns that it reads.
    pub(crate) fn read(&self, found: TriggerColumn) -> Expr {
        let registers = self
            .registers(found.row)
            .expect("a trigger column is found only in a row that the trigger has");
        // The INTEGER PRIMARY KEY column is in the rowid register.
        let slot = match found.column {
            Some(column) if !self.table.columns()[column].is_rowid_alias() => column,
            _ => registers.len() - 1,
        };
        let Some(params) = &self.params else {
            return Expr::Register {
                register: registers[slot],
                custom_type: found
                    .column
                    .and_then(|column| self.column_types[column].clone()),
            };
        };
        let index = params.borrow_mut().param(found.row, slot, registers[slot]);
        let column = found.column.map(|column| {
            (
                &self.table.columns()[column],
                self.column_types[column].as_deref(),
            )
        });
        parameter_from_index(index, column)
    }

    /// The registers of `row`, or None when the trigger does not have the row.
    fn registers(&self, row: TriggerRow) -> Option<&[usize]> {
        match row {
            TriggerRow::New => self.new_registers.as_deref(),
            TriggerRow::Old => self.old_registers.as_deref(),
        }
    }

    /// The parent register that each parameter of the trigger body reads, in
    /// parameter order.
    fn take_param_registers(&self) -> Vec<usize> {
        let params = self
            .params
            .as_ref()
            .expect("only the rows of a trigger body have parameters");
        std::mem::take(&mut params.borrow_mut().param_registers)
    }
}

/// Allocates parameter indices on demand for NEW/OLD column references.
/// Only columns actually referenced in the trigger body get assigned a parameter,
/// so `Insn::Program` maps K caller registers (referenced columns), not N (all
/// columns).
#[derive(Debug)]
struct ParamAllocator {
    /// For each NEW register, the assigned 1-based parameter index, or None
    /// if unreferenced.
    new: Vec<Option<NonZero<usize>>>,
    /// The same for each OLD register.
    old: Vec<Option<NonZero<usize>>>,
    /// The parent register that each parameter reads, in parameter order.
    param_registers: Vec<usize>,
}

impl ParamAllocator {
    /// The parameter for register `slot` of `row`, which is the parent
    /// register `register`. Allocates the parameter on the first reference.
    fn param(&mut self, row: TriggerRow, slot: usize, register: usize) -> NonZero<usize> {
        let params = match row {
            TriggerRow::New => &mut self.new,
            TriggerRow::Old => &mut self.old,
        };
        *params[slot].get_or_insert_with(|| {
            self.param_registers.push(register);
            NonZero::new(self.param_registers.len()).unwrap()
        })
    }
}

/// The parameter that stands for NEW.x or OLD.x. It carries the custom type
/// and the collation of column x, and marks the rowid and its INTEGER PRIMARY
/// KEY alias, which have INTEGER affinity as in SQLite. None for the rowid.
fn parameter_from_index(
    index: NonZero<usize>,
    column: Option<(&Column, Option<&ast::Type>)>,
) -> Expr {
    let nz = u32::try_from(index.get())
        .ok()
        .and_then(std::num::NonZeroU32::new)
        .expect("trigger parameter index must fit into NonZeroU32");
    match column {
        Some((column, custom_type)) => {
            let collation = column_collation(column).map(|collation| collation.name());
            Expr::Parameter(ast::Parameter::for_column(
                nz,
                custom_type.cloned(),
                collation.as_deref(),
                column.is_rowid_alias(),
            ))
        }
        None => Expr::Parameter(ast::Parameter::for_column(nz, None, None, true)),
    }
}

fn trigger_event_kind(event: &TriggerEvent) -> &'static str {
    match event {
        TriggerEvent::Delete => "delete",
        TriggerEvent::Insert => "insert",
        TriggerEvent::Update => "update",
        TriggerEvent::UpdateOf(_) => "update_of",
    }
}

fn trigger_command_kind(command: &ast::TriggerCmd) -> &'static str {
    match command {
        ast::TriggerCmd::Insert { .. } => "insert",
        ast::TriggerCmd::Update { .. } => "update",
        ast::TriggerCmd::Delete { .. } => "delete",
        ast::TriggerCmd::Select(_) => "select",
    }
}

fn populate_trigger_register_columns(resolver: &mut Resolver, ctx: &TriggerContext) {
    populate_trigger_row_register_columns(resolver, &ctx.table, ctx.new_registers.as_deref());
    populate_trigger_row_register_columns(resolver, &ctx.table, ctx.old_registers.as_deref());
}

/// NEW/OLD registers hold one register per table column followed by the rowid.
fn populate_trigger_row_register_columns(
    resolver: &mut Resolver,
    table: &BTreeTable,
    row_registers: Option<&[usize]>,
) {
    let Some(registers) = row_registers else {
        return;
    };
    let columns = table.columns();
    turso_assert!(
        registers.len() == columns.len() + 1,
        "a trigger row has one register per column and one for the rowid"
    );
    for (column, &register) in columns.iter().zip(registers) {
        let register_column =
            RegisterColumn::trigger_row_column(column, table.is_strict, resolver.schema());
        resolver.register_columns.insert(register, register_column);
    }
    let rowid_register = *registers
        .last()
        .expect("a trigger row has a rowid register");
    resolver
        .register_columns
        .insert(rowid_register, RegisterColumn::rowid());
}
