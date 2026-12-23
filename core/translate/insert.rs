use crate::alloc::TursoIteratorExt;
use crate::ast::{
    self, Expr, InsertBody, OneSelect, QualifiedName, ResolveType, ResultColumn, TriggerEvent,
    TriggerTime, Upsert, UpsertDo, With,
};
use crate::dialect::Refusal;
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::schema::ColumnLayout;
use crate::translate::collate::CollationSeq;
use crate::translate::emitter::delete::emit_replace_delete;
use crate::translate::emitter::gencol::{self, GeneratedColumns};
use crate::translate::emitter::new_values::{
    checks_virtual_generated_early, emit_generated_column_type_check, emit_input_conversion,
    emit_whole_row_type_check, row_conversion, RowConversionPoint, RowWrite, StatementValues,
};
use crate::translate::emitter::RegisterColumn;
use crate::translate::{roles, row_security};
use crate::turso_debug_assert;
use crate::{
    error::{SQLITE_CONSTRAINT_NOTNULL, SQLITE_CONSTRAINT_PRIMARYKEY},
    schema::{
        self, BTreeCharacteristics, BTreeTable, ColDef, ColDefFlags, Column, Index, ResolvedFkRef,
        Table, SQLITE_SEQUENCE_TABLE_NAME,
    },
    sync::Arc,
    translate::{
        emitter::{
            emit_cdc_autocommit_commit, emit_cdc_insns, emit_cdc_patch_record,
            emit_check_constraints, emit_make_record, prepare_cdc_if_necessary, OperationMode,
            Resolver,
        },
        expand::CteScope,
        expr::{
            bind_names_and_subqueries, emit_returning_results, emit_returning_scan_back,
            emit_typed_constraint_values_output, restore_returning_row_image_in_cache,
            seed_returning_row_image_in_cache, translate_expr, translate_expr_no_constant_opt,
            walk_expr, BindScope, NoConstantOptReason, QueryBindContext, ReturningBufferCtx,
            WalkControl,
        },
        fkeys::{
            emit_fk_child_new_key_check, emit_guarded_fk_decrement, emit_scan_fk_children,
            ChildRowWrite, ChildRowsSearch,
        },
        plan::{
            ColumnMask, ColumnUsedMask, EvalAt, JoinedTable, NonFromClauseSubquery, Operation,
            QueryDestination, ResultSetColumn, SubqueryOrigin, TableReferences,
        },
        planner::{names_row_id, ROWID_STRS},
        select::{bind_query, compile_query, BoundQuery},
        stmt_journal::{any_index_or_ipk_has_replace, set_insert_stmt_journal_flags},
        subquery::{
            bind_returning, emit_non_from_clause_subqueries_for_eval_at,
            emit_non_from_clause_subquery, plan_clause_subqueries, BoundReturning,
        },
        trigger_exec::{
            fire_triggers, has_triggers_including_temp, FiringEvent, FiringRow, FiringStatement,
        },
        upsert::{
            bind_do_update, emit_upsert, resolve_upsert_target, BoundDoUpdate, ResolvedUpsertTarget,
        },
    },
    vdbe::{
        affinity::Affinity,
        builder::{CursorKey, CursorType, DmlColumnContext, ProgramBuilder, ProgramBuilderOpts},
        insn::{to_u32, ConstraintInfo, FkCounterKind, IdxInsertFlags, InsertFlags, Insn},
        BranchOffset,
    },
    Connection, LimboError, Result, VirtualTable,
};
use compact_str::CompactString;
use gencol::compute_generated_columns;
use std::borrow::Cow;
use std::num::NonZeroUsize;
use turso_macros::turso_assert;

/// Validate anything with this insert statement that should throw an early parse error
fn validate(
    table_name: &str,
    resolver: &Resolver,
    _table: &Table,
    namespace: NamespaceRef,
    conn: &Arc<Connection>,
) -> Result<()> {
    // Check if this is a system table that should be protected from direct writes
    if !conn.is_nested_stmt()
        && !conn.is_mvcc_bootstrap_connection()
        && !crate::schema::allow_user_dml(table_name)
    {
        crate::bail_parse_error!("table {} may not be modified", table_name);
    }
    if resolver.table_overlay(namespace, table_name).is_some() {
        crate::bail_parse_error!("table {} may not be modified", table_name);
    }
    // Check if this table has any incompatible dependent views
    // Check if this is a materialized view. Must look up the schema of the
    // table's own database: a table in an attached database can share a name
    // with a materialized view in a different database.
    if resolver.with_schema(namespace.database_id, |s| {
        s.is_materialized_view(namespace.id, table_name)
    }) {
        crate::bail_parse_error!("cannot modify materialized view {}", table_name);
    }
    resolver.with_schema(namespace.database_id, |s| s.with_incompatible_dependent_views(namespace.id, table_name, |views| {
    if !views.is_empty() {
        use crate::incremental::view::DBSP_CIRCUIT_VERSION;
        crate::bail_parse_error!(
            "Cannot INSERT into table '{table_name}' because it has incompatible dependent materialized view(s): {}. \n\
             These views were created with a different DBSP version than the current version ({DBSP_CIRCUIT_VERSION}). \n\
             Please DROP and recreate the view(s) before modifying this table.",
            views.iter().map(|view| view.as_str()).collect::<Vec<_>>().join(", "),
        );
    }
    Ok(())
    }))
}

struct TempTableCtx {
    cursor_id: usize,
    loop_start_label: BranchOffset,
    loop_end_label: BranchOffset,
}

/// Labels for INSERT loop control flow
pub(super) struct InsertLoopLabels {
    /// Beginning of the loop for multiple-row inserts
    loop_start: BranchOffset,
    /// Label to jump to when a row is done processing (either inserted or upserted)
    pub(super) row_done: BranchOffset,
    /// Jump here at the complete end of the statement
    stmt_epilogue: BranchOffset,
    /// Jump here when the insert value SELECT source has been fully exhausted
    select_exhausted: Option<BranchOffset>,
}

/// Labels for rowid/key generation flow
struct InsertKeyLabels {
    /// Label to jump to when a generated key is ready for uniqueness check
    key_ready_for_check: BranchOffset,
    /// Label to jump to when no key is provided and one must be generated
    key_generation: BranchOffset,
}

#[allow(dead_code)]
pub(super) struct InsertEmitCtx<'a> {
    /// Parent table being inserted into
    pub(super) table: &'a Arc<BTreeTable>,

    /// Each index of the table, with the cursor that writes it.
    pub(super) idx_cursors: Vec<(Arc<Index>, usize)>,

    /// Context for if the insert values are materialized first
    /// into a temporary table
    temp_table_ctx: Option<TempTableCtx>,
    /// on conflict, default to ABORT
    on_conflict: ResolveType,
    /// The original statement-level ON CONFLICT clause (None = no explicit clause)
    statement_on_conflict: Option<ResolveType>,
    /// The first register of a row of the source, if a coroutine yields the rows
    source_start_reg: Option<usize>,
    /// The register to hold the rowid of a conflicting row
    pub(super) conflict_rowid_reg: usize,
    /// The cursor id of the table being inserted into
    pub(super) cursor_id: usize,

    /// Label to jump to on HALT
    halt_label: BranchOffset,
    /// Labels for loop control flow
    pub(super) loop_labels: InsertLoopLabels,
    /// Labels for key generation flow
    key_labels: InsertKeyLabels,

    /// CDC table info
    pub(super) cdc_table: Option<(usize, Arc<BTreeTable>)>,
    /// Autoincrement sequence table info
    autoincrement_meta: Option<AutoincMeta>,
    /// The namespace of the table.
    pub(super) namespace: NamespaceRef,
    /// Ephemeral table for buffering RETURNING results.
    /// When present, RETURNING rows are buffered into an ephemeral table during the DML loop,
    /// then scanned back and yielded to the caller after all DML is complete.
    pub(super) returning_buffer: Option<ReturningBufferCtx>,
    /// Ephemeral table of the rowids this statement inserted or updated, used
    /// when a DO UPDATE must fail on such a row (see
    /// [crate::dialect::WriteFacts::upsert_rejects_row_written_by_same_statement]).
    pub(super) written_rowids_cursor_id: Option<usize>,
}

impl<'a> InsertEmitCtx<'a> {
    fn new(
        program: &mut ProgramBuilder,
        resolver: &Resolver,
        table: &'a Arc<BTreeTable>,
        on_conflict: Option<ResolveType>,
        cdc_table: Option<(usize, Arc<BTreeTable>)>,
        temp_table_ctx: Option<TempTableCtx>,
        namespace: NamespaceRef,
    ) -> Result<Self> {
        // allocate cursor id's for each btree index cursor we'll need to populate the indexes
        let indices: Vec<_> = resolver.with_schema(namespace.database_id, |s| {
            s.get_indices(namespace.id, table.name.as_str())
                .cloned()
                .collect()
        });
        let mut idx_cursors = Vec::new();
        for idx in indices {
            let cursor_id = program.alloc_cursor_index(None, &idx)?;
            idx_cursors.push((idx, cursor_id));
        }
        let loop_labels = InsertLoopLabels {
            loop_start: program.allocate_label(),
            row_done: program.allocate_label(),
            stmt_epilogue: program.allocate_label(),
            select_exhausted: None,
        };
        let key_labels = InsertKeyLabels {
            key_ready_for_check: program.allocate_label(),
            key_generation: program.allocate_label(),
        };
        Ok(Self {
            table,
            idx_cursors,
            temp_table_ctx,
            on_conflict: on_conflict.unwrap_or(ResolveType::Abort),
            statement_on_conflict: on_conflict,
            source_start_reg: None,
            conflict_rowid_reg: program.alloc_register(),
            cursor_id: 0, // set later in emit_source_emission
            halt_label: program.allocate_label(),
            loop_labels,
            key_labels,
            cdc_table,
            autoincrement_meta: None,
            namespace,
            returning_buffer: None,
            written_rowids_cursor_id: None,
        })
    }
}

#[expect(clippy::too_many_arguments)]
#[turso_macros::trace_stack]
pub(super) fn bind_insert_statement(
    resolver: &Resolver,
    on_conflict: Option<ResolveType>,
    tbl_name: QualifiedName,
    columns: Vec<ast::Name>,
    default_columns: Vec<ast::Name>,
    mut body: InsertBody,
    mut returning: Vec<ResultColumn>,
    with: Option<With>,
    overriding_system_value: bool,
    binder: &mut super::bind::BindContext<'_>,
    connection: &Arc<crate::Connection>,
    root: &BindScope,
) -> Result<BoundInsert> {
    // The SELECT or VALUES source, RETURNING and DO UPDATE can name the CTEs.
    // A WITH clause of the source puts its CTEs on top of them, as SQLite's
    // sqlite3WithPush does, so a CTE of the source can hide one of the INSERT.
    let cte_scope = with
        .map(|with| CteScope::new(with, None, &[], resolver, binder))
        .transpose()?;
    let scope = BindScope {
        ctes: cte_scope.as_ref(),
        ..*root
    };

    let namespace = resolver.resolve_queried_table(&tbl_name)?;
    let database_id = namespace.database_id;
    let table_name = &tbl_name.name;
    let table = match resolver.with_schema(database_id, |s| {
        s.get_table(namespace.id, table_name.as_str())
    }) {
        Some(table) => table,
        None => {
            return Err(resolver.catalog.dialect.refusal_error(
                crate::dialect::Refusal::MissingRelation {
                    name: &crate::util::table_name_for_error(&tbl_name),
                },
            ))
        }
    };
    if binder.in_trigger && table.virtual_table().is_some() {
        crate::bail_parse_error!("unsafe use of virtual table \"{}\"", tbl_name.name.as_str());
    }
    validate(table_name.as_str(), resolver, &table, namespace, connection)?;
    roles::bind_stored_expressions_as_caller(resolver, namespace, &table)?;
    let allow_dbpage_write = if let Some(virtual_table) = table.virtual_table() {
        let allow_dbpage_write = {
            #[cfg(feature = "cli_only")]
            {
                virtual_table.name == crate::dbpage::DBPAGE_TABLE_NAME
                    && connection.db.opts.unsafe_testing
            }
            #[cfg(not(feature = "cli_only"))]
            {
                false
            }
        };
        if virtual_table.readonly() && !allow_dbpage_write {
            crate::bail_constraint_error!("Table is read-only: {}", virtual_table.name);
        }
        if matches!(body, InsertBody::Select(_, Some(_))) {
            crate::bail_parse_error!(
                "UPSERT not implemented for virtual table \"{}\"",
                virtual_table.name
            );
        }
        allow_dbpage_write
    } else {
        if table.btree().is_none() {
            crate::bail_error!(
                UndefinedTable,
                "no such table: {}",
                crate::util::table_name_for_error(&tbl_name)
            );
        }
        false
    };
    let gives_default_values = matches!(body, InsertBody::DefaultValues);
    let all_defaults = gives_default_values && columns.is_empty();
    let default_positions = positions_of_only_defaults(&table, &body);
    let is_default =
        |position: usize| all_defaults || default_positions.get(position).copied().unwrap_or(false);
    let BoundInsertValues {
        values,
        value_subqueries,
        mut upsert_actions,
        inserting_multiple_rows,
    } = bind_insert_values(
        binder,
        connection,
        resolver,
        &scope,
        &table,
        &columns,
        &mut body,
        namespace,
        tbl_name.alias.as_ref(),
    )?;
    let updates_on_conflict = upsert_actions
        .iter()
        .any(|(_, upsert)| matches!(upsert.do_clause, ast::UpsertDo::Set { .. }));
    // Each DO UPDATE arm binds the RETURNING clause again from the clause as
    // written, see bind_do_update.
    let returning_as_written = if updates_on_conflict {
        returning.clone()
    } else {
        Vec::new()
    };
    let (mut table_references, returning) = bind_insert_returning(
        binder,
        resolver,
        &table,
        table_name.as_str(),
        namespace,
        &mut returning,
        &scope,
        connection,
    )?;
    let returning_reads = roles::columns_read_of(
        &resolver.typing,
        table_references.joined_tables()[0].internal_id,
        returning.columns.iter().map(|column| &column.expr),
        &returning.subqueries,
    )?;
    let reads_columns = updates_on_conflict
        || upsert_actions
            .iter()
            .any(|(_, upsert)| upsert.index.is_some())
        || returning_reads.any();
    require_upsert_privileges(
        &table_references,
        &upsert_actions,
        returning_reads,
        resolver,
    )?;
    let mut row_checks = row_security::new_row_checks(
        resolver,
        namespace,
        table_name.as_str(),
        crate::security::policy::Command::Insert,
        reads_columns,
    );
    let mut upsert_row_checks = if updates_on_conflict {
        crate::translate::row_security::upsert_row_checks(resolver, namespace, table_name.as_str())
    } else {
        Default::default()
    };
    row_security::bind_checks(
        row_checks
            .iter_mut()
            .chain(&mut upsert_row_checks.conflicting_row)
            .chain(&mut upsert_row_checks.updated_row),
        &table_references.joined_tables()[0],
        resolver,
    )?;
    // The rowid determines which UPSERT arms can run. Resolve it before
    // binding those arms, but keep target errors after the source query.
    let rowid = BoundRowid::bind(&table, &columns, resolver);
    let constraints = if let Some(btree_table) = table.btree() {
        build_constraints_to_check(
            table_name.as_str(),
            &upsert_actions,
            btree_table.has_rowid,
            rowid.is_supplied(),
            resolver,
            namespace,
            btree_table.rowid_alias_conflict_clause,
            on_conflict.is_some(),
        )
    } else {
        ConstraintsToCheck::default()
    };
    // Like SQLite, code only an upsert arm that some constraint check can jump
    // to, and bind the names of a DO UPDATE arm only then (insert.c
    // sqlite3GenerateConstraintChecks calls upsert.c sqlite3UpsertDoUpdate
    // only for these arms). A non-unique index never conflicts.
    let reachable_upserts: Vec<bool> = (0..upsert_actions.len())
        .map(|position| {
            constraints
                .constraints_to_check
                .iter()
                .any(|(target, handler)| {
                    let can_conflict =
                        !matches!(target, ResolvedUpsertTarget::Index(index) if !index.unique);
                    can_conflict
                        && handler.or(constraints.upsert_catch_all_position) == Some(position)
                })
        })
        .collect();
    let mut do_updates = Vec::with_capacity(upsert_actions.len());
    for ((_, upsert), reachable) in upsert_actions.iter_mut().zip(&reachable_upserts) {
        let UpsertDo::Set { sets, where_clause } = &mut upsert.do_clause else {
            do_updates.push(None);
            continue;
        };
        if !reachable {
            // The arm is not bound, so the columns that it reads are not
            // known. PostgreSQL has one arm, and it is always bound.
            let mut read = roles::ColumnsRead::default();
            read.add_whole_table();
            require_target_reads(&table_references, &read, resolver);
            do_updates.push(None);
            continue;
        }
        let do_update = bind_do_update(
            binder,
            resolver,
            connection,
            &mut table_references,
            tbl_name.alias.as_ref().map(|alias| alias.as_str()),
            &scope,
            sets,
            where_clause.as_deref_mut(),
            returning_as_written.clone(),
        )?;
        let read = do_update.columns_read(sets, where_clause.as_deref(), &resolver.typing)?;
        require_target_reads(&table_references, &read, resolver);
        do_updates.push(Some(do_update));
    }

    let mut source = bind_insert_source(
        body,
        inserting_multiple_rows,
        binder,
        resolver,
        connection,
        &scope,
    )?;
    let num_values = match &source {
        InsertSource::Query(query) => query.plan.select_result_columns().len(),
        _ => values.len(),
    };
    let targets = bind_insert_columns(
        &table,
        columns,
        num_values,
        &is_default,
        &*resolver.catalog.dialect,
    )?;
    if !overriding_system_value && !connection.writes_stored_values() {
        for (position, target) in targets.iter().enumerate() {
            match target.column(&table) {
                Some(column) if !is_default(position) => column.ensure_insert_value_allowed()?,
                _ => {}
            }
        }
    }
    roles::require_write_privileges(
        resolver,
        namespace,
        &table.legacy_name_ref(),
        table.columns(),
        ast::Privilege::Insert,
        || {
            let given = if gives_default_values { &[] } else { &*targets };
            inserted_columns(&*resolver.catalog.dialect, &table, given, &default_columns)
        },
        &roles::ColumnsRead::default(),
    );
    if let InsertSource::Query(query) = &mut source {
        // The typer converts each value to its column's type, for any table.
        resolver
            .typing
            .assign_insert_source(&mut query.plan, &|position| {
                // The row computes a generated column. The source has a NULL there, which a
                // domain can refuse.
                targets
                    .get(position)
                    .and_then(|target| target.column(&table))
                    .filter(|column| !column.is_generated())
            })?;
    }
    let columns = InsertColumns::bind(&table, targets, rowid, resolver)?;
    let upserts = if upsert_actions.is_empty() {
        turso_assert!(
            do_updates.is_empty()
                && reachable_upserts.is_empty()
                && upsert_row_checks.conflicting_row.is_empty()
                && upsert_row_checks.updated_row.is_empty(),
            "an INSERT without ON CONFLICT clauses has no upsert state"
        );
        None
    } else {
        Some(Box::new(BoundUpserts {
            upsert_actions,
            do_updates,
            reachable_upserts,
            upsert_row_checks,
        }))
    };
    Ok(BoundInsert {
        table_name: tbl_name.name,
        columns,
        on_conflict,
        source,
        values,
        value_subqueries,
        table_references,
        returning,
        allow_dbpage_write,
        upserts,
        constraints,
        row_checks,
    })
}

pub(super) struct BoundInsert {
    table_name: ast::Name,
    columns: InsertColumns,
    on_conflict: Option<ResolveType>,
    source: InsertSource,
    #[allow(clippy::vec_box)]
    values: Vec<Box<Expr>>,
    /// See [BoundInsertValues::value_subqueries].
    value_subqueries: Vec<NonFromClauseSubquery>,
    pub(super) table_references: TableReferences,
    pub(super) returning: BoundReturning,
    allow_dbpage_write: bool,
    /// The bound ON CONFLICT clauses. None for an INSERT without one, which
    /// is most INSERTs: see [BoundUpserts].
    upserts: Option<Box<BoundUpserts>>,
    constraints: ConstraintsToCheck,
    row_checks: Vec<row_security::RowCheck>,
}

/// The ON CONFLICT clauses of an INSERT, bound. Each INSERT is bound into a
/// boxed [BoundInsert], and the four lists take 120 bytes, so an INSERT
/// without the clauses keeps none of them.
#[derive(Default)]
struct BoundUpserts {
    upsert_actions: Vec<(ResolvedUpsertTarget, Box<Upsert>)>,
    do_updates: Vec<Option<BoundDoUpdate>>,
    reachable_upserts: Vec<bool>,
    upsert_row_checks: row_security::UpsertRowChecks,
}

#[turso_macros::trace_stack]
pub(super) fn compile_insert(
    bound: BoundInsert,
    resolver: &mut Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
) -> Result<()> {
    let BoundInsert {
        table_name,
        columns,
        on_conflict,
        source,
        mut values,
        value_subqueries,
        mut table_references,
        mut returning,
        allow_dbpage_write,
        upserts,
        constraints,
        row_checks,
    } = bound;
    let BoundUpserts {
        upsert_actions,
        mut do_updates,
        reachable_upserts,
        upsert_row_checks,
    } = upserts.map(|upserts| *upserts).unwrap_or_default();
    let target = &table_references.joined_tables()[0];
    let table = target.table.clone();
    let namespace = target.namespace;
    let database_id = namespace.database_id;
    let lowercase_name = table.legacy_name_ref();
    program.extend(&ProgramBuilderOpts::new(1, 30, 5));
    roles::hide_constraint_values_from_role_without_select(
        program,
        resolver,
        connection,
        namespace,
        &lowercase_name,
    );

    let mut upsert_actions: Vec<_> = upsert_actions
        .into_iter()
        .map(|(target, action)| (target, program.allocate_label(), action))
        .collect();

    let is_mvcc = connection.mv_store_for_db(database_id).is_some();

    let cdc_table = if table.virtual_table().is_some() {
        None
    } else {
        prepare_cdc_if_necessary(
            program,
            resolver.schema(),
            database_id,
            Some(&lowercase_name),
        )?
    };

    program.begin_write_on_database(database_id, resolver)?;

    // The row of VALUES reads no table, so each subquery in it runs once, before the row.
    let mut planned_value_subqueries = Vec::new();
    plan_clause_subqueries(
        program,
        &mut planned_value_subqueries,
        &mut TableReferences::new_empty(),
        values.iter_mut().map(|value| &mut **value),
        value_subqueries,
        resolver,
    )?;
    emit_non_from_clause_subqueries_for_eval_at(
        program,
        resolver,
        &mut planned_value_subqueries,
        &[],
        None,
        EvalAt::BeforeLoop,
        |_| true,
    )?;

    returning.plan(program, &mut table_references, resolver)?;
    let BoundReturning {
        columns: result_columns,
        subqueries: mut returning_subqueries,
    } = returning;
    if let Some(virtual_table) = table.virtual_table() {
        return translate_virtual_table_insert(
            program,
            resolver,
            virtual_table,
            columns,
            &values,
            source,
            table_references,
            result_columns,
            returning_subqueries,
            allow_dbpage_write,
            on_conflict,
            connection,
        );
    }
    let inserting_multiple_rows = matches!(source, InsertSource::Query(_));
    let btree_table = table.btree().expect("bound INSERT target");
    let fk_enabled = connection.foreign_keys_enabled();
    let has_fks = fk_enabled
        && (resolver.with_schema(database_id, |s| {
            s.has_child_fks(namespace.id, table_name.as_str())
        }) || resolver.with_schema(database_id, |s| {
            s.any_resolved_fks_referencing(namespace.id, table_name.as_str())
        }));
    if !btree_table.has_rowid {
        if has_fks {
            crate::bail_parse_error!("foreign keys on WITHOUT ROWID tables are not supported");
        }
        if on_conflict == Some(ResolveType::Replace) || !upsert_actions.is_empty() {
            crate::bail_parse_error!(
                "UPSERT and REPLACE on WITHOUT ROWID tables are not supported"
            );
        }
        if cdc_table.is_some() {
            crate::bail_parse_error!("CDC on WITHOUT ROWID tables is not supported");
        }
        if resolver.with_schema(database_id, |s| {
            !s.get_dependent_materialized_views(namespace.id, btree_table.name.as_str())
                .is_empty()
        }) {
            crate::bail_parse_error!(
                "materialized views on WITHOUT ROWID tables are not supported"
            );
        }
        if resolver.with_schema(database_id, |s| {
            s.get_indices(namespace.id, table_name.as_str())
                .next()
                .is_some()
        }) {
            crate::bail_parse_error!("secondary indexes on WITHOUT ROWID tables are not supported");
        }
    }

    // Each constraint to check, one for each index and one for a rowid that
    // the statement gives, adds about ten instructions: its key, its record,
    // its insert and its checks. Make room for them at once, so that the
    // instructions are not copied at each doubling of the Vec.
    program.reserve_insns(10 * constraints.constraints_to_check.len());
    for ((_, _, action), update) in upsert_actions.iter_mut().zip(&mut do_updates) {
        if let Some(update) = update {
            let UpsertDo::Set { where_clause, .. } = &mut action.do_clause else {
                unreachable!("bound DO UPDATE arm")
            };
            update.plan(
                program,
                resolver,
                &mut table_references,
                where_clause.as_deref_mut(),
            )?;
        }
    }
    let mut ctx = InsertEmitCtx::new(
        program,
        resolver,
        &btree_table,
        on_conflict,
        cdc_table,
        None,
        namespace,
    )?;

    // Open a buffer for the RETURNING results.
    // All DML completes before any RETURNING rows are yielded to the caller.
    if !result_columns.is_empty() {
        ctx.returning_buffer = Some(ReturningBufferCtx::open(
            program,
            &btree_table.name.key(),
            &result_columns,
            &table_references,
            !inserting_multiple_rows,
        )?);
    }

    if resolver
        .facts()
        .writes
        .upsert_rejects_row_written_by_same_statement
        && upsert_actions
            .iter()
            .any(|(_, _, upsert)| matches!(upsert.do_clause, UpsertDo::Set { .. }))
    {
        let cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(btree_table.clone()));
        program.emit_insn(Insn::OpenEphemeral {
            cursor_id,
            is_table: true,
        });
        ctx.written_rowids_cursor_id = Some(cursor_id);
    }

    if ctx.table.has_autoincrement && !is_mvcc {
        init_autoincrement(program, &mut ctx, resolver)?;
    }

    let table_row_start_reg = init_source_emission(
        program,
        &table,
        connection,
        &mut ctx,
        resolver,
        source,
        &columns,
        &table_references,
        namespace,
    )?;
    let has_upsert = !upsert_actions.is_empty();

    // Set up the program to return result columns if RETURNING is specified
    if !result_columns.is_empty() {
        program.result_columns.clone_from(&result_columns);
    }
    let has_user_provided_rowid = btree_table.has_rowid && columns.rowid.is_supplied();
    let insertion = build_insertion(program, &table, &columns, table_row_start_reg)?;

    // The statements of the triggers take the conflict resolution of an
    // enclosing UPSERT DO UPDATE, which forces ABORT, or else of the OR clause
    // of this INSERT, as in SQLite. Without both, they keep their own.
    let firing = FiringStatement {
        table: &btree_table,
        namespace,
        event: FiringEvent::Insert,
        conflict_override: program
            .trigger_conflict_override
            .or(ctx.statement_on_conflict),
    };
    let before_triggers = resolver.triggers().of(&firing, TriggerTime::Before)?;
    // NEW is the row itself (see emit_row_for_before_triggers), so a BEFORE trigger that
    // assigns to NEW writes the registers of these columns.
    translate_rows(
        program,
        resolver,
        &insertion,
        &ctx,
        &values,
        before_triggers.assigned_new_columns(),
    )?;

    // Emit subqueries for RETURNING clause (uncorrelated subqueries are evaluated once)
    emit_non_from_clause_subqueries_for_eval_at(
        program,
        resolver,
        &mut returning_subqueries,
        &[],
        Some(&table_references),
        EvalAt::BeforeLoop,
        |_| true,
    )?;

    // The row is now in the registers of `insertion`, as the source gave it. The rest follows
    // the order of sqlite3Insert:
    //   1. BEFORE triggers, which see the row converted to the column types
    //   2. rowid: NewRowid or MustBeInt
    //   3. NOT NULL, CHECK, uniqueness, foreign keys, with the conversion of the row to the
    //      column types at the points of `conversion`
    //   4. MakeRecord, Insert, AFTER triggers
    let has_before_triggers = !before_triggers.is_empty();
    let conversion = row_conversion(
        resolver,
        connection,
        ctx.table,
        RowWrite::Insert {
            has_before_triggers,
            triggers_assign_new: !before_triggers.assigned_new_columns().is_empty(),
        },
        &ctx.table.check_constraints,
    );
    // Whether the row itself, not a copy, is converted before the BEFORE triggers, so that the
    // conversion below only checks it.
    let before_triggers_read_row =
        has_before_triggers && conversion.values == RowConversionPoint::NotNullChecks;
    if has_before_triggers {
        let new_key_reg =
            emit_new_rowid_for_before_triggers(program, &insertion, has_user_provided_rowid);
        let new_registers = if before_triggers_read_row {
            // The triggers read the registers of the row itself as NEW: a trigger of the dialect
            // can assign NEW.
            emit_input_conversion(
                program,
                resolver,
                ctx.table,
                insertion.first_col_register(),
                &ctx.table.column_layout()?,
                StatementValues::of_insert(program),
            )?;
            let new_registers = emit_row_for_before_triggers(
                program,
                resolver,
                &insertion,
                &btree_table,
                new_key_reg,
            )?;
            emit_generated_column_type_check(
                program,
                ctx.table,
                insertion.first_col_register(),
                GeneratedColumns::All,
            )?;
            new_registers
        } else {
            turso_assert!(
                before_triggers.assigned_new_columns().is_empty(),
                "a BEFORE trigger that assigns NEW makes the row convert before NOT NULL"
            );
            emit_converted_copy_for_before_triggers(
                program,
                resolver,
                ctx.table,
                &insertion,
                new_key_reg,
            )?
        };
        // An INSERT has no OLD row. RAISE(IGNORE) skips the row.
        let row = FiringRow::new(Some(new_registers), None, ctx.loop_labels.row_done);
        fire_triggers(program, resolver, &firing, &before_triggers, &row)?;
    }

    let dml_ctx = DmlColumnContext::from_column_reg_mapping(insertion.row_registers(), None);

    if has_user_provided_rowid {
        emit_check_for_user_provided_rowid(program, &insertion, &ctx);
    }

    program.preassign_label_to_next_insn(ctx.key_labels.key_generation);

    if ctx.table.has_rowid && insertion.generate_rowid_on_null {
        emit_rowid_generation(program, &ctx, &insertion, resolver, is_mvcc)?;
    }

    program.preassign_label_to_next_insn(ctx.key_labels.key_ready_for_check);

    // For AUTOINCREMENT tables with an explicit rowid, record it before CHECK
    // constraints. SQLite advances sqlite_sequence even when INSERT OR IGNORE
    // skips the row due to a CHECK failure.
    if has_user_provided_rowid {
        if is_mvcc && ctx.table.has_autoincrement {
            // MVCC mode: advance the implicit sequence's disk watermark past
            // the user-supplied rowid so the next auto-generated rowid is
            // strictly greater. The helper is a no-op when the explicit
            // rowid is already <= current watermark.
            let seq_name = crate::schema::autoincrement_sequence_name(
                &resolver.mangle_name(ctx.namespace, &ctx.table.name.key()),
            );
            let seq = resolver
                .with_schema(ctx.namespace.database_id, |s| {
                    s.get_sequence(NamespaceId::ROOT, &seq_name).cloned()
                })
                .ok_or_else(|| {
                    crate::LimboError::InternalError(format!(
                        "missing implicit sequence for AUTOINCREMENT table \"{}\"",
                        ctx.table.name.key()
                    ))
                })?;
            crate::translate::sequence::emit_disk_advance_past(
                program,
                resolver,
                NamespaceRef::root_of(ctx.namespace.database_id),
                &seq_name,
                &seq,
                insertion.key_register(),
            )?;
        } else if let Some(AutoincMeta { r_max_rowid, .. }) = ctx.autoincrement_meta {
            program.emit_insn(Insn::MemMax {
                dest_reg: r_max_rowid,
                src_reg: insertion.key_register(),
            });
        }
    }
    // An INSERT run by a trigger reads sqlite_sequence from disk, so it cannot
    // see the rowids this statement has used unless they are written first.
    if let Some(meta) = ctx
        .autoincrement_meta
        .filter(|meta| meta.trigger_inserts_into_table)
    {
        emit_write_sqlite_sequence(program, resolver, ctx.namespace.database_id, meta)?;
    }

    // We need to emit NOT NULL constraints (and their actions) a first time for stored columns,
    // then compute virtual columns, and then emit constraints+actions again for virtual columns
    // only. For example, when running this:
    //
    //   CREATE TABLE t(a NOT NULL DEFAULT 5, b AS (a + 1) NOT NULL);
    //   INSERT OR REPLACE INTO t(a) VALUES(NULL);
    //
    //  We need to do the following steps in order:
    //    1. replace `a` with 5 (the NOT NULL REPLACE action)
    //    2. compute `b`
    //    3. check that `b` isn't null (the NOT NULL constraint)
    //
    // The NOT NULL checks run here, unless `conversion.values` is
    // NotNullChecks: then they run after the conversion. The order decides
    // which error a statement reports first.
    let maybe_type_check_table = ctx.table.is_strict.then(|| Arc::clone(ctx.table));
    if conversion.values != RowConversionPoint::NotNullChecks {
        emit_notnulls(program, &ctx, &insertion, resolver, false, |column| {
            !column.is_generated()
        })?;
    }
    let table_ref = ctx.table;
    let layout = ctx.table.column_layout()?;
    let convert_row = |program: &mut ProgramBuilder, resolver: &Resolver| -> Result<()> {
        if !before_triggers_read_row {
            emit_input_conversion(
                program,
                resolver,
                table_ref,
                insertion.first_col_register(),
                &layout,
                StatementValues::of_insert(program),
            )?;
        }
        if let Some(type_check_table) = &maybe_type_check_table {
            // We don't check generated columns in this initial pass because their dependencies
            // could still be REPLACEd.
            program.emit_insn(Insn::TypeCheck {
                start_reg: insertion.first_col_register(),
                count: insertion.num_non_virtual_cols,
                check_generated: false,
                table_reference: Arc::clone(type_check_table),
            });
        }
        Ok(())
    };
    // RowConversionPoint::UniqueChecks converts the row in
    // emit_preflight_constraint_checks.
    if conversion.values != RowConversionPoint::UniqueChecks {
        convert_row(program, resolver)?;
    }
    emit_notnulls(program, &ctx, &insertion, resolver, true, |column| {
        !column.is_generated() && conversion.values == RowConversionPoint::NotNullChecks
    })?;

    // The type check of the whole row at `conversion.row`: it checks the STORED generated
    // columns, which the type check above leaves out, and again the values that NOT NULL ON
    // CONFLICT REPLACE put in place of a NULL.
    let has_generated_columns = insertion.has_generated_columns();
    let checks_virtual_early = conversion.row != RowConversionPoint::NotNullChecks
        && checks_virtual_generated_early(
            ctx.table,
            conversion.row == RowConversionPoint::UniqueChecks,
        );
    let check_whole_row = |program: &mut ProgramBuilder| -> Result<()> {
        if has_generated_columns {
            emit_whole_row_type_check(
                program,
                table_ref,
                insertion.first_col_register(),
                checks_virtual_early,
            )?;
        }
        Ok(())
    };
    if has_generated_columns {
        compute_generated_columns(
            program,
            &ctx.table.columns_topo_sort()?,
            &dml_ctx,
            resolver,
            &btree_table,
        )?;
        if conversion.row == RowConversionPoint::NotNullChecks {
            check_whole_row(program)?;
        } else if checks_virtual_early {
            emit_generated_column_type_check(
                program,
                ctx.table,
                insertion.first_col_register(),
                GeneratedColumns::VirtualOnly,
            )?;
        }

        emit_notnulls(
            program,
            &ctx,
            &insertion,
            resolver,
            true,
            Column::is_generated,
        )?;
    }
    if conversion.row == RowConversionPoint::CheckConstraints {
        check_whole_row(program)?;
    }

    // Rows that row-level security does not let the role write fail before
    // the CHECK constraints, as in PostgreSQL, and before ON CONFLICT looks
    // for a conflicting row, so that every row proposed is checked.
    crate::translate::row_security::emit_row_checks(
        program,
        resolver,
        &row_checks,
        &table_references,
        insertion.key_register(),
        insertion.row_registers(),
    )?;

    // Evaluate CHECK constraints after NOT NULL default substitution and before
    // index mutations.
    emit_check_constraints(
        program,
        &ctx.table.check_constraints,
        resolver,
        ctx.table,
        insertion.key_register(),
        insertion.row_registers(),
        connection,
        ctx.on_conflict,
        ctx.loop_labels.row_done,
        &table_references,
    )?;

    // We need to separate index handling and insertion into a `preflight` and a
    // `commit` phase, because in UPSERT mode we might need to skip the actual insertion, as we can
    // have a naked ON CONFLICT DO NOTHING, so if we eagerly insert any indexes, we could insert
    // invalid index entries before we hit a conflict down the line.
    //
    // REPLACE (whether statement-level OR REPLACE or constraint-level ON CONFLICT REPLACE)
    // deletes conflicting rows in preflight; the new index entries are still inserted
    // in the commit phase. It applies to every constraint that no UPSERT clause handles.
    // When there's no statement-level override (e.g. INSERT OR ...), individual
    // constraints keep their DDL modes, so some of them can use REPLACE while others
    // don't. This mixed-mode detection is unnecessary when a statement override exists,
    // because the override applies uniformly to all constraints.
    let has_ddl_replace = ctx.statement_on_conflict.is_none()
        && resolver.with_schema(ctx.namespace.database_id, |schema| {
            any_index_or_ipk_has_replace(
                ctx.table.rowid_alias_conflict_clause,
                schema
                    .get_indices(ctx.namespace.id, ctx.table.name.as_str())
                    .map(|idx| idx.on_conflict),
            )
        });
    let on_replace = matches!(ctx.on_conflict, ResolveType::Replace) || has_ddl_replace;
    let recheck_after_replace_reg = (on_replace && has_fks).then(|| {
        let reg = program.alloc_register();
        program.emit_insn(Insn::Integer {
            value: 0,
            dest: reg,
        });
        reg
    });
    let mut preflight_ctx = PreflightCtx {
        upsert_actions: &upsert_actions,
        on_replace,
        effective_on_conflict: ctx.on_conflict,
        recheck_after_replace_reg,
        connection,
        table_references: &mut table_references,
    };

    // Populate register-to-affinity map so partial index WHERE clauses get
    // correct column affinity during INSERT.
    //
    // Partial index WHEREs use rewrite_partial_index_where which converts
    // column refs to Expr::Register — register_columns handles those.
    //
    // Without this, comparisons like `integer_col < '2'` lose their
    // INTEGER affinity and evaluate under type-ordering rules, producing
    // wrong index entries. Collations likewise: a rewritten reference to a
    // NOCASE column must keep comparing case-insensitively.
    //
    // One entry for each column mapping and one for the rowid. With the room
    // reserved, the map does not grow while it is filled.
    resolver
        .register_columns_mut()
        .reserve(insertion.col_mappings.len() + 1);
    for cm in &insertion.col_mappings {
        let register_column = RegisterColumn::table_column(cm.column);
        resolver
            .register_columns
            .insert(cm.register, register_column);
    }
    resolver
        .register_columns
        .insert(insertion.key_register(), RegisterColumn::rowid());

    // At RowConversionPoint::UniqueChecks, emit_preflight_constraint_checks converts the given
    // values and checks the types of the whole row.
    let mut convert_at_unique_checks =
        |program: &mut ProgramBuilder, resolver: &Resolver| -> Result<()> {
            if conversion.values == RowConversionPoint::UniqueChecks {
                convert_row(program, resolver)?;
            }
            check_whole_row(program)?;
            Ok(())
        };
    let probed_keys = emit_preflight_constraint_checks(
        program,
        &mut ctx,
        resolver,
        &insertion,
        &constraints,
        &mut preflight_ctx,
        (conversion.row == RowConversionPoint::UniqueChecks)
            .then_some(&mut convert_at_unique_checks),
    )?;

    // Create and insert the record
    if let StatementValues::Stored = StatementValues::of_insert(program) {
        emit_make_record(
            program,
            insertion.col_mappings.iter().map(|m| m.column),
            insertion.base_reg,
            insertion.record_register(),
        );
    } else {
        // The values have the affinity of their columns since the input conversion.
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(insertion.base_reg),
            count: to_u32(insertion.num_non_virtual_cols),
            dest_reg: to_u32(insertion.record_register()),
            index_name: None,
            affinity_str: None,
        });
    }

    let index_records = emit_index_records(program, resolver, &insertion, &ctx, &probed_keys)?;

    // The AFTER INSERT triggers fire after the row is written, but the foreign
    // key checks below need to know whether there are any.
    let after_triggers = resolver.triggers().of(&firing, TriggerTime::After)?;
    let has_after_triggers = !after_triggers.is_empty();

    if has_fks {
        // The FK checks run before any writes (IdxInsert / Insert), in the
        // order of SQLite's sqlite3FkCheck: first the parent of the new row,
        // then the child rows that the new row repairs.
        //
        // A single-row insert of an immediate FK halts when the parent is
        // missing, so no index entry is written. Like SQLite, it counts the
        // violation instead when something can still insert the parent: a
        // later row, an AFTER trigger of this row, or, when this INSERT runs
        // in a trigger, the rest of the statement that fired the trigger.
        // The count is checked when the statement ends.
        let runs_in_trigger = program.flags.is_subprogram();
        let fk_layout = btree_table.column_layout()?;
        emit_fk_child_insert_checks(
            program,
            &btree_table,
            insertion.first_col_register(),
            insertion.key_register(),
            inserting_multiple_rows || has_after_triggers || runs_in_trigger,
            resolver,
            namespace,
            &fk_layout,
        )?;
        // The new row repairs the violations of the child rows that reference
        // its key. A violation of an immediate FK is only counted before this
        // point by a REPLACE delete, an earlier row, a trigger, or the
        // statement that fired this trigger. The scan comes before the AFTER
        // triggers, so it does not find the child rows that they insert: those
        // rows found their parent and counted no violation.
        emit_parent_side_fk_decrement_on_insert(
            program,
            &btree_table,
            &insertion,
            on_replace
                || inserting_multiple_rows
                || has_before_triggers
                || has_after_triggers
                || runs_in_trigger,
            resolver,
            namespace,
        )?;
    }

    let probes_hold = !on_replace && !has_upsert;
    emit_commit_phase(program, &ctx, &index_records, probes_hold);

    // The rest of the INSERT uses an empty map. The AFTER triggers and the
    // UPSERT fill maps of their own, and they take this map as the spare map.
    resolver.release_register_columns();

    let mut insert_flags = InsertFlags::new().set_last_rowid();

    // For REPLACE (statement-level or constraint-level), we need to force a seek on the
    // insert, as we may have already deleted the conflicting row and the cursor is not
    // guaranteed to be positioned.
    if matches!(ctx.on_conflict, ResolveType::Replace) || has_ddl_replace {
        insert_flags = insert_flags.require_seek();
    }
    program.emit_insn(Insn::Insert {
        cursor: ctx.cursor_id,
        key_reg: insertion.key_register(),
        record_reg: insertion.record_register(),
        flag: insert_flags,
        // Runtime change attribution must use the resolved table identity,
        // not the SQL token spelling (`"t"`, `[t]`, aliases, case, ...).
        table_name: btree_table.name.compact_key(),
    });
    emit_remember_written_rowid(program, &ctx, insertion.key_register());

    // CDC must capture the row right after the INSERT updated the table, before any AFTER
    // trigger or FK action this INSERT fires can write further CDC rows of their own.
    if let Some((cdc_cursor_id, _)) = &ctx.cdc_table {
        let after_record_reg = emit_cdc_patch_record(
            program,
            &table,
            insertion.first_col_register(),
            insertion.record_register(),
            insertion.key_register(),
            &ColumnLayout::from_table(&table)?,
        );
        emit_cdc_insns(
            program,
            resolver,
            OperationMode::INSERT,
            *cdc_cursor_id,
            insertion.key_register(),
            None,
            after_record_reg,
            None,
            table_name.as_str(),
        )?;
    }

    // RETURNING reads the row before the AFTER triggers run, as in SQLite, so
    // a subquery in it does not see what a trigger writes.
    emit_insert_returning_row(
        program,
        resolver,
        &table_references,
        &result_columns,
        &mut returning_subqueries,
        insertion.first_col_register(),
        insertion.key_register(),
        ctx.returning_buffer.as_ref(),
        &btree_table.column_layout()?,
    )?;

    // Fire AFTER INSERT triggers
    if has_after_triggers {
        // Build raw NEW registers for AFTER triggers.
        let new_registers_after: Vec<usize> = insertion
            .row_registers()
            .map(|(_, reg)| reg)
            .chain(std::iter::once(insertion.key_register()))
            .collect();
        // RAISE(IGNORE) in an AFTER trigger should only abort the trigger body,
        // not skip post-row work (FK counters, autoincrement, CDC).
        // Use a label that falls through to the next instruction after the trigger loop.
        let after_trigger_done = program.allocate_label();
        let row_after = FiringRow::new(Some(new_registers_after), None, after_trigger_done);
        fire_triggers(program, resolver, &firing, &after_triggers, &row_after)?;
        program.preassign_label_to_next_insn(after_trigger_done);
    }

    program.emit_insn(Insn::Goto {
        target_pc: ctx.loop_labels.row_done,
    });
    if !upsert_actions.is_empty() {
        resolve_upserts(
            program,
            resolver,
            &upsert_actions,
            &reachable_upserts,
            &mut do_updates,
            &ctx,
            &insertion,
            &table,
            connection,
            &mut table_references,
            &upsert_row_checks,
        )?;
    }

    emit_epilogue(program, resolver, &ctx, inserting_multiple_rows)?;

    {
        let has_statement_conflict = ctx.statement_on_conflict.is_some();
        let notnull_col_exists = insertion.col_mappings.iter().any(|m| {
            m.column.notnull() && (!insertion.generate_rowid_on_null || !m.column.is_rowid_alias())
        });
        let has_unique = !constraints.constraints_to_check.is_empty();
        let has_triggers = has_before_triggers || has_after_triggers;
        let has_upsert_do_update = upsert_actions
            .iter()
            .any(|(_, _, upsert)| matches!(upsert.do_clause, UpsertDo::Set { .. }));
        let has_returning = !result_columns.is_empty();
        set_insert_stmt_journal_flags(
            program,
            resolver,
            namespace,
            ctx.table,
            has_statement_conflict,
            ctx.on_conflict,
            inserting_multiple_rows,
            has_triggers,
            has_returning,
            has_fks,
            has_upsert,
            has_upsert_do_update,
            btree_table.has_autoincrement,
            notnull_col_exists,
            has_unique,
        );
    }

    program.result_columns = result_columns;
    program.table_references.extend(table_references);
    Ok(())
}

/// The register that holds the rowid of NEW for the BEFORE INSERT triggers. The statement makes
/// the rowid after the triggers, so until then SQLite shows -1, or the rowid that the statement
/// gives, as an integer.
fn emit_new_rowid_for_before_triggers(
    program: &mut ProgramBuilder,
    insertion: &Insertion,
    has_user_provided_rowid: bool,
) -> usize {
    let new_key_reg = program.alloc_register();
    if has_user_provided_rowid {
        program.emit_insn(Insn::Copy {
            src_reg: insertion.key_register(),
            dst_reg: new_key_reg,
            extra_amount: 0,
        });
        let key_is_given = program.allocate_label();
        program.emit_insn(Insn::NotNull {
            reg: new_key_reg,
            target_pc: key_is_given,
        });
        program.emit_insn(Insn::Integer {
            value: -1,
            dest: new_key_reg,
        });
        program.preassign_label_to_next_insn(key_is_given);
        program.emit_insn(Insn::MustBeInt {
            reg: new_key_reg,
            target_pc: None,
        });
    } else {
        program.emit_insn(Insn::Integer {
            value: -1,
            dest: new_key_reg,
        });
    }
    new_key_reg
}

/// Computes the generated columns of the converted row for the BEFORE INSERT triggers, which
/// read the registers of the row itself as NEW, and returns the register of each column of NEW
/// followed by `new_key_reg`, the register of its rowid.
fn emit_row_for_before_triggers(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    insertion: &Insertion,
    table: &Arc<BTreeTable>,
    new_key_reg: usize,
) -> Result<Vec<usize>> {
    // NEW reads the rowid alias column as the rowid.
    let new_registers: Vec<usize> = insertion
        .col_mappings
        .iter()
        .map(|mapping| {
            if mapping.column.is_rowid_alias() {
                new_key_reg
            } else {
                mapping.register
            }
        })
        .collect();
    if insertion.has_generated_columns() {
        let dml_ctx = DmlColumnContext::from_column_reg_mapping(
            insertion
                .col_mappings
                .iter()
                .map(|mapping| mapping.column)
                .zip(new_registers.iter().copied()),
            None,
        );
        compute_generated_columns(
            program,
            &table.columns_topo_sort()?,
            &dml_ctx,
            resolver,
            table,
        )?;
    }

    Ok(new_registers
        .into_iter()
        .chain(std::iter::once(new_key_reg))
        .collect())
}

/// Copies the row of `insertion` and converts the copy to the column types for the BEFORE
/// INSERT triggers, as sqlite3Insert does (`sqlite3TableAffinity(v, pTab, regCols+1)` before
/// the triggers). The row itself is converted later, at its conversion point. Returns the
/// register of each column of NEW, followed by `new_key_reg`, the register of its rowid.
/// The table has no generated column: generated columns convert the row itself.
fn emit_converted_copy_for_before_triggers(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table: &Arc<BTreeTable>,
    insertion: &Insertion,
    new_key_reg: usize,
) -> Result<Vec<usize>> {
    let layout = table.column_layout()?;
    let column_count = layout.num_non_virtual_cols();
    turso_assert!(
        column_count == table.columns().len(),
        "the copy for the BEFORE triggers is only made for a table without generated columns"
    );
    let copy_start = program.alloc_registers(column_count);
    program.emit_insn(Insn::Copy {
        src_reg: insertion.first_col_register(),
        dst_reg: copy_start,
        extra_amount: column_count - 1,
    });
    emit_input_conversion(
        program,
        resolver,
        table,
        copy_start,
        &layout,
        StatementValues::of_insert(program),
    )?;
    // NEW reads the rowid alias column as the rowid.
    Ok(layout
        .row_registers(table.columns(), copy_start, new_key_reg)
        .map(|(_, register)| register)
        .chain(std::iter::once(new_key_reg))
        .collect())
}

/// Emits the RETURNING subqueries of an INSERT against the row whose column
/// values start at `reg_columns_start` and whose rowid is in `rowid_reg`.
fn emit_returning_subqueries(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    target_table: &JoinedTable,
    returning_subqueries: &mut [NonFromClauseSubquery],
    reg_columns_start: usize,
    rowid_reg: usize,
    layout: &ColumnLayout,
) -> Result<()> {
    let cache_state = seed_returning_row_image_in_cache(
        target_table,
        reg_columns_start,
        rowid_reg,
        resolver,
        layout,
    )?;
    let result: Result<()> = (|| {
        for subquery in returning_subqueries
            .iter_mut()
            .filter(|s| !s.has_been_evaluated())
        {
            let rerun_for_target_scan =
                subquery.reads_table(target_table.namespace, target_table.table.name());
            let subquery_plan = subquery.consume_plan(EvalAt::Loop(0));
            emit_non_from_clause_subquery(
                program,
                resolver,
                *subquery_plan,
                &subquery.query_type,
                subquery.correlated || rerun_for_target_scan,
            )?;
        }
        Ok(())
    })();
    restore_returning_row_image_in_cache(resolver, cache_state);
    result
}

pub(super) fn emit_remember_written_rowid(
    program: &mut ProgramBuilder,
    ctx: &InsertEmitCtx,
    rowid_reg: usize,
) {
    let Some(cursor_id) = ctx.written_rowids_cursor_id else {
        return;
    };
    let empty_record_reg = program.alloc_register();
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(rowid_reg),
        count: 0,
        dest_reg: to_u32(empty_record_reg),
        index_name: None,
        affinity_str: None,
    });
    program.emit_insn(Insn::Insert {
        cursor: cursor_id,
        key_reg: rowid_reg,
        record_reg: empty_record_reg,
        // The rowid comes from the row, not from NewRowid, so the insert has to
        // seek to keep the table's cells in order for the NotExists lookup.
        flag: InsertFlags::new()
            .require_seek()
            .is_ephemeral_table_insert(),
        table_name: ctx.table.name.compact_key(),
    });
}

/// If the user provided an explicit rowid for this insert, we must validate that it is an Integer and non-null
fn emit_check_for_user_provided_rowid(
    program: &mut ProgramBuilder,
    insertion: &Insertion,
    ctx: &InsertEmitCtx,
) {
    let must_be_int_label = program.allocate_label();
    program.emit_insn(Insn::NotNull {
        reg: insertion.key_register(),
        target_pc: must_be_int_label,
    });

    program.emit_insn(Insn::Goto {
        target_pc: ctx.key_labels.key_generation,
    });

    program.preassign_label_to_next_insn(must_be_int_label);
    program.emit_insn(Insn::MustBeInt {
        reg: insertion.key_register(),
        target_pc: None,
    });

    program.emit_insn(Insn::Goto {
        target_pc: ctx.key_labels.key_ready_for_check,
    });
}

fn emit_epilogue(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    ctx: &InsertEmitCtx,
    inserting_multiple_rows: bool,
) -> Result<()> {
    if inserting_multiple_rows {
        if let Some(temp_table_ctx) = &ctx.temp_table_ctx {
            program.preassign_label_to_next_insn(ctx.loop_labels.row_done);

            program.emit_insn(Insn::Next {
                cursor_id: temp_table_ctx.cursor_id,
                pc_if_next: temp_table_ctx.loop_start_label,
                fullscan: false,
                is_index: false,
            });
            program.preassign_label_to_next_insn(temp_table_ctx.loop_end_label);

            program.emit_insn(Insn::Close {
                cursor_id: temp_table_ctx.cursor_id,
            });
            program.emit_insn(Insn::Goto {
                target_pc: ctx.loop_labels.stmt_epilogue,
            });
        } else {
            // For multiple rows which not require a temp table, loop back
            program.preassign_label_to_next_insn(ctx.loop_labels.row_done);
            program.emit_insn(Insn::Goto {
                target_pc: ctx.loop_labels.loop_start,
            });
            if let Some(sel_eof) = ctx.loop_labels.select_exhausted {
                program.preassign_label_to_next_insn(sel_eof);
                program.emit_insn(Insn::Goto {
                    target_pc: ctx.loop_labels.stmt_epilogue,
                });
            }
        }
    } else {
        program.preassign_label_to_next_insn(ctx.loop_labels.row_done);
        // single-row falls through to epilogue
        program.emit_insn(Insn::Goto {
            target_pc: ctx.loop_labels.stmt_epilogue,
        });
    }
    program.preassign_label_to_next_insn(ctx.loop_labels.stmt_epilogue);
    if let Some(meta) = ctx.autoincrement_meta {
        emit_write_sqlite_sequence(program, resolver, ctx.namespace.database_id, meta)?;
        program.emit_insn(Insn::Close {
            cursor_id: meta.seq_cursor_id,
        });
    }
    emit_cdc_autocommit_commit(
        program,
        resolver,
        ctx.cdc_table
            .as_ref()
            .map(|(cdc_cursor_id, _)| *cdc_cursor_id),
    )?;
    // Emit scan-back loop for buffered RETURNING results.
    // All DML is complete at this point; now yield the buffered rows to the caller.
    // FkCheck must come before the scan-back so that FK violations prevent
    // RETURNING rows from being emitted (matching SQLite behavior).
    if let Some(ref buf) = ctx.returning_buffer {
        program.emit_insn(Insn::FkCheck { deferred: false });
        emit_returning_scan_back(program, buf);
    }
    program.preassign_label_to_next_insn(ctx.halt_label);
    Ok(())
}

fn any_trigger_inserts_into(
    resolver: &Resolver,
    namespace: NamespaceRef,
    table_name: &str,
) -> bool {
    let inserts_into_table = |schema: &schema::Schema, namespace: NamespaceId| {
        schema
            .triggers(namespace)
            .flat_map(|trigger| trigger.commands.iter())
            .any(|command| {
                matches!(command, ast::TriggerCmd::Insert { tbl_name, .. }
                    if crate::schema::ident::same(resolver.schema().ident_rules(), tbl_name.as_str(), table_name))
            })
    };
    resolver.with_schema(namespace.database_id, |schema| {
        inserts_into_table(schema, namespace.id)
    }) || (namespace.database_id != crate::TEMP_DB_ID
        && resolver.has_temp_database()
        && resolver.with_schema(crate::TEMP_DB_ID, |schema| {
            inserts_into_table(schema, NamespaceId::ROOT)
        }))
}

fn emit_write_sqlite_sequence(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    database_id: usize,
    meta: AutoincMeta,
) -> Result<()> {
    if meta.trigger_inserts_into_table {
        reload_autoincrement_state(program, meta);
    }
    let write_label = program.allocate_label();
    let done_label = program.allocate_label();
    program.emit_insn(Insn::IsNull {
        reg: meta.r_seq_rowid,
        target_pc: write_label,
    });
    program.emit_insn(Insn::Le {
        lhs: meta.r_max_rowid,
        rhs: meta.r_seq,
        target_pc: done_label,
        flags: Default::default(),
        collation: CollationSeq::for_internal_values(),
    });
    program.preassign_label_to_next_insn(write_label);
    emit_update_sqlite_sequence(
        program,
        resolver,
        database_id,
        meta.seq_cursor_id,
        meta.r_seq_rowid,
        meta.table_name_reg,
        meta.r_max_rowid,
    )?;
    program.preassign_label_to_next_insn(done_label);
    Ok(())
}

/// Evaluates a partial index WHERE clause and emits code to skip if the predicate is false.
/// Returns the register of the predicate and the label (to be resolved after the guarded code) if
/// there was a WHERE clause, or None if there was no WHERE clause.
fn emit_partial_index_check(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    index: &Index,
    insertion: &Insertion,
    table: &Arc<BTreeTable>,
) -> Result<Option<(usize, BranchOffset)>> {
    let Some(expr) = index.bound_where_clause() else {
        return Ok(None);
    };
    let reg = program.alloc_register();
    crate::translate::expr::emit_dml_partial_index_where(
        program,
        resolver,
        expr,
        insertion.row_registers(),
        insertion.key_register(),
        table,
        reg,
    )?;
    let skip_label = program.allocate_label();
    program.emit_insn(Insn::IfNot {
        reg,
        target_pc: skip_label,
        jump_if_null: true,
    });
    Ok(Some((reg, skip_label)))
}

/// Makes the record of each index for the new row.
///
/// A statement that writes one row has no savepoint. An expression of an index can give an error,
/// so all records must be ready before the statement counts a foreign key violation or writes the
/// first entry. SQLite also makes them in sqlite3GenerateConstraintChecks().
///
/// `probed_keys` are the keys that the preflight built for its probes.
fn emit_index_records(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    insertion: &Insertion,
    ctx: &InsertEmitCtx,
    probed_keys: &[ProbedKey],
) -> Result<smallvec::SmallVec<[IndexRecord; 4]>> {
    let mut records = smallvec::SmallVec::new();
    for (index, idx_cursor_id) in &ctx.idx_cursors {
        // Re-evaluate partial predicate on the would-be inserted image
        let partial_index =
            emit_partial_index_check(program, resolver, index, insertion, ctx.table)?;

        let probed_key = probed_keys
            .iter()
            .find(|key| key.idx_cursor_id == *idx_cursor_id);
        let start_reg = match probed_key {
            Some(key) => key.start_reg,
            None => emit_index_key_for_insert(program, resolver, insertion, ctx.table, index)?,
        };
        let record_reg = program.alloc_register();
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(start_reg),
            count: to_u32(index.columns.len() + 1),
            dest_reg: to_u32(record_reg),
            index_name: Some(index.name.as_str().into()),
            affinity_str: None,
        });
        if let Some((_, not_in_index)) = partial_index {
            program.preassign_label_to_next_insn(not_in_index);
        }
        records.push(IndexRecord {
            partial_predicate_reg: partial_index.map(|(predicate_reg, _)| predicate_reg),
            start_reg,
            record_reg,
            is_probed: probed_key.is_some(),
        });
    }
    Ok(records)
}

/// The entry of an index for the new row.
struct IndexRecord {
    /// The predicate of a partial index. If it is not true, the row has no entry.
    partial_predicate_reg: Option<usize>,
    start_reg: usize,
    record_reg: usize,
    /// The preflight built the key for its probe of the index.
    is_probed: bool,
}

// COMMIT PHASE: no preflight jumps happened; emit the actual index writes now
// We insert `records` into all applicable indexes, we do not re-probe uniqueness here, as
// preflight already guaranteed non-conflict.
//
// `probes_hold` says that no code between the preflight and this point writes to an index.
// A REPLACE deletes the conflicting rows from the indexes, and an UPSERT can jump out of the
// preflight. Without them, each probe of a unique index leaves its cursor at the place of
// the new entry, and the insert does not seek again, as with OPFLAG_USESEEKRESULT of SQLite.
fn emit_commit_phase(
    program: &mut ProgramBuilder,
    ctx: &InsertEmitCtx,
    records: &[IndexRecord],
    probes_hold: bool,
) {
    for ((index, idx_cursor_id), record) in ctx.idx_cursors.iter().zip(records) {
        let not_in_index = record.partial_predicate_reg.map(|reg| {
            let label = program.allocate_label();
            program.emit_insn(Insn::IfNot {
                reg,
                target_pc: label,
                jump_if_null: true,
            });
            label
        });
        program.emit_insn(Insn::IdxInsert {
            cursor_id: *idx_cursor_id,
            record_reg: record.record_reg,
            unpacked_start: Some(record.start_reg),
            unpacked_count: Some((index.columns.len() + 1) as u32),
            flags: IdxInsertFlags::new()
                .nchange(true)
                .use_seek(probes_hold && record.is_probed),
        });
        if let Some(label) = not_in_index {
            program.preassign_label_to_next_insn(label);
        }
    }
}

/// `assigned_columns` are the columns that a BEFORE trigger of the statement assigns to.
#[turso_macros::trace_stack]
fn translate_rows(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    insertion: &Insertion,
    ctx: &InsertEmitCtx,
    values: &[Box<Expr>],
    assigned_columns: &ColumnMask,
) -> Result<()> {
    if let Some(source_start_reg) = ctx.source_start_reg {
        translate_rows_multiple(
            program,
            insertion,
            source_start_reg,
            resolver,
            &ctx.temp_table_ctx,
            assigned_columns,
        )?;
    } else {
        // Single row - populate registers directly
        translate_rows_single(program, values, insertion, resolver, assigned_columns)?;
    }
    Ok(())
}

fn emit_rowid_generation(
    program: &mut ProgramBuilder,
    ctx: &InsertEmitCtx,
    insertion: &Insertion,
    resolver: &Resolver,
    is_mvcc: bool,
) -> Result<()> {
    if ctx.table.has_autoincrement && is_mvcc {
        let seq_name = crate::schema::autoincrement_sequence_name(
            &resolver.mangle_name(ctx.namespace, &ctx.table.name.key()),
        );
        let seq = resolver
            .with_schema(ctx.namespace.database_id, |s| {
                s.get_sequence(NamespaceId::ROOT, &seq_name).cloned()
            })
            .ok_or_else(|| {
                crate::LimboError::InternalError(format!(
                    "missing implicit sequence for AUTOINCREMENT table \"{}\"",
                    ctx.table.name.key()
                ))
            })?;
        crate::translate::sequence::emit_disk_read_nextval(
            program,
            resolver,
            NamespaceRef::root_of(ctx.namespace.database_id),
            &seq_name,
            &seq,
            insertion.key_register(),
        )?;
    } else if let Some(meta) = ctx.autoincrement_meta {
        if meta.trigger_inserts_into_table {
            reload_autoincrement_state(program, meta);
            program.emit_insn(Insn::MemMax {
                dest_reg: meta.r_max_rowid,
                src_reg: meta.r_seq,
            });
        }
        let largest_rowid_reg = program.alloc_register();
        program.emit_insn(Insn::NewRowid {
            cursor: ctx.cursor_id,
            rowid_reg: insertion.key_register(),
            prev_largest_reg: largest_rowid_reg,
        });
        program.emit_insn(Insn::MemMax {
            dest_reg: meta.r_max_rowid,
            src_reg: largest_rowid_reg,
        });

        let no_overflow_label = program.allocate_label();
        let max_i64_reg = program.alloc_register();
        program.emit_insn(Insn::Integer {
            dest: max_i64_reg,
            value: i64::MAX,
        });
        program.mark_last_insn_constant();
        program.emit_insn(Insn::Ne {
            lhs: meta.r_max_rowid,
            rhs: max_i64_reg,
            target_pc: no_overflow_label,
            flags: Default::default(),
            collation: CollationSeq::for_internal_values(),
        });

        program.emit_insn(Insn::Halt {
            constraint_info: None,
            err_code: crate::error::SQLITE_FULL,
            description: CompactString::const_new("database or disk is full"),
            on_error: crate::vdbe::insn::HaltAction::ABORT,
            description_reg: None,
        });

        program.preassign_label_to_next_insn(no_overflow_label);

        program.emit_insn(Insn::AddImm {
            register: meta.r_max_rowid,
            value: 1,
        });
        program.emit_insn(Insn::Copy {
            src_reg: meta.r_max_rowid,
            dst_reg: insertion.key_register(),
            extra_amount: 0,
        });
    } else {
        program.emit_insn(Insn::NewRowid {
            cursor: ctx.cursor_id,
            rowid_reg: insertion.key_register(),
            prev_largest_reg: 0,
        });
    }
    Ok(())
}

#[expect(clippy::too_many_arguments)]
fn resolve_upserts(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    upsert_actions: &[(ResolvedUpsertTarget, BranchOffset, Box<Upsert>)],
    reachable_upserts: &[bool],
    do_updates: &mut [Option<BoundDoUpdate>],
    ctx: &InsertEmitCtx,
    insertion: &Insertion,
    table: &Table,
    connection: &Arc<crate::Connection>,
    table_references: &mut TableReferences,
    row_checks: &crate::translate::row_security::UpsertRowChecks,
) -> Result<()> {
    for (((_, label, upsert), reachable), do_update) in upsert_actions
        .iter()
        .zip(reachable_upserts)
        .zip(do_updates.iter_mut())
    {
        if !reachable {
            continue;
        }
        program.preassign_label_to_next_insn(*label);

        if let (UpsertDo::Set { sets, where_clause }, Some(do_update)) =
            (&upsert.do_clause, do_update)
        {
            let set_column_names: Vec<_> = sets
                .iter()
                .flat_map(|set| set.col_names.iter().cloned())
                .collect();

            emit_upsert(
                program,
                table,
                ctx,
                insertion,
                &set_column_names,
                where_clause.as_deref(),
                do_update,
                resolver,
                connection,
                table_references,
                row_checks,
            )?;
        } else {
            // UpsertDo::Nothing case
            program.emit_insn(Insn::Goto {
                target_pc: ctx.loop_labels.row_done,
            });
        }
    }
    Ok(())
}

fn get_valid_sqlite_sequence_table(
    resolver: &Resolver,
    database_id: usize,
) -> Result<Arc<BTreeTable>> {
    let Some(seq_table) = resolver.with_schema(database_id, |s| {
        s.get_btree_table(NamespaceId::ROOT, SQLITE_SEQUENCE_TABLE_NAME)
    }) else {
        crate::bail_corrupt_error!("missing sqlite_sequence table");
    };

    if !seq_table.has_rowid {
        crate::bail_corrupt_error!("malformed sqlite_sequence: table must have rowid");
    }

    if seq_table.columns().len() != 2 {
        crate::bail_corrupt_error!(
            "malformed sqlite_sequence: expected 2 columns, got {}",
            seq_table.columns().len()
        );
    }

    if !seq_table.columns()[0].name.eq_ignore_ascii_case("name")
        || !seq_table.columns()[1].name.eq_ignore_ascii_case("seq")
    {
        crate::bail_corrupt_error!("malformed sqlite_sequence: expected columns (name, seq)");
    }

    Ok(seq_table)
}

fn init_autoincrement(
    program: &mut ProgramBuilder,
    ctx: &mut InsertEmitCtx,
    resolver: &Resolver,
) -> Result<()> {
    open_autoincrement_state(program, ctx, resolver)?;
    let meta = ctx
        .autoincrement_meta
        .expect("AUTOINCREMENT metadata should be initialized");
    reload_autoincrement_state(program, meta);
    program.emit_insn(Insn::Copy {
        src_reg: meta.r_seq,
        dst_reg: meta.r_max_rowid,
        extra_amount: 0,
    });
    Ok(())
}

fn open_autoincrement_state(
    program: &mut ProgramBuilder,
    ctx: &mut InsertEmitCtx,
    resolver: &Resolver,
) -> Result<()> {
    let seq_table = get_valid_sqlite_sequence_table(resolver, ctx.namespace.database_id)?;
    let seq_cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(seq_table.clone()));
    program.emit_insn(Insn::OpenWrite {
        cursor_id: seq_cursor_id,
        root_page: seq_table.root_page.into(),
        db: ctx.namespace.database_id,
    });

    // A new row of sqlite_sequence gets the table name as the CREATE TABLE
    // statement wrote it, as in SQLite. The read of an existing row replaces
    // this name with the name that the row has.
    let table_name = resolver.mangle_name(ctx.namespace, ctx.table.name.as_str());
    let normalized_table_name = resolver.mangle_name(ctx.namespace, &ctx.table.name.key());
    let table_name_reg = program.emit_string8_new_reg(table_name.clone());
    // An older Turso version wrote the row with the normalized name.
    let normalized_table_name_reg = (normalized_table_name != table_name)
        .then(|| program.emit_string8_new_reg(normalized_table_name));
    let r_seq = program.alloc_register();
    let r_seq_rowid = program.alloc_register();

    ctx.autoincrement_meta = Some(AutoincMeta {
        seq_cursor_id,
        r_seq,
        r_seq_rowid,
        table_name_reg,
        normalized_table_name_reg,
        r_max_rowid: program.alloc_register(),
        trigger_inserts_into_table: any_trigger_inserts_into(
            resolver,
            ctx.namespace,
            ctx.table.name.as_str(),
        ),
    });

    program.emit_insn(Insn::Integer {
        dest: r_seq,
        value: 0,
    });
    program.emit_insn(Insn::Null {
        dest: r_seq_rowid,
        dest_end: None,
    });
    Ok(())
}

fn reload_autoincrement_state(program: &mut ProgramBuilder, meta: AutoincMeta) {
    let AutoincMeta {
        seq_cursor_id,
        r_seq,
        r_seq_rowid,
        table_name_reg,
        normalized_table_name_reg,
        ..
    } = meta;
    crate::translate::sequence::emit_sqlite_sequence_row_read(
        program,
        seq_cursor_id,
        table_name_reg,
        normalized_table_name_reg,
        r_seq,
        r_seq_rowid,
    );
}

fn emit_notnulls(
    program: &mut ProgramBuilder,
    ctx: &InsertEmitCtx,
    insertion: &Insertion,
    resolver: &Resolver,
    row_is_encoded: bool,
    include_column: impl Fn(&Column) -> bool,
) -> Result<()> {
    for column_mapping in insertion
        .col_mappings
        .iter()
        .filter(|m| m.column.notnull() && include_column(m.column))
    {
        let is_key = column_mapping.column.is_rowid_alias();
        if is_key && insertion.generate_rowid_on_null {
            continue;
        }

        // Compute effective conflict for this NOT NULL constraint:
        // Statement-level OR clause overrides; otherwise use column's clause.
        let effective = if ctx.statement_on_conflict.is_some() {
            ctx.on_conflict
        } else {
            column_mapping
                .column
                .notnull_conflict_clause
                .unwrap_or(ResolveType::Abort)
        };
        let on_replace = matches!(effective, ResolveType::Replace);
        let on_ignore = matches!(effective, ResolveType::Ignore);

        // If a NOT NULL constraint violation occurs, the REPLACE conflict resolution replaces the NULL value with the default value for that column,
        // or if the column has no default value, then the ABORT algorithm is used
        if on_replace {
            if let Some(default_expr) = column_mapping.column.bound_default() {
                let skip_label = program.allocate_label();

                program.emit_insn(Insn::NotNull {
                    reg: column_mapping.register,
                    target_pc: skip_label,
                });

                translate_expr_no_constant_opt(
                    program,
                    None,
                    default_expr,
                    column_mapping.register,
                    resolver,
                    NoConstantOptReason::RegisterReuse,
                )?;
                if row_is_encoded && ctx.table.is_strict {
                    // The input conversion and its type check already ran on
                    // the original (NULL) value, so the default must go
                    // through them here, as a value that the statement gives
                    // does.
                    emit_input_conversion(
                        program,
                        resolver,
                        ctx.table,
                        insertion.first_col_register(),
                        &ctx.table.column_layout()?,
                        StatementValues::Part,
                    )?;
                }

                // When the statement-level Affinity insn already ran on the
                // original (NULL) value, the substituted default needs the
                // column affinity applied here, or the table row and the index
                // keys keep the default's literal type (e.g. text '5' for an INT
                // column). When the row is converted later, that conversion gives
                // the default its affinity.
                let affinity = column_mapping.column.affinity();
                if row_is_encoded && !ctx.table.is_strict && affinity != Affinity::Blob {
                    program.emit_insn(Insn::Affinity {
                        start_reg: column_mapping.register,
                        count: NonZeroUsize::MIN,
                        affinities: std::iter::once(affinity.aff_mask()).collect(),
                    });
                }

                program.preassign_label_to_next_insn(skip_label);
            }
            // OR REPLACE but no DEFAULT, fall through to ABORT behavior
        }

        let check_reg = if is_key {
            insertion.key_register()
        } else {
            column_mapping.register
        };

        // For IGNORE, skip to the next row if NULL
        if on_ignore {
            program.emit_insn(Insn::IsNull {
                reg: check_reg,
                target_pc: ctx.loop_labels.row_done,
            });
        } else {
            let all_regs = ConstraintInfo::violation_regs(
                insertion
                    .row_registers()
                    .filter(|(column, _)| !column.is_virtual_generated())
                    .map(|(_, reg)| reg),
            );
            let mut constraint_info = ConstraintInfo {
                kind: crate::ConstraintKind::NotNull,
                constraint_name: None,
                index: None,
                table_name: ast::Name::exact_str(ctx.table.name.as_str()),
                column_names: smallvec::smallvec![ast::Name::exact_str(
                    &column_mapping.column.name
                )],
                row_values: !all_regs.is_empty(),
                violation_regs: all_regs,
                foreign_key: None,
            };
            // HaltIfNull runs for every row, so skip the output functions unless the value
            // is NULL. Output functions need the converted row.
            let value_not_null = program.allocate_label();
            if row_is_encoded && resolver.facts().writes.constraint_errors_show_values {
                program.emit_insn(Insn::NotNull {
                    reg: check_reg,
                    target_pc: value_not_null,
                });
                let row_names: Vec<&str> = insertion
                    .col_mappings
                    .iter()
                    .filter(|m| !m.column.is_virtual_generated())
                    .map(|m| m.column.name.as_str())
                    .collect();
                emit_typed_constraint_values_output(
                    program,
                    resolver,
                    ctx.table,
                    &mut constraint_info,
                    &row_names,
                )?;
            }
            program.emit_insn(Insn::HaltIfNull {
                constraint_info: Some(Box::new(constraint_info)),
                target_reg: check_reg,
                err_code: SQLITE_CONSTRAINT_NOTNULL,
                description: {
                    let mut description = CompactString::with_capacity(
                        ctx.table.name.as_str().len() + column_mapping.column.name.len() + 2,
                    );
                    description.push_str(ctx.table.name.as_str());
                    description.push('.');
                    description.push_str(&column_mapping.column.name);
                    description
                },
                on_error: crate::error::ErrorAction::from_resolve_type(effective),
            });
            program.preassign_label_to_next_insn(value_not_null);
        }
    }
    Ok(())
}

/// The columns of `table` that an INSERT gives a value to, as PostgreSQL
/// counts them for the INSERT privilege (`insertedCols`): the columns that
/// `targets` name, and `default_columns`, the columns that the statement
/// named with the value DEFAULT. `INSERT INTO t VALUES (1)` gives a value to
/// the first column only. The rowid of a table that has no column for it is
/// [ROWID_SENTINEL].
fn inserted_columns(
    dialect: &dyn crate::Dialect,
    table: &Table,
    targets: &[InsertTarget],
    default_columns: &[ast::Name],
) -> Vec<usize> {
    targets
        .iter()
        .map(|target| match target {
            InsertTarget::Column(index) => *index,
            InsertTarget::Rowid(_) => crate::schema::ROWID_SENTINEL,
        })
        .chain(
            default_columns
                .iter()
                .filter_map(|column| written_column(dialect, table, column)),
        )
        .collect()
}

/// Records the privileges an INSERT needs besides INSERT, as in PostgreSQL:
/// UPDATE on the columns that ON CONFLICT DO UPDATE sets, and SELECT on the
/// columns that the statement reads. `returning_reads` are the columns that
/// RETURNING reads. ON CONFLICT reads the columns that its conflict target
/// names. The columns that DO UPDATE reads are recorded when it is bound.
fn require_upsert_privileges(
    table_references: &TableReferences,
    upsert_actions: &[(ResolvedUpsertTarget, Box<Upsert>)],
    returning_reads: roles::ColumnsRead,
    resolver: &Resolver,
) -> Result<()> {
    let target = &table_references.joined_tables()[0];
    let mut read = returning_reads;
    let mut updated = Vec::new();
    let mut updates = false;
    for (_, upsert) in upsert_actions {
        if let Some(conflict_target) = &upsert.index {
            read.add(&conflict_target_columns(
                &*resolver.catalog.dialect,
                target,
                conflict_target,
            )?)?;
        }
        let ast::UpsertDo::Set { sets, .. } = &upsert.do_clause else {
            continue;
        };
        updates = true;
        updated.extend(
            sets.iter()
                .flat_map(|set| &set.col_names)
                .filter_map(|column| {
                    written_column(&*resolver.catalog.dialect, &target.table, column)
                }),
        );
    }
    if updates {
        roles::require_write_privileges(
            resolver,
            target.namespace,
            &target.table.legacy_name_ref(),
            target.table.columns(),
            ast::Privilege::Update,
            || updated,
            &roles::ColumnsRead::default(),
        );
    }
    require_target_reads(table_references, &read, resolver);
    Ok(())
}

/// The column of `table` that the name `name` in the column list of an
/// INSERT, or in the SET of DO UPDATE, gives a value to. A name of the rowid
/// of a table that has no column for it is [ROWID_SENTINEL]: the statement
/// gives the rowid a value, and no column covers it. Returns None for a name
/// that the table does not have. The statement fails for it when it is
/// bound.
fn written_column(dialect: &dyn crate::Dialect, table: &Table, name: &ast::Name) -> Option<usize> {
    table
        .get_column_by_name(name.as_str())
        .map(|(index, _)| index)
        .or_else(|| {
            crate::translate::update::rowid_name_column_index(dialect, table, name.as_str())
        })
}

/// The columns of `target`, the table of an INSERT, that the conflict target
/// `conflict_target` of ON CONFLICT names, in its expressions and in its
/// WHERE. As in PostgreSQL, the INSERT needs SELECT on them.
fn conflict_target_columns(
    dialect: &dyn crate::Dialect,
    target: &JoinedTable,
    conflict_target: &ast::UpsertIndex,
) -> Result<roles::ColumnsRead> {
    let mut read = roles::ColumnsRead::default();
    let exprs = conflict_target
        .targets
        .iter()
        .map(|column| column.expr.as_ref())
        .chain(conflict_target.where_clause.as_deref());
    for expr in exprs {
        walk_expr(expr, &mut |expr| {
            let name = match expr {
                Expr::Id(name) | Expr::Qualified(_, name) | Expr::DoublyQualified(_, _, name) => {
                    name
                }
                Expr::Column {
                    database: _database,
                    table,
                    column,
                    is_rowid_alias: _is_rowid_alias,
                } if *table == target.internal_id => {
                    read.add_column(*column)?;
                    return Ok(WalkControl::Continue);
                }
                Expr::RowId {
                    database: _database,
                    table,
                } if *table == target.internal_id => {
                    read.add_whole_table();
                    return Ok(WalkControl::Continue);
                }
                _ => return Ok(WalkControl::Continue),
            };
            // A name of the rowid is the column that holds the rowid, or the
            // rowid itself, which no column covers.
            match written_column(dialect, &target.table, name) {
                Some(crate::schema::ROWID_SENTINEL) => read.add_whole_table(),
                Some(column) => read.add_column(column)?,
                None => {}
            }
            Ok(WalkControl::Continue)
        })?;
    }
    Ok(read)
}

/// Records that the INSERT reads the values at `read` of its table, the
/// first of `table_references`, and so needs SELECT on them.
fn require_target_reads(
    table_references: &TableReferences,
    read: &roles::ColumnsRead,
    resolver: &Resolver,
) {
    let target = &table_references.joined_tables()[0];
    roles::require_select_on_target(
        resolver,
        target.namespace,
        &target.table.legacy_name_ref(),
        target.table.columns(),
        read,
    );
}

struct BoundInsertValues {
    #[allow(clippy::vec_box)]
    values: Vec<Box<Expr>>,
    /// The subqueries that `values` reads. They come from the bodies of SQL functions that
    /// binding put in place of a call: a row with a subquery in its text is a query instead.
    value_subqueries: Vec<NonFromClauseSubquery>,
    upsert_actions: Vec<(ResolvedUpsertTarget, Box<Upsert>)>,
    inserting_multiple_rows: bool,
}

/// Check if an expression contains a subquery (Subquery, InSelect, Exists, or a typed
/// dialect's ARRAY sublink).
/// This is used to detect when single-row VALUES should be routed through the
/// multi-row path which has proper subquery handling.
pub(super) fn expr_contains_subquery(expr: &Expr) -> bool {
    let mut found_subquery = false;
    let _ = walk_expr(expr, &mut |e| {
        let is_array_sublink = matches!(
            e,
            Expr::Unresolved(node) if matches!(**node, ast::Unresolved::ArraySubLink(_))
        );
        if is_array_sublink
            || matches!(
                e,
                Expr::Subquery(_) | Expr::InSelect { .. } | Expr::Exists(_)
            )
        {
            found_subquery = true;
            return Ok(WalkControl::SkipChildren);
        }
        Ok(WalkControl::Continue)
    });
    found_subquery
}

/// Tells for each position of a VALUES list whether every row has DEFAULT there. Empty when no
/// column of `table` needs to know: a generated column and a `GENERATED ALWAYS AS IDENTITY`
/// column take no other value.
fn positions_of_only_defaults(table: &Table, body: &InsertBody) -> Vec<bool> {
    let InsertBody::Select(select, _) = body else {
        return Vec::new();
    };
    let OneSelect::Values(rows) = &select.body.select else {
        return Vec::new();
    };
    let needs_defaults = table
        .columns()
        .iter()
        .any(|column| column.is_generated() || column.identity == Some(ast::IdentityKind::Always));
    if !needs_defaults || !select.body.compounds.is_empty() {
        return Vec::new();
    }
    let is_default = |row: &Vec<Box<Expr>>, position: usize| {
        row.get(position)
            .is_some_and(|value| matches!(**value, Expr::Default))
    };
    (0..rows.first().map_or(0, Vec::len))
        .map(|position| rows.iter().all(|row| is_default(row, position)))
        .collect()
}

/// Resolve `Expr::Default` in a VALUES row by replacing it with the column's
/// default expression from the schema.
fn resolve_defaults_in_row(
    row: &mut [Box<Expr>],
    table: &Table,
    columns: &[ast::Name],
    resolver: &Resolver,
) -> Result<()> {
    for (i, expr) in row.iter_mut().enumerate() {
        if !matches!(expr.as_ref(), Expr::Default) {
            continue;
        }
        // An omitted column gets the DEFAULT as the schema bound it. Like PostgreSQL,
        // the statement needs no USAGE on what the DEFAULT names.
        *expr = match insert_target_column(table, columns, i, &*resolver.catalog.dialect) {
            Some(col) if !col.is_generated() => column_default_expr(col, resolver)?,
            // The row computes a generated column, and nothing reads this NULL.
            _ => Box::new(ast::Expr::Literal(ast::Literal::Null)),
        };
    }
    Ok(())
}

/// The column that the value at `position` of an INSERT row is written to.
fn insert_target_column<'a>(
    table: &'a Table,
    columns: &[ast::Name],
    position: usize,
    dialect: &dyn crate::Dialect,
) -> Option<&'a Column> {
    if columns.is_empty() {
        return positional_columns(table, dialect)
            .nth(position)
            .map(|(_, column)| column);
    }
    columns
        .get(position)
        .and_then(|name| table.get_column_by_name(name.as_str()).map(|(_, col)| col))
}

/// The columns that the values of an INSERT without a column list go to, in order, each with
/// its position in the table.
fn positional_columns<'a>(
    table: &'a Table,
    dialect: &dyn crate::Dialect,
) -> impl Iterator<Item = (usize, &'a Column)> + Clone {
    let counts_generated = dialect.facts().writes.insert_counts_generated_columns;
    table
        .columns()
        .iter()
        .enumerate()
        .filter(move |(_, column)| !column.hidden() && (counts_generated || !column.is_generated()))
}

/// The value a column takes when a statement writes DEFAULT to it, for a
/// statement that has bound its expressions already. The expression is the
/// bound DEFAULT of the schema, so it is not bound again.
pub(super) fn column_default_expr(column: &Column, resolver: &Resolver) -> Result<Box<Expr>> {
    Ok(Box::new(bound_column_default(column, resolver)?.map_or(
        Expr::Literal(ast::Literal::Null),
        Cow::into_owned,
    )))
}

/// The bound DEFAULT that a statement stores in `column`: the one of the
/// column, else the one of its type or domain. None when it has neither.
pub(super) fn bound_column_default<'a>(
    column: &'a Column,
    resolver: &Resolver,
) -> Result<Option<Cow<'a, Expr>>> {
    if let Some(default) = column.bound_default() {
        return Ok(Some(Cow::Borrowed(default)));
    }
    Ok(resolver
        .typing
        .type_default(column, resolver)?
        .map(Cow::Owned))
}

#[expect(clippy::too_many_arguments)]
#[turso_macros::trace_stack]
fn bind_insert_values(
    binder: &mut super::bind::BindContext<'_>,
    connection: &Arc<crate::Connection>,
    resolver: &Resolver,
    scope: &BindScope,
    table: &Table,
    columns: &[ast::Name],
    body: &mut InsertBody,
    namespace: NamespaceRef,
    alias: Option<&ast::Name>,
) -> Result<BoundInsertValues> {
    let mut values: Vec<Box<Expr>> = vec![];
    let value_query = QueryBindContext::default();
    let mut upsert: Option<Box<Upsert>> = None;
    let mut upsert_actions = Vec::new();
    let mut inserting_multiple_rows = false;
    match body {
        InsertBody::DefaultValues => {
            // Generate default values for the table.
            values = positional_columns(table, &*resolver.catalog.dialect)
                .map(|(_, column)| column_default_expr(column, resolver))
                .collect::<Result<_>>()?;
        }
        InsertBody::Select(select, upsert_opt) => {
            if select.body.compounds.is_empty() {
                // DEFAULT is a value only in a VALUES list that is the source
                // itself. In a compound SELECT it stays, and binding refuses it.
                if let OneSelect::Values(values_expr) = &mut select.body.select {
                    for row in values_expr.iter_mut() {
                        resolve_defaults_in_row(row, table, columns, resolver)?;
                    }
                }
                match &mut select.body.select {
                    // TODO see how to avoid clone
                    OneSelect::Values(values_expr) if values_expr.len() <= 1 => {
                        if values_expr.is_empty() {
                            crate::bail_parse_error!("no values to insert");
                        }
                        // Check if any VALUES expression contains a subquery.
                        // If so, route through multi-row path which handles subqueries.
                        let has_subquery = values_expr
                            .iter()
                            .any(|row| row.iter().any(|expr| expr_contains_subquery(expr)));
                        if has_subquery {
                            inserting_multiple_rows = true;
                        } else {
                            // No tables are in scope, so a double-quoted name is a
                            // string when DQS is on and any other name is an error.
                            let mut no_tables = TableReferences::new(vec![], vec![]);
                            let value_scope = BindScope {
                                completion: crate::translate::expr::FinishMode::ByCaller,
                                clause: SubqueryOrigin::ExprWithoutFromClause,
                                query: Some(&value_query),
                                ..*scope
                            };
                            // FIXME(pg-insert-row): PostgreSQL types the whole row before it
                            // casts, so `VALUES ($1, $1)` into int and text columns fails with
                            // 42P08. Bind the whole row first, then cast.
                            for row in values_expr.iter_mut() {
                                for (position, expr) in row.iter_mut().enumerate() {
                                    bind_names_and_subqueries(
                                        expr,
                                        Some(&mut no_tables),
                                        &value_scope,
                                        resolver,
                                        binder,
                                        connection,
                                    )?;
                                    // Convert each value to its target column's type.
                                    resolver.typing.assign_insert_value(
                                        expr,
                                        || {
                                            insert_target_column(
                                                table,
                                                columns,
                                                position,
                                                &*resolver.catalog.dialect,
                                            )
                                        },
                                        Some(&no_tables),
                                    )?;
                                }
                            }
                            values = values_expr.pop().unwrap_or_else(Vec::new);
                        }
                    }
                    _ => inserting_multiple_rows = true,
                }
            } else {
                inserting_multiple_rows = true;
            }
            upsert = upsert_opt.take();
        }
    }
    while let Some(mut upsert_opt) = upsert.take() {
        let next = upsert_opt.next.take();
        upsert_actions.push((
            // resolve the constrained target for UPSERT in the chain
            resolve_upsert_target(
                binder,
                connection,
                resolver,
                scope,
                namespace,
                table,
                alias,
                &upsert_opt,
            )?,
            upsert_opt,
        ));
        upsert = next;
    }
    Ok(BoundInsertValues {
        values,
        value_subqueries: value_query.subqueries.into_inner(),
        upsert_actions,
        inserting_multiple_rows,
    })
}

enum InsertSource {
    SingleRow,
    Query(Box<BoundQuery>),
}

/// A single row without subqueries in its text was bound by bind_insert_values. The other
/// sources use a coroutine whose registers are assigned during compilation.
fn bind_insert_source(
    body: InsertBody,
    multiple: bool,
    binder: &mut super::bind::BindContext<'_>,
    resolver: &Resolver,
    connection: &Arc<Connection>,
    scope: &BindScope,
) -> Result<InsertSource> {
    match body {
        InsertBody::DefaultValues => Ok(InsertSource::SingleRow),
        InsertBody::Select(_, _) if !multiple => Ok(InsertSource::SingleRow),
        InsertBody::Select(select, _) => Ok(InsertSource::Query(Box::new(bind_query(
            select,
            resolver,
            binder,
            QueryDestination::Unset,
            connection,
            scope,
            true,
        )?))),
    }
}

/// Depending on the InsertBody, we begin to initialize the source of the insert values
/// into registers using the following methods:
///
/// Values with a single row, expressions are directly evaluated into registers, so nothing
/// is emitted here. We allocate the cursor ID.
///
/// Values with multiple rows, we use a coroutine to yield each row into registers directly.
///
/// Select, we use a coroutine to yield each row from the SELECT into registers,
/// materializing into a temporary table if the target table is also read by the SELECT.
///
/// If the coroutine puts its values into their places in a complete row of the table, this function
/// returns the first register of this row. The statement can omit the first columns of the table.
#[expect(clippy::too_many_arguments)]
#[allow(clippy::vec_box)]
#[turso_macros::trace_stack]
fn init_source_emission<'a>(
    program: &mut ProgramBuilder,
    table: &Table,
    connection: &Arc<Connection>,
    ctx: &mut InsertEmitCtx<'a>,
    resolver: &Resolver,
    source: InsertSource,
    columns: &InsertColumns,
    table_references: &TableReferences,
    namespace: NamespaceRef,
) -> Result<Option<usize>> {
    // Check if INSERT triggers exist - if so, we need to use ephemeral table for VALUES with more than one row
    let has_insert_triggers = has_triggers_including_temp(
        resolver,
        namespace,
        TriggerEvent::Insert,
        None,
        ctx.table.as_ref(),
        connection,
    );

    match source {
        InsertSource::SingleRow => {
            ctx.cursor_id = program.alloc_cursor_id_keyed(
                CursorKey::table(table_references.joined_tables()[0].internal_id),
                CursorType::BTreeTable(ctx.table.clone()),
            );
            emit_open_table_and_indexes(program, ctx);
            Ok(None)
        }
        InsertSource::Query(select) => {
            // Multiple rows - use coroutine for value population
            let yield_reg = program.alloc_register();
            let num_omitted_columns = columns.num_omitted_leading_columns(table.columns().len());
            let omitted_start_reg = program.alloc_registers(num_omitted_columns.unwrap_or(0));
            let (source_start_reg, num_result_cols) = emit_insert_select_coroutine(
                program,
                yield_reg,
                *select,
                ctx.halt_label,
                resolver,
                connection,
            )?;
            // The registers of a result row usually come directly after the last ones that the
            // program got, but they can also be registers that the program released.
            let table_row_start_reg = match num_omitted_columns {
                Some(0) => Some(source_start_reg),
                Some(num_omitted) if omitted_start_reg + num_omitted == source_start_reg => {
                    Some(omitted_start_reg)
                }
                _ => None,
            };
            ctx.cursor_id = program.alloc_cursor_id_keyed(
                CursorKey::table(table_references.joined_tables()[0].internal_id),
                CursorType::BTreeTable(ctx.table.clone()),
            );

            // From SQLite
            /* Set useTempTable to TRUE if the result of the SELECT statement
             ** should be written into a temporary table (template 4).  Set to
             ** FALSE if each output row of the SELECT can be written directly into
             ** the destination table (template 3).
             **
             ** A temp table must be used if the table being updated is also one
             ** of the tables being read by the SELECT statement.  Also use a
             ** temp table in the case of row triggers.
             */
            if program.is_table_open(table) || has_insert_triggers {
                let temp_table = insert_select_temp_table(table, &columns.targets)?;
                ctx.temp_table_ctx = Some(emit_insert_select_into_temp_table(
                    program,
                    temp_table,
                    yield_reg,
                    source_start_reg,
                    num_result_cols,
                ));

                emit_open_table_and_indexes(program, ctx);
            } else {
                emit_open_table_and_indexes(program, ctx);

                program.preassign_label_to_next_insn(ctx.loop_labels.loop_start);

                // on EOF, jump to select_exhausted to check FK constraints
                let select_exhausted = program.allocate_label();
                ctx.loop_labels.select_exhausted = Some(select_exhausted);
                program.emit_insn(Insn::Yield {
                    yield_reg,
                    end_offset: select_exhausted,
                    subtype_clear_start_reg: 0,
                    subtype_clear_count: 0,
                });
            }

            ctx.source_start_reg = Some(source_start_reg);
            // The INSERT reads the rows of a temporary table with Column instructions.
            Ok(table_row_start_reg.filter(|_| ctx.temp_table_ctx.is_none()))
        }
    }
}

fn emit_open_table_and_indexes(program: &mut ProgramBuilder, ctx: &InsertEmitCtx) {
    let table = (ctx.cursor_id, ctx.table.root_page);
    let indexes = ctx
        .idx_cursors
        .iter()
        .map(|(index, cursor_id)| (*cursor_id, index.root_page));
    for (cursor_id, root_page) in std::iter::once(table).chain(indexes) {
        program.emit_insn(Insn::OpenWrite {
            cursor_id,
            root_page: root_page.into(),
            db: ctx.namespace.database_id,
        });
    }
}

#[derive(Clone, Copy)]
struct AutoincMeta {
    seq_cursor_id: usize,
    r_seq: usize,
    r_seq_rowid: usize,
    /// The table name as CREATE TABLE wrote it, or the name that the row of
    /// sqlite_sequence has, when the statement has read the row.
    table_name_reg: usize,
    /// The normalized table name, when it differs from the name as written.
    normalized_table_name_reg: Option<usize>,
    /// The largest rowid that sqlite_sequence had when the statement read it, or that the
    /// statement inserted.
    r_max_rowid: usize,
    /// A trigger inserts into this table. Such an INSERT runs as its own
    /// program and moves sqlite_sequence on disk, so this statement has to
    /// read sqlite_sequence again before using it.
    trigger_inserts_into_table: bool,
}

pub(super) static ROWID_COLUMN: std::sync::LazyLock<Column> = std::sync::LazyLock::new(|| {
    Column::new(
        "rowid".to_string(),
        String::new(), // type string
        None,          // default
        None,          // generated
        schema::Type::Integer,
        None,
        ColDef {
            flags: ColDefFlags::PrimaryKey | ColDefFlags::RowIdAlias | ColDefFlags::NotNull,
            ..Default::default()
        },
    )
});

/// Represents how a table should be populated during an INSERT.
#[derive(Debug)]
pub(super) struct Insertion<'a> {
    /// The integer key ("rowid") provided to the VDBE.
    key: InsertionKey<'a>,
    /// Whether a missing or NULL key gets a generated rowid.
    generate_rowid_on_null: bool,
    /// The column values that will be fed to the MakeRecord instruction to insert the row.
    /// If the table has a rowid alias column, it will also be included in this record,
    /// but a NULL will be stored for it. The mappings of a table of up to four
    /// columns are inline, so that the insert into such a table does not
    /// allocate them.
    col_mappings: smallvec::SmallVec<[ColMapping<'a>; 4]>,
    /// The register that will contain the record built using the MakeRecord instruction.
    record_reg: usize,
    /// Base register of the contiguous column block. Non-virtual columns occupy
    /// `base_reg..base_reg + non_virtual_col_count`, virtual columns follow after.
    base_reg: usize,
    /// Number of non-virtual (storable) columns.
    num_non_virtual_cols: usize,
}

impl<'a> Insertion<'a> {
    /// Return the register that contains the rowid.
    pub(super) fn key_register(&self) -> usize {
        self.key.register()
    }

    /// The register that holds the value of `mapping`'s column. The column
    /// register of a rowid alias holds NULL, so the value of a rowid alias is
    /// in the key register.
    fn column_register(&self, mapping: &ColMapping) -> usize {
        if mapping.column.is_rowid_alias() {
            self.key_register()
        } else {
            mapping.register
        }
    }

    /// Each column of the row with the register that holds its value, as
    /// [Self::column_register] gives it.
    fn row_registers(&self) -> impl Iterator<Item = (&'a Column, usize)> + '_ {
        self.col_mappings
            .iter()
            .map(|mapping| (mapping.column, self.column_register(mapping)))
    }

    pub(super) fn first_col_register(&self) -> usize {
        self.base_reg
    }

    /// Return the register that contains the record built using the MakeRecord instruction.
    fn record_register(&self) -> usize {
        self.record_reg
    }

    fn has_generated_columns(&self) -> bool {
        self.col_mappings.iter().any(|m| m.column.is_generated())
    }

    /// Returns the column mapping for a given column name.
    fn get_col_mapping_by_name(
        &self,
        rules: &dyn crate::schema::ident::IdentRules,
        name: &str,
    ) -> Option<&ColMapping<'a>> {
        if let InsertionKey::RowidAlias(mapping) = &self.key {
            // If the key is a rowid alias, a NULL is emitted as the column value,
            // so we need to return the key mapping instead so that the non-NULL rowid is used
            // for the index insert.
            if crate::schema::ident::same(rules, &mapping.column.name, name) {
                return Some(mapping);
            }
        }
        self.col_mappings
            .iter()
            .find(|col| crate::schema::ident::same(rules, &col.column.name, name))
    }
}

#[derive(Debug)]
enum InsertionKey<'a> {
    /// Rowid is not provided by user and will be autogenerated.
    Autogenerated { register: usize },
    /// Rowid is provided via the 'rowid' keyword.
    LiteralRowid { value_index: usize, register: usize },
    /// Rowid is provided via a rowid alias column.
    RowidAlias(ColMapping<'a>),
}

impl InsertionKey<'_> {
    fn register(&self) -> usize {
        match self {
            InsertionKey::Autogenerated { register } => *register,
            InsertionKey::LiteralRowid { register, .. } => *register,
            InsertionKey::RowidAlias(x) => x.register,
        }
    }

    fn column_name(&self) -> &str {
        match self {
            InsertionKey::RowidAlias(x) => x.column.name.as_str(),
            InsertionKey::LiteralRowid { .. } => ROWID_STRS[0],
            InsertionKey::Autogenerated { .. } => ROWID_STRS[0],
        }
    }
}

/// Represents how a column in a table should be populated during an INSERT.
/// In a vector of [ColMapping], the index of a given [ColMapping] is
/// the position of the column in the table.
#[derive(Debug)]
pub struct ColMapping<'a> {
    /// Column definition
    column: &'a Column,
    /// Index of the value to use from a tuple in the insert statement.
    /// This is needed because the values in the insert statement are not necessarily
    /// in the same order as the columns in the table, nor do they necessarily contain
    /// all of the columns in the table.
    /// If None, a NULL will be emitted for the column, unless it has a default value.
    /// The dialect decides whether a NULL rowid alias gets a generated key.
    value_index: Option<usize>,
    type_default: Option<&'a Expr>,
    /// Register where the value will be stored for insertion into the table.
    pub register: usize,
}

/// The source lists targets in SQL order. The record needs them in table order.
struct InsertColumns {
    rowid: BoundRowid,
    targets: Vec<InsertTarget>,
    /// One entry for each column of the table. The entries of a table of up
    /// to four columns are inline, so that the bind of an insert into such a
    /// table does not allocate them.
    record: smallvec::SmallVec<[InsertColumn; 4]>,
}

#[derive(Default)]
struct InsertColumn {
    value_index: Option<usize>,
    // Column defaults are already bound in the schema. A domain default
    // needs the statement's resolver.
    type_default: Option<Box<Expr>>,
}

impl InsertColumns {
    fn bind(
        table: &Table,
        targets: Vec<InsertTarget>,
        mut rowid: BoundRowid,
        resolver: &Resolver,
    ) -> Result<Self> {
        // `rowid` was bound before the values were counted. With fewer values than
        // columns, the rowid alias can be a column that gets its default.
        if let BoundRowid::Alias { value_index, .. } = &mut rowid {
            *value_index = value_index.filter(|index| *index < targets.len());
        }
        let mut record: smallvec::SmallVec<[_; 4]> = table
            .columns()
            .iter()
            .map(|_| InsertColumn::default())
            .collect();
        for (value_index, target) in targets.iter().enumerate() {
            if let InsertTarget::Column(index) = target {
                let column = &table.columns()[*index];
                if !column.is_rowid_alias() && !column.is_generated() {
                    record[*index].value_index.get_or_insert(value_index);
                }
            }
        }
        for (input, column) in record.iter_mut().zip(table.columns()) {
            // A generated column and a hidden column take no default.
            let takes_default = !column.is_generated() && !column.hidden();
            if input.value_index.is_none() && takes_default && column.bound_default().is_none() {
                if let Some(default) = bound_column_default(column, resolver)? {
                    input.type_default = Some(Box::new(default.into_owned()));
                }
            }
        }
        Ok(Self {
            targets,
            record,
            rowid,
        })
    }

    /// The number of columns before the first column that the source gives, if the source gives
    /// each column from there to the last of the `num_cols` columns, in the order of the table.
    fn num_omitted_leading_columns(&self, num_cols: usize) -> Option<usize> {
        let first = num_cols.checked_sub(self.targets.len())?;
        self.targets
            .iter()
            .zip(first..)
            .all(|(target, column)| matches!(target, InsertTarget::Column(i) if *i == column))
            .then_some(first)
    }
}

/// A value can name an implicit rowid, which has no schema column.
enum InsertTarget {
    Column(usize),
    Rowid(ast::Name),
}

impl InsertTarget {
    fn column<'a>(&self, table: &'a Table) -> Option<&'a Column> {
        match self {
            Self::Column(index) => Some(&table.columns()[*index]),
            Self::Rowid(_) => None,
        }
    }
}

/// Returns the column that each value goes to. `is_default` tells for the position of a value
/// whether every row has DEFAULT there. A generated column takes no other value, and in SQLite
/// mode it takes no value at all.
fn bind_insert_columns(
    table: &Table,
    names: Vec<ast::Name>,
    num_values: usize,
    is_default: &dyn Fn(usize) -> bool,
    dialect: &dyn crate::Dialect,
) -> Result<Vec<InsertTarget>> {
    let positional = positional_columns(table, dialect);
    let expected = if names.is_empty() {
        positional.clone().count()
    } else {
        names.len()
    };
    if expected != num_values {
        let refusal = Refusal::InsertValueCount {
            table,
            columns: expected,
            values: num_values,
        };
        if names.is_empty() && num_values < expected {
            dialect.checks().check_insert_fewer_values(refusal)?;
        } else {
            return Err(dialect.refusal_error(refusal));
        }
    }
    let check_generated = |position: usize, column: &Column, name: &str| {
        let takes_value =
            dialect.facts().writes.insert_counts_generated_columns && is_default(position);
        if column.is_generated() && !takes_value {
            return Err(dialect.refusal_error(Refusal::InsertIntoGeneratedColumn { column: name }));
        }
        Ok(())
    };
    if names.is_empty() {
        // With fewer values than columns, the other columns get their defaults.
        return positional
            .take(num_values)
            .enumerate()
            .map(|(position, (index, column))| {
                check_generated(position, column, &column.name)?;
                Ok(InsertTarget::Column(index))
            })
            .collect();
    }
    names
        .into_iter()
        .enumerate()
        .map(|(position, name)| {
            let key = table.ident_rules().key(name.as_str());
            if let Some((index, column)) = table.get_column_by_name(&key) {
                check_generated(position, column, &key)?;
                Ok(InsertTarget::Column(index))
            } else if names_row_id(dialect, &key) {
                Ok(InsertTarget::Rowid(name))
            } else {
                Err(dialect.refusal_error(Refusal::MissingInsertColumn {
                    table,
                    column: &key,
                }))
            }
        })
        .collect()
}

/// Assign registers to the columns of a bound INSERT.
/// Returns an [Insertion] struct that contains the key and record for the insertion.
/// `table_row_start_reg` is the first register of the row, if a coroutine fills the row in place.
fn build_insertion<'a>(
    program: &mut ProgramBuilder,
    table: &'a Table,
    columns: &'a InsertColumns,
    table_row_start_reg: Option<usize>,
) -> Result<Insertion<'a>> {
    let table_columns = table.columns();
    let num_cols = table_columns.len();
    let register = program.alloc_register();
    let insertion_key = match &columns.rowid {
        BoundRowid::Generated => InsertionKey::Autogenerated { register },
        BoundRowid::Explicit(value_index) => InsertionKey::LiteralRowid {
            value_index: *value_index,
            register,
        },
        BoundRowid::Alias {
            column_index,
            value_index,
            ..
        } => InsertionKey::RowidAlias(ColMapping {
            type_default: columns.record[*column_index].type_default.as_deref(),
            column: &table_columns[*column_index],
            value_index: *value_index,
            register,
        }),
    };
    let layout = table
        .btree()
        .map(|bt| bt.column_layout())
        .transpose()?
        .unwrap_or(ColumnLayout::Identity {
            column_count: num_cols,
        });

    // The coroutine writes all of its registers again for the next row. Thus the row can stay in
    // them, as in SQLite, and the INSERT can change them. The record of a WITHOUT ROWID table or
    // of a table with virtual columns can have another order than the columns of the table.
    let base_reg = match (table_row_start_reg, &layout) {
        (Some(start_reg), ColumnLayout::Identity { .. }) => start_reg,
        _ => program.alloc_registers(num_cols),
    };
    let column_mappings = table_columns
        .iter()
        .enumerate()
        .map(|(i, c)| ColMapping {
            column: c,
            value_index: columns.record[i].value_index,
            type_default: columns.record[i].type_default.as_deref(),
            register: layout.to_register(base_reg, i),
        })
        .collect::<smallvec::SmallVec<[_; 4]>>();

    Ok(Insertion {
        key: insertion_key,
        generate_rowid_on_null: columns.rowid.generate_on_null(),
        col_mappings: column_mappings,
        record_reg: program.alloc_register(),
        base_reg,
        num_non_virtual_cols: layout.num_non_virtual_cols(),
    })
}

/// The source of the key before the compiler assigns a register.
enum BoundRowid {
    Generated,
    Explicit(usize),
    Alias {
        column_index: usize,
        value_index: Option<usize>,
        generate_if_null: bool,
    },
}

impl BoundRowid {
    fn bind(table: &Table, columns: &[ast::Name], resolver: &Resolver) -> Self {
        let value_index = rowid_value_index(table, columns, &*resolver.catalog.dialect);
        let Some((column_index, _)) = table
            .columns()
            .iter()
            .enumerate()
            .find(|(_, c)| c.is_rowid_alias())
        else {
            return value_index.map_or(Self::Generated, Self::Explicit);
        };
        let generate_if_null = table.virtual_table().is_some()
            || resolver.facts().writes.generates_integer_primary_keys;
        if value_index.is_none() && generate_if_null {
            return Self::Generated;
        }
        Self::Alias {
            column_index,
            value_index,
            generate_if_null,
        }
    }

    fn generate_on_null(&self) -> bool {
        match self {
            Self::Generated | Self::Explicit(_) => true,
            Self::Alias {
                generate_if_null, ..
            } => *generate_if_null,
        }
    }

    /// An omitted alias whose value comes from a default can also conflict.
    fn is_supplied(&self) -> bool {
        !matches!(self, Self::Generated)
    }
}

/// The index of the value that gives the rowid, if a value gives it. The last
/// value that names the rowid wins, as in SQLite's sqlite3Insert (ipkColumn).
fn rowid_value_index(
    table: &Table,
    columns: &[ast::Name],
    dialect: &dyn crate::Dialect,
) -> Option<usize> {
    if columns.is_empty() {
        positional_columns(table, dialect).position(|(_, column)| column.is_rowid_alias())
    } else {
        columns
            .iter()
            .rposition(|name| match table.get_column_by_name(name.as_str()) {
                Some((_, column)) => column.is_rowid_alias(),
                None => names_row_id(dialect, name.as_str()),
            })
    }
}

/// Populates the column registers with values for multiple rows.
/// This is used for INSERT INTO <table> VALUES (...), (...), ... or INSERT INTO <table> SELECT ...
/// which use either a coroutine or an ephemeral table as the value source.
fn translate_rows_multiple<'short, 'long: 'short>(
    program: &mut ProgramBuilder,
    insertion: &'short Insertion<'long>,
    source_start_reg: usize,
    resolver: &Resolver,
    temp_table_ctx: &Option<TempTableCtx>,
    assigned_columns: &ColumnMask,
) -> Result<()> {
    if let Some(ref temp_table_ctx) = temp_table_ctx {
        // Rewind loop to read from ephemeral table
        program.emit_insn(Insn::Rewind {
            cursor_id: temp_table_ctx.cursor_id,
            pc_if_empty: temp_table_ctx.loop_end_label,
        });
        program.preassign_label_to_next_insn(temp_table_ctx.loop_start_label);
    }
    let translate_value_fn =
        |prg: &mut ProgramBuilder, value_index: usize, column_register: usize| {
            if let Some(temp_table_ctx) = temp_table_ctx {
                turso_macros::funnel_bypass!(
                    id = "table-column-read",
                    reason = "reads the ephemeral table of the VALUES rows, not a table column",
                    prg.emit_insn(Insn::Column {
                        cursor_id: temp_table_ctx.cursor_id,
                        column: value_index,
                        dest: column_register,
                        default: None,
                    })
                );
            } else if source_start_reg + value_index != column_register {
                prg.emit_insn(Insn::Copy {
                    src_reg: source_start_reg + value_index,
                    dst_reg: column_register,
                    extra_amount: 0,
                });
            }
            Ok(())
        };
    translate_rows_base(
        program,
        insertion,
        translate_value_fn,
        resolver,
        assigned_columns,
    )
}
/// Populates the column registers with values for a single row
fn translate_rows_single(
    program: &mut ProgramBuilder,
    value: &[Box<Expr>],
    insertion: &Insertion,
    resolver: &Resolver,
    assigned_columns: &ColumnMask,
) -> Result<()> {
    let translate_value_fn =
        |prg: &mut ProgramBuilder, value_index: usize, column_register: usize| -> Result<()> {
            translate_expr_no_constant_opt(
                prg,
                None,
                value.get(value_index).unwrap_or_else(|| {
                    panic!("value index out of bounds: {value_index} for value: {value:?}")
                }),
                column_register,
                resolver,
                NoConstantOptReason::RegisterReuse,
            )?;
            Ok(())
        };
    translate_rows_base(
        program,
        insertion,
        translate_value_fn,
        resolver,
        assigned_columns,
    )
}

/// Translate the key and the columns of the insertion.
/// This function is called by both [translate_rows_single] and [translate_rows_multiple],
/// each providing a different [translate_value_fn] implementation, because for multiple rows
/// we need to emit the values in a loop, from either an ephemeral table or a coroutine,
/// whereas for the single row the translation happens in a single pass without looping.
fn translate_rows_base<'short, 'long: 'short>(
    program: &mut ProgramBuilder,
    insertion: &'short Insertion<'long>,
    mut translate_value_fn: impl FnMut(&mut ProgramBuilder, usize, usize) -> Result<()>,
    resolver: &Resolver,
    assigned_columns: &ColumnMask,
) -> Result<()> {
    translate_key(program, insertion, &mut translate_value_fn, resolver)?;
    // col_mappings has one entry for each column of the table, in the order of the table.
    for (index, col) in insertion.col_mappings.iter().enumerate() {
        if col.column.is_rowid_alias() {
            // Although a non-NULL integer key is used for the insertion key,
            // the rowid alias column is emitted as NULL.
            program.emit_insn(Insn::SoftNull { reg: col.register });
            continue;
        }
        let default_load = if assigned_columns.get(index) {
            DefaultLoad::ForEachRow
        } else {
            DefaultLoad::IntoColumnRegister
        };
        translate_column(
            program,
            col.column,
            col.register,
            col.value_index,
            col.type_default,
            &mut translate_value_fn,
            resolver,
            default_load,
        )?;
    }

    Ok(())
}

/// Translate the [InsertionKey].
fn translate_key(
    program: &mut ProgramBuilder,
    insertion: &Insertion,
    mut translate_value_fn: impl FnMut(&mut ProgramBuilder, usize, usize) -> Result<()>,
    resolver: &Resolver,
) -> Result<()> {
    match &insertion.key {
        InsertionKey::RowidAlias(rowid_alias_column) => translate_column(
            program,
            rowid_alias_column.column,
            rowid_alias_column.register,
            rowid_alias_column.value_index,
            rowid_alias_column.type_default,
            &mut translate_value_fn,
            resolver,
            DefaultLoad::IntoColumnRegister,
        ),
        InsertionKey::LiteralRowid {
            value_index,
            register,
        } => translate_column(
            program,
            &ROWID_COLUMN,
            *register,
            Some(*value_index),
            None,
            &mut translate_value_fn,
            resolver,
            DefaultLoad::IntoColumnRegister,
        ),
        InsertionKey::Autogenerated { .. } => Ok(()), // will be populated later
    }
}

/// How [translate_column_default] loads a constant DEFAULT into the register of its column.
#[derive(Clone, Copy)]
enum DefaultLoad {
    /// Into the column register, one time before the loop of the statement.
    IntoColumnRegister,
    /// Into the column register for each row. A BEFORE trigger that assigns to the column
    /// writes the column register, so the constant is not loaded into it only once (see
    /// [NoConstantOptReason::TriggerAssignment]).
    ForEachRow,
}

/// `default_load` says how a constant DEFAULT of the column gets into `column_register`.
#[expect(clippy::too_many_arguments)]
fn translate_column(
    program: &mut ProgramBuilder,
    column: &Column,
    column_register: usize,
    value_index: Option<usize>,
    type_default: Option<&Expr>,
    translate_value_fn: &mut impl FnMut(&mut ProgramBuilder, usize, usize) -> Result<()>,
    resolver: &Resolver,
    default_load: DefaultLoad,
) -> Result<()> {
    if let Some(value_index) = value_index {
        translate_value_fn(program, value_index, column_register)?;
    } else if column.is_generated() {
    } else if column.hidden() {
        program.emit_insn(Insn::Null {
            dest: column_register,
            dest_end: None,
        });
    } else {
        translate_column_default(
            program,
            column,
            column_register,
            type_default,
            resolver,
            default_load,
        )?;
    }
    Ok(())
}

/// `default_load` says how a constant DEFAULT gets into `column_register`.
fn translate_column_default(
    program: &mut ProgramBuilder,
    column: &Column,
    column_register: usize,
    type_default: Option<&Expr>,
    resolver: &Resolver,
    default_load: DefaultLoad,
) -> Result<()> {
    let default_expr = column.bound_default().or(type_default);
    let Some(default_expr) = default_expr else {
        program.emit_insn(Insn::Null {
            dest: column_register,
            dest_end: None,
        });
        return Ok(());
    };
    match default_load {
        DefaultLoad::IntoColumnRegister => {
            translate_expr(program, None, default_expr, column_register, resolver)?;
        }
        DefaultLoad::ForEachRow => {
            translate_expr_no_constant_opt(
                program,
                None,
                default_expr,
                column_register,
                resolver,
                NoConstantOptReason::TriggerAssignment,
            )?;
        }
    }
    Ok(())
}

/// Emit bytecode to check PRIMARY KEY uniqueness constraint.
/// Handles ON REPLACE (delete conflicting row) and UPSERT routing.
fn emit_pk_uniqueness_check(
    program: &mut ProgramBuilder,
    ctx: &mut InsertEmitCtx,
    resolver: &mut Resolver,
    insertion: &Insertion,
    position: Option<usize>,
    upsert_catch_all: Option<usize>,
    preflight: &mut PreflightCtx,
) -> Result<()> {
    if !ctx.table.has_rowid {
        let pk_regs = program.alloc_registers(ctx.table.primary_key_columns.len());
        let pk_affinities = ctx
            .table
            .primary_key_columns
            .iter()
            .map(|(name, _)| {
                let col = insertion
                    .get_col_mapping_by_name(ctx.table.name.rules(), name)
                    .unwrap_or_else(|| panic!("primary key column missing from insertion: {name}"));
                col.column.affinity().aff_mask()
            })
            .collect::<CompactString>();
        for (i, (name, _)) in ctx.table.primary_key_columns.iter().enumerate() {
            let src_reg = insertion
                .get_col_mapping_by_name(ctx.table.name.rules(), name)
                .unwrap_or_else(|| panic!("primary key column missing from insertion: {name}"))
                .register;
            program.emit_insn(Insn::Copy {
                src_reg,
                dst_reg: pk_regs + i,
                extra_amount: 0,
            });
        }
        program.emit_insn(Insn::Affinity {
            start_reg: pk_regs,
            count: NonZeroUsize::new(ctx.table.primary_key_columns.len())
                .expect("WITHOUT ROWID tables must have a primary key"),
            affinities: pk_affinities,
        });
        let no_conflict = program.allocate_label();
        program.emit_insn(Insn::NoConflict {
            cursor_id: ctx.cursor_id,
            target_pc: no_conflict,
            record_reg: pk_regs,
            num_regs: ctx.table.primary_key_columns.len(),
        });
        if let Some(position) = position.or(upsert_catch_all) {
            program.emit_insn(Insn::Goto {
                target_pc: preflight.upsert_actions[position].1,
            });
        } else if matches!(preflight.effective_on_conflict, ResolveType::Ignore) {
            program.emit_insn(Insn::Goto {
                target_pc: ctx.loop_labels.row_done,
            });
        } else {
            let raw_desc = qualified_column_names(
                ctx.table.name.as_str(),
                ctx.table
                    .primary_key_columns
                    .iter()
                    .map(|(name, _)| name.as_str()),
            );
            let mut constraint_info = ConstraintInfo::primary_key(
                ctx.namespace.id,
                ctx.table.name.as_str(),
                ctx.table.primary_key_constraint_name.clone(),
                ctx.table
                    .primary_key_columns
                    .iter()
                    .map(|(n, _)| n.as_str()),
                pk_regs..pk_regs + ctx.table.primary_key_columns.len(),
            );
            emit_typed_constraint_values_output(
                program,
                resolver,
                ctx.table,
                &mut constraint_info,
                &[],
            )?;
            program.emit_insn(Insn::Halt {
                constraint_info: Some(Box::new(constraint_info)),
                err_code: SQLITE_CONSTRAINT_PRIMARYKEY,
                description: raw_desc,
                on_error: crate::vdbe::insn::HaltAction::Error(
                    crate::error::ErrorAction::from_resolve_type(preflight.effective_on_conflict),
                ),
                description_reg: None,
            });
        }
        program.preassign_label_to_next_insn(no_conflict);
        return Ok(());
    }

    let make_record_label = program.allocate_label();
    program.emit_insn(Insn::NotExists {
        cursor: ctx.cursor_id,
        rowid_reg: insertion.key_register(),
        target_pc: make_record_label,
    });
    let rowid_column_name = insertion.key.column_name();

    // Conflict on rowid: attempt to route through UPSERT if it targets the PK, otherwise raise constraint.
    // emit Halt for every case *except* when upsert handles the conflict
    'emit_halt: {
        if let Some(position) = position.or(upsert_catch_all) {
            // PK conflict: the conflicting rowid is exactly the attempted key.
            // Upsert clause takes precedence over column-level ON CONFLICT.
            program.emit_insn(Insn::Copy {
                src_reg: insertion.key_register(),
                dst_reg: ctx.conflict_rowid_reg,
                extra_amount: 0,
            });
            program.emit_insn(Insn::Goto {
                target_pc: preflight.upsert_actions[position].1,
            });
            break 'emit_halt;
        }
        if preflight.on_replace {
            // copy the conflicting rowid into the key register and delete the existing row inline
            program.emit_insn(Insn::Copy {
                src_reg: insertion.key_register(),
                dst_reg: ctx.conflict_rowid_reg,
                extra_amount: 0,
            });
            emit_replace_delete_conflicting_row(program, resolver, ctx, preflight)?;
            program.emit_insn(Insn::Goto {
                target_pc: make_record_label,
            });
            break 'emit_halt;
        }
        if matches!(preflight.effective_on_conflict, ResolveType::Ignore) {
            // IGNORE: skip this row entirely on PK conflict
            program.emit_insn(Insn::Goto {
                target_pc: ctx.loop_labels.row_done,
            });
            break 'emit_halt;
        }
        let raw_desc =
            compact_str::format_compact!("{}.{}", ctx.table.name.as_str(), rowid_column_name);
        program.emit_insn(Insn::Halt {
            constraint_info: Some(Box::new(ConstraintInfo::primary_key(
                ctx.namespace.id,
                ctx.table.name.as_str(),
                ctx.table.primary_key_constraint_name.clone(),
                [rowid_column_name],
                [insertion.key_register()],
            ))),
            err_code: SQLITE_CONSTRAINT_PRIMARYKEY,
            description: raw_desc,
            on_error: crate::vdbe::insn::HaltAction::Error(
                crate::error::ErrorAction::from_resolve_type(preflight.effective_on_conflict),
            ),
            description_reg: None,
        });
    }
    program.preassign_label_to_next_insn(make_record_label);
    Ok(())
}

/// Emit bytecode to check index uniqueness constraint.
/// Handles partial index predicates, ON REPLACE and UPSERT routing.
#[expect(clippy::too_many_arguments)]
fn emit_index_uniqueness_check(
    program: &mut ProgramBuilder,
    ctx: &mut InsertEmitCtx,
    resolver: &mut Resolver,
    insertion: &Insertion,
    index: &Arc<Index>,
    position: Option<usize>,
    upsert_catch_all: Option<usize>,
    preflight: &mut PreflightCtx,
) -> Result<Option<ProbedKey>> {
    if !index.unique {
        return Ok(None);
    }
    // find which cursor we opened earlier for this index
    let idx_cursor_id = ctx
        .idx_cursors
        .iter()
        .find(|(idx, _)| idx.name.as_str() == index.name.as_str())
        .map(|(_, c_id)| *c_id)
        .expect("no cursor found for index");

    // For partial indexes, evaluate the WHERE clause and skip if false
    let maybe_skip_probe_label =
        emit_partial_index_check(program, resolver, index, insertion, ctx.table)?;

    let start_reg = emit_index_key_for_insert(program, resolver, insertion, ctx.table, index)?;
    emit_unique_index_check(
        program,
        ctx,
        resolver,
        index,
        idx_cursor_id,
        start_reg,
        index.columns.len(),
        position,
        upsert_catch_all,
        preflight,
    )?;

    // Close the partial-index skip (preflight)
    if let Some((_, lbl)) = maybe_skip_probe_label {
        program.preassign_label_to_next_insn(lbl);
        return Ok(None);
    }
    Ok(Some(ProbedKey {
        idx_cursor_id,
        start_reg,
    }))
}

/// Builds the entry `[key columns..., rowid]` of `index` for the new row. Returns its first
/// register.
fn emit_index_key_for_insert(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    insertion: &Insertion,
    table: &Arc<BTreeTable>,
    index: &Index,
) -> Result<usize> {
    let num_cols = index.columns.len();
    let start_reg = program.alloc_registers(num_cols + 1);
    for i in 0..num_cols {
        emit_index_column_value_for_insert(
            program,
            resolver,
            insertion,
            table,
            index,
            i,
            start_reg + i,
        )?;
    }
    program.emit_insn(Insn::Copy {
        src_reg: insertion.key_register(),
        dst_reg: start_reg + num_cols,
        extra_amount: 0,
    });
    Ok(start_reg)
}

/// Emit bytecode for unique index conflict detection and handling.
#[expect(clippy::too_many_arguments)]
fn emit_unique_index_check(
    program: &mut ProgramBuilder,
    ctx: &mut InsertEmitCtx,
    resolver: &mut Resolver,
    index: &Arc<Index>,
    idx_cursor_id: usize,
    idx_start_reg: usize,
    num_cols: usize,
    position: Option<usize>,
    upsert_catch_all: Option<usize>,
    preflight: &mut PreflightCtx,
) -> Result<()> {
    let ok = program.allocate_label();
    program.emit_insn(Insn::NoConflict {
        cursor_id: idx_cursor_id,
        target_pc: ok,
        record_reg: idx_start_reg,
        num_regs: num_cols,
    });
    if let Some(position) = position.or(upsert_catch_all) {
        match &preflight.upsert_actions[position].2.do_clause {
            UpsertDo::Nothing => {
                // Bail out without writing anything
                program.emit_insn(Insn::Goto {
                    target_pc: ctx.loop_labels.row_done,
                });
            }
            UpsertDo::Set { .. } => {
                // Route to DO UPDATE: capture conflicting rowid then jump
                program.emit_insn(Insn::IdxRowId {
                    cursor_id: idx_cursor_id,
                    dest: ctx.conflict_rowid_reg,
                });
                program.emit_insn(Insn::SeekRowid {
                    cursor_id: ctx.cursor_id,
                    src_reg: ctx.conflict_rowid_reg,
                    target_pc: ctx.loop_labels.row_done,
                });
                program.emit_insn(Insn::Goto {
                    target_pc: preflight.upsert_actions[position].1,
                });
            }
        }
    } else if preflight.on_replace {
        // REPLACE: delete conflicting row immediately, then insert eagerly.
        program.emit_insn(Insn::IdxRowId {
            cursor_id: idx_cursor_id,
            dest: ctx.conflict_rowid_reg,
        });
        program.emit_insn(Insn::SeekRowid {
            cursor_id: ctx.cursor_id,
            src_reg: ctx.conflict_rowid_reg,
            target_pc: ctx.halt_label,
        });
        emit_replace_delete_conflicting_row(program, resolver, ctx, preflight)?;
        program.emit_insn(Insn::Goto { target_pc: ok });
    } else if matches!(preflight.effective_on_conflict, ResolveType::Ignore) {
        // IGNORE: skip this row entirely on unique conflict.
        program.emit_insn(Insn::Goto {
            target_pc: ctx.loop_labels.row_done,
        });
    } else {
        // ABORT/FAIL/ROLLBACK: halt on conflict.
        let raw_desc = format_unique_violation_desc(ctx.table, index);
        let mut constraint_info = ConstraintInfo::unique_index(
            ctx.namespace.id,
            ctx.table,
            index,
            idx_start_reg..idx_start_reg + num_cols,
        );
        emit_typed_constraint_values_output(
            program,
            resolver,
            ctx.table,
            &mut constraint_info,
            &[],
        )?;
        let err_code = constraint_info.kind.sqlite_extended_result_code();
        program.emit_insn(Insn::Halt {
            constraint_info: Some(Box::new(constraint_info)),
            err_code,
            description: raw_desc,
            on_error: crate::vdbe::insn::HaltAction::Error(
                crate::error::ErrorAction::from_resolve_type(preflight.effective_on_conflict),
            ),
            description_reg: None,
        });
    }
    program.preassign_label_to_next_insn(ok);
    Ok(())
}

// Preflight phase: evaluate each applicable UNIQUE constraint and probe with NoConflict.
// If any probe hits:
// DO NOTHING -> jump to row_done_label.
//
// DO UPDATE (matching target) -> fetch conflicting rowid and jump to `upsert_entry`.
//
// otherwise, raise SQLITE_CONSTRAINT_UNIQUE
//
// `convert_row`, when given, converts the row at RowConversionPoint::UniqueChecks: before the
// first index check, before a rowid check that REPLACEs or whose conflict runs a DO UPDATE, or
// after the checks when the table has no index.
fn emit_preflight_constraint_checks(
    program: &mut ProgramBuilder,
    ctx: &mut InsertEmitCtx,
    resolver: &mut Resolver,
    insertion: &Insertion,
    constraints: &ConstraintsToCheck,
    preflight: &mut PreflightCtx,
    mut convert_row: Option<impl FnMut(&mut ProgramBuilder, &Resolver) -> Result<()>>,
) -> Result<smallvec::SmallVec<[ProbedKey; 1]>> {
    let mut probed_keys = smallvec::SmallVec::new();
    let mut seen_replace = false;
    for (constraint, position) in &constraints.constraints_to_check {
        // Compute per-constraint effective conflict resolution:
        // Statement-level OR clause overrides; otherwise use constraint's clause.
        let effective = if ctx.statement_on_conflict.is_some() {
            ctx.on_conflict
        } else {
            match constraint {
                ResolvedUpsertTarget::PrimaryKey => {
                    // Use rowid_alias_conflict_clause from BTreeTable, which is preserved
                    // even for rowid-alias PKs (whose UniqueSet is removed).
                    ctx.table
                        .rowid_alias_conflict_clause
                        .unwrap_or(ResolveType::Abort)
                }
                ResolvedUpsertTarget::Index(index) => {
                    index.on_conflict.unwrap_or(ResolveType::Abort)
                }
                ResolvedUpsertTarget::CatchAll => unreachable!(),
            }
        };
        // An UPSERT clause that handles the constraint takes precedence over REPLACE.
        let on_replace = effective == ResolveType::Replace
            && position.or(constraints.upsert_catch_all_position).is_none();
        // REPLACE constraints must sort after all non-REPLACE ones
        // (schema.rs:add_index, IPK deferral and UPSERT targets sorting first ensure this).
        if on_replace {
            seen_replace = true;
        } else {
            turso_assert!(
                !seen_replace,
                "non-REPLACE constraint after REPLACE constraint — sort order invariant violated"
            );
        }
        preflight.on_replace = on_replace;
        preflight.effective_on_conflict = effective;

        match constraint {
            ResolvedUpsertTarget::PrimaryKey => {
                // A REPLACE deletes the conflicting row here, and when the
                // statement has no savepoint nothing undoes that delete if a
                // later type check fails. A REPLACE never skips the row, so a
                // wrong type fails the statement in both orders. Only the
                // reported error can differ. The PRIMARY KEY of a WITHOUT ROWID
                // table is an index in SQLite, which converts the row before
                // its first index (`bAffinityDone` in
                // sqlite3GenerateConstraintChecks). A DO UPDATE reads the row
                // as `excluded`, so SQLite converts the row before the rowid
                // check from 3.55.
                let runs_do_update = position
                    .or(constraints.upsert_catch_all_position)
                    .is_some_and(|position| {
                        matches!(
                            preflight.upsert_actions[position].2.do_clause,
                            UpsertDo::Set { .. }
                        )
                    });
                if on_replace || runs_do_update || !ctx.table.has_rowid {
                    if let Some(mut convert_row) = convert_row.take() {
                        convert_row(program, resolver)?;
                    }
                }
                emit_pk_uniqueness_check(
                    program,
                    ctx,
                    resolver,
                    insertion,
                    *position,
                    constraints.upsert_catch_all_position,
                    preflight,
                )?;
            }
            ResolvedUpsertTarget::Index(index) => {
                if let Some(mut convert_row) = convert_row.take() {
                    convert_row(program, resolver)?;
                }
                probed_keys.extend(emit_index_uniqueness_check(
                    program,
                    ctx,
                    resolver,
                    insertion,
                    index,
                    *position,
                    constraints.upsert_catch_all_position,
                    preflight,
                )?);
            }
            ResolvedUpsertTarget::CatchAll => unreachable!(),
        }
    }
    // Foreign key actions run by a REPLACE delete can insert a row that
    // conflicts with the new row again. When any REPLACE delete ran, check the
    // rowid and every UNIQUE index once more, failing with ABORT on a conflict
    // even for an UPSERT target, like SQLite's `sqlite3GenerateConstraintChecks`.
    if let Some(recheck_reg) = preflight.recheck_after_replace_reg {
        let recheck_done = program.allocate_label();
        program.emit_insn(Insn::IfNot {
            reg: recheck_reg,
            target_pc: recheck_done,
            jump_if_null: true,
        });
        preflight.on_replace = false;
        preflight.effective_on_conflict = ResolveType::Abort;
        emit_pk_uniqueness_check(program, ctx, resolver, insertion, None, None, preflight)?;
        for (constraint, _) in &constraints.constraints_to_check {
            if let ResolvedUpsertTarget::Index(index) = constraint {
                emit_index_uniqueness_check(
                    program, ctx, resolver, insertion, index, None, None, preflight,
                )?;
            }
        }
        program.preassign_label_to_next_insn(recheck_done);
    }
    if let Some(mut convert_row) = convert_row {
        convert_row(program, resolver)?;
    }
    Ok(probed_keys)
}

/// The key that the uniqueness check of an index built for its probe. The key of a partial
/// index is not here, because a row can skip its check.
struct ProbedKey {
    idx_cursor_id: usize,
    start_reg: usize,
}

/// Translates an INSERT into a virtual table. Each row is passed to the module's
/// xUpdate through `VUpdate`. As in SQLite, RETURNING is computed before the
/// row is written, the way a BEFORE trigger sees it.
#[expect(clippy::too_many_arguments)]
fn translate_virtual_table_insert(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    virtual_table: Arc<VirtualTable>,
    columns: InsertColumns,
    values: &[Box<Expr>],
    source: InsertSource,
    table_references: TableReferences,
    result_columns: Vec<ResultSetColumn>,
    mut returning_subqueries: Vec<NonFromClauseSubquery>,
    allow_dbpage_write: bool,
    on_conflict: Option<ResolveType>,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    let table = Table::Virtual(virtual_table.clone());
    let returning_buffer = if result_columns.is_empty() {
        None
    } else {
        Some(ReturningBufferCtx::open(
            program,
            &virtual_table.name,
            &result_columns,
            &table_references,
            false,
        )?)
    };
    emit_non_from_clause_subqueries_for_eval_at(
        program,
        resolver,
        &mut returning_subqueries,
        &[],
        Some(&table_references),
        EvalAt::BeforeLoop,
        |_| true,
    )?;

    let cursor_id = program.alloc_cursor_id(CursorType::VirtualTable(virtual_table.clone()));
    program.emit_insn(Insn::VOpen { cursor_id });
    if !allow_dbpage_write {
        program.emit_insn(Insn::VBegin { cursor_id });
    }

    let halt_label = program.allocate_label();
    let loop_start = program.allocate_label();
    let loop_end = program.allocate_label();
    let row_source = if let InsertSource::Query(select) = source {
        let yield_reg = program.alloc_register();
        let (select_result_start_reg, num_values) = emit_insert_select_coroutine(
            program, yield_reg, *select, halt_label, resolver, connection,
        )?;
        // As in SQLite, the rows are copied into a temporary table first when
        // the SELECT reads the virtual table that the INSERT writes to.
        let temp_table_ctx = if program.is_table_open(&table) {
            Some(emit_insert_select_into_temp_table(
                program,
                insert_select_temp_table(&table, &columns.targets)?,
                yield_reg,
                select_result_start_reg,
                num_values,
            ))
        } else {
            program.preassign_label_to_next_insn(loop_start);
            program.emit_insn(Insn::Yield {
                yield_reg,
                end_offset: loop_end,
                subtype_clear_start_reg: 0,
                subtype_clear_count: 0,
            });
            None
        };
        Some((select_result_start_reg, temp_table_ctx))
    } else {
        None
    };

    /* *
     * Inserts for virtual tables are done in a single step.
     * argv[0] = (NULL for insert)
     */
    let registers_start = program.alloc_register();
    program.emit_insn(Insn::Null {
        dest: registers_start,
        dest_end: None,
    });
    /* *
     * argv[1] = (rowid for insert - NULL in most cases)
     * argv[2..] = column values
     * */
    let insertion = build_insertion(program, &table, &columns, None)?;
    // A virtual table has no triggers, so no trigger assigns to a column.
    let assigned_columns = ColumnMask::default();
    match &row_source {
        Some((select_result_start_reg, temp_table_ctx)) => translate_rows_multiple(
            program,
            &insertion,
            *select_result_start_reg,
            resolver,
            temp_table_ctx,
            &assigned_columns,
        )?,
        None => translate_rows_single(program, values, &insertion, resolver, &assigned_columns)?,
    }

    // Like SQLite, RETURNING reads a copy of the row with column affinity
    // applied and with -1 as the rowid when none was given, and leaves the
    // registers passed to VUpdate as they are.
    if !result_columns.is_empty() {
        let rowid_reg = program.alloc_register();
        program.emit_insn(Insn::Copy {
            src_reg: insertion.key_register(),
            dst_reg: rowid_reg,
            extra_amount: 0,
        });
        let rowid_ready = program.allocate_label();
        program.emit_insn(Insn::NotNull {
            reg: rowid_reg,
            target_pc: rowid_ready,
        });
        program.emit_insn(Insn::Integer {
            value: -1,
            dest: rowid_reg,
        });
        program.preassign_label_to_next_insn(rowid_ready);
        program.emit_insn(Insn::MustBeInt {
            reg: rowid_reg,
            target_pc: None,
        });

        let num_columns = insertion.col_mappings.len();
        let columns_start_reg = program.alloc_registers(num_columns);
        if let Some(count) = NonZeroUsize::new(num_columns) {
            program.emit_insn(Insn::Copy {
                src_reg: insertion.first_col_register(),
                dst_reg: columns_start_reg,
                extra_amount: count.get() - 1,
            });
            program.emit_insn(Insn::Affinity {
                start_reg: columns_start_reg,
                count,
                affinities: insertion
                    .col_mappings
                    .iter()
                    .map(|col_mapping| col_mapping.column.affinity().aff_mask())
                    .collect(),
            });
        }

        emit_insert_returning_row(
            program,
            resolver,
            &table_references,
            &result_columns,
            &mut returning_subqueries,
            columns_start_reg,
            rowid_reg,
            returning_buffer.as_ref(),
            &ColumnLayout::Identity {
                column_count: num_columns,
            },
        )?;
    }

    // As in SQLite, a rowid given by the INSERT must be an integer; NULL lets
    // the module choose one.
    let rowid_is_null = program.allocate_label();
    program.emit_insn(Insn::IsNull {
        reg: insertion.key_register(),
        target_pc: rowid_is_null,
    });
    program.emit_insn(Insn::MustBeInt {
        reg: insertion.key_register(),
        target_pc: None,
    });
    program.preassign_label_to_next_insn(rowid_is_null);

    let conflict_action = on_conflict.as_ref().map(|c| c.bit_value()).unwrap_or(0) as u16;
    program.emit_insn(Insn::VUpdate {
        cursor_id,
        arg_count: insertion.col_mappings.len() + 2, // +1 for NULL, +1 for rowid
        start_reg: registers_start,
        conflict_action,
    });

    match &row_source {
        Some((_, Some(temp_table_ctx))) => {
            program.emit_insn(Insn::Next {
                cursor_id: temp_table_ctx.cursor_id,
                pc_if_next: temp_table_ctx.loop_start_label,
                fullscan: false,
                is_index: false,
            });
            program.preassign_label_to_next_insn(temp_table_ctx.loop_end_label);
        }
        Some((_, None)) => {
            program.emit_insn(Insn::Goto {
                target_pc: loop_start,
            });
            program.preassign_label_to_next_insn(loop_end);
        }
        None => {}
    }

    program.emit_insn(Insn::Close { cursor_id });
    if let Some(buf) = &returning_buffer {
        emit_returning_scan_back(program, buf);
    }
    program.preassign_label_to_next_insn(halt_label);

    program.result_columns = result_columns;
    program.table_references.extend(table_references);
    Ok(())
}

/// Builds the table references of an INSERT, which hold only the target table,
/// and plans the INSERT's RETURNING clause against them: its CTEs, its
/// subqueries and its result columns.
#[expect(clippy::too_many_arguments)]
fn bind_insert_returning(
    binder: &mut super::bind::BindContext<'_>,
    resolver: &Resolver,
    table: &Table,
    table_name: &str,
    namespace: NamespaceRef,
    returning: &mut [ResultColumn],
    scope: &BindScope,
    connection: &Arc<Connection>,
) -> Result<(TableReferences, BoundReturning)> {
    let mut table_references = TableReferences::new(
        vec![JoinedTable {
            table: table.clone(),
            identifier: resolver.schema().ident_rules().key(table_name).into(),
            has_alias: false,
            internal_id: binder.table_reference_counter.next(),
            op: Operation::default_scan_for(table),
            unmatched_right_rows_plan: None,
            join_info: None,
            col_used_mask: ColumnUsedMask::default(),
            column_use_counts: Vec::new(),
            expression_index_usages: Vec::new(),
            namespace,
            indexed: None,
            plan_estimate: None,
            row_filter: None,
            permissions: None,
        }],
        vec![],
    );

    let returning = bind_returning(
        binder,
        &mut table_references,
        returning,
        scope,
        resolver,
        connection,
    )?;
    Ok((table_references, returning))
}

/// Emits the RETURNING row of an INSERT from the registers that hold the
/// inserted row: the subqueries of the RETURNING clause that read the row,
/// then the result columns.
#[expect(clippy::too_many_arguments)]
pub(super) fn emit_insert_returning_row(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    table_references: &TableReferences,
    result_columns: &[ResultSetColumn],
    returning_subqueries: &mut [NonFromClauseSubquery],
    columns_start_reg: usize,
    rowid_reg: usize,
    returning_buffer: Option<&ReturningBufferCtx>,
    layout: &ColumnLayout,
) -> Result<()> {
    let target_table = table_references
        .joined_tables()
        .first()
        .expect("INSERT RETURNING target table must exist");
    if !returning_subqueries.is_empty() {
        emit_returning_subqueries(
            program,
            resolver,
            target_table,
            returning_subqueries,
            columns_start_reg,
            rowid_reg,
            layout,
        )?;
    }

    emit_returning_results(
        program,
        table_references,
        target_table,
        result_columns,
        columns_start_reg,
        rowid_reg,
        resolver,
        returning_buffer,
        layout,
    )
}

/// Emits a coroutine that yields the rows of the SELECT, or of the multi-row
/// VALUES, that an INSERT reads. Returns the first register of a row and the
/// number of its values.
fn emit_insert_select_coroutine(
    program: &mut ProgramBuilder,
    yield_reg: usize,
    mut select: BoundQuery,
    halt_label: BranchOffset,
    resolver: &Resolver,
    connection: &Arc<Connection>,
) -> Result<(usize, usize)> {
    let jump_on_definition_label = program.allocate_label();
    let start_offset_label = program.allocate_label();
    program.emit_insn(Insn::InitCoroutine {
        yield_reg,
        jump_on_definition: jump_on_definition_label,
        start_offset: start_offset_label,
    });
    program.preassign_label_to_next_insn(start_offset_label);

    let query_destination = QueryDestination::CoroutineYield {
        yield_reg,
        coroutine_implementation_start: halt_label,
    };
    super::compound_select::set_select_plan_destination(&mut select.plan, &query_destination);
    let num_result_cols =
        program.nested(|program| compile_query(select, resolver, program, connection))?;

    program.emit_insn(Insn::EndCoroutine { yield_reg });
    program.preassign_label_to_next_insn(jump_on_definition_label);
    let start_reg = program
        .reg_result_cols_start
        .expect("a coroutine must yield its rows in registers");
    Ok((start_reg, num_result_cols))
}

/// Copies every row that the coroutine of [emit_insert_select_coroutine] yields
/// into a new ephemeral table, so that the INSERT reads its rows from there.
/// An INSERT does this when its SELECT reads the table it writes to.
fn emit_insert_select_into_temp_table(
    program: &mut ProgramBuilder,
    temp_table: Arc<BTreeTable>,
    yield_reg: usize,
    source_start_reg: usize,
    num_result_cols: usize,
) -> TempTableCtx {
    let temp_cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(temp_table));
    let temp_table_ctx = TempTableCtx {
        cursor_id: temp_cursor_id,
        loop_start_label: program.allocate_label(),
        loop_end_label: program.allocate_label(),
    };

    program.emit_insn(Insn::OpenEphemeral {
        cursor_id: temp_cursor_id,
        is_table: true,
    });

    let fill_loop_start = program.allocate_label();
    program.preassign_label_to_next_insn(fill_loop_start);
    let yield_label = program.allocate_label();
    program.emit_insn(Insn::Yield {
        yield_reg,
        end_offset: yield_label,
        subtype_clear_start_reg: 0,
        subtype_clear_count: 0,
    });

    let record_reg = program.alloc_register();
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(source_start_reg),
        count: to_u32(num_result_cols),
        dest_reg: to_u32(record_reg),
        index_name: None,
        affinity_str: None,
    });

    let rowid_reg = program.alloc_register();
    program.emit_insn(Insn::NewRowid {
        cursor: temp_cursor_id,
        rowid_reg,
        prev_largest_reg: 0,
    });
    program.emit_insn(Insn::Insert {
        cursor: temp_cursor_id,
        key_reg: rowid_reg,
        record_reg,
        // NewRowid put the cursor after the last row, so the insert needs no seek.
        flag: InsertFlags::new().is_ephemeral_table_insert(),
        table_name: CompactString::default(),
    });
    // loop back
    program.emit_insn(Insn::Goto {
        target_pc: fill_loop_start,
    });
    program.preassign_label_to_next_insn(yield_label);
    temp_table_ctx
}

/// Build the temporary table that holds the rows of an INSERT ... SELECT.
/// Its records hold the SELECT's values in the order of the insert's column
/// list, so each column is named after the target column of its value.
/// EXPLAIN comments then name the value that each column holds.
fn insert_select_temp_table(table: &Table, columns: &[InsertTarget]) -> Result<Arc<BTreeTable>> {
    let value_columns = columns
        .iter()
        .map(|target| {
            let name = match target {
                InsertTarget::Column(index) => table.columns()[*index].name.clone(),
                InsertTarget::Rowid(name) => name.as_str().to_string(),
            };
            Column::new_default_text(name, String::new(), None)
        })
        .try_collect()?;
    Ok(Arc::new(BTreeTable::new(
        table.ident_rules(),
        0,
        table.legacy_name(),
        crate::alloc::vec![],
        value_columns,
        BTreeCharacteristics::HAS_ROWID,
        crate::alloc::vec![],
        crate::alloc::vec![],
        crate::alloc::vec![],
        None,
    )))
}

/// Build the UNIQUE constraint error description to match sqlite
/// columns:     `t.c1` or `t.k, t.c1`
/// expressions: `index 'i'`
pub(super) fn format_unique_violation_desc(table: &BTreeTable, index: &Index) -> CompactString {
    if index.columns.iter().any(|c| c.expression().is_some()) {
        return compact_str::format_compact!("index '{}'", index.name.as_str());
    }
    qualified_column_names(
        table.name.as_str(),
        index
            .columns
            .iter()
            .map(|c| table.columns()[c.pos_in_table].name.as_str()),
    )
}

/// The `table.column` names of `columns`, separated by ", ", as the error
/// text of a UNIQUE or PRIMARY KEY constraint gives them.
fn qualified_column_names<'a>(
    table_name: &str,
    columns: impl Iterator<Item = &'a str>,
) -> CompactString {
    let mut names = CompactString::default();
    for (i, column) in columns.enumerate() {
        if i > 0 {
            names.push_str(", ");
        }
        names.push_str(table_name);
        names.push('.');
        names.push_str(column);
    }
    names
}

fn emit_index_column_value_for_insert(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    insertion: &Insertion,
    table: &Arc<BTreeTable>,
    index: &Index,
    pos: usize,
    dest_reg: usize,
) -> Result<()> {
    let idx_col = &index.columns[pos];
    if let Some(expr) = index.bound_key_expr(pos) {
        crate::translate::expr::emit_dml_expr_index_value(
            program,
            resolver,
            expr,
            insertion.row_registers(),
            insertion.key_register(),
            table,
            dest_reg,
        )?;
    } else {
        let Some(cm) = insertion.get_col_mapping_by_name(table.name.rules(), &idx_col.name) else {
            return Err(LimboError::PlanningError(
                "Column not found in INSERT".to_string(),
            ));
        };
        program.emit_insn(Insn::Copy {
            src_reg: insertion.column_register(cm),
            dst_reg: dest_reg,
            extra_amount: 0,
        });
    }
    Ok(())
}

#[derive(Default)]
struct ConstraintsToCheck {
    /// The uniqueness checks, in the order that they run. One check is
    /// inline, so that an insert with one check, for example an insert with
    /// a rowid into a table without indexes, makes no allocation for them.
    constraints_to_check: smallvec::SmallVec<[(ResolvedUpsertTarget, Option<usize>); 1]>,
    upsert_catch_all_position: Option<usize>,
}

/// Context for preflight constraint checks
struct PreflightCtx<'a, 'b> {
    /// UPSERT action handlers (target, label, upsert clause)
    upsert_actions: &'a [(ResolvedUpsertTarget, BranchOffset, Box<Upsert>)],
    /// Whether ON CONFLICT REPLACE is active globally (without UPSERT).
    /// This is true when the statement has INSERT OR REPLACE (applies to all constraints).
    on_replace: bool,
    /// The effective conflict resolution for the current constraint being checked.
    /// Updated per-constraint in emit_preflight_constraint_checks.
    effective_on_conflict: ResolveType,
    /// Set to 1 by a REPLACE delete in a table with foreign keys, whose
    /// actions may have inserted rows, so the uniqueness checks run again.
    recheck_after_replace_reg: Option<usize>,
    /// Database connection for FK checks
    connection: &'a Arc<Connection>,
    /// Table references for expression evaluation
    table_references: &'b mut TableReferences,
}

#[expect(clippy::too_many_arguments)]
fn build_constraints_to_check(
    table_name: &str,
    upsert_actions: &[(ResolvedUpsertTarget, Box<Upsert>)],
    has_rowid: bool,
    has_user_provided_rowid: bool,
    resolver: &Resolver,
    namespace: NamespaceRef,
    rowid_alias_conflict_clause: Option<ResolveType>,
    has_statement_conflict: bool,
) -> ConstraintsToCheck {
    let checks_rowid = !has_rowid || has_user_provided_rowid;
    let indices: Vec<_> = resolver.with_schema(namespace.database_id, |s| {
        s.get_indices(namespace.id, table_name).cloned().collect()
    });
    let mut constraints_to_check: smallvec::SmallVec<[_; 1]> =
        smallvec::SmallVec::with_capacity(usize::from(checks_rowid) + indices.len());
    if checks_rowid {
        // Check uniqueness constraint for rowid if it was provided by user.
        // When the DB allocates it there are no need for separate uniqueness checks.
        let position = upsert_actions
            .iter()
            .position(|(target, ..)| matches!(target, ResolvedUpsertTarget::PrimaryKey));
        constraints_to_check.push((ResolvedUpsertTarget::PrimaryKey, position));
    }
    for index in &indices {
        let position = upsert_actions
            .iter()
            .position(|(target, ..)| matches!(target, ResolvedUpsertTarget::Index(x) if Arc::ptr_eq(x, index)));
        constraints_to_check.push((ResolvedUpsertTarget::Index(index.clone()), position));
    }

    constraints_to_check.sort_by(|(_, p1), (_, p2)| match (p1, p2) {
        (Some(p1), Some(p2)) => p1.cmp(p2),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => std::cmp::Ordering::Equal,
    });

    let upsert_catch_all_position =
        if let Some((ResolvedUpsertTarget::CatchAll, ..)) = upsert_actions.last() {
            Some(upsert_actions.len() - 1)
        } else {
            None
        };

    // Defer INTEGER PRIMARY KEY REPLACE to run after all other constraint checks.
    // When IPK has REPLACE and other
    // constraints exist with potentially different modes, the IPK check
    // runs last to avoid premature row deletion before FAIL/IGNORE fires.
    // An UPSERT clause that handles rowid conflicts replaces the REPLACE, so
    // the rowid check then keeps its place, as in SQLite's
    // `sqlite3GenerateConstraintChecks` (`ipkTop`).
    let defer_ipk_replace_after_other_checks = !has_statement_conflict
        && rowid_alias_conflict_clause == Some(ResolveType::Replace)
        && constraints_to_check.len() > 1;
    if defer_ipk_replace_after_other_checks {
        if let Some(pos) = constraints_to_check.iter().position(|(c, position)| {
            matches!(c, ResolvedUpsertTarget::PrimaryKey)
                && position.or(upsert_catch_all_position).is_none()
        }) {
            let pk = constraints_to_check.remove(pos);
            constraints_to_check.push(pk);
        }
    }

    // Post-condition: when no statement-level override exists, all REPLACE
    // constraints (by DDL mode) that no UPSERT clause handles must form a
    // contiguous suffix. When a statement override exists, all constraints get
    // the same effective mode, so the DDL ordering is irrelevant.
    turso_debug_assert!(
        has_statement_conflict || {
            let mut saw_replace = false;
            constraints_to_check.iter().all(|(c, position)| {
                if position.or(upsert_catch_all_position).is_some() {
                    return !saw_replace;
                }
                let mode = match c {
                    ResolvedUpsertTarget::PrimaryKey => {
                        rowid_alias_conflict_clause.unwrap_or(ResolveType::Abort)
                    }
                    ResolvedUpsertTarget::Index(idx) => {
                        idx.on_conflict.unwrap_or(ResolveType::Abort)
                    }
                    ResolvedUpsertTarget::CatchAll => return true,
                };
                if mode == ResolveType::Replace {
                    saw_replace = true;
                    true
                } else {
                    !saw_replace
                }
            })
        },
        "constraints must have all REPLACE entries at the end"
    );

    ConstraintsToCheck {
        constraints_to_check,
        upsert_catch_all_position,
    }
}

fn emit_update_sqlite_sequence(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    database_id: usize,
    seq_cursor_id: usize,
    r_seq_rowid: usize,
    table_name_reg: usize,
    new_key_reg: usize,
) -> Result<()> {
    let record_reg = program.alloc_register();
    let record_start_reg = program.alloc_registers(2);
    program.emit_insn(Insn::Copy {
        src_reg: table_name_reg,
        dst_reg: record_start_reg,
        extra_amount: 0,
    });
    program.emit_insn(Insn::Copy {
        src_reg: new_key_reg,
        dst_reg: record_start_reg + 1,
        extra_amount: 0,
    });

    let seq_table = get_valid_sqlite_sequence_table(resolver, database_id)?;
    let affinity_str = seq_table
        .columns()
        .iter()
        .map(|col| col.affinity().aff_mask())
        .collect::<CompactString>();
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(record_start_reg),
        count: to_u32(2),
        dest_reg: to_u32(record_reg),
        index_name: None,
        affinity_str: Some(affinity_str),
    });

    let update_existing_label = program.allocate_label();
    let end_update_label = program.allocate_label();
    program.emit_insn(Insn::NotNull {
        reg: r_seq_rowid,
        target_pc: update_existing_label,
    });

    program.emit_insn(Insn::NewRowid {
        cursor: seq_cursor_id,
        rowid_reg: r_seq_rowid,
        prev_largest_reg: 0,
    });
    program.emit_insn(Insn::Insert {
        cursor: seq_cursor_id,
        key_reg: r_seq_rowid,
        record_reg,
        flag: autoincrement_bookkeeping_insert_flags(),
        table_name: SQLITE_SEQUENCE_TABLE_NAME.into(),
    });
    program.emit_insn(Insn::Goto {
        target_pc: end_update_label,
    });

    program.preassign_label_to_next_insn(update_existing_label);
    // A trigger may have moved the cursor or removed the row since it was found.
    program.emit_insn(Insn::Insert {
        cursor: seq_cursor_id,
        key_reg: r_seq_rowid,
        record_reg,
        flag: autoincrement_bookkeeping_insert_flags().require_seek(),
        table_name: SQLITE_SEQUENCE_TABLE_NAME.into(),
    });

    program.preassign_label_to_next_insn(end_update_label);

    Ok(())
}

/// Flags for the engine's own AUTOINCREMENT write to sqlite_sequence. Like
/// SQLite's autoIncrementEnd (insert.c, OP_Insert with only OPFLAG_APPEND,
/// so neither OPFLAG_NCHANGE nor OPFLAG_LASTROWID), it changes neither
/// changes(), total_changes() nor last_insert_rowid(). A user's INSERT into
/// sqlite_sequence has none of these flags and counts as usual.
pub(super) fn autoincrement_bookkeeping_insert_flags() -> InsertFlags {
    InsertFlags::new().skip_all_change_counts()
}

/// Deletes the row that conflicts with the new row. The table cursor is on this row.
fn emit_replace_delete_conflicting_row(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    ctx: &mut InsertEmitCtx,
    preflight: &mut PreflightCtx,
) -> Result<()> {
    let table_internal_id = preflight.table_references.joined_tables()[0].internal_id;
    emit_replace_delete(
        program,
        resolver,
        preflight.connection,
        preflight.table_references,
        ctx.table,
        table_internal_id,
        ctx.cursor_id,
        ctx.namespace,
        &ctx.idx_cursors,
        ctx.conflict_rowid_reg,
        ctx.cdc_table
            .as_ref()
            .map(|(cdc_cursor_id, _)| *cdc_cursor_id),
        preflight.recheck_after_replace_reg,
    )
}

/// Emits the child-side foreign key checks of one inserted row: the check of
/// [emit_fk_child_new_key_check] for each foreign key of `child_tbl`.
#[expect(clippy::too_many_arguments)]
fn emit_fk_child_insert_checks(
    program: &mut ProgramBuilder,
    child_tbl: &BTreeTable,
    new_start_reg: usize,
    new_rowid_reg: usize,
    parent_may_come_later: bool,
    resolver: &Resolver,
    namespace: NamespaceRef,
    layout: &ColumnLayout,
) -> crate::Result<()> {
    let database_id = namespace.database_id;
    for fk_ref in resolver.with_schema(database_id, |s| {
        s.resolved_fks_for_child(namespace.id, child_tbl.name.as_str(), None)
    })? {
        emit_fk_child_new_key_check(
            program,
            child_tbl,
            &fk_ref,
            new_start_reg,
            new_rowid_reg,
            layout,
            ChildRowWrite::Insert {
                parent_may_come_later,
            },
            database_id,
            resolver,
        )?;
    }
    Ok(())
}

/// Build NEW parent key image in FK parent-column order into a contiguous register block.
/// A column that is the INTEGER PRIMARY KEY alias reads the insertion key, which
/// holds the rowid also when the INSERT does not give the column.
fn build_parent_key_image_for_insert(
    program: &mut ProgramBuilder,
    parent_table: &BTreeTable,
    pref: &ResolvedFkRef,
    insertion: &Insertion,
) -> crate::Result<(usize, usize)> {
    let parent_cols = &pref.parent_cols;
    let ncols = parent_cols.len();
    let start = program.alloc_registers(ncols);
    // Copy from the would-be parent insertion
    for (i, pname) in parent_cols.iter().enumerate() {
        let src = if pref.columns[i].parent.is_rowid {
            insertion.key_register()
        } else {
            insertion
                .get_col_mapping_by_name(parent_table.name.rules(), pname)
                .ok_or_else(|| {
                    crate::LimboError::PlanningError(format!(
                        "Column '{}' not present in INSERT image for parent {}",
                        pname,
                        parent_table.name.key()
                    ))
                })?
                .register
        };
        program.emit_insn(Insn::Copy {
            src_reg: src,
            dst_reg: start + i,
            extra_amount: 0,
        });
    }

    // Apply affinities of the parent columns (or integer for rowid)
    let aff: CompactString = if pref.parent_uses_rowid {
        CompactString::const_new("i")
    } else {
        parent_cols
            .iter()
            .map(|name| {
                let (_, col) = parent_table.get_column(name).ok_or_else(|| {
                    crate::LimboError::InternalError(format!("parent col {name} missing"))
                })?;
                Ok::<_, crate::LimboError>(col.affinity().aff_mask())
            })
            .collect::<Result<CompactString, _>>()?
    };
    if let Some(count) = NonZeroUsize::new(ncols) {
        program.emit_insn(Insn::Affinity {
            start_reg: start,
            count,
            affinities: aff,
        });
    }

    Ok((start, ncols))
}

/// Parent-side: when inserting into the parent, decrement the counter
/// if any child rows reference the NEW parent key.
/// We *always* do this for deferred FKs. For an immediate FK, SQLite skips
/// the scan in a statement that cannot have counted a violation before this
/// row, and so does this function unless `immediate_violations_possible`.
///
/// The scan runs before the row is inserted, as in SQLite, so a
/// self-referencing row does not find itself as its own child. Whether it
/// references itself was checked when its child key was checked.
fn emit_parent_side_fk_decrement_on_insert(
    program: &mut ProgramBuilder,
    parent_table: &BTreeTable,
    insertion: &Insertion,
    immediate_violations_possible: bool,
    resolver: &Resolver,
    namespace: NamespaceRef,
) -> crate::Result<()> {
    let database_id = namespace.database_id;
    for pref in resolver.with_schema(database_id, |s| {
        s.resolved_fks_referencing(namespace.id, parent_table.name.as_str())
    })? {
        let counter = resolver.fk_counter(&pref.fk);
        if counter == FkCounterKind::Statement && !immediate_violations_possible {
            continue;
        }
        // Nothing to do if the parent counter is 0
        let skip_fk = program.allocate_label();
        program.emit_insn(Insn::FkIfZero {
            counter,
            target_pc: skip_fk,
        });

        let (new_pk_start, _) =
            build_parent_key_image_for_insert(program, parent_table, &pref, insertion)?;

        // Decrement once per matching child row.
        emit_scan_fk_children(
            program,
            &pref,
            ChildRowsSearch::ScanChildren,
            new_pk_start,
            None,
            database_id,
            resolver,
            |p| {
                let next = p.allocate_label();
                emit_guarded_fk_decrement(p, next, counter);
                p.preassign_label_to_next_insn(next);
                Ok(())
            },
        )?;

        program.preassign_label_to_next_insn(skip_fk);
    }
    Ok(())
}
