use crate::alloc::{TursoFromIterator, TursoIteratorExt};
use crate::ast::{
    self, Expr, InsertBody, OneSelect, QualifiedName, ResolveType, ResultColumn, TriggerEvent,
    TriggerTime, Upsert, UpsertDo, With,
};
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::schema::ColumnLayout;
use crate::security::permission::Object;
use crate::translate::catalog::{AggregateClauses, WrittenCall};
use crate::translate::collate::CollationSeq;
use crate::translate::emitter::delete::emit_replace_delete;
use crate::translate::emitter::gencol;
use crate::translate::emitter::new_values::{
    emit_generated_column_type_check, emit_input_conversion, emit_stored_values, StatementValues,
};
use crate::translate::emitter::RegisterColumn;
use crate::translate::sequence::sequence_called_by;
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
            bind_and_rewrite_expr, emit_constraint_values_output, emit_returning_results,
            emit_returning_scan_back, process_returning_clause,
            restore_returning_row_image_in_cache, seed_returning_row_image_in_cache,
            translate_expr, translate_expr_no_constant_opt, walk_expr, walk_expr_mut, BindScope,
            NoConstantOptReason, ReturningBufferCtx, WalkControl,
        },
        fkeys::{
            build_index_affinity_string, emit_fk_restrict_halt, emit_fk_violation,
            emit_guarded_fk_decrement, emit_scan_fk_children, fk_constraint_info, index_probe,
            open_read_index, open_read_table,
        },
        plan::{
            ColumnMask, ColumnUsedMask, EvalAt, JoinedTable, NonFromClauseSubquery, Operation,
            QueryDestination, ResultSetColumn, TableReferences,
        },
        planner::ROWID_STRS,
        select::translate_insert_source_select,
        stmt_journal::{any_index_or_ipk_has_replace, set_insert_stmt_journal_flags},
        subquery::{
            emit_non_from_clause_subqueries_for_eval_at, emit_non_from_clause_subquery,
            plan_subqueries_from_returning,
        },
        trigger_exec::{
            columns_modified_by_triggers, fire_trigger, get_triggers_including_temp,
            has_triggers_including_temp, TriggerContext,
        },
        upsert::{
            bind_do_update, emit_upsert, resolve_upsert_target, BoundDoUpdate, ResolvedUpsertTarget,
        },
    },
    util::normalize_ident,
    vdbe::{
        affinity::Affinity,
        builder::{
            CursorKey, CursorType, DmlColumnContext, DmlRowForm, ProgramBuilder, ProgramBuilderOpts,
        },
        insn::{
            to_u32, CmpInsFlags, ConstraintInfo, IdxInsertFlags, InsertFlags, Insn,
            RegisterOrLiteral,
        },
        BranchOffset,
    },
    Connection, LimboError, Result, VirtualTable,
};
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

pub struct TempTableCtx {
    cursor_id: usize,
    loop_start_label: BranchOffset,
    loop_end_label: BranchOffset,
}

/// Labels for INSERT loop control flow
pub struct InsertLoopLabels {
    /// Beginning of the loop for multiple-row inserts
    pub loop_start: BranchOffset,
    /// Label to jump to when a row is done processing (either inserted or upserted)
    pub row_done: BranchOffset,
    /// Jump here at the complete end of the statement
    pub stmt_epilogue: BranchOffset,
    /// Jump here when the insert value SELECT source has been fully exhausted
    pub select_exhausted: Option<BranchOffset>,
}

/// Labels for rowid/key generation flow
pub struct InsertKeyLabels {
    /// Label to jump to when a generated key is ready for uniqueness check
    pub key_ready_for_check: BranchOffset,
    /// Label to jump to when no key is provided and one must be generated
    pub key_generation: BranchOffset,
}

#[allow(dead_code)]
pub struct InsertEmitCtx<'a> {
    /// Parent table being inserted into
    pub table: &'a Arc<BTreeTable>,

    /// Each index of the table, with the cursor that writes it.
    pub idx_cursors: Vec<(Arc<Index>, usize)>,

    /// Context for if the insert values are materialized first
    /// into a temporary table
    pub temp_table_ctx: Option<TempTableCtx>,
    /// on conflict, default to ABORT
    pub on_conflict: ResolveType,
    /// The original statement-level ON CONFLICT clause (None = no explicit clause)
    pub statement_on_conflict: Option<ResolveType>,
    /// Arity of the insert values
    pub num_values: usize,
    /// The yield register, if a coroutine is used to yield multiple rows
    pub yield_reg_opt: Option<usize>,
    /// The register to hold the rowid of a conflicting row
    pub conflict_rowid_reg: usize,
    /// The cursor id of the table being inserted into
    pub cursor_id: usize,

    /// Label to jump to on HALT
    pub halt_label: BranchOffset,
    /// Labels for loop control flow
    pub loop_labels: InsertLoopLabels,
    /// Labels for key generation flow
    pub key_labels: InsertKeyLabels,

    /// CDC table info
    pub cdc_table: Option<(usize, Arc<BTreeTable>)>,
    /// Autoincrement sequence table info
    pub autoincrement_meta: Option<AutoincMeta>,
    /// The namespace of the table.
    pub namespace: NamespaceRef,
    /// Ephemeral table for buffering RETURNING results.
    /// When present, RETURNING rows are buffered into an ephemeral table during the DML loop,
    /// then scanned back and yielded to the caller after all DML is complete.
    pub returning_buffer: Option<ReturningBufferCtx>,
    /// Ephemeral table of the rowids this statement inserted or updated, used
    /// when a DO UPDATE must fail on such a row (see
    /// [crate::Dialect::upsert_rejects_row_written_by_same_statement]).
    pub written_rowids_cursor_id: Option<usize>,
    /// The source type of each value of a row, in the order of the values.
    pub value_sources: Vec<crate::dialect::CastSource>,
}

impl<'a> InsertEmitCtx<'a> {
    #[expect(clippy::too_many_arguments)]
    fn new(
        program: &mut ProgramBuilder,
        resolver: &Resolver,
        table: &'a Arc<BTreeTable>,
        on_conflict: Option<ResolveType>,
        cdc_table: Option<(usize, Arc<BTreeTable>)>,
        num_values: usize,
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
            yield_reg_opt: None,
            conflict_rowid_reg: program.alloc_register(),
            cursor_id: 0, // set later in emit_source_emission
            halt_label: program.allocate_label(),
            loop_labels,
            key_labels,
            cdc_table,
            num_values,
            autoincrement_meta: None,
            namespace,
            returning_buffer: None,
            written_rowids_cursor_id: None,
            value_sources: Vec::new(),
        })
    }
}

#[expect(clippy::too_many_arguments)]
#[turso_macros::trace_stack]
pub fn translate_insert(
    resolver: &mut Resolver,
    on_conflict: Option<ResolveType>,
    tbl_name: QualifiedName,
    columns: Vec<ast::Name>,
    mut body: InsertBody,
    mut returning: Vec<ResultColumn>,
    with: Option<With>,
    overriding_system_value: bool,
    program: &mut ProgramBuilder,
    connection: &Arc<crate::Connection>,
    root: &BindScope,
) -> Result<()> {
    let opts = ProgramBuilderOpts::new(1, 30, 5);
    program.extend(&opts);

    // The SELECT or VALUES source, RETURNING and DO UPDATE can name the CTEs.
    // A WITH clause of the source puts its CTEs on top of them, as SQLite's
    // sqlite3WithPush does, so a CTE of the source can hide one of the INSERT.
    let cte_scope = with
        .map(|with| CteScope::new(with, None, &[], program))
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
        None => crate::bail_parse_error!(
            "no such table: {}",
            crate::util::table_name_for_error(&tbl_name)
        ),
    };
    if program.trigger.is_some() && table.virtual_table().is_some() {
        crate::bail_parse_error!("unsafe use of virtual table \"{}\"", tbl_name.name.as_str());
    }
    validate(table_name.as_str(), resolver, &table, namespace, connection)?;
    let lowercase_name = table.legacy_name_ref();
    roles::check_write_privileges(
        resolver,
        connection,
        namespace,
        &lowercase_name,
        ast::Privilege::Insert,
        false,
    )?;
    roles::hide_constraint_values_from_role_without_select(
        program,
        resolver,
        connection,
        namespace,
        &lowercase_name,
    );

    let fk_enabled = connection.foreign_keys_enabled();
    if let Some(virtual_table) = &table.virtual_table() {
        program.begin_write_on_database(database_id, resolver)?;
        translate_virtual_table_insert(
            program,
            resolver,
            virtual_table.clone(),
            table_name.as_str(),
            namespace,
            columns,
            body,
            returning,
            &scope,
            on_conflict,
            connection,
        )?;
        return Ok(());
    }

    let Some(btree_table) = table.btree() else {
        crate::bail_parse_error!(
            "no such table: {}",
            crate::util::table_name_for_error(&tbl_name)
        );
    };

    ensure_insert_values_allowed(
        &table,
        &columns,
        &body,
        overriding_system_value || connection.writes_stored_values(),
    )?;
    let BoundInsertResult {
        mut values,
        mut upsert_actions,
        inserting_multiple_rows,
    } = bind_insert(
        program,
        connection,
        resolver,
        &scope,
        &table,
        &columns,
        &mut body,
        on_conflict.unwrap_or(ResolveType::Abort),
        namespace,
        tbl_name.alias.as_ref(),
    )?;

    let is_mvcc = connection.mv_store_for_db(database_id).is_some();

    let cdc_table = prepare_cdc_if_necessary(
        program,
        resolver.schema(),
        database_id,
        Some(&lowercase_name),
    )?;

    program.begin_write_on_database(database_id, resolver)?;

    let updates_on_conflict = upsert_actions
        .iter()
        .any(|(_, _, upsert)| matches!(upsert.do_clause, ast::UpsertDo::Set { .. }));
    // Each DO UPDATE arm plans the RETURNING clause again from the clause as
    // written, see bind_do_update.
    let returning_as_written = if updates_on_conflict {
        returning.clone()
    } else {
        Vec::new()
    };
    let (mut table_references, result_columns, mut returning_subqueries) = plan_insert_returning(
        program,
        resolver,
        &table,
        table_name.as_str(),
        namespace,
        &mut returning,
        &scope,
        connection,
    )?;
    let reads_columns = updates_on_conflict
        || upsert_actions
            .iter()
            .any(|(_, _, upsert)| upsert.index.is_some())
        || roles::reads_columns_of(
            table_references.joined_tables()[0].internal_id,
            result_columns.iter().map(|column| &column.expr),
            &returning_subqueries,
        )?;
    check_upsert_privileges(
        &table_references,
        &upsert_actions,
        reads_columns,
        resolver,
        connection,
    )?;
    let row_checks = row_security::new_row_checks(
        resolver,
        namespace,
        table_name.as_str(),
        crate::security::policy::Command::Insert,
        reads_columns,
    );
    let upsert_row_checks = if updates_on_conflict {
        crate::translate::row_security::upsert_row_checks(resolver, namespace, table_name.as_str())
    } else {
        Default::default()
    };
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

    let has_user_provided_rowid = btree_table.has_rowid
        && statement_gives_rowid(
            &table,
            &columns,
            resolver.catalog.dialect.generates_integer_primary_keys(),
        );
    // Build a list of upsert constraints/indexes we need to run preflight
    // checks against, in the proper order of evaluation,
    let constraints = build_constraints_to_check(
        table_name.as_str(),
        &upsert_actions,
        btree_table.has_rowid,
        has_user_provided_rowid,
        resolver,
        namespace,
        btree_table.rowid_alias_conflict_clause,
        on_conflict.is_some(),
    );
    // Each constraint to check, one for each index and one for a rowid that
    // the statement gives, adds about ten instructions: its key, its record,
    // its insert and its checks. Make room for them at once, so that the
    // instructions are not copied at each doubling of the Vec.
    program.reserve_insns(10 * constraints.constraints_to_check.len());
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
    for ((_, _, upsert), reachable) in upsert_actions.iter_mut().zip(&reachable_upserts) {
        let UpsertDo::Set { sets, where_clause } = &mut upsert.do_clause else {
            do_updates.push(None);
            continue;
        };
        if !reachable {
            do_updates.push(None);
            continue;
        }
        do_updates.push(Some(bind_do_update(
            program,
            resolver,
            connection,
            &mut table_references,
            tbl_name.alias.as_ref().map(|alias| alias.as_str()),
            &scope,
            sets,
            where_clause.as_deref_mut(),
            returning_as_written.clone(),
        )?));
    }

    let mut ctx = InsertEmitCtx::new(
        program,
        resolver,
        &btree_table,
        on_conflict,
        cdc_table,
        values.len(),
        None,
        namespace,
    )?;
    program
        .flags
        .set_has_statement_conflict(on_conflict.is_some());

    // Open an ephemeral table for buffering RETURNING results.
    // All DML completes before any RETURNING rows are yielded to the caller.
    if !result_columns.is_empty() {
        ctx.returning_buffer = Some(ReturningBufferCtx::open(
            program,
            &btree_table.name.key(),
            &result_columns,
            &table_references,
        )?);
    }

    if resolver
        .catalog
        .dialect
        .upsert_rejects_row_written_by_same_statement()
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

    init_source_emission(
        program,
        &table,
        connection,
        &mut ctx,
        resolver,
        &mut values,
        body,
        &columns,
        &table_references,
        namespace,
        &scope,
    )?;
    let has_upsert = !upsert_actions.is_empty();

    // Set up the program to return result columns if RETURNING is specified
    if !result_columns.is_empty() {
        program.result_columns.clone_from(&result_columns);
    }
    let insertion = build_insertion(
        program,
        &table,
        &columns,
        ctx.num_values,
        resolver.catalog.dialect.generates_integer_primary_keys(),
    )?;

    let relevant_before_triggers = get_triggers_including_temp(
        resolver,
        namespace,
        TriggerEvent::Insert,
        TriggerTime::Before,
        None,
        &btree_table,
        connection,
    );
    // NEW is the row itself (see emit_row_for_before_triggers), so a BEFORE trigger that
    // assigns to NEW writes the registers of these columns.
    let assigned_columns = columns_modified_by_triggers(
        &relevant_before_triggers,
        &btree_table,
        resolver.catalog.dialect.as_ref(),
    )?;
    translate_rows_and_open_tables(
        program,
        resolver,
        &insertion,
        &ctx,
        &values,
        inserting_multiple_rows,
        &assigned_columns,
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
    //   3. NOT NULL, conversion to the column types, generated columns
    //   4. CHECK, uniqueness, foreign keys
    //   5. MakeRecord, Insert, AFTER triggers
    let has_before_triggers = !relevant_before_triggers.is_empty();
    let value_sources = match ctx.table.is_strict {
        true => insert_value_sources(&insertion, &ctx.value_sources, resolver)?,
        false => Vec::new(),
    };
    if has_before_triggers {
        let new_key_reg =
            emit_new_rowid_for_before_triggers(program, &insertion, has_user_provided_rowid);
        // SQLite gives the BEFORE triggers a converted copy of the row. Here the triggers read
        // the registers of the row itself, so the row is converted here, after the check of the
        // rowid as in SQLite, and step 3 does not convert it again. Without BEFORE triggers,
        // step 3 converts it after the first NOT NULL checks.
        emit_input_conversion(
            program,
            resolver,
            ctx.table,
            insertion.first_col_register(),
            &ctx.table.column_layout()?,
            StatementValues::of_insert(program),
            &value_sources,
        )?;
        emit_stored_values(
            program,
            resolver,
            ctx.table,
            insertion.first_col_register(),
            &ctx.table.column_layout()?,
            StatementValues::of_insert(program),
        )?;
        let new_registers =
            emit_row_for_before_triggers(program, resolver, &insertion, &btree_table, new_key_reg)?;
        emit_generated_column_type_check(
            program,
            resolver,
            ctx.table,
            insertion.first_col_register(),
        )?;
        // Determine the conflict resolution to propagate to triggers:
        // 1. If there's already an override from UPSERT DO UPDATE context, use it (forces ABORT)
        // 2. If the INSERT uses an explicit ON CONFLICT clause, propagate it to
        //    trigger statements (per SQLite semantics, the outer statement's
        //    conflict resolution overrides the trigger body's)
        // 3. Otherwise, don't override (use statement's own conflict resolution)
        let trigger_ctx = TriggerContext::new(
            btree_table.clone(),
            Some(new_registers),
            None, // No OLD for INSERT
        );
        let trigger_ctx = match program
            .trigger_conflict_override
            .or(ctx.statement_on_conflict)
        {
            Some(override_conflict) => trigger_ctx.with_override_conflict(override_conflict),
            None => trigger_ctx,
        };
        for trigger in relevant_before_triggers {
            fire_trigger(
                program,
                resolver,
                trigger,
                &trigger_ctx,
                connection,
                namespace,
                ctx.loop_labels.row_done,
            )?;
        }
    }

    // The inserted values are the user's values until ENCODE runs below.
    let dml_ctx = DmlColumnContext::from_column_reg_mapping(
        insertion.row_registers(),
        None,
        DmlRowForm::UserFacing,
    );

    if has_user_provided_rowid {
        emit_check_for_user_provided_rowid(program, &insertion, &ctx);
    }

    program.preassign_label_to_next_insn(ctx.key_labels.key_generation);

    if ctx.table.has_rowid
        && (insertion.generates_integer_primary_keys
            || !matches!(insertion.key, InsertionKey::RowidAlias(_)))
    {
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
    // SQLite checks NOT NULL before the STRICT types, unless the table has generated columns:
    // then the row is type checked first, before computing the generated columns. With BEFORE
    // triggers, the row was converted before the triggers, so NOT NULL comes after the
    // conversion too, as in SQLite. Columns with a custom type are always checked for NOT NULL
    // after encoding, because their NOT NULL check looks at the decoded value.
    //TODO building the type-check table is expensive, we should cache it somehow.
    let maybe_type_check_table = ctx
        .table
        .is_strict
        .then(|| BTreeTable::type_check_table_ref(ctx.table, resolver.schema(), None));
    let has_custom_type = |column: &Column| {
        resolver
            .schema()
            .column_has_custom_type(column, ctx.table.is_strict)
    };
    let types_checked_first = insertion.has_generated_columns()
        || has_before_triggers
        || resolver.catalog.dialect.converts_values_before_not_null();
    if !types_checked_first {
        emit_notnulls(program, &ctx, &insertion, resolver, false, |column| {
            !column.is_generated() && !has_custom_type(column)
        })?;
    }
    if !has_before_triggers {
        emit_input_conversion(
            program,
            resolver,
            ctx.table,
            insertion.first_col_register(),
            &ctx.table.column_layout()?,
            StatementValues::of_insert(program),
            &value_sources,
        )?;
    }
    if let Some(type_check_table) = &maybe_type_check_table {
        if !program.flags.writes_stored_values() {
            // Encode values for columns with custom types.
            emit_custom_type_encode(program, resolver, &insertion, &ctx.table.name.key())?;
        }

        // Post-encode TypeCheck: validate that encode produced the correct storage type (BASE).
        // We don't check generated columns in this initial pass because their dependencies could
        // still be REPLACEd.
        program.emit_insn(Insn::TypeCheck {
            start_reg: insertion.first_col_register(),
            count: insertion.num_non_virtual_cols,
            check_generated: false,
            table_reference: Arc::clone(type_check_table),
        });
    }
    emit_notnulls(program, &ctx, &insertion, resolver, true, |column| {
        !column.is_generated() && (types_checked_first || has_custom_type(column))
    })?;

    if insertion.has_generated_columns() {
        compute_generated_columns(
            program,
            &ctx.table.columns_topo_sort()?,
            &dml_ctx.with_form(DmlRowForm::Stored),
            resolver,
            &btree_table,
        )?;

        if let Some(type_check_table) = maybe_type_check_table {
            program.emit_insn(Insn::TypeCheck {
                start_reg: insertion.first_col_register(),
                count: ctx.table.columns().len(),
                //TODO here we could eventually type-check only virtual columns and the stored
                // columns that have NOT NULL REPLACE.
                check_generated: true,
                table_reference: type_check_table,
            });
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

    // Evaluate CHECK constraints after NOT NULL default substitution and before index mutations.
    let check_halt_on_error = program.constraint_halt_on_error(ctx.on_conflict);
    emit_check_constraints(
        program,
        &ctx.table.check_constraints,
        resolver,
        ctx.table,
        insertion.key_register(),
        insertion.row_registers(),
        connection,
        ctx.on_conflict,
        check_halt_on_error,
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
    for cm in &insertion.col_mappings {
        let register_column =
            RegisterColumn::table_column(cm.column, ctx.table.is_strict, resolver.schema());
        resolver
            .register_columns
            .insert(cm.register, register_column);
    }
    resolver
        .register_columns
        .insert(insertion.key_register(), RegisterColumn::rowid());

    emit_preflight_constraint_checks(
        program,
        &mut ctx,
        resolver,
        &insertion,
        &constraints,
        &mut preflight_ctx,
    )?;

    // Create and insert the record
    emit_make_record(
        program,
        insertion.col_mappings.iter().map(|m| m.column),
        insertion.base_reg,
        insertion.record_register(),
    );

    // The AFTER INSERT triggers fire after the row is written, but the foreign
    // key checks below need to know whether there are any.
    let relevant_after_triggers = get_triggers_including_temp(
        resolver,
        namespace,
        TriggerEvent::Insert,
        TriggerTime::After,
        None,
        &btree_table,
        connection,
    );
    let has_after_triggers = !relevant_after_triggers.is_empty();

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

    emit_commit_phase(program, resolver, &insertion, &ctx)?;

    resolver.register_columns.clear();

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
        table_name: btree_table.name.key(),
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
        // Build raw NEW registers for AFTER triggers. Values are encoded at this point;
        // fire_trigger will decode them via decode_trigger_registers.
        let new_registers_after: Vec<usize> = insertion
            .row_registers()
            .map(|(_, reg)| reg)
            .chain(std::iter::once(insertion.key_register()))
            .collect();
        // Determine the conflict resolution to propagate to AFTER triggers (same logic as BEFORE)
        let trigger_ctx_after =
            TriggerContext::new(btree_table.clone(), Some(new_registers_after), None);
        let trigger_ctx_after = match program
            .trigger_conflict_override
            .or(ctx.statement_on_conflict)
        {
            Some(override_conflict) => trigger_ctx_after.with_override_conflict(override_conflict),
            None => trigger_ctx_after,
        };
        // RAISE(IGNORE) in an AFTER trigger should only abort the trigger body,
        // not skip post-row work (FK counters, autoincrement, CDC).
        // Use a label that falls through to the next instruction after the trigger loop.
        let after_trigger_done = program.allocate_label();
        for trigger in relevant_after_triggers {
            fire_trigger(
                program,
                resolver,
                trigger,
                &trigger_ctx_after,
                connection,
                namespace,
                after_trigger_done,
            )?;
        }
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
            m.column.notnull()
                && (!insertion.generates_integer_primary_keys || !m.column.is_rowid_alias())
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
        // emit_stored_values made the given values stored values, so the
        // generated columns are computed in the stored form too, as in UPDATE
        // and ON CONFLICT DO UPDATE.
        let dml_ctx = DmlColumnContext::from_column_reg_mapping(
            insertion
                .col_mappings
                .iter()
                .map(|mapping| mapping.column)
                .zip(new_registers.iter().copied()),
            None,
            DmlRowForm::Stored,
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

/// Emits the RETURNING subqueries of an INSERT against the row whose column
/// values start at `reg_columns_start` and whose rowid is in `rowid_reg`.
pub(crate) fn emit_returning_subqueries(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    table_references: &TableReferences,
    returning_subqueries: &mut [NonFromClauseSubquery],
    reg_columns_start: usize,
    rowid_reg: usize,
    layout: &ColumnLayout,
) -> Result<()> {
    let target_table = table_references
        .joined_tables()
        .first()
        .expect("INSERT RETURNING target table must exist");
    let cache_state = seed_returning_row_image_in_cache(
        table_references,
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

pub(crate) fn emit_remember_written_rowid(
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
        table_name: ctx.table.name.key(),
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
                    if crate::schema::ident::same(resolver.schema().ident_rules(), normalize_ident(resolver.schema().ident_rules(), tbl_name.as_str()), table_name))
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
/// Returns Some(label) if there was a WHERE clause (label should be resolved after the guarded code),
/// or None if there was no WHERE clause.
fn emit_partial_index_check(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    index: &Index,
    insertion: &Insertion,
    table: &Arc<BTreeTable>,
) -> Result<Option<BranchOffset>> {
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
    Ok(Some(skip_label))
}

// COMMIT PHASE: no preflight jumps happened; emit the actual index writes now
// We re-check partial-index predicates against the NEW image, produce packed records,
// and insert into all applicable indexes, we do not re-probe uniqueness here, as preflight
// already guaranteed non-conflict.
fn emit_commit_phase(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    insertion: &Insertion,
    ctx: &InsertEmitCtx,
) -> Result<()> {
    for (index, idx_cursor_id) in &ctx.idx_cursors {
        // Re-evaluate partial predicate on the would-be inserted image
        let commit_skip_label =
            emit_partial_index_check(program, resolver, index, insertion, ctx.table)?;

        let num_cols = index.columns.len();
        let idx_start_reg = program.alloc_registers(num_cols + 1);

        // Build [key cols..., rowid] from insertion registers
        for i in 0..index.columns.len() {
            emit_index_column_value_for_insert(
                program,
                resolver,
                insertion,
                ctx.table,
                index,
                i,
                idx_start_reg + i,
            )?;
        }
        program.emit_insn(Insn::Copy {
            src_reg: insertion.key_register(),
            dst_reg: idx_start_reg + num_cols,
            extra_amount: 0,
        });

        let record_reg = program.alloc_register();
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(idx_start_reg),
            count: to_u32(num_cols + 1),
            dest_reg: to_u32(record_reg),
            index_name: Some(index.name.as_str().to_string()),
            affinity_str: None,
        });
        program.emit_insn(Insn::IdxInsert {
            cursor_id: *idx_cursor_id,
            record_reg,
            unpacked_start: Some(idx_start_reg),
            unpacked_count: Some((num_cols + 1) as u32),
            flags: IdxInsertFlags::new().nchange(true),
        });

        if let Some(lbl) = commit_skip_label {
            program.preassign_label_to_next_insn(lbl);
        }
    }
    Ok(())
}

/// `assigned_columns` are the columns that a BEFORE trigger of the statement assigns to.
#[turso_macros::trace_stack]
fn translate_rows_and_open_tables(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    insertion: &Insertion,
    ctx: &InsertEmitCtx,
    values: &[Box<Expr>],
    inserting_multiple_rows: bool,
    assigned_columns: &ColumnMask,
) -> Result<()> {
    if inserting_multiple_rows {
        let select_result_start_reg = program
            .reg_result_cols_start
            .unwrap_or_else(|| ctx.yield_reg_opt.unwrap() + 1);
        translate_rows_multiple(
            program,
            insertion,
            select_result_start_reg,
            resolver,
            &ctx.temp_table_ctx,
            ctx.table.is_strict,
            assigned_columns,
        )?;
    } else {
        // Single row - populate registers directly
        program.emit_insn(Insn::OpenWrite {
            cursor_id: ctx.cursor_id,
            root_page: RegisterOrLiteral::Literal(ctx.table.root_page),
            db: ctx.namespace.database_id,
        });

        translate_rows_single(
            program,
            values,
            insertion,
            resolver,
            ctx.table.is_strict,
            assigned_columns,
        )?;
    }

    // Open all the index btrees for writing
    for (index, cursor_id) in ctx.idx_cursors.iter() {
        program.emit_insn(Insn::OpenWrite {
            cursor_id: *cursor_id,
            root_page: index.root_page.into(),
            db: ctx.namespace.database_id,
        });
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
        }
        let r_max = program.alloc_register();

        let dummy_reg = program.alloc_register();

        program.emit_insn(Insn::NewRowid {
            cursor: ctx.cursor_id,
            rowid_reg: dummy_reg,
            prev_largest_reg: r_max,
        });

        program.emit_insn(Insn::Copy {
            src_reg: meta.r_seq,
            dst_reg: insertion.key_register(),
            extra_amount: 0,
        });
        program.emit_insn(Insn::MemMax {
            dest_reg: insertion.key_register(),
            src_reg: meta.r_max_rowid,
        });
        program.emit_insn(Insn::MemMax {
            dest_reg: insertion.key_register(),
            src_reg: r_max,
        });

        let no_overflow_label = program.allocate_label();
        let max_i64_reg = program.alloc_register();
        program.emit_insn(Insn::Integer {
            dest: max_i64_reg,
            value: i64::MAX,
        });
        program.emit_insn(Insn::Ne {
            lhs: insertion.key_register(),
            rhs: max_i64_reg,
            target_pc: no_overflow_label,
            flags: Default::default(),
            collation: CollationSeq::for_internal_values(),
        });

        program.emit_insn(Insn::Halt {
            constraint_info: None,
            err_code: crate::error::SQLITE_FULL,
            description: "database or disk is full".to_string(),
            on_error: None,
            description_reg: None,
        });

        program.preassign_label_to_next_insn(no_overflow_label);

        program.emit_insn(Insn::AddImm {
            register: insertion.key_register(),
            value: 1,
        });
        program.emit_insn(Insn::Copy {
            src_reg: insertion.key_register(),
            dst_reg: meta.r_max_rowid,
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
                sets.as_slice(),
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

    let col0_name = seq_table.columns()[0].name.as_deref();
    let col1_name = seq_table.columns()[1].name.as_deref();
    if !matches!(col0_name, Some(name) if name.eq_ignore_ascii_case("name"))
        || !matches!(col1_name, Some(name) if name.eq_ignore_ascii_case("seq"))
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
    for (column_index, column_mapping) in insertion
        .col_mappings
        .iter()
        .enumerate()
        .filter(|(_, m)| m.column.notnull() && include_column(m.column))
    {
        let is_key = column_mapping.column.is_rowid_alias();
        if is_key && insertion.generates_integer_primary_keys {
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

                if row_is_encoded && ctx.table.is_strict {
                    // The input conversion, its type check and ENCODE
                    // already ran on the original (NULL) value, so the
                    // default must go through them here, as a value that the
                    // statement gives does.
                    crate::translate::expr::emit_encoded_default(
                        program,
                        column_mapping.column,
                        default_expr,
                        &ctx.table.name.key(),
                        crate::translate::expr::DefaultTarget::Row {
                            table: ctx.table,
                            start_reg: insertion.first_col_register(),
                            column_index,
                        },
                        resolver,
                    )?;
                } else {
                    translate_expr_no_constant_opt(
                        program,
                        None,
                        default_expr,
                        column_mapping.register,
                        resolver,
                        NoConstantOptReason::RegisterReuse,
                    )?;
                }

                // The statement-level Affinity insn already ran on the
                // original (NULL) value, so the substituted default needs the
                // column affinity applied here or index keys copied from this
                // register keep the default's literal type (e.g. text '5' for
                // an INT column) while MakeRecord converts the table row.
                let affinity = column_mapping.column.affinity();
                if !ctx.table.is_strict && affinity != Affinity::Blob {
                    program.emit_insn(Insn::Affinity {
                        start_reg: column_mapping.register,
                        count: NonZeroUsize::MIN,
                        affinities: affinity.aff_mask().to_string(),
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
            let all_regs: Vec<usize> = insertion
                .row_registers()
                .filter(|(column, _)| !column.is_virtual_generated())
                .map(|(_, reg)| reg)
                .collect();
            let all_names: Vec<String> = insertion
                .col_mappings
                .iter()
                .filter(|m| !m.column.is_virtual_generated())
                .filter_map(|m| m.column.name.clone())
                .collect();
            let col_name = column_mapping
                .column
                .name
                .as_deref()
                .unwrap_or("")
                .to_string();
            let mut constraint_info = ConstraintInfo {
                kind: crate::ConstraintKind::NotNull,
                constraint_name: None,
                index_name: None,
                table_name: ctx.table.name.as_str().to_string(),
                column_names: vec![col_name],
                violation_regs: all_regs,
                row_col_names: all_names,
                foreign_key: None,
            };
            // HaltIfNull runs for every row, so jump over the decode of the
            // reported row unless the value is NULL.
            let value_not_null = program.allocate_label();
            let table_has_custom_type = ctx.table.columns().iter().any(|column| {
                resolver
                    .schema()
                    .column_has_custom_type(column, ctx.table.is_strict)
            });
            if row_is_encoded
                && table_has_custom_type
                && resolver.catalog.dialect.constraint_errors_show_values()
            {
                program.emit_insn(Insn::NotNull {
                    reg: check_reg,
                    target_pc: value_not_null,
                });
                emit_constraint_values_output(program, resolver, ctx.table, &mut constraint_info)?;
            }
            program.emit_insn(Insn::HaltIfNull {
                constraint_info: Some(Box::new(constraint_info)),
                target_reg: check_reg,
                err_code: SQLITE_CONSTRAINT_NOTNULL,
                description: {
                    let mut description = String::with_capacity(
                        ctx.table.name.as_str().len()
                            + column_mapping
                                .column
                                .name
                                .as_ref()
                                .expect("Column name must be present")
                                .len()
                            + 2,
                    );
                    description.push_str(ctx.table.name.as_str());
                    description.push('.');
                    description.push_str(
                        column_mapping
                            .column
                            .name
                            .as_ref()
                            .expect("Column name must be present"),
                    );
                    description
                },
                on_error: program.constraint_halt_on_error(effective),
            });
            program.preassign_label_to_next_insn(value_not_null);
        }
    }
    Ok(())
}

/// Checks the privileges an INSERT needs besides INSERT, as in PostgreSQL:
/// UPDATE for ON CONFLICT DO UPDATE, and SELECT when `reads_columns` says
/// that RETURNING reads the table's columns, ON CONFLICT names the columns
/// that conflict, or DO UPDATE reads the row that conflicts.
fn check_upsert_privileges(
    table_references: &TableReferences,
    upsert_actions: &[(ResolvedUpsertTarget, BranchOffset, Box<Upsert>)],
    reads_columns: bool,
    resolver: &Resolver,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    let updates = upsert_actions
        .iter()
        .any(|(_, _, upsert)| matches!(upsert.do_clause, ast::UpsertDo::Set { .. }));
    if !updates && !reads_columns {
        return Ok(());
    }
    let target = &table_references.joined_tables()[0];
    let name = target.table.legacy_name_ref();
    let object = || Object::Table(name.to_string());
    if updates {
        roles::check_privilege(
            resolver,
            connection,
            target.namespace,
            &name,
            ast::Privilege::Update,
            object,
        )?;
    }
    if reads_columns {
        roles::check_privilege(
            resolver,
            connection,
            target.namespace,
            &name,
            ast::Privilege::Select,
            object,
        )?;
    }
    Ok(())
}

struct BoundInsertResult {
    #[allow(clippy::vec_box)]
    values: Vec<Box<Expr>>,
    upsert_actions: Vec<(ResolvedUpsertTarget, BranchOffset, Box<Upsert>)>,
    inserting_multiple_rows: bool,
}

/// Check if an expression contains a subquery (Subquery, InSelect, or Exists).
/// This is used to detect when single-row VALUES should be routed through the
/// multi-row path which has proper subquery handling.
pub(crate) fn expr_contains_subquery(expr: &Expr) -> bool {
    let mut found_subquery = false;
    let _ = walk_expr(expr, &mut |e| {
        if matches!(
            e,
            Expr::Subquery(_) | Expr::InSelect { .. } | Expr::Exists(_)
        ) {
            found_subquery = true;
            return Ok(WalkControl::SkipChildren);
        }
        Ok(WalkControl::Continue)
    });
    found_subquery
}

/// Returns an error if the INSERT writes a value other than DEFAULT to a column
/// that takes only DEFAULT. See [Column::ensure_insert_value_allowed].
fn ensure_insert_values_allowed(
    table: &Table,
    columns: &[ast::Name],
    body: &InsertBody,
    override_identity: bool,
) -> Result<()> {
    if table.columns().iter().all(|column| {
        column
            .ensure_insert_value_allowed(override_identity)
            .is_ok()
    }) {
        return Ok(());
    }
    let InsertBody::Select(select, _) = body else {
        return Ok(());
    };
    // build_insertion reports a name in the column list that is not a column. Check
    // only the columns in front of the first such name, so that the error is for the
    // first wrong column of the list, as in SQLite.
    let checked_count = columns
        .iter()
        .position(|name| {
            let name = normalize_ident(name.as_str());
            table.get_column_by_name(&name).is_none()
                && !ROWID_STRS.iter().any(|s| s.eq_ignore_ascii_case(&name))
        })
        .unwrap_or(usize::MAX);
    let selects = std::iter::once(&select.body.select).chain(
        select
            .body
            .compounds
            .iter()
            .map(|compound| &compound.select),
    );
    for one_select in selects {
        match one_select {
            OneSelect::Values(rows) => {
                for row in rows {
                    for (position, value) in row.iter().enumerate().take(checked_count) {
                        if !matches!(value.as_ref(), Expr::Default) {
                            ensure_value_allowed_at(table, columns, position, override_identity)?;
                        }
                    }
                }
            }
            OneSelect::Select { .. } => {
                let value_count = if columns.is_empty() {
                    table.columns().len()
                } else {
                    columns.len()
                };
                for position in 0..value_count.min(checked_count) {
                    ensure_value_allowed_at(table, columns, position, override_identity)?;
                }
            }
        }
    }
    Ok(())
}

fn ensure_value_allowed_at(
    table: &Table,
    columns: &[ast::Name],
    position: usize,
    override_identity: bool,
) -> Result<()> {
    match insert_target_column(table, columns, position) {
        Some(column) => column.ensure_insert_value_allowed(override_identity),
        None => Ok(()),
    }
}

/// Resolve `Expr::Default` in a VALUES row by replacing it with the column's
/// default expression from the schema.
fn resolve_defaults_in_row(
    row: &mut [Box<Expr>],
    table: &Table,
    columns: &[ast::Name],
    resolver: &Resolver,
) -> Result<()> {
    let is_strict = table.is_strict();
    for (i, expr) in row.iter_mut().enumerate() {
        if !matches!(expr.as_ref(), Expr::Default) {
            continue;
        }
        *expr = match insert_target_column(table, columns, i) {
            Some(col) => {
                let mut default = written_default_expr(col, is_strict, resolver);
                name_objects_of_definition(&mut default, resolver)?;
                default
            }
            None => Box::new(ast::Expr::Literal(ast::Literal::Null)),
        };
    }
    Ok(())
}

/// Writes the names in `default`, a DEFAULT as written, so that binding it
/// with the row of the statement does not check USAGE on the namespaces of
/// the objects it names: a call of an SQL function becomes the body of the
/// function, and a call of a sequence names it by the name it is stored under
/// and is marked as the call of a column default, which needs no USAGE.
/// PostgreSQL keeps the objects that a DEFAULT names, so a statement that
/// writes the DEFAULT needs no USAGE on their namespaces.
fn name_objects_of_definition(default: &mut Expr, resolver: &Resolver) -> Result<()> {
    walk_expr_mut(default, &mut |expr| {
        if let Some((namespace, sequence)) = sequence_called_by(expr, resolver) {
            let stored_name = resolver.mangle_name(namespace, &sequence);
            let text = resolver
                .schema()
                .ident_rules()
                .text_of_names(&[&stored_name]);
            if let Expr::FunctionCall {
                args, schema_expr, ..
            } = expr
            {
                args[0] = Box::new(Expr::Literal(ast::Literal::String(format!(
                    "'{}'",
                    text.replace('\'', "''")
                ))));
                *schema_expr = ast::SchemaExprCall(Some(ast::SchemaExprKind::ColumnDefault));
            }
            return Ok(WalkControl::Continue);
        }
        let Expr::FunctionCall {
            name,
            distinctness,
            args,
            order_by,
            within_group,
            filter_over,
            ..
        } = &*expr
        else {
            return Ok(WalkControl::Continue);
        };
        let clauses = AggregateClauses::new(distinctness, order_by, within_group, filter_over);
        let inlined = resolver.catalog.inline_function_call(
            name.as_str(),
            args,
            clauses,
            0,
            WrittenCall::InDefinition,
        )?;
        if let Some(inlined) = inlined {
            *expr = Expr::Parenthesized(vec![Box::new(inlined)]);
            return Ok(WalkControl::SkipChildren);
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(())
}

/// The column that the value at `position` of an INSERT row is written to.
fn insert_target_column<'a>(
    table: &'a Table,
    columns: &[ast::Name],
    position: usize,
) -> Option<&'a Column> {
    if columns.is_empty() {
        return table
            .columns()
            .iter()
            .filter(|c| !c.hidden() && !c.is_generated())
            .nth(position);
    }
    columns.get(position).and_then(|name| {
        let name = table.ident_rules().key(name.as_str());
        table.get_column_by_name(&name).map(|(_, col)| col)
    })
}

/// The value a column takes when a statement writes DEFAULT to it, for a
/// statement that has bound its expressions already. The expression is the
/// bound DEFAULT of the schema, so it is not bound again.
pub(crate) fn column_default_expr(
    column: &Column,
    is_strict: bool,
    resolver: &Resolver,
) -> Result<Box<Expr>> {
    Ok(Box::new(
        bound_column_default(column, is_strict, resolver)?
            .map_or(Expr::Literal(ast::Literal::Null), Cow::into_owned),
    ))
}

/// The value that a column takes when a statement writes DEFAULT to it, for a
/// statement that binds its expressions later: the DEFAULT as written, which
/// the statement binds as it binds the rest of its row.
fn written_default_expr(column: &Column, is_strict: bool, resolver: &Resolver) -> Box<Expr> {
    let default = column.default.as_deref().cloned().or_else(|| {
        let resolved = resolver
            .schema()
            .resolve_type(&column.ty_str, is_strict)
            .ok()??;
        resolved.default_expr().cloned()
    });
    Box::new(default.unwrap_or(Expr::Literal(ast::Literal::Null)))
}

/// The bound DEFAULT that a statement stores in `column`: the one of the
/// column, else the one of its type or domain. None when it has neither.
fn bound_column_default<'a>(
    column: &'a Column,
    is_strict: bool,
    resolver: &Resolver,
) -> Result<Option<Cow<'a, Expr>>> {
    if let Some(default) = column.bound_default() {
        return Ok(Some(Cow::Borrowed(default)));
    }
    let Some(resolved) = resolver.schema().resolve_type(&column.ty_str, is_strict)? else {
        return Ok(None);
    };
    let Some(default) = resolved.default_expr() else {
        return Ok(None);
    };
    let mut default = default.clone();
    crate::translate::expr::bind_column_default(&mut default, false, resolver)?;
    Ok(Some(Cow::Owned(default)))
}

#[expect(clippy::too_many_arguments)]
#[turso_macros::trace_stack]
fn bind_insert(
    program: &mut ProgramBuilder,
    connection: &Arc<crate::Connection>,
    resolver: &Resolver,
    scope: &BindScope,
    table: &Table,
    columns: &[ast::Name],
    body: &mut InsertBody,
    on_conflict: ResolveType,
    namespace: NamespaceRef,
    alias: Option<&ast::Name>,
) -> Result<BoundInsertResult> {
    let mut values: Vec<Box<Expr>> = vec![];
    let mut upsert: Option<Box<Upsert>> = None;
    let mut upsert_actions: Vec<(ResolvedUpsertTarget, BranchOffset, Box<Upsert>)> = Vec::new();
    let mut inserting_multiple_rows = false;
    match body {
        InsertBody::DefaultValues => {
            // Generate default values for the table.
            // Check column-level default first, then type-level default.
            let is_strict = table.is_strict();
            values = table
                .columns()
                .iter()
                .filter(|c| !c.hidden() && !c.is_generated())
                .map(|c| column_default_expr(c, is_strict, resolver))
                .collect::<Result<_>>()?;
        }
        InsertBody::Select(select, upsert_opt) => {
            // Resolve Expr::Default in all VALUES rows before any compilation.
            if let OneSelect::Values(values_expr) = &mut select.body.select {
                for row in values_expr.iter_mut() {
                    resolve_defaults_in_row(row, table, columns, resolver)?;
                }
            }
            for compound in select.body.compounds.iter_mut() {
                if let OneSelect::Values(values_expr) = &mut compound.select {
                    for row in values_expr.iter_mut() {
                        resolve_defaults_in_row(row, table, columns, resolver)?;
                    }
                }
            }
            if select.body.compounds.is_empty() {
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
                            for expr in values_expr.iter_mut().flat_map(|v| v.iter_mut()) {
                                bind_and_rewrite_expr(expr, Some(&mut no_tables), scope, resolver)?;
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
    program.set_resolve_type(on_conflict);
    while let Some(mut upsert_opt) = upsert.take() {
        let next = upsert_opt.next.take();
        upsert_actions.push((
            // resolve the constrained target for UPSERT in the chain
            resolve_upsert_target(
                program,
                connection,
                resolver,
                scope,
                namespace,
                table,
                alias,
                &upsert_opt,
            )?,
            program.allocate_label(),
            upsert_opt,
        ));
        upsert = next;
    }
    Ok(BoundInsertResult {
        values,
        upsert_actions,
        inserting_multiple_rows,
    })
}

/// Depending on the InsertBody, we begin to initialize the source of the insert values
/// into registers using the following methods:
///
/// Values with a single row, expressions are directly evaluated into registers, so nothing
/// is emitted here, we simply allocate the cursor ID and store the arity.
///
/// Values with multiple rows, we use a coroutine to yield each row into registers directly.
///
/// Select, we use a coroutine to yield each row from the SELECT into registers,
/// materializing into a temporary table if the target table is also read by the SELECT.
///
/// For DefaultValues, we allocate the cursor and extend the empty values vector with either the
/// default expressions registered for the columns, or NULLs, so they can be translated into
/// registers later.
#[expect(clippy::too_many_arguments)]
#[allow(clippy::vec_box)]
#[turso_macros::trace_stack]
fn init_source_emission<'a>(
    program: &mut ProgramBuilder,
    table: &Table,
    connection: &Arc<Connection>,
    ctx: &mut InsertEmitCtx<'a>,
    resolver: &Resolver,
    values: &mut Vec<Box<Expr>>,
    body: InsertBody,
    columns: &[ast::Name],
    table_references: &TableReferences,
    namespace: NamespaceRef,
    scope: &BindScope,
) -> Result<()> {
    // Check if INSERT triggers exist - if so, we need to use ephemeral table for VALUES with more than one row
    let has_insert_triggers = has_triggers_including_temp(
        resolver,
        namespace,
        TriggerEvent::Insert,
        None,
        ctx.table.as_ref(),
        connection,
    );

    let (num_values, cursor_id) = match body {
        InsertBody::Select(select, _) => {
            // Simple common case of INSERT INTO <table> VALUES (...) without compounds.
            // Note: values.is_empty() check ensures we use the multi-row path when
            // single-row VALUES contains subqueries (values extraction was skipped).
            if !values.is_empty()
                && select.body.compounds.is_empty()
                && matches!(&select.body.select, OneSelect::Values(values) if values.len() <= 1)
            {
                (
                    values.len(),
                    program.alloc_cursor_id_keyed(
                        CursorKey::table(table_references.joined_tables()[0].internal_id),
                        CursorType::BTreeTable(ctx.table.clone()),
                    ),
                )
            } else {
                // Multiple rows - use coroutine for value population
                let value_columns: Vec<Option<&Column>> =
                    match ctx.table.is_strict && !program.flags.writes_stored_values() {
                        true => {
                            let value_count = match columns.is_empty() {
                                true => table
                                    .columns()
                                    .iter()
                                    .filter(|c| !c.hidden() && !c.is_generated())
                                    .count(),
                                false => columns.len(),
                            };
                            (0..value_count)
                                .map(|position| insert_target_column(table, columns, position))
                                .collect()
                        }
                        false => Vec::new(),
                    };
                let (yield_reg, num_result_cols, value_sources) = emit_insert_select_coroutine(
                    program,
                    select,
                    ctx.halt_label,
                    resolver,
                    connection,
                    &value_columns,
                    scope,
                )?;
                ctx.value_sources = value_sources;
                let cursor_id = program.alloc_cursor_id_keyed(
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
                    let temp_table = insert_select_temp_table(table, columns, num_result_cols)?;
                    ctx.temp_table_ctx = Some(emit_insert_select_into_temp_table(
                        program,
                        temp_table,
                        yield_reg,
                        num_result_cols,
                    ));

                    program.emit_insn(Insn::OpenWrite {
                        cursor_id,
                        root_page: RegisterOrLiteral::Literal(ctx.table.root_page),
                        db: ctx.namespace.database_id,
                    });
                } else {
                    program.emit_insn(Insn::OpenWrite {
                        cursor_id,
                        root_page: RegisterOrLiteral::Literal(ctx.table.root_page),
                        db: ctx.namespace.database_id,
                    });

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

                ctx.yield_reg_opt = Some(yield_reg);
                (num_result_cols, cursor_id)
            }
        }
        InsertBody::DefaultValues => {
            let storable_columns: Vec<_> = table
                .columns()
                .iter()
                .filter(|c| !c.is_generated())
                .collect();
            let num_values = storable_columns.len();
            let is_strict = table.is_strict();
            for column in &storable_columns {
                values.push(column_default_expr(column, is_strict, resolver)?);
            }
            (
                num_values,
                program.alloc_cursor_id_keyed(
                    CursorKey::table(table_references.joined_tables()[0].internal_id),
                    CursorType::BTreeTable(ctx.table.clone()),
                ),
            )
        }
    };
    ctx.num_values = num_values;
    ctx.cursor_id = cursor_id;
    if ctx.yield_reg_opt.is_none() {
        let env = crate::translate::expr::expr_type::TypeEnv::new(None, resolver);
        ctx.value_sources = values
            .iter()
            .map(|value| {
                crate::translate::expr::expr_type::cast_source_of(value, &env, resolver.schema())
            })
            .collect();
    }
    Ok(())
}

#[derive(Clone, Copy)]
pub struct AutoincMeta {
    seq_cursor_id: usize,
    r_seq: usize,
    r_seq_rowid: usize,
    /// The table name as CREATE TABLE wrote it, or the name that the row of
    /// sqlite_sequence has, when the statement has read the row.
    table_name_reg: usize,
    /// The normalized table name, when it differs from the name as written.
    normalized_table_name_reg: Option<usize>,
    r_max_rowid: usize,
    /// A trigger inserts into this table. Such an INSERT runs as its own
    /// program and moves sqlite_sequence on disk, so this statement has to
    /// read sqlite_sequence again before using it.
    trigger_inserts_into_table: bool,
}

pub static ROWID_COLUMN: std::sync::LazyLock<Column> = std::sync::LazyLock::new(|| {
    Column::new(
        None,          // name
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
pub struct Insertion<'a> {
    /// The integer key ("rowid") provided to the VDBE.
    key: InsertionKey<'a>,
    /// Whether a NULL or missing `INTEGER PRIMARY KEY` gets a generated rowid.
    generates_integer_primary_keys: bool,
    /// The column values that will be fed to the MakeRecord instruction to insert the row.
    /// If the table has a rowid alias column, it will also be included in this record,
    /// but a NULL will be stored for it.
    col_mappings: Vec<ColMapping<'a>>,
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
    pub fn key_register(&self) -> usize {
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

    pub fn first_col_register(&self) -> usize {
        self.base_reg
    }

    /// Return the register that contains the record built using the MakeRecord instruction.
    pub fn record_register(&self) -> usize {
        self.record_reg
    }

    fn has_generated_columns(&self) -> bool {
        self.col_mappings.iter().any(|m| m.column.is_generated())
    }

    /// Returns the column mapping for a given column name.
    pub fn get_col_mapping_by_name(
        &self,
        rules: &dyn crate::schema::ident::IdentRules,
        name: &str,
    ) -> Option<&ColMapping<'a>> {
        if let InsertionKey::RowidAlias(mapping) = &self.key {
            // If the key is a rowid alias, a NULL is emitted as the column value,
            // so we need to return the key mapping instead so that the non-NULL rowid is used
            // for the index insert.
            if mapping
                .column
                .name
                .as_ref()
                .is_some_and(|n| crate::schema::ident::same(rules, n, name))
            {
                return Some(mapping);
            }
        }
        self.col_mappings.iter().find(|col| {
            col.column
                .name
                .as_ref()
                .is_some_and(|n| crate::schema::ident::same(rules, n, name))
        })
    }
}

#[derive(Debug)]
enum InsertionKey<'a> {
    /// Rowid is not provided by user and will be autogenerated.
    Autogenerated { register: usize },
    /// Rowid is provided via the 'rowid' keyword.
    LiteralRowid {
        value_index: Option<usize>,
        register: usize,
    },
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
            InsertionKey::RowidAlias(x) => x
                .column
                .name
                .as_ref()
                .expect("rowid alias column must be present")
                .as_str(),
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
    pub column: &'a Column,
    /// Index of the value to use from a tuple in the insert statement.
    /// This is needed because the values in the insert statement are not necessarily
    /// in the same order as the columns in the table, nor do they necessarily contain
    /// all of the columns in the table.
    /// If None, a NULL will be emitted for the column, unless it has a default value.
    /// A NULL rowid alias column's value will be autogenerated.
    pub value_index: Option<usize>,
    /// Register where the value will be stored for insertion into the table.
    pub register: usize,
}

/// Resolves how each column in a table should be populated during an INSERT.
/// Returns an [Insertion] struct that contains the key and record for the insertion.
fn build_insertion<'a>(
    program: &mut ProgramBuilder,
    table: &'a Table,
    columns: &'a [ast::Name],
    num_values: usize,
    generates_integer_primary_keys: bool,
) -> Result<Insertion<'a>> {
    let table_columns = table.columns();
    let num_cols = table_columns.len();
    let rowid_register = program.alloc_register();
    let insertion_key = insertion_key(
        table,
        columns,
        generates_integer_primary_keys,
        rowid_register,
    );
    let layout = table
        .btree()
        .map(|bt| bt.column_layout())
        .transpose()?
        .unwrap_or(ColumnLayout::Identity {
            column_count: num_cols,
        });

    let base_reg = program.alloc_registers(num_cols);
    let mut column_mappings = table_columns
        .iter()
        .enumerate()
        .map(|(i, c)| ColMapping {
            column: c,
            value_index: None,
            register: layout.to_register(base_reg, i),
        })
        .collect::<Vec<_>>();

    if !columns.is_empty() && num_values != columns.len() {
        crate::bail_parse_error!(
            "table {} has {} columns but {} values were supplied",
            &table.legacy_name(),
            columns.len(),
            num_values
        );
    }
    if columns.is_empty() {
        // Case 1: No columns specified - map values to columns in order
        let num_storable_columns = table_columns
            .iter()
            .filter(|c| !c.hidden() && !c.is_generated())
            .count();
        if num_values != num_storable_columns {
            crate::bail_parse_error!(
                "table {} has {} columns but {} values were supplied",
                &table.legacy_name(),
                num_storable_columns,
                num_values
            );
        }
        let mut value_idx = 0;
        for (i, col) in table_columns.iter().enumerate() {
            if col.hidden() || col.is_generated() {
                // Hidden and generated columns are not taken into account.
                continue;
            }
            // The key holds the value of the rowid alias.
            if !col.is_rowid_alias() {
                column_mappings[i].value_index = Some(value_idx);
            }
            value_idx += 1;
        }
    } else {
        // Case 2: Columns specified - map named columns to their values
        // Map each named column to its value index
        for (value_index, column_name) in columns.iter().enumerate() {
            let column_name = program.ident_rules().key(column_name.as_str());
            if let Some((idx_in_table, col_in_table)) = table.get_column_by_name(&column_name) {
                // A generated column is computed from its expression.
                // ensure_insert_values_allowed checked that its values are DEFAULT.
                if col_in_table.is_generated() {
                    continue;
                }
                // The key holds the value of the rowid alias.
                if !col_in_table.is_rowid_alias()
                    && column_mappings[idx_in_table].value_index.is_none()
                {
                    column_mappings[idx_in_table].value_index = Some(value_index);
                }
            } else if !ROWID_STRS
                .iter()
                .any(|s| crate::schema::ident::same(table.ident_rules(), s, &column_name))
            {
                crate::bail_parse_error!(
                    "table {} has no column named {}",
                    &table.legacy_name(),
                    column_name
                );
            }
        }
    }

    Ok(Insertion {
        key: insertion_key,
        generates_integer_primary_keys,
        col_mappings: column_mappings,
        record_reg: program.alloc_register(),
        base_reg,
        num_non_virtual_cols: layout.num_non_virtual_cols(),
    })
}

/// How the statement gives the rowid of an inserted row, which is then in
/// `register`.
fn insertion_key<'a>(
    table: &'a Table,
    columns: &[ast::Name],
    generates_integer_primary_keys: bool,
    register: usize,
) -> InsertionKey<'a> {
    if !statement_gives_rowid(table, columns, generates_integer_primary_keys) {
        return InsertionKey::Autogenerated { register };
    }
    let value_index = rowid_value_index(table, columns);
    match table.columns().iter().find(|c| c.is_rowid_alias()) {
        Some(column) => InsertionKey::RowidAlias(ColMapping {
            column,
            value_index,
            register,
        }),
        None => InsertionKey::LiteralRowid {
            value_index,
            register,
        },
    }
}

/// Whether the statement gives the rowid of an inserted row, instead of
/// letting the table generate it.
fn statement_gives_rowid(
    table: &Table,
    columns: &[ast::Name],
    generates_integer_primary_keys: bool,
) -> bool {
    rowid_value_index(table, columns).is_some()
        // A dialect that does not generate integer primary keys reads the
        // rowid alias from its default.
        || (!generates_integer_primary_keys && table.columns().iter().any(|c| c.is_rowid_alias()))
}

/// The index of the value that gives the rowid, if a value gives it. The last
/// value that names the rowid wins, as in SQLite's sqlite3Insert (ipkColumn).
fn rowid_value_index(table: &Table, columns: &[ast::Name]) -> Option<usize> {
    if columns.is_empty() {
        table
            .columns()
            .iter()
            .filter(|c| !c.hidden() && !c.is_generated())
            .position(|c| c.is_rowid_alias())
    } else {
        columns.iter().rposition(|name| {
            // The key borrows the name when the name is already a key, which
            // is the usual case. INSERT translation calls this function more
            // than once for each named column.
            let name = table.ident_rules().key(name.as_str());
            match table.get_column_by_name(&name) {
                Some((_, column)) => column.is_rowid_alias(),
                None => ROWID_STRS
                    .iter()
                    .any(|s| crate::schema::ident::same(table.ident_rules(), s, &name)),
            }
        })
    }
}

/// Populates the column registers with values for multiple rows.
/// This is used for INSERT INTO <table> VALUES (...), (...), ... or INSERT INTO <table> SELECT ...
/// which use either a coroutine or an ephemeral table as the value source.
fn translate_rows_multiple<'short, 'long: 'short>(
    program: &mut ProgramBuilder,
    insertion: &'short Insertion<'long>,
    yield_reg: usize,
    resolver: &Resolver,
    temp_table_ctx: &Option<TempTableCtx>,
    is_strict: bool,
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
            } else {
                prg.emit_insn(Insn::Copy {
                    src_reg: yield_reg + value_index,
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
        is_strict,
        assigned_columns,
    )
}
/// Populates the column registers with values for a single row
fn translate_rows_single(
    program: &mut ProgramBuilder,
    value: &[Box<Expr>],
    insertion: &Insertion,
    resolver: &Resolver,
    is_strict: bool,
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
        is_strict,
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
    is_strict: bool,
    assigned_columns: &ColumnMask,
) -> Result<()> {
    translate_key(
        program,
        insertion,
        &mut translate_value_fn,
        resolver,
        is_strict,
    )?;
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
            &mut translate_value_fn,
            resolver,
            is_strict,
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
    is_strict: bool,
) -> Result<()> {
    match &insertion.key {
        InsertionKey::RowidAlias(rowid_alias_column) => translate_column(
            program,
            rowid_alias_column.column,
            rowid_alias_column.register,
            rowid_alias_column.value_index,
            &mut translate_value_fn,
            resolver,
            is_strict,
            DefaultLoad::IntoColumnRegister,
        ),
        InsertionKey::LiteralRowid {
            value_index,
            register,
        } => translate_column(
            program,
            &ROWID_COLUMN,
            *register,
            *value_index,
            &mut translate_value_fn,
            resolver,
            is_strict,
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
    translate_value_fn: &mut impl FnMut(&mut ProgramBuilder, usize, usize) -> Result<()>,
    resolver: &Resolver,
    is_strict: bool,
    default_load: DefaultLoad,
) -> Result<()> {
    if let Some(value_index) = value_index {
        program.with_target_union_type(resolver.schema(), &column.ty_str, |program| {
            translate_value_fn(program, value_index, column_register)
        })?;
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
            resolver,
            is_strict,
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
    resolver: &Resolver,
    is_strict: bool,
    default_load: DefaultLoad,
) -> Result<()> {
    let resolved = resolver
        .schema()
        .resolve_type(&column.ty_str, is_strict)
        .ok()
        .flatten();
    let default_expr = bound_column_default(column, is_strict, resolver)?;
    let default_expr = default_expr.as_deref();
    let Some(default_expr) = default_expr else {
        program.emit_insn(Insn::Null {
            dest: column_register,
            dest_end: None,
        });
        return Ok(());
    };
    let has_custom_encode = resolved.as_ref().is_some_and(|r| r.has_encode_or_coerce());
    if has_custom_encode {
        translate_expr_no_constant_opt(
            program,
            None,
            default_expr,
            column_register,
            resolver,
            NoConstantOptReason::CustomTypeEncode,
        )?;
    } else {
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
            .collect::<String>();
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
            let raw_desc = ctx
                .table
                .primary_key_columns
                .iter()
                .map(|(name, _)| format!("{}.{}", ctx.table.name.as_str(), name))
                .collect::<Vec<_>>()
                .join(", ");
            let mut constraint_info = ConstraintInfo::primary_key(
                ctx.table.name.as_str(),
                ctx.table.primary_key_constraint_name.clone(),
                ctx.table
                    .primary_key_columns
                    .iter()
                    .map(|(n, _)| n.clone())
                    .collect(),
                (0..ctx.table.primary_key_columns.len())
                    .map(|i| pk_regs + i)
                    .collect(),
            );
            emit_constraint_values_output(program, resolver, ctx.table, &mut constraint_info)?;
            program.emit_insn(Insn::Halt {
                constraint_info: Some(Box::new(constraint_info)),
                err_code: SQLITE_CONSTRAINT_PRIMARYKEY,
                description: raw_desc,
                on_error: program.constraint_halt_on_error(preflight.effective_on_conflict),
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
        let raw_desc = format!("{}.{}", ctx.table.name.as_str(), rowid_column_name);
        program.emit_insn(Insn::Halt {
            constraint_info: Some(Box::new(ConstraintInfo::primary_key(
                ctx.table.name.as_str(),
                ctx.table.primary_key_constraint_name.clone(),
                vec![rowid_column_name.to_string()],
                vec![insertion.key_register()],
            ))),
            err_code: SQLITE_CONSTRAINT_PRIMARYKEY,
            description: raw_desc,
            on_error: program.constraint_halt_on_error(preflight.effective_on_conflict),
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
    index: &Index,
    position: Option<usize>,
    upsert_catch_all: Option<usize>,
    preflight: &mut PreflightCtx,
) -> Result<()> {
    if !index.unique {
        return Ok(());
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

    let num_cols = index.columns.len();
    // allocate scratch registers for the index columns plus rowid
    let idx_start_reg = program.alloc_registers(num_cols + 1);

    // build unpacked key [idx_start_reg .. idx_start_reg+num_cols-1], and rowid in last reg,
    // copy each index column from the table's column registers into these scratch regs
    for i in 0..index.columns.len() {
        emit_index_column_value_for_insert(
            program,
            resolver,
            insertion,
            ctx.table,
            index,
            i,
            idx_start_reg + i,
        )?;
    }
    // last register is the rowid
    program.emit_insn(Insn::Copy {
        src_reg: insertion.key_register(),
        dst_reg: idx_start_reg + num_cols,
        extra_amount: 0,
    });

    emit_unique_index_check(
        program,
        ctx,
        resolver,
        index,
        idx_cursor_id,
        idx_start_reg,
        num_cols,
        position,
        upsert_catch_all,
        preflight,
    )?;

    // Close the partial-index skip (preflight)
    if let Some(lbl) = maybe_skip_probe_label {
        program.preassign_label_to_next_insn(lbl);
    }
    Ok(())
}

/// Emit bytecode for unique index conflict detection and handling.
#[expect(clippy::too_many_arguments)]
fn emit_unique_index_check(
    program: &mut ProgramBuilder,
    ctx: &mut InsertEmitCtx,
    resolver: &mut Resolver,
    index: &Index,
    idx_cursor_id: usize,
    idx_start_reg: usize,
    num_cols: usize,
    position: Option<usize>,
    upsert_catch_all: Option<usize>,
    preflight: &mut PreflightCtx,
) -> Result<()> {
    let aff = index
        .columns
        .iter()
        .map(|ic| {
            if ic.expression().is_some() {
                Affinity::Blob.aff_mask()
            } else {
                ctx.table.columns()[ic.pos_in_table].affinity().aff_mask()
            }
        })
        .collect::<String>();
    program.emit_insn(Insn::Affinity {
        start_reg: idx_start_reg,
        count: NonZeroUsize::new(num_cols).expect("nonzero col count"),
        affinities: aff,
    });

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
            ctx.table,
            index,
            (0..num_cols).map(|i| idx_start_reg + i).collect(),
        );
        emit_constraint_values_output(program, resolver, ctx.table, &mut constraint_info)?;
        let err_code = constraint_info.kind.sqlite_extended_result_code();
        program.emit_insn(Insn::Halt {
            constraint_info: Some(Box::new(constraint_info)),
            err_code,
            description: raw_desc,
            on_error: program.constraint_halt_on_error(preflight.effective_on_conflict),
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
fn emit_preflight_constraint_checks(
    program: &mut ProgramBuilder,
    ctx: &mut InsertEmitCtx,
    resolver: &mut Resolver,
    insertion: &Insertion,
    constraints: &ConstraintsToCheck,
    preflight: &mut PreflightCtx,
) -> Result<()> {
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
                emit_index_uniqueness_check(
                    program,
                    ctx,
                    resolver,
                    insertion,
                    index,
                    *position,
                    constraints.upsert_catch_all_position,
                    preflight,
                )?;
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
    Ok(())
}

/// Translates an INSERT into a virtual table. Each row is passed to the module's
/// xUpdate through `VUpdate`. As in SQLite, RETURNING is computed before the
/// row is written, the way a BEFORE trigger sees it.
#[expect(clippy::too_many_arguments)]
fn translate_virtual_table_insert(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    virtual_table: Arc<VirtualTable>,
    table_name: &str,
    namespace: NamespaceRef,
    columns: Vec<ast::Name>,
    mut body: InsertBody,
    mut returning: Vec<ResultColumn>,
    scope: &BindScope,
    on_conflict: Option<ResolveType>,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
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
    let table = Table::Virtual(virtual_table.clone());
    // The UPSERT actions are not used: a virtual table resolves conflicts itself,
    // from the conflict mode that VUpdate passes to it.
    let BoundInsertResult {
        values,
        inserting_multiple_rows,
        ..
    } = bind_insert(
        program,
        connection,
        resolver,
        scope,
        &table,
        &columns,
        &mut body,
        on_conflict.unwrap_or(ResolveType::Abort),
        namespace,
        None,
    )?;
    let (table_references, result_columns, mut returning_subqueries) = plan_insert_returning(
        program,
        resolver,
        &table,
        table_name,
        namespace,
        &mut returning,
        scope,
        connection,
    )?;
    let reads_columns = roles::reads_columns_of(
        table_references.joined_tables()[0].internal_id,
        result_columns.iter().map(|column| &column.expr),
        &returning_subqueries,
    )?;
    check_upsert_privileges(&table_references, &[], reads_columns, resolver, connection)?;

    let returning_buffer = if result_columns.is_empty() {
        None
    } else {
        Some(ReturningBufferCtx::open(
            program,
            &virtual_table.name,
            &result_columns,
            &table_references,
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
    let (num_values, row_source) = if inserting_multiple_rows {
        let InsertBody::Select(select, _) = body else {
            unreachable!("only a SELECT or VALUES body inserts multiple rows");
        };
        let (yield_reg, num_values, _) = emit_insert_select_coroutine(
            program,
            select,
            halt_label,
            resolver,
            connection,
            &[],
            scope,
        )?;
        // As in SQLite, the rows are copied into a temporary table first when
        // the SELECT reads the virtual table that the INSERT writes to.
        let temp_table_ctx = if program.is_table_open(&table) {
            Some(emit_insert_select_into_temp_table(
                program,
                insert_select_temp_table(&table, &columns, num_values)?,
                yield_reg,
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
        let select_result_start_reg = program.reg_result_cols_start.unwrap_or(yield_reg + 1);
        (num_values, Some((select_result_start_reg, temp_table_ctx)))
    } else {
        (values.len(), None)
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
    let insertion = build_insertion(program, &table, &columns, num_values, true)?;
    // A virtual table has no triggers, so no trigger assigns to a column.
    let assigned_columns = ColumnMask::default();
    match &row_source {
        Some((select_result_start_reg, temp_table_ctx)) => translate_rows_multiple(
            program,
            &insertion,
            *select_result_start_reg,
            resolver,
            temp_table_ctx,
            false,
            &assigned_columns,
        )?,
        None => translate_rows_single(
            program,
            &values,
            &insertion,
            resolver,
            false,
            &assigned_columns,
        )?,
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
fn plan_insert_returning(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table: &Table,
    table_name: &str,
    namespace: NamespaceRef,
    returning: &mut [ResultColumn],
    scope: &BindScope,
    connection: &Arc<Connection>,
) -> Result<(
    TableReferences,
    Vec<ResultSetColumn>,
    Vec<NonFromClauseSubquery>,
)> {
    let mut table_references = TableReferences::new(
        vec![JoinedTable {
            table: table.clone(),
            identifier: normalize_ident(resolver.schema().ident_rules(), table_name),
            has_alias: false,
            internal_id: program.table_reference_counter.next(),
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
        }],
        vec![],
    );

    let (result_columns, returning_subqueries) = plan_returning(
        program,
        resolver,
        connection,
        &mut table_references,
        returning,
        scope,
    )?;
    Ok((table_references, result_columns, returning_subqueries))
}

/// Plans a RETURNING clause against the table references of an INSERT: its
/// subqueries and its result columns.
pub(crate) fn plan_returning(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    connection: &Arc<Connection>,
    table_references: &mut TableReferences,
    returning: &mut [ResultColumn],
    scope: &BindScope,
) -> Result<(Vec<ResultSetColumn>, Vec<NonFromClauseSubquery>)> {
    // Plan subqueries in RETURNING expressions before processing
    // (so SubqueryResult nodes are cloned into result_columns)
    let mut returning_subqueries = vec![];
    plan_subqueries_from_returning(
        program,
        &mut returning_subqueries,
        table_references,
        returning,
        scope,
        resolver,
        connection,
    )?;
    let result_columns = process_returning_clause(returning, table_references)?;
    Ok((result_columns, returning_subqueries))
}

/// Emits the RETURNING row of an INSERT from the registers that hold the
/// inserted row: the subqueries of the RETURNING clause that read the row,
/// then the result columns.
#[expect(clippy::too_many_arguments)]
pub(crate) fn emit_insert_returning_row(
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
    if !returning_subqueries.is_empty() {
        emit_returning_subqueries(
            program,
            resolver,
            table_references,
            returning_subqueries,
            columns_start_reg,
            rowid_reg,
            layout,
        )?;
    }

    emit_returning_results(
        program,
        table_references,
        result_columns,
        columns_start_reg,
        rowid_reg,
        resolver,
        returning_buffer,
        layout,
    )
}

/// Emits a coroutine that yields the rows of the SELECT, or of the multi-row
/// VALUES, that an INSERT reads. `value_columns` has the column that each
/// value of a row is written to. `scope` is the scope of the INSERT, which has
/// its CTEs. Returns the coroutine's yield register, the number of columns in
/// each row, and the source type of each value of a row.
fn emit_insert_select_coroutine(
    program: &mut ProgramBuilder,
    select: ast::Select,
    halt_label: BranchOffset,
    resolver: &Resolver,
    connection: &Arc<Connection>,
    value_columns: &[Option<&Column>],
    scope: &BindScope,
) -> Result<(usize, usize, Vec<crate::dialect::CastSource>)> {
    let yield_reg = program.alloc_register();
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
    let (num_result_cols, value_sources) = program.nested(|program| {
        translate_insert_source_select(
            select,
            resolver,
            program,
            query_destination,
            connection,
            value_columns,
            scope,
        )
    })?;

    program.emit_insn(Insn::EndCoroutine { yield_reg });
    program.preassign_label_to_next_insn(jump_on_definition_label);
    Ok((yield_reg, num_result_cols, value_sources))
}

/// Copies every row that the coroutine of [emit_insert_select_coroutine] yields
/// into a new ephemeral table, so that the INSERT reads its rows from there.
/// An INSERT does this when its SELECT reads the table it writes to.
fn emit_insert_select_into_temp_table(
    program: &mut ProgramBuilder,
    temp_table: Arc<BTreeTable>,
    yield_reg: usize,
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
        start_reg: to_u32(program.reg_result_cols_start.unwrap_or(yield_reg + 1)),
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
        // since we are not doing an Insn::NewRowid or an Insn::NotExists here, we need to seek to ensure the insertion happens in the correct place.
        flag: InsertFlags::new()
            .require_seek()
            .is_ephemeral_table_insert(),
        table_name: "".to_string(),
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
fn insert_select_temp_table(
    table: &Table,
    columns: &[ast::Name],
    num_values: usize,
) -> Result<Arc<BTreeTable>> {
    let value_columns = (0..num_values)
        .map(|i| {
            let name = insert_target_column(table, columns, i).and_then(|col| col.name.clone());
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
pub fn format_unique_violation_desc(table: &BTreeTable, index: &Index) -> String {
    if index.columns.iter().any(|c| c.expression().is_some()) {
        return format!("index '{}'", index.name.as_str());
    }
    index
        .columns
        .iter()
        .map(|c| {
            let column = table.columns()[c.pos_in_table]
                .name
                .as_deref()
                .expect("index column must name a table column");
            format!("{}.{column}", table.name.as_str())
        })
        .collect::<Vec<_>>()
        .join(", ")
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

struct ConstraintsToCheck {
    constraints_to_check: Vec<(ResolvedUpsertTarget, Option<usize>)>,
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
    upsert_actions: &[(ResolvedUpsertTarget, BranchOffset, Box<Upsert>)],
    has_rowid: bool,
    has_user_provided_rowid: bool,
    resolver: &Resolver,
    namespace: NamespaceRef,
    rowid_alias_conflict_clause: Option<ResolveType>,
    has_statement_conflict: bool,
) -> ConstraintsToCheck {
    let mut constraints_to_check = Vec::new();
    if !has_rowid || has_user_provided_rowid {
        // Check uniqueness constraint for rowid if it was provided by user.
        // When the DB allocates it there are no need for separate uniqueness checks.
        let position = upsert_actions
            .iter()
            .position(|(target, ..)| matches!(target, ResolvedUpsertTarget::PrimaryKey));
        constraints_to_check.push((ResolvedUpsertTarget::PrimaryKey, position));
    }
    let indices: Vec<_> = resolver.with_schema(namespace.database_id, |s| {
        s.get_indices(namespace.id, table_name).cloned().collect()
    });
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
        .collect::<String>();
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
        table_name: SQLITE_SEQUENCE_TABLE_NAME.to_string(),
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
        table_name: SQLITE_SEQUENCE_TABLE_NAME.to_string(),
    });

    program.preassign_label_to_next_insn(end_update_label);

    Ok(())
}

/// Flags for the engine's own AUTOINCREMENT write to sqlite_sequence. Like
/// SQLite's autoIncrementEnd (insert.c, OP_Insert with only OPFLAG_APPEND,
/// so neither OPFLAG_NCHANGE nor OPFLAG_LASTROWID), it changes neither
/// changes(), total_changes() nor last_insert_rowid(). A user's INSERT into
/// sqlite_sequence has none of these flags and counts as usual.
pub(crate) fn autoincrement_bookkeeping_insert_flags() -> InsertFlags {
    InsertFlags::new().skip_all_change_counts()
}

fn emit_replace_delete_conflicting_row(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    ctx: &mut InsertEmitCtx,
    preflight: &mut PreflightCtx,
) -> Result<()> {
    program.emit_insn(Insn::SeekRowid {
        cursor_id: ctx.cursor_id,
        src_reg: ctx.conflict_rowid_reg,
        target_pc: ctx.halt_label,
    });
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

/// Child-side FK checks for one inserted row:
/// For each outgoing FK on `child_tbl`, if the NEW tuple's FK columns are all non-NULL,
/// verify that the referenced parent key exists.
///
/// A missing parent of a deferred FK counts a violation for COMMIT to check.
/// For an immediate FK, it halts unless `parent_may_come_later` (a multi-row
/// insert, an AFTER trigger, or a nested trigger program), in which case it
/// counts a violation with the halt's error info.
#[expect(clippy::too_many_arguments)]
pub fn emit_fk_child_insert_checks(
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
        let is_self_ref = fk_ref.is_self_referencing();
        let is_deferred = resolver.fk_is_deferred(&fk_ref.fk);

        let emit_missing_parent = |p: &mut ProgramBuilder| -> crate::Result<()> {
            if is_deferred {
                return emit_fk_violation(p, true, None);
            }

            let fk_col_regs: Vec<usize> = fk_ref
                .fk
                .child_columns
                .iter()
                .map(|col_name| {
                    let (i, col) = child_tbl.get_column(col_name).unwrap();
                    layout.column_register(new_start_reg, new_rowid_reg, i, col)
                })
                .collect();
            let constraint_info = Box::new(fk_constraint_info(
                p,
                resolver,
                child_tbl,
                &fk_ref.fk,
                fk_col_regs,
            )?);

            if parent_may_come_later {
                emit_fk_violation(p, false, Some(constraint_info))
            } else {
                emit_fk_restrict_halt(p, Some(constraint_info))
            }
        };

        // Short-circuit if any NEW component is NULL
        let fk_ok = program.allocate_label();
        for cname in &fk_ref.fk.child_columns {
            let (i, col) = child_tbl.get_column(cname).unwrap();
            program.emit_insn(Insn::IsNull {
                reg: layout.column_register(new_start_reg, new_rowid_reg, i, col),
                target_pc: fk_ok,
            });
        }
        let parent_tbl = resolver
            .with_schema(database_id, |s| {
                s.get_btree_table(fk_ref.fk.parent_namespace, fk_ref.fk.parent_table.as_str())
            })
            .expect("parent btree");
        if fk_ref.parent_uses_rowid {
            let pcur = open_read_table(program, &parent_tbl, database_id);

            // first child col carries rowid
            let (i_child, col_child) = child_tbl.get_column(&fk_ref.fk.child_columns[0]).unwrap();
            let val_reg = layout.column_register(new_start_reg, new_rowid_reg, i_child, col_child);

            // Normalize rowid to integer for both the probe and the same-row fast path.
            let tmp = program.alloc_register();
            program.emit_insn(Insn::Copy {
                src_reg: val_reg,
                dst_reg: tmp,
                extra_amount: 0,
            });
            let violation = program.allocate_label();
            program.emit_insn(Insn::MustBeInt {
                reg: tmp,
                target_pc: Some(violation),
            });

            // If this is a self-reference *and* the child FK equals NEW rowid,
            // the constraint will be satisfied once this row is inserted
            if is_self_ref {
                program.emit_insn(Insn::Eq {
                    lhs: tmp,
                    rhs: new_rowid_reg,
                    target_pc: fk_ok,
                    flags: CmpInsFlags::default(),
                    collation: CollationSeq::for_internal_values(),
                });
            }

            program.emit_insn(Insn::NotExists {
                cursor: pcur,
                rowid_reg: tmp,
                target_pc: violation,
            });
            program.emit_insn(Insn::Close { cursor_id: pcur });
            program.emit_insn(Insn::Goto { target_pc: fk_ok });

            // Missing parent: counted, or Halt before Insert
            program.preassign_label_to_next_insn(violation);
            program.emit_insn(Insn::Close { cursor_id: pcur });
            emit_missing_parent(program)?;
            program.preassign_label_to_next_insn(fk_ok);
        } else {
            let idx = fk_ref
                .parent_unique_index
                .as_ref()
                .expect("parent unique index required");
            let ncols = fk_ref.fk.child_columns.len();

            if is_self_ref {
                // A self-referential INSERT is checked before the new row has
                // been written to the parent index. Without a shortcut, even
                // an exact self-reference would look like a missing parent.
                // SQLite handles that by comparing the pending INSERT registers
                // directly before it builds the affinity-coerced index probe.
                //
                //   CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER UNIQUE,
                //                  pk TEXT REFERENCES t(k));
                //   INSERT INTO t(id, k, pk) VALUES (1, 1, '1');
                //
                // In that INSERT image, the child key is pk=TEXT '1' and this
                // row's parent key is k=INTEGER 1. Those stored values are not
                // the same, so the same-row shortcut must not fire.
                //
                // The normal parent-index probe asks a different question:
                // "after applying the parent key affinity, does this child key
                // match some parent row that is already in the index?" That is
                // why cross-row checks may coerce TEXT '1' to INTEGER 1 before
                // seeking t(k). For this same-row case there is no parent index
                // entry yet, so reusing the coerced probe would invent a match
                // that SQLite rejects.
                let mismatch = program.allocate_label();
                for (i, &child_pos) in fk_ref.child_pos.iter().enumerate() {
                    let child_reg = layout.column_register(
                        new_start_reg,
                        new_rowid_reg,
                        child_pos,
                        &child_tbl.columns()[child_pos],
                    );
                    let parent_pos = fk_ref.parent_pos[i];
                    let parent_reg = layout.column_register(
                        new_start_reg,
                        new_rowid_reg,
                        parent_pos,
                        &child_tbl.columns()[parent_pos],
                    );
                    program.emit_insn(Insn::Ne {
                        lhs: child_reg,
                        rhs: parent_reg,
                        target_pc: mismatch,
                        flags: CmpInsFlags::default().jump_if_null(),
                        // Keep this as BINARY. Even with
                        // `k TEXT COLLATE NOCASE UNIQUE, pk TEXT REFERENCES t(k)`,
                        // SQLite rejects same-row INSERT `(k, pk)=('A', 'a')`;
                        // NOCASE applies to the later parent-index lookup only.
                        collation: super::collate::CollationSeq::for_internal_values(),
                    });
                }
                // All equal: same-row OK
                program.emit_insn(Insn::Goto { target_pc: fk_ok });
                program.preassign_label_to_next_insn(mismatch);
            }

            let icur = open_read_index(program, idx, database_id);

            // Build NEW child probe from child NEW values, apply parent-index affinities.
            let probe = {
                let start = program.alloc_registers(ncols);
                for (k, cname) in fk_ref.fk.child_columns.iter().enumerate() {
                    let (i, col) = child_tbl.get_column(cname).unwrap();
                    program.emit_insn(Insn::Copy {
                        src_reg: layout.column_register(new_start_reg, new_rowid_reg, i, col),
                        dst_reg: start + k,
                        extra_amount: 0,
                    });
                }
                if let Some(cnt) = NonZeroUsize::new(ncols) {
                    program.emit_insn(Insn::Affinity {
                        start_reg: start,
                        count: cnt,
                        affinities: build_index_affinity_string(idx, &parent_tbl),
                    });
                }
                start
            };
            index_probe(
                program,
                icur,
                probe,
                ncols,
                // on_found: parent exists, FK satisfied
                |_p| Ok(()),
                // on_not_found: counted, or Halt
                &emit_missing_parent,
            )?;
            program.emit_insn(Insn::Goto { target_pc: fk_ok });
            program.preassign_label_to_next_insn(fk_ok);
        }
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
        let src = if pref.parent_is_rowid[i] {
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
    let aff: String = if pref.parent_uses_rowid {
        "i".to_string()
    } else {
        parent_cols
            .iter()
            .map(|name| {
                let (_, col) = parent_table.get_column(name).ok_or_else(|| {
                    crate::LimboError::InternalError(format!("parent col {name} missing"))
                })?;
                Ok::<_, crate::LimboError>(col.affinity().aff_mask())
            })
            .collect::<Result<String, _>>()?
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
pub fn emit_parent_side_fk_decrement_on_insert(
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
        let is_deferred = resolver.fk_is_deferred(&pref.fk);
        if !is_deferred && !immediate_violations_possible {
            continue;
        }
        // Nothing to do if the parent counter is 0
        let skip_fk = program.allocate_label();
        program.emit_insn(Insn::FkIfZero {
            deferred: is_deferred,
            target_pc: skip_fk,
        });

        let (new_pk_start, _) =
            build_parent_key_image_for_insert(program, parent_table, &pref, insertion)?;

        // Decrement once per matching child row.
        emit_scan_fk_children(
            program,
            &pref,
            new_pk_start,
            None,
            database_id,
            resolver,
            |p| {
                let next = p.allocate_label();
                emit_guarded_fk_decrement(p, next, is_deferred);
                p.preassign_label_to_next_insn(next);
                Ok(())
            },
        )?;

        program.preassign_label_to_next_insn(skip_fk);
    }
    Ok(())
}

/// The source of the value of each column of the table in a row that an
/// INSERT writes. `value_sources` has the sources in the order of the values.
fn insert_value_sources(
    insertion: &Insertion,
    value_sources: &[crate::dialect::CastSource],
    resolver: &Resolver,
) -> Result<Vec<crate::dialect::CastSource>> {
    insertion
        .col_mappings
        .iter()
        .map(|mapping| match mapping.value_index {
            Some(index) => Ok(value_sources
                .get(index)
                .cloned()
                .unwrap_or(crate::dialect::CastSource::Unnamed)),
            None => {
                let default = column_default_expr(mapping.column, true, resolver)?;
                Ok(crate::translate::expr::expr_type::cast_source_of(
                    &default,
                    &crate::translate::expr::expr_type::TypeEnv::new(None, resolver),
                    resolver.schema(),
                ))
            }
        })
        .collect()
}

/// Emit encode expressions for columns with custom types.
/// For each column that has a custom type with an encode expression,
/// evaluates the expression with `value` bound to the column register.
/// Generated columns are skipped: their registers are not computed yet, and
/// `compute_generated_columns` encodes them when it computes them.
fn emit_custom_type_encode(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    insertion: &Insertion,
    table_name: &str,
) -> Result<()> {
    let columns: Vec<_> = insertion
        .col_mappings
        .iter()
        .map(|m| m.column.clone())
        .collect();
    let layout = ColumnLayout::from_columns(resolver.schema().ident_rules(), &columns)?;
    let stored_columns = ColumnMask::try_from_iter(
        columns
            .iter()
            .enumerate()
            .filter(|(_, column)| !column.is_generated())
            .map(|(i, _)| i),
    )?;
    crate::translate::expr::emit_custom_type_encode_columns(
        program,
        resolver,
        &columns,
        insertion.first_col_register(),
        Some(&stored_columns),
        table_name,
        &layout,
    )?;
    if let InsertionKey::RowidAlias(key) = &insertion.key {
        crate::translate::expr::emit_coerce_rowid(program, key.column, key.register, resolver)?;
    }
    Ok(())
}
