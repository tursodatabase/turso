use super::{emit_columns_and_dependencies, emit_preupdate, Resolver, Result, TranslateCtx};
use crate::ast::{ResolveType, TableInternalId, TriggerEvent};
use crate::data_change_hooks::RowChange;
use crate::namespace::NamespaceRef;
use crate::{
    emit_explain,
    schema::{BTreeTable, ColumnLayout, ForeignKey, Index, ResolvedFkRef},
    sync::Arc,
    translate::{
        emitter::{
            emit_cdc_autocommit_commit, emit_cdc_delete, emit_index_column_value_old_image,
            emit_partial_index_where_old_image, emit_program_for_select,
            gencol::emit_row_from_cursor, has_triggers_including_temp, prepare_cdc_if_necessary,
            OperationMode, TriggerTime,
        },
        eqp::eqp_detail_for_table_op,
        expr::{
            emit_returning_results, emit_returning_scan_back, emit_table_column,
            restore_returning_row_image_in_cache, seed_returning_row_image_in_cache,
            ReturningBufferCtx,
        },
        fkeys::{
            build_index_affinity_string, emit_child_key_in_parent_form,
            emit_child_value_in_parent_form, emit_guarded_fk_decrement, open_read_index,
            open_read_table, ForeignKeyActions,
        },
        main_loop::{CloseLoop, InitLoop, OpenLoop},
        plan::{
            DeletePlan, EvalAt, JoinOrderMember, JoinedTable, NonFromClauseSubquery, Operation,
            ResultSetColumn, Search, TableReferences,
        },
        subquery::{emit_non_from_clause_subqueries_for_eval_at, emit_non_from_clause_subquery},
        trigger_exec::{fire_triggers, FiringEvent, FiringRow, FiringStatement},
    },
    vdbe::{
        builder::{CursorKey, CursorType, ProgramBuilder},
        insn::{ClearBtreeCount, Insn, RegisterOrLiteral},
        BranchOffset,
    },
    Connection,
};
use tracing::{instrument, Level};
use turso_macros::turso_assert;

#[instrument(skip_all, level = Level::DEBUG)]
pub(super) fn emit_program_for_delete(
    connection: &Arc<Connection>,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    mut plan: Box<DeletePlan>,
) -> Result<()> {
    if !emit_clear_btree_delete(connection, resolver, program, &plan)? {
        emit_row_loop_delete(connection, resolver, program, &mut plan)?;
    }

    program.result_columns = plan.result_columns;
    program.table_references.extend(plan.table_references);
    Ok(())
}

#[inline(never)]
fn emit_row_loop_delete(
    connection: &Arc<Connection>,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    plan: &mut DeletePlan,
) -> Result<()> {
    let mut t_ctx = TranslateCtx::new_boxed(
        program,
        resolver.fork(),
        plan.table_references.joined_tables().len(),
        connection.db.opts.unsafe_testing,
    );

    let after_main_loop_label = program.allocate_label();
    t_ctx.label_main_loop_end = Some(after_main_loop_label);

    // Open an ephemeral table for buffering RETURNING results.
    // All DML completes before any RETURNING rows are yielded to the caller.
    let returning_buffer = if !plan.result_columns.is_empty() {
        let table_ref = plan.table_references.joined_tables().first().unwrap();
        Some(ReturningBufferCtx::open(
            program,
            &table_ref.table.legacy_name_ref(),
            &plan.result_columns,
            &plan.table_references,
        )?)
    } else {
        None
    };

    // No rows will be read from source table loops if there is a constant false condition eg. WHERE 0
    if plan.contains_constant_false_condition {
        program.emit_insn(Insn::Goto {
            target_pc: after_main_loop_label,
        });
    }

    let join_order = plan
        .table_references
        .joined_tables()
        .iter()
        .enumerate()
        .map(|(i, t)| JoinOrderMember {
            table_id: t.internal_id,
            original_idx: i,
            is_outer: false,
        })
        .collect::<Vec<_>>();

    // Evaluate uncorrelated subqueries as early as possible (only for normal path without rowset)
    // For the rowset path, subqueries are handled by emit_program_for_select on the rowset_plan.
    if plan.rowset_plan.is_none() {
        emit_non_from_clause_subqueries_for_eval_at(
            program,
            &t_ctx.resolver,
            &mut plan.non_from_clause_subqueries,
            &join_order,
            Some(&plan.table_references),
            EvalAt::BeforeLoop,
            |_| true,
        )?;
    }

    // A DELETE prepares its own CDC cursor, because a RowSet DELETE can skip
    // InitLoop (see opens_cursors_after_rowset_plan).
    let target = plan
        .table_references
        .joined_tables()
        .first()
        .expect("DELETE always has one joined table");
    if let Some((cdc_cursor_id, _)) = prepare_cdc_if_necessary(
        program,
        t_ctx.resolver.schema(),
        target.namespace.database_id,
        Some(&target.table.legacy_name()),
    )? {
        t_ctx.cdc_cursor_id = Some(cdc_cursor_id);
    }

    // InitLoop opens the cursors here, unless the DELETE opens them after its
    // RowSet plan.
    if !opens_cursors_after_rowset_plan(plan) {
        InitLoop::emit(
            program,
            &mut t_ctx,
            &plan.table_references,
            &mut [],
            &OperationMode::DELETE,
            &plan.where_clause,
            &join_order,
            &mut plan.non_from_clause_subqueries,
        )?;
    }

    // If there's a rowset_plan, materialize rowids into a RowSet first and then iterate the RowSet
    // to delete the rows.
    if let Some(table_cursor_id) = emit_delete_rowset(program, resolver, plan)? {
        let rowset_reg = plan
            .rowset_reg
            .expect("rowset_reg must be Some if rowset_plan is Some");
        let table_ref = plan.table_references.joined_tables().first().unwrap();

        // Now iterate over the RowSet and delete each rowid
        let rowset_loop_start = program.allocate_label();
        let rowset_loop_end = program.allocate_label();
        let rowid_reg = program.alloc_register();
        if table_ref.table.virtual_table().is_some() {
            // VUpdate requires a NULL second argument ("new rowid") for deletion
            let new_rowid_reg = program.alloc_register();
            program.emit_insn(Insn::Null {
                dest: new_rowid_reg,
                dest_end: None,
            });
        }

        program.preassign_label_to_next_insn(rowset_loop_start);

        // Read next rowid from RowSet
        // Note: rowset_loop_end will be resolved later when we assign it
        program.emit_insn(Insn::RowSetRead {
            rowset_reg,
            pc_if_empty: rowset_loop_end,
            dest_reg: rowid_reg,
        });

        emit_delete_insns_when_triggers_present(
            connection,
            program,
            &mut t_ctx,
            &plan.table_references,
            &mut plan.non_from_clause_subqueries,
            &plan.result_columns,
            rowid_reg,
            table_cursor_id,
            resolver,
            returning_buffer.as_ref(),
            plan.checks_fks,
            plan.update_hook,
        )?;

        // Continue loop
        program.emit_insn(Insn::Goto {
            target_pc: rowset_loop_start,
        });

        // Assign the end label here, after all loop body code
        program.preassign_label_to_next_insn(rowset_loop_end);
    } else {
        // Normal DELETE path without RowSet

        // Emit EXPLAIN QUERY PLAN annotation
        let table_ref = plan
            .table_references
            .joined_tables()
            .first()
            .expect("DELETE always has one joined table");
        emit_explain!(
            program,
            true,
            eqp_detail_for_table_op(table_ref, None, None)
        );

        // Set up main query execution loop
        OpenLoop::emit(
            program,
            &mut t_ctx,
            &plan.table_references,
            &join_order,
            &plan.where_clause,
            None,
            OperationMode::DELETE,
            &mut plan.non_from_clause_subqueries,
        )?;

        emit_delete_insns(
            connection,
            program,
            &mut t_ctx,
            &plan.table_references,
            &mut plan.non_from_clause_subqueries,
            &plan.result_columns,
            resolver,
            returning_buffer.as_ref(),
            plan.checks_fks,
            plan.update_hook,
        )?;

        // Clean up and close the main execution loop
        CloseLoop::emit(
            program,
            &mut t_ctx,
            &plan.table_references,
            &join_order,
            OperationMode::DELETE,
            None,
        )?;
    }
    program.preassign_label_to_next_insn(after_main_loop_label);
    // The DELETE that DROP TABLE runs does not end the statement. DROP TABLE
    // writes the COMMIT record after its own changes.
    if !program.flags.deletes_rows_of_dropped_table() {
        emit_cdc_autocommit_commit(program, resolver, t_ctx.cdc_cursor_id)?;
    }
    // Emit scan-back loop for buffered RETURNING results.
    // All DML is complete at this point; now yield the buffered rows to the caller.
    // FkCheck must come before the scan-back so that FK violations prevent
    // RETURNING rows from being emitted (matching SQLite behavior).
    if let Some(ref buf) = returning_buffer {
        program.emit_insn(Insn::FkCheck { deferred: false });
        emit_returning_scan_back(program, buf);
    }
    Ok(())
}

/// Whether a DELETE opens the cursors of its target table after its RowSet
/// plan, in [emit_delete_rowset], instead of before it, in InitLoop. If so,
/// OpenWrite reuses each cursor that the RowSet plan opened to read, and the
/// DELETE creates each cursor once. A DELETE from a virtual table still runs
/// InitLoop, which opens the cursor for writing and begins the transaction of
/// the table. So does a DELETE that writes an index with an index method,
/// because an index method can do its write checks on the first open only.
/// FTS does: it checks that its store can be written only when its first open
/// is for writing (`FtsCursor::open_write` returns early on an open cursor).
fn opens_cursors_after_rowset_plan(plan: &DeletePlan) -> bool {
    let target = plan
        .table_references
        .joined_tables()
        .first()
        .expect("DELETE always has one joined table");
    plan.rowset_plan.is_some()
        && target.table.btree().is_some()
        && !plan
            .indexes
            .iter()
            .any(|index| index.index_method.is_some())
}

/// Fills the RowSet of a DELETE with the rowids that its RowSet plan finds.
/// Then it opens for writing the target table and the indexes that the DELETE
/// writes. It returns the cursor of the target table, or `None` when the
/// DELETE has no RowSet plan. [emit_row_loop_delete] calls it.
///
/// For a B-tree table, the opens are correct whether or not InitLoop opened
/// the cursors before the RowSet plan (see [opens_cursors_after_rowset_plan]),
/// because OpenWrite reuses an open cursor. For a virtual table, InitLoop must
/// open the cursor first. This function closes that cursor and returns it.
///
/// This function is not inlined, so that the RowSet plan is not in the stack
/// frame of [emit_row_loop_delete], which is on the recursive path of nested
/// programs (see [crate::translate::translate_inner]).
#[inline(never)]
fn emit_delete_rowset(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    plan: &mut DeletePlan,
) -> Result<Option<usize>> {
    let Some(rowset_plan) = plan.rowset_plan.take() else {
        return Ok(None);
    };
    let rowset_reg = plan
        .rowset_reg
        .expect("rowset_reg must be Some if rowset_plan is Some");

    // Initialize the RowSet register with NULL (RowSet will be created on first RowSetAdd)
    program.emit_insn(Insn::Null {
        dest: rowset_reg,
        dest_end: None,
    });

    // Execute the rowset SELECT plan to populate the rowset.
    program.nested(|program| emit_program_for_select(program, resolver, rowset_plan))?;

    let table_ref = plan
        .table_references
        .joined_tables()
        .first()
        .expect("DELETE always has one joined table");
    let Some(btree_table) = table_ref.table.btree() else {
        // InitLoop opened the cursor of a virtual table, and the RowSet plan
        // read it. Close it before the deletes. VUpdate does not read the
        // cursor: it finds the table through the type of the cursor.
        let table_cursor_id = program.resolve_cursor_id(&CursorKey::table(table_ref.internal_id));
        program.emit_insn(Insn::Close {
            cursor_id: table_cursor_id,
        });
        return Ok(Some(table_cursor_id));
    };

    // Open the table and the indexes that the DELETE writes. OpenWrite on an
    // open cursor with the same root page does not create a new cursor, so a
    // cursor that InitLoop or the RowSet plan opened is also the cursor that
    // writes.
    let db = table_ref.namespace.database_id;
    let root_page = btree_table.root_page;
    let table_cursor_id = program.alloc_cursor_id_keyed_if_not_exists(
        CursorKey::table(table_ref.internal_id),
        CursorType::BTreeTable(btree_table),
    );
    program.emit_insn(Insn::OpenWrite {
        cursor_id: table_cursor_id,
        root_page: RegisterOrLiteral::Literal(root_page),
        db,
    });
    // IdxDelete uses the first cursor with the key of its index, so open that
    // cursor for writing.
    let write_indices = indexes_written_by_delete(
        program,
        resolver,
        table_ref.namespace,
        table_ref.table.name(),
    );
    for index in &write_indices {
        let index_cursor_id = program.alloc_cursor_index_if_not_exists(
            CursorKey::index(table_ref.internal_id, index.clone()),
            index,
        )?;
        program.emit_insn(Insn::OpenWrite {
            cursor_id: index_cursor_id,
            root_page: RegisterOrLiteral::Literal(index.root_page),
            db,
        });
    }
    Ok(Some(table_cursor_id))
}

fn emit_clear_btree_delete(
    connection: &Arc<Connection>,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    plan: &DeletePlan,
) -> Result<bool> {
    if !plan.where_clause.is_empty()
        || !plan.result_columns.is_empty()
        || plan.rowset_plan.is_some()
        || plan.safety.requires_stable_write_set()
        || program.capture_data_changes_info().is_some()
        || resolver.calls_preupdate_hook
        || plan
            .indexes
            .iter()
            .any(|index| index.index_method.is_some())
    {
        return Ok(false);
    }

    let table_ref = plan
        .table_references
        .joined_tables()
        .first()
        .expect("DELETE always has one joined table");
    let Some(table) = table_ref.btree() else {
        return Ok(false);
    };
    if connection
        .mv_store_for_db(table_ref.namespace.database_id)
        .is_some()
    {
        return Ok(false);
    }

    let table_name = table_ref.table.legacy_name_ref();
    let has_dependent_views = resolver.with_schema(table_ref.namespace.database_id, |schema| {
        !schema
            .get_dependent_materialized_views(table_ref.namespace.id, &table_name)
            .is_empty()
    });
    if has_dependent_views {
        return Ok(false);
    }
    turso_assert!(
        !plan.checks_fks,
        "ClearBtree must not erase a table whose DELETE checks foreign keys: record_delete_optimizer_safety requires a RowSet when checks_fks is set"
    );

    for index in &plan.indexes {
        program.emit_insn(Insn::ClearBtree {
            db: table_ref.namespace.database_id,
            root: index.root_page,
            count: ClearBtreeCount::RowsWritten,
        });
    }
    program.emit_insn(Insn::ClearBtree {
        db: table_ref.namespace.database_id,
        root: table.root_page,
        count: ClearBtreeCount::ChangesAndRowsWritten,
    });
    Ok(true)
}

/// Subtracts from the FK counters the violations of the foreign keys of
/// `child_tbl` that go away with the current row, which is being deleted.
pub(in crate::translate) fn emit_fk_child_decrement_on_delete(
    program: &mut ProgramBuilder,
    child_tbl: &Arc<BTreeTable>,
    child_table_name: &str,
    child_cursor_id: usize,
    child_rowid_reg: usize,
    namespace: NamespaceRef,
    resolver: &Resolver,
) -> crate::Result<()> {
    let database_id = namespace.database_id;

    if program.flags.deletes_rows_of_dropped_table() {
        for (fk, fk_ref) in resolver.with_schema(database_id, |s| {
            s.resolved_fks_for_dropped_child(namespace.id, child_tbl)
        })? {
            emit_fk_child_decrement_for_key(
                program,
                child_tbl,
                child_cursor_id,
                child_rowid_reg,
                &fk,
                fk_ref.as_ref(),
                MissingParentOfOldKey::Decrement,
                database_id,
                resolver,
            )?;
        }

        return Ok(());
    }

    for fk_ref in resolver.with_schema(database_id, |s| {
        s.resolved_fks_for_child(namespace.id, child_table_name, None)
    })? {
        emit_fk_child_decrement_for_key(
            program,
            child_tbl,
            child_cursor_id,
            child_rowid_reg,
            &fk_ref.fk,
            Some(&fk_ref),
            MissingParentOfOldKey::Decrement,
            database_id,
            resolver,
        )?;
    }
    Ok(())
}

/// What [emit_fk_child_decrement_for_key] does when the FK counter is not
/// zero and the key has no parent row.
#[derive(Clone, Copy)]
pub(in crate::translate) enum MissingParentOfOldKey {
    /// Subtract one from the counter.
    Decrement,
    /// Set `reg` to 1 and leave the counter as it is. The UPDATE keeps the
    /// key, and its check of the NEW key decides about the count.
    Record { reg: usize },
}

/// When the key of `fk` in the current child row is not NULL, no parent row
/// matches it and the immediate or deferred FK counter is not zero, does
/// what `on_missing` says. `fk_ref` is `None` when the parent table does not
/// exist, so no parent row can match.
#[expect(clippy::too_many_arguments)]
pub(in crate::translate) fn emit_fk_child_decrement_for_key(
    program: &mut ProgramBuilder,
    child_tbl: &BTreeTable,
    child_cursor_id: usize,
    child_rowid_reg: usize,
    fk: &ForeignKey,
    fk_ref: Option<&ResolvedFkRef>,
    on_missing: MissingParentOfOldKey,
    database_id: usize,
    resolver: &Resolver,
) -> crate::Result<()> {
    let counter = resolver.fk_counter(fk);
    let emit_on_missing = |program: &mut ProgramBuilder, skip: BranchOffset| match on_missing {
        MissingParentOfOldKey::Decrement => emit_guarded_fk_decrement(program, skip, counter),
        MissingParentOfOldKey::Record { reg } => {
            program.emit_insn(Insn::Integer {
                value: 1,
                dest: reg,
            });
        }
    };
    let skip_decrement = program.allocate_label();
    // Skip column reads and parent probes when the counter is already zero.
    program.emit_insn(Insn::FkIfZero {
        counter,
        target_pc: skip_decrement,
    });

    let child_positions: Vec<usize> = fk
        .child_columns
        .iter()
        .map(|cname| child_tbl.get_column(cname).unwrap().0)
        .collect();
    let child_key = emit_columns_and_dependencies(
        program,
        child_tbl,
        child_cursor_id,
        child_rowid_reg,
        child_positions.iter().copied(),
        resolver,
    )?;

    // Fast path: if any FK column is NULL can't be a violation
    for &pos in &child_positions {
        program.emit_insn(Insn::IsNull {
            reg: child_key.to_column_reg(pos),
            target_pc: skip_decrement,
        });
    }

    let Some(fk_ref) = fk_ref else {
        emit_on_missing(program, skip_decrement);
        program.preassign_label_to_next_insn(skip_decrement);
        return Ok(());
    };
    if fk_ref.parent_uses_rowid {
        // Probe parent table by rowid
        let parent_tbl = &fk_ref.parent_table;
        let pcur = open_read_table(program, parent_tbl, database_id);

        // A key that is not an integer cannot match a parent rowid, so the
        // parent is missing, and NotExists jumps there too
        let missing = program.allocate_label();
        let done = program.allocate_label();
        let child_value = emit_child_value_in_parent_form(
            program,
            resolver,
            child_tbl,
            &fk_ref.columns[0],
            child_key.to_column_reg(child_positions[0]),
            missing,
        )?;
        let tmpi = program.alloc_register();
        program.emit_insn(Insn::Copy {
            src_reg: child_value,
            dst_reg: tmpi,
            extra_amount: 0,
        });
        program.emit_insn(Insn::MustBeInt {
            reg: tmpi,
            target_pc: Some(missing),
        });

        program.emit_insn(Insn::NotExists {
            cursor: pcur,
            rowid_reg: tmpi,
            target_pc: missing,
        });

        // Parent FOUND, no decrement
        program.emit_insn(Insn::Close { cursor_id: pcur });
        program.emit_insn(Insn::Goto { target_pc: done });

        // Parent MISSING, decrement is guarded by FkIfZero to avoid underflow
        program.preassign_label_to_next_insn(missing);
        program.emit_insn(Insn::Close { cursor_id: pcur });
        emit_on_missing(program, done);
        program.preassign_label_to_next_insn(done);
    } else {
        // Probe parent unique index
        let parent_tbl = &fk_ref.parent_table;
        let idx = fk_ref.parent_unique_index.as_ref().expect("unique index");
        let icur = open_read_index(program, idx, database_id);

        // Build probe from current child row, in the stored form of the
        // parent columns, with the affinities of the parent index.
        let missing = program.allocate_label();
        let n = fk_ref.fk.child_columns.len();
        let probe = program.alloc_registers(n);
        for (i, &pos) in child_positions.iter().enumerate() {
            program.emit_insn(Insn::Copy {
                src_reg: child_key.to_column_reg(pos),
                dst_reg: probe + i,
                extra_amount: 0,
            });
        }

        emit_child_key_in_parent_form(
            program,
            resolver,
            child_tbl,
            &fk_ref.columns,
            probe,
            missing,
        )?;
        program.emit_insn(Insn::Affinity {
            start_reg: probe,
            count: std::num::NonZeroUsize::new(n).unwrap(),
            affinities: build_index_affinity_string(idx, parent_tbl),
        });

        let ok = program.allocate_label();
        program.emit_insn(Insn::Found {
            cursor_id: icur,
            target_pc: ok,
            record_reg: probe,
            num_regs: n,
        });
        program.preassign_label_to_next_insn(missing);
        program.emit_insn(Insn::Close { cursor_id: icur });
        emit_on_missing(program, ok);
        program.preassign_label_to_next_insn(ok);
        program.emit_insn(Insn::Close { cursor_id: icur });
    }
    program.preassign_label_to_next_insn(skip_decrement);
    Ok(())
}

#[expect(clippy::too_many_arguments)]
#[inline(never)]
fn emit_delete_insns<'a>(
    connection: &Arc<Connection>,
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx<'a>,
    table_references: &TableReferences,
    non_from_clause_subqueries: &mut [NonFromClauseSubquery],
    result_columns: &'a [ResultSetColumn],
    resolver: &Resolver,
    returning_buffer: Option<&ReturningBufferCtx>,
    checks_fks: bool,
    update_hook: bool,
) -> Result<()> {
    let table_reference = table_references.joined_tables().first().unwrap();
    if table_reference
        .virtual_table()
        .is_some_and(|t| t.readonly())
    {
        return Err(crate::LimboError::ReadOnly);
    }
    let internal_id = table_reference.internal_id;

    let cursor_id = match &table_reference.op {
        Operation::Scan { .. } => program.resolve_cursor_id(&CursorKey::table(internal_id)),
        Operation::Search(search) => match search {
            Search::RowidEq { .. }
            | Search::Seek { index: None, .. }
            | Search::InSeek { index: None, .. } => {
                program.resolve_cursor_id(&CursorKey::table(internal_id))
            }
            Search::Seek {
                index: Some(index), ..
            }
            | Search::InSeek {
                index: Some(index), ..
            } => program.resolve_cursor_id(&CursorKey::index(internal_id, index.clone())),
        },
        Operation::IndexMethodQuery(query) => {
            program.resolve_cursor_id(&CursorKey::index(internal_id, query.index.clone()))
        }
        Operation::HashJoin(_) => {
            unreachable!("access through HashJoin is not supported for delete statements")
        }
        Operation::MultiIndexScan(_) => {
            unreachable!("access through MultiIndexScan is not supported for delete statements")
        }
    };
    let btree_table = table_reference.btree();
    let namespace = table_reference.namespace;
    let main_table_cursor_id = program.resolve_cursor_id(&CursorKey::table(internal_id));
    let iteration_index = table_reference.op.index();
    let has_returning = !result_columns.is_empty();
    let has_delete_triggers = btree_table.as_ref().is_some_and(|btree_table| {
        delete_fires_triggers(program, &t_ctx.resolver, namespace, btree_table, connection)
    });

    let cols_len = table_reference.columns().len();
    let (columns_start_reg, rowid_reg): (Option<usize>, usize) = {
        // An index can supply all values without moving the table cursor.
        // SQLite finishes the deferred move before it reads the row for deletion.
        if iteration_index.is_some() {
            program.emit_insn(Insn::FinishSeek {
                cursor_id: main_table_cursor_id,
            });
        }
        // Get rowid for RETURNING
        let rowid_reg = program.alloc_register();
        program.emit_insn(Insn::RowId {
            cursor_id: main_table_cursor_id,
            dest: rowid_reg,
        });
        if table_reference.virtual_table().is_some() {
            // VUpdate requires a NULL second argument ("new rowid") for deletion
            let new_rowid_reg = program.alloc_register();
            program.emit_insn(Insn::Null {
                dest: new_rowid_reg,
                dest_end: None,
            });
        }

        if !has_returning && !has_delete_triggers {
            (None, rowid_reg)
        } else {
            // Allocate registers for column values
            let columns_start_reg = program.alloc_registers(cols_len);

            // Read all column values from the row to be deleted
            emit_deleted_row(
                program,
                table_references,
                table_reference,
                main_table_cursor_id,
                columns_start_reg,
                resolver,
            )?;

            (Some(columns_start_reg), rowid_reg)
        }
    };

    // Capture iteration index key values BEFORE deleting the main table row,
    // since the main table cursor will be invalidated after deletion.
    let iteration_idx_delete_ctx = if let Some(index) = iteration_index {
        let iteration_index_cursor =
            program.resolve_cursor_id(&CursorKey::index(internal_id, index.clone()));
        let num_regs = index.columns.len() + 1;
        let start_reg = program.alloc_registers(num_regs);
        for reg_offset in 0..index.columns.len() {
            emit_index_column_value_old_image(
                program,
                &t_ctx.resolver,
                table_references,
                main_table_cursor_id,
                internal_id,
                index,
                reg_offset,
                start_reg + reg_offset,
            )?;
        }
        program.emit_insn(Insn::RowId {
            cursor_id: main_table_cursor_id,
            dest: start_reg + num_regs - 1,
        });
        Some((iteration_index_cursor, start_reg, num_regs))
    } else {
        None
    };

    emit_delete_row_common(
        connection,
        program,
        t_ctx,
        table_references,
        non_from_clause_subqueries,
        result_columns,
        table_reference,
        rowid_reg,
        columns_start_reg,
        main_table_cursor_id,
        iteration_index,
        Some(cursor_id), // Use the cursor_id from the operation for virtual tables
        returning_buffer,
        checks_fks,
        update_hook,
    )?;

    // Delete from the iteration index after deleting from the main table,
    // using the key values captured above.
    if let Some((iteration_index_cursor, start_reg, num_regs)) = iteration_idx_delete_ctx {
        program.emit_insn(Insn::IdxDelete {
            start_reg,
            num_regs,
            cursor_id: iteration_index_cursor,
            raise_error_if_no_matching_entry: true,
        });
    }
    Ok(())
}

/// Common deletion logic shared between normal DELETE and RowSet-based DELETE.
///
/// Parameters:
/// - `rowid_reg`: Register containing the rowid of the row to delete
/// - `columns_start_reg`: Start register containing column values (already read)
/// - `skip_iteration_index`: If Some(index), skip deleting from this index (used when iterating over an index)
/// - `virtual_table_cursor_id`: If Some, use this cursor for virtual table deletion
/// - `checks_fks`: [crate::translate::plan::DeletePlan::checks_fks] of the
///   DELETE
/// - `update_hook`: [crate::translate::plan::DeletePlan::update_hook] of the
///   DELETE
#[expect(clippy::too_many_arguments)]
fn emit_delete_row_common(
    connection: &Arc<Connection>,
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    table_references: &TableReferences,
    non_from_clause_subqueries: &mut [NonFromClauseSubquery],
    result_columns: &[ResultSetColumn],
    table_reference: &JoinedTable,
    rowid_reg: usize,
    columns_start_reg: Option<usize>, // must be provided when there are triggers or RETURNING
    main_table_cursor_id: usize,
    skip_iteration_index: Option<&Arc<crate::schema::Index>>,
    virtual_table_cursor_id: Option<usize>,
    returning_buffer: Option<&ReturningBufferCtx>,
    checks_fks: bool,
    update_hook: bool,
) -> Result<()> {
    let internal_id = table_reference.internal_id;
    let table_name = table_reference.table.legacy_name();

    // Phase 1: Before Delete - cancel the violations of the row's own child
    // keys, build parent key registers and handle NoAction/Restrict.
    // CASCADE/SetNull/SetDefault actions are prepared but deferred until after Delete.
    let prepared_fk_actions = if checks_fks {
        ForeignKeyActions::prepare_fk_delete_actions(
            program,
            &mut t_ctx.resolver,
            &table_name,
            main_table_cursor_id,
            rowid_reg,
            table_reference.namespace,
        )?
    } else {
        ForeignKeyActions::default()
    };

    if table_reference.virtual_table().is_some() {
        let conflict_action = 0u16;
        let cursor_id = virtual_table_cursor_id.unwrap_or(main_table_cursor_id);

        program.emit_insn(Insn::VUpdate {
            cursor_id,
            arg_count: 2,
            start_reg: rowid_reg,
            conflict_action,
        });
    } else {
        // Delete from the indexes that the DELETE writes, before the main
        // table.
        let delete_namespace = table_reference.namespace;
        let all_indices =
            indexes_written_by_delete(program, &t_ctx.resolver, delete_namespace, &table_name);

        // Get indexes to delete from (skip the iteration index if specified)
        let indexes_to_delete = all_indices
            .iter()
            .filter(|index| {
                skip_iteration_index
                    .as_ref()
                    .is_none_or(|skip_idx| !Arc::ptr_eq(skip_idx, index))
            })
            .map(|index| {
                (
                    index.clone(),
                    program.resolve_cursor_id(&CursorKey::index(internal_id, index.clone())),
                )
            })
            .collect::<Vec<_>>();

        for (index, index_cursor_id) in indexes_to_delete {
            let skip_delete_label = emit_partial_index_where_old_image(
                program,
                &t_ctx.resolver,
                table_references,
                main_table_cursor_id,
                internal_id,
                &index,
            )?
            .map(|where_reg| {
                let skip_label = program.allocate_label();
                program.emit_insn(Insn::IfNot {
                    reg: where_reg,
                    jump_if_null: true,
                    target_pc: skip_label,
                });
                skip_label
            });
            let num_regs = index.columns.len() + 1;
            let start_reg = program.alloc_registers(num_regs);
            for reg_offset in 0..index.columns.len() {
                emit_index_column_value_old_image(
                    program,
                    &t_ctx.resolver,
                    table_references,
                    main_table_cursor_id,
                    internal_id,
                    &index,
                    reg_offset,
                    start_reg + reg_offset,
                )?;
            }
            program.emit_insn(Insn::RowId {
                cursor_id: main_table_cursor_id,
                dest: start_reg + num_regs - 1,
            });
            program.emit_insn(Insn::IdxDelete {
                start_reg,
                num_regs,
                cursor_id: index_cursor_id,
                raise_error_if_no_matching_entry: true,
            });
            if let Some(label) = skip_delete_label {
                program.preassign_label_to_next_insn(label);
            }
        }

        // Emit update in the CDC table if necessary (before DELETE updated the table)
        if let Some(cdc_cursor_id) = t_ctx.cdc_cursor_id {
            let columns = table_reference.table.columns();
            emit_cdc_delete(
                program,
                &t_ctx.resolver,
                cdc_cursor_id,
                columns,
                main_table_cursor_id,
                rowid_reg,
                &table_name,
            )?;
        }

        emit_preupdate(
            program,
            &t_ctx.resolver,
            main_table_cursor_id,
            RowChange::Delete,
            None,
        );
        program.emit_insn(Insn::Delete {
            cursor_id: main_table_cursor_id,
            table_name: table_name.into(),
            is_part_of_update: false,
            update_hook,
        });
    }

    // Emit RETURNING after the row is deleted, but against the cached OLD row image.
    // This matches SQLite: target-table scans inside RETURNING see the post-delete table
    // state, while direct column references still resolve to the deleted row.
    if !result_columns.is_empty() {
        let columns_start_reg = columns_start_reg
            .expect("columns_start_reg must be provided when there are triggers or RETURNING");
        let delete_layout = ColumnLayout::Identity {
            column_count: table_reference.columns().len(),
        };
        let cache_state = seed_returning_row_image_in_cache(
            table_references,
            columns_start_reg,
            rowid_reg,
            &mut t_ctx.resolver,
            &delete_layout,
        )?;
        let result: Result<()> = (|| {
            for subquery in non_from_clause_subqueries
                .iter_mut()
                .filter(|s| !s.has_been_evaluated() && s.is_post_write_returning())
            {
                let rerun_for_target_scan =
                    subquery.reads_table(table_reference.namespace, table_reference.table.name());
                let subquery_plan = subquery.consume_plan(EvalAt::Loop(0));
                emit_non_from_clause_subquery(
                    program,
                    &t_ctx.resolver,
                    *subquery_plan,
                    &subquery.query_type,
                    subquery.correlated || rerun_for_target_scan,
                )?;
            }
            Ok(())
        })();
        restore_returning_row_image_in_cache(&mut t_ctx.resolver, cache_state);
        result?;
        emit_returning_results(
            program,
            table_references,
            result_columns,
            columns_start_reg,
            rowid_reg,
            &mut t_ctx.resolver,
            returning_buffer,
            &delete_layout,
        )?;
    }

    // Phase 2: After Delete - fire CASCADE/SetNull/SetDefault FK actions.
    // Per SQLite docs, the parent row must be deleted before FK cascade actions fire,
    // so triggers during cascade see the parent row as already deleted.
    {
        let delete_db_id = table_reference.namespace.database_id;
        prepared_fk_actions.fire_prepared_fk_delete_actions(
            program,
            &mut t_ctx.resolver,
            connection,
            delete_db_id,
        )?;
    }

    Ok(())
}

#[expect(clippy::too_many_arguments)]
/// Helper function to delete a row when we've already seeked to it (e.g., from a RowSet).
/// This is similar to emit_delete_insns but assumes the cursor is already positioned at the row.
#[inline(never)]
fn emit_delete_insns_when_triggers_present(
    connection: &Arc<Connection>,
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    table_references: &TableReferences,
    non_from_clause_subqueries: &mut [NonFromClauseSubquery],
    result_columns: &[ResultSetColumn],
    rowid_reg: usize,
    main_table_cursor_id: usize,
    resolver: &Resolver,
    returning_buffer: Option<&ReturningBufferCtx>,
    checks_fks: bool,
    update_hook: bool,
) -> Result<()> {
    // Seek to the rowid and delete it
    let skip_not_found_label = program.allocate_label();

    // Skip if row with rowid pulled from the rowset does not exist in the table.
    program.emit_insn(Insn::NotExists {
        cursor: main_table_cursor_id,
        rowid_reg,
        target_pc: skip_not_found_label,
    });

    let table_reference = table_references.joined_tables().first().unwrap();
    if table_reference
        .virtual_table()
        .is_some_and(|t| t.readonly())
    {
        return Err(crate::LimboError::ReadOnly);
    }
    let btree_table = table_reference.btree();
    let namespace = table_reference.namespace;
    let has_returning = !result_columns.is_empty();
    let has_delete_triggers = btree_table.as_ref().is_some_and(|btree_table| {
        delete_fires_triggers(program, &t_ctx.resolver, namespace, btree_table, connection)
    });
    let cols_len = table_reference.columns().len();

    let columns_start_reg = if !has_returning && !has_delete_triggers {
        None
    } else {
        let columns_start_reg = program.alloc_registers(cols_len);
        emit_deleted_row(
            program,
            table_references,
            table_reference,
            main_table_cursor_id,
            columns_start_reg,
            resolver,
        )?;
        Some(columns_start_reg)
    };

    let cols_len = table_reference.columns().len();

    // The DELETE as the statement that fires the triggers, when it fires any.
    let firing = btree_table
        .as_ref()
        .filter(|_| has_delete_triggers)
        .map(|btree_table| delete_firing_statement(btree_table, namespace));

    // Fire BEFORE DELETE triggers
    if let Some(firing) = &firing {
        let before_triggers = t_ctx.resolver.triggers().of(firing, TriggerTime::Before)?;
        if !before_triggers.is_empty() {
            let columns_start_reg = columns_start_reg
                .expect("columns_start_reg must be provided when there are triggers or RETURNING");
            let old_registers = (0..cols_len)
                .map(|i| columns_start_reg + i)
                .chain(std::iter::once(rowid_reg))
                .collect::<Vec<_>>();
            // A DELETE has no NEW row.
            let row = FiringRow::new(None, Some(old_registers), skip_not_found_label);
            fire_triggers(program, &mut t_ctx.resolver, firing, &before_triggers, &row)?;
        }

        // The BEFORE DELETE triggers may have changed the table or deleted
        // this row, so seek the row again.
        program.emit_insn(Insn::NotExists {
            cursor: main_table_cursor_id,
            rowid_reg,
            target_pc: skip_not_found_label,
        });
    }

    emit_delete_row_common(
        connection,
        program,
        t_ctx,
        table_references,
        non_from_clause_subqueries,
        result_columns,
        table_reference,
        rowid_reg,
        columns_start_reg,
        main_table_cursor_id,
        None, // Don't skip any indexes when deleting from RowSet
        None, // Use main_table_cursor_id for virtual tables
        returning_buffer,
        checks_fks,
        update_hook,
    )?;

    // Fire AFTER DELETE triggers
    if let Some(firing) = &firing {
        let after_triggers = t_ctx.resolver.triggers().of(firing, TriggerTime::After)?;
        if !after_triggers.is_empty() {
            let columns_start_reg = columns_start_reg
                .expect("columns_start_reg must be provided when there are triggers or RETURNING");
            let old_registers = (0..cols_len)
                .map(|i| columns_start_reg + i)
                .chain(std::iter::once(rowid_reg))
                .collect::<Vec<_>>();
            let row = FiringRow::new(None, Some(old_registers), skip_not_found_label);
            fire_triggers(program, &mut t_ctx.resolver, firing, &after_triggers, &row)?;
        }
    }

    program.preassign_label_to_next_insn(skip_not_found_label);

    Ok(())
}

/// This DELETE as the statement that fires the triggers of `table`, which is
/// in `namespace`. A DELETE always fires its triggers with the default
/// conflict resolution, never the enclosing statement's OR clause: SQLite
/// codes row-delete triggers with OE_Default (delete.c). So a plain INSERT
/// inside such a trigger aborts on a constraint violation even when an outer
/// UPDATE/INSERT OR REPLACE is what ultimately fired this DELETE.
fn delete_firing_statement(
    table: &Arc<BTreeTable>,
    namespace: NamespaceRef,
) -> FiringStatement<'_> {
    FiringStatement {
        table,
        namespace,
        event: FiringEvent::Delete,
        conflict_override: None,
    }
}

/// The indexes of `table_name` that a DELETE of its rows writes.
///
/// The DELETE that DROP TABLE runs writes no index of the table when no
/// program reads the indexes before DROP TABLE destroys them (see
/// [crate::vdbe::builder::DroppedTableIndexes]). When a program can read them,
/// that DELETE still leaves out the index methods. An index method permits one
/// writer per statement, and the program of a foreign key action of the table
/// on itself must be that writer.
pub(in crate::translate) fn indexes_written_by_delete(
    program: &ProgramBuilder,
    resolver: &Resolver,
    namespace: NamespaceRef,
    table_name: &str,
) -> Vec<Arc<Index>> {
    if program.flags.skips_indexes_of_dropped_table() {
        return Vec::new();
    }

    let skips_index_methods = program.flags.deletes_rows_of_dropped_table();
    resolver.with_schema(namespace.database_id, |s| {
        s.get_indices(namespace.id, table_name)
            .filter(|index| !skips_index_methods || index.index_method.is_none())
            .cloned()
            .collect()
    })
}

fn emit_deleted_row(
    program: &mut ProgramBuilder,
    table_references: &TableReferences,
    table: &JoinedTable,
    cursor_id: usize,
    columns_start_reg: usize,
    resolver: &Resolver,
) -> Result<()> {
    let column_regs: Vec<usize> =
        (columns_start_reg..columns_start_reg + table.columns().len()).collect();
    match table.btree() {
        Some(btree_table) => {
            emit_row_from_cursor(program, &btree_table, cursor_id, &column_regs, resolver)
        }
        None => {
            for (i, column) in table.columns().iter().enumerate() {
                emit_table_column(
                    program,
                    cursor_id,
                    table.internal_id,
                    table_references,
                    column,
                    i,
                    column_regs[i],
                    resolver,
                )?;
            }
            Ok(())
        }
    }
}

/// Emit the delete half of `OR REPLACE` conflict resolution during an INSERT
/// or an UPDATE.
///
/// When the new row would violate a UNIQUE or PRIMARY KEY constraint and
/// `OR REPLACE` is in effect, the existing conflicting row must be removed
/// before the new row is written. The table cursor must be on that row, and
/// `conflicting_rowid_reg` must hold its rowid. This function removes the
/// row's entries from the indexes in `index_cursors`, writes the CDC record
/// of the delete, deletes the btree row itself, and, when foreign keys are
/// enabled, prepares and fires the foreign key actions and child counter
/// decrements. With PRAGMA recursive_triggers, it also fires the DELETE
/// triggers of the table, as SQLite's sqlite3GenerateRowDelete does: the
/// BEFORE triggers before the delete, and the AFTER triggers after the foreign
/// key actions. `recheck_after_replace_reg`, when provided, is set to 1 after
/// the delete, also when a trigger skipped it.
#[expect(clippy::too_many_arguments)]
pub(in crate::translate) fn emit_replace_delete(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    connection: &Arc<Connection>,
    table_references: &TableReferences,
    table: &Arc<BTreeTable>,
    table_internal_id: TableInternalId,
    table_cursor_id: usize,
    namespace: NamespaceRef,
    index_cursors: &[(Arc<Index>, usize)],
    conflicting_rowid_reg: usize,
    cdc_cursor_id: Option<usize>,
    recheck_after_replace_reg: Option<usize>,
) -> Result<()> {
    // The end of the delete. A BEFORE trigger can delete the row, and a
    // trigger can raise IGNORE: then the code continues here.
    let delete_done = program.allocate_label();
    let triggers = if replace_fires_delete_triggers(program, resolver, namespace, table, connection)
    {
        Some(emit_replace_delete_before_triggers(
            program,
            resolver,
            table,
            table_cursor_id,
            namespace,
            conflicting_rowid_reg,
            delete_done,
        )?)
    } else {
        None
    };
    let table_name = table.name.key();
    let prepared_fk_actions = if connection.foreign_keys_enabled() {
        ForeignKeyActions::prepare_fk_delete_actions(
            program,
            resolver,
            &table_name,
            table_cursor_id,
            conflicting_rowid_reg,
            namespace,
        )?
    } else {
        ForeignKeyActions::default()
    };

    for (index, index_cursor_id) in index_cursors {
        let skip_delete_label = emit_partial_index_where_old_image(
            program,
            resolver,
            table_references,
            table_cursor_id,
            table_internal_id,
            index,
        )?
        .map(|where_reg| {
            let label = program.allocate_label();
            program.emit_insn(Insn::IfNot {
                reg: where_reg,
                target_pc: label,
                jump_if_null: true,
            });
            label
        });
        let num_regs = index.columns.len() + 1;
        let start_reg = program.alloc_registers(num_regs);
        for reg_offset in 0..index.columns.len() {
            emit_index_column_value_old_image(
                program,
                resolver,
                table_references,
                table_cursor_id,
                table_internal_id,
                index,
                reg_offset,
                start_reg + reg_offset,
            )?;
        }
        program.emit_insn(Insn::Copy {
            src_reg: conflicting_rowid_reg,
            dst_reg: start_reg + num_regs - 1,
            extra_amount: 0,
        });
        program.emit_insn(Insn::IdxDelete {
            start_reg,
            num_regs,
            cursor_id: *index_cursor_id,
            raise_error_if_no_matching_entry: true,
        });
        if let Some(label) = skip_delete_label {
            program.preassign_label_to_next_insn(label);
        }
    }

    if let Some(cdc_cursor_id) = cdc_cursor_id {
        emit_cdc_delete(
            program,
            resolver,
            cdc_cursor_id,
            table.columns(),
            table_cursor_id,
            conflicting_rowid_reg,
            &table_name,
        )?;
    }

    // As in SQLite, the pre-update hook sees the rows that REPLACE deletes,
    // and the update hook does not.
    emit_preupdate(program, resolver, table_cursor_id, RowChange::Delete, None);
    program.emit_insn(Insn::Delete {
        cursor_id: table_cursor_id,
        table_name: table_name.into(),
        is_part_of_update: true,
        update_hook: false,
    });

    prepared_fk_actions.fire_prepared_fk_delete_actions(
        program,
        resolver,
        connection,
        namespace.database_id,
    )?;
    if let Some(old_row) = triggers {
        let firing = replace_delete_firing_statement(table, namespace);
        let after_triggers = resolver.triggers().of(&firing, TriggerTime::After)?;
        let row = FiringRow::new(None, Some(old_row), delete_done);
        fire_triggers(program, resolver, &firing, &after_triggers, &row)?;
    }
    program.preassign_label_to_next_insn(delete_done);
    if let Some(recheck_reg) = recheck_after_replace_reg {
        program.emit_insn(Insn::Integer {
            value: 1,
            dest: recheck_reg,
        });
    }

    Ok(())
}

/// Whether the rows that REPLACE deletes from `table`, which is in
/// `namespace`, fire the DELETE triggers of the table. As in SQLite
/// (sqlite3GenerateConstraintChecks in insert.c), they fire them only with
/// PRAGMA recursive_triggers.
pub(in crate::translate) fn replace_fires_delete_triggers(
    program: &ProgramBuilder,
    resolver: &Resolver,
    namespace: NamespaceRef,
    table: &BTreeTable,
    connection: &Connection,
) -> bool {
    resolver.fork_shared.trigger_bodies.recursive()
        && delete_fires_triggers(program, resolver, namespace, table, connection)
}

/// Whether a DELETE of a row of `table` fires triggers. The DELETE that DROP
/// TABLE runs does not fire them.
pub(in crate::translate) fn delete_fires_triggers(
    program: &ProgramBuilder,
    resolver: &Resolver,
    namespace: NamespaceRef,
    table: &BTreeTable,
    connection: &Connection,
) -> bool {
    !program.flags.deletes_rows_of_dropped_table()
        && has_triggers_including_temp(
            resolver,
            namespace,
            TriggerEvent::Delete,
            None,
            table,
            connection,
        )
}

/// Emits the start of a delete of [emit_replace_delete] that fires the DELETE
/// triggers of `table`: the OLD row from the table cursor, the BEFORE
/// triggers, and a new seek of the row, which a BEFORE trigger can delete or
/// move. Jumps to `delete_done` if the row is gone. Returns the registers of
/// the OLD row: one for each column, then the rowid.
fn emit_replace_delete_before_triggers(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    table: &Arc<BTreeTable>,
    table_cursor_id: usize,
    namespace: NamespaceRef,
    conflicting_rowid_reg: usize,
    delete_done: BranchOffset,
) -> Result<Vec<usize>> {
    let columns_len = table.columns().len();
    let columns_start_reg = program.alloc_registers(columns_len);
    let column_regs: Vec<usize> = (columns_start_reg..columns_start_reg + columns_len).collect();
    emit_row_from_cursor(program, table, table_cursor_id, &column_regs, resolver)?;
    let old_row: Vec<usize> = column_regs
        .into_iter()
        .chain(std::iter::once(conflicting_rowid_reg))
        .collect();
    let firing = replace_delete_firing_statement(table, namespace);
    let before_triggers = resolver.triggers().of(&firing, TriggerTime::Before)?;
    if !before_triggers.is_empty() {
        let row = FiringRow::new(None, Some(old_row.clone()), delete_done);
        fire_triggers(program, resolver, &firing, &before_triggers, &row)?;
        program.emit_insn(Insn::NotExists {
            cursor: table_cursor_id,
            rowid_reg: conflicting_rowid_reg,
            target_pc: delete_done,
        });
    }
    Ok(old_row)
}

/// The delete of a row that REPLACE runs, as the statement that fires the
/// triggers of `table`, which is in `namespace`. SQLite fires these triggers
/// with the REPLACE conflict resolution (sqlite3GenerateConstraintChecks in
/// insert.c), so the statements of their bodies take it.
fn replace_delete_firing_statement(
    table: &Arc<BTreeTable>,
    namespace: NamespaceRef,
) -> FiringStatement<'_> {
    FiringStatement {
        table,
        namespace,
        event: FiringEvent::Delete,
        conflict_override: Some(ResolveType::Replace),
    }
}
