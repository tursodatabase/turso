use super::{emit_columns_and_dependencies, Resolver, Result, TranslateCtx};
use crate::ast::{TableInternalId, TriggerEvent};
use crate::namespace::NamespaceRef;
use crate::translate::code::{delete_row_of, delete_virtual_row, row_exists, rowset, Code, Rows};
use crate::{
    emit_explain,
    schema::{BTreeTable, ColumnLayout, ForeignKey, Index, ResolvedFkRef},
    sync::Arc,
    translate::{
        code::{rowid, Expr},
        emitter::{
            emit_cdc_autocommit_commit, emit_cdc_delete, emit_index_column_value_old_image,
            emit_program_for_select, gencol::emit_row_from_cursor, has_triggers_including_temp,
            index_entry_delete, prepare_cdc_if_necessary, OperationMode, TriggerTime,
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
use std::cell::RefCell;
use std::rc::Rc;
use tracing::{instrument, Level};
use turso_macros::{turso_assert, vdbe};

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

        let rowid_reg = program.alloc_register();
        if table_ref.table.virtual_table().is_some() {
            // VUpdate requires a NULL second argument ("new rowid") for deletion
            let new_rowid_reg = program.alloc_register();
            program.emit_insn(Insn::Null {
                dest: new_rowid_reg,
                dest_end: None,
            });
        }

        // Delete the row of each rowid of the RowSet.
        let t_ctx: &mut TranslateCtx = &mut t_ctx;
        let table_references = &plan.table_references;
        let subqueries = &mut plan.non_from_clause_subqueries;
        let result_columns = &plan.result_columns;
        let checks_fks = plan.checks_fks;
        let returning_buffer = returning_buffer.as_ref();
        let code = vdbe! {
            for rowid in rowset(rowset_reg).read_into(rowid_reg) {
                emit(|program| emit_delete_insns_when_triggers_present(
                    connection,
                    program,
                    t_ctx,
                    table_references,
                    subqueries,
                    result_columns,
                    rowid_reg,
                    table_cursor_id,
                    resolver,
                    returning_buffer,
                    checks_fks,
                ));
            }
        };
        code.emit(program)?;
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

        emit_child_key_in_parent_form(program, resolver, child_tbl, &fk_ref.columns, probe)?;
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

    // The scan of a B-tree index leaves its cursor on the entry of this row, so Delete needs no
    // key. An index method needs the key, which must be read before the row is deleted.
    let index_method_key = match iteration_index {
        Some(index) if index.index_method.is_some() => {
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
            Some((start_reg, num_regs))
        }
        _ => None,
    };

    let cdc_cursor_id = t_ctx.cdc_cursor_id;
    let resolver_of_delete = RefCell::new(&mut t_ctx.resolver);
    row_delete(
        connection,
        program,
        &resolver_of_delete,
        cdc_cursor_id,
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
    )
    .emit(program)?;

    // Delete from the iteration index after deleting from the main table.
    if let Some(index) = iteration_index {
        let cursor_id = program.resolve_cursor_id(&CursorKey::index(internal_id, index.clone()));
        program.emit_insn(match index_method_key {
            Some((start_reg, num_regs)) => Insn::IdxDelete {
                start_reg,
                num_regs,
                cursor_id,
                raise_error_if_no_matching_entry: true,
            },
            None => Insn::Delete {
                cursor_id,
                table_name: index.name.as_str().into(),
                // The change counter counts the row of the table, and not its index entries.
                is_part_of_update: true,
            },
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
#[expect(clippy::too_many_arguments)]
fn row_delete<'a>(
    connection: &'a Arc<Connection>,
    program: &ProgramBuilder,
    resolver: &'a RefCell<&mut Resolver>,
    cdc_cursor_id: Option<usize>,
    table_references: &'a TableReferences,
    non_from_clause_subqueries: &'a mut [NonFromClauseSubquery],
    result_columns: &'a [ResultSetColumn],
    table_reference: &'a JoinedTable,
    rowid_reg: usize,
    columns_start_reg: Option<usize>, // must be provided when there are triggers or RETURNING
    main_table_cursor_id: usize,
    skip_iteration_index: Option<&Arc<crate::schema::Index>>,
    virtual_table_cursor_id: Option<usize>,
    returning_buffer: Option<&'a ReturningBufferCtx>,
    checks_fks: bool,
) -> Code<'a> {
    let internal_id = table_reference.internal_id;
    let is_virtual = table_reference.virtual_table().is_some();
    let virtual_cursor_id = virtual_table_cursor_id.unwrap_or(main_table_cursor_id);

    // The indexes that the DELETE writes, without the index that the DELETE
    // iterates over.
    let indexes = if is_virtual {
        Vec::new()
    } else {
        indexes_written_by_delete(
            program,
            &resolver.borrow(),
            table_reference.namespace,
            &table_reference.table.legacy_name(),
        )
        .into_iter()
        .filter(|index| skip_iteration_index.is_none_or(|skip_idx| !Arc::ptr_eq(skip_idx, index)))
        .map(|index| {
            let cursor_id =
                program.resolve_cursor_id(&CursorKey::index(internal_id, index.clone()));
            (index, cursor_id)
        })
        .collect::<Vec<_>>()
    };

    // The first emitter prepares the foreign key actions, and the last one
    // fires them.
    let fk_actions = Rc::new(RefCell::new(ForeignKeyActions::default()));
    let prepared_fk_actions = fk_actions.clone();

    vdbe! {
        // Before the delete: cancel the violations of the child keys of the
        // row, build the parent key registers and handle NO ACTION and
        // RESTRICT. CASCADE, SET NULL and SET DEFAULT wait until the row is
        // deleted.
        if {checks_fks} {
            emit(|program| {
                let actions = ForeignKeyActions::prepare_fk_delete_actions(
                    program,
                    &mut resolver.borrow_mut(),
                    &table_reference.table.legacy_name(),
                    main_table_cursor_id,
                    rowid_reg,
                    table_reference.namespace,
                )?;
                prepared_fk_actions.replace(actions);
                Ok(())
            });
        }

        if {is_virtual} {
            delete_virtual_row(virtual_cursor_id, rowid_reg);
        } else {
            // The index entries go before the row of the table.
            emit(|program| {
                for (index, index_cursor_id) in indexes {
                    index_entry_delete(
                        &resolver.borrow(),
                        table_references,
                        main_table_cursor_id,
                        internal_id,
                        &index,
                        index_cursor_id,
                        rowid(main_table_cursor_id),
                    )
                    .emit(program)?;
                }
                Ok(())
            });
            // The CDC table gets the row before the delete removes it.
            if let Some(cdc_cursor_id) = cdc_cursor_id {
                emit(|program| emit_cdc_delete(
                    program,
                    &resolver.borrow(),
                    cdc_cursor_id,
                    table_reference.table.columns(),
                    main_table_cursor_id,
                    rowid_reg,
                    &table_reference.table.legacy_name(),
                ));
            }
            delete_row_of(main_table_cursor_id);
        }

        // RETURNING runs after the row is deleted, but against the cached
        // OLD row image. This matches SQLite: target-table scans inside
        // RETURNING see the post-delete table state, while direct column
        // references still resolve to the deleted row.
        if {!result_columns.is_empty()} {
            emit(|program| {
                let mut resolver = resolver.borrow_mut();
                let resolver: &mut Resolver = &mut resolver;
                let columns_start_reg = columns_start_reg.expect(
                    "columns_start_reg must be provided when there are triggers or RETURNING",
                );
                let delete_layout = ColumnLayout::Identity {
                    column_count: table_reference.columns().len(),
                };
                let cache_state = seed_returning_row_image_in_cache(
                    table_reference,
                    columns_start_reg,
                    rowid_reg,
                    resolver,
                    &delete_layout,
                )?;
                let result: Result<()> = (|| {
                    for subquery in non_from_clause_subqueries
                        .iter_mut()
                        .filter(|s| !s.has_been_evaluated() && s.is_post_write_returning())
                    {
                        let rerun_for_target_scan = subquery
                            .reads_table(table_reference.namespace, table_reference.table.name());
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
                result?;
                emit_returning_results(
                    program,
                    table_references,
                    table_reference,
                    result_columns,
                    columns_start_reg,
                    rowid_reg,
                    resolver,
                    returning_buffer,
                    &delete_layout,
                )
            });
        }

        // After the delete: fire the CASCADE, SET NULL and SET DEFAULT
        // actions. Per SQLite docs, the parent row must be deleted before
        // they fire, so triggers during a cascade see the parent row as
        // already deleted.
        emit(|program| fk_actions.take().fire_prepared_fk_delete_actions(
            program,
            &mut resolver.borrow_mut(),
            connection,
            table_reference.namespace.database_id,
        ));
    }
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
) -> Result<()> {
    // The triggers jump to this label when they delete the row.
    let skip_not_found_label = program.allocate_label();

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

    let columns_start_reg =
        (has_returning || has_delete_triggers).then(|| program.alloc_registers(cols_len));
    // The registers of the OLD row for the triggers. A DELETE has no NEW row.
    let old_registers = || {
        let columns_start_reg = columns_start_reg
            .expect("columns_start_reg must be provided when there are triggers or RETURNING");
        (0..cols_len)
            .map(|i| columns_start_reg + i)
            .chain(std::iter::once(rowid_reg))
            .collect::<Vec<_>>()
    };

    // The DELETE as the statement that fires the triggers, when it fires any.
    let firing = btree_table
        .as_ref()
        .filter(|_| has_delete_triggers)
        .map(|btree_table| delete_firing_statement(btree_table, namespace));

    let cdc_cursor_id = t_ctx.cdc_cursor_id;
    let resolver_of_delete = RefCell::new(&mut t_ctx.resolver);
    let resolver_of_delete = &resolver_of_delete;
    let code = vdbe! {
        // A rowid of the RowSet can have no row in the table any more.
        for row in main_table_cursor_id.row_at(Expr::Register(rowid_reg)) {
            if let Some(columns_start_reg) = columns_start_reg {
                emit(|program| emit_deleted_row(
                    program,
                    table_references,
                    table_reference,
                    main_table_cursor_id,
                    columns_start_reg,
                    resolver,
                ));
            }
            if let Some(firing) = &firing {
                emit(|program| {
                    let before_triggers = resolver_of_delete
                        .borrow()
                        .triggers()
                        .of(firing, TriggerTime::Before)?;
                    if before_triggers.is_empty() {
                        return Ok(());
                    }
                    let row = FiringRow::new(None, Some(old_registers()), skip_not_found_label);
                    fire_triggers(
                        program,
                        &mut resolver_of_delete.borrow_mut(),
                        firing,
                        &before_triggers,
                        &row,
                    )
                });
                // The BEFORE DELETE triggers may have changed the table or
                // deleted this row, so find the row again.
                if !row_exists(main_table_cursor_id, reg(rowid_reg)) {
                    break;
                }
            }
            row_delete(
                connection,
                program,
                resolver_of_delete,
                cdc_cursor_id,
                table_references,
                non_from_clause_subqueries,
                result_columns,
                table_reference,
                rowid_reg,
                columns_start_reg,
                main_table_cursor_id,
                {None}, // Don't skip any indexes when deleting from RowSet
                {None}, // Use main_table_cursor_id for virtual tables
                returning_buffer,
                checks_fks,
            );
            if let Some(firing) = &firing {
                emit(|program| {
                    let after_triggers = resolver_of_delete
                        .borrow()
                        .triggers()
                        .of(firing, TriggerTime::After)?;
                    if after_triggers.is_empty() {
                        return Ok(());
                    }
                    let row = FiringRow::new(None, Some(old_registers()), skip_not_found_label);
                    fire_triggers(
                        program,
                        &mut resolver_of_delete.borrow_mut(),
                        firing,
                        &after_triggers,
                        &row,
                    )
                });
            }
        }
    };
    code.emit(program)?;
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
/// decrements. `recheck_after_replace_reg`, when provided, is set to 1 after
/// the delete.
#[expect(clippy::too_many_arguments)]
pub(in crate::translate) fn emit_replace_delete(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    connection: &Arc<Connection>,
    table_references: &TableReferences,
    table: &BTreeTable,
    table_internal_id: TableInternalId,
    table_cursor_id: usize,
    namespace: NamespaceRef,
    index_cursors: &[(Arc<Index>, usize)],
    conflicting_rowid_reg: usize,
    cdc_cursor_id: Option<usize>,
    recheck_after_replace_reg: Option<usize>,
) -> Result<()> {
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
        index_entry_delete(
            resolver,
            table_references,
            table_cursor_id,
            table_internal_id,
            index,
            *index_cursor_id,
            Expr::Register(conflicting_rowid_reg),
        )
        .emit(program)?;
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

    program.emit_insn(Insn::Delete {
        cursor_id: table_cursor_id,
        table_name: table_name.into(),
        is_part_of_update: true,
    });

    prepared_fk_actions.fire_prepared_fk_delete_actions(
        program,
        resolver,
        connection,
        namespace.database_id,
    )?;
    if let Some(recheck_reg) = recheck_after_replace_reg {
        program.emit_insn(Insn::Integer {
            value: 1,
            dest: recheck_reg,
        });
    }

    Ok(())
}
