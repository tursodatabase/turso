use crate::ast::{self, Expr, Literal, Name, QualifiedName, RefAct};
use compact_str::CompactString;

use super::{
    build_program, new_program_builder, translate_inner, ProgramBuilder, ProgramBuilderOpts,
};
use crate::alloc::StatementAllocationSite;
use crate::mvcc::database::read_set::{ColumnSource, CommitCheck, CursorMark, NewRowCheckColumn};
use crate::namespace::NamespaceRef;
use crate::translate::emitter::{
    delete::{
        emit_fk_child_decrement_for_key, emit_fk_child_decrement_on_delete, MissingParentOfOldKey,
    },
    emit_columns_and_dependencies, ForkShared,
};
use crate::translate::expr::{
    emit_stored_column, emit_typed_constraint_values_output, translate_expr_no_constant_opt,
    BindScope, NoConstantOptReason,
};
use crate::translate::plan::ColumnMask;
use crate::turso_assert;
use crate::{
    dialect::{ForeignKeyComparison, UnchangedChildKeyCheck},
    error::SQLITE_CONSTRAINT_FOREIGNKEY,
    schema::{
        BTreeTable, ColumnLayout, ForeignKey, ForeignKeyColumn, Index, ParentKeyColumn,
        ResolvedFkRef,
    },
    sync::{Arc, OnceLock, Weak},
    translate::{collate::CollationSeq, emitter::Resolver},
    vdbe::{
        affinity::Affinity,
        builder::{CursorType, QueryMode},
        insn::{CmpInsFlags, ConstraintInfo, FkCount, FkCounterKind, Insn, Subprogram},
        BranchOffset, PreparedProgram,
    },
    Connection, LimboError, Result,
};
use std::{cell::RefCell, num::NonZeroUsize, rc::Rc};

/// Tracks foreign-key action programs that are currently being compiled.
///
/// This is needed when generated foreign-key action SQL reaches the same
/// foreign-key action again before the first copy has finished compiling.
///
/// Example: in `t(id PRIMARY KEY, parent REFERENCES t(id) ON DELETE CASCADE)`,
/// deleting row `1` runs an action that deletes row `2`. Deleting row `2` must
/// run the same action again to delete row `3`. While compiling that action,
/// this stack lets the nested delete emit a call back to the action program
/// already being built.
///
/// A two-table cycle needs the same mechanism: table `a` cascades to `b`, and
/// `b` cascades back to `a`.
#[derive(Default)]
pub(super) struct FkActionCompileStack(RefCell<Vec<FkActionCompileStackEntry>>);

/// One foreign-key action program that is currently being compiled.
struct FkActionCompileStackEntry {
    /// The foreign key whose action program is being compiled.
    foreign_key: Arc<ForeignKey>,
    /// Whether the action started from a parent delete or a parent key update.
    parent_change: FkActionParentChange,
    /// The place where the finished action program will be stored.
    ///
    /// Recursive calls emitted during compilation hold a clone of this slot.
    slot: Arc<OnceLock<Weak<PreparedProgram>>>,
}

impl FkActionCompileStack {
    /// Find the unfinished action program for this foreign key and parent row change.
    ///
    /// Returning `Some` means the compiler is re-entering the same FK action.
    /// The caller should emit a recursive call to that in-progress program
    /// instead of compiling another copy of the action.
    fn find(
        &self,
        foreign_key: &Arc<ForeignKey>,
        parent_change: FkActionParentChange,
    ) -> Option<Arc<OnceLock<Weak<PreparedProgram>>>> {
        self.0
            .borrow()
            .iter()
            .find(|entry| {
                entry.parent_change == parent_change && Arc::ptr_eq(&entry.foreign_key, foreign_key)
            })
            .map(|entry| entry.slot.clone())
    }

    /// Remember that a foreign-key action program is being compiled, in the
    /// stack of `shared`.
    ///
    /// The returned guard removes the entry from the stack when compilation
    /// ends, including when compilation returns an error.
    fn push(
        shared: &Rc<ForkShared>,
        foreign_key: Arc<ForeignKey>,
        parent_change: FkActionParentChange,
    ) -> FkActionCompileStackGuard {
        let slot = Arc::new(OnceLock::new());
        shared
            .fk_action_compile_stack
            .0
            .borrow_mut()
            .push(FkActionCompileStackEntry {
                foreign_key,
                parent_change,
                slot: slot.clone(),
            });
        shared.trigger_bodies.start_fk_action();
        FkActionCompileStackGuard {
            shared: Rc::clone(shared),
            slot,
        }
    }

    /// Whether the innermost action program being compiled is the SET
    /// DEFAULT action of `foreign_key`.
    fn compiles_set_default_of(&self, foreign_key: &Arc<ForeignKey>) -> bool {
        self.0.borrow().last().is_some_and(|entry| {
            let action = match entry.parent_change {
                FkActionParentChange::Delete => foreign_key.on_delete,
                FkActionParentChange::Update => foreign_key.on_update,
            };

            Arc::ptr_eq(&entry.foreign_key, foreign_key) && action == RefAct::SetDefault
        })
    }

    /// Whether an action program of `foreign_key` is being compiled, also
    /// one that is not the innermost.
    fn compiles_an_action_of(&self, foreign_key: &Arc<ForeignKey>) -> bool {
        self.0
            .borrow()
            .iter()
            .any(|entry| Arc::ptr_eq(&entry.foreign_key, foreign_key))
    }
}

/// Removes a foreign-key action program from the compile stack when compilation ends.
struct FkActionCompileStackGuard {
    shared: Rc<ForkShared>,
    slot: Arc<OnceLock<Weak<PreparedProgram>>>,
}

impl Drop for FkActionCompileStackGuard {
    fn drop(&mut self) {
        let ended = self
            .shared
            .fk_action_compile_stack
            .0
            .borrow_mut()
            .pop()
            .expect("foreign-key action compilation stack underflow");
        debug_assert!(Arc::ptr_eq(&ended.slot, &self.slot));
        self.shared.trigger_bodies.end_fk_action();
    }
}

/// The parent-row change that started a foreign-key action.
///
/// Delete and update actions are different generated programs. A recursive
/// delete action must call the in-progress delete action, not an update action
/// for the same foreign key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FkActionParentChange {
    /// The parent row was deleted.
    Delete,
    /// The parent key was updated.
    Update,
}

/// Takes back one count of `counter` when it is above zero. The guard reads
/// only the counter that the decrement changes, so that the decrement never
/// takes back a violation that another counter counted.
#[inline]
pub(super) fn emit_guarded_fk_decrement(
    program: &mut ProgramBuilder,
    label: BranchOffset,
    counter: FkCounterKind,
) {
    program.emit_insn(Insn::FkIfZero {
        counter,
        target_pc: label,
    });
    program.emit_insn(Insn::FkCounter {
        count: FkCount::Repair,
        counter,
    });
}

pub(super) fn affected_parent_fks_for_update(
    resolver: &Resolver,
    table_btree: &BTreeTable,
    updated_positions: &ColumnMask,
    namespace: NamespaceRef,
) -> Result<crate::alloc::Vec<ResolvedFkRef>> {
    let mut affected_fks = resolver.with_schema(namespace.database_id, |s| {
        s.resolved_fks_referencing(namespace.id, table_btree.name.as_str())
    })?;
    let affected_positions = if affected_fks.iter().any(|fk| !fk.parent_uses_rowid) {
        table_btree.columns_affected_by_update(updated_positions)?
    } else {
        ColumnMask::default()
    };
    affected_fks.retain(|fk| {
        fk.parent_key_may_change_with_affected_columns(
            updated_positions,
            &affected_positions,
            table_btree,
        )
    });
    Ok(affected_fks)
}

/// Open a read cursor on an index and return its cursor id.
#[inline]
pub(super) fn open_read_index(
    program: &mut ProgramBuilder,
    idx: &Arc<Index>,
    db: usize,
    mark: CursorMark,
) -> Result<usize> {
    let icur = program.alloc_cursor_id(CursorType::BTreeIndex(idx.clone()));

    if let CursorMark::Check(check) = mark {
        program.check_at_commit(icur, check)?;
    }

    program.emit_insn(Insn::OpenRead {
        cursor_id: icur,
        root_page: idx.root_page,
        db,
    });

    Ok(icur)
}

/// Open a read cursor on a table and return its cursor id.
#[inline]
pub(super) fn open_read_table(
    program: &mut ProgramBuilder,
    tbl: &Arc<BTreeTable>,
    db: usize,
    mark: CursorMark,
) -> Result<usize> {
    let tcur = program.alloc_cursor_id(CursorType::BTreeTable(tbl.clone()));

    if let CursorMark::Check(check) = mark {
        program.check_at_commit(tcur, check)?;
    }

    program.emit_insn(Insn::OpenRead {
        cursor_id: tcur,
        root_page: tbl.root_page,
        db,
    });

    Ok(tcur)
}

/// Ends the use of `cursor_id`, which a check of `fk_ref` opened on the child
/// table or on the parent table of the key.
///
/// The check runs for each row that the statement writes, and it opens the
/// cursor each time. OpenRead keeps a cursor that is open on the same b-tree,
/// which costs much less than a new cursor. So the cursor stays open until the
/// statement ends. SQLite does this for the scans of child rows only. But when
/// the key references its own table, the statement writes the table that the
/// cursor reads. Then each write would save the position of the open cursor,
/// so the cursor is closed.
pub(super) fn close_probe_cursor(
    program: &mut ProgramBuilder,
    fk_ref: &ResolvedFkRef,
    cursor_id: usize,
) {
    if fk_ref.is_self_referencing() {
        program.emit_insn(Insn::Close { cursor_id });
    }
}

/// Copy the first `len` registers of the key starting at `src_start` to a
/// fresh block and apply the affinities of the comparison that `search`
/// selects for those key columns. As in SQLite, a comparison without
/// affinity does not convert the key. Returns the destination start
/// register.
#[inline]
fn copy_with_affinity(
    program: &mut ProgramBuilder,
    src_start: usize,
    len: usize,
    fk_ref: &ResolvedFkRef,
    search: ChildRowsSearch,
) -> usize {
    let dst = program.alloc_registers(len);
    for i in 0..len {
        program.emit_insn(Insn::Copy {
            src_reg: src_start + i,
            dst_reg: dst + i,
            extra_amount: 0,
        });
    }
    if let Some(count) = NonZeroUsize::new(len) {
        program.emit_insn(Insn::Affinity {
            start_reg: dst,
            count,
            affinities: fk_ref
                .columns
                .iter()
                .take(len)
                .map(|column| search.affinity(column).aff_mask())
                .collect(),
        });
    }
    dst
}

/// Issue an index probe using `Found`/`NotFound` and route to
/// `on_found`/`on_not_found`. `not_found` is placed at the start of the
/// not-found path, so the code before the probe can jump there.
fn index_probe<F, G>(
    program: &mut ProgramBuilder,
    icur: usize,
    record_reg: usize,
    num_regs: usize,
    not_found: BranchOffset,
    mut on_found: F,
    mut on_not_found: G,
) -> Result<()>
where
    F: FnMut(&mut ProgramBuilder) -> Result<()>,
    G: FnMut(&mut ProgramBuilder) -> Result<()>,
{
    let lbl_found = program.allocate_label();
    let lbl_join = program.allocate_label();

    program.emit_insn(Insn::Found {
        cursor_id: icur,
        target_pc: lbl_found,
        record_reg,
        num_regs,
    });

    // NOT FOUND path
    program.preassign_label_to_next_insn(not_found);
    on_not_found(program)?;
    program.emit_insn(Insn::Goto {
        target_pc: lbl_join,
    });

    // FOUND path
    program.preassign_label_to_next_insn(lbl_found);
    on_found(program)?;

    program.preassign_label_to_next_insn(lbl_join);
    Ok(())
}

/// Iterate the entries of the child index open on `icur` whose key is equal
/// to the parent key in the registers starting at `parent_key_start`. The
/// seek uses the first `seek_columns` key columns (see [child_index_for_fk]).
/// Each later key column is compared in the loop, as a table scan compares
/// it, as SQLite does when an index column cannot take part in the seek.
///
/// `self_exclude_rowid` leaves out the child row whose rowid is in that
/// register, for example the row that is updated in a self-referential FK.
#[expect(clippy::too_many_arguments)]
fn index_scan_match_any<F>(
    program: &mut ProgramBuilder,
    icur: usize,
    fk_ref: &ResolvedFkRef,
    search: ChildRowsSearch,
    parent_key_start: usize,
    seek_columns: NonZeroUsize,
    self_exclude_rowid: Option<usize>,
    mut on_match: F,
) -> Result<()>
where
    F: FnMut(&mut ProgramBuilder) -> Result<()>,
{
    let seek_columns = seek_columns.get();
    let probe_start = copy_with_affinity(program, parent_key_start, seek_columns, fk_ref, search);
    let done = program.allocate_label();
    program.emit_insn(Insn::SeekGE {
        is_index: true,
        cursor_id: icur,
        start_reg: probe_start,
        num_regs: seek_columns,
        target_pc: done,
        eq_only: true,
        null_matching_mask: Default::default(),
    });

    let loop_top = program.allocate_label();
    program.preassign_label_to_next_insn(loop_top);
    program.emit_insn(Insn::IdxGT {
        cursor_id: icur,
        start_reg: probe_start,
        num_regs: seek_columns,
        target_pc: done,
    });

    let next_row = program.allocate_label();
    for (i, column) in fk_ref.columns.iter().enumerate().skip(seek_columns) {
        let value = program.alloc_register();
        turso_macros::funnel_bypass!(
            id = "table-column-read",
            reason = "reads a key column of the child index entry, which holds the indexed value, not a table column",
            program.emit_insn(Insn::Column {
                cursor_id: icur,
                column: i,
                dest: value,
                default: None,
            })
        );
        let cont = program.allocate_label();
        program.emit_insn(Insn::Eq {
            lhs: value,
            rhs: parent_key_start + i,
            target_pc: cont,
            flags: CmpInsFlags::default().with_affinity(search.affinity(column)),
            collation: column.parent.collation.clone(),
        });
        program.emit_insn(Insn::Goto {
            target_pc: next_row,
        });
        program.preassign_label_to_next_insn(cont);
    }
    if let Some(parent_rowid) = self_exclude_rowid {
        let child_rowid = program.alloc_register();
        program.emit_insn(Insn::IdxRowId {
            cursor_id: icur,
            dest: child_rowid,
        });
        program.emit_insn(Insn::Eq {
            lhs: child_rowid,
            rhs: parent_rowid,
            target_pc: next_row,
            flags: CmpInsFlags::default(),
            collation: CollationSeq::for_internal_values(),
        });
    }

    on_match(program)?;

    program.preassign_label_to_next_insn(next_row);
    program.emit_insn(Insn::Next {
        cursor_id: icur,
        pc_if_next: loop_top,
        fullscan: false,
        is_index: false,
    });

    program.preassign_label_to_next_insn(done);
    close_probe_cursor(program, fk_ref, icur);
    Ok(())
}

fn emit_skip_if_any_null(
    program: &mut ProgramBuilder,
    reg_start: usize,
    nregs: usize,
    target_pc: BranchOffset,
) {
    for i in 0..nregs {
        program.emit_insn(Insn::IsNull {
            reg: reg_start + i,
            target_pc,
        });
    }
}

/// Iterate a table and call `on_match` when all child columns equal the
/// non-NULL key at `parent_key_start`, under the collation of the parent
/// column and the affinity that `search` selects. The value of a child column
/// whose comparison casts it is cast first.
///
/// Rows with any NULL FK column do not reference a parent and are ignored. For
/// self-referential keys, `self_exclude_rowid` skips the row whose rowid is in
/// this register: the row that the statement deletes or updates. A deleted row
/// needs no parent, and the child-side checks of an UPDATE decide about the
/// row's own references.
#[expect(clippy::too_many_arguments)]
fn table_scan_match_any<F>(
    program: &mut ProgramBuilder,
    fk_ref: &ResolvedFkRef,
    search: ChildRowsSearch,
    parent_key_start: usize,
    self_exclude_rowid: Option<usize>,
    database_id: usize,
    resolver: &Resolver,
    mut on_match: F,
) -> Result<()>
where
    F: FnMut(&mut ProgramBuilder) -> Result<()>,
{
    let child_tbl = &fk_ref.child_table;
    let some_fk_cols_are_virtual = fk_ref
        .columns
        .iter()
        .any(|column| child_tbl.columns()[column.child_pos].is_virtual_generated());

    // With a new-row check, COMMIT checks the new rows of the child table that
    // can have the key, and the cursor records nothing. Without one, the cursor
    // records that the scan read the whole table.
    let new_row_check = new_row_check_columns(program, fk_ref, search, database_id)?;
    let mark = match &new_row_check {
        Some(_) => CursorMark::TransactionDefault,
        None => CursorMark::Check(CommitCheck::AnyChange),
    };
    let ccur = open_read_table(program, child_tbl, database_id, mark)?;

    if let Some(columns) = new_row_check {
        program.emit_insn(Insn::CheckNewRowsAtCommit {
            cursor_id: ccur,
            key_start_reg: parent_key_start,
            columns,
        });
    }

    let done = program.allocate_label();
    program.emit_insn(Insn::Rewind {
        cursor_id: ccur,
        pc_if_empty: done,
    });

    let loop_top = program.allocate_label();
    program.preassign_label_to_next_insn(loop_top);
    let next_row = program.allocate_label();

    let dml_ctx = some_fk_cols_are_virtual
        .then(|| {
            let child_rowid = program.alloc_register();
            program.emit_insn(Insn::RowId {
                cursor_id: ccur,
                dest: child_rowid,
            });
            emit_columns_and_dependencies(
                program,
                child_tbl,
                ccur,
                child_rowid,
                fk_ref.columns.iter().map(|column| column.child_pos),
                resolver,
            )
        })
        .transpose()?;

    // Compare each FK column to parent key component.
    for (i, column) in fk_ref.columns.iter().enumerate() {
        let pos = column.child_pos;
        let tmp = program.alloc_register();
        if let Some(ref ctx) = dml_ctx {
            program.emit_insn(Insn::Copy {
                src_reg: ctx.to_column_reg(pos),
                dst_reg: tmp,
                extra_amount: 0,
            });
        } else {
            emit_stored_column(program, ccur, pos, tmp);
        }
        program.emit_insn(Insn::IsNull {
            reg: tmp,
            target_pc: next_row,
        });
        let value = emit_child_value_in_search_form(program, resolver, child_tbl, column, tmp)?;

        let cont = program.allocate_label();
        program.emit_insn(Insn::Eq {
            lhs: value,
            rhs: parent_key_start + i,
            target_pc: cont,
            flags: CmpInsFlags::default().with_affinity(search.affinity(column)),
            collation: column.parent.collation.clone(),
        });
        program.emit_insn(Insn::Goto {
            target_pc: next_row,
        });
        program.preassign_label_to_next_insn(cont);
    }

    if let Some(parent_rowid) = self_exclude_rowid {
        let child_rowid = program.alloc_register();
        let skip = program.allocate_label();
        program.emit_insn(Insn::RowId {
            cursor_id: ccur,
            dest: child_rowid,
        });
        program.emit_insn(Insn::Eq {
            lhs: child_rowid,
            rhs: parent_rowid,
            target_pc: skip,
            flags: CmpInsFlags::default(),
            collation: CollationSeq::for_internal_values(),
        });
        on_match(program)?;
        program.preassign_label_to_next_insn(skip);
    } else {
        on_match(program)?;
    }

    program.preassign_label_to_next_insn(next_row);
    program.emit_insn(Insn::Next {
        cursor_id: ccur,
        pc_if_next: loop_top,
        fullscan: false,
        is_index: false,
    });

    program.preassign_label_to_next_insn(done);
    close_probe_cursor(program, fk_ref, ccur);
    Ok(())
}

/// Build the index affinity mask string (one char per indexed column).
#[inline]
pub(super) fn build_index_affinity_string(idx: &Index, table: &BTreeTable) -> CompactString {
    idx.columns
        .iter()
        .map(|ic| table.columns()[ic.pos_in_table].affinity().aff_mask())
        .collect()
}

/// Counts a foreign key violation in `counter`: a counter of the transaction
/// for a key that COMMIT checks, or the counter of the statement.
/// Used for NO ACTION behavior where violation is checked at statement/transaction end.
/// `constraint_info` names the key in the error, when the error can report it.
fn emit_fk_violation(
    program: &mut ProgramBuilder,
    counter: FkCounterKind,
    constraint_info: Option<Box<ConstraintInfo>>,
) -> Result<()> {
    program.emit_insn(Insn::FkCounter {
        count: FkCount::Violation {
            info: constraint_info,
        },
        counter,
    });
    Ok(())
}

/// Emit an immediate HALT for FK violations.
pub(super) fn emit_fk_restrict_halt(
    program: &mut ProgramBuilder,
    constraint_info: Option<Box<ConstraintInfo>>,
) -> Result<()> {
    program.emit_insn(Insn::Halt {
        constraint_info,
        err_code: SQLITE_CONSTRAINT_FOREIGNKEY,
        description: CompactString::const_new("FOREIGN KEY constraint failed"),
        on_error: crate::vdbe::insn::HaltAction::ABORT,
        description_reg: None,
    });
    Ok(())
}

struct PreparedParentUpdateKey {
    parent_uses_rowid: bool,
    /// The parent key that every foreign key of the runs of this key has.
    parent_key: Vec<ParentKeyColumn>,
    old_key_start: usize,
    new_key_start: usize,
}

struct PreparedParentUpdateKeys<'a> {
    keys: Vec<PreparedParentUpdateKey>,
    runs: Vec<ParentKeyRun<'a>>,
}

/// Consecutive foreign keys, in `affected_parent_fks` order, that reference
/// the same parent key.
#[derive(Clone, Copy)]
struct ParentKeyRun<'a> {
    /// The index of the parent key in `PreparedParentUpdateKeys::keys`.
    key_idx: usize,
    fks: &'a [ResolvedFkRef],
}

/// Emits all pre-rewrite foreign key checks for an updated row (UPDATE and
/// UPSERT DO UPDATE) in four phases:
///
/// 1. Child OLD decrements: cancel pre-existing missing-parent violations of
///    this row's old child keys before any new violation is counted.
/// 2. Parent OLD checks (in `dialect.facts().foreign_keys.order`): check other child
///    rows referencing each changed parent key, plus this row's own new child
///    key for self-referencing keys.
/// 3. Child NEW checks: count missing parents for this row's new child keys.
/// 4. Parent NEW decrements: repair counted violations for child rows
///    referencing each changed new parent key.
///
/// This matches both SQLite (`sqlite3FkCheck(OLD)` before `sqlite3FkCheck(NEW)`)
/// and PostgreSQL (parent-side `RI_ConstraintTrigger_a_*` before child-side
/// `RI_ConstraintTrigger_c_*` on each updated row).
#[expect(clippy::too_many_arguments)]
pub(super) fn emit_fk_update_checks(
    program: &mut ProgramBuilder,
    table_btree: &BTreeTable,
    affected_parent_fks: &[ResolvedFkRef],
    cursor_id: usize,
    old_rowid_reg: usize,
    new_start_reg: usize,
    new_rowid_reg: usize,
    updated_cols: &ColumnMask,
    namespace: NamespaceRef,
    resolver: &Resolver,
    layout: &ColumnLayout,
) -> Result<()> {
    let database_id = namespace.database_id;
    let table_name = table_btree.name.as_str();

    let has_child_fks =
        resolver.with_schema(database_id, |s| s.has_child_fks(namespace.id, table_name));
    let child_fks = if has_child_fks {
        let child_key_changed = table_btree
            .foreign_keys
            .iter()
            .any(|fk| fk.child_key_assigned(table_btree, updated_cols));
        // Like SQLite, once an UPDATE changes a key of the table, it checks
        // every foreign key that references the table itself, also one whose
        // columns it does not change: `resolved_fks_for_child` returns them.
        if child_key_changed || !affected_parent_fks.is_empty() {
            resolver.with_schema(database_id, |s| {
                s.resolved_fks_for_child(namespace.id, table_name, Some(updated_cols))
            })?
        } else {
            crate::alloc::vec![]
        }
    } else {
        crate::alloc::vec![]
    };

    // Phase 1: Child OLD decrements. Where a kept child key may be refused
    // (see emit_unchanged_child_key_failure), a key that the row keeps is not
    // taken back: its register records that the counter is not zero and the
    // OLD key has no parent row, and phase 3 decides about the count. So a
    // kept key never takes a count that another key counted, and the counter
    // keeps the first violation that it reports. In an action program of the
    // key, the parent-side check of the action counted the missing parent,
    // and the action takes that count back, so the key is decremented there.
    let refuses_kept_keys = resolver.facts().foreign_keys.unchanged_child_key_check
        == UnchangedChildKeyCheck::RowsOfThisTransaction;
    let new_reg = |pos: usize| {
        layout.column_register(
            new_start_reg,
            new_rowid_reg,
            pos,
            &table_btree.columns()[pos],
        )
    };
    let mut kept_key_counted_regs = Vec::with_capacity(child_fks.len());
    for fk_ref in &child_fks {
        let decrement = |program: &mut ProgramBuilder, on_missing| {
            emit_fk_child_decrement_for_key(
                program,
                table_btree,
                cursor_id,
                old_rowid_reg,
                &fk_ref.fk,
                Some(fk_ref),
                on_missing,
                database_id,
                resolver,
            )
        };
        if !refuses_kept_keys
            || resolver
                .fork_shared
                .fk_action_compile_stack
                .compiles_an_action_of(&fk_ref.fk)
        {
            decrement(program, MissingParentOfOldKey::Decrement)?;
            kept_key_counted_regs.push(None);
            continue;
        }
        let reg = program.alloc_register();
        program.emit_insn(Insn::Integer {
            value: 0,
            dest: reg,
        });
        let changed = program.allocate_label();
        let done = program.allocate_label();
        program.emit_insn(Insn::FkIfZero {
            counter: resolver.fk_counter(&fk_ref.fk),
            target_pc: done,
        });
        emit_kept_key_check(
            program,
            resolver,
            table_btree,
            fk_ref,
            cursor_id,
            old_rowid_reg,
            &new_reg,
            changed,
        )?;
        decrement(program, MissingParentOfOldKey::Record { reg })?;
        program.emit_insn(Insn::Goto { target_pc: done });
        program.preassign_label_to_next_insn(changed);
        decrement(program, MissingParentOfOldKey::Decrement)?;
        program.preassign_label_to_next_insn(done);
        kept_key_counted_regs.push(Some(reg));
    }

    let prepared = prepare_parent_update_keys(
        program,
        table_btree,
        affected_parent_fks,
        cursor_id,
        old_rowid_reg,
        new_start_reg,
        new_rowid_reg,
        layout,
        resolver,
    )?;

    // Phase 2: Parent OLD checks, in dialect.facts().foreign_keys.order.
    for &ParentKeyRun { key_idx, fks } in &prepared.runs {
        let key = &prepared.keys[key_idx];
        let skip = program.allocate_label();
        let changed = program.allocate_label();
        emit_key_change_check(
            program,
            key.old_key_start,
            key.new_key_start,
            key.parent_key.iter().map(|parent| &parent.collation),
            skip,
            changed,
        );

        program.preassign_label_to_next_insn(changed);
        emit_fk_parent_old_probes(
            program,
            fks,
            table_btree,
            key.old_key_start,
            old_rowid_reg,
            new_start_reg,
            new_rowid_reg,
            layout,
            database_id,
            resolver,
        )?;
        program.preassign_label_to_next_insn(skip);
    }

    // Phase 3: Child NEW missing-parent checks.
    for (fk_ref, &kept_key_counted_reg) in child_fks.iter().zip(&kept_key_counted_regs) {
        emit_fk_child_new_key_check(
            program,
            table_btree,
            fk_ref,
            new_start_reg,
            new_rowid_reg,
            layout,
            ChildRowWrite::Update {
                cursor_id,
                old_rowid_reg,
                kept_key_counted_reg,
            },
            database_id,
            resolver,
        )?;
    }

    // Phase 4: Parent NEW repair decrements.
    for &ParentKeyRun { key_idx, fks } in &prepared.runs {
        let key = &prepared.keys[key_idx];
        let skip = program.allocate_label();
        // The run skips its probes only when all its keys count in one
        // counter, and that counter is zero.
        let mut counters = fks.iter().map(|fk| resolver.fk_counter(&fk.fk));
        if let Some(counter) = counters.next() {
            if counters.all(|other| other == counter) {
                program.emit_insn(Insn::FkIfZero {
                    counter,
                    target_pc: skip,
                });
            }
        }

        let changed = program.allocate_label();
        emit_key_change_check(
            program,
            key.old_key_start,
            key.new_key_start,
            key.parent_key.iter().map(|parent| &parent.collation),
            skip,
            changed,
        );

        program.preassign_label_to_next_insn(changed);
        emit_fk_parent_new_probes(
            program,
            fks,
            key.new_key_start,
            old_rowid_reg,
            database_id,
            resolver,
        )?;
        program.preassign_label_to_next_insn(skip);
    }

    Ok(())
}

/// Builds `(old_key, new_key)` registers once per distinct parent key
/// referenced by `affected_parent_fks`, and groups consecutive FKs that share
/// the same parent key into runs while preserving `affected_parent_fks` order.
#[expect(clippy::too_many_arguments)]
fn prepare_parent_update_keys<'a>(
    program: &mut ProgramBuilder,
    table_btree: &BTreeTable,
    affected_parent_fks: &'a [ResolvedFkRef],
    cursor_id: usize,
    old_rowid_reg: usize,
    new_start_reg: usize,
    new_rowid_reg: usize,
    layout: &ColumnLayout,
    resolver: &Resolver,
) -> Result<PreparedParentUpdateKeys<'a>> {
    let mut keys: Vec<PreparedParentUpdateKey> = Vec::new();
    let mut key_indices: Vec<usize> = Vec::with_capacity(affected_parent_fks.len());

    for fk_ref in affected_parent_fks {
        let key_idx = if fk_ref.parent_uses_rowid {
            if let Some(pos) = keys.iter().position(|k| k.parent_uses_rowid) {
                pos
            } else {
                keys.push(PreparedParentUpdateKey {
                    parent_uses_rowid: true,
                    parent_key: fk_ref.parent_key().cloned().collect(),
                    old_key_start: old_rowid_reg,
                    new_key_start: new_rowid_reg,
                });

                keys.len() - 1
            }
        } else if let Some(pos) = keys
            .iter()
            .position(|k| !k.parent_uses_rowid && k.parent_key.iter().eq(fk_ref.parent_key()))
        {
            pos
        } else {
            let key_len = fk_ref.columns.len();
            let some_key_columns_are_virtual = fk_ref
                .parent_key()
                .any(|parent| table_btree.columns()[parent.pos].is_virtual_generated());

            let old_key = program.alloc_registers(key_len);
            let dml_ctx = some_key_columns_are_virtual
                .then(|| {
                    emit_columns_and_dependencies(
                        program,
                        table_btree,
                        cursor_id,
                        old_rowid_reg,
                        fk_ref.parent_key().map(|parent| parent.pos),
                        resolver,
                    )
                })
                .transpose()?;

            for (i, pos_in_table) in fk_ref.parent_key().map(|parent| parent.pos).enumerate() {
                if let Some(ref ctx) = dml_ctx {
                    program.emit_insn(Insn::Copy {
                        src_reg: ctx.to_column_reg(pos_in_table),
                        dst_reg: old_key + i,
                        extra_amount: 0,
                    });
                } else {
                    emit_stored_column(program, cursor_id, pos_in_table, old_key + i);
                }
            }

            let new_key = program.alloc_registers(key_len);

            for (i, pos_in_table) in fk_ref.parent_key().map(|parent| parent.pos).enumerate() {
                let column = &table_btree.columns()[pos_in_table];
                program.emit_insn(Insn::Copy {
                    src_reg: layout.column_register(
                        new_start_reg,
                        new_rowid_reg,
                        pos_in_table,
                        column,
                    ),
                    dst_reg: new_key + i,
                    extra_amount: 0,
                });
            }

            keys.push(PreparedParentUpdateKey {
                parent_uses_rowid: false,
                parent_key: fk_ref.parent_key().cloned().collect(),
                old_key_start: old_key,
                new_key_start: new_key,
            });

            keys.len() - 1
        };

        turso_assert!(
            keys[key_idx].parent_key.iter().eq(fk_ref.parent_key()),
            "foreign keys probed with one parent key must have its columns and collations"
        );
        key_indices.push(key_idx);
    }

    let mut runs: Vec<ParentKeyRun<'a>> = Vec::new();
    let mut run_start = 0;
    while run_start < key_indices.len() {
        let key_idx = key_indices[run_start];
        let mut run_end = run_start + 1;
        while run_end < key_indices.len() && key_indices[run_end] == key_idx {
            run_end += 1;
        }
        runs.push(ParentKeyRun {
            key_idx,
            fks: &affected_parent_fks[run_start..run_end],
        });
        run_start = run_end;
    }

    Ok(PreparedParentUpdateKeys { keys, runs })
}

/// Emits the OLD parent-key probes for a run of foreign keys sharing
/// `old_key_start`. For a self-referencing key, the table scan skips the
/// current row (which still holds its OLD child key on disk) and a direct
/// comparison checks whether this row's NEW child key references `old_key_start`.
#[expect(clippy::too_many_arguments)]
fn emit_fk_parent_old_probes(
    program: &mut ProgramBuilder,
    fks: &[ResolvedFkRef],
    table_btree: &BTreeTable,
    old_key_start: usize,
    old_rowid_reg: usize,
    new_start_reg: usize,
    new_rowid_reg: usize,
    layout: &ColumnLayout,
    database_id: usize,
    resolver: &Resolver,
) -> Result<()> {
    for fk_ref in fks {
        let is_self_ref = fk_ref.is_self_referencing();
        let self_exclude_rowid = is_self_ref.then_some(old_rowid_reg);
        emit_fk_parent_key_probe(
            program,
            fk_ref,
            old_key_start,
            ParentProbePass::Old,
            self_exclude_rowid,
            database_id,
            resolver,
        )?;
        if is_self_ref {
            emit_fk_self_ref_old_key_check(
                program,
                fk_ref,
                table_btree,
                old_key_start,
                new_start_reg,
                new_rowid_reg,
                layout,
                resolver,
            )?;
        }
    }
    Ok(())
}

/// Checks whether a self-referencing row's NEW child key references its own
/// OLD parent key in `old_key_start`. Runs inside the `ParentProbePass::Old`
/// key-changed block (so `old_key != new_key`), so the violation is reported
/// as a parent-side violation before this row's child-side NEW checks run.
#[expect(clippy::too_many_arguments)]
fn emit_fk_self_ref_old_key_check(
    program: &mut ProgramBuilder,
    fk_ref: &ResolvedFkRef,
    table_btree: &BTreeTable,
    old_key_start: usize,
    new_start_reg: usize,
    new_rowid_reg: usize,
    layout: &ColumnLayout,
    resolver: &Resolver,
) -> Result<()> {
    let skip = program.allocate_label();
    let ncols = fk_ref.columns.len();
    emit_skip_if_any_null(program, old_key_start, ncols, skip);

    if fk_ref.parent_uses_rowid {
        let child_pos = fk_ref.columns[0].child_pos;
        let child_reg = layout.column_register(
            new_start_reg,
            new_rowid_reg,
            child_pos,
            &table_btree.columns()[child_pos],
        );
        program.emit_insn(Insn::IsNull {
            reg: child_reg,
            target_pc: skip,
        });

        let child_reg = emit_child_value_in_parent_form(
            program,
            resolver,
            table_btree,
            &fk_ref.columns[0],
            child_reg,
        )?;
        let tmp = program.alloc_register();
        program.emit_insn(Insn::Copy {
            src_reg: child_reg,
            dst_reg: tmp,
            extra_amount: 0,
        });
        program.emit_insn(Insn::MustBeInt {
            reg: tmp,
            target_pc: Some(skip),
        });
        program.emit_insn(Insn::Ne {
            lhs: tmp,
            rhs: old_key_start,
            target_pc: skip,
            flags: CmpInsFlags::default(),
            collation: CollationSeq::for_internal_values(),
        });
    } else {
        let probe = program.alloc_registers(ncols);

        for (k, child_pos) in fk_ref.columns.iter().map(|c| c.child_pos).enumerate() {
            let child_reg = layout.column_register(
                new_start_reg,
                new_rowid_reg,
                child_pos,
                &table_btree.columns()[child_pos],
            );
            program.emit_insn(Insn::IsNull {
                reg: child_reg,
                target_pc: skip,
            });
            program.emit_insn(Insn::Copy {
                src_reg: child_reg,
                dst_reg: probe + k,
                extra_amount: 0,
            });
        }

        // The affinities of the parent columns apply to the key in the stored
        // form of the parent columns.
        emit_child_key_in_parent_form(program, resolver, table_btree, &fk_ref.columns, probe)?;

        if let Some(cnt) = NonZeroUsize::new(ncols) {
            let affinities: CompactString = fk_ref
                .parent_key()
                .map(|parent| table_btree.columns()[parent.pos].affinity().aff_mask())
                .collect();
            program.emit_insn(Insn::Affinity {
                start_reg: probe,
                count: cnt,
                affinities,
            });
        }

        for (k, parent) in fk_ref.parent_key().enumerate() {
            let parent_affinity = table_btree.columns()[parent.pos].affinity();
            program.emit_insn(Insn::Ne {
                lhs: probe + k,
                rhs: old_key_start + k,
                target_pc: skip,
                flags: CmpInsFlags::default()
                    .with_affinity(parent_affinity)
                    .jump_if_null(),
                collation: parent.collation.clone(),
            });
        }
    }

    emit_fk_referenced_parent_violation(
        program,
        resolver,
        fk_ref,
        (old_key_start..old_key_start + ncols).collect(),
        fk_ref.fk.on_update,
    )?;
    program.preassign_label_to_next_insn(skip);
    Ok(())
}

/// Emits the NEW parent-key repair probes for a run of foreign keys sharing
/// `new_key_start`.
fn emit_fk_parent_new_probes(
    program: &mut ProgramBuilder,
    fks: &[ResolvedFkRef],
    new_key_start: usize,
    old_rowid_reg: usize,
    database_id: usize,
    resolver: &Resolver,
) -> Result<()> {
    for fk_ref in fks {
        let self_exclude_rowid = fk_ref.is_self_referencing().then_some(old_rowid_reg);
        emit_fk_parent_key_probe(
            program,
            fk_ref,
            new_key_start,
            ParentProbePass::New,
            self_exclude_rowid,
            database_id,
            resolver,
        )?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum ParentProbePass {
    Old,
    New,
}

/// Probe the child side for a given parent key
/// On OLD pass: increments the FK violation counter, or, for a RESTRICT key
/// that the dialect checks before the actions, emits `Insn::FkRestrict`,
/// whose violation the end of the statement reports
/// On NEW pass: decrements the FK violation counter
fn emit_fk_parent_key_probe(
    program: &mut ProgramBuilder,
    fk_ref: &ResolvedFkRef,
    parent_key_start: usize,
    pass: ParentProbePass,
    self_exclude_rowid: Option<usize>,
    database_id: usize,
    resolver: &Resolver,
) -> Result<()> {
    let counter = resolver.fk_counter(&fk_ref.fk);
    let skip_probe = matches!(pass, ParentProbePass::New).then(|| {
        // A NEW key can only repair a violation that is already counted, so
        // skip the scan of the child rows when there is none, like SQLite's
        // `fkScanChildren`.
        let label = program.allocate_label();
        program.emit_insn(Insn::FkIfZero {
            counter,
            target_pc: label,
        });
        label
    });

    let search = match pass {
        ParentProbePass::Old => ChildRowsSearch::CountViolations,
        ParentProbePass::New => ChildRowsSearch::RepairViolations,
    };

    emit_scan_fk_children(
        program,
        fk_ref,
        search,
        parent_key_start,
        self_exclude_rowid,
        database_id,
        resolver,
        |p| match pass {
            // OLD key referenced by a child: removing/changing this parent key
            // creates a violation unless a later row or statement repairs it.
            // A RESTRICT key that is not checked before the actions is also
            // checked at its turn, in `fire_fk_update_actions`.
            ParentProbePass::Old => emit_fk_referenced_parent_violation(
                p,
                resolver,
                fk_ref,
                (parent_key_start..parent_key_start + fk_ref.parent_cols.len()).collect(),
                fk_ref.fk.on_update,
            ),

            // NEW key referenced by a child: this parent key repairs a
            // violation that an earlier row or statement counted. The
            // decrement is guarded because the aggregate counter does not
            // know which key originally incremented it.
            ParentProbePass::New => {
                let skip = p.allocate_label();
                emit_guarded_fk_decrement(p, skip, counter);
                p.preassign_label_to_next_insn(skip);
                Ok(())
            }
        },
    )?;

    if let Some(skip_probe) = skip_probe {
        program.preassign_label_to_next_insn(skip_probe);
    }

    Ok(())
}

/// A child index that a search of child rows can seek (see
/// [child_index_for_fk]).
struct ChildIndex {
    index: Arc<Index>,
    /// The number of leading key columns that the seek uses. The search
    /// compares each later key column in its loop.
    seek_columns: NonZeroUsize,
}

/// An index on exactly the child key columns that can find the child rows of
/// a parent key: its key columns must compare as a search of child rows
/// compares them with a parent key (the collation of the parent column),
/// otherwise a seek would miss or wrongly find child rows. For the same
/// reason, a seek can use only a key column whose affinity suits the affinity
/// that `search` selects, as SQLite's `sqlite3IndexAffinityOk` requires. As in
/// SQLite, the seek uses the leading key columns that suit, and there is no
/// index search when the first key column does not suit. A column whose
/// comparison casts the value of each child row has no index of the cast
/// values. A partial index cannot find the rows, because it has no entries for
/// the child rows that fail its WHERE clause. An index method, such as an FTS
/// index, has no B-tree to seek.
fn child_index_for_fk(
    resolver: &Resolver,
    database_id: usize,
    fk_ref: &ResolvedFkRef,
    search: ChildRowsSearch,
) -> Option<ChildIndex> {
    let casts_child_values = fk_ref.columns.iter().any(|column| {
        matches!(
            column.comparison,
            ForeignKeyComparison::CastChildToType { .. }
        )
    });
    if casts_child_values {
        return None;
    }
    let child_tbl = &fk_ref.child_table;
    let seek_columns = NonZeroUsize::new(
        fk_ref
            .columns
            .iter()
            .take_while(|column| {
                child_tbl.columns()[column.child_pos]
                    .affinity()
                    .index_affinity_ok(search.affinity(column))
            })
            .count(),
    )?;

    let child_cols = &fk_ref.fk.child_columns;
    resolver
        .with_schema(database_id, |s| {
            s.get_indices(fk_ref.child_namespace, fk_ref.child_table.name.as_str())
                .find(|ix| {
                    ix.where_clause.is_none()
                        && ix.index_method.is_none()
                        && ix.columns.len() == child_cols.len()
                        && ix
                            .columns
                            .iter()
                            .zip(child_cols.iter())
                            .zip(fk_ref.columns.iter())
                            .all(|((ic, cc), column)| {
                                crate::schema::ident::same(
                                    resolver.schema().ident_rules(),
                                    &ic.name,
                                    cc,
                                ) && ic.collation == column.parent.collation
                            })
                })
                .cloned()
        })
        .map(|index| ChildIndex {
            index,
            seek_columns,
        })
}

/// Build a parent key vector (in FK parent-column order) into `dest_start`.
/// Handles rowid aliasing; uses current row for non-rowid columns.
fn build_parent_key(
    program: &mut ProgramBuilder,
    parent_bt: &BTreeTable,
    parent_cols: &[String],
    parent_cursor_id: usize,
    parent_rowid_reg: usize,
    dest_start: usize,
    resolver: &Resolver,
) -> Result<()> {
    let some_fk_cols_are_virtual = parent_cols.iter().any(|pcol| {
        parent_bt
            .get_column(pcol)
            .is_some_and(|(_, c)| c.is_virtual_generated())
    });

    let fk_target_cols = parent_cols
        .iter()
        .filter_map(|pcol| parent_bt.get_column(pcol).map(|(pos, _)| pos));
    let ctx = some_fk_cols_are_virtual
        .then(|| {
            emit_columns_and_dependencies(
                program,
                parent_bt,
                parent_cursor_id,
                parent_rowid_reg,
                fk_target_cols,
                resolver,
            )
        })
        .transpose()?;

    for (i, pcol) in parent_cols.iter().enumerate() {
        let Some((pos, _)) = parent_bt.get_column(pcol) else {
            return Err(LimboError::InternalError(format!("col {pcol} missing")));
        };

        if let Some(ref ctx) = ctx {
            program.emit_insn(Insn::Copy {
                src_reg: ctx.to_column_reg(pos),
                dst_reg: dest_start + i,
                extra_amount: 0,
            });
        } else {
            emit_stored_column(program, parent_cursor_id, pos, dest_start + i);
        }
    }
    Ok(())
}

/// The statement that writes the row whose NEW child key
/// [emit_fk_child_new_key_check] checks.
#[derive(Clone, Copy)]
pub(super) enum ChildRowWrite {
    /// An INSERT. A missing parent of an immediate key halts the statement,
    /// unless `parent_may_come_later` (a multi-row insert, an AFTER trigger or
    /// a nested trigger program): then it counts a violation with the error
    /// info of the halt.
    Insert { parent_may_come_later: bool },
    /// An UPDATE or an UPSERT DO UPDATE. A missing parent counts a violation.
    /// `cursor_id` is at the OLD row, whose rowid is in `old_rowid_reg`.
    /// `kept_key_counted_reg` holds 1 when phase 1 of [emit_fk_update_checks]
    /// found that the row keeps the child key, that the OLD key has no parent
    /// row, and that the counter is not zero, and so left the count. It is
    /// `None` when phase 1 does not record that: in an action program of the
    /// key, or when the dialect checks every kept child key.
    Update {
        cursor_id: usize,
        old_rowid_reg: usize,
        kept_key_counted_reg: Option<usize>,
    },
}

/// Emits the check that the NEW child key of `fk_ref` in a row that the
/// statement inserts or updates has a parent row, as SQLite's fkLookupParent
/// does for a row that it writes. The check runs before the row is written.
///
/// A key that has a NULL column needs no parent. A self-referencing key that
/// equals the row's own NEW parent key needs no other parent row. A missing
/// parent of a deferred key counts a violation for COMMIT to check; `write`
/// tells what a missing parent of an immediate key does.
///
/// In an UPDATE, the row's OLD index entries are still in the table, so the
/// parent probe of a self-referencing key can find the row's own OLD parent
/// key. If the parent key changed, phase 2 of [emit_fk_update_checks] already
/// counted that violation.
#[expect(clippy::too_many_arguments)]
pub(super) fn emit_fk_child_new_key_check(
    program: &mut ProgramBuilder,
    child_tbl: &BTreeTable,
    fk_ref: &ResolvedFkRef,
    new_start_reg: usize,
    new_rowid_reg: usize,
    layout: &ColumnLayout,
    write: ChildRowWrite,
    database_id: usize,
    resolver: &Resolver,
) -> Result<()> {
    let ncols = fk_ref.fk.child_columns.len();
    let counter = resolver.fk_counter(&fk_ref.fk);
    let fk_ok = program.allocate_label();
    let is_self_ref = fk_ref.is_self_referencing();
    let parent_tbl = &fk_ref.parent_table;
    // The register of column `pos` in the NEW row.
    let new_reg = |pos: usize| {
        layout.column_register(new_start_reg, new_rowid_reg, pos, &child_tbl.columns()[pos])
    };

    for column in fk_ref.columns.iter() {
        program.emit_insn(Insn::IsNull {
            reg: new_reg(column.child_pos),
            target_pc: fk_ok,
        });
    }

    // PostgreSQL's SET DEFAULT action looks for the parent key again after it
    // writes the default (ri_set), because a default that equals the removed
    // key leaves the child key unchanged. So that check does not depend on the
    // transaction that inserted the row, and a missing parent fails with 23503.
    let unchanged_key_check = if resolver
        .fork_shared
        .fk_action_compile_stack
        .compiles_set_default_of(&fk_ref.fk)
    {
        UnchangedChildKeyCheck::Always
    } else {
        resolver.facts().foreign_keys.unchanged_child_key_check
    };
    // With `kept_key_counted_reg`, phase 1 left the count of the OLD key: a
    // missing parent keeps that count, and a found parent takes it back.
    let kept_key_counted_reg = match write {
        ChildRowWrite::Update {
            kept_key_counted_reg,
            ..
        } => kept_key_counted_reg,
        ChildRowWrite::Insert { .. } => None,
    };
    let done = program.allocate_label();
    let emit_missing_parent = |p: &mut ProgramBuilder| -> Result<()> {
        if let ChildRowWrite::Update {
            cursor_id,
            old_rowid_reg,
            ..
        } = write
        {
            if let Some(reg) = kept_key_counted_reg {
                p.emit_insn(Insn::If {
                    reg,
                    target_pc: done,
                    jump_if_null: false,
                });
            }
            match unchanged_key_check {
                UnchangedChildKeyCheck::Always => {}
                UnchangedChildKeyCheck::RowsOfThisTransaction => {
                    emit_unchanged_child_key_failure(
                        p,
                        resolver,
                        child_tbl,
                        fk_ref,
                        cursor_id,
                        old_rowid_reg,
                        &new_reg,
                    )?;
                }
            }
        }

        if let FkCounterKind::Transaction(_) = counter {
            return emit_fk_violation(p, counter, None);
        }
        let regs = fk_ref
            .columns
            .iter()
            .map(|column| new_reg(column.child_pos))
            .collect();
        let constraint_info = Box::new(fk_constraint_info(
            p, resolver, child_tbl, &fk_ref.fk, regs,
        )?);
        match write {
            ChildRowWrite::Insert {
                parent_may_come_later: false,
            } => emit_fk_restrict_halt(p, Some(constraint_info)),
            ChildRowWrite::Insert {
                parent_may_come_later: true,
            }
            | ChildRowWrite::Update { .. } => {
                emit_fk_violation(p, FkCounterKind::Statement, Some(constraint_info))
            }
        }
    };

    // The parent probe below runs before this row is written, so the parent
    // that a self-reference needs may be this row's own NEW key, which is not
    // in the table yet:
    //
    //   UPDATE t SET id = 2, pid = 2 WHERE id = 1
    //
    // If the NEW child key equals this row's NEW parent key, the row will
    // satisfy itself, so the probe is skipped. If a component differs, the
    // probe runs, so that a missing parent still fails.
    //
    // An INSERT compares with BINARY, as SQLite does. With
    //
    //   CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER UNIQUE,
    //                  pk TEXT REFERENCES t(k));
    //   INSERT INTO t(id, k, pk) VALUES (1, 1, '1');
    //
    // the child key is TEXT '1' and the parent key is INTEGER 1, so the row
    // does not reference itself and the probe runs. The probe applies the
    // parent key affinity, but this row is not in the parent index yet, so
    // the statement fails. The same holds for a NOCASE parent key and
    // `(k, pk) = ('A', 'a')`: NOCASE applies to the parent index lookup only.
    // An UPDATE compares with the parent key collation. A parent type with
    // its own order, which only the PostgreSQL frontend has, decides equality
    // in an INSERT too: PostgreSQL checks the row after it is inserted, with
    // the equality of the key, so a char(5) key 'ab' and a text reference
    // 'ab' in one row match.
    //
    // A rowid parent is compared in the rowid branch below, after MustBeInt
    // coerces the child value, as the rowid lookup does.
    if is_self_ref && !fk_ref.parent_uses_rowid {
        let self_mismatch = program.allocate_label();

        for column in fk_ref.columns.iter() {
            let child_reg = emit_child_value_in_parent_form(
                program,
                resolver,
                child_tbl,
                column,
                new_reg(column.child_pos),
            )?;
            let parent_reg = new_reg(column.parent.pos);
            program.emit_insn(Insn::Ne {
                lhs: child_reg,
                rhs: parent_reg,
                target_pc: self_mismatch,
                flags: CmpInsFlags::default().jump_if_null(),
                // A typed parent key orders by its operator class. Under that order, a child
                // value compared as stored ([ForeignKeyComparison::StoredValues]) equals the
                // parent value.
                collation: match (write, &column.parent.collation) {
                    (_, collation @ CollationSeq::Dialect(_))
                    | (ChildRowWrite::Update { .. }, collation) => collation.clone(),
                    (ChildRowWrite::Insert { .. }, CollationSeq::Text(_)) => {
                        CollationSeq::for_internal_values()
                    }
                },
            });
        }
        program.emit_insn(Insn::Goto { target_pc: fk_ok });
        program.preassign_label_to_next_insn(self_mismatch);
    }

    if fk_ref.parent_uses_rowid {
        let pcur = open_read_table(
            program,
            parent_tbl,
            database_id,
            CursorMark::Check(CommitCheck::KeyExistence),
        )?;

        // The first child column holds the rowid, in the stored form of the
        // parent column. Copy it, so that MustBeInt does not change the value
        // that the row stores.
        let violation = program.allocate_label();
        let val_reg = emit_child_value_in_parent_form(
            program,
            resolver,
            child_tbl,
            &fk_ref.columns[0],
            new_reg(fk_ref.columns[0].child_pos),
        )?;
        let tmp = program.alloc_register();
        program.emit_insn(Insn::Copy {
            src_reg: val_reg,
            dst_reg: tmp,
            extra_amount: 0,
        });
        program.emit_insn(Insn::MustBeInt {
            reg: tmp,
            target_pc: Some(violation),
        });

        // Compare the coerced value with the NEW rowid. Without MustBeInt,
        // TEXT '2' would not match NEW rowid 2, and this valid self-reference
        // would count a violation.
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
        close_probe_cursor(program, fk_ref, pcur);
        program.emit_insn(Insn::Goto { target_pc: fk_ok });

        program.preassign_label_to_next_insn(violation);
        close_probe_cursor(program, fk_ref, pcur);
        emit_missing_parent(program)?;
    } else {
        let idx = fk_ref
            .parent_unique_index
            .as_ref()
            .expect("parent unique index required");
        let icur = open_read_index(
            program,
            idx,
            database_id,
            CursorMark::Check(CommitCheck::KeyExistence),
        )?;

        // The probe holds the NEW child key in the order of the parent index
        // columns, in the stored form of the parent columns, with the
        // affinities of the parent columns.
        let missing = program.allocate_label();
        let probe = program.alloc_registers(ncols);

        for (k, column) in fk_ref.columns.iter().enumerate() {
            program.emit_insn(Insn::Copy {
                src_reg: new_reg(column.child_pos),
                dst_reg: probe + k,
                extra_amount: 0,
            });
        }

        emit_child_key_in_parent_form(program, resolver, child_tbl, &fk_ref.columns, probe)?;

        if let Some(cnt) = NonZeroUsize::new(ncols) {
            program.emit_insn(Insn::Affinity {
                start_reg: probe,
                count: cnt,
                affinities: build_index_affinity_string(idx, parent_tbl),
            });
        }

        // A row found is a parent. In an UPDATE it can be this row's OLD key,
        // which phase 2 of emit_fk_update_checks checked if the key changed.
        index_probe(
            program,
            icur,
            probe,
            ncols,
            missing,
            |_| Ok(()),
            &emit_missing_parent,
        )?;
        close_probe_cursor(program, fk_ref, icur);
        program.emit_insn(Insn::Goto { target_pc: fk_ok });
    }

    program.preassign_label_to_next_insn(fk_ok);
    if let Some(reg) = kept_key_counted_reg {
        program.emit_insn(Insn::IfNot {
            reg,
            target_pc: done,
            jump_if_null: false,
        });
        emit_guarded_fk_decrement(program, done, counter);
    }
    program.preassign_label_to_next_insn(done);
    Ok(())
}

/// Fails the statement with NotSupported when the UPDATE keeps the child key
/// of `fk_ref` (see [emit_kept_key_check]). The caller has found no parent
/// row for the NEW key, and no earlier change of this statement counted the
/// missing parent of the OLD key.
///
/// A counted key does not get here. While the checks are on, a key without
/// a parent row is counted, or it fails the statement as a RESTRICT key.
/// So a count shows that an earlier change of this statement removed the
/// parent row of the key, or that an earlier action of the statement wrote
/// the key. PostgreSQL then checks the key whatever transaction inserted
/// the row: its parent-side check looks for the key at the end of the
/// statement, or the row is a version that the current transaction wrote.
/// A row that was written while the checks were off has a key that is not
/// counted, so another counted violation also lets that key pass.
///
/// FIXME(pg-xmin): PostgreSQL checks an unchanged child key only in a row
/// that the current transaction inserted (RI_FKey_fk_upd_check_required), so
/// it keeps an older row whose key has no parent row. Turso does not record
/// which transaction inserted a row, so it cannot tell whether PostgreSQL
/// refuses the row. The transaction that inserted each row (PostgreSQL's
/// xmin) replaces this.
fn emit_unchanged_child_key_failure(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    child_tbl: &BTreeTable,
    fk_ref: &ResolvedFkRef,
    cursor_id: usize,
    old_rowid_reg: usize,
    new_reg: &dyn Fn(usize) -> usize,
) -> Result<()> {
    let changed = program.allocate_label();
    emit_kept_key_check(
        program,
        resolver,
        child_tbl,
        fk_ref,
        cursor_id,
        old_rowid_reg,
        new_reg,
        changed,
    )?;
    program.emit_insn(Insn::NotSupported {
        message: format!(
            "an UPDATE that keeps the foreign key ({}) of a row that has no parent row is not supported, because the check of such a key depends on the transaction that inserted the row",
            fk_ref.fk.child_columns.join(", "),
        ),
    });
    program.preassign_label_to_next_insn(changed);
    Ok(())
}

/// Jumps to `changed` unless the UPDATE keeps the child key of `fk_ref`:
/// the key of the OLD row at `cursor_id` and the NEW key, whose column at
/// position `pos` is in register `new_reg(pos)`, compare equal, as a search
/// of child rows compares them. A NULL column counts as changed.
#[expect(clippy::too_many_arguments)]
fn emit_kept_key_check(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    child_tbl: &BTreeTable,
    fk_ref: &ResolvedFkRef,
    cursor_id: usize,
    old_rowid_reg: usize,
    new_reg: &dyn Fn(usize) -> usize,
    changed: BranchOffset,
) -> Result<()> {
    let old_row = emit_columns_and_dependencies(
        program,
        child_tbl,
        cursor_id,
        old_rowid_reg,
        fk_ref.columns.iter().map(|column| column.child_pos),
        resolver,
    )?;

    for column in fk_ref.columns.iter() {
        let old_reg = old_row.to_column_reg(column.child_pos);
        let old = emit_child_value_in_search_form(program, resolver, child_tbl, column, old_reg)?;
        let new_reg = new_reg(column.child_pos);
        let new = emit_child_value_in_search_form(program, resolver, child_tbl, column, new_reg)?;
        program.emit_insn(Insn::Ne {
            lhs: old,
            rhs: new,
            target_pc: changed,
            flags: CmpInsFlags::default().jump_if_null(),
            collation: column.parent.collation.clone(),
        });
    }
    Ok(())
}

/// Builds the error info for a missing parent row, and emits the OUTPUT of the
/// child key values it reports. Emit it on the violation path only.
pub(super) fn fk_constraint_info(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    child_table: &BTreeTable,
    fk: &ForeignKey,
    regs: Vec<usize>,
) -> Result<ConstraintInfo> {
    let name = fk.constraint_name.clone();
    let mut info = ConstraintInfo::fk(
        child_table.name.as_str(),
        name,
        fk.child_columns.iter().map(String::as_str),
        regs,
        fk.parent_table.as_str().to_string(),
    );
    emit_typed_constraint_values_output(program, resolver, child_table, &mut info, &[])?;
    Ok(info)
}

/// Context for FK action execution: holds register info for OLD/NEW parent key values
#[derive(Debug)]
pub(super) struct FkActionContext {
    /// Registers containing OLD parent key values (for DELETE and UPDATE)
    old_key_registers: Vec<usize>,
    /// Registers containing NEW parent key values (for UPDATE only)
    new_key_registers: Option<Vec<usize>>,
    /// Whether the NEW key registers hold the parent's stored key, which the
    /// action writes into the child without the input conversion.
    new_key_is_stored: bool,
}

impl FkActionContext {
    fn new_for_delete(old_key_registers: Vec<usize>) -> Self {
        Self {
            old_key_registers,
            new_key_registers: None,
            new_key_is_stored: false,
        }
    }

    fn new_for_update(
        old_key_registers: Vec<usize>,
        new_key_registers: Vec<usize>,
        new_key_is_stored: bool,
    ) -> Self {
        Self {
            old_key_registers,
            new_key_registers: Some(new_key_registers),
            new_key_is_stored,
        }
    }

    /// Return which generated action program this context runs.
    ///
    /// Delete actions only have old parent key values. Update actions have old
    /// and new parent key values. The recursive compile stack uses this to keep
    /// delete and update action programs separate for the same foreign key.
    fn parent_change(&self) -> FkActionParentChange {
        if self.new_key_registers.is_some() {
            FkActionParentChange::Update
        } else {
            FkActionParentChange::Delete
        }
    }
}

/// Copy key values from value registers into destination registers.
/// Handles rowid aliasing for columns that are rowid aliases.
fn copy_key_from_values(
    program: &mut ProgramBuilder,
    parent_bt: &BTreeTable,
    parent_cols: &[String],
    values_start: usize,
    layout: &ColumnLayout,
    rowid_reg: usize,
    dest_start: usize,
) -> Result<()> {
    for (i, pcol) in parent_cols.iter().enumerate() {
        let (pos, col) = parent_bt
            .get_column(pcol)
            .ok_or_else(|| LimboError::InternalError(format!("col {pcol} missing")))?;
        program.emit_insn(Insn::Copy {
            src_reg: layout.column_register(values_start, rowid_reg, pos, col),
            dst_reg: dest_start + i,
            extra_amount: 0,
        });
    }
    Ok(())
}

/// Emit instructions to detect if key values have changed between old and new
/// registers. NULL values compare equal here, and each key column compares with
/// the collation of its parent column, matching SQLite's FK action WHEN guard
/// (`old.k IS new.k`, where old.k has the parent column's collation). Jumps to
/// `skip_label` if all values are equal, falls through to `changed_label` if
/// any differ.
fn emit_key_change_check<'a>(
    program: &mut ProgramBuilder,
    old_key_start: usize,
    new_key_start: usize,
    parent_collations: impl ExactSizeIterator<Item = &'a CollationSeq>,
    skip_label: BranchOffset,
    changed_label: BranchOffset,
) {
    let ncols = parent_collations.len();

    for (i, collation) in parent_collations.enumerate() {
        let next = if i + 1 == ncols {
            None
        } else {
            Some(program.allocate_label())
        };
        program.emit_insn(Insn::Eq {
            lhs: old_key_start + i,
            rhs: new_key_start + i,
            target_pc: next.unwrap_or(skip_label),
            flags: CmpInsFlags::default().null_eq(),
            collation: collation.clone(),
        });
        program.emit_insn(Insn::Goto {
            target_pc: changed_label,
        });
        if let Some(n) = next {
            program.preassign_label_to_next_insn(n);
        }
    }
}

/// Common options for FK action subprogram builders.
const FK_SUBPROGRAM_OPTS: ProgramBuilderOpts = ProgramBuilderOpts::new(2, 32, 4);

/// Compile and emit a foreign-key action as a subprogram.
///
/// This is the common implementation for CASCADE DELETE, SET NULL, SET DEFAULT,
/// and CASCADE UPDATE. The recursive case is handled before compiling a new
/// subprogram: if the same foreign-key action is already being compiled, this
/// emits a call to that in-progress program instead of compiling forever.
///
/// This is required for self-referential cascades and foreign-key cycles. In
/// both cases, the generated action SQL can fire the same action again before
/// the first action program has finished compiling.
fn emit_fk_action_subprogram(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    connection: &Arc<Connection>,
    stmt: Box<ast::Stmt>,
    ctx: &FkActionContext,
    foreign_key: Arc<ForeignKey>,
    description: &'static str,
) -> Result<()> {
    let parent_change = ctx.parent_change();
    let shared = Rc::clone(&resolver.fork_shared);

    let subprogram = if let Some(slot) = shared
        .fk_action_compile_stack
        .find(&foreign_key, parent_change)
    {
        assert!(
            program.flags.is_subprogram(),
            "recursive foreign-key action calls must be emitted from a foreign-key action subprogram"
        );
        Subprogram::Pending(slot)
    } else {
        let depth = crate::vdbe::nested_program_depth(program.subprogram_depth())?;
        // new_program_builder makes the large builder in its own stack frame,
        // and not in this frame, which is on the recursive path of nested
        // programs (see translate_inner).
        let mut subprogram_builder = new_program_builder(
            connection,
            StatementAllocationSite::TriggerProgramBuilder,
            || {
                ProgramBuilder::new_for_subprogram(
                    QueryMode::Normal,
                    program.ident_rules(),
                    program.capture_data_changes_info().clone(),
                    FK_SUBPROGRAM_OPTS,
                    program.is_mvcc_enabled(),
                    depth,
                )
            },
        )?;
        subprogram_builder
            .flags
            .set_writes_stored_values(ctx.new_key_is_stored);
        let entry = FkActionCompileStack::push(&shared, foreign_key, parent_change);
        subprogram_builder.prologue();
        // Foreign-key actions see every row and need no privileges, as in
        // PostgreSQL, so a cascading delete also removes the rows that
        // row-level security hides from the role whose delete started it.
        resolver.as_superuser(|resolver| {
            translate_inner(
                stmt,
                resolver,
                &mut subprogram_builder,
                connection,
                description,
                &BindScope::default(),
            )
        })?;
        subprogram_builder.epilogue(resolver.schema());
        let built = build_program(subprogram_builder, connection, true, description)?;
        let prepared = built.prepared().clone();
        entry
            .slot
            .set(Arc::downgrade(&prepared))
            .expect("foreign-key action subprogram should be set exactly once");
        Subprogram::PreparedProgram(prepared)
    };

    // Foreign-key action subprograms can't contain RAISE(IGNORE), so ignore_jump_target
    // is a no-op that resolves to the next instruction (just falls through).
    let mut param_registers = ctx.old_key_registers.to_vec();
    if let Some(new_regs) = &ctx.new_key_registers {
        param_registers.extend(new_regs.iter().copied());
    }
    let ignore_jump_target = program.allocate_label();
    program.emit_insn(Insn::Program {
        param_registers: param_registers.into(),
        program: subprogram,
        ignore_jump_target,
    });
    program.preassign_label_to_next_insn(ignore_jump_target);

    Ok(())
}

/// Build the child table's name qualified with its database, main included,
/// because an unqualified name would find a TEMP table of the same name first.
fn qualified_table_name(table_name: &str, db_name: Option<&str>) -> QualifiedName {
    QualifiedName {
        namespace: db_name.map(Name::from_string),
        name: Name::from_string(table_name),
        alias: None,
    }
}

/// Generate the statement of the action that `fk_ref` takes when its parent
/// row is deleted or its parent key is updated (`parent_change`):
///
/// ```text
/// CASCADE on delete:  DELETE FROM child WHERE fk_col1 = ?1 AND ...
/// CASCADE on update:  UPDATE child SET fk_col1 = ?new1, ... WHERE fk_col1 = ?1 AND ...
/// SET NULL:           UPDATE child SET fk_col1 = NULL, ... WHERE fk_col1 = ?1 AND ...
/// SET DEFAULT:        UPDATE child SET fk_col1 = DEFAULT, ... WHERE fk_col1 = ?1 AND ...
/// ```
///
/// Parameters `?1..?n` hold the old parent key, and `?n+1..?2n` the new
/// parent key. Each parameter has the type of the key value that it holds,
/// which is the parent key column's type, like a trigger's OLD and NEW. A
/// column without a default gets NULL for SET DEFAULT. Also returns the description
/// of the action program.
///
/// It returns the statement in a [Box] and it is not inlined, so that the frames
/// on the recursive path of nested programs keep only the [Box] (see
/// [translate_inner]).
#[inline(never)]
fn generate_fk_action_stmt(
    fk_ref: &ResolvedFkRef,
    action: RefAct,
    parent_change: FkActionParentChange,
    db_name: Option<&str>,
) -> Result<(Box<ast::Stmt>, &'static str)> {
    let child_cols = &fk_ref.fk.child_columns;
    let tbl_name = qualified_table_name(&fk_ref.child_table.name.key(), db_name);
    // `child_col1 = ?1 AND child_col2 = ?2 ...`. As in SQLite's
    // `fkActionTrigger`, the OLD key value is the left operand of each `=`,
    // so the collation and the affinity of its parameter decide the
    // comparison. In a typed dialect, the parameter has the parent key column's type.
    let mut conditions: Option<Expr> = None;

    for (i, (column, child_col)) in fk_ref.columns.iter().zip(child_cols.iter()).enumerate() {
        let condition = match typed_key_parameter(&fk_ref.parent_table, column.parent.pos, i + 1) {
            // FIXME(pg-catalog): PostgreSQL compares with the key's stored operator (conpfeqop).
            // Here the typer resolves `=`. An operator node of pfeqop replaces this.
            Some(parameter) => Expr::Unresolved(Box::new(ast::Unresolved::Operator {
                name: ast::OperatorName::unqualified("="),
                left: Some(Expr::Parameter(parameter)),
                right: action_child_key(column, child_col),
            })),
            None => Expr::Binary(
                Box::new(Expr::Parameter(action_old_key_parameter(column, i)?)),
                ast::Operator::Equals,
                Box::new(action_child_key(column, child_col)),
            ),
        };
        conditions = Some(match conditions {
            None => condition,
            Some(conditions) => Expr::Binary(
                Box::new(conditions),
                ast::Operator::And,
                Box::new(condition),
            ),
        });
    }

    let where_clause = Some(Box::new(
        conditions.expect("a foreign key has at least one column"),
    ));
    let description = match (action, parent_change) {
        (RefAct::Cascade, FkActionParentChange::Delete) => {
            let stmt = ast::Stmt::Delete {
                with: None,
                tbl_name,
                indexed: None,
                where_clause,
                returning: vec![],
                truncate: false,
            };
            return Ok((Box::new(stmt), "fk cascade delete"));
        }
        (RefAct::Cascade, FkActionParentChange::Update) => "fk cascade update",
        (RefAct::SetNull, _) => "fk set null",
        (RefAct::SetDefault, _) => "fk set default",
        (RefAct::NoAction | RefAct::Restrict, _) => {
            unreachable!("NO ACTION and RESTRICT foreign keys have no action program")
        }
    };
    let sets = child_cols
        .iter()
        .enumerate()
        .map(|(i, col)| {
            let value = match action {
                RefAct::Cascade => {
                    // The NEW key has the type of the parent column, so the
                    // action assigns it to the child column with the
                    // dialect's cast, as PostgreSQL does.
                    let column = &fk_ref.columns[i];
                    let index = child_cols.len() + i + 1;

                    Expr::Parameter(
                        match typed_key_parameter(&fk_ref.parent_table, column.parent.pos, index) {
                            Some(parameter) => parameter,
                            None => ast::Parameter::for_column(fk_param(index), None, false),
                        },
                    )
                }
                RefAct::SetDefault => Expr::Default,
                RefAct::SetNull => Expr::Literal(Literal::Null),
                RefAct::NoAction | RefAct::Restrict => unreachable!("rejected above"),
            };

            Ok(ast::Set {
                col_names: vec![Name::from_string(col)],
                expr: Box::new(value),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let stmt = ast::Stmt::Update(ast::Update {
        with: None,
        or_conflict: None,
        tbl_name,
        indexed: None,
        sets,
        from: None,
        where_clause,
        returning: vec![],
    });

    Ok((Box::new(stmt), description))
}

/// The parameter of the OLD key value of key column `i` of `fk_ref` in the
/// WHERE clause of an action, typed as the parent column.
fn action_old_key_parameter(column: &ForeignKeyColumn, i: usize) -> Result<ast::Parameter> {
    let collation = match &column.parent.collation {
        CollationSeq::Text(collation) => Some(collation.name()),
        CollationSeq::Dialect(_) => {
            unreachable!("a typed key compares with a typed parameter")
        }
    };

    Ok(ast::Parameter::for_column(
        fk_param(i + 1),
        collation.as_deref(),
        column.parent.is_rowid,
    ))
}

/// In a typed dialect, the parameter `$index` for a key value of the column at `pos`, with the
/// column's type. None in SQLite.
fn typed_key_parameter(table: &BTreeTable, pos: usize, index: usize) -> Option<ast::Parameter> {
    let value_type = table.columns()[pos].value_type()?;
    Some(ast::Parameter::for_typed_column(
        fk_param(index),
        ast::DialectType {
            id: value_type.ty.id,
            modifier: ast::TypeMod::NONE,
        },
    ))
}

/// The child key column `child_col` as the WHERE clause of an action
/// compares it with the OLD key value: cast as the checks cast it (see
/// [ForeignKeyComparison::CastChildToType]), as in PostgreSQL's query of the
/// action (`$1 = k::bpchar`).
fn action_child_key(column: &ForeignKeyColumn, child_col: &str) -> Expr {
    let child_key = Expr::Id(Name::from_string(child_col));

    match &column.comparison {
        ForeignKeyComparison::CastChildToType { to } => Expr::Cast {
            expr: Box::new(child_key),
            type_name: Some(to.clone()),
        },
        ForeignKeyComparison::StoredValues => child_key,
    }
}

/// The parameter with 1-based number `index` of an FK action program.
fn fk_param(index: usize) -> std::num::NonZeroU32 {
    u32::try_from(index)
        .ok()
        .and_then(std::num::NonZeroU32::new)
        .expect("fk parameter index must fit into NonZeroU32")
}

/// The name of the child table's namespace, to qualify the child table of
/// `fk_ref` with in the SQL of an FK action.
fn child_namespace_name(
    resolver: &Resolver,
    fk_ref: &ResolvedFkRef,
    database_id: usize,
) -> Option<String> {
    resolver.name_of_namespace(NamespaceRef {
        database_id,
        id: fk_ref.child_namespace,
    })
}

/// Compile and emit the action of `fk_ref` as a sub-program: its ON DELETE
/// action when `ctx` is for a deleted parent row, its ON UPDATE action when
/// `ctx` is for an updated parent key.
///
/// The cursors of the action have no [`CommitCheck`]. The statement
/// checked the same key before it runs the action, and that check records the
/// read. The action writes each child row that it finds, so the write set has
/// these rows.
fn fire_fk_action(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    fk_ref: &ResolvedFkRef,
    connection: &Arc<Connection>,
    ctx: &FkActionContext,
    database_id: usize,
) -> Result<()> {
    let parent_change = ctx.parent_change();
    let action = match parent_change {
        FkActionParentChange::Delete => fk_ref.fk.on_delete,
        FkActionParentChange::Update => fk_ref.fk.on_update,
    };
    let db_name = child_namespace_name(resolver, fk_ref, database_id);
    let (stmt, description) =
        generate_fk_action_stmt(fk_ref, action, parent_change, db_name.as_deref())?;
    emit_fk_action_subprogram(
        program,
        resolver,
        connection,
        stmt,
        ctx,
        fk_ref.fk.clone(),
        description,
    )
}

/// Makes COMMIT fail when another transaction added a row to a table that
/// references `table_name`. A TRUNCATE of `table_name` runs no foreign key
/// check, because it also empties each such table. But it does not see a child
/// row that another transaction adds after its snapshot.
pub(super) fn emit_new_child_row_checks(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table_name: &str,
    namespace: NamespaceRef,
) -> Result<()> {
    let database_id = namespace.database_id;

    if !program.is_mvcc_enabled() || database_id == crate::TEMP_DB_ID {
        return Ok(());
    }

    // The TRUNCATE checks no key, so a key with a mismatch does not fail it.
    let fk_refs = resolver.with_schema(database_id, |s| {
        s.resolved_fks_referencing_dropped_table(namespace.id, table_name)
    })?;

    for fk_ref in &fk_refs {
        let child_table = &fk_ref.child_table;

        // With foreign keys on, no statement adds a row to a child table
        // WITHOUT ROWID.
        if !child_table.has_rowid {
            continue;
        }

        let cursor_id = open_read_table(
            program,
            child_table,
            database_id,
            CursorMark::TransactionDefault,
        )?;
        program.emit_insn(Insn::CheckNewRowsAtCommit {
            cursor_id,
            key_start_reg: 0,
            columns: Box::default(),
        });
        program.emit_insn(Insn::Close { cursor_id });
    }

    Ok(())
}

/// The foreign key columns of `fk_ref` for an [Insn::CheckNewRowsAtCommit] of
/// the child rows of a key, or None when COMMIT cannot check these rows one by
/// one. `search` selects how a child key and the key compare. Without a new-row
/// check, a scan of the child table records that it read the whole table.
///
/// COMMIT compares the stored values of a new child row with the key, as the
/// comparison opcodes do without a conversion. So each child column must be the
/// rowid or a stored column, the key must compare stored values, and the
/// comparison must have the SQLite order of values: the comparison function of
/// a typed dialect can compare stored values in another way.
fn new_row_check_columns(
    program: &ProgramBuilder,
    fk_ref: &ResolvedFkRef,
    search: ChildRowsSearch,
    database_id: usize,
) -> Result<Option<Box<[NewRowCheckColumn]>>> {
    // A repair scan decrements the violation counter for each matching child
    // row in the snapshot, so a concurrent delete or update of that row would
    // invalidate the repair and must conflict via `CommitCheck::AnyChange`.
    // Only an MVCC transaction checks its reads, and the temp database never
    // uses MVCC. For an attached database in the WAL mode, the instruction does
    // nothing.
    if !search.only_new_rows_can_break_read()
        || !program.is_mvcc_enabled()
        || database_id == crate::TEMP_DB_ID
    {
        return Ok(None);
    }

    let child_table = &fk_ref.child_table;

    if !child_table.has_rowid {
        return Ok(None);
    }

    let mut columns = Vec::new();
    columns.try_reserve_exact(fk_ref.columns.len())?;

    for column in fk_ref.columns.iter() {
        match &column.comparison {
            ForeignKeyComparison::StoredValues => {}
            ForeignKeyComparison::CastChildToType { .. } => return Ok(None),
        }

        // A child key matches a parent key when they compare equal under the
        // collation of the parent column.
        let collation = match &column.parent.collation {
            CollationSeq::Text(collation) => *collation,
            CollationSeq::Dialect(_) => return Ok(None),
        };
        let child_column = &child_table.columns()[column.child_pos];
        let source = if child_column.is_rowid_alias() {
            ColumnSource::Rowid
        } else if child_column.is_virtual_generated() {
            return Ok(None);
        } else {
            ColumnSource::Field(child_table.logical_to_physical_column(column.child_pos))
        };
        columns.push(NewRowCheckColumn {
            source,
            affinity: search.affinity(column),
            collation,
        });
    }

    Ok(Some(columns.into_boxed_slice()))
}

/// A prepared foreign key step to run after a parent row is deleted: either
/// an `ON DELETE` action subprogram (`CASCADE`, `SET NULL`, `SET DEFAULT`), or
/// an `ON DELETE RESTRICT` check at its turn in key order.
pub(super) enum PreparedFkDeleteStep {
    Action {
        fk_ref: ResolvedFkRef,
        ctx: FkActionContext,
    },
    Restrict {
        fk_ref: ResolvedFkRef,
        old_key_start: usize,
    },
}

pub(super) struct ForeignKeyActions<T>(Vec<T>);

impl<T> Default for ForeignKeyActions<T> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

impl ForeignKeyActions<PreparedFkDeleteStep> {
    /// The foreign key work that comes before the delete of a row, in the
    /// order of SQLite's `sqlite3FkCheck`:
    ///
    /// 1. For each foreign key of the row's own table, cancel the violation
    ///    of the row when its parent is missing.
    /// 2. For each foreign key that references the table, count the child
    ///    rows that the delete leaves without a parent. RESTRICT fails at
    ///    once for a dialect that checks it before the actions of the other
    ///    keys.
    ///
    /// In this order, a row that was missing its parent before the statement
    /// cannot cancel a violation that its own delete counts.
    ///
    /// Returns the prepared steps, which are the CASCADE/SetNull/SetDefault
    /// actions and the other RESTRICT checks. They must be fired AFTER the row
    /// is deleted (step 4 per SQLite docs: delete parent row first, then
    /// perform FK cascade actions).
    ///
    /// The steps are in the order in which SQLite runs them (see
    /// [crate::schema::Schema::resolved_fks_referencing]). The order decides
    /// the result when two keys reference the row from one child row: a
    /// RESTRICT fails only if no earlier action deleted or changed that row.
    pub(super) fn prepare_fk_delete_actions(
        program: &mut ProgramBuilder,
        resolver: &mut Resolver,
        parent_table_name: &str,
        parent_cursor_id: usize,
        parent_rowid_reg: usize,
        namespace: NamespaceRef,
    ) -> Result<ForeignKeyActions<PreparedFkDeleteStep>> {
        let database_id = namespace.database_id;
        let parent_bt = resolver
            .with_schema(database_id, |s| {
                s.get_btree_table(namespace.id, parent_table_name)
            })
            .ok_or_else(|| LimboError::InternalError("parent not btree".into()))?;

        emit_fk_child_decrement_on_delete(
            program,
            &parent_bt,
            parent_table_name,
            parent_cursor_id,
            parent_rowid_reg,
            namespace,
            resolver,
        )?;

        let mut prepared = Vec::new();

        for fk_ref in
            fks_referencing_deleted_table(program, resolver, namespace, parent_table_name)?
        {
            let parent_cols: &[String] = &fk_ref.parent_cols;
            let ncols = parent_cols.len();
            let key_regs_start = program.alloc_registers(ncols);

            build_parent_key(
                program,
                &parent_bt,
                parent_cols,
                parent_cursor_id,
                parent_rowid_reg,
                key_regs_start,
                resolver,
            )?;

            // Count the child rows that reference the old parent key, for
            // every action, like SQLite's fkScanChildren. A RESTRICT that the
            // dialect checks before the actions keeps its violation for the
            // end of the statement instead. A CASCADE, SET
            // NULL or SET DEFAULT action subtracts one for each child row that
            // it deletes or updates. A child row that the action does not
            // change (for example due to an affinity mismatch or
            // RAISE(IGNORE)) leaves a count that fails the statement.
            emit_fk_delete_parent_existence_check_single(
                program,
                &fk_ref,
                key_regs_start,
                parent_rowid_reg,
                database_id,
                resolver,
            )?;

            match fk_ref.fk.on_delete {
                RefAct::NoAction => {}
                RefAct::Restrict => {
                    // PRAGMA defer_foreign_keys leaves the count above for
                    // COMMIT to check.
                    if restrict_is_checked_at_its_turn(resolver) {
                        prepared.push(PreparedFkDeleteStep::Restrict {
                            fk_ref,
                            old_key_start: key_regs_start,
                        });
                    }
                }
                RefAct::Cascade | RefAct::SetNull | RefAct::SetDefault => {
                    let old_key_registers: Vec<usize> =
                        (key_regs_start..key_regs_start + ncols).collect();
                    let ctx = FkActionContext::new_for_delete(old_key_registers);
                    prepared.push(PreparedFkDeleteStep::Action { fk_ref, ctx });
                }
            }
        }

        Ok(ForeignKeyActions(prepared))
    }

    /// Phase 2 of FK delete actions: fire the CASCADE/SetNull/SetDefault
    /// sub-programs and the RESTRICT checks, in their order.
    /// Must be called AFTER the parent row is deleted from the B-tree.
    pub(super) fn fire_prepared_fk_delete_actions(
        self,
        program: &mut ProgramBuilder,
        resolver: &mut Resolver,
        connection: &Arc<Connection>,
        database_id: usize,
    ) -> Result<()> {
        let prepared = self.0;
        if prepared.is_empty() {
            return Ok(());
        }

        // The steps stay in the vector, so that no copy of a step is in
        // this frame, which is on the recursive path of nested programs (see
        // translate_inner).
        for step in &prepared {
            match step {
                PreparedFkDeleteStep::Action { fk_ref, ctx } => {
                    fire_fk_action(program, resolver, fk_ref, connection, ctx, database_id)?;
                }
                // Like the RAISE(ABORT) of SQLite's RESTRICT trigger, fail at
                // once if a child row still references the deleted key, also
                // when the key is deferred.
                PreparedFkDeleteStep::Restrict {
                    fk_ref,
                    old_key_start,
                } => {
                    emit_scan_fk_children(
                        program,
                        fk_ref,
                        ChildRowsSearch::RestrictTrigger,
                        *old_key_start,
                        None,
                        database_id,
                        resolver,
                        |p| emit_fk_restrict_halt(p, None),
                    )?;
                }
            }
        }

        Ok(())
    }
}

/// Counts each child row that references the parent key in `parent_key_start`
/// before the row is deleted, like SQLite's `sqlite3FkCheck`. A violation of a
/// deferred key counts for COMMIT, and another violation fails the statement
/// unless a later step of the statement removes it.
///
/// For an `ON DELETE RESTRICT` key of a dialect that checks such keys before
/// the actions of the other keys, a child row is a RESTRICT violation that
/// the end of the statement reports.
fn emit_fk_delete_parent_existence_check_single(
    program: &mut ProgramBuilder,
    fk_ref: &ResolvedFkRef,
    parent_key_start: usize,
    parent_rowid_reg: usize,
    database_id: usize,
    resolver: &Resolver,
) -> Result<()> {
    emit_scan_fk_children(
        program,
        fk_ref,
        ChildRowsSearch::CountViolations,
        parent_key_start,
        // The row does not count as a child of itself, because it goes away.
        fk_ref.is_self_referencing().then_some(parent_rowid_reg),
        database_id,
        resolver,
        |p| {
            emit_fk_referenced_parent_violation(
                p,
                resolver,
                fk_ref,
                (parent_key_start..parent_key_start + fk_ref.parent_cols.len()).collect(),
                fk_ref.fk.on_delete,
            )
        },
    )
}

/// Reports that a DELETE or UPDATE removes the parent key in
/// `parent_key_regs`, in the order of `fk_ref.parent_cols`, while a row of
/// `fk_ref`'s child table still references it. `action` is the action of the
/// key for that statement. A key for which [restrict_is_checked_before_actions]
/// holds emits `Insn::FkRestrict`. Otherwise the child row is counted, and a later step of
/// the statement, or a later statement for a deferred key, can take the count
/// back.
///
/// The count carries the removed key only when it is a violation that the
/// end of the statement reports: the key is not deferred, and it has no
/// action that removes the reference.
fn emit_fk_referenced_parent_violation(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    fk_ref: &ResolvedFkRef,
    parent_key_regs: Vec<usize>,
    action: RefAct,
) -> Result<()> {
    let checked_before_actions = restrict_is_checked_before_actions(resolver, action);

    if !checked_before_actions {
        let counter = resolver.fk_counter(&fk_ref.fk);
        let action_removes_reference = match action {
            RefAct::Cascade | RefAct::SetNull | RefAct::SetDefault => true,
            RefAct::NoAction | RefAct::Restrict => false,
        };

        if action_removes_reference {
            // The action of the key runs after this count and takes the count
            // back for each child row that it deletes or changes.
            program.emit_insn(Insn::FkCounter {
                count: FkCount::PendingAction,
                counter,
            });
            return Ok(());
        }
        if let FkCounterKind::Transaction(_) = counter {
            // COMMIT reports a deferred violation without the key.
            return emit_fk_violation(program, counter, None);
        }
    }

    let mut info = ConstraintInfo {
        kind: crate::ConstraintKind::ForeignKey,
        constraint_name: fk_ref.fk.constraint_name.clone(),
        index: None,
        table_name: Name::exact_str(fk_ref.parent_table.name.as_str()),
        column_names: fk_ref
            .parent_cols
            .iter()
            .map(|col| Name::exact_str(col))
            .collect(),
        violation_regs: ConstraintInfo::violation_regs(parent_key_regs),
        row_values: false,
        foreign_key: Some(Box::new(crate::ForeignKeyViolation::ReferencedParent {
            child_table: fk_ref.child_table.name.as_str().to_string(),
            child_columns: fk_ref.fk.child_columns.to_vec(),
            restrict: checked_before_actions,
        })),
    };
    emit_typed_constraint_values_output(program, resolver, &fk_ref.parent_table, &mut info, &[])?;

    if checked_before_actions {
        program.emit_insn(Insn::FkRestrict {
            constraint_info: Some(Box::new(info)),
        });
        Ok(())
    } else {
        emit_fk_violation(program, FkCounterKind::Statement, Some(Box::new(info)))
    }
}

/// Whether a foreign key with `action` is a RESTRICT key that is checked
/// before the actions of the other keys when a statement removes a parent key
/// that a child row references. This holds for a RESTRICT key of a dialect
/// that checks RESTRICT before the actions. For another dialect the child row
/// is counted, and the RESTRICT key is checked at its turn (see
/// [restrict_is_checked_at_its_turn]).
fn restrict_is_checked_before_actions(resolver: &Resolver, action: RefAct) -> bool {
    resolver.fk_action_is_restrict(action)
        && resolver.facts().foreign_keys.checks_restrict_before_actions
}

/// The foreign keys that reference `table_name`, for a DELETE of its rows.
/// When DROP TABLE runs the DELETE, the keys that have a mismatch are left
/// out (see [crate::schema::Schema::resolved_fks_referencing_dropped_table]).
fn fks_referencing_deleted_table(
    program: &ProgramBuilder,
    resolver: &Resolver,
    namespace: NamespaceRef,
    table_name: &str,
) -> Result<crate::alloc::Vec<ResolvedFkRef>> {
    resolver.with_schema(namespace.database_id, |s| {
        if program.flags.deletes_rows_of_dropped_table() {
            s.resolved_fks_referencing_dropped_table(namespace.id, table_name)
        } else {
            s.resolved_fks_referencing(namespace.id, table_name)
        }
    })
}

/// Whether any foreign key in `affected_parent_fks` needs
/// [fire_fk_update_actions] to run after a parent row is updated.
pub(super) fn has_post_update_fk_steps(
    resolver: &Resolver,
    affected_parent_fks: &[ResolvedFkRef],
) -> bool {
    affected_parent_fks.iter().any(|fk| match fk.fk.on_update {
        RefAct::Cascade | RefAct::SetNull | RefAct::SetDefault => true,
        RefAct::Restrict => restrict_is_checked_at_its_turn(resolver),
        RefAct::NoAction => false,
    })
}

/// Fire FK actions and per-turn RESTRICT checks for UPDATE on a parent table.
/// This is called after the UPDATE is performed but before AFTER triggers.
/// `old_values_start` is the register where OLD column values are stored (loaded before Delete+Insert),
/// in the order that `old_image_layout` gives.
#[expect(clippy::too_many_arguments)]
pub(super) fn fire_fk_update_actions(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    parent_table_name: &str,
    old_rowid_reg: usize,
    old_values_start: usize,
    old_image_layout: &ColumnLayout,
    new_values_start: usize,
    new_rowid_reg: usize,
    connection: &Arc<Connection>,
    namespace: NamespaceRef,
    affected_parent_fks: &[ResolvedFkRef],
) -> Result<()> {
    let database_id = namespace.database_id;
    let parent_bt = resolver
        .with_schema(database_id, |s| {
            s.get_btree_table(namespace.id, parent_table_name)
        })
        .ok_or_else(|| LimboError::InternalError("parent not btree".into()))?;

    // The NEW image lives in the UPDATE's packed DML layout (non-virtual first, virtual after).
    let new_image_layout = ColumnLayout::from_btree(&parent_bt)?;

    for fk_ref in affected_parent_fks {
        match fk_ref.fk.on_update {
            RefAct::NoAction => continue,
            RefAct::Restrict if !restrict_is_checked_at_its_turn(resolver) => continue,
            RefAct::Restrict | RefAct::Cascade | RefAct::SetNull | RefAct::SetDefault => {}
        }

        let parent_cols: &[String] = &fk_ref.parent_cols;
        let ncols = parent_cols.len();

        // Copy OLD and NEW parent key values using the helper
        let old_key_start = program.alloc_registers(ncols);
        copy_key_from_values(
            program,
            &parent_bt,
            parent_cols,
            old_values_start,
            old_image_layout,
            old_rowid_reg,
            old_key_start,
        )?;

        let new_key_start = program.alloc_registers(ncols);
        copy_key_from_values(
            program,
            &parent_bt,
            parent_cols,
            new_values_start,
            &new_image_layout,
            new_rowid_reg,
            new_key_start,
        )?;

        // Check if parent key changed - skip action/check if all values are equal
        let skip_action = program.allocate_label();
        let key_changed = program.allocate_label();
        emit_key_change_check(
            program,
            old_key_start,
            new_key_start,
            fk_ref.parent_key().map(|parent| &parent.collation),
            skip_action,
            key_changed,
        );

        program.preassign_label_to_next_insn(key_changed);

        if fk_ref.fk.on_update == RefAct::Restrict {
            // Like the RAISE(ABORT) of SQLite's RESTRICT trigger, fail at once
            // if a child row still references the old key at the turn of this
            // key, also when the key is deferred.
            emit_scan_fk_children(
                program,
                fk_ref,
                ChildRowsSearch::RestrictTrigger,
                old_key_start,
                None,
                database_id,
                resolver,
                |p| emit_fk_restrict_halt(p, None),
            )?;
        } else {
            // ON UPDATE CASCADE copies the parent's stored key into a child column
            // of the same type, as PostgreSQL copies a value assigned to a column
            // of its own type. A child column of another type converts the
            // parent's value as an input value.
            let new_key_is_stored = matches!(fk_ref.fk.on_update, RefAct::Cascade)
                && child_key_takes_parent_stored_key(fk_ref);

            let old_key_registers: Vec<usize> = (old_key_start..old_key_start + ncols).collect();
            let new_key_registers: Vec<usize> = (new_key_start..new_key_start + ncols).collect();

            let ctx = FkActionContext::new_for_update(
                old_key_registers,
                new_key_registers,
                new_key_is_stored,
            );

            fire_fk_action(program, resolver, fk_ref, connection, &ctx, database_id)?;
        }

        program.preassign_label_to_next_insn(skip_action);
    }

    Ok(())
}

/// Whether a RESTRICT key fails the statement at its turn among the keys
/// that apply to a deleted or updated parent row, after the actions of the
/// keys that come before it. With PRAGMA defer_foreign_keys, COMMIT checks
/// the count of the key instead, and a dialect can check RESTRICT before
/// all actions (see [crate::dialect::ForeignKeyFacts::checks_restrict_before_actions]).
fn restrict_is_checked_at_its_turn(resolver: &Resolver) -> bool {
    resolver.fk_action_is_restrict(RefAct::Restrict)
        && !resolver.facts().foreign_keys.checks_restrict_before_actions
}

/// Which comparison of SQLite a search of child rows copies. The two can
/// find different rows when the parent and child key columns have different
/// affinities.
#[derive(Clone, Copy)]
pub(super) enum ChildRowsSearch {
    /// `parent_col = child_col` with the affinities of the two columns, as in
    /// SQLite's `fkScanChildren`, when a removed parent key looks for child
    /// rows that still reference it. The count of violations uses it. The
    /// RESTRICT check of a dialect that checks RESTRICT before the actions uses
    /// it too, because PostgreSQL compares the key values with the equality of
    /// their type, and the RESTRICT trigger is a SQLite rule.
    CountViolations,

    /// `parent_col = child_col` with the affinities of the two columns, as in
    /// SQLite's `fkScanChildren`, when an added parent key decrements the
    /// violation counter for each child row that references it.
    RepairViolations,

    /// `OLD.parent_col = child_col`, as in SQLite's RESTRICT trigger. The
    /// RESTRICT check at its turn uses it.
    RestrictTrigger,
}

impl ChildRowsSearch {
    fn affinity(self, column: &ForeignKeyColumn) -> Affinity {
        match self {
            Self::CountViolations | Self::RepairViolations => column.comparison_affinity,
            Self::RestrictTrigger => column.restrict_trigger_affinity,
        }
    }

    fn only_new_rows_can_break_read(self) -> bool {
        match self {
            Self::CountViolations | Self::RestrictTrigger => true,
            Self::RepairViolations => false,
        }
    }
}

/// Scans child rows referencing, through `fk_ref`, the parent key in the
/// registers starting at `parent_key_start`, emitting `on_match` for each
/// match. `search` selects how a child key and the parent key compare. A key
/// that has a NULL matches no row. `skip_child_rowid` leaves out the child
/// row whose rowid is in that register.
#[expect(clippy::too_many_arguments)]
pub(super) fn emit_scan_fk_children<F>(
    program: &mut ProgramBuilder,
    fk_ref: &ResolvedFkRef,
    search: ChildRowsSearch,
    parent_key_start: usize,
    skip_child_rowid: Option<usize>,
    database_id: usize,
    resolver: &Resolver,
    on_match: F,
) -> Result<()>
where
    F: FnMut(&mut ProgramBuilder) -> Result<()>,
{
    let ncols = fk_ref.columns.len();
    let skip_check = program.allocate_label();
    emit_skip_if_any_null(program, parent_key_start, ncols, skip_check);

    if let Some(ChildIndex {
        index,
        seek_columns,
    }) = child_index_for_fk(resolver, database_id, fk_ref, search)
    {
        let icur = open_read_index(
            program,
            &index,
            database_id,
            CursorMark::Check(CommitCheck::KeyExistence),
        )?;
        index_scan_match_any(
            program,
            icur,
            fk_ref,
            search,
            parent_key_start,
            seek_columns,
            skip_child_rowid,
            on_match,
        )?;
    } else {
        table_scan_match_any(
            program,
            fk_ref,
            search,
            parent_key_start,
            skip_child_rowid,
            database_id,
            resolver,
            on_match,
        )?;
    }

    program.preassign_label_to_next_insn(skip_check);
    Ok(())
}

/// Whether the parent's stored key is also the child's stored key, so ON UPDATE
/// CASCADE can copy it. Holds when no child key column is typed. A typed column
/// never qualifies, so its domain checks run.
fn child_key_takes_parent_stored_key(fk_ref: &ResolvedFkRef) -> bool {
    fk_ref.columns.iter().all(|column| {
        fk_ref.child_table.columns()[column.child_pos]
            .value_type()
            .is_none()
    })
}

/// Converts the child key in the registers from `start`, in the order of
/// `columns`, in place to the stored form of the parent key columns (see
/// [emit_child_value_in_parent_form]).
pub(super) fn emit_child_key_in_parent_form(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    child_table: &BTreeTable,
    columns: &[ForeignKeyColumn],
    start: usize,
) -> Result<()> {
    for (i, column) in columns.iter().enumerate() {
        let reg = start + i;

        match &column.comparison {
            ForeignKeyComparison::StoredValues => {}
            ForeignKeyComparison::CastChildToType { to } => {
                emit_typed_child_value_cast(program, resolver, child_table, column, to, reg, reg)?;
            }
        }
    }

    Ok(())
}

/// The register that holds the child key value of `column` in `src` in the
/// stored form of the parent key column: `src` itself when the two columns
/// compare their stored values, or a new register that holds the cast value.
pub(super) fn emit_child_value_in_parent_form(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    child_table: &BTreeTable,
    column: &ForeignKeyColumn,
    src: usize,
) -> Result<usize> {
    match &column.comparison {
        ForeignKeyComparison::StoredValues => Ok(src),
        ForeignKeyComparison::CastChildToType { to } => {
            let dest = program.alloc_register();
            emit_typed_child_value_cast(program, resolver, child_table, column, to, src, dest)?;
            Ok(dest)
        }
    }
}

/// The register that holds the child key value of `column` in `src` as a
/// search of child rows compares it with a key (the collation of the parent
/// column): `src` itself, or a new
/// register that holds the cast value when the comparison casts child values
/// ([ForeignKeyComparison::CastChildToType]).
fn emit_child_value_in_search_form(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    child_table: &BTreeTable,
    column: &ForeignKeyColumn,
    src: usize,
) -> Result<usize> {
    match &column.comparison {
        ForeignKeyComparison::StoredValues => Ok(src),
        ForeignKeyComparison::CastChildToType { to } => {
            let dest = program.alloc_register();
            emit_typed_child_value_cast(program, resolver, child_table, column, to, src, dest)?;
            Ok(dest)
        }
    }
}

/// Casts the child key value of `column` in `src` into `dest`, which can be
/// `src`, to `to` with the typer's cast ([ForeignKeyComparison::CastChildToType]).
fn emit_typed_child_value_cast(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    child_table: &BTreeTable,
    column: &ForeignKeyColumn,
    to: &ast::Type,
    src: usize,
    dest: usize,
) -> Result<()> {
    let typing = resolver.typing.typer();
    // The register holds a stored child column value, so cast from the child column's type.
    let child_type = child_table.columns()[column.child_pos]
        .value_type()
        .expect("every column of a typed table has a type");
    let mut cast = Expr::Cast {
        expr: Box::new(Expr::Typed(Box::new(ast::Typed::ExecParam {
            register: src,
            ty: child_type.ty,
            collation: child_type.collation,
        }))),
        type_name: Some(to.clone()),
    };
    typing.type_node(&mut cast, None)?;
    typing.finish_expr(&mut cast, crate::dialect::ExprClauseKind::Result, None)?;
    // `src` holds the current row's value, so the cast must not be hoisted as a constant.
    translate_expr_no_constant_opt(
        program,
        None,
        &cast,
        dest,
        resolver,
        NoConstantOptReason::RegisterReuse,
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_change_check_treats_nulls_as_equal() {
        let mut program = ProgramBuilder::new(
            QueryMode::Normal,
            crate::schema::ident::SqliteIdentRules::get(),
            None,
            ProgramBuilderOpts::new(0, 4, 2),
        );
        let skip = program.allocate_label();
        let changed = program.allocate_label();

        let binary = CollationSeq::BINARY;
        emit_key_change_check(&mut program, 1, 2, std::iter::once(&binary), skip, changed);

        assert!(
            program.insns.iter().any(|insn| matches!(
                insn,
                Insn::Eq {
                    lhs: 1,
                    rhs: 2,
                    flags,
                    ..
                } if flags.has_nulleq()
            )),
            "FK UPDATE action guard must use IS semantics for OLD/NEW key comparison"
        );
    }
}
