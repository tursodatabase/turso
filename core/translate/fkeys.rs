use crate::ast::{self, Expr, Literal, Name, QualifiedName, RefAct};

use super::{
    build_program, new_program_builder, translate_inner, ProgramBuilder, ProgramBuilderOpts,
};
use crate::alloc::StatementAllocationSite;
use crate::namespace::NamespaceRef;
use crate::translate::emitter::{
    delete::{emit_fk_child_decrement_for_key, emit_fk_child_decrement_on_delete},
    emit_columns_and_dependencies,
};
use crate::translate::expr::{emit_constraint_values_output, emit_stored_column, BindScope};
use crate::translate::plan::ColumnMask;
use crate::turso_assert;
use crate::{
    error::SQLITE_CONSTRAINT_FOREIGNKEY,
    schema::{BTreeTable, ColumnLayout, ForeignKey, Index, ResolvedFkRef},
    sync::{Arc, OnceLock, Weak},
    translate::{collate::CollationSeq, emitter::Resolver},
    vdbe::{
        builder::{CursorType, DmlColumnContext, QueryMode},
        insn::{CmpInsFlags, ConstraintInfo, Insn, Subprogram},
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
#[derive(Clone, Default)]
pub(super) struct FkActionCompileStack(Rc<RefCell<Vec<FkActionCompileStackEntry>>>);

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

    /// Remember that a foreign-key action program is being compiled.
    ///
    /// The returned guard removes the entry from the stack when compilation
    /// ends, including when compilation returns an error.
    fn push(
        &self,
        foreign_key: Arc<ForeignKey>,
        parent_change: FkActionParentChange,
    ) -> FkActionCompileStackGuard {
        let slot = Arc::new(OnceLock::new());
        self.0.borrow_mut().push(FkActionCompileStackEntry {
            foreign_key,
            parent_change,
            slot: slot.clone(),
        });
        FkActionCompileStackGuard {
            stack: self.clone(),
            slot,
        }
    }
}

/// Removes a foreign-key action program from the compile stack when compilation ends.
struct FkActionCompileStackGuard {
    stack: FkActionCompileStack,
    slot: Arc<OnceLock<Weak<PreparedProgram>>>,
}

impl Drop for FkActionCompileStackGuard {
    fn drop(&mut self) {
        let ended = self
            .stack
            .0
            .borrow_mut()
            .pop()
            .expect("foreign-key action compilation stack underflow");
        debug_assert!(Arc::ptr_eq(&ended.slot, &self.slot));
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

#[inline]
pub fn emit_guarded_fk_decrement(
    program: &mut ProgramBuilder,
    label: BranchOffset,
    deferred: bool,
) {
    program.emit_insn(Insn::FkIfZero {
        deferred,
        target_pc: label,
    });
    program.emit_insn(Insn::FkCounter {
        constraint_info: None,
        increment_value: -1,
        deferred,
    });
}

pub fn affected_parent_fks_for_update(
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

/// Emit parent-side OLD/NEW key probes when a parent key actually changes.
#[expect(clippy::too_many_arguments)]
fn emit_parent_key_change_probes(
    program: &mut ProgramBuilder,
    incoming: &[&ResolvedFkRef],
    old_key_start: usize,
    new_key_start: usize,
    n_cols: usize,
    current_rowid_reg: usize,
    parent_table: &BTreeTable,
    database_id: usize,
    resolver: &Resolver,
) -> Result<()> {
    let skip = program.allocate_label();
    let changed = program.allocate_label();
    let key_collations = &incoming
        .first()
        .expect("parent key change probes need a foreign key")
        .parent_collations;
    turso_assert!(
        key_collations.len() == n_cols
            && incoming
                .iter()
                .all(|fk_ref| fk_ref.parent_collations == *key_collations),
        "foreign keys probed with one parent key must have its collations"
    );
    emit_key_change_check(
        program,
        old_key_start,
        new_key_start,
        key_collations,
        skip,
        changed,
    );

    program.preassign_label_to_next_insn(changed);
    emit_fk_parent_pk_change_counters(
        program,
        incoming,
        old_key_start,
        new_key_start,
        current_rowid_reg,
        parent_table,
        database_id,
        resolver,
    )?;
    program.preassign_label_to_next_insn(skip);
    Ok(())
}

/// Open a read cursor on an index and return its cursor id.
#[inline]
pub fn open_read_index(program: &mut ProgramBuilder, idx: &Arc<Index>, db: usize) -> usize {
    let icur = program.alloc_cursor_id(CursorType::BTreeIndex(idx.clone()));
    program.emit_insn(Insn::OpenRead {
        cursor_id: icur,
        root_page: idx.root_page,
        db,
    });
    icur
}

/// Open a read cursor on a table and return its cursor id.
#[inline]
pub fn open_read_table(program: &mut ProgramBuilder, tbl: &Arc<BTreeTable>, db: usize) -> usize {
    let tcur = program.alloc_cursor_id(CursorType::BTreeTable(tbl.clone()));
    program.emit_insn(Insn::OpenRead {
        cursor_id: tcur,
        root_page: tbl.root_page,
        db,
    });
    tcur
}

/// Copy `len` registers starting at `src_start` to a fresh block and apply index affinities.
/// Returns the destination start register.
#[inline]
fn copy_with_affinity(
    program: &mut ProgramBuilder,
    src_start: usize,
    len: usize,
    idx: &Index,
    aff_from_tbl: &BTreeTable,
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
            affinities: build_index_affinity_string(idx, aff_from_tbl),
        });
    }
    dst
}

/// Build an unpacked key for opcodes that require adjacent registers; rowid aliases
/// may resolve outside the compact column block.
#[inline]
pub(crate) fn copy_context_columns_with_affinity(
    program: &mut ProgramBuilder,
    dml_ctx: &DmlColumnContext,
    column_positions: &[usize],
    idx: &Index,
    aff_from_tbl: &BTreeTable,
) -> usize {
    let dst = program.alloc_registers(column_positions.len());
    for (i, pos) in column_positions.iter().enumerate() {
        program.emit_insn(Insn::Copy {
            src_reg: dml_ctx.to_column_reg(*pos),
            dst_reg: dst + i,
            extra_amount: 0,
        });
    }
    if let Some(count) = NonZeroUsize::new(column_positions.len()) {
        program.emit_insn(Insn::Affinity {
            start_reg: dst,
            count,
            affinities: build_index_affinity_string(idx, aff_from_tbl),
        });
    }
    dst
}

/// Issue an index probe using `Found`/`NotFound` and route to `on_found`/`on_not_found`.
pub fn index_probe<F, G>(
    program: &mut ProgramBuilder,
    icur: usize,
    record_reg: usize,
    num_regs: usize,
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
    on_not_found(program)?;
    program.emit_insn(Insn::Goto {
        target_pc: lbl_join,
    });

    // FOUND path
    program.preassign_label_to_next_insn(lbl_found);
    on_found(program)?;

    // Join & close once
    program.preassign_label_to_next_insn(lbl_join);
    program.emit_insn(Insn::Close { cursor_id: icur });
    Ok(())
}

/// Iterate the index entries whose leading columns equal `probe_start`.
///
/// Used when an FK parent-side probe needs the matching child rowid, for
/// example to ignore the row currently being updated in a self-referential FK.
pub(super) fn index_scan_match_any<F>(
    program: &mut ProgramBuilder,
    icur: usize,
    probe_start: usize,
    num_regs: usize,
    self_exclude_rowid: Option<usize>,
    mut on_match: F,
) -> Result<()>
where
    F: FnMut(&mut ProgramBuilder) -> Result<()>,
{
    let done = program.allocate_label();
    program.emit_insn(Insn::SeekGE {
        is_index: true,
        cursor_id: icur,
        start_reg: probe_start,
        num_regs,
        target_pc: done,
        eq_only: true,
        null_matching_mask: Default::default(),
    });

    let loop_top = program.allocate_label();
    program.preassign_label_to_next_insn(loop_top);
    program.emit_insn(Insn::IdxGT {
        cursor_id: icur,
        start_reg: probe_start,
        num_regs,
        target_pc: done,
    });

    let next_row = program.allocate_label();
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
    program.emit_insn(Insn::Close { cursor_id: icur });
    Ok(())
}

pub(super) fn emit_skip_if_any_null(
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

/// Child rows of a self-referential key that `table_scan_match_any` leaves out.
#[derive(Clone, Copy)]
pub enum SkipChildRowid {
    /// Skip the row whose rowid is in this register: the row that the
    /// statement deletes or updates. A deleted row needs no parent, and the
    /// child-side checks of an UPDATE decide about the row's own references.
    Equal(usize),
    /// Skip each row whose rowid is less than or equal to the rowid in this
    /// register. DROP TABLE deletes rows in rowid order, so these rows are
    /// gone before the parent row with that rowid is deleted.
    AtMost(usize),
}

/// Iterate a table and call `on_match` when all child columns equal the
/// non-NULL key at `parent_key_start`.
///
/// Rows with any NULL FK column do not reference a parent and are ignored. For
/// self-referential keys, `skip_child_rowid` skips rows by their rowid.
pub fn table_scan_match_any<F>(
    program: &mut ProgramBuilder,
    fk_ref: &ResolvedFkRef,
    parent_key_start: usize,
    skip_child_rowid: Option<SkipChildRowid>,
    database_id: usize,
    resolver: &Resolver,
    mut on_match: F,
) -> Result<()>
where
    F: FnMut(&mut ProgramBuilder) -> Result<()>,
{
    let child_tbl = &fk_ref.child_table;
    let child_positions = fk_ref
        .fk
        .child_columns
        .iter()
        .map(|cname| {
            child_tbl
                .get_column(cname)
                .map(|(pos, _)| pos)
                .ok_or_else(|| LimboError::InternalError(format!("child col {cname} missing")))
        })
        .collect::<Result<Vec<_>>>()?;
    let some_fk_cols_are_virtual = child_positions
        .iter()
        .any(|&pos| child_tbl.columns()[pos].is_virtual_generated());

    let ccur = open_read_table(program, child_tbl, database_id);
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
                child_positions.iter().copied(),
                resolver,
            )
        })
        .transpose()?;

    // Compare each FK column to parent key component.
    for (i, &pos) in child_positions.iter().enumerate() {
        let tmp = program.alloc_register();
        if let Some(ref ctx) = dml_ctx {
            program.emit_insn(Insn::Copy {
                src_reg: ctx.to_column_reg(pos),
                dst_reg: tmp,
                extra_amount: 0,
            });
        } else {
            emit_stored_column(program, ccur, pos, tmp, resolver)?;
        }
        program.emit_insn(Insn::IsNull {
            reg: tmp,
            target_pc: next_row,
        });

        let cont = program.allocate_label();
        program.emit_insn(Insn::Eq {
            lhs: tmp,
            rhs: parent_key_start + i,
            target_pc: cont,
            flags: CmpInsFlags::default().with_affinity(fk_ref.key_affinities[i]),
            collation: fk_ref.parent_collations[i].clone(),
        });
        program.emit_insn(Insn::Goto {
            target_pc: next_row,
        });
        program.preassign_label_to_next_insn(cont);
    }

    if let Some(skip_child_rowid) = skip_child_rowid {
        let child_rowid = program.alloc_register();
        let skip = program.allocate_label();
        program.emit_insn(Insn::RowId {
            cursor_id: ccur,
            dest: child_rowid,
        });
        let flags = CmpInsFlags::default();
        let collation = CollationSeq::for_internal_values();
        match skip_child_rowid {
            SkipChildRowid::Equal(rhs) => program.emit_insn(Insn::Eq {
                lhs: child_rowid,
                rhs,
                target_pc: skip,
                flags,
                collation,
            }),
            SkipChildRowid::AtMost(rhs) => program.emit_insn(Insn::Le {
                lhs: child_rowid,
                rhs,
                target_pc: skip,
                flags,
                collation,
            }),
        }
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
    program.emit_insn(Insn::Close { cursor_id: ccur });
    Ok(())
}

/// Build the index affinity mask string (one char per indexed column).
#[inline]
pub fn build_index_affinity_string(idx: &Index, table: &BTreeTable) -> String {
    idx.columns
        .iter()
        .map(|ic| table.columns()[ic.pos_in_table].affinity().aff_mask())
        .collect()
}

/// Increment a foreign key violation counter; for deferred FKs, this is a global counter
/// on the connection; for immediate FKs, this is a per-statement counter in the program state.
/// Used for NO ACTION behavior where violation is checked at statement/transaction end.
pub fn emit_fk_violation(
    program: &mut ProgramBuilder,
    deferred: bool,
    constraint_info: Option<Box<ConstraintInfo>>,
) -> Result<()> {
    program.emit_insn(Insn::FkCounter {
        constraint_info,
        increment_value: 1,
        deferred,
    });
    Ok(())
}

/// Emit an immediate HALT for FK violations.
pub fn emit_fk_restrict_halt(
    program: &mut ProgramBuilder,
    constraint_info: Option<Box<ConstraintInfo>>,
) -> Result<()> {
    program.emit_insn(Insn::Halt {
        constraint_info,
        err_code: SQLITE_CONSTRAINT_FOREIGNKEY,
        description: "FOREIGN KEY constraint failed".to_string(),
        on_error: None,
        description_reg: None,
    });
    Ok(())
}

/// Handles rowid and `INTEGER PRIMARY KEY` parent-key updates.
pub fn emit_rowid_pk_change_check(
    program: &mut ProgramBuilder,
    incoming: &[&ResolvedFkRef],
    old_rowid_reg: usize,
    new_rowid_reg: usize,
    parent_table: &BTreeTable,
    database_id: usize,
    resolver: &Resolver,
) -> Result<()> {
    emit_parent_key_change_probes(
        program,
        incoming,
        old_rowid_reg,
        new_rowid_reg,
        1,
        old_rowid_reg,
        parent_table,
        database_id,
        resolver,
    )
}

/// Handles parent-key updates backed by a UNIQUE index.
#[expect(clippy::too_many_arguments)]
pub fn emit_parent_index_key_change_checks(
    program: &mut ProgramBuilder,
    cursor_id: usize,
    new_values_start: usize,
    old_rowid_reg: usize,
    new_rowid_reg: usize,
    incoming: &[&ResolvedFkRef],
    table_btree: &BTreeTable,
    index: &Index,
    database_id: usize,
    resolver: &Resolver,
) -> Result<()> {
    // Only process FKs that reference this specific index.
    let matching_fks: Vec<_> = incoming
        .iter()
        .copied()
        .filter(|fk_ref| {
            fk_ref
                .parent_unique_index
                .as_ref()
                .is_some_and(|idx| idx.name.is(index.name.as_str()))
        })
        .collect();

    if matching_fks.is_empty() {
        return Ok(());
    }

    let idx_len = index.columns.len();
    let layout = table_btree.column_layout()?;
    let some_idx_columns_are_virtual = index
        .columns
        .iter()
        .any(|col| table_btree.columns()[col.pos_in_table].is_virtual_generated());

    let old_key = program.alloc_registers(idx_len);
    let idx_target_cols = index.columns.iter().map(|c| c.pos_in_table);
    let dml_ctx = some_idx_columns_are_virtual
        .then(|| {
            emit_columns_and_dependencies(
                program,
                table_btree,
                cursor_id,
                old_rowid_reg,
                idx_target_cols,
                resolver,
            )
        })
        .transpose()?;
    for (i, index_col) in index.columns.iter().enumerate() {
        if let Some(ref ctx) = dml_ctx {
            program.emit_insn(Insn::Copy {
                src_reg: ctx.to_column_reg(index_col.pos_in_table),
                dst_reg: old_key + i,
                extra_amount: 0,
            });
        } else {
            emit_stored_column(
                program,
                cursor_id,
                index_col.pos_in_table,
                old_key + i,
                resolver,
            )?;
        }
    }
    let new_key = program.alloc_registers(idx_len);
    for (i, index_col) in index.columns.iter().enumerate() {
        let pos_in_table = index_col.pos_in_table;
        let column = &table_btree.columns()[pos_in_table];
        program.emit_insn(Insn::Copy {
            src_reg: layout.column_register(new_values_start, new_rowid_reg, pos_in_table, column),
            dst_reg: new_key + i,
            extra_amount: 0,
        });
    }

    emit_parent_key_change_probes(
        program,
        &matching_fks,
        old_key,
        new_key,
        idx_len,
        old_rowid_reg,
        table_btree,
        database_id,
        resolver,
    )
}

/// Emits the OLD-key probe and the NEW-key probe of each foreign key.
#[expect(clippy::too_many_arguments)]
pub fn emit_fk_parent_pk_change_counters(
    program: &mut ProgramBuilder,
    incoming: &[&ResolvedFkRef],
    old_pk_start: usize,
    new_pk_start: usize,
    current_rowid_reg: usize,
    parent_table: &BTreeTable,
    database_id: usize,
    resolver: &Resolver,
) -> Result<()> {
    for &fk_ref in incoming {
        // A row of a self-referential table can be its own child. The scans
        // run before the row is rewritten, so they would find this row with
        // its OLD child key. They skip it: the child-side checks decide
        // whether the NEW child key of this row has a parent, also when it
        // references the OLD or the NEW parent key of the row itself.
        //
        //   UPDATE t SET id = 2, pid = 2 WHERE id = 1   -- (1,1) to (2,2): valid
        //   UPDATE t SET id = 2 WHERE id = 1            -- (1,1) to (2,1): violation
        let self_exclude_rowid = (fk_ref.child_namespace == fk_ref.fk.parent_namespace
            && fk_ref.child_table.name.is(parent_table.name.as_str()))
        .then_some(current_rowid_reg);
        emit_fk_parent_key_probe(
            program,
            fk_ref,
            parent_table,
            old_pk_start,
            ParentProbePass::Old,
            self_exclude_rowid,
            database_id,
            resolver,
        )?;

        emit_fk_parent_key_probe(
            program,
            fk_ref,
            parent_table,
            new_pk_start,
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
/// On OLD pass: increments the FK violation counter, or emits an immediate
/// HALT for a RESTRICT key that the dialect checks before the actions
/// On NEW pass: decrements the FK violation counter
#[expect(clippy::too_many_arguments)]
fn emit_fk_parent_key_probe(
    program: &mut ProgramBuilder,
    fk_ref: &ResolvedFkRef,
    parent_table: &BTreeTable,
    parent_key_start: usize,
    pass: ParentProbePass,
    self_exclude_rowid: Option<usize>,
    database_id: usize,
    resolver: &Resolver,
) -> Result<()> {
    let is_deferred = resolver.fk_is_deferred(&fk_ref.fk);
    let is_restrict = resolver.fk_action_is_restrict(fk_ref.fk.on_update);
    let fails_at_once = is_restrict && resolver.catalog.dialect.checks_restrict_before_actions();
    let skip_probe = matches!(pass, ParentProbePass::New).then(|| {
        // A NEW key can only repair a violation that is already counted, so
        // skip the scan of the child rows when there is none, like SQLite's
        // `fkScanChildren`.
        let label = program.allocate_label();
        program.emit_insn(Insn::FkIfZero {
            deferred: is_deferred,
            target_pc: label,
        });
        label
    });

    emit_scan_fk_children(
        program,
        fk_ref,
        parent_key_start,
        self_exclude_rowid,
        database_id,
        resolver,
        |p| match pass {
            // OLD key referenced by a child: removing/changing this parent key
            // creates a violation unless a later row or statement repairs it.
            ParentProbePass::Old => {
                if is_restrict && !fails_at_once {
                    // Checked at the end of the statement or transaction. The
                    // RESTRICT key is also checked at its turn, in
                    // `fire_fk_update_actions`.
                    emit_fk_violation(p, is_deferred, None)
                } else {
                    emit_fk_referenced_parent_violation(
                        p,
                        resolver,
                        fk_ref,
                        parent_table,
                        (parent_key_start..parent_key_start + fk_ref.parent_cols.len()).collect(),
                        fk_ref.fk.on_update,
                    )
                }
            }

            // NEW key referenced by a child: this parent key repairs a
            // violation that an earlier row or statement counted. The
            // decrement is guarded because the aggregate counter does not
            // know which key originally incremented it.
            ParentProbePass::New => {
                let skip = p.allocate_label();
                emit_guarded_fk_decrement(p, skip, is_deferred);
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

/// An index on exactly the child key columns that can find the child rows of
/// a parent key: its key columns must compare with the parent key's
/// collations, otherwise a seek would miss or wrongly find child rows. A
/// partial index cannot find them all, because it has no entries for the
/// child rows that fail its WHERE clause.
pub(super) fn child_index_for_fk(
    resolver: &Resolver,
    database_id: usize,
    fk_ref: &ResolvedFkRef,
) -> Option<Arc<Index>> {
    let child_cols = &fk_ref.fk.child_columns;
    resolver.with_schema(database_id, |s| {
        s.get_indices(fk_ref.child_namespace, fk_ref.child_table.name.as_str())
            .find(|ix| {
                ix.where_clause.is_none()
                    && ix.columns.len() == child_cols.len()
                    && ix
                        .columns
                        .iter()
                        .zip(child_cols.iter())
                        .zip(fk_ref.parent_collations.iter())
                        .all(|((ic, cc), collation)| {
                            crate::schema::ident::same(
                                resolver.schema().ident_rules(),
                                &ic.name,
                                cc,
                            ) && ic.collation == *collation
                        })
            })
            .cloned()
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
            emit_stored_column(program, parent_cursor_id, pos, dest_start + i, resolver)?;
        }
    }
    Ok(())
}

/// Child-side FK maintenance for UPDATE/UPSERT, for each FK whose child
/// columns change and each FK that references the table itself:
///  Pass 1 (OLD tuple): if OLD is non-NULL and parent is missing: decrement the counter (guarded).
///  Pass 2 (NEW tuple): if NEW is non-NULL and parent is missing: increment the counter.
///
/// Pass 1 runs for every FK before pass 2 runs for any FK, as SQLite's
/// `sqlite3FkCheck` runs for the OLD row before it runs for the NEW row. A
/// decrement in pass 1 can then never cancel a violation that pass 2 counts
/// for the same row.
#[expect(clippy::too_many_arguments)]
pub fn emit_fk_child_update_counters(
    program: &mut ProgramBuilder,
    child_tbl: &BTreeTable,
    child_table_name: &str,
    child_cursor_id: usize,
    new_start_reg: usize,
    new_rowid_reg: usize,
    updated_cols: &ColumnMask,
    parent_key_changed: bool,
    namespace: NamespaceRef,
    resolver: &Resolver,
    layout: &ColumnLayout,
) -> Result<()> {
    let database_id = namespace.database_id;

    let child_key_changed = child_tbl
        .foreign_keys
        .iter()
        .any(|fk| fk.child_key_assigned(child_tbl, updated_cols));
    if !child_key_changed && !parent_key_changed {
        return Ok(());
    }

    // Like SQLite, once an UPDATE changes a key of the table, it checks every
    // foreign key that references the table itself, also one whose columns it
    // does not change: `resolved_fks_for_child` returns them too. The row can
    // reference its own OLD parent key, or it was already missing its parent
    // before the statement.
    let fk_refs = resolver.with_schema(database_id, |s| {
        s.resolved_fks_for_child(namespace.id, child_table_name, Some(updated_cols))
    })?;
    if fk_refs.is_empty() {
        return Ok(());
    }

    // Pass 1: OLD tuple handling
    let old_rowid_reg = program.alloc_register();
    program.emit_insn(Insn::RowId {
        cursor_id: child_cursor_id,
        dest: old_rowid_reg,
    });
    for fk_ref in &fk_refs {
        emit_fk_child_decrement_for_key(
            program,
            child_tbl,
            child_cursor_id,
            old_rowid_reg,
            &fk_ref.fk,
            Some(fk_ref),
            database_id,
            resolver,
        )?;
    }

    for fk_ref in &fk_refs {
        let ncols = fk_ref.fk.child_columns.len();
        let is_deferred = resolver.fk_is_deferred(&fk_ref.fk);

        // Pass 2: NEW tuple handling
        let fk_ok = program.allocate_label();
        let is_self_ref = fk_ref.is_self_referencing();
        // The checks run before the row is rewritten, so the lookup of the
        // parent of a self-reference can still find the OLD parent key of
        // this row. SQLite deletes the OLD row before it checks the NEW row.
        // When the UPDATE assigns the parent key, the OLD key of this row is
        // therefore no parent: after the rewrite no row has it, unless a
        // later row of the statement takes it and lowers the count.
        //
        //   t(id INTEGER PRIMARY KEY, par REFERENCES t), row (4, 3):
        //   UPDATE t SET id = 3, par = 4
        let old_key_of_row_is_missing =
            is_self_ref && fk_ref.parent_key_may_change(updated_cols, child_tbl)?;
        for cname in &fk_ref.fk.child_columns {
            let (i, col) = child_tbl.get_column(cname).unwrap();
            program.emit_insn(Insn::IsNull {
                reg: layout.column_register(new_start_reg, new_rowid_reg, i, col),
                target_pc: fk_ok,
            });
        }

        // Counts the violation of a NEW child key that has no parent.
        let emit_missing_parent = |p: &mut ProgramBuilder| -> Result<()> {
            let constraint_info = if is_deferred {
                None
            } else {
                let regs = fk_ref
                    .fk
                    .child_columns
                    .iter()
                    .map(|name| {
                        let (pos, col) = child_tbl.get_column(name).unwrap();
                        layout.column_register(new_start_reg, new_rowid_reg, pos, col)
                    })
                    .collect();
                Some(Box::new(fk_constraint_info(
                    p, resolver, child_tbl, &fk_ref.fk, regs,
                )?))
            };
            emit_fk_violation(p, is_deferred, constraint_info)
        };
        // The violation of a NEW child key that references the OLD parent key
        // of its own row. When the dialect checks RESTRICT before all actions,
        // ON UPDATE RESTRICT fails at once, also for a deferred key; the NEW
        // child key holds the removed parent key. Otherwise the violation is
        // counted here and `fire_fk_update_actions` checks RESTRICT at its
        // turn, after any earlier action on the same row.
        let emit_references_own_old_key = |p: &mut ProgramBuilder| -> Result<()> {
            if resolver.fk_action_is_restrict(fk_ref.fk.on_update)
                && resolver.catalog.dialect.checks_restrict_before_actions()
            {
                let new_child_key_regs = fk_ref
                    .child_pos
                    .iter()
                    .map(|&pos| {
                        layout.column_register(
                            new_start_reg,
                            new_rowid_reg,
                            pos,
                            &child_tbl.columns()[pos],
                        )
                    })
                    .collect();
                emit_fk_referenced_parent_violation(
                    p,
                    resolver,
                    fk_ref,
                    child_tbl,
                    new_child_key_regs,
                    fk_ref.fk.on_update,
                )
            } else {
                emit_missing_parent(p)
            }
        };

        // A child NEW-key check normally probes the parent table before this
        // row has been written. For a self-reference, the parent it needs may
        // be this same row's NEW key, which is not in the table yet:
        //
        //   UPDATE t SET id = 2, pid = 2 WHERE id = 1
        //
        // If NEW child key == this row's NEW parent key, the row will satisfy
        // itself after the rewrite, so skip the external parent probe. If any
        // component differs, fall through to the normal parent lookup so
        // genuinely missing references still fail.
        //
        // Rowid parents are handled in the rowid branch below so the child
        // value can be coerced with MustBeInt before comparison, matching the
        // rowid lookup path.
        if is_self_ref && !fk_ref.parent_uses_rowid {
            let self_mismatch = program.allocate_label();
            for (idx, &child_pos) in fk_ref.child_pos.iter().enumerate() {
                let child_reg = layout.column_register(
                    new_start_reg,
                    new_rowid_reg,
                    child_pos,
                    &child_tbl.columns()[child_pos],
                );
                let parent_pos = fk_ref.parent_pos[idx];
                let parent_reg = layout.column_register(
                    new_start_reg,
                    new_rowid_reg,
                    parent_pos,
                    &child_tbl.columns()[parent_pos],
                );
                program.emit_insn(Insn::Ne {
                    lhs: child_reg,
                    rhs: parent_reg,
                    target_pc: self_mismatch,
                    flags: CmpInsFlags::default().jump_if_null(),
                    collation: fk_ref.parent_collations[idx].clone(),
                });
            }
            program.emit_insn(Insn::Goto { target_pc: fk_ok });
            program.preassign_label_to_next_insn(self_mismatch);
        }

        if fk_ref.parent_uses_rowid {
            let parent_tbl = resolver
                .with_schema(database_id, |s| {
                    s.get_btree_table(fk_ref.fk.parent_namespace, fk_ref.fk.parent_table.as_str())
                })
                .expect("parent btree");
            let pcur = open_read_table(program, &parent_tbl, database_id);

            // Take the first child column value from NEW image
            let (i_child, col_child) = child_tbl.get_column(&fk_ref.fk.child_columns[0]).unwrap();
            let val_reg = layout.column_register(new_start_reg, new_rowid_reg, i_child, col_child);

            let tmp = program.alloc_register();
            program.emit_insn(Insn::Copy {
                src_reg: val_reg,
                dst_reg: tmp,
                extra_amount: 0,
            });
            let violation = program.allocate_label();
            let references_own_old_key =
                old_key_of_row_is_missing.then(|| program.allocate_label());
            program.emit_insn(Insn::MustBeInt {
                reg: tmp,
                target_pc: Some(violation),
            });

            // Match the rowid lookup semantics before using the same-row fast
            // path. Without the MustBeInt-normalized value, TEXT '2' would not
            // match NEW rowid 2 and this valid self-reference would be counted
            // as a deferred violation.
            if is_self_ref {
                program.emit_insn(Insn::Eq {
                    lhs: tmp,
                    rhs: new_rowid_reg,
                    target_pc: fk_ok,
                    flags: CmpInsFlags::default(),
                    collation: CollationSeq::for_internal_values(),
                });
            }
            // The key is not the NEW rowid, so a match with the OLD rowid
            // means that the rowid changes.
            if let Some(references_own_old_key) = references_own_old_key {
                program.emit_insn(Insn::Eq {
                    lhs: tmp,
                    rhs: old_rowid_reg,
                    target_pc: references_own_old_key,
                    flags: CmpInsFlags::default(),
                    collation: CollationSeq::for_internal_values(),
                });
            }

            program.emit_insn(Insn::NotExists {
                cursor: pcur,
                rowid_reg: tmp,
                target_pc: violation,
            });
            // found: close and continue
            program.emit_insn(Insn::Close { cursor_id: pcur });
            program.emit_insn(Insn::Goto { target_pc: fk_ok });

            // missing: violation
            program.preassign_label_to_next_insn(violation);
            program.emit_insn(Insn::Close { cursor_id: pcur });
            emit_missing_parent(program)?;
            if let Some(references_own_old_key) = references_own_old_key {
                program.emit_insn(Insn::Goto { target_pc: fk_ok });
                program.preassign_label_to_next_insn(references_own_old_key);
                program.emit_insn(Insn::Close { cursor_id: pcur });
                emit_references_own_old_key(program)?;
            }
        } else {
            let parent_tbl = resolver
                .with_schema(database_id, |s| {
                    s.get_btree_table(fk_ref.fk.parent_namespace, fk_ref.fk.parent_table.as_str())
                })
                .expect("parent btree");
            let idx = fk_ref
                .parent_unique_index
                .as_ref()
                .expect("parent unique index required");
            let icur = open_read_index(program, idx, database_id);

            // Build NEW probe (in FK child column order, aligns with parent index columns)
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
                // Apply affinities of the parent index/table
                if let Some(cnt) = NonZeroUsize::new(ncols) {
                    program.emit_insn(Insn::Affinity {
                        start_reg: start,
                        count: cnt,
                        affinities: build_index_affinity_string(idx, &parent_tbl),
                    });
                }
                start
            };

            // FOUND: ok, unless it is the OLD key of this row; NOT FOUND: violation path
            index_probe(
                program,
                icur,
                probe,
                ncols,
                |p| {
                    if old_key_of_row_is_missing {
                        let found_rowid = p.alloc_register();
                        p.emit_insn(Insn::IdxRowId {
                            cursor_id: icur,
                            dest: found_rowid,
                        });
                        let other_row = p.allocate_label();
                        p.emit_insn(Insn::Ne {
                            lhs: found_rowid,
                            rhs: old_rowid_reg,
                            target_pc: other_row,
                            flags: CmpInsFlags::default(),
                            collation: CollationSeq::for_internal_values(),
                        });
                        emit_references_own_old_key(p)?;
                        p.preassign_label_to_next_insn(other_row);
                    }
                    Ok(())
                },
                &emit_missing_parent,
            )?;
            program.emit_insn(Insn::Goto { target_pc: fk_ok });
        }

        // Skip label for NEW tuple NULL short-circuit
        program.preassign_label_to_next_insn(fk_ok);
    }

    Ok(())
}

/// Builds the error info for a missing parent row, and emits the OUTPUT of the
/// child key values it reports. Emit it on the violation path only.
pub(crate) fn fk_constraint_info(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    child_table: &BTreeTable,
    fk: &ForeignKey,
    regs: Vec<usize>,
) -> Result<ConstraintInfo> {
    let columns = fk.child_columns.to_vec();
    let name = fk.constraint_name.clone();
    let mut info = ConstraintInfo::fk(
        &child_table.name.key(),
        name,
        columns,
        regs,
        fk.parent_table.as_str().to_string(),
    );
    emit_constraint_values_output(program, resolver, child_table, &mut info)?;
    Ok(info)
}

/// Parent-side FK counter checks for UPDATE.
///
/// Counts child rows referencing the OLD parent key for every affected foreign
/// key (like SQLite's `sqlite3FkCheck` / `fkScanChildren`), even when a
/// CASCADE, SET NULL, or SET DEFAULT action runs later in `fire_fk_update_actions`.
/// Each child row that the action updates subtracts one from the counter; any
/// child row that the action does not update (for example due to affinity
/// mismatch or a BEFORE trigger calling RAISE(IGNORE)) leaves a violation.
#[expect(clippy::too_many_arguments)]
pub fn emit_fk_update_parent_actions(
    program: &mut ProgramBuilder,
    table_btree: &BTreeTable,
    affected_parent_fks: &[ResolvedFkRef],
    indexes_to_update: impl Iterator<Item = impl AsRef<Index>>,
    cursor_id: usize,
    old_rowid_reg: usize,
    start: usize,
    rowid_new_reg: usize,
    rowid_set_clause_reg: Option<usize>,
    database_id: usize,
    resolver: &Resolver,
) -> Result<()> {
    let check_fks: Vec<_> = affected_parent_fks.iter().collect();
    if check_fks.is_empty() {
        return Ok(());
    }

    let primary_key_is_rowid_alias = table_btree.get_rowid_alias_column().is_some();
    if primary_key_is_rowid_alias || table_btree.primary_key_columns.is_empty() {
        let rowid_fks: Vec<_> = check_fks
            .iter()
            .copied()
            .filter(|fk| fk.parent_uses_rowid)
            .collect();
        if !rowid_fks.is_empty() {
            emit_rowid_pk_change_check(
                program,
                &rowid_fks,
                old_rowid_reg,
                rowid_set_clause_reg.unwrap_or(old_rowid_reg),
                table_btree,
                database_id,
                resolver,
            )?;
        }
    }

    for index in indexes_to_update {
        emit_parent_index_key_change_checks(
            program,
            cursor_id,
            start,
            old_rowid_reg,
            rowid_new_reg,
            &check_fks,
            table_btree,
            index.as_ref(),
            database_id,
            resolver,
        )?;
    }

    Ok(())
}

/// Context for FK action execution: holds register info for OLD/NEW parent key values
#[derive(Debug)]
pub struct FkActionContext {
    /// Registers containing OLD parent key values (for DELETE and UPDATE)
    pub old_key_registers: Vec<usize>,
    /// Registers containing NEW parent key values (for UPDATE only)
    pub new_key_registers: Option<Vec<usize>>,
    /// Whether the NEW key registers hold the parent's stored key, which the
    /// action writes into the child without ENCODE.
    pub new_key_is_stored: bool,
}

impl FkActionContext {
    pub fn new_for_delete(old_key_registers: Vec<usize>) -> Self {
        Self {
            old_key_registers,
            new_key_registers: None,
            new_key_is_stored: false,
        }
    }

    pub fn new_for_update(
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

/// Emit instructions to detect if key values have changed between old and new registers.
/// NULL values compare equal here, and each key column compares with its
/// collation, matching SQLite's FK action WHEN guard (`old.k IS new.k`, where
/// old.k has the parent column's collation).
/// Jumps to `skip_label` if all values are equal, falls through to `changed_label` if any differ.
fn emit_key_change_check(
    program: &mut ProgramBuilder,
    old_key_start: usize,
    new_key_start: usize,
    collations: &[CollationSeq],
    skip_label: BranchOffset,
    changed_label: BranchOffset,
) {
    let ncols = collations.len();
    for (i, collation) in collations.iter().enumerate() {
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
    let compile_stack = resolver.fk_action_compile_stack.clone();

    let subprogram = if let Some(slot) = compile_stack.find(&foreign_key, parent_change) {
        assert!(
            program.flags.is_subprogram(),
            "recursive foreign-key action calls must be emitted from a foreign-key action subprogram"
        );
        Subprogram::Pending(slot)
    } else {
        let Some(depth) = program.nested_subprogram_depth() else {
            return Ok(());
        };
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
        let entry = compile_stack.push(foreign_key, parent_change);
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
/// SET DEFAULT:        UPDATE child SET fk_col1 = default1, ... WHERE fk_col1 = ?1 AND ...
/// ```
///
/// Parameters `?1..?n` hold the old parent key, and `?n+1..?2n` the new
/// parent key. A column without a default gets NULL for SET DEFAULT. Also
/// returns the description of the action program.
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
) -> (Box<ast::Stmt>, &'static str) {
    let child_cols = &fk_ref.fk.child_columns;
    let tbl_name = qualified_table_name(&fk_ref.child_table.name.key(), db_name);
    let where_clause = Some(Box::new(build_fk_match_where_clause(
        child_cols,
        &fk_ref.parent_collations,
        &fk_ref.parent_is_rowid,
    )));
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
            return (Box::new(stmt), "fk cascade delete");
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
                RefAct::Cascade => Expr::Parameter(ast::Parameter::for_column(
                    fk_param(child_cols.len() + i + 1),
                    None,
                    None,
                    false,
                )),
                RefAct::SetDefault => fk_ref
                    .child_table
                    .get_column(col)
                    .and_then(|(_, c)| c.default.as_ref())
                    .map(|d| (**d).clone())
                    .unwrap_or(Expr::Literal(Literal::Null)),
                RefAct::SetNull => Expr::Literal(Literal::Null),
                RefAct::NoAction | RefAct::Restrict => unreachable!("rejected above"),
            };
            ast::Set {
                col_names: vec![Name::from_string(col)],
                expr: Box::new(value),
            }
        })
        .collect();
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
    (Box::new(stmt), description)
}

/// Build a WHERE clause that matches FK columns to parameter values:
/// fk_col1 = ?1 AND fk_col2 = ?2 ...
///
/// As in SQLite's `fkActionTrigger`, the parent key value is the left operand
/// and has the parent column's collation, so the comparison uses it. A rowid
/// parent key value also has INTEGER affinity.
fn build_fk_match_where_clause(
    child_cols: &[String],
    parent_collations: &[CollationSeq],
    parent_is_rowid: &[bool],
) -> Expr {
    turso_assert!(child_cols.len() == parent_collations.len());
    let mut conditions: Vec<Expr> = Vec::with_capacity(child_cols.len());

    for (i, (col, collation)) in child_cols.iter().zip(parent_collations).enumerate() {
        let parent_key = ast::Parameter::for_column(
            fk_param(i + 1),
            None,
            Some(&collation.name()),
            parent_is_rowid[i],
        );
        let cond = Expr::Binary(
            Box::new(Expr::Parameter(parent_key)),
            ast::Operator::Equals,
            Box::new(Expr::Id(Name::from_string(col))),
        );
        conditions.push(cond);
    }

    // Combine the clauses with AND
    if conditions.len() == 1 {
        conditions.remove(0)
    } else {
        conditions
            .into_iter()
            .reduce(|acc, cond| Expr::Binary(Box::new(acc), ast::Operator::And, Box::new(cond)))
            .expect("at least one condition")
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
        generate_fk_action_stmt(fk_ref, action, parent_change, db_name.as_deref());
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

/// A prepared foreign key step to run after a parent row is deleted: either
/// an `ON DELETE` action subprogram (`CASCADE`, `SET NULL`, `SET DEFAULT`), or
/// an `ON DELETE RESTRICT` check at its turn in key order.
pub enum PreparedFkDeleteStep {
    Action {
        fk_ref: ResolvedFkRef,
        ctx: FkActionContext,
    },
    Restrict {
        fk_ref: ResolvedFkRef,
        old_key_start: usize,
    },
}

pub struct ForeignKeyActions<T>(Vec<T>);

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
    pub fn prepare_fk_delete_actions(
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

        for fk_ref in resolver.with_schema(database_id, |s| {
            s.resolved_fks_referencing(namespace.id, parent_table_name)
        })? {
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
            // dialect checks before the actions fails at once. A CASCADE, SET
            // NULL or SET DEFAULT action subtracts one for each child row that
            // it deletes or updates. A child row that the action does not
            // change (for example due to an affinity mismatch or
            // RAISE(IGNORE)) leaves a count that fails the statement.
            emit_fk_delete_parent_existence_check_single(
                program,
                &fk_ref,
                &parent_bt,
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
    pub fn fire_prepared_fk_delete_actions(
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
/// the actions of the other keys, a child row fails the statement at once.
fn emit_fk_delete_parent_existence_check_single(
    program: &mut ProgramBuilder,
    fk_ref: &ResolvedFkRef,
    parent_table: &BTreeTable,
    parent_key_start: usize,
    parent_rowid_reg: usize,
    database_id: usize,
    resolver: &Resolver,
) -> Result<()> {
    let is_restrict = resolver.fk_action_is_restrict(fk_ref.fk.on_delete);
    let fails_at_once = is_restrict && resolver.catalog.dialect.checks_restrict_before_actions();

    emit_scan_fk_children(
        program,
        fk_ref,
        parent_key_start,
        // The row does not count as a child of itself, because it goes away.
        fk_ref.is_self_referencing().then_some(parent_rowid_reg),
        database_id,
        resolver,
        |p| {
            if is_restrict && !fails_at_once {
                // Counted like the other keys. The RESTRICT key is also
                // checked at its turn, in `fire_prepared_fk_delete_actions`.
                emit_fk_violation(p, resolver.fk_is_deferred(&fk_ref.fk), None)
            } else {
                emit_fk_referenced_parent_violation(
                    p,
                    resolver,
                    fk_ref,
                    parent_table,
                    (parent_key_start..parent_key_start + fk_ref.parent_cols.len()).collect(),
                    fk_ref.fk.on_delete,
                )
            }
        },
    )
}

/// Reports that a DELETE or UPDATE removes the parent key in
/// `parent_key_regs`, in the order of `fk_ref.parent_cols`, while a row of
/// `fk_ref`'s child table still references it. Under `action`, RESTRICT
/// fails at once; otherwise the violation is counted, and a later row of the
/// statement, or a later statement for a deferred key, can repair it.
fn emit_fk_referenced_parent_violation(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    fk_ref: &ResolvedFkRef,
    parent_table: &BTreeTable,
    parent_key_regs: Vec<usize>,
    action: RefAct,
) -> Result<()> {
    let restrict = resolver.fk_action_is_restrict(action);
    let deferred = resolver.fk_is_deferred(&fk_ref.fk);

    if deferred && !restrict {
        // COMMIT reports a deferred violation without the key.
        return emit_fk_violation(program, true, None);
    }

    let mut info = ConstraintInfo {
        kind: crate::ConstraintKind::ForeignKey,
        constraint_name: fk_ref.fk.constraint_name.clone(),
        index_name: None,
        table_name: parent_table.name.as_str().to_string(),
        column_names: fk_ref.parent_cols.to_vec(),
        violation_regs: parent_key_regs,
        row_col_names: vec![],
        foreign_key: Some(crate::ForeignKeyViolation::ReferencedParent {
            child_table: fk_ref.child_table.name.as_str().to_string(),
            child_columns: fk_ref.fk.child_columns.to_vec(),
            restrict,
        }),
    };
    emit_constraint_values_output(program, resolver, parent_table, &mut info)?;

    if restrict {
        emit_fk_restrict_halt(program, Some(Box::new(info)))
    } else {
        emit_fk_violation(program, false, Some(Box::new(info)))
    }
}

/// Whether any foreign key in `affected_parent_fks` needs
/// [fire_fk_update_actions] to run after a parent row is updated.
pub fn has_post_update_fk_steps(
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
pub fn fire_fk_update_actions(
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
            &fk_ref.parent_collations,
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
                old_key_start,
                None,
                database_id,
                resolver,
                |p| emit_fk_restrict_halt(p, None),
            )?;
        } else {
            // ON UPDATE CASCADE copies the parent's stored key into a child column
            // of the same type, as PostgreSQL copies a value assigned to a column
            // of its own type. A child column of another type gets the parent's
            // value and runs its own ENCODE.
            let new_key_is_stored = matches!(fk_ref.fk.on_update, RefAct::Cascade)
                && child_key_takes_parent_stored_key(resolver, &parent_bt, fk_ref)?;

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
/// all actions (see [crate::dialect::Dialect::checks_restrict_before_actions]).
fn restrict_is_checked_at_its_turn(resolver: &Resolver) -> bool {
    resolver.fk_action_is_restrict(RefAct::Restrict)
        && !resolver.catalog.dialect.checks_restrict_before_actions()
}

/// Scans child rows referencing, through `fk_ref`, the parent key in the
/// registers starting at `parent_key_start`, emitting `on_match` for each
/// match. A key that has a NULL matches no row. `skip_child_rowid` leaves out
/// the child row whose rowid is in that register.
pub(crate) fn emit_scan_fk_children<F>(
    program: &mut ProgramBuilder,
    fk_ref: &ResolvedFkRef,
    parent_key_start: usize,
    skip_child_rowid: Option<usize>,
    database_id: usize,
    resolver: &Resolver,
    on_match: F,
) -> Result<()>
where
    F: FnMut(&mut ProgramBuilder) -> Result<()>,
{
    let ncols = fk_ref.parent_cols.len();
    let skip_check = program.allocate_label();
    emit_skip_if_any_null(program, parent_key_start, ncols, skip_check);

    if let Some(idx) = child_index_for_fk(resolver, database_id, fk_ref) {
        let icur = open_read_index(program, &idx, database_id);
        let probe = copy_with_affinity(program, parent_key_start, ncols, &idx, &fk_ref.child_table);
        index_scan_match_any(program, icur, probe, ncols, skip_child_rowid, on_match)?;
    } else {
        table_scan_match_any(
            program,
            fk_ref,
            parent_key_start,
            skip_child_rowid.map(SkipChildRowid::Equal),
            database_id,
            resolver,
            on_match,
        )?;
    }

    program.preassign_label_to_next_insn(skip_check);
    Ok(())
}

/// Whether the parent's stored key is also the child's stored key, so ON UPDATE
/// CASCADE can copy it. Holds when every child key column has the type of its
/// parent key column. Columns without a custom type always qualify: their
/// stored form is their value.
fn child_key_takes_parent_stored_key(
    resolver: &Resolver,
    parent_bt: &BTreeTable,
    fk_ref: &ResolvedFkRef,
) -> Result<bool> {
    let schema = resolver.schema();
    let child_bt = &fk_ref.child_table;
    for (pcol, &cpos) in fk_ref.parent_cols.iter().zip(fk_ref.child_pos.iter()) {
        let child_col = &child_bt.columns()[cpos];
        let (_, parent_col) = parent_bt
            .get_column(pcol)
            .ok_or_else(|| LimboError::InternalError(format!("parent col {pcol} missing")))?;
        let child_has_custom_type = schema.column_has_custom_type(child_col, child_bt.is_strict);
        let parent_has_custom_type = schema.column_has_custom_type(parent_col, parent_bt.is_strict);
        if !child_has_custom_type && !parent_has_custom_type {
            continue;
        }
        if !(child_has_custom_type
            && parent_has_custom_type
            && parent_col.has_same_declared_type(child_col))
        {
            return Ok(false);
        }
        let stored_key_differs = schema
            .resolve_type(&parent_col.ty_str, parent_bt.is_strict)?
            .is_some_and(|resolved| !resolved.reads_stored_values_unchanged());
        if stored_key_differs {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Emit pre-DROP FK checks and actions for a table.
///
/// SQLite's algorithm:
/// 1. Collect all parent rowids into a RowSet for iteration
/// 2. For each parent rowid:
///    - Seek to parent row and extract parent key column values
///    - Based on the ON DELETE action:
///      - RESTRICT/NO ACTION: Scan child table for matching FK values and count violations
///      - CASCADE/SET NULL/SET DEFAULT: Take appropriate action for child rows that reference the parent
///
/// Only fails if a child row actually references an existing parent row being deleted
/// and the action is RESTRICT/NO ACTION. Correctly handles orphaned FK values.
pub fn emit_fk_drop_table_check(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    parent_table_name: &str,
    connection: &Arc<Connection>,
    namespace: NamespaceRef,
) -> Result<()> {
    let database_id = namespace.database_id;
    let parent_tbl = resolver
        .with_schema(database_id, |s| {
            s.get_btree_table(namespace.id, parent_table_name)
        })
        .ok_or_else(|| {
            LimboError::InternalError(format!("parent table {parent_table_name} not found"))
        })?;

    let is_self_ref = |fk_ref: &ResolvedFkRef| {
        fk_ref.child_namespace == namespace.id
            && fk_ref.child_table.name.is(parent_tbl.name.as_str())
    };
    // Get all FK references to this parent table. SQLite's
    // `sqlite3FkDropTable` deletes the rows in rowid order, so the child rows
    // of a key of the table on itself go away together with the parent rows,
    // and the counts cancel. Only RESTRICT fails at once, when a parent row
    // is deleted before a row that references it.
    let fk_refs: Vec<_> = resolver
        .with_schema(database_id, |s| {
            s.resolved_fks_referencing(namespace.id, parent_table_name)
        })?
        .into_iter()
        .filter(|fk_ref| {
            !is_self_ref(fk_ref) || resolver.fk_action_is_restrict(fk_ref.fk.on_delete)
        })
        .collect();

    if fk_refs.is_empty() {
        return Ok(());
    }

    // Separate FK refs by action type:
    // - action_fk_refs: CASCADE, SET NULL, SET DEFAULT - need to fire action subprograms
    // - check_fk_refs: RESTRICT, NO ACTION - need violation counting
    let action_fk_refs: Vec<_> = fk_refs
        .iter()
        .filter(|fk| {
            matches!(
                fk.fk.on_delete,
                RefAct::Cascade | RefAct::SetNull | RefAct::SetDefault
            )
        })
        .collect();
    let check_fk_refs: Vec<_> = fk_refs
        .iter()
        .filter(|fk| matches!(fk.fk.on_delete, RefAct::Restrict | RefAct::NoAction))
        .collect();

    // Collect all parent rowids into a RowSet
    // r[rowset_reg] = NULL (initializes RowSet)
    let rowset_reg = program.alloc_register();
    program.emit_null(rowset_reg, None);

    let parent_cur = open_read_table(program, &parent_tbl, database_id);
    let collect_done = program.allocate_label();

    program.emit_insn(Insn::Rewind {
        cursor_id: parent_cur,
        pc_if_empty: collect_done,
    });

    let collect_loop = program.allocate_label();
    program.preassign_label_to_next_insn(collect_loop);

    // Get parent rowid and add to RowSet
    let parent_rowid_reg = program.alloc_register();
    program.emit_insn(Insn::RowId {
        cursor_id: parent_cur,
        dest: parent_rowid_reg,
    });
    program.emit_insn(Insn::RowSetAdd {
        rowset_reg,
        value_reg: parent_rowid_reg,
    });

    program.emit_insn(Insn::Next {
        cursor_id: parent_cur,
        pc_if_next: collect_loop,
        fullscan: false,
        is_index: false,
    });

    program.preassign_label_to_next_insn(collect_done);
    program.emit_insn(Insn::Close {
        cursor_id: parent_cur,
    });

    // For each parent rowid, check/execute FK actions
    let parent_write_cur = program.alloc_cursor_id(CursorType::BTreeTable(parent_tbl.clone()));
    program.emit_insn(Insn::OpenWrite {
        cursor_id: parent_write_cur,
        root_page: parent_tbl.root_page.into(),
        db: database_id,
    });

    let rowset_done = program.allocate_label();
    let rowset_loop = program.allocate_label();
    program.preassign_label_to_next_insn(rowset_loop);
    // Read next rowid from RowSet
    let current_rowid_reg = program.alloc_register();
    program.emit_insn(Insn::RowSetRead {
        rowset_reg,
        pc_if_empty: rowset_done,
        dest_reg: current_rowid_reg,
    });

    // Verify row still exists, jumps if not found
    let skip_row = program.allocate_label();
    program.emit_insn(Insn::NotExists {
        cursor: parent_write_cur,
        rowid_reg: current_rowid_reg,
        target_pc: skip_row,
    });

    // Fire FK actions for CASCADE, SET NULL, SET DEFAULT
    for fk_ref in &action_fk_refs {
        let parent_cols: &[String] = &fk_ref.parent_cols;
        let ncols = parent_cols.len();
        let key_regs_start = program.alloc_registers(ncols);

        build_parent_key(
            program,
            &parent_tbl,
            parent_cols,
            parent_write_cur,
            current_rowid_reg,
            key_regs_start,
            resolver,
        )?;

        let old_key_registers: Vec<usize> = (key_regs_start..key_regs_start + ncols).collect();
        let ctx = FkActionContext::new_for_delete(old_key_registers);

        fire_fk_action(program, resolver, fk_ref, connection, &ctx, database_id)?;
    }

    // For RESTRICT/NO ACTION FKs, scan child table for matching rows and count violations
    for fk_ref in &check_fk_refs {
        // Determine which parent columns are referenced
        let parent_cols: &[String] = &fk_ref.parent_cols;
        let ncols = parent_cols.len();

        // Build the parent key vector from the current parent row
        let parent_key_start = program.alloc_registers(ncols);
        build_parent_key(
            program,
            &parent_tbl,
            parent_cols,
            parent_write_cur,
            current_rowid_reg,
            parent_key_start,
            resolver,
        )?;

        table_scan_match_any(
            program,
            fk_ref,
            parent_key_start,
            is_self_ref(fk_ref).then_some(SkipChildRowid::AtMost(current_rowid_reg)),
            database_id,
            resolver,
            |p| {
                // A RESTRICT key fails the DROP even when it is deferred,
                // as it does for DELETE.
                p.emit_insn(Insn::FkCounter {
                    constraint_info: None,
                    increment_value: 1,
                    deferred: resolver.fk_is_deferred(&fk_ref.fk)
                        && !resolver.fk_action_is_restrict(fk_ref.fk.on_delete),
                });
                Ok(())
            },
        )?;
    }

    // Note: SQLite deletes the parent row here, but we skip that since
    // the actual deletion happens later in the DROP TABLE logic
    program.preassign_label_to_next_insn(skip_row);
    program.emit_insn(Insn::Goto {
        target_pc: rowset_loop,
    });

    // After processing all rows, check if there were any violations
    program.preassign_label_to_next_insn(rowset_done);
    program.emit_insn(Insn::Close {
        cursor_id: parent_write_cur,
    });

    // Only check for violations if there are RESTRICT/NO ACTION FKs. With
    // PRAGMA defer_foreign_keys they were counted for COMMIT to check instead.
    if !check_fk_refs.is_empty() && !resolver.defer_foreign_keys {
        // FkIfZero: if counter == 0, skip the halt
        let no_violations = program.allocate_label();
        program.emit_insn(Insn::FkIfZero {
            deferred: false,
            target_pc: no_violations,
        });

        // There were violations, halt with FK error
        emit_fk_restrict_halt(program, None)?;
        program.preassign_label_to_next_insn(no_violations);
    }

    Ok(())
}

/// Before DROP TABLE removes a child table, subtracts from the deferred
/// counter one violation for each row whose parent key is missing, because
/// those violations go away with the row. SQLite's `sqlite3FkDropTable` gets
/// the same result when it deletes the rows of the table.
pub fn emit_fk_drop_child_table_check(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    child_table_name: &str,
    namespace: NamespaceRef,
) -> Result<()> {
    let database_id = namespace.database_id;
    let child_tbl = resolver
        .with_schema(database_id, |s| {
            s.get_btree_table(namespace.id, child_table_name)
        })
        .ok_or_else(|| {
            LimboError::InternalError(format!("child table {child_table_name} not found"))
        })?;
    // Only a deferred key can have violations that the statement does not
    // reject at once.
    let mut deferred_fks = Vec::new();
    for fk in child_tbl
        .foreign_keys
        .iter()
        .filter(|fk| resolver.fk_is_deferred(fk))
    {
        match resolver.with_schema(database_id, |s| {
            s.resolve_child_fk(namespace.id, fk, &child_tbl)
        }) {
            Ok(resolved) => deferred_fks.push((fk, resolved.map(|(fk_ref, _)| fk_ref))),
            // Like SQLite, DROP TABLE ignores a key whose parent has no
            // matching UNIQUE index. No statement counted violations for it,
            // because each one failed with the mismatch error.
            Err(LimboError::ForeignKeyConstraint(_)) => {}
            Err(err) => return Err(err),
        }
    }
    if deferred_fks.is_empty() {
        return Ok(());
    }

    let done = program.allocate_label();
    program.emit_insn(Insn::FkIfZero {
        deferred: true,
        target_pc: done,
    });
    let child_cur = open_read_table(program, &child_tbl, database_id);
    let scan_done = program.allocate_label();
    program.emit_insn(Insn::Rewind {
        cursor_id: child_cur,
        pc_if_empty: scan_done,
    });
    let scan_loop = program.allocate_label();
    program.preassign_label_to_next_insn(scan_loop);
    let rowid_reg = program.alloc_register();
    program.emit_insn(Insn::RowId {
        cursor_id: child_cur,
        dest: rowid_reg,
    });
    for (fk, fk_ref) in &deferred_fks {
        emit_fk_child_decrement_for_key(
            program,
            &child_tbl,
            child_cur,
            rowid_reg,
            fk,
            fk_ref.as_ref(),
            database_id,
            resolver,
        )?;
    }
    program.emit_insn(Insn::Next {
        cursor_id: child_cur,
        pc_if_next: scan_loop,
        fullscan: false,
        is_index: false,
    });
    program.preassign_label_to_next_insn(scan_done);
    program.emit_insn(Insn::Close {
        cursor_id: child_cur,
    });
    program.preassign_label_to_next_insn(done);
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

        emit_key_change_check(&mut program, 1, 2, &[CollationSeq::BINARY], skip, changed);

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
