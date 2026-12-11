use crate::ast::{self, Expr, Literal, Name, QualifiedName, RefAct};

use super::{
    build_program, new_program_builder, translate_inner, ProgramBuilder, ProgramBuilderOpts,
};
use crate::alloc::StatementAllocationSite;
use crate::dialect::ForeignKeyConversion;
use crate::namespace::NamespaceRef;
use crate::translate::emitter::{
    delete::{emit_fk_child_decrement_for_key, emit_fk_child_decrement_on_delete},
    emit_columns_and_dependencies,
};
use crate::translate::expr::expr_type::column_custom_type_of;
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
        insn::{CmpInsFlags, ConstraintInfo, FkCount, Insn, Subprogram},
        BranchOffset, PreparedProgram,
    },
    Connection, LimboError, Result,
};
use std::{borrow::Cow, cell::RefCell, num::NonZeroUsize, rc::Rc};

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
        count: FkCount::Repair,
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
/// `not_found` is placed at the start of the not-found path, so the code
/// before the probe can jump there.
pub fn index_probe<F, G>(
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

/// Iterate a table and call `on_match` when all child columns equal the
/// non-NULL key at `parent_key_start`, compared with `collations`.
///
/// Rows with any NULL FK column do not reference a parent and are ignored. For
/// self-referential keys, `self_exclude_rowid` skips the row whose rowid is in
/// this register: the row that the statement deletes or updates. A deleted row
/// needs no parent, and the child-side checks of an UPDATE decide about the
/// row's own references.
#[expect(clippy::too_many_arguments)]
pub fn table_scan_match_any<F>(
    program: &mut ProgramBuilder,
    fk_ref: &ResolvedFkRef,
    parent_key_start: usize,
    collations: &[CollationSeq],
    self_exclude_rowid: Option<usize>,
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
            collation: collations[i].clone(),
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

/// Counts a foreign key violation; for deferred FKs, this is a global counter
/// on the connection; for immediate FKs, this is a per-statement counter in the program state.
/// Used for NO ACTION behavior where violation is checked at statement/transaction end.
/// `constraint_info` names the key in the error, when the error can report it.
pub fn emit_fk_violation(
    program: &mut ProgramBuilder,
    deferred: bool,
    constraint_info: Option<Box<ConstraintInfo>>,
) -> Result<()> {
    program.emit_insn(Insn::FkCounter {
        count: FkCount::Violation {
            info: constraint_info,
        },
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

struct PreparedParentUpdateKey<'a> {
    parent_uses_rowid: bool,
    parent_pos: &'a [usize],
    old_key_start: usize,
    new_key_start: usize,
    collations: &'a [CollationSeq],
}

struct PreparedParentUpdateKeys<'a> {
    keys: Vec<PreparedParentUpdateKey<'a>>,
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
/// 2. Parent OLD checks (in `dialect.foreign_key_order()`): check other child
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
pub fn emit_fk_update_checks(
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

    // Phase 1: Child OLD decrements.
    for fk_ref in &child_fks {
        emit_fk_child_decrement_for_key(
            program,
            table_btree,
            cursor_id,
            old_rowid_reg,
            &fk_ref.fk,
            Some(fk_ref),
            database_id,
            resolver,
        )?;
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

    // Phase 2: Parent OLD checks, in dialect.foreign_key_order().
    for &ParentKeyRun { key_idx, fks } in &prepared.runs {
        let key = &prepared.keys[key_idx];
        let skip = program.allocate_label();
        let changed = program.allocate_label();
        emit_key_change_check(
            program,
            key.old_key_start,
            key.new_key_start,
            key.collations,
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
    if !child_fks.is_empty() {
        emit_fk_child_update_new_checks(
            program,
            table_btree,
            &child_fks,
            new_start_reg,
            new_rowid_reg,
            database_id,
            resolver,
            layout,
        )?;
    }

    // Phase 4: Parent NEW repair decrements.
    for &ParentKeyRun { key_idx, fks } in &prepared.runs {
        let key = &prepared.keys[key_idx];
        let skip = program.allocate_label();
        let all_immediate = fks.iter().all(|fk| !resolver.fk_is_deferred(&fk.fk));
        let all_deferred = fks.iter().all(|fk| resolver.fk_is_deferred(&fk.fk));
        if all_immediate || all_deferred {
            program.emit_insn(Insn::FkIfZero {
                deferred: all_deferred,
                target_pc: skip,
            });
        }

        let changed = program.allocate_label();
        emit_key_change_check(
            program,
            key.old_key_start,
            key.new_key_start,
            key.collations,
            skip,
            changed,
        );

        program.preassign_label_to_next_insn(changed);
        emit_fk_parent_new_probes(
            program,
            fks,
            table_btree,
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
    let mut keys: Vec<PreparedParentUpdateKey<'a>> = Vec::new();
    let mut key_indices: Vec<usize> = Vec::with_capacity(affected_parent_fks.len());

    for fk_ref in affected_parent_fks {
        let key_idx = if fk_ref.parent_uses_rowid {
            if let Some(pos) = keys.iter().position(|k| k.parent_uses_rowid) {
                pos
            } else {
                keys.push(PreparedParentUpdateKey {
                    parent_uses_rowid: true,
                    parent_pos: &fk_ref.parent_pos,
                    old_key_start: old_rowid_reg,
                    new_key_start: new_rowid_reg,
                    collations: &fk_ref.parent_collations,
                });
                keys.len() - 1
            }
        } else if let Some(pos) = keys.iter().position(|k| {
            !k.parent_uses_rowid
                && k.parent_pos == fk_ref.parent_pos.as_ref()
                && k.collations == fk_ref.parent_collations.as_ref()
        }) {
            pos
        } else {
            let key_len = fk_ref.parent_pos.len();
            let some_key_columns_are_virtual = fk_ref
                .parent_pos
                .iter()
                .any(|&pos| table_btree.columns()[pos].is_virtual_generated());

            let old_key = program.alloc_registers(key_len);
            let dml_ctx = some_key_columns_are_virtual
                .then(|| {
                    emit_columns_and_dependencies(
                        program,
                        table_btree,
                        cursor_id,
                        old_rowid_reg,
                        fk_ref.parent_pos.iter().copied(),
                        resolver,
                    )
                })
                .transpose()?;
            for (i, &pos_in_table) in fk_ref.parent_pos.iter().enumerate() {
                if let Some(ref ctx) = dml_ctx {
                    program.emit_insn(Insn::Copy {
                        src_reg: ctx.to_column_reg(pos_in_table),
                        dst_reg: old_key + i,
                        extra_amount: 0,
                    });
                } else {
                    emit_stored_column(program, cursor_id, pos_in_table, old_key + i, resolver)?;
                }
            }

            let new_key = program.alloc_registers(key_len);
            for (i, &pos_in_table) in fk_ref.parent_pos.iter().enumerate() {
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
                parent_pos: &fk_ref.parent_pos,
                old_key_start: old_key,
                new_key_start: new_key,
                collations: &fk_ref.parent_collations,
            });
            keys.len() - 1
        };

        turso_assert!(
            keys[key_idx].collations == fk_ref.parent_collations.as_ref(),
            "foreign keys probed with one parent key must have its collations"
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
            table_btree,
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
                database_id,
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
    database_id: usize,
    resolver: &Resolver,
) -> Result<()> {
    let skip = program.allocate_label();
    let ncols = fk_ref.parent_cols.len();
    emit_skip_if_any_null(program, old_key_start, ncols, skip);

    if fk_ref.parent_uses_rowid {
        let child_pos = fk_ref.child_pos[0];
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
        for (k, &child_pos) in fk_ref.child_pos.iter().enumerate() {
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
        if let Some(cnt) = NonZeroUsize::new(ncols) {
            let affinities: String = fk_ref
                .parent_pos
                .iter()
                .map(|&pos| table_btree.columns()[pos].affinity().aff_mask())
                .collect();
            program.emit_insn(Insn::Affinity {
                start_reg: probe,
                count: cnt,
                affinities,
            });
        }
        KeyConversions::new(
            resolver,
            database_id,
            table_btree,
            &fk_ref.child_pos,
            table_btree,
            &fk_ref.parent_pos,
        )?
        .emit_in_place(program, KeySide::Parent, probe, skip);
        for k in 0..ncols {
            let parent_affinity = table_btree.columns()[fk_ref.parent_pos[k]].affinity();
            program.emit_insn(Insn::Ne {
                lhs: probe + k,
                rhs: old_key_start + k,
                target_pc: skip,
                flags: CmpInsFlags::default()
                    .with_affinity(parent_affinity)
                    .jump_if_null(),
                collation: fk_ref.parent_collations[k].clone(),
            });
        }
    }

    emit_fk_referenced_parent_violation(
        program,
        resolver,
        fk_ref,
        table_btree,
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
    table_btree: &BTreeTable,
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
            table_btree,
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

    let conversions = KeyConversions::of(resolver, fk_ref, parent_table, database_id)?;
    emit_scan_fk_children(
        program,
        fk_ref,
        &conversions,
        parent_key_start,
        self_exclude_rowid,
        database_id,
        resolver,
        |p| match pass {
            // OLD key referenced by a child: removing/changing this parent key
            // creates a violation unless a later row or statement repairs it.
            // A RESTRICT key that does not fail at once is also checked at its
            // turn, in `fire_fk_update_actions`.
            ParentProbePass::Old => emit_fk_referenced_parent_violation(
                p,
                resolver,
                fk_ref,
                parent_table,
                (parent_key_start..parent_key_start + fk_ref.parent_cols.len()).collect(),
                fk_ref.fk.on_update,
            ),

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
/// a parent key: its key columns must compare with `collations`, otherwise a
/// seek would miss or wrongly find child rows. A partial index cannot find
/// them all, because it has no entries for the child rows that fail its WHERE
/// clause. An index method, such as an FTS index, has no B-tree to seek.
pub(super) fn child_index_for_fk(
    resolver: &Resolver,
    database_id: usize,
    fk_ref: &ResolvedFkRef,
    collations: &[CollationSeq],
) -> Option<Arc<Index>> {
    let child_cols = &fk_ref.fk.child_columns;
    resolver.with_schema(database_id, |s| {
        s.get_indices(fk_ref.child_namespace, fk_ref.child_table.name.as_str())
            .find(|ix| {
                ix.where_clause.is_none()
                    && ix.index_method.is_none()
                    && ix.columns.len() == child_cols.len()
                    && ix
                        .columns
                        .iter()
                        .zip(child_cols.iter())
                        .zip(collations)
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

/// Phase 3 of [emit_fk_update_checks]: for each child FK in `child_fks`, count
/// a missing-parent violation when the row's NEW child key is non-NULL and has
/// no matching parent row.
///
/// Self-referencing rows whose NEW child key matches their own OLD parent key
/// (when the parent key changed) were already reported/counted in Phase 2
/// ([emit_fk_self_ref_old_key_check]), so finding the pre-rewrite row here
/// simply succeeds without double-counting.
#[expect(clippy::too_many_arguments)]
fn emit_fk_child_update_new_checks(
    program: &mut ProgramBuilder,
    child_tbl: &BTreeTable,
    child_fks: &[ResolvedFkRef],
    new_start_reg: usize,
    new_rowid_reg: usize,
    database_id: usize,
    resolver: &Resolver,
    layout: &ColumnLayout,
) -> Result<()> {
    for fk_ref in child_fks {
        let ncols = fk_ref.fk.child_columns.len();
        let is_deferred = resolver.fk_is_deferred(&fk_ref.fk);
        let fk_ok = program.allocate_label();
        let is_self_ref = fk_ref.is_self_referencing();
        let parent_tbl = resolver
            .with_schema(database_id, |s| {
                s.get_btree_table(fk_ref.fk.parent_namespace, fk_ref.fk.parent_table.as_str())
            })
            .expect("parent btree");
        // A rowid parent key is an INTEGER key, which needs no conversion.
        let conversions = if fk_ref.parent_uses_rowid {
            KeyConversions::none()
        } else {
            KeyConversions::of(resolver, fk_ref, &parent_tbl, database_id)?
        };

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
                let child_reg = conversions.emit_column(
                    program,
                    KeySide::Parent,
                    idx,
                    child_reg,
                    self_mismatch,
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
            let pcur = open_read_table(program, &parent_tbl, database_id);

            // Take the first child column value from NEW image.
            let (i_child, col_child) = child_tbl.get_column(&fk_ref.fk.child_columns[0]).unwrap();
            let val_reg = layout.column_register(new_start_reg, new_rowid_reg, i_child, col_child);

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

            program.emit_insn(Insn::NotExists {
                cursor: pcur,
                rowid_reg: tmp,
                target_pc: violation,
            });
            // Found (another row, or this row's OLD rowid which Phase 2 already
            // checked if rowid changed): close and continue.
            program.emit_insn(Insn::Close { cursor_id: pcur });
            program.emit_insn(Insn::Goto { target_pc: fk_ok });

            // Missing: violation.
            program.preassign_label_to_next_insn(violation);
            program.emit_insn(Insn::Close { cursor_id: pcur });
            emit_missing_parent(program)?;
        } else {
            let idx = fk_ref
                .parent_unique_index
                .as_ref()
                .expect("parent unique index required");
            let icur = open_read_index(program, idx, database_id);

            // Build NEW probe (in FK child column order, aligns with parent index columns).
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
                // Apply affinities of the parent index/table.
                if let Some(cnt) = NonZeroUsize::new(ncols) {
                    program.emit_insn(Insn::Affinity {
                        start_reg: start,
                        count: cnt,
                        affinities: build_index_affinity_string(idx, &parent_tbl),
                    });
                }
                start
            };
            let missing = program.allocate_label();
            conversions.emit_in_place(program, KeySide::Parent, probe, missing);

            // FOUND (another row, or this row's OLD key which Phase 2 already
            // checked if the parent key changed): ok; NOT FOUND: violation.
            index_probe(
                program,
                icur,
                probe,
                ncols,
                missing,
                |_| Ok(()),
                &emit_missing_parent,
            )?;
            program.emit_insn(Insn::Goto { target_pc: fk_ok });
        }

        // Skip label for NEW tuple NULL short-circuit.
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
        child_table.name.as_str(),
        name,
        columns,
        regs,
        fk.parent_table.as_str().to_string(),
    );
    emit_constraint_values_output(program, resolver, child_table, &mut info)?;
    Ok(info)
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
    conversions: &KeyConversions,
) -> (Box<ast::Stmt>, &'static str) {
    let child_cols = &fk_ref.fk.child_columns;
    let tbl_name = qualified_table_name(&fk_ref.child_table.name.key(), db_name);
    let where_clause = Some(Box::new(build_fk_match_where_clause(
        child_cols,
        &fk_ref.parent_collations,
        &fk_ref.parent_is_rowid,
        conversions,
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
                    conversions.new_key_type(i),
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
/// parent key value also has INTEGER affinity. `conversions` give the type of
/// the parameter of each key column, if it has one, and the key columns that
/// compare as their parent type.
fn build_fk_match_where_clause(
    child_cols: &[String],
    parent_collations: &[CollationSeq],
    parent_is_rowid: &[bool],
    conversions: &KeyConversions,
) -> Expr {
    turso_assert!(child_cols.len() == parent_collations.len());
    let mut conditions: Vec<Expr> = Vec::with_capacity(child_cols.len());

    for (i, (col, collation)) in child_cols.iter().zip(parent_collations).enumerate() {
        // The order of a type is not a collation that SQL can name. The type
        // of the parameter, or of the child column, brings it.
        let collation = match collation {
            CollationSeq::Text(collation) => Some(collation.name()),
            CollationSeq::Type(_) => None,
        };
        let mut child_key = Expr::Id(Name::from_string(col));
        if let Some(parent_type) = conversions.parent_type(i) {
            // As in PostgreSQL's query of the action (`$1 = k::bpchar`), the
            // child key is cast to the parent type without its size, because
            // a cast to `char(n)` cuts a longer value.
            child_key = Expr::Cast {
                expr: Box::new(child_key),
                type_name: Some(ast::Type {
                    size: None,
                    ..parent_type.clone()
                }),
            };
        }
        let parent_key = ast::Parameter::for_column(
            fk_param(i + 1),
            conversions.old_key_type(i),
            collation.as_deref(),
            parent_is_rowid[i],
        );
        let cond = Expr::Binary(
            Box::new(Expr::Parameter(parent_key)),
            ast::Operator::Equals,
            Box::new(child_key),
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
/// `ctx` is for an updated parent key. `conversions` are the conversions of
/// the key of `fk_ref`.
fn fire_fk_action(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    fk_ref: &ResolvedFkRef,
    conversions: &KeyConversions,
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
    let (stmt, description) = generate_fk_action_stmt(
        fk_ref,
        action,
        parent_change,
        db_name.as_deref(),
        conversions,
    );
    if conversions.is_empty() {
        return emit_fk_action_subprogram(
            program,
            resolver,
            connection,
            stmt,
            ctx,
            fk_ref.fk.clone(),
            description,
        );
    }
    // The action compares the OLD key with the child key as a value of the
    // child type, as the child scans of the parent-side checks do, so that
    // it can seek an index of the child key and needs no cast that can fail.
    // When no child value is equal to the OLD key, no child row has it.
    let no_child = program.allocate_label();
    let old_key_registers = ctx
        .old_key_registers
        .iter()
        .enumerate()
        .map(|(column, &reg)| {
            conversions.emit_column(program, KeySide::Child, column, reg, no_child)
        })
        .collect();
    let converted_ctx = FkActionContext {
        old_key_registers,
        new_key_registers: ctx.new_key_registers.clone(),
        new_key_is_stored: ctx.new_key_is_stored,
    };
    emit_fk_action_subprogram(
        program,
        resolver,
        connection,
        stmt,
        &converted_ctx,
        fk_ref.fk.clone(),
        description,
    )?;
    program.preassign_label_to_next_insn(no_child);
    Ok(())
}

/// A prepared foreign key step to run after a parent row is deleted: either
/// an `ON DELETE` action subprogram (`CASCADE`, `SET NULL`, `SET DEFAULT`), or
/// an `ON DELETE RESTRICT` check at its turn in key order.
pub enum PreparedFkDeleteStep {
    Action {
        fk_ref: ResolvedFkRef,
        conversions: KeyConversions,
        ctx: FkActionContext,
    },
    Restrict {
        fk_ref: ResolvedFkRef,
        conversions: KeyConversions,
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
            let conversions = KeyConversions::of(resolver, &fk_ref, &parent_bt, database_id)?;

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
                &conversions,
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
                            conversions,
                            old_key_start: key_regs_start,
                        });
                    }
                }
                RefAct::Cascade | RefAct::SetNull | RefAct::SetDefault => {
                    let old_key_registers: Vec<usize> =
                        (key_regs_start..key_regs_start + ncols).collect();
                    let ctx = FkActionContext::new_for_delete(old_key_registers);
                    prepared.push(PreparedFkDeleteStep::Action {
                        fk_ref,
                        conversions,
                        ctx,
                    });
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
                PreparedFkDeleteStep::Action {
                    fk_ref,
                    conversions,
                    ctx,
                } => {
                    fire_fk_action(
                        program,
                        resolver,
                        fk_ref,
                        conversions,
                        connection,
                        ctx,
                        database_id,
                    )?;
                }
                // Like the RAISE(ABORT) of SQLite's RESTRICT trigger, fail at
                // once if a child row still references the deleted key, also
                // when the key is deferred.
                PreparedFkDeleteStep::Restrict {
                    fk_ref,
                    conversions,
                    old_key_start,
                } => {
                    emit_scan_fk_children(
                        program,
                        fk_ref,
                        conversions,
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
#[expect(clippy::too_many_arguments)]
fn emit_fk_delete_parent_existence_check_single(
    program: &mut ProgramBuilder,
    fk_ref: &ResolvedFkRef,
    conversions: &KeyConversions,
    parent_table: &BTreeTable,
    parent_key_start: usize,
    parent_rowid_reg: usize,
    database_id: usize,
    resolver: &Resolver,
) -> Result<()> {
    emit_scan_fk_children(
        program,
        fk_ref,
        conversions,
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
                parent_table,
                (parent_key_start..parent_key_start + fk_ref.parent_cols.len()).collect(),
                fk_ref.fk.on_delete,
            )
        },
    )
}

/// Reports that a DELETE or UPDATE removes the parent key in
/// `parent_key_regs`, in the order of `fk_ref.parent_cols`, while a row of
/// `fk_ref`'s child table still references it. `action` is the action of the
/// key for that statement. A key that [restrict_fails_at_once] emits
/// `Insn::FkRestrict`. Otherwise the child row is counted, and a later step of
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
    parent_table: &BTreeTable,
    parent_key_regs: Vec<usize>,
    action: RefAct,
) -> Result<()> {
    let fails_at_once = restrict_fails_at_once(resolver, action);

    if !fails_at_once {
        let deferred = resolver.fk_is_deferred(&fk_ref.fk);
        let action_removes_reference = match action {
            RefAct::Cascade | RefAct::SetNull | RefAct::SetDefault => true,
            RefAct::NoAction | RefAct::Restrict => false,
        };

        if action_removes_reference {
            // The action of the key runs after this count and takes the count
            // back for each child row that it deletes or changes.
            program.emit_insn(Insn::FkCounter {
                count: FkCount::PendingAction,
                deferred,
            });
            return Ok(());
        }
        if deferred {
            // COMMIT reports a deferred violation without the key.
            return emit_fk_violation(program, true, None);
        }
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
            restrict: fails_at_once,
        }),
    };
    emit_constraint_values_output(program, resolver, parent_table, &mut info)?;

    if fails_at_once {
        program.emit_insn(Insn::FkRestrict {
            constraint_info: Some(Box::new(info)),
        });
        Ok(())
    } else {
        emit_fk_violation(program, false, Some(Box::new(info)))
    }
}

/// Whether a foreign key with `action` fails a statement at once when the
/// statement removes a parent key that a child row references. This holds for
/// a RESTRICT key of a dialect that checks RESTRICT before the actions of the
/// other keys. For another dialect the child row is counted, and the RESTRICT
/// key is checked at its turn (see [restrict_is_checked_at_its_turn]).
fn restrict_fails_at_once(resolver: &Resolver, action: RefAct) -> bool {
    resolver.fk_action_is_restrict(action)
        && resolver.catalog.dialect.checks_restrict_before_actions()
}

/// The foreign keys that reference `table_name`, for a DELETE of its rows.
/// When DROP TABLE runs the DELETE, the keys that have a mismatch are left
/// out (see [crate::schema::Schema::resolved_fks_referencing_dropped_table]).
pub fn fks_referencing_deleted_table(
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

        let conversions = KeyConversions::of(resolver, fk_ref, &parent_bt, database_id)?;
        if fk_ref.fk.on_update == RefAct::Restrict {
            // Like the RAISE(ABORT) of SQLite's RESTRICT trigger, fail at once
            // if a child row still references the old key at the turn of this
            // key, also when the key is deferred.
            emit_scan_fk_children(
                program,
                fk_ref,
                &conversions,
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

            fire_fk_action(
                program,
                resolver,
                fk_ref,
                &conversions,
                connection,
                &ctx,
                database_id,
            )?;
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
/// match. `conversions` are the conversions of the key of `fk_ref`. A key that
/// has a NULL matches no row. `skip_child_rowid` leaves out the child row
/// whose rowid is in that register.
#[expect(clippy::too_many_arguments)]
pub(crate) fn emit_scan_fk_children<F>(
    program: &mut ProgramBuilder,
    fk_ref: &ResolvedFkRef,
    conversions: &KeyConversions,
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
    let parent_key_start =
        parent_key_in_child_form(program, conversions, ncols, parent_key_start, skip_check);
    let collations = conversions.child_form_collations(fk_ref);

    if let Some(idx) = child_index_for_fk(resolver, database_id, fk_ref, &collations) {
        let icur = open_read_index(program, &idx, database_id);
        let probe = copy_with_affinity(program, parent_key_start, ncols, &idx, &fk_ref.child_table);
        index_scan_match_any(program, icur, probe, ncols, skip_child_rowid, on_match)?;
    } else {
        table_scan_match_any(
            program,
            fk_ref,
            parent_key_start,
            &collations,
            skip_child_rowid,
            database_id,
            resolver,
            on_match,
        )?;
    }

    program.preassign_label_to_next_insn(skip_check);
    Ok(())
}

/// The parent key of `fk_ref` in the registers from `parent_key_start`, as
/// values of the types of the child key columns: those registers when no key
/// column needs a conversion, or a converted copy. Jumps to `no_match` when no
/// child key is equal to the parent key.
fn parent_key_in_child_form(
    program: &mut ProgramBuilder,
    conversions: &KeyConversions,
    ncols: usize,
    parent_key_start: usize,
    no_match: BranchOffset,
) -> usize {
    if conversions.is_empty() {
        return parent_key_start;
    }
    let key = program.alloc_registers(ncols);
    program.emit_insn(Insn::Copy {
        src_reg: parent_key_start,
        dst_reg: key,
        extra_amount: ncols - 1,
    });
    conversions.emit_in_place(program, KeySide::Child, key, no_match);
    key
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

/// The side of a foreign key whose key columns a key value is converted to.
#[derive(Debug, Clone, Copy)]
pub(crate) enum KeySide {
    Child,
    Parent,
}

/// The conversions of the key values of a foreign key whose child and parent
/// key columns have types that store equal values differently, such as a
/// PostgreSQL date that references a timestamp (see
/// [crate::dialect::Dialect::foreign_key_conversion]). A key value that looks
/// for the rows of one side must be a value of the type of that side.
pub(crate) struct KeyConversions {
    /// For each key column up to the last one that needs a conversion, its
    /// conversion, or None. Empty when no key column needs one.
    columns: Vec<Option<KeyColumnConversion>>,
    /// For each key column up to the last one that compares as the type of
    /// its parent column, that type, or None. A key column without a
    /// conversion compares so when its parent column compares in the order of
    /// its type and its child column does not, such as a PostgreSQL text that
    /// references a bpchar. Only the type of an operand brings such an order
    /// to the comparison of an action program.
    parent_types: Vec<Option<ast::Type>>,
}

/// The conversion of one key column, and the types of the parameters of an
/// action program for that column.
///
/// The OLD key is converted to a value of the child type before the call,
/// so its parameter has the type of the child column, and the action compares
/// two values of one type. The NEW key of ON UPDATE CASCADE has the type of
/// the parent column, so the action assigns it to the child column with the
/// dialect's cast, as PostgreSQL does.
struct KeyColumnConversion {
    conversion: ForeignKeyConversion,
    /// The type of the child key column, as a CAST names it.
    child_type: ast::Type,
    /// The type of the parent key column, as a CAST names it.
    parent_type: ast::Type,
}

impl KeyConversions {
    /// The conversions of the key of `fk_ref`, whose parent table is `parent`.
    pub(crate) fn of(
        resolver: &Resolver,
        fk_ref: &ResolvedFkRef,
        parent: &BTreeTable,
        database_id: usize,
    ) -> Result<Self> {
        Self::new(
            resolver,
            database_id,
            &fk_ref.child_table,
            &fk_ref.child_pos,
            parent,
            &fk_ref.parent_pos,
        )
    }

    /// The conversions of a key whose child columns are at the positions
    /// `child_pos` of `child_table`, and whose parent columns are at the
    /// positions `parent_pos` of `parent_table`.
    pub(crate) fn new(
        resolver: &Resolver,
        database_id: usize,
        child_table: &BTreeTable,
        child_pos: &[usize],
        parent_table: &BTreeTable,
        parent_pos: &[usize],
    ) -> Result<Self> {
        let pairs = || child_pos.iter().zip(parent_pos).enumerate();
        // A type stores equal values alike, so a key whose child and parent
        // columns have the same declared types needs no conversion. Only a
        // column of a STRICT table has a custom type.
        if !child_table.is_strict
            || !parent_table.is_strict
            || pairs().all(|(_, (&c, &p))| {
                child_table.columns()[c].has_same_declared_type(&parent_table.columns()[p])
            })
        {
            return Ok(Self::none());
        }
        resolver.with_schema(database_id, |schema| {
            if schema.type_registry().is_empty() {
                return Ok(Self::none());
            }
            // A parameter with a custom type holds a value as the type reads
            // it. An action gets stored keys, so the type of a key parameter
            // must read its stored values unchanged.
            let parameter_type = |table: &BTreeTable, pos: usize| -> Result<ast::Type> {
                let column = &table.columns()[pos];
                let resolved = schema
                    .resolve_type(&column.ty_str, table.is_strict)?
                    .expect("a key column with a parameter type has a custom type");
                turso_assert!(
                    resolved.reads_stored_values_unchanged(),
                    "the type of a key parameter must read its stored values unchanged"
                );
                Ok(column_custom_type_of(column, table.is_strict, schema)
                    .expect("a key column with a parameter type has a custom type")
                    .type_name())
            };
            let mut columns = Vec::new();
            let mut parent_types = Vec::new();
            for (column, (&child, &parent)) in pairs() {
                let (Some(child_type), Some(parent_type)) = (
                    key_column_type(schema, child_table, child)?,
                    key_column_type(schema, parent_table, parent)?,
                ) else {
                    continue;
                };
                let Some(conversion) = resolver
                    .catalog
                    .dialect
                    .foreign_key_conversion(child_type.stored_name(), parent_type.stored_name())
                else {
                    // FIXME(pg-catalog): This hand-codes the equality that
                    // PostgreSQL chooses for a foreign key when the btree
                    // operator family of the parent key has no operator for
                    // the child type: the equality of the parent type
                    // (pg_constraint.conpfeqop, `=(character,character)` for
                    // a text key that references a bpchar key), with the
                    // child key cast to that type. The SQL of an action cannot
                    // name that operator, and the dialect compares `bpchar =
                    // text` as text, so the action compares as the parent
                    // type. A comparison with the conpfeqop of the foreign key
                    // replaces this.
                    let parent_collation = parent_table.columns()[parent].collation();
                    if matches!(parent_collation, CollationSeq::Type(_))
                        && child_table.columns()[child].collation() != parent_collation
                    {
                        parent_types.resize_with(column, || None);
                        parent_types.push(Some(parameter_type(parent_table, parent)?));
                    }
                    continue;
                };
                columns.resize_with(column, || None);
                columns.push(Some(KeyColumnConversion {
                    conversion,
                    child_type: parameter_type(child_table, child)?,
                    parent_type: parameter_type(parent_table, parent)?,
                }));
            }
            Ok(Self {
                columns,
                parent_types,
            })
        })
    }

    /// No conversion, for a key whose columns need none.
    pub(crate) fn none() -> Self {
        Self {
            columns: Vec::new(),
            parent_types: Vec::new(),
        }
    }

    /// Whether no key column needs a conversion.
    pub(crate) fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    fn column(&self, column: usize) -> Option<&KeyColumnConversion> {
        self.columns.get(column)?.as_ref()
    }

    /// The type of the OLD key parameter of key column `column` of an action
    /// program: the child type for a column with a conversion, the parent
    /// type for a column that compares as its parent type, or None.
    fn old_key_type(&self, column: usize) -> Option<ast::Type> {
        match self.column(column) {
            Some(converted) => Some(converted.child_type.clone()),
            None => self.parent_type(column).cloned(),
        }
    }

    /// The type of the NEW key parameter of key column `column` of an action
    /// program: the parent type for a column with a conversion or one that
    /// compares as its parent type, or None. ON UPDATE CASCADE assigns the
    /// NEW key to the child column with the dialect's cast, as PostgreSQL
    /// does.
    fn new_key_type(&self, column: usize) -> Option<ast::Type> {
        match self.column(column) {
            Some(converted) => Some(converted.parent_type.clone()),
            None => self.parent_type(column).cloned(),
        }
    }

    /// The type of the parent column of key column `column` when the column
    /// compares as that type (see [KeyConversions::parent_types]).
    fn parent_type(&self, column: usize) -> Option<&ast::Type> {
        self.parent_types.get(column)?.as_ref()
    }

    /// The collations that compare the child key of `fk_ref` with a parent key
    /// converted to the child type. A converted key column holds a value of
    /// the child type, so it compares as the child column does: a PostgreSQL
    /// bpchar ignores spaces at the end, which the text that it references
    /// does not. Any other key column compares with the collation of its
    /// parent column, as in SQLite.
    fn child_form_collations<'a>(&self, fk_ref: &'a ResolvedFkRef) -> Cow<'a, [CollationSeq]> {
        if self.is_empty() {
            return Cow::Borrowed(&fk_ref.parent_collations);
        }
        let columns = fk_ref.child_table.columns();
        fk_ref
            .parent_collations
            .iter()
            .zip(&fk_ref.child_pos)
            .enumerate()
            .map(|(column, (parent_collation, &child_pos))| {
                if self.column(column).is_some() {
                    columns[child_pos].collation()
                } else {
                    parent_collation.clone()
                }
            })
            .collect()
    }

    /// The register that holds the value of key column `column` in `src` in
    /// the stored form of the key columns of `to`: `src` itself when the
    /// column needs no conversion, or a new register. Jumps to `no_match`
    /// when no value of the type of `to` is equal to the value, so no row of
    /// `to` has it. `src` must not be NULL.
    pub(crate) fn emit_column(
        &self,
        program: &mut ProgramBuilder,
        to: KeySide,
        column: usize,
        src: usize,
        no_match: BranchOffset,
    ) -> usize {
        if self.column(column).is_none() {
            return src;
        }
        let dest = program.alloc_register();
        self.emit_conversion(program, to, column, src, dest, no_match);
        dest
    }

    /// Converts the key in the registers from `start` in place, as
    /// [KeyConversions::emit_column] converts each column.
    pub(crate) fn emit_in_place(
        &self,
        program: &mut ProgramBuilder,
        to: KeySide,
        start: usize,
        no_match: BranchOffset,
    ) {
        for column in 0..self.columns.len() {
            self.emit_conversion(
                program,
                to,
                column,
                start + column,
                start + column,
                no_match,
            );
        }
    }

    fn emit_conversion(
        &self,
        program: &mut ProgramBuilder,
        to: KeySide,
        column: usize,
        src: usize,
        dest: usize,
        no_match: BranchOffset,
    ) {
        let Some(converted) = self.column(column) else {
            return;
        };
        let func = match to {
            KeySide::Child => &converted.conversion.to_child,
            KeySide::Parent => &converted.conversion.to_parent,
        };
        program.emit_insn(Insn::Function {
            constant_mask: 0,
            start_reg: crate::vdbe::insn::to_u32(src),
            dest: crate::vdbe::insn::to_u32(dest),
            func: crate::function::FuncCtx::new(func.clone(), 1),
        });
        program.emit_insn(Insn::IsNull {
            reg: dest,
            target_pc: no_match,
        });
    }
}

/// The type of key column `pos` of `table` without its domains, or None for
/// a column without a custom type or with an array type.
fn key_column_type(
    schema: &crate::schema::Schema,
    table: &BTreeTable,
    pos: usize,
) -> Result<Option<Arc<crate::schema::TypeDef>>> {
    let column = &table.columns()[pos];
    if column.is_array() {
        return Ok(None);
    }
    Ok(schema
        .resolve_type(&column.ty_str, table.is_strict)?
        .and_then(|resolved| resolved.base_type().cloned()))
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
