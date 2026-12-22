use super::*;
use crate::translate::plan::{MultiIndexBranch, MultiIndexBranchAccess};

#[expect(clippy::too_many_arguments)]
fn emit_multi_index_or_residual_filters(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    table_references: &TableReferences,
    residual_exprs: &[Expr],
    jump_target: BranchOffset,
    index_cursor_id: Option<CursorID>,
    table_cursor_id: CursorID,
    requires_table_cursor: bool,
) -> Result<()> {
    if residual_exprs.is_empty() {
        return Ok(());
    }

    if requires_table_cursor {
        if let Some(index_cursor_id) = index_cursor_id {
            program.emit_deferred_seek(index_cursor_id, table_cursor_id);
        }
    }

    for residual_expr in residual_exprs {
        let jump_target_when_true = program.allocate_label();
        let condition_metadata = ConditionMetadata {
            jump_if_condition_is_true: false,
            jump_target_when_true,
            jump_target_when_false: jump_target,
            jump_target_when_null: jump_target,
        };
        translate_condition_expr(
            program,
            table_references,
            residual_expr,
            condition_metadata,
            &t_ctx.resolver,
        )?;
        program.preassign_label_to_next_insn(jump_target_when_true);
    }

    Ok(())
}

fn emit_seek_multi_index_branch(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    table: &JoinedTable,
    table_references: &TableReferences,
    branch: &MultiIndexBranch,
    table_cursor_id: CursorID,
    rowsets: &MultiIndexRowSets,
) -> Result<()> {
    let MultiIndexBranchAccess::Seek { seek_def } = &branch.access else {
        unreachable!("seek branch helper called for non-seek branch");
    };
    let branch_loop_start = program.allocate_label();
    let branch_loop_end = program.allocate_label();
    let branch_next = program.allocate_label();
    let is_index = branch.index.is_some();
    let branch_cursor_id = if let Some(index) = &branch.index {
        program.resolve_cursor_id(&CursorKey::index(table.internal_id, index.clone()))
    } else {
        table_cursor_id
    };

    if let Some(r) = &branch.union_residuals {
        emit_multi_index_or_residual_filters(
            program,
            t_ctx,
            table_references,
            &r.pre_filter_exprs,
            branch_loop_end,
            None,
            table_cursor_id,
            false,
        )?;
    }

    let max_key_regs = seek_def
        .size(&seek_def.start)
        .max(seek_def.size(&seek_def.end))
        .max(1);
    let key_start_reg = program.alloc_registers(max_key_regs);
    SeekEmitter::new(
        program,
        table_references,
        seek_def,
        t_ctx,
        branch_cursor_id,
        key_start_reg,
        branch_loop_end,
        branch.index.as_ref(),
    )
    .emit(branch_loop_start, false)?;

    if is_index {
        program.emit_insn(Insn::IdxRowId {
            cursor_id: branch_cursor_id,
            dest: rowsets.rowid_reg,
        });
    } else {
        program.emit_insn(Insn::RowId {
            cursor_id: branch_cursor_id,
            dest: rowsets.rowid_reg,
        });
    }

    if let Some(r) = &branch.union_residuals {
        emit_multi_index_or_residual_filters(
            program,
            t_ctx,
            table_references,
            &r.post_filter_exprs,
            branch_next,
            is_index.then_some(branch_cursor_id),
            table_cursor_id,
            r.requires_table_cursor,
        )?;
    }

    rowsets.emit_add(program, branch_next);

    program.preassign_label_to_next_insn(branch_next);
    match seek_def.iter_dir {
        IterationDirection::Forwards => program.emit_insn(Insn::Next {
            cursor_id: branch_cursor_id,
            pc_if_next: branch_loop_start,
            fullscan: false,
            is_index: false,
        }),
        IterationDirection::Backwards => program.emit_insn(Insn::Prev {
            cursor_id: branch_cursor_id,
            pc_if_prev: branch_loop_start,
            fullscan: false,
            is_index: false,
        }),
    }
    program.preassign_label_to_next_insn(branch_loop_end);

    Ok(())
}

fn emit_in_seek_multi_index_branch(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    table: &JoinedTable,
    table_references: &TableReferences,
    branch: &MultiIndexBranch,
    table_cursor_id: CursorID,
    rowsets: &MultiIndexRowSets,
) -> Result<()> {
    let MultiIndexBranchAccess::InSeek { source } = &branch.access else {
        unreachable!("IN-seek branch helper called for non-IN branch");
    };
    let branch_cursor_id = branch.index.as_ref().map(|index| {
        program.resolve_cursor_id(&CursorKey::index(table.internal_id, index.clone()))
    });
    let ephemeral_cursor_id = open_in_seek_source_cursor(
        program,
        table_references,
        &t_ctx.resolver,
        branch.index.as_ref(),
        source,
        0,
    )?;

    let branch_loop_end = program.allocate_label();

    if let Some(r) = &branch.union_residuals {
        emit_multi_index_or_residual_filters(
            program,
            t_ctx,
            table_references,
            &r.pre_filter_exprs,
            branch_loop_end,
            None,
            table_cursor_id,
            false,
        )?;
    }

    program.emit_insn(Insn::NullRow {
        cursor_id: ephemeral_cursor_id,
    });
    program.emit_insn(Insn::Rewind {
        cursor_id: ephemeral_cursor_id,
        pc_if_empty: branch_loop_end,
    });

    let outer_loop_start = program.allocate_label();
    program.preassign_label_to_next_insn(outer_loop_start);
    let next_value_label = program.allocate_label();
    let seek_reg = program.alloc_register();
    emit_in_seek_key(program, ephemeral_cursor_id, next_value_label, seek_reg);

    if let Some(branch_cursor_id) = branch_cursor_id {
        let branch_loop_start = program.allocate_label();
        let branch_next = program.allocate_label();
        let index = branch
            .index
            .as_ref()
            .expect("a branch with an index cursor has an index");
        let search_order = search_order(index, [source.cross_type()], &t_ctx.resolver)?;
        program.emit_insn(Insn::SeekGE {
            cursor_id: branch_cursor_id,
            start_reg: seek_reg,
            num_regs: 1,
            target_pc: next_value_label,
            is_index: true,
            eq_only: false,
            null_matching_mask: Default::default(),
            search_order: search_order.clone(),
        });
        program.preassign_label_to_next_insn(branch_loop_start);
        program.emit_insn(Insn::IdxGT {
            cursor_id: branch_cursor_id,
            start_reg: seek_reg,
            num_regs: 1,
            target_pc: next_value_label,
            search_order,
        });
        program.emit_insn(Insn::IdxRowId {
            cursor_id: branch_cursor_id,
            dest: rowsets.rowid_reg,
        });
        if let Some(r) = &branch.union_residuals {
            emit_multi_index_or_residual_filters(
                program,
                t_ctx,
                table_references,
                &r.post_filter_exprs,
                branch_next,
                Some(branch_cursor_id),
                table_cursor_id,
                r.requires_table_cursor,
            )?;
        }
        rowsets.emit_add(program, branch_next);
        program.preassign_label_to_next_insn(branch_next);
        program.emit_insn(Insn::Next {
            cursor_id: branch_cursor_id,
            pc_if_next: branch_loop_start,
            fullscan: false,
            is_index: false,
        });
    } else {
        program.emit_insn(Insn::SeekRowid {
            cursor_id: table_cursor_id,
            src_reg: seek_reg,
            target_pc: next_value_label,
        });
        program.emit_insn(Insn::RowId {
            cursor_id: table_cursor_id,
            dest: rowsets.rowid_reg,
        });
        if let Some(r) = &branch.union_residuals {
            emit_multi_index_or_residual_filters(
                program,
                t_ctx,
                table_references,
                &r.post_filter_exprs,
                next_value_label,
                None,
                table_cursor_id,
                r.requires_table_cursor,
            )?;
        }
        rowsets.emit_add(program, next_value_label);
    }

    program.preassign_label_to_next_insn(next_value_label);
    program.emit_insn(Insn::Next {
        cursor_id: ephemeral_cursor_id,
        pc_if_next: outer_loop_start,
        fullscan: false,
        is_index: false,
    });
    program.preassign_label_to_next_insn(branch_loop_end);

    Ok(())
}

pub(super) fn emit_multi_index_scan_loop(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    table: &JoinedTable,
    table_references: &TableReferences,
    multi_idx_op: &MultiIndexScanOp,
    loop_start: BranchOffset,
    loop_end: BranchOffset,
) -> Result<()> {
    let table_cursor_id = program.resolve_cursor_id(&CursorKey::table(table.internal_id));
    let is_intersection = matches!(multi_idx_op.set_op, SetOperation::Intersection { .. });
    let mut rowsets = MultiIndexRowSets::new(program, is_intersection);

    for branch in &multi_idx_op.branches {
        rowsets.start_branch(program);
        match &branch.access {
            MultiIndexBranchAccess::Seek { .. } => emit_seek_multi_index_branch(
                program,
                t_ctx,
                table,
                table_references,
                branch,
                table_cursor_id,
                &rowsets,
            )?,
            MultiIndexBranchAccess::InSeek { .. } => emit_in_seek_multi_index_branch(
                program,
                t_ctx,
                table,
                table_references,
                branch,
                table_cursor_id,
                &rowsets,
            )?,
        }
    }

    program.preassign_label_to_next_insn(loop_start);
    rowsets.emit_read(program, loop_end);

    let skip_label = program.allocate_label();
    program.emit_insn(Insn::SeekRowid {
        cursor_id: table_cursor_id,
        src_reg: rowsets.rowid_reg,
        target_pc: skip_label,
    });

    let rowid_expr = Expr::RowId {
        database: None,
        table: table.internal_id,
    };
    t_ctx
        .resolver
        .cache_expr_reg(Cow::Owned(rowid_expr), rowsets.rowid_reg);

    program.preassign_label_to_next_insn(skip_label);
    Ok(())
}

/// The RowSets that collect the rowids of a multi-index scan.
///
/// A union adds the rowids of all branches to one RowSet. An intersection
/// has two RowSets. The first branch adds its rowids to one RowSet. Each
/// branch after it adds a rowid to the other RowSet only if the RowSet of the
/// previous branch has the rowid. Then the two RowSets change roles.
struct MultiIndexRowSets {
    /// The register that gets the rowid of the current row of a branch.
    rowid_reg: usize,
    /// The RowSet that the current branch adds rowids to. After the last
    /// branch, it holds the rowids of the scan.
    write: usize,
    /// For an intersection, the RowSet that is not `write`. From the second
    /// branch on, it holds the rowids of the previous branch. `None` for a
    /// union.
    read: Option<usize>,
    /// The number of branches that started.
    started: usize,
}

impl MultiIndexRowSets {
    /// Allocates the registers and emits the instructions that make the
    /// RowSets empty.
    fn new(program: &mut ProgramBuilder, is_intersection: bool) -> Self {
        let rowid_reg = program.alloc_register();
        let write = program.alloc_register();
        let read = is_intersection.then(|| program.alloc_register());
        for rowset_reg in std::iter::once(write).chain(read) {
            program.emit_insn(Insn::Null {
                dest: rowset_reg,
                dest_end: None,
            });
        }
        Self {
            rowid_reg,
            write,
            read,
            started: 0,
        }
    }

    /// Makes the RowSets ready for the next branch.
    fn start_branch(&mut self, program: &mut ProgramBuilder) {
        if let Some(read) = &mut self.read {
            if self.started > 0 {
                std::mem::swap(read, &mut self.write);
            }
            // The second branch writes to a RowSet that no branch used.
            if self.started > 1 {
                program.emit_insn(Insn::Null {
                    dest: self.write,
                    dest_end: None,
                });
            }
        }
        self.started += 1;
    }

    /// Emits the instructions that add the rowid in `rowid_reg` to the RowSet
    /// of the current branch. From the second branch of an intersection on,
    /// if the RowSet of the previous branch does not have the rowid, the
    /// instructions go to `skip_label` and do not add it.
    fn emit_add(&self, program: &mut ProgramBuilder, skip_label: BranchOffset) {
        if let Some(read) = self.read.filter(|_| self.started > 1) {
            let found_label = program.allocate_label();
            program.emit_insn(Insn::RowSetTest {
                rowset_reg: read,
                pc_if_found: found_label,
                value_reg: self.rowid_reg,
                batch: -1,
            });
            program.emit_insn(Insn::Goto {
                target_pc: skip_label,
            });
            program.preassign_label_to_next_insn(found_label);
        }
        program.emit_insn(Insn::RowSetAdd {
            rowset_reg: self.write,
            value_reg: self.rowid_reg,
        });
    }

    /// Emits the instruction that moves the next rowid of the scan to
    /// `rowid_reg`, or goes to `pc_if_empty` when no rowid is left.
    fn emit_read(&self, program: &mut ProgramBuilder, pc_if_empty: BranchOffset) {
        program.emit_insn(Insn::RowSetRead {
            rowset_reg: self.write,
            pc_if_empty,
            dest_reg: self.rowid_reg,
        });
    }
}
