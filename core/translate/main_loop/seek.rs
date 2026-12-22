use super::*;
use crate::ast::NullsOrder;
use crate::translate::expr_context::TableMetadata;
use crate::translate::plan::BitSet;
use crate::vdbe::insn::NullMatchingMask;
use compact_str::CompactString;

fn index_seek_affinities(seek_def: &SeekDef, seek_key: &SeekKey) -> CompactString {
    // Apply the constraint's resolved comparison affinity to the seek key,
    // not the indexed column's affinity.
    seek_def
        .iter(seek_key)
        .zip(seek_def.iter_affinity(seek_key))
        .enumerate()
        .map(|(pos, (key_component, aff))| match key_component {
            // The IN values got the affinity when they were read into the
            // temporary index.
            _ if seek_def.is_in_key_component(pos) => affinity::SQLITE_AFF_BLOB,
            SeekKeyComponent::Expr(expr) if aff.expr_needs_no_affinity_change(expr) => {
                affinity::SQLITE_AFF_BLOB
            }
            _ => aff.aff_mask(),
        })
        .collect()
}

/// Seek-based loop setup.
///
/// A seek loop has a real two-phase contract:
/// 1. Emit and position using the start bound.
/// 2. Emit the termination bound and anchor `loop_start`.
pub(super) struct SeekEmitter<'a, 'plan> {
    program: &'a mut ProgramBuilder,
    tables: &'a TableReferences,
    seek_def: &'a SeekDef,
    t_ctx: &'a mut TranslateCtx<'plan>,
    seek_cursor_id: usize,
    start_reg: usize,
    loop_end: BranchOffset,
    seek_index: Option<&'a Arc<Index>>,
    is_index: bool,
    /// The cursor of the IN values, when the key has an IN column. Then
    /// `loop_end` is the label that reads the next IN value.
    in_values_cursor_id: Option<CursorID>,
    /// How a seek that misses skips the IN values that cannot match.
    in_values_skip: Option<InValuesSkip>,
}

/// The loop of the IN values of a seek key, when the IN column is the last
/// column of the key and the scan reads the values in ascending order. A
/// seek that misses, or a `Next` after the rows of one value, stops on the
/// first row after the key. A value before the value in that row cannot
/// match, because its rows would come before that row. So the loop goes on
/// from the first value at or after the value in that row. When that row has
/// other values in the key columns before the IN column, no value that is
/// left can match.
pub(super) struct InValuesSkip {
    /// The cursor of the IN values.
    pub(super) cursor_id: CursorID,
    /// The position of the IN column in the key.
    pub(super) key_pos: usize,
    /// The label that seeks with the current value.
    pub(super) next_value: BranchOffset,
    /// The label to go to when no value is left.
    pub(super) values_end: BranchOffset,
}

impl<'a, 'plan> SeekEmitter<'a, 'plan> {
    #[expect(clippy::too_many_arguments)]
    pub(super) fn new(
        program: &'a mut ProgramBuilder,
        tables: &'a TableReferences,
        seek_def: &'a SeekDef,
        t_ctx: &'a mut TranslateCtx<'plan>,
        seek_cursor_id: usize,
        start_reg: usize,
        loop_end: BranchOffset,
        seek_index: Option<&'a Arc<Index>>,
    ) -> Self {
        Self {
            program,
            tables,
            seek_def,
            t_ctx,
            seek_cursor_id,
            start_reg,
            loop_end,
            seek_index,
            is_index: seek_index.is_some(),
            in_values_cursor_id: None,
            in_values_skip: None,
        }
    }

    pub(super) fn with_in_values_skip(mut self, skip: InValuesSkip) -> Self {
        self.in_values_skip = Some(skip);
        self
    }

    /// Read the IN column of the key from `cursor_id`, which is positioned on
    /// the current IN value.
    pub(super) fn with_in_values(mut self, cursor_id: CursorID) -> Self {
        self.in_values_cursor_id = Some(cursor_id);
        self
    }

    /// Emit the start bound and position the cursor at the first candidate row.
    fn emit_start_bound(&mut self, use_bloom_filter: bool) -> Result<()> {
        if self.seek_def.prefix.is_empty()
            && matches!(self.seek_def.start.last_component, SeekKeyComponent::None)
        {
            match self.seek_def.iter_dir {
                IterationDirection::Forwards => {
                    if self.seek_index.is_some_and(|index| {
                        index.columns[0].effective_nulls_order() == NullsOrder::First
                    }) {
                        self.program.emit_null(self.start_reg, None);
                        self.program.emit_insn(Insn::SeekGT {
                            is_index: self.is_index,
                            cursor_id: self.seek_cursor_id,
                            start_reg: self.start_reg,
                            num_regs: 1,
                            target_pc: self.loop_end,
                            search_order: None,
                        });
                    } else {
                        self.program.emit_insn(Insn::Rewind {
                            cursor_id: self.seek_cursor_id,
                            pc_if_empty: self.loop_end,
                        });
                    }
                }
                IterationDirection::Backwards => {
                    if self.seek_index.is_some_and(|index| {
                        index.columns[0].effective_nulls_order() == NullsOrder::Last
                    }) {
                        self.program.emit_null(self.start_reg, None);
                        self.program.emit_insn(Insn::SeekLT {
                            is_index: self.is_index,
                            cursor_id: self.seek_cursor_id,
                            start_reg: self.start_reg,
                            num_regs: 1,
                            target_pc: self.loop_end,
                            search_order: None,
                        });
                    } else {
                        self.program.emit_insn(Insn::Last {
                            cursor_id: self.seek_cursor_id,
                            pc_if_empty: self.loop_end,
                        });
                    }
                }
            }
            return Ok(());
        }

        for (i, key) in self.seek_def.iter(&self.seek_def.start).enumerate() {
            let reg = self.start_reg + i;
            if self
                .seek_def
                .prefix
                .get(i)
                .is_some_and(|component| component.in_values.is_some())
            {
                let cursor_id = self
                    .in_values_cursor_id
                    .expect("a seek key with an IN column needs the cursor of the IN values");
                emit_in_seek_key(self.program, cursor_id, self.loop_end, reg);
                continue;
            }
            match key {
                SeekKeyComponent::Expr(expr) => {
                    translate_expr_no_constant_opt(
                        self.program,
                        Some(self.tables),
                        expr,
                        reg,
                        &self.t_ctx.resolver,
                        NoConstantOptReason::RegisterReuse,
                    )?;
                    // A NULL key can never satisfy `=`, so the loop is done as
                    // soon as one shows up. `IS` matches NULL instead: keep the
                    // NULL in the seek register and let the index comparison
                    // find the rows whose key component is NULL.
                    if !expr.is_nonnull(&TableMetadata::new(Some(self.tables)))
                        && !self.seek_def.is_null_matching_key_component(i)
                    {
                        self.program.emit_insn(Insn::IsNull {
                            reg,
                            target_pc: self.loop_end,
                        });
                    }
                }
                SeekKeyComponent::Null => self.program.emit_null(reg, None),
                SeekKeyComponent::None => {
                    unreachable!("None component is not possible in iterator")
                }
            }
        }
        let num_regs = self.seek_def.size(&self.seek_def.start);
        // Which key components match NULL rather than comparing with `=`; the
        // seek and the bloom-filter probe keep their "NULL key cannot match"
        // shortcut for the rest.
        let mut null_matching_bits = BitSet::default();
        for i in 0..num_regs {
            if self.seek_def.is_null_matching_key_component(i) {
                null_matching_bits.set(i)?;
            }
        }
        let null_matching_mask = NullMatchingMask::from(null_matching_bits);

        if let Some(idx) = self.seek_index {
            let affinities = index_seek_affinities(self.seek_def, &self.seek_def.start);
            if affinities.chars().any(|c| c != affinity::SQLITE_AFF_BLOB) {
                self.program.emit_insn(Insn::Affinity {
                    start_reg: self.start_reg,
                    count: std::num::NonZeroUsize::new(num_regs).unwrap(),
                    affinities,
                });
            }
            if use_bloom_filter {
                turso_assert!(
                    idx.ephemeral,
                    "bloom filter can only be used with ephemeral indexes"
                );
                // The probe treats a NULL key as "definitely absent", which
                // would skip rows whose key IS NULL. `emit_autoindex` never
                // builds a filter for a NULL-matching seek, so probing one
                // here means the build and probe decisions have diverged.
                turso_assert!(
                    null_matching_mask.is_empty(),
                    "a NULL-matching seek must not probe a bloom filter"
                );
                self.program.emit_insn(Insn::Filter {
                    cursor_id: self.seek_cursor_id,
                    key_reg: self.start_reg,
                    num_keys: num_regs,
                    target_pc: self.loop_end,
                });
            }
        }

        let search_order = self.search_order(&self.seek_def.start, num_regs)?;
        // To skip IN values, a seek that misses must stop on the row after
        // the key, so it is not an `=` seek. When no row comes after the key,
        // no value that is left can match.
        let (seek_end, eq_only_allowed) = match &self.in_values_skip {
            Some(skip) => (skip.values_end, false),
            None => (self.loop_end, true),
        };
        match self.seek_def.start.op {
            SeekOp::GE { eq_only } => self.program.emit_insn(Insn::SeekGE {
                is_index: self.is_index,
                cursor_id: self.seek_cursor_id,
                start_reg: self.start_reg,
                num_regs,
                target_pc: seek_end,
                eq_only: eq_only && eq_only_allowed,
                null_matching_mask,
                search_order,
            }),
            SeekOp::GT => self.program.emit_insn(Insn::SeekGT {
                is_index: self.is_index,
                cursor_id: self.seek_cursor_id,
                start_reg: self.start_reg,
                num_regs,
                target_pc: self.loop_end,
                search_order,
            }),
            SeekOp::LE { eq_only } => self.program.emit_insn(Insn::SeekLE {
                is_index: self.is_index,
                cursor_id: self.seek_cursor_id,
                start_reg: self.start_reg,
                num_regs,
                target_pc: seek_end,
                eq_only: eq_only && eq_only_allowed,
                null_matching_mask,
                search_order,
            }),
            SeekOp::LT => self.program.emit_insn(Insn::SeekLT {
                is_index: self.is_index,
                cursor_id: self.seek_cursor_id,
                start_reg: self.start_reg,
                num_regs,
                target_pc: self.loop_end,
                search_order,
            }),
        };

        Ok(())
    }

    /// Emit the end bound check and anchor the loop-start label.
    fn emit_termination(&mut self, loop_start: BranchOffset) -> Result<()> {
        if self.seek_def.prefix.is_empty()
            && matches!(self.seek_def.end.last_component, SeekKeyComponent::None)
        {
            self.program.preassign_label_to_next_insn(loop_start);
            match self.seek_def.iter_dir {
                IterationDirection::Forwards => {
                    if self.seek_index.is_some_and(|index| {
                        index.columns[0].effective_nulls_order() == NullsOrder::Last
                    }) {
                        self.program.emit_null(self.start_reg, None);
                        self.program.emit_insn(Insn::IdxGE {
                            cursor_id: self.seek_cursor_id,
                            start_reg: self.start_reg,
                            num_regs: 1,
                            target_pc: self.loop_end,
                            search_order: None,
                        });
                    }
                }
                IterationDirection::Backwards => {
                    if self.seek_index.is_some_and(|index| {
                        index.columns[0].effective_nulls_order() == NullsOrder::First
                    }) {
                        self.program.emit_null(self.start_reg, None);
                        self.program.emit_insn(Insn::IdxLE {
                            cursor_id: self.seek_cursor_id,
                            start_reg: self.start_reg,
                            num_regs: 1,
                            target_pc: self.loop_end,
                            search_order: None,
                        });
                    }
                }
            }
            return Ok(());
        }

        let num_regs = self.seek_def.size(&self.seek_def.end);
        let last_reg = self.start_reg + self.seek_def.prefix.len();
        match &self.seek_def.end.last_component {
            SeekKeyComponent::Expr(expr) => {
                translate_expr_no_constant_opt(
                    self.program,
                    Some(self.tables),
                    expr,
                    last_reg,
                    &self.t_ctx.resolver,
                    NoConstantOptReason::RegisterReuse,
                )?;
                if self.seek_index.is_some() {
                    let affinities = index_seek_affinities(self.seek_def, &self.seek_def.end);
                    if affinities.chars().any(|c| c != affinity::SQLITE_AFF_BLOB) {
                        self.program.emit_insn(Insn::Affinity {
                            start_reg: self.start_reg,
                            count: std::num::NonZeroUsize::new(num_regs).unwrap(),
                            affinities,
                        });
                    }
                }
                if !expr.is_nonnull(&TableMetadata::new(Some(self.tables))) {
                    self.program.emit_insn(Insn::IsNull {
                        reg: last_reg,
                        target_pc: self.loop_end,
                    });
                }
            }
            SeekKeyComponent::Null => self.program.emit_null(last_reg, None),
            SeekKeyComponent::None => {}
        }

        let mut end_target = self.loop_end;
        if let Some(skip) = self.in_values_skip.take() {
            end_target = self.emit_in_values_skip(&skip, loop_start)?;
        }
        self.program.preassign_label_to_next_insn(loop_start);
        let mut rowid_reg = None;
        let mut affinity = None;
        if !self.is_index {
            rowid_reg = Some(self.program.alloc_register());
            self.program.emit_insn(Insn::RowId {
                cursor_id: self.seek_cursor_id,
                dest: rowid_reg.unwrap(),
            });

            affinity = if let Some(table_ref) = self
                .tables
                .joined_tables()
                .iter()
                .find(|t| t.columns().iter().any(|c| c.is_rowid_alias()))
            {
                if let Some(rowid_col_idx) =
                    table_ref.columns().iter().position(|c| c.is_rowid_alias())
                {
                    Some(table_ref.columns()[rowid_col_idx].affinity())
                } else {
                    Some(Affinity::Numeric)
                }
            } else {
                Some(Affinity::Numeric)
            };
        }

        let search_order = self.search_order(&self.seek_def.end, num_regs)?;
        match (self.is_index, self.seek_def.end.op) {
            (true, SeekOp::GE { .. }) => self.program.emit_insn(Insn::IdxGE {
                cursor_id: self.seek_cursor_id,
                start_reg: self.start_reg,
                num_regs,
                target_pc: end_target,
                search_order,
            }),
            (true, SeekOp::GT) => self.program.emit_insn(Insn::IdxGT {
                cursor_id: self.seek_cursor_id,
                start_reg: self.start_reg,
                num_regs,
                target_pc: end_target,
                search_order,
            }),
            (true, SeekOp::LE { .. }) => self.program.emit_insn(Insn::IdxLE {
                cursor_id: self.seek_cursor_id,
                start_reg: self.start_reg,
                num_regs,
                target_pc: end_target,
                search_order,
            }),
            (true, SeekOp::LT) => self.program.emit_insn(Insn::IdxLT {
                cursor_id: self.seek_cursor_id,
                start_reg: self.start_reg,
                num_regs,
                target_pc: end_target,
                search_order,
            }),
            (false, SeekOp::GE { .. }) => self.program.emit_insn(Insn::Ge {
                lhs: rowid_reg.unwrap(),
                rhs: self.start_reg,
                target_pc: self.loop_end,
                flags: CmpInsFlags::default()
                    .jump_if_null()
                    .with_affinity(affinity.unwrap()),
                collation: CollationSeq::for_internal_values(),
            }),
            (false, SeekOp::GT) => self.program.emit_insn(Insn::Gt {
                lhs: rowid_reg.unwrap(),
                rhs: self.start_reg,
                target_pc: self.loop_end,
                flags: CmpInsFlags::default()
                    .jump_if_null()
                    .with_affinity(affinity.unwrap()),
                collation: CollationSeq::for_internal_values(),
            }),
            (false, SeekOp::LE { .. }) => self.program.emit_insn(Insn::Le {
                lhs: rowid_reg.unwrap(),
                rhs: self.start_reg,
                target_pc: self.loop_end,
                flags: CmpInsFlags::default()
                    .jump_if_null()
                    .with_affinity(affinity.unwrap()),
                collation: CollationSeq::for_internal_values(),
            }),
            (false, SeekOp::LT) => self.program.emit_insn(Insn::Lt {
                lhs: rowid_reg.unwrap(),
                rhs: self.start_reg,
                target_pc: self.loop_end,
                flags: CmpInsFlags::default()
                    .jump_if_null()
                    .with_affinity(affinity.unwrap()),
                collation: CollationSeq::for_internal_values(),
            }),
        }
        Ok(())
    }

    /// The order in which the search compares the index with the first `columns` values of `key`.
    fn search_order(&self, key: &SeekKey, columns: usize) -> Result<Option<Arc<IndexInfo>>> {
        let Some(index) = self.seek_index else {
            return Ok(None);
        };
        let cross_types = self.seek_def.iter_cross_type(key).take(columns);
        search_order(index, cross_types, &self.t_ctx.resolver)
    }

    /// Emit the code that skips the IN values that cannot match, out of the
    /// way of the loop, and return its label. The cursor is on the row after
    /// the key.
    fn emit_in_values_skip(
        &mut self,
        skip: &InValuesSkip,
        loop_start: BranchOffset,
    ) -> Result<BranchOffset> {
        let skip_label = self.program.allocate_label();
        self.program.emit_insn(Insn::Goto {
            target_pc: loop_start,
        });
        self.program.preassign_label_to_next_insn(skip_label);
        // The row has other values in the key columns before the IN column.
        if skip.key_pos > 0 {
            let search_order = self.search_order(&self.seek_def.start, skip.key_pos)?;
            self.program.emit_insn(Insn::IdxGT {
                cursor_id: self.seek_cursor_id,
                start_reg: self.start_reg,
                num_regs: skip.key_pos,
                target_pc: skip.values_end,
                search_order,
            });
        }
        let row_value_reg = self.program.alloc_register();
        self.program.emit_insn(Insn::Column {
            cursor_id: self.seek_cursor_id,
            column: skip.key_pos,
            dest: row_value_reg,
            default: None,
        });
        // The seek with a value comes before a NULL only when NULLs come
        // after all values in the index.
        self.program.emit_insn(Insn::IsNull {
            reg: row_value_reg,
            target_pc: skip.values_end,
        });
        // When the rows of the key are close together, the next value is
        // often the one to seek. A Next and a compare cost less than a seek
        // in the values, so try the next value first.
        let compare_label = self.program.allocate_label();
        self.program.emit_insn(Insn::Next {
            cursor_id: skip.cursor_id,
            pc_if_next: compare_label,
            fullscan: false,
            is_index: true,
        });
        self.program.emit_insn(Insn::Goto {
            target_pc: skip.values_end,
        });
        self.program.preassign_label_to_next_insn(compare_label);
        let next_value_reg = self.program.alloc_register();
        self.program.emit_insn(Insn::Column {
            cursor_id: skip.cursor_id,
            column: 0,
            dest: next_value_reg,
            default: None,
        });
        let collation = self
            .seek_index
            .map(|index| index.columns[skip.key_pos].collation.clone())
            .expect("an IN values skip needs an index");
        self.program.emit_insn(Insn::Ge {
            lhs: next_value_reg,
            rhs: row_value_reg,
            target_pc: skip.next_value,
            flags: CmpInsFlags::default().with_affinity(Affinity::Blob),
            collation,
        });
        self.program.emit_insn(Insn::SeekGE {
            is_index: true,
            cursor_id: skip.cursor_id,
            start_reg: row_value_reg,
            num_regs: 1,
            target_pc: skip.values_end,
            eq_only: false,
            null_matching_mask: Default::default(),
            search_order: None,
        });
        self.program.emit_insn(Insn::Goto {
            target_pc: skip.next_value,
        });
        Ok(skip_label)
    }

    pub(super) fn emit(mut self, loop_start: BranchOffset, use_bloom_filter: bool) -> Result<()> {
        self.emit_start_bound(use_bloom_filter)?;
        self.emit_termination(loop_start)
    }
}
