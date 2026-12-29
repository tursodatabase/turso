use super::*;
use crate::ast::NullsOrder;
use crate::translate::code::{index_key_reached, rowid_reached, Code, Rows, SeekFrom};
use crate::translate::expr_context::TableMetadata;
use crate::translate::plan::BitSet;
use crate::vdbe::insn::NullMatchingMask;
use compact_str::CompactString;
use turso_macros::vdbe;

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
    /// A new label, for the code that skips the values.
    pub(super) skip_rows: BranchOffset,
}

/// The loop over the rows of a range of keys of an index, or of rowids of a
/// table.
#[derive(Clone, Copy)]
pub(super) struct SeekLoop<'a> {
    pub(super) tables: &'a TableReferences,
    pub(super) seek_def: &'a SeekDef,
    pub(super) seek_cursor_id: CursorID,
    /// The first register of the keys. The first key and the last key use
    /// the same registers.
    pub(super) start_reg: usize,
    /// The label to go to when a key has a value that no row can match.
    /// With IN values, it is the label that reads the next IN value.
    pub(super) no_row: BranchOffset,
    /// The index that the loop reads. `None` is a loop over rowids.
    pub(super) seek_index: Option<&'a Arc<Index>>,
    /// The cursor of the IN values, when the key has an IN column. It is on
    /// the current IN value.
    pub(super) in_values_cursor_id: Option<CursorID>,
    /// Probe the bloom filter of the index before the seek.
    pub(super) use_bloom_filter: bool,
    /// The labels of the loop over the rows.
    pub(super) labels: LoopLabels,
}

impl<'a> SeekLoop<'a> {
    /// The code of the loop, with `yield` at the place of the code for each
    /// row:
    ///
    /// 1. Compute the first key, and move the cursor to its first row.
    /// 2. Compute the last key in the same registers.
    /// 3. For each row, leave the loop when the row is past the last key.
    ///
    /// `in_values_skip` says how a seek that misses skips the IN values that
    /// cannot match.
    pub(super) fn code(self, in_values_skip: Option<InValuesSkip>) -> Result<Code<'a>> {
        let seek = self;
        let seek_def = seek.seek_def;
        let (cursor_id, start_reg) = (seek.seek_cursor_id, seek.start_reg);
        let is_index = seek.seek_index.is_some();
        let backwards = seek_def.iter_dir == IterationDirection::Backwards;
        let LoopLabels {
            loop_start,
            loop_end,
            next,
        } = seek.labels;
        // The order of NULL in the first column of the index, for a range
        // with no key on one side: the rows with NULL are not in the range.
        let first_column_nulls = seek
            .seek_index
            .map(|index| index.columns[0].effective_nulls_order());
        let (nulls_at_start, nulls_at_end) = if backwards {
            (NullsOrder::Last, NullsOrder::First)
        } else {
            (NullsOrder::First, NullsOrder::Last)
        };

        let no_first_key = seek_def.prefix.is_empty()
            && matches!(seek_def.start.last_component, SeekKeyComponent::None);
        let skips_nulls_at_start = no_first_key && first_column_nulls == Some(nulls_at_start);
        let first_key = if no_first_key {
            // The loop starts after the rows with NULL.
            skips_nulls_at_start.then(|| SeekFrom {
                op: if backwards { SeekOp::LT } else { SeekOp::GT },
                start_reg,
                num_regs: 1,
                null_matching_mask: NullMatchingMask::default(),
                if_no_row: None,
                is_index,
            })
        } else {
            // To skip IN values, a seek that misses must stop on the row after
            // the key, so it is not an `=` seek. When no row comes after the key,
            // no value that is left can match.
            let op = match (seek_def.start.op, &in_values_skip) {
                (SeekOp::GE { .. }, Some(_)) => SeekOp::GE { eq_only: false },
                (SeekOp::LE { .. }, Some(_)) => SeekOp::LE { eq_only: false },
                (op, _) => op,
            };
            Some(SeekFrom {
                op,
                start_reg,
                num_regs: seek_def.size(&seek_def.start),
                null_matching_mask: null_matching_mask(seek_def)?,
                if_no_row: in_values_skip.as_ref().map(|skip| skip.values_end),
                is_index,
            })
        };

        let no_last_key = seek_def.prefix.is_empty()
            && matches!(seek_def.end.last_component, SeekKeyComponent::None);
        let skips_nulls_at_end = no_last_key && first_column_nulls == Some(nulls_at_end);
        let nulls_end_op = if backwards {
            SeekOp::LE { eq_only: false }
        } else {
            SeekOp::GE { eq_only: false }
        };
        let end_op = seek_def.end.op;
        let end_num_regs = seek_def.size(&seek_def.end);
        let rowid_affinity = rowid_affinity(seek.tables);
        // With a skip of IN values, a row past the last key goes to the code
        // that skips the values, and not to the next value.
        let skip_rows = in_values_skip.as_ref().map(|skip| skip.skip_rows);
        let skip_collation = in_values_skip.as_ref().map(|skip| {
            seek.seek_index
                .map(|index| index.columns[skip.key_pos].collation.clone())
                .expect("an IN values skip needs an index")
        });
        let last_key: Code = vdbe! {
            if {!no_last_key} {
                emit(|program, resolver| emit_last_key(program, resolver, seek));
                if let Some(skip) = in_values_skip {
                    emit(|program| {
                        let collation = skip_collation.expect("the skip has a collation");
                        emit_in_values_skip(program, &skip, cursor_id, start_reg, collation, loop_start);
                        Ok(())
                    });
                }
            }
        };

        let mut rows = cursor_id
            .scan()
            .rev_if(backwards)
            .before_rows(last_key)
            .labeled(loop_start, next, loop_end);
        if let Some(first_key) = first_key {
            rows = rows.starting_at(first_key);
        }
        Ok(vdbe! {
            if {skips_nulls_at_start} {
                reg(start_reg) = null;
            }
            if {!no_first_key} {
                emit(|program, resolver| emit_first_key(program, resolver, seek));
            }
            for _row in rows {
                if {skips_nulls_at_end} {
                    reg(start_reg) = null;
                    if index_key_reached(cursor_id, nulls_end_op, start_reg, 1) {
                        break;
                    }
                }
                if {!no_last_key} {
                    if {is_index} {
                        if let Some(skip_rows) = skip_rows {
                            if index_key_reached(cursor_id, end_op, start_reg, end_num_regs) {
                                goto label(skip_rows);
                            }
                        } else {
                            if index_key_reached(cursor_id, end_op, start_reg, end_num_regs) {
                                break;
                            }
                        }
                    } else {
                        if rowid_reached(cursor_id, end_op, start_reg, rowid_affinity) {
                            break;
                        }
                    }
                }
                yield;
            }
        })
    }
}

/// Which key components match NULL rather than comparing with `=`; the
/// seek and the bloom-filter probe keep their "NULL key cannot match"
/// shortcut for the rest.
fn null_matching_mask(seek_def: &SeekDef) -> Result<NullMatchingMask> {
    let mut null_matching_bits = BitSet::default();
    for i in 0..seek_def.size(&seek_def.start) {
        if seek_def.is_null_matching_key_component(i) {
            null_matching_bits.set(i)?;
        }
    }
    Ok(NullMatchingMask::from(null_matching_bits))
}

/// The affinity of the rowid, for the comparison of a rowid with the last
/// key.
fn rowid_affinity(tables: &TableReferences) -> Affinity {
    tables
        .joined_tables()
        .iter()
        .find_map(|table| {
            table
                .columns()
                .iter()
                .find(|column| column.is_rowid_alias())
                .map(|column| column.affinity())
        })
        .unwrap_or(Affinity::Numeric)
}

/// Emits the values of the first key into its registers, and the checks of
/// the key that run before the seek.
fn emit_first_key(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    seek: SeekLoop<'_>,
) -> Result<()> {
    for (i, key) in seek.seek_def.iter(&seek.seek_def.start).enumerate() {
        let reg = seek.start_reg + i;
        if seek
            .seek_def
            .prefix
            .get(i)
            .is_some_and(|component| component.in_values.is_some())
        {
            let cursor_id = seek
                .in_values_cursor_id
                .expect("a seek key with an IN column needs the cursor of the IN values");
            emit_in_seek_key(program, cursor_id, seek.no_row, reg);
            continue;
        }
        match key {
            SeekKeyComponent::Expr(expr) => {
                translate_expr_no_constant_opt(
                    program,
                    Some(seek.tables),
                    expr,
                    reg,
                    resolver,
                    NoConstantOptReason::RegisterReuse,
                )?;
                // A NULL key can never satisfy `=`, so the loop is done as
                // soon as one shows up. `IS` matches NULL instead: keep the
                // NULL in the seek register and let the index comparison
                // find the rows whose key component is NULL.
                if !expr.is_nonnull(&TableMetadata::new(Some(seek.tables)))
                    && !seek.seek_def.is_null_matching_key_component(i)
                {
                    program.emit_insn(Insn::IsNull {
                        reg,
                        target_pc: seek.no_row,
                    });
                }
            }
            SeekKeyComponent::Null => program.emit_null(reg, None),
            SeekKeyComponent::None => {
                unreachable!("None component is not possible in iterator")
            }
        }
    }
    let num_regs = seek.seek_def.size(&seek.seek_def.start);
    let null_matching_mask = null_matching_mask(seek.seek_def)?;

    if let Some(idx) = seek.seek_index {
        let affinities = index_seek_affinities(seek.seek_def, &seek.seek_def.start);
        if affinities.chars().any(|c| c != affinity::SQLITE_AFF_BLOB) {
            program.emit_insn(Insn::Affinity {
                start_reg: seek.start_reg,
                count: std::num::NonZeroUsize::new(num_regs).unwrap(),
                affinities,
            });
        }
        if seek.use_bloom_filter {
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
            program.emit_insn(Insn::Filter {
                cursor_id: seek.seek_cursor_id,
                key_reg: seek.start_reg,
                num_keys: num_regs,
                target_pc: seek.no_row,
            });
        }
    }

    Ok(())
}

/// Emits the last column of the last key into its register. The columns
/// before it have the values of the first key.
fn emit_last_key(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    seek: SeekLoop<'_>,
) -> Result<()> {
    let num_regs = seek.seek_def.size(&seek.seek_def.end);
    let last_reg = seek.start_reg + seek.seek_def.prefix.len();
    match &seek.seek_def.end.last_component {
        SeekKeyComponent::Expr(expr) => {
            translate_expr_no_constant_opt(
                program,
                Some(seek.tables),
                expr,
                last_reg,
                resolver,
                NoConstantOptReason::RegisterReuse,
            )?;
            if seek.seek_index.is_some() {
                let affinities = index_seek_affinities(seek.seek_def, &seek.seek_def.end);
                if affinities.chars().any(|c| c != affinity::SQLITE_AFF_BLOB) {
                    program.emit_insn(Insn::Affinity {
                        start_reg: seek.start_reg,
                        count: std::num::NonZeroUsize::new(num_regs).unwrap(),
                        affinities,
                    });
                }
            }
            if !expr.is_nonnull(&TableMetadata::new(Some(seek.tables))) {
                program.emit_insn(Insn::IsNull {
                    reg: last_reg,
                    target_pc: seek.no_row,
                });
            }
        }
        SeekKeyComponent::Null => program.emit_null(last_reg, None),
        SeekKeyComponent::None => {}
    }

    Ok(())
}

/// Emit the code that skips the IN values that cannot match, out of the
/// way of the loop, at the label `skip.skip_rows`. The cursor is on the row
/// after the key.
fn emit_in_values_skip(
    program: &mut ProgramBuilder,
    skip: &InValuesSkip,
    seek_cursor_id: CursorID,
    start_reg: usize,
    collation: CollationSeq,
    loop_start: BranchOffset,
) {
    program.emit_insn(Insn::Goto {
        target_pc: loop_start,
    });
    program.preassign_label_to_next_insn(skip.skip_rows);
    // The row has other values in the key columns before the IN column.
    if skip.key_pos > 0 {
        program.emit_insn(Insn::IdxGT {
            cursor_id: seek_cursor_id,
            start_reg,
            num_regs: skip.key_pos,
            target_pc: skip.values_end,
        });
    }
    let row_value_reg = program.alloc_register();
    program.emit_insn(Insn::Column {
        cursor_id: seek_cursor_id,
        column: skip.key_pos,
        dest: row_value_reg,
        default: None,
    });
    // The seek with a value comes before a NULL only when NULLs come
    // after all values in the index.
    program.emit_insn(Insn::IsNull {
        reg: row_value_reg,
        target_pc: skip.values_end,
    });
    // When the rows of the key are close together, the next value is
    // often the one to seek. A Next and a compare cost less than a seek
    // in the values, so try the next value first.
    let compare_label = program.allocate_label();
    program.emit_insn(Insn::Next {
        cursor_id: skip.cursor_id,
        pc_if_next: compare_label,
        fullscan: false,
        is_index: true,
    });
    program.emit_insn(Insn::Goto {
        target_pc: skip.values_end,
    });
    program.preassign_label_to_next_insn(compare_label);
    let next_value_reg = program.alloc_register();
    program.emit_insn(Insn::Column {
        cursor_id: skip.cursor_id,
        column: 0,
        dest: next_value_reg,
        default: None,
    });
    program.emit_insn(Insn::Ge {
        lhs: next_value_reg,
        rhs: row_value_reg,
        target_pc: skip.next_value,
        flags: CmpInsFlags::default().with_affinity(Affinity::Blob),
        collation,
    });
    program.emit_insn(Insn::SeekGE {
        is_index: true,
        cursor_id: skip.cursor_id,
        start_reg: row_value_reg,
        num_regs: 1,
        target_pc: skip.values_end,
        eq_only: false,
        null_matching_mask: Default::default(),
    });
    program.emit_insn(Insn::Goto {
        target_pc: skip.next_value,
    });
}
