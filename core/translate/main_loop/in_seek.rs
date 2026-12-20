use super::*;
use crate::schema::ident::Ident;
use compact_str::CompactString;

/// Literal values are encoded before insertion so the index removes
/// duplicates. A subquery supplies unencoded values from its own cursor.
pub(super) struct InSeekCursor<'a> {
    id: CursorID,
    subquery_index: Option<(&'a Arc<Index>, usize)>,
}

impl InSeekCursor<'_> {
    /// Seek the rowid or the first index column for each value. A composite
    /// seek uses the same value loop but supplies its own bounds.
    pub(super) fn emit_seek(
        self,
        program: &mut ProgramBuilder,
        tables: &TableReferences,
        resolver: &Resolver<'_>,
        table_cursor_id: Option<CursorID>,
        matching_rows: Option<(CursorID, BranchOffset)>,
        loop_end: BranchOffset,
    ) -> Result<InSeekMetadata> {
        program.emit_insn(Insn::NullRow { cursor_id: self.id });
        let seek_reg = program.alloc_register();
        let meta = self.emit_value_loop(program, tables, resolver, seek_reg, false, loop_end)?;
        if let Some((cursor_id, loop_start)) = matching_rows {
            program.emit_insn(Insn::SeekGE {
                cursor_id,
                start_reg: seek_reg,
                num_regs: 1,
                target_pc: meta.next_val_label,
                is_index: true,
                eq_only: false,
                null_matching_mask: Default::default(),
            });
            program.preassign_label_to_next_insn(loop_start);
            program.emit_insn(Insn::IdxGT {
                cursor_id,
                start_reg: seek_reg,
                num_regs: 1,
                target_pc: meta.next_val_label,
            });
        } else {
            program.emit_insn(Insn::SeekRowid {
                cursor_id: table_cursor_id.expect("a rowid IN search must have a table cursor"),
                src_reg: seek_reg,
                target_pc: meta.next_val_label,
            });
        }
        Ok(meta)
    }

    /// Read distinct values in scan order. A NULL skips only the current value.
    pub(super) fn emit_value_loop(
        self,
        program: &mut ProgramBuilder,
        tables: &TableReferences,
        resolver: &Resolver<'_>,
        seek_reg: usize,
        reverse: bool,
        loop_end: BranchOffset,
    ) -> Result<InSeekMetadata> {
        let cursor_id = self.id;
        if reverse {
            program.emit_insn(Insn::Last {
                cursor_id,
                pc_if_empty: loop_end,
            });
        } else {
            program.emit_insn(Insn::Rewind {
                cursor_id,
                pc_if_empty: loop_end,
            });
        }
        let outer_loop_start = program.allocate_label();
        program.preassign_label_to_next_insn(outer_loop_start);
        let next_val_label = program.allocate_label();
        program.emit_insn(Insn::Column {
            cursor_id,
            column: 0,
            dest: seek_reg,
            default: None,
        });
        program.emit_insn(Insn::IsNull {
            reg: seek_reg,
            target_pc: next_val_label,
        });
        if let Some((index, pos)) = self.subquery_index {
            let encoded = encode_seek_keys_for_custom_types(
                program,
                tables,
                index,
                seek_reg,
                [None],
                pos,
                None,
                resolver,
            )?;
            if encoded.get(0) {
                program.emit_insn(Insn::IsNull {
                    reg: seek_reg,
                    target_pc: next_val_label,
                });
            }
        }
        Ok(InSeekMetadata {
            ephemeral_cursor_id: cursor_id,
            outer_loop_start,
            next_val_label,
            reverse,
        })
    }
}

/// Open the unique index for an IN list or reuse the cursor of an IN subquery.
pub(super) fn open_in_seek_source_cursor<'a>(
    program: &mut ProgramBuilder,
    table_references: &TableReferences,
    resolver: &Resolver<'_>,
    index: Option<&'a Arc<Index>>,
    source: &InSeekSource,
    key_pos: usize,
) -> Result<InSeekCursor<'a>> {
    match source {
        InSeekSource::LiteralList { values, affinity } => {
            let label_once_end = if values.iter().all(|value| value.is_constant(resolver)) {
                let label_once_end = program.allocate_label();
                program.emit_insn(Insn::Once {
                    target_pc_when_reentered: label_once_end,
                });
                Some(label_once_end)
            } else {
                None
            };
            let collation = index
                .as_ref()
                .and_then(|idx| idx.columns.get(key_pos))
                .map_or(CollationSeq::BINARY, |c| c.collation.clone());
            let ephemeral_index = Arc::new(Index {
                name: Ident::internal(String::new()),
                table_name: String::new(),
                root_page: 0,
                columns: crate::alloc::try_vec![IndexColumn {
                    name: String::new(),
                    order: SortOrder::Asc,
                    nulls_order: None,
                    pos_in_table: 0,
                    collation,
                    explicit_collation: None,
                    default: None,
                    expr: None,
                }]?,
                unique: true,
                ephemeral: true,
                has_rowid: false,
                where_clause: None,
                prefilter: None,
                index_method: None,
                on_conflict: None,
                constraint_name: None,
                bound: None,
            });
            let eph_cursor = program.alloc_cursor_id(CursorType::BTreeIndex(ephemeral_index));
            program.emit_insn(Insn::OpenEphemeral {
                cursor_id: eph_cursor,
                is_table: false,
            });
            let val_reg = program.alloc_register();
            let record_reg = program.alloc_register();
            let affinity_str: CompactString = std::iter::once(affinity.aff_mask()).collect();
            // Each value takes at least three instructions: the value, MakeRecord
            // and IdxInsert.
            program.reserve_insns(values.len() * 3);
            for value in values.iter() {
                translate_expr_no_constant_opt(
                    program,
                    Some(table_references),
                    value,
                    val_reg,
                    resolver,
                    NoConstantOptReason::InListEphemeral,
                )?;
                if let Some(index) = index {
                    encode_seek_keys_for_custom_types(
                        program,
                        table_references,
                        index,
                        val_reg,
                        [Some(value)],
                        key_pos,
                        Some(&affinity_str),
                        resolver,
                    )?;
                }
                program.emit_insn(Insn::MakeRecord {
                    start_reg: to_u32(val_reg),
                    count: 1,
                    dest_reg: to_u32(record_reg),
                    index_name: None,
                    affinity_str: index.is_none().then(|| affinity_str.clone()),
                });
                program.emit_insn(Insn::IdxInsert {
                    cursor_id: eph_cursor,
                    record_reg,
                    unpacked_start: Some(val_reg),
                    unpacked_count: Some(1),
                    flags: IdxInsertFlags::new().no_op_duplicate(),
                });
            }
            if let Some(label_once_end) = label_once_end {
                program.preassign_label_to_next_insn(label_once_end);
            }
            Ok(InSeekCursor {
                id: eph_cursor,
                subquery_index: None,
            })
        }
        InSeekSource::Subquery { cursor_id } => Ok(InSeekCursor {
            id: *cursor_id,
            subquery_index: index.map(|index| (index, key_pos)),
        }),
    }
}

/// Emit the end of the two-level loop for an `IN` search.
pub(super) fn emit_in_seek_end(
    program: &mut ProgramBuilder,
    matching_rows: Option<(CursorID, BranchOffset)>,
    meta: &InSeekMetadata,
) {
    if let Some((index_cursor_id, loop_start)) = matching_rows {
        // An index key can identify more than one row. The inner loop reads all
        // matching rows before the outer loop advances to the next `IN` value.
        program.emit_insn(Insn::Next {
            cursor_id: index_cursor_id,
            pc_if_next: loop_start,
            fullscan: false,
            is_index: false,
        });
    }
    program.preassign_label_to_next_insn(meta.next_val_label);
    if meta.reverse {
        program.emit_insn(Insn::Prev {
            cursor_id: meta.ephemeral_cursor_id,
            pc_if_prev: meta.outer_loop_start,
            fullscan: false,
            is_index: false,
        });
    } else {
        program.emit_insn(Insn::Next {
            cursor_id: meta.ephemeral_cursor_id,
            pc_if_next: meta.outer_loop_start,
            fullscan: false,
            is_index: false,
        });
    }
}
