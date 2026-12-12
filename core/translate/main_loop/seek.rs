use super::*;
use crate::ast::{self, NullsOrder};
use crate::schema::Column;
use crate::translate::expr::bound_to_table;
use crate::translate::expr::expr_type::{column_type, type_of, ExprType, TypeEnv};
use crate::translate::expr_context::TableMetadata;
use crate::translate::plan::{self, BitSet};
use crate::vdbe::insn::NullMatchingMask;
use compact_str::CompactString;

fn index_seek_affinities(seek_def: &SeekDef, seek_key: &SeekKey, count: usize) -> CompactString {
    // Apply the constraint's resolved comparison affinity to the seek key,
    // not the indexed column's affinity.
    seek_def
        .iter(seek_key)
        .take(count)
        .zip(seek_def.iter_affinity(seek_key))
        .map(|(key_component, aff)| match key_component {
            SeekKeyComponent::Expr(expr) if aff.expr_needs_no_affinity_change(expr) => {
                affinity::SQLITE_AFF_BLOB
            }
            _ => aff.aff_mask(),
        })
        .collect()
}

/// Converts the seek keys in `start_reg..` to the values the index holds.
/// `keys` are the keys' expressions, or None for a key that is not one, such
/// as a value read from a subquery. `in_list_affinity` is the comparison
/// affinity of an IN list's values, which a key gets before it is encoded.
#[expect(clippy::too_many_arguments)]
pub(super) fn encode_seek_keys_for_custom_types<'e>(
    program: &mut ProgramBuilder,
    tables: &TableReferences,
    seek_index: &Arc<Index>,
    start_reg: usize,
    keys: impl IntoIterator<Item = Option<&'e ast::Expr>>,
    idx_col_offset: usize,
    in_list_affinity: Option<&str>,
    resolver: &Resolver<'_>,
) -> crate::Result<()> {
    // An automatic index names the base table, which an alias can hide.
    let joined_tables = tables.joined_tables();
    let joined_table = joined_tables
        .iter()
        .find(|t| t.identifier == seek_index.table_name)
        .or_else(|| {
            joined_tables
                .iter()
                .find(|t| t.table.legacy_name() == seek_index.table_name)
        })
        .ok_or_else(|| {
            crate::LimboError::InternalError(format!(
                "seek index {} is on table {}, which is not in the query",
                seek_index.name.as_str(),
                seek_index.table_name
            ))
        })?;
    let table = &joined_table.table;
    for (i, key) in keys.into_iter().enumerate() {
        let idx_col_pos = idx_col_offset + i;
        if idx_col_pos >= seek_index.columns.len() {
            break;
        }
        let idx_col = &seek_index.columns[idx_col_pos];
        let reg = start_reg + i;
        // A scan reads a string literal or parameter compared with a value of
        // a custom type as a value of the type, so the key is converted as the
        // scan converts it. A column holds the stored value; an expression
        // column holds the expression's value, which is the value as read.
        let read_as = match key {
            Some(key) => {
                crate::translate::expr::read_untyped_operand_as(key, resolver.schema(), || {
                    index_column_value_type(joined_table, tables, seek_index, idx_col_pos, resolver)
                })?
            }
            None => None,
        };
        if let Some(resolved) = read_as {
            crate::translate::expr::emit_untyped_operand_store(program, &resolved, reg, resolver)?;
            continue;
        }
        if let Some(affinities) = in_list_affinity {
            // ENCODE gets the value the scan compares: `1.0` with INTEGER
            // affinity is `1`, which boolean accepts.
            program.emit_insn(Insn::Affinity {
                start_reg: reg,
                count: std::num::NonZeroUsize::MIN,
                affinities: CompactString::from(affinities),
            });
        }
        // An expression column holds the expression's value, not a column's.
        if idx_col.expression().is_some() {
            continue;
        }
        let table_col = index_table_column(table, idx_col)?;
        let Some(resolved) = resolver
            .schema()
            .resolve_type(&table_col.ty_str, table.is_strict())?
        else {
            continue;
        };
        // A scan compares the key with the decoded column value. When DECODE
        // returns the stored value unchanged, the key is compared as it is,
        // so the seek must not encode it either.
        if resolved.reads_stored_values_unchanged()
            || resolved.chain.iter().all(|td| td.encode().is_none())
        {
            continue;
        }
        // The index holds encoded values, so the key is encoded too. COERCE
        // does not run: the column's limits apply to what it stores, not to
        // what it is compared with. `n = 3.504` on a numeric(10,2) column
        // matches no row instead of matching 3.50.
        // An array index holds arrays whose elements are encoded. A text key
        // such as '{1,2}' is parsed into an array first, as when it is stored.
        if table_col.is_array() {
            crate::translate::expr::emit_array_leaf_loop(
                program,
                reg,
                crate::translate::expr::ArrayInput::TextIfArray,
                |program, leaf_reg| emit_seek_key_encode(program, &resolved, leaf_reg, resolver),
            )?;
        } else {
            emit_seek_key_encode(program, &resolved, reg, resolver)?;
        }
    }
    Ok(())
}

/// The type of the values the index column holds, as a scan reads them.
fn index_column_value_type(
    table: &JoinedTable,
    tables: &TableReferences,
    index: &Index,
    pos: usize,
    resolver: &Resolver<'_>,
) -> crate::Result<ExprType> {
    match index.bound_key_expr(pos) {
        Some(expr) => {
            let expr = bound_to_table(expr, table.internal_id);
            Ok(type_of(&expr, &TypeEnv::new(Some(tables), resolver)))
        }
        None => Ok(column_type(
            index_table_column(&table.table, &index.columns[pos])?,
            table.table.is_strict(),
            resolver.schema(),
        )),
    }
}

fn index_table_column<'a>(table: &'a Table, idx_col: &IndexColumn) -> crate::Result<&'a Column> {
    table.columns().get(idx_col.pos_in_table).ok_or_else(|| {
        crate::LimboError::InternalError(format!(
            "index column {} is not a column of table {}",
            idx_col.pos_in_table,
            table.legacy_name()
        ))
    })
}

/// Emits the ENCODE of each of `chain`'s types on the key in `reg`. NULL is
/// left as it is.
fn emit_seek_key_encode(
    program: &mut ProgramBuilder,
    resolved: &crate::schema::ResolvedType,
    reg: usize,
    resolver: &Resolver<'_>,
) -> crate::Result<()> {
    let skip_label = program.allocate_label();
    program.emit_insn(Insn::IsNull {
        reg,
        target_pc: skip_label,
    });
    crate::translate::expr::emit_encode_for_comparison(
        program,
        &resolved.chain,
        resolved.storage_class()?,
        reg,
        resolver,
    )?;
    program.preassign_label_to_next_insn(skip_label);
    Ok(())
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
struct InValuesSkip {
    /// The cursor of the IN values.
    cursor_id: CursorID,
    /// The position of the IN column in the key.
    key_pos: usize,
    /// The label that seeks with the current value.
    next_value: BranchOffset,
    /// The label to go to when no value is left.
    values_end: BranchOffset,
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
            in_values_skip: None,
        }
    }

    /// Emit the start bound and position the cursor at the first candidate row.
    fn emit_start_bound(&mut self, use_bloom_filter: bool) -> Result<Option<InSeekMetadata>> {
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
                        });
                    } else {
                        self.program.emit_insn(Insn::Last {
                            cursor_id: self.seek_cursor_id,
                            pc_if_empty: self.loop_end,
                        });
                    }
                }
            }
            return Ok(None);
        }

        // Keep the prefix fixed while the loop reads the IN values. A prefix
        // expression such as last_insert_rowid() can change between probes.
        let num_regs = self.seek_def.size(&self.seek_def.start);
        let in_key = self.seek_def.in_key_component();
        let fixed_count = in_key.map_or(num_regs, |(pos, _)| pos);
        for (i, key) in self
            .seek_def
            .iter(&self.seek_def.start)
            .take(fixed_count)
            .enumerate()
        {
            let reg = self.start_reg + i;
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
                    // A skipping IN seek uses SeekGE without the equality
                    // NULL check. Even non-NULL operands can produce NULL,
                    // for example when multiplying zero by infinity.
                    let nonnull = if in_key.is_some() {
                        plan::is_non_null_literal(expr)
                    } else {
                        expr.is_nonnull(
                            &TableMetadata::new(Some(self.tables)),
                            &TypeEnv::new(Some(self.tables), &self.t_ctx.resolver),
                        )
                    };
                    if !nonnull && !self.seek_def.is_null_matching_key_component(i) {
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
        // Which key components match NULL rather than comparing with `=`; the
        // seek and the bloom-filter probe keep their "NULL key cannot match"
        // shortcut for the rest.
        let mut null_matching_bits = BitSet::default();
        for i in 0..num_regs {
            // ENCODE can turn even a string literal into NULL. In that
            // case an IS prefix must still find NULL keys.
            let matches_null = if in_key.is_some() {
                matches!(self.seek_def.prefix[i].eq, Some((ast::Operator::Is, ..)))
            } else {
                self.seek_def.is_null_matching_key_component(i)
            };
            if matches_null {
                null_matching_bits.set(i)?;
            }
        }
        let null_matching_mask = NullMatchingMask::from(null_matching_bits);

        let mut in_values = None;
        if let Some(idx) = self.seek_index {
            let keys = self
                .seek_def
                .iter(&self.seek_def.start)
                .take(fixed_count)
                .map(|key| match key {
                    SeekKeyComponent::Expr(expr) => Some(expr),
                    SeekKeyComponent::Null => None,
                    SeekKeyComponent::None => {
                        unreachable!("None component is not possible in iterator")
                    }
                });
            let before_encode = self.program.offset();
            encode_seek_keys_for_custom_types(
                self.program,
                self.tables,
                idx,
                self.start_reg,
                keys,
                0,
                None,
                &self.t_ctx.resolver,
            )?;
            let encoded = self.program.offset() != before_encode;
            let affinities =
                index_seek_affinities(self.seek_def, &self.seek_def.start, fixed_count);
            if affinities.chars().any(|c| c != affinity::SQLITE_AFF_BLOB) {
                self.program.emit_insn(Insn::Affinity {
                    start_reg: self.start_reg,
                    count: std::num::NonZeroUsize::new(fixed_count).unwrap(),
                    affinities,
                });
            }
            if let Some((pos, source)) = in_key {
                turso_assert!(
                    pos + 1 == num_regs && pos + 1 == self.seek_def.size(&self.seek_def.end),
                    "the IN column must end both seek bounds"
                );
                if encoded {
                    for (i, component) in self.seek_def.prefix[..pos].iter().enumerate() {
                        if matches!(component.eq, Some((ast::Operator::Equals, ..))) {
                            self.program.emit_insn(Insn::IsNull {
                                reg: self.start_reg + i,
                                target_pc: self.loop_end,
                            });
                        }
                    }
                }
                // A missing prefix can save the whole cost of building a large
                // list. Avoid the extra probe on short lists or inside joins.
                // Expressions and custom type encoders can raise errors even
                // when the prefix has no rows.
                const MIN_LIST_FOR_PREFIX_PROBE: usize = 32;
                let probe_prefix = match source {
                    InSeekSource::LiteralList { values, .. } => {
                        pos > 0
                            && values.len() >= MIN_LIST_FOR_PREFIX_PROBE
                            && self.tables.joined_tables().len() == 1
                            && self.tables.outer_query_refs().is_empty()
                            && self.t_ctx.resolver.schema().type_registry().is_empty()
                            && values.iter().all(|expr| {
                                matches!(expr, ast::Expr::Literal(_) | ast::Expr::Parameter(_))
                            })
                    }
                    InSeekSource::Subquery { .. } => false,
                };
                if probe_prefix {
                    self.program.emit_insn(Insn::SeekGE {
                        is_index: true,
                        cursor_id: self.seek_cursor_id,
                        start_reg: self.start_reg,
                        num_regs: pos,
                        target_pc: self.loop_end,
                        eq_only: true,
                        null_matching_mask: null_matching_mask.clone(),
                    });
                    self.program.emit_insn(Insn::IdxGT {
                        cursor_id: self.seek_cursor_id,
                        start_reg: self.start_reg,
                        num_regs: pos,
                        target_pc: self.loop_end,
                    });
                }
                let reverse = (self.seek_def.iter_dir == IterationDirection::Backwards)
                    != (idx.columns[pos].order == SortOrder::Desc);
                let meta = emit_in_values_loop_start(
                    self.program,
                    self.tables,
                    &self.t_ctx.resolver,
                    Some(idx),
                    source,
                    pos,
                    reverse,
                    self.loop_end,
                )?;
                // Only literal values have the same encoding and sort order
                // as an ascending index column.
                if matches!(source, InSeekSource::LiteralList { .. })
                    && idx.columns[pos].order == SortOrder::Asc
                    && self.seek_def.iter_dir == IterationDirection::Forwards
                {
                    self.in_values_skip = Some(InValuesSkip {
                        cursor_id: meta.ephemeral_cursor_id,
                        key_pos: pos,
                        next_value: meta.outer_loop_start,
                        values_end: self.loop_end,
                    });
                }
                // A NULL prefix ends the search. A NULL list value or a
                // failed equality probe only advances the value cursor.
                self.loop_end = meta.next_val_label;
                emit_in_seek_key(
                    self.program,
                    self.tables,
                    &self.t_ctx.resolver,
                    Some(idx),
                    source,
                    meta.ephemeral_cursor_id,
                    self.loop_end,
                    self.start_reg + pos,
                    pos,
                )?;
                in_values = Some(meta);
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
            }),
            SeekOp::GT => self.program.emit_insn(Insn::SeekGT {
                is_index: self.is_index,
                cursor_id: self.seek_cursor_id,
                start_reg: self.start_reg,
                num_regs,
                target_pc: self.loop_end,
            }),
            SeekOp::LE { eq_only } => self.program.emit_insn(Insn::SeekLE {
                is_index: self.is_index,
                cursor_id: self.seek_cursor_id,
                start_reg: self.start_reg,
                num_regs,
                target_pc: seek_end,
                eq_only: eq_only && eq_only_allowed,
                null_matching_mask,
            }),
            SeekOp::LT => self.program.emit_insn(Insn::SeekLT {
                is_index: self.is_index,
                cursor_id: self.seek_cursor_id,
                start_reg: self.start_reg,
                num_regs,
                target_pc: self.loop_end,
            }),
        };

        Ok(in_values)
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
                if let Some(idx) = self.seek_index {
                    encode_seek_keys_for_custom_types(
                        self.program,
                        self.tables,
                        idx,
                        last_reg,
                        [Some(expr)],
                        self.seek_def.prefix.len(),
                        None,
                        &self.t_ctx.resolver,
                    )?;
                    let affinities =
                        index_seek_affinities(self.seek_def, &self.seek_def.end, num_regs);
                    if affinities.chars().any(|c| c != affinity::SQLITE_AFF_BLOB) {
                        self.program.emit_insn(Insn::Affinity {
                            start_reg: self.start_reg,
                            count: std::num::NonZeroUsize::new(num_regs).unwrap(),
                            affinities,
                        });
                    }
                }
                if !expr.is_nonnull(
                    &TableMetadata::new(Some(self.tables)),
                    &TypeEnv::new(Some(self.tables), &self.t_ctx.resolver),
                ) {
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
            end_target = self.emit_in_values_skip(&skip, loop_start);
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

        match (self.is_index, self.seek_def.end.op) {
            (true, SeekOp::GE { .. }) => self.program.emit_insn(Insn::IdxGE {
                cursor_id: self.seek_cursor_id,
                start_reg: self.start_reg,
                num_regs,
                target_pc: end_target,
            }),
            (true, SeekOp::GT) => self.program.emit_insn(Insn::IdxGT {
                cursor_id: self.seek_cursor_id,
                start_reg: self.start_reg,
                num_regs,
                target_pc: end_target,
            }),
            (true, SeekOp::LE { .. }) => self.program.emit_insn(Insn::IdxLE {
                cursor_id: self.seek_cursor_id,
                start_reg: self.start_reg,
                num_regs,
                target_pc: end_target,
            }),
            (true, SeekOp::LT) => self.program.emit_insn(Insn::IdxLT {
                cursor_id: self.seek_cursor_id,
                start_reg: self.start_reg,
                num_regs,
                target_pc: end_target,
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

    /// Emit the code that skips the IN values that cannot match, out of the
    /// way of the loop, and return its label. The cursor is on the row after
    /// the key.
    fn emit_in_values_skip(
        &mut self,
        skip: &InValuesSkip,
        loop_start: BranchOffset,
    ) -> BranchOffset {
        let skip_label = self.program.allocate_label();
        self.program.emit_insn(Insn::Goto {
            target_pc: loop_start,
        });
        self.program.preassign_label_to_next_insn(skip_label);
        // The row has other values in the key columns before the IN column.
        if skip.key_pos > 0 {
            self.program.emit_insn(Insn::IdxGT {
                cursor_id: self.seek_cursor_id,
                start_reg: self.start_reg,
                num_regs: skip.key_pos,
                target_pc: skip.values_end,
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
        });
        self.program.emit_insn(Insn::Goto {
            target_pc: skip.next_value,
        });
        skip_label
    }

    pub(super) fn emit(
        mut self,
        loop_start: BranchOffset,
        use_bloom_filter: bool,
    ) -> Result<Option<InSeekMetadata>> {
        let in_values = self.emit_start_bound(use_bloom_filter)?;
        self.emit_termination(loop_start)?;
        Ok(in_values)
    }
}
