use super::*;
use crate::translate::main_loop::{
    conditions::{place_terms, LoopConditionEmitter},
    hash::HashProbeSetupEmitter,
};
use crate::translate::{
    code::{deferred_seek, Code, OpenCode, Rows},
    main_loop::close::AutoIndexBuild,
    plan::{self, SubqueryEvalPhase},
    subquery::{materialized_from_clause_subquery_storage, MaterializedFromClauseSubqueryStorage},
};
use turso_macros::vdbe;

/// Load the materialized subquery columns that the parent query uses.
///
/// SQLite reads these columns where expressions use them, so it never reads an
/// unused column. A materialized nested join can also omit unused columns.
fn emit_materialized_subquery_result_columns(
    program: &mut ProgramBuilder,
    from_clause_subquery: &crate::schema::FromClauseSubquery,
    used_columns: &crate::translate::plan::ColumnUsedMask,
    cursor_id: CursorID,
    index: Option<&Index>,
) {
    let Some(start_reg) = from_clause_subquery.result_columns_start_reg else {
        return;
    };

    let index_to_table = index.map(|index| {
        let mut source_cols = vec![None; from_clause_subquery.columns.len()];
        for (source_col, idx_col) in index.columns.iter().enumerate() {
            source_cols[idx_col.pos_in_table] = Some(source_col);
        }
        source_cols
    });

    for col_idx in used_columns.iter() {
        let source_col = index_to_table
            .as_ref()
            .map(|source_cols| {
                source_cols[col_idx]
                    .expect("direct materialized subquery index must cover every result column")
            })
            .unwrap_or(col_idx);
        program.emit_insn(Insn::Column {
            cursor_id,
            column: source_col,
            dest: start_reg + col_idx,
            default: None,
        });
    }
}

/// Opens the main loop for each table in the join order, emitting instructions to initialize
/// cursors and perform index seeks as necessary.
pub(crate) struct OpenLoop;

impl OpenLoop {
    #[expect(clippy::too_many_arguments)]
    pub(in crate::translate) fn emit(
        program: &mut ProgramBuilder,
        t_ctx: &mut TranslateCtx,
        table_references: &TableReferences,
        join_order: &[JoinOrderMember],
        predicates: &[WhereTerm],
        temp_cursor_id: Option<CursorID>,
        mode: OperationMode,
        subqueries: &mut [NonFromClauseSubquery],
    ) -> Result<()> {
        // Only a hash join reads the ids of the tables in the join order, so
        // the set is made at the first hash join.
        let mut live_table_ids: Option<HashSet<_>> = None;
        // Each loop emits the terms of its own place, so the place of each
        // term is found once for all the loops.
        let placements = place_terms(
            predicates,
            join_order,
            subqueries,
            table_references,
            &t_ctx.resolver,
        );
        for (join_index, join) in join_order.iter().enumerate() {
            let joined_table_index = join.original_idx;
            let table = &table_references.joined_tables()[joined_table_index];
            let LoopLabels {
                loop_start,
                loop_end,
                next,
            } = *t_ctx
                .labels_main_loop
                .get(joined_table_index)
                .expect("table has no loop labels");

            // For chained anti-joins (e.g. NOT EXISTS t2 AND NOT EXISTS t3),
            // when anti-join N exhausts without a match, execution should continue
            // to anti-join N+1's open_loop (not jump to the body). Resolve the
            // previous anti-join's label_body to the current program offset.
            if join_index > 0 {
                let prev_table_idx = join_order[join_index - 1].original_idx;
                let prev_is_anti = table_references.joined_tables()[prev_table_idx]
                    .join_info
                    .as_ref()
                    .is_some_and(|ji| ji.is_anti());
                if prev_is_anti {
                    if let Some(prev_sa_meta) = t_ctx.meta_semi_anti_joins[prev_table_idx].as_ref()
                    {
                        program.preassign_label_to_next_insn(prev_sa_meta.label_body);
                    }
                }
            }

            // Each OUTER JOIN has a "match flag" that is initially set to false,
            // and is set to true when a match is found for the OUTER JOIN.
            // This is used to determine whether to emit actual columns or NULLs for the columns of the right table.
            if let Some(join_info) = table.join_info.as_ref() {
                if join_info.keeps_left_rows() {
                    let lj_meta = t_ctx.meta_left_joins[joined_table_index].as_ref().unwrap();
                    program.emit_insn(Insn::Integer {
                        value: 0,
                        dest: lj_meta.reg_match_flag,
                    });
                }
            }

            let (table_cursor_id, index_cursor_id) =
                table.resolve_cursors(program, mode.clone())?;

            match &table.op {
                Operation::HashJoin(hash_join_op) => {
                    let live_table_ids = live_table_ids.get_or_insert_with(|| {
                        join_order.iter().map(|member| member.table_id).collect()
                    });
                    HashProbeSetupEmitter::new(
                        program,
                        t_ctx,
                        table_references,
                        subqueries,
                        predicates,
                        hash_join_op,
                        &mode,
                        table_cursor_id.expect("Probe table must have a cursor"),
                        loop_start,
                        loop_end,
                        next,
                        live_table_ids,
                    )
                    .emit()?;
                }
                operation => emit_table_read_start(
                    program,
                    t_ctx,
                    table_references,
                    table,
                    operation,
                    joined_table_index,
                    TableReadCursors {
                        table_cursor_id,
                        index_cursor_id,
                        temp_cursor_id,
                    },
                    LoopLabels {
                        loop_start,
                        loop_end,
                        next,
                    },
                )?,
            }

            let condition_fail_target =
                if let Some(right_join) = t_ctx.meta_right_joins[joined_table_index].as_ref() {
                    right_join.return_label
                } else if let Operation::HashJoin(ref hj) = table.op {
                    t_ctx
                        .hash_table_contexts
                        .get(&hj.build_table_idx)
                        .map(|ctx| ctx.labels.next)
                        .expect("should have hash context for build table")
                } else {
                    next
                };
            let scans_unmatched_hash_rows = matches!(table.op, Operation::HashJoin(ref hj) if
                hj.join_type.keeps_unmatched_build_rows());

            if let Some(row_filter) = &table.row_filter {
                emit_row_filter(
                    program,
                    t_ctx,
                    table_references,
                    table,
                    row_filter,
                    condition_fail_target,
                )?;
            }

            // Emit OUTER JOIN conditions (must run before setting match flags).
            LoopConditionEmitter::new(
                program,
                t_ctx,
                &placements,
                join_index,
                condition_fail_target,
                true,
                subqueries,
            )
            .emit()?;

            // Record the right row after its ON terms pass. Later WHERE terms
            // must not change whether this row matched the join.
            if let Some(right_join) = t_ctx.meta_right_joins[joined_table_index].as_ref() {
                let table_cursor_id = table_cursor_id
                    .expect("a RIGHT or FULL JOIN must keep its right table cursor open");
                emit_right_join_match(program, right_join, table_cursor_id);
            }

            // Set the LEFT JOIN match flag. Skip outer hash join probes - they use
            // HashMarkMatched / check_outer instead.
            if let Some(join_info) = table.join_info.as_ref() {
                if join_info.keeps_left_rows() && !scans_unmatched_hash_rows {
                    let lj_meta = t_ctx.meta_left_joins[joined_table_index].as_ref().unwrap();
                    program.preassign_label_to_next_insn(lj_meta.label_match_flag_set_true);
                    program.emit_insn(Insn::Integer {
                        value: 1,
                        dest: lj_meta.reg_match_flag,
                    });
                }
            }

            // Outer hash joins: mark the build entry as matched.
            if let Operation::HashJoin(ref hj) = table.op {
                if matches!(
                    hj.join_type,
                    HashJoinType::LeftOuter | HashJoinType::FullOuter
                ) {
                    let build_table = &table_references.joined_tables()[hj.build_table_idx];
                    let hash_table_id: usize = build_table.internal_id.into();
                    program.emit_insn(Insn::HashMarkMatched { hash_table_id });

                    // FULL OUTER: also set the probe-side match flag.
                    if matches!(hj.join_type, HashJoinType::FullOuter) {
                        let probe_idx = hj.probe_table_idx;
                        if let Some(lj_meta) = t_ctx.meta_left_joins[probe_idx].as_ref() {
                            program.preassign_label_to_next_insn(lj_meta.label_match_flag_set_true);
                            program.emit_insn(Insn::Integer {
                                value: 1,
                                dest: lj_meta.reg_match_flag,
                            });
                        }
                    }
                }
            }

            // Normal loop execution enters the row body inline. The unmatched
            // right-row scan enters the same body with Gosub.
            if let Some(right_join) = t_ctx.meta_right_joins[joined_table_index].as_ref() {
                program.emit_insn(Insn::BeginSubrtn {
                    dest: right_join.return_reg,
                    dest_end: None,
                });
                program.preassign_label_to_next_insn(right_join.body_label);
            }

            // Emit non-OUTER JOIN conditions.
            let from_outer_join = false;
            LoopConditionEmitter::new(
                program,
                t_ctx,
                &placements,
                join_index,
                condition_fail_target,
                from_outer_join,
                subqueries,
            )
            .emit()?;

            // ANTI-JOIN: all conditions passed means a match was found.
            // Skip the outer row by jumping to the outer loop's Next.
            // label_body is resolved later in emit_loop, right before the body is emitted.
            if let Some(join_info) = table.join_info.as_ref() {
                if join_info.is_anti() {
                    if let Operation::HashJoin(hj) = &table.op {
                        if hj.join_type != HashJoinType::LeftAnti {
                            unreachable!("anti hash join must use left anti semantics");
                        }
                        let build_table = &table_references.joined_tables()[hj.build_table_idx];
                        let hash_table_id: usize = build_table.internal_id.into();
                        program.emit_insn(Insn::HashMarkMatched { hash_table_id });
                        program.emit_insn(Insn::Goto {
                            target_pc: condition_fail_target,
                        });
                    } else {
                        let sa_meta = t_ctx.meta_semi_anti_joins[joined_table_index]
                            .as_ref()
                            .expect("anti-join must have SemiAntiJoinMetadata");
                        program.emit_insn(Insn::Goto {
                            target_pc: sa_meta.label_next_outer,
                        });
                    }
                }
            }

            // Unmatched build rows use this subroutine to enter later loops.
            if let Operation::HashJoin(ref hj) = table.op {
                if hj.join_type.keeps_unmatched_build_rows() {
                    let return_reg = program.alloc_register();
                    let gosub_label = program.allocate_label();
                    let return_label = program.allocate_label();
                    let skip_label = program.allocate_label();

                    program.emit_insn(Insn::Gosub {
                        target_pc: gosub_label,
                        return_reg,
                    });
                    program.emit_insn(Insn::Goto {
                        target_pc: skip_label,
                    });
                    // Subroutine body starts here (inner loops follow)
                    program.preassign_label_to_next_insn(gosub_label);

                    if let Some(hash_ctx) = t_ctx.hash_table_contexts.get_mut(&hj.build_table_idx) {
                        hash_ctx.inner_loop_gosub_reg = Some(return_reg);
                        hash_ctx.labels.inner_loop_gosub = Some(gosub_label);
                        hash_ctx.labels.inner_loop_return = Some(return_label);
                        hash_ctx.labels.inner_loop_skip = Some(skip_label);
                    }
                }
            }
        }

        if subqueries.iter().any(|s| {
            !s.has_been_evaluated() && matches!(s.eval_phase, SubqueryEvalPhase::BeforeLoop)
        }) {
            crate::bail_parse_error!(
                "all before-loop subqueries should have already been emitted, but found {} unevaluated subqueries",
                subqueries
                    .iter()
                    .filter(|s| {
                        !s.has_been_evaluated()
                            && matches!(s.eval_phase, SubqueryEvalPhase::BeforeLoop)
                    })
                    .count()
            );
        }

        Ok(())
    }
}

/// Skips the row the loop just read unless it passes the table's row-level
/// security filter. The filter is checked before every other condition of
/// the loop, so no expression of the statement sees a row that fails it.
pub(super) fn emit_row_filter(
    program: &mut ProgramBuilder,
    t_ctx: &TranslateCtx,
    table_references: &TableReferences,
    table: &JoinedTable,
    row_filter: &Expr,
    condition_fail_target: BranchOffset,
) -> Result<()> {
    // Hash joins and multi-index scans read rows outside this loop, and the
    // optimizer does not choose them for a table with a filter.
    turso_assert!(
        matches!(
            table.op,
            Operation::Scan(_) | Operation::Search(_) | Operation::IndexMethodQuery(_)
        ),
        "a table with a row-level security filter is read by a loop that checks it"
    );
    let passed = program.allocate_label();
    translate_condition_expr(
        program,
        table_references,
        row_filter,
        ConditionMetadata {
            jump_if_condition_is_true: false,
            jump_target_when_true: passed,
            jump_target_when_false: condition_fail_target,
            jump_target_when_null: condition_fail_target,
        },
        &t_ctx.resolver,
    )?;
    program.preassign_label_to_next_insn(passed);
    Ok(())
}

/// The cursors one table read uses.
#[derive(Clone, Copy)]
pub(super) struct TableReadCursors {
    pub(super) table_cursor_id: Option<CursorID>,
    pub(super) index_cursor_id: Option<CursorID>,
    /// A cursor that replaces the table or index cursor for the loop, such as
    /// the prebuilt copy that an UPDATE scans.
    pub(super) temp_cursor_id: Option<CursorID>,
}

/// Start reading one table with `operation`: move to the first row, or jump
/// to `loop_end` when there is none.
///
/// The main loop and the unmatched-row pass of a RIGHT or FULL JOIN both use
/// this, so the two reads of a table emit the same code. A hash join starts
/// its reads in [HashProbeSetupEmitter] instead.
#[expect(clippy::too_many_arguments)]
pub(super) fn emit_table_read_start(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    table_references: &TableReferences,
    table: &JoinedTable,
    operation: &Operation,
    joined_table_index: usize,
    cursors: TableReadCursors,
    labels: LoopLabels,
) -> Result<()> {
    let TableReadCursors {
        table_cursor_id,
        index_cursor_id,
        temp_cursor_id,
    } = cursors;
    let LoopLabels {
        loop_start,
        loop_end,
        next,
    } = labels;
    match operation {
        Operation::Scan(scan) => {
            match (scan, &table.table) {
                (Scan::BTreeTable { iter_dir, .. }, Table::BTree(_)) => {
                    let iteration_cursor_id = temp_cursor_id.unwrap_or_else(|| {
                        index_cursor_id.unwrap_or_else(|| {
                            table_cursor_id
                                .expect("Either ephemeral or index or table cursor must be opened")
                        })
                    });
                    let backwards = *iter_dir == IterationDirection::Backwards;
                    // An unconstrained scan is a full scan no matter
                    // what it steps: the table, a covering index, or
                    // the prebuilt ephemeral copy an UPDATE scans.
                    // SQLite tags any WHERE loop without a constraint;
                    // constrained loops go through Operation::Search.
                    let rows = iteration_cursor_id
                        .scan()
                        .rev_if(backwards)
                        .full()
                        .labeled(loop_start, next, loop_end);
                    let index_and_table = index_cursor_id.zip(table_cursor_id);
                    let code = vdbe! {
                        for _row in rows {
                            if let Some((index_cursor_id, table_cursor_id)) = index_and_table {
                                deferred_seek(index_cursor_id, table_cursor_id);
                            }
                            yield;
                        }
                    };
                    return open_table_read(program, t_ctx, joined_table_index, code);
                }
                (
                    Scan::VirtualTable {
                        idx_num,
                        idx_str,
                        constraints,
                    },
                    Table::Virtual(_),
                ) => {
                    emit_virtual_table_scan_start(
                        program,
                        table_references,
                        &t_ctx.resolver,
                        table_cursor_id.expect("Virtual tables do not support covering indexes"),
                        *idx_num,
                        idx_str.as_deref(),
                        constraints,
                        loop_start,
                        loop_end,
                    )?;
                }
                (Scan::Subquery { iter_dir }, Table::FromClauseSubquery(from_clause_subquery)) => {
                    match from_clause_subquery.plan.select_query_destination() {
                        Some(QueryDestination::CoroutineYield {
                            yield_reg,
                            coroutine_implementation_start,
                        }) => {
                            turso_assert_eq!(
                                *iter_dir,
                                IterationDirection::Forwards,
                                "coroutine-backed subqueries cannot scan backwards"
                            );
                            // Coroutine-based subquery execution
                            // In case the subquery is an inner loop, it needs to be reinitialized on each iteration of the outer loop.
                            program.emit_insn(Insn::InitCoroutine {
                                yield_reg: *yield_reg,
                                jump_on_definition: BranchOffset::Offset(0),
                                start_offset: *coroutine_implementation_start,
                            });
                            program.preassign_label_to_next_insn(loop_start);
                            // A subquery within the main loop of a parent query has no cursor, so instead of advancing the cursor,
                            // it emits a Yield which jumps back to the main loop of the subquery itself to retrieve the next row.
                            // When the subquery coroutine completes, this instruction jumps to the label at the top of the termination_label_stack,
                            // which in this case is the end of the Yield-Goto loop in the parent query.
                            program.emit_insn(Insn::Yield {
                                yield_reg: *yield_reg,
                                end_offset: loop_end,
                                subtype_clear_start_reg: 0,
                                subtype_clear_count: 0,
                            });
                        }
                        Some(QueryDestination::EphemeralTable { cursor_id, .. }) => {
                            // Materialized CTE - scan the ephemeral table with Rewind/Next
                            let backwards = *iter_dir == IterationDirection::Backwards;
                            let rows = cursor_id
                                .scan()
                                .rev_if(backwards)
                                .labeled(loop_start, next, loop_end);
                            let code = vdbe! {
                                for _row in rows {
                                    yield;
                                }
                            };
                            open_table_read(program, t_ctx, joined_table_index, code)?;
                            emit_materialized_subquery_result_columns(
                                program,
                                from_clause_subquery,
                                &table.col_used_mask,
                                *cursor_id,
                                None,
                            );
                        }
                        _ => {
                            unreachable!("Subquery table with unexpected query destination")
                        }
                    }
                    emit_subquery_is_on_a_row(program, table);
                }
                (Scan::RecursiveCteInput, Table::RecursiveCteInput(_)) => {
                    program.preassign_label_to_next_insn(loop_start);
                }
                _ => unreachable!(
                    "{:?} scan cannot be used with {:?} table",
                    scan, table.table
                ),
            }
            if let Some(table_cursor_id) = table_cursor_id {
                if let Some(index_cursor_id) = index_cursor_id {
                    program.emit_deferred_seek(index_cursor_id, table_cursor_id);
                }
            }
        }
        Operation::Search(search) => {
            let materialized_subquery_storage = match (&table.table, search) {
                (
                    Table::FromClauseSubquery(from_clause_subquery),
                    Search::Seek {
                        index: Some(index), ..
                    },
                ) if index.ephemeral => {
                    materialized_from_clause_subquery_storage(from_clause_subquery)
                }
                _ => None,
            };

            // Open the loop for the index search.
            // Rowid equality point lookups are handled with a SeekRowid instruction which does not loop, since it is a single row lookup.
            match search {
                Search::RowidEq { cmp_expr } => {
                    assert!(
                        !matches!(table.table, Table::FromClauseSubquery(_)),
                        "Subqueries do not support rowid seeks"
                    );
                    let src_reg = program.alloc_register();
                    translate_expr(
                        program,
                        Some(table_references),
                        cmp_expr,
                        src_reg,
                        &t_ctx.resolver,
                    )?;
                    program.emit_insn(Insn::SeekRowid {
                        cursor_id: table_cursor_id
                            .expect("Search::RowidEq requires a table cursor"),
                        src_reg,
                        target_pc: next,
                    });
                }
                Search::Seek {
                    index, seek_def, ..
                } => {
                    // Otherwise, it's an index/rowid scan, i.e. first a seek is performed and then a scan until the comparison expression is not satisfied anymore.
                    let mut bloom_filter = false;
                    if let Some(index) = index {
                        if index.ephemeral
                            && !matches!(
                                materialized_subquery_storage,
                                Some(MaterializedFromClauseSubqueryStorage::DirectIndex)
                            )
                        {
                            // Build auxiliary ephemeral indexes lazily from the row source,
                            // whether it is a base table or a table-backed materialized subquery.
                            let table_has_rowid = if let Table::BTree(btree) = &table.table {
                                btree.has_rowid
                            } else {
                                matches!(&table.table, Table::FromClauseSubquery(_))
                            };
                            let num_seek_keys = seek_def.size(&seek_def.start);
                            let table_columns = if let Table::BTree(btree) = &table.table {
                                Some(btree.columns())
                            } else {
                                None
                            };
                            let AutoIndexResult {
                                use_bloom_filter, ..
                            } = emit_autoindex(
                                program,
                                AutoIndexBuild {
                                    index,
                                    table_cursor_id: table_cursor_id.expect(
                                        "an ephemeral index must have a source table cursor",
                                    ),
                                    index_cursor_id: index_cursor_id
                                        .expect("an ephemeral index must have an index cursor"),
                                    table_has_rowid,
                                    num_seek_keys,
                                    seek_def,
                                    affinity_str: plan::synthesized_seek_affinity_str(
                                        index, seek_def,
                                    )
                                    .as_ref(),
                                    table_columns,
                                    table_ref_id: table.internal_id,
                                    table_references,
                                    resolver: &t_ctx.resolver,
                                },
                            )?;
                            bloom_filter = use_bloom_filter;
                        }
                    }

                    let seek_cursor_id = if materialized_subquery_storage.is_some() {
                        index_cursor_id.expect("materialized subquery must have index cursor")
                    } else {
                        temp_cursor_id.unwrap_or_else(|| {
                            index_cursor_id.unwrap_or_else(|| {
                                table_cursor_id.expect(
                                    "Either ephemeral or index or table cursor must be opened",
                                )
                            })
                        })
                    };

                    // A key with an IN column runs the seek once for each IN
                    // value. A seek that finds no row goes to the next value.
                    let in_values = seek_def
                        .in_key_component()
                        .map(|(key_pos, source)| {
                            emit_in_values_loop_start(
                                program,
                                table_references,
                                &t_ctx.resolver,
                                index.as_ref(),
                                source,
                                key_pos,
                                loop_end,
                            )
                        })
                        .transpose()?;
                    let seek_loop_end = in_values
                        .as_ref()
                        .map_or(loop_end, |meta| meta.next_val_label);
                    let in_values_cursor_id =
                        in_values.as_ref().map(|meta| meta.ephemeral_cursor_id);
                    // A seek on an IN key that misses stops on the first row
                    // after the key. The IN values before the value in that
                    // row cannot match, so the loop skips them. This is
                    // possible only when the IN column is the last column of
                    // the key, and when the loop reads the values in the
                    // order of the scan. The values must be a literal list,
                    // because the values of a subquery are not encoded and
                    // sorted as the index sorts them.
                    let in_values_skip = match (seek_def.in_key_component(), in_values.as_ref()) {
                        (Some((key_pos, InSeekSource::LiteralList { .. })), Some(meta))
                            if index.as_ref().is_some_and(|index| {
                                index.columns[key_pos].order == SortOrder::Asc
                            }) && seek_def.iter_dir == IterationDirection::Forwards
                                && key_pos + 1 == seek_def.prefix.len()
                                && matches!(
                                    seek_def.start.last_component,
                                    SeekKeyComponent::None
                                )
                                && matches!(
                                    seek_def.end.last_component,
                                    SeekKeyComponent::None
                                ) =>
                        {
                            Some(InValuesSkip {
                                cursor_id: meta.ephemeral_cursor_id,
                                key_pos,
                                next_value: meta.outer_loop_start,
                                values_end: loop_end,
                            })
                        }
                        _ => None,
                    };
                    // With IN values, the end of the loop over the rows of
                    // one value is not the end of the read: the step to
                    // the next value is after it.
                    let rows_end = if in_values.is_some() {
                        program.allocate_label()
                    } else {
                        loop_end
                    };
                    let backwards = seek_def.iter_dir == IterationDirection::Backwards;
                    t_ctx.meta_in_seeks[joined_table_index] = in_values;

                    let max_registers = seek_def
                        .size(&seek_def.start)
                        .max(seek_def.size(&seek_def.end));
                    let start_reg = program.alloc_registers(max_registers);
                    let mut seek_emitter = SeekEmitter::new(
                        program,
                        table_references,
                        seek_def,
                        t_ctx,
                        seek_cursor_id,
                        start_reg,
                        seek_loop_end,
                        index.as_ref(),
                    );
                    if let Some(cursor_id) = in_values_cursor_id {
                        seek_emitter = seek_emitter.with_in_values(cursor_id);
                    }
                    if let Some(skip) = in_values_skip {
                        seek_emitter = seek_emitter.with_in_values_skip(skip);
                    }
                    // The seek moved the cursor to the first row of the
                    // key, so the loop starts on that row.
                    let rows = seek_cursor_id
                        .scan()
                        .rev_if(backwards)
                        .positioned()
                        .labeled(loop_start, next, rows_end);
                    let open = seek_emitter.emit(loop_start, bloom_filter, |program| {
                        let code = vdbe! {
                            for _row in rows {
                                yield;
                            }
                        };
                        code.open(program)
                    })?;
                    keep_open_table_read(t_ctx, joined_table_index, open);

                    if let Some(materialized_subquery_storage) = materialized_subquery_storage {
                        let index_cursor_id = index_cursor_id
                            .expect("materialized subquery seek requires index cursor");
                        let Table::FromClauseSubquery(from_clause_subquery) = &table.table else {
                            unreachable!("materialized subquery seek requires subquery")
                        };
                        match materialized_subquery_storage {
                            MaterializedFromClauseSubqueryStorage::TableBacked => {
                                let table_cursor_id = table_cursor_id
                                    .expect("materialized subquery must have table cursor");
                                program.emit_deferred_seek(index_cursor_id, table_cursor_id);
                                emit_materialized_subquery_result_columns(
                                    program,
                                    from_clause_subquery,
                                    &table.col_used_mask,
                                    table_cursor_id,
                                    None,
                                );
                                emit_subquery_is_on_a_row(program, table);
                            }
                            // Expressions read direct index columns when they need them.
                            // Copying all columns here would only write unused registers.
                            MaterializedFromClauseSubqueryStorage::DirectIndex => {}
                        }
                    } else {
                        // Only emit DeferredSeek for non-subquery tables
                        if let Some(index_cursor_id) = index_cursor_id {
                            if let Some(table_cursor_id) = table_cursor_id {
                                // Don't do a btree table seek until it's actually necessary to read from the table.
                                program.emit_deferred_seek(index_cursor_id, table_cursor_id);
                            }
                        }
                    }
                }
                Search::InSeek { index, source } => {
                    let meta = emit_in_seek_start(
                        program,
                        table_references,
                        &t_ctx.resolver,
                        index.as_ref(),
                        source,
                        table_cursor_id,
                        index_cursor_id,
                        loop_start,
                        loop_end,
                    )?;
                    t_ctx.meta_in_seeks[joined_table_index] = Some(meta);
                }
            }
        }
        Operation::IndexMethodQuery(query) => {
            let start_reg = program.alloc_registers(query.arguments.len() + 1);
            program.emit_int(query.pattern_idx as i64, start_reg);
            for i in 0..query.arguments.len() {
                translate_expr(
                    program,
                    Some(table_references),
                    &query.arguments[i],
                    start_reg + 1 + i,
                    &t_ctx.resolver,
                )?;
            }
            program.emit_insn(Insn::IndexMethodQuery {
                db: crate::MAIN_DB_ID,
                cursor_id: index_cursor_id.expect("IndexMethod requires a index cursor"),
                start_reg,
                count_reg: query.arguments.len() + 1,
                pc_if_empty: loop_end,
            });
            // The query moved the cursor to its first row.
            let rows = index_cursor_id
                .expect("IndexMethod requires a index cursor")
                .scan()
                .positioned()
                .labeled(loop_start, next, loop_end);
            let index_and_table = index_cursor_id.zip(table_cursor_id);
            let code = vdbe! {
                for _row in rows {
                    if let Some((index_cursor_id, table_cursor_id)) = index_and_table {
                        deferred_seek(index_cursor_id, table_cursor_id);
                    }
                    yield;
                }
            };
            open_table_read(program, t_ctx, joined_table_index, code)?;
        }
        Operation::MultiIndexScan(multi_idx_op) => {
            let open = emit_multi_index_scan_loop(
                program,
                t_ctx,
                table,
                table_references,
                multi_idx_op,
                labels,
            )?;
            keep_open_table_read(t_ctx, joined_table_index, open);
        }
        Operation::HashJoin(_) => {
            unreachable!("a hash join starts its reads in HashProbeSetupEmitter")
        }
    }
    Ok(())
}

/// Emits `code`, the loop over the rows of the table at `table_index`, up to
/// its `yield`. [emit_table_read_advance] emits the rest of the loop after
/// the code for each row.
fn open_table_read(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    table_index: usize,
    code: Code<'static>,
) -> Result<()> {
    let open = code.open(program)?;
    keep_open_table_read(t_ctx, table_index, open);
    Ok(())
}

/// Keeps the open loop over the rows of the table at `table_index` for
/// [emit_table_read_advance].
fn keep_open_table_read(t_ctx: &mut TranslateCtx, table_index: usize, open: OpenCode<'static>) {
    turso_assert!(
        t_ctx
            .open_table_reads
            .iter()
            .all(|(open_table_index, _)| *open_table_index != table_index),
        "a table has one open read at a time"
    );
    t_ctx.open_table_reads.push((table_index, open));
}

/// Records that the loop of the FROM subquery `table` is on a row, when an expression reads the
/// row as one value.
fn emit_subquery_is_on_a_row(program: &mut ProgramBuilder, table: &JoinedTable) {
    if let Some(row_register) = program.subquery_row_register(table.internal_id) {
        program.emit_insn(Insn::Integer {
            value: 1,
            dest: row_register,
        });
    }
}

/// Record one matched right-side row in the exact set and its bloom filter.
///
/// The exact `Found` check avoids duplicate index inserts when several left rows
/// match the same right row. The bloom filter only speeds up the later scan.
fn emit_right_join_match(
    program: &mut ProgramBuilder,
    right_join: &RightJoinMetadata,
    table_cursor_id: CursorID,
) {
    emit_right_join_key(program, right_join, table_cursor_id, None);
    let key_len = right_join.key_len();
    let already_recorded = program.allocate_label();
    program.emit_insn(Insn::Found {
        cursor_id: right_join.matched_rows_cursor_id,
        target_pc: already_recorded,
        record_reg: right_join.key_start_reg,
        num_regs: key_len,
    });
    let record_reg = program.alloc_register();
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(right_join.key_start_reg),
        count: to_u32(key_len),
        dest_reg: to_u32(record_reg),
        index_name: None,
        affinity_str: None,
    });
    program.emit_insn(Insn::IdxInsert {
        cursor_id: right_join.matched_rows_cursor_id,
        record_reg,
        unpacked_start: Some(right_join.key_start_reg),
        unpacked_count: Some(to_u32(key_len)),
        flags: IdxInsertFlags::new(),
    });
    program.emit_insn(Insn::FilterAdd {
        cursor_id: right_join.matched_rows_cursor_id,
        key_reg: right_join.key_start_reg,
        num_keys: key_len,
    });
    program.preassign_label_to_next_insn(already_recorded);
}

/// Read the current right-side row's key into the shared match-key registers.
///
/// SQLite uses the rowid as the identity of a matched right row, or the
/// primary key for a WITHOUT ROWID table. A recursive pseudo-row has a NULL
/// rowid and still follows the same exact-set lookup.
pub(super) fn emit_right_join_key(
    program: &mut ProgramBuilder,
    right_join: &RightJoinMetadata,
    table_cursor_id: CursorID,
    index_cursor_id: Option<CursorID>,
) {
    if let Some(primary_key_columns) = &right_join.primary_key_columns {
        turso_assert!(
            index_cursor_id.is_none(),
            "a WITHOUT ROWID table has no secondary index to drive its loop"
        );
        for (key_position, &column_position) in primary_key_columns.iter().enumerate() {
            program.emit_column_or_rowid(
                table_cursor_id,
                column_position,
                right_join.key_start_reg + key_position,
            );
        }
    } else if let Some(index_cursor_id) = index_cursor_id {
        // The index drives this loop, so its rowid identifies the current row.
        // The table cursor does not move until `DeferredSeek` runs.
        program.emit_insn(Insn::IdxRowId {
            cursor_id: index_cursor_id,
            dest: right_join.key_start_reg,
        });
    } else {
        program.emit_insn(Insn::RowId {
            cursor_id: table_cursor_id,
            dest: right_join.key_start_reg,
        });
    }
}

/// Emit the `VFilter` that starts a virtual-table loop.
///
/// The main loop and the unmatched-right read must use the argument order
/// that `best_index` selected.
#[expect(clippy::too_many_arguments)]
fn emit_virtual_table_scan_start(
    program: &mut ProgramBuilder,
    table_references: &TableReferences,
    resolver: &Resolver<'_>,
    table_cursor_id: CursorID,
    idx_num: i32,
    idx_str: Option<&str>,
    constraints: &[Expr],
    loop_start: BranchOffset,
    loop_end: BranchOffset,
) -> Result<()> {
    let start_reg = program.alloc_registers(constraints.len());
    for (argument_index, expr) in constraints.iter().enumerate() {
        translate_expr(
            program,
            Some(table_references),
            expr,
            start_reg + argument_index,
            resolver,
        )?;
    }

    let idx_str = idx_str.map(|value| {
        let register = program.alloc_register();
        program.emit_insn(Insn::String8 {
            dest: register,
            value: value.to_owned(),
        });
        register
    });
    program.emit_insn(Insn::VFilter {
        cursor_id: table_cursor_id,
        arg_count: constraints.len(),
        args_reg: start_reg,
        idx_str,
        idx_num: idx_num as usize,
        pc_if_empty: loop_end,
    });
    program.preassign_label_to_next_insn(loop_start);
    Ok(())
}
