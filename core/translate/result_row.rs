use crate::turso_assert_eq;
use crate::{
    function::{AccumulatorFunc, AggFunc},
    translate::collate::CollationSeq,
    vdbe::{
        builder::ProgramBuilder,
        insn::{to_u32, AggStepData, IdxInsertFlags, InsertFlags, Insn},
        BranchOffset,
    },
    Result,
};
use compact_str::CompactString;

use crate::ast;

use super::{
    emitter::{LimitCtx, Resolver},
    expr::{
        expr_type::{type_of, TypeEnv},
        translate_expr, translate_expr_no_constant_opt, NoConstantOptReason,
    },
    expr_context::ExprContext,
    plan::{
        Distinctness, QueryDestination, RecursiveCteQueue, ResultSetColumn, SelectPlan,
        TableReferences,
    },
};

/// Emits the bytecode for:
/// - all result columns
/// - result row (or if a subquery, yields to the parent query)
/// - limit
#[expect(clippy::too_many_arguments)]
pub(super) fn emit_select_result(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    plan: &SelectPlan,
    label_on_limit_reached: Option<BranchOffset>,
    offset_jump_to: Option<BranchOffset>,
    reg_nonagg_emit_once_flag: Option<usize>,
    reg_offset: Option<usize>,
    reg_result_cols_start: usize,
    limit_ctx: Option<LimitCtx>,
) -> Result<()> {
    let label_after_row = program.allocate_label();
    if let Distinctness::DistinctOnRowsInOrder { keys, registers } = &plan.distinctness {
        let registers = registers
            .as_ref()
            .expect("DISTINCT ON registers are allocated before the rows are read");
        let mut key_collations = Vec::with_capacity(keys.len());
        for (i, key) in keys.iter().enumerate() {
            translate_expr(
                program,
                Some(&plan.table_references),
                key,
                registers.reg_key_start + i,
                resolver,
            )?;
            key_collations.push(
                ExprContext::new(Some(&plan.table_references), resolver).expr_collation(key)?,
            );
        }
        registers.emit_skip_unless_first_row_of_group(program, key_collations, label_after_row);
    }

    let has_distinct = matches!(plan.distinctness, Distinctness::Distinct { .. });
    if !has_distinct {
        if let (Some(jump_to), Some(_)) = (offset_jump_to, label_on_limit_reached) {
            emit_offset(program, jump_to, reg_offset);
        }
    }

    let start_reg = reg_result_cols_start;

    // For compound selects (UNION, UNION ALL, etc.), multiple subselects may share the same
    // result column registers. If constants are moved to the init section, they can be
    // overwritten by subsequent subselects before being used.
    //
    // We conservatively disable constant optimization for EphemeralIndex, CoroutineYield,
    // and EphemeralTable destinations because these are used in compound select contexts
    // and CTE materialization. This is slightly over-broad (e.g., simple INSERT INTO ...
    // SELECT with no UNION doesn't need this), but we lack context here to distinguish
    // compound vs non-compound cases.
    let disable_constant_opt = matches!(
        plan.query_destination,
        QueryDestination::EphemeralIndex { .. }
            | QueryDestination::CoroutineYield { .. }
            | QueryDestination::EphemeralTable { .. }
            | QueryDestination::RecursiveCteQueue { .. }
    );

    // The binder makes each EXISTS result column NULL unless it holds a window
    // call. SQLite codes no column for SRT_Exists, so do not code these NULLs.
    // A DISTINCT key reads every column register, so it keeps them.
    let skip_null_columns = !has_distinct
        && matches!(
            plan.query_destination,
            QueryDestination::ExistsSubqueryResult { .. }
        );
    for (i, rc) in plan.result_columns.iter().enumerate().filter(|(_, rc)| {
        if skip_null_columns && matches!(rc.expr, ast::Expr::Literal(ast::Literal::Null)) {
            return false;
        }
        // For aggregate queries, we handle columns differently; example: select id, first_name, sum(age) from users limit 1;
        // 1. Columns with aggregates (e.g., sum(age)) are computed in each iteration of aggregation
        // 2. Non-aggregate columns (e.g., id, first_name) are only computed once in the first iteration
        // This filter ensures we only emit expressions for non aggregate columns once,
        // preserving previously calculated values while updating aggregate results
        // For all other queries where reg_nonagg_emit_once_flag is none we do nothing.
        reg_nonagg_emit_once_flag.is_some() && rc.contains_aggregates
            || reg_nonagg_emit_once_flag.is_none()
    }) {
        let reg = start_reg + i;
        if disable_constant_opt {
            translate_expr_no_constant_opt(
                program,
                Some(&plan.table_references),
                &rc.expr,
                reg,
                resolver,
                NoConstantOptReason::RegisterReuse,
            )?;
        } else {
            translate_expr(
                program,
                Some(&plan.table_references),
                &rc.expr,
                reg,
                resolver,
            )?;
        }
    }

    // Handle SELECT DISTINCT deduplication
    if let Distinctness::Distinct { ctx, .. } = &plan.distinctness {
        let distinct_ctx = ctx.as_ref().expect("distinct context must exist");
        let num_regs = plan.result_columns.len();
        distinct_ctx.emit_deduplication_insns(program, num_regs, start_reg);
    }

    if has_distinct {
        if let (Some(jump_to), Some(_)) = (offset_jump_to, label_on_limit_reached) {
            emit_offset(program, jump_to, reg_offset);
        }
    }

    emit_result_row_and_limit(program, plan, start_reg, limit_ctx, label_on_limit_reached)?;
    program.preassign_label_to_next_insn(label_after_row);
    Ok(())
}

/// Emits bytecode to send column values to a destination.
/// This is the core "emit to destination" logic shared by both regular SELECT emission
/// and compound SELECT (UNION/INTERSECT/EXCEPT) final output.
///
/// Parameters:
/// - `start_reg`: First register containing column values
/// - `num_columns`: Number of columns to emit
/// - `destination`: Where to send the columns (ResultRow, EphemeralIndex, etc.)
pub(super) fn emit_columns_to_destination(
    program: &mut ProgramBuilder,
    destination: &QueryDestination,
    start_reg: usize,
    num_columns: usize,
) -> Result<()> {
    match destination {
        QueryDestination::ResultRows => {
            program.emit_insn(Insn::ResultRow {
                start_reg,
                count: num_columns,
            });
        }
        QueryDestination::EphemeralIndex {
            cursor_id: index_cursor_id,
            index: dedupe_index,
            affinity_str,
            is_delete,
        } => {
            if *is_delete {
                program.emit_insn(Insn::IdxDelete {
                    start_reg,
                    num_regs: num_columns,
                    cursor_id: *index_cursor_id,
                    raise_error_if_no_matching_entry: false,
                });
            } else {
                let record_reg = program.alloc_register();

                // For ephemeral indexes, we may need to:
                // 1. Reorder columns if index key order differs from result order (seek indexes)
                // 2. Append a unique rowid to allow duplicate key values (has_rowid indexes)
                let (record_start, record_count) =
                    if dedupe_index.ephemeral && dedupe_index.columns.len() == num_columns {
                        // Check if reordering is needed (any pos_in_table != idx_pos)
                        let needs_reorder = dedupe_index
                            .columns
                            .iter()
                            .enumerate()
                            .any(|(idx_pos, col)| col.pos_in_table != idx_pos);

                        if needs_reorder {
                            // Reorder columns to match index key order
                            let extra_for_rowid = if dedupe_index.has_rowid { 1 } else { 0 };
                            let reordered_start =
                                program.alloc_registers(num_columns + extra_for_rowid);

                            for (idx_pos, idx_col) in dedupe_index.columns.iter().enumerate() {
                                program.emit_insn(Insn::Copy {
                                    src_reg: start_reg + idx_col.pos_in_table,
                                    dst_reg: reordered_start + idx_pos,
                                    extra_amount: 0,
                                });
                            }

                            if dedupe_index.has_rowid {
                                program.emit_insn(Insn::Sequence {
                                    cursor_id: *index_cursor_id,
                                    target_reg: reordered_start + num_columns,
                                });
                            }

                            (reordered_start, num_columns + extra_for_rowid)
                        } else if dedupe_index.has_rowid {
                            // No reordering needed, but need to append rowid
                            let new_start = program.alloc_registers(num_columns + 1);
                            program.emit_insn(Insn::Copy {
                                src_reg: start_reg,
                                dst_reg: new_start,
                                extra_amount: num_columns - 1,
                            });
                            program.emit_insn(Insn::Sequence {
                                cursor_id: *index_cursor_id,
                                target_reg: new_start + num_columns,
                            });
                            (new_start, num_columns + 1)
                        } else {
                            // No reordering or rowid needed - use registers directly
                            (start_reg, num_columns)
                        }
                    } else {
                        (start_reg, num_columns)
                    };

                program.emit_insn(Insn::MakeRecord {
                    start_reg: to_u32(record_start),
                    count: to_u32(record_count),
                    dest_reg: to_u32(record_reg),
                    index_name: Some(dedupe_index.name.as_str().into()),
                    affinity_str: affinity_str
                        .as_ref()
                        .map(|s| CompactString::from(s.as_str())),
                });
                program.emit_insn(Insn::IdxInsert {
                    cursor_id: *index_cursor_id,
                    record_reg,
                    unpacked_start: None,
                    unpacked_count: None,
                    flags: IdxInsertFlags::new().no_op_duplicate(),
                });
            }
        }
        QueryDestination::EphemeralTable {
            cursor_id: table_cursor_id,
            table,
            rowid_mode,
            subtype_columns,
        } => {
            // Prevent constant hoisting so that each row's constants are evaluated inline.
            // This is critical for UNION ALL where each arm should insert its own values.
            program.constant_span_end_all();
            let record_reg = program.alloc_register();
            match rowid_mode {
                super::plan::EphemeralRowidMode::FromResultColumns { skip_null_key } => {
                    let key_reg = start_reg + (num_columns - 1);
                    let skip_row = skip_null_key.then(|| {
                        // No target row matches a NULL rowid.
                        let skip_row = program.allocate_label();
                        program.emit_insn(Insn::IsNull {
                            reg: key_reg,
                            target_pc: skip_row,
                        });
                        skip_row
                    });
                    // For single-column case (RowidOnly materialization), we still need to
                    // create a record containing the rowid so it can be read back later.
                    if num_columns == 1 {
                        program.emit_insn(Insn::MakeRecord {
                            start_reg: to_u32(start_reg),
                            count: to_u32(1),
                            dest_reg: to_u32(record_reg),
                            index_name: Some(table.name.compact_key()),
                            affinity_str: None,
                        });
                    } else if num_columns > 1 {
                        program.emit_insn(Insn::MakeRecord {
                            start_reg: to_u32(start_reg),
                            count: to_u32(num_columns - 1),
                            dest_reg: to_u32(record_reg),
                            index_name: Some(table.name.compact_key()),
                            affinity_str: None,
                        });
                    }
                    program.emit_insn(Insn::Insert {
                        cursor: *table_cursor_id,
                        key_reg,
                        record_reg,
                        flag: InsertFlags::new()
                            .require_seek()
                            .is_ephemeral_table_insert(),
                        table_name: table.name.compact_key(),
                    });
                    if let Some(skip_row) = skip_row {
                        program.preassign_label_to_next_insn(skip_row);
                    }
                }
                super::plan::EphemeralRowidMode::Auto => {
                    for (offset, &col_idx) in subtype_columns.iter().enumerate() {
                        program.emit_insn(Insn::GetSubtype {
                            src_reg: start_reg + col_idx,
                            dest_reg: start_reg + num_columns + offset,
                        });
                    }

                    let total_columns = num_columns + subtype_columns.len();

                    if total_columns > 0 {
                        program.emit_insn(Insn::MakeRecord {
                            start_reg: to_u32(start_reg),
                            count: to_u32(total_columns),
                            dest_reg: to_u32(record_reg),
                            index_name: Some(table.name.compact_key()),
                            affinity_str: None,
                        });
                    }
                    let rowid_reg = program.alloc_register();
                    program.emit_insn(Insn::NewRowid {
                        cursor: *table_cursor_id,
                        rowid_reg,
                        prev_largest_reg: 0,
                    });
                    program.emit_insn(Insn::Insert {
                        cursor: *table_cursor_id,
                        key_reg: rowid_reg,
                        record_reg,
                        flag: InsertFlags::new().is_ephemeral_table_insert(),
                        table_name: table.name.compact_key(),
                    });
                }
            }
        }
        QueryDestination::RecursiveCteQueue {
            cursor_id,
            queue,
            seen_rows,
        } => {
            let seen_row = seen_rows.as_ref().map(|(cursor_id, index)| {
                let skip_seen_row = program.allocate_label();
                // Build the probe record once and reuse it for the insert,
                // and for the queue insert when the queue is a rowid table.
                // The failed Found leaves the cursor at the insertion point
                // (both run the same eq-only GE seek), so the insert can skip
                // its own descent via USE_SEEK, as SQLite does.
                let record_reg = program.alloc_register();
                program.emit_insn(Insn::MakeRecord {
                    start_reg: to_u32(start_reg),
                    count: to_u32(num_columns),
                    dest_reg: to_u32(record_reg),
                    index_name: Some(index.name.as_str().into()),
                    affinity_str: None,
                });
                program.emit_insn(Insn::Found {
                    cursor_id: *cursor_id,
                    target_pc: skip_seen_row,
                    record_reg,
                    num_regs: 0,
                });
                program.emit_insn(Insn::IdxInsert {
                    cursor_id: *cursor_id,
                    record_reg,
                    unpacked_start: Some(start_reg),
                    unpacked_count: Some(to_u32(num_columns)),
                    flags: IdxInsertFlags::new().no_op_duplicate().use_seek(true),
                });
                (skip_seen_row, record_reg)
            });

            match queue {
                RecursiveCteQueue::Fifo { table } => {
                    let record_reg = match seen_row {
                        Some((_, record_reg)) => record_reg,
                        None => {
                            let record_reg = program.alloc_register();
                            program.emit_insn(Insn::MakeRecord {
                                start_reg: to_u32(start_reg),
                                count: to_u32(num_columns),
                                dest_reg: to_u32(record_reg),
                                index_name: Some(table.name.compact_key()),
                                affinity_str: None,
                            });
                            record_reg
                        }
                    };
                    let rowid_reg = program.alloc_register();
                    program.emit_insn(Insn::NewRowid {
                        cursor: *cursor_id,
                        rowid_reg,
                        prev_largest_reg: 0,
                    });
                    program.emit_insn(Insn::Insert {
                        cursor: *cursor_id,
                        key_reg: rowid_reg,
                        record_reg,
                        flag: InsertFlags::new().is_ephemeral_table_insert(),
                        table_name: table.name.compact_key(),
                    });
                }
                RecursiveCteQueue::Ordered { index, sort_keys } => {
                    let sort_key_column_count = sort_keys
                        .iter()
                        .map(|key| 1 + usize::from(key.nulls_override.is_some()))
                        .sum::<usize>();
                    let queue_row_start_reg =
                        program.alloc_registers(sort_key_column_count + 1 + num_columns);
                    let mut queue_key_reg = queue_row_start_reg;
                    for key in sort_keys {
                        if let Some(nulls) = key.nulls_override {
                            let nulls_last = matches!(nulls, ast::NullsOrder::Last);
                            let null_rank_ready = program.allocate_label();
                            program.emit_insn(Insn::Integer {
                                value: i64::from(nulls_last),
                                dest: queue_key_reg,
                            });
                            program.emit_insn(Insn::IsNull {
                                reg: start_reg + key.result_column_index,
                                target_pc: null_rank_ready,
                            });
                            program.emit_insn(Insn::Integer {
                                value: i64::from(!nulls_last),
                                dest: queue_key_reg,
                            });
                            program.preassign_label_to_next_insn(null_rank_ready);
                            queue_key_reg += 1;
                        }
                        program.emit_insn(Insn::Copy {
                            src_reg: start_reg + key.result_column_index,
                            dst_reg: queue_key_reg,
                            extra_amount: 0,
                        });
                        queue_key_reg += 1;
                    }
                    program.emit_insn(Insn::Sequence {
                        cursor_id: *cursor_id,
                        target_reg: queue_row_start_reg + sort_key_column_count,
                    });
                    program.emit_insn(Insn::Copy {
                        src_reg: start_reg,
                        dst_reg: queue_row_start_reg + sort_key_column_count + 1,
                        extra_amount: num_columns - 1,
                    });
                    let record_reg = program.alloc_register();
                    program.emit_insn(Insn::MakeRecord {
                        start_reg: to_u32(queue_row_start_reg),
                        count: to_u32(sort_key_column_count + 1 + num_columns),
                        dest_reg: to_u32(record_reg),
                        index_name: Some(index.name.as_str().into()),
                        affinity_str: None,
                    });
                    program.emit_insn(Insn::IdxInsert {
                        cursor_id: *cursor_id,
                        record_reg,
                        unpacked_start: None,
                        unpacked_count: None,
                        flags: IdxInsertFlags::new().no_op_duplicate(),
                    });
                }
            }

            if let Some((skip_seen_row, _)) = seen_row {
                program.preassign_label_to_next_insn(skip_seen_row);
            }
        }
        QueryDestination::CoroutineYield { yield_reg, .. } => {
            program.emit_insn(Insn::Yield {
                yield_reg: *yield_reg,
                end_offset: BranchOffset::Offset(0),
                subtype_clear_start_reg: start_reg,
                subtype_clear_count: num_columns,
            });
        }
        QueryDestination::ExistsSubqueryResult { result_reg } => {
            program.emit_insn(Insn::Integer {
                value: 1,
                dest: *result_reg,
            });
        }
        QueryDestination::RowValueSubqueryResult {
            result_reg_start,
            num_regs,
            row_count_reg,
        } => {
            turso_assert_eq!(
                num_columns,
                *num_regs,
                "Row value subqueries should have the same number of result columns as the number of registers"
            );
            if let Some(row_count_reg) = *row_count_reg {
                let first_row = program.allocate_label();
                let counted = program.allocate_label();
                program.emit_insn(Insn::IfNot {
                    reg: row_count_reg,
                    target_pc: first_row,
                    jump_if_null: false,
                });
                program.emit_insn(Insn::Null {
                    dest: row_count_reg,
                    dest_end: None,
                });
                program.emit_insn(Insn::Goto { target_pc: counted });
                program.preassign_label_to_next_insn(first_row);
                program.emit_insn(Insn::Integer {
                    value: 1,
                    dest: row_count_reg,
                });
                program.preassign_label_to_next_insn(counted);
            }
            program.emit_insn(Insn::Copy {
                src_reg: start_reg,
                dst_reg: *result_reg_start,
                extra_amount: num_regs - 1,
            });
        }
        QueryDestination::ArraySubqueryResult {
            result_reg,
            aggregate,
        } => {
            turso_assert_eq!(num_columns, 1, "an ARRAY subquery has one column");
            program.emit_insn(Insn::AggStep {
                data: Box::new(AggStepData {
                    acc_reg: *result_reg,
                    col: start_reg,
                    delimiter: 0,
                    func: AccumulatorFunc::Agg(AggFunc::Dialect(aggregate.clone())),
                    collation: CollationSeq::BINARY,
                    minmax_keeps_best_reg: None,
                }),
            });
        }
        QueryDestination::RowSet { rowset_reg } => {
            turso_assert_eq!(
                num_columns,
                1,
                "RowSet should only have one result column (rowid)"
            );
            program.emit_insn(Insn::RowSetAdd {
                rowset_reg: *rowset_reg,
                value_reg: start_reg,
            });
        }
        QueryDestination::Unset => unreachable!("Unset query destination should not be reached"),
    }
    Ok(())
}

/// Emits the bytecode for:
/// - result row (or if a subquery, yields to the parent query)
/// - limit
pub(super) fn emit_result_row_and_limit(
    program: &mut ProgramBuilder,
    plan: &SelectPlan,
    result_columns_start_reg: usize,
    limit_ctx: Option<LimitCtx>,
    label_on_limit_reached: Option<BranchOffset>,
) -> Result<()> {
    emit_columns_to_destination(
        program,
        &plan.query_destination,
        result_columns_start_reg,
        plan.result_columns.len(),
    )?;

    if plan.limit.is_some() {
        if label_on_limit_reached.is_none() {
            return Ok(());
        }
        let limit_ctx = limit_ctx.expect("limit_ctx must be Some if plan.limit is Some");

        program.emit_insn(Insn::DecrJumpZero {
            reg: limit_ctx.reg_limit,
            target_pc: label_on_limit_reached.unwrap(),
        });
    }
    Ok(())
}

pub(super) fn emit_offset(
    program: &mut ProgramBuilder,
    jump_to: BranchOffset,
    reg_offset: Option<usize>,
) {
    let Some(reg_offset) = &reg_offset else {
        return;
    };
    program.emit_insn(Insn::IfPos {
        reg: *reg_offset,
        target_pc: jump_to,
        decrement_by: 1,
    });
}

/// How each result column is shown to the client when it is an array: arrays are stored as record
/// blobs, and ResultRow writes them as text with the OUTPUT of the element type. A column that is not
/// an array has None. The SELECTs of a compound query give one type to each column together, so a
/// column is an array when any of them says so, as a NULL in one of them does not.
pub(super) fn array_decode_for_results(
    branches: &[&[ResultSetColumn]],
    table_references: &TableReferences,
    resolver: &Resolver,
) -> Vec<Option<Option<crate::types::TextOutput>>> {
    let env = TypeEnv::new(Some(table_references), resolver);
    let width = branches.first().map_or(0, |columns| columns.len());
    let decode_of = |column: usize| {
        branches.iter().find_map(|columns| {
            let rc = columns.get(column)?;
            let ty = rc
                .values_type
                .as_deref()
                .cloned()
                .unwrap_or_else(|| type_of(&rc.expr, &env));
            ty.is_array().then(|| ty.element_output(resolver.schema()))
        })
    };
    // Most results have no array column. They get an empty list, which needs
    // no allocation.
    let Some(first_array) = (0..width).find(|&column| decode_of(column).is_some()) else {
        return Vec::new();
    };
    let mut decode = vec![None; first_array];
    decode.extend((first_array..width).map(decode_of));
    decode
}
