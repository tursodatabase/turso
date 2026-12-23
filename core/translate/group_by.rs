use crate::alloc::TursoIteratorExt;
use crate::ast::{self, SortOrder};
use crate::translate::expr_context::ExprContext;

use super::{
    emitter::TranslateCtx,
    expr::{translate_condition_expr, translate_expr, ConditionMetadata},
    plan::{Distinctness, GroupBy, SelectPlan, SubqueryEvalPhase, SubqueryOrigin},
    result_row::emit_select_result,
};
use crate::translate::{
    aggregation::{
        emit_aggregate_final, emit_aggregate_step, AggArgumentSource, BareColumnRowCheck,
    },
    expression_index::selected_expression_index,
    order_by::EmitOrderBy,
    plan::{Aggregate, NonFromClauseSubquery},
    subquery::emit_non_from_clause_subqueries_for_phase,
};
use crate::translate::{
    emitter::Resolver,
    expr::{walk_expr, WalkControl},
    optimizer::Optimizable,
};
use crate::{
    emit_explain,
    schema::PseudoCursorType,
    translate::collate::CollationSeq,
    util::exprs_are_equivalent,
    vdbe::{
        builder::{CursorType, ProgramBuilder},
        insn::{Insn, SorterOpenData},
        BranchOffset,
    },
    Result,
};
use crate::{translate::plan::ResultSetColumn, types::KeyInfo};

/// Labels needed for various jumps in GROUP BY handling.
#[derive(Debug)]
struct GroupByLabels {
    /// Label for the subroutine that clears the accumulator registers (temporary storage for per-group aggregate calculations)
    label_subrtn_acc_clear: BranchOffset,
    /// Label for the subroutine that outputs the current group's data
    label_subrtn_acc_output: BranchOffset,
    /// Label for the instruction that sets the accumulator indicator to true (indicating data exists in the accumulator for the current group)
    label_acc_indicator_set_flag_true: BranchOffset,
    /// Label for the instruction that jumps to the end of the grouping process without emitting a row
    label_group_by_end_without_emitting_row: BranchOffset,
    /// Label for the instruction that jumps to the end of the grouping process
    label_agg_final: BranchOffset,
    /// Label for the instruction that jumps to the end of the grouping process
    label_group_by_end: BranchOffset,
    /// Label for the instruction that jumps to the start of the loop that processed sorted data for GROUP BY.
    /// Not relevant for cases where the data is already sorted.
    label_sort_loop_start: BranchOffset,
    /// Label for the instruction that jumps to the end of the loop that processed sorted data for GROUP BY.
    /// Not relevant for cases where the data is already sorted.
    label_sort_loop_end: BranchOffset,
    /// Label for the instruction that jumps to the start of the aggregation step
    label_grouping_agg_step: BranchOffset,
}

/// Registers allocated for GROUP BY operations.
#[derive(Debug)]
pub(crate) struct GroupByRegisters {
    pub(super) reg_group_by_source_cols_start: usize,
    /// Register holding the return offset for the accumulator clear subroutine
    reg_subrtn_acc_clear_return_offset: usize,
    /// Register holding a flag to abort the grouping process if necessary
    reg_abort_flag: usize,
    /// Register holding the start of the non aggregate query members (all columns except aggregate arguments)
    reg_non_aggregate_exprs_acc: usize,
    /// Register holding the return offset for the accumulator output subroutine
    reg_subrtn_acc_output_return_offset: usize,
    /// Register holding a flag to indicate if data exists in the accumulator for the current group
    reg_data_in_acc_flag: usize,
    /// Starting index of the register(s) that hold the comparison result between the current row and the previous row
    /// The comparison result is used to determine if the current row belongs to the same group as the previous row
    /// Each group by expression has a corresponding register
    reg_group_exprs_cmp: usize,
}

// Metadata for handling GROUP BY operations
#[derive(Debug)]
pub struct GroupByMetadata {
    // Source of rows for the GROUP BY operation - either a sorter or the main loop itself, incase the rows are already sorted in GROUP BY required order
    pub(super) row_source: GroupByRowSource,
    labels: GroupByLabels,
    pub registers: GroupByRegisters,
}

pub(super) struct EmitGroupBy;
impl EmitGroupBy {
    /// Initialize resources needed for GROUP BY processing
    #[turso_macros::spec(requires:
        // The sorter key zips the GROUP BY terms with these orders.
        group_by.sort_order.len() == group_by.exprs.len()
            && group_by.nulls_order.len() == group_by.exprs.len()
    )]
    pub(super) fn init<'a>(
        program: &mut ProgramBuilder,
        t_ctx: &mut TranslateCtx<'a>,
        group_by: &'a GroupBy,
        plan: &SelectPlan,
        result_columns: &'a [ResultSetColumn],
        order_by: &'a [(
            Box<ast::Expr>,
            ast::SortOrder,
            Option<crate::ast::NullsOrder>,
        )],
    ) -> Result<()> {
        collect_non_aggregate_expressions(
            &mut t_ctx.non_aggregate_expressions,
            group_by,
            plan,
            result_columns,
            order_by,
        )?;

        let label_subrtn_acc_output = program.allocate_label();
        let label_group_by_end_without_emitting_row = program.allocate_label();
        let label_acc_indicator_set_flag_true = program.allocate_label();
        let label_agg_final = program.allocate_label();
        let label_group_by_end = program.allocate_label();
        let label_subrtn_acc_clear = program.allocate_label();
        let label_sort_loop_start = program.allocate_label();
        let label_sort_loop_end = program.allocate_label();
        let label_grouping_agg_step = program.allocate_label();

        let reg_subrtn_acc_output_return_offset = program.alloc_register();
        let reg_data_in_acc_flag = program.alloc_register();
        let reg_abort_flag = program.alloc_register();
        let reg_group_exprs_cmp = program.alloc_registers(group_by.exprs.len());

        // The following two blocks of registers should always be allocated contiguously,
        // because they are cleared in a contiguous block in the GROUP BYs clear accumulator subroutine.
        // START BLOCK
        let reg_non_aggregate_exprs_acc =
            program.alloc_registers(t_ctx.non_aggregate_expressions.len());
        if !plan.aggregates.is_empty() {
            // Aggregate registers need to be NULLed at the start because the same registers might be reused on another invocation of a subquery,
            // and if they are not NULLed, the 2nd invocation of the same subquery will have values left over from the first invocation.
            t_ctx.reg_agg_start =
                Some(program.alloc_registers_and_init_w_null(plan.aggregates.len()));
        }
        // END BLOCK

        let reg_sorter_key = program.alloc_register();
        let column_count = if !group_by.sort_elided {
            // Sorter path: store only unique leaf columns from aggregate args
            // instead of pre-computed expression results.
            t_ctx.agg_leaf_columns = collect_agg_leaf_columns(&plan.aggregates, plan)?;
            t_ctx.non_aggregate_expressions.len() + t_ctx.agg_leaf_columns.len()
        } else {
            plan.agg_args_count() + t_ctx.non_aggregate_expressions.len()
        };
        let reg_group_by_source_cols_start = program.alloc_registers(column_count);

        let row_source = if !group_by.sort_elided {
            let sort_order = &group_by.sort_order;
            let sort_cursor = program.alloc_cursor_id(CursorType::Sorter);
            // Should work the same way as Order By
            /*
             * Terms of the ORDER BY clause that is part of a SELECT statement may be assigned a collating sequence using the COLLATE operator,
             * in which case the specified collating function is used for sorting.
             * Otherwise, if the expression sorted by an ORDER BY clause is a column,
             * then the collating sequence of the column is used to determine sort order.
             * If the expression is not a column and has no COLLATE clause, then the BINARY collating sequence is used.
             */
            let order_collations_nulls: crate::alloc::Vec<(
                SortOrder,
                CollationSeq,
                Option<crate::ast::NullsOrder>,
            )> = group_by
                .exprs
                .iter()
                .zip(sort_order.iter())
                .zip(group_by.nulls_order.iter())
                .map(|((expr, ord), nulls)| {
                    let collation = ExprContext::new(Some(&plan.table_references), &t_ctx.resolver)
                        .expr_collation(expr)?;
                    Ok::<_, crate::LimboError>((*ord, collation, *nulls))
                })
                .try_collect::<Result<crate::alloc::Vec<_>>>()??;

            program.emit_insn(Insn::SorterOpen {
                data: Box::new(SorterOpenData {
                    cursor_id: sort_cursor,
                    columns: column_count,
                    order_collations_nulls,
                }),
            });
            emit_explain!(
                program,
                false,
                crate::translate::eqp::EqpDetail::GroupBy {
                    method: crate::translate::eqp::EqpSortMethod::Sorter,
                }
            );
            let pseudo_cursor = group_by_create_pseudo_table(program, column_count);
            GroupByRowSource::Sorter {
                pseudo_cursor,
                sort_cursor,
                reg_sorter_key,
                sorter_column_count: column_count,
                start_reg_dest: reg_non_aggregate_exprs_acc,
            }
        } else {
            GroupByRowSource::MainLoop {
                start_reg_src: reg_group_by_source_cols_start,
                start_reg_dest: reg_non_aggregate_exprs_acc,
            }
        };

        program.add_comment(program.offset(), "clear group by abort flag");
        program.emit_insn(Insn::Integer {
            value: 0,
            dest: reg_abort_flag,
        });

        program.add_comment(
            program.offset(),
            "initialize group by comparison registers to NULL",
        );
        program.emit_insn(Insn::Null {
            dest: reg_group_exprs_cmp,
            dest_end: if group_by.exprs.len() > 1 {
                Some(reg_group_exprs_cmp + group_by.exprs.len() - 1)
            } else {
                None
            },
        });

        program.add_comment(program.offset(), "go to clear accumulator subroutine");

        let reg_subrtn_acc_clear_return_offset = program.alloc_register();
        program.emit_insn(Insn::Gosub {
            target_pc: label_subrtn_acc_clear,
            return_reg: reg_subrtn_acc_clear_return_offset,
        });

        t_ctx.meta_group_by = Some(Box::new(GroupByMetadata {
            row_source,
            labels: GroupByLabels {
                label_subrtn_acc_output,
                label_group_by_end_without_emitting_row,
                label_acc_indicator_set_flag_true,
                label_agg_final,
                label_group_by_end,
                label_subrtn_acc_clear,
                label_sort_loop_start,
                label_sort_loop_end,
                label_grouping_agg_step,
            },
            registers: GroupByRegisters {
                reg_subrtn_acc_output_return_offset,
                reg_data_in_acc_flag,
                reg_abort_flag,
                reg_non_aggregate_exprs_acc,
                reg_group_exprs_cmp,
                reg_subrtn_acc_clear_return_offset,
                reg_group_by_source_cols_start,
            },
        }));
        Ok(())
    }
}

/// Returns whether an ORDER BY expression should be treated as an
/// aggregate-position term for the purposes of tie-ordering.
///
/// We classify an ORDER BY term as "aggregate or constant" when:
/// it is syntactically equivalent to one of the finalized aggregate
/// expressions for this SELECT (`COUNT(*)`, `SUM(col)`, `MAX(price)`), or
/// it is a constant literal
///
/// Why this matters:
/// When ORDER BY consists only of aggregates and/or constants, SQLite relies
/// on the stability of the ORDER BY sorter to preserve the traversal order
/// of groups established by GROUP BY iteration, and no extra tiebreak
/// `Sequence` column is appended
pub(super) fn is_orderby_agg_or_const(
    resolver: &Resolver,
    e: &ast::Expr,
    aggs: &[Aggregate],
) -> bool {
    if aggs
        .iter()
        .any(|agg| exprs_are_equivalent(&agg.original_expr, e))
    {
        return true;
    }
    e.is_constant(resolver)
}

/// Computes the traversal order of GROUP BY keys so that the final
/// ORDER BY matches SQLite's tie-breaking semantics.
///
/// If there are no GROUP BY keys or no ORDER BY terms, all keys default to ascending.
///
/// If *every* ORDER BY term is an aggregate or a constant then we mirror the
/// direction of the first ORDER BY term across all GROUP BY keys.
///
/// Otherwise (mixed ORDER BY: at least one non-aggregate, non-constant term),
/// we try to mirror explicit directions for any GROUP BY expression that
/// appears in ORDER BY, and the remaining keys default to `ASC`.
pub(super) fn compute_group_by_sort_order(
    group_by_exprs: &[ast::Expr],
    order_by: &[(Box<ast::Expr>, SortOrder, Option<crate::ast::NullsOrder>)],
    aggs: &[Aggregate],
    resolver: &Resolver,
) -> (Vec<SortOrder>, Vec<Option<ast::NullsOrder>>) {
    let groupby_len = group_by_exprs.len();
    if groupby_len == 0 || order_by.is_empty() {
        return (vec![SortOrder::Asc; groupby_len], vec![None; groupby_len]);
    }
    let only_agg_or_const = order_by
        .iter()
        .all(|(e, _, _)| is_orderby_agg_or_const(resolver, e, aggs));

    if only_agg_or_const {
        let first_direction = order_by[0].1;
        let first_nulls = order_by[0].2;
        return (
            vec![first_direction; groupby_len],
            vec![first_nulls; groupby_len],
        );
    }

    let mut sort_order = vec![SortOrder::Asc; groupby_len];
    let mut nulls_order = vec![None; groupby_len];
    for (idx, groupby_expr) in group_by_exprs.iter().enumerate() {
        if let Some((_, direction, nulls)) = order_by
            .iter()
            .find(|(expr, _, _)| exprs_are_equivalent(expr, groupby_expr))
        {
            sort_order[idx] = *direction;
            nulls_order[idx] = *nulls;
        }
    }
    (sort_order, nulls_order)
}

/// Extracts unique leaf column references from all aggregate function arguments.
/// These are the base table columns that aggregate expressions depend on.
/// By storing only these in the GROUP BY sorter (instead of pre-computed expression
/// results), we reduce sorter record size and avoid redundant B-tree column reads.
///
/// Correlated subquery results (`SubqueryResult`) inside aggregate arguments are
/// also collected as leaf expressions.  Their value is computed per-row during the
/// scan loop, stored in the sorter, and read back during the sorter loop so that
/// each sorted row sees the correct subquery result instead of a stale register
/// value left over from the last scanned row.
///
/// An expression that the selected index stores is saved whole, as in SQLite,
/// so the sorter row keeps the index value instead of recomputing it.
fn collect_agg_leaf_columns(aggregates: &[Aggregate], plan: &SelectPlan) -> Result<Vec<ast::Expr>> {
    let mut leaf_columns: Vec<ast::Expr> = Vec::new();
    let mut collect = |expr: &ast::Expr| -> Result<WalkControl> {
        if selected_expression_index(expr, &plan.table_references).is_some() {
            if !leaf_columns.iter().any(|e| exprs_are_equivalent(e, expr)) {
                leaf_columns.push(expr.clone());
            }
            return Ok(WalkControl::SkipChildren);
        }
        match expr {
            ast::Expr::Column { table, .. } | ast::Expr::RowId { table, .. } => {
                if plan
                    .table_references
                    .find_joined_table_by_internal_id(*table)
                    .is_some()
                    && !leaf_columns.iter().any(|e| exprs_are_equivalent(e, expr))
                {
                    leaf_columns.push(expr.clone());
                }
                Ok(WalkControl::SkipChildren)
            }
            ast::Expr::SubqueryResult {
                subquery_id,
                lhs: _lhs,
                not_in: _not_in,
                query_type: _query_type,
            } => {
                let is_correlated = plan
                    .non_from_clause_subqueries
                    .iter()
                    .find(|s| s.internal_id == *subquery_id)
                    .is_some_and(|s| s.correlated);
                if is_correlated {
                    if !leaf_columns.iter().any(|e| exprs_are_equivalent(e, expr)) {
                        leaf_columns.push(expr.clone());
                    }
                    Ok(WalkControl::SkipChildren)
                } else {
                    // A non-correlated subquery is materialized once and probed
                    // per row (e.g. the LHS of `x IN (SELECT ...)`), so the
                    // probe's column references must be carried through the
                    // sorter like any other aggregate input.
                    Ok(WalkControl::Continue)
                }
            }
            _ => Ok(WalkControl::Continue),
        }
    };
    for agg in aggregates {
        for expr in agg.input_exprs() {
            walk_expr(expr, &mut collect)?;
        }
    }
    Ok(leaf_columns)
}

#[turso_macros::spec(
    requires: non_aggregate_expressions.is_empty(),
    ensures: |out| out.is_err()
        || group_by_exprs_come_first(non_aggregate_expressions, &group_by.exprs),
)]
fn collect_non_aggregate_expressions<'a>(
    non_aggregate_expressions: &mut Vec<(&'a ast::Expr, bool)>,
    group_by: &'a GroupBy,
    plan: &SelectPlan,
    root_result_columns: &'a [ResultSetColumn],
    order_by: &'a [(
        Box<ast::Expr>,
        ast::SortOrder,
        Option<crate::ast::NullsOrder>,
    )],
) -> Result<()> {
    let mut result_columns = Vec::new();
    for expr in root_result_columns
        .iter()
        .map(|col| &col.expr)
        .chain(order_by.iter().map(|(e, _, _)| e.as_ref()))
        .chain(group_by.having.iter().flatten())
    {
        collect_result_columns(expr, plan, &mut result_columns)?;
    }
    result_columns.extend(&group_by.exprs_saved_for_output);

    let distinct_on_keys: &[ast::Expr] = match &plan.distinctness {
        Distinctness::DistinctOnRowsInOrder { keys, .. } => keys,
        _ => &[],
    };
    for group_expr in &group_by.exprs {
        let expr_appears_in_result_columns = result_columns
            .iter()
            .any(|expr| exprs_are_equivalent(expr, group_expr))
            || distinct_on_keys
                .iter()
                .any(|key| expr_contains(key, group_expr))
            || (!can_return_json_subtype(group_expr)
                && root_result_columns
                    .iter()
                    .any(|rc| exprs_are_equivalent(&rc.expr, group_expr)));
        non_aggregate_expressions.push((group_expr, expr_appears_in_result_columns));
    }
    for expr in result_columns {
        let in_group_by = group_by
            .exprs
            .iter()
            .any(|group_expr| exprs_are_equivalent(expr, group_expr));
        if !in_group_by {
            non_aggregate_expressions.push((expr, true));
        }
    }
    Ok(())
}

/// Checks the order that [TranslateCtx::non_aggregate_expressions] has: the
/// GROUP BY terms come first, in the order of the GROUP BY clause.
#[cfg(anodized_panic)]
fn group_by_exprs_come_first(exprs: &[(&ast::Expr, bool)], group_by_exprs: &[ast::Expr]) -> bool {
    exprs.len() >= group_by_exprs.len()
        && exprs
            .iter()
            .zip(group_by_exprs)
            .all(|((expr, _), group_expr)| std::ptr::eq(*expr, group_expr))
}

fn expr_contains(expr: &ast::Expr, part: &ast::Expr) -> bool {
    let mut found = false;
    walk_expr(expr, &mut |e: &ast::Expr| -> Result<WalkControl> {
        found |= exprs_are_equivalent(e, part);
        Ok(WalkControl::Continue)
    })
    .expect("walking an expression cannot fail");
    found
}

/// Collects columns from different parts of a SELECT that are needed for
/// GROUP BY.
fn collect_result_columns<'a>(
    root_expr: &'a ast::Expr,
    plan: &SelectPlan,
    result_columns: &mut Vec<&'a ast::Expr>,
) -> Result<()> {
    fn is_deferred_grouped_output_subquery(
        plan: &SelectPlan,
        subquery_id: crate::ast::TableInternalId,
    ) -> bool {
        plan.non_from_clause_subqueries
            .iter()
            .find(|subquery| subquery.internal_id == subquery_id)
            .is_some_and(|subquery| matches!(subquery.eval_phase, SubqueryEvalPhase::GroupedOutput))
    }

    walk_expr(root_expr, &mut |expr: &ast::Expr| -> Result<WalkControl> {
        match expr {
            // An expression that the selected index stores is saved whole, as
            // in `collect_agg_leaf_columns`. Its columns may not be readable
            // when the index covers the query and the table cursor is not open.
            _ if !plan.aggregates.iter().any(|a| a.original_expr == *expr)
                && selected_expression_index(expr, &plan.table_references).is_some() =>
            {
                result_columns.push(expr);
                return Ok(WalkControl::SkipChildren);
            }
            ast::Expr::Column { table, .. } | ast::Expr::RowId { table, .. } => {
                if plan
                    .table_references
                    .find_joined_table_by_internal_id(*table)
                    .is_some()
                {
                    result_columns.push(expr);
                }
            }
            // SubqueryResult is an exception because we can't "extract" columns from it
            // unlike other expressions like function calls or direct column references,
            // so we must add it so that the subquery result gets collected to the GROUP BY
            // columns.
            //
            // However, if the subquery is of the form: 'aggregate_result IN (SELECT...)', we need to skip it because the aggregation
            // is done later.
            ast::Expr::SubqueryResult {
                subquery_id,
                lhs,
                not_in: _not_in,
                query_type: _query_type,
            } => {
                // The subquery's value does not exist yet when the row is saved,
                // but the left side of an IN still needs its columns saved.
                if is_deferred_grouped_output_subquery(plan, *subquery_id) {
                    return Ok(WalkControl::Continue);
                }
                if let Some(ref lhs) = lhs {
                    let mut lhs_contains_agg = false;
                    walk_expr(lhs, &mut |expr: &ast::Expr| -> Result<WalkControl> {
                        if plan.aggregates.iter().any(|a| a.original_expr == *expr) {
                            lhs_contains_agg = true;
                            return Ok(WalkControl::SkipChildren);
                        }
                        Ok(WalkControl::Continue)
                    })?;
                    if lhs_contains_agg {
                        return Ok(WalkControl::SkipChildren);
                    }
                }
                result_columns.push(expr);
            }
            _ => {
                if plan.aggregates.iter().any(|a| a.original_expr == *expr) {
                    return Ok(WalkControl::SkipChildren);
                }
                // GROUP BY uses this expression to form groups, but ORDER BY or HAVING
                // may need its value afterward. We add it to result_columns so that
                // value is read back even when the expression isn't selected, and skip
                // its children because we reuse the expression's computed value.
                // A value read back from the GROUP BY sorter has lost its JSON subtype,
                // so like SQLite we compute such an expression again from its columns.
                if !can_return_json_subtype(expr)
                    && plan
                        .group_by
                        .as_ref()
                        .is_some_and(|gb| gb.exprs.iter().any(|ge| exprs_are_equivalent(ge, expr)))
                {
                    result_columns.push(expr);
                    return Ok(WalkControl::SkipChildren);
                }
            }
        };
        Ok(WalkControl::Continue)
    })?;
    Ok(())
}

fn can_return_json_subtype(expr: &ast::Expr) -> bool {
    let mut can_return_subtype = false;
    walk_expr(expr, &mut |expr: &ast::Expr| -> Result<WalkControl> {
        can_return_subtype |= match expr {
            #[cfg(feature = "json")]
            ast::Expr::FunctionCall {
                name,
                args,
                distinctness: _distinctness,
                order_by: _order_by,
                within_group: _within_group,
                filter_over: _filter_over,
                schema_expr: _schema_expr,
            } => matches!(
                crate::function::Func::resolve_function(name.as_str(), args.len()),
                Ok(Some(crate::function::Func::Json(_)))
            ),
            ast::Expr::Binary(_, ast::Operator::ArrowRight, _) => true,
            _ => false,
        };
        Ok(if can_return_subtype {
            WalkControl::SkipChildren
        } else {
            WalkControl::Continue
        })
    })
    .expect("walking an expression cannot fail");
    can_return_subtype
}

/// In case sorting is needed for GROUP BY, creates a pseudo table that matches
/// the number of columns in the GROUP BY sorter. Rows are individually read
/// from the sorter into this pseudo table and processed.
pub(super) fn group_by_create_pseudo_table(
    program: &mut ProgramBuilder,
    sorter_column_count: usize,
) -> usize {
    // Create a pseudo-table to read one row at a time from the sorter
    // This allows us to use standard table access operations on the sorted data
    program.alloc_cursor_id(CursorType::Pseudo(PseudoCursorType {
        column_count: sorter_column_count,
    }))
}

/// In case sorting is needed for GROUP BY, sorts the rows in the GROUP BY sorter
/// and opens a pseudo table from which the sorted rows are read.
fn emit_group_by_sort_loop_start(
    program: &mut ProgramBuilder,
    row_source: &GroupByRowSource,
    label_sort_loop_end: BranchOffset,
) -> Result<()> {
    let GroupByRowSource::Sorter {
        sort_cursor,
        pseudo_cursor,
        reg_sorter_key,
        sorter_column_count,
        ..
    } = row_source
    else {
        crate::bail_parse_error!("sort cursor must be opened for GROUP BY if we got here");
    };
    program.emit_insn(Insn::OpenPseudo {
        cursor_id: *pseudo_cursor,
        content_reg: *reg_sorter_key,
        num_fields: *sorter_column_count,
    });

    // Sort the sorter based on the group by columns
    program.emit_insn(Insn::SorterSort {
        cursor_id: *sort_cursor,
        pc_if_empty: label_sort_loop_end,
    });

    Ok(())
}

/// In case sorting is needed for GROUP BY, advances to the next row
/// in the GROUP BY sorter.
fn emit_group_by_sort_loop_end(
    program: &mut ProgramBuilder,
    sort_cursor: usize,
    label_sort_loop_start: BranchOffset,
    label_sort_loop_end: BranchOffset,
) {
    // Continue to the next row in the sorter
    program.emit_insn(Insn::SorterNext {
        cursor_id: sort_cursor,
        pc_if_next: label_sort_loop_start,
    });
    program.preassign_label_to_next_insn(label_sort_loop_end);
}

/// Enum representing the source for the rows processed during a GROUP BY.
/// In case sorting is needed (which is most of the time), the variant
/// [GroupByRowSource::Sorter] encodes the necessary information about that
/// sorter.
///
/// In case where the rows are already ordered, for example:
/// "SELECT indexed_col, count(1) FROM t GROUP BY indexed_col"
/// the rows are processed directly in the order they arrive from
/// the main query loop.
#[derive(Debug)]
pub(super) enum GroupByRowSource {
    Sorter {
        /// Cursor opened for the pseudo table that GROUP BY reads rows from.
        pseudo_cursor: usize,
        /// The sorter opened for ensuring the rows are in GROUP BY order.
        sort_cursor: usize,
        /// Register holding the key used for sorting in the Sorter
        reg_sorter_key: usize,
        /// Number of columns in the GROUP BY sorter
        sorter_column_count: usize,
        start_reg_dest: usize,
    },
    MainLoop {
        /// If GROUP BY rows are read directly in the main loop, start_reg is the first register
        /// holding the value of a relevant column.
        start_reg_src: usize,
        /// The grouping columns for a group that is not yet finalized must be placed in new registers,
        /// so that they don't get overwritten by the next group's data.
        /// This is because the emission of a group that is "done" is made after a comparison between the "current" and "next" grouping
        /// columns returns nonequal. If we don't store the "current" group in a separate set of registers, the "next" group's data will
        /// overwrite the "current" group's columns and the wrong grouping column values will be emitted.
        /// Aggregation results do not require new registers as they are not at risk of being overwritten before a given group
        /// is processed.
        start_reg_dest: usize,
    },
}

/// Emits bytecode for processing a single GROUP BY group.
fn group_by_process_single_group(
    program: &mut ProgramBuilder,
    group_by: &GroupBy,
    plan: &SelectPlan,
    t_ctx: &mut TranslateCtx,
) -> Result<()> {
    let GroupByMetadata {
        registers,
        labels,
        row_source,
        ..
    } = t_ctx
        .meta_group_by
        .as_deref()
        .expect("group by metadata not found");
    program.preassign_label_to_next_insn(labels.label_sort_loop_start);
    let groups_start_reg = match &row_source {
        GroupByRowSource::Sorter {
            sort_cursor,
            pseudo_cursor,
            reg_sorter_key,
            ..
        } => {
            // Read a row from the sorted data in the sorter into the pseudo cursor
            program.emit_insn(Insn::SorterData {
                cursor_id: *sort_cursor,
                dest_reg: *reg_sorter_key,
                pseudo_cursor: *pseudo_cursor,
            });
            // Read the group by columns from the pseudo cursor
            let groups_start_reg = program.alloc_registers(group_by.exprs.len());
            for i in 0..group_by.exprs.len() {
                let sorter_column_index = i;
                let group_reg = groups_start_reg + i;
                program.emit_column_or_rowid(*pseudo_cursor, sorter_column_index, group_reg);
            }
            groups_start_reg
        }

        GroupByRowSource::MainLoop { start_reg_src, .. } => *start_reg_src,
    };

    let compare_key_info = group_by
        .exprs
        .iter()
        .map(|expr| {
            Ok(KeyInfo {
                sort_order: SortOrder::Asc,
                collation: ExprContext::new(Some(&plan.table_references), &t_ctx.resolver)
                    .expr_collation(expr)?,
                nulls_order: None,
            })
        })
        .collect::<Result<Vec<_>>>()?;

    // Compare the group by columns to the previous group by columns to see if we are at a new group or not
    program.emit_insn(Insn::Compare {
        start_reg_a: registers.reg_group_exprs_cmp,
        start_reg_b: groups_start_reg,
        count: group_by.exprs.len(),
        key_info: compare_key_info,
    });

    program.add_comment(
        program.offset(),
        "start new group if comparison is not equal",
    );
    // If we are at a new group, continue. If we are at the same group, jump to the aggregation step (i.e. accumulate more values into the aggregations)
    let label_jump_after_comparison = program.allocate_label();
    program.emit_insn(Insn::Jump {
        target_pc_lt: label_jump_after_comparison,
        target_pc_eq: labels.label_grouping_agg_step,
        target_pc_gt: label_jump_after_comparison,
    });

    program.add_comment(
        program.offset(),
        "check if ended group had data, and output if so",
    );
    program.preassign_label_to_next_insn(label_jump_after_comparison);
    program.emit_insn(Insn::Gosub {
        target_pc: labels.label_subrtn_acc_output,
        return_reg: registers.reg_subrtn_acc_output_return_offset,
    });

    // New group, move current group by columns into the comparison register
    program.emit_insn(Insn::Move {
        source_reg: groups_start_reg,
        dest_reg: registers.reg_group_exprs_cmp,
        count: group_by.exprs.len(),
    });

    program.add_comment(program.offset(), "check abort flag");
    program.emit_insn(Insn::IfPos {
        reg: registers.reg_abort_flag,
        target_pc: labels.label_group_by_end,
        decrement_by: 0,
    });

    program.add_comment(program.offset(), "goto clear accumulator subroutine");
    program.emit_insn(Insn::Gosub {
        target_pc: labels.label_subrtn_acc_clear,
        return_reg: registers.reg_subrtn_acc_clear_return_offset,
    });

    // Process each aggregate function for the current row
    program.preassign_label_to_next_insn(labels.label_grouping_agg_step);
    let bare_column_row_check = BareColumnRowCheck::new(
        program,
        &plan.aggregates,
        registers.reg_data_in_acc_flag,
        true,
    );

    match &row_source {
        GroupByRowSource::Sorter { pseudo_cursor, .. } => {
            // Read leaf columns from the pseudo cursor and cache them so that
            // translate_expr can resolve column references during expression evaluation.
            let leaf_start_idx = t_ctx.non_aggregate_expressions.len();
            let leaf_regs = program.alloc_registers(t_ctx.agg_leaf_columns.len());
            for i in 0..t_ctx.agg_leaf_columns.len() {
                program.emit_column_or_rowid(*pseudo_cursor, leaf_start_idx + i, leaf_regs + i);
            }

            let cache_len = t_ctx.resolver.expr_to_reg_cache.len();
            let cache_was_enabled = t_ctx.resolver.expr_to_reg_cache_enabled;
            for (i, leaf_expr) in t_ctx.agg_leaf_columns.drain(..).enumerate() {
                t_ctx
                    .resolver
                    .cache_expr_reg(std::borrow::Cow::Owned(leaf_expr), leaf_regs + i);
            }
            t_ctx.resolver.enable_expr_to_reg_cache();

            for (i, agg) in plan.aggregates.iter().enumerate() {
                let agg_start_reg = t_ctx
                    .reg_agg_start
                    .expect("aggregate registers must be initialized");
                let agg_result_reg = agg_start_reg + i;
                let minmax_keeps_best_reg = bare_column_row_check.emit_before_step(program, agg);

                // FILTER: skip AggStep if filter condition is false
                let filter_skip_label = if let Some(filter_expr) = &agg.filter_expr {
                    let label = program.allocate_label();
                    let filter_reg = program.alloc_register();
                    translate_expr(
                        program,
                        Some(&plan.table_references),
                        filter_expr,
                        filter_reg,
                        &t_ctx.resolver,
                    )?;
                    program.emit_insn(Insn::IfNot {
                        reg: filter_reg,
                        target_pc: label,
                        jump_if_null: true,
                    });
                    Some(label)
                } else {
                    None
                };

                let agg_arg_source =
                    AggArgumentSource::new_from_expression(&agg.func, &agg.args, &agg.distinctness);
                emit_aggregate_step(
                    program,
                    &plan.table_references,
                    agg,
                    agg_arg_source,
                    agg_result_reg,
                    &t_ctx.resolver,
                    minmax_keeps_best_reg,
                )?;
                if let Distinctness::Distinct { ctx, .. } = &agg.distinctness {
                    let ctx = ctx
                        .as_ref()
                        .expect("distinct aggregate context not populated");
                    program.preassign_label_to_next_insn(ctx.label_on_conflict);
                }

                if let Some(label) = filter_skip_label {
                    program.preassign_label_to_next_insn(label);
                }
            }

            t_ctx.resolver.expr_to_reg_cache.truncate(cache_len);
            t_ctx.resolver.expr_to_reg_cache_enabled = cache_was_enabled;
        }
        GroupByRowSource::MainLoop { start_reg_src, .. } => {
            let mut offset = 0;
            for (i, agg) in plan.aggregates.iter().enumerate() {
                let agg_start_reg = t_ctx
                    .reg_agg_start
                    .expect("aggregate registers must be initialized");
                let agg_result_reg = agg_start_reg + i;
                let minmax_keeps_best_reg = bare_column_row_check.emit_before_step(program, agg);

                // FILTER: skip AggStep if filter condition is false
                let filter_skip_label = if let Some(filter_expr) = &agg.filter_expr {
                    let label = program.allocate_label();
                    let filter_reg = program.alloc_register();
                    translate_expr(
                        program,
                        Some(&plan.table_references),
                        filter_expr,
                        filter_reg,
                        &t_ctx.resolver,
                    )?;
                    program.emit_insn(Insn::IfNot {
                        reg: filter_reg,
                        target_pc: label,
                        jump_if_null: true,
                    });
                    Some(label)
                } else {
                    None
                };

                let start_reg_aggs = start_reg_src + t_ctx.non_aggregate_expressions.len();
                let agg_arg_source = if agg.order_by().is_empty() {
                    AggArgumentSource::new_from_registers(start_reg_aggs + offset, agg)
                } else {
                    AggArgumentSource::new_from_expression(&agg.func, &agg.args, &agg.distinctness)
                };
                emit_aggregate_step(
                    program,
                    &plan.table_references,
                    agg,
                    agg_arg_source,
                    agg_result_reg,
                    &t_ctx.resolver,
                    minmax_keeps_best_reg,
                )?;
                if let Distinctness::Distinct { ctx, .. } = &agg.distinctness {
                    let ctx = ctx
                        .as_ref()
                        .expect("distinct aggregate context not populated");
                    program.preassign_label_to_next_insn(ctx.label_on_conflict);
                }

                if let Some(label) = filter_skip_label {
                    program.preassign_label_to_next_insn(label);
                }

                offset += agg.args.len();
            }
        }
    }

    // Store the non-aggregate columns once per group, or on each row that sets
    // a new minimum or maximum.
    program.add_comment(
        program.offset(),
        "don't emit group columns if continuing existing group",
    );
    program.emit_insn(Insn::If {
        target_pc: labels.label_acc_indicator_set_flag_true,
        reg: bare_column_row_check.skip_reg(),
        jump_if_null: false,
    });

    // Read non-aggregate columns from the current row
    match row_source {
        GroupByRowSource::Sorter {
            pseudo_cursor,
            start_reg_dest,
            ..
        } => {
            let mut next_reg = *start_reg_dest;

            for (sorter_column_index, (expr, expr_appears_in_result_columns)) in
                t_ctx.non_aggregate_expressions.iter().enumerate()
            {
                if *expr_appears_in_result_columns {
                    program.emit_column_or_rowid(*pseudo_cursor, sorter_column_index, next_reg);
                    t_ctx
                        .resolver
                        .cache_expr_reg(std::borrow::Cow::Borrowed(expr), next_reg);
                    next_reg += 1;
                }
            }
        }
        GroupByRowSource::MainLoop { start_reg_dest, .. } => {
            // Re-translate all the non-aggregate expressions into destination registers. We cannot use the same registers as emitted
            // in the earlier part of the main loop, because they would be overwritten by the next group before the group results
            // are processed.
            for (i, expr) in t_ctx
                .non_aggregate_expressions
                .iter()
                .filter_map(|(expr, in_result)| if *in_result { Some(expr) } else { None })
                .enumerate()
            {
                let dest_reg = start_reg_dest + i;
                translate_expr(
                    program,
                    Some(&plan.table_references),
                    expr,
                    dest_reg,
                    &t_ctx.resolver,
                )?;
                t_ctx
                    .resolver
                    .cache_expr_reg(std::borrow::Cow::Borrowed(expr), dest_reg);
            }
        }
    }

    // Mark that we've stored data for this group
    program.preassign_label_to_next_insn(labels.label_acc_indicator_set_flag_true);
    program.add_comment(program.offset(), "indicate data in accumulator");
    program.emit_insn(Insn::Integer {
        value: 1,
        dest: registers.reg_data_in_acc_flag,
    });

    Ok(())
}

/// Emits the bytecode for processing the aggregation phase of a GROUP BY clause.
/// This is called either when:
/// 1. the main query execution loop has finished processing,
///    and we now have data in the GROUP BY sorter.
/// 2. the rows are already sorted in the order that the GROUP BY keys are defined,
///    and we can start aggregating inside the main loop.
pub(super) fn group_by_agg_phase(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    plan: &SelectPlan,
) -> Result<()> {
    let GroupByMetadata {
        labels, row_source, ..
    } = t_ctx.meta_group_by.as_deref_mut().unwrap();
    let group_by = plan.group_by.as_ref().unwrap();

    let label_sort_loop_start = labels.label_sort_loop_start;
    let label_sort_loop_end = labels.label_sort_loop_end;

    if matches!(row_source, GroupByRowSource::Sorter { .. }) {
        emit_group_by_sort_loop_start(program, row_source, label_sort_loop_end)?;
    }

    group_by_process_single_group(program, group_by, plan, t_ctx)?;

    let row_source = &t_ctx.meta_group_by.as_ref().unwrap().row_source;

    // Continue to the next row in the sorter
    if let GroupByRowSource::Sorter { sort_cursor, .. } = row_source {
        emit_group_by_sort_loop_end(
            program,
            *sort_cursor,
            label_sort_loop_start,
            label_sort_loop_end,
        );
    }
    Ok(())
}

pub(super) fn group_by_emit_row_phase<'a>(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx<'a>,
    plan: &SelectPlan,
    non_from_clause_subqueries: &mut [NonFromClauseSubquery],
) -> Result<()> {
    let group_by = plan.group_by.as_ref().expect("group by not found");
    let GroupByMetadata {
        labels, registers, ..
    } = t_ctx
        .meta_group_by
        .as_deref()
        .expect("group by metadata not found");
    program.add_comment(program.offset(), "emit row for final group");
    program.emit_insn(Insn::Gosub {
        target_pc: labels.label_subrtn_acc_output,
        return_reg: registers.reg_subrtn_acc_output_return_offset,
    });

    program.add_comment(program.offset(), "group by finished");
    program.emit_insn(Insn::Goto {
        target_pc: labels.label_group_by_end,
    });
    program.emit_insn(Insn::Integer {
        value: 1,
        dest: registers.reg_abort_flag,
    });
    program.emit_insn(Insn::Return {
        return_reg: registers.reg_subrtn_acc_output_return_offset,
        can_fallthrough: false,
    });

    program.preassign_label_to_next_insn(labels.label_subrtn_acc_output);

    // Only output a row if there's data in the accumulator
    program.add_comment(program.offset(), "output group by row subroutine start");
    program.emit_insn(Insn::IfPos {
        reg: registers.reg_data_in_acc_flag,
        target_pc: labels.label_agg_final,
        decrement_by: 0,
    });

    // If no data, return without outputting a row
    program.preassign_label_to_next_insn(labels.label_group_by_end_without_emitting_row);
    // SELECT DISTINCT also jumps here if there is a duplicate.
    if let Distinctness::Distinct { ctx, .. } = &plan.distinctness {
        let distinct_ctx = ctx.as_ref().expect("distinct context must exist");
        program.preassign_label_to_next_insn(distinct_ctx.label_on_conflict);
    }
    program.emit_insn(Insn::Return {
        return_reg: registers.reg_subrtn_acc_output_return_offset,
        can_fallthrough: false,
    });

    // Resolve the label for the start of the group by output row subroutine
    program.preassign_label_to_next_insn(labels.label_agg_final);
    // Finalize aggregate values for output. An entry of the register cache is
    // large, and the first push to a Vec makes room for 4 entries, so make
    // room for the aggregates first.
    t_ctx
        .resolver
        .expr_to_reg_cache
        .reserve_exact(plan.aggregates.len());
    // Disable constant optimization within the GROUP BY output subroutine.
    // Constants hoisted to the init section would cause the IfPos jump
    // (targeting label_agg_final) to land in the init block, which ends
    // with Goto back to the start of the program, creating an infinite loop.
    // A constant that is a GROUP BY term is read from the group's saved value,
    // which does not exist yet in the init section. Example: the direct argument
    // in `SELECT 0.5, percentile_disc(0.5) WITHIN GROUP (ORDER BY x) ... GROUP BY 1`.
    let span_idx = program.constants_in_place_start();

    // The direct arguments of an aggregate read the saved GROUP BY values.
    t_ctx.resolver.enable_expr_to_reg_cache();
    for (i, agg) in plan.aggregates.iter().enumerate() {
        let agg_start_reg = t_ctx
            .reg_agg_start
            .expect("aggregate registers must be initialized");
        let agg_result_reg = agg_start_reg + i;
        emit_aggregate_final(
            program,
            &plan.table_references,
            agg,
            agg_result_reg,
            &t_ctx.resolver,
        )?;
        t_ctx.resolver.cache_aggregate_reg(
            std::borrow::Cow::Owned(agg.original_expr.clone()),
            agg_result_reg,
        );
    }

    if let Some(having) = &group_by.having {
        emit_non_from_clause_subqueries_for_phase(
            program,
            &t_ctx.resolver,
            non_from_clause_subqueries,
            &plan.join_order,
            Some(&plan.table_references),
            SubqueryEvalPhase::GroupedOutput,
            |subquery| matches!(subquery.origin, SubqueryOrigin::SelectHaving),
        )?;

        for expr in having.iter() {
            let if_true_target = program.allocate_label();
            translate_condition_expr(
                program,
                &plan.table_references,
                expr,
                ConditionMetadata {
                    jump_if_condition_is_true: false,
                    jump_target_when_false: labels.label_group_by_end_without_emitting_row,
                    jump_target_when_true: if_true_target,
                    // treat null result has false for now
                    jump_target_when_null: labels.label_group_by_end_without_emitting_row,
                },
                &t_ctx.resolver,
            )?;
            program.preassign_label_to_next_insn(if_true_target);
        }
    }

    emit_non_from_clause_subqueries_for_phase(
        program,
        &t_ctx.resolver,
        non_from_clause_subqueries,
        &plan.join_order,
        Some(&plan.table_references),
        SubqueryEvalPhase::GroupedOutput,
        |subquery| !matches!(subquery.origin, SubqueryOrigin::SelectHaving),
    )?;

    match plan.order_by.is_empty() {
        true => {
            emit_select_result(
                program,
                &t_ctx.resolver,
                plan,
                Some(labels.label_group_by_end),
                Some(labels.label_group_by_end_without_emitting_row),
                t_ctx.reg_nonagg_emit_once_flag,
                t_ctx.reg_offset,
                t_ctx.reg_result_cols_start.unwrap(),
                t_ctx.limit_ctx,
            )?;
        }
        false => {
            EmitOrderBy::sorter_insert(program, t_ctx, plan)?;
        }
    }
    program.constant_spans_invalidate_after(span_idx);

    program.emit_insn(Insn::Return {
        return_reg: registers.reg_subrtn_acc_output_return_offset,
        can_fallthrough: false,
    });

    // Subroutine to clear accumulators for a new group
    program.add_comment(program.offset(), "clear accumulator subroutine start");
    program.preassign_label_to_next_insn(labels.label_subrtn_acc_clear);
    let start_reg = registers.reg_non_aggregate_exprs_acc;

    // Reset all accumulator registers to NULL
    program.emit_insn(Insn::Null {
        dest: start_reg,
        dest_end: Some(
            start_reg + t_ctx.non_aggregate_expressions.len() + plan.aggregates.len() - 1,
        ),
    });

    // Clear hash tables for distinct aggregates
    plan.aggregates
        .iter()
        .filter_map(|agg| {
            if let Distinctness::Distinct { ctx, .. } = &agg.distinctness {
                Some(ctx)
            } else {
                None
            }
        })
        .for_each(|ctx| {
            let ctx = ctx
                .as_ref()
                .expect("distinct aggregate context not populated");
            ctx.emit_reset(program);
        });

    program.emit_insn(Insn::Integer {
        value: 0,
        dest: registers.reg_data_in_acc_flag,
    });
    program.emit_insn(Insn::Return {
        return_reg: registers.reg_subrtn_acc_clear_return_offset,
        can_fallthrough: false,
    });
    program.preassign_label_to_next_insn(labels.label_group_by_end);
    Ok(())
}
