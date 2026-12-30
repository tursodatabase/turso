//! Checks that the optimized plan of a typed statement has no untyped nodes.
//!
//! Code generation panics on an untyped node only if it emits the node. This check also finds nodes
//! that are not emitted, such as a consumed WHERE term.

use crate::ast::{Expr, Literal};
use crate::schema::Table;
use crate::translate::emitter::Resolver;
use crate::translate::expr::{is_untyped_node, walk_expr, WalkControl};
use crate::translate::optimizer::constraints::SeekRangeConstraint;
use crate::translate::plan::{
    DeletePlan, Distinctness, InSeekSource, JoinedTable, MultiIndexBranchAccess,
    NonFromClauseSubquery, Operation, Plan, Scan, Search, SeekDef, SeekKeyComponent, SelectPlan,
    SubqueryState, UpdatePlan,
};

/// In a debug build, panics if the statement is typed and `plan` or one of its subqueries has an
/// untyped node.
pub(in crate::translate) fn debug_assert_no_untyped_nodes(plan: &Plan, resolver: &Resolver) {
    if cfg!(debug_assertions) {
        resolver.typing.when_typed(|| check_plan(plan));
    }
}

fn check_plan(plan: &Plan) {
    match plan {
        Plan::Select(plan) => check_select(plan),
        Plan::CompoundSelect {
            left,
            right_most,
            limit,
            offset,
            order_by: _,
        } => {
            for (plan, _) in left {
                check_select(plan);
            }
            check_select(right_most);
            check_row_count(limit.as_deref());
            check_row_count(offset.as_deref());
        }
        Plan::RecursiveCte(plan) => {
            check_plan(&plan.initial_query);
            check_plan(&plan.recursive_query);
            check_row_count(plan.limit.as_deref());
            check_row_count(plan.offset.as_deref());
        }
        Plan::Delete(plan) => check_delete(plan),
        Plan::Update(plan) => check_update(plan),
    }
}

// The next functions list every field of a plan, without `..`. A new field must not compile until
// someone decides if it needs a check.

fn check_select(plan: &SelectPlan) {
    let SelectPlan {
        table_references,
        join_order: _,
        result_columns,
        where_clause,
        group_by,
        order_by,
        aggregates,
        limit,
        offset,
        contains_constant_false_condition: _,
        query_destination: _,
        distinctness,
        values,
        window,
        non_from_clause_subqueries,
        input_cardinality_hint: _,
        estimated_output_rows: _,
        estimated_cost: _,
        // Its expression is a copy of the argument of the aggregate.
        simple_aggregate: _,
        codegen_error: _,
        // Planning has already emptied this.
        bound_clauses: _,
    } = plan;
    // The result columns of VALUES are only placeholders.
    if values.is_empty() {
        check_exprs(result_columns.iter().map(|column| &column.expr));
    }
    check_exprs(values.iter().flatten().map(|value| value.as_ref()));
    check_exprs(where_clause.iter().map(|term| &term.expr));
    if let Some(group_by) = group_by {
        check_exprs(&group_by.exprs);
        check_exprs(group_by.having.iter().flatten());
        check_exprs(&group_by.exprs_saved_for_output);
    }
    check_exprs(order_by.iter().map(|(expr, _, _)| expr.as_ref()));
    if let Distinctness::DistinctOnRowsInOrder { keys, .. } = distinctness {
        check_exprs(keys);
    }
    check_exprs(
        aggregates
            .iter()
            .flat_map(|aggregate| aggregate.computed_exprs()),
    );
    if let Some(window) = window {
        check_exprs(&window.partition_by);
        check_exprs(window.order_by.iter().map(|(expr, _, _)| expr));
    }
    check_row_count(limit.as_deref());
    check_row_count(offset.as_deref());
    check_subqueries(non_from_clause_subqueries);
    check_tables(table_references.joined_tables());
}

fn check_delete(plan: &DeletePlan) {
    let DeletePlan {
        table_references,
        result_columns,
        where_clause,
        contains_constant_false_condition: _,
        indexes: _,
        rowset_plan,
        rowset_reg: _,
        non_from_clause_subqueries,
        safety: _,
        checks_fks: _,
    } = plan;
    check_exprs(result_columns.iter().map(|column| &column.expr));
    check_exprs(where_clause.iter().map(|term| &term.expr));
    check_subqueries(non_from_clause_subqueries);
    match rowset_plan {
        // Only this plan scans the table and tests its row filter. `table_references` has a copy of
        // the filter that nothing uses.
        Some(rowset_plan) => check_select(rowset_plan),
        None => check_tables(table_references.joined_tables()),
    }
}

fn check_update(plan: &UpdatePlan) {
    let UpdatePlan {
        target_table,
        from_tables,
        or_conflict: _,
        set_clauses,
        where_clause,
        returning,
        contains_constant_false_condition: _,
        indexes_to_update: _,
        columns_modified_by_triggers: _,
        write_set_plan,
        cdc_update_alter_statement: _,
        non_from_clause_subqueries,
        safety: _,
        // The optimizer does not change these, and code generation emits each of them.
        row_checks: _,
    } = plan;
    check_tables(std::iter::once(target_table).chain(from_tables.joined_tables()));
    check_exprs(set_clauses.iter().map(|set| set.expr.as_ref()));
    check_exprs(where_clause.iter().map(|term| &term.expr));
    check_exprs(returning.iter().flatten().map(|column| &column.expr));
    check_subqueries(non_from_clause_subqueries);
    if let Some(write_set_plan) = write_set_plan {
        check_select(&write_set_plan.select);
    }
}

fn check_tables<'a>(tables: impl IntoIterator<Item = &'a JoinedTable>) {
    for table in tables {
        let JoinedTable {
            op,
            unmatched_right_rows_plan,
            table,
            identifier: _,
            has_alias: _,
            internal_id: _,
            join_info: _,
            col_used_mask: _,
            column_use_counts: _,
            // Only the choice of an index reads these.
            expression_index_usages: _,
            namespace: _,
            indexed: _,
            plan_estimate: _,
            row_filter,
            permissions: _,
        } = table;
        check_operation(op);
        if let Table::FromClauseSubquery(subquery) = table {
            check_plan(&subquery.plan);
        }
        if let Some(plan) = unmatched_right_rows_plan {
            check_operation(&plan.operation);
            check_exprs(&plan.conditions);
            check_subqueries(&plan.subqueries);
        }
        check_exprs(row_filter.as_deref());
    }
}

/// Checks the values that a table read looks up in an index or passes to a virtual table.
fn check_operation(operation: &Operation) {
    match operation {
        Operation::Scan(Scan::VirtualTable { constraints, .. }) => check_exprs(constraints),
        Operation::Scan(
            Scan::BTreeTable { .. } | Scan::Subquery { .. } | Scan::RecursiveCteInput,
        ) => {}
        Operation::Search(Search::RowidEq { cmp_expr }) => check_exprs([cmp_expr]),
        Operation::Search(Search::Seek { seek_def, .. }) => check_seek(seek_def),
        Operation::Search(Search::InSeek { source, .. }) => check_in_values(source),
        Operation::IndexMethodQuery(query) => check_exprs(&query.arguments),
        // The join keys are terms of the WHERE clause.
        Operation::HashJoin(_) => {}
        Operation::MultiIndexScan(scan) => {
            for branch in &scan.branches {
                match &branch.access {
                    MultiIndexBranchAccess::Seek { seek_def } => check_seek(seek_def),
                    MultiIndexBranchAccess::InSeek { source } => check_in_values(source),
                }
                if let Some(residuals) = &branch.union_residuals {
                    check_exprs(&residuals.pre_filter_exprs);
                    check_exprs(&residuals.post_filter_exprs);
                }
            }
        }
    }
}

fn check_seek(seek: &SeekDef) {
    for SeekRangeConstraint {
        sort_order: _,
        nulls_order: _,
        eq,
        lower_bound,
        upper_bound,
        in_values,
    } in &seek.prefix
    {
        let bounds = [eq, lower_bound, upper_bound];
        check_exprs(bounds.into_iter().flatten().map(|(_, expr, _)| expr));
        if let Some(source) = in_values {
            check_in_values(source);
        }
    }
    for key in [&seek.start, &seek.end] {
        if let SeekKeyComponent::Expr(expr) = &key.last_component {
            check_exprs([expr]);
        }
    }
}

fn check_in_values(source: &InSeekSource) {
    if let InSeekSource::LiteralList { values, .. } = source {
        check_exprs(values);
    }
}

fn check_subqueries(subqueries: &[NonFromClauseSubquery]) {
    for subquery in subqueries {
        if let SubqueryState::Unevaluated { plan: Some(plan) } = &subquery.state {
            check_plan(plan);
        }
    }
}

/// Checks a LIMIT or an OFFSET. An untyped number is fine, because `emit_limit_counter` accepts
/// it. The optimizer adds `LIMIT 1` to EXISTS.
fn check_row_count(count: Option<&Expr>) {
    check_exprs(count.filter(|count| !matches!(count, Expr::Literal(Literal::Numeric(_)))));
}

fn check_exprs<'a>(exprs: impl IntoIterator<Item = &'a Expr>) {
    for expr in exprs {
        walk_expr(expr, &mut |node: &Expr| {
            assert!(
                !is_untyped_node(node),
                "the plan of a typed statement has the untyped node {node:?} in {expr:?}"
            );
            Ok(WalkControl::Continue)
        })
        .expect("the closure does not fail");
    }
}
