//! Checks that the optimized plan of a typed statement has no untyped nodes.
//!
//! Code generation panics on an untyped node only if it emits the node. This check also finds nodes
//! that are not emitted, such as a consumed WHERE term.

use crate::ast::{Expr, Literal};
use crate::schema::Table;
use crate::translate::emitter::Resolver;
use crate::translate::expr::{is_untyped_node, walk_expr, WalkControl};
use crate::translate::plan::{NonFromClauseSubquery, Plan, SelectPlan, SubqueryState};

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
        Plan::Delete(plan) => {
            check_exprs(plan.result_columns.iter().map(|column| &column.expr));
            check_exprs(plan.where_clause.iter().map(|term| &term.expr));
            check_subqueries(&plan.non_from_clause_subqueries);
            if let Some(rowset_plan) = &plan.rowset_plan {
                check_select(rowset_plan);
            }
        }
        Plan::Update(plan) => {
            check_exprs(plan.set_clauses.iter().map(|set| set.expr.as_ref()));
            check_exprs(plan.where_clause.iter().map(|term| &term.expr));
            check_exprs(plan.returning.iter().flatten().map(|column| &column.expr));
            check_subqueries(&plan.non_from_clause_subqueries);
            if let Some(write_set_plan) = &plan.write_set_plan {
                check_select(&write_set_plan.select);
            }
        }
    }
}

fn check_select(plan: &SelectPlan) {
    // The result columns of VALUES are only placeholders.
    if plan.values.is_empty() {
        check_exprs(plan.result_columns.iter().map(|column| &column.expr));
    }
    check_exprs(plan.values.iter().flatten().map(|value| value.as_ref()));
    check_exprs(plan.where_clause.iter().map(|term| &term.expr));
    if let Some(group_by) = &plan.group_by {
        check_exprs(&group_by.exprs);
        check_exprs(group_by.having.iter().flatten());
    }
    check_exprs(plan.order_by.iter().map(|(expr, _, _)| expr.as_ref()));
    check_exprs(
        plan.aggregates
            .iter()
            .flat_map(|aggregate| aggregate.computed_exprs()),
    );
    if let Some(window) = &plan.window {
        check_exprs(&window.partition_by);
        check_exprs(window.order_by.iter().map(|(expr, _, _)| expr));
    }
    check_row_count(plan.limit.as_deref());
    check_row_count(plan.offset.as_deref());
    check_subqueries(&plan.non_from_clause_subqueries);
    for table in plan.table_references.joined_tables() {
        if let Table::FromClauseSubquery(subquery) = &table.table {
            check_plan(&subquery.plan);
        }
        if let Some(plan) = &table.unmatched_right_rows_plan {
            check_exprs(&plan.conditions);
            check_subqueries(&plan.subqueries);
        }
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
