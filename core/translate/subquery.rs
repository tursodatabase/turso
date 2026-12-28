use crate::function::{AccumulatorFunc, AggFunc};
use crate::schema::ident::Ident;
use crate::translate::bind::BindContext;
use std::sync::Arc;

use crate::alloc::{TryClone, TursoSliceExt};
use crate::translate::expr_context::ExprContext;

use crate::ast::{self, SortOrder, SubqueryType, TableInternalId};
use rustc_hash::FxHashMap as HashMap;

use super::{
    emitter::{OperationMode, Resolver, TranslateCtx},
    plan::{Operation, QueryDestination, Search, SelectPlan},
    planner::TableMask,
};
use crate::dialect::{BinaryExprSide, KeyOrder, Strategy};
use crate::translate::collate::CollationSeq;
use crate::translate::expr::comparison_affinity;
use crate::translate::result_row::emit_columns_to_destination;
use crate::turso_assert;
use crate::{
    alloc::TursoIteratorExt,
    emit_explain,
    schema::{
        BTreeCharacteristics, BTreeTable, Column, FromClauseSubquery, Index, IndexColumn, Table,
    },
    translate::{
        aggregation::contains_aggregate,
        collate::in_subquery_collation,
        compound_select::{emit_program_for_compound_select, set_select_plan_destination},
        emitter::select::{
            emit_materialized_build_inputs, emit_program_for_select_with_resolver, emit_query,
        },
        eqp::{
            eqp_detail_for_rowid_search, eqp_detail_for_table_op, eqp_details_for_right_join,
            EqpDetail, EqpJoin, EqpSubquery, EqpSubqueryExec,
        },
        expr::{
            bind_names_and_subqueries, get_expr_affinity, in_operand_columns, translate_expr,
            walk_expr, walk_expr_mut, with_case_test, BindScope, QueryBindContext, WalkControl,
        },
        optimizer::optimize_select_plan,
        plan::{
            plan_has_outer_scope_dependency, plan_is_correlated, plan_reads_sequence_state,
            ColumnUsedMask, EvalAt, JoinInfo, JoinOrderMember, JoinedTable, NonFromClauseSubquery,
            Plan, SubqueryEvalPhase, SubqueryOrigin, SubqueryState, TableReferences,
        },
    },
    types::Value,
    util::parse_signed_number,
    vdbe::{
        builder::{CursorKey, CursorType, MaterializedCteInfo, ProgramBuilder, Subroutine},
        insn::Insn,
        CursorID,
    },
    Connection, Numeric, Result,
};

struct DirectMaterializedSubquery {
    index: Arc<Index>,
    affinity_str: Option<Arc<String>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum MaterializedFromClauseSubqueryStorage {
    TableBacked,
    DirectIndex,
}

enum FromClauseSubqueryExecutionMode {
    Coroutine,
    MaterializedTable,
    DirectMaterializedIndex(DirectMaterializedSubquery),
}

pub(super) fn materialized_from_clause_subquery_storage(
    subquery: &crate::schema::FromClauseSubquery,
) -> Option<MaterializedFromClauseSubqueryStorage> {
    match subquery.plan.select_query_destination() {
        Some(QueryDestination::EphemeralTable { .. }) => {
            Some(MaterializedFromClauseSubqueryStorage::TableBacked)
        }
        Some(QueryDestination::EphemeralIndex { .. }) => {
            Some(MaterializedFromClauseSubqueryStorage::DirectIndex)
        }
        _ => None,
    }
}

/// Whether a count of CTE references includes those in the bodies of other CTEs.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CteBodies {
    Skip,
    Count,
}

// Count the CTE reads in this query tree that can share one materialized
// result.
//
// Reads from correlated post-write RETURNING subqueries are skipped because
// they run once per updated row instead of once for the statement.
fn count_shared_cte_references(
    counts: &mut HashMap<usize, usize>,
    table_references: &TableReferences,
    non_from_clause_subqueries: &[NonFromClauseSubquery],
    bodies: CteBodies,
) {
    for table in table_references.joined_tables() {
        if let Table::FromClauseSubquery(from_clause_subquery) = &table.table {
            if let Some(cte_id) = from_clause_subquery.cte_id() {
                *counts.entry(cte_id).or_default() += 1;
                if bodies == CteBodies::Skip {
                    continue;
                }
            }
            count_shared_cte_references_in_plan(counts, from_clause_subquery.plan.as_ref(), bodies);
        }
    }

    for subquery in non_from_clause_subqueries {
        let SubqueryState::Unevaluated {
            plan: Some(subquery_plan),
        } = &subquery.state
        else {
            continue;
        };
        // A correlated RETURNING subquery runs after each updated row is
        // written, so its CTE reads must not be counted as part of the shared
        // pre-write snapshot used by earlier readers in the same statement.
        if subquery.origin.is_post_write_returning()
            && plan_has_outer_scope_dependency(subquery_plan)
        {
            continue;
        }
        count_shared_cte_references_in_plan(counts, subquery_plan, bodies);
    }
}

fn count_shared_cte_references_in_plan(
    counts: &mut HashMap<usize, usize>,
    plan: &Plan,
    bodies: CteBodies,
) {
    match plan {
        Plan::Select(select_plan) => count_shared_cte_references(
            counts,
            &select_plan.table_references,
            &select_plan.non_from_clause_subqueries,
            bodies,
        ),
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            for (select_plan, _) in left {
                count_shared_cte_references(
                    counts,
                    &select_plan.table_references,
                    &select_plan.non_from_clause_subqueries,
                    bodies,
                );
            }
            count_shared_cte_references(
                counts,
                &right_most.table_references,
                &right_most.non_from_clause_subqueries,
                bodies,
            );
        }
        Plan::RecursiveCte(recursive_cte) => {
            count_shared_cte_references_in_plan(counts, &recursive_cte.initial_query, bodies);
            count_shared_cte_references_in_plan(counts, &recursive_cte.recursive_query, bodies);
        }
        Plan::Delete(_) | Plan::Update(_) => {}
    }
}

/// Mark CTE references that must be materialized once and shared across
/// multiple reads of the same query tree.
pub(super) fn mark_shared_cte_materialization_requirements(
    table_references: &mut TableReferences,
    non_from_clause_subqueries: &mut [NonFromClauseSubquery],
) {
    let mut query_tree_counts = HashMap::default();
    count_shared_cte_references(
        &mut query_tree_counts,
        table_references,
        non_from_clause_subqueries,
        CteBodies::Count,
    );
    mark_shared_ctes_of_select(
        table_references,
        non_from_clause_subqueries,
        &query_tree_counts,
    );
}

/// The compound SELECT form of [mark_shared_cte_materialization_requirements]. The arms can
/// use the same CTE.
fn mark_shared_ctes_of_compound(plan: &mut Plan) {
    let mut query_tree_counts = HashMap::default();
    count_shared_cte_references_in_plan(&mut query_tree_counts, plan, CteBodies::Count);
    mark_shared_ctes_of_plan(plan, &query_tree_counts);
}

fn mark_shared_ctes_of_plan(plan: &mut Plan, query_tree_counts: &HashMap<usize, usize>) {
    match plan {
        Plan::Select(select_plan) => mark_shared_ctes_of_select(
            &mut select_plan.table_references,
            &mut select_plan.non_from_clause_subqueries,
            query_tree_counts,
        ),
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            for (select_plan, _) in left.iter_mut() {
                mark_shared_ctes_of_select(
                    &mut select_plan.table_references,
                    &mut select_plan.non_from_clause_subqueries,
                    query_tree_counts,
                );
            }
            mark_shared_ctes_of_select(
                &mut right_most.table_references,
                &mut right_most.non_from_clause_subqueries,
                query_tree_counts,
            );
        }
        Plan::RecursiveCte(recursive_cte) => {
            mark_shared_ctes_of_plan(&mut recursive_cte.initial_query, query_tree_counts);
            mark_shared_ctes_of_plan(&mut recursive_cte.recursive_query, query_tree_counts);
        }
        Plan::Delete(_) | Plan::Update(_) => {}
    }
}

/// `query_tree_counts` has the number of references to each CTE in the whole query tree. A CTE
/// that reads a sequence is shared when the tree has two of them, wherever they are, because
/// each read of the sequence can give a different row. Any other CTE is shared when this
/// SELECT and its subqueries have two references.
fn mark_shared_ctes_of_select(
    table_references: &mut TableReferences,
    non_from_clause_subqueries: &mut [NonFromClauseSubquery],
    query_tree_counts: &HashMap<usize, usize>,
) {
    let mut shared_ref_counts = HashMap::default();
    count_shared_cte_references(
        &mut shared_ref_counts,
        table_references,
        non_from_clause_subqueries,
        CteBodies::Skip,
    );
    let has_two = |counts: &HashMap<usize, usize>, cte_id| {
        counts.get(&cte_id).copied().unwrap_or_default() > 1
    };

    for table in table_references.joined_tables_mut().iter_mut() {
        if let Table::FromClauseSubquery(from_clause_subquery) = &mut table.table {
            let from_clause_subquery = Arc::make_mut(from_clause_subquery);
            let shared_materialization = from_clause_subquery.cte_id().is_some_and(|cte_id| {
                (has_two(&shared_ref_counts, cte_id)
                    || (has_two(query_tree_counts, cte_id)
                        && plan_reads_sequence_state(&from_clause_subquery.plan)))
                    && !plan_has_outer_scope_dependency(&from_clause_subquery.plan)
            });
            from_clause_subquery.set_shared_materialization(shared_materialization);
            if let Some(cte_id) = from_clause_subquery.cte_id() {
                tracing::trace!(
                    cte_id,
                    shared_ref_count = shared_ref_counts.get(&cte_id).copied().unwrap_or_default(),
                    shared_materialization,
                    outer_scope_dependency = plan_has_outer_scope_dependency(
                        &from_clause_subquery.plan,
                    ),
                    contains_nested_correlation = plan_is_correlated(&from_clause_subquery.plan),
                    identifier = %table.identifier,
                    "annotated CTE materialization requirements"
                );
            }
            mark_shared_ctes_of_plan(from_clause_subquery.plan.as_mut(), query_tree_counts);
        }
    }

    for subquery in non_from_clause_subqueries.iter_mut() {
        let SubqueryState::Unevaluated {
            plan: Some(subquery_plan),
        } = &mut subquery.state
        else {
            continue;
        };
        mark_shared_ctes_of_plan(subquery_plan, query_tree_counts);
    }
}

/// Plans the clauses of a bound SELECT arm, its FROM subqueries and then the
/// subqueries that the clauses of `plan` bound, in the order of the
/// clauses: WHERE, GROUP BY, HAVING, the result columns, ORDER BY, LIMIT,
/// OFFSET and the rows of VALUES. Each [ast::Expr::SubqueryResult] gets the registers or the cursor of
/// its subquery. A correlated subquery is evaluated after the tables of the
/// outer query that it reads are open; an uncorrelated one as early as its
/// clause allows. A bound subquery that no clause reads any more, as in an
/// ORDER BY that the planner dropped, is not planned.
#[turso_macros::trace_stack]
pub(super) fn plan_select_arm(
    program: &mut ProgramBuilder,
    plan: &mut SelectPlan,
    resolver: &Resolver,
) -> Result<()> {
    super::select::plan_bound_select(plan, resolver, program)?;
    plan_from_clause_subqueries(program, &mut plan.table_references, resolver)?;
    let mut bound = std::mem::take(&mut plan.non_from_clause_subqueries);
    let SelectPlan {
        table_references,
        where_clause,
        group_by,
        result_columns,
        order_by,
        limit,
        offset,
        non_from_clause_subqueries,
        aggregates,
        values,
        ..
    } = plan;
    let exprs = where_clause
        .iter_mut()
        .map(|t| &mut t.expr)
        .chain(group_by.iter_mut().flat_map(|g| {
            g.exprs
                .iter_mut()
                .chain(g.having.iter_mut().flat_map(|h| h.iter_mut()))
        }))
        .chain(result_columns.iter_mut().map(|c| &mut c.expr))
        .chain(order_by.iter_mut().map(|(e, _, _)| &mut **e))
        .chain(limit.iter_mut().map(|e| &mut **e))
        .chain(offset.iter_mut().map(|e| &mut **e))
        .chain(values.iter_mut().flatten().map(|e| &mut **e))
        // The aggregates of enclosing queries are not in this query's
        // expressions, and the copies in the list must get the same
        // registers as the expressions they were copied from.
        .chain(aggregates.iter_mut().flat_map(|a| {
            a.args
                .iter_mut()
                .chain(a.filter_expr.as_deref_mut())
                .chain(std::iter::once(&mut a.original_expr))
        }));
    plan_bound_subqueries(
        program,
        exprs,
        &mut bound,
        non_from_clause_subqueries,
        table_references,
        resolver,
    )?;

    assign_select_subquery_eval_phases(plan)?;
    save_group_values_of_direct_arguments(plan)?;
    mark_shared_cte_materialization_requirements(
        &mut plan.table_references,
        &mut plan.non_from_clause_subqueries,
    );

    update_column_used_masks(
        &mut plan.table_references,
        &mut plan.non_from_clause_subqueries,
    )?;
    Ok(())
}

/// Plans the bound subqueries that `exprs` read, in the order that `exprs`
/// read them, and moves them from `bound` to `planned`. Each
/// [ast::Expr::SubqueryResult] gets the registers or the cursor of its
/// subquery.
fn plan_bound_subqueries<'e>(
    program: &mut ProgramBuilder,
    exprs: impl Iterator<Item = &'e mut ast::Expr>,
    bound: &mut Vec<NonFromClauseSubquery>,
    planned: &mut Vec<NonFromClauseSubquery>,
    table_references: &mut TableReferences,
    resolver: &Resolver,
) -> Result<()> {
    // Only an expression that reads a subquery of `bound` or `planned` is
    // changed. Without these subqueries, the walks of `exprs` have no effect.
    if bound.is_empty() && planned.is_empty() {
        return Ok(());
    }
    let exprs: Vec<&mut ast::Expr> = exprs.collect();
    // The subqueries in the subqueries that `exprs` read are planned first, in
    // the order that they were bound, before the subqueries that contain
    // them.
    let mut read_ids = Vec::new();
    for expr in exprs.iter() {
        walk_expr(expr, &mut |e: &ast::Expr| -> Result<WalkControl> {
            if let ast::Expr::SubqueryResult { subquery_id, .. } = e {
                read_ids.push(*subquery_id);
            }
            Ok(WalkControl::Continue)
        })?;
    }
    for subquery in bound.iter_mut() {
        if !read_ids.contains(&subquery.internal_id) {
            continue;
        }
        let SubqueryState::Unevaluated { plan: Some(plan) } = &mut subquery.state else {
            unreachable!("a bound subquery has a plan");
        };
        plan_bound_query(program, plan, resolver)?;
    }
    for expr in exprs {
        walk_expr_mut(expr, &mut |e: &mut ast::Expr| {
            plan_subquery_result(program, e, bound, planned, table_references, resolver)
        })?;
    }
    Ok(())
}

fn plan_subquery_result(
    program: &mut ProgramBuilder,
    expr: &mut ast::Expr,
    bound: &mut Vec<NonFromClauseSubquery>,
    planned: &mut Vec<NonFromClauseSubquery>,
    table_references: &mut TableReferences,
    resolver: &Resolver,
) -> Result<WalkControl> {
    let ast::Expr::SubqueryResult {
        subquery_id,
        lhs,
        query_type,
        ..
    } = expr
    else {
        return Ok(WalkControl::Continue);
    };
    // The comparison of an IN needs the affinity of a scalar subquery on its
    // left side, so that one is planned first.
    if let Some(lhs) = lhs.as_deref_mut() {
        walk_expr_mut(lhs, &mut |e: &mut ast::Expr| {
            plan_subquery_result(program, e, bound, planned, table_references, resolver)
        })?;
    }
    if let Some(index) = bound.iter().position(|s| s.internal_id == *subquery_id) {
        let mut subquery = bound.remove(index);
        // The typer wrote the IN comparison into the node after name binding listed the subquery.
        if let (SubqueryType::In { tests, .. }, SubqueryType::In { tests: bound, .. }) =
            (&mut *query_type, &mut subquery.query_type)
        {
            *bound = std::mem::take(tests);
        }
        plan_bound_subquery(
            program,
            &mut subquery,
            lhs.as_deref_mut(),
            table_references,
            resolver,
        )?;
        planned.push(subquery);
    }
    if let Some(subquery) = planned.iter().find(|s| s.internal_id == *subquery_id) {
        read_subquery_output(query_type, &subquery.query_type);
    }
    Ok(WalkControl::SkipChildren)
}

/// Makes `query_type`, the type of a node that reads a subquery, read the registers or the cursor
/// in `output`. A node of a row value keeps its column and width, because several nodes can read
/// one subquery. Example: `SET (a, b) = (SELECT x, y ..)` has a node for x and a node for y.
pub(super) fn read_subquery_output(query_type: &mut SubqueryType, output: &SubqueryType) {
    if let (
        SubqueryType::RowValue {
            result_reg_start,
            row_count_reg,
            ..
        },
        SubqueryType::RowValue {
            result_reg_start: start,
            row_count_reg: count,
            ..
        },
    ) = (&mut *query_type, output)
    {
        *result_reg_start = *start;
        *row_count_reg = *count;
    } else {
        *query_type = output.clone();
    }
}

/// Plans a bound subquery and gives it the registers or the cursor of its
/// result. `lhs` is the left side of an IN subquery. `referenced_tables` are
/// the tables of the query that contains the subquery.
fn plan_bound_subquery(
    program: &mut ProgramBuilder,
    subquery: &mut NonFromClauseSubquery,
    lhs: Option<&mut ast::Expr>,
    referenced_tables: &TableReferences,
    resolver: &Resolver,
) -> Result<()> {
    let SubqueryState::Unevaluated { plan: Some(plan) } = &mut subquery.state else {
        unreachable!("a bound subquery has a plan");
    };
    // EXISTS only checks whether a row comes out, so SQLite drops the ORDER BY
    // of a compound (select.c, "dropping superfluous ORDER BY"). Each arm
    // drops its own in bind_expanded_select.
    if let (SubqueryType::Exists { .. }, Plan::CompoundSelect { order_by, .. }) =
        (&subquery.query_type, &mut **plan)
    {
        *order_by = None;
    }
    // A subquery that reads an aggregate of an enclosing query, such as a
    // copy of the alias of count(*), reads no column of it but still gets a
    // new value for each row of that query.
    let correlated = plan_has_outer_scope_dependency(plan) || subquery.reads_aggregate.is_some();
    if correlated {
        match subquery.origin {
            SubqueryOrigin::SelectLimitOffset => crate::bail_parse_error!(
                "correlated subqueries in LIMIT/OFFSET clause are not supported yet"
            ),
            SubqueryOrigin::ExprWithoutFromClause => crate::bail_parse_error!(
                "correlated subqueries in WHERE clause are not supported yet"
            ),
            _ => {}
        }
    }
    if !correlated || subquery.origin.is_write_statement() {
        optimize_subquery_plan(plan, resolver)?;
    }
    subquery.query_type = match subquery.query_type {
        SubqueryType::Exists { .. } => {
            let result_reg = program.alloc_register();
            set_select_plan_destination(
                plan,
                &QueryDestination::ExistsSubqueryResult { result_reg },
            );
            SubqueryType::Exists { result_reg }
        }
        SubqueryType::RowValue { .. } => finish_row_value_subquery_plan(program, plan, resolver)?,
        SubqueryType::Array { .. } => finish_array_subquery_plan(program, plan, resolver)?,
        SubqueryType::In { ref mut tests, .. } => finish_in_subquery_plan(
            program,
            plan,
            subquery.internal_id,
            lhs.expect("an IN subquery has a left side"),
            std::mem::take(tests),
            referenced_tables,
            resolver,
        )?,
    };
    subquery.correlated = correlated;
    Ok(())
}

/// Plans the subqueries of the expressions of the bound query `plan`. A
/// subquery of an expression is only bound with its query, and its own
/// subqueries are planned here, when its query plans it. So a subquery in a
/// clause that its query drops is never planned, as SQLite generates no code
/// for it.
pub(super) fn plan_bound_query(
    program: &mut ProgramBuilder,
    plan: &mut Plan,
    resolver: &Resolver,
) -> Result<()> {
    let Plan::CompoundSelect {
        left,
        right_most,
        limit,
        offset,
        ..
    } = plan
    else {
        return match plan {
            Plan::Select(plan) => plan_select_arm(program, plan, resolver),
            Plan::RecursiveCte(cte) => {
                plan_bound_query(program, &mut cte.initial_query, resolver)?;
                plan_bound_query(program, &mut cte.recursive_query, resolver)
            }
            Plan::CompoundSelect { .. } | Plan::Delete(_) | Plan::Update(_) => {
                unreachable!("only a SELECT, a compound SELECT or a recursive CTE is bound")
            }
        };
    };
    // The rightmost arm holds the subqueries of the LIMIT and OFFSET of the
    // compound, which its own clauses do not read.
    let mut ids = Vec::new();
    for expr in limit.iter().chain(offset.iter()) {
        walk_expr(expr, &mut |e: &ast::Expr| -> Result<WalkControl> {
            if let ast::Expr::SubqueryResult { subquery_id, .. } = e {
                ids.push(*subquery_id);
            }
            Ok(WalkControl::Continue)
        })?;
    }
    let (mut bound, arm_subqueries) = std::mem::take(&mut right_most.non_from_clause_subqueries)
        .into_iter()
        .partition(|s| ids.contains(&s.internal_id));
    right_most.non_from_clause_subqueries = arm_subqueries;
    for (arm, _) in left.iter_mut() {
        plan_select_arm(program, arm, resolver)?;
    }
    plan_select_arm(program, right_most, resolver)?;
    plan_bound_subqueries(
        program,
        limit.iter_mut().chain(offset.iter_mut()).map(|e| &mut **e),
        &mut bound,
        &mut right_most.non_from_clause_subqueries,
        &mut right_most.table_references,
        resolver,
    )?;
    mark_shared_ctes_of_compound(plan);
    Ok(())
}

/// Plans the subqueries in the FROM subqueries, CTEs and views of
/// `table_references`, which are only bound. The innermost layer of the
/// windows of a SELECT is one of these (see
/// [crate::translate::window::plan_windows]), so it is planned before the
/// query that reads it.
pub(super) fn plan_from_clause_subqueries(
    program: &mut ProgramBuilder,
    table_references: &mut TableReferences,
    resolver: &Resolver,
) -> Result<()> {
    for table in table_references.joined_tables_mut() {
        let Table::FromClauseSubquery(subquery) = &mut table.table else {
            continue;
        };
        // A copy of an alias value shares its FROM subqueries with the
        // original. Each copy plans its own subqueries.
        if crate::sync::Arc::get_mut(subquery).is_none() {
            *subquery = crate::sync::Arc::new(subquery.as_ref().try_clone()?);
        }
        let subquery = crate::sync::Arc::get_mut(subquery).expect("the subquery is not shared");
        plan_bound_query(program, &mut subquery.plan, resolver)?;
    }
    Ok(())
}

/// Gives a planned scalar or row-value subquery the registers of its result
/// and stops it after the rows its result needs.
fn finish_row_value_subquery_plan(
    program: &mut ProgramBuilder,
    plan: &mut Plan,
    resolver: &Resolver,
) -> Result<SubqueryType> {
    let reg_count = plan.select_result_columns().len();
    let reg_start = program.alloc_registers(reg_count);

    // An aggregate without GROUP BY returns one row, so it needs no row count.
    let is_single_row_aggregate = matches!(&plan, Plan::Select(plan)
        if !plan.aggregates.is_empty()
            && plan.group_by.as_ref().is_none_or(|gb| gb.exprs.is_empty())
            && plan.window.is_none());
    let row_count_reg = (resolver
        .facts()
        .queries
        .rejects_scalar_subquery_with_several_rows
        && !is_single_row_aggregate)
        .then(|| program.alloc_register());
    set_select_plan_destination(
        plan,
        &QueryDestination::RowValueSubqueryResult {
            result_reg_start: reg_start,
            num_regs: reg_count,
            row_count_reg,
        },
    );
    let limit = plan
        .select_limit_mut()
        .expect("a scalar subquery is a SELECT");

    let numeric = |n: i64| Box::new(ast::Expr::Literal(ast::Literal::Numeric(n.to_string())));
    let query_type = SubqueryType::RowValue {
        result_reg_start: reg_start,
        num_regs: reg_count,
        column: 0,
        row_count_reg,
    };
    if resolver.facts().queries.limit_offset_evaluation
        == crate::dialect::LimitOffsetEvaluation::ByDialect
        && limit.is_some()
    {
        // The dialect evaluates the LIMIT, because PostgreSQL rejects `LIMIT -1`. The row
        // counter code lowers it afterwards.
        return Ok(query_type);
    }
    // When a second row is an error, the subquery stops after the second row:
    // LIMIT 0 and LIMIT 1 stay, and any other LIMIT (a negative one means no limit)
    // becomes 2, as `CASE X WHEN 0 THEN 0 WHEN 1 THEN 1 ELSE 2 END`.
    // Otherwise RowValue subqueries are satisfied after at most 1 row has been returned,
    // as they are used in comparisons with a scalar or a tuple of scalars like (x,y) = (SELECT ...) or x = (SELECT ...).
    // Like SQLite, an existing LIMIT X becomes X != 0, with the 0 given NUMERIC
    // affinity so that a text '0' also means no rows. Integer literals are folded here.
    if row_count_reg.is_some() {
        *limit = Some(match limit.take() {
            None => numeric(2),
            Some(expr) => match parse_signed_number(&expr) {
                Ok(Value::Numeric(Numeric::Integer(v))) => {
                    numeric(if (0..2).contains(&v) { v } else { 2 })
                }
                _ => Box::new(ast::Expr::Case {
                    base: Some(expr),
                    when_then_pairs: vec![(numeric(0), numeric(0)), (numeric(1), numeric(1))],
                    else_expr: Some(numeric(2)),
                }),
            },
        });
    } else {
        *limit = Some(match limit.take() {
            None => numeric(1),
            Some(expr) => match parse_signed_number(&expr) {
                Ok(Value::Numeric(Numeric::Integer(v))) => numeric((v != 0) as i64),
                _ => Box::new(ast::Expr::Binary(
                    expr,
                    ast::Operator::NotEquals,
                    Box::new(ast::Expr::cast(
                        ast::Expr::Literal(ast::Literal::Numeric("0".to_string())),
                        Some(ast::Type {
                            namespace: None,
                            name: "NUMERIC".to_string(),
                            size: None,
                            array_dimensions: 0,
                        }),
                    )),
                )),
            },
        });
    }
    Ok(query_type)
}

/// Sets the array register of a planned `ARRAY(subquery)` and the dialect aggregate that adds
/// each row to the array. Unlike a scalar subquery, the rows are not limited.
fn finish_array_subquery_plan(
    program: &mut ProgramBuilder,
    plan: &mut Plan,
    resolver: &Resolver,
) -> Result<SubqueryType> {
    let typer = resolver.catalog.typer();
    let [column] = crate::translate::typing::result_value_types(plan)[..] else {
        unreachable!("the typer refuses an ARRAY subquery that has more than one column")
    };
    // The array has the column's type. Only the dialect knows that array type.
    let aggregate = Arc::new(crate::dialect::DialectAggregate {
        site: crate::dialect::CallSite {
            function: None,
            arguments: vec![column],
            result: column,
            input_collation: ast::CollationId::NONE,
        },
        direct_count: 0,
        func: typer.agg_func(crate::dialect::AggregateRequest::ArraySubLink { column })?,
    });
    let result_reg = program.alloc_register();
    set_select_plan_destination(
        plan,
        &QueryDestination::ArraySubqueryResult {
            result_reg,
            aggregate,
        },
    );
    Ok(SubqueryType::Array { result_reg })
}

/// Gives a planned IN subquery the ephemeral index that its rows go into.
/// Before that, a typed dialect checks the comparison.
/// - `tests`: the comparison for each column. Empty without a typer.
fn finish_in_subquery_plan(
    program: &mut ProgramBuilder,
    plan: &mut Plan,
    subquery_id: TableInternalId,
    lhs: &mut ast::Expr,
    tests: Vec<ast::InSubqueryColumnTest>,
    referenced_tables: &TableReferences,
    resolver: &Resolver,
) -> Result<SubqueryType> {
    // The column types come from the typer. Without a typer they are None.
    let types = plan.result_value_types();
    let typed_key_collations = match &types {
        Some(types) => {
            turso_assert!(
                tests.len() == types.len(),
                "the typer compares each column of an IN subquery"
            );
            Some(typed_in_subquery_collations(
                lhs,
                referenced_tables,
                &tests,
                resolver,
            )?)
        }
        None => {
            resolver
                .typing
                .assert_no_untyped_result_columns(plan.select_result_columns());
            None
        }
    };
    let typed = typed_key_collations.is_some();
    let lhs = &*lhs;
    let result_columns = plan.select_result_columns();
    let table_references = plan.select_table_references();
    // e.g. (x,y) IN (SELECT ...)
    // or x IN (SELECT ...)
    let lhs_columns = in_operand_columns(lhs)?;
    let lhs_column_count = lhs_columns.len();
    if lhs_column_count != result_columns.len() {
        crate::bail_parse_error!(
            "sub-select returns {} columns - expected {lhs_column_count}",
            result_columns.len()
        );
    }
    // "x IN (SELECT y ...)" compares x and y like "x = y" does, so
    // the ephemeral index uses the collation of that comparison
    // for its NotFound/Found probes.
    let mut affinity_chars = String::with_capacity(lhs_column_count);
    let mut lhs_exprs = Vec::with_capacity(lhs_column_count);
    for (i, lhs_expr) in lhs_columns.into_iter().enumerate() {
        lhs_exprs.push(lhs_expr);
        if typed {
            // Typed values get no SQLite affinity.
            affinity_chars.push(crate::vdbe::affinity::Affinity::Blob.aff_mask());
            continue;
        }
        let lhs_affinity = get_expr_affinity(
            lhs_expr,
            &ExprContext::new(Some(referenced_tables), resolver),
        );
        affinity_chars.push(
            comparison_affinity(
                &result_columns[i].expr,
                lhs_affinity,
                &ExprContext::new(Some(table_references), resolver),
            )
            .aff_mask(),
        );
    }
    let in_affinity_str: Arc<String> = Arc::new(affinity_chars);

    let columns = result_columns
        .iter()
        .enumerate()
        .map(|(i, c)| {
            // A scan reads every stored row, so the order of the index does not matter.
            let collation = if let Some(collations) = &typed_key_collations {
                collations
                    .as_ref()
                    .map_or(CollationSeq::BINARY, |collations| collations[i].clone())
            } else {
                in_subquery_collation(lhs_exprs[i], Some(referenced_tables), plan, i, resolver)?
            };
            Ok::<_, crate::LimboError>(IndexColumn {
                name: c.name(table_references).unwrap_or("").to_string(),
                order: SortOrder::Asc,
                nulls_order: None,
                pos_in_table: i,
                collation,
                explicit_collation: None,
                default: None,
                expr: None,
            })
        })
        .try_collect::<Result<crate::alloc::Vec<_>>>()??;

    let ephemeral_index = Arc::new(Index {
        columns,
        name: Ident::internal(format!("ephemeral_index_where_sub_{subquery_id}")),
        table_name: String::new(),
        ephemeral: true,
        has_rowid: false,
        root_page: 0,
        unique: false,
        where_clause: None,
        prefilter: None,
        index_method: None,
        on_conflict: None,
        constraint_name: None,
        bound: None,
    });

    let cursor_id = program.alloc_cursor_id(CursorType::BTreeIndex(ephemeral_index.clone()));

    *plan.select_query_destination_mut().unwrap() = QueryDestination::EphemeralIndex {
        cursor_id,
        index: ephemeral_index,
        affinity_str: Some(in_affinity_str.clone()),
        is_delete: false,
    };
    Ok(SubqueryType::In {
        cursor_id,
        affinity_str: in_affinity_str,
        tests,
        scan: matches!(typed_key_collations, Some(None)),
    })
}

/// Returns the collation of each ephemeral index column for a typed `lhs IN (subquery)`, or None
/// when an index search cannot run the typer's `=` of each column and the probe must call it on
/// each stored row.
// FIXME(pg-opfamily): SLOW. None makes `date_col IN (SELECT timestamp_col ..)` read every stored
// row for each left value. An index search compares the left value with the stored values as if
// both had one type. It must use PostgreSQL's comparison function for the two types, such as
// `date_cmp_timestamp`. See https://github.com/tursodatabase/turso/issues/14119
fn typed_in_subquery_collations(
    lhs: &ast::Expr,
    referenced_tables: &TableReferences,
    tests: &[ast::InSubqueryColumnTest],
    resolver: &Resolver,
) -> Result<Option<Vec<CollationSeq>>> {
    let typing = resolver.typing.typer();
    let typer = resolver.catalog.typer();
    let lhs_columns = in_operand_columns(lhs)?;
    turso_assert!(
        lhs_columns.len() == tests.len(),
        "the typer compares each field of the left side with one column"
    );
    let mut collations = Vec::with_capacity(tests.len());
    for (lhs, test) in lhs_columns.into_iter().zip(tests) {
        let search = |key: ast::ValueType, key_side: BinaryExprSide| -> Result<Option<KeyOrder>> {
            Ok(typer
                .key_search(test.operator, test.input_collation, key, key_side)?
                .filter(|search| search.strategy == Strategy::Equal)
                .map(|search| search.order))
        };
        // The optimizer can also search an index on the left side with each stored value,
        // so a search keyed on the left side must run the operator too.
        let stored = typing.value_type(&test.value, None);
        let left = typing.value_type(lhs, Some(referenced_tables));
        let (Some(order), Some(_)) = (
            search(stored, BinaryExprSide::Rhs)?,
            search(left, BinaryExprSide::Lhs)?,
        ) else {
            return Ok(None);
        };
        collations.push(crate::translate::collate::key_order_collation(
            typer, stored, order,
        )?);
    }
    Ok(Some(collations))
}

/// Assigns registers and cursors to the bound subqueries of a statement clause.
pub(super) fn plan_clause_subqueries<'e>(
    program: &mut ProgramBuilder,
    non_from_clause_subqueries: &mut Vec<NonFromClauseSubquery>,
    table_references: &mut TableReferences,
    exprs: impl Iterator<Item = &'e mut ast::Expr>,
    mut bound: Vec<NonFromClauseSubquery>,
    resolver: &Resolver,
) -> Result<()> {
    plan_bound_subqueries(
        program,
        exprs,
        &mut bound,
        non_from_clause_subqueries,
        table_references,
        resolver,
    )?;
    update_column_used_masks(table_references, non_from_clause_subqueries)
}

/// Binds the names and the subqueries of the rows of a VALUES clause. The
/// subqueries go to `bound`, and are planned with the query.
#[allow(clippy::vec_box)]
pub(super) fn bind_subqueries_from_values(
    binder: &mut BindContext<'_>,
    bound: &mut Vec<NonFromClauseSubquery>,
    table_references: &mut TableReferences,
    values: &mut [Vec<Box<ast::Expr>>],
    scope: &BindScope,
    resolver: &Resolver,
    connection: &Arc<Connection>,
) -> Result<()> {
    let query = QueryBindContext::default();
    // Like SQLite, a row of VALUES is bound as the result columns of a
    // SELECT. VALUES computes no aggregate of its own, so only an aggregate
    // of an enclosing query can be in it.
    let scope = BindScope {
        clause: SubqueryOrigin::SelectList,
        query: Some(&query),
        allows_aggregates: true,
        // The VALUES list or the INSERT that reads it sets the types.
        completion: crate::translate::expr::FinishMode::ByCaller,
        ..*scope
    };
    for expr in values.iter_mut().flatten() {
        bind_names_and_subqueries(
            expr,
            Some(table_references),
            &scope,
            resolver,
            binder,
            connection,
        )?;
    }
    bound.extend(query.subqueries.into_inner());
    Ok(())
}

/// Binds the subqueries in RETURNING expressions.
/// This is used by INSERT, UPDATE, and DELETE statements with RETURNING clauses.
/// It refuses a TABLE.* term before it binds the list, so callers never see one.
#[turso_macros::trace_stack]
pub(super) fn bind_returning(
    binder: &mut BindContext<'_>,
    table_references: &mut TableReferences,
    returning: &mut [ast::ResultColumn],
    scope: &BindScope,
    resolver: &Resolver,
    connection: &Arc<Connection>,
) -> Result<BoundReturning> {
    // SQLite resolves the names of the list first, then expands it
    // (trigger.c, sqlite3ExpandReturning). The expansion refuses TABLE.*,
    // and its message replaces the message of a name error, as each
    // sqlite3ErrorMsg replaces the one before it. So the TABLE.* error wins
    // over every error of binding the list, in any order of the terms.
    if returning
        .iter()
        .any(|rc| matches!(rc, ast::ResultColumn::TableStar(_)))
    {
        crate::bail_parse_error!("RETURNING may not use \"TABLE.*\" wildcards");
    }
    // SQLite's RETURNING reads the row the statement wrote, from registers,
    // as a pseudo table (NC_UBaseReg). PostgreSQL's RETURNING reads the FROM
    // entry of the target. A statement without RETURNING binds no names, so
    // it needs no pseudo tables.
    let returned_row: Vec<_> =
        if !returning.is_empty() && resolver.facts().names.returning_uses_table_name {
            table_references
                .joined_tables()
                .iter()
                .map(|table| table.internal_id)
                .collect()
        } else {
            Vec::new()
        };
    let query = QueryBindContext::default();
    let scope = BindScope {
        clause: SubqueryOrigin::DmlReturning,
        query: Some(&query),
        pseudo_tables: &returned_row,
        // The list is complete when all its terms are bound.
        completion: crate::translate::expr::FinishMode::ByCaller,
        ..*scope
    };
    for expr in returning_exprs(returning) {
        bind_names_and_subqueries(
            expr,
            Some(table_references),
            &scope,
            resolver,
            binder,
            connection,
        )?;
    }
    resolver
        .typing
        .finish_returning_list(returning, table_references)?;
    let subqueries = query.subqueries.into_inner();
    let columns =
        super::expr::process_returning_clause(returning, table_references, &subqueries, resolver)?;
    Ok(BoundReturning {
        columns,
        subqueries,
    })
}

pub(super) struct BoundReturning {
    pub(super) columns: Vec<super::plan::ResultSetColumn>,
    pub(super) subqueries: Vec<NonFromClauseSubquery>,
}

impl BoundReturning {
    pub(super) fn plan(
        &mut self,
        program: &mut ProgramBuilder,
        tables: &mut TableReferences,
        resolver: &Resolver,
    ) -> Result<()> {
        let bound = std::mem::take(&mut self.subqueries);
        plan_clause_subqueries(
            program,
            &mut self.subqueries,
            tables,
            self.columns.iter_mut().map(|column| &mut column.expr),
            bound,
            resolver,
        )
    }
}

fn returning_exprs(returning: &mut [ast::ResultColumn]) -> impl Iterator<Item = &mut ast::Expr> {
    returning.iter_mut().filter_map(|column| match column {
        ast::ResultColumn::Expr(expr, _) => Some(expr.as_mut()),
        ast::ResultColumn::Star => None,
        ast::ResultColumn::TableStar(_) => unreachable!("bind_returning rejects TABLE.*"),
    })
}

/// Binds and plans the subqueries in an expression that has no FROM clause,
/// such as a trigger WHEN clause or a VACUUM INTO path, so there are no outer
/// query references. Trigger NEW/OLD references should already be rewritten
/// to Expr::Register. `root` is the scope that the expression starts from.
#[turso_macros::trace_stack]
pub(super) fn plan_subqueries_in_expr_without_from_clause(
    program: &mut ProgramBuilder,
    non_from_clause_subqueries: &mut Vec<NonFromClauseSubquery>,
    expr: &mut ast::Expr,
    root: &BindScope,
    resolver: &Resolver,
    connection: &Arc<Connection>,
) -> Result<()> {
    let mut tables = TableReferences::new_empty();
    let query = QueryBindContext::default();
    let scope = BindScope {
        clause: SubqueryOrigin::ExprWithoutFromClause,
        query: Some(&query),
        ..*root
    };
    bind_names_and_subqueries(
        expr,
        Some(&mut tables),
        &scope,
        resolver,
        &mut program.binding(),
        connection,
    )?;
    plan_clause_subqueries(
        program,
        non_from_clause_subqueries,
        &mut tables,
        std::iter::once(expr),
        query.subqueries.into_inner(),
        resolver,
    )
}

/// Optimize each SELECT of a subquery plan.
fn optimize_subquery_plan(plan: &mut Plan, resolver: &Resolver) -> Result<()> {
    match plan {
        Plan::Select(select_plan) => optimize_select_plan(select_plan, resolver),
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            optimize_select_plan(right_most, resolver)?;
            for (select_plan, _) in left.iter_mut() {
                optimize_select_plan(select_plan, resolver)?;
            }
            Ok(())
        }
        _ => unreachable!("prepare_select_plan cannot return Delete/Update"),
    }
}

/// We make decisions about when to evaluate expressions or whether to use covering indexes based on
/// which columns of a table have been referenced.
/// Since subquery nesting is arbitrarily deep, a reference to a column must propagate recursively
/// up to the parent. Example:
///
/// SELECT * FROM t WHERE EXISTS (SELECT * FROM u WHERE EXISTS (SELECT * FROM v WHERE v.foo = t.foo))
///
/// In this case, t.foo is referenced in the innermost subquery, so the top level query must be notified
/// that t.foo has been used.
fn update_column_used_masks(
    table_refs: &mut TableReferences,
    subqueries: &mut [NonFromClauseSubquery],
) -> Result<()> {
    fn propagate_outer_refs_from_select_plan(
        table_refs: &mut TableReferences,
        plan: &SelectPlan,
    ) -> Result<()> {
        for child_outer_query_ref in plan
            .table_references
            .outer_query_refs()
            .iter()
            .filter(|t| t.is_used())
        {
            if let Some(joined_table) =
                table_refs.find_joined_table_by_internal_id_mut(child_outer_query_ref.internal_id)
            {
                // Propagate column_use_counts so that expression index coverage
                // checks see the additional references from correlated subqueries.
                // Without this, apply_expression_index_coverage() may conclude that
                // all uses of a column are satisfied by an expression index when in
                // fact the correlated subquery needs the column directly.
                for col_idx in child_outer_query_ref.col_used_mask.iter() {
                    if col_idx >= joined_table.column_use_counts.len() {
                        joined_table.column_use_counts.resize(col_idx + 1, 0);
                    }
                    joined_table.column_use_counts[col_idx] += 1;
                }
                joined_table
                    .col_used_mask
                    .union_with(&child_outer_query_ref.col_used_mask)?;
            }
            if let Some(outer_query_ref) = table_refs
                .find_outer_query_ref_by_internal_id_mut(child_outer_query_ref.internal_id)
            {
                outer_query_ref
                    .col_used_mask
                    .union_with(&child_outer_query_ref.col_used_mask)?;
                outer_query_ref.rowid_referenced |= child_outer_query_ref.rowid_referenced;
            }
        }

        for joined_table in plan.table_references.joined_tables().iter() {
            if let Table::FromClauseSubquery(from_clause_subquery) = &joined_table.table {
                propagate_outer_refs_from_plan(table_refs, from_clause_subquery.plan.as_ref())?;
            }
        }
        Ok(())
    }

    fn propagate_outer_refs_from_plan(table_refs: &mut TableReferences, plan: &Plan) -> Result<()> {
        match plan {
            Plan::Select(select_plan) => {
                propagate_outer_refs_from_select_plan(table_refs, select_plan)?;
            }
            Plan::CompoundSelect {
                left, right_most, ..
            } => {
                for (select_plan, _) in left.iter() {
                    propagate_outer_refs_from_select_plan(table_refs, select_plan)?;
                }
                propagate_outer_refs_from_select_plan(table_refs, right_most)?;
            }
            Plan::RecursiveCte(recursive_cte) => {
                propagate_outer_refs_from_plan(table_refs, &recursive_cte.initial_query)?;
                propagate_outer_refs_from_plan(table_refs, &recursive_cte.recursive_query)?;
            }
            Plan::Delete(_) | Plan::Update(_) => {
                return Err(crate::LimboError::InternalError(
                    "DELETE/UPDATE plans should not appear in FROM clause subqueries".into(),
                ));
            }
        }
        Ok(())
    }

    for subquery in subqueries.iter_mut() {
        let SubqueryState::Unevaluated { plan } = &mut subquery.state else {
            return Err(crate::LimboError::InternalError(
                "subquery has already been evaluated".into(),
            ));
        };
        let Some(child_plan) = plan.as_mut() else {
            return Err(crate::LimboError::InternalError(
                "subquery has no plan".into(),
            ));
        };

        propagate_outer_refs_from_plan(table_refs, child_plan)?;
    }

    // Collect raw plan pointers to avoid cloning while sidestepping borrow rules.
    let from_clause_plans = table_refs
        .joined_tables()
        .iter()
        .filter_map(|t| match &t.table {
            Table::FromClauseSubquery(from_clause_subquery) => {
                Some(from_clause_subquery.plan.as_ref() as *const Plan)
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    for plan in from_clause_plans {
        // SAFETY: plans live within table_refs for the duration of this function.
        let plan = unsafe { &*plan };
        propagate_outer_refs_from_plan(table_refs, plan)?;
    }
    Ok(())
}

/// Recursively pre-materialize all multi-ref CTEs in a plan tree.
/// This must be called BEFORE emitting any coroutines to ensure CTEs referenced
/// inside coroutines have their cursors opened at the top level.
fn pre_materialize_multi_ref_ctes(
    program: &mut ProgramBuilder,
    plan: &mut Plan,
    t_ctx: &mut TranslateCtx,
) -> Result<()> {
    match plan {
        Plan::Select(select_plan) => {
            pre_materialize_multi_ref_ctes_in_select_plan(program, select_plan, t_ctx)?;
        }
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            for (select_plan, _) in left.iter_mut() {
                pre_materialize_multi_ref_ctes_in_select_plan(program, select_plan, t_ctx)?;
            }
            pre_materialize_multi_ref_ctes_in_select_plan(program, right_most, t_ctx)?;
        }
        Plan::RecursiveCte(recursive_cte) => {
            pre_materialize_multi_ref_ctes(program, &mut recursive_cte.initial_query, t_ctx)?;
            pre_materialize_multi_ref_ctes(program, &mut recursive_cte.recursive_query, t_ctx)?;
        }
        Plan::Delete(_) | Plan::Update(_) => {}
    }
    Ok(())
}

fn pre_materialize_multi_ref_ctes_in_select_plan(
    program: &mut ProgramBuilder,
    plan: &mut SelectPlan,
    t_ctx: &mut TranslateCtx,
) -> Result<()> {
    pre_materialize_multi_ref_ctes_in_tables(
        program,
        &mut plan.table_references,
        t_ctx,
        QueryLevel::Nested,
    )?;
    pre_materialize_multi_ref_ctes_in_non_from_subqueries(
        program,
        &mut plan.non_from_clause_subqueries,
        t_ctx,
    )
}

fn pre_materialize_multi_ref_ctes_in_non_from_subqueries(
    program: &mut ProgramBuilder,
    subqueries: &mut [NonFromClauseSubquery],
    t_ctx: &mut TranslateCtx,
) -> Result<()> {
    for subquery in subqueries.iter_mut() {
        let SubqueryState::Unevaluated {
            plan: Some(subquery_plan),
        } = &mut subquery.state
        else {
            continue;
        };
        pre_materialize_multi_ref_ctes(program, subquery_plan.as_mut(), t_ctx)?;
    }
    Ok(())
}

fn pre_materialize_multi_ref_ctes_in_tables(
    program: &mut ProgramBuilder,
    tables: &mut TableReferences,
    t_ctx: &mut TranslateCtx,
    query_level: QueryLevel,
) -> Result<()> {
    for table_reference in tables.joined_tables_mut().iter_mut() {
        if let Table::FromClauseSubquery(from_clause_subquery) = &mut table_reference.table {
            let from_clause_subquery = Arc::make_mut(from_clause_subquery);
            // First, recursively process nested plans
            pre_materialize_multi_ref_ctes(program, from_clause_subquery.plan.as_mut(), t_ctx)?;

            // Then check if THIS CTE should be materialized
            if let Some(cte_id) = from_clause_subquery.cte_id() {
                if program.get_materialized_cte(cte_id).is_some() {
                    continue;
                }
                let reads_a_row_of_an_outer_query = query_level == QueryLevel::Nested
                    && plan_has_outer_scope_dependency(&from_clause_subquery.plan);
                if from_clause_subquery.requires_table_materialization()
                    && !reads_a_row_of_an_outer_query
                    && !plan_is_correlated(&from_clause_subquery.plan)
                {
                    tracing::trace!(
                        cte_id,
                        identifier = %table_reference.identifier,
                        "pre-materializing shared CTE"
                    );
                    let (result_columns_start, cursor_id, shared_table) = program
                        .with_materialization_eqp(
                            Some(cte_id),
                            &from_clause_subquery.name,
                            |program| {
                                emit_materialized_subquery_table(
                                    program,
                                    from_clause_subquery.plan.as_mut(),
                                    t_ctx,
                                    &from_clause_subquery.columns,
                                    TableFill::Once,
                                )
                            },
                        )?;
                    let cte_info =
                        shared_table.expect("an uncorrelated CTE is filled by a subroutine");
                    from_clause_subquery.materialized_cursor_id = Some(cursor_id);
                    program.register_materialized_cte(cte_id, cte_info);
                    from_clause_subquery.result_columns_start_reg = Some(result_columns_start);
                    program
                        .set_subquery_result_reg(table_reference.internal_id, result_columns_start);
                }
            }
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QueryLevel {
    Current,
    Nested,
}

/// Describe how a FROM-clause subquery reference will be executed, for
/// EXPLAIN QUERY PLAN consumers. Returns None for plain tables.
fn eqp_subquery_info(
    table_reference: &JoinedTable,
    execution_mode: Option<&FromClauseSubqueryExecutionMode>,
    reuses_materialized_cte: bool,
) -> Option<EqpSubquery> {
    let Table::FromClauseSubquery(from_clause_subquery) = &table_reference.table else {
        return None;
    };
    let cte_id = from_clause_subquery.cte_id();
    let exec = if reuses_materialized_cte {
        EqpSubqueryExec::MaterializedReuse
    } else {
        match execution_mode {
            Some(FromClauseSubqueryExecutionMode::Coroutine) | None => EqpSubqueryExec::Coroutine,
            Some(FromClauseSubqueryExecutionMode::MaterializedTable) => {
                EqpSubqueryExec::Materialized
            }
            Some(FromClauseSubqueryExecutionMode::DirectMaterializedIndex(_)) => {
                EqpSubqueryExec::IndexedMaterialized
            }
        }
    };
    Some(EqpSubquery {
        exec,
        cte_id,
        recursive: matches!(from_clause_subquery.plan.as_ref(), Plan::RecursiveCte(_)),
    })
}

fn choose_from_clause_subquery_execution_mode(
    operation: &Operation,
    from_clause_subquery: &crate::schema::FromClauseSubquery,
    from_clause_has_right_or_full_join: bool,
    coroutine_would_rerun: bool,
) -> FromClauseSubqueryExecutionMode {
    if from_clause_has_right_or_full_join {
        // SQLite does not use a coroutine in a FROM list with RIGHT or FULL JOIN.
        // Its unmatched-row pass can scan a source again after the main loop.
        return FromClauseSubqueryExecutionMode::MaterializedTable;
    }

    let needs_materialized_seek = matches!(
        operation,
        Operation::Search(Search::Seek {
            index: Some(index), ..
        }) if index.ephemeral
    );

    // Compound SELECTs still need their own internal ephemeral indexes for
    // UNION/INTERSECT/EXCEPT bookkeeping. Reusing the subquery's synthesized
    // seek index as the storage target would collapse those roles together and
    // break set-operation semantics, so keep the direct-index fast path limited
    // to simple SELECT plans.
    let can_direct_materialize_index = from_clause_subquery.supports_direct_index_materialization();

    match operation {
        Operation::Search(Search::Seek {
            index: Some(index),
            seek_def,
        }) if index.ephemeral && can_direct_materialize_index => {
            FromClauseSubqueryExecutionMode::DirectMaterializedIndex(DirectMaterializedSubquery {
                index: index.clone(),
                affinity_str: super::plan::synthesized_seek_affinity_str(index, seek_def),
            })
        }
        _ if needs_materialized_seek => FromClauseSubqueryExecutionMode::MaterializedTable,
        _ if from_clause_subquery.requires_table_materialization() || coroutine_would_rerun => {
            FromClauseSubqueryExecutionMode::MaterializedTable
        }
        _ => FromClauseSubqueryExecutionMode::Coroutine,
    }
}

/// Emit the subqueries contained in the FROM clause.
/// This is done first so the results can be read in the main query loop.
pub(super) fn emit_from_clause_subqueries(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    tables: &mut TableReferences,
    join_order: &[JoinOrderMember],
) -> Result<()> {
    let (visit_order, outer_table_set) =
        from_clause_visit_order(program, t_ctx, tables, join_order)?;
    let from_clause_has_right_or_full_join = tables.has_right_or_full_join();

    for table_index in visit_order {
        emit_from_clause_table(
            program,
            t_ctx,
            tables,
            join_order,
            table_index,
            from_clause_has_right_or_full_join,
            &outer_table_set,
        )?;
    }

    explain_right_join_passes(program, tables);
    Ok(())
}

/// Returns the order in which the tables of a FROM clause are visited, and the
/// set of tables that are the inner side of an outer join. It also emits
/// bytecode: the ConstantRow line of the EXPLAIN output, and the code that
/// pre-materializes the CTEs. This function is not inlined, so that its values
/// are not in the frame of [emit_from_clause_subqueries] while the subqueries
/// are emitted.
#[inline(never)]
fn from_clause_visit_order(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    tables: &mut TableReferences,
    join_order: &[JoinOrderMember],
) -> Result<(smallvec::SmallVec<[usize; 2]>, TableMask)> {
    if tables.joined_tables().is_empty() {
        emit_explain!(program, false, EqpDetail::ConstantRow);
    }

    // FIRST PASS: Pre-materialize all recursively reachable multi-ref / hinted CTEs
    // before any coroutine bodies are emitted. Otherwise a coroutine could try to
    // OpenDup a CTE whose backing table has not been created yet.
    pre_materialize_multi_ref_ctes_in_tables(program, tables, t_ctx, QueryLevel::Current)?;

    // Most queries read one or two tables, which the list keeps inline. It
    // takes 24 bytes, as a Vec does.
    let mut visit_order: smallvec::SmallVec<[usize; 2]> = join_order
        .iter()
        .map(|member| member.original_idx)
        .collect();
    let mut visit_set: TableMask = visit_order.iter().copied().try_collect()?;
    for table in tables.joined_tables().iter() {
        if let Operation::HashJoin(hash_join_op) = &table.op {
            let build_idx = hash_join_op.build_table_idx;
            if visit_set.get(build_idx)
                || t_ctx
                    .materialized_build_inputs
                    .get(&build_idx)
                    .is_some_and(|input| !input.requires_build_table())
            {
                continue;
            }
            visit_order.push(build_idx);
            visit_set.set(build_idx)?;
        }
    }

    // Build lookup from table index to is_outer for LEFT-JOIN annotations
    let outer_table_set: TableMask = join_order
        .iter()
        .filter(|m| m.is_outer)
        .map(|m| m.original_idx)
        .try_collect()?;
    Ok((visit_order, outer_table_set))
}

/// Emits the rows of one table of a FROM clause, if the table is a subquery,
/// and lists the table in the query plan.
///
/// This function is on the stack one time for each level of nested FROM
/// clause subqueries. The work before and after the emission of the subquery
/// is in functions that are not inlined, so that their values are not in this
/// frame while the subquery is emitted.
#[inline(never)]
fn emit_from_clause_table(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    tables: &mut TableReferences,
    join_order: &[JoinOrderMember],
    table_index: usize,
    from_clause_has_right_or_full_join: bool,
    outer_table_set: &TableMask,
) -> Result<()> {
    let (execution_mode, reuses_materialized_cte) = prepare_from_clause_table(
        program,
        t_ctx,
        tables,
        join_order,
        table_index,
        from_clause_has_right_or_full_join,
    )?;
    let table_reference = &mut tables.joined_tables_mut()[table_index];
    emit_sequence_log_cnt_check(program, table_reference, &t_ctx.resolver)?;
    // As in SQLite, the MATERIALIZE step that fills a subquery's table comes
    // before the step that reads the table. A coroutine's body stays below the
    // step that reads it.
    let fills_table = !reuses_materialized_cte
        && matches!(
            execution_mode,
            Some(
                FromClauseSubqueryExecutionMode::MaterializedTable
                    | FromClauseSubqueryExecutionMode::DirectMaterializedIndex(_)
            )
        );
    if !fills_table {
        explain_from_clause_table(
            program,
            t_ctx,
            table_reference,
            execution_mode.as_ref(),
            reuses_materialized_cte,
            outer_table_set.get(table_index),
            table_index,
        );
    }

    if let Some(execution_mode) = &execution_mode {
        if let Some((from_clause_subquery, internal_id)) =
            subquery_rows_to_emit(program, table_reference, execution_mode, &t_ctx.resolver)
        {
            emit_from_clause_subquery_rows(
                program,
                t_ctx,
                from_clause_subquery,
                internal_id,
                execution_mode,
            )?;
        }
    }

    if fills_table {
        explain_from_clause_table(
            program,
            t_ctx,
            &tables.joined_tables()[table_index],
            execution_mode.as_ref(),
            false,
            outer_table_set.get(table_index),
            table_index,
        );
    }
    program.pop_current_parent_explain();
    Ok(())
}

/// Reads the sequences in the FROM clause of `plan` into their registers, one time for each run
/// of `plan`. The rows of a join partner do not read them again:
///
/// ```sql
/// -- last_value is the same in all rows
/// SELECT x.n, s.last_value FROM (SELECT nextval('s') AS n FROM t) x, s;
/// -- the subquery runs for each row of x, so each row has its own last_value
/// SELECT x.n, (SELECT last_value FROM s WHERE x.n > 0) FROM (SELECT nextval('s') AS n FROM t) x;
/// ```
///
/// A sequence in a subquery in FROM is read here too. A subquery that runs on its own schedule
/// reads its sequences itself: a CTE that is kept in a table, a recursive CTE, and a LATERAL
/// subquery that PostgreSQL does not merge into the query.
#[inline(never)]
pub(super) fn emit_sequence_state_reads(
    program: &mut ProgramBuilder,
    plan: &mut SelectPlan,
    resolver: &Resolver,
) -> Result<()> {
    if let Some(read) = plan.sequence_state.as_mut().filter(|read| !read.emitted) {
        super::sequence::emit_sequence_state_read(
            program,
            resolver,
            read.namespace,
            &read.sequence.name,
            &read.sequence,
            read.value,
            read.is_called,
        )?;
        read.emitted = true;
    }
    for table in plan.table_references.joined_tables_mut() {
        let Table::FromClauseSubquery(subquery) = &mut table.table else {
            continue;
        };
        if subquery.requires_table_materialization() || !plan_reads_sequence_state(&subquery.plan) {
            continue;
        }
        let is_lateral = table.join_info.as_ref().is_some_and(|info| info.lateral);
        match Arc::make_mut(subquery).plan.as_mut() {
            Plan::Select(plan) => {
                if !is_lateral || select_core_can_be_flattened(plan) {
                    emit_sequence_state_reads(program, plan, resolver)?;
                }
            }
            Plan::CompoundSelect {
                left, right_most, ..
            } => {
                if !is_lateral {
                    for (plan, _) in left {
                        emit_sequence_state_reads(program, plan, resolver)?;
                    }
                    emit_sequence_state_reads(program, right_most, resolver)?;
                }
            }
            Plan::RecursiveCte(_) => {}
            Plan::Delete(_) | Plan::Update(_) => {
                unreachable!("DELETE/UPDATE plans cannot be FROM clause subqueries")
            }
        }
    }
    Ok(())
}

/// Refuses a read of `log_cnt` of a sequence in FROM as the dialect says
/// ([crate::dialect::DialectChecks::check_reads_log_cnt_of_called_sequence]). The statement
/// fails when it runs, because `log_cnt` is known (0) while `is_called` is false.
///
/// This runs when the table is emitted. Before that, `col_used_mask` does not include columns
/// that only a correlated subquery reads.
fn emit_sequence_log_cnt_check(
    program: &mut ProgramBuilder,
    table: &JoinedTable,
    resolver: &Resolver,
) -> Result<()> {
    const LOG_CNT_COLUMN: usize = 1;
    let Table::FromClauseSubquery(subquery) = &table.table else {
        return Ok(());
    };
    let Plan::Select(plan) = subquery.plan.as_ref() else {
        return Ok(());
    };
    let Some(read) = &plan.sequence_state else {
        return Ok(());
    };
    if !table.col_used_mask.get(LOG_CNT_COLUMN) {
        return Ok(());
    }
    turso_assert!(read.emitted, "the query reads its sequences first");
    let checks = resolver.catalog.dialect.checks();
    match checks.check_reads_log_cnt_of_called_sequence() {
        Ok(()) => Ok(()),
        Err(crate::LimboError::NotSupported(message)) => {
            let not_called = program.allocate_label();
            program.emit_insn(Insn::IfNot {
                reg: read.is_called,
                target_pc: not_called,
                jump_if_null: false,
            });
            program.emit_insn(Insn::NotSupported { message });
            program.preassign_label_to_next_insn(not_called);
            Ok(())
        }
        Err(error) => Err(error),
    }
}

/// Allocates the cursors that a LATERAL subquery reads, and chooses how a table
/// of a FROM clause is emitted. Returns the execution mode of a subquery, and
/// whether the subquery is a reference to a CTE that is already materialized.
/// This function is not inlined, so that its values are not in the frame of
/// [emit_from_clause_table] while the subquery is emitted.
#[inline(never)]
fn prepare_from_clause_table(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    tables: &mut TableReferences,
    join_order: &[JoinOrderMember],
    table_index: usize,
    from_clause_has_right_or_full_join: bool,
) -> Result<(Option<FromClauseSubqueryExecutionMode>, bool)> {
    allocate_cursors_read_by_lateral_subquery(program, t_ctx, tables, join_order, table_index)?;
    let coroutine_would_rerun =
        coroutine_would_rerun_for_outer_rows(tables, join_order, table_index);
    let table_reference = &tables.joined_tables()[table_index];
    Ok(match &table_reference.table {
        Table::FromClauseSubquery(from_clause_subquery) => (
            Some(choose_from_clause_subquery_execution_mode(
                &table_reference.op,
                from_clause_subquery.as_ref(),
                from_clause_has_right_or_full_join,
                coroutine_would_rerun,
            )),
            from_clause_subquery
                .cte_id()
                .is_some_and(|cte_id| program.get_materialized_cte(cte_id).is_some()),
        ),
        _ => (None, false),
    })
}

/// Returns the subquery of a table of a FROM clause and its table id, if its
/// rows must be emitted. A subquery that is a reference to a CTE that is
/// already materialized reuses the rows of the earlier reference, and gives
/// nothing. For such a subquery, this function emits the code that reuses the
/// rows, through [reuse_materialized_cte]. This function is not inlined, so
/// that its values are not in the frame of [emit_from_clause_table] while the
/// subquery is emitted.
#[inline(never)]
fn subquery_rows_to_emit<'a>(
    program: &mut ProgramBuilder,
    table_reference: &'a mut JoinedTable,
    execution_mode: &FromClauseSubqueryExecutionMode,
    resolver: &Resolver,
) -> Option<(&'a mut FromClauseSubquery, TableInternalId)> {
    let JoinedTable {
        table: Table::FromClauseSubquery(from_clause_subquery),
        col_used_mask,
        identifier,
        internal_id,
        ..
    } = table_reference
    else {
        unreachable!("only a FROM clause subquery has an execution mode");
    };
    let from_clause_subquery = Arc::make_mut(from_clause_subquery);
    if from_clause_subquery.parenthesized_join_columns.is_some() {
        keep_used_join_group_columns(from_clause_subquery, col_used_mask, execution_mode);
    }
    let reuses_rows =
        reuse_materialized_cte(program, from_clause_subquery, identifier, *internal_id);
    // The code of a later LATERAL subquery that reads the row comes before the loop that writes
    // the register. With a direct index, that code reads the index cursor instead.
    let reads_index_only = !reuses_rows
        && matches!(
            execution_mode,
            FromClauseSubqueryExecutionMode::DirectMaterializedIndex(_)
        );
    if !reads_index_only && resolver.typing.whole_row_columns(*internal_id).is_some() {
        program.alloc_subquery_row_register(*internal_id);
    }
    if reuses_rows {
        None
    } else {
        Some((from_clause_subquery, *internal_id))
    }
}

/// Lists one table of a FROM clause in the query plan. This function is not
/// inlined, so that the [EqpDetail] that it makes is not in the frame of
/// [emit_from_clause_table].
#[inline(never)]
fn explain_from_clause_table(
    program: &mut ProgramBuilder,
    t_ctx: &TranslateCtx,
    table_reference: &JoinedTable,
    execution_mode: Option<&FromClauseSubqueryExecutionMode>,
    reuses_materialized_cte: bool,
    is_outer: bool,
    table_index: usize,
) {
    emit_explain!(program, true, {
        let eqp_subquery =
            eqp_subquery_info(table_reference, execution_mode, reuses_materialized_cte);
        let eqp_join = EqpJoin::from_join_info(table_reference.join_info.as_ref(), is_outer);
        if t_ctx
            .materialized_build_inputs
            .get(&table_index)
            .is_some_and(|input| input.requires_build_table())
        {
            eqp_detail_for_rowid_search(table_reference, eqp_join, eqp_subquery)
        } else {
            eqp_detail_for_table_op(table_reference, eqp_join, eqp_subquery)
        }
    });
}

/// Prepares the result columns of a parenthesized join group for the columns
/// that the parent query reads.
#[inline(never)]
fn keep_used_join_group_columns(
    from_clause_subquery: &mut FromClauseSubquery,
    col_used_mask: &ColumnUsedMask,
    execution_mode: &FromClauseSubqueryExecutionMode,
) {
    let stores_rows_in_table = matches!(
        execution_mode,
        FromClauseSubqueryExecutionMode::MaterializedTable
    );
    let is_correlated = plan_is_correlated(&from_clause_subquery.plan);
    let Plan::Select(select_plan) = from_clause_subquery.plan.as_mut() else {
        unreachable!("a parenthesized join must produce one SELECT plan");
    };
    if stores_rows_in_table || !is_correlated {
        // Unused outputs become NULL. SQLite's general rule for this
        // (disableUnusedSubqueryResultColumns, select.c) skips
        // correlated subqueries, but EXPLAIN shows that SQLite also
        // stores NULL for unused columns of a correlated join group
        // that it stores in a table.
        for (column_index, result_column) in select_plan.result_columns.iter_mut().enumerate() {
            if !col_used_mask.get(column_index) {
                result_column.expr = ast::Expr::Literal(ast::Literal::Null);
            }
        }
    }
    if stores_rows_in_table {
        // A stored row ends at the last column the parent reads, but
        // keeps at least column 0 so each joined row still stores a
        // row. EXPLAIN shows SQLite does the same: a join group with
        // 7 columns, of which the parent reads columns 0 to 2, stores
        // `MakeRecord .. 3` records.
        let result_column_count = col_used_mask
            .iter()
            .last()
            .map_or(1, |column_index| column_index + 1);
        select_plan.result_columns.truncate(result_column_count);
    }
}

/// If the subquery is a reference to a CTE that is already materialized, emits
/// the code that reuses the rows that an earlier reference stored (a Gosub to
/// the fill subroutine, and an OpenDup for a later reference). Returns whether
/// it did. In that case, the subquery is not emitted again.
#[inline(never)]
fn reuse_materialized_cte(
    program: &mut ProgramBuilder,
    from_clause_subquery: &mut FromClauseSubquery,
    identifier: &str,
    internal_id: TableInternalId,
) -> bool {
    let Some(cte_id) = from_clause_subquery.cte_id() else {
        return false;
    };
    let Some(cte_info) = program.get_materialized_cte(cte_id).cloned() else {
        return false;
    };
    program.emit_insn(Insn::Gosub {
        target_pc: cte_info.fill_subroutine.label,
        return_reg: cte_info.fill_subroutine.return_reg,
    });
    if from_clause_subquery.materialized_cursor_id.is_some() {
        tracing::trace!(
            cte_id,
            identifier = %identifier,
            "reusing pre-materialized CTE on original reference"
        );
        return true;
    }
    // === SUBSEQUENT CTE REFERENCE: Use OpenDup ===
    // Create a dup cursor pointing to the same ephemeral table
    let dup_cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(cte_info.table.clone()));
    program.emit_insn(Insn::OpenDup {
        new_cursor_id: dup_cursor_id,
        original_cursor_id: cte_info.cursor_id,
    });
    tracing::trace!(
        cte_id,
        identifier = %identifier,
        original_cursor_id = cte_info.cursor_id,
        dup_cursor_id,
        "opening duplicate cursor for materialized CTE"
    );

    // Update the plan's query destination to EphemeralTable so that
    // main_loop knows to use Rewind/Next instead of coroutine Yield
    if let Some(dest) = from_clause_subquery.plan.select_query_destination_mut() {
        *dest = QueryDestination::EphemeralTable {
            cursor_id: dup_cursor_id,
            table: cte_info.table.clone(),
            rowid_mode: super::plan::EphemeralRowidMode::Auto,
        };
    }

    // Each CTE reference needs its OWN registers to read column values into.
    // We cannot share the original's result_columns_start_reg because multiple
    // iterators of the same CTE (e.g., outer query and subquery) would
    // overwrite each other's values when reading columns from their cursors.
    let result_columns_start = program.alloc_registers(cte_info.num_columns);
    from_clause_subquery.materialized_cursor_id = Some(dup_cursor_id);
    from_clause_subquery.result_columns_start_reg = Some(result_columns_start);
    program.set_subquery_result_reg(internal_id, result_columns_start);
    true
}

/// Emits the rows of a FROM clause subquery in the given execution mode, and
/// records the first register of its result columns.
fn emit_from_clause_subquery_rows(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    from_clause_subquery: &mut FromClauseSubquery,
    internal_id: TableInternalId,
    execution_mode: &FromClauseSubqueryExecutionMode,
) -> Result<()> {
    let result_columns_start =
        match execution_mode {
            FromClauseSubqueryExecutionMode::Coroutine => Some(emit_from_clause_subquery(
                program,
                from_clause_subquery.plan.as_mut(),
                t_ctx,
            )?),
            FromClauseSubqueryExecutionMode::MaterializedTable => Some(
                emit_materialized_table_rows(program, t_ctx, from_clause_subquery)?,
            ),
            FromClauseSubqueryExecutionMode::DirectMaterializedIndex(direct_index) => {
                emit_direct_index_rows(
                    program,
                    t_ctx,
                    from_clause_subquery,
                    internal_id,
                    direct_index,
                )?;
                None
            }
        };

    from_clause_subquery.result_columns_start_reg = result_columns_start;
    if let Some(result_columns_start) = result_columns_start {
        program.set_subquery_result_reg(internal_id, result_columns_start);
    }
    Ok(())
}

/// Emits a FROM clause subquery into an ephemeral table, and records its
/// cursor. Returns the first register of its result columns. This function is
/// not inlined, so that its values are not in the frame of
/// [emit_from_clause_subquery_rows] while a subquery in coroutine mode is
/// emitted.
#[inline(never)]
fn emit_materialized_table_rows(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    from_clause_subquery: &mut FromClauseSubquery,
) -> Result<usize> {
    // PostgreSQL also reads a sequence once for a CTE that it does not merge into the query.
    let fill = if plan_is_correlated(&from_clause_subquery.plan)
        || (!from_clause_subquery.requires_table_materialization()
            && plan_reads_sequence_state(&from_clause_subquery.plan))
    {
        TableFill::EachRun
    } else {
        TableFill::Once
    };
    if fill == TableFill::EachRun && plan_reads_sequence_state(&from_clause_subquery.plan) {
        let auto_index_is_built = program.alloc_register();
        program.emit_int(0, auto_index_is_built);
        from_clause_subquery.auto_index_is_built = Some(auto_index_is_built);
    }
    let (result_columns_start, cursor_id, shared_table) = program.with_materialization_eqp(
        from_clause_subquery.cte_id(),
        &from_clause_subquery.name,
        |program| {
            emit_materialized_subquery_table(
                program,
                from_clause_subquery.plan.as_mut(),
                t_ctx,
                &from_clause_subquery.columns,
                fill,
            )
        },
    )?;
    from_clause_subquery.materialized_cursor_id = Some(cursor_id);
    if let (Some(cte_id), Some(cte_info)) = (from_clause_subquery.cte_id(), shared_table) {
        program.register_materialized_cte(cte_id, cte_info);
    }
    Ok(result_columns_start)
}

/// Emits a FROM clause subquery directly into an ephemeral index. This
/// function is not inlined, so that its values are not in the frame of
/// [emit_from_clause_subquery_rows] while a subquery in coroutine mode is
/// emitted.
#[inline(never)]
fn emit_direct_index_rows(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    from_clause_subquery: &mut FromClauseSubquery,
    internal_id: TableInternalId,
    direct_index: &DirectMaterializedSubquery,
) -> Result<()> {
    program.with_materialization_eqp(
        from_clause_subquery.cte_id(),
        &from_clause_subquery.name,
        |program| {
            emit_indexed_materialized_subquery(
                program,
                from_clause_subquery.plan.as_mut(),
                t_ctx,
                internal_id,
                direct_index.index.clone(),
                direct_index.affinity_str.clone(),
            )
        },
    )
}

/// Lists each RIGHT JOIN pass in the query plan, after the plans of the normal
/// sources, as SQLite does. This function is not inlined, so that the
/// [EqpDetail] values that it makes are not in the frame of
/// [emit_from_clause_subqueries].
#[inline(never)]
fn explain_right_join_passes(program: &mut ProgramBuilder, tables: &TableReferences) {
    for table in tables.joined_tables() {
        if table
            .join_info
            .as_ref()
            .is_some_and(JoinInfo::keeps_right_rows)
        {
            let (right_join, scan) = eqp_details_for_right_join(table);
            emit_explain!(program, true, right_join);
            emit_explain!(program, false, scan);
            program.pop_current_parent_explain();
        }
    }
}

/// Whether a coroutine for the FROM-clause subquery at `table_index` may sit
/// in an inner loop of the join and so run the whole subquery again for each
/// row of the outer loops. SQLite stores the subquery in a table instead when
/// an earlier FROM term is a subquery, or when this term or an earlier one is
/// joined by an outer join or CROSS JOIN, which keeps it after the earlier
/// terms (rules 1c-i and 1c-ii of `fromClauseTermCanBeCoroutine` in select.c).
/// A semi join or anti join that Turso makes from EXISTS or NOT EXISTS also
/// keeps its table after the earlier terms, so it is treated the same way.
/// SQLite applies these rules only to subqueries that it does not flatten into
/// the outer query, so a subquery that SQLite may flatten keeps its coroutine.
fn coroutine_would_rerun_for_outer_rows(
    tables: &TableReferences,
    join_order: &[JoinOrderMember],
    table_index: usize,
) -> bool {
    let joined_tables = tables.joined_tables();
    let Table::FromClauseSubquery(from_clause_subquery) = &joined_tables[table_index].table else {
        return false;
    };
    // SQLite may merge any other subquery into the outer query, which
    // evaluates its expressions, for example random() or a read of a table
    // that an UPDATE changes, again for each outer row. A table filled once
    // would not.
    if !sqlite_never_flattens_from_clause_subquery(&joined_tables[table_index]) {
        return false;
    }
    // A subquery that reads a row of an outer query has to run again for
    // each such row, so a table filled once cannot replace it.
    if plan_has_outer_scope_dependency(&from_clause_subquery.plan) {
        return false;
    }
    // The first table of the join order is read once.
    if join_order
        .first()
        .is_some_and(|member| member.original_idx == table_index)
    {
        return false;
    }
    joined_tables[..table_index].iter().any(|table| {
        matches!(table.table, Table::FromClauseSubquery(_))
            && sqlite_never_flattens_from_clause_subquery(table)
    }) || joined_tables[..=table_index].iter().any(|table| {
        table
            .join_info
            .as_ref()
            .is_some_and(JoinInfo::is_ordering_constrained)
    })
}

/// Whether SQLite's `flattenSubquery` (select.c) refuses to merge the
/// FROM-clause subquery of `table` into an outer query that has more than one
/// FROM term, whatever that outer query is. Only restrictions that depend on
/// the subquery alone are checked, because SQLite may turn an outer join into
/// an inner join before it flattens, which changes the restrictions that
/// depend on the outer query.
fn sqlite_never_flattens_from_clause_subquery(table: &JoinedTable) -> bool {
    let Table::FromClauseSubquery(from_clause_subquery) = &table.table else {
        return false;
    };
    if from_clause_subquery.materialize_hint() {
        return true;
    }
    match from_clause_subquery.plan.as_ref() {
        Plan::Select(plan) => !select_core_can_be_flattened(plan),
        Plan::CompoundSelect {
            left,
            right_most,
            limit,
            order_by,
            ..
        } => {
            // Restrictions (8), (17a), (17b), (17c), (17e) and (20).
            limit.is_some()
                || order_by.is_some()
                || left.iter().any(|(plan, operator)| {
                    !matches!(operator, ast::CompoundOperator::UnionAll)
                        || !select_core_can_be_flattened(plan)
                })
                || !select_core_can_be_flattened(right_most)
        }
        // Restriction (22): a recursive CTE is not flattened.
        _ => true,
    }
}

/// Whether one SELECT of a FROM-clause subquery passes the restrictions of
/// SQLite's `flattenSubquery` that depend only on that SELECT: it has no
/// aggregate (checked by its caller in select.c), DISTINCT (4), window
/// function (25), LIMIT (8, as the outer query has more than one FROM term),
/// and it has a FROM clause (7).
fn select_core_can_be_flattened(plan: &SelectPlan) -> bool {
    plan.aggregates.is_empty()
        && plan.group_by.is_none()
        && !plan.distinctness.is_distinct()
        && plan.window.is_none()
        && plan.limit.is_none()
        && plan.offset.is_none()
        && !plan.joined_tables().is_empty()
}

fn allocate_cursors_read_by_lateral_subquery(
    program: &mut ProgramBuilder,
    t_ctx: &TranslateCtx,
    tables: &TableReferences,
    join_order: &[JoinOrderMember],
    table_index: usize,
) -> Result<()> {
    let table = &tables.joined_tables()[table_index];
    if !table
        .join_info
        .as_ref()
        .is_some_and(|join_info| join_info.lateral)
    {
        return Ok(());
    }
    let subquery = match &table.table {
        Table::FromClauseSubquery(subquery) => subquery,
        // The main loop evaluates the arguments of a FROM function, where the cursors of the
        // tables on its left are open.
        Table::Virtual(table)
            if matches!(table.vtab_type, crate::vtab::VirtualTableType::Function(_)) =>
        {
            return Ok(());
        }
        _ => unreachable!("only a FROM-clause subquery or a function can be a LATERAL join"),
    };
    let join_position = |internal_id: TableInternalId| {
        join_order
            .iter()
            .position(|member| member.table_id == internal_id)
    };
    for read_table_id in subquery.plan.used_outer_query_ref_ids() {
        let Some(read_table) = tables.find_joined_table_by_internal_id(read_table_id) else {
            continue;
        };
        turso_assert!(
            matches!(
                (join_position(read_table_id), join_position(table.internal_id)),
                (Some(read_table_position), Some(lateral_position))
                    if read_table_position < lateral_position
            ),
            "a LATERAL subquery must come after the tables it reads in the join order"
        );
        read_table.open_cursors(program, OperationMode::SELECT, &t_ctx.resolver)?;
    }
    Ok(())
}

/// Emit a FROM clause subquery and return the start register of the result columns.
/// This is done by emitting a coroutine that stores the result columns in sequential registers.
/// Each FROM clause subquery has its own Plan (either SelectPlan or CompoundSelect) which is wrapped in a coroutine.
///
/// The resulting bytecode from a subquery is mostly exactly the same as a regular query, except:
/// - it ends in an EndCoroutine instead of a Halt.
/// - instead of emitting ResultRows, the coroutine yields to the main query loop.
/// - the first register of the result columns is returned to the parent query,
///   so that translate_expr() can read the result columns of the subquery,
///   as if it were reading from a regular table.
///
/// Since a subquery has its own Plan, it can contain nested subqueries,
/// which can contain even more nested subqueries, etc.
fn emit_from_clause_subquery(
    program: &mut ProgramBuilder,
    plan: &mut Plan,
    t_ctx: &mut TranslateCtx,
) -> Result<usize> {
    let yield_reg = program.alloc_register();
    let coroutine_implementation_start_offset = program.allocate_label();

    // Set up the coroutine yield destination for the plan
    match plan.select_query_destination_mut() {
        Some(QueryDestination::CoroutineYield {
            yield_reg: y,
            coroutine_implementation_start,
        }) => {
            // The parent query will use this register to jump to/from the subquery.
            *y = yield_reg;
            // The parent query will use this register to reinitialize the coroutine when it needs to run multiple times.
            *coroutine_implementation_start = coroutine_implementation_start_offset;
        }
        _ => unreachable!("emit_from_clause_subquery called on non-subquery"),
    }

    let subquery_body_end_label = program.allocate_label();

    program.emit_insn(Insn::InitCoroutine {
        yield_reg,
        jump_on_definition: subquery_body_end_label,
        start_offset: coroutine_implementation_start_offset,
    });
    program.preassign_label_to_next_insn(coroutine_implementation_start_offset);

    // Coroutine bodies may be re-invoked from an outer loop (e.g. as the inner
    // side of a LEFT JOIN). Emit under `nested()` so that HashClose for any
    // hash join inside the body is deferred to statement teardown; otherwise
    // the second invocation would find the hash table already removed and
    // produce no matches. The hash build itself is guarded by Once and
    // therefore correctly persists across re-invocations.
    let result_column_start_reg = program.nested(|program| -> Result<usize> {
        Ok(match plan {
            Plan::Select(select_plan) => {
                let mut metadata = new_subquery_translate_ctx(program, select_plan, t_ctx)?;
                emit_query(program, select_plan, &mut metadata)?
            }
            // emit_program_for_compound_select returns the result column start
            // register for coroutine mode, which is needed by the outer query.
            Plan::CompoundSelect { .. } => emit_compound_subquery(program, plan, &t_ctx.resolver)?
                .expect("compound CTE in coroutine mode must have result register"),
            Plan::RecursiveCte(recursive_cte) => {
                super::recursive_cte::emit_recursive_cte(program, &t_ctx.resolver, recursive_cte)?
            }
            Plan::Delete(_) | Plan::Update(_) => {
                unreachable!("DELETE/UPDATE plans cannot be FROM clause subqueries")
            }
        })
    })?;

    program.emit_insn(Insn::EndCoroutine { yield_reg });
    program.preassign_label_to_next_insn(subquery_body_end_label);
    Ok(result_column_start_reg)
}

/// Makes the context to emit a SELECT that is the body of a FROM clause
/// subquery, and emits its materialized build inputs.
///
/// The functions that emit FROM clause subqueries are on the stack one time
/// for each level of nested subqueries. This function is not inlined, so that
/// the large [TranslateCtx] that it makes is not in their frames.
#[inline(never)]
fn new_subquery_translate_ctx<'a>(
    program: &mut ProgramBuilder,
    select_plan: &mut SelectPlan,
    t_ctx: &TranslateCtx<'a>,
) -> Result<Box<TranslateCtx<'a>>> {
    // SQLite resolves a FROM clause subquery in the name context that
    // contains its query (resolve.c, resolveSelectStep), so the subquery is
    // at the query level of that query for the queries_out of an aggregate.
    let mut metadata = Box::new(TranslateCtx::new(
        program,
        t_ctx.resolver.fork_with_expr_cache(),
        select_plan.joined_tables().len(),
        t_ctx.unsafe_testing,
    ));
    metadata.materialized_build_inputs =
        emit_materialized_build_inputs(program, &metadata.resolver, select_plan)?;
    Ok(metadata)
}

/// Materialize a single-reference seekable FROM-subquery directly into an
/// ephemeral index.
///
/// This skips the intermediate EphemeralTable when we only need seek access and do
/// not need table-backed sharing via OpenDup. Result columns for this path are read
/// back from the index using `pos_in_table` mapping rather than raw index position.
#[inline(never)]
fn emit_indexed_materialized_subquery(
    program: &mut ProgramBuilder,
    plan: &mut Plan,
    t_ctx: &mut TranslateCtx,
    internal_id: ast::TableInternalId,
    index: Arc<Index>,
    affinity_str: Option<Arc<String>>,
) -> Result<()> {
    let cursor_id = program
        .alloc_cursor_index_if_not_exists(CursorKey::index(internal_id, index.clone()), &index)?;

    if let Some(dest) = plan.select_query_destination_mut() {
        *dest = QueryDestination::EphemeralIndex {
            cursor_id,
            index,
            affinity_str,
            is_delete: false,
        };
    }

    let build_end = if plan_is_correlated(plan) || plan_reads_sequence_state(plan) {
        None
    } else {
        let label = program.allocate_label();
        program.emit_insn(Insn::Once {
            target_pc_when_reentered: label,
        });
        Some(label)
    };
    program.emit_insn(Insn::OpenEphemeral {
        cursor_id,
        is_table: false,
    });

    match plan {
        Plan::Select(select_plan) => {
            let mut metadata = new_subquery_translate_ctx(program, select_plan, t_ctx)?;
            emit_query(program, select_plan, &mut metadata)?;
        }
        Plan::CompoundSelect { .. } => {
            emit_compound_subquery(program, plan, &t_ctx.resolver)?;
        }
        Plan::RecursiveCte(_) => {
            unreachable!("recursive CTEs require table-backed materialization for indexed access")
        }
        Plan::Delete(_) | Plan::Update(_) => {
            unreachable!("DELETE/UPDATE plans cannot be FROM clause subqueries")
        }
    }

    if let Some(build_end) = build_end {
        program.preassign_label_to_next_insn(build_end);
    }

    Ok(())
}

/// How often the table of a FROM clause subquery is filled when the query around it runs
/// more than once.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TableFill {
    /// In the first run. Later runs read the same rows.
    Once,
    /// In each run.
    EachRun,
}

#[inline(never)]
fn emit_materialized_subquery_table(
    program: &mut ProgramBuilder,
    plan: &mut Plan,
    t_ctx: &mut TranslateCtx,
    columns: &[Column],
    fill: TableFill,
) -> Result<(usize, CursorID, Option<MaterializedCteInfo>)> {
    use super::plan::EphemeralRowidMode;

    // EphemeralTable (not EphemeralIndex) is required because it preserves
    // insertion order, which SQL semantics require for UNION ALL. It also
    // needs the subquery's column layout so later Column opcodes can read
    // materialized rows through the normal table-cursor path.
    let ephemeral_table = Arc::new(BTreeTable::new(
        program.ident_rules(),
        0,
        String::new(),
        crate::alloc::vec![],
        columns.try_to_vec()?,
        BTreeCharacteristics::HAS_ROWID,
        crate::alloc::vec![],
        crate::alloc::vec![],
        crate::alloc::vec![],
        None,
    ));

    let cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(ephemeral_table.clone()));

    // Allocate registers for reading result columns
    let result_columns_start_reg = program.alloc_registers(columns.len());

    // A correlated parent query can reach this code more than once.
    // SQLite keeps an uncorrelated FROM source for the full statement, and
    // fills it in a subroutine that later references of a CTE call too.
    let fill_subroutine = if fill == TableFill::EachRun {
        None
    } else {
        let fill_subroutine = Subroutine {
            label: program.allocate_label(),
            return_reg: program.alloc_register(),
        };
        let fill_end = program.allocate_label();
        let after_subroutine = program.allocate_label();
        program.emit_insn(Insn::Gosub {
            target_pc: fill_subroutine.label,
            return_reg: fill_subroutine.return_reg,
        });
        program.emit_insn(Insn::Goto {
            target_pc: after_subroutine,
        });
        program.preassign_label_to_next_insn(fill_subroutine.label);
        program.emit_insn(Insn::Once {
            target_pc_when_reentered: fill_end,
        });
        Some((fill_subroutine, fill_end, after_subroutine))
    };

    // Open the ephemeral table
    program.emit_insn(Insn::OpenEphemeral {
        cursor_id,
        is_table: true,
    });

    // Set the query destination to write to the ephemeral table
    if let Some(dest) = plan.select_query_destination_mut() {
        *dest = QueryDestination::EphemeralTable {
            cursor_id,
            table: ephemeral_table.clone(),
            rowid_mode: EphemeralRowidMode::Auto,
        };
    }

    // Emit the subquery - it will insert rows into the ephemeral table
    match plan {
        Plan::Select(select_plan) => {
            let mut metadata = new_subquery_translate_ctx(program, select_plan, t_ctx)?;
            emit_query(program, select_plan, &mut metadata)?;
        }
        Plan::CompoundSelect { .. } => {
            emit_compound_subquery(program, plan, &t_ctx.resolver)?;
        }
        Plan::RecursiveCte(recursive_cte) => {
            super::recursive_cte::emit_recursive_cte(program, &t_ctx.resolver, recursive_cte)?;
        }
        Plan::Delete(_) | Plan::Update(_) => {
            unreachable!("DELETE/UPDATE plans cannot be FROM clause subqueries")
        }
    }

    if let Some((fill_subroutine, fill_end, after_subroutine)) = fill_subroutine {
        program.preassign_label_to_next_insn(fill_end);
        program.emit_insn(Insn::Return {
            return_reg: fill_subroutine.return_reg,
            can_fallthrough: false,
        });
        program.preassign_label_to_next_insn(after_subroutine);
    }

    let shared_table = fill_subroutine.map(|(fill_subroutine, _, _)| MaterializedCteInfo {
        cursor_id,
        table: ephemeral_table,
        num_columns: columns.len(),
        fill_subroutine,
    });
    Ok((result_columns_start_reg, cursor_id, shared_table))
}

/// Emits a compound SELECT that is the body of a FROM clause subquery, with a
/// fork of the resolver. Returns what [emit_program_for_compound_select]
/// returns: the first register of the result columns in coroutine mode.
///
/// The functions that emit FROM clause subqueries are on the stack one time
/// for each level of nested subqueries. This function is not inlined, so that
/// the forked resolver is not in their frames.
#[inline(never)]
fn emit_compound_subquery(
    program: &mut ProgramBuilder,
    plan: &mut Plan,
    resolver: &Resolver,
) -> Result<Option<usize>> {
    let resolver = fork_resolver_boxed(resolver);
    emit_program_for_compound_select(program, &resolver, plan)
}

/// Forks a resolver into a Box. This function is not inlined, so that the
/// large [Resolver] is made in this frame, and not in the frame of the caller.
#[inline(never)]
fn fork_resolver_boxed<'a>(resolver: &Resolver<'a>) -> Box<Resolver<'a>> {
    Box::new(resolver.fork_with_expr_cache())
}

/// Translate a subquery that is not part of the FROM clause.
/// If a subquery is uncorrelated (i.e. does not reference columns from the outer query),
/// it will be executed only once.
///
/// If it is correlated (i.e. references columns from the outer query),
/// it will be executed for each row of the outer query.
///
/// The result of the subquery is stored in:
///
/// - a single register for EXISTS subqueries,
/// - a range of registers for RowValue subqueries,
/// - an ephemeral index for IN subqueries.
///
/// A correlated subquery is emitted as a subroutine, which is returned so
/// that a `Gosub` can run the subquery again.
pub(super) fn emit_non_from_clause_subquery(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    plan: Plan,
    query_type: &SubqueryType,
    is_correlated: bool,
) -> Result<Option<Subroutine>> {
    // A typed IN comparison can convert a subquery column. The rows then go through the
    // conversion before they go into the ephemeral index.
    let converted_columns = match query_type {
        SubqueryType::In { tests, .. } => Some(tests.as_slice()).filter(|tests| {
            tests.iter().any(|test| {
                !matches!(&test.value, ast::Expr::Typed(node)
                    if matches!(**node, ast::Typed::CaseTest { .. }))
            })
        }),
        _ => None,
    };
    program.nested(|program| {
        let subquery_id = program.next_subquery_eqp_id();
        match query_type {
            SubqueryType::Exists { .. } => {
                // EXISTS subqueries don't get a separate EQP annotation in SQLite;
                // instead the SEARCH/SCAN line gets an "EXISTS" suffix handled elsewhere.
            }
            SubqueryType::In { .. } => {
                emit_explain!(
                    program,
                    true,
                    EqpDetail::ListSubquery {
                        id: subquery_id,
                        correlated: is_correlated,
                    }
                );
            }
            SubqueryType::RowValue { .. } | SubqueryType::Array { .. } => {
                emit_explain!(
                    program,
                    true,
                    EqpDetail::ScalarSubquery {
                        id: subquery_id,
                        correlated: is_correlated,
                    }
                );
            }
        }

        let label_skip_after_first_run = if !is_correlated {
            let label = program.allocate_label();
            program.emit_insn(Insn::Once {
                target_pc_when_reentered: label,
            });
            Some(label)
        } else {
            None
        };

        // AggFinal calls the dialect aggregate to build the array after the last row.
        let array_final = match plan.select_query_destination() {
            Some(QueryDestination::ArraySubqueryResult {
                result_reg,
                aggregate,
            }) => Some(Insn::AggFinal {
                register: *result_reg,
                func: AccumulatorFunc::Agg(AggFunc::Dialect(aggregate.clone())),
                collation: None,
                direct_args_reg: None,
            }),
            _ => None,
        };

        // Helper closure to emit a select plan (simple or compound). The
        // closure captures `resolver` and `plan` from the enclosing scope; only `program` is passed explicitly so
        // that the outer scope can keep emitting instructions in between.
        // Called at most once, hence `FnOnce`.
        let emit_plan = move |program: &mut ProgramBuilder| -> Result<()> {
            if let Some(tests) = converted_columns {
                return emit_converted_in_subquery(program, resolver, plan, tests);
            }
            match plan {
                Plan::Select(select_plan) => emit_program_for_select_with_resolver(
                    program,
                    resolver.fork_for_subquery(),
                    *select_plan,
                ),
                mut compound @ Plan::CompoundSelect { .. } => {
                    emit_program_for_compound_select(
                        program,
                        &resolver.fork_for_subquery(),
                        &mut compound,
                    )?;
                    Ok(())
                }
                _ => unreachable!("DML plans cannot be subqueries"),
            }
        };

        let subroutine = if is_correlated || !matches!(query_type, SubqueryType::In { .. }) {
            let subroutine = Subroutine {
                label: program.allocate_label(),
                return_reg: program.alloc_register(),
            };
            program.emit_insn(Insn::BeginSubrtn {
                dest: subroutine.return_reg,
                dest_end: None,
            });
            program.preassign_label_to_next_insn(subroutine.label);
            Some(subroutine)
        } else {
            None
        };
        match query_type {
            SubqueryType::Exists { result_reg, .. } => {
                program.emit_insn(Insn::Integer {
                    value: 0,
                    dest: *result_reg,
                });
            }
            SubqueryType::In { cursor_id, .. } => {
                program.emit_insn(Insn::OpenEphemeral {
                    cursor_id: *cursor_id,
                    is_table: false,
                });
            }
            // Each evaluation starts empty. AggFinal of a NULL state returns an empty array.
            SubqueryType::Array { result_reg } => {
                program.emit_insn(Insn::Null {
                    dest: *result_reg,
                    dest_end: None,
                });
            }
            SubqueryType::RowValue {
                result_reg_start,
                num_regs,
                row_count_reg,
                ..
            } => {
                for result_reg in *result_reg_start..*result_reg_start + *num_regs {
                    program.emit_insn(Insn::Null {
                        dest: result_reg,
                        dest_end: None,
                    });
                }
                if let Some(row_count_reg) = *row_count_reg {
                    program.emit_insn(Insn::Integer {
                        value: 0,
                        dest: row_count_reg,
                    });
                }
            }
        }
        emit_plan(program)?;
        if let Some(array_final) = array_final {
            program.emit_insn(array_final);
        }
        if let Some(subroutine) = subroutine {
            program.emit_insn(Insn::Return {
                return_reg: subroutine.return_reg,
                can_fallthrough: true,
            });
        }
        // Pop the parent explain for LIST/SCALAR SUBQUERY annotations.
        if !matches!(query_type, SubqueryType::Exists { .. }) {
            program.pop_current_parent_explain();
        }
        if let Some(label) = label_skip_after_first_run {
            program.preassign_label_to_next_insn(label);
        }
        Ok(subroutine)
    })
}

/// Emits a typed IN subquery whose comparison converts a column. The plan runs as a
/// coroutine, and each row is converted before it goes into the ephemeral index.
/// - `tests`: the value that the subquery stores for each column.
fn emit_converted_in_subquery(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    mut plan: Plan,
    tests: &[ast::InSubqueryColumnTest],
) -> Result<()> {
    let index_destination = plan
        .select_query_destination()
        .expect("a subquery has a query destination")
        .clone();
    let yield_reg = program.alloc_register();
    let coroutine_start = program.allocate_label();
    let coroutine_end = program.allocate_label();
    set_select_plan_destination(
        &mut plan,
        &QueryDestination::CoroutineYield {
            yield_reg,
            coroutine_implementation_start: coroutine_start,
        },
    );
    program.emit_insn(Insn::InitCoroutine {
        yield_reg,
        jump_on_definition: coroutine_end,
        start_offset: coroutine_start,
    });
    program.preassign_label_to_next_insn(coroutine_start);
    let columns_start = match plan {
        Plan::Select(select_plan) => {
            emit_program_for_select_with_resolver(
                program,
                resolver.fork_for_subquery(),
                *select_plan,
            )?;
            program
                .reg_result_cols_start
                .expect("the code of a SELECT sets the registers of its result")
        }
        mut compound @ Plan::CompoundSelect { .. } => {
            emit_program_for_compound_select(program, &resolver.fork_for_subquery(), &mut compound)?
                .expect("a compound query that yields its rows has result registers")
        }
        _ => unreachable!("DML plans cannot be subqueries"),
    };
    program.emit_insn(Insn::EndCoroutine { yield_reg });
    program.preassign_label_to_next_insn(coroutine_end);

    let next_row = program.allocate_label();
    let no_more_rows = program.allocate_label();
    program.preassign_label_to_next_insn(next_row);
    program.emit_insn(Insn::Yield {
        yield_reg,
        end_offset: no_more_rows,
        subtype_clear_start_reg: 0,
        subtype_clear_count: 0,
    });
    let converted_start = program.alloc_registers(tests.len());
    for (i, test) in tests.iter().enumerate() {
        with_case_test(program, Some(columns_start + i), |program| {
            translate_expr(program, None, &test.value, converted_start + i, resolver)
        })?;
    }
    emit_columns_to_destination(program, &index_destination, converted_start, tests.len())?;
    program.emit_insn(Insn::Goto {
        target_pc: next_row,
    });
    program.preassign_label_to_next_insn(no_more_rows);
    Ok(())
}

pub(super) fn emit_non_from_clause_subqueries_for_phase(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    subqueries: &mut [NonFromClauseSubquery],
    join_order: &[JoinOrderMember],
    table_references: Option<&TableReferences>,
    phase: SubqueryEvalPhase,
    mut should_emit: impl FnMut(&NonFromClauseSubquery) -> bool,
) -> Result<()> {
    for subquery in subqueries.iter_mut() {
        if subquery.has_been_evaluated() || !should_emit(subquery) {
            continue;
        }

        let evaluated_at = match phase {
            SubqueryEvalPhase::BeforeLoop | SubqueryEvalPhase::Loop(_) => {
                if !matches!(subquery.eval_phase, SubqueryEvalPhase::BeforeLoop) {
                    continue;
                }
                let expected_eval_at = match phase {
                    SubqueryEvalPhase::BeforeLoop => EvalAt::BeforeLoop,
                    SubqueryEvalPhase::Loop(loop_idx) => EvalAt::Loop(loop_idx),
                    _ => unreachable!(),
                };
                let evaluated_at = subquery.get_eval_at(join_order, table_references)?;
                if evaluated_at != expected_eval_at {
                    continue;
                }
                evaluated_at
            }
            _ => {
                if subquery.eval_phase != phase {
                    continue;
                }
                subquery.get_eval_at(join_order, table_references)?
            }
        };

        let subquery_plan = subquery.consume_plan(evaluated_at);
        let subroutine = emit_non_from_clause_subquery(
            program,
            resolver,
            *subquery_plan,
            &subquery.query_type,
            subquery.correlated,
        )?;
        subquery.set_subroutine(subroutine);
    }

    Ok(())
}

pub(super) fn emit_non_from_clause_subqueries_for_eval_at(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    subqueries: &mut [NonFromClauseSubquery],
    join_order: &[JoinOrderMember],
    table_references: Option<&TableReferences>,
    eval_at: EvalAt,
    should_emit: impl FnMut(&NonFromClauseSubquery) -> bool,
) -> Result<()> {
    emit_non_from_clause_subqueries_for_phase(
        program,
        resolver,
        subqueries,
        join_order,
        table_references,
        match eval_at {
            EvalAt::BeforeLoop => SubqueryEvalPhase::BeforeLoop,
            EvalAt::Loop(loop_idx) => SubqueryEvalPhase::Loop(loop_idx),
        },
        should_emit,
    )
}

pub(super) fn assign_select_subquery_eval_phases(plan: &mut SelectPlan) -> Result<()> {
    let has_grouped_output = plan
        .group_by
        .as_ref()
        .is_some_and(|group_by| !group_by.exprs.is_empty());
    let has_direct_row_output =
        !has_grouped_output && plan.aggregates.is_empty() && plan.window.is_none();
    let has_ungrouped_aggregate_output =
        !has_grouped_output && !plan.aggregates.is_empty() && plan.window.is_none();
    let has_unmatched_right_rows = plan.table_references.has_right_or_full_join();

    // Subqueries inside an aggregate's arguments or FILTER clause are evaluated
    // per input row by the aggregate step code in the main loop, even when the
    // aggregate itself belongs to HAVING or ORDER BY. Deferring them to the
    // grouped output subroutine would emit their materialization after their
    // first use, so they must keep their phase floor (issue #6807). The same is
    // true for a subquery in a direct argument, which AggFinal reads.
    let mut aggregate_subquery_ids: Vec<ast::TableInternalId> = Vec::new();
    for agg in &plan.aggregates {
        for expr in agg.computed_exprs() {
            walk_expr(expr, &mut |e: &ast::Expr| -> Result<WalkControl> {
                if let ast::Expr::SubqueryResult { subquery_id, .. } = e {
                    aggregate_subquery_ids.push(*subquery_id);
                }
                Ok(WalkControl::Continue)
            })
            .expect("walking an expression with an infallible visitor cannot fail");
        }
    }

    // The value of `count(*) IN (SELECT ...)` is known only when the group is
    // output, so its subquery must read the columns of that group.
    let mut aggregate_in_subquery_ids: Vec<ast::TableInternalId> = Vec::new();
    if has_grouped_output {
        for rc in &plan.result_columns {
            walk_expr(&rc.expr, &mut |e: &ast::Expr| -> Result<WalkControl> {
                if let ast::Expr::SubqueryResult {
                    subquery_id,
                    lhs: Some(lhs),
                    ..
                } = e
                {
                    if contains_aggregate(lhs, &plan.aggregates) {
                        aggregate_in_subquery_ids.push(*subquery_id);
                    }
                }
                Ok(WalkControl::Continue)
            })
            .expect("walking an expression with an infallible visitor cannot fail");
        }
    }

    let mut output_phase_subquery_ids: Vec<ast::TableInternalId> = Vec::new();
    for subquery in plan.non_from_clause_subqueries.iter_mut() {
        // Binding marks a subquery that reads an aggregate this query computes.
        // It must run in the aggregate-output phase, after that aggregate has
        // been finalized into a register.
        // A subquery in a query that computes no aggregate, or outside the
        // result columns, ORDER BY and HAVING (sqlite3Select), runs as any
        // other and finds no value for the aggregate, as in SQLite.
        let reads_aggregate_of_this_query = subquery
            .reads_aggregate
            .as_ref()
            .is_some_and(|(depth, _)| *depth == 0)
            && !plan.aggregates.is_empty()
            && matches!(
                subquery.origin,
                SubqueryOrigin::SelectList
                    | SubqueryOrigin::SelectOrderBy
                    | SubqueryOrigin::SelectHaving
            );
        if reads_aggregate_of_this_query && aggregate_subquery_ids.contains(&subquery.internal_id) {
            // In the arguments of an aggregate of the same query, the
            // subquery reads an aggregate that no query computes. SQLite
            // codes the subquery with the arguments (AggStep), and its code
            // reports the misuse (expr.c, TK_AGG_FUNCTION). SQLite codes each
            // aggregate that it computes, also one in an ORDER BY that it
            // drops or in an EXISTS query.
            let (_, name) = subquery
                .reads_aggregate
                .as_ref()
                .expect("the subquery reads an aggregate of this query");
            let error =
                crate::LimboError::MisusedAggregate(format!("misuse of aggregate: {name}()"));
            let SubqueryState::Unevaluated {
                plan: Some(subquery_plan),
            } = &mut subquery.state
            else {
                unreachable!("a subquery is planned before its phase is decided");
            };
            let held = match subquery_plan.as_mut() {
                Plan::Select(select) => &mut select.codegen_error,
                // The first SELECT of a compound is coded first.
                Plan::CompoundSelect {
                    left, right_most, ..
                } => match left.first_mut() {
                    Some((first, _)) => &mut first.codegen_error,
                    None => &mut right_most.codegen_error,
                },
                _ => unreachable!("a subquery expression is a SELECT or a compound SELECT"),
            };
            held.get_or_insert(error);
        } else if reads_aggregate_of_this_query {
            subquery.eval_phase = if has_grouped_output {
                SubqueryEvalPhase::GroupedOutput
            } else {
                SubqueryEvalPhase::UngroupedAggregateOutput
            };
            output_phase_subquery_ids.push(subquery.internal_id);
            continue;
        }
        // These subqueries run once per input row: in output columns and
        // ORDER BY keys of a query without aggregation, in GROUP BY keys, and
        // in an aggregate's arguments or FILTER clause.
        let runs_once_per_input_row = match subquery.origin {
            SubqueryOrigin::SelectList | SubqueryOrigin::SelectOrderBy => has_direct_row_output,
            SubqueryOrigin::SelectGroupBy => true,
            _ => false,
        } || aggregate_subquery_ids.contains(&subquery.internal_id);
        subquery.eval_phase = match subquery.origin {
            // The unmatched-rows pass of a RIGHT or FULL JOIN enters the row
            // body directly, skipping the loops where a correlated subquery
            // would otherwise run. So such a subquery runs in the row body,
            // where it sees the NULL left-table row, as in SQLite:
            //   count(*) FILTER (WHERE EXISTS (SELECT 1 FROM t WHERE t.x = l.c))
            _ if subquery.correlated && has_unmatched_right_rows && runs_once_per_input_row => {
                SubqueryEvalPhase::RowOutput
            }
            SubqueryOrigin::SelectHaving | SubqueryOrigin::SelectOrderBy
                if has_grouped_output
                    && !aggregate_subquery_ids.contains(&subquery.internal_id) =>
            {
                SubqueryEvalPhase::GroupedOutput
            }
            // A subquery that reads no outer column gives the same rows for
            // each group, so it runs only once, before the loop.
            SubqueryOrigin::SelectList
                if subquery.correlated
                    && aggregate_in_subquery_ids.contains(&subquery.internal_id) =>
            {
                SubqueryEvalPhase::GroupedOutput
            }
            // HAVING without GROUP BY filters the one aggregate row, so a
            // correlated subquery in it reads the row values saved for it.
            SubqueryOrigin::SelectHaving
                if subquery.correlated
                    && !aggregate_subquery_ids.contains(&subquery.internal_id) =>
            {
                SubqueryEvalPhase::UngroupedAggregateOutput
            }
            // A correlated subquery in the result columns of an aggregate query
            // without GROUP BY reads the same saved row as the bare columns.
            // Run in the loop, it would read the last row when its result
            // column is computed after the loop.
            SubqueryOrigin::SelectList
                if subquery.correlated
                    && has_ungrouped_aggregate_output
                    && !aggregate_subquery_ids.contains(&subquery.internal_id) =>
            {
                output_phase_subquery_ids.push(subquery.internal_id);
                SubqueryEvalPhase::UngroupedAggregateOutput
            }
            _ => subquery.origin.phase_floor(),
        };
    }

    // A result column that reads one of these subqueries depends on a value
    // computed in the output phase, so it must be evaluated there
    // rather than once per input row — the same treatment SQLite gives any
    // result-column expression that references an aggregate result (select.c
    // evaluates those after the aggregation loop, in the output step). Mark it
    // so the emitter defers it, instead of taking an arbitrary row's NULL
    // during the scan.
    if !output_phase_subquery_ids.is_empty() {
        for rc in plan.result_columns.iter_mut() {
            if !rc.contains_aggregates && expr_reads_subquery(&rc.expr, &output_phase_subquery_ids)
            {
                rc.contains_aggregates = true;
            }
        }
    }

    let columns_read_by_group_subqueries =
        columns_read_by_subqueries(plan, SubqueryEvalPhase::GroupedOutput);
    if let Some(group_by) = plan.group_by.as_mut() {
        group_by.exprs_saved_for_output = columns_read_by_group_subqueries;
    }
    Ok(())
}

/// Saves the GROUP BY values that the direct arguments of the aggregates read, because the
/// arguments are computed after the group's last row.
/// Example: `f` in `percentile_disc(f) WITHIN GROUP (ORDER BY x)` with `GROUP BY f`.
fn save_group_values_of_direct_arguments(plan: &mut SelectPlan) -> Result<()> {
    let group_exprs = plan.group_by.as_ref().map_or(&[][..], |g| &g.exprs);
    let mut saved = Vec::new();
    for arg in plan
        .aggregates
        .iter()
        .flat_map(|agg| agg.direct_arguments().unwrap_or_default())
    {
        walk_expr(arg, &mut |e: &ast::Expr| -> Result<WalkControl> {
            if group_exprs
                .iter()
                .any(|group| crate::util::exprs_are_equivalent(group, e))
            {
                saved.push(e.clone());
                return Ok(WalkControl::SkipChildren);
            }
            match e {
                // FIXME(pg-ungrouped-column): PostgreSQL rejects an ungrouped column with 42803,
                // and accepts one that depends on a grouped primary key. A check of GROUP BY
                // that reads direct arguments too would replace this refusal.
                ast::Expr::Column { table, .. } | ast::Expr::RowId { table, .. }
                    if plan
                        .table_references
                        .find_joined_table_by_internal_id(*table)
                        .is_some() =>
                {
                    Err(crate::LimboError::NotSupported(
                        "a direct argument of an ordered-set aggregate that reads a column \
                         outside GROUP BY"
                            .to_string(),
                    ))
                }
                // A correlated subquery runs for each input row, so it has no value for a group
                // with no rows, and it can read an ungrouped column.
                ast::Expr::SubqueryResult {
                    subquery_id,
                    lhs: _lhs,
                    not_in: _not_in,
                    query_type: _query_type,
                } if plan
                    .non_from_clause_subqueries
                    .iter()
                    .any(|s| s.internal_id == *subquery_id && s.correlated) =>
                {
                    Err(crate::LimboError::NotSupported(
                        "a direct argument of an ordered-set aggregate with a subquery that \
                         reads a column of an outer query"
                            .to_string(),
                    ))
                }
                _ => Ok(WalkControl::Continue),
            }
        })?;
    }
    if let Some(group_by) = plan.group_by.as_mut() {
        group_by.exprs_saved_for_output.extend(saved);
    }
    Ok(())
}

/// The columns of `plan`'s own tables that are read by its subqueries that run
/// in `phase`.
pub(super) fn columns_read_by_subqueries(
    plan: &SelectPlan,
    phase: SubqueryEvalPhase,
) -> Vec<ast::Expr> {
    let mut columns = Vec::new();
    for subquery in &plan.non_from_clause_subqueries {
        let SubqueryState::Unevaluated {
            plan: Some(subquery_plan),
        } = &subquery.state
        else {
            continue;
        };
        if subquery.eval_phase != phase {
            continue;
        }
        for outer_ref in subquery_plan.used_outer_query_refs() {
            let table = outer_ref.internal_id;
            if plan
                .table_references
                .find_joined_table_by_internal_id(table)
                .is_none()
            {
                continue;
            }
            for column in outer_ref.col_used_mask.iter() {
                columns.push(ast::Expr::Column {
                    database: None,
                    table,
                    column,
                    is_rowid_alias: outer_ref.columns()[column].is_rowid_alias(),
                });
            }
            if outer_ref.rowid_referenced {
                columns.push(ast::Expr::RowId {
                    database: None,
                    table,
                });
            }
        }
    }
    columns
}

/// True when `expr` reads one of the given subqueries.
fn expr_reads_subquery(expr: &ast::Expr, subquery_ids: &[ast::TableInternalId]) -> bool {
    let mut found = false;
    let _ = walk_expr(expr, &mut |e: &ast::Expr| -> Result<WalkControl> {
        if let ast::Expr::SubqueryResult { subquery_id, .. } = e {
            if subquery_ids.contains(subquery_id) {
                found = true;
                return Ok(WalkControl::SkipChildren);
            }
        }
        Ok(WalkControl::Continue)
    });
    found
}
