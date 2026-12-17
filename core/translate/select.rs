use super::emitter::{emit_program, TranslateCtx};
use super::expr_context::ExprContext;
use super::plan::{
    default_column_name, result_column_name_from_subquery, Distinctness, InSeekSource,
    JoinOrderMember, NamedWindowBound, NamedWindowDef, Operation, OuterQueryReference,
    QueryDestination, Search, TableReferences, Window,
};
use crate::ast::ResultColumn;
use crate::ast::SortOrder;
use crate::ast::{self, CompoundSelect, Expr};
use crate::dialect::{ClauseKind, ExistsQuery, Refusal, ResultAliases};
use crate::schema::{Column, Table};
use crate::stack::trace_stack;
use crate::sync::Arc;
use crate::translate::bind::BindContext;
use crate::translate::collate::{compound_order_by_collation, CollationSeq, TextCollation};
use crate::translate::emitter::{OperationMode, Resolver};
use crate::translate::expand::{expand_select, CteScope};
use crate::translate::expr::expr_type::select_column_type;
use crate::translate::expr::{
    bind_and_rewrite_expr, bind_names_and_subqueries, column_reference_name, expr_is_volatile,
    expr_vector_size, skip_parens_and_collate, walk_expr, walk_expr_mut, BindScope,
    QueryBindContext, WalkControl,
};
use crate::translate::group_by::compute_group_by_sort_order;
use crate::translate::insert::expr_contains_subquery;
use crate::translate::optimizer::{optimize_plan, Optimizable};
use crate::translate::plan::SubqueryOrigin;
use crate::translate::plan::{
    GroupBy, NameSource, Plan, ResultSetColumn, SelectPlan, SubqueryState, WhereTerm,
};
use crate::translate::planner::{
    append_vtab_predicates_to_where_clause, bind_join_conditions,
    break_predicate_at_and_boundaries, parse_limit, parse_where,
};
use crate::translate::result_row::emit_select_result;
use crate::translate::subquery::{bind_subqueries_from_values, plan_bound_query};
use crate::translate::window::plan_windows;
use crate::util::{exprs_are_equivalent, exprs_are_equivalent_as_written, normalize_ident};
use crate::vdbe::builder::ProgramBuilderOpts;
use crate::vdbe::insn::Insn;
use crate::HashSet;
use crate::{vdbe::builder::ProgramBuilder, Result};
use std::borrow::Cow;

#[turso_macros::trace_stack]
pub fn translate_select(
    select: ast::Select,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    query_destination: QueryDestination,
    connection: &Arc<crate::Connection>,
    root: &BindScope,
) -> Result<usize> {
    let query = bind_query(
        select,
        resolver,
        &mut program.binding(),
        query_destination,
        connection,
        root,
        false,
    )?;
    compile_query(query, resolver, program, connection)
}

/// Finds the column of the target table that the value at a position of a
/// row of an INSERT is written to. None for a value with no column.
pub(super) type InsertTargetColumn<'a, 'c> = &'a dyn Fn(usize) -> Option<&'c Column>;

/// A SELECT whose names are bound and whose execution plan is pending.
pub(super) struct BoundQuery {
    pub(super) plan: Plan,
}

#[turso_macros::trace_stack]
pub(super) fn bind_query(
    select: ast::Select,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    destination: QueryDestination,
    connection: &Arc<crate::Connection>,
    start: &BindScope,
    is_insert_source: bool,
) -> Result<BoundQuery> {
    let plan = bind_select_arms(
        select.body.select,
        select.body.compounds,
        select.with,
        select.order_by,
        select.limit,
        resolver,
        binder,
        &[],
        start,
        destination,
        connection,
        if is_insert_source {
            crate::dialect::ResultListUse::InsertSource
        } else {
            crate::dialect::ResultListUse::Query
        },
    )?;
    Ok(BoundQuery { plan })
}

#[turso_macros::trace_stack]
pub(super) fn compile_query(
    query: BoundQuery,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<crate::Connection>,
) -> Result<usize> {
    let BoundQuery { mut plan } = query;
    plan_bound_query(program, &mut plan, resolver)?;
    if program.trigger.is_some() {
        if let Some(virtual_table) = plan_first_virtual_table_name(&plan) {
            crate::bail_parse_error!("unsafe use of virtual table \"{}\"", virtual_table);
        }
    }
    emit_select_plan(plan, resolver, program, connection)
}

/// Converts each value that `plan`, the source of an INSERT, gives to the
/// column that stores it, which `target_column` finds by the position of
/// the value, in a dialect that types (transformInsertRow in PostgreSQL).
pub(super) fn assign_insert_source(
    plan: &mut Plan,
    target_column: InsertTargetColumn<'_, '_>,
    typing: &crate::translate::typing::StatementTyping,
) -> Result<()> {
    let Plan::Select(select) = plan else {
        // FIXME(pg-typer-hooks): PostgreSQL converts the columns of the
        // source above the source query, which it reads as a subquery in
        // FROM. The engine reads the rows of the source as they are, so a
        // conversion of each arm of a set operation, after the operation,
        // needs that subquery here.
        return Err(crate::dialect::typer::not_wired(
            "an INSERT whose source is a set operation",
        ));
    };
    let SelectPlan {
        values,
        result_columns,
        table_references,
        bound_clauses,
        ..
    } = &mut **select;
    let assign = |value: &mut ast::Expr, position: usize| {
        typing.assign_insert_value(value, target_column(position), Some(&*table_references))
    };
    if !values.is_empty() {
        for row in values.iter_mut() {
            for (position, value) in row.iter_mut().enumerate() {
                assign(value, position)?;
            }
        }
        return Ok(());
    }
    if bound_clauses
        .as_ref()
        .is_some_and(|clauses| clauses.is_distinct())
    {
        // FIXME(pg-typer-hooks): as for a set operation. A conversion of a
        // result column here would run before DISTINCT compares the rows.
        return Err(crate::dialect::typer::not_wired(
            "an INSERT whose source is a SELECT DISTINCT",
        ));
    }
    for (position, column) in result_columns.iter_mut().enumerate() {
        assign(&mut column.expr, position)?;
        column.value_type = Some(typing.value_type(&column.expr, Some(&*table_references)));
    }
    Ok(())
}

/// Optimize and emit bytecode for an already-prepared select plan.
#[turso_macros::trace_stack]
pub fn emit_select_plan(
    mut plan: Plan,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<crate::Connection>,
) -> Result<usize> {
    optimize_plan(program, &mut plan, resolver, connection)?;
    let num_result_cols;
    let opts = match &plan {
        Plan::Select(select) => {
            num_result_cols = select.result_columns.len();
            ProgramBuilderOpts {
                num_cursors: count_required_cursors_for_simple_select(select),
                approx_num_insns: estimate_num_instructions_for_simple_select(select),
                approx_num_labels: estimate_num_labels_for_simple_select(select),
            }
        }
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            // Compound Selects must return the same number of columns
            num_result_cols = right_most.result_columns.len();

            ProgramBuilderOpts {
                num_cursors: count_required_cursors_for_simple_select(right_most)
                    + left
                        .iter()
                        .map(|(plan, _)| count_required_cursors_for_simple_select(plan))
                        .sum::<usize>(),
                approx_num_insns: estimate_num_instructions_for_simple_select(right_most)
                    + left
                        .iter()
                        .map(|(plan, _)| estimate_num_instructions_for_simple_select(plan))
                        .sum::<usize>(),
                approx_num_labels: estimate_num_labels_for_simple_select(right_most)
                    + left
                        .iter()
                        .map(|(plan, _)| estimate_num_labels_for_simple_select(plan))
                        .sum::<usize>(),
            }
        }
        Plan::RecursiveCte(recursive_cte) => {
            num_result_cols = recursive_cte.initial_query.select_result_columns().len();
            ProgramBuilderOpts {
                num_cursors: count_required_cursors_for_plan(&plan),
                approx_num_insns: estimate_num_instructions_for_plan(&plan),
                approx_num_labels: estimate_num_labels_for_plan(&plan),
            }
        }
        _ => crate::bail_parse_error!("emit_select_plan called with non-SELECT plan"),
    };

    program.extend(&opts);
    emit_program(connection, resolver, program, plan)?;
    Ok(num_result_cols)
}

fn plan_first_virtual_table_name(plan: &Plan) -> Option<String> {
    match plan {
        Plan::Select(select_plan) => select_plan_first_virtual_table_name(select_plan),
        Plan::CompoundSelect {
            left, right_most, ..
        } => select_plan_first_virtual_table_name(right_most).or_else(|| {
            left.iter()
                .find_map(|(plan, _)| select_plan_first_virtual_table_name(plan))
        }),
        Plan::RecursiveCte(recursive_cte) => {
            plan_first_virtual_table_name(&recursive_cte.initial_query)
                .or_else(|| plan_first_virtual_table_name(&recursive_cte.recursive_query))
        }
        Plan::Delete(_) | Plan::Update(_) => None,
    }
}

fn select_plan_first_virtual_table_name(select_plan: &SelectPlan) -> Option<String> {
    for joined_table in select_plan.joined_tables() {
        match &joined_table.table {
            Table::Virtual(virtual_table) if !virtual_table.innocuous => {
                return Some(virtual_table.name.clone());
            }
            Table::FromClauseSubquery(from_clause_subquery) => {
                if let Some(name) = plan_first_virtual_table_name(&from_clause_subquery.plan) {
                    return Some(name);
                }
            }
            _ => {}
        }
    }
    for subquery in &select_plan.non_from_clause_subqueries {
        if let SubqueryState::Unevaluated { plan: Some(plan) } = &subquery.state {
            if let Plan::Select(plan) = plan.as_ref() {
                if let Some(name) = select_plan_first_virtual_table_name(plan) {
                    return Some(name);
                }
            }
        }
    }
    None
}

/// Plans `select` and the subqueries in it, for a query that no other query
/// contains.
pub fn prepare_select_plan(
    select: ast::Select,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    query_destination: QueryDestination,
    connection: &Arc<crate::Connection>,
) -> Result<Plan> {
    let mut plan = bind_select(
        select,
        resolver,
        &mut program.binding(),
        &[],
        &BindScope::default(),
        query_destination,
        connection,
    )?;
    plan_bound_query(program, &mut plan, resolver)?;
    Ok(plan)
}

/// Binds `select` and all its nested queries. The same Plan storage carries
/// resolved expressions to [plan_bound_query] without a second AST. `start` is the scope
/// that the query starts from: [BindScope::nested] of the clause that
/// contains `select`, or the root scope of a statement. A view starts from
/// [BindScope::default], as it cannot name anything outside itself. The subqueries in `select` are planned
/// when the query that contains it is planned, so that a subquery in a clause
/// that the planner drops is not planned.
pub(super) fn bind_select(
    select: ast::Select,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    outer_query_refs: &[OuterQueryReference],
    start: &BindScope,
    query_destination: QueryDestination,
    connection: &Arc<crate::Connection>,
) -> Result<Plan> {
    bind_select_arms(
        select.body.select,
        select.body.compounds,
        select.with,
        select.order_by,
        select.limit,
        resolver,
        binder,
        outer_query_refs,
        start,
        query_destination,
        connection,
        crate::dialect::ResultListUse::Query,
    )
}

/// Binds a first SELECT arm followed by zero or more compound arms, as
/// [bind_select] does.
///
/// Accepting the arms directly lets recursive CTE planning divide a stored
/// SELECT without allocating temporary compound-arm vectors.
#[expect(clippy::too_many_arguments)]
#[turso_macros::trace_stack]
pub(super) fn bind_select_arms(
    first_arm: ast::OneSelect,
    compound_arms: impl IntoIterator<Item = CompoundSelect, IntoIter: ExactSizeIterator>,
    with: Option<ast::With>,
    order_by: Vec<ast::SortedColumn>,
    limit: Option<ast::Limit>,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    outer_query_refs: &[OuterQueryReference],
    start: &BindScope,
    query_destination: QueryDestination,
    connection: &Arc<crate::Connection>,
    result_list_use: crate::dialect::ResultListUse,
) -> Result<Plan> {
    let is_insert_source = result_list_use == crate::dialect::ResultListUse::InsertSource;
    let _nested_query = resolver.enter_nested_query()?;
    // Like SQLite's With.pOuter, the CTEs of `with` are found before the CTEs
    // of the enclosing queries.
    let cte_scope = with
        .map(|with| CteScope::new(with, start.ctes, outer_query_refs, binder))
        .transpose()?;
    let scope = BindScope {
        parent: start.parent,
        ctes: cte_scope.as_ref().or(start.ctes),
        ..start.root()
    };
    // The length tells whether there are compound arms. A peek would keep a
    // copy of the next arm in this frame and in the frame of
    // bind_compound_select while the arms are bound.
    let compound_arms = compound_arms.into_iter();
    let plan = if compound_arms.len() == 0 {
        let mut select = bind_select_arm(
            first_arm,
            resolver,
            binder,
            limit,
            order_by,
            &scope,
            outer_query_refs,
            query_destination,
            connection,
            is_insert_source,
        )?;
        // A VALUES list completes its columns when it gives them their
        // common type.
        if select.values.is_empty() {
            match &select.bound_clauses {
                // plan_bound_select codes NULL for each part of these
                // columns that is no window call. The typer completes the
                // columns as the planner codes them, so that it checks no
                // value that is never evaluated.
                Some(clauses)
                    if clauses.columns_never_evaluated
                        && exists_drops_result_columns(
                            &select,
                            &clauses.windows,
                            clauses.exists_query,
                            resolver,
                        ) =>
                {
                    let columns_as_written = std::cell::RefCell::new(Vec::new());
                    resolver.typing.finish_unevaluated_result_list(
                        &mut select.result_columns,
                        &select.table_references,
                        |expr| {
                            columns_as_written.borrow_mut().push(expr.clone());
                            keep_only_window_calls(expr, &clauses.windows, |_| true)
                        },
                    )?;
                    if let Some(clauses) = &mut select.bound_clauses {
                        clauses.columns_as_written = columns_as_written.into_inner();
                    }
                }
                // PostgreSQL completes the result list after every clause of
                // the query (resolveTargetListUnknowns at the end of
                // transformSelectStmt). The source of an INSERT keeps a
                // column with no type, which takes the type of its target
                // column, and so does a term of a recursive CTE, whose
                // columns take the common type of both terms.
                _ => resolver.typing.finish_result_list(
                    &mut select.result_columns,
                    result_list_use,
                    &select.table_references,
                )?,
            }
        }
        Plan::Select(select)
    } else {
        let first = bind_first_compound_arm(
            first_arm,
            resolver,
            binder,
            &scope,
            outer_query_refs,
            &query_destination,
            connection,
        )?;
        bind_compound_select(
            first,
            compound_arms,
            &scope,
            order_by,
            limit,
            resolver,
            binder,
            outer_query_refs,
            query_destination,
            connection,
        )?
    };
    Ok(plan)
}

/// Binds the first arm of a compound SELECT. The arm can hold the nested FROM
/// subqueries. This function is not inlined, so that the copy of the query
/// destination is not in the frame of [bind_select_arms] while
/// the arm is bound.
#[inline(never)]
fn bind_first_compound_arm(
    first_arm: ast::OneSelect,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    scope: &BindScope,
    outer_query_refs: &[OuterQueryReference],
    query_destination: &QueryDestination,
    connection: &Arc<crate::Connection>,
) -> Result<Box<SelectPlan>> {
    // As in PostgreSQL, each arm is a query inside the compound SELECT.
    resolver.required_permissions.in_query(|| {
        bind_select_arm(
            first_arm,
            resolver,
            binder,
            None,
            vec![],
            scope,
            outer_query_refs,
            query_destination.clone(),
            connection,
            false,
        )
    })
}

/// Binds a compound SELECT: the plan of its first arm and the compound arms
/// after it.
///
/// This function is not inlined, so that the values of the compound plan are
/// not in the stack frame of [bind_select_arms].
#[expect(clippy::too_many_arguments)]
#[inline(never)]
fn bind_compound_select(
    first: Box<SelectPlan>,
    compound_arms: impl ExactSizeIterator<Item = CompoundSelect>,
    scope: &BindScope,
    order_by: Vec<ast::SortedColumn>,
    limit: Option<ast::Limit>,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    outer_query_refs: &[OuterQueryReference],
    query_destination: QueryDestination,
    connection: &Arc<crate::Connection>,
) -> Result<Plan> {
    let mut last = first;
    let mut left = Vec::with_capacity(compound_arms.len());
    for CompoundSelect {
        select: compound_select,
        operator,
    } in compound_arms
    {
        push_compound_arm(&mut left, last, operator);
        last = resolver.required_permissions.in_query(|| {
            bind_select_arm(
                compound_select,
                resolver,
                binder,
                None,
                vec![],
                scope,
                outer_query_refs,
                query_destination.clone(),
                connection,
                false,
            )
        })?;
    }

    finish_compound_binding(
        left, last, order_by, limit, scope, resolver, binder, connection,
    )
}

/// Adds a planned arm of a compound SELECT to the arms on the left. This
/// function is not inlined, so that the [SelectPlan] that it moves out of the
/// [Box] is not in the frame of [bind_compound_select] while the
/// next arm is bound.
#[inline(never)]
fn push_compound_arm(
    left: &mut Vec<(SelectPlan, ast::CompoundOperator)>,
    arm: Box<SelectPlan>,
    operator: ast::CompoundOperator,
) {
    left.push((*arm, operator));
}

/// Makes the plan of a compound SELECT from its planned arms. Then plans its
/// LIMIT, OFFSET and ORDER BY.
#[expect(clippy::too_many_arguments)]
#[inline(never)]
fn finish_compound_binding(
    mut left: Vec<(SelectPlan, ast::CompoundOperator)>,
    mut last: Box<SelectPlan>,
    order_by: Vec<ast::SortedColumn>,
    limit: Option<ast::Limit>,
    scope: &BindScope,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<crate::Connection>,
) -> Result<Plan> {
    let right_most_num_result_columns = last.result_columns.len();
    for (plan, operator) in &left {
        if plan.result_columns.len() != right_most_num_result_columns {
            return Err(resolver
                .catalog
                .dialect
                .refusal_error(Refusal::CompoundColumnCount {
                    operator: &operator.to_string(),
                }));
        }
    }
    crate::translate::collate::cast_compound_columns(&mut left, &mut last, resolver)?;
    let root = scope.root();
    // The rightmost arm evaluates the subqueries of the LIMIT and OFFSET of
    // the compound.
    let query = QueryBindContext::default();
    let scope = BindScope {
        query: Some(&query),
        ..*scope
    };
    let (limit, offset) = limit.map_or(Ok((None, None)), |limit| {
        parse_limit(
            limit,
            (&[], last.table_references.outer_query_refs()),
            &scope,
            resolver,
            binder,
            connection,
        )
    })?;
    last.non_from_clause_subqueries
        .extend(query.subqueries.into_inner());

    // ORDER BY names can come from any arm of a compound SELECT.
    let all_plans: Vec<&SelectPlan> = left
        .iter()
        .map(|(plan, _)| plan)
        .chain(std::iter::once(&*last))
        .collect();
    let order_by = resolve_compound_order_by(&order_by, &all_plans, &root, resolver)?;

    Ok(Plan::CompoundSelect {
        left,
        right_most: last,
        limit,
        offset,
        order_by,
    })
}

#[expect(clippy::too_many_arguments)]
#[turso_macros::trace_stack]
fn bind_select_arm(
    select: ast::OneSelect,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    limit: Option<ast::Limit>,
    order_by: Vec<ast::SortedColumn>,
    scope: &BindScope,
    outer_query_refs: &[OuterQueryReference],
    query_destination: QueryDestination,
    connection: &Arc<crate::Connection>,
    is_insert_source: bool,
) -> Result<Box<SelectPlan>> {
    match select {
        ast::OneSelect::Select {
            columns,
            from,
            where_clause,
            group_by,
            distinctness,
            window_clause,
        } => {
            let mut head = prepare_select_head(
                columns,
                where_clause,
                group_by,
                distinctness,
                window_clause,
                limit,
                order_by,
                query_destination,
                outer_query_refs,
            );
            head.columns = expand_select(
                std::mem::take(&mut head.columns),
                from,
                scope,
                &mut head.table_references,
                &mut head.where_predicates,
                &mut head.vtab_predicates,
                resolver,
                binder,
                connection,
            )?;

            bind_expanded_select(head, scope, resolver, binder, connection)
        }
        ast::OneSelect::Values(values) => bind_values(
            values,
            limit,
            order_by,
            scope,
            outer_query_refs,
            query_destination,
            resolver,
            binder,
            connection,
            is_insert_source,
        ),
    }
}

/// The values of a SELECT core that are alive while its FROM clause is bound.
struct SelectHead {
    columns: Vec<ResultColumn>,
    where_clause: Option<Box<ast::Expr>>,
    group_by: Option<ast::GroupBy>,
    distinctness: Option<ast::SelectDistinctness>,
    window_clause: Vec<ast::WindowDef>,
    where_predicates: Vec<WhereTerm>,
    vtab_predicates: Vec<ast::Expr>,
    table_references: TableReferences,
    limit: Option<ast::Limit>,
    order_by: Vec<ast::SortedColumn>,
    query_destination: QueryDestination,
}

/// Makes the [SelectHead] that the FROM clause of a SELECT core is planned
/// into.
///
/// [bind_select_arm] is on the stack one time for each level of
/// nested FROM subqueries. This function is not inlined, so that its values
/// are not in that frame while the nested subqueries are bound. The head is
/// in a [Box] for the same reason.
#[expect(clippy::too_many_arguments)]
#[inline(never)]
fn prepare_select_head(
    columns: Vec<ResultColumn>,
    where_clause: Option<Box<ast::Expr>>,
    group_by: Option<ast::GroupBy>,
    distinctness: Option<ast::SelectDistinctness>,
    window_clause: Vec<ast::WindowDef>,
    limit: Option<ast::Limit>,
    order_by: Vec<ast::SortedColumn>,
    query_destination: QueryDestination,
    outer_query_refs: &[OuterQueryReference],
) -> Box<SelectHead> {
    Box::new(SelectHead {
        columns,
        where_clause,
        group_by,
        distinctness,
        window_clause,
        where_predicates: vec![],
        vtab_predicates: vec![],
        table_references: TableReferences::new(vec![], outer_query_refs.to_vec()),
        limit,
        order_by,
        query_destination,
    })
}

/// Binds the result columns and clauses after [expand_select] supplies the tables.
///
/// [bind_select_arm] is on the stack one time for each level of
/// nested FROM subqueries. This function is not inlined, so that its large
/// values, for example the [SelectPlan], are on the stack only while it runs,
/// and not while the nested subqueries are bound.
#[inline(never)]
fn bind_expanded_select(
    head: Box<SelectHead>,
    scope: &BindScope,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<crate::Connection>,
) -> Result<Box<SelectPlan>> {
    let SelectHead {
        columns,
        where_clause,
        group_by,
        distinctness,
        window_clause,
        where_predicates,
        vtab_predicates,
        table_references,
        limit,
        order_by,
        query_destination,
    } = *head;
    let result_columns = Vec::with_capacity(columns.len());
    let mut plan = SelectPlan {
        join_order: vec![],
        table_references,
        result_columns,
        where_clause: where_predicates,
        group_by: None,
        order_by: vec![],
        aggregates: vec![],
        limit: None,
        offset: None,
        contains_constant_false_condition: false,
        query_destination,
        distinctness: match &distinctness {
            Some(ast::SelectDistinctness::Distinct) => Distinctness::Distinct {
                ctx: None,
                ordered: false,
            },
            Some(ast::SelectDistinctness::All | ast::SelectDistinctness::DistinctOn(_)) | None => {
                Distinctness::NonDistinct
            }
        },
        values: vec![],
        window: None,
        non_from_clause_subqueries: vec![],
        input_cardinality_hint: None,
        estimated_output_rows: None,
        estimated_cost: None,
        simple_aggregate: None,
        codegen_error: None,
        bound_clauses: None,
    };

    // Like SQLite's resolveSelectStep, every name of every clause is bound
    // before planning starts. This includes subqueries and aggregates.
    // EXISTS only checks whether a row comes out, so ORDER BY and DISTINCT
    // cannot change the result and SQLite drops them (select.c, "dropping
    // superfluous ORDER BY"). The result columns and the ORDER BY are then
    // never evaluated: a term that would fail at runtime (e.g. an integer
    // overflow) must not fail the query. Their names are still bound, so name
    // errors still surface. LIMIT and OFFSET stay: with DISTINCT gone they
    // count plain rows, as in SQLite. An OFFSET after DISTINCT ON counts
    // groups, as in PostgreSQL, so that pair stays whole. Binding gives an arm
    // that is coded as an EXISTS query its destination: only a UNION ALL
    // codes its arms so (SQLite's multiSelect).
    let offset_counts_distinct_on_groups = limit.as_ref().is_some_and(|l| l.offset.is_some())
        && matches!(distinctness, Some(ast::SelectDistinctness::DistinctOn(_)));
    let columns_never_evaluated = matches!(
        plan.query_destination,
        QueryDestination::ExistsSubqueryResult { .. }
    ) && !offset_counts_distinct_on_groups;
    let exists_query = ExistsQuery {
        offset: limit.as_ref().is_some_and(|l| l.offset.is_some()),
        having: group_by.as_ref().is_some_and(|g| g.having.is_some()),
        // Binding finds the aggregates and the windows, and the value of LIMIT.
        aggregates_or_windows: None,
        limit_not_positive_constant: None,
        ..ExistsQuery::default()
    };
    let bind_as_never_evaluated = columns_never_evaluated
        && resolver
            .catalog
            .dialect
            .exists_drops_result_columns(&exists_query);
    let named_windows = bind_window_clause(&window_clause, &columns, &order_by, resolver, binder)?;
    let query = QueryBindContext::select(named_windows);
    let outer_scope = scope;
    let scope = &BindScope {
        query: Some(&query),
        allows_aggregates: true,
        ..*outer_scope
    };

    bind_result_columns(
        columns,
        &mut plan,
        scope,
        bind_as_never_evaluated,
        resolver,
        binder,
        connection,
    )?;

    if plan.result_columns.len() > crate::types::MAX_COLUMN {
        crate::bail_parse_error!("too many columns in result set");
    }

    bind_select_clauses(
        plan,
        query,
        SelectClauses {
            where_clause,
            group_by,
            distinctness,
            vtab_predicates,
            order_by,
            limit,
            bind_as_never_evaluated,
            columns_never_evaluated,
            exists_query,
        },
        outer_scope,
        resolver,
        binder,
        connection,
    )
}

/// The clauses of a SELECT core that [bind_select_clauses] binds.
struct SelectClauses {
    where_clause: Option<Box<ast::Expr>>,
    group_by: Option<ast::GroupBy>,
    distinctness: Option<ast::SelectDistinctness>,
    vtab_predicates: Vec<ast::Expr>,
    order_by: Vec<ast::SortedColumn>,
    limit: Option<ast::Limit>,
    /// The ORDER BY is bound as never evaluated, as in an EXISTS query.
    bind_as_never_evaluated: bool,
    columns_never_evaluated: bool,
    exists_query: ExistsQuery,
}

/// Binds the names of the WHERE, HAVING, GROUP BY, ORDER BY, DISTINCT ON and
/// LIMIT clauses. The result columns are already bound in this scope.
///
/// [bind_expanded_select] is on the stack one time for each level of nested
/// subquery. This function is not inlined, so that its values are in the
/// stack only while a subquery in one of these clauses is bound.
#[inline(never)]
fn bind_select_clauses(
    mut plan: SelectPlan,
    query: QueryBindContext,
    clauses: SelectClauses,
    scope: &BindScope,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<crate::Connection>,
) -> Result<Box<SelectPlan>> {
    let SelectClauses {
        where_clause,
        mut group_by,
        mut distinctness,
        mut vtab_predicates,
        order_by,
        limit,
        bind_as_never_evaluated,
        columns_never_evaluated,
        exists_query,
    } = clauses;
    let set_returning_scan = query.set_returning_scan.get();
    // No name can read the scan of a set-returning call.
    let hidden_tables: Vec<ast::TableInternalId> = scope
        .hidden_tables
        .iter()
        .copied()
        .chain(set_returning_scan)
        .collect();
    let scope = &BindScope {
        query: Some(&query),
        allows_aggregates: true,
        hidden_tables: &hidden_tables,
        ..*scope
    };
    let mut having_predicates = None;
    let mut key = Vec::with_capacity(order_by.len());
    let aggregates_before_order_by;
    let order_by_codegen_error = std::cell::RefCell::new(None);
    // The error that the code of each ORDER BY term reports, in the order of
    // `key`.
    let mut order_by_errors: Vec<Option<crate::LimboError>> = Vec::with_capacity(order_by.len());
    {
        trace_stack!("bind_clauses");
        // Like SQLite's resolveSelectStep, only an aggregate query can call
        // an aggregate in WHERE, ON and HAVING. One in WHERE or ON is an error
        // too, but a later one.
        let has_having = group_by.as_ref().is_some_and(|g| g.having.is_some());
        let having_makes_query_grouped =
            has_having && resolver.catalog.dialect.having_makes_query_grouped();
        let allows_aggregates = group_by.as_ref().is_some_and(|g| !g.exprs.is_empty())
            || !query.aggregates.borrow().is_empty()
            || having_makes_query_grouped;
        if !allows_aggregates && has_having {
            crate::bail_parse_error!("HAVING clause on a non-aggregate query");
        }
        let where_scope = BindScope {
            clause: SubqueryOrigin::SelectWhere,
            allows_aggregates,
            ..*scope
        };
        bind_join_conditions(
            &mut plan.where_clause,
            &mut plan.table_references,
            &plan.result_columns,
            &where_scope,
            resolver,
            binder,
            connection,
        )?;
        let names = clause_visibility(resolver, ClauseKind::Where, false, &plan.result_columns);
        let where_scope = BindScope {
            aliases: names.aliases,
            hides_enclosing_queries: names.hides_enclosing_queries,
            ..where_scope
        };
        parse_where(
            where_clause,
            &mut plan.table_references,
            &where_scope,
            &mut plan.where_clause,
            resolver,
            binder,
            connection,
        )?;
        // SQLite adds table-function arguments after ON and WHERE terms.
        // Some virtual tables select the last constraint for a hidden column.
        append_vtab_predicates_to_where_clause(
            &mut vtab_predicates,
            &mut plan.table_references,
            &where_scope,
            &mut plan.where_clause,
            resolver,
            binder,
            connection,
        )?;

        if let Some(having) = group_by
            .as_mut()
            .and_then(|group_by| group_by.having.take())
        {
            let mut predicates = vec![];
            break_predicate_at_and_boundaries(*having, &mut predicates);
            for expr in predicates.iter_mut() {
                let names = clause_visibility(
                    resolver,
                    ClauseKind::Having,
                    bare_name(expr).is_some(),
                    &plan.result_columns,
                );
                bind_names_and_subqueries(
                    expr,
                    Some(&mut plan.table_references),
                    &BindScope {
                        clause: SubqueryOrigin::SelectHaving,
                        completion: crate::translate::expr::Completion::Place(
                            crate::dialect::ExprPlace::Condition { clause: "HAVING" },
                        ),
                        allows_aggregates,
                        computes_aggregates: true,
                        aliases: names.aliases,
                        hides_enclosing_queries: names.hides_enclosing_queries,
                        ..*scope
                    },
                    resolver,
                    binder,
                    connection,
                )?;
            }
            having_predicates = Some(predicates);
        }
        // FIXME(pg-having-group): PostgreSQL groups all rows into one group
        // when the query has HAVING, even when no aggregate is computed
        // (parse_agg.c, parseCheckAggregates). Turso plans a query without
        // GROUP BY as one group only when the query computes an aggregate,
        // so it refuses the other queries. A plan that makes one group for
        // HAVING alone would replace this check.
        if having_makes_query_grouped
            && group_by.as_ref().is_some_and(|g| g.exprs.is_empty())
            && query.aggregates.borrow().is_empty()
        {
            crate::bail_parse_error!("HAVING clause on a non-aggregate query");
        }
        if let Some(group_by) = &mut group_by {
            for expr in group_by.exprs.iter_mut() {
                let is_copy = replace_column_number_with_copy_of_column_expr(
                    expr,
                    &plan.result_columns,
                    "GROUP BY",
                    &*resolver.catalog.dialect,
                )?;
                if is_copy {
                    complete_copy_of_result_column(expr, &plan, resolver)?;
                    crate::translate::expr::check_result_column_reads_no_aggregate(expr, &query)?;
                } else {
                    let names = clause_visibility(
                        resolver,
                        ClauseKind::GroupBy,
                        bare_name(expr).is_some(),
                        &plan.result_columns,
                    );
                    bind_names_and_subqueries(
                        expr,
                        Some(&mut plan.table_references),
                        &BindScope {
                            clause: SubqueryOrigin::SelectGroupBy,
                            completion: crate::translate::expr::Completion::Place(
                                crate::dialect::ExprPlace::SortOrGroup,
                            ),
                            aliases: names.aliases,
                            alias_is_result_column: names.alias_is_result_column,
                            hides_enclosing_queries: names.hides_enclosing_queries,
                            ..*scope
                        },
                        resolver,
                        binder,
                        connection,
                    )?;
                }
            }
        }

        aggregates_before_order_by = query.aggregates.borrow().len();
        // Like SQLite's sqlite3Select, only an aggregate query computes the
        // aggregates of its ORDER BY (select.c, sqlite3ExprAnalyzeAggList).
        // SQLite drops the ORDER BY of an EXISTS query before it resolves the
        // query (select.c:7475, IgnorableDistinct), so it computes none of them.
        // The ORDER BY holds its own error, as the error of a term is
        // dropped when SQLite does not code the term.
        let order_by_scope = BindScope {
            held_error: Some(&order_by_codegen_error),
            clause: SubqueryOrigin::SelectOrderBy,
            never_evaluated: bind_as_never_evaluated,
            computes_aggregates: allows_aggregates && !bind_as_never_evaluated,
            allows_windows: true,
            ..*scope
        };
        for mut o in order_by {
            bind_sort_term(
                &mut o.expr,
                "ORDER BY",
                &mut plan,
                &order_by_scope,
                resolver,
                binder,
                connection,
            )?;
            key.push((o.expr, o.order.unwrap_or(ast::SortOrder::Asc), o.nulls));
            order_by_errors.push(order_by_codegen_error.take());
        }
        if let Some(ast::SelectDistinctness::DistinctOn(distinct_on)) = &mut distinctness {
            for expr in distinct_on.iter_mut() {
                bind_sort_term(
                    expr,
                    "DISTINCT ON",
                    &mut plan,
                    &order_by_scope,
                    resolver,
                    binder,
                    connection,
                )?;
            }
        }

        (plan.limit, plan.offset) = limit.map_or(Ok((None, None)), |l| {
            parse_limit(
                l,
                (
                    plan.table_references.joined_tables(),
                    plan.table_references.outer_query_refs(),
                ),
                scope,
                resolver,
                binder,
                connection,
            )
        })?;

        // FIXME(pg-project-set): PostgreSQL runs the set-returning calls
        // of a select list after it groups the rows, computes the
        // aggregates and the window functions (grouping_planner,
        // adjust_paths_for_srfs), and DISTINCT ON keeps one of the rows
        // that they return. The scan of the call is a table of the join,
        // which runs before these steps. A step as ProjectSet would replace
        // this refusal.
        if set_returning_scan.is_some()
            && (group_by.is_some()
                || !query.aggregates.borrow().is_empty()
                || !query.windows.borrow().0.is_empty()
                || matches!(distinctness, Some(ast::SelectDistinctness::DistinctOn(_))))
        {
            return Err(crate::LimboError::NotSupported(
                "a set-returning function in a select list with GROUP BY, HAVING, an aggregate, \
                 a window function or DISTINCT ON is not supported"
                    .to_string(),
            ));
        }
        debug_assert_bound(
            &plan,
            &query.windows.borrow().1,
            having_predicates.as_deref(),
            group_by.as_ref(),
            &key,
            distinctness.as_ref(),
        );
    }
    let subqueries_of_group_by = query.scalar_subqueries_of_group_by();
    let QueryBindContext {
        subqueries,
        aggregates,
        windows,
        codegen_error,
        ..
    } = query;
    plan.non_from_clause_subqueries = subqueries.into_inner();
    plan.aggregates = aggregates.into_inner();
    let (windows, _) = windows.into_inner();
    check_ungrouped_columns(
        &plan,
        group_by.as_ref(),
        having_predicates.as_deref(),
        &key,
        &windows,
        &subqueries_of_group_by,
        resolver,
    )?;
    if matches!(distinctness, Some(ast::SelectDistinctness::Distinct)) {
        check_order_by_of_distinct_is_in_select_list(&key, &plan, resolver)?;
    }
    plan.group_by = group_by.map(|group| {
        Box::new(GroupBy {
            exprs: group.exprs.into_iter().map(|expr| *expr).collect(),
            having: having_predicates,
            sort_order: Vec::new(),
            nulls_order: Vec::new(),
            sort_elided: false,
            columns_read_by_group_subqueries: Vec::new(),
            synthesized: false,
        })
    });
    plan.order_by = key;
    plan.codegen_error = codegen_error.into_inner();
    plan.bound_clauses = Some(Box::new(BoundSelectClauses {
        sequence: None,
        remaining_query_depth: resolver.remaining_query_depth(),
        distinctness,
        order_by_errors,
        order_by_codegen_error: order_by_codegen_error.into_inner(),
        windows,
        aggregates_before_order_by,
        columns_never_evaluated,
        exists_query,
        columns_as_written: Vec::new(),
    }));
    Ok(Box::new(plan))
}

/// The clauses of a SELECT core after [bind_expanded_select] has bound their
/// names, for [plan_bound_select].
#[derive(Debug, Clone)]
pub(super) struct BoundSelectClauses {
    pub(super) sequence: Option<(crate::namespace::NamespaceRef, Box<crate::schema::Sequence>)>,
    // The enclosing SELECT scopes have closed by the time we plan windows.
    remaining_query_depth: usize,
    distinctness: Option<ast::SelectDistinctness>,
    /// Errors follow the original ORDER BY terms until the planner drops unused terms.
    order_by_errors: Vec<Option<crate::LimboError>>,
    order_by_codegen_error: Option<crate::LimboError>,
    pub(super) windows: Vec<crate::translate::plan::Window>,
    aggregates_before_order_by: usize,
    columns_never_evaluated: bool,
    exists_query: ExistsQuery,
    /// The result columns as the query wrote them, when the typer of the
    /// statement completed them in the form of an EXISTS query that
    /// evaluates no result column ([bind_select_arms]). PostgreSQL checks
    /// the columns of such a query as it checks any column, so the check of
    /// the ungrouped columns of an enclosing query reads them.
    columns_as_written: Vec<ast::Expr>,
}

impl BoundSelectClauses {
    /// Whether the SELECT has DISTINCT or DISTINCT ON.
    pub(super) fn is_distinct(&self) -> bool {
        matches!(
            self.distinctness,
            Some(ast::SelectDistinctness::Distinct | ast::SelectDistinctness::DistinctOn(_))
        )
    }
}

/// Plans the GROUP BY, ORDER BY, DISTINCT ON and windows of `plan`, whose
/// names are bound.
#[inline(never)]
pub(super) fn plan_bound_select(
    plan: &mut SelectPlan,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
) -> Result<()> {
    let Some(clauses) = plan.bound_clauses.take() else {
        return Ok(());
    };
    let BoundSelectClauses {
        sequence,
        remaining_query_depth,
        distinctness,
        mut order_by_errors,
        order_by_codegen_error,
        mut windows,
        aggregates_before_order_by,
        columns_never_evaluated,
        exists_query,
        columns_as_written: _columns_as_written,
    } = *clauses;
    if let Some((namespace, sequence)) = sequence {
        let value = program.alloc_register();
        let called = program.alloc_register();
        super::sequence::emit_sequence_state_read(
            program,
            resolver,
            namespace,
            &sequence.name,
            &sequence,
            value,
            called,
        )?;
        for (index, register) in [(0, value), (2, called)] {
            let ast::Expr::Cast { expr, .. } = &mut plan.result_columns[index].expr else {
                unreachable!("the sequence view casts its state columns");
            };
            **expr = ast::Expr::Register { register };
        }
    }
    super::row_security::plan_filters(
        program,
        &mut plan.table_references,
        &mut plan.where_clause,
        resolver,
    )?;
    plan.join_order = plan
        .table_references
        .joined_tables()
        .iter()
        .enumerate()
        .map(|(i, t)| JoinOrderMember {
            table_id: t.internal_id,
            original_idx: i,
            is_outer: t.join_info.as_ref().is_some_and(|j| j.is_outer()),
        })
        .collect();
    let mut key = std::mem::take(&mut plan.order_by);
    if let Some(group) = &mut plan.group_by {
        if !group.exprs.is_empty() {
            if let Some(having) = group.having.take() {
                let remaining = move_group_by_only_having_terms_to_where(
                    having,
                    &group.exprs,
                    &plan.aggregates,
                    &plan.table_references,
                    resolver,
                    &mut plan.where_clause,
                )?;
                group.having = (!remaining.is_empty()).then_some(remaining);
            }
        }
    }

    let has_group_by = plan
        .group_by
        .as_ref()
        .is_some_and(|gb| !gb.exprs.is_empty());

    // Remove duplicate ORDER BY expressions, keeping the first occurrence.
    // Duplicates are semantically redundant.
    let mut i = 0;
    while i < key.len() {
        if key[..i]
            .iter()
            .any(|(prev, _, _)| exprs_are_equivalent(prev, &key[i].0))
        {
            key.remove(i);
            order_by_errors.remove(i);
        } else {
            i += 1;
        }
    }

    let distinct_on_expr_count = match distinctness {
        Some(ast::SelectDistinctness::DistinctOn(distinct_on)) => {
            sort_by_distinct_on_exprs(distinct_on, &mut key)?
        }
        _ => 0,
    };

    // SQLite optimizes away ORDER BY clauses after a rowid/INTEGER PRIMARY KEY column
    // when it's FIRST in the ORDER BY, since the table is stored in rowid order.
    // This means we truncate the ORDER BY to just the rowid column.
    // We do this for SQLite compatibility - SQLite truncates before validating, so
    // even invalid constructions like ORDER BY rowid, a IN (SELECT a, b FROM t) pass.
    // SQLite cuts the terms when the table loop gives the ORDER BY
    // (wherePathSatisfiesOrderBy). It sorts the rows of a GROUP BY, and the
    // rows of the inner query of the window rewrite (window.c,
    // sqlite3WindowRewrite), which have no rowid, so it cuts no term then.
    if key.len() > 1
        && plan.table_references.joined_tables().len() == 1
        && !has_group_by
        && windows.is_empty()
    {
        let joined = &plan.table_references.joined_tables()[0];
        let table_id = joined.internal_id;
        let rowid_alias_col = joined
            .btree()
            .and_then(|t| t.get_rowid_alias_column().map(|(idx, _)| idx));

        let first_is_rowid = match key[0].0.as_ref() {
            ast::Expr::Column {
                table,
                column,
                database: _database,
                is_rowid_alias: _is_rowid_alias,
            } => *table == table_id && rowid_alias_col == Some(*column),
            ast::Expr::RowId {
                table,
                database: _database,
            } => *table == table_id,
            _ => false,
        };
        // wherePathSatisfiesOrderBy finds a later term satisfied when it
        // reads the table (sqlite3WhereExprUsage), or reads no table and is a
        // constant. A term such as random() or a subquery that reads no
        // table is not, and then SQLite sorts by every term.
        let later_terms_satisfied = || -> Result<bool> {
            for (term, _, _) in &key[1..] {
                let reads_table = !crate::translate::planner::table_mask_from_expr(
                    term,
                    &plan.table_references,
                    &plan.non_from_clause_subqueries,
                )?
                .is_empty();
                if !reads_table && !term.is_constant(resolver) {
                    return Ok(false);
                }
            }
            Ok(true)
        };
        if first_is_rowid && later_terms_satisfied()? {
            key.truncate(1);
            order_by_errors.truncate(1);
        }
    }

    {
        trace_stack!("process_order_by");
        let is_aggregate_query = has_group_by
            || aggregates_before_order_by > 0
            || plan.result_columns.iter().any(|c| c.contains_aggregates);
        if !is_aggregate_query {
            for (expr, _, _) in key.iter().take(distinct_on_expr_count) {
                if first_aggregate_without_over_clause(expr, resolver)?.is_some() {
                    // FIXME(pg-engine-errors): 0A000 from this text;
                    // NotSupported or a Refusal replaces it.
                    crate::bail_parse_error!(
                        "an aggregate in a SELECT DISTINCT ON expression of a query with no other aggregate is not supported"
                    );
                }
            }
        }
        let has_from = !plan.table_references.joined_tables().is_empty();
        // A query without FROM makes one row, so SQLite's sqlite3WhereBegin
        // finds every ORDER BY term satisfied and never evaluates one. The
        // window rewrite gives the query a FROM (window.c, sqlite3WindowRewrite).
        if !has_from && !is_aggregate_query && windows.is_empty() {
            key.clear();
        }
    }
    plan.order_by = key;

    // Single-row aggregate queries (aggregates without GROUP BY and without window functions)
    // produce exactly one row, so ORDER BY is meaningless. Clearing it here also avoids
    // eagerly validating subqueries in ORDER BY that SQLite would skip due to optimization.
    // Note: HAVING without GROUP BY sets group_by to Some with empty exprs, still single-row.
    let is_single_row_aggregate = !plan.aggregates.is_empty()
        && plan.group_by.as_ref().is_none_or(|gb| gb.exprs.is_empty())
        && windows.is_empty();
    if is_single_row_aggregate {
        let keys_are_aggregate_calls = plan
            .order_by
            .iter()
            .take(distinct_on_expr_count)
            .all(|(expr, _, _)| aggregate_call_name(expr, resolver).is_some());
        if !keys_are_aggregate_calls {
            // FIXME(pg-engine-errors): 0A000 from this text; NotSupported or a Refusal replaces it.
            crate::bail_parse_error!(
                "a SELECT DISTINCT ON expression that computes on an aggregate in a query without GROUP BY is not supported"
            );
        }
        plan.order_by.clear();
    }
    // SQLite codes the ORDER BY terms that it keeps, after the other clauses.
    // A term that it drops reports no error, and the subqueries in it are
    // not coded.
    // The DISTINCT ON terms are always coded.
    let kept_terms = if plan.order_by.is_empty() {
        0
    } else {
        order_by_errors.len()
    };
    let order_by_error = order_by_errors
        .into_iter()
        .take(kept_terms)
        .chain(std::iter::once(order_by_codegen_error))
        .flatten()
        .last();
    if let Some(error) = order_by_error {
        plan.codegen_error = Some(error);
    }
    // Only an ORDER BY subquery can be removed, so the walk is necessary only
    // when there is one.
    if plan
        .non_from_clause_subqueries
        .iter()
        .any(|subquery| subquery.origin == SubqueryOrigin::SelectOrderBy)
    {
        let read = crate::translate::optimizer::collect_subquery_ids_from_exprs(
            plan.result_columns
                .iter()
                .map(|column| &column.expr)
                .chain(plan.order_by.iter().map(|(expr, _, _)| expr.as_ref()))
                .chain(plan.aggregates.iter().flat_map(|agg| agg.input_exprs()))
                .chain(windows.iter().flat_map(|window| {
                    window
                        .partition_by
                        .iter()
                        .chain(window.order_by.iter().map(|(expr, _, _)| expr))
                })),
        )?;
        plan.non_from_clause_subqueries.retain(|subquery| {
            subquery.origin != SubqueryOrigin::SelectOrderBy || read.get(subquery.internal_id)
        });
    }
    let distinct_on_key_count = distinct_on_expr_count.min(plan.order_by.len());
    if distinct_on_key_count > 0 {
        check_distinct_on_can_run_after_the_sort(plan, distinct_on_key_count, resolver)?;
        plan.distinctness = Distinctness::DistinctOn {
            key_count: distinct_on_key_count,
        };
    }

    if let Some(group_by) = &mut plan.group_by {
        // now that we have resolved the ORDER BY expressions and aggregates, we can
        // compute the necessary sort order for the GROUP BY clause
        (group_by.sort_order, group_by.nulls_order) = compute_group_by_sort_order(
            &group_by.exprs,
            &plan.order_by,
            &plan.aggregates,
            resolver,
        );
        debug_assert_eq!(
            group_by.exprs.len(),
            group_by.sort_order.len(),
            "GROUP BY exprs and sort_order must have the same length"
        );
    }

    let columns_never_evaluated = columns_never_evaluated
        && exists_drops_result_columns(plan, &windows, exists_query, resolver);
    if columns_never_evaluated {
        plan.distinctness = Distinctness::NonDistinct;
        // SQLite codes no result column of EXISTS (selectInnerLoop with
        // SRT_Exists). It computes only the aggregates and the windows of the
        // query. The aggregates are in `plan.aggregates`, and the window
        // rewrite finds the window calls in the result columns. So only the
        // window calls stay. Every other part becomes NULL, and the
        // subqueries in it are removed below.
        for column in plan.result_columns.iter_mut() {
            // The typer of a statement completed a typed column in this
            // form when the names were bound (bind_select_arms), so the
            // column stays as the typer wrote it.
            if !matches!(column.expr, Expr::Typed(_)) {
                keep_only_window_calls(&mut column.expr, &windows, |_| true)?;
            }
            column.contains_aggregates =
                first_aggregate_without_over_clause(&column.expr, resolver)?.is_some();
        }
        // SQLite drops the ORDER BY of an EXISTS query before it codes the
        // query, but the window calls in it are already linked to the query
        // (sqlite3WindowLink). It links a call only when its window has the
        // same definition as the window of the first call that it linked,
        // and sqlite3WindowRewrite computes each linked call. So the ORDER BY
        // keeps those calls until the window rewrite has found them.
        let first_window = windows.first();
        for (expr, _, _) in plan.order_by.iter_mut() {
            keep_only_window_calls(expr, &windows, |window| {
                first_window.is_some_and(|first| first.has_same_definition(window))
            })?;
        }
        // A window call that no expression keeps is not computed.
        for window in windows.iter_mut() {
            let mut kept = vec![false; window.functions.len()];
            let kept_exprs = plan
                .result_columns
                .iter()
                .map(|column| &column.expr)
                .chain(plan.order_by.iter().map(|(expr, _, _)| expr.as_ref()));
            for expr in kept_exprs {
                walk_expr(expr, &mut |e: &Expr| -> Result<WalkControl> {
                    for (kept, function) in kept.iter_mut().zip(&window.functions) {
                        *kept |= exprs_are_equivalent(e, &function.original_expr);
                    }
                    Ok(WalkControl::Continue)
                })?;
            }
            let mut kept = kept.into_iter();
            window
                .functions
                .retain(|_| kept.next().expect("one flag for each window function"));
        }
        // Only the subqueries that the aggregates and the windows read stay.
        let read = crate::translate::optimizer::collect_subquery_ids_from_exprs(
            plan.result_columns
                .iter()
                .map(|column| &column.expr)
                .chain(plan.order_by.iter().map(|(expr, _, _)| expr.as_ref()))
                .chain(plan.aggregates.iter().flat_map(|agg| agg.input_exprs()))
                .chain(windows.iter().flat_map(|window| {
                    window
                        .partition_by
                        .iter()
                        .chain(window.order_by.iter().map(|(expr, _, _)| expr))
                })),
        )?;
        plan.non_from_clause_subqueries.retain(|subquery| {
            read.get(subquery.internal_id)
                || !matches!(
                    subquery.origin,
                    SubqueryOrigin::SelectList | SubqueryOrigin::SelectOrderBy
                )
        });
    }
    if !windows.is_empty() {
        plan_windows(program, plan, resolver, &mut windows, remaining_query_depth)?;
    }
    if columns_never_evaluated {
        plan.order_by.clear();
    }

    {
        trace_stack!("validate_plan");
        validate_expr_correct_column_counts(plan, &*resolver.catalog.dialect)?;
    }

    // Return the unoptimized query plan
    Ok(())
}

/// Binds the result columns `columns` of `plan` and adds them to it.
///
/// [bind_expanded_select] is on the stack one time for each level of nested
/// subquery. This function is not inlined, so that its values are in the
/// stack only while a subquery in a result column is bound.
#[inline(never)]
fn bind_result_columns(
    columns: Vec<ResultColumn>,
    plan: &mut SelectPlan,
    scope: &BindScope,
    bind_as_never_evaluated: bool,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    trace_stack!("bind_result_columns");
    for column in columns.into_iter() {
        match column {
            ResultColumn::Star | ResultColumn::TableStar(_) => {
                unreachable!("expand_select replaces every * in the result columns")
            }
            ResultColumn::Expr(mut expr, maybe_alias) => {
                // Take the name before binding replaces the identifier.
                let written_name =
                    column_reference_name(&expr).map(|name| name.as_str().to_string());
                let scan_before = scope.query.and_then(|query| query.set_returning_scan.get());
                // No name can read the scan of a set-returning call.
                let hidden_tables: Vec<ast::TableInternalId> = scope
                    .hidden_tables
                    .iter()
                    .copied()
                    .chain(scan_before)
                    .collect();
                bind_names_and_subqueries(
                    &mut expr,
                    Some(&mut plan.table_references),
                    &BindScope {
                        clause: SubqueryOrigin::SelectList,
                        // The query completes its result list when all of
                        // its clauses are bound.
                        completion: crate::translate::expr::Completion::ByCaller,
                        never_evaluated: bind_as_never_evaluated,
                        computes_aggregates: true,
                        allows_windows: true,
                        allows_set_returning: true,
                        hidden_tables: &hidden_tables,
                        ..*scope
                    },
                    resolver,
                    binder,
                    connection,
                )?;
                let scan = scope.query.and_then(|query| query.set_returning_scan.get());
                if let Some(scan) = scan.filter(|_| scan_before.is_none()) {
                    // FIXME(pg-project-set): see bind_set_returning_call. A
                    // call inside an expression needs the value of the call
                    // for each row that it returns.
                    if !matches!(&*expr, ast::Expr::Column { table, .. } if *table == scan) {
                        return Err(crate::LimboError::NotSupported(
                            "a set-returning function inside an expression of a select list is not supported"
                                .to_string(),
                        ));
                    }
                }
                let contains_aggregates =
                    first_aggregate_without_over_clause(&expr, resolver)?.is_some();
                let (alias, implicit_column_name, written_name) = match maybe_alias {
                    Some(ast::As::As(name)) | Some(ast::As::Elided(name)) => {
                        (Some(name.into_string()), None, None)
                    }
                    Some(ast::As::ImplicitColumnName(name)) => {
                        (None, Some(name.into_string()), written_name)
                    }
                    Some(ast::As::ReplacedColumnName(name)) => {
                        (None, None, Some(name.into_string()))
                    }
                    None => {
                        // A dialect can name a column without a name after a
                        // scalar subquery in it. Binding the expression added
                        // the subquery, with its plan, to the query.
                        let alias = match (&written_name, scope.query) {
                            (None, Some(query)) => result_column_name_from_subquery(
                                &expr,
                                &query.subqueries.borrow(),
                                resolver,
                            ),
                            _ => None,
                        };
                        (alias, None, written_name)
                    }
                };
                let column = ResultSetColumn {
                    alias,
                    implicit_column_name,
                    written_name,
                    name_source: NameSource::of(&expr, Some(&plan.table_references)),
                    expr: *expr,
                    contains_aggregates,
                    values_type: None,
                    value_type: None,
                };
                resolver
                    .typing
                    .assert_result_column_has_name(&column, &plan.table_references);
                plan.result_columns.push(column);
            }
        }
    }
    Ok(())
}
/// The named windows of `window_clause` that a result column or an ORDER BY
/// term of the query uses, with their bases resolved.
///
/// [bind_expanded_select] is on the stack one time for each level of nested
/// subquery. This function is not inlined, so that its values are not in that
/// frame while the nested subqueries are bound.
#[inline(never)]
fn bind_window_clause(
    window_clause: &[ast::WindowDef],
    columns: &[ResultColumn],
    order_by: &[ast::SortedColumn],
    resolver: &Resolver,
    binder: &BindContext<'_>,
) -> Result<Vec<NamedWindowDef>> {
    let mut named_windows: Vec<NamedWindowDef> = Vec::with_capacity(window_clause.len());
    trace_stack!("bind_windows");
    for window_def in window_clause.iter() {
        let name = normalize_ident(resolver.schema().ident_rules(), window_def.name.as_str());
        let mut partition_by: Vec<_> = window_def
            .window
            .partition_by
            .iter()
            .map(|arg| *arg.clone())
            .collect();
        let mut order_by: Vec<_> = window_def
            .window
            .order_by
            .iter()
            .map(|col| {
                (
                    *col.expr.clone(),
                    col.order.unwrap_or(SortOrder::Asc),
                    col.nulls,
                )
            })
            .collect();
        // Chain a `w2 AS (w1 ORDER BY ...)` definition to its base
        // (sqlite3WindowChain, window.c:1276). SQLite's grammar
        // only chains within the WINDOW clause, so:
        // - only EARLIER definitions are candidates, and
        // - the first definition is never chained — its base
        //   name (or a forward reference) is silently ignored,
        //   not an error.
        if let Some(base) = &window_def.window.base {
            if !named_windows.is_empty() {
                let base_name = normalize_ident(resolver.schema().ident_rules(), base.as_str());
                let Some(base_def) = named_windows.iter().rfind(|d| d.name == base_name) else {
                    crate::bail_parse_error!("no such window: {}", base_name);
                };
                if !window_def.window.partition_by.is_empty() {
                    crate::bail_parse_error!(
                        "cannot override PARTITION clause of window: {}",
                        base_name
                    );
                }
                let base_bound = base_def
                    .bound
                    .as_ref()
                    .expect("named defs retain bound until function resolution");
                if !base_bound.order_by.is_empty() && !order_by.is_empty() {
                    crate::bail_parse_error!(
                        "cannot override ORDER BY clause of window: {}",
                        base_name
                    );
                }
                if base_def.user_frame_clause.is_some() {
                    crate::bail_parse_error!(
                        "cannot override frame specification of window: {}",
                        base_name
                    );
                }
                partition_by.clone_from(&base_bound.partition_by);
                if order_by.is_empty() {
                    order_by.clone_from(&base_bound.order_by);
                }
            }
        }
        named_windows.push(NamedWindowDef {
            name,
            user_frame_clause: window_def.window.frame_clause.clone(),
            bound: Some(NamedWindowBound {
                partition_by,
                order_by,
            }),
            names_bound: false,
        });
    }
    // SQLite resolves the names in a named window only when a call uses
    // the window: sqlite3WindowUpdate copies the window into the call,
    // and resolveExprStep then resolves the copy (resolve.c:1315-1320).
    // resolveSelectStep resolves the WINDOW clause itself only when it
    // renames objects (resolve.c:1997). So a window that no call uses
    // is dropped: it reports no error and computes no aggregate. The
    // first call that uses a window binds it (bind_named_window).
    let mut used_names = used_window_names(
        binder.rules,
        columns
            .iter()
            .filter_map(|column| match column {
                ast::ResultColumn::Expr(expr, _) => Some(expr.as_ref()),
                _ => None,
            })
            .chain(order_by.iter().map(|column| column.expr.as_ref())),
    )?;
    // SQLite's parser puts each window at the front of the list, and
    // windowFind (window.c:631) takes the first match, so a call uses the
    // last window with its name. An earlier one is never resolved.
    // A scan from the end keeps that window, and removes its name.
    named_windows.reverse();
    named_windows.retain(|named_window| used_names.remove(&named_window.name));
    named_windows.reverse();
    Ok(named_windows)
}

/// Asks the dialect whether the EXISTS query `exists_query` drops its result
/// columns. Binding has found the aggregates, the windows and the LIMIT of
/// `plan`, which complete the question.
fn exists_drops_result_columns(
    plan: &SelectPlan,
    windows: &[crate::translate::plan::Window],
    exists_query: ExistsQuery,
    resolver: &Resolver,
) -> bool {
    let computes_aggregates_or_windows = !plan.aggregates.is_empty() || !windows.is_empty();
    resolver
        .catalog
        .dialect
        .exists_drops_result_columns(&ExistsQuery {
            aggregates_or_windows: Some(computes_aggregates_or_windows),
            limit_not_positive_constant: Some(
                plan.limit
                    .as_ref()
                    .is_some_and(|limit| limit_is_not_positive_constant(limit, resolver)),
            ),
            ..exists_query
        })
}

/// Whether a LIMIT is the constant 0, or is not a constant: it reads a
/// subquery or calls a function such as random() that is not deterministic.
// FIXME(pg-const-fold): PostgreSQL folds a constant LIMIT before it decides
// (eval_const_expressions in simplify_EXISTS_query), so `LIMIT 1 - 1` counts
// as 0. Turso does not fold LIMIT, so only the literal 0 counts. Constant
// folding in the planner would replace this check.
fn limit_is_not_positive_constant(limit: &Expr, resolver: &Resolver<'_>) -> bool {
    if let Expr::Literal(ast::Literal::Numeric(value)) = limit {
        return value.parse::<i64>().is_ok_and(|value| value <= 0);
    }
    if let Expr::Typed(typed) = limit {
        if let ast::Typed::Const {
            value: ast::Datum::Integer(value),
            ..
        } = typed.as_ref()
        {
            return *value <= 0;
        }
    }
    !limit.is_constant(resolver)
}

/// The names of the named windows that the window calls in `exprs` use,
/// directly or as the base of an inline window.
fn used_window_names<'a>(
    rules: &dyn crate::schema::ident::IdentRules,
    exprs: impl Iterator<Item = &'a Expr>,
) -> Result<HashSet<String>> {
    let mut names = HashSet::default();
    for expr in exprs {
        walk_expr(expr, &mut |expr: &Expr| -> Result<WalkControl> {
            let (Expr::FunctionCall { filter_over, .. }
            | Expr::FunctionCallStar { filter_over, .. }) = expr
            else {
                return Ok(WalkControl::Continue);
            };
            let name = match filter_over.over_clause.as_deref() {
                Some(ast::Over::Name(name)) => Some(name),
                Some(ast::Over::Window(window)) => window.base.as_ref(),
                None => None,
            };
            names.extend(name.map(|name| normalize_ident(rules, name.as_str())));
            Ok(WalkControl::Continue)
        })?;
    }
    Ok(names)
}

/// Replaces each part of `expr` with NULL, except the window calls in it for
/// which `keep` returns true, given the window of the call in `windows`.
fn keep_only_window_calls(
    expr: &mut Expr,
    windows: &[Window],
    keep: impl Fn(&Window) -> bool,
) -> Result<()> {
    let window_of_call = |expr: &Expr| {
        windows.iter().find(|window| {
            window
                .functions
                .iter()
                .any(|function| exprs_are_equivalent(&function.original_expr, expr))
        })
    };
    walk_expr_mut(expr, &mut |expr: &mut Expr| -> Result<WalkControl> {
        if let Some(window) = window_of_call(expr) {
            if !keep(window) {
                *expr = Expr::Literal(ast::Literal::Null);
            }
            return Ok(WalkControl::SkipChildren);
        }
        let mut has_window_call = false;
        walk_expr(expr, &mut |e: &Expr| -> Result<WalkControl> {
            has_window_call |= window_of_call(e).is_some();
            Ok(WalkControl::Continue)
        })?;
        if has_window_call {
            return Ok(WalkControl::Continue);
        }
        *expr = Expr::Literal(ast::Literal::Null);
        Ok(WalkControl::SkipChildren)
    })?;
    Ok(())
}

/// Plans a VALUES clause. This function is not inlined, so that its large
/// values are not in the stack frame of [bind_select_arm].
#[expect(clippy::too_many_arguments)]
#[allow(clippy::vec_box)]
#[inline(never)]
fn bind_values(
    mut values: Vec<Vec<Box<ast::Expr>>>,
    limit: Option<ast::Limit>,
    order_by: Vec<ast::SortedColumn>,
    scope: &BindScope,
    outer_query_refs: &[OuterQueryReference],
    query_destination: QueryDestination,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<crate::Connection>,
    is_insert_source: bool,
) -> Result<Box<SelectPlan>> {
    if !order_by.is_empty() {
        crate::bail_parse_error!("ORDER BY clause is not allowed with VALUES clause");
    }
    if limit.is_some() {
        crate::bail_parse_error!("LIMIT clause is not allowed with VALUES clause");
    }
    let len = values[0].len();
    if len > crate::types::MAX_COLUMN {
        crate::bail_parse_error!("too many columns in result set");
    }
    let mut result_columns = Vec::with_capacity(len);
    for i in 0..len {
        result_columns.push(ResultSetColumn {
            // these result_columns work as placeholders for the values, so the expr doesn't matter
            expr: ast::Expr::Literal(ast::Literal::Numeric(i.to_string())),
            alias: Some(default_column_name(i)),
            implicit_column_name: None,
            written_name: None,
            contains_aggregates: false,
            values_type: None,
            value_type: None,
            name_source: NameSource::Expression,
        });
    }

    let mut table_references = TableReferences::new(vec![], outer_query_refs.to_vec());

    let mut non_from_clause_subqueries = vec![];
    bind_subqueries_from_values(
        binder,
        &mut non_from_clause_subqueries,
        &mut table_references,
        &mut values,
        scope,
        resolver,
        connection,
    )?;

    // The values of a column are one result, so the typer of the statement
    // gives them one type. An INSERT converts each value to its target
    // column (transformInsertRow in PostgreSQL), so its rows get no common
    // type.
    if !is_insert_source {
        resolver.typing.unify_values_columns(
            &mut values,
            &mut result_columns,
            &table_references,
        )?;
    }

    let mut plan = SelectPlan {
        join_order: vec![],
        table_references,
        result_columns,
        where_clause: vec![],
        group_by: None,
        order_by: vec![],
        aggregates: vec![],
        limit: None,
        offset: None,
        contains_constant_false_condition: false,
        query_destination,
        distinctness: Distinctness::NonDistinct,
        values,
        window: None,
        non_from_clause_subqueries,
        input_cardinality_hint: None,
        estimated_output_rows: None,
        estimated_cost: None,
        simple_aggregate: None,
        codegen_error: None,
        bound_clauses: None,
    };

    validate_expr_correct_column_counts(&plan, &*resolver.catalog.dialect)?;
    if !is_insert_source {
        set_values_types(&mut plan, resolver);
    }

    Ok(Box::new(plan))
}

/// Records the type of each column of a VALUES list in its result column,
/// which holds only a placeholder. A step that casts the rows afterwards
/// calls it again. The type is the engine's: when the typer of the statement
/// gave the columns their types, this does nothing.
pub(crate) fn set_values_types(plan: &mut SelectPlan, resolver: &Resolver) {
    if crate::translate::plan::result_value_types(&plan.result_columns).is_some() {
        return;
    }
    resolver
        .typing
        .assert_engine_types_results(&plan.result_columns);
    for column in 0..plan.result_columns.len() {
        let ty = select_column_type(plan, column, resolver);
        plan.result_columns[column].values_type = ty.is_array().then(|| Box::new(ty));
    }
}

pub(crate) fn first_aggregate_without_over_clause<'a>(
    expr: &'a ast::Expr,
    resolver: &Resolver,
) -> Result<Option<&'a str>> {
    let mut found = None;
    walk_expr(expr, &mut |e: &'a ast::Expr| -> Result<WalkControl> {
        if found.is_none() {
            found = aggregate_call_name(e, resolver);
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(found)
}

/// The function name when `expr` itself is an aggregate call without an OVER clause.
pub(crate) fn aggregate_call_name<'a>(expr: &'a ast::Expr, resolver: &Resolver) -> Option<&'a str> {
    let (name, args_count, filter_over, within_group) = match expr {
        ast::Expr::FunctionCall {
            name,
            args,
            filter_over,
            distinctness: _distinctness,
            order_by: _order_by,
            within_group,
            schema_expr: _schema_expr,
        } => (name, args.len(), filter_over, within_group.as_slice()),
        ast::Expr::FunctionCallStar {
            name,
            filter_over,
            schema_expr: _schema_expr,
        } => (name, 0, filter_over, &[][..]),
        // The typer of the dialect chose an aggregate function for the
        // call. The node has the function and not its name.
        ast::Expr::Typed(typed) if matches!(**typed, ast::Typed::Aggregate { .. }) => {
            return Some("aggregate")
        }
        _ => return None,
    };
    if filter_over.over_clause.is_some() {
        return None;
    }
    // A call with WITHIN GROUP is an ordered-set aggregate, such as
    // percentile_disc, that resolve_function does not know. add_aggregate
    // reports a function that is not one.
    (!within_group.is_empty()
        || matches!(
            resolver.resolve_function(name.as_str(), args_count),
            Ok(Some(func)) if func.is_aggregate()
        ))
    .then_some(name.as_str())
}

/// Validate that all expressions in the plan return the correct number of values;
/// generally this only applies to parenthesized lists and subqueries.
fn validate_expr_correct_column_counts(
    plan: &SelectPlan,
    dialect: &dyn crate::Dialect,
) -> Result<()> {
    for result_column in plan.result_columns.iter() {
        // A row of a dialect that types is one value of a row type. The
        // typer decides if a result column can be one when it completes
        // the result list, after this check.
        if let ast::Expr::Typed(typed) = &result_column.expr {
            if let ast::Typed::Row { .. } = typed.as_ref() {
                continue;
            }
        }
        let vec_size = expr_vector_size(&result_column.expr)?;
        if vec_size != 1 {
            if let ast::Expr::SubqueryResult {
                query_type: ast::SubqueryType::RowValue { num_regs, .. },
                ..
            } = crate::translate::expr::unwrap_parens(&result_column.expr)?
            {
                return Err(dialect.refusal_error(Refusal::ScalarSubqueryColumnCount {
                    columns: *num_regs,
                    in_result_list: true,
                }));
            }
            crate::bail_parse_error!("row value misused");
        }
    }
    for (expr, _, _) in plan.order_by.iter() {
        let vec_size = expr_vector_size(expr)?;
        if vec_size != 1 {
            crate::bail_parse_error!("row value misused");
        }
    }
    if let Some(group_by) = &plan.group_by {
        for expr in group_by.exprs.iter() {
            let vec_size = expr_vector_size(expr)?;
            if vec_size != 1 {
                crate::bail_parse_error!("row value misused");
            }
        }
        if let Some(having) = &group_by.having {
            for expr in having.iter() {
                let vec_size = expr_vector_size(expr)?;
                if vec_size != 1 {
                    crate::bail_parse_error!("row value misused");
                }
            }
        }
    }
    for aggregate in plan.aggregates.iter() {
        for arg in aggregate.input_exprs() {
            let vec_size = expr_vector_size(arg)?;
            if vec_size != 1 {
                crate::bail_parse_error!("row value misused");
            }
        }
    }
    for term in plan.where_clause.iter() {
        let vec_size = expr_vector_size(&term.expr)?;
        if vec_size != 1 {
            crate::bail_parse_error!("row value misused");
        }
    }
    for expr in plan.values.iter() {
        for value in expr.iter() {
            let vec_size = expr_vector_size(value)?;
            if vec_size != 1 {
                crate::bail_parse_error!("row value misused");
            }
        }
    }
    if let Some(limit) = &plan.limit {
        let vec_size = expr_vector_size(limit)?;
        if vec_size != 1 {
            crate::bail_parse_error!("row value misused");
        }
    }
    if let Some(offset) = &plan.offset {
        let vec_size = expr_vector_size(offset)?;
        if vec_size != 1 {
            crate::bail_parse_error!("row value misused");
        }
    }
    Ok(())
}

/// Binds an ORDER BY or DISTINCT ON term, like SQLite's resolveOrderGroupBy.
/// In SQLite a term that is only a name, ignoring COLLATE, is a result alias
/// before it is a column, and a name in any other term is a column before it
/// is an alias. In PostgreSQL only a term that is only a name can name an
/// alias. A term that is a column number is a copy of a bound result column,
/// so it is not bound again.
fn bind_sort_term(
    expr: &mut ast::Expr,
    clause: &str,
    plan: &mut SelectPlan,
    scope: &BindScope,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    if replace_column_number_with_copy_of_column_expr(
        expr,
        &plan.result_columns,
        clause,
        &*resolver.catalog.dialect,
    )? {
        complete_copy_of_result_column(expr, plan, resolver)?;
        return Ok(());
    }
    check_sort_name_is_one_output_column(expr, clause, plan, resolver)?;
    let is_name = sort_term_is_name(expr, resolver);
    let names = clause_visibility(resolver, ClauseKind::OrderBy, is_name, &plan.result_columns);
    let scope = BindScope {
        aliases: names.aliases,
        aliases_before_columns: is_name,
        alias_is_result_column: names.alias_is_result_column,
        hides_enclosing_queries: names.hides_enclosing_queries,
        completion: crate::translate::expr::Completion::Place(
            crate::dialect::ExprPlace::SortOrGroup,
        ),
        ..*scope
    };
    bind_names_and_subqueries(
        expr,
        Some(&mut plan.table_references),
        &scope,
        resolver,
        binder,
        connection,
    )
}

/// Completes the copy of a result column that a column number in ORDER BY,
/// DISTINCT ON or GROUP BY gave, as a term that names the alias of the
/// column is completed. The query completes its result list only after
/// every clause, so the copy has no collation yet. PostgreSQL uses the
/// target entry itself as the sort key (findTargetlistEntrySQL92), and
/// assigns its collation with the rest of the query.
fn complete_copy_of_result_column(
    expr: &mut ast::Expr,
    plan: &SelectPlan,
    resolver: &Resolver,
) -> Result<()> {
    resolver.typing.finish(
        expr,
        crate::dialect::ExprPlace::SortOrGroup,
        Some(&plan.table_references),
    )
}

/// Whether an ORDER BY or DISTINCT ON term is only a name, so that it names a
/// result alias before a column. See [ResultAliases] for COLLATE.
pub(crate) fn sort_term_is_name(expr: &ast::Expr, resolver: &Resolver) -> bool {
    let dialect = &resolver.catalog.dialect;
    match dialect.clause_scope(ClauseKind::OrderBy).result_aliases {
        ResultAliases::WholeTerm => bare_name(expr).is_some(),
        ResultAliases::None | ResultAliases::AnyName => {
            bare_name(skip_parens_and_collate(expr)).is_some()
        }
    }
}

/// The names that a term of a clause can read besides the FROM clause, as
/// [BindScope] fields.
pub(crate) struct ClauseNames<'a> {
    /// The result columns whose aliases the term can name.
    pub aliases: &'a [ResultSetColumn],
    /// A term that names an alias is the result column, and not a copy of
    /// its value. See [ResultAliases::WholeTerm].
    alias_is_result_column: bool,
    /// The term cannot name the enclosing queries.
    pub hides_enclosing_queries: bool,
}

/// Returns the names that a term of `clause` can read besides the FROM
/// clause. `is_name` is true when the term is only a name.
pub(crate) fn clause_visibility<'a>(
    resolver: &Resolver,
    clause: ClauseKind,
    is_name: bool,
    result_columns: &'a [ResultSetColumn],
) -> ClauseNames<'a> {
    let visibility = resolver.catalog.dialect.clause_scope(clause);
    let aliases = match visibility.result_aliases {
        ResultAliases::None => &[][..],
        ResultAliases::WholeTerm if !is_name => &[],
        ResultAliases::WholeTerm | ResultAliases::AnyName => result_columns,
    };
    ClauseNames {
        aliases,
        alias_is_result_column: visibility.result_aliases == ResultAliases::WholeTerm,
        hides_enclosing_queries: !visibility.enclosing_queries,
    }
}

/// Asserts that the clauses of a SELECT core have no name or subquery left to
/// bind. Each subquery binds its own names when it is bound.
fn debug_assert_bound(
    plan: &SelectPlan,
    named_windows: &[NamedWindowDef],
    having: Option<&[ast::Expr]>,
    group_by: Option<&ast::GroupBy>,
    order_by: &[(Box<ast::Expr>, ast::SortOrder, Option<ast::NullsOrder>)],
    distinctness: Option<&ast::SelectDistinctness>,
) {
    if !cfg!(debug_assertions) {
        return;
    }
    let window_exprs = named_windows
        .iter()
        .filter_map(|window| window.bound.as_ref())
        .flat_map(|bound| {
            bound
                .partition_by
                .iter()
                .chain(bound.order_by.iter().map(|(expr, _, _)| expr))
        });
    let distinct_on = match distinctness {
        Some(ast::SelectDistinctness::DistinctOn(exprs)) => exprs.as_slice(),
        _ => &[],
    };
    let exprs = window_exprs
        .chain(plan.result_columns.iter().map(|column| &column.expr))
        .chain(plan.where_clause.iter().map(|term| &term.expr))
        .chain(having.unwrap_or_default())
        .chain(
            group_by
                .into_iter()
                .flat_map(|group_by| group_by.exprs.iter().map(|expr| expr.as_ref())),
        )
        .chain(order_by.iter().map(|(expr, _, _)| expr.as_ref()))
        .chain(distinct_on.iter().map(|expr| expr.as_ref()))
        .chain(plan.limit.as_deref())
        .chain(plan.offset.as_deref());
    debug_assert_exprs_bound(exprs);
}

/// Asserts that `exprs` have no name or subquery left to bind.
pub(crate) fn debug_assert_exprs_bound<'a>(exprs: impl Iterator<Item = &'a ast::Expr>) {
    if !cfg!(debug_assertions) {
        return;
    }
    for expr in exprs {
        let _ = walk_expr(expr, &mut |e: &ast::Expr| {
            assert!(
                !matches!(
                    e,
                    ast::Expr::Id(_)
                        | ast::Expr::Qualified(..)
                        | ast::Expr::DoublyQualified(..)
                        | ast::Expr::Subquery(_)
                        | ast::Expr::Exists(_)
                        | ast::Expr::InSelect { .. }
                ),
                "name or subquery left unbound after the name pass: {e:?}"
            );
            Ok(WalkControl::Continue)
        });
    }
}

/// Makes the bound DISTINCT ON expressions the first ORDER BY terms and returns how many there are.
///
/// ORDER BY terms the query wrote keep their place, so they must start with DISTINCT ON
/// expressions.
#[allow(clippy::vec_box)]
fn sort_by_distinct_on_exprs(
    distinct_on: Vec<Box<ast::Expr>>,
    order_by: &mut Vec<(Box<ast::Expr>, ast::SortOrder, Option<ast::NullsOrder>)>,
) -> Result<usize> {
    let mut distinct_exprs: Vec<Box<ast::Expr>> = Vec::with_capacity(distinct_on.len());
    for expr in distinct_on {
        if !distinct_exprs
            .iter()
            .any(|seen| exprs_are_equivalent_as_written(seen, &expr))
        {
            distinct_exprs.push(expr);
        }
    }

    let is_distinct_expr = |expr: &ast::Expr| {
        distinct_exprs
            .iter()
            .any(|distinct_expr| exprs_are_equivalent_as_written(distinct_expr, expr))
    };
    if !order_by
        .iter()
        .take(distinct_exprs.len())
        .all(|(expr, _, _)| is_distinct_expr(expr))
    {
        // FIXME(pg-engine-errors): 42P10 from this text; a typed Refusal replaces it.
        crate::bail_parse_error!(
            "SELECT DISTINCT ON expressions must match initial ORDER BY expressions"
        );
    }

    let distinct_expr_count = distinct_exprs.len();
    for distinct_expr in distinct_exprs {
        if !order_by
            .iter()
            .any(|(expr, _, _)| exprs_are_equivalent_as_written(expr, &distinct_expr))
        {
            order_by.push((distinct_expr, ast::SortOrder::Asc, None));
        }
    }
    Ok(distinct_expr_count)
}

/// Asks the dialect about a query that groups its rows and reads a column
/// outside of an aggregate and of the GROUP BY expressions
/// ([crate::dialect::DialectChecks::check_ungrouped_columns]).
fn check_ungrouped_columns(
    plan: &SelectPlan,
    group_by: Option<&ast::GroupBy>,
    having: Option<&[ast::Expr]>,
    key: &[(Box<ast::Expr>, ast::SortOrder, Option<ast::NullsOrder>)],
    windows: &[crate::translate::plan::Window],
    subqueries_of_group_by: &[(ast::TableInternalId, ast::TableInternalId)],
    resolver: &Resolver,
) -> Result<()> {
    if group_by.is_none() && plan.aggregates.is_empty() {
        return Ok(());
    }
    resolver
        .catalog
        .dialect
        .checks()
        .check_ungrouped_columns(&|| {
            first_ungrouped_column(
                plan,
                group_by,
                having,
                key,
                windows,
                subqueries_of_group_by,
                resolver,
            )
        })
}

/// The first column that the result columns, HAVING, ORDER BY and the
/// windows of `plan`, a query that groups its rows, read outside of an
/// aggregate and of the GROUP BY expressions (parseCheckAggregates of
/// PostgreSQL). Only a dialect that types asks for it, because the walk
/// compares typed nodes: two expressions are the same GROUP BY expression
/// when [exprs_are_equivalent_as_written] says so, as equal() does in
/// PostgreSQL.
fn first_ungrouped_column<'a>(
    plan: &'a SelectPlan,
    group_by: Option<&ast::GroupBy>,
    having: Option<&[ast::Expr]>,
    key: &[(Box<ast::Expr>, ast::SortOrder, Option<ast::NullsOrder>)],
    windows: &[crate::translate::plan::Window],
    subqueries_of_group_by: &[(ast::TableInternalId, ast::TableInternalId)],
    resolver: &Resolver,
) -> Result<Option<crate::dialect::UngroupedColumn<'a>>> {
    let query = GroupingQuery {
        plan,
        group_exprs: group_by
            .map(|group_by| group_by.exprs.iter().map(|expr| &**expr).collect())
            .unwrap_or_default(),
        subqueries_of_group_by,
        resolver,
    };
    // The query completes its result list only after every clause, and a
    // GROUP BY expression is completed as a sort key. A result column is
    // completed the same way before it is compared, so that the same
    // expression has the same collation on both sides.
    let mut columns: Vec<ast::Expr> = plan.result_columns.iter().map(|c| c.expr.clone()).collect();
    for column in &mut columns {
        resolver.typing.finish(
            column,
            crate::dialect::ExprPlace::SortOrGroup,
            Some(&plan.table_references),
        )?;
    }
    let exprs = columns
        .iter()
        .chain(having.into_iter().flatten())
        .chain(key.iter().map(|(expr, _, _)| expr.as_ref()))
        .chain(windows.iter().flat_map(|window| {
            window
                .partition_by
                .iter()
                .chain(window.order_by.iter().map(|(expr, _, _)| expr))
        }));
    for expr in exprs {
        let first = query.first_ungrouped_column(expr)?;
        if first.is_some() {
            return Ok(first);
        }
    }
    Ok(None)
}

/// A query that groups its rows, for [first_ungrouped_column].
struct GroupingQuery<'a, 'q> {
    plan: &'a SelectPlan,
    group_exprs: Vec<&'q ast::Expr>,
    /// Each scalar subquery of the query that has the text of a GROUP BY
    /// expression, with the subquery of that expression.
    subqueries_of_group_by: &'q [(ast::TableInternalId, ast::TableInternalId)],
    resolver: &'q Resolver<'q>,
}

impl<'a> GroupingQuery<'a, '_> {
    /// The first column that `expr`, an expression of a clause of the query,
    /// reads outside of an aggregate and of the GROUP BY expressions
    /// (check_ungrouped_columns_walker of PostgreSQL at the level of the
    /// query).
    fn first_ungrouped_column(
        &self,
        expr: &ast::Expr,
    ) -> Result<Option<crate::dialect::UngroupedColumn<'a>>> {
        // A scalar subquery with the text of a GROUP BY expression is that
        // expression.
        let is_subquery_of_group_by = |e: &ast::Expr| {
            let ast::Expr::SubqueryResult { subquery_id, .. } = e else {
                return false;
            };
            self.subqueries_of_group_by
                .iter()
                .filter(|(id, _)| id == subquery_id)
                .any(|(_, grouped_id)| {
                    self.group_exprs.iter().any(|group_expr| {
                        matches!(group_expr, ast::Expr::SubqueryResult { subquery_id, .. } if subquery_id == grouped_id)
                    })
                })
        };
        let mut first = None;
        walk_expr(expr, &mut |e: &ast::Expr| -> Result<WalkControl> {
            if first.is_some()
                || self
                    .group_exprs
                    .iter()
                    .any(|group_expr| exprs_are_equivalent_as_written(group_expr, e))
                || aggregate_call_name(e, self.resolver).is_some()
                || is_subquery_of_group_by(e)
            {
                return Ok(WalkControl::SkipChildren);
            }
            match e {
                ast::Expr::Column {
                    table,
                    column,
                    database: _database,
                    is_rowid_alias: _is_rowid_alias,
                } => {
                    first = self.ungrouped(*table, *column, false);
                }
                ast::Expr::SubqueryResult {
                    subquery_id,
                    lhs,
                    not_in: _not_in,
                    query_type: _query_type,
                } => {
                    // PostgreSQL reads the left side of a subquery before
                    // the subquery (the testexpr of a SubLink).
                    if let Some(lhs) = lhs {
                        first = self.first_ungrouped_column(lhs)?;
                    }
                    if first.is_none() {
                        first = self.first_ungrouped_column_of_subquery(*subquery_id)?;
                    }
                    return Ok(WalkControl::SkipChildren);
                }
                _ => {}
            }
            Ok(WalkControl::Continue)
        })?;
        Ok(first)
    }

    /// The first column of the query that the subquery `id` of a clause of
    /// the query reads outside of an aggregate of the query, when the query
    /// does not group by the column.
    fn first_ungrouped_column_of_subquery(
        &self,
        id: ast::TableInternalId,
    ) -> Result<Option<crate::dialect::UngroupedColumn<'a>>> {
        let mut walk = SubqueryColumnWalk {
            query: self,
            enclosing: vec![self.plan],
            in_aggregates: Vec::new(),
            first: None,
            is_complete: true,
        };
        let subquery_plan = walk.subquery(id)?;
        if walk.first.is_some() {
            return Ok(walk.first);
        }
        // The binder marks each column of an enclosing query that a query
        // reads. Each mark of a column that the query does not group by must
        // be a read that the walk found inside an aggregate of the query.
        if let Some(subquery_plan) = subquery_plan {
            crate::translate::expr::for_each_outer_read(subquery_plan, &mut |read| {
                for column in read.col_used_mask.iter() {
                    walk.is_complete &= walk.in_aggregates.contains(&(read.internal_id, column))
                        || self.ungrouped(read.internal_id, column, true).is_none();
                }
                Ok(())
            })?;
        }
        if !walk.is_complete {
            // FIXME(pg-query-tree-walker): PostgreSQL finds each expression
            // of a subquery with query_tree_walker, which the Query node
            // keeps complete. A plan has no such walker: SubqueryColumnWalk
            // names the places of a plan one by one. When the subquery reads
            // a column that the query does not group by in a place that the
            // walk does not name, the walk cannot say if the read is inside
            // an aggregate of the query. A walker of each expression of a
            // plan would replace this refusal.
            return Err(crate::LimboError::NotSupported(
                "a subquery that reads an ungrouped column of an outer query in a place that the \
                 check of GROUP BY does not read is not supported"
                    .to_string(),
            ));
        }
        Ok(None)
    }

    /// The column `column` of `table` as an ungrouped column, when `table`
    /// is a table of the query and the query does not group by the column.
    /// A column of an outer query is grouped or not in that query.
    fn ungrouped(
        &self,
        table: ast::TableInternalId,
        column: usize,
        from_outer_query: bool,
    ) -> Option<crate::dialect::UngroupedColumn<'a>> {
        let is_grouped_column = |table, column| {
            self.group_exprs.iter().any(|expr| {
                matches!(expr, ast::Expr::Column { table: t, column: c, .. } if *t == table && *c == column)
            })
        };
        let joined = self
            .plan
            .table_references
            .find_joined_table_by_internal_id(table)?;
        if is_grouped_column(table, column) {
            return None;
        }
        let primary_key_is_grouped = matches!(&joined.table, Table::BTree(btree)
        if !btree.primary_key_columns.is_empty()
            && btree.primary_key_columns.iter().all(|(name, _)| {
                btree
                    .get_column(name)
                    .is_some_and(|(index, _)| is_grouped_column(table, index))
            }));
        Some(crate::dialect::UngroupedColumn {
            table: &joined.identifier,
            column: joined
                .table
                .get_column_at(column)
                .map(|column| column.name.as_str())
                .expect("a bound column is a column of its table"),
            from_outer_query,
            primary_key_is_grouped,
        })
    }
}

/// The walk of a subquery of a query that groups its rows, for the columns
/// of that query: check_ungrouped_columns_walker of PostgreSQL below the
/// level of the query (sublevels_up above 0). There a GROUP BY expression
/// that is not a plain column is not looked for, and only an aggregate of
/// the query hides the columns in it.
struct SubqueryColumnWalk<'q, 'a, 'p> {
    query: &'q GroupingQuery<'a, 'q>,
    /// The queries around the place of the walk, the nearest last. The
    /// subquery of an expression is in the list of one of them: its own
    /// query, or the query that computes the aggregate call around it.
    enclosing: Vec<&'p SelectPlan>,
    /// The columns of the query that the walk found inside an aggregate of
    /// the query.
    in_aggregates: Vec<(ast::TableInternalId, usize)>,
    /// The first column that the walk found outside of an aggregate of the
    /// query, when the query does not group by it.
    first: Option<crate::dialect::UngroupedColumn<'a>>,
    /// False when the walk met a subquery whose plan it cannot read.
    is_complete: bool,
}

impl<'p> SubqueryColumnWalk<'_, '_, 'p> {
    /// Walks the subquery `id` of an expression, and returns its plan.
    fn subquery(&mut self, id: ast::TableInternalId) -> Result<Option<&'p Plan>> {
        let Some(plan) = self.subquery_plan(id) else {
            self.is_complete = false;
            return Ok(None);
        };
        self.plan(plan)?;
        Ok(Some(plan))
    }

    /// The plan of the subquery `id` of an expression at the place of the
    /// walk, when the subquery is bound and not planned yet.
    fn subquery_plan(&self, id: ast::TableInternalId) -> Option<&'p Plan> {
        let subquery = self.enclosing.iter().rev().find_map(|select| {
            select
                .non_from_clause_subqueries
                .iter()
                .find(|subquery| subquery.internal_id == id)
        })?;
        match &subquery.state {
            SubqueryState::Unevaluated { plan } => plan.as_deref(),
            SubqueryState::Evaluated { .. } => None,
        }
    }

    /// Walks `plan` in the order of PostgreSQL's query_tree_walker: the
    /// arms of a set operation are subqueries of its range table.
    fn plan(&mut self, plan: &'p Plan) -> Result<()> {
        match plan {
            Plan::Select(select) => self.select(select),
            Plan::CompoundSelect {
                left,
                right_most,
                limit,
                offset,
                // Each key is the number of a result column.
                order_by: _order_by,
            } => {
                for expr in offset.iter().chain(limit) {
                    self.expr(expr, None)?;
                }
                for (arm, _) in left {
                    self.select(arm)?;
                }
                self.select(right_most)
            }
            Plan::RecursiveCte(cte) => {
                for expr in cte.offset.iter().chain(&cte.limit) {
                    self.expr(expr, None)?;
                }
                self.plan(&cte.initial_query)?;
                self.plan(&cte.recursive_query)
            }
            Plan::Delete(_) | Plan::Update(_) => {
                unreachable!("a subquery of a query is a query")
            }
        }
    }

    /// Walks the clauses of `select`, then its tables.
    fn select(&mut self, select: &'p SelectPlan) -> Result<()> {
        // An aggregate call in `select` belongs to the query when it is
        // this many queries out (agglevelsup of PostgreSQL): the nearest
        // query whose column the call reads computes it.
        let level = select
            .table_references
            .outer_query_refs()
            .iter()
            .find(|outer| {
                self.query
                    .plan
                    .table_references
                    .find_joined_table_by_internal_id(outer.internal_id)
                    .is_some()
            })
            .map(|outer| outer.scope_depth + 1);
        self.enclosing.push(select);
        let clauses = select.bound_clauses.as_deref();
        let distinct_on = match clauses.and_then(|clauses| clauses.distinctness.as_ref()) {
            Some(ast::SelectDistinctness::DistinctOn(exprs)) => exprs.as_slice(),
            _ => &[],
        };
        let group_by = select.group_by.as_deref();
        let exprs = clauses
            .into_iter()
            .flat_map(|clauses| &clauses.columns_as_written)
            .chain(select.result_columns.iter().map(|column| &column.expr))
            .chain(select.order_by.iter().map(|(expr, _, _)| &**expr))
            .chain(group_by.into_iter().flat_map(|group_by| &group_by.exprs))
            .chain(distinct_on.iter().map(|expr| &**expr))
            .chain(
                clauses
                    .into_iter()
                    .flat_map(|clauses| &clauses.windows)
                    .flat_map(|window| {
                        window
                            .partition_by
                            .iter()
                            .chain(window.order_by.iter().map(|(expr, _, _)| expr))
                    }),
            )
            .chain(select.where_clause.iter().map(|term| &term.expr))
            .chain(
                group_by
                    .into_iter()
                    .flat_map(|group_by| group_by.having.iter().flatten()),
            )
            .chain(select.offset.as_deref())
            .chain(select.limit.as_deref())
            .chain(select.values.iter().flatten().map(|expr| &**expr));
        for expr in exprs {
            self.expr(expr, level)?;
        }
        for table in select.table_references.joined_tables() {
            if let Table::FromClauseSubquery(subquery) = &table.table {
                self.plan(&subquery.plan)?;
            }
            // The arguments of a function in FROM.
            if let Operation::Scan(crate::translate::plan::Scan::VirtualTable {
                constraints, ..
            }) = &table.op
            {
                for argument in constraints {
                    self.expr(argument, level)?;
                }
            }
        }
        self.enclosing.pop();
        Ok(())
    }

    /// Walks `expr`, an expression of a query in which an aggregate call of
    /// the query that groups is `level` queries out.
    fn expr(&mut self, expr: &ast::Expr, level: Option<usize>) -> Result<()> {
        let is_aggregate_of_query = |e: &ast::Expr| {
            let ast::Expr::Typed(typed) = e else {
                return false;
            };
            matches!(&**typed, ast::Typed::Aggregate { levels_up, .. } if Some(*levels_up) == level)
        };
        walk_expr(expr, &mut |e: &ast::Expr| -> Result<WalkControl> {
            if self.first.is_some() {
                return Ok(WalkControl::SkipChildren);
            }
            if is_aggregate_of_query(e) {
                self.keep_reads_in_aggregate(e)?;
                return Ok(WalkControl::SkipChildren);
            }
            match e {
                ast::Expr::Column {
                    table,
                    column,
                    database: _database,
                    is_rowid_alias: _is_rowid_alias,
                } => {
                    self.first = self.query.ungrouped(*table, *column, true);
                }
                ast::Expr::SubqueryResult {
                    subquery_id,
                    lhs,
                    not_in: _not_in,
                    query_type: _query_type,
                } => {
                    // The left side first, as at the level of the query.
                    if let Some(lhs) = lhs {
                        self.expr(lhs, level)?;
                    }
                    self.subquery(*subquery_id)?;
                    return Ok(WalkControl::SkipChildren);
                }
                _ => {}
            }
            Ok(WalkControl::Continue)
        })?;
        Ok(())
    }

    /// Keeps the columns that `call`, an aggregate call of the query that
    /// groups, reads. The binder gives the reads of a subquery in the call
    /// to each query between the call and the query that computes it, so
    /// they count too.
    fn keep_reads_in_aggregate(&mut self, call: &ast::Expr) -> Result<()> {
        walk_expr(call, &mut |part: &ast::Expr| -> Result<WalkControl> {
            match part {
                ast::Expr::Column {
                    table,
                    column,
                    database: _database,
                    is_rowid_alias: _is_rowid_alias,
                } => {
                    self.in_aggregates.push((*table, *column));
                }
                ast::Expr::SubqueryResult {
                    subquery_id,
                    lhs: _lhs,
                    not_in: _not_in,
                    query_type: _query_type,
                } => {
                    if let Some(plan) = self.subquery_plan(*subquery_id) {
                        crate::translate::expr::for_each_outer_read(plan, &mut |read| {
                            let columns = read.col_used_mask.iter();
                            self.in_aggregates
                                .extend(columns.map(|column| (read.internal_id, column)));
                            Ok(())
                        })?;
                    }
                }
                _ => {}
            }
            Ok(WalkControl::Continue)
        })?;
        Ok(())
    }
}

/// DISTINCT ON drops rows after every result column was computed, and in a grouped query its
/// expressions are computed from the group's row.
fn check_distinct_on_can_run_after_the_sort(
    plan: &SelectPlan,
    key_count: usize,
    resolver: &Resolver,
) -> Result<()> {
    for result_column in plan.result_columns.iter() {
        if expr_is_volatile(&result_column.expr, resolver)? {
            // FIXME(pg-engine-errors): 0A000 from this text; NotSupported or a Refusal replaces it.
            crate::bail_parse_error!(
                "SELECT DISTINCT ON with a volatile function in the select list is not supported"
            );
        }
    }
    let group_exprs: &[ast::Expr] = match &plan.group_by {
        Some(group_by) => &group_by.exprs,
        None if plan.aggregates.is_empty() => return Ok(()),
        None => &[],
    };
    for (expr, _, _) in plan.order_by.iter().take(key_count) {
        if !expr_reads_only_grouped_values(expr, group_exprs, resolver)? {
            // FIXME(pg-engine-errors): 0A000 from this text; NotSupported or a Refusal replaces it.
            crate::bail_parse_error!(
                "a DISTINCT ON expression that is neither a GROUP BY expression nor an aggregate is not supported"
            );
        }
    }
    Ok(())
}

fn expr_reads_only_grouped_values(
    expr: &ast::Expr,
    group_exprs: &[ast::Expr],
    resolver: &Resolver,
) -> Result<bool> {
    let mut only_grouped = true;
    walk_expr(expr, &mut |e: &ast::Expr| -> Result<WalkControl> {
        if group_exprs
            .iter()
            .any(|group_expr| exprs_are_equivalent(group_expr, e))
            || aggregate_call_name(e, resolver).is_some()
        {
            return Ok(WalkControl::SkipChildren);
        }
        if matches!(
            e,
            ast::Expr::Column { .. }
                | ast::Expr::RowId { .. }
                | ast::Expr::Subquery(_)
                | ast::Expr::SubqueryResult { .. }
                | ast::Expr::Exists(_)
                | ast::Expr::InSelect { .. }
        ) {
            only_grouped = false;
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(only_grouped)
}

#[allow(clippy::vec_box)]
fn check_order_by_of_distinct_is_in_select_list(
    order_by: &[(Box<ast::Expr>, ast::SortOrder, Option<ast::NullsOrder>)],
    plan: &SelectPlan,
    resolver: &Resolver,
) -> Result<()> {
    let dialect = &resolver.catalog.dialect;
    if !dialect.distinct_order_by_must_be_result_column() {
        return Ok(());
    }
    // Each ORDER BY term is completed as a sort key, and the result list is
    // completed only after every clause. transformDistinctClause makes a
    // sort key of each result column too, so a result column is compared
    // after it is completed the same way. Then the same expression has the
    // same collation on both sides.
    let mut columns: Vec<ast::Expr> = plan.result_columns.iter().map(|c| c.expr.clone()).collect();
    for column in &mut columns {
        resolver.typing.finish(
            column,
            crate::dialect::ExprPlace::SortOrGroup,
            Some(&plan.table_references),
        )?;
    }
    let is_in_select_list = |expr: &ast::Expr| {
        columns
            .iter()
            .any(|column| exprs_are_equivalent_as_written(column, expr))
    };
    if !order_by.iter().all(|(expr, _, _)| is_in_select_list(expr)) {
        crate::bail_parse_error!(
            "for SELECT DISTINCT, ORDER BY expressions must appear in select list"
        );
    }
    Ok(())
}

fn check_sort_name_is_one_output_column(
    expr: &ast::Expr,
    clause: &str,
    plan: &SelectPlan,
    resolver: &Resolver,
) -> Result<()> {
    let dialect = &resolver.catalog.dialect;
    let aliases = dialect.clause_scope(ClauseKind::OrderBy).result_aliases;
    if aliases != ResultAliases::WholeTerm {
        return Ok(());
    }
    let Some(name) = bare_name(expr) else {
        return Ok(());
    };
    let name = normalize_ident(resolver.schema().ident_rules(), name.as_str());
    let mut columns_with_name = plan
        .result_columns
        .iter()
        .filter(|column| column.name(&plan.table_references) == Some(name.as_str()));
    if let Some(first) = columns_with_name.next() {
        if columns_with_name.any(|other| !exprs_are_equivalent(&first.expr, &other.expr)) {
            // FIXME(pg-engine-errors): 42702 from this text; a typed Refusal replaces it.
            crate::bail_parse_error!("{clause} \"{name}\" is ambiguous");
        }
    }
    Ok(())
}

pub(crate) fn bare_name(expr: &ast::Expr) -> Option<&ast::Name> {
    match expr {
        ast::Expr::Id(name) => Some(name),
        ast::Expr::Parenthesized(exprs) if exprs.len() == 1 => bare_name(&exprs[0]),
        _ => None,
    }
}

/// Replaces a column number in an ORDER BY or GROUP BY expression with a copy of the column expression.
/// For example, in SELECT u.first_name, count(1) FROM users u GROUP BY 1 ORDER BY 2,
/// the column number 1 is replaced with u.first_name and the column number 2 is replaced with count(1).
///
/// Per SQLite documentation, only constant integers are treated as column references.
/// Non-integer numeric literals (floats) are treated as constant expressions.
/// Returns whether the expression was a column number.
fn replace_column_number_with_copy_of_column_expr(
    order_by_or_group_by_expr: &mut ast::Expr,
    columns: &[ResultSetColumn],
    clause_name: &str,
    dialect: &dyn crate::Dialect,
) -> Result<bool> {
    let out_of_range = |position: i64| {
        dialect.refusal_error(Refusal::PositionNotInSelectList {
            clause: clause_name,
            position,
            columns: columns.len(),
            compound: false,
        })
    };
    match order_by_or_group_by_expr {
        ast::Expr::Collate(inner, _) => {
            return replace_column_number_with_copy_of_column_expr(
                inner,
                columns,
                clause_name,
                dialect,
            );
        }
        ast::Expr::Parenthesized(exprs) if exprs.len() == 1 => {
            return replace_column_number_with_copy_of_column_expr(
                exprs[0].as_mut(),
                columns,
                clause_name,
                dialect,
            );
        }
        _ => {}
    }

    // Extract the numeric literal string, handling both bare integers (e.g. `2`)
    // and unary-plus integers (e.g. `+2`). In SQLite, `ORDER BY +2` strips the
    // unary plus and still resolves `2` as a column index reference.
    let num_str = match order_by_or_group_by_expr {
        ast::Expr::Literal(ast::Literal::Numeric(num)) => Some(num.clone()),
        ast::Expr::Unary(ast::UnaryOperator::Positive, inner) => {
            if let ast::Expr::Literal(ast::Literal::Numeric(num)) = inner.as_ref() {
                Some(num.clone())
            } else {
                None
            }
        }
        ast::Expr::Unary(ast::UnaryOperator::Negative, inner) => {
            if let ast::Expr::Literal(ast::Literal::Numeric(num)) = inner.as_ref() {
                if let Ok(position) = num.parse::<i32>() {
                    return Err(out_of_range(-i64::from(position)));
                }
            }
            None
        }
        _ => None,
    };
    if let Some(num) = num_str {
        // Only treat as column reference if it parses as an integer that fits
        // a 32-bit int, mirroring SQLite's sqlite3ExprIsInteger. Float
        // literals like "0.5" and integers past the 32-bit range are valid
        // constant expressions, not column references.
        if let Ok(column_number) = num.parse::<i32>() {
            if column_number <= 0 || column_number as usize > columns.len() {
                return Err(out_of_range(i64::from(column_number)));
            }
            let ResultSetColumn { expr, .. } = &columns[column_number as usize - 1];
            *order_by_or_group_by_expr = expr.clone();
            return Ok(true);
        }
        // Otherwise, leave the expression as-is (constant expression, case 3 per SQLite docs)
    }
    Ok(false)
}

/// Resolves a compound SELECT ORDER BY term to a 0-based result column index.
/// `root` is the root scope of the query, which a term binds in.
fn resolve_compound_order_by_expr(
    expr: &ast::Expr,
    all_plans: &[&SelectPlan],
    root: &BindScope,
    resolver: &Resolver,
    term_number: usize,
) -> Result<(usize, Option<CollationSeq>)> {
    let num_result_columns = all_plans[0].result_columns.len();
    let first_arm_name = resolver.catalog.dialect.compound_order_by_terms()
        == crate::dialect::CompoundOrderByTerms::FirstArmName;
    match expr {
        // An explicit COLLATE wraps the column reference. Resolve the inner
        // reference and carry the collation so it overrides the referenced
        // column's own collation when the compound result is sorted.
        ast::Expr::Collate(inner, collation_name) if !first_arm_name => {
            let (col_idx, _) =
                resolve_compound_order_by_expr(inner, all_plans, root, resolver, term_number)?;
            let collation = compound_order_by_collation(
                all_plans,
                col_idx,
                TextCollation::new(collation_name.as_str())?,
                resolver,
            )?;
            return Ok((col_idx, Some(collation)));
        }
        // Case 1: Numeric column reference (e.g., ORDER BY 1). As in SQLite's
        // sqlite3ExprIsInteger, only literals that fit a 32-bit int count as
        // column positions.
        ast::Expr::Literal(ast::Literal::Numeric(num)) => {
            if let Ok(column_number) = num.parse::<i32>() {
                if column_number <= 0 || column_number as usize > num_result_columns {
                    return Err(resolver.catalog.dialect.refusal_error(
                        Refusal::PositionNotInSelectList {
                            clause: "ORDER BY",
                            position: i64::from(column_number),
                            columns: num_result_columns,
                            compound: true,
                        },
                    ));
                }
                return Ok((column_number as usize - 1, None));
            }
        }
        _ => {}
    }
    if first_arm_name {
        let index = compound_order_by_first_arm_name(expr, all_plans[0], resolver)?;
        return Ok((index, None));
    }

    for plan in all_plans {
        if let ast::Expr::Id(name) = expr {
            let rules = resolver.schema().ident_rules();
            for (index, result_column) in plan.result_columns.iter().enumerate() {
                if let Some(alias) = &result_column.alias {
                    if crate::schema::ident::same(rules, alias, name.as_str()) {
                        return Ok((index, None));
                    }
                }
            }
            for (index, result_column) in plan.result_columns.iter().enumerate() {
                if let Some(column_name) = result_column.name(&plan.table_references) {
                    if crate::schema::ident::same(rules, column_name, name.as_str()) {
                        return Ok((index, None));
                    }
                }
            }
        }

        // A result column holds a planned subquery, which a new copy of the
        // subquery never equals.
        if expr_contains_subquery(expr) {
            continue;
        }
        // A bind error means only that the term is not an expression of this
        // arm. SQLite suppresses the error too (resolveOrderByTermToExprList
        // sets db->suppressErr) and tries the next arm, and reports that the
        // term matches no column when no arm matches.
        let mut bound_expr = expr.clone();
        let mut table_references = plan.table_references.clone();
        let term_scope = BindScope {
            completion: crate::translate::expr::Completion::Place(
                crate::dialect::ExprPlace::SortOrGroup,
            ),
            ..*root
        };
        if bind_and_rewrite_expr(
            &mut bound_expr,
            Some(&mut table_references),
            &term_scope,
            resolver,
        )
        .is_err()
        {
            continue;
        }
        if let Some(index) = plan
            .result_columns
            .iter()
            .position(|result_column| exprs_are_equivalent(&bound_expr, &result_column.expr))
        {
            return Ok((index, None));
        }
    }

    crate::bail_parse_error!(
        "{} ORDER BY term does not match any column in the result set",
        ordinal(term_number)
    );
}

/// The 0-based index of the result column of `first_arm`, the first SELECT of
/// a compound SELECT, that the ORDER BY term `expr` names. The term must be
/// the name of exactly one result column, as in PostgreSQL's
/// transformSetOperationStmt.
fn compound_order_by_first_arm_name(
    expr: &ast::Expr,
    first_arm: &SelectPlan,
    resolver: &Resolver,
) -> Result<usize> {
    let Some(name) = bare_name(expr) else {
        return Err(crate::LimboError::NotSupported(
            "invalid UNION/INTERSECT/EXCEPT ORDER BY clause".to_string(),
        ));
    };
    let name = normalize_ident(resolver.schema().ident_rules(), name.as_str());
    let mut columns_with_name = first_arm
        .result_columns
        .iter()
        .enumerate()
        .filter(|(_, column)| column.name(&first_arm.table_references) == Some(name.as_str()))
        .map(|(index, _)| index);
    match (columns_with_name.next(), columns_with_name.next()) {
        (Some(index), None) => Ok(index),
        // FIXME(pg-engine-errors): 42702 from this text; a typed Refusal replaces it.
        (Some(_), Some(_)) => crate::bail_parse_error!("ORDER BY \"{name}\" is ambiguous"),
        // FIXME(pg-engine-errors): 42703 from this text; a typed Refusal replaces it.
        (None, _) => crate::bail_parse_error!("column \"{name}\" does not exist"),
    }
}

fn resolve_compound_order_by(
    order_by: &[ast::SortedColumn],
    plans: &[&SelectPlan],
    root: &BindScope,
    resolver: &Resolver,
) -> Result<Option<Vec<super::plan::CompoundOrderByKey>>> {
    if order_by.is_empty() {
        return Ok(None);
    }
    order_by
        .iter()
        .enumerate()
        .map(|(index, term)| {
            let (column, collation) =
                resolve_compound_order_by_expr(&term.expr, plans, root, resolver, index + 1)?;
            Ok((
                column,
                term.order.unwrap_or(ast::SortOrder::Asc),
                term.nulls,
                collation,
            ))
        })
        .collect::<Result<Vec<_>>>()
        .map(Some)
}

pub(crate) fn resolve_recursive_cte_queue_order(
    order_by: &[ast::SortedColumn],
    initial_query: &Plan,
    recursive_query: &Plan,
    root: &BindScope,
    resolver: &Resolver,
) -> Result<Option<Vec<super::plan::CompoundOrderByKey>>> {
    fn collect_selects<'a>(plan: &'a Plan, out: &mut Vec<&'a SelectPlan>) {
        match plan {
            Plan::Select(plan) => out.push(plan),
            Plan::CompoundSelect {
                left, right_most, ..
            } => {
                out.extend(left.iter().map(|(plan, _)| plan));
                out.push(right_most);
            }
            Plan::RecursiveCte(_) | Plan::Delete(_) | Plan::Update(_) => {
                unreachable!("recursive CTE queries must be SELECT plans")
            }
        }
    }

    let mut plans = Vec::new();
    collect_selects(initial_query, &mut plans);
    collect_selects(recursive_query, &mut plans);
    resolve_compound_order_by(order_by, &plans, root, resolver)
}

fn ordinal(n: usize) -> String {
    let suffix = match (n % 10, n % 100) {
        (1, 11) | (2, 12) | (3, 13) => "th",
        (1, _) => "st",
        (2, _) => "nd",
        (3, _) => "rd",
        _ => "th",
    };
    format!("{n}{suffix}")
}

/// Counts cursors needed to emit a query plan.
fn count_required_cursors_for_plan(plan: &Plan) -> usize {
    match plan {
        Plan::Select(select_plan) => count_required_cursors_for_simple_select(select_plan),
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            count_required_cursors_for_simple_select(right_most)
                + left
                    .iter()
                    .map(|(p, _)| count_required_cursors_for_simple_select(p))
                    .sum::<usize>()
        }
        Plan::RecursiveCte(recursive_cte) => {
            count_required_cursors_for_plan(&recursive_cte.initial_query)
                + count_required_cursors_for_plan(&recursive_cte.recursive_query)
                + 2
        }
        Plan::Delete(_) | Plan::Update(_) => 0,
    }
}

fn count_required_cursors_for_simple_select(plan: &SelectPlan) -> usize {
    let num_table_cursors: usize = plan
        .joined_tables()
        .iter()
        .map(|t| match &t.op {
            Operation::Scan { .. } => 1,
            Operation::Search(search) => match search {
                Search::RowidEq { .. } => 1,
                Search::Seek { index, .. } => 1 + index.is_some() as usize,
                Search::InSeek { index, source } => match source {
                    // table cursor + new ephemeral cursor + optional index cursor
                    InSeekSource::LiteralList { .. } => 2 + index.is_some() as usize,
                    // table cursor + optional index cursor (ephemeral already counted)
                    InSeekSource::Subquery { .. } => 1 + index.is_some() as usize,
                },
            }
            Operation::IndexMethodQuery(_) => 1,
            Operation::HashJoin(_) => 2,
            // One table cursor + one cursor per index branch
            Operation::MultiIndexScan(multi_idx) => 1 + multi_idx.branches.len(),
        } + if let Table::FromClauseSubquery(from_clause_subquery) = &t.table {
            count_required_cursors_for_plan(&from_clause_subquery.plan)
        } else {
            0
        })
        .sum();
    let has_group_by_with_exprs = plan
        .group_by
        .as_ref()
        .is_some_and(|gb| !gb.exprs.is_empty());
    let num_sorter_cursors = has_group_by_with_exprs as usize + !plan.order_by.is_empty() as usize;
    let num_pseudo_cursors = has_group_by_with_exprs as usize + !plan.order_by.is_empty() as usize;

    num_table_cursors + num_sorter_cursors + num_pseudo_cursors
}

/// Estimates bytecode instructions needed to emit a query plan.
fn estimate_num_instructions_for_plan(plan: &Plan) -> usize {
    match plan {
        Plan::Select(select_plan) => estimate_num_instructions_for_simple_select(select_plan),
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            estimate_num_instructions_for_simple_select(right_most)
                + left
                    .iter()
                    .map(|(p, _)| estimate_num_instructions_for_simple_select(p))
                    .sum::<usize>()
                + 20 // overhead for compound select operations
        }
        Plan::RecursiveCte(recursive_cte) => {
            estimate_num_instructions_for_plan(&recursive_cte.initial_query)
                + estimate_num_instructions_for_plan(&recursive_cte.recursive_query)
                + 32
        }
        Plan::Delete(_) | Plan::Update(_) => 0,
    }
}

fn estimate_num_instructions_for_simple_select(select: &SelectPlan) -> usize {
    let table_instructions: usize = select
        .joined_tables()
        .iter()
        .map(|t| match &t.op {
            Operation::Scan { .. } => 10,
            Operation::Search(_) => 15,
            Operation::IndexMethodQuery(_) => 15,
            Operation::HashJoin(_) => 20,
            // Multi-index scan: scan overhead per branch + deduplication + final rowid fetch
            Operation::MultiIndexScan(multi_idx) => 15 * multi_idx.branches.len() + 10,
        } + if let Table::FromClauseSubquery(from_clause_subquery) = &t.table {
            10 + estimate_num_instructions_for_plan(&from_clause_subquery.plan)
        } else {
            0
        })
        .sum();

    let group_by_instructions = select
        .group_by
        .as_ref()
        .map_or(0, |group_by| 10 + 3 * group_by.exprs.len());
    let order_by_instructions = if select.order_by.is_empty() {
        0
    } else {
        10 + 3 * select.order_by.len()
    };
    let condition_instructions = select.where_clause.len() * 3;
    // Each result column computes its value, and each aggregate has its
    // arguments, its step and its final value.
    let result_column_instructions = 3 * select.result_columns.len();
    let aggregate_instructions = 5 * select.aggregates.len();
    // The subqueries outside the FROM clause are coded in the same program.
    let subquery_instructions: usize = select
        .non_from_clause_subqueries
        .iter()
        .map(|subquery| match &subquery.state {
            SubqueryState::Unevaluated { plan: Some(plan) } => {
                10 + estimate_num_instructions_for_plan(plan)
            }
            _ => 0,
        })
        .sum();

    // The instructions that each SELECT has: Transaction, Goto, Halt and the
    // ResultRow of its loop. The program has its Init before the estimate.
    // `SELECT 1` has 5 instructions.
    let select_instructions = 4;

    select_instructions
        + table_instructions
        + group_by_instructions
        + order_by_instructions
        + condition_instructions
        + result_column_instructions
        + aggregate_instructions
        + subquery_instructions
}

/// Estimates jump labels needed to emit a query plan.
fn estimate_num_labels_for_plan(plan: &Plan) -> usize {
    match plan {
        Plan::Select(select_plan) => estimate_num_labels_for_simple_select(select_plan),
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            estimate_num_labels_for_simple_select(right_most)
                + left
                    .iter()
                    .map(|(p, _)| estimate_num_labels_for_simple_select(p))
                    .sum::<usize>()
                + 10 // overhead for compound select operations
        }
        Plan::RecursiveCte(recursive_cte) => {
            estimate_num_labels_for_plan(&recursive_cte.initial_query)
                + estimate_num_labels_for_plan(&recursive_cte.recursive_query)
                + 4
        }
        Plan::Delete(_) | Plan::Update(_) => 0,
    }
}

fn estimate_num_labels_for_simple_select(select: &SelectPlan) -> usize {
    let init_halt_labels = 2;
    // 3 loop labels for each table in main loop + 1 to signify end of main loop
    let table_labels = select
        .joined_tables()
        .iter()
        .map(|t| match &t.op {
            Operation::Scan { .. } => 3,
            Operation::Search(_) => 3,
            Operation::IndexMethodQuery(_) => 3,
            Operation::HashJoin(_) => 3,
            // Multi-index scan needs extra labels for each branch + rowset loop
            Operation::MultiIndexScan(multi_idx) => 3 + multi_idx.branches.len() * 2,
        } + if let Table::FromClauseSubquery(from_clause_subquery) = &t.table {
            3 + estimate_num_labels_for_plan(&from_clause_subquery.plan)
        } else {
            0
        })
        .sum::<usize>()
        + 1;

    let group_by_labels = select.group_by.is_some() as usize * 10;
    let order_by_labels = !select.order_by.is_empty() as usize * 10;
    let condition_labels = select.where_clause.len() * 2;

    init_halt_labels + table_labels + group_by_labels + order_by_labels + condition_labels
}

pub fn emit_simple_count(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    plan: &SelectPlan,
) -> Result<bool> {
    let cursors = plan
        .joined_tables()
        .first()
        .unwrap()
        .resolve_cursors(program, OperationMode::SELECT)?;

    let cursor_id = {
        match cursors {
            (_, Some(cursor_id)) | (Some(cursor_id), None) => cursor_id,
            _ => return Ok(false),
        }
    };

    // Count opcode only works on BTree cursors. Materialized view trigger
    // queries may have pseudo cursors — fall back to normal aggregation.
    if !program.cursor_is_btree(cursor_id) {
        return Ok(false);
    }

    let target_reg = program.alloc_register();

    program.emit_insn(Insn::Count {
        cursor_id,
        target_reg,
        exact: true,
    });

    program.emit_insn(Insn::Close { cursor_id });

    let agg = plan
        .aggregates
        .first()
        .expect("simple count requires exactly one aggregate");
    // An entry of the register cache is large, and the first push to a Vec
    // makes room for 4 entries, so make room for this one only.
    t_ctx.resolver.expr_to_reg_cache.reserve_exact(1);
    t_ctx
        .resolver
        .cache_aggregate_reg(Cow::Owned(agg.original_expr.clone()), target_reg);
    t_ctx.resolver.enable_expr_to_reg_cache();

    // The row counts against the LIMIT and OFFSET, which the arms of a
    // compound SELECT share.
    let label_after_row = program.allocate_label();
    emit_select_result(
        program,
        &t_ctx.resolver,
        plan,
        Some(label_after_row),
        Some(label_after_row),
        None,
        t_ctx.reg_offset,
        t_ctx.reg_result_cols_start.unwrap(),
        t_ctx.limit_ctx,
    )?;
    program.preassign_label_to_next_insn(label_after_row);
    Ok(true)
}

/// Moves each HAVING term that reads only constants and GROUP BY terms into WHERE,
/// like SQLite's havingToWhere(). Such a term has the same value for every row of a
/// group, so filtering the rows before grouping removes the same groups, and the
/// aggregates of those groups are never computed. Like SQLite, a literal false term
/// stays in HAVING.
fn move_group_by_only_having_terms_to_where(
    having: Vec<ast::Expr>,
    group_by_exprs: &[ast::Expr],
    aggregates: &[super::plan::Aggregate],
    table_references: &TableReferences,
    resolver: &Resolver,
    where_clause: &mut Vec<WhereTerm>,
) -> Result<Vec<ast::Expr>> {
    let mut remaining = Vec::new();
    for term in having {
        if !is_literal_false(&term)
            && is_constant_or_group_by(
                &term,
                group_by_exprs,
                aggregates,
                table_references,
                resolver,
            )?
        {
            where_clause.push(term.into());
        } else {
            remaining.push(term);
        }
    }
    Ok(remaining)
}

/// Matches the terms SQLite keeps in HAVING as always false (`EP_IsFalse`): integer
/// literal zero (decimal or hex, without `_` separators), `FALSE` and `x IN ()`.
/// `Expr::is_always_false()` is not used because it also matches other constant false
/// expressions such as `0.0`, `'0'` and `NOT 1`, which SQLite moves into WHERE.
/// SQLite's parser also folds `X AND 0` into `0` when X has no function call, so it
/// keeps `HAVING g = 2 AND 0` in HAVING, while here `g = 2` is moved.
fn is_literal_false(expr: &ast::Expr) -> bool {
    match expr {
        Expr::Literal(ast::Literal::Numeric(n)) => {
            match n.strip_prefix("0x").or_else(|| n.strip_prefix("0X")) {
                Some(hex_digits) => u64::from_str_radix(hex_digits, 16) == Ok(0),
                None => n.parse::<i64>() == Ok(0),
            }
        }
        Expr::Literal(ast::Literal::False) => true,
        Expr::InList {
            rhs,
            not: false,
            lhs: _lhs,
        } => rhs.is_empty(),
        _ => false,
    }
}

/// Checks that `term` has no aggregates and is constant once every GROUP BY term in
/// it is replaced by NULL. Like SQLite's sqlite3ExprIsConstantOrGroupBy(), a GROUP BY
/// term is only replaced when it groups with BINARY collation, because rows that
/// another collation puts in one group can differ under BINARY.
fn is_constant_or_group_by(
    term: &ast::Expr,
    group_by_exprs: &[ast::Expr],
    aggregates: &[super::plan::Aggregate],
    table_references: &TableReferences,
    resolver: &Resolver,
) -> Result<bool> {
    let mut term = term.clone();
    let mut has_aggregate = false;
    walk_expr_mut(&mut term, &mut |e: &mut ast::Expr| -> Result<WalkControl> {
        if aggregates
            .iter()
            .any(|agg| exprs_are_equivalent(&agg.original_expr, e))
        {
            has_aggregate = true;
            return Ok(WalkControl::SkipChildren);
        }
        for group_by_expr in group_by_exprs {
            if exprs_are_equivalent(e, group_by_expr)
                && ExprContext::new(Some(table_references), resolver)
                    .expr_collation(group_by_expr)?
                    == CollationSeq::BINARY
            {
                *e = Expr::Literal(ast::Literal::Null);
                return Ok(WalkControl::SkipChildren);
            }
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(!has_aggregate && term.is_constant(resolver))
}
