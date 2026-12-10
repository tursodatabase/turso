use super::emitter::{emit_program, TranslateCtx};
use super::expr_context::ExprContext;
use super::plan::{
    default_column_name, function_value_name, result_column_name_from_subquery, whole_row_name,
    Distinctness, InSeekSource, JoinOrder, JoinOrderMember, NamedWindowBound, NamedWindowDef,
    Operation, OuterQueryReference, QueryDestination, Search, TableReferences, Window,
};
use crate::ast::ResultColumn;
use crate::ast::SortOrder;
use crate::ast::{self, CompoundSelect, Expr};
use crate::dialect::{ClauseKind, DialectFacts, ExistsQuery, Refusal, ResultAliases};
use crate::schema::{Column, Table};
use crate::stack::trace_stack;
use crate::sync::Arc;
use crate::translate::bind::BindContext;
use crate::translate::collate::{CollationSeq, TextCollation};
use crate::translate::emitter::{OperationMode, Resolver};
use crate::translate::expand::{expand_select, CteScope};
use crate::translate::expr::{
    bind_and_rewrite_expr, bind_names_and_subqueries, bind_typed_window_clause,
    column_reference_name, contains_over_clause, expr_is_volatile, expr_vector_size,
    skip_parens_and_collate, walk_expr, walk_expr_mut, BindScope, QueryBindContext, WalkControl,
};
use crate::translate::group_by::compute_group_by_sort_order;
use crate::translate::insert::expr_contains_subquery;
use crate::translate::optimizer::constraints::null_test;
use crate::translate::optimizer::{optimize_plan, Optimizable};
use crate::translate::plan::SubqueryOrigin;
use crate::translate::plan::{
    GroupBy, NameSource, Plan, ResultSetColumn, SelectPlan, SubqueryState, WhereTerm,
};
use crate::translate::planner::{
    append_vtab_predicates_to_where_clause, bind_join_conditions,
    break_predicate_at_and_boundaries, check_window_base, find_named_window, parse_limit,
    parse_where,
};
use crate::translate::result_row::emit_select_result;
use crate::translate::subquery::{bind_subqueries_from_values, plan_bound_query};
use crate::translate::window::plan_windows;
use crate::util::{
    exprs_are_equivalent, exprs_are_equivalent_as_written, exprs_are_same_as_written,
    normalize_ident,
};
use crate::vdbe::builder::ProgramBuilderOpts;
use crate::vdbe::insn::Insn;
use crate::HashSet;
use crate::{vdbe::builder::ProgramBuilder, Result};
use compact_str::CompactString;
use std::borrow::Cow;
use std::cell::OnceCell;

#[turso_macros::trace_stack]
pub(super) fn translate_select(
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

/// Finds the target column of the INSERT value at a position. None for a value with no column.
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

/// Casts each value of an INSERT source to the type of its target column, with the typer.
/// Example: `INSERT INTO t (i) SELECT 1.6` stores 2 in an int4 column.
pub(super) fn assign_insert_source(
    plan: &mut Plan,
    target_column: InsertTargetColumn<'_, '_>,
    typing: &crate::translate::typing::StatementTypingState,
) -> Result<()> {
    let Plan::Select(select) = plan else {
        // FIXME(pg-typer-hooks): PostgreSQL casts the source columns after the set operation, so
        // `SELECT 1.4 UNION SELECT 1.2` inserts 1 twice into int4. Needs a subquery above it.
        return Err(crate::dialect::typer::typer_gap_error(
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
        // FIXME(pg-typer-hooks): as above, a cast here runs before DISTINCT, not after it.
        return Err(crate::dialect::typer::typer_gap_error(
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
pub(super) fn emit_select_plan(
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
pub(crate) fn prepare_select_plan(
    select: ast::Select,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    query_destination: QueryDestination,
    connection: &Arc<crate::Connection>,
) -> Result<Plan> {
    let mut binder = program.binding();
    let mut plan = bind_select(
        select,
        resolver,
        &mut binder,
        &[],
        &BindScope::default(),
        query_destination,
        connection,
    )?;
    // As in analyze_statement.
    if let Some(error) = binder.take_refused_call_error() {
        connection.set_checked_view_call_refused();
        return Err(error);
    }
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
        .map(|with| CteScope::new(with, start.ctes, outer_query_refs, resolver, binder))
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
        // A VALUES list already has its column types.
        if select.values.is_empty() {
            match &select.bound_clauses {
                // The planner codes NULL for the parts of these columns that are not window calls.
                // The typer must not check values that never run.
                Some(clauses)
                    if clauses.columns_never_evaluated
                        && exists_drops_result_columns(
                            &select,
                            &clauses.windows,
                            clauses.exists_query,
                            resolver,
                        ) =>
                {
                    resolver.typing.finish_unevaluated_result_list(
                        &mut select.result_columns,
                        &select.table_references,
                        |expr| keep_only_window_calls(expr, &clauses.windows, |_| true),
                    )?;
                }
                // An INSERT source and a recursive CTE term keep untyped columns. They get
                // their types later from the target column or from the other term.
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
    resolver
        .typing
        .unify_compound_columns(&mut left, &mut last)?;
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

    // PostgreSQL merges the arms of a UNION ALL into one query and forgets their WINDOW clauses,
    // but not of an arm that calls a window function.
    for arm in left.iter_mut().map(|(arm, _)| arm).chain([&mut *last]) {
        let calls_window = arm
            .bound_clauses
            .as_ref()
            .is_some_and(|clauses| !clauses.windows.is_empty());
        if !calls_window {
            arm.constant_frame_offsets.clear();
        }
    }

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
        join_order: JoinOrder::new(),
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
        constant_frame_offsets: vec![],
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
        // Known only after binding.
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

    if resolver.facts().names.checks_window_clause {
        bind_typed_window_clause(
            &mut plan.table_references,
            &query,
            &BindScope {
                clause: SubqueryOrigin::SelectList,
                computes_aggregates: true,
                ..*scope
            },
            resolver,
            binder,
            connection,
        )?;
    }

    let result_in_list_rules = bind_result_columns(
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
            result_in_list_rules,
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
    /// See [BoundSelectClauses::result_in_list_rules].
    result_in_list_rules: Vec<Vec<bool>>,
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
        result_in_list_rules,
    } = clauses;
    let set_returning_scan = query.set_returning_scan.get();
    // Hide the scan that core adds for `SELECT generate_series(1, 3)` from name lookup.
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
        let having_makes_query_grouped = has_having
            && resolver
                .facts()
                .queries
                .having_or_sort_aggregate_makes_query_grouped;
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
                        completion: crate::translate::expr::FinishMode::Place(
                            crate::dialect::ExprClauseKind::Condition { clause: "HAVING" },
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
            for (index, expr) in group_by.exprs.iter_mut().enumerate() {
                let is_copy = replace_column_number_with_copy_of_column_expr(
                    expr,
                    &plan.result_columns,
                    ClauseTerm {
                        clause: "GROUP BY",
                        number: index + 1,
                    },
                    resolver,
                )?;
                if is_copy {
                    // SQLite reports this later, when it codes the query.
                    if resolver.facts().names.binding_stops_at_first_error
                        && contains_over_clause(expr)
                    {
                        return Err(resolver.catalog.dialect.refusal_error(
                            Refusal::WindowCallNotAllowed {
                                alias: None,
                                clause: Some("GROUP BY"),
                            },
                        ));
                    }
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
                            completion: crate::translate::expr::FinishMode::Place(
                                crate::dialect::ExprClauseKind::SortOrGroup,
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
        for (index, mut o) in order_by.into_iter().enumerate() {
            bind_sort_term(
                &mut o.expr,
                ClauseTerm {
                    clause: "ORDER BY",
                    number: index + 1,
                },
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
            for (index, expr) in distinct_on.iter_mut().enumerate() {
                bind_sort_term(
                    expr,
                    ClauseTerm {
                        clause: "DISTINCT ON",
                        number: index + 1,
                    },
                    &mut plan,
                    &order_by_scope,
                    resolver,
                    binder,
                    connection,
                )?;
            }
        }

        if resolver.checks_view_names {
            bind_unused_windows(
                &query,
                &mut plan,
                allows_aggregates,
                scope,
                resolver,
                binder,
                connection,
            )?;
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

        // FIXME(pg-project-set): PostgreSQL runs set-returning calls in the select list after
        // grouping, aggregates and windows. Our call scan is a join table that runs before them.
        // A ProjectSet step would replace this refusal.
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
    let QueryBindContext {
        subqueries,
        aggregates,
        windows,
        constant_frame_offsets,
        codegen_error,
        ..
    } = query;
    plan.constant_frame_offsets = constant_frame_offsets.into_inner();
    plan.non_from_clause_subqueries = subqueries.into_inner();
    plan.aggregates = aggregates.into_inner();
    let (windows, _) = windows.into_inner();
    plan.group_by = group_by.map(|group| {
        Box::new(GroupBy {
            exprs: group.exprs.into_iter().map(|expr| *expr).collect(),
            having: having_predicates,
            sort_order: Vec::new(),
            nulls_order: Vec::new(),
            sort_elided: false,
            exprs_saved_for_output: Vec::new(),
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
        result_in_list_rules,
    }));
    Ok(Box::new(plan))
}

/// Binds the names of the windows of `query` that no call uses, while ALTER
/// TABLE checks the names of a view. [bind_window_clause] then keeps them.
/// SQLite's resolveSelectStep resolves the WINDOW clause with the name context
/// of WHERE when it renames objects. `allows_aggregates` is true for an
/// aggregate query, as in WHERE.
///
/// The expressions are only checked, and then dropped. So the subqueries and
/// aggregates that they add go to a query that is dropped too, and an alias
/// does not copy the subqueries of its column, which are in the list of
/// `query`. The function is not inlined, so that [bind_select_clauses], which
/// is on the stack for each level of nested subquery, does not get its values.
#[inline(never)]
fn bind_unused_windows(
    query: &QueryBindContext,
    plan: &mut SelectPlan,
    allows_aggregates: bool,
    scope: &BindScope,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    // A call that uses a window binds its names.
    let unused_windows: Vec<NamedWindowBound> = query
        .windows
        .borrow_mut()
        .1
        .iter_mut()
        .filter(|window| !window.names_bound)
        .filter_map(|window| window.bound.take())
        .collect();
    let unused_windows_query = QueryBindContext::default();
    let names = clause_visibility(resolver, ClauseKind::Where, false, &plan.result_columns);
    let window_scope = BindScope {
        query: Some(&unused_windows_query),
        clause: SubqueryOrigin::SelectWhere,
        allows_aggregates,
        aliases: names.aliases,
        alias_is_result_column: true,
        hides_enclosing_queries: names.hides_enclosing_queries,
        ..*scope
    };
    let window_exprs = unused_windows.into_iter().flat_map(|window| {
        window
            .partition_by
            .into_iter()
            .chain(window.order_by.into_iter().map(|(expr, _, _)| expr))
    });
    for mut expr in window_exprs {
        bind_names_and_subqueries(
            &mut expr,
            Some(&mut plan.table_references),
            &window_scope,
            resolver,
            binder,
            connection,
        )?;
    }
    Ok(())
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
    /// For each result column, the IN rule of SQLite's parser for its IN
    /// lists, see [in_list_rules]. A compound ORDER BY term finds its result
    /// column with them. The binder makes a name in double quotes that names
    /// no column a string, so the rule cannot be decided on the bound column.
    result_in_list_rules: Vec<Vec<bool>>,
}

impl BoundSelectClauses {
    /// Whether the SELECT has DISTINCT or DISTINCT ON.
    fn is_distinct(&self) -> bool {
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
        result_in_list_rules: _result_in_list_rules,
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

    if matches!(distinctness, Some(ast::SelectDistinctness::Distinct)) {
        check_order_by_of_distinct_is_in_select_list(&key, plan, resolver)?;
    }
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
                    crate::bail_error!(
                        NotSupported,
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
            crate::bail_error!(
                NotSupported,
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
                .chain(plan.aggregates.iter().flat_map(|agg| agg.computed_exprs()))
                .chain(windows.iter().flat_map(Window::exprs)),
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
            // The typer already completed this column when it bound the names.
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
                .chain(plan.aggregates.iter().flat_map(|agg| agg.computed_exprs()))
                .chain(windows.iter().flat_map(Window::exprs)),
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
) -> Result<Vec<Vec<bool>>> {
    trace_stack!("bind_result_columns");
    let mut result_in_list_rules = Vec::with_capacity(columns.len());
    for column in columns.into_iter() {
        match column {
            ResultColumn::Star | ResultColumn::TableStar(_) => {
                unreachable!("expand_select replaces every * in the result columns")
            }
            ResultColumn::Expr(mut expr, maybe_alias) => {
                // Take the name before binding replaces the identifier.
                let written_name =
                    column_reference_name(&expr).map(|name| CompactString::from(name.as_str()));
                result_in_list_rules.push(in_list_rules(&expr, resolver)?);
                let scan_before = scope.query.and_then(|query| query.set_returning_scan.get());
                // Hide the scan that core adds for a set-returning call from name lookup.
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
                        // The query completes its result list after all its clauses are bound.
                        completion: crate::translate::expr::FinishMode::ByCaller,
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
                    // FIXME(pg-project-set): see bind_set_returning_call.
                    // `SELECT generate_series(1, 3) + 1` needs the call's value for each row.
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
                        (Some(name.into_compact_string()), None, None)
                    }
                    Some(ast::As::ImplicitColumnName(name)) => {
                        (None, Some(name.into_compact_string()), written_name)
                    }
                    Some(ast::As::ReplacedColumnName(name)) => {
                        (None, None, Some(name.into_compact_string()))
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
                            )
                            .map(CompactString::from),
                            _ => None,
                        };
                        let alias = whole_row_name(&expr, &plan.table_references)
                            .or_else(|| {
                                let name = written_name.as_ref()?;
                                function_value_name(&expr, name, &plan.table_references)
                            })
                            .map(CompactString::from)
                            .or(alias);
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
                    value_type: None,
                };
                resolver
                    .typing
                    .assert_result_column_has_name(&column, &plan.table_references);
                plan.result_columns.push(column);
            }
        }
    }
    Ok(result_in_list_rules)
}
/// The named windows of `window_clause` that a result column or an ORDER BY
/// term of the query uses, with their bases resolved. All of them for a dialect
/// that checks the whole clause ([bind_typed_window_clause]). While ALTER TABLE
/// checks the names of a view, all of them, for [bind_unused_windows].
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
        let checks_clause = resolver.facts().names.checks_window_clause;
        if checks_clause && named_windows.iter().any(|def| def.name == name) {
            return Err(resolver
                .catalog
                .dialect
                .refusal_error(Refusal::DuplicateWindow { name: &name }));
        }
        // Chain a `w2 AS (w1 ORDER BY ...)` definition to its base
        // (sqlite3WindowChain, window.c:1276). SQLite's grammar
        // only chains within the WINDOW clause, so:
        // - only EARLIER definitions are candidates, and
        // - the first definition is never chained — its base
        //   name (or a forward reference) is silently ignored,
        //   not an error. PostgreSQL has no such exception.
        if let Some(base) = &window_def.window.base {
            if checks_clause || !named_windows.is_empty() {
                let base_def = find_named_window(base, &named_windows, resolver)?;
                let base_bound = base_def
                    .bound
                    .as_ref()
                    .expect("named defs retain bound until function resolution");
                check_window_base(
                    base_def,
                    !base_bound.order_by.is_empty(),
                    &window_def.window,
                    false,
                    resolver,
                )?;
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
    if resolver.facts().names.checks_window_clause {
        return Ok(named_windows);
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
    // A scan from the end keeps that window, and removes its name. While
    // ALTER TABLE checks the names of a view, every window stays, because
    // SQLite resolves them all when it renames objects.
    if !resolver.checks_view_names {
        named_windows.reverse();
        named_windows.retain(|named_window| used_names.remove(&named_window.name));
        named_windows.reverse();
    }
    Ok(named_windows)
}

/// True when the dialect never evaluates the result columns of this EXISTS subquery.
/// Call it after binding, which finds the aggregates, windows and LIMIT. Example: in
/// PostgreSQL, `EXISTS (SELECT 1/0 FROM t)` does not fail and `EXISTS (SELECT max(1/0) FROM t)`
/// fails with division by zero.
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
            alias: Some(default_column_name(i).into()),
            implicit_column_name: None,
            written_name: None,
            contains_aggregates: false,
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

    // A column's values get one common type. An INSERT converts each value to its target
    // column instead.
    if !is_insert_source {
        resolver.typing.unify_values_columns(
            &mut values,
            &mut result_columns,
            &table_references,
        )?;
    }

    let plan = SelectPlan {
        join_order: JoinOrder::new(),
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
        constant_frame_offsets: vec![],
        non_from_clause_subqueries,
        input_cardinality_hint: None,
        estimated_output_rows: None,
        estimated_cost: None,
        simple_aggregate: None,
        codegen_error: None,
        bound_clauses: None,
    };

    validate_expr_correct_column_counts(&plan, &*resolver.catalog.dialect)?;

    Ok(Box::new(plan))
}

pub(super) fn first_aggregate_without_over_clause<'a>(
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
pub(super) fn aggregate_call_name<'a>(expr: &'a ast::Expr, resolver: &Resolver) -> Option<&'a str> {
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
        // The typer chose an aggregate function. The node has the function, not its name.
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
        // In a typed dialect `SELECT (1, 2)` returns one value of a row type.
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
        for arg in aggregate.computed_exprs() {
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

/// A term of ORDER BY, GROUP BY or DISTINCT ON, as the error for a column
/// position out of range names it.
#[derive(Clone, Copy)]
struct ClauseTerm {
    /// The clause, such as `ORDER BY`.
    clause: &'static str,
    /// The number of the term in the clause, 1 for the first.
    number: usize,
}

/// Binds an ORDER BY or DISTINCT ON term, like SQLite's resolveOrderGroupBy.
/// In SQLite a term that is only a name, ignoring COLLATE, is a result alias
/// before it is a column, and a name in any other term is a column before it
/// is an alias. In PostgreSQL only a term that is only a name can name an
/// alias. A term that is a column number is a copy of a bound result column,
/// so it is not bound again.
fn bind_sort_term(
    expr: &mut ast::Expr,
    term: ClauseTerm,
    plan: &mut SelectPlan,
    scope: &BindScope,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    if replace_column_number_with_copy_of_column_expr(expr, &plan.result_columns, term, resolver)? {
        complete_copy_of_result_column(expr, plan, resolver)?;
        return Ok(());
    }
    check_sort_name_is_one_output_column(expr, term.clause, plan, resolver)?;
    let is_name = sort_term_is_name(expr, resolver);
    let names = clause_visibility(resolver, ClauseKind::OrderBy, is_name, &plan.result_columns);
    let scope = BindScope {
        aliases: names.aliases,
        aliases_before_columns: is_name,
        alias_is_result_column: names.alias_is_result_column,
        hides_enclosing_queries: names.hides_enclosing_queries,
        completion: crate::translate::expr::FinishMode::Place(
            crate::dialect::ExprClauseKind::SortOrGroup,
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

/// Completes a result column copied by a column number in ORDER BY, DISTINCT ON or GROUP BY,
/// like a term that names the column's alias. The copy has no collation yet.
fn complete_copy_of_result_column(
    expr: &mut ast::Expr,
    plan: &SelectPlan,
    resolver: &Resolver,
) -> Result<()> {
    resolver.typing.finish(
        expr,
        crate::dialect::ExprClauseKind::SortOrGroup,
        Some(&plan.table_references),
    )
}

/// Whether an ORDER BY or DISTINCT ON term is only a name, so that it names a
/// result alias before a column. See [ResultAliases] for COLLATE.
pub(super) fn sort_term_is_name(expr: &ast::Expr, resolver: &Resolver) -> bool {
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
pub(super) struct ClauseNames<'a> {
    /// The result columns whose aliases the term can name.
    pub(super) aliases: &'a [ResultSetColumn],
    /// A term that names an alias is the result column itself, not a copy.
    /// See [ResultAliases::WholeTerm].
    alias_is_result_column: bool,
    /// The term cannot name the enclosing queries.
    pub(super) hides_enclosing_queries: bool,
}

/// Returns the names that a term of `clause` can read besides the FROM
/// clause. `is_name` is true when the term is only a name.
pub(super) fn clause_visibility<'a>(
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
pub(super) fn debug_assert_exprs_bound<'a>(exprs: impl Iterator<Item = &'a ast::Expr>) {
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
        crate::bail_error!(
            InvalidColumnReference,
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

/// DISTINCT ON drops rows after every result column was computed, and in a grouped query its
/// expressions are computed from the group's row.
fn check_distinct_on_can_run_after_the_sort(
    plan: &SelectPlan,
    key_count: usize,
    resolver: &Resolver,
) -> Result<()> {
    for result_column in plan.result_columns.iter() {
        if expr_is_volatile(&result_column.expr, resolver)? {
            crate::bail_error!(
                NotSupported,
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
            crate::bail_error!(
                NotSupported,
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
    let terms_are_result_columns = || {
        // Complete each result column as a sort key, like the ORDER BY terms, so that the same
        // expression gets the same collation on both sides.
        let mut columns: Vec<ast::Expr> =
            plan.result_columns.iter().map(|c| c.expr.clone()).collect();
        for column in &mut columns {
            resolver.typing.finish(
                column,
                crate::dialect::ExprClauseKind::SortOrGroup,
                Some(&plan.table_references),
            )?;
        }
        Ok(order_by.iter().all(|(expr, _, _)| {
            columns
                .iter()
                .any(|column| exprs_are_equivalent_as_written(column, expr))
        }))
    };
    resolver
        .catalog
        .dialect
        .checks()
        .check_distinct_order_by(&terms_are_result_columns)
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
    let Some((name, indexes)) = result_columns_with_name(expr, plan, resolver) else {
        return Ok(());
    };
    if let Some((&first, others)) = indexes.split_first() {
        let first = &plan.result_columns[first].expr;
        if others
            .iter()
            .any(|&other| !exprs_are_equivalent(first, &plan.result_columns[other].expr))
        {
            crate::bail_error!(AmbiguousColumn, "{clause} \"{name}\" is ambiguous");
        }
    }
    Ok(())
}

pub(super) fn bare_name(expr: &ast::Expr) -> Option<&ast::Name> {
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
/// As in SQLite, a column number is a term that [column_position] reads as one.
/// Other constants, such as `0.5`, are constant expressions.
/// Returns whether the expression was a column number.
///
/// While ALTER TABLE checks the names of a view, a column number past the last
/// column stays a number, as in SQLite's rename test, where
/// sqlite3ResolveOrderGroupBy does not check it. A number below 1 or above
/// 65535 is still an error there, as resolveOrderGroupBy checks it.
fn replace_column_number_with_copy_of_column_expr(
    order_by_or_group_by_expr: &mut ast::Expr,
    columns: &[ResultSetColumn],
    term: ClauseTerm,
    resolver: &Resolver,
) -> Result<bool> {
    match order_by_or_group_by_expr {
        ast::Expr::Collate(inner, _) => {
            return replace_column_number_with_copy_of_column_expr(inner, columns, term, resolver);
        }
        ast::Expr::Parenthesized(exprs) if exprs.len() == 1 => {
            return replace_column_number_with_copy_of_column_expr(
                exprs[0].as_mut(),
                columns,
                term,
                resolver,
            );
        }
        _ => {}
    }

    let Some(position) = column_position(order_by_or_group_by_expr, resolver.facts()) else {
        return Ok(false);
    };
    if resolver.checks_view_names
        && (1..=0xffff).contains(&position)
        && position as usize > columns.len()
    {
        return Ok(false);
    }
    let index = position_index(position, columns.len(), term, &*resolver.catalog.dialect)?;
    let ResultSetColumn { expr, .. } = &columns[index];
    *order_by_or_group_by_expr = expr.clone();
    Ok(true)
}

/// Resolves a compound SELECT ORDER BY term to a 0-based result column index.
/// `root` is the root scope of the query, which a term binds in.
/// `arm_columns` keeps the result columns of each SELECT of `all_plans` as a
/// term compares with them, for all the terms of the ORDER BY.
fn resolve_compound_order_by_expr(
    expr: &ast::Expr,
    all_plans: &[&SelectPlan],
    arm_columns: &[CompoundArmColumns],
    root: &BindScope,
    resolver: &Resolver,
    term_number: usize,
) -> Result<(usize, Option<CollationSeq>)> {
    let num_result_columns = all_plans[0].result_columns.len();
    let first_arm_name = match resolver.facts().queries.compound_order_by_terms {
        crate::dialect::CompoundOrderByTerms::AnyArm => false,
        crate::dialect::CompoundOrderByTerms::FirstArmName => true,
    };
    match expr {
        // An explicit COLLATE wraps the column reference. Resolve the inner
        // reference and carry the collation so it overrides the referenced
        // column's own collation when the compound result is sorted.
        ast::Expr::Collate(inner, collation_name) if !first_arm_name => {
            let (col_idx, _) = resolve_compound_order_by_expr(
                inner,
                all_plans,
                arm_columns,
                root,
                resolver,
                term_number,
            )?;
            let collation = TextCollation::new(collation_name.as_str())?;
            return Ok((col_idx, Some(CollationSeq::Text(collation))));
        }
        // SQLite's parser keeps no node for parentheses, so `(x)` names an
        // output column or a column position as `x` does.
        ast::Expr::Parenthesized(exprs) if !first_arm_name && exprs.len() == 1 => {
            return resolve_compound_order_by_expr(
                &exprs[0],
                all_plans,
                arm_columns,
                root,
                resolver,
                term_number,
            );
        }
        // Case 1: A column position, such as `2`, `+2`, `-(-2)` or `a AND 0`.
        // A term in parentheses is not one here: with SQLite syntax the arm
        // above takes them away, and in the PostgreSQL frontend `ROW(2)` is a
        // row.
        ast::Expr::Literal(_)
        | ast::Expr::Unary(..)
        | ast::Expr::Binary(_, ast::Operator::And, _) => {
            if let Some(position) = column_position(expr, resolver.facts()) {
                let term = ClauseTerm {
                    clause: "ORDER BY",
                    number: term_number,
                };
                let index = position_index(
                    position,
                    num_result_columns,
                    term,
                    &*resolver.catalog.dialect,
                )?;
                return Ok((index, None));
            }
        }
        _ => {}
    }
    if first_arm_name {
        if let Some(index) = compound_order_by_first_arm_name(expr, all_plans[0], root, resolver)? {
            return Ok((index, None));
        }
    }

    for (plan, arm_columns) in all_plans.iter().zip(arm_columns) {
        // As SQLite's resolveAsName, a bare name matches the alias of a
        // result column: an AS alias, or the name that a `*` gives its
        // column. Else the name resolves in the FROM clause of the SELECT, as
        // any other term does below, so in `SELECT r.a, p.a FROM p LEFT JOIN r
        // USING (a)`, the name `a` is `p.a`.
        if let ast::Expr::Id(name) = expr {
            let rules = resolver.schema().ident_rules();
            for (index, result_column) in plan.result_columns.iter().enumerate() {
                if let Some(alias) = &result_column.alias {
                    if crate::schema::ident::same(rules, alias, name.as_str()) {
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
        // SQLite's parser builds the result columns as written. A bound
        // column can lack what the parser saw, see [in_list_rules].
        let in_list_rules = plan
            .bound_clauses
            .as_ref()
            .map_or(&[][..], |clauses| clauses.result_in_list_rules.as_slice());
        // A bind error means only that the term is not an expression of this
        // arm. SQLite suppresses the error too (resolveOrderByTermToExprList
        // sets db->suppressErr) and tries the next arm, and reports that the
        // term matches no column when no arm matches.
        let mut bound_expr = expr.clone();
        // SQLite's parser builds the tree of the term as written, before an
        // alias of a result column takes the place of its name below.
        as_sqlite_parse_tree(&mut bound_expr, None, resolver)?;
        // An alias stands for its result column as SQLite's parser built it.
        let alias_columns = if first_arm_name {
            &[][..]
        } else {
            arm_columns.alias_columns(plan, in_list_rules, resolver)?
        };
        let mut table_references = plan.table_references.clone();
        // The term is only compared with the result columns, so the error
        // that the binder holds for a misused aggregate call is dropped.
        let held_error = std::cell::RefCell::new(None);
        let mut term_scope = BindScope {
            completion: crate::translate::expr::FinishMode::Place(
                crate::dialect::ExprClauseKind::SortOrGroup,
            ),
            // As in SQLite's resolveOrderByTermToExprList (NC_AllowAgg), the
            // term can call an aggregate function, such as `count(*)`.
            allows_aggregates: true,
            // The name context of that function has no enclosing one (its
            // pNext is 0), so the term names only the tables of this SELECT.
            // An aggregate call can then only be one of this SELECT.
            hides_enclosing_queries: true,
            held_error: Some(&held_error),
            ..*root
        };
        if !first_arm_name {
            // As with NC_UEList in that function, a name that is no column of
            // this SELECT names the alias of one of its result columns, and
            // stands for the expression of that column. So `x+1` is `a+1` in
            // `SELECT a AS x, a+1 FROM t`. The term is only compared with the
            // result columns, so a subquery in the column is not copied.
            term_scope.aliases = alias_columns;
            term_scope.aliases_before_columns = false;
            term_scope.alias_is_result_column = true;
        }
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
        // As SQLite's sqlite3ExprCompare decides it, which compares the
        // operands in the order written, so `a+1` is not `1+a`.
        as_sqlite_tree(&mut bound_expr)?;
        for index in 0..plan.result_columns.len() {
            let trees = arm_columns.trees(plan, index, in_list_rules, resolver)?;
            if trees
                .iter()
                .any(|tree| exprs_are_same_as_written(&bound_expr, tree))
            {
                return Ok((index, None));
            }
        }
    }

    crate::bail_parse_error!(
        "{} ORDER BY term does not match any column in the result set",
        crate::util::ordinal(term_number)
    );
}

/// The result columns of a SELECT of a compound, as the terms of a compound
/// ORDER BY compare with them. Each term needs them, so they are made once,
/// when a term first needs them, and not once for each term.
struct CompoundArmColumns {
    /// The result columns as SQLite's parser built them, which an alias
    /// stands for.
    alias_columns: OnceCell<Vec<ResultSetColumn>>,
    /// For each result column, the trees that a bound term must be to name
    /// the column, see [Self::trees].
    trees: Vec<OnceCell<[ast::Expr; 2]>>,
}

impl CompoundArmColumns {
    fn new(plan: &SelectPlan) -> Self {
        Self {
            alias_columns: OnceCell::new(),
            trees: plan
                .result_columns
                .iter()
                .map(|_| OnceCell::new())
                .collect(),
        }
    }

    /// The result columns of `plan` as SQLite's parser built them.
    /// `in_list_rules` are the rules of their IN lists as written, see
    /// [in_list_rules].
    fn alias_columns(
        &self,
        plan: &SelectPlan,
        in_list_rules: &[Vec<bool>],
        resolver: &Resolver,
    ) -> Result<&[ResultSetColumn]> {
        if let Some(columns) = self.alias_columns.get() {
            return Ok(columns);
        }
        let columns = plan
            .result_columns
            .iter()
            .enumerate()
            .map(|(index, column)| {
                let mut column = column.clone();
                as_sqlite_parse_tree(
                    &mut column.expr,
                    in_list_rules.get(index).map(Vec::as_slice),
                    resolver,
                )?;
                Ok(column)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(self.alias_columns.get_or_init(|| columns))
    }

    /// The trees that a bound compound ORDER BY term, in the tree of
    /// [as_sqlite_tree], must be to name the result column `index` of `plan`,
    /// as SQLite's sqlite3ExprCompare decides it: the tree of the column, and
    /// the tree of the column without its parentheses and COLLATE, because a
    /// COLLATE of the result column does not keep the term from matching it.
    fn trees(
        &self,
        plan: &SelectPlan,
        index: usize,
        in_list_rules: &[Vec<bool>],
        resolver: &Resolver,
    ) -> Result<&[ast::Expr; 2]> {
        if let Some(trees) = self.trees[index].get() {
            return Ok(trees);
        }
        let column = &plan.result_columns[index].expr;
        let tree = |column: &ast::Expr| -> Result<ast::Expr> {
            let mut column = column.clone();
            as_sqlite_parse_tree(
                &mut column,
                in_list_rules.get(index).map(Vec::as_slice),
                resolver,
            )?;
            as_sqlite_tree(&mut column)?;
            Ok(column)
        };
        let trees = [tree(column)?, tree(skip_parens_and_collate(column))?];
        Ok(self.trees[index].get_or_init(|| trees))
    }
}

/// Makes `expr` the tree that SQLite binds for it where that tree differs
/// from the tree of Turso, so that a compound ORDER BY term compares what
/// sqlite3ExprCompare compares. A column that is an alias of the rowid is the
/// rowid of its table, as lookupName in resolve.c binds it. So `id` and
/// `rowid` are the same expression when `id` is the INTEGER PRIMARY KEY of
/// the table. A call `f(*)` is the call `f()`, because SQLite's parser
/// builds both with no argument list (sqlite3ExprFunction). So `count()` is
/// `count(*)`. The parser also builds `a NOT IN (1)`, `a NOT BETWEEN 1 AND 2`
/// and `a NOT LIKE p` as NOT over the test without NOT, so `a NOT IN (1)` is
/// `NOT (a IN (1))`. It builds `a LIKE p ESCAPE e` as the call
/// `like(p, a, e)`, and GLOB, MATCH and REGEXP in the same way, so
/// `a LIKE '1'` is `like('1', a)`. An integer literal that fits in 32 bits is
/// its value (EP_IntValue in sqlite3ExprAlloc), so `0x2` is `2`. Any other
/// number is its text without digit separators (sqlite3DequoteNumber).
fn as_sqlite_tree(expr: &mut ast::Expr) -> Result<()> {
    walk_expr_mut(expr, &mut |node: &mut Expr| -> Result<WalkControl> {
        match node {
            Expr::InList { not, .. } | Expr::Between { not, .. } | Expr::Like { not, .. }
                if *not =>
            {
                *not = false;
                let test = std::mem::replace(node, Expr::Literal(ast::Literal::Null));
                *node = Expr::Unary(ast::UnaryOperator::Not, Box::new(test));
            }
            Expr::Like {
                lhs,
                not: false,
                op,
                rhs,
                escape,
            } => {
                let name = match op {
                    ast::LikeOperator::Like => "like",
                    ast::LikeOperator::Glob => "glob",
                    ast::LikeOperator::Match => "match",
                    ast::LikeOperator::Regexp => "regexp",
                };
                let mut args = vec![rhs.clone(), lhs.clone()];
                args.extend(escape.clone());
                *node = Expr::FunctionCall {
                    name: ast::Name::exact(name.to_string()),
                    distinctness: None,
                    args,
                    order_by: Vec::new(),
                    within_group: Vec::new(),
                    filter_over: ast::FunctionTail {
                        filter_clause: None,
                        over_clause: None,
                    },
                    schema_expr: ast::SchemaExprCall::default(),
                };
            }
            Expr::Literal(ast::Literal::Numeric(text)) => {
                *text = match int32_literal(text) {
                    Some(value) => value.to_string(),
                    None => text.replace('_', ""),
                };
            }
            Expr::Column {
                database,
                table,
                column: _column,
                is_rowid_alias: true,
            } => {
                *node = Expr::RowId {
                    database: *database,
                    table: *table,
                };
            }
            Expr::FunctionCallStar {
                name,
                filter_over,
                schema_expr,
            } => {
                *node = Expr::FunctionCall {
                    name: name.clone(),
                    distinctness: None,
                    args: Vec::new(),
                    order_by: Vec::new(),
                    within_group: Vec::new(),
                    filter_over: filter_over.clone(),
                    schema_expr: *schema_expr,
                };
            }
            _ => {}
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(())
}

/// Makes `expr`, an expression as written, the tree that SQLite's parser
/// builds for it where that tree differs from the tree of Turso's parser.
/// The parser merges a sign with the unary plus under it, so `-+a` is `-a`
/// and `+(+a)` is `+a`, but NOT and `~` keep the plus under them, so
/// `NOT +a` is not `NOT a`. It builds `a ISNULL` for `a IS NULL`, and
/// `a NOTNULL` for `a IS NOT NULL` (binaryToUnaryIfNull), for a NULL that is
/// written there. It builds an AND as the integer 0 when an operand is false
/// for it and no operand calls a function (see [and_is_zero_for_parser]), so
/// `a+(b AND 0)` is `a+0`. The parser does this to the expression as written,
/// before the binder puts the expression of an alias in the place of its
/// name. So with `+a AS x`, `-x` is `-(+a)`, which is not `-a`, and with an
/// alias `n` of a NULL result column, `a IS n` is not `a ISNULL`.
///
/// The IN rule of parse.y builds `x IN (c)` for one constant `c` as
/// `x = +c`, and `x NOT IN (c)` as `NOT (x = +c)`, when `x` is not a row
/// value. So `a IN (1)` is `a = +1`, but `a IN (p)` stays an IN list, also
/// when `p` is the alias of a constant result column. For a bound `expr`,
/// `in_list_rules` are the rules of its IN lists as written, see
/// [in_list_rules]. Without them, the rule is decided on `expr`.
fn as_sqlite_parse_tree(
    expr: &mut ast::Expr,
    in_list_rules: Option<&[bool]>,
    resolver: &Resolver,
) -> Result<()> {
    walk_expr_mut(expr, &mut |node: &mut Expr| -> Result<WalkControl> {
        if let Expr::Binary(lhs, ast::Operator::And, rhs) = node {
            if and_is_zero_for_parser(lhs, rhs, resolver.facts()) {
                *node = Expr::Literal(ast::Literal::Numeric("0".to_string()));
                return Ok(WalkControl::SkipChildren);
            }
        }
        if let Expr::Unary(ast::UnaryOperator::Negative | ast::UnaryOperator::Positive, operand) =
            node
        {
            while let Some(plus_operand) = take_unary_plus_operand(operand) {
                *operand = plus_operand;
            }
        }
        if let Some((_, is_null)) = null_test(node) {
            if let Expr::Binary(operand, ..) = node {
                let operand =
                    std::mem::replace(operand, Box::new(Expr::Literal(ast::Literal::Null)));
                *node = if is_null {
                    Expr::IsNull(operand)
                } else {
                    Expr::NotNull(operand)
                };
            }
        }
        Ok(WalkControl::Continue)
    })?;
    // The rules as written are for the same IN lists, unless a rewrite of
    // the binder changed them, as the expression of a generated column does.
    let mut in_list_count = 0;
    walk_expr(expr, &mut |node: &Expr| -> Result<WalkControl> {
        in_list_count += usize::from(matches!(node, Expr::InList { .. }));
        Ok(WalkControl::Continue)
    })?;
    let mut written_rules = in_list_rules
        .filter(|rules| rules.len() == in_list_count)
        .map(|rules| rules.iter().copied());
    // A second pass, so that no sign above merges with the plus that the
    // IN rule puts over the value.
    walk_expr_mut(expr, &mut |node: &mut Expr| -> Result<WalkControl> {
        let Expr::InList { lhs, not, rhs } = node else {
            return Ok(WalkControl::Continue);
        };
        let is_equality = match &mut written_rules {
            Some(rules) => rules.next().expect("there is one rule for each IN list"),
            None => in_list_is_equality(lhs, rhs, resolver)?,
        };
        if !is_equality {
            return Ok(WalkControl::Continue);
        }
        let not = *not;
        let lhs = std::mem::replace(lhs, Box::new(Expr::Literal(ast::Literal::Null)));
        let value = rhs.pop().expect("the list has one value");
        let test = Expr::Binary(
            lhs,
            ast::Operator::Equals,
            Box::new(Expr::Unary(ast::UnaryOperator::Positive, value)),
        );
        *node = if not {
            Expr::Unary(ast::UnaryOperator::Not, Box::new(test))
        } else {
            test
        };
        Ok(WalkControl::Continue)
    })?;
    Ok(())
}

/// For each IN list of `expr`, an expression as written, in the order of the
/// walk of [as_sqlite_parse_tree], whether the IN rule of SQLite's parser
/// builds it as an equality. The rule cannot be decided on the bound
/// expression: the binder makes a name in double quotes that names no column
/// a string, but the parser takes `"x"` for a name, which is no constant. So
/// `b IN ("x")` stays an IN list. An AND that the parser builds as the
/// integer 0 has no IN list for that walk, see [and_is_zero_for_parser].
fn in_list_rules(expr: &ast::Expr, resolver: &Resolver) -> Result<Vec<bool>> {
    let mut rules = Vec::new();
    walk_expr(expr, &mut |node: &Expr| -> Result<WalkControl> {
        if let Expr::Binary(lhs, ast::Operator::And, rhs) = node {
            if and_is_zero_for_parser(lhs, rhs, resolver.facts()) {
                return Ok(WalkControl::SkipChildren);
            }
        }
        if let Expr::InList {
            lhs,
            not: _not,
            rhs,
        } = node
        {
            rules.push(in_list_is_equality(lhs, rhs, resolver)?);
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(rules)
}

/// Whether the IN rule of parse.y builds `lhs IN (rhs)` as `lhs = +rhs`:
/// `rhs` is one value that the parser takes for a constant, and `lhs` is
/// not a row value.
fn in_list_is_equality(lhs: &Expr, rhs: &[Box<Expr>], resolver: &Resolver) -> Result<bool> {
    let lhs_is_row_value = matches!(
        crate::translate::expr::unwrap_parens(lhs)?,
        Expr::Parenthesized(values) if values.len() > 1
    );
    Ok(rhs.len() == 1 && !lhs_is_row_value && is_constant_for_sqlite_parser(&rhs[0], resolver)?)
}

/// Whether SQLite's parser takes `expr` for a constant in the IN rule of
/// parse.y (sqlite3ExprIsConstant): it names no column, has no subquery, and
/// calls only constant scalar functions, as exprNodeIsConstantFunction
/// decides: functions that give one value in the statement
/// ([crate::function::Func::is_constant_in_statement]). The parser builds
/// an AND before the IN rule reads it, so an AND that it builds as the
/// integer 0 is a constant, also when it names a column, see
/// [and_is_zero_for_parser].
fn is_constant_for_sqlite_parser(expr: &ast::Expr, resolver: &Resolver) -> Result<bool> {
    let mut constant = true;
    walk_expr(expr, &mut |node: &Expr| -> Result<WalkControl> {
        if let Expr::Binary(lhs, ast::Operator::And, rhs) = node {
            if and_is_zero_for_parser(lhs, rhs, resolver.facts()) {
                return Ok(WalkControl::SkipChildren);
            }
        }
        let node_is_constant = match node {
            Expr::FunctionCall {
                name,
                distinctness: _distinctness,
                args,
                order_by: _order_by,
                within_group: _within_group,
                filter_over,
                schema_expr: _schema_expr,
            } => {
                filter_over.filter_clause.is_none()
                    && filter_over.over_clause.is_none()
                    && resolver
                        .resolve_function(name.as_str(), args.len())
                        .ok()
                        .flatten()
                        .is_some_and(|func| {
                            !func.is_aggregate()
                                && !matches!(func, crate::function::Func::Window(_))
                                && func.is_constant_in_statement()
                        })
            }
            Expr::Literal(_)
            | Expr::Parameter(_)
            | Expr::Unary(..)
            | Expr::Binary(..)
            | Expr::Cast { .. }
            | Expr::Collate(..)
            | Expr::Parenthesized(_)
            | Expr::Case { .. }
            | Expr::Between { .. }
            | Expr::IsNull(_)
            | Expr::NotNull(_)
            | Expr::Like { .. }
            | Expr::InList { .. } => true,
            _ => false,
        };
        if node_is_constant {
            Ok(WalkControl::Continue)
        } else {
            constant = false;
            Ok(WalkControl::SkipChildren)
        }
    })?;
    Ok(constant)
}

/// Takes the operand out of `expr` when `expr` is a unary plus, in any
/// number of parentheses, for which SQLite's parser keeps no node.
fn take_unary_plus_operand(expr: &mut ast::Expr) -> Option<Box<ast::Expr>> {
    match expr {
        ast::Expr::Parenthesized(exprs) if exprs.len() == 1 => {
            take_unary_plus_operand(&mut exprs[0])
        }
        ast::Expr::Unary(ast::UnaryOperator::Positive, operand) => Some(std::mem::replace(
            operand,
            Box::new(ast::Expr::Literal(ast::Literal::Null)),
        )),
        _ => None,
    }
}

/// The column position of an ORDER BY or GROUP BY term, read as SQLite's
/// sqlite3ExprIsInteger reads it: an integer literal that fits in 32 bits,
/// under any number of unary plus and minus signs, such as `+2` or `-(-2)`.
/// The literal can be hexadecimal or have digit separators, such as `0x2`.
/// SQLite keeps no node for parentheses, so they do not change the result.
/// An AND that the parser of the dialect with the facts `facts` builds as the
/// integer 0 is the position 0, see [and_is_zero_for_parser].
fn column_position(term: &ast::Expr, facts: &DialectFacts) -> Option<i64> {
    match term {
        ast::Expr::Parenthesized(exprs) if exprs.len() == 1 => column_position(&exprs[0], facts),
        ast::Expr::Unary(ast::UnaryOperator::Positive, operand) => column_position(operand, facts),
        ast::Expr::Unary(ast::UnaryOperator::Negative, operand) => {
            column_position(operand, facts).map(|position| -position)
        }
        ast::Expr::Literal(ast::Literal::Numeric(text)) => int32_literal(text).map(i64::from),
        ast::Expr::Binary(lhs, ast::Operator::And, rhs)
            if and_is_zero_for_parser(lhs, rhs, facts) =>
        {
            Some(0)
        }
        _ => None,
    }
}

/// Whether the parser of the dialect with the facts `facts` builds
/// `lhs AND rhs` as the integer 0. SQLite's parser does so when
/// [and_is_zero_for_sqlite_parser] says so, and PostgreSQL's parser keeps
/// the AND (see [crate::dialect::QueryFacts::and_with_false_operand_is_zero]).
fn and_is_zero_for_parser(lhs: &ast::Expr, rhs: &ast::Expr, facts: &DialectFacts) -> bool {
    facts.queries.and_with_false_operand_is_zero && and_is_zero_for_sqlite_parser(lhs, rhs)
}

/// Whether SQLite's parser builds `lhs AND rhs` as the integer 0, as
/// sqlite3ExprAnd does: an operand is false for the parser (EP_IsFalse), and
/// no operand calls a function (EP_HasFunc), see [sqlite_parser_flags]. So
/// `a AND 0` and `a AND (b IN ())` are 0, but `abs(a) AND 0`, `a AND
/// (abs(b) IN ())` and `a AND false` are not.
fn and_is_zero_for_sqlite_parser(lhs: &ast::Expr, rhs: &ast::Expr) -> bool {
    and_flags(sqlite_parser_flags(lhs), sqlite_parser_flags(rhs)).is_false
}

/// Two flags that SQLite's parser gives an expression, see
/// [sqlite_parser_flags].
#[derive(Clone, Copy)]
struct SqliteParserFlags {
    /// EP_IsFalse: the expression is false for the parser.
    is_false: bool,
    /// EP_HasFunc: the expression calls a function.
    calls_function: bool,
}

/// The flags EP_IsFalse and EP_HasFunc that SQLite's parser gives `expr`,
/// found in one walk from the leaves up, so that an AND does not walk its
/// operands again for each AND around it.
///
/// EP_IsFalse marks an integer literal of value 0 that fits in 32 bits, such
/// as `0` or `0x0` (sqlite3ExprAlloc), the FALSE of `x IN ()`, and an AND
/// that the parser builds as the integer 0 (sqlite3ExprAnd). A literal with a
/// digit separator, such as `0_0`, does not get the flag
/// (sqlite3DequoteNumber), nor does a sign, as in `-0`, nor the word
/// `false`, which is a name until the binder reads it. When SQLite keeps the
/// `x` of `x IN ()`, it builds `false AND x`, which does not get the flag.
///
/// EP_HasFunc marks an expression that calls a function, see
/// [ast::Expr::calls_function_for_sqlite_parser]. An AND, also in
/// parentheses, gets both flags from the flags of its operands here, as
/// sqlite3ExprAnd gives them.
fn sqlite_parser_flags(expr: &ast::Expr) -> SqliteParserFlags {
    match expr {
        ast::Expr::Parenthesized(exprs) if exprs.len() == 1 => sqlite_parser_flags(&exprs[0]),
        ast::Expr::Literal(ast::Literal::Numeric(text)) => SqliteParserFlags {
            is_false: text.starts_with(|c: char| c.is_ascii_digit())
                && !text.contains('_')
                && int32_literal(text) == Some(0),
            calls_function: false,
        },
        ast::Expr::Literal(ast::Literal::False(spelling)) if !spelling.sqlite_keeps_operand() => {
            SqliteParserFlags {
                is_false: spelling.is_of_empty_in_list(),
                calls_function: false,
            }
        }
        ast::Expr::Binary(lhs, ast::Operator::And, rhs) => {
            and_flags(sqlite_parser_flags(lhs), sqlite_parser_flags(rhs))
        }
        _ => SqliteParserFlags {
            is_false: false,
            calls_function: expr.calls_function_for_sqlite_parser(),
        },
    }
}

/// The flags that SQLite's parser gives `lhs AND rhs`, from the flags of its
/// operands: the integer 0 when an operand is false and no operand calls a
/// function (sqlite3ExprAnd), else an AND that takes the EP_HasFunc of its
/// operands.
fn and_flags(lhs: SqliteParserFlags, rhs: SqliteParserFlags) -> SqliteParserFlags {
    let calls_function = lhs.calls_function || rhs.calls_function;
    SqliteParserFlags {
        is_false: (lhs.is_false || rhs.is_false) && !calls_function,
        calls_function,
    }
}

/// The value of the numeric literal `text` when it is an integer that
/// sqlite3GetInt32 reads: one that fits in 32 bits. It can be hexadecimal or
/// have digit separators, such as `0x2` or `0_2`.
fn int32_literal(text: &str) -> Option<i32> {
    let value = crate::util::parse_numeric_literal(text).ok()?.as_int()?;
    // A hexadecimal literal of 2^63 or more has a negative value, but
    // sqlite3GetInt32 takes no hexadecimal literal of 2^31 or more. Only a
    // literal with a sign has a negative value otherwise.
    if value < 0 && !text.starts_with('-') {
        return None;
    }
    i32::try_from(value).ok()
}

/// The index of the result column that the column position `position` of
/// `term` names, when the SELECT has `columns` result columns. A position
/// out of range is an error that names `term`.
fn position_index(
    position: i64,
    columns: usize,
    term: ClauseTerm,
    dialect: &dyn crate::Dialect,
) -> Result<usize> {
    if position <= 0 || position as usize > columns {
        return Err(dialect.refusal_error(Refusal::PositionNotInSelectList {
            clause: term.clause,
            position,
            columns,
            term: term.number,
        }));
    }
    Ok(position as usize - 1)
}

/// The index of the first SELECT's result column that the ORDER BY term names.
/// The term must name exactly one column. None when the term is a cast of such a column,
/// which the rule of the SQLite dialect decides.
fn compound_order_by_first_arm_name(
    expr: &ast::Expr,
    first_arm: &SelectPlan,
    root: &BindScope,
    resolver: &Resolver,
) -> Result<Option<usize>> {
    let name = match result_columns_with_name(expr, first_arm, resolver) {
        Some((name, indexes)) => match indexes[..] {
            [index] => return Ok(Some(index)),
            [_, _, ..] => {
                crate::bail_error!(AmbiguousColumn, "ORDER BY \"{name}\" is ambiguous")
            }
            [] => Some(name),
        },
        None => None,
    };
    // FIXME(pg-typer-hooks): PostgreSQL takes a cast of a result column as that column when
    // the cast is to the type of the set operation's column, and refuses any other cast
    // with 0A000 (transformSetOperationStmt). Example: with `a` an int column,
    // `SELECT a FROM t UNION SELECT 1.5 ORDER BY a::numeric` sorts by `a`, and
    // `ORDER BY a::bigint` fails. That needs the type of the set operation's column, which
    // the typer of the statement will give. Until then a cast of a column of the first
    // SELECT follows the rule of the SQLite dialect.
    if let ast::Expr::Cast { expr: operand, .. } = expr {
        compound_order_by_first_arm_name(operand, first_arm, root, resolver)?;
        return Ok(None);
    }
    if name.is_none()
        && !matches!(
            expr,
            ast::Expr::Qualified(..) | ast::Expr::DoublyQualified(..)
        )
    {
        return Err(invalid_compound_order_by_term());
    }
    // PostgreSQL looks for any other name in the enclosing queries only, and refuses the
    // term when it finds a column there. Example: `ORDER BY t.a` in `SELECT a FROM t UNION
    // SELECT 9 ORDER BY t.a` fails with 42P01, because the tables of an arm are not
    // visible in the ORDER BY.
    let mut term = expr.clone();
    let mut enclosing_tables = TableReferences::new(
        Vec::new(),
        first_arm.table_references.outer_query_refs().to_vec(),
    );
    let term_scope = BindScope {
        completion: crate::translate::expr::FinishMode::Place(
            crate::dialect::ExprClauseKind::SortOrGroup,
        ),
        ..*root
    };
    match (
        bind_and_rewrite_expr(
            &mut term,
            Some(&mut enclosing_tables),
            &term_scope,
            resolver,
        ),
        name,
    ) {
        (Ok(()), _) => Err(invalid_compound_order_by_term()),
        (Err(crate::LimboError::UndefinedColumn(_)), Some(name)) => {
            crate::bail_error!(UndefinedColumn, "column \"{name}\" does not exist")
        }
        (Err(error), _) => Err(error),
    }
}

/// The error of PostgreSQL for an ORDER BY term of a set operation that is not a result column
/// of the first SELECT.
fn invalid_compound_order_by_term() -> crate::LimboError {
    crate::LimboError::NotSupported("invalid UNION/INTERSECT/EXCEPT ORDER BY clause".to_string())
}

/// The name that `expr` is, and the indexes of the result columns of `plan` that have this
/// name. `None` when `expr` is not a bare name.
fn result_columns_with_name(
    expr: &ast::Expr,
    plan: &SelectPlan,
    resolver: &Resolver,
) -> Option<(String, Vec<usize>)> {
    let name = normalize_ident(resolver.schema().ident_rules(), bare_name(expr)?.as_str());
    let indexes = plan
        .result_columns
        .iter()
        .enumerate()
        .filter(|(_, column)| column.name(&plan.table_references) == Some(name.as_str()))
        .map(|(index, _)| index)
        .collect();
    Some((name, indexes))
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
    let arm_columns: Vec<CompoundArmColumns> = plans
        .iter()
        .map(|plan| CompoundArmColumns::new(plan))
        .collect();
    order_by
        .iter()
        .enumerate()
        .map(|(index, term)| {
            let (column, collation) = resolve_compound_order_by_expr(
                &term.expr,
                plans,
                &arm_columns,
                root,
                resolver,
                index + 1,
            )?;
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

pub(super) fn resolve_recursive_cte_queue_order(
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

pub(super) fn emit_simple_count(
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
        Expr::Literal(ast::Literal::False(_)) => true,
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
