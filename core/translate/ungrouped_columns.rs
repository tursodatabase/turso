//! Finds a column that a grouped query reads outside an aggregate and outside GROUP BY.
//! PostgreSQL refuses such a query: `SELECT a, b FROM t GROUP BY a` fails, because a group
//! can have several values of `b`.

use crate::ast;
use crate::schema::Table;
use crate::translate::emitter::Resolver;
use crate::translate::expr::{walk_expr, walk_expr_mut, WalkControl};
use crate::translate::plan::{Operation, Plan, SelectPlan, SubqueryState};
use crate::translate::select::{aggregate_call_name, BoundSelectClauses};
use crate::util::exprs_are_equivalent_as_written;
use crate::Result;

/// Returns the first column that a grouped query reads outside an aggregate and GROUP BY.
/// Only typed dialects call it, because the walk compares typed nodes.
#[expect(clippy::too_many_arguments)]
pub(super) fn first_ungrouped_column<'a>(
    plan: &'a SelectPlan,
    group_by: Option<&ast::GroupBy>,
    having: Option<&[ast::Expr]>,
    key: &[(Box<ast::Expr>, ast::SortOrder, Option<ast::NullsOrder>)],
    distinctness: Option<&ast::SelectDistinctness>,
    windows: &[crate::translate::plan::Window],
    subqueries_of_group_by: &[(ast::TableInternalId, ast::TableInternalId)],
    resolver: &Resolver,
) -> Result<Option<crate::dialect::UngroupedColumn<'a>>> {
    // Gives a subquery the id of the GROUP BY subquery that is written the same, so that the
    // two are equal expressions.
    let with_group_by_subqueries = |expr: &ast::Expr| -> Result<ast::Expr> {
        let mut expr = expr.clone();
        walk_expr_mut(&mut expr, &mut |e: &mut ast::Expr| -> Result<WalkControl> {
            if let ast::Expr::SubqueryResult { subquery_id, .. } = e {
                if let Some((_, grouped)) = subqueries_of_group_by
                    .iter()
                    .find(|(id, _)| id == subquery_id)
                {
                    *subquery_id = *grouped;
                }
            }
            Ok(WalkControl::Continue)
        })?;
        Ok(expr)
    };
    let group_exprs = group_by
        .into_iter()
        .flat_map(|group_by| &group_by.exprs)
        .map(|expr| with_group_by_subqueries(expr))
        .collect::<Result<Vec<_>>>()?;
    let query = GroupingQuery {
        plan,
        subqueries_of_group_by: subquery_ids(&group_exprs)?,
        group_exprs,
        resolver,
    };
    let distinct_on = match distinctness {
        Some(ast::SelectDistinctness::DistinctOn(exprs)) => exprs.as_slice(),
        _ => &[],
    };
    // PostgreSQL checks the select list, then the clauses that add hidden columns to it, then
    // HAVING. The error names the first ungrouped column in this order.
    let clauses = key
        .iter()
        .map(|(expr, _, _)| &**expr)
        .chain(distinct_on.iter().map(|expr| &**expr))
        .chain(windows.iter().flat_map(|window| {
            window
                .partition_by
                .iter()
                .chain(window.order_by.iter().map(|(expr, _, _)| expr))
        }))
        .chain(having.into_iter().flatten());
    for column in &plan.result_columns {
        // The typer finished the GROUP BY expressions as sort keys. Finish the result columns
        // the same way, so that both sides have the same collation.
        let mut expr = with_group_by_subqueries(&column.expr)?;
        resolver.typing.finish(
            &mut expr,
            crate::dialect::ExprClauseKind::SortOrGroup,
            Some(&plan.table_references),
        )?;
        let first = query.first_ungrouped_column_of_clause(&expr)?;
        if first.is_some() {
            return Ok(first);
        }
    }
    for expr in clauses {
        let first = query.first_ungrouped_column_of_clause(&with_group_by_subqueries(expr)?)?;
        if first.is_some() {
            return Ok(first);
        }
    }
    Ok(None)
}

/// A grouped query, for [first_ungrouped_column].
struct GroupingQuery<'a, 'q> {
    plan: &'a SelectPlan,
    group_exprs: Vec<ast::Expr>,
    /// The subqueries in `group_exprs`.
    subqueries_of_group_by: Vec<ast::TableInternalId>,
    resolver: &'q Resolver<'q>,
}

impl<'a> GroupingQuery<'a, '_> {
    /// The first ungrouped column that `expr`, a result column or a term of a clause, reads.
    fn first_ungrouped_column_of_clause(
        &self,
        expr: &ast::Expr,
    ) -> Result<Option<crate::dialect::UngroupedColumn<'a>>> {
        let first = self.first_ungrouped_column(expr)?;
        // FIXME(pg-query-tree-equal): PostgreSQL compares two subqueries after it binds their
        // names, so `(SELECT (SELECT b))` equals `(SELECT (SELECT t.b))`. We compare only the
        // select list and WHERE that way, and not the subqueries in them. An equality of bound
        // plans would replace this refusal.
        if first.is_some()
            && !self.subqueries_of_group_by.is_empty()
            && subquery_ids(std::slice::from_ref(expr))?
                .iter()
                .any(|id| !self.subqueries_of_group_by.contains(id))
        {
            return Err(crate::LimboError::NotSupported(
                "a grouped query whose GROUP BY has a subquery that is not written the same as a \
                 subquery outside GROUP BY is not supported"
                    .to_string(),
            ));
        }
        Ok(first)
    }

    /// The first ungrouped column that `expr` reads.
    fn first_ungrouped_column(
        &self,
        expr: &ast::Expr,
    ) -> Result<Option<crate::dialect::UngroupedColumn<'a>>> {
        let mut first = None;
        walk_expr(expr, &mut |e: &ast::Expr| -> Result<WalkControl> {
            if first.is_some()
                || self
                    .group_exprs
                    .iter()
                    .any(|group_expr| exprs_are_equivalent_as_written(group_expr, e))
                || aggregate_call_name(e, self.resolver).is_some()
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
                    // PostgreSQL reads the left side before the subquery.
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

    /// Returns the first ungrouped column that subquery `id` reads outside the grouped
    /// query's aggregates. Example: `SELECT (SELECT t.b) FROM t GROUP BY a` returns `t.b`.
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
        // The binder marks each outer column that a subquery reads. Each mark of an
        // ungrouped column must be a read that the walk found inside an aggregate.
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
            // FIXME(pg-query-tree-walker): SubqueryColumnWalk names plan places one by one.
            // A walker over every expression of a plan would replace this refusal.
            return Err(crate::LimboError::NotSupported(
                "a subquery that reads an ungrouped column of an outer query in a place that the \
                 check of GROUP BY does not read is not supported"
                    .to_string(),
            ));
        }
        Ok(None)
    }

    /// Returns `table.column` when `table` is a table of the grouped query, and GROUP BY names
    /// neither the column nor the whole primary key of the table. A group of a primary key has
    /// one row of the table, so `SELECT v FROM t GROUP BY id` reads one value of `v`.
    fn ungrouped(
        &self,
        table: ast::TableInternalId,
        column: usize,
        from_outer_query: bool,
    ) -> Option<crate::dialect::UngroupedColumn<'a>> {
        let joined = self
            .plan
            .table_references
            .find_joined_table_by_internal_id(table)?;
        let is_grouped = |column| {
            self.group_exprs.iter().any(|expr| {
                matches!(expr, ast::Expr::Column { table: t, column: c, .. } if *t == table && *c == column)
            })
        };
        let primary_key = match &joined.table {
            Table::BTree(_) | Table::Virtual(_) => joined
                .table
                .columns()
                .iter()
                .enumerate()
                .filter(|(_, column)| column.primary_key())
                .map(|(index, _)| index)
                .collect(),
            Table::FromClauseSubquery(_) | Table::RecursiveCteInput(_) => Vec::new(),
        };
        if is_grouped(column)
            || (!primary_key.is_empty() && primary_key.into_iter().all(is_grouped))
        {
            return None;
        }
        Some(crate::dialect::UngroupedColumn {
            table: &joined.identifier,
            column: joined
                .table
                .get_column_at(column)
                .map(|column| column.name.as_str())
                .expect("a bound column is a column of its table"),
            from_outer_query,
        })
    }
}

/// The ids of the subqueries in `exprs`, without the subqueries inside them.
fn subquery_ids(exprs: &[ast::Expr]) -> Result<Vec<ast::TableInternalId>> {
    let mut ids = Vec::new();
    for expr in exprs {
        walk_expr(expr, &mut |e: &ast::Expr| -> Result<WalkControl> {
            if let ast::Expr::SubqueryResult { subquery_id, .. } = e {
                ids.push(*subquery_id);
            }
            Ok(WalkControl::Continue)
        })?;
    }
    Ok(ids)
}

/// Finds the grouped query's ungrouped columns that a subquery reads. Only an aggregate
/// of the grouped query hides a column, and only plain GROUP BY columns are grouped.
/// Example: `SELECT (SELECT max(t.b)) FROM t GROUP BY a` passes, because max belongs to
/// the outer query. `SELECT (SELECT max(t.b + u.x) FROM u) FROM t GROUP BY a` fails.
struct SubqueryColumnWalk<'q, 'a, 'p> {
    query: &'q GroupingQuery<'a, 'q>,
    /// The queries around the walk's position, nearest last.
    enclosing: Vec<&'p SelectPlan>,
    /// The grouped query's columns found inside one of its aggregates.
    in_aggregates: Vec<(ast::TableInternalId, usize)>,
    /// The first ungrouped column found outside an aggregate.
    first: Option<crate::dialect::UngroupedColumn<'a>>,
    /// False when the walk met a subquery whose plan it cannot read.
    is_complete: bool,
}

impl<'p> SubqueryColumnWalk<'_, '_, 'p> {
    /// Walks subquery `id` and returns its plan.
    fn subquery(&mut self, id: ast::TableInternalId) -> Result<Option<&'p Plan>> {
        let Some(plan) = self.subquery_plan(id) else {
            self.is_complete = false;
            return Ok(None);
        };
        self.plan(plan)?;
        Ok(Some(plan))
    }

    /// The plan of subquery `id`, when it is bound and not planned yet.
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

    /// Walks `plan`, and each arm of a set operation.
    fn plan(&mut self, plan: &'p Plan) -> Result<()> {
        match plan {
            Plan::Select(select) => self.select(select),
            Plan::CompoundSelect {
                left,
                right_most,
                limit,
                offset,
                // Each key is a result column number, so it reads no column.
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
        let SelectPlan {
            table_references,
            result_columns,
            where_clause,
            group_by,
            order_by,
            limit,
            offset,
            values,
            bound_clauses,
            // Each aggregate is also in the clause that calls it.
            aggregates: _aggregates,
            // Read through the Expr::SubqueryResult of each clause.
            non_from_clause_subqueries: _non_from_clause_subqueries,
            // `bound_clauses` has these two until the query is planned.
            distinctness: _distinctness,
            window: _window,
            // The rest has no expression that the statement writes.
            join_order: _join_order,
            contains_constant_false_condition: _contains_constant_false_condition,
            query_destination: _query_destination,
            input_cardinality_hint: _input_cardinality_hint,
            estimated_output_rows: _estimated_output_rows,
            estimated_cost: _estimated_cost,
            simple_aggregate: _simple_aggregate,
            codegen_error: _codegen_error,
        } = select;
        let (distinctness, windows, columns_as_written) = match bound_clauses.as_deref() {
            Some(BoundSelectClauses {
                distinctness,
                windows,
                columns_as_written,
                sequence: _sequence,
                remaining_query_depth: _remaining_query_depth,
                order_by_errors: _order_by_errors,
                order_by_codegen_error: _order_by_codegen_error,
                aggregates_before_order_by: _aggregates_before_order_by,
                columns_never_evaluated: _columns_never_evaluated,
                exists_query: _exists_query,
            }) => (
                distinctness.as_ref(),
                windows.as_slice(),
                columns_as_written.as_slice(),
            ),
            None => (None, &[][..], &[][..]),
        };
        // How many levels out the grouped query is. As in PostgreSQL, an aggregate belongs
        // to the nearest query whose column it reads.
        let level = table_references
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
        let distinct_on = match distinctness {
            Some(ast::SelectDistinctness::DistinctOn(exprs)) => exprs.as_slice(),
            _ => &[],
        };
        let group_by = group_by.as_deref();
        let exprs = columns_as_written
            .iter()
            .chain(result_columns.iter().map(|column| &column.expr))
            .chain(order_by.iter().map(|(expr, _, _)| &**expr))
            .chain(group_by.into_iter().flat_map(|group_by| &group_by.exprs))
            .chain(distinct_on.iter().map(|expr| &**expr))
            .chain(windows.iter().flat_map(|window| {
                window
                    .partition_by
                    .iter()
                    .chain(window.order_by.iter().map(|(expr, _, _)| expr))
            }))
            .chain(where_clause.iter().map(|term| &term.expr))
            .chain(
                group_by
                    .into_iter()
                    .flat_map(|group_by| group_by.having.iter().flatten()),
            )
            .chain(offset.as_deref())
            .chain(limit.as_deref())
            .chain(values.iter().flatten().map(|expr| &**expr));
        for expr in exprs {
            self.expr(expr, level)?;
        }
        for table in table_references.joined_tables() {
            if let Table::FromClauseSubquery(subquery) = &table.table {
                self.plan(&subquery.plan)?;
            }
            // The arguments of a function in FROM, such as `generate_series(1, t.b)`.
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

    /// Walks `expr`. The grouped query is `level` queries out.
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
                    // The left side first, as in PostgreSQL.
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

    /// Records the columns that an aggregate of the grouped query reads, also through
    /// a subquery in the call.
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
