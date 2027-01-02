//! Finds an ungrouped column: a column that a grouped query reads outside an aggregate, and that is
//! not in GROUP BY. Example: `b` in `SELECT a, b, count(*) FROM t GROUP BY a`. Same job as
//! PostgreSQL's check_ungrouped_columns (parse_agg.c).

use crate::ast::{self, Expr, TableInternalId};
use crate::dialect::{UngroupedColumn, UngroupedColumnPlace as Place};
use crate::schema::Table;
use crate::translate::expr::{walk_expr, WalkControl};
use crate::translate::plan::{Aggregate, JoinedTable, Plan, SelectPlan, TableReferences};
use crate::translate::plan_eq::{exprs_with_subqueries_match, table_id_of_node, BoundSubqueries};
use crate::translate::select::BoundSelectClauses;
use crate::translate::typing::aggregate_at_level_zero;
use crate::util::exprs_are_equivalent_as_written;
use crate::Result;

/// The parts of a grouped query that are needed to find an ungrouped column.
pub(super) struct GroupedQuery<'a> {
    pub(super) tables: &'a TableReferences,
    pub(super) subqueries: BoundSubqueries<'a>,
    /// The aggregates that the query computes. Some of their calls can be in a subquery.
    pub(super) aggregates: &'a [Aggregate],
    /// The expressions of GROUP BY.
    pub(super) group_exprs: &'a [Box<Expr>],
}

impl GroupedQuery<'_> {
    /// Returns the first ungrouped column in `exprs`, which the query computes after grouping.
    pub(super) fn find_ungrouped_column<'e>(
        &self,
        exprs: impl IntoIterator<Item = &'e Expr>,
    ) -> Option<UngroupedColumn> {
        exprs
            .into_iter()
            .find_map(|expr| self.find_in_expr(expr, Place::Clause))
    }

    /// `place` says where the grouped query reads `expr`.
    fn find_in_expr(&self, expr: &Expr, place: Place) -> Option<UngroupedColumn> {
        let mut found = None;
        walk_expr(expr, &mut |node: &Expr| -> Result<WalkControl> {
            if found.is_some() {
                return Ok(WalkControl::SkipChildren);
            }
            // As in PostgreSQL, only a column matches GROUP BY inside a subquery. Example: with
            // `GROUP BY a + 1`, `(SELECT t.a + 1)` is an error.
            if place != Place::Subquery && self.is_grouped(node) {
                return Ok(WalkControl::SkipChildren);
            }
            if let Expr::Typed(typed) = node {
                if let ast::Typed::Aggregate {
                    within_group, args, ..
                } = &**typed
                {
                    if self.computes_aggregate(node) {
                        // The direct arguments of an ordered-set aggregate are computed once for
                        // each group, so they cannot read an ungrouped column.
                        if *within_group {
                            let place = match place {
                                Place::Clause => Place::DirectArgument,
                                Place::DirectArgument | Place::Subquery => place,
                            };
                            found = args.iter().find_map(|arg| self.find_in_expr(arg, place));
                        }
                        return Ok(WalkControl::SkipChildren);
                    }
                }
            }
            let Some(id) = table_id_of_node(node) else {
                return Ok(WalkControl::Continue);
            };
            if matches!(node, Expr::SubqueryResult { .. }) {
                found = self.find_in_plan(self.subqueries.plan(id));
                return Ok(WalkControl::Continue);
            }
            found = self.check_column(node, id, place);
            Ok(WalkControl::SkipChildren)
        })
        .expect("the visitor does not fail");
        found
    }

    fn find_in_plan(&self, plan: &Plan) -> Option<UngroupedColumn> {
        match plan {
            Plan::Select(select) => self.find_in_select(select),
            Plan::CompoundSelect {
                left,
                right_most,
                limit,
                offset,
                order_by: _,
            } => left
                .iter()
                .map(|(select, _)| select)
                .chain(std::iter::once(&**right_most))
                .find_map(|select| self.find_in_select(select))
                .or_else(|| {
                    limit
                        .iter()
                        .chain(offset)
                        .find_map(|expr| self.find_in_expr(expr, Place::Subquery))
                }),
            Plan::RecursiveCte(cte) => self
                .find_in_plan(&cte.initial_query)
                .or_else(|| self.find_in_plan(&cte.recursive_query)),
            Plan::Delete(_) | Plan::Update(_) => unreachable!("a subquery is a SELECT"),
        }
    }

    /// Lists all fields of the plan, without `..`. So if you add a field, this does not compile
    /// until you decide whether it can read a column.
    fn find_in_select(&self, select: &SelectPlan) -> Option<UngroupedColumn> {
        let SelectPlan {
            table_references,
            join_order: _,
            // Checked below, through [SelectPlan::written_result_columns].
            result_columns: _,
            where_clause,
            group_by,
            order_by,
            // The clauses that call the aggregates and window functions are checked.
            aggregates: _,
            limit,
            offset,
            contains_constant_false_condition: _,
            query_destination: _,
            distinctness: _,
            values,
            window: _,
            constant_frame_offsets: _,
            // Checked where an expression reads them.
            non_from_clause_subqueries: _,
            input_cardinality_hint: _,
            estimated_output_rows: _,
            estimated_cost: _,
            simple_aggregate: _,
            codegen_error: _,
            bound_clauses,
        } = select;
        let windows = bound_clauses.as_deref().map(|clauses| {
            let BoundSelectClauses {
                sequence: _,
                remaining_query_depth: _,
                // Checked below, through [SelectPlan::distinct_on].
                distinctness: _,
                order_by_errors: _,
                order_by_codegen_error: _,
                // FIXME(pg-window): `windows` does not have an unused window, so `SELECT (SELECT 1
                // WINDOW w AS (ORDER BY v.a)), count(*) FROM u v` works here. It is an error in
                // PostgreSQL, which keeps the whole WINDOW clause.
                windows,
                columns_never_evaluated: _,
                exists_query: _,
                // Checked below, through [SelectPlan::written_result_columns].
                unevaluated_columns: _,
            } = clauses;
            windows
        });
        let group_by = group_by.as_deref();
        let mut exprs = select
            .written_result_columns()
            .iter()
            .map(|column| &column.expr)
            .chain(values.iter().flatten().map(|value| &**value))
            .chain(where_clause.iter().map(|term| &term.expr))
            .chain(group_by.into_iter().flat_map(|group_by| {
                group_by
                    .exprs
                    .iter()
                    .chain(group_by.having.iter().flatten())
            }))
            .chain(order_by.iter().map(|(expr, _, _)| &**expr))
            .chain(select.distinct_on().iter().map(|expr| &**expr))
            .chain(
                windows
                    .into_iter()
                    .flatten()
                    .flat_map(|window| window.exprs()),
            )
            .chain(
                table_references
                    .joined_tables()
                    .iter()
                    .flat_map(|table| table.bound_function_arguments()),
            )
            .chain(limit.as_deref())
            .chain(offset.as_deref());
        exprs
            .find_map(|expr| self.find_in_expr(expr, Place::Subquery))
            .or_else(|| {
                table_references.joined_tables().iter().find_map(|table| {
                    let Table::FromClauseSubquery(subquery) = &table.table else {
                        return None;
                    };
                    self.find_in_plan(&subquery.plan)
                })
            })
    }

    /// If `node` is an ungrouped column of the grouped query, returns it. `table` is the table that
    /// `node` reads.
    fn check_column(
        &self,
        node: &Expr,
        table: TableInternalId,
        place: Place,
    ) -> Option<UngroupedColumn> {
        let table = self.tables.find_joined_table_by_internal_id(table)?;
        if self.is_grouped(node) || self.groups_by_primary_key(table) {
            return None;
        }
        let column = match node {
            Expr::Column {
                database: _database,
                table: _table,
                column,
                is_rowid_alias: _is_rowid_alias,
            } => table
                .table
                .get_column_at(*column)
                .expect("binding found the column in the table")
                .name
                .clone(),
            Expr::RowId {
                database: _database,
                table: _table,
            } => "ctid".to_string(),
            _ => "*".to_string(),
        };
        Some(UngroupedColumn {
            table: table.identifier.to_string(),
            column,
            place,
        })
    }

    fn is_grouped(&self, expr: &Expr) -> bool {
        self.group_exprs
            .iter()
            .any(|group| exprs_with_subqueries_match(group, expr, &self.subqueries))
    }

    /// Whether the grouped query computes the aggregate `call`. If not, a subquery computes it.
    fn computes_aggregate(&self, call: &Expr) -> bool {
        let call = aggregate_at_level_zero(call);
        self.aggregates.iter().any(|own| {
            exprs_are_equivalent_as_written(&aggregate_at_level_zero(&own.original_expr), &call)
        })
    }

    /// Whether the whole primary key of `table` is in GROUP BY. Then each group has one row of
    /// `table`, so the query can read all its columns. Example: `SELECT id, name FROM t GROUP BY
    /// id`. Same rule as PostgreSQL's check_functional_grouping.
    fn groups_by_primary_key(&self, table: &JoinedTable) -> bool {
        let key: Vec<usize> = match &table.table {
            Table::BTree(btree) => btree
                .primary_key_columns
                .iter()
                .filter_map(|(name, _)| table.table.get_column_by_name(name))
                .map(|(position, _)| position)
                .collect(),
            // A catalog has a primary key too, so this is valid:
            // `SELECT nspname, count(*) FROM pg_namespace GROUP BY oid`.
            Table::Virtual(catalog) => (0..catalog.columns.len())
                .filter(|&position| catalog.columns[position].primary_key())
                .collect(),
            _ => Vec::new(),
        };
        !key.is_empty()
            && key.iter().all(|position| {
                self.group_exprs.iter().any(|group| {
                    matches!(&**group, Expr::Column { table: read, column, .. }
                        if *read == table.internal_id && column == position)
                })
            })
    }
}
