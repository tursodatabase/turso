//! Finds a column that a grouped query reads outside its aggregates and that GROUP BY does not
//! have, as PostgreSQL's check_ungrouped_columns (parse_agg.c). Such a column has no single value
//! in a group. Example: `b` in `SELECT a, b, count(*) FROM t GROUP BY a`.

use crate::ast::{self, Expr, TableInternalId};
use crate::dialect::UngroupedColumn;
use crate::schema::Table;
use crate::translate::expr::{walk_expr, WalkControl};
use crate::translate::plan::{Aggregate, JoinedTable, Plan, SelectPlan, TableReferences};
use crate::translate::plan_eq::{exprs_with_subqueries_match, BoundSubqueries};
use crate::translate::select::BoundSelectClauses;
use crate::translate::typing::aggregate_at_level_zero;
use crate::util::exprs_are_equivalent_as_written;
use crate::Result;

/// The parts of a bound query that decide which columns it can read after grouping.
pub(super) struct GroupedQuery<'a> {
    pub(super) tables: &'a TableReferences,
    pub(super) subqueries: BoundSubqueries<'a>,
    /// The aggregates that the query computes, also those that a subquery calls.
    pub(super) aggregates: &'a [Aggregate],
    /// The expressions of GROUP BY.
    pub(super) group_exprs: &'a [Box<Expr>],
}

impl GroupedQuery<'_> {
    /// Returns the first ungrouped column that `exprs` read. `exprs` are computed after grouping.
    pub(super) fn find_ungrouped_column<'e>(
        &self,
        exprs: impl IntoIterator<Item = &'e Expr>,
    ) -> Option<UngroupedColumn> {
        exprs
            .into_iter()
            .find_map(|expr| self.find_in_expr(expr, false))
    }

    /// `in_subquery` is whether a subquery of the grouped query has `expr`.
    fn find_in_expr(&self, expr: &Expr, in_subquery: bool) -> Option<UngroupedColumn> {
        let mut found = None;
        walk_expr(expr, &mut |node: &Expr| -> Result<WalkControl> {
            if found.is_some() {
                return Ok(WalkControl::SkipChildren);
            }
            // As in PostgreSQL, in a subquery only a column can match GROUP BY.
            if !in_subquery && self.is_grouped(node) {
                return Ok(WalkControl::SkipChildren);
            }
            match node {
                Expr::Column {
                    database: _database,
                    table,
                    column,
                    is_rowid_alias: _is_rowid_alias,
                } => found = self.check_column(node, *table, Some(*column), in_subquery),
                Expr::RowId {
                    database: _database,
                    table,
                } => found = self.check_column(node, *table, None, in_subquery),
                Expr::SubqueryResult {
                    subquery_id,
                    lhs: _lhs,
                    not_in: _not_in,
                    query_type: _query_type,
                } => found = self.find_in_plan(self.subqueries.plan(*subquery_id)),
                Expr::Typed(typed) => match &**typed {
                    ast::Typed::Aggregate {
                        within_group, args, ..
                    } if self.computes_aggregate(node) => {
                        // The direct arguments are computed one time for the group.
                        if *within_group {
                            found = args
                                .iter()
                                .find_map(|arg| self.find_in_expr(arg, in_subquery));
                        }
                        return Ok(WalkControl::SkipChildren);
                    }
                    ast::Typed::WholeRow { table, .. } => {
                        found = self.check_column(node, *table, None, in_subquery);
                        return Ok(WalkControl::SkipChildren);
                    }
                    _ => {}
                },
                _ => {}
            }
            Ok(WalkControl::Continue)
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
                        .find_map(|expr| self.find_in_expr(expr, true))
                }),
            Plan::RecursiveCte(cte) => self
                .find_in_plan(&cte.initial_query)
                .or_else(|| self.find_in_plan(&cte.recursive_query)),
            Plan::Delete(_) | Plan::Update(_) => unreachable!("a subquery is a SELECT"),
        }
    }

    /// Lists all fields of the query, so a new clause does not compile until someone decides here
    /// whether it can read a column.
    fn find_in_select(&self, select: &SelectPlan) -> Option<UngroupedColumn> {
        let SelectPlan {
            table_references,
            join_order: _,
            // [SelectPlan::written_result_columns] has them.
            result_columns: _,
            where_clause,
            group_by,
            order_by,
            // The aggregates and the window calls are in the clauses that call them.
            aggregates: _,
            limit,
            offset,
            contains_constant_false_condition: _,
            query_destination: _,
            distinctness: _,
            values,
            window: _,
            constant_frame_offsets: _,
            // The clauses read them.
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
                // [SelectPlan::distinct_on] has the keys.
                distinctness: _,
                order_by_errors: _,
                order_by_codegen_error: _,
                // FIXME(pg-window): this has only the windows that a call uses. PostgreSQL's
                // Query keeps the whole WINDOW clause, and its check reads all of it.
                windows,
                columns_never_evaluated: _,
                exists_query: _,
                // [SelectPlan::written_result_columns] has them.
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
            .find_map(|expr| self.find_in_expr(expr, true))
            .or_else(|| {
                table_references.joined_tables().iter().find_map(|table| {
                    let Table::FromClauseSubquery(subquery) = &table.table else {
                        return None;
                    };
                    self.find_in_plan(&subquery.plan)
                })
            })
    }

    /// Returns the column `node` when it is an ungrouped column of the grouped query. `column` is
    /// its position, or None for the row and the row ID.
    fn check_column(
        &self,
        node: &Expr,
        table: TableInternalId,
        column: Option<usize>,
        in_subquery: bool,
    ) -> Option<UngroupedColumn> {
        let table = self.tables.find_joined_table_by_internal_id(table)?;
        if self.is_grouped(node) || self.groups_by_primary_key(table) {
            return None;
        }
        let column = match (column, node) {
            (Some(column), _) => table
                .table
                .get_column_at(column)
                .expect("binding found the column in the table")
                .name
                .clone(),
            (None, Expr::RowId { .. }) => "ctid".to_string(),
            (None, _) => "*".to_string(),
        };
        Some(UngroupedColumn {
            table: table.identifier.to_string(),
            column,
            in_subquery,
        })
    }

    fn is_grouped(&self, expr: &Expr) -> bool {
        self.group_exprs
            .iter()
            .any(|group| exprs_with_subqueries_match(group, expr, &self.subqueries))
    }

    /// Whether the grouped query computes the aggregate `call`, and not a subquery that has it.
    fn computes_aggregate(&self, call: &Expr) -> bool {
        let call = aggregate_at_level_zero(call);
        self.aggregates.iter().any(|own| {
            exprs_are_equivalent_as_written(&aggregate_at_level_zero(&own.original_expr), &call)
        })
    }

    /// Whether GROUP BY has each primary key column of `table`, so that a group has one row of it.
    /// Example: `SELECT id, name FROM t GROUP BY id`. Same rule as PostgreSQL's
    /// check_functional_grouping.
    fn groups_by_primary_key(&self, table: &JoinedTable) -> bool {
        let key: Vec<usize> = match &table.table {
            Table::BTree(btree) => btree
                .primary_key_columns
                .iter()
                .filter_map(|(name, _)| table.table.get_column_by_name(name))
                .map(|(position, _)| position)
                .collect(),
            // Example: `SELECT nspname, count(*) FROM pg_namespace GROUP BY oid`.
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
