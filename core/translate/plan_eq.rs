//! Checks whether two bound subqueries are equal, as PostgreSQL's equal() does for two Query trees.
//!
//! Example: `SELECT (SELECT max(u.a) FROM u) FROM t GROUP BY (SELECT max(u.a) FROM u)` is valid,
//! because the two subqueries are equal. Their table IDs differ, so the IDs are matched in pairs.

use crate::ast::{Expr, NullsOrder, SortOrder, SubqueryType, TableInternalId, Typed, Unresolved};
use crate::schema::Table;
use crate::translate::expr::{walk_expr, walk_expr_mut, WalkControl};
use crate::translate::plan::{
    CompoundOrderByKey, Frame, GroupBy, JoinInfo, JoinedTable, NonFromClauseSubquery, Plan,
    RecursiveCtePlan, SelectPlan, SubqueryState, WhereTermOrigin, Window,
};
use crate::translate::select::BoundSelectClauses;
use crate::util::{exprs_are_equivalent_as_written, without_repeated_keys};
use crate::vtab::VirtualTableType;
use rustc_hash::FxHashMap as HashMap;
use std::mem::discriminant;

/// Whether two expressions are equal. `subqueries` has the plans of the subqueries in them.
pub(super) fn exprs_with_subqueries_match(
    left: &Expr,
    right: &Expr,
    subqueries: &BoundSubqueries<'_>,
) -> bool {
    PlanComparison {
        subqueries,
        left_ids: HashMap::default(),
    }
    .expr(left, right)
}

/// The plans of all subqueries in a query, and in the queries around it, by subquery ID.
///
/// The queries around it are needed for an aggregate that one of them computes. That query keeps
/// the subqueries in the arguments of the aggregate. Example: in `SELECT (SELECT max((SELECT v.a))
/// FROM u GROUP BY u.a) FROM u v`, the outer query computes `max`, so it keeps `(SELECT v.a)`.
pub(super) struct BoundSubqueries<'a> {
    plans: HashMap<TableInternalId, &'a Plan>,
}

impl<'a> BoundSubqueries<'a> {
    /// `of_each_query` has the subqueries of the query and of each query around it.
    pub(super) fn new(
        of_each_query: impl IntoIterator<Item = &'a [NonFromClauseSubquery]>,
    ) -> Self {
        let mut all = Self {
            plans: HashMap::default(),
        };
        for subqueries in of_each_query {
            all.add_subqueries(subqueries);
        }
        all
    }

    pub(super) fn plan(&self, id: TableInternalId) -> &'a Plan {
        self.plans
            .get(&id)
            .expect("a bound subquery is in the list of a query")
    }

    fn add_subqueries(&mut self, subqueries: &'a [NonFromClauseSubquery]) {
        for subquery in subqueries {
            let SubqueryState::Unevaluated { plan: Some(plan) } = &subquery.state else {
                unreachable!("a bound subquery is not evaluated");
            };
            self.plans.insert(subquery.internal_id, plan);
            self.add_plan(plan);
        }
    }

    fn add_plan(&mut self, plan: &'a Plan) {
        match plan {
            Plan::Select(select) => self.add_select(select),
            // LIMIT and OFFSET can have subqueries too. They are in the list of the last arm.
            Plan::CompoundSelect {
                left, right_most, ..
            } => {
                for (select, _) in left {
                    self.add_select(select);
                }
                self.add_select(right_most);
            }
            Plan::RecursiveCte(cte) => {
                self.add_plan(&cte.initial_query);
                self.add_plan(&cte.recursive_query);
            }
            Plan::Delete(_) | Plan::Update(_) => unreachable!("a subquery is a SELECT"),
        }
    }

    fn add_select(&mut self, select: &'a SelectPlan) {
        self.add_subqueries(&select.non_from_clause_subqueries);
        for table in select.joined_tables() {
            if let Table::FromClauseSubquery(subquery) = &table.table {
                self.add_plan(&subquery.plan);
            }
        }
    }
}

/// Compares two plans. Each method lists all fields of the left struct, without `..`. So if you add
/// a field, this does not compile until you decide whether to compare it.
struct PlanComparison<'a> {
    subqueries: &'a BoundSubqueries<'a>,
    /// Maps the ID of each table and subquery on the right side to the ID of its pair on the left.
    left_ids: HashMap<TableInternalId, TableInternalId>,
}

impl PlanComparison<'_> {
    fn plan(&mut self, left: &Plan, right: &Plan) -> bool {
        match (left, right) {
            (Plan::Select(left), Plan::Select(right)) => self.select(left, right),
            (
                Plan::CompoundSelect {
                    left: left_arms,
                    right_most: left_last,
                    limit: left_limit,
                    offset: left_offset,
                    order_by: left_order,
                },
                Plan::CompoundSelect {
                    left: right_arms,
                    right_most: right_last,
                    limit: right_limit,
                    offset: right_offset,
                    order_by: right_order,
                },
            ) => {
                left_arms.len() == right_arms.len()
                    && left_arms.iter().zip(right_arms).all(
                        |((left, left_operator), (right, right_operator))| {
                            left_operator == right_operator && self.select(left, right)
                        },
                    )
                    && self.select(left_last, right_last)
                    && same_column_keys(left_order.as_deref(), right_order.as_deref())
                    && self.exprs(left_limit.as_deref(), right_limit.as_deref())
                    && self.exprs(left_offset.as_deref(), right_offset.as_deref())
            }
            (Plan::RecursiveCte(left), Plan::RecursiveCte(right)) => {
                let RecursiveCtePlan {
                    name: _,
                    initial_query,
                    recursive_query,
                    input_table_id,
                    union_all,
                    limit,
                    offset,
                    queue_order,
                    query_destination: _,
                } = &**left;
                self.left_ids.insert(right.input_table_id, *input_table_id);
                *union_all == right.union_all
                    && same_column_keys(queue_order.as_deref(), right.queue_order.as_deref())
                    && self.plan(initial_query, &right.initial_query)
                    && self.plan(recursive_query, &right.recursive_query)
                    && self.exprs(limit.as_deref(), right.limit.as_deref())
                    && self.exprs(offset.as_deref(), right.offset.as_deref())
            }
            _ => false,
        }
    }

    fn select(&mut self, left: &SelectPlan, right: &SelectPlan) -> bool {
        let SelectPlan {
            table_references,
            join_order: _,
            // Compared below, through [SelectPlan::written_result_columns].
            result_columns: _,
            where_clause,
            group_by,
            order_by,
            // The clauses that call the aggregates and window functions are compared.
            aggregates: _,
            limit,
            offset,
            contains_constant_false_condition: _,
            query_destination: _,
            distinctness: _,
            values,
            window: _,
            constant_frame_offsets: _,
            // Compared where an expression reads them.
            non_from_clause_subqueries: _,
            input_cardinality_hint: _,
            estimated_output_rows: _,
            estimated_cost: _,
            simple_aggregate: _,
            codegen_error: _,
            bound_clauses,
        } = left;
        table_references.joined_tables().len() == right.joined_tables().len()
            && table_references
                .joined_tables()
                .iter()
                .zip(right.joined_tables())
                .all(|(left, right)| self.table(left, right))
            && self.exprs(
                left.written_result_columns().iter().map(|c| &c.expr),
                right.written_result_columns().iter().map(|c| &c.expr),
            )
            // As in PostgreSQL, `SELECT a AS x` and `SELECT a AS y` differ.
            && left
                .written_result_columns()
                .iter()
                .map(|column| column.name(table_references))
                .eq(right
                    .written_result_columns()
                    .iter()
                    .map(|column| column.name(&right.table_references)))
            && values.len() == right.values.len()
            && values.iter().zip(&right.values).all(|(left, right)| {
                self.exprs(
                    left.iter().map(|value| &**value),
                    right.iter().map(|value| &**value),
                )
            })
            && self.exprs(
                where_clause.iter().map(|term| &term.expr),
                right.where_clause.iter().map(|term| &term.expr),
            )
            // `a LEFT JOIN b ON x AND y` and `a LEFT JOIN b ON x WHERE y` differ.
            && where_clause
                .iter()
                .zip(&right.where_clause)
                .all(|(left, right)| self.same_join(left.origin, right.origin))
            && match (group_by, &right.group_by) {
                (Some(left), Some(right)) => {
                    self.group_by(left, right)
                }
                (None, None) => true,
                _ => false,
            }
            && self.distinct_on(left, right)
            && self.sort_keys(
                order_by.iter().map(|(expr, order, nulls)| (&**expr, *order, *nulls)),
                right
                    .order_by
                    .iter()
                    .map(|(expr, order, nulls)| (&**expr, *order, *nulls)),
            )
            && self.exprs(
                limit.as_deref(),
                right.limit.as_deref(),
            )
            && self.exprs(
                offset.as_deref(),
                right.offset.as_deref(),
            )
            && match (bound_clauses, &right.bound_clauses) {
                (Some(left), Some(right)) => {
                    self.bound_clauses(left, right)
                }
                (None, None) => true,
                _ => false,
            }
    }

    fn table(&mut self, left: &JoinedTable, right: &JoinedTable) -> bool {
        let JoinedTable {
            // Compared below: only the arguments of a table function matter.
            op: _,
            unmatched_right_rows_plan: _,
            table,
            identifier,
            has_alias,
            internal_id,
            join_info,
            col_used_mask: _,
            column_use_counts: _,
            expression_index_usages: _,
            namespace,
            indexed: _,
            plan_estimate: _,
            // The policies belong to the table, which is compared.
            row_filter: _,
            permissions: _,
        } = left;
        self.left_ids.insert(right.internal_id, *internal_id);
        let same_join = match (join_info, &right.join_info) {
            (Some(left), Some(right)) => {
                let JoinInfo {
                    join_type,
                    using,
                    no_reorder,
                    lateral,
                } = left;
                *join_type == right.join_type
                    && *using == right.using
                    && *no_reorder == right.no_reorder
                    && *lateral == right.lateral
            }
            (None, None) => true,
            _ => false,
        };
        same_join
            && *namespace == right.namespace
            // As in PostgreSQL, `FROM u x` and `FROM u y` differ.
            && *identifier == right.identifier
            && *has_alias == right.has_alias
            && self.exprs(
                left.bound_function_arguments(),
                right.bound_function_arguments(),
            )
            && match (table, &right.table) {
                (Table::FromClauseSubquery(left), Table::FromClauseSubquery(right)) => {
                    self.plan(&left.plan, &right.plan)
                }
                (Table::BTree(left), Table::BTree(right)) => {
                    left.name.as_str() == right.name.as_str()
                }
                (Table::Virtual(left), Table::Virtual(right)) => {
                    match (&left.vtab_type, &right.vtab_type) {
                        (VirtualTableType::Function(left), VirtualTableType::Function(right)) => {
                            left.has_same_columns(right)
                        }
                        _ => left.name == right.name,
                    }
                }
                (Table::RecursiveCteInput(left), Table::RecursiveCteInput(right)) => {
                    left.name == right.name
                }
                _ => false,
            }
    }

    fn group_by(&mut self, left: &GroupBy, right: &GroupBy) -> bool {
        let GroupBy {
            exprs,
            sort_order: _,
            nulls_order: _,
            sort_elided: _,
            having,
            exprs_saved_for_output: _,
            synthesized: _,
        } = left;
        having.is_some() == right.having.is_some()
            && self.keys(exprs, &right.exprs)
            && self.exprs(having.iter().flatten(), right.having.iter().flatten())
    }

    fn bound_clauses(&mut self, left: &BoundSelectClauses, right: &BoundSelectClauses) -> bool {
        let BoundSelectClauses {
            sequence: _,
            remaining_query_depth: _,
            // The keys of DISTINCT ON are compared in [Self::distinct_on].
            distinctness,
            order_by_errors: _,
            order_by_codegen_error: _,
            windows,
            columns_never_evaluated: _,
            exists_query: _,
            // Compared in [Self::select], through [SelectPlan::written_result_columns].
            unevaluated_columns: _,
        } = left;
        distinctness.as_ref().map(discriminant) == right.distinctness.as_ref().map(discriminant)
            && windows.len() == right.windows.len()
            && windows
                .iter()
                .zip(&right.windows)
                .all(|(left, right)| self.window(left, right))
    }

    fn window(&mut self, left: &Window, right: &Window) -> bool {
        let Window {
            name,
            partition_by,
            deduplicated_partition_by_len: _,
            order_by,
            frame,
            functions,
        } = left;
        // As in PostgreSQL, `OVER (ORDER BY a)` and `OVER w` differ, even if `w` is `(ORDER BY a)`.
        *name == right.name
            && same_frame(frame, &right.frame)
            && self.keys(partition_by, &right.partition_by)
            && self.sort_keys(
                order_by
                    .iter()
                    .map(|(expr, order, nulls)| (expr, *order, *nulls)),
                right
                    .order_by
                    .iter()
                    .map(|(expr, order, nulls)| (expr, *order, *nulls)),
            )
            && self.exprs(frame.offsets(), right.frame.offsets())
            && functions.len() == right.functions.len()
    }

    /// Compares the keys of DISTINCT ON. As in PostgreSQL, ORDER BY decides their order, so these
    /// are equal: `DISTINCT ON (a, b) .. ORDER BY b, a` and `DISTINCT ON (b, a) .. ORDER BY b, a`.
    fn distinct_on(&mut self, left: &SelectPlan, right: &SelectPlan) -> bool {
        let left = self.distinct_on_keys(left);
        let right = self.distinct_on_keys(right);
        self.exprs(left, right)
    }

    fn distinct_on_keys<'p>(&self, select: &'p SelectPlan) -> Vec<&'p Expr> {
        let keys = select.distinct_on();
        let sorted = select
            .order_by
            .iter()
            .map(|(expr, _, _)| &**expr)
            .filter(|sorted| keys.iter().any(|key| self.is_same_key(key, sorted)));
        without_repeated_keys(sorted.chain(keys.iter().map(|key| &**key)), |first, key| {
            self.is_same_key(first, key)
        })
    }

    /// Compares the keys of GROUP BY or PARTITION BY. A repeated key has no effect.
    fn keys(&mut self, left: &[Expr], right: &[Expr]) -> bool {
        let left = without_repeated_keys(left, |first, key| self.is_same_key(first, key));
        let right = without_repeated_keys(right, |first, key| self.is_same_key(first, key));
        self.exprs(left, right)
    }

    /// Compares the keys of ORDER BY. A repeated key has no effect, even with another direction:
    /// `ORDER BY a, a DESC` equals `ORDER BY a`.
    fn sort_keys<'p>(
        &mut self,
        left: impl Iterator<Item = SortKey<'p>>,
        right: impl Iterator<Item = SortKey<'p>>,
    ) -> bool {
        let is_same_key = |first: &SortKey<'p>, key: &SortKey<'p>| self.is_same_key(first.0, key.0);
        let left = without_repeated_keys(left, is_same_key);
        let right = without_repeated_keys(right, is_same_key);
        left.iter()
            .map(|(_, order, nulls)| (order, nulls))
            .eq(right.iter().map(|(_, order, nulls)| (order, nulls)))
            && self.exprs(left.iter().map(|key| key.0), right.iter().map(|key| key.0))
    }

    /// Whether two keys of one query are equal. Each key is from GROUP BY, ORDER BY, DISTINCT ON or
    /// PARTITION BY.
    fn is_same_key(&self, left: &Expr, right: &Expr) -> bool {
        exprs_with_subqueries_match(left, right, self.subqueries)
    }

    /// Whether both conditions are in WHERE, or both are in the ON or USING of the same join.
    fn same_join(&self, left: WhereTermOrigin, right: WhereTermOrigin) -> bool {
        match (left.join_origin(), right.join_origin()) {
            (Some(left), Some(right)) => {
                self.left_ids.get(&right.right_table()) == Some(&left.right_table())
            }
            (None, None) => true,
            _ => false,
        }
    }

    fn exprs<'a, 'b>(
        &mut self,
        left: impl IntoIterator<Item = &'a Expr>,
        right: impl IntoIterator<Item = &'b Expr>,
    ) -> bool {
        let mut right = right.into_iter();
        left.into_iter()
            .all(|left| right.next().is_some_and(|right| self.expr(left, right)))
            && right.next().is_none()
    }

    fn expr(&mut self, left: &Expr, right: &Expr) -> bool {
        let left_reads = subqueries_of_expr(left);
        let right_reads = subqueries_of_expr(right);
        let same_subqueries = left_reads.len() == right_reads.len()
            && left_reads.into_iter().zip(right_reads).all(
                |((left_id, left_type), (right_id, right_type))| {
                    left_id == right_id
                        || self.left_ids.get(&right_id) == Some(&left_id)
                        || discriminant(left_type) == discriminant(right_type)
                            && self.plan(
                                self.subqueries.plan(left_id),
                                self.subqueries.plan(right_id),
                            )
                            && {
                                self.left_ids.insert(right_id, left_id);
                                true
                            }
                },
            );
        if !same_subqueries {
            return false;
        }
        if self.left_ids.is_empty() {
            return exprs_are_equivalent_as_written(left, right);
        }
        let mut right = right.clone();
        for_each_table_id_mut(&mut right, &mut |id| {
            if let Some(left_id) = self.left_ids.get(id) {
                *id = *left_id;
            }
        });
        exprs_are_equivalent_as_written(left, &right)
    }
}

/// A key of ORDER BY.
type SortKey<'a> = (&'a Expr, SortOrder, Option<NullsOrder>);

/// Compares the ORDER BY of two set operations. Each key is a column. A repeated column has no
/// effect.
fn same_column_keys(
    left: Option<&[CompoundOrderByKey]>,
    right: Option<&[CompoundOrderByKey]>,
) -> bool {
    let without_repeated_columns = |keys: Option<&[CompoundOrderByKey]>| {
        without_repeated_keys(keys.unwrap_or_default().to_vec(), |first, key| {
            first.0 == key.0
        })
    };
    without_repeated_columns(left) == without_repeated_columns(right)
}

fn subqueries_of_expr(expr: &Expr) -> Vec<(TableInternalId, &SubqueryType)> {
    let mut found = Vec::new();
    walk_expr(expr, &mut |node| {
        if let Expr::SubqueryResult {
            subquery_id,
            query_type,
            ..
        } = node
        {
            found.push((*subquery_id, query_type));
        }
        Ok(WalkControl::Continue)
    })
    .expect("the visitor does not fail");
    found
}

/// Compares two frames without their offsets. [PlanComparison::window] compares the offsets.
fn same_frame(left: &Frame, right: &Frame) -> bool {
    let Frame {
        mode,
        start,
        end,
        exclude,
        ignored,
    } = left;
    *mode == right.mode
        && discriminant(start) == discriminant(&right.start)
        && discriminant(end) == discriminant(&right.end)
        && *exclude == right.exclude
        && match (ignored, &right.ignored) {
            (Some(left), Some(right)) => same_frame(left, right),
            (None, None) => true,
            _ => false,
        }
}

/// Calls `visit` on the ID of each table and subquery that `expr` reads.
fn for_each_table_id_mut(expr: &mut Expr, visit: &mut dyn FnMut(&mut TableInternalId)) {
    walk_expr_mut(expr, &mut |expr| {
        if table_id_of_node(expr).is_some() {
            visit(match expr {
                Expr::Column { table, .. } | Expr::RowId { table, .. } => table,
                Expr::SubqueryResult { subquery_id, .. } => subquery_id,
                Expr::Typed(typed) => match &mut **typed {
                    Typed::WholeRow { table, .. } => table,
                    other => unreachable!("{other:?} has an ID that this match does not return"),
                },
                other => unreachable!("{other:?} has an ID that this match does not return"),
            });
        }
        Ok(WalkControl::Continue)
    })
    .expect("the visitor does not fail");
}

/// Returns the table or subquery ID in the node `expr`. Does not look at the children of the node.
pub(super) fn table_id_of_node(expr: &Expr) -> Option<TableInternalId> {
    // Do not add a `_` arm. If you add a kind of node, decide here whether it has an ID.
    match expr {
        Expr::Column {
            database: _database,
            table,
            column: _column,
            is_rowid_alias: _is_rowid_alias,
        } => Some(*table),
        Expr::RowId {
            database: _database,
            table,
        } => Some(*table),
        Expr::SubqueryResult {
            subquery_id,
            lhs: _lhs,
            not_in: _not_in,
            query_type: _query_type,
        } => Some(*subquery_id),
        Expr::Typed(typed) => match &**typed {
            Typed::WholeRow { table, .. } => Some(*table),
            Typed::Const { .. }
            | Typed::Param { .. }
            | Typed::ExecParam { .. }
            | Typed::Func { .. }
            | Typed::Op { .. }
            | Typed::DistinctFrom { .. }
            | Typed::NullIf { .. }
            | Typed::ScalarArrayOp { .. }
            | Typed::Relabel { .. }
            | Typed::CoerceViaIo { .. }
            | Typed::ArrayCoerce { .. }
            | Typed::Collate { .. }
            | Typed::Case { .. }
            | Typed::CaseTest { .. }
            | Typed::CoerceToDomain { .. }
            | Typed::CoerceToDomainValue { .. }
            | Typed::Array { .. }
            | Typed::Row { .. }
            | Typed::Coalesce { .. }
            | Typed::MinMax { .. }
            | Typed::BooleanTest { .. }
            | Typed::RowNullTest { .. }
            | Typed::RowCompare { .. }
            | Typed::SqlValueFunction { .. }
            | Typed::Aggregate { .. }
            | Typed::WindowFunc { .. }
            | Typed::SubscriptingRef { .. }
            | Typed::ArraySubLink { .. }
            | Typed::InlinableCall { .. } => None,
        },
        Expr::Unresolved(node) => match &**node {
            Unresolved::Operator { .. }
            | Unresolved::Quantified { .. }
            | Unresolved::QuantifiedSubLink { .. }
            | Unresolved::BooleanTest { .. }
            | Unresolved::NullIf { .. }
            | Unresolved::Coalesce(..)
            | Unresolved::MinMax { .. }
            | Unresolved::Row(..)
            | Unresolved::Array(..)
            | Unresolved::WholeRow(..)
            | Unresolved::BitString(..)
            | Unresolved::SqlValueFunction { .. }
            | Unresolved::Subscript { .. }
            | Unresolved::FieldSelect { .. }
            | Unresolved::ArraySubLink(..)
            | Unresolved::BetweenSymmetric { .. }
            | Unresolved::SqlSyntaxCall(..) => None,
        },
        Expr::Between { .. }
        | Expr::Binary(..)
        | Expr::Register { .. }
        | Expr::AggregateOfEnclosingQuery { .. }
        | Expr::Case { .. }
        | Expr::Cast { .. }
        | Expr::Collate(..)
        | Expr::DoublyQualified(..)
        | Expr::Exists(..)
        | Expr::FunctionCall { .. }
        | Expr::FunctionCallStar { .. }
        | Expr::MergedColumn(..)
        | Expr::Id(..)
        | Expr::InList { .. }
        | Expr::InSelect { .. }
        | Expr::InTable { .. }
        | Expr::IsNull(..)
        | Expr::Like { .. }
        | Expr::Literal(..)
        | Expr::Name(..)
        | Expr::NotNull(..)
        | Expr::Parenthesized(..)
        | Expr::Qualified(..)
        | Expr::Raise(..)
        | Expr::Subquery(..)
        | Expr::Unary(..)
        | Expr::Parameter(..)
        | Expr::Default => None,
    }
}
