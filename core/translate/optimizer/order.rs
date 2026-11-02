use crate::ast::{self, SortOrder, TableInternalId};
use crate::dialect::KeyRequirement;
use crate::schema::{impl_effective_nulls_order, Column, Table};
use crate::translate::expr_context::ExprContext;
use crate::vdbe::affinity::Affinity;
use crate::Result;
use crate::{
    schema::{FromClauseSubquery, Index, Schema},
    translate::{
        collate::CollationSeq,
        emitter::Resolver,
        expression_index::schema_expr_is,
        optimizer::access_method::AccessMethodParams,
        optimizer::constraints::{
            usable_constraints_for_lhs_mask, Constraint, RangeConstraintRef, TableConstraints,
        },
        plan::{
            GroupBy, IterationDirection, JoinInfo, JoinedTable, Operation, Plan, Scan,
            SimpleAggregate, TableReferences,
        },
        planner::{table_mask_from_expr, TableMask},
    },
    util::exprs_are_equivalent,
};
use crate::{turso_assert_greater_than_or_equal, turso_debug_assert};

use super::{
    access_method::AccessMethod, automatic_index_collation,
    cost::index_access_is_unique_point_lookup, join::JoinN,
};

/// Target component in an ORDER BY/GROUP BY that may be a plain column or an expression.
#[derive(Debug, PartialEq, Clone)]
pub(crate) enum ColumnTarget {
    Column(usize),
    RowId,
    /// We know that the ast lives at least as long as the Statement/Program,
    /// so we store a raw pointer here to avoid cloning yet another ast::Expr
    Expr(*const ast::Expr),
}

/// A convenience struct for representing a (table_no, column_target, [SortOrder]) tuple.
#[derive(Debug, PartialEq, Clone)]
pub struct ColumnOrder {
    pub table_id: TableInternalId,
    pub target: ColumnTarget,
    pub(super) order: SortOrder,
    pub collation: CollationSeq,
    pub nulls_order: Option<ast::NullsOrder>,
}

impl_effective_nulls_order!(ColumnOrder);

#[derive(Debug, PartialEq, Clone)]
/// If an [OrderTarget] is satisfied, then [EliminatesSort] describes which part
/// of the query no longer requires sorting.
pub(super) enum EliminatesSortBy {
    Group,
    Order,
    GroupByAndOrder,
}

#[derive(Debug, PartialEq, Clone)]
pub(super) enum OrderTargetPurpose {
    /// Matching this target lets the planner eliminate a later ORDER BY and/or
    /// GROUP BY sort step.
    EliminatesSort(EliminatesSortBy),
    /// Matching this target enables an extremum fast path, analogous to
    /// SQLite's WHERE_ORDERBY_MIN/MAX planning mode.
    Extremum,
    Distinct,
}

impl OrderTargetPurpose {
    /// Returns what each key's type must have in a typed dialect. ORDER BY needs an order. The
    /// other purposes, such as GROUP BY, need only equal keys next to each other.
    pub(super) fn key_need(&self) -> KeyRequirement {
        match self {
            OrderTargetPurpose::EliminatesSort(EliminatesSortBy::Order) => KeyRequirement::Order,
            OrderTargetPurpose::EliminatesSort(
                EliminatesSortBy::Group | EliminatesSortBy::GroupByAndOrder,
            )
            | OrderTargetPurpose::Extremum
            | OrderTargetPurpose::Distinct => KeyRequirement::Equality,
        }
    }
}

#[derive(Debug, PartialEq, Clone)]
/// An [OrderTarget] is considered in join optimization and index selection,
/// so that if a given join ordering and its access methods satisfy the [OrderTarget],
/// then the join ordering and its access methods are preferred, all other things being equal.
pub(super) struct OrderTarget {
    pub(super) columns: Vec<ColumnOrder>,
    pub(super) purpose: OrderTargetPurpose,
}

impl OrderTarget {
    /// Build an `OrderTarget` from a list of expressions if they can all be
    /// satisfied by a single-table ordering (needed for index satisfaction).
    fn maybe_from_iterator<'a>(
        list: impl Iterator<Item = (&'a ast::Expr, SortOrder, Option<ast::NullsOrder>)> + Clone,
        tables: &crate::translate::plan::TableReferences,
        resolver: &Resolver,
        purpose: OrderTargetPurpose,
    ) -> Result<Option<Self>> {
        if list.clone().count() == 0 {
            return Ok(None);
        }
        let mut cols = Vec::new();
        for (expr, order, nulls) in list {
            let context = ExprContext::new(Some(tables), resolver);
            // A typed dialect fails for a type with no order.
            let collation = match purpose.key_need() {
                KeyRequirement::Order => context.sort_key_collation(expr)?,
                KeyRequirement::Equality => context.expr_collation(expr)?,
                KeyRequirement::RecursiveUnion => {
                    unreachable!("no purpose of an order target is the key of a recursive UNION")
                }
            };
            let Some(col) = expr_to_column_order(expr, order, nulls, collation, tables) else {
                return Ok(None);
            };
            cols.push(col);
        }
        Ok(Some(OrderTarget {
            columns: cols,
            purpose,
        }))
    }

    pub(super) fn is_extremum(&self) -> bool {
        matches!(self.purpose, OrderTargetPurpose::Extremum)
    }
}

/// Build the synthetic ordering requirement used by simple MIN/MAX aggregation.
pub(super) fn simple_aggregate_order_target(
    simple_aggregate: &SimpleAggregate,
    tables: &TableReferences,
    resolver: &Resolver,
) -> Result<Option<OrderTarget>> {
    let SimpleAggregate::MinMax(min_max) = simple_aggregate else {
        return Ok(None);
    };

    let Some(mut target) = OrderTarget::maybe_from_iterator(
        std::iter::once((&min_max.argument, min_max.order, None)),
        tables,
        resolver,
        OrderTargetPurpose::Extremum,
    )?
    else {
        return Ok(None);
    };
    target.columns[0].collation = min_max.collation.clone();
    Ok(Some(target))
}

/// Compute an [OrderTarget] for the join optimizer to use.
/// Ideally, a join order is both efficient in joining the tables
/// but also returns the results in an order that minimizes the amount of
/// sorting that needs to be done later (either in GROUP BY, ORDER BY, or both).
///
/// TODO: this does not currently handle the case where we definitely cannot eliminate
/// the ORDER BY sorter, but we could still eliminate the GROUP BY sorter.
pub(super) fn compute_order_target(
    order_by: &mut Vec<(Box<ast::Expr>, SortOrder, Option<ast::NullsOrder>)>,
    group_by_opt: Option<&mut GroupBy>,
    tables: &TableReferences,
    resolver: &Resolver,
) -> Result<Option<OrderTarget>> {
    match (order_by.is_empty(), group_by_opt) {
        // No ordering demands - we don't care what order the joined result rows are in
        (true, None) => Ok(None),
        // Only ORDER BY - we would like the joined result rows to be in the order specified by the ORDER BY
        (false, None) => OrderTarget::maybe_from_iterator(
            order_by
                .iter()
                .map(|(expr, order, nulls)| (expr.as_ref(), *order, *nulls)),
            tables,
            resolver,
            OrderTargetPurpose::EliminatesSort(EliminatesSortBy::Order),
        ),
        // Only GROUP BY - we would like the joined result rows to be in the order specified by the GROUP BY
        (true, Some(group_by)) => OrderTarget::maybe_from_iterator(
            group_by
                .exprs
                .iter()
                .map(|expr| (expr, SortOrder::Asc, None)),
            tables,
            resolver,
            OrderTargetPurpose::EliminatesSort(EliminatesSortBy::Group),
        ),
        // Both ORDER BY and GROUP BY:
        // If the GROUP BY does not contain all the expressions in the ORDER BY,
        // then we must separately sort the result rows for ORDER BY anyway.
        // However, in that case we can use the GROUP BY expressions as the target order for the join,
        // so that we don't have to sort twice.
        //
        // If the GROUP BY contains all the expressions in the ORDER BY,
        // then we again can use the GROUP BY expressions as the target order for the join;
        // however in this case we must take the ASC/DESC from ORDER BY into account.
        (false, Some(group_by)) => {
            // Does the group by contain all expressions in the order by?
            let group_by_contains_all = order_by.iter().all(|(expr, _, _)| {
                group_by
                    .exprs
                    .iter()
                    .any(|group_by_expr| exprs_are_equivalent(expr, group_by_expr))
            });
            // If not, let's try to target an ordering that matches the group by -- we don't care about ASC/DESC
            if !group_by_contains_all {
                return OrderTarget::maybe_from_iterator(
                    group_by
                        .exprs
                        .iter()
                        .map(|expr| (expr, SortOrder::Asc, None)),
                    tables,
                    resolver,
                    OrderTargetPurpose::EliminatesSort(EliminatesSortBy::Group),
                );
            }
            // If yes, let's try to target an ordering that matches the GROUP BY columns,
            // but the ORDER BY orderings. First, we need to reorder the GROUP BY columns to match the ORDER BY columns.
            group_by.exprs.sort_by_key(|expr| {
                order_by
                    .iter()
                    .position(|(order_by_expr, _, _)| exprs_are_equivalent(expr, order_by_expr))
                    .map_or(usize::MAX, |i| i)
            });

            // Now, regardless of whether we can eventually eliminate the sorting entirely in the optimizer,
            // we know that we don't need ORDER BY sorting anyway, because the GROUP BY will sort the result since
            // it contains all the necessary columns required for the ORDER BY, and the GROUP BY columns are now in the correct order.
            // First, however, we need to make sure the GROUP BY sorter's column sort directions and NULLS
            // ordering match the ORDER BY requirements.
            turso_assert_greater_than_or_equal!(group_by.exprs.len(), order_by.len());
            for (i, (_, order_by_dir, order_by_nulls)) in order_by.iter().enumerate() {
                group_by.sort_order[i] = *order_by_dir;
                group_by.nulls_order[i] = *order_by_nulls;
            }
            // The sort_by_key above reordered group_by.exprs but not sort_order,
            // so remaining positions may have stale values. GROUP BY columns not
            // in ORDER BY should default to ASC (matching SQLite's tie-breaking).
            for i in order_by.len()..group_by.sort_order.len() {
                group_by.sort_order[i] = SortOrder::Asc;
                group_by.nulls_order[i] = None;
            }
            // Now we can remove the ORDER BY from the query.
            order_by.clear();

            OrderTarget::maybe_from_iterator(
                group_by
                    .exprs
                    .iter()
                    .zip(group_by.sort_order.iter())
                    .zip(group_by.nulls_order.iter())
                    .map(|((expr, dir), nulls)| (expr, *dir, *nulls)),
                tables,
                resolver,
                OrderTargetPurpose::EliminatesSort(EliminatesSortBy::GroupByAndOrder),
            )
        }
    }
}

pub(super) fn plan_groups_equal_keys(
    plan: &JoinN,
    access_methods_arena: &[AccessMethod],
    joined_tables: &[JoinedTable],
    table_constraints: &[TableConstraints],
    exprs: &[&ast::Expr],
    tables: &TableReferences,
    resolver: &Resolver,
) -> Result<bool> {
    for order in [SortOrder::Asc, SortOrder::Desc] {
        // TODO: sqlite also does this for DISTINCT b, a on an index (a, b), we don't yet
        let Some(target) = OrderTarget::maybe_from_iterator(
            exprs.iter().map(|expr| (*expr, order, None)),
            tables,
            resolver,
            OrderTargetPurpose::Distinct,
        )?
        else {
            return Ok(false);
        };
        if plan_satisfies_order_target(
            plan,
            access_methods_arena,
            joined_tables,
            table_constraints,
            &target,
            resolver,
        )? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Check if the plan's row iteration order matches the [OrderTarget]'s column order.
/// If yes, and this plan is selected, then a sort operation can be eliminated.
pub(super) fn plan_satisfies_order_target(
    plan: &JoinN,
    access_methods_arena: &[AccessMethod],
    joined_tables: &[JoinedTable],
    table_constraints: &[TableConstraints],
    order_target: &OrderTarget,
    resolver: &Resolver,
) -> Result<bool> {
    // SQLite always sorts after a RIGHT JOIN or FULL JOIN. The unmatched
    // right rows run after the normal loops, so no scan order is sufficient.
    if joined_tables.iter().any(|table| {
        table
            .join_info
            .as_ref()
            .is_some_and(JoinInfo::keeps_right_rows)
    }) {
        return Ok(false);
    }
    let mut hash_join_build_tables = TableMask::default();
    for (_, access_method_index) in plan.data.iter() {
        let access_method = &access_methods_arena[*access_method_index];
        if let AccessMethodParams::HashJoin {
            build_table_idx,
            join_type,
            materialize_build_input,
            ..
        } = &access_method.params
        {
            hash_join_build_tables
                .set(*build_table_idx)
                .expect("a plan cannot contain more than the table limit");
            // We bail out early because as soon as there's a hash join that materializes its
            // build side, we can't rely on any of the relations to the left of its probe table
            // in the join order. This is because translation retransforms the join order later on
            // (see `prune_join_order_for_materialized_inputs`)
            // Eventually, we could narrow down this check to consider the ordering of the relations
            // at, or to the right of, the rightmost probe table, but for now this'll do.
            if *materialize_build_input {
                return Ok(false);
            }
            // Outer hash joins emit unmatched rows in hash-bucket order, not scan order.
            if join_type.keeps_unmatched_build_rows() {
                return Ok(false);
            }
        }
    }

    let mut target_col_idx = 0;
    let mut prior_tables = TableMask::default();
    // Tables whose current row is the same for all output rows that share the
    // ORDER BY values consumed so far, so their ORDER BY terms need no sorting.
    // This is SQLite's `orderDistinctMask`.
    let mut fixed_row_tables = TableMask::default();
    let num_cols_in_order_target = order_target.columns.len();
    for (table_index, access_method_index) in plan.data.iter() {
        let access_method = &access_methods_arena[*access_method_index];
        let table_ref = &joined_tables[*table_index];

        // A hash build is consumed into an unordered hash table and omitted
        // from the execution loop order. Its scan order cannot order output.
        if hash_join_build_tables.get(*table_index) {
            return Ok(false);
        }

        // Check if this table has an access method that provides the right ordering.
        let consumed = match &access_method.params {
            AccessMethodParams::BTreeTable {
                iter_dir,
                index: index_opt,
                build_index,
                constraint_refs,
            } => {
                if *build_index {
                    let constraint_refs = usable_constraints_for_lhs_mask(
                        &table_constraints[*table_index].constraints,
                        &table_constraints[*table_index].temporary_index_terms,
                        &prior_tables,
                        *table_index,
                    );
                    temporary_index_order_consumed(
                        table_ref,
                        *iter_dir,
                        &constraint_refs,
                        &table_constraints[*table_index].constraints,
                        order_target,
                        target_col_idx,
                        resolver,
                    )
                } else {
                    btree_access_order_consumed(
                        table_ref,
                        *iter_dir,
                        index_opt.as_deref(),
                        constraint_refs,
                        &table_constraints[*table_index].constraints,
                        order_target,
                        target_col_idx,
                        resolver,
                    )
                }
            }
            AccessMethodParams::MaterializedSubquery {
                index,
                constraint_refs,
                iter_dir,
            } => btree_access_order_consumed(
                table_ref,
                *iter_dir,
                Some(index.as_ref()),
                constraint_refs,
                &table_constraints[*table_index].constraints,
                order_target,
                target_col_idx,
                resolver,
            ),
            AccessMethodParams::Subquery { iter_dir } => {
                let Table::FromClauseSubquery(from_clause_subquery) = &table_ref.table else {
                    unreachable!(
                        "access_method.params::Subquery must be for a FromClauseSubquery table"
                    );
                };
                OrderConsumption {
                    consumed: subquery_intrinsic_order_consumed(
                        table_ref.internal_id,
                        from_clause_subquery,
                        *iter_dir,
                        &order_target.columns[target_col_idx..],
                        order_target.purpose.key_need(),
                        resolver,
                    )?,
                    unique_prefix: false,
                }
            }
            _ => return Ok(false),
        };

        target_col_idx += consumed.consumed;
        if access_method_emits_unique_order_prefix(access_method, &consumed) {
            fixed_row_tables
                .set(*table_index)
                .expect("a plan cannot contain more than the table limit");
        }
        while order_target
            .columns
            .get(target_col_idx)
            .is_some_and(|target_col| {
                joined_tables
                    .iter()
                    .position(|table| table.internal_id == target_col.table_id)
                    .is_some_and(|table_idx| fixed_row_tables.get(table_idx))
            })
        {
            target_col_idx += 1;
        }
        if target_col_idx == num_cols_in_order_target {
            return Ok(true);
        }

        // The next ORDER BY column can only come from a deeper loop if the rows
        // output by this loop are unique for the columns so far. If they're not unique,
        // the inner loop would repeat the same values for each duplicate, resulting in
        // an output like `A B C ... A B C ...` instead of the correct fully sorted order `A A B B ...`.
        // A loop that consumes no ORDER BY column is unique only when it returns
        // at most one row. Because every outer loop is unique, an inner loop's
        // equality on an outer column fixes that index column like a constant does.
        // It also keeps outer joins ordered: for one combination of outer rows,
        // an outer join emits either its matching rows in access order or a
        // single row with NULLs, which is never out of order on its own.
        if !fixed_row_tables.get(*table_index) {
            return Ok(false);
        }
        prior_tables
            .set(*table_index)
            .expect("a plan cannot contain more than the table limit");
    }
    Ok(target_col_idx == num_cols_in_order_target)
}

fn access_method_emits_unique_order_prefix(
    access_method: &AccessMethod,
    order_consumption: &OrderConsumption,
) -> bool {
    if order_consumption.unique_prefix {
        return true;
    }
    // A complete lookup on a UNIQUE index also returns at most one row.
    // Each key column must use `=`. `IS` can match many NULL entries.
    match &access_method.params {
        AccessMethodParams::BTreeTable {
            index,
            build_index,
            constraint_refs,
            ..
        } => {
            !*build_index && index_access_is_unique_point_lookup(index.as_deref(), constraint_refs)
        }
        AccessMethodParams::MaterializedSubquery {
            index,
            constraint_refs,
            ..
        } => index_access_is_unique_point_lookup(Some(index.as_ref()), constraint_refs),
        AccessMethodParams::Subquery { .. }
        | AccessMethodParams::RecursiveCteInput
        | AccessMethodParams::FunctionScan
        | AccessMethodParams::HashJoin { .. }
        | AccessMethodParams::VirtualTable(_)
        | AccessMethodParams::IndexMethod { .. }
        | AccessMethodParams::MultiIndexScan { .. }
        | AccessMethodParams::InSeek { .. } => false,
    }
}

/// Return how many leading target columns a FROM-subquery can provide from its
/// own output order, without fabricating an extra probe index.
///
/// We recognize three sources of intrinsic order:
/// 1. An explicit final `ORDER BY` on the subquery.
/// 2. GROUP BY keys (we always use a sorter, never hashing - FOR NOW).
/// 3. A simple single-source finalized scan whose output order is already known.
///
/// - `need`: what each key's type must have in a typed dialect ([OrderTargetPurpose::key_need]).
pub(super) fn subquery_intrinsic_order_consumed(
    table_id: TableInternalId,
    subquery: &FromClauseSubquery,
    iter_dir: IterationDirection,
    target: &[ColumnOrder],
    need: KeyRequirement,
    resolver: &Resolver,
) -> Result<usize> {
    let Plan::Select(select_plan) = subquery.plan.as_ref() else {
        // Don't consider sort elision for compound selects
        return Ok(0);
    };
    // Explicit ORDER BY takes priority.
    if !select_plan.order_by.is_empty() {
        let intrinsic = build_intrinsic_order(
            table_id,
            select_plan,
            &subquery.columns,
            select_plan
                .order_by
                .iter()
                .map(|(expr, order, nulls)| (expr.as_ref(), *order, *nulls)),
            KeyRequirement::Order,
            resolver,
        )?;
        return Ok(match_intrinsic_order(&intrinsic, iter_dir, target));
    }
    // When ORDER BY was merged into GROUP BY and cleared, the GROUP BY
    // sort_order still describes the output row order.
    if let Some(group_by) = &select_plan.group_by {
        let intrinsic = build_intrinsic_order(
            table_id,
            select_plan,
            &subquery.columns,
            group_by
                .exprs
                .iter()
                .zip(group_by.sort_order.iter().copied())
                .zip(group_by.nulls_order.iter().copied())
                .map(|((expr, order), nulls)| (expr, order, nulls)),
            KeyRequirement::Equality,
            resolver,
        )?;
        let consumed = match_intrinsic_order(&intrinsic, iter_dir, target);
        if consumed > 0 {
            return Ok(consumed);
        }
    }
    finalized_scan_subquery_order_consumed(
        table_id,
        select_plan,
        &subquery.columns,
        iter_dir,
        target,
        need,
        resolver,
    )
}

/// Build a `ColumnOrder` list from expressions and sort directions by mapping
/// each expression to a result column position.
/// - `need`: what the subquery needed of each key's type, an order for ORDER BY and equality for
///   GROUP BY.
fn build_intrinsic_order(
    table_id: TableInternalId,
    select_plan: &crate::translate::plan::SelectPlan,
    subquery_columns: &[Column],
    exprs: impl Iterator<
        Item = (
            impl std::borrow::Borrow<ast::Expr>,
            SortOrder,
            Option<ast::NullsOrder>,
        ),
    >,
    need: KeyRequirement,
    resolver: &Resolver,
) -> Result<Vec<ColumnOrder>> {
    let mut intrinsic = Vec::new();
    for (expr, order, nulls) in exprs {
        let expr = expr.borrow();
        let Some(col_idx) = select_plan
            .result_columns
            .iter()
            .position(|result_col| exprs_are_equivalent(expr, &result_col.expr))
        else {
            break;
        };
        intrinsic.push(ColumnOrder {
            table_id,
            target: ColumnTarget::Column(col_idx),
            order,
            collation: subquery_columns[col_idx]
                .key_collation(resolver.catalog.typer_if_any(), need)?,
            nulls_order: nulls,
        });
    }
    Ok(intrinsic)
}

/// Compare a subquery's intrinsic column order against an outer order target,
/// accounting for iteration direction. Returns how many leading target columns
/// are satisfied.
fn match_intrinsic_order(
    intrinsic: &[ColumnOrder],
    iter_dir: IterationDirection,
    target: &[ColumnOrder],
) -> usize {
    let target_len = target.len().min(intrinsic.len());
    for (intrinsic_col, target_col) in intrinsic.iter().zip(target.iter()).take(target_len) {
        if intrinsic_col.table_id != target_col.table_id
            || intrinsic_col.target != target_col.target
            || intrinsic_col.collation != target_col.collation
        {
            return 0;
        }
        let expected_order = match iter_dir {
            IterationDirection::Forwards => intrinsic_col.order,
            IterationDirection::Backwards => match intrinsic_col.order {
                SortOrder::Asc => SortOrder::Desc,
                SortOrder::Desc => SortOrder::Asc,
            },
        };
        if expected_order != target_col.order {
            return 0;
        }
        // If the target requests an explicit NULLS ordering, the intrinsic
        // order must provide the same.
        let requested_nulls = target_col.effective_nulls_order();
        let intrinsic_nulls = intrinsic_col.effective_nulls_order_when_iterated(iter_dir);
        if requested_nulls != intrinsic_nulls {
            return 0;
        }
    }
    target_len
}

/// Derive subquery output order from the finalized inner scan when there is no
/// explicit `ORDER BY`.
///
/// This intentionally starts narrow: single-source, non-aggregate,
/// non-window, non-distinct SELECTs only. Those are the cases where insertion
/// order into the materialized table is just the underlying scan order.
fn finalized_scan_subquery_order_consumed(
    table_id: TableInternalId,
    select_plan: &crate::translate::plan::SelectPlan,
    subquery_columns: &[Column],
    iter_dir: IterationDirection,
    target: &[ColumnOrder],
    need: KeyRequirement,
    resolver: &Resolver,
) -> Result<usize> {
    if select_plan.group_by.is_some()
        || !select_plan.aggregates.is_empty()
        || select_plan.limit.is_some()
        || select_plan.offset.is_some()
        || select_plan.window.is_some()
        || select_plan.distinctness.is_distinct()
        || !select_plan.values.is_empty()
        || select_plan.join_order.len() != 1
        || select_plan.joined_tables().len() != 1
    {
        return Ok(0);
    }

    let joined_table = &select_plan.joined_tables()[select_plan.join_order[0].original_idx];

    // Extract inner iteration direction from the scan operation.
    let inner_iter_dir = match &joined_table.op {
        Operation::Scan(Scan::BTreeTable { iter_dir, .. })
        | Operation::Scan(Scan::Subquery { iter_dir }) => *iter_dir,
        _ => return Ok(0),
    };

    // The outer scan direction composes with the direction used to populate the
    // materialized table. Reversing a backwards-populated table restores the
    // original key order.
    let effective_iter_dir = match (inner_iter_dir, iter_dir) {
        (IterationDirection::Forwards, IterationDirection::Forwards)
        | (IterationDirection::Backwards, IterationDirection::Backwards) => {
            IterationDirection::Forwards
        }
        (IterationDirection::Forwards, IterationDirection::Backwards)
        | (IterationDirection::Backwards, IterationDirection::Forwards) => {
            IterationDirection::Backwards
        }
    };

    // Map outer target columns to inner scan columns through result column expressions.
    let mut mapped_target = Vec::with_capacity(target.len());
    for target_col in target {
        if target_col.table_id != table_id {
            return Ok(0);
        }
        let ColumnTarget::Column(result_col_idx) = target_col.target else {
            return Ok(0);
        };
        let Some(result_col) = select_plan.result_columns.get(result_col_idx) else {
            return Ok(0);
        };
        // The outer query sees result columns of the materialized subquery, but
        // the ordering proof has to be checked against the inner scan columns.
        if subquery_columns[result_col_idx].key_collation(resolver.catalog.typer_if_any(), need)?
            != target_col.collation
        {
            return Ok(0);
        }
        let Some(mut inner_target_col) = expr_to_column_order(
            &result_col.expr,
            target_col.order,
            target_col.nulls_order,
            target_col.collation.clone(),
            &select_plan.table_references,
        ) else {
            return Ok(0);
        };
        if inner_target_col.table_id != joined_table.internal_id {
            return Ok(0);
        }
        inner_target_col.order = target_col.order;
        mapped_target.push(inner_target_col);
    }

    Ok(match &joined_table.op {
        Operation::Scan(Scan::BTreeTable { index, .. }) => {
            btree_access_order_consumed(
                joined_table,
                effective_iter_dir,
                index.as_deref(),
                &[],
                &[],
                &OrderTarget {
                    columns: mapped_target,
                    purpose: OrderTargetPurpose::EliminatesSort(EliminatesSortBy::Order),
                },
                0,
                resolver,
            )
            .consumed
        }
        Operation::Scan(Scan::Subquery { .. }) => {
            let Table::FromClauseSubquery(from_clause_subquery) = &joined_table.table else {
                return Ok(0);
            };
            subquery_intrinsic_order_consumed(
                joined_table.internal_id,
                from_clause_subquery,
                effective_iter_dir,
                &mapped_target,
                need,
                resolver,
            )?
        }
        _ => 0,
    })
}

fn expr_to_column_order(
    expr: &ast::Expr,
    order: SortOrder,
    nulls_order: Option<ast::NullsOrder>,
    collation: CollationSeq,
    tables: &TableReferences,
) -> Option<ColumnOrder> {
    let column_order = |table_id: TableInternalId, target: ColumnTarget| ColumnOrder {
        table_id,
        target,
        order,
        collation,
        nulls_order,
    };
    match expr {
        ast::Expr::Column {
            table: table_id,
            column,
            database: _database,
            is_rowid_alias: _is_rowid_alias,
        } => {
            let table = tables.find_joined_table_by_internal_id(*table_id)?;
            table.columns().get(*column)?;
            return Some(column_order(*table_id, ColumnTarget::Column(*column)));
        }
        ast::Expr::Collate(expr, _) => {
            if let ast::Expr::Column {
                table: table_id,
                column,
                database: _database,
                is_rowid_alias: _is_rowid_alias,
            } = expr.as_ref()
            {
                return Some(column_order(*table_id, ColumnTarget::Column(*column)));
            };
        }
        ast::Expr::RowId {
            table,
            database: _database,
        } => {
            return Some(column_order(*table, ColumnTarget::RowId));
        }
        _ => {}
    }
    let mask = table_mask_from_expr(expr, tables, &[]).ok()?;
    if mask.count() != 1 {
        return None;
    }
    let table_no = tables
        .joined_tables()
        .iter()
        .enumerate()
        .find_map(|(i, _)| mask.get(i).then_some(i))?;
    let table_id = tables.joined_tables()[table_no].internal_id;
    Some(column_order(
        table_id,
        ColumnTarget::Expr(expr as *const ast::Expr),
    ))
}

/// The index column values needed to check its row order.
#[derive(Clone)]
struct IndexOrderColumn<'a> {
    pos_in_table: usize,
    order: SortOrder,
    nulls_order: Option<ast::NullsOrder>,
    collation: CollationSeq,
    expr: Option<&'a ast::Expr>,
}

impl IndexOrderColumn<'_> {
    /// Return the NULL order for this scan direction.
    fn nulls_order(self, iter_dir: IterationDirection) -> ast::NullsOrder {
        let nulls_order = self
            .nulls_order
            .unwrap_or_else(|| ast::NullsOrder::default_for(self.order));
        match iter_dir {
            IterationDirection::Forwards => nulls_order,
            IterationDirection::Backwards => nulls_order.reverse(),
        }
    }
}

/// Return true when an order term names this index column.
fn target_matches_order_column(
    target_col: &ColumnOrder,
    idx_col: IndexOrderColumn<'_>,
    table_ref: &JoinedTable,
) -> bool {
    if target_col.table_id != table_ref.internal_id {
        return false;
    }
    match (&target_col.target, idx_col.expr) {
        (ColumnTarget::Column(col_no), _) => idx_col.pos_in_table == *col_no,
        (ColumnTarget::Expr(expr), Some(idx_expr)) => {
            schema_expr_is(Some(idx_expr), unsafe { &**expr }, table_ref)
        }
        _ => false,
    }
}

/// What a single-table btree access path contributes to an ORDER BY / GROUP BY
/// target. See [`btree_access_order_consumed`].
pub(super) struct OrderConsumption {
    /// How many leading order-target columns the access path satisfies.
    pub consumed: usize,
    /// True if no two rows have the same values in these columns.
    unique_prefix: bool,
}

impl OrderConsumption {
    const NONE: OrderConsumption = OrderConsumption {
        consumed: 0,
        unique_prefix: false,
    };

    pub(super) fn satisfies(
        &self,
        target: &OrderTarget,
        table_id: TableInternalId,
        allow_unique_prefix: impl FnOnce() -> bool,
    ) -> bool {
        self.consumed == target.columns.len()
            || (self.unique_prefix
                && target.columns[self.consumed..]
                    .iter()
                    .all(|column| column.table_id == table_id)
                && allow_unique_prefix())
    }
}

/// Return how many leading `order_target` columns this single-table btree
/// access path can satisfy.
///
/// This is shared by both candidate scoring and final ORDER BY / GROUP BY
/// elimination so they use the same column-matching, collation, custom-type,
/// fixed-column and hidden-rowid-suffix rules. Index columns that an equality
/// in the seek key fixes are skipped. `constraints` are all the WHERE terms of
/// the table, see [column_fixed_by_equality].
#[expect(clippy::too_many_arguments)]
pub(super) fn btree_access_order_consumed(
    table_ref: &JoinedTable,
    iter_dir: IterationDirection,
    index: Option<&Index>,
    constraint_refs: &[RangeConstraintRef],
    constraints: &[Constraint],
    order_target: &OrderTarget,
    start_col: usize,
    resolver: &Resolver,
) -> OrderConsumption {
    let target_columns = &order_target.columns[start_col..];
    // The access path can supply an order term only when a term of this
    // table comes first. Each step of the join order search asks this for
    // each table, and the first term is of another table for most of them.
    if target_columns
        .first()
        .is_none_or(|column| column.table_id != table_ref.internal_id)
    {
        // An index with no columns would make a unique prefix of no terms.
        turso_debug_assert!(index.is_none_or(|index| !index.columns.is_empty()));
        return OrderConsumption::NONE;
    }

    let rowid_alias_col = table_ref
        .table
        .columns()
        .iter()
        .position(|c| c.is_rowid_alias());

    match index {
        None => {
            // Without an index, only rowid order is available.
            let skip_fixed = |col_idx| {
                skip_fixed_order_terms(
                    target_columns,
                    col_idx,
                    table_ref,
                    constraints,
                    rowid_alias_col,
                    resolver.schema(),
                )
            };
            let rowid_col_idx = skip_fixed(0);
            let Some(rowid_target_col) = target_columns.get(rowid_col_idx) else {
                return OrderConsumption {
                    consumed: rowid_col_idx,
                    unique_prefix: false,
                };
            };
            let is_rowid = rowid_target_col.table_id == table_ref.internal_id
                && match rowid_target_col.target {
                    ColumnTarget::RowId => true,
                    ColumnTarget::Column(col_no) => rowid_alias_col == Some(col_no),
                    ColumnTarget::Expr(_) => false,
                };
            let correct_order = if iter_dir == IterationDirection::Forwards {
                rowid_target_col.order == SortOrder::Asc
            } else {
                rowid_target_col.order == SortOrder::Desc
            };
            if !(is_rowid && correct_order) {
                return OrderConsumption {
                    consumed: rowid_col_idx,
                    unique_prefix: false,
                };
            }
            OrderConsumption {
                consumed: skip_fixed(rowid_col_idx + 1),
                unique_prefix: true,
            }
        }
        Some(index) => index_columns_order_consumed(
            table_ref,
            iter_dir,
            constraint_refs,
            constraints,
            order_target,
            target_columns,
            resolver,
            index
                .columns
                .iter()
                .enumerate()
                .map(|(pos, column)| IndexOrderColumn {
                    pos_in_table: column.pos_in_table,
                    order: column.order,
                    nulls_order: column.nulls_order,
                    collation: column.collation.clone(),
                    // A virtual generated column matches only a reference
                    // to the column, as in SQLite.
                    expr: index.bound_key_expr(pos),
                }),
            index.columns.len(),
            index.has_rowid,
            rowid_alias_col,
            index.unique,
        ),
    }
}

/// Check the order supplied by a temporary index without building its columns.
fn temporary_index_order_consumed(
    table_ref: &JoinedTable,
    iter_dir: IterationDirection,
    constraint_refs: &[RangeConstraintRef],
    constraints: &[Constraint],
    order_target: &OrderTarget,
    start_col: usize,
    resolver: &Resolver,
) -> OrderConsumption {
    let target_columns = &order_target.columns[start_col..];
    if target_columns.is_empty() {
        return OrderConsumption::NONE;
    }
    let columns = table_ref.columns();
    let column_count = columns
        .iter()
        .enumerate()
        .filter(|(column_idx, _)| table_ref.column_is_used(*column_idx))
        .count();
    let rowid_alias_col = columns.iter().position(|column| column.is_rowid_alias());
    let key_columns = constraint_refs.iter().map(|constraint| {
        let column_pos = constraint
            .table_col_pos
            .expect("a temporary index key must name a table column");
        (
            column_pos,
            automatic_index_collation(&columns[column_pos], true),
        )
    });
    let other_columns = columns
        .iter()
        .enumerate()
        .filter(|(column_pos, _)| table_ref.column_is_used(*column_pos))
        .filter(|(column_pos, _)| {
            !constraint_refs
                .iter()
                .any(|constraint| constraint.table_col_pos == Some(*column_pos))
        })
        .map(|(column_pos, column)| (column_pos, automatic_index_collation(column, false)));
    let index_columns = key_columns
        .chain(other_columns)
        .map(|(column_pos, collation)| {
            let column = &columns[column_pos];
            IndexOrderColumn {
                pos_in_table: column_pos,
                order: SortOrder::Asc,
                nulls_order: None,
                collation,
                expr: column.bound_generated_expr(),
            }
        });

    index_columns_order_consumed(
        table_ref,
        iter_dir,
        constraint_refs,
        constraints,
        order_target,
        target_columns,
        resolver,
        index_columns,
        column_count,
        table_ref.table.btree().is_some_and(|table| table.has_rowid),
        rowid_alias_col,
        false,
    )
}

/// Return how many order terms these index columns supply.
#[expect(clippy::too_many_arguments)]
fn index_columns_order_consumed<'a>(
    table_ref: &JoinedTable,
    iter_dir: IterationDirection,
    constraint_refs: &[RangeConstraintRef],
    constraints: &[Constraint],
    order_target: &OrderTarget,
    target_columns: &[ColumnOrder],
    resolver: &Resolver,
    index_columns: impl Iterator<Item = IndexOrderColumn<'a>>,
    column_count: usize,
    has_rowid: bool,
    rowid_alias_col: Option<usize>,
    unique_key: bool,
) -> OrderConsumption {
    let mut col_idx = 0;
    let mut matched_columns = 0;
    let mut key_is_unique = unique_key;
    let mut index_columns = index_columns.enumerate();
    let mut unique_prefix = false;
    let target_is_rowid = |target_col: &ColumnOrder| match target_col.target {
        ColumnTarget::RowId => true,
        ColumnTarget::Column(col_no) => rowid_alias_col == Some(col_no),
        ColumnTarget::Expr(_) => false,
    };
    let skip_fixed = |col_idx| {
        skip_fixed_order_terms(
            target_columns,
            col_idx,
            table_ref,
            constraints,
            rowid_alias_col,
            resolver.schema(),
        )
    };
    loop {
        col_idx = skip_fixed(col_idx);
        let Some(target_col) = target_columns.get(col_idx) else {
            break;
        };
        let Some((idx_pos, idx_col)) = index_columns.next() else {
            break;
        };
        if target_col.table_id != table_ref.internal_id {
            break;
        }
        // An IN column does not hold one value. The search reads the IN
        // values in ascending order, so when the scan goes forwards on an ASC
        // index column, the column gives an order like a column without a
        // constraint.
        // FIXME: SQLite also reads the IN values from the last to the first,
        // for a backward scan or a DESC index column. The loop code cannot do
        // that yet, so then the column gives no order.
        if constraint_refs.iter().any(|constraint| {
            constraint.index_col_pos == idx_pos
                && constraint.is_in_key()
                && (iter_dir == IterationDirection::Backwards
                    || constraint.sort_order == SortOrder::Desc)
        }) {
            break;
        }
        let eq_prefix_usable = constraint_refs.iter().any(|constraint| {
            constraint.index_col_pos == idx_pos
                && constraint.eq.is_some()
                && !constraint.is_in_key()
        });
        if eq_prefix_usable {
            if constraint_refs.iter().any(|constraint| {
                constraint.index_col_pos == idx_pos
                    && constraint.eq.as_ref().is_some_and(|eq| eq.null_matching)
            }) {
                key_is_unique = false;
            }
            if target_matches_order_column(target_col, idx_col.clone(), table_ref) {
                if target_col.collation != idx_col.collation {
                    break;
                }
                col_idx += 1;
            }
            matched_columns += 1;
            continue;
        }

        if !target_matches_order_column(target_col, idx_col.clone(), table_ref) {
            // An index column that a WHERE equality outside the seek key fixes
            // holds one value in every row the scan returns, so the next index
            // column can supply the order of this order term. A unique key
            // allows many NULLs, so `col IS NULL` does not keep it unique.
            if idx_col.expr.is_none()
                && column_fixed_by_equality(
                    &ColumnTarget::Column(idx_col.pos_in_table),
                    &idx_col.collation,
                    table_ref,
                    constraints,
                    rowid_alias_col,
                    resolver.schema(),
                )
            {
                key_is_unique = false;
                matched_columns += 1;
                continue;
            }
            break;
        }

        if let ColumnTarget::Column(col_no) = &target_col.target {
            if let Some(col) = table_ref.table.columns().get(*col_no) {
                if col.index_order_differs_from_value_order(
                    resolver.schema(),
                    table_ref.table.is_strict(),
                ) {
                    break;
                }
            }
        }

        if target_col.collation != idx_col.collation {
            break;
        }
        let correct_order = if iter_dir == IterationDirection::Forwards {
            target_col.order == idx_col.order
        } else {
            target_col.order != idx_col.order
        };
        if !correct_order {
            break;
        }
        if !order_target.is_extremum()
            && target_can_be_null(target_col, table_ref)
            && target_col.effective_nulls_order() != idx_col.nulls_order(iter_dir)
        {
            break;
        }
        if target_is_rowid(target_col) {
            unique_prefix = true;
        }
        if target_can_be_null(target_col, table_ref) {
            key_is_unique = false;
        }
        col_idx += 1;
        matched_columns += 1;
    }
    if key_is_unique && matched_columns == column_count {
        unique_prefix = true;
    }

    // Rowid tables keep equal secondary-index keys ordered by rowid.
    if col_idx < target_columns.len() && matched_columns == column_count && has_rowid {
        let target_col = &target_columns[col_idx];
        let correct_order = if iter_dir == IterationDirection::Forwards {
            target_col.order == SortOrder::Asc
        } else {
            target_col.order == SortOrder::Desc
        };
        if target_col.table_id == table_ref.internal_id
            && target_is_rowid(target_col)
            && correct_order
        {
            col_idx = skip_fixed(col_idx + 1);
            unique_prefix = true;
        }
    }

    OrderConsumption {
        consumed: col_idx,
        unique_prefix,
    }
}

/// Return the position of the first order term at or after `col_idx` that
/// [column_fixed_by_equality] does not skip.
fn skip_fixed_order_terms(
    target_columns: &[ColumnOrder],
    mut col_idx: usize,
    table_ref: &JoinedTable,
    constraints: &[Constraint],
    rowid_alias_col: Option<usize>,
    schema: &Schema,
) -> usize {
    while target_columns.get(col_idx).is_some_and(|target_col| {
        target_col.table_id == table_ref.internal_id
            && column_fixed_by_equality(
                &target_col.target,
                &target_col.collation,
                table_ref,
                constraints,
                rowid_alias_col,
                schema,
            )
    }) {
        col_idx += 1;
    }
    col_idx
}

/// Return true when a WHERE term `col = value` or `col IS value` of the
/// table gives `target` one value under `collation` in every row. Then an
/// access path need not supply an order for an order term on `target`:
/// SQLite's `wherePathSatisfiesOrderBy` skips these terms in any position of
/// the ORDER BY or GROUP BY.
///
/// The value must read no table of this query and must not call a function
/// such as `random()`, which the loop would evaluate again for each row. The
/// term must compare with `collation`: values equal under one collation can
/// differ under another. The comparison must not convert the column's values
/// (the rule of `sqlite3IndexAffinityOk`): in a column with no affinity,
/// `y = CAST(2 AS INT)` matches 2, 2.0 and '2', and ORDER BY sorts the text
/// '2' after the numbers. The column's type must not be lossy (see
/// [Schema::column_is_lossy]): `=` compares the values its DECODE returns,
/// while ORDER BY and indexes sort the stored values, so rows that `v = 2`
/// matches can hold the different stored values '2' and '2.0'.
fn column_fixed_by_equality(
    target: &ColumnTarget,
    collation: &CollationSeq,
    table_ref: &JoinedTable,
    constraints: &[Constraint],
    rowid_alias_col: Option<usize>,
    schema: &Schema,
) -> bool {
    if let ColumnTarget::Column(col_no) = *target {
        let column = &table_ref.table.columns()[col_no];
        if schema.column_is_lossy(column, table_ref.table.is_strict()) {
            return false;
        }
    }
    constraints.iter().any(|constraint| {
        let constrains_target = match *target {
            ColumnTarget::Column(col_no) => constraint.table_col_pos == Some(col_no),
            ColumnTarget::RowId => {
                constraint.is_rowid
                    || rowid_alias_col.is_some_and(|alias| constraint.table_col_pos == Some(alias))
            }
            ColumnTarget::Expr(_) => false,
        };
        let column_affinity = match constraint.table_col_pos {
            Some(col_no) => table_ref.table.columns()[col_no].comparison_affinity(),
            None => Affinity::Integer,
        };
        constrains_target
            && matches!(
                constraint.operator.as_ast_operator(),
                Some(ast::Operator::Equals | ast::Operator::Is)
            )
            && constraint.lhs_mask.is_empty()
            && !constraint.constraining_expr_is_volatile
            && constraint.collation.as_ref() == Some(collation)
            && constraint.satisfies_index_affinity(column_affinity)
    })
}

fn target_can_be_null(target_col: &ColumnOrder, table_ref: &JoinedTable) -> bool {
    match target_col.target {
        ColumnTarget::RowId => false,
        ColumnTarget::Column(col_no) => !table_ref.table.columns()[col_no].notnull(),
        ColumnTarget::Expr(_) => true,
    }
}
