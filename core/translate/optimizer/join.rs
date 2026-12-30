use crate::{turso_assert_eq, turso_assert_greater_than, turso_debug_assert};
use rustc_hash::{FxHashMap as HashMap, FxHashSet as HashSet};

use smallvec::SmallVec;
use std::cell::Cell;

use crate::ast::{Operator, SubqueryType, TableInternalId};

use super::{
    access_method::{add_where_cost, AccessMethod, AccessMethodSearch},
    cardinality::JoinCardinality,
    constraints::{usable_constraints_for_lhs_mask, TableConstraints},
    cost_params::CostModelParams,
    multi_index::MultiIndexTableWork,
    order::OrderTarget,
    AvailableIndexes, IndexMethodCandidate,
};
use crate::alloc::{TryClone, TursoIteratorExt};
use crate::translate::plan::BitSet;
use crate::{
    schema::Schema,
    stats::AnalyzeStats,
    translate::{
        emitter::Resolver,
        expr::expr_references_subquery_id,
        optimizer::{
            access_method::{
                estimate_hash_join_cost, materialized_subquery_seek_cost,
                seek_key_has_hash_join_key, tables_in_hashable_equal_test,
                try_hash_join_access_method, AccessMethodParams,
            },
            cost::{
                estimate_rows_per_seek, estimate_scan_cost, index_access_is_unique_point_lookup,
                rows_per_leaf_page_for_index, where_expr_steps, AnalyzeCtx, Cost, IndexInfo,
                RowCountEstimate, StatementTables, TableRows,
            },
        },
        plan::{
            HashJoinKey, HashJoinType, JoinInfo, JoinOrderMember, JoinOrigin, JoinedTable,
            NonFromClauseSubquery, SubqueryOrigin, SubqueryState, TableReferences, WhereTerm,
        },
        planner::{expr_reads_an_outer_query, table_mask_from_expr, TableMask},
    },
    Result,
};

#[derive(Clone, Copy)]
/// The inputs of the planning of the table reads of one statement. They are
/// the same for each table and for each join order, so the join order search
/// and the access method search read them from here.
pub(crate) struct JoinPlanningContext<'a> {
    pub(super) maybe_order_target: Option<&'a OrderTarget>,
    /// Stop growing a join plan after it costs more than another query form.
    pub(super) cost_limit: Option<Cost>,
    /// Whether this table read may build an automatic index.
    pub(super) allow_automatic_index: bool,
    pub(super) resolver: &'a Resolver<'a>,
    pub schema: &'a Schema,
    pub(super) analyze_stats: &'a AnalyzeStats,
    pub(super) available_indexes: &'a AvailableIndexes,
    pub(super) table_references: &'a TableReferences,
    pub(super) subqueries: &'a [NonFromClauseSubquery],
    /// The WHERE terms. The constraints of a table give positions in these
    /// terms.
    pub(super) where_clause: &'a [WhereTerm],
    pub params: &'a CostModelParams,
    /// The cache that the tables of the statement share.
    pub(super) statement_tables: StatementTables,
}

// Upper bound on rowids to materialize for a hash build input.
// This is a safety limit, not a cost tuning parameter.
const MAX_MATERIALIZED_BUILD_ROWS: f64 = 200_000.0;

/// Estimate how much the `WHERE` terms cut the row count: the terms that give
/// a constraint to a table, and for which `include` is true. `selectivity_of`
/// gives the selectivity of a constraint.
///
/// Some callers skip a term because they need the count before that term runs.
#[expect(clippy::too_many_arguments)]
pub(super) fn constraint_output_multipliers_for(
    planning_context: &JoinPlanningContext,
    rhs_constraints: &TableConstraints,
    lhs_mask: &TableMask,
    rhs_self_mask: TableMask,
    consumed_where_terms: &BitSet<usize>,
    skipped_where_terms: &BitSet<usize>,
    include: impl Fn(&super::constraints::Constraint) -> bool,
    selectivity_of: impl Fn(&super::constraints::Constraint) -> f64,
) -> f64 {
    let JoinPlanningContext {
        where_clause,
        params,
        ..
    } = *planning_context;
    let mut multiplier = 1.0;
    let mut bounds: SmallVec<[(Option<usize>, bool, bool); 4]> = SmallVec::new();

    let record_bound = |bounds: &mut SmallVec<[(Option<usize>, bool, bool); 4]>,
                        dominated_col: Option<usize>,
                        is_lower: bool,
                        is_upper: bool| {
        if !(is_lower || is_upper) {
            return;
        }
        if let Some(entry) = bounds.iter_mut().find(|(col, _, _)| *col == dominated_col) {
            entry.1 |= is_lower;
            entry.2 |= is_upper;
        } else {
            bounds.push((dominated_col, is_lower, is_upper));
        }
    };

    for constraint in rhs_constraints.constraints.iter().filter(|constraint| {
        (lhs_mask.contains_all_set_bits_of(&constraint.lhs_mask)
            || constraint.lhs_mask == rhs_self_mask
            || constraint.lhs_mask.is_empty())
            && !consumed_where_terms.get(constraint.where_clause_pos.0)
            && !skipped_where_terms.get(constraint.where_clause_pos.0)
            && !where_clause[constraint.where_clause_pos.0].consumed
            && include(constraint)
    }) {
        multiplier *= selectivity_of(constraint);

        let dominated_col = constraint.table_col_pos;
        let is_lower = matches!(
            constraint.operator.as_ast_operator(),
            Some(Operator::Greater | Operator::GreaterEquals)
        );
        let is_upper = matches!(
            constraint.operator.as_ast_operator(),
            Some(Operator::Less | Operator::LessEquals)
        );
        record_bound(&mut bounds, dominated_col, is_lower, is_upper);
    }

    for (_, has_lower, has_upper) in &bounds {
        if *has_lower && *has_upper {
            multiplier *= params.closed_range_selectivity_factor;
        }
    }

    multiplier
}

/// The number of rows that the outer join of `rhs_table` gives for each row
/// of the join of the tables of `lhs_mask`.
///
/// `rows_before_on_terms` is the number of rows of the table that match an
/// input row before the ON terms of the join, except for the terms of
/// `consumed_where_terms`: this number has their selectivity. The function
/// uses a constraint of a term that is not an ON term of the join only if
/// `counts_where_term` is true for it. `selectivity_of` gives the selectivity
/// of a constraint.
#[expect(clippy::too_many_arguments)]
pub(super) fn outer_join_rows_per_input(
    planning_context: &JoinPlanningContext,
    rows_before_on_terms: f64,
    rhs_constraints: &TableConstraints,
    lhs_mask: &TableMask,
    rhs_mask: TableMask,
    rhs_table: &JoinedTable,
    consumed_where_terms: &BitSet<usize>,
    counts_where_term: impl Fn(&super::constraints::Constraint) -> bool,
    selectivity_of: impl Fn(&super::constraints::Constraint) -> f64 + Copy,
) -> f64 {
    let where_clause = planning_context.where_clause;
    let is_on_term = |constraint: &super::constraints::Constraint| {
        where_clause[constraint.where_clause_pos.0]
            .origin
            .join_origin()
            == Some(JoinOrigin::Outer(rhs_table.internal_id))
    };
    let on_selectivity = constraint_output_multipliers_for(
        planning_context,
        rhs_constraints,
        lhs_mask,
        rhs_mask.clone(),
        consumed_where_terms,
        &Default::default(),
        is_on_term,
        selectivity_of,
    );
    let matching_rows_per_input = rows_before_on_terms * on_selectivity;
    // Statistics give an average match count, but not its distribution.
    // A Poisson model estimates the chance that an input row has no match.
    let unmatched_probability = (-matching_rows_per_input).exp();
    let outer_join_rows_per_input = matching_rows_per_input + unmatched_probability;

    let selects_unmatched_rows = |constraint: &super::constraints::Constraint| {
        if is_on_term(constraint)
            || !matches!(constraint.operator.as_ast_operator(), Some(Operator::Is))
        {
            return false;
        }
        matches!(
            constraint.get_constraining_expr_ref(where_clause),
            crate::ast::Expr::Literal(crate::ast::Literal::Null)
        ) && constraint.table_col_pos.is_some_and(|column_pos| {
            rhs_table
                .table
                .get_column_at(column_pos)
                .is_some_and(|column| column.is_rowid_alias() || column.notnull())
        })
    };
    let selects_only_unmatched_rows = rhs_constraints.constraints.iter().any(|constraint| {
        !consumed_where_terms.get(constraint.where_clause_pos.0)
            && selects_unmatched_rows(constraint)
    });
    let where_selectivity = constraint_output_multipliers_for(
        planning_context,
        rhs_constraints,
        lhs_mask,
        rhs_mask,
        consumed_where_terms,
        &Default::default(),
        |constraint| {
            !is_on_term(constraint)
                && !selects_unmatched_rows(constraint)
                && counts_where_term(constraint)
        },
        selectivity_of,
    );
    let rows_per_input = if selects_only_unmatched_rows {
        unmatched_probability
    } else {
        outer_join_rows_per_input
    };
    rows_per_input * where_selectivity
}

/// Count calls to each subquery when all of its outer tables have been read.
fn count_subquery_calls_after_join(
    planning_context: &JoinPlanningContext,
    cardinality: &JoinCardinality,
    prior_tables: &TableMask,
    new_table_number: usize,
    method: &AccessMethod,
) -> Result<SmallVec<[(TableInternalId, f64); 2]>> {
    let JoinPlanningContext {
        table_references,
        subqueries,
        where_clause,
        ..
    } = *planning_context;
    let mut current_tables = prior_tables.clone();
    current_tables.set(new_table_number)?;

    let mut subquery_calls = SmallVec::new();

    for subquery in subqueries.iter().filter(|subquery| subquery.correlated) {
        let SubqueryState::Unevaluated {
            plan: Some(inner_plan),
        } = &subquery.state
        else {
            continue;
        };
        let mut required_tables = TableMask::default();
        for table_id in inner_plan.used_outer_query_ref_ids() {
            let Some(table_number) = table_references
                .joined_tables()
                .iter()
                .position(|table| table.internal_id == table_id)
            else {
                continue;
            };
            required_tables.set(table_number)?;
        }
        if required_tables.is_empty()
            || !current_tables.contains_all_set_bits_of(&required_tables)
            || prior_tables.contains_all_set_bits_of(&required_tables)
        {
            continue;
        }

        let first_subquery_term = where_clause.iter().enumerate().find_map(|(index, term)| {
            expr_references_subquery_id(&term.expr, subquery.internal_id).then_some(index)
        });
        // A WHERE term cannot cut the call count for a subquery in that term
        // or in an earlier term. Terms before it may cut the count. Two kinds
        // of later terms also cut it: the loops of the earlier tables apply
        // the terms that do not read the new table, and the access method of
        // the new table applies the terms that it uses before the loop reads
        // a row.
        let mut skipped_where_terms = BitSet::default();
        if let Some(first) = first_subquery_term {
            for (index, term) in where_clause.iter().enumerate().skip(first) {
                if !method.consumed_where_terms.get(index)
                    && table_mask_from_expr(&term.expr, table_references, subqueries)?
                        .get(new_table_number)
                {
                    skipped_where_terms.set(index)?;
                }
            }
        }
        let rows = cardinality.rows_without(&current_tables, &skipped_where_terms)?;
        subquery_calls.push((subquery.internal_id, rows.max(1.0)));
    }

    Ok(subquery_calls)
}

#[derive(Clone)]
pub(super) struct CorrelatedSubqueryEstimate {
    pub(super) subquery_id: TableInternalId,
    pub(super) calls: f64,
    pub(super) eval_after_table: Option<TableInternalId>,
}

/// Count subquery calls for the chosen join plan.
pub(super) fn count_subquery_calls_for_plan(
    planning_context: &JoinPlanningContext,
    cardinality: &JoinCardinality,
    plan: &JoinN,
    access_methods: &[AccessMethod],
    constraints: &[TableConstraints],
) -> Result<SmallVec<[CorrelatedSubqueryEstimate; 2]>> {
    let JoinPlanningContext {
        table_references,
        subqueries,
        where_clause,
        ..
    } = *planning_context;
    let joined_tables = table_references.joined_tables();
    if !subqueries.iter().any(|subquery| subquery.correlated) {
        return Ok(SmallVec::new());
    }

    let mut estimates = SmallVec::<[CorrelatedSubqueryEstimate; 2]>::new();
    let mut prior_tables = TableMask::default();

    for (loop_index, (table_number, access_method_index)) in plan.data.iter().enumerate() {
        let method = &access_methods[*access_method_index];
        let calls = count_subquery_calls_after_join(
            planning_context,
            cardinality,
            &prior_tables,
            *table_number,
            method,
        )?;
        for (subquery_id, calls) in calls {
            let mut estimate = CorrelatedSubqueryEstimate {
                subquery_id,
                calls,
                eval_after_table: None,
            };
            if subqueries
                .iter()
                .find(|subquery| subquery.internal_id == subquery_id)
                .is_some_and(|subquery| can_defer_where_subquery(subquery, where_clause))
            {
                for (later_loop, rows) in plan
                    .prefix_cardinalities
                    .iter()
                    .copied()
                    .enumerate()
                    .skip(loop_index + 1)
                {
                    // A loop computes its seek keys before it reads a row, so
                    // the subquery must run before a loop whose table a term
                    // with the subquery constrains.
                    let later_table_number = plan.data[later_loop].0;
                    if constraints[later_table_number]
                        .constraints
                        .iter()
                        .any(|constraint| {
                            expr_references_subquery_id(
                                &where_clause[constraint.where_clause_pos.0].expr,
                                subquery_id,
                            )
                        })
                    {
                        break;
                    }
                    // A semi/anti join loop cannot host the filter: inside an
                    // anti join loop, a failed filter looks like a missing
                    // match, which emits the outer row instead of rejecting it.
                    let later_table = &joined_tables[later_table_number];
                    if later_table
                        .join_info
                        .as_ref()
                        .is_some_and(|join_info| join_info.is_semi_or_anti())
                    {
                        continue;
                    }
                    if rows < estimate.calls {
                        estimate.calls = rows.max(1.0);
                        estimate.eval_after_table = Some(later_table.internal_id);
                    }
                }
            }
            estimates.push(estimate);
        }
        prior_tables.set(*table_number)?;
    }
    Ok(estimates)
}

fn can_defer_where_subquery(subquery: &NonFromClauseSubquery, where_clause: &[WhereTerm]) -> bool {
    if subquery.origin != SubqueryOrigin::SelectWhere
        || !matches!(subquery.query_type, SubqueryType::Exists { .. })
    {
        return false;
    }
    let mut found = false;
    for term in where_clause
        .iter()
        .filter(|term| expr_references_subquery_id(&term.expr, subquery.internal_id))
    {
        if term.origin.is_outer_join() {
            return false;
        }
        found = true;
    }
    found
}

/// Represents an n-ary join, anywhere from 1 table to N tables.
#[derive(Debug, Clone)]
pub struct JoinN {
    /// Tuple: (table_number, access_method_index)
    pub data: SmallVec<[(usize, usize); JOIN_TABLES_INLINE]>,
    /// The estimated number of rows returned by joining these n tables together.
    pub(super) output_cardinality: f64,
    /// Estimated execution cost of this N-ary join.
    pub(super) cost: Cost,
    /// Estimated output rows after each table access in `data`.
    pub(super) prefix_cardinalities: SmallVec<[f64; JOIN_TABLES_INLINE]>,
    /// Whether the last tables of `data` run as a nested plan
    /// ([join_lhs_and_nested]). The rows of such tables come from a
    /// temporary index, so the last table cannot be the build table of a
    /// hash join.
    pub(super) ends_with_nested_plan: bool,
}

/// The number of tables for which a [JoinN] keeps its data without a heap
/// allocation. The join search makes a [JoinN] for each join order that it
/// tries, and most joins have at most this many tables.
pub(super) const JOIN_TABLES_INLINE: usize = 8;

struct WhereTermInfo {
    table_mask: TableMask,
    extra_steps: usize,
    equal_tables: Option<(TableInternalId, TableInternalId, Option<TableInternalId>)>,
    /// Whether the term reads a table of an outer query. It is found the first
    /// time that a hash join candidate needs it, because most searches have no
    /// such candidate.
    reads_an_outer_query: Cell<Option<bool>>,
}

/// What the join order search reads about the `WHERE` terms. The search does
/// not change the terms, so this is built once for each search.
pub(super) struct WhereTermsInfo {
    /// One entry for each `WHERE` term, in the same order. Most searches have
    /// one term, so the list keeps the entry of one term inline.
    terms: SmallVec<[WhereTermInfo; 1]>,
    /// For each table, the union of the table masks of the terms that read it.
    /// Most searches have one table, so the list keeps one entry inline.
    pub(super) table_connections: SmallVec<[TableMask; 1]>,
    /// The unconsumed terms that do more work than one simple condition.
    terms_with_extra_work: Vec<ExtraWorkTerm>,
}

/// What [ready_where_work] reads about a `WHERE` term that does more work
/// than one simple condition. The search reads it for each join order that it
/// tries, so it is kept here, and not read from the larger [WhereTerm] and
/// [WhereTermInfo] each time.
struct ExtraWorkTerm {
    /// The position of the term in the `WHERE` clause.
    term_idx: usize,
    /// The [WhereTermInfo::extra_steps] of the term.
    extra_steps: usize,
    /// The table whose outer join the term belongs to, if any.
    outer_table: Option<TableInternalId>,
    /// The [WhereTermInfo::table_mask] of the term.
    table_mask: TableMask,
}

impl JoinN {
    pub(super) fn table_numbers(&self) -> impl Iterator<Item = usize> + use<'_> {
        self.data.iter().map(|(table_number, _)| *table_number)
    }

    pub(super) fn best_access_methods(&self) -> impl Iterator<Item = usize> + use<'_> {
        self.data
            .iter()
            .map(|(_, access_method_index)| *access_method_index)
    }
}

/// The inputs of one join order search. The search does not change them, so
/// the search functions read them from here.
#[derive(Clone, Copy)]
pub(super) struct JoinSearch<'a, 'p> {
    pub(super) joined_tables: &'a [JoinedTable],
    pub(super) initial_input_cardinality: f64,
    pub(super) planning_context: JoinPlanningContext<'p>,
    /// The constraints of each table, in the order of `joined_tables`.
    pub(super) constraints: &'a [TableConstraints],
    pub(super) base_table_rows: &'a [RowCountEstimate],
    /// The costs of each table that depend only on its row count, in the
    /// order of `base_table_rows`.
    pub(super) table_rows: &'a [TableRows],
    pub(super) multi_index_work: &'a [MultiIndexTableWork<'p>],
    pub(super) where_terms: &'a WhereTermsInfo,
    pub(super) index_method_candidates: &'a [IndexMethodCandidate],
    /// The estimate of the rows of each join of the tables.
    pub(super) cardinality: &'a JoinCardinality<'a, 'p>,
}

/// The inputs of a join of the tables of `lhs_mask` with a right table that do
/// not depend on the plan of these tables.
#[derive(Clone, Copy)]
pub(super) struct JoinStep<'a> {
    /// The tables of the LHS.
    pub(super) lhs_mask: &'a TableMask,
    /// The terms that [ready_where_work] gives for these tables and the right
    /// table.
    pub(super) ready_where: &'a [(usize, usize)],
    /// The estimate of [JoinCardinality] for the rows of the join of these
    /// tables and the right table.
    pub(super) output_rows: f64,
}

/// Join n-1 tables with the n'th table, which is the last table of `join_order`.
/// Returns None if the plan is worse than the provided cost upper bound or if no valid access method is found.
/// Also returns None for a plan below the upper bound that does not cost less than
/// `replace_cost`: the caller drops such a plan, so it is not made.
///
/// `step` holds the inputs that do not depend on the plan of the LHS. They are
/// the same for each plan of the same tables, so the callers make them once for
/// all these plans.
///
/// Hash-joins:
/// - We only consider hash join once there is a non-empty LHS.
/// - The build side is the most recently joined table (left-deep hash join); the RHS is the probe.
/// - We avoid hash-join shapes that would drop build-side filters unless we can preserve them
///   via materialized build rowids.
/// - Probe->build chaining is only allowed when the build input is materialized from the
///   join prefix; rebuilding from the full table would ignore prior join filters.
pub(super) fn join_lhs_and_rhs(
    search: &JoinSearch,
    lhs: Option<&JoinN>,
    step: JoinStep,
    join_order: &[JoinOrderMember],
    access_methods_arena: &mut Vec<AccessMethod>,
    cost_upper_bound: Cost,
    replace_cost: Cost,
) -> Result<Option<JoinN>> {
    let JoinSearch {
        joined_tables,
        initial_input_cardinality,
        ref planning_context,
        constraints: all_constraints,
        base_table_rows,
        table_rows,
        multi_index_work,
        where_terms,
        index_method_candidates,
        cardinality,
    } = *search;
    let JoinPlanningContext {
        table_references,
        subqueries,
        where_clause,
        params,
        ..
    } = *planning_context;
    let JoinStep {
        lhs_mask,
        ready_where,
        output_rows,
    } = step;
    // The input cardinality for this join is the output cardinality of the previous join.
    // For example, in a 2-way join, if the left table has 1000 rows, and the right table will return 2 rows for each of the left table's rows,
    // then the output cardinality of the join will be 2000.
    let input_cardinality = lhs.map_or(initial_input_cardinality, |l| l.output_cardinality);

    let rhs_table_number = join_order.last().unwrap().original_idx;
    let rhs_table_reference = &joined_tables[rhs_table_number];
    let rhs_constraints = &all_constraints[rhs_table_number];
    let rhs_table_rows = table_rows
        .get(rhs_table_number)
        .copied()
        .unwrap_or_else(|| TableRows::new(RowCountEstimate::hardcoded_fallback(params), params));
    let rhs_base_rows = rhs_table_rows.rows;
    turso_debug_assert!(lhs.map_or(lhs_mask.is_empty(), |lhs| {
        lhs.data.len() == lhs_mask.count()
            && lhs.table_numbers().all(|table_no| lhs_mask.get(table_no))
    }));

    turso_assert_eq!(
        join_order.last().unwrap().table_id,
        rhs_table_reference.internal_id
    );
    let search = AccessMethodSearch {
        planning_context,
        rhs_table: rhs_table_reference,
        rhs_constraints,
        lhs_mask,
        join_order,
        ready_where,
        input_cardinality,
        table_rows: rhs_table_rows,
        multi_index_work: Some(&multi_index_work[rhs_table_number]),
        key_containment: lhs.and_then(|_| {
            cardinality.key_containment(rhs_table_number, lhs_mask, input_cardinality, output_rows)
        }),
    };
    let Some(mut best_access_method) = search.find_best_access_method()? else {
        return Ok(None);
    };

    let lhs_cost = lhs.map_or(Cost(0.0), |l| l.cost);
    // If we have a previous table, consider hash join as an alternative
    add_where_cost(
        &mut best_access_method,
        ready_where,
        input_cardinality,
        params,
    );

    let has_join_constraint = lhs.is_some()
        && tables_are_connected(lhs_mask, rhs_table_number, &where_terms.table_connections);
    if lhs.is_some() && !has_join_constraint {
        // Penalize cross products so we don't introduce a table before it can join.
        let effective_rhs_rows = cardinality.rows_of_table(rhs_table_number)?;
        let cross_cost = (input_cardinality) * effective_rhs_rows;
        best_access_method.cost = best_access_method.cost + Cost(cross_cost);
    }

    // If we already have a non-empty LHS (at least one table has been joined),
    // consider a hash-join alternative for the current RHS. This is a left-deep
    // join: the last table in the LHS becomes the build side, and the new RHS
    // table is the probe side. We only allow hash joins when:
    //
    // - The would-be build table is accessed via a scan, or we can preserve its
    //   filters by materializing rowids.
    // - The best access method costs more than one scan of the probe table.
    // - The build table has no remaining constraints from prior tables that are
    //   not already consumed as hash-join keys in earlier hash joins.
    if let Some(lhs) = lhs {
        let rhs_table_idx = join_order.last().unwrap().original_idx;
        let last_lhs_table_idx = join_order[join_order.len() - 2].original_idx;

        // A hash join scans the probe table one time or more
        // ([estimate_hash_join_cost]). Thus it cannot cost less than an
        // access method that costs at most one scan of the probe table, and
        // the cost decides in each other case.
        let hash_join_cannot_cost_less =
            best_access_method.cost <= estimate_scan_cost(*rhs_base_rows, 1.0, params);
        // The two tables of the equality term at `index`, if the term can be
        // a key of a hash join with the RHS as the probe table.
        let equal_term = |index: usize| {
            let (left, right, owner) = where_terms.terms[index].equal_tables?;
            // An outer join condition belongs to that join only.
            owner
                .is_none_or(|owner| owner == rhs_table_reference.internal_id)
                .then_some((index, left, right))
        };
        // try_hash_join_access_method makes no hash join when an index of the
        // RHS can seek a join key. The seek key of the best access method
        // shows this without the checks of the build table.
        let hash_join_is_refused = hash_join_cannot_cost_less
            || lhs.ends_with_nested_plan
            || match &best_access_method.params {
                AccessMethodParams::BTreeTable {
                    build_index: false,
                    constraint_refs,
                    ..
                } => seek_key_has_hash_join_key(
                    &joined_tables[last_lhs_table_idx],
                    rhs_table_reference,
                    rhs_constraints,
                    constraint_refs,
                    where_clause,
                    equal_term,
                ),
                _ => false,
            };
        let rhs_builds_index = matches!(
            best_access_method.params,
            AccessMethodParams::BTreeTable {
                build_index: true,
                ..
            }
        );
        let log_hash_join_checks = tracing::enabled!(tracing::Level::DEBUG);
        // The probe table must NOT be the build table of any earlier hash join,
        // otherwise we would need to re-probe a table that is already being
        // produced by a hash build.
        // When a hash join is refused, only the debug log reads this value.
        // Thus the access methods of the LHS are read only when a hash join
        // is possible or the log is on.
        let arena = &access_methods_arena;
        let probe_table_is_prior_build = (!hash_join_is_refused || log_hash_join_checks)
            && lhs.data.iter().any(|(_, am_idx)| {
                arena.get(*am_idx).is_some_and(|am| {
                    if let AccessMethodParams::HashJoin {
                        build_table_idx, ..
                    } = &am.params
                    {
                        *build_table_idx == rhs_table_idx
                    } else {
                        false
                    }
                })
            });
        // Without these two conditions, allow_hash_join below is false for
        // every build table, and the checks of the build table only give
        // values to the debug log.
        let hash_join_is_possible = !hash_join_is_refused && !probe_table_is_prior_build;

        for build_table_idx in lhs_mask {
            if !hash_join_is_possible && !log_hash_join_checks {
                break;
            }
            if build_table_idx != last_lhs_table_idx {
                continue;
            }
            // A hash join needs an equality term of the build table and the
            // probe table, and such a term reads both tables. Without a term
            // that reads both, try_hash_join_access_method finds no join keys,
            // and the checks below only give values to the debug log.
            if !log_hash_join_checks
                && !where_terms.table_connections[build_table_idx].get(rhs_table_idx)
            {
                break;
            }
            let build_table = &joined_tables[build_table_idx];
            let build_has_rowid = build_table.btree().is_some_and(|btree| btree.has_rowid);
            let build_access_method = lhs
                .data
                .iter()
                .find(|(table_no, _)| *table_no == build_table_idx)
                .and_then(|(_, am_idx)| access_methods_arena.get(*am_idx));

            // A constrained build read must keep its selected rows.
            let build_access_method_uses_constraints = build_access_method.is_some_and(|method| {
                matches!(
                    &method.params,
                    AccessMethodParams::BTreeTable {
                        build_index,
                        constraint_refs,
                        ..
                    } if *build_index || !constraint_refs.is_empty()
                )
            });

            let build_constraints = &all_constraints[build_table_idx];
            let build_base_rows = base_table_rows
                .get(build_table_idx)
                .copied()
                .unwrap_or_else(|| RowCountEstimate::hardcoded_fallback(params));
            // The estimate of a join has the rows of the build table that its
            // own conditions keep. With this number, the cost of the hash join
            // and the cost of the other access methods count the same rows.
            let build_cardinality = cardinality.rows_of_table(build_table_idx)?;
            let probe_cardinality = *rhs_base_rows;

            let prior_mask = {
                let mut mask = lhs_mask.try_clone()?;
                mask.clear(build_table_idx);
                mask
            };
            let prior_constraint_selectivity =
                build_prior_constraint_selectivity(build_constraints, &prior_mask);
            let probe_multiplier = if lhs.data.len() == 1 && lhs.data[0].0 == build_table_idx {
                1.0
            } else {
                let join_selectivity = prior_constraint_selectivity.clamp(0.0, 1.0);
                let denom = (build_cardinality * join_selectivity).max(1.0);
                (input_cardinality / denom).max(1.0)
            };

            // The build table must NOT have any constraints from prior tables that won't be
            // consumed as hash-join keys. When a table becomes a hash build table, its
            // cursor is exhausted after building. If there are constraints like
            // `prior.x = build.x` that aren't part of the build & probe hash join, they
            // can't be evaluated because the build cursor is no longer positioned.
            //
            // HOWEVER: If the constraint references only tables that are the BUILD side
            // of earlier hash joins where this proposed build table was the PROBE, then
            // that equality is already used as a hash-join key. In that case, when we
            // later SeekRowid into the build table for that earlier join, the cursor is
            // correctly positioned and the constraint is effectively "consumed".
            //
            // Example:
            // `SELECT... items JOIN products ON items.name = products.name JOIN order_items ON products.price = order_items.price`:
            // - First hash join: items(build) - products(probe)
            // - When considering: products(build) - order_items(probe)
            // - products has constraint from items, BUT items is build of an earlier hash join where products was probe
            // - So the constraint IS consumed, and products cursor IS positioned via SeekRowid
            // Get the set of tables that are build tables for hash joins where build_table_idx was probe
            let prior_hash_build_mask: TableMask = {
                let arena = &access_methods_arena;
                lhs.data
                    .iter()
                    .filter_map(|(_, am_idx)| {
                        arena.get(*am_idx).and_then(|am| {
                            if let AccessMethodParams::HashJoin {
                                build_table_idx: prior_build_table_idx,
                                probe_table_idx,
                                ..
                            } = &am.params
                            {
                                if *probe_table_idx == build_table_idx {
                                    Some(*prior_build_table_idx)
                                } else {
                                    None
                                }
                            } else {
                                None
                            }
                        })
                    })
                    .try_collect()?
            };

            let build_has_prior_constraints = {
                build_constraints.constraints.iter().any(|c| {
                    // Check if this constraint references prior tables that are NOT already
                    // handled by a hash join where we were the probe table
                    if !c.lhs_mask.intersects(&prior_mask) {
                        return false; // Constraint doesn't reference prior tables
                    }
                    // Check if ALL referenced prior tables are already hash-joined with us as probe
                    // If so, the constraint is consumed and we're OK
                    for table_idx in 0..64 {
                        if c.lhs_mask.get(table_idx)
                            && prior_mask.get(table_idx)
                            && !prior_hash_build_mask.get(table_idx)
                        {
                            // This prior table is NOT handled by a hash join, constraint not consumed
                            return true;
                        }
                    }
                    false // All referenced prior tables are hash-joined
                })
            };

            // If this build table was already a probe in a prior hash join, scanning it again
            // for a hash build would ignore the prior join filters. The planner disallows
            // probe-to-build chaining, even with materialization.
            let build_table_is_prior_probe = lhs.data.iter().any(|(_, am_idx)| {
                let arena = &access_methods_arena;
                arena.get(*am_idx).is_some_and(|am| {
                    if let AccessMethodParams::HashJoin {
                        probe_table_idx, ..
                    } = &am.params
                    {
                        *probe_table_idx == build_table_idx
                    } else {
                        false
                    }
                })
            });
            // Avoid probe->build chaining across outer-join boundaries.
            let prefix_has_outer = join_order
                .iter()
                .take(join_order.len().saturating_sub(1))
                .any(|member| member.is_outer);
            let chaining_across_outer = build_table_is_prior_probe && prefix_has_outer;

            // Hash joins are safe only if we won't drop build-side filters:
            // - If the build scan is unconstrained, we can build directly.
            // - If there are prior/self constraints, we need materialization to preserve them.
            // Full index scans are treated as unconstrained for hash-join eligibility.
            //
            // We intentionally do NOT (yet) allow a table that is already the probe side of
            // a hash join to become the build side of another hash join; the second hash join
            // would rebuild from ALL rows of the middle table, not just the matching rows from the first.
            let build_am_is_plain_table_scan = build_access_method.is_some_and(|method| {
                matches!(
                    &method.params,
                    AccessMethodParams::BTreeTable {
                        build_index,
                        constraint_refs,
                        ..
                    } if !build_index && constraint_refs.is_empty()
                )
            });
            let build_read_is_in_seek = matches!(
                build_access_method.map(|method| &method.params),
                Some(AccessMethodParams::InSeek { .. })
            );
            let build_read_is_unique_seek = build_access_method.is_some_and(|method| {
                matches!(
                    &method.params,
                    AccessMethodParams::BTreeTable {
                        index,
                        build_index: false,
                        constraint_refs,
                        ..
                    } if index_access_is_unique_point_lookup(index.as_deref(), constraint_refs)
                )
            });
            // Rows from earlier tables can contain the same key many times.
            // Therefore, the number of distinct build keys cannot exceed either input.
            let max_distinct_build_keys = if lhs.data.len() > 1 && build_read_is_unique_seek {
                input_cardinality.min(*build_base_rows)
            } else {
                *build_base_rows
            };
            let hash_can_replace_build_index =
                can_replace_build_index_with_hash(rhs_constraints, build_read_is_in_seek);

            // The unmatched-right pass can set every earlier table cursor to NULL.
            // Hash materialization makes these values independent of that cursor state.
            let build_is_left_of_right_or_full_join =
                joined_tables.iter().skip(build_table_idx + 1).any(|table| {
                    table
                        .join_info
                        .as_ref()
                        .is_some_and(JoinInfo::keeps_right_rows)
                });

            // Eligibility gate. Probe->build chaining is only allowed when the
            // build input is materialized from the join prefix.
            let allow_hash_join = !hash_join_is_refused
                && !probe_table_is_prior_build
                && (!build_has_prior_constraints || build_has_rowid)
                && !chaining_across_outer
                && !build_is_left_of_right_or_full_join
                // A hash join computes its keys from rows before the loop
                // checks their row-level security filter.
                && build_table.row_filter.is_none()
                && rhs_table_reference.row_filter.is_none();

            tracing::debug!(
                lhs_table = build_table.table.name(),
                rhs_table = rhs_table_reference.table.name(),
                allow_hash_join,
                hash_join_cannot_cost_less,
                hash_join_is_refused,
                rhs_builds_index,
                hash_can_replace_build_index,
                build_read_is_unique_seek,
                probe_table_is_prior_build,
                build_table_is_prior_probe,
                chaining_across_outer,
                build_am_is_plain_table_scan,
                build_has_rowid,
                build_is_left_of_right_or_full_join,
                "hash-join eligibility check"
            );
            if allow_hash_join {
                let lhs_constraints = build_constraints;
                if let Some(hash_join_method) = try_hash_join_access_method(
                    build_table,
                    rhs_table_reference,
                    build_table_idx,
                    rhs_table_idx,
                    lhs_constraints,
                    rhs_constraints,
                    lhs_mask,
                    where_clause,
                    (0..where_terms.terms.len()).filter_map(equal_term),
                    max_distinct_build_keys,
                    build_cardinality,
                    probe_cardinality,
                    probe_multiplier,
                    hash_can_replace_build_index,
                    subqueries,
                    joined_tables,
                    params,
                )? {
                    let mut hash_join_method = hash_join_method;
                    let mut hash_join_allowed = true;
                    let mem_budget = match &hash_join_method.params {
                        AccessMethodParams::HashJoin { mem_budget, .. } => *mem_budget,
                        _ => unreachable!("hash join params expected"),
                    };
                    if let AccessMethodParams::HashJoin {
                        materialize_build_input,
                        use_bloom_filter,
                        join_keys,
                        join_type,
                        ..
                    } = &mut hash_join_method.params
                    {
                        let needs_materialization = build_has_uncovered_prior_constraints(
                            lhs_constraints,
                            join_keys,
                            &prior_mask,
                            &prior_hash_build_mask,
                        ) || build_table_is_prior_probe
                            || build_read_is_in_seek
                            || build_access_method_uses_constraints;
                        let estimated_materialized_rows = input_cardinality;

                        let materialization_too_large = needs_materialization
                            && estimated_materialized_rows > MAX_MATERIALIZED_BUILD_ROWS;

                        let build_is_eligible =
                            build_am_is_plain_table_scan || needs_materialization;

                        let materialization_reads_an_outer_query = needs_materialization
                            && materialized_build_input_reads_an_outer_query(
                                where_clause,
                                where_terms,
                                table_references,
                                subqueries,
                                lhs_mask,
                            )?;

                        hash_join_allowed = build_is_eligible
                            && (!needs_materialization || build_has_rowid)
                            && (!materialization_too_large
                                || *join_type == HashJoinType::FullOuter)
                            && !materialization_reads_an_outer_query;

                        if hash_join_allowed {
                            let should_materialize = needs_materialization && build_has_rowid;
                            let hash_probe_multiplier = if should_materialize {
                                1.0
                            } else {
                                probe_multiplier
                            };
                            let effective_build_cardinality = if should_materialize {
                                estimated_materialized_rows
                            } else {
                                build_cardinality
                            };
                            // Estimate probe filters that apply only to the probe table itself
                            // (not join predicates) to inform the bloom filter heuristic.
                            let probe_self_selectivity = rhs_constraints
                                .constraints
                                .iter()
                                .filter(|c| c.lhs_mask.is_empty())
                                .map(|c| c.selectivity)
                                .product::<f64>();
                            let probe_filtered_rows =
                                (*rhs_base_rows) * probe_self_selectivity.clamp(0.0, 1.0);
                            if probe_filtered_rows > 0.0 {
                                let build_filtered_rows = if build_is_eligible {
                                    effective_build_cardinality
                                } else {
                                    build_cardinality
                                };
                                // Bloom filters help when the probe side is much larger than the build.
                                *use_bloom_filter = build_filtered_rows > 0.0
                                    && probe_filtered_rows / build_filtered_rows >= 2.0;
                            } else {
                                *use_bloom_filter = false;
                            }
                            if should_materialize {
                                hash_join_method.cost = estimate_hash_join_cost(
                                    effective_build_cardinality,
                                    probe_cardinality,
                                    effective_build_cardinality
                                        * hash_join_method.estimated_rows_per_outer_row,
                                    *join_type,
                                    mem_budget,
                                    hash_probe_multiplier,
                                    params,
                                );
                            }
                            if should_materialize {
                                // Materialize build-side rowids so the hash build only includes
                                // rows that already match prior join constraints.
                                *materialize_build_input = true;
                                let materialize_cost = effective_build_cardinality * 0.003;
                                hash_join_method.cost =
                                    hash_join_method.cost + Cost(materialize_cost);
                                // When two materialized hash-join plans have equal cost,
                                // prefer the one that filters by earlier prior tables.
                                //
                                // This is a deterministic tie-breaker that nudges the planner
                                // toward chaining a more selective prefix without changing
                                // the primary cost model.
                                let tie_breaker =
                                    prior_mask.iter().min().unwrap_or(0) as f64 * 1.0e-6;
                                hash_join_method.cost = hash_join_method.cost + Cost(tie_breaker);
                            } else {
                                *materialize_build_input = false;
                            }
                            tracing::debug!(
                                lhs_table = build_table.table.name(),
                                rhs_table = rhs_table_reference.table.name(),
                                materialize_build_input = *materialize_build_input,
                                needs_materialization,
                                estimated_materialized_rows,
                                prior_constraint_selectivity,
                                materialization_too_large,
                                build_cardinality,
                                effective_build_cardinality,
                                probe_cardinality,
                                probe_multiplier,
                                hash_probe_multiplier,
                                prior_mask = ?prior_mask,
                                lhs_mask = ?lhs_mask,
                                hash_join_cost = ?hash_join_method.cost,
                                "hash-join candidate"
                            );
                        }
                    }
                    add_where_cost(
                        &mut hash_join_method,
                        ready_where,
                        input_cardinality,
                        params,
                    );
                    if hash_join_allowed && hash_join_method.cost < best_access_method.cost {
                        best_access_method = hash_join_method;
                    }
                }
            }
        }
    }

    // Check if there's an index method candidate for this table (e.g., FTS)
    // and compare its cost against the current best access method.
    'candidates: for candidate in index_method_candidates
        .iter()
        .filter(|c| c.table_idx == rhs_table_number)
    {
        for argument in &candidate.arguments {
            let argument_tables = table_mask_from_expr(argument, table_references, subqueries)?;
            if !lhs_mask.contains_all_set_bits_of(&argument_tables) {
                continue 'candidates;
            }
        }
        if let Some(cost_estimate) = &candidate.cost_estimate {
            // FTS cost depends on whether it's the outer table (no LHS) or inner table
            let fts_cost = if lhs.is_none() {
                // Outer table: FTS cost is fixed
                Cost(cost_estimate.estimated_cost)
            } else {
                // Inner table: FTS cost is multiplied by input cardinality
                Cost(cost_estimate.estimated_cost * input_cardinality)
            };

            let mut index_method = AccessMethod {
                cost: fts_cost,
                estimated_rows_per_outer_row: cost_estimate.estimated_rows as f64,
                consumed_where_terms: candidate.where_covered.into_iter().try_collect()?,
                params: AccessMethodParams::IndexMethod {
                    query: Box::new(candidate.to_query()),
                    where_covered: candidate.where_covered,
                },
            };
            add_where_cost(&mut index_method, ready_where, input_cardinality, params);
            if index_method.cost < best_access_method.cost {
                best_access_method = index_method;
            }
        }
    }

    let cost = lhs_cost + best_access_method.cost;

    if cost > cost_upper_bound {
        return Ok(None);
    }
    // The caller keeps a plan below the upper bound only if it costs less than
    // `replace_cost`. Thus the output cardinality and the plan are not made for
    // the other plans below the bound. A plan at the bound can still be the best
    // ordered plan of the caller.
    if cost < cost_upper_bound && cost >= replace_cost {
        return Ok(None);
    }
    // The rows of a join do not depend on the access methods of its plan.
    let output_cardinality = output_rows;

    access_methods_arena.push(best_access_method);

    let mut best_access_methods = SmallVec::with_capacity(join_order.len());
    if let Some(lhs) = lhs {
        best_access_methods.extend_from_slice(&lhs.data);
    }
    best_access_methods.push((rhs_table_number, access_methods_arena.len() - 1));
    let mut prefix_cardinalities = SmallVec::with_capacity(join_order.len());
    if let Some(lhs) = lhs {
        prefix_cardinalities.extend_from_slice(&lhs.prefix_cardinalities);
    }
    prefix_cardinalities.push(output_cardinality);

    Ok(Some(JoinN {
        data: best_access_methods,
        output_cardinality,
        cost,
        prefix_cardinalities,
        ends_with_nested_plan: false,
    }))
}

/// Join the plan `lhs` with the plan `nested` of other tables, which runs as
/// a nested plan: the statement runs `nested` one time, puts its rows into a
/// temporary index, and searches the index for each row of `lhs`. This is a
/// bushy join: the right input of the join is a join. The loop code joins
/// one table at each step, so the tables of `nested` become a derived table
/// of the statement before the code is made (see `nest_tables`).
///
/// `lhs_mask` and `nested_mask` are the tables of the two plans, and
/// `output_rows` is the estimate of the rows of the join. Return `None` if
/// no condition of the two plans can be a search key of the index, or if
/// the join costs `cost_upper_bound` or more.
///
/// The cost is the cost that the access method search gives to a derived
/// table that it reads through a temporary index
/// ([materialized_subquery_seek_cost]).
pub(super) fn join_lhs_and_nested(
    search: &JoinSearch,
    lhs: &JoinN,
    nested: &JoinN,
    lhs_mask: &TableMask,
    nested_mask: &TableMask,
    output_rows: f64,
    cost_upper_bound: Cost,
) -> Result<Option<JoinN>> {
    let params = search.planning_context.params;
    let has_search_key = nested_mask.iter().any(|table| {
        search.constraints[table]
            .constraints
            .iter()
            .any(|constraint| {
                constraint.usable
                    && constraint.table_col_pos.is_some()
                    && !constraint.lhs_mask.is_empty()
                    && lhs_mask.contains_all_set_bits_of(&constraint.lhs_mask)
                    && matches!(
                        constraint.operator.as_ast_operator(),
                        Some(
                            Operator::Equals
                                | Operator::Greater
                                | Operator::GreaterEquals
                                | Operator::Less
                                | Operator::LessEquals
                        )
                    )
            })
    });
    if !has_search_key {
        return Ok(None);
    }

    let input_cardinality = lhs.output_cardinality;
    let rows_per_outer_row = output_rows / input_cardinality.max(1.0);
    let access_cost = materialized_subquery_seek_cost(
        input_cardinality,
        nested.output_cardinality,
        rows_per_outer_row,
        nested.cost.0,
        false,
        params,
        search.planning_context.statement_tables,
    );
    // The terms that read tables of the two plans run for each row of the
    // join. The terms of one plan are in the cost of that plan.
    let mut joined_mask = lhs_mask.try_clone()?;
    for table in nested_mask.iter() {
        joined_mask.set(table)?;
    }
    let where_steps: usize = search
        .where_terms
        .terms_with_extra_work
        .iter()
        .filter(|term| {
            term.outer_table.is_none()
                && term.table_mask.intersects(nested_mask)
                && term.table_mask.intersects(lhs_mask)
                && joined_mask.contains_all_set_bits_of(&term.table_mask)
        })
        .map(|term| term.extra_steps)
        .sum();
    let where_cost = Cost(output_rows * where_steps as f64 * params.cpu_cost_per_where_step);

    let cost = lhs.cost + access_cost + where_cost;
    if cost >= cost_upper_bound {
        return Ok(None);
    }
    let mut data = lhs.data.clone();
    data.extend_from_slice(&nested.data);
    let mut prefix_cardinalities = lhs.prefix_cardinalities.clone();
    prefix_cardinalities.extend(std::iter::repeat_n(output_rows, nested.data.len()));
    Ok(Some(JoinN {
        data,
        output_cardinality: output_rows,
        cost,
        prefix_cardinalities,
        ends_with_nested_plan: true,
    }))
}

/// The tables of each term are the ones that `where_terms` read once for the
/// search, and each term is walked for outer query references at most once in
/// the search, so the terms are not walked again for each hash join candidate.
fn materialized_build_input_reads_an_outer_query(
    where_clause: &[WhereTerm],
    where_terms: &WhereTermsInfo,
    table_references: &TableReferences,
    subqueries: &[NonFromClauseSubquery],
    build_input_mask: &TableMask,
) -> Result<bool> {
    for (term, term_info) in where_clause.iter().zip(&where_terms.terms) {
        if build_input_mask.contains_all_set_bits_of(&term_info.table_mask)
            && term_info.reads_an_outer_query(term, table_references, subqueries)?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

impl WhereTermInfo {
    /// The answer of `expr_reads_an_outer_query` for `term`, the term of this
    /// info. The terms, the table references and the subqueries do not change
    /// during the search, so the answer is the same each time.
    fn reads_an_outer_query(
        &self,
        term: &WhereTerm,
        table_references: &TableReferences,
        subqueries: &[NonFromClauseSubquery],
    ) -> Result<bool> {
        if let Some(reads) = self.reads_an_outer_query.get() {
            return Ok(reads);
        }
        let reads = expr_reads_an_outer_query(&term.expr, table_references, subqueries)?;
        self.reads_an_outer_query.set(Some(reads));
        Ok(reads)
    }
}

fn can_replace_build_index_with_hash(
    probe_constraints: &TableConstraints,
    build_read_is_in_seek: bool,
) -> bool {
    build_read_is_in_seek
        || !probe_constraints
            .constraints
            .iter()
            .any(|constraint| constraint.lhs_mask.is_empty())
}

/// Returns true when build-side constraints reference prior tables in ways that
/// are not already consumed by hash-join keys.
fn build_has_uncovered_prior_constraints(
    build_constraints: &TableConstraints,
    join_keys: &[HashJoinKey],
    prior_mask: &TableMask,
    prior_hash_build_mask: &TableMask,
) -> bool {
    let mut join_key_indices = HashSet::default();
    for join_key in join_keys {
        join_key_indices.insert(join_key.where_clause_idx);
    }

    build_constraints.constraints.iter().any(|constraint| {
        if !constraint.lhs_mask.intersects(prior_mask) {
            return false;
        }
        if join_key_indices.contains(&constraint.where_clause_pos.0) {
            return false;
        }
        if constraint.operator != Operator::Equals.into() {
            return true;
        }
        if !constraint.lhs_mask.intersects(prior_hash_build_mask) {
            return true;
        }
        for table_idx in prior_mask.iter() {
            if constraint.lhs_mask.get(table_idx) && !prior_hash_build_mask.get(table_idx) {
                return true;
            }
        }
        false
    })
}

/// Estimates selectivity from prior equality constraints on the build side.
fn build_prior_constraint_selectivity(
    build_constraints: &TableConstraints,
    prior_mask: &TableMask,
) -> f64 {
    let mut selectivity = 1.0;
    let mut saw_constraint = false;
    for constraint in build_constraints.constraints.iter() {
        if constraint.operator == Operator::Equals.into()
            && constraint.lhs_mask.intersects(prior_mask)
        {
            tracing::debug!(
                where_clause_pos = ?constraint.where_clause_pos,
                lhs_mask = ?constraint.lhs_mask,
                prior_mask = ?prior_mask,
                selectivity = constraint.selectivity,
                "prior constraint selectivity contributor"
            );
            selectivity *= constraint.selectivity;
            saw_constraint = true;
        }
    }
    if !saw_constraint {
        return 1.0;
    }
    selectivity.clamp(0.0, 1.0)
}

/// The rules of the joins of a statement about the order of its tables in a
/// join order.
///
/// The rules come from the conflict detector CD-C of "On the Correct and
/// Complete Enumeration of the Core Search Space" (Moerkotte, Fender and
/// Eich, SIGMOD 2013), section 5.4. The FROM clause is the initial operator
/// tree of that paper. It is left-deep, and the right input of each operator
/// is one table. CD-C gives each operator two things:
///
/// - Its total eligibility set (TES): the tables that a plan must have
///   before it can apply the operator. In CD-C this is the syntactic
///   eligibility set, which has the tables that the predicate of the
///   operator reads.
/// - Its conflict rules `T1 -> T2`: a plan that has a table of `T1` must have
///   each table of `T2`. An operator gets one rule for each operator below
///   it with which it is not associative (table 2 of the paper), and one for
///   each with which it is not left-asscom (table 3).
///
/// A join order of Turso is left-deep, and each step adds one table. For the
/// operators that Turso can move, a plan then obeys each conflict rule, so
/// the search does not test them:
///
/// - The operators are the inner join and the cross product, the left outer
///   join, the semi join and the anti join. Each pair of them is left-asscom,
///   so that property gives no rule.
/// - A rule that comes from associativity says: a plan that has the right
///   table of the operator below also has the tables on the left that the
///   predicate of that operator reads. These tables are in the TES of that
///   operator, so the plan added them before that right table.
///
/// Thus the table of a left outer join, a semi join or an anti join can
/// follow the tables that its predicate reads. The same is true for a table
/// that reads tables on its left (LATERAL): section 6.3 of the paper gives a
/// dependent join the properties of its join, but it is not commutative.
/// The table of an inner join can be at each place. The reason is not in
/// the paper: an inner join of Turso is a cross product and a filter. Each
/// loop applies the conditions whose tables it has, and it applies them
/// after it decides the unmatched rows of an outer join. A filter on the
/// tables that an outer join, a semi join or an anti join keeps gives the
/// same rows before and after that join.
///
/// A search that joins two sets of tables (a bushy plan) must test the
/// conflict rules.
///
/// [required_lhs_by_table] gives the tables that keep a fixed place.
pub(super) struct TableOrderRules {
    /// For each table, the tables that must come before it. `None` when no
    /// table has such a rule.
    required_before: Option<Vec<TableMask>>,
    /// For each table that must come before other tables, these other
    /// tables.
    required_after: Option<HashMap<usize, TableMask>>,
}

impl TableOrderRules {
    pub(super) fn new(search: &JoinSearch) -> Result<Self> {
        let required_before = required_lhs_by_table(search)?;
        if required_before.iter().all(TableMask::is_empty) {
            return Ok(Self {
                required_before: None,
                required_after: None,
            });
        }
        let mut required_after: HashMap<usize, TableMask> = HashMap::default();
        for (table, required) in required_before.iter().enumerate() {
            for before in required.iter() {
                if let Some(after) = required_after.get_mut(&before) {
                    after.set(table)?;
                } else {
                    let mut after = TableMask::default();
                    after.set(table)?;
                    required_after.insert(before, after);
                }
            }
        }
        Ok(Self {
            required_before: Some(required_before),
            required_after: Some(required_after),
        })
    }

    /// Whether `table` can come directly after the tables of `prefix` in a
    /// join order.
    pub(super) fn can_follow(&self, prefix: &TableMask, table: usize) -> bool {
        let has_each_table_before = self
            .required_before
            .as_ref()
            .and_then(|required_before| required_before.get(table))
            .is_none_or(|before| prefix.contains_all_set_bits_of(before));
        let has_no_table_after = self
            .required_after
            .as_ref()
            .and_then(|required_after| required_after.get(&table))
            .is_none_or(|after| !prefix.intersects(after));
        has_each_table_before && has_no_table_after
    }
}

/// Whether a table that is not in `prefix` can come directly after `prefix`
/// and has a join condition with a table of `prefix`.
pub(super) fn has_connected_legal_candidate(
    prefix: &TableMask,
    num_tables: usize,
    table_connections: &[TableMask],
    order_rules: &TableOrderRules,
) -> bool {
    (0..num_tables).any(|candidate| {
        !prefix.get(candidate)
            && order_rules.can_follow(prefix, candidate)
            && tables_are_connected(prefix, candidate, table_connections)
    })
}

/// Whether a WHERE term reads both `candidate` and a table of `prefix`.
/// `table_connections` comes from [table_connections].
pub(super) fn tables_are_connected(
    prefix: &TableMask,
    candidate: usize,
    table_connections: &[TableMask],
) -> bool {
    table_connections[candidate].intersects(prefix)
}

/// Above this number of tables, the search of the memo takes too long: the
/// number of join expressions grows as n × 2^(n-1). The plan of such a join
/// comes from [greedy_join_plan].
pub(super) const GREEDY_JOIN_THRESHOLD: usize = 12;

/// A greedy algorithm for the join order. O(n²) time, O(n) space.
///
/// It gives the quick plans of the search (see [super::cascades]). It is not
/// the Greedy Operator Ordering (GOO) of Fegaras (DEXA 1998), which can
/// make bushy plans.
///
/// Builds a left-deep join tree by:
/// 1. Starting with `first_idx`, a table of [first_tables_by_promise]
/// 2. Greedily adding the remaining table with lowest marginal cost
///
/// Respects outer join ordering constraints. Returns `None` if no plan
/// starts with `first_idx`.
pub(super) fn greedy_join_plan(
    search: &JoinSearch,
    first_idx: usize,
    access_methods_arena: &mut Vec<AccessMethod>,
) -> Result<Option<JoinN>> {
    let JoinSearch {
        joined_tables,
        where_terms,
        ..
    } = *search;
    let num_tables = joined_tables.len();

    let left_join_deps: HashMap<usize, TableMask> = required_lhs_by_table(search)?
        .into_iter()
        .enumerate()
        .filter(|(_, required)| !required.is_empty())
        .collect();

    let mut remaining: TableMask = (0..num_tables).try_collect()?;
    let mut join_order: Vec<JoinOrderMember> = Vec::with_capacity(num_tables);
    let table_connections = where_terms.table_connections.as_slice();

    let first_table = &joined_tables[first_idx];
    join_order.push(JoinOrderMember {
        table_id: first_table.internal_id,
        original_idx: first_idx,
        is_outer: false, // First table cannot be outer join RHS
    });
    remaining.clear(first_idx);

    let no_tables = TableMask::default();
    let mut current_plan: Option<JoinN> = join_lhs_and_rhs(
        search,
        None,
        JoinStep {
            lhs_mask: &no_tables,
            ready_where: &ready_where_after_join(
                where_terms,
                &no_tables,
                first_idx,
                first_table.internal_id,
            )?,
            output_rows: search.rows_after_join(&no_tables, first_idx)?,
        },
        &join_order,
        access_methods_arena,
        Cost(f64::MAX),
        Cost(f64::INFINITY),
    )?;

    if current_plan.is_none() {
        return Ok(None);
    }

    // Greedily add remaining tables, always picking lowest marginal cost.
    while !remaining.is_empty() {
        let current_mask: TableMask = join_order.iter().map(|m| m.original_idx).try_collect()?;

        // Placeholder for candidate evaluation (avoids cloning)
        join_order.push(JoinOrderMember::default());

        let mut best: Option<(usize, JoinN)> = None;

        let candidate_is_legal = |candidate| {
            left_join_deps
                .get(&candidate)
                .is_none_or(|required| current_mask.contains_all_set_bits_of(required))
        };
        let must_stay_connected = remaining.iter().any(|candidate| {
            candidate_is_legal(candidate)
                && tables_are_connected(&current_mask, candidate, table_connections)
        });

        for idx in &remaining {
            if !candidate_is_legal(idx)
                || (must_stay_connected
                    && !tables_are_connected(&current_mask, idx, table_connections))
            {
                continue;
            }

            let table = &joined_tables[idx];
            let last = join_order.last_mut().unwrap();
            last.table_id = table.internal_id;
            last.original_idx = idx;
            last.is_outer = table.join_info.as_ref().is_some_and(|ji| ji.is_outer());

            if let Some(plan) = join_lhs_and_rhs(
                search,
                current_plan.as_ref(),
                JoinStep {
                    lhs_mask: &current_mask,
                    ready_where: &ready_where_after_join(
                        where_terms,
                        &current_mask,
                        idx,
                        table.internal_id,
                    )?,
                    output_rows: search.rows_after_join(&current_mask, idx)?,
                },
                &join_order,
                access_methods_arena,
                Cost(f64::MAX),
                Cost(f64::INFINITY),
            )? {
                if best.as_ref().is_none_or(|(_, b)| plan.cost < b.cost) {
                    best = Some((idx, plan));
                }
            }
        }

        join_order.pop();

        let Some((next_idx, next_plan)) = best else {
            return Ok(None);
        };

        let next_table = &joined_tables[next_idx];
        join_order.push(JoinOrderMember {
            table_id: next_table.internal_id,
            original_idx: next_idx,
            is_outer: next_table
                .join_info
                .as_ref()
                .is_some_and(|ji| ji.is_outer()),
        });
        remaining.clear(next_idx);
        current_plan = Some(next_plan);
    }

    Ok(current_plan)
}

/// For each table, the union of the table masks of the WHERE terms that read it.
///
/// A LATERAL table reads tables on its left without a term. This connects it
/// to these tables as a term does: its join is a dependent join, not a cross
/// product.
fn table_connections(
    joined_tables: &[JoinedTable],
    where_terms: &[WhereTermInfo],
) -> Result<SmallVec<[TableMask; 1]>> {
    let mut connections: SmallVec<[TableMask; 1]> =
        smallvec::smallvec![TableMask::default(); joined_tables.len()];
    for term in where_terms {
        for table in term.table_mask.iter() {
            if let Some(connected) = connections.get_mut(table) {
                connected.union_with(&term.table_mask)?;
            }
        }
    }
    for table in 0..joined_tables.len() {
        let mut dependent_join = tables_read_by_lateral_table(joined_tables, table)?;
        if dependent_join.is_empty() {
            continue;
        }
        dependent_join.set(table)?;
        for connected in dependent_join.iter() {
            connections[connected].union_with(&dependent_join)?;
        }
    }
    Ok(connections)
}

/// The tables of the FROM clause that the table at position `table` reads,
/// if it is a LATERAL subquery or a function in FROM that reads tables on
/// its left. Any other table reads none.
fn tables_read_by_lateral_table(joined_tables: &[JoinedTable], table: usize) -> Result<TableMask> {
    let mut read_tables = TableMask::default();
    let joined_table = &joined_tables[table];
    if joined_table
        .join_info
        .as_ref()
        .is_some_and(|join_info| join_info.lateral)
    {
        for read_table_id in joined_table.tables_read_by_from_item()? {
            if let Some(read_table) = joined_tables
                .iter()
                .position(|table| table.internal_id == read_table_id)
            {
                read_tables.set(read_table)?;
            }
        }
    }
    Ok(read_tables)
}

/// For each table, the tables that must come before it in any join order.
/// See [TableOrderRules] for the source of these rules.
///
/// - The table of a LEFT JOIN, a semi join or an anti join, and a LATERAL
///   table, come after the tables of [left_tables_read_by_join].
/// - If the predicate of such a join is degenerate, the table comes after
///   each table that is before it in the FROM clause. The paper (section
///   6.2) wants only a correct plan for such a join.
/// - The right table of a CROSS JOIN comes after each table that is before
///   it in the FROM clause, as in SQLite.
/// - A RIGHT or FULL JOIN keeps its place: each table before it in the FROM
///   clause comes before its right table, and each table after it comes
///   after.
#[turso_macros::spec(ensures: |out| match out {
    // A table that must come after itself or after a later table has no join order.
    Ok(masks) => masks.len() == search.joined_tables.len()
        && masks.iter().enumerate().all(|(j, mask)| mask.iter().all(|i| i < j)),
    Err(_) => true,
})]
fn required_lhs_by_table(search: &JoinSearch) -> Result<Vec<TableMask>> {
    let joined_tables = search.joined_tables;
    let mut required_lhs_by_table = vec![TableMask::default(); joined_tables.len()];
    for (j, joined_table) in joined_tables.iter().enumerate() {
        let Some(join_info) = joined_table
            .join_info
            .as_ref()
            .filter(|join_info| join_info.is_ordering_constrained())
        else {
            continue;
        };
        let keeps_its_place = join_info.no_reorder || join_info.keeps_right_rows();
        let read_tables = if keeps_its_place {
            None
        } else {
            left_tables_read_by_join(search, j, join_info)?
        };
        match read_tables {
            Some(read_tables) => required_lhs_by_table[j] = read_tables,
            None => {
                for i in 0..j {
                    required_lhs_by_table[j].set(i)?;
                }
            }
        }
    }
    // A RIGHT or FULL JOIN is a reordering barrier in both directions.
    // A later table cannot move before its right operand because the
    // unmatched-right scan runs after the normal loops.
    for (k, t) in joined_tables.iter().enumerate() {
        if !t.join_info.as_ref().is_some_and(JoinInfo::keeps_right_rows) {
            continue;
        }
        for required_lhs in required_lhs_by_table.iter_mut().skip(k + 1) {
            required_lhs.set(k)?;
        }
    }
    Ok(required_lhs_by_table)
}

/// The tables on the left of the table at position `table` that its join
/// reads: the tables of the terms of its predicate, and the tables that a
/// LATERAL subquery or a function in FROM reads. This is the left part of
/// the TES of the join (see [TableOrderRules]).
///
/// `None` if the predicate is degenerate (definition 2 of the paper): it
/// does not read a table on each side of the join. Also `None` if the join
/// reads a table that is after its table in the FROM clause, which no
/// statement does.
fn left_tables_read_by_join(
    search: &JoinSearch,
    table: usize,
    join_info: &JoinInfo,
) -> Result<Option<TableMask>> {
    let JoinSearch {
        joined_tables,
        where_terms,
        planning_context: JoinPlanningContext { where_clause, .. },
        ..
    } = *search;
    let joined_table = &joined_tables[table];
    let mut read_tables = TableMask::default();
    for (term, term_info) in where_clause.iter().zip(where_terms.terms.iter()) {
        let is_of_predicate = if join_info.is_semi_or_anti() {
            // The conditions of the subquery are the predicate of its join,
            // and each of them reads the table of the subquery. No loop
            // tests a consumed term: it is an equality that the optimizer
            // inferred.
            !term.consumed && term_info.table_mask.get(table)
        } else {
            term.origin.join_origin().and_then(JoinOrigin::outer_table)
                == Some(joined_table.internal_id)
        };
        if is_of_predicate {
            read_tables.union_with(&term_info.table_mask)?;
        }
    }
    // The right side of a dependent join reads its left side.
    let reads_both_sides = read_tables.get(table) || join_info.lateral;
    read_tables.union_with(&tables_read_by_lateral_table(joined_tables, table)?)?;
    read_tables.clear(table);
    let is_degenerate = read_tables.is_empty() || !reads_both_sides;
    let reads_only_left_tables = read_tables.iter().all(|read_table| read_table < table);
    Ok((!is_degenerate && reads_only_left_tables).then_some(read_tables))
}

/// The tables that can be the first table of a greedy join order, the one
/// with the most promise first. Promise is the word of Volcano and Cascades
/// for the order in which a search tries its moves (section 2.3.2 of
/// "Extensible Query Optimizers in Practice", Ding, Narasayya and Chaudhuri,
/// 2024). The score of a table gives its promise:
///
/// Score = base_rows * filter_selectivity * table's indexed-seek multiplier
///
/// The multiplier is lower (better) for tables that enable indexed seeks on others
/// (e.g., a fact table in a star schema) and higher for tables that are themselves
/// better reached via an index only after a predecessor has been joined.
///
/// Lower score wins. Outer join RHS tables are excluded.
pub(super) fn first_tables_by_promise(search: &JoinSearch) -> Result<Vec<usize>> {
    let JoinSearch {
        joined_tables,
        constraints,
        base_table_rows,
        planning_context:
            JoinPlanningContext {
                params,
                analyze_stats,
                ..
            },
        ..
    } = *search;
    let num_tables = joined_tables.len();
    turso_assert_greater_than!(num_tables, 0);
    let left_join_deps: HashMap<usize, TableMask> = required_lhs_by_table(search)?
        .into_iter()
        .enumerate()
        .filter(|(_, required)| !required.is_empty())
        .collect();
    let multipliers = compute_indexed_seek_benefits(
        num_tables,
        joined_tables,
        constraints,
        base_table_rows,
        &left_join_deps,
        analyze_stats,
        params,
    )?;

    let mut scores: Vec<(usize, f64)> = Vec::with_capacity(num_tables);
    for t in 0..num_tables {
        if left_join_deps.contains_key(&t) {
            continue; // Outer join RHS - cannot be first
        }

        let base_rows = *base_table_rows[t];

        // Self-constraints compare columns within the same table (e.g., t.col1 < t.col2).
        let self_mask = {
            let mut m = TableMask::default();
            m.set(t)?;
            m
        };

        // Include literal constraints (lhs_mask empty) and self-constraints in selectivity
        let selectivity: f64 = constraints[t]
            .constraints
            .iter()
            .filter(|c| c.lhs_mask.is_empty() || c.lhs_mask == self_mask)
            .map(|c| c.selectivity)
            .product();

        scores.push((t, base_rows * selectivity * multipliers[t]));
    }

    // Table 0 can never be outer join RHS, so there is a score. The sort
    // keeps the tables with the same score in the order of the statement.
    turso_assert_greater_than!(scores.len(), 0);
    scores.sort_by(|(_, a), (_, b)| a.total_cmp(b));
    Ok(scores.into_iter().map(|(table, _)| table).collect())
}

#[derive(Debug, Default, Clone, Copy)]
struct IndexedSeekBenefit {
    /// measures how much choosing this table first enables indexed seeks on other tables.
    /// Higher is better for a starting table.
    reward: f64,
    /// measures how much this table prefers some other table to be joined first
    /// so it can be reached through an indexed seek.
    /// Higher indicates that it is a poor starting choice.
    penalty: f64,
}

impl IndexedSeekBenefit {
    fn multiplier(&self) -> f64 {
        (1.0 + self.penalty) / (1.0 + self.reward)
    }
}

/// Compute directed indexed-seek benefits for single-table starting choices.
///
/// A table enables a seek on another when its presence in the join prefix allows
/// the second table to use an indexed seek instead of a scan. The returned
/// multiplier is lower for better starting choices.
fn compute_indexed_seek_benefits(
    num_tables: usize,
    joined_tables: &[JoinedTable],
    constraints: &[TableConstraints],
    base_table_rows: &[RowCountEstimate],
    left_join_deps: &HashMap<usize, TableMask>,
    analyze_stats: &AnalyzeStats,
    params: &CostModelParams,
) -> Result<Vec<f64>> {
    let mut benefits = vec![IndexedSeekBenefit::default(); num_tables];

    let mut total_constant_score = 0.0;
    let mut constant_scores = vec![0.0; num_tables];
    let empty_lhs_mask = TableMask::default();

    for rhs in 0..num_tables {
        let rhs_constraints = &constraints[rhs];
        let rhs_table = &joined_tables[rhs];
        let rhs_base_rows = base_table_rows[rhs];

        if let Some(deps) = left_join_deps.get(&rhs) {
            if deps.count() > 1 {
                continue;
            }
            if let Some(dep_t) = deps.iter().next() {
                let mut lhs_mask = TableMask::default();
                lhs_mask.set(dep_t)?;
                let score = get_best_seek_score(
                    rhs_constraints,
                    &lhs_mask,
                    rhs,
                    rhs_table,
                    rhs_base_rows,
                    analyze_stats,
                    params,
                );
                if score > 0.0 {
                    benefits[dep_t].reward += score;
                    benefits[rhs].penalty += score;
                }
                continue;
            }
        }

        let mut potential_predecessors = TableMask::default();
        for candidate in &rhs_constraints.candidates {
            for cref in &candidate.refs {
                // Only the first index column can be enabled for an index
                // seek by joining a single table first.
                if cref.index_col_pos > 0 {
                    break;
                }
                let c = &rhs_constraints.constraints[cref.constraint_vec_pos];
                if c.lhs_mask.count() != 1 {
                    continue;
                }
                let Some(t) = c.lhs_mask.iter().next() else {
                    continue;
                };
                potential_predecessors.set(t)?;
            }
        }

        let constant_score = get_best_seek_score(
            rhs_constraints,
            &empty_lhs_mask,
            rhs,
            rhs_table,
            rhs_base_rows,
            analyze_stats,
            params,
        );
        if constant_score > 0.0 {
            total_constant_score += constant_score;
            constant_scores[rhs] = constant_score;
            benefits[rhs].penalty += constant_score * (num_tables.saturating_sub(1)) as f64;
        }

        for t in potential_predecessors.iter() {
            if t == rhs {
                continue;
            }
            let mut lhs_mask = TableMask::default();
            lhs_mask.set(t)?;
            let specific_score = get_best_seek_score(
                rhs_constraints,
                &lhs_mask,
                rhs,
                rhs_table,
                rhs_base_rows,
                analyze_stats,
                params,
            );
            let delta = specific_score - constant_score;
            if delta != 0.0 {
                benefits[t].reward += delta;
                benefits[rhs].penalty += delta;
            }
        }
    }

    for start in 0..num_tables {
        benefits[start].reward += total_constant_score - constant_scores[start];
    }

    Ok(benefits.into_iter().map(|b| b.multiplier()).collect())
}

/// Estimate how much `lhs_mask` improves indexed access to `rhs`.
///
/// Higher is better, based on estimated row reduction:
///
/// `ln(base_rows / estimated_rows_per_seek)`
fn get_best_seek_score(
    rhs_constraints: &TableConstraints,
    lhs_mask: &TableMask,
    rhs: usize,
    rhs_table: &JoinedTable,
    base_row_count: RowCountEstimate,
    analyze_stats: &AnalyzeStats,
    params: &CostModelParams,
) -> f64 {
    let mut best_score = 0.0;
    for candidate in &rhs_constraints.candidates {
        let usable_constraint_refs = usable_constraints_for_lhs_mask(
            &rhs_constraints.constraints,
            &candidate.refs,
            lhs_mask,
            rhs,
        );
        if usable_constraint_refs.is_empty() {
            continue;
        }

        let index_info = match candidate.index.as_ref() {
            Some(index) => IndexInfo {
                unique: index.unique,
                covering: rhs_table.index_is_covering(index),
                column_count: index.columns.len(),
                rows_per_leaf_page: rows_per_leaf_page_for_index(
                    index.columns.len(),
                    rhs_table,
                    params.rows_per_table_page,
                ),
            },
            None => IndexInfo {
                unique: true,
                covering: true,
                column_count: 1,
                rows_per_leaf_page: params.rows_per_table_page,
            },
        };
        let analyze_ctx = AnalyzeCtx {
            rhs_table,
            index: candidate.index.as_ref(),
            stats: analyze_stats,
        };
        let estimated_rows = estimate_rows_per_seek(
            index_info,
            &rhs_constraints.constraints,
            &usable_constraint_refs,
            base_row_count,
            Some(&analyze_ctx),
        )
        .max(1.0);
        let base_rows = (*base_row_count).max(1.0);
        let score = (base_rows / estimated_rows).ln().max(0.0);
        if score > best_score {
            best_score = score;
        }
    }
    best_score
}

/// The plan that joins the tables in the order of `join_order`. Return
/// `None` if a table of the order has no access method at its place.
///
/// `rows` gives the estimate of the rows of the join after each table, when
/// the caller has it from another form of the statement. Without it, the
/// estimate of the search gives the rows.
///
/// For the order of the tables in the statement, the cost of this plan is
/// the first cost limit of the search: the search drops a plan when it costs
/// more.
pub(super) fn plan_in_order(
    search: &JoinSearch,
    join_order: &[JoinOrderMember],
    rows: Option<&[f64]>,
    access_methods_arena: &mut Vec<AccessMethod>,
) -> Result<Option<JoinN>> {
    turso_assert_greater_than!(join_order.len(), 0);
    let mut lhs_mask = TableMask::default();
    let mut plan: Option<JoinN> = None;
    // Add the tables one at a time from left to right.
    for (place, member) in join_order.iter().enumerate() {
        let table = member.original_idx;
        plan = join_lhs_and_rhs(
            search,
            plan.as_ref(),
            JoinStep {
                lhs_mask: &lhs_mask,
                ready_where: &ready_where_after_join(
                    search.where_terms,
                    &lhs_mask,
                    table,
                    member.table_id,
                )?,
                output_rows: match rows {
                    Some(rows) => rows[place],
                    None => search.rows_after_join(&lhs_mask, table)?,
                },
            },
            &join_order[..=place],
            access_methods_arena,
            Cost(f64::MAX),
            Cost(f64::INFINITY),
        )?;
        if plan.is_none() {
            return Ok(None);
        }
        lhs_mask.set(table)?;
    }
    Ok(plan)
}

impl JoinSearch<'_, '_> {
    /// The [JoinStep::output_rows] of the join of the tables of `lhs_mask`
    /// with the table `rhs_table_number`.
    fn rows_after_join(&self, lhs_mask: &TableMask, rhs_table_number: usize) -> Result<f64> {
        let mut tables = lhs_mask.try_clone()?;
        tables.set(rhs_table_number)?;
        self.cardinality.rows(&tables)
    }
}

impl WhereTermsInfo {
    pub(super) fn new(
        where_clause: &[WhereTerm],
        table_references: &TableReferences,
        subqueries: &[NonFromClauseSubquery],
        resolver: &Resolver,
        num_tables: usize,
    ) -> Result<Self> {
        let terms = build_where_term_info(where_clause, table_references, subqueries, resolver)?;
        let joined_tables = &table_references.joined_tables()[..num_tables];
        let table_connections = table_connections(joined_tables, &terms)?;
        let terms_with_extra_work = where_clause
            .iter()
            .zip(&terms)
            .enumerate()
            .filter(|(_, (term, info))| !term.consumed && info.extra_steps > 0)
            .map(|(term_idx, (term, info))| {
                Ok(ExtraWorkTerm {
                    term_idx,
                    extra_steps: info.extra_steps,
                    outer_table: term.origin.join_origin().and_then(JoinOrigin::outer_table),
                    table_mask: info.table_mask.try_clone()?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            terms,
            table_connections,
            terms_with_extra_work,
        })
    }
}

/// Read the table IDs and extra work for each `WHERE` term once.
fn build_where_term_info(
    where_clause: &[WhereTerm],
    table_references: &TableReferences,
    subqueries: &[NonFromClauseSubquery],
    resolver: &Resolver,
) -> Result<SmallVec<[WhereTermInfo; 1]>> {
    // A collect into a `Result` does not know the number of terms, so its
    // list starts with room for 4 entries, also for one term.
    let mut terms = SmallVec::with_capacity(where_clause.len());
    for term in where_clause {
        let equal_tables = if term.consumed {
            None
        } else {
            tables_in_hashable_equal_test(&term.expr, table_references, subqueries, resolver)?
        };
        terms.push(WhereTermInfo {
            table_mask: table_mask_from_expr(&term.expr, table_references, subqueries)?,
            // FIXME: The row cost also includes one simple condition. Give row work
            // and condition work separate costs so this does not need to subtract one.
            extra_steps: where_expr_steps(&term.expr).saturating_sub(1),
            equal_tables: equal_tables.map(|(left, right)| {
                (
                    left,
                    right,
                    term.origin.join_origin().and_then(JoinOrigin::outer_table),
                )
            }),
            reads_an_outer_query: Cell::new(None),
        });
    }
    Ok(terms)
}

/// The terms that [ready_where_work] gives when the table `rhs_table_number`
/// joins the tables of `lhs_mask`.
fn ready_where_after_join(
    where_terms: &WhereTermsInfo,
    lhs_mask: &TableMask,
    rhs_table_number: usize,
    rhs_table_id: TableInternalId,
) -> Result<SmallVec<[(usize, usize); 4]>> {
    let mut joined_mask = lhs_mask.try_clone()?;
    joined_mask.set(rhs_table_number)?;
    Ok(ready_where_work(
        where_terms,
        &joined_mask,
        rhs_table_number,
        rhs_table_id,
    ))
}

/// Return the extra `WHERE` work that can run after this table.
pub(super) fn ready_where_work(
    where_terms: &WhereTermsInfo,
    joined_mask: &TableMask,
    rhs_table_number: usize,
    rhs_table_id: TableInternalId,
) -> SmallVec<[(usize, usize); 4]> {
    where_terms
        .terms_with_extra_work
        .iter()
        .filter_map(|term| {
            let ready = match term.outer_table {
                Some(table_id) => table_id == rhs_table_id,
                None => {
                    term.table_mask.get(rhs_table_number)
                        && joined_mask.contains_all_set_bits_of(&term.table_mask)
                }
            };
            ready.then_some((term.term_idx, term.extra_steps))
        })
        .collect()
}

#[cfg(test)]
pub(super) mod tests {
    use std::{collections::VecDeque, sync::Arc};

    use crate::ast::{self, Expr, Operator, SortOrder, TableInternalId};

    use super::*;
    use crate::alloc::TursoSliceExt;
    use crate::namespace::NamespaceRef;
    use crate::schema::ident::Ident;
    use crate::translate::optimizer::cascades::find_best_join_plan;
    use crate::{
        schema::{
            BTreeCharacteristics, BTreeTable, ColDef, ColDefFlags, Column, Index, IndexColumn,
            Schema, Table, Type,
        },
        stats::AnalyzeStats,
        translate::{
            collate::CollationSeq,
            optimizer::{
                access_method::AccessMethodParams,
                constraints::{constraints_from_where_clause, BinaryExprSide, RangeConstraintRef},
                cost_params::DEFAULT_PARAMS,
                order::{ColumnOrder, ColumnTarget, EliminatesSortBy, OrderTargetPurpose},
            },
            plan::{
                ColumnUsedMask, IterationDirection, JoinInfo, JoinType, Operation, TableReferences,
                WhereTerm, WhereTermOrigin,
            },
        },
        vdbe::builder::TableRefIdCounter,
        MAIN_DB_ID,
    };

    #[test]
    fn hash_join_cost_includes_probe_scan() {
        let params = &DEFAULT_PARAMS;
        let cost = estimate_hash_join_cost(
            100.0,
            1_000.0,
            250.0,
            HashJoinType::Inner,
            usize::MAX,
            1.0,
            params,
        );
        let expected = 100.0 * (params.hash_cpu_cost + params.hash_insert_cost)
            + 1_000.0 / params.rows_per_table_page
            + 1_000.0 * params.cpu_cost_per_row
            + 1_000.0 * (params.hash_cpu_cost + params.hash_lookup_cost)
            + 250.0 * params.cpu_cost_per_row;
        assert!((cost.0 - expected).abs() < f64::EPSILON);
    }

    /// Find the best plan to join `joined_tables`, or `None` if there are no
    /// tables.
    #[expect(clippy::too_many_arguments)]
    fn compute_best_join_order<'a>(
        joined_tables: &[JoinedTable],
        initial_input_cardinality: f64,
        maybe_order_target: Option<&OrderTarget>,
        constraints: &'a [TableConstraints],
        base_table_rows: &[RowCountEstimate],
        access_methods_arena: &'a mut Vec<AccessMethod>,
        where_clause: &mut [WhereTerm],
        subqueries: &[NonFromClauseSubquery],
        index_method_candidates: &[IndexMethodCandidate],
        params: &CostModelParams,
        analyze_stats: &AnalyzeStats,
        available_indexes: &AvailableIndexes,
        table_references: &TableReferences,
        schema: &Schema,
        resolver: &Resolver,
    ) -> Result<Option<JoinN>> {
        let planning_context = JoinPlanningContext {
            maybe_order_target,
            cost_limit: None,
            allow_automatic_index: resolver.automatic_index,
            resolver,
            schema,
            analyze_stats,
            available_indexes,
            table_references,
            subqueries,
            where_clause,
            params,
            statement_tables: StatementTables::new(base_table_rows, params),
        };
        let cardinality = JoinCardinality::new(
            planning_context,
            joined_tables,
            constraints,
            base_table_rows,
            index_method_candidates,
            initial_input_cardinality,
        )?;
        find_best_join_plan(
            joined_tables,
            initial_input_cardinality,
            planning_context,
            constraints,
            base_table_rows,
            access_methods_arena,
            index_method_candidates,
            &cardinality,
        )
    }

    fn default_base_rows(n: usize) -> Vec<RowCountEstimate> {
        vec![RowCountEstimate::hardcoded_fallback(&DEFAULT_PARAMS); n]
    }

    /// Call `test` with the join search of a statement with one table for
    /// each entry of `join_types`, in this order. `None` is the join type of
    /// a table after a comma. `table_rows` has the number of rows of each
    /// table, and a table without an entry has no statistics. Each pair of
    /// `equal_columns` is a term that makes the columns of two tables equal.
    /// It is an ON term of the later table of the pair if that table has an
    /// outer join, and a WHERE term if not.
    pub(in crate::translate::optimizer) fn with_join_search<R>(
        join_types: &[Option<JoinType>],
        table_rows: &[f64],
        equal_columns: &[(usize, usize)],
        test: impl FnOnce(&JoinSearch) -> Result<R>,
    ) -> Result<R> {
        let schema = Schema::default();
        let resolver = Resolver::empty_for_tests();
        let analyze_stats = AnalyzeStats::default();
        let available_indexes = AvailableIndexes::default();
        let mut table_ids = TableRefIdCounter::new();
        let joined_tables = join_types
            .iter()
            .enumerate()
            .map(|(table, join_type)| {
                _create_table_reference(
                    _create_btree_table(
                        &format!("table_{table}"),
                        _create_column_list(&["key"], Type::Integer),
                    ),
                    join_type.map(|join_type| JoinInfo {
                        join_type,
                        using: vec![],
                        no_reorder: false,
                        lateral: false,
                    }),
                    table_ids.next(),
                )
            })
            .collect::<Vec<_>>();
        let where_clause = equal_columns
            .iter()
            .map(|(first, second)| {
                let mut term = _create_binary_expr(
                    _create_column_expr(joined_tables[*first].internal_id, 0, false),
                    Operator::Equals,
                    _create_column_expr(joined_tables[*second].internal_id, 0, false),
                );
                let later_table = &joined_tables[*first.max(second)];
                if later_table
                    .join_info
                    .as_ref()
                    .is_some_and(JoinInfo::is_outer)
                {
                    term.origin = WhereTermOrigin::Join(JoinOrigin::Outer(later_table.internal_id));
                }
                term
            })
            .collect::<Vec<_>>();
        let table_references = TableReferences::new(joined_tables, vec![]);
        let constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &schema,
            &DEFAULT_PARAMS,
            &resolver,
        )?;
        let joined_tables = table_references.joined_tables();
        let base_table_rows = (0..joined_tables.len())
            .map(|table| match table_rows.get(table) {
                Some(rows) => RowCountEstimate::AnalyzeStats(*rows),
                None => RowCountEstimate::hardcoded_fallback(&DEFAULT_PARAMS),
            })
            .collect::<Vec<_>>();
        let table_rows = base_table_rows
            .iter()
            .map(|rows| TableRows::new(*rows, &DEFAULT_PARAMS))
            .collect::<Vec<_>>();
        let multi_index_work = joined_tables
            .iter()
            .map(|_| MultiIndexTableWork::default())
            .collect::<Vec<_>>();
        let where_terms = WhereTermsInfo::new(
            &where_clause,
            &table_references,
            &[],
            &resolver,
            joined_tables.len(),
        )?;
        let planning_context = JoinPlanningContext {
            maybe_order_target: None,
            cost_limit: None,
            allow_automatic_index: resolver.automatic_index,
            resolver: &resolver,
            schema: &schema,
            analyze_stats: &analyze_stats,
            available_indexes: &available_indexes,
            table_references: &table_references,
            subqueries: &[],
            where_clause: &where_clause,
            params: &DEFAULT_PARAMS,
            statement_tables: StatementTables::new(&base_table_rows, &DEFAULT_PARAMS),
        };
        let cardinality = JoinCardinality::new(
            planning_context,
            joined_tables,
            &constraints,
            &base_table_rows,
            &[],
            1.0,
        )?;
        test(&JoinSearch {
            joined_tables,
            initial_input_cardinality: 1.0,
            planning_context,
            constraints: &constraints,
            base_table_rows: &base_table_rows,
            table_rows: &table_rows,
            multi_index_work: &multi_index_work,
            where_terms: &where_terms,
            index_method_candidates: &[],
            cardinality: &cardinality,
        })
    }

    /// For each table of the statement that [with_join_search] makes, the
    /// tables that must come before it in a join order.
    fn tables_before_each_table(
        join_types: &[Option<JoinType>],
        equal_columns: &[(usize, usize)],
    ) -> Result<Vec<Vec<usize>>> {
        with_join_search(join_types, &[], equal_columns, |join| {
            let required = required_lhs_by_table(join)?;
            Ok(required
                .iter()
                .map(|tables| tables.iter().collect())
                .collect())
        })
    }

    /// `table_0 JOIN table_1 LEFT JOIN table_2 ON table_2.key = table_0.key`:
    /// the predicate of the outer join reads only table 0, so table 2 can
    /// come before table 1.
    #[test]
    fn outer_join_table_comes_after_the_tables_that_its_predicate_reads() -> Result<()> {
        let inner = Some(JoinType::Inner);
        let left = Some(JoinType::LeftOuter);
        assert_eq!(
            tables_before_each_table(&[None, inner, left], &[(0, 2)])?,
            [vec![], vec![], vec![0]]
        );
        // The predicate of the second outer join reads the table of the
        // first outer join.
        assert_eq!(
            tables_before_each_table(&[None, inner, left, left], &[(0, 2), (2, 3)])?,
            [vec![], vec![], vec![0], vec![2]]
        );
        Ok(())
    }

    /// The conditions of the subquery of a semi join or an anti join are
    /// WHERE terms that read its table. The table comes after the other
    /// tables that these terms read.
    #[test]
    fn semi_join_table_comes_after_the_tables_that_its_conditions_read() -> Result<()> {
        let inner = Some(JoinType::Inner);
        for join_type in [JoinType::Semi, JoinType::Anti] {
            assert_eq!(
                tables_before_each_table(&[None, inner, Some(join_type)], &[(1, 2)])?,
                [vec![], vec![], vec![1]]
            );
        }
        Ok(())
    }

    /// A join whose predicate reads no table on its left is degenerate. Its
    /// table comes after each table that is before it in the FROM clause.
    #[test]
    fn join_with_a_degenerate_predicate_keeps_its_place() -> Result<()> {
        let inner = Some(JoinType::Inner);
        for join_type in [JoinType::LeftOuter, JoinType::Semi, JoinType::Anti] {
            assert_eq!(
                tables_before_each_table(&[None, inner, Some(join_type)], &[])?,
                [vec![], vec![], vec![0, 1]]
            );
        }
        Ok(())
    }

    /// Each table before a RIGHT or FULL JOIN comes before its right table,
    /// and each table after it comes after. The predicate of the LEFT JOIN
    /// that follows reads only table 0.
    #[test]
    fn right_and_full_joins_keep_their_place() -> Result<()> {
        let inner = Some(JoinType::Inner);
        let left = Some(JoinType::LeftOuter);
        for join_type in [JoinType::RightOuter, JoinType::FullOuter] {
            assert_eq!(
                tables_before_each_table(&[None, inner, Some(join_type), left], &[(0, 2), (0, 3)])?,
                [vec![], vec![], vec![0, 1], vec![0, 2]]
            );
        }
        Ok(())
    }

    /// The table that gives the fewest rows has the most promise as the
    /// first table. The right table of an outer join cannot be the first
    /// table.
    #[test]
    fn first_tables_by_promise_start_with_the_smallest_table() -> Result<()> {
        let inner = [None, Some(JoinType::Inner), Some(JoinType::Inner)];
        with_join_search(&inner, &[1000.0, 10.0, 100.0], &[], |join| {
            assert_eq!(first_tables_by_promise(join)?, [1, 2, 0]);
            Ok(())
        })?;
        let left_outer = [None, Some(JoinType::LeftOuter), Some(JoinType::Inner)];
        with_join_search(&left_outer, &[1000.0, 10.0, 100.0], &[], |join| {
            assert_eq!(first_tables_by_promise(join)?, [2, 0]);
            Ok(())
        })
    }

    fn empty_schema() -> Schema {
        Schema::default()
    }

    fn single_table_plan_cost(where_expr: Expr) -> Cost {
        let table =
            _create_btree_table("test_table", _create_column_list(&["value"], Type::Integer));
        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = vec![_create_table_reference(
            table,
            None,
            table_id_counter.next(),
        )];
        let table_references = TableReferences::new(joined_tables, vec![]);
        let available_indexes = AvailableIndexes::default();
        let mut where_clause = vec![WhereTerm::from(where_expr)];
        let constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
            &Resolver::empty_for_tests(),
        )
        .unwrap();
        let mut access_methods = Vec::new();
        let base_rows = default_base_rows(1);
        let schema = empty_schema();
        compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &constraints,
            &base_rows,
            &mut access_methods,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
            &Resolver::empty_for_tests(),
        )
        .unwrap()
        .unwrap()
        .cost
    }

    #[test]
    fn automatic_index_puts_equalities_before_ranges() {
        let mut table_id_counter = TableRefIdCounter::new();
        let outer = _create_table_reference(
            _create_btree_table("outer_rows", _create_column_list(&["k"], Type::Integer)),
            None,
            table_id_counter.next(),
        );
        let inner = _create_table_reference(
            _create_btree_table(
                "inner_rows",
                _create_column_list(&["x", "k"], Type::Integer),
            ),
            Some(JoinInfo {
                join_type: JoinType::Inner,
                using: vec![],
                no_reorder: false,
                lateral: false,
            }),
            table_id_counter.next(),
        );
        let inner_id = inner.internal_id;
        let outer_id = outer.internal_id;
        let table_references = TableReferences::new(vec![outer, inner], vec![]);
        let where_clause = vec![
            _create_binary_expr(
                _create_column_expr(inner_id, 0, false),
                Operator::Greater,
                _create_numeric_literal("10"),
            ),
            _create_binary_expr(
                _create_column_expr(inner_id, 1, false),
                Operator::Equals,
                _create_column_expr(outer_id, 0, false),
            ),
        ];
        let constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &AvailableIndexes::default(),
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
            &Resolver::empty_for_tests(),
        )
        .unwrap();

        let operators: Vec<_> = constraints[1]
            .temporary_index_terms
            .iter()
            .map(|term| {
                constraints[1].constraints[term.constraint_vec_pos]
                    .operator
                    .as_ast_operator()
                    .unwrap()
            })
            .collect();

        assert_eq!(operators, vec![Operator::Equals, Operator::Greater]);
    }

    /// `WHERE` work waits for every table it needs.
    #[test]
    fn where_work_runs_after_the_needed_tables() -> Result<()> {
        let mut table_id_counter = TableRefIdCounter::new();
        let first_id = table_id_counter.next();
        let second_id = table_id_counter.next();
        let joined_tables = vec![
            _create_table_reference(
                _create_btree_table("first", _create_column_list(&["value"], Type::Integer)),
                None,
                first_id,
            ),
            _create_table_reference(
                _create_btree_table("second", _create_column_list(&["value"], Type::Integer)),
                None,
                second_id,
            ),
        ];
        let table_references = TableReferences::new(joined_tables, vec![]);
        let check = |table_id| {
            _create_binary_expr(
                _create_column_expr(table_id, 0, false),
                Operator::Equals,
                _create_numeric_literal("1"),
            )
            .expr
        };
        let two_table_where = vec![WhereTerm::from(Expr::Binary(
            Box::new(check(first_id)),
            Operator::Or,
            Box::new(check(second_id)),
        ))];
        let where_terms = WhereTermsInfo::new(
            &two_table_where,
            &table_references,
            &[],
            &Resolver::empty_for_tests(),
            2,
        )?;

        let mut joined_mask = TableMask::default();
        joined_mask.set(0)?;
        assert!(ready_where_work(&where_terms, &joined_mask, 0, first_id).is_empty());

        joined_mask.set(1)?;
        let ready = ready_where_work(&where_terms, &joined_mask, 1, second_id);
        assert_eq!(ready.as_slice(), &[(0, where_terms.terms[0].extra_steps)]);
        let mut term = WhereTerm::from(Expr::Binary(
            Box::new(check(first_id)),
            Operator::Or,
            Box::new(check(first_id)),
        ));
        term.origin = WhereTermOrigin::Join(JoinOrigin::Outer(second_id));
        let outer_join_where = vec![term];
        let where_terms = WhereTermsInfo::new(
            &outer_join_where,
            &table_references,
            &[],
            &Resolver::empty_for_tests(),
            2,
        )?;

        let mut joined_mask = TableMask::default();
        joined_mask.set(0)?;
        assert!(ready_where_work(&where_terms, &joined_mask, 0, first_id).is_empty());

        joined_mask.set(1)?;
        let ready = ready_where_work(&where_terms, &joined_mask, 1, second_id);
        assert_eq!(ready.as_slice(), &[(0, where_terms.terms[0].extra_steps)]);
        Ok(())
    }

    #[test]
    fn connected_component_finishes_before_a_cross_join() -> Result<()> {
        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = (0..4)
            .map(|index| {
                _create_table_reference(
                    _create_btree_table(
                        &format!("table_{index}"),
                        _create_column_list(&["key"], Type::Integer),
                    ),
                    None,
                    table_id_counter.next(),
                )
            })
            .collect::<Vec<_>>();
        let mut where_clause = vec![
            _create_binary_expr(
                _create_column_expr(joined_tables[0].internal_id, 0, false),
                Operator::Equals,
                _create_column_expr(joined_tables[1].internal_id, 0, false),
            ),
            _create_binary_expr(
                _create_column_expr(joined_tables[2].internal_id, 0, false),
                Operator::Equals,
                _create_column_expr(joined_tables[3].internal_id, 0, false),
            ),
        ];
        let table_references = TableReferences::new(joined_tables, vec![]);
        let available_indexes = AvailableIndexes::default();
        let constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
            &Resolver::empty_for_tests(),
        )?;
        let base_table_rows =
            [1.0, 1_000_000.0, 10.0, 10.0].map(RowCountEstimate::HardcodedFallback);
        let mut access_methods = Vec::new();
        let schema = empty_schema();
        let plan = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &constraints,
            &base_table_rows,
            &mut access_methods,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
            &Resolver::empty_for_tests(),
        )?
        .unwrap();
        let order = plan.table_numbers().collect::<Vec<_>>();
        let component = |table| table / 2;

        assert_eq!(component(order[0]), component(order[1]), "order: {order:?}");
        assert_eq!(component(order[2]), component(order[3]), "order: {order:?}");
        assert_ne!(component(order[1]), component(order[2]), "order: {order:?}");
        Ok(())
    }

    #[test]
    fn equality_class_connects_columns_through_a_third_table() -> Result<()> {
        let (table_references, table_ids) =
            equality_test_tables([Type::Integer, Type::Integer, Type::Integer]);
        let mut where_clause = vec![
            _create_binary_expr(
                _create_column_expr(table_ids[0], 0, false),
                Operator::Equals,
                _create_column_expr(table_ids[1], 0, false),
            ),
            _create_binary_expr(
                _create_column_expr(table_ids[1], 0, false),
                Operator::Equals,
                _create_column_expr(table_ids[2], 0, false),
            ),
        ];

        super::super::constraints::add_implied_column_equalities(
            &mut where_clause,
            &table_references,
            &Resolver::empty_for_tests(),
        )?;

        assert_eq!(where_clause.len(), 3);
        assert!(where_clause[2].consumed);
        assert_eq!(
            table_mask_from_expr(&where_clause[2].expr, &table_references, &[])?,
            TableMask::try_from(0b101_u128)?
        );
        Ok(())
    }

    #[test]
    fn equality_class_does_not_cross_column_affinities() -> Result<()> {
        let (table_references, table_ids) =
            equality_test_tables([Type::Integer, Type::Integer, Type::Text]);
        let mut where_clause = vec![
            _create_binary_expr(
                _create_column_expr(table_ids[0], 0, false),
                Operator::Equals,
                _create_column_expr(table_ids[1], 0, false),
            ),
            _create_binary_expr(
                _create_column_expr(table_ids[1], 0, false),
                Operator::Equals,
                _create_column_expr(table_ids[2], 0, false),
            ),
        ];

        super::super::constraints::add_implied_column_equalities(
            &mut where_clause,
            &table_references,
            &Resolver::empty_for_tests(),
        )?;

        assert_eq!(where_clause.len(), 2);
        Ok(())
    }

    #[test]
    fn equality_class_does_not_link_rowid_aliases() -> Result<()> {
        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = (0..3)
            .map(|index| {
                _create_table_reference(
                    _create_btree_table(
                        &format!("table_{index}"),
                        vec![_create_column_rowid_alias("id")],
                    ),
                    None,
                    table_id_counter.next(),
                )
            })
            .collect::<Vec<_>>();
        let table_references = TableReferences::new(joined_tables, vec![]);
        let table_ids: [TableInternalId; 3] =
            std::array::from_fn(|index| table_references.joined_tables()[index].internal_id);
        let mut where_clause = vec![
            _create_binary_expr(
                _create_column_expr(table_ids[0], 0, true),
                Operator::Equals,
                _create_column_expr(table_ids[1], 0, true),
            ),
            _create_binary_expr(
                _create_column_expr(table_ids[1], 0, true),
                Operator::Equals,
                _create_column_expr(table_ids[2], 0, true),
            ),
        ];

        super::super::constraints::add_implied_column_equalities(
            &mut where_clause,
            &table_references,
            &Resolver::empty_for_tests(),
        )?;

        assert_eq!(where_clause.len(), 2);
        Ok(())
    }

    fn equality_test_tables(column_types: [Type; 3]) -> (TableReferences, [TableInternalId; 3]) {
        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = column_types
            .into_iter()
            .enumerate()
            .map(|(index, column_type)| {
                _create_table_reference(
                    _create_btree_table(
                        &format!("table_{index}"),
                        _create_column_list(&["key"], column_type),
                    ),
                    None,
                    table_id_counter.next(),
                )
            })
            .collect::<Vec<_>>();
        let table_references = TableReferences::new(joined_tables, vec![]);
        let table_ids =
            std::array::from_fn(|index| table_references.joined_tables()[index].internal_id);
        (table_references, table_ids)
    }

    #[test]
    fn test_seek_score_accounts_for_composite_index_prefix() {
        let mut table_id_counter = TableRefIdCounter::new();
        let t1 = _create_btree_table("table1", _create_column_list(&["x"], Type::Integer));
        let t2 = _create_btree_table(
            "table2",
            _create_column_list(&["x", "y", "z"], Type::Integer),
        );
        let joined_tables = vec![
            _create_table_reference(t1, None, table_id_counter.next()),
            _create_table_reference(
                t2,
                Some(JoinInfo {
                    join_type: JoinType::Inner,
                    using: vec![],
                    no_reorder: false,
                    lateral: false,
                }),
                table_id_counter.next(),
            ),
        ];

        const TABLE1: usize = 0;
        const TABLE2: usize = 1;

        let where_clause = vec![
            _create_binary_expr(
                _create_column_expr(joined_tables[TABLE2].internal_id, 0, false),
                ast::Operator::Equals,
                _create_column_expr(joined_tables[TABLE1].internal_id, 0, false),
            ),
            _create_binary_expr(
                _create_column_expr(joined_tables[TABLE2].internal_id, 1, false),
                ast::Operator::Equals,
                _create_numeric_literal("1"),
            ),
            _create_binary_expr(
                _create_column_expr(joined_tables[TABLE2].internal_id, 2, false),
                ast::Operator::Equals,
                _create_numeric_literal("2"),
            ),
        ];

        let single_col_index = _create_index("idx_table2_x", "table2", &[("x", 0)], false);
        let composite_index = _create_index(
            "idx_table2_xyz",
            "table2",
            &[("x", 0), ("y", 1), ("z", 2)],
            false,
        );

        let single_col_score = seek_score_for_indexes(
            &joined_tables,
            &where_clause,
            VecDeque::from([single_col_index]),
        );
        let composite_score = seek_score_for_indexes(
            &joined_tables,
            &where_clause,
            VecDeque::from([composite_index]),
        );

        assert!(composite_score > single_col_score);
    }

    #[test]
    fn plan_cost_counts_long_where_condition() {
        let table_id = TableInternalId::default();
        let check = |value| {
            Expr::Binary(
                Box::new(_create_column_expr(table_id, 0, false)),
                Operator::Equals,
                Box::new(_create_numeric_literal(value)),
            )
        };
        let simple_cost = single_table_plan_cost(check("1"));
        let long_cost = single_table_plan_cost(Expr::Binary(
            Box::new(check("1")),
            Operator::Or,
            Box::new(check("2")),
        ));

        assert!(
            long_cost > simple_cost,
            "simple cost: {simple_cost:?}, long cost: {long_cost:?}"
        );
    }

    #[test]
    /// Test that [compute_best_join_order] returns None when there are no table references.
    fn test_compute_best_join_order_empty() {
        let table_references = TableReferences::new(vec![], vec![]);
        let available_indexes = AvailableIndexes::default();
        let mut where_clause = vec![];

        let mut access_methods_arena = Vec::new();
        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
            &Resolver::empty_for_tests(),
        )
        .unwrap();

        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let result = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
            &Resolver::empty_for_tests(),
        )
        .unwrap();
        assert!(result.is_none());
    }

    #[test]
    /// Test that [compute_best_join_order] returns a table scan access method when the where clause is empty.
    fn test_compute_best_join_order_single_table_no_indexes() {
        let t1 = _create_btree_table("test_table", _create_column_list(&["id"], Type::Integer));
        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = vec![_create_table_reference(t1, None, table_id_counter.next())];
        let table_references = TableReferences::new(joined_tables, vec![]);
        let available_indexes = AvailableIndexes::default();
        let mut where_clause = vec![];

        let mut access_methods_arena = Vec::new();
        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
            &Resolver::empty_for_tests(),
        )
        .unwrap();

        // SELECT * from test_table
        // expecting best_best_plan() not to do any work due to empty where clause.
        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let best_plan = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
            &Resolver::empty_for_tests(),
        )
        .unwrap()
        .unwrap();
        // Should just be a table scan access method
        let access_method = &access_methods_arena[best_plan.data[0].1];
        let (iter_dir, _, constraint_refs) = _as_btree(access_method);
        assert!(constraint_refs.is_empty());
        assert!(iter_dir == IterationDirection::Forwards);
    }

    #[test]
    fn full_rowid_scan_costs_the_same_with_and_without_order_by() {
        let t1 = _create_btree_table(
            "t1",
            vec![
                _create_column_rowid_alias("id"),
                _create_column_of_type("a", Type::Integer),
            ],
        );
        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = vec![_create_table_reference(t1, None, table_id_counter.next())];
        let order_by_id = OrderTarget {
            columns: vec![ColumnOrder {
                table_id: joined_tables[0].internal_id,
                target: ColumnTarget::Column(0),
                order: SortOrder::Asc,
                collation: CollationSeq::BINARY,
                nulls_order: None,
            }],
            purpose: OrderTargetPurpose::EliminatesSort(EliminatesSortBy::Order),
        };
        let table_references = TableReferences::new(joined_tables, vec![]);
        let available_indexes = AvailableIndexes::default();
        let schema = empty_schema();
        let table_constraints = constraints_from_where_clause(
            &[],
            &table_references,
            &available_indexes,
            &[],
            &schema,
            &DEFAULT_PARAMS,
            &Resolver::empty_for_tests(),
        )
        .unwrap();
        let base_table_rows = default_base_rows(1);

        let plan_cost = |order_target: Option<&OrderTarget>| {
            let mut access_methods_arena = Vec::new();
            let best_plan = compute_best_join_order(
                table_references.joined_tables(),
                1.0,
                order_target,
                &table_constraints,
                &base_table_rows,
                &mut access_methods_arena,
                &mut [],
                &[],
                &[],
                &DEFAULT_PARAMS,
                &AnalyzeStats::default(),
                &available_indexes,
                &table_references,
                &schema,
                &Resolver::empty_for_tests(),
            )
            .unwrap()
            .unwrap();
            let (_, index, constraint_refs) = _as_btree(&access_methods_arena[best_plan.data[0].1]);
            assert!(index.is_none());
            assert!(constraint_refs.is_empty());
            best_plan.cost.0
        };

        let unordered_cost = plan_cost(None);
        let ordered_cost = plan_cost(Some(&order_by_id));
        assert!(
            (ordered_cost - unordered_cost).abs() < 1e-9,
            "ordered full rowid scan costs {ordered_cost}, unordered costs {unordered_cost}"
        );
    }

    #[test]
    /// Test that [compute_best_join_order] returns a RowidEq access method when the where clause has an EQ constraint on the rowid alias.
    fn test_compute_best_join_order_single_table_rowid_eq() {
        let t1 = _create_btree_table("test_table", vec![_create_column_rowid_alias("id")]);
        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = vec![_create_table_reference(t1, None, table_id_counter.next())];

        let mut where_clause = vec![_create_binary_expr(
            _create_column_expr(joined_tables[0].internal_id, 0, true), // table 0, column 0 (rowid)
            ast::Operator::Equals,
            _create_numeric_literal("42"),
        )];

        let table_references = TableReferences::new(joined_tables, vec![]);
        let mut access_methods_arena = Vec::new();
        let available_indexes = AvailableIndexes::default();
        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
            &Resolver::empty_for_tests(),
        )
        .unwrap();

        // SELECT * FROM test_table WHERE id = 42
        // expecting a RowidEq access method because id is a rowid alias.
        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let result = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
            &Resolver::empty_for_tests(),
        )
        .unwrap();
        assert!(result.is_some());
        let best_plan = result.unwrap();
        assert_eq!(best_plan.table_numbers().collect::<Vec<_>>(), vec![0]);
        let access_method = &access_methods_arena[best_plan.data[0].1];
        let (iter_dir, _, constraint_refs) = _as_btree(access_method);
        assert!(!constraint_refs.is_empty());
        assert!(iter_dir == IterationDirection::Forwards);
        assert!(constraint_refs.len() == 1);
        assert!(
            table_constraints[0].constraints
                [constraint_refs[0].eq.as_ref().unwrap().constraint_pos]
                .where_clause_pos
                == (0, BinaryExprSide::Rhs)
        );
    }

    #[test]
    /// Test that [compute_best_join_order] returns an IndexScan access method when the where clause has an EQ constraint on a primary key.
    fn test_compute_best_join_order_single_table_pk_eq() {
        let t1 = _create_btree_table(
            "test_table",
            vec![_create_column_of_type("id", Type::Integer)],
        );
        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = vec![_create_table_reference(t1, None, table_id_counter.next())];

        let mut where_clause = vec![_create_binary_expr(
            _create_column_expr(joined_tables[0].internal_id, 0, false), // table 0, column 0 (id)
            ast::Operator::Equals,
            _create_numeric_literal("42"),
        )];

        let table_references = TableReferences::new(joined_tables, vec![]);
        let mut access_methods_arena = Vec::new();
        let mut available_indexes = AvailableIndexes::default();
        let index = Arc::new(Index {
            name: Ident::internal("sqlite_autoindex_test_table_1".to_string()),
            table_name: "test_table".to_string(),
            where_clause: None,
            prefilter: None,
            columns: crate::alloc::vec![IndexColumn::new(
                "id",
                0,
                crate::translate::collate::CollationSeq::BINARY
            )],
            unique: true,
            ephemeral: false,
            root_page: 1,
            has_rowid: true,
            index_method: None,
            on_conflict: None,
            constraint: None,
            bound: None,
        });
        available_indexes.insert_for_table_name(
            table_references.joined_tables(),
            "test_table",
            VecDeque::from([index]),
        );

        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
            &Resolver::empty_for_tests(),
        )
        .unwrap();
        // SELECT * FROM test_table WHERE id = 42
        // expecting an IndexScan access method because id is a primary key with an index
        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let result = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
            &Resolver::empty_for_tests(),
        )
        .unwrap();
        assert!(result.is_some());
        let best_plan = result.unwrap();
        assert_eq!(best_plan.table_numbers().collect::<Vec<_>>(), vec![0]);
        let access_method = &access_methods_arena[best_plan.data[0].1];
        let (iter_dir, index, constraint_refs) = _as_btree(access_method);
        assert!(!constraint_refs.is_empty());
        assert!(iter_dir == IterationDirection::Forwards);
        assert!(index.as_ref().unwrap().name.as_str() == "sqlite_autoindex_test_table_1");
        assert!(constraint_refs.len() == 1);
        assert!(
            table_constraints[0].constraints
                [constraint_refs[0].eq.as_ref().unwrap().constraint_pos]
                .where_clause_pos
                == (0, BinaryExprSide::Rhs)
        );
    }

    #[test]
    /// Test that [compute_best_join_order] moves the outer table to the inner position when an index can be used on it, but not the original inner table.
    fn test_compute_best_join_order_two_tables() {
        let t1 = _create_btree_table("table1", _create_column_list(&["id"], Type::Integer));
        let t2 = _create_btree_table("table2", _create_column_list(&["id"], Type::Integer));

        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = vec![
            _create_table_reference(t1, None, table_id_counter.next()),
            _create_table_reference(
                t2,
                Some(JoinInfo {
                    join_type: JoinType::Inner,
                    using: vec![],
                    no_reorder: false,
                    lateral: false,
                }),
                table_id_counter.next(),
            ),
        ];

        const TABLE1: usize = 0;
        const TABLE2: usize = 1;

        let mut available_indexes = AvailableIndexes::default();
        // Index on the outer table (table1)
        let index1 = Arc::new(Index {
            name: Ident::internal("index1".to_string()),
            table_name: "table1".to_string(),
            where_clause: None,
            prefilter: None,
            columns: crate::alloc::vec![IndexColumn::new(
                "id",
                0,
                crate::translate::collate::CollationSeq::BINARY
            )],
            unique: true,
            ephemeral: false,
            root_page: 1,
            has_rowid: true,
            index_method: None,
            on_conflict: None,
            constraint: None,
            bound: None,
        });
        available_indexes.insert_for_table_name(&joined_tables, "table1", VecDeque::from([index1]));

        // SELECT * FROM table1 JOIN table2 WHERE table1.id = table2.id
        // expecting table2 to be chosen first due to the index on table1.id
        let mut where_clause = vec![_create_binary_expr(
            _create_column_expr(joined_tables[TABLE1].internal_id, 0, false), // table1.id
            ast::Operator::Equals,
            _create_column_expr(joined_tables[TABLE2].internal_id, 0, false), // table2.id
        )];

        let table_references = TableReferences::new(joined_tables, vec![]);
        let mut access_methods_arena = Vec::new();
        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
            &Resolver::empty_for_tests(),
        )
        .unwrap();

        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let result = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
            &Resolver::empty_for_tests(),
        )
        .unwrap();
        assert!(result.is_some());
        let best_plan = result.unwrap();
        assert_eq!(best_plan.table_numbers().collect::<Vec<_>>(), vec![1, 0]);
        let access_method = &access_methods_arena[best_plan.data[0].1];
        let (iter_dir, _, constraint_refs) = _as_btree(access_method);
        assert!(constraint_refs.is_empty());
        assert!(iter_dir == IterationDirection::Forwards);
        let access_method = &access_methods_arena[best_plan.data[1].1];
        let (iter_dir, index, constraint_refs) = _as_btree(access_method);
        assert!(!constraint_refs.is_empty());
        assert!(iter_dir == IterationDirection::Forwards);
        assert!(index.as_ref().unwrap().name.as_str() == "index1");
        assert!(constraint_refs.len() == 1);
        assert!(
            table_constraints[TABLE1].constraints
                [constraint_refs[0].eq.as_ref().unwrap().constraint_pos]
                .where_clause_pos
                == (0, BinaryExprSide::Rhs)
        );
    }

    #[test]
    /// Test that [compute_best_join_order] returns a sensible order and plan for three tables, each with indexes.
    fn test_compute_best_join_order_three_tables_indexed() {
        let table_orders = _create_btree_table(
            "orders",
            vec![
                _create_column_of_type("id", Type::Integer),
                _create_column_of_type("customer_id", Type::Integer),
                _create_column_of_type("total", Type::Integer),
            ],
        );
        let table_customers = _create_btree_table(
            "customers",
            vec![
                _create_column_of_type("id", Type::Integer),
                _create_column_of_type("name", Type::Integer),
            ],
        );
        let table_order_items = _create_btree_table(
            "order_items",
            vec![
                _create_column_of_type("id", Type::Integer),
                _create_column_of_type("order_id", Type::Integer),
                _create_column_of_type("product_id", Type::Integer),
                _create_column_of_type("quantity", Type::Integer),
            ],
        );

        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = vec![
            _create_table_reference(table_orders, None, table_id_counter.next()),
            _create_table_reference(
                table_customers,
                Some(JoinInfo {
                    join_type: JoinType::Inner,
                    using: vec![],
                    no_reorder: false,
                    lateral: false,
                }),
                table_id_counter.next(),
            ),
            _create_table_reference(
                table_order_items,
                Some(JoinInfo {
                    join_type: JoinType::Inner,
                    using: vec![],
                    no_reorder: false,
                    lateral: false,
                }),
                table_id_counter.next(),
            ),
        ];

        const TABLE_NO_ORDERS: usize = 0;
        const TABLE_NO_CUSTOMERS: usize = 1;
        const TABLE_NO_ORDER_ITEMS: usize = 2;

        let mut available_indexes = AvailableIndexes::default();
        ["orders", "customers", "order_items"]
            .iter()
            .for_each(|table_name| {
                // add primary key index called sqlite_autoindex_<tablename>_1
                let index_name = format!("sqlite_autoindex_{table_name}_1");
                let index = Arc::new(Index {
                    name: Ident::internal(index_name),
                    where_clause: None,
                    prefilter: None,
                    table_name: table_name.to_string(),
                    columns: crate::alloc::vec![IndexColumn::new(
                        "id",
                        0,
                        crate::translate::collate::CollationSeq::BINARY
                    )],
                    unique: true,
                    ephemeral: false,
                    root_page: 1,
                    has_rowid: true,
                    index_method: None,
                    on_conflict: None,
                    constraint: None,
                    bound: None,
                });
                available_indexes.insert_for_table_name(
                    &joined_tables,
                    table_name,
                    VecDeque::from([index]),
                );
            });
        let customer_id_idx = Arc::new(Index {
            name: Ident::internal("orders_customer_id_idx".to_string()),
            table_name: "orders".to_string(),
            where_clause: None,
            prefilter: None,
            columns: crate::alloc::vec![IndexColumn::new(
                "customer_id",
                1,
                crate::translate::collate::CollationSeq::BINARY
            )],
            unique: false,
            ephemeral: false,
            root_page: 1,
            has_rowid: true,
            index_method: None,
            on_conflict: None,
            constraint: None,
            bound: None,
        });
        let order_id_idx = Arc::new(Index {
            name: Ident::internal("order_items_order_id_idx".to_string()),
            table_name: "order_items".to_string(),
            where_clause: None,
            prefilter: None,
            columns: crate::alloc::vec![IndexColumn::new(
                "order_id",
                1,
                crate::translate::collate::CollationSeq::BINARY
            )],
            unique: false,
            ephemeral: false,
            root_page: 1,
            has_rowid: true,
            index_method: None,
            on_conflict: None,
            constraint: None,
            bound: None,
        });

        available_indexes.push_front_for_table_name(&joined_tables, "orders", customer_id_idx);
        available_indexes.push_front_for_table_name(&joined_tables, "order_items", order_id_idx);

        // SELECT * FROM orders JOIN customers JOIN order_items
        // WHERE orders.customer_id = customers.id AND orders.id = order_items.order_id AND customers.id = 42
        // expecting customers to be chosen first due to the index on customers.id and it having a selective filter (=42)
        // then orders to be chosen next due to the index on orders.customer_id
        // then order_items to be chosen last due to the index on order_items.order_id
        let mut where_clause = vec![
            // orders.customer_id = customers.id
            _create_binary_expr(
                _create_column_expr(joined_tables[TABLE_NO_ORDERS].internal_id, 1, false), // orders.customer_id
                ast::Operator::Equals,
                _create_column_expr(joined_tables[TABLE_NO_CUSTOMERS].internal_id, 0, false), // customers.id
            ),
            // orders.id = order_items.order_id
            _create_binary_expr(
                _create_column_expr(joined_tables[TABLE_NO_ORDERS].internal_id, 0, false), // orders.id
                ast::Operator::Equals,
                _create_column_expr(joined_tables[TABLE_NO_ORDER_ITEMS].internal_id, 1, false), // order_items.order_id
            ),
            // customers.id = 42
            _create_binary_expr(
                _create_column_expr(joined_tables[TABLE_NO_CUSTOMERS].internal_id, 0, false), // customers.id
                ast::Operator::Equals,
                _create_numeric_literal("42"),
            ),
        ];

        let table_references = TableReferences::new(joined_tables, vec![]);
        let mut access_methods_arena = Vec::new();
        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
            &Resolver::empty_for_tests(),
        )
        .unwrap();

        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let result = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
            &Resolver::empty_for_tests(),
        )
        .unwrap();
        assert!(result.is_some());
        let best_plan = result.unwrap();

        // Customers (due to =42 filter) -> Orders (due to index on customer_id) -> Order_items (due to index on order_id)
        assert_eq!(
            best_plan.table_numbers().collect::<Vec<_>>(),
            vec![TABLE_NO_CUSTOMERS, TABLE_NO_ORDERS, TABLE_NO_ORDER_ITEMS]
        );

        let access_method = &access_methods_arena[best_plan.data[0].1];
        let (iter_dir, index, constraint_refs) = _as_btree(access_method);
        assert!(iter_dir == IterationDirection::Forwards);
        assert!(index.as_ref().unwrap().name.as_str() == "sqlite_autoindex_customers_1");
        assert!(constraint_refs.len() == 1);
        let constraint = &table_constraints[TABLE_NO_CUSTOMERS].constraints
            [constraint_refs[0].eq.as_ref().unwrap().constraint_pos];
        assert!(constraint.lhs_mask.is_empty());

        let access_method = &access_methods_arena[best_plan.data[1].1];
        let (iter_dir, index, constraint_refs) = _as_btree(access_method);
        assert!(iter_dir == IterationDirection::Forwards);
        assert!(index.as_ref().unwrap().name.as_str() == "orders_customer_id_idx");
        assert!(constraint_refs.len() == 1);
        let constraint = &table_constraints[TABLE_NO_ORDERS].constraints
            [constraint_refs[0].eq.as_ref().unwrap().constraint_pos];
        assert!(constraint.lhs_mask.get(TABLE_NO_CUSTOMERS));

        let access_method = &access_methods_arena[best_plan.data[2].1];
        let (iter_dir, index, constraint_refs) = _as_btree(access_method);
        assert!(iter_dir == IterationDirection::Forwards);
        assert!(index.as_ref().unwrap().name.as_str() == "order_items_order_id_idx");
        assert!(constraint_refs.len() == 1);
        let constraint = &table_constraints[TABLE_NO_ORDER_ITEMS].constraints
            [constraint_refs[0].eq.as_ref().unwrap().constraint_pos];
        assert!(constraint.lhs_mask.get(TABLE_NO_ORDERS));
    }

    struct TestColumn {
        name: String,
        ty: Type,
        is_rowid_alias: bool,
    }

    impl Default for TestColumn {
        fn default() -> Self {
            Self {
                name: "a".to_string(),
                ty: Type::Integer,
                is_rowid_alias: false,
            }
        }
    }

    #[test]
    fn test_join_order_three_tables_no_indexes() {
        let t1 = _create_btree_table("t1", _create_column_list(&["id", "foo"], Type::Integer));
        let t2 = _create_btree_table("t2", _create_column_list(&["id", "foo"], Type::Integer));
        let t3 = _create_btree_table("t3", _create_column_list(&["id", "foo"], Type::Integer));

        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = vec![
            _create_table_reference(t1, None, table_id_counter.next()),
            _create_table_reference(
                t2,
                Some(JoinInfo {
                    join_type: JoinType::Inner,
                    using: vec![],
                    no_reorder: false,
                    lateral: false,
                }),
                table_id_counter.next(),
            ),
            _create_table_reference(
                t3,
                Some(JoinInfo {
                    join_type: JoinType::Inner,
                    using: vec![],
                    no_reorder: false,
                    lateral: false,
                }),
                table_id_counter.next(),
            ),
        ];

        let mut where_clause = vec![
            // t2.foo = 42 (equality filter, more selective)
            _create_binary_expr(
                _create_column_expr(joined_tables[1].internal_id, 1, false), // table 1, column 1 (foo)
                ast::Operator::Equals,
                _create_numeric_literal("42"),
            ),
            // t1.foo > 10 (inequality filter, less selective)
            _create_binary_expr(
                _create_column_expr(joined_tables[0].internal_id, 1, false), // table 0, column 1 (foo)
                ast::Operator::Greater,
                _create_numeric_literal("10"),
            ),
        ];

        let table_references = TableReferences::new(joined_tables, vec![]);
        let available_indexes = AvailableIndexes::default();
        let mut access_methods_arena = Vec::new();
        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
            &Resolver::empty_for_tests(),
        )
        .unwrap();

        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let best_plan = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
            &Resolver::empty_for_tests(),
        )
        .unwrap()
        .unwrap();

        // Put the table with no filter first. The two inner tables can then
        // build an automatic index once instead of scanning once per outer row.
        assert_eq!(best_plan.table_numbers().collect::<Vec<_>>(), vec![2, 1, 0]);

        let access_method = &access_methods_arena[best_plan.data[0].1];
        let (iter_dir, index, constraint_refs) = _as_btree(access_method);
        assert!(constraint_refs.is_empty());
        assert!(iter_dir == IterationDirection::Forwards);
        assert!(index.is_none());

        let access_method = &access_methods_arena[best_plan.data[1].1];
        let (iter_dir, index, constraint_refs) = _as_btree(access_method);
        assert!(constraint_refs.is_empty());
        assert!(iter_dir == IterationDirection::Forwards);
        assert!(index.is_none());
        assert!(matches!(
            access_method.params,
            AccessMethodParams::BTreeTable {
                build_index: true,
                ..
            }
        ));

        let access_method = &access_methods_arena[best_plan.data[2].1];
        let (iter_dir, index, constraint_refs) = _as_btree(access_method);
        assert!(constraint_refs.is_empty());
        assert!(iter_dir == IterationDirection::Forwards);
        assert!(index.is_none());
        assert!(matches!(
            access_method.params,
            AccessMethodParams::BTreeTable {
                build_index: true,
                ..
            }
        ));
    }

    #[test]
    /// Test that [compute_best_join_order] chooses a "fact table" as the outer table,
    /// when it has a foreign key to all dimension tables.
    fn test_compute_best_join_order_star_schema() {
        const NUM_DIM_TABLES: usize = 9;
        const FACT_TABLE_IDX: usize = 9;

        // Create fact table with foreign keys to all dimension tables
        let mut fact_columns = vec![_create_column_rowid_alias("id")];
        for i in 0..NUM_DIM_TABLES {
            fact_columns.push(_create_column_of_type(&format!("dim{i}_id"), Type::Integer));
        }
        let fact_table = _create_btree_table("fact", fact_columns);

        // Create dimension tables, each with an id and value column
        let dim_tables: Vec<_> = (0..NUM_DIM_TABLES)
            .map(|i| {
                _create_btree_table(
                    &format!("dim{i}"),
                    vec![
                        _create_column_rowid_alias("id"),
                        _create_column_of_type("value", Type::Integer),
                    ],
                )
            })
            .collect();

        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = {
            let mut refs = vec![_create_table_reference(
                dim_tables[0].clone(),
                None,
                table_id_counter.next(),
            )];
            refs.extend(dim_tables.iter().skip(1).map(|t| {
                _create_table_reference(
                    t.clone(),
                    Some(JoinInfo {
                        join_type: JoinType::Inner,
                        using: vec![],
                        no_reorder: false,
                        lateral: false,
                    }),
                    table_id_counter.next(),
                )
            }));
            refs.push(_create_table_reference(
                fact_table,
                Some(JoinInfo {
                    join_type: JoinType::Inner,
                    using: vec![],
                    no_reorder: false,
                    lateral: false,
                }),
                table_id_counter.next(),
            ));
            refs
        };

        let mut where_clause = vec![];

        // Add join conditions between fact and each dimension table
        for i in 0..NUM_DIM_TABLES {
            let internal_id_fact = joined_tables[FACT_TABLE_IDX].internal_id;
            let internal_id_other = joined_tables[i].internal_id;
            where_clause.push(_create_binary_expr(
                _create_column_expr(internal_id_fact, i + 1, false), // fact.dimX_id
                ast::Operator::Equals,
                _create_column_expr(internal_id_other, 0, true), // dimX.id
            ));
        }

        let table_references = TableReferences::new(joined_tables, vec![]);
        let mut access_methods_arena = Vec::new();
        let available_indexes = AvailableIndexes::default();
        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
            &Resolver::empty_for_tests(),
        )
        .unwrap();

        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let result = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
            &Resolver::empty_for_tests(),
        )
        .unwrap();
        assert!(result.is_some());
        let best_plan = result.unwrap();

        // Expected optimal order: fact table as outer, with rowid seeks in any order on each dimension table
        // Verify fact table is selected as the outer table as all the other tables can use SeekRowid
        assert_eq!(
            best_plan.table_numbers().next().unwrap(),
            FACT_TABLE_IDX,
            "First table should be fact (table {}) due to available index, got table {} instead",
            FACT_TABLE_IDX,
            best_plan.table_numbers().next().unwrap()
        );

        // Verify access methods
        let access_method = &access_methods_arena[best_plan.data[0].1];
        let (iter_dir, index, constraint_refs) = _as_btree(access_method);
        assert!(iter_dir == IterationDirection::Forwards);
        assert!(index.is_none());
        assert!(constraint_refs.is_empty());

        for (table_number, access_method_index) in best_plan.data.iter().skip(1) {
            let access_method = &access_methods_arena[*access_method_index];
            let (iter_dir, index, constraint_refs) = _as_btree(access_method);
            assert!(iter_dir == IterationDirection::Forwards);
            assert!(index.is_none());
            assert!(constraint_refs.len() == 1);
            let constraint = &table_constraints[*table_number].constraints
                [constraint_refs[0].eq.as_ref().unwrap().constraint_pos];
            assert!(constraint.lhs_mask.get(FACT_TABLE_IDX));
            assert!(constraint.operator.as_ast_operator() == Some(ast::Operator::Equals));
        }
    }

    #[test]
    /// Test that [compute_best_join_order] figures out that the tables form a "linked list" pattern
    /// where a column in each table points to an indexed column in the next table,
    /// and chooses the best order based on that.
    fn test_compute_best_join_order_linked_list() {
        const NUM_TABLES: usize = 5;

        // Create tables t1 -> t2 -> t3 -> t4 -> t5 where there is a foreign key from each table to the next
        let mut tables = Vec::with_capacity(NUM_TABLES);
        for i in 0..NUM_TABLES {
            let mut columns = vec![_create_column_rowid_alias("id")];
            if i < NUM_TABLES - 1 {
                columns.push(_create_column_of_type("next_id", Type::Integer));
            }
            tables.push(_create_btree_table(&format!("t{}", i + 1), columns));
        }

        let available_indexes = AvailableIndexes::default();

        let mut table_id_counter = TableRefIdCounter::new();
        // Create table references
        let joined_tables: Vec<_> = tables
            .iter()
            .map(|t| _create_table_reference(t.clone(), None, table_id_counter.next()))
            .collect();

        // Create where clause linking each table to the next
        let mut where_clause = Vec::new();
        for i in 0..NUM_TABLES - 1 {
            let internal_id_left = joined_tables[i].internal_id;
            let internal_id_right = joined_tables[i + 1].internal_id;
            where_clause.push(_create_binary_expr(
                _create_column_expr(internal_id_left, 1, false), // ti.next_id
                ast::Operator::Equals,
                _create_column_expr(internal_id_right, 0, true), // t(i+1).id
            ));
        }

        let table_references = TableReferences::new(joined_tables, vec![]);
        let mut access_methods_arena = Vec::new();
        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
            &Resolver::empty_for_tests(),
        )
        .unwrap();

        // Run the optimizer
        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let best_plan = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
            &Resolver::empty_for_tests(),
        )
        .unwrap()
        .unwrap();

        // Verify the join order is exactly t1 -> t2 -> t3 -> t4 -> t5
        for i in 0..NUM_TABLES {
            assert_eq!(
                best_plan.table_numbers().nth(i).unwrap(),
                i,
                "Expected table {} at position {}, got table {} instead",
                i,
                i,
                best_plan.table_numbers().nth(i).unwrap()
            );
        }

        // Verify access methods:
        // - First table should use Table scan
        let access_method = &access_methods_arena[best_plan.data[0].1];
        let (iter_dir, index, constraint_refs) = _as_btree(access_method);
        assert!(iter_dir == IterationDirection::Forwards);
        assert!(index.is_none());
        assert!(constraint_refs.is_empty());

        // all of the rest should use rowid equality
        for (i, table_constraints) in table_constraints
            .iter()
            .enumerate()
            .take(NUM_TABLES)
            .skip(1)
        {
            let access_method = &access_methods_arena[best_plan.data[i].1];
            let (iter_dir, index, constraint_refs) = _as_btree(access_method);
            assert!(iter_dir == IterationDirection::Forwards);
            assert!(index.is_none());
            assert!(constraint_refs.len() == 1);
            let constraint = &table_constraints.constraints
                [constraint_refs[0].eq.as_ref().unwrap().constraint_pos];
            assert!(constraint.lhs_mask.get(i - 1));
            assert!(constraint.operator.as_ast_operator() == Some(ast::Operator::Equals));
        }
    }

    #[test]
    /// Test that [compute_best_join_order] figures out that the index can't be used when only the second column is referenced
    fn test_index_second_column_only() {
        let mut joined_tables = Vec::new();

        let mut table_id_counter = TableRefIdCounter::new();

        // Create a table with two columns
        let table = _create_btree_table("t1", _create_column_list(&["x", "y"], Type::Integer));

        // Create a two-column index on (x,y)
        let index = Arc::new(Index {
            name: Ident::internal("idx_xy".to_string()),
            table_name: "t1".to_string(),
            where_clause: None,
            prefilter: None,
            columns: crate::alloc::vec![
                IndexColumn::new("x", 0, crate::translate::collate::CollationSeq::BINARY),
                IndexColumn::new("y", 1, crate::translate::collate::CollationSeq::BINARY),
            ],
            unique: false,
            root_page: 2,
            ephemeral: false,
            has_rowid: true,
            index_method: None,
            on_conflict: None,
            constraint: None,
            bound: None,
        });

        let mut available_indexes = AvailableIndexes::default();

        let table = Table::BTree(table);
        joined_tables.push(JoinedTable {
            op: Operation::default_scan_for(&table),
            unmatched_right_rows_plan: None,
            table,
            internal_id: table_id_counter.next(),
            identifier: "t1".into(),
            has_alias: false,
            join_info: None,
            col_used_mask: ColumnUsedMask::default(),
            column_use_counts: Vec::new(),
            expression_index_usages: Vec::new(),
            namespace: NamespaceRef::root_of(MAIN_DB_ID),
            plan_estimate: None,
            row_filter: None,
            permissions: None,
            indexed: None,
        });
        available_indexes.insert_for_table_name(&joined_tables, "t1", VecDeque::from([index]));

        // Create where clause that only references second column
        let mut where_clause = vec![WhereTerm {
            expr: Expr::Binary(
                Box::new(Expr::Column {
                    database: None,
                    table: joined_tables[0].internal_id,
                    column: 1,
                    is_rowid_alias: false,
                }),
                ast::Operator::Equals,
                Box::new(Expr::Literal(ast::Literal::Numeric(5.to_string()))),
            ),
            origin: WhereTermOrigin::Where,
            consumed: false,
        }];

        let table_references = TableReferences::new(joined_tables, vec![]);
        let mut access_methods_arena = Vec::new();
        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
            &Resolver::empty_for_tests(),
        )
        .unwrap();

        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let best_plan = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
            &Resolver::empty_for_tests(),
        )
        .unwrap()
        .unwrap();

        // Verify access method is a scan, not a seek, because the index can't be used when only the second column is referenced
        let access_method = &access_methods_arena[best_plan.data[0].1];
        let (_, _, constraint_refs) = _as_btree(access_method);
        assert!(constraint_refs.is_empty());
    }

    #[test]
    /// Test that an index with a gap in referenced columns (e.g. index on (a,b,c), where clause on a and c)
    /// only uses the prefix before the gap.
    fn test_index_skips_middle_column() {
        let mut table_id_counter = TableRefIdCounter::new();
        let mut joined_tables = Vec::new();
        let mut available_indexes = AvailableIndexes::default();

        let columns = _create_column_list(&["c1", "c2", "c3"], Type::Integer);
        let table = _create_btree_table("t1", columns);
        let index = Arc::new(Index {
            name: Ident::internal("idx1".to_string()),
            table_name: "t1".to_string(),
            where_clause: None,
            prefilter: None,
            columns: crate::alloc::vec![
                IndexColumn::new("c1", 0, crate::translate::collate::CollationSeq::BINARY),
                IndexColumn::new("c2", 1, crate::translate::collate::CollationSeq::BINARY),
                IndexColumn::new("c3", 2, crate::translate::collate::CollationSeq::BINARY),
            ],
            unique: false,
            root_page: 2,
            ephemeral: false,
            has_rowid: true,
            index_method: None,
            on_conflict: None,
            constraint: None,
            bound: None,
        });
        let table = Table::BTree(table);
        joined_tables.push(JoinedTable {
            op: Operation::default_scan_for(&table),
            unmatched_right_rows_plan: None,
            table,
            internal_id: table_id_counter.next(),
            identifier: "t1".into(),
            has_alias: false,
            join_info: None,
            col_used_mask: ColumnUsedMask::default(),
            column_use_counts: Vec::new(),
            expression_index_usages: Vec::new(),
            namespace: NamespaceRef::root_of(MAIN_DB_ID),
            plan_estimate: None,
            row_filter: None,
            permissions: None,
            indexed: None,
        });
        available_indexes.insert_for_table_name(&joined_tables, "t1", VecDeque::from([index]));

        // Create where clause that references first and third columns
        let mut where_clause = vec![
            WhereTerm {
                expr: Expr::Binary(
                    Box::new(Expr::Column {
                        database: None,
                        table: joined_tables[0].internal_id,
                        column: 0, // c1
                        is_rowid_alias: false,
                    }),
                    ast::Operator::Equals,
                    Box::new(Expr::Literal(ast::Literal::Numeric(5.to_string()))),
                ),
                origin: WhereTermOrigin::Where,
                consumed: false,
            },
            WhereTerm {
                expr: Expr::Binary(
                    Box::new(Expr::Column {
                        database: None,
                        table: joined_tables[0].internal_id,
                        column: 2, // c3
                        is_rowid_alias: false,
                    }),
                    ast::Operator::Equals,
                    Box::new(Expr::Literal(ast::Literal::Numeric(7.to_string()))),
                ),
                origin: WhereTermOrigin::Where,
                consumed: false,
            },
        ];

        let table_references = TableReferences::new(joined_tables, vec![]);
        let mut access_methods_arena = Vec::new();
        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
            &Resolver::empty_for_tests(),
        )
        .unwrap();

        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let best_plan = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
            &Resolver::empty_for_tests(),
        )
        .unwrap()
        .unwrap();

        // Verify access method is a seek, and only uses the first column of the index
        let access_method = &access_methods_arena[best_plan.data[0].1];
        let (_, index, constraint_refs) = _as_btree(access_method);
        assert!(index.as_ref().is_some_and(|i| i.name.as_str() == "idx1"));
        assert!(constraint_refs.len() == 1);
        let constraint = &table_constraints[0].constraints
            [constraint_refs[0].eq.as_ref().unwrap().constraint_pos];
        assert!(constraint.operator.as_ast_operator() == Some(ast::Operator::Equals));
        assert!(constraint.table_col_pos == Some(0)); // c1
    }

    #[test]
    /// Test that an index seek stops after a range operator.
    /// e.g. index on (a,b,c), where clause a=1, b>2, c=3. Only a and b should be used for seek.
    fn test_index_stops_at_range_operator() {
        let mut table_id_counter = TableRefIdCounter::new();
        let mut joined_tables = Vec::new();
        let mut available_indexes = AvailableIndexes::default();

        let columns = _create_column_list(&["c1", "c2", "c3"], Type::Integer);
        let table = _create_btree_table("t1", columns);
        let index = Arc::new(Index {
            name: Ident::internal("idx1".to_string()),
            table_name: "t1".to_string(),
            where_clause: None,
            prefilter: None,
            columns: IndexColumn::new_many(vec!["c1", "c2", "c3"]),
            root_page: 2,
            ephemeral: false,
            has_rowid: true,
            unique: false,
            index_method: None,
            on_conflict: None,
            constraint: None,
            bound: None,
        });
        let table = Table::BTree(table);
        joined_tables.push(JoinedTable {
            op: Operation::default_scan_for(&table),
            unmatched_right_rows_plan: None,
            table,
            internal_id: table_id_counter.next(),
            identifier: "t1".into(),
            has_alias: false,
            join_info: None,
            col_used_mask: ColumnUsedMask::default(),
            column_use_counts: Vec::new(),
            expression_index_usages: Vec::new(),
            namespace: NamespaceRef::root_of(MAIN_DB_ID),
            plan_estimate: None,
            row_filter: None,
            permissions: None,
            indexed: None,
        });
        available_indexes.insert_for_table_name(&joined_tables, "t1", VecDeque::from([index]));

        // Create where clause: c1 = 5 AND c2 > 10 AND c3 = 7
        let mut where_clause = vec![
            WhereTerm {
                expr: Expr::Binary(
                    Box::new(Expr::Column {
                        database: None,
                        table: joined_tables[0].internal_id,
                        column: 0, // c1
                        is_rowid_alias: false,
                    }),
                    ast::Operator::Equals,
                    Box::new(Expr::Literal(ast::Literal::Numeric(5.to_string()))),
                ),
                origin: WhereTermOrigin::Where,
                consumed: false,
            },
            WhereTerm {
                expr: Expr::Binary(
                    Box::new(Expr::Column {
                        database: None,
                        table: joined_tables[0].internal_id,
                        column: 1, // c2
                        is_rowid_alias: false,
                    }),
                    ast::Operator::Greater,
                    Box::new(Expr::Literal(ast::Literal::Numeric(10.to_string()))),
                ),
                origin: WhereTermOrigin::Where,
                consumed: false,
            },
            WhereTerm {
                expr: Expr::Binary(
                    Box::new(Expr::Column {
                        database: None,
                        table: joined_tables[0].internal_id,
                        column: 2, // c3
                        is_rowid_alias: false,
                    }),
                    ast::Operator::Equals,
                    Box::new(Expr::Literal(ast::Literal::Numeric(7.to_string()))),
                ),
                origin: WhereTermOrigin::Where,
                consumed: false,
            },
        ];

        let table_references = TableReferences::new(joined_tables, vec![]);
        let mut access_methods_arena = Vec::new();
        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
            &Resolver::empty_for_tests(),
        )
        .unwrap();

        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let best_plan = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
            &Resolver::empty_for_tests(),
        )
        .unwrap()
        .unwrap();

        // Verify access method is a seek, and uses the first two columns of the index.
        // The third column can't be used because the second is a range query.
        let access_method = &access_methods_arena[best_plan.data[0].1];
        let (_, index, constraint_refs) = _as_btree(access_method);
        assert!(index.as_ref().is_some_and(|i| i.name.as_str() == "idx1"));
        assert!(constraint_refs.len() == 2);
        let constraint = &table_constraints[0].constraints
            [constraint_refs[0].eq.as_ref().unwrap().constraint_pos];
        assert!(constraint.operator.as_ast_operator() == Some(ast::Operator::Equals));
        assert!(constraint.table_col_pos == Some(0)); // c1
        let constraint = &table_constraints[0].constraints[constraint_refs[1].lower_bound.unwrap()];
        assert!(constraint.operator.as_ast_operator() == Some(ast::Operator::Greater));
        assert!(constraint.table_col_pos == Some(1)); // c2
    }

    fn _create_column(c: &TestColumn) -> Column {
        Column::new(
            c.name.clone(),
            c.ty.to_string(),
            None,
            None,
            c.ty,
            None,
            ColDef {
                flags: ColDefFlags::empty().with(ColDefFlags::RowIdAlias, c.is_rowid_alias),
                ..Default::default()
            },
        )
    }
    fn _create_column_of_type(name: &str, ty: Type) -> Column {
        _create_column(&TestColumn {
            name: name.to_string(),
            ty,
            is_rowid_alias: false,
        })
    }

    pub(in crate::translate::optimizer) fn _create_column_list(
        names: &[&str],
        ty: Type,
    ) -> Vec<Column> {
        names
            .iter()
            .map(|name| _create_column_of_type(name, ty))
            .collect()
    }

    pub(in crate::translate::optimizer) fn _create_column_rowid_alias(name: &str) -> Column {
        _create_column(&TestColumn {
            name: name.to_string(),
            ty: Type::Integer,
            is_rowid_alias: true,
        })
    }

    /// Creates a BTreeTable with the given name and columns
    pub(in crate::translate::optimizer) fn _create_btree_table(
        name: &str,
        columns: Vec<Column>,
    ) -> Arc<BTreeTable> {
        Arc::new(BTreeTable::new(
            crate::schema::ident::SqliteIdentRules::get(),
            1, // root_page, doesn't matter for tests
            name.to_string(),
            crate::alloc::vec![],
            columns.try_to_vec().expect(crate::alloc::ALLOC_ERR_MSG),
            BTreeCharacteristics::HAS_ROWID,
            crate::alloc::vec![],
            crate::alloc::vec![],
            crate::alloc::vec![],
            None,
        ))
    }

    fn _create_index(
        name: &str,
        table_name: &str,
        columns: &[(&str, usize)],
        unique: bool,
    ) -> Arc<Index> {
        Arc::new(Index {
            name: Ident::internal(name.to_string()),
            table_name: table_name.to_string(),
            where_clause: None,
            prefilter: None,
            columns: columns
                .iter()
                .map(|(name, pos_in_table)| {
                    IndexColumn::new(
                        (*name).to_string(),
                        *pos_in_table,
                        crate::translate::collate::CollationSeq::BINARY,
                    )
                })
                .try_collect()
                .unwrap(),
            unique,
            ephemeral: false,
            root_page: 1,
            has_rowid: true,
            index_method: None,
            on_conflict: None,
            constraint: None,
            bound: None,
        })
    }

    /// Creates a TableReference for a BTreeTable
    pub(in crate::translate::optimizer) fn _create_table_reference(
        table: Arc<BTreeTable>,
        join_info: Option<JoinInfo>,
        internal_id: TableInternalId,
    ) -> JoinedTable {
        let name = table.name.key();
        let table = Table::BTree(table);
        JoinedTable {
            op: Operation::default_scan_for(&table),
            unmatched_right_rows_plan: None,
            table,
            identifier: name.into(),
            has_alias: false,
            internal_id,
            join_info,
            col_used_mask: ColumnUsedMask::default(),
            column_use_counts: Vec::new(),
            expression_index_usages: Vec::new(),
            namespace: NamespaceRef::root_of(MAIN_DB_ID),
            plan_estimate: None,
            row_filter: None,
            permissions: None,
            indexed: None,
        }
    }

    /// Creates a column expression
    pub(in crate::translate::optimizer) fn _create_column_expr(
        table: TableInternalId,
        column: usize,
        is_rowid_alias: bool,
    ) -> Expr {
        Expr::Column {
            database: None,
            table,
            column,
            is_rowid_alias,
        }
    }

    /// Creates a binary expression for a WHERE clause
    pub(in crate::translate::optimizer) fn _create_binary_expr(
        lhs: Expr,
        op: Operator,
        rhs: Expr,
    ) -> WhereTerm {
        WhereTerm {
            expr: Expr::Binary(Box::new(lhs), op, Box::new(rhs)),
            origin: WhereTermOrigin::Where,
            consumed: false,
        }
    }

    /// Creates a numeric literal expression
    pub(in crate::translate::optimizer) fn _create_numeric_literal(value: &str) -> Expr {
        Expr::Literal(ast::Literal::Numeric(value.to_string()))
    }

    fn seek_score_for_indexes(
        joined_tables: &[JoinedTable],
        where_clause: &[WhereTerm],
        indexes: VecDeque<Arc<Index>>,
    ) -> f64 {
        let mut available_indexes = AvailableIndexes::default();
        available_indexes.insert_for_table_name(joined_tables, "table2", indexes);
        let table_references = TableReferences::new(joined_tables.to_vec(), vec![]);
        let constraints = constraints_from_where_clause(
            where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
            &Resolver::empty_for_tests(),
        )
        .unwrap();

        let mut lhs_mask = TableMask::default();
        lhs_mask.set(0).unwrap();
        get_best_seek_score(
            &constraints[1],
            &lhs_mask,
            1,
            &joined_tables[1],
            RowCountEstimate::hardcoded_fallback(&DEFAULT_PARAMS),
            &AnalyzeStats::default(),
            &DEFAULT_PARAMS,
        )
    }

    fn _as_btree(
        access_method: &AccessMethod,
    ) -> (
        IterationDirection,
        Option<Arc<Index>>,
        &'_ [RangeConstraintRef],
    ) {
        match &access_method.params {
            AccessMethodParams::BTreeTable {
                iter_dir,
                index,
                constraint_refs,
                ..
            } => (*iter_dir, index.clone(), constraint_refs),
            _ => panic!("expected BTreeTable access method"),
        }
    }

    #[test]
    /// Test that when an index is available on the join column, the optimizer prefers
    /// index lookup over hash join.
    fn test_prefer_index_lookup_over_hash_join() {
        // CREATE TABLE t1(a,b,c);
        // CREATE TABLE t2(a,b,c);
        // CREATE INDEX idx_t2_a ON t2(a);
        // SELECT * FROM t1 JOIN t2 ON t1.a = t2.a;
        // Expected: SCAN t1, SEARCH t2 USING INDEX idx_t2_a (a=?)
        // Not: HASH JOIN

        let t1 = _create_btree_table("t1", _create_column_list(&["a", "b", "c"], Type::Integer));
        let t2 = _create_btree_table("t2", _create_column_list(&["a", "b", "c"], Type::Integer));

        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = vec![
            _create_table_reference(t1, None, table_id_counter.next()),
            _create_table_reference(
                t2,
                Some(JoinInfo {
                    join_type: JoinType::Inner,
                    using: vec![],
                    no_reorder: false,
                    lateral: false,
                }),
                table_id_counter.next(),
            ),
        ];

        const TABLE1: usize = 0;
        const TABLE2: usize = 1;

        // Index on t2.a
        let mut available_indexes = AvailableIndexes::default();
        let index_t2_a = Arc::new(Index {
            name: Ident::internal("idx_t2_a".to_string()),
            table_name: "t2".to_string(),
            where_clause: None,
            prefilter: None,
            columns: crate::alloc::vec![IndexColumn::new(
                "a",
                0,
                crate::translate::collate::CollationSeq::BINARY
            )],
            unique: false, // Non-unique index
            ephemeral: false,
            root_page: 2,
            has_rowid: true,
            index_method: None,
            on_conflict: None,
            constraint: None,
            bound: None,
        });
        available_indexes.insert_for_table_name(&joined_tables, "t2", VecDeque::from([index_t2_a]));

        // WHERE t1.a = t2.a
        let mut where_clause = vec![_create_binary_expr(
            _create_column_expr(joined_tables[TABLE1].internal_id, 0, false), // t1.a
            ast::Operator::Equals,
            _create_column_expr(joined_tables[TABLE2].internal_id, 0, false), // t2.a
        )];

        let table_references = TableReferences::new(joined_tables, vec![]);
        let mut access_methods_arena = Vec::new();
        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
            &Resolver::empty_for_tests(),
        )
        .unwrap();

        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let result = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
            &Resolver::empty_for_tests(),
        )
        .unwrap();
        assert!(result.is_some());
        let best_plan = result.unwrap();

        // Expected: t1 first (scan), t2 second (index seek)
        assert_eq!(
            best_plan.table_numbers().collect::<Vec<_>>(),
            vec![TABLE1, TABLE2],
            "Expected join order [t1, t2] to use index on t2.a"
        );

        // t1 should use table scan (no constraints)
        let access_method_t1 = &access_methods_arena[best_plan.data[0].1];
        let (_, _, constraint_refs_t1) = _as_btree(access_method_t1);
        assert!(
            constraint_refs_t1.is_empty(),
            "t1 should use table scan with no constraints"
        );

        // t2 should use index seek, NOT hash join
        let access_method_t2 = &access_methods_arena[best_plan.data[1].1];
        match &access_method_t2.params {
            AccessMethodParams::BTreeTable {
                index,
                constraint_refs,
                ..
            } => {
                assert!(
                    index.is_some(),
                    "t2 should use index idx_t2_a, not a hash join"
                );
                assert_eq!(
                    index.as_ref().unwrap().name.as_str(),
                    "idx_t2_a",
                    "t2 should use index idx_t2_a"
                );
                assert!(
                    !constraint_refs.is_empty(),
                    "t2 should have constraints for index seek"
                );
            }
            AccessMethodParams::HashJoin { .. } => {
                panic!("Expected index lookup on t2, but got hash join instead");
            }
            _ => panic!("Unexpected access method for t2"),
        }
    }

    #[test]
    fn indexed_hash_build_requires_unfiltered_probe_or_in_seek() {
        let t1 = _create_btree_table("t1", vec![_create_column_rowid_alias("value")]);
        let mut t2 = _create_btree_table("t2", _create_column_list(&["value"], Type::Integer));
        Arc::get_mut(&mut t2).unwrap().root_page = 2;
        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = vec![
            _create_table_reference(t1, None, table_id_counter.next()),
            _create_table_reference(
                t2,
                Some(JoinInfo {
                    join_type: JoinType::Inner,
                    using: vec![],
                    no_reorder: false,
                    lateral: false,
                }),
                table_id_counter.next(),
            ),
        ];
        let mut where_clause = vec![_create_binary_expr(
            _create_column_expr(joined_tables[0].internal_id, 0, true),
            Operator::Equals,
            _create_column_expr(joined_tables[1].internal_id, 0, false),
        )];
        let table_references = TableReferences::new(joined_tables, vec![]);
        let available_indexes = AvailableIndexes::default();
        let constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
            &Resolver::empty_for_tests(),
        )
        .unwrap();
        let joined_before_probe_mask: TableMask = [0].into_iter().try_collect().unwrap();
        let method = try_hash_join_access_method(
            &table_references.joined_tables()[0],
            &table_references.joined_tables()[1],
            0,
            1,
            &constraints[0],
            &constraints[1],
            &joined_before_probe_mask,
            &where_clause,
            std::iter::once((
                0,
                table_references.joined_tables()[0].internal_id,
                table_references.joined_tables()[1].internal_id,
            )),
            1_000.0,
            1_000.0,
            1_000.0,
            1.0,
            true,
            &[],
            table_references.joined_tables(),
            &DEFAULT_PARAMS,
        )
        .unwrap()
        .unwrap();

        assert_eq!(method.estimated_rows_per_outer_row, 1.0);
        assert!(can_replace_build_index_with_hash(&constraints[1], false));

        where_clause.push(_create_binary_expr(
            _create_column_expr(table_references.joined_tables()[1].internal_id, 0, false),
            Operator::Greater,
            _create_numeric_literal("500"),
        ));
        let constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
            &Resolver::empty_for_tests(),
        )
        .unwrap();
        assert!(!can_replace_build_index_with_hash(&constraints[1], false));
        assert!(can_replace_build_index_with_hash(&constraints[1], true));
    }
}
