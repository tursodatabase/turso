use crate::schema::ident::Ident;
use crate::sync::Arc;
use rustc_hash::FxHashMap as HashMap;
use smallvec::SmallVec;
use std::iter;

use crate::ast::{self, SortOrder, TableInternalId};
use turso_ext::{ConstraintInfo, ConstraintUsage, ResultCode};

use crate::alloc::{TryClone, TursoIteratorExt, TursoTryWithCapacityExt, TursoVecExt};
use crate::translate::emitter::Resolver;
use crate::translate::expr::{
    comparison_of, do_comparison_affinity, expr_is_volatile, walk_expr, WalkControl,
};
use crate::translate::expr_context::ExprContext;
use crate::translate::optimizer::constraints::{
    convert_to_vtab_constraint, ordered_ephemeral_key_columns, partial_index,
    partial_index_predicate_terms, BinaryExprSide, Constraint, ConstraintOperator,
    RangeConstraintRef,
};
use crate::translate::optimizer::cost::{rows_per_leaf_page_for_index, RowCountEstimate};
use crate::translate::optimizer::cost_params::CostModelParams;
use crate::translate::plan::{
    plan_has_outer_scope_dependency, BitSet, HashJoinKey, HashJoinType, JoinInfo, JoinOrigin,
    NonFromClauseSubquery, Plan, SetOperation, SubqueryState, TableReferences, WhereTerm,
};
use crate::translate::planner::{expr_reads_an_outer_query, table_mask_from_expr};
use crate::util::exprs_are_equivalent;
use crate::vdbe::affinity::Affinity;
use crate::vdbe::hash_table::DEFAULT_MEM_BUDGET;
use crate::{
    schema::{FromClauseSubquery, Index, IndexColumn, Table},
    translate::plan::{IndexMethodQuery, IterationDirection, JoinOrderMember, JoinedTable},
    vtab::VirtualTable,
    LimboError, Result,
};

use super::{
    cardinality::KeyContainment,
    constraints::{
        fill_usable_constraints_for_lhs_mask, usable_constraints_for_join_order,
        usable_constraints_for_lhs_mask, TableConstraints,
    },
    cost::{
        estimate_btree_depth, estimate_cost_for_scan_or_seek, estimate_ephemeral_index_build_cost,
        estimate_index_cost, estimate_rows_per_seek, estimate_scan_cost, estimate_seek_cost,
        estimate_sort_cpu_cost, AnalyzeCtx, Cost, IndexInfo, TableRows,
    },
    join::JoinPlanningContext,
    multi_index::{MultiIndexBranchParams, MultiIndexTableWork},
    order::{
        btree_access_order_consumed, subquery_intrinsic_order_consumed, ColumnTarget,
        EliminatesSortBy, OrderTarget, OrderTargetPurpose,
    },
};
use crate::translate::planner::TableMask;

#[derive(Debug, Clone)]
/// Represents a way to access a table.
pub struct AccessMethod {
    /// The estimated page and CPU work for this path.
    pub(super) cost: Cost,
    /// Estimated rows produced per outer row before applying remaining filters.
    pub(super) estimated_rows_per_outer_row: f64,
    /// WHERE-term indices already accounted for by this access path's row estimate.
    pub(super) consumed_where_terms: BitSet<usize>,
    /// Table-type specific access method details.
    pub params: AccessMethodParams,
}

/// Table‑specific details of how an [`AccessMethod`] operates.
#[derive(Debug, Clone)]
pub(crate) enum AccessMethodParams {
    BTreeTable {
        /// The direction of iteration for the access method.
        /// Typically this is backwards only if it helps satisfy an [OrderTarget].
        iter_dir: IterationDirection,
        /// The index that is being used, if any. For rowid based searches (and full table scans), this is None.
        index: Option<Arc<Index>>,
        /// True when this path needs a temporary index.
        /// The index is built after the planner chooses one plan.
        build_index: bool,
        /// The constraint references that are being used, if any.
        /// An empty list of constraint refs means a scan (full table or index);
        /// a non-empty list means a search.
        constraint_refs: Vec<RangeConstraintRef>,
    },
    /// Boxed, as the query of `IndexMethod`: these two variants are the
    /// largest, and the planner moves many access methods of other tables.
    VirtualTable(Box<VirtualTableAccess>),
    /// A typed dialect's function call in FROM. The scan keeps the arguments from name binding.
    FunctionScan,
    /// FROM-subquery scan. Coroutine-backed scans run forwards; materialized
    /// subqueries may also be scanned backwards when their intrinsic order
    /// matches the requested extremum order.
    Subquery { iter_dir: IterationDirection },
    /// The single row currently being expanded by a recursive CTE.
    RecursiveCteInput,
    /// Materialized subquery with an ephemeral index for seeking.
    /// The subquery results are materialized once into an ephemeral index,
    /// which can then be seeked using join conditions.
    MaterializedSubquery {
        /// The ephemeral index to build and seek into.
        index: Arc<Index>,
        /// The constraint references used for seeking.
        constraint_refs: Vec<RangeConstraintRef>,
        /// The direction to iterate the ephemeral index once positioned.
        iter_dir: IterationDirection,
    },
    HashJoin {
        /// The table to build the hash table from.
        build_table_idx: usize,
        /// The table to probe the hash table with.
        probe_table_idx: usize,
        /// Join key references - each entry contains the where_clause index and which side
        /// of the equality belongs to the build table. Supports expression-based join keys.
        join_keys: Vec<HashJoinKey>,
        /// Memory budget for the hash table in bytes.
        mem_budget: usize,
        /// Whether to store a filtered build input before building the hash table.
        materialize_build_input: bool,
        /// Whether to use a bloom filter on the probe side.
        use_bloom_filter: bool,
        /// Join semantics: Inner, LeftOuter, or FullOuter.
        join_type: HashJoinType,
    },
    /// Custom index method access (e.g., FTS).
    /// This variant is used when the optimizer determines that a custom index method
    /// should be used for table access in a join query.
    IndexMethod {
        /// The fully constructed IndexMethodQuery operation to apply to this table.
        query: Box<IndexMethodQuery>,
        /// Index in WHERE clause that was covered by this index method (if any).
        where_covered: Option<usize>,
    },
    /// Multi-index scan for OR-by-union or AND-by-intersection optimization.
    /// Used when a WHERE clause has OR/AND terms that can each use a different index.
    /// Example: WHERE a = 1 AND|OR b = 2 with separate indexes on a and b.
    MultiIndexScan {
        /// Each branch represents one term with its own index access.
        branches: Vec<MultiIndexBranchParams>,
        /// Index of the primary WHERE term.
        where_term_idx: usize,
        /// The set operation (Union for OR, Intersection for AND).
        set_op: SetOperation,
    },
    /// IN-list driven index seek.
    InSeek {
        index: Option<Arc<Index>>,
        affinity: Affinity,
        where_term_idx: usize,
    },
}

/// How the planner reads a virtual table: what its `best_index` method chose.
#[derive(Debug, Clone)]
pub struct VirtualTableAccess {
    /// Index identifier returned by the table's `best_index` method.
    pub idx_num: i32,
    /// Optional index string returned by the table's `best_index` method.
    pub idx_str: Option<String>,
    /// Constraint descriptors passed to the virtual table’s `filter` method.
    /// Each corresponds to a column/operator pair from the WHERE clause.
    pub(super) constraints: Vec<ConstraintInfo>,
    /// Information returned by the virtual table's `best_index` method
    /// describing how each constraint will be used.
    pub(super) constraint_usages: Vec<ConstraintUsage>,
}

/// Result of generic btree candidate selection before it is wrapped into a full
/// [`AccessMethod`].
pub(super) struct ChosenBtreeCandidate {
    iter_dir: IterationDirection,
    pub(super) index: Option<Arc<Index>>,
    pub(super) constraint_refs: SmallVec<[RangeConstraintRef; 2]>,
    base_row_count: RowCountEstimate,
    cost: Cost,
}

impl ChosenBtreeCandidate {
    /// A forward table scan of `base_row_count` rows that costs nothing.
    pub(super) fn table_scan(base_row_count: RowCountEstimate) -> Self {
        Self {
            iter_dir: IterationDirection::Forwards,
            index: None,
            constraint_refs: SmallVec::new(),
            base_row_count,
            cost: Cost(0.0),
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct ChosenInSeekCandidate {
    pub(super) index: Option<Arc<Index>>,
    pub(super) affinity: Affinity,
    pub(super) constraint_idx: usize,
    pub(super) cost: Cost,
    pub(super) estimated_rows_per_outer_row: f64,
}

/// Describes what a caller needs to read from a branch-local scan.
///
/// Ordinary table access needs the scanned rows themselves, but multi-index
/// branches only harvest rowids into a RowSet and fetch full rows later.
/// Making this explicit avoids threading "mystery bool" flags through the cost
/// model.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BranchReadMode {
    /// Cost the branch as if it only needs rowids from the scan.
    RowIdOnly,
    /// Cost the branch as a normal table/index access that may need full row data.
    FullRow,
}

/// Going to the table for every row is slow, but the planner thinks it is fast.
/// So we only skip the sort if the index already has all the columns we read.
fn unique_key_order_needs_no_lookup(
    table: &JoinedTable,
    index: Option<&Index>,
    order_target: &OrderTarget,
    consumed: usize,
) -> bool {
    let Some(index) = index else {
        return true;
    };
    // GROUP BY still reads the dropped columns.
    let ignore_dropped =
        order_target.purpose == OrderTargetPurpose::EliminatesSort(EliminatesSortBy::Order);
    table.index_covers_columns_except(
        index,
        order_target.columns[consumed..]
            .iter()
            .filter(|_| ignore_dropped)
            .filter_map(|column| match column.target {
                ColumnTarget::Column(column_pos) => Some(column_pos),
                _ => None,
            }),
    )
}

/// The inputs of the search for the best access method of one table at one
/// place in a join order.
pub(super) struct AccessMethodSearch<'a, 'p> {
    pub(super) planning_context: &'a JoinPlanningContext<'p>,
    /// The table to read. It is the last table of `join_order`.
    pub(super) rhs_table: &'a JoinedTable,
    /// The constraints of `rhs_table`. They give positions in the WHERE terms
    /// of `planning_context`.
    pub(super) rhs_constraints: &'a TableConstraints,
    /// The tables joined before `rhs_table`.
    pub(super) lhs_mask: &'a TableMask,
    /// The join order up to `rhs_table`.
    pub(super) join_order: &'a [JoinOrderMember],
    /// The WHERE terms that can run after `rhs_table` and not before it, each
    /// with its number of steps.
    pub(super) ready_where: &'a [(usize, usize)],
    /// The number of rows that the tables of `lhs_mask` give.
    pub(super) input_cardinality: f64,
    pub(super) table_rows: TableRows,
    /// The parts of the multi-index planning that the join order search keeps
    /// for `rhs_table`, or `None` to do them again.
    pub(super) multi_index_work: Option<&'a MultiIndexTableWork<'p>>,
    /// The part of the rows of the tables of `lhs_mask` whose values are in
    /// `rhs_table`, if the estimate of the join gives this number.
    pub(super) key_containment: Option<KeyContainment>,
}

impl AccessMethodSearch<'_, '_> {
    /// Choose the best ordinary btree lookup candidate for one table under the
    /// current join-order prefix.
    ///
    /// A branch of a multi-index scan passes its own constraints, no order target
    /// and one input row.
    ///
    /// The function writes the best candidate into `best_choice` and does not read
    /// the value that it held. A returned candidate is large, and the compiler copies
    /// it several times on its way to the caller. The join order search calls this
    /// function for each table that it tries.
    ///
    /// This returns `false` if every forced candidate is unsafe for unmatched-right-row output.
    pub(super) fn choose_best_btree_candidate(
        &self,
        rhs_constraints: &TableConstraints,
        rhs_table_idx: usize,
        maybe_order_target: Option<&OrderTarget>,
        input_cardinality: f64,
        key_containment: Option<&KeyContainment>,
        best_choice: &mut ChosenBtreeCandidate,
    ) -> Result<bool> {
        let Self {
            planning_context,
            rhs_table,
            lhs_mask,
            table_rows,
            ..
        } = *self;
        let JoinPlanningContext {
            schema,
            available_indexes,
            analyze_stats,
            params,
            ..
        } = *planning_context;
        let keeps_right_rows = rhs_table
            .join_info
            .as_ref()
            .is_some_and(JoinInfo::keeps_right_rows);
        // Seed the baseline with a table scan only if a rowid candidate exists
        // (i.e. no INDEXED BY has removed it). Otherwise start at infinite cost
        // so the forced index candidate always wins.
        let has_rowid_candidate = rhs_constraints.candidates.iter().any(|c| c.index.is_none());
        let mut has_valid_candidate = false;
        // The candidates are compared by their cost plus their IN filter
        // cost. A candidate keeps only its cost: the caller adds the work of
        // all the WHERE terms that it leaves as filters, the IN terms too.
        // Most tables have no IN term, and then no candidate has a filter cost.
        let has_in_terms = has_in_seek_constraint(rhs_constraints);
        let (scan_cost, mut best_cost) = if has_rowid_candidate {
            let scan_cost = estimate_cost_for_scan_or_seek(
                None,
                &[],
                &[],
                input_cardinality,
                table_rows.rows,
                false,
                params,
                None,
                self.planning_context.statement_tables,
            );
            let filter_cost = if has_in_terms {
                in_filter_cost(
                    &rhs_constraints.constraints,
                    &[],
                    lhs_mask,
                    input_cardinality * *table_rows.rows,
                    params,
                )
            } else {
                Cost(0.0)
            };
            (scan_cost, scan_cost + filter_cost)
        } else {
            (Cost(f64::MAX), Cost(f64::MAX))
        };
        *best_choice = ChosenBtreeCandidate {
            cost: scan_cost,
            ..ChosenBtreeCandidate::table_scan(table_rows.rows)
        };
        // The residual selectivity of the best candidate. Only a tie of costs
        // reads it, so it is computed when a later candidate has the same cost,
        // and not when a candidate becomes the best one. `None` means that it is
        // not computed yet.
        let mut best_adjusted_output = Some(f64::MAX);
        let mut best_is_ordered = false;

        // Build a mask for the rhs table itself.
        let mut rhs_table_mask = TableMask::default();
        rhs_table_mask.set(rhs_table_idx)?;

        // One buffer holds the refs of each candidate in turn. The best candidate
        // takes the refs out of it.
        let mut usable_constraint_refs = SmallVec::new();
        // Estimate cost for each candidate index (including the rowid index) and
        // keep the best candidate.
        //
        // The search also tries each index with its key cut before the first
        // IN column, as SQLite tries an index with each key length. The cost
        // of each candidate counts the IN terms that it leaves as filters.
        // When the rows of the key before the IN column are few, one seek and
        // a filter cost less than a seek for each IN value. The cut key can
        // also give an order that the IN loop cannot give, for example a DESC
        // order on the IN column.
        let candidates = rhs_constraints.candidates.iter().flat_map(|candidate| {
            // `None` is the full key. `Some(n)` cuts the key before its IN
            // column number `n`, counted from 0.
            [None, Some(0)].map(move |cut| (candidate, cut))
        });
        let mut full_key_is_ordered = false;
        for (candidate, cut) in candidates {
            if cut.is_some() && !has_in_terms {
                continue;
            }
            usable_constraint_refs.clear();
            fill_usable_constraints_for_lhs_mask(
                &rhs_constraints.constraints,
                &candidate.refs,
                lhs_mask,
                rhs_table_idx,
                &mut usable_constraint_refs,
            );
            if let Some(nth_in_key) = cut {
                // Without ANALYZE stats, the row count of the key before the
                // IN column is a guess, and the costs cannot show which key
                // reads fewer rows. Then a seek for each IN value has the
                // better worst case, and the cut key is tried only for an
                // order that the full key cannot give. SQLite also keeps the
                // IN column in the key without stats.
                let has_stats = candidate.index.as_ref().is_some_and(|index| {
                    analyze_stats
                        .table_stats(rhs_table.namespace.id, rhs_table.table.name())
                        .and_then(|table_stats| table_stats.index_stat(&index.name))
                        .is_some()
                });
                let for_order = maybe_order_target.is_some() && !full_key_is_ordered;
                if !has_stats && !for_order {
                    continue;
                }
                let Some(cut_pos) = usable_constraint_refs
                    .iter()
                    .enumerate()
                    .filter(|(_, cref)| cref.is_in_key())
                    .map(|(pos, _)| pos)
                    .nth(nth_in_key)
                else {
                    continue;
                };
                usable_constraint_refs.truncate(cut_pos);
            }
            // The unmatched-row pass reads expressions from the table cursor after
            // a full index scan ends. An expression-index cursor cannot supply
            // values to that pass. A constrained seek remains safe because the
            // expression is calculated from the matching table row.
            if keeps_right_rows
                && usable_constraint_refs.is_empty()
                && candidate
                    .index
                    .as_ref()
                    .is_some_and(|index| index.is_expression_index())
            {
                continue;
            }
            has_valid_candidate = true;

            let index_info = match candidate.index.as_ref() {
                Some(index) => Some(IndexInfo {
                    unique: index.unique,
                    covering: rhs_table.index_is_covering(index),
                    column_count: index.columns.len(),
                    rows_per_leaf_page: rows_per_leaf_page_for_index(
                        index.columns.len(),
                        rhs_table,
                        params.rows_per_table_page,
                    ),
                }),
                None if usable_constraint_refs.is_empty() => None,
                None => Some(IndexInfo {
                    unique: true,
                    covering: true,
                    column_count: 1,
                    rows_per_leaf_page: params.rows_per_table_page,
                }),
            };

            let (iter_dir, is_index_ordered, order_satisfiability_bonus) =
                if let Some(order_target) = maybe_order_target {
                    // Reuse the same index-vs-order matching logic as final plan
                    // validation. Candidate scoring only needs to know whether
                    // this specific access path can emit rows ordered after its seek
                    // key.
                    let consumption = |iter_dir| {
                        btree_access_order_consumed(
                            rhs_table,
                            iter_dir,
                            candidate.index.as_deref(),
                            &usable_constraint_refs,
                            &rhs_constraints.constraints,
                            order_target,
                            0,
                        )
                    };
                    let forwards = consumption(IterationDirection::Forwards);
                    let backwards = consumption(IterationDirection::Backwards);
                    let all_same_direction =
                        forwards.satisfies(order_target, rhs_table.internal_id, || {
                            unique_key_order_needs_no_lookup(
                                rhs_table,
                                candidate.index.as_deref(),
                                order_target,
                                forwards.consumed,
                            )
                        });
                    let all_opposite_direction =
                        backwards.satisfies(order_target, rhs_table.internal_id, || {
                            unique_key_order_needs_no_lookup(
                                rhs_table,
                                candidate.index.as_deref(),
                                order_target,
                                backwards.consumed,
                            )
                        });

                    let satisfies_order = all_same_direction || all_opposite_direction;
                    if satisfies_order {
                        let sort_cost_saved = table_rows.sort_cpu_cost;
                        (
                            if all_same_direction {
                                IterationDirection::Forwards
                            } else {
                                IterationDirection::Backwards
                            },
                            true,
                            sort_cost_saved,
                        )
                    } else {
                        (IterationDirection::Forwards, false, Cost(0.0))
                    }
                } else {
                    (IterationDirection::Forwards, false, Cost(0.0))
                };

            if cut.is_none() {
                full_key_is_ordered = is_index_ordered;
            }
            if index_info.is_none() && !is_index_ordered {
                continue;
            }

            let analyze_ctx = AnalyzeCtx {
                rhs_table,
                index: candidate.index.as_ref(),
                stats: analyze_stats,
            };
            // For partial indexes, the index physically contains only the rows whose
            // values pass the index's WHERE clause. Discount the row count estimate
            // accordingly so the cost model recognizes the partial index as cheaper
            // than a full table scan.
            let (candidate_base_row_count, tree_depth) = match candidate
                .index
                .as_ref()
                .filter(|index| index.where_clause.is_some())
            {
                Some(index) => {
                    let selectivity = super::constraints::estimate_partial_index_where_selectivity(
                        index,
                        rhs_table,
                        schema,
                        available_indexes,
                        params,
                    )
                    .clamp(1e-6, 1.0);
                    let rows =
                        RowCountEstimate::AnalyzeStats((*table_rows.rows * selectivity).max(1.0));
                    (
                        rows,
                        estimate_btree_depth(*rows, params.rows_per_table_page),
                    )
                }
                None => (table_rows.rows, table_rows.btree_depth),
            };
            let cost = match index_info {
                Some(index_info) => estimate_seek_cost(
                    index_info,
                    &rhs_constraints.constraints,
                    &usable_constraint_refs,
                    input_cardinality,
                    candidate_base_row_count,
                    tree_depth,
                    is_index_ordered,
                    params,
                    Some(&analyze_ctx),
                    self.planning_context.statement_tables,
                    key_containment
                        .filter(|containment| {
                            containment.is_of_seek_key(
                                &rhs_constraints.constraints,
                                &usable_constraint_refs,
                            )
                        })
                        .map_or(1.0, |containment| containment.part_of_inputs),
                ),
                None => estimate_cost_for_scan_or_seek(
                    None,
                    &rhs_constraints.constraints,
                    &usable_constraint_refs,
                    input_cardinality,
                    candidate_base_row_count,
                    is_index_ordered,
                    params,
                    Some(&analyze_ctx),
                    self.planning_context.statement_tables,
                ),
            };
            let ranked_cost = if has_in_terms {
                let rows_read = match index_info {
                    Some(index_info) if !usable_constraint_refs.is_empty() => {
                        estimate_rows_per_seek(
                            index_info,
                            &rhs_constraints.constraints,
                            &usable_constraint_refs,
                            candidate_base_row_count,
                            Some(&analyze_ctx),
                        )
                    }
                    _ => *candidate_base_row_count,
                };
                cost + in_filter_cost(
                    &rhs_constraints.constraints,
                    &usable_constraint_refs,
                    lhs_mask,
                    input_cardinality * rows_read,
                    params,
                )
            } else {
                cost
            };

            // Only apply the order bonus when this candidate satisfies order but
            // the current best does not. When both satisfy order, switching saves
            // no additional sort cost.
            let effective_bonus = if is_index_ordered && !best_is_ordered {
                order_satisfiability_bonus
            } else {
                Cost(0.0)
            };
            let adjusted_best = best_cost + effective_bonus;
            let is_cheaper = ranked_cost < adjusted_best;
            let costs_equal = (ranked_cost.0 - adjusted_best.0).abs() < 1e-9;
            // The adjusted output only breaks a tie of costs. Most candidates cost
            // more than the best one, and they do not need it.
            if !is_cheaper && !costs_equal {
                continue;
            }
            best_adjusted_output = if is_cheaper {
                None
            } else {
                // Adjusted output: lower means the loop delivers fewer rows downstream.
                let adjusted_output = residual_selectivity(
                    rhs_constraints,
                    &usable_constraint_refs,
                    &rhs_table_mask,
                )?;
                let best_output = match best_adjusted_output {
                    Some(best_output) => best_output,
                    None => residual_selectivity(
                        rhs_constraints,
                        &best_choice.constraint_refs,
                        &rhs_table_mask,
                    )?,
                };
                if adjusted_output < best_output - 1e-12 {
                    Some(adjusted_output)
                } else {
                    best_adjusted_output = Some(best_output);
                    continue;
                }
            };
            best_cost = ranked_cost;
            best_is_ordered = is_index_ordered;
            *best_choice = ChosenBtreeCandidate {
                iter_dir,
                index: candidate.index.clone(),
                constraint_refs: std::mem::take(&mut usable_constraint_refs),
                base_row_count: candidate_base_row_count,
                cost,
            };
        }

        // `best_choice` starts as a table scan even when INDEXED BY removed that choice.
        // Do not use that placeholder if all forced candidates were rejected.
        Ok(has_valid_candidate)
    }

    /// Evaluate whether an `IN (...)` predicate should replace the ordinary btree
    /// access path with repeated equality seeks.
    ///
    /// This is intentionally separate from `choose_best_btree_candidate()`: the
    /// generic btree chooser reasons about a single continuous scan/seek over one
    /// candidate, while `InSeek` emits a two-level loop that materializes the RHS
    /// into an ephemeral cursor and performs one equality seek per RHS value.
    /// Because of that execution shape, only rowid or the first column of an index
    /// can drive `InSeek`, and the comparison collation must match the chosen
    /// index's first-key collation.
    ///
    /// A branch of a multi-index scan passes its own constraints, its own terms and
    /// one input row.
    pub(super) fn choose_best_in_seek_candidate(
        &self,
        rhs_constraints: &TableConstraints,
        where_clause: &[WhereTerm],
        input_cardinality: f64,
        best_cost: Cost,
        read_mode: BranchReadMode,
    ) -> Result<Option<ChosenInSeekCandidate>> {
        let Self {
            planning_context,
            rhs_table,
            lhs_mask,
            table_rows,
            ..
        } = *self;
        let JoinPlanningContext {
            table_references,
            params,
            ..
        } = *planning_context;
        let Table::BTree(btree) = &rhs_table.table else {
            return Err(LimboError::InternalError(
                "consider_in_seek_access_method called on non-BTree table".into(),
            ));
        };
        if !has_in_seek_constraint(rhs_constraints) {
            return Ok(None);
        }

        let base = *table_rows.rows;
        let tree_depth = table_rows.btree_depth;
        let mut best_in_seek = None;
        let mut best_in_seek_cost = best_cost;
        let may_null_extend = table_references.outer_join_may_null_extend(rhs_table.internal_id);

        for candidate in rhs_constraints.candidates.iter() {
            let first_col_pos = candidate
                .index
                .as_ref()
                .and_then(|idx| idx.columns.first().map(|c| c.pos_in_table));

            let rowid_only = matches!(read_mode, BranchReadMode::RowIdOnly);
            // Most candidates have no IN constraint on their first column, so the
            // index info is made only for the first constraint that can drive
            // the seek of the candidate.
            let mut index_info = None;
            let make_index_info = || match candidate.index.as_ref() {
                Some(index) => IndexInfo {
                    unique: index.unique,
                    covering: rowid_only || rhs_table.index_is_covering(index),
                    column_count: index.columns.len(),
                    rows_per_leaf_page: rows_per_leaf_page_for_index(
                        index.columns.len(),
                        rhs_table,
                        params.rows_per_table_page,
                    ),
                },
                None => IndexInfo {
                    unique: true,
                    covering: false,
                    column_count: 1,
                    rows_per_leaf_page: params.rows_per_table_page,
                },
            };

            for constraint in &rhs_constraints.constraints {
                let ConstraintOperator::In {
                    not,
                    estimated_values,
                    ..
                } = constraint.operator
                else {
                    continue;
                };
                if not
                    || !constraint.outer_join_compatible
                    || !lhs_mask.contains_all_set_bits_of(&constraint.lhs_mask)
                {
                    continue;
                }

                // If an outer join can null-extend this table, a WHERE-clause IN
                // term must stay a plain filter so it also runs on the
                // null-extended rows; driving the seek from it would skip them
                // (#8753). ON-clause terms only define what a match is, so they
                // can still drive the seek.
                let term = &where_clause[constraint.where_clause_pos.0];
                if may_null_extend
                    && term.origin.join_origin() != Some(JoinOrigin::Outer(rhs_table.internal_id))
                {
                    continue;
                }

                let matches = if candidate.index.is_none() {
                    constraint.is_rowid
                } else {
                    !constraint.is_rowid
                        && constraint.table_col_pos.is_some()
                        && constraint.table_col_pos == first_col_pos
                };
                if !matches {
                    continue;
                }

                // The seek compares with the index's collation, and `open_loop`
                // removes duplicate IN values with it, so it must be the
                // collation the IN compares with.
                if let (Some(index), Some(col_pos)) = (&candidate.index, constraint.table_col_pos) {
                    if !constraint.index_column_can_serve(&index.columns[0]) {
                        continue;
                    }
                    let constrained_column = &rhs_table.table.columns()[col_pos];
                    let idx_aff = constrained_column.affinity();
                    if !constraint.satisfies_index_affinity(idx_aff) {
                        continue;
                    }
                }

                let index_info = *index_info.get_or_insert_with(make_index_info);
                let rows_per_seek = if (index_info.unique && index_info.column_count == 1)
                    || candidate.index.is_none()
                {
                    1.0
                } else {
                    (base * params.sel_eq_indexed).sqrt().max(1.0)
                };
                let in_cost = estimate_index_cost(
                    base,
                    tree_depth,
                    index_info,
                    estimated_values * input_cardinality,
                    rows_per_seek,
                    params,
                    self.planning_context.statement_tables,
                );
                if in_cost >= best_in_seek_cost {
                    continue;
                }

                let lhs_affinity = if let Some(col_pos) = constraint.table_col_pos {
                    btree.columns()[col_pos].affinity()
                } else {
                    Affinity::Integer
                };
                let affinity = do_comparison_affinity(lhs_affinity, Affinity::None);
                best_in_seek_cost = in_cost;
                best_in_seek = Some(ChosenInSeekCandidate {
                    index: candidate.index.clone(),
                    affinity,
                    constraint_idx: constraint.where_clause_pos.0,
                    cost: in_cost,
                    estimated_rows_per_outer_row: (constraint.selectivity * base).max(1.0),
                });
            }
        }

        Ok(best_in_seek)
    }

    fn consider_in_seek_access_method(&self, best_cost: Cost) -> Result<Option<AccessMethod>> {
        self.choose_best_in_seek_candidate(
            self.rhs_constraints,
            self.planning_context.where_clause,
            self.input_cardinality,
            best_cost,
            BranchReadMode::FullRow,
        )?
        .map(|chosen| -> Result<AccessMethod> {
            Ok(AccessMethod {
                cost: chosen.cost,
                estimated_rows_per_outer_row: chosen.estimated_rows_per_outer_row,
                consumed_where_terms: iter::once(chosen.constraint_idx).try_collect()?,
                params: AccessMethodParams::InSeek {
                    index: chosen.index,
                    affinity: chosen.affinity,
                    where_term_idx: chosen.constraint_idx,
                },
            })
        })
        .transpose()
    }

    /// Return the best [AccessMethod] for a given join order.
    pub(super) fn find_best_access_method(&self) -> Result<Option<AccessMethod>> {
        match &self.rhs_table.table {
            Table::BTree(_) => self.find_best_access_method_for_btree(),
            Table::Virtual(vtab)
                if matches!(vtab.vtab_type, crate::vtab::VirtualTableType::Function(_)) =>
            {
                self.find_best_access_method_for_function_scan()
            }
            Table::Virtual(vtab) => self.find_best_access_method_for_vtab(vtab),
            Table::FromClauseSubquery(subquery) => {
                self.find_best_access_method_for_subquery(subquery)
            }
            Table::RecursiveCteInput(_) => Ok(Some(AccessMethod {
                cost: estimate_cost_for_scan_or_seek(
                    None,
                    &[],
                    &[],
                    self.input_cardinality,
                    self.table_rows.rows,
                    false,
                    self.planning_context.params,
                    None,
                    self.planning_context.statement_tables,
                ),
                estimated_rows_per_outer_row: *self.table_rows.rows,
                consumed_where_terms: Default::default(),
                params: AccessMethodParams::RecursiveCteInput,
            })),
        }
    }

    /// The scan of a function in FROM, or None when an argument reads a table that is not on its
    /// left in the join order.
    fn find_best_access_method_for_function_scan(&self) -> Result<Option<AccessMethod>> {
        let crate::translate::plan::Operation::Scan(crate::translate::plan::Scan::VirtualTable {
            constraints,
            ..
        }) = &self.rhs_table.op
        else {
            unreachable!("name binding gives a function in FROM the scan of its arguments");
        };
        let table_references = self.planning_context.table_references;
        let own_index = table_references
            .joined_tables()
            .iter()
            .position(|table| table.internal_id == self.rhs_table.internal_id);
        for argument in constraints {
            let mut read = table_mask_from_expr(argument, table_references, &[])?;
            if let Some(own_index) = own_index {
                read.clear(own_index);
            }
            if !self.lhs_mask.contains_all_set_bits_of(&read) {
                return Ok(None);
            }
        }
        let rows = self.table_rows.rows;
        Ok(Some(AccessMethod {
            cost: estimate_cost_for_scan_or_seek(
                None,
                &[],
                &[],
                self.input_cardinality,
                rows,
                false,
                self.planning_context.params,
                None,
                self.planning_context.statement_tables,
            ),
            estimated_rows_per_outer_row: *rows,
            consumed_where_terms: Default::default(),
            params: AccessMethodParams::FunctionScan,
        }))
    }

    /// Return the best B-tree access method, or `None` if `INDEXED BY` leaves no valid method.
    fn find_best_access_method_for_btree(&self) -> Result<Option<AccessMethod>> {
        let Self {
            planning_context,
            rhs_table,
            rhs_constraints,
            lhs_mask,
            join_order,
            ready_where,
            input_cardinality,
            table_rows,
            ..
        } = *self;
        let JoinPlanningContext {
            maybe_order_target,
            allow_automatic_index,
            where_clause,
            analyze_stats,
            params,
            ..
        } = *planning_context;
        let base_row_count = table_rows.rows;
        let rhs_table_idx = join_order.last().unwrap().original_idx;
        let mut best = ChosenBtreeCandidate::table_scan(base_row_count);
        if !self.choose_best_btree_candidate(
            rhs_constraints,
            rhs_table_idx,
            maybe_order_target,
            input_cardinality,
            self.key_containment.as_ref(),
            &mut best,
        )? {
            return Ok(None);
        }

        let access_base_row_count = best.base_row_count;
        let estimated_rows_per_outer_row = if best.constraint_refs.is_empty() {
            *access_base_row_count
        } else {
            let index_info = match best.index.as_ref() {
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
                index: best.index.as_ref(),
                stats: analyze_stats,
            };
            estimate_rows_per_seek(
                index_info,
                &rhs_constraints.constraints,
                &best.constraint_refs,
                access_base_row_count,
                Some(&analyze_ctx),
            )
        };
        let mut consumed_where_terms = consumed_where_terms_from_constraint_refs(
            &rhs_constraints.constraints,
            &best.constraint_refs,
        )?;
        if let Some(index) = partial_index(best.index.as_ref()) {
            consume_partial_index_predicate_terms(
                &mut consumed_where_terms,
                index,
                rhs_table,
                where_clause,
            )?;
        }
        let mut best_access_method = AccessMethod {
            cost: best.cost,
            estimated_rows_per_outer_row,
            consumed_where_terms,
            params: AccessMethodParams::BTreeTable {
                iter_dir: best.iter_dir,
                index: best.index,
                build_index: false,
                // For refs that the `SmallVec` keeps inline, `into_vec` moves the
                // `SmallVec` into an iterator and collects the refs one at a time
                // into a `Vec` with space for four. A copy of the slice allocates
                // only space for the refs. Spilled refs already have a heap
                // buffer, which `into_vec` keeps.
                constraint_refs: if best.constraint_refs.spilled() {
                    best.constraint_refs.into_vec()
                } else {
                    best.constraint_refs.to_vec()
                },
            },
        };
        let mut best_cost_with_filters =
            cost_with_where_work(&best_access_method, ready_where, input_cardinality, params);

        let keeps_right_rows = rhs_table
            .join_info
            .as_ref()
            .is_some_and(JoinInfo::keeps_right_rows);
        let uses_full_table_scan = matches!(
            &best_access_method.params,
            AccessMethodParams::BTreeTable {
                index: None,
                build_index: false,
                constraint_refs,
                ..
            } if constraint_refs.is_empty()
        );
        // SQLite does not build this temporary index for the right table of a RIGHT or FULL JOIN.
        // The unmatched-row pass must scan the preserved source after the main loop.
        if rhs_table.indexed.is_none()
            && (uses_full_table_scan || x_cost_auto())
            && !lhs_mask.is_empty()
            && !keeps_right_rows
            && allow_automatic_index
        {
            let constraint_refs = usable_constraints_for_lhs_mask(
                &rhs_constraints.constraints,
                &rhs_constraints.temporary_index_terms,
                lhs_mask,
                rhs_table_idx,
            );
            if !constraint_refs.is_empty() {
                let column_count = rhs_table
                    .columns()
                    .iter()
                    .enumerate()
                    .filter(|(column_idx, _)| rhs_table.column_is_used(*column_idx))
                    .count();
                let index_info = IndexInfo {
                    unique: false,
                    column_count,
                    covering: true,
                    rows_per_leaf_page: rows_per_leaf_page_for_index(
                        column_count,
                        rhs_table,
                        params.rows_per_table_page,
                    ),
                };
                let rows_per_seek = estimate_rows_per_seek(
                    index_info,
                    &rhs_constraints.constraints,
                    &constraint_refs,
                    base_row_count,
                    None,
                );
                let scan_cost = estimate_cost_for_scan_or_seek(
                    None,
                    &[],
                    &[],
                    1.0,
                    base_row_count,
                    false,
                    params,
                    None,
                    self.planning_context.statement_tables,
                );
                // The build leaves out the rows that fail a key condition
                // with a constant (`autoindex_prefilter`), so the index has
                // only the rows that these conditions keep.
                let index_rows = (*base_row_count
                    * constraint_refs
                        .iter()
                        .flat_map(|key| {
                            [
                                key.eq.as_ref().map(|eq| eq.constraint_pos),
                                key.lower_bound,
                                key.upper_bound,
                            ]
                        })
                        .flatten()
                        .map(|position| &rhs_constraints.constraints[position])
                        .filter(|constraint| constraint.lhs_mask.is_empty())
                        .map(|constraint| constraint.selectivity)
                        .product::<f64>())
                .max(1.0);
                let build_cost = estimate_ephemeral_index_build_cost(index_rows, params);
                let seek_cost = Cost(
                    self.planning_context.statement_tables.searches_cpu_cost(
                        input_cardinality,
                        index_rows,
                        params,
                    ) + input_cardinality * rows_per_seek * params.cpu_cost_per_row,
                );
                let cost = scan_cost + build_cost + seek_cost;
                let temporary_index = AccessMethod {
                    cost,
                    estimated_rows_per_outer_row: rows_per_seek,
                    consumed_where_terms: consumed_where_terms_from_constraint_refs(
                        &rhs_constraints.constraints,
                        &constraint_refs,
                    )?,
                    params: AccessMethodParams::BTreeTable {
                        iter_dir: best.iter_dir,
                        index: None,
                        build_index: true,
                        constraint_refs: Vec::new(),
                    },
                };
                replace_if_cheaper(
                    &mut best_access_method,
                    &mut best_cost_with_filters,
                    temporary_index,
                    ready_where,
                    input_cardinality,
                    params,
                );
            }
        }

        // Skip alternative access methods (in-seek, multi-index) when INDEXED BY or NOT INDEXED
        // is specified — the user explicitly requested a specific index or no index.
        if rhs_table.indexed.is_none() && rhs_table.btree().is_some_and(|b| b.has_rowid) {
            if let Some(in_seek_method) =
                self.consider_in_seek_access_method(best_cost_with_filters)?
            {
                let mut in_seek_method = in_seek_method;
                if let AccessMethodParams::InSeek { index, .. } = &in_seek_method.params {
                    if let Some(index) = partial_index(index.as_ref()) {
                        consume_partial_index_predicate_terms(
                            &mut in_seek_method.consumed_where_terms,
                            index,
                            rhs_table,
                            where_clause,
                        )?;
                    }
                }
                replace_if_cheaper(
                    &mut best_access_method,
                    &mut best_cost_with_filters,
                    in_seek_method,
                    ready_where,
                    input_cardinality,
                    params,
                );
            }

            // Multi-index scans do not record matched rowids for a RIGHT or FULL JOIN,
            // so the unmatched-row pass would emit matched right rows again.
            // They also check each branch's conditions on rows before the loop
            // checks their row-level security filter.
            if keeps_right_rows || rhs_table.row_filter.is_some() {
                return Ok(Some(best_access_method));
            }

            if let Some(multi_idx_method) =
                self.consider_multi_index_union(best_cost_with_filters)?
            {
                replace_if_cheaper(
                    &mut best_access_method,
                    &mut best_cost_with_filters,
                    multi_idx_method,
                    ready_where,
                    input_cardinality,
                    params,
                );
            }

            if !has_two_local_constraint_terms(rhs_constraints, where_clause) {
                return Ok(Some(best_access_method));
            }
            if let Some(multi_idx_and_method) =
                self.consider_multi_index_intersection(best_cost_with_filters)?
            {
                replace_if_cheaper(
                    &mut best_access_method,
                    &mut best_cost_with_filters,
                    multi_idx_and_method,
                    ready_where,
                    input_cardinality,
                    params,
                );
            }
        }

        Ok(Some(best_access_method))
    }

    fn find_best_access_method_for_vtab(
        &self,
        vtab: &VirtualTable,
    ) -> Result<Option<AccessMethod>> {
        let Self {
            planning_context,
            rhs_table: table,
            rhs_constraints,
            lhs_mask,
            join_order,
            input_cardinality,
            table_rows,
            ..
        } = *self;
        let JoinPlanningContext {
            where_clause,
            params,
            ..
        } = *planning_context;
        let constraints = rhs_constraints.constraints.as_slice();
        let base_row_count = table_rows.rows;
        debug_assert!(
            where_clause
                .iter()
                .enumerate()
                .filter(|(_, term)| term.origin.table_function_table() == Some(table.internal_id))
                .all(|(pos, _)| constraints
                    .iter()
                    .any(|constraint| constraint.where_clause_pos.0 == pos)),
            "every argument of a table function must be one of its constraints"
        );
        if table_function_argument_reads_a_later_table(
            table,
            constraints,
            where_clause,
            lhs_mask,
            join_order,
        ) {
            return Ok(None);
        }
        let Some((vtab_constraints, index_info)) =
            best_index_of_virtual_table(vtab, constraints, join_order)?
        else {
            return Ok(None);
        };
        let (estimated_rows_per_outer_row, consumed_where_terms) =
            own_rows_of_virtual_table(&index_info, &vtab_constraints, constraints)?
                .unwrap_or_else(|| (*base_row_count, BitSet::default()));
        Ok(Some(AccessMethod {
            // TODO: Base cost on `IndexInfo::estimated_cost`.
            cost: estimate_cost_for_scan_or_seek(
                None,
                &[],
                &[],
                input_cardinality,
                base_row_count,
                false,
                params,
                None,
                self.planning_context.statement_tables,
            ),
            estimated_rows_per_outer_row,
            consumed_where_terms,
            params: AccessMethodParams::VirtualTable(Box::new(VirtualTableAccess {
                idx_num: index_info.idx_num,
                idx_str: index_info.idx_str,
                constraints: vtab_constraints,
                constraint_usages: index_info.constraint_usages,
            })),
        }))
    }
}

/// The answer of a virtual table to `best_index`, for the constraints that
/// the table can get when the tables before it in `join_order` are joined
/// before it. The answer comes with the constraints that the table saw.
/// `None` if the table refuses these constraints.
pub(super) fn best_index_of_virtual_table(
    vtab: &VirtualTable,
    constraints: &[Constraint],
    join_order: &[JoinOrderMember],
) -> Result<Option<(Vec<ConstraintInfo>, turso_ext::IndexInfo)>> {
    let vtab_constraints = convert_to_vtab_constraint(constraints, join_order)?;

    // TODO: get proper order_by information to pass to the vtab.
    // maybe encode more info on t_ctx? we need: [col_idx , is_descending]
    match vtab.best_index(&vtab_constraints, &[]) {
        Ok(index_info) => {
            if index_info.constraint_usages.len() != vtab_constraints.len() {
                return Err(LimboError::ExtensionError(format!(
                    "Constraint usage count mismatch (expected {}, got {})",
                    vtab_constraints.len(),
                    index_info.constraint_usages.len()
                )));
            }
            Ok(Some((vtab_constraints, index_info)))
        }
        Err(ResultCode::ConstraintViolation) => Ok(None),
        Err(e) => Err(LimboError::from(e)),
    }
}

/// The number of rows that a virtual table estimates for the constraints
/// that it got, and the WHERE terms of these constraints. `None` if the
/// table gave no estimate.
///
/// The estimate includes each condition that the table got. Thus the
/// estimate of a join must not count these WHERE terms again.
pub(super) fn own_rows_of_virtual_table(
    index_info: &turso_ext::IndexInfo,
    vtab_constraints: &[ConstraintInfo],
    constraints: &[Constraint],
) -> Result<Option<(f64, BitSet)>> {
    if index_info.estimated_rows == u32::MAX {
        return Ok(None);
    }
    let counted_where_terms = vtab_constraints
        .iter()
        .zip(&index_info.constraint_usages)
        .filter(|(_, usage)| usage.argv_index.is_some())
        .map(|(vtab_constraint, _)| constraints[vtab_constraint.index].where_clause_pos.0)
        .try_collect()?;
    Ok(Some((
        f64::from(index_info.estimated_rows),
        counted_where_terms,
    )))
}

/// Residual filter output adjustment (mirrors SQLite's whereLoopOutputAdjust).
///
/// When two indexes have the same seek cost, the one whose seek
/// prerequisites already cover more residual WHERE constraints will
/// produce fewer output rows (because those residual filters can be
/// accounted for). This breaks ties correctly: a join-driven seek
/// like fromId=e1.toId (prereqs={e1}) can claim credit for the
/// constant residual label='requires', but a constant seek like
/// label='requires' (prereqs={}) cannot claim credit for the
/// join-dependent residual fromId=e1.toId.
fn residual_selectivity(
    rhs_constraints: &TableConstraints,
    usable_constraint_refs: &[RangeConstraintRef],
    rhs_table_mask: &TableMask,
) -> Result<f64> {
    // Tables whose constraints this loop can account for: the loop's own
    // prerequisite tables plus the current table itself. One pass over the
    // refs also collects which constraint positions the index seek consumes.
    let mut allowed_mask = rhs_table_mask.try_clone()?;
    let mut consumed: SmallVec<[usize; 8]> = SmallVec::new();
    for ucref in usable_constraint_refs {
        for idx in [
            ucref.eq.as_ref().map(|e| e.constraint_pos),
            ucref.lower_bound,
            ucref.upper_bound,
        ]
        .into_iter()
        .flatten()
        {
            allowed_mask.union_with(&rhs_constraints.constraints[idx].lhs_mask)?;
            consumed.push(idx);
        }
    }

    // Multiply selectivities of residual constraints whose prerequisites
    // are within the allowed mask (i.e. already satisfied by this loop).
    // The tests of the constraint's own fields come first, because they are
    // cheaper than the tests of the consumed positions and the masks.
    Ok(rhs_constraints
        .constraints
        .iter()
        .enumerate()
        .filter(|(i, c)| {
            c.usable
                && c.outer_join_compatible
                && matches!(
                    c.operator,
                    ConstraintOperator::AstNativeOperator(ast::Operator::Equals)
                        | ConstraintOperator::AstNativeOperator(ast::Operator::Greater)
                        | ConstraintOperator::AstNativeOperator(ast::Operator::GreaterEquals)
                        | ConstraintOperator::AstNativeOperator(ast::Operator::Less)
                        | ConstraintOperator::AstNativeOperator(ast::Operator::LessEquals)
                )
                && !consumed.contains(i)
                && allowed_mask.contains_all_set_bits_of(&c.lhs_mask)
        })
        .map(|(_, c)| c.selectivity)
        .product())
}

fn consumed_where_terms_from_constraint_refs(
    constraints: &[Constraint],
    constraint_refs: &[RangeConstraintRef],
) -> Result<BitSet<usize>> {
    let mut consumed = BitSet::default();
    for cref in constraint_refs {
        for constraint_idx in [
            cref.eq.as_ref().map(|eq| eq.constraint_pos),
            cref.lower_bound,
            cref.upper_bound,
        ]
        .into_iter()
        .flatten()
        {
            let where_term_idx = constraints[constraint_idx].where_clause_pos.0;
            consumed.set(where_term_idx)?;
        }
    }
    Ok(consumed)
}

fn consume_partial_index_predicate_terms(
    consumed: &mut BitSet<usize>,
    index: &Index,
    rhs_table: &JoinedTable,
    where_clause: &[WhereTerm],
) -> Result<()> {
    let predicate_terms = partial_index_predicate_terms(index, rhs_table, where_clause)
        .expect("selected partial index predicate must be implied by query");
    for term_idx in predicate_terms {
        consumed.set(term_idx)?;
    }
    Ok(())
}

/// Whether a constraint of the table is an `IN` that can drive an IN seek.
pub(super) fn has_in_seek_constraint(constraints: &TableConstraints) -> bool {
    constraints
        .constraints
        .iter()
        .any(|c| matches!(c.operator, ConstraintOperator::In { not: false, .. }))
}

/// The cost to test, on `rows_read` rows, the IN list terms that the seek key
/// `usable_constraint_refs` does not use. The test of an IN list compares the
/// value with each IN value in turn.
///
/// The candidate search compares candidates without the work of the terms
/// that they leave as filters. An IN list is the term with the most work, and
/// a candidate with the IN column in its seek key does no such work. Without
/// this cost, a key without the IN column, or a table scan, looks cheaper than
/// it is.
fn in_filter_cost(
    constraints: &[Constraint],
    usable_constraint_refs: &[RangeConstraintRef],
    lhs_mask: &TableMask,
    rows_read: f64,
    params: &CostModelParams,
) -> Cost {
    let key_terms = || {
        usable_constraint_refs
            .iter()
            .filter_map(|cref| cref.eq.as_ref())
            .map(|eq| constraints[eq.constraint_pos].where_clause_pos.0)
    };
    let mut filter_terms: SmallVec<[usize; 4]> = SmallVec::new();
    let mut steps = 0.0;
    for constraint in constraints {
        let ConstraintOperator::In {
            not: false,
            estimated_values,
            ..
        } = constraint.operator
        else {
            continue;
        };
        let term = constraint.where_clause_pos.0;
        if !lhs_mask.contains_all_set_bits_of(&constraint.lhs_mask)
            || filter_terms.contains(&term)
            || key_terms().any(|key_term| key_term == term)
        {
            continue;
        }
        filter_terms.push(term);
        steps += estimated_values.max(1.0);
    }
    Cost(rows_read * steps * params.cpu_cost_per_where_step)
}

/// Add the cost of ready `WHERE` conditions.
fn cost_with_where_work(
    method: &AccessMethod,
    ready_where: &[(usize, usize)],
    input_cardinality: f64,
    params: &CostModelParams,
) -> Cost {
    let used_steps: usize = ready_where
        .iter()
        .filter(|(term_idx, _)| method.consumed_where_terms.get(*term_idx))
        .map(|(_, step_count)| step_count)
        .sum();
    let remaining_steps: usize = ready_where
        .iter()
        .filter(|(term_idx, _)| !method.consumed_where_terms.get(*term_idx))
        .map(|(_, step_count)| step_count)
        .sum();
    let output_rows = input_cardinality * method.estimated_rows_per_outer_row;
    let used_rows = input_cardinality.max(output_rows);
    let work = used_rows * used_steps as f64 + output_rows * remaining_steps as f64;
    method.cost + Cost(work * params.cpu_cost_per_where_step)
}

pub(super) fn add_where_cost(
    method: &mut AccessMethod,
    ready_where: &[(usize, usize)],
    input_cardinality: f64,
    params: &CostModelParams,
) {
    method.cost = cost_with_where_work(method, ready_where, input_cardinality, params);
}

fn replace_if_cheaper(
    best_method: &mut AccessMethod,
    best_cost: &mut Cost,
    method: AccessMethod,
    ready_where: &[(usize, usize)],
    input_cardinality: f64,
    params: &CostModelParams,
) {
    let cost = cost_with_where_work(&method, ready_where, input_cardinality, params);
    if cost < *best_cost {
        *best_method = method;
        *best_cost = cost;
    }
}

fn has_two_local_constraint_terms(
    constraints: &TableConstraints,
    where_clause: &[WhereTerm],
) -> bool {
    let mut first_term = None;
    for constraint in &constraints.constraints {
        let term = constraint.where_clause_pos.0;
        if !constraint.lhs_mask.is_empty() || where_clause[term].consumed {
            continue;
        }
        if first_term.is_some_and(|first| first != term) {
            return true;
        }
        first_term = Some(term);
    }
    false
}

/// Whether an argument of this table function reads a table that is not joined before it.
pub(super) fn table_function_argument_reads_a_later_table(
    table_function: &JoinedTable,
    constraints: &[Constraint],
    where_clause: &[WhereTerm],
    lhs_mask: &TableMask,
    join_order: &[JoinOrderMember],
) -> bool {
    let own_index = join_order
        .iter()
        .find(|member| member.table_id == table_function.internal_id)
        .map(|member| member.original_idx);
    constraints.iter().any(|constraint| {
        let term = &where_clause[constraint.where_clause_pos.0];
        if term.origin.table_function_table() != Some(table_function.internal_id) {
            return false;
        }
        let mut read = constraint.lhs_mask.clone();
        if let Some(own_index) = own_index {
            read.clear(own_index);
        }
        !lhs_mask.contains_all_set_bits_of(&read)
    })
}

/// Return the one table read by an expression.
fn one_table_in_expr(expr: &ast::Expr) -> Option<TableInternalId> {
    let mut table = None;
    let mut has_more_than_one = false;
    let result = walk_expr(expr, &mut |e| {
        match e {
            ast::Expr::Column {
                table: found_table, ..
            }
            | ast::Expr::RowId {
                table: found_table, ..
            } => {
                if table.is_some_and(|table| table != *found_table) {
                    has_more_than_one = true;
                } else {
                    table = Some(*found_table);
                }
            }
            _ => {}
        }
        Ok(WalkControl::Continue)
    });
    result.ok()?;
    (!has_more_than_one).then_some(table).flatten()
}

/// Return the two tables used by one equal test.
/// The two tables of an equal test that a hash join can use: each side reads
/// one table, and a hash table can find the pairs of rows that pass the test
/// ([crate::translate::expr::Comparison::hash_use]).
pub(super) fn tables_in_hashable_equal_test(
    expr: &ast::Expr,
    tables: &TableReferences,
    subqueries: &[NonFromClauseSubquery],
    resolver: &Resolver,
) -> Result<Option<(TableInternalId, TableInternalId)>> {
    let Ok(Some(comparison)) = comparison_of(expr) else {
        return Ok(None);
    };
    let Some((left, right)) = comparison.equality_operands() else {
        return Ok(None);
    };
    let (Some(left_table), Some(right_table)) = (one_table_in_expr(left), one_table_in_expr(right))
    else {
        return Ok(None);
    };
    // A subquery in a key can read other tables of the join. The key is computed
    // in the loop of its own table, before the loops of those tables run.
    // The hash table is built once, so a key cannot read a value of an enclosing
    // query, which can change each time the subquery runs.
    let reads_only = |side: &ast::Expr, table: TableInternalId| -> Result<bool> {
        let Some(table_idx) = tables
            .joined_tables()
            .iter()
            .position(|t| t.internal_id == table)
        else {
            return Ok(false);
        };
        Ok(
            table_mask_from_expr(side, tables, subqueries)?.is_only(table_idx)
                && !expr_reads_an_outer_query(side, tables, subqueries)?,
        )
    };
    if !reads_only(left, left_table)? || !reads_only(right, right_table)? {
        return Ok(None);
    }
    // The emitter of the hash join asks the same question, so the two agree
    // on which terms a hash table can serve. The answer is the same for a
    // hash table on each of the two operands.
    let context = ExprContext::new(Some(tables), resolver);
    let Some(hash_use) = comparison.hash_use(BinaryExprSide::Lhs, &context)? else {
        return Ok(None);
    };
    // When equal keys do not prove the term, the join runs the term again on each pair. A volatile
    // term cannot run twice.
    if !hash_use.exact && expr_is_volatile(expr, resolver)? {
        return Ok(None);
    }
    Ok(Some((left_table, right_table)))
}

/// Find equal tests that a hash join can use.
///
/// Each side must read one table. This function does not mark a test as used.
fn find_hash_join_keys(
    build_table_id: TableInternalId,
    probe_table_id: TableInternalId,
    terms: impl Iterator<Item = (usize, TableInternalId, TableInternalId)>,
) -> SmallVec<[HashJoinKey; 2]> {
    let mut join_keys = SmallVec::new();

    for (where_idx, lhs_table, rhs_table) in terms {
        // Accept either orientation: build=probe or probe=build.
        let build_side = if lhs_table == build_table_id && rhs_table == probe_table_id {
            Some(BinaryExprSide::Lhs)
        } else if rhs_table == build_table_id && lhs_table == probe_table_id {
            Some(BinaryExprSide::Rhs)
        } else {
            None
        };

        if let Some(build_side) = build_side {
            join_keys.push(HashJoinKey {
                where_clause_idx: where_idx,
                build_side,
            });
        }
    }

    join_keys
}

/// Estimate the cost of a hash join between two tables.
///
/// The cost model accounts for:
/// - Build phase: Creating the hash table from the build side (one-time cost)
/// - Probe phase: Looking up each probe row in the hash table (one scan of probe table)
/// - Match phase: Visiting matching rows and scanning unmatched build rows
/// - Memory pressure: Additional IO cost if the hash table spills to disk
pub(super) fn estimate_hash_join_cost(
    build_cardinality: f64,
    probe_cardinality: f64,
    rows_visited: f64,
    join_type: HashJoinType,
    mem_budget: usize,
    probe_multiplier: f64,
    stores_build_input: bool,
    params: &CostModelParams,
) -> Cost {
    // Estimate if the hash table will fit in memory based on actual row counts
    let estimated_hash_table_size =
        (build_cardinality as usize).saturating_mul(params.hash_bytes_per_row as usize);
    let will_spill = estimated_hash_table_size > mem_budget;

    // Build phase: hash and insert all rows from build table (one-time cost)
    // With real ANALYZE stats, this accurately reflects the actual build table size
    let (store_cost_per_row, stored_match_cost) = if stores_build_input {
        (params.hash_materialize_cost, params.hash_stored_match_cost)
    } else {
        (0.0, 0.0)
    };
    let build_cost = build_cardinality
        * (params.hash_cpu_cost + params.hash_insert_cost + store_cost_per_row);

    let probe_scan_cost = estimate_scan_cost(probe_cardinality, probe_multiplier, params);
    let probe_hash_cost =
        probe_cardinality * (params.hash_cpu_cost + params.hash_lookup_cost) * probe_multiplier;
    let visit_cost = rows_visited * (params.cpu_cost_per_row + stored_match_cost);
    let unmatched_build_cost = if join_type.keeps_unmatched_build_rows() {
        build_cardinality * params.cpu_cost_per_row
    } else {
        0.0
    };

    // Spill cost: if hash table exceeds memory budget, we need to write/read partitions to disk.
    // Grace hash join writes partitions and reads them back, so it's 2x the page IO.
    // Use page-based IO cost (rows / rows_per_page) rather than per-row IO.
    let spill_cost = if will_spill {
        let build_pages = (build_cardinality / params.rows_per_table_page).ceil();
        let probe_pages = (probe_cardinality / params.rows_per_table_page).ceil();
        // Write both sides to partitions, then read back: 2 * (build_pages + probe_pages)
        (build_pages + probe_pages) * 2.0 * probe_multiplier
    } else {
        0.0
    };

    Cost(
        build_cost
            + probe_scan_cost.0
            + probe_hash_cost
            + visit_cost
            + unmatched_build_cost
            + spill_cost,
    )
}

/// EXPERIMENT (not for a commit): with TURSO_X_COST_HASH, an index on a join
/// column does not stop a hash join, and the cost decides.
pub(super) fn x_cost_hash() -> bool {
    static FLAG: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *FLAG.get_or_init(|| std::env::var_os("TURSO_X_COST_HASH").is_some())
}

/// EXPERIMENT (not for a commit): with TURSO_X_NO_HASH, the join step makes no
/// hash join.
pub(super) fn x_no_hash() -> bool {
    static FLAG: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *FLAG.get_or_init(|| std::env::var_os("TURSO_X_NO_HASH").is_some())
}

/// EXPERIMENT (not for a commit): with TURSO_X_TRACE, the join step prints the
/// cost of each candidate to the error output.
pub(super) fn x_trace() -> bool {
    static FLAG: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *FLAG.get_or_init(|| std::env::var_os("TURSO_X_TRACE").is_some())
}

/// EXPERIMENT (not for a commit): with TURSO_X_COST_AUTO, the automatic index
/// is a candidate also when a stored index can search the table.
pub(super) fn x_cost_auto() -> bool {
    static FLAG: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *FLAG.get_or_init(|| std::env::var_os("TURSO_X_COST_AUTO").is_some())
}

/// Try to create a hash join access method for joining two tables.
#[expect(clippy::too_many_arguments)]
pub(super) fn try_hash_join_access_method(
    build_table: &JoinedTable,
    probe_table: &JoinedTable,
    build_table_idx: usize,
    probe_table_idx: usize,
    build_constraints: &TableConstraints,
    probe_constraints: &TableConstraints,
    joined_before_probe_mask: &TableMask,
    where_clause: &[WhereTerm],
    equal_terms: impl Iterator<Item = (usize, TableInternalId, TableInternalId)>,
    max_distinct_build_keys: f64,
    build_cardinality: f64,
    probe_cardinality: f64,
    probe_multiplier: f64,
    hash_can_replace_build_index: bool,
    subqueries: &[NonFromClauseSubquery],
    joined_tables: &[JoinedTable],
    params: &CostModelParams,
) -> Result<Option<AccessMethod>> {
    if probe_table
        .join_info
        .as_ref()
        .is_some_and(JoinInfo::keeps_right_rows)
    {
        return Ok(None);
    }
    let hash_join_type = hash_join_type(probe_table);

    if x_no_hash() || should_not_use_hash_join(build_table, probe_table, subqueries, joined_tables) {
        return Ok(None);
    }

    let join_keys = find_hash_join_keys(
        build_table.internal_id,
        probe_table.internal_id,
        equal_terms.filter(|(where_idx, _, _)| {
            term_can_be_hash_join_key(where_clause, *where_idx, hash_join_type, probe_table)
        }),
    );
    tracing::debug!(
        build_table = build_table.table.name(),
        probe_table = probe_table.table.name(),
        join_key_count = join_keys.len(),
        "hash-join equi-join keys"
    );

    if join_keys.is_empty() {
        return Ok(None);
    }
    // Prefer nested loops when an index can read the join columns.
    for join_key in &join_keys {
        let probe_expr = join_key.get_probe_expr(where_clause);
        if !x_cost_hash()
            && expr_is_simple_column_from_table(probe_expr, probe_table.internal_id)
            && probe_index_can_seek_join_key(
                probe_constraints,
                join_key,
                joined_before_probe_mask,
                probe_table_idx,
            )
        {
            return Ok(None);
        }

        let build_expr = join_key.get_build_expr(where_clause);
        let build_is_simple_column =
            expr_is_simple_column_from_table(build_expr, build_table.internal_id);

        if !x_cost_hash() && build_is_simple_column && !hash_can_replace_build_index {
            if let Some(constraint) = build_constraints
                .constraints
                .iter()
                .find(|constraint| constraint.where_clause_pos.0 == join_key.where_clause_idx)
            {
                if let Some(column_position) = constraint.table_col_pos {
                    if build_table
                        .columns()
                        .get(column_position)
                        .is_some_and(|column| column.is_rowid_alias())
                    {
                        return Ok(None);
                    }
                    if build_constraints.candidates.iter().any(|candidate| {
                        candidate.index.as_ref().is_some_and(|index| {
                            index
                                .column_table_pos_to_index_pos(column_position)
                                .is_some()
                        })
                    }) {
                        return Ok(None);
                    }
                }
            }
        }
    }

    let probe_join_key_selectivity = join_keys
        .iter()
        .map(|key| {
            probe_constraints
                .constraints
                .iter()
                .find(|constraint| constraint.where_clause_pos.0 == key.where_clause_idx)
                .map_or(params.sel_eq_unindexed, |constraint| constraint.selectivity)
        })
        .product::<f64>();
    let rows_per_build_row = if hash_keys_cover_unique_build_key(
        build_table,
        build_constraints,
        &join_keys,
        where_clause,
    ) {
        probe_cardinality / max_distinct_build_keys.max(1.0)
    } else {
        probe_cardinality * probe_join_key_selectivity
    };
    let estimated_rows_per_outer_row = match hash_join_type {
        HashJoinType::Inner => rows_per_build_row,
        HashJoinType::LeftOuter => rows_per_build_row.max(1.0),
        HashJoinType::LeftAnti => 1.0,
        HashJoinType::FullOuter => rows_per_build_row
            .max(1.0)
            .max(probe_cardinality / build_cardinality.max(1.0)),
    };

    let cost = estimate_hash_join_cost(
        build_cardinality,
        probe_cardinality,
        build_cardinality * estimated_rows_per_outer_row * probe_multiplier,
        hash_join_type,
        DEFAULT_MEM_BUDGET,
        probe_multiplier,
        false,
        params,
    );
    Ok(Some(AccessMethod {
        cost,
        estimated_rows_per_outer_row,
        consumed_where_terms: join_keys
            .iter()
            .map(|key| key.where_clause_idx)
            .try_collect()?,
        params: AccessMethodParams::HashJoin {
            build_table_idx,
            probe_table_idx,
            join_keys: join_keys.into_vec(),
            mem_budget: DEFAULT_MEM_BUDGET,
            materialize_build_input: false,
            use_bloom_filter: false,
            join_type: hash_join_type,
        },
    }))
}

/// Whether [try_hash_join_access_method] makes no hash join of `build_table`
/// and `probe_table` because `seek_key` has one of their join keys.
///
/// That function prefers a nested loop when an index of the probe table can
/// seek a join key. `seek_key` is the seek key of an access method of the
/// probe table without a temporary index, so an index can seek each
/// equality that it has. This check reads only the terms of the seek key.
/// The join step does it first, because the other checks of a hash join
/// read each term of the statement. `equal_term` gives the tables of an
/// equality term, as the terms that the join step gives to
/// [try_hash_join_access_method].
pub(super) fn seek_key_has_hash_join_key(
    build_table: &JoinedTable,
    probe_table: &JoinedTable,
    probe_constraints: &TableConstraints,
    seek_key: &[RangeConstraintRef],
    where_clause: &[WhereTerm],
    equal_term: impl Fn(usize) -> Option<(usize, TableInternalId, TableInternalId)>,
) -> bool {
    let hash_join_type = hash_join_type(probe_table);
    let equal_terms = seek_key.iter().filter_map(|key_column| {
        let equality = key_column.eq.as_ref()?;
        let where_idx = probe_constraints.constraints[equality.constraint_pos]
            .where_clause_pos
            .0;
        // probe_index_can_seek_join_key reads the first constraint of the
        // term.
        let first_constraint_of_term = probe_constraints
            .constraints
            .iter()
            .position(|constraint| constraint.where_clause_pos.0 == where_idx);
        (first_constraint_of_term == Some(equality.constraint_pos)
            && term_can_be_hash_join_key(where_clause, where_idx, hash_join_type, probe_table))
        .then(|| equal_term(where_idx))
        .flatten()
    });
    find_hash_join_keys(
        build_table.internal_id,
        probe_table.internal_id,
        equal_terms,
    )
    .iter()
    .any(|join_key| {
        expr_is_simple_column_from_table(
            join_key.get_probe_expr(where_clause),
            probe_table.internal_id,
        )
    })
}

/// Whether the WHERE term at `where_idx` can be a key of a hash join of
/// `hash_join_type` with the probe table `probe_table`.
fn term_can_be_hash_join_key(
    where_clause: &[WhereTerm],
    where_idx: usize,
    hash_join_type: HashJoinType,
    probe_table: &JoinedTable,
) -> bool {
    // A LEFT JOIN can use only its own ON terms to decide which rows matched.
    // An anti-join gets its match terms from the NOT EXISTS subquery.
    matches!(hash_join_type, HashJoinType::Inner | HashJoinType::LeftAnti)
        || where_clause[where_idx].origin.join_origin()
            == Some(JoinOrigin::Outer(probe_table.internal_id))
}

/// Returns true if we should definitely not use a hash join.
///
/// Jump to the end of the function to see the list of conditions we check.
fn should_not_use_hash_join(
    build_table: &JoinedTable,
    probe_table: &JoinedTable,
    subqueries: &[NonFromClauseSubquery],
    joined_tables: &[JoinedTable],
) -> bool {
    let (Table::BTree(build_btree), Table::BTree(probe_btree)) =
        (&build_table.table, &probe_table.table)
    else {
        return true;
    };
    let both_sides_have_rowid = || -> bool { build_btree.has_rowid && probe_btree.has_rowid };
    let both_tables_are_the_same_table = || -> bool {
        // Avoid hash join on self-joins over the same underlying table: a nested-loop
        // with index seek is usually preferred and avoids double-buffering the table
        // in the hash table.
        probe_btree.root_page == build_btree.root_page
    };
    let has_indexed_by_directives = || -> bool {
        // Explicit INDEXED BY / NOT INDEXED directives must be honored. A hash join
        // bypasses the normal access-path selection for the build/probe pair, so it
        // would ignore the user's requested scan shape.
        build_table.indexed.is_some() || probe_table.indexed.is_some()
    };
    let any_side_is_semi_or_build_side_is_anti = || -> bool {
        // A left anti hash join emits unmatched build rows after the probe scan.
        // Semi joins still use a nested loop because they can stop at one match.
        probe_table
            .join_info
            .as_ref()
            .is_some_and(|ji| ji.is_semi())
            || build_table
                .join_info
                .as_ref()
                .is_some_and(|ji| ji.is_semi_or_anti())
    };
    let build_table_is_null_row = || -> bool {
        // Can't build from a NullRow'd table — the hash table would hold real data
        // even when the cursor is in NullRow mode.
        build_table
            .join_info
            .as_ref()
            .is_some_and(|ji| ji.is_outer())
    };
    let is_using_or_natural_join = || -> bool {
        // USING joins need their merged output column, which the hash join does not produce.
        build_table
            .join_info
            .as_ref()
            .is_some_and(|ji| !ji.using.is_empty())
            || probe_table
                .join_info
                .as_ref()
                .is_some_and(|ji| !ji.using.is_empty())
    };
    let some_correlated_subqueries_reference_the_joined_tables = || -> bool {
        subqueries
            .iter()
            .filter(|s| s.correlated)
            .filter_map(|s| {
                if let SubqueryState::Unevaluated { plan } = &s.state {
                    Some(plan)
                } else {
                    None
                }
            })
            .flatten()
            .flat_map(|plan| plan.used_outer_query_ref_ids())
            .any(|table_internal_id| {
                table_internal_id == build_table.internal_id
                    || table_internal_id == probe_table.internal_id
            })
    };

    let some_lateral_subqueries_read_tables_on_their_left = || -> bool {
        joined_tables
            .iter()
            .any(|table| table.join_info.as_ref().is_some_and(|ji| ji.lateral))
    };

    // we should not use a hash join if...
    !both_sides_have_rowid()
        || both_tables_are_the_same_table()
        || has_indexed_by_directives()
        || any_side_is_semi_or_build_side_is_anti()
        || build_table_is_null_row()
        || is_using_or_natural_join()
        || some_correlated_subqueries_reference_the_joined_tables()
        || some_lateral_subqueries_read_tables_on_their_left()
}

fn hash_join_type(probe_table: &JoinedTable) -> HashJoinType {
    if probe_table
        .join_info
        .as_ref()
        .is_some_and(|ji| ji.is_anti())
    {
        HashJoinType::LeftAnti
    } else if probe_table
        .join_info
        .as_ref()
        .is_some_and(|ji| ji.is_outer())
    {
        HashJoinType::LeftOuter
    } else {
        HashJoinType::Inner
    }
}

fn probe_index_can_seek_join_key(
    probe_constraints: &TableConstraints,
    join_key: &HashJoinKey,
    joined_before_probe_mask: &TableMask,
    probe_table_idx: usize,
) -> bool {
    let Some(join_constraint_idx) = probe_constraints
        .constraints
        .iter()
        .position(|constraint| constraint.where_clause_pos.0 == join_key.where_clause_idx)
    else {
        return false;
    };

    probe_constraints.candidates.iter().any(|candidate| {
        usable_constraints_for_lhs_mask(
            &probe_constraints.constraints,
            &candidate.refs,
            joined_before_probe_mask,
            probe_table_idx,
        )
        .iter()
        .any(|constraint_ref| {
            constraint_ref
                .eq
                .as_ref()
                .is_some_and(|equality| equality.constraint_pos == join_constraint_idx)
        })
    })
}

/// Return true when the hash keys contain one complete unique key from the build table.
fn hash_keys_cover_unique_build_key(
    build_table: &JoinedTable,
    build_constraints: &TableConstraints,
    join_keys: &[HashJoinKey],
    where_clause: &[WhereTerm],
) -> bool {
    let mut join_key_indices = SmallVec::<[usize; 4]>::new();
    for join_key in join_keys {
        match join_key.get_build_expr(where_clause) {
            ast::Expr::Column {
                table,
                is_rowid_alias,
                database: _database,
                column: _column,
            } if *table == build_table.internal_id => {
                if *is_rowid_alias {
                    return true;
                }
                join_key_indices.push(join_key.where_clause_idx);
            }
            ast::Expr::RowId {
                table,
                database: _database,
            } if *table == build_table.internal_id => return true,
            _ => {}
        }
    }

    build_constraints.candidates.iter().any(|candidate| {
        candidate.index.as_ref().is_some_and(|index| {
            index.unique
                && index.where_clause.is_none()
                && !index.columns.is_empty()
                && index
                    .columns
                    .iter()
                    .enumerate()
                    .all(|(index_col_pos, column)| {
                        column.expr.is_none()
                            && candidate.refs.iter().any(|constraint_ref| {
                                constraint_ref.index_col_pos == index_col_pos
                                    && join_key_indices.contains(
                                        &build_constraints.constraints
                                            [constraint_ref.constraint_vec_pos]
                                            .where_clause_pos
                                            .0,
                                    )
                            })
                    })
        })
    })
}

/// Returns true when the expression is a simple column/rowid reference to the table.
/// Used to decide if an index seek could replace a hash join.
fn expr_is_simple_column_from_table(expr: &ast::Expr, table_id: TableInternalId) -> bool {
    matches!(
        expr,
        ast::Expr::Column { table, .. } | ast::Expr::RowId { table, .. } if *table == table_id
    )
}

/// Check whether a subquery's intrinsic row order (from its ORDER BY or
/// finalized inner scan) already satisfies the outer order target, and if so
/// in which direction.
///
/// Backwards iteration (`Last`/`Prev`) is only possible when
/// `table_materialization_required` is true — coroutine scans cannot be
/// reversed at runtime.
fn intrinsic_subquery_scan_direction(
    rhs_table: &JoinedTable,
    subquery: &FromClauseSubquery,
    maybe_order_target: Option<&OrderTarget>,
    table_materialization_required: bool,
    resolver: &Resolver,
) -> Result<Option<IterationDirection>> {
    let Some(order_target) = maybe_order_target else {
        return Ok(None);
    };
    let cols = &order_target.columns;
    let need = order_target.purpose.key_need();

    let matches_forwards = subquery_intrinsic_order_consumed(
        rhs_table.internal_id,
        subquery,
        IterationDirection::Forwards,
        cols,
        need,
        resolver,
    )? == cols.len();
    if matches_forwards {
        return Ok(Some(IterationDirection::Forwards));
    }

    let matches_backwards = table_materialization_required
        && subquery_intrinsic_order_consumed(
            rhs_table.internal_id,
            subquery,
            IterationDirection::Backwards,
            cols,
            need,
            resolver,
        )? == cols.len();
    Ok(matches_backwards.then_some(IterationDirection::Backwards))
}

impl AccessMethodSearch<'_, '_> {
    /// Find the best access method for a FROM clause subquery.
    ///
    /// Uncorrelated FROM-subqueries can either stay as coroutine scans or be treated
    /// like a table-backed row source with a synthesized ephemeral probe index. When
    /// the latter is worthwhile, we materialize the subquery into an EphemeralTable
    /// and later build the probe index lazily in the main-loop open phase.
    fn find_best_access_method_for_subquery(
        &self,
        subquery: &FromClauseSubquery,
    ) -> Result<Option<AccessMethod>> {
        use super::constraints::ConstraintRef;
        let Self {
            planning_context,
            rhs_table,
            rhs_constraints,
            join_order,
            ready_where,
            input_cardinality,
            table_rows,
            ..
        } = *self;
        let maybe_order_target = planning_context.maybe_order_target;
        let params = planning_context.params;
        let base_row_count = table_rows.rows;

        let coroutine_scan_cost = estimate_cost_for_scan_or_seek(
            None,
            &[],
            &[],
            input_cardinality,
            base_row_count,
            false,
            params,
            None,
            self.planning_context.statement_tables,
        );
        let subquery_cost = subquery.plan.estimated_cost().unwrap_or(0.0);
        let coroutine_reexecution_overhead =
            Cost((input_cardinality - 1.0).max(0.0) * *base_row_count * params.cpu_cost_per_seek);
        let coroutine_cost = coroutine_scan_cost
            + coroutine_reexecution_overhead
            + Cost(input_cardinality * subquery_cost);
        let table_materialization_required = subquery.requires_table_materialization();
        let can_direct_materialize_index = subquery.supports_direct_index_materialization();
        let scan_cost = if table_materialization_required {
            // Explicit MATERIALIZED hints and shared CTEs already produce a table-backed
            // row source. Scanning them behaves like rescanning cached rows, not rerunning
            // a coroutine body for each outer probe.
            coroutine_scan_cost + Cost(subquery_cost)
        } else {
            // The generic scan model treats repeated probes like cached rescans of a
            // row source. A coroutine-backed subquery is slightly more expensive: each
            // extra outer row reruns the subquery program instead of probing a
            // materialized result. Charge that extra work explicitly here.
            coroutine_cost
        };

        // Plans with outer-scope dependencies cannot be materialized once -
        // they must re-execute for each outer row. Use coroutine for these.
        // This check must come first because correlated CTEs should NOT share materialized data.
        if plan_has_outer_scope_dependency(&subquery.plan) {
            return Ok(Some(AccessMethod {
                // Correlated subqueries always rerun for each outer row, even if the
                // enclosing CTE/subquery might otherwise be shareable.
                cost: coroutine_cost,
                estimated_rows_per_outer_row: *base_row_count,
                consumed_where_terms: Default::default(),
                params: AccessMethodParams::Subquery {
                    iter_dir: IterationDirection::Forwards,
                },
            }));
        }

        // SQLite does not build an automatic index on the right side of a
        // RIGHT JOIN or FULL JOIN. The unmatched-row pass must scan that source.
        if !planning_context.allow_automatic_index
            || rhs_table
                .join_info
                .as_ref()
                .is_some_and(JoinInfo::keeps_right_rows)
        {
            return Ok(Some(AccessMethod {
                cost: scan_cost,
                estimated_rows_per_outer_row: *base_row_count,
                consumed_where_terms: Default::default(),
                params: AccessMethodParams::Subquery {
                    iter_dir: IterationDirection::Forwards,
                },
            }));
        }

        // Build synthetic index columns from the constraints this materialized
        // subquery could probe. Because the index is ephemeral, we can order its
        // key columns to fit the chosen seek shape: equality columns first, then
        // range-only columns, then the remaining payload columns.
        let mut usable: Vec<(usize, &Constraint)> = Vec::new();
        for (i, c) in rhs_constraints.constraints.iter().enumerate() {
            if matches!(
                c.operator.as_ast_operator(),
                Some(
                    ast::Operator::Equals
                        | ast::Operator::Greater
                        | ast::Operator::GreaterEquals
                        | ast::Operator::Less
                        | ast::Operator::LessEquals
                )
            ) && c.can_drive_index_seek(
                &subquery.columns,
                planning_context.resolver.catalog.typer_if_any(),
            )? {
                usable.push((i, c));
            }
        }

        // For extremum (MIN/MAX) targets we can reuse the subquery's intrinsic
        // order as a plain scan when every usable constraint is on the extremum
        // column itself. Once other key columns participate, the direct table
        // scan no longer has a simple "walk from one end" shape.
        let extremum_constraints_compatible = maybe_order_target.is_some_and(|ot| ot.is_extremum())
            && match maybe_order_target
                .and_then(|ot| ot.columns.first())
                .map(|c| &c.target)
            {
                Some(ColumnTarget::Column(pos)) => {
                    usable.iter().all(|(_, c)| c.table_col_pos == Some(*pos))
                }
                _ => false,
            };

        // Try to reuse the subquery's intrinsic row order (from its ORDER BY or
        // finalized inner scan) to satisfy the outer order target directly.
        // For non-extremum targets this only applies when there are no seek
        // constraints — with constraints, we fall through to the materialized
        // index path which has its own order-satisfaction logic.
        if extremum_constraints_compatible || usable.is_empty() {
            if let Some(iter_dir) = intrinsic_subquery_scan_direction(
                rhs_table,
                subquery,
                maybe_order_target,
                table_materialization_required,
                planning_context.resolver,
            )? {
                return Ok(Some(AccessMethod {
                    cost: scan_cost,
                    estimated_rows_per_outer_row: *base_row_count,
                    consumed_where_terms: Default::default(),
                    params: AccessMethodParams::Subquery { iter_dir },
                }));
            }
        }

        if usable.is_empty() {
            return Ok(Some(AccessMethod {
                cost: scan_cost,
                estimated_rows_per_outer_row: *base_row_count,
                consumed_where_terms: Default::default(),
                params: AccessMethodParams::Subquery {
                    iter_dir: IterationDirection::Forwards,
                },
            }));
        }

        let usable_constraints: Vec<&Constraint> = usable.iter().map(|(_, c)| *c).collect();
        let key_col_positions = ordered_ephemeral_key_columns(&usable_constraints);
        if key_col_positions.is_empty() {
            return Ok(Some(AccessMethod {
                cost: scan_cost,
                estimated_rows_per_outer_row: *base_row_count,
                consumed_where_terms: Default::default(),
                params: AccessMethodParams::Subquery {
                    iter_dir: IterationDirection::Forwards,
                },
            }));
        }

        let key_col_pos_to_index_pos: HashMap<usize, usize> = key_col_positions
            .iter()
            .enumerate()
            .map(|(index_col_pos, table_col_pos)| (*table_col_pos, index_col_pos))
            .collect();

        // Map each usable constraint to a ConstraintRef
        let mut temp_constraint_refs: Vec<ConstraintRef> = usable
            .iter()
            .map(|(orig_idx, c)| {
                let table_col_pos = c.table_col_pos.expect("table_col_pos was Some above");
                let index_col_pos = *key_col_pos_to_index_pos
                    .get(&table_col_pos)
                    .expect("table_col_pos must exist in key_col_positions");
                ConstraintRef {
                    constraint_vec_pos: *orig_idx,
                    index_col_pos,
                    sort_order: SortOrder::Asc,
                    nulls_order: ast::NullsOrder::First,
                }
            })
            .collect();

        temp_constraint_refs.sort_by_key(|x| x.index_col_pos);

        // Filter to only constraints that can be used given the current join order
        let usable_constraint_refs = usable_constraints_for_join_order(
            &rhs_constraints.constraints,
            &temp_constraint_refs,
            join_order,
        )?;

        let has_search_constraints = !usable_constraint_refs.is_empty();
        if !has_search_constraints {
            tracing::trace!(
                table = rhs_table.table.name(),
                cost = ?scan_cost,
                "using coroutine subquery access because no usable seek constraints remain"
            );
            return Ok(Some(AccessMethod {
                cost: scan_cost,
                estimated_rows_per_outer_row: *base_row_count,
                consumed_where_terms: Default::default(),
                params: AccessMethodParams::Subquery {
                    iter_dir: IterationDirection::Forwards,
                },
            }));
        }

        let ephemeral_index = materialized_subquery_ephemeral_index(
            rhs_table,
            subquery,
            &key_col_positions,
            planning_context.resolver.catalog.typer_if_any(),
        )?;
        let (iter_dir, _is_index_ordered, order_satisfiability_bonus) =
            materialized_subquery_order_properties(
                rhs_table,
                &ephemeral_index,
                &usable_constraint_refs,
                &rhs_constraints.constraints,
                maybe_order_target,
                base_row_count,
                params,
            );

        let estimated_rows_per_outer_row =
            if grouped_subquery_lookup_is_unique(subquery, &usable_constraint_refs) {
                1.0
            } else {
                estimate_rows_per_seek(
                    IndexInfo {
                        unique: false,
                        column_count: key_col_positions.len(),
                        covering: true,
                        rows_per_leaf_page: params.rows_per_table_page,
                    },
                    &rhs_constraints.constraints,
                    &usable_constraint_refs,
                    base_row_count,
                    None,
                )
            };
        let one_pass_scan_cost = estimate_cost_for_scan_or_seek(
            None,
            &[],
            &[],
            1.0,
            base_row_count,
            false,
            params,
            None,
            self.planning_context.statement_tables,
        );
        let append_build_cost = estimate_ephemeral_index_build_cost(*base_row_count, params);
        let seek_setup_cost = if table_materialization_required || can_direct_materialize_index {
            // Both table-backed materialization and direct-index materialization avoid
            // the extra "scan table into probe index" pass. They differ in storage,
            // not in setup work.
            one_pass_scan_cost + append_build_cost
        } else {
            // Compound SELECTs and other table-backed materializations need two passes:
            // first produce the ephemeral table, then scan it once to build the probe
            // index used by SEARCH.
            one_pass_scan_cost + one_pass_scan_cost + append_build_cost
        };
        let seek_cost = Cost(
            self.planning_context.statement_tables.searches_cpu_cost(
                input_cardinality,
                *base_row_count,
                params,
            ) + input_cardinality * estimated_rows_per_outer_row * params.cpu_cost_per_row,
        );
        let total_cost = Cost(subquery_cost) + seek_setup_cost + seek_cost;
        let scan_method = AccessMethod {
            cost: scan_cost,
            estimated_rows_per_outer_row: *base_row_count,
            consumed_where_terms: Default::default(),
            params: AccessMethodParams::Subquery {
                iter_dir: IterationDirection::Forwards,
            },
        };
        let index_method = AccessMethod {
            cost: total_cost,
            estimated_rows_per_outer_row,
            consumed_where_terms: consumed_where_terms_from_constraint_refs(
                &rhs_constraints.constraints,
                &usable_constraint_refs,
            )?,
            params: AccessMethodParams::MaterializedSubquery {
                index: ephemeral_index,
                constraint_refs: usable_constraint_refs,
                iter_dir,
            },
        };
        let scan_cost = cost_with_where_work(&scan_method, ready_where, input_cardinality, params);
        let index_cost =
            cost_with_where_work(&index_method, ready_where, input_cardinality, params);

        if index_cost >= scan_cost + order_satisfiability_bonus {
            Ok(Some(scan_method))
        } else {
            Ok(Some(index_method))
        }
    }
}

/// Whether `constraint_refs` have `=` on each column of the group key of
/// `subquery`.
fn grouped_subquery_lookup_is_unique(
    subquery: &FromClauseSubquery,
    constraint_refs: &[RangeConstraintRef],
) -> bool {
    grouped_subquery_key_columns(subquery).is_some_and(|key_columns| {
        key_columns.iter().all(|column_pos| {
            constraint_refs.iter().any(|constraint| {
                constraint.table_col_pos == Some(*column_pos) && constraint.eq.is_some()
            })
        })
    })
}

/// The positions of the result columns of `subquery` that are its group key,
/// if it is a grouped query and each expression of its GROUP BY is a result
/// column. A grouped query has at most one row for one value of this key.
pub(super) fn grouped_subquery_key_columns(
    subquery: &FromClauseSubquery,
) -> Option<SmallVec<[usize; 4]>> {
    let Plan::Select(plan) = subquery.plan.as_ref() else {
        return None;
    };
    let group_by = plan.group_by.as_ref()?;
    if group_by.exprs.is_empty() {
        return None;
    }
    group_by
        .exprs
        .iter()
        .map(|group_expr| {
            plan.result_columns
                .iter()
                .position(|column| exprs_are_equivalent(&column.expr, group_expr))
        })
        .collect()
}

/// Describe the temporary index layout we would build on top of a materialized
/// subquery if the planner chooses a seekable access path.
///
/// This is planner metadata, not the runtime build step itself. The optimizer
/// needs this shape up front so it can reason about seek prefixes, order
/// coverage, and result-column remapping before any bytecode is emitted.
fn materialized_subquery_ephemeral_index(
    rhs_table: &JoinedTable,
    subquery: &FromClauseSubquery,
    key_col_positions: &[usize],
    typer: Option<&dyn crate::dialect::DialectTyper>,
) -> Result<Arc<Index>> {
    let mut index_columns: crate::alloc::Vec<IndexColumn> =
        crate::alloc::Vec::try_with_capacity_ext(subquery.columns.len())?;
    let mut is_key_column = vec![false; subquery.columns.len()];

    for &col_pos in key_col_positions {
        let column = subquery
            .columns
            .get(col_pos)
            .expect("key column position out of bounds for materialized subquery");
        if std::mem::replace(&mut is_key_column[col_pos], true) {
            continue;
        }
        index_columns
            .push_within_capacity(IndexColumn {
                name: column.name.clone(),
                order: SortOrder::Asc,
                nulls_order: None,
                pos_in_table: col_pos,
                collation: super::constraints::temporary_index_collation(column, true, typer)?,
                explicit_collation: None,
                default: column.default.clone(),
                expr: None,
            })
            .expect("subquery index columns vector was preallocated to subquery.columns.len()");
    }

    for (col_pos, column) in subquery.columns.iter().enumerate() {
        if is_key_column[col_pos] {
            continue;
        }
        index_columns
            .push_within_capacity(IndexColumn {
                name: column.name.clone(),
                order: SortOrder::Asc,
                nulls_order: None,
                pos_in_table: col_pos,
                collation: super::constraints::temporary_index_collation(column, false, typer)?,
                explicit_collation: None,
                default: column.default.clone(),
                expr: None,
            })
            .expect("subquery index columns vector was preallocated to subquery.columns.len()");
    }

    Ok(Arc::new(Index {
        // Match the runtime autoindex naming so EQP and bytecode make it clear
        // that this is a synthetic probe/index-on-temp-table path.
        name: Ident::internal(format!("ephemeral_subquery_{}", rhs_table.internal_id)),
        columns: index_columns,
        unique: false,
        ephemeral: true,
        table_name: subquery.name.clone(),
        root_page: 0,
        where_clause: None,
        prefilter: None,
        has_rowid: true,
        index_method: None,
        on_conflict: None,
        constraint: None,
        bound: None,
    }))
}

/// Decide whether the synthetic materialized-subquery index would also satisfy
/// the requested order target, and if so in which direction.
///
/// The returned bonus is the estimated sorter work avoided by getting rows in
/// the right order directly from the temporary index.
fn materialized_subquery_order_properties(
    rhs_table: &JoinedTable,
    index: &Arc<Index>,
    constraint_refs: &[RangeConstraintRef],
    constraints: &[Constraint],
    maybe_order_target: Option<&OrderTarget>,
    base_row_count: RowCountEstimate,
    params: &CostModelParams,
) -> (IterationDirection, bool, Cost) {
    let Some(order_target) = maybe_order_target else {
        return (IterationDirection::Forwards, false, Cost(0.0));
    };

    // Candidate scoring may ignore any equality-constrained prefix because a
    // seek fixes those columns to one value before iteration begins.
    let all_same_direction = btree_access_order_consumed(
        rhs_table,
        IterationDirection::Forwards,
        Some(index.as_ref()),
        constraint_refs,
        constraints,
        order_target,
        0,
    )
    .consumed
        == order_target.columns.len();
    let all_opposite_direction = btree_access_order_consumed(
        rhs_table,
        IterationDirection::Backwards,
        Some(index.as_ref()),
        constraint_refs,
        constraints,
        order_target,
        0,
    )
    .consumed
        == order_target.columns.len();

    if !(all_same_direction || all_opposite_direction) {
        return (IterationDirection::Forwards, false, Cost(0.0));
    }

    let order_bonus = estimate_sort_cpu_cost(*base_row_count, params);
    (
        if all_same_direction {
            IterationDirection::Forwards
        } else {
            IterationDirection::Backwards
        },
        true,
        order_bonus,
    )
}

#[cfg(test)]
mod tests {
    use super::AccessMethod;

    /// The join order search moves access methods by value many times. On
    /// x86-64 the compiler copies a value of up to 128 bytes with inline
    /// loads and stores, and calls memcpy for a larger one.
    #[test]
    fn access_method_stays_small() {
        assert!(std::mem::size_of::<AccessMethod>() <= 128);
    }
}
