//! Multi-index-specific planning for OR-by-union and AND-by-intersection.
//!
//! This module owns the parts of planning that are unique to combining several
//! index probes for the same table. It reuses the generic btree candidate
//! chooser from `access_method.rs` for each individual branch, then layers the
//! union/intersection-specific decomposition, costing, and residual handling on
//! top.

use crate::alloc::{TryClone, TursoIteratorExt};
use crate::ast;
use crate::schema::{Index, Schema};
use crate::stats::AnalyzeStats;
use crate::translate::emitter::Resolver;
use crate::translate::expr::expr_references_any_subquery;
use crate::translate::optimizer::access_method::{
    choose_best_btree_candidate, choose_best_in_seek_candidate, has_in_seek_constraint,
    AccessMethod, AccessMethodParams, BranchReadMode, ChosenBtreeCandidate, ChosenInSeekCandidate,
};
use crate::translate::optimizer::constraints::{
    analyze_binary_term_for_index, partial_index_predicate_terms, summarize_binary_term_for_index,
    table_constraints_from_where_clause, Constraint, RangeConstraintRef, TableConstraints,
};
use crate::translate::optimizer::cost::{
    estimate_rows_per_seek, estimate_seek_cost, rows_per_leaf_page_for_index, where_expr_steps,
    AnalyzeCtx, Cost, IndexInfo, RowCountEstimate, TableRows,
};
use crate::translate::optimizer::cost_params::CostModelParams;
use crate::translate::optimizer::AvailableIndexes;
use crate::translate::plan::{
    BitSet, InSeekSource, JoinOrigin, JoinedTable, NonFromClauseSubquery, SetOperation,
    TableReferences, UnionBranchPrePostFilters, WhereTerm, WhereTermOrigin,
};
use crate::translate::planner::{table_mask_from_expr, TableMask};
use crate::Result;
use std::cell::OnceCell;
use std::sync::Arc;
use turso_macros::{turso_assert_eq, turso_debug_assert};

#[derive(Debug, Clone)]
/// Parameters for a single branch of a multi-index scan.
pub struct MultiIndexBranchParams {
    /// The index to use for this branch, or None for rowid access.
    pub index: Option<Arc<Index>>,
    /// How this branch probes the table/index.
    pub access: MultiIndexBranchAccessParams,
    /// Estimated number of rows from this branch.
    pub estimated_rows: f64,
    /// Residual filters for union (OR) branches. `None` for intersection branches.
    pub residuals: Option<UnionBranchPrePostFilters>,
}

#[derive(Debug, Clone)]
pub enum MultiIndexBranchAccessParams {
    Seek {
        constraints: Vec<Constraint>,
        constraint_refs: Vec<RangeConstraintRef>,
    },
    InSeek {
        source: InSeekSource,
    },
}

/// Internal decomposition of an AND clause into intersection branches.
#[derive(Debug)]
struct AndClauseDecomposition {
    term_indices: Vec<usize>,
    branches: Vec<AndBranch>,
}

/// One term that can participate in an AND-by-intersection plan.
#[derive(Debug)]
struct AndBranch {
    where_term_idx: usize,
    constraint: Constraint,
    index: Option<Arc<Index>>,
    constraint_refs: Vec<RangeConstraintRef>,
}

struct AndBranchSummary {
    where_term_idx: usize,
    table_col_pos: Option<usize>,
    index: Option<Arc<Index>>,
}

/// The parts of the multi-index planning of a table that do not depend on the
/// tables joined before it.
///
/// The join order search plans the access to a table once for each set of
/// tables that can come before it. It keeps one `MultiIndexTableWork` for each
/// table, so that it does these parts only once for each table.
#[derive(Default)]
pub(crate) struct MultiIndexTableWork<'a> {
    /// The AND terms that an intersection scan of the table can use.
    and_terms: OnceCell<Option<AndClauseDecomposition>>,
    /// The OR terms that a union scan of the table can use.
    or_terms: OnceCell<Vec<UnionTerm<'a>>>,
}

/// An OR term that a union scan of a table can use.
struct UnionTerm<'a> {
    where_term_idx: usize,
    /// The position of the table in `TableReferences::joined_tables()`.
    table_idx: usize,
    disjuncts: Vec<&'a ast::Expr>,
    /// For each disjunct, its branch-local terms and constraints, made the
    /// first time that the disjunct is planned.
    branches: Vec<OnceCell<UnionBranch>>,
}

/// The branch-local terms and constraints of one disjunct of a [UnionTerm].
/// `None` if they cannot be made, or if they give no seek.
type UnionBranch = Option<(Vec<WhereTerm>, TableConstraints)>;

/// Internal branch representation while evaluating a candidate multi-index plan.
struct MultiIdxBranch {
    index: Option<Arc<Index>>,
    access: MultiIdxBranchAccess,
    cost: Cost,
    estimated_rows: f64,
    union_prepost_filters: Option<UnionBranchPrePostFilters>,
}

enum MultiIdxBranchAccess {
    Seek {
        constraints: Vec<Constraint>,
        constraint_refs: Vec<RangeConstraintRef>,
    },
    InSeek {
        source: InSeekSource,
        constraint_idx: usize,
    },
}

/// Flattens nested OR expressions into a list of disjuncts, looking through
/// grouping parentheses at every level.
///
/// For example, `(a OR (b OR c)) OR d` becomes `[a, b, c, d]`.
fn flatten_or_expr(expr: &ast::Expr) -> Vec<&ast::Expr> {
    let expr = crate::translate::expr::unwrap_parens(expr).unwrap_or(expr);
    match expr {
        ast::Expr::Binary(lhs, ast::Operator::Or, rhs) => {
            let mut result = flatten_or_expr(lhs);
            result.extend(flatten_or_expr(rhs));
            result
        }
        _ => vec![expr],
    }
}

/// Flattens nested AND expressions into a list of conjuncts, looking through
/// grouping parentheses at every level.
///
/// For example, `((a AND b)) AND c` becomes `[a, b, c]`. A BETWEEN that the
/// planner has already rewritten into `x >= lo AND x <= hi` keeps the
/// parentheses it was written with, so `(x BETWEEN lo AND hi) AND y = 1`
/// arrives here as `(x >= lo AND x <= hi) AND y = 1`.
fn flatten_and_expr(expr: &ast::Expr) -> Vec<&ast::Expr> {
    let expr = crate::translate::expr::unwrap_parens(expr).unwrap_or(expr);
    match expr {
        ast::Expr::Binary(lhs, ast::Operator::And, rhs) => {
            let mut result = flatten_and_expr(lhs);
            result.extend(flatten_and_expr(rhs));
            result
        }
        _ => vec![expr],
    }
}

/// Estimate the cost of a multi-index union scan (OR-by-union optimization).
///
/// The cost model accounts for:
/// 1. Cost of each branch scan
/// 2. RowSet insert/test work needed to deduplicate rowids
/// 3. Table fetches after deduplication
/// 4. Overlap between branches, approximated from independent selectivities
fn estimate_multi_index_scan_cost(
    branch_costs: &[Cost],
    branch_rows: &[f64],
    base_row_count: RowCountEstimate,
    input_cardinality: f64,
    params: &CostModelParams,
) -> (Cost, f64) {
    let base_row_count = *base_row_count;
    // Total cost of all branch scans.
    let branch_scan_cost: f64 = branch_costs.iter().map(|c| c.0).sum();
    // Sum of branch row counts before RowSet deduplication.
    let total_rows_before_dedup: f64 = branch_rows.iter().sum();

    // Estimate overlap between branches. For independent predicates:
    //   P(A OR B) = 1 - (1 - P(A)) * (1 - P(B))
    let mut unique_row_ratio = 1.0f64;
    for rows in branch_rows.iter() {
        let branch_selectivity = (*rows / base_row_count).min(1.0);
        unique_row_ratio *= 1.0 - branch_selectivity;
    }
    let estimated_unique_rows = base_row_count * (1.0 - unique_row_ratio);

    // RowSet operations do an insert and membership test per candidate rowid.
    let rowset_ops_cost = total_rows_before_dedup * params.cpu_cost_per_row * 2.0;

    // Table fetch cost mirrors single-index lookup costing, assuming some
    // locality benefit from rowid-ordered access after RowSet deduplication.
    let table_pages = (base_row_count / params.rows_per_table_page).max(1.0);
    let selectivity = estimated_unique_rows / base_row_count.max(1.0);
    let table_fetch_cost = selectivity * table_pages;
    let total_cost = (branch_scan_cost + rowset_ops_cost + table_fetch_cost) * input_cardinality;

    (Cost(total_cost), estimated_unique_rows)
}

/// Estimate the cost of a multi-index intersection (AND-by-intersection).
///
/// The cost model accounts for:
/// 1. Cost of each branch scan
/// 2. RowSet test work while intersecting rowids
/// 3. Table fetches for the surviving rowids
/// 4. Final result size as the product of branch selectivities
fn estimate_multi_index_intersection_cost(
    branch_costs: &[Cost],
    branch_rows: &[f64],
    base_row_count: RowCountEstimate,
    input_cardinality: f64,
    params: &CostModelParams,
) -> (Cost, f64) {
    let base_row_count = *base_row_count;
    // Total cost of all branch scans.
    let branch_scan_cost: f64 = branch_costs.iter().map(|c| c.0).sum();

    // Estimate intersection result as the product of selectivities:
    //   P(A AND B) = P(A) * P(B)
    let mut intersection_selectivity = 1.0f64;
    for rows in branch_rows.iter() {
        let branch_selectivity = (*rows / base_row_count).min(1.0);
        intersection_selectivity *= branch_selectivity;
    }
    let estimated_intersection_rows = (base_row_count * intersection_selectivity).max(1.0);

    // First branch inserts rowids; later branches test against the RowSet.
    let first_branch_rows = branch_rows.first().copied().unwrap_or(0.0);
    let subsequent_branch_rows: f64 = branch_rows.iter().skip(1).sum();
    let rowset_ops_cost =
        (first_branch_rows + subsequent_branch_rows) * params.cpu_cost_per_row * 1.5;

    // Table fetch cost mirrors single-index lookup costing, assuming some
    // locality benefit from rowid-ordered access after intersection.
    let table_pages = (base_row_count / params.rows_per_table_page).max(1.0);
    let selectivity = estimated_intersection_rows / base_row_count.max(1.0);
    let table_fetch_cost = selectivity * table_pages;
    let total_cost = (branch_scan_cost + rowset_ops_cost + table_fetch_cost) * input_cardinality;

    (Cost(total_cost), estimated_intersection_rows)
}

/// Compute [`IndexInfo`] for a multi-index branch.
///
/// RowSet-building branches only need rowids from the scan, so an index can be
/// treated as covering even if it does not contain all later table columns.
fn index_info_for_branch(
    index: Option<&Index>,
    rhs_table: &JoinedTable,
    read_mode: BranchReadMode,
    rows_per_table_page: f64,
) -> Option<IndexInfo> {
    let rowid_only = matches!(read_mode, BranchReadMode::RowIdOnly);
    match index {
        Some(index) => Some(IndexInfo {
            unique: index.unique,
            covering: rowid_only || rhs_table.index_is_covering(index),
            column_count: index.columns.len(),
            rows_per_leaf_page: rows_per_leaf_page_for_index(
                index.columns.len(),
                rhs_table,
                rows_per_table_page,
            ),
        }),
        None => Some(IndexInfo {
            unique: true,
            covering: true,
            column_count: 1,
            rows_per_leaf_page: rows_per_table_page,
        }),
    }
}

fn in_seek_source_from_expr(
    expr: &ast::Expr,
    chosen: &ChosenInSeekCandidate,
) -> Option<InSeekSource> {
    match expr {
        ast::Expr::InList {
            rhs,
            lhs: _lhs,
            not: _not,
        } => Some(InSeekSource::LiteralList {
            values: rhs.iter().map(|e| *e.clone()).collect(),
            affinity: chosen.affinity,
        }),
        ast::Expr::SubqueryResult {
            query_type: ast::SubqueryType::In { cursor_id, .. },
            subquery_id: _subquery_id,
            lhs: _lhs,
            not_in: _not_in,
        } => Some(InSeekSource::Subquery {
            cursor_id: *cursor_id,
        }),
        _ => None,
    }
}

/// Residual output from [`MultiIndexSearch::partition_residual_multi_or_exprs`].
struct MultiOrResidualPrePostFilters {
    pre_filter_exprs: Vec<ast::Expr>,
    post_filter_exprs: Vec<ast::Expr>,
    /// Combined table mask for `post_filter_exprs`.
    post_mask: TableMask,
}

/// The inputs of the multi-index planning of one table, for one set of tables
/// joined before it.
pub(crate) struct MultiIndexSearch<'a, 'w> {
    /// The table that the multi-index scan reads.
    pub rhs_table: &'a JoinedTable,
    /// The tables joined before `rhs_table`.
    pub lhs_mask: &'a TableMask,
    pub where_clause: &'w [WhereTerm],
    pub table_references: &'a TableReferences,
    pub available_indexes: &'a AvailableIndexes,
    pub subqueries: &'a [NonFromClauseSubquery],
    pub schema: &'a Schema,
    pub analyze_stats: &'a AnalyzeStats,
    pub params: &'a CostModelParams,
    pub resolver: &'a Resolver<'a>,
    pub input_cardinality: f64,
    pub table_rows: TableRows,
    /// The parts of the planning that the join order search keeps for
    /// `rhs_table`, or `None` to do them again.
    pub work: Option<&'a MultiIndexTableWork<'w>>,
}

impl<'w> MultiIndexSearch<'_, 'w> {
    /// Build temporary `WhereTerm`s from branch-local expressions and extract the
    /// constraints for exactly one target table.
    ///
    /// This is narrower than `constraints_from_where_clause()`:
    /// - `exprs` are synthetic planner inputs, not the query's real top-level
    ///   `WHERE` terms.
    /// - The returned `WhereTerm`s are only suitable for branch-local planning
    ///   and constraint bookkeeping for `rhs_table`; they must not be reused
    ///   for global predicate consumption or join rewrites.
    ///
    /// FIXME: stop synthesizing `WhereTerm`s here just to reuse
    /// `table_constraints_from_where_clause()`. Branch-local planning should have a
    /// direct constraint-extraction path that does not fabricate top-level planner
    /// terms.
    fn get_table_local_constraints_for_branch(
        &self,
        exprs: &[ast::Expr],
        join_origin: Option<JoinOrigin>,
    ) -> crate::Result<(Vec<WhereTerm>, TableConstraints)> {
        let synthetic_where_terms = exprs
            .iter()
            .cloned()
            .map(|expr| WhereTerm {
                expr,
                origin: join_origin.map_or(WhereTermOrigin::Where, WhereTermOrigin::Join),
                consumed: false,
            })
            .collect::<Vec<_>>();
        let mut term_collations = vec![None; synthetic_where_terms.len()];
        let mut table_constraints = table_constraints_from_where_clause(
            self.rhs_table,
            &synthetic_where_terms,
            &mut term_collations,
            self.table_references,
            self.available_indexes,
            self.subqueries,
            self.schema,
            self.params,
            self.resolver,
        )?;
        // Branch-local constraints originate from synthetic `WhereTerm`s, so copy
        // out their constraining expressions while those temporary terms still
        // exist.
        for constraint in table_constraints.constraints.iter_mut() {
            if constraint.constraining_expr.is_some()
                || constraint.operator.as_ast_operator().is_none()
            {
                continue;
            }
            constraint.constraining_expr = Some(constraint.get_constraining_expr(
                &synthetic_where_terms,
                Some(self.table_references),
                None,
            ));
        }
        Ok((synthetic_where_terms, table_constraints))
    }

    fn choose_multi_index_branch_access(
        &self,
        table_constraints: &TableConstraints,
        branch_terms: &[WhereTerm],
        rhs_idx: usize,
    ) -> Result<Option<MultiIdxBranch>> {
        let Self {
            rhs_table,
            lhs_mask,
            table_rows,
            params,
            ..
        } = *self;
        let base_row_count = table_rows.rows;
        let analyze_stats = self.analyze_stats;
        turso_debug_assert!(branch_can_seek(table_constraints));
        let mut chosen = ChosenBtreeCandidate::table_scan(base_row_count);
        let chosen_seek = choose_best_btree_candidate(
            rhs_table,
            table_constraints,
            lhs_mask,
            rhs_idx,
            None,
            self.schema,
            self.available_indexes,
            analyze_stats,
            1.0,
            table_rows,
            params,
            self.resolver,
            &mut chosen,
        )?
        .then_some(&chosen);

        let mut best_branch = chosen_seek
            .filter(|chosen| !chosen.constraint_refs.is_empty())
            .map(|chosen| {
                let index_info = index_info_for_branch(
                    chosen.index.as_deref(),
                    rhs_table,
                    BranchReadMode::RowIdOnly,
                    params.rows_per_table_page,
                )
                .expect("multi-index branches always have costable access");
                let analyze_ctx = AnalyzeCtx {
                    rhs_table,
                    index: chosen.index.as_ref(),
                    stats: analyze_stats,
                };
                let branch_cost = estimate_seek_cost(
                    index_info,
                    &table_constraints.constraints,
                    &chosen.constraint_refs,
                    1.0,
                    base_row_count,
                    table_rows.btree_depth,
                    false,
                    params,
                    Some(&analyze_ctx),
                );
                MultiIdxBranch {
                    index: chosen.index.clone(),
                    access: MultiIdxBranchAccess::Seek {
                        constraints: table_constraints.constraints.clone(),
                        constraint_refs: chosen.constraint_refs.to_vec(),
                    },
                    cost: branch_cost,
                    estimated_rows: estimate_rows_per_seek(
                        index_info,
                        &table_constraints.constraints,
                        &chosen.constraint_refs,
                        base_row_count,
                        Some(&analyze_ctx),
                    ),
                    union_prepost_filters: None,
                }
            });

        let in_seek_threshold = best_branch
            .as_ref()
            .map(|branch| branch.cost)
            .unwrap_or(Cost(f64::INFINITY));
        if let Some(chosen_in_seek) = choose_best_in_seek_candidate(
            rhs_table,
            table_constraints,
            lhs_mask,
            branch_terms,
            self.table_references,
            1.0,
            table_rows,
            params,
            in_seek_threshold,
            BranchReadMode::RowIdOnly,
        )? {
            let Some(source) = in_seek_source_from_expr(
                &branch_terms[chosen_in_seek.constraint_idx].expr,
                &chosen_in_seek,
            ) else {
                return Ok(None);
            };
            best_branch = Some(MultiIdxBranch {
                index: chosen_in_seek.index,
                access: MultiIdxBranchAccess::InSeek {
                    source,
                    constraint_idx: chosen_in_seek.constraint_idx,
                },
                cost: chosen_in_seek.cost,
                estimated_rows: chosen_in_seek.estimated_rows_per_outer_row,
                union_prepost_filters: None,
            });
        }

        Ok(best_branch)
    }

    /// Classify unconsumed branch conjuncts into pre-filters (outer-table-only,
    /// evaluated before the index seek) and post-filters (evaluated after the seek).
    ///
    /// Returns `None` if any residual contains a subquery or has an unresolvable
    /// table mask—matching the old `residual_tables_mask` rejection.
    fn partition_residual_multi_or_exprs(
        &self,
        branch_terms: &[WhereTerm],
        access: &MultiIdxBranchAccess,
        index: Option<&Index>,
    ) -> Result<Option<MultiOrResidualPrePostFilters>> {
        let mut consumed = vec![false; branch_terms.len()];
        match access {
            MultiIdxBranchAccess::Seek {
                constraints,
                constraint_refs,
            } => {
                for cref in constraint_refs.iter() {
                    for idx in [
                        cref.eq.as_ref().map(|e| e.constraint_pos),
                        cref.lower_bound,
                        cref.upper_bound,
                    ]
                    .into_iter()
                    .flatten()
                    {
                        consumed[constraints[idx].where_clause_pos.0] = true;
                    }
                }
            }
            MultiIdxBranchAccess::InSeek { constraint_idx, .. } => consumed[*constraint_idx] = true,
        }
        if let Some(index) = index {
            if index.where_clause.is_some() {
                let Some(predicate_terms) =
                    partial_index_predicate_terms(index, self.rhs_table, branch_terms)
                else {
                    return Ok(None);
                };
                for idx in predicate_terms {
                    consumed[idx] = true;
                }
            }
        }

        let mut pre_filter_exprs = Vec::new();
        let mut post_filter_exprs = Vec::new();
        let mut post_mask = TableMask::default();

        for (idx, term) in branch_terms.iter().enumerate() {
            if consumed[idx] {
                continue;
            }
            let expr = &term.expr;
            if expr_references_any_subquery(expr) {
                return Ok(None);
            }
            let mask = table_mask_from_expr(expr, self.table_references, self.subqueries)?;
            if self.lhs_mask.contains_all_set_bits_of(&mask) {
                pre_filter_exprs.push(expr.clone());
            } else {
                post_mask.union_with(&mask)?;
                post_filter_exprs.push(expr.clone());
            }
        }

        Ok(Some(MultiOrResidualPrePostFilters {
            pre_filter_exprs,
            post_filter_exprs,
            post_mask,
        }))
    }

    /// Estimate selectivity for a residual predicate that remains after a branch
    /// seek is chosen.
    ///
    /// We keep this intentionally heuristic: recurse through boolean structure and,
    /// for leaf predicates, reuse normal constraint selectivity analysis when the
    /// expression can be recognized as a single-table constraint.
    fn estimate_residual_expr_selectivity(&self, expr: &ast::Expr) -> f64 {
        let params = self.params;
        let Ok(expr) = crate::translate::expr::unwrap_parens(expr) else {
            return params.sel_other;
        };

        match expr {
            ast::Expr::Binary(lhs, ast::Operator::And, rhs) => {
                self.estimate_residual_expr_selectivity(lhs)
                    * self.estimate_residual_expr_selectivity(rhs)
            }
            ast::Expr::Binary(lhs, ast::Operator::Or, rhs) => {
                let lhs_selectivity = self.estimate_residual_expr_selectivity(lhs);
                let rhs_selectivity = self.estimate_residual_expr_selectivity(rhs);
                1.0 - (1.0 - lhs_selectivity) * (1.0 - rhs_selectivity)
            }
            ast::Expr::Unary(ast::UnaryOperator::Not, inner) => {
                1.0 - self.estimate_residual_expr_selectivity(inner)
            }
            _ => {
                let Ok((_, table_constraints)) =
                    self.get_table_local_constraints_for_branch(&[expr.clone()], None)
                else {
                    return params.sel_other;
                };

                table_constraints
                    .constraints
                    .iter()
                    .filter(|constraint| constraint.where_clause_pos.0 == 0)
                    .map(|constraint| constraint.selectivity)
                    // A single residual expression can sometimes yield multiple
                    // derived constraints (for example, self-comparisons). Use the
                    // strongest single estimate instead of multiplying duplicates.
                    .reduce(f64::min)
                    .unwrap_or(params.sel_other)
            }
        }
        .clamp(0.0, 1.0)
    }

    fn estimate_multi_or_residual_selectivity(&self, residual_exprs: &[ast::Expr]) -> f64 {
        residual_exprs
            .iter()
            .map(|expr| self.estimate_residual_expr_selectivity(expr))
            .product::<f64>()
            .clamp(0.0, 1.0)
    }

    /// Evaluate a fully decomposed multi-index plan and return it if it beats the
    /// current best non-multi-index access cost.
    fn evaluate_multi_index_branches(
        &self,
        branches: Vec<MultiIdxBranch>,
        set_op: SetOperation,
        where_term_idx: usize,
        best_cost: Cost,
    ) -> Result<Option<AccessMethod>> {
        let params = self.params;
        let mut branch_costs = Vec::with_capacity(branches.len());
        let mut branch_rows = Vec::with_capacity(branches.len());
        let mut branch_params = Vec::with_capacity(branches.len());

        for branch in branches {
            let where_cost = branch
                .union_prepost_filters
                .as_ref()
                .map(|filters| {
                    let pre_steps: usize =
                        filters.pre_filter_exprs.iter().map(where_expr_steps).sum();
                    let post_steps: usize =
                        filters.post_filter_exprs.iter().map(where_expr_steps).sum();
                    Cost(
                        (pre_steps as f64 + branch.estimated_rows * post_steps as f64)
                            * params.cpu_cost_per_where_step,
                    )
                })
                .unwrap_or(Cost(0.0));
            let post_filter_exprs = branch
                .union_prepost_filters
                .as_ref()
                .map(|r| &r.post_filter_exprs);
            let selectivity = if let Some(post_filter_exprs) = post_filter_exprs {
                self.estimate_multi_or_residual_selectivity(post_filter_exprs)
            } else {
                1.0
            };
            let estimated_rows = branch.estimated_rows * selectivity;

            let params_for_branch = MultiIndexBranchParams {
                index: branch.index.clone(),
                access: match branch.access {
                    MultiIdxBranchAccess::Seek {
                        constraints,
                        constraint_refs,
                    } => MultiIndexBranchAccessParams::Seek {
                        constraints,
                        constraint_refs,
                    },
                    MultiIdxBranchAccess::InSeek { source, .. } => {
                        MultiIndexBranchAccessParams::InSeek { source }
                    }
                },
                estimated_rows,
                residuals: branch.union_prepost_filters,
            };

            branch_costs.push(branch.cost + where_cost);
            branch_rows.push(params_for_branch.estimated_rows);
            branch_params.push(params_for_branch);
        }

        let (multi_index_cost, estimated_rows) = match &set_op {
            SetOperation::Union => estimate_multi_index_scan_cost(
                &branch_costs,
                &branch_rows,
                self.table_rows.rows,
                self.input_cardinality,
                params,
            ),
            SetOperation::Intersection { .. } => estimate_multi_index_intersection_cost(
                &branch_costs,
                &branch_rows,
                self.table_rows.rows,
                self.input_cardinality,
                params,
            ),
        };

        if multi_index_cost < best_cost {
            let mut consumed_where_terms: BitSet<usize> = BitSet::default();
            consumed_where_terms.set(where_term_idx)?;
            if let SetOperation::Intersection {
                additional_consumed_terms,
            } = &set_op
            {
                for term_idx in additional_consumed_terms.iter() {
                    consumed_where_terms.set(term_idx)?;
                }
            }
            for branch in &branch_params {
                if let MultiIndexBranchAccessParams::Seek { constraints, .. } = &branch.access {
                    for constraint in constraints {
                        let where_term_idx = constraint.where_clause_pos.0;
                        consumed_where_terms.set(where_term_idx)?;
                    }
                }
            }
            Ok(Some(AccessMethod {
                cost: multi_index_cost,
                estimated_rows_per_outer_row: estimated_rows,
                consumed_where_terms,
                params: AccessMethodParams::MultiIndexScan {
                    branches: branch_params,
                    where_term_idx,
                    set_op,
                },
            }))
        } else {
            Ok(None)
        }
    }

    /// Whether a multi-index scan on `rhs_table` may be driven by `term`.
    ///
    /// The scan *is* the term's evaluation: rows failing it are never visited, and
    /// the term is marked consumed so nothing checks it again. For a table that an
    /// outer join can null-extend (the right table of a LEFT/FULL JOIN, or any table
    /// on the left side of a RIGHT/FULL JOIN) that only holds for the join's
    /// own ON clause, which defines what counts as a match. Any other term must
    /// also reject the null-extended row the join emits when nothing matched, and
    /// that row is produced by jumping straight past the scan — so consuming such
    /// a term silently drops it.
    fn multi_index_can_consume_term(&self, term: &WhereTerm) -> bool {
        let table_id = self.rhs_table.internal_id;
        !self.table_references.outer_join_may_null_extend(table_id)
            || term
                .origin
                .join_origin()
                .is_some_and(|origin| origin.right_table() == table_id)
    }

    /// Analyze top-level AND terms to determine whether they can be executed as an
    /// AND-by-intersection plan.
    ///
    /// Returns `Some(...)` only when:
    /// 1. Multiple terms constrain the same table
    /// 2. Each term is individually indexable
    /// 3. No single composite index already covers multiple terms more directly
    /// 4. At least two distinct indexes participate in the final branch set
    fn analyze_and_terms_for_multi_index(&self) -> Option<AndClauseDecomposition> {
        let Self {
            rhs_table: table_reference,
            where_clause,
            table_references,
            subqueries,
            resolver,
            ..
        } = *self;
        let table_id = table_reference.internal_id;
        let indexes = self
            .available_indexes
            .indexes_for_table(table_reference.internal_id);
        let rowid_alias_column = table_reference
            .columns()
            .iter()
            .position(|c| c.is_rowid_alias());

        // Collect AND terms that:
        // 1. Reference this table
        // 2. Are simple binary comparisons
        // 3. Can use an index
        // 4. Are not already consumed
        // 5. Are local constraints rather than cross-table join conditions
        let mut candidate_branches: Vec<AndBranchSummary> = Vec::new();

        for (where_term_idx, term) in where_clause.iter().enumerate() {
            if term.consumed || matches!(&term.expr, ast::Expr::Binary(_, ast::Operator::Or, _)) {
                continue;
            }
            if !self.multi_index_can_consume_term(term) {
                continue;
            }

            let Some(summary) = summarize_binary_term_for_index(
                &term.expr,
                table_id,
                table_reference,
                where_clause,
                indexes,
                rowid_alias_column,
                table_references,
                subqueries,
                resolver,
            ) else {
                continue;
            };

            candidate_branches.push(AndBranchSummary {
                where_term_idx,
                table_col_pos: summary.table_col_pos,
                index: summary.best_index,
            });
        }

        if candidate_branches.len() < 2 {
            return None;
        }

        // If a composite index already covers multiple constrained columns, prefer
        // that single lookup path over intersection.
        if let Some(indexes) = indexes {
            for index in indexes.iter().filter(|idx| idx.index_method.is_none()) {
                // An unproven partial index cannot be the single-index alternative
                // that suppresses intersection planning.
                if index.where_clause.is_some()
                    && partial_index_predicate_terms(index, table_reference, where_clause).is_none()
                {
                    continue;
                }
                let mut columns_covered = 0;
                for (i, branch) in candidate_branches.iter().enumerate() {
                    let col_pos = branch.table_col_pos;
                    if let Some(col_pos) = col_pos {
                        if let Some(idx_pos) = index.column_table_pos_to_index_pos(col_pos) {
                            if idx_pos < index.columns.len() {
                                let earlier_covered = candidate_branches[..i]
                                    .iter()
                                    .filter_map(|candidate| candidate.table_col_pos)
                                    .any(|c| {
                                        index
                                            .column_table_pos_to_index_pos(c)
                                            .is_some_and(|p| p < idx_pos)
                                    });
                                if idx_pos == 0 || earlier_covered {
                                    columns_covered += 1;
                                }
                            }
                        }
                    }
                }
                if columns_covered >= 2 {
                    return None;
                }
            }
        }

        // Keep only branches that use distinct named indexes. Rowid (`None`) may
        // still appear more than once because it is not tied to a named index.
        let mut selected_branches: Vec<AndBranchSummary> = Vec::new();
        let mut seen_indexes: Vec<*const Index> = Vec::new();
        for branch in candidate_branches {
            if let Some(index) = branch.index.as_ref() {
                let index_ptr = Arc::as_ptr(index);
                if seen_indexes.contains(&index_ptr) {
                    continue;
                }
                seen_indexes.push(index_ptr);
            }
            selected_branches.push(branch);
        }

        if selected_branches.len() < 2 {
            return None;
        }

        let unique_branches = selected_branches
            .into_iter()
            .map(|branch| {
                let analyzed = analyze_binary_term_for_index(
                    &where_clause[branch.where_term_idx].expr,
                    branch.where_term_idx,
                    table_id,
                    table_reference,
                    where_clause,
                    indexes,
                    rowid_alias_column,
                    table_references,
                    subqueries,
                    self.schema,
                    self.params,
                    resolver,
                )
                .expect("multi-index prepass accepted a term that full analysis rejected");

                turso_assert_eq!(analyzed.constraint.table_col_pos, branch.table_col_pos);

                AndBranch {
                    where_term_idx: branch.where_term_idx,
                    constraint: analyzed.constraint,
                    index: analyzed.best_index,
                    constraint_refs: analyzed.constraint_refs,
                }
            })
            .collect::<Vec<_>>();

        Some(AndClauseDecomposition {
            term_indices: unique_branches.iter().map(|b| b.where_term_idx).collect(),
            branches: unique_branches,
        })
    }

    /// Analyze OR clauses for OR-by-union optimization.
    ///
    /// Returns a `MultiIndexScan` access method when every disjunct can be planned
    /// as an individual lookup branch and the combined cost beats `best_cost`, the
    /// cost of the best non-multi-index alternative.
    pub fn consider_multi_index_union(&self, best_cost: Cost) -> Result<Option<AccessMethod>> {
        let Self {
            lhs_mask,
            where_clause,
            ..
        } = *self;
        let computed_or_terms;
        let or_terms = match self.work {
            Some(work) => work.or_terms.get_or_init(|| self.union_terms()),
            None => {
                computed_or_terms = self.union_terms();
                &computed_or_terms
            }
        };
        for or_term in or_terms {
            // The branch of a disjunct does not depend on the tables before this
            // table. A disjunct without a branch makes the term unusable for each
            // set of these tables, so the term is not planned again.
            if or_term
                .branches
                .iter()
                .any(|branch| matches!(branch.get(), Some(None)))
            {
                continue;
            }
            let term = &where_clause[or_term.where_term_idx];
            let rhs_idx = or_term.table_idx;
            let mut allowed_mask = lhs_mask.try_clone()?;
            allowed_mask.set(rhs_idx)?;

            // Each disjunct is replanned with branch-local `TableConstraints`, so
            // compound conjuncts can reuse the same compound-seek analysis as
            // ordinary btree access.
            let branches = or_term
                .disjuncts
                .iter()
                .zip(&or_term.branches)
                .map(|(disjunct_expr, branch)| {
                    let branch = branch.get_or_init(|| {
                        self.union_branch_constraints(disjunct_expr, term)
                            .filter(|(_, table_constraints)| branch_can_seek(table_constraints))
                    });
                    let Some((synthetic_where_terms, table_constraints)) = branch else {
                        return Ok(None);
                    };
                    let Some(mut chosen) = self.choose_multi_index_branch_access(
                        table_constraints,
                        synthetic_where_terms,
                        rhs_idx,
                    )?
                    else {
                        return Ok(None);
                    };
                    // Partition residuals in a single pass: pre-filters reference
                    // only outer (lhs) tables and can short-circuit the branch
                    // before the index seek; post-filters reference the target
                    // table and are evaluated after the seek.
                    let Some(partitioned_pre_post) = self.partition_residual_multi_or_exprs(
                        synthetic_where_terms,
                        &chosen.access,
                        chosen.index.as_deref(),
                    )?
                    else {
                        return Ok(None);
                    };
                    if !allowed_mask.contains_all_set_bits_of(&partitioned_pre_post.post_mask) {
                        return Ok(None);
                    }
                    chosen.union_prepost_filters = Some(UnionBranchPrePostFilters {
                        requires_table_cursor: partitioned_pre_post.post_mask.get(rhs_idx),
                        pre_filter_exprs: partitioned_pre_post.pre_filter_exprs,
                        post_filter_exprs: partitioned_pre_post.post_filter_exprs,
                    });
                    Ok(Some(chosen))
                })
                .collect::<Result<_>>()?;

            let Some(branches) = branches else {
                continue;
            };

            if let Some(access_method) = self.evaluate_multi_index_branches(
                branches,
                SetOperation::Union,
                or_term.where_term_idx,
                best_cost,
            )? {
                return Ok(Some(access_method));
            }
        }

        Ok(None)
    }

    /// Find the OR terms of `where_clause` that a union scan of `rhs_table` can use.
    fn union_terms(&self) -> Vec<UnionTerm<'w>> {
        let rhs_table = self.rhs_table;
        let Some(table_idx) = self
            .table_references
            .joined_tables()
            .iter()
            .position(|t| t.internal_id == rhs_table.internal_id)
        else {
            return Vec::new();
        };
        let mut or_terms = Vec::new();
        for (where_term_idx, term) in self.where_clause.iter().enumerate() {
            if term.consumed {
                continue;
            }
            let ast::Expr::Binary(_, ast::Operator::Or, _) = &term.expr else {
                continue;
            };
            if !self.multi_index_can_consume_term(term) {
                continue;
            }

            let disjuncts = flatten_or_expr(&term.expr);
            if disjuncts.len() < 2 {
                continue;
            }
            or_terms.push(UnionTerm {
                where_term_idx,
                table_idx,
                branches: disjuncts.iter().map(|_| OnceCell::new()).collect(),
                disjuncts,
            });
        }
        or_terms
    }

    /// Make the branch-local terms and constraints of one disjunct of the OR term
    /// `term`. Return `None` if the disjunct cannot be planned as a branch.
    fn union_branch_constraints(
        &self,
        disjunct_expr: &ast::Expr,
        term: &WhereTerm,
    ) -> Option<(Vec<WhereTerm>, TableConstraints)> {
        let disjunct_expr = crate::translate::expr::unwrap_parens(disjunct_expr).ok()?;
        let conjuncts = flatten_and_expr(disjunct_expr)
            .into_iter()
            .cloned()
            .collect::<Vec<_>>();
        self.get_table_local_constraints_for_branch(&conjuncts, term.origin.join_origin())
            .ok()
    }

    /// Analyze top-level AND terms for AND-by-intersection optimization.
    ///
    /// This is more restrictive than OR-by-union because every branch must be a
    /// local term on the current table, and the final plan only survives if it
    /// beats `best_cost`, the cost of the best ordinary access path.
    pub fn consider_multi_index_intersection(
        &self,
        best_cost: Cost,
    ) -> Result<Option<AccessMethod>> {
        let Self {
            rhs_table,
            lhs_mask,
            table_rows,
            params,
            ..
        } = *self;
        let base_row_count = table_rows.rows;
        let analyze_stats = self.analyze_stats;
        let analyze = || self.analyze_and_terms_for_multi_index();
        let computed_decomposition;
        let decomposition = match self.work {
            Some(work) => work.and_terms.get_or_init(analyze),
            None => {
                computed_decomposition = analyze();
                &computed_decomposition
            }
        };
        let Some(decomposition) = decomposition else {
            return Ok(None);
        };

        if decomposition.branches.len() < 2 {
            return Ok(None);
        }

        let all_usable = decomposition
            .branches
            .iter()
            .all(|b| lhs_mask.contains_all_set_bits_of(&b.constraint.lhs_mask));
        if !all_usable {
            return Ok(None);
        }

        let branches: Vec<_> = decomposition
            .branches
            .iter()
            .map(|b| {
                let constraints = vec![b.constraint.clone()];
                let index_info = index_info_for_branch(
                    b.index.as_deref(),
                    rhs_table,
                    BranchReadMode::RowIdOnly,
                    params.rows_per_table_page,
                )
                .expect("intersection branches always have costable access");
                let analyze_ctx = AnalyzeCtx {
                    rhs_table,
                    index: b.index.as_ref(),
                    stats: analyze_stats,
                };
                MultiIdxBranch {
                    index: b.index.clone(),
                    access: MultiIdxBranchAccess::Seek {
                        constraints: constraints.clone(),
                        constraint_refs: b.constraint_refs.clone(),
                    },
                    cost: estimate_seek_cost(
                        index_info,
                        &constraints,
                        &b.constraint_refs,
                        1.0,
                        base_row_count,
                        table_rows.btree_depth,
                        false,
                        params,
                        Some(&analyze_ctx),
                    ),
                    estimated_rows: estimate_rows_per_seek(
                        index_info,
                        &constraints,
                        &b.constraint_refs,
                        base_row_count,
                        Some(&analyze_ctx),
                    ),
                    union_prepost_filters: None,
                }
            })
            .collect();

        let where_term_idx = decomposition.term_indices[0];
        let additional_consumed_terms: BitSet = decomposition
            .term_indices
            .iter()
            .skip(1)
            .copied()
            .try_collect()?;

        self.evaluate_multi_index_branches(
            branches,
            SetOperation::Intersection {
                additional_consumed_terms,
            },
            where_term_idx,
            best_cost,
        )
    }
}

/// Whether `table_constraints` can drive a branch. A branch needs an index
/// seek or an IN seek. Without a constraint that an index can use, and without
/// an IN constraint, it has neither.
fn branch_can_seek(table_constraints: &TableConstraints) -> bool {
    table_constraints
        .candidates
        .iter()
        .any(|candidate| !candidate.refs.is_empty())
        || has_in_seek_constraint(table_constraints)
}

#[cfg(test)]
mod tests {
    use super::{AnalyzeStats, MultiIndexBranchParams, MultiIndexSearch};
    use crate::alloc::TursoIteratorExt;
    use crate::alloc::TursoSliceExt;
    use crate::ast::{self, Expr, Operator, TableInternalId};
    use crate::namespace::NamespaceRef;
    use crate::schema::ident::Ident;
    use crate::translate::emitter::Resolver;
    use crate::{
        schema::{
            BTreeCharacteristics, BTreeTable, ColDef, ColDefFlags, Column, Index, IndexColumn,
            Schema, Table, Type,
        },
        translate::{
            optimizer::{
                access_method::AccessMethodParams,
                cost::{Cost, RowCountEstimate, TableRows},
                cost_params::DEFAULT_PARAMS,
                AvailableIndexes,
            },
            plan::{
                ColumnUsedMask, JoinInfo, JoinType, JoinedTable, Operation, TableReferences,
                WhereTerm, WhereTermOrigin,
            },
            planner::TableMask,
        },
        vdbe::builder::TableRefIdCounter,
        MAIN_DB_ID,
    };
    use std::{collections::VecDeque, sync::Arc};

    struct TestColumn {
        name: String,
        ty: Type,
        is_rowid_alias: bool,
    }

    fn empty_schema() -> Schema {
        Schema::default()
    }

    fn create_column(c: &TestColumn) -> Column {
        Column::new(
            Some(c.name.clone()),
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

    fn create_column_of_type(name: &str, ty: Type) -> Column {
        create_column(&TestColumn {
            name: name.to_string(),
            ty,
            is_rowid_alias: false,
        })
    }

    fn create_btree_table(name: &str, columns: Vec<Column>) -> Arc<BTreeTable> {
        Arc::new(BTreeTable::new(
            1,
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

    fn create_table_reference(
        table: Arc<BTreeTable>,
        join_info: Option<JoinInfo>,
        internal_id: TableInternalId,
    ) -> JoinedTable {
        let name = table.name.to_ascii_lowercase();
        let table = Table::BTree(table);
        JoinedTable {
            op: Operation::default_scan_for(&table),
            unmatched_right_rows_plan: None,
            table,
            identifier: name,
            has_alias: false,
            internal_id,
            join_info,
            col_used_mask: ColumnUsedMask::default(),
            column_use_counts: Vec::new(),
            expression_index_usages: Vec::new(),
            namespace: NamespaceRef::root_of(MAIN_DB_ID),
            plan_estimate: None,
            row_filter: None,
            indexed: None,
        }
    }

    fn create_column_expr(table: TableInternalId, column: usize, is_rowid_alias: bool) -> Expr {
        Expr::Column {
            database: None,
            table,
            column,
            is_rowid_alias,
        }
    }

    fn create_numeric_literal(value: &str) -> Expr {
        Expr::Literal(ast::Literal::Numeric(value.to_string()))
    }

    fn create_string_literal(value: &str) -> Expr {
        Expr::Literal(ast::Literal::String(value.to_string()))
    }

    fn assert_is_multi_index(
        access_method: &crate::translate::optimizer::access_method::AccessMethod,
    ) -> &Vec<MultiIndexBranchParams> {
        let AccessMethodParams::MultiIndexScan { branches, .. } = &access_method.params else {
            panic!("expected multi-index scan access method");
        };
        branches
    }

    #[test]
    fn test_multi_index_union_rejects_residuals_on_future_tables() {
        let link = create_btree_table(
            "link",
            vec![
                create_column_of_type("src", Type::Integer),
                create_column_of_type("dst", Type::Integer),
            ],
        );
        let item = create_btree_table(
            "item",
            vec![
                create_column_of_type("id", Type::Integer),
                create_column_of_type("kind", Type::Text),
            ],
        );
        let meta = create_btree_table(
            "meta",
            vec![
                create_column_of_type("id", Type::Integer),
                create_column_of_type("kind", Type::Text),
            ],
        );

        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = vec![
            create_table_reference(link, None, table_id_counter.next()),
            create_table_reference(
                item,
                Some(JoinInfo {
                    join_type: JoinType::Inner,
                    using: vec![],
                    no_reorder: false,
                    lateral: false,
                }),
                table_id_counter.next(),
            ),
            create_table_reference(
                meta,
                Some(JoinInfo {
                    join_type: JoinType::Inner,
                    using: vec![],
                    no_reorder: false,
                    lateral: false,
                }),
                table_id_counter.next(),
            ),
        ];

        const LINK: usize = 0;
        const ITEM: usize = 1;
        const META: usize = 2;

        let mut available_indexes = AvailableIndexes::default();
        available_indexes.insert_for_table_name(
            &joined_tables,
            "item",
            VecDeque::from([Arc::new(Index {
                name: Ident::new("idx_item_id".to_string()),
                table_name: "item".to_string(),
                where_clause: None,
                prefilter: None,
                columns: IndexColumn::new_many(vec!["id"]),
                unique: false,
                ephemeral: false,
                root_page: 2,
                has_rowid: true,
                index_method: None,
                on_conflict: None,
                constraint_name: None,
                bound: None,
            })]),
        );

        let lhs_link_src = Expr::Binary(
            Box::new(create_column_expr(
                joined_tables[LINK].internal_id,
                0,
                false,
            )),
            Operator::Equals,
            Box::new(create_numeric_literal("1")),
        );
        let lhs_link_dst_item_id = Expr::Binary(
            Box::new(create_column_expr(
                joined_tables[LINK].internal_id,
                1,
                false,
            )),
            Operator::Equals,
            Box::new(create_column_expr(
                joined_tables[ITEM].internal_id,
                0,
                false,
            )),
        );
        let rhs_link_dst = Expr::Binary(
            Box::new(create_column_expr(
                joined_tables[LINK].internal_id,
                1,
                false,
            )),
            Operator::Equals,
            Box::new(create_numeric_literal("1")),
        );
        let rhs_link_src_item_id = Expr::Binary(
            Box::new(create_column_expr(
                joined_tables[LINK].internal_id,
                0,
                false,
            )),
            Operator::Equals,
            Box::new(create_column_expr(
                joined_tables[ITEM].internal_id,
                0,
                false,
            )),
        );
        let future_meta_kind = Expr::Binary(
            Box::new(create_column_expr(
                joined_tables[META].internal_id,
                1,
                false,
            )),
            Operator::Equals,
            Box::new(create_string_literal("entity")),
        );

        let left_disjunct = Expr::Binary(
            Box::new(Expr::Binary(
                Box::new(lhs_link_src),
                Operator::And,
                Box::new(lhs_link_dst_item_id),
            )),
            Operator::And,
            Box::new(future_meta_kind.clone()),
        );
        let right_disjunct = Expr::Binary(
            Box::new(Expr::Binary(
                Box::new(rhs_link_dst),
                Operator::And,
                Box::new(rhs_link_src_item_id),
            )),
            Operator::And,
            Box::new(future_meta_kind),
        );
        let where_clause = vec![WhereTerm {
            expr: Expr::Binary(
                Box::new(left_disjunct),
                Operator::Or,
                Box::new(right_disjunct),
            ),
            origin: WhereTermOrigin::Where,
            consumed: false,
        }];

        let table_references = TableReferences::new(joined_tables, vec![]);
        let base_row_count = RowCountEstimate::hardcoded_fallback(&DEFAULT_PARAMS);
        let lhs_mask: TableMask = [LINK].into_iter().try_collect().unwrap();

        let access_method = MultiIndexSearch {
            rhs_table: &table_references.joined_tables()[ITEM],
            lhs_mask: &lhs_mask,
            where_clause: &where_clause,
            table_references: &table_references,
            available_indexes: &available_indexes,
            subqueries: &[],
            schema: &empty_schema(),
            analyze_stats: &AnalyzeStats::default(),
            params: &DEFAULT_PARAMS,
            resolver: &Resolver::empty_for_tests(),
            input_cardinality: 1.0,
            table_rows: TableRows::new(base_row_count, &DEFAULT_PARAMS),
            work: None,
        }
        .consider_multi_index_union(Cost(f64::INFINITY))
        .unwrap();

        assert!(
            access_method.is_none(),
            "future-table residuals must not produce a multi-index OR access method"
        );
    }

    #[test]
    fn test_multi_index_intersection_supports_rowid_and_secondary_index_branches() {
        let item = create_btree_table(
            "item",
            vec![
                create_column(&TestColumn {
                    name: "id".to_string(),
                    ty: Type::Integer,
                    is_rowid_alias: true,
                }),
                create_column_of_type("a", Type::Integer),
            ],
        );

        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = vec![create_table_reference(item, None, table_id_counter.next())];
        let item_id = joined_tables[0].internal_id;

        let mut available_indexes = AvailableIndexes::default();
        available_indexes.insert_for_table_name(
            &joined_tables,
            "item",
            VecDeque::from([Arc::new(Index {
                name: Ident::new("idx_item_a".to_string()),
                table_name: "item".to_string(),
                where_clause: None,
                prefilter: None,
                columns: crate::alloc::vec![IndexColumn::new(
                    "a",
                    1,
                    crate::translate::collate::CollationSeq::BINARY
                )],
                unique: false,
                ephemeral: false,
                root_page: 2,
                has_rowid: true,
                index_method: None,
                on_conflict: None,
                constraint_name: None,
                bound: None,
            })]),
        );

        let where_clause = vec![
            WhereTerm {
                expr: Expr::Binary(
                    Box::new(create_column_expr(item_id, 0, true)),
                    Operator::Greater,
                    Box::new(create_numeric_literal("10")),
                ),
                origin: WhereTermOrigin::Where,
                consumed: false,
            },
            WhereTerm {
                expr: Expr::Binary(
                    Box::new(create_column_expr(item_id, 1, false)),
                    Operator::Equals,
                    Box::new(create_numeric_literal("7")),
                ),
                origin: WhereTermOrigin::Where,
                consumed: false,
            },
        ];

        let table_references = TableReferences::new(joined_tables, vec![]);
        let base_row_count = RowCountEstimate::hardcoded_fallback(&DEFAULT_PARAMS);

        let access_method = MultiIndexSearch {
            rhs_table: &table_references.joined_tables()[0],
            lhs_mask: &TableMask::default(),
            where_clause: &where_clause,
            table_references: &table_references,
            available_indexes: &available_indexes,
            subqueries: &[],
            schema: &empty_schema(),
            analyze_stats: &AnalyzeStats::default(),
            params: &DEFAULT_PARAMS,
            resolver: &Resolver::empty_for_tests(),
            input_cardinality: 1.0,
            table_rows: TableRows::new(base_row_count, &DEFAULT_PARAMS),
            work: None,
        }
        .consider_multi_index_intersection(Cost(f64::INFINITY))
        .unwrap()
        .expect("rowid and secondary-index terms should be eligible for intersection");

        let branches = assert_is_multi_index(&access_method);
        assert_eq!(branches.len(), 2);
        assert!(
            branches.iter().any(|branch| branch.index.is_none()),
            "expected one rowid branch"
        );
        assert!(
            branches
                .iter()
                .any(|branch| branch.index.as_ref().map(|idx| idx.name.as_str())
                    == Some("idx_item_a")),
            "expected one secondary-index branch"
        );
    }

    #[test]
    fn test_multi_index_union_branch_reuses_compound_seek_analysis() {
        let link = create_btree_table(
            "link",
            vec![
                create_column_of_type("src", Type::Integer),
                create_column_of_type("dst", Type::Integer),
            ],
        );
        let item = create_btree_table(
            "item",
            vec![
                create_column_of_type("id", Type::Integer),
                create_column_of_type("kind", Type::Integer),
            ],
        );

        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = vec![
            create_table_reference(link, None, table_id_counter.next()),
            create_table_reference(
                item,
                Some(JoinInfo {
                    join_type: JoinType::Inner,
                    using: vec![],
                    no_reorder: false,
                    lateral: false,
                }),
                table_id_counter.next(),
            ),
        ];

        const LINK: usize = 0;
        const ITEM: usize = 1;

        let mut available_indexes = AvailableIndexes::default();
        available_indexes.insert_for_table_name(
            &joined_tables,
            "item",
            VecDeque::from([Arc::new(Index {
                name: Ident::new("idx_item_id_kind".to_string()),
                table_name: "item".to_string(),
                where_clause: None,
                prefilter: None,
                columns: IndexColumn::new_many(vec!["id", "kind"]),
                unique: false,
                ephemeral: false,
                root_page: 2,
                has_rowid: true,
                index_method: None,
                on_conflict: None,
                constraint_name: None,
                bound: None,
            })]),
        );

        let left_disjunct = Expr::Binary(
            Box::new(Expr::Binary(
                Box::new(Expr::Binary(
                    Box::new(create_column_expr(
                        joined_tables[LINK].internal_id,
                        0,
                        false,
                    )),
                    Operator::Equals,
                    Box::new(create_numeric_literal("1")),
                )),
                Operator::And,
                Box::new(Expr::Binary(
                    Box::new(create_column_expr(
                        joined_tables[ITEM].internal_id,
                        0,
                        false,
                    )),
                    Operator::Equals,
                    Box::new(create_column_expr(
                        joined_tables[LINK].internal_id,
                        1,
                        false,
                    )),
                )),
            )),
            Operator::And,
            Box::new(Expr::Binary(
                Box::new(create_column_expr(
                    joined_tables[ITEM].internal_id,
                    1,
                    false,
                )),
                Operator::Equals,
                Box::new(create_numeric_literal("7")),
            )),
        );
        let right_disjunct = Expr::Binary(
            Box::new(Expr::Binary(
                Box::new(Expr::Binary(
                    Box::new(create_column_expr(
                        joined_tables[LINK].internal_id,
                        1,
                        false,
                    )),
                    Operator::Equals,
                    Box::new(create_numeric_literal("1")),
                )),
                Operator::And,
                Box::new(Expr::Binary(
                    Box::new(create_column_expr(
                        joined_tables[ITEM].internal_id,
                        0,
                        false,
                    )),
                    Operator::Equals,
                    Box::new(create_column_expr(
                        joined_tables[LINK].internal_id,
                        0,
                        false,
                    )),
                )),
            )),
            Operator::And,
            Box::new(Expr::Binary(
                Box::new(create_column_expr(
                    joined_tables[ITEM].internal_id,
                    1,
                    false,
                )),
                Operator::Equals,
                Box::new(create_numeric_literal("7")),
            )),
        );

        let where_clause = vec![WhereTerm {
            expr: Expr::Binary(
                Box::new(left_disjunct),
                Operator::Or,
                Box::new(right_disjunct),
            ),
            origin: WhereTermOrigin::Where,
            consumed: false,
        }];

        let table_references = TableReferences::new(joined_tables, vec![]);
        let lhs_mask = [LINK].into_iter().try_collect().unwrap();
        let base_row_count = RowCountEstimate::hardcoded_fallback(&DEFAULT_PARAMS);

        let access_method = MultiIndexSearch {
            rhs_table: &table_references.joined_tables()[ITEM],
            lhs_mask: &lhs_mask,
            where_clause: &where_clause,
            table_references: &table_references,
            available_indexes: &available_indexes,
            subqueries: &[],
            schema: &empty_schema(),
            analyze_stats: &AnalyzeStats::default(),
            params: &DEFAULT_PARAMS,
            resolver: &Resolver::empty_for_tests(),
            input_cardinality: 1.0,
            table_rows: TableRows::new(base_row_count, &DEFAULT_PARAMS),
            work: None,
        }
        .consider_multi_index_union(Cost(f64::INFINITY))
        .unwrap()
        .expect("compound OR branches should produce a multi-index union");

        let branches = assert_is_multi_index(&access_method);
        assert_eq!(branches.len(), 2);
        for branch in branches {
            assert_eq!(
                branch.index.as_ref().map(|idx| idx.name.as_str()),
                Some("idx_item_id_kind")
            );
            let super::MultiIndexBranchAccessParams::Seek {
                constraint_refs, ..
            } = &branch.access
            else {
                panic!("compound OR test should choose ordinary seek branches");
            };
            assert_eq!(
                constraint_refs.len(),
                2,
                "branch should use both id and kind in the compound seek"
            );
        }
    }

    #[test]
    fn test_multi_index_union_residual_selectivity_reduces_row_estimate() {
        let link = create_btree_table(
            "link",
            vec![
                create_column_of_type("src", Type::Integer),
                create_column_of_type("dst", Type::Integer),
            ],
        );
        let item = create_btree_table(
            "item",
            vec![
                create_column_of_type("id", Type::Integer),
                create_column_of_type("kind", Type::Integer),
            ],
        );

        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = vec![
            create_table_reference(link, None, table_id_counter.next()),
            create_table_reference(
                item,
                Some(JoinInfo {
                    join_type: JoinType::Inner,
                    using: vec![],
                    no_reorder: false,
                    lateral: false,
                }),
                table_id_counter.next(),
            ),
        ];

        const LINK: usize = 0;
        const ITEM: usize = 1;
        let link_id = joined_tables[LINK].internal_id;
        let item_id = joined_tables[ITEM].internal_id;

        let mut available_indexes = AvailableIndexes::default();
        available_indexes.insert_for_table_name(
            &joined_tables,
            "item",
            VecDeque::from([Arc::new(Index {
                name: Ident::new("idx_item_id".to_string()),
                table_name: "item".to_string(),
                where_clause: None,
                prefilter: None,
                columns: IndexColumn::new_many(vec!["id"]),
                unique: false,
                ephemeral: false,
                root_page: 2,
                has_rowid: true,
                index_method: None,
                on_conflict: None,
                constraint_name: None,
                bound: None,
            })]),
        );

        let make_branch = |literal_col, join_col, item_kind: Option<&str>| {
            let branch = Expr::Binary(
                Box::new(Expr::Binary(
                    Box::new(create_column_expr(link_id, literal_col, false)),
                    Operator::Equals,
                    Box::new(create_numeric_literal("1")),
                )),
                Operator::And,
                Box::new(Expr::Binary(
                    Box::new(create_column_expr(item_id, 0, false)),
                    Operator::Equals,
                    Box::new(create_column_expr(link_id, join_col, false)),
                )),
            );

            if let Some(kind) = item_kind {
                Expr::Binary(
                    Box::new(branch),
                    Operator::And,
                    Box::new(Expr::Binary(
                        Box::new(create_column_expr(item_id, 1, false)),
                        Operator::Equals,
                        Box::new(create_numeric_literal(kind)),
                    )),
                )
            } else {
                branch
            }
        };
        let make_join_expr = |item_kind: Option<&str>| {
            vec![WhereTerm {
                expr: Expr::Binary(
                    Box::new(make_branch(0, 1, item_kind)),
                    Operator::Or,
                    Box::new(make_branch(1, 0, item_kind)),
                ),
                origin: WhereTermOrigin::Where,
                consumed: false,
            }]
        };

        let table_references = TableReferences::new(joined_tables, vec![]);
        let lhs_mask = [LINK].into_iter().try_collect().unwrap();
        let base_row_count = RowCountEstimate::hardcoded_fallback(&DEFAULT_PARAMS);

        let without_residual = MultiIndexSearch {
            rhs_table: &table_references.joined_tables()[ITEM],
            lhs_mask: &lhs_mask,
            where_clause: &make_join_expr(None),
            table_references: &table_references,
            available_indexes: &available_indexes,
            subqueries: &[],
            schema: &empty_schema(),
            analyze_stats: &AnalyzeStats::default(),
            params: &DEFAULT_PARAMS,
            resolver: &Resolver::empty_for_tests(),
            input_cardinality: 1.0,
            table_rows: TableRows::new(base_row_count, &DEFAULT_PARAMS),
            work: None,
        }
        .consider_multi_index_union(Cost(f64::INFINITY))
        .unwrap()
        .expect("plain OR branches should produce a multi-index union");

        let with_residual = MultiIndexSearch {
            rhs_table: &table_references.joined_tables()[ITEM],
            lhs_mask: &lhs_mask,
            where_clause: &make_join_expr(Some("7")),
            table_references: &table_references,
            available_indexes: &available_indexes,
            subqueries: &[],
            schema: &empty_schema(),
            analyze_stats: &AnalyzeStats::default(),
            params: &DEFAULT_PARAMS,
            resolver: &Resolver::empty_for_tests(),
            input_cardinality: 1.0,
            table_rows: TableRows::new(base_row_count, &DEFAULT_PARAMS),
            work: None,
        }
        .consider_multi_index_union(Cost(f64::INFINITY))
        .unwrap()
        .expect("residual-filtered OR branches should still produce a multi-index union");

        assert!(
            with_residual.estimated_rows_per_outer_row
                < without_residual.estimated_rows_per_outer_row,
            "branch-local residual filters must reduce the multi-index row estimate"
        );
    }
}
