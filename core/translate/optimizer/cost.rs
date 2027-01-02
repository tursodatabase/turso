use crate::ast;
use crate::schema::Index;
use crate::stats::AnalyzeStats;
use crate::sync::Arc;
use crate::translate::expr::{walk_expr, WalkControl};
use crate::translate::optimizer::constraints::RangeConstraintRef;
use crate::translate::plan::JoinedTable;

use super::constraints::{Constraint, ConstraintOperator, EqConstraintRef};
use super::cost_params::CostModelParams;

/// A simple newtype wrapper over a f64 that represents the cost of an operation.
///
/// This is used to estimate the cost of scans, seeks, and joins.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd)]
pub struct Cost(pub f64);

/// Count the operations needed to check one `WHERE` expression.
pub(super) fn where_expr_steps(expr: &ast::Expr) -> usize {
    let mut steps = 0;
    walk_expr(expr, &mut |expr| {
        steps += where_node_steps(expr);
        Ok(WalkControl::Continue)
    })
    .expect("counting WHERE operations cannot fail");
    steps.max(1)
}

fn where_node_steps(expr: &ast::Expr) -> usize {
    match expr {
        ast::Expr::Between {
            lhs: _lhs,
            not: _not,
            start: _start,
            end: _end,
        } => 2,
        ast::Expr::InList {
            rhs,
            lhs: _lhs,
            not: _not,
        } => rhs.len().max(1),
        ast::Expr::Case {
            when_then_pairs,
            base: _base,
            else_expr: _else_expr,
        } => when_then_pairs.len().max(1),
        ast::Expr::Register { .. }
        | ast::Expr::Collate(..)
        | ast::Expr::DoublyQualified(..)
        | ast::Expr::Id(_)
        | ast::Expr::Column { .. }
        | ast::Expr::RowId { .. }
        | ast::Expr::Literal(_)
        | ast::Expr::Name(_)
        | ast::Expr::Parenthesized(_)
        | ast::Expr::Qualified(..)
        | ast::Expr::Parameter(_)
        | ast::Expr::Default => 0,
        _ => 1,
    }
}

impl std::ops::Add for Cost {
    type Output = Cost;

    fn add(self, other: Cost) -> Cost {
        Cost(self.0 + other.0)
    }
}

impl std::ops::Deref for Cost {
    type Target = f64;

    fn deref(&self) -> &f64 {
        &self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct IndexInfo {
    pub(super) unique: bool,
    pub(super) ephemeral: bool,
    pub(super) column_count: usize,
    /// Whether the index satisfies the query without table lookups.
    /// True for genuinely covering indexes and for multi-index branches
    /// that only harvest rowids into a RowSet.
    pub(super) covering: bool,
    /// Estimated rows per index leaf page, derived from the column count
    /// ratio between the index and its parent table.
    pub(super) rows_per_leaf_page: f64,
}

/// Estimate rows per index leaf page based on the index/table width ratio.
/// Narrower indexes have smaller entries, fitting more rows per page.
fn index_leaf_rows_per_page(
    index_column_count: usize,
    table_column_count: usize,
    has_rowid_alias: bool,
    rows_per_table_page: f64,
) -> f64 {
    // Table width: all columns + implicit rowid (unless one column IS the rowid alias).
    let table_width = table_column_count as f64 + if has_rowid_alias { 0.0 } else { 1.0 };
    // Index width: indexed columns + rowid suffix (always present).
    let index_width = index_column_count as f64 + 1.0;
    (rows_per_table_page * table_width / index_width).max(1.0)
}

/// Compute `rows_per_leaf_page` for an index on the given table.
pub(super) fn rows_per_leaf_page_for_index(
    index_column_count: usize,
    rhs_table: &JoinedTable,
    rows_per_table_page: f64,
) -> f64 {
    let table_column_count = rhs_table.columns().len();
    let has_rowid_alias = rhs_table
        .btree()
        .is_some_and(|bt| bt.get_rowid_alias_column().is_some());
    index_leaf_rows_per_page(
        index_column_count,
        table_column_count,
        has_rowid_alias,
        rows_per_table_page,
    )
}

/// Estimate IO and CPU cost for a full table scan.
///
/// # Arguments
/// * `base_row_count` - Total rows in the table
/// * `num_scans` - Number of times we scan the table (e.g., from outer loop in nested loop join)
/// * `params` - Cost model parameters
pub(super) fn estimate_scan_cost(
    base_row_count: f64,
    num_scans: f64,
    params: &CostModelParams,
) -> Cost {
    let table_pages = (base_row_count / params.rows_per_table_page).max(1.0);

    // First scan reads all pages; subsequent scans benefit from caching
    let io_cost = if num_scans <= 1.0 {
        table_pages
    } else {
        // First scan + discounted cost for subsequent scans
        table_pages + (num_scans - 1.0) * table_pages * params.cache_reuse_factor
    };

    // CPU cost for processing all rows on each scan
    let cpu_cost = num_scans * base_row_count * params.cpu_cost_per_row;

    Cost(io_cost + cpu_cost)
}

/// Estimate the work to add every row to a new in-memory index.
///
/// Each insert searches the part of the index that was already built. A
/// balanced index needs about log2(rows) comparisons per insert.
pub(super) fn estimate_ephemeral_index_build_cost(
    row_count: f64,
    params: &CostModelParams,
) -> Cost {
    let comparisons_per_row = row_count.max(2.0).log2();
    Cost(row_count * comparisons_per_row * params.cpu_cost_per_seek)
}

pub(super) fn estimate_sort_cpu_cost(row_count: f64, params: &CostModelParams) -> Cost {
    Cost(row_count * row_count.max(1.0).log2() * params.sort_cpu_per_row)
}

/// Estimate how many B-tree levels an index search reads.
pub(super) fn estimate_btree_depth(row_count: f64, rows_per_page: f64) -> f64 {
    if row_count <= 1.0 {
        1.0
    } else {
        (row_count.ln() / rows_per_page.ln()).ceil().max(1.0)
    }
}

/// Estimate IO and CPU cost for index-based access.
///
/// This properly separates the number of B-tree seeks from the number of rows
/// returned per seek. A range scan does ONE seek followed by sequential leaf
/// page reads, not one seek per row.
///
/// # Arguments
/// * `base_row_count` - Total rows in the table (for estimating tree depth and page counts)
/// * `tree_depth` - Number of B-tree pages read by the first search
/// * `index_info` - Index properties (covering, unique, etc.)
/// * `input_cardinality` - Number of searches, usually one per outer row
/// * `rows_per_seek` - Expected rows returned per seek (1 for point lookup, more for range)
/// * `params` - Cost model parameters
pub(super) fn estimate_index_cost(
    base_row_count: f64,
    tree_depth: f64,
    index_info: IndexInfo,
    input_cardinality: f64,
    rows_per_seek: f64,
    params: &CostModelParams,
) -> Cost {
    // Detect full index scan: when rows_per_seek equals base_row_count, we're scanning
    // the entire index, not seeking to specific positions.
    let is_full_scan = (rows_per_seek - base_row_count).abs() < 1.0;

    let seek_cost = if is_full_scan {
        // Full scan: one seek to start, then sequential reads.
        // When re-scanned (nested loop inner), first scan is cold, rest are cached.
        if input_cardinality <= 1.0 {
            tree_depth
        } else {
            tree_depth + (input_cardinality - 1.0) * tree_depth * params.cache_reuse_factor
        }
    } else if input_cardinality <= 1.0 {
        input_cardinality * tree_depth
    } else {
        // A range search and a point lookup read the same pages above the
        // leaf, so a repeated search costs the same for both. The rows that
        // the range reads on its leaf pages are charged below, so a search
        // that returns more rows can never cost less than a point lookup.
        let cached_root_page_cost = params.cache_reuse_factor;
        let repeated_tree_search_cost =
            (tree_depth - 1.0 + cached_root_page_cost).max(cached_root_page_cost);
        tree_depth + (input_cardinality - 1.0) * repeated_tree_search_cost
    };

    let index_leaf_pages_count = (rows_per_seek / index_info.rows_per_leaf_page).max(1.0);
    let leaf_scan_cost = if is_full_scan {
        // Full scan of all leaf pages. Repeated scans benefit from caching.
        if input_cardinality <= 1.0 {
            index_leaf_pages_count
        } else {
            index_leaf_pages_count
                + (input_cardinality - 1.0) * index_leaf_pages_count * params.cache_reuse_factor
        }
    } else if rows_per_seek <= 1.0 {
        // Point lookup: the leaf page is the last page of the B-tree traversal,
        // already counted in seek_cost.
        0.0
    } else if input_cardinality <= 1.0 {
        index_leaf_pages_count
    } else {
        // Range scan in a nested-loop join: after the first iteration the inner
        // table's pages are largely in the buffer pool.  Apply the same caching
        // discount as full scans.
        index_leaf_pages_count
            + (input_cardinality - 1.0) * index_leaf_pages_count * params.cache_reuse_factor
    };

    // For non-covering indexes, we need to fetch from the table for each row.
    let table_lookup_cost = if index_info.covering {
        0.0
    } else {
        let table_pages_count = (base_row_count / params.rows_per_table_page).max(1.0);
        let selectivity = rows_per_seek / base_row_count.max(1.0);
        input_cardinality * selectivity * table_pages_count
    };

    let io_cost = seek_cost + leaf_scan_cost + table_lookup_cost;

    // CPU cost: key comparisons during seeks + row processing
    let total_rows = input_cardinality * rows_per_seek;
    let cpu_cost =
        input_cardinality * params.cpu_cost_per_seek + total_rows * params.cpu_cost_per_row;

    Cost((io_cost + cpu_cost - params.index_bonus).max(0.001))
}

fn is_unique_point_lookup(
    index_info: IndexInfo,
    usable_constraint_refs: &[RangeConstraintRef],
) -> bool {
    // Only plain `=` equalities count. An `IS` equality matches NULL keys, and
    // a UNIQUE index can store many NULL keys, so a key with an `IS` component
    // can return many rows. An IN seeks once for each value, so it can also
    // return many rows.
    let eq_count = usable_constraint_refs
        .iter()
        .take_while(|cref| {
            cref.eq
                .as_ref()
                .is_some_and(|eq| !eq.null_matching && eq.in_values.is_none())
        })
        .count();
    index_info.unique && eq_count >= index_info.column_count
}

/// Returns true when one index search can return at most one row.
///
/// A rowid search is unique when `index` is `None` and a plain `=` constrains the rowid.
/// A secondary-index search is unique only when `=` constrains every column of a unique index.
/// `IS` does not qualify because a unique index can contain many `NULL` values.
pub(super) fn index_access_is_unique_point_lookup(
    index: Option<&Index>,
    usable_constraint_refs: &[RangeConstraintRef],
) -> bool {
    let index_info = match index {
        Some(index) => IndexInfo {
            unique: index.unique,
            ephemeral: index.ephemeral,
            column_count: index.columns.len(),
            covering: false,
            rows_per_leaf_page: 0.0,
        },
        None => IndexInfo {
            unique: true,
            ephemeral: false,
            column_count: 1,
            covering: false,
            rows_per_leaf_page: 0.0,
        },
    };
    is_unique_point_lookup(index_info, usable_constraint_refs)
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum RowCountEstimate {
    HardcodedFallback(f64),
    AnalyzeStats(f64),
}

impl RowCountEstimate {
    /// Create a hardcoded fallback using the given params.
    pub(super) fn hardcoded_fallback(params: &CostModelParams) -> Self {
        RowCountEstimate::HardcodedFallback(params.rows_per_table_fallback)
    }
}

impl std::ops::Deref for RowCountEstimate {
    type Target = f64;

    fn deref(&self) -> &f64 {
        match self {
            RowCountEstimate::HardcodedFallback(val) => val,
            RowCountEstimate::AnalyzeStats(val) => val,
        }
    }
}

/// ANALYZE-based context for cost estimation.
/// Uses sqlite_stat1 histogram data for row estimates when available,
/// otherwise falls through to heuristic selectivity multipliers.
pub struct AnalyzeCtx<'a> {
    pub(super) rhs_table: &'a JoinedTable,
    pub index: Option<&'a Arc<Index>>,
    pub(super) stats: &'a AnalyzeStats,
}

pub(super) fn estimate_rows_per_seek(
    index_info: IndexInfo,
    constraints: &[Constraint],
    usable_constraint_refs: &[RangeConstraintRef],
    base_row_count: RowCountEstimate,
    analyze_ctx: Option<&AnalyzeCtx>,
) -> f64 {
    let join_probe_constant_selectivity =
        join_probe_constant_selectivity(constraints, usable_constraint_refs);
    if is_unique_point_lookup(index_info, usable_constraint_refs) {
        return join_probe_constant_selectivity;
    }

    if let Some(ctx) = analyze_ctx {
        if !usable_constraint_refs.is_empty() {
            if let Some(eq_prefix_rows) =
                estimate_rows_from_analyze_stats(ctx, usable_constraint_refs)
            {
                // Apply range selectivity for any trailing non-equality constraints
                // beyond the equality prefix. SQLite does this via whereRangeAdjust
                // which divides by ~4 per range bound.
                let eq_prefix_len = usable_constraint_refs
                    .iter()
                    .take_while(|cref| cref.eq.is_some())
                    .count();
                let range_selectivity: f64 = usable_constraint_refs[eq_prefix_len..]
                    .iter()
                    .map(|cref| {
                        let mut sel = 1.0;
                        if let Some(lb) = cref.lower_bound {
                            sel *= constraints[lb].selectivity;
                        }
                        if let Some(ub) = cref.upper_bound {
                            sel *= constraints[ub].selectivity;
                        }
                        sel
                    })
                    .product();
                return (eq_prefix_rows * range_selectivity).max(1.0)
                    * join_probe_constant_selectivity;
            }
        }
    }

    if let Some(rows) = default_rows_for_first_column_of_index(
        index_info,
        constraints,
        usable_constraint_refs,
        base_row_count,
    ) {
        return rows * join_probe_constant_selectivity;
    }

    let selectivity_multiplier: f64 = usable_constraint_refs
        .iter()
        .enumerate()
        .map(|(key_pos, cref)| {
            if let Some(ref eq) = cref.eq {
                return key_selectivity(&constraints[eq.constraint_pos], eq, key_pos);
            }
            let mut selectivity = 1.0;
            if let Some(lower_bound) = cref.lower_bound {
                selectivity *= constraints[lower_bound].selectivity;
            }
            if let Some(upper_bound) = cref.upper_bound {
                selectivity *= constraints[upper_bound].selectivity;
            }
            selectivity
        })
        .product();

    (selectivity_multiplier * *base_row_count).max(1.0) * join_probe_constant_selectivity
}

/// Default number of rows that match `=` on the first column of an index
/// without ANALYZE stats. This is the value SQLite's sqlite3DefaultRowEst()
/// uses for a one-column prefix.
const DEFAULT_ROWS_PER_FIRST_COLUMN_OF_INDEX: f64 = 10.0;

/// Rows per seek with `=` on only the first column of a non-temporary index
/// when ANALYZE has no stats. Returns `None` for any other seek.
///
/// This follows SQLite's sqlite3DefaultRowEst(): the first column of any
/// non-temporary index matches 10 rows without statistics. The per-column
/// estimate for that column is a fixed fraction of the table, so without the
/// default `l_orderkey = ?` on TPC-H's PRIMARY KEY (l_orderkey,
/// l_linenumber) estimates thousands of rows of a 6M-row lineitem table,
/// where the first key column usually matches a few rows. The same default
/// keeps a join-column index competitive with a constant-prefix index on the
/// inner table, and a non-join equality competitive with a constant-prefix
/// unique index.
///
/// The estimate is 10 rows, times the selectivity of any range constraint on
/// the next column. Longer prefixes keep the product of the per-column
/// estimates, which includes the factor of every column that leads no index.
/// A unique point lookup on a complete key returns earlier.
fn default_rows_for_first_column_of_index(
    index_info: IndexInfo,
    constraints: &[Constraint],
    usable_constraint_refs: &[RangeConstraintRef],
    base_row_count: RowCountEstimate,
) -> Option<f64> {
    let eq_prefix_len = usable_constraint_refs
        .iter()
        .take_while(|cref| cref.eq.is_some())
        .count();
    // The leading equality constrains the first column of the index. Apply the
    // flat default to every non-temporary index, like sqlite3DefaultRowEst.
    // Ephemeral/build indexes are excluded so hash-join-vs-build-index cost
    // decisions keep their existing estimates. An `IS` equality alone is
    // excluded like the ANALYZE path excludes it: a NULL bucket can hold any
    // number of rows, so a typical-key default says nothing about it. A null
    // prefix followed by an equality on the next key column keeps the default
    // for the column that the equality constrains, like SQLite's covering
    // composite index plans.
    let leading_null_prefix = eq_prefix_len >= 2
        && usable_constraint_refs[0]
            .eq
            .as_ref()
            .is_some_and(|eq| eq.null_matching)
        && usable_constraint_refs[1]
            .eq
            .as_ref()
            .is_some_and(|eq| !eq.null_matching)
        && usable_constraint_refs[0].index_col_pos == 0
        && usable_constraint_refs[1].index_col_pos == 1;
    let eligible = (eq_prefix_len == 1
        && !usable_constraint_refs[0]
            .eq
            .as_ref()
            .is_some_and(|eq| eq.null_matching))
        || leading_null_prefix;
    if !eligible || index_info.ephemeral {
        return None;
    }
    let range_selectivity: f64 = usable_constraint_refs[1..]
        .iter()
        .map(|cref| {
            let mut selectivity = 1.0;
            if let Some(lower_bound) = cref.lower_bound {
                selectivity *= constraints[lower_bound].selectivity;
            }
            if let Some(upper_bound) = cref.upper_bound {
                selectivity *= constraints[upper_bound].selectivity;
            }
            selectivity
        })
        .product();
    Some(
        (DEFAULT_ROWS_PER_FIRST_COLUMN_OF_INDEX * range_selectivity)
            .min(*base_row_count)
            .max(1.0),
    )
}

fn join_probe_constant_selectivity(
    constraints: &[Constraint],
    usable_constraint_refs: &[RangeConstraintRef],
) -> f64 {
    let equality_constraints = usable_constraint_refs
        .iter()
        .take_while(|constraint| constraint.eq.is_some())
        .map(|constraint| &constraints[constraint.eq.as_ref().unwrap().constraint_pos]);
    if !equality_constraints
        .clone()
        .any(|constraint| !constraint.lhs_mask.is_empty())
    {
        return 1.0;
    }
    equality_constraints
        .filter(|constraint| constraint.lhs_mask.is_empty())
        .map(|constraint| match constraint.operator {
            // The row count of the key already has one key for each IN
            // value, so the constant counts with the selectivity of one value.
            ConstraintOperator::In {
                value_selectivity, ..
            } => value_selectivity,
            _ => constraint.selectivity,
        })
        .product()
}

/// The selectivity of the key column `eq` at position `key_pos` of the key.
///
/// The selectivity of an IN term supposes that each IN value matches one
/// row. After other key columns, an IN reads the rows of one key for each IN
/// value, as `=` reads the rows of one key, so it counts the selectivity of
/// `=` for each value. As the first key column, an IN keeps the estimate of
/// the IN search of an index on that column, which reads one row for each
/// value. Thus the plans that compare this search with other plans, for
/// example with a multi-index OR, do not change.
fn key_selectivity(constraint: &Constraint, eq: &EqConstraintRef, key_pos: usize) -> f64 {
    match (constraint.operator, eq.in_values) {
        (
            ConstraintOperator::In {
                value_selectivity, ..
            },
            Some(in_values),
        ) if key_pos > 0 => (value_selectivity * in_values.max(1.0)).min(1.0),
        _ => constraint.selectivity,
    }
}

/// Estimate rows per seek using ANALYZE stats (sqlite_stat1 histogram data).
/// Returns `None` when no actual stats exist for this index, signaling the
/// caller to fall back to selectivity-based estimation.
fn estimate_rows_from_analyze_stats(
    ctx: &AnalyzeCtx,
    constraint_refs: &[RangeConstraintRef],
) -> Option<f64> {
    let index = ctx.index?;

    // Only count leading equality-constrained columns. ANALYZE stats give
    // avg rows per distinct prefix value, which is only meaningful for
    // equality lookups. A range constraint (>, <, >=, <=) scans a portion
    // of the index rather than fixing a prefix value, so it should not
    // consume a prefix position in the stats lookup.
    let eq_prefix_len = constraint_refs
        .iter()
        .take_while(|cref| cref.eq.is_some())
        .count();

    // The per-key average must not be applied to a key that can be NULL:
    // NULL keys pile up in one bucket (think `deleted_at IS NULL` matching
    // most of the table), so the average across all keys says nothing about
    // that bucket. Decline, so the caller falls back to the pessimistic
    // heuristic estimate for `IS`.
    if constraint_refs[..eq_prefix_len]
        .iter()
        .any(|cref| cref.eq.as_ref().is_some_and(|eq| eq.null_matching))
    {
        return None;
    }

    if eq_prefix_len == 0 {
        // Pure range scan — ANALYZE per-distinct-value stats don't apply.
        return None;
    }

    let table_stats = ctx
        .stats
        .table_stats(ctx.rhs_table.namespace.id, ctx.rhs_table.table.name())?;
    let idx_stats = table_stats.index_stat(&index.name)?;

    if eq_prefix_len <= idx_stats.avg_rows_per_distinct_prefix.len() {
        // The average is for one key. An IN column gives one key for each
        // IN value.
        Some(
            idx_stats.avg_rows_per_distinct_prefix[eq_prefix_len - 1] as f64
                * in_seeks_per_search(constraint_refs),
        )
    } else {
        // Stats exist for this index but don't cover the equality prefix length.
        // Return None to fall through to selectivity-based estimation.
        None
    }
}

/// The row count estimate of a table, with the costs that depend only on it.
///
/// The join order search costs each table once for each set of tables that
/// can come before it. The B-tree depth takes two logarithms and the sort cost
/// one, so the search computes them once for each table.
#[derive(Debug, Clone, Copy)]
pub struct TableRows {
    pub rows: RowCountEstimate,
    /// [estimate_btree_depth] of `rows` and `rows_per_table_page`.
    pub(super) btree_depth: f64,
    /// [estimate_sort_cpu_cost] of `rows`.
    pub(super) sort_cpu_cost: Cost,
}

impl TableRows {
    pub fn new(rows: RowCountEstimate, params: &CostModelParams) -> Self {
        Self {
            rows,
            btree_depth: estimate_btree_depth(*rows, params.rows_per_table_page),
            sort_cpu_cost: estimate_sort_cpu_cost(*rows, params),
        }
    }
}

/// Estimate the cost of a scan or seek operation.
#[expect(clippy::too_many_arguments)]
pub(super) fn estimate_cost_for_scan_or_seek(
    index_info: Option<IndexInfo>,
    constraints: &[Constraint],
    usable_constraint_refs: &[RangeConstraintRef],
    input_cardinality: f64,
    base_row_count: RowCountEstimate,
    is_index_ordered: bool,
    params: &CostModelParams,
    analyze_ctx: Option<&AnalyzeCtx>,
) -> Cost {
    let Some(index_info) = index_info else {
        // Full table scan (no index)
        return estimate_scan_cost(*base_row_count, input_cardinality, params);
    };
    let tree_depth = estimate_btree_depth(*base_row_count, params.rows_per_table_page);
    estimate_seek_cost(
        index_info,
        constraints,
        usable_constraint_refs,
        input_cardinality,
        base_row_count,
        tree_depth,
        is_index_ordered,
        params,
        analyze_ctx,
    )
}

/// [estimate_cost_for_scan_or_seek] with an index, where `tree_depth` is the
/// [estimate_btree_depth] of `base_row_count` and `rows_per_table_page`.
#[expect(clippy::too_many_arguments)]
#[turso_macros::spec(
    requires: tree_depth == estimate_btree_depth(*base_row_count, params.rows_per_table_page)
)]
pub(super) fn estimate_seek_cost(
    index_info: IndexInfo,
    constraints: &[Constraint],
    usable_constraint_refs: &[RangeConstraintRef],
    input_cardinality: f64,
    base_row_count: RowCountEstimate,
    tree_depth: f64,
    is_index_ordered: bool,
    params: &CostModelParams,
    analyze_ctx: Option<&AnalyzeCtx>,
) -> Cost {
    let base_row_count = *base_row_count;

    if is_unique_point_lookup(index_info, usable_constraint_refs) {
        // Unique point lookup: 1 seek per input row, 1 row returned per seek
        return estimate_index_cost(
            base_row_count,
            tree_depth,
            index_info,
            input_cardinality, // num_seeks = outer cardinality
            1.0,               // rows_per_seek = 1 for unique point lookup
            params,
        );
    }

    let rows_per_seek = estimate_rows_per_seek(
        index_info,
        constraints,
        usable_constraint_refs,
        RowCountEstimate::AnalyzeStats(base_row_count),
        analyze_ctx,
    );

    // An IN column makes one seek for each IN value. `rows_per_seek` counts
    // the rows of all of these seeks. The IN values of one search have the
    // same key before the IN column, so their seeks read the pages that the
    // first seek read. These pages are in the cache, and a seek after the
    // first one costs only the comparisons of a binary search in each page.
    let in_seeks = in_seeks_per_search(usable_constraint_refs);
    let comparisons_per_seek = tree_depth * index_info.rows_per_leaf_page.max(2.0).log2();
    let base_cost = estimate_index_cost(
        base_row_count,
        tree_depth,
        index_info,
        input_cardinality, // num_seeks = outer cardinality
        rows_per_seek,
        params,
    ) + Cost(
        input_cardinality * (in_seeks - 1.0) * comparisons_per_seek * params.cpu_cost_per_seek,
    );

    let is_full_scan = usable_constraint_refs.is_empty();
    // Penalize non-covering indexes doing full scans when not ordered by the index.
    // Without ordering benefit, a full scan on a non-covering index requires random
    // table lookups for each row, which is expensive.
    if !index_info.covering && is_full_scan && !is_index_ordered {
        // Full index scan without ordering benefit - prefer table scan instead
        Cost(base_cost.0 * 2.0)
    } else {
        base_cost
    }
}

/// The number of index seeks that one search makes: the product of the
/// estimated value counts of the IN columns of the key, or 1 when the key has
/// no IN column.
fn in_seeks_per_search(usable_constraint_refs: &[RangeConstraintRef]) -> f64 {
    usable_constraint_refs
        .iter()
        .filter_map(|cref| cref.eq.as_ref()?.in_values)
        .map(|values| values.max(1.0))
        .product()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::translate::optimizer::cost_params::DEFAULT_PARAMS;

    fn covering_index() -> IndexInfo {
        IndexInfo {
            unique: false,
            ephemeral: false,
            column_count: 2,
            covering: true,
            rows_per_leaf_page: 100.0,
        }
    }

    #[test]
    fn repeated_point_seeks_keep_non_root_page_costs() {
        let cost =
            estimate_index_cost(100_000.0, 4.0, covering_index(), 10.0, 1.0, &DEFAULT_PARAMS);
        let repeated_tree_search_cost = 3.0 + DEFAULT_PARAMS.cache_reuse_factor;
        let expected_tree_search_cost = 4.0 + 9.0 * repeated_tree_search_cost;
        let expected_cpu_cost =
            10.0 * DEFAULT_PARAMS.cpu_cost_per_seek + 10.0 * DEFAULT_PARAMS.cpu_cost_per_row;
        let expected = expected_tree_search_cost + expected_cpu_cost - DEFAULT_PARAMS.index_bonus;
        assert!((cost.0 - expected).abs() < f64::EPSILON);
    }

    #[test]
    fn a_repeated_range_seek_costs_at_least_a_point_seek() {
        let point_cost =
            estimate_index_cost(100_000.0, 4.0, covering_index(), 10.0, 1.0, &DEFAULT_PARAMS);
        let range_cost = estimate_index_cost(
            100_000.0,
            4.0,
            covering_index(),
            10.0,
            DEFAULT_ROWS_PER_FIRST_COLUMN_OF_INDEX,
            &DEFAULT_PARAMS,
        );
        assert!(point_cost < range_cost);
    }

    #[test]
    fn repeated_range_seeks_reuse_cached_root_and_leaf_pages() {
        let cost = estimate_index_cost(
            100_000.0,
            4.0,
            covering_index(),
            10.0,
            100.0,
            &DEFAULT_PARAMS,
        );
        let repeated_tree_search_cost = 3.0 + DEFAULT_PARAMS.cache_reuse_factor;
        let expected_tree_search_cost = 4.0 + 9.0 * repeated_tree_search_cost;
        let expected_leaf_cost = 1.0 + 9.0 * DEFAULT_PARAMS.cache_reuse_factor;
        let expected_cpu_cost =
            10.0 * DEFAULT_PARAMS.cpu_cost_per_seek + 1_000.0 * DEFAULT_PARAMS.cpu_cost_per_row;
        let expected = expected_tree_search_cost + expected_leaf_cost + expected_cpu_cost
            - DEFAULT_PARAMS.index_bonus;
        assert!((cost.0 - expected).abs() < f64::EPSILON);
    }

    #[test]
    fn lower_cache_reuse_factor_reduces_repeated_read_cost() {
        let low_reuse_cost = CostModelParams {
            cache_reuse_factor: 0.8,
            ..DEFAULT_PARAMS.clone()
        };
        let high_reuse_cost = CostModelParams {
            cache_reuse_factor: 0.2,
            ..DEFAULT_PARAMS.clone()
        };

        assert!(
            estimate_scan_cost(100_000.0, 10.0, &high_reuse_cost)
                < estimate_scan_cost(100_000.0, 10.0, &low_reuse_cost)
        );
        for rows_per_seek in [1.0, 100.0] {
            assert!(
                estimate_index_cost(
                    100_000.0,
                    4.0,
                    covering_index(),
                    10.0,
                    rows_per_seek,
                    &high_reuse_cost,
                ) < estimate_index_cost(
                    100_000.0,
                    4.0,
                    covering_index(),
                    10.0,
                    rows_per_seek,
                    &low_reuse_cost,
                )
            );
        }
    }
}
