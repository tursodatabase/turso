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

/// Estimate the work to add `row_count` rows to a new in-memory index.
///
/// Each insert searches the part of the index that was already built
/// ([search_cpu_cost]), makes the record of the row and adds it to a page
/// ([CostModelParams::ephemeral_index_insert_cost]).
///
/// These are the instructions of an optimized build that callgrind counted
/// for the build of an automatic index, for each row of the index:
///
/// ```text
/// rows of the index             10,000  100,000  200,000  1,000,000
/// measured                       9,700   10,300   10,700     11,900
/// this function                 10,000   10,600   10,800     11,200
/// ```
///
/// One row of a table scan was 490 instructions in that build, and the cost
/// of that row is [CostModelParams::cpu_cost_per_row].
pub(super) fn estimate_ephemeral_index_build_cost(
    row_count: f64,
    params: &CostModelParams,
) -> Cost {
    Cost(row_count * (params.ephemeral_index_insert_cost + search_cpu_cost(row_count, params)))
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

/// What the cost of an index search knows about the tables of its statement.
///
/// The tables share the cache. Repeated searches of a B-tree read the same
/// pages again and again, and a page that is in the cache needs no read.
/// [StatementTables::pages_fetched] gives the pages that such searches read
/// from the disk.
#[derive(Debug, Clone, Copy)]
pub(super) struct StatementTables {
    /// [CostModelParams::effective_cache_pages].
    cache_pages: f64,
    /// The pages of all tables of the statement.
    table_pages: f64,
    /// Whether the statement reads one table.
    one_table: bool,
}

impl StatementTables {
    /// For a statement that reads tables with the row counts
    /// `base_table_rows`.
    pub(super) fn new(base_table_rows: &[RowCountEstimate], params: &CostModelParams) -> Self {
        Self {
            cache_pages: params.effective_cache_pages,
            table_pages: base_table_rows
                .iter()
                .map(|rows| (**rows / params.rows_per_table_page).max(1.0))
                .sum(),
            one_table: base_table_rows.len() == 1,
        }
    }

    /// The CPU cost of `searches` searches of a B-tree of `rows` rows:
    /// [search_cpu_cost] for each search that
    /// [Self::searches_with_measured_cpu] counts, and
    /// [CostModelParams::cpu_cost_per_seek] for each other search.
    pub(super) fn searches_cpu_cost(
        self,
        searches: f64,
        rows: f64,
        params: &CostModelParams,
    ) -> f64 {
        let measured = self.searches_with_measured_cpu(searches);
        (searches - measured) * params.cpu_cost_per_seek + measured * search_cpu_cost(rows, params)
    }

    /// The number of the `searches` whose CPU cost is [search_cpu_cost],
    /// and whose table rows cost a search each.
    ///
    /// In a statement with one table, the first search is not one of them:
    /// it costs [CostModelParams::cpu_cost_per_seek], and its table rows
    /// have no search cost, as before the cost had the size of the B-tree.
    /// The cost of that search decides between an index and a scan of the
    /// table. This choice also depends on things that the model does not
    /// know: the selectivity of a range without statistics is a fixed
    /// number, and a LIMIT stops a search early. Thus a statement with one
    /// table keeps its plan. A correlated subquery with one table searches
    /// one time for each call, and each search after the first one counts.
    pub(super) fn searches_with_measured_cpu(self, searches: f64) -> f64 {
        if self.one_table {
            (searches - 1.0).max(0.0)
        } else {
            searches
        }
    }

    /// The number of page reads from the disk for `fetches` fetches of pages
    /// of a B-tree that has `pages` pages. `index_pages` is the number of
    /// pages of the index of the search.
    ///
    /// This is the approximation of Mackert and Lohman ("Index Scans Using a
    /// Finite LRU Buffer: A Validated I/O Model", ACM Transactions on
    /// Database Systems 14(3), 1989), in the form of index_pages_fetched() of
    /// PostgreSQL (costsize.c):
    ///
    /// ```text
    /// min(2TNs/(2T+Ns), T)             when T <= b
    /// 2TNs/(2T+Ns)                     when T > b and Ns <= 2Tb/(2T-b)
    /// b + (Ns - 2Tb/(2T-b))*(T-b)/T    when T > b and Ns > 2Tb/(2T-b)
    /// ```
    ///
    /// T is the pages of the B-tree, Ns is the number of fetches, and b is
    /// the pages of the cache for the B-tree. As in PostgreSQL, the tables
    /// of the statement and the index share the cache, and b is the share of
    /// the B-tree: `effective_cache_pages * T / (pages of the tables of the
    /// statement + pages of the index)`. PostgreSQL rounds b and the result
    /// up to complete pages. This function does not, so that the cost
    /// changes without steps.
    fn pages_fetched(self, fetches: f64, pages: f64, index_pages: f64) -> f64 {
        let pages = pages.max(1.0);
        let competing_pages = (self.table_pages + index_pages).max(pages);
        let cache_pages = (self.cache_pages * pages / competing_pages).max(1.0);
        if pages <= cache_pages {
            ((2.0 * pages * fetches) / (2.0 * pages + fetches)).min(pages)
        } else {
            let fetches_that_fill_cache = (2.0 * pages * cache_pages) / (2.0 * pages - cache_pages);
            if fetches <= fetches_that_fill_cache {
                (2.0 * pages * fetches) / (2.0 * pages + fetches)
            } else {
                cache_pages + (fetches - fetches_that_fill_cache) * (pages - cache_pages) / pages
            }
        }
    }
}

/// Estimate IO and CPU cost for index-based access.
///
/// This properly separates the number of B-tree seeks from the number of rows
/// returned per seek. A range scan does ONE seek followed by sequential leaf
/// page reads, not one seek per row.
///
/// One search reads the pages from the root to a leaf, the leaf pages of its
/// rows, and the pages of the table rows when the index does not have each
/// column that the statement reads. For repeated searches,
/// [StatementTables::pages_fetched] gives the leaf pages and the table pages that
/// the searches read from the disk. PostgreSQL uses the formula in the same
/// way: genericcostestimate() for the pages of the index, and cost_index()
/// for the pages of the table when the order of the index is the order of
/// the table. PostgreSQL multiplies these pages by `random_page_cost`. This
/// model has one cost for each page read, so it does not. The pages that one
/// search reads do not change.
///
/// A repeated scan of all rows of an index is not a search. It keeps the
/// cost rule of a repeated scan of a table ([estimate_scan_cost]), so that
/// the two scans compare as before.
///
/// The CPU cost has three parts: the searches, the rows, and the table rows.
/// A row of an index that does not have each column needs its table row,
/// and the table is a B-tree with the rowid as its key. Thus each such row
/// costs one more search. SQLite counts this work in the same way: "we also
/// have to add in the cost of doing pNew->nOut searches to locate the row in
/// the main table that corresponds to the index entry"
/// (whereLoopAddBtreeIndex() in where.c).
///
/// Two kinds of searches keep the CPU cost that they had before:
///
/// - The first search of a statement with one table
///   ([StatementTables::searches_with_measured_cpu]).
/// - A scan of all rows of an index: its table rows have no search cost.
///   With that cost, a scan of an index in the order of ORDER BY costs about
///   as much as a scan of the table and a sort, and a LIMIT stops only the
///   scan of the index after a few rows.
///
/// # Arguments
/// * `base_row_count` - Total rows in the table (for estimating tree depth and page counts)
/// * `tree_depth` - Number of B-tree pages read by the first search
/// * `index_info` - Index properties (covering, unique, etc.)
/// * `input_cardinality` - Number of searches, usually one per outer row
/// * `rows_per_seek` - Expected rows returned per seek (1 for point lookup, more for range)
/// * `params` - Cost model parameters
/// * `statement_tables` - The tables of the statement
pub(super) fn estimate_index_cost(
    base_row_count: f64,
    tree_depth: f64,
    index_info: IndexInfo,
    input_cardinality: f64,
    rows_per_seek: f64,
    params: &CostModelParams,
    statement_tables: StatementTables,
) -> Cost {
    // Detect full index scan: when rows_per_seek equals base_row_count, we're scanning
    // the entire index, not seeking to specific positions.
    let is_full_scan = (rows_per_seek - base_row_count).abs() < 1.0;

    let index_leaf_pages_count = (rows_per_seek / index_info.rows_per_leaf_page).max(1.0);
    // For non-covering indexes, we need to fetch from the table for each row.
    let table_pages_count = (base_row_count / params.rows_per_table_page).max(1.0);
    let table_pages_per_seek = if index_info.covering {
        0.0
    } else {
        let selectivity = rows_per_seek / base_row_count.max(1.0);
        selectivity * table_pages_count
    };

    let io_cost = if is_full_scan {
        // Full scan: one seek to start, then sequential reads.
        // When re-scanned (nested loop inner), first scan is cold, rest are cached.
        let scans_from_cache = (input_cardinality - 1.0).max(0.0) * params.cache_reuse_factor;
        (tree_depth + index_leaf_pages_count) * (1.0 + scans_from_cache)
            + input_cardinality * table_pages_per_seek
    } else if input_cardinality <= 1.0 {
        let leaf_scan_cost = if rows_per_seek > 1.0 {
            index_leaf_pages_count
        } else {
            // Point lookup: the leaf page is the last page of the B-tree traversal,
            // already counted in the tree depth.
            0.0
        };
        input_cardinality * tree_depth + leaf_scan_cost + input_cardinality * table_pages_per_seek
    } else {
        // The first search reads the pages above the leaf pages, and they
        // stay in the cache. PostgreSQL gives these pages no read at all:
        // "they tend to stay in cache" (btcostestimate()).
        let upper_pages = (tree_depth - 1.0).max(0.0);
        let index_pages = (base_row_count / index_info.rows_per_leaf_page).max(1.0);
        let leaf_pages = statement_tables.pages_fetched(
            input_cardinality * index_leaf_pages_count,
            index_pages,
            index_pages,
        );
        let table_pages = statement_tables.pages_fetched(
            input_cardinality * table_pages_per_seek,
            table_pages_count,
            index_pages,
        );
        upper_pages + leaf_pages + table_pages
    };

    // CPU cost: the searches, the rows, and the table row of each row.
    let total_rows = input_cardinality * rows_per_seek;
    let (searches_cpu, table_rows_cpu) = if is_full_scan {
        // A scan of all rows starts at the first row without a search.
        (input_cardinality * params.cpu_cost_per_seek, 0.0)
    } else {
        let table_rows_cpu = if index_info.covering {
            0.0
        } else {
            statement_tables.searches_with_measured_cpu(input_cardinality)
                * rows_per_seek
                * search_cpu_cost(base_row_count, params)
        };
        (
            statement_tables.searches_cpu_cost(input_cardinality, base_row_count, params),
            table_rows_cpu,
        )
    };
    let cpu_cost = searches_cpu + total_rows * params.cpu_cost_per_row + table_rows_cpu;

    Cost((io_cost + cpu_cost - params.index_bonus).max(0.001))
}

/// The CPU cost of one search of a B-tree of `rows` rows whose pages are in
/// the page cache.
///
/// A search does a binary search in each page from the root to a leaf, which
/// is about log2(rows) key comparisons. btcostestimate() of PostgreSQL has
/// the same number: "we still have to do about log2(N) comparisons to
/// descend a btree of N leaf tuples".
/// [CostModelParams::cpu_cost_per_seek] is the cost for 1,000 rows
/// ([LOG2_OF_ROWS_OF_SEEK_COST]).
///
/// These are the instructions of a release build that callgrind counted.
/// Each statement made 200,000 searches with keys in a random order:
///
/// ```text
/// rows of the B-tree        100   1,000  10,000  100,000  1,000,000
/// search of the rowid         -   1,136   1,263    1,883      3,611
/// search of an index      1,629   2,406   2,896    3,746      4,838
/// table row of index row  1,231   1,937   2,071    2,686      5,188
/// this function           1,050   1,575   2,100    2,625      3,149
/// ```
///
/// One row of a table scan was 472 instructions, and the cost of that row is
/// [CostModelParams::cpu_cost_per_row]. The last line is this function in
/// that unit. The B-trees of 1,000,000 rows have more pages than the page
/// cache (2,000 pages), so their numbers also have the work to get a page
/// that is not in the page cache.
pub(super) fn search_cpu_cost(rows: f64, params: &CostModelParams) -> f64 {
    params.cpu_cost_per_seek * rows.max(2.0).log2() / LOG2_OF_ROWS_OF_SEEK_COST
}

/// The rows of the B-tree for which one search costs
/// [CostModelParams::cpu_cost_per_seek].
#[cfg(test)]
const ROWS_OF_SEEK_COST: f64 = 1000.0;

/// log2 of 1,000, the rows of the B-tree for which one search costs
/// [CostModelParams::cpu_cost_per_seek].
const LOG2_OF_ROWS_OF_SEEK_COST: f64 = 9.965_784_284_662_087;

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
            column_count: index.columns.len(),
            covering: false,
            rows_per_leaf_page: 0.0,
        },
        None => IndexInfo {
            unique: true,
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

    let eq_prefix_rows = rows_of_first_key_column_from_column_stats(
        constraints,
        usable_constraint_refs,
        base_row_count,
    )
    .or_else(|| {
        analyze_ctx
            .filter(|_| !usable_constraint_refs.is_empty())
            .and_then(|ctx| estimate_rows_from_analyze_stats(ctx, usable_constraint_refs))
    });
    if let Some(eq_prefix_rows) = eq_prefix_rows {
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
        return (eq_prefix_rows * range_selectivity).max(1.0) * join_probe_constant_selectivity;
    }

    if let Some(rows) = default_rows_for_first_column_of_unique_key(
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

/// The rows of a search with `=`, IS or IN on only the first column of the
/// key, when the estimate of that condition comes from the statistics of the
/// column ([Constraint::from_column_stats]). `None` for each other search.
///
/// The statistics of an index (`sqlite_stat1`) have the average number of
/// rows of one value of the key, and NULL is one value there. The statistics
/// of the column know more: the rows of a constant that is a common value,
/// the rows with NULL for `IS NULL`, and, for a value that is not known, the
/// average without the rows with NULL, which no `=` finds
/// (var_eq_non_const() of PostgreSQL). PostgreSQL also estimates the rows of
/// an index scan from the selectivities of its conditions (btcostestimate()
/// of selfuncs.c: "numIndexTuples = btreeSelectivity * index->rel->tuples").
///
/// A key with `=` on two or more columns keeps the average of the index for
/// these columns together, which the statistics of one column do not have.
fn rows_of_first_key_column_from_column_stats(
    constraints: &[Constraint],
    usable_constraint_refs: &[RangeConstraintRef],
    base_row_count: RowCountEstimate,
) -> Option<f64> {
    let mut equalities = usable_constraint_refs
        .iter()
        .map_while(|cref| cref.eq.as_ref());
    let first = equalities.next()?;
    if equalities.next().is_some() {
        return None;
    }
    let constraint = &constraints[first.constraint_pos];
    constraint
        .from_column_stats
        .then(|| constraint.selectivity * *base_row_count)
}

/// Default number of rows that match `=` on the first column of an index
/// without ANALYZE stats. This is the value SQLite's sqlite3DefaultRowEst()
/// uses for a one-column prefix.
pub(super) const DEFAULT_ROWS_PER_FIRST_COLUMN_OF_INDEX: f64 = 10.0;

/// Rows per seek with `=` on only the first column of a unique index with
/// several columns, such as a composite primary key, when ANALYZE has no
/// stats. Returns `None` for any other seek.
///
/// The per-column estimate for that column is a fixed fraction of the table,
/// so `l_orderkey = ?` on TPC-H's PRIMARY KEY (l_orderkey, l_linenumber)
/// estimates thousands of rows of a 6M-row lineitem table, where the first
/// key column usually matches a few rows. Like SQLite, the estimate is 10
/// rows, times the selectivity of any range constraint on the next column.
/// Longer prefixes keep the product of the per-column estimates, which
/// includes the factor of every column that leads no index.
fn default_rows_for_first_column_of_unique_key(
    index_info: IndexInfo,
    constraints: &[Constraint],
    usable_constraint_refs: &[RangeConstraintRef],
    base_row_count: RowCountEstimate,
) -> Option<f64> {
    if !index_info.unique || index_info.column_count < 2 {
        return None;
    }
    let eq_prefix_len = usable_constraint_refs
        .iter()
        .take_while(|cref| cref.eq.is_some())
        .count();
    if eq_prefix_len != 1 {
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
    statement_tables: StatementTables,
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
        statement_tables,
        1.0,
    )
}

/// [estimate_cost_for_scan_or_seek] with an index, where `tree_depth` is the
/// [estimate_btree_depth] of `base_row_count` and `rows_per_table_page`.
///
/// `searches_with_rows` is the part of the searches whose value is in the
/// index. The estimate of the index is the rows of such a value. The caller
/// gives less than 1 when the estimate of the join knows that only a part of
/// the search values are in the index
/// ([super::cardinality::KeyContainment]).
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
    statement_tables: StatementTables,
    searches_with_rows: f64,
) -> Cost {
    let base_row_count = *base_row_count;

    if is_unique_point_lookup(index_info, usable_constraint_refs) {
        // Unique point lookup: 1 seek per input row, 1 row returned per seek
        return estimate_index_cost(
            base_row_count,
            tree_depth,
            index_info,
            input_cardinality,  // num_seeks = outer cardinality
            searches_with_rows, // one row for each search that finds rows
            params,
            statement_tables,
        );
    }

    let rows_per_seek = estimate_rows_per_seek(
        index_info,
        constraints,
        usable_constraint_refs,
        RowCountEstimate::AnalyzeStats(base_row_count),
        analyze_ctx,
    ) * searches_with_rows;

    // An IN column makes one seek for each IN value. `rows_per_seek` counts
    // the rows of all of these seeks. The IN values of one search have the
    // same key before the IN column, so their seeks read the pages that the
    // first seek read. These pages are in the cache, and a seek after the
    // first one costs only the comparisons of a binary search in each page.
    //
    // This cost of a comparison is about 10 times the cost that
    // [search_cpu_cost] has for the first seek. The cost of an IN term as a
    // filter ([CostModelParams::cpu_cost_per_where_step] for each value) is
    // too high by about the same factor, and the choice between the two
    // depends on their ratio. Thus the two stay as they are.
    let in_seeks = in_seeks_per_search(usable_constraint_refs);
    let comparisons_per_seek = tree_depth * index_info.rows_per_leaf_page.max(2.0).log2();
    let base_cost = estimate_index_cost(
        base_row_count,
        tree_depth,
        index_info,
        input_cardinality, // num_seeks = outer cardinality
        rows_per_seek,
        params,
        statement_tables,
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
            column_count: 2,
            covering: true,
            rows_per_leaf_page: 100.0,
        }
    }

    /// A statement that reads tables with `table_rows` rows.
    fn statement_tables(table_rows: &[f64], params: &CostModelParams) -> StatementTables {
        let rows = table_rows
            .iter()
            .map(|rows| RowCountEstimate::AnalyzeStats(*rows))
            .collect::<Vec<_>>();
        StatementTables::new(&rows, params)
    }

    /// The CPU cost of `searches` searches of a covering index of
    /// `index_rows` rows, each of which finds `rows_per_search` rows, in a
    /// statement with one table.
    fn cpu_cost(searches: f64, rows_per_search: f64, index_rows: f64) -> f64 {
        statement_tables(&[index_rows], &DEFAULT_PARAMS).searches_cpu_cost(
            searches,
            index_rows,
            &DEFAULT_PARAMS,
        ) + searches * rows_per_search * DEFAULT_PARAMS.cpu_cost_per_row
    }

    /// In a statement with one table, the first search costs
    /// `cpu_cost_per_seek` for a B-tree of each size, and each later search
    /// costs more for a B-tree with more rows. In a join, each search has
    /// the cost of its size.
    #[test]
    fn first_search_of_a_statement_with_one_table_costs_the_same_cpu_for_each_size() {
        let seek = DEFAULT_PARAMS.cpu_cost_per_seek;
        let one_table = statement_tables(&[1_000_000.0], &DEFAULT_PARAMS);
        let join = statement_tables(&[1_000_000.0, 1_000.0], &DEFAULT_PARAMS);
        for rows in [2.0, 1_000.0, 1_000_000.0] {
            assert_eq!(
                one_table.searches_cpu_cost(1.0, rows, &DEFAULT_PARAMS),
                seek
            );
            assert_eq!(
                one_table.searches_cpu_cost(0.5, rows, &DEFAULT_PARAMS),
                0.5 * seek
            );
            assert_eq!(
                join.searches_cpu_cost(1.0, rows, &DEFAULT_PARAMS),
                search_cpu_cost(rows, &DEFAULT_PARAMS)
            );
        }
        let three_searches = one_table.searches_cpu_cost(3.0, 1_000_000.0, &DEFAULT_PARAMS);
        assert!((three_searches - (seek + 2.0 * 2.0 * seek)).abs() < 1e-12);
        let three_searches = join.searches_cpu_cost(3.0, 1_000_000.0, &DEFAULT_PARAMS);
        assert!((three_searches - 3.0 * 2.0 * seek).abs() < 1e-12);
    }

    /// A search of 1,000 rows costs `cpu_cost_per_seek`, and the cost grows
    /// with the logarithm of the rows.
    #[test]
    fn search_of_more_rows_costs_more_cpu() {
        assert_eq!(LOG2_OF_ROWS_OF_SEEK_COST, ROWS_OF_SEEK_COST.log2());
        let seek = DEFAULT_PARAMS.cpu_cost_per_seek;
        let cost = |rows| search_cpu_cost(rows, &DEFAULT_PARAMS);
        assert!((cost(1_000.0) - seek).abs() < 1e-12);
        assert!((cost(1_000_000.0) - 2.0 * seek).abs() < 1e-12);
        assert!((cost(1_000_000_000.0) - 3.0 * seek).abs() < 1e-12);
        // A B-tree of one row or of no rows has a search of one comparison.
        assert_eq!(cost(0.0), cost(2.0));
        assert!(cost(2.0) > 0.0);
    }

    /// An index of 1,000 rows has 10 leaf pages. 10,000 searches read each
    /// of them one time, and the page above them one time.
    #[test]
    fn repeated_searches_read_each_page_of_a_small_index_one_time() {
        let cache = statement_tables(&[1_000.0], &DEFAULT_PARAMS);
        let cost = estimate_index_cost(
            1_000.0,
            2.0,
            covering_index(),
            10_000.0,
            1.0,
            &DEFAULT_PARAMS,
            cache,
        );
        let expected = 1.0 + 10.0 + cpu_cost(10_000.0, 1.0, 1_000.0) - DEFAULT_PARAMS.index_bonus;
        assert!((cost.0 - expected).abs() < 1e-9, "{} != {expected}", cost.0);
    }

    /// An index of 100,000 rows has 1,000 leaf pages. 10 searches read
    /// almost 10 different leaf pages, and the 3 pages above them one time.
    #[test]
    fn few_searches_of_a_large_index_read_a_leaf_page_each() {
        let cache = statement_tables(&[100_000.0], &DEFAULT_PARAMS);
        let cost = estimate_index_cost(
            100_000.0,
            4.0,
            covering_index(),
            10.0,
            1.0,
            &DEFAULT_PARAMS,
            cache,
        );
        let leaf_pages = 2.0 * 1_000.0 * 10.0 / (2.0 * 1_000.0 + 10.0);
        assert!(leaf_pages > 9.9 && leaf_pages < 10.0);
        let expected =
            3.0 + leaf_pages + cpu_cost(10.0, 1.0, 100_000.0) - DEFAULT_PARAMS.index_bonus;
        assert!((cost.0 - expected).abs() < 1e-9, "{} != {expected}", cost.0);
    }

    /// An index that does not have each column of the statement reads the
    /// rows of the table. Repeated searches read each page of the table one
    /// time when the table is in the cache, and each row needs a search of
    /// the table.
    #[test]
    fn repeated_searches_read_each_table_page_one_time() {
        let index = IndexInfo {
            covering: false,
            ..covering_index()
        };
        let cache = statement_tables(&[10_000.0], &DEFAULT_PARAMS);
        let cost =
            estimate_index_cost(10_000.0, 3.0, index, 1_000.0, 500.0, &DEFAULT_PARAMS, cache);
        let leaf_pages = 100.0;
        let table_pages = 10_000.0 / DEFAULT_PARAMS.rows_per_table_page;
        let table_searches = 999.0 * 500.0 * search_cpu_cost(10_000.0, &DEFAULT_PARAMS);
        let expected =
            2.0 + leaf_pages + table_pages + cpu_cost(1_000.0, 500.0, 10_000.0) + table_searches
                - DEFAULT_PARAMS.index_bonus;
        assert!((cost.0 - expected).abs() < 1e-6, "{} != {expected}", cost.0);
    }

    /// When only a part of the searches find rows, the cost counts the rows
    /// of these searches.
    #[test]
    fn seek_reads_the_rows_of_the_searches_that_find_rows() {
        let rows = RowCountEstimate::AnalyzeStats(100_000.0);
        let depth = estimate_btree_depth(100_000.0, DEFAULT_PARAMS.rows_per_table_page);
        let cache = statement_tables(&[100_000.0], &DEFAULT_PARAMS);
        let seek_cost = |searches_with_rows| {
            estimate_seek_cost(
                covering_index(),
                &[],
                &[],
                1_000.0,
                rows,
                depth,
                false,
                &DEFAULT_PARAMS,
                None,
                cache,
                searches_with_rows,
            )
        };
        let index_cost = |rows_per_seek| {
            estimate_index_cost(
                100_000.0,
                depth,
                covering_index(),
                1_000.0,
                rows_per_seek,
                &DEFAULT_PARAMS,
                cache,
            )
        };
        // Without constraints, the estimate of the index is each row.
        assert_eq!(seek_cost(1.0), index_cost(100_000.0));
        assert_eq!(seek_cost(0.01), index_cost(1_000.0));
        assert!(seek_cost(0.01) < seek_cost(1.0));
    }

    /// The 1,000 leaf pages of an index do not fit in a cache of 100 pages.
    /// 5,000 searches then read pages again that left the cache.
    #[test]
    fn searches_read_pages_again_when_the_index_is_larger_than_the_cache() {
        let small_cache_params = CostModelParams {
            effective_cache_pages: 100.0,
            ..DEFAULT_PARAMS.clone()
        };
        // The statement reads no table other than the table of the index,
        // whose pages do not count here: the index is the only B-tree.
        let cache = StatementTables {
            cache_pages: small_cache_params.effective_cache_pages,
            table_pages: 0.0,
            one_table: true,
        };
        let fetched = cache.pages_fetched(5_000.0, 1_000.0, 1_000.0);
        let fetches_that_fill_cache = 2.0 * 1_000.0 * 100.0 / (2.0 * 1_000.0 - 100.0);
        let expected = 100.0 + (5_000.0 - fetches_that_fill_cache) * 900.0 / 1_000.0;
        assert!((fetched - expected).abs() < 1e-9, "{fetched} != {expected}");
        assert!(fetched > 1_000.0);

        let large_cache = StatementTables {
            cache_pages: DEFAULT_PARAMS.effective_cache_pages,
            table_pages: 0.0,
            one_table: true,
        };
        assert_eq!(
            large_cache.pages_fetched(5_000.0, 1_000.0, 1_000.0),
            1_000.0
        );
    }

    /// The tables of a statement share the cache. A B-tree gets the part of
    /// the cache that its pages are of all pages.
    #[test]
    fn tables_of_a_statement_share_the_cache() {
        let params = CostModelParams {
            effective_cache_pages: 1_000.0,
            ..DEFAULT_PARAMS.clone()
        };
        // Two tables of 100,000 rows have 4,000 pages together.
        let cache = statement_tables(&[100_000.0, 100_000.0], &params);
        assert_eq!(cache.table_pages, 4_000.0);
        // An index of 1,000 pages gets 1,000 * 1,000 / 5,000 = 200 pages.
        let fetched = cache.pages_fetched(10_000.0, 1_000.0, 1_000.0);
        let fetches_that_fill_cache = 2.0 * 1_000.0 * 200.0 / (2.0 * 1_000.0 - 200.0);
        let expected = 200.0 + (10_000.0 - fetches_that_fill_cache) * 800.0 / 1_000.0;
        assert!((fetched - expected).abs() < 1e-9, "{fetched} != {expected}");
    }

    /// One search costs the same with each cache: the cache changes the cost
    /// of repeated searches only.
    #[test]
    fn one_search_does_not_depend_on_the_cache() {
        let small_cache_params = CostModelParams {
            effective_cache_pages: 1.0,
            ..DEFAULT_PARAMS.clone()
        };
        for rows_per_seek in [1.0, 100.0] {
            let costs = [&DEFAULT_PARAMS, &small_cache_params].map(|params| {
                estimate_index_cost(
                    100_000.0,
                    4.0,
                    covering_index(),
                    1.0,
                    rows_per_seek,
                    params,
                    statement_tables(&[100_000.0], params),
                )
            });
            assert_eq!(costs[0], costs[1]);
        }
    }

    /// A repeated scan of all rows of an index is not a search. A page that
    /// the scan read before costs the cache reuse factor, as in a repeated
    /// scan of a table.
    #[test]
    fn repeated_scan_of_all_rows_keeps_the_cache_reuse_factor() {
        let cache = statement_tables(&[100_000.0], &DEFAULT_PARAMS);
        let cost = estimate_index_cost(
            100_000.0,
            4.0,
            covering_index(),
            10.0,
            100_000.0,
            &DEFAULT_PARAMS,
            cache,
        );
        let pages_of_one_scan = 4.0 + 1_000.0;
        let expected = pages_of_one_scan * (1.0 + 9.0 * DEFAULT_PARAMS.cache_reuse_factor)
            + 10.0 * DEFAULT_PARAMS.cpu_cost_per_seek
            + 10.0 * 100_000.0 * DEFAULT_PARAMS.cpu_cost_per_row
            - DEFAULT_PARAMS.index_bonus;
        assert!((cost.0 - expected).abs() < 1e-6, "{} != {expected}", cost.0);
    }

    /// One search of an index that is not covering costs what it cost
    /// before: its table rows have no search cost. The table rows of a scan
    /// of all rows of the index have none for each number of scans.
    #[test]
    fn table_rows_of_one_search_and_of_a_scan_of_all_rows_have_no_search_cost() {
        let index = IndexInfo {
            covering: false,
            ..covering_index()
        };
        let cache = statement_tables(&[100_000.0], &DEFAULT_PARAMS);
        let cost = |searches, rows_per_seek| {
            estimate_index_cost(
                100_000.0,
                4.0,
                index,
                searches,
                rows_per_seek,
                &DEFAULT_PARAMS,
                cache,
            )
        };
        let table_pages = 100_000.0 / DEFAULT_PARAMS.rows_per_table_page;
        let bonus = DEFAULT_PARAMS.index_bonus;
        let row = DEFAULT_PARAMS.cpu_cost_per_row;
        let seek = DEFAULT_PARAMS.cpu_cost_per_seek;

        // One search that finds half of the rows.
        let one_search = 4.0 + 500.0 + table_pages / 2.0 + seek + 50_000.0 * row - bonus;
        assert!((cost(1.0, 50_000.0).0 - one_search).abs() < 1e-6);

        // Three scans of all rows: two of them read the pages of the index
        // from the cache.
        let reuse = DEFAULT_PARAMS.cache_reuse_factor;
        let three_scans = (4.0 + 1_000.0) * (1.0 + 2.0 * reuse)
            + 3.0 * table_pages
            + 3.0 * seek
            + 300_000.0 * row
            - bonus;
        assert!((cost(3.0, 100_000.0).0 - three_scans).abs() < 1e-6);

        // Three searches that find half of the rows: the rows of the two
        // later searches need a search of the table each.
        let search_cpu = search_cpu_cost(100_000.0, &DEFAULT_PARAMS);
        let three_searches = cost(3.0, 50_000.0).0;
        let without_table_searches = three_searches - 2.0 * 50_000.0 * search_cpu;
        let covering = estimate_index_cost(
            100_000.0,
            4.0,
            covering_index(),
            3.0,
            50_000.0,
            &DEFAULT_PARAMS,
            cache,
        );
        // The covering index reads no table pages. Each search reads the
        // table pages of half of the rows.
        let table_pages_read = cache.pages_fetched(3.0 * table_pages / 2.0, table_pages, 1_000.0);
        assert!((without_table_searches - (covering.0 + table_pages_read)).abs() < 1e-6);
    }

    /// In a join, the table rows of each search cost a search, also for one
    /// search: a join can start with a table of one row.
    #[test]
    fn table_rows_of_one_search_of_a_join_cost_a_search_each() {
        let index = IndexInfo {
            covering: false,
            ..covering_index()
        };
        let join = statement_tables(&[100_000.0, 10.0], &DEFAULT_PARAMS);
        let cost = estimate_index_cost(100_000.0, 4.0, index, 1.0, 50_000.0, &DEFAULT_PARAMS, join);
        let table_pages = 100_000.0 / DEFAULT_PARAMS.rows_per_table_page;
        let search_cpu = search_cpu_cost(100_000.0, &DEFAULT_PARAMS);
        let expected = 4.0
            + 500.0
            + table_pages / 2.0
            + search_cpu
            + 50_000.0 * (DEFAULT_PARAMS.cpu_cost_per_row + search_cpu)
            - DEFAULT_PARAMS.index_bonus;
        assert!((cost.0 - expected).abs() < 1e-6, "{} != {expected}", cost.0);
    }

    #[test]
    fn lower_cache_reuse_factor_reduces_repeated_scan_cost() {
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
    }
}
