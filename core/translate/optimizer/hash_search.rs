//! The choice of a hash search for a table of a join. See [HashSearch].
//!
//! The direction of the join (a hash table on the new table, and one search
//! for each row of the tables before it) and the parts of its cost are those
//! of a hash join of PostgreSQL with a base table as the inner side.
//! `initial_cost_hashjoin` and `final_cost_hashjoin` in
//! `src/backend/optimizer/path/costsize.c` count the cost of the inner path,
//! the insert of each inner row, the hash of each outer row, and the work for
//! each pair of rows that the join gives. The unit costs are measured on this
//! engine (see `hash_search_*` in [CostModelParams]).
//!
//! PostgreSQL selects the hash join from the estimate of the outer rows.
//! Here, the statement selects at run time ([HashSearchBuildRule]): the
//! optimizer gives a hash search to each table of the selected plan that
//! can have one ([attach_hash_searches]), and the statement builds the hash
//! table when the searches of the table have cost as much as the build.
//! Thus the join order search does not see the hash searches, and the plan
//! is the plan without them.

use smallvec::SmallVec;

use super::{
    access_method::{AccessMethod, AccessMethodParams},
    cardinality::JoinCardinality,
    constraints::RangeConstraintRef,
    cost::{search_cpu_cost, RowCountEstimate},
    cost_params::CostModelParams,
    join::{JoinN, JoinPlanningContext, WhereTermsInfo},
};
use crate::schema::{Index, Table};
use crate::translate::expr::{
    expr_is_volatile, expr_references_any_subquery, expression_can_fail_on_input,
};
use crate::translate::expr_context::ExprContext;
use crate::translate::optimizer::constraints::BinaryExprSide;
use crate::translate::plan::{
    HashJoinKey, HashSearch, IterationDirection, JoinInfo, JoinOrigin, JoinedTable, SubqueryState,
    WhereTerm,
};
use crate::translate::planner::TableMask;
use crate::vdbe::affinity::Affinity;
use crate::vdbe::hash_table::{value_budget_size, DEFAULT_MEM_BUDGET, ENTRY_HEADER_SIZE};
use crate::vdbe::insn::HashSearchBuildRule;
use crate::{types::ValueRef, Result};

/// The bytes that the memory budget of a hash table counts for a text or a
/// blob of a column without column statistics. A decision of this
/// implementation: without statistics, the engine does not know the length
/// of the values.
const TEXT_BYTES_WITHOUT_STATISTICS: f64 = 32.0;

/// The other access of a table with a hash search that the statement builds
/// at run time.
enum OtherAccess {
    /// A scan of each row of the table for each row of the tables before.
    Scan,
    /// A search of the rowid or of an index.
    Search,
}

/// What a hash search of one table needs that does not depend on the tables
/// before it in the join order.
pub(super) struct HashSearchTable {
    /// The terms that can be a key of the hash table. Each term makes a
    /// value of the table equal to a value of one other table.
    key_terms: SmallVec<[KeyTerm; 2]>,
    /// The positions of the WHERE terms that the build applies to each row of
    /// the table.
    prefilter: Vec<usize>,
    /// The cost of the build: one scan of the table, the `prefilter` terms for
    /// each row, and the insert of each row that passes them. The pages of
    /// the table have the cost of a page that the page cache does not have
    /// and that the file cache of the operating system has.
    build_cost: f64,
    /// The number of rows of the table.
    base_rows: f64,
}

/// A term that can be a key of the hash table of a table.
struct KeyTerm {
    key: HashJoinKey,
    /// The position of the other table that the term reads.
    other_table: usize,
}

impl HashSearchTable {
    /// What a hash search of the table at position `table_number` needs, or
    /// `None` if the table cannot have a hash search.
    ///
    /// The conditions are decisions of this implementation, except the rules
    /// for the terms of the build, which are those of the automatic index
    /// (`autoindex_prefilter`).
    pub(super) fn new(
        planning_context: &JoinPlanningContext,
        where_terms: &WhereTermsInfo,
        cardinality: &JoinCardinality,
        joined_tables: &[JoinedTable],
        table_number: usize,
        base_rows: RowCountEstimate,
    ) -> Result<Option<Self>> {
        let JoinPlanningContext {
            table_references,
            subqueries,
            where_clause,
            analyze_stats,
            resolver,
            params,
            ..
        } = *planning_context;
        let table = &joined_tables[table_number];
        // Without the row count of ANALYZE, the size of the hash table is a
        // guess.
        let RowCountEstimate::AnalyzeStats(base_rows) = base_rows else {
            return Ok(None);
        };
        // The build reads the rowid of each row.
        let Table::BTree(btree) = &table.table else {
            return Ok(None);
        };
        if !btree.has_rowid || table.indexed.is_some() || table.row_filter.is_some() {
            return Ok(None);
        }
        // The loop of a table with a hash search has two ways to give a row
        // to its body. A semi join, an anti join, the pass for the rows of
        // the right table of a RIGHT or FULL JOIN, a merged column of USING
        // and a LATERAL subquery are not tested with that.
        let refused_join = |join_info: &JoinInfo| {
            join_info.keeps_right_rows()
                || join_info.is_semi_or_anti()
                || !join_info.using.is_empty()
        };
        if table.join_info.as_ref().is_some_and(refused_join)
            || joined_tables
                .iter()
                .any(|table| table.join_info.as_ref().is_some_and(|info| info.lateral))
        {
            return Ok(None);
        }
        // A correlated subquery reads the row of the table. That is not
        // tested with a cursor that reads a hash table.
        let read_by_correlated_subquery = subqueries
            .iter()
            .filter(|subquery| subquery.correlated)
            .filter_map(|subquery| match &subquery.state {
                SubqueryState::Unevaluated { plan } => Some(plan),
                _ => None,
            })
            .flatten()
            .flat_map(|plan| plan.used_outer_query_ref_ids())
            .any(|table_id| table_id == table.internal_id);
        if read_by_correlated_subquery {
            return Ok(None);
        }
        let used_columns = || {
            table
                .columns()
                .iter()
                .enumerate()
                .filter(|(position, _)| table.column_is_used(*position))
        };
        if used_columns()
            .any(|(_, column)| column.is_virtual_generated() || column.array_dimensions() > 0)
        {
            return Ok(None);
        }

        let is_outer_join = table.join_info.as_ref().is_some_and(JoinInfo::is_outer);
        let context = ExprContext::new(Some(table_references), resolver);
        let mut key_terms = SmallVec::new();
        for (position, (term, info)) in where_clause.iter().zip(&where_terms.terms).enumerate() {
            let Some((left, right, _)) = info.equal_tables else {
                continue;
            };
            let (build_side, other_table) = if left == table.internal_id {
                (BinaryExprSide::Lhs, right)
            } else if right == table.internal_id {
                (BinaryExprSide::Rhs, left)
            } else {
                continue;
            };
            let Some(other_number) = joined_tables
                .iter()
                .position(|other| other.internal_id == other_table)
            else {
                continue;
            };
            if other_number == table_number
                || term.consumed
                || !term_runs_in_the_loop_of(term, table, is_outer_join)
                // The build makes the key of rows that no search finds.
                || expression_can_fail_on_input(&term.expr, &context)
            {
                continue;
            }
            key_terms.push(KeyTerm {
                key: HashJoinKey {
                    where_clause_idx: position,
                    build_side,
                },
                other_table: other_number,
            });
        }
        if key_terms.is_empty() {
            return Ok(None);
        }

        let mut prefilter = Vec::new();
        let mut prefilter_steps = 0;
        let mut each_own_term_is_in_the_build = true;
        for (position, (term, info)) in where_clause.iter().zip(&where_terms.terms).enumerate() {
            if term.consumed || !info.table_mask.is_only(table_number) {
                continue;
            }
            if term_runs_in_the_loop_of(term, table, is_outer_join)
                && !info.reads_an_outer_query(term, table_references, subqueries)?
                && !expr_references_any_subquery(&term.expr)
                // The build reads rows that no search finds. A term that can
                // fail must not run for them. The build runs a term one time
                // for each row, and the loop of the table runs it one time
                // for each search that finds the row, so a volatile term
                // stays in the loop.
                && !expression_can_fail_on_input(&term.expr, &context)
                && !expr_is_volatile(&term.expr, resolver)?
            {
                prefilter.push(position);
                prefilter_steps += info.extra_steps;
            } else {
                each_own_term_is_in_the_build = false;
            }
        }

        // The number of rows in the hash table. When a term of the table does
        // not run in the build, the estimate is each row of the table, which
        // is the largest possible number.
        let build_rows = if each_own_term_is_in_the_build {
            cardinality.rows_of_table(table_number)?.min(base_rows)
        } else {
            base_rows
        };
        let column_bytes = |column: &crate::schema::Column| -> f64 {
            analyze_stats
                .column_stats(table.table.name(), column)
                .and_then(|stats| stats.mean_budget_bytes())
                .unwrap_or_else(|| match column.affinity() {
                    Affinity::Integer | Affinity::Real | Affinity::Numeric => {
                        value_budget_size(ValueRef::from_i64(0)) as f64
                    }
                    Affinity::Text | Affinity::Blob | Affinity::None => {
                        TEXT_BYTES_WITHOUT_STATISTICS
                    }
                })
        };
        // An entry has each used column as payload, and the keys. A key is
        // most times one of these columns, so it counts as the mean column.
        let payload_bytes: f64 = used_columns().map(|(_, column)| column_bytes(column)).sum();
        let used_column_count = used_columns().count().max(1) as f64;
        let entry_bytes =
            ENTRY_HEADER_SIZE as f64 + payload_bytes + payload_bytes / used_column_count;
        if build_rows * entry_bytes > DEFAULT_MEM_BUDGET as f64 {
            return Ok(None);
        }

        let prefilter_and_insert_cost =
            base_rows * prefilter_steps as f64 * params.cpu_cost_per_where_step
                + build_rows * params.hash_search_build_row_cost;
        Ok(Some(Self {
            key_terms,
            prefilter,
            // The optimizer does not know the number of pages of a table.
            // It takes the same number of rows for each page as the cost of
            // a scan does.
            build_cost: base_rows * params.cpu_cost_per_row
                + prefilter_and_insert_cost
                + (base_rows / params.rows_per_table_page).max(1.0)
                    * params.hash_search_page_read_cost,
            base_rows,
        }))
    }

    /// The hash search of the table after the tables of `lhs_mask`, which the
    /// statement builds when the searches with `other` have cost as much as
    /// the build. `None` if no term makes a value of the table equal to a
    /// value of one of these tables.
    ///
    /// `input_rows` is the estimate of the rows of the tables of `lhs_mask`,
    /// and `output_rows` is the estimate of the rows of their join with the
    /// table.
    ///
    /// The rule for the moment of the build measures the cost of the
    /// searches of the rowid or of an index: the statement counts their page
    /// reads and their searches from the root page ([HashSearchBuildRule]).
    /// These are the times of one search with its row on tables of the IMDB
    /// data, in microseconds, with a page cache of 2,000 pages:
    ///
    /// ```text
    /// access          values in     rows of the table   B-tree   hash table
    /// index and row   no order      901,000             1.31     0.34
    /// index and row   no order      1,380,000           1.51     0.35
    /// index and row   order         901,000             0.26     0.18
    /// index and row   order         1,380,000           0.27     0.25
    /// rowid           no order      2,500,000           1.15
    /// rowid           order         2,500,000           0.17
    /// rowid           no order      235,000             0.28     0.23
    /// ```
    ///
    /// A search for a value of the leaf page that the cursor is on takes
    /// about the time of a search of the hash table. A search from the root
    /// page takes more, and a page that is not in the page cache takes 0.8
    /// microseconds more. The optimizer does not know the order of the
    /// values that the statement searches for, nor which pages stay in the
    /// page cache, so the rule does not estimate these two costs.
    fn with_build_at_run_time(
        &self,
        lhs_mask: &TableMask,
        input_rows: f64,
        output_rows: f64,
        other: OtherAccess,
        params: &CostModelParams,
    ) -> Option<HashSearch> {
        // The keys: the terms that make a value of the table equal to a
        // value of one of the tables before.
        let keys: Vec<HashJoinKey> = self
            .key_terms
            .iter()
            .filter(|term| lhs_mask.get(term.other_table))
            .map(|term| term.key)
            .collect();
        if keys.is_empty() {
            return None;
        }
        let units = |cost: f64| (cost * HashSearchBuildRule::COST_UNIT).round() as u64;
        // The statement does not measure the steps of the WHERE terms of the
        // rows of the other access, so the rule leaves out those of the rows
        // of the hash table too.
        let hash_search_cost = units(
            params.hash_search_probe_cost
                + rows_of_search(input_rows, output_rows) * params.hash_search_match_cost,
        );
        let other_search_cost = match other {
            // A scan reads each row of the table for one row of the tables
            // before. The statement does not measure that work.
            OtherAccess::Scan => {
                let scan_cost = units(self.base_rows * params.cpu_cost_per_row);
                // A scan of a table of a few rows costs less than a search
                // of a hash table.
                if scan_cost <= hash_search_cost {
                    return None;
                }
                scan_cost
            }
            OtherAccess::Search => 0,
        };
        let build_rule = HashSearchBuildRule {
            // A rule with a build cost of 0 builds for the first search.
            build_cost: units(self.build_cost).max(1),
            other_search_cost,
            hash_search_cost,
            page_read_cost: units(params.hash_search_page_read_cost),
            // The table and its indexes have the same number of entries.
            root_search_cost: units(search_cpu_cost(self.base_rows, params)),
        };
        Some(HashSearch {
            keys,
            prefilter: self.prefilter.clone(),
            mem_budget: DEFAULT_MEM_BUDGET,
            build_rule,
            other_checks: Vec::new(),
            hash_checks: Vec::new(),
            key_labels: Vec::new(),
        })
    }
}

/// The estimate of the rows that one search gives.
fn rows_of_search(input_rows: f64, output_rows: f64) -> f64 {
    if input_rows > 0.0 {
        output_rows / input_rows
    } else {
        1.0
    }
}

/// Gives a hash search to each table of `plan` that can have one: the
/// statement builds the hash table when the searches of the table have cost
/// as much as the build ([HashSearchBuildRule]).
///
/// `base_table_rows` has the row count of each table of the statement, and
/// `initial_input_rows` is the number of times that the statement runs the
/// join.
///
/// The hash table gives the rows of one search in the order of the rowid,
/// because the build reads the table in that order. A table gets a hash
/// search only when its access method gives the rows of one search in the
/// same order. Thus the moment of the build does not change the rows of the
/// statement or their order, and the plan keeps each property that it has
/// without the hash search.
pub(super) fn attach_hash_searches(
    planning_context: &JoinPlanningContext,
    cardinality: &JoinCardinality,
    base_table_rows: &[RowCountEstimate],
    plan: &JoinN,
    access_methods_arena: &mut [AccessMethod],
    initial_input_rows: f64,
) -> Result<()> {
    let JoinPlanningContext {
        table_references,
        subqueries,
        where_clause,
        params,
        resolver,
        ..
    } = *planning_context;
    let joined_tables = table_references.joined_tables();
    // A hash search joins a table to the tables before it, and it needs the
    // row count of ANALYZE of its table. Most statements stop here.
    if plan.data.len() < 2
        || resolver.no_hash_search
        || !base_table_rows
            .iter()
            .any(|rows| matches!(rows, RowCountEstimate::AnalyzeStats(_)))
    {
        return Ok(());
    }
    // A hash join stores the rows of the tables before it, and it reads
    // their cursors again when it gives a stored row back. A cursor that
    // reads a hash table cannot go back to an earlier row, so a table before
    // a hash join has no hash search.
    let first_position = plan
        .data
        .iter()
        .rposition(|(_, access_method)| {
            matches!(
                access_methods_arena[*access_method].params,
                AccessMethodParams::HashJoin { .. }
            )
        })
        .map_or(1, |hash_join| hash_join + 1);
    let where_terms = WhereTermsInfo::new(
        where_clause,
        table_references,
        subqueries,
        resolver,
        joined_tables.len(),
    )?;
    let mut lhs_mask = TableMask::default();
    let mut input_rows = initial_input_rows;
    for (position, (table_number, access_method)) in plan.data.iter().enumerate() {
        let output_rows = plan.prefix_cardinalities[position];
        if let (
            true,
            AccessMethodParams::BTreeTable {
                hash_search,
                build_index: false,
                index,
                constraint_refs,
                iter_dir: IterationDirection::Forwards,
            },
        ) = (
            position >= first_position,
            &mut access_methods_arena[*access_method].params,
        ) {
            // The cursor of an index gives each column of the index from the
            // entry of the hash table. An entry has no value of an
            // expression.
            let index_has_expression = index
                .as_ref()
                .is_some_and(|index| index.columns.iter().any(|column| column.expr.is_some()));
            // A search of a partial index gives only rows that pass the
            // condition of the index, so the loop of the table does not test
            // the terms of that condition. The hash table comes from a scan
            // of the table, and the loop would have to test these terms on
            // each of its rows. They can read a column that the loop does
            // not have: the index can have each column that the rest of the
            // statement reads, and then the cursor of the table is not open.
            let index_is_partial = index
                .as_ref()
                .is_some_and(|index| index.where_clause.is_some());
            // A key with an IN column runs the search one time for each
            // value of the IN list. The loop of these values does not end
            // when the cursor reads the hash table.
            let has_in_key = constraint_refs.iter().any(|cref| cref.is_in_key());
            let other = if index_has_expression || index_is_partial || has_in_key {
                None
            } else if constraint_refs.is_empty() {
                // A scan of an index gives the order of the index.
                index.is_none().then_some(OtherAccess::Scan)
            } else {
                search_gives_rows_in_rowid_order(index.as_deref(), constraint_refs)
                    .then_some(OtherAccess::Search)
            };
            if let Some(other) = other {
                let hash_search_table = HashSearchTable::new(
                    planning_context,
                    &where_terms,
                    cardinality,
                    joined_tables,
                    *table_number,
                    base_table_rows[*table_number],
                )?;
                *hash_search = hash_search_table
                    .and_then(|table| {
                        table.with_build_at_run_time(
                            &lhs_mask,
                            input_rows,
                            output_rows,
                            other,
                            params,
                        )
                    })
                    .map(Box::new);
            }
        }
        lhs_mask.set(*table_number)?;
        input_rows = output_rows;
    }
    Ok(())
}

/// Whether one search of `index`, or of the table when `index` is `None`,
/// with the keys `constraint_refs` gives its rows in the order of the rowid.
/// The search reads forwards.
fn search_gives_rows_in_rowid_order(
    index: Option<&Index>,
    constraint_refs: &[RangeConstraintRef],
) -> bool {
    match index {
        None => true,
        // The entries of an index that are equal in each column have the
        // order of the rowid. A range of a column gives the order of that
        // column.
        Some(index) => {
            constraint_refs.len() == index.columns.len()
                && constraint_refs.iter().all(|cref| {
                    cref.eq.is_some() && cref.lower_bound.is_none() && cref.upper_bound.is_none()
                })
        }
    }
}

/// Whether `term`, which reads `table`, is a condition of the rows of `table`
/// in its loop, so that a row of the table that fails it is never a part of
/// a result row.
///
/// For the right table of an outer join, only the terms of its own ON clause
/// are such conditions: a term of the WHERE clause runs after the row with
/// NULL values is made. A term of the ON clause of a different outer join
/// belongs to the loop of that join.
fn term_runs_in_the_loop_of(term: &WhereTerm, table: &JoinedTable, is_outer_join: bool) -> bool {
    match term.origin.join_origin() {
        Some(JoinOrigin::Outer(owner)) => is_outer_join && owner == table.internal_id,
        Some(JoinOrigin::Anti(_)) => false,
        Some(JoinOrigin::Inner(_)) | None => {
            !is_outer_join && term.origin.table_function_table().is_none()
        }
    }
}
