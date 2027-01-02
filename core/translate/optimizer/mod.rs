use super::{
    emitter::Resolver,
    expr_context::{ExprContext, ExprProperties, TableMetadata},
    plan::{
        DeletePlan, Distinctness, GroupBy, InSeekSource, IterationDirection, JoinInfo,
        JoinOrderMember, JoinOrigin, JoinType, JoinedTable, MinMaxDef, MultiIndexBranch,
        MultiIndexScanOp, Operation, Plan, Search, SeekDef, SeekKey, SelectPlan, SetOperation,
        SimpleAggregate, TablePlanEstimate, TableReferences, UnmatchedRightRowsPlan, UpdatePlan,
        WhereTerm, WhereTermOrigin,
    },
};
use crate::alloc::{TursoIteratorExt, TursoVecExt};
use crate::ast::{self, Expr, SortOrder, SubqueryType, TableInternalId, TriggerEvent};
use crate::ast::{RefAct, ResolveType};
use crate::column_stats::selectivity::{groups_of_query, groups_of_table};
use crate::dialect::{ClauseKind, DialectTyper};
use crate::schema::ident::Ident;
use crate::schema::GeneratedType;
use crate::translate::plan::{BitSet, ColumnMask, MultiIndexBranchAccess};
use crate::translate::planner::{table_mask_from_expr, TableMask};
use crate::translate::select::{clause_visibility, sort_term_is_name};
use crate::translate::stmt_journal::{any_effective_replace, update_checks_fks};
use crate::{
    function::{AggFunc, Deterministic, Func},
    index_method::{IndexMethodAttachment, IndexMethodCostContext, IndexMethodCostEstimate},
    namespace::NamespaceId,
    numeric::Numeric,
    schema::{
        BTreeCharacteristics, BTreeTable, Column, Index, IndexColumn, Schema, Table, ROWID_SENTINEL,
    },
    stats::STATS_TABLE,
    translate::{
        expr::{
            bind_and_rewrite_expr, expr_references_any_subquery, expr_references_outer_query,
            expr_references_subquery_id, expression_can_fail_on_input, skip_parens_and_collate,
            walk_expr, BindScope, WalkControl,
        },
        expression_index::index_expression_position,
        insert::ROWID_COLUMN,
        optimizer::{
            access_method::{AccessMethod, AccessMethodParams, AccessMethodSearch},
            constraints::{
                ConstraintUseCandidate, RangeConstraintRef, SeekRangeConstraint, TableConstraints,
            },
            cost::RowCountEstimate,
            multi_index::{MultiIndexBranchAccessParams, MultiIndexBranchParams},
            order::OrderTarget,
        },
        plan::{
            DmlSafetyReason, EphemeralRowidMode, HashJoinOp, IndexMethodQuery, JoinOrder,
            NameSource, NonFromClauseSubquery, QueryDestination, ResultSetColumn, Scan,
            SeekKeyComponent, SubqueryOrigin, SubqueryState, WriteSetPlan,
        },
        trigger_exec::{has_triggers_including_temp, UpdatedColumns},
    },
    types::SeekOp,
    util::{
        count_fts_column_args, exprs_are_equivalent, try_capture_parameters,
        try_capture_parameters_column_agnostic,
    },
    vdbe::{
        affinity::Affinity,
        builder::{CursorKey, CursorType, ProgramBuilder},
    },
    LimboError, Result,
};
use crate::{turso_assert, turso_assert_eq, turso_debug_assert, turso_soft_unreachable};
use cardinality::JoinCardinality;
use column_selectivity::ColumnEstimate;
use constraints::{
    add_implied_column_equalities, constraints_from_where_clause, null_test, partial_index,
    partial_index_predicate_terms, table_constraints_from_where_clause, Constraint,
};
use cost::{estimate_scan_cost, estimate_sort_cpu_cost, Cost, StatementTables, TableRows};
use hash_search::attach_hash_searches;
use join::{
    compute_best_join_order_with_context, count_subquery_calls_for_plan, BestJoinOrderResult,
    CorrelatedSubqueryEstimate, JoinN, JoinPlanningContext, JOIN_TABLES_INLINE,
};
use lift_common_subexpressions::rewrite_or_terms;
use order::{
    compute_order_target, plan_groups_equal_keys, plan_satisfies_order_target,
    simple_aggregate_order_target, EliminatesSortBy, OrderTargetPurpose,
};
use rustc_hash::FxHashMap as HashMap;
use smallvec::SmallVec;
use std::{
    cmp::Ordering,
    collections::{BTreeSet, VecDeque},
    sync::Arc,
};
use turso_ext::{ConstraintInfo, ConstraintUsage};

pub(crate) mod access_method;
mod cardinality;
mod column_selectivity;
pub(crate) mod constraints;
pub(crate) mod cost;
mod cost_params;
mod hash_search;
pub(crate) mod join;
mod lift_common_subexpressions;
pub(crate) mod multi_index;
pub(crate) mod order;
pub(crate) mod unnest;
mod untyped_nodes;

/// One option of `PRAGMA optimizer_options`. The pragma holds a list of
/// these names, so a new switch of the optimizer needs a new name here and
/// not a new pragma. The list is empty by default.
#[derive(Clone, Copy, Debug, PartialEq, Eq, strum::EnumIter, strum::EnumString, strum::Display)]
#[strum(serialize_all = "snake_case", ascii_case_insensitive)]
pub(super) enum OptimizerOption {
    /// The optimizer does not use the statistics of columns that ANALYZE
    /// collects with an option of `PRAGMA analyze_options`. Each estimate is
    /// then the estimate of a database without these statistics.
    IgnoreColumnStats,
    /// The optimizer gives no hash search to a table of a join
    /// ([crate::translate::plan::HashSearch]).
    NoHashSearch,
}

impl crate::connection::ListedOption for OptimizerOption {
    const SUBJECT: &'static str = "optimizer";

    fn setting(self) -> crate::connection::CompiledSetting {
        match self {
            Self::IgnoreColumnStats => {
                crate::connection::CompiledSetting::OptimizerIgnoreColumnStats
            }
            Self::NoHashSearch => crate::connection::CompiledSetting::OptimizerNoHashSearch,
        }
    }
}

pub(super) use untyped_nodes::debug_assert_no_untyped_nodes;

#[derive(Debug, Default)]
pub(super) struct AvailableIndexes {
    indexes_by_table_id: HashMap<TableInternalId, VecDeque<Arc<Index>>>,
}

impl AvailableIndexes {
    fn for_table_references(resolver: &Resolver, table_references: &TableReferences) -> Self {
        let indexes_by_table_id: HashMap<TableInternalId, VecDeque<Arc<Index>>> = table_references
            .joined_tables()
            .iter()
            .filter(|jt| Self::table_can_have_indexes(jt))
            .filter_map(|jt| {
                let indexes: VecDeque<_> =
                    resolver.with_schema(jt.namespace.database_id, |schema| {
                        schema
                            .indices_including_backing(jt.namespace.id, &jt.table.legacy_name_ref())
                            .cloned()
                            .collect()
                    });
                if indexes.is_empty() {
                    return None;
                }
                Some((jt.internal_id, indexes))
            })
            .collect();

        Self {
            indexes_by_table_id,
        }
    }

    /// Whether the planner uses the indexes of `table`. Only b-tree tables and
    /// virtual tables can have indexes, and not a b-tree table without rowid.
    fn table_can_have_indexes(table: &JoinedTable) -> bool {
        matches!(table.table, Table::BTree(_) | Table::Virtual(_))
            && table.btree().is_none_or(|btree| btree.has_rowid)
    }

    pub(super) fn indexes_for_table(
        &self,
        table_id: TableInternalId,
    ) -> Option<&VecDeque<Arc<Index>>> {
        self.indexes_by_table_id.get(&table_id)
    }

    fn btree_indexes_for_column(
        &self,
        table_id: TableInternalId,
        column_pos: usize,
    ) -> impl Iterator<Item = &Index> {
        self.indexes_for_table(table_id)
            .into_iter()
            .flat_map(|indexes| indexes.iter())
            .filter(move |index| {
                index.index_method.is_none()
                    && index.column_table_pos_to_index_pos(column_pos) == Some(0)
            })
            .map(Arc::as_ref)
    }

    fn btree_index_by_name(
        &self,
        rules: &dyn crate::schema::ident::IdentRules,
        table_id: TableInternalId,
        index_name: &str,
    ) -> Option<Arc<Index>> {
        self.indexes_for_table(table_id)?
            .iter()
            .find(|index| {
                crate::schema::ident::same(rules, &index.name, index_name)
                    && index.index_method.is_none()
            })
            .cloned()
    }

    #[cfg(test)]
    fn insert_for_table_name(
        &mut self,
        joined_tables: &[JoinedTable],
        table_name: &str,
        indexes: VecDeque<Arc<Index>>,
    ) {
        let table_ref = joined_tables
            .iter()
            .find(|table_ref| table_ref.table.name().eq_ignore_ascii_case(table_name))
            .expect("test table should exist");
        self.indexes_by_table_id
            .insert(table_ref.internal_id, indexes);
    }

    #[cfg(test)]
    fn push_front_for_table_name(
        &mut self,
        joined_tables: &[JoinedTable],
        table_name: &str,
        index: Arc<Index>,
    ) {
        let table_ref = joined_tables
            .iter()
            .find(|table_ref| table_ref.table.name().eq_ignore_ascii_case(table_name))
            .expect("test table should exist");
        self.indexes_by_table_id
            .entry(table_ref.internal_id)
            .or_default()
            .push_front(index);
    }
}

/// A candidate index method that could be used for table access in a join query.
/// This struct captures all information needed to construct an IndexMethodQuery
/// operation, allowing the DP join ordering algorithm to consider custom index
/// methods alongside BTree indexes.
#[derive(Debug, Clone)]
pub struct IndexMethodCandidate {
    /// Index of the table in the joined_tables list
    table_idx: usize,
    /// The index that defines this index method
    pub index: Arc<Index>,
    /// Pattern index from the index method definition that matched
    pattern_idx: usize,
    /// Arguments captured from pattern matching
    arguments: Vec<ast::Expr>,
    /// Mapping from synthetic column IDs to pattern column IDs for covered columns
    covered_columns: HashMap<usize, usize>,
    /// Index in WHERE clause that was covered by this pattern (if any)
    where_covered: Option<usize>,
    /// Cost estimate from the index method
    cost_estimate: Option<IndexMethodCostEstimate>,
}

impl IndexMethodCandidate {
    /// Build the IndexMethodQuery operation from this candidate
    fn to_query(&self) -> IndexMethodQuery {
        IndexMethodQuery {
            index: self.index.clone(),
            pattern_idx: self.pattern_idx,
            arguments: self.arguments.clone(),
            covered_columns: self.covered_columns.clone(),
        }
    }
}

/// Result of successfully matching an index method pattern against a query.
/// This intermediate struct allows both `collect_index_method_candidates` and
/// `optimize_table_access_with_custom_modules` to share pattern matching logic.
#[derive(Debug, Clone)]
struct IndexMethodPatternMatch {
    /// Pattern index from the index method definition that matched
    pattern_idx: usize,
    /// Parameters captured from pattern matching (positional placeholders)
    parameters: HashMap<i32, ast::Expr>,
    /// Index in WHERE clause that was covered by this pattern (if any)
    where_covered: Option<usize>,
    /// Whether the pattern explicitly handles ORDER BY
    pattern_has_order_by: bool,
    /// Whether the pattern explicitly handles LIMIT
    pattern_has_limit: bool,
    /// Pattern result columns (needed for covered columns calculation)
    pattern_columns: Vec<ast::ResultColumn>,
}

pub(super) fn plan_index_method_predicate<'a>(
    term: &WhereTerm,
    table_references: &'a TableReferences,
    resolver: &Resolver,
) -> Option<(&'a JoinedTable, IndexMethodQuery)> {
    // The condition emitter asks this for each WHERE term, and most tables
    // have no index method. So this reads only the index methods of each
    // table, and not all the indexes of all the tables as
    // [AvailableIndexes::for_table_references] does.
    for table in table_references.joined_tables() {
        for index in &index_method_indexes(table, resolver) {
            let Some(module) = &index.index_method else {
                unreachable!("the filter keeps only the indexes with an index method");
            };
            for (pattern_idx, pattern) in module.definition().patterns.iter().enumerate() {
                let Some(matched) = try_match_index_method_pattern(
                    pattern,
                    table,
                    std::slice::from_ref(term),
                    &[],
                    &None,
                    &None,
                    pattern_idx,
                    true,
                    resolver,
                ) else {
                    continue;
                };
                if matched.where_covered.is_none() {
                    continue;
                }
                return Some((
                    table,
                    IndexMethodQuery {
                        index: index.clone(),
                        pattern_idx,
                        arguments: sorted_arguments_from_parameters(&matched.parameters),
                        covered_columns: HashMap::default(),
                    },
                ));
            }
        }
    }
    None
}

/// Whether a table of `table_references` has an index that
/// [plan_index_method_predicate] can use.
pub(super) fn any_table_has_index_method(
    table_references: &TableReferences,
    resolver: &Resolver,
) -> bool {
    table_references
        .joined_tables()
        .iter()
        .any(|table| !index_method_indexes(table, resolver).is_empty())
}

/// The indexes of `table` that have an index method, without the B-tree
/// indexes that back them, in the order of the schema. These are the indexes
/// of [AvailableIndexes::for_table_references] that have an index method.
fn index_method_indexes(table: &JoinedTable, resolver: &Resolver) -> Vec<Arc<Index>> {
    if !AvailableIndexes::table_can_have_indexes(table) {
        return Vec::new();
    }
    resolver.with_schema(table.namespace.database_id, |schema| {
        schema
            .indices_including_backing(table.namespace.id, &table.table.legacy_name_ref())
            .filter(|index| index.index_method.is_some() && !index.is_backing_btree_index())
            .cloned()
            .collect()
    })
}

/// Try to match an index method pattern against a query's clauses.
#[expect(clippy::too_many_arguments)]
fn try_match_index_method_pattern(
    pattern: &ast::Select,
    table: &JoinedTable,
    query_where_terms: &[WhereTerm],
    order_by: &[(Box<ast::Expr>, SortOrder, Option<crate::ast::NullsOrder>)],
    limit: &Option<Box<Expr>>,
    offset: &Option<Box<Expr>>,
    pattern_idx: usize,
    soft_bind_errors: bool,
    resolver: &Resolver,
) -> Option<IndexMethodPatternMatch> {
    if pattern.with.is_some() || !pattern.body.compounds.is_empty() {
        return None;
    }

    let ast::OneSelect::Select {
        columns,
        from: Some(ast::FromClause { select, joins }),
        distinctness: None,
        where_clause,
        group_by: None,
        window_clause,
    } = &pattern.body.select
    else {
        if soft_bind_errors {
            return None;
        }
        panic!("unexpected select pattern body");
    };

    if !window_clause.is_empty() || !joins.is_empty() {
        return None;
    }

    let ast::SelectTable::Table(name, _, _) = select.as_ref() else {
        if soft_bind_errors {
            return None;
        }
        panic!("unexpected from clause");
    };

    if name.name.as_str() != table.table.legacy_name_ref() {
        return None;
    }

    let pattern_has_order_by = !pattern.order_by.is_empty();
    let pattern_has_limit = pattern.limit.is_some();
    let pattern_offset = pattern.limit.as_ref().and_then(|x| x.offset.as_ref());

    // The checks of ORDER BY, LIMIT, OFFSET and of the number of WHERE terms
    // below do not need the bound pattern, and most patterns of an index fail
    // them. So they come before the copy and the binding of the pattern.

    // If pattern has ORDER BY or LIMIT, ORDER BY must match exactly
    if (pattern_has_order_by || pattern_has_limit) && order_by.len() != pattern.order_by.len() {
        return None;
    }

    // A pattern with LIMIT or OFFSET needs a query with it, and a pattern
    // with LIMIT but no OFFSET does not serve a query with OFFSET.
    if (pattern_has_limit && limit.is_none())
        || (pattern_offset.is_some() && offset.is_none())
        || (pattern_has_limit && pattern_offset.is_none() && offset.is_some())
    {
        return None;
    }

    // A pattern with a WHERE clause must cover a WHERE term of the query.
    if where_clause.is_some() && query_where_terms.is_empty() {
        return None;
    }

    // A pattern with ORDER BY or LIMIT must cover all the WHERE terms of the
    // query, because post-filtering would disrupt the order or apply limits
    // incorrectly. Its WHERE clause covers at most one term.
    if (pattern_has_order_by || pattern_has_limit)
        && query_where_terms.len() > usize::from(where_clause.is_some())
    {
        return None;
    }

    // Bind the pattern to this table, as the query is bound. An alias of a
    // result column names its bound expression in ORDER BY and WHERE.
    // A bind error means "the pattern does not match": the index method
    // wrote the pattern for its own index, so a name that does not bind
    // against this table cannot be part of the query, and the query
    // then uses a plan with no index method. Binding changes the
    // expressions, so it binds copies of the parts that it reads.
    let mut columns = columns.clone();
    let mut pattern_order_by = pattern.order_by.clone();
    let mut pattern_where_clause = where_clause.clone();
    let mut tables = TableReferences::new(vec![table.clone()], vec![]);
    let mut result_columns = Vec::new();
    for column in columns.iter_mut() {
        if let ast::ResultColumn::Expr(e, alias) = column {
            bind_and_rewrite_expr(e, Some(&mut tables), &BindScope::default(), resolver).ok()?;
            if let Some(ast::As::As(alias)) = alias {
                result_columns.push(ResultSetColumn {
                    expr: (**e).clone(),
                    alias: Some(resolver.schema().ident_rules().key(alias.as_str()).into()),
                    implicit_column_name: None,
                    written_name: None,
                    contains_aggregates: false,
                    value_type: None,
                    name_source: NameSource::Expression,
                });
            }
        }
    }
    for column in pattern_order_by.iter_mut() {
        // The same rules as bind_sort_term.
        let is_name = sort_term_is_name(&column.expr, resolver);
        let names = clause_visibility(resolver, ClauseKind::OrderBy, is_name, &result_columns);
        let scope = BindScope {
            aliases: names.aliases,
            aliases_before_columns: is_name,
            ..BindScope::default()
        };
        bind_and_rewrite_expr(&mut column.expr, Some(&mut tables), &scope, resolver).ok()?;
    }
    if let Some(pattern_where) = &mut pattern_where_clause {
        let names = clause_visibility(resolver, ClauseKind::Where, false, &result_columns);
        let scope = BindScope {
            aliases: names.aliases,
            ..BindScope::default()
        };
        bind_and_rewrite_expr(pattern_where, Some(&mut tables), &scope, resolver).ok()?;
    }

    let mut where_query_covered: Option<usize> = None;
    let mut parameters = HashMap::default();

    // Match ORDER BY if pattern has it
    if pattern_has_order_by {
        for (pattern_column, (query_column, query_order, query_nulls)) in
            pattern_order_by.iter().zip(order_by.iter())
        {
            if *query_order != pattern_column.order.unwrap_or(SortOrder::Asc) {
                return None;
            }
            // If the query has explicit NULLS ordering, the index pattern cannot
            // satisfy it (index methods have no NULLS awareness).
            if query_nulls.is_some() {
                return None;
            }
            let num_col_args = count_fts_column_args(&pattern_column.expr);
            let captured = if num_col_args > 0 {
                try_capture_parameters_column_agnostic(
                    &pattern_column.expr,
                    query_column,
                    num_col_args,
                )
            } else {
                try_capture_parameters(&pattern_column.expr, query_column)
            };
            parameters.extend(captured?);
        }
    }

    // Match LIMIT if pattern has it
    if let (Some(pattern_limit), Some(query_limit)) =
        (pattern.limit.as_ref().map(|x| &x.expr), limit)
    {
        let captured = try_capture_parameters(pattern_limit, query_limit)?;
        parameters.extend(captured);
    }

    // Match OFFSET if pattern has it
    if let (Some(pattern_off), Some(query_off)) = (pattern_offset, offset) {
        let captured = try_capture_parameters(pattern_off, query_off)?;
        parameters.extend(captured);
    }

    // Match WHERE clause
    if let Some(pattern_where) = &pattern_where_clause {
        for (i, query_where) in query_where_terms.iter().enumerate() {
            let num_col_args = count_fts_column_args(pattern_where);
            let captured = if num_col_args > 0 {
                try_capture_parameters_column_agnostic(
                    pattern_where,
                    &query_where.expr,
                    num_col_args,
                )
            } else {
                try_capture_parameters(pattern_where, &query_where.expr)
            };
            let Some(captured) = captured else {
                continue;
            };
            if captured.iter().any(|(key, value)| {
                parameters
                    .get(key)
                    .is_some_and(|previous| !exprs_are_equivalent(previous, value))
            }) {
                continue;
            }
            parameters.extend(captured);
            where_query_covered = Some(i);
            break;
        }
    }

    // Pattern requires WHERE but we didn't match any
    if pattern_where_clause.is_some() && where_query_covered.is_none() {
        return None;
    }

    Some(IndexMethodPatternMatch {
        pattern_idx,
        parameters,
        where_covered: where_query_covered,
        pattern_has_order_by,
        pattern_has_limit,
        pattern_columns: columns,
    })
}

/// Build covered columns mapping from pattern columns.
/// Returns a HashMap mapping synthetic column IDs to pattern column IDs.
fn build_covered_columns_mapping(
    module: &dyn IndexMethodAttachment,
    pattern_columns: &[ast::ResultColumn],
    parameters: &HashMap<i32, ast::Expr>,
) -> HashMap<usize, usize> {
    let mut covered_column_id = 1_000_000;
    let mut covered_columns = HashMap::default();
    for (pattern_column_id, pattern_column) in pattern_columns.iter().enumerate() {
        let ast::ResultColumn::Expr(pattern_expr, _) = pattern_column else {
            continue;
        };
        let Some(_substituted) = module.result_column(pattern_expr, parameters) else {
            continue;
        };
        covered_columns.insert(covered_column_id, pattern_column_id);
        covered_column_id += 1;
    }
    covered_columns
}

/// Sort parameters by key and extract just the expressions as a Vec.
fn sorted_arguments_from_parameters(parameters: &HashMap<i32, ast::Expr>) -> Vec<ast::Expr> {
    let mut arguments: Vec<_> = parameters.iter().collect();
    arguments.sort_by_key(|(&i, _)| i);
    arguments.iter().map(|(_, e)| (*e).clone()).collect()
}

/// Collect index method candidates for all tables that have custom index methods.
/// This function performs pattern matching but does NOT apply the operations,
/// allowing the DP join ordering algorithm to consider index methods as candidates.
#[expect(clippy::too_many_arguments)]
fn collect_index_method_candidates(
    table_references: &TableReferences,
    available_indexes: &AvailableIndexes,
    where_clause: &[WhereTerm],
    order_by: &[(Box<ast::Expr>, SortOrder, Option<crate::ast::NullsOrder>)],
    group_by: &Option<Box<GroupBy>>,
    limit: &Option<Box<Expr>>,
    offset: &Option<Box<Expr>>,
    base_table_rows: &[RowCountEstimate],
    params: &cost_params::CostModelParams,
    resolver: &Resolver,
) -> Result<Vec<IndexMethodCandidate>> {
    let mut candidates = Vec::new();

    // Group by is not supported for index methods
    if group_by.is_some() {
        return Ok(candidates);
    }

    let tables = table_references.joined_tables();
    for (table_idx, table) in tables.iter().enumerate() {
        let Some(indexes) = available_indexes.indexes_for_table(table.internal_id) else {
            continue;
        };

        for index in indexes {
            let Some(module) = &index.index_method else {
                continue;
            };
            if index.is_backing_btree_index() {
                continue;
            }

            let definition = module.definition();
            for (pattern_idx, pattern) in definition.patterns.iter().enumerate() {
                // Use shared helper for pattern matching
                let Some(pattern_match) = try_match_index_method_pattern(
                    pattern,
                    table,
                    where_clause,
                    order_by,
                    limit,
                    offset,
                    pattern_idx,
                    true, // continue on binding failures
                    resolver,
                ) else {
                    continue;
                };

                // Build covered columns mapping from pattern match
                let covered_columns = build_covered_columns_mapping(
                    module.as_ref(),
                    &pattern_match.pattern_columns,
                    &pattern_match.parameters,
                );

                // Sort and collect arguments before costing so the index
                // method can inspect captured literals such as LIMIT.
                let arguments = sorted_arguments_from_parameters(&pattern_match.parameters);

                // Get cost estimate from the index method
                let cost_estimate = module.init().ok().and_then(|cursor| {
                    let base_rows = base_table_rows
                        .get(table_idx)
                        .map(|r| **r)
                        .unwrap_or(params.rows_per_table_fallback);
                    cursor.estimate_cost(&IndexMethodCostContext {
                        pattern_idx: pattern_match.pattern_idx,
                        base_table_rows: base_rows,
                        arguments: &arguments,
                    })
                });

                candidates.push(IndexMethodCandidate {
                    table_idx,
                    index: index.clone(),
                    pattern_idx: pattern_match.pattern_idx,
                    arguments,
                    covered_columns,
                    where_covered: pattern_match.where_covered,
                    cost_estimate,
                });

                // Found a match for this table+index, try next index
                break;
            }
        }
    }

    Ok(candidates)
}

#[tracing::instrument(skip_all, level = tracing::Level::DEBUG)]
#[turso_macros::trace_stack]
pub(crate) fn optimize_plan(
    program: &mut ProgramBuilder,
    plan: &mut Plan,
    resolver: &Resolver,
    connection: &crate::Connection,
) -> Result<()> {
    let resources_before = subquery_resources(plan);
    match plan {
        Plan::Select(plan) => optimize_select_plan(plan, resolver)?,
        Plan::Delete(plan) => optimize_delete_plan(plan, resolver)?,
        Plan::Update(plan) => optimize_update_plan(program, plan, resolver, connection)?,
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            optimize_select_plan(right_most, resolver)?;
            for (plan, _) in left {
                optimize_select_plan(plan, resolver)?;
            }
        }
        Plan::RecursiveCte(recursive_cte) => {
            optimize_recursive_cte_query(&mut recursive_cte.initial_query, resolver)?;
            optimize_recursive_cte_query(&mut recursive_cte.recursive_query, resolver)?;
        }
    }
    let resources_after = subquery_resources(plan);
    for cursor_id in resources_before
        .cursor_ids
        .difference(&resources_after.cursor_ids)
    {
        program.release_cursor_id(*cursor_id);
    }
    for (start, count) in resources_before
        .register_ranges
        .difference(&resources_after.register_ranges)
    {
        program.release_registers(*start, *count);
    }
    debug_assert_no_untyped_nodes(plan, resolver);
    // When debug tracing is enabled, print the optimized plan as a SQL string for debugging
    tracing::debug!(plan_sql = plan.to_string());
    Ok(())
}

#[derive(Default)]
struct SubqueryResources {
    cursor_ids: BTreeSet<usize>,
    register_ranges: BTreeSet<(usize, usize)>,
}

/// Find result storage reserved by subqueries in a plan.
fn subquery_resources(plan: &Plan) -> SubqueryResources {
    fn add_subqueries(subqueries: &[NonFromClauseSubquery], resources: &mut SubqueryResources) {
        for subquery in subqueries {
            match &subquery.query_type {
                SubqueryType::Exists { .. } => {}
                SubqueryType::Array { result_reg } => {
                    resources.register_ranges.insert((*result_reg, 1));
                }
                SubqueryType::RowValue {
                    result_reg_start,
                    num_regs,
                    row_count_reg,
                    ..
                } => {
                    resources
                        .register_ranges
                        .insert((*result_reg_start, *num_regs));
                    if let Some(row_count_reg) = row_count_reg {
                        resources.register_ranges.insert((*row_count_reg, 1));
                    }
                }
                SubqueryType::In { cursor_id, .. } => {
                    resources.cursor_ids.insert(*cursor_id);
                }
            }
            if let SubqueryState::Unevaluated {
                plan: Some(child_plan),
            } = &subquery.state
            {
                add_plan(child_plan, resources);
            }
        }
    }

    fn add_select(plan: &SelectPlan, resources: &mut SubqueryResources) {
        add_subqueries(&plan.non_from_clause_subqueries, resources);
        for table in plan.table_references.joined_tables() {
            if let Table::FromClauseSubquery(subquery) = &table.table {
                add_plan(&subquery.plan, resources);
            }
        }
    }

    fn add_plan(plan: &Plan, resources: &mut SubqueryResources) {
        match plan {
            Plan::Select(plan) => add_select(plan, resources),
            Plan::CompoundSelect {
                left, right_most, ..
            } => {
                for (plan, _) in left {
                    add_select(plan, resources);
                }
                add_select(right_most, resources);
            }
            Plan::RecursiveCte(plan) => {
                add_plan(&plan.initial_query, resources);
                add_plan(&plan.recursive_query, resources);
            }
            Plan::Delete(plan) => {
                add_subqueries(&plan.non_from_clause_subqueries, resources);
                if let Some(rowset_plan) = &plan.rowset_plan {
                    add_select(rowset_plan, resources);
                }
            }
            Plan::Update(plan) => {
                add_subqueries(&plan.non_from_clause_subqueries, resources);
                if let Some(write_set_plan) = &plan.write_set_plan {
                    add_select(&write_set_plan.select, resources);
                }
            }
        }
    }

    let mut resources = SubqueryResources::default();
    add_plan(plan, &mut resources);
    resources
}

fn optimize_recursive_cte_query(query: &mut Plan, resolver: &Resolver) -> Result<()> {
    let mut cache = SubqueryPlanCache::default();
    optimize_recursive_cte_query_with_cache(query, resolver, &mut cache)
}

fn optimize_recursive_cte_query_with_cache(
    query: &mut Plan,
    resolver: &Resolver,
    cache: &mut SubqueryPlanCache,
) -> Result<()> {
    match query {
        Plan::Select(select) => optimize_select_plan_with_cache(select, resolver, cache),
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            for (select, _) in left {
                optimize_select_plan_with_cache(select, resolver, cache)?;
            }
            optimize_select_plan_with_cache(right_most, resolver, cache)
        }
        Plan::RecursiveCte(_) | Plan::Delete(_) | Plan::Update(_) => Err(
            LimboError::InternalError("recursive CTE query is not a SELECT".to_string()),
        ),
    }
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
/// Transform MATCH expressions to fts_match() function calls.
fn transform_match_to_fts_match(
    where_clause: &mut [WhereTerm],
    resolver: &Resolver,
    table_references: &TableReferences,
) -> Result<()> {
    use super::ast::{FunctionTail, LikeOperator, Name, TableInternalId};
    use super::expr::{walk_expr_mut, WalkControl};

    // Helper to extract table ID from a column expression
    fn get_table_id_from_expr(expr: &Expr) -> Option<TableInternalId> {
        match expr {
            Expr::Column {
                table,
                database: _database,
                column: _column,
                is_rowid_alias: _is_rowid_alias,
            } => Some(*table),
            Expr::Parenthesized(exprs) if !exprs.is_empty() => get_table_id_from_expr(&exprs[0]),
            _ => None,
        }
    }

    // Helper to check if a table has an FTS index by its internal ID.
    // Resolve against the schema of the table's own database, so MATCH also
    // plans against FTS indexes in ATTACHed databases.
    let table_has_fts_index = |table_id: TableInternalId| -> bool {
        table_references
            .joined_tables()
            .iter()
            .find(|t| t.internal_id == table_id)
            .and_then(|t| {
                if let Table::BTree(btree) = &t.table {
                    Some(resolver.with_schema(t.namespace.database_id, |schema| {
                        schema.has_fts_index(t.namespace.id, btree.name.as_str())
                    }))
                } else {
                    None
                }
            })
            .unwrap_or(false)
    };

    let mut match_without_fts = false;
    for term in where_clause.iter_mut() {
        walk_expr_mut(&mut term.expr, &mut |e: &mut Expr| -> Result<WalkControl> {
            match e {
                Expr::Like {
                    lhs,
                    not,
                    op: LikeOperator::Match,
                    rhs,
                    escape,
                } => {
                    // fts_match() has no ESCAPE argument. SQLite also rejects MATCH with ESCAPE.
                    if escape.is_some() {
                        return Err(LimboError::ParseError(
                            "wrong number of arguments to function MATCH()".to_string(),
                        ));
                    }

                    // Check if the specific table referenced by this MATCH has an FTS index
                    let has_fts = get_table_id_from_expr(lhs).is_some_and(table_has_fts_index);

                    if !has_fts {
                        match_without_fts = true;
                        // Don't transform, we'll error after the walk
                        return Ok(WalkControl::SkipChildren);
                    }

                    // Transform MATCH to fts_match():
                    // - `col MATCH 'query'` -> `fts_match(col, 'query')`
                    // - `(col1, col2) MATCH 'query'` -> `fts_match(col1, col2, 'query')`
                    let mut args: Vec<Box<Expr>> = match lhs.as_ref() {
                        Expr::Parenthesized(cols) => cols.clone(),
                        _ => vec![lhs.clone()],
                    };
                    args.push(rhs.clone());

                    // A typed statement has no `Expr::Like`.
                    // ast-grep-ignore: no-untyped-node-after-typing
                    let func_call = Expr::FunctionCall {
                        name: Name::exact("fts_match".to_string()),
                        distinctness: None,
                        args,
                        order_by: vec![],
                        within_group: vec![],
                        filter_over: FunctionTail {
                            filter_clause: None,
                            over_clause: None,
                        },
                        schema_expr: Default::default(),
                    };
                    if *not {
                        // For NOT MATCH, just wrap the whole thing in a unary NOT
                        *e = Expr::Unary(ast::UnaryOperator::Not, Box::new(func_call));
                    } else {
                        *e = func_call;
                    }
                    Ok(WalkControl::Continue)
                }
                _ => Ok(WalkControl::Continue),
            }
        })?;
    }

    if match_without_fts {
        return Err(LimboError::ParseError(
            "unable to use function MATCH in the requested context".to_string(),
        ));
    }

    Ok(())
}

/// Detect whether this plan qualifies for the simple-aggregate fast path.
///
/// Analogous to SQLite's `isSimpleCount()` + `minMaxQuery()`.
/// Must be called before `optimize_table_access` so the order target is available.
fn detect_simple_aggregate(
    plan: &SelectPlan,
    resolver: &Resolver,
) -> Result<Option<SimpleAggregate>> {
    // Common preconditions shared by count(*) and min/max.
    if plan.aggregates.len() != 1
        || plan.table_references.joined_tables().len() != 1
        || plan.result_columns.len() != 1
        || plan.group_by.is_some()
        || plan.contains_constant_false_condition
        || plan.aggregates.first().unwrap().filter_expr.is_some()
        || !plan.aggregates.first().unwrap().order_by().is_empty()
        // The fast paths read the table without the loop that checks its
        // row-level security filter.
        || plan.table_references.joined_tables()[0].row_filter.is_some()
    {
        return Ok(None);
    }

    let table_ref = plan.table_references.joined_tables().first().unwrap();
    let agg = plan.aggregates.first().unwrap();
    let result_expr = &plan.result_columns.first().unwrap().expr;

    // The COUNT fast path writes the count straight into the result register,
    // so its result column must be exactly the aggregate (not wrapped in
    // something like `length(count(*))`). The MIN/MAX fast path only stops the
    // loop at the first qualifying row and then computes the result column as
    // usual, so it also accepts a wrapper such as `COALESCE(MIN(x), 0)`, like
    // SQLite's minMaxQuery().
    let result_is_aggregate = exprs_are_equivalent(result_expr, &agg.original_expr);
    if !result_is_aggregate
        && (!matches!(agg.func, AggFunc::Min | AggFunc::Max)
            || !wrapper_reads_only_aggregate(result_expr, &agg.original_expr)?)
    {
        return Ok(None);
    }

    let is_unfiltered_btree_count = matches!(table_ref.table, Table::BTree(..))
        && plan.table_references.outer_query_refs().is_empty()
        && plan.where_clause.is_empty()
        && plan.offset.is_none();

    Ok(match agg.func {
        AggFunc::Count0 if is_unfiltered_btree_count => Some(SimpleAggregate::Count),
        AggFunc::Count
            if is_unfiltered_btree_count
                && matches!(agg.distinctness, super::plan::Distinctness::NonDistinct)
                && agg.args[0].is_nonnull(&TableMetadata::new(Some(&plan.table_references))) =>
        {
            Some(SimpleAggregate::Count)
        }
        AggFunc::Min | AggFunc::Max
            if agg.args.len() == 1
                && matches!(
                    table_ref.table,
                    Table::BTree(..) | Table::FromClauseSubquery(..)
                ) =>
        {
            // Unlike COUNT(*), MIN/MAX may still use the fast path with a
            // WHERE clause as long as the chosen access path can walk directly
            // to the first qualifying extremum row.
            let argument = agg.args[0].clone();
            let order = if matches!(agg.func, AggFunc::Min) {
                SortOrder::Asc
            } else {
                SortOrder::Desc
            };
            let collation = ExprContext::new(Some(&plan.table_references), resolver)
                .expr_collation(&argument)?;
            Some(SimpleAggregate::MinMax(Box::new(MinMaxDef {
                func: agg.func.clone(),
                argument,
                order,
                collation,
            })))
        }
        _ => None,
    })
}

/// Returns true when `result_expr` reads no table column, subquery or
/// register outside `aggregate`. The MIN/MAX fast path leaves the cursor on the
/// extremum row, so a column read outside the aggregate would see that row
/// instead of the row the normal aggregate loop leaves behind.
fn wrapper_reads_only_aggregate(result_expr: &Expr, aggregate: &Expr) -> Result<bool> {
    let mut reads_only_aggregate = true;
    walk_expr(result_expr, &mut |expr: &Expr| -> Result<WalkControl> {
        if exprs_are_equivalent(expr, aggregate) {
            return Ok(WalkControl::SkipChildren);
        }
        // Allow only expressions that compute a value from their operands.
        // Everything else (columns, subqueries, registers, unresolved names)
        // could read state outside the aggregate.
        let is_window_call = matches!(
            expr,
            Expr::FunctionCall { filter_over, .. } if filter_over.over_clause.is_some()
        );
        if !is_window_call
            && matches!(
                expr,
                Expr::Literal(..)
                    | Expr::Parameter(..)
                    | Expr::FunctionCall { .. }
                    | Expr::Binary(..)
                    | Expr::Unary(..)
                    | Expr::Parenthesized(..)
                    | Expr::Cast { .. }
                    | Expr::Collate(..)
                    | Expr::Case { .. }
                    | Expr::Between { .. }
                    | Expr::InList { .. }
                    | Expr::IsNull(..)
                    | Expr::NotNull(..)
                    | Expr::Like { .. }
            )
        {
            return Ok(WalkControl::Continue);
        }
        reads_only_aggregate = false;
        Ok(WalkControl::SkipChildren)
    })?;
    Ok(reads_only_aggregate)
}

/// The table reads chosen by the join search.
struct TableAccessPlan {
    access_methods: Vec<AccessMethod>,
    constraints: Vec<TableConstraints>,
    join: JoinN,
    /// Each table position contains an optional unmatched-right plan.
    /// `None` means no extra read, or a default scan when the join needs one.
    /// The list is empty when no table has a plan.
    unmatched_right_rows_plans: Vec<Option<UnmatchedRightRowsPlan>>,
    subquery_calls: SmallVec<[CorrelatedSubqueryEstimate; 2]>,
    order_target: Option<OrderTarget>,
    sort_eliminated: bool,
    initial_input_rows: f64,
    /// The estimated rows of each joined table after the conditions that
    /// read only that table ([JoinCardinality::rows_of_table]).
    rows_of_tables: SmallVec<[f64; JOIN_TABLES_INLINE]>,
}

#[derive(Default)]
struct SubqueryPlanCache {
    // The original and changed forms copy the same child subqueries. Keep a
    // finished child plan so the next copy does not plan that child again.
    from_clause: HashMap<TableInternalId, Plan>,
    correlated: HashMap<CorrelatedPlanKey, Plan>,
}

/// Identifies a planned correlated subquery. Two copies of a subquery, such as
/// the value of an alias that is named twice, have subqueries with the same ids
/// in them, at any depth. Each copy stores its results in a place of its own, so
/// a plan of one copy does not work for the other.
#[derive(PartialEq, Eq, Hash)]
struct CorrelatedPlanKey {
    subquery_id: TableInternalId,
    /// The register or, for IN, the cursor that gets the result.
    result_place: usize,
    /// The bits of the expected number of calls.
    call_count: u64,
}

impl CorrelatedPlanKey {
    fn new(subquery: &NonFromClauseSubquery, call_count: f64) -> Self {
        let result_place = match &subquery.query_type {
            ast::SubqueryType::Exists { result_reg } | ast::SubqueryType::Array { result_reg } => {
                *result_reg
            }
            ast::SubqueryType::RowValue {
                result_reg_start, ..
            } => *result_reg_start,
            ast::SubqueryType::In { cursor_id, .. } => *cursor_id,
        };
        Self {
            subquery_id: subquery.internal_id,
            result_place,
            call_count: call_count.to_bits(),
        }
    }
}

/**
 * Make a few passes over the plan to optimize it.
 * TODO: these could probably be done in less passes,
 * but having them separate makes them easier to understand
 */
#[turso_macros::trace_stack]
pub(super) fn optimize_select_plan(plan: &mut SelectPlan, resolver: &Resolver) -> Result<()> {
    let mut cache = SubqueryPlanCache::default();
    optimize_select_plan_with_cache(plan, resolver, &mut cache)
}

/// Whether the unnested form can be emitted.
///
/// Unnesting moves a subquery's WHERE clause into the outer query, so a term
/// that is always false can travel with it, as in
/// `WHERE a IN (SELECT z FROM t WHERE 'abc' AND t.z = o.b)`. The emitter skips
/// loop setup for a query that returns no rows, and that setup is where a table
/// the rewrite added to the FROM clause gets its result registers. Reading
/// those registers afterwards is a bug, so run the correlated form instead. It
/// returns the same rows.
fn rewritten_form_is_emittable(rewritten: &SelectPlan) -> bool {
    !rewritten.contains_constant_false_condition
}

/// Optimizes one query and its subqueries.
///
/// This function is on the stack one time for each level of nested
/// subqueries. The work for a query with correlated subqueries is in
/// [optimize_correlated_select_plan], which is not inlined, so that its values
/// are not in this frame while a query without them is optimized.
#[turso_macros::trace_stack]
fn optimize_select_plan_with_cache(
    plan: &mut SelectPlan,
    resolver: &Resolver,
    cache: &mut SubqueryPlanCache,
) -> Result<()> {
    if !plan
        .non_from_clause_subqueries
        .iter()
        .any(|subquery| subquery.correlated)
    {
        return optimize_select_plan_form(plan, resolver, cache);
    }

    #[cfg(feature = "simulator")]
    if resolver.subquery_unnesting_mode() == crate::SubqueryUnnestingMode::Disabled {
        return optimize_select_plan_form(plan, resolver, cache);
    }

    optimize_correlated_select_plan(plan, resolver, cache)
}

/// Optimizes a query that has correlated subqueries. It compares the query with
/// a form in which the subqueries are joins, and keeps the form that costs less.
///
/// This function is on the stack one time for each level of nested subqueries
/// that have correlated subqueries. The copy of the query and the table plans
/// are in boxes, and the other work is in functions that are not inlined, so
/// that the frame stays small.
#[inline(never)]
fn optimize_correlated_select_plan(
    plan: &mut SelectPlan,
    resolver: &Resolver,
    cache: &mut SubqueryPlanCache,
) -> Result<()> {
    // TODO: Let join search run a correlated subquery as soon as all columns
    // that it needs are ready. It can then compare that step with the added
    // join tables in one search. Until then, both forms need their own search.

    // Planning changes the query, so copy it for the rewrite first.
    let unplanned = Box::new(plan.clone());

    #[cfg(feature = "simulator")]
    if resolver.subquery_unnesting_mode() == crate::SubqueryUnnestingMode::Forced {
        let Some(mut rewritten) = unnested_select_plan_form(unplanned, resolver, &[])? else {
            return optimize_select_plan_form(plan, resolver, cache);
        };
        let rewritten_table_plan =
            find_select_plan_form(&mut rewritten, resolver, cache, false, None)?;
        if !rewritten_form_is_emittable(&rewritten) {
            return optimize_select_plan_form(plan, resolver, cache);
        }
        std::mem::swap(plan, &mut rewritten);
        return apply_select_table_plan(plan, rewritten_table_plan, resolver);
    }

    if unnest::may_skip_aggregate_rewrites(plan, resolver) {
        // The subqueries whose aggregate rewrites are skipped are known only
        // after `plan` is planned.
        let original_table_plan = find_select_plan_form(plan, resolver, cache, true, None)?;
        let skip_aggregate_rewrites = unnest::subqueries_without_aggregate_rewrite(plan, resolver)?;
        let Some(rewritten) =
            unnested_select_plan_form(unplanned, resolver, &skip_aggregate_rewrites)?
        else {
            return apply_select_table_plan(plan, original_table_plan, resolver);
        };
        return keep_cheaper_select_plan_form(
            plan,
            original_table_plan,
            rewritten,
            resolver,
            cache,
        );
    }

    // Rewrite first: a query that no rewrite applies to is then planned
    // without saving the plans of its subqueries for the comparison.
    let Some(rewritten) = unnested_select_plan_form(unplanned, resolver, &[])? else {
        return optimize_select_plan_form(plan, resolver, cache);
    };
    let original_table_plan = find_select_plan_form(plan, resolver, cache, true, None)?;
    keep_cheaper_select_plan_form(plan, original_table_plan, rewritten, resolver, cache)
}

/// Plans `rewritten`, the form of the query in which correlated subqueries are
/// joins, and keeps it in `plan` when it costs no more than `plan`. `plan` is
/// planned already, and `original_table_plan` holds its table reads.
#[inline(never)]
fn keep_cheaper_select_plan_form(
    plan: &mut SelectPlan,
    original_table_plan: Option<Box<TableAccessPlan>>,
    mut rewritten: Box<SelectPlan>,
    resolver: &Resolver,
    cache: &mut SubqueryPlanCache,
) -> Result<()> {
    // The query already returns no rows, so a cheaper form cannot be found.
    if plan.contains_constant_false_condition {
        return apply_select_table_plan(plan, original_table_plan, resolver);
    }
    let cost_limit = plan.estimated_cost.map(Cost);
    let rewritten_table_plan =
        find_select_plan_form(&mut rewritten, resolver, cache, false, cost_limit)?;
    if use_unnested_form(plan, &rewritten) {
        // Equal work is better without one subquery call per outer row.
        std::mem::swap(plan, &mut rewritten);
        apply_select_table_plan(plan, rewritten_table_plan, resolver)
    } else {
        apply_select_table_plan(plan, original_table_plan, resolver)
    }
}

/// Rewrites the correlated subqueries of `unplanned`, a copy of the query made
/// before planning, into joins. Returns `None` if no rewrite applies. The
/// one-value subqueries in `skip_aggregate_rewrites` get no group-first or
/// join-first rewrite.
#[inline(never)]
fn unnested_select_plan_form(
    mut unplanned: Box<SelectPlan>,
    resolver: &Resolver,
    skip_aggregate_rewrites: &[TableInternalId],
) -> Result<Option<Box<SelectPlan>>> {
    let mode = unnest::UnnestMode::Planning {
        skip_aggregate_rewrites,
    };
    if !unnest::rewrite_correlated_subqueries(&mut unplanned, resolver, mode)? {
        return Ok(None);
    }
    // The join limit counts only the tables of the FROM clause, as in SQLite.
    // When the rewrite moves subquery tables into the join past that limit,
    // run the subqueries in their correlated form instead.
    if unplanned.table_references.joined_tables().len() > TableReferences::MAX_JOINED_TABLES {
        return Ok(None);
    }
    Ok(Some(unplanned))
}

/// Whether the form of a query in which correlated subqueries are joins costs
/// no more than the original form, and can be emitted.
#[inline(never)]
fn use_unnested_form(original: &SelectPlan, rewritten: &SelectPlan) -> bool {
    // A form that returns no rows costs nothing, so it would always win the
    // comparison below. Check that it can be emitted before comparing costs.
    let use_rewritten = rewritten_form_is_emittable(rewritten)
        && matches!(
            (original.estimated_cost, rewritten.estimated_cost),
            (Some(original_cost), Some(rewritten_cost)) if rewritten_cost <= original_cost
        );
    tracing::debug!(
        original_cost = original.estimated_cost,
        rewritten_cost = rewritten.estimated_cost,
        use_rewritten,
        "correlated-subquery form cost comparison"
    );
    use_rewritten
}

/// Choose table reads for one version of a query.
fn optimize_select_plan_form(
    plan: &mut SelectPlan,
    resolver: &Resolver,
    cache: &mut SubqueryPlanCache,
) -> Result<()> {
    let table_plan = find_select_plan_form(plan, resolver, cache, false, None)?;
    apply_select_table_plan(plan, table_plan, resolver)
}

/// SQLite removes DISTINCT in the same cases.
fn distinct_is_redundant(plan: &SelectPlan, resolver: &Resolver) -> Result<bool> {
    let exprs: Vec<&ast::Expr> = match plan.aggregates.as_slice() {
        [] if matches!(
            plan.distinctness,
            super::plan::Distinctness::Distinct { .. }
        ) && plan.group_by.is_none() =>
        {
            plan.result_columns.iter().map(|col| &col.expr).collect()
        }
        [agg] if agg.is_distinct() => plan
            .group_by
            .iter()
            .flat_map(|group_by| &group_by.exprs)
            .chain(&agg.args)
            .collect(),
        _ => return Ok(false),
    };
    let [table] = plan.table_references.joined_tables() else {
        return Ok(false);
    };
    exprs_hold_unique_key(
        &plan.table_references,
        resolver,
        table,
        exprs,
        NullKeys::AreDuplicates,
    )
}

/// How rows whose key holds NULL compare with each other.
#[derive(Clone, Copy)]
enum NullKeys {
    /// They are duplicates, as for DISTINCT. A unique index can hold many NULL
    /// keys, so each key column must be NOT NULL.
    AreDuplicates,
    /// They match nothing, as for `=`. A key column can hold NULL.
    MatchNothing,
}

/// Return whether the values of `exprs` identify at most one row of `table`:
/// an expression is the rowid of `table`, or the expressions hold every column
/// of a unique index of `table` that has no WHERE clause, each in the
/// collation of that index column. Expressions that are not columns of `table`
/// do not count.
fn exprs_hold_unique_key<'e>(
    table_references: &TableReferences,
    resolver: &Resolver,
    table: &JoinedTable,
    exprs: impl IntoIterator<Item = &'e ast::Expr>,
    nulls: NullKeys,
) -> Result<bool> {
    let Some(btree) = table.btree() else {
        return Ok(false);
    };
    let ctx = ExprContext::new(Some(table_references), resolver);
    let mut columns = Vec::new();
    for expr in exprs {
        match expr {
            ast::Expr::RowId {
                table: t,
                database: _database,
            } if *t == table.internal_id => return Ok(true),
            ast::Expr::Column {
                table: t,
                column,
                is_rowid_alias,
                database: _database,
            } if *t == table.internal_id => {
                if *is_rowid_alias {
                    return Ok(true);
                }
                columns.push((*column, ctx.expr_collation(expr)?));
            }
            _ => {}
        }
    }
    Ok(resolver.with_schema(table.namespace.database_id, |schema| {
        schema
            .indices_including_backing(table.namespace.id, &table.table.legacy_name_ref())
            .any(|index| {
                index.unique
                    && index.where_clause.is_none()
                    && index.columns.iter().all(|ic| {
                        // An expression column has no position in the table.
                        if ic.expr.is_some() {
                            return false;
                        }
                        let null_keys_are_harmless = match nulls {
                            NullKeys::AreDuplicates => btree.columns()[ic.pos_in_table].notnull(),
                            NullKeys::MatchNothing => true,
                        };
                        null_keys_are_harmless
                            && columns.iter().any(|(pos, collation)| {
                                *pos == ic.pos_in_table && *collation == ic.collation
                            })
                    })
            })
    }))
}

/// Find the table reads for one version of a query.
///
/// This function is on the stack one time for each level of nested subqueries.
/// The work before and after the optimization of the FROM clause subqueries is
/// in functions that are not inlined, so that their values are not in this
/// frame while the subqueries are optimized.
fn find_select_plan_form(
    plan: &mut SelectPlan,
    resolver: &Resolver,
    cache: &mut SubqueryPlanCache,
    save_subquery_plans: bool,
    cost_limit: Option<Cost>,
) -> Result<Option<Box<TableAccessPlan>>> {
    simplify_select_plan_form(plan, resolver)?;
    optimize_subqueries(plan, resolver, cache, save_subquery_plans)?;
    choose_select_table_plan(plan, resolver, cache, save_subquery_plans, cost_limit)
}

/// Resets the estimates of one version of a query, and makes the changes that
/// come before the optimization of its FROM clause subqueries.
#[inline(never)]
fn simplify_select_plan_form(plan: &mut SelectPlan, resolver: &Resolver) -> Result<()> {
    plan.estimated_output_rows = None;
    plan.estimated_cost = None;

    if distinct_is_redundant(plan, resolver)? {
        match plan.aggregates.first_mut() {
            Some(agg) => agg.distinctness = super::plan::Distinctness::NonDistinct,
            None => plan.distinctness = super::plan::Distinctness::NonDistinct,
        }
    }

    // A rewrite can move MATCH terms out of a subquery, so do this after the
    // query form has been chosen.
    #[cfg(all(feature = "fts", not(target_family = "wasm")))]
    transform_match_to_fts_match(&mut plan.where_clause, resolver, &plan.table_references)?;

    // EXISTS only needs one row. Add LIMIT 1 to subqueries left after the
    // rewrite. The rewrite must see the limit written by the user, if any.
    for subquery in &mut plan.non_from_clause_subqueries {
        if matches!(subquery.query_type, ast::SubqueryType::Exists { .. }) {
            if let SubqueryState::Unevaluated {
                plan: Some(inner_plan),
                ..
            } = &mut subquery.state
            {
                let limit = inner_plan
                    .select_limit_mut()
                    .expect("an EXISTS subquery is a SELECT");
                if limit.is_none() {
                    // `emit_limit_counter` accepts an untyped number.
                    // ast-grep-ignore: no-untyped-node-after-typing
                    *limit = Some(Box::new(Expr::Literal(ast::Literal::Numeric(
                        "1".to_string(),
                    ))));
                }
            }
        }
    }
    Ok(())
}

/// Chooses the table reads for one version of a query after its FROM clause
/// subqueries are optimized, plans its correlated subqueries, and sets its
/// estimates.
#[inline(never)]
fn choose_select_table_plan(
    plan: &mut SelectPlan,
    resolver: &Resolver,
    cache: &mut SubqueryPlanCache,
    save_subquery_plans: bool,
    cost_limit: Option<Cost>,
) -> Result<Option<Box<TableAccessPlan>>> {
    let schema = resolver.schema();
    #[cfg(feature = "optimizer_params")]
    let params: &cost_params::CostModelParams = &cost_params::LOADED_PARAMS;
    #[cfg(not(feature = "optimizer_params"))]
    let params: &cost_params::CostModelParams = &cost_params::DEFAULT_PARAMS;
    let available_indexes =
        AvailableIndexes::for_table_references(resolver, &plan.table_references);
    rewrite_or_terms(&mut plan.where_clause, &available_indexes)?;
    if let ConstantConditionEliminationResult::ImpossibleCondition = eliminate_constant_conditions(
        &mut plan.where_clause,
        plan.table_references.has_right_or_full_join(),
    )? {
        plan.contains_constant_false_condition = true;
        plan.estimated_output_rows = Some(0.0);
        plan.estimated_cost = Some(0.0);
        plan_correlated_subqueries(plan, resolver, &[], cache, save_subquery_plans)?;
        return Ok(None);
    }

    plan.simple_aggregate = detect_simple_aggregate(plan, resolver)?;
    let distinct_on_order_by = order_by_of_distinct_on(plan);
    let mut table_plan = find_table_access_plan(
        schema,
        resolver,
        &mut plan.result_columns,
        &mut plan.table_references,
        &available_indexes,
        &mut plan.where_clause,
        &mut plan.order_by,
        &mut plan.group_by,
        plan.simple_aggregate.as_ref(),
        &plan.non_from_clause_subqueries,
        &mut plan.limit,
        &mut plan.offset,
        plan.input_cardinality_hint.unwrap_or(1.0),
        cost_limit,
        // Every row the WHERE clause keeps reaches the LIMIT unless an aggregate or DISTINCT
        // comes between.
        !plan.distinctness.is_distinct() && plan.aggregates.is_empty(),
        true,
    )?;
    keep_distinct_on_if_order_by_was_removed(plan, distinct_on_order_by);

    if matches!(plan.simple_aggregate, Some(SimpleAggregate::MinMax(_)))
        && !table_plan
            .as_ref()
            .is_some_and(|table_plan| table_plan.sort_eliminated)
    {
        plan.simple_aggregate = None;
    }

    let table_cost = table_plan.as_ref().map(|table_plan| {
        table_plan.join.cost + required_group_sort_and_read_cost(plan, table_plan, params)
    });
    let mut subquery_calls = table_plan
        .as_ref()
        .map(|table_plan| table_plan.subquery_calls.clone())
        .unwrap_or_default();

    if let Some(table_plan) = table_plan.as_ref() {
        let rows_before_limit = estimate_select_output_rows(
            plan,
            table_plan.join.output_cardinality,
            &table_plan.rows_of_tables,
            schema,
            resolver,
        );
        let mut rows = rows_before_limit;
        // Clamp to LIMIT when it's a literal non-negative number.
        // Negative LIMIT means "no limit" in SQLite, so we skip those.
        if let Some(limit) = &plan.limit {
            if let Ok(value) = crate::util::parse_signed_number(limit) {
                let limit_rows = match value {
                    crate::types::Value::Numeric(Numeric::Integer(value)) if value >= 0 => {
                        Some(value as f64)
                    }
                    crate::types::Value::Numeric(Numeric::Float(value)) => {
                        let value: f64 = value.into();
                        if value >= 0.0 {
                            Some(value)
                        } else {
                            None
                        }
                    }
                    _ => None,
                };
                if let Some(limit_rows) = limit_rows {
                    rows = rows.min(limit_rows);
                    if rows_before_limit > 0.0 {
                        // These call counts cover the full result. LIMIT only
                        // needs the same share of those calls.
                        let call_scale = (rows / rows_before_limit).min(1.0);
                        for estimate in &mut subquery_calls {
                            estimate.calls *= call_scale;
                        }
                    }
                }
            }
        }
        plan.estimated_output_rows = Some(rows);
    }

    plan_correlated_subqueries(plan, resolver, &subquery_calls, cache, save_subquery_plans)?;
    // The unmatched-right-row plans copied the WHERE subqueries before the
    // correlated ones were planned. Copy the planned subqueries instead.
    if let Some(table_plan) = table_plan.as_mut() {
        for unmatched_plan in table_plan.unmatched_right_rows_plans.iter_mut().flatten() {
            for copied_subquery in &mut unmatched_plan.subqueries {
                *copied_subquery = plan
                    .non_from_clause_subqueries
                    .iter()
                    .find(|subquery| subquery.internal_id == copied_subquery.internal_id)
                    .expect("a copied WHERE subquery must still be in the query")
                    .clone();
            }
        }
    }

    let table_cost = table_cost.or_else(|| {
        plan.table_references
            .joined_tables()
            .is_empty()
            .then_some(Cost(0.0))
    });
    if let Some(table_cost) = table_cost {
        let subquery_cost =
            plan.non_from_clause_subqueries
                .iter()
                .try_fold(0.0, |total, subquery| {
                    let SubqueryState::Unevaluated {
                        plan: Some(inner_plan),
                    } = &subquery.state
                    else {
                        return None;
                    };
                    let calls = if subquery.correlated {
                        subquery_calls
                            .iter()
                            .find(|estimate| estimate.subquery_id == subquery.internal_id)
                            .map(|estimate| estimate.calls)
                            .unwrap_or_else(|| plan.input_cardinality_hint.unwrap_or(1.0))
                    } else {
                        1.0
                    };
                    // Starting the subquery program takes work on every call.
                    let call_cost = calls.max(1.0) * params.cpu_cost_per_seek;
                    inner_plan
                        .estimated_cost()
                        .map(|cost| total + cost + call_cost)
                });
        if let Some(subquery_cost) = subquery_cost {
            plan.estimated_cost = Some(table_cost.0 + subquery_cost);
        }
    }

    Ok(table_plan.map(Box::new))
}

fn required_group_sort_and_read_cost(
    plan: &SelectPlan,
    table_plan: &TableAccessPlan,
    params: &cost_params::CostModelParams,
) -> Cost {
    let group_sort_eliminated = table_plan.sort_eliminated
        && table_plan.order_target.as_ref().is_some_and(|target| {
            matches!(
                &target.purpose,
                OrderTargetPurpose::EliminatesSort(
                    EliminatesSortBy::Group | EliminatesSortBy::GroupByAndOrder
                )
            )
        });
    if plan.group_by.as_ref().is_none_or(|group| group.sort_elided) || group_sort_eliminated {
        return Cost(0.0);
    }
    let rows = table_plan.join.output_cardinality;
    estimate_sort_cpu_cost(rows, params) + estimate_scan_cost(rows, 1.0, params)
}

/// Write the winning table plan into one version of a query. This function is
/// not inlined, so that its values are not in the frames of the functions that
/// optimize nested subqueries.
#[inline(never)]
fn apply_select_table_plan(
    plan: &mut SelectPlan,
    table_plan: Option<Box<TableAccessPlan>>,
    resolver: &Resolver,
) -> Result<()> {
    let Some(table_plan) = table_plan else {
        return Ok(());
    };
    mark_distinct_ordered(plan, &table_plan, resolver)?;
    let distinct_on_order_by = order_by_of_distinct_on(plan);
    plan.join_order = apply_table_access_plan(
        resolver,
        &mut plan.table_references,
        &mut plan.where_clause,
        &mut plan.order_by,
        &mut plan.group_by,
        *table_plan,
    )?;
    keep_distinct_on_if_order_by_was_removed(plan, distinct_on_order_by);
    Ok(())
}

fn mark_distinct_ordered(
    plan: &mut SelectPlan,
    table_plan: &TableAccessPlan,
    resolver: &Resolver,
) -> Result<()> {
    if plan.group_by.is_some() {
        return Ok(());
    }
    let (exprs, distinctness): (Vec<&ast::Expr>, &mut Distinctness) =
        match plan.aggregates.as_mut_slice() {
            [] if plan.distinctness.is_distinct() => (
                plan.result_columns.iter().map(|col| &col.expr).collect(),
                &mut plan.distinctness,
            ),
            [agg] if agg.is_distinct() => (agg.args.iter().collect(), &mut agg.distinctness),
            _ => return Ok(()),
        };
    let ordered = plan_groups_equal_keys(
        &table_plan.join,
        &table_plan.access_methods,
        plan.table_references.joined_tables(),
        &table_plan.constraints,
        &exprs,
        &plan.table_references,
        resolver,
    )?;
    distinctness.set_ordered(ordered);
    Ok(())
}

fn order_by_of_distinct_on(plan: &SelectPlan) -> Option<OrderBy> {
    matches!(
        plan.distinctness,
        super::plan::Distinctness::DistinctOn { .. }
    )
    .then(|| plan.order_by.clone())
}

/// The optimizer removes ORDER BY when the rows already arrive in that order. DISTINCT ON then
/// compares neighboring rows as they are read. Rows that leave a window function no longer
/// have the values of a key outside the select list, so such a query keeps its sort.
fn keep_distinct_on_if_order_by_was_removed(plan: &mut SelectPlan, order_by: Option<OrderBy>) {
    let (Some(order_by), super::plan::Distinctness::DistinctOn { key_count }) =
        (order_by, &plan.distinctness)
    else {
        return;
    };
    if !plan.order_by.is_empty() {
        return;
    }
    if plan.window.is_some() {
        plan.order_by = order_by;
        return;
    }
    plan.distinctness = super::plan::Distinctness::DistinctOnRowsInOrder {
        keys: order_by
            .into_iter()
            .take(*key_count)
            .map(|(expr, _, _)| *expr)
            .collect(),
        registers: None,
    };
}

type OrderBy = Vec<(Box<ast::Expr>, SortOrder, Option<crate::ast::NullsOrder>)>;

fn optimize_delete_plan(plan: &mut DeletePlan, resolver: &Resolver) -> Result<()> {
    let schema = resolver.schema();
    let available_indexes =
        AvailableIndexes::for_table_references(resolver, &plan.table_references);
    #[cfg(all(feature = "fts", not(target_family = "wasm")))]
    transform_match_to_fts_match(&mut plan.where_clause, resolver, &plan.table_references)?;

    rewrite_or_terms(&mut plan.where_clause, &available_indexes)?;
    if let ConstantConditionEliminationResult::ImpossibleCondition =
        eliminate_constant_conditions(&mut plan.where_clause, false)?
    {
        plan.contains_constant_false_condition = true;
        return Ok(());
    }

    if let Some(rowset_plan) = plan.rowset_plan.as_mut() {
        optimize_select_plan(rowset_plan, resolver)?;
    }

    let mut order_by = vec![];
    let _ = optimize_table_access(
        schema,
        resolver,
        &mut plan.result_columns,
        &mut plan.table_references,
        &available_indexes,
        &mut plan.where_clause,
        &mut order_by,
        &mut None,
        None,
        &plan.non_from_clause_subqueries,
        &mut None,
        &mut None,
        1.0,
    )?;

    Ok(())
}

fn optimize_update_plan(
    program: &mut ProgramBuilder,
    plan: &mut UpdatePlan,
    resolver: &Resolver,
    connection: &crate::Connection,
) -> Result<()> {
    // Prepare built the write-set SELECT of UPDATE ... FROM. It is optimized
    // as any SELECT, also when its WHERE is false.
    if let Some(write_set_plan) = plan.write_set_plan.as_mut() {
        plan.safety.require(DmlSafetyReason::UpdateFrom);
        optimize_select_plan(&mut write_set_plan.select, resolver)?;
        plan.contains_constant_false_condition =
            write_set_plan.select.contains_constant_false_condition;
        return Ok(());
    }
    let schema = resolver.schema();
    let mut target_tables =
        TableReferences::for_update_target(plan.target_table.clone(), &plan.from_tables);
    #[cfg(all(feature = "fts", not(target_family = "wasm")))]
    transform_match_to_fts_match(&mut plan.where_clause, resolver, &target_tables)?;
    let mut available_indexes = AvailableIndexes::for_table_references(resolver, &target_tables);
    rewrite_or_terms(&mut plan.where_clause, &available_indexes)?;
    if let ConstantConditionEliminationResult::ImpossibleCondition =
        eliminate_constant_conditions(&mut plan.where_clause, false)?
    {
        plan.contains_constant_false_condition = true;
        return Ok(());
    }

    // If no WHERE term reads the table, the UPDATE reads and writes each row of
    // it. The scan of an index that has all the columns of the SET clause then
    // only adds a seek into the table for each row, and a list of the rowids when
    // the UPDATE changes that index. SQLite does not use such a scan for an UPDATE
    // either (WHERE_ONEPASS_DESIRED in whereLoopAddBtree).
    //
    // If a WHERE term reads the table, the planner can still scan an index, where
    // SQLite scans the table. For few rows that match, the scan of the index and
    // the seeks read much fewer pages than the scan of a table with long rows.
    // See DmlSafetyReason::ScanOrder for the order of the rows.
    let updates_all_rows = plan
        .where_clause
        .iter()
        .all(|term| term.expr.is_constant(resolver));
    if updates_all_rows && plan.target_table.indexed.is_none() {
        available_indexes = AvailableIndexes::default();
    }

    let mut order_by = vec![];
    let optimize_result = optimize_table_access(
        schema,
        resolver,
        &mut [],
        &mut target_tables,
        &available_indexes,
        &mut plan.where_clause,
        &mut order_by,
        &mut None,
        None,
        &plan.non_from_clause_subqueries,
        &mut None,
        &mut None,
        1.0,
    )?;
    let join_order = optimize_result.unwrap_or_else(|| default_join_order(&target_tables));
    // The plan takes the optimized table back. `target_tables` has no
    // other use, so the table moves and is not copied.
    plan.target_table = std::mem::take(target_tables.joined_tables_mut())
        .into_iter()
        .next()
        .expect("UPDATE must optimize exactly one target table");

    if let Some(reason) = update_write_set_reason(plan, resolver, connection)? {
        plan.safety.require(reason);
    }

    if !plan.safety.requires_stable_write_set() {
        return Ok(());
    }

    build_update_write_set_plan(program, plan)?;
    plan.write_set_plan
        .as_mut()
        .expect("stable-write-set UPDATE must build a write-set SELECT")
        .select
        .join_order = join_order;
    Ok(())
}

fn update_write_set_reason(
    plan: &UpdatePlan,
    resolver: &Resolver,
    connection: &crate::Connection,
) -> Result<Option<DmlSafetyReason>> {
    let table_ref = &plan.target_table;
    let reason = 'requires: {
        let Some(btree_table_arc) = table_ref.table.btree() else {
            break 'requires None;
        };
        let btree_table = btree_table_arc.as_ref();

        // Multi-index scans gather rowids from multiple index branches.
        // For UPDATE, we always use the prebuilt ephemeral-table path so writes run against
        // that fixed rowid list (no surprises from branch/index overlap).
        if matches!(table_ref.op, Operation::MultiIndexScan(_)) {
            break 'requires Some(DmlSafetyReason::MultiIndexScan);
        }

        // Index method cursors that stream lazily need rowids collected first.
        if let Operation::IndexMethodQuery(query) = &table_ref.op {
            let attachment = query
                .index
                .index_method
                .as_ref()
                .expect("IndexMethodQuery always has an index_method attachment");
            if !attachment.definition().results_materialized {
                break 'requires Some(DmlSafetyReason::IndexMethodNotMaterialized);
            }
        }

        // Check if there are UPDATE triggers
        let updated_cols: ColumnMask = plan
            .set_clauses
            .iter()
            .map(|set_clause| set_clause.column_index)
            .try_collect()?;
        if has_triggers_including_temp(
            resolver,
            table_ref.namespace,
            TriggerEvent::Update,
            Some(UpdatedColumns::SetClauses(&plan.set_clauses)),
            btree_table,
            connection,
        ) {
            break 'requires Some(DmlSafetyReason::Trigger);
        }

        // SQLite treats RETURNING as a trigger (update.c), so unless the WHERE
        // clause finds at most one row, it collects the rowids first and then
        // updates the rows in rowid order instead of in the order of the scan.
        if plan.returning.as_ref().is_some_and(|r| !r.is_empty())
            && !table_ref.op.affects_max_1_row()
        {
            break 'requires Some(DmlSafetyReason::Returning);
        }

        // FK cascading actions on the target's parent key may fire writes on
        // other tables (CASCADE / SET NULL / SET DEFAULT). Those writes can in
        // turn fire triggers that mutate the target table while the UPDATE
        // scan is still iterating it, causing rows to be skipped or visited
        // twice. Self-referential cascades likewise rewrite rows in the
        // target during the scan. Materialize target rowids first to keep
        // the write set stable. (See issue #6460.) FK actions run only while
        // foreign keys are on. With them off, the keys are not resolved, so a
        // key that does not resolve cannot fail the UPDATE (#10496).
        if connection.foreign_keys_enabled() {
            let referencing_fks = resolver.with_schema(table_ref.namespace.database_id, |s| {
                s.resolved_fks_referencing(table_ref.namespace.id, btree_table.name.as_str())
            })?;
            for fk in &referencing_fks {
                if matches!(fk.fk.on_update, RefAct::NoAction | RefAct::Restrict) {
                    continue;
                }
                if fk.parent_key_may_change(&updated_cols, btree_table)? {
                    break 'requires Some(DmlSafetyReason::FkCascade);
                }
            }
        }

        // When foreign key constraints are on and the UPDATE changes a child key or a
        // parent key, also of a NO ACTION or RESTRICT constraint, SQLite collects the
        // rowids first and then updates the rows in rowid order instead of in the order
        // of the scan (sqlite3FkRequired in fkey.c, hasFK in update.c). Matching that
        // order decides which row an OR IGNORE conflict keeps.
        if !table_ref.op.affects_max_1_row()
            && update_checks_fks(connection, resolver, plan, btree_table, &updated_cols)?
        {
            break 'requires Some(DmlSafetyReason::ForeignKeyChange);
        }

        // Any subquery in the WHERE clause is evaluated row-by-row during the
        // UPDATE scan. If the subquery reads a table that the UPDATE could
        // mutate (directly via the target table, or transitively via triggers
        // / FKs), it may observe rows already modified by earlier iterations
        // and produce incorrect results. Detecting all such mutation paths
        // precisely is expensive, so we conservatively materialize target
        // rowids whenever the UPDATE has any WHERE-clause subquery.
        // (See issue #5806.)
        if plan
            .non_from_clause_subqueries
            .iter()
            .any(|sq| sq.origin == SubqueryOrigin::DmlWhere)
        {
            break 'requires Some(DmlSafetyReason::SubqueryInWhere);
        }

        let rowid_alias_used = plan.set_clauses.iter().any(|set_clause| {
            set_clause.column_index != ROWID_SENTINEL
                && btree_table.columns()[set_clause.column_index].is_rowid_alias()
        });
        let direct_rowid_update = plan
            .set_clauses
            .iter()
            .any(|set_clause| set_clause.column_index == ROWID_SENTINEL);
        let updates_rowid = rowid_alias_used || direct_rowid_update;

        // REPLACE deletes the conflicting rows from the table and from all of its
        // indexes, also from the index that the scan iterates. The REPLACE can come
        // from the statement (UPDATE OR REPLACE) or from the ON CONFLICT clause of
        // a constraint that the UPDATE checks. SQLite also turns off its one-pass
        // UPDATE for both cases (bReplace in update.c).
        if any_effective_replace(
            plan.or_conflict.is_some(),
            plan.or_conflict.unwrap_or(ResolveType::Abort),
            btree_table
                .rowid_alias_conflict_clause
                .filter(|_| updates_rowid),
            plan.indexes_to_update.iter().map(|idx| idx.on_conflict),
        ) {
            break 'requires Some(DmlSafetyReason::ReplaceMode);
        }

        if updates_rowid {
            break 'requires Some(DmlSafetyReason::KeyMutation);
        }

        // The UPDATE must not change entries of the index that it scans.
        let Some(index) = table_ref.op.index() else {
            break 'requires None;
        };
        if plan
            .indexes_to_update
            .iter()
            .any(|updated| updated.name.is(index.name.as_str()))
        {
            break 'requires Some(DmlSafetyReason::KeyMutation);
        }

        // The plan scans the index because it has all columns that the UPDATE reads. If SQLite
        // cannot use an index, it scans the table and updates the rows in rowid order.
        if matches!(table_ref.op, Operation::Scan(_))
            && table_ref.indexed.is_none()
            && row_order_can_change_result(plan, btree_table)
            && !sqlite_can_use_index(table_ref, &plan.where_clause, resolver)?
        {
            break 'requires Some(DmlSafetyReason::ScanOrder);
        }
        break 'requires None;
    };

    Ok(reason)
}

/// Whether an UPDATE can give another result if it updates its rows in another order.
fn row_order_can_change_result(plan: &UpdatePlan, table: &BTreeTable) -> bool {
    // Two rows can have the same key while the UPDATE runs, and only in one of the orders.
    let has_unique_key = plan.indexes_to_update.iter().any(|index| index.unique);
    // FAIL keeps the changes of the rows before the row that fails. The constraint can be on a
    // generated column, which is not in the SET clause.
    let keeps_rows_before_failure = match plan.or_conflict {
        Some(conflict) => conflict == ResolveType::Fail,
        None => table
            .columns()
            .iter()
            .any(|column| column.notnull_conflict_clause == Some(ResolveType::Fail)),
    };
    // The subquery can read the rows that the UPDATE changed before.
    let reads_changed_rows = plan
        .non_from_clause_subqueries
        .iter()
        .any(|subquery| subquery.origin == SubqueryOrigin::DmlSet && subquery.correlated);
    has_unique_key || keeps_rows_before_failure || reads_changed_rows
}

/// Whether SQLite can find the rows of an UPDATE with an index of the table. It then updates the rows
/// in the order of this index, and not in rowid order.
fn sqlite_can_use_index(
    table: &JoinedTable,
    where_clause: &[WhereTerm],
    resolver: &Resolver,
) -> Result<bool> {
    resolver.with_schema(table.namespace.database_id, |schema| {
        let is_analyzed = schema
            .get_btree_table(NamespaceId::ROOT, STATS_TABLE)
            .is_some();
        for index in schema.get_indices(table.namespace.id, table.table.name()) {
            // SQLite also scans a partial index if the WHERE clause implies that of the index. It
            // finds implications that Turso does not find, for example from `likely(x <> 0)`. So
            // each partial index counts.
            if index.where_clause.is_some() {
                return Ok(true);
            }
            // SQLite can seek with the first key. After ANALYZE, it can also seek with a later key
            // and skip the keys before it (skip-scan).
            let seek_keys = if is_analyzed { index.columns.len() } else { 1 };
            if sqlite_can_seek(index, seek_keys, table, where_clause)? {
                return Ok(true);
            }
        }
        Ok(false)
    })
}

/// Whether SQLite can seek with one of the first `seek_keys` keys of `index`. Turso has no seek for
/// some of the WHERE terms, for example for `x IS NOT NULL`. This function looks in each term for an
/// operator that can seek and has such a key as an operand. SQLite does not seek for all of these
/// terms, for example not for `x LIKE '%a'`.
fn sqlite_can_seek(
    index: &Index,
    seek_keys: usize,
    table: &JoinedTable,
    where_clause: &[WhereTerm],
) -> Result<bool> {
    let is_seek_key = |expr: &ast::Expr| {
        let position = match skip_parens_and_collate(expr) {
            ast::Expr::Column {
                table: id, column, ..
            } if *id == table.internal_id => index.column_table_pos_to_index_pos(*column),
            expr => index_expression_position(index, expr, table),
        };
        position.is_some_and(|position| position < seek_keys)
    };
    let is_operand = |expr: &ast::Expr| match skip_parens_and_collate(expr) {
        // A row value, for example in `(x, y) > (1, 2)`.
        ast::Expr::Parenthesized(values) => values.iter().any(|value| is_seek_key(value)),
        expr => is_seek_key(expr),
    };
    // `x IS NOT NULL` is always true for a NOT NULL column, so SQLite does not use it.
    let is_not_null_column = |expr: &ast::Expr| {
        matches!(skip_parens_and_collate(expr), ast::Expr::Column { column, .. }
            if table.columns()[*column].notnull())
    };
    let mut can_seek = false;
    for term in where_clause {
        walk_expr(&term.expr, &mut |expr: &ast::Expr| {
            if let Some((operand, is_null)) = null_test(expr) {
                can_seek |= is_seek_key(operand) && (is_null || !is_not_null_column(operand));
                return Ok(WalkControl::Continue);
            }
            can_seek |= match expr {
                ast::Expr::Binary(
                    lhs,
                    ast::Operator::Equals
                    | ast::Operator::Is
                    | ast::Operator::Less
                    | ast::Operator::LessEquals
                    | ast::Operator::Greater
                    | ast::Operator::GreaterEquals,
                    rhs,
                ) => is_operand(lhs) || is_operand(rhs),
                ast::Expr::InList {
                    lhs,
                    not: false,
                    rhs: _rhs,
                } => is_operand(lhs),
                ast::Expr::Like {
                    lhs,
                    not: false,
                    op: _op,
                    rhs: _rhs,
                    escape: _escape,
                } => is_operand(lhs),
                // `like(pattern, x)` is the same as `x LIKE pattern`.
                ast::Expr::FunctionCall {
                    name,
                    args,
                    distinctness: _distinctness,
                    order_by: _order_by,
                    within_group: _within_group,
                    filter_over: _filter_over,
                    schema_expr: _schema_expr,
                } => {
                    let is_like = ["like", "glob"]
                        .iter()
                        .any(|like| name.as_str().eq_ignore_ascii_case(like));
                    is_like && args.iter().any(|arg| is_operand(arg))
                }
                _ => false,
            };
            Ok(WalkControl::Continue)
        })?;
    }
    Ok(can_seek)
}

pub(super) fn collect_subquery_ids_from_exprs<'a>(
    exprs: impl IntoIterator<Item = &'a ast::Expr>,
) -> Result<BitSet<crate::ast::TableInternalId>> {
    use crate::translate::expr::walk_expr;
    use crate::translate::expr::WalkControl;

    let mut ids = BitSet::<crate::ast::TableInternalId>::default();
    let mut collector = |e: &ast::Expr| -> Result<WalkControl> {
        if let ast::Expr::SubqueryResult { subquery_id, .. } = e {
            ids.set(*subquery_id)?;
        }
        Ok(WalkControl::Continue)
    };
    for expr in exprs {
        walk_expr(expr, &mut collector)?;
    }
    Ok(ids)
}

/// Build the SELECT that gathers the target rowids of a plain UPDATE before
/// the mutating write loop runs, when the UPDATE needs a stable write set.
fn build_update_write_set_plan(program: &mut ProgramBuilder, plan: &mut UpdatePlan) -> Result<()> {
    // Only the WHERE subqueries move into the write-set SELECT. The SET and
    // RETURNING subqueries run in the write loop.
    let (write_set_subqueries, update_subqueries) = plan
        .non_from_clause_subqueries
        .drain(..)
        .partition(|sq| sq.origin == SubqueryOrigin::DmlWhere);
    plan.non_from_clause_subqueries = update_subqueries;
    let scratch_table_id = program.table_reference_counter.next();
    plan.write_set_plan = Some(write_set_plan(
        program,
        scratch_table_id,
        std::iter::once((*ROWID_COLUMN).clone()).try_collect()?,
        TableReferences::for_update_target(plan.target_table.clone(), &plan.from_tables),
        vec![],
        plan.target_table.internal_id,
        std::mem::take(&mut plan.where_clause),
        vec![],
        write_set_subqueries,
        false,
    ));
    Ok(())
}

/// Builds the write-set SELECT of an UPDATE. It reads `table_references` and
/// writes a row with `result_columns` to a new scratch table with
/// `columns` for each row that `where_clause` keeps, with the rowid of
/// `target` as the key. `skip_null_key` skips a row whose key is NULL.
#[expect(clippy::too_many_arguments)]
pub(super) fn write_set_plan(
    program: &mut ProgramBuilder,
    scratch_table_id: TableInternalId,
    columns: crate::alloc::Vec<Column>,
    table_references: TableReferences,
    mut result_columns: Vec<ResultSetColumn>,
    target: TableInternalId,
    where_clause: Vec<WhereTerm>,
    aggregates: Vec<super::plan::Aggregate>,
    non_from_clause_subqueries: Vec<NonFromClauseSubquery>,
    skip_null_key: bool,
) -> WriteSetPlan {
    let scratch_table = Arc::new(BTreeTable::new(
        program.ident_rules(),
        0, // root_page, not relevant for ephemeral table definition
        "ephemeral_scratch".to_string(),
        crate::alloc::vec![],
        columns,
        BTreeCharacteristics::HAS_ROWID,
        crate::alloc::vec![],
        crate::alloc::vec![],
        crate::alloc::vec![],
        None,
    ));
    let cursor_id = program.alloc_cursor_id_keyed(
        CursorKey::table(scratch_table_id),
        CursorType::BTreeTable(scratch_table.clone()),
    );
    result_columns.push(ResultSetColumn {
        expr: Expr::RowId {
            database: None,
            table: target,
        },
        alias: None,
        implicit_column_name: None,
        written_name: None,
        contains_aggregates: false,
        value_type: None,
        name_source: NameSource::Expression,
    });
    let select = SelectPlan {
        join_order: default_join_order(&table_references),
        table_references,
        result_columns,
        where_clause,
        group_by: None,
        order_by: vec![],
        aggregates,
        limit: None,
        query_destination: QueryDestination::EphemeralTable {
            cursor_id,
            table: scratch_table,
            rowid_mode: EphemeralRowidMode::FromResultColumns { skip_null_key },
        },
        offset: None,
        contains_constant_false_condition: false,
        distinctness: super::plan::Distinctness::NonDistinct,
        values: vec![],
        window: None,
        constant_frame_offsets: vec![],
        input_cardinality_hint: None,
        estimated_output_rows: None,
        estimated_cost: None,
        non_from_clause_subqueries,
        simple_aggregate: None,
        codegen_error: None,
        bound_clauses: None,
    };
    WriteSetPlan {
        select,
        scratch_table_id,
    }
}

/// The join order of the tables in the order of the FROM clause.
fn default_join_order(table_references: &TableReferences) -> JoinOrder {
    table_references
        .joined_tables()
        .iter()
        .enumerate()
        .map(|(i, t)| JoinOrderMember {
            table_id: t.internal_id,
            original_idx: i,
            is_outer: t
                .join_info
                .as_ref()
                .is_some_and(|join_info| join_info.is_outer()),
        })
        .collect()
}

fn optimize_subqueries(
    plan: &mut SelectPlan,
    resolver: &Resolver,
    cache: &mut SubqueryPlanCache,
    save_plans: bool,
) -> Result<()> {
    for table in plan.table_references.joined_tables_mut() {
        if let Table::FromClauseSubquery(from_clause_subquery) = &mut table.table {
            let from_clause_subquery = Arc::make_mut(from_clause_subquery);
            if let Some(cached) = cache.from_clause.remove(&table.internal_id) {
                from_clause_subquery.plan = Box::new(cached);
                continue;
            }
            // Use match to handle both SelectPlan and CompoundSelect variants
            match from_clause_subquery.plan.as_mut() {
                Plan::Select(select_plan) => {
                    optimize_select_plan_with_cache(select_plan, resolver, cache)?
                }
                Plan::CompoundSelect {
                    left, right_most, ..
                } => {
                    optimize_select_plan_with_cache(right_most, resolver, cache)?;
                    for (select_plan, _) in left {
                        optimize_select_plan_with_cache(select_plan, resolver, cache)?;
                    }
                }
                Plan::RecursiveCte(recursive_cte) => {
                    optimize_recursive_cte_query_with_cache(
                        &mut recursive_cte.initial_query,
                        resolver,
                        cache,
                    )?;
                    optimize_recursive_cte_query_with_cache(
                        &mut recursive_cte.recursive_query,
                        resolver,
                        cache,
                    )?;
                }
                Plan::Delete(_) | Plan::Update(_) => {
                    turso_soft_unreachable!(
                        "DELETE/UPDATE plans should not appear in FROM clause subqueries"
                    );
                    return Err(LimboError::InternalError(
                        "DELETE/UPDATE plans should not appear in FROM clause subqueries"
                            .to_string(),
                    ));
                }
            }
            if save_plans {
                cache.from_clause.insert(
                    table.internal_id,
                    from_clause_subquery.plan.as_ref().clone(),
                );
            }
        }
    }

    Ok(())
}

/// Plan each correlated subquery with its expected number of calls.
fn plan_correlated_subqueries(
    plan: &mut SelectPlan,
    resolver: &Resolver,
    subquery_calls: &[CorrelatedSubqueryEstimate],
    cache: &mut SubqueryPlanCache,
    save_plans: bool,
) -> Result<()> {
    for subquery in &mut plan.non_from_clause_subqueries {
        // Write statements plan their subqueries while the statement is built.
        // Planning them again can reuse changed fields such as an ORDER BY that
        // the first plan removed.
        if !subquery.correlated || subquery.origin.is_write_statement() {
            continue;
        }
        let estimate = subquery_calls
            .iter()
            .find(|estimate| estimate.subquery_id == subquery.internal_id);
        subquery.preferred_eval_after_table =
            estimate.and_then(|estimate| estimate.eval_after_table);
        let call_count = estimate
            .map(|estimate| estimate.calls)
            .unwrap_or_else(|| plan.input_cardinality_hint.unwrap_or(1.0))
            .max(1.0);
        let key = CorrelatedPlanKey::new(subquery, call_count);
        let SubqueryState::Unevaluated {
            plan: Some(inner_plan),
        } = &mut subquery.state
        else {
            continue;
        };
        if let Some(cached) = cache.correlated.remove(&key) {
            **inner_plan = cached;
            continue;
        }
        optimize_plan_for_calls(inner_plan, resolver, call_count, cache)?;
        if save_plans {
            cache.correlated.insert(key, inner_plan.as_ref().clone());
        }
    }

    Ok(())
}

/// Set how many times a plan will run, then plan its table reads again.
fn optimize_plan_for_calls(
    plan: &mut Plan,
    resolver: &Resolver,
    call_count: f64,
    cache: &mut SubqueryPlanCache,
) -> Result<()> {
    let mut optimize = |plan: &mut SelectPlan| -> Result<()> {
        if plan
            .input_cardinality_hint
            .is_some_and(|hint| hint >= call_count)
        {
            return Ok(());
        }
        plan.input_cardinality_hint = Some(call_count);
        optimize_select_plan_with_cache(plan, resolver, cache)
    };

    match plan {
        Plan::Select(plan) => optimize(plan),
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            for (plan, _) in left {
                optimize(plan)?;
            }
            optimize(right_most)
        }
        Plan::RecursiveCte(_) | Plan::Delete(_) | Plan::Update(_) => Ok(()),
    }
}

#[expect(clippy::too_many_arguments)]
fn optimize_table_access_with_custom_modules(
    result_columns: &mut [ResultSetColumn],
    table_references: &mut TableReferences,
    available_indexes: &AvailableIndexes,
    subqueries: &[NonFromClauseSubquery],
    where_query: &mut [WhereTerm],
    order_by: &mut Vec<(Box<ast::Expr>, SortOrder, Option<crate::ast::NullsOrder>)>,
    group_by: &mut Option<Box<GroupBy>>,
    limit: &mut Option<Box<Expr>>,
    offset: &mut Option<Box<Expr>>,
    rows_pass_through: bool,
    resolver: &Resolver,
) -> Result<bool> {
    let tables = table_references.joined_tables();
    if tables.is_empty() {
        return Ok(false);
    }

    // group by is not supported for now
    if group_by.is_some() {
        return Ok(false);
    }

    // Only optimize the first table with custom index methods.
    // This allows FTS to be used as the driving table in joins.
    let table = &tables[0];
    let Some(indexes) = available_indexes.indexes_for_table(table.internal_id) else {
        return Ok(false);
    };
    for index in indexes {
        let Some(module) = &index.index_method else {
            continue;
        };
        if index.is_backing_btree_index() {
            continue;
        }
        let definition = module.definition();
        'patterns: for (pattern_idx, pattern) in definition.patterns.iter().enumerate() {
            let Some(pattern_match) = try_match_index_method_pattern(
                pattern,
                table,
                where_query,
                order_by,
                limit,
                offset,
                pattern_idx,
                false, // panic on binding failures
                resolver,
            ) else {
                continue;
            };

            for argument in pattern_match.parameters.values() {
                if !table_mask_from_expr(argument, table_references, subqueries)?.is_empty() {
                    continue 'patterns;
                }
            }

            // A pattern with LIMIT applies the LIMIT to the rows it gives out, so it serves only
            // a query whose rows reach the LIMIT as they leave the WHERE clause, with no
            // aggregate or DISTINCT between.
            if pattern_match.pattern_has_limit && !rows_pass_through {
                continue;
            }

            // Mark WHERE clause as consumed
            if let Some(where_covered) = pattern_match.where_covered {
                where_query[where_covered].consumed = true;
            }

            // Build covered columns mapping and update result_columns.
            // This differs from collect_index_method_candidates: we modify result_columns
            // and increment covered_column_id per matching query column, not per pattern column.
            let mut covered_column_id = 1_000_000;
            let mut covered_columns = HashMap::default();
            for (pattern_column_id, pattern_column) in
                pattern_match.pattern_columns.iter().enumerate()
            {
                let ast::ResultColumn::Expr(pattern_expr, _) = pattern_column else {
                    continue;
                };
                let Some(substituted) =
                    module.result_column(pattern_expr, &pattern_match.parameters)
                else {
                    continue;
                };
                for query_column in result_columns.iter_mut() {
                    if !exprs_are_equivalent(&query_column.expr, &substituted) {
                        continue;
                    }
                    query_column.expr = ast::Expr::Column {
                        database: None,
                        table: table.internal_id,
                        column: covered_column_id,
                        is_rowid_alias: false,
                    };
                    covered_columns.insert(covered_column_id, pattern_column_id);
                    covered_column_id += 1;
                }
            }

            // Calculate whether WHERE is completely covered for ORDER BY/LIMIT clearing
            let where_covered_completely = where_query.is_empty()
                || (pattern_match.where_covered.is_some() && where_query.len() == 1);

            // Only clear ORDER BY/LIMIT/OFFSET if:
            // 1. The pattern explicitly handles them (has ORDER BY/LIMIT), AND
            // 2. WHERE is completely covered (no post-filtering needed)
            // Otherwise, keep them so they're applied after post-filtering
            if pattern_match.pattern_has_order_by && where_covered_completely {
                let _ = order_by.drain(..);
            }
            if pattern_match.pattern_has_limit && where_covered_completely {
                let _ = limit.take();
                let _ = offset.take();
            }

            // Sort and collect arguments
            let arguments = sorted_arguments_from_parameters(&pattern_match.parameters);

            table_references.joined_tables_mut()[0].op =
                Operation::IndexMethodQuery(IndexMethodQuery {
                    index: index.clone(),
                    pattern_idx: pattern_match.pattern_idx,
                    covered_columns,
                    arguments,
                });
            return Ok(true);
        }
    }
    Ok(false)
}

/// We do a single pass over projected, grouping, filtering, and ordering expressions to
/// capture every expression that could be served directly from an expression index,
/// including parts of larger expressions such as `lower(a)` inside an aggregate argument.
/// Example:
///   CREATE INDEX idx ON t(lower(a));
///   SELECT lower(a) FROM t WHERE lower(a) ORDER BY lower(a);
/// Both the SELECT list, WHERE, and ORDER BY can be covered by idx, avoiding a
/// table cursor entirely. Recording them upfront lets both the cost model
/// and covering checks reuse the same facts.
fn register_index_expression_usages_for_plan(
    table_references: &mut TableReferences,
    result_columns: &[ResultSetColumn],
    order_by: &[(Box<ast::Expr>, SortOrder, Option<crate::ast::NullsOrder>)],
    group_by: Option<&GroupBy>,
    where_clause: &mut [WhereTerm],
    available_indexes: &AvailableIndexes,
) -> Result<()> {
    table_references.reset_expression_index_usages();

    let mut register = |expr: &ast::Expr, where_term: Option<&WhereTerm>| {
        walk_expr(expr, &mut |part| {
            let whole_term = where_term.filter(|_| std::ptr::eq(part, expr));
            table_references.register_expression_index_usage(part, whole_term, available_indexes);
            Ok(WalkControl::Continue)
        })
    };

    for rc in result_columns {
        register(&rc.expr, None)?;
    }
    for (expr, _, _) in order_by {
        register(expr, None)?;
    }
    for where_term in where_clause.iter() {
        register(&where_term.expr, Some(where_term))?;
    }

    if let Some(group_by) = group_by {
        for expr in &group_by.exprs {
            register(expr, None)?;
        }
        if let Some(having) = &group_by.having {
            for expr in having {
                register(expr, None)?;
            }
        }
    }
    Ok(())
}

/// Derive a base row-count estimate for a table, preferring ANALYZE stats.
fn base_row_estimate(
    schema: &Schema,
    table: &JoinedTable,
    params: &cost_params::CostModelParams,
) -> RowCountEstimate {
    match &table.table {
        Table::BTree(_) => analyze_row_count(schema, table).map_or_else(
            || RowCountEstimate::hardcoded_fallback(params),
            RowCountEstimate::AnalyzeStats,
        ),
        Table::FromClauseSubquery(subquery) => match subquery.plan.as_ref() {
            Plan::Select(plan) => {
                if let Some(rows) = plan.estimated_output_rows {
                    return RowCountEstimate::AnalyzeStats(rows.max(1.0));
                }
                RowCountEstimate::hardcoded_fallback(params)
            }
            Plan::CompoundSelect {
                left, right_most, ..
            } => {
                // Combine estimates from all branches according to set operation semantics.
                // left = [(A, op1), (B, op2)], right_most = C
                // represents: (A op1 B) op2 C
                // We fold left-to-right: seed with A, then apply op_i with plan_{i+1}.
                let fallback = *RowCountEstimate::hardcoded_fallback(params);
                let est = |p: &SelectPlan| p.estimated_output_rows.unwrap_or(fallback);
                let mut combined = left.first().map_or(
                    right_most.estimated_output_rows.unwrap_or(fallback),
                    |(p, _)| est(p),
                );
                // The estimates to the right of each operator: left[1..].est, then right_most.est
                let rhs_estimates = left
                    .iter()
                    .skip(1)
                    .map(|(p, _)| est(p))
                    .chain(std::iter::once(est(right_most)));
                for ((_, op), rhs) in left.iter().zip(rhs_estimates) {
                    combined = match op {
                        ast::CompoundOperator::UnionAll | ast::CompoundOperator::Union => {
                            combined + rhs
                        }
                        ast::CompoundOperator::Intersect => combined.min(rhs),
                        ast::CompoundOperator::Except => combined,
                    };
                }
                RowCountEstimate::AnalyzeStats(combined.max(1.0))
            }
            _ => RowCountEstimate::hardcoded_fallback(params),
        },
        // The recursive step of a recursive CTE reads one row of the CTE at a
        // time.
        Table::RecursiveCteInput(_) => RowCountEstimate::HardcodedFallback(1.0),
        // FIXME(pg-range-function): PostgreSQL estimates the rows from pg_proc.prorows (1000 for
        // most set-returning functions). The dialect does not return the estimate yet.
        Table::Virtual(vtab)
            if matches!(vtab.vtab_type, crate::vtab::VirtualTableType::Function(_)) =>
        {
            RowCountEstimate::HardcodedFallback(1000.0)
        }
        Table::Virtual(_) => RowCountEstimate::hardcoded_fallback(params),
    }
}

/// Return the row count that ANALYZE stored for a B-tree table, if any.
fn analyze_row_count(schema: &Schema, table: &JoinedTable) -> Option<f64> {
    let Table::BTree(btree) = &table.table else {
        return None;
    };
    let stats = schema
        .analyze_stats
        .table_stats(table.namespace.id, btree.name.as_str())?;
    stats
        .row_count
        .or_else(|| {
            stats
                .index_stats
                .values()
                .find_map(|idx_stat| idx_stat.total_rows)
        })
        .map(|rows| rows as f64)
}

/// Read a group count from ANALYZE for a simple list of table columns.
///
/// For an index that starts with the GROUP BY columns, sqlite_stat1 stores the
/// total row count and the average rows for one key. Dividing them gives the
/// number of groups.
fn group_count_from_analyze(plan: &SelectPlan, group_by: &GroupBy, schema: &Schema) -> Option<f64> {
    let mut table_id = None;
    let mut columns: SmallVec<[usize; 4]> = SmallVec::new();
    for expr in &group_by.exprs {
        let Expr::Column { table, column, .. } = expr else {
            return None;
        };
        if table_id.is_some_and(|id| id != *table) {
            return None;
        }
        table_id = Some(*table);
        columns.push(*column);
    }

    let table_id = table_id?;
    let table = plan
        .table_references
        .joined_tables()
        .iter()
        .find(|table| table.internal_id == table_id)?;
    let btree = table.btree()?;
    let table_stats = schema
        .analyze_stats
        .table_stats(table.namespace.id, btree.name.as_str())?;

    table_stats
        .index_stats
        .iter()
        .filter_map(|(index_name, index_stats)| {
            let index = schema.get_index(table.namespace.id, btree.name.as_str(), index_name)?;
            if index.where_clause.is_some() || index.columns.len() < columns.len() {
                return None;
            }
            let columns_match =
                index
                    .columns
                    .iter()
                    .zip(&columns)
                    .all(|(index_column, group_column)| {
                        index_column.expr.is_none() && index_column.pos_in_table == *group_column
                    });
            if !columns_match {
                return None;
            }
            let total_rows = index_stats.total_rows? as f64;
            let rows_per_group = *index_stats
                .avg_rows_per_distinct_prefix
                .get(columns.len().checked_sub(1)?)? as f64;
            (rows_per_group > 0.0).then_some(total_rows / rows_per_group)
        })
        .fold(None, |best: Option<f64>, groups| {
            Some(best.map_or(groups, |best| best.max(groups)))
        })
}

/// The number of groups of one run of a GROUP BY from the statistics of the
/// grouped columns (`PRAGMA analyze_options`), with the rule of PostgreSQL
/// (estimate_num_groups() of `src/backend/utils/adt/selfuncs.c`). The
/// comments quote the steps of its comment. `rows_of_tables` has the
/// estimated rows of each joined table after the conditions that read only
/// that table, and `input_rows` is the number of rows that the GROUP BY
/// reads.
///
/// `None` if a grouped column has no statistics and is not a rowid. The
/// GROUP BY then keeps the estimate that it has without column statistics.
/// PostgreSQL uses a default of 200 values for such a column.
fn group_count_from_column_stats(
    plan: &SelectPlan,
    group_by: &GroupBy,
    schema: &Schema,
    resolver: &Resolver,
    rows_of_tables: &[f64],
    input_rows: f64,
) -> Option<f64> {
    /// A grouped column with its number of different values. `column` is
    /// `None` for the rowid.
    struct GroupColumn {
        table: usize,
        column: Option<usize>,
        distinct: f64,
    }
    if resolver.ignore_column_stats {
        return None;
    }
    let tables = plan.table_references.joined_tables();
    let mut columns: SmallVec<[GroupColumn; 4]> = SmallVec::new();
    let mut boolean_expressions = 0;
    for expr in &group_by.exprs {
        // "1. Expressions yielding boolean are assumed to contribute two
        // groups, independently of their content".
        if gives_truth_value(expr) {
            boolean_expressions += 1;
            continue;
        }
        // "2. Reduce the given expressions to a list of unique Vars used.
        // For example, GROUP BY a, a + b is treated the same as GROUP BY a,
        // b."
        let mut columns_of_expr: SmallVec<[(TableInternalId, Option<usize>); 2]> = SmallVec::new();
        crate::translate::expr::walk_expr(expr, &mut |expr| -> Result<
            crate::translate::expr::WalkControl,
        > {
            match expr {
                Expr::Column {
                    table,
                    column,
                    database: _database,
                    is_rowid_alias: _is_rowid_alias,
                } => {
                    columns_of_expr.push((*table, Some(*column)));
                }
                Expr::RowId {
                    table,
                    database: _database,
                } => columns_of_expr.push((*table, None)),
                _ => {}
            }
            Ok(crate::translate::expr::WalkControl::Continue)
        })
        .ok()?;
        if columns_of_expr.is_empty() {
            // "If we find any variable-free GROUP BY item, then either it
            // is a constant (and we can ignore it) or it contains a volatile
            // function; in the latter case we punt and assume that each
            // input row will yield a distinct group."
            if crate::translate::expr::expr_is_volatile(expr, resolver).ok()? {
                return Some(input_rows.max(1.0));
            }
            continue;
        }
        for (table_id, column) in columns_of_expr {
            let table = tables
                .iter()
                .position(|table| table.internal_id == table_id)?;
            // add_unique_group_var(): "Drop exact duplicates".
            if columns
                .iter()
                .any(|known| known.table == table && known.column == column)
            {
                continue;
            }
            let distinct = match column {
                Some(column) => ColumnEstimate::of(
                    schema,
                    resolver,
                    &tables[table],
                    tables[table].table.columns().get(column)?,
                )?
                .values(),
                // Each row has a different rowid.
                None => rows_of_table_with_column_stats(schema, &tables[table])?,
            };
            // "3. If the list contains Vars of different relations that are
            // known equal due to equivalence classes, then drop all but one
            // of the Vars from each known-equal set, keeping the one with
            // smallest estimated # of values (since the extra values of the
            // others can't appear in joined rows)."
            let equal = columns.iter_mut().find(|known| {
                known.table != table
                    && where_clause_makes_columns_equal(
                        plan,
                        (tables[known.table].internal_id, known.column),
                        (table_id, column),
                    )
            });
            match equal {
                Some(known) if known.distinct <= distinct => {}
                Some(known) => {
                    *known = GroupColumn {
                        table,
                        column,
                        distinct,
                    };
                }
                None => columns.push(GroupColumn {
                    table,
                    column,
                    distinct,
                }),
            }
        }
    }
    // Steps 4 and 5: the groups of the columns of each table, and their
    // product.
    let mut groups_of_tables: SmallVec<[f64; 2]> = SmallVec::new();
    for (table, joined_table) in tables.iter().enumerate() {
        let mut distinct = columns
            .iter()
            .filter(|column| column.table == table)
            .map(|column| column.distinct)
            .peekable();
        if distinct.peek().is_none() {
            continue;
        }
        groups_of_tables.push(groups_of_table(
            distinct,
            rows_of_table_with_column_stats(schema, joined_table)?,
            *rows_of_tables.get(table)?,
        ));
    }
    Some(groups_of_query(
        groups_of_tables,
        boolean_expressions,
        input_rows,
    ))
}

/// The number of rows that ANALYZE stored for a table that can have column
/// statistics: a B-tree table of the main database.
fn rows_of_table_with_column_stats(schema: &Schema, table: &JoinedTable) -> Option<f64> {
    (table.namespace == crate::namespace::NamespaceRef::root_of(crate::MAIN_DB_ID))
        .then(|| analyze_row_count(schema, table))?
}

/// The result of the expression is a truth value: 0, 1 or NULL. The SQLite
/// dialect has no boolean type, so this function reads the operator at the
/// top of the expression.
fn gives_truth_value(expr: &Expr) -> bool {
    use ast::Operator::{
        And, Equals, Greater, GreaterEquals, Is, IsNot, Less, LessEquals, NotEquals, Or,
    };
    match expr {
        Expr::Parenthesized(exprs) if exprs.len() == 1 => gives_truth_value(&exprs[0]),
        Expr::Binary(_, operator, _) => matches!(
            operator,
            And | Or
                | Equals
                | NotEquals
                | Less
                | LessEquals
                | Greater
                | GreaterEquals
                | Is
                | IsNot
        ),
        Expr::Unary(ast::UnaryOperator::Not, _)
        | Expr::IsNull(_)
        | Expr::NotNull(_)
        | Expr::Like { .. }
        | Expr::Between { .. }
        | Expr::InList { .. }
        | Expr::InSelect { .. }
        | Expr::Exists(_) => true,
        _ => false,
    }
}

/// A WHERE term that is not the ON term of an outer join makes the two
/// columns equal. The optimizer adds the equalities that the terms of a
/// statement imply, so one term is enough for two columns of one class. A
/// column is a table and a column position, or `None` for the rowid.
fn where_clause_makes_columns_equal(
    plan: &SelectPlan,
    left: (TableInternalId, Option<usize>),
    right: (TableInternalId, Option<usize>),
) -> bool {
    let column_of = |expr: &Expr| match expr {
        Expr::Column {
            table,
            column,
            database: _database,
            is_rowid_alias: _is_rowid_alias,
        } => Some((*table, Some(*column))),
        Expr::RowId {
            table,
            database: _database,
        } => Some((*table, None)),
        _ => None,
    };
    plan.where_clause.iter().any(|term| {
        let Expr::Binary(lhs, ast::Operator::Equals, rhs) = &term.expr else {
            return false;
        };
        let sides = (column_of(lhs), column_of(rhs));
        !term.origin.is_outer_join()
            && (sides == (Some(left), Some(right)) || sides == (Some(right), Some(left)))
    })
}

/// SQLite caps the estimated rows of every GROUP BY at 100. Without an ANALYZE group count,
/// assume 100 rows per GROUP BY column instead, so a GROUP BY on several columns is not
/// estimated as tiny.
const GROUP_BY_ROWS_WITHOUT_STATS: f64 = 100.0;

/// Estimate the rows returned by a SELECT after grouping or an aggregate.
/// `rows_of_tables` has the estimated rows of each joined table after the
/// conditions that read only that table.
fn estimate_select_output_rows(
    plan: &SelectPlan,
    input_rows: f64,
    rows_of_tables: &[f64],
    schema: &Schema,
    resolver: &Resolver,
) -> f64 {
    let calls = plan.input_cardinality_hint.unwrap_or(1.0);
    let Some(group_by) = &plan.group_by else {
        return if plan.aggregates.is_empty() {
            input_rows
        } else {
            calls
        };
    };
    if group_by.exprs.is_empty() {
        return calls;
    }
    // The statistics of the columns know the effect of the filters on the
    // number of groups, which the number of an index does not.
    if let Some(groups) = group_count_from_column_stats(
        plan,
        group_by,
        schema,
        resolver,
        rows_of_tables,
        input_rows / calls.max(1.0),
    ) {
        return input_rows.min(calls * groups);
    }
    if let Some(groups) = group_count_from_analyze(plan, group_by, schema) {
        return input_rows.min(calls * groups.max(1.0));
    }
    if !group_by.synthesized {
        let groups = GROUP_BY_ROWS_WITHOUT_STATS.powi(group_by.exprs.len() as i32);
        return input_rows.min(calls * groups);
    }

    let mut table_ids: SmallVec<[TableInternalId; 2]> = SmallVec::new();
    for expr in &group_by.exprs {
        crate::translate::expr::walk_expr(expr, &mut |expr| -> Result<
            crate::translate::expr::WalkControl,
        > {
            let table_id = match expr {
                Expr::Column { table, .. } | Expr::RowId { table, .. } => Some(*table),
                _ => None,
            };
            if let Some(table_id) = table_id {
                if !table_ids.contains(&table_id) {
                    table_ids.push(table_id);
                }
            }
            Ok(crate::translate::expr::WalkControl::Continue)
        })
        .expect("walking a GROUP BY expression cannot fail");
    }
    if table_ids.is_empty() {
        return calls;
    }

    #[cfg(feature = "optimizer_params")]
    let params: &cost_params::CostModelParams = &cost_params::LOADED_PARAMS;
    #[cfg(not(feature = "optimizer_params"))]
    let params: &cost_params::CostModelParams = &cost_params::DEFAULT_PARAMS;

    let rows_per_call = table_ids.iter().try_fold(1.0, |rows, table_id| {
        let table = plan
            .table_references
            .joined_tables()
            .iter()
            .find(|table| table.internal_id == *table_id)?;
        Some(rows * *base_row_estimate(schema, table, params))
    });
    rows_per_call.map_or(input_rows, |rows| input_rows.min(calls * rows))
}

/// Returns true if a WHERE-term predicate is null-rejecting for a table: the
/// term can never be TRUE when every column of the table is NULL. On a row an
/// outer join null-extended, every column of the table IS NULL, so such a
/// term filters that row out — the join then behaves like an inner join and
/// can be rewritten to one.
///
/// Port of SQLite's `impliesNotNullRow` (expr.c). Conservative: returns false
/// when unsure. `IS`, `IS NOT` and `IS NULL` tests, functions, CASE and row
/// values can all turn NULL inputs into TRUE (or into non-NULL values a
/// comparison then accepts), so nothing below them counts. A comparison or an
/// arithmetic expression yields NULL when an input is NULL, so for those it
/// is enough that one input mentions the table.
fn where_term_rejects_null_row(
    expr: &ast::Expr,
    table_id: ast::TableInternalId,
    table_references: Option<&TableReferences>,
    typer: Option<&dyn DialectTyper>,
) -> bool {
    use ast::Operator::*;
    let rejects =
        |expr: &ast::Expr| where_term_rejects_null_row(expr, table_id, table_references, typer);
    let is_direct_virtual_column = |expr: &ast::Expr| {
        let ast::Expr::Column { table, .. } = expr else {
            return false;
        };
        table_references
            .and_then(|tables| tables.find_joined_table_by_internal_id(*table))
            .is_some_and(|table| matches!(table.table, Table::Virtual(_)))
    };
    match expr {
        ast::Expr::Column { table, .. } | ast::Expr::RowId { table, .. } => *table == table_id,

        // These can be TRUE (or produce a non-NULL value) even when every
        // input is NULL, so nothing below them proves anything.
        ast::Expr::Binary(_, Is | IsNot, _)
        | ast::Expr::IsNull(_)
        | ast::Expr::NotNull(_)
        | ast::Expr::Case { .. }
        | ast::Expr::FunctionCall { .. }
        | ast::Expr::FunctionCallStar { .. }
        | ast::Expr::Like { .. } => false,

        // A strict function returns NULL for a NULL argument, so one argument
        // that rejects is enough.
        ast::Expr::Typed(typed) => match typed.as_ref() {
            ast::Typed::Func { function, args, .. } | ast::Typed::Op { function, args, .. } => {
                typer
                    .expect("a typed node has the typer of its dialect")
                    .function_info(*function)
                    .strict
                    && args.iter().any(&rejects)
            }
            // A cast of NULL is NULL.
            ast::Typed::Relabel { arg, .. }
            | ast::Typed::CoerceViaIo { arg, .. }
            | ast::Typed::Collate { arg, .. } => rejects(arg),
            // Other typed nodes can return non-NULL for NULL input, or are not handled yet.
            _ => false,
        },
        ast::Expr::Unresolved(_) => {
            unreachable!("name binding replaces each unresolved node")
        }

        // Both arms must reject on their own: `x OR y` can be TRUE through
        // the other arm, and under a NOT so can `x AND y`. (Top-level WHERE
        // terms are already split on AND, so an AND here sits under a NOT or
        // inside parentheses, where the polarity is unknown.)
        ast::Expr::Binary(lhs, And | Or, rhs) => rejects(lhs) && rejects(rhs),

        // SQLite lets virtual tables interpret `x=NULL` as a usable constraint.
        // A comparison with a virtual column does not prove that either row exists.
        ast::Expr::Binary(
            lhs,
            Equals | NotEquals | Less | LessEquals | Greater | GreaterEquals,
            rhs,
        ) if is_direct_virtual_column(lhs) || is_direct_virtual_column(rhs) => false,

        // A comparison with a NULL input is never TRUE, and an arithmetic or
        // concatenation result with a NULL input is NULL. Either side counts.
        ast::Expr::Binary(lhs, _, rhs) => rejects(lhs) || rejects(rhs),

        // NULL is never in a list. (An empty list has no such guarantee:
        // `x NOT IN ()` is TRUE for NULL x.)
        ast::Expr::InList {
            lhs,
            rhs: in_list_values,
            not: _not,
        } => !in_list_values.is_empty() && rejects(lhs),

        // `x NOT BETWEEN y AND z` can be TRUE for NULL x only when y or z is
        // NULL too, so it is enough that x rejects, or both bounds do.
        ast::Expr::Between {
            lhs,
            start,
            end,
            not: _not,
        } => rejects(lhs) || (rejects(start) && rejects(end)),

        // NULL-propagating wrappers.
        ast::Expr::Unary(_, inner) | ast::Expr::Cast { expr: inner, .. } => rejects(inner),
        ast::Expr::Collate(inner, _) => rejects(inner),
        // A single-element parenthesized expression is just grouping; a
        // row value (more elements) is compared element-wise and can be
        // TRUE with a NULL element.
        ast::Expr::Parenthesized(exprs) => exprs.len() == 1 && rejects(&exprs[0]),

        // Literals, parameters, subqueries, and anything else: no proof.
        _ => false,
    }
}

/// Enforce INDEXED BY / NOT INDEXED hints by validating index existence and
/// filtering constraint candidates accordingly.
fn enforce_indexed_by_hints(
    table_references: &TableReferences,
    available_indexes: &AvailableIndexes,
    where_clause: &[WhereTerm],
    simple_aggregate: Option<&SimpleAggregate>,
    constraints_per_table: &mut [TableConstraints],
) -> Result<()> {
    for (i, table_ref) in table_references.joined_tables().iter().enumerate() {
        let Some(ref indexed) = table_ref.indexed else {
            continue;
        };
        if table_ref.btree().is_none() {
            continue;
        }
        let Some(cs) = constraints_per_table.get_mut(i) else {
            continue;
        };
        match indexed {
            ast::Indexed::IndexedBy(name) => {
                let idx_name = name.as_str();
                if table_ref.btree().is_some_and(|btree| !btree.has_rowid) {
                    crate::bail_parse_error!(
                        "INDEXED BY is not supported on WITHOUT ROWID tables: {}",
                        idx_name
                    );
                }
                // Verify the index exists and belongs to this table.
                let forced_index = available_indexes.btree_index_by_name(
                    table_ref.table.ident_rules(),
                    table_ref.internal_id,
                    idx_name,
                );
                let Some(forced_index) = forced_index else {
                    crate::bail_parse_error!("no such index: {}", idx_name);
                };
                // A partial index can omit rows that a later RIGHT or FULL JOIN must keep.
                // SQLite treats that forced index as unusable, even if its predicate matches WHERE.
                let forced_partial_index_unusable = forced_index.where_clause.is_some()
                    && (table_references.is_left_of_right_or_full_join(table_ref.internal_id)
                        || partial_index_predicate_terms(
                            forced_index.as_ref(),
                            table_ref,
                            where_clause,
                        )
                        .is_none());
                if forced_partial_index_unusable
                    && matches!(simple_aggregate, Some(SimpleAggregate::Count))
                {
                    // SQLite's isSimpleCount() path emits OP_Count without
                    // invoking sqlite3WhereBegin(), so a forced unusable
                    // partial index is ignored here instead of causing
                    // "no query solution".
                    cs.candidates.retain(|c| c.index.is_none());
                    continue;
                }
                if forced_partial_index_unusable {
                    crate::bail_parse_error!("no query solution");
                }
                keep_index_hint_candidates(&mut cs.candidates, Some(forced_index));
            }
            ast::Indexed::NotIndexed => keep_index_hint_candidates(&mut cs.candidates, None),
        }
    }
    Ok(())
}

/// Keep only the access candidates that an INDEXED BY or NOT INDEXED clause allows.
///
/// `forced_index` is the INDEXED BY index, or `None` for NOT INDEXED, which
/// keeps only the rowid candidates. If no WHERE term constrains the forced
/// index, this adds a candidate that scans it.
fn keep_index_hint_candidates(
    candidates: &mut Vec<ConstraintUseCandidate>,
    forced_index: Option<Arc<Index>>,
) {
    let Some(forced_index) = forced_index else {
        candidates.retain(|candidate| candidate.index.is_none());
        return;
    };
    candidates.retain(|candidate| {
        candidate
            .index
            .as_ref()
            .is_some_and(|index| Arc::ptr_eq(index, &forced_index))
    });
    if candidates.is_empty() {
        candidates.push(ConstraintUseCandidate {
            index: Some(forced_index),
            refs: Vec::new(),
        });
    }
}

/// Choose table reads and write them into the query plan.
#[expect(clippy::too_many_arguments)]
fn optimize_table_access(
    schema: &Schema,
    resolver: &Resolver,
    result_columns: &mut [ResultSetColumn],
    table_references: &mut TableReferences,
    available_indexes: &AvailableIndexes,
    where_clause: &mut Vec<WhereTerm>,
    order_by: &mut Vec<(Box<ast::Expr>, SortOrder, Option<crate::ast::NullsOrder>)>,
    group_by: &mut Option<Box<GroupBy>>,
    simple_aggregate: Option<&SimpleAggregate>,
    subqueries: &[NonFromClauseSubquery],
    limit: &mut Option<Box<Expr>>,
    offset: &mut Option<Box<Expr>>,
    initial_input_cardinality: f64,
) -> Result<Option<JoinOrder>> {
    let Some(plan) = find_table_access_plan(
        schema,
        resolver,
        result_columns,
        table_references,
        available_indexes,
        where_clause,
        order_by,
        group_by,
        simple_aggregate,
        subqueries,
        limit,
        offset,
        initial_input_cardinality,
        None,
        true,
        // FIXME: UPDATE and DELETE do not use an IN column in a seek key yet.
        false,
    )?
    else {
        return Ok(None);
    };

    Ok(Some(apply_table_access_plan(
        resolver,
        table_references,
        where_clause,
        order_by,
        group_by,
        plan,
    )?))
}

/// Find the best table reads without writing them into table operations.
#[expect(clippy::too_many_arguments)]
fn find_table_access_plan(
    schema: &Schema,
    resolver: &Resolver,
    result_columns: &mut [ResultSetColumn],
    table_references: &mut TableReferences,
    available_indexes: &AvailableIndexes,
    where_clause: &mut Vec<WhereTerm>,
    order_by: &mut Vec<(Box<ast::Expr>, SortOrder, Option<crate::ast::NullsOrder>)>,
    group_by: &mut Option<Box<GroupBy>>,
    simple_aggregate: Option<&SimpleAggregate>,
    subqueries: &[NonFromClauseSubquery],
    limit: &mut Option<Box<Expr>>,
    offset: &mut Option<Box<Expr>>,
    initial_input_cardinality: f64,
    cost_limit: Option<Cost>,
    rows_pass_through: bool,
    in_seek_keys: bool,
) -> Result<Option<TableAccessPlan>> {
    // When optimizer_params feature is enabled, use lazily-loaded params (cached process-wide).
    // Otherwise, use the compile-time static for zero overhead.
    #[cfg(feature = "optimizer_params")]
    let params: &cost_params::CostModelParams = &cost_params::LOADED_PARAMS;
    #[cfg(not(feature = "optimizer_params"))]
    let params: &cost_params::CostModelParams = &cost_params::DEFAULT_PARAMS;

    if table_references.joined_tables().is_empty() {
        return Ok(None);
    }
    if table_references.joined_tables().len() > TableReferences::MAX_JOINED_TABLES {
        crate::bail_parse_error!(
            "at most {} tables in a join",
            TableReferences::MAX_JOINED_TABLES
        );
    }

    // A WHERE term that is never true on a NULL row lets an outer join drop
    // the NULL rows it would add, which turns it into a stricter join:
    //
    //   t1 LEFT JOIN t2  ... WHERE t2.x = 5   -- runs as t1 JOIN t2
    //   t1 FULL JOIN t2  ... WHERE t2.x = 5   -- runs as t1 RIGHT JOIN t2
    //   t1 FULL JOIN t2  ... WHERE t1.x = 5   -- runs as t1 LEFT JOIN t2
    //   t1 RIGHT JOIN t2 ... WHERE t1.x = 5   -- runs as t1 JOIN t2
    //
    // Like SQLite (select.c, tag-select-0220), this checks each table once,
    // from left to right, and never goes back to change a join it already
    // checked. Expression index usages below depend on which tables can still
    // get NULL rows.
    for table_index in 0..table_references.joined_tables().len() {
        let table = &table_references.joined_tables()[table_index];
        let table_id = table.internal_id;
        let join_type = table
            .join_info
            .as_ref()
            .map(|join_info| join_info.join_type);
        let has_later_right_or_full_join = table_references.is_left_of_right_or_full_join(table_id);

        // An outer join's own ON terms do not prove that its right table has a
        // row. SQLite also ignores inner ON terms to the left of a RIGHT or
        // FULL JOIN, because that join's NULL rows skip them.
        let right_side_must_exist =
            matches!(join_type, Some(JoinType::LeftOuter | JoinType::FullOuter))
                && where_clause.iter().any(|term| {
                    let term_can_reduce_join = if has_later_right_or_full_join {
                        term.origin.join_origin().is_none()
                    } else {
                        !term.origin.is_outer_join()
                    };
                    term_can_reduce_join
                        && where_term_rejects_null_row(
                            &term.expr,
                            table_id,
                            Some(table_references),
                            resolver.catalog.typer_if_any(),
                        )
                });
        if right_side_must_exist {
            let join_info = table_references.joined_tables_mut()[table_index]
                .join_info
                .as_mut()
                .expect("an outer right table has join information");
            join_info.join_type = match join_info.join_type {
                JoinType::LeftOuter => {
                    change_join_origin_to_inner(where_clause, table_id);
                    JoinType::Inner
                }
                JoinType::FullOuter => JoinType::RightOuter,
                _ => unreachable!("only a LEFT or FULL JOIN reaches this branch"),
            };
        }

        if !has_later_right_or_full_join {
            continue;
        }

        // SQLite ignores every ON term for this test. An inner ON term to
        // the left of a RIGHT JOIN does not require that left row to exist.
        let left_side_must_exist = where_clause.iter().any(|term| {
            term.origin.join_origin().is_none()
                && where_term_rejects_null_row(
                    &term.expr,
                    table_id,
                    Some(table_references),
                    resolver.catalog.typer_if_any(),
                )
        });
        if !left_side_must_exist {
            continue;
        }

        for later_table in table_references.joined_tables_mut()[table_index + 1..].iter_mut() {
            let Some(join_info) = later_table.join_info.as_mut() else {
                continue;
            };
            join_info.join_type = match join_info.join_type {
                JoinType::RightOuter => {
                    change_join_origin_to_inner(where_clause, later_table.internal_id);
                    JoinType::Inner
                }
                JoinType::FullOuter => JoinType::LeftOuter,
                other => other,
            };
        }
    }

    let has_expression_idx_or_partial_idx = table_references.joined_tables().iter().any(|t| {
        matches!(&t.table, Table::BTree(_) if available_indexes
            .indexes_for_table(t.internal_id)
            .is_some_and(|indexes| indexes.iter().any(|index| index.is_expression_index() || index.where_clause.is_some())))
    });

    if has_expression_idx_or_partial_idx {
        register_index_expression_usages_for_plan(
            table_references,
            result_columns,
            order_by.as_slice(),
            group_by.as_deref(),
            where_clause,
            available_indexes,
        )?;
    }

    // For single-table queries, try to optimize with custom index methods directly.
    // This is the fast path that preserves the original behavior.
    // Skip when INDEXED BY / NOT INDEXED is specified — those force a specific btree index or table scan.
    let is_single_table = table_references.joined_tables().len() == 1;
    let has_indexed_by_hint = table_references
        .joined_tables()
        .iter()
        .any(|t| t.indexed.is_some());
    if is_single_table && !has_indexed_by_hint {
        let optimized = optimize_table_access_with_custom_modules(
            result_columns,
            table_references,
            available_indexes,
            subqueries,
            where_clause,
            order_by,
            group_by,
            limit,
            offset,
            rows_pass_through,
            resolver,
        )?;
        if optimized {
            return Ok(None);
        }
    }

    let mut access_methods_arena = Vec::new();

    // Most queries read one table, so the list keeps the estimate of one table
    // inline.
    let base_table_rows = table_references
        .joined_tables()
        .iter()
        .map(|t| base_row_estimate(schema, t, params))
        .collect::<SmallVec<[RowCountEstimate; 1]>>();

    // For multi-table queries, collect index method candidates to pass to the DP algorithm.
    // This allows the optimizer to consider index methods at any position in the join order.

    let index_method_candidates = if !is_single_table {
        collect_index_method_candidates(
            table_references,
            available_indexes,
            where_clause,
            order_by,
            group_by,
            limit,
            offset,
            &base_table_rows,
            params,
            resolver,
        )?
    } else {
        Vec::new()
    };
    let simple_aggregate_target = match simple_aggregate {
        Some(sa) => simple_aggregate_order_target(sa, table_references, resolver)?,
        None => None,
    };
    let maybe_order_target = match simple_aggregate_target {
        Some(target) => Some(target),
        None => compute_order_target(
            order_by,
            group_by.as_deref_mut(),
            table_references,
            resolver,
        )?,
    };

    add_implied_column_equalities(where_clause, table_references, resolver)?;
    let mut constraints_per_table = constraints_from_where_clause(
        where_clause,
        table_references,
        available_indexes,
        subqueries,
        schema,
        params,
        resolver,
    )?;
    // FIXME: The loop code of an outer join, and of the unmatched rows of a
    // RIGHT or FULL JOIN, does not support an IN column in a seek key yet.
    let has_right_or_full_join = table_references.has_right_or_full_join();
    for (table, constraints) in table_references
        .joined_tables()
        .iter()
        .zip(constraints_per_table.iter_mut())
    {
        let is_outer = table.join_info.as_ref().is_some_and(JoinInfo::is_outer);
        if !in_seek_keys || is_outer || has_right_or_full_join {
            constraints.remove_in_seek_keys();
        }
    }

    // Enforce INDEXED BY / NOT INDEXED after outer-join rewrites settle, because
    // a null-rejecting WHERE term can turn a LEFT JOIN into an INNER JOIN and
    // then safely prove a forced partial index.
    enforce_indexed_by_hints(
        table_references,
        available_indexes,
        where_clause,
        simple_aggregate,
        &mut constraints_per_table,
    )?;

    let planning_context = JoinPlanningContext {
        maybe_order_target: maybe_order_target.as_ref(),
        cost_limit,
        allow_automatic_index: resolver.automatic_index,
        resolver,
        schema,
        analyze_stats: &schema.analyze_stats,
        available_indexes,
        table_references,
        subqueries,
        where_clause,
        params,
        statement_tables: StatementTables::new(&base_table_rows, params),
    };

    // Each row count of the plan comes from this estimate: the rows of each
    // join, also the join of one table, and the calls of each subquery.
    let cardinality = JoinCardinality::new(
        planning_context,
        table_references.joined_tables(),
        &constraints_per_table,
        &base_table_rows,
        &index_method_candidates,
        initial_input_cardinality,
    )?;
    let Some(best_join_order_result) = compute_best_join_order_with_context(
        table_references.joined_tables(),
        initial_input_cardinality,
        planning_context,
        &constraints_per_table,
        &base_table_rows,
        &mut access_methods_arena,
        &index_method_candidates,
        &cardinality,
    )?
    else {
        return Ok(None);
    };

    let BestJoinOrderResult {
        best_plan,
        best_ordered_plan,
    } = best_join_order_result;

    // See if best_ordered_plan is better than the overall best_plan if we add a sorting penalty
    // to the unordered plan's cost.
    let best_plan = if let Some(best_ordered_plan) = best_ordered_plan {
        let best_unordered_plan_cost = best_plan.cost;
        let best_ordered_plan_cost = best_ordered_plan.cost;
        const SORT_COST_PER_ROW_MULTIPLIER: f64 = 0.001;
        let sorting_penalty = Cost(best_plan.output_cardinality * SORT_COST_PER_ROW_MULTIPLIER);
        if best_unordered_plan_cost + sorting_penalty > best_ordered_plan_cost {
            best_ordered_plan
        } else {
            best_plan
        }
    } else {
        best_plan
    };

    let sort_eliminated = match maybe_order_target.as_ref() {
        Some(order_target) => plan_satisfies_order_target(
            &best_plan,
            &access_methods_arena,
            table_references.joined_tables(),
            &constraints_per_table,
            order_target,
            resolver,
        )?,
        None => false,
    };
    // The selected plan is complete, and its order and its cost do not
    // change from here on.
    attach_hash_searches(
        &planning_context,
        &cardinality,
        &base_table_rows,
        &best_plan,
        &mut access_methods_arena,
        initial_input_cardinality,
    )?;
    let subquery_calls = count_subquery_calls_for_plan(
        &planning_context,
        &cardinality,
        &best_plan,
        &access_methods_arena,
        &constraints_per_table,
    )?;
    let unmatched_right_rows_plans =
        plan_unmatched_right_rows(&planning_context, &base_table_rows, &best_plan)?;

    let mut rows_of_tables = SmallVec::new();
    for table in 0..table_references.joined_tables().len() {
        rows_of_tables.push(cardinality.rows_of_table(table)?);
    }
    Ok(Some(TableAccessPlan {
        access_methods: access_methods_arena,
        constraints: constraints_per_table,
        join: best_plan,
        unmatched_right_rows_plans,
        subquery_calls,
        order_target: maybe_order_target,
        sort_eliminated,
        initial_input_rows: initial_input_cardinality,
        rows_of_tables,
    }))
}

/// Plan the read that finds the unmatched right rows of each RIGHT or FULL JOIN.
///
/// SQLite plans this read as a new query over one table. The read uses only
/// WHERE terms whose source tables are available. It does not use ON terms
/// because those terms decide which right rows match.
///
/// Returns the plan of each joined table, or an empty list when no table has
/// a plan.
fn plan_unmatched_right_rows(
    planning_context: &JoinPlanningContext,
    base_table_rows: &[RowCountEstimate],
    best_plan: &JoinN,
) -> Result<Vec<Option<UnmatchedRightRowsPlan>>> {
    let JoinPlanningContext {
        resolver,
        schema,
        available_indexes,
        table_references,
        subqueries,
        where_clause,
        params,
        ..
    } = *planning_context;
    // Most statements have no RIGHT or FULL JOIN. Their lists stay empty, so
    // the plan of each SELECT, UPDATE and DELETE does not allocate them.
    let mut table_numbers = Vec::new();
    let mut plans = Vec::new();

    for (table_index, table) in table_references.joined_tables().iter().enumerate() {
        // B-tree and virtual sources use the normal access planner again.
        // The emitter has separate paths for materialized and recursive sources.
        if !matches!(table.table, Table::BTree(_) | Table::Virtual(_))
            || !table
                .join_info
                .as_ref()
                .is_some_and(JoinInfo::keeps_right_rows)
        {
            continue;
        }
        if plans.is_empty() {
            table_numbers = best_plan.table_numbers().collect::<Vec<_>>();
            plans = vec![None; table_references.joined_tables().len()];
        }

        let loop_index = table_numbers
            .iter()
            .position(|candidate| *candidate == table_index)
            .expect("the right table of a RIGHT or FULL JOIN must be in the join order");
        // The chosen main-loop order controls the available search values.
        // A prior table can supply a value, but a table in a later loop cannot.
        let available_tables: TableMask =
            table_numbers[..=loop_index].iter().copied().try_collect()?;
        let left_tables: TableMask = table_numbers[..loop_index].iter().copied().try_collect()?;
        // A later RIGHT or FULL JOIN can use this row as its left input.
        // In that case, a WHERE term here can change which later rows match.
        let can_use_where_terms =
            !table_references.is_left_of_right_or_full_join(table.internal_id);
        // This planning copy keeps each WHERE term in its original position.
        // Seek plans and multi-index plans store these positions. A literal true
        // replaces each term that this read cannot use. The term then creates no constraint.
        let mut where_clause_for_unmatched_rows = where_clause.to_vec();
        for term in &mut where_clause_for_unmatched_rows {
            if term.origin.table_function_table() == Some(table.internal_id) {
                // SQLite copies the table-function call into its one-table
                // FROM clause. The copied source has no outer join type, so
                // SQLite marks the new argument constraint as an inner ON term.
                term.origin = WhereTermOrigin::TableFunction(JoinOrigin::Inner(table.internal_id));
                term.consumed = false;
                continue;
            }
            let term_tables = table_mask_from_expr(&term.expr, table_references, subqueries)?;
            if !can_use_where_terms
                || term.origin.join_origin().is_some()
                || !available_tables.contains_all_set_bits_of(&term_tables)
            {
                // `conditions` below leaves out consumed terms, so this is never emitted.
                // ast-grep-ignore: no-untyped-node-after-typing
                term.expr = Expr::Literal(ast::Literal::Numeric("1".to_string()));
                term.consumed = true;
            }
        }
        // SQLite plans the unmatched-right read with a one-table FROM clause.
        // Turso keeps the other table entries for expression binding and table
        // masks. It clears their join metadata so they do not add join barriers.
        let mut tables_for_unmatched_rows = table_references.clone();
        for table in tables_for_unmatched_rows.joined_tables_mut() {
            table.join_info = None;
        }
        let unmatched_table = &tables_for_unmatched_rows.joined_tables()[table_index];
        let mut term_collations = vec![None; where_clause_for_unmatched_rows.len()];
        let mut constraints_for_unmatched_rows = table_constraints_from_where_clause(
            unmatched_table,
            &where_clause_for_unmatched_rows,
            &mut term_collations,
            &tables_for_unmatched_rows,
            available_indexes,
            subqueries,
            schema,
            params,
            resolver,
        )?;
        constraints_for_unmatched_rows.remove_in_seek_keys();
        // The main plan already checked that the INDEXED BY index exists. The
        // unmatched-row read follows the same hint, as in SQLite.
        if let Some(indexed) = &table.indexed {
            let forced_index = match indexed {
                ast::Indexed::IndexedBy(name) => Some(
                    available_indexes
                        .btree_index_by_name(
                            table.table.ident_rules(),
                            table.internal_id,
                            name.as_str(),
                        )
                        .expect("the main plan checked that the INDEXED BY index exists"),
                ),
                ast::Indexed::NotIndexed => None,
            };
            // The main plan can prove a partial index predicate with an ON
            // term. This read has no ON terms, so it must prove the predicate
            // again.
            let forced_partial_index_unusable =
                partial_index(forced_index.as_ref()).is_some_and(|index| {
                    partial_index_predicate_terms(
                        index,
                        unmatched_table,
                        &where_clause_for_unmatched_rows,
                    )
                    .is_none()
                });
            if forced_partial_index_unusable {
                crate::bail_parse_error!("no query solution");
            }
            keep_index_hint_candidates(
                &mut constraints_for_unmatched_rows.candidates,
                forced_index,
            );
        }
        // The chosen prefix gives the access planner the same table position
        // and the same prior tables as the main plan.
        let join_prefix = table_numbers[..=loop_index]
            .iter()
            .map(|&original_idx| {
                let table = &table_references.joined_tables()[original_idx];
                JoinOrderMember {
                    table_id: table.internal_id,
                    original_idx,
                    is_outer: table.join_info.as_ref().is_some_and(JoinInfo::is_outer),
                }
            })
            .collect::<Vec<_>>();
        let base_row_count = base_table_rows[table_index];
        // This read runs once. It does not set the final result order, and no
        // other query form supplies a cost limit for this read.
        let search = AccessMethodSearch {
            planning_context: &JoinPlanningContext {
                maybe_order_target: None,
                cost_limit: None,
                // In SQLite, `WHERE_RIGHT_JOIN` mode disables automatic indexes.
                allow_automatic_index: false,
                table_references: &tables_for_unmatched_rows,
                where_clause: &where_clause_for_unmatched_rows,
                ..*planning_context
            },
            rhs_table: unmatched_table,
            rhs_constraints: &constraints_for_unmatched_rows,
            lhs_mask: &left_tables,
            join_order: &join_prefix,
            // The result subroutine evaluates all WHERE terms after matching.
            ready_where: &[],
            input_cardinality: 1.0,
            table_rows: TableRows::new(base_row_count, params),
            // This read is planned once, so there is no work to share.
            multi_index_work: None,
            key_containment: None,
        };
        let Some(access_method) = search.find_best_access_method()? else {
            // The rowid candidate, or the INDEXED BY candidate, can always scan the table.
            return Err(LimboError::InternalError(
                "the unmatched-row read found no access method".to_string(),
            ));
        };
        // SQLite compiles subqueries in its copied WHERE clause again. The new
        // code must run after the left sources enter their NULL-row state.
        let unmatched_rows_subqueries = subqueries
            .iter()
            .filter(|subquery| {
                where_clause_for_unmatched_rows.iter().any(|term| {
                    !term.consumed && expr_references_subquery_id(&term.expr, subquery.internal_id)
                })
            })
            .cloned()
            .collect();
        let operation = operation_for_unmatched_right_rows(
            resolver,
            table_references,
            unmatched_table,
            where_clause,
            &mut where_clause_for_unmatched_rows,
            &constraints_for_unmatched_rows,
            access_method,
        )?;
        let conditions = where_clause_for_unmatched_rows
            .iter()
            .filter(|term| !term.consumed)
            .map(|term| term.expr.clone())
            .collect();
        plans[table_index] = Some(UnmatchedRightRowsPlan {
            operation,
            subqueries: unmatched_rows_subqueries,
            conditions,
        });
    }

    Ok(plans)
}

/// Build the operation for an unmatched-right read.
///
/// B-tree metadata refers to the original clause. A table function uses the
/// constraints that SQLite creates again for its one-table read.
fn operation_for_unmatched_right_rows(
    resolver: &Resolver,
    table_references: &TableReferences,
    unmatched_table: &JoinedTable,
    original_where_clause: &[WhereTerm],
    where_clause_for_unmatched_rows: &mut [WhereTerm],
    table_constraints: &TableConstraints,
    access_method: AccessMethod,
) -> Result<Operation> {
    match access_method.params {
        AccessMethodParams::BTreeTable {
            iter_dir,
            index,
            build_index,
            constraint_refs,
            hash_search,
        } => {
            turso_assert!(
                !build_index && hash_search.is_none(),
                "the unmatched-right pass cannot build an index or a hash table"
            );
            if let Some(index) = partial_index(index.as_ref()) {
                // SQLite proves the partial-index predicate in its copied
                // one-table query, where this source has no outer join type.
                mark_partial_index_predicate_terms_consumed(
                    index,
                    unmatched_table,
                    where_clause_for_unmatched_rows,
                    false,
                );
            }
            if constraint_refs.is_empty() {
                return Ok(Operation::Scan(Scan::BTreeTable { iter_dir, index }));
            }
            mark_seek_constraints_consumed(
                &table_constraints.constraints,
                &constraint_refs,
                where_clause_for_unmatched_rows,
                false,
                false,
            );
            btree_search_operation(
                &table_constraints.constraints,
                &constraint_refs,
                iter_dir,
                index,
                original_where_clause,
                table_references,
                resolver,
            )
        }
        AccessMethodParams::InSeek {
            index,
            affinity,
            where_term_idx,
        } => {
            let source = in_seek_source(&original_where_clause[where_term_idx].expr, affinity)?;
            where_clause_for_unmatched_rows[where_term_idx].consumed = true;
            Ok(Operation::Search(Search::InSeek { index, source }))
        }
        AccessMethodParams::MultiIndexScan {
            branches,
            where_term_idx,
            set_op,
        } => {
            where_clause_for_unmatched_rows[where_term_idx].consumed = true;
            if let SetOperation::Intersection {
                additional_consumed_terms,
            } = &set_op
            {
                for term_index in additional_consumed_terms {
                    where_clause_for_unmatched_rows[term_index].consumed = true;
                }
            }
            build_multi_index_scan_operation(
                branches,
                set_op,
                original_where_clause,
                table_references,
                resolver,
            )
        }
        // The arguments read no table on the left. A LATERAL reference is refused for a join
        // that keeps unmatched right rows.
        AccessMethodParams::FunctionScan => Ok(unmatched_table.op.clone()),
        AccessMethodParams::VirtualTable(access) => build_vtab_scan_op(
            where_clause_for_unmatched_rows,
            table_constraints,
            &access.idx_num,
            &access.idx_str,
            &access.constraints,
            &access.constraint_usages,
            Some(table_references),
            false,
        ),
        _ => Err(LimboError::InternalError(
            "the unmatched-right pass chose an unsupported table read".to_string(),
        )),
    }
}

/// Change an outer-join origin to an inner-join origin.
///
/// SQLite keeps its `EP_InnerON` marker after it reduces the join. A later
/// RIGHT JOIN must still know that the term came from ON or USING.
fn change_join_origin_to_inner(where_clause: &mut [WhereTerm], table_id: ast::TableInternalId) {
    for term in where_clause {
        term.origin = match term.origin {
            WhereTermOrigin::Join(JoinOrigin::Outer(table)) if table == table_id => {
                WhereTermOrigin::Join(JoinOrigin::Inner(table))
            }
            WhereTermOrigin::TableFunction(JoinOrigin::Outer(table)) if table == table_id => {
                WhereTermOrigin::TableFunction(JoinOrigin::Inner(table))
            }
            origin => origin,
        }
    }
}

/// Write chosen table reads into the query plan.
fn apply_table_access_plan(
    resolver: &Resolver,
    table_references: &mut TableReferences,
    where_clause: &mut [WhereTerm],
    order_by: &mut Vec<(Box<ast::Expr>, SortOrder, Option<crate::ast::NullsOrder>)>,
    group_by: &mut Option<Box<GroupBy>>,
    plan: TableAccessPlan,
) -> Result<JoinOrder> {
    let TableAccessPlan {
        access_methods: mut access_methods_arena,
        constraints: constraints_per_table,
        join: best_plan,
        unmatched_right_rows_plans,
        subquery_calls: _,
        order_target: maybe_order_target,
        sort_eliminated,
        initial_input_rows,
        rows_of_tables: _,
    } = plan;

    if sort_eliminated {
        let order_target = maybe_order_target
            .as_ref()
            .expect("a sort can only be removed when the query has an order target");
        match &order_target.purpose {
            OrderTargetPurpose::EliminatesSort(EliminatesSortBy::Group) => {
                if let Some(group) = group_by.as_mut() {
                    group.sort_elided = true;
                }
            }
            OrderTargetPurpose::EliminatesSort(EliminatesSortBy::Order) => {
                order_by.clear();
            }
            OrderTargetPurpose::EliminatesSort(EliminatesSortBy::GroupByAndOrder) => {
                if let Some(group) = group_by.as_mut() {
                    group.sort_elided = true;
                }
                order_by.clear();
            }
            OrderTargetPurpose::Extremum | OrderTargetPurpose::Distinct => {}
        }
    }

    for table in table_references.joined_tables_mut() {
        table.plan_estimate = None;
        table.hash_search = None;
    }
    let mut input_rows = initial_input_rows;
    let mut total_cost = 0.0;
    for (position, (table_idx, access_method_idx)) in best_plan
        .table_numbers()
        .zip(best_plan.best_access_methods())
        .enumerate()
    {
        let access_method = &access_methods_arena[access_method_idx];
        total_cost += access_method.cost.0;
        let output_rows = best_plan.prefix_cardinalities[position];
        table_references.joined_tables_mut()[table_idx].plan_estimate = Some(TablePlanEstimate {
            input_rows,
            rows_per_input: if input_rows == 0.0 {
                0.0
            } else {
                output_rows / input_rows
            },
            output_rows,
            access_cost: access_method.cost.0,
            total_cost,
        });
        input_rows = output_rows;
    }

    // Collect hash join build/probe table indices. Build tables are excluded from the main
    // join order because they are consumed during hash build. A table may appear as both
    // probe and build (probe->build chaining) only when the build input is materialized.
    let (hash_join_build_tables, hash_join_probe_tables): (TableMask, TableMask) = best_plan
        .best_access_methods()
        .filter_map(|am_idx| {
            let arena = &access_methods_arena;
            arena.get(am_idx).and_then(|am| {
                if let AccessMethodParams::HashJoin {
                    build_table_idx,
                    probe_table_idx,
                    ..
                } = &am.params
                {
                    Some((*build_table_idx, *probe_table_idx))
                } else {
                    None
                }
            })
        })
        .try_unzip()?;
    #[cfg(debug_assertions)]
    {
        let mut probe_tables: TableMask = TableMask::default();
        let mut build_tables: HashMap<usize, bool> = HashMap::default();
        let mut pos_by_table: Vec<Option<usize>> =
            vec![None; table_references.joined_tables().len()];
        for (pos, table_idx) in best_plan.table_numbers().enumerate() {
            pos_by_table[table_idx] = Some(pos);
        }

        for am_idx in best_plan.best_access_methods() {
            let arena = &access_methods_arena;
            let Some(am) = arena.get(am_idx) else {
                continue;
            };
            if let AccessMethodParams::HashJoin {
                build_table_idx,
                probe_table_idx,
                materialize_build_input,
                ..
            } = &am.params
            {
                if let (Some(build_pos), Some(probe_pos)) = (
                    pos_by_table[*build_table_idx],
                    pos_by_table[*probe_table_idx],
                ) {
                    turso_assert!(
                        probe_pos == build_pos + 1,
                        "hash join build/probe tables are not adjacent in join order"
                    );
                }
                probe_tables.set(*probe_table_idx)?;
                build_tables.insert(*build_table_idx, *materialize_build_input);
            }
        }

        for (build_table_idx, materialize_build_input) in build_tables {
            if probe_tables.get(build_table_idx) {
                turso_assert!(
                    materialize_build_input,
                    "probe->build chaining requires materialized build input"
                );
            }
        }
    }
    let hash_join_build_only_tables: TableMask = hash_join_build_tables
        .iter()
        .filter(|table_idx| !hash_join_probe_tables.get(*table_idx))
        .try_collect()?;

    // A collect of a filter does not know the number of tables, so its list
    // starts with room for 4 entries, also for one table.
    let mut best_join_order = JoinOrder::with_capacity(best_plan.data.len());
    best_join_order.extend(
        best_plan
            .table_numbers()
            .filter(|table_number| {
                !hash_join_build_tables.get(*table_number)
                    || hash_join_probe_tables.get(*table_number)
            })
            .map(|table_number| JoinOrderMember {
                table_id: table_references.joined_tables_mut()[table_number].internal_id,
                original_idx: table_number,
                is_outer: table_references.joined_tables_mut()[table_number]
                    .join_info
                    .as_ref()
                    .is_some_and(|join_info| join_info.is_outer()),
            }),
    );

    // Mutate the Operations in `joined_tables` to use the selected access methods.
    // We iterate over ALL tables (including hash join build tables) to set their operations,
    // even though build tables are not in best_join_order.
    for (i, (table_idx, access_method_idx)) in best_plan
        .table_numbers()
        .zip(best_plan.best_access_methods())
        .enumerate()
    {
        // Skip tables that already have an IndexMethodQuery operation set.
        // This happens when the first table was optimized with a custom index (e.g., FTS)
        // and we're continuing to optimize remaining tables in a multi-table query.
        if matches!(
            table_references.joined_tables()[table_idx].op,
            Operation::IndexMethodQuery(_)
        ) {
            continue;
        }
        let access_method = &mut access_methods_arena[access_method_idx];
        match &mut access_method.params {
            AccessMethodParams::BTreeTable {
                iter_dir,
                index,
                build_index,
                constraint_refs,
                hash_search,
            } => {
                let hash_search = hash_search.take();
                // For a table with a hash search: which terms were consumed
                // before the access of the table consumes its terms.
                let consumed_before: Option<Vec<bool>> = hash_search
                    .as_ref()
                    .map(|_| where_clause.iter().map(|term| term.consumed).collect());
                if *build_index {
                    turso_assert!(index.is_none(), "a new temporary index must not exist yet");
                    let prior_tables: TableMask =
                        best_plan.table_numbers().take(i).try_collect()?;
                    *constraint_refs = constraints::usable_constraints_for_lhs_mask(
                        &constraints_per_table[table_idx].constraints,
                        &constraints_per_table[table_idx].temporary_index_terms,
                        &prior_tables,
                        table_idx,
                    )
                    .into_vec();
                    turso_assert!(
                        !constraint_refs.is_empty(),
                        "a temporary index must have a search key"
                    );
                    *index = Some(Arc::new(ephemeral_index_build(
                        &table_references.joined_tables()[table_idx],
                        table_references,
                        &constraints_per_table[table_idx].constraints,
                        constraint_refs,
                        where_clause,
                        resolver,
                    )?));
                    *build_index = false;
                }
                if constraint_refs.is_empty() {
                    if let Some(index) = partial_index(index.as_ref()) {
                        let is_outer_join = table_references.joined_tables()[table_idx]
                            .join_info
                            .as_ref()
                            .is_some_and(|join_info| join_info.is_outer());
                        mark_partial_index_predicate_terms_consumed(
                            index,
                            &table_references.joined_tables()[table_idx],
                            where_clause,
                            is_outer_join,
                        );
                    }
                    table_references.joined_tables_mut()[table_idx].op =
                        Operation::Scan(Scan::BTreeTable {
                            iter_dir: *iter_dir,
                            index: index.clone(),
                        });
                } else {
                    let is_outer_join = table_references.joined_tables()[table_idx]
                        .join_info
                        .as_ref()
                        .is_some_and(|join_info| join_info.is_outer());
                    let defer_cross_table_constraints = hash_join_build_only_tables.get(table_idx);
                    if let Some(index) = partial_index(index.as_ref()) {
                        mark_partial_index_predicate_terms_consumed(
                            index,
                            &table_references.joined_tables()[table_idx],
                            where_clause,
                            is_outer_join,
                        );
                    }
                    mark_seek_constraints_consumed(
                        &constraints_per_table[table_idx].constraints,
                        constraint_refs,
                        where_clause,
                        is_outer_join,
                        defer_cross_table_constraints,
                    );
                    table_references.joined_tables_mut()[table_idx].op = btree_search_operation(
                        &constraints_per_table[table_idx].constraints,
                        constraint_refs,
                        *iter_dir,
                        index.clone(),
                        where_clause,
                        table_references,
                        resolver,
                    )?;
                }
                // The loop body of the table tests no consumed term. A row of
                // the hash table passes the terms of the hash search, and a
                // row of the other access passes the terms that this access
                // consumed above. Thus each of the two ways to read the table
                // tests the terms that only the other way makes true, before
                // the body (see `open_hash_search_loop` for the program).
                if let (Some(mut hash_search), Some(consumed_before)) =
                    (hash_search, consumed_before)
                {
                    let hash_terms: BitSet = hash_search
                        .keys
                        .iter()
                        .map(|key| key.where_clause_idx)
                        .chain(hash_search.prefilter.iter().copied())
                        .try_collect()?;
                    for (position, term) in where_clause.iter_mut().enumerate() {
                        let is_hash_term = hash_terms.get(position);
                        let is_access_term = term.consumed && !consumed_before[position];
                        if is_hash_term && !term.consumed {
                            hash_search.other_checks.push(position);
                            term.consumed = true;
                        } else if is_access_term && !is_hash_term {
                            hash_search.hash_checks.push(position);
                        }
                    }
                    let table = &table_references.joined_tables()[table_idx];
                    hash_search.key_labels = hash_search
                        .keys
                        .iter()
                        .map(|key| {
                            let build_expr = key.get_build_expr(where_clause);
                            let name = if let Expr::Column { column, .. } = build_expr {
                                table.columns()[*column].name.as_str()
                            } else if matches!(build_expr, Expr::RowId { .. }) {
                                "rowid"
                            } else {
                                "<expr>"
                            };
                            format!("{name}=?")
                        })
                        .collect();
                    table_references.joined_tables_mut()[table_idx].hash_search = Some(hash_search);
                }
            }
            AccessMethodParams::VirtualTable(access) => {
                let table_id = table_references.joined_tables()[table_idx].internal_id;
                table_references.joined_tables_mut()[table_idx].op = build_vtab_scan_op(
                    where_clause,
                    &constraints_per_table[table_idx],
                    &access.idx_num,
                    &access.idx_str,
                    &access.constraints,
                    &access.constraint_usages,
                    Some(table_references),
                    table_references.outer_join_may_null_extend(table_id),
                )?;
            }
            AccessMethodParams::Subquery { iter_dir } => {
                table_references.joined_tables_mut()[table_idx].op =
                    Operation::Scan(Scan::Subquery {
                        iter_dir: *iter_dir,
                    });
            }
            AccessMethodParams::RecursiveCteInput => {
                table_references.joined_tables_mut()[table_idx].op =
                    Operation::Scan(Scan::RecursiveCteInput);
            }
            // Name binding already put the arguments in the scan.
            AccessMethodParams::FunctionScan => {}
            AccessMethodParams::MaterializedSubquery {
                index,
                constraint_refs,
                iter_dir,
            } => {
                let table_constraints = constraints_per_table
                    .iter()
                    .find(|c| c.table_id == table_references.joined_tables()[table_idx].internal_id)
                    .expect("should have constraints for this table");

                mark_seek_constraints_consumed(
                    &table_constraints.constraints,
                    constraint_refs,
                    where_clause,
                    false,
                    false,
                );

                // Build seek definition from the constraints
                let seek_def = build_seek_def_from_constraints(
                    &table_constraints.constraints,
                    constraint_refs,
                    *iter_dir,
                    where_clause,
                    Some(table_references),
                    Some(resolver),
                )?;

                table_references.joined_tables_mut()[table_idx].op =
                    Operation::Search(Search::Seek {
                        index: Some(index.clone()),
                        seek_def: Box::new(seek_def),
                    });
            }
            AccessMethodParams::HashJoin {
                build_table_idx,
                probe_table_idx,
                join_keys,
                mem_budget,
                materialize_build_input,
                use_bloom_filter,
                join_type,
            } => {
                // Mark WHERE clause terms as consumed since we're using hash join
                for join_key in join_keys.iter() {
                    where_clause[join_key.where_clause_idx].consumed = true;
                }
                // Set up hash join operation on the probe table
                table_references.joined_tables_mut()[table_idx].op =
                    Operation::HashJoin(HashJoinOp {
                        build_table_idx: *build_table_idx,
                        probe_table_idx: *probe_table_idx,
                        join_keys: join_keys.clone(),
                        mem_budget: *mem_budget,
                        materialize_build_input: *materialize_build_input,
                        use_bloom_filter: *use_bloom_filter,
                        join_type: *join_type,
                    });
            }
            AccessMethodParams::IndexMethod {
                query,
                where_covered,
            } => {
                // Mark WHERE clause term as consumed if the index method covered it
                if let Some(idx) = where_covered {
                    where_clause[*idx].consumed = true;
                }
                // Set up the index method query operation
                table_references.joined_tables_mut()[table_idx].op =
                    Operation::IndexMethodQuery(IndexMethodQuery::clone(query));
            }
            AccessMethodParams::MultiIndexScan {
                branches,
                where_term_idx,
                set_op,
            } => {
                // Mark the primary WHERE clause term as consumed
                where_clause[*where_term_idx].consumed = true;
                // For intersection, also mark additional consumed terms
                if let SetOperation::Intersection {
                    additional_consumed_terms,
                } = set_op
                {
                    for term_idx in additional_consumed_terms.iter() {
                        where_clause[term_idx].consumed = true;
                    }
                }

                table_references.joined_tables_mut()[table_idx].op =
                    build_multi_index_scan_operation(
                        std::mem::take(branches),
                        set_op.clone(),
                        where_clause,
                        table_references,
                        resolver,
                    )?;
            }
            AccessMethodParams::InSeek {
                index,
                affinity,
                where_term_idx,
            } => {
                let source = in_seek_source(&where_clause[*where_term_idx].expr, *affinity)?;
                let is_outer_join = table_references.joined_tables()[table_idx]
                    .join_info
                    .as_ref()
                    .is_some_and(|join_info| join_info.is_outer());
                if let Some(index) = partial_index(index.as_ref()) {
                    mark_partial_index_predicate_terms_consumed(
                        index,
                        &table_references.joined_tables()[table_idx],
                        where_clause,
                        is_outer_join,
                    );
                }
                where_clause[*where_term_idx].consumed = true;
                table_references.joined_tables_mut()[table_idx].op =
                    Operation::Search(Search::InSeek {
                        index: index.clone(),
                        source,
                    });
            }
        }
    }

    // The list is empty when no table has a plan.
    let mut unmatched_right_rows_plans = unmatched_right_rows_plans.into_iter();
    for table in table_references.joined_tables_mut() {
        table.unmatched_right_rows_plan = unmatched_right_rows_plans.next().flatten().map(Box::new);
    }

    // Only a plan with a hash join needs the positions of its probe and build
    // tables. Most plans have none, and do not allocate the lists.
    let has_hash_join = table_references
        .joined_tables()
        .iter()
        .any(|table| matches!(table.op, Operation::HashJoin(_)));
    if has_hash_join {
        let mut probe_pos_by_table: Vec<Option<usize>> =
            vec![None; table_references.joined_tables().len()];
        let mut hash_build_by_probe: Vec<Option<usize>> =
            vec![None; table_references.joined_tables().len()];
        for (pos, member) in best_join_order.iter().enumerate() {
            let table = &table_references.joined_tables()[member.original_idx];
            if let Operation::HashJoin(hash_join_op) = &table.op {
                probe_pos_by_table[member.original_idx] = Some(pos);
                hash_build_by_probe[member.original_idx] = Some(hash_join_op.build_table_idx);
            }
        }
        let selected_build_searches: Vec<bool> = table_references
            .joined_tables()
            .iter()
            .map(|table| matches!(table.op, Operation::Search(_)))
            .collect();

        // If hash-join build constraints are still evaluated later (not consumed),
        // avoid materializing the build input to reduce redundant scans.
        for table in table_references.joined_tables_mut().iter_mut() {
            let Operation::HashJoin(hash_join_op) = &mut table.op else {
                continue;
            };
            if !hash_join_op.materialize_build_input {
                continue;
            }
            let Some(probe_pos) = best_join_order
                .iter()
                .position(|member| member.original_idx == hash_join_op.probe_table_idx)
            else {
                continue;
            };
            let build_table_was_prior_probe = probe_pos_by_table
                .get(hash_join_op.build_table_idx)
                .copied()
                .flatten()
                .is_some_and(|pos| pos < probe_pos);
            if build_table_was_prior_probe {
                continue;
            }
            let mut prior_mask: TableMask = best_join_order[..probe_pos]
                .iter()
                .map(|member| member.original_idx)
                .try_collect()?;
            // A hash build table is read through its probe table. Include it when
            // checking which earlier tables can filter this build input.
            for member in &best_join_order[..probe_pos] {
                if let Some(build_table_idx) = hash_build_by_probe[member.original_idx] {
                    prior_mask.set(build_table_idx)?;
                }
            }
            let join_key_indices: BitSet = hash_join_op
                .join_keys
                .iter()
                .map(|key| key.where_clause_idx)
                .try_collect()?;
            let build_constraints = &constraints_per_table[hash_join_op.build_table_idx];
            let mut has_prior_constraints = false;
            for constraint in build_constraints.constraints.iter() {
                if !constraint.lhs_mask.intersects(&prior_mask) {
                    continue;
                }
                if join_key_indices.get(constraint.where_clause_pos.0) {
                    continue;
                }
                has_prior_constraints = true;
                break;
            }
            if !has_prior_constraints && !selected_build_searches[hash_join_op.build_table_idx] {
                hash_join_op.materialize_build_input = false;
            }
        }
    }

    // A hash build whose input is not materialized reads every row of the build
    // table's b-tree with its own cursor, so the access method chosen for the
    // build table never runs. Replace it with a table scan. Otherwise the cursor
    // of that access method is opened but never positioned, and an expression
    // that an index of the access method stores is read from it as NULL.
    let scanned_build_tables: Vec<usize> = table_references
        .joined_tables()
        .iter()
        .filter_map(|table| match &table.op {
            Operation::HashJoin(hash_join_op) if !hash_join_op.materialize_build_input => {
                Some(hash_join_op.build_table_idx)
            }
            _ => None,
        })
        .collect();
    for build_table_idx in scanned_build_tables {
        let build_table = &mut table_references.joined_tables_mut()[build_table_idx];
        turso_assert!(
            !matches!(build_table.op, Operation::HashJoin(_)),
            "a hash join probe table cannot be a build table whose input is not materialized"
        );
        build_table.op = Operation::default_scan_for(&build_table.table);
    }

    Ok(best_join_order)
}

/// Build a multi-index operation for the main loop or an unmatched-right read.
fn build_multi_index_scan_operation(
    branches: Vec<MultiIndexBranchParams>,
    set_op: SetOperation,
    where_clause: &[WhereTerm],
    table_references: &TableReferences,
    resolver: &Resolver,
) -> Result<Operation> {
    let mut planned_branches = Vec::with_capacity(branches.len());
    for branch in branches {
        let access = match branch.access {
            MultiIndexBranchAccessParams::Seek {
                constraints,
                constraint_refs,
            } => MultiIndexBranchAccess::Seek {
                seek_def: build_seek_def_from_constraints(
                    &constraints,
                    &constraint_refs,
                    // Multi-index branches always read in the forward direction.
                    IterationDirection::Forwards,
                    where_clause,
                    Some(table_references),
                    Some(resolver),
                )?,
            },
            MultiIndexBranchAccessParams::InSeek { source } => {
                MultiIndexBranchAccess::InSeek { source }
            }
        };
        planned_branches.push(MultiIndexBranch {
            index: branch.index,
            access,
            union_residuals: branch.residuals,
        });
    }

    Ok(Operation::MultiIndexScan(MultiIndexScanOp {
        branches: planned_branches,
        set_op,
    }))
}

/// Build a B-tree search for the main loop or an unmatched-right read.
fn btree_search_operation(
    constraints: &[Constraint],
    constraint_refs: &[RangeConstraintRef],
    iter_dir: IterationDirection,
    index: Option<Arc<Index>>,
    where_clause: &[WhereTerm],
    table_references: &TableReferences,
    resolver: &Resolver,
) -> Result<Operation> {
    if index.is_some() {
        return Ok(Operation::Search(Search::Seek {
            index,
            seek_def: Box::new(build_seek_def_from_constraints(
                constraints,
                constraint_refs,
                iter_dir,
                where_clause,
                Some(table_references),
                Some(resolver),
            )?),
        }));
    }
    turso_assert_eq!(
        constraint_refs.len(),
        1,
        "expected exactly one constraint for rowid seek",
        {"constraint_refs": format!("{constraint_refs:?}")}
    );
    if let Some(eq) = &constraint_refs[0].eq {
        return Ok(Operation::Search(Search::RowidEq {
            cmp_expr: constraints[eq.constraint_pos]
                .get_constraining_expr(where_clause, Some(table_references), Some(resolver))
                .1,
        }));
    }
    Ok(Operation::Search(Search::Seek {
        index: None,
        seek_def: Box::new(build_seek_def_from_constraints(
            constraints,
            constraint_refs,
            iter_dir,
            where_clause,
            Some(table_references),
            Some(resolver),
        )?),
    }))
}

fn in_seek_source(in_expr: &Expr, affinity: Affinity) -> Result<InSeekSource> {
    if let Some((_, values)) = crate::translate::expr::in_list_operands(in_expr) {
        return Ok(InSeekSource::LiteralList {
            values: values.into_iter().cloned().collect(),
            affinity,
        });
    }
    match in_expr {
        Expr::SubqueryResult {
            query_type: SubqueryType::In { cursor_id, .. },
            subquery_id: _subquery_id,
            lhs: _lhs,
            not_in: _not_in,
        } => Ok(InSeekSource::Subquery {
            cursor_id: *cursor_id,
        }),
        _ => Err(LimboError::InternalError(
            "InSeek where term is not an InList or SubqueryResult expression".into(),
        )),
    }
}

#[expect(clippy::too_many_arguments)]
fn build_vtab_scan_op(
    where_clause: &mut [WhereTerm],
    table_constraints: &TableConstraints,
    idx_num: &i32,
    idx_str: &Option<String>,
    vtab_constraints: &[ConstraintInfo],
    constraint_usages: &[ConstraintUsage],
    referenced_tables: Option<&TableReferences>,
    outer_join_may_add_nulls: bool,
) -> Result<Operation> {
    if constraint_usages.len() != vtab_constraints.len() {
        return Err(LimboError::ExtensionError(format!(
            "Constraint usage count mismatch (expected {}, got {})",
            vtab_constraints.len(),
            constraint_usages.len()
        )));
    }

    let mut constraints = vec![None; constraint_usages.len()];
    let mut arg_count = 0;

    for (i, vtab_constraint) in vtab_constraints.iter().enumerate() {
        let usage = constraint_usages[i];
        let argv_index = match usage.argv_index {
            Some(idx) if idx >= 1 && (idx as usize) <= constraint_usages.len() => idx,
            Some(idx) => {
                return Err(LimboError::ExtensionError(format!(
                    "argv_index {} is out of valid range [1..{}]",
                    idx,
                    constraint_usages.len()
                )));
            }
            None => continue,
        };

        let zero_based_argv_index = (argv_index - 1) as usize;
        if constraints[zero_based_argv_index].is_some() {
            return Err(LimboError::ExtensionError(format!(
                "duplicate argv_index {argv_index}"
            )));
        }

        let constraint = &table_constraints.constraints[vtab_constraint.index];
        let where_term = &mut where_clause[constraint.where_clause_pos.0];
        // A source argument defines the virtual table, so it never filters a
        // NULL-extended row. Other omitted terms must test that NULL row.
        if usage.omit
            && (!outer_join_may_add_nulls
                || where_term.origin.is_outer_join()
                || where_term.origin.table_function_table() == Some(table_constraints.table_id))
        {
            where_term.consumed = true;
        }
        let (_, expr, _) = constraint.get_constraining_expr(where_clause, referenced_tables, None);
        constraints[zero_based_argv_index] = Some(expr);
        arg_count += 1;
    }

    // Verify that used indices form a contiguous sequence starting from 1
    let constraints = constraints
        .into_iter()
        .take(arg_count)
        .enumerate()
        .map(|(i, c)| {
            c.ok_or_else(|| {
                LimboError::ExtensionError(format!(
                    "argv_index values must form contiguous sequence starting from 1, missing index {}",
                    i + 1
                ))
            })
        })
        .collect::<Result<Vec<_>>>()?;

    Ok(Operation::Scan(Scan::VirtualTable {
        idx_num: *idx_num,
        idx_str: idx_str.clone(),
        constraints,
    }))
}

/// Mark WHERE clause terms as consumed when they are covered by a seek
/// (index seek, ephemeral auto-index seek, or rowid seek).
///
/// `is_outer_join`: skip consuming non-ON WHERE terms for outer joins, because
/// the cursor may land on a NULL-extended row that the WHERE filter must still
/// reject (e.g. `SELECT * FROM t1 LEFT JOIN t2 ON false WHERE t2.id = 5`).
///
/// `defer_cross_table`: skip cross-table constraints for hash-join build-only
/// tables that lack a main-loop cursor — the probe side will evaluate them.
fn mark_seek_constraints_consumed(
    constraints: &[Constraint],
    constraint_refs: &[RangeConstraintRef],
    where_clause: &mut [WhereTerm],
    is_outer_join: bool,
    defer_cross_table: bool,
) {
    for cref in constraint_refs.iter() {
        for pos in [
            cref.eq.as_ref().map(|e| e.constraint_pos),
            cref.lower_bound,
            cref.upper_bound,
        ] {
            let Some(pos) = pos else { continue };
            let constraint = &constraints[pos];
            let where_term = &mut where_clause[constraint.where_clause_pos.0];
            if where_term.consumed {
                continue;
            }
            if is_outer_join && !where_term.origin.is_outer_join() {
                continue;
            }
            if defer_cross_table && !constraint.lhs_mask.is_empty() {
                continue;
            }
            where_term.consumed = true;
        }
    }
}

pub(super) fn mark_partial_index_predicate_terms_consumed(
    index: &Index,
    table_reference: &JoinedTable,
    where_clause: &mut [WhereTerm],
    is_outer_join: bool,
) {
    let predicate_terms = partial_index_predicate_terms(index, table_reference, where_clause)
        .expect("selected partial index predicate must be implied by query");
    for term_idx in predicate_terms {
        let where_term = &mut where_clause[term_idx];
        if where_term.consumed {
            continue;
        }
        if is_outer_join
            && where_term.origin.join_origin()
                != Some(JoinOrigin::Outer(table_reference.internal_id))
        {
            continue;
        }
        where_term.consumed = true;
    }
}

#[derive(Debug, PartialEq, Clone)]
enum ConstantConditionEliminationResult {
    Continue,
    ImpossibleCondition,
}

/// Remove constant true terms and report when a constant false term means no rows.
///
/// SQLite keeps every false inner ON term when the FROM list has a RIGHT or
/// FULL JOIN. This conservative rule keeps later unmatched-right scans reachable.
fn eliminate_constant_conditions(
    where_clause: &mut [WhereTerm],
    has_right_or_full_join: bool,
) -> Result<ConstantConditionEliminationResult> {
    let mut i = 0;
    while i < where_clause.len() {
        let predicate = &where_clause[i];
        if predicate.expr.is_always_true()? {
            // true predicates can be removed since they don't affect the result
            where_clause[i].consumed = true;
            i += 1;
        } else if predicate.expr.is_always_false()? {
            let join_origin = predicate.origin.join_origin();
            // SQLite does not turn these ON terms into a whole-query pre-test.
            // An outer ON term can make a NULL row. An inner ON term to
            // the left of a RIGHT or FULL JOIN can still leave unmatched right rows.
            if join_origin.is_some_and(JoinOrigin::is_outer)
                || (join_origin.is_some() && has_right_or_full_join)
            {
                i += 1;
                continue;
            }
            where_clause
                .iter_mut()
                .for_each(|term| term.consumed = true);
            return Ok(ConstantConditionEliminationResult::ImpossibleCondition);
        } else {
            i += 1;
        }
    }

    Ok(ConstantConditionEliminationResult::Continue)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AlwaysTrueOrFalse {
    AlwaysTrue,
    AlwaysFalse,
}

/**
  Helper trait for expressions that can be optimized
  Implemented for ast::Expr
*/
pub(super) trait Optimizable {
    // if the expression is a constant expression that, when evaluated as a condition, is always true or false
    // return a [ConstantPredicate].
    fn check_always_true_or_false(&self) -> Result<Option<AlwaysTrueOrFalse>>;
    fn is_always_true(&self) -> Result<bool> {
        Ok(self.check_always_true_or_false()? == Some(AlwaysTrueOrFalse::AlwaysTrue))
    }
    fn is_always_false(&self) -> Result<bool> {
        Ok(self.check_always_true_or_false()? == Some(AlwaysTrueOrFalse::AlwaysFalse))
    }
    fn is_constant(&self, resolver: &Resolver<'_>) -> bool;
    fn is_nonnull(&self, properties: &impl ExprProperties) -> bool;
}

impl Optimizable for ast::Expr {
    /// Returns true if the expressions is (verifiably) non-NULL.
    /// It might still be non-NULL even if we return false; we just
    /// weren't able to prove it.
    /// This function is currently very conservative, and will return false
    /// for any expression where we aren't sure and didn't bother to find out
    /// by writing more complex code.
    fn is_nonnull(&self, properties: &impl ExprProperties) -> bool {
        match self {
            Expr::SubqueryResult { .. } => false,
            Expr::Between {
                lhs, start, end, ..
            } => {
                lhs.is_nonnull(properties)
                    && start.is_nonnull(properties)
                    && end.is_nonnull(properties)
            }
            Expr::Binary(_, ast::Operator::Modulus | ast::Operator::Divide, _) => false, // 1 % 0, 1 / 0
            Expr::Binary(_, ast::Operator::ArrowRight | ast::Operator::ArrowRightShift, _) => false, // JSON path may be absent, yielding NULL
            Expr::Binary(lhs, _, rhs) => lhs.is_nonnull(properties) && rhs.is_nonnull(properties),
            Expr::Case {
                when_then_pairs,
                else_expr,
                ..
            } => {
                // With no ELSE, the CASE yields NULL when no WHEN matches.
                // Otherwise its result is one of the THEN values or the ELSE
                // value, so it is non-null only when all of those are. The base
                // is only compared in the WHEN tests and never becomes the
                // result, so its nullability does not matter.
                when_then_pairs
                    .iter()
                    .all(|(_, then)| then.is_nonnull(properties))
                    && else_expr
                        .as_ref()
                        .is_some_and(|else_expr| else_expr.is_nonnull(properties))
            }
            Expr::Cast { expr, .. } => expr.is_nonnull(properties),
            Expr::Collate(expr, _) => expr.is_nonnull(properties),
            Expr::DoublyQualified(..) => {
                panic!("Do not call is_nonnull before DoublyQualified has been rewritten as Column")
            }
            Expr::Exists(..) => false,
            Expr::FunctionCall { .. } => false,
            Expr::FunctionCallStar { .. } => false,
            Expr::Typed(typed) => {
                matches!(typed.as_ref(), ast::Typed::Const { value, .. } if !value.is_null())
            }
            Expr::Unresolved(_) => unreachable!("name binding replaces each unresolved node"),
            // A merged USING column is NULL when all of its source columns are NULL.
            Expr::MergedColumn(_) => false,
            Expr::Id(..) => panic!("Do not call is_nonnull before Id has been rewritten as Column"),
            // A rowid alias column reads the rowid itself.
            Expr::Column {
                table,
                is_rowid_alias: true,
                ..
            } => properties.rowid_is_nonnull(*table),
            Expr::Column { table, column, .. } => properties.column_is_nonnull(*table, *column),
            Expr::RowId { table, .. } => properties.rowid_is_nonnull(*table),
            Expr::InList { lhs, rhs, .. } => {
                lhs.is_nonnull(properties)
                    && (rhs.is_empty() || rhs.iter().all(|v| v.is_nonnull(properties)))
            }
            Expr::InSelect { .. } => false,
            Expr::InTable { .. } => false,
            Expr::IsNull(..) => true,
            Expr::Like {
                op: ast::LikeOperator::Regexp,
                ..
            } => false,
            Expr::Like {
                lhs, rhs, escape, ..
            } => {
                lhs.is_nonnull(properties)
                    && rhs.is_nonnull(properties)
                    && escape
                        .as_ref()
                        .is_none_or(|escape| escape.is_nonnull(properties))
            }
            Expr::Literal(literal) => match literal {
                ast::Literal::Numeric(_) => true,
                ast::Literal::String(_) => true,
                ast::Literal::Blob(_) => true,
                ast::Literal::Keyword(_) => true,
                ast::Literal::Null => false,
                ast::Literal::True => true,
                ast::Literal::False => true,
                ast::Literal::CurrentDate => true,
                ast::Literal::CurrentTime => true,
                ast::Literal::CurrentTimestamp => true,
            },
            Expr::Name(..) => false,
            Expr::NotNull(..) => true,
            Expr::Parenthesized(exprs) => exprs.iter().all(|expr| expr.is_nonnull(properties)),
            Expr::Qualified(..) => {
                panic!("Do not call is_nonnull before Qualified has been rewritten as Column")
            }
            Expr::Raise(..) => false,
            Expr::Subquery(..) => false,
            Expr::Unary(_, expr) => expr.is_nonnull(properties),
            Expr::Parameter(..) => false,
            Expr::Register { .. } => false, // Register values can be null
            Expr::AggregateOfEnclosingQuery { .. } => false,
            Expr::Default => false,
        }
    }
    /// Returns true if the expression is a constant i.e. does not depend on columns and can be evaluated only once during the execution
    fn is_constant(&self, resolver: &Resolver<'_>) -> bool {
        match self {
            Expr::SubqueryResult { .. } => false,
            Expr::Between {
                lhs, start, end, ..
            } => {
                lhs.is_constant(resolver)
                    && start.is_constant(resolver)
                    && end.is_constant(resolver)
            }
            Expr::Binary(expr, _, expr1) => {
                expr.is_constant(resolver) && expr1.is_constant(resolver)
            }
            Expr::Case {
                base,
                when_then_pairs,
                else_expr,
            } => {
                base.as_ref().is_none_or(|base| base.is_constant(resolver))
                    && when_then_pairs.iter().all(|(when, then)| {
                        when.is_constant(resolver) && then.is_constant(resolver)
                    })
                    && else_expr
                        .as_ref()
                        .is_none_or(|else_expr| else_expr.is_constant(resolver))
            }
            Expr::Cast { expr, .. } => expr.is_constant(resolver),
            Expr::Collate(expr, _) => expr.is_constant(resolver),
            // Not constant. Normally rewritten to Expr::Column by the optimizer,
            // but CHECK constraints bypass the rewrite pass and legitimately
            // contain DoublyQualified nodes.
            Expr::DoublyQualified(_, _, _) => false,
            Expr::Exists(_) => false,
            Expr::FunctionCall {
                args,
                name,
                filter_over,
                ..
            } => {
                if filter_over.over_clause.is_some() {
                    return false;
                }
                let Some(func) = resolver
                    .resolve_function(name.as_str(), args.len())
                    .ok()
                    .flatten()
                else {
                    return false;
                };
                // Like SQLite's SQLITE_FUNC_SLOCHNG functions, the date and time
                // functions return the same value for the whole statement, so they
                // can be computed once instead of on every row.
                let same_for_whole_statement = func.is_deterministic()
                    || matches!(func, Func::Scalar(f) if f.is_date_time_function());
                same_for_whole_statement && args.iter().all(|arg| arg.is_constant(resolver))
            }
            Expr::FunctionCallStar { .. } => false,
            // Only an immutable call is computed once. A stable call such as current_setting()
            // runs for each row, to see what a volatile set_config() did before it.
            Expr::Typed(typed) => {
                // A CaseTest or CoerceToDomainValue node gets its value from the node around it,
                // and an aggregate or a window call from the rows. PostgreSQL never folds
                // CoerceToDomain, so its checks fail only when a row needs the value.
                let mut constant = !matches!(
                    typed.as_ref(),
                    ast::Typed::CaseTest { .. }
                        | ast::Typed::CoerceToDomainValue { .. }
                        | ast::Typed::CoerceToDomain { .. }
                        | ast::Typed::Aggregate { .. }
                        | ast::Typed::WindowFunc { .. }
                ) && crate::translate::expr::typed_node_volatility(
                    typed,
                    resolver.catalog.typer(),
                ) == crate::dialect::FunctionVolatility::Immutable;
                typed.for_each_child(&mut |child| {
                    constant = constant && child.is_constant(resolver)
                });
                constant
            }
            Expr::Unresolved(_) => unreachable!("name binding replaces each unresolved node"),
            // A merged USING column reads table columns, so its value changes from row to row.
            Expr::MergedColumn(_) => false,
            Expr::Id(_) => true,
            Expr::Column { .. } => false,
            Expr::RowId { .. } => false,
            Expr::InList { lhs, rhs, .. } => {
                lhs.is_constant(resolver)
                    && (rhs.is_empty() || rhs.iter().all(|v| v.is_constant(resolver)))
            }
            Expr::InSelect { .. } => {
                false // might be constant, too annoying to check subqueries etc. implement later
            }
            Expr::InTable { .. } => false,
            Expr::IsNull(expr) => expr.is_constant(resolver),
            Expr::Like {
                lhs, rhs, escape, ..
            } => {
                lhs.is_constant(resolver)
                    && rhs.is_constant(resolver)
                    && escape
                        .as_ref()
                        .is_none_or(|escape| escape.is_constant(resolver))
            }
            Expr::Literal(_) => true,
            Expr::Name(_) => false,
            Expr::NotNull(expr) => expr.is_constant(resolver),
            Expr::Parenthesized(exprs) => exprs.iter().all(|expr| expr.is_constant(resolver)),
            // Not constant. Normally rewritten to Expr::Column by the optimizer,
            // but CHECK constraints bypass the rewrite pass and legitimately
            // contain Qualified nodes.
            Expr::Qualified(_, _) => false,
            Expr::Raise(_, expr) => expr.as_ref().is_none_or(|expr| expr.is_constant(resolver)),
            Expr::Subquery(_) => false,
            Expr::Unary(_, expr) => expr.is_constant(resolver),
            Expr::Parameter(_) => true,
            Expr::Register { .. } | Expr::AggregateOfEnclosingQuery { .. } => false,
            Expr::Default => true,
        }
    }
    /// Returns true if the expression is a constant expression that, when evaluated as a condition, is always true or false
    fn check_always_true_or_false(&self) -> Result<Option<AlwaysTrueOrFalse>> {
        match self {
            // The engine doesn't know the dialect's truth rules, so typed
            // values are tested at run time.
            // FIXME(pg-const-fold): PostgreSQL folds constant expressions of
            // immutable functions before planning (eval_const_expressions).
            // Typed calls are not folded.
            Self::Typed(_) => Ok(None),
            Self::Unresolved(_) => unreachable!("name binding replaces each unresolved node"),
            Self::Literal(lit) => match lit {
                ast::Literal::Numeric(b) => {
                    if let Ok(int_value) = b.parse::<i64>() {
                        return Ok(Some(if int_value == 0 {
                            AlwaysTrueOrFalse::AlwaysFalse
                        } else {
                            AlwaysTrueOrFalse::AlwaysTrue
                        }));
                    }
                    if let Ok(float_value) = b.parse::<f64>() {
                        return Ok(Some(if float_value == 0.0 {
                            AlwaysTrueOrFalse::AlwaysFalse
                        } else {
                            AlwaysTrueOrFalse::AlwaysTrue
                        }));
                    }

                    Ok(None)
                }
                ast::Literal::String(s) => {
                    // Use Numeric::from to match SQLite's string-to-numeric conversion,
                    // which extracts leading numeric prefixes (e.g., '9S' -> 9, 'abc' -> 0).
                    // `s` is the quoted source text, so convert the value of the literal:
                    // in '''1' the value is `'1`, which has no numeric prefix. Trimming
                    // every quote from both ends would read it as 1.
                    let value = crate::translate::expr::sanitize_string(s);
                    let numeric = Numeric::from(value.as_str());
                    match numeric.to_bool() {
                        true => Ok(Some(AlwaysTrueOrFalse::AlwaysTrue)),
                        false => Ok(Some(AlwaysTrueOrFalse::AlwaysFalse)),
                    }
                }
                _ => Ok(None),
            },
            Self::Unary(op, expr) => {
                if *op == ast::UnaryOperator::Not {
                    let trivial = expr.check_always_true_or_false()?;
                    return Ok(trivial.map(|t| match t {
                        AlwaysTrueOrFalse::AlwaysTrue => AlwaysTrueOrFalse::AlwaysFalse,
                        AlwaysTrueOrFalse::AlwaysFalse => AlwaysTrueOrFalse::AlwaysTrue,
                    }));
                }

                if *op == ast::UnaryOperator::Negative {
                    let trivial = expr.check_always_true_or_false()?;
                    return Ok(trivial);
                }

                Ok(None)
            }
            Self::InList { lhs: _, not, rhs } => {
                if rhs.is_empty() {
                    return Ok(Some(if *not {
                        AlwaysTrueOrFalse::AlwaysTrue
                    } else {
                        AlwaysTrueOrFalse::AlwaysFalse
                    }));
                }

                Ok(None)
            }
            Self::Binary(lhs, op, rhs) => {
                let lhs_trivial = lhs.check_always_true_or_false()?;
                let rhs_trivial = rhs.check_always_true_or_false()?;
                match op {
                    ast::Operator::And => {
                        if lhs_trivial == Some(AlwaysTrueOrFalse::AlwaysFalse)
                            || rhs_trivial == Some(AlwaysTrueOrFalse::AlwaysFalse)
                        {
                            return Ok(Some(AlwaysTrueOrFalse::AlwaysFalse));
                        }
                        if lhs_trivial == Some(AlwaysTrueOrFalse::AlwaysTrue)
                            && rhs_trivial == Some(AlwaysTrueOrFalse::AlwaysTrue)
                        {
                            return Ok(Some(AlwaysTrueOrFalse::AlwaysTrue));
                        }

                        Ok(None)
                    }
                    ast::Operator::Or => {
                        if lhs_trivial == Some(AlwaysTrueOrFalse::AlwaysTrue)
                            || rhs_trivial == Some(AlwaysTrueOrFalse::AlwaysTrue)
                        {
                            return Ok(Some(AlwaysTrueOrFalse::AlwaysTrue));
                        }
                        if lhs_trivial == Some(AlwaysTrueOrFalse::AlwaysFalse)
                            && rhs_trivial == Some(AlwaysTrueOrFalse::AlwaysFalse)
                        {
                            return Ok(Some(AlwaysTrueOrFalse::AlwaysFalse));
                        }

                        Ok(None)
                    }
                    _ => Ok(None),
                }
            }
            _ => Ok(None),
        }
    }
}

fn ephemeral_index_build(
    table_reference: &JoinedTable,
    table_references: &TableReferences,
    constraints: &[Constraint],
    constraint_refs: &[RangeConstraintRef],
    where_clause: &[WhereTerm],
    resolver: &Resolver<'_>,
) -> Result<Index> {
    let make_index_column = |i: usize, c: &Column| -> Result<IndexColumn> {
        let expr = match c.generated_type() {
            GeneratedType::Virtual { .. } => c.generated_expr().cloned(),
            GeneratedType::Stored { .. } | GeneratedType::NotGenerated => None,
        };
        let is_key = constraint_refs.iter().any(|c| c.table_col_pos == Some(i));
        Ok(IndexColumn {
            name: c.name.clone(),
            order: SortOrder::Asc,
            nulls_order: None,
            pos_in_table: i,
            collation: constraints::temporary_index_collation(
                c,
                is_key,
                resolver.catalog.typer_if_any(),
            )?,
            explicit_collation: None,
            default: c.default.clone(),
            expr: expr.map(Box::new),
        })
    };
    let mut ephemeral_columns: crate::alloc::Vec<IndexColumn> = table_reference
        .columns()
        .iter()
        .enumerate()
        // Only copy columns that the query reads.
        .filter(|(index, _)| table_reference.column_is_used(*index))
        .map(|(i, c)| make_index_column(i, c))
        .try_collect::<Result<_>>()??;
    // sort so that constraints first, then rest in whatever order they were in in the table
    ephemeral_columns.sort_by(|a, b| {
        let a_constraint = constraint_refs
            .iter()
            .enumerate()
            .find(|(_, c)| c.table_col_pos == Some(a.pos_in_table));
        let b_constraint = constraint_refs
            .iter()
            .enumerate()
            .find(|(_, c)| c.table_col_pos == Some(b.pos_in_table));
        match (a_constraint, b_constraint) {
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (Some((a_idx, _)), Some((b_idx, _))) => a_idx.cmp(&b_idx),
            (None, None) => Ordering::Equal,
        }
    });
    // A WITHOUT ROWID table has no rowid to keep index entries distinct, so rows
    // that agree on every column the query reads would collapse into one entry.
    // Append the missing PRIMARY KEY columns so each row keeps a unique key.
    if let Some(btree) = table_reference.table.btree().filter(|b| !b.has_rowid) {
        for (pk_name, _) in btree.primary_key_columns.iter() {
            let (pos, column) = btree.get_column(pk_name).ok_or_else(|| {
                LimboError::InternalError(format!(
                    "PRIMARY KEY column {pk_name} not found in table {}",
                    btree.name.key()
                ))
            })?;
            if ephemeral_columns.iter().all(|c| c.pos_in_table != pos) {
                ephemeral_columns.try_push(make_index_column(pos, column)?)?;
            }
        }
    }
    let prefilter = autoindex_prefilter(
        table_reference,
        table_references,
        constraints,
        constraint_refs,
        where_clause,
        resolver,
    );
    let ephemeral_index = Index {
        name: Ident::internal(format!(
            "ephemeral_{}_{}",
            table_reference.table.legacy_name(),
            table_reference.internal_id
        )),
        columns: ephemeral_columns,
        unique: false,
        ephemeral: true,
        table_name: table_reference.table.legacy_name(),
        root_page: 0,
        where_clause: None,
        prefilter: prefilter.map(Box::new),
        has_rowid: table_reference
            .table
            .btree()
            .is_some_and(|btree| btree.has_rowid),
        index_method: None,
        on_conflict: None,
        constraint: None,
        // An automatic index has no key expression and no partial index WHERE
        // clause. The prefilter is in Index::prefilter.
        bound: None,
    };

    Ok(ephemeral_index)
}

/// Find conditions that can filter rows while an automatic index is built.
///
/// For example, given:
///
/// ```sql
/// SELECT *
/// FROM accounts AS a
/// JOIN events AS e ON e.account_id = a.id
/// WHERE e.created_at >= '2024-01-01';
/// ```
///
/// `e.account_id = a.id` needs the current account, so it is applied when the
/// index is searched. The date condition needs only an event row and a fixed
/// value, so rows before that date can be left out of the index entirely.
fn autoindex_prefilter(
    table_reference: &JoinedTable,
    table_references: &TableReferences,
    constraints: &[Constraint],
    constraint_refs: &[RangeConstraintRef],
    where_clause: &[WhereTerm],
    resolver: &Resolver<'_>,
) -> Option<Expr> {
    let is_outer_join = table_reference
        .join_info
        .as_ref()
        .is_some_and(JoinInfo::is_outer);
    if table_reference
        .join_info
        .as_ref()
        .is_some_and(JoinInfo::is_full_outer)
    {
        return None;
    }

    let mut term_positions = SmallVec::<[usize; 4]>::new();
    for constraint_ref in constraint_refs {
        for constraint_pos in [
            constraint_ref.eq.as_ref().map(|eq| eq.constraint_pos),
            constraint_ref.lower_bound,
            constraint_ref.upper_bound,
        ] {
            let Some(constraint_pos) = constraint_pos else {
                continue;
            };
            let constraint = &constraints[constraint_pos];
            let Some(column_pos) = constraint.table_col_pos else {
                continue;
            };
            let column = &table_reference.columns()[column_pos];
            let depends_on_another_table = !constraint.lhs_mask.is_empty();
            let is_virtual_column = column.is_virtual_generated();
            let is_array = column.array_dimensions() > 0;
            if depends_on_another_table || is_virtual_column || is_array {
                continue;
            }

            let term_pos = constraint.where_clause_pos.0;
            let term = &where_clause[term_pos];
            let runs_before_outer_join_condition = is_outer_join
                && term.origin.join_origin()
                    != Some(JoinOrigin::Outer(table_reference.internal_id));
            let comes_from_another_outer_join = term
                .origin
                .join_origin()
                .and_then(JoinOrigin::outer_table)
                .is_some_and(|table_id| table_id != table_reference.internal_id);
            let depends_on_outer_query = expr_references_outer_query(&term.expr, table_references);
            let contains_subquery = expr_references_any_subquery(&term.expr);
            // The build scans inner rows whose keys might never be searched.
            // Do not make a possibly failing expression run for those rows.
            let can_fail_for_unused_row = expression_can_fail_on_input(
                &term.expr,
                &ExprContext::new(Some(table_references), resolver),
            );
            let was_already_added = term_positions.contains(&term_pos);
            if runs_before_outer_join_condition
                || comes_from_another_outer_join
                || depends_on_outer_query
                || contains_subquery
                || can_fail_for_unused_row
                || was_already_added
            {
                continue;
            }
            term_positions.push(term_pos);
        }
    }

    term_positions
        .into_iter()
        .map(|term_pos| where_clause[term_pos].expr.clone())
        .reduce(|left, right| Expr::Binary(Box::new(left), ast::Operator::And, Box::new(right)))
}

/// Build a [SeekDef] for a given list of [Constraint]s
fn build_seek_def_from_constraints(
    constraints: &[Constraint],
    constraint_refs: &[RangeConstraintRef],
    iter_dir: IterationDirection,
    where_clause: &[WhereTerm],
    referenced_tables: Option<&TableReferences>,
    resolver: Option<&Resolver>,
) -> Result<SeekDef> {
    if constraint_refs.is_empty() {
        // Zero-prefix seeks are used for extremum scans over an already ordered
        // source: start at one end of the cursor and stop after the first
        // qualifying row.
        return Ok(equality_seek_def(Vec::new(), iter_dir));
    }
    // Extract the key values and operators
    let key = constraint_refs
        .iter()
        .map(|cref| {
            cref.as_seek_range_constraint(constraints, where_clause, referenced_tables, resolver)
        })
        .collect();

    let seek_def = build_seek_def(iter_dir, key)?;
    Ok(seek_def)
}

/// Build a [SeekDef] for a given [SeekRangeConstraint] and [IterationDirection].
/// To be usable as a seek key, all but potentially the last term must be equalities.
/// The last term can be a nonequality (range with potentially one unbounded range).
///
/// There are two parts to the seek definition:
/// 1. start [SeekKey], which specifies the key that we will use to seek to the first row that matches the index key.
/// 2. end [SeekKey], which specifies the key that we will use to terminate the index scan that follows the seek.
///
/// There are some nuances to how, and which parts of, the index key can be used in the start and end [SeekKey]s,
/// depending on the operator and iteration order. [range_seek_key] gives the key for each bound of the last column.
///
/// But to illustrate the general idea, consider the following examples:
///
/// 1. For example, having two conditions like (x>10 AND y>20) cannot be used as a valid [SeekKey] GT(x:10, y:20)
///    because the first row greater than (x:10, y:20) might be (x:11, y:19), which does not satisfy the where clause.
///    In this case, only GT(x:10) must be used as the [SeekKey], and rows with y <= 20 must be filtered as a regular condition expression for each value of x.
///
/// 2. In contrast, having (x=10 AND y>20) forms a valid index key GT(x:10, y:20) because after the seek, we can simply terminate as soon as x > 10,
///    i.e. use GT(x:10, y:20) as the start [SeekKey] and GT(x:10) as the end.
///
/// The preceding examples are for an ascending index. The logic is similar for descending indexes, but an important distinction is that
/// since a descending index is laid out in reverse order, the comparison operators are reversed, e.g. LT becomes GT, LE becomes GE, etc.
/// So when you see e.g. a SeekOp::GT for a descending index, it actually means that we are seeking the first row where the index key is LESS than the seek key.
///
#[turso_macros::spec(requires: key.iter().rev().skip(1).all(|k| k.eq.is_some()))]
fn build_seek_def(
    iter_dir: IterationDirection,
    mut key: Vec<SeekRangeConstraint>,
) -> Result<SeekDef> {
    turso_assert!(!key.is_empty());
    let last = key.last().unwrap();

    // if we searching for exact key - emit definition immediately with prefix as a full key
    if last.eq.is_some() {
        return Ok(equality_seek_def(key, iter_dir));
    }
    turso_assert!(last.lower_bound.is_some() || last.upper_bound.is_some());

    // pop last key as we will do some form of range search
    let last = key.pop().unwrap();
    let stored_nulls = last.nulls_order;
    // after that all key components must be equality constraints
    turso_debug_assert!(key.iter().all(|k| k.eq.is_some()));

    let has_prefix = !key.is_empty();
    let apply_null_boundaries = |start: &mut SeekKey, end: &mut SeekKey| {
        // Sometimes we must add an extra NULL to the key on purpose.
        // We do this so scans over composite indexes match SQLite exactly.
        //
        // A range with only one bound leaves the other side of the scan
        // without a key: the scan just runs until the prefix stops matching.
        // That is a problem when the NULLs of the range column live on that
        // side, because the scan would walk into them, and a comparison like
        // c2<=999 must not return NULL rows. So we add the NULL key on that
        // side: as a start key it makes the scan begin right after the NULLs,
        // as an end key it makes the scan stop right before them. Which side
        // the NULLs live on depends on the column: before all values with
        // NULLS FIRST, after all values with NULLS LAST.
        if !has_prefix {
            return;
        }
        // 1) Choose a better starting point.
        //
        // Example:
        //   INDEX(c1, c2 ASC)
        //   WHERE c1='a' AND c2<=999
        //
        // If we start from key [c1='a'], we hit rows where c2 is NULL first.
        // For this case we want to start right after that NULL boundary.
        // So we:
        // - use start key [c1='a', NULL]
        // - change start op from GE to GT
        // - for backward scans in the symmetric shape, change LE to LT
        if matches!(start.last_component, SeekKeyComponent::None) {
            match (iter_dir, stored_nulls) {
                (IterationDirection::Forwards, ast::NullsOrder::First) => {
                    start.last_component = SeekKeyComponent::Null;
                    start.op = SeekOp::GT;
                }
                (IterationDirection::Backwards, ast::NullsOrder::Last) => {
                    start.last_component = SeekKeyComponent::Null;
                    start.op = SeekOp::LT;
                }
                _ => {}
            }
        }
        // 2) Choose a better stopping point.
        //
        // Example:
        //   INDEX(c1, c2 DESC)
        //   WHERE c1='a' AND c2<=999
        //
        // The stop check must also respect the NULL boundary for c2.
        // So we:
        // - use stop key [c1='a', NULL]
        // - change end op from GT to GE
        // - for backward scans, change LT to LE
        if matches!(end.last_component, SeekKeyComponent::None) {
            match (iter_dir, stored_nulls) {
                (IterationDirection::Forwards, ast::NullsOrder::Last) => {
                    end.last_component = SeekKeyComponent::Null;
                    end.op = SeekOp::GE { eq_only: false };
                }
                (IterationDirection::Backwards, ast::NullsOrder::First) => {
                    end.last_component = SeekKeyComponent::Null;
                    end.op = SeekOp::LE { eq_only: false };
                }
                _ => {}
            }
        }
    };

    // The scan starts at the bound that it reaches first: the lower bound when
    // it reads an ascending column forwards or a descending column backwards,
    // else the upper bound. It ends at the other bound.
    let starts_at_lower_bound =
        (iter_dir == IterationDirection::Forwards) == (last.sort_order == SortOrder::Asc);
    let (start_bound, end_bound) = if starts_at_lower_bound {
        (last.lower_bound, last.upper_bound)
    } else {
        (last.upper_bound, last.lower_bound)
    };
    let mut start = range_seek_key(start_bound, starts_at_lower_bound, iter_dir, true)?;
    let mut end = range_seek_key(end_bound, !starts_at_lower_bound, iter_dir, false)?;
    apply_null_boundaries(&mut start, &mut end);
    Ok(SeekDef {
        prefix: key,
        iter_dir,
        start,
        end,
    })
}

/// The [SeekDef] of a key that is all equalities: the scan reads the rows
/// whose index key starts with `prefix`.
fn equality_seek_def(prefix: Vec<SeekRangeConstraint>, iter_dir: IterationDirection) -> SeekDef {
    let (start_op, end_op) = match iter_dir {
        IterationDirection::Forwards => (SeekOp::GE { eq_only: true }, SeekOp::GT),
        IterationDirection::Backwards => (SeekOp::LE { eq_only: true }, SeekOp::LT),
    };
    SeekDef {
        prefix,
        iter_dir,
        start: SeekKey {
            last_component: SeekKeyComponent::None,
            op: start_op,
            affinity: Affinity::Blob,
        },
        end: SeekKey {
            last_component: SeekKeyComponent::None,
            op: end_op,
            affinity: Affinity::Blob,
        },
    }
}

/// The [SeekKey] at one end of the range of the last column of a seek key.
/// `bound` is the lower bound of the range if `is_lower_bound`, else its upper
/// bound. `is_start` says whether the scan starts or ends at this key.
///
/// The seek of the start key finds the first key in the range, and the scan
/// stops at the first key after the range, which the end key finds. For
/// example, a forwards scan of an ascending index on `(x, y)` with `x = 10` as
/// the prefix gets these keys:
///
/// | bound     | start key       | end key         |
/// |-----------|-----------------|-----------------|
/// | `y > 20`  | GT (x:10, y:20) |                 |
/// | `y >= 20` | GE (x:10, y:20) |                 |
/// | `y < 30`  |                 | GE (x:10, y:30) |
/// | `y <= 30` |                 | GT (x:10, y:30) |
/// | none      | GE (x:10)       | GT (x:10)       |
///
/// A backwards scan uses LE and LT in place of GE and GT. A descending index
/// keeps its keys in reverse order, so there the upper bound of a column is
/// where a forwards scan starts, and GT finds the first key that is less than
/// the bound value.
fn range_seek_key(
    bound: Option<(ast::Operator, ast::Expr, Affinity)>,
    is_lower_bound: bool,
    iter_dir: IterationDirection,
    is_start: bool,
) -> Result<SeekKey> {
    let (last_component, includes_bound_value, affinity) = match bound {
        Some((op, expr, affinity)) => {
            let includes_bound_value = match (op, is_lower_bound) {
                (ast::Operator::Greater, true) | (ast::Operator::Less, false) => false,
                (ast::Operator::GreaterEquals, true) | (ast::Operator::LessEquals, false) => true,
                (op, _) => {
                    crate::bail_parse_error!("build_seek_def: invalid operator: {:?}", op)
                }
            };
            (SeekKeyComponent::Expr(expr), includes_bound_value, affinity)
        }
        // Without a bound, the key is the prefix, and the range has every key
        // that starts with it.
        None => (SeekKeyComponent::None, true, Affinity::Blob),
    };
    // The seek finds the first key in the range: a key equal to the start key
    // only if the range includes the bound value. The scan ends at the first
    // key after the range: a key equal to the end key only if the range does
    // not include the bound value.
    let op_includes_key = includes_bound_value == is_start;
    let op = match (iter_dir, op_includes_key) {
        (IterationDirection::Forwards, true) => SeekOp::GE { eq_only: false },
        (IterationDirection::Forwards, false) => SeekOp::GT,
        (IterationDirection::Backwards, true) => SeekOp::LE { eq_only: false },
        (IterationDirection::Backwards, false) => SeekOp::LT,
    };
    Ok(SeekKey {
        last_component,
        op,
        affinity,
    })
}

#[cfg(test)]
mod tests {
    use super::{where_term_rejects_null_row, Optimizable};
    use crate::ast::{self, Expr, FunctionTail, Name, TableInternalId};
    use crate::translate::emitter::{DoubleQuotedDml, Resolver};
    use crate::{schema::Schema, DatabaseCatalog, RwLock, SymbolTable};
    use rustc_hash::FxHashMap as HashMap;

    fn empty_resolver<'a>(
        schema: &'a Schema,
        database_schemas: &'a RwLock<HashMap<usize, crate::sync::Arc<Schema>>>,
        temp_database: &'a RwLock<Option<Box<crate::connection::TempDatabase>>>,
        attached_databases: &'a RwLock<DatabaseCatalog>,
        namespaces: &'a crate::Qualifiers,
        syms: &'a SymbolTable,
    ) -> Resolver<'a> {
        Resolver::new(
            schema,
            database_schemas,
            temp_database,
            attached_databases,
            namespaces,
            syms,
            DoubleQuotedDml::Enabled,
            crate::sync::Arc::new(crate::dialect::cannot_parse::DialectThatCannotParse),
            None,
            crate::security::roles::RoleId::SUPERUSER,
            crate::statement::StatementOrigin::InternalHelper,
        )
    }

    fn no_tail() -> FunctionTail {
        FunctionTail {
            filter_clause: None,
            over_clause: None,
        }
    }

    fn fn_call(name: &str, args: Vec<Expr>) -> Expr {
        Expr::FunctionCall {
            name: Name::exact(name.to_string()),
            distinctness: None,
            args: args.into_iter().map(Box::new).collect(),
            order_by: vec![],
            within_group: vec![],
            filter_over: no_tail(),
            schema_expr: Default::default(),
        }
    }

    #[test]
    fn constant_classifier_for_coalesce_with_in_list() {
        let schema = Schema::new();
        let syms = SymbolTable::new();
        let database_schemas = RwLock::new(HashMap::default());
        let attached_databases = RwLock::new(DatabaseCatalog::new());
        let namespaces = crate::Qualifiers::default();
        let temp_database = RwLock::new(None);
        let resolver = empty_resolver(
            &schema,
            &database_schemas,
            &temp_database,
            &attached_databases,
            &namespaces,
            &syms,
        );

        let expr = fn_call(
            "coalesce",
            vec![
                fn_call(
                    "length",
                    vec![Expr::Literal(ast::Literal::String("a".into()))],
                ),
                Expr::InList {
                    lhs: Box::new(fn_call(
                        "hex",
                        vec![Expr::Literal(ast::Literal::Blob("X'01'".into()))],
                    )),
                    not: false,
                    rhs: vec![Box::new(Expr::Literal(ast::Literal::Blob("X'02'".into())))],
                },
            ],
        );

        assert!(expr.is_constant(&resolver));
    }

    #[test]
    fn constant_classifier_for_quote_of_column() {
        let schema = Schema::new();
        let syms = SymbolTable::new();
        let database_schemas = RwLock::new(HashMap::default());
        let attached_databases = RwLock::new(DatabaseCatalog::new());
        let namespaces = crate::Qualifiers::default();
        let temp_database = RwLock::new(None);
        let resolver = empty_resolver(
            &schema,
            &database_schemas,
            &temp_database,
            &attached_databases,
            &namespaces,
            &syms,
        );

        let expr = fn_call(
            "quote",
            vec![Expr::Column {
                database: None,
                table: TableInternalId::default(),
                column: 0,
                is_rowid_alias: false,
            }],
        );

        assert!(!expr.is_constant(&resolver));
    }

    #[test]
    fn null_rejection_detection_uses_function_resolution() {
        let table = TableInternalId::from(42);
        let expr = Expr::Binary(
            Box::new(fn_call(
                "IFNULL",
                vec![
                    Expr::Column {
                        database: None,
                        table,
                        column: 0,
                        is_rowid_alias: false,
                    },
                    Expr::Literal(ast::Literal::Numeric("2147483647".into())),
                ],
            )),
            ast::Operator::GreaterEquals,
            Box::new(Expr::Literal(ast::Literal::Numeric("127".into()))),
        );

        assert!(!where_term_rejects_null_row(&expr, table, None, None));
    }

    #[test]
    fn null_rejection_detection_requires_target_table_reference() {
        let target_table = TableInternalId::from(7);
        let other_table = TableInternalId::from(8);
        // A term that never mentions the target table can be TRUE on the
        // join's null-extended rows, so it proves nothing about them.
        let expr = Expr::Binary(
            Box::new(fn_call(
                "coalesce",
                vec![
                    Expr::Column {
                        database: None,
                        table: other_table,
                        column: 0,
                        is_rowid_alias: false,
                    },
                    Expr::Literal(ast::Literal::Numeric("0".into())),
                ],
            )),
            ast::Operator::Greater,
            Box::new(Expr::Literal(ast::Literal::Numeric("1".into()))),
        );

        assert!(!where_term_rejects_null_row(
            &expr,
            target_table,
            None,
            None
        ));
    }

    #[test]
    fn null_rejection_detection_handles_nested_null_masking_functions() {
        let table = TableInternalId::from(9);
        let expr = Expr::Binary(
            Box::new(fn_call(
                "coalesce",
                vec![
                    fn_call(
                        "ifnull",
                        vec![
                            Expr::Column {
                                database: None,
                                table,
                                column: 1,
                                is_rowid_alias: false,
                            },
                            Expr::Literal(ast::Literal::Numeric("0".into())),
                        ],
                    ),
                    Expr::Literal(ast::Literal::Numeric("2".into())),
                ],
            )),
            ast::Operator::Equals,
            Box::new(Expr::Literal(ast::Literal::Numeric("2".into()))),
        );

        assert!(!where_term_rejects_null_row(&expr, table, None, None));
    }

    #[test]
    fn null_rejection_detection_treats_is_operator_as_non_rejecting() {
        let table = TableInternalId::from(11);
        let expr = Expr::Binary(
            Box::new(Expr::Column {
                database: None,
                table,
                column: 0,
                is_rowid_alias: false,
            }),
            ast::Operator::Is,
            Box::new(Expr::Literal(ast::Literal::Null)),
        );

        assert!(!where_term_rejects_null_row(&expr, table, None, None));
    }

    #[test]
    fn null_rejection_detection_treats_empty_not_in_as_non_rejecting() {
        let table = TableInternalId::from(15);
        let column = Expr::Column {
            database: None,
            table,
            column: 0,
            is_rowid_alias: false,
        };
        let not_in_empty = Expr::InList {
            lhs: Box::new(column.clone()),
            not: true,
            rhs: vec![],
        };
        let in_value = Expr::InList {
            lhs: Box::new(column),
            not: false,
            rhs: vec![Box::new(Expr::Literal(ast::Literal::Numeric("1".into())))],
        };

        assert!(!where_term_rejects_null_row(
            &not_in_empty,
            table,
            None,
            None
        ));
        assert!(where_term_rejects_null_row(&in_value, table, None, None));
    }

    #[test]
    fn null_rejection_detection_treats_is_between_columns_as_non_rejecting() {
        let table = TableInternalId::from(12);
        let expr = Expr::Binary(
            Box::new(Expr::Column {
                database: None,
                table,
                column: 0,
                is_rowid_alias: false,
            }),
            ast::Operator::Is,
            Box::new(Expr::Column {
                database: None,
                table,
                column: 1,
                is_rowid_alias: false,
            }),
        );

        assert!(!where_term_rejects_null_row(&expr, table, None, None));
    }

    #[test]
    fn null_rejection_detection_treats_is_with_non_null_literal_as_non_rejecting() {
        let table = TableInternalId::from(13);
        let expr = Expr::Binary(
            Box::new(Expr::Column {
                database: None,
                table,
                column: 0,
                is_rowid_alias: false,
            }),
            ast::Operator::Is,
            Box::new(Expr::Literal(ast::Literal::Numeric("5".into()))),
        );

        assert!(!where_term_rejects_null_row(&expr, table, None, None));
    }

    #[test]
    fn null_rejection_detection_treats_is_not_with_non_null_literal_as_non_rejecting() {
        let table = TableInternalId::from(14);
        let expr = Expr::Binary(
            Box::new(Expr::Column {
                database: None,
                table,
                column: 0,
                is_rowid_alias: false,
            }),
            ast::Operator::IsNot,
            Box::new(Expr::Literal(ast::Literal::Numeric("5".into()))),
        );

        assert!(!where_term_rejects_null_row(&expr, table, None, None));
    }

    #[test]
    fn null_rejection_detection_case_with_is_null_check_not_rejecting() {
        let table = TableInternalId::from(15);
        // CASE WHEN t.col IS NULL THEN 1 ELSE t.col END > 0
        let expr = Expr::Binary(
            Box::new(Expr::Case {
                base: None,
                when_then_pairs: vec![(
                    Box::new(Expr::IsNull(Box::new(Expr::Column {
                        database: None,
                        table,
                        column: 0,
                        is_rowid_alias: false,
                    }))),
                    Box::new(Expr::Literal(ast::Literal::Numeric("1".into()))),
                )],
                else_expr: Some(Box::new(Expr::Column {
                    database: None,
                    table,
                    column: 0,
                    is_rowid_alias: false,
                })),
            }),
            ast::Operator::Greater,
            Box::new(Expr::Literal(ast::Literal::Numeric("0".into()))),
        );

        assert!(!where_term_rejects_null_row(&expr, table, None, None));
    }

    #[test]
    fn null_rejection_detection_case_without_null_check_is_rejecting() {
        let table = TableInternalId::from(16);
        // CASE WHEN t.col > 5 THEN t.col ELSE 0 END > 0
        let expr = Expr::Binary(
            Box::new(Expr::Case {
                base: None,
                when_then_pairs: vec![(
                    Box::new(Expr::Binary(
                        Box::new(Expr::Column {
                            database: None,
                            table,
                            column: 0,
                            is_rowid_alias: false,
                        }),
                        ast::Operator::Greater,
                        Box::new(Expr::Literal(ast::Literal::Numeric("5".into()))),
                    )),
                    Box::new(Expr::Column {
                        database: None,
                        table,
                        column: 0,
                        is_rowid_alias: false,
                    }),
                )],
                else_expr: Some(Box::new(Expr::Literal(ast::Literal::Numeric("0".into())))),
            }),
            ast::Operator::Greater,
            Box::new(Expr::Literal(ast::Literal::Numeric("0".into()))),
        );

        // Any CASE can turn NULL inputs into a non-NULL result (here the ELSE
        // arm yields 0 for a NULL t.col), so no CASE term proves anything
        // about null-extended rows. Same rule as SQLite's impliesNotNullRow.
        assert!(!where_term_rejects_null_row(&expr, table, None, None));
    }

    #[test]
    fn null_rejection_detection_null_test_nested_in_comparison_not_rejecting() {
        let table = TableInternalId::from(18);
        // (t.col IS NULL) = 1 — TRUE on a null-extended row.
        let expr = Expr::Binary(
            Box::new(Expr::Parenthesized(vec![Box::new(Expr::IsNull(Box::new(
                Expr::Column {
                    database: None,
                    table,
                    column: 0,
                    is_rowid_alias: false,
                },
            )))])),
            ast::Operator::Equals,
            Box::new(Expr::Literal(ast::Literal::Numeric("1".into()))),
        );

        assert!(!where_term_rejects_null_row(&expr, table, None, None));
    }

    #[test]
    fn null_rejection_detection_or_needs_both_arms() {
        let table = TableInternalId::from(19);
        let other_table = TableInternalId::from(20);
        let col = |t: TableInternalId, c: usize| Expr::Column {
            database: None,
            table: t,
            column: c,
            is_rowid_alias: false,
        };
        let eq_five = |t: TableInternalId, c: usize| {
            Expr::Binary(
                Box::new(col(t, c)),
                ast::Operator::Equals,
                Box::new(Expr::Literal(ast::Literal::Numeric("5".into()))),
            )
        };

        // t.a = 5 OR t.b = 5: both arms are false when t's columns are NULL.
        let both_arms_on_table = Expr::Binary(
            Box::new(eq_five(table, 0)),
            ast::Operator::Or,
            Box::new(eq_five(table, 1)),
        );
        assert!(where_term_rejects_null_row(
            &both_arms_on_table,
            table,
            None,
            None
        ));

        // t.a = 5 OR u.x = 5: the u arm can make the OR true on t's
        // null-extended rows.
        let one_arm_on_other_table = Expr::Binary(
            Box::new(eq_five(table, 0)),
            ast::Operator::Or,
            Box::new(eq_five(other_table, 0)),
        );
        assert!(!where_term_rejects_null_row(
            &one_arm_on_other_table,
            table,
            None,
            None
        ));
    }

    #[test]
    fn null_rejection_detection_iif_with_is_null_check_not_rejecting() {
        let table = TableInternalId::from(17);
        // IIF(t.col IS NULL, 1, t.col) > 0
        let expr = Expr::Binary(
            Box::new(fn_call(
                "iif",
                vec![
                    Expr::IsNull(Box::new(Expr::Column {
                        database: None,
                        table,
                        column: 0,
                        is_rowid_alias: false,
                    })),
                    Expr::Literal(ast::Literal::Numeric("1".into())),
                    Expr::Column {
                        database: None,
                        table,
                        column: 0,
                        is_rowid_alias: false,
                    },
                ],
            )),
            ast::Operator::Greater,
            Box::new(Expr::Literal(ast::Literal::Numeric("0".into()))),
        );

        assert!(!where_term_rejects_null_row(&expr, table, None, None));
    }

    #[test]
    fn null_rejection_detection_ignores_function_calls() {
        let table = TableInternalId::from(21);
        let col = Expr::Column {
            database: None,
            table,
            column: 0,
            is_rowid_alias: false,
        };
        // Like SQLite, a function call proves nothing: it can be true on NULL
        // input. This includes fts_match.
        for name in ["abs", "fts_match"] {
            let expr = fn_call(name, vec![col.clone()]);
            assert!(
                !where_term_rejects_null_row(&expr, table, None, None),
                "{name}"
            );
        }
    }
}
