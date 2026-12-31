//! The first pass over a SELECT core, like SQLite's `selectExpander`. It runs
//! before any name in the WHERE, GROUP BY, HAVING, ORDER BY and result
//! expressions is bound, and it makes the shape of the query:
//! - the CTEs of the WITH clause become visible,
//! - each FROM item (table, view, CTE, subquery, parenthesized join, table
//!   function) becomes a table in [TableReferences],
//! - NATURAL becomes USING, and each USING column becomes an equality term,
//! - `*` and `table.*` become one result column for each table column.
//!
//! The subqueries, views and CTEs of the FROM clause are bound here with
//! [bind_select]. The ON terms become WHERE terms here. Their names are bound
//! here too, or later with the other clauses of the SELECT core: see
//! [crate::dialect::NameFacts::binds_join_condition_at_join].

use crate::namespace::NamespaceRef;
use crate::sync::{Arc, Mutex};
use crate::translate::bind::BindContext;
use crate::turso_assert;
use compact_str::CompactString;

use super::{
    expr::{
        bind_names_and_subqueries, find_unqualified_column, for_each_outer_read, walk_expr,
        BindScope, QueryBindContext, WalkControl,
    },
    plan::{
        alias_or_stored_name, left_using_column_sources, merge_columns,
        plan_has_outer_scope_dependency, query_output_columns, resolve_unqualified_column,
        ColumnUsedMask, IterationDirection, JoinInfo, JoinOrigin, JoinType as PlanJoinType,
        JoinedTable, NameSource, Operation, OuterQueryReference, OutputColumnNames, Plan,
        QueryDestination, ResolvedColumn, ResultSetColumn, Scan, SubqueryOrigin, TableReferences,
        WhereTerm, WhereTermOrigin,
    },
    plan_copy::copy_bound_cte,
    planner::{bind_join_condition, break_predicate_at_and_boundaries, parse_limit},
    select::{bind_select, bind_select_arms, QueryUse},
};
use crate::ast::{
    self, As, Expr, FromClause, JoinType, Materialized, QualifiedName, ResultColumn, Select,
    TableInternalId, With,
};
use crate::security::permission::{CteId, CtePlanning, Object};
use crate::translate::emitter::Resolver;
use crate::translate::expr::{check_column_has_type, expr_is_volatile};
use crate::translate::insert::expr_contains_subquery;
use crate::translate::{roles, row_security};
use crate::{
    incremental::view::IncrementalView,
    schema::{
        Column, CteReads, FromClauseSubquery, FromClauseSubqueryCteMetadata,
        ParenthesizedJoinColumn, ParenthesizedJoinColumnSource, ParenthesizedJoinColumnVisibility,
        Table, View,
    },
    security::policy::Command,
    util::normalize_ident,
    vtab::VirtualTableType,
    Result,
};
use smallvec::SmallVec;
use std::cell::{Cell, OnceCell, RefCell};

/// Expands one SELECT core. The tables of `from` go to `table_references`,
/// the join terms go to `where_predicates`, and
/// the arguments of table functions go to `vtab_predicates`. Returns `columns`
/// with each `*` and `table.*` replaced by bound columns, which have their
/// output names as aliases.
///
/// `scope` is the scope of the SELECT core, and `on_scope` is the scope of its
/// ON clauses. The subqueries, views and CTEs of
/// the FROM clause are bound in the scope that encloses the SELECT core, as
/// in SQLite, where they are resolved with the NameContext of the outer query.
///
/// This function is on the stack one time for each level of nested FROM
/// subqueries. It is inlined into its caller, so that each level does not
/// have one more frame. The work before and after [parse_from] is in
/// functions that are not inlined, so that this function adds few values to
/// the frame of its caller.
#[expect(clippy::too_many_arguments)]
#[inline(always)]
pub(super) fn expand_select(
    columns: Vec<ResultColumn>,
    from: Option<FromClause>,
    scope: &BindScope,
    on_scope: &BindScope,
    table_references: &mut TableReferences,
    where_predicates: &mut Vec<WhereTerm>,
    vtab_predicates: &mut Vec<Expr>,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<crate::Connection>,
) -> Result<Vec<ResultColumn>> {
    if columns.is_empty() {
        crate::bail_parse_error!("SELECT without columns is not allowed");
    }
    if from.is_none()
        && columns
            .iter()
            .any(|column| matches!(column, ResultColumn::Star))
    {
        crate::bail_parse_error!("no tables specified");
    }

    let from_scope = scope.for_from_clause();
    parse_from(
        from,
        resolver,
        binder,
        &from_scope,
        on_scope,
        where_predicates,
        vtab_predicates,
        table_references,
        connection,
    )?;

    row_security::filter_rows(&[Command::Select], table_references, resolver)?;

    expand_result_columns(columns, table_references, resolver, connection)
}

/// Adds the tables of `from` to `table_references`. `from_scope` is the scope
/// that the subqueries, views and CTEs of the FROM clause are bound in.
/// `on_scope` is the scope of the ON clauses, which are bound here only when
/// [crate::dialect::NameFacts::binds_join_condition_at_join] is set.
#[expect(clippy::too_many_arguments)]
#[turso_macros::trace_stack]
pub(super) fn parse_from(
    from: Option<FromClause>,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    from_scope: &BindScope,
    on_scope: &BindScope,
    out_where_clause: &mut Vec<WhereTerm>,
    vtab_predicates: &mut Vec<Expr>,
    table_references: &mut TableReferences,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    let Some(from_owned) = from else {
        return Ok(());
    };
    let from_owned = unwrap_leading_from_groups(from_owned);
    let select_owned = from_owned.select;
    let joins_owned = from_owned.joins;
    // Each item of the FROM clause adds one or more joined tables. Reserve
    // them all at the start, because each growth of the list moves all the
    // joined tables that it holds. The prepared binder keeps the list, and
    // a joined table is large, so reserve the exact number: `reserve` makes
    // room for at least four joined tables, also for one table.
    table_references
        .joined_tables_mut()
        .reserve_exact(1 + joins_owned.len());
    let from_item_start = table_references.joined_tables().len();
    let has_right_or_full_join = any_right_or_full_join(&joins_owned);
    parse_from_clause_table(
        select_owned,
        resolver,
        binder,
        table_references,
        vtab_predicates,
        from_scope,
        connection,
    )?;
    parse_joins(
        joins_owned,
        resolver,
        binder,
        from_scope,
        on_scope,
        out_where_clause,
        vtab_predicates,
        table_references,
        connection,
        has_right_or_full_join,
        from_item_start,
    )
}

/// Removes the unaliased groups that start a FROM clause. This function is not
/// inlined, so that the moves of the [SelectTable] are not in the frame of
/// [parse_from].
#[inline(never)]
fn unwrap_leading_from_groups(from: FromClause) -> FromClause {
    let mut select_owned = from.select;
    let mut joins_owned = from.joins;
    // SQLite removes an unaliased group when it starts the FROM clause.
    // Keep the inner joins before the joins that follow the group.
    while let ast::SelectTable::Sub(inner, None) = *select_owned {
        select_owned = inner.select;
        joins_owned.splice(0..0, inner.joins);
    }
    FromClause {
        select: select_owned,
        joins: joins_owned,
    }
}

/// Tells if a join of a FROM clause is a RIGHT or FULL join.
///
/// SQLite enables strict USING checks for the whole FROM list. A RIGHT or FULL
/// JOIN can appear after the USING clause that needs the check.
fn any_right_or_full_join(joins: &[ast::JoinedSelectTable]) -> bool {
    joins
        .iter()
        .any(|join| PlanJoinType::from_join_operator(&join.operator).keeps_right_rows())
}

/// Plans the joins that follow the first table of a FROM clause. This function
/// is not inlined, so that its values are not in the frame of [parse_from]
/// while the first table is bound.
#[expect(clippy::too_many_arguments)]
#[inline(never)]
fn parse_joins(
    joins: Vec<ast::JoinedSelectTable>,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    from_scope: &BindScope,
    on_scope: &BindScope,
    out_where_clause: &mut Vec<WhereTerm>,
    vtab_predicates: &mut Vec<Expr>,
    table_references: &mut TableReferences,
    connection: &Arc<crate::Connection>,
    has_right_or_full_join: bool,
    mut from_item_start: usize,
) -> Result<()> {
    for join in joins {
        if matches!(join.operator, ast::JoinOperator::Comma) {
            from_item_start = table_references.joined_tables().len();
        }
        parse_join(
            join,
            resolver,
            binder,
            from_scope,
            on_scope,
            out_where_clause,
            vtab_predicates,
            table_references,
            connection,
            has_right_or_full_join,
            from_item_start,
        )?;
    }
    Ok(())
}

/// The CTEs of one WITH clause, and through `outer`, the CTEs of the WITH
/// clauses around it. This is SQLite's `With`, and `outer` is its `pOuter`.
#[derive(Debug)]
pub(crate) struct CteScope<'a> {
    definitions: Vec<CteDefinition>,
    /// The body of a CTE can name every CTE of the clause, and not only the CTEs before it.
    /// See [crate::dialect::NameFacts::plain_with_query_sees_itself_and_later_queries].
    bodies_see_all: bool,
    outer: Option<&'a CteScope<'a>>,
}

/// Data needed to plan each reference to a CTE separately.
///
/// Separate plans prevent two references from accidentally sharing table IDs
/// or cursor IDs unless the CTE is deliberately materialized once. SQLite binds the body again for
/// each reference. A dialect that binds it at the WITH clause copies `bound`.
#[derive(Debug)]
struct CteDefinition {
    /// Identifies materialized results shared by references to this CTE.
    cte_id: usize,
    /// Normalized CTE name.
    name: String,
    /// SELECT syntax used to build a plan for each reference.
    select: Select,
    /// Explicit column names from `WITH t(a, b) AS (...)`.
    explicit_columns: Vec<String>,
    /// `Yes` requires one stored result.
    materialized: Materialized,
    /// The CTE body contains a reference to its own name.
    references_itself: bool,
    /// True while the body is bound. A FROM clause that names the CTE then
    /// is a circular reference, like SQLite's `Cte.zCteErr`.
    being_bound: Cell<bool>,
    /// True after the first FROM clause that names the CTE.
    is_read: Cell<bool>,
    /// See [CteReads].
    reads: Arc<CteReads>,
    /// The body, in a dialect that binds it at the WITH clause.
    bound: OnceCell<BoundCte>,
    /// While the recursive queries of a recursive CTE are planned: the table
    /// that holds the rows of the previous step, which every use of the name
    /// reads, as SQLite's recursive reference shares the `Cte`'s table.
    recursive_input: RefCell<Option<(Table, TableInternalId)>>,
}

/// The body of a CTE that is bound at the WITH clause.
#[derive(Debug)]
pub(super) struct BoundCte {
    /// The table that each use copies.
    pub(super) table: Box<JoinedTable>,
    /// The IDs that the tables and subqueries of the body were given.
    pub(super) table_ids: std::ops::Range<TableInternalId>,
    /// The IDs of the CTEs that the body defines.
    pub(super) cte_ids: std::ops::Range<usize>,
    /// How many levels of queries the body has.
    query_depth: usize,
    /// What [Resolver::remaining_query_depth] was at the WITH clause.
    pub(super) remaining_query_depth: usize,
    /// The privileges that the body needs, if the statement records privileges.
    privileges: Option<CteId>,
}

impl BoundCte {
    fn reads_an_outer_row(&self) -> bool {
        let Table::FromClauseSubquery(subquery) = &self.table.table else {
            unreachable!("the table of a CTE is a subquery");
        };
        plan_has_outer_scope_dependency(&subquery.plan)
    }
}

impl<'a> CteScope<'a> {
    /// Returns the CTEs of `with`, the WITH clause of a query that starts from
    /// the scope `enclosing`. This function is not inlined, so that its values
    /// are not in the frame of the planning function that calls it, which is
    /// on the stack one time for each level of nested queries.
    #[inline(never)]
    pub(crate) fn new(
        with: With,
        enclosing: &BindScope<'a>,
        outer_query_refs: &[OuterQueryReference],
        resolver: &Resolver,
        binder: &mut BindContext<'_>,
        connection: &Arc<crate::Connection>,
    ) -> Result<Self> {
        let bodies_see_all = with.recursive
            || resolver
                .facts()
                .names
                .plain_with_query_sees_itself_and_later_queries;
        let mut definitions = Vec::with_capacity(with.ctes.len());
        for cte in with.ctes {
            let name = normalize_ident(binder.rules, cte.tbl_name.as_str());
            if definitions
                .iter()
                .any(|definition: &CteDefinition| definition.name == name)
            {
                crate::bail_parse_error!("duplicate WITH table name: {}", cte.tbl_name.as_str());
            }
            // In PostgreSQL's `WITH t AS (SELECT a + 1 AS a FROM t)` the inner `t` is a table.
            let references_itself = bodies_see_all
                && RecursiveRefCounter {
                    cte_name: &name,
                    rules: binder.rules,
                }
                .count_select(&cte.select, &mut RecursiveRefScope::new())
                    > 0;
            definitions.push(CteDefinition {
                cte_id: binder.alloc_cte_id(),
                name,
                select: cte.select,
                explicit_columns: cte
                    .columns
                    .iter()
                    .map(|column| normalize_ident(binder.rules, column.col_name.as_str()))
                    .collect(),
                materialized: cte.materialized,
                references_itself,
                being_bound: Cell::new(false),
                is_read: Cell::new(false),
                reads: Arc::default(),
                bound: OnceCell::new(),
                recursive_input: RefCell::new(None),
            });
        }
        let scope = Self {
            definitions,
            bodies_see_all,
            outer: enclosing.ctes,
        };
        if resolver.facts().names.binds_ctes_at_with_clause {
            for cte in &scope.definitions {
                let bound = bind_cte_at_with_clause(
                    cte,
                    &scope,
                    &enclosing.for_from_clause(),
                    outer_query_refs,
                    resolver,
                    binder,
                    connection,
                )?;
                assert!(
                    cte.bound.set(bound).is_ok(),
                    "a WITH clause binds a CTE one time"
                );
            }
        }
        Ok(scope)
    }

    /// The nearest CTE named `name`, and the scope that defines it. Like
    /// SQLite's `searchWith`.
    fn find(&self, name: &str) -> Option<(&CteDefinition, &CteScope<'a>)> {
        let mut scope = self;
        loop {
            if let Some(definition) = scope
                .definitions
                .iter()
                // While the body of a CTE is bound, only the CTEs before it can have the name.
                .take_while(|definition| scope.bodies_see_all || !definition.being_bound.get())
                .find(|definition| definition.name == name)
            {
                return Some((definition, scope));
            }
            scope = scope.outer?;
        }
    }
}

/// Counts references to a recursive CTE's own name the way SQLite's name
/// resolution does:
/// - a nested `WITH` that redefines the name shadows it for that subtree, and
/// - references inside a nested CTE body only count when that CTE is itself
///   referenced (an unused nested CTE that mentions the recursive table does
///   not make the query recursive), weighted by how many references its body
///   contains.
struct RecursiveRefCounter<'a> {
    cte_name: &'a str,
    rules: &'a dyn crate::schema::ident::IdentRules,
}

/// Names visible at the current point, innermost last. Each entry carries the
/// number of recursive references that using the name implies: 0 for a name
/// that shadows the recursive table, and the body's own reference count for
/// any other nested CTE.
type RecursiveRefScope = Vec<(String, usize)>;

impl RecursiveRefCounter<'_> {
    /// The number of recursive references implied by referring to `name`.
    fn name_weight(&self, name: &str, scope: &RecursiveRefScope) -> usize {
        for (scope_name, weight) in scope.iter().rev() {
            if scope_name == name {
                return *weight;
            }
        }
        usize::from(name == self.cte_name)
    }

    /// Brings the CTEs of a nested `WITH` into scope with their reference
    /// weights. The caller is responsible for truncating `scope` afterwards.
    fn push_nested_ctes(&self, with: Option<&With>, scope: &mut RecursiveRefScope) {
        let Some(with) = with else {
            return;
        };
        for cte in &with.ctes {
            let name = normalize_ident(self.rules, cte.tbl_name.as_str());
            // The CTE's own name is visible inside its body, where it refers
            // to the nested CTE itself rather than the recursive table.
            scope.push((name, 0));
            let weight = self.count_select(&cte.select, scope);
            scope.last_mut().expect("scope entry pushed above").1 = weight;
        }
    }

    fn count_select(&self, select: &Select, scope: &mut RecursiveRefScope) -> usize {
        let scope_base = scope.len();
        self.push_nested_ctes(select.with.as_ref(), scope);
        let mut count = self.count_one_select(&select.body.select, scope);
        for compound in &select.body.compounds {
            count += self.count_one_select(&compound.select, scope);
        }
        for sorted in &select.order_by {
            count += self.count_expr(&sorted.expr, scope);
        }
        if let Some(limit) = &select.limit {
            count += self.count_expr(&limit.expr, scope);
            if let Some(offset) = &limit.offset {
                count += self.count_expr(offset, scope);
            }
        }
        scope.truncate(scope_base);
        count
    }

    fn count_one_select(&self, one: &ast::OneSelect, scope: &mut RecursiveRefScope) -> usize {
        match one {
            ast::OneSelect::Select {
                columns,
                from,
                where_clause,
                group_by,
                window_clause,
                distinctness,
            } => {
                let mut count = 0;
                if let Some(from) = from {
                    count += self.count_from_table(&from.select, scope);
                    for join in &from.joins {
                        count += self.count_from_table(&join.table, scope);
                        if let Some(ast::JoinConstraint::On(expr)) = &join.constraint {
                            count += self.count_expr(expr, scope);
                        }
                    }
                }
                for column in columns {
                    if let ast::ResultColumn::Expr(expr, _) = column {
                        count += self.count_expr(expr, scope);
                    }
                }
                if let Some(expr) = where_clause {
                    count += self.count_expr(expr, scope);
                }
                if let Some(group_by) = group_by {
                    for expr in &group_by.exprs {
                        count += self.count_expr(expr, scope);
                    }
                    if let Some(having) = &group_by.having {
                        count += self.count_expr(having, scope);
                    }
                }
                for window_def in window_clause {
                    count += self.count_window(&window_def.window, scope);
                }
                for expr in distinctness
                    .iter()
                    .flat_map(|distinctness| distinctness.exprs())
                {
                    count += self.count_expr(expr, scope);
                }
                count
            }
            ast::OneSelect::Values(rows) => rows
                .iter()
                .flatten()
                .map(|expr| self.count_expr(expr, scope))
                .sum(),
        }
    }

    fn count_from_table(&self, table: &ast::SelectTable, scope: &mut RecursiveRefScope) -> usize {
        match table {
            ast::SelectTable::Table(name, _, _) => {
                if name.namespace.is_none() {
                    self.name_weight(&normalize_ident(self.rules, name.name.as_str()), scope)
                } else {
                    0
                }
            }
            ast::SelectTable::TableCall(name, args, _, _) => {
                let mut count = if name.namespace.is_none() {
                    self.name_weight(&normalize_ident(self.rules, name.name.as_str()), scope)
                } else {
                    0
                };
                for arg in args {
                    count += self.count_expr(arg, scope);
                }
                count
            }
            ast::SelectTable::Select {
                select: subselect, ..
            } => self.count_select(subselect, scope),
            ast::SelectTable::Sub(from, _) => {
                let mut count = self.count_from_table(&from.select, scope);
                for join in &from.joins {
                    count += self.count_from_table(&join.table, scope);
                    if let Some(ast::JoinConstraint::On(expr)) = &join.constraint {
                        count += self.count_expr(expr, scope);
                    }
                }
                count
            }
        }
    }

    fn count_window(&self, window: &ast::Window, scope: &mut RecursiveRefScope) -> usize {
        let mut count = 0;
        for expr in &window.partition_by {
            count += self.count_expr(expr, scope);
        }
        for sorted in &window.order_by {
            count += self.count_expr(&sorted.expr, scope);
        }
        if let Some(frame_clause) = &window.frame_clause {
            for bound in std::iter::once(&frame_clause.start).chain(frame_clause.end.as_ref()) {
                if let ast::FrameBound::Following(expr) | ast::FrameBound::Preceding(expr) = bound {
                    count += self.count_expr(expr, scope);
                }
            }
        }
        count
    }

    fn count_expr(&self, expr: &Expr, scope: &mut RecursiveRefScope) -> usize {
        let mut count = 0;
        let _ = walk_expr(expr, &mut |node: &Expr| -> Result<WalkControl> {
            match node {
                Expr::Exists(select) | Expr::Subquery(select) => {
                    count += self.count_select(select, scope);
                    Ok(WalkControl::SkipChildren)
                }
                Expr::InSelect {
                    rhs,
                    lhs: _lhs,
                    not: _not,
                } => {
                    count += self.count_select(rhs, scope);
                    // The walker does not descend into the subquery, only the
                    // left-hand side expression.
                    Ok(WalkControl::Continue)
                }
                _ => Ok(WalkControl::Continue),
            }
        });
        count
    }

    /// Returns `(top_level_from_count, total_count)` for one arm of a
    /// recursive CTE body: direct references to the recursive table in the
    /// arm's FROM clause, and all references reachable from the arm.
    fn count_arm(&self, one: &ast::OneSelect, scope: &mut RecursiveRefScope) -> (usize, usize) {
        fn count_direct_in_from_table(
            counter: &RecursiveRefCounter,
            table: &ast::SelectTable,
            scope: &RecursiveRefScope,
        ) -> usize {
            match table {
                ast::SelectTable::Table(name, _, _)
                | ast::SelectTable::TableCall(name, _, _, _) => {
                    if name.namespace.is_some() {
                        return 0;
                    }
                    let name = normalize_ident(counter.rules, name.name.as_str());
                    // A direct reference only counts when nothing shadows the
                    // recursive table's name.
                    usize::from(
                        name == counter.cte_name
                            && !scope.iter().any(|(scope_name, _)| *scope_name == name),
                    )
                }
                ast::SelectTable::Select { .. } => 0,
                ast::SelectTable::Sub(from, _) => {
                    count_direct_in_from_table(counter, &from.select, scope)
                        + from
                            .joins
                            .iter()
                            .map(|join| count_direct_in_from_table(counter, &join.table, scope))
                            .sum::<usize>()
                }
            }
        }

        let top_level_from_count = if let ast::OneSelect::Select {
            from: Some(from), ..
        } = one
        {
            count_direct_in_from_table(self, &from.select, scope)
                + from
                    .joins
                    .iter()
                    .map(|join| count_direct_in_from_table(self, &join.table, scope))
                    .sum::<usize>()
        } else {
            0
        };
        let total_count = self.count_one_select(one, scope);
        (top_level_from_count, total_count)
    }
}

/// Binds the body of a CTE at its WITH clause, as PostgreSQL does (`transformWithClause`). This
/// gives the parameters in it their types, and reports the errors of a CTE that no query uses.
#[inline(never)]
fn bind_cte_at_with_clause(
    cte_definition: &CteDefinition,
    defining_scope: &CteScope,
    from_scope: &BindScope,
    outer_query_refs: &[OuterQueryReference],
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<crate::Connection>,
) -> Result<BoundCte> {
    let first_table_id = binder.table_reference_counter.peek();
    let first_cte_id = binder.next_cte_id();
    let volatile_calls = resolver.typing.volatile_calls();
    let is_volatile = || resolver.typing.volatile_calls() > volatile_calls;
    let (bound, privileges) = resolver.required_permissions.in_cte(
        || {
            resolver.measure_query_depth(|| {
                bind_cte(
                    cte_definition,
                    defining_scope,
                    from_scope,
                    outer_query_refs,
                    resolver,
                    binder,
                    connection,
                )
            })
        },
        // SS_process_ctes.
        || {
            if cte_definition.references_itself
                || cte_definition.materialized == Materialized::Yes
                || is_volatile()
            {
                CtePlanning::Separate
            } else if cte_definition.materialized == Materialized::No {
                CtePlanning::InEachUse
            } else {
                CtePlanning::InOneUse
            }
        },
    );
    let (table, query_depth) = bound?;
    if is_volatile() {
        cte_definition.reads.set_volatile();
    }
    Ok(BoundCte {
        table,
        table_ids: first_table_id..binder.table_reference_counter.peek(),
        cte_ids: first_cte_id..binder.next_cte_id(),
        query_depth,
        remaining_query_depth: resolver.remaining_query_depth(),
        privileges,
    })
}

/// Plans one use of a CTE that `defining_scope` defines.
///
/// Each use gets separate table and cursor IDs unless it shares materialized
/// rows. Like SQLite, the body is bound in `from_scope`, the scope of the FROM
/// clause that uses the CTE, and it can name the CTEs of `defining_scope`. A
/// dialect can bind it at the WITH clause instead. This function
/// is on the stack one time for each level of nested CTEs, and one time for
/// each CTE in a chain of CTEs that read each other, so the work after the
/// planning of the body is in a function that is not inlined.
fn bind_cte(
    cte_definition: &CteDefinition,
    defining_scope: &CteScope,
    from_scope: &BindScope,
    outer_query_refs: &[OuterQueryReference],
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<crate::Connection>,
) -> Result<Box<JoinedTable>> {
    let body_scope = BindScope {
        ctes: Some(defining_scope),
        ..*from_scope
    };
    cte_definition.being_bound.set(true);
    let cte_query_plan = if cte_definition.references_itself {
        bind_recursive_cte(
            cte_definition,
            &body_scope,
            outer_query_refs,
            resolver,
            binder,
            connection,
        )
    } else {
        bind_select(
            cte_definition.select.clone(),
            resolver,
            binder,
            outer_query_refs,
            &body_scope.nested(),
            QueryDestination::placeholder_for_subquery(),
            connection,
        )
    };
    cte_definition.being_bound.set(false);

    cte_table_from_plan(cte_definition, cte_query_plan?, resolver, binder)
}

/// Makes the table of one use of a CTE from the plan of its body. This
/// function is not inlined, so that its large [JoinedTable] is not in the
/// frame of [bind_cte] while the body is bound.
#[inline(never)]
fn cte_table_from_plan(
    cte_definition: &CteDefinition,
    cte_query_plan: Plan,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
) -> Result<Box<JoinedTable>> {
    let explicit_columns = if cte_definition.explicit_columns.is_empty() {
        None
    } else {
        Some(cte_definition.explicit_columns.as_slice())
    };

    if let Some(columns) = explicit_columns {
        let result_column_count = cte_query_plan.select_result_columns().len();
        if columns.len() != result_column_count {
            crate::bail_parse_error!(
                "table {} has {} columns but {} column names were provided",
                cte_definition.name,
                result_column_count,
                columns.len()
            );
        }
    }

    match cte_query_plan {
        Plan::Select(_) | Plan::CompoundSelect { .. } | Plan::RecursiveCte(_) => {
            Ok(Box::new(JoinedTable::new_subquery_from_plan(
                cte_definition.name.clone(),
                cte_query_plan,
                None,
                binder.table_reference_counter.next(),
                explicit_columns,
                OutputColumnNames::AsWritten,
                Some(FromClauseSubqueryCteMetadata {
                    id: cte_definition.cte_id,
                    // Multi-reference CTEs are detected later via reference counting, and they may
                    // be materialized regardless of explicit keyword usage.
                    shared_materialization: false,
                    materialize_hint: cte_definition.materialized == Materialized::Yes,
                    reads: cte_definition.reads.clone(),
                }),
                resolver,
            )?))
        }
        Plan::Delete(_) | Plan::Update(_) => {
            crate::bail_parse_error!("DELETE/UPDATE queries are not supported in CTEs")
        }
    }
}

/// Plans the body of a recursive CTE.
///
/// The recursive queries read the rows of the previous step from
/// `recursive_input` of the definition. This function is on the stack one
/// time for each level of nested recursive CTEs. The checks before the
/// planning of the initial and recursive queries, and the work after it, are
/// in functions that are not inlined, so that their values are not in this
/// frame while the queries are planned.
#[inline(never)]
fn bind_recursive_cte(
    cte_definition: &CteDefinition,
    body_scope: &BindScope,
    outer_query_refs: &[OuterQueryReference],
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<crate::Connection>,
) -> Result<Plan> {
    let select = &cte_definition.select;
    let (first_recursive_query_index, recursive_compound_operator) =
        find_recursive_cte_queries(resolver.schema().ident_rules(), cte_definition)?;
    // Both arms read the same CTEs of the WITH clause of the body, so that a
    // MATERIALIZED CTE is computed once, as in SQLite.
    let ctes = select
        .with
        .clone()
        .map(|with| {
            CteScope::new(
                with,
                body_scope,
                outer_query_refs,
                resolver,
                binder,
                connection,
            )
        })
        .transpose()?;
    let body_scope = &BindScope {
        ctes: ctes.as_ref().or(body_scope.ctes),
        ..*body_scope
    };

    // Both queries are set operation arms. An untyped column gets the common type of both.
    let query_use = QueryUse::SetOperationArm;
    let mut initial_query = bind_select_arms(
        select.body.select.clone(),
        select.body.compounds[..first_recursive_query_index - 1]
            .iter()
            .cloned(),
        None,
        vec![],
        None,
        resolver,
        binder,
        outer_query_refs,
        &body_scope.nested(),
        QueryDestination::placeholder_for_subquery(),
        connection,
        query_use,
    )?;
    resolver
        .typing
        .declare_recursive_cte_columns(&mut initial_query)?;

    let input_table_id =
        set_recursive_input_table(cte_definition, &initial_query, resolver, binder)?;
    let recursive_query = bind_select_arms(
        select.body.compounds[first_recursive_query_index - 1]
            .select
            .clone(),
        select.body.compounds[first_recursive_query_index..]
            .iter()
            .map(|compound| ast::CompoundSelect {
                operator: ast::CompoundOperator::UnionAll,
                select: compound.select.clone(),
            }),
        None,
        vec![],
        None,
        resolver,
        binder,
        outer_query_refs,
        &body_scope.nested(),
        QueryDestination::placeholder_for_subquery(),
        connection,
        query_use,
    );
    cte_definition.recursive_input.replace(None);

    finish_recursive_cte_binding(
        cte_definition,
        initial_query,
        recursive_query?,
        input_table_id,
        recursive_compound_operator,
        body_scope,
        resolver,
        binder,
        connection,
    )
}

/// Finds the first recursive query of a recursive CTE, and checks that the
/// queries read the CTE and use compound operators as SQLite permits. Returns
/// the index of the first recursive query and the operator in front of it.
#[inline(never)]
fn find_recursive_cte_queries(
    rules: &dyn crate::schema::ident::IdentRules,
    cte_definition: &CteDefinition,
) -> Result<(usize, ast::CompoundOperator)> {
    let select = &cte_definition.select;
    let mut first_recursive_query_index = None;
    let ref_counter = RecursiveRefCounter {
        cte_name: &cte_definition.name,
        rules,
    };
    // Nested CTEs defined at the body level are visible in every arm; bring
    // them into scope so shadowing and use-through-nested-CTE references are
    // counted the way name resolution will see them.
    let mut ref_scope = RecursiveRefScope::new();
    ref_counter.push_nested_ctes(select.with.as_ref(), &mut ref_scope);
    for (query_index, query) in std::iter::once(&select.body.select)
        .chain(
            select
                .body
                .compounds
                .iter()
                .map(|compound| &compound.select),
        )
        .enumerate()
    {
        let (top_level_from_count, total_count) = ref_counter.count_arm(query, &mut ref_scope);
        if first_recursive_query_index.is_none() && total_count == 0 {
            continue;
        }
        if query_index == 0 {
            crate::bail_parse_error!("circular reference: {}", cte_definition.name);
        }
        first_recursive_query_index.get_or_insert(query_index);
        if top_level_from_count == 0 {
            crate::bail_parse_error!("circular reference: {}", cte_definition.name);
        }
        if top_level_from_count > 1 {
            crate::bail_parse_error!(
                "multiple references to recursive table: {}",
                cte_definition.name
            );
        }
        if total_count > top_level_from_count {
            crate::bail_parse_error!("multiple recursive references: {}", cte_definition.name);
        }
    }
    let Some(first_recursive_query_index) = first_recursive_query_index else {
        return Err(crate::LimboError::InternalError(format!(
            "recursive CTE {} has no recursive query",
            cte_definition.name
        )));
    };

    let recursive_compound_operator =
        select.body.compounds[first_recursive_query_index - 1].operator;
    match recursive_compound_operator {
        ast::CompoundOperator::UnionAll | ast::CompoundOperator::Union => {}
        ast::CompoundOperator::Except | ast::CompoundOperator::Intersect => {
            crate::bail_parse_error!(
                "recursive CTEs must use UNION ALL or UNION between the initial and recursive queries"
            );
        }
    }
    for compound in select
        .body
        .compounds
        .iter()
        .skip(first_recursive_query_index)
    {
        if compound.operator != recursive_compound_operator {
            crate::bail_parse_error!("recursive CTE queries must use the same UNION operator");
        }
    }
    Ok((first_recursive_query_index, recursive_compound_operator))
}

/// Makes the input table of a recursive CTE from the plan of its initial
/// query, and sets it as `recursive_input` of the definition. Returns the ID
/// of the input table. This function is not inlined, so that its large values
/// are not in the frame of [bind_recursive_cte] while the queries are
/// planned.
#[inline(never)]
fn set_recursive_input_table(
    cte_definition: &CteDefinition,
    initial_query: &Plan,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
) -> Result<TableInternalId> {
    let explicit_columns = (!cte_definition.explicit_columns.is_empty())
        .then_some(cte_definition.explicit_columns.as_slice());
    if let Some(columns) = explicit_columns {
        let result_column_count = initial_query.select_result_columns().len();
        if columns.len() != result_column_count {
            crate::bail_parse_error!(
                "table {} has {} values for {} columns",
                cte_definition.name,
                result_column_count,
                columns.len()
            );
        }
    }

    let input_table = JoinedTable::new_recursive_cte_input(
        cte_definition.name.clone(),
        initial_query,
        binder.table_reference_counter.next(),
        explicit_columns,
        resolver,
    )?;
    let input_table_id = input_table.internal_id;
    cte_definition
        .recursive_input
        .replace(Some((input_table.table, input_table_id)));
    Ok(input_table_id)
}

/// The typed `left = right` condition of a JOIN USING.
/// Example: `a JOIN b USING (x)` compares `a.x = b.x`.
pub(super) fn typed_using_equality(
    mut left: Expr,
    mut right: Expr,
    table_references: &TableReferences,
    typing: &crate::translate::typing::StatementTypingState,
) -> Result<Expr> {
    let is_column = |expr: &Expr| matches!(expr, Expr::Column { .. });
    let tables = Some(table_references);
    // Name binding did not see these columns, so it did not check that they have types.
    for side in [&left, &right] {
        if let Expr::Column {
            database: _,
            table,
            column,
            is_rowid_alias: _,
        } = side
        {
            check_column_has_type(*table, *column, tables)?;
        }
    }
    // FIXME(pg-typer-hooks): name binding does not cast the merged USING column to the common
    // type. Example: in `a JOIN b USING (x)` of int4 and int8, PostgreSQL's `x` is int8.
    let merged_column_gap = || {
        crate::dialect::typer::typer_gap_error(
            "a JOIN USING of columns of two types, or of a column that an earlier FULL or RIGHT JOIN merged",
        )
    };
    if !is_column(&left) || !is_column(&right) {
        return Err(merged_column_gap());
    }
    // The `=` is typed before the common type, as PostgreSQL does. Example: for an int4 `x`
    // and a text `x`, PostgreSQL fails with "operator does not exist: integer = text", and
    // not with "JOIN/USING types integer and text cannot be matched".
    let mut equality = Expr::Unresolved(Box::new(ast::Unresolved::Operator {
        name: ast::OperatorName::unqualified("="),
        left: Some(left.clone()),
        right: right.clone(),
    }));
    typing.type_node(&mut equality, tables)?;
    typing.finish_expr(
        &mut equality,
        crate::dialect::ExprClauseKind::Condition {
            clause: "JOIN/USING",
        },
        tables,
    )?;
    typing.unify(
        &mut [&mut left, &mut right],
        &[tables, tables],
        crate::dialect::UnifyKind::JoinUsing,
    )?;
    if !is_column(&left) || !is_column(&right) {
        return Err(merged_column_gap());
    }
    Ok(equality)
}

/// In a typed dialect, sets the column types of a recursive CTE's initial query, which the
/// recursive query reads. Example: `n` is int4 in
/// `WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r)`.
pub(super) fn declare_recursive_cte_columns(
    initial_query: &mut Plan,
    typing: &crate::translate::typing::StatementTypingState,
) -> Result<()> {
    for select in selects_of_recursive_cte_query(initial_query) {
        for column in select.result_columns.iter_mut() {
            let non_recursive = column
                .value_type
                .expect("a finished typed result list has its types");
            column.value_type = Some(typing.recursive_column_type(non_recursive));
        }
    }
    Ok(())
}

/// In a typed dialect, sets each recursive CTE column to the common type of both queries, and
/// fails when it differs from the type from [declare_recursive_cte_columns].
/// Example: `SELECT 1 UNION ALL SELECT n + 1.5 FROM r` fails: int4, then numeric.
pub(super) fn unify_recursive_cte_columns(
    cte_name: &str,
    initial_query: &mut Plan,
    recursive_query: &mut Plan,
    operator: ast::CompoundOperator,
    typing: &crate::translate::typing::StatementTypingState,
) -> Result<()> {
    let Plan::Select(recursive) = recursive_query else {
        return Err(crate::dialect::typer::typer_gap_error(
            "a recursive term that is a set operation",
        ));
    };
    let place = crate::translate::collate::unify_place(operator);
    let mut initial = selects_of_recursive_cte_query(initial_query);
    for index in 0..recursive.result_columns.len() {
        let declared = initial[0].result_columns[index]
            .value_type
            .expect("a finished typed result list has its types");
        // The initial query already has one type, so the typer changes nothing when the recursive
        // query matches it. Another common type fails the check below.
        let mut inputs = Vec::new();
        let mut tables = Vec::new();
        for select in initial.iter_mut() {
            crate::translate::collate::push_column_inputs(select, index, &mut inputs, &mut tables);
        }
        crate::translate::collate::push_column_inputs(recursive, index, &mut inputs, &mut tables);
        let overall = typing.unify(&mut inputs, &tables, place)?;
        typing.check_recursive_column(cte_name, index, declared, overall)?;
        for select in initial.iter_mut() {
            select.result_columns[index].value_type = Some(overall);
        }
        recursive.result_columns[index].value_type = Some(overall);
    }
    Ok(())
}

/// The SELECTs of a recursive CTE's initial query: the query, or each arm of a set operation.
fn selects_of_recursive_cte_query(
    query: &mut Plan,
) -> Vec<&mut crate::translate::plan::SelectPlan> {
    match query {
        Plan::Select(select) => vec![&mut **select],
        Plan::CompoundSelect {
            left, right_most, ..
        } => left
            .iter_mut()
            .map(|(select, _)| select)
            .chain([&mut **right_most])
            .collect(),
        Plan::RecursiveCte(_) | Plan::Delete(_) | Plan::Update(_) => {
            unreachable!("the query of a recursive CTE is a SELECT")
        }
    }
}

/// Makes the plan of a recursive CTE from the plans of its initial and
/// recursive queries. This function is not inlined, so that its values are not
/// in the frame of [bind_recursive_cte] while the queries are planned.
#[expect(clippy::too_many_arguments)]
#[inline(never)]
fn finish_recursive_cte_binding(
    cte_definition: &CteDefinition,
    mut initial_query: Plan,
    mut recursive_query: Plan,
    input_table_id: TableInternalId,
    recursive_compound_operator: ast::CompoundOperator,
    body_scope: &BindScope,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<crate::Connection>,
) -> Result<Plan> {
    if initial_query.select_result_columns().len() != recursive_query.select_result_columns().len()
    {
        return Err(resolver.catalog.dialect.refusal_error(
            crate::dialect::Refusal::CompoundColumnCount {
                operator: &recursive_compound_operator.to_string(),
            },
        ));
    }
    reject_aggregates_and_windows_in_recursive_query(&mut recursive_query, resolver)?;
    resolver.typing.unify_recursive_cte_columns(
        &cte_definition.name,
        &mut initial_query,
        &mut recursive_query,
        recursive_compound_operator,
    )?;

    let select = &cte_definition.select;
    let queue_order = super::select::resolve_recursive_cte_queue_order(
        &select.order_by,
        &initial_query,
        &recursive_query,
        &body_scope.root(),
        resolver,
    )?;
    // The emitter of a recursive CTE has no place to evaluate a subquery.
    if let Some(limit) = &select.limit {
        if std::iter::once(&limit.expr)
            .chain(limit.offset.as_ref())
            .any(|expr| expr_contains_subquery(expr))
        {
            crate::bail_parse_error!("Subquery is not supported in this position");
        }
    }
    let (limit, offset) = select.limit.clone().map_or(Ok((None, None)), |limit| {
        parse_limit(
            limit,
            (&[], &[]),
            &body_scope.root(),
            resolver,
            binder,
            connection,
        )
    })?;

    Ok(Plan::RecursiveCte(Box::new(
        super::plan::RecursiveCtePlan {
            name: cte_definition.name.clone(),
            initial_query: Box::new(initial_query),
            recursive_query: Box::new(recursive_query),
            input_table_id,
            union_all: recursive_compound_operator == ast::CompoundOperator::UnionAll,
            limit,
            offset,
            queue_order,
            query_destination: QueryDestination::placeholder_for_subquery(),
        },
    )))
}

fn reject_aggregates_and_windows_in_recursive_query(
    query: &mut Plan,
    resolver: &Resolver,
) -> Result<()> {
    let selects = selects_of_recursive_cte_query(query);
    let aggregates = selects.iter().any(|select| !select.aggregates.is_empty());
    if aggregates || selects.iter().any(|select| select.group_by.is_some()) {
        return Err(resolver
            .catalog
            .dialect
            .refusal_error(crate::dialect::Refusal::GroupedRecursiveTerm { aggregates }));
    }
    let has_windows = selects.iter().any(|select| {
        select.bound_clauses.as_ref().is_some_and(|clauses| {
            clauses
                .windows
                .iter()
                .any(|window| !window.functions.is_empty())
        })
    });
    if has_windows {
        return Err(resolver
            .catalog
            .dialect
            .refusal_error(crate::dialect::Refusal::WindowInRecursiveTerm));
    }
    Ok(())
}

/// Plans one table of a FROM clause, and adds it to `table_references`.
///
/// [parse_from] and [parse_join] call this function for the tables of each
/// level of nested FROM subqueries. Each kind of table is bound in a
/// function that is not inlined, so that this function adds no values to
/// their frames.
#[inline]
fn parse_from_clause_table(
    table: Box<ast::SelectTable>,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    table_references: &mut TableReferences,
    vtab_predicates: &mut Vec<Expr>,
    from_scope: &BindScope,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    match table.as_ref() {
        ast::SelectTable::Select { .. } => parse_subquery_table(
            table,
            resolver,
            binder,
            table_references,
            from_scope,
            connection,
        ),
        ast::SelectTable::Table(..) | ast::SelectTable::TableCall(..) => parse_named_table(
            table,
            resolver,
            binder,
            table_references,
            vtab_predicates,
            from_scope,
            connection,
        ),
        ast::SelectTable::Sub(from_clause, _) if from_clause.joins.is_empty() => {
            parse_one_source_group(
                table,
                resolver,
                binder,
                table_references,
                vtab_predicates,
                from_scope,
                connection,
            )
        }
        ast::SelectTable::Sub(..) => parse_join_group_table(
            table,
            resolver,
            binder,
            table_references,
            from_scope,
            connection,
        ),
    }
}

fn replace_select_table_alias(
    mut table: Box<ast::SelectTable>,
    alias: Option<ast::As>,
) -> Box<ast::SelectTable> {
    match table.as_mut() {
        ast::SelectTable::Table(_, table_alias, _)
        | ast::SelectTable::TableCall(_, _, table_alias, _)
        | ast::SelectTable::Select {
            alias: table_alias, ..
        }
        | ast::SelectTable::Sub(_, table_alias) => *table_alias = alias,
    }
    table
}

/// Plans a table, a view, a CTE reference or a table-valued function of a FROM
/// clause.
#[inline(never)]
fn parse_named_table(
    table: Box<ast::SelectTable>,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    table_references: &mut TableReferences,
    vtab_predicates: &mut Vec<Expr>,
    from_scope: &BindScope,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    match table.as_ref() {
        ast::SelectTable::Table(qualified_name, maybe_alias, indexed) => parse_table(
            table_references,
            resolver,
            binder,
            from_scope,
            vtab_predicates,
            qualified_name,
            maybe_alias.as_ref(),
            &[],
            indexed.clone(),
            connection,
        ),
        // In a typed dialect the typer chooses the function, and the scan calls it.
        ast::SelectTable::TableCall(..) if resolver.typing.has_typer() => parse_function_table(
            table,
            resolver,
            binder,
            table_references,
            from_scope,
            connection,
        ),
        ast::SelectTable::TableCall(qualified_name, args, maybe_alias, columns) => {
            assert!(
                columns.is_none(),
                "only a typed dialect writes the columns of a function in FROM"
            );
            parse_table(
                table_references,
                resolver,
                binder,
                from_scope,
                vtab_predicates,
                qualified_name,
                maybe_alias.as_ref(),
                args,
                None, // table-valued functions don't support INDEXED BY
                connection,
            )
        }
        _ => unreachable!("the table is a named table or a table-valued function"),
    }
}

/// Plans a FROM function call in a typed dialect. The arguments can read the tables on the
/// left and the outer queries' tables. The main loop evaluates them for each left row.
#[inline(never)]
fn parse_function_table(
    table: Box<ast::SelectTable>,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    table_references: &mut TableReferences,
    from_scope: &BindScope,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    let ast::SelectTable::TableCall(qualified_name, args, alias, columns) = *table else {
        unreachable!("the table is a function call");
    };
    let typing = resolver.typing.typer();
    // FIXME(pg-range-function): a subquery in an argument belongs to this FROM clause's query,
    // whose lists are not built yet.
    let arguments_query = QueryBindContext::default();
    let argument_scope = BindScope {
        query: Some(&arguments_query),
        completion: crate::translate::expr::FinishMode::ByCaller,
        // An argument can call an aggregate that an enclosing query computes, as in
        // `SELECT (SELECT max(x) FROM unnest(array_agg(t.id)) AS u(x)) FROM t`. Binding refuses
        // an aggregate of this FROM clause's own query, because `computes_aggregates` is false.
        allows_aggregates: true,
        clause: SubqueryOrigin::FromFunction,
        // `from_scope` is the clause that encloses the query of this FROM clause.
        ..from_scope.nested()
    };
    let mut call = Expr::FunctionCall {
        name: qualified_name.name.clone(),
        distinctness: None,
        args,
        order_by: Vec::new(),
        within_group: Vec::new(),
        filter_over: ast::FunctionTail {
            filter_clause: None,
            over_clause: None,
        },
        schema_expr: Default::default(),
    };
    let Expr::FunctionCall { args, .. } = &mut call else {
        unreachable!("the call was just made");
    };
    for argument in args.iter_mut() {
        bind_names_and_subqueries(
            argument,
            Some(table_references),
            &argument_scope,
            resolver,
            binder,
            connection,
        )?;
    }
    if !arguments_query.subqueries.borrow().is_empty() {
        return Err(crate::LimboError::NotSupported(
            "a subquery in an argument of a function in FROM is not supported".to_string(),
        ));
    }
    let chosen = typing.resolve_call(&mut call, Some(&*table_references))?;
    if matches!(chosen.kind, crate::dialect::CallKind::Aggregate) {
        return Err(resolver.catalog.dialect.refusal_error(
            crate::dialect::Refusal::AggregateNotAllowed {
                function: qualified_name.name.as_str(),
                clause: Some("functions in FROM"),
            },
        ));
    }
    let alias_name = alias
        .as_ref()
        .map(|alias| normalize_ident(resolver.schema().ident_rules(), alias.name().as_str()));
    let table = function_scan_table(
        call,
        &chosen,
        qualified_name.name.as_str(),
        alias_name,
        columns.as_deref(),
        crate::dialect::ExprClauseKind::FromFunction,
        resolver,
        binder,
        table_references,
    )?;
    table_references.add_joined_table(table);
    Ok(())
}

/// The scan table for the function call `call`, whose arguments are bound and typed.
/// - `chosen`: the function that the typer chose.
/// - `clause`: where the statement has the call, in FROM or in the select list.
/// - `table_references`: the names that the arguments can read.
#[expect(clippy::too_many_arguments)]
pub(super) fn function_scan_table(
    call: Expr,
    chosen: &crate::dialect::CallResolution,
    name: &str,
    alias_name: Option<String>,
    columns: Option<&ast::TableCallColumns>,
    clause: crate::dialect::ExprClauseKind,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    table_references: &TableReferences,
) -> Result<JoinedTable> {
    let typing = resolver.typing.typer();
    let tables = Some(table_references);
    let returns_set = match chosen.kind {
        crate::dialect::CallKind::SetReturning => true,
        // A function that returns one value is a one-row scan.
        crate::dialect::CallKind::Scalar => false,
        crate::dialect::CallKind::Aggregate | crate::dialect::CallKind::Window { .. } => {
            unreachable!("FROM refuses an aggregate, and a window function needs OVER")
        }
    };
    let mut call = if returns_set {
        let Expr::FunctionCall { args, .. } = call else {
            unreachable!("the typer keeps the node of a call that returns a set");
        };
        let crate::dialect::CallTarget::Function(function) = chosen.target else {
            unreachable!("the typer resolves a call that returns a set to a function");
        };
        // Build a call node so that the typer sets its collations like for any call.
        Expr::Typed(Box::new(ast::Typed::Func {
            function,
            args: args.into_iter().map(|argument| *argument).collect(),
            result: chosen.result.ty,
            collation: ast::CollationId::NONE,
            input_collation: ast::CollationId::NONE,
            format: ast::CoercionForm::ExplicitCall,
        }))
    } else {
        match call {
            Expr::Typed(typed) if matches!(*typed, ast::Typed::Func { .. }) => Expr::Typed(typed),
            // FIXME(pg-range-function): PostgreSQL runs a function-style cast such as
            // `int4('5')` in FROM as a one-row scan. Our scan runs only functions.
            _ => {
                return Err(crate::LimboError::NotSupported(
                    "a cast in FROM is not supported".to_string(),
                ));
            }
        }
    };
    typing.finish_expr(
        &mut call,
        crate::dialect::ExprClauseKind::FromFunction,
        tables,
    )?;
    let (table_name, named_columns) =
        typing.function_columns(&call, name, alias_name.as_deref(), columns, clause, tables)?;
    let Expr::Typed(call) = call else {
        unreachable!("finish keeps the node of a call");
    };
    let ast::Typed::Func {
        function,
        args,
        input_collation,
        ..
    } = *call
    else {
        unreachable!("finish keeps the node of a call");
    };
    let ordinality = columns.is_some_and(|columns| columns.ordinality);
    let function_column_count = named_columns.len() - usize::from(ordinality);
    let mut table_columns = Vec::with_capacity(named_columns.len());
    for (name, ty) in &named_columns {
        let mut column = Column::new(
            name.clone(),
            String::new(),
            None,
            None,
            crate::schema::Type::Blob,
            None,
            Default::default(),
        );
        column.set_value_type(*ty);
        table_columns.push(column);
    }
    let typer = resolver.catalog.typer();
    let site = crate::dialect::CallSite {
        function: Some(function),
        arguments: args
            .iter()
            .map(|argument| typing.value_type(argument, tables))
            .collect(),
        result: chosen.result,
        input_collation,
    };
    let scan = crate::vtab::FunctionScan {
        site,
        code: typer.table_func(function)?,
        strict: typer.function_info(function).strict,
        returns_set,
        columns: named_columns[..function_column_count]
            .iter()
            .map(|(_, ty)| *ty)
            .collect(),
        definitions: columns
            .filter(|columns| !columns.definitions.is_empty())
            .map(|columns| {
                columns
                    .definitions
                    .iter()
                    .map(|definition| definition.col_name.as_str().to_string())
                    .collect()
            }),
        ordinality,
    };
    let table = Table::Virtual(Arc::new(crate::VirtualTable {
        name: table_name.clone(),
        columns: table_columns,
        strict: false,
        kind: turso_ext::VTabKind::TableValuedFunction,
        vtab_type: VirtualTableType::Function(Arc::new(scan)),
        vtab_id: 0,
        is_droppable: false,
        innocuous: true,
        ident_rules: resolver.schema().ident_rules(),
    }));
    Ok(JoinedTable {
        op: Operation::Scan(Scan::VirtualTable {
            idx_num: 0,
            idx_str: None,
            constraints: args,
        }),
        unmatched_right_rows_plan: None,
        table,
        has_alias: alias_name.is_some(),
        identifier: table_name.into(),
        internal_id: binder.table_reference_counter.next(),
        join_info: None,
        col_used_mask: ColumnUsedMask::default(),
        column_use_counts: Vec::new(),
        expression_index_usages: Vec::new(),
        namespace: NamespaceRef::root_of(crate::MAIN_DB_ID),
        indexed: None,
        plan_estimate: None,
        row_filter: None,
        permissions: None,
    })
}

/// Plans a parenthesized group with one source as that source.
#[inline(never)]
fn parse_one_source_group(
    table: Box<ast::SelectTable>,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    table_references: &mut TableReferences,
    vtab_predicates: &mut Vec<Expr>,
    from_scope: &BindScope,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    // SQLite unwraps a one-source group. An outer alias replaces the
    // alias inside the parentheses, including when the outer alias is absent.
    let ast::SelectTable::Sub(from_clause, maybe_alias) = *table else {
        unreachable!("the table is a parenthesized group");
    };
    parse_from_clause_table(
        replace_select_table_alias(from_clause.select, maybe_alias),
        resolver,
        binder,
        table_references,
        vtab_predicates,
        from_scope,
        connection,
    )
}

/// Plans a subquery in a FROM clause, and adds it to `table_references`.
///
/// This function is on the stack one time for each level of nested FROM
/// subqueries. The work before and after the planning of the subquery is in
/// functions that are not inlined, so that their values are not in this frame
/// while the subquery is bound.
#[inline(never)]
fn parse_subquery_table(
    mut table: Box<ast::SelectTable>,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    table_references: &mut TableReferences,
    from_scope: &BindScope,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    let ast::SelectTable::Select {
        alias: maybe_alias,
        lateral,
        ..
    } = &mut *table
    else {
        unreachable!("the table is a subquery");
    };
    let maybe_alias = maybe_alias.take();
    let lateral = *lateral && !table_references.joined_tables().is_empty();
    let subplan = bind_subquery_table(
        table,
        lateral,
        resolver,
        binder,
        table_references,
        from_scope,
        connection,
    )?;
    add_subquery_table(subplan, maybe_alias, table_references, resolver, binder)
}

/// Binds the query of a subquery table in a FROM clause. It takes the table
/// in a Box, so that the [Select] is moved out of the Box here and not in the
/// frame of [parse_subquery_table] while the subquery is bound.
#[inline(never)]
fn bind_subquery_table(
    table: Box<ast::SelectTable>,
    lateral: bool,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    table_references: &TableReferences,
    from_scope: &BindScope,
    connection: &Arc<crate::Connection>,
) -> Result<Plan> {
    let ast::SelectTable::Select {
        select: subselect,
        set_operation_input,
        ..
    } = *table
    else {
        unreachable!("the table is a subquery");
    };
    if lateral {
        bind_lateral_subquery(
            subselect,
            resolver,
            binder,
            table_references,
            from_scope,
            connection,
        )
    } else {
        bind_select_arms(
            subselect.body.select,
            subselect.body.compounds,
            subselect.with,
            subselect.order_by,
            subselect.limit,
            resolver,
            binder,
            table_references.outer_query_refs(),
            &from_scope.nested(),
            QueryDestination::placeholder_for_subquery(),
            connection,
            if set_operation_input {
                QueryUse::SetOperationInput
            } else {
                QueryUse::Query
            },
        )
    }
}

/// Binds a LATERAL subquery of a FROM clause. The subquery can name the
/// tables on its left, which are a scope without aliases between the subquery
/// and `from_scope`. This function is not inlined, so that its values are not
/// in the frame of [parse_subquery_table] while a subquery that is not LATERAL
/// is bound.
#[inline(never)]
fn bind_lateral_subquery(
    select: Select,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    table_references: &TableReferences,
    from_scope: &BindScope,
    connection: &Arc<crate::Connection>,
) -> Result<Plan> {
    // An aggregate of the subquery that reads only the tables on its left
    // belongs to the query of this FROM clause. Like PostgreSQL, refuse it.
    let tables_on_the_left = QueryBindContext::default();
    let lateral_scope = BindScope {
        parent: Some(from_scope),
        lateral: true,
        query: Some(&tables_on_the_left),
        computes_aggregates: true,
        ..from_scope.root()
    };
    let outer_query_refs = lateral_scope.flatten(table_references)?;
    let plan = bind_select(
        select,
        resolver,
        binder,
        &outer_query_refs,
        &lateral_scope.nested(),
        QueryDestination::placeholder_for_subquery(),
        connection,
    )?;
    if !tables_on_the_left.aggregates.borrow().is_empty() {
        crate::bail_error!(
            MisusedAggregate,
            "aggregate functions are not allowed in FROM clause of their own query level"
        );
    }
    Ok(plan)
}

/// Adds the plan of a subquery in a FROM clause to `table_references`. This
/// function is not inlined, so that its large [JoinedTable] is not in the
/// frame of [parse_subquery_table] while the subquery is bound.
#[inline(never)]
fn add_subquery_table(
    subplan: Plan,
    maybe_alias: Option<ast::As>,
    table_references: &mut TableReferences,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
) -> Result<()> {
    match &subplan {
        Plan::Select(_) | Plan::CompoundSelect { .. } | Plan::RecursiveCte(_) => {}
        Plan::Delete(_) | Plan::Update(_) => {
            crate::bail_parse_error!(
                "DELETE/UPDATE queries are not supported in FROM clause subqueries"
            );
        }
    }
    let cur_table_index = table_references.joined_tables().len();
    let identifier = maybe_alias
        .as_ref()
        .map(|a| normalize_ident(resolver.schema().ident_rules(), a.name().as_str()))
        .unwrap_or_else(|| format!("(subquery-{cur_table_index})"));
    let mut joined_table = JoinedTable::new_subquery_from_plan(
        identifier,
        subplan,
        None,
        binder.table_reference_counter.next(),
        None, // No explicit columns for regular subqueries
        OutputColumnNames::AsWritten,
        None, // Regular inline subqueries don't have a CTE identity
        resolver,
    )?;
    joined_table.has_alias = maybe_alias.is_some();
    table_references.add_joined_table(joined_table);
    Ok(())
}

/// Plans a parenthesized join group as a `SELECT *` subquery, and adds it to
/// `table_references`. This function is not inlined, so that the subquery
/// that it makes is not in the frame of [parse_from_clause_table].
#[inline(never)]
fn parse_join_group_table(
    table: Box<ast::SelectTable>,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    table_references: &mut TableReferences,
    from_scope: &BindScope,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    let ast::SelectTable::Sub(from_clause, maybe_alias) = *table else {
        unreachable!("the table is a parenthesized group");
    };
    // SQLite represents a parenthesized join group as a SELECT * subquery.
    // It names an unaliased group "(join-N)" in query plans.
    let alias = maybe_alias.unwrap_or_else(|| {
        ast::As::As(ast::Name::exact(format!(
            "(join-{})",
            table_references.joined_tables().len()
        )))
    });
    let join_select = ast::Select {
        with: None,
        body: ast::SelectBody {
            select: ast::OneSelect::Select {
                distinctness: None,
                columns: vec![ast::ResultColumn::Star],
                from: Some(from_clause),
                where_clause: None,
                group_by: None,
                window_clause: Vec::new(),
            },
            compounds: Vec::new(),
        },
        order_by: Vec::new(),
        limit: None,
    };
    let subplan = bind_select(
        join_select,
        resolver,
        binder,
        table_references.outer_query_refs(),
        &from_scope.nested(),
        QueryDestination::placeholder_for_subquery(),
        connection,
    )?;
    add_join_group_table(subplan, alias, table_references, resolver, binder)
}

/// Adds the plan of a parenthesized join group to `table_references`. This
/// function is not inlined, so that its large [JoinedTable] is not in the
/// frame of [parse_join_group_table] while the group is bound.
#[inline(never)]
fn add_join_group_table(
    mut subplan: Plan,
    alias: ast::As,
    table_references: &mut TableReferences,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
) -> Result<()> {
    let identifier = normalize_ident(resolver.schema().ident_rules(), alias.name().as_str());
    let (columns, join_columns) = parenthesized_join_output_columns(&mut subplan, resolver)?;
    let mut joined_table = JoinedTable::new_from_clause_subquery(
        identifier.clone(),
        None,
        binder.table_reference_counter.next(),
        FromClauseSubquery {
            name: identifier,
            plan: Box::new(subplan),
            columns,
            // The source columns of the join keep the names.
            renamed_columns: crate::alloc::vec![],
            parenthesized_join_columns: Some(join_columns),
            result_columns_start_reg: None,
            materialized_cursor_id: None,
            cte: None,
            rules: resolver.schema().ident_rules(),
        },
    );
    joined_table.has_alias = true;
    table_references.add_joined_table(joined_table);
    Ok(())
}

/// Sets the result columns of the `SELECT *` plan of a parenthesized join to
/// the source columns that SQLite stores for the join, and returns the output
/// columns of the join.
///
/// A normal `SELECT *` removes duplicate `USING` columns and all rowids.
/// SQLite keeps those values because an outer query can use qualified names.
fn parenthesized_join_output_columns(
    plan: &mut Plan,
    resolver: &Resolver,
) -> Result<(
    crate::alloc::Vec<Column>,
    crate::alloc::Vec<ParenthesizedJoinColumn>,
)> {
    let Plan::Select(select_plan) = plan else {
        unreachable!("a parenthesized join must produce one SELECT plan");
    };
    let source_tables = select_plan.table_references.joined_tables();
    let mut result_columns = Vec::new();
    let mut join_columns = crate::alloc::vec![];
    let mut used_columns = Vec::new();

    for (table_index, source_table) in source_tables.iter().enumerate() {
        let next_using = source_tables
            .get(table_index + 1)
            .and_then(|next| next.join_info.as_ref())
            .map(|join| join.using.as_slice())
            .unwrap_or_default();

        // SQLite stores one canonical value before the source columns on both
        // sides of `USING`. Outer unqualified names find this value first.
        for using_name in next_using {
            let column_name = using_name.as_str();
            let resolved = resolve_unqualified_column(source_tables, column_name)?
                .expect("USING already proved that the column exists");
            used_columns.extend(resolved.source_columns);
            result_columns.push(parenthesized_join_result_column(resolved.expr, column_name));
            join_columns.push(ParenthesizedJoinColumn {
                source: ParenthesizedJoinColumnSource::Using {
                    column_name: column_name.to_string(),
                },
                visibility: ParenthesizedJoinColumnVisibility::Visible,
            });
        }

        let hidden_by_using = |column_name: &str| {
            source_table.join_info.as_ref().is_some_and(|join| {
                join.merges_column(source_table.table.ident_rules(), column_name)
            }) || next_using.iter().any(|name| {
                crate::schema::ident::same(
                    resolver.schema().ident_rules(),
                    name.as_str(),
                    column_name,
                )
            })
        };

        let database_id = matches!(source_table.table, Table::BTree(_) | Table::Virtual(_))
            .then_some(source_table.namespace.database_id);
        let source_join_columns = source_table.table.parenthesized_join_columns();
        for (column_index, column) in source_table.columns().iter().enumerate() {
            let column_name = column.name.as_str();
            let mut join_column = match source_join_columns {
                // SQLite does not copy rowid entries through a second join group.
                Some(saved) if saved[column_index].source.is_rowid() => continue,
                Some(saved) => saved[column_index].clone(),
                None if column.hidden() => continue,
                None => ParenthesizedJoinColumn {
                    source: ParenthesizedJoinColumnSource::Table {
                        database_id,
                        table_name: alias_or_stored_name(source_table).to_string(),
                        column_name: column_name.to_string(),
                    },
                    visibility: ParenthesizedJoinColumnVisibility::Visible,
                },
            };
            if hidden_by_using(column_name) {
                join_column.visibility = ParenthesizedJoinColumnVisibility::QualifiedOnly;
            }
            result_columns.push(parenthesized_join_result_column(
                Expr::Column {
                    database: None,
                    table: source_table.internal_id,
                    column: column_index,
                    is_rowid_alias: column.is_rowid_alias(),
                },
                column_name,
            ));
            join_columns.push(join_column);
            used_columns.push((source_table.internal_id, column_index));
        }

        if !source_table.table.has_rowid() {
            continue;
        }
        // SQLite uses the first rowid alias that is not a declared column.
        let row_id_names = resolver.facts().names.row_id_names;
        if let Some(rowid_name) = row_id_names
            .iter()
            .find(|name| source_table.table.get_column_by_name(name).is_none())
        {
            result_columns.push(parenthesized_join_result_column(
                Expr::RowId {
                    database: None,
                    table: source_table.internal_id,
                },
                rowid_name,
            ));
            join_columns.push(ParenthesizedJoinColumn {
                source: ParenthesizedJoinColumnSource::RowId {
                    database_id,
                    table_name: alias_or_stored_name(source_table).to_string(),
                    names: row_id_names,
                },
                visibility: ParenthesizedJoinColumnVisibility::Visible,
            });
        }
    }

    select_plan.result_columns = result_columns;
    for (table_id, column_index) in used_columns {
        select_plan
            .table_references
            .mark_column_used(table_id, column_index);
    }
    // This result list replaces the one from the join plan, so the typer completes it too.
    resolver.typing.finish_result_list(
        &mut select_plan.result_columns,
        crate::dialect::ResultListUse::Query,
        &select_plan.table_references,
    )?;

    let mut columns = query_output_columns(plan, None, OutputColumnNames::AsWritten, resolver)?;
    assert_eq!(columns.len(), join_columns.len());
    let names_row_ids = resolver.facts().names.parenthesized_join_names_row_ids;
    for column_index in 0..columns.len() {
        if join_columns[column_index].source.is_rowid() && !names_row_ids {
            // USING does not match a column with an empty name, and NATURAL JOIN skips a hidden
            // column.
            columns[column_index].name = String::new();
            columns[column_index].set_hidden(true);
            continue;
        }
        let original_name = columns[column_index].name.clone();
        let mut column_name = original_name.clone();
        let mut suffix = 0;
        let base_name = original_name
            .rsplit_once(':')
            .filter(|(_, suffix)| suffix.chars().all(|ch| ch.is_ascii_digit()))
            .map_or(original_name.as_str(), |(base, _)| base);
        while let Some(previous_index) = columns[..column_index].iter().position(|column| {
            crate::schema::ident::same(resolver.schema().ident_rules(), &column.name, &column_name)
        }) {
            // SQLite omits every later collision from `*`. It also hides a
            // repeated merged value from bare-name lookup. An unrelated source
            // column stays visible to lookup and makes the bare name ambiguous.
            if join_columns[previous_index].source.is_using() {
                let join_column = &mut join_columns[column_index];
                if join_column.source.is_using() {
                    join_column.visibility = ParenthesizedJoinColumnVisibility::QualifiedOnly;
                } else if join_column.visibility != ParenthesizedJoinColumnVisibility::QualifiedOnly
                {
                    join_column.visibility = ParenthesizedJoinColumnVisibility::HiddenFromStar;
                }
            }
            suffix += 1;
            column_name = format!("{base_name}:{suffix}");
        }
        columns[column_index].name = column_name;
    }
    Ok((columns, join_columns))
}

fn parenthesized_join_result_column(expr: Expr, column_name: &str) -> ResultSetColumn {
    ResultSetColumn {
        expr,
        alias: Some(column_name.into()),
        implicit_column_name: None,
        written_name: None,
        contains_aggregates: false,
        value_type: None,
        name_source: NameSource::Expression,
    }
}

/// Finds the table that a name in a FROM clause refers to, and adds it to
/// `table_references`.
///
/// The name can refer to a CTE, a table, a view or a materialized view. This
/// function is on the stack one time for each level of nested CTEs and views.
/// The work for each kind of table is in functions that are not inlined, so
/// that their values are not in this frame while a CTE or a view is bound.
#[expect(clippy::too_many_arguments)]
fn parse_table(
    table_references: &mut TableReferences,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    from_scope: &BindScope,
    vtab_predicates: &mut Vec<Expr>,
    qualified_name: &QualifiedName,
    maybe_alias: Option<&As>,
    args: &[Box<Expr>],
    indexed: Option<ast::Indexed>,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    let normalized_qualified_name: CompactString = resolver
        .schema()
        .ident_rules()
        .key(qualified_name.name.as_str())
        .into();
    let table_name = &qualified_name.name;

    if qualified_name.namespace.is_none() {
        if let Some((cte_definition, defining_scope)) = from_scope
            .ctes
            .and_then(|ctes| ctes.find(normalized_qualified_name.as_str()))
        {
            return parse_cte_table(
                table_references,
                resolver,
                binder,
                cte_definition,
                defining_scope,
                from_scope,
                table_name,
                maybe_alias,
                args,
                connection,
            );
        }
    }

    // Resolve table using connection's with_schema method
    let namespace = resolver.resolve_queried_table(qualified_name)?;
    let database_id = namespace.database_id;
    let table = resolver.with_schema(database_id, |schema| {
        schema.get_table(namespace.id, table_name.as_str())
    });
    if let Some(table) = table {
        return add_schema_table(
            table_references,
            resolver,
            binder,
            vtab_predicates,
            &table,
            namespace,
            normalized_qualified_name,
            table_name,
            maybe_alias,
            args,
            indexed,
        );
    }

    let regular_view = resolver.with_schema(database_id, |schema| {
        schema.get_view(namespace.id, table_name.as_str())
    });
    if let Some(view) = regular_view {
        return parse_view_table(
            table_references,
            resolver,
            binder,
            &view,
            namespace,
            table_name,
            maybe_alias,
            connection,
        );
    }

    let view = resolver.with_schema(database_id, |schema| {
        schema.get_materialized_view(namespace.id, table_name.as_str())
    });
    if let Some(view) = view {
        return add_materialized_view_table(
            table_references,
            resolver,
            binder,
            &view,
            namespace,
            normalized_qualified_name,
            table_name,
            maybe_alias,
        );
    }

    let sequence = resolver.with_schema(database_id, |schema| {
        schema
            .get_sequence(namespace.id, table_name.as_str())
            .cloned()
    });
    if let Some(sequence) = sequence {
        return parse_sequence_table(
            table_references,
            resolver,
            binder,
            &sequence,
            namespace,
            table_name,
            maybe_alias,
            connection,
        );
    }

    unknown_table_error(
        resolver,
        namespace,
        qualified_name,
        normalized_qualified_name.as_str(),
    )
}

/// Adds the state of `sequence` to `table_references` as the one-row relation
/// `(last_value, log_cnt, is_called)` that a sequence is in PostgreSQL.
#[inline(never)]
#[expect(clippy::too_many_arguments)]
fn parse_sequence_table(
    table_references: &mut TableReferences,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    sequence: &crate::schema::Sequence,
    namespace: NamespaceRef,
    table_name: &ast::Name,
    maybe_alias: Option<&As>,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    resolver
        .catalog
        .dialect
        .checks()
        .check_reads_sequence_as_relation()?;
    roles::require_privilege(
        resolver,
        namespace,
        &sequence.name,
        ast::Privilege::Select,
        || Object::Sequence(sequence.name.clone()),
    );
    // The casts supply the column types. Planning fills in the state read
    // in the program that executes this view.
    let column = |expr: ast::Expr, type_name: &str, alias: &str| {
        ast::ResultColumn::Expr(
            Box::new(ast::Expr::Cast {
                expr: Box::new(expr),
                type_name: Some(ast::Type {
                    namespace: None,
                    name: type_name.to_string(),
                    size: None,
                    array_dimensions: 0,
                }),
            }),
            Some(ast::As::As(ast::Name::exact_str(alias))),
        )
    };
    let select = ast::Select {
        with: None,
        body: ast::SelectBody {
            select: ast::OneSelect::Select {
                distinctness: None,
                columns: vec![
                    column(Expr::Literal(ast::Literal::Null), "BIGINT", "last_value"),
                    column(
                        ast::Expr::Literal(ast::Literal::Numeric("0".to_string())),
                        "BIGINT",
                        "log_cnt",
                    ),
                    column(Expr::Literal(ast::Literal::Null), "BOOLEAN", "is_called"),
                ],
                from: None,
                where_clause: None,
                group_by: None,
                window_clause: vec![],
            },
            compounds: vec![],
        },
        order_by: vec![],
        limit: None,
    };
    let view = View {
        name: sequence.name.clone(),
        sql: select.to_string(),
        select_stmt: select.clone(),
        columns: crate::alloc::vec![],
        explicit_columns: crate::alloc::vec![],
    };
    let mut view_plan = bind_select(
        select,
        resolver,
        binder,
        table_references.outer_query_refs(),
        &BindScope::default(),
        QueryDestination::placeholder_for_subquery(),
        connection,
    )?;
    let Plan::Select(arm) = &mut view_plan else {
        unreachable!("a sequence view has one SELECT")
    };
    arm.bound_clauses
        .as_mut()
        .expect("bound sequence view")
        .sequence = Some((namespace, Box::new(sequence.clone())));
    add_view_table(
        table_references,
        resolver,
        binder,
        &view,
        view_plan,
        table_name,
        maybe_alias,
    )
}

/// Adds a use of the CTE `cte_definition`, which `defining_scope` defines, to
/// `table_references`, like SQLite's `resolveFromTermToCte`.
///
/// This function is on the stack one time for each level of nested queries
/// that read a CTE. The work after the planning of the CTE is in functions
/// that are not inlined, so that their values are not in this frame while the
/// CTE is bound.
#[inline(never)]
#[expect(clippy::too_many_arguments)]
fn parse_cte_table(
    table_references: &mut TableReferences,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    cte_definition: &CteDefinition,
    defining_scope: &CteScope,
    from_scope: &BindScope,
    table_name: &ast::Name,
    maybe_alias: Option<&As>,
    args: &[Box<Expr>],
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    if let Some((input_table, input_table_id)) = cte_definition.recursive_input.borrow().clone() {
        if !args.is_empty() {
            // SQLite resolves the recursive self-reference as a plain
            // table with zero table-valued-function parameters.
            crate::bail_parse_error!("too many arguments on {}() - max 0", table_name.as_str());
        }
        add_recursive_input_table(
            resolver.schema().ident_rules(),
            table_references,
            &cte_definition.name,
            input_table,
            input_table_id,
            maybe_alias,
        );
        return Ok(());
    }
    if cte_definition.being_bound.get() {
        crate::bail_parse_error!("circular reference: {}", cte_definition.name);
    }
    if !args.is_empty() {
        crate::bail_parse_error!("'{}' is not a function", table_name.as_str());
    }
    let is_read_again = cte_definition.is_read.replace(true);
    if is_read_again {
        cte_definition.reads.read_again();
    }
    let cte_table = match cte_definition.bound.get() {
        Some(bound) => {
            if cte_definition.reads.must_share_rows() && bound.reads_an_outer_row() {
                return Err(crate::LimboError::NotSupported(
                    "a WITH query that is used more than once, calls a volatile function and reads \
                     an outer query"
                        .to_string(),
                ));
            }
            resolver.reserve_query_depth(bound.query_depth)?;
            if let Some(cte) = bound.privileges {
                resolver.required_permissions.use_cte(cte);
            }
            copy_bound_cte(bound, is_read_again, resolver, binder)
        }
        None => {
            // SQLite computes a NOT MATERIALIZED CTE again for each read.
            if is_read_again
                && cte_definition.materialized != Materialized::No
                && expr_is_volatile(
                    &Expr::Subquery(Box::new(cte_definition.select.clone())),
                    resolver,
                )?
            {
                cte_definition.reads.set_volatile();
            }
            bind_cte(
                cte_definition,
                defining_scope,
                from_scope,
                table_references.outer_query_refs(),
                resolver,
                binder,
                connection,
            )?
        }
    };
    add_cte_table(
        resolver.schema().ident_rules(),
        table_references,
        cte_table,
        maybe_alias,
    );
    Ok(())
}

/// Adds a planned use of a CTE to `table_references`. This function is not
/// inlined, so that the [JoinedTable] that it moves is not in the frame of
/// [parse_cte_table].
#[inline(never)]
fn add_cte_table(
    rules: &dyn crate::schema::ident::IdentRules,
    table_references: &mut TableReferences,
    mut cte_table: Box<JoinedTable>,
    maybe_alias: Option<&As>,
) {
    if let Some(a) = maybe_alias {
        cte_table.identifier = rules.key(a.name().as_str()).into();
        cte_table.has_alias = true;
    }
    table_references.add_joined_table(*cte_table);
}

/// Adds a use of the input table of a recursive CTE to `table_references`.
/// All recursive queries read the same one-row pseudo-cursor, so each use
/// keeps the ID of the input table.
#[inline(never)]
fn add_recursive_input_table(
    rules: &dyn crate::schema::ident::IdentRules,
    table_references: &mut TableReferences,
    cte_name: &str,
    input_table: Table,
    input_table_id: TableInternalId,
    maybe_alias: Option<&As>,
) {
    let alias = maybe_alias.map(|a| CompactString::from(rules.key(a.name().as_str())));
    table_references.add_joined_table(JoinedTable {
        op: Operation::default_scan_for(&input_table),
        unmatched_right_rows_plan: None,
        table: input_table,
        has_alias: alias.is_some(),
        identifier: alias.unwrap_or_else(|| cte_name.into()),
        internal_id: input_table_id,
        join_info: None,
        col_used_mask: ColumnUsedMask::default(),
        column_use_counts: Vec::new(),
        expression_index_usages: Vec::new(),
        namespace: NamespaceRef::root_of(crate::MAIN_DB_ID),
        indexed: None,
        plan_estimate: None,
        row_filter: None,
        permissions: None,
    });
}

/// Adds a table or a virtual table of the schema to `table_references`.
#[inline(never)]
#[expect(clippy::too_many_arguments)]
fn add_schema_table(
    table_references: &mut TableReferences,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    vtab_predicates: &mut Vec<Expr>,
    table: &Table,
    namespace: NamespaceRef,
    normalized_qualified_name: CompactString,
    table_name: &ast::Name,
    maybe_alias: Option<&As>,
    args: &[Box<Expr>],
    indexed: Option<ast::Indexed>,
) -> Result<()> {
    let alias = maybe_alias
        .map(|a| CompactString::from(resolver.schema().ident_rules().key(a.name().as_str())));
    let internal_id = binder.table_reference_counter.next();
    let mut permissions = None;
    let tbl_ref = if let Table::Virtual(tbl) = table {
        if let VirtualTableType::Pragma(pragma) = &tbl.vtab_type {
            roles::check_pragma_function(resolver, &pragma.pragma_name)?;
        }
        row_security::check_virtual_table(tbl, resolver)?;
        transform_args_into_where_terms(args, internal_id, vtab_predicates, table)?;
        Table::Virtual(tbl.clone())
    } else if let Table::BTree(table) = table {
        if !args.is_empty() {
            crate::bail_parse_error!("'{}' is not a function", table_name.as_str());
        }
        // The key borrows the name when the name is already in key form.
        permissions = roles::require_privilege(
            resolver,
            namespace,
            &table.name.rules().key(table.name.as_str()),
            ast::Privilege::Select,
            || Object::Table(table.name.key()),
        );
        match resolver.table_overlay(namespace, table.name.as_str()) {
            Some(overlay) => {
                // The statement reads the overlay, and its cursor reads the
                // stored table and its indexes with a statement of its own,
                // so this statement cannot choose an index of the stored
                // table. The planner ignores INDEXED BY on a virtual table.
                if indexed.is_some() {
                    crate::bail_parse_error!(
                        "INDEXED BY and NOT INDEXED cannot be used on {}, which has an overlay",
                        table_name.as_str()
                    );
                }
                // Code that knows only the stored table, such as the binding
                // of `main.t.c`, uses its columns for the overlay too.
                if !overlay.has_columns_of(table) {
                    crate::bail_parse_error!(
                        "table {} does not have the columns of its overlay",
                        table_name.as_str()
                    );
                }
                Table::Virtual(overlay)
            }
            None => Table::BTree(table.clone()),
        }
    } else {
        return Err(crate::LimboError::InvalidArgument(
            "Table type not supported".to_string(),
        ));
    };
    table_references.add_joined_table(JoinedTable {
        op: Operation::default_scan_for(&tbl_ref),
        unmatched_right_rows_plan: None,
        table: tbl_ref,
        has_alias: alias.is_some(),
        identifier: alias.unwrap_or(normalized_qualified_name),
        internal_id,
        join_info: None,
        col_used_mask: ColumnUsedMask::default(),
        column_use_counts: Vec::new(),
        expression_index_usages: Vec::new(),
        namespace,
        indexed,
        plan_estimate: None,
        row_filter: None,
        permissions,
    });
    Ok(())
}

fn transform_args_into_where_terms(
    args: &[Box<Expr>],
    internal_id: TableInternalId,
    predicates: &mut Vec<Expr>,
    table: &Table,
) -> Result<()> {
    let mut args_iter = args.iter();
    let mut hidden_count = 0;
    for (i, col) in table.columns().iter().enumerate() {
        if !col.hidden() {
            continue;
        }
        hidden_count += 1;

        if let Some(arg_expr) = args_iter.next() {
            let column_expr = Expr::Column {
                database: None,
                table: internal_id,
                column: i,
                is_rowid_alias: col.is_rowid_alias(),
            };
            // SQLite always uses equality, including for NULL. Unary plus keeps
            // the hidden column's affinity from changing the argument.
            let expr = Expr::Binary(
                column_expr.into(),
                ast::Operator::Equals,
                Expr::Unary(ast::UnaryOperator::Positive, arg_expr.clone()).into(),
            );
            predicates.push(expr);
        }
    }

    if args_iter.next().is_some() {
        return Err(crate::LimboError::ParseError(format!(
            "Too many arguments for {}: expected at most {}, got {}",
            table.legacy_name(),
            hidden_count,
            hidden_count + 1 + args_iter.count()
        )));
    }

    Ok(())
}

/// Plans a use of a view, and adds it to `table_references` as a subquery.
///
/// This function is on the stack one time for each level of views that read
/// views. The work after the planning of the view is in [add_view_table],
/// which is not inlined, so that its values are not in this frame while the
/// view is bound.
#[inline(never)]
#[expect(clippy::too_many_arguments)]
fn parse_view_table(
    table_references: &mut TableReferences,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    view: &View,
    namespace: NamespaceRef,
    table_name: &ast::Name,
    maybe_alias: Option<&As>,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    roles::require_privilege(
        resolver,
        namespace,
        &view.name,
        ast::Privilege::Select,
        || Object::View(view.name.clone()),
    );
    // Views are essentially query aliases, so just Expand the view as a subquery.

    // A persistent view's unqualified table names resolve within the
    // view's own database (`namespace.database_id`, where [parse_table]
    // found it), never through a TEMP table that happens to share a source
    // table's name - matching SQLite's view schema fixer (`fix.c`,
    // sqlite3FixSelect/sqlite3FixSrcList): a view's unqualified names are
    // fixed to the database it was created in, not resolved TEMP-first
    // like an ordinary top-level query.
    let view_plan = resolver.with_view_scope(namespace, view.name.clone(), || {
        binder.with_view_expansion(namespace.database_id, &view.name, |binder| {
            bind_select(
                view.select_stmt.clone(),
                resolver,
                binder,
                table_references.outer_query_refs(),
                &BindScope::default(),
                QueryDestination::placeholder_for_subquery(),
                connection,
            )
        })
    })?;
    add_view_table(
        table_references,
        resolver,
        binder,
        view,
        view_plan,
        table_name,
        maybe_alias,
    )
}

/// Adds the plan of a view to `table_references` as a subquery. This function
/// is not inlined, so that its large [JoinedTable] is not in the frame of
/// [parse_view_table] while the view is bound.
#[inline(never)]
fn add_view_table(
    table_references: &mut TableReferences,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    view: &View,
    view_plan: Plan,
    table_name: &ast::Name,
    maybe_alias: Option<&As>,
) -> Result<()> {
    let has_alias = maybe_alias.is_some();
    let view_alias = maybe_alias
        .map(|a| normalize_ident(resolver.schema().ident_rules(), a.name().as_str()))
        .unwrap_or_else(|| normalize_ident(resolver.schema().ident_rules(), table_name.as_str()));
    let mut joined_table = JoinedTable::new_subquery_from_plan(
        view_alias,
        view_plan,
        None,
        binder.table_reference_counter.next(),
        (!view.explicit_columns.is_empty()).then_some(view.explicit_columns.as_slice()),
        OutputColumnNames::Resolved,
        None,
        resolver,
    )?;
    joined_table.has_alias = has_alias;
    table_references.add_joined_table(joined_table);
    Ok(())
}

/// Adds a materialized view to `table_references` as a table that reads the
/// storage of the view.
#[inline(never)]
#[expect(clippy::too_many_arguments)]
fn add_materialized_view_table(
    table_references: &mut TableReferences,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    view: &Mutex<IncrementalView>,
    namespace: NamespaceRef,
    normalized_qualified_name: CompactString,
    table_name: &ast::Name,
    maybe_alias: Option<&As>,
) -> Result<()> {
    let database_id = namespace.database_id;
    // Every materialized view carries an explicit storage-version marker,
    // including circuits with no stateful operators.
    let has_compatible_storage = resolver.with_schema(database_id, |schema| {
        schema.has_compatible_materialized_view_storage(namespace.id, table_name.as_str())
    });

    if !has_compatible_storage {
        use crate::incremental::view::DBSP_CIRCUIT_VERSION;
        return Err(crate::LimboError::InternalError(format!(
            "Materialized view '{table_name}' has an incompatible version. \n\
             The current version is {DBSP_CIRCUIT_VERSION}, but the view was created with a different version. \n\
             Please DROP and recreate the view to use it."
        )));
    }

    // Check if this materialized view has persistent storage
    let view_guard = view.lock();
    let root_page = view_guard.get_root_page();

    if root_page == 0 {
        drop(view_guard);
        return Err(crate::LimboError::InternalError(
            "Materialized view has no storage allocated".to_string(),
        ));
    }

    let permissions = roles::require_privilege(
        resolver,
        namespace,
        view_guard.name(),
        ast::Privilege::Select,
        || Object::View(view_guard.name().to_string()),
    );

    // This is a materialized view with storage - treat it as a regular BTree table
    // Create a BTreeTable from the view's metadata
    let columns = view_guard.column_schema.flat_columns()?;
    let btree_table = Arc::new(crate::schema::BTreeTable::new(
        resolver.schema().ident_rules(),
        root_page,
        view_guard.name().to_string(),
        crate::alloc::vec![],
        columns,
        crate::schema::BTreeCharacteristics::HAS_ROWID,
        crate::alloc::vec![],
        crate::alloc::vec![],
        crate::alloc::vec![],
        None,
    ));
    drop(view_guard);

    let alias = maybe_alias
        .map(|a| CompactString::from(resolver.schema().ident_rules().key(a.name().as_str())));

    table_references.add_joined_table(JoinedTable {
        op: Operation::Scan(Scan::BTreeTable {
            iter_dir: IterationDirection::Forwards,
            index: None,
        }),
        unmatched_right_rows_plan: None,
        table: Table::BTree(btree_table),
        has_alias: alias.is_some(),
        identifier: alias.unwrap_or(normalized_qualified_name),
        internal_id: binder.table_reference_counter.next(),
        join_info: None,
        col_used_mask: ColumnUsedMask::default(),
        column_use_counts: Vec::new(),
        expression_index_usages: Vec::new(),
        namespace,
        indexed: None,
        plan_estimate: None,
        row_filter: None,
        permissions,
    });
    Ok(())
}

/// Returns the error for a name in a FROM clause that refers to no CTE, table,
/// view or materialized view that can be read.
#[inline(never)]
fn unknown_table_error(
    resolver: &Resolver,
    namespace: NamespaceRef,
    qualified_name: &QualifiedName,
    normalized_qualified_name: &str,
) -> Result<()> {
    let database_id = namespace.database_id;
    // Check if this is an incompatible view
    let is_incompatible = resolver.with_schema(database_id, |schema| {
        schema.is_incompatible_view(namespace.id, normalized_qualified_name)
    });

    if is_incompatible {
        use crate::incremental::view::DBSP_CIRCUIT_VERSION;
        crate::bail_parse_error!(
            "Materialized view '{}' has an incompatible version. \n\
             The view was created with a different DBSP version than the current version ({}). \n\
             Please DROP and recreate the view to use it.",
            normalized_qualified_name,
            DBSP_CIRCUIT_VERSION
        );
    }

    // A view row whose stored SQL failed to parse at schema load
    let is_broken_view = resolver.with_schema(database_id, |schema| {
        schema.is_broken_view(namespace.id, normalized_qualified_name)
    });

    if is_broken_view {
        crate::bail_parse_error!(
            "view '{}' could not be loaded: its SQL in sqlite_schema does not parse. \n\
             Use DROP VIEW to remove it, then recreate it.",
            normalized_qualified_name
        );
    }

    Err(resolver
        .catalog
        .dialect
        .refusal_error(crate::dialect::Refusal::MissingRelation {
            name: &crate::util::table_name_for_error(qualified_name),
        }))
}

/// Plans one join of a FROM clause.
/// `from_item_start` is the index of the first table listed after the last comma.
///
/// This function is inlined into [parse_joins], so that one frame, and not
/// two, is on the stack for the joined table of each level of nested queries
/// in joins. The work after the planning of the joined table is in
/// [plan_join_constraint].
#[expect(clippy::too_many_arguments)]
#[inline(always)]
fn parse_join(
    join: ast::JoinedSelectTable,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    from_scope: &BindScope,
    on_scope: &BindScope,
    out_where_clause: &mut Vec<WhereTerm>,
    vtab_predicates: &mut Vec<Expr>,
    table_references: &mut TableReferences,
    connection: &Arc<crate::Connection>,
    has_right_or_full_join: bool,
    from_item_start: usize,
) -> Result<()> {
    let ast::JoinedSelectTable {
        operator: join_operator,
        table,
        constraint,
    } = join;

    parse_from_clause_table(
        table,
        resolver,
        binder,
        table_references,
        vtab_predicates,
        from_scope,
        connection,
    )?;
    plan_join_constraint(
        join_operator,
        constraint,
        resolver,
        binder,
        on_scope,
        out_where_clause,
        table_references,
        connection,
        has_right_or_full_join,
        from_item_start,
    )
}

/// Plans the join operator and the join constraint of the table that a join
/// added last to `table_references`.
/// `from_item_start` is the index of the first table listed after the last comma.
#[expect(clippy::too_many_arguments)]
#[inline(never)]
fn plan_join_constraint(
    join_operator: ast::JoinOperator,
    constraint: Option<ast::JoinConstraint>,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    on_scope: &BindScope,
    out_where_clause: &mut Vec<WhereTerm>,
    table_references: &mut TableReferences,
    connection: &Arc<crate::Connection>,
    has_right_or_full_join: bool,
    from_item_start: usize,
) -> Result<()> {
    let lateral_reference =
        left_table_read_by_rightmost_table(table_references)?.map(str::to_owned);

    let is_cross = matches!(join_operator, ast::JoinOperator::TypedJoin(Some(jt)) if jt.contains(JoinType::CROSS));

    let plan_join_type = PlanJoinType::from_join_operator(&join_operator);
    if let Some(table) = lateral_reference
        .as_ref()
        .filter(|_| plan_join_type.keeps_right_rows())
    {
        crate::bail_error!(
            InvalidColumnReference,
            "invalid reference to FROM-clause entry for table \"{table}\": \
             the combining JOIN type must be INNER or LEFT for a LATERAL reference"
        );
    }
    if lateral_reference.is_some() && has_right_or_full_join {
        crate::bail_parse_error!(
            "RIGHT and FULL joins are not supported in a FROM clause with a LATERAL subquery \
             that reads a table on its left"
        );
    }
    let natural = matches!(
        join_operator,
        ast::JoinOperator::TypedJoin(Some(join_type))
            if join_type.contains(JoinType::NATURAL)
    );
    let outer = !matches!(plan_join_type, PlanJoinType::Inner);

    if natural && constraint.is_some() {
        crate::bail_parse_error!("a NATURAL join may not have an ON or USING clause");
    }

    // SQLite allows duplicate table names/aliases in FROM clauses.
    // Ambiguity is detected later during column resolution.
    // The condition can name the tables from `first_visible_table` on.
    let binds_condition = resolver.facts().names.binds_join_condition_at_join;
    let first_visible_table = if binds_condition { from_item_start } else { 0 };
    let (rightmost_table, left_tables) = table_references
        .joined_tables()
        .split_last()
        .expect("the joined table was just added");
    let visible_left_tables = &left_tables[first_visible_table..];
    let join_origin = JoinOrigin::new(rightmost_table.internal_id, outer);
    let constraint = if natural {
        turso_assert!(!visible_left_tables.is_empty());
        // NATURAL JOIN is first transformed into a USING join with the common columns
        let mut distinct_names: Vec<ast::Name> = vec![];
        // TODO: O(n^2) maybe not great for large tables or big multiway joins
        // SQLite doesn't use HIDDEN columns for NATURAL joins: https://www3.sqlite.org/src/info/ab09ef427181130b
        for right_col in rightmost_table.columns().iter().filter(|col| !col.hidden()) {
            let mut found_match = false;
            for left_table in visible_left_tables {
                for left_col in left_table.columns().iter().filter(|col| !col.hidden()) {
                    if crate::schema::ident::same(
                        resolver.schema().ident_rules(),
                        &left_col.name,
                        &right_col.name,
                    ) {
                        // SQLite keeps the right column's spelling in the generated USING list.
                        distinct_names.push(ast::Name::exact_str(&right_col.name));
                        found_match = true;
                        break;
                    }
                }
                if found_match {
                    break;
                }
            }
        }
        if distinct_names.is_empty() {
            None // No common columns = cross join
        } else {
            Some(ast::JoinConstraint::Using(distinct_names))
        }
    } else {
        constraint
    };

    let mut using = vec![];
    let mut on = None;

    if let Some(constraint) = constraint {
        match constraint {
            ast::JoinConstraint::On(condition) => on = Some(condition),
            ast::JoinConstraint::Using(distinct_names) => {
                // USING join is replaced with a list of equality predicates
                for distinct_name in distinct_names.iter() {
                    let cur_table_idx = table_references.joined_tables().len() - 1;
                    let left_tables =
                        &table_references.joined_tables()[first_visible_table..cur_table_idx];
                    turso_assert!(!left_tables.is_empty());
                    let right_table = table_references.joined_tables().last().unwrap();
                    // SQLite checks the right side before it checks ambiguity on the left.
                    // This order decides which error an invalid USING clause reports.
                    let Some((right_col_idx, right_col)) =
                        right_table.columns().iter().enumerate().find(|(_, col)| {
                            crate::schema::ident::same(
                                resolver.schema().ident_rules(),
                                &col.name,
                                distinct_name.as_str(),
                            )
                        })
                    else {
                        crate::bail_error!(
                            UndefinedColumn,
                            "cannot join using column {} - column not present in both tables",
                            distinct_name.as_str()
                        );
                    };
                    // SQLite compares the new table with all earlier copies merged by USING.
                    let Some(left_column) = find_left_using_column(
                        left_tables,
                        distinct_name.as_str(),
                        natural,
                        has_right_or_full_join,
                    )?
                    else {
                        crate::bail_error!(
                            UndefinedColumn,
                            "cannot join using column {} - column not present in both tables",
                            distinct_name.as_str()
                        );
                    };
                    let right_column_expr = Expr::Column {
                        database: None,
                        table: right_table.internal_id,
                        column: right_col_idx,
                        is_rowid_alias: right_col.is_rowid_alias(),
                    };

                    // USING compares the two columns as SQLite's `left = right`. A typer
                    // replaces it with its dialect's comparison.
                    let mut expr = Expr::Binary(
                        Box::new(left_column.expr),
                        ast::Operator::Equals,
                        Box::new(right_column_expr),
                    );
                    resolver
                        .typing
                        .type_using_equality(&mut expr, table_references)?;

                    for (left_table_id, left_col_idx) in left_column.source_columns {
                        table_references.mark_column_used(left_table_id, left_col_idx);
                    }
                    let right_table_id =
                        table_references.joined_tables()[cur_table_idx].internal_id;
                    table_references.mark_column_used(right_table_id, right_col_idx);
                    out_where_clause.push(WhereTerm {
                        expr,
                        origin: WhereTermOrigin::Join(join_origin),
                        consumed: false,
                    });
                }
                using = distinct_names;
            }
        }
    }

    assert!(table_references.joined_tables().len() >= 2);
    let last_idx = table_references.joined_tables().len() - 1;
    let rightmost_table = table_references
        .joined_tables_mut()
        .get_mut(last_idx)
        .unwrap();
    rightmost_table.join_info = Some(JoinInfo {
        join_type: plan_join_type,
        using,
        no_reorder: is_cross,
        lateral: lateral_reference.is_some(),
    });

    if let Some(mut condition) = on {
        if binds_condition {
            // The condition cannot name the tables before the last comma.
            let hidden_tables: Vec<TableInternalId> = table_references.joined_tables()
                [..from_item_start]
                .iter()
                .map(|table| table.internal_id)
                .collect();
            bind_join_condition(
                &mut condition,
                table_references,
                &[],
                &BindScope {
                    hidden_tables: &hidden_tables,
                    ..*on_scope
                },
                resolver,
                binder,
                connection,
            )?;
        }
        let first_term = out_where_clause.len();
        break_predicate_at_and_boundaries(*condition, out_where_clause);
        for term in &mut out_where_clause[first_term..] {
            term.origin = WhereTermOrigin::Join(join_origin);
        }
    }

    Ok(())
}

/// Find the left operand for one USING equality term.
///
/// SQLite merges all earlier copies when a RIGHT or FULL JOIN exists anywhere
/// in the FROM list. It also rejects an unmerged duplicate in that mode.
fn find_left_using_column(
    tables: &[JoinedTable],
    column_name: &str,
    ignore_hidden_columns: bool,
    has_right_or_full_join: bool,
) -> Result<Option<ResolvedColumn>> {
    let matches = left_using_column_sources(
        crate::translate::plan::rules_of_tables(tables),
        tables,
        column_name,
        has_right_or_full_join,
        |table| table.join_info.as_ref(),
        |table| {
            // NATURAL ignores hidden columns. An explicit USING clause can name one.
            table.columns().iter().position(|column| {
                (!ignore_hidden_columns || !column.hidden())
                    && crate::schema::ident::same(
                        crate::translate::plan::rules_of_tables(tables),
                        &column.name,
                        column_name,
                    )
            })
        },
    )?;
    if matches.is_empty() {
        // The caller reports SQLite's "column not present in both tables" error.
        return Ok(None);
    }
    Ok(Some(merge_columns(matches.into_iter().map(
        |(table_index, column_index)| {
            let table = &tables[table_index];
            (table.internal_id, &table.table, column_index)
        },
    ))))
}

fn left_table_read_by_rightmost_table(table_references: &TableReferences) -> Result<Option<&str>> {
    let (last_table, tables_on_its_left) = table_references
        .joined_tables()
        .split_last()
        .expect("the joined table was just added");
    if let (Table::Virtual(table), Operation::Scan(Scan::VirtualTable { constraints, .. })) =
        (&last_table.table, &last_table.op)
    {
        if matches!(table.vtab_type, VirtualTableType::Function(_)) {
            // A function in FROM reads the tables that its arguments name.
            let mut read_table_ids = Vec::new();
            for argument in constraints {
                walk_expr(argument, &mut |expr| {
                    if let Expr::Column { table, .. } | Expr::RowId { table, .. } = expr {
                        read_table_ids.push(*table);
                    }
                    Ok(WalkControl::Continue)
                })?;
            }
            return Ok(tables_on_its_left
                .iter()
                .find(|table| read_table_ids.contains(&table.internal_id))
                .map(|table| table.identifier.as_str()));
        }
    }
    let Table::FromClauseSubquery(subquery) = &last_table.table else {
        return Ok(None);
    };
    // The subquery is only bound, so the reads of the subqueries in it are not
    // in its own outer tables yet.
    let mut read_table_ids = Vec::new();
    for_each_outer_read(&subquery.plan, &mut |read| {
        read_table_ids.push(read.internal_id);
        Ok(())
    })?;
    Ok(tables_on_its_left
        .iter()
        .find(|table| read_table_ids.contains(&table.internal_id))
        .map(|table| table.identifier.as_str()))
}

/// Replaces each `*` and `table.*` in the result columns with one result
/// column for each column that it selects. This function is not inlined, so
/// that its values are not in the frame of [expand_select] while the FROM
/// clause is planned.
#[inline(never)]
fn expand_result_columns(
    columns: Vec<ResultColumn>,
    table_references: &mut TableReferences,
    resolver: &Resolver,
    connection: &Arc<crate::Connection>,
) -> Result<Vec<ResultColumn>> {
    // A list without a star does not change.
    if !columns
        .iter()
        .any(|column| matches!(column, ResultColumn::Star | ResultColumn::TableStar(_)))
    {
        return Ok(columns);
    }
    let long_names = connection.get_full_column_names() && !connection.get_short_column_names();
    // A star reserves the room for all of its columns, so an initial room for
    // the list would grow again at once.
    let mut expanded = Vec::new();
    for column in columns {
        match column {
            ResultColumn::Star => {
                expand_star(table_references, &mut expanded, long_names, resolver)?
            }
            ResultColumn::TableStar(name) => expand_table_star(
                resolver.schema().ident_rules(),
                table_references,
                &mut expanded,
                name.as_str(),
                long_names,
            )?,
            ResultColumn::Expr(..) => expanded.push(column),
        }
    }
    resolver
        .typing
        .check_star_columns_have_types(&expanded, table_references)?;
    resolver
        .typing
        .reject_join_using_merged_columns(&expanded)?;
    Ok(expanded)
}

/// Add the columns selected by `*` and record each column read.
pub(super) fn expand_star(
    table_references: &mut TableReferences,
    out_columns: &mut Vec<ResultColumn>,
    long_names: bool,
    resolver: &Resolver<'_>,
) -> crate::Result<()> {
    let tables = table_references.joined_tables();
    // Each column of each table adds at most one result column, and almost
    // always one read. Reserve the space once, not once per doubling.
    let column_count = tables.iter().map(|table| table.columns().len()).sum();
    out_columns.reserve(column_count);
    // Most tables have few columns, so the reads of 8 columns are inline.
    let mut used_columns: SmallVec<[(TableInternalId, usize); 8]> =
        SmallVec::with_capacity(column_count);
    for (table_index, table) in tables.iter().enumerate() {
        // Semi/anti-join tables are internal (from EXISTS/NOT EXISTS unnesting)
        // and should not contribute columns to SELECT *.
        if table
            .join_info
            .as_ref()
            .is_some_and(|ji| ji.is_semi_or_anti())
        {
            continue;
        }
        // If this table's identifier appears more than once in the FROM clause,
        // expanding * would produce ambiguous column references (matches SQLite).
        // However, columns deduplicated by USING/NATURAL are not ambiguous.
        let has_duplicate_identifier = tables
            .iter()
            .filter(|t| t.identifier == table.identifier)
            .count()
            > 1;
        if has_duplicate_identifier {
            // Collect all USING columns from duplicate tables (both this table's
            // own join_info and the join_info of other tables with the same identifier).
            let using_cols: Vec<&str> = tables
                .iter()
                .filter(|t| t.identifier == table.identifier)
                .filter_map(|t| t.join_info.as_ref())
                .flat_map(|ji| ji.using.iter().map(|u| u.as_str()))
                .collect();
            for (_, col) in table.columns_for_star() {
                let col_name = &col.name;
                let in_using = using_cols.iter().any(|u| {
                    crate::schema::ident::same(resolver.schema().ident_rules(), u, col_name)
                });
                let matching_columns = tables
                    .iter()
                    .filter(|other| {
                        other.identifier == table.identifier
                            && other.table.get_column_by_name(col_name).is_some()
                    })
                    .count();
                if !in_using && matching_columns > 1 {
                    crate::bail_error!(
                        AmbiguousColumn,
                        "ambiguous column name: {}.{}",
                        table.identifier,
                        col_name
                    );
                }
            }
        }
        let join_columns = table.table.parenthesized_join_columns();
        for join_column in join_columns.unwrap_or_default() {
            if let ParenthesizedJoinColumnSource::Using { column_name } = &join_column.source {
                find_unqualified_column(&table.table, column_name)?;
            }
        }
        for (mut column_index, column) in table.columns_for_star() {
            let column_name = column.name.as_str();
            if table
                .join_info
                .as_ref()
                .is_some_and(|join| join.merges_column(table.table.ident_rules(), column_name))
            {
                continue;
            }
            if join_columns.is_some() {
                if tables.len() == 1 {
                    column_index = rebind_parenthesized_star_column(table, column_name)?;
                }
            } else if parenthesized_star_source_match(tables, table_index, column_name)
                == StarSourceMatch::Ambiguous
            {
                if matches!(&table.table, Table::BTree(_) | Table::Virtual(_)) {
                    let database_name = resolver
                        .namespace_name(table.namespace.database_id)
                        .expect("the table database must exist while compiling a query");
                    crate::bail_error!(
                        AmbiguousColumn,
                        "ambiguous column name: {}.{}.{}",
                        database_name,
                        table.identifier,
                        column_name
                    );
                }
                crate::bail_error!(
                    AmbiguousColumn,
                    "ambiguous column name: {}.{}",
                    table.identifier,
                    column_name
                );
            }
            let resolved_column =
                resolve_star_column(tables, table_index, column_index, column_name)?;
            used_columns.extend(resolved_column.source_columns);
            out_columns.push(star_result_column(
                table,
                column_index,
                long_names,
                resolved_column.expr,
            ));
        }
    }
    for (table_id, column_index) in used_columns {
        table_references.mark_column_used(table_id, column_index);
    }
    Ok(())
}

/// Add the columns selected by `<table>.*` and record each column read.
fn expand_table_star(
    rules: &dyn crate::schema::ident::IdentRules,
    table_references: &mut TableReferences,
    out_columns: &mut Vec<ResultColumn>,
    table_name: &str,
    long_names: bool,
) -> crate::Result<()> {
    if !append_table_star(rules, table_references, out_columns, table_name, long_names)? {
        crate::bail_error!(UndefinedTable, "no such table: {}", table_name);
    }
    Ok(())
}

/// Appends the columns of `<table_name>.*` to `out_columns`, as
/// [expand_table_star] does, and returns false when no table of the query
/// has that name.
pub(super) fn append_table_star(
    rules: &dyn crate::schema::ident::IdentRules,
    table_references: &mut TableReferences,
    out_columns: &mut Vec<ResultColumn>,
    table_name: &str,
    long_names: bool,
) -> crate::Result<bool> {
    let normalized_name = crate::util::normalize_ident(rules, table_name);
    let tables = table_references.joined_tables();

    let mut direct_matches = tables.iter().enumerate().filter(|(_, table)| {
        table.table.parenthesized_join_columns().is_none()
            && alias_or_stored_name(table) == normalized_name
    });
    let first_direct_match = direct_matches.next();
    if let (Some((_, first_table)), Some(_)) = (first_direct_match, direct_matches.next()) {
        let column_name = first_table
            .columns()
            .iter()
            .find(|column| !column.hidden())
            .map_or("?", |column| column.name.as_str());
        crate::bail_error!(
            AmbiguousColumn,
            "ambiguous column name: {}.{}",
            table_name,
            column_name
        );
    }

    // SQLite binds each column after it expands `<table>.*`. A table outside
    // the group conflicts with one inside only if both contain that column.
    if let Some(column_name) = first_direct_match.and_then(|(table_index, table)| {
        table
            .columns_for_star()
            .map(|(_, column)| column.name.as_str())
            .find(|column_name| {
                parenthesized_star_source_match(tables, table_index, column_name)
                    == StarSourceMatch::Ambiguous
            })
    }) {
        crate::bail_error!(
            AmbiguousColumn,
            "ambiguous column name: {}.{}",
            table_name,
            column_name
        );
    }

    let mut matching_columns = Vec::new();
    for (table_index, table) in tables.iter().enumerate() {
        if let Some(join_columns) = table.table.parenthesized_join_columns() {
            // SQLite lets `<table>.*` refer to a table inside a parenthesized
            // join. The alias of the whole group cannot qualify `*` here.
            matching_columns.extend(
                join_columns
                    .iter()
                    .enumerate()
                    .filter(|(_, saved_column)| {
                        !saved_column.source.is_rowid()
                            && saved_column.source.matches_table(
                                table.table.ident_rules(),
                                None,
                                &normalized_name,
                            )
                    })
                    .map(|(column_index, _)| (table_index, column_index)),
            );
        } else if alias_or_stored_name(table) == normalized_name {
            matching_columns.extend(
                table
                    .columns_for_star()
                    .map(|(column_index, _)| (table_index, column_index)),
            );
        }
    }
    if matching_columns.is_empty() {
        return Ok(false);
    }

    out_columns.reserve(matching_columns.len());
    // Most tables have few columns, so the reads of 8 columns are inline.
    let mut used_columns: SmallVec<[(TableInternalId, usize); 8]> =
        SmallVec::with_capacity(matching_columns.len());
    for (table_index, mut column_index) in matching_columns {
        let table = &tables[table_index];
        let column_name = table.columns()[column_index].name.as_str();
        if tables.len() == 1 && table.table.parenthesized_join_columns().is_some() {
            // SQLite emits a bare generated name in this case. Rebinding that
            // name can find several sources, or none after a numeric suffix.
            column_index = rebind_parenthesized_star_column(table, column_name)?;
        }
        let mut resolved_column =
            resolve_star_column(tables, table_index, column_index, column_name)?;
        if let Some((direct_index, _)) = first_direct_match {
            if let StarSourceMatch::Merged { first_table_index } =
                parenthesized_star_source_match(tables, direct_index, column_name)
            {
                // SQLite resolves a later direct copy through USING.
                if table_index == direct_index && table_index != first_table_index {
                    resolved_column = resolve_unqualified_column(tables, column_name)?
                        .expect("the merged source must have the USING column");
                }
            }
        }
        used_columns.extend(resolved_column.source_columns);
        out_columns.push(star_result_column(
            table,
            column_index,
            long_names,
            resolved_column.expr,
        ));
    }
    for (table_id, column_index) in used_columns {
        table_references.mark_column_used(table_id, column_index);
    }
    Ok(true)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StarSourceMatch {
    NoMatch,
    Merged { first_table_index: usize },
    Ambiguous,
}

/// Check whether a direct table and a saved source have the same column.
/// A later USING clause allows both names; otherwise SQLite reports ambiguity.
fn parenthesized_star_source_match(
    tables: &[JoinedTable],
    direct_table_index: usize,
    column_name: &str,
) -> StarSourceMatch {
    let direct_table = &tables[direct_table_index];
    let rules = direct_table.table.ident_rules();
    let database_id = matches!(&direct_table.table, Table::BTree(_) | Table::Virtual(_))
        .then_some(direct_table.namespace.database_id);
    let mut first_table_index = None;
    for (group_index, table) in tables.iter().enumerate() {
        let Some(columns) = table.table.parenthesized_join_columns() else {
            continue;
        };
        let same_source_column = columns.iter().any(|column| {
            !column.source.is_rowid()
                && column
                    .source
                    .matches_table(rules, database_id, &direct_table.identifier)
                && column.source.matches_column_name(rules, column_name)
        });
        if !same_source_column {
            continue;
        }

        // A later USING(id) lets `same.*` name both copies of `same.id`.
        let later_join = &tables[direct_table_index.max(group_index)];
        if !later_join
            .join_info
            .as_ref()
            .is_some_and(|join| join.merges_column(later_join.table.ident_rules(), column_name))
        {
            return StarSourceMatch::Ambiguous;
        }
        first_table_index.get_or_insert(direct_table_index.min(group_index));
    }
    first_table_index.map_or(StarSourceMatch::NoMatch, |first_table_index| {
        StarSourceMatch::Merged { first_table_index }
    })
}

fn rebind_parenthesized_star_column(table: &JoinedTable, column_name: &str) -> Result<usize> {
    let Some(column_index) = find_unqualified_column(&table.table, column_name)? else {
        crate::bail_error!(UndefinedColumn, "no such column: {}", column_name);
    };
    Ok(column_index)
}

/// Bind one column from `*` or `table.*`.
fn resolve_star_column(
    tables: &[JoinedTable],
    table_index: usize,
    column_index: usize,
    column_name: &str,
) -> Result<ResolvedColumn> {
    let later_joins = tables[table_index + 1..]
        .iter()
        .filter_map(|table| table.join_info.as_ref());
    if star_column_uses_merged_value(
        tables[table_index].table.ident_rules(),
        later_joins,
        column_name,
    ) {
        // SQLite emits an unqualified name here, so normal USING binding merges its value.
        return Ok(resolve_unqualified_column(tables, column_name)?
            .expect("star expansion found this column"));
    }
    let table = &tables[table_index];
    Ok(merge_columns([(
        table.internal_id,
        &table.table,
        column_index,
    )]))
}

/// Return true when SQLite resolves a qualified star column as an unqualified name.
///
/// A later USING clause and a later RIGHT or FULL JOIN are both required.
/// They can belong to different joins.
pub(crate) fn star_column_uses_merged_value<'a>(
    rules: &dyn crate::schema::ident::IdentRules,
    later_joins: impl Iterator<Item = &'a JoinInfo>,
    column_name: &str,
) -> bool {
    let mut has_later_using = false;
    let mut has_later_right_or_full_join = false;
    for join_info in later_joins {
        has_later_using |= join_info.merges_column(rules, column_name);
        has_later_right_or_full_join |= join_info.keeps_right_rows();
    }
    has_later_using && has_later_right_or_full_join
}

fn star_result_column(
    table: &JoinedTable,
    column_index: usize,
    long_names: bool,
    expr: Expr,
) -> ResultColumn {
    let column = &table.columns()[column_index];
    // SQLite gives star outputs explicit names. This bypasses the normal
    // short-name and full-name rules for expression results. A short name
    // is copied into the Name, without a String for it.
    let alias = if long_names {
        ast::Name::exact(format!("{}.{}", table.identifier, column.name))
    } else {
        ast::Name::exact_str(&column.name)
    };
    ResultColumn::Expr(Box::new(expr), Some(ast::As::As(alias)))
}
