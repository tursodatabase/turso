use super::*;
use crate::alloc::TursoIteratorExt;
use crate::function::{Deterministic, WindowFunc};
use crate::namespace::NamespaceRef;
use crate::schema::{
    SCHEMA_TABLE_NAME, SCHEMA_TABLE_NAME_ALT, TEMP_SCHEMA_TABLE_NAME, TEMP_SCHEMA_TABLE_NAME_ALT,
};
use crate::translate::bind::BindContext;
use crate::translate::catalog::CatalogContext;
use crate::translate::expand::{expand_star, CteScope};
use crate::translate::expr::walk::for_each_child_mut;
use crate::translate::insert::expr_contains_subquery;
use crate::translate::plan::{
    is_schema_table, merge_columns, resolve_unqualified_column_except, unqualified_name_sources,
    validate_frame_clause, ColumnLookup, ColumnUsedMask, JoinInfo, JoinType, NamedWindowBound,
    NamedWindowDef, NonFromClauseSubquery, OuterQueryReference, ResolvedColumn, SubqueryOrigin,
    Window,
};
use crate::translate::planner::{
    add_aggregate, check_window_base, find_named_window, link_window_function,
};
use crate::translate::select::aggregate_call_name;
use crate::translate::typing::{is_typed_node, StatementTypingState};
use crate::util::dequote;
use crate::vtab::VirtualTableType;
use crate::AggregateClause;
use compact_str::CompactString;

/// What the names of one clause of a SELECT can name besides the tables of the
/// SELECT: the aliases of its result columns, the CTEs of the WITH clauses
/// around it, and through `parent`, the clause of the enclosing query that
/// contains the SELECT. This is SQLite's NameContext, and `parent` is its
/// `pNext`.
///
/// The `parent` chain lines up with [OuterQueryReference::scope_depth]: the
/// tables at scope depth 0 belong to the query of `parent`, the tables at depth
/// 1 to the query of `parent.parent`, and so on.
///
/// The fields are in three groups. The first two groups are the inputs of the
/// clause: what a name in it can find, and what the clause is and allows. The
/// last group is the outputs: binding the clause adds to them.
#[derive(Debug, Clone, Copy, Default)]
pub struct BindScope<'a> {
    // Inputs: what a name in the clause can find.
    /// Result columns whose aliases the clause can name. Empty when the clause
    /// cannot name aliases.
    pub(in crate::translate) aliases: &'a [ResultSetColumn],
    /// A bare name is an alias before it is a column, as in ORDER BY.
    pub(in crate::translate) aliases_before_columns: bool,
    /// The name of the clause, such as `ORDER BY`, when the term is a name that can name a
    /// result column as in [crate::dialect::ResultAliases::WholeTerm]. The name can then also
    /// be the name of a column without an alias: `a` names `t.a`. The term means the result
    /// column itself, as a column number does, so a subquery in the column is not copied.
    /// Example: `ORDER BY m` in `SELECT (SELECT max(y) FROM u) AS m FROM t ORDER BY m`.
    pub(in crate::translate) output_name_clause: Option<&'static str>,
    /// Joined tables of the query that the clause cannot name.
    pub(in crate::translate) hidden_tables: &'a [TableInternalId],
    /// Tables of the clause that are a row in registers, in no FROM clause:
    /// the `excluded` row of an upsert's DO UPDATE (SQLite's NC_UUpsert in
    /// resolve.c lookupName) and the row of RETURNING (NC_UBaseReg in
    /// trigger.c codeReturningTrigger).
    pub(in crate::translate) pseudo_tables: &'a [TableInternalId],
    /// The clause of the enclosing query that contains this query.
    pub parent: Option<&'a BindScope<'a>>,
    /// The scope is the tables on the left of a LATERAL subquery, which the
    /// subquery can name. These tables are in the FROM clause that contains
    /// the subquery, so they are not an enclosing query of the subquery for
    /// [crate::dialect::Visibility::enclosing_queries].
    pub(in crate::translate) lateral: bool,
    /// The clause cannot name the enclosing queries, as
    /// [crate::dialect::Visibility::enclosing_queries] is false for it. It
    /// can still name the tables of a LATERAL scope in `parent`.
    pub(in crate::translate) hides_enclosing_queries: bool,
    /// The CTEs that a FROM clause in this clause can name.
    pub(in crate::translate) ctes: Option<&'a CteScope<'a>>,

    // Inputs: what the clause is and what it allows.
    /// The clause, which decides when the subqueries in it are evaluated.
    pub(in crate::translate) clause: SubqueryOrigin,
    /// The clause can call an aggregate, as SQLite's NC_AllowAgg.
    pub(in crate::translate) allows_aggregates: bool,
    /// The query computes the aggregate calls of the clause, as SQLite's
    /// sqlite3Select gives the clause to sqlite3ExprAnalyzeAggList: the
    /// result columns, HAVING, and the ORDER BY of an aggregate query that
    /// it keeps. An aggregate call that the query must compute in another
    /// clause, such as WHERE, is a misuse. The SQLite dialect holds the error
    /// until the query is coded. The PostgreSQL dialect reports it at once,
    /// but not in ORDER BY. Only those clauses set it. The scope of the query
    /// does not, so that no other clause gets it by accident.
    pub(in crate::translate) computes_aggregates: bool,
    /// The clause can call a window function, as SQLite's NC_AllowWin: the
    /// result columns and ORDER BY of a SELECT, but not the arguments of a
    /// call in them.
    pub(in crate::translate) allows_windows: bool,
    /// We are inside a window's PARTITION BY, ORDER BY or frame offset. Window calls are not
    /// allowed here: `WINDOW w AS (ORDER BY count(*) OVER w)`.
    pub(in crate::translate) in_window_definition: bool,
    /// True when the whole expression can be a set-returning call, as in
    /// `SELECT generate_series(1, 3)`. Only `bind_result_columns` sets it.
    pub(in crate::translate) allows_set_returning: bool,
    /// SQLite makes no code for the clause: the result columns of an EXISTS
    /// query (select.c:1433, selectInnerLoop with SRT_Exists) and its ORDER
    /// BY, which it drops (select.c:7475, IgnorableDistinct). A subquery in
    /// the clause does not read the aggregates that it names.
    pub(in crate::translate) never_evaluated: bool,
    /// The scope is the enclosing clause that a subquery in a FROM clause
    /// sees, as SQLite's NameContext with nNestedSelect > 0 (resolve.c:1908).
    /// The query of that FROM clause is between them, but SQLite does not
    /// count it when it copies an alias (resolveAlias, incrAggFunctionDepth).
    pub(in crate::translate) nested_from_clause: bool,
    /// The clause is an expression of one table's schema, as SQLite's
    /// NC_IsDDL with the type flag of sqlite3ResolveSelfReference.
    pub(in crate::translate) self_reference: Option<SelfReference>,
    /// The schema expression comes from the stored schema, as when SQLite's
    /// init.busy is set. A call of an unknown function is then not an error
    /// here. It fails when a statement translates the call.
    pub(in crate::translate) stored_schema: bool,
    /// True for a column DEFAULT that the statement writes, as in `CREATE TABLE t (a int
    /// DEFAULT 1)`. A DEFAULT cannot read a column, so it has no [SelfReference].
    pub(in crate::translate) column_default: bool,
    /// How a typed dialect completes the clause's expression.
    pub(crate) completion: FinishMode,
    /// The SQL functions whose inlined bodies hold the clause, innermost last. Empty outside a
    /// body.
    pub(in crate::translate) inlined_functions: &'a [ast::FunctionId],

    // Outputs.
    /// The lists of the query that the clause belongs to. Binding the clause
    /// adds to them. It is `None` when there is no query: in a schema
    /// expression, which cannot have a subquery, and in the scope of a
    /// statement before it binds one of its clauses.
    pub(in crate::translate) query: Option<&'a QueryBindContext>,
    /// The cell that holds the error of a misused aggregate call in the
    /// clause, in place of [QueryBindContext::codegen_error]. ORDER BY has
    /// its own, as SQLite drops the error of a term that it does not code.
    pub(in crate::translate) held_error: Option<&'a std::cell::RefCell<Option<LimboError>>>,
    /// What the arguments of the aggregate call being bound read, when the
    /// clause is inside these arguments.
    pub(in crate::translate) outer_reads: Option<&'a std::cell::RefCell<SubqueryOuterReads>>,
    /// The aggregates of enclosing queries that the subquery this clause
    /// contains reads. Only the scope that a subquery names as its parent has
    /// it.
    pub(in crate::translate) subquery_reads_aggregate:
        Option<&'a std::cell::RefCell<SubqueryOuterReads>>,
}

/// Who calls the typer's `finish_expr` on a clause's expression, which applies the clause's rule.
/// Example: `WHERE 1` fails, because PostgreSQL's WHERE needs a boolean.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum FinishMode {
    /// No one. A typed statement fails with 0A000.
    // FIXME(pg-typer-hooks): every clause must say how its expression is completed. Remove this
    // variant when each one does.
    #[default]
    Unspecified,
    /// Name binding calls [crate::dialect::StatementTyper::finish_expr] with this place.
    Place(crate::dialect::ExprClauseKind),
    /// The caller, because the type depends on more than this expression: the other rows of a
    /// VALUES list or a set operation, or the column that stores the value.
    /// Example: `1` in `VALUES (1), (2.5)` becomes numeric.
    ByCaller,
}

/// What binding adds to for one query: the parts of SQLite's NameContext
/// and AggInfo that belong to the query and not to one of its clauses. Every
/// clause of the query shares it, so that no clause can add to a list of its
/// own by accident. A statement that is not a SELECT has one for each part
/// that it evaluates apart, such as the WHERE of a DELETE or a RETURNING.
#[derive(Debug, Default)]
pub(crate) struct QueryBindContext {
    /// The subqueries of the query. Binding a subquery expression adds it here.
    pub(in crate::translate) subqueries: std::cell::RefCell<Vec<NonFromClauseSubquery>>,
    /// The clause, text and id of the first copy of each scalar subquery bound
    /// in the query, so that a later copy can name it as its
    /// [NonFromClauseSubquery::same_query].
    #[allow(clippy::type_complexity)]
    first_scalar_subqueries:
        std::cell::RefCell<Vec<(SubqueryOrigin, ast::Select, TableInternalId)>>,
    /// The aggregates of the query, as SQLite's AggInfo. Binding an aggregate
    /// call that the query computes adds it here.
    pub(in crate::translate) aggregates: std::cell::RefCell<Vec<crate::translate::plan::Aggregate>>,
    /// The windows and named windows of the query. Binding a window function
    /// call links it to its window here, as sqlite3WindowLink.
    #[allow(clippy::type_complexity)]
    pub(crate) windows: std::cell::RefCell<(
        Vec<crate::translate::plan::Window>,
        Vec<crate::translate::plan::NamedWindowDef>,
    )>,
    /// The windows of a query with a typer. [bind_window_definitions] moves them to `windows`.
    typed_windows: std::cell::RefCell<TypedWindows>,
    /// Goes to [crate::translate::plan::SelectPlan::constant_frame_offsets].
    pub(in crate::translate) constant_frame_offsets: std::cell::RefCell<Vec<Expr>>,
    /// The error that SQLite reports when it codes the query: an aggregate
    /// call that no query computes (expr.c:5087, TK_AGG_FUNCTION with no
    /// AggInfo). SQLite codes a query only after it resolves every name of
    /// the statement, and codes no part that it drops, so the error is
    /// reported only when the query is coded. Only a SELECT moves the error
    /// into its plan. Another context drops it.
    pub(in crate::translate) codegen_error: std::cell::RefCell<Option<LimboError>>,
    /// The function scan that [bind_set_returning_call] added for a result column.
    /// Example: the scan of `generate_series` in `SELECT generate_series(1, 3) FROM t`.
    pub(in crate::translate) set_returning_scan: std::cell::Cell<Option<TableInternalId>>,
}

impl QueryBindContext {
    /// Gives the query its WINDOW clause, which [bind_window_definitions] binds.
    pub(in crate::translate) fn set_window_clause(
        &mut self,
        window_clause: Vec<ast::WindowDef>,
        resolver: &Resolver<'_>,
    ) {
        self.typed_windows.get_mut().definitions = window_clause
            .into_iter()
            .map(|def| WindowDefinition {
                name: Some(normalize_ident(
                    resolver.schema().ident_rules(),
                    def.name.as_str(),
                )),
                window: def.window,
            })
            .collect();
    }
}

/// The windows of a query, as written, and the calls that use them. This is `p_windowdefs` of
/// PostgreSQL's ParseState.
#[derive(Debug, Default)]
struct TypedWindows {
    /// First the WINDOW clause, then each OVER clause that is not the same as an earlier window.
    /// The `window` of an [ast::Typed::WindowFunc] is an index in this list.
    definitions: Vec<WindowDefinition>,
    calls: Vec<WindowCall>,
}

#[derive(Debug)]
struct WindowDefinition {
    /// None for an OVER clause.
    name: Option<String>,
    window: ast::Window,
}

/// A window function call that is bound, but not yet its window.
#[derive(Debug)]
struct WindowCall {
    /// An index in [TypedWindows::definitions].
    definition: usize,
    function: WindowCallFunction,
    /// The [ast::Typed::WindowFunc] node.
    expr: Expr,
}

#[derive(Debug)]
enum WindowCallFunction {
    /// Such as `rank()`.
    Window(crate::dialect::DialectWindowFunc),
    /// Such as `sum(x)`. The frame of the window decides which code computes it
    /// ([rows_can_leave_aggregate]).
    Aggregate {
        function: ast::FunctionId,
        site: crate::dialect::CallSite,
    },
}

/// How SQLite's sqlite3NotPureFunc names `kind`, the place of a call that
/// reads the clock or the local time zone.
pub(crate) fn pure_call_place(kind: ast::SchemaExprKind) -> &'static str {
    match kind {
        ast::SchemaExprKind::Check => "a CHECK constraint",
        ast::SchemaExprKind::GeneratedColumn => "a generated column",
        ast::SchemaExprKind::IndexExpression | ast::SchemaExprKind::PartialIndexWhere => "an index",
        ast::SchemaExprKind::ColumnDefault => {
            unreachable!("a call in a column default may read the clock")
        }
    }
}

/// The kind of schema expression that [bind_self_reference] binds. It is the
/// `type` of SQLite's sqlite3ResolveSelfReference, and decides what the
/// expression cannot have (resolve.c notValidImpl).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SelfReference {
    Check,
    PartialIndexWhere,
    IndexExpression,
    GeneratedColumn,
    /// A row security policy of the PostgreSQL frontend. PostgreSQL decides
    /// what a policy can have, so the SQLite rules do not apply.
    RowSecurityPolicy,
}

impl SelfReference {
    /// The kind that a function call in the expression records. A row
    /// security policy has none: PostgreSQL decides what a policy can call.
    fn schema_expr_kind(self) -> Option<ast::SchemaExprKind> {
        match self {
            Self::Check => Some(ast::SchemaExprKind::Check),
            Self::PartialIndexWhere => Some(ast::SchemaExprKind::PartialIndexWhere),
            Self::IndexExpression => Some(ast::SchemaExprKind::IndexExpression),
            Self::GeneratedColumn => Some(ast::SchemaExprKind::GeneratedColumn),
            Self::RowSecurityPolicy => None,
        }
    }

    /// Whether the expression can name the rowid. As in SQLite's lookupName,
    /// an index expression and a generated column cannot.
    fn names_rowid(self) -> bool {
        !matches!(
            self,
            SelfReference::IndexExpression | SelfReference::GeneratedColumn
        )
    }

    /// Refuses the rowid that the qualified name `name` found where the
    /// expression cannot name it, as SQLite's lookupName does.
    fn refuse_qualified(self, column: QualifiedMatch, name: &str) -> Result<()> {
        if !self.names_rowid() && matches!(column, QualifiedMatch::RowId) {
            crate::bail_error!(UndefinedColumn, "no such column: {name}");
        }
        Ok(())
    }
}

/// What the arguments, FILTER and ORDER BY of an aggregate call, or a
/// subquery, read, counted in queries out from the query of the call or the
/// query that contains the subquery. Like SQLite's
/// sqlite3ReferencesSrcList, it also counts what the subqueries in them read
/// from outside the subqueries.
#[derive(Debug, Default)]
pub(in crate::translate) struct SubqueryOuterReads {
    /// The nearest query whose column is read.
    column_depth: Option<usize>,
    /// The nearest query that computes an aggregate call in them, and the
    /// name of that call.
    aggregate_owner: Option<(usize, String)>,
}

impl SubqueryOuterReads {
    /// Adds the reads of `inner`, a part of this expression.
    fn add(&mut self, inner: SubqueryOuterReads) {
        if let Some(depth) = inner.column_depth {
            self.column_depth = Some(self.column_depth.map_or(depth, |d| d.min(depth)));
        }
        if let Some((depth, name)) = inner.aggregate_owner {
            if self
                .aggregate_owner
                .as_ref()
                .is_none_or(|(d, _)| depth < *d)
            {
                self.aggregate_owner = Some((depth, name));
            }
        }
    }
}

impl<'a> BindScope<'a> {
    /// The query of the clause, and each query around it.
    pub(in crate::translate) fn queries(&self) -> impl Iterator<Item = &QueryBindContext> {
        std::iter::successors(Some(self), |clause| clause.parent).filter_map(|clause| clause.query)
    }

    /// The scope of the clause without its clause-specific fields: what a
    /// name in any clause of a query here can find besides the tables of the
    /// query. These are the CTEs of the WITH clauses around it. A statement
    /// entry point takes such a scope, and a scope that starts again in the
    /// middle of a statement starts from it.
    pub(crate) fn root(&self) -> BindScope<'a> {
        BindScope {
            ctes: self.ctes,
            inlined_functions: self.inlined_functions,
            ..BindScope::default()
        }
    }

    /// The scope that the subqueries, views and CTEs in the FROM clause of a
    /// query are bound in, when this is the scope of the query. As in SQLite,
    /// it is the clause that encloses the query.
    pub(in crate::translate) fn for_from_clause(&self) -> BindScope<'a> {
        BindScope {
            ctes: self.ctes,
            nested_from_clause: true,
            ..self.parent.copied().unwrap_or_else(|| self.root())
        }
    }

    /// The scope that a query in this clause starts from: its parent is this
    /// clause.
    pub(in crate::translate) fn nested(&self) -> BindScope<'_> {
        BindScope {
            parent: Some(self),
            ..self.root()
        }
    }

    /// Returns the clause's SQL name, such as `WHERE` or `GROUP BY`, when the scope knows it.
    fn clause_name(&self) -> Option<&'static str> {
        if self.lateral {
            return Some("LATERAL");
        }
        match self.completion {
            FinishMode::Place(
                crate::dialect::ExprClauseKind::Condition { clause }
                | crate::dialect::ExprClauseKind::LimitOffset { clause },
            ) => return Some(clause),
            FinishMode::Place(crate::dialect::ExprClauseKind::ValuesRow) => return Some("VALUES"),
            _ => {}
        }
        match self.clause {
            SubqueryOrigin::SelectGroupBy => Some("GROUP BY"),
            SubqueryOrigin::FromFunction => Some("functions in FROM"),
            SubqueryOrigin::DmlSet => Some("UPDATE"),
            SubqueryOrigin::DmlReturning => Some("RETURNING"),
            _ => None,
        }
    }

    /// A copy of this scope that differs only in its clause, which is
    /// `clause`.
    pub(in crate::translate) fn in_clause(self, clause: SubqueryOrigin) -> Self {
        BindScope { clause, ..self }
    }

    /// The number of queries out from this clause in which a name can find a
    /// table or an alias. A clause `n` queries out that hides the enclosing
    /// queries allows `n` queries, and one more when its parent is a LATERAL
    /// scope. It is [usize::MAX] when no clause hides them.
    fn queries_named(&self) -> usize {
        std::iter::successors(Some(self), |scope| scope.parent)
            .enumerate()
            .filter(|(_, scope)| scope.hides_enclosing_queries)
            .map(|(n, scope)| n + usize::from(scope.parent.is_some_and(|p| p.lateral)))
            .min()
            .unwrap_or(usize::MAX)
    }

    /// The tables that a subquery in this clause can name from outside its own
    /// FROM clause: the joined tables of `tables`, except the hidden ones, at
    /// scope depth 0, and the outer tables of `tables` that this clause can
    /// name, one level deeper.
    pub(in crate::translate) fn flatten(
        &self,
        tables: &TableReferences,
    ) -> Result<crate::alloc::Vec<OuterQueryReference>> {
        let joined = tables
            .joined_tables()
            .iter()
            .filter(|t| !self.hidden_tables.contains(&t.internal_id))
            .map(|t| OuterQueryReference {
                table: t.table.clone(),
                namespace: t.namespace,
                identifier: t.identifier.clone(),
                has_alias: t.has_alias,
                internal_id: t.internal_id,
                join_info: t.join_info.clone(),
                col_used_mask: ColumnUsedMask::default(),
                rowid_referenced: false,
                outer_join_may_null_extend: tables.outer_join_may_null_extend(t.internal_id),
                scope_depth: 0,
                permissions: t.permissions.clone(),
            });
        let queries_named = self.queries_named();
        let outer = tables
            .outer_query_refs()
            .iter()
            .filter(|t| t.scope_depth < queries_named)
            .map(|t| OuterQueryReference {
                col_used_mask: ColumnUsedMask::default(),
                rowid_referenced: false,
                scope_depth: t.scope_depth + 1,
                ..t.clone()
            });
        Ok(joined.chain(outer).try_collect()?)
    }
}

/// The result of resolving the `<id>` half of a qualified `<tbl>.<id>`
/// reference against a single candidate table whose identifier already
/// matches `<tbl>`.
#[derive(Debug, Clone, Copy)]
enum QualifiedMatch {
    /// `<id>` named a real column on the candidate table.
    Column {
        col_idx: usize,
        is_rowid_alias: bool,
    },
    /// `<id>` named the rowid (`rowid`/`oid`/`_rowid_`) of a btree.
    /// There is no column index — the result must become an
    /// `Expr::RowId`, not an `Expr::Column`.
    RowId,
}

/// Resolve `<id>` against a single table reference.
///
/// The caller is responsible for:
///   * filtering candidate refs down to those whose identifier matches `<tbl>`,
///   * detecting ambiguity across multiple candidate refs,
///   * applying any scope-specific USING/NATURAL dedup rules.
///
/// Returns:
///   * `Ok(Some(Column { .. }))` — `<id>` is a real column on `table`.
///   * `Ok(Some(RowId))` — `<id>` is a rowid alias on a rowid btree.
///   * `Ok(None)` — `<id>` is not present on this ref.
///   * `Err(_)` — `<id>` is a rowid alias but the btree has no rowid
///     (definitively invalid; reported as "no such column: <id>" per SQLite).
fn resolve_qualified_on_ref(
    dialect: &dyn crate::Dialect,
    table: &Table,
    internal_id: TableInternalId,
    normalized_id: &str,
) -> Result<Option<QualifiedMatch>> {
    if let Some(col_idx) = table
        .columns()
        .iter()
        .position(|c| crate::schema::ident::same(table.ident_rules(), &c.name, normalized_id))
    {
        let col = table.columns().get(col_idx).unwrap();
        return Ok(Some(QualifiedMatch::Column {
            col_idx,
            is_rowid_alias: col.is_rowid_alias(),
        }));
    }

    match table {
        Table::BTree(btree) => {
            if parse_row_id(dialect, normalized_id, internal_id, || false)?.is_some() {
                if !btree.has_rowid {
                    crate::bail_error!(UndefinedColumn, "no such column: {}", normalized_id);
                }
                return Ok(Some(QualifiedMatch::RowId));
            }
        }
        Table::Virtual(_) => {
            if parse_row_id(dialect, normalized_id, internal_id, || false)?.is_some() {
                return Ok(Some(QualifiedMatch::RowId));
            }
        }
        _ => {}
    }

    Ok(None)
}

/// The result of one qualified-name search in one table reference.
#[derive(Clone, Copy)]
enum QualifiedTableMatch {
    /// The qualifier does not name this table reference.
    NoTable,
    /// The qualifier names this table reference, but its column does not exist.
    NoColumn,
    /// The qualifier and column both match this table reference.
    Found(QualifiedMatch),
    /// More than one column in this table reference matches the name.
    Ambiguous,
}

/// The result of searching the current scope and its parent scopes.
#[derive(Clone, Copy)]
enum QualifiedNameMatch {
    /// No visible query scope contains the requested table.
    NoTable,
    /// A visible table exists, but its column does not exist.
    NoColumn,
    /// One visible column matches the requested name.
    Found(TableInternalId, QualifiedMatch),
    /// More than one visible column matches the requested name.
    Ambiguous,
}

/// Rewrite ast::Expr in place, binding Column references/rewriting Expr::Id -> Expr::Column
/// using the provided TableReferences and `scope`, and replacing anonymous parameters with
/// internal named ones. Without tables, any name is an error.
pub fn bind_and_rewrite_expr(
    top_level_expr: &mut ast::Expr,
    referenced_tables: Option<&mut TableReferences>,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
) -> Result<()> {
    bind_names(top_level_expr, referenced_tables, scope, resolver, None)
}

/// Like [bind_and_rewrite_expr], and also binds each subquery expression and
/// adds the subquery to `scope.subqueries`.
pub(in crate::translate) fn bind_names_and_subqueries(
    top_level_expr: &mut ast::Expr,
    referenced_tables: Option<&mut TableReferences>,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
    binder: &mut BindContext<'_>,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    bind_names(
        top_level_expr,
        referenced_tables,
        scope,
        resolver,
        Some((binder, connection)),
    )
}

/// Binds every window of a query with a typer, and puts each window call in its window. Returns
/// the windows without their calls, also those that no call uses. Same job
/// as PostgreSQL's transformWindowDefinitions, and at the same time: after all other clauses. So
/// in `SELECT count(*) OVER (ORDER BY concat($1, 'x')) FROM t WHERE a > $1` the WHERE clause gives
/// `$1` its type. A bad name is an error also in a window that no call uses: `SELECT a FROM t
/// WINDOW w AS (ORDER BY nosuch)`.
///
/// FIXME(pg-window): PostgreSQL also computes the keys of a window that no call uses. `WINDOW w AS
/// (ORDER BY 1 / (a - 1))` can fail there with a division by zero. Here it never does.
#[inline(never)]
pub(in crate::translate) fn bind_window_definitions(
    tables: &mut TableReferences,
    query: &QueryBindContext,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
    binder: &mut BindContext<'_>,
    connection: &Arc<crate::Connection>,
) -> Result<Vec<Window>> {
    let TypedWindows { definitions, calls } = query.typed_windows.take();
    if definitions.is_empty() {
        return Ok(vec![]);
    }
    let mut binding = NameBinding::new(
        Some(tables),
        Some((binder, connection)),
        scope.inlined_functions,
    );
    let scope = window_definition_scope(scope);
    let mut named: Vec<NamedWindowDef> = Vec::new();
    let mut windows: Vec<Window> = Vec::with_capacity(definitions.len());
    for definition in definitions {
        let window = bind_window_definition(
            &mut binding,
            &definition,
            &named,
            query,
            &scope,
            resolver,
            resolver.typing.typer(),
        )?;
        if let Some(name) = definition.name {
            named.push(NamedWindowDef {
                name,
                user_frame_clause: definition.window.frame_clause,
                bound: Some(NamedWindowBound {
                    partition_by: window.partition_by.clone(),
                    order_by: window.order_by.clone(),
                }),
                names_bound: true,
            });
        }
        windows.push(window);
    }
    for call in calls {
        let window = windows[call.definition].clone();
        add_window_call(call, window, query, resolver)?;
    }
    Ok(windows)
}

/// Binds an expression of `table`'s schema, as SQLite's
/// sqlite3ResolveSelfReference: a CHECK constraint, the WHERE clause of a
/// partial index, an index expression, a generated column or a row security
/// policy. The expression sees only `table`, by its own name and with no
/// alias, whatever the statement around it has in scope. Its columns are bound
/// to `internal_id`: the table of the statement that evaluates the expression,
/// or [TableInternalId::SELF_TABLE] when a schema statement only checks it.
pub(crate) fn bind_self_reference(
    expr: &mut ast::Expr,
    table: &Table,
    internal_id: TableInternalId,
    namespace: NamespaceRef,
    kind: SelfReference,
    resolver: &Resolver<'_>,
) -> Result<()> {
    assert_ne!(
        kind,
        SelfReference::GeneratedColumn,
        "bind_generated_column binds a generated column"
    );
    let completion = finish_mode_of(kind);
    let (_, analyzed) = analyze_self_reference(
        expr,
        table,
        internal_id,
        namespace,
        self_reference_scope(kind, completion, false),
        resolver,
    )?;
    simplify(expr, analyzed, resolver)
}

/// Binds a generated column's expression as [bind_self_reference] does, then casts it to the
/// column's type with the typer. Example: `b int GENERATED ALWAYS AS (a * 1.5) STORED` stores 2
/// for `a = 1`.
pub(crate) fn bind_generated_column(
    expr: &mut ast::Expr,
    table: &Table,
    column: usize,
    internal_id: TableInternalId,
    namespace: NamespaceRef,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let analyzed =
        analyze_generated_column(expr, table, column, internal_id, namespace, false, resolver)?;
    simplify(expr, analyzed, resolver)
}

/// [bind_generated_column] for a generated column of the stored schema.
pub(crate) fn bind_stored_generated_column(
    expr: &mut ast::Expr,
    table: &Table,
    column: usize,
    namespace: NamespaceRef,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let internal_id = TableInternalId::SELF_TABLE;
    let analyzed =
        analyze_generated_column(expr, table, column, internal_id, namespace, true, resolver)?;
    simplify(expr, analyzed, resolver)
}

/// Stage 1 of [bind_generated_column].
fn analyze_generated_column(
    expr: &mut ast::Expr,
    table: &Table,
    column: usize,
    internal_id: TableInternalId,
    namespace: NamespaceRef,
    stored_schema: bool,
    resolver: &Resolver<'_>,
) -> Result<Analyzed> {
    let kind = SelfReference::GeneratedColumn;
    let scope = self_reference_scope(kind, finish_mode_of(kind), stored_schema);
    let (tables, analyzed) =
        analyze_self_reference(expr, table, internal_id, namespace, scope, resolver)?;
    assign_generated_column(expr, table, column, &tables, resolver)?;
    Ok(analyzed)
}

/// Binds an expression of `table`'s stored schema to [TableInternalId::SELF_TABLE]. As in SQLite,
/// an unknown function is not an error, because this connection may lack a function.
pub(crate) fn bind_stored_self_reference(
    expr: &mut ast::Expr,
    table: &Table,
    namespace: NamespaceRef,
    kind: SelfReference,
    resolver: &Resolver<'_>,
) -> Result<()> {
    assert_ne!(
        kind,
        SelfReference::GeneratedColumn,
        "bind_stored_generated_column binds a generated column"
    );
    let (_, analyzed) = analyze_self_reference(
        expr,
        table,
        TableInternalId::SELF_TABLE,
        namespace,
        self_reference_scope(kind, finish_mode_of(kind), true),
        resolver,
    )?;
    simplify(expr, analyzed, resolver)
}

/// Binds the `value` of a `(SELECT value)` in a row security policy as a one-column query.
/// Returns its type, or None for SQLite.
pub(crate) fn bind_policy_subquery_value(
    value: &mut ast::Expr,
    table: &Table,
    internal_id: TableInternalId,
    namespace: NamespaceRef,
    resolver: &Resolver<'_>,
) -> Result<Option<ast::ValueType>> {
    let (ty, analyzed) =
        analyze_policy_subquery_value(value, table, internal_id, namespace, false, resolver)?;
    simplify(value, analyzed, resolver)?;
    Ok(ty)
}

/// Stage 1 of [bind_policy_subquery_value].
fn analyze_policy_subquery_value(
    value: &mut ast::Expr,
    table: &Table,
    internal_id: TableInternalId,
    namespace: NamespaceRef,
    stored_schema: bool,
    resolver: &Resolver<'_>,
) -> Result<(Option<ast::ValueType>, Analyzed)> {
    let kind = SelfReference::RowSecurityPolicy;
    let scope = self_reference_scope(kind, FinishMode::ByCaller, stored_schema);
    let (tables, analyzed) =
        analyze_self_reference(value, table, internal_id, namespace, scope, resolver)?;
    resolver.typing.finish_result_exprs(
        &mut [&mut *value],
        crate::dialect::ResultListUse::Query,
        &tables,
    )?;
    Ok((resolver.typing.value_type(value, Some(&tables)), analyzed))
}

/// Where the DEFAULT that [bind_column_default] binds comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DefaultBind {
    /// The statement that creates the column, as `CREATE TABLE t (a int DEFAULT 1)`.
    Definition,
    /// The DEFAULT comes from the stored schema: the column's, its type's, or NULL without one.
    Stored,
}

/// Binds a column DEFAULT and casts it to the column's type. A DEFAULT reads no column, so the
/// rules of [SelfReference] do not apply. Example: `DEFAULT now()` is allowed, but `now()` in a
/// generated column is not.
pub(crate) fn bind_column_default(
    expr: &mut ast::Expr,
    bind: DefaultBind,
    column: &Column,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let analyzed = analyze_column_default(expr, bind, column, resolver)?;
    simplify(expr, analyzed, resolver)
}

/// Stage 1 of [bind_column_default].
fn analyze_column_default(
    expr: &mut ast::Expr,
    bind: DefaultBind,
    column: &Column,
    resolver: &Resolver<'_>,
) -> Result<Analyzed> {
    if !resolver.facts().schema.binds_names_at_create {
        resolver.typing.assert_no_typer(
            "a typed dialect binds a column DEFAULT to convert it to the column's type",
        );
        return Ok(Analyzed::default());
    }
    let scope = BindScope {
        stored_schema: bind == DefaultBind::Stored,
        column_default: bind == DefaultBind::Definition,
        completion: FinishMode::ByCaller,
        ..BindScope::default()
    };
    let mut no_tables = TableReferences::new(vec![], vec![]);
    let analyzed = analyze_names(expr, Some(&mut no_tables), &scope, resolver, None)?;
    // PostgreSQL casts a DEFAULT to the column's type at CREATE: `a int DEFAULT 'x'` fails.
    resolver.typing.assign_to_column(
        expr,
        column,
        crate::dialect::AssignKind::Default,
        Some(&no_tables),
    )?;
    Ok(analyzed)
}

/// Binds and types a domain's CHECK as a table CHECK with no table, and casts it to boolean.
/// Example: `CREATE DOMAIN posint AS int CHECK (VALUE > 0)`.
pub(crate) fn bind_domain_check(
    check: &mut Expr,
    stored_schema: bool,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let analyzed = analyze_domain_check(check, stored_schema, resolver)?;
    simplify(check, analyzed, resolver)
}

/// Stage 1 of [bind_domain_check].
fn analyze_domain_check(
    check: &mut Expr,
    stored_schema: bool,
    resolver: &Resolver<'_>,
) -> Result<Analyzed> {
    resolver.typing.typer();
    let scope = BindScope {
        self_reference: Some(SelfReference::Check),
        stored_schema,
        completion: FinishMode::Place(crate::dialect::ExprClauseKind::Condition {
            clause: "CHECK",
        }),
        ..BindScope::default()
    };
    let mut no_tables = TableReferences::new(vec![], vec![]);
    analyze_names(check, Some(&mut no_tables), &scope, resolver, None)
}

/// A stored expression that [analyze_stored_expression] binds.
#[derive(Clone, Copy)]
pub enum AnalyzedExpression<'a> {
    Check(&'a Table),
    Default(&'a Column),
    /// The generated column at this position.
    Generated(&'a Table, usize),
    DomainCheck,
    /// An index expression key.
    IndexKey(&'a Table),
    /// A partial index predicate.
    IndexPredicate(&'a Table),
    /// A row security policy condition. The caller first replaces each subquery with a
    /// typed value, because this bind plans no subquery.
    Policy(&'a Table),
    /// A `(SELECT value)` without FROM in a policy condition ([bind_policy_subquery_value]).
    PolicySubqueryValue(&'a Table),
    /// The WHEN condition of a trigger on the table, which the catalog of a typed dialect stores
    /// ([crate::dialect::TriggerCondition::Analyzed]). It reads the rows `old` and `new` of the
    /// table ([TableInternalId::OLD_ROW] and [TableInternalId::NEW_ROW]).
    TriggerWhen(&'a Table),
}

/// Binds and types a stored expression, and keeps each SQL function call as an
/// [ast::Typed::InlinableCall], which a printer reads. A catalog reads this tree to find what
/// the expression uses. Stage 2 ([simplify]) makes the expression that core runs.
/// Example: pg_depend says that `true OR b = 1` uses `b`, and stage 2 removes `b = 1`.
pub(crate) fn analyze_stored_expression(
    expr: &mut Expr,
    what: AnalyzedExpression<'_>,
    namespace: NamespaceRef,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let id = TableInternalId::SELF_TABLE;
    let self_reference = |expr: &mut Expr, table: &Table, kind: SelfReference| {
        let scope = self_reference_scope(kind, finish_mode_of(kind), true);
        analyze_self_reference(expr, table, id, namespace, scope, resolver)
            .map(|(_, analyzed)| analyzed)
    };
    // The call count is for stage 2, which the caller does not run.
    let Analyzed { inlinable_calls: _ } = match what {
        AnalyzedExpression::Check(table) => self_reference(expr, table, SelfReference::Check)?,
        AnalyzedExpression::Generated(table, column) => {
            analyze_generated_column(expr, table, column, id, namespace, true, resolver)?
        }
        AnalyzedExpression::Default(column) => {
            analyze_column_default(expr, DefaultBind::Stored, column, resolver)?
        }
        AnalyzedExpression::Policy(table) => {
            self_reference(expr, table, SelfReference::RowSecurityPolicy)?
        }
        AnalyzedExpression::PolicySubqueryValue(table) => {
            analyze_policy_subquery_value(expr, table, id, namespace, true, resolver)?.1
        }
        AnalyzedExpression::DomainCheck => analyze_domain_check(expr, true, resolver)?,
        AnalyzedExpression::TriggerWhen(table) => {
            let row = |name: &str, id| {
                table_reference(table, CompactString::from(name), true, id, namespace)
            };
            let mut rows = TableReferences::new(
                vec![
                    row("old", TableInternalId::OLD_ROW),
                    row("new", TableInternalId::NEW_ROW),
                ],
                vec![],
            );
            analyze_names(expr, Some(&mut rows), &trigger_when_scope(), resolver, None)?
        }
        AnalyzedExpression::IndexKey(table) => {
            self_reference(expr, table, SelfReference::IndexExpression)?
        }
        AnalyzedExpression::IndexPredicate(table) => {
            self_reference(expr, table, SelfReference::PartialIndexWhere)?
        }
    };
    Ok(())
}

/// Binds and types a SQL function's body at CREATE FUNCTION and casts it to the result type, only
/// to report errors. The dialect stores the body as text. Example: `CREATE FUNCTION f() RETURNS
/// int LANGUAGE sql AS 'SELECT 1 + true'` fails.
pub(crate) fn check_typed_sql_function_body(
    body: &Expr,
    types: &ast::FunctionTypes,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let typing = resolver.typing.typer();
    let mut body = body.clone();
    type_parameters(&mut body, &types.parameters)?;
    let scope = BindScope {
        completion: FinishMode::ByCaller,
        ..BindScope::default()
    };
    let mut no_tables = TableReferences::new(vec![], vec![]);
    let mut binding = NameBinding::new(Some(&mut no_tables), None, &[]);
    binding.checks_function_body = true;
    bind_and_type(&mut binding, &mut body, &scope, resolver, typing)?;
    typing.coerce_sql_body_to_result(
        &mut body,
        ast::ValueType {
            ty: types.result,
            collation: ast::CollationId::NONE,
        },
        Some(&no_tables),
    )
}

/// A copy of a schema expression with its [TableInternalId::SELF_TABLE] columns bound to
/// `internal_id`, the table that the statement evaluates it on.
pub(crate) fn bound_to_table(expr: &ast::Expr, internal_id: TableInternalId) -> ast::Expr {
    let mut expr = expr.clone();
    walk_expr_mut(&mut expr, &mut |e: &mut Expr| -> Result<WalkControl> {
        if let Expr::Column { table, .. } | Expr::RowId { table, .. } = e {
            if table.is_self_table() {
                *table = internal_id;
            }
        }
        Ok(WalkControl::Continue)
    })
    .expect("the closure does not fail");
    expr
}

/// Turns a tree that a catalog saved into the expression that core runs.
///
/// `expr` is the saved tree of the expression `what`. The names and the types in it are
/// already worked out, so this function does not work them out again. It does the two
/// steps that are left:
///
/// 1. A call of an SQL function is saved as the call only, without the body of the
///    function. This step puts the body back ([ast::Typed::InlinableCall]). It takes the
///    body that the function has now.
/// 2. It makes the expression simpler ([simplify]), as it does for a normal statement.
///
/// PostgreSQL does the same. It saves the tree of a CHECK in `pg_constraint.conbin`, and
/// it finishes the tree when a statement uses the table.
pub(crate) fn finish_stored_analysis(
    expr: &mut Expr,
    what: AnalyzedExpression<'_>,
    namespace: NamespaceRef,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let stored_scope = |kind: SelfReference| self_reference_scope(kind, finish_mode_of(kind), true);
    let (table, scope) = match what {
        AnalyzedExpression::Check(table) => (Some(table), stored_scope(SelfReference::Check)),
        AnalyzedExpression::Generated(table, _) => {
            (Some(table), stored_scope(SelfReference::GeneratedColumn))
        }
        AnalyzedExpression::IndexKey(table) => {
            (Some(table), stored_scope(SelfReference::IndexExpression))
        }
        AnalyzedExpression::IndexPredicate(table) => {
            (Some(table), stored_scope(SelfReference::PartialIndexWhere))
        }
        AnalyzedExpression::Default(_) => (
            None,
            BindScope {
                stored_schema: true,
                completion: FinishMode::ByCaller,
                ..BindScope::default()
            },
        ),
        AnalyzedExpression::DomainCheck
        | AnalyzedExpression::Policy(_)
        | AnalyzedExpression::PolicySubqueryValue(_) => {
            unreachable!("no catalog stores the typed tree of an expression of this kind")
        }
        AnalyzedExpression::TriggerWhen(_) => {
            unreachable!("finish_trigger_when finishes the condition of a trigger")
        }
    };
    let mut tables = match table {
        Some(table) => {
            self_table_references(table, TableInternalId::SELF_TABLE, namespace, resolver)
        }
        None => TableReferences::new(vec![], vec![]),
    };
    finish_in_scope(expr, &mut tables, &scope, resolver)
}

/// Does the two steps of [finish_stored_analysis] for the saved WHEN condition of a trigger. The
/// caller first replaces each column of the OLD and NEW rows with its value.
pub(crate) fn finish_trigger_when(expr: &mut Expr, resolver: &Resolver<'_>) -> Result<()> {
    let mut no_tables = TableReferences::new(vec![], vec![]);
    finish_in_scope(expr, &mut no_tables, &trigger_when_scope(), resolver)
}

/// Does the two steps of [finish_stored_analysis] for an expression that reads `tables`.
fn finish_in_scope(
    expr: &mut Expr,
    tables: &mut TableReferences,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let mut binding = NameBinding {
        tables: Some(tables),
        subquery_context: None,
        error: None,
        inlinable_calls: 0,
        inlined_functions: Vec::new(),
        inlined_arguments: Vec::new(),
        inlined_depth: 0,
        inlined_expressions: 0,
        checks_function_body: false,
    };
    let typing = resolver.typing.typer();
    wrap_calls_of_stored_analysis(&mut binding, expr, scope, resolver, typing)?;
    let analyzed = Analyzed {
        inlinable_calls: binding.inlinable_calls,
    };
    if analyzed.inlinable_calls > 0 {
        // The saved tree already has its collations. The function bodies from step 1 are
        // new, so they have none. This call gives the bodies their collations.
        let place = crate::dialect::ExprClauseKind::Stored;
        typing.finish_expr(expr, place, binding.tables.as_deref())?;
    }
    simplify(expr, analyzed, resolver)
}

/// Puts the body back into each call of an SQL function in `expr`
/// ([ast::Typed::InlinableCall]). It does the inner calls first and then the calls around
/// them. A normal bind uses the same order ([bind_and_type]).
fn wrap_calls_of_stored_analysis(
    binding: &mut NameBinding<'_, '_, '_>,
    expr: &mut Expr,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
    typing: &StatementTypingState,
) -> Result<()> {
    for_each_child_mut(expr, &mut |child| {
        wrap_calls_of_stored_analysis(binding, child, scope, resolver, typing)
    })?;
    // The saved tree says exactly which function each call means. So it does not matter
    // in which schema the call was written.
    wrap_as_inlinable_call(binding, expr, None, true, scope, resolver, typing)
}

/// Stage 1 of binding an expression of `table`'s schema. Returns the table it is bound to.
fn analyze_self_reference(
    expr: &mut ast::Expr,
    table: &Table,
    internal_id: TableInternalId,
    namespace: NamespaceRef,
    scope: BindScope<'_>,
    resolver: &Resolver<'_>,
) -> Result<(TableReferences, Analyzed)> {
    let kind = scope
        .self_reference
        .expect("the scope of a schema expression has its kind");
    let mut tables = self_table_references(table, internal_id, namespace, resolver);
    // SQLite refuses "." in an index expression or generated column, but goes on, so that any
    // other error in the expression is the one reported.
    let place = match kind {
        SelfReference::IndexExpression => Some("index expressions"),
        SelfReference::GeneratedColumn => Some("generated columns"),
        _ => None,
    };
    let mut qualified = false;
    walk_expr(expr, &mut |e: &Expr| -> Result<WalkControl> {
        qualified |= matches!(e, Expr::Qualified(..) | Expr::DoublyQualified(..));
        Ok(WalkControl::Continue)
    })?;
    let analyzed = analyze_names(expr, Some(&mut tables), &scope, resolver, None)?;
    if let Some(place) = place.filter(|_| qualified) {
        resolver
            .catalog
            .dialect
            .checks()
            .check_qualified_name_in_schema_expression(place)?;
    }
    // PostgreSQL checks a generated column right after it binds it. CREATE INDEX checks index
    // expressions only after it binds all of them. PostgreSQL makes the check on a planned copy
    // of the expression (contain_mutable_functions_after_planning), and `expr` is still the
    // expression as written.
    // Example: `true OR random() > 0.5` is immutable, because the planner removes the call.
    if matches!(kind, SelfReference::GeneratedColumn) {
        let inlinable_calls = analyzed.inlinable_calls;
        resolver
            .catalog
            .dialect
            .checks()
            .check_schema_expression_is_immutable(kind, &|| {
                let mut planned = expr.clone();
                simplify(&mut planned, Analyzed { inlinable_calls }, resolver)?;
                expr_is_nondeterministic(&planned, resolver)
            })?;
    }
    Ok((tables, analyzed))
}

/// The tables that an expression of `table` can read. It is only `table` itself, with
/// the id `internal_id`.
fn self_table_references(
    table: &Table,
    internal_id: TableInternalId,
    namespace: NamespaceRef,
    resolver: &Resolver<'_>,
) -> TableReferences {
    let name = resolver.schema().ident_rules().key(table.name()).into();
    TableReferences::new(
        vec![table_reference(table, name, false, internal_id, namespace)],
        vec![],
    )
}

/// `table` with the name `identifier` and the id `internal_id`, for an expression that no query
/// has. `has_alias` says that `identifier` is not the name of the table.
fn table_reference(
    table: &Table,
    identifier: CompactString,
    has_alias: bool,
    internal_id: TableInternalId,
    namespace: NamespaceRef,
) -> crate::translate::plan::JoinedTable {
    crate::translate::plan::JoinedTable {
        op: Operation::Scan(crate::translate::plan::Scan::BTreeTable {
            iter_dir: crate::translate::plan::IterationDirection::Forwards,
            index: None,
        }),
        unmatched_right_rows_plan: None,
        table: table.clone(),
        identifier,
        has_alias,
        internal_id,
        join_info: None,
        col_used_mask: ColumnUsedMask::default(),
        column_use_counts: Vec::new(),
        expression_index_usages: Vec::new(),
        namespace,
        indexed: None,
        plan_estimate: None,
        row_filter: None,
        permissions: None,
    }
}

/// The scope of a schema expression of `kind`.
fn self_reference_scope(
    kind: SelfReference,
    completion: FinishMode,
    stored_schema: bool,
) -> BindScope<'static> {
    BindScope {
        self_reference: Some(kind),
        stored_schema,
        completion,
        ..BindScope::default()
    }
}

/// The scope of [AnalyzedExpression::TriggerWhen]. The condition is not an expression of one
/// table's schema, so it has no [SelfReference].
fn trigger_when_scope() -> BindScope<'static> {
    BindScope {
        stored_schema: true,
        completion: FinishMode::Place(crate::dialect::ExprClauseKind::Condition { clause: "WHEN" }),
        ..BindScope::default()
    }
}

/// Returns how the typer finishes a schema expression of `kind`. Example: a CHECK must be boolean.
fn finish_mode_of(kind: SelfReference) -> FinishMode {
    match kind {
        SelfReference::Check => {
            FinishMode::Place(crate::dialect::ExprClauseKind::Condition { clause: "CHECK" })
        }
        SelfReference::PartialIndexWhere => {
            FinishMode::Place(crate::dialect::ExprClauseKind::Condition { clause: "WHERE" })
        }
        SelfReference::RowSecurityPolicy => {
            FinishMode::Place(crate::dialect::ExprClauseKind::Condition { clause: "POLICY" })
        }
        SelfReference::IndexExpression => {
            FinishMode::Place(crate::dialect::ExprClauseKind::IndexKey)
        }
        // [bind_generated_column] converts it to the column's type.
        SelfReference::GeneratedColumn => FinishMode::ByCaller,
    }
}

/// Casts a bound generated column expression to the column's type. Does nothing for SQLite.
fn assign_generated_column(
    expr: &mut ast::Expr,
    table: &Table,
    column: usize,
    tables: &TableReferences,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let column = &table.columns()[column];
    resolver.typing.assign_to_column(
        expr,
        column,
        crate::dialect::AssignKind::Generated,
        Some(tables),
    )
}

/// Binds `top_level_expr` in two stages, as PostgreSQL does: name binding and typing
/// ([analyze_names]), then the simplification of its planner ([simplify]).
fn bind_names(
    top_level_expr: &mut ast::Expr,
    referenced_tables: Option<&mut TableReferences>,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
    subquery_context: Option<(&mut BindContext<'_>, &Arc<crate::Connection>)>,
) -> Result<()> {
    let analyzed = analyze_names(
        top_level_expr,
        referenced_tables,
        scope,
        resolver,
        subquery_context,
    )?;
    simplify(top_level_expr, analyzed, resolver)
}

/// The result of stage 1 ([analyze_names]) that stage 2 ([simplify]) reads.
#[must_use]
#[derive(Default)]
struct Analyzed {
    /// The number of [ast::Typed::InlinableCall] nodes that stage 1 wrote.
    inlinable_calls: usize,
}

/// Stage 2 of a bind: makes the expression that core runs from the expression as written, as
/// PostgreSQL's planner does (eval_const_expressions). The typer removes what the planner of
/// its dialect removes, and then the body of each [ast::Typed::InlinableCall] is inlined.
/// A catalog or a printer reads the result of stage 1, so stage 2 must not run for it.
fn simplify(expr: &mut Expr, analyzed: Analyzed, resolver: &Resolver<'_>) -> Result<()> {
    // The typer simplifies before the bodies are inlined, so it does not see an argument in
    // the place of a `$n` of a body. PostgreSQL's planner computes a constant argument before
    // it inlines the body, so `m(1 / 0 = 1)` fails also when the body of `m` is `true OR $1`.
    // FIXME(pg-const-fold): constant folding of the arguments lets the typer simplify the
    // inlined body too, as PostgreSQL does. `m(1 / c = 1)` is then true when `c` is 0.
    resolver.typing.simplify(expr);
    // Walk `expr` for the calls only when stage 1 wrote one.
    if analyzed.inlinable_calls > 0 {
        inline_sql_function_bodies(expr)?;
        crate::translate::catalog::check_inlined_depth(expr)?;
    }
    Ok(())
}

/// Inlines the body of each [ast::Typed::InlinableCall] of `expr`: puts argument n in place of
/// each `$n` of the body, and the body in place of the call.
fn inline_sql_function_bodies(expr: &mut Expr) -> Result<()> {
    walk_expr_mut(expr, &mut |node: &mut Expr| -> Result<WalkControl> {
        // A body can be an inlinable call or a parameter itself, as when `f(x)` is `SELECT g(x)`
        // or `SELECT x`. The walk then goes into the arguments, which can hold calls too.
        while let Expr::Typed(typed) = node {
            let ast::Typed::InlinableCall { call, body } = &mut **typed else {
                break;
            };
            let mut body = std::mem::take(body);
            put_arguments_in_body(&mut body, std::mem::take(call_arguments_mut(call)))?;
            *node = body;
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(())
}

/// The arguments of the `call` of an [ast::Typed::InlinableCall].
fn call_arguments_mut(call: &mut Expr) -> &mut Vec<Expr> {
    match call {
        Expr::Typed(typed) => match &mut **typed {
            ast::Typed::Func { args, .. } | ast::Typed::Op { args, .. } => args,
            _ => unreachable!("the call of an inlinable call is a function or an operator"),
        },
        _ => unreachable!("the call of an inlinable call is a typed node"),
    }
}

/// Puts argument n in place of each `$n` of an SQL function's `body`. An argument that the body
/// reads more than once is copied.
fn put_arguments_in_body(body: &mut Expr, args: Vec<Expr>) -> Result<()> {
    let mut reads_left = vec![0usize; args.len()];
    walk_expr(body, &mut |node: &Expr| -> Result<WalkControl> {
        if let Some(position) = parameter_position(node) {
            reads_left[position] += 1;
        }
        Ok(WalkControl::Continue)
    })?;
    let mut args: Vec<Option<Expr>> = args.into_iter().map(Some).collect();
    walk_expr_mut(body, &mut |node: &mut Expr| -> Result<WalkControl> {
        let Some(position) = parameter_position(node) else {
            return Ok(WalkControl::Continue);
        };
        reads_left[position] -= 1;
        let arg = if reads_left[position] == 0 {
            args[position].take()
        } else {
            args[position].clone()
        };
        *node = arg.expect("the last read of an argument is the only one that takes it");
        // The argument can have parameters of a statement, which are not the body's.
        Ok(WalkControl::SkipChildren)
    })?;
    Ok(())
}

/// Stage 1 of a bind: binds names, and with a typer, types and finishes the expression.
/// A SQL function call becomes an [ast::Typed::InlinableCall] that holds its bound body.
#[turso_macros::trace_stack]
fn analyze_names(
    top_level_expr: &mut ast::Expr,
    referenced_tables: Option<&mut TableReferences>,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
    subquery_context: Option<(&mut BindContext<'_>, &Arc<crate::Connection>)>,
) -> Result<Analyzed> {
    let mut binding =
        NameBinding::new(referenced_tables, subquery_context, scope.inlined_functions);
    if resolver.typing.has_typer() {
        let typing = resolver.typing.typer();
        crate::turso_assert!(
            resolver.facts().names.binding_stops_at_first_error,
            "a typed dialect stops name binding at the first error"
        );
        bind_and_type(&mut binding, top_level_expr, scope, resolver, typing)?;
        let analyzed = Analyzed {
            inlinable_calls: binding.inlinable_calls,
        };
        return match scope.completion {
            FinishMode::Place(place) => {
                typing.finish_expr(top_level_expr, place, binding.tables.as_deref())
            }
            FinishMode::ByCaller => Ok(()),
            FinishMode::Unspecified => Err(crate::dialect::typer::typer_gap_error(
                "an expression of a clause that does not say its place",
            )),
        }
        .map(|()| analyzed);
    }
    bind_expr(&mut binding, top_level_expr, scope, resolver)?;
    if let Some(error) = binding.error.take() {
        return Err(error);
    }
    Ok(Analyzed::default())
}

/// Binds and types each node after its children in one walk, as PostgreSQL does, so that name
/// errors and type errors come in expression order.
fn bind_and_type(
    binding: &mut NameBinding<'_, '_, '_>,
    expr: &mut Expr,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
    typing: &StatementTypingState,
) -> Result<()> {
    let in_function_body = !scope.inlined_functions.is_empty();
    if matches!(expr, Expr::Typed(_))
        || (in_function_body && matches!(expr, Expr::Column { .. } | Expr::SubqueryResult { .. }))
    {
        // Already bound: the equality of a JOIN USING, or a call's argument that
        // [substitute_params_in_subqueries] copied into a subquery of a SQL function body.
        if in_function_body {
            copy_subqueries(
                expr,
                scope,
                binding.tables.as_deref_mut(),
                resolver,
                &mut binding.subquery_context,
            )?;
            read_columns_of_argument(binding, expr, scope)?;
        }
        return Ok(());
    }
    if matches!(
        expr,
        Expr::FunctionCall { .. } | Expr::FunctionCallStar { .. }
    ) {
        return bind_typed_call(binding, expr, scope, resolver, typing);
    }
    if is_name(expr) {
        if bind_name(binding, expr, scope, resolver)? {
            typing.type_node(expr, binding.tables.as_deref())?;
        }
        return Ok(());
    }
    let control = bind_node(binding, expr, scope, resolver)?;
    if let (WalkControl::Continue, Some(base)) = (&control, field_selection_base(expr)) {
        // `(t).a` reads one column of the row of `t`. The typer finds it in the untyped row.
        if is_name(base) {
            bind_name(binding, base, scope, resolver)?;
        }
        if !is_whole_row(base) {
            bind_and_type(binding, base, scope, resolver, typing)?;
        }
    } else if let (WalkControl::Continue, Expr::Cast { expr: arg, .. }) = (&control, &mut *expr) {
        if let Some(elements) = array_literal_elements(arg) {
            // PostgreSQL types `ARRAY[]::int4[]` with the cast's type, so the typer types the
            // array with the cast and only the elements are bound here.
            bind_array_elements(binding, elements, scope, resolver, typing)?;
        } else {
            bind_and_type(binding, arg, scope, resolver, typing)?;
        }
    } else if matches!(control, WalkControl::Continue) {
        bind_operands(binding, expr, scope, resolver, typing)?;
    }
    if let Expr::Parameter(ast::Parameter {
        kind: ast::ParameterKind::CallerColumn {
            dialect_type: None, ..
        },
        ..
    }) = expr
    {
        // FIXME(pg-typer-hooks): the parameter is a column of the row that fires a trigger or a
        // foreign key action. It must carry that column's type.
        return Err(crate::dialect::typer::typer_gap_error(
            "a column of the row of the calling statement",
        ));
    }
    // Parentheses around one expression have no type. PostgreSQL keeps no node for them.
    if let Expr::Parenthesized(exprs) = expr {
        if exprs.len() == 1 {
            let inner = exprs.pop().expect("the list has one expression");
            *expr = *inner;
            return Ok(());
        }
    }
    typing.type_node(expr, binding.tables.as_deref())?;
    // The operator is not written with a schema prefix, so `written_with_schema` is false.
    wrap_as_inlinable_call(binding, expr, None, false, scope, resolver, typing)
}

/// Binds and types the children of `parent` from left to right. The typer can convert each one
/// before the next one is typed.
fn bind_operands(
    binding: &mut NameBinding<'_, '_, '_>,
    parent: &mut Expr,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
    typing: &StatementTypingState,
) -> Result<()> {
    let mut operands = smallvec::SmallVec::<[Expr; 2]>::new();
    for_each_child_mut(parent, &mut |child| {
        operands.push(std::mem::take(child));
        Ok(())
    })?;
    for last in 0..operands.len() {
        bind_and_type(binding, &mut operands[last], scope, resolver, typing)?;
        typing.coerce_operand(parent, &mut operands[..=last], binding.tables.as_deref())?;
    }
    let mut operands = operands.into_iter();
    for_each_child_mut(parent, &mut |child| {
        *child = operands.next().expect("each child was taken out");
        Ok(())
    })
}

fn is_name(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Id(_) | Expr::Qualified(..) | Expr::DoublyQualified(..)
    )
}

/// The row of a table that the typer did not type yet: `t` in `SELECT to_json(t) FROM t`.
fn is_whole_row(expr: &Expr) -> bool {
    matches!(expr, Expr::Unresolved(node) if matches!(**node, ast::Unresolved::WholeRow(_)))
}

/// Binds the name `expr` for [bind_and_type]. Returns whether the typer must type the result.
fn bind_name(
    binding: &mut NameBinding<'_, '_, '_>,
    expr: &mut Expr,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
) -> Result<bool> {
    bind_node(binding, expr, scope, resolver)?;
    count_column_reads(expr, binding.tables.as_deref(), scope)?;
    match expr {
        Expr::Column {
            database: _database,
            table,
            column,
            is_rowid_alias: _is_rowid_alias,
        } => {
            check_column_has_type(*table, *column, binding.tables.as_deref())?;
        }
        Expr::Literal(_) => {}
        Expr::RowId { .. } if scope.self_reference.is_some() || scope.stored_schema => {
            return Err(LimboError::NotSupported(
                "the row id of a table in a stored expression is not supported".to_string(),
            ));
        }
        Expr::RowId { .. } => {}
        // FIXME(pg-typer-hooks): see typed_using_equality. The merged
        // column of a FULL or RIGHT JOIN needs a typed COALESCE.
        Expr::MergedColumn(_) => {
            return Err(crate::dialect::typer::typer_gap_error(
                "a column that JOIN USING merges from several tables",
            ));
        }
        // A result column alias, already replaced with a copy of the column's typed value:
        // `SELECT m IS NULL AS g FROM t ORDER BY g`.
        other if is_typed_node(other) => return Ok(false),
        // The row of a table: `t` in `SELECT to_json(t) FROM t`. Its fields are bound
        // columns, and the typer types the row below.
        other if is_whole_row(other) => {}
        other => {
            let node: &'static str = (&*other).into();
            return Err(crate::dialect::typer::typer_gap_error(&format!(
                "a name that stands for a {node} node"
            )));
        }
    }
    Ok(true)
}

/// The `base` of the field selection `(base).field`.
fn field_selection_base(expr: &mut Expr) -> Option<&mut Expr> {
    match expr {
        Expr::Unresolved(node) => match &mut **node {
            ast::Unresolved::FieldSelect { base, .. } => Some(base),
            _ => None,
        },
        _ => None,
    }
}

/// Replaces a call of a SQL function, or of an operator that one implements, with an
/// [ast::Typed::InlinableCall] that holds the typed body. Example: for `f(x)` defined as
/// `SELECT x + 1`, `f(a)` becomes `a + 1`. A call that core cannot inline fails with 0A000.
/// FIXME(pg-fmgr-sql): PostgreSQL does not inline when an argument that the body reads twice has a
/// subquery or is costly. Inlining gives the same value unless the argument is volatile.
fn wrap_as_inlinable_call(
    binding: &mut NameBinding<'_, '_, '_>,
    expr: &mut Expr,
    written_name: Option<&str>,
    written_with_schema: bool,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
    typing: &StatementTypingState,
) -> Result<()> {
    let Expr::Typed(typed) = &*expr else {
        return Ok(());
    };
    let typer = resolver.catalog.typer();
    let called = match &**typed {
        ast::Typed::Func { function, args, .. } | ast::Typed::Op { function, args, .. } => {
            Some((*function, args))
        }
        _ => None,
    };
    let sql_call = match called {
        Some((function, args)) => typer
            .sql_function_body(function)?
            .map(|sql| (function, args, sql)),
        None => None,
    };
    let Some((function, args, sql)) = sql_call else {
        if let Some((function, _)) = called {
            refuse_call_that_a_stored_definition_cannot_keep(
                &CallInDefinition {
                    function,
                    name: written_name,
                    inlines_body: false,
                    written_with_schema,
                },
                binding,
                scope,
                resolver,
                typing,
            )?;
        }
        if typer.node_properties(typed).volatility == crate::dialect::FunctionVolatility::Volatile {
            typing.count_volatile_call();
        }
        return Ok(());
    };
    let not_inlined = |why: &str| {
        // FIXME(pg-fmgr-sql): PostgreSQL runs a call that it does not inline with its SQL function
        // executor. Core has none.
        LimboError::NotSupported(format!(
            "a call of the SQL function {} {why} is not supported",
            sql.name
        ))
    };
    if binding.inlined_functions.contains(&function) {
        return Err(not_inlined("that calls itself"));
    }
    refuse_call_that_a_stored_definition_cannot_keep(
        &CallInDefinition {
            function,
            name: Some(&sql.name),
            inlines_body: true,
            written_with_schema,
        },
        binding,
        scope,
        resolver,
        typing,
    )?;
    let call_type = typing.value_type(expr, binding.tables.as_deref());
    let info = typer.function_info(function);
    // Each body parameter becomes a Param of its argument's type. When the typer assigns
    // collations before stage 2, it gives each Param the call's input collation, as PostgreSQL
    // does.
    let parameters: Vec<ast::DialectType> = args
        .iter()
        .map(|arg| ast::DialectType::plain(typing.value_type(arg, binding.tables.as_deref()).ty.id))
        .collect();
    let mut body = sql.body;
    // Core plans a subquery when it binds it, so the arguments must be in the body's subqueries
    // before the bind.
    let mut subquery_reads = vec![0usize; args.len()];
    let mut subquery_args = args.clone();
    if expr_contains_subquery(&body) {
        for arg in &mut subquery_args {
            put_arguments_of_callers(
                arg,
                &binding.inlined_arguments,
                &mut binding.inlined_expressions,
                &sql.name,
            )?;
        }
    }
    let has_subquery =
        substitute_params_in_subqueries(&mut body, &subquery_args, &mut subquery_reads)?;
    if has_subquery
        && (binding.subquery_context.is_none()
            || scope.query.is_none()
            || scope.self_reference.is_some()
            || scope.column_default)
    {
        // Workaround for the missing SQL function executor: core plans a subquery only in a
        // query, not in a stored expression such as a CHECK or a DEFAULT.
        // FIXME(pg-fmgr-sql): an SQL function executor replaces this.
        return Err(not_inlined(
            "whose body has a subquery, in an expression that cannot have a subquery,",
        ));
    }
    for (arg, reads) in subquery_args.iter().zip(&subquery_reads) {
        if *reads > 0 {
            check_argument_of_subquery(arg, &sql.name, scope, resolver)?;
        }
    }
    type_parameters(&mut body, &parameters)?;
    // Core compiles an expression recursively, so the inlined bodies must not nest deeper than
    // MAX_INLINE_DEPTH.
    let depth = binding.inlined_depth;
    if crate::translate::catalog::is_deeper_than(
        &body,
        crate::translate::catalog::MAX_INLINE_DEPTH.saturating_sub(depth),
    )? {
        return Err(LimboError::NotSupported(format!(
            "an expression that is nested more than {} levels deep after the calls of SQL \
             functions in it are inlined is not supported",
            crate::translate::catalog::MAX_INLINE_DEPTH
        )));
    }
    let mut body_depth = 0;
    while crate::translate::catalog::is_deeper_than(&body, body_depth + 1)? {
        body_depth += 1;
    }
    binding.inlined_functions.push(function);
    binding.inlined_arguments.push(args.clone());
    binding.inlined_depth += body_depth;
    let calls_before = binding.inlinable_calls;
    let inlined_functions = binding.inlined_functions.clone();
    let body_scope = BindScope {
        inlined_functions: &inlined_functions,
        ..*scope
    };
    let bound = resolver.catalog.as_caller_of_function_body(|| {
        typing.in_sql_body(function, || {
            bind_and_type(binding, &mut body, &body_scope, resolver, typing)
        })
    });
    binding.inlined_depth = depth;
    binding.inlined_functions.pop();
    binding.inlined_arguments.pop();
    bound?;
    // Run stage 2 on the body, so that the checks below see what core computes. The typer
    // keeps an arm of AND or OR that reads a `$n`, see [simplify].
    resolver.typing.simplify(&mut body);
    if binding.inlinable_calls > calls_before {
        inline_sql_function_bodies(&mut body)?;
    }
    typing.coerce_sql_body_to_result(&mut body, call_type, binding.tables.as_deref())?;
    if info.strict {
        typing.make_sql_body_strict(&mut body, &parameters, binding.tables.as_deref())?;
    }
    // PostgreSQL does not inline a body that is more volatile than the function, and core cannot
    // run it otherwise. Example: an IMMUTABLE function whose body calls random().
    let body_too_volatile = match info.volatility {
        crate::dialect::FunctionVolatility::Immutable => expr_is_nondeterministic(&body, resolver)?,
        crate::dialect::FunctionVolatility::Stable => expr_is_volatile(&body, resolver)?,
        crate::dialect::FunctionVolatility::Volatile => false,
    };
    if body_too_volatile {
        return Err(not_inlined("whose body is more volatile than the function"));
    }
    let mut uses = vec![0usize; args.len()];
    let mut has_collate = false;
    walk_expr(&body, &mut |node: &Expr| -> Result<WalkControl> {
        if let Expr::Typed(typed) = node {
            match &**typed {
                ast::Typed::Param { parameter, .. } => {
                    uses[parameter.index.get() as usize - 1] += 1
                }
                ast::Typed::Collate { .. } => has_collate = true,
                _ => {}
            }
        }
        Ok(WalkControl::Continue)
    })?;
    if has_collate {
        // FIXME(pg-collation): PostgreSQL gives the inlined body the call's collation, which a
        // COLLATE in the body can differ from. Here collations are assigned only after inlining.
        return Err(not_inlined("whose body has a COLLATE clause"));
    }
    for (arg, uses) in args.iter().zip(&uses) {
        if *uses > 1 && argument_is_volatile(arg, resolver)? {
            return Err(not_inlined("that reads a volatile argument more than once"));
        }
    }
    // The body keeps each `$n`, and stage 2 puts the arguments in. So the node holds each
    // argument one time, also when the argument is a call itself. The count is what stage 2
    // makes of the call: the body with a copy of an argument for each `$n`, and the copies of
    // the arguments in the body's subqueries.
    let argument_sizes = args.iter().map(inlined_size).collect::<Result<Vec<_>>>()?;
    let mut nodes = inlined_body_size(&body, &argument_sizes)?;
    for (arg, reads) in subquery_args.iter().zip(&subquery_reads) {
        nodes = nodes.saturating_add(inlined_size(arg)?.saturating_mul(*reads));
    }
    crate::translate::catalog::count_added_expressions(
        &mut binding.inlined_expressions,
        nodes,
        &sql.name,
    )?;
    binding.inlinable_calls += 1;
    let call = std::mem::take(expr);
    *expr = Expr::Typed(Box::new(ast::Typed::InlinableCall { call, body }));
    Ok(())
}

/// Fails with 0A000 for a call that the text of a new stored CHECK, DEFAULT or index cannot keep:
/// a function that the dialect gives a schema, written without one, in a text that is not
/// qualified when it is stored.
fn refuse_call_that_a_stored_definition_cannot_keep(
    call: &CallInDefinition<'_>,
    binding: &NameBinding<'_, '_, '_>,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
    typing: &StatementTypingState,
) -> Result<()> {
    let CallInDefinition {
        function,
        name,
        inlines_body,
        written_with_schema,
    } = *call;
    let typer = resolver.catalog.typer();
    let call_target = crate::dialect::CallTarget::Function(function);
    let stored_definition = scope
        .self_reference
        .and_then(SelfReference::schema_expr_kind)
        .or_else(|| {
            scope
                .column_default
                .then_some(ast::SchemaExprKind::ColumnDefault)
        })
        .filter(|_| !scope.stored_schema && !written_with_schema)
        .filter(|_| typer.call_schema_qualifier(call_target).is_some())
        // Allowed: the stored CHECK, DEFAULT or index text gets the function's schema.
        .filter(|kind| {
            !(typing.keeps_written_calls()
                && binding.inlined_functions.is_empty()
                && (matches!(
                    kind,
                    ast::SchemaExprKind::Check
                        | ast::SchemaExprKind::ColumnDefault
                        | ast::SchemaExprKind::IndexExpression
                        | ast::SchemaExprKind::PartialIndexWhere
                ) || (matches!(kind, ast::SchemaExprKind::GeneratedColumn) && !inlines_body)))
        });
    let Some(kind) = stored_definition else {
        return Ok(());
    };
    // FIXME(pg-search-path): a stored definition is parsed again with only the dialect's own
    // schema on the search path, so a user function must be called as `app.f(a)`. Storing the
    // schema or an oid with the text, as PostgreSQL does for CHECK and DEFAULT, replaces this.
    let place = match kind {
        ast::SchemaExprKind::IndexExpression | ast::SchemaExprKind::PartialIndexWhere => "an index",
        ast::SchemaExprKind::GeneratedColumn => "a generated column",
        ast::SchemaExprKind::Check => "a CHECK constraint",
        ast::SchemaExprKind::ColumnDefault => "a DEFAULT",
    };
    let function = match name {
        Some(name) => format!("function {name}"),
        None => format!(
            "a function of the schema {}",
            typer
                .call_schema_qualifier(call_target)
                .expect("the refusal applies to a call that has a schema")
        ),
    };
    Err(LimboError::NotSupported(format!(
        "{function} is not supported in {place}"
    )))
}

/// A call that the text of a stored definition has.
#[derive(Clone, Copy)]
struct CallInDefinition<'a> {
    function: ast::FunctionId,
    name: Option<&'a str>,
    inlines_body: bool,
    written_with_schema: bool,
}

/// The number of expressions that `expr` holds after stage 2 inlines each call in it.
fn inlined_size(expr: &Expr) -> Result<usize> {
    let mut size = 0usize;
    walk_expr(expr, &mut |node: &Expr| -> Result<WalkControl> {
        if let Expr::Typed(typed) = node {
            if let ast::Typed::InlinableCall { call, body } = &**typed {
                let Expr::Typed(call) = call else {
                    unreachable!("the call of an inlinable call is a typed node");
                };
                let mut argument_sizes = Vec::new();
                call.for_each_child(&mut |arg| argument_sizes.push(inlined_size(arg)));
                let argument_sizes = argument_sizes.into_iter().collect::<Result<Vec<_>>>()?;
                size = size.saturating_add(inlined_body_size(body, &argument_sizes)?);
                return Ok(WalkControl::SkipChildren);
            }
        }
        size = size.saturating_add(1);
        Ok(WalkControl::Continue)
    })?;
    Ok(size)
}

/// The number of expressions of an SQL function's `body` after stage 2 puts argument n, of
/// `argument_sizes[n - 1]` expressions, in place of each `$n`.
fn inlined_body_size(body: &Expr, argument_sizes: &[usize]) -> Result<usize> {
    let mut size = 0usize;
    walk_expr(body, &mut |node: &Expr| -> Result<WalkControl> {
        crate::turso_assert!(
            !matches!(node, Expr::Typed(typed) if matches!(**typed, ast::Typed::InlinableCall { .. })),
            "the calls in a body are inlined before the call of the body is wrapped"
        );
        let added = match parameter_position(node) {
            Some(position) => argument_sizes[position],
            None => 1,
        };
        size = size.saturating_add(added);
        Ok(WalkControl::Continue)
    })?;
    Ok(size)
}

/// The position in the argument list of the `$n` that `node` is, in an SQL function body.
fn parameter_position(node: &Expr) -> Option<usize> {
    match node {
        Expr::Typed(typed) => match &**typed {
            ast::Typed::Param { parameter, .. } => Some(parameter.index.get() as usize - 1),
            _ => None,
        },
        _ => None,
    }
}

/// Puts the arguments of the SQL function calls around `arg` in place of each `$n` in it. Example:
/// for `f(7)` with the body `SELECT g($1)`, the argument `$1` of `g` becomes 7. Stage 2 does this
/// too, but does not walk a subquery plan. `callers` holds the arguments of each call around `arg`,
/// the outermost call first. A `$n` that is left is a parameter of the statement. The function adds
/// the number of expressions that it makes to `added`.
fn put_arguments_of_callers(
    arg: &mut Expr,
    callers: &[Vec<Expr>],
    added: &mut usize,
    name: &str,
) -> Result<()> {
    for caller in callers.iter().rev() {
        // The calls in `arg` have a body with a `$n` of their own until they are inlined.
        inline_sql_function_bodies(arg)?;
        let sizes = caller
            .iter()
            .map(inlined_size)
            .collect::<Result<Vec<_>>>()?;
        let size = inlined_body_size(arg, &sizes)?;
        crate::translate::catalog::count_added_expressions(added, size, name)?;
        put_arguments_in_body(arg, caller.clone())?;
    }
    Ok(())
}

/// Replaces each `$n` in a SQL function body with a typed Param of type `parameters[n - 1]`.
fn type_parameters(body: &mut Expr, parameters: &[ast::DialectType]) -> Result<()> {
    walk_expr_mut(body, &mut |node: &mut Expr| -> Result<WalkControl> {
        if let Expr::Parameter(parameter) = node {
            let Some(ty) = parameters.get(parameter.index.get() as usize - 1) else {
                unreachable!("the dialect checks the parameters of a function body");
            };
            *node = Expr::Typed(Box::new(ast::Typed::Param {
                parameter: ast::Parameter {
                    index: parameter.index,
                    kind: ast::ParameterKind::Numbered,
                },
                ty: *ty,
                collation: ast::CollationId::NONE,
                untyped_use: None,
            }));
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(())
}

/// Replaces each `$n` in a subquery of `body` with a copy of argument n, and counts the copies in
/// `reads`. Returns true when `body` has a subquery. A `$n` outside a subquery is replaced after
/// the bind.
fn substitute_params_in_subqueries(
    body: &mut Expr,
    args: &[Expr],
    reads: &mut [usize],
) -> Result<bool> {
    let mut has_subquery = false;
    walk_expr_mut(body, &mut |node: &mut Expr| -> Result<WalkControl> {
        has_subquery |= put_arguments_in_subquery(node, args, reads)?;
        Ok(WalkControl::Continue)
    })?;
    Ok(has_subquery)
}

/// [substitute_params_in_subqueries] for `node` when it is a subquery. Returns whether it is one.
fn put_arguments_in_subquery(node: &mut Expr, args: &[Expr], reads: &mut [usize]) -> Result<bool> {
    // `x IN t`, with a table name, is SQLite-only syntax.
    if matches!(node, Expr::InTable { .. }) {
        return Err(LimboError::NotSupported(
            "IN with the name of a table in the body of an SQL function is not supported"
                .to_string(),
        ));
    }
    let select = match node {
        Expr::Subquery(select) | Expr::Exists(select) | Expr::InSelect { rhs: select, .. } => {
            select
        }
        Expr::Unresolved(unresolved) => match &mut **unresolved {
            ast::Unresolved::ArraySubLink(select) => select,
            _ => return Ok(false),
        },
        _ => return Ok(false),
    };
    crate::util::rewrite_select_expressions(select, &mut |node: &mut Expr| {
        let Expr::Parameter(parameter) = node else {
            return put_arguments_in_subquery(node, args, reads).map(|_| ());
        };
        let position = parameter.index.get() as usize - 1;
        let Some(arg) = args.get(position) else {
            unreachable!("the dialect checks the parameters of a function body");
        };
        let mut arg = arg.clone();
        // Stage 2 does not walk a subquery plan, so inline the argument's own calls now.
        inline_sql_function_bodies(&mut arg)?;
        reads[position] += 1;
        *node = arg;
        Ok(())
    })?;
    Ok(true)
}

/// Fails with 0A000 when a subquery of the SQL function's body reads `arg`, and computing `arg`
/// there can give a different value. Example: `f(random())` when the body reads `$1` in a
/// subquery. `scope` is the clause of the call.
fn check_argument_of_subquery(
    arg: &Expr,
    name: &str,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
) -> Result<()> {
    // Workaround for the missing SQL function executor: the body's subquery computes the argument
    // again for each row, with a copy of each subquery of the argument. That is the same value
    // only when the argument is not volatile and has no aggregate or window call. A subquery that
    // computes the argument once does not help: core also runs a subquery in a CASE branch that is
    // not taken, so `CASE WHEN false THEN f(nextval('s')) END` would call nextval.
    // FIXME(pg-fmgr-sql): an SQL function executor replaces this.
    let subqueries = scope.query.map(|query| query.subqueries.borrow());
    let mut reads_aggregate = false;
    let mut calls_window = false;
    let mut volatile = argument_is_volatile(arg, resolver)?;
    walk_expr(arg, &mut |node: &Expr| -> Result<WalkControl> {
        match node {
            Expr::AggregateOfEnclosingQuery {
                call: _call,
                queries_out: _queries_out,
            } => reads_aggregate = true,
            Expr::Typed(typed) => {
                reads_aggregate |= matches!(**typed, ast::Typed::Aggregate { .. });
                calls_window |= matches!(**typed, ast::Typed::WindowFunc { .. });
            }
            Expr::SubqueryResult {
                subquery_id,
                lhs: _lhs,
                not_in: _not_in,
                query_type: _query_type,
            } => {
                let subquery = subqueries
                    .iter()
                    .flat_map(|subqueries| subqueries.iter())
                    .find(|subquery| subquery.internal_id == *subquery_id)
                    .expect("the query of the call has the subqueries of its arguments");
                reads_aggregate |= subquery.reads_aggregate.is_some();
                volatile |= subquery.calls_volatile;
            }
            _ => {}
        }
        Ok(WalkControl::Continue)
    })?;
    let why = if reads_aggregate {
        "an argument with an aggregate call"
    } else if calls_window {
        "an argument with a window function call"
    } else if volatile {
        "a volatile argument"
    } else {
        return Ok(());
    };
    Err(LimboError::NotSupported(format!(
        "a call of the SQL function {name} that reads {why} in a subquery of its body is not supported"
    )))
}

/// True when the argument that core computes for a call of an SQL function is volatile.
/// PostgreSQL's planner simplifies an argument before it inlines the body, so a call that the
/// planner removes does not count. Example: `true OR random() > 0.5` is not volatile.
fn argument_is_volatile(arg: &Expr, resolver: &Resolver<'_>) -> Result<bool> {
    let mut planned = arg.clone();
    resolver.typing.simplify(&mut planned);
    expr_is_volatile(&planned, resolver)
}

/// Marks the columns that an argument copied into a body subquery reads as outer reads of
/// `scope`'s query, so core evaluates the subquery for each outer row.
fn read_columns_of_argument(
    binding: &mut NameBinding<'_, '_, '_>,
    argument: &Expr,
    scope: &BindScope<'_>,
) -> Result<()> {
    walk_expr(argument, &mut |node: &Expr| -> Result<WalkControl> {
        let Expr::Column { table, column, .. } = node else {
            return Ok(WalkControl::Continue);
        };
        let Some(tables) = binding
            .tables
            .as_deref_mut()
            .filter(|tables| tables.find_table_by_internal_id(*table).is_some())
        else {
            // Workaround for the missing SQL function executor: the query computes the argument,
            // and a FROM subquery without LATERAL or a LIMIT cannot name the outer tables.
            // FIXME(pg-fmgr-sql): an SQL function executor replaces this.
            return Err(LimboError::NotSupported(
                "an argument of a call of an SQL function that reads a column, in a query of \
                 the body of the function that cannot read the column, is not supported"
                    .to_string(),
            ));
        };
        tables.mark_column_used(*table, *column);
        Ok(WalkControl::Continue)
    })?;
    count_column_reads(argument, binding.tables.as_deref(), scope)
}

/// Binds and types the elements of an `ARRAY[...]` under a cast, but not the array, which takes the
/// cast's type. A nested ARRAY stays untyped too. Example: `ARRAY[[1], [2]]::int8[]`.
fn bind_array_elements(
    binding: &mut NameBinding<'_, '_, '_>,
    elements: &mut [Expr],
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
    typing: &StatementTypingState,
) -> Result<()> {
    for element in elements {
        if let Some(elements) = array_literal_elements(element) {
            bind_array_elements(binding, elements, scope, resolver, typing)?
        } else {
            bind_and_type(binding, element, scope, resolver, typing)?
        }
    }
    Ok(())
}

/// The elements of `ARRAY[...]`, or `None` for another expression.
fn array_literal_elements(expr: &mut Expr) -> Option<&mut Vec<Expr>> {
    match expr {
        Expr::Unresolved(node) => match &mut **node {
            ast::Unresolved::Array(elements) => Some(elements),
            _ => None,
        },
        _ => None,
    }
}

/// Binds and types a function call in PostgreSQL's order: the arguments and WITHIN GROUP, then
/// FILTER, then the typer chooses the function and casts the arguments, then ORDER BY. Only the
/// chosen function tells whether the call is an aggregate.
fn bind_typed_call(
    binding: &mut NameBinding<'_, '_, '_>,
    expr: &mut Expr,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
    typing: &StatementTypingState,
) -> Result<()> {
    // SQLite's check of a call in a schema expression does not apply to typed dialect functions.
    // The statement checks later that the expression is immutable.
    expand_star_arguments(expr, &mut binding.tables, resolver)?;
    if let Some(kind) = scope
        .self_reference
        .and_then(SelfReference::schema_expr_kind)
    {
        if let Expr::FunctionCall { schema_expr, .. } | Expr::FunctionCallStar { schema_expr, .. } =
            expr
        {
            *schema_expr = ast::SchemaExprCall(Some(kind));
        }
    }
    let (star, over, within_group, name, arg_count) = match &*expr {
        Expr::FunctionCall {
            name,
            distinctness: _distinctness,
            args,
            order_by: _order_by,
            within_group,
            filter_over,
            schema_expr: _schema_expr,
        } => (
            false,
            filter_over.over_clause.is_some(),
            !within_group.is_empty(),
            name.as_str().to_string(),
            args.len(),
        ),
        Expr::FunctionCallStar {
            name,
            filter_over,
            schema_expr: _schema_expr,
        } => (
            true,
            filter_over.over_clause.is_some(),
            false,
            name.as_str().to_string(),
            0,
        ),
        _ => unreachable!("bind_typed_call binds a function call"),
    };
    // The columns that the call's parts read decide which query computes an aggregate.
    let reads = std::cell::RefCell::new(SubqueryOuterReads::default());
    let parts_scope = BindScope {
        outer_reads: Some(&reads),
        allows_set_returning: false,
        ..*scope
    };
    // The direct arguments of a WITHIN GROUP call do not decide which query computes it.
    let direct_reads = std::cell::RefCell::new(SubqueryOuterReads::default());
    let arguments_scope = BindScope {
        outer_reads: Some(if within_group { &direct_reads } else { &reads }),
        ..parts_scope
    };
    let subqueries_before = scope
        .query
        .map_or(0, |query| query.subqueries.borrow().len());
    let (
        CallParts {
            arguments,
            order_by,
            filter,
        },
        _,
    ) = function_call_parts(expr);
    for argument in arguments {
        bind_and_type(binding, argument, &arguments_scope, resolver, typing)?;
    }
    // A WITHIN GROUP key is a function argument, so the typer picks the function from the key
    // as written. Example: `mode() WITHIN GROUP (ORDER BY 'a')` fails with 42804.
    if within_group {
        for key in order_by {
            bind_and_type(binding, key, &parts_scope, resolver, typing)?;
        }
    }
    if let Some(filter) = filter {
        // No aggregates and no window calls inside FILTER. PostgreSQL rejects `count(*) FILTER
        // (WHERE sum(a) > 1)` and `count(*) FILTER (WHERE rank() OVER () > 1)`.
        let filter_scope = BindScope {
            allows_aggregates: false,
            allows_windows: false,
            in_window_definition: false,
            completion: FinishMode::Place(crate::dialect::ExprClauseKind::Condition {
                clause: "FILTER",
            }),
            ..parts_scope
        };
        bind_and_type(binding, filter, &filter_scope, resolver, typing)?;
        typing.finish_expr(
            filter,
            crate::dialect::ExprClauseKind::Condition { clause: "FILTER" },
            binding.tables.as_deref(),
        )?;
    }
    // FIXME(pg-search-path): the dialect writes the schema into the call's name, before a dot. A
    // schema field on the call replaces this test.
    let written_with_schema = !star && name.contains('.');
    // The statement text has the call only when the statement wrote it, not when it
    // comes from a stored definition or a function body.
    let written = (typing.keeps_written_calls()
        && !written_with_schema
        && !scope.stored_schema
        && binding.inlined_functions.is_empty())
    .then(|| (name.clone(), arg_count));
    let chosen = typing.resolve_call(expr, binding.tables.as_deref())?;
    if let Some((name, args)) = written {
        typing.add_written_call(crate::dialect::WrittenCall {
            name,
            args,
            target: chosen.target,
        });
    }
    if chosen.kind == crate::dialect::CallKind::Aggregate {
        if !within_group {
            let (parts, _) = function_call_parts(expr);
            for term in parts.order_by {
                bind_and_type(binding, term, &parts_scope, resolver, typing)?;
                typing.finish_expr(
                    term,
                    crate::dialect::ExprClauseKind::SortOrGroup,
                    binding.tables.as_deref(),
                )?;
            }
        }
        typing.finish_aggregate(expr, binding.tables.as_deref())?;
    }
    let reads = reads.into_inner();
    if (binding.checks_function_body || !binding.inlined_functions.is_empty())
        && !matches!(chosen.kind, crate::dialect::CallKind::Scalar)
    {
        // FIXME(pg-fmgr-sql): PostgreSQL runs such a body with its SQL function executor.
        return Err(LimboError::NotSupported(
            "an aggregate, window or set-returning call in the body of an SQL function is not supported"
                .to_string(),
        ));
    }
    if let Some(kind) = scope.self_reference {
        let window = match chosen.kind {
            crate::dialect::CallKind::Window { .. } => Some(true),
            crate::dialect::CallKind::Aggregate => Some(false),
            crate::dialect::CallKind::Scalar | crate::dialect::CallKind::SetReturning => None,
        };
        if let Some(window) = window {
            return Err(resolver.catalog.dialect.refusal_error(
                crate::dialect::Refusal::AggregateOrWindowInSchemaExpr { window, kind },
            ));
        }
    }
    match chosen.kind {
        crate::dialect::CallKind::Scalar => {
            crate::turso_assert!(
                !matches!(
                    expr,
                    Expr::FunctionCall { .. } | Expr::FunctionCallStar { .. }
                ),
                "the typer writes the node of a scalar call"
            );
            // Not an aggregate, so an aggregate around it reads what its parts read.
            if let Some(outer) = scope.outer_reads {
                outer.borrow_mut().add(reads);
            }
            if binding.checks_function_body {
                // PostgreSQL inlines at plan time, so CREATE FUNCTION does not check the bodies it
                // calls.
                return Ok(());
            }
            wrap_as_inlinable_call(
                binding,
                expr,
                Some(name.as_str()),
                written_with_schema,
                scope,
                resolver,
                typing,
            )
        }
        crate::dialect::CallKind::Aggregate => {
            assert!(
                !over,
                "the typer gives CallKind::Window for a call with OVER"
            );
            let owner = reads.column_depth.unwrap_or(0);
            let direct_depth = direct_reads.into_inner().column_depth;
            if direct_depth.is_some_and(|depth| depth < owner) {
                crate::bail_error!(
                    MisusedAggregate,
                    "outer-level aggregate cannot contain a lower-level variable in its direct arguments"
                );
            }
            bind_typed_aggregate(
                binding,
                expr,
                &chosen,
                scope,
                reads,
                subqueries_before,
                resolver,
            )
        }
        crate::dialect::CallKind::Window { .. } => {
            // This call can be inside an aggregate call. Then that aggregate also reads
            // everything that this call reads.
            if let Some(outer) = scope.outer_reads {
                outer.borrow_mut().add(reads);
            }
            bind_typed_window(binding, expr, &chosen, scope, resolver, typing)
        }
        crate::dialect::CallKind::SetReturning => {
            bind_set_returning_call(binding, expr, &chosen, scope, subqueries_before, resolver)
        }
    }
}

/// Replaces a set-returning call with the column of a scan of the function, joined after the FROM
/// tables. Example: `SELECT a, generate_series(1, 2) FROM t` runs as a join of `t` and the scan.
/// This matches PostgreSQL's rows and order only for one call that is a whole result column, with
/// no step between the join and the result columns.
fn bind_set_returning_call(
    binding: &mut NameBinding<'_, '_, '_>,
    expr: &mut Expr,
    chosen: &crate::dialect::CallResolution,
    scope: &BindScope<'_>,
    subqueries_before: usize,
    resolver: &Resolver<'_>,
) -> Result<()> {
    // FIXME(pg-project-set): PostgreSQL also allows set-returning calls in arguments, GROUP BY,
    // ORDER BY, and several in one select list. A step like ProjectSet replaces this refusal.
    let (true, Some(query), Some(tables), Some((binder, _))) = (
        scope.allows_set_returning,
        scope.query,
        binding.tables.as_deref_mut(),
        binding.subquery_context.as_mut(),
    ) else {
        return Err(LimboError::NotSupported(
            "a set-returning function is supported only in FROM and as a column of a select list"
                .to_string(),
        ));
    };
    if query.set_returning_scan.get().is_some() {
        return Err(LimboError::NotSupported(
            "more than one set-returning function in a select list is not supported".to_string(),
        ));
    }
    if query.subqueries.borrow().len() > subqueries_before {
        // FIXME(pg-project-set): scan arguments belong to no clause, so the main loop
        // finds no subquery for them. A ProjectSet step would compute them with the
        // result columns.
        return Err(LimboError::NotSupported(
            "a subquery in an argument of a set-returning function in a select list is not \
             supported"
                .to_string(),
        ));
    }
    let Expr::FunctionCall { name, args, .. } = &mut *expr else {
        unreachable!("the typer keeps the node of a call that returns a set");
    };
    let name = name.as_str().to_string();
    // The scan takes the arguments out of the expression, so run stage 2 on each one
    // here, as for a call in FROM.
    for argument in args.iter_mut() {
        let analyzed = Analyzed {
            inlinable_calls: binding.inlinable_calls,
        };
        simplify(argument, analyzed, resolver)?;
    }
    let mut scan = crate::translate::expand::function_scan_table(
        std::mem::take(expr),
        chosen,
        &name,
        None,
        None,
        crate::dialect::ExprClauseKind::Result,
        resolver,
        binder,
        tables,
    )?;
    if scan.table.columns().len() != 1 {
        // FIXME(pg-project-set): a call with several columns returns a row, which a scan column
        // cannot hold.
        return Err(LimboError::NotSupported(
            "a set-returning function with several columns is supported only in FROM".to_string(),
        ));
    }
    if !tables.joined_tables().is_empty() {
        // The scan is the innermost loop, so the rows for one FROM row come together.
        scan.join_info = Some(JoinInfo {
            join_type: JoinType::Inner,
            using: Vec::new(),
            no_reorder: true,
            lateral: false,
        });
    }
    let table = scan.internal_id;
    tables.add_joined_table(scan);
    tables.mark_column_used(table, 0);
    query.set_returning_scan.set(Some(table));
    *expr = Expr::Column {
        database: None,
        table,
        column: 0,
        is_rowid_alias: false,
    };
    Ok(())
}

/// Writes the [ast::Typed::Aggregate] node of an aggregate call and lists it in the query that
/// computes it: the nearest query whose columns its parts read, or its own query.
/// Example: `count(t.x)` in `SELECT (SELECT count(t.x)) FROM t` belongs to the outer query.
/// `reads` does not include the reads of the direct arguments of a WITHIN GROUP call.
fn bind_typed_aggregate(
    binding: &mut NameBinding<'_, '_, '_>,
    expr: &mut Expr,
    chosen: &crate::dialect::CallResolution,
    scope: &BindScope<'_>,
    reads: SubqueryOuterReads,
    subqueries_before: usize,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let owner = reads.column_depth.unwrap_or(0);
    let (name, star, distinctness, args, order_by, within_group, filter_over) =
        match std::mem::take(expr) {
            Expr::FunctionCall {
                name,
                distinctness,
                args,
                order_by,
                within_group,
                filter_over,
                schema_expr: _schema_expr,
            } => (
                name,
                false,
                distinctness,
                args,
                order_by,
                within_group,
                filter_over,
            ),
            Expr::FunctionCallStar {
                name,
                filter_over,
                schema_expr: _schema_expr,
            } => (name, true, None, vec![], vec![], vec![], filter_over),
            _ => unreachable!("the typer keeps the call node of an aggregate"),
        };
    // The aggregate can belong to an outer query, and then the rules of the outer query's clause
    // count. Example: `count(*) FILTER (WHERE sum(t.a) > 1) OVER ()` is fine in a subquery when t
    // is a table of the outer query, because the outer query computes the sum.
    let owner_clause = clause_of_query(scope, owner);
    if !owner_clause.allows_aggregates {
        return Err(resolver.catalog.dialect.refusal_error(
            crate::dialect::Refusal::AggregateNotAllowed {
                function: name.as_str(),
                clause: owner_clause.clause_name(),
            },
        ));
    }
    let parts: Vec<&Expr> = args
        .iter()
        .map(|arg| &**arg)
        .chain(order_by.iter().chain(&within_group).map(|term| &*term.expr))
        .chain(filter_over.filter_clause.as_deref())
        .collect();
    let mut nested = false;
    for part in &parts {
        walk_expr(part, &mut |node: &Expr| -> Result<WalkControl> {
            if let Expr::Typed(typed) = node {
                if let ast::Typed::Aggregate { levels_up, .. } = &**typed {
                    nested |= *levels_up <= owner;
                }
            }
            Ok(WalkControl::Continue)
        })?;
    }
    if nested {
        crate::bail_error!(
            MisusedAggregate,
            "aggregate function calls cannot be nested"
        );
    }
    if parts.into_iter().any(contains_over_clause) {
        crate::bail_error!(
            MisusedAggregate,
            "aggregate function calls cannot contain window function calls"
        );
    }
    let is_within_group = !within_group.is_empty();
    let distinct = matches!(distinctness, Some(ast::Distinctness::Distinct));
    let mut order_by = order_by;
    if let ([arg], true, true) = (args.as_slice(), distinct, order_by.is_empty()) {
        // PostgreSQL sorts a DISTINCT aggregate's input by the argument, NULLs last:
        // `array_agg(DISTINCT x)` returns `{1,3,NULL}`. Core sorts so for this ORDER BY.
        order_by.push(ast::SortedColumn {
            expr: arg.clone(),
            order: None,
            nulls: Some(ast::NullsOrder::Last),
        });
    }
    let crate::dialect::CallTarget::Function(function) = chosen.target else {
        unreachable!("the typer resolves an aggregate call to a function");
    };
    *expr = Expr::Typed(Box::new(ast::Typed::Aggregate {
        function,
        star,
        distinct,
        args: args.into_iter().map(|arg| *arg).collect(),
        // Each key of WITHIN GROUP is an argument, so equal keys stay.
        order_by: if is_within_group {
            sort_keys_as_stored(within_group)
        } else {
            crate::util::without_repeated_keys(sort_keys_as_stored(order_by), |first, key| {
                crate::util::exprs_are_equivalent_as_written(&first.expr, &key.expr)
            })
        },
        within_group: is_within_group,
        filter: filter_over.filter_clause.map(|filter| *filter),
        levels_up: owner,
        result: chosen.result.ty,
        collation: chosen.result.collation,
        input_collation: chosen.input_collation,
    }));
    // add_aggregate_of_query copies the call into the query's aggregate list, and stage 2 does
    // not reach that copy, so run it here. Example: the body of `f` in `sum(f(x))`.
    // The typer's step leaves an aggregate call as it is, so give it each part of the call.
    let Expr::Typed(aggregate) = &mut *expr else {
        unreachable!("the call is the typed aggregate that this function made");
    };
    aggregate.for_each_child_mut(&mut |part: &mut Expr| -> Result<()> {
        resolver.typing.simplify(part);
        Ok(())
    })?;
    if binding.inlinable_calls > 0 {
        inline_sql_function_bodies(expr)?;
    }
    // The copy does not get the collations that the clause's finish sets later, so set them
    // here. They come only from the arguments, so the later finish sets the same ones.
    resolver.typing.typer().finish_expr(
        expr,
        crate::dialect::ExprClauseKind::Result,
        binding.tables.as_deref(),
    )?;
    resolve_agg_func(binding, expr, resolver)?;
    let owner_clause = add_aggregate_of_query(expr, name.as_str(), scope, owner, resolver)?;
    if owner > 0 {
        move_argument_subqueries(binding, scope, owner_clause, subqueries_before)?;
    }
    Ok(())
}

/// Writes the default direction in each sort key of a typed aggregate, as PostgreSQL's
/// addTargetToSortList. So `ORDER BY a` and `ORDER BY a ASC` give equal nodes.
fn sort_keys_as_stored(mut keys: Vec<ast::SortedColumn>) -> Vec<ast::SortedColumn> {
    for key in &mut keys {
        key.order.get_or_insert(ast::SortOrder::Asc);
    }
    keys
}

/// Turns a call with OVER into an [ast::Typed::WindowFunc] node and adds it to the query's calls,
/// for [bind_window_definitions]. Same job as PostgreSQL's transformWindowFuncCall.
fn bind_typed_window(
    binding: &mut NameBinding<'_, '_, '_>,
    expr: &mut Expr,
    chosen: &crate::dialect::CallResolution,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
    typing: &StatementTypingState,
) -> Result<()> {
    let (star, args, filter_over) = match std::mem::take(expr) {
        Expr::FunctionCall {
            name: _name,
            distinctness,
            args,
            order_by,
            within_group,
            filter_over,
            schema_expr: _schema_expr,
        } => {
            crate::turso_assert!(
                distinctness.is_none() && order_by.is_empty() && within_group.is_empty(),
                "the typer refuses DISTINCT, ORDER BY and WITHIN GROUP in a call with OVER"
            );
            (false, args, filter_over)
        }
        Expr::FunctionCallStar {
            name: _name,
            filter_over,
            schema_expr: _schema_expr,
        } => (true, vec![], filter_over),
        _ => unreachable!("the typer keeps the call node of a call with an OVER clause"),
    };
    let (true, Some(query)) = (scope.allows_windows, scope.query) else {
        let clause = if scope.in_window_definition {
            Some("window definitions")
        } else {
            scope.clause_name()
        };
        return Err(resolver.catalog.dialect.refusal_error(
            crate::dialect::Refusal::WindowCallNotAllowed {
                alias: None,
                clause,
            },
        ));
    };
    let args: Vec<Expr> = args.into_iter().map(|arg| *arg).collect();
    if args.iter().any(contains_over_clause) {
        crate::bail_error!(
            MisusedWindowFunction,
            "window function calls cannot be nested"
        );
    }
    let over = filter_over
        .over_clause
        .expect("the typer chooses a window call only for a call with an OVER clause");
    let window = window_definition_of_call(*over, query, resolver)?;
    let crate::dialect::CallTarget::Function(function) = chosen.target else {
        unreachable!("the typer resolves a call with an OVER clause to a function");
    };
    let crate::dialect::CallKind::Window { aggregate } = chosen.kind else {
        unreachable!("bind_typed_call binds only a window call here");
    };
    let window_func = if aggregate {
        None
    } else {
        crate::turso_assert!(
            filter_over.filter_clause.is_none(),
            "the typer refuses a FILTER of a window function"
        );
        Some(resolver.catalog.typer().window_func(function)?)
    };
    *expr = Expr::Typed(Box::new(ast::Typed::WindowFunc {
        function,
        star,
        args,
        filter: filter_over.filter_clause.map(|filter| *filter),
        window,
        result: chosen.result.ty,
        collation: chosen.result.collation,
        input_collation: chosen.input_collation,
    }));
    // We copy this call into the list of calls below. Do stage 2 ([simplify]) first, so that the copy
    // is the same as the call. The typer leaves a window call as it is, so give it each part.
    let Expr::Typed(call) = &mut *expr else {
        unreachable!("the call is the WindowFunc node that this function made");
    };
    call.for_each_child_mut(&mut |part: &mut Expr| -> Result<()> {
        resolver.typing.simplify(part);
        Ok(())
    })?;
    if binding.inlinable_calls > 0 {
        inline_sql_function_bodies(expr)?;
    }
    // The copy in the list of calls needs its collations, so finish the call before we copy it. The
    // clause finishes it again later. That is fine, the result is the same.
    typing.finish_expr(
        expr,
        crate::dialect::ExprClauseKind::Result,
        binding.tables.as_deref(),
    )?;
    let Expr::Typed(typed) = &*expr else {
        unreachable!("the typer keeps the WindowFunc node");
    };
    let ast::Typed::WindowFunc {
        args,
        input_collation,
        ..
    } = &**typed
    else {
        unreachable!("the typer keeps the WindowFunc node");
    };
    let function = match window_func {
        Some(window_func) => WindowCallFunction::Window(window_func),
        // Make this after the call is finished, because max(text) needs to know the collation.
        None => WindowCallFunction::Aggregate {
            function,
            site: aggregate_call_site(binding, typed, args.iter(), *input_collation, resolver),
        },
    };
    // We run a subquery once for each row of the table. PostgreSQL runs it each time the function
    // reads the row.
    if calls_volatile_in_subquery(expr, query)? {
        return Err(LimboError::NotSupported(
            "a volatile function in a subquery of a window function call is not supported"
                .to_string(),
        ));
    }
    query.typed_windows.borrow_mut().calls.push(WindowCall {
        definition: window,
        function,
        expr: expr.clone(),
    });
    Ok(())
}

/// Finds the window of an OVER clause in the query's definitions, or adds it.
fn window_definition_of_call(
    over: ast::Over,
    query: &QueryBindContext,
    resolver: &Resolver<'_>,
) -> Result<usize> {
    let definitions = &mut query.typed_windows.borrow_mut().definitions;
    match over {
        ast::Over::Name(name) => {
            let name = normalize_ident(resolver.schema().ident_rules(), name.as_str());
            definitions
                .iter()
                .position(|definition| definition.name.as_ref() == Some(&name))
                .ok_or_else(|| {
                    resolver
                        .catalog
                        .dialect
                        .refusal_error(crate::dialect::Refusal::MissingWindow { name: &name })
                })
        }
        ast::Over::Window(window) => Ok(definitions
            .iter()
            .position(|definition| definition.window == window)
            .unwrap_or_else(|| {
                definitions.push(WindowDefinition { name: None, window });
                definitions.len() - 1
            })),
    }
}

/// Puts `call` in the window of the query that has the definition of `window`, or in a new one.
fn add_window_call(
    call: WindowCall,
    mut window: Window,
    query: &QueryBindContext,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let WindowCall {
        definition: _,
        function,
        expr,
    } = call;
    let func = match function {
        WindowCallFunction::Window(window_func) => {
            use_own_frame_of_function(&mut window, &window_func, resolver)?;
            crate::function::AccumulatorFunc::Window(window_func.func)
        }
        WindowCallFunction::Aggregate { function, site } => {
            // When the first row of the frame moves, as in `ROWS 1 PRECEDING`, a row can leave the
            // aggregate. NoOthers drops nothing, but it tells the window code to keep the rows of
            // the frame, so that it can take them out or read the frame again.
            if !matches!(window.frame.start, ast::FrameBound::UnboundedPreceding) {
                window
                    .frame
                    .exclude
                    .get_or_insert(ast::FrameExclude::NoOthers);
            }
            let request = if rows_can_leave_aggregate(&expr, &window, resolver)? {
                crate::dialect::AggregateRequest::Moving(function)
            } else {
                crate::dialect::AggregateRequest::Function(function)
            };
            crate::function::AccumulatorFunc::Agg(crate::function::AggFunc::Dialect(Arc::new(
                crate::dialect::DialectAggregate {
                    site,
                    func: resolver.catalog.typer().agg_func(request)?,
                    // The typer refuses WITHIN GROUP with OVER, so there are no direct arguments.
                    direct_count: 0,
                },
            )))
        }
    };
    let volatile = expr_is_volatile(&expr, resolver)?;
    let windows = &mut query.windows.borrow_mut().0;
    // The same call twice in one window runs only once, as in PostgreSQL. PostgreSQL runs a
    // volatile call each time, unless one of the two is an ORDER BY key of the query. We find the
    // value of a call by comparing expressions, so we cannot tell the two apart.
    let is_listed = windows
        .iter()
        .flat_map(|window| &window.functions)
        .any(|listed| exprs_are_equivalent(&listed.original_expr, &expr));
    if is_listed {
        if volatile {
            return Err(LimboError::NotSupported(
                "the same window function call with a volatile argument twice is not supported"
                    .to_string(),
            ));
        }
        return Ok(());
    }
    // Calls with the same PARTITION BY, ORDER BY and frame share one window, as in `sum(a) OVER
    // w, count(*) OVER w`. PostgreSQL does the same.
    let index = windows
        .iter()
        .position(|listed| listed.has_same_definition(&window))
        .unwrap_or_else(|| {
            windows.push(window);
            windows.len() - 1
        });
    windows[index]
        .functions
        .push(crate::translate::plan::WindowFunction {
            func,
            original_expr: expr,
            rewritten: None,
            argument_evaluation: resolver.facts().queries.window_argument_evaluation,
        });
    Ok(())
}

/// May core take rows out of the aggregate `call` when they leave the frame? Not when the frame
/// always starts at the first row, because then no row leaves. Also not when the call has a
/// volatile function or a subquery: the row could have other values the second time. Same rules as
/// PostgreSQL's initialize_peragg (nodeWindowAgg.c).
fn rows_can_leave_aggregate(call: &Expr, window: &Window, resolver: &Resolver<'_>) -> Result<bool> {
    if matches!(window.frame.start, ast::FrameBound::UnboundedPreceding)
        || expr_is_volatile(call, resolver)?
    {
        return Ok(false);
    }
    let mut has_subquery = false;
    walk_expr(call, &mut |node: &Expr| -> Result<WalkControl> {
        has_subquery |= matches!(node, Expr::SubqueryResult { .. });
        Ok(WalkControl::Continue)
    })?;
    Ok(!has_subquery)
}

/// Whether a subquery in `expr` calls a volatile function. [expr_is_volatile] does not look into
/// subqueries.
fn calls_volatile_in_subquery(expr: &Expr, query: &QueryBindContext) -> Result<bool> {
    let subqueries = query.subqueries.borrow();
    let mut found = false;
    walk_expr(expr, &mut |node: &Expr| -> Result<WalkControl> {
        if let Expr::SubqueryResult { subquery_id, .. } = node {
            found |= subqueries
                .iter()
                .any(|subquery| subquery.internal_id == *subquery_id && subquery.calls_volatile);
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(found)
}

/// Most window functions ignore the frame that the user wrote, and run with a frame of their own
/// ([WindowFunc::coerced_frame]).
fn use_own_frame_of_function(
    window: &mut crate::translate::plan::Window,
    window_func: &crate::dialect::DialectWindowFunc,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let func = &window_func.func;
    let own_frame = match func {
        // These read any row of the partition. SQLite's frame of lag gives a row before all rows
        // are buffered, so a negative offset does not find its row.
        WindowFunc::Lag | WindowFunc::Ntile => WindowFunc::Lead.coerced_frame(),
        _ => func.coerced_frame(),
    };
    let Some(mut frame) = own_frame else {
        return Ok(());
    };
    for offset in frame.offsets_mut() {
        // We wrote this offset, so it has no type yet.
        resolver.typing.type_node(offset, None)?;
    }
    let written = std::mem::replace(&mut window.frame, frame);
    if window_func.checks_ignored_frame && written.offsets().next().is_some() {
        window.frame.ignored = Some(Box::new(written));
    }
    Ok(())
}

/// Works out one window: PARTITION BY, ORDER BY, the frame, and what it takes from an earlier
/// window of the WINDOW clause, which is in `named`.
fn bind_window_definition(
    binding: &mut NameBinding<'_, '_, '_>,
    definition: &WindowDefinition,
    named: &[NamedWindowDef],
    query: &QueryBindContext,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
    typing: &StatementTypingState,
) -> Result<Window> {
    let WindowDefinition { name, window: own } = definition;
    if let Some(name) = name {
        if named.iter().any(|def| def.name == *name) {
            return Err(resolver
                .catalog
                .dialect
                .refusal_error(crate::dialect::Refusal::DuplicateWindow { name }));
        }
    }
    let base = own
        .base
        .as_ref()
        .map(|base| find_named_window(base, named, resolver))
        .transpose()?;
    let mut window = Window::new_unnamed(own, Default::default())?;
    window.name.clone_from(name);
    bind_typed_window_keys(
        binding,
        &mut window.partition_by,
        &mut window.order_by,
        scope,
        resolver,
        typing,
    )?;
    if let Some(base) = base {
        let keys = base
            .bound
            .as_ref()
            .expect("a window of the WINDOW clause keeps its keys");
        check_window_base(
            base,
            !keys.order_by.is_empty(),
            own,
            name.is_none(),
            resolver,
        )?;
        window.partition_by.clone_from(&keys.partition_by);
        if window.order_by.is_empty() {
            window.order_by.clone_from(&keys.order_by);
        }
    }
    let mut frame = own.frame_clause.clone();
    if let Some(frame) = &mut frame {
        bind_typed_window_frame(
            binding,
            frame,
            &window.order_by,
            query,
            scope,
            resolver,
            typing,
        )?;
    }
    window.frame = validate_frame_clause(&frame, window.order_by.len())?.unwrap_or_default();
    Ok(window)
}

/// The scope for what is inside a window: its keys and its frame offsets.
fn window_definition_scope<'a>(scope: &BindScope<'a>) -> BindScope<'a> {
    BindScope {
        never_evaluated: false,
        allows_set_returning: false,
        allows_windows: false,
        in_window_definition: true,
        ..*scope
    }
}

/// Binds the PARTITION BY and ORDER BY keys of a window. Drops repeated ORDER BY keys, as
/// PostgreSQL does, because RANGE with an offset needs exactly one: `ORDER BY a, a RANGE 1
/// PRECEDING` works.
fn bind_typed_window_keys(
    binding: &mut NameBinding<'_, '_, '_>,
    partition_by: &mut [Expr],
    order_by: &mut Vec<(Expr, ast::SortOrder, Option<ast::NullsOrder>)>,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
    typing: &StatementTypingState,
) -> Result<()> {
    use crate::dialect::KeyRequirement;
    let ordered = order_by
        .iter_mut()
        .map(|(key, _, _)| (key, KeyRequirement::Order));
    let grouped = partition_by
        .iter_mut()
        .map(|key| (key, KeyRequirement::Equality));
    for (key, need) in ordered.chain(grouped) {
        bind_and_type(binding, key, scope, resolver, typing)?;
        typing.finish_expr(
            key,
            crate::dialect::ExprClauseKind::SortOrGroup,
            binding.tables.as_deref(),
        )?;
        simplify_window_part(binding, key, resolver)?;
        let ty = typing.value_type(key, binding.tables.as_deref());
        resolver.catalog.typer().key_order(ty, need)?;
    }
    let mut kept: Vec<(Expr, _, _)> = Vec::with_capacity(order_by.len());
    for key in order_by.drain(..) {
        if kept.iter().all(|earlier| earlier.0 != key.0) {
            kept.push(key);
        }
    }
    *order_by = kept;
    Ok(())
}

/// The typer checks a frame ([crate::dialect::StatementTyper::check_window_frame]). Then each
/// offset is bound and cast ([crate::dialect::StatementTyper::cast_frame_offset]) before the next.
fn bind_typed_window_frame(
    binding: &mut NameBinding<'_, '_, '_>,
    frame: &mut ast::FrameClause,
    order_by: &[(Expr, ast::SortOrder, Option<ast::NullsOrder>)],
    query: &QueryBindContext,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
    typing: &StatementTypingState,
) -> Result<()> {
    let (mode, clause) = match frame.mode {
        ast::FrameMode::Rows => ("ROWS", "window ROWS"),
        ast::FrameMode::Range => ("RANGE", "window RANGE"),
        ast::FrameMode::Groups => ("GROUPS", "window GROUPS"),
    };
    let keys: Vec<&Expr> = order_by.iter().map(|(key, _, _)| key).collect();
    typing.check_window_frame(frame, &keys, binding.tables.as_deref())?;
    let frame_mode = frame.mode;
    for offset in frame.offsets_mut() {
        let reads = std::cell::RefCell::new(SubqueryOuterReads::default());
        // An offset follows the same rules as LIMIT. Example: `ROWS count(*) PRECEDING` fails with
        // "aggregate functions are not allowed in window ROWS".
        let scope = &BindScope {
            allows_aggregates: false,
            completion: FinishMode::Place(crate::dialect::ExprClauseKind::LimitOffset { clause }),
            outer_reads: Some(&reads),
            ..*scope
        };
        bind_and_type(binding, offset, scope, resolver, typing)?;
        typing.cast_frame_offset(offset, frame_mode, &keys, binding.tables.as_deref())?;
        // An offset is one value for the whole query, so it cannot come from a column of the
        // query, also not in a subquery. PostgreSQL rejects `ROWS a PRECEDING` with 42P10.
        if reads.borrow().column_depth == Some(0) {
            resolver
                .catalog
                .dialect
                .checks()
                .check_row_count_column(&[mode], &mut |_| {
                    Ok(crate::dialect::RowCountColumn::OfQuery)
                })?;
            // The dialect allowed a column here, but we cannot do it: we compute the offset before
            // we read any row.
            return Err(LimboError::NotSupported(
                "an offset of a window frame that reads a column is not supported".to_string(),
            ));
        }
        simplify_window_part(binding, offset, resolver)?;
        // PostgreSQL computes a constant when it plans the query. A plain `1` cannot fail.
        let is_value =
            matches!(offset, Expr::Typed(typed) if matches!(**typed, ast::Typed::Const { .. }));
        if !is_value && offset.is_constant(resolver) {
            query
                .constant_frame_offsets
                .borrow_mut()
                .push(offset.clone());
        }
    }
    Ok(())
}

/// Stage 2 ([simplify]) for a window key or a frame offset. These are not part of any clause, so
/// nobody else does it for them.
fn simplify_window_part(
    binding: &NameBinding<'_, '_, '_>,
    part: &mut Expr,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let inlinable_calls = binding.inlinable_calls;
    simplify(part, Analyzed { inlinable_calls }, resolver)
}

/// Looks up the dialect aggregate of `call` and stores it for the planner. Fails with 0A000 when
/// core cannot run the call, as for `string_agg(DISTINCT x, ',')`.
fn resolve_agg_func(
    binding: &NameBinding<'_, '_, '_>,
    call: &Expr,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let typing = resolver.typing.typer();
    let Expr::Typed(typed) = call else {
        unreachable!("the caller wrote the Aggregate node");
    };
    let ast::Typed::Aggregate {
        function,
        distinct,
        args,
        order_by,
        within_group,
        input_collation,
        ..
    } = &**typed
    else {
        unreachable!("the caller wrote the Aggregate node");
    };
    // `percentile_cont(0.5) WITHIN GROUP (ORDER BY x)` has the arguments `0.5, x`.
    let sorted_arguments = order_by.iter().filter(|_| *within_group);
    let site = aggregate_call_site(
        binding,
        typed,
        args.iter().chain(sorted_arguments.map(|term| &*term.expr)),
        *input_collation,
        resolver,
    );
    // Core removes duplicates of one argument only, not in `string_agg(DISTINCT x, ',')`.
    if *distinct && site.arguments.len() != 1 {
        return Err(LimboError::NotSupported(
            "DISTINCT in an aggregate call with more than one argument".to_string(),
        ));
    }
    let aggregate = crate::dialect::DialectAggregate {
        site,
        direct_count: if *within_group { args.len() } else { 0 },
        func: resolver
            .catalog
            .typer()
            .agg_func(crate::dialect::AggregateRequest::Function(*function))?,
    };
    typing.add_aggregate(call, Arc::new(aggregate));
    Ok(())
}

/// The site of an aggregate or window call. `arguments` are what the call gets for each row.
fn aggregate_call_site<'e>(
    binding: &NameBinding<'_, '_, '_>,
    call: &ast::Typed,
    arguments: impl Iterator<Item = &'e Expr>,
    input_collation: ast::CollationId,
    resolver: &Resolver<'_>,
) -> crate::dialect::CallSite {
    let typing = resolver.typing.typer();
    crate::dialect::CallSite {
        function: call.functions().first().copied(),
        arguments: arguments
            .map(|arg| typing.value_type(arg, binding.tables.as_deref()))
            .collect(),
        result: call.value_type(resolver.catalog.typer().boolean_type()),
        input_collation,
    }
}

/// The state of one [bind_names] call. The function calls in the expression
/// bind their parts with nested walks, which share it.
struct NameBinding<'t, 'p, 'b> {
    tables: Option<&'t mut TableReferences>,
    subquery_context: Option<(&'p mut BindContext<'b>, &'p Arc<crate::Connection>)>,
    /// The last error, as SQLite's pParse->zErrMsg: each sqlite3ErrorMsg
    /// replaces the message before it.
    error: Option<LimboError>,
    /// The number of [ast::Typed::InlinableCall] nodes, for stage 2 ([simplify]).
    inlinable_calls: usize,
    /// In a typed dialect, the SQL functions whose bodies are being bound, innermost last.
    inlined_functions: Vec<ast::FunctionId>,
    /// The arguments of the calls whose bodies are bound now, the outermost call first. Empty in a
    /// subquery of a body.
    inlined_arguments: Vec<Vec<Expr>>,
    /// The sum of the depths of the bodies in [Self::inlined_functions].
    inlined_depth: usize,
    /// The number of nodes that the inlined bodies added to the expression, which has a limit.
    inlined_expressions: usize,
    /// Whether the expression is an SQL function body that CREATE FUNCTION checks.
    checks_function_body: bool,
}

impl<'t, 'p, 'b> NameBinding<'t, 'p, 'b> {
    fn new(
        tables: Option<&'t mut TableReferences>,
        subquery_context: Option<(&'p mut BindContext<'b>, &'p Arc<crate::Connection>)>,
        inlined_functions: &[ast::FunctionId],
    ) -> Self {
        Self {
            tables,
            subquery_context,
            error: None,
            inlinable_calls: 0,
            inlined_functions: inlined_functions.to_vec(),
            // A subquery of a body has the arguments in it already.
            inlined_arguments: Vec::new(),
            inlined_depth: 0,
            inlined_expressions: 0,
            checks_function_body: false,
        }
    }
}

/// Binds the expression `expr` of `scope` as SQLite's sqlite3WalkExpr walks
/// it with resolveExprStep:
/// - A function call binds its own parts ([bind_call]) and never stops the
///   walk (resolve.c:1357, it returns WRC_Prune).
/// - After an error, each other node stops the walk (resolve.c:1451). A name
///   and a subquery are resolved first (lookupName, sqlite3WalkSelect), and
///   a name that is found lets the walk continue. SQLite keeps no node for
///   parentheses around one expression.
///
/// Then it counts the columns that `expr` reads for the aggregate calls
/// around it. Returns true when the walk stops (WRC_Abort).
fn bind_expr(
    binding: &mut NameBinding<'_, '_, '_>,
    expr: &mut Expr,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
) -> Result<bool> {
    let mut stopped = false;
    walk_expr_mut(expr, &mut |node: &mut Expr| -> Result<WalkControl> {
        if stopped {
            return Ok(WalkControl::SkipChildren);
        }
        if matches!(
            node,
            Expr::FunctionCall { .. } | Expr::FunctionCallStar { .. }
        ) {
            bind_call(binding, node, scope, resolver)?;
            return Ok(WalkControl::SkipChildren);
        }
        let is_name = is_name(node);
        let is_subquery = node.is_subquery();
        let is_parentheses = matches!(node, Expr::Parenthesized(exprs) if exprs.len() == 1);
        if binding.error.is_some() && !is_name && !is_subquery && !is_parentheses {
            stopped = true;
            return Ok(WalkControl::SkipChildren);
        }
        match bind_node(binding, node, scope, resolver) {
            Err(error) => {
                report_error(binding, error, resolver)?;
                stopped = true;
                Ok(WalkControl::SkipChildren)
            }
            Ok(_) if binding.error.is_some() && is_subquery => {
                stopped = true;
                Ok(WalkControl::SkipChildren)
            }
            Ok(control) => Ok(control),
        }
    })?;
    count_column_reads(expr, binding.tables.as_deref(), scope)?;
    Ok(stopped)
}

/// Binds each expression of a list with [bind_expr], until one stops the
/// walk, as SQLite's sqlite3WalkExprList.
fn bind_list<'e>(
    binding: &mut NameBinding<'_, '_, '_>,
    exprs: impl IntoIterator<Item = &'e mut Expr>,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
) -> Result<()> {
    for expr in exprs {
        if bind_expr(binding, expr, scope, resolver)? {
            break;
        }
    }
    Ok(())
}

/// Binds the function call `expr` as SQLite's resolveExprStep for
/// TK_FUNCTION (resolve.c:1109):
/// 1. It checks the call: the function, its arguments, FILTER, ORDER BY and
///    OVER, and a misuse of an aggregate or window function. After an error
///    it binds only the arguments.
/// 2. It binds the arguments, and the ORDER BY of an aggregate.
/// 3. A window function binds its window when there is no error yet
///    (resolve.c:1310), then is linked to its window. Otherwise an aggregate
///    binds its FILTER, and the query that computes it is decided.
fn bind_call(
    binding: &mut NameBinding<'_, '_, '_>,
    expr: &mut Expr,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let mut error = function_call_error(expr, scope.stored_schema, resolver);
    if let (None, Some(kind)) = (&error, scope.self_reference) {
        error = check_schema_expr_node(expr, kind, scope.stored_schema, resolver).err();
    }
    if error.is_none() {
        error = expand_star_arguments(expr, &mut binding.tables, resolver).err();
    }
    // SQLite's resolveExprStep records the kind in op2 of a TK_FUNCTION node
    // (NC_SelfRef). Translation reads it, so each emitter of a schema
    // expression does not have to say the kind again.
    if let Some(kind) = scope
        .self_reference
        .and_then(SelfReference::schema_expr_kind)
    {
        if let Expr::FunctionCall { schema_expr, .. } | Expr::FunctionCallStar { schema_expr, .. } =
            expr
        {
            *schema_expr = ast::SchemaExprCall(Some(kind));
        }
    }
    let window = error.is_none() && is_window_function_call(expr, resolver);
    let aggregate = match error {
        None if !window => aggregate_call_name(expr, resolver).map(str::to_string),
        _ => None,
    };
    let (Expr::FunctionCall { name, .. } | Expr::FunctionCallStar { name, .. }) = &*expr else {
        unreachable!("bind_call binds a function call");
    };
    let has_over_clause = matches!(
        &*expr,
        Expr::FunctionCall { filter_over, .. } | Expr::FunctionCallStar { filter_over, .. }
            if filter_over.over_clause.is_some()
    );
    if window && (!has_over_clause || !scope.allows_windows) {
        error = Some(LimboError::MisusedWindowFunction(format!(
            "misuse of window function {}()",
            name.as_str()
        )));
    } else if aggregate.is_some() && !scope.allows_aggregates {
        error = Some(LimboError::MisusedAggregate(format!(
            "misuse of aggregate function {}()",
            name.as_str()
        )));
    }
    if let Some(error) = error {
        let (arguments, _) = function_call_parts(expr);
        if resolver.facts().names.binding_stops_at_first_error {
            // PostgreSQL transforms the arguments before it looks up the
            // function (transformFuncCall, then ParseFuncOrColumn), so an
            // error in an argument comes first.
            bind_list(binding, arguments.arguments, scope, resolver)?;
            return Err(error);
        }
        // SQLite reports this error first, and an error in an argument
        // replaces it (resolve.c walks the arguments after the check).
        report_error(binding, error, resolver)?;
        return bind_list(binding, arguments.arguments, scope, resolver);
    }
    if window {
        return bind_window_call(binding, expr, scope, resolver);
    }
    if let Some(name) = aggregate {
        return bind_aggregate_call(binding, expr, &name, scope, resolver);
    }
    let (parts, _) = function_call_parts(expr);
    let all = parts
        .arguments
        .into_iter()
        .chain(parts.filter)
        .chain(parts.order_by);
    bind_list(binding, all, scope, resolver)
}

/// Binds the window function call `expr`, as SQLite's resolveExprStep with
/// a pWin. Its arguments, FILTER and window cannot call a window function.
/// SQLite computes every window of a query, also one in a clause that it
/// never evaluates (sqlite3WindowRewrite codes the windows of p->pWin), so
/// its expressions are evaluated.
fn bind_window_call(
    binding: &mut NameBinding<'_, '_, '_>,
    expr: &mut Expr,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let components_scope = BindScope {
        allows_windows: false,
        never_evaluated: false,
        ..*scope
    };
    let query = scope
        .query
        .expect("a clause that allows window functions belongs to a query");
    // The parts are taken apart at once, so the borrow of `expr` ends when
    // each list is bound.
    let (
        CallParts {
            arguments,
            order_by,
            filter,
        },
        over,
    ) = function_call_parts(expr);
    bind_list(binding, arguments, &components_scope, resolver)?;
    bind_list(binding, order_by, &components_scope, resolver)?;
    if binding.error.is_none() {
        let named_window = match over.as_deref() {
            Some(ast::Over::Name(name)) => Some(name),
            Some(ast::Over::Window(window)) => window.base.as_ref(),
            None => None,
        };
        if let Some(name) = named_window {
            bind_named_window(binding, &query.windows, name, &components_scope, resolver)?;
        }
        if let Some(ast::Over::Window(window)) = over {
            bind_list(
                binding,
                window.partition_by.iter_mut().map(|e| &mut **e),
                &components_scope,
                resolver,
            )?;
            bind_list(
                binding,
                window.order_by.iter_mut().map(|c| &mut *c.expr),
                &components_scope,
                resolver,
            )?;
            if let Some(frame) = &mut window.frame_clause {
                replace_offsets_that_are_not_constant(frame)?;
            }
        }
    }
    bind_list(binding, filter.into_iter(), &components_scope, resolver)?;
    if binding.error.is_some() {
        return Ok(());
    }
    let mut linked = query.windows.borrow_mut();
    let (windows, named_windows) = &mut *linked;
    if let Err(error) = link_window_function(Some(windows), named_windows, resolver, expr) {
        report_error(binding, error, resolver)?;
    }
    Ok(())
}

/// Binds the PARTITION BY and ORDER BY of the named window `name`, which a
/// window function call uses, when no call bound them before. SQLite copies
/// the named window into each call that uses it, and resolves the copy with
/// the window of the call (sqlite3WindowUpdate, resolve.c:1315-1318), so
/// errors in it come in the order of the calls.
fn bind_named_window(
    binding: &mut NameBinding<'_, '_, '_>,
    windows: &std::cell::RefCell<(
        Vec<crate::translate::plan::Window>,
        Vec<crate::translate::plan::NamedWindowDef>,
    )>,
    name: &ast::Name,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let name = normalize_ident(resolver.schema().ident_rules(), name.as_str());
    // The terms are taken out of the list while they are bound, so that no
    // borrow of `windows` is held during the binding.
    let Some(mut bound) = windows
        .borrow_mut()
        .1
        .iter_mut()
        .rfind(|def| def.name == name)
        .filter(|def| !def.names_bound)
        .and_then(|def| {
            def.names_bound = true;
            def.bound.take()
        })
    else {
        return Ok(());
    };
    bind_list(binding, bound.partition_by.iter_mut(), scope, resolver)?;
    bind_list(
        binding,
        bound.order_by.iter_mut().map(|(expr, _, _)| expr),
        scope,
        resolver,
    )?;
    let mut windows = windows.borrow_mut();
    let def = windows
        .1
        .iter_mut()
        .rfind(|def| def.name == name)
        .expect("the named window is still in the list");
    def.bound = Some(bound);
    if let Some(frame) = &mut def.user_frame_clause {
        replace_offsets_that_are_not_constant(frame)?;
    }
    Ok(())
}

/// Replaces each frame offset that is not a constant with NULL, as SQLite does when it reads the
/// statement (window.c, sqlite3WindowOffsetExpr). Names are not looked up first, so `ROWS nosuch
/// PRECEDING` is not a "no such column" error. The NULL is an error when the first partition
/// starts, so a query without rows does not fail. An offset that stays has no names to bind.
fn replace_offsets_that_are_not_constant(frame: &mut ast::FrameClause) -> Result<()> {
    for offset in frame.offsets_mut() {
        if !is_constant_frame_offset(offset)? {
            *offset = Expr::Literal(ast::Literal::Null);
        }
    }
    Ok(())
}

/// Whether SQLite reads a frame offset as a constant (expr.c, exprNodeIsConstant).
/// `Expr::is_constant` does not work here: it needs names that are already looked up, and it
/// accepts function calls. To SQLite, `LIKE`, `->` and `CURRENT_TIME` are function calls too.
/// `new.a` in a trigger is a column, not a parameter.
fn is_constant_frame_offset(offset: &Expr) -> Result<bool> {
    let mut is_constant = true;
    walk_expr(offset, &mut |node| {
        is_constant &= match node {
            Expr::Literal(literal) => !literal.varies_between_statements(),
            Expr::Parameter(parameter) => {
                !matches!(parameter.kind, ast::ParameterKind::CallerColumn { .. })
            }
            Expr::Binary(_, operator, _) => !matches!(
                operator,
                ast::Operator::ArrowRight | ast::Operator::ArrowRightShift
            ),
            Expr::Between { .. }
            | Expr::Case { .. }
            | Expr::Cast { .. }
            | Expr::Collate(..)
            | Expr::InList { .. }
            | Expr::IsNull(_)
            | Expr::NotNull(_)
            | Expr::Parenthesized(_)
            | Expr::Unary(..) => true,
            _ => false,
        };
        Ok(WalkControl::Continue)
    })?;
    Ok(is_constant)
}

/// Binds the aggregate call `expr`, which `scope` allows. The query that
/// computes it is decided here, as SQLite's resolveExprStep does: the nearest
/// query whose column its arguments read, or its own query.
fn bind_aggregate_call(
    binding: &mut NameBinding<'_, '_, '_>,
    expr: &mut Expr,
    name: &str,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let reads = std::cell::RefCell::new(SubqueryOuterReads::default());
    // The query that computes the aggregate evaluates its arguments.
    let arguments_scope = BindScope {
        allows_aggregates: false,
        allows_windows: false,
        outer_reads: Some(&reads),
        never_evaluated: false,
        ..*scope
    };
    let subqueries_before = scope
        .query
        .map_or(0, |query| query.subqueries.borrow().len());
    // The parts are taken apart at once, so the borrow of `expr` ends when
    // each list is bound.
    let (
        CallParts {
            arguments,
            order_by,
            filter,
        },
        _,
    ) = function_call_parts(expr);
    bind_list(binding, arguments, &arguments_scope, resolver)?;
    bind_list(binding, order_by, &arguments_scope, resolver)?;
    bind_list(binding, filter.into_iter(), &arguments_scope, resolver)?;
    if binding.error.is_some() {
        return Ok(());
    }
    let reads = reads.into_inner();
    let owner = reads.column_depth.unwrap_or(0);
    let owner_clause = match add_aggregate_of_query(expr, name, scope, owner, resolver) {
        Ok(owner_clause) => owner_clause,
        Err(error) => {
            report_error(binding, error, resolver)?;
            return Ok(());
        }
    };
    if owner > 0 {
        move_argument_subqueries(binding, scope, owner_clause, subqueries_before)?;
        *expr = Expr::AggregateOfEnclosingQuery {
            call: Box::new(std::mem::take(expr)),
            queries_out: owner,
        };
    }
    Ok(())
}

/// Moves the subqueries in an aggregate's arguments to the query that computes it, when that is an
/// outer query. `subqueries_before` is the subquery count before the arguments.
fn move_argument_subqueries(
    binding: &mut NameBinding<'_, '_, '_>,
    scope: &BindScope<'_>,
    owner_clause: &BindScope<'_>,
    subqueries_before: usize,
) -> Result<()> {
    if let (Some(query), Some(owner_query)) = (scope.query, owner_clause.query) {
        let moved = query.subqueries.borrow_mut().split_off(subqueries_before);
        query
            .first_scalar_subqueries
            .borrow_mut()
            .retain(|(_, _, id)| moved.iter().all(|m| m.internal_id != *id));
        for mut subquery in moved {
            subquery.same_query = None;
            subquery.origin = owner_clause.clause;
            if let crate::translate::plan::SubqueryState::Unevaluated { plan: Some(plan) } =
                &subquery.state
            {
                // This query reads the aggregate, so it still reads the outer tables that the
                // subquery reads, as SQLite marks with NC_VarSelect.
                if let Some(tables) = binding.tables.as_deref_mut() {
                    for_each_outer_read(plan, &mut |read| {
                        if let Some(table) =
                            tables.find_outer_query_ref_by_internal_id_mut(read.internal_id)
                        {
                            table.col_used_mask.union_with(&read.col_used_mask)?;
                            table.rowid_referenced |= read.rowid_referenced;
                        }
                        Ok(())
                    })?;
                }
            }
            owner_query.subqueries.borrow_mut().push(subquery);
        }
    }
    Ok(())
}

/// Keeps `error` as the error of the binding. SQLite goes on and binds the
/// rest of the expression, and a later error replaces this one. With a dialect
/// whose binding stops at the first error, it returns `error`.
fn report_error(
    binding: &mut NameBinding<'_, '_, '_>,
    error: LimboError,
    resolver: &Resolver<'_>,
) -> Result<()> {
    if resolver.facts().names.binding_stops_at_first_error {
        return Err(error);
    }
    binding.error = Some(error);
    Ok(())
}

/// Counts the columns that `expr` reads for the aggregate calls around it, as
/// sqlite3ReferencesSrcList: these columns decide which query computes an
/// aggregate call. A column read here counts for each aggregate call around
/// this expression, in this query and in the enclosing queries.
fn count_column_reads(
    expr: &Expr,
    tables: Option<&TableReferences>,
    scope: &BindScope<'_>,
) -> Result<()> {
    let Some(tables) = tables else {
        return Ok(());
    };
    walk_expr(expr, &mut |read: &Expr| -> Result<WalkControl> {
        let (Expr::Column { table, .. } | Expr::RowId { table, .. }) = read else {
            return Ok(WalkControl::Continue);
        };
        // sqlite3ReferencesSrcList looks only in FROM clauses, so a read of a
        // pseudo table (NC_UUpsert, NC_UBaseReg) does not move an aggregate
        // call out of its query.
        if std::iter::successors(Some(scope), |scope| scope.parent)
            .any(|scope| scope.pseudo_tables.contains(table))
        {
            return Ok(WalkControl::Continue);
        }
        let depth = tables
            .find_outer_query_ref_by_internal_id(*table)
            .map_or(0, |outer| outer.scope_depth + 1);
        add_read_to_aggregate_calls(scope, depth);
        Ok(WalkControl::Continue)
    })?;
    Ok(())
}

/// Binds the node `expr`, which is not a function call: a subquery, a name,
/// or another node, whose children the walk binds next.
fn bind_node(
    binding: &mut NameBinding<'_, '_, '_>,
    expr: &mut Expr,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
) -> Result<WalkControl> {
    let excluded = scope.hidden_tables;
    if let Some(kind) = scope.self_reference {
        check_schema_expr_node(expr, kind, scope.stored_schema, resolver)?;
    }
    let NameBinding {
        tables: referenced_tables,
        subquery_context,
        ..
    } = binding;
    match expr {
        // Policy scalar SELECTs are bound in their own scope by bind_policy_expr.
        Expr::Subquery(_)
            if matches!(scope.self_reference, Some(SelfReference::RowSecurityPolicy)) =>
        {
            return Ok(WalkControl::SkipChildren)
        }
        expr if expr.is_subquery() => {
            let Some((binder, connection)) = subquery_context.as_mut() else {
                crate::turso_assert_unreachable!("subquery reached a binder that cannot plan it");
            };
            bind_subquery(
                expr,
                referenced_tables.as_deref_mut(),
                scope,
                resolver,
                binder,
                connection,
            )?;
        }
        Expr::Id(_) => {
            return bind_id(
                expr,
                referenced_tables,
                subquery_context,
                excluded,
                scope,
                resolver,
            );
        }
        Expr::Qualified(..) => {
            return bind_qualified(expr, referenced_tables, scope, resolver);
        }
        Expr::DoublyQualified(..) => {
            return bind_doubly_qualified(expr, referenced_tables, excluded, scope, resolver);
        }
        // INSERT replaces a DEFAULT in VALUES with the column's default
        // before binding, so any DEFAULT left is misplaced.
        Expr::Default => {
            crate::bail_parse_error!("DEFAULT is only valid in INSERT VALUES");
        }
        _ => {}
    }
    Ok(WalkControl::Continue)
}

/// Binds an unqualified name for [bind_node].
#[inline(never)]
fn bind_id(
    expr: &mut Expr,
    referenced_tables: &mut Option<&mut TableReferences>,
    subquery_context: &mut Option<(&mut BindContext<'_>, &Arc<crate::Connection>)>,
    excluded: &[TableInternalId],
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
) -> Result<WalkControl> {
    let Expr::Id(id) = expr else {
        unreachable!("bind_node calls bind_id for this kind of expression");
    };
    crate::stack::trace_stack!("bind_id");
    let Some(referenced_tables) = referenced_tables else {
        return Err(resolver.catalog.dialect.refusal_error(
            crate::dialect::Refusal::MissingColumn {
                table: None,
                column: id.as_str(),
            },
        ));
    };
    // The key borrows the name when the name is already in key form.
    let normalized_id = resolver.schema().ident_rules().key(id.as_str());

    let mut named_result_column = None;
    if scope.aliases_before_columns {
        named_result_column =
            find_result_column(scope, referenced_tables, &normalized_id, resolver)?;
    }
    if named_result_column.is_none() {
        let joined_tables = referenced_tables.joined_tables();
        // First check joined tables
        if let Some(resolved_column) = resolve_unqualified_column_except(
            joined_tables,
            id.as_str(),
            excluded,
            Some(&*resolver.catalog.dialect),
        )? {
            *expr = resolved_column.expr;
            // FULL JOIN can make the merged value read several table columns.
            for (table_id, column_index) in resolved_column.source_columns {
                referenced_tables.mark_column_used(table_id, column_index);
            }
            return Ok(WalkControl::Continue);
        }

        // No real column matched. SQLite tries rowid names before outer scopes.
        let names_rowid = scope.self_reference.is_none_or(SelfReference::names_rowid);
        for joined_table in joined_tables.iter().filter(|_| names_rowid) {
            if let Table::BTree(btree) = &joined_table.table {
                if let Some(row_id_expr) = parse_row_id(
                    &*resolver.catalog.dialect,
                    &normalized_id,
                    joined_tables[0].internal_id,
                    || joined_tables.len() != 1,
                )? {
                    if !btree.has_rowid {
                        crate::bail_error!(UndefinedColumn, "no such column: {}", id.as_str());
                    }
                    referenced_tables.select_rowid(joined_tables[0].internal_id);
                    *expr = row_id_expr;
                    return Ok(WalkControl::Continue);
                }
            } else if let Table::Virtual(_) = &joined_table.table {
                if let Some(row_id_expr) = parse_row_id(
                    &*resolver.catalog.dialect,
                    &normalized_id,
                    joined_tables[0].internal_id,
                    || joined_tables.len() != 1,
                )? {
                    referenced_tables.select_rowid(joined_tables[0].internal_id);
                    *expr = row_id_expr;
                    return Ok(WalkControl::Continue);
                }
            }
        }

        // Like SQLite, this query's own aliases come after its columns, unless
        // the clause names aliases first, and before the enclosing queries.
        if !scope.aliases_before_columns {
            named_result_column =
                find_result_column(scope, referenced_tables, &normalized_id, resolver)?;
        }
    }

    if let Some(result_column) = named_result_column {
        // Like SQLite's lookupName. It reports both errors,
        // and the last one wins.
        if !scope.allows_windows && contains_over_clause(&result_column.expr) {
            return Err(resolver.catalog.dialect.refusal_error(
                crate::dialect::Refusal::WindowCallNotAllowed {
                    alias: Some(&normalized_id),
                    clause: scope.clause_name(),
                },
            ));
        }
        if !scope.allows_aggregates && result_column.contains_aggregates {
            crate::bail_parse_error!("misuse of aliased aggregate {}", normalized_id);
        }
        *expr = result_column.expr.clone();
        if scope.output_name_clause.is_some() {
            if scope.clause == SubqueryOrigin::SelectGroupBy {
                let query = scope.query.expect("a GROUP BY clause belongs to a query");
                check_result_column_reads_no_aggregate(expr, query)?;
            }
        } else {
            copy_subqueries(
                expr,
                scope,
                Some(referenced_tables),
                resolver,
                subquery_context,
            )?;
        }
        return Ok(WalkControl::SkipChildren);
    }

    // Then check the enclosing queries, nearest first.
    // Normally finding multiple matches for a non-qualified column is an error (column x is ambiguous)
    // but in the case of subqueries, the inner query takes precedence.
    // For example:
    // SELECT * FROM t WHERE x = (SELECT x FROM t2)
    // In this case, there is no ambiguity:
    // - x in the outer query refers to t.x,
    // - x in the inner query refers to t2.x.
    //
    // Ambiguity is only checked within the same scope depth. Once a match
    // is found at depth N, deeper scopes (N+1, N+2, ...) are not checked.
    if let Some((resolved_column, alias_depth)) =
        resolve_unqualified_outer_name(referenced_tables, scope, &normalized_id, resolver)?
    {
        *expr = resolved_column.expr;
        for (table_id, column_index) in resolved_column.source_columns {
            referenced_tables.mark_column_used(table_id, column_index);
        }
        if let Some(depth) = alias_depth {
            copy_subqueries(
                expr,
                scope,
                Some(referenced_tables),
                resolver,
                subquery_context,
            )?;
            // Like SQLite's resolveAlias with incrAggFunctionDepth,
            // the query of the alias computes the aggregates of
            // the copy. They are bound, so their arguments are
            // not walked again.
            // When a FROM clause is between them, the depth that
            // incrAggFunctionDepth gives the copy is less than the
            // real depth (resolve.c:1338 adds nNestedSelect, the alias
            // copy does not). No query computes the aggregate, and
            // SQLite reports misuse when it codes the copy
            // (expr.c:5087).
            let crosses_from_clause = std::iter::successors(scope.parent, |clause| clause.parent)
                .take(depth)
                .any(|clause| clause.nested_from_clause);
            walk_expr_mut(expr, &mut |copy: &mut Expr| -> Result<WalkControl> {
                let Some(name) = aggregate_call_name(copy, resolver) else {
                    return Ok(WalkControl::Continue);
                };
                if crosses_from_clause {
                    hold_misused_aggregate(scope, name);
                    return Ok(WalkControl::SkipChildren);
                }
                add_aggregate_of_query(copy, name, scope, depth, resolver)?;
                *copy = Expr::AggregateOfEnclosingQuery {
                    call: Box::new(std::mem::take(copy)),
                    queries_out: depth,
                };
                Ok(WalkControl::SkipChildren)
            })?;
        }
        return Ok(WalkControl::Continue);
    }

    // SQLite DQS misfeature: double-quoted identifiers fall back to string literals
    // when DQS is enabled for DML statements. SQLite always does it in a
    // stored schema expression, and in a new one when DQS is enabled for
    // DDL, its library default (resolve.c areDoubleQuotedStringsEnabled).
    // Turso has no DDL setting, so a schema expression always does it.
    if id.quoted_with('"') && (scope.self_reference.is_some() || resolver.dqs_dml.is_enabled()) {
        *expr = Expr::Literal(ast::Literal::String(id.as_literal()));
        Ok(WalkControl::Continue)
    } else {
        let missing_column = crate::dialect::Refusal::MissingColumn {
            table: None,
            column: id.as_str(),
        };
        let dialect = &resolver.catalog.dialect;
        if names_a_table(referenced_tables, &normalized_id, excluded) {
            dialect.checks().check_whole_row_reference(missing_column)?;
            if let Some(row) = whole_row(&normalized_id, referenced_tables, excluded, resolver)? {
                *expr = row;
                return Ok(WalkControl::SkipChildren);
            }
        }
        Err(dialect.refusal_error(missing_column))
    }
}

/// Whether `name` names a table of the query or of an enclosing query, except `excluded`.
fn names_a_table(tables: &TableReferences, name: &str, excluded: &[TableInternalId]) -> bool {
    joined_tables_named(tables, name, excluded).next().is_some()
        || outer_tables_named(tables, name).next().is_some()
}

/// Binds a name qualified by a table for [bind_node].
#[inline(never)]
fn bind_qualified(
    expr: &mut Expr,
    referenced_tables: &mut Option<&mut TableReferences>,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
) -> Result<WalkControl> {
    let Expr::Qualified(tbl, id) = expr else {
        unreachable!("bind_node calls bind_qualified for this kind of expression");
    };
    crate::stack::trace_stack!("bind_qualified");
    // In SQLite, a qualifier without the requested column does
    // not hide a matching column in an outer scope.
    tracing::debug!("bind_and_rewrite_expr({:?}, {:?})", tbl, id);
    let Some(referenced_tables) = referenced_tables else {
        return Err(resolver.catalog.dialect.refusal_error(
            crate::dialect::Refusal::MissingColumn {
                table: Some(tbl.as_str()),
                column: id.as_str(),
            },
        ));
    };
    // A key borrows the name when the name is already in key form.
    let rules = resolver.schema().ident_rules();
    let normalized_table_name = rules.key(tbl.as_str());
    let normalized_id = rules.key(id.as_str());

    let qualified_match = resolve_qualified_name(
        referenced_tables,
        resolver,
        None,
        &normalized_table_name,
        &normalized_id,
        scope,
    )?;

    // --- Error reporting. ---
    if matches!(qualified_match, QualifiedNameMatch::NoTable) {
        return Err(resolver.catalog.dialect.refusal_error(
            crate::dialect::Refusal::UnknownQualifier {
                table: tbl.as_str(),
                column: id.as_str(),
            },
        ));
    }
    match qualified_match {
        QualifiedNameMatch::Found(table_id, column) => {
            if let Some(kind) = scope.self_reference {
                kind.refuse_qualified(column, &format!("{tbl}.{id}"))?;
            }
            bind_qualified_name(expr, referenced_tables, table_id, column)
        }
        QualifiedNameMatch::Ambiguous => {
            return Err(resolver.catalog.dialect.refusal_error(
                crate::dialect::Refusal::AmbiguousColumn {
                    table: Some(tbl.as_str()),
                    column: id.as_str(),
                },
            ))
        }
        QualifiedNameMatch::NoColumn => {
            let missing_column = crate::dialect::Refusal::MissingColumn {
                table: Some(tbl.as_str()),
                column: id.as_str(),
            };
            let dialect = &resolver.catalog.dialect;
            if id.as_str() != "*" {
                return Err(dialect.refusal_error(missing_column));
            }
            dialect.checks().check_whole_row_reference(missing_column)?;
            let row = whole_row(
                &normalized_table_name,
                referenced_tables,
                scope.hidden_tables,
                resolver,
            )?;
            let Some(row) = row else {
                return Err(dialect.refusal_error(missing_column));
            };
            *expr = row;
            return Ok(WalkControl::SkipChildren);
        }
        QualifiedNameMatch::NoTable => unreachable!("handled above"),
    }
    Ok(WalkControl::Continue)
}

/// The row of the table `name` of the query as one value ([ast::Unresolved::WholeRow]). The
/// tables of the enclosing queries come after those of the query, and the nearest query comes
/// first. None when no table has the name.
fn whole_row(
    name: &str,
    tables: &mut TableReferences,
    excluded: &[TableInternalId],
    resolver: &Resolver<'_>,
) -> Result<Option<Expr>> {
    let (found, second) = {
        let mut of_query = joined_tables_named(tables, name, excluded);
        let mut of_enclosing_query = outer_tables_named(tables, name);
        match of_query.next() {
            Some(table) => (Some(table), of_query.next()),
            None => (of_enclosing_query.next(), of_enclosing_query.next()),
        }
    };
    if second.is_some() {
        return Err(resolver
            .catalog
            .dialect
            .refusal_error(crate::dialect::Refusal::AmbiguousTable { table: name }));
    }
    let Some((table_id, table, namespace)) = found else {
        return Ok(None);
    };
    if table.parenthesized_join_columns().is_some() {
        // FIXME(pg-composite): the engine reads a join in parentheses as one subquery, which has
        // no row of `u` in `SELECT u FROM t LEFT JOIN (u JOIN v ON ..) ON ..`. PostgreSQL
        // returns the row. The row of a subquery, and one row for each table of the join,
        // replace this refusal.
        return Err(LimboError::NotSupported(
            "the row of a join in parentheses, or of a table in it, is not supported".to_string(),
        ));
    }
    // Each field is the column of this table, also when JOIN USING merges the column with one of
    // another table. Example: `t` of `t FULL JOIN u USING (a)` has `t.a`, not `a`.
    let mut fields = Vec::new();
    let mut colnames = Vec::new();
    let mut columns = Vec::new();
    for (index, column) in table.columns().iter().enumerate() {
        if column.hidden() {
            continue;
        }
        check_column_has_type(table_id, index, Some(tables))?;
        fields.push(Expr::Column {
            database: None,
            table: table_id,
            column: index,
            is_rowid_alias: column.is_rowid_alias(),
        });
        colnames.push(table.column_name_in_query(index).to_string());
        columns.push(index);
    }
    let source = row_source(table, namespace);
    let has_rowid = match table {
        Table::BTree(table) => table.has_rowid,
        Table::Virtual(_) | Table::FromClauseSubquery(_) => true,
        Table::RecursiveCteInput(_) => false,
    };
    for &index in &columns {
        tables.mark_column_used(table_id, index);
    }
    resolver.typing.typer().add_whole_row(table_id, columns);
    // The code of the row reads the row id to see a row that an outer join left out. The read
    // is a child of the node, so that each walk of the expression sees it. For a subquery, the
    // read gives a mark that the loop of the subquery keeps in place of a row id.
    let row_id = has_rowid.then(|| {
        tables.mark_rowid_referenced(table_id);
        Expr::RowId {
            database: None,
            table: table_id,
        }
    });
    Ok(Some(Expr::Unresolved(Box::new(ast::Unresolved::WholeRow(
        ast::WholeRow {
            table: table_id,
            refname: name.to_string(),
            source,
            row_id,
            fields,
            colnames,
        },
    )))))
}

/// The FROM items of the query, except `excluded`, that `name` names. A join in parentheses is
/// one item, which the name of each of its tables names too.
fn joined_tables_named<'t>(
    tables: &'t TableReferences,
    name: &'t str,
    excluded: &'t [TableInternalId],
) -> impl Iterator<Item = (TableInternalId, &'t Table, NamespaceRef)> {
    tables
        .joined_tables()
        .iter()
        .filter(move |table| {
            !excluded.contains(&table.internal_id)
                && has_name_in_query(&table.identifier, &table.table, name)
        })
        .map(|table| (table.internal_id, &table.table, table.namespace))
}

/// The FROM items that `name` names in the nearest enclosing query that has one, as
/// [joined_tables_named] finds those of the query.
fn outer_tables_named<'t>(
    tables: &'t TableReferences,
    name: &'t str,
) -> impl Iterator<Item = (TableInternalId, &'t Table, NamespaceRef)> {
    let named = tables
        .outer_query_refs()
        .iter()
        .filter(move |table| has_name_in_query(&table.identifier, &table.table, name));
    let nearest = named.clone().map(|table| table.scope_depth).min();
    named
        .filter(move |table| Some(table.scope_depth) == nearest)
        .map(|table| (table.internal_id, &table.table, table.namespace))
}

/// Whether `name` names the FROM item `table` with the name `identifier`, or a table of a join
/// in parentheses.
fn has_name_in_query(identifier: &str, table: &Table, name: &str) -> bool {
    identifier == name
        || table.parenthesized_join_columns().is_some_and(|columns| {
            columns
                .iter()
                .any(|column| column.source.matches_table(table.ident_rules(), None, name))
        })
}

/// What `table` reads. `namespace` is the namespace of a table that a database stores.
fn row_source(table: &Table, namespace: NamespaceRef) -> ast::RowSource {
    match table {
        Table::BTree(btree) => ast::RowSource::Stored(ast::StoredTable {
            database: namespace.database_id,
            namespace: namespace.id.as_u32(),
            name: btree.name.as_str().to_string(),
        }),
        Table::Virtual(table) => match &table.vtab_type {
            VirtualTableType::Function(scan) if scan.ordinality => ast::RowSource::Query,
            VirtualTableType::Function(scan) => ast::RowSource::Function(scan.site.result.ty.id),
            VirtualTableType::Pragma(_)
            | VirtualTableType::External(_)
            | VirtualTableType::Internal(_) => ast::RowSource::Virtual(table.name.clone()),
        },
        Table::FromClauseSubquery(_) | Table::RecursiveCteInput(_) => ast::RowSource::Query,
    }
}

/// Binds a name with two qualifiers for [bind_node].
#[inline(never)]
fn bind_doubly_qualified(
    expr: &mut Expr,
    referenced_tables: &mut Option<&mut TableReferences>,
    excluded: &[TableInternalId],
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
) -> Result<WalkControl> {
    let Expr::DoublyQualified(db_name, tbl_name, col_name) = expr else {
        unreachable!("bind_node calls bind_doubly_qualified for this kind of expression");
    };
    crate::stack::trace_stack!("bind_doubly_qualified");
    // Clone the names upfront so we can reassign *expr later
    // without lifetime conflicts.
    let db_name_str = db_name.as_str().to_string();
    let tbl_name_str = tbl_name.as_str().to_string();
    let col_name_str = col_name.as_str().to_string();
    let tbl_name_clone = tbl_name.clone();
    let db_name_clone = db_name.clone();

    let Some(referenced_tables) = referenced_tables else {
        crate::bail_error!(
            UndefinedColumn,
            "no such column: {}.{}.{}",
            db_name_str,
            tbl_name_str,
            col_name_str
        );
    };
    let normalized_col_name = normalize_ident(resolver.schema().ident_rules(), &col_name_str);

    // `a.b.c` names column c of table b of database a.
    let qualified_name = ast::QualifiedName {
        namespace: Some(db_name_clone),
        name: tbl_name_clone,
        alias: None,
    };
    let db_resolution = resolver.resolve_namespace(&qualified_name);

    if let Ok(namespace) = db_resolution.as_ref() {
        match resolve_qualified_name(
            referenced_tables,
            resolver,
            Some(*namespace),
            &tbl_name_str,
            &normalized_col_name,
            scope,
        )? {
            // SQLite finds a pseudo table only by an
            // unqualified table name (resolve.c lookupName).
            QualifiedNameMatch::Found(table_id, column)
                if !std::iter::successors(Some(scope), |s| s.parent)
                    .any(|s| s.pseudo_tables.contains(&table_id)) =>
            {
                if let Some(kind) = scope.self_reference {
                    kind.refuse_qualified(
                        column,
                        &format!("{db_name_str}.{tbl_name_str}.{col_name_str}"),
                    )?;
                }
                bind_qualified_name(expr, referenced_tables, table_id, column);
                return Ok(WalkControl::Continue);
            }
            QualifiedNameMatch::Found(..) | QualifiedNameMatch::NoColumn => {
                crate::bail_error!(
                    UndefinedColumn,
                    "no such column: {}.{}.{}",
                    db_name_str,
                    tbl_name_str,
                    col_name_str
                )
            }
            QualifiedNameMatch::Ambiguous => crate::bail_error!(
                AmbiguousColumn,
                "ambiguous column name: {}.{}.{}",
                db_name_str,
                tbl_name_str,
                col_name_str
            ),
            QualifiedNameMatch::NoTable => {}
        }
    }

    let mut resolved_as_db_table_col = false;
    if let Ok(namespace) = db_resolution {
        let table = resolver.with_schema(namespace.database_id, |schema| {
            schema.get_table(namespace.id, &tbl_name_str)
        });

        if let Some(table) = table {
            let col_idx = table.columns().iter().position(|c| {
                crate::schema::ident::same(
                    resolver.schema().ident_rules(),
                    &c.name,
                    &normalized_col_name,
                )
            });

            if let Some(col_idx) = col_idx {
                let col = table.columns().get(col_idx).unwrap();
                let is_rowid_alias = col.is_rowid_alias();
                let normalized_tbl_name =
                    normalize_ident(resolver.schema().ident_rules(), &tbl_name_str);
                let matching_tbl = referenced_tables
                    .find_table_and_internal_id_by_identifier(&normalized_tbl_name)
                    .filter(|(tbl_id, _)| !excluded.contains(tbl_id));

                if let Some((tbl_id, _)) = matching_tbl {
                    *expr = Expr::Column {
                        database: None,
                        table: tbl_id,
                        column: col_idx,
                        is_rowid_alias,
                    };
                    referenced_tables.mark_column_used(tbl_id, col_idx);
                    resolved_as_db_table_col = true;
                } else {
                    // Table exists in database but not in FROM clause
                    return Err(LimboError::UndefinedTable(format!(
                        "table {normalized_tbl_name} is not in FROM clause — \
                         cross-database column references require the table to be explicitly joined"
                    )));
                }
            }
        }
    }
    if !resolved_as_db_table_col {
        return Err(LimboError::UndefinedColumn(format!(
            "no such column: {db_name_str}.{tbl_name_str}.{col_name_str}"
        )));
    }
    Ok(WalkControl::Continue)
}

/// Expands the * of a call of a function that takes each column of the
/// tables as a key and a value, such as json_object(*).
fn expand_star_arguments(
    expr: &mut Expr,
    referenced_tables: &mut Option<&mut TableReferences>,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let Expr::FunctionCallStar {
        name,
        filter_over,
        schema_expr,
    } = expr
    else {
        return Ok(());
    };
    // For functions that need star expansion (json_object, jsonb_object),
    // expand the * to all columns from the referenced tables as key-value pairs
    // This needs to happen during bind/rewrite so WHERE clauses can use these functions
    if let Some(referenced_tables) = referenced_tables {
        if let Ok(Some(func)) = Func::resolve_function(name.as_str(), 0) {
            if func.needs_star_expansion() {
                // Only expand if there are actual tables - otherwise leave as
                // FunctionCallStar so translate_expr can generate the error
                if !referenced_tables.joined_tables().is_empty() {
                    // Take the same columns as SELECT *, so a USING or
                    // NATURAL column appears once and a duplicate table
                    // is ambiguous.
                    let mut star_columns = Vec::new();
                    expand_star(referenced_tables, &mut star_columns, false, resolver)?;
                    resolver
                        .typing
                        .check_star_columns_have_types(&star_columns, referenced_tables)?;
                    let mut args: Vec<Box<ast::Expr>> = Vec::new();
                    for column in star_columns {
                        let ast::ResultColumn::Expr(column_expr, Some(ast::As::As(column_name))) =
                            column
                        else {
                            unreachable!("star expansion names every column");
                        };
                        args.push(Box::new(ast::Expr::Literal(ast::Literal::String(format!(
                            "'{}'",
                            column_name.as_str()
                        )))));
                        args.push(column_expr);
                    }

                    // Replace FunctionCallStar with expanded FunctionCall
                    *expr = ast::Expr::FunctionCall {
                        name: name.clone(),
                        distinctness: None,
                        args,
                        filter_over: filter_over.clone(),
                        order_by: vec![],
                        within_group: vec![],
                        schema_expr: *schema_expr,
                    };
                }
            }
        }
    }
    Ok(())
}

/// The error for a call of a function that does not exist, a call with the
/// wrong number of arguments, a FILTER, OVER or ORDER BY that the function
/// cannot take, or a second argument of likelihood() that is not a constant
/// between 0.0 and 1.0. SQLite reports these when it resolves
/// names (resolve.c:1109, resolveExprStep for TK_FUNCTION), so also in an
/// expression that is never evaluated, such as a result column of EXISTS.
/// In the stored schema (`stored_schema`), a function that does not exist
/// is not an error, as in SQLite while init.busy is set, but FILTER, OVER and
/// ORDER BY on it are.
fn function_call_error(
    expr: &Expr,
    stored_schema: bool,
    resolver: &Resolver<'_>,
) -> Option<LimboError> {
    let (name, args, filter_over, has_order_by, within_group) = match expr {
        Expr::FunctionCall {
            name,
            args,
            filter_over,
            order_by,
            within_group,
            distinctness: _distinctness,
            schema_expr: _schema_expr,
        } => (
            name,
            args.as_slice(),
            filter_over,
            !order_by.is_empty(),
            !within_group.is_empty(),
        ),
        Expr::FunctionCallStar {
            name,
            filter_over,
            schema_expr: _schema_expr,
        } => (name, &[][..], filter_over, false, false),
        _ => return None,
    };
    if let Err(error) = validate_function_tail(
        name.as_str(),
        args.len(),
        filter_over,
        has_order_by,
        &resolver.catalog,
    ) {
        return Some(error);
    }
    // add_aggregate reports an ordered-set aggregate that does not exist.
    if within_group {
        return None;
    }
    match resolver.resolve_function(name.as_str(), args.len()) {
        Err(error) => Some(error),
        Ok(None) if stored_schema => refused_clause(
            false,
            filter_over.filter_clause.is_some(),
            filter_over.over_clause.is_some(),
            has_order_by,
        )
        .map(|clause| LimboError::InvalidFunctionType {
            name: name.as_str().to_string(),
            clause,
        }),
        Ok(None) => Some(LimboError::UndefinedFunction(format!(
            "no such function: {}",
            name.as_str()
        ))),
        Ok(Some(Func::Scalar(ScalarFunc::Likelihood))) => likelihood_probability_error(&args[1]),
        Ok(Some(_)) => None,
    }
}

/// The error for `probability`, the second argument of likelihood(), when it
/// is not a constant between 0.0 and 1.0.
fn likelihood_probability_error(probability: &Expr) -> Option<LimboError> {
    (!is_probability(probability)).then(|| {
        LimboError::ParseError(
            "second argument to likelihood() must be a constant between 0.0 and 1.0".to_string(),
        )
    })
}

/// Whether `expr` is a constant that SQLite's exprProbability accepts: a
/// floating point literal between 0.0 and 1.0, not an integer.
fn is_probability(expr: &Expr) -> bool {
    match unwrap_parens(expr) {
        Ok(Expr::Literal(ast::Literal::Numeric(value))) => matches!(
            parse_numeric_literal(value),
            Ok(Value::Numeric(Numeric::Float(probability)))
                if (0.0..=1.0).contains(&f64::from(probability))
        ),
        _ => false,
    }
}

/// Refuses what an expression of `kind` cannot have, as SQLite's
/// resolveExprStep does with notValidImpl. A database name before a column of
/// a CHECK constraint or of a partial index WHERE clause is dropped, as
/// SQLite's lookupName ignores it.
fn check_schema_expr_node(
    expr: &mut Expr,
    kind: SelfReference,
    stored_schema: bool,
    resolver: &Resolver<'_>,
) -> Result<()> {
    if let Expr::DoublyQualified(_, table, column) = expr {
        if matches!(
            kind,
            SelfReference::Check | SelfReference::PartialIndexWhere
        ) {
            *expr = Expr::Qualified(table.clone(), column.clone());
            return Ok(());
        }
    }
    let expr: &Expr = expr;
    not_valid_in_schema(expr, kind, &|name, argc| {
        let func = resolver.catalog.resolve_function(name, argc)?;
        if func.is_none() && !stored_schema {
            crate::bail_error!(UndefinedFunction, "no such function: {name}");
        }
        Ok(func)
    })
}

/// Refuses `expr`, one node of a schema expression of `kind`, as SQLite's
/// notValidImpl does. `resolve_function` finds a called function; a function
/// that it does not find is not refused here.
fn not_valid_in_schema(
    expr: &Expr,
    kind: SelfReference,
    resolve_function: &dyn Fn(&str, usize) -> Result<Option<Func>>,
) -> Result<()> {
    let place = match kind {
        SelfReference::Check => "CHECK constraints",
        SelfReference::PartialIndexWhere => "partial index WHERE clauses",
        SelfReference::IndexExpression => "index expressions",
        SelfReference::GeneratedColumn => "generated columns",
        SelfReference::RowSecurityPolicy => return Ok(()),
    };
    // SQLite allows functions such as random() in a CHECK constraint only.
    let deterministic_only = kind != SelfReference::Check;
    let (name, args) = match expr {
        expr if expr.is_subquery() => {
            crate::bail_parse_error!("subqueries prohibited in {place}")
        }
        Expr::Parameter(_) => crate::bail_parse_error!("parameters prohibited in {place}"),
        Expr::Literal(literal) if deterministic_only && literal.varies_between_statements() => {
            crate::bail_parse_error!("non-deterministic functions prohibited in {place}")
        }
        Expr::FunctionCall {
            name,
            args,
            distinctness: _distinctness,
            order_by: _order_by,
            within_group: _within_group,
            filter_over: _filter_over,
            schema_expr: _schema_expr,
        } => (name, args.as_slice()),
        Expr::FunctionCallStar {
            name,
            filter_over: _filter_over,
            schema_expr: _schema_expr,
        } => (name, &[][..]),
        _ => return Ok(()),
    };
    let Some(func) = resolve_function(name.as_str(), args.len())? else {
        return Ok(());
    };
    // An aggregate or a window function is refused as a misuse when it is bound.
    // SQLite marks the date and time functions SQLITE_FUNC_CONSTANT (PURE_DATE in
    // date.c), so resolve.c accepts them here. A call fails only when it reads
    // the clock or the time zone at run time (sqlite3NotPureFunc).
    if deterministic_only
        && !matches!(func, Func::Agg(_) | Func::Window(_))
        && !func.is_deterministic()
        && !matches!(func, Func::Scalar(scalar) if scalar.is_date_time_function())
    {
        crate::bail_parse_error!("non-deterministic functions prohibited in {place}");
    }
    Ok(())
}

/// Whether the node `expr` is a call of a window function: a call with an
/// OVER clause, or a call of a function that only runs over a window, such as
/// row_number(). The expressions in the call are not checked.
pub(super) fn is_window_function_call(expr: &Expr, resolver: &Resolver<'_>) -> bool {
    match expr {
        Expr::FunctionCall {
            name,
            args,
            filter_over,
            distinctness: _distinctness,
            order_by: _order_by,
            within_group: _within_group,
            schema_expr: _schema_expr,
        } => {
            filter_over.over_clause.is_some()
                || matches!(
                    resolver.resolve_function(name.as_str(), args.len()),
                    Ok(Some(Func::Window(_)))
                )
        }
        Expr::FunctionCallStar {
            name,
            filter_over,
            schema_expr: _schema_expr,
        } => {
            filter_over.over_clause.is_some()
                || matches!(
                    resolver.resolve_function(name.as_str(), 0),
                    Ok(Some(Func::Window(_)))
                )
        }
        _ => false,
    }
}

/// The expressions of a function call, which [bind_call] binds in the order
/// of SQLite's resolveExprStep.
struct CallParts<'e> {
    /// The arguments. Most calls have one or two, which the list keeps
    /// inline. It takes 24 bytes, as a Vec does.
    arguments: smallvec::SmallVec<[&'e mut Expr; 2]>,
    /// The ORDER BY and WITHIN GROUP expressions.
    order_by: Vec<&'e mut Expr>,
    /// The FILTER expression, if any.
    filter: Option<&'e mut Expr>,
}

/// The expressions of the function call `expr`, and its OVER clause.
fn function_call_parts(expr: &mut Expr) -> (CallParts<'_>, Option<&mut ast::Over>) {
    let (args, filter_over, order_by, within_group) = match expr {
        Expr::FunctionCall {
            args,
            filter_over,
            order_by,
            within_group,
            name: _name,
            distinctness: _distinctness,
            schema_expr: _schema_expr,
        } => (
            args.as_mut_slice(),
            filter_over,
            order_by.as_mut_slice(),
            within_group.as_mut_slice(),
        ),
        Expr::FunctionCallStar {
            filter_over,
            name: _name,
            schema_expr: _schema_expr,
        } => (&mut [][..], filter_over, &mut [][..], &mut [][..]),
        _ => unreachable!("not a function call: {expr:?}"),
    };
    let parts = CallParts {
        arguments: args.iter_mut().map(|arg| &mut **arg).collect(),
        order_by: order_by
            .iter_mut()
            .chain(within_group)
            .map(|c| &mut *c.expr)
            .collect(),
        filter: filter_over.filter_clause.as_deref_mut(),
    };
    (parts, filter_over.over_clause.as_deref_mut())
}

/// Whether `expr` or an expression in it has an OVER clause, as SQLite's
/// EP_Win. Unlike [is_window_function_call], it does not look at which
/// function is called. A call in a subquery does not count, because it belongs to the subquery.
pub(in crate::translate) fn contains_over_clause(expr: &Expr) -> bool {
    let mut found = false;
    let _ = walk_expr(expr, &mut |e: &Expr| -> Result<WalkControl> {
        found |= call_has_over_clause(e) == Some(true);
        Ok(WalkControl::Continue)
    });
    found
}

/// Does this call have OVER? None when `expr` is not a call.
pub(in crate::translate) fn call_has_over_clause(expr: &Expr) -> Option<bool> {
    match expr {
        Expr::FunctionCall { filter_over, .. } | Expr::FunctionCallStar { filter_over, .. } => {
            Some(filter_over.over_clause.is_some())
        }
        Expr::Typed(typed) => match &**typed {
            ast::Typed::Aggregate { .. } => Some(false),
            ast::Typed::WindowFunc { .. } => Some(true),
            _ => None,
        },
        _ => None,
    }
}

/// Adds the aggregate call `expr` to the aggregates of the query `owner`
/// queries out from the query of `scope`, which computes it, as SQLite's
/// analyzeAggregate adds it to the AggInfo of that query, when its clause is
/// one that the query computes aggregates for. Each aggregate call and
/// subquery between them then reads the aggregate.
/// Returns the clause of that query.
fn add_aggregate_of_query<'s>(
    expr: &Expr,
    name: &str,
    scope: &'s BindScope<'s>,
    owner: usize,
    resolver: &Resolver<'_>,
) -> Result<&'s BindScope<'s>> {
    let owner_clause = clause_of_query(scope, owner);
    // Like SQLite's sqlite3Select, a query computes only the aggregates of its
    // result columns, ORDER BY and HAVING (sqlite3ExprAnalyzeAggList). The
    // code that reads another one reports the misuse.
    match owner_clause.clause {
        _ if owner_clause.computes_aggregates => {}
        // SQLite also reports an aggregate in GROUP BY at once.
        clause
            if clause == SubqueryOrigin::SelectGroupBy
                || resolver.facts().names.binding_stops_at_first_error =>
        {
            return Err(resolver.catalog.dialect.refusal_error(
                crate::dialect::Refusal::AggregateNotAllowed {
                    function: name,
                    clause: owner_clause.clause_name(),
                },
            ));
        }
        _ => {
            hold_misused_aggregate(scope, name);
            return Ok(owner_clause);
        }
    }
    let query = owner_clause
        .query
        .expect("a clause whose aggregates its query computes belongs to a query");
    add_aggregate(&mut query.aggregates.borrow_mut(), expr, resolver)?;
    let coded = std::iter::successors(Some(scope), |clause| clause.parent)
        .take(owner + 1)
        .all(|clause| !clause.never_evaluated);
    if !coded {
        return Ok(owner_clause);
    }
    let mut clause = Some(scope);
    for queries_out in 0..=owner {
        let Some(current) = clause else {
            break;
        };
        if let Some(subquery_reads) = current.subquery_reads_aggregate {
            let mut subquery_reads = subquery_reads.borrow_mut();
            let depth = owner - queries_out;
            if subquery_reads
                .aggregate_owner
                .as_ref()
                .is_none_or(|(d, _)| depth < *d)
            {
                subquery_reads.aggregate_owner = Some((depth, name.to_string()));
            }
        }
        clause = current.parent;
    }
    Ok(owner_clause)
}

/// Goes `owner` queries up from `scope` and returns the clause we end up in. 0 is the query we
/// are in, 1 is the query around it. Example: from inside the subquery of `SELECT (SELECT
/// sum(t.a)) FROM t`, 1 gives the select list of the outer query.
fn clause_of_query<'s>(scope: &'s BindScope<'s>, owner: usize) -> &'s BindScope<'s> {
    let mut owner_clause = scope;
    for _ in 0..owner {
        owner_clause = owner_clause
            .parent
            .expect("the query that computes an aggregate encloses the clause");
    }
    owner_clause
}

/// Holds the error for the aggregate call `name` that no query computes, in
/// the query of `scope`, which codes the call. A later one replaces it, as
/// each sqlite3ErrorMsg replaces the message before it. A clause that SQLite
/// does not code holds no error.
fn hold_misused_aggregate(scope: &BindScope<'_>, name: &str) {
    if scope.never_evaluated {
        return;
    }
    let held = scope
        .held_error
        .or_else(|| scope.query.map(|query| &query.codegen_error));
    if let Some(held) = held {
        *held.borrow_mut() = Some(LimboError::MisusedAggregate(format!(
            "misuse of aggregate: {name}()"
        )));
    }
}

/// Binds the SELECT of a subquery expression and replaces the expression with
/// an [Expr::SubqueryResult] that reads the subquery, as SQLite's
/// resolveExprStep binds the Select of TK_SELECT, TK_EXISTS and TK_IN. The
/// subquery goes to `scope.subqueries`. Its result types are known here; its
/// registers and cursor are given when the query is planned, so until then
/// they are 0.
fn bind_subquery(
    expr: &mut Expr,
    referenced_tables: Option<&mut TableReferences>,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
    binder: &mut BindContext<'_>,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    let query = scope
        .query
        .expect("a clause that binds subqueries belongs to a query");
    let subquery_id = binder.table_reference_counter.next();
    // Like SQLite, a subquery in LIMIT or OFFSET cannot name the tables of the
    // queries around it.
    let outer_query_refs = match referenced_tables.as_deref() {
        Some(tables) if scope.clause != SubqueryOrigin::SelectLimitOffset => {
            scope.flatten(tables)?
        }
        _ => crate::alloc::vec![],
    };
    let mut is_array = false;
    let (select, lhs, not_in, is_exists) = match std::mem::take(expr) {
        Expr::Exists(select) => (select, None, false, true),
        Expr::Subquery(select) => (select, None, false, false),
        Expr::Unresolved(node) => {
            let ast::Unresolved::ArraySubLink(select) = *node else {
                unreachable!("only ARRAY(subquery) is an unresolved subquery");
            };
            is_array = true;
            (select, None, false, false)
        }
        Expr::InSelect { lhs, not, rhs } => (rhs, Some(lhs), not, false),
        // SQLite's parser makes `x IN tab(args)` into
        // `x IN (SELECT * FROM tab(args))` (parse.y:1487).
        Expr::InTable {
            lhs,
            not,
            rhs,
            args,
        } => {
            let table = if args.is_empty() {
                ast::SelectTable::Table(*rhs, None, None)
            } else {
                ast::SelectTable::TableCall(*rhs, args, None, None)
            };
            let select = ast::Select {
                with: None,
                body: ast::SelectBody {
                    select: ast::OneSelect::Select {
                        distinctness: None,
                        columns: vec![ast::ResultColumn::Star],
                        from: Some(ast::FromClause {
                            select: Box::new(table),
                            joins: vec![],
                        }),
                        where_clause: None,
                        group_by: None,
                        window_clause: vec![],
                    },
                    compounds: vec![],
                },
                order_by: vec![],
                limit: None,
            };
            (Box::new(select), Some(lhs), not, false)
        }
        _ => unreachable!("only subquery expressions are bound here"),
    };
    // Equal scalar subqueries of one clause share one evaluation. `ARRAY(SELECT x FROM u)` shares
    // none, because its value differs from `(SELECT x FROM u)`.
    let same_query = if lhs.is_none() && !is_exists && !is_array {
        let first = &query.first_scalar_subqueries;
        let found = first
            .borrow()
            .iter()
            .find(|(clause, first, _)| *clause == scope.clause && *first == *select)
            .map(|(_, _, id)| *id);
        if found.is_none() {
            first
                .borrow_mut()
                .push((scope.clause, (*select).clone(), subquery_id));
        }
        found
    } else {
        None
    };
    let volatile_calls_before = resolver.typing.volatile_calls();
    let reads = std::cell::RefCell::new(SubqueryOuterReads::default());
    // Like SQLite's multiSelect, only a UNION ALL codes its arms as EXISTS
    // queries. The other compound operators need the values of the columns.
    let compounds = &select.body.compounds;
    let query_destination = if is_exists
        && compounds
            .iter()
            .all(|compound| compound.operator == ast::CompoundOperator::UnionAll)
        && (compounds.is_empty()
            || resolver
                .catalog
                .dialect
                .exists_drops_result_columns(&crate::dialect::ExistsQuery {
                    set_operation: true,
                    ..Default::default()
                })) {
        crate::translate::plan::QueryDestination::ExistsSubqueryResult { result_reg: 0 }
    } else {
        crate::translate::plan::QueryDestination::Unset
    };
    let plan = crate::translate::select::bind_select_arms(
        select.body.select,
        select.body.compounds,
        select.with,
        select.order_by,
        select.limit,
        resolver,
        binder,
        &outer_query_refs,
        &BindScope {
            subquery_reads_aggregate: Some(&reads),
            ..*scope
        }
        .nested(),
        query_destination,
        connection,
        crate::translate::select::QueryUse::Query,
    )?;
    let column_count = plan.select_result_columns().len();
    resolver.typing.set_subquery_columns(subquery_id, &plan);
    let query_type = if is_exists {
        SubqueryType::Exists { result_reg: 0 }
    } else if is_array {
        resolver.typing.typer();
        SubqueryType::Array { result_reg: 0 }
    } else if plan.result_value_types().is_some() {
        // The typer typed the columns, so no SQLite affinity applies.
        if lhs.is_some() {
            SubqueryType::In {
                cursor_id: 0,
                affinity_str: Arc::default(),
                // The typer writes the comparison when it types the node.
                tests: Vec::new(),
                scan: false,
            }
        } else {
            SubqueryType::RowValue {
                result_reg_start: 0,
                num_regs: column_count,
                column: 0,
                row_count_reg: None,
            }
        }
    } else if lhs.is_some() {
        SubqueryType::In {
            cursor_id: 0,
            affinity_str: Arc::default(),
            tests: Vec::new(),
            scan: false,
        }
    } else {
        // Like SQLite, a compound takes the affinity of its last SELECT.
        let affinities: std::rc::Rc<[_]> = plan
            .select_result_columns()
            .iter()
            .map(|result_col| {
                get_expr_affinity(
                    &result_col.expr,
                    &ExprContext::new(Some(plan.select_table_references()), resolver),
                )
            })
            .collect();
        if let ([affinity], Some(tables)) = (&*affinities, referenced_tables) {
            tables.add_scalar_subquery_affinity(subquery_id, *affinity);
        }
        resolver
            .subqueries
            .insert_row_value(subquery_id, affinities);
        SubqueryType::RowValue {
            result_reg_start: 0,
            num_regs: column_count,
            column: 0,
            row_count_reg: None,
        }
    };
    *expr = Expr::SubqueryResult {
        subquery_id,
        lhs,
        not_in,
        query_type: query_type.clone(),
    };
    query.subqueries.borrow_mut().push(NonFromClauseSubquery {
        internal_id: subquery_id,
        same_query,
        query_type,
        state: crate::translate::plan::SubqueryState::Unevaluated {
            plan: Some(Box::new(plan)),
        },
        correlated: false,
        origin: scope.clause,
        eval_phase: scope.clause.phase_floor(),
        reads_aggregate: reads.into_inner().aggregate_owner,
        calls_volatile: resolver.typing.volatile_calls() > volatile_calls_before,
        preferred_eval_after_table: None,
    });
    Ok(())
}

/// Fails when a GROUP BY term that is a result column has a subquery that reads an aggregate of
/// `query`. The GROUP BY binder does not see the subquery, because the column is bound.
/// Example: `SELECT (SELECT count(t.x)) AS c FROM t GROUP BY c`.
pub(crate) fn check_result_column_reads_no_aggregate(
    expr: &Expr,
    query: &QueryBindContext,
) -> Result<()> {
    let mut reads_aggregate = false;
    walk_expr(expr, &mut |e: &Expr| -> Result<WalkControl> {
        if let Expr::SubqueryResult { subquery_id, .. } = e {
            reads_aggregate |= query.subqueries.borrow().iter().any(|s| {
                s.internal_id == *subquery_id && matches!(s.reads_aggregate, Some((0, _)))
            });
        }
        Ok(WalkControl::Continue)
    })?;
    if reads_aggregate {
        crate::bail_error!(
            MisusedAggregate,
            "aggregate functions are not allowed in the GROUP BY clause"
        );
    }
    Ok(())
}

/// Gives each subquery in `value` a copy of its own in the query of `scope`.
/// `value` is a copy of the value of an alias, or of a call's argument that
/// [substitute_params_in_subqueries] copied into a subquery of the SQL
/// function's body. This is how SQLite's resolveAlias copies the Select of a
/// subquery with sqlite3ExprDup. The copy gets a new id. Its tables keep their
/// ids, as sqlite3SrcListDup keeps iCursor: the copies are evaluated one after
/// another and can share cursors.
fn copy_subqueries(
    value: &mut Expr,
    scope: &BindScope<'_>,
    mut referenced_tables: Option<&mut TableReferences>,
    resolver: &Resolver<'_>,
    subquery_context: &mut Option<(&mut BindContext<'_>, &Arc<crate::Connection>)>,
) -> Result<()> {
    walk_expr_mut(value, &mut |expr: &mut Expr| -> Result<WalkControl> {
        let Expr::SubqueryResult { subquery_id, .. } = expr else {
            return Ok(WalkControl::Continue);
        };
        let (binder, _) = subquery_context
            .as_mut()
            .expect("a clause that names an alias with a subquery binds subqueries");
        // The subquery belongs to the query of `scope` or to one around it.
        let (depth, mut copy) = std::iter::successors(Some(scope), |clause| clause.parent)
            .enumerate()
            .find_map(|(depth, clause)| {
                let subqueries = clause.query?.subqueries.borrow();
                let subquery = subqueries.iter().find(|s| s.internal_id == *subquery_id)?;
                Some((depth, subquery.clone()))
            })
            .expect("a copied subquery is in the list of the query that it was written in");
        let copy_id = binder.table_reference_counter.next();
        if let Some(affinities) = resolver.subqueries.row_value(*subquery_id) {
            if let ([affinity], Some(tables)) = (&*affinities, referenced_tables.as_deref_mut()) {
                tables.add_scalar_subquery_affinity(copy_id, *affinity);
            }
            resolver.subqueries.insert_row_value(copy_id, affinities);
        }
        // The typer reads the copy's column types by its id.
        resolver.typing.copy_subquery_columns(*subquery_id, copy_id);
        copy.internal_id = copy_id;
        copy.same_query = None;
        copy.origin = scope.clause;
        copy.eval_phase = scope.clause.phase_floor();
        // The copy reads the aggregate in the clause that names the alias,
        // as add_aggregate_of_query does for a subquery written there.
        if let (0, Some((0, _)), SubqueryOrigin::SelectGroupBy) =
            (depth, &copy.reads_aggregate, scope.clause)
        {
            crate::bail_error!(
                MisusedAggregate,
                "aggregate functions are not allowed in the GROUP BY clause"
            );
        }
        if let (true, Some(_)) = (depth > 0, &copy.reads_aggregate) {
            // As sqlite3ReferencesSrcList sees the columns that the copy
            // reads, they count for the aggregate calls around the copy. When
            // a call then moves to the query of the alias, the copy is coded
            // with the arguments of the call, and its code reports the misuse
            // of the aggregate that the copy reads (expr.c, TK_AGG_FUNCTION).
            if let (
                Some(tables),
                crate::translate::plan::SubqueryState::Unevaluated { plan: Some(plan) },
            ) = (referenced_tables.as_deref(), &copy.state)
            {
                for_each_outer_read(plan, &mut |read| {
                    if let Some(outer) =
                        tables.find_outer_query_ref_by_internal_id(read.internal_id)
                    {
                        add_read_to_aggregate_calls(scope, outer.scope_depth + 1);
                    }
                    Ok(())
                })?;
            }
        }
        *subquery_id = copy_id;
        scope
            .query
            .expect("a clause that binds subqueries belongs to a query")
            .subqueries
            .borrow_mut()
            .push(copy);
        Ok(WalkControl::Continue)
    })?;
    Ok(())
}

/// Adds a read of a column of the query `depth` queries out from the query of
/// `scope` to each aggregate call around `scope` whose arguments make the read.
fn add_read_to_aggregate_calls(scope: &BindScope<'_>, depth: usize) {
    let mut clause = Some(scope);
    for queries_out in 0..=depth {
        let Some(current) = clause else {
            break;
        };
        if let Some(outer_reads) = current.outer_reads {
            let mut outer_reads = outer_reads.borrow_mut();
            let depth = depth - queries_out;
            outer_reads.column_depth =
                Some(outer_reads.column_depth.map_or(depth, |d| d.min(depth)));
        }
        clause = current.parent;
    }
}

/// Calls `f` with each table of the enclosing queries that `plan` and the
/// subqueries in it read. The subqueries of a bound subquery are not planned
/// yet, so their reads are not in the outer tables of `plan`.
pub(in crate::translate) fn for_each_outer_read(
    plan: &crate::translate::plan::Plan,
    f: &mut dyn FnMut(&OuterQueryReference) -> Result<()>,
) -> Result<()> {
    use crate::translate::plan::{Plan, SubqueryState};
    for read in plan.used_outer_query_refs() {
        f(read)?;
    }
    let arms: Vec<&crate::translate::plan::SelectPlan> = match plan {
        Plan::Select(select) => vec![select],
        Plan::CompoundSelect {
            left, right_most, ..
        } => left
            .iter()
            .map(|(arm, _)| arm)
            .chain(std::iter::once(&**right_most))
            .collect(),
        Plan::RecursiveCte(cte) => {
            for_each_outer_read(&cte.initial_query, f)?;
            return for_each_outer_read(&cte.recursive_query, f);
        }
        Plan::Delete(_) | Plan::Update(_) => vec![],
    };
    for arm in arms {
        for subquery in arm.non_from_clause_subqueries.iter() {
            if let SubqueryState::Unevaluated { plan: Some(plan) } = &subquery.state {
                for_each_outer_read(plan, f)?;
            }
        }
        for table in arm.table_references.joined_tables() {
            if let crate::schema::Table::FromClauseSubquery(subquery) = &table.table {
                for_each_outer_read(&subquery.plan, f)?;
            }
        }
    }
    Ok(())
}

/// Fails when a column has no type, such as a virtual table column whose declared type the dialect
/// does not have.
pub(crate) fn check_column_has_type(
    table: TableInternalId,
    column: usize,
    tables: Option<&TableReferences>,
) -> Result<()> {
    let found = tables
        .and_then(|tables| tables.find_table_by_internal_id(table))
        .and_then(|(_, table)| Some((table, table.get_column_at(column)?)));
    let Some((table, column)) = found else {
        unreachable!("name binding found the column in a table of the expression");
    };
    if column.value_type().is_none() {
        return Err(LimboError::NotSupported(format!(
            "column \"{}\" of \"{}\" has a type that this dialect does not have",
            column.name,
            table.name()
        )));
    }
    Ok(())
}

pub(crate) fn validate_function_tail(
    name: &str,
    arg_count: usize,
    filter_over: &ast::FunctionTail,
    has_order_by: bool,
    resolver: &CatalogContext,
) -> Result<()> {
    let has_filter = filter_over.filter_clause.is_some();
    let has_over = filter_over.over_clause.is_some();
    if !has_order_by && !has_filter && !has_over {
        return Ok(());
    }
    let error = |clause| LimboError::InvalidFunctionType {
        name: name.to_string(),
        clause,
    };
    let refused = || {
        error(
            refused_clause(true, has_filter, has_over, has_order_by)
                .expect("the call has a clause"),
        )
    };
    let func = match resolver.resolve_function(name, arg_count) {
        Ok(func) => func,
        // SQLite reports OVER on a scalar function before a wrong argument count.
        Err(err) if has_over => {
            match crate::functions::builtin::resolve_builtin_function_name(name, arg_count) {
                Ok(Some(Func::Scalar(_))) => return Err(refused()),
                _ => return Err(err),
            }
        }
        Err(err) => return Err(err),
    };
    match func {
        Some(Func::Agg(_) | Func::Window(_)) => Ok(()),
        // A function that does not exist fails later with "no such
        // function", unless the parser already refuses the call.
        None => clause_refused_by_parser(has_over, has_order_by)
            .map_or(Ok(()), |clause| Err(error(clause))),
        Some(Func::External(func)) if func.func.is_aggregate() => Ok(()),
        Some(_) => Err(refused()),
    }
}

/// The clause that SQLite reports on a call that has FILTER (`has_filter`),
/// OVER (`has_over`) or ORDER BY (`has_order_by`) when the function is not an
/// aggregate or a window function. `is_found` is whether SQLite finds the
/// function. None when the call has none of these clauses.
fn refused_clause(
    is_found: bool,
    has_filter: bool,
    has_over: bool,
    has_order_by: bool,
) -> Option<AggregateClause> {
    // In the calls that the parser does not refuse, SQLite reports OVER
    // first, then FILTER, then ORDER BY. A call with FILTER or OVER is
    // EP_WinFunc, and a function that SQLite does not find has no window form
    // to check, so OVER on it is reported as FILTER.
    if let Some(clause) = clause_refused_by_parser(has_over, has_order_by) {
        Some(clause)
    } else if has_over && is_found {
        Some(AggregateClause::Over)
    } else if has_filter || has_over {
        Some(AggregateClause::Filter)
    } else if has_order_by {
        Some(AggregateClause::OrderBy)
    } else {
        None
    }
}

/// The clause that SQLite refuses when it parses a call, before it looks the
/// function up: ORDER BY together with OVER (`has_over`, `has_order_by`).
fn clause_refused_by_parser(has_over: bool, has_order_by: bool) -> Option<AggregateClause> {
    (has_over && has_order_by).then_some(AggregateClause::OrderBy)
}

/// Bind an unqualified name to a column or an alias of an enclosing query,
/// nearest query first. In one query the tables come before the aliases, as in
/// SQLite's lookupName walking the NameContext chain.
///
/// Within one query the outer query's USING rules apply, as they do in that
/// query itself (see [unqualified_name_sources]). In
/// `SELECT (SELECT a) FROM t1 FULL JOIN t2 USING(a)`, the inner `a` is the
/// merged value of `t1.a` and `t2.a`, not just `t1.a`.
///
/// For an alias, it also gives the number of queries between the query of
/// `scope` and the query of the alias, which is 1 for the nearest one.
fn resolve_unqualified_outer_name(
    table_references: &mut TableReferences,
    scope: &BindScope<'_>,
    column_name: &str,
    resolver: &Resolver<'_>,
) -> Result<Option<(ResolvedColumn, Option<usize>)>> {
    let outer_refs = table_references.outer_query_refs();
    let deepest_table = outer_refs.iter().map(|r| r.scope_depth).max();
    let queries_named = scope.queries_named();
    let mut enclosing_clause = scope.parent;
    let mut scope_depth = 0;
    while scope_depth < queries_named
        && (enclosing_clause.is_some()
            || deepest_table.is_some_and(|deepest| scope_depth <= deepest))
    {
        let tables: Vec<&OuterQueryReference> = outer_refs
            .iter()
            .filter(|outer_ref| outer_ref.scope_depth == scope_depth)
            .collect();
        let found = unqualified_name_sources(
            table_references.ident_rules(),
            &tables,
            column_name,
            |outer_ref| outer_ref.join_info.as_ref(),
            |outer_ref| Some(&outer_ref.table),
        );
        if found.ambiguous {
            return Err(resolver.catalog.dialect.refusal_error(
                crate::dialect::Refusal::AmbiguousColumn {
                    table: None,
                    column: column_name,
                },
            ));
        }
        if !found.sources.is_empty() {
            let column = merge_columns(found.sources.into_iter().map(
                |(table_index, column_index)| {
                    let outer_ref = tables[table_index];
                    (outer_ref.internal_id, &outer_ref.table, column_index)
                },
            ));
            return Ok(Some((column, None)));
        }
        if let Some(clause) = enclosing_clause {
            if let Some(result_column) = find_result_column_by_alias(
                table_references.ident_rules(),
                clause.aliases,
                column_name,
            ) {
                let value =
                    outer_result_column_value(table_references, result_column, column_name)?;
                return Ok(Some((value, Some(scope_depth + 1))));
            }
        }
        enclosing_clause = enclosing_clause.and_then(|clause| clause.parent);
        scope_depth += 1;
    }
    Ok(None)
}

/// A copy of an enclosing query's result column, to compute inside a subquery.
///
/// Fails when the copy cannot be computed in the subquery: it calls a window
/// function, or it reads a table that the subquery cannot read. The binding walk
/// then gives each aggregate call of the copy to the enclosing query, as
/// SQLite's resolveAlias does with incrAggFunctionDepth.
fn outer_result_column_value(
    table_references: &mut TableReferences,
    result_column: &ResultSetColumn,
    column_name: &str,
) -> Result<ResolvedColumn> {
    // Like SQLite's lookupName, a subquery cannot read a window function of
    // an enclosing query: they are computed in that query's own loop.
    if contains_over_clause(&result_column.expr) {
        crate::bail_parse_error!("misuse of aliased window function {}", column_name);
    }
    let mut source_columns = smallvec::SmallVec::new();
    let mut rowids = Vec::new();
    let mut can_compute = true;
    walk_expr(&result_column.expr, &mut |read: &Expr| {
        match read {
            Expr::Column {
                table,
                column,
                database: _database,
                is_rowid_alias: _is_rowid_alias,
            } => {
                can_compute &= table_references
                    .find_outer_query_ref_by_internal_id(*table)
                    .is_some();
                source_columns.push((*table, *column));
            }
            Expr::RowId {
                table,
                database: _database,
            } => {
                can_compute &= table_references
                    .find_outer_query_ref_by_internal_id(*table)
                    .is_some();
                rowids.push(*table);
            }
            _ => {}
        }
        Ok(WalkControl::Continue)
    })?;
    if !can_compute {
        crate::bail_error!(UndefinedColumn, "no such column: {}", column_name);
    }
    // An alias of an enclosing query can stand for that query's rowid.
    for table in rowids {
        table_references.mark_rowid_referenced(table);
    }
    Ok(ResolvedColumn {
        expr: result_column.expr.clone(),
        source_columns,
    })
}

/// The result column of the query of `scope` that `name` names in the clause of `scope`.
/// Fails when [BindScope::output_name_clause] is set and result columns with different
/// expressions have the name.
fn find_result_column<'a>(
    scope: &BindScope<'a>,
    tables: &TableReferences,
    name: &str,
    resolver: &Resolver<'_>,
) -> Result<Option<&'a ResultSetColumn>> {
    let rules = resolver.schema().ident_rules();
    let Some(clause) = scope.output_name_clause else {
        return Ok(find_result_column_by_alias(rules, scope.aliases, name));
    };
    let mut columns = scope.aliases.iter().filter(|column| {
        column
            .name(tables)
            .is_some_and(|column_name| crate::schema::ident::same(rules, column_name, name))
    });
    let Some(first) = columns.next() else {
        return Ok(None);
    };
    if columns.any(|other| !crate::util::exprs_are_equivalent(&first.expr, &other.expr)) {
        crate::bail_error!(AmbiguousColumn, "{clause} \"{name}\" is ambiguous");
    }
    Ok(Some(first))
}

/// The first result column whose alias is `name`.
fn find_result_column_by_alias<'a>(
    rules: &dyn crate::schema::ident::IdentRules,
    result_columns: &'a [ResultSetColumn],
    name: &str,
) -> Option<&'a ResultSetColumn> {
    result_columns.iter().find(|result_column| {
        result_column
            .alias
            .as_ref()
            .is_some_and(|alias| crate::schema::ident::same(rules, alias, name))
    })
}

/// Find one column by its unqualified name.
///
/// A parenthesized join can keep several source columns with the same name.
/// Hidden source copies do not take part in an unqualified lookup.
pub(in crate::translate) fn find_unqualified_column(
    table: &Table,
    column_name: &str,
) -> Result<Option<usize>> {
    find_unqualified_column_with_rowid(table, column_name, true)
}

fn find_unqualified_column_with_rowid(
    table: &Table,
    column_name: &str,
    include_rowid: bool,
) -> Result<Option<usize>> {
    match lookup_unqualified_column(table, column_name, include_rowid) {
        ColumnLookup::Found(column_index) => Ok(Some(column_index)),
        ColumnLookup::Missing => Ok(None),
        ColumnLookup::Ambiguous => {
            crate::bail_error!(AmbiguousColumn, "ambiguous column name: {}", column_name)
        }
    }
}

/// Like [find_unqualified_column_with_rowid], but reports an ambiguous name
/// instead of failing, so a later RIGHT JOIN USING can still replace it.
pub(in crate::translate) fn lookup_unqualified_column(
    table: &Table,
    column_name: &str,
    include_rowid: bool,
) -> ColumnLookup {
    let Some(join_columns) = table.parenthesized_join_columns() else {
        return match table.get_column_by_name(column_name) {
            Some((column_index, _)) => ColumnLookup::Found(column_index),
            None => ColumnLookup::Missing,
        };
    };
    let candidates = join_columns.iter().enumerate().filter(|(_, join_column)| {
        join_column
            .source
            .matches_column_name(table.ident_rules(), column_name)
            && if join_column.source.is_rowid() {
                include_rowid
            } else {
                join_column.visibility != ParenthesizedJoinColumnVisibility::QualifiedOnly
            }
    });
    match pick_parenthesized_join_column(candidates) {
        Ok(Some(column_index)) => ColumnLookup::Found(column_index),
        Ok(None) => ColumnLookup::Missing,
        Err(()) => ColumnLookup::Ambiguous,
    }
}

/// Search the current query first, then search the nearest outer query.
fn resolve_qualified_name(
    table_references: &TableReferences,
    resolver: &Resolver<'_>,
    namespace: Option<NamespaceRef>,
    table_name: &str,
    column_name: &str,
    scope: &BindScope<'_>,
) -> Result<QualifiedNameMatch> {
    let excluded = scope.hidden_tables;
    let use_nearest_table_only = resolver
        .facts()
        .names
        .qualified_column_uses_nearest_table_only;
    let mut table_found = false;
    let mut found = None;
    for joined_table in table_references.joined_tables() {
        if excluded.contains(&joined_table.internal_id) {
            continue;
        }
        let candidate = match_qualified_name_in_table(
            &*resolver.catalog.dialect,
            &joined_table.table,
            joined_table.internal_id,
            qualifier_names_table(
                &joined_table.table,
                &joined_table.identifier,
                joined_table.has_alias,
                joined_table.namespace.database_id,
                table_name,
                namespace.is_some(),
            ),
            database_id_to_match(&joined_table.table, joined_table.namespace, namespace),
            table_name,
            column_name,
        )?;
        match candidate {
            QualifiedTableMatch::NoTable => continue,
            QualifiedTableMatch::NoColumn => table_found = true,
            QualifiedTableMatch::Ambiguous => return Ok(QualifiedNameMatch::Ambiguous),
            QualifiedTableMatch::Found(column) => {
                table_found = true;
                if found.is_some() {
                    let duplicate_is_merged = matches!(column, QualifiedMatch::Column { .. })
                        && joined_table.join_info.as_ref().is_some_and(|join| {
                            join.merges_column(joined_table.table.ident_rules(), column_name)
                        });
                    if !duplicate_is_merged {
                        return Ok(QualifiedNameMatch::Ambiguous);
                    }
                } else {
                    found = Some((joined_table.internal_id, column));
                }
            }
        }
    }
    if let Some((table_id, column)) = found {
        return Ok(QualifiedNameMatch::Found(table_id, column));
    }
    if table_found && use_nearest_table_only {
        return Ok(QualifiedNameMatch::NoColumn);
    }

    let mut nearest_scope = None;
    let mut ambiguous = false;
    let queries_named = scope.queries_named();
    for outer_ref in table_references.outer_query_refs() {
        if outer_ref.scope_depth >= queries_named
            || nearest_scope.is_some_and(|scope| outer_ref.scope_depth > scope)
        {
            continue;
        }
        let candidate = match_qualified_name_in_table(
            &*resolver.catalog.dialect,
            &outer_ref.table,
            outer_ref.internal_id,
            qualifier_names_table(
                &outer_ref.table,
                &outer_ref.identifier,
                outer_ref.has_alias,
                outer_ref.namespace.database_id,
                table_name,
                namespace.is_some(),
            ),
            database_id_to_match(&outer_ref.table, outer_ref.namespace, namespace),
            table_name,
            column_name,
        )?;
        if matches!(candidate, QualifiedTableMatch::NoColumn) && !use_nearest_table_only {
            table_found = true;
            continue;
        }
        if matches!(candidate, QualifiedTableMatch::NoTable) {
            continue;
        }
        if nearest_scope.is_none_or(|scope| outer_ref.scope_depth < scope) {
            nearest_scope = Some(outer_ref.scope_depth);
            found = None;
            ambiguous = false;
        }
        match candidate {
            QualifiedTableMatch::Ambiguous => ambiguous = true,
            QualifiedTableMatch::Found(column) if found.is_some() => {
                let duplicate_is_merged = matches!(
                    column,
                    QualifiedMatch::Column { col_idx, .. }
                        if outer_ref_merges_column(outer_ref, col_idx)
                );
                ambiguous |= !duplicate_is_merged;
            }
            QualifiedTableMatch::Found(column) => {
                found = Some((outer_ref.internal_id, column));
            }
            QualifiedTableMatch::NoTable | QualifiedTableMatch::NoColumn => {}
        }
    }

    if ambiguous {
        Ok(QualifiedNameMatch::Ambiguous)
    } else if let Some((table_id, column)) = found {
        Ok(QualifiedNameMatch::Found(table_id, column))
    } else if table_found || nearest_scope.is_some() {
        Ok(QualifiedNameMatch::NoColumn)
    } else {
        Ok(QualifiedNameMatch::NoTable)
    }
}

/// Whether `<tbl>` in `<tbl>.<col>` names the FROM item `table_reference_name`.
///
/// Like SQLite's `isValidSchemaTableName()`, the schema table without an alias
/// can be named by either `sqlite_schema` or `sqlite_master`, whichever name
/// FROM used. The temp schema table accepts the temp names, and also the main
/// names when the column has a database qualifier. With an alias, only the
/// alias names the table.
fn qualifier_names_table(
    table: &Table,
    table_reference_name: &str,
    has_alias: bool,
    table_database_id: usize,
    table_name: &str,
    has_database_qualifier: bool,
) -> bool {
    if has_alias || !is_schema_table(table) {
        return crate::schema::ident::same(table.ident_rules(), table_reference_name, table_name);
    }
    let main_names = [SCHEMA_TABLE_NAME, SCHEMA_TABLE_NAME_ALT];
    let temp_names = [TEMP_SCHEMA_TABLE_NAME, TEMP_SCHEMA_TABLE_NAME_ALT];
    let names_main_table = main_names
        .iter()
        .any(|name| crate::schema::ident::same(table.ident_rules(), name, table_name));
    let names_temp_table = temp_names
        .iter()
        .any(|name| crate::schema::ident::same(table.ident_rules(), name, table_name));
    if table_database_id == crate::TEMP_DB_ID {
        names_temp_table || (has_database_qualifier && names_main_table)
    } else {
        names_main_table
    }
}

/// A schema name that matches the table's own database is already satisfied,
/// so the table can then be matched by its alias.
fn database_id_to_match(
    table: &Table,
    table_namespace: NamespaceRef,
    namespace: Option<NamespaceRef>,
) -> Option<usize> {
    if namespace == Some(table_namespace) && matches!(table, Table::BTree(_) | Table::Virtual(_)) {
        None
    } else {
        namespace.map(|namespace| namespace.database_id)
    }
}

/// Whether the join that added this outer table merged the column with USING.
fn outer_ref_merges_column(outer_ref: &OuterQueryReference, column_index: usize) -> bool {
    let Some(join_info) = outer_ref.join_info.as_ref() else {
        return false;
    };
    join_info.merges_column(
        outer_ref.table.ident_rules(),
        &outer_ref.table.columns()[column_index].name,
    )
}

/// Match a qualified name against one table reference.
///
/// SQLite lets an outer query refer to tables inside a parenthesized join.
/// If no inner column matches, the query can use the group's alias.
fn match_qualified_name_in_table(
    dialect: &dyn crate::Dialect,
    table: &Table,
    table_id: TableInternalId,
    qualifier_names_table: bool,
    database_id: Option<usize>,
    table_name: &str,
    column_name: &str,
) -> Result<QualifiedTableMatch> {
    if let Some(join_columns) = table.parenthesized_join_columns() {
        let mut table_columns = join_columns
            .iter()
            .enumerate()
            .filter(|(_, join_column)| {
                join_column
                    .source
                    .matches_table(table.ident_rules(), database_id, table_name)
            })
            .peekable();
        let table_found = table_columns.peek().is_some();
        let candidates = table_columns.filter(|(_, join_column)| {
            join_column
                .source
                .matches_column_name(table.ident_rules(), column_name)
        });
        let Ok(column) = pick_parenthesized_join_column(candidates) else {
            return Ok(QualifiedTableMatch::Ambiguous);
        };
        if let Some(col_idx) = column {
            return Ok(QualifiedTableMatch::Found(QualifiedMatch::Column {
                col_idx,
                is_rowid_alias: table.columns()[col_idx].is_rowid_alias(),
            }));
        }
        if table_found && !qualifier_names_table {
            return Ok(QualifiedTableMatch::NoColumn);
        }
    }

    if database_id.is_some() || !qualifier_names_table {
        return Ok(QualifiedTableMatch::NoTable);
    }
    Ok(
        match resolve_qualified_on_ref(dialect, table, table_id, column_name)? {
            Some(column) => QualifiedTableMatch::Found(column),
            None => QualifiedTableMatch::NoColumn,
        },
    )
}

/// A real column wins over an implicit rowid. Two real columns, or two
/// implicit rowids without a real column, make the name ambiguous.
fn pick_parenthesized_join_column<'a>(
    candidates: impl Iterator<Item = (usize, &'a ParenthesizedJoinColumn)>,
) -> std::result::Result<Option<usize>, ()> {
    let mut real_column = None;
    let mut rowid_column = None;
    let mut rowid_is_ambiguous = false;
    for (column_index, join_column) in candidates {
        if join_column.source.is_rowid() {
            rowid_is_ambiguous |= rowid_column.replace(column_index).is_some();
        } else if real_column.replace(column_index).is_some() {
            return Err(());
        }
    }
    if real_column.is_none() && rowid_is_ambiguous {
        return Err(());
    }
    Ok(real_column.or(rowid_column))
}

/// Replace a qualified name with its bound column and record the read.
fn bind_qualified_name(
    expr: &mut Expr,
    table_references: &mut TableReferences,
    table_id: TableInternalId,
    column: QualifiedMatch,
) {
    match column {
        QualifiedMatch::Column {
            col_idx,
            is_rowid_alias,
        } => {
            *expr = Expr::Column {
                database: None,
                table: table_id,
                column: col_idx,
                is_rowid_alias,
            };
            tracing::debug!("rewritten to column");
            table_references.mark_column_used(table_id, col_idx);
        }
        QualifiedMatch::RowId => {
            *expr = Expr::RowId {
                database: None,
                table: table_id,
            };
            tracing::debug!("rewritten to rowid");
            table_references.mark_rowid_referenced(table_id);
            table_references.select_rowid(table_id);
        }
    }
}

/// Extract a string literal value from an expression that has already been
/// validated as `Expr::Literal(Literal::String(_))` during bind-time checks.
pub(super) fn extract_string_literal(expr: &ast::Expr) -> crate::Result<String> {
    match expr {
        ast::Expr::Literal(ast::Literal::String(s)) => Ok(dequote(s).into_owned()),
        _ => crate::bail_parse_error!("expected a string literal argument"),
    }
}
