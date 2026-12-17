use super::*;
use crate::alloc::TursoIteratorExt;
use crate::dialect::SqlFunctionLookup;
use crate::function::Deterministic;
use crate::namespace::NamespaceRef;
use crate::schema::{
    SCHEMA_TABLE_NAME, SCHEMA_TABLE_NAME_ALT, TEMP_SCHEMA_TABLE_NAME, TEMP_SCHEMA_TABLE_NAME_ALT,
};
use crate::translate::bind::BindContext;
use crate::translate::catalog::{AggregateClauses, CatalogContext, WrittenCall};
use crate::translate::expand::{append_table_star, expand_star, CteScope};
use crate::translate::expr::custom_type_operators::argument_types;
use crate::translate::expr::walk::for_each_child_mut;
use crate::translate::plan::{
    alias_or_stored_name, is_schema_table, merge_columns, resolve_unqualified_column_except,
    unqualified_column_sources, ColumnLookup, ColumnUsedMask, JoinInfo, JoinType,
    NonFromClauseSubquery, OuterQueryReference, ResolvedColumn, SubqueryOrigin,
};
use crate::translate::planner::{add_aggregate, link_window_function};
use crate::translate::select::aggregate_call_name;
use crate::translate::sequence::is_sequence_function;
use crate::translate::typing::StatementTyping;
use crate::util::dequote;
use crate::AggregateClause;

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
    pub aliases: &'a [ResultSetColumn],
    /// A bare name is an alias before it is a column, as in ORDER BY.
    pub aliases_before_columns: bool,
    /// A term that names an alias is the result column, as a term that is a
    /// column number is. It is not a copy of the value of the column, so a
    /// subquery in it is the subquery of the column.
    pub(in crate::translate) alias_is_result_column: bool,
    /// Joined tables of the query that the clause cannot name.
    pub hidden_tables: &'a [TableInternalId],
    /// Tables of the clause that are a row in registers, in no FROM clause:
    /// the `excluded` row of an upsert's DO UPDATE (SQLite's NC_UUpsert in
    /// resolve.c lookupName) and the row of RETURNING (NC_UBaseReg in
    /// trigger.c codeReturningTrigger).
    pub pseudo_tables: &'a [TableInternalId],
    /// The clause of the enclosing query that contains this query.
    pub parent: Option<&'a BindScope<'a>>,
    /// The scope is the tables on the left of a LATERAL subquery, which the
    /// subquery can name. These tables are in the FROM clause that contains
    /// the subquery, so they are not an enclosing query of the subquery for
    /// [crate::dialect::Visibility::enclosing_queries].
    pub(crate) lateral: bool,
    /// The clause cannot name the enclosing queries, as
    /// [crate::dialect::Visibility::enclosing_queries] is false for it. It
    /// can still name the tables of a LATERAL scope in `parent`.
    pub(crate) hides_enclosing_queries: bool,
    /// The CTEs that a FROM clause in this clause can name.
    pub(crate) ctes: Option<&'a CteScope<'a>>,

    // Inputs: what the clause is and what it allows.
    /// The clause, which decides when the subqueries in it are evaluated.
    pub clause: SubqueryOrigin,
    /// The clause can call an aggregate, as SQLite's NC_AllowAgg.
    pub allows_aggregates: bool,
    /// The query computes the aggregate calls of the clause, as SQLite's
    /// sqlite3Select gives the clause to sqlite3ExprAnalyzeAggList: the
    /// result columns, HAVING, and the ORDER BY of an aggregate query that
    /// it keeps. An aggregate call that the query must compute in another
    /// clause, such as WHERE, is a misuse. The SQLite dialect holds the error
    /// until the query is coded. The PostgreSQL dialect reports it at once,
    /// but not in ORDER BY. Only those clauses set it. The scope of the query
    /// does not, so that no other clause gets it by accident.
    pub(crate) computes_aggregates: bool,
    /// The clause can call a window function, as SQLite's NC_AllowWin: the
    /// result columns and ORDER BY of a SELECT, but not the arguments of a
    /// call in them.
    pub(crate) allows_windows: bool,
    /// A set-returning call can be the whole expression of the clause: a
    /// result column of a SELECT. Only [bind_result_columns] sets it.
    ///
    /// [bind_result_columns]: crate::translate::select
    pub(in crate::translate) allows_set_returning: bool,
    /// SQLite makes no code for the clause: the result columns of an EXISTS
    /// query (select.c:1433, selectInnerLoop with SRT_Exists) and its ORDER
    /// BY, which it drops (select.c:7475, IgnorableDistinct). A subquery in
    /// the clause does not read the aggregates that it names.
    pub(crate) never_evaluated: bool,
    /// The scope is the enclosing clause that a subquery in a FROM clause
    /// sees, as SQLite's NameContext with nNestedSelect > 0 (resolve.c:1908).
    /// The query of that FROM clause is between them, but SQLite does not
    /// count it when it copies an alias (resolveAlias, incrAggFunctionDepth).
    pub(crate) nested_from_clause: bool,
    /// The clause is an expression of one table's schema, as SQLite's
    /// NC_IsDDL with the type flag of sqlite3ResolveSelfReference.
    pub(crate) self_reference: Option<SelfReference>,
    /// The schema expression comes from the stored schema, as when SQLite's
    /// init.busy is set. A call of an unknown function is then not an error
    /// here. It fails when a statement translates the call.
    pub(crate) stored_schema: bool,
    /// The clause is the DEFAULT of a column that the statement makes. The
    /// DEFAULT has no [SelfReference], because it names no column.
    pub(in crate::translate) column_default: bool,
    /// How the expression of the clause becomes complete in a dialect that
    /// types.
    pub(crate) completion: Completion,
    /// The SQL functions whose bodies the clause is in, the innermost last
    /// ([keep_inlinable_call]). It is empty when the clause is in no such
    /// body. A query in the body is in the body too.
    pub(in crate::translate) inlined_functions: &'a [ast::FunctionId],

    // Outputs.
    /// The lists of the query that the clause belongs to. Binding the clause
    /// adds to them. It is `None` when there is no query: in a schema
    /// expression, which cannot have a subquery, and in the scope of a
    /// statement before it binds one of its clauses.
    pub(crate) query: Option<&'a QueryBindContext>,
    /// The cell that holds the error of a misused aggregate call in the
    /// clause, in place of [QueryBindContext::codegen_error]. ORDER BY has
    /// its own, as SQLite drops the error of a term that it does not code.
    pub(crate) held_error: Option<&'a std::cell::RefCell<Option<LimboError>>>,
    /// What the arguments of the aggregate call being bound read, when the
    /// clause is inside these arguments.
    pub(crate) outer_reads: Option<&'a std::cell::RefCell<SubqueryOuterReads>>,
    /// The aggregates of enclosing queries that the subquery this clause
    /// contains reads. Only the scope that a subquery names as its parent has
    /// it.
    pub(crate) subquery_reads_aggregate: Option<&'a std::cell::RefCell<SubqueryOuterReads>>,
}

/// How name binding completes the expression of a clause in a dialect that
/// types, after it typed each node of the expression.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Completion {
    /// The clause does not say. Name binding refuses the expression in a
    /// dialect that types.
    // FIXME(pg-typer-hooks): every clause must say how its expression
    // becomes complete. Remove this variant when each one does.
    #[default]
    NotWired,
    /// [crate::dialect::StatementTyper::finish] completes it for this place.
    Place(crate::dialect::ExprPlace),
    /// The code that binds the clause completes it: it gives the expression
    /// to the typer with the other expressions of a result list, of a
    /// VALUES list or of a set operation, or as the value that a column
    /// stores.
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
    pub(crate) subqueries: std::cell::RefCell<Vec<NonFromClauseSubquery>>,
    /// The clause, text and id of the first copy of each scalar subquery bound
    /// in the query, so that a later copy can name it as its
    /// [NonFromClauseSubquery::same_query].
    #[allow(clippy::type_complexity)]
    first_scalar_subqueries:
        std::cell::RefCell<Vec<(SubqueryOrigin, ast::Select, TableInternalId)>>,
    /// The aggregates of the query, as SQLite's AggInfo. Binding an aggregate
    /// call that the query computes adds it here.
    pub(crate) aggregates: std::cell::RefCell<Vec<crate::translate::plan::Aggregate>>,
    /// The windows and named windows of the query. Binding a window function
    /// call links it to its window here, as sqlite3WindowLink.
    #[allow(clippy::type_complexity)]
    pub(crate) windows: std::cell::RefCell<(
        Vec<crate::translate::plan::Window>,
        Vec<crate::translate::plan::NamedWindowDef>,
    )>,
    /// The error that SQLite reports when it codes the query: an aggregate
    /// call that no query computes (expr.c:5087, TK_AGG_FUNCTION with no
    /// AggInfo). SQLite codes a query only after it resolves every name of
    /// the statement, and codes no part that it drops, so the error is
    /// reported only when the query is coded. Only a SELECT moves the error
    /// into its plan. Another context drops it.
    pub(crate) codegen_error: std::cell::RefCell<Option<LimboError>>,
    /// The scan of the set-returning call of the result columns, which
    /// binding the call added to the tables of the query
    /// ([bind_set_returning_call]).
    pub(in crate::translate) set_returning_scan: std::cell::Cell<Option<TableInternalId>>,
}

impl QueryBindContext {
    /// The context of a SELECT whose WINDOW clause has `named_windows`.
    pub(crate) fn select(named_windows: Vec<crate::translate::plan::NamedWindowDef>) -> Self {
        QueryBindContext {
            windows: std::cell::RefCell::new((Vec::new(), named_windows)),
            ..QueryBindContext::default()
        }
    }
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

    /// The place of the expression as PostgreSQL's errors of an aggregate
    /// or window call in it name it (parse_agg.c).
    fn postgres_place(self) -> &'static str {
        match self {
            Self::Check => "check constraints",
            Self::PartialIndexWhere => "index predicates",
            Self::IndexExpression => "index expressions",
            Self::GeneratedColumn => "column generation expressions",
            Self::RowSecurityPolicy => "policy expressions",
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
            crate::bail_parse_error!("no such column: {name}");
        }
        Ok(())
    }

    /// How a message names the expression when it cannot call an SQL
    /// function, or None when it can. An index and a generated column keep
    /// the values that the function computed, which would not match a later
    /// definition of it. A CHECK constraint and a policy compute the
    /// function again for each row that they check.
    fn place_without_sql_functions(self) -> Option<&'static str> {
        let kind = match self {
            SelfReference::Check | SelfReference::RowSecurityPolicy => return None,
            SelfReference::PartialIndexWhere => ast::SchemaExprKind::PartialIndexWhere,
            SelfReference::IndexExpression => ast::SchemaExprKind::IndexExpression,
            SelfReference::GeneratedColumn => ast::SchemaExprKind::GeneratedColumn,
        };
        Some(pure_call_place(kind))
    }
}

/// What the arguments, FILTER and ORDER BY of an aggregate call, or a
/// subquery, read, counted in queries out from the query of the call or the
/// query that contains the subquery. Like SQLite's
/// sqlite3ReferencesSrcList, it also counts what the subqueries in them read
/// from outside the subqueries.
#[derive(Debug, Default)]
pub(crate) struct SubqueryOuterReads {
    /// The nearest query whose column is read.
    column_depth: Option<usize>,
    /// The nearest query that computes an aggregate call in them, and the
    /// name of that call.
    aggregate_owner: Option<(usize, String)>,
}

impl SubqueryOuterReads {
    /// Adds what `inner`, a part of the expression that these reads are of,
    /// read.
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

impl BindScope<'_> {
    /// The scope of the clause without its clause-specific fields: what a
    /// name in any clause of a query here can find besides the tables of the
    /// query. These are the CTEs of the WITH clauses around it. A statement
    /// entry point takes such a scope, and a scope that starts again in the
    /// middle of a statement starts from it.
    pub(crate) fn root(&self) -> BindScope<'_> {
        BindScope {
            ctes: self.ctes,
            inlined_functions: self.inlined_functions,
            ..BindScope::default()
        }
    }

    /// The scope that a query in this clause starts from: its parent is this
    /// clause.
    pub(crate) fn nested(&self) -> BindScope<'_> {
        BindScope {
            parent: Some(self),
            ..self.root()
        }
    }

    /// The clause as SQL names it, when the scope knows it.
    fn clause_name(&self) -> Option<&'static str> {
        match self.completion {
            Completion::Place(
                crate::dialect::ExprPlace::Condition { clause }
                | crate::dialect::ExprPlace::RowCount { clause },
            ) => return Some(clause),
            Completion::Place(crate::dialect::ExprPlace::ValuesRow) => return Some("VALUES"),
            _ => {}
        }
        match self.clause {
            SubqueryOrigin::SelectGroupBy => Some("GROUP BY"),
            SubqueryOrigin::DmlSet => Some("UPDATE"),
            SubqueryOrigin::DmlReturning => Some("RETURNING"),
            _ => None,
        }
    }

    /// A copy of this scope that differs only in its clause, which is
    /// `clause`.
    pub(crate) fn in_clause(self, clause: SubqueryOrigin) -> Self {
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
    pub(crate) fn flatten(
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
pub(super) enum QualifiedMatch {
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
pub(super) fn resolve_qualified_on_ref(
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
            if parse_row_id(normalized_id, internal_id, || false)?.is_some() {
                if !btree.has_rowid {
                    crate::bail_parse_error!("no such column: {}", normalized_id);
                }
                return Ok(Some(QualifiedMatch::RowId));
            }
        }
        Table::Virtual(_) => {
            if parse_row_id(normalized_id, internal_id, || false)?.is_some() {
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
    bind_self_reference_of(expr, table, internal_id, namespace, kind, resolver, false)
}

/// Binds the expression of the generated column at position `column` of
/// `table`, as [bind_self_reference] does. In a dialect that types, it then
/// converts the expression to the type of the column, as PostgreSQL's
/// cookDefault does after its checks of the expression.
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
    inline_calls(expr, analyzed)
}

/// [bind_generated_column] for a generated column of the stored schema, as
/// [bind_stored_self_reference] does.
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
    inline_calls(expr, analyzed)
}

/// Stage 1 of [bind_generated_column]. With `stored_schema` the expression
/// comes from the stored schema.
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
    let scope = self_reference_scope(kind, completion_of(kind), stored_schema);
    let (tables, analyzed) =
        analyze_self_reference(expr, table, internal_id, namespace, scope, resolver)?;
    assign_generated_column(expr, table, column, &tables, resolver)?;
    Ok(analyzed)
}

/// Binds an expression of `table`'s schema, as [bind_self_reference] does, to
/// [TableInternalId::SELF_TABLE], when the expression comes from the stored
/// schema. As in SQLite's resolveExprStep while init.busy is set, a call of an
/// unknown function is not an error: the expression is valid when it was
/// created, and the function can be one that this connection does not have.
pub(crate) fn bind_stored_self_reference(
    expr: &mut ast::Expr,
    table: &Table,
    namespace: NamespaceRef,
    kind: SelfReference,
    resolver: &Resolver<'_>,
) -> Result<()> {
    bind_self_reference_of(
        expr,
        table,
        TableInternalId::SELF_TABLE,
        namespace,
        kind,
        resolver,
        true,
    )
}

/// Which bind of the DEFAULT of a column [bind_column_default] does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DefaultBind {
    /// The statement makes the column and stores the DEFAULT.
    Definition,
    /// The DEFAULT comes from the stored schema, as in
    /// [bind_stored_self_reference].
    Stored,
    /// A statement computes the DEFAULT of a type for a column.
    Use,
}

/// Binds the DEFAULT of a column. It names no column and allows any call that
/// a statement can make, so it has no table and no schema-expression rules.
/// `column` is the column of the DEFAULT.
pub(crate) fn bind_column_default(
    expr: &mut ast::Expr,
    bind: DefaultBind,
    column: &Column,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let analyzed = analyze_column_default(expr, bind, column, resolver)?;
    inline_calls(expr, analyzed)
}

/// Stage 1 of [bind_column_default].
fn analyze_column_default(
    expr: &mut ast::Expr,
    bind: DefaultBind,
    column: &Column,
    resolver: &Resolver<'_>,
) -> Result<Analyzed> {
    if !resolver.catalog.dialect.binds_names_at_create() {
        resolver.typing.assert_untyped(
            "a dialect that types binds the DEFAULT of a column, because its typer converts the DEFAULT to the type of the column",
        );
        return Ok(Analyzed::default());
    }
    let scope = BindScope {
        stored_schema: bind == DefaultBind::Stored,
        column_default: bind == DefaultBind::Definition,
        completion: Completion::ByCaller,
        ..BindScope::default()
    };
    let mut no_tables = TableReferences::new(vec![], vec![]);
    let analyzed = analyze_names(expr, Some(&mut no_tables), &scope, resolver, None)?;
    // PostgreSQL converts a DEFAULT to the type of its column when it stores
    // the DEFAULT (cookDefault).
    resolver.typing.assign_to_column(
        expr,
        column,
        crate::dialect::AssignKind::Default,
        Some(&no_tables),
    )?;
    Ok(analyzed)
}

/// Binds and types `check`, a CHECK constraint of a domain, as the CHECK
/// constraint of a table is bound, but with no table: PostgreSQL's
/// domainAddCheckConstraint analyzes it with no range table, as a check
/// constraint. The check becomes a boolean. With `stored_schema`, the check
/// comes from the catalog of the dialect, as in [bind_stored_self_reference];
/// without it, the statement that creates the check gives it.
pub(crate) fn bind_domain_check(
    check: &mut Expr,
    stored_schema: bool,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let analyzed = analyze_domain_check(check, stored_schema, resolver)?;
    inline_calls(check, analyzed)
}

/// Stage 1 of [bind_domain_check].
fn analyze_domain_check(
    check: &mut Expr,
    stored_schema: bool,
    resolver: &Resolver<'_>,
) -> Result<Analyzed> {
    // Only a statement with a typer makes a domain.
    resolver.typing.typed();
    let scope = BindScope {
        self_reference: Some(SelfReference::Check),
        stored_schema,
        completion: Completion::Place(crate::dialect::ExprPlace::Condition { clause: "CHECK" }),
        ..BindScope::default()
    };
    let mut no_tables = TableReferences::new(vec![], vec![]);
    analyze_names(check, Some(&mut no_tables), &scope, resolver, None)
}

/// Binds and types `body`, the body of an SQL function that CREATE FUNCTION
/// makes, with the declared `types`, as PostgreSQL's fmgr_sql_validator
/// analyzes the body when check_function_bodies is on. Then converts it to
/// the declared result type (check_sql_fn_retval). The body itself is not
/// kept: the dialect stores the text of the statement.
pub(crate) fn check_typed_sql_function_body(
    body: &Expr,
    types: &ast::FunctionTypes,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let typing = resolver.typing.typed();
    let mut body = body.clone();
    type_parameters(&mut body, &types.parameters)?;
    let scope = BindScope {
        completion: Completion::ByCaller,
        ..BindScope::default()
    };
    let mut no_tables = TableReferences::new(vec![], vec![]);
    let mut binding = NameBinding {
        tables: Some(&mut no_tables),
        subquery_context: None,
        error: None,
        inlined_call: false,
        has_call_of_sql_function: false,
        binds_sql_function_body: false,
        inlinable_calls: 0,
        inlined_functions: Vec::new(),
        inlined_depth: 0,
        inlined_expressions: 0,
        checks_function_body: true,
    };
    bind_and_type(&mut binding, &mut body, &scope, resolver, typing)?;
    typing.function_result(
        &mut body,
        ast::ValueType {
            ty: types.result,
            collation: ast::CollationId::NONE,
        },
        Some(&no_tables),
    )
}

/// A copy of `expr`, a schema expression that is bound to
/// [TableInternalId::SELF_TABLE], with its columns bound to `internal_id`: the
/// table of the statement that evaluates the expression.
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

fn bind_self_reference_of(
    expr: &mut ast::Expr,
    table: &Table,
    internal_id: TableInternalId,
    namespace: NamespaceRef,
    kind: SelfReference,
    resolver: &Resolver<'_>,
    stored_schema: bool,
) -> Result<()> {
    let mut tables = TableReferences::new(
        vec![crate::translate::plan::JoinedTable {
            op: Operation::Scan(crate::translate::plan::Scan::BTreeTable {
                iter_dir: crate::translate::plan::IterationDirection::Forwards,
                index: None,
            }),
            unmatched_right_rows_plan: None,
            table: table.clone(),
            identifier: table.name().to_ascii_lowercase(),
            has_alias: false,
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
        }],
        vec![],
    );
    let scope = BindScope {
        self_reference: Some(kind),
        stored_schema,
        ..BindScope::default()
    };
    // SQLite's resolveExprStep refuses the "." operator in an index
    // expression and in a generated column, but goes on, so that any other
    // error in the expression is the one it reports.
    let place = match kind {
        SelfReference::IndexExpression
            if !resolver
                .catalog
                .dialect
                .allows_qualified_columns_in_index_terms() =>
        {
            Some("index expressions")
        }
        SelfReference::GeneratedColumn => Some("generated columns"),
        _ => None,
    };
    let mut qualified = false;
    walk_expr(expr, &mut |e: &Expr| -> Result<WalkControl> {
        qualified |= matches!(e, Expr::Qualified(..) | Expr::DoublyQualified(..));
        Ok(WalkControl::Continue)
    })?;
    bind_names(expr, Some(&mut tables), &scope, resolver, None)?;
    if let Some(place) = place.filter(|_| qualified) {
        crate::bail_parse_error!("the \".\" operator prohibited in {place}")
    }
    // PostgreSQL checks each generated column after it binds the names of
    // that column. It checks the expressions of an index only after it binds
    // the names of all of them, so CREATE INDEX does that check.
    if let (SelfReference::GeneratedColumn, Some(table)) = (kind, table.btree()) {
        crate::translate::collate::refuse_timestamp_timestamptz_comparison_in_schema_expr(
            expr, &table, kind, resolver,
        )?;
    }
    Ok(())
}

/// Stage 1 of the bind of an expression of `table`'s schema. Returns the
/// table that the expression is bound to.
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
    let mut tables = TableReferences::new(
        vec![crate::translate::plan::JoinedTable {
            op: Operation::Scan(crate::translate::plan::Scan::BTreeTable {
                iter_dir: crate::translate::plan::IterationDirection::Forwards,
                index: None,
            }),
            unmatched_right_rows_plan: None,
            table: table.clone(),
            identifier: table.name().to_ascii_lowercase(),
            has_alias: false,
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
        }],
        vec![],
    );
    // SQLite's resolveExprStep refuses the "." operator in an index
    // expression and in a generated column, but goes on, so that any other
    // error in the expression is the one it reports.
    let place = match kind {
        SelfReference::IndexExpression
            if !resolver
                .catalog
                .dialect
                .allows_qualified_columns_in_index_terms() =>
        {
            Some("index expressions")
        }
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
        crate::bail_parse_error!("the \".\" operator prohibited in {place}")
    }
    // PostgreSQL checks each generated column after it binds the names of
    // that column. It checks the expressions of an index only after it binds
    // the names of all of them, so CREATE INDEX does that check.
    if matches!(kind, SelfReference::GeneratedColumn) {
        if resolver.typing.is_typed() {
            crate::translate::collate::check_schema_expr_is_immutable(expr, kind, resolver)?;
        } else if let Some(table) = table.btree() {
            crate::translate::collate::refuse_timestamp_timestamptz_comparison_in_schema_expr(
                expr, &table, kind, resolver,
            )?;
        }
    }
    Ok((tables, analyzed))
}

/// The scope of a schema expression of `kind`, which `completion` completes
/// in a dialect that types. With `stored_schema` the expression comes from
/// the stored schema.
fn self_reference_scope(
    kind: SelfReference,
    completion: Completion,
    stored_schema: bool,
) -> BindScope<'static> {
    BindScope {
        self_reference: Some(kind),
        stored_schema,
        completion,
        ..BindScope::default()
    }
}

/// How name binding completes an expression of `kind` in a dialect that
/// types.
fn completion_of(kind: SelfReference) -> Completion {
    match kind {
        SelfReference::Check => {
            Completion::Place(crate::dialect::ExprPlace::Condition { clause: "CHECK" })
        }
        SelfReference::PartialIndexWhere => {
            Completion::Place(crate::dialect::ExprPlace::Condition { clause: "WHERE" })
        }
        SelfReference::RowSecurityPolicy => {
            Completion::Place(crate::dialect::ExprPlace::Condition { clause: "POLICY" })
        }
        SelfReference::IndexExpression => Completion::Place(crate::dialect::ExprPlace::IndexKey),
        // bind_generated_column converts the expression to the type of
        // the column.
        SelfReference::GeneratedColumn => Completion::ByCaller,
    }
}

/// Converts `expr`, the bound expression of the generated column at position
/// `column` of `table`, to the type of the column in a dialect that types.
/// `tables` has the table that the expression is bound to.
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

/// Binds `top_level_expr` in two stages, as PostgreSQL does: parse analysis
/// ([analyze_names]), then the step of the planner that puts the body of an
/// SQL function in place of its call ([inline_calls]).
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
    inline_calls(top_level_expr, analyzed)
}

/// What stage 1 of a bind tells stage 2 ([inline_calls]).
#[must_use]
#[derive(Default)]
struct Analyzed {
    /// The count of the [ast::Typed::InlinableCall] nodes that stage 1 wrote.
    inlinable_calls: usize,
}

/// Stage 2 of a bind: puts the body of each [ast::Typed::InlinableCall] of
/// `expr` in place of the node, as PostgreSQL's planner inlines a call of
/// an SQL function before it reads the expression (inline_function, from
/// eval_const_expressions). It walks `expr` only when stage 1 wrote such a
/// node.
fn inline_calls(expr: &mut Expr, analyzed: Analyzed) -> Result<()> {
    if analyzed.inlinable_calls == 0 {
        return Ok(());
    }
    put_bodies_in_place_of_calls(expr)?;
    crate::translate::catalog::check_inlined_depth(expr)
}

/// Puts the body of each [ast::Typed::InlinableCall] of `expr` in place of
/// the node.
fn put_bodies_in_place_of_calls(expr: &mut Expr) -> Result<()> {
    walk_expr_mut(expr, &mut |node: &mut Expr| -> Result<WalkControl> {
        // The body of a call can be an argument that is such a call.
        while let Expr::Typed(typed) = node {
            let ast::Typed::InlinableCall { call: _, body } = &mut **typed else {
                break;
            };
            *node = std::mem::take(body);
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(())
}

/// Stage 1 of a bind: binds the names of `top_level_expr` and, in a dialect
/// that types, types and completes it. A call of an SQL function stays a
/// call that carries its bound body ([ast::Typed::InlinableCall]).
#[turso_macros::trace_stack]
fn analyze_names(
    top_level_expr: &mut ast::Expr,
    referenced_tables: Option<&mut TableReferences>,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
    subquery_context: Option<(&mut BindContext<'_>, &Arc<crate::Connection>)>,
) -> Result<Analyzed> {
    let mut binding = NameBinding {
        tables: referenced_tables,
        subquery_context,
        error: None,
        inlined_call: false,
        has_call_of_sql_function: false,
        binds_sql_function_body: false,
        inlinable_calls: 0,
        inlined_functions: scope.inlined_functions.to_vec(),
        inlined_depth: 0,
        inlined_expressions: 0,
        checks_function_body: false,
    };
    if resolver.typing.is_typed() {
        let typing = resolver.typing.typed();
        crate::turso_assert!(
            resolver.catalog.dialect.binding_stops_at_first_error(),
            "a dialect that types stops name binding at the first error"
        );
        bind_and_type(&mut binding, top_level_expr, scope, resolver, typing)?;
        let analyzed = Analyzed {
            inlinable_calls: binding.inlinable_calls,
        };
        return match scope.completion {
            Completion::Place(place) => {
                typing.finish(top_level_expr, place, binding.tables.as_deref())
            }
            Completion::ByCaller => Ok(()),
            Completion::NotWired => Err(crate::dialect::typer::not_wired(
                "an expression of a clause that does not say its place",
            )),
        }
        .map(|()| analyzed);
    }
    bind_expr(&mut binding, top_level_expr, scope, resolver)?;
    if binding.inlined_call {
        crate::translate::catalog::check_inlined_depth(top_level_expr)?;
    }
    if let Some(error) = binding.error.take() {
        return Err(error);
    }
    type_bound_expr(top_level_expr, binding.tables.as_deref(), resolver)?;
    if binding.has_call_of_sql_function {
        choose_sql_functions(&mut binding, top_level_expr, scope, resolver)?;
        crate::translate::catalog::check_inlined_depth(top_level_expr)?;
        if let Some(error) = binding.error.take() {
            return Err(error);
        }
        type_bound_expr(top_level_expr, binding.tables.as_deref(), resolver)?;
    }
    read_literal_operands(top_level_expr, binding.tables.as_deref(), resolver)?;
    check_custom_types(top_level_expr, binding.tables.as_deref(), resolver)?;
    Ok(Analyzed::default())
}

/// Binds the names of `expr` in a dialect that types, and types each node
/// after its children, as PostgreSQL's transformExpr does in one walk: an
/// error of a name and an error of a type come in the order of the
/// expression.
fn bind_and_type(
    binding: &mut NameBinding<'_, '_, '_>,
    expr: &mut Expr,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
    typing: &StatementTyping,
) -> Result<()> {
    let in_function_body = !scope.inlined_functions.is_empty();
    if matches!(expr, Expr::Typed(_)) || (in_function_body && matches!(expr, Expr::Column { .. })) {
        // The statement made the expression from bound parts and the typer
        // typed it, as the equality of JOIN USING. The parser writes no
        // typed node. In the body of an SQL function, the expression can be
        // an argument of the call ([put_arguments_in_subqueries]).
        if in_function_body {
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
    let is_name = matches!(
        expr,
        Expr::Id(_) | Expr::Qualified(..) | Expr::DoublyQualified(..)
    );
    let control = bind_node(binding, expr, scope, resolver)?;
    if is_name {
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
            Expr::RowId {
                database: _database,
                table: _table,
            } => {
                return Err(LimboError::NotSupported(
                    "the row id of a table has no type in this dialect".to_string(),
                ));
            }
            // FIXME(pg-typer-hooks): see typed_using_equality. The merged
            // column of a FULL or RIGHT JOIN needs a typed COALESCE.
            Expr::MergedColumn(_) => {
                return Err(crate::dialect::typer::not_wired(
                    "a column that JOIN USING merges from several tables",
                ));
            }
            // The name is an alias of a result column, and the value of the
            // column took its place. That value is bound and typed.
            Expr::Typed(_) | Expr::SubqueryResult { .. } => return Ok(()),
            other => {
                let node: &'static str = (&*other).into();
                return Err(crate::dialect::typer::not_wired(&format!(
                    "a name that stands for a {node} node"
                )));
            }
        }
    } else if let (WalkControl::Continue, Expr::Cast { expr: arg, .. }) = (&control, &mut *expr) {
        if let Expr::Array { elements } = &mut **arg {
            // PostgreSQL types an ARRAY[] that is cast with the type of the
            // cast (transformTypeCast gives transformArrayExpr the target
            // type), so `ARRAY[]::int4[]` has a type. The typer types the
            // array with the cast, and only the elements are typed here.
            bind_array_elements(binding, elements, scope, resolver, typing)?;
        } else {
            bind_and_type(binding, arg, scope, resolver, typing)?;
        }
    } else if matches!(control, WalkControl::Continue) {
        for_each_child_mut(expr, &mut |child| {
            bind_and_type(binding, child, scope, resolver, typing)
        })?;
    }
    if let Expr::Parameter(ast::Parameter {
        kind: ast::ParameterKind::CallerColumn {
            dialect_type: None, ..
        },
        ..
    }) = expr
    {
        // FIXME(pg-typer-hooks): the parameter stands for a column of the row
        // of the statement that calls a trigger or a foreign key action. It
        // must carry the type of that column, so that the typer can type it.
        return Err(crate::dialect::typer::not_wired(
            "a column of the row of the calling statement",
        ));
    }
    // Parentheses around one expression have no type of their own:
    // PostgreSQL's parser keeps no node for them.
    if let Expr::Parenthesized(exprs) = expr {
        if exprs.len() == 1 {
            let inner = exprs.pop().expect("the list has one expression");
            *expr = *inner;
            return Ok(());
        }
    }
    typing.type_node(expr, binding.tables.as_deref())?;
    // An operator names no schema.
    keep_inlinable_call(binding, expr, false, scope, resolver, typing)
}

/// Makes `expr` an [ast::Typed::InlinableCall] when it is a typed call of
/// an SQL function, or an operator whose function it is: the call, with the
/// expression that stands for it. Stage 2 of the bind puts that expression
/// there ([inline_calls]). The dialect gives the body of the function
/// ([crate::dialect::DialectTyper::sql_body]). It is bound and typed here,
/// with the arguments in its subqueries and with the types of the
/// arguments, because the scope and the state of this bind decide what it
/// can call. The dialect then makes it the value of a call
/// ([crate::dialect::StatementTyper::function_result]), and the arguments
/// take the place of the parameters that are left. The engine has no
/// executor of SQL functions (functions.c in PostgreSQL), so a call that
/// this expression cannot stand for is refused.
///
/// The conditions of PostgreSQL's inline_function that this function still
/// checks: no recursion, no aggregate, window or set-returning call in the
/// body, the volatility of the body, a volatile argument read more than
/// once, and a COLLATE clause in the body. Not checked: SECURITY DEFINER,
/// SET clauses, RETURNS SETOF and a record or polymorphic result, because
/// CREATE FUNCTION refuses them and the built-in functions with a body
/// have none of them; the EXECUTE privilege, which the engine does not
/// have; and context-dependent nodes in the arguments, which the engine
/// does not make.
///
/// FIXME(pg-fmgr-sql): PostgreSQL also calls the function instead of
/// inlining it when an argument that the body reads more than once has a
/// subquery or costs more than 10 operators. This function inlines such a
/// call, which gives the same value when the argument is not volatile.
/// The executor of SQL functions replaces this.
fn keep_inlinable_call(
    binding: &mut NameBinding<'_, '_, '_>,
    expr: &mut Expr,
    written_with_schema: bool,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
    typing: &StatementTyping,
) -> Result<()> {
    let Expr::Typed(typed) = &*expr else {
        return Ok(());
    };
    let (function, args) = match &**typed {
        ast::Typed::Func { function, args, .. } | ast::Typed::Op { function, args, .. } => {
            (*function, args)
        }
        _ => return Ok(()),
    };
    let typer = resolver.catalog.typer();
    let Some(sql) = typer.sql_body(function)? else {
        return Ok(());
    };
    let not_inlined = |why: &str| {
        // FIXME(pg-fmgr-sql): PostgreSQL runs such a call with the executor
        // of SQL functions (functions.c). The engine has no such executor.
        LimboError::NotSupported(format!(
            "a call of the SQL function {} {why} is not supported",
            sql.name
        ))
    };
    if binding.inlined_functions.contains(&function) {
        return Err(not_inlined("that calls itself"));
    }
    let stored_definition = scope
        .self_reference
        .and_then(SelfReference::schema_expr_kind)
        .or_else(|| {
            scope
                .column_default
                .then_some(ast::SchemaExprKind::ColumnDefault)
        })
        .filter(|_| !scope.stored_schema && !written_with_schema)
        .filter(|_| {
            typer
                .written_name_schema(crate::dialect::CallTarget::Function(function))
                .is_some()
        });
    if let Some(kind) = stored_definition {
        // FIXME(pg-search-path): the schema stores the text of the
        // definition, and reads it with only the schema of the dialect's
        // own functions on the search path, so a call must name the schema
        // of a function of a user. PostgreSQL stores the function by its
        // oid. CREATE TABLE and ALTER TABLE store the schema with the text
        // of a CHECK constraint and of a DEFAULT, and CREATE INDEX with
        // the text of an index. The same for a generated column and a call
        // in the body of a function, or a stored oid, replaces this
        // refusal.
        let place = match kind {
            ast::SchemaExprKind::IndexExpression | ast::SchemaExprKind::PartialIndexWhere => {
                "an index"
            }
            ast::SchemaExprKind::GeneratedColumn => "a generated column",
            ast::SchemaExprKind::Check => "a CHECK constraint",
            ast::SchemaExprKind::ColumnDefault => "a DEFAULT",
        };
        return Err(LimboError::NotSupported(format!(
            "function {} is not supported in {place}",
            sql.name
        )));
    }
    let call_type = typing.value_type(expr, binding.tables.as_deref());
    let info = typer.function(function);
    // Each parameter of the body is a Param node of the type of its
    // argument (sql_fn_make_param). PostgreSQL inlines after it assigned the
    // collations, and gives the parameter the input collation of the call.
    // Here the body is bound before the statement assigns the collations,
    // and the statement then assigns them to the body with the arguments
    // in it: in the node, or after stage 2 put the body in its place. Both
    // give the same collations, unless the body has its own COLLATE clause,
    // which is refused below.
    let parameters: Vec<ast::DialectType> = args
        .iter()
        .map(|arg| ast::DialectType::plain(typing.value_type(arg, binding.tables.as_deref()).ty.id))
        .collect();
    let mut body = sql.body;
    // The engine plans a subquery when it binds the expression that has it,
    // so the arguments go into the subqueries of the body before the bind.
    let mut subquery_reads = vec![0usize; args.len()];
    let has_subquery = put_arguments_in_subqueries(&mut body, args, &mut subquery_reads)?;
    if has_subquery
        && (binding.subquery_context.is_none()
            || scope.query.is_none()
            || scope.self_reference.is_some()
            || scope.column_default)
    {
        // Workaround for the missing executor of SQL functions. The engine
        // plans a subquery only in a query, and PostgreSQL calls such a
        // function in an expression that the schema stores too, such as a
        // CHECK constraint or a DEFAULT.
        // FIXME(pg-fmgr-sql): the executor of SQL functions replaces this.
        return Err(not_inlined(
            "whose body has a subquery, in an expression that cannot have a subquery,",
        ));
    }
    for (arg, reads) in args.iter().zip(&subquery_reads) {
        if *reads > 0 {
            check_argument_of_subquery(arg, &sql.name, resolver)?;
        }
    }
    type_parameters(&mut body, &parameters)?;
    // The engine compiles an expression with one call of itself for each
    // level, so the bodies that are bound one inside the other must not
    // make a deeper expression than the engine can compile.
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
    binding.inlined_depth += body_depth;
    let calls_before = binding.inlinable_calls;
    let inlined_functions = binding.inlined_functions.clone();
    let body_scope = BindScope {
        inlined_functions: &inlined_functions,
        ..*scope
    };
    let bound = resolver.catalog.as_caller_of_function_body(|| {
        bind_and_type(binding, &mut body, &body_scope, resolver, typing)
    });
    binding.inlined_depth = depth;
    binding.inlined_functions.pop();
    bound?;
    if binding.inlinable_calls > calls_before {
        // The body that a call carries has its own calls inlined, so that
        // the checks below read the expression that the engine computes.
        put_bodies_in_place_of_calls(&mut body)?;
    }
    typing.function_result(&mut body, call_type, binding.tables.as_deref())?;
    if info.strict {
        typing.strict_function_body(&mut body, &parameters, binding.tables.as_deref())?;
    }
    // PostgreSQL keeps the call when the body is more volatile than the
    // function says, so that the call keeps the volatility of the function.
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
        // FIXME(pg-collation): PostgreSQL gives the inlined body the
        // collation of the call (a CollateExpr), which a COLLATE clause of
        // the body can differ from. The collations of the statement are
        // assigned after the body takes the place of the call.
        return Err(not_inlined("whose body has a COLLATE clause"));
    }
    for (arg, uses) in args.iter().zip(&uses) {
        if *uses > 1 && expr_is_volatile(arg, resolver)? {
            return Err(not_inlined("that reads a volatile argument more than once"));
        }
    }
    walk_expr_mut(&mut body, &mut |node: &mut Expr| -> Result<WalkControl> {
        let Expr::Typed(typed) = node else {
            return Ok(WalkControl::Continue);
        };
        let ast::Typed::Param { parameter, .. } = &**typed else {
            return Ok(WalkControl::Continue);
        };
        *node = args[parameter.index.get() as usize - 1].clone();
        Ok(WalkControl::SkipChildren)
    })?;
    // An argument can be a call that carries its body. Stage 2 leaves only
    // the body, so the node of the call is not counted.
    let mut nodes = 0;
    walk_expr(&body, &mut |node: &Expr| -> Result<WalkControl> {
        let is_call = matches!(node, Expr::Typed(typed) if matches!(**typed, ast::Typed::InlinableCall { .. }));
        nodes += usize::from(!is_call);
        Ok(WalkControl::Continue)
    })?;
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

/// Makes each numbered parameter of `body`, the body of an SQL function, a
/// Param node of the type at its position in `parameters`
/// (sql_fn_make_param in PostgreSQL).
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
            }));
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(())
}

/// Puts a copy of the bound argument of the call in place of each numbered
/// parameter in the subqueries of `body`, the body of an SQL function, and
/// adds the count of the copies of each argument to `reads`. Returns
/// whether `body` has a subquery. A parameter outside of a subquery stays:
/// its argument takes its place after the bind ([keep_inlinable_call]).
fn put_arguments_in_subqueries(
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

/// [put_arguments_in_subqueries] for the SELECT of `node`, when `node` is a
/// subquery expression. Returns whether it is one.
fn put_arguments_in_subquery(node: &mut Expr, args: &[Expr], reads: &mut [usize]) -> Result<bool> {
    // Only SQLite's syntax has IN with the name of a table.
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
        // An argument can be a call that carries its body. Stage 2 of the
        // bind does not walk the plan of a subquery.
        put_bodies_in_place_of_calls(&mut arg)?;
        reads[position] += 1;
        *node = arg;
        Ok(())
    })?;
    Ok(true)
}

/// Refuses `arg`, a bound argument of a call of the SQL function `name`
/// that a subquery of the body of the function reads, when the subquery
/// cannot compute the value that the call has.
fn check_argument_of_subquery(arg: &Expr, name: &str, resolver: &Resolver<'_>) -> Result<()> {
    // Workaround for the missing executor of SQL functions. PostgreSQL
    // computes each argument one time, in the query of the call, and its
    // executor of SQL functions (functions.c) gives the values to the body.
    // Here the subquery of the body computes the argument for each row that
    // it reads. That is the same value only when the argument is not
    // volatile and has no part that the query of the call computes: an
    // aggregate call or a subquery.
    // FIXME(pg-fmgr-sql): the executor of SQL functions, or an argument that
    // the query computes one time for the subquery, replaces this.
    let mut computed_by_query = false;
    walk_expr(arg, &mut |node: &Expr| -> Result<WalkControl> {
        computed_by_query |= match node {
            Expr::SubqueryResult { .. } | Expr::AggregateOfEnclosingQuery { .. } => true,
            Expr::Typed(typed) => matches!(**typed, ast::Typed::Aggregate { .. }),
            _ => false,
        };
        Ok(WalkControl::Continue)
    })?;
    let why = if computed_by_query {
        "an argument with an aggregate call or a subquery"
    } else if expr_is_volatile(arg, resolver)? {
        "a volatile argument"
    } else {
        return Ok(());
    };
    Err(LimboError::NotSupported(format!(
        "a call of the SQL function {name} that reads {why} in a subquery of its body is not supported"
    )))
}

/// Marks the columns that `argument` reads as read by the query of `scope`.
/// `argument` is a bound argument of a call of an SQL function in a
/// subquery of the body of the function ([put_arguments_in_subqueries]). It
/// reads the tables of the queries around the subquery, as a name of an
/// enclosing query does ([bind_id]), so the engine evaluates the subquery
/// for each row of these tables.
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
            // Workaround for the missing executor of SQL functions, which
            // gives the value of the argument to each query of the body.
            // Here the query computes the argument, and it cannot name each
            // table of the queries around it: a subquery in FROM without
            // LATERAL and a LIMIT clause name none.
            // FIXME(pg-fmgr-sql): the executor of SQL functions replaces
            // this.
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

/// Binds and types the elements of an ARRAY[] that a cast types. A nested
/// ARRAY[] stays untyped too, because transformArrayExpr gives it the type of
/// the cast as well.
fn bind_array_elements(
    binding: &mut NameBinding<'_, '_, '_>,
    elements: &mut [Box<Expr>],
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
    typing: &StatementTyping,
) -> Result<()> {
    for element in elements {
        match &mut **element {
            Expr::Array { elements } => {
                bind_array_elements(binding, elements, scope, resolver, typing)?
            }
            element => bind_and_type(binding, element, scope, resolver, typing)?,
        }
    }
    Ok(())
}

/// Binds and types the function call `expr` in a dialect that types, as
/// PostgreSQL's transformFuncCall: it binds and types the arguments, and the
/// typer then chooses the function from their types. Only the chosen function
/// says whether the call is an aggregate, so no name decides it here.
fn bind_typed_call(
    binding: &mut NameBinding<'_, '_, '_>,
    expr: &mut Expr,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
    typing: &StatementTyping,
) -> Result<()> {
    // The arguments are not bound yet, so a table name is still an Id.
    bind_row_arguments(expr, binding.tables.as_deref_mut(), scope, resolver)?;
    // The engine's list of functions does not hold the functions of a
    // dialect that types, so SQLite's check of a call in a schema expression
    // does not apply. The typer chooses the function, and the statement then
    // checks that the expression is immutable
    // (crate::translate::collate::check_schema_expr_is_immutable).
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
    let shape = match &*expr {
        Expr::FunctionCall {
            name: _name,
            distinctness,
            args: _args,
            order_by,
            within_group,
            filter_over,
            schema_expr: _schema_expr,
        } => crate::dialect::CallShape {
            star: false,
            distinct: matches!(distinctness, Some(ast::Distinctness::Distinct)),
            ordered: !order_by.is_empty(),
            within_group: !within_group.is_empty(),
            filter: filter_over.filter_clause.is_some(),
            over: filter_over.over_clause.is_some(),
        },
        Expr::FunctionCallStar {
            name: _name,
            filter_over,
            schema_expr: _schema_expr,
        } => crate::dialect::CallShape {
            star: true,
            distinct: false,
            ordered: false,
            within_group: false,
            filter: filter_over.filter_clause.is_some(),
            over: filter_over.over_clause.is_some(),
        },
        _ => unreachable!("bind_typed_call binds a function call"),
    };
    // The columns that the parts of the call read decide which query
    // computes the call, when it is an aggregate.
    let reads = std::cell::RefCell::new(SubqueryOuterReads::default());
    let parts_scope = BindScope {
        outer_reads: Some(&reads),
        allows_set_returning: false,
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
    for argument in arguments {
        bind_and_type(binding, argument, &parts_scope, resolver, typing)?;
    }
    for term in order_by {
        bind_and_type(binding, term, &parts_scope, resolver, typing)?;
        typing.finish(
            term,
            crate::dialect::ExprPlace::SortOrGroup,
            binding.tables.as_deref(),
        )?;
    }
    if let Some(filter) = filter {
        bind_and_type(binding, filter, &parts_scope, resolver, typing)?;
        typing.finish(
            filter,
            crate::dialect::ExprPlace::Condition { clause: "FILTER" },
            binding.tables.as_deref(),
        )?;
    }
    // FIXME(pg-search-path): the dialect writes the schema of a call into
    // its name, before a dot (see the translator of the PostgreSQL
    // frontend). A schema field of the call replaces this test.
    let written_with_schema =
        matches!(&*expr, Expr::FunctionCall { name, .. } if name.as_str().contains('.'));
    let chosen = typing.call(expr, shape, binding.tables.as_deref())?;
    let reads = reads.into_inner();
    if (binding.checks_function_body || !binding.inlined_functions.is_empty())
        && !matches!(chosen.kind, crate::dialect::CallKind::Scalar)
    {
        // FIXME(pg-fmgr-sql): PostgreSQL inlines only a body with no
        // aggregate, window or set-returning call (inline_function), and
        // runs any other body with the executor of SQL functions.
        return Err(LimboError::NotSupported(
            "an aggregate, window or set-returning call in the body of an SQL function is not supported"
                .to_string(),
        ));
    }
    if let Some(place) = scope.self_reference {
        // As PostgreSQL's check_agglevels_and_constraints and
        // transformWindowFuncCall refuse such a call by the place of the
        // expression.
        let what = match chosen.kind {
            crate::dialect::CallKind::Window => Some("window"),
            crate::dialect::CallKind::Aggregate => Some("aggregate"),
            crate::dialect::CallKind::Scalar | crate::dialect::CallKind::SetReturning => None,
        };
        if let Some(what) = what {
            crate::bail_parse_error!(
                "{what} functions are not allowed in {}",
                place.postgres_place()
            );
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
            // The call is no aggregate, so an aggregate call around it reads
            // what its parts read.
            if let Some(outer) = scope.outer_reads {
                outer.borrow_mut().add(reads);
            }
            if binding.checks_function_body {
                // PostgreSQL inlines a call when it plans a query, so the
                // check of a body at CREATE FUNCTION does not read the
                // bodies of the functions that it calls.
                return Ok(());
            }
            keep_inlinable_call(binding, expr, written_with_schema, scope, resolver, typing)
        }
        crate::dialect::CallKind::Aggregate => {
            assert!(
                !shape.over,
                "the typer gives CallKind::Window for a call with OVER"
            );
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
        // FIXME(pg-typer-hooks): a window call needs a typed node as
        // PostgreSQL's WindowFunc, with the window of the call bound and
        // typed, and the windows of the query must take a function of the
        // dialect. The engine links a window call by the name of the
        // function and by the frame rules of SQLite.
        crate::dialect::CallKind::Window => {
            Err(crate::dialect::typer::not_wired("a window function call"))
        }
        crate::dialect::CallKind::SetReturning => {
            bind_set_returning_call(binding, expr, &chosen, scope, resolver)
        }
    }
}

/// Makes the set-returning call `expr`, for which the typer chose `chosen`,
/// the column of a scan of its function, and adds the scan to the tables of
/// the query, after the tables of FROM. PostgreSQL runs such a call in a
/// ProjectSet node above the join of FROM: each row of the join gives one
/// row for each row of the function (ExecProjectSet). The scan as the last
/// loop of the join gives the same rows in the same order when the query has
/// one such call, the call is a whole result column, and no step of the
/// query runs between the join and the result columns.
fn bind_set_returning_call(
    binding: &mut NameBinding<'_, '_, '_>,
    expr: &mut Expr,
    chosen: &crate::dialect::ChosenCall,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
) -> Result<()> {
    // FIXME(pg-project-set): PostgreSQL also runs a set-returning call in an
    // argument of a function or of an operator of a select list, in GROUP BY
    // and in ORDER BY, and several calls of one select list side by side
    // (ProjectSet, and ExecMakeFunctionResultSet for the arguments). The
    // engine has no step that makes several rows from one row of the join:
    // it computes one value for each expression of a row. A step as
    // ProjectSet would replace the scan and this refusal.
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
    let Expr::FunctionCall { name, .. } = &*expr else {
        unreachable!("the typer keeps the node of a call that returns a set");
    };
    let name = name.as_str().to_string();
    let mut scan = crate::translate::expand::function_scan_table(
        std::mem::take(expr),
        chosen,
        &name,
        None,
        None,
        resolver,
        binder,
        tables,
    )?;
    if scan.table.columns().len() != 1 {
        // FIXME(pg-project-set): the value of a call with several columns is
        // a row (a composite value), which the engine cannot hold in one
        // column of a scan.
        return Err(LimboError::NotSupported(
            "a set-returning function with several columns is supported only in FROM".to_string(),
        ));
    }
    if !tables.joined_tables().is_empty() {
        // The scan is the last loop: the rows of one row of FROM come
        // together, as from ProjectSet.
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

/// Writes the [ast::Typed::Aggregate] node of the aggregate call `expr`, for
/// which the typer chose `chosen`, and lists it in the query that computes
/// it: the nearest query whose column its parts read, or its own query
/// (check_agg_arguments in PostgreSQL).
fn bind_typed_aggregate(
    binding: &mut NameBinding<'_, '_, '_>,
    expr: &mut Expr,
    chosen: &crate::dialect::ChosenCall,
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
    if !scope.allows_aggregates {
        if scope.clause_name() == Some("GROUP BY") {
            crate::bail_parse_error!("aggregate functions are not allowed in the GROUP BY clause");
        }
        crate::bail_parse_error!("misuse of aggregate function {}()", name.as_str());
    }
    let mut nested = false;
    for part in args
        .iter()
        .map(|arg| &**arg)
        .chain(order_by.iter().chain(&within_group).map(|term| &*term.expr))
        .chain(filter_over.filter_clause.as_deref())
    {
        walk_expr(part, &mut |node: &Expr| -> Result<WalkControl> {
            if let Expr::Typed(typed) = node {
                if let ast::Typed::Aggregate { levels_up, .. } = &**typed {
                    nested |= *levels_up == owner;
                }
            }
            Ok(WalkControl::Continue)
        })?;
    }
    if nested {
        crate::bail_parse_error!("aggregate function calls cannot be nested");
    }
    let is_within_group = !within_group.is_empty();
    let distinct = matches!(distinctness, Some(ast::Distinctness::Distinct));
    let mut order_by = order_by;
    if let ([arg], true, true) = (args.as_slice(), distinct, order_by.is_empty()) {
        // PostgreSQL sorts the rows of a DISTINCT aggregate by the argument,
        // ascending and with NULL last, and gives the function the first of
        // the rows that are equal (the SortGroupClause list of
        // Aggref.aggdistinct, which nodeAgg.c sorts by). The engine does that
        // for a call whose ORDER BY key is its DISTINCT argument.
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
        order_by: if is_within_group {
            within_group
        } else {
            order_by
        },
        within_group: is_within_group,
        filter: filter_over.filter_clause.map(|filter| *filter),
        levels_up: owner,
        result: chosen.result.ty,
        collation: chosen.result.collation,
        input_collation: chosen.input_collation,
    }));
    if binding.inlinable_calls > 0 {
        // The query copies the call for the planner now, so stage 2 of the
        // bind runs for the parts of the call here ([inline_calls]).
        put_bodies_in_place_of_calls(expr)?;
    }
    // The query copies the call for the planner now, but PostgreSQL gives the
    // nodes their collations when the clause is complete
    // (assign_aggregate_collations of parse_collate.c). The collations of an
    // aggregate come only from its arguments, so the call gets them here,
    // and the completion of the clause gives it the same ones again.
    resolver.typing.typed().finish(
        expr,
        crate::dialect::ExprPlace::Result,
        binding.tables.as_deref(),
    )?;
    keep_aggregate_code(binding, expr, resolver)?;
    let owner_clause = add_aggregate_of_query(expr, name.as_str(), scope, owner, resolver)?;
    if owner > 0 {
        move_argument_subqueries(binding, scope, owner_clause, subqueries_before)?;
    }
    Ok(())
}

/// Asks the dialect for the code of the aggregate call `call`, and keeps it
/// with the call site for the planner. Refuses a call that the engine cannot
/// run as the dialect says.
fn keep_aggregate_code(
    binding: &NameBinding<'_, '_, '_>,
    call: &Expr,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let typing = resolver.typing.typed();
    let typer = resolver.catalog.typer();
    let Expr::Typed(typed) = call else {
        unreachable!("the caller wrote the Aggregate node");
    };
    let ast::Typed::Aggregate {
        function,
        distinct,
        args,
        within_group,
        input_collation,
        ..
    } = &**typed
    else {
        unreachable!("the caller wrote the Aggregate node");
    };
    let arguments: Vec<ast::ValueType> = args
        .iter()
        .map(|arg| typing.value_type(arg, binding.tables.as_deref()))
        .collect();
    if *within_group {
        return Err(LimboError::NotSupported(
            "an ordered-set aggregate".to_string(),
        ));
    }
    // The engine finds the duplicates of one argument only.
    if *distinct && arguments.len() != 1 {
        return Err(LimboError::NotSupported(
            "DISTINCT in an aggregate call with more than one argument".to_string(),
        ));
    }
    let aggregate = crate::dialect::DialectAggregate {
        site: crate::dialect::CallSite {
            function: Some(*function),
            arguments,
            result: typed.value_type(typer.boolean()),
            input_collation: *input_collation,
        },
        code: typer.aggregate_code(crate::dialect::AggregateRequest::Function(*function))?,
    };
    typing.add_aggregate(call, Arc::new(aggregate));
    Ok(())
}

fn type_bound_expr(
    expr: &mut ast::Expr,
    tables: Option<&TableReferences>,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let context = BoundNames { tables, resolver };
    resolver.catalog.dialect.typing().type_expr(expr, &context)
}

/// [choose_sql_functions] for `expr`, a bound expression that the dialect has
/// not typed yet. Does nothing when the binding met no call of an SQL
/// function.
fn choose_sql_functions_of_typed_arguments(
    binding: &mut NameBinding<'_, '_, '_>,
    expr: &mut Expr,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
) -> Result<()> {
    if !binding.has_call_of_sql_function {
        return Ok(());
    }
    type_bound_expr(expr, binding.tables.as_deref(), resolver)?;
    choose_sql_functions(binding, expr, scope, resolver)?;
    // The query keeps `expr` apart from the expression that holds it, so
    // bind_names does not check its depth.
    crate::translate::catalog::check_inlined_depth(expr)
}

/// Puts the body of an SQL function in place of each call of one in `expr`.
/// The dialect chooses the function from the types of the arguments. A call
/// inside an argument is done before the call that takes the argument, so
/// each call has arguments with types.
///
/// Returns the number of expressions that the bodies added to `expr`. The
/// bodies that take the place of the calls in the arguments of a call count
/// for that call, so one limit holds for a call with all the calls inside
/// it.
fn choose_sql_functions(
    binding: &mut NameBinding<'_, '_, '_>,
    expr: &mut Expr,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
) -> Result<usize> {
    let mut added = 0usize;
    for_each_child_mut(expr, &mut |child| {
        added = added.saturating_add(choose_sql_functions(binding, child, scope, resolver)?);
        Ok(())
    })?;
    let Expr::FunctionCall {
        name,
        distinctness,
        args,
        order_by,
        within_group,
        filter_over,
        schema_expr: _,
    } = &*expr
    else {
        return Ok(added);
    };
    let is_call_of_sql_function = !matches!(
        resolver
            .catalog
            .find_sql_function(name.as_str(), args.len(), WrittenCall::ByStatement)?,
        SqlFunctionLookup::None
    );
    if !is_call_of_sql_function || !within_group.is_empty() {
        return Ok(added);
    }
    let clauses = AggregateClauses::new(distinctness, order_by, within_group, filter_over);
    let types = argument_types(args, binding.tables.as_deref(), resolver);
    let body = resolver.catalog.choose_sql_function(
        name.as_str(),
        args,
        clauses,
        &|| types.clone(),
        &mut added,
        &mut |body| {
            let was_in_body = std::mem::replace(&mut binding.binds_sql_function_body, true);
            let bound = bind_expr(binding, body, scope, resolver);
            binding.binds_sql_function_body = was_in_body;
            bound.map(|_stopped| ())
        },
    )?;
    let Some(body) = body else {
        unreachable!("the call of {name} is a call of an SQL function");
    };
    binding.inlined_call = true;
    *expr = Expr::Parenthesized(vec![Box::new(body)]);
    Ok(added)
}

/// What the dialect reads from the engine when it types an expression that
/// [bind_names] bound.
struct BoundNames<'a, 'r> {
    tables: Option<&'a TableReferences>,
    resolver: &'a Resolver<'r>,
}

impl ast::TypingContext for BoundNames<'_, '_> {
    /// The type the dialect assigns to this column.
    fn column_type(&self, table: ast::TableInternalId, column: usize) -> Option<ast::DialectType> {
        let (_, table) = self.tables?.find_table_by_internal_id(table)?;
        table_column_dialect_type(table, column, self.resolver)
    }

    fn has_function(&self, function: ast::FunctionId, arg_count: usize) -> bool {
        self.resolver
            .resolve_function_id(function, arg_count)
            .is_ok_and(|func| !func.is_aggregate())
    }

    fn is_sql_function_call(&self, name: &str, arg_count: usize) -> bool {
        !matches!(
            self.resolver.catalog.resolve_sql_function(name, arg_count),
            Ok(None)
        )
    }
}

/// What the engine tells the dialect about `tables` while the dialect types or
/// converts an expression whose names are bound to them.
pub(crate) fn typing_context<'a, 'r>(
    tables: Option<&'a TableReferences>,
    resolver: &'a Resolver<'r>,
) -> impl ast::TypingContext + 'a {
    BoundNames { tables, resolver }
}

/// The type the dialect assigns to `expr`, whose names are bound to `tables`.
pub(crate) fn expr_dialect_type(
    expr: &Expr,
    tables: Option<&TableReferences>,
    resolver: &Resolver,
) -> Option<ast::DialectType> {
    match expr {
        Expr::TypedConst { value: _value, ty } => Some(*ty),
        Expr::TypedCall {
            function: _function,
            args: _args,
            result,
            comparison: _comparison,
        } => Some(ast::DialectType {
            id: *result,
            modifier: ast::TypeMod::NONE,
        }),
        Expr::Column {
            database: _database,
            table,
            column,
            is_rowid_alias: _is_rowid_alias,
        } => {
            let (_, table) = tables?.find_table_by_internal_id(*table)?;
            table_column_dialect_type(table, *column, resolver)
        }
        _ => None,
    }
}

/// The type the dialect assigns to column `column` of `table`.
fn table_column_dialect_type(
    table: &Table,
    column: usize,
    resolver: &Resolver,
) -> Option<ast::DialectType> {
    let table = match table {
        Table::BTree(table) => table,
        Table::FromClauseSubquery(subquery) => {
            return subquery.dialect_column_types.get(column).copied().flatten();
        }
        // FIXME(pg-catalog): columns of virtual tables and of the input of a
        // recursive CTE get no type.
        Table::Virtual(_) | Table::RecursiveCteInput(_) => return None,
    };
    // FIXME(pg-ctas-strict): CREATE TABLE AS makes a non-STRICT table, whose
    // columns can hold values of any type. Remove this check when those
    // tables are STRICT.
    if !table.is_strict {
        return None;
    }
    column_dialect_type(table.columns().get(column)?, resolver)
}

/// The type the dialect assigns to the declared type of `column`.
pub(crate) fn column_dialect_type(
    column: &Column,
    resolver: &Resolver,
) -> Option<ast::DialectType> {
    // FIXME(pg-catalog): a column stores only its type name, which drops the
    // array dimensions and the type modifier. Remove this check when columns
    // store an oid and a typmod.
    if !column.ty_params.is_empty() || column.is_array() {
        return None;
    }
    resolver
        .catalog
        .dialect
        .typing()
        .declared_type(&column.ty_str)
}

/// The state of one [bind_names] call. The function calls in the expression
/// bind their parts with nested walks, which share it.
struct NameBinding<'t, 'p, 'b> {
    tables: Option<&'t mut TableReferences>,
    subquery_context: Option<(&'p mut BindContext<'b>, &'p Arc<crate::Connection>)>,
    /// The last error, as SQLite's pParse->zErrMsg: each sqlite3ErrorMsg
    /// replaces the message before it.
    error: Option<LimboError>,
    /// Whether a call of an SQL function in the expression was inlined.
    inlined_call: bool,
    /// Whether the expression has a call of an SQL function, which stays a
    /// call until its arguments have types.
    has_call_of_sql_function: bool,
    /// Whether the binding binds the body of an SQL function, before the
    /// arguments of the call take the place of its parameters.
    binds_sql_function_body: bool,
    /// The count of the [ast::Typed::InlinableCall] nodes that the bind
    /// wrote, for stage 2 ([inline_calls]).
    inlinable_calls: usize,
    /// In a dialect that types, the SQL functions whose bodies are being
    /// bound, the innermost last ([keep_inlinable_call]).
    inlined_functions: Vec<ast::FunctionId>,
    /// The sum of the depths of the bodies in [Self::inlined_functions].
    inlined_depth: usize,
    /// The expressions that the inlined bodies added to the expression.
    inlined_expressions: usize,
    /// Whether the expression is the body of an SQL function that CREATE
    /// FUNCTION checks ([check_typed_sql_function_body]).
    checks_function_body: bool,
}

/// What [inline_call] found an expression to be.
enum SqlFunctionCall {
    /// It is not a call of an SQL function, or it is one that stays a call.
    No,
    /// The types of the arguments choose the function, so the call stays
    /// until the arguments are bound.
    ChosenLater,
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
        match inline_call(node, scope, resolver)? {
            SqlFunctionCall::ChosenLater => {
                binding.has_call_of_sql_function = true;
                // The walk binds the arguments. choose_sql_functions puts the
                // body of the function in place of the call once they have
                // their types.
                return Ok(WalkControl::Continue);
            }
            SqlFunctionCall::No => {}
        }
        if matches!(
            node,
            Expr::FunctionCall { .. } | Expr::FunctionCallStar { .. }
        ) {
            bind_call(binding, node, scope, resolver)?;
            return Ok(WalkControl::SkipChildren);
        }
        let is_name = matches!(
            node,
            Expr::Id(_) | Expr::Qualified(..) | Expr::DoublyQualified(..)
        );
        let is_subquery = matches!(
            node,
            Expr::Subquery(_) | Expr::Exists(_) | Expr::InSelect { .. } | Expr::InTable { .. }
        );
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

/// Replaces `expr`, when it is a call of an SQL function, by the body of the
/// function in parentheses, with the arguments in place of the parameters.
/// Returns whether it did. An expression of the stored schema keeps the
/// call: a statement that evaluates it inlines the call with the definition
/// that the function has then. Fails when the expression cannot have such a
/// call.
fn inline_call(
    expr: &mut Expr,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
) -> Result<SqlFunctionCall> {
    let Expr::FunctionCall {
        name,
        distinctness,
        args,
        order_by,
        within_group,
        filter_over,
        schema_expr: _,
    } = &*expr
    else {
        return Ok(SqlFunctionCall::No);
    };
    // ALTER TABLE binds the new column of a table as an expression of the
    // stored schema, so this also checks an expression of that kind.
    if let Some(place) = scope
        .self_reference
        .and_then(SelfReference::place_without_sql_functions)
    {
        resolver
            .catalog
            .refuse_sql_function_call(name.as_str(), args.len(), place)?;
    }
    if scope.stored_schema {
        return Ok(SqlFunctionCall::No);
    }
    let clauses = AggregateClauses::new(distinctness, order_by, within_group, filter_over);
    if clauses.within_group == 0 {
        // PostgreSQL chooses the function of a call from the types of its
        // arguments (ParseFuncOrColumn), so the call stays until they are
        // bound and typed.
        return Ok(
            match resolver.catalog.find_sql_function(
                name.as_str(),
                args.len(),
                WrittenCall::ByStatement,
            )? {
                SqlFunctionLookup::None => SqlFunctionCall::No,
                SqlFunctionLookup::Found(_) | SqlFunctionLookup::NeedsArgumentTypes(_) => {
                    SqlFunctionCall::ChosenLater
                }
            },
        );
    }
    // An SQL function is not an aggregate, so the engine refuses a call of
    // one with WITHIN GROUP, whatever the types of its arguments are.
    let inlined = resolver.catalog.inline_function_call(
        name.as_str(),
        args,
        clauses,
        0,
        WrittenCall::ByStatement,
    )?;
    crate::turso_assert!(
        inlined.is_none(),
        "a call of an SQL function with WITHIN GROUP is refused"
    );
    Ok(SqlFunctionCall::No)
}

/// Fails when `expr`, a call that the statement writes, calls nextval,
/// currval or setval on a sequence that a qualified name in the text of the
/// call names, and the role of the statement lacks USAGE on that namespace.
/// PostgreSQL reads the text as a regclass when it analyzes the statement,
/// and that lookup needs USAGE. A definition that is stored keeps the
/// sequence it found, so the call in a column default needs no USAGE: the
/// caller does not check one, and neither does the call of a DEFAULT that an
/// INSERT writes into a row. The text may not be the stored name of a
/// sequence either: PostgreSQL has no such name, and it would get past the
/// check of USAGE.
pub(crate) fn check_sequence_namespace_usage(expr: &Expr, resolver: &Resolver<'_>) -> Result<()> {
    let Expr::FunctionCall {
        name,
        args,
        schema_expr,
        ..
    } = expr
    else {
        return Ok(());
    };
    if !is_sequence_function(name.as_str())
        || schema_expr.0 == Some(ast::SchemaExprKind::ColumnDefault)
    {
        return Ok(());
    }
    let Some(Expr::Literal(ast::Literal::String(text))) = args.first().map(AsRef::as_ref) else {
        return Ok(());
    };
    let rules = resolver.schema().ident_rules();
    let written = dequote(text);
    let names = rules.names_in_text(&written);
    let qualifier = match names.as_deref() {
        Some([qualifier, _]) => qualifier,
        Some([name]) => {
            let name = normalize_ident(rules, name);
            if resolver.sequence_of_mangled_name(&name).is_some() {
                return Err(LimboError::ParseError(format!(
                    "sequence \"{written}\" does not exist"
                )));
            }
            return Ok(());
        }
        _ => return Ok(()),
    };
    let qualifier = normalize_ident(rules, qualifier);
    match resolver.namespace_named(&qualifier) {
        Some(namespace) => resolver
            .catalog
            .check_namespace_usage(namespace, &qualifier),
        None => Ok(()),
    }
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
    // The arguments are not bound yet, so a table name is still an Id.
    bind_row_arguments(expr, binding.tables.as_deref_mut(), scope, resolver)?;
    let mut error = function_call_error(expr, scope.stored_schema, resolver);
    if error.is_none() && !scope.stored_schema {
        error = check_sequence_namespace_usage(expr, resolver).err();
    }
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
        error = Some(LimboError::ParseError(format!(
            "misuse of window function {}()",
            name.as_str()
        )));
    } else if aggregate.is_some() && !scope.allows_aggregates {
        error = Some(LimboError::ParseError(format!(
            "misuse of aggregate function {}()",
            name.as_str()
        )));
    }
    if let Some(error) = error {
        let (arguments, _) = function_call_parts(expr);
        if resolver.catalog.dialect.binding_stops_at_first_error() {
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
    let mut frame = None;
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
            frame = window.frame_clause.as_mut();
        }
    }
    bind_list(binding, filter.into_iter(), &components_scope, resolver)?;
    if let Some(frame) = frame {
        for bound in std::iter::once(&mut frame.start).chain(frame.end.as_mut()) {
            if let ast::FrameBound::Preceding(e) | ast::FrameBound::Following(e) = bound {
                bind_expr(binding, e, &components_scope, resolver)?;
            }
        }
    }
    if binding.error.is_some() {
        return Ok(());
    }
    settle_call_before_listing(binding, expr, scope, resolver)?;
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
    if binding.error.is_none() {
        for expr in bound
            .partition_by
            .iter_mut()
            .chain(bound.order_by.iter_mut().map(|(expr, _, _)| expr))
        {
            choose_sql_functions_of_typed_arguments(binding, expr, scope, resolver)?;
            read_literal_operands(expr, binding.tables.as_deref(), resolver)?;
            check_custom_types(expr, binding.tables.as_deref(), resolver)?;
        }
    }
    let mut windows = windows.borrow_mut();
    let def = windows
        .1
        .iter_mut()
        .rfind(|def| def.name == name)
        .expect("the named window is still in the list");
    def.bound = Some(bound);
    Ok(())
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
    settle_call_before_listing(binding, expr, scope, resolver)?;
    // The aggregate is listed under the function the dialect chooses for it.
    choose_aggregate_function(expr, binding.tables.as_deref(), resolver)?;
    let owner_clause = match add_aggregate_of_query(expr, name, scope, owner, resolver) {
        Ok(owner_clause) => owner_clause,
        Err(error) => {
            report_error(binding, error, resolver)?;
            return Ok(());
        }
    };
    if owner > 0 {
        // The subqueries in the arguments are evaluated with the
        // arguments, by the query that computes the aggregate.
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
                    // This query reads the aggregate, so it still reads the
                    // tables of the enclosing queries that the subquery
                    // reads, as SQLite marks each query between them with
                    // NC_VarSelect.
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
        *expr = Expr::AggregateOfEnclosingQuery {
            call: Box::new(std::mem::take(expr)),
            queries_out: owner,
        };
    }
    Ok(())
}

/// Gives the subqueries in the arguments of an aggregate call to the query
/// that computes the call, when it is an enclosing query of `scope`: that
/// query evaluates them with the arguments. `subqueries_before` is the number
/// of subqueries that the query of `scope` had before the arguments were
/// bound, and `owner_clause` is the clause of the query that computes the
/// call.
fn move_argument_subqueries(
    binding: &mut NameBinding<'_, '_, '_>,
    scope: &BindScope<'_>,
    owner_clause: &BindScope<'_>,
    subqueries_before: usize,
) -> Result<()> {
    // The subqueries in the arguments are evaluated with the
    // arguments, by the query that computes the aggregate.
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
                // This query reads the aggregate, so it still reads the
                // tables of the enclosing queries that the subquery
                // reads, as SQLite marks each query between them with
                // NC_VarSelect.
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

/// Applies to the call `expr` every choice of the dialect that
/// `bind_names` would apply to the expression that holds it later. The query
/// lists a copy of an aggregate or window call, and translation finds the call
/// by that copy, so the call must not change after it is listed. The
/// resolver's choices come first, because the typer then types the casts that
/// they write.
fn settle_call_before_listing(
    binding: &mut NameBinding<'_, '_, '_>,
    expr: &mut Expr,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
) -> Result<()> {
    for_each_child_mut(expr, &mut |part| {
        choose_sql_functions_of_typed_arguments(binding, part, scope, resolver)?;
        read_literal_operands(part, binding.tables.as_deref(), resolver)
    })?;
    resolver.catalog.dialect.typing().type_expr(
        expr,
        &BoundNames {
            tables: binding.tables.as_deref(),
            resolver,
        },
    )
}

/// Keeps `error` as the error of the binding. SQLite goes on and binds the
/// rest of the expression, and a later error replaces this one. With a dialect
/// whose binding stops at the first error, it returns `error`.
fn report_error(
    binding: &mut NameBinding<'_, '_, '_>,
    error: LimboError,
    resolver: &Resolver<'_>,
) -> Result<()> {
    if resolver.catalog.dialect.binding_stops_at_first_error() {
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
    // A parameter in the body of an SQL function stands for an argument of
    // the call, and is not a parameter of the statement.
    let is_parameter_of_function =
        binding.binds_sql_function_body && matches!(expr, Expr::Parameter(_));
    if let (Some(kind), false) = (scope.self_reference, is_parameter_of_function) {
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
        Expr::Subquery(_) | Expr::Exists(_) | Expr::InSelect { .. } | Expr::InTable { .. } => {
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
            return bind_qualified(expr, referenced_tables, excluded, scope, resolver);
        }
        Expr::DoublyQualified(..) => {
            return bind_doubly_qualified(expr, referenced_tables, excluded, scope, resolver);
        }
        // INSERT replaces a DEFAULT in VALUES with the column's default
        // before binding, so any DEFAULT left is misplaced.
        Expr::Default => {
            crate::bail_parse_error!("DEFAULT is only valid in INSERT VALUES");
        }
        Expr::Parameter(parameter) => check_declared_parameter_type(parameter, resolver)?,
        _ => {}
    }
    Ok(WalkControl::Continue)
}

/// The typer reads the type of a declared parameter from the registry, so a
/// name that is not in it is an error here.
fn check_declared_parameter_type(
    parameter: &ast::Parameter,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let ast::ParameterKind::Declared(ty) = &parameter.kind else {
        return Ok(());
    };
    if resolver.schema().get_type_def_unchecked(&ty.name).is_none() {
        crate::bail_parse_error!(
            "the type {} of parameter ${} is not a registered type",
            ty.name,
            parameter.index
        );
    }
    Ok(())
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
        crate::bail_parse_error!("no such column: {}", id.as_str());
    };
    // The key borrows the name when the name is already in key form.
    let normalized_id = resolver.schema().ident_rules().key(id.as_str());

    let alias = find_result_column_by_alias(
        resolver.schema().ident_rules(),
        scope.aliases,
        &normalized_id,
    );
    if alias.is_none() || !scope.aliases_before_columns {
        let joined_tables = referenced_tables.joined_tables();
        // First check joined tables
        if let Some(resolved_column) =
            resolve_unqualified_column_except(joined_tables, id.as_str(), excluded)?
        {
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
                if let Some(row_id_expr) =
                    parse_row_id(&normalized_id, joined_tables[0].internal_id, || {
                        joined_tables.len() != 1
                    })?
                {
                    if !btree.has_rowid {
                        crate::bail_parse_error!("no such column: {}", id.as_str());
                    }
                    referenced_tables.select_rowid(joined_tables[0].internal_id);
                    *expr = row_id_expr;
                    return Ok(WalkControl::Continue);
                }
            } else if let Table::Virtual(_) = &joined_table.table {
                if let Some(row_id_expr) =
                    parse_row_id(&normalized_id, joined_tables[0].internal_id, || {
                        joined_tables.len() != 1
                    })?
                {
                    referenced_tables.select_rowid(joined_tables[0].internal_id);
                    *expr = row_id_expr;
                    return Ok(WalkControl::Continue);
                }
            }
        }
    }

    // Like SQLite, this query's own aliases come after its columns, unless
    // the clause names aliases first, and before the enclosing queries.
    if let Some(result_column) = alias {
        // Like SQLite's lookupName. It reports both errors,
        // and the last one wins.
        if !scope.allows_windows && contains_over_clause(&result_column.expr) {
            crate::bail_parse_error!("misuse of aliased window function {}", normalized_id);
        }
        if !scope.allows_aggregates && result_column.contains_aggregates {
            crate::bail_parse_error!("misuse of aliased aggregate {}", normalized_id);
        }
        *expr = result_column.expr.clone();
        copy_subqueries_of_alias_value(
            expr,
            scope,
            scope,
            0,
            Some(referenced_tables),
            resolver,
            subquery_context,
        )?;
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
    if let Some((resolved_column, alias)) =
        resolve_unqualified_outer_name(referenced_tables, scope, &normalized_id)?
    {
        *expr = resolved_column.expr;
        for (table_id, column_index) in resolved_column.source_columns {
            referenced_tables.mark_column_used(table_id, column_index);
        }
        if let Some((alias_scope, depth)) = alias {
            copy_subqueries_of_alias_value(
                expr,
                alias_scope,
                scope,
                depth,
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
        crate::bail_parse_error!("no such column: {}", id.as_str())
    }
}

/// Binds a name qualified by a table for [bind_node].
#[inline(never)]
fn bind_qualified(
    expr: &mut Expr,
    referenced_tables: &mut Option<&mut TableReferences>,
    excluded: &[TableInternalId],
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
        crate::bail_parse_error!("no such column: {}.{}", tbl.as_str(), id.as_str());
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
        // Dot-notation fallback for struct/union field access (DuckDB-style precedence).
        //
        // For `a.b`, resolution order is:
        //   1. a=table, b=column       (handled above — if we're here, this failed)
        //   2. a=column, b=struct field (handled below)
        //
        // This means table references always win over struct field access.
        // If a table `t` has a struct column also named `t` with field `x`,
        // `t.x` resolves as table.column, not column.field. The user can
        // disambiguate with an alias: `SELECT s.t.x FROM t AS s`.
        //
        // We do NOT reject ambiguous schemas at CREATE TABLE time because
        // the combinatorial explosion (CREATE TYPE, CREATE TABLE, ALTER TABLE)
        // makes that impractical. Deterministic precedence is sufficient.
        if let Some(m) = find_custom_type_column(
            referenced_tables,
            &normalized_table_name,
            resolver,
            excluded,
        )? {
            *expr = make_field_access_expr(
                m.table_id,
                m.col_idx,
                m.is_rowid_alias,
                &normalized_id,
                m.type_def,
            )?;
            referenced_tables.mark_column_used(m.table_id, m.col_idx);
            return Ok(WalkControl::Continue);
        }
        if resolver
            .catalog
            .dialect
            .unknown_qualifier_is_missing_table()
        {
            crate::bail_parse_error!("no such table: {}", normalized_table_name);
        }
        crate::bail_parse_error!("no such column: {}.{}", tbl.as_str(), id.as_str());
    }
    match qualified_match {
        QualifiedNameMatch::Found(table_id, column) => {
            if let Some(kind) = scope.self_reference {
                kind.refuse_qualified(column, &format!("{tbl}.{id}"))?;
            }
            bind_qualified_name(expr, referenced_tables, table_id, column)
        }
        QualifiedNameMatch::Ambiguous => {
            crate::bail_parse_error!("ambiguous column name: {}.{}", tbl.as_str(), id.as_str())
        }
        QualifiedNameMatch::NoColumn => {
            crate::bail_parse_error!("no such column: {}.{}", tbl.as_str(), id.as_str())
        }
        QualifiedNameMatch::NoTable => unreachable!("handled above"),
    }
    Ok(WalkControl::Continue)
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
        crate::bail_parse_error!(
            "no such column: {}.{}.{}",
            db_name_str,
            tbl_name_str,
            col_name_str
        );
    };
    let normalized_col_name = normalize_ident(resolver.schema().ident_rules(), &col_name_str);

    // DoublyQualified: `a.b.c` — DuckDB-style precedence:
    //   1. a=database, b=table, c=column     (tried first)
    //   2. a=table,    b=column, c=struct field  (fallback)
    //
    // Same principle as Qualified: schema-level references always win.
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
                crate::bail_parse_error!(
                    "no such column: {}.{}.{}",
                    db_name_str,
                    tbl_name_str,
                    col_name_str
                )
            }
            QualifiedNameMatch::Ambiguous => crate::bail_parse_error!(
                "ambiguous column name: {}.{}.{}",
                db_name_str,
                tbl_name_str,
                col_name_str
            ),
            QualifiedNameMatch::NoTable => {}
        }
    }

    // Try db.table.column interpretation first. If database resolves AND
    // the table+column exist, use that. Otherwise fall through to
    // table.column.field for struct/union field access.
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
                    return Err(LimboError::ParseError(format!(
                        "table {normalized_tbl_name} is not in FROM clause — \
                         cross-database column references require the table to be explicitly joined"
                    )));
                }
            }
        }
    }
    if !resolved_as_db_table_col {
        // db.table.column failed — try table.column.field for struct/union
        let normalized_tbl_name = normalize_ident(resolver.schema().ident_rules(), &db_name_str);
        let normalized_col = normalize_ident(resolver.schema().ident_rules(), &tbl_name_str);
        let field_name = normalize_ident(resolver.schema().ident_rules(), &col_name_str);
        let matching_tbl = referenced_tables
            .find_table_and_internal_id_by_identifier(&normalized_tbl_name)
            .filter(|(tbl_id, _)| !excluded.contains(tbl_id));
        if let Some((tbl_id, tbl)) = matching_tbl {
            let col_idx = tbl.columns().iter().position(|c| {
                crate::schema::ident::same(
                    resolver.schema().ident_rules(),
                    &c.name,
                    &normalized_col,
                )
            });
            if let Some(col_idx) = col_idx {
                let col = &tbl.columns()[col_idx];
                let type_def = resolver.schema().get_type_def_unchecked(&col.ty_str);
                let is_struct_or_union = type_def
                    .map(|td| td.is_struct() || td.is_union())
                    .unwrap_or(false);
                if is_struct_or_union {
                    *expr = make_field_access_expr(
                        tbl_id,
                        col_idx,
                        col.is_rowid_alias(),
                        &field_name,
                        type_def.unwrap(),
                    )?;
                    referenced_tables.mark_column_used(tbl_id, col_idx);
                    return Ok(WalkControl::Continue);
                } else {
                    // Column exists but is not a struct/union type
                    return Err(LimboError::ParseError(format!(
                        "column '{normalized_col}' is not a STRUCT or UNION type; \
                         cannot access field '{field_name}'"
                    )));
                }
            }
        }
        // Fallback (3): column.field.subfield for nested struct/union access
        // Handles:
        //   data.telegram.chat_id — UNION column, variant with struct type
        //   data.sub.a            — STRUCT column, struct-typed field, sub-field
        let col_name_norm = normalize_ident(resolver.schema().ident_rules(), &db_name_str);
        let mid_name = normalize_ident(resolver.schema().ident_rules(), &tbl_name_str);
        let leaf_field = normalize_ident(resolver.schema().ident_rules(), &col_name_str);
        if let Some((nested_expr, tbl_id, col_idx)) = try_resolve_nested_field_access(
            referenced_tables,
            &col_name_norm,
            &mid_name,
            &leaf_field,
            resolver,
            excluded,
        )? {
            *expr = nested_expr;
            referenced_tables.mark_column_used(tbl_id, col_idx);
        } else {
            return Err(LimboError::ParseError(format!(
                "no such column: {db_name_str}.{tbl_name_str}.{col_name_str}"
            )));
        }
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
    // The array, struct and union functions have their own arity messages,
    // which must come before the generic arity check below.
    if matches!(expr, Expr::FunctionCall { .. }) {
        if let Err(error) = validate_custom_type_function_call(name.as_str(), args, resolver) {
            return Some(error);
        }
    }
    // add_aggregate reports an ordered-set aggregate that does not exist.
    if within_group {
        return None;
    }
    match resolver.resolve_function(name.as_str(), args.len()) {
        Err(error) => Some(error),
        Ok(None)
            if resolver
                .catalog
                .dialect
                .chooses_function_named(name.as_str()) =>
        {
            None
        }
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
        Ok(None) => Some(LimboError::ParseError(format!(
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
            crate::bail_parse_error!("no such function: {name}");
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
        Expr::Subquery(_) | Expr::Exists(_) | Expr::InSelect { .. } | Expr::InTable { .. } => {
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
pub(crate) fn is_window_function_call(expr: &Expr, resolver: &Resolver<'_>) -> bool {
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
/// function is called.
fn contains_over_clause(expr: &Expr) -> bool {
    let mut found = false;
    let _ = walk_expr(expr, &mut |e: &Expr| -> Result<WalkControl> {
        if let Expr::FunctionCall { filter_over, .. } | Expr::FunctionCallStar { filter_over, .. } =
            e
        {
            found |= filter_over.over_clause.is_some();
        }
        Ok(WalkControl::Continue)
    });
    found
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
    let mut owner_clause = scope;
    for _ in 0..owner {
        owner_clause = owner_clause
            .parent
            .expect("the query that computes an aggregate encloses the clause");
    }
    // Like SQLite's sqlite3Select, a query computes only the aggregates of its
    // result columns, ORDER BY and HAVING (sqlite3ExprAnalyzeAggList). The
    // code that reads another one reports the misuse.
    match owner_clause.clause {
        SubqueryOrigin::SelectGroupBy => {
            crate::bail_parse_error!("aggregate functions are not allowed in the GROUP BY clause")
        }
        _ if owner_clause.computes_aggregates => {}
        // DISTINCT ON terms are bound with the ORDER BY clause.
        // FIXME(pg-sort-term-aggregate): PostgreSQL makes the query an
        // aggregate query when ORDER BY or DISTINCT ON calls an aggregate
        // (analyze.c, parseCheckAggregates). tursopg does not compute such an
        // aggregate, so the code that reads it reports the misuse (42803).
        // Adding the aggregate to this query would replace this arm.
        SubqueryOrigin::SelectOrderBy if resolver.catalog.dialect.sort_term_allows_aggregate() => {
            return Ok(owner_clause);
        }
        _ if resolver.catalog.dialect.binding_stops_at_first_error() => {
            crate::bail_parse_error!("misuse of aggregate: {}()", name)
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
        *held.borrow_mut() = Some(LimboError::ParseError(format!(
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
    // Two equal scalar subqueries of one clause share one evaluation. An
    // ARRAY subquery gives another value than a scalar subquery of the same
    // SELECT, so it shares none.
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
        crate::dialect::ResultListUse::Query,
    )?;
    let column_count = plan.select_result_columns().len();
    resolver.typing.set_subquery_columns(subquery_id, &plan);
    let query_type = if is_exists {
        SubqueryType::Exists { result_reg: 0 }
    } else if is_array {
        // Only a statement with a typer writes an ARRAY subquery.
        resolver.typing.typed();
        SubqueryType::Array { result_reg: 0 }
    } else if plan.result_value_types().is_some() {
        // The typer gave the columns their types, and no engine rule gives
        // them a type or an affinity.
        if lhs.is_some() {
            SubqueryType::In {
                cursor_id: 0,
                affinity_str: Arc::default(),
                // The typer writes the comparison when it types the node.
                tests: Vec::new(),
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
        resolver.subqueries.insert_in_column_types(
            subquery_id,
            (0..column_count)
                .map(|i| super::expr_type::query_column_type(&plan, i, resolver))
                .collect(),
        );
        SubqueryType::In {
            cursor_id: 0,
            affinity_str: Arc::default(),
            tests: Vec::new(),
        }
    } else {
        // Like SQLite, a compound takes the affinity of its last SELECT.
        let columns: Vec<_> = plan
            .select_result_columns()
            .iter()
            .enumerate()
            .map(
                |(i, result_col)| crate::translate::emitter::RowValueSubqueryColumn {
                    affinity: get_expr_affinity(
                        &result_col.expr,
                        &ExprContext::new(Some(plan.select_table_references()), resolver),
                    ),
                    expr_type: super::expr_type::query_column_type(&plan, i, resolver),
                },
            )
            .collect();
        if let ([column], Some(tables)) = (columns.as_slice(), referenced_tables) {
            tables.add_scalar_subquery_affinity(subquery_id, column.affinity);
        }
        resolver.subqueries.insert_row_value(
            subquery_id,
            crate::translate::emitter::RowValueSubquery { columns },
        );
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
        preferred_eval_after_table: None,
    });
    Ok(())
}

/// Gives each subquery in `value`, a copy of the value of an alias of
/// `alias_scope`, a copy of its own, as SQLite's resolveAlias copies the
/// Select of a subquery with sqlite3ExprDup. The copy gets a new id and goes
/// to `scope.subqueries`. Its tables keep their ids, as sqlite3SrcListDup keeps
/// iCursor: the copies are evaluated one after another and can share cursors.
/// `depth` is the number of queries between the query of `alias_scope` and the
/// query of `scope`.
fn copy_subqueries_of_alias_value(
    value: &mut Expr,
    alias_scope: &BindScope<'_>,
    scope: &BindScope<'_>,
    depth: usize,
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
        let mut copy = alias_scope
            .query
            .expect("the query of an alias with a subquery has a subquery list")
            .subqueries
            .borrow()
            .iter()
            .find(|subquery| subquery.internal_id == *subquery_id)
            .expect("an alias's subquery is in the list of the alias's query")
            .clone();
        let copy_id = binder.table_reference_counter.next();
        if let Some(columns) = resolver
            .subqueries
            .row_value(*subquery_id)
            .map(|subquery| subquery.columns.clone())
        {
            if let ([column], Some(tables)) = (columns.as_slice(), referenced_tables.as_deref_mut())
            {
                tables.add_scalar_subquery_affinity(copy_id, column.affinity);
            }
            resolver.subqueries.insert_row_value(
                copy_id,
                crate::translate::emitter::RowValueSubquery { columns },
            );
        }
        if let Some(types) = resolver.subqueries.in_column_types(*subquery_id) {
            let types = types.to_vec();
            resolver.subqueries.insert_in_column_types(copy_id, types);
        }
        copy.internal_id = copy_id;
        copy.same_query = None;
        copy.origin = scope.clause;
        copy.eval_phase = scope.clause.phase_floor();
        // The copy reads the aggregate in the clause that names the alias,
        // as add_aggregate_of_query does for a subquery written there.
        if let (0, Some((0, _)), SubqueryOrigin::SelectGroupBy) =
            (depth, &copy.reads_aggregate, scope.clause)
        {
            crate::bail_parse_error!("aggregate functions are not allowed in the GROUP BY clause");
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
pub(crate) fn for_each_outer_read(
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

/// Replaces each argument of the function call `expr` that names the row of
/// a table with a record of the columns of the row. Only a function that
/// takes records has such arguments. For any other function the name of a
/// table is not a value, as in SQLite.
fn bind_row_arguments(
    expr: &mut ast::Expr,
    tables: Option<&mut TableReferences>,
    scope: &BindScope<'_>,
    resolver: &Resolver<'_>,
) -> Result<()> {
    let ast::Expr::FunctionCall { name, args, .. } = expr else {
        return Ok(());
    };
    let Some(tables) = tables else {
        return Ok(());
    };
    // The number of arguments does not count: a call with a wrong number
    // fails as a call of the function, not as a name that is not a column.
    let takes_records = resolver
        .catalog
        .symbol_table
        .function_named(name.as_str())
        .is_some_and(|function| function.func.takes_records());
    if !takes_records {
        return Ok(());
    }
    for arg in args.iter_mut() {
        if let Some(record) = record_of_named_row(arg, tables, scope)? {
            **arg = record;
        }
    }
    Ok(())
}

/// A record of the row that `arg` names: the row of table `t` for `t.*`, and
/// for `t` when no column of the query has that name. A table of the query is
/// found as `SELECT t.*` finds it, so a name that two tables have is
/// ambiguous. The tables of the queries around it come after. The record is
/// NULL when an outer join left the row out.
fn record_of_named_row(
    arg: &ast::Expr,
    tables: &mut TableReferences,
    scope: &BindScope<'_>,
) -> Result<Option<ast::Expr>> {
    let (identifier, is_star) = match arg {
        Expr::Qualified(table, column) if column.as_str() == "*" => (table, true),
        Expr::Id(table) => (table, false),
        _ => return Ok(None),
    };
    let identifier = normalize_ident(tables.ident_rules(), identifier.as_str());
    let excluded = scope.hidden_tables;
    if !is_star
        && (resolve_unqualified_column_except(tables.joined_tables(), &identifier, excluded)?
            .is_some()
            || resolve_unqualified_outer_name(tables, scope, &identifier)?.is_some())
    {
        return Ok(None);
    }
    let excluded_has_name = tables
        .joined_tables()
        .iter()
        .any(|table| excluded.contains(&table.internal_id) && table.identifier == identifier);
    let mut star = Vec::new();
    if !excluded_has_name
        && append_table_star(tables.ident_rules(), tables, &mut star, &identifier, false)?
    {
        let Some(table) = tables
            .joined_tables()
            .iter()
            .find(|table| alias_or_stored_name(table) == identifier)
        else {
            crate::bail_parse_error!(
                "the row of a table inside a parenthesized join is not supported"
            );
        };
        let missing_row_marker = if tables.outer_join_may_null_extend(table.internal_id) {
            Some(missing_row_marker(&table.table, table.internal_id)?)
        } else {
            None
        };
        let fields = star.into_iter().map(|column| {
            let ast::ResultColumn::Expr(expr, Some(ast::As::As(name))) = column else {
                unreachable!("a column of a qualified star has a name");
            };
            // A subquery renames the later of two columns with the same
            // name. The field has the name that the query gave the column.
            let name = name_in_query(&table.table, name.as_str())
                .unwrap_or_else(|| name.as_str().to_string());
            (name, expr)
        });
        return Ok(Some(record_of_row(fields, missing_row_marker)));
    }
    let Some(outer) = tables
        .outer_query_refs()
        .iter()
        .find(|table| table.identifier == identifier)
    else {
        if is_star {
            crate::bail_parse_error!("no such table: {}", identifier);
        }
        return Ok(None);
    };
    let (internal_id, table) = (outer.internal_id, outer.table.clone());
    let missing_row_marker = if outer.outer_join_may_null_extend {
        tables.mark_rowid_referenced(internal_id);
        Some(missing_row_marker(&table, internal_id)?)
    } else {
        None
    };
    let mut fields = Vec::new();
    for (index, column) in table.columns().iter().enumerate() {
        if column.hidden() {
            continue;
        }
        let name = table.column_name_in_query(index).to_string();
        fields.push((
            name,
            Box::new(Expr::Column {
                database: None,
                table: internal_id,
                column: index,
                is_rowid_alias: column.is_rowid_alias(),
            }),
        ));
        tables.mark_column_used(internal_id, index);
    }
    Ok(Some(record_of_row(fields, missing_row_marker)))
}

/// Fails when column `column` of `table` has no type. Name binding calls this
/// for the column that a name was bound to. The dialect gives no type to a
/// column of a virtual table of the engine whose declared type it does not
/// have.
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

/// The name that the query gave the column of `table` that has the name
/// `name`. None when `table` has no column of that name.
fn name_in_query(table: &Table, name: &str) -> Option<String> {
    let index = table
        .columns()
        .iter()
        .position(|column| column.name == name)?;
    Some(table.column_name_in_query(index).to_string())
}

/// An expression that is NULL exactly when an outer join left out the row of
/// `table`: its rowid. A subquery, a view and a table without a rowid have
/// nothing that tells a missing row from a row of NULLs.
fn missing_row_marker(table: &Table, internal_id: TableInternalId) -> Result<ast::Expr> {
    match table {
        Table::BTree(btree) if btree.has_rowid => Ok(Expr::RowId {
            database: None,
            table: internal_id,
        }),
        _ => crate::bail_parse_error!(
            "the row of a subquery, a view or a table without a rowid that an outer join can \
             leave out is not supported"
        ),
    }
}

/// A record with a field for each name and value of `fields`, which are the
/// columns of a row. With a `missing_row_marker`, the record is NULL when the
/// marker is NULL.
pub(crate) fn record_of_row(
    fields: impl IntoIterator<Item = (String, Box<ast::Expr>)>,
    missing_row_marker: Option<ast::Expr>,
) -> ast::Expr {
    let args = fields
        .into_iter()
        .flat_map(|(name, value)| {
            let name = format!("'{}'", name.replace('\'', "''"));
            [Box::new(Expr::Literal(ast::Literal::String(name))), value]
        })
        .collect();
    let record = Expr::FunctionCall {
        name: ast::Name::exact("record".to_string()),
        distinctness: None,
        args,
        order_by: vec![],
        within_group: vec![],
        filter_over: ast::FunctionTail {
            filter_clause: None,
            over_clause: None,
        },
        // bind_call records the kind when it binds this call.
        schema_expr: Default::default(),
    };
    match missing_row_marker {
        Some(marker) => Expr::Case {
            base: None,
            when_then_pairs: vec![(Box::new(Expr::NotNull(Box::new(marker))), Box::new(record))],
            else_expr: None,
        },
        None => record,
    }
}

/// Fails when `expr` uses an operator that no function of its operands' types
/// runs, such as `d * 2` for a date d, applies a COLLATE to a type that takes
/// none, or compares two types with different orders. This runs on every
/// expression a statement binds, so it also catches what the planner never
/// compiles, as in `WHERE 0 AND d COLLATE nocase = 'x'`. The operands are
/// bound only once the binding walk is done, so these are further walks.
fn check_custom_types(
    expr: &ast::Expr,
    tables: Option<&TableReferences>,
    resolver: &Resolver<'_>,
) -> Result<()> {
    // Only custom types and arrays refuse an operator, a COLLATE or a
    // comparison. Without custom types enabled there are neither: the type
    // registry is empty and arrays are refused.
    if resolver.schema().type_registry().is_empty() {
        return Ok(());
    }
    let context = ExprContext::new(tables, resolver);
    // Operators first: `(d * 2) COLLATE nocase` fails because `*` does not
    // exist for a date, not because its result has no type.
    walk_expr(expr, &mut |expr: &ast::Expr| -> Result<WalkControl> {
        check_custom_operator(expr, &context.type_env())?;
        Ok(WalkControl::Continue)
    })?;
    walk_expr(expr, &mut |expr: &ast::Expr| -> Result<WalkControl> {
        check_expr_collation(expr, &context)?;
        Ok(WalkControl::Continue)
    })?;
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
pub(crate) fn refused_clause(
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

/// The clause where an alias of an enclosing query was found, and the number
/// of queries between the query of that clause and the query of the clause
/// that names the alias.
type AliasClause<'s> = (&'s BindScope<'s>, usize);

/// Bind an unqualified name to a column or an alias of an enclosing query,
/// nearest query first. In one query the tables come before the aliases, as in
/// SQLite's lookupName walking the NameContext chain.
///
/// Within one query the outer query's USING rules apply, as they do in that
/// query itself (see [unqualified_column_sources]). In
/// `SELECT (SELECT a) FROM t1 FULL JOIN t2 USING(a)`, the inner `a` is the
/// merged value of `t1.a` and `t2.a`, not just `t1.a`.
///
/// For an alias, it also gives the clause where the alias was found.
fn resolve_unqualified_outer_name<'s>(
    table_references: &mut TableReferences,
    scope: &'s BindScope<'s>,
    column_name: &str,
) -> Result<Option<(ResolvedColumn, Option<AliasClause<'s>>)>> {
    let outer_refs = table_references.outer_query_refs();
    let is_rowid_name = crate::translate::planner::ROWID_STRS
        .iter()
        .any(|name| crate::schema::ident::same(table_references.ident_rules(), name, column_name));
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
        let has_declared_column = is_rowid_name
            && tables.iter().any(|outer_ref| {
                !matches!(
                    lookup_unqualified_column(&outer_ref.table, column_name, false),
                    ColumnLookup::Missing
                )
            });
        let found = unqualified_column_sources(
            table_references.ident_rules(),
            &tables,
            column_name,
            |outer_ref| outer_ref.join_info.as_ref(),
            |outer_ref| {
                lookup_unqualified_column(&outer_ref.table, column_name, !has_declared_column)
            },
        );
        if found.ambiguous {
            crate::bail_parse_error!("ambiguous column name: {}", column_name);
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
                return Ok(Some((value, Some((clause, scope_depth + 1)))));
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
        crate::bail_parse_error!("no such column: {}", column_name);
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
            crate::bail_parse_error!("ambiguous column name: {}", column_name)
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
        .catalog
        .dialect
        .qualified_column_uses_nearest_table_only();
    let mut table_found = false;
    let mut found = None;
    for joined_table in table_references.joined_tables() {
        if excluded.contains(&joined_table.internal_id) {
            continue;
        }
        let candidate = match_qualified_name_in_table(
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
        match resolve_qualified_on_ref(table, table_id, column_name)? {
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
        ast::Expr::Literal(ast::Literal::String(s)) => Ok(dequote(s)),
        _ => crate::bail_parse_error!("expected a string literal argument"),
    }
}

/// Resolve the UnionDef for a column expression. Returns the variant names list
/// and optionally resolves a tag name to its numeric index.
/// Used by union_value, union_tag, union_extract function translation.
///
/// In the DML index-maintenance path (INSERT with expression indexes),
/// `referenced_tables` is `None` and columns use `SELF_TABLE`. We fall back
/// to the Resolver's `SelfTableContext::ForDML` to obtain column metadata.
/// Resolve the TypeDef for a column expression (Column or DML self-table column).
pub(super) fn resolve_typedef_from_column(
    expr: &ast::Expr,
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
) -> Option<Arc<TypeDef>> {
    let ty_str = match expr {
        ast::Expr::Column {
            table,
            column,
            database: _database,
            is_rowid_alias: _is_rowid_alias,
        } => resolve_column_type_str(*table, *column, referenced_tables, resolver)?,
        ast::Expr::Parameter(parameter) => parameter.custom_type()?.name.clone(),
        _ => return None,
    };
    let td = resolver.schema().get_type_def_unchecked(&ty_str)?;
    Some(Arc::clone(td))
}

pub(super) fn resolve_union_from_column(
    expr: &ast::Expr,
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
) -> Option<Arc<TypeDef>> {
    resolve_typedef_from_column(expr, referenced_tables, resolver).filter(|td| td.is_union())
}

/// Resolve the struct TypeDef that an expression evaluates to.
///
/// Handles column references (direct struct column),
/// `union_extract(...)` (variant's struct type), and
/// `struct_extract(...)` (field's struct type for nested extraction).
pub(super) fn resolve_struct_from_expr(
    expr: &ast::Expr,
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
) -> Option<Arc<TypeDef>> {
    match expr {
        ast::Expr::Column {
            database: _database,
            table: _table,
            column: _column,
            is_rowid_alias: _is_rowid_alias,
        } => resolve_typedef_from_column(expr, referenced_tables, resolver)
            .filter(|td| td.is_struct()),
        ast::Expr::FunctionCall {
            name,
            args,
            distinctness: _distinctness,
            order_by: _order_by,
            within_group: _within_group,
            filter_over: _filter_over,
            schema_expr: _schema_expr,
        } => {
            let normalized =
                crate::util::normalize_ident(resolver.schema().ident_rules(), name.as_str());
            match normalized.as_str() {
                // union_extract(col, 'tag') → variant's type
                "union_extract" if args.len() == 2 => {
                    let tag_name = extract_string_literal(&args[1]).ok()?;
                    let union_td =
                        resolve_union_from_column(&args[0], referenced_tables, resolver)?;
                    let (_, variant) = union_td.find_union_variant(&tag_name)?;
                    let struct_td = resolver
                        .schema()
                        .get_type_def_unchecked(&variant.type_name)?;
                    if struct_td.is_struct() {
                        Some(Arc::clone(struct_td))
                    } else {
                        None
                    }
                }
                // struct_extract(expr, 'field') → field's type (if it's a struct)
                "struct_extract" if args.len() == 2 => {
                    let field_name = extract_string_literal(&args[1]).ok()?;
                    let parent_td =
                        resolve_struct_from_expr(&args[0], referenced_tables, resolver)?;
                    let (_, field_def) = parent_td.find_struct_field(&field_name)?;
                    let field_td = resolver
                        .schema()
                        .get_type_def_unchecked(&field_def.type_name)?;
                    if field_td.is_struct() {
                        Some(Arc::clone(field_td))
                    } else {
                        None
                    }
                }
                _ => None,
            }
        }
        _ => None,
    }
}

/// Get the type string for a column
pub(super) fn resolve_column_type_str(
    table: ast::TableInternalId,
    column: usize,
    referenced_tables: Option<&TableReferences>,
    resolver: &Resolver,
) -> Option<String> {
    if let Some(rt) = referenced_tables {
        if let Some((_, tbl)) = rt.find_table_by_internal_id(table) {
            return Some(tbl.columns().get(column)?.ty_str.clone());
        }
    }
    if table.is_self_table() {
        return resolver.self_table_column_type_str(column);
    }
    None
}

/// Result of finding a column with a custom (struct/union) type across joined tables.
pub(super) struct CustomTypeColumnMatch<'a> {
    table_id: TableInternalId,
    col_idx: usize,
    is_rowid_alias: bool,
    type_def: &'a crate::schema::TypeDef,
}

/// Search the joined tables, except those in `excluded`, for a column named `col_name` with a struct/union type.
/// Errors on ambiguity (>1 match). Returns `None` if no match.
#[turso_macros::trace_stack]
pub(super) fn find_custom_type_column<'a>(
    referenced_tables: &TableReferences,
    col_name: &str,
    resolver: &'a Resolver<'a>,
    excluded: &[TableInternalId],
) -> crate::Result<Option<CustomTypeColumnMatch<'a>>> {
    let mut result: Option<CustomTypeColumnMatch<'a>> = None;
    let mut match_count = 0usize;
    for joined_table in referenced_tables.joined_tables().iter() {
        if excluded.contains(&joined_table.internal_id) {
            continue;
        }
        let cols = joined_table.table.columns();
        if let Some(col_idx) = cols.iter().position(|c| {
            crate::schema::ident::same(resolver.schema().ident_rules(), &c.name, col_name)
        }) {
            let col = &cols[col_idx];
            let type_def = resolver.schema().get_type_def_unchecked(&col.ty_str);
            let is_struct_or_union = type_def
                .map(|td| td.is_struct() || td.is_union())
                .unwrap_or(false);
            if is_struct_or_union {
                match_count += 1;
                result = Some(CustomTypeColumnMatch {
                    table_id: joined_table.internal_id,
                    col_idx,
                    is_rowid_alias: col.is_rowid_alias(),
                    type_def: type_def.unwrap(),
                });
            }
        }
    }
    if match_count > 1 {
        crate::bail_parse_error!(
            "ambiguous column reference: '{}' — multiple tables have a struct/union column with this name",
            col_name
        );
    }
    Ok(result)
}

/// Build an `Expr::FieldAccess { base: Expr::Column { ... }, field, resolved }` node,
/// resolving the field index via `resolve_field_access`. Fails when `td` has no
/// such field or variant.
pub(super) fn make_field_access_expr(
    table_id: TableInternalId,
    col_idx: usize,
    is_rowid_alias: bool,
    field_name: &str,
    td: &crate::schema::TypeDef,
) -> Result<Expr> {
    let Some(resolved) = resolve_field_access(td, field_name) else {
        if td.is_struct() {
            crate::bail_parse_error!(
                "no such field '{}' in struct type '{}'",
                field_name,
                td.display_name()
            );
        }
        if td.is_union() {
            crate::bail_parse_error!(
                "no such variant '{}' in union type '{}'",
                field_name,
                td.display_name()
            );
        }
        crate::bail_parse_error!("type '{}' is not a struct or union type", td.display_name());
    };
    Ok(Expr::FieldAccess {
        base: Box::new(Expr::Column {
            database: None,
            table: table_id,
            column: col_idx,
            is_rowid_alias,
        }),
        field: ast::Name::from_bytes(field_name.as_bytes()),
        resolved,
    })
}

/// Try to resolve `col_name.mid_name.leaf_name` as 2-level deep field access
/// (e.g. `data.telegram.chat_id` where `data` is a UNION column, `telegram` is
/// a variant with struct type, and `chat_id` is a struct field).
///
/// Returns the nested FieldAccess expr plus table_id/col_idx for `mark_column_used`.
pub(super) fn try_resolve_nested_field_access<'a>(
    referenced_tables: &TableReferences,
    col_name: &str,
    mid_name: &str,
    leaf_name: &str,
    resolver: &'a Resolver<'a>,
    excluded: &[TableInternalId],
) -> crate::Result<Option<(Expr, TableInternalId, usize)>> {
    let m = find_custom_type_column(referenced_tables, col_name, resolver, excluded)?;
    let Some(m) = m else {
        return Ok(None);
    };
    let td = m.type_def;

    // Resolve the inner type name reached via mid_name:
    // Case A: UNION column — mid_name is a variant tag
    // Case B: STRUCT column — mid_name is a struct field
    let inner_type_name = td
        .find_union_variant(mid_name)
        .map(|(_, v)| v.type_name.as_str())
        .or_else(|| {
            td.find_struct_field(mid_name)
                .map(|(_, f)| f.type_name.as_str())
        });

    let inner_td = inner_type_name.and_then(|tn| resolver.schema().get_type_def_unchecked(tn));
    let Some((mid_resolution, leaf_resolution)) = inner_td.and_then(|inner_td| {
        let leaf_index = inner_td.find_struct_field(leaf_name)?.0;
        Some((
            resolve_field_access(td, mid_name)?,
            ast::FieldAccessResolution::StructField {
                field_index: leaf_index,
            },
        ))
    }) else {
        return Ok(None);
    };

    let nested_expr = Expr::FieldAccess {
        base: Box::new(Expr::FieldAccess {
            base: Box::new(Expr::Column {
                database: None,
                table: m.table_id,
                column: m.col_idx,
                is_rowid_alias: m.is_rowid_alias,
            }),
            field: ast::Name::from_bytes(mid_name.as_bytes()),
            resolved: mid_resolution,
        }),
        field: ast::Name::from_bytes(leaf_name.as_bytes()),
        resolved: leaf_resolution,
    };

    Ok(Some((nested_expr, m.table_id, m.col_idx)))
}

/// Resolve a field/variant name against a TypeDef to produce a FieldAccessResolution.
pub(super) fn resolve_field_access(
    td: &crate::schema::TypeDef,
    field_name: &str,
) -> Option<ast::FieldAccessResolution> {
    if let Some((idx, _)) = td.find_struct_field(field_name) {
        Some(ast::FieldAccessResolution::StructField { field_index: idx })
    } else if let Some((tag_idx, _)) = td.find_union_variant(field_name) {
        Some(ast::FieldAccessResolution::UnionVariant { tag_index: tag_idx })
    } else {
        None
    }
}

/// Validates custom-type function calls (arrays, structs, unions) at bind time.
///
/// Compile-time checks belong in the earliest phase that has enough context.
/// Binding has the resolver (for the custom-types gate) and the raw AST args
/// (for arity and literal checks). Catching errors here avoids wasting
/// optimizer and translation cycles on invalid queries, and keeps the
/// translate_expr match arms focused purely on register allocation and codegen.
pub(super) fn validate_custom_type_function_call(
    name: &str,
    args: &[Box<ast::Expr>],
    resolver: &Resolver<'_>,
) -> Result<()> {
    // The key borrows the name when the name is already in its key form.
    let normalized = resolver.schema().ident_rules().key(name);
    match normalized.as_ref() {
        // Arrays
        "array" | "array_element" | "array_set_element" | "array_length" | "cardinality"
        | "array_append" | "array_prepend" | "array_cat" | "array_remove" | "array_contains"
        | "array_position" | "array_slice" | "string_to_array" | "array_to_string"
        | "array_overlap" | "array_contains_all" => {
            resolver.require_custom_types("Array features")?;
        }
        // Records
        "record" => {
            resolver.require_custom_types("Record features")?;
        }
        // Structs
        "struct_pack" => {
            resolver.require_custom_types("Struct features")?;
        }
        "struct_extract" => {
            resolver.require_custom_types("Struct features")?;
            if args.len() != 2 {
                crate::bail_parse_error!("struct_extract() requires exactly 2 arguments");
            }
            if !matches!(&*args[1], ast::Expr::Literal(ast::Literal::String(_))) {
                crate::bail_parse_error!(
                    "struct_extract() second argument must be a string literal"
                );
            }
        }
        // Unions
        "union_value" => {
            resolver.require_custom_types("Union features")?;
            if args.len() != 2 {
                crate::bail_parse_error!("union_value() requires exactly 2 arguments");
            }
            if !matches!(&*args[0], ast::Expr::Literal(ast::Literal::String(_))) {
                crate::bail_parse_error!("union_value() first argument must be a string literal");
            }
        }
        "union_tag" => {
            resolver.require_custom_types("Union features")?;
            if args.len() != 1 {
                crate::bail_parse_error!("union_tag() requires exactly 1 argument");
            }
        }
        "union_extract" => {
            resolver.require_custom_types("Union features")?;
            if args.len() != 2 {
                crate::bail_parse_error!("union_extract() requires exactly 2 arguments");
            }
            if !matches!(&*args[1], ast::Expr::Literal(ast::Literal::String(_))) {
                crate::bail_parse_error!(
                    "union_extract() second argument must be a string literal"
                );
            }
        }
        _ => {}
    }
    Ok(())
}
