//! INSERT, UPDATE and DELETE on a view.
//!
//! A view has no rows of its own, so the statement writes nothing itself. For
//! each row that it would write, it fires the INSTEAD OF triggers of the view,
//! which write the tables of the view. This is how SQLite runs these
//! statements on a view (the `isView` paths of sqlite3Insert, sqlite3Update and
//! sqlite3DeleteFrom). A statement on a view that has no INSTEAD OF trigger for
//! it fails.
//!
//! The triggers read the NEW and OLD rows of the view through a table that has
//! the columns of the view and no rowid (see [bind_view_table]). The code of
//! the statement fires them with the same machinery as for a table (see
//! [crate::translate::trigger_exec]).

use crate::alloc::TursoIteratorExt;
use crate::ast::{self, InsertBody, QualifiedName, ResolveType, ResultColumn, TriggerEvent, With};
use crate::namespace::NamespaceRef;
use crate::schema::{BTreeCharacteristics, BTreeTable, ColDef, Column, ColumnLayout, Table, View};
use crate::sync::Arc;
use crate::translate::bind::BindContext;
use crate::translate::compound_select::set_select_plan_destination;
use crate::translate::emitter::Resolver;
use crate::translate::expand::CteScope;
use crate::translate::expr::get_expr_affinity;
use crate::translate::expr::{
    bind_names_and_subqueries, emit_returning_scan_back, restore_returning_row_image_in_cache,
    seed_returning_row_image_in_cache, translate_expr_no_constant_opt, BindScope,
    NoConstantOptReason, QueryBindContext, ReturningBufferCtx,
};
use crate::translate::expr_context::ExprContext;
use crate::translate::insert::{emit_insert_returning_row, emit_returning_subqueries};
use crate::translate::plan::{
    ColumnUsedMask, EphemeralRowidMode, JoinedTable, NonFromClauseSubquery, Operation,
    QueryDestination, ResultSetColumn, SubqueryOrigin, TableReferences,
};
use crate::translate::planner::ROWID_STRS;
use crate::translate::select::{bind_query, compile_query, BoundQuery};
use crate::translate::subquery::{bind_returning, plan_clause_subqueries, BoundReturning};
use crate::translate::trigger_exec::{
    fire_triggers, has_any_trigger_including_temp, has_triggers_including_temp, FiringEvent,
    FiringRow, FiringStatement, FiringTriggers, UpdatedColumns,
};
use crate::translate::update::{bind_set_expr, split_update_set_values};
use crate::util::normalize_ident;
use crate::vdbe::affinity::Affinity;
use crate::vdbe::builder::{CursorType, ProgramBuilder};
use crate::vdbe::insn::Insn;
use crate::{bail_parse_error, Connection, Result};

/// The view that an INSERT, UPDATE or DELETE names.
pub(super) struct ViewTarget {
    view: Arc<View>,
    namespace: NamespaceRef,
}

impl ViewTarget {
    /// The view that `name`, the table of an INSERT, UPDATE or DELETE, finds,
    /// if the name finds a view. A name that finds no view gets the errors
    /// of a table.
    pub(super) fn find(resolver: &Resolver, name: &QualifiedName) -> Option<Self> {
        let namespace = resolver.resolve_queried_table(name).ok()?;
        let view = resolver.with_schema(namespace.database_id, |schema| {
            schema.get_view(namespace.id, name.name.as_str())
        })?;
        Some(Self { view, namespace })
    }
}

/// The view that a statement writes with RETURNING, and the event of the
/// statement. SQLite compiles RETURNING as a TEMP trigger on the view
/// (sqlite3AddReturning), and the statements of the trigger bodies that the
/// statement fires see this trigger too (sqlite3TriggerList). Thus such a
/// statement can write the view for the same event, also when no trigger of
/// the view fires for it (see [check_writable]).
pub(super) struct ReturningView {
    namespace: NamespaceRef,
    name: String,
    event: TriggerEvent,
}

/// An INSERT, UPDATE or DELETE on a view, with its clauses bound.
pub(super) struct BoundViewWrite {
    /// The view as a table (see [bind_view_table]).
    table: Arc<BTreeTable>,
    namespace: NamespaceRef,
    /// The conflict resolution of the OR clause, which the statements of the
    /// triggers take in place of their own, as in SQLite.
    or_conflict: Option<ResolveType>,
    rows: ViewRows,
    /// The RETURNING clause, if the statement has one, or the error of its
    /// binding. SQLite runs RETURNING as an AFTER trigger, which it compiles
    /// after the INSTEAD OF triggers. So the errors of the bodies of the
    /// triggers come first, and the statement reports this error after them.
    returning: Result<Option<(TableReferences, BoundReturning)>>,
}

impl BoundViewWrite {
    /// The RETURNING clause of the statement, if it has one.
    #[cfg(feature = "test_helper")]
    pub(super) fn returning(&self) -> Result<Option<&(TableReferences, BoundReturning)>> {
        self.returning
            .as_ref()
            .map(Option::as_ref)
            .map_err(Clone::clone)
    }
}

/// The rows for which an INSERT, UPDATE or DELETE on a view fires the
/// triggers of the view.
enum ViewRows {
    /// The rows of an INSERT.
    Insert(ViewInsert),
    /// The rows of the view that a DELETE deletes: a SELECT of the view.
    Delete(Box<BoundQuery>),
    /// The rows of an UPDATE.
    Update(ViewUpdate),
}

/// The rows of an UPDATE on a view.
struct ViewUpdate {
    /// The rows of the view that the UPDATE changes: a SELECT of the view.
    /// For UPDATE ... FROM, each row has the values of the SET clauses after
    /// the columns of the view.
    rows: Box<BoundQuery>,
    /// The names of the SET clauses, which select the UPDATE OF triggers.
    set_names: Vec<ast::Name>,
    /// The new value of each column of the view, or None for a column that
    /// keeps its value.
    columns: Vec<Option<SetValue>>,
    /// The value that the SET clauses give to the rowid, if one does.
    rowid: Option<SetValue>,
    /// The view as the only table of the SET values, which read the columns
    /// of OLD through it, and the subqueries of the SET values. Empty for
    /// UPDATE ... FROM.
    set_scope: TableReferences,
    set_subqueries: Vec<NonFromClauseSubquery>,
}

/// The value that a SET clause gives to a column of the view.
enum SetValue {
    /// An expression of an UPDATE without FROM, which reads the columns of
    /// OLD. SQLite computes it for each row, after the triggers of the rows
    /// before.
    Expr(Box<ast::Expr>),
    /// The position of the value in the rows of an UPDATE ... FROM, which
    /// SQLite computes for all rows before the first trigger fires.
    InRow(usize),
}

/// The rows of an INSERT on a view.
struct ViewInsert {
    source: InsertSource,
    /// For each column of the view, the position of its value in a row of
    /// the source, or None when the INSERT gives no value for the column,
    /// which then is NULL.
    column_values: Vec<Option<usize>>,
    /// The position of the value that the column list gives to the rowid,
    /// if it names the rowid. The triggers cannot read the rowid of a view,
    /// but SQLite checks that the value is an integer.
    rowid_value: Option<usize>,
}

enum InsertSource {
    /// DEFAULT VALUES: one row without values.
    DefaultValues,
    /// The rows of a SELECT or of VALUES.
    Query(Box<BoundQuery>),
}

/// Binds `INSERT INTO view ...`, as SQLite's sqlite3Insert does for a view.
/// The checks come in the order of sqlite3Insert, so that a statement with
/// several errors reports the same error.
#[expect(clippy::too_many_arguments)]
pub(super) fn bind_insert(
    target: ViewTarget,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<Connection>,
    root: &BindScope,
    with: Option<With>,
    or_conflict: Option<ResolveType>,
    tbl_name: &QualifiedName,
    columns: Vec<ast::Name>,
    body: InsertBody,
    mut returning: Vec<ResultColumn>,
) -> Result<BoundViewWrite> {
    resolver
        .catalog
        .dialect
        .checks()
        .check_view_write("INSERT", &target.view.name)?;
    let cte_scope = with
        .map(|with| CteScope::new(with, None, &[], binder))
        .transpose()?;
    let scope = BindScope {
        ctes: cte_scope.as_ref(),
        ..*root
    };
    let table = bind_view_table(&target.view, target.namespace, resolver, binder, connection)?;
    check_writable(
        resolver,
        &target,
        &table,
        TriggerEvent::Insert,
        None,
        !returning.is_empty(),
        connection,
    )?;
    let (column_values, rowid_value) = bind_insert_columns(&table, &columns)?;
    // The number of names of the column list, None without a list.
    let value_count = (!columns.is_empty()).then_some(columns.len());
    let (source, upsert) = match body {
        InsertBody::DefaultValues => (InsertSource::DefaultValues, None),
        InsertBody::Select(mut select, upsert) => {
            // A view has no DEFAULT, so DEFAULT in VALUES gives NULL.
            if let ast::OneSelect::Values(rows) = &mut select.body.select {
                if select.body.compounds.is_empty() {
                    for value in rows.iter_mut().flatten() {
                        if matches!(**value, ast::Expr::Default) {
                            **value = ast::Expr::Literal(ast::Literal::Null);
                        }
                    }
                }
            }
            let query = bind_query(
                select,
                resolver,
                binder,
                QueryDestination::Unset,
                connection,
                &scope,
                true,
            )?;
            (InsertSource::Query(Box::new(query)), upsert)
        }
    };
    let supplied = match &source {
        InsertSource::DefaultValues => 0,
        InsertSource::Query(query) => query.plan.select_result_columns().len(),
    };
    match value_count {
        None if supplied != 0 && supplied != table.columns().len() => bail_parse_error!(
            "table {} has {} columns but {} values were supplied",
            tbl_name.name.as_str(),
            table.columns().len(),
            supplied
        ),
        Some(named) if named != supplied => {
            bail_parse_error!("{supplied} values for {named} columns")
        }
        _ => {}
    }
    if upsert.is_some() {
        bail_parse_error!("cannot UPSERT a view");
    }
    let returning = bind_view_returning(
        resolver,
        binder,
        connection,
        &scope,
        &table,
        target.namespace,
        &mut returning,
    );
    Ok(BoundViewWrite {
        table,
        namespace: target.namespace,
        or_conflict,
        rows: ViewRows::Insert(ViewInsert {
            source,
            column_values,
            rowid_value,
        }),
        returning,
    })
}

/// Binds `DELETE FROM view ...`, as SQLite's sqlite3DeleteFrom does for a
/// view.
#[expect(clippy::too_many_arguments)]
pub(super) fn bind_delete(
    target: ViewTarget,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<Connection>,
    root: &BindScope,
    with: Option<With>,
    indexed: Option<ast::Indexed>,
    where_clause: Option<Box<ast::Expr>>,
    mut returning: Vec<ResultColumn>,
) -> Result<BoundViewWrite> {
    resolver
        .catalog
        .dialect
        .checks()
        .check_view_write("DELETE", &target.view.name)?;
    // A view has no index.
    if let Some(ast::Indexed::IndexedBy(index)) = indexed {
        bail_parse_error!("no such index: {}", index.as_str());
    }
    let cte_scope = with
        .map(|with| CteScope::new(with, None, &[], binder))
        .transpose()?;
    let scope = BindScope {
        ctes: cte_scope.as_ref(),
        ..*root
    };
    let table = bind_view_table(&target.view, target.namespace, resolver, binder, connection)?;
    check_writable(
        resolver,
        &target,
        &table,
        TriggerEvent::Delete,
        None,
        !returning.is_empty(),
        connection,
    )?;
    let rows = bind_view_rows(resolver, binder, connection, &scope, &target, where_clause)?;
    let returning = bind_view_returning(
        resolver,
        binder,
        connection,
        &scope,
        &table,
        target.namespace,
        &mut returning,
    );
    Ok(BoundViewWrite {
        table,
        namespace: target.namespace,
        or_conflict: None,
        rows: ViewRows::Delete(Box::new(rows)),
        returning,
    })
}

/// Binds `UPDATE view SET ...`, as SQLite's sqlite3Update does for a view.
pub(super) fn bind_update(
    target: ViewTarget,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<Connection>,
    root: &BindScope,
    mut update: ast::Update,
) -> Result<BoundViewWrite> {
    resolver
        .catalog
        .dialect
        .checks()
        .check_view_write("UPDATE", &target.view.name)?;
    // A view has no index.
    if let Some(ast::Indexed::IndexedBy(index)) = &update.indexed {
        bail_parse_error!("no such index: {}", index.as_str());
    }
    let cte_scope = update
        .with
        .take()
        .map(|with| CteScope::new(with, None, &[], binder))
        .transpose()?;
    let scope = BindScope {
        ctes: cte_scope.as_ref(),
        ..*root
    };
    let table = bind_view_table(&target.view, target.namespace, resolver, binder, connection)?;
    let set_names: Vec<ast::Name> = update
        .sets
        .iter()
        .flat_map(|set| set.col_names.iter().cloned())
        .collect();
    check_writable(
        resolver,
        &target,
        &table,
        TriggerEvent::Update,
        Some(UpdatedColumns::Names(&set_names)),
        !update.returning.is_empty(),
        connection,
    )?;
    let sets = std::mem::take(&mut update.sets);
    let rows = match update.from.take() {
        Some(from) => bind_update_from_rows(
            resolver,
            binder,
            connection,
            &scope,
            &target,
            &table,
            &update.tbl_name,
            sets,
            from,
            update.where_clause.take(),
        )?,
        None => bind_update_rows(
            resolver,
            binder,
            connection,
            &scope,
            &target,
            &table,
            &update.tbl_name,
            sets,
            update.where_clause.take(),
        )?,
    };
    let returning = bind_view_returning(
        resolver,
        binder,
        connection,
        &scope,
        &table,
        target.namespace,
        &mut update.returning,
    );
    Ok(BoundViewWrite {
        table,
        namespace: target.namespace,
        or_conflict: update.or_conflict,
        rows: ViewRows::Update(ViewUpdate { set_names, ..rows }),
        returning,
    })
}

/// Binds the SET clauses and the rows of an UPDATE on a view without FROM.
/// As in SQLite, each SET value is bound against the view, with the alias of
/// the statement, before the WHERE clause, and the rows are a SELECT of the
/// view (see [bind_view_rows]). Returns the update without the names of its
/// SET clauses.
#[expect(clippy::too_many_arguments)]
fn bind_update_rows(
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<Connection>,
    scope: &BindScope,
    target: &ViewTarget,
    table: &Arc<BTreeTable>,
    tbl_name: &QualifiedName,
    sets: Vec<ast::Set>,
    where_clause: Option<Box<ast::Expr>>,
) -> Result<ViewUpdate> {
    let mut set_scope = view_references(
        resolver,
        binder,
        table,
        target.namespace,
        tbl_name.alias.as_ref(),
    );
    let query = QueryBindContext::default();
    let set_bind_scope = BindScope {
        query: Some(&query),
        allows_aggregates: false,
        computes_aggregates: false,
        ..scope.in_clause(SubqueryOrigin::DmlSet)
    };
    let mut columns: Vec<Option<SetValue>> = (0..table.columns().len()).map(|_| None).collect();
    let mut rowid = None;
    for ast::Set {
        col_names,
        mut expr,
    } in sets
    {
        bind_set_expr(&mut expr, &mut |expr| {
            bind_names_and_subqueries(
                expr,
                Some(&mut set_scope),
                &set_bind_scope,
                resolver,
                binder,
                connection,
            )
        })?;
        let targets = set_targets(table, &col_names)?;
        let values = split_update_set_values(expr, col_names.len())?;
        for (target, value) in targets.into_iter().zip(values) {
            // A view has no DEFAULT, so DEFAULT gives NULL.
            let value = if matches!(*value, ast::Expr::Default) {
                Box::new(ast::Expr::Literal(ast::Literal::Null))
            } else {
                value
            };
            // As in SQLite, the last SET clause of a column gives its value.
            match target {
                Some(index) => columns[index] = Some(SetValue::Expr(value)),
                None => rowid = Some(SetValue::Expr(value)),
            }
        }
    }
    let set_subqueries = query.subqueries.into_inner();
    let rows = bind_view_rows(resolver, binder, connection, scope, target, where_clause)?;
    Ok(ViewUpdate {
        rows: Box::new(rows),
        set_names: Vec::new(),
        columns,
        rowid,
        set_scope,
        set_subqueries,
    })
}

/// Binds the SET clauses and the rows of `UPDATE view SET ... FROM ...`, as
/// SQLite's updateFromSelect does for a view: the rows are
/// `SELECT view.*, value, ... FROM view, from WHERE where_clause`, which
/// computes the SET values of all rows before the first trigger fires.
/// Returns the update without the names of its SET clauses.
#[expect(clippy::too_many_arguments)]
fn bind_update_from_rows(
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<Connection>,
    scope: &BindScope,
    target: &ViewTarget,
    table: &Arc<BTreeTable>,
    tbl_name: &QualifiedName,
    sets: Vec<ast::Set>,
    from: ast::FromClause,
    where_clause: Option<Box<ast::Expr>>,
) -> Result<ViewUpdate> {
    let rules = resolver.schema().ident_rules();
    let identifier = tbl_name.alias.as_ref().unwrap_or(&tbl_name.name);
    if from_has_target(resolver, scope, target, tbl_name.alias.as_ref(), &from) {
        bail_parse_error!(
            "target object/alias may not appear in FROM clause: {}",
            identifier.as_str()
        );
    }
    let column_count = table.columns().len();
    let mut columns: Vec<Option<SetValue>> = (0..column_count).map(|_| None).collect();
    let mut rowid = None;
    let mut values = Vec::new();
    for ast::Set { col_names, expr } in sets {
        let targets = set_targets(table, &col_names)?;
        let exprs = match *expr {
            ast::Expr::Parenthesized(exprs) if col_names.len() > 1 => {
                if exprs.len() != col_names.len() {
                    bail_parse_error!(
                        "{} columns assigned {} values",
                        col_names.len(),
                        exprs.len()
                    );
                }
                exprs
            }
            expr if col_names.len() > 1 => {
                // FIXME: a row value subquery would need one SELECT result
                // column for each of its columns, which the binding of a
                // SELECT cannot give.
                bail_parse_error!(
                    "a row value of {} columns in UPDATE ... FROM on a view is not supported: {expr}",
                    col_names.len()
                )
            }
            expr => vec![Box::new(expr)],
        };
        for (target, expr) in targets.into_iter().zip(exprs) {
            let value = SetValue::InRow(column_count + values.len());
            // A view has no DEFAULT, so DEFAULT gives NULL.
            values.push(if matches!(*expr, ast::Expr::Default) {
                Box::new(ast::Expr::Literal(ast::Literal::Null))
            } else {
                expr
            });
            match target {
                Some(index) => columns[index] = Some(value),
                None => rowid = Some(value),
            }
        }
    }
    let database = resolver
        .namespace_name(target.namespace.database_id)
        .map(ast::Name::exact);
    let view = QualifiedName {
        namespace: database,
        name: ast::Name::exact(target.view.name.clone()),
        alias: None,
    };
    // SQLite reads the columns of the view by their positions in the row of
    // the join. Here the SELECT names them, so a FROM item with the name of
    // the view, such as `FROM t AS v`, would hide them: the view then takes
    // a name that no item of FROM has.
    let mut from_names = Vec::new();
    from_item_names(&from, &mut from_names);
    let has_name = |name: &str| {
        from_names
            .iter()
            .any(|from_name| crate::schema::ident::same(rules, from_name, name))
    };
    let alias = if tbl_name.alias.is_none() && has_name(identifier.as_str()) {
        let hidden = (1..)
            .map(|n| match n {
                1 => "__turso_view_target".to_string(),
                n => format!("__turso_view_target_{n}"),
            })
            .find(|name| !has_name(name))
            .expect("a FROM clause has a finite number of names");
        Some(ast::Name::exact(hidden))
    } else {
        tbl_name.alias.clone()
    };
    let mut result_columns = vec![ResultColumn::TableStar(
        alias.clone().unwrap_or_else(|| identifier.clone()),
    )];
    result_columns.extend(
        values
            .into_iter()
            .map(|value| ResultColumn::Expr(value, None)),
    );
    let mut joins = vec![ast::JoinedSelectTable {
        operator: ast::JoinOperator::Comma,
        table: from.select,
        constraint: None,
    }];
    joins.extend(from.joins);
    let select = ast::Select {
        with: None,
        body: ast::SelectBody {
            select: ast::OneSelect::Select {
                distinctness: None,
                columns: result_columns,
                from: Some(ast::FromClause {
                    select: Box::new(ast::SelectTable::Table(view, alias.map(ast::As::As), None)),
                    joins,
                }),
                where_clause,
                group_by: None,
                window_clause: vec![],
            },
            compounds: vec![],
        },
        order_by: vec![],
        limit: None,
    };
    let rows = bind_query(
        select,
        resolver,
        binder,
        QueryDestination::Unset,
        connection,
        scope,
        false,
    )?;
    Ok(ViewUpdate {
        rows: Box::new(rows),
        set_names: Vec::new(),
        columns,
        rowid,
        set_scope: TableReferences::new_empty(),
        set_subqueries: Vec::new(),
    })
}

/// Whether `from`, the FROM clause of `UPDATE view ... FROM`, has the view
/// of `target` again, with the alias `target_alias`, as SQLite's sameSrcAlias
/// finds it: the same view, and the same alias or no alias on both. It looks
/// in the joins in parentheses too. A view of another database, or a CTE
/// with the name of the view, is another object.
fn from_has_target(
    resolver: &Resolver,
    scope: &BindScope,
    target: &ViewTarget,
    target_alias: Option<&ast::Name>,
    from: &ast::FromClause,
) -> bool {
    std::iter::once(from.select.as_ref())
        .chain(from.joins.iter().map(|join| join.table.as_ref()))
        .any(|item| match item {
            ast::SelectTable::Table(name, alias, _) => {
                let rules = resolver.schema().ident_rules();
                let is_cte = name.namespace.is_none()
                    && scope
                        .ctes
                        .is_some_and(|ctes| ctes.defines(&rules.key(name.name.as_str())));
                let same_alias = match (alias.as_ref().map(|alias| alias.name()), target_alias) {
                    (None, None) => true,
                    (Some(alias), Some(target_alias)) => {
                        crate::schema::ident::same(rules, alias.as_str(), target_alias.as_str())
                    }
                    _ => false,
                };
                same_alias
                    && !is_cte
                    && ViewTarget::find(resolver, name)
                        .is_some_and(|found| Arc::ptr_eq(&found.view, &target.view))
            }
            ast::SelectTable::Sub(from, _) => {
                from_has_target(resolver, scope, target, target_alias, from)
            }
            _ => false,
        })
}

/// Adds to `names` the name that each item of `from` has in the statement:
/// its alias, else its table name. The items of the joins in parentheses
/// count too.
fn from_item_names(from: &ast::FromClause, names: &mut Vec<String>) {
    for item in std::iter::once(from.select.as_ref())
        .chain(from.joins.iter().map(|join| join.table.as_ref()))
    {
        match item {
            ast::SelectTable::Table(name, alias, _)
            | ast::SelectTable::TableCall(name, _, alias) => {
                names.push(
                    alias
                        .as_ref()
                        .map_or(&name.name, |alias| alias.name())
                        .as_str()
                        .to_string(),
                );
            }
            ast::SelectTable::Select { alias, .. } => {
                names.extend(
                    alias
                        .as_ref()
                        .map(|alias| alias.name().as_str().to_string()),
                );
            }
            ast::SelectTable::Sub(from, alias) => {
                names.extend(
                    alias
                        .as_ref()
                        .map(|alias| alias.name().as_str().to_string()),
                );
                from_item_names(from, names);
            }
        }
    }
}

/// The view `view` of `namespace` as a table, which the triggers of the view
/// and the clauses of a statement on the view read: a table with the columns
/// of the view, as a query that reads the view sees them now, and with no
/// rowid, because the rows of a view have none (SQLite's
/// sqlite3ViewGetColumnNames). Only the names, the affinities and the
/// collations of the columns are kept: a column of a view has no constraint
/// and no default. ALTER TABLE reads the triggers of a view through it too.
pub(super) fn bind_view_table(
    view: &View,
    namespace: NamespaceRef,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<Connection>,
) -> Result<Arc<BTreeTable>> {
    // The columns of the view as a query that reads the view sees them: the
    // result columns of the SELECT of the view, with the names of its column
    // list.
    let mut references = TableReferences::new_empty();
    crate::translate::expand::parse_view_table(
        &mut references,
        resolver,
        binder,
        view,
        namespace,
        &ast::Name::exact(view.name.clone()),
        None,
        connection,
    )?;
    let columns = references.joined_tables()[0]
        .columns()
        .iter()
        .map(|column| {
            let mut plain = Column::new(
                column.name.clone(),
                column.ty_str.clone(),
                None,
                None,
                column.ty(),
                column.text_collation(),
                ColDef::default(),
            );
            if plain.affinity() != column.affinity() {
                plain.override_affinity(column.affinity());
            }
            plain
        })
        .try_collect()?;
    Ok(Arc::new(BTreeTable::new(
        resolver.schema().ident_rules(),
        0,
        view.name.clone(),
        crate::alloc::vec![],
        columns,
        BTreeCharacteristics::empty(),
        crate::alloc::vec![],
        crate::alloc::vec![],
        crate::alloc::vec![],
        None,
    )))
}

/// The column of the view that each name of a SET clause names, or None for
/// a name of the rowid, as SQLite's sqlite3Update finds them. A view has no
/// INTEGER PRIMARY KEY, so a name of the rowid that no column has names the
/// rowid.
fn set_targets(table: &BTreeTable, names: &[ast::Name]) -> Result<Vec<Option<usize>>> {
    let rules = table.name.rules();
    names
        .iter()
        .map(|name| {
            if let Some((index, _)) = table.get_column(name.as_str()) {
                Ok(Some(index))
            } else if ROWID_STRS
                .iter()
                .any(|rowid| crate::schema::ident::same(rules, rowid, name.as_str()))
            {
                Ok(None)
            } else {
                bail_parse_error!("no such column: {}", name.as_str())
            }
        })
        .collect()
}

/// Binds `SELECT * FROM view WHERE where_clause`, the rows of the view that
/// an UPDATE or DELETE on the view changes, as SQLite's
/// sqlite3MaterializeView does. As there, the SELECT names the view with its
/// database and without the alias of the statement.
fn bind_view_rows(
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<Connection>,
    scope: &BindScope,
    target: &ViewTarget,
    where_clause: Option<Box<ast::Expr>>,
) -> Result<BoundQuery> {
    let database = resolver
        .namespace_name(target.namespace.database_id)
        .map(ast::Name::exact);
    let view = QualifiedName {
        namespace: database,
        name: ast::Name::exact(target.view.name.clone()),
        alias: None,
    };
    let select = ast::Select {
        with: None,
        body: ast::SelectBody {
            select: ast::OneSelect::Select {
                distinctness: None,
                columns: vec![ResultColumn::Star],
                from: Some(ast::FromClause {
                    select: Box::new(ast::SelectTable::Table(view, None, None)),
                    joins: vec![],
                }),
                where_clause,
                group_by: None,
                window_clause: vec![],
            },
            compounds: vec![],
        },
        order_by: vec![],
        limit: None,
    };
    bind_query(
        select,
        resolver,
        binder,
        QueryDestination::Unset,
        connection,
        scope,
        false,
    )
}

/// Refuses the statement when the view has no INSTEAD OF trigger for
/// `event`, as SQLite's sqlite3IsReadOnly does. SQLite runs RETURNING as a
/// trigger of the statement, so with `has_returning` a trigger of another
/// event also makes the view writable: the statement then fires no trigger
/// and returns its rows. RETURNING alone does not. A statement of a trigger
/// body also sees the RETURNING of the statement that fires the trigger,
/// when that statement writes the same view for the same event (see
/// [ReturningView]).
fn check_writable(
    resolver: &Resolver,
    target: &ViewTarget,
    table: &BTreeTable,
    event: TriggerEvent,
    set_columns: Option<UpdatedColumns<'_>>,
    has_returning: bool,
    connection: &Connection,
) -> Result<()> {
    let sees_returning = resolver
        .fork_shared
        .returning_view
        .borrow()
        .as_ref()
        .is_some_and(|view| {
            view.namespace == target.namespace
                && view.event == event
                && crate::schema::ident::same(table.name.rules(), &view.name, &target.view.name)
        });
    let writable = sees_returning
        || has_triggers_including_temp(
            resolver,
            target.namespace,
            event,
            set_columns,
            table,
            connection,
        )
        || (has_returning
            && has_any_trigger_including_temp(
                resolver,
                target.namespace,
                &target.view.name,
                connection,
            ));
    if !writable {
        bail_parse_error!(
            "cannot modify {} because it is a view",
            target.view.name.as_str()
        );
    }
    Ok(())
}

/// The position in a source row of the value of each column of the view, and
/// the position of the value of the rowid, for the column list `names`. A
/// name that is in the list twice takes the first value, as in SQLite.
fn bind_insert_columns(
    table: &BTreeTable,
    names: &[ast::Name],
) -> Result<(Vec<Option<usize>>, Option<usize>)> {
    if names.is_empty() {
        return Ok(((0..table.columns().len()).map(Some).collect(), None));
    }
    let mut column_values = vec![None; table.columns().len()];
    let mut rowid_value = None;
    let rules = table.name.rules();
    for (position, name) in names.iter().enumerate() {
        if let Some((index, _)) = table.get_column(name.as_str()) {
            column_values[index].get_or_insert(position);
        } else if ROWID_STRS
            .iter()
            .any(|rowid| crate::schema::ident::same(rules, rowid, name.as_str()))
        {
            rowid_value.get_or_insert(position);
        } else {
            bail_parse_error!(
                "table {} has no column named {}",
                table.name.as_str(),
                name.as_str()
            );
        }
    }
    Ok((column_values, rowid_value))
}

/// Binds the RETURNING clause of a statement on a view against the columns
/// of the view, as RETURNING on a table binds against the table.
fn bind_view_returning(
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    connection: &Arc<Connection>,
    scope: &BindScope,
    table: &Arc<BTreeTable>,
    namespace: NamespaceRef,
    returning: &mut [ResultColumn],
) -> Result<Option<(TableReferences, BoundReturning)>> {
    if returning.is_empty() {
        return Ok(None);
    }
    let mut table_references = view_references(resolver, binder, table, namespace, None);
    let bound = bind_returning(
        binder,
        &mut table_references,
        returning,
        scope,
        resolver,
        connection,
    )?;
    Ok(Some((table_references, bound)))
}

/// The view `table` of `namespace`, with the alias `alias`, as the only
/// table of the clauses that read the row of the view: the SET values of an
/// UPDATE, which read OLD, and RETURNING.
fn view_references(
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
    table: &Arc<BTreeTable>,
    namespace: NamespaceRef,
    alias: Option<&ast::Name>,
) -> TableReferences {
    let name = alias.map_or(table.name.as_str(), |alias| alias.as_str());
    let table = Table::BTree(table.clone());
    TableReferences::new(
        vec![JoinedTable {
            identifier: normalize_ident(resolver.schema().ident_rules(), name).into(),
            has_alias: alias.is_some(),
            internal_id: binder.table_reference_counter.next(),
            op: Operation::default_scan_for(&table),
            table,
            unmatched_right_rows_plan: None,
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
    )
}

/// Compiles an INSERT, UPDATE or DELETE on a view.
pub(super) fn compile(
    bound: BoundViewWrite,
    resolver: &mut Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
) -> Result<()> {
    let BoundViewWrite {
        table,
        namespace,
        or_conflict,
        rows,
        returning,
    } = bound;
    // As in SQLite, the statement writes the database of the view, also
    // when its triggers write other databases.
    program.begin_write_on_database(namespace.database_id, resolver)?;
    let has_returning = matches!(returning, Ok(Some(_)));
    if has_returning {
        let event = match &rows {
            ViewRows::Insert(_) => TriggerEvent::Insert,
            ViewRows::Delete(_) => TriggerEvent::Delete,
            ViewRows::Update(_) => TriggerEvent::Update,
        };
        *resolver.fork_shared.returning_view.borrow_mut() = Some(ReturningView {
            namespace,
            name: table.name.as_str().to_string(),
            event,
        });
    }
    match rows {
        ViewRows::Insert(insert) => compile_insert(
            program,
            resolver,
            connection,
            &table,
            namespace,
            or_conflict,
            insert,
            returning,
        ),
        ViewRows::Delete(rows) => compile_delete(
            program, resolver, connection, &table, namespace, *rows, returning,
        ),
        ViewRows::Update(update) => compile_update(
            program,
            resolver,
            connection,
            &table,
            namespace,
            or_conflict,
            update,
            returning,
        ),
    }?;
    // The statement writes no row itself, and a view has no constraint. As
    // SQLite, which codes RETURNING as a trigger of the statement, only the
    // code that can fail makes the statement able to abort, and that code
    // marks the program when it is emitted: a trigger body that can abort,
    // and a function call, also in RETURNING. Without these, a statement in
    // a transaction keeps the rows that its triggers wrote before an error,
    // as in SQLite (usesStmtJournal = isMultiWrite && mayAbort).
    program.set_multi_write(true);
    program.set_may_abort(false);
    Ok(())
}

/// Compiles `INSERT INTO view ...`: for each row of the source, the values
/// of the columns of the view are NEW, and the INSTEAD OF INSERT triggers
/// fire. As in SQLite, the values keep their types, because a column of a
/// view has no affinity to apply here.
#[expect(clippy::too_many_arguments)]
fn compile_insert(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    connection: &Arc<Connection>,
    table: &Arc<BTreeTable>,
    namespace: NamespaceRef,
    or_conflict: Option<ResolveType>,
    insert: ViewInsert,
    returning: Result<Option<(TableReferences, BoundReturning)>>,
) -> Result<()> {
    let ViewInsert {
        source,
        column_values,
        rowid_value,
    } = insert;
    let firing = FiringStatement {
        table,
        namespace,
        event: FiringEvent::Insert,
        conflict_override: program.trigger_conflict_override.or(or_conflict),
    };
    let triggers = resolver
        .triggers()
        .of(&firing, ast::TriggerTime::InsteadOf)?;
    let column_count = table.columns().len();
    // NEW: one register for each column, then one for the rowid.
    let new_start = program.alloc_registers(column_count + 1);
    let rowid_reg = new_start + column_count;
    let end_label = program.allocate_label();
    // The source rows go to a table first, so that the triggers do not
    // change the rows that the source reads (SQLite's useTempTable).
    let source_rows = match source {
        InsertSource::DefaultValues => None,
        InsertSource::Query(query) => Some(emit_rows_into_table(
            program, resolver, connection, *query, table,
        )?),
    };
    let mut row_end = RowEnd::start(program, resolver, connection, table, returning)?;
    let row_done = program.allocate_label();
    let loop_start = program.allocate_label();
    if let Some(rows) = &source_rows {
        program.emit_insn(Insn::Rewind {
            cursor_id: *rows,
            pc_if_empty: end_label,
        });
        program.preassign_label_to_next_insn(loop_start);
    }
    for (index, value) in column_values.iter().enumerate() {
        match (value, &source_rows) {
            (Some(position), Some(rows)) => {
                program.emit_column_or_rowid(*rows, *position, new_start + index)
            }
            _ => program.emit_null(new_start + index, None),
        }
    }
    // SQLite gives NEW.rowid -1 or the rowid of the column list, and checks
    // that the rowid is an integer, although the triggers of a view cannot
    // read it.
    program.emit_insn(Insn::Integer {
        value: -1,
        dest: rowid_reg,
    });
    if let (Some(position), Some(rows)) = (rowid_value, &source_rows) {
        let given = program.alloc_register();
        program.emit_column_or_rowid(*rows, position, given);
        let not_given = program.allocate_label();
        program.emit_insn(Insn::IsNull {
            reg: given,
            target_pc: not_given,
        });
        program.emit_insn(Insn::Copy {
            src_reg: given,
            dst_reg: rowid_reg,
            extra_amount: 0,
        });
        program.emit_insn(Insn::MustBeInt {
            reg: rowid_reg,
            target_pc: None,
        });
        program.preassign_label_to_next_insn(not_given);
    }
    let trigger_new = trigger_new_row(program, table, new_start, &triggers);
    let row = FiringRow::new(Some(trigger_new), None, row_done);
    fire_triggers(program, resolver, &firing, &triggers, &row)?;
    row_end.count_row(program);
    row_end.emit_returning_row(program, resolver, table, new_start, rowid_reg)?;
    program.preassign_label_to_next_insn(row_done);
    if let Some(rows) = &source_rows {
        program.emit_insn(Insn::Next {
            cursor_id: *rows,
            pc_if_next: loop_start,
            fullscan: false,
            is_index: false,
        });
    }
    program.preassign_label_to_next_insn(end_label);
    row_end.finish(program, "rows inserted");
    Ok(())
}

/// The registers of NEW that the triggers of an INSERT on the view `table`
/// read, for the row at `new_start`: one for each column of the view, and
/// then the rowid. An INSERT applies no affinity to NEW, but a trigger reads
/// an integer in a column of REAL affinity as a floating point value, as
/// SQLite's code for a column of NEW does (TK_TRIGGER in expr.c). The triggers
/// read a copy of such a column, because RETURNING reads the value that the
/// statement gives.
fn trigger_new_row(
    program: &mut ProgramBuilder,
    table: &BTreeTable,
    new_start: usize,
    triggers: &FiringTriggers,
) -> Vec<usize> {
    let column_count = table.columns().len();
    let mut registers: Vec<usize> = (new_start..=new_start + column_count).collect();
    if triggers.is_empty() {
        return registers;
    }
    for (index, column) in table.columns().iter().enumerate() {
        if column.affinity() == Affinity::Real {
            let copy = program.alloc_register();
            program.emit_insn(Insn::Copy {
                src_reg: new_start + index,
                dst_reg: copy,
                extra_amount: 0,
            });
            program.emit_insn(Insn::RealAffinity { register: copy });
            registers[index] = copy;
        }
    }
    registers
}

/// Compiles `DELETE FROM view ...`: the rows of the view that the WHERE
/// clause selects go to an ephemeral table first, as in SQLite's
/// sqlite3MaterializeView, so that the triggers do not change them. Then,
/// for each row, the row is OLD, and the INSTEAD OF DELETE triggers fire.
fn compile_delete(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    connection: &Arc<Connection>,
    table: &Arc<BTreeTable>,
    namespace: NamespaceRef,
    rows: BoundQuery,
    returning: Result<Option<(TableReferences, BoundReturning)>>,
) -> Result<()> {
    // SQLite gives the triggers of a DELETE no conflict resolution.
    let firing = FiringStatement {
        table,
        namespace,
        event: FiringEvent::Delete,
        conflict_override: None,
    };
    let triggers = resolver
        .triggers()
        .of(&firing, ast::TriggerTime::InsteadOf)?;
    let rows_cursor = emit_rows_into_table(program, resolver, connection, rows, table)?;
    let mut row_end = RowEnd::start(program, resolver, connection, table, returning)?;
    let end_label = program.allocate_label();
    let row_done = program.allocate_label();
    let loop_start = program.allocate_label();
    program.emit_insn(Insn::Rewind {
        cursor_id: rows_cursor,
        pc_if_empty: end_label,
    });
    program.preassign_label_to_next_insn(loop_start);
    let (old_start, old_rowid) = emit_view_row(program, table, rows_cursor);
    let row = FiringRow::new(None, Some((old_start..=old_rowid).collect()), row_done);
    row_end.count_row(program);
    fire_triggers(program, resolver, &firing, &triggers, &row)?;
    row_end.emit_returning_row(program, resolver, table, old_start, old_rowid)?;
    program.preassign_label_to_next_insn(row_done);
    program.emit_insn(Insn::Next {
        cursor_id: rows_cursor,
        pc_if_next: loop_start,
        fullscan: false,
        is_index: false,
    });
    program.preassign_label_to_next_insn(end_label);
    row_end.finish(program, "rows deleted");
    Ok(())
}

/// Compiles `UPDATE view SET ...`: the rows of the view that the statement
/// changes go to an ephemeral table first, as in SQLite. Then, for each row,
/// the row is OLD, the row with the SET values is NEW, and the INSTEAD OF
/// UPDATE triggers fire. As SQLite's sqlite3TableAffinity, NEW takes the
/// affinities of the columns of the view.
#[expect(clippy::too_many_arguments)]
fn compile_update(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    connection: &Arc<Connection>,
    table: &Arc<BTreeTable>,
    namespace: NamespaceRef,
    or_conflict: Option<ResolveType>,
    update: ViewUpdate,
    returning: Result<Option<(TableReferences, BoundReturning)>>,
) -> Result<()> {
    let ViewUpdate {
        rows,
        set_names,
        columns,
        rowid,
        mut set_scope,
        set_subqueries,
    } = update;
    let firing = FiringStatement {
        table,
        namespace,
        event: FiringEvent::Update {
            set_columns: UpdatedColumns::Names(&set_names),
        },
        conflict_override: program.trigger_conflict_override.or(or_conflict),
    };
    let triggers = resolver
        .triggers()
        .of(&firing, ast::TriggerTime::InsteadOf)?;
    let rows_cursor = emit_rows_into_table(program, resolver, connection, *rows, table)?;
    let mut columns = columns;
    let mut rowid = rowid;
    let mut subqueries = Vec::new();
    plan_clause_subqueries(
        program,
        &mut subqueries,
        &mut set_scope,
        columns
            .iter_mut()
            .chain(std::iter::once(&mut rowid))
            .filter_map(|value| match value {
                Some(SetValue::Expr(expr)) => Some(expr.as_mut()),
                Some(SetValue::InRow(_)) | None => None,
            }),
        set_subqueries,
        resolver,
    )?;
    let mut row_end = RowEnd::start(program, resolver, connection, table, returning)?;
    let end_label = program.allocate_label();
    let row_done = program.allocate_label();
    let loop_start = program.allocate_label();
    program.emit_insn(Insn::Rewind {
        cursor_id: rows_cursor,
        pc_if_empty: end_label,
    });
    program.preassign_label_to_next_insn(loop_start);
    let (old_start, old_rowid) = emit_view_row(program, table, rows_cursor);
    let layout = ColumnLayout::from_btree(table)?;
    // A subquery of a SET value runs before the values, and reads the
    // columns of OLD, as RETURNING reads the columns of its row.
    if !subqueries.is_empty() {
        emit_returning_subqueries(
            program,
            resolver,
            &set_scope,
            &mut subqueries,
            old_start,
            old_rowid,
            &layout,
        )?;
    }
    let column_count = table.columns().len();
    let new_start = program.alloc_registers(column_count + 1);
    let new_rowid = new_start + column_count;
    let cache = (!set_scope.joined_tables().is_empty())
        .then(|| {
            seed_returning_row_image_in_cache(&set_scope, old_start, old_rowid, resolver, &layout)
        })
        .transpose()?;
    let emitted = (|| -> Result<()> {
        // As in SQLite, the value of the rowid must be an integer, although
        // the triggers of a view cannot read it.
        match &rowid {
            Some(value) => {
                emit_set_value(program, resolver, &set_scope, rows_cursor, value, new_rowid)?;
                program.emit_insn(Insn::MustBeInt {
                    reg: new_rowid,
                    target_pc: None,
                });
            }
            None => program.emit_insn(Insn::Copy {
                src_reg: old_rowid,
                dst_reg: new_rowid,
                extra_amount: 0,
            }),
        }
        for (index, value) in columns.iter().enumerate() {
            match value {
                Some(value) => emit_set_value(
                    program,
                    resolver,
                    &set_scope,
                    rows_cursor,
                    value,
                    new_start + index,
                )?,
                None => program.emit_insn(Insn::Copy {
                    src_reg: old_start + index,
                    dst_reg: new_start + index,
                    extra_amount: 0,
                }),
            }
        }
        Ok(())
    })();
    if let Some(cache) = cache {
        restore_returning_row_image_in_cache(resolver, cache);
    }
    emitted?;
    // As in SQLite, NEW takes the affinities only for the INSTEAD OF
    // triggers. A statement that fires none, which a RETURNING clause can
    // run, returns the values as the SET clauses give them.
    if let (Some(count), false) = (
        std::num::NonZeroUsize::new(column_count),
        triggers.is_empty(),
    ) {
        program.emit_insn(Insn::Affinity {
            start_reg: new_start,
            count,
            affinities: table
                .columns()
                .iter()
                .map(|column| column.affinity().aff_mask())
                .collect(),
        });
    }
    let row = FiringRow::new(
        Some((new_start..=new_rowid).collect()),
        Some((old_start..=old_rowid).collect()),
        row_done,
    );
    fire_triggers(program, resolver, &firing, &triggers, &row)?;
    row_end.count_row(program);
    row_end.emit_returning_row(program, resolver, table, new_start, new_rowid)?;
    program.preassign_label_to_next_insn(row_done);
    program.emit_insn(Insn::Next {
        cursor_id: rows_cursor,
        pc_if_next: loop_start,
        fullscan: false,
        is_index: false,
    });
    program.preassign_label_to_next_insn(end_label);
    row_end.finish(program, "rows updated");
    Ok(())
}

/// Emits `value`, a SET value of an UPDATE on a view, into `dest`: the
/// expression, whose reads of the view read OLD, or the column of the row of
/// UPDATE ... FROM at `rows_cursor`.
fn emit_set_value(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    set_scope: &TableReferences,
    rows_cursor: usize,
    value: &SetValue,
    dest: usize,
) -> Result<()> {
    match value {
        SetValue::Expr(expr) => {
            // The registers of NEW are written again for each row, so no
            // constant goes to the start of the program.
            translate_expr_no_constant_opt(
                program,
                Some(set_scope),
                expr,
                dest,
                resolver,
                NoConstantOptReason::RegisterReuse,
            )?;
        }
        SetValue::InRow(position) => program.emit_column_or_rowid(rows_cursor, *position, dest),
    }
    Ok(())
}

/// What a statement on a view does for each row besides the triggers: it
/// counts the row and adds the row of its RETURNING clause.
struct RowEnd {
    /// The register that counts the rows for PRAGMA count_changes.
    count_reg: Option<usize>,
    returning: Option<ViewReturning>,
    /// The error of the binding of RETURNING, which the statement reports
    /// after the errors of the bodies of the triggers (see
    /// [BoundViewWrite::returning]).
    returning_error: Option<crate::LimboError>,
}

struct ViewReturning {
    table_references: TableReferences,
    columns: Vec<ResultSetColumn>,
    subqueries: Vec<crate::translate::plan::NonFromClauseSubquery>,
    buffer: ReturningBufferCtx,
}

impl RowEnd {
    /// Starts the code of a statement on `table`, which returns the rows of
    /// `returning`, or the number of rows for PRAGMA count_changes.
    fn start(
        program: &mut ProgramBuilder,
        resolver: &Resolver,
        connection: &Connection,
        table: &BTreeTable,
        returning: Result<Option<(TableReferences, BoundReturning)>>,
    ) -> Result<Self> {
        let (returning, returning_error) = match returning {
            Ok(returning) => (returning, None),
            Err(error) => (None, Some(error)),
        };
        let returning = match returning {
            Some((mut table_references, mut bound)) => {
                bound.plan(program, &mut table_references, resolver)?;
                let mut buffer = ReturningBufferCtx::open(
                    program,
                    &table.name.key(),
                    &bound.columns,
                    &table_references,
                )?;
                // An INSERT, or an UPDATE without an UPDATE trigger, does
                // not apply the affinities of the view to the row that
                // RETURNING reads.
                let context = ExprContext::new(Some(&table_references), resolver);
                buffer.real_affinity_columns = bound
                    .columns
                    .iter()
                    .enumerate()
                    .filter(|(_, column)| {
                        get_expr_affinity(&column.expr, &context) == Affinity::Real
                    })
                    .map(|(index, _)| index)
                    .collect();
                program.result_columns.clone_from(&bound.columns);
                Some(ViewReturning {
                    table_references,
                    columns: bound.columns,
                    subqueries: bound.subqueries,
                    buffer,
                })
            }
            None => None,
        };
        // As in SQLite, a statement in a trigger or with RETURNING has no count.
        let counts_rows = returning.is_none()
            && returning_error.is_none()
            && connection.get_count_changes()
            && !connection.is_nested_stmt()
            && !program.flags.is_subprogram();
        let count_reg = counts_rows.then(|| {
            let reg = program.alloc_register();
            program.emit_insn(Insn::Integer {
                value: 0,
                dest: reg,
            });
            reg
        });
        Ok(Self {
            count_reg,
            returning,
            returning_error,
        })
    }

    /// Emits the count of a row for PRAGMA count_changes. As in SQLite, an
    /// INSERT or UPDATE counts a row after its triggers, so a row that a
    /// trigger skips with RAISE(IGNORE) does not count, and a DELETE counts
    /// a row before its triggers.
    fn count_row(&self, program: &mut ProgramBuilder) {
        if let Some(count_reg) = self.count_reg {
            program.emit_insn(Insn::AddImm {
                register: count_reg,
                value: 1,
            });
        }
    }

    /// Emits the row of RETURNING for a row whose triggers fired, which reads
    /// the columns of the view from `row_start`: NEW for INSERT and UPDATE,
    /// and OLD for DELETE.
    fn emit_returning_row(
        &mut self,
        program: &mut ProgramBuilder,
        resolver: &mut Resolver,
        table: &BTreeTable,
        row_start: usize,
        rowid_reg: usize,
    ) -> Result<()> {
        if let Some(error) = self.returning_error.take() {
            return Err(error);
        }
        if let Some(returning) = &mut self.returning {
            emit_insert_returning_row(
                program,
                resolver,
                &returning.table_references,
                &returning.columns,
                &mut returning.subqueries,
                row_start,
                rowid_reg,
                Some(&returning.buffer),
                &ColumnLayout::from_btree(table)?,
            )?;
        }
        Ok(())
    }

    /// Emits the end of the statement: the rows of RETURNING, or the number
    /// of rows for PRAGMA count_changes.
    fn finish(self, program: &mut ProgramBuilder, column_name: &str) {
        // The queries that the statement compiled, such as the SELECT of an
        // INSERT, set the result columns of the program.
        program.result_columns.clear();
        if let Some(returning) = self.returning {
            // A violation of a foreign key that the triggers left fails the
            // statement before it returns a row, as for a table.
            program.emit_insn(Insn::FkCheck { deferred: false });
            emit_returning_scan_back(program, &returning.buffer);
            program.result_columns = returning.columns;
            program.table_references.extend(returning.table_references);
        }
        if let Some(count_reg) = self.count_reg {
            program.emit_result_row(count_reg, 1);
            program.add_pragma_result_column(column_name.to_string());
        }
    }
}

/// Reads the row of the view at `rows_cursor`, a row of the table that
/// [emit_rows_into_table] wrote, into new registers: one for each column of
/// the view, and then the rowid of the row in the table. Returns the first
/// register and the register of the rowid. As SQLite's
/// sqlite3ExprCodeGetColumnOfTable, the read gives a column of REAL
/// affinity a floating point value.
fn emit_view_row(
    program: &mut ProgramBuilder,
    table: &BTreeTable,
    rows_cursor: usize,
) -> (usize, usize) {
    let column_count = table.columns().len();
    let start = program.alloc_registers(column_count + 1);
    for (index, column) in table.columns().iter().enumerate() {
        program.emit_column_or_rowid(rows_cursor, index, start + index);
        if column.affinity() == Affinity::Real {
            program.emit_insn(Insn::RealAffinity {
                register: start + index,
            });
        }
    }
    let rowid = start + column_count;
    program.emit_insn(Insn::RowId {
        cursor_id: rows_cursor,
        dest: rowid,
    });
    (start, rowid)
}

/// Emits `query`, which writes its rows into a new ephemeral table, and
/// returns the cursor of the table. A statement on the view `view` reads its
/// rows from there.
fn emit_rows_into_table(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    connection: &Arc<Connection>,
    mut query: BoundQuery,
    view: &BTreeTable,
) -> Result<usize> {
    let columns = (0..query.plan.select_result_columns().len())
        .map(|index| Column::new_default_text(format!("value{}", index + 1), String::new(), None))
        .try_collect()?;
    let rows_table = Arc::new(BTreeTable::new(
        view.name.rules(),
        0,
        view.name.key(),
        crate::alloc::vec![],
        columns,
        BTreeCharacteristics::HAS_ROWID,
        crate::alloc::vec![],
        crate::alloc::vec![],
        crate::alloc::vec![],
        None,
    ));
    let cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(rows_table.clone()));
    program.emit_insn(Insn::OpenEphemeral {
        cursor_id,
        is_table: true,
    });
    set_select_plan_destination(
        &mut query.plan,
        &QueryDestination::EphemeralTable {
            cursor_id,
            table: rows_table,
            rowid_mode: EphemeralRowidMode::Auto,
        },
    );
    program.nested(|program| compile_query(query, resolver, program, connection))?;
    Ok(cursor_id)
}
