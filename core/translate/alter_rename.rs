//! The new text of a `sqlite_schema` row after `ALTER TABLE ... RENAME`, as
//! SQLite's renameColumnFunc and renameTableFunc (alter.c) make it. The row
//! is parsed with name positions and bound against the schema before the
//! rename. The names that the binder resolves to the renamed table or
//! column, and the DDL names that name it, get the new name in the original
//! text. Comments and formatting stay.

use super::emitter::{DoubleQuotedDml, NameUses, RenameBinding, Resolver, UnusedCtes};
use super::expr::expr_type::column_custom_type_names;
use super::expr::{
    bind_names_and_subqueries, bind_stored_self_reference, BindScope, QueryBindContext,
    SelfReference,
};
use super::plan::{QueryDestination, SubqueryOrigin};
use super::select::bind_select_plan;
use super::trigger_exec::{trigger_row_parameter, TriggerRow, TriggerRowColumn, TriggerRowNames};
use super::update::bind_set_expr;
use super::upsert::{
    bind_upsert_target, do_update_set_scope, do_update_tables, upsert_target_tables,
};
use crate::ast::{self, Cmd, Stmt};
use crate::namespace::{demangle_name, NamespaceRef, Qualifiers};
use crate::schema::{BTreeCharacteristics, BTreeTable, Schema, Table};
use crate::security::roles::RoleId;
use crate::statement::StatementOrigin;
use crate::sync::Arc;
use crate::translate::expr::WalkControl;
use crate::util::{normalize_ident, table_name_for_error, visit_select, AstVisitor};
use crate::vdbe::builder::{ProgramBuilder, ProgramBuilderOpts, QueryMode};
use crate::{bail_parse_error, Connection, LimboError, Result, SymbolTable};
use std::num::NonZero;

/// What a rename changes: the table `table` of database `database_id`, or
/// its column `column` when that is set.
pub(crate) struct RenameTarget<'a> {
    pub database_id: usize,
    /// The normalized stored name of the table, with its namespace.
    pub table: &'a str,
    /// The normalized old name of the renamed column.
    pub column: Option<&'a str>,
    /// The new name. For a table it is the stored name, with its namespace.
    pub new_name: &'a str,
    /// Write the new name in double quotes even where the old one was bare.
    pub quote: bool,
}

/// Binds the view or the trigger `name` of `namespace`, whose row has the
/// text `sql`, as SQLite's renameTestSchema does.
pub(crate) fn test_schema_object(
    conn: &Arc<Connection>,
    namespace: NamespaceRef,
    name: &str,
    sql: &str,
) -> Result<()> {
    let Some(Cmd::Stmt(stmt)) = conn.dialect().parse_internal(sql)?.0 else {
        unreachable!("the schema loaded the row");
    };
    let main_schema = conn.schema.read().clone();
    let syms = conn.syms.read();
    let qualifiers = conn.qualifiers(&main_schema);
    let resolver = schema_resolver(conn, &main_schema, &syms, &qualifiers);
    // SQLite's renameTestSchema parses the row as a rename does
    // (PARSE_MODE_RENAME), so the binder skips the checks that a rename skips.
    // It skips the CTEs that no query reads, because only renameColumnFunc
    // and renameTableFunc bind them (renameWalkWith).
    *resolver.rename_binding.borrow_mut() = Some(RenameBinding {
        uses: None,
        unused_ctes: UnusedCtes::Skip,
    });
    let name = name.to_string();
    match stmt {
        // The namespace and the name come from the row, so the binder does
        // not read the name and the TEMP keyword of the statement.
        Stmt::CreateView {
            temporary: _temporary,
            if_not_exists: _if_not_exists,
            view_name: _view_name,
            columns: _columns,
            select,
        } => resolver.with_view_scope(namespace, name, || bind_only(select, &resolver, conn)),
        Stmt::CreateTrigger {
            temporary: _temporary,
            if_not_exists: _if_not_exists,
            trigger_name: _trigger_name,
            time: _time,
            tbl_name,
            event,
            for_each_row: _for_each_row,
            when_clause,
            commands,
        } => {
            let trigger = TriggerSql {
                table: &tbl_name,
                event: &event,
                when_clause: when_clause.as_deref(),
                commands: &commands,
            };
            resolver.catalog.with_trigger_scope(namespace, name, || {
                bind_trigger(&trigger, namespace, None, &resolver, conn).map(|_| ())
            })
        }
        _ => unreachable!("the schema loaded a view or a trigger from the row"),
    }
}

/// A schema row after a rename.
pub(crate) struct RenamedRow {
    /// The text of the row, with each name of the target renamed.
    pub sql: String,
    /// Whether the row is a trigger on the renamed table, so that its
    /// `tbl_name` gets the new name. A trigger of the temp database can be on
    /// a table of another database.
    pub trigger_on_target: bool,
}

/// The row `name` of type `row_type` in database `row_db`, with each name of
/// `target` renamed, or `None` when the text does not change.
pub(crate) fn renamed_sql(
    conn: &Arc<Connection>,
    row_db: usize,
    row_type: &str,
    name: &str,
    sql: &str,
    target: &RenameTarget,
) -> Result<Option<RenamedRow>> {
    let dialect = conn.dialect();
    let supports_namespaces = dialect.supports_namespaces();
    // A table row is in the format of the dialect.
    let sqlite_sql = if row_type == "table" {
        dialect.table_sql_as_sqlite(sql)?
    } else {
        sql.to_string()
    };
    // As in SQLite's renameParseSql, a row that is not a CREATE statement is
    // corrupt.
    let malformed = || LimboError::Corrupt(format!("malformed database schema ({name})"));
    let Some(Cmd::Stmt(stmt)) = dialect.parse_internal_for_rename(&sqlite_sql)? else {
        return Err(malformed());
    };
    // The schema load skips a view row whose statement is not a view, so the
    // kind of the statement can differ from the type of the row. SQLite
    // refuses such a file at open, so it is corrupt. A materialized view has
    // a view row.
    let kind_matches = match &stmt {
        Stmt::CreateTable {
            body: ast::CreateTableBody::ColumnsAndConstraints { .. },
            ..
        }
        | Stmt::CreateVirtualTable(_) => row_type == "table",
        Stmt::CreateIndex {
            unique: _unique,
            if_not_exists: _if_not_exists,
            idx_name: _idx_name,
            tbl_name: _tbl_name,
            using: _using,
            columns: _columns,
            with_clause: _with_clause,
            where_clause: _where_clause,
        } => row_type == "index",
        Stmt::CreateView { .. } | Stmt::CreateMaterializedView { .. } => row_type == "view",
        Stmt::CreateTrigger {
            temporary: _temporary,
            if_not_exists: _if_not_exists,
            trigger_name: _trigger_name,
            time: _time,
            event: _event,
            tbl_name: _tbl_name,
            for_each_row: _for_each_row,
            when_clause: _when_clause,
            commands: _commands,
        } => row_type == "trigger",
        _ => false,
    };
    if !kind_matches {
        return Err(malformed());
    }
    let demangle = |database_id, name| {
        let (id, name) = demangle_name(supports_namespaces, name);
        (NamespaceRef { database_id, id }, name)
    };
    let (row_namespace, bare_name) = demangle(row_db, name);
    let (namespace, table_name) = demangle(target.database_id, target.table);
    // A DDL statement names a table of its own database.
    let names_target = |name: &ast::Name| {
        let (id, name) = demangle_name(supports_namespaces, name.as_str());
        let same_namespace = row_db == namespace.database_id && id == namespace.id;
        same_namespace && normalize_ident(conn.ident_rules(), name) == table_name
    };
    let main_schema = conn.schema.read().clone();
    let syms = conn.syms.read();
    let qualifiers = conn.qualifiers(&main_schema);
    let resolver = schema_resolver(conn, &main_schema, &syms, &qualifiers);
    let get_table = |s: &Schema| s.get_table(namespace.id, table_name);
    let table = conn.with_schema(namespace.database_id, get_table);
    let table = table.expect("the renamed table is in the schema");
    let column = target
        .column
        .map(|c| table.get_column_by_name(c).expect("a column").0);
    *resolver.rename_binding.borrow_mut() = Some(RenameBinding {
        uses: Some(NameUses {
            namespace,
            table: table_name.to_string(),
            column,
            positions: Vec::new(),
        }),
        unused_ctes: UnusedCtes::Bind,
    });
    // Names that a DDL clause gives by name, as SQLite finds them.
    let mut positions = Vec::new();
    // The names that keep their old name as the name of a result column.
    let mut keep_names = Vec::new();
    let mut index_method = None;
    let mut trigger_on_target = false;
    let column_name = |name: &ast::Name| {
        target.column == Some(&*normalize_ident(conn.ident_rules(), name.as_str()))
    };
    // A table of a namespace has its stored name in DDL names, such as the
    // table of an index or a trigger, and its name without the namespace in
    // queries, such as a view or a trigger body.
    let new_name = NewName {
        stored: target.new_name,
        bare: match target.column {
            Some(_) => target.new_name,
            None => demangle_name(supports_namespaces, target.new_name).1,
        },
    };
    let bound = match stmt {
        Stmt::CreateTable {
            tbl_name,
            body:
                ast::CreateTableBody::ColumnsAndConstraints {
                    mut columns,
                    mut constraints,
                    ..
                },
            ..
        } => {
            let row_table = conn.with_schema(row_db, |s| s.get_table(row_namespace.id, bare_name));
            // The schema is loaded from these rows, but a row whose name is
            // not the name in its CREATE TABLE gives a table of another name.
            let row_table = row_table.ok_or_else(malformed)?;
            let is_target = names_target(&tbl_name.name);
            if is_target && target.column.is_none() {
                positions.push(tbl_name.name.pos());
            }
            let mut exprs = Vec::new();
            let mut foreign_keys = Vec::new();
            for column in &mut columns {
                if is_target && column_name(&column.col_name) {
                    positions.push(column.col_name.pos());
                }
                for constraint in &mut column.constraints {
                    match &mut constraint.constraint {
                        ast::ColumnConstraint::Check { expr, .. } => {
                            exprs.push((expr.as_mut(), SelfReference::Check))
                        }
                        ast::ColumnConstraint::Generated { expr, .. } => {
                            exprs.push((expr.as_mut(), SelfReference::GeneratedColumn))
                        }
                        ast::ColumnConstraint::ForeignKey { clause, .. } => {
                            foreign_keys.push(&*clause)
                        }
                        // A DEFAULT is a constant, so it names no column.
                        ast::ColumnConstraint::PrimaryKey { .. }
                        | ast::ColumnConstraint::NotNull { .. }
                        | ast::ColumnConstraint::Unique(_)
                        | ast::ColumnConstraint::Default(_)
                        | ast::ColumnConstraint::Collate { .. }
                        | ast::ColumnConstraint::Identity(_) => {}
                    }
                }
            }
            for constraint in &mut constraints {
                match &mut constraint.constraint {
                    ast::TableConstraint::Check { expr, .. } => {
                        exprs.push((expr.as_mut(), SelfReference::Check))
                    }
                    ast::TableConstraint::PrimaryKey { columns, .. }
                    | ast::TableConstraint::Unique { columns, .. } => exprs.extend(
                        columns
                            .iter_mut()
                            .map(|c| (c.expr.as_mut(), SelfReference::IndexExpression)),
                    ),
                    ast::TableConstraint::ForeignKey {
                        columns, clause, ..
                    } => {
                        let children = columns.iter().map(|c| &c.col_name);
                        positions.extend(
                            children
                                .filter(|name| is_target && column_name(name))
                                .map(ast::Name::pos),
                        );
                        foreign_keys.push(&*clause);
                    }
                }
            }
            for clause in foreign_keys
                .into_iter()
                .filter(|c| names_target(&c.tbl_name))
            {
                if target.column.is_none() {
                    positions.push(clause.tbl_name.pos());
                }
                let parents = clause.columns.iter().map(|c| &c.col_name);
                positions.extend(parents.filter(|name| column_name(name)).map(ast::Name::pos));
            }
            // As in SQLite's sqlite3EndTable, the CHECK constraints are bound
            // before the generated columns.
            exprs.sort_by_key(|(_, kind)| matches!(kind, SelfReference::GeneratedColumn));
            exprs.into_iter().try_for_each(|(expr, kind)| {
                bind_stored_self_reference(expr, &row_table, row_namespace, kind, &resolver)
            })
        }
        Stmt::CreateIndex {
            tbl_name,
            mut columns,
            mut where_clause,
            using,
            ..
        } => {
            if !names_target(&tbl_name) {
                return Ok(None);
            }
            if target.column.is_none() {
                positions.push(tbl_name.pos());
            }
            // As in SQLite's sqlite3CreateIndex, the WHERE clause is bound
            // before the indexed terms.
            let where_clause = where_clause
                .as_deref_mut()
                .map(|expr| (expr, SelfReference::PartialIndexWhere));
            let keys = columns
                .iter_mut()
                .map(|c| (c.expr.as_mut(), SelfReference::IndexExpression));
            let bound = where_clause
                .into_iter()
                .chain(keys)
                .try_for_each(|(expr, kind)| {
                    bind_stored_self_reference(expr, &table, namespace, kind, &resolver)
                });
            index_method = using;
            bound
        }
        Stmt::CreateVirtualTable(vtab) => {
            if target.column.is_none() && names_target(&vtab.tbl_name.name) {
                positions.push(vtab.tbl_name.name.pos());
            }
            Ok(())
        }
        Stmt::CreateView { select, .. } => {
            // FIXME(pg-catalog): this rule keeps the name of a result column
            // that names the renamed column, but it cannot keep the names
            // that `*` gives. PostgreSQL expands `*` when it creates the
            // view: after RENAME COLUMN b TO c, the stored view is
            // `SELECT a, c AS b FROM t`, and ADD COLUMN does not change it.
            // Thus a view that reads `b` through a star view continues to
            // work there. Turso keeps `*`, so the star view gives the new
            // name, and the rename fails when another view reads the old
            // name through the star view. To bind the view at CREATE VIEW
            // and store the expanded result columns would replace this rule.
            if target.column.is_some() && dialect.rename_keeps_view_column_names() {
                visit_select(&select, &mut BareResultColumns(&mut keep_names))?;
            }
            let view = bare_name.to_string();
            resolver.with_view_scope(row_namespace, view, || bind_only(select, &resolver, conn))
        }
        Stmt::CreateTrigger {
            temporary: _temporary,
            if_not_exists: _if_not_exists,
            trigger_name: _trigger_name,
            time: _time,
            tbl_name,
            event,
            for_each_row: _for_each_row,
            when_clause,
            commands,
        } => {
            let trigger = TriggerSql {
                table: &tbl_name,
                event: &event,
                when_clause: when_clause.as_deref(),
                commands: &commands,
            };
            let renamed = RenamedTable {
                rules: conn.ident_rules(),
                namespace,
                name: table_name,
                column: target.column,
            };
            // As when the trigger runs, the trigger finds a table without a
            // database name in its own database. A temp trigger finds it as a
            // statement does.
            let trigger_name = bare_name.to_string();
            resolver
                .catalog
                .with_trigger_scope(row_namespace, trigger_name, || {
                    let names =
                        bind_trigger(&trigger, row_namespace, Some(&renamed), &resolver, conn)?;
                    positions.extend(names.positions);
                    trigger_on_target = names.on_target;
                    Ok(())
                })
        }
        // A materialized view that reads the table refuses ALTER TABLE, and
        // the row of another one does not name the table.
        Stmt::CreateMaterializedView { .. } => return Ok(None),
        Stmt::CreateTable {
            body: ast::CreateTableBody::AsSelect(_),
            ..
        }
        | Stmt::AlterTable(_)
        | Stmt::Analyze { .. }
        | Stmt::Attach { .. }
        | Stmt::Begin { .. }
        | Stmt::Commit { .. }
        | Stmt::CreateType { .. }
        | Stmt::CreateRole { .. }
        | Stmt::DropRole { .. }
        | Stmt::Grant(_)
        | Stmt::CreateDomain { .. }
        | Stmt::Delete { .. }
        | Stmt::Detach { .. }
        | Stmt::DropIndex { .. }
        | Stmt::DropTable { .. }
        | Stmt::DropTrigger { .. }
        | Stmt::DropView { .. }
        | Stmt::AlterType { .. }
        | Stmt::DropType { .. }
        | Stmt::DropDomain { .. }
        | Stmt::Insert { .. }
        | Stmt::Pragma { .. }
        | Stmt::Reindex { .. }
        | Stmt::Release { .. }
        | Stmt::Rollback { .. }
        | Stmt::Savepoint { .. }
        | Stmt::Select(_)
        | Stmt::Update(_)
        | Stmt::Vacuum { .. }
        | Stmt::Optimize { .. }
        | Stmt::CreateSequence { .. }
        | Stmt::DropSequence { .. }
        | Stmt::AlterSequenceOwnedBy { .. }
        | Stmt::CreateSchema { .. }
        | Stmt::DropSchema { .. }
        | Stmt::CreatePolicy(_)
        | Stmt::DropPolicy { .. }
        | Stmt::CreateFunction { .. }
        | Stmt::DropFunction { .. } => unreachable!("the kind of the statement is checked above"),
    };
    bound.map_err(|e| LimboError::ParseError(format!("error in {row_type} {bare_name}: {e}")))?;
    let rename_binding = resolver.rename_binding.take().expect("set above");
    let uses = rename_binding.uses.expect("set above").positions;
    positions.extend(uses);
    if positions.is_empty() && index_method.is_none() {
        return Ok(None);
    }
    let renamed = splice(&sqlite_sql, positions, &new_name, target.quote, &keep_names);
    let sql = if let (Some(using), Some(old)) = (index_method, target.column) {
        rename_in_with_clause(conn, &renamed, &using, old, new_name.stored)?
    } else if sqlite_sql == sql {
        renamed
    } else {
        let stmt = dialect.parse_table_sql_ast(&renamed)?;
        dialect.format_rewritten_table_sql(&stmt)?
    };
    Ok(Some(RenamedRow {
        sql,
        trigger_on_target,
    }))
}

/// The parts of a CREATE TRIGGER that name tables and columns.
struct TriggerSql<'a> {
    /// The table of the trigger, after ON.
    table: &'a ast::QualifiedName,
    event: &'a ast::TriggerEvent,
    when_clause: Option<&'a ast::Expr>,
    commands: &'a [ast::TriggerCmd],
}

/// The table that a rename changes, or its column `column`.
struct RenamedTable<'a> {
    rules: &'static dyn crate::schema::ident::IdentRules,
    namespace: NamespaceRef,
    /// The normalized name of the table, without its namespace.
    name: &'a str,
    /// The normalized old name of the renamed column.
    column: Option<&'a str>,
}

impl RenamedTable<'_> {
    /// Whether the table `name` of `namespace` is the renamed table.
    fn is(&self, namespace: NamespaceRef, name: &str) -> bool {
        namespace == self.namespace && normalize_ident(self.rules, name) == self.name
    }

    /// The positions of the names in `names` that name the renamed column.
    fn column_names<'n>(&self, names: impl IntoIterator<Item = &'n ast::Name>) -> Vec<u32> {
        let column = self.column.expect("a column rename");
        let names = names.into_iter();
        names
            .filter(|name| normalize_ident(self.rules, name.as_str()) == column)
            .map(ast::Name::pos)
            .collect()
    }
}

/// The names that a trigger gives by name outside expressions and that name
/// a renamed table or column, and whether the trigger is on the renamed table.
struct TriggerNames {
    positions: Vec<u32>,
    on_target: bool,
}

/// Binds `trigger` as SQLite's renameResolveTrigger does, in the trigger
/// scope of the caller. The binder reports the names in the expressions. For
/// a rename of `renamed`, the result has the names that SQLite's
/// renameColumnFunc and renameTableFunc find by name: the table of the
/// trigger, its UPDATE OF columns, and the target columns of each INSERT,
/// UPDATE and upsert on the renamed table. SQLite finds the target tables of
/// the commands by name too, but here the binder reports them, because a
/// command names its target in the FROM clause of the SELECT that binds it.
fn bind_trigger(
    trigger: &TriggerSql,
    namespace: NamespaceRef,
    renamed: Option<&RenamedTable>,
    resolver: &Resolver,
    conn: &Arc<Connection>,
) -> Result<TriggerNames> {
    let mut positions = Vec::new();
    // SQLite's sqlite3BeginTrigger finds the table of the trigger.
    let on = trigger.table;
    // The row names a table of another namespace than the root by its
    // stored name, in the database of the trigger, as the schema load reads
    // it.
    let supports_namespaces = conn.dialect().supports_namespaces();
    let (on_id, on_name) = demangle_name(supports_namespaces, on.name.as_str());
    let on_namespace = if on_id.is_root() {
        resolver.resolve_queried_table(on)?
    } else {
        NamespaceRef {
            database_id: namespace.database_id,
            id: on_id,
        }
    };
    let on_table = resolver.with_schema(on_namespace.database_id, |s| {
        match s.get_btree_table(on_namespace.id, on_name) {
            Some(table) => Some((table, false)),
            // Turso cannot create an INSTEAD OF trigger, but a database that
            // SQLite wrote can have one. Its NEW and OLD have the columns of
            // the view, as SQLite's sqlite3ViewGetColumnNames gives them.
            None => s.get_view(on_namespace.id, on_name).map(|view| {
                let table = BTreeTable::new(
                    conn.ident_rules(),
                    0,
                    view.name.clone(),
                    crate::alloc::vec![],
                    view.columns.clone(),
                    BTreeCharacteristics::HAS_ROWID,
                    crate::alloc::vec![],
                    crate::alloc::vec![],
                    crate::alloc::vec![],
                    None,
                );
                (Arc::new(table), true)
            }),
        }
    });
    let Some((on_table, on_view)) = on_table else {
        bail_parse_error!("no such table: {}", table_name_for_error(on));
    };
    // The renamed table when `namespace` and `name` name it.
    let renamed_table =
        |namespace, name: &str| renamed.filter(|renamed| renamed.is(namespace, name));
    // For RENAME TO, SQLite finds the target of an INSERT, UPDATE or DELETE
    // in the database of the renamed table (sqlite3LocateTable with zDb in
    // renameTableFunc). So a temp table with the same name does not hide the
    // renamed table there, as it does when the trigger runs.
    let renamed_target = |namespace: NamespaceRef, name: &ast::Name| {
        renamed.filter(|renamed| {
            let namespace = match renamed.column {
                None => NamespaceRef {
                    database_id: renamed.namespace.database_id,
                    id: namespace.id,
                },
                Some(_) => namespace,
            };
            renamed.is(namespace, name.as_str())
        })
    };
    let on_renamed = renamed_table(on_namespace, on_name);
    match (on_renamed, trigger.event) {
        (Some(renamed), _) if renamed.column.is_none() => positions.push(on.name.pos()),
        (Some(renamed), ast::TriggerEvent::UpdateOf(columns)) => {
            positions.extend(renamed.column_names(columns))
        }
        _ => {}
    }

    // NEW.x and OLD.x become parameters, as when the trigger runs. The
    // binder does not see them, so they are reported here.
    let column_types =
        column_custom_type_names(on_table.columns(), on_table.is_strict, resolver.schema());
    let on_table_ref = Table::BTree(on_table.clone());
    let mut parameters = 0;
    let mut replace = |row: TriggerRow, column: TriggerRowColumn, name: &ast::Name| {
        if !row.exists_for(trigger.event) {
            return Err(row.not_available_error());
        }
        // SQLite binds NEW.rowid to the INTEGER PRIMARY KEY.
        let named = match column {
            TriggerRowColumn::Column(index) => Some(index),
            TriggerRowColumn::RowId => on_table.get_rowid_alias_column().map(|(index, _)| index),
            TriggerRowColumn::Missing => None,
        };
        // A column of a view is not a column of the renamed table.
        if let Some(index) = named.filter(|_| !on_view) {
            resolver.note_name_use(name.pos(), on_namespace, &on_table_ref, Some(index));
        }
        let index = |_| {
            parameters += 1;
            NonZero::new(parameters).expect("the count is above 0")
        };
        trigger_row_parameter(&on_table, &column_types, column, name, row, index).map(Some)
    };
    let mut row_names = TriggerRowNames {
        table: &on_table,
        replace: &mut replace,
    };

    if let Some(when) = trigger.when_clause {
        let mut when = when.clone();
        row_names.expr(&mut when)?;
        let columns = vec![ast::ResultColumn::Expr(Box::new(when), None)];
        bind_only(select_from(columns, None, None), resolver, conn)?;
    }
    for command in trigger.commands {
        // The trigger scope finds a target without a database name in the
        // database of the trigger, so it needs no database name here.
        let stmt = row_names.command_to_stmt(command, None, None)?;
        match *stmt {
            Stmt::Select(select) => bind_only(select, resolver, conn)?,
            Stmt::Insert {
                with: _with,
                or_conflict: _or_conflict,
                tbl_name,
                columns,
                body: ast::InsertBody::Select(select, upsert),
                returning,
                overriding_system_value: _overriding_system_value,
            } => {
                assert!(
                    returning.is_empty(),
                    "the parser refuses RETURNING in a trigger"
                );
                bind_only(select, resolver, conn)?;
                let target =
                    bind_command_target(&tbl_name, Vec::new(), None, None, resolver, conn)?;
                let renamed = renamed_target(target.0, &tbl_name.name);
                if renamed.is_some_and(|r| r.column.is_none()) {
                    positions.push(tbl_name.name.pos());
                }
                if let Some(renamed) = renamed.filter(|r| r.column.is_some()) {
                    positions.extend(renamed.column_names(&columns));
                    let sets = std::iter::successors(upsert.as_deref(), |u| u.next.as_deref())
                        .filter_map(|u| match &u.do_clause {
                            ast::UpsertDo::Set { sets, .. } => Some(sets),
                            ast::UpsertDo::Nothing => None,
                        });
                    positions
                        .extend(renamed.column_names(sets.flatten().flat_map(|s| &s.col_names)));
                }
                if let (Some(mut upsert), Some(table)) = (upsert, target.1) {
                    bind_upsert(&mut upsert, target.0, &table, resolver, conn)?;
                }
            }
            Stmt::Update(ast::Update {
                with: _with,
                or_conflict: _or_conflict,
                tbl_name,
                indexed: _indexed,
                mut sets,
                from,
                where_clause,
                returning: _returning,
            }) => {
                // SQLite binds the SET values as the result columns of a
                // SELECT, so that their names are bound against the target
                // and the FROM tables, but not the WHERE of that SELECT.
                // The WHERE has no result column aliases here, so one SELECT
                // binds both.
                let mut values = Vec::new();
                for set in &mut sets {
                    bind_set_expr(&mut set.expr, &mut |value| {
                        values.push(ast::ResultColumn::Expr(Box::new(value.clone()), None));
                        Ok(())
                    })?;
                }
                let target =
                    bind_command_target(&tbl_name, values, from, where_clause, resolver, conn)?;
                let renamed = renamed_target(target.0, &tbl_name.name);
                if renamed.is_some_and(|r| r.column.is_none()) {
                    positions.push(tbl_name.name.pos());
                }
                if let Some(renamed) = renamed.filter(|r| r.column.is_some()) {
                    positions.extend(renamed.column_names(sets.iter().flat_map(|s| &s.col_names)));
                }
            }
            Stmt::Delete {
                with: _with,
                tbl_name,
                indexed: _indexed,
                where_clause,
                returning: _returning,
                truncate: _truncate,
            } => {
                let target =
                    bind_command_target(&tbl_name, Vec::new(), None, where_clause, resolver, conn)?;
                let renamed = renamed_target(target.0, &tbl_name.name);
                if renamed.is_some_and(|r| r.column.is_none()) {
                    positions.push(tbl_name.name.pos());
                }
            }
            _ => unreachable!("a trigger command is an INSERT, UPDATE, DELETE or SELECT"),
        }
    }
    Ok(TriggerNames {
        positions,
        on_target: on_renamed.is_some(),
    })
}

/// Binds `SELECT <columns> FROM <target>, <from> WHERE <where_clause>`, as
/// SQLite's renameResolveTrigger binds a SELECT on the tables that
/// sqlite3TriggerStepSrc gives for a command. Gives the namespace of the
/// target, and the target when it is a table.
fn bind_command_target(
    target: &ast::QualifiedName,
    columns: Vec<ast::ResultColumn>,
    from: Option<ast::FromClause>,
    where_clause: Option<Box<ast::Expr>>,
    resolver: &Resolver,
    conn: &Arc<Connection>,
) -> Result<(NamespaceRef, Option<Arc<Table>>)> {
    let mut joins = Vec::new();
    if let Some(from) = from {
        joins.push(ast::JoinedSelectTable {
            operator: ast::JoinOperator::Comma,
            table: from.select,
            constraint: None,
        });
        joins.extend(from.joins);
    }
    let from = ast::FromClause {
        select: Box::new(ast::SelectTable::Table(target.clone(), None, None)),
        joins,
    };
    bind_only(
        select_from(columns, Some(from), where_clause),
        resolver,
        conn,
    )?;
    let namespace = resolver.resolve_queried_table(target)?;
    let table = resolver.with_schema(namespace.database_id, |s| {
        s.get_table(namespace.id, target.name.as_str())
    });
    Ok((namespace, table))
}

/// `SELECT <columns> FROM <from> WHERE <where_clause>`. With no `columns`
/// it is `SELECT *`, as SQLite's sqlite3SelectNew makes it.
fn select_from(
    mut columns: Vec<ast::ResultColumn>,
    from: Option<ast::FromClause>,
    where_clause: Option<Box<ast::Expr>>,
) -> ast::Select {
    if columns.is_empty() {
        columns.push(ast::ResultColumn::Star);
    }
    ast::Select {
        with: None,
        body: ast::SelectBody {
            select: ast::OneSelect::Select {
                distinctness: None,
                columns,
                from,
                where_clause,
                group_by: None,
                window_clause: Vec::new(),
            },
            compounds: Vec::new(),
        },
        order_by: Vec::new(),
        limit: None,
    }
}

/// Binds each arm of `upsert`, an upsert of an INSERT on `table` of
/// `namespace`, as an INSERT binds it.
fn bind_upsert(
    upsert: &mut ast::Upsert,
    namespace: NamespaceRef,
    table: &Table,
    resolver: &Resolver,
    conn: &Arc<Connection>,
) -> Result<()> {
    let mut program = ProgramBuilder::new(
        QueryMode::Normal,
        conn.ident_rules(),
        None,
        ProgramBuilderOpts::new(1, 32, 2),
    );
    let scope = BindScope::default();
    let mut arm = Some(upsert);
    while let Some(upsert) = arm {
        let mut tables = upsert_target_tables(namespace, table, None);
        if let Some(index) = &upsert.index {
            bind_upsert_target(&mut program, conn, resolver, &scope, &mut tables, index)?;
        }
        if let ast::UpsertDo::Set { sets, where_clause } = &mut upsert.do_clause {
            let (mut tables, excluded) = do_update_tables(&mut program, &tables, None);
            let pseudo_tables = [excluded];
            let query = QueryBindContext::default();
            let set_scope = do_update_set_scope(&scope, &query, &pseudo_tables);
            let mut bind = |expr: &mut ast::Expr, scope: &BindScope| {
                let tables = Some(&mut tables);
                bind_names_and_subqueries(expr, tables, scope, resolver, &mut program, conn)
            };
            for set in sets.iter_mut() {
                bind_set_expr(&mut set.expr, &mut |expr| bind(expr, &set_scope))?;
            }
            if let Some(where_clause) = where_clause {
                bind(where_clause, &set_scope.in_clause(SubqueryOrigin::DmlWhere))?;
            }
        }
        arm = upsert.next.as_deref_mut();
    }
    Ok(())
}

/// Binds `select` as SQLite's sqlite3SelectPrep does. The subqueries are not
/// planned, because SQLite makes some checks, such as the width of an IN
/// subquery, only in code generation.
fn bind_only(select: ast::Select, resolver: &Resolver, conn: &Arc<Connection>) -> Result<()> {
    let mut program = ProgramBuilder::new(
        QueryMode::Normal,
        conn.ident_rules(),
        None,
        ProgramBuilderOpts::new(1, 32, 2),
    );
    let destination = QueryDestination::ResultRows;
    let plan = bind_select_plan(
        select,
        resolver,
        &mut program,
        &[],
        &BindScope::default(),
        destination,
        conn,
    );
    plan.map(|_| ())
}

/// A resolver that binds the statements of the schema rows of `conn`.
pub(super) fn schema_resolver<'a>(
    conn: &'a Arc<Connection>,
    main_schema: &'a Schema,
    syms: &'a SymbolTable,
    qualifiers: &'a Qualifiers,
) -> Resolver<'a> {
    Resolver::new(
        main_schema,
        conn.database_schemas(),
        &conn.temp.database,
        conn.attached_databases(),
        qualifiers,
        syms,
        conn.experimental_custom_types_enabled(),
        DoubleQuotedDml::Enabled,
        conn.dialect(),
        None,
        RoleId::SUPERUSER,
        StatementOrigin::InternalHelper,
    )
}

/// The new name of a rename, in the two forms that a row can write it.
struct NewName<'a> {
    /// The name as the schema stores it, with the namespace of a table.
    stored: &'a str,
    /// The name without the namespace of a table.
    bare: &'a str,
}

/// `sql` with the new name in place of the name at each of `positions`, as
/// SQLite's renameEditSql writes it. A name that is a stored name with a
/// namespace gets the stored new name, and another name gets the bare new
/// name. With `quote`, the new name is in double quotes even where the old
/// one was bare. A name at one of `keep_names` also gets `AS <old name>`
/// after it.
fn splice(
    sql: &str,
    positions: impl IntoIterator<Item = u32>,
    new_name: &NewName,
    quote: bool,
    keep_names: &[u32],
) -> String {
    let mut positions: Vec<u32> = positions.into_iter().collect();
    positions.sort_unstable();
    positions.dedup();
    let mut out = String::with_capacity(sql.len());
    let mut done = 0;
    for pos in positions {
        // A name of a rename parse has a position, as `pos` is the offset + 1.
        assert!(pos > 0, "a name without a position in a rename parse");
        let span = name_token_span(sql.as_bytes(), pos as usize - 1);
        out.push_str(&sql[done..span.start]);
        let old_name = ast::Name::from_string(&sql[span.clone()]);
        let new_name = if demangle_name(true, old_name.as_str()).0.is_root() {
            new_name.bare
        } else {
            new_name.stored
        };
        let quoted = format!("\"{}\"", new_name.replace('"', "\"\""));
        // SQLite writes the name bare only when the statement and the old
        // name were bare (sqlite3IsIdChar). Before a `"` it adds a space, so
        // that the two quotes do not read as one escaped quote.
        if !quote && is_id_char(sql.as_bytes()[span.start]) {
            out.push_str(new_name);
        } else {
            out.push_str(&quoted);
            if sql.as_bytes().get(span.end) == Some(&b'"') {
                out.push(' ');
            }
        }
        if keep_names.contains(&pos) {
            out.push_str(" AS ");
            out.push_str(&sql[span.clone()]);
        }
        done = span.end;
    }
    out.push_str(&sql[done..]);
    out
}

/// Collects the position of each result column that is a column name
/// without an alias: the name is also the name of the result column.
struct BareResultColumns<'a>(&'a mut Vec<u32>);

impl AstVisitor for BareResultColumns<'_> {
    fn expr(&mut self, _expr: &ast::Expr) -> Result<WalkControl> {
        Ok(WalkControl::Continue)
    }

    fn result_column(&mut self, column: &ast::ResultColumn) {
        let ast::ResultColumn::Expr(expr, alias) = column else {
            return;
        };
        if alias.as_ref().is_none_or(|alias| !alias.is_explicit()) {
            if let ast::Expr::Id(name)
            | ast::Expr::Qualified(_, name)
            | ast::Expr::DoublyQualified(_, _, name) = expr.as_ref()
            {
                self.0.push(name.pos());
            }
        }
    }
}

/// `sql`, an index of the index method `using`, with the column `old` named
/// `new` in its WITH parameters too. SQLite has no index methods. The
/// parameters can name a column in a string, which has no name position.
fn rename_in_with_clause(
    conn: &Arc<Connection>,
    sql: &str,
    using: &ast::Name,
    old: &str,
    new: &str,
) -> Result<String> {
    let Some(Cmd::Stmt(mut stmt)) = conn.dialect().parse_internal(sql)?.0 else {
        unreachable!("the index text was parsed before");
    };
    let Stmt::CreateIndex { with_clause, .. } = &mut stmt else {
        unreachable!("the index text was parsed before");
    };
    let syms = conn.syms.read();
    let method = syms.index_methods.get(using.as_str()).ok_or_else(|| {
        LimboError::InternalError(format!("index method {using} not found during ALTER TABLE"))
    })?;
    method.rename_column_in_with_clause(with_clause, old, new)?;
    Ok(stmt.to_string())
}

/// The byte range of the name token at `start` in `sql`, its quotes
/// included. Core does not link the lexer, and a name token is one of these
/// forms.
pub(super) fn name_token_span(sql: &[u8], start: usize) -> std::ops::Range<usize> {
    let end = match sql[start] {
        // A `]` cannot be escaped in a bracket-quoted name, but a valid
        // statement has no `]]` after one, so one loop reads both forms.
        open @ (b'[' | b'"' | b'`' | b'\'') => {
            let close = if open == b'[' { b']' } else { open };
            let mut end = start + 1;
            loop {
                if sql[end] == close && sql.get(end + 1) == Some(&close) {
                    end += 2;
                } else if sql[end] == close {
                    break end + 1;
                } else {
                    end += 1;
                }
            }
        }
        _ => start + sql[start..].iter().take_while(|&&b| is_id_char(b)).count(),
    };
    start..end
}

/// Whether SQLite's sqlite3IsIdChar holds for `byte`: it can be in a bare
/// name.
fn is_id_char(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'$' | 0x80..)
}

#[cfg(test)]
#[path = "alter_rename_tests.rs"]
mod tests;
