use crate::ast::{self, QualifiedName};
use crate::dialect::{CatalogCmd, CmdContext, CreateTrigger, Dialect, DropTrigger};
use crate::namespace::is_reserved_object_name;
use crate::namespace::NamespaceRef;
use crate::schema::Table;
use crate::sync::Arc;
use crate::translate::emitter::Resolver;
use crate::translate::trigger_exec::{assigned_column, trigger_assignment};
use crate::translate::ProgramBuilder;
use crate::translate::ProgramBuilderOpts;
use crate::util::{escape_sql_string_literal, normalize_ident};
use crate::vdbe::insn::{Cookie, Insn};
use crate::{bail_parse_error, Connection, Result};

/// Reconstruct SQL string from CREATE TRIGGER AST
#[expect(clippy::too_many_arguments)]
pub(crate) fn create_trigger_to_sql(
    temporary: bool,
    if_not_exists: bool,
    trigger_name: &QualifiedName,
    time: Option<ast::TriggerTime>,
    event: &ast::TriggerEvent,
    tbl_name: &QualifiedName,
    for_each_row: bool,
    when_clause: Option<&ast::Expr>,
    commands: &[ast::TriggerCmd],
) -> String {
    let mut sql = String::new();
    sql.push_str("CREATE");
    if temporary {
        sql.push_str(" TEMP");
    }
    sql.push_str(" TRIGGER");
    if if_not_exists {
        sql.push_str(" IF NOT EXISTS");
    }
    sql.push(' ');
    sql.push_str(&trigger_name.name.as_ident());
    sql.push(' ');

    if let Some(t) = time {
        match t {
            ast::TriggerTime::Before => sql.push_str("BEFORE "),
            ast::TriggerTime::After => sql.push_str("AFTER "),
            ast::TriggerTime::InsteadOf => sql.push_str("INSTEAD OF "),
        }
    }

    match event {
        ast::TriggerEvent::Delete => sql.push_str("DELETE"),
        ast::TriggerEvent::Insert => sql.push_str("INSERT"),
        ast::TriggerEvent::Update => sql.push_str("UPDATE"),
        ast::TriggerEvent::UpdateOf(cols) => {
            sql.push_str("UPDATE OF ");
            for (i, col) in cols.iter().enumerate() {
                if i > 0 {
                    sql.push_str(", ");
                }
                sql.push_str(&col.as_ident());
            }
        }
    }

    sql.push_str(" ON ");
    if let Some(ref db_name) = tbl_name.namespace {
        sql.push_str(&db_name.as_ident());
        sql.push('.');
    }
    sql.push_str(&tbl_name.name.as_ident());
    if for_each_row {
        sql.push_str(" FOR EACH ROW");
    }

    if let Some(when) = when_clause {
        sql.push_str(" WHEN ");
        sql.push_str(&when.to_string());
    }

    sql.push_str(" BEGIN");
    for cmd in commands {
        sql.push(' ');
        sql.push_str(&cmd.to_string());
        sql.push(';');
    }
    sql.push_str(" END");

    sql
}

/// Translate CREATE TRIGGER statement
#[expect(clippy::too_many_arguments)]
pub fn translate_create_trigger(
    trigger_name: QualifiedName,
    resolver: &Resolver,
    temporary: bool,
    if_not_exists: bool,
    time: Option<ast::TriggerTime>,
    event: &ast::TriggerEvent,
    tbl_name: QualifiedName,
    for_each_row: bool,
    connection: &Arc<Connection>,
    program: &mut ProgramBuilder,
    commands: &[ast::TriggerCmd],
    when_clause: Option<&ast::Expr>,
) -> Result<()> {
    let normalized_trigger_name =
        normalize_ident(resolver.schema().ident_rules(), trigger_name.name.as_str());
    if is_reserved_object_name(
        resolver.catalog.dialect.supports_namespaces(),
        &normalized_trigger_name,
    ) && !connection.is_nested_stmt()
    {
        bail_parse_error!(
            "Object name reserved for internal use: {}",
            trigger_name.name.as_str()
        );
    }
    let normalized_table_name =
        normalize_ident(resolver.schema().ident_rules(), tbl_name.name.as_str());
    let namespace =
        resolve_create_trigger_namespace(resolver, &trigger_name, &tbl_name, temporary)?;
    let database_id = namespace.database_id;
    let target_table_namespace = if temporary {
        // A temp trigger's target table can be in any schema.
        resolver.resolve_existing_table(&tbl_name)?
    } else if tbl_name.namespace.is_some() {
        resolver.resolve_namespace(&tbl_name)?
    } else {
        namespace
    };
    let target_table_database_id = target_table_namespace.database_id;
    let trigger_name_in_sql = QualifiedName {
        namespace: trigger_name.namespace.clone(),
        name: resolver.name_in_sql(namespace, &trigger_name.name),
        alias: None,
    };
    let tbl_name_in_sql = if target_table_namespace.id.is_root() {
        tbl_name.clone()
    } else {
        QualifiedName {
            namespace: None,
            name: resolver.name_in_sql(target_table_namespace, &tbl_name.name),
            alias: None,
        }
    };
    let sql = create_trigger_to_sql(
        temporary,
        if_not_exists,
        &trigger_name_in_sql,
        time,
        event,
        &tbl_name_in_sql,
        for_each_row,
        when_clause,
        commands,
    );
    // Temp triggers are allowed to reference tables in other databases.
    if target_table_database_id != database_id && database_id != crate::TEMP_DB_ID {
        let table_db_name = tbl_name
            .namespace
            .as_ref()
            .map(|db_name| db_name.as_str().to_string())
            .or_else(|| resolver.namespace_name(target_table_database_id))
            .unwrap_or_else(|| "main".to_string());
        bail_parse_error!(
            "trigger {} cannot reference objects in database {}",
            normalized_trigger_name,
            table_db_name
        );
    }

    let schema_cookie = resolver.with_schema(database_id, |s| s.schema_version);
    program.begin_write_on_database(database_id, schema_cookie)?;
    program.begin_write_operation()?;

    // Temp-backed triggers follow SQLite's looser name-resolution rules and may
    // access objects across schemas. Ordinary triggers stay schema-local.
    if database_id != crate::TEMP_DB_ID {
        validate_trigger_no_cross_db_refs(
            resolver,
            database_id,
            &normalized_trigger_name,
            commands,
            when_clause,
        )?;
    }

    if crate::schema::is_system_table(&normalized_table_name) {
        bail_parse_error!("cannot create trigger on system table");
    }

    // Check if trigger already exists
    if resolver.with_schema(database_id, |s| {
        s.get_trigger(namespace.id, &normalized_trigger_name)
            .is_some()
    }) {
        if if_not_exists {
            return Ok(());
        }
        bail_parse_error!(
            "trigger {} already exists",
            crate::util::identifier_token_for_error(&trigger_name.name)
        );
    }

    if time
        .as_ref()
        .is_some_and(|t| *t == ast::TriggerTime::InsteadOf)
    {
        bail_parse_error!("INSTEAD OF triggers are not supported yet");
    }

    // SQLite allows only INSTEAD OF triggers on views (sqlite3BeginTrigger in
    // trigger.c). A materialized view's storage is registered as a table, so
    // check for views before the table lookup.
    if resolver.with_schema(target_table_database_id, |s| {
        s.get_view(target_table_namespace.id, &normalized_table_name)
            .is_some()
            || s.materialized_view_exists(target_table_namespace.id, &normalized_table_name)
    }) {
        let time = match time.as_ref() {
            Some(ast::TriggerTime::After) => "AFTER",
            _ => "BEFORE",
        };
        bail_parse_error!(
            "cannot create {time} trigger on view: {}",
            tbl_name.name.as_str()
        );
    }

    // Verify the table exists (use the table's database, not the trigger's).
    let table = resolver.with_schema(target_table_database_id, |s| {
        s.get_table(target_table_namespace.id, &normalized_table_name)
    });
    let Some(table) = table else {
        // SQLite qualifies a non-temp trigger's missing target table with its
        // database ("no such table: main.t1"); temp triggers report the name
        // as the user wrote it.
        if temporary {
            bail_parse_error!(
                "no such table: {}",
                crate::util::table_name_for_error(&tbl_name)
            );
        }
        let db_name = resolver
            .namespace_name(target_table_database_id)
            .unwrap_or_else(|| "main".to_string());
        bail_parse_error!("no such table: {}.{}", db_name, tbl_name.name.as_str());
    };
    if table.virtual_table().is_some() {
        bail_parse_error!("cannot create triggers on virtual tables");
    }
    validate_trigger_assignments(
        time,
        event,
        &table,
        commands,
        resolver.catalog.dialect.as_ref(),
    )?;

    let opts = ProgramBuilderOpts::new(1, 30, 1);
    program.extend(&opts);

    let cmd_context = CmdContext::new(connection, resolver, database_id);
    resolver.catalog.dialect.catalog().emit(
        program,
        &cmd_context,
        &CatalogCmd::CreateTrigger(CreateTrigger {
            namespace: namespace.id,
            name: trigger_name.name.as_str(),
            table_namespace: target_table_namespace,
            table: tbl_name.name.as_str(),
            sql: &sql,
        }),
    )?;

    // Update schema version
    let schema_version = resolver.with_schema(database_id, |s| s.schema_version);
    program.emit_insn(Insn::SetCookie {
        db: database_id,
        cookie: Cookie::SchemaVersion,
        value: (schema_version + 1) as i32,
        p5: 0,
    });

    // Parse schema to load the new trigger
    // The row of the trigger has the name as the statement wrote it.
    let escaped_trigger_name =
        escape_sql_string_literal(&resolver.mangle_name(namespace, trigger_name.name.as_str()));
    program.emit_insn(Insn::ParseSchema {
        db: database_id,
        where_clause: Some(format!(
            "name = '{escaped_trigger_name}' AND type = 'trigger'"
        )),
        trigger_target_database_id: (temporary && tbl_name.namespace.is_none())
            .then_some(target_table_database_id),
    });

    Ok(())
}

/// Checks the assignments to NEW in the commands of a trigger. Only a BEFORE
/// INSERT or BEFORE UPDATE trigger can set a column of NEW, and only a column
/// that is not the rowid and not a generated column.
fn validate_trigger_assignments(
    time: Option<ast::TriggerTime>,
    event: &ast::TriggerEvent,
    table: &Table,
    commands: &[ast::TriggerCmd],
    dialect: &dyn Dialect,
) -> Result<()> {
    for command in commands {
        let Some((column, _)) = trigger_assignment(command, dialect) else {
            continue;
        };
        let is_before = matches!(time, None | Some(ast::TriggerTime::Before));
        let has_new = matches!(
            event,
            ast::TriggerEvent::Insert | ast::TriggerEvent::Update | ast::TriggerEvent::UpdateOf(_)
        );
        if !is_before || !has_new {
            bail_parse_error!(
                "only a BEFORE INSERT or UPDATE trigger can set NEW.{}",
                column.as_str()
            );
        }
        let table = table.btree().expect(
            "CREATE TRIGGER refuses a view and a virtual table before it checks the commands",
        );
        let (_, table_column) = assigned_column(&table, &column)?;
        if table_column.is_rowid_alias() {
            bail_parse_error!("a trigger cannot set the rowid NEW.{}", column.as_str());
        }
        if table_column.is_generated() {
            bail_parse_error!(
                "a trigger cannot set the generated column NEW.{}",
                column.as_str()
            );
        }
    }
    Ok(())
}

fn resolve_create_trigger_namespace(
    resolver: &Resolver,
    trigger_name: &QualifiedName,
    tbl_name: &QualifiedName,
    temporary: bool,
) -> Result<NamespaceRef> {
    // TEMP triggers always live in the temp schema.
    if temporary {
        return Ok(NamespaceRef::root_of(crate::TEMP_DB_ID));
    }
    if trigger_name.namespace.is_some() {
        return resolver.resolve_namespace(trigger_name);
    }

    // An unqualified trigger name goes with its table: into the namespace
    // of a table of the main database, into temp for a temp table. SQLite
    // stores a trigger on an attached database's table in main.
    let table = resolver.resolve_existing_table(tbl_name)?;
    match table.database_id {
        crate::TEMP_DB_ID => Ok(NamespaceRef::root_of(crate::TEMP_DB_ID)),
        crate::MAIN_DB_ID => Ok(table),
        _ => Ok(NamespaceRef::root_of(crate::MAIN_DB_ID)),
    }
}

/// Validate that no table or expression reference in a trigger body points to a
/// database other than the trigger's own database. SQLite forbids this with:
///   "trigger X cannot reference objects in database Y"
fn validate_trigger_no_cross_db_refs(
    resolver: &Resolver,
    trigger_db_id: usize,
    trigger_name: &str,
    commands: &[ast::TriggerCmd],
    when_clause: Option<&ast::Expr>,
) -> Result<()> {
    let ctx = CrossDbCheckCtx {
        resolver,
        trigger_db_id,
        trigger_name,
    };

    if let Some(when) = when_clause {
        ctx.check_expr(when)?;
    }

    for cmd in commands {
        match cmd {
            ast::TriggerCmd::Insert { select, .. } => {
                ctx.check_select(select)?;
            }
            ast::TriggerCmd::Update {
                sets,
                from,
                where_clause,
                ..
            } => {
                for set in sets {
                    ctx.check_expr(&set.expr)?;
                }
                if let Some(from) = from {
                    ctx.check_from_clause(from)?;
                }
                if let Some(wc) = where_clause {
                    ctx.check_expr(wc)?;
                }
            }
            ast::TriggerCmd::Delete { where_clause, .. } => {
                if let Some(wc) = where_clause {
                    ctx.check_expr(wc)?;
                }
            }
            ast::TriggerCmd::Select(select) => {
                ctx.check_select(select)?;
            }
        }
    }

    Ok(())
}

struct CrossDbCheckCtx<'a> {
    resolver: &'a Resolver<'a>,
    trigger_db_id: usize,
    trigger_name: &'a str,
}

impl CrossDbCheckCtx<'_> {
    fn check_qname(&self, qn: &QualifiedName) -> Result<()> {
        if let Some(ref db_name) = qn.namespace {
            let resolved = self.resolver.resolve_namespace(qn)?;
            if resolved.database_id != self.trigger_db_id {
                bail_parse_error!(
                    "trigger {} cannot reference objects in database {}",
                    self.trigger_name,
                    db_name
                );
            }
        }
        Ok(())
    }

    /// Check an expression tree for cross-database references.
    /// Descends into subqueries that walk_expr skips.
    /// Note: DoublyQualified expressions (e.g. aux.table.column) are NOT checked
    /// here — they are column references, not table references. SQLite allows them
    /// at CREATE TRIGGER time and only rejects them at runtime as "no such column".
    fn check_expr(&self, expr: &ast::Expr) -> Result<()> {
        use crate::translate::expr::WalkControl;
        crate::translate::expr::walk_expr(expr, &mut |e| -> Result<WalkControl> {
            match e {
                // walk_expr doesn't descend into subqueries, so handle them here
                ast::Expr::Exists(select) | ast::Expr::Subquery(select) => {
                    self.check_select(select)?;
                }
                ast::Expr::InSelect {
                    rhs,
                    lhs: _lhs,
                    not: _not,
                } => {
                    self.check_select(rhs)?;
                }
                // walk_expr visits lhs and args, but not the table name
                ast::Expr::InTable {
                    rhs,
                    lhs: _lhs,
                    not: _not,
                    args: _args,
                } => {
                    self.check_qname(rhs)?;
                }
                ast::Expr::Between { .. }
                | ast::Expr::Binary(..)
                | ast::Expr::Register { .. }
                | ast::Expr::AggregateOfEnclosingQuery { .. }
                | ast::Expr::Case { .. }
                | ast::Expr::Cast { .. }
                | ast::Expr::Collate(..)
                | ast::Expr::DoublyQualified(..)
                | ast::Expr::FieldAccess { .. }
                | ast::Expr::FunctionCall { .. }
                | ast::Expr::FunctionCallStar { .. }
                | ast::Expr::TypedCall { .. }
                | ast::Expr::MergedColumn(..)
                | ast::Expr::Id(..)
                | ast::Expr::Column { .. }
                | ast::Expr::RowId { .. }
                | ast::Expr::InList { .. }
                | ast::Expr::IsNull(..)
                | ast::Expr::BooleanTest { .. }
                | ast::Expr::Like { .. }
                | ast::Expr::Literal(..)
                | ast::Expr::TypedConst { .. }
                | ast::Expr::Name(..)
                | ast::Expr::NotNull(..)
                | ast::Expr::Parenthesized(..)
                | ast::Expr::Qualified(..)
                | ast::Expr::Raise(..)
                | ast::Expr::Unary(..)
                | ast::Expr::Parameter(..)
                | ast::Expr::SubqueryResult { .. }
                | ast::Expr::Default
                | ast::Expr::Array { .. }
                | ast::Expr::Subscript { .. } => {}
            }
            Ok(WalkControl::Continue)
        })?;
        Ok(())
    }

    fn check_select(&self, select: &ast::Select) -> Result<()> {
        check_select_table_refs(select, &|qn| self.check_qname(qn), &|e| self.check_expr(e))
    }

    fn check_from_clause(&self, from: &ast::FromClause) -> Result<()> {
        check_from_clause_refs(from, &|qn| self.check_qname(qn), &|e| self.check_expr(e))
    }
}

fn check_select_table_refs(
    select: &ast::Select,
    check_qname: &dyn Fn(&QualifiedName) -> Result<()>,
    check_expr: &dyn Fn(&ast::Expr) -> Result<()>,
) -> Result<()> {
    // Check CTEs
    if let Some(with) = &select.with {
        for cte in &with.ctes {
            check_select_table_refs(&cte.select, check_qname, check_expr)?;
        }
    }

    check_one_select_refs(&select.body.select, check_qname, check_expr)?;

    for compound in &select.body.compounds {
        check_one_select_refs(&compound.select, check_qname, check_expr)?;
    }

    // Check ORDER BY / LIMIT / OFFSET expressions
    for col in &select.order_by {
        check_expr(&col.expr)?;
    }
    if let Some(limit) = &select.limit {
        check_expr(&limit.expr)?;
        if let Some(offset) = &limit.offset {
            check_expr(offset)?;
        }
    }

    Ok(())
}

fn check_one_select_refs(
    one_select: &ast::OneSelect,
    check_qname: &dyn Fn(&QualifiedName) -> Result<()>,
    check_expr: &dyn Fn(&ast::Expr) -> Result<()>,
) -> Result<()> {
    match one_select {
        ast::OneSelect::Select {
            columns,
            from,
            where_clause,
            group_by,
            distinctness,
            ..
        } => {
            for expr in distinctness
                .iter()
                .flat_map(|distinctness| distinctness.exprs())
            {
                check_expr(expr)?;
            }
            for col in columns {
                if let ast::ResultColumn::Expr(expr, _) = col {
                    check_expr(expr)?;
                }
            }
            if let Some(from) = from {
                check_from_clause_refs(from, check_qname, check_expr)?;
            }
            if let Some(wc) = where_clause {
                check_expr(wc)?;
            }
            if let Some(gb) = group_by {
                for expr in &gb.exprs {
                    check_expr(expr)?;
                }
                if let Some(having) = &gb.having {
                    check_expr(having)?;
                }
            }
        }
        ast::OneSelect::Values(rows) => {
            for row in rows {
                for expr in row {
                    check_expr(expr)?;
                }
            }
        }
    }
    Ok(())
}

fn check_from_clause_refs(
    from: &ast::FromClause,
    check_qname: &dyn Fn(&QualifiedName) -> Result<()>,
    check_expr: &dyn Fn(&ast::Expr) -> Result<()>,
) -> Result<()> {
    check_select_table_ref(&from.select, check_qname, check_expr)?;
    for join in &from.joins {
        check_select_table_ref(&join.table, check_qname, check_expr)?;
        if let Some(ast::JoinConstraint::On(expr)) = &join.constraint {
            check_expr(expr)?;
        }
    }
    Ok(())
}

fn check_select_table_ref(
    table: &ast::SelectTable,
    check_qname: &dyn Fn(&QualifiedName) -> Result<()>,
    check_expr: &dyn Fn(&ast::Expr) -> Result<()>,
) -> Result<()> {
    match table {
        ast::SelectTable::Table(qname, ..) => {
            check_qname(qname)?;
        }
        ast::SelectTable::TableCall(qname, args, _) => {
            check_qname(qname)?;
            for arg in args {
                check_expr(arg)?;
            }
        }
        ast::SelectTable::Select { select, .. } => {
            check_select_table_refs(select, check_qname, check_expr)?;
        }
        ast::SelectTable::Sub(from, _) => {
            check_from_clause_refs(from, check_qname, check_expr)?;
        }
    }
    Ok(())
}

/// Translate DROP TRIGGER statement
pub fn translate_drop_trigger(
    resolver: &Resolver,
    trigger_name: &ast::QualifiedName,
    if_exists: bool,
    connection: &Arc<Connection>,
    program: &mut ProgramBuilder,
) -> Result<()> {
    let namespace = resolver.resolve_existing_trigger(trigger_name)?;
    let database_id = namespace.database_id;
    let schema_cookie = resolver.with_schema(database_id, |s| s.schema_version);
    program.begin_write_on_database(database_id, schema_cookie)?;
    program.begin_write_operation()?;
    let normalized_trigger_name =
        normalize_ident(resolver.schema().ident_rules(), trigger_name.name.as_str());

    // Check if trigger exists
    if resolver.with_schema(database_id, |s| {
        s.get_trigger(namespace.id, &normalized_trigger_name)
            .is_none()
    }) {
        if if_exists {
            return Ok(());
        }
        bail_parse_error!("no such trigger: {}", normalized_trigger_name);
    }

    let opts = ProgramBuilderOpts::new(1, 30, 1);
    program.extend(&opts);

    let cmd_context = CmdContext::new(connection, resolver, database_id);
    resolver.catalog.dialect.catalog().emit(
        program,
        &cmd_context,
        &CatalogCmd::DropTrigger(DropTrigger {
            namespace: namespace.id,
            name: &normalized_trigger_name,
        }),
    )?;

    // Update schema version
    let schema_version = resolver.with_schema(database_id, |s| s.schema_version);
    program.emit_insn(Insn::SetCookie {
        db: database_id,
        cookie: Cookie::SchemaVersion,
        value: (schema_version + 1) as i32,
        p5: 0,
    });

    program.emit_insn(Insn::DropTrigger {
        db: database_id,
        namespace: namespace.id,
        trigger_name: normalized_trigger_name,
    });

    Ok(())
}
