//! The SQLite frontend.
//!
//! [`SqliteDialect`] is the [`Dialect`] for SQLite: statements are SQLite
//! SQL and `sqlite_schema` rows are canonical SQLite text, parsed with the
//! SQLite parser.

mod expanded_sql;
mod trigger_body;

use std::sync::Arc;
use turso_core::ast::{self, CreateTableBody, Privilege, QualifiedName, Stmt};
use turso_core::dialect::{
    call_builtin_scalar, format_table_sql, parse_table_sql_ast, reject_postgres_table_sql,
    resolve_builtin_function, table_sql_for_replay, Catalog, ClauseKind, DialectFacts,
    DialectTyper, ExistsQuery, Refusal, Removal, ResultAliases, ScalarFuncContext, SqliteCatalog,
    TriggerCondition, UsingColumnProblem, Visibility, SQLITE_FACTS,
};
use turso_core::schema::{BTreeTable, ForeignKey, Schema, SqliteTriggerData, Trigger};
use turso_core::security::{policy::RowPolicy, roles::RoleId};
use turso_core::trigger_body::{FiringEvent, TriggerBodyBuilder};
use turso_core::{
    Connection, Dialect, DialectChecks, Func, LimboError, NamespaceId, OpenOptions, Register,
    Result, ScalarFunc, Value,
};
use turso_parser::parser::Parser;

pub use expanded_sql::expanded_sql;
pub use trigger_body::trigger_cmd_to_stmt;
pub use turso_core::dialect::{SQLITE_VERSION, SQLITE_VERSION_NUMBER};

/// The SQLite dialect.
pub struct SqliteDialect;

impl Dialect for SqliteDialect {
    fn table_triggers(
        &self,
        schema: &Schema,
        namespace: NamespaceId,
        table: &str,
        event: &FiringEvent<'_>,
    ) -> Vec<Arc<Trigger>> {
        // A SQLite database keeps its triggers in sqlite_schema.
        schema
            .get_triggers_for_table(namespace, table)
            .filter(|trigger| event.fires(&trigger.event))
            .cloned()
            .collect()
    }

    fn role_has_namespace_privilege(
        &self,
        _schema: &Schema,
        _namespace: NamespaceId,
        _role: RoleId,
        _privilege: ast::Privilege,
    ) -> bool {
        // SQLite has no namespaces that a role could be kept out of.
        true
    }

    fn compile_trigger_body(
        &self,
        _schema: &Schema,
        trigger: &Trigger,
        builder: &mut TriggerBodyBuilder<'_>,
    ) -> Result<()> {
        // A SQLite trigger runs its commands in their order.
        for command in &SqliteTriggerData::of(trigger).commands {
            let statement = trigger_cmd_to_stmt(command, builder);
            builder.append_statement(statement)?;
        }
        Ok(())
    }

    fn trigger_condition(
        &self,
        _schema: &Schema,
        _namespace: NamespaceId,
        _table: &BTreeTable,
        trigger: &Trigger,
    ) -> Result<Option<TriggerCondition>> {
        // As in SQLite's codeRowTrigger, the names of the condition are
        // resolved when the trigger fires, and not at CREATE TRIGGER.
        let when_clause = SqliteTriggerData::of(trigger).when_clause.clone();
        Ok(when_clause.map(TriggerCondition::Written))
    }

    fn ident_rules(&self) -> &'static dyn turso_core::schema::ident::IdentRules {
        turso_core::schema::ident::SqliteIdentRules::get()
    }

    fn name(&self) -> &'static str {
        "sqlite"
    }

    fn facts(&self) -> &DialectFacts {
        &SQLITE_FACTS
    }

    fn parse(&self, sql: &str) -> Result<(Option<ast::Cmd>, usize)> {
        self.parse_internal(sql)
    }

    fn parse_internal(&self, sql: &str) -> Result<(Option<ast::Cmd>, usize)> {
        let mut parser = Parser::new(sql.as_bytes());
        let cmd = parser.next_cmd()?;
        Ok((cmd, parser.offset()))
    }

    fn parse_internal_column_definition(&self, sql: &str) -> Result<ast::ColumnDefinition> {
        Ok(Parser::new(sql.as_bytes()).parse_column_definition(true)?)
    }

    fn get_internal_dialect(&self) -> Arc<dyn Dialect> {
        Arc::new(SqliteDialect)
    }

    fn checks(&self) -> &dyn DialectChecks {
        self
    }

    // SQLite types expressions during code generation, with the engine's rules.
    fn typer<'a>(&'a self, _schema: Option<&'a Schema>) -> Option<&'a dyn DialectTyper> {
        None
    }

    fn format_error(&self, error: LimboError) -> LimboError {
        error.into_sqlite_error()
    }

    fn qualify_calls_in_ddl(
        &self,
        _statement: &str,
        _calls: &[turso_core::dialect::WrittenCall],
        _typer: &dyn DialectTyper,
    ) -> Result<String> {
        unreachable!("a dialect without a typer records no calls")
    }

    fn register_native_extensions(&self, options: OpenOptions) -> OpenOptions {
        options
    }

    fn resolve_function(&self, name: &str, arg_count: usize) -> Result<Option<Func>> {
        resolve_builtin_function(name, arg_count)
    }

    fn call_scalar(
        &self,
        context: &ScalarFuncContext<'_>,
        func: &ScalarFunc,
        args: &[Register],
    ) -> Result<Value> {
        call_builtin_scalar(context, func, args)
    }

    fn result_column_name_from_subquery(
        &self,
        _expr: &ast::Expr,
        _first_column_name: &dyn Fn(ast::TableInternalId) -> Option<String>,
    ) -> Option<String> {
        None
    }

    fn stored_expression_bind_failure(
        &self,
        _cause: &LimboError,
        malformed: LimboError,
    ) -> LimboError {
        malformed
    }

    fn refusal_error(&self, refusal: Refusal<'_>) -> LimboError {
        refusal.sqlite_error()
    }

    fn is_catalog_relation(&self, _name: &str) -> bool {
        false
    }

    fn catalog(&self) -> &dyn Catalog {
        &SqliteCatalog
    }

    fn role_by_name(&self, _schema: &Schema, _name: &str) -> Option<RoleId> {
        None
    }

    fn role_is_superuser(&self, _schema: &Schema, role: RoleId) -> bool {
        role == RoleId::SUPERUSER
    }

    fn role_bypass_rls(&self, schema: &Schema, role: RoleId) -> bool {
        self.role_is_superuser(schema, role)
    }

    fn can_set_role(&self, schema: &Schema, member: RoleId, role: RoleId) -> bool {
        role != RoleId::PUBLIC && (member == role || self.role_is_superuser(schema, member))
    }

    fn role_has_privileges_of(&self, schema: &Schema, member: RoleId, role: RoleId) -> bool {
        member == role || self.role_is_superuser(schema, member)
    }

    fn relation_owner(
        &self,
        _schema: &Schema,
        _namespace: NamespaceId,
        _name: &str,
    ) -> Option<RoleId> {
        None
    }

    fn owned_sequences(
        &self,
        _schema: &Schema,
        _namespace: NamespaceId,
        _table: &str,
        _column: Option<&str>,
    ) -> Vec<String> {
        Vec::new()
    }

    fn role_has_relation_privilege(
        &self,
        _schema: &Schema,
        _namespace: NamespaceId,
        _name: &str,
        _role: RoleId,
        _privilege: Privilege,
    ) -> bool {
        true
    }

    fn role_has_column_privilege(
        &self,
        _schema: &Schema,
        _namespace: NamespaceId,
        _name: &str,
        _column: &str,
        _role: RoleId,
        _privilege: Privilege,
    ) -> bool {
        false
    }

    fn role_has_any_column_privilege(
        &self,
        _schema: &Schema,
        _namespace: NamespaceId,
        _name: &str,
        _role: RoleId,
        _privilege: Privilege,
    ) -> bool {
        false
    }

    fn table_rls_enabled(&self, _schema: &Schema, _namespace: NamespaceId, _name: &str) -> bool {
        false
    }

    fn row_security_policies<'a>(
        &self,
        _schema: &'a Schema,
        _namespace: NamespaceId,
        _name: &str,
    ) -> &'a [RowPolicy] {
        &[]
    }

    fn clause_scope(&self, clause: ClauseKind) -> Visibility {
        Visibility {
            result_aliases: ResultAliases::AnyName,
            enclosing_queries: !matches!(clause, ClauseKind::GroupBy | ClauseKind::OrderBy),
        }
    }

    fn exists_drops_result_columns(&self, _query: &ExistsQuery) -> bool {
        true
    }

    fn stored_sql(&self) -> &dyn turso_core::dialect::StoredSql {
        self
    }
}

impl turso_core::dialect::StoredSql for SqliteDialect {
    fn parse_table_sql(&self, _schema: &Schema, sql: &str, root_page: i64) -> Result<BTreeTable> {
        reject_postgres_table_sql(sql)?;
        BTreeTable::from_stored_sql(self, sql, root_page, false)
    }

    fn parse_table_sql_ast(&self, sql: &str) -> Result<Stmt> {
        reject_postgres_table_sql(sql)?;
        parse_table_sql_ast(self, sql)
    }

    fn table_sql_for_replay(&self, sql: &str) -> Result<String> {
        reject_postgres_table_sql(sql)?;
        table_sql_for_replay(self, sql)
    }

    fn format_table_sql(
        &self,
        _input: &str,
        tbl_name: &QualifiedName,
        body: &CreateTableBody,
    ) -> Result<String> {
        format_table_sql(tbl_name, body)
    }

    fn format_rewritten_table_sql(&self, stmt: &Stmt) -> Result<String> {
        turso_core::dialect::format_rewritten_table_sql(self, stmt)
    }

    // Every stored table is engine text.
    fn rewrite_stored_table_sql(
        &self,
        _sql: &str,
        _change: &turso_core::dialect::TableChange<'_>,
    ) -> Result<turso_core::dialect::StoredRewrite> {
        Ok(turso_core::dialect::StoredRewrite::ByEngine)
    }

    fn format_index_sql(
        &self,
        _index: &turso_core::dialect::CreateIndex<'_>,
        engine_sql: String,
        _idx_name: &ast::Name,
        _tbl_name: &ast::Name,
    ) -> Result<String> {
        Ok(engine_sql)
    }

    fn parse_index_sql(&self, sql: &str) -> Result<Option<ast::Cmd>> {
        turso_core::dialect::parse_statement(self, sql)
    }

    // Every stored index is engine text.
    fn rewrite_stored_index_sql(
        &self,
        _sql: &str,
        _change: &turso_core::dialect::TableChange<'_>,
    ) -> Result<turso_core::dialect::StoredRewrite> {
        Ok(turso_core::dialect::StoredRewrite::ByEngine)
    }
}

/// SQLite accepts each of these statements, except a name of a table as a value.
impl DialectChecks for SqliteDialect {
    // The name of a table is not a value: `SELECT t FROM t` fails with "no such column: t".
    fn check_whole_row_reference(&self, missing_column: Refusal<'_>) -> Result<()> {
        Err(missing_column.sqlite_error())
    }

    fn validate_attach(&self) -> Result<()> {
        Ok(())
    }

    fn check_capture_data_changes(&self) -> Result<()> {
        Ok(())
    }

    /// SQLite accepts every foreign key target, without looking it up. A
    /// write with foreign keys on then fails with "foreign key mismatch".
    fn check_new_foreign_key(
        &self,
        _schema: &Schema,
        _key: &ForeignKey,
        _table: &BTreeTable,
        _references_new_table: bool,
        _check_privilege: &dyn Fn(&[&str]) -> Result<()>,
    ) -> Result<()> {
        Ok(())
    }

    fn check_removal(
        &self,
        _connection: &Connection,
        _namespace: turso_core::NamespaceRef,
        removal: Removal<'_>,
    ) -> Result<()> {
        match removal {
            Removal::Sequence { check_calls, .. } => check_calls(),
            Removal::Table(_)
            | Removal::View(_)
            | Removal::Index(_)
            | Removal::Column { .. }
            | Removal::AllRows(_) => Ok(()),
        }
    }

    fn check_repeated_table_name(
        &self,
        _name: &str,
        _are_different_stored_tables: bool,
    ) -> Result<()> {
        Ok(())
    }

    fn check_unread_names_of_update_from(
        &self,
        ambiguous_name: &dyn Fn() -> Option<String>,
    ) -> Result<()> {
        ambiguous_name().map_or(Ok(()), |column| {
            Err(Refusal::AmbiguousColumn {
                table: None,
                column: &column,
            }
            .sqlite_error())
        })
    }

    fn check_join_using_column(
        &self,
        _column: &str,
        _problem: &dyn Fn() -> Option<UsingColumnProblem>,
    ) -> Result<()> {
        Ok(())
    }

    /// User tables are in the root namespace, and a statement may read the schema table.
    fn check_names_stored_root_table(
        &self,
        _namespace: Option<&str>,
        _table: &str,
        _is_stored_root_table: &dyn Fn() -> bool,
    ) -> Result<()> {
        Ok(())
    }

    fn check_taken_relation_name(&self, _name: &str) -> Result<()> {
        Ok(())
    }

    fn check_key_columns(
        &self,
        _new_table: Option<&BTreeTable>,
        _key: &turso_core::schema::UniqueSet,
    ) -> Result<()> {
        Ok(())
    }

    fn check_row_count_column(
        &self,
        _clauses: &[&str],
        _column: &mut dyn FnMut(usize) -> Result<turso_core::dialect::RowCountColumn>,
    ) -> Result<()> {
        Ok(())
    }

    fn check_qualified_name_in_schema_expression(&self, place: &str) -> Result<()> {
        Err(LimboError::ParseError(format!(
            "the \".\" operator prohibited in {place}"
        )))
    }

    fn check_update_from_returning(
        &self,
        _binds_with_target: bool,
        _binds_with_from: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()> {
        Ok(())
    }

    fn check_column_change(
        &self,
        _table: &BTreeTable,
        _column: &str,
        _change: &ast::ColumnChange,
    ) -> Result<()> {
        Ok(())
    }

    fn check_reads_sequence_as_relation(&self) -> Result<()> {
        Ok(())
    }

    fn check_set_row_subquery(&self, _reads_changed_rows: &dyn Fn() -> Result<bool>) -> Result<()> {
        Ok(())
    }

    fn check_second_row_of_scalar_subquery(&self) -> Result<()> {
        Ok(())
    }

    fn check_do_update_of_written_row(&self) -> Result<()> {
        Ok(())
    }

    fn check_drop_of_foreign_key_column(&self, table: &str, column: &str) -> Result<()> {
        Err(LimboError::UndefinedColumn(format!(
            "error in table {table} after drop column: unknown column \"{column}\" in foreign key definition"
        )))
    }

    fn check_distinct_order_by(
        &self,
        _terms_are_result_columns: &dyn Fn() -> Result<bool>,
    ) -> Result<()> {
        Ok(())
    }

    fn check_insert_fewer_values(&self, refusal: Refusal<'_>) -> Result<()> {
        Err(refusal.sqlite_error())
    }

    // Core already refuses a non-deterministic function in a schema expression, as SQLite does:
    // `CREATE INDEX i ON t (random())`.
    fn check_schema_expression_is_immutable(
        &self,
        _kind: turso_core::dialect::SelfReference,
        _calls_not_immutable: &dyn Fn() -> Result<bool>,
    ) -> Result<()> {
        Ok(())
    }

    fn check_column_type(
        &self,
        column: &ast::ColumnDefinition,
        table_name: &str,
        is_strict: bool,
    ) -> Result<()> {
        turso_core::dialect::sqlite_column_type_check(column, table_name, is_strict)
    }
}
