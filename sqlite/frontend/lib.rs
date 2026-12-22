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
    resolve_builtin_function, table_sql_for_replay, Catalog, ClauseKind, CompoundOrderByTerms,
    Dependent, DialectTyper, ExistsQuery, ForeignKeyColumnCountCheck, ForeignKeyOrder, Refusal,
    ResultAliases, ScalarFuncContext, SqliteCatalog, UsingColumnProblem, Visibility,
};
use turso_core::schema::{BTreeTable, ForeignKeyTargetProblem, Index, Schema, Trigger};
use turso_core::security::{policy::RowPolicy, roles::RoleId};
use turso_core::trigger_body::TriggerBodyBuilder;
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
    fn fires_triggers_in_name_order(&self) -> bool {
        false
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
        trigger: &Trigger,
        builder: &mut TriggerBodyBuilder<'_>,
    ) -> Result<()> {
        // A SQLite trigger runs its commands in their order.
        for command in &trigger.commands {
            let statement = trigger_cmd_to_stmt(command, builder);
            builder.append_statement(statement)?;
        }
        Ok(())
    }
    fn unchanged_child_key_check(&self) -> turso_core::dialect::UnchangedChildKeyCheck {
        turso_core::dialect::UnchangedChildKeyCheck::Always
    }

    fn ident_rules(&self) -> &'static dyn turso_core::schema::ident::IdentRules {
        turso_core::schema::ident::SqliteIdentRules::get()
    }

    fn name(&self) -> &'static str {
        "sqlite"
    }

    fn enforces_foreign_keys_by_default(&self) -> bool {
        false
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

    fn qualify_calls_in_ddl(
        &self,
        _statement: &str,
        _calls: &[turso_core::dialect::WrittenCall],
        _typer: &dyn DialectTyper,
    ) -> Result<String> {
        unreachable!("a dialect without a typer records no calls")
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

    fn schema_state_tables(&self) -> &'static [&'static str] {
        &[]
    }

    fn apply_schema_state_rows(
        &self,
        _schema: &mut Schema,
        rows: &[turso_core::dialect::SchemaStateRow],
    ) -> Result<()> {
        assert!(rows.is_empty(), "the SQLite dialect has no state table");
        Ok(())
    }

    fn register_native_extensions(&self, options: OpenOptions) -> OpenOptions {
        options
    }

    fn registers_engine_table_modules(&self) -> bool {
        true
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

    fn qualified_column_uses_nearest_table_only(&self) -> bool {
        false
    }

    fn join_condition_reads_only_tables_since_comma(&self) -> bool {
        false
    }

    fn using_makes_new_column(&self) -> bool {
        false
    }

    fn returning_uses_table_name(&self) -> bool {
        true
    }

    fn result_column_name_from_subquery(
        &self,
        _expr: &ast::Expr,
        _first_column_name: &dyn Fn(ast::TableInternalId) -> Option<String>,
    ) -> Option<String> {
        None
    }

    fn renames_repeated_columns(&self) -> bool {
        true
    }

    fn binds_names_at_create(&self) -> bool {
        false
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

    fn row_id_names(&self) -> &'static [&'static str] {
        &turso_core::dialect::ROWID_STRS
    }

    fn relation_name_in_messages(
        &self,
        _connection: &Connection,
        _schema: &Schema,
        _namespace: NamespaceId,
        name: &str,
    ) -> String {
        name.to_string()
    }

    fn relation_dependents(
        &self,
        _schema: &Schema,
        _namespace: NamespaceId,
        _name: &str,
    ) -> Vec<Dependent> {
        Vec::new()
    }

    fn supports_namespaces(&self) -> bool {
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

    fn default_namespaces(&self) -> &'static [(NamespaceId, &'static str)] {
        &[]
    }

    fn foreign_key_order(&self) -> ForeignKeyOrder {
        ForeignKeyOrder::NewestFirst
    }

    fn checks_restrict_before_actions(&self) -> bool {
        false
    }

    fn table_removal_runs_foreign_key_actions(&self) -> bool {
        true
    }

    fn upsert_rejects_row_written_by_same_statement(&self) -> bool {
        false
    }

    fn limit_offset_evaluation(&self) -> turso_core::dialect::LimitOffsetEvaluation {
        turso_core::dialect::LimitOffsetEvaluation::MustBeInteger
    }

    fn rejects_scalar_subquery_with_several_rows(&self) -> bool {
        false
    }

    fn clause_scope(&self, clause: ClauseKind) -> Visibility {
        Visibility {
            result_aliases: ResultAliases::AnyName,
            enclosing_queries: !matches!(clause, ClauseKind::GroupBy | ClauseKind::OrderBy),
        }
    }

    fn cte_body_sees_queries_around_its_use(&self) -> bool {
        true
    }

    fn compound_order_by_terms(&self) -> CompoundOrderByTerms {
        CompoundOrderByTerms::AnyArm
    }

    fn exists_drops_result_columns(&self, _query: &ExistsQuery) -> bool {
        true
    }

    fn binding_stops_at_first_error(&self) -> bool {
        false
    }

    fn update_from_set_computes_aggregates(&self) -> bool {
        true
    }

    fn update_clause_order(&self) -> [turso_core::dialect::UpdateClause; 3] {
        use turso_core::dialect::UpdateClause::*;
        [Set, Returning, Where]
    }

    fn having_or_sort_aggregate_makes_query_grouped(&self) -> bool {
        false
    }

    fn evaluates_failing_constants_when_reached(&self) -> bool {
        true
    }

    fn nan_is_a_value(&self) -> bool {
        false
    }

    fn constraint_errors_show_values(&self) -> bool {
        false
    }

    fn generates_integer_primary_keys(&self) -> bool {
        true
    }

    fn converts_values_before_not_null(&self) -> bool {
        false
    }

    fn foreign_key_column_count_check(&self) -> ForeignKeyColumnCountCheck {
        ForeignKeyColumnCountCheck::WhenParsed
    }
}

/// SQLite accepts each of these statements.
impl DialectChecks for SqliteDialect {
    fn validate_attach(&self) -> Result<()> {
        Ok(())
    }

    fn check_capture_data_changes(&self) -> Result<()> {
        Ok(())
    }

    /// SQLite accepts every foreign key target, without looking it up. A
    /// write with foreign keys on then fails with "foreign key mismatch".
    fn check_foreign_key_target<'a>(
        &self,
        _problem: &dyn Fn() -> Option<ForeignKeyTargetProblem<'a>>,
    ) -> Result<()> {
        Ok(())
    }

    fn check_drop_of_used_relation(
        &self,
        _connection: &Connection,
        _namespace: turso_core::NamespaceRef,
        _dropped: turso_core::dialect::DroppedRelation<'_>,
        sequence_uses: &dyn Fn() -> Result<()>,
    ) -> Result<()> {
        sequence_uses()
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

    fn check_truncate(
        &self,
        _schema: &Schema,
        _namespace: NamespaceId,
        _table: &str,
        _dependents: &[Dependent],
    ) -> Result<()> {
        Ok(())
    }

    fn check_index_removal(
        &self,
        _connection: &Connection,
        _schema: &Schema,
        _namespace: NamespaceId,
        _index: &Index,
    ) -> Result<()> {
        Ok(())
    }

    fn check_column_removal(
        &self,
        _connection: &Connection,
        _schema: &Schema,
        _namespace: NamespaceId,
        _table: &BTreeTable,
        _column_index: usize,
    ) -> Result<()> {
        Ok(())
    }

    fn check_reads_sequence_as_relation(&self) -> Result<()> {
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

    fn check_column_list_length(
        &self,
        query: turso_core::dialect::NamedQuery<'_>,
        names: usize,
        columns: usize,
    ) -> Result<()> {
        turso_core::dialect::sqlite_column_list_length_check(query, names, columns)
    }
}
