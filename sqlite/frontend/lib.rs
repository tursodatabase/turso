//! The SQLite frontend.
//!
//! [`SqliteDialect`] is the [`Dialect`] for SQLite: statements are SQLite
//! SQL and `sqlite_schema` rows are canonical SQLite text, parsed with the
//! SQLite parser.

mod expanded_sql;
mod trigger_body;
mod typing;

use std::sync::Arc;
use turso_core::ast::{self, CreateTableBody, Privilege, QualifiedName, Stmt};
use turso_core::dialect::{
    call_builtin_scalar, format_table_sql, parse_table_sql_ast, reject_postgres_table_sql,
    resolve_builtin_function, table_sql_for_replay, Catalog, ClauseKind, CompoundOrderByTerms,
    Dependent, DialectTyper, DropColumnInTableForeignKey, ExistsQuery, ForeignKeyColumnCountCheck,
    ForeignKeyOrder, JoinSide, Refusal, ResultAliases, ScalarFuncContext, SqliteCatalog,
    StoredTable, Visibility,
};
use turso_core::schema::{
    BTreeTable, ForeignKeyTargetProblem, Index, Schema, SchemaBuilder, Trigger,
};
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
pub use typing::type_of as sqlite_type_of;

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

    fn is_value_keyword(&self, _word: &str) -> bool {
        // CURRENT_DATE, CURRENT_TIME and CURRENT_TIMESTAMP are literals of
        // their own in the syntax tree. SQLite has no other such keyword.
        false
    }

    fn is_constant_that_cannot_fail(&self, _expr: &ast::Expr) -> bool {
        false
    }

    fn resolve_sql_function(
        &self,
        _scope: &turso_core::FunctionScope<'_>,
        _name: &str,
        _argument_count: usize,
    ) -> turso_core::Result<Option<turso_core::SqlFunction>> {
        // SQLite has no functions that users define in SQL.
        Ok(None)
    }

    fn type_of(
        &self,
        expr: &turso_core::ast::Expr,
        typer: &turso_core::dialect::ExprTyper,
    ) -> turso_core::dialect::ExprType {
        typing::type_of(expr, typer)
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

    fn parse_table_sql(&self, _schema: &Schema, sql: &str, root_page: i64) -> Result<StoredTable> {
        reject_postgres_table_sql(sql)?;
        Ok(StoredTable::Table(Box::new(BTreeTable::from_stored_sql(
            self, sql, root_page, false,
        )?)))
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
        _calls: &[turso_core::dialect::CallQualifier],
    ) -> Result<String> {
        unreachable!("the typer of this dialect gives no schema for a function")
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

    fn schema_builder(&self) -> Result<SchemaBuilder> {
        turso_core::schema::builtin::schema_builder(self.ident_rules())
    }

    fn register_native_extensions(&self, options: OpenOptions) -> OpenOptions {
        options
    }

    fn engine_table_modules(&self) -> turso_core::dialect::EngineTableModules {
        turso_core::dialect::EngineTableModules::All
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

    fn exec_scalar_function(
        &self,
        _conn: &Connection,
        name: &str,
        _args: &[Value],
    ) -> Result<Value> {
        Err(LimboError::UndefinedFunction(format!(
            "no such function: {name}"
        )))
    }

    fn qualified_column_uses_nearest_table_only(&self) -> bool {
        false
    }

    fn table_function_arguments_read_only_earlier_tables(&self) -> bool {
        false
    }

    fn join_condition_reads_only_tables_since_comma(&self) -> bool {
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

    fn binds_names_at_create(&self) -> bool {
        false
    }

    fn binds_stored_expressions_after_load_steps(&self) -> bool {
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

    fn relation_names_unique_across_kinds(&self) -> bool {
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

    fn referenced_key_change(&self) -> turso_core::dialect::ReferencedKeyChange {
        turso_core::dialect::ReferencedKeyChange::UnequalValue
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

    fn sequence_named_by<'a>(
        &self,
        argument: &'a ast::Expr,
    ) -> Option<turso_core::dialect::SequenceArgument<'a>> {
        match argument {
            ast::Expr::Literal(ast::Literal::String(text)) => {
                Some(turso_core::dialect::SequenceArgument::Name(text))
            }
            _ => None,
        }
    }

    fn boolean_value_evaluation(&self) -> turso_core::dialect::BooleanEvaluation {
        turso_core::dialect::BooleanEvaluation::BothOperands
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

    fn plain_with_query_sees_itself_and_later_queries(&self) -> bool {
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

    fn sort_term_allows_aggregate(&self) -> bool {
        false
    }

    fn update_from_set_computes_aggregates(&self) -> bool {
        true
    }

    fn update_clause_order(&self) -> [turso_core::dialect::UpdateClause; 3] {
        use turso_core::dialect::UpdateClause::*;
        [Set, Returning, Where]
    }

    fn having_makes_query_grouped(&self) -> bool {
        false
    }

    fn distinct_order_by_must_be_result_column(&self) -> bool {
        false
    }

    fn errors_on_zero_divisor(&self) -> bool {
        false
    }

    fn evaluates_failing_constants_when_reached(&self) -> bool {
        true
    }

    fn sum_counts_infinite_inputs(&self) -> bool {
        false
    }

    fn nan_is_a_value(&self) -> bool {
        false
    }

    fn add_column_computes_default_for_existing_rows(&self) -> bool {
        false
    }

    fn constraint_errors_show_values(&self) -> bool {
        false
    }

    fn generates_integer_primary_keys(&self) -> bool {
        true
    }

    fn primary_key_implies_not_null(&self) -> bool {
        false
    }

    fn ctas_declares_registered_types(&self) -> bool {
        false
    }

    fn write_array_blob_element(&self, out: &mut String, blob: &[u8]) {
        out.push_str("\"X'");
        turso_core::dialect::push_hex_upper(out, blob);
        out.push_str("'\"");
    }

    fn core_checks_check_constraint_types(&self) -> bool {
        true
    }

    fn drop_column_in_table_foreign_key(&self) -> DropColumnInTableForeignKey {
        DropColumnInTableForeignKey::Refuse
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
    // A bare column of a query that groups reads one row of the group.
    fn check_ungrouped_columns<'a>(
        &self,
        _first_ungrouped: &dyn Fn() -> Result<Option<turso_core::dialect::UngroupedColumn<'a>>>,
    ) -> Result<()> {
        Ok(())
    }

    fn validate_attach(&self) -> Result<()> {
        Ok(())
    }

    // SQLite binds values as they are, so a new program cannot read them differently.
    fn check_reprepared_parameters(
        &self,
        _old: Option<&[ast::DialectType]>,
        _new: Option<&[ast::DialectType]>,
    ) -> Result<()> {
        Ok(())
    }

    fn check_capture_data_changes(&self) -> Result<()> {
        Ok(())
    }

    // Only the PostgreSQL parser makes declared parameters.
    fn check_declared_parameter_type(
        &self,
        _schema: &Schema,
        parameter: &ast::Parameter,
        ty: &ast::Type,
    ) -> Result<()> {
        Err(LimboError::ParseError(format!(
            "the type {} of parameter ${} is not a registered type",
            ty.name, parameter.index
        )))
    }

    // SQLite refuses names that start with sqlite_. Turso refuses its own prefixes with
    // the same error.
    fn check_reserved_object_name(&self, name: &str) -> Result<()> {
        Err(LimboError::ParseError(format!(
            "Object name reserved for internal use: {name}"
        )))
    }

    /// SQLite accepts every foreign key target, without looking it up. A
    /// write with foreign keys on then fails with "foreign key mismatch".
    fn check_foreign_key_target<'a>(
        &self,
        _problem: &dyn Fn() -> Option<ForeignKeyTargetProblem<'a>>,
    ) -> Result<()> {
        Ok(())
    }

    fn check_join_using_column(
        &self,
        _column: &str,
        _side_with_name_twice: &dyn Fn() -> Option<JoinSide>,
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

    fn check_qualified_name_in_schema_expression(&self, place: &str) -> Result<()> {
        Err(LimboError::ParseError(format!(
            "the \".\" operator prohibited in {place}"
        )))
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

    fn check_insert_value_count(
        &self,
        table: &turso_core::schema::Table,
        _targets: turso_core::dialect::InsertTargets,
        columns: usize,
        values: usize,
    ) -> Result<()> {
        Err(turso_core::dialect::sqlite_insert_value_count_error(
            table, columns, values,
        ))
    }

    fn check_row_count_column(
        &self,
        _clause: &str,
        _column: &mut dyn FnMut() -> Result<turso_core::dialect::RowCountColumn>,
    ) -> Result<()> {
        Ok(())
    }

    fn check_conflict_target_predicate(&self) -> Result<()> {
        Ok(())
    }

    // SQLite's collations are the engine's collations.
    fn check_collate_clause(&self, _place: turso_core::dialect::CollatePlace) -> Result<()> {
        Ok(())
    }

    // The tree order is SQLite's key order.
    fn check_without_rowid_table(&self) -> Result<()> {
        Ok(())
    }

    fn check_reads_sequence_as_relation(&self) -> Result<()> {
        Ok(())
    }

    // The engine refuses a non-deterministic function where it binds a schema
    // expression call, as SQLite does. SQLite has no other check.
    fn check_schema_expression_is_immutable(
        &self,
        _kind: turso_core::dialect::SelfReference,
        _calls_not_immutable: &dyn Fn() -> Result<bool>,
    ) -> Result<()> {
        Ok(())
    }

    fn check_recursive_term(&self, term: turso_core::dialect::RecursiveTerm) -> Result<()> {
        turso_core::dialect::sqlite_recursive_term_check(term)
    }

    fn check_array_column_type(&self) -> Result<()> {
        Err(LimboError::ParseError(
            "Array column types are not supported in SQLite mode".to_string(),
        ))
    }

    fn check_column_type(
        &self,
        column: &ast::ColumnDefinition,
        table_name: &str,
        is_strict: bool,
    ) -> Result<()> {
        turso_core::dialect::sqlite_column_type_check(column, table_name, is_strict)
    }

    fn check_returning_subquery_reads_target(&self, _table: &str) -> Result<()> {
        Ok(())
    }

    fn check_returning_names_from_table(
        &self,
        _binds_with_from: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()> {
        Ok(())
    }

    fn check_cte_column_names(
        &self,
        cte: &str,
        columns: usize,
        names: usize,
        recursive: bool,
    ) -> Result<()> {
        turso_core::dialect::sqlite_cte_column_names_check(cte, columns, names, recursive)
    }
}
