//! A dialect for unit tests that cannot parse SQL.
//!
//! Core has no SQL parser of its own; the frontends supply it. Unit tests
//! that need a dialect but no SQL use this one, so a test that parses by
//! accident fails with the SQL it was asked to parse.

use crate::ast::{self, CreateTableBody, Privilege, QualifiedName, Stmt};
use crate::dialect::{
    call_builtin_scalar, format_table_sql, parse_table_sql_ast, reject_postgres_table_sql,
    resolve_builtin_function, table_sql_for_replay, Catalog, ClauseKind, CompoundOrderByTerms,
    Dependent, Dialect, DialectChecks, DialectTyper, DropColumnInTableForeignKey, ExistsQuery,
    ForeignKeyColumnCountCheck, ForeignKeyOrder, JoinSide, Refusal, ResultAliases,
    ScalarFuncContext, SqliteCatalog, StoredTable, Visibility,
};
use crate::function::ScalarFunc;
use crate::namespace::NamespaceId;
use crate::schema::{BTreeTable, ForeignKeyTargetProblem, Index, Schema, SchemaBuilder, Trigger};
use crate::security::{policy::RowPolicy, roles::RoleId};
use crate::sync::Arc;
use crate::trigger_body::TriggerBodyBuilder;
use crate::vdbe::Register;
use crate::{Connection, Func, LimboError, OpenOptions, Result, Value};

pub(crate) struct DialectThatCannotParse;

impl Dialect for DialectThatCannotParse {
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
        true
    }

    fn compile_trigger_body(
        &self,
        trigger: &Trigger,
        _builder: &mut TriggerBodyBuilder<'_>,
    ) -> Result<()> {
        // A trigger comes from SQL, which this dialect cannot parse.
        Err(asked_to_parse(&trigger.sql))
    }
    fn unchanged_child_key_check(&self) -> super::UnchangedChildKeyCheck {
        super::UnchangedChildKeyCheck::Always
    }

    fn ident_rules(&self) -> &'static dyn crate::schema::ident::IdentRules {
        crate::schema::ident::SqliteIdentRules::get()
    }

    fn is_value_keyword(&self, _word: &str) -> bool {
        false
    }

    fn is_constant_that_cannot_fail(&self, _expr: &ast::Expr) -> bool {
        false
    }

    fn resolve_sql_function(
        &self,
        _scope: &crate::dialect::FunctionScope<'_>,
        _name: &str,
        _argument_count: usize,
    ) -> crate::Result<Option<crate::dialect::SqlFunction>> {
        Ok(None)
    }

    fn type_of(
        &self,
        expr: &crate::ast::Expr,
        typer: &crate::dialect::ExprTyper,
    ) -> crate::dialect::ExprType {
        crate::translate::expr::expr_type::type_of_for_tests(expr, typer)
    }

    fn name(&self) -> &'static str {
        "cannot-parse"
    }

    fn enforces_foreign_keys_by_default(&self) -> bool {
        false
    }

    fn parse(&self, sql: &str) -> Result<(Option<ast::Cmd>, usize)> {
        self.parse_internal(sql)
    }

    fn parse_internal(&self, sql: &str) -> Result<(Option<ast::Cmd>, usize)> {
        Err(asked_to_parse(sql))
    }

    fn parse_internal_column_definition(&self, sql: &str) -> Result<ast::ColumnDefinition> {
        Err(asked_to_parse(sql))
    }

    fn get_internal_dialect(&self) -> Arc<dyn Dialect> {
        Arc::new(DialectThatCannotParse)
    }

    fn checks(&self) -> &dyn DialectChecks {
        self
    }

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
        _calls: &[crate::dialect::CallQualifier],
    ) -> Result<String> {
        unreachable!("the typer of this dialect gives no schema for a function")
    }

    fn format_rewritten_table_sql(&self, stmt: &Stmt) -> Result<String> {
        crate::dialect::format_rewritten_table_sql(self, stmt)
    }

    // Every stored table is SQLite text.
    fn rewrite_stored_table_sql(
        &self,
        _sql: &str,
        _change: &crate::dialect::TableChange<'_>,
    ) -> Result<crate::dialect::StoredRewrite> {
        Ok(crate::dialect::StoredRewrite::ByEngine)
    }

    fn format_index_sql(
        &self,
        _index: &crate::dialect::CreateIndex<'_>,
        engine_sql: String,
        _idx_name: &ast::Name,
        _tbl_name: &ast::Name,
    ) -> Result<String> {
        Ok(engine_sql)
    }

    fn parse_index_sql(&self, sql: &str) -> Result<Option<ast::Cmd>> {
        crate::dialect::parse_statement(self, sql)
    }

    // Every stored index is SQLite text.
    fn rewrite_stored_index_sql(
        &self,
        _sql: &str,
        _change: &crate::dialect::TableChange<'_>,
    ) -> Result<crate::dialect::StoredRewrite> {
        Ok(crate::dialect::StoredRewrite::ByEngine)
    }

    fn schema_state_tables(&self) -> &'static [&'static str] {
        &[]
    }

    fn apply_schema_state_rows(
        &self,
        _schema: &mut Schema,
        rows: &[crate::dialect::SchemaStateRow],
    ) -> Result<()> {
        assert!(rows.is_empty(), "the dialect has no state table");
        Ok(())
    }

    fn schema_builder(&self) -> Result<SchemaBuilder> {
        crate::schema::builtin::schema_builder(self.ident_rules())
    }

    fn register_native_extensions(&self, options: OpenOptions) -> OpenOptions {
        options
    }

    fn engine_table_modules(&self) -> crate::dialect::EngineTableModules {
        crate::dialect::EngineTableModules::All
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
        &crate::translate::planner::ROWID_STRS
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

    fn referenced_key_change(&self) -> super::ReferencedKeyChange {
        super::ReferencedKeyChange::UnequalValue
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
    ) -> Option<crate::dialect::SequenceArgument<'a>> {
        match argument {
            ast::Expr::Literal(ast::Literal::String(text)) => {
                Some(crate::dialect::SequenceArgument::Name(text))
            }
            _ => None,
        }
    }

    fn boolean_value_evaluation(&self) -> crate::dialect::BooleanEvaluation {
        crate::dialect::BooleanEvaluation::BothOperands
    }

    fn limit_offset_evaluation(&self) -> crate::dialect::LimitOffsetEvaluation {
        crate::dialect::LimitOffsetEvaluation::MustBeInteger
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

    fn update_clause_order(&self) -> [crate::dialect::UpdateClause; 3] {
        use crate::dialect::UpdateClause::*;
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
        crate::vdbe::value::push_hex_upper(out, blob);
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

/// Unit tests attach databases through the API, so ATTACH is permitted. This
/// dialect parses no statement that reaches the other checks, so they accept,
/// as in SQLite.
impl DialectChecks for DialectThatCannotParse {
    fn check_ungrouped_columns<'a>(
        &self,
        _first_ungrouped: &dyn Fn() -> Result<Option<crate::dialect::UngroupedColumn<'a>>>,
    ) -> Result<()> {
        Ok(())
    }

    fn validate_attach(&self) -> Result<()> {
        Ok(())
    }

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
        Err(crate::LimboError::ParseError(format!(
            "the type {} of parameter ${} is not a registered type",
            ty.name, parameter.index
        )))
    }

    fn check_reserved_object_name(&self, name: &str) -> Result<()> {
        Err(crate::LimboError::ParseError(format!(
            "Object name reserved for internal use: {name}"
        )))
    }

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
        table: &crate::schema::Table,
        _targets: crate::dialect::InsertTargets,
        columns: usize,
        values: usize,
    ) -> Result<()> {
        Err(crate::dialect::sqlite_insert_value_count_error(
            table, columns, values,
        ))
    }

    fn check_row_count_column(
        &self,
        _clause: &str,
        _column: &mut dyn FnMut() -> Result<crate::dialect::RowCountColumn>,
    ) -> Result<()> {
        Ok(())
    }

    fn check_conflict_target_predicate(&self) -> Result<()> {
        Ok(())
    }

    fn check_collate_clause(&self, _place: crate::dialect::CollatePlace) -> Result<()> {
        Ok(())
    }

    fn check_without_rowid_table(&self) -> Result<()> {
        Ok(())
    }

    fn check_reads_sequence_as_relation(&self) -> Result<()> {
        Ok(())
    }

    fn check_schema_expression_is_immutable(
        &self,
        _kind: crate::dialect::SelfReference,
        _calls_not_immutable: &dyn Fn() -> Result<bool>,
    ) -> Result<()> {
        Ok(())
    }

    fn check_recursive_term(&self, term: crate::dialect::RecursiveTerm) -> Result<()> {
        crate::dialect::sqlite_recursive_term_check(term)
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
        crate::dialect::sqlite_column_type_check(column, table_name, is_strict)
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
        crate::dialect::sqlite_cte_column_names_check(cte, columns, names, recursive)
    }
}

fn asked_to_parse(sql: &str) -> LimboError {
    LimboError::ParseError(format!("asked to parse: {sql}"))
}
