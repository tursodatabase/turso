//! A dialect for unit tests that cannot parse SQL.
//!
//! Core has no SQL parser of its own; the frontends supply it. Unit tests
//! that need a dialect but no SQL use this one, so a test that parses by
//! accident fails with the SQL it was asked to parse.

use crate::ast::{self, CreateTableBody, Privilege, QualifiedName, Stmt};
use crate::dialect::{
    call_builtin_scalar, format_table_sql, parse_table_sql_ast, reject_postgres_table_sql,
    resolve_builtin_function, table_sql_for_replay, undefined_operator_message, CastContext,
    CastDecision, CastSource, Catalog, ClauseKind, CompoundOrderByTerms, Dependent, Dialect,
    DialectChecks, DialectTyper, DialectTyping, DropColumnInTableForeignKey, ExistsQuery,
    ForeignKeyColumnCountCheck, ForeignKeyOrder, FunctionChoice, OperandType, OperatorChoice,
    ResultAliases, ScalarFuncContext, SqliteCatalog, TypeRef, Visibility,
};
use crate::function::ScalarFunc;
use crate::namespace::NamespaceId;
use crate::schema::{
    BTreeTable, ForeignKey, ForeignKeyTargetProblem, Index, Schema, SchemaBuilder, Trigger, TypeDef,
};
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

    fn parse_table_sql(&self, sql: &str, root_page: i64) -> Result<BTreeTable> {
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
        _calls: &[crate::dialect::CallQualifier],
    ) -> Result<String> {
        unreachable!("the typer of this dialect gives no schema for a function")
    }

    fn format_rewritten_table_sql(&self, stmt: &Stmt) -> Result<String> {
        crate::dialect::format_rewritten_table_sql(self, stmt)
    }

    fn schema_builder(&self, enable_custom_types: bool) -> Result<SchemaBuilder> {
        crate::schema::builtin::schema_builder(self.ident_rules(), enable_custom_types)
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

    fn checks_restrict_before_actions(&self) -> bool {
        false
    }

    fn table_removal_runs_foreign_key_actions(&self) -> bool {
        true
    }

    fn upsert_rejects_row_written_by_same_statement(&self) -> bool {
        false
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
    fn validate_attach(&self) -> Result<()> {
        Ok(())
    }

    fn check_capture_data_changes(&self) -> Result<()> {
        Ok(())
    }

    fn check_foreign_key_target<'a>(
        &self,
        _problem: &dyn Fn() -> Option<ForeignKeyTargetProblem<'a>>,
    ) -> Result<()> {
        Ok(())
    }

    fn check_foreign_key_column_types(
        &self,
        _schema: &Schema,
        _fk: &ForeignKey,
        _child: &BTreeTable,
        _parent: &BTreeTable,
    ) -> Result<()> {
        Ok(())
    }

    fn check_condition_type(
        &self,
        _construct: &str,
        _condition: &ast::Expr,
        _source: &dyn Fn() -> CastSource,
        _domain: &dyn Fn() -> Option<String>,
        _condition_type: &TypeRef,
    ) -> Result<()> {
        Ok(())
    }

    fn check_row_count_column(
        &self,
        _clauses: &[&str],
        _column: &mut dyn FnMut(usize) -> Result<crate::dialect::RowCountColumn>,
    ) -> Result<()> {
        Ok(())
    }

    fn check_index_key_type(&self, _column_type: &TypeRef, _base_type: &TypeRef) -> Result<()> {
        Ok(())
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

    fn check_schema_expression_is_immutable(
        &self,
        _kind: crate::dialect::SelfReference,
        _calls_not_immutable: &dyn Fn() -> Result<bool>,
    ) -> Result<()> {
        Ok(())
    }

    fn check_array_column_type(&self) -> Result<()> {
        Err(LimboError::ParseError(
            "Array column types are not supported in SQLite mode".to_string(),
        ))
    }
}

fn asked_to_parse(sql: &str) -> LimboError {
    LimboError::ParseError(format!("asked to parse: {sql}"))
}
