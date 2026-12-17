//! A dialect for unit tests that cannot parse SQL.
//!
//! Core has no SQL parser of its own; the frontends supply it. Unit tests
//! that need a dialect but no SQL use this one, so a test that parses by
//! accident fails with the SQL it was asked to parse.

use crate::ast::{self, CreateTableBody, Privilege, QualifiedName, Stmt};
use crate::dialect::{
    call_builtin_scalar, format_table_sql, parse_table_sql_ast, reject_postgres_table_sql,
    resolve_builtin_function, table_sql_for_replay, undefined_operator_message, CastContext,
    CastDecision, CastSource, Catalog, ClauseKind, Dependent, Dialect, DialectChecks, DialectTyper,
    DialectTyping, DropColumnInTableForeignKey, ExistsQuery, ForeignKeyColumnCountCheck,
    ForeignKeyOrder, FunctionChoice, OperandType, OperatorChoice, ResultAliases, ScalarFuncContext,
    SqliteCatalog, TypeRef, Visibility,
};
use crate::function::ScalarFunc;
use crate::namespace::NamespaceId;
use crate::schema::{
    BTreeTable, ForeignKey, ForeignKeyTargetProblem, Index, Schema, SchemaBuilder, TypeDef,
};
use crate::security::{policy::RowPolicy, roles::RoleId};
use crate::sync::Arc;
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

    fn trigger_assign_function(&self) -> Option<&'static str> {
        None
    }

    fn foreign_key_comparison_lookup(&self) -> super::ForeignKeyComparisonLookup {
        |_, _| super::ForeignKeyComparison::StoredValues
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
        _argument_types: Option<&dyn Fn() -> Vec<crate::dialect::OperandType>>,
    ) -> crate::Result<crate::dialect::SqlFunctionLookup> {
        Ok(crate::dialect::SqlFunctionLookup::None)
    }

    fn is_stable_function(&self, _func: &crate::function::Func) -> bool {
        false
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

    fn typing(&self) -> &dyn DialectTyping {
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

    fn table_statement_with_call_schemas(
        &self,
        _statement: &str,
        _calls: &[crate::dialect::CallSchema],
    ) -> Result<String> {
        unreachable!("the typer of this dialect gives no schema for a function")
    }

    fn format_rewritten_table_sql(&self, stmt: &Stmt) -> Result<String> {
        crate::dialect::format_rewritten_table_sql(self, stmt)
    }

    // The stored text of every table is the text of the engine.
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

    // The stored text of every index is the text of the engine.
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
        Err(LimboError::ParseError(format!("no such function: {name}")))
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

    fn unknown_qualifier_is_missing_table(&self) -> bool {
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

    fn row_count_evaluation(&self) -> crate::dialect::RowCountEvaluation {
        crate::dialect::RowCountEvaluation::MustBeInteger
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

    fn mod_of_integers_is_integer(&self) -> bool {
        false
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

    fn allows_qualified_columns_in_index_terms(&self) -> bool {
        false
    }

    fn text_input_types_refuse_other_kinds(&self) -> bool {
        false
    }

    fn constraint_errors_show_values(&self) -> bool {
        false
    }

    fn generates_integer_primary_keys(&self) -> bool {
        true
    }

    fn ctas_declares_registered_types(&self) -> bool {
        false
    }

    fn write_array_blob_element(&self, out: &mut String, blob: &[u8]) {
        out.push_str("\"X'");
        crate::vdbe::value::push_hex_upper(out, blob);
        out.push_str("'\"");
    }

    fn json_contains_function(&self) -> Option<&'static str> {
        None
    }

    fn choose_operator(
        &self,
        _op: &str,
        _operands: &dyn Fn() -> Vec<OperandType>,
    ) -> Result<OperatorChoice> {
        Ok(OperatorChoice::LeftToTheEngine)
    }

    fn choose_common_type(
        &self,
        _construct: &str,
        _inputs: &dyn Fn() -> Vec<OperandType>,
    ) -> Result<Option<ast::Type>> {
        Ok(None)
    }

    fn core_checks_check_constraint_types(&self) -> bool {
        true
    }

    fn choose_function(
        &self,
        _name: &str,
        _windowed: bool,
        _args: &dyn Fn() -> Vec<OperandType>,
    ) -> Result<FunctionChoice> {
        Ok(FunctionChoice::LeftToTheEngine)
    }

    fn chooses_function_named(&self, _name: &str) -> bool {
        false
    }

    fn choose_list_operator(
        &self,
        _op: &str,
        _operands: &dyn Fn() -> Vec<OperandType>,
    ) -> Result<Option<OperatorChoice>> {
        Ok(None)
    }

    fn undefined_operator_error(&self, op: &str, operand_types: &[String]) -> LimboError {
        LimboError::ParseError(undefined_operator_message(op, operand_types))
    }

    fn drop_column_in_table_foreign_key(&self) -> DropColumnInTableForeignKey {
        DropColumnInTableForeignKey::Refuse
    }

    fn apply_cast(
        &self,
        _operand: &ast::Expr,
        _source: &dyn Fn() -> CastSource,
        _target: &TypeRef,
        _context: CastContext,
    ) -> Result<CastDecision> {
        Ok(CastDecision::EngineRules)
    }

    fn converts_values_before_not_null(&self) -> bool {
        false
    }

    fn foreign_key_column_count_check(&self) -> ForeignKeyColumnCountCheck {
        ForeignKeyColumnCountCheck::WhenParsed
    }
}

/// This dialect parses no statement, so it types no expression.
impl DialectTyping for DialectThatCannotParse {
    fn type_expr(
        &self,
        _expr: &mut crate::ast::Expr,
        _context: &dyn crate::ast::TypingContext,
    ) -> Result<()> {
        Ok(())
    }

    fn function(&self, _function: crate::ast::FunctionId) -> crate::dialect::FunctionInfo {
        unreachable!("DialectThatCannotParse writes no typed calls")
    }

    fn untyped(&self, _part: crate::dialect::Untyped) -> Result<()> {
        Ok(())
    }

    fn declared_type(&self, _name: &str) -> Option<crate::ast::DialectType> {
        None
    }

    fn can_be_rowid_alias(&self, _ty: &crate::ast::Type) -> bool {
        false
    }

    fn common_type(&self, _inputs: &[crate::ast::DialectType]) -> Option<crate::ast::DialectType> {
        unreachable!("DialectThatCannotParse assigns no dialect types")
    }

    fn coerce(
        &self,
        _expr: &crate::ast::Expr,
        _from: crate::ast::DialectType,
        _to: crate::ast::DialectType,
        _context: crate::dialect::CastContext,
        _engine: &dyn crate::ast::TypingContext,
    ) -> Option<crate::ast::Expr> {
        unreachable!("DialectThatCannotParse assigns no dialect types")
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

    fn check_column_type(
        &self,
        _column: &str,
        _type_def: &TypeDef,
        _array_dimensions: u32,
    ) -> Result<()> {
        Ok(())
    }

    fn check_domain_base_type(&self, _type_def: &TypeDef) -> Result<()> {
        Ok(())
    }

    fn check_ctas_column_type(&self, _column: &str, _type_name: Option<&str>) -> Result<()> {
        Ok(())
    }

    fn check_string_literal_comparison(&self, _type_name: &str) -> Result<()> {
        Ok(())
    }

    fn check_column_default(
        &self,
        _column_name: &str,
        _source: &dyn Fn() -> CastSource,
        _column_type: &TypeRef,
        _cast_target: &TypeRef,
    ) -> Result<()> {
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

    fn check_index_key_type(&self, _column_type: &TypeRef, _base_type: &TypeRef) -> Result<()> {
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
