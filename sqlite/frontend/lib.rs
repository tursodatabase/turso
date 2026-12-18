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
    resolve_builtin_function, table_sql_for_replay, undefined_operator_message, CastContext,
    CastDecision, CastSource, Catalog, ClauseKind, CompoundOrderByTerms, Dependent, DialectTyper,
    DropColumnInTableForeignKey, ExistsQuery, ForeignKeyColumnCountCheck, ForeignKeyOrder,
    FunctionChoice, OperandType, OperatorChoice, ResultAliases, ScalarFuncContext, SqliteCatalog,
    TypeRef, Visibility,
};
use turso_core::schema::{
    BTreeTable, ForeignKey, ForeignKeyTargetProblem, Index, Schema, SchemaBuilder,
    SqliteTriggerData, Trigger, TypeDef,
};
use turso_core::security::{policy::RowPolicy, roles::RoleId};
use turso_core::trigger_body::TriggerBodyBuilder;
use turso_core::{
    Connection, Dialect, DialectChecks, DialectTyping, Func, LimboError, NamespaceId, OpenOptions,
    Register, Result, ScalarFunc, Value,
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

    fn table_triggers(
        &self,
        schema: &Schema,
        namespace: NamespaceId,
        table: &str,
    ) -> Vec<Arc<Trigger>> {
        // A SQLite database keeps its triggers in sqlite_schema.
        schema
            .get_triggers_for_table(namespace, table)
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

    fn foreign_key_comparison_lookup(&self) -> turso_core::dialect::ForeignKeyComparisonLookup {
        |_, _, _| turso_core::dialect::ForeignKeyComparison::StoredValues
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
        _argument_types: Option<&dyn Fn() -> Vec<turso_core::dialect::OperandType>>,
    ) -> turso_core::Result<turso_core::SqlFunctionLookup> {
        // SQLite has no functions that users define in SQL.
        Ok(turso_core::SqlFunctionLookup::None)
    }

    fn is_stable_function(&self, _func: &turso_core::Func) -> bool {
        // The engine knows the date and time functions, which are the only
        // functions of SQLite that are stable in a statement.
        false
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

    fn schema_builder(&self, enable_custom_types: bool) -> Result<SchemaBuilder> {
        turso_core::schema::builtin::schema_builder(self.ident_rules(), enable_custom_types)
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

    fn requires_custom_types(&self) -> bool {
        false
    }

    fn virtual_columns_have_declared_types(&self) -> bool {
        false
    }

    fn compares_timestamp_with_timestamptz(&self) -> bool {
        false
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
        turso_core::dialect::push_hex_upper(out, blob);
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
/// SQLite types expressions during code generation, with no dialect types.
impl DialectTyping for SqliteDialect {
    fn type_expr(&self, _expr: &mut ast::Expr, _context: &dyn ast::TypingContext) -> Result<()> {
        Ok(())
    }

    fn function(&self, _function: ast::FunctionId) -> turso_core::dialect::FunctionInfo {
        unreachable!("SqliteDialect writes no typed calls")
    }

    // SQLite has no dialect types, so the engine's rules type every part.
    fn untyped(&self, _part: turso_core::dialect::Untyped) -> Result<()> {
        Ok(())
    }

    fn declared_type(&self, _name: &str) -> Option<ast::DialectType> {
        None
    }

    /// Only the exact name INTEGER: existing databases depend on it.
    fn can_be_rowid_alias(&self, ty: &ast::Type) -> bool {
        !ty.is_array()
            && (ty.name.eq_ignore_ascii_case("INTEGER")
                || ty.name.eq_ignore_ascii_case("[INTEGER]"))
    }

    fn common_type(&self, _inputs: &[ast::DialectType]) -> Option<ast::DialectType> {
        unreachable!("SqliteDialect assigns no dialect types")
    }

    fn coerce(
        &self,
        _expr: &ast::Expr,
        _from: ast::DialectType,
        _to: ast::DialectType,
        _context: turso_core::dialect::CastContext,
        _engine: &dyn ast::TypingContext,
    ) -> Option<ast::Expr> {
        unreachable!("SqliteDialect assigns no dialect types")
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

    /// SQLite accepts every foreign key target, without looking it up. A
    /// write with foreign keys on then fails with "foreign key mismatch".
    fn check_foreign_key_target<'a>(
        &self,
        _problem: &dyn Fn() -> Option<ForeignKeyTargetProblem<'a>>,
    ) -> Result<()> {
        Ok(())
    }

    /// SQLite accepts a foreign key whatever the types of its columns and of
    /// the columns that it references are.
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
        _column: &mut dyn FnMut(usize) -> Result<turso_core::dialect::RowCountColumn>,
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

    // Core already refuses a non-deterministic function in a schema expression, as SQLite does:
    // `CREATE INDEX i ON t (random())`.
    fn check_schema_expression_is_immutable(
        &self,
        _kind: turso_core::dialect::SelfReference,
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
