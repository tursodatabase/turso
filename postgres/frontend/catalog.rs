use crate::functions::validate_pg_input;
use crate::namespace::acl::{check_schema_usage, role_has_namespace_privilege};
use crate::namespace::namespace_oid;
use crate::pg_type::{
    built_in_array_element, built_in_type, InformationSchemaFacts, BUILT_IN_TYPES,
};
use crate::roles::predefined::{predefined_role_by_oid, predefined_role_oid, predefined_roles};
use crate::roles::{connection_roles, schema_roles, Role, RoleCatalog};
use rustc_hash::{FxHashMap as HashMap, FxHashSet as HashSet};
use std::collections::BTreeSet;
use std::fmt::{self, Debug, Display, Formatter, Write as _};
use std::marker::PhantomData;
use std::sync::Arc;
use turso_core::ast::{self, NullsOrder, RefAct, SortOrder};
use turso_core::schema::type_key::TypeKey;
use turso_core::schema::{ForeignKeyTargetProblem, RelationKind, TypeDef};
use turso_core::{
    dialect::{
        call_builtin_scalar, identity_table_sql_marker, split_identity_table_sql_marker,
        ClauseKind, DropColumnInTableForeignKey, ExistsQuery, ForeignKeyColumnCountCheck,
        ForeignKeyComparisonLookup, ForeignKeyOrder, FunctionInfo, ResultAliases,
        ScalarFuncContext, Visibility, Volatility, POSTGRES_TABLE_SQL_PREFIX,
    },
    namespace::mangle_name,
    native_ext::{VirtualTable, VirtualTableCursor, VirtualTableModule},
    schema::{
        BTreeTable, CheckConstraint, ForeignKey, Index, IndexColumn, Schema, Sequence, Table,
        UniqueSet, AUTOINCREMENT_SEQ_PREFIX,
    },
    security::policy::RowPolicy,
    security::roles::RoleId,
    text_array_literal, walk_expr, walk_expr_mut, Connection, Dialect, DialectChecks, DialectError,
    DialectTyping, Func, IOResult, LimboError, NamespaceId, NamespaceRef, OpenOptions, Register,
    Result, ScalarFunc, Statement, Value, WalkControl, MAIN_DB_ID,
};
use turso_core::{Dependent, DependentObject};
use turso_ext::{ConstraintInfo, IndexInfo, OrderByInfo, ResultCode, VTabKind};
use turso_pg_catalog::{
    CatalogTable, PgAttrdef, PgDescription, PgEnum, PgIndex, PgInitPrivs, PgNamespace, PgPolicy,
    PgSequence, PgType,
};
use turso_pg_parser::quote_identifier;
use turso_pg_parser::role_keyword::RoleKeyword;
use turso_pg_parser::sqlstate::{
    SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR,
    SQLSTATE_INVALID_FOREIGN_KEY, SQLSTATE_UNDEFINED_COLUMN, SQLSTATE_UNDEFINED_OBJECT,
    SQLSTATE_UNDEFINED_TABLE, SQLSTATE_WRONG_OBJECT_TYPE,
};

use crate::error::{not_supported, sql_parse_error, sqlstate_error};

use turso_pg_parser::translator::BOOTSTRAP_SUPERUSER_NAME;
pub use turso_pg_parser::translator::{
    is_catalog_relation_name, is_catalog_table_name, is_catalog_view_name,
};
use turso_pg_parser::translator::{PG_CLASS_OID, PG_NAMESPACE_OID};

/// PostgreSQL uses OID zero when no object is referenced.
const PG_INVALID_OID: i64 = 0;
pub(crate) const PG_DATABASE_OWNER_OID: i64 = 6171;
/// The owner of the public schema, which PostgreSQL makes for every database.
/// It is listed in pg_roles but is not a role of the engine.
pub(crate) const PG_DATABASE_OWNER_NAME: &str = "pg_database_owner";
/// pg_depend uses column zero for a whole object; table columns are numbered from one.
const WHOLE_OBJECT_COLUMN_NUMBER: i64 = 0;

/// The name prefix of a table's automatic indexes.
const PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX: &str = "sqlite_autoindex_";

/// The first synthetic constraint oid. Constraints are not relations and
/// have no stored oid, so theirs are positional; they start far above the
/// catalog's relation oids, so they never meet one.
const CONSTRAINT_OID_START: i64 = 1 << 30;

#[derive(Debug, Default)]
pub struct PostgresDialect {
    execution: ExecutionMode,
}

/// Whether the planner requires native implementations of typed operations.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ExecutionMode {
    /// Allow storage operations for expressions that have no native implementation.
    #[default]
    Storage,
    /// Require a native implementation or return SQLSTATE 0A000.
    NativeOnly,
}

impl PostgresDialect {
    pub fn with_execution_mode(execution: ExecutionMode) -> Self {
        PostgresDialect { execution }
    }

    fn parse_statement(
        &self,
        conn: Option<&Arc<Connection>>,
        sql: &str,
    ) -> Result<(Option<ast::Cmd>, usize)> {
        // Engine-generated helper statements and pragmas are canonical SQLite
        // text that pg_query rejects, so anything the PostgreSQL parser cannot
        // handle falls back to SQLite parsing.
        let Ok(parse_result) = turso_pg_parser::parse(sql) else {
            return self.parse_internal(sql);
        };
        let stmts = &parse_result.protobuf.stmts;
        if stmts.is_empty() {
            return Ok((None, sql.len()));
        }
        // The translator consumes the first statement only; report how many
        // input bytes it covers so multi-statement iteration can resume after
        // it. pg_query records where the next statement starts, which also
        // accounts for the semicolon and any trailing whitespace in between.
        let consumed = match stmts.get(1) {
            Some(next) => next.stmt_location as usize,
            None => sql.len(),
        };
        let translator =
            turso_pg_parser::translator::PostgreSQLTranslator::new().with_source_text(sql);
        match translator.prepare_with_prereqs(&parse_result) {
            Ok(translated) => Ok((Some(translated.cmd), consumed)),
            Err(e) if conn.is_some() && turso_pg_parser::is_query(&parse_result) => {
                Err(crate::error::sql_parse_error(e))
            }
            Err(_) => self.parse_internal(sql),
        }
    }
}

impl Dialect for PostgresDialect {
    fn type_of(
        &self,
        expr: &turso_core::ast::Expr,
        typer: &turso_core::dialect::ExprTyper,
    ) -> turso_core::dialect::ExprType {
        crate::typing::type_of(expr, typer)
    }

    fn name(&self) -> &'static str {
        "postgres"
    }

    fn format_error(&self, error: LimboError) -> LimboError {
        error
    }

    fn compares_timestamp_with_timestamptz(&self) -> bool {
        true
    }

    fn virtual_columns_have_declared_types(&self) -> bool {
        true
    }

    fn parse(&self, sql: &str) -> Result<(Option<turso_core::ast::Cmd>, usize)> {
        self.parse_statement(None, sql)
    }

    fn parse_for_prepare(
        &self,
        conn: &Arc<Connection>,
        sql: &str,
    ) -> Result<(Option<ast::Cmd>, usize)> {
        self.parse_statement(Some(conn), sql)
    }

    fn parse_internal(&self, sql: &str) -> Result<(Option<turso_core::ast::Cmd>, usize)> {
        let mut parser = turso_parser::parser::Parser::new(sql.as_bytes());
        let mut cmd = parser.next_cmd()?;
        if let Some(turso_core::ast::Cmd::Stmt(stmt)) = &mut cmd {
            crate::role_keywords::restore_in_stmt(stmt)?;
        }
        Ok((cmd, parser.offset()))
    }

    // See the feature test_assign of turso_pg_parser.
    #[cfg(feature = "test_assign")]
    fn trigger_assign_function(&self) -> Option<&'static str> {
        Some(turso_pg_parser::translator::TEST_ASSIGN_FUNCTION)
    }

    // Only a test build has the marker function.
    #[cfg(not(feature = "test_assign"))]
    fn trigger_assign_function(&self) -> Option<&'static str> {
        None
    }

    fn parse_internal_column_definition(
        &self,
        sql: &str,
    ) -> Result<turso_core::ast::ColumnDefinition> {
        let mut column =
            turso_parser::parser::Parser::new(sql.as_bytes()).parse_column_definition(true)?;
        crate::role_keywords::restore_in_column(&mut column)?;
        Ok(column)
    }

    fn get_internal_dialect(&self) -> Arc<dyn Dialect> {
        Arc::new(turso_sqlite::SqliteDialect)
    }

    fn parse_table_sql(&self, sql: &str, root_page: i64) -> Result<BTreeTable> {
        // Schema rows written by internal SQLite paths (e.g. sqlite_sequence)
        // carry no frontend marker and are plain SQLite SQL.
        let Some(raw_sql) = decode_stored_pg_schema_sql(sql) else {
            let turso_core::ast::Stmt::CreateTable { tbl_name, body, .. } =
                canonical_table_sql_ast(self, sql)?
            else {
                unreachable!("canonical_table_sql_ast returned a non-CREATE TABLE statement");
            };
            let table = BTreeTable::from_create_table_ast(
                &tbl_name,
                &body,
                root_page,
                true,
                self.ident_rules(),
            )?;
            if !table.has_rowid {
                return Err(sqlstate_error(
                    SQLSTATE_FEATURE_NOT_SUPPORTED,
                    format!(
                        "PostgreSQL does not support WITHOUT ROWID table '{}'",
                        table.name.key()
                    ),
                    None,
                ));
            }
            return Ok(table);
        };

        let parse_result = turso_pg_parser::parse_stored_table(raw_sql).map_err(sql_parse_error)?;
        let translator =
            turso_pg_parser::translator::PostgreSQLTranslator::new().with_source_text(raw_sql);
        let stmt = translator.prepare(&parse_result).map_err(sql_parse_error)?;
        match stmt {
            turso_core::ast::Stmt::CreateTable { tbl_name, body, .. } => {
                let table = BTreeTable::from_create_table_ast(
                    &tbl_name,
                    &body,
                    root_page,
                    true,
                    self.ident_rules(),
                )?;
                Ok(table)
            }
            _ => Err(sqlstate_error(
                SQLSTATE_INTERNAL_ERROR,
                "expected CREATE TABLE statement",
                None,
            )),
        }
    }

    fn parse_table_sql_ast(&self, sql: &str) -> Result<turso_core::ast::Stmt> {
        // Schema rows written by internal SQLite paths (e.g. sqlite_sequence)
        // carry no frontend marker and are plain SQLite SQL.
        let Some(raw_sql) = decode_stored_pg_schema_sql(sql) else {
            return canonical_table_sql_ast(self, sql);
        };

        let parse_result = turso_pg_parser::parse_stored_table(raw_sql).map_err(sql_parse_error)?;
        let translator =
            turso_pg_parser::translator::PostgreSQLTranslator::new().with_source_text(raw_sql);
        let stmt = translator.prepare(&parse_result).map_err(sql_parse_error)?;
        match stmt {
            stmt @ turso_core::ast::Stmt::CreateTable { .. } => Ok(stmt),
            _ => Err(sqlstate_error(
                SQLSTATE_INTERNAL_ERROR,
                "expected CREATE TABLE statement",
                None,
            )),
        }
    }

    fn table_sql_for_replay(&self, sql: &str) -> Result<String> {
        let Some(raw_sql) = decode_stored_pg_schema_sql(sql) else {
            return turso_core::dialect::table_sql_for_replay(self, sql);
        };

        let stmt = self.parse_table_sql_ast(sql)?;
        let turso_core::ast::Stmt::CreateTable {
            mut tbl_name,
            temporary,
            if_not_exists,
            body,
        } = stmt
        else {
            unreachable!("parse_table_sql_ast returned a non-CREATE TABLE statement");
        };

        // Unqualified statements replay as the original PostgreSQL DDL. A
        // schema-qualified statement targets an attached database the replay
        // destination does not have, so re-render the translated AST without
        // the qualifier; the canonical text round-trips through the SQLite
        // fallback in `Dialect::parse`.
        if tbl_name.namespace.take().is_none() {
            return Ok(raw_sql.to_string());
        }

        Ok(turso_core::ast::Stmt::CreateTable {
            tbl_name,
            temporary,
            if_not_exists,
            body,
        }
        .to_string())
    }

    fn format_table_sql(
        &self,
        input: &str,
        tbl_name: &turso_core::ast::QualifiedName,
        _body: &turso_core::ast::CreateTableBody,
    ) -> Result<String> {
        let sql = turso_pg_parser::name_create_table(input, tbl_name.name.as_str())
            .unwrap_or_else(|_| input.to_string());
        Ok(encode_pg_schema_sql(&sql))
    }

    fn format_rewritten_table_sql(&self, stmt: &turso_core::ast::Stmt) -> Result<String> {
        let turso_core::ast::Stmt::CreateTable { tbl_name, body, .. } = stmt else {
            return Err(LimboError::InternalError(
                "format_rewritten_table_sql requires CREATE TABLE".to_string(),
            ));
        };
        let sql = turso_core::dialect::format_table_sql(tbl_name, body)?;
        let identity_marker = identity_table_sql_marker(
            table_columns(body)
                .iter()
                .enumerate()
                .filter_map(|(position, column)| Some((position, column.identity_kind()?))),
        );
        Ok(format!("{identity_marker}{sql}"))
    }

    fn schema_builder(
        &self,
        enable_custom_types: bool,
    ) -> Result<turso_core::schema::SchemaBuilder> {
        let builder =
            turso_core::schema::builtin::schema_builder(self.ident_rules(), enable_custom_types)?;
        if !enable_custom_types {
            return Ok(builder);
        }
        crate::pg_type::register_builtin_types(builder)
    }

    fn register_native_extensions(&self, options: OpenOptions) -> OpenOptions {
        let options = crate::functions::register_functions(options);
        register_catalog_modules(options)
    }

    fn exec_scalar_function(
        &self,
        conn: &Connection,
        name: &str,
        _args: &[Value],
    ) -> Result<Value> {
        // The engine gets the value of a role keyword as from a function of
        // the dialect that has the name of the keyword. CURRENT_USER, CURRENT_ROLE and USER
        // are the same value in PostgreSQL.
        let Some(keyword) = RoleKeyword::from_word(name) else {
            return Err(LimboError::ParseError(format!("no such function: {name}")));
        };
        Ok(Value::build_text(crate::functions::role_keyword_name(
            conn, keyword,
        )?))
    }

    fn is_value_keyword(&self, word: &str) -> bool {
        RoleKeyword::from_word(word).is_some()
    }

    // FIXME(pg-catalog): PostgreSQL makes a Const of a literal when it
    // analyzes the statement, and reports text that the type does not
    // accept there, so a Const cannot fail. The translator writes the
    // constants below as casts, as it writes casts of a user. A translator
    // that writes `Expr::TypedConst` would replace this.
    fn is_constant_that_cannot_fail(&self, expr: &ast::Expr) -> bool {
        turso_pg_parser::translator::PostgreSQLTranslator::is_constant_that_cannot_fail(expr)
    }

    fn is_stable_function(&self, func: &Func) -> bool {
        // The functions of the frontend are extension functions to the
        // engine.
        matches!(func, Func::External(function) if crate::procs::is_stable(&function.name))
    }

    fn resolve_function(&self, name: &str, arg_count: usize) -> Result<Option<Func>> {
        // FIXME(pg-minmax-expr): GREATEST and LEAST are the nodes MinMaxExpr in
        // PostgreSQL. The translator writes them as calls of two names that
        // PostgreSQL does not have, and the engine runs them as its scalar max
        // and min, which order the values of a registered type as the type
        // orders them. A node of its own replaces this.
        if arg_count > 0 {
            match name {
                turso_pg_parser::functions::GREATEST_FUNCTION => {
                    return Ok(Some(Func::Scalar(ScalarFunc::Max)))
                }
                turso_pg_parser::functions::LEAST_FUNCTION => {
                    return Ok(Some(Func::Scalar(ScalarFunc::Min)))
                }
                _ => {}
            }
        }
        // FIXME(pg-proc-only): `position(needle IN haystack)` is the call of
        // `position` with the haystack first, which has the rows textpos,
        // byteapos and bitposition in pg_proc. The engine runs it as its
        // `strpos`, which finds a needle in text and in bytes. The rows
        // replace this.
        if name == "position" && arg_count == 2 {
            return turso_core::dialect::resolve_builtin_function("strpos", arg_count);
        }
        // FIXME(pg-proc-only): Do not use this. The last line of this function
        // runs a SQLite function for any name that no row of `PROCS` has, on the
        // stored form of the arguments, which has another meaning in
        // PostgreSQL. Every call must be
        // resolved through pg_proc (`resolve/`) and run the function of the
        // `prosrc` of its row (`proc_functions.rs`). A function that is missing is
        // translated from the C code of PostgreSQL to Rust. Do not add code
        // that depends on this fall-through. It is to be removed.
        if crate::procs::is_native(name) {
            return Ok(None);
        }
        // FIXME(pg-catalog): pg_proc has trunc(numeric, integer), but the
        // trunc() of SQLite takes one argument. choose_function runs a call
        // with a numeric first argument as the function of the frontend, so
        // the SQLite argument count does not decide here, and the translator
        // checks it for a call that the engine runs. A lookup of the argument
        // types in pg_proc replaces this.
        if crate::pg_type::numeric_function_takes(&name.to_ascii_lowercase(), arg_count) {
            return turso_core::Func::resolve_function(name, arg_count);
        }
        // The translator uses internal JSON helpers such as json_type.
        // A same-named PostgreSQL function, however, has its own signature
        // and cannot be dispatched to SQLite's JSON implementation.
        let function = turso_core::dialect::resolve_builtin_function(name, arg_count)?;
        if matches!(function, Some(Func::Json(_))) && crate::procs::has_pg_proc_name(name) {
            return Ok(None);
        }
        Ok(function)
    }

    fn resolve_sql_function(
        &self,
        scope: &turso_core::FunctionScope<'_>,
        name: &str,
        argument_count: usize,
        selected: Option<ast::FunctionId>,
    ) -> Result<turso_core::SqlFunctionLookup> {
        crate::sql_functions::resolve_sql_function(scope, name, argument_count, selected)
    }

    fn call_scalar(
        &self,
        context: &ScalarFuncContext<'_>,
        func: &ScalarFunc,
        args: &[Register],
    ) -> Result<Value> {
        crate::function_choice::reject_stored_numeric(&func.to_string(), args)?;
        call_builtin_scalar(context, func, args)
    }

    fn choose_operator(
        &self,
        op: &str,
        operands: &dyn Fn() -> Vec<turso_core::dialect::OperandType>,
    ) -> Result<turso_core::dialect::OperatorChoice> {
        crate::operators::choose_operator(op, &operands())
    }

    fn choose_common_type(
        &self,
        construct: &str,
        inputs: &dyn Fn() -> Vec<turso_core::dialect::OperandType>,
    ) -> Result<Option<turso_core::ast::Type>> {
        Ok(
            crate::operators::common_type_name(construct, &inputs())?.map(|name| {
                turso_core::ast::Type {
                    name: name.to_string(),
                    size: None,
                    array_dimensions: 0,
                }
            }),
        )
    }

    fn core_checks_check_constraint_types(&self) -> bool {
        false
    }

    fn chooses_function_named(&self, name: &str) -> bool {
        crate::function_choice::is_network_function_name(name)
    }

    fn choose_function(
        &self,
        name: &str,
        windowed: bool,
        args: &dyn Fn() -> Vec<turso_core::dialect::OperandType>,
    ) -> Result<turso_core::dialect::FunctionChoice> {
        crate::function_choice::choose_function(name, windowed, args)
    }

    fn choose_list_operator(
        &self,
        op: &str,
        operands: &dyn Fn() -> Vec<turso_core::dialect::OperandType>,
    ) -> Result<Option<turso_core::dialect::OperatorChoice>> {
        crate::operators::choose_list_operator(op, &operands())
    }

    fn undefined_operator_error(&self, op: &str, operand_types: &[String]) -> LimboError {
        let names: Vec<String> = operand_types
            .iter()
            .map(|name| {
                pg_type_oid(name).map_or_else(
                    || name.clone(),
                    |oid| crate::functions::format_type(oid, None),
                )
            })
            .collect();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        crate::functions::undefined_operator_of(op, &names)
    }

    fn apply_cast(
        &self,
        operand: &turso_core::ast::Expr,
        source: &dyn Fn() -> turso_core::dialect::CastSource,
        target: &turso_core::dialect::TypeRef,
        context: turso_core::dialect::CastContext,
    ) -> Result<turso_core::dialect::CastDecision> {
        crate::cast_planning::apply_cast(operand, source, target, context)
    }

    fn requires_custom_types(&self) -> bool {
        true
    }

    fn qualified_column_uses_nearest_table_only(&self) -> bool {
        true
    }

    fn table_function_arguments_read_only_earlier_tables(&self) -> bool {
        true
    }

    fn join_condition_reads_only_tables_since_comma(&self) -> bool {
        true
    }

    fn merged_columns_first(&self) -> bool {
        true
    }

    fn unknown_qualifier_is_missing_table(&self) -> bool {
        true
    }

    fn returning_sees_from(&self) -> bool {
        true
    }

    fn returning_uses_table_name(&self) -> bool {
        false
    }

    fn result_column_name_from_subquery(
        &self,
        expr: &ast::Expr,
        first_column_name: &dyn Fn(ast::TableInternalId) -> Option<String>,
    ) -> Option<String> {
        // The translator gives a column no name only when this chain ends in
        // a scalar subquery with a `*` target (`ColumnName::OfStarSubquery`).
        // It writes a subscript as a call of array_element or array_slice on
        // the array.
        let name_from =
            |expr: &ast::Expr| self.result_column_name_from_subquery(expr, first_column_name);
        match expr {
            ast::Expr::SubqueryResult {
                subquery_id,
                lhs: None,
                query_type: ast::SubqueryType::RowValue { .. },
                ..
            } => Some(first_column_name(*subquery_id).unwrap_or_else(|| "?column?".to_string())),
            ast::Expr::Resolved { expr, .. }
            | ast::Expr::Cast { expr, .. }
            | ast::Expr::Collate(expr, _) => name_from(expr),
            ast::Expr::Case {
                else_expr: Some(else_expr),
                ..
            } => name_from(else_expr),
            ast::Expr::Parenthesized(exprs) if exprs.len() == 1 => name_from(&exprs[0]),
            ast::Expr::FunctionCall { name, args, .. }
                if name.as_str().eq_ignore_ascii_case("array_element")
                    || name.as_str().eq_ignore_ascii_case("array_slice") =>
            {
                name_from(args.first()?)
            }
            _ => None,
        }
    }

    fn clause_scope(&self, clause: ClauseKind) -> Visibility {
        Visibility {
            result_aliases: match clause {
                ClauseKind::GroupBy | ClauseKind::OrderBy => ResultAliases::WholeTerm,
                ClauseKind::Where
                | ClauseKind::On
                | ClauseKind::Having
                | ClauseKind::LimitOffset => ResultAliases::None,
            },
            enclosing_queries: true,
        }
    }

    fn bind_offset_first(&self) -> bool {
        true
    }

    fn bind_update_where_first(&self) -> bool {
        true
    }

    fn cte_body_sees_queries_around_its_use(&self) -> bool {
        false
    }

    /// simplify_EXISTS_query (subselect.c) keeps the target list of a query
    /// with set operations, aggregates, window functions, HAVING, OFFSET, or a
    /// LIMIT that is not a constant greater than 0 or NULL. It also keeps it
    /// for grouping sets, set-returning functions in the target list, FOR
    /// UPDATE and data-modifying CTEs, but tursopg refuses these queries
    /// before it plans them.
    fn exists_drops_result_columns(&self, query: &ExistsQuery) -> bool {
        let ExistsQuery {
            set_operation,
            having,
            aggregates_or_windows,
            offset,
            limit_not_positive_constant,
        } = *query;
        // Before binding it is not known whether the query computes
        // aggregates, so the target list may be kept. PostgreSQL's parse
        // analysis checks the whole target list before its planner drops it.
        let aggregates_or_windows = aggregates_or_windows.unwrap_or(true);
        !(set_operation || having || aggregates_or_windows || offset || limit_not_positive_constant)
    }

    fn binding_stops_at_first_error(&self) -> bool {
        true
    }

    fn sort_term_allows_aggregate(&self) -> bool {
        true
    }

    fn update_from_set_computes_aggregates(&self) -> bool {
        false
    }

    fn having_makes_query_grouped(&self) -> bool {
        true
    }

    fn binds_names_at_create(&self) -> bool {
        true
    }

    fn relation_name_in_messages(
        &self,
        connection: &Connection,
        schema: &Schema,
        namespace: NamespaceId,
        name: &str,
    ) -> String {
        relation_name(connection, schema, namespace, name)
    }

    fn relation_dependents(
        &self,
        schema: &Schema,
        namespace: NamespaceId,
        name: &str,
    ) -> Vec<Dependent> {
        relation_dependents(schema, namespace, name)
    }

    fn supports_namespaces(&self) -> bool {
        true
    }

    // FIXME(pg-catalog): PostgreSQL fires the row triggers of one event in
    // the order of their names. The trigger that a foreign key has on its
    // parent table has the name RI_ConstraintTrigger_a_<oid>, with the OID of
    // the trigger. PostgreSQL compares the names as text, so the keys apply
    // in the order in which they were created only while the OIDs have the
    // same number of digits. Turso has no such triggers. It orders the keys
    // by the place of the child table in the schema rows, and then by the
    // place of the key in the table. A pg_trigger row for each foreign key
    // would replace this.
    fn foreign_key_order(&self) -> ForeignKeyOrder {
        ForeignKeyOrder::OldestFirst
    }

    // FIXME(pg-triggers): PostgreSQL puts the triggers of the keys that
    // reference a deleted or updated row in a queue, and the triggers that an
    // action fires go to the end of that queue. So `ON DELETE RESTRICT` and
    // `ON UPDATE RESTRICT` see the actions of the older keys of the row, but
    // not the changes that those actions cascade to. Turso runs an action
    // together with all that it causes. RESTRICT at its turn would then pass
    // where PostgreSQL fails, so the check comes first. It fails where
    // PostgreSQL passes when the action of an older key changes the same
    // child row first: PostgreSQL 18.6 updates the child row of
    // `x REFERENCES p(u) ON UPDATE CASCADE` and a later
    // `x REFERENCES p(u) ON UPDATE RESTRICT` when `p.u` changes. A queue of
    // trigger events for each statement would replace this.
    fn checks_restrict_before_actions(&self) -> bool {
        true
    }

    fn table_removal_runs_foreign_key_actions(&self) -> bool {
        false
    }

    fn foreign_key_comparison_lookup(&self) -> ForeignKeyComparisonLookup {
        crate::foreign_keys::foreign_key_comparison
    }

    fn unchanged_child_key_check(&self) -> turso_core::dialect::UnchangedChildKeyCheck {
        turso_core::dialect::UnchangedChildKeyCheck::RowsOfThisTransaction
    }

    fn enforces_foreign_keys_by_default(&self) -> bool {
        true
    }

    fn ident_rules(&self) -> &'static dyn turso_core::schema::ident::IdentRules {
        crate::identifiers::PostgresIdentRules::get()
    }

    fn relation_names_unique_across_kinds(&self) -> bool {
        true
    }

    fn catalog(&self) -> &dyn turso_core::Catalog {
        &crate::classes::PostgresCatalog
    }

    /// The built-in superuser is found by its name, `postgres`, too.
    fn role_by_name(&self, schema: &Schema, name: &str) -> Option<RoleId> {
        engine_role_by_name(schema_roles(schema), name)
    }

    fn role_is_superuser(&self, schema: &Schema, role: RoleId) -> bool {
        schema_roles(schema).is_superuser(role)
    }

    fn role_bypass_rls(&self, schema: &Schema, role: RoleId) -> bool {
        schema_roles(schema).bypass_rls(role)
    }

    fn can_set_role(&self, schema: &Schema, member: RoleId, role: RoleId) -> bool {
        schema_roles(schema).can_set_role(member, role)
    }

    fn role_has_privileges_of(&self, schema: &Schema, member: RoleId, role: RoleId) -> bool {
        schema_roles(schema).has_privileges_of(member, role)
    }

    fn relation_owner(
        &self,
        schema: &Schema,
        namespace: NamespaceId,
        name: &str,
    ) -> Option<RoleId> {
        crate::classes::relation_owner(schema, namespace, name)
    }

    fn owned_sequences(
        &self,
        schema: &Schema,
        namespace: NamespaceId,
        table: &str,
        column: Option<&str>,
    ) -> Vec<String> {
        crate::classes::owned_sequences(schema, namespace, table, column)
    }

    fn role_has_relation_privilege(
        &self,
        schema: &Schema,
        namespace: NamespaceId,
        name: &str,
        role: RoleId,
        privilege: ast::Privilege,
    ) -> bool {
        crate::classes::role_has_relation_privilege(schema, namespace, name, role, privilege)
    }

    fn role_has_column_privilege(
        &self,
        schema: &Schema,
        namespace: NamespaceId,
        name: &str,
        column: &str,
        role: RoleId,
        privilege: ast::Privilege,
    ) -> bool {
        crate::classes::role_has_column_privilege(schema, namespace, name, column, role, privilege)
    }

    fn role_has_any_column_privilege(
        &self,
        schema: &Schema,
        namespace: NamespaceId,
        name: &str,
        role: RoleId,
        privilege: ast::Privilege,
    ) -> bool {
        crate::classes::role_has_any_column_privilege(schema, namespace, name, role, privilege)
    }

    fn role_has_namespace_privilege(
        &self,
        schema: &Schema,
        namespace: NamespaceId,
        role: RoleId,
        privilege: ast::Privilege,
    ) -> bool {
        role_has_namespace_privilege(schema, namespace, role, privilege)
    }

    fn table_rls_enabled(&self, schema: &Schema, namespace: NamespaceId, name: &str) -> bool {
        crate::classes::table_rls_enabled(schema, namespace, name)
    }

    fn row_security_policies<'a>(
        &self,
        schema: &'a Schema,
        namespace: NamespaceId,
        name: &str,
    ) -> &'a [turso_core::security::policy::RowPolicy] {
        crate::classes::row_security_policies(schema, namespace, name)
    }

    fn default_namespaces(&self) -> &'static [(NamespaceId, &'static str)] {
        &[(crate::namespace::PUBLIC_NAMESPACE, "public")]
    }

    fn upsert_rejects_row_written_by_same_statement(&self) -> bool {
        true
    }

    fn rejects_scalar_subquery_with_several_rows(&self) -> bool {
        true
    }

    fn errors_on_zero_divisor(&self) -> bool {
        true
    }

    fn evaluates_failing_constants_when_reached(&self) -> bool {
        false
    }

    fn write_array_blob_element(&self, out: &mut String, blob: &[u8]) {
        out.push_str(&crate::text::encode_bytea(blob, true));
    }

    fn distinct_order_by_must_be_result_column(&self) -> bool {
        true
    }

    fn constraint_errors_show_values(&self) -> bool {
        true
    }

    fn generates_integer_primary_keys(&self) -> bool {
        false
    }

    // FIXME(pg-identifiers): PostgreSQL fires the triggers of an event in the
    // byte order of their names: `tgname` has the collation C, so `"B"` and
    // `"Z_"` run before `a`. The schema keeps a quoted name of tursopg in
    // lowercase, so `"B"` runs after `a`. A schema that keeps the case of a
    // quoted name, as PostgreSQL does, makes this order the same.
    fn fires_triggers_in_name_order(&self) -> bool {
        true
    }

    fn drop_column_in_table_foreign_key(&self) -> DropColumnInTableForeignKey {
        DropColumnInTableForeignKey::DropConstraint
    }

    fn foreign_key_column_count_check(&self) -> ForeignKeyColumnCountCheck {
        ForeignKeyColumnCountCheck::AfterTargetLookup
    }

    fn mod_of_integers_is_integer(&self) -> bool {
        true
    }

    fn sum_counts_infinite_inputs(&self) -> bool {
        true
    }

    fn nan_is_a_value(&self) -> bool {
        true
    }

    fn add_column_computes_default_for_existing_rows(&self) -> bool {
        true
    }

    fn converts_values_before_not_null(&self) -> bool {
        true
    }

    fn allows_qualified_columns_in_index_terms(&self) -> bool {
        true
    }

    fn json_contains_function(&self) -> Option<&'static str> {
        Some("jsonb_contains")
    }

    fn checks(&self) -> &dyn DialectChecks {
        self
    }

    fn typing(&self) -> &dyn DialectTyping {
        self
    }
}

impl DialectTyping for PostgresDialect {
    fn begin_statement(
        &self,
        connection: &std::sync::Arc<turso_core::Connection>,
        statement: &turso_core::ast::Stmt,
    ) -> turso_core::Result<Option<Box<dyn turso_core::dialect::StatementTyping>>> {
        crate::typing_hook::begin_statement(connection, statement)
    }

    fn type_expr(
        &self,
        expr: &mut turso_core::ast::Expr,
        _context: &dyn turso_core::ast::TypingContext,
    ) -> Result<()> {
        if self.execution != ExecutionMode::NativeOnly {
            return Ok(());
        }
        // A typed parent can still contain an operation left for storage execution.
        walk_expr(expr, &mut |node| {
            let operation = match node {
                ast::Expr::Binary(_, op, _) => <&str>::from(op),
                ast::Expr::Unary(ast::UnaryOperator::Not, _) => return Ok(WalkControl::Continue),
                ast::Expr::Unary(op, _) => <&str>::from(op),
                ast::Expr::Like { .. } => "pattern comparison",
                ast::Expr::Cast { .. } => "cast",
                _ => return Ok(WalkControl::Continue),
            };
            Err(crate::error::not_supported(format!(
                "{operation} without a typed implementation"
            )))
        })?;
        Ok(())
    }

    fn bind_index_expression(
        &self,
        expr: &mut turso_core::ast::Expr,
        table: &turso_core::schema::Table,
        predicate: bool,
        schema: &turso_core::schema::Schema,
        syms: &turso_core::SymbolTable,
    ) -> turso_core::Result<()> {
        crate::typing_hook::bind_index_expression(expr, table, predicate, schema, syms)
    }

    fn check_constraint(
        &self,
        connection: &std::sync::Arc<turso_core::Connection>,
        expr: &turso_core::ast::Expr,
        table: &turso_core::schema::Table,
    ) -> Result<()> {
        crate::typing_hook::check_constraint(connection, expr, table)
    }

    fn bind_column_default(
        &self,
        expr: &mut turso_core::ast::Expr,
        column: &turso_core::schema::Column,
        connection: Option<&std::sync::Arc<turso_core::Connection>>,
        schema: &turso_core::schema::Schema,
        syms: &turso_core::SymbolTable,
    ) -> turso_core::Result<()> {
        crate::typing_hook::bind_column_default(expr, column, connection, schema, syms)
    }

    fn function(&self, function: turso_core::ast::FunctionId) -> FunctionInfo {
        // The typer takes each function of a typed call from
        // pg_operator.oprcode or pg_cast.castfunc, so pg_proc has it.
        let row = turso_pg_catalog::PgProc::by_oid(function.0)
            .expect("the function of a typed call is a pg_proc row");
        FunctionInfo {
            strict: row.proisstrict,
            leakproof: row.proleakproof,
            volatility: match row.provolatile {
                'i' => Volatility::Immutable,
                's' => Volatility::Stable,
                'v' => Volatility::Volatile,
                other => unreachable!("pg_proc.provolatile is i, s or v, not {other}"),
            },
        }
    }

    fn declared_type(
        &self,
        column: &turso_core::schema::Column,
        schema: &Schema,
    ) -> Option<ast::DialectType> {
        stored_column_type(schema, column)
    }

    fn cast_target(
        &self,
        ty: turso_core::ast::DialectType,
        schema: &turso_core::schema::Schema,
    ) -> Result<(turso_core::schema::ResolvedType, turso_core::ast::Type)> {
        let (def, declaration) = crate::typing::storage_declaration(ty, schema)?;
        Ok((schema.resolve_registered_type(def)?, declaration))
    }

    fn cast_source(
        &self,
        ty: turso_core::ast::DialectType,
        schema: &Schema,
    ) -> turso_core::dialect::CastSource {
        use turso_core::dialect::{CastSource, TypeIdentity, TypeRef};
        if ty.id.0 == 705 {
            return CastSource::Untyped;
        }
        let Some((mut def, array_dimensions)) = crate::typing::registered_type(ty.id, schema)
        else {
            return CastSource::Unsupported(ty);
        };
        if def.is_domain {
            if let Ok(Some(base)) = schema.without_domains(&def) {
                def = base;
            }
        }
        CastSource::Typed(
            TypeRef {
                identity: TypeIdentity::Registered(def),
                array_dimensions,
                modifiers: vec![],
            },
            Some(ty),
        )
    }

    fn coerce(
        &self,
        expr: &turso_core::ast::Expr,
        from: turso_core::ast::DialectType,
        to: turso_core::ast::DialectType,
        context: turso_core::dialect::CastContext,
        engine: &dyn turso_core::ast::TypingContext,
    ) -> Result<Option<turso_core::ast::Expr>> {
        // Combining two arms can be the first use to constrain a parameter.
        // Its value arrives in the chosen type, without a cast from text.
        if from.id.0 == 705 {
            if let ast::Expr::Parameter(p) = expr {
                return Ok(Some(ast::Expr::Parameter(ast::Parameter::declared(
                    p.index, to,
                ))));
            }
        }
        let context = match context {
            turso_core::dialect::CastContext::Implicit => turso_pg_typing::Coercion::Implicit,
            turso_core::dialect::CastContext::Assignment => turso_pg_typing::Coercion::Assignment,
            turso_core::dialect::CastContext::Explicit => turso_pg_typing::Coercion::Explicit,
        };
        let converted = turso_pg_typing::coerce(
            expr.clone(),
            from,
            to,
            context,
            &turso_pg_typing::Builtins,
            engine,
        )
        .ok();
        if converted.is_none() && self.execution == ExecutionMode::NativeOnly {
            return Err(crate::error::not_supported(format!(
                "a conversion without a native implementation ({context:?})"
            )));
        }
        Ok(converted)
    }
}

impl DialectChecks for PostgresDialect {
    fn validate_attach(&self) -> Result<()> {
        Err(sqlstate_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            "ATTACH and DETACH are not supported by the PostgreSQL frontend",
            None,
        ))
    }

    fn check_capture_data_changes(&self) -> Result<()> {
        Err(LimboError::ParseError(
            "capture_data_changes is not supported with this frontend".to_string(),
        ))
    }

    fn check_column_type(
        &self,
        column: &str,
        type_def: &turso_core::schema::TypeDef,
        array_dimensions: u32,
    ) -> Result<()> {
        if !type_def.is_pseudo {
            return Ok(());
        }
        Err(sqlstate_error(
            turso_pg_parser::sqlstate::SQLSTATE_INVALID_TABLE_DEFINITION,
            format!(
                "column \"{column}\" has pseudo-type {}{}",
                type_def.display_name(),
                "[]".repeat(array_dimensions as usize)
            ),
            None,
        ))
    }

    fn check_domain_base_type(&self, type_def: &turso_core::schema::TypeDef) -> Result<()> {
        if !type_def.is_pseudo {
            return Ok(());
        }
        Err(sqlstate_error(
            turso_pg_parser::sqlstate::SQLSTATE_DATATYPE_MISMATCH,
            format!(
                "\"{}\" is not a valid base type for a domain",
                type_def.display_name()
            ),
            None,
        ))
    }

    fn check_ctas_column_type(&self, column: &str, type_name: Option<&str>) -> Result<()> {
        let sqlstate = turso_pg_parser::sqlstate::SQLSTATE_FEATURE_NOT_SUPPORTED;
        Err(match type_name {
            Some(type_name) => crate::error::sqlstate_error_with_hint(
                sqlstate,
                format!(
                    "CREATE TABLE AS with a column of type {type_name} is not supported (column \"{column}\")"
                ),
                "Create the table with CREATE TABLE, then fill it with INSERT ... SELECT.",
            ),
            None => crate::error::sqlstate_error(
                sqlstate,
                format!(
                    "CREATE TABLE AS with a column whose type cannot be determined is not supported (column \"{column}\")"
                ),
                None,
            ),
        })
    }

    // FIXME(registered-types): PostgreSQL reads the literal as the type. Here the statement is not analyzed before this expression is compiled, so nothing read it, and it is refused. A typed expression tree that every context analyzes once reads it.
    fn check_string_literal_comparison(&self, type_name: &str) -> Result<()> {
        Err(crate::error::sqlstate_error_with_hint(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            format!(
                "a string literal compared with a value of type {type_name} is not supported here"
            ),
            format!("Write the literal as '...'::{type_name}."),
        ))
    }

    fn check_foreign_key_target<'a>(
        &self,
        problem: &dyn Fn() -> Option<ForeignKeyTargetProblem<'a>>,
    ) -> Result<()> {
        let Some(problem) = problem() else {
            return Ok(());
        };
        Err(match problem {
            ForeignKeyTargetProblem::MissingRelation { relation } => sqlstate_error(
                SQLSTATE_UNDEFINED_TABLE,
                format!("relation \"{relation}\" does not exist"),
                None,
            ),
            // FIXME(pg-catalog): PostgreSQL refuses a foreign key to a table
            // of pg_catalog with 42501, because it is a system catalog, and to
            // a view of pg_catalog with 42809, because it checks the relation
            // kind first (ATAddForeignKeyConstraint). This code tells the two
            // apart by name. It sees them only as virtual tables, because
            // tursopg serves every catalog either as a virtual table or
            // through a virtual table overlay, so a catalog stored as a plain
            // B-tree table without an overlay would not be refused. A lookup
            // of the relnamespace and relkind of the referenced relation in
            // pg_class would replace it.
            ForeignKeyTargetProblem::VirtualTable { table }
                if is_catalog_relation_name(table) && !is_catalog_view_name(table) =>
            {
                sqlstate_error(
                    SQLSTATE_INSUFFICIENT_PRIVILEGE,
                    format!("permission denied: \"{table}\" is a system catalog"),
                    None,
                )
            }
            ForeignKeyTargetProblem::ViewOrSequence { relation }
            | ForeignKeyTargetProblem::VirtualTable { table: relation } => sqlstate_error(
                SQLSTATE_WRONG_OBJECT_TYPE,
                format!("referenced relation \"{relation}\" is not a table"),
                None,
            ),
            // PostgreSQL fails to open an index as a table before it checks
            // the relation kind.
            ForeignKeyTargetProblem::Index { index } => sqlstate_error(
                SQLSTATE_WRONG_OBJECT_TYPE,
                format!("cannot open relation \"{index}\""),
                Some("This operation is not supported for indexes.".to_owned()),
            ),
            ForeignKeyTargetProblem::NoPrimaryKey { table } => sqlstate_error(
                SQLSTATE_UNDEFINED_OBJECT,
                format!("there is no primary key for referenced table \"{table}\""),
                None,
            ),
            ForeignKeyTargetProblem::MissingColumn { column } => sqlstate_error(
                SQLSTATE_UNDEFINED_COLUMN,
                format!("column \"{column}\" referenced in foreign key constraint does not exist"),
                None,
            ),
            ForeignKeyTargetProblem::RepeatedColumn => sqlstate_error(
                SQLSTATE_INVALID_FOREIGN_KEY,
                "foreign key referenced-columns list must not contain duplicates",
                None,
            ),
            ForeignKeyTargetProblem::ColumnCountMismatch => sqlstate_error(
                SQLSTATE_INVALID_FOREIGN_KEY,
                "number of referencing and referenced columns for foreign key disagree",
                None,
            ),
            ForeignKeyTargetProblem::ColumnsInOtherOrder { table } => not_supported(format!(
                "a foreign key that references the columns of a unique constraint of table \"{table}\" in another order than the constraint"
            )),
            ForeignKeyTargetProblem::NoMatchingUniqueKey { table } => sqlstate_error(
                SQLSTATE_INVALID_FOREIGN_KEY,
                format!(
                    "there is no unique constraint matching given keys for referenced table \"{table}\""
                ),
                None,
            ),
        })
    }

    fn check_foreign_key_column_types(
        &self,
        schema: &Schema,
        fk: &ForeignKey,
        child: &BTreeTable,
        parent: &BTreeTable,
    ) -> Result<()> {
        crate::foreign_keys::check_foreign_key_column_types(schema, fk, child, parent)
    }

    fn check_condition_type(
        &self,
        construct: &str,
        condition: &turso_core::ast::Expr,
        source: &dyn Fn() -> turso_core::dialect::CastSource,
        domain: &dyn Fn() -> Option<String>,
        condition_type: &turso_core::dialect::TypeRef,
    ) -> Result<()> {
        crate::cast_planning::check_condition_type(
            construct,
            condition,
            source,
            domain,
            condition_type,
        )
    }

    /// PostgreSQL makes an index with the default btree operator class of the
    /// type of each key column. It fails for a type that has no such class.
    fn check_index_key_type(
        &self,
        column_type: &turso_core::dialect::TypeRef,
        base_type: &turso_core::dialect::TypeRef,
    ) -> Result<()> {
        // FIXME(pg-catalog): Of the types that tursopg registers, json is the one that has no default btree operator class. An array of json has one. A lookup in pg_opclass replaces this.
        let is_json = base_type.array_dimensions == 0
            && matches!(
                &base_type.identity,
                turso_core::dialect::TypeIdentity::Registered(type_def)
                    if type_def.is_builtin && type_def.stored_name() == "json"
            );
        if !is_json {
            return Ok(());
        }
        let shown = match &column_type.identity {
            turso_core::dialect::TypeIdentity::Registered(type_def) => type_def.display_name(),
            turso_core::dialect::TypeIdentity::Name(name) => name,
        };
        Err(sqlstate_error(
            SQLSTATE_UNDEFINED_OBJECT,
            format!("data type {shown} has no default operator class for access method \"btree\""),
            None,
        ))
    }

    fn check_truncate(
        &self,
        schema: &Schema,
        namespace: NamespaceId,
        table: &str,
        dependents: &[Dependent],
    ) -> Result<()> {
        // PostgreSQL names the first referencing table, in the order of
        // `relation_dependents`.
        let Some((child_namespace, child_table)) =
            dependents
                .iter()
                .find_map(|dependent| match &dependent.object {
                    DependentObject::ForeignKey {
                        namespace, table, ..
                    } => Some((*namespace, table.as_str())),
                    DependentObject::View { .. } => None,
                })
        else {
            return Ok(());
        };

        let child = declared_relation_name(schema, child_namespace, child_table);
        let target = declared_relation_name(schema, namespace, table);

        Err(LimboError::Dialect(Box::new(DialectError {
            code: SQLSTATE_FEATURE_NOT_SUPPORTED,
            message: "cannot truncate a table referenced in a foreign key constraint".into(),
            detail: Some(format!("Table \"{child}\" references \"{target}\".")),
            hint: Some(format!(
                "Truncate table \"{child}\" at the same time, or use TRUNCATE ... CASCADE."
            )),
        })))
    }

    fn check_index_removal(
        &self,
        connection: &Connection,
        schema: &Schema,
        namespace: NamespaceId,
        index: &Index,
    ) -> Result<()> {
        // Neither PostgreSQL nor Turso uses a non-unique or partial index for
        // a foreign key.
        if !index.unique || index.where_clause.is_some() {
            return Ok(());
        }

        let referencing = foreign_keys_referencing(schema, namespace, &index.table_name);

        if referencing.is_empty() {
            return Ok(());
        }

        let parent = schema
            .get_btree_table(namespace, &index.table_name)
            .expect("an index belongs to a B-tree table");
        let parent_oid =
            stored_relation_oid(schema, namespace, parent.name.as_str()).unwrap_or(PG_INVALID_OID);
        let parent_indexes = catalog_indexes_of(schema, namespace, &parent, parent_oid);
        let index_oid = stored_relation_oid(schema, namespace, index.name.as_str());
        let (depending, others): (Vec<_>, Vec<_>) = referencing.into_iter().partition(|key| {
            foreign_key_index(&parent_indexes, parent_oid, key.fk, &parent)
                .is_some_and(|used| Some(used.oid) == index_oid)
        });
        let target = format!(
            "index {}",
            relation_name(connection, schema, namespace, index.name.as_str())
        );

        if !depending.is_empty() {
            let dependents = foreign_key_detail_lines(
                connection,
                schema,
                &depending,
                &format!("depends on {target}"),
            );
            return Err(LimboError::dependent_objects(target, dependents));
        }

        let mut needing = Vec::new();

        for key in others {
            if is_only_index_checking_key(schema, index, &key)? {
                needing.push(key);
            }
        }

        if needing.is_empty() {
            return Ok(());
        }

        Err(sqlstate_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            "DROP INDEX of the only index that has the referenced columns of a foreign key in the order of the key is not supported",
            Some(
                foreign_key_detail_lines(
                    connection,
                    schema,
                    &needing,
                    &format!("is checked with {target}"),
                )
                .join("\n"),
            ),
        ))
    }

    fn check_column_removal(
        &self,
        connection: &Connection,
        schema: &Schema,
        namespace: NamespaceId,
        table: &BTreeTable,
        column_index: usize,
    ) -> Result<()> {
        let mut referencing = foreign_keys_referencing(schema, namespace, table.name.as_str());
        referencing.retain(|key| {
            referenced_columns(key.fk, Some(table))
                .into_iter()
                .any(|name| {
                    table
                        .get_column(name)
                        .is_some_and(|(pos, _)| pos == column_index)
                })
        });

        if referencing.is_empty() {
            return Ok(());
        }

        let column_name = table.columns()[column_index].name.as_str();
        // PostgreSQL drops a key of the table on itself that has the column
        // among its own columns together with the column. Turso cannot drop
        // a key, so it refuses the statement when only such keys depend on
        // the column.
        let (own_keys, others): (Vec<_>, Vec<_>) = referencing.into_iter().partition(|key| {
            key.child_namespace == namespace
                && key.child.name.is(table.name.as_str())
                && key.fk.child_columns.iter().any(|name| {
                    table
                        .get_column(name)
                        .is_some_and(|(pos, _)| pos == column_index)
                })
        });

        if others.is_empty() {
            return Err(sqlstate_error(
                SQLSTATE_FEATURE_NOT_SUPPORTED,
                "DROP COLUMN of a column on both sides of a foreign key of a table on itself is not supported",
                Some(
                    foreign_key_detail_lines(
                        connection,
                        schema,
                        &own_keys,
                        &format!("depends on column {column_name}"),
                    )
                    .join("\n"),
                ),
            ));
        }

        let target = format!(
            "column {column_name} of table {}",
            relation_name(connection, schema, namespace, table.name.as_str())
        );
        let dependents =
            foreign_key_detail_lines(connection, schema, &others, &format!("depends on {target}"));

        Err(LimboError::dependent_objects(target, dependents))
    }
}

/// Whether `index` is the only index of the parent table with which Turso can
/// check the foreign key `key`.
///
/// Turso checks a foreign key only with a unique index that has the
/// referenced columns in the order of the key (`Schema::resolve_fk`), where
/// PostgreSQL takes any order. Without such an index, each later write to
/// the child table fails with "foreign key mismatch".
fn is_only_index_checking_key(
    schema: &Schema,
    index: &Index,
    key: &ReferencingKey,
) -> Result<bool> {
    let resolved = match schema.resolve_child_fk(key.child_namespace, key.fk, key.child) {
        Ok(Some(resolved)) if !resolved.parent_uses_rowid => resolved,
        // No index checks a key on the rowid, or a key whose parent key has
        // no index in key order, so dropping an index cannot break such a key.
        Ok(_) | Err(LimboError::ForeignKeyConstraint(_)) => return Ok(false),
        Err(err) => return Err(err),
    };
    let checks_key = |candidate: &Index| {
        schema.index_enforces_parent_key(candidate, &resolved.parent_cols, &resolved.columns)
    };

    Ok(checks_key(index)
        && !schema
            .get_indices(key.fk.parent_namespace, &index.table_name)
            .any(|other| other.name.as_str() != index.name.as_str() && checks_key(other)))
}

/// The DETAIL lines that name the foreign keys `keys`, each followed by
/// `dependency`, such as `depends on index p_uq`.
fn foreign_key_detail_lines(
    connection: &Connection,
    schema: &Schema,
    keys: &[ReferencingKey],
    dependency: &str,
) -> Vec<String> {
    keys.iter()
        .map(|key| {
            let child = relation_name(
                connection,
                schema,
                key.child_namespace,
                key.child.name.as_str(),
            );

            format!(
                "constraint {} on table {child} {dependency}",
                key.constraint_name(schema)
            )
        })
        .collect()
}

pub fn encode_pg_schema_sql(sql: &str) -> String {
    format!("{POSTGRES_TABLE_SQL_PREFIX}{sql}")
}

pub fn decode_stored_pg_schema_sql(sql: &str) -> Option<&str> {
    sql.strip_prefix(POSTGRES_TABLE_SQL_PREFIX)
}

/// The `CREATE TABLE` of stored table SQL that is SQLite text, with its
/// identity columns marked as the SQL says.
fn canonical_table_sql_ast(dialect: &PostgresDialect, sql: &str) -> Result<ast::Stmt> {
    let (identity_columns, sql) = split_identity_table_sql_marker(sql)?;
    let mut stmt = turso_core::dialect::parse_table_sql_ast(dialect, sql)?;
    let ast::Stmt::CreateTable { body, .. } = &mut stmt else {
        unreachable!("parse_table_sql_ast returned a non-CREATE TABLE statement");
    };
    let ast::CreateTableBody::ColumnsAndConstraints { columns, .. } = body else {
        return Err(LimboError::Corrupt(format!(
            "stored table SQL has no column definitions: {sql}"
        )));
    };
    for (position, kind) in identity_columns {
        let column = columns.get_mut(position).ok_or_else(|| {
            LimboError::Corrupt(format!(
                "identity column {position} is not in table SQL: {sql}"
            ))
        })?;
        column.constraints.push(ast::NamedColumnConstraint {
            name: None,
            constraint: ast::ColumnConstraint::Identity(kind),
        });
    }
    Ok(stmt)
}

fn table_columns(body: &ast::CreateTableBody) -> &[ast::ColumnDefinition] {
    match body {
        ast::CreateTableBody::ColumnsAndConstraints { columns, .. } => columns,
        ast::CreateTableBody::AsSelect(_) => &[],
    }
}

/// Returns the user tables of every namespace as (namespace, name, table)
/// in deterministic order: the root namespace first, then the stored
/// namespaces by id, each sorted by name. Every catalog that assigns OIDs
/// to tables must use this function so the OIDs agree.
fn user_tables_sorted(schema: &Schema) -> Vec<(NamespaceId, String, &Arc<Table>)> {
    let mut tables = Vec::new();
    for namespace in namespaces_sorted(schema) {
        let mut namespace_tables: Vec<_> = schema
            .tables(namespace)
            .map(|table| (namespace, table.legacy_name(), table))
            .filter(|(_, name, table)| {
                turso_core::schema::is_user_relation_name(RelationKind::Table, name)
                    && matches!(table.as_ref(), Table::BTree(_))
            })
            .collect();
        namespace_tables.sort_by(|(_, a, _), (_, b, _)| a.cmp(b));
        tables.extend(namespace_tables);
    }
    tables
}

/// The schemas of `schema`: the namespaces by id. The root
/// namespace holds the engine's own tables and is not a schema.
fn namespaces_sorted(schema: &Schema) -> Vec<NamespaceId> {
    let mut namespaces: Vec<_> = schema
        .namespace_ids()
        .filter(|namespace| !namespace.is_root())
        .collect();
    namespaces.sort();
    namespaces
}

/// The PostgreSQL schema name of `namespace`.
fn schema_name_of(schema: &Schema, namespace: NamespaceId) -> &str {
    schema.namespace_name(namespace).unwrap_or("")
}

/// Whether `name` is a table that the engine or this frontend owns, rather
/// than the user.
pub(crate) fn is_system_table_name(name: &str) -> bool {
    ["sqlite_", "pg_", "pragma_", "json_", "__turso_internal_"]
        .iter()
        .any(|prefix| name.starts_with(prefix))
}

/// Map a SQLite type string to a PostgreSQL type OID.
/// Strips parenthesized parameters (e.g. `varchar(100)` -> `VARCHAR`) before matching.
fn sqlite_type_to_pg_oid(ty_str: &str) -> i64 {
    pg_type_oid(ty_str).unwrap_or(25) // default to text
}

/// The oid of the PostgreSQL type of a column declared as `ty_str`, or None
/// for a type name tursopg does not know. A registered type is found by its
/// name, its aliases and its name in pg_type.
pub(crate) fn pg_type_oid(ty_str: &str) -> Option<i64> {
    let base = match ty_str.find('(') {
        Some(pos) => &ty_str[..pos],
        None => ty_str,
    };
    let name = base.to_lowercase();
    // FIXME(pg-catalog): The translator writes these SQLite names for types that it lowers: an oid or a serial as INTEGER, bytea as BLOB. A column keeps the PostgreSQL type when the translator stops lowering.
    let lowered = match name.as_str() {
        "integer" => Some(23),
        "real" => Some(701),
        "blob" => Some(17),
        _ => None,
    };
    lowered.or_else(|| registered_type_oid(&name))
}

/// The oid of the built-in type that tursopg registers under `name`: its
/// registered name, one of its aliases or its name in pg_type. `name` is in
/// lower case.
pub(crate) fn registered_type_oid(name: &str) -> Option<i64> {
    BUILT_IN_TYPES
        .iter()
        .find(|ty| {
            ty.name == name || ty.support.name() == name || ty.support.aliases().contains(&name)
        })
        .map(|ty| ty.oid)
}

/// The oid of relation `name` of `namespace`, from its stored class row.
/// Every relation has one: the frontend refuses a database whose relations
/// predate the catalog, so None means the schema and the catalog are out of
/// step, and the caller serves 0 rather than inventing an oid.
pub(crate) fn stored_relation_oid(
    schema: &Schema,
    namespace: NamespaceId,
    name: &str,
) -> Option<i64> {
    Some(
        crate::classes::class_catalog(schema)?
            .get_by_name(namespace, name)?
            .oid,
    )
}

/// The name of the role that owns relation `name`, for the owner columns of
/// the information views, such as `pg_tables.tableowner`.
fn relation_owner_name(
    conn: &Connection,
    schema: &Schema,
    namespace: NamespaceId,
    name: &str,
) -> String {
    let owner =
        crate::classes::relation_owner(schema, namespace, name).unwrap_or(RoleId::SUPERUSER);
    postgres_roles(&connection_roles(conn))
        .find(|role| role.id == owner)
        .map(|role| role.name)
        .unwrap_or_else(|| BOOTSTRAP_SUPERUSER_NAME.to_string())
}

/// The user tables with their oids, sorted like [`user_tables_sorted`].
fn user_tables_with_oids(schema: &Schema) -> Vec<(NamespaceId, String, &Arc<Table>, i64)> {
    user_tables_sorted(schema)
        .into_iter()
        .map(|(namespace, name, table)| {
            let oid = stored_relation_oid(schema, namespace, &name).unwrap_or(0);
            (namespace, name, table, oid)
        })
        .collect()
}

/// The oid of the relation that a regclass input names, as pg_class lists it:
/// a table, view, index, sequence or catalog. A catalog table that pg_class
/// does not list has its PostgreSQL oid. Fails with 42P01 when there is no such
/// relation, as it does for a catalog view that this frontend does not have.
pub(crate) fn regclass_oid(
    conn: &Arc<Connection>,
    schema: Option<&str>,
    name: &str,
) -> Result<i64> {
    if let Some(schema) = schema {
        check_schema_usage(conn, schema)?;
    }
    if schema.is_none_or(|schema| schema == "pg_catalog") {
        let listed = conn.with_schema(MAIN_DB_ID, |schema| {
            crate::classes::class_catalog(schema)?
                .get_by_relname(NamespaceId::ROOT, name)
                .map(|class| class.oid)
        });
        if let Some(oid) = listed {
            return Ok(oid);
        }
        if let Some(oid) = catalog_oid_by_name(name) {
            return Ok(oid);
        }
    }
    for namespace in crate::session::relation_lookup_namespaces(conn, schema) {
        if namespace.target.id.is_root() {
            continue;
        }
        let found = conn.with_schema(namespace.database_id(), |schema| {
            crate::classes::class_catalog(schema)?
                .get_by_relname(namespace.target.id, name)
                .map(|class| class.oid)
        });
        if let Some(oid) = found {
            return Ok(oid);
        }
    }
    let written = match schema {
        Some(schema) => format!("{schema}.{name}"),
        None => name.to_string(),
    };
    Err(sqlstate_error(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{written}\" does not exist"),
        None,
    ))
}

/// The text of the regclass value `oid`: the name of the relation, with its
/// schema when the relation is not on the search path, or the number when no
/// relation has that oid. 0 is `-`.
pub(crate) fn regclass_text(conn: &Connection, oid: i64) -> String {
    if oid == 0 {
        return "-".to_string();
    }
    let schema = conn.current_schema();
    let Some(catalog) = crate::classes::class_catalog(&schema) else {
        return oid.to_string();
    };
    let Some(relation) = catalog.get_by_oid(oid) else {
        return match catalog_name_by_oid(oid) {
            Some(name) => name.to_string(),
            None => oid.to_string(),
        };
    };
    if relation.relnamespace.is_root() {
        return quote_identifier(&relation.relname);
    }
    // The primary key index of a rowid table has no engine name, so
    // relation_name, which finds the class by its engine name, cannot name it.
    class_name(conn, &schema, relation)
}

/// The oid that the text of a regclass names: digits are an oid, and anything
/// else is the name of a relation, which must exist.
pub(crate) fn regclass_oid_of_text(conn: &Arc<Connection>, text: &str) -> Result<i64> {
    match crate::pg_type::parse_regclass(text)? {
        crate::pg_type::RegClassInput::Oid(oid) => Ok(oid),
        crate::pg_type::RegClassInput::Name { schema, name } => {
            regclass_oid(conn, schema.as_deref(), &name)
        }
    }
}

/// The oid of the PostgreSQL catalog `name`, from the catalogs of
/// turso_pg_catalog, for a catalog that pg_class does not list.
fn catalog_oid_by_name(name: &str) -> Option<i64> {
    turso_pg_catalog::BUILTIN_CATALOGS
        .iter()
        .find(|catalog| catalog.name == name)
        .map(|catalog| i64::from(catalog.oid))
}

/// The name of the PostgreSQL catalog with the oid `oid`.
fn catalog_name_by_oid(oid: i64) -> Option<&'static str> {
    turso_pg_catalog::BUILTIN_CATALOGS
        .iter()
        .find(|catalog| i64::from(catalog.oid) == oid)
        .map(|catalog| catalog.name)
}

/// Build a mapping from namespace and table name to OID for all user tables.
fn table_oid_map(schema: &Schema) -> HashMap<(NamespaceId, String), i64> {
    let mut map = HashMap::default();
    for (namespace, name, _, oid) in user_tables_with_oids(schema) {
        map.insert((namespace, name.to_string()), oid);
    }
    map
}

/// Convert a RefAct to its PostgreSQL single-character representation.
fn ref_act_to_char(act: &RefAct) -> &'static str {
    match act {
        RefAct::NoAction => "a",
        RefAct::Restrict => "r",
        RefAct::Cascade => "c",
        RefAct::SetNull => "n",
        RefAct::SetDefault => "d",
    }
}

// Each implemented virtual catalog is registered and given its pg_class
// identity here. Empty compatibility modules use the separate path below.
// The OIDs and kinds were checked against PostgreSQL 18 after initdb.
macro_rules! builtin_catalogs {
    ($(($oid:expr, $name:literal, $table:ident, $kind:ident, $shared:expr)),* $(,)?) => {
        $(impl $table {
            const CATALOG_OID: i64 = $oid;
        })*

        pub(crate) const BUILTIN_CATALOGS: &[(i64, &str, RelationKind, bool)] = &[
            $(($table::CATALOG_OID, $name, RelationKind::$kind, $shared),)*
            // catalog_table registers the virtual tables for pg_attrdef,
            // pg_description, pg_enum, pg_index, pg_init_privs, pg_namespace,
            // pg_policy and pg_sequence.
            (PgAttrdef::OID as i64, PgAttrdef::NAME, RelationKind::Table, false),
            (PgDescription::OID as i64, PgDescription::NAME, RelationKind::Table, false),
            (PgEnum::OID as i64, PgEnum::NAME, RelationKind::Table, false),
            (PgIndex::OID as i64, PgIndex::NAME, RelationKind::Table, false),
            (PgInitPrivs::OID as i64, PgInitPrivs::NAME, RelationKind::Table, false),
            (PgNamespace::OID as i64, PgNamespace::NAME, RelationKind::Table, false),
            (PgPolicy::OID as i64, PgPolicy::NAME, RelationKind::Table, false),
            (PgSequence::OID as i64, PgSequence::NAME, RelationKind::Table, false),
        ];

        fn register_builtin_catalogs(mut options: OpenOptions) -> OpenOptions {
            $(options = options.native_module(
                $name, VTabKind::TableValuedFunction, SnapshotCatalog::<$table>::new()
            );)*
            options
        }
    };
}

builtin_catalogs! {
    (2601, "pg_am", PgAmTable, Table, false),
    (1249, "pg_attribute", PgAttributeTable, Table, false),
    (1261, "pg_auth_members", PgAuthMembersTable, Table, true),
    (2605, "pg_cast", PgCastTable, Table, false),
    (PG_CLASS_OID, "pg_class", PgClassTable, Table, false),
    (2606, "pg_constraint", PgConstraintTable, Table, false),
    (1262, "pg_database", PgDatabaseTable, Table, true),
    (2608, "pg_depend", PgDependTable, Table, false),
    (12043, "pg_indexes", PgIndexesTable, View, false),
    (2612, "pg_language", PgLanguageTable, Table, false),
    (2617, "pg_operator", PgOperatorTable, Table, false),
    (12018, "pg_policies", PgPoliciesTable, View, false),
    (1255, "pg_proc", PgProcTable, Table, false),
    (PG_REWRITE_OID, "pg_rewrite", PgRewriteTable, Table, false),
    (12000, "pg_roles", PgRolesTable, View, false),
    (12048, "pg_sequences", PgSequencesTable, View, false),
    (12104, "pg_settings", PgSettingsTable, View, false),
    (12033, "pg_tables", PgTablesTable, View, false),
    (1247, "pg_type", PgTypeTable, Table, false),
}

/// The exposed columns, excluding hidden implementation and system columns.
pub(crate) fn builtin_catalog_columns(
    schema: &Schema,
    name: &str,
) -> Vec<turso_core::schema::Column> {
    // A catalog with a stored table has the columns of its overlay, which
    // a statement reads. The stored table declares another type for some.
    if let Some(columns) = crate::catalog_table::overlay_columns(name) {
        return columns;
    }
    let table = schema.get_table(NamespaceId::ROOT, name);
    let fallback;
    let columns = if let Some(table) = table.as_ref() {
        table.columns()
    } else {
        // pg_class is not registered when bootstrap statements are built.
        assert_eq!(name, "pg_class", "a registered catalog has a schema");
        fallback = PostgresDialect::default()
            .parse_table_sql(PgClassTable::SCHEMA, 0)
            .expect("catalog DDL is valid");
        fallback.columns()
    };
    columns
        .iter()
        .filter(|column| !column.hidden())
        .cloned()
        .collect()
}

/// Combines stored user relations with catalog definitions from this binary.
#[derive(Debug)]
struct PgClassTable;

impl SnapshotRows for PgClassTable {
    const SCHEMA: &'static str = "CREATE TABLE pg_class (\
    oid INTEGER PRIMARY KEY, \
    relname name NOT NULL, \
    relnamespace INTEGER NOT NULL, \
    reltype INTEGER NOT NULL, \
    reloftype INTEGER NOT NULL, \
    relowner INTEGER NOT NULL, \
    relam INTEGER NOT NULL, \
    relfilenode INTEGER NOT NULL, \
    reltablespace INTEGER NOT NULL, \
    relpages INTEGER NOT NULL, \
    reltuples REAL NOT NULL, \
    relallvisible INTEGER NOT NULL, \
    relallfrozen INTEGER NOT NULL, \
    reltoastrelid INTEGER NOT NULL, \
    relhasindex BOOLEAN NOT NULL, \
    relisshared BOOLEAN NOT NULL, \
    relpersistence \"char\" NOT NULL, \
    relkind \"char\" NOT NULL, \
    relnatts INTEGER NOT NULL, \
    relchecks INTEGER NOT NULL, \
    relhasrules BOOLEAN NOT NULL, \
    relhastriggers BOOLEAN NOT NULL, \
    relhassubclass BOOLEAN NOT NULL, \
    relrowsecurity BOOLEAN NOT NULL, \
    relforcerowsecurity BOOLEAN NOT NULL, \
    relispopulated BOOLEAN NOT NULL, \
    relreplident \"char\" NOT NULL, \
    relispartition BOOLEAN NOT NULL, \
    relrewrite INTEGER NOT NULL, \
    relfrozenxid INTEGER NOT NULL, \
    relminmxid INTEGER NOT NULL, \
    relacl TEXT, \
    reloptions TEXT, \
    relpartbound TEXT, \
    tableoid INTEGER HIDDEN) STRICT";
    /// Fixed PostgreSQL OID of pg_class, which describes tables and indexes.
    /// Must match PostgreSQL for tableoid and pg_depend references used by pg_dump.
    const TABLE_OID: Option<i64> = Some(Self::CATALOG_OID);
    const ESTIMATED_COST: f64 = 1000.0;
    const ESTIMATED_ROWS: u32 = 100;

    fn load_rows(conn: &Connection) -> Result<Vec<Vec<Value>>> {
        Ok(Self::rows(conn))
    }
}

impl PgClassTable {
    fn rows(conn: &Connection) -> Vec<Vec<Value>> {
        let schema = conn.current_schema();
        crate::classes::class_catalog(&schema)
            .map_or_else(Vec::new, |catalog| catalog.rows(&schema))
    }
}

/// The `(oid, name)` of each schema that `pg_namespace` lists: the built-in
/// schemas in the order of their oids, then the schemas that the database
/// stores in the order of their names.
fn schema_names(conn: &Connection) -> impl Iterator<Item = (i64, String)> {
    let schema = conn.current_schema();
    // The built-in `public` is a namespace of core and a built-in schema,
    // so the built-in schemas have it already.
    let mut stored: Vec<_> = schema
        .namespaces()
        .filter(|(id, _)| *id != crate::namespace::PUBLIC_NAMESPACE)
        .map(|(id, name)| (name.to_string(), id))
        .collect();
    stored.sort();
    builtin_schema_names(&schema).chain(
        stored
            .into_iter()
            .map(|(name, id)| (namespace_oid(id), name)),
    )
}

/// The `(oid, name)` of each built-in schema that the database has: those
/// that `initdb` of PostgreSQL makes, without `public` after a statement
/// dropped it.
fn builtin_schema_names(schema: &Schema) -> impl Iterator<Item = (i64, String)> + use<> {
    // The namespace 2200 has no name after DROP SCHEMA public, also when a
    // statement created another schema with that name.
    let has_public = schema
        .namespace_name(crate::namespace::PUBLIC_NAMESPACE)
        .is_some();
    turso_pg_catalog::PG_NAMESPACE
        .iter()
        .map(|schema| (i64::from(schema.oid), schema.nspname.to_string()))
        .filter(move |(oid, _)| has_public || *oid != crate::namespace::PUBLIC_NAMESPACE_OID)
}

pub(crate) const BUILTIN_SCHEMA_NAMES: [&str; 3] = ["pg_catalog", "pg_toast", "information_schema"];

/// The built-in schemas that hold no relations of users, with their OIDs in
/// `PG_NAMESPACE`.
pub(crate) fn builtin_schemas() -> impl Iterator<Item = (turso_pg_catalog::Oid, &'static str)> {
    turso_pg_catalog::PG_NAMESPACE
        .iter()
        .filter(|row| BUILTIN_SCHEMA_NAMES.contains(&row.nspname))
        .map(|row| (row.oid, row.nspname))
}

/// Whether pg_namespace lists schema `name`: one of the schemas that
/// PostgreSQL always has, or a namespace stored in the main database,
/// which is what CREATE SCHEMA creates and what public is.
pub(crate) fn namespace_exists(conn: &Connection, name: &str) -> bool {
    BUILTIN_SCHEMA_NAMES.contains(&name)
        || conn
            .qualifier(name)
            .is_some_and(|namespace| !namespace.is_database())
}

/// Virtual table implementation for information_schema.schemata
#[derive(Debug)]
struct SchemataTable;

impl SnapshotRows for SchemataTable {
    const SCHEMA: &'static str = "CREATE TABLE pg_information_schema_schemata (
            catalog_name TEXT,
            schema_name TEXT,
            schema_owner TEXT,
            default_character_set_catalog TEXT,
            default_character_set_schema TEXT,
            default_character_set_name TEXT,
            sql_path TEXT
        )";
    const TABLE_OID: Option<i64> = None;
    const ESTIMATED_COST: f64 = 10.0;
    const ESTIMATED_ROWS: u32 = 5;

    fn load_rows(conn: &Connection) -> Result<Vec<Vec<Value>>> {
        let db_name = db_name_from_path(conn.db_file_path());
        Ok(schema_names(conn)
            .map(|(_, name)| {
                vec![
                    Value::build_text(db_name.clone()),
                    Value::build_text(name),
                    Value::build_text("turso"),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                ]
            })
            .collect())
    }
}

/// A table or view of a user schema, which information_schema.tables and
/// information_schema.columns list.
struct InformationSchemaRelation {
    oid: i64,
    schema: String,
    name: String,
    is_view: bool,
}

/// The position of the column `name` in the rows of the catalog `T`, as the schema that `T`
/// declares gives it.
fn column_index<T: SnapshotRows>(name: &str) -> usize {
    let schema = T::SCHEMA;
    let start = schema.find('(').expect("a schema has a column list") + 1;
    let end = schema.rfind(')').expect("a schema has a column list");
    let mut depth = 0;
    let mut piece_start = start;
    let mut position = 0;
    for (offset, character) in schema[start..end].char_indices() {
        let at = start + offset;
        let is_end_of_piece = match character {
            '(' => {
                depth += 1;
                false
            }
            ')' => {
                depth -= 1;
                false
            }
            ',' => depth == 0,
            _ => false,
        };
        if is_end_of_piece {
            if schema[piece_start..at].split_whitespace().next() == Some(name) {
                return position;
            }
            position += 1;
            piece_start = at + 1;
        }
    }
    assert!(
        schema[piece_start..end].split_whitespace().next() == Some(name),
        "{name} is not a column of {schema}"
    );
    position
}

fn namespace_names(conn: &Connection) -> HashMap<i64, String> {
    schema_names(conn).collect()
}

fn information_schema_relations(conn: &Connection) -> Vec<InformationSchemaRelation> {
    let namespaces = namespace_names(conn);
    let oid = column_index::<PgClassTable>("oid");
    let name = column_index::<PgClassTable>("relname");
    let namespace = column_index::<PgClassTable>("relnamespace");
    let kind = column_index::<PgClassTable>("relkind");
    let mut relations: Vec<_> = PgClassTable::rows(conn)
        .into_iter()
        .filter_map(|row| {
            let is_view = match row[kind].to_text()? {
                "r" => false,
                "v" => true,
                _ => return None,
            };
            let schema = namespaces.get(&row[namespace].as_int()?)?;
            if BUILTIN_SCHEMA_NAMES.contains(&schema.as_str()) {
                return None;
            }
            Some(InformationSchemaRelation {
                oid: row[oid].as_int()?,
                schema: schema.clone(),
                name: row[name].to_text()?.to_string(),
                is_view,
            })
        })
        .collect();
    relations.sort_by(|a, b| (&a.schema, &a.name).cmp(&(&b.schema, &b.name)));
    relations
}

/// FIXME(pg-views): PostgreSQL defines this as a view, and it should be a view here, over
/// the catalogs. It is a virtual table because views are still badly supported:
/// - The catalogs are virtual tables. They build all their rows again each time a scan
///   starts, and they cannot look up a row by key. A view that joins them rescans a whole
///   catalog for each row of another one, so it is far slower than this table.
/// - A view that is created in `information_schema` is kept in the root namespace of the
///   engine, and it makes the database file impossible to open.
///
/// For a view to replace this table, a catalog has to build its rows once for each
/// statement and to look up a row by key, and a statement that creates an object in
/// `information_schema` has to fail, as it does in PostgreSQL.
///
/// FIXME(pg-information-schema): This ports the `tables` view of PostgreSQL's
/// `information_schema.sql`. It hand-codes `table_type`, `is_insertable_into` and
/// `is_typed`, and it does not filter rows with `pg_has_role`, `has_table_privilege` and
/// `has_any_column_privilege`, as the view does. The FIXME on
/// `InformationSchemaColumnsTable` says what removes it.
/// Virtual table implementation for information_schema.tables
#[derive(Debug)]
struct InformationSchemaTablesTable;

impl SnapshotRows for InformationSchemaTablesTable {
    const SCHEMA: &'static str = "CREATE TABLE pg_information_schema_tables (
            table_catalog TEXT,
            table_schema TEXT,
            table_name TEXT,
            table_type TEXT,
            self_referencing_column_name TEXT,
            reference_generation TEXT,
            user_defined_type_catalog TEXT,
            user_defined_type_schema TEXT,
            user_defined_type_name TEXT,
            is_insertable_into TEXT,
            is_typed TEXT,
            commit_action TEXT
        )";
    const TABLE_OID: Option<i64> = None;
    const ESTIMATED_COST: f64 = 100.0;
    const ESTIMATED_ROWS: u32 = 100;

    fn load_rows(conn: &Connection) -> Result<Vec<Vec<Value>>> {
        let catalog = db_name_from_path(conn.db_file_path());
        Ok(information_schema_relations(conn)
            .into_iter()
            .map(|relation| {
                vec![
                    Value::build_text(catalog.clone()),
                    Value::build_text(relation.schema),
                    Value::build_text(relation.name),
                    Value::build_text(if relation.is_view {
                        "VIEW"
                    } else {
                        "BASE TABLE"
                    }),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::build_text(if relation.is_view { "NO" } else { "YES" }),
                    Value::build_text("NO"),
                    Value::Null,
                ]
            })
            .collect())
    }
}

/// FIXME(pg-information-schema): This ports the `column_privileges` view of PostgreSQL's
/// `information_schema.sql` as Rust, because tursopg cannot run that file. It lists the
/// columns of the tables of users only, and it hand-codes the `pg_has_role` filter of the
/// view. The FIXME on `InformationSchemaColumnsTable` says what removes it.
///
/// Virtual table implementation for information_schema.column_privileges
#[derive(Debug)]
struct InformationSchemaColumnPrivilegesTable;

impl SnapshotRows for InformationSchemaColumnPrivilegesTable {
    const SCHEMA: &'static str = "CREATE TABLE pg_information_schema_column_privileges (
            grantor TEXT,
            grantee TEXT,
            table_catalog TEXT,
            table_schema TEXT,
            table_name TEXT,
            column_name TEXT,
            privilege_type TEXT,
            is_grantable TEXT
        )";
    const TABLE_OID: Option<i64> = None;
    const ESTIMATED_COST: f64 = 1000.0;
    const ESTIMATED_ROWS: u32 = 1000;

    fn load_rows(conn: &Connection) -> Result<Vec<Vec<Value>>> {
        use crate::acl::{Acl, Privileges, PUBLIC_OID};
        /// The privileges that a column can have, with the names the view gives them.
        const COLUMN_PRIVILEGES: [(Privileges, &str); 4] = [
            (Privileges::INSERT, "INSERT"),
            (Privileges::SELECT, "SELECT"),
            (Privileges::UPDATE, "UPDATE"),
            (Privileges::REFERENCES, "REFERENCES"),
        ];
        let schema = conn.current_schema();
        let roles = schema_roles(&schema);
        let catalog = db_name_from_path(conn.db_file_path());
        let current = conn.current_role();
        // As in the view, a role sees the privileges that it gave or has, and
        // those of PUBLIC. A role has the privileges of the roles it inherits.
        let is_current = |oid: i64| {
            roles.is_superuser(current)
                || role_id_from_oid(oid).is_some_and(|role| roles.has_privileges_of(current, role))
        };
        let role_name = |oid: i64| role_name_by_oid(roles, oid).unwrap_or_else(|| oid.to_string());

        // The view is a UNION, so a privilege that both the list of the table
        // and the list of a column give has one row.
        let mut rows = std::collections::BTreeSet::new();
        for (namespace, name, table) in user_tables_sorted(&schema) {
            let Some(class) = crate::classes::class_catalog(&schema)
                .and_then(|classes| classes.get_by_name(namespace, &name))
            else {
                continue;
            };
            let owner = role_oid(class.relowner);
            let table_acl = class
                .relacl
                .clone()
                .unwrap_or_else(|| Acl::default_for(class.relkind, owner));
            for column in table.columns() {
                let column_name = &column.name;
                let column_acl = class.attacls.get(column_name);
                let entries = table_acl
                    .entries()
                    .chain(column_acl.into_iter().flat_map(Acl::entries));
                for (grantee, privileges, grantor) in entries {
                    if grantee != PUBLIC_OID && !is_current(grantee) && !is_current(grantor) {
                        continue;
                    }
                    // The owner of the table can always grant its privileges.
                    let is_grantable = role_id_from_oid(grantee)
                        .filter(|_| grantee != PUBLIC_OID)
                        .is_some_and(|grantee| roles.has_privileges_of(grantee, class.relowner));
                    for (privilege, privilege_name) in COLUMN_PRIVILEGES {
                        if privileges.contains(privilege) {
                            rows.insert((
                                schema_name_of(&schema, namespace).to_string(),
                                class.relname.clone(),
                                column_name.clone(),
                                grantor,
                                grantee,
                                privilege_name,
                                is_grantable,
                            ));
                        }
                    }
                }
            }
        }
        Ok(rows
            .into_iter()
            .map(
                |(
                    table_schema,
                    table_name,
                    column_name,
                    grantor,
                    grantee,
                    privilege,
                    grantable,
                )| {
                    vec![
                        Value::build_text(role_name(grantor)),
                        Value::build_text(if grantee == PUBLIC_OID {
                            "PUBLIC".to_string()
                        } else {
                            role_name(grantee)
                        }),
                        Value::build_text(catalog.clone()),
                        Value::build_text(table_schema),
                        Value::build_text(table_name),
                        Value::build_text(column_name),
                        Value::build_text(privilege),
                        Value::build_text(if grantable { "YES" } else { "NO" }),
                    ]
                },
            )
            .collect())
    }
}

/// The columns of information_schema.columns that depend on the type of the
/// column and its modifier.
#[derive(Default)]
struct TypeFacts {
    character_maximum_length: Option<i64>,
    character_octet_length: Option<i64>,
    numeric_precision: Option<i64>,
    numeric_precision_radix: Option<i64>,
    numeric_scale: Option<i64>,
    datetime_precision: Option<i64>,
}

fn type_facts(type_oid: i64, typmod: i64) -> TypeFacts {
    const UNBOUNDED_CHARACTER_OCTETS: i64 = 1_073_741_824;
    const UTF8_MAXIMUM_OCTETS: i64 = 4;
    const DEFAULT_TIME_PRECISION: i64 = 6;
    let Some(ty) = built_in_type(type_oid) else {
        return TypeFacts::default();
    };
    match ty.information_schema {
        InformationSchemaFacts::None => TypeFacts::default(),
        InformationSchemaFacts::Text => TypeFacts {
            character_octet_length: Some(UNBOUNDED_CHARACTER_OCTETS),
            ..TypeFacts::default()
        },
        InformationSchemaFacts::CharacterWithLength => TypeFacts {
            character_maximum_length: (typmod > 4).then(|| typmod - 4),
            character_octet_length: Some(if typmod > 4 {
                (typmod - 4) * UTF8_MAXIMUM_OCTETS
            } else {
                UNBOUNDED_CHARACTER_OCTETS
            }),
            ..TypeFacts::default()
        },
        InformationSchemaFacts::Integer { precision } => TypeFacts {
            numeric_precision: Some(precision),
            numeric_precision_radix: Some(2),
            numeric_scale: Some(0),
            ..TypeFacts::default()
        },
        InformationSchemaFacts::Float { precision } => TypeFacts {
            numeric_precision: Some(precision),
            numeric_precision_radix: Some(2),
            ..TypeFacts::default()
        },
        InformationSchemaFacts::Numeric => TypeFacts {
            numeric_precision: (typmod >= 0).then(|| ((typmod - 4) >> 16) & 0xffff),
            numeric_precision_radix: Some(10),
            numeric_scale: (typmod >= 0).then(|| (typmod - 4) & 0xffff),
            ..TypeFacts::default()
        },
        InformationSchemaFacts::Date => TypeFacts {
            datetime_precision: Some(0),
            ..TypeFacts::default()
        },
        InformationSchemaFacts::Timestamp => TypeFacts {
            datetime_precision: Some(if typmod >= 0 {
                typmod
            } else {
                DEFAULT_TIME_PRECISION
            }),
            ..TypeFacts::default()
        },
    }
}

/// The type of a column as information_schema.columns names it.
struct ColumnType {
    data_type: String,
    udt_schema: String,
    udt_name: String,
    /// The type that the column has, or the base type of a domain.
    true_type_oid: i64,
    /// The schema and the name of the domain of the column.
    domain: Option<(String, String)>,
    domain_is_not_null: bool,
}

/// The positions of the columns of `pg_type` that information_schema.columns reads.
struct TypeColumns {
    oid: usize,
    name: usize,
    namespace: usize,
    length: usize,
    kind: usize,
    element: usize,
    not_null: usize,
    base_type: usize,
}

impl TypeColumns {
    fn new() -> Self {
        Self {
            oid: column_index::<PgTypeTable>("oid"),
            name: column_index::<PgTypeTable>("typname"),
            namespace: column_index::<PgTypeTable>("typnamespace"),
            length: column_index::<PgTypeTable>("typlen"),
            kind: column_index::<PgTypeTable>("typtype"),
            element: column_index::<PgTypeTable>("typelem"),
            not_null: column_index::<PgTypeTable>("typnotnull"),
            base_type: column_index::<PgTypeTable>("typbasetype"),
        }
    }
}

/// FIXME(pg-information-schema): This ports the `data_type`, `udt_name` and `domain_*` parts
/// of the `columns` view of PostgreSQL's `information_schema.sql`: ARRAY for an array,
/// `format_type` for a type of `pg_catalog`, USER-DEFINED for any other type, and the base
/// type for a domain. Like the view, it reads `pg_type`. The FIXME on
/// `InformationSchemaColumnsTable` says what removes it.
fn column_type(
    types: &HashMap<i64, Vec<Value>>,
    columns: &TypeColumns,
    namespaces: &HashMap<i64, String>,
    type_oid: i64,
) -> ColumnType {
    let integer =
        |row: &[Value], column: usize| row[column].as_int().expect("pg_type holds integers");
    let Some(row) = types.get(&type_oid) else {
        return ColumnType {
            data_type: crate::functions::format_type(type_oid, None),
            udt_schema: "pg_catalog".to_string(),
            udt_name: crate::functions::format_type(type_oid, None),
            true_type_oid: type_oid,
            domain: None,
            domain_is_not_null: false,
        };
    };
    let is_domain = row[columns.kind].to_text() == Some("d");
    let resolved = if is_domain {
        types.get(&integer(row, columns.base_type)).unwrap_or(row)
    } else {
        row
    };
    let is_array =
        integer(resolved, columns.element) != 0 && integer(resolved, columns.length) == -1;
    let namespace = integer(resolved, columns.namespace);
    let schema_of = |namespace: i64| namespaces.get(&namespace).cloned().unwrap_or_default();
    let data_type = if is_array {
        "ARRAY".to_string()
    } else if schema_of(namespace) == "pg_catalog" {
        crate::functions::format_type(integer(resolved, columns.oid), None)
    } else {
        "USER-DEFINED".to_string()
    };
    ColumnType {
        data_type,
        udt_schema: schema_of(namespace),
        udt_name: resolved[columns.name]
            .to_text()
            .expect("type names are text")
            .to_string(),
        true_type_oid: integer(resolved, columns.oid),
        domain_is_not_null: is_domain && integer(row, columns.not_null) != 0,
        domain: is_domain.then(|| {
            (
                schema_of(integer(row, columns.namespace)),
                row[columns.name]
                    .to_text()
                    .expect("type names are text")
                    .to_string(),
            )
        }),
    }
}

/// FIXME(pg-views): This should be a view, like `InformationSchemaTablesTable`. The FIXME
/// there says why it is not.
///
/// FIXME(pg-information-schema): This ports the `columns` view of PostgreSQL's
/// `information_schema.sql` as Rust, because tursopg cannot run that file. This table,
/// `InformationSchemaTablesTable`, `column_type` and the `InformationSchemaFacts` of the
/// type rows go away when tursopg runs
/// the `tables` and `columns` views and the `_pg_*` helpers of that file as they are. For
/// that, tursopg needs:
/// - the functions `pg_encoding_max_length`, `pg_my_temp_schema`, `pg_is_other_temp_schema`,
///   `pg_has_role`, `has_table_privilege`, `has_any_column_privilege`,
///   `has_column_privilege`, `pg_relation_is_updatable` and `pg_column_is_updatable`;
/// - the helpers `_pg_truetypid`, `_pg_truetypmod`, `_pg_char_max_length`,
///   `_pg_char_octet_length`, `_pg_numeric_precision`, `_pg_numeric_precision_radix`,
///   `_pg_numeric_scale`, `_pg_datetime_precision` and `_pg_interval_type`, either as
///   `CREATE FUNCTION ... LANGUAGE sql` with a `RETURN` body, named parameters, the
///   operator `^`, `SIMILAR TO ... ESCAPE` and field selection on a row argument
///   (`$2.typtype`), or as built-in functions with the same names;
/// - whole rows as arguments, as in `_pg_truetypid(a, t)` with `a` from `pg_attribute`,
///   and the row types of `pg_attribute` and `pg_type`;
/// - a type modifier in `CREATE DOMAIN`, for the domain `yes_or_no` (`varchar(3)`);
/// - a way to create these views, functions and domains in `information_schema` whenever a
///   database opens, so that a newer version can change them.
///
/// Virtual table implementation for information_schema.columns
#[derive(Debug)]
struct InformationSchemaColumnsTable;

impl SnapshotRows for InformationSchemaColumnsTable {
    const SCHEMA: &'static str = "CREATE TABLE pg_information_schema_columns (
            table_catalog TEXT,
            table_schema TEXT,
            table_name TEXT,
            column_name TEXT,
            ordinal_position INTEGER,
            column_default TEXT,
            is_nullable TEXT,
            data_type TEXT,
            character_maximum_length INTEGER,
            character_octet_length INTEGER,
            numeric_precision INTEGER,
            numeric_precision_radix INTEGER,
            numeric_scale INTEGER,
            datetime_precision INTEGER,
            interval_type TEXT,
            interval_precision INTEGER,
            character_set_catalog TEXT,
            character_set_schema TEXT,
            character_set_name TEXT,
            collation_catalog TEXT,
            collation_schema TEXT,
            collation_name TEXT,
            domain_catalog TEXT,
            domain_schema TEXT,
            domain_name TEXT,
            udt_catalog TEXT,
            udt_schema TEXT,
            udt_name TEXT,
            scope_catalog TEXT,
            scope_schema TEXT,
            scope_name TEXT,
            maximum_cardinality INTEGER,
            dtd_identifier TEXT,
            is_self_referencing TEXT,
            is_identity TEXT,
            identity_generation TEXT,
            identity_start TEXT,
            identity_increment TEXT,
            identity_maximum TEXT,
            identity_minimum TEXT,
            identity_cycle TEXT,
            is_generated TEXT,
            generation_expression TEXT,
            is_updatable TEXT
        )";
    const TABLE_OID: Option<i64> = None;
    const ESTIMATED_COST: f64 = 1000.0;
    const ESTIMATED_ROWS: u32 = 1000;

    fn load_rows(conn: &Connection) -> Result<Vec<Vec<Value>>> {
        let attrelid = column_index::<PgAttributeTable>("attrelid");
        let attname = column_index::<PgAttributeTable>("attname");
        let atttypid = column_index::<PgAttributeTable>("atttypid");
        let attnum = column_index::<PgAttributeTable>("attnum");
        let atttypmod = column_index::<PgAttributeTable>("atttypmod");
        let attnotnull = column_index::<PgAttributeTable>("attnotnull");
        let attidentity = column_index::<PgAttributeTable>("attidentity");
        let attgenerated = column_index::<PgAttributeTable>("attgenerated");
        let type_columns = TypeColumns::new();
        let integer = |value: &Value| value.as_int().expect("catalog numbers are integers");
        let text = |value: &Value| value.to_text().expect("catalog names are text").to_string();
        let nullable_integer = |value: Option<i64>| value.map_or(Value::Null, Value::from_i64);

        let catalog = db_name_from_path(conn.db_file_path());
        let namespaces = namespace_names(conn);
        let types: HashMap<i64, Vec<Value>> = PgTypeTable::rows(conn)
            .into_iter()
            .map(|row| (integer(&row[type_columns.oid]), row))
            .collect();
        let defaults: HashMap<(i64, i64), String> = attrdef_entries(conn)
            .into_iter()
            .map(|entry| ((entry.table_oid, entry.column_number), entry.text(conn)))
            .collect();
        let mut attributes: HashMap<i64, Vec<Vec<Value>>> = HashMap::default();
        for row in PgAttributeTable::load_rows(conn)? {
            if integer(&row[attnum]) > 0 {
                attributes
                    .entry(integer(&row[attrelid]))
                    .or_default()
                    .push(row);
            }
        }

        let mut rows = Vec::new();
        for relation in information_schema_relations(conn) {
            let mut relation_attributes = attributes.remove(&relation.oid).unwrap_or_default();
            relation_attributes.sort_by_key(|row| integer(&row[attnum]));
            for attribute in relation_attributes {
                let ordinal = integer(&attribute[attnum]);
                let type_oid = integer(&attribute[atttypid]);
                let column_type = column_type(&types, &type_columns, &namespaces, type_oid);
                let typmod = if column_type.domain.is_some() {
                    -1
                } else {
                    integer(&attribute[atttypmod])
                };
                let facts = type_facts(column_type.true_type_oid, typmod);
                let (domain_catalog, domain_schema, domain_name) = match column_type.domain {
                    Some((schema, name)) => (
                        Value::build_text(catalog.clone()),
                        Value::build_text(schema),
                        Value::build_text(name),
                    ),
                    None => (Value::Null, Value::Null, Value::Null),
                };
                let identity = text(&attribute[attidentity]);
                let generated = !text(&attribute[attgenerated]).is_empty();
                let definition = defaults.get(&(relation.oid, ordinal)).cloned();
                let (column_default, generation_expression) = if generated {
                    (None, definition)
                } else {
                    (definition, None)
                };
                let optional_text =
                    |value: Option<String>| value.map_or(Value::Null, Value::build_text);
                rows.push(vec![
                    Value::build_text(catalog.clone()),
                    Value::build_text(relation.schema.clone()),
                    Value::build_text(relation.name.clone()),
                    attribute[attname].clone(),
                    Value::from_i64(ordinal),
                    optional_text(column_default),
                    Value::build_text(
                        if integer(&attribute[attnotnull]) == 0 && !column_type.domain_is_not_null {
                            "YES"
                        } else {
                            "NO"
                        },
                    ),
                    Value::build_text(column_type.data_type),
                    nullable_integer(facts.character_maximum_length),
                    nullable_integer(facts.character_octet_length),
                    nullable_integer(facts.numeric_precision),
                    nullable_integer(facts.numeric_precision_radix),
                    nullable_integer(facts.numeric_scale),
                    nullable_integer(facts.datetime_precision),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    domain_catalog,
                    domain_schema,
                    domain_name,
                    Value::build_text(catalog.clone()),
                    Value::build_text(column_type.udt_schema),
                    Value::build_text(column_type.udt_name),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::build_text(ordinal.to_string()),
                    Value::build_text("NO"),
                    Value::build_text(if identity.is_empty() { "NO" } else { "YES" }),
                    match identity.as_str() {
                        "a" => Value::build_text("ALWAYS"),
                        "d" => Value::build_text("BY DEFAULT"),
                        _ => Value::Null,
                    },
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::build_text("NO"),
                    Value::build_text(if generated { "ALWAYS" } else { "NEVER" }),
                    optional_text(generation_expression),
                    Value::build_text(if relation.is_view { "NO" } else { "YES" }),
                ]);
            }
        }
        Ok(rows)
    }
}

/// Virtual table implementation for pg_catalog.pg_attribute
/// Maps column information to PostgreSQL's pg_attribute
#[derive(Debug)]
struct PgAttributeTable;

impl SnapshotRows for PgAttributeTable {
    const SCHEMA: &'static str = "CREATE TABLE pg_attribute (
            attrelid INTEGER,
            attname name,
            atttypid INTEGER,
            attstattarget INTEGER,
            attlen INTEGER,
            attnum INTEGER,
            attndims INTEGER,
            attcacheoff INTEGER,
            atttypmod INTEGER,
            attbyval BOOLEAN,
            attstorage \"char\",
            attalign \"char\",
            attcompression \"char\",
            attnotnull BOOLEAN,
            atthasdef BOOLEAN,
            atthasmissing BOOLEAN,
            attidentity \"char\",
            attgenerated \"char\",
            attisdropped BOOLEAN,
            attislocal BOOLEAN,
            attinhcount INTEGER,
            attcollation INTEGER,
            attacl TEXT,
            attoptions TEXT,
            attfdwoptions TEXT,
            attmissingval TEXT,
            tableoid INTEGER HIDDEN
        ) STRICT";
    const TABLE_OID: Option<i64> = Some(Self::CATALOG_OID);
    const ESTIMATED_COST: f64 = 1000.0;
    const ESTIMATED_ROWS: u32 = 1000;

    fn load_rows(conn: &Connection) -> Result<Vec<Vec<Value>>> {
        let schema = conn.current_schema();
        let mut rows = Vec::new();

        let roles = schema_roles(&schema);
        for (namespace, name, table, table_oid) in user_tables_with_oids(&schema) {
            let columns = table.columns();
            let column_acls = crate::classes::class_catalog(&schema)
                .and_then(|catalog| catalog.get_by_name(namespace, &name))
                .map(|class| &class.attacls);
            for (i, col) in columns.iter().enumerate() {
                let col_name = col.name.clone();
                let acl =
                    column_acls
                        .and_then(|acls| acls.get(&col_name))
                        .map_or(Value::Null, |acl| {
                            Value::build_text(acl.display_text(&|oid| {
                                role_name_by_oid(roles, oid).unwrap_or_else(|| oid.to_string())
                            }))
                        });
                let type_oid = attribute_type_oid(&schema, col, table.is_strict());
                let storage = if col.is_array() {
                    'x'
                } else {
                    type_storage(&schema, &col.ty_str)
                };
                let attnum = (i + 1) as i64; // 1-based
                let notnull = i64::from(col.notnull());
                let has_def = i64::from(
                    (col.default.is_some() && col.identity.is_none()) || col.is_stored_generated(),
                );
                let generated = if col.is_stored_generated() { "s" } else { "" };
                let identity = match col.identity {
                    Some(ast::IdentityKind::Always) => "a",
                    Some(ast::IdentityKind::ByDefault) => "d",
                    None => "",
                };

                rows.push(vec![
                    Value::from_i64(table_oid),                         // attrelid
                    Value::Text(col_name.into()),                       // attname
                    Value::from_i64(type_oid),                          // atttypid
                    Value::from_i64(-1),                                // attstattarget
                    Value::from_i64(-1),                                // attlen
                    Value::from_i64(attnum),                            // attnum
                    Value::from_i64(i64::from(col.array_dimensions())), // attndims
                    Value::from_i64(-1),                                // attcacheoff
                    Value::from_i64(attribute_typmod(col)),             // atttypmod
                    Value::from_i64(1),                                 // attbyval
                    Value::build_text(storage.to_string()),             // attstorage
                    Value::Text("i".into()),                            // attalign (int)
                    Value::Text("".into()),
                    Value::from_i64(notnull),      // attnotnull
                    Value::from_i64(has_def),      // atthasdef
                    Value::from_i64(0),            // atthasmissing
                    Value::Text(identity.into()),  // attidentity
                    Value::Text(generated.into()), // attgenerated
                    Value::from_i64(0),            // attisdropped
                    Value::from_i64(1),            // attislocal
                    Value::from_i64(0),            // attinhcount
                    Value::from_i64(0),            // attcollation
                    acl,                           // attacl
                    Value::Null,                   // attoptions
                    Value::Null,                   // attfdwoptions
                    Value::Null,                   // attmissingval
                ]);
            }
        }

        for rule in view_rules(&schema) {
            for (position, column) in rule.view.columns.iter().enumerate() {
                rows.push(simple_attribute_row(
                    &schema,
                    rule.view_oid,
                    position,
                    column,
                ));
            }
        }
        for index in catalog_indexes(&schema) {
            let classes = crate::classes::class_catalog(&schema).expect("indexes have classes");
            let class = classes
                .get_by_oid(index.table_oid)
                .expect("an index has a table");
            let table = schema
                .get_btree_table(class.relnamespace, &class.relname)
                .expect("an index has a table");
            for (position, indexed) in index.columns.iter().enumerate() {
                let mut column = if let Some(expression) = &indexed.expression {
                    let expression = crate::deparse::name_reg_constants(conn, expression);
                    let sql = format!(
                        "SELECT {expression} FROM {}",
                        quote_identifier(&class.relname)
                    );
                    let (Some(ast::Cmd::Stmt(ast::Stmt::Select(select))), _) =
                        PostgresDialect::default()
                            .parse_internal(&sql)
                            .expect("index expressions are valid engine SQL")
                    else {
                        unreachable!("the statement is SELECT");
                    };
                    turso_core::schema::view::extract_view_columns(
                        class.relnamespace,
                        &select,
                        &schema,
                    )
                    .expect("index expressions reference their table")
                    .columns
                    .remove(0)
                    .column
                } else {
                    table.columns()[indexed.position].clone()
                };
                column.name.clone_from(&indexed.name);
                // FIXME(pg-catalog): PostgreSQL index attributes have no NOT NULL
                // constraint. A stored pg_attribute should own this flag.
                column.set_notnull(false);
                column.set_rowid_alias(false);
                rows.push(simple_attribute_row(&schema, index.oid, position, &column));
            }
        }
        let sequence = PostgresDialect::default().parse_table_sql("CREATE TABLE sequence_columns (last_value BIGINT, log_cnt BIGINT, is_called BOOLEAN)", 0).expect("sequence definition is valid");
        for (oid, _, _) in sequence_catalog_entries(&schema) {
            for (position, column) in sequence.columns().iter().enumerate() {
                rows.push(simple_attribute_row(&schema, oid, position, column));
            }
        }
        for &(oid, name, _, _) in BUILTIN_CATALOGS {
            for (position, column) in builtin_catalog_columns(&schema, name).iter().enumerate() {
                rows.push(simple_attribute_row(&schema, oid, position, column));
            }
        }
        Ok(rows)
    }
}

/// Attributes of catalog and view columns, which have no defaults or identity.
fn simple_attribute_row(
    schema: &Schema,
    oid: i64,
    position: usize,
    column: &turso_core::schema::Column,
) -> Vec<Value> {
    vec![
        Value::from_i64(oid),
        Value::build_text(column.name.clone()),
        Value::from_i64(attribute_type_oid(schema, column, true)),
        Value::from_i64(-1),
        Value::from_i64(-1),
        Value::from_i64(position as i64 + 1),
        Value::from_i64(i64::from(column.array_dimensions())),
        Value::from_i64(-1),
        Value::from_i64(attribute_typmod(column)),
        Value::from_i64(1),
        Value::build_text("p"),
        Value::build_text("i"),
        Value::build_text(""),
        Value::from_i64(i64::from(column.notnull())),
        Value::from_i64(0),
        Value::from_i64(0),
        Value::build_text(""),
        Value::build_text(""),
        Value::from_i64(0),
        Value::from_i64(1),
        Value::from_i64(0),
        Value::from_i64(0),
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
    ]
}

/// The type modifier of a column, which is -1 when the type has none.
pub(crate) fn attribute_typmod(column: &turso_core::schema::Column) -> i64 {
    let parameters: Option<Vec<i64>> = column
        .ty_params
        .iter()
        .map(|parameter| type_parameter_value(parameter))
        .collect();
    parameters
        .and_then(|parameters| {
            crate::pg_type::type_modifier(sqlite_type_to_pg_oid(&column.ty_str), &parameters)
                .ok()?
        })
        .unwrap_or(-1)
}

/// The value of a type parameter, which the schema holds as a number or, after
/// the table SQL is read again, as a number with a sign.
pub(crate) fn type_parameter_value(parameter: &ast::Expr) -> Option<i64> {
    match parameter {
        ast::Expr::Literal(ast::Literal::Numeric(text)) => text.parse().ok(),
        ast::Expr::Unary(ast::UnaryOperator::Negative, inner) => {
            type_parameter_value(inner).map(|value| -value)
        }
        ast::Expr::Unary(ast::UnaryOperator::Positive, inner) => type_parameter_value(inner),
        _ => None,
    }
}

// FIXME(pg-catalog): Until columns store atttypid and atttypmod, look
// up the declared element type and use its pg_type row for arrays.
pub(crate) fn stored_column_type(
    schema: &Schema,
    column: &turso_core::schema::Column,
) -> Option<ast::DialectType> {
    let element = stored_type_oid(schema, &column.ty_str)?;
    let id = if column.is_array() {
        let array = type_properties(schema, element)?.typarray;
        if array == 0 {
            return None;
        }
        array
    } else {
        element.try_into().ok()?
    };
    Some(ast::DialectType {
        id: ast::TypeId(id),
        modifier: ast::TypeMod(attribute_typmod(column).try_into().ok()?),
    })
}

/// Resolves declared column types for table, view and index attributes.
fn attribute_type_oid(
    schema: &Schema,
    column: &turso_core::schema::Column,
    is_strict: bool,
) -> i64 {
    let (element, is_enum) = match schema.get_type_def(&column.ty_str, is_strict) {
        Some(td) if !td.is_builtin => (user_type_oid(td.stored_name()), td.enum_values().is_some()),
        _ => (sqlite_type_to_pg_oid(&column.ty_str), false),
    };
    if column.array_dimensions() == 0 {
        return element;
    }
    if is_enum {
        return user_array_type_oid(element);
    }
    built_in_type(element)
        .map(|ty| ty.array_oid)
        .filter(|array_oid| *array_oid != 0)
        .unwrap_or(element)
}

/// The oid of the type that `ty` names without its `[]`: the element type of
/// an array, else `ty` itself. None when `ty` is a type name that tursopg
/// does not know.
pub(crate) fn element_type_oid(ty: &turso_core::dialect::TypeRef) -> Option<i64> {
    match &ty.identity {
        turso_core::dialect::TypeIdentity::Registered(td) if !td.is_builtin => {
            Some(user_type_oid(td.stored_name()))
        }
        turso_core::dialect::TypeIdentity::Registered(td) => pg_type_oid(td.stored_name()),
        turso_core::dialect::TypeIdentity::Name(name) => pg_type_oid(name),
    }
}

pub(crate) const SUPERUSER_OID: i64 = 10;
const USER_ROLE_OID_START: i64 = 16384;

/// Returns the PostgreSQL OID of a role. The built-in superuser has the OID
/// of the PostgreSQL bootstrap superuser, a predefined role has its own
/// oid, and `public` has OID 0, as in PostgreSQL's access control lists.
pub(crate) fn role_oid(id: RoleId) -> i64 {
    match id {
        RoleId::SUPERUSER => SUPERUSER_OID,
        RoleId::PUBLIC => 0,
        _ => predefined_role_oid(id).unwrap_or_else(|| {
            assert!(
                id.get() > 0,
                "a role with a negative id must be a predefined role, got {}",
                id.get()
            );
            USER_ROLE_OID_START + id.get()
        }),
    }
}

/// The engine role ID corresponding to a PostgreSQL role OID.
pub(crate) fn role_id_from_oid(oid: i64) -> Option<RoleId> {
    match oid {
        SUPERUSER_OID => Some(RoleId::SUPERUSER),
        0 => Some(RoleId::PUBLIC),
        oid if oid > USER_ROLE_OID_START => Some(RoleId::from_stored(oid - USER_ROLE_OID_START)),
        oid => predefined_role_by_oid(oid),
    }
}

/// The name of the role with PostgreSQL oid `oid`, including
/// `pg_database_owner`, which `pg_roles` lists without its being a role of
/// the engine.
pub(crate) fn role_name_by_oid(roles: &RoleCatalog, oid: i64) -> Option<String> {
    if oid == PG_DATABASE_OWNER_OID {
        return Some(PG_DATABASE_OWNER_NAME.to_string());
    }
    postgres_roles(roles)
        .find(|role| role_oid(role.id) == oid)
        .map(|role| role.name)
}

/// The PostgreSQL oid of the role named `name`, the inverse of
/// [`role_name_by_oid`].
pub(crate) fn role_oid_by_name(roles: &RoleCatalog, name: &str) -> Option<i64> {
    pg_role_by_name(roles, name).map(|role| match role {
        PgRole::Engine(id) => role_oid(id),
        PgRole::DatabaseOwner => PG_DATABASE_OWNER_OID,
    })
}

/// A role that `pg_roles` lists: one of the engine's roles, or
/// `pg_database_owner`, which is not a role of the engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PgRole {
    Engine(RoleId),
    DatabaseOwner,
}

/// The engine's role named `name`, the built-in superuser `postgres`
/// included. `pg_database_owner` is not a role of the engine.
pub(crate) fn engine_role_by_name(roles: &RoleCatalog, name: &str) -> Option<RoleId> {
    match pg_role_by_name(roles, name)? {
        PgRole::Engine(id) => Some(id),
        PgRole::DatabaseOwner => None,
    }
}

/// The role named `name` among those `pg_roles` lists.
pub(crate) fn pg_role_by_name(roles: &RoleCatalog, name: &str) -> Option<PgRole> {
    if name == PG_DATABASE_OWNER_NAME {
        return Some(PgRole::DatabaseOwner);
    }
    postgres_roles(roles)
        .find(|role| role.name == name)
        .map(|role| PgRole::Engine(role.id))
}

/// The roles that PostgreSQL has: its bootstrap superuser, which is the
/// built-in [RoleId::SUPERUSER], its predefined roles, and the roles in the
/// core role catalog. `public` is not a role in PostgreSQL, only a name for
/// [RoleId::PUBLIC] in access control lists.
pub(crate) fn postgres_roles(roles: &RoleCatalog) -> impl Iterator<Item = Role> + '_ {
    let superuser = Role {
        id: RoleId::SUPERUSER,
        name: BOOTSTRAP_SUPERUSER_NAME.to_string(),
        superuser: true,
        inherit: true,
        bypassrls: true,
    };
    std::iter::once(superuser)
        .chain(predefined_roles())
        .chain(roles.iter().cloned())
}

/// Virtual table implementation for pg_catalog.pg_roles.
#[derive(Debug)]
struct PgRolesTable;

impl SnapshotRows for PgRolesTable {
    const SCHEMA: &'static str = "CREATE TABLE pg_roles (
            oid INTEGER,
            rolname name,
            rolsuper INTEGER,
            rolinherit INTEGER,
            rolcreaterole INTEGER,
            rolcreatedb INTEGER,
            rolcanlogin INTEGER,
            rolreplication INTEGER,
            rolconnlimit INTEGER,
            rolpassword TEXT,
            rolvaliduntil TEXT,
            rolbypassrls INTEGER,
            rolconfig TEXT
        ) STRICT";
    const TABLE_OID: Option<i64> = None;
    const ESTIMATED_COST: f64 = 10.0;
    const ESTIMATED_ROWS: u32 = 2;

    fn load_rows(conn: &Connection) -> Result<Vec<Vec<Value>>> {
        let mut rows: Vec<_> = postgres_roles(&connection_roles(conn))
            .map(|role| role_row(&role))
            .collect();
        rows.push(vec![
            Value::from_i64(PG_DATABASE_OWNER_OID),
            Value::build_text(PG_DATABASE_OWNER_NAME),
            Value::from_i64(0),
            Value::from_i64(1),
            Value::from_i64(0),
            Value::from_i64(0),
            Value::from_i64(0),
            Value::from_i64(0),
            Value::from_i64(-1),
            Value::Null,
            Value::Null,
            Value::from_i64(0),
            Value::Null,
        ]);
        Ok(rows)
    }
}

/// `CREATE ROLE` creates roles that cannot log in, so only the built-in
/// superuser can.
fn role_row(role: &Role) -> Vec<Value> {
    let superuser = Value::from_i64(role.superuser as i64);
    let can_login = role.id == RoleId::SUPERUSER;
    vec![
        Value::from_i64(role_oid(role.id)),     // oid
        Value::build_text(role.name.clone()),   // rolname
        superuser.clone(),                      // rolsuper
        Value::from_i64(role.inherit as i64),   // rolinherit
        superuser.clone(),                      // rolcreaterole
        superuser.clone(),                      // rolcreatedb
        Value::from_i64(can_login as i64),      // rolcanlogin
        superuser,                              // rolreplication
        Value::from_i64(-1),                    // rolconnlimit (-1 = no limit)
        Value::Null,                            // rolpassword (never exposed)
        Value::Null,                            // rolvaliduntil
        Value::from_i64(role.bypassrls as i64), // rolbypassrls
        Value::Null,                            // rolconfig
    ]
}

/// Virtual table implementation for pg_catalog.pg_auth_members: the
/// memberships that `GRANT role TO role` made.
#[derive(Debug)]
struct PgAuthMembersTable;

impl SnapshotRows for PgAuthMembersTable {
    const SCHEMA: &'static str = "CREATE TABLE pg_auth_members (
            oid INTEGER,
            roleid INTEGER,
            member INTEGER,
            grantor INTEGER,
            admin_option BOOLEAN,
            inherit_option BOOLEAN,
            set_option BOOLEAN
        )";
    const TABLE_OID: Option<i64> = None;
    const ESTIMATED_COST: f64 = 10.0;
    const ESTIMATED_ROWS: u32 = 2;

    fn load_rows(conn: &Connection) -> Result<Vec<Vec<Value>>> {
        Ok(connection_roles(conn)
            .memberships()
            .iter()
            .map(|membership| {
                vec![
                    // Membership oids start where PostgreSQL's own objects
                    // end, as role oids do.
                    Value::from_i64(USER_ROLE_OID_START + membership.id),
                    Value::from_i64(role_oid(membership.role)),
                    Value::from_i64(role_oid(membership.member)),
                    Value::from_i64(role_oid(membership.grantor)),
                    Value::from_i64(membership.admin_option as i64),
                    Value::from_i64(membership.inherit_option as i64),
                    Value::from_i64(membership.set_option as i64),
                ]
            })
            .collect())
    }
}

/// Virtual table implementation for pg_catalog.pg_proc
#[derive(Debug)]
struct PgProcTable;

impl SnapshotRows for PgProcTable {
    const SCHEMA: &'static str = "CREATE TABLE pg_proc (
            oid INTEGER,
            proname name,
            pronamespace INTEGER,
            proowner INTEGER,
            prolang INTEGER,
            procost REAL,
            prorows REAL,
            provariadic INTEGER,
            prokind \"char\",
            prosecdef BOOLEAN,
            proleakproof BOOLEAN,
            proisstrict BOOLEAN,
            proretset BOOLEAN,
            provolatile \"char\",
            proparallel \"char\",
            pronargs INTEGER,
            pronargdefaults INTEGER,
            prorettype INTEGER,
            proargtypes OIDVECTOR,
            proallargtypes TEXT,
            proargmodes TEXT,
            proargnames TEXT,
            proargdefaults TEXT,
            protrftypes TEXT,
            prosrc TEXT,
            probin TEXT,
            prosqlbody TEXT,
            proconfig TEXT,
            proacl TEXT,
            tableoid INTEGER HIDDEN
        ) STRICT";
    const TABLE_OID: Option<i64> = Some(Self::CATALOG_OID);
    const ESTIMATED_COST: f64 = 100.0;
    const ESTIMATED_ROWS: u32 = 100;

    fn load_rows(conn: &Connection) -> Result<Vec<Vec<Value>>> {
        const INTERNAL_LANGUAGE: i64 = 12;
        let mut rows: Vec<Vec<Value>> = crate::procs::PROCS
            .iter()
            .map(|proc| {
                vec![
                    Value::from_i64(proc.oid),
                    Value::build_text(proc.name),
                    Value::from_i64(11),
                    Value::from_i64(SUPERUSER_OID),
                    Value::from_i64(INTERNAL_LANGUAGE),
                    Value::from_f64(proc.cost),
                    Value::from_f64(proc.rows),
                    Value::from_i64(proc.variadic_type),
                    Value::build_text(proc.kind),
                    Value::from_i64(0),
                    Value::from_i64(i64::from(proc.leakproof)),
                    Value::from_i64(i64::from(proc.strict)),
                    Value::from_i64(i64::from(proc.returns_set)),
                    Value::build_text(proc.volatility),
                    Value::build_text(proc.parallel),
                    Value::from_i64(proc.arg_types.len() as i64),
                    Value::from_i64(0),
                    Value::from_i64(proc.result),
                    crate::pg_type::oidvector_value(proc.arg_types),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::build_text(proc.source),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                ]
            })
            .collect();
        rows.extend(sql_function_rows(conn));
        Ok(rows)
    }
}

/// PostgreSQL's oid of the `sql` language in `pg_language`.
const SQL_LANGUAGE_OID: i64 = 14;

/// The `pg_proc` rows of the functions that users defined with CREATE
/// FUNCTION.
fn sql_function_rows(conn: &Connection) -> Vec<Vec<Value>> {
    let schema = conn.current_schema();
    let Some(state) = crate::schema_state::schema_state(&schema) else {
        return Vec::new();
    };
    state
        .functions
        .iter()
        .filter_map(|function| {
            // A function whose stored statement cannot be read cannot be
            // called either, and is left out.
            let definition = function.definition().ok()?;
            let signature = function.resolver_row().ok()??;
            let has_argument_names = definition
                .parameters
                .iter()
                .any(|parameter| parameter.name.is_some());
            let argument_names = if has_argument_names {
                // PostgreSQL stores an empty name for a parameter without
                // one when another parameter has a name.
                let names: Vec<&str> = definition
                    .parameters
                    .iter()
                    .map(|parameter| parameter.name.as_deref().unwrap_or_default())
                    .collect();
                let mut text = String::new();
                turso_pg_catalog::push_array(&names, &mut text);
                Value::build_text(text)
            } else {
                Value::Null
            };
            Some(vec![
                Value::from_i64(function.oid),                            // oid
                Value::build_text(function.name.clone()),                 // proname
                Value::from_i64(namespace_oid(function.namespace)),       // pronamespace
                Value::from_i64(role_oid(function.owner)),                // proowner
                Value::from_i64(SQL_LANGUAGE_OID),                        // prolang
                Value::from_f64(definition.hints.cost),                   // procost
                Value::from_f64(0.0),                                     // prorows
                Value::from_i64(0),                                       // provariadic
                Value::build_text("f"),                                   // prokind
                Value::from_i64(0),                                       // prosecdef
                Value::from_i64(definition.hints.leakproof.into()),       // proleakproof
                Value::from_i64(definition.hints.strict.into()),          // proisstrict
                Value::from_i64(0),                                       // proretset
                Value::build_text(definition.volatility.letter()),        // provolatile
                Value::build_text(definition.hints.parallel.to_string()), // proparallel
                Value::from_i64(function.argument_count as i64),          // pronargs
                Value::from_i64(0),                                       // pronargdefaults
                Value::from_i64(signature.result),                        // prorettype
                crate::pg_type::oidvector_value(&signature.arg_types),    // proargtypes
                Value::Null,                                              // proallargtypes
                Value::Null,                                              // proargmodes
                argument_names,                                           // proargnames
                Value::Null,                                              // proargdefaults
                Value::Null,                                              // protrftypes
                Value::build_text(definition.source.clone()),             // prosrc
                Value::Null,                                              // probin
                Value::Null,                                              // prosqlbody
                Value::Null,                                              // proconfig
                Value::Null,                                              // proacl
            ])
        })
        .collect()
}

/// Virtual table implementation for pg_catalog.pg_database
/// Returns one row per database, deriving the name from the database file path.
#[derive(Debug)]
struct PgDatabaseTable;

impl SnapshotRows for PgDatabaseTable {
    const SCHEMA: &'static str = "CREATE TABLE pg_database (
            oid INTEGER,
            datname name,
            datdba INTEGER,
            encoding INTEGER,
            datlocprovider \"char\",
            datistemplate BOOLEAN,
            datallowconn BOOLEAN,
            datconnlimit INTEGER,
            datfrozenxid INTEGER,
            datminmxid INTEGER,
            dattablespace INTEGER,
            datcollate TEXT,
            datctype TEXT,
            daticulocale TEXT,
            daticurules TEXT,
            datacl TEXT,
            tableoid INTEGER HIDDEN
        ) STRICT";
    const TABLE_OID: Option<i64> = Some(Self::CATALOG_OID);
    const ESTIMATED_COST: f64 = 10.0;
    const ESTIMATED_ROWS: u32 = 1;

    fn load_rows(conn: &Connection) -> Result<Vec<Vec<Value>>> {
        let db_name = db_name_from_path(conn.db_file_path());
        Ok(vec![vec![
            Value::from_i64(16384),           // oid
            Value::build_text(db_name),       // datname
            Value::from_i64(10),              // datdba (bootstrap superuser OID)
            Value::from_i64(6),               // encoding (UTF8)
            Value::build_text("c"),           // datlocprovider (libc)
            Value::from_i64(0),               // datistemplate
            Value::from_i64(1),               // datallowconn
            Value::from_i64(-1),              // datconnlimit (unlimited)
            Value::from_i64(0),               // datfrozenxid
            Value::from_i64(0),               // datminmxid
            Value::from_i64(1663),            // dattablespace (pg_default)
            Value::build_text("en_US.UTF-8"), // datcollate
            Value::build_text("en_US.UTF-8"), // datctype
            Value::Null,                      // daticulocale
            Value::Null,                      // daticurules
            Value::Null,                      // datacl
        ]])
    }
}

/// Shared by the pg_database virtual table and current_database() so both
/// report the same database name.
pub(crate) fn db_name_from_path(path: &str) -> String {
    std::path::Path::new(path)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or(path)
        .to_string()
}

/// Virtual table implementation for pg_catalog.pg_am
/// Stub: returns two access methods (heap and btree).
#[derive(Debug)]
struct PgAmTable;

impl SnapshotRows for PgAmTable {
    const SCHEMA: &'static str = "CREATE TABLE pg_am (
            oid INTEGER,
            amname name,
            amhandler TEXT,
            amtype \"char\",
            tableoid INTEGER HIDDEN
        ) STRICT";
    /// Fixed PostgreSQL OID of pg_am, which lists table and index access methods.
    /// Must match PostgreSQL for tableoid and pg_depend references used by pg_dump.
    const TABLE_OID: Option<i64> = Some(Self::CATALOG_OID);
    const ESTIMATED_COST: f64 = 10.0;
    const ESTIMATED_ROWS: u32 = 2;

    fn load_rows(_conn: &Connection) -> Result<Vec<Vec<Value>>> {
        Ok(vec![
            vec![
                Value::from_i64(2),                        // oid
                Value::build_text("heap"),                 // amname
                Value::build_text("heap_tableam_handler"), // amhandler
                Value::build_text("t"),                    // amtype (table)
            ],
            vec![
                Value::from_i64(403),           // oid
                Value::build_text("btree"),     // amname
                Value::build_text("bthandler"), // amhandler
                Value::build_text("i"),         // amtype (index)
            ],
        ])
    }
}

/// Generic empty PG catalog table — always returns no rows.
/// Used for catalog tables psql queries but we don't yet need real data for.
#[derive(Debug, Clone)]
struct EmptyPgCatalogTable {
    create_sql: String,
}

impl VirtualTableModule for EmptyPgCatalogTable {
    type Table = Self;

    fn schema(&self, _args: &[Value]) -> Result<String> {
        Ok(self.create_sql.clone())
    }

    fn create(&self, _args: &[Value]) -> Result<Self::Table> {
        Ok(self.clone())
    }

    fn innocuous(&self) -> bool {
        true
    }
}

impl VirtualTable for EmptyPgCatalogTable {
    type Cursor = EmptyPgCatalogCursor;

    fn open(&self, _conn: Arc<Connection>) -> Result<Self::Cursor> {
        Ok(EmptyPgCatalogCursor)
    }

    fn best_index(
        &self,
        constraints: &[ConstraintInfo],
        _order_by: &[OrderByInfo],
    ) -> Result<IndexInfo, ResultCode> {
        let constraint_usages = constraints
            .iter()
            .map(|_| turso_ext::ConstraintUsage {
                argv_index: None,
                omit: false,
            })
            .collect();
        Ok(IndexInfo {
            idx_num: 0,
            idx_str: None,
            order_by_consumed: false,
            estimated_cost: 10.0,
            estimated_rows: 0,
            constraint_usages,
        })
    }
}

struct EmptyPgCatalogCursor;

impl VirtualTableCursor for EmptyPgCatalogCursor {
    fn next(&mut self) -> turso_core::types::IOResultOr<bool> {
        Ok(IOResult::Done(false))
    }
    fn rowid(&self) -> i64 {
        0
    }
    fn column(&mut self, _column: usize) -> turso_core::types::IOResultOr<Value> {
        Ok(IOResult::Done(Value::Null))
    }
    fn filter(
        &mut self,
        _args: &[Value],
        _idx_str: Option<&str>,
        _idx_num: i32,
    ) -> turso_core::types::IOResultOr<bool> {
        Ok(IOResult::Done(false))
    }
}

/// Virtual table implementation for pg_tables
/// Maps user tables to PostgreSQL's pg_tables view
#[derive(Debug)]
struct PgTablesTable;

impl SnapshotRows for PgTablesTable {
    const SCHEMA: &'static str = "CREATE TABLE pg_tables (
            schemaname name,
            tablename name,
            tableowner name,
            tablespace name,
            hasindexes INTEGER,
            hasrules INTEGER,
            hastriggers INTEGER,
            rowsecurity INTEGER
        ) STRICT";
    const TABLE_OID: Option<i64> = None;
    const ESTIMATED_COST: f64 = 1000.0;
    const ESTIMATED_ROWS: u32 = 100;

    fn load_rows(conn: &Connection) -> Result<Vec<Vec<Value>>> {
        let schema = conn.current_schema();
        let mut rows = Vec::new();
        let tables = user_tables_sorted(&schema);

        for (namespace, name, table) in tables {
            let btree = table.btree().expect("user tables are B-trees");
            rows.push(vec![
                Value::build_text(schema_name_of(&schema, namespace).to_string()), // schemaname
                Value::Text(btree.name.as_str().to_string().into()),               // tablename
                Value::build_text(relation_owner_name(conn, &schema, namespace, &name)), // tableowner
                Value::Null,        // tablespace
                Value::from_i64(0), // hasindexes
                Value::from_i64(0), // hasrules
                Value::from_i64(0), // hastriggers
                Value::from_i64(0), // rowsecurity
            ]);
        }

        Ok(rows)
    }
}

#[derive(Debug)]
struct PgPoliciesTable;

impl SnapshotRows for PgPoliciesTable {
    const SCHEMA: &'static str = "CREATE TABLE pg_policies (
            schemaname name,
            tablename name,
            policyname name,
            permissive TEXT,
            roles TEXT[],
            cmd TEXT,
            qual TEXT,
            with_check TEXT
        ) STRICT";
    const TABLE_OID: Option<i64> = None;
    const ESTIMATED_COST: f64 = 100.0;
    const ESTIMATED_ROWS: u32 = 50;

    /// As PostgreSQL's view: `roles` is `{public}` for PUBLIC and the role
    /// names in order otherwise.
    fn load_rows(conn: &Connection) -> Result<Vec<Vec<Value>>> {
        let schema = conn.current_schema();
        let role_catalog = schema_roles(&schema);
        Ok(catalog_policies(conn, &schema)
            .into_iter()
            .map(|policy| {
                let mut roles: Vec<String> = if policy.policy.roles == [RoleId::PUBLIC] {
                    vec!["public".to_string()]
                } else {
                    policy
                        .policy
                        .roles
                        .iter()
                        .filter_map(|role| role_name_by_oid(role_catalog, role_oid(*role)))
                        .collect()
                };
                roles.sort();
                let permissive = if policy.policy.permissive {
                    "PERMISSIVE"
                } else {
                    "RESTRICTIVE"
                };
                let command = match policy.policy.command {
                    ast::PolicyCommand::All => "ALL",
                    ast::PolicyCommand::Select => "SELECT",
                    ast::PolicyCommand::Insert => "INSERT",
                    ast::PolicyCommand::Update => "UPDATE",
                    ast::PolicyCommand::Delete => "DELETE",
                };
                vec![
                    Value::build_text(schema_name_of(&schema, policy.namespace).to_string()),
                    Value::build_text(policy.table_name.to_string()),
                    Value::build_text(policy.policy.name.clone()),
                    Value::build_text(permissive),
                    Value::build_text(text_array_literal(roles.iter().map(String::as_str))),
                    Value::build_text(command),
                    policy.qual.map_or(Value::Null, Value::build_text),
                    policy.with_check.map_or(Value::Null, Value::build_text),
                ]
            })
            .collect())
    }
}

/// A row-level security policy as `pg_policies` shows it.
struct CatalogPolicy<'a> {
    namespace: NamespaceId,
    table_name: &'a str,
    policy: &'a RowPolicy,
    /// The `USING` condition as PostgreSQL prints it.
    qual: Option<String>,
    /// The `WITH CHECK` condition as PostgreSQL prints it.
    with_check: Option<String>,
}

/// The policies of every table, ordered by table oid and then as created.
fn catalog_policies<'a>(conn: &Connection, schema: &'a Schema) -> Vec<CatalogPolicy<'a>> {
    let Some(catalog) = crate::classes::class_catalog(schema) else {
        return Vec::new();
    };
    let mut policies = Vec::new();
    for class in catalog.classes() {
        if class.relpolicies.is_empty() {
            continue;
        }
        let Some(table) = schema.get_btree_table(class.relnamespace, &class.relname) else {
            continue;
        };
        let condition_text = |condition: &Option<ast::Expr>, written: &Option<String>| {
            let (condition, written) = (condition.as_ref()?, written.as_ref()?);
            Some(crate::policies::condition_text(
                conn, condition, written, &table,
            ))
        };
        for (details, policy) in class.relpolicies.iter() {
            policies.push(CatalogPolicy {
                namespace: class.relnamespace,
                table_name: &class.relname,
                policy,
                qual: condition_text(&policy.using_expr, &details.using_sql),
                with_check: condition_text(&policy.check_expr, &details.check_sql),
            });
        }
    }
    policies
}

#[derive(Debug)]
struct PgIndexesTable;

impl SnapshotRows for PgIndexesTable {
    const SCHEMA: &'static str = "CREATE TABLE pg_indexes (
            schemaname name,
            tablename name,
            indexname name,
            tablespace name,
            indexdef TEXT
        ) STRICT";
    const TABLE_OID: Option<i64> = None;
    const ESTIMATED_COST: f64 = 100.0;
    const ESTIMATED_ROWS: u32 = 50;

    fn load_rows(conn: &Connection) -> Result<Vec<Vec<Value>>> {
        let schema = conn.current_schema();
        let mut rows = Vec::new();

        for index in catalog_indexes(&schema) {
            rows.push(vec![
                Value::build_text(schema_name_of(&schema, index.namespace).to_string()),
                Value::build_text(index.table.name.as_str().to_string()),
                Value::build_text(index.name.clone()),
                Value::Null,
                Value::build_text(index_definition(
                    conn,
                    &index,
                    Some(schema_name_of(&schema, index.namespace)),
                )),
            ]);
        }

        Ok(rows)
    }
}

// ──────────────────────────────────────────────────────────────────────
// pg_type
// ──────────────────────────────────────────────────────────────────────

const PG_TYPE_SQL: &str = "CREATE TABLE pg_type (oid INTEGER, typname name, typnamespace INTEGER, typowner INTEGER, typlen INTEGER, typbyval BOOLEAN, typtype \"char\", typcategory \"char\", typispreferred BOOLEAN, typisdefined BOOLEAN, typdelim \"char\", typrelid INTEGER, typsubscript TEXT, typelem INTEGER, typarray INTEGER, typinput TEXT, typoutput TEXT, typreceive TEXT, typsend TEXT, typmodin TEXT, typmodout TEXT, typanalyze TEXT, typalign \"char\", typstorage \"char\", typnotnull BOOLEAN, typbasetype INTEGER, typtypmod INTEGER, typndims INTEGER, typcollation INTEGER, typdefaultbin TEXT, typdefault TEXT, typacl TEXT, tableoid INTEGER HIDDEN) STRICT";

/// The `typname` of the built-in type with this oid.
pub(crate) fn pg_type_name(oid: i64) -> Option<&'static str> {
    built_in_type(oid).map(|info| info.name)
}

/// The name of the type made by CREATE TYPE or CREATE DOMAIN that has the oid
/// `oid`, quoted where it needs it. The oid of such a type is the one that its
/// pg_type row has.
pub(crate) fn custom_type_name(conn: &Connection, oid: i64) -> Option<String> {
    let schema = conn.current_schema();
    let entry = custom_type(&schema, oid)?;
    let suffix = if entry.array_oid == oid { "[]" } else { "" };
    let ty = entry.def;
    let name = quote_identifier(ty.display_name());
    Some(if type_is_visible(conn, ty) {
        format!("{name}{suffix}")
    } else {
        let namespace = user_type_namespace(ty);
        format!(
            "{}.{name}{suffix}",
            quote_identifier(schema_name_of(&schema, namespace))
        )
    })
}

pub(crate) struct UserType<'a> {
    pub def: &'a Arc<TypeDef>,
    pub oid: i64,
    pub array_oid: i64,
}

pub(crate) fn custom_type(schema: &Schema, oid: i64) -> Option<UserType<'_>> {
    user_types(schema).find(|ty| ty.oid == oid || (oid != 0 && ty.array_oid == oid))
}

pub(crate) fn user_types(schema: &Schema) -> impl Iterator<Item = UserType<'_>> {
    schema.type_registry().user_types().map(|(_, def)| {
        let (oid, array_oid) = user_type_oids(def);
        UserType {
            def,
            oid,
            array_oid,
        }
    })
}

fn user_type_oids(def: &TypeDef) -> (i64, i64) {
    let oid = user_type_oid(def.stored_name());
    let array_oid = if def.is_domain || def.enum_values().is_some() {
        user_array_type_oid(oid)
    } else {
        0
    };
    (oid, array_oid)
}

/// The metadata needed to describe a session type to a PostgreSQL client.
pub enum UserTypeKind {
    Enum(Vec<String>),
    Array(u32),
    Domain(u32),
}

/// The schema name, type name and kind of a user type in this session.
pub fn user_type(conn: &Connection, oid: u32) -> Option<(String, String, UserTypeKind)> {
    if let Some(row) = turso_pg_catalog::PgType::by_oid(oid) {
        if row.typtype == 'd' {
            let ns = turso_pg_catalog::PgNamespace::by_oid(row.typnamespace)?;
            return Some((
                ns.nspname.to_owned(),
                row.typname.to_owned(),
                UserTypeKind::Domain(row.typbasetype),
            ));
        }
    }
    let schema = conn.current_schema();
    let ty = custom_type(&schema, i64::from(oid))?;
    let td = ty.def;
    let namespace = schema.namespace_name(user_type_namespace(td))?.to_owned();
    let mut name = td.display_name().to_owned();
    let kind = if ty.array_oid == i64::from(oid) {
        name.insert(0, '_');
        UserTypeKind::Array(ty.oid.try_into().ok()?)
    } else if td.is_domain {
        UserTypeKind::Domain(stored_type_oid(&schema, td.base())?.try_into().ok()?)
    } else {
        UserTypeKind::Enum(td.enum_values()?.iter().map(|v| v.label.clone()).collect())
    };
    Some((namespace, name, kind))
}

pub(crate) fn stored_type_oid(schema: &Schema, name: &str) -> Option<i64> {
    stored_user_type_oid(schema, name).or_else(|| pg_type_oid(name))
}

fn stored_user_type_oid(schema: &Schema, name: &str) -> Option<i64> {
    let td = schema.get_type_def_unchecked(name)?;
    (!td.is_builtin).then(|| user_type_oids(td).0)
}

/// Whether the search path reaches `type_def` before any other type of its name.
fn type_is_visible(conn: &Connection, type_def: &TypeDef) -> bool {
    let found = crate::pg_type::resolve_type(conn, None, type_def.display_name());
    matches!(found, Some(crate::pg_type::ResolvedType::User(found)) if found.key() == type_def.key())
}

fn user_type_namespace(type_def: &TypeDef) -> NamespaceId {
    type_def
        .namespace()
        .expect("a type that a user made belongs to a namespace")
}

/// The name of a type of the registry as it was written, without the quotes
/// of an identifier that needed them.
pub(crate) fn written_type_name(name: &str) -> String {
    match name
        .strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
    {
        Some(inner) => inner.replace("\"\"", "\""),
        None => name.to_string(),
    }
}

/// The `typcategory` of the built-in type with this oid: `A` for the array of
/// a built-in type.
pub(crate) fn pg_type_category(oid: i64) -> Option<char> {
    if built_in_type(oid).is_none() && built_in_array_element(oid).is_none() {
        return None;
    }
    Some(turso_pg_catalog::PgType::by_oid(oid.try_into().ok()?)?.typcategory)
}

#[derive(Debug)]
struct PgTypeTable;

impl SnapshotRows for PgTypeTable {
    const SCHEMA: &'static str = PG_TYPE_SQL;
    const TABLE_OID: Option<i64> = Some(Self::CATALOG_OID);
    const ESTIMATED_COST: f64 = 100.0;
    const ESTIMATED_ROWS: u32 = 50;

    fn load_rows(conn: &Connection) -> Result<Vec<Vec<Value>>> {
        Ok(Self::rows(conn))
    }
}

impl PgTypeTable {
    fn rows(conn: &Connection) -> Vec<Vec<Value>> {
        let mut rows = Vec::new();

        for ty in &BUILT_IN_TYPES {
            rows.push(make_type_row(ty.catalog(), ty.name, ty.array_oid));
            if ty.array_oid != 0 {
                let array = turso_pg_catalog::PgType::by_oid(ty.array_oid as u32)
                    .expect("a registered array has a pg_type row");
                rows.push(make_type_row(array, array.typname, 0));
            }
        }

        let schema = conn.current_schema();
        for ty in user_types(&schema) {
            let name = ty.def.display_name();
            let row = ty
                .catalog(&schema)
                .expect("a registered type has a base type");
            rows.push(make_type_row(&row, name, ty.array_oid));
            if ty.array_oid != 0 {
                rows.push(make_type_row(
                    &UserType::array(&row),
                    &format!("_{name}"),
                    0,
                ));
            }
        }
        rows
    }
}

/// The oid of the schema that has the type.
pub(crate) fn type_namespace_oid(type_def: &TypeDef) -> i64 {
    namespace_oid(user_type_namespace(type_def))
}

/// The fields of a session type. The generated PgType stores static
/// names, so the SQL view takes the display name from the schema.
pub(crate) fn type_properties(schema: &Schema, oid: i64) -> Option<PgType> {
    if let Some(ty) = PgType::by_oid(oid.try_into().ok()?) {
        return Some(*ty);
    }
    let ty = custom_type(schema, oid)?;
    let row = ty.catalog(schema)?;
    Some(if ty.array_oid == oid {
        UserType::array(&row)
    } else {
        row
    })
}

impl UserType<'_> {
    fn catalog(&self, schema: &Schema) -> Option<PgType> {
        // FIXME(pg-catalog): CREATE DOMAIN and CREATE TYPE should write
        // these pg_type rows, including the OIDs of their I/O functions.
        let base = if self.def.is_domain {
            let oid = stored_type_oid(schema, self.def.base())?;
            Some(type_properties(schema, oid)?)
        } else {
            None
        };
        let is_enum = self.def.enum_values().is_some();
        let mut row = PgType {
            oid: self.oid.try_into().ok()?,
            typnamespace: type_namespace_oid(self.def).try_into().ok()?,
            typname: "",
            typowner: 10,
            typlen: 4,
            typbyval: true,
            typtype: if is_enum { 'e' } else { 'b' },
            typcategory: if is_enum { 'E' } else { 'U' },
            typispreferred: false,
            typisdefined: true,
            typdelim: ',',
            typrelid: 0,
            typsubscript: 0,
            typelem: 0,
            typarray: self.array_oid.try_into().ok()?,
            typinput: if is_enum { 3506 } else { 0 },
            typoutput: if is_enum { 3507 } else { 0 },
            typreceive: if is_enum { 3532 } else { 0 },
            typsend: if is_enum { 3533 } else { 0 },
            typmodin: 0,
            typmodout: 0,
            typanalyze: 0,
            typalign: 'i',
            typstorage: 'p',
            typnotnull: self.def.is_domain && self.def.not_null,
            typbasetype: 0,
            typtypmod: -1,
            typndims: 0,
            typcollation: 0,
            typdefaultbin: None,
            typdefault: None,
            typacl: None,
        };
        if let Some(base) = base {
            row.typtype = 'd';
            row.typbasetype = base.oid;
            row.typcategory = base.typcategory;
            row.typlen = base.typlen;
            row.typbyval = base.typbyval;
            row.typalign = base.typalign;
            row.typstorage = base.typstorage;
            row.typcollation = base.typcollation;
            row.typinput = 2597; // domain_in
            row.typreceive = 2598; // domain_recv
            row.typoutput = base.typoutput;
            row.typsend = base.typsend;
        }
        Some(row)
    }

    fn array(element: &PgType) -> PgType {
        // Arrays share their handlers. The element determines alignment
        // and collation, even when it is a domain.
        PgType {
            oid: element.typarray,
            typelem: element.oid,
            typarray: 0,
            typlen: -1,
            typbyval: false,
            typtype: 'b',
            typcategory: 'A',
            typsubscript: 6179,
            typinput: 750,
            typoutput: 751,
            typreceive: 2400,
            typsend: 2401,
            typanalyze: 3816,
            typalign: if element.typalign == 'd' { 'd' } else { 'i' },
            typstorage: 'x',
            typnotnull: false,
            typbasetype: 0,
            ..*element
        }
    }
}

pub(crate) fn user_type_oid(name: &str) -> i64 {
    50000
        + (written_type_name(name)
            .as_bytes()
            .iter()
            .fold(0u64, |acc, &b| acc.wrapping_mul(31).wrapping_add(b as u64))
            % 10000) as i64
}

/// The oid of the array of the session type whose oid is `element_oid`.
/// The oids of the types of the schema are in 50000..60000, and these are in
/// 60000..70000.
fn user_array_type_oid(element_oid: i64) -> i64 {
    element_oid + 10000
}

fn type_storage<'a>(schema: &'a Schema, mut name: &'a str) -> char {
    while let Some(ty) = schema.get_type_def_unchecked(name) {
        if ty.is_builtin {
            break;
        }
        if !ty.is_domain {
            return 'p';
        }
        name = ty.base();
    }
    let oid = sqlite_type_to_pg_oid(name);
    built_in_type(oid)
        .expect("column type OIDs refer to PostgreSQL base types")
        .catalog()
        .typstorage
}

fn make_type_row(t: &PgType, name: &str, array: i64) -> Vec<Value> {
    // The SQL table exposes regproc columns as their display names.
    let procedure = |oid| {
        // FIXME(pg-catalog): enum clients cast these fields to oid. Keep
        // the numeric form until core can cast a regproc by name.
        if t.typtype == 'e' && oid != 0 {
            return Value::from_i64(i64::from(oid));
        }
        Value::build_text(turso_pg_catalog::PgProc::by_oid(oid).map_or("-", |p| p.proname))
    };
    vec![
        Value::from_i64(i64::from(t.oid)),
        Value::Text(name.into()),
        Value::from_i64(i64::from(t.typnamespace)),
        Value::from_i64(i64::from(t.typowner)),
        Value::from_i64(i64::from(t.typlen)),
        Value::from_i64(i64::from(t.typbyval)),
        Value::build_text(t.typtype.to_string()),
        Value::build_text(t.typcategory.to_string()),
        Value::from_i64(i64::from(t.typispreferred)),
        Value::from_i64(i64::from(t.typisdefined)),
        Value::build_text(t.typdelim.to_string()),
        Value::from_i64(i64::from(t.typrelid)),
        procedure(t.typsubscript),
        Value::from_i64(i64::from(t.typelem)),
        Value::from_i64(array), // typarray
        procedure(t.typinput),
        procedure(t.typoutput),
        procedure(t.typreceive),
        procedure(t.typsend),
        procedure(t.typmodin),
        procedure(t.typmodout),
        procedure(t.typanalyze),
        Value::build_text(t.typalign.to_string()),
        Value::build_text(t.typstorage.to_string()),
        Value::from_i64(i64::from(t.typnotnull)),
        Value::from_i64(i64::from(t.typbasetype)),
        Value::from_i64(i64::from(t.typtypmod)),
        Value::from_i64(i64::from(t.typndims)),
        Value::from_i64(i64::from(t.typcollation)),
        t.typdefaultbin.map_or(Value::Null, Value::build_text),
        t.typdefault.map_or(Value::Null, Value::build_text),
        Value::Null, // typacl
    ]
}

// ──────────────────────────────────────────────────────────────────────
// pg_constraint
// ──────────────────────────────────────────────────────────────────────

#[derive(strum::EnumString, strum::IntoStaticStr)]
enum ConstraintKind {
    #[strum(serialize = "p")]
    PrimaryKey,
    #[strum(serialize = "u")]
    Unique,
    #[strum(serialize = "f")]
    ForeignKey,
    #[strum(serialize = "c")]
    Check,
}

const PG_CONSTRAINT_SQL: &str = "CREATE TABLE pg_constraint (oid INTEGER, conname name, connamespace INTEGER, contype \"char\", condeferrable BOOLEAN, condeferred BOOLEAN, convalidated BOOLEAN, conrelid INTEGER, contypid INTEGER, conindid INTEGER, conparentid INTEGER, confrelid INTEGER, confupdtype \"char\", confdeltype \"char\", confmatchtype \"char\", conislocal BOOLEAN, coninhcount INTEGER, connoinherit BOOLEAN, conkey TEXT, confkey TEXT, conpfeqop TEXT, conppeqop TEXT, conffeqop TEXT, conexclop TEXT, conbin TEXT, tableoid INTEGER HIDDEN) STRICT";

#[derive(Debug)]
struct PgConstraintTable;

impl SnapshotRows for PgConstraintTable {
    const SCHEMA: &'static str = PG_CONSTRAINT_SQL;
    /// Fixed PostgreSQL OID of pg_constraint, which describes primary keys,
    /// unique constraints, foreign keys and checks.
    /// Must match PostgreSQL for tableoid and pg_depend references used by pg_dump.
    const TABLE_OID: Option<i64> = Some(Self::CATALOG_OID);
    const ESTIMATED_COST: f64 = 100.0;
    const ESTIMATED_ROWS: u32 = 50;

    fn load_rows(conn: &Connection) -> Result<Vec<Vec<Value>>> {
        Ok(Self::rows(conn))
    }
}

impl PgConstraintTable {
    fn rows(conn: &Connection) -> Vec<Vec<Value>> {
        let schema = conn.current_schema();
        let tbl_oid_map = table_oid_map(&schema);
        let indexes = catalog_indexes(&schema);

        catalog_constraints(&schema)
            .map(|constraint| {
                let table = constraint.table;
                let table_name = table.name.as_str();
                // table_oid_map has the names of the tables as
                // Table::legacy_name gives them.
                let table_oid = tbl_oid_map
                    .get(&(constraint.namespace, table.name.key()))
                    .copied()
                    .unwrap_or(0);
                let foreign_key = match constraint.source {
                    ConstraintSource::ForeignKey(fk) => Some(fk),
                    _ => None,
                };
                let parent = foreign_key.and_then(|fk| {
                    schema.get_btree_table(fk.parent_namespace, fk.parent_table.as_str())
                });
                let confrelid = foreign_key.map_or(0, |fk| {
                    tbl_oid_map
                        .get(&(fk.parent_namespace, fk.parent_table.key()))
                        .copied()
                        .unwrap_or(0)
                });
                let (conname, kind, conindid, conkey) = match constraint.source {
                    ConstraintSource::RowidPrimaryKey => {
                        let index = indexes
                            .iter()
                            .find(|index| index.table_oid == table_oid && index.primary)
                            .expect("rowid primary keys have a catalog index");
                        let conkey = column_numbers_text(
                            Some(table),
                            table
                                .primary_key_columns
                                .iter()
                                .map(|(name, _)| name.as_str()),
                        );
                        (
                            index.name.clone(),
                            ConstraintKind::PrimaryKey,
                            index.oid,
                            Some(conkey),
                        )
                    }
                    ConstraintSource::Unique(us) => {
                        let primary = unique_set_is_primary_key(table, us);
                        let conkey = column_numbers_text(
                            Some(table),
                            us.columns.iter().map(|c| c.name.as_str()),
                        );
                        let positions: Vec<usize> = us
                            .columns
                            .iter()
                            .map(|c| {
                                table
                                    .get_column(&c.name)
                                    .expect("constraint columns exist")
                                    .0
                            })
                            .collect();
                        let index = indexes
                            .iter()
                            .find(|index| {
                                index.table_oid == table_oid
                                    && index.unique
                                    && index.for_constraint
                                    && index.where_clause.is_none()
                                    && index
                                        .columns
                                        .iter()
                                        .all(|column| column.expression.is_none())
                                    && index.primary == primary
                                    && index
                                        .columns
                                        .iter()
                                        .map(|column| column.position)
                                        .eq(positions.iter().copied())
                            })
                            .expect("unique constraints have a catalog index");
                        let kind = if primary {
                            ConstraintKind::PrimaryKey
                        } else {
                            ConstraintKind::Unique
                        };
                        (index.name.clone(), kind, index.oid, Some(conkey))
                    }
                    ConstraintSource::ForeignKey(fk) => {
                        let conname = foreign_key_name(table_name, fk);
                        let conkey = column_numbers_text(
                            Some(table),
                            fk.child_columns.iter().map(String::as_str),
                        );
                        let conindid = parent
                            .as_deref()
                            .and_then(|parent| foreign_key_index(&indexes, confrelid, fk, parent))
                            .map_or(0, |index| index.oid);
                        (conname, ConstraintKind::ForeignKey, conindid, Some(conkey))
                    }
                    ConstraintSource::Check(chk) => {
                        let conname = check_name(table_name, chk);
                        let conkey = check_column_numbers_text(&chk.expr, table);
                        (conname, ConstraintKind::Check, 0, conkey)
                    }
                };
                let confkey = foreign_key.map(|fk| {
                    column_numbers_text(
                        parent.as_deref(),
                        referenced_columns(fk, parent.as_deref()),
                    )
                });
                let conbin = match constraint.source {
                    ConstraintSource::Check(chk) => {
                        Some(check_condition_text(conn, &chk.expr, table))
                    }
                    _ => None,
                };
                let deferred = i64::from(foreign_key.is_some_and(|fk| fk.deferred));
                let (confupdtype, confdeltype, confmatchtype) = match foreign_key {
                    Some(fk) => (
                        Value::build_text(ref_act_to_char(&fk.on_update)),
                        Value::build_text(ref_act_to_char(&fk.on_delete)),
                        // MATCH SIMPLE
                        Value::build_text("s"),
                    ),
                    None => (Value::Null, Value::Null, Value::Null),
                };
                let text_or_null =
                    |text: Option<String>| text.map_or(Value::Null, Value::build_text);
                let contype: &'static str = kind.into();
                vec![
                    Value::from_i64(constraint.oid),                      // oid
                    Value::build_text(conname),                           // conname
                    Value::from_i64(namespace_oid(constraint.namespace)), // connamespace
                    Value::build_text(contype),                           // contype
                    Value::from_i64(deferred),                            // condeferrable
                    Value::from_i64(deferred),                            // condeferred
                    Value::from_i64(1),                                   // convalidated
                    Value::from_i64(table_oid),                           // conrelid
                    Value::from_i64(0),                                   // contypid
                    Value::from_i64(conindid),                            // conindid
                    Value::from_i64(0),                                   // conparentid
                    Value::from_i64(confrelid),                           // confrelid
                    confupdtype,                                          // confupdtype
                    confdeltype,                                          // confdeltype
                    confmatchtype,                                        // confmatchtype
                    Value::from_i64(1),                                   // conislocal
                    Value::from_i64(0),                                   // coninhcount
                    Value::from_i64(0),                                   // connoinherit
                    text_or_null(conkey),                                 // conkey
                    text_or_null(confkey),                                // confkey
                    Value::Null,                                          // conpfeqop
                    Value::Null,                                          // conppeqop
                    Value::Null,                                          // conffeqop
                    Value::Null,                                          // conexclop
                    text_or_null(conbin),                                 // conbin
                ]
            })
            .collect()
    }
}

/// The names of the constraints of a namespace. Each name has the oids of
/// the tables that have a constraint with the name.
pub(crate) type ConstraintNames = HashMap<String, Vec<i64>>;

/// The names of the constraints of the tables of the namespace `namespace`
/// of the main database, as pg_constraint lists them. A statement that
/// chooses or checks the name of a constraint needs only the names, not the
/// rows of pg_constraint.
pub(crate) fn constraint_names(schema: &Schema, namespace: NamespaceId) -> ConstraintNames {
    let mut names = ConstraintNames::default();
    let Some(classes) = crate::classes::class_catalog(schema) else {
        return names;
    };
    for table in schema.tables(namespace) {
        let Table::BTree(btree) = table.as_ref() else {
            continue;
        };
        let Some(table_class) = classes.get_by_name(namespace, &table.legacy_name()) else {
            continue;
        };
        let table_name = btree.name.as_str();
        // The match has every source of a constraint, so that a new source
        // must say where its name comes from.
        let written = table_constraint_sources(btree).filter_map(|source| match source {
            // A PRIMARY KEY or UNIQUE constraint has the name of its index.
            ConstraintSource::RowidPrimaryKey | ConstraintSource::Unique(_) => None,
            ConstraintSource::ForeignKey(fk) => Some(foreign_key_name(table_name, fk)),
            ConstraintSource::Check(check) => Some(check_name(table_name, check)),
        });
        // The primary key index of a rowid table has no object in the schema.
        let keys = classes
            .indexes_of(table_class.oid)
            .filter(|index| {
                index.engine_name.as_deref().is_none_or(|engine_name| {
                    engine_name.starts_with(PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX)
                })
            })
            .map(|index| index.relname.clone());
        for name in keys.chain(written) {
            names.entry(name).or_default().push(table_class.oid);
        }
    }
    names
}

/// The name of the foreign key `fk` of the table `table_name` in
/// pg_constraint.
fn foreign_key_name(table_name: &str, fk: &ForeignKey) -> String {
    fk.constraint_name
        .clone()
        .unwrap_or_else(|| crate::error::default_fk_constraint_name(table_name, &fk.child_columns))
}

/// The name of the CHECK constraint `check` of the table `table_name` in
/// pg_constraint.
fn check_name(table_name: &str, check: &CheckConstraint) -> String {
    check
        .name
        .clone()
        .unwrap_or_else(|| format!("{table_name}_check"))
}

// ──────────────────────────────────────────────────────────────────────
// pg_attrdef
// ──────────────────────────────────────────────────────────────────────

/// PostgreSQL's text of the column default with the oid `oid`, as
/// `pg_get_expr` prints its `adbin`. None when there is no such default.
pub(crate) fn column_default_text(conn: &Connection, oid: i64) -> Option<String> {
    let schema = conn.current_schema();
    let default = crate::attrdefs::column_defaults(&schema)?.get(oid)?;
    Some(attrdef_entry(&schema, default)?.text(conn))
}

/// A column default or generation expression, with the oid that its
/// pg_attrdef row has.
struct AttrdefEntry {
    oid: i64,
    table_oid: i64,
    column_number: i64,
    default: ast::Expr,
    table: Arc<BTreeTable>,
    declared_type: String,
}

impl AttrdefEntry {
    /// PostgreSQL's text of the expression. A default with a form the
    /// printer does not know is shown as the engine's SQL.
    fn text(&self, conn: &Connection) -> String {
        crate::deparse::default_text(conn, &self.default, &self.table, &self.declared_type)
            .unwrap_or_else(|| render_expr(conn, &self.default))
    }
}

/// The entries of pg_attrdef, in the order of their oids: each stored row
/// with the expression that its column has now.
fn attrdef_entries(conn: &Connection) -> Vec<AttrdefEntry> {
    let schema = conn.current_schema();
    let Some(defaults) = crate::attrdefs::column_defaults(&schema) else {
        return Vec::new();
    };
    defaults
        .iter()
        .filter_map(|default| attrdef_entry(&schema, default))
        .collect()
}

/// The entry of the row `default`. None while the statement that writes
/// the row runs: the row changes before the schema has the new table.
fn attrdef_entry(schema: &Schema, default: crate::attrdefs::ColumnDefault) -> Option<AttrdefEntry> {
    let classes = crate::classes::class_catalog(schema)?;
    let table = crate::attrdefs::default_table(schema, classes, default.table_oid)?;
    let expr = crate::attrdefs::default_expression(&table, default.column_number)?.clone();
    let position = usize::try_from(default.column_number - 1).ok()?;
    let declared_type = table.columns()[position].ty_str.clone();
    Some(AttrdefEntry {
        oid: default.oid,
        table_oid: default.table_oid,
        column_number: default.column_number,
        default: expr,
        table,
        declared_type,
    })
}

/// The sequences the catalogs list, each with its stored oid and its
/// namespace, so a join on them agrees across catalogs.
fn sequence_catalog_entries(schema: &Schema) -> Vec<(i64, NamespaceId, &Sequence)> {
    let mut sequences = Vec::new();
    for namespace in namespaces_sorted(schema) {
        let mut named: Vec<_> = schema
            .sequences_by_name(namespace)
            .iter()
            .filter(|(name, _)| !name.starts_with(AUTOINCREMENT_SEQ_PREFIX))
            .collect();
        named.sort_by_key(|(name, _)| *name);
        sequences.extend(
            named
                .into_iter()
                .map(|(name, sequence)| (namespace, name, sequence.as_ref())),
        );
    }
    sequences
        .into_iter()
        .map(|(namespace, name, sequence)| {
            let oid = stored_relation_oid(schema, namespace, name).unwrap_or(0);
            (oid, namespace, sequence)
        })
        .collect()
}

/// Virtual table implementation for pg_catalog.pg_sequences
/// Reads sequence metadata from Schema.sequences at scan time.
#[derive(Debug)]
struct PgSequencesTable;

impl SnapshotRows for PgSequencesTable {
    const SCHEMA: &'static str = "CREATE TABLE pg_sequences (
            schemaname name,
            sequencename name,
            sequenceowner name,
            data_type TEXT,
            start_value BIGINT,
            min_value BIGINT,
            max_value BIGINT,
            increment_by BIGINT,
            cycle BOOLEAN,
            cache_size BIGINT,
            last_value BIGINT
        ) STRICT";
    const TABLE_OID: Option<i64> = None;
    const ESTIMATED_COST: f64 = 100.0;
    const ESTIMATED_ROWS: u32 = 10;

    fn load_rows(conn: &Connection) -> Result<Vec<Vec<Value>>> {
        let mut rows = Vec::new();
        let schema = conn.current_schema();
        let namespaces = namespaces_sorted(&schema);
        for namespace in namespaces {
            let sequences = schema.sequences_by_name(namespace);
            let mut names: Vec<_> = sequences.keys().cloned().collect();
            names.sort();
            for name in names {
                let Some(seq) = sequences.get(&name) else {
                    continue;
                };
                let seq_name = seq.name.clone();
                let owner_name = relation_owner_name(conn, &schema, namespace, &seq_name);
                let mut row = vec![Value::Null; 11];
                row[SEQUENCES_SCHEMANAME] =
                    Value::build_text(schema_name_of(&schema, namespace).to_string());
                row[SEQUENCES_SEQUENCENAME] = Value::build_text(seq_name);
                row[SEQUENCES_SEQUENCEOWNER] = Value::build_text(owner_name);
                rows.push(row);
            }
        }
        Ok(rows)
    }

    /// The parameters of a sequence come from its row of `pg_sequence`, and its
    /// last value from the sequence itself, as PostgreSQL's view reads them.
    fn row_queries(conn: &Connection, rows: &[Vec<Value>]) -> Vec<RowQuery> {
        let schema = conn.current_schema();
        let mut queries = Vec::new();
        for (position, row) in rows.iter().enumerate() {
            let (Value::Text(schema_name), Value::Text(sequence)) =
                (&row[SEQUENCES_SCHEMANAME], &row[SEQUENCES_SEQUENCENAME])
            else {
                continue;
            };
            let Some(namespace) = conn.qualifier(schema_name.as_str()).map(|q| q.target.id) else {
                continue;
            };
            if let Some(oid) = stored_relation_oid(&schema, namespace, sequence.as_str()) {
                queries.push(RowQuery {
                    row: position,
                    sql: format!(
                        "SELECT format_type(seqtypid, NULL), seqstart, seqmin, seqmax, seqincrement, \
                         seqcycle, seqcache FROM pg_sequence WHERE seqrelid = {oid}"
                    ),
                    fill: |row, cells| {
                        cells[SEQUENCES_DATA_TYPE] = Value::build_text(row.get::<String>(0)?);
                        for (cell, column) in [
                            (SEQUENCES_START_VALUE, 1),
                            (SEQUENCES_MIN_VALUE, 2),
                            (SEQUENCES_MAX_VALUE, 3),
                            (SEQUENCES_INCREMENT_BY, 4),
                            (SEQUENCES_CYCLE, 5),
                            (SEQUENCES_CACHE_SIZE, 6),
                        ] {
                            cells[cell] = Value::from_i64(row.get::<i64>(column)?);
                        }
                        Ok(())
                    },
                });
            }
            let readable = conn.may_read_sequence(
                NamespaceRef {
                    database_id: MAIN_DB_ID,
                    id: namespace,
                },
                sequence.as_str(),
            );
            if readable {
                queries.push(RowQuery {
                    row: position,
                    sql: format!(
                        "SELECT last_value, is_called FROM {}.{}",
                        quote_identifier(schema_name.as_str()),
                        quote_identifier(sequence.as_str())
                    ),
                    fill: |row, cells| {
                        if row.get::<i64>(1)? != 0 {
                            cells[SEQUENCES_LAST_VALUE] = Value::from_i64(row.get::<i64>(0)?);
                        }
                        Ok(())
                    },
                });
            }
        }
        queries
    }
}

const SEQUENCES_SCHEMANAME: usize = 0;
const SEQUENCES_SEQUENCENAME: usize = 1;
const SEQUENCES_SEQUENCEOWNER: usize = 2;
const SEQUENCES_DATA_TYPE: usize = 3;
const SEQUENCES_START_VALUE: usize = 4;
const SEQUENCES_MIN_VALUE: usize = 5;
const SEQUENCES_MAX_VALUE: usize = 6;
const SEQUENCES_INCREMENT_BY: usize = 7;
const SEQUENCES_CYCLE: usize = 8;
const SEQUENCES_CACHE_SIZE: usize = 9;
const SEQUENCES_LAST_VALUE: usize = 10;

pub(crate) fn register_catalog_modules(mut options: OpenOptions) -> OpenOptions {
    options = register_builtin_catalogs(options);
    options = options.native_module(
        "unnest",
        VTabKind::TableValuedFunction,
        crate::unnest::Unnest,
    );
    options = options.native_module(
        "pg_partition_ancestors",
        VTabKind::TableValuedFunction,
        crate::set_returning::PG_PARTITION_ANCESTORS,
    );
    options = options.native_module(
        "pg_json_each",
        VTabKind::TableValuedFunction,
        crate::set_returning::SetReturningFunction {
            schema: "CREATE TABLE pg_json_each (key TEXT, value TEXT, input TEXT HIDDEN)",
            result_columns: 2,
            arguments: 1,
            rows: |args| {
                let mut rows = Vec::new();
                crate::functions::exec_json_each(&args[0], &mut rows)?;
                Ok(rows)
            },
        },
    );
    options = options.native_module(
        "pg_options_to_table",
        VTabKind::TableValuedFunction,
        crate::set_returning::SetReturningFunction {
            schema: "CREATE TABLE pg_options_to_table (option_name TEXT, option_value TEXT, options_array TEXT HIDDEN)",
            result_columns: 2,
            arguments: 1,
            rows: |args| {
                let mut rows = Vec::new();
                crate::options::append_options(&args[0], &mut rows)?;
                Ok(rows)
            },
        },
    );

    options = options.native_module(
        "pg_information_schema_schemata",
        VTabKind::TableValuedFunction,
        SnapshotCatalog::<SchemataTable>::new(),
    );
    options = options.native_module(
        "pg_information_schema_tables",
        VTabKind::TableValuedFunction,
        SnapshotCatalog::<InformationSchemaTablesTable>::new(),
    );
    options = options.native_module(
        "pg_information_schema_columns",
        VTabKind::TableValuedFunction,
        SnapshotCatalog::<InformationSchemaColumnsTable>::new(),
    );
    options = options.native_module(
        "pg_information_schema_column_privileges",
        VTabKind::TableValuedFunction,
        SnapshotCatalog::<InformationSchemaColumnPrivilegesTable>::new(),
    );
    options = options.native_module(
        "pg_get_tabledef",
        VTabKind::TableValuedFunction,
        CatalogModule {
            schema: PgGetTableDefTable::schema,
            create: PgGetTableDefTable::new,
        },
    );

    options = options.native_module(
        "pg_input_error_info",
        VTabKind::TableValuedFunction,
        CatalogModule {
            schema: PgInputErrorInfoTable::schema,
            create: PgInputErrorInfoTable::new,
        },
    );

    options = options.native_module(
        "pg_extension",
        VTabKind::TableValuedFunction,
        EmptyPgCatalogTable {
            create_sql: "CREATE TABLE pg_extension (
                oid INTEGER, extname name, extowner INTEGER, extnamespace INTEGER,
                extrelocatable BOOLEAN, extversion TEXT, extconfig INTEGER[], extcondition TEXT[],
                tableoid INTEGER HIDDEN
            ) STRICT"
                .to_string(),
        },
    );

    options = options.native_module(
        "pg_trigger",
        VTabKind::TableValuedFunction,
        EmptyPgCatalogTable { create_sql: "CREATE TABLE pg_trigger (oid INTEGER, tgrelid INTEGER, tgname name, tgfoid INTEGER, tgtype INTEGER, tgenabled \"char\", tgisinternal INTEGER, tgconstrrelid INTEGER, tgconstrindid INTEGER, tgconstraint INTEGER, tgdeferrable INTEGER, tginitdeferred INTEGER, tgnargs INTEGER, tgattr INT2VECTOR, tgargs TEXT, tgqual TEXT, tgoldtable name, tgnewtable name, tgparentid INTEGER, tableoid INTEGER HIDDEN) STRICT".to_string() },
    );
    options = options.native_module(
        "pg_statistic_ext",
        VTabKind::TableValuedFunction,
        EmptyPgCatalogTable { create_sql: "CREATE TABLE pg_statistic_ext (oid INTEGER, stxrelid INTEGER, stxname name, stxnamespace INTEGER, stxowner INTEGER, stxstattarget INTEGER, stxkeys TEXT, stxkind TEXT, stxexprs TEXT, tableoid INTEGER HIDDEN) STRICT".to_string() },
    );
    options = options.native_module(
        "pg_inherits",
        VTabKind::TableValuedFunction,
        EmptyPgCatalogTable { create_sql: "CREATE TABLE pg_inherits (inhrelid INTEGER, inhparent INTEGER, inhseqno INTEGER, inhdetachpending INTEGER)".to_string() },
    );

    options = options.native_module(
        "pg_foreign_table",
        VTabKind::TableValuedFunction,
        EmptyPgCatalogTable {
            create_sql:
                "CREATE TABLE pg_foreign_table (ftrelid INTEGER, ftserver INTEGER, ftoptions TEXT)"
                    .to_string(),
        },
    );
    options = options.native_module(
        "pg_partitioned_table",
        VTabKind::TableValuedFunction,
        EmptyPgCatalogTable { create_sql: "CREATE TABLE pg_partitioned_table (partrelid INTEGER, partstrat \"char\", partnatts INTEGER, partdefid INTEGER, partattrs TEXT, partclass TEXT, partcollation TEXT, partexprs TEXT)".to_string() },
    );
    options = options.native_module(
        "pg_collation",
        VTabKind::TableValuedFunction,
        EmptyPgCatalogTable {
            create_sql: "CREATE TABLE pg_collation (
                oid INTEGER, collname name, collnamespace INTEGER, collowner INTEGER,
                collprovider \"char\", collisdeterministic INTEGER, collencoding INTEGER,
                collcollate TEXT, collctype TEXT, colliculocale TEXT, collicurules TEXT,
                collversion TEXT, tableoid INTEGER HIDDEN
            ) STRICT"
                .to_string(),
        },
    );
    options = crate::catalog_table::register_catalog_tables(options);
    options = options.native_module(
        "pg_seclabels",
        VTabKind::TableValuedFunction,
        EmptyPgCatalogTable {
            create_sql: "CREATE TABLE pg_seclabels (
                objoid INTEGER, classoid INTEGER, objsubid INTEGER, objtype TEXT,
                objnamespace INTEGER, objname TEXT, provider TEXT, label TEXT
            )"
            .to_string(),
        },
    );
    options = options.native_module(
        "pg_publication",
        VTabKind::TableValuedFunction,
        EmptyPgCatalogTable { create_sql: "CREATE TABLE pg_publication (oid INTEGER, pubname name, pubowner INTEGER, puballtables INTEGER, pubinsert INTEGER, pubupdate INTEGER, pubdelete INTEGER, pubtruncate INTEGER, pubviaroot INTEGER, tableoid INTEGER HIDDEN) STRICT".to_string() },
    );
    options = options.native_module(
        "pg_publication_namespace",
        VTabKind::TableValuedFunction,
        EmptyPgCatalogTable { create_sql: "CREATE TABLE pg_publication_namespace (oid INTEGER, pnpubid INTEGER, pnnspid INTEGER, tableoid INTEGER HIDDEN)".to_string() },
    );
    options = options.native_module(
        "pg_publication_rel",
        VTabKind::TableValuedFunction,
        EmptyPgCatalogTable { create_sql: "CREATE TABLE pg_publication_rel (oid INTEGER, prpubid INTEGER, prrelid INTEGER, prqual TEXT, prattrs TEXT, tableoid INTEGER HIDDEN)".to_string() },
    );

    options = options.native_module(
        "pg_tablespace",
        VTabKind::TableValuedFunction,
        EmptyPgCatalogTable {
            create_sql: "CREATE TABLE pg_tablespace (
                oid INTEGER, spcname name, spcowner INTEGER, spcacl TEXT[], spcoptions TEXT[],
                tableoid INTEGER HIDDEN
            ) STRICT"
                .to_string(),
        },
    );

    options = options.native_module(
        "pg_transform",
        VTabKind::TableValuedFunction,
        EmptyPgCatalogTable {
            create_sql: "CREATE TABLE pg_transform (
                oid INTEGER, trftype INTEGER, trflang INTEGER, trffromsql INTEGER,
                trftosql INTEGER, tableoid INTEGER HIDDEN
            )"
            .to_string(),
        },
    );

    for (name, create_sql) in [
        (
            "pg_opclass",
            "CREATE TABLE pg_opclass (
            oid INTEGER, opcmethod INTEGER, opcname name, opcnamespace INTEGER,
            opcowner INTEGER, opcfamily INTEGER, opcintype INTEGER, opcdefault BOOLEAN,
            opckeytype INTEGER, tableoid INTEGER HIDDEN
        ) STRICT",
        ),
        (
            "pg_opfamily",
            "CREATE TABLE pg_opfamily (
            oid INTEGER, opfmethod INTEGER, opfname name, opfnamespace INTEGER,
            opfowner INTEGER, tableoid INTEGER HIDDEN
        ) STRICT",
        ),
        (
            "pg_ts_parser",
            "CREATE TABLE pg_ts_parser (
            oid INTEGER, prsname name, prsnamespace INTEGER, prsstart INTEGER,
            prstoken INTEGER, prsend INTEGER, prsheadline INTEGER, prslextype INTEGER,
            tableoid INTEGER HIDDEN
        ) STRICT",
        ),
        (
            "pg_ts_template",
            "CREATE TABLE pg_ts_template (
            oid INTEGER, tmplname name, tmplnamespace INTEGER, tmplinit INTEGER,
            tmpllexize INTEGER, tableoid INTEGER HIDDEN
        ) STRICT",
        ),
        (
            "pg_ts_dict",
            "CREATE TABLE pg_ts_dict (
            oid INTEGER, dictname name, dictnamespace INTEGER, dictowner INTEGER,
            dicttemplate INTEGER, dictinitoption TEXT, tableoid INTEGER HIDDEN
        ) STRICT",
        ),
        (
            "pg_ts_config",
            "CREATE TABLE pg_ts_config (
            oid INTEGER, cfgname name, cfgnamespace INTEGER, cfgowner INTEGER,
            cfgparser INTEGER, tableoid INTEGER HIDDEN
        ) STRICT",
        ),
        (
            "pg_foreign_data_wrapper",
            "CREATE TABLE pg_foreign_data_wrapper (
            oid INTEGER, fdwname name, fdwowner INTEGER, fdwhandler INTEGER,
            fdwvalidator INTEGER, fdwacl TEXT[], fdwoptions TEXT[], tableoid INTEGER HIDDEN
        ) STRICT",
        ),
        (
            "pg_foreign_server",
            "CREATE TABLE pg_foreign_server (
            oid INTEGER, srvname name, srvowner INTEGER, srvfdw INTEGER, srvtype TEXT,
            srvversion TEXT, srvacl TEXT[], srvoptions TEXT[], tableoid INTEGER HIDDEN
        ) STRICT",
        ),
        (
            "pg_default_acl",
            "CREATE TABLE pg_default_acl (
            oid INTEGER, defaclrole INTEGER, defaclnamespace INTEGER, defaclobjtype \"char\",
            defaclacl TEXT[], tableoid INTEGER HIDDEN
        )",
        ),
        (
            "pg_conversion",
            "CREATE TABLE pg_conversion (
            oid INTEGER, conname name, connamespace INTEGER, conowner INTEGER,
            conforencoding INTEGER, contoencoding INTEGER, conproc INTEGER,
            condefault BOOLEAN, tableoid INTEGER HIDDEN
        ) STRICT",
        ),
        (
            "pg_range",
            "CREATE TABLE pg_range (
            rngtypid INTEGER, rngsubtype INTEGER, rngmultitypid INTEGER,
            rngcollation INTEGER, rngsubopc INTEGER, rngcanonical INTEGER,
            rngsubdiff INTEGER, tableoid INTEGER HIDDEN
        )",
        ),
        (
            "pg_event_trigger",
            "CREATE TABLE pg_event_trigger (
            oid INTEGER, evtname name, evtevent name, evtowner INTEGER, evtfoid INTEGER,
            evtenabled \"char\", evttags TEXT[], tableoid INTEGER HIDDEN
        ) STRICT",
        ),
        (
            "pg_subscription",
            "CREATE TABLE pg_subscription (
            oid INTEGER, subdbid INTEGER, subskiplsn TEXT, subname name, subowner INTEGER,
            subenabled BOOLEAN, subbinary BOOLEAN, substream \"char\", subtwophasestate \"char\",
            subdisableonerr BOOLEAN, subpasswordrequired BOOLEAN, subrunasowner BOOLEAN,
            subconninfo TEXT, subslotname name, subsynccommit TEXT, subpublications TEXT[],
            suborigin TEXT, tableoid INTEGER HIDDEN
        ) STRICT",
        ),
        (
            "pg_largeobject_metadata",
            "CREATE TABLE pg_largeobject_metadata (
            oid INTEGER, lomowner INTEGER, lomacl TEXT[], tableoid INTEGER HIDDEN
        )",
        ),
        (
            "pg_amop",
            "CREATE TABLE pg_amop (
            oid INTEGER, amopfamily INTEGER, amoplefttype INTEGER, amoprighttype INTEGER,
            amopstrategy INTEGER, amoppurpose \"char\", amopopr INTEGER, amopmethod INTEGER,
            amopsortfamily INTEGER, tableoid INTEGER HIDDEN
        )",
        ),
        (
            "pg_amproc",
            "CREATE TABLE pg_amproc (
            oid INTEGER, amprocfamily INTEGER, amproclefttype INTEGER, amprocrighttype INTEGER,
            amprocnum INTEGER, amproc INTEGER, tableoid INTEGER HIDDEN
        )",
        ),
    ] {
        options = options.native_module(
            name,
            VTabKind::TableValuedFunction,
            EmptyPgCatalogTable {
                create_sql: create_sql.to_owned(),
            },
        );
    }
    options
}

#[derive(Debug)]
struct PgLanguageTable;

impl SnapshotRows for PgLanguageTable {
    const SCHEMA: &'static str = "CREATE TABLE pg_language (
        oid INTEGER, lanname name, lanowner INTEGER, lanispl BOOLEAN,
        lanpltrusted BOOLEAN, lanplcallfoid INTEGER, laninline INTEGER,
        lanvalidator INTEGER, lanacl TEXT[], tableoid INTEGER HIDDEN
    ) STRICT";
    const TABLE_OID: Option<i64> = Some(Self::CATALOG_OID);
    const ESTIMATED_COST: f64 = 1.0;
    const ESTIMATED_ROWS: u32 = 3;

    fn load_rows(_conn: &Connection) -> Result<Vec<Vec<Value>>> {
        // The languages and whether each is trusted, as in pg_language.dat.
        // CREATE FUNCTION makes functions in `sql`.
        Ok([
            (12, "internal", false),
            (13, "c", false),
            (SQL_LANGUAGE_OID, "sql", true),
        ]
        .into_iter()
        .map(|(oid, name, trusted)| {
            vec![
                Value::from_i64(oid),
                Value::build_text(name),
                Value::from_i64(10),
                Value::from_i64(0),
                Value::from_i64(trusted as i64),
                Value::from_i64(0),
                Value::from_i64(0),
                Value::from_i64(0),
                Value::Null,
            ]
        })
        .collect())
    }
}

#[derive(Debug)]
struct PgOperatorTable;

impl SnapshotRows for PgOperatorTable {
    const SCHEMA: &'static str = "CREATE TABLE pg_operator (
        oid INTEGER, oprname name, oprnamespace INTEGER, oprowner INTEGER,
        oprkind \"char\", oprcanmerge BOOLEAN, oprcanhash BOOLEAN, oprleft INTEGER,
        oprright INTEGER, oprresult INTEGER, oprcom INTEGER, oprnegate INTEGER,
        oprcode INTEGER, oprrest INTEGER, oprjoin INTEGER, tableoid INTEGER HIDDEN
    ) STRICT";
    const TABLE_OID: Option<i64> = Some(Self::CATALOG_OID);
    const ESTIMATED_COST: f64 = 10.0;
    const ESTIMATED_ROWS: u32 = 200;

    fn load_rows(_conn: &Connection) -> Result<Vec<Vec<Value>>> {
        // FIXME(pg-catalog): pg_operator has 216 of PostgreSQL 18's 799 rows. The rest need types the frontend does not have yet (interval, time, bytea, json, jsonb, inet, arrays) and operators it does not parse (`^`, `@`, `~~`, `#`).
        // FIXME(pg-catalog): oprcode, oprrest and oprjoin are 0, because pg_proc does not list PostgreSQL's functions under PostgreSQL's oids. The oids of the pg_proc rows replace this.
        const NO_FUNCTION: i64 = 0;
        Ok(crate::operators::OPERATORS
            .iter()
            .map(|operator| {
                let kind = if operator.left == 0 { "l" } else { "b" };
                vec![
                    Value::from_i64(operator.oid),
                    Value::build_text(operator.name),
                    Value::from_i64(11),
                    Value::from_i64(SUPERUSER_OID),
                    Value::build_text(kind),
                    Value::from_i64(i64::from(operator.can_merge)),
                    Value::from_i64(i64::from(operator.can_hash)),
                    Value::from_i64(operator.left),
                    Value::from_i64(operator.right),
                    Value::from_i64(operator.result),
                    Value::from_i64(operator.commutator),
                    Value::from_i64(operator.negator),
                    Value::from_i64(NO_FUNCTION),
                    Value::from_i64(NO_FUNCTION),
                    Value::from_i64(NO_FUNCTION),
                ]
            })
            .collect())
    }
}

#[derive(Debug)]
struct PgCastTable;

impl SnapshotRows for PgCastTable {
    const SCHEMA: &'static str = "CREATE TABLE pg_cast (
        oid INTEGER, castsource INTEGER, casttarget INTEGER, castfunc INTEGER,
        castcontext \"char\", castmethod \"char\", tableoid INTEGER HIDDEN
    )";
    const TABLE_OID: Option<i64> = Some(Self::CATALOG_OID);
    const ESTIMATED_COST: f64 = 1.0;
    const ESTIMATED_ROWS: u32 = 50;

    fn load_rows(_conn: &Connection) -> Result<Vec<Vec<Value>>> {
        Ok(crate::casts::cast_rows()
            .enumerate()
            .map(|(index, row)| {
                vec![
                    Value::from_i64(crate::casts::FIRST_CAST_OID + index as i64),
                    Value::from_i64(row.source.oid()),
                    Value::from_i64(row.target.oid()),
                    Value::from_i64(row.function),
                    Value::build_text(row.context),
                    Value::build_text(row.method),
                ]
            })
            .collect())
    }
}

#[derive(Debug)]
struct PgSettingsTable;

impl SnapshotRows for PgSettingsTable {
    const SCHEMA: &'static str = "CREATE TABLE pg_settings (
        name TEXT,
        setting TEXT,
        unit TEXT,
        category TEXT,
        short_desc TEXT,
        extra_desc TEXT,
        context TEXT,
        vartype TEXT,
        source TEXT,
        min_val TEXT,
        max_val TEXT,
        enumvals TEXT[],
        boot_val TEXT,
        reset_val TEXT,
        sourcefile TEXT,
        sourceline INTEGER,
        pending_restart BOOLEAN
    )";
    const TABLE_OID: Option<i64> = None;
    const ESTIMATED_COST: f64 = 1.0;
    const ESTIMATED_ROWS: u32 = 1;

    fn load_rows(conn: &Connection) -> Result<Vec<Vec<Value>>> {
        use crate::session::{search_path_setting, DEFAULT_SEARCH_PATH};

        let setting = search_path_setting(conn);
        let source = if setting.is_some() {
            "session"
        } else {
            "default"
        };
        Ok(vec![vec![
            Value::build_text("search_path"),
            Value::build_text(setting.unwrap_or_else(|| DEFAULT_SEARCH_PATH.to_owned())),
            Value::Null,
            Value::build_text("Client Connection Defaults / Statement Behavior"),
            Value::build_text(
                "Sets the schema search order for names that are not schema-qualified.",
            ),
            Value::Null,
            Value::build_text("user"),
            Value::build_text("string"),
            Value::build_text(source),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::build_text(DEFAULT_SEARCH_PATH),
            Value::build_text(DEFAULT_SEARCH_PATH),
            Value::Null,
            Value::Null,
            Value::from_i64(0),
        ]])
    }
}

#[derive(Clone, Copy, PartialEq, Eq, strum::IntoStaticStr)]
enum DependencyKind {
    #[strum(serialize = "n")]
    Normal,
    #[strum(serialize = "a")]
    Auto,
    #[strum(serialize = "i")]
    Internal,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct ObjectAddress {
    catalog_oid: i64,
    object_oid: i64,
    column_number: i64,
}

struct RelationRow {
    oid: i64,
    namespace_oid: i64,
    access_method_oid: i64,
    kind: RelationKind,
}

struct ConstraintRow<'a> {
    oid: i64,
    kind: ConstraintKind,
    table_oid: i64,
    index_oid: i64,
    referenced_table_oid: i64,
    column_numbers: Option<&'a str>,
    referenced_column_numbers: Option<&'a str>,
}

struct IndexRow {
    oid: i64,
    table_oid: i64,
    /// `indkey`: the number of each key column, and 0 for an expression.
    column_numbers: Vec<i64>,
}

#[derive(Debug)]
struct PgDependTable;

impl SnapshotRows for PgDependTable {
    const SCHEMA: &'static str = "CREATE TABLE pg_depend (
        classid INTEGER, objid INTEGER, objsubid INTEGER,
        refclassid INTEGER, refobjid INTEGER, refobjsubid INTEGER, deptype \"char\",
        tableoid INTEGER HIDDEN
    )";
    /// Fixed PostgreSQL OID of pg_depend, which records dependencies between objects.
    /// Must match PostgreSQL for tableoid and pg_depend references used by pg_dump.
    const TABLE_OID: Option<i64> = Some(Self::CATALOG_OID);
    const ESTIMATED_COST: f64 = 1000.0;
    const ESTIMATED_ROWS: u32 = 100;

    fn load_rows(conn: &Connection) -> Result<Vec<Vec<Value>>> {
        let mut rows = Vec::new();
        let constraint_rows = PgConstraintTable::rows(conn);
        let constraints = constraint_rows
            .iter()
            .map(Vec::as_slice)
            .map(ConstraintRow::from_row);
        let index_rows = catalog_indexes(&conn.current_schema());
        let indexes = index_rows.iter().map(IndexRow::of);
        let relation_rows = PgClassTable::rows(conn);
        let relations = relation_rows
            .iter()
            .map(Vec::as_slice)
            .map(RelationRow::from_row);

        // Report each table's normal dependencies on its schema and access method.
        for relation in relations.clone() {
            if !matches!(relation.kind, RelationKind::Table) {
                continue;
            }
            rows.push(dependency_row(
                ObjectAddress::whole::<PgClassTable>(relation.oid),
                ObjectAddress {
                    catalog_oid: PG_NAMESPACE_OID,
                    object_oid: relation.namespace_oid,
                    column_number: WHOLE_OBJECT_COLUMN_NUMBER,
                },
                DependencyKind::Normal,
            ));
            if relation.access_method_oid != PG_INVALID_OID {
                rows.push(dependency_row(
                    ObjectAddress::whole::<PgClassTable>(relation.oid),
                    ObjectAddress::whole::<PgAmTable>(relation.access_method_oid),
                    DependencyKind::Normal,
                ));
            }
        }

        // Match indexes to their owning PK/UNIQUE constraints for internal dependencies.
        // Other indexes have automatic dependencies on their indexed columns.
        for index in indexes.clone() {
            let columns = object_column_numbers(index.column_numbers.clone());
            let constraint = constraints.clone().find(|constraint| {
                matches!(
                    constraint.kind,
                    ConstraintKind::PrimaryKey | ConstraintKind::Unique
                ) && constraint.index_oid == index.oid
            });
            if let Some(constraint) = constraint {
                rows.push(dependency_row(
                    ObjectAddress::whole::<PgClassTable>(index.oid),
                    ObjectAddress::whole::<PgConstraintTable>(constraint.oid),
                    DependencyKind::Internal,
                ));
            } else {
                // Emit one automatic dependency row per indexed column.
                for column_number in columns {
                    rows.push(dependency_row(
                        ObjectAddress::whole::<PgClassTable>(index.oid),
                        ObjectAddress::column(index.table_oid, column_number),
                        DependencyKind::Auto,
                    ));
                }
            }
        }

        // Report constraints' dependencies on local columns and foreign-key references.
        for constraint in constraints {
            // Use automatic dependencies for local columns, or the whole table if none are listed.
            for column_number in catalog_column_numbers(constraint.column_numbers) {
                rows.push(dependency_row(
                    ObjectAddress::whole::<PgConstraintTable>(constraint.oid),
                    ObjectAddress::column(constraint.table_oid, column_number),
                    DependencyKind::Auto,
                ));
            }
            if constraint.referenced_table_oid != PG_INVALID_OID {
                // Foreign keys have normal dependencies on their referenced columns.
                for column_number in catalog_column_numbers(constraint.referenced_column_numbers) {
                    rows.push(dependency_row(
                        ObjectAddress::whole::<PgConstraintTable>(constraint.oid),
                        ObjectAddress::column(constraint.referenced_table_oid, column_number),
                        DependencyKind::Normal,
                    ));
                }
                // A foreign key has a normal dependency on the index of its
                // referenced key, which pg_constraint gives in conindid.
                if constraint.index_oid != PG_INVALID_OID {
                    rows.push(dependency_row(
                        ObjectAddress::whole::<PgConstraintTable>(constraint.oid),
                        ObjectAddress::whole::<PgClassTable>(constraint.index_oid),
                        DependencyKind::Normal,
                    ));
                }
            }
        }

        for default in attrdef_entries(conn) {
            // Default expressions automatically depend on the column that owns them.
            rows.push(dependency_row(
                ObjectAddress::column_default(default.oid),
                ObjectAddress::column(default.table_oid, default.column_number),
                DependencyKind::Auto,
            ));
            for relation_oid in crate::deparse::relations_referenced(conn, &default.default) {
                rows.push(dependency_row(
                    ObjectAddress::column_default(default.oid),
                    ObjectAddress::whole::<PgClassTable>(relation_oid),
                    DependencyKind::Normal,
                ));
            }
        }

        // A sequence owned by a column depends on it: internally for identity columns, automatically otherwise.
        let schema = conn.current_schema();
        rows.extend(
            view_rule_dependencies(&schema)
                .into_iter()
                .map(|dependency| {
                    dependency_row(dependency.dependent, dependency.referenced, dependency.kind)
                }),
        );
        for (namespace, table_name, table, table_oid) in user_tables_with_oids(&schema) {
            for (index, column) in table.columns().iter().enumerate() {
                for sequence_name in crate::classes::owned_sequences(
                    &schema,
                    namespace,
                    &table_name,
                    Some(column.name.as_str()),
                ) {
                    let Some(sequence_oid) =
                        stored_relation_oid(&schema, namespace, &sequence_name)
                    else {
                        continue;
                    };
                    rows.push(dependency_row(
                        ObjectAddress::whole::<PgClassTable>(sequence_oid),
                        ObjectAddress::column(table_oid, index as i64 + 1),
                        if column.identity.is_some() {
                            DependencyKind::Internal
                        } else {
                            DependencyKind::Auto
                        },
                    ));
                }
            }
        }
        Ok(rows)
    }
}

/// One row of pg_depend: `dependent` depends on `referenced`.
struct Dependency {
    dependent: ObjectAddress,
    referenced: ObjectAddress,
    kind: DependencyKind,
}

/// The pg_depend rows of the views' `_RETURN` rules: each rule is part of
/// its view, and depends on every table and view that the view reads.
fn view_rule_dependencies(schema: &Schema) -> Vec<Dependency> {
    let mut dependencies = Vec::new();
    for rule in view_rules(schema) {
        let rule_address = ObjectAddress::rule(rule.oid);
        dependencies.push(Dependency {
            dependent: rule_address,
            referenced: ObjectAddress::whole::<PgClassTable>(rule.view_oid),
            kind: DependencyKind::Internal,
        });
        let mut read_oids: Vec<i64> = schema
            .referenced_tables_of(rule.namespace, &rule.view.select_stmt)
            .iter()
            .filter_map(|(namespace, name)| stored_relation_oid(schema, *namespace, name))
            .collect();
        read_oids.sort_unstable();
        read_oids.dedup();
        for read_oid in read_oids {
            dependencies.push(Dependency {
                dependent: rule_address,
                referenced: ObjectAddress::whole::<PgClassTable>(read_oid),
                kind: DependencyKind::Normal,
            });
        }
    }
    dependencies
}

/// The views that depend on the table or view `name` of `namespace` in
/// pg_depend, directly or through other views, each before the relations it
/// reads, and then the foreign keys of other tables that reference it.
pub(crate) fn relation_dependents(
    schema: &Schema,
    namespace: NamespaceId,
    name: &str,
) -> Vec<Dependent> {
    fn visit(
        relation_oid: i64,
        dependencies: &[Dependency],
        classes: &crate::classes::ClassCatalog,
        seen: &mut HashSet<i64>,
        dependents: &mut Vec<Dependent>,
    ) {
        let Some(relation) = classes.get_by_oid(relation_oid) else {
            return;
        };
        let rules_that_read = dependencies.iter().filter(|dependency| {
            dependency.kind == DependencyKind::Normal
                && dependency.referenced == ObjectAddress::whole::<PgClassTable>(relation_oid)
                && dependency.dependent.catalog_oid == PG_REWRITE_OID
        });
        let mut view_oids: Vec<i64> = rules_that_read
            .filter_map(|read| {
                dependencies.iter().find(|dependency| {
                    dependency.kind == DependencyKind::Internal
                        && dependency.dependent == read.dependent
                })
            })
            .map(|rule_of_view| rule_of_view.referenced.object_oid)
            .collect();
        view_oids.sort_unstable();
        for view_oid in view_oids {
            let Some(view) = classes.get_by_oid(view_oid) else {
                continue;
            };
            if !seen.insert(view_oid) {
                continue;
            }
            visit(view_oid, dependencies, classes, seen, dependents);
            dependents.push(Dependent {
                object: DependentObject::View {
                    namespace: view.relnamespace,
                    name: view.relname.clone(),
                },
                depends_on: (relation.relnamespace, relation.relname.clone()),
            });
        }
    }

    let Some(classes) = crate::classes::class_catalog(schema) else {
        return Vec::new();
    };
    let Some(relation) = classes.get_by_name(namespace, name) else {
        return Vec::new();
    };
    let mut seen = HashSet::default();
    seen.insert(relation.oid);
    let mut dependents = Vec::new();
    visit(
        relation.oid,
        &view_rule_dependencies(schema),
        classes,
        &mut seen,
        &mut dependents,
    );
    // A foreign key depends on the relation alone, and a key of a table on
    // itself does not stop a DROP of the table. The keys come last, the
    // latest table first, so that DROP, which reports the list from its end,
    // names them in the order of their tables.
    dependents.extend(
        foreign_keys_referencing(schema, namespace, name)
            .into_iter()
            .filter(|key| !(key.child_namespace == namespace && key.child.name.is(name)))
            .rev()
            .map(|key| Dependent {
                object: DependentObject::ForeignKey {
                    namespace: key.child_namespace,
                    table: key.child.name.as_str().to_string(),
                    constraint: key.constraint_name(schema),
                },
                depends_on: (relation.relnamespace, relation.relname.clone()),
            }),
    );

    dependents
}

/// A foreign key that references a table, with the table that declares it.
struct ReferencingKey<'a> {
    child_namespace: NamespaceId,
    child: &'a Arc<BTreeTable>,
    fk: &'a Arc<ForeignKey>,
}

impl ReferencingKey<'_> {
    /// The name of the key as PostgreSQL shows it.
    fn constraint_name(&self, schema: &Schema) -> String {
        self.fk.constraint_name.clone().unwrap_or_else(|| {
            crate::error::default_fk_constraint_name(
                &declared_relation_name(schema, self.child_namespace, self.child.name.as_str()),
                &self.fk.child_columns,
            )
        })
    }
}

/// The foreign keys that reference table `table` of `namespace`, also those
/// of the table on itself, in the order of their tables in pg_class and then
/// of the keys in each table.
// FIXME(pg-depend): This finds the keys by reading every table. The
// pg_depend rows of `table` replace this scan.
fn foreign_keys_referencing<'a>(
    schema: &'a Schema,
    namespace: NamespaceId,
    table: &str,
) -> Vec<ReferencingKey<'a>> {
    let mut keys = Vec::new();

    for child_namespace in schema.namespace_ids() {
        for child in schema.tables(child_namespace) {
            let Table::BTree(btree) = child.as_ref() else {
                continue;
            };

            keys.extend(
                btree
                    .foreign_keys
                    .iter()
                    .filter(|fk| fk.parent_namespace == namespace && fk.parent_table.is(table))
                    .map(|fk| ReferencingKey {
                        child_namespace,
                        child: btree,
                        fk,
                    }),
            );
        }
    }

    // FIXME(pg-constraint): PostgreSQL reports the keys in the order in which
    // it made them (the oids of their pg_constraint rows). That order is
    // different for a key that ALTER TABLE ADD CONSTRAINT adds to an older
    // table, and for a REFERENCES column constraint that comes after a
    // FOREIGN KEY table constraint, because Turso numbers the column
    // constraints first. A pg_constraint oid stored with each key would
    // replace this sort.
    keys.sort_by_cached_key(|key| {
        let child = key.child;

        (
            stored_relation_oid(schema, key.child_namespace, child.name.as_str()),
            key.child_namespace,
            child.name.as_str(),
            key.fk.decl_order,
        )
    });

    keys
}

/// Fixed PostgreSQL OID of pg_rewrite, which has the rewrite rules of views.
const PG_REWRITE_OID: i64 = 2618;

#[derive(Debug)]
struct PgRewriteTable;

impl SnapshotRows for PgRewriteTable {
    const SCHEMA: &'static str = "CREATE TABLE pg_rewrite (oid INTEGER, rulename name, ev_class INTEGER, ev_type \"char\", ev_enabled \"char\", is_instead BOOLEAN, ev_qual TEXT, ev_action TEXT, tableoid INTEGER HIDDEN) STRICT";
    const TABLE_OID: Option<i64> = Some(Self::CATALOG_OID);
    const ESTIMATED_COST: f64 = 100.0;
    const ESTIMATED_ROWS: u32 = 10;

    fn load_rows(conn: &Connection) -> Result<Vec<Vec<Value>>> {
        // FIXME(pg-rewrite): PostgreSQL's _RETURN is an enabled INSTEAD
        // SELECT rule with no qualification (<>). The action is SQL here;
        // a PostgreSQL query-tree representation would replace it.
        Ok(view_rules(&conn.current_schema())
            .into_iter()
            .map(|rule| {
                vec![
                    Value::from_i64(rule.oid),
                    Value::build_text("_RETURN"),
                    Value::from_i64(rule.view_oid),
                    Value::build_text("1"),
                    Value::build_text("O"),
                    Value::from_i64(1),
                    Value::build_text("<>"),
                    Value::build_text(rule.view.select_stmt.to_string()),
                ]
            })
            .collect())
    }
}

/// The `_RETURN` rule of a view, also described by pg_depend.
struct ViewRule<'a> {
    oid: i64,
    view_oid: i64,
    namespace: NamespaceId,
    view: &'a turso_core::schema::View,
}

/// The rules of the views that have a class row, ordered by oid.
fn view_rules(schema: &Schema) -> Vec<ViewRule<'_>> {
    let mut rules: Vec<ViewRule> = schema
        .namespace_ids()
        .flat_map(|namespace| {
            schema.views(namespace).filter_map(move |(name, view)| {
                let view_oid = stored_relation_oid(schema, namespace, name)?;
                Some(ViewRule {
                    oid: view_oid + VIEW_RULE_OID_OFFSET,
                    view_oid,
                    namespace,
                    view,
                })
            })
        })
        .collect();
    rules.sort_by_key(|rule| rule.oid);
    rules
}

/// What is added to the oid of a view to make the oid of its `_RETURN` rule.
/// The oids of relations stay below `CONSTRAINT_OID_START`.
const VIEW_RULE_OID_OFFSET: i64 = 3 << 30;

fn catalog_column_numbers(text: Option<&str>) -> Vec<i64> {
    match text {
        None => vec![WHOLE_OBJECT_COLUMN_NUMBER],
        Some(text) => object_column_numbers(
            text.split_ascii_whitespace()
                .map(|column| column.parse().expect("catalog column numbers are integers"))
                .collect(),
        ),
    }
}

/// The column numbers that the dependencies of an object name: each number
/// of `columns` once, in order, or the whole object when there is none.
fn object_column_numbers(mut columns: Vec<i64>) -> Vec<i64> {
    if columns.is_empty() {
        columns.push(WHOLE_OBJECT_COLUMN_NUMBER);
    }
    columns.sort_unstable();
    columns.dedup();
    columns
}

fn dependency_row(
    dependent: ObjectAddress,
    referenced: ObjectAddress,
    kind: DependencyKind,
) -> Vec<Value> {
    let kind: &'static str = kind.into();
    vec![
        Value::from_i64(dependent.catalog_oid),
        Value::from_i64(dependent.object_oid),
        Value::from_i64(dependent.column_number),
        Value::from_i64(referenced.catalog_oid),
        Value::from_i64(referenced.object_oid),
        Value::from_i64(referenced.column_number),
        Value::build_text(kind),
    ]
}

impl ObjectAddress {
    const fn whole<T: SnapshotRows>(object_oid: i64) -> Self {
        Self {
            catalog_oid: T::TABLE_OID.expect("dependency catalogs have OIDs"),
            object_oid,
            column_number: WHOLE_OBJECT_COLUMN_NUMBER,
        }
    }

    const fn rule(rule_oid: i64) -> Self {
        Self {
            catalog_oid: PG_REWRITE_OID,
            object_oid: rule_oid,
            column_number: WHOLE_OBJECT_COLUMN_NUMBER,
        }
    }

    /// The default with the oid `default_oid`, a row of pg_attrdef.
    const fn column_default(default_oid: i64) -> Self {
        Self {
            catalog_oid: PgAttrdef::OID as i64,
            object_oid: default_oid,
            column_number: WHOLE_OBJECT_COLUMN_NUMBER,
        }
    }

    const fn column(table_oid: i64, column_number: i64) -> Self {
        Self {
            column_number,
            ..Self::whole::<PgClassTable>(table_oid)
        }
    }
}

impl RelationRow {
    // Zero-based positions in PgClassTable's SQL column order.
    const OID_COLUMN: usize = 0;
    const NAMESPACE_OID_COLUMN: usize = 2;
    const ACCESS_METHOD_OID_COLUMN: usize = 6;
    const KIND_COLUMN: usize = 17;

    fn from_row(row: &[Value]) -> Self {
        Self {
            oid: row[Self::OID_COLUMN]
                .as_int()
                .expect("catalog OIDs are integers"),
            namespace_oid: row[Self::NAMESPACE_OID_COLUMN]
                .as_int()
                .expect("catalog OIDs are integers"),
            access_method_oid: row[Self::ACCESS_METHOD_OID_COLUMN]
                .as_int()
                .expect("catalog OIDs are integers"),
            kind: crate::classes::relation_kind_of_letter(
                row[Self::KIND_COLUMN]
                    .to_text()
                    .expect("catalog relation kinds are text"),
            )
            .expect("catalog relation kinds are valid"),
        }
    }
}

impl<'a> ConstraintRow<'a> {
    // Zero-based positions in PgConstraintTable's SQL column order.
    const OID_COLUMN: usize = 0;
    const KIND_COLUMN: usize = 3;
    const TABLE_OID_COLUMN: usize = 7;
    const INDEX_OID_COLUMN: usize = 9;
    const REFERENCED_TABLE_OID_COLUMN: usize = 11;
    const COLUMN_NUMBERS_COLUMN: usize = 18;
    const REFERENCED_COLUMN_NUMBERS_COLUMN: usize = 19;

    fn from_row(row: &'a [Value]) -> Self {
        Self {
            oid: row[Self::OID_COLUMN]
                .as_int()
                .expect("catalog OIDs are integers"),
            kind: row[Self::KIND_COLUMN]
                .to_text()
                .expect("catalog constraint kinds are text")
                .parse()
                .expect("catalog constraint kinds are valid"),
            table_oid: row[Self::TABLE_OID_COLUMN]
                .as_int()
                .expect("catalog OIDs are integers"),
            index_oid: row[Self::INDEX_OID_COLUMN]
                .as_int()
                .expect("catalog OIDs are integers"),
            referenced_table_oid: row[Self::REFERENCED_TABLE_OID_COLUMN]
                .as_int()
                .expect("catalog OIDs are integers"),
            column_numbers: catalog_column_text(&row[Self::COLUMN_NUMBERS_COLUMN]),
            referenced_column_numbers: catalog_column_text(
                &row[Self::REFERENCED_COLUMN_NUMBERS_COLUMN],
            ),
        }
    }
}

impl IndexRow {
    fn of(index: &CatalogIndex) -> Self {
        Self {
            oid: index.oid,
            table_oid: index.table_oid,
            column_numbers: crate::indexes::indkey(index.key_positions()),
        }
    }
}

fn catalog_column_text(value: &Value) -> Option<&str> {
    match value {
        Value::Null => None,
        Value::Text(text) => Some(text.as_str()),
        _ => unreachable!("catalog column lists are text or null"),
    }
}

trait SnapshotRows: Debug + Send + Sync + 'static {
    const SCHEMA: &'static str;
    const TABLE_OID: Option<i64>;
    const ESTIMATED_COST: f64;
    const ESTIMATED_ROWS: u32;

    fn load_rows(conn: &Connection) -> Result<Vec<Vec<Value>>>;

    /// The statements that give values which `rows` cannot hold. The cursor
    /// runs them without blocking, so that a statement may wait for I/O.
    fn row_queries(_conn: &Connection, _rows: &[Vec<Value>]) -> Vec<RowQuery> {
        Vec::new()
    }
}

/// The function of a snapshot catalog table that gives the statements of its rows.
type RowQueries = fn(&Connection, &[Vec<Value>]) -> Vec<RowQuery>;

/// A statement that fills cells of a row of a snapshot catalog table from the
/// first row that it returns. A statement that returns no row leaves the
/// cells as they are.
struct RowQuery {
    /// The position of the row in the rows that the table loaded.
    row: usize,
    sql: String,
    fill: fn(&turso_core::Row, &mut [Value]) -> turso_core::Result<()>,
}

/// A catalog whose rows a cursor makes in memory when it reads them (see
/// `SnapshotCursor::keeps_rows`). The rows hold the text of a `"char"`
/// column, and the table gives the engine its byte.
#[derive(Debug)]
struct SnapshotCatalog<T> {
    char_columns: Vec<usize>,
    rows: PhantomData<T>,
}

impl<T: SnapshotRows> SnapshotCatalog<T> {
    fn new() -> Self {
        let table = PostgresDialect::default()
            .parse_table_sql(T::SCHEMA, 0)
            .expect("the schema of a catalog is valid");
        let char_columns = table
            .columns()
            .iter()
            .filter(|column| !column.hidden())
            .enumerate()
            .filter(|(_, column)| column.ty_str.eq_ignore_ascii_case("char"))
            .map(|(position, _)| position)
            .collect();
        Self {
            char_columns,
            rows: PhantomData,
        }
    }
}

impl<T: SnapshotRows> VirtualTableModule for SnapshotCatalog<T> {
    type Table = Self;

    fn schema(&self, _args: &[Value]) -> Result<String> {
        Ok(T::SCHEMA.to_string())
    }

    fn create(&self, _args: &[Value]) -> Result<Self::Table> {
        Ok(Self::new())
    }

    fn innocuous(&self) -> bool {
        true
    }
}

impl<T: SnapshotRows> VirtualTable for SnapshotCatalog<T> {
    type Cursor = SnapshotCursor;

    fn open(&self, conn: Arc<Connection>) -> Result<Self::Cursor> {
        Ok(SnapshotCursor {
            conn,
            load_rows: T::load_rows,
            row_queries: T::row_queries,
            table_oid: T::TABLE_OID,
            char_columns: self.char_columns.clone(),
            rows: Vec::new(),
            current_row: 0,
            queries: Vec::new(),
            next_query: 0,
            statement: None,
            filled: false,
            keeps_rows: false,
        })
    }

    fn best_index(
        &self,
        constraints: &[ConstraintInfo],
        _order_by: &[OrderByInfo],
    ) -> Result<IndexInfo, ResultCode> {
        let constraint_usages = constraints
            .iter()
            .map(|_| turso_ext::ConstraintUsage {
                argv_index: None,
                omit: false,
            })
            .collect();

        Ok(IndexInfo {
            idx_num: 0,
            idx_str: None,
            order_by_consumed: false,
            estimated_cost: T::ESTIMATED_COST,
            estimated_rows: T::ESTIMATED_ROWS,
            constraint_usages,
        })
    }
}

struct SnapshotCursor {
    conn: Arc<Connection>,
    load_rows: fn(&Connection) -> Result<Vec<Vec<Value>>>,
    row_queries: RowQueries,
    table_oid: Option<i64>,
    char_columns: Vec<usize>,
    rows: Vec<Vec<Value>>,
    current_row: usize,
    queries: Vec<RowQuery>,
    next_query: usize,
    statement: Option<turso_core::Statement>,
    filled: bool,
    /// Whether the next filters read `rows` again instead of loading them.
    /// The cursor of the inner side of a join or of a correlated subquery is
    /// filtered once for each outer row, and a load reads the whole schema.
    /// The engine opens a new cursor for each run of a statement, so a
    /// statement sees the schema as its first read saw it, as a PostgreSQL
    /// statement sees its snapshot. The cells that row queries fill are not
    /// kept: they read state that the statement can change, such as the last
    /// value of a sequence, which PostgreSQL reads again on each scan.
    keeps_rows: bool,
}

impl VirtualTableCursor for SnapshotCursor {
    fn next(&mut self) -> turso_core::types::IOResultOr<bool> {
        self.current_row += 1;
        Ok(IOResult::Done(self.current_row < self.rows.len()))
    }

    fn rowid(&self) -> i64 {
        self.current_row as i64
    }

    fn column(&mut self, column: usize) -> turso_core::types::IOResultOr<Value> {
        if self.current_row < self.rows.len() {
            if column < self.rows[self.current_row].len() {
                return Ok(IOResult::Done(self.rows[self.current_row][column].clone()));
            }
            if column == self.rows[self.current_row].len() {
                if let Some(table_oid) = self.table_oid {
                    return Ok(IOResult::Done(Value::from_i64(table_oid)));
                }
            }
        }
        Ok(IOResult::Done(Value::Null))
    }

    fn filter(
        &mut self,
        _args: &[Value],
        _idx_str: Option<&str>,
        _idx_num: i32,
    ) -> turso_core::types::IOResultOr<bool> {
        if self.keeps_rows {
            assert!(
                self.statement.is_none() && self.next_query == 0,
                "a cursor keeps its rows only after its row queries are done"
            );
            self.current_row = 0;
            return Ok(IOResult::Done(!self.rows.is_empty()));
        }
        if self.next_query == 0 && self.statement.is_none() {
            self.current_row = 0;
            self.rows = (self.load_rows)(&self.conn)?;
            self.queries = (self.row_queries)(&self.conn, &self.rows);
            for row in &mut self.rows {
                for &column in &self.char_columns {
                    if let Some(Value::Text(text)) = row.get(column) {
                        row[column] =
                            Value::from_i64(i64::from(crate::pg_type::char_input(text.as_str())));
                    }
                }
            }
        }
        while let Some(query) = self.queries.get(self.next_query) {
            if self.statement.is_none() {
                self.statement = Some(self.conn.prepare_internal(&query.sql)?);
                self.filled = false;
            }
            let statement = self.statement.as_mut().expect("the statement is prepared");
            let cells = &mut self.rows[query.row];
            let filled = &mut self.filled;
            let result = statement.run_with_row_callback_nonblock(|row| {
                if !*filled {
                    (query.fill)(row, cells)?;
                    *filled = true;
                }
                Ok(())
            });
            match result {
                Ok(IOResult::IO(completions)) => return Ok(IOResult::IO(completions)),
                Ok(IOResult::Done(())) => {}
                Err(error) => {
                    self.statement = None;
                    self.next_query = 0;
                    return Err(error);
                }
            }
            self.statement = None;
            self.next_query += 1;
        }
        self.next_query = 0;
        self.keeps_rows = self.queries.is_empty();
        self.queries = Vec::new();
        Ok(IOResult::Done(!self.rows.is_empty()))
    }
}

#[derive(Debug)]
struct CatalogModule<T> {
    schema: fn() -> String,
    create: fn() -> T,
}

impl<T> VirtualTableModule for CatalogModule<T>
where
    T: VirtualTable + 'static,
{
    type Table = T;

    fn schema(&self, _args: &[Value]) -> Result<String> {
        Ok((self.schema)())
    }

    fn create(&self, _args: &[Value]) -> Result<Self::Table> {
        Ok((self.create)())
    }

    fn innocuous(&self) -> bool {
        true
    }
}

/// Table-valued function: `pg_input_error_info(input TEXT, type TEXT)`
///
/// Returns one row with columns (message, detail, hint, sql_error_code).
/// If the input is valid for the given type, all columns are NULL.
/// If invalid, message and sql_error_code describe the error.
#[derive(Debug)]
struct PgInputErrorInfoTable;

impl PgInputErrorInfoTable {
    fn new() -> Self {
        Self
    }

    fn schema() -> String {
        "CREATE TABLE pg_input_error_info (
            message TEXT,
            detail TEXT,
            hint TEXT,
            sql_error_code TEXT,
            input TEXT HIDDEN,
            type_name TEXT HIDDEN
        )"
        .to_string()
    }
}

struct PgInputErrorInfoCursor {
    conn: Arc<Connection>,
    row: Option<[Value; 4]>,
    returned: bool,
}

impl PgInputErrorInfoCursor {
    fn new(conn: Arc<Connection>) -> Self {
        Self {
            conn,
            row: None,
            returned: false,
        }
    }
}

impl VirtualTableCursor for PgInputErrorInfoCursor {
    fn next(&mut self) -> turso_core::types::IOResultOr<bool> {
        self.returned = true;
        Ok(IOResult::Done(false))
    }

    fn rowid(&self) -> i64 {
        0
    }

    fn column(&mut self, column: usize) -> turso_core::types::IOResultOr<Value> {
        match &self.row {
            Some(row) if column < 4 => Ok(IOResult::Done(row[column].clone())),
            _ => Ok(IOResult::Done(Value::Null)),
        }
    }

    fn filter(
        &mut self,
        args: &[Value],
        _idx_str: Option<&str>,
        _idx_num: i32,
    ) -> turso_core::types::IOResultOr<bool> {
        self.returned = false;

        if args.len() < 2 {
            // Not enough arguments — return one row of NULLs
            self.row = Some([Value::Null, Value::Null, Value::Null, Value::Null]);
            return Ok(IOResult::Done(true));
        }

        let input = match &args[0] {
            Value::Text(t) => t.as_str().to_string(),
            Value::Null => {
                self.row = Some([Value::Null, Value::Null, Value::Null, Value::Null]);
                return Ok(IOResult::Done(true));
            }
            v => v.to_string(),
        };

        let type_name = match &args[1] {
            Value::Text(t) => t.as_str().to_string(),
            _ => {
                self.row = Some([Value::Null, Value::Null, Value::Null, Value::Null]);
                return Ok(IOResult::Done(true));
            }
        };

        self.row = Some(match validate_pg_input(&self.conn, &input, &type_name)? {
            Some((message, code)) => [
                Value::build_text(message),
                Value::Null,
                Value::Null,
                Value::build_text(code),
            ],
            None => [Value::Null, Value::Null, Value::Null, Value::Null],
        });

        Ok(IOResult::Done(true))
    }
}

impl VirtualTable for PgInputErrorInfoTable {
    type Cursor = PgInputErrorInfoCursor;

    fn open(&self, conn: Arc<Connection>) -> Result<Self::Cursor> {
        Ok(PgInputErrorInfoCursor::new(conn))
    }

    fn best_index(
        &self,
        constraints: &[ConstraintInfo],
        _order_by: &[OrderByInfo],
    ) -> Result<IndexInfo, ResultCode> {
        use turso_ext::{ConstraintOp, ConstraintUsage};

        let mut usages = vec![
            ConstraintUsage {
                argv_index: None,
                omit: false,
            };
            constraints.len()
        ];

        // Hidden columns: input (col 4) and type_name (col 5)
        let mut input_idx = None;
        let mut type_idx = None;
        for (i, c) in constraints.iter().enumerate() {
            if c.op != ConstraintOp::Eq || !c.usable {
                continue;
            }
            match c.column_index as usize {
                4 => input_idx = Some(i),
                5 => type_idx = Some(i),
                _ => {}
            }
        }

        if let Some(i) = input_idx {
            usages[i] = ConstraintUsage {
                argv_index: Some(1),
                omit: true,
            };
        }
        if let Some(i) = type_idx {
            usages[i] = ConstraintUsage {
                argv_index: Some(2),
                omit: true,
            };
        }

        Ok(IndexInfo {
            idx_num: 0,
            idx_str: None,
            order_by_consumed: false,
            estimated_cost: 1.0,
            estimated_rows: 1,
            constraint_usages: usages,
        })
    }
}

/// Virtual table for getting PostgreSQL-compatible CREATE TABLE statements
#[derive(Debug)]
struct PgGetTableDefTable;

impl PgGetTableDefTable {
    fn new() -> Self {
        Self
    }

    fn schema() -> String {
        "CREATE TABLE pg_get_tabledef (
            schema_name TEXT,
            table_name TEXT,
            ddl TEXT
        )"
        .to_string()
    }
}

struct PgGetTableDefCursor {
    conn: Arc<Connection>,
    statement: Option<Statement>,
    sql_map: HashMap<String, String>,
    rows: Vec<Vec<Value>>,
    current_row: usize,
    row_count: usize,
}

impl PgGetTableDefCursor {
    fn new(conn: Arc<Connection>) -> Self {
        Self {
            conn,
            statement: None,
            sql_map: HashMap::default(),
            rows: Vec::new(),
            current_row: 0,
            row_count: 0,
        }
    }

    fn load_table_defs(&mut self) {
        let schema = self.conn.current_schema();
        self.rows.clear();

        for (namespace, table_name, table) in user_tables_sorted(&schema) {
            let Table::BTree(btree_table) = table.as_ref() else {
                continue;
            };

            let postgres_ddl = match self.sql_map.get(&mangle_name(namespace, &table_name)) {
                Some(schema_sql) => decode_stored_pg_schema_sql(schema_sql)
                    .map(|sql| {
                        ddl_with_user_names(&schema, namespace, btree_table.name.as_str(), sql)
                    })
                    .unwrap_or_else(|| self.convert_to_postgres_ddl(schema_sql)),
                None => {
                    self.convert_to_postgres_ddl(&btree_table.to_sql_as(btree_table.name.as_str()))
                }
            };

            self.rows.push(vec![
                Value::Text(schema_name_of(&schema, namespace).to_string().into()),
                Value::Text(btree_table.name.as_str().to_string().into()),
                Value::Text(postgres_ddl.into()),
            ]);
        }
    }

    fn convert_to_postgres_ddl(&self, sqlite_ddl: &str) -> String {
        let sqlite_ddl =
            split_identity_table_sql_marker(sqlite_ddl).map_or(sqlite_ddl, |(_, sql)| sql);
        let mut postgres_ddl = sqlite_ddl.to_string();

        // Basic SQLite to PostgreSQL type conversions
        // Handle INTEGER PRIMARY KEY specially for SERIAL
        postgres_ddl = postgres_ddl.replace(" INTEGER PRIMARY KEY", " SERIAL PRIMARY KEY");
        postgres_ddl = postgres_ddl.replace(" AUTOINCREMENT", "");

        // Type conversions - use lowercase for PostgreSQL standard
        // Use regex-like replacements to handle case-insensitive matches
        let type_replacements = [
            (" INTEGER", " integer"),
            (" intEgEr", " integer"),
            (" REAL", " double precision"),
            (" real", " double precision"),
            (" TEXT", " text"),
            (" text", " text"),
            (" BLOB", " bytea"),
            (" blob", " bytea"),
            (" DATETIME", " timestamp"),
            (" datetime", " timestamp"),
        ];

        for (from, to) in &type_replacements {
            postgres_ddl = postgres_ddl.replace(from, to);
        }

        // Remove SQLite-specific features
        postgres_ddl = postgres_ddl.replace(" WITHOUT ROWID", "");

        postgres_ddl
    }
}

/// `sql`, the stored text of table `table_name` of `namespace`, with the
/// names a user writes: the stored text names the table, the tables its
/// foreign keys refer to and the types of its columns by their mangled names.
/// A name in another schema is written with its schema.
fn ddl_with_user_names(
    schema: &Schema,
    namespace: NamespaceId,
    table_name: &str,
    sql: &str,
) -> String {
    let Ok(mut parse_result) = turso_pg_parser::parse(sql) else {
        return sql.to_string();
    };
    let translator = turso_pg_parser::translator::PostgreSQLTranslator::new().with_source_text(sql);
    if translator.prepare(&parse_result).is_err() {
        return sql.to_string();
    }
    let mut names: Vec<(usize, NamespaceId, String)> =
        turso_pg_parser::foreign_key_tables(&mut parse_result)
            .into_iter()
            .map(|table| {
                let (target, bare) = schema.demangle_name(&table.name);
                (table.location, target, bare.to_string())
            })
            .filter(|(_, target, _)| !target.is_root())
            .collect();
    for (location, text) in translator.written_type_keys() {
        let key = TypeKey::parse(&text);
        if let Some(type_namespace) = key.namespace() {
            names.push((location, type_namespace, key.name().to_string()));
        }
    }
    names.sort_by_key(|(location, ..)| std::cmp::Reverse(*location));
    let mut ddl = sql.to_string();
    // From the last name to the first, so the offsets of the others hold.
    for (location, target, bare) in names {
        let Ok(renamed) = turso_pg_parser::name_at(&ddl, location, &bare) else {
            return sql.to_string();
        };
        ddl = if target == namespace {
            renamed
        } else {
            turso_pg_parser::qualify_name_at(&renamed, location, schema_name_of(schema, target))
        };
    }
    turso_pg_parser::name_create_table(&ddl, table_name).unwrap_or(ddl)
}

impl VirtualTableCursor for PgGetTableDefCursor {
    fn next(&mut self) -> turso_core::types::IOResultOr<bool> {
        self.current_row += 1;
        Ok(IOResult::Done(self.current_row < self.row_count))
    }

    fn rowid(&self) -> i64 {
        self.current_row as i64
    }

    fn column(&mut self, column: usize) -> turso_core::types::IOResultOr<Value> {
        if self.current_row < self.rows.len() && column < 3 {
            Ok(IOResult::Done(self.rows[self.current_row][column].clone()))
        } else {
            Ok(IOResult::Done(Value::Null))
        }
    }

    fn filter(
        &mut self,
        _args: &[Value],
        _idx_str: Option<&str>,
        _idx_num: i32,
    ) -> turso_core::types::IOResultOr<bool> {
        if self.statement.is_none() {
            self.statement = Some(
                self.conn
                    .prepare_internal("SELECT name, sql FROM sqlite_schema WHERE type = 'table'")?,
            );
            self.sql_map.clear();
            self.rows.clear();
            self.current_row = 0;
            self.row_count = 0;
        }
        let sql_map = &mut self.sql_map;
        if let IOResult::IO(completions) = self
            .statement
            .as_mut()
            .unwrap()
            .run_with_row_callback_nonblock(|row| {
                if let (Value::Text(name), Value::Text(sql)) = (row.get_value(0), row.get_value(1))
                {
                    sql_map.insert(name.as_str().to_string(), sql.as_str().to_string());
                }
                Ok(())
            })?
        {
            return Ok(IOResult::IO(completions));
        }
        self.statement = None;
        self.load_table_defs();
        self.sql_map.clear();
        self.row_count = self.rows.len();
        Ok(IOResult::Done(!self.rows.is_empty()))
    }
}

impl VirtualTable for PgGetTableDefTable {
    type Cursor = PgGetTableDefCursor;

    fn open(&self, conn: Arc<Connection>) -> Result<Self::Cursor> {
        Ok(PgGetTableDefCursor::new(conn))
    }

    fn best_index(
        &self,
        _constraints: &[ConstraintInfo],
        _order_by: &[OrderByInfo],
    ) -> Result<IndexInfo, ResultCode> {
        Ok(IndexInfo {
            idx_num: 0,
            idx_str: None,
            order_by_consumed: false,
            estimated_cost: 100.0,
            estimated_rows: 20,
            constraint_usages: vec![],
        })
    }
}

// ──────────────────────────────────────────────────────────────────────
// pg_get_constraintdef / pg_get_indexdef helper functions
// ──────────────────────────────────────────────────────────────────────

/// Format a referential action character code to SQL clause text.
fn ref_act_to_sql(code: &str) -> &'static str {
    match code {
        "c" => "CASCADE",
        "n" => "SET NULL",
        "d" => "SET DEFAULT",
        "r" => "RESTRICT",
        _ => "NO ACTION",
    }
}

/// Look up a constraint by OID and return its definition string.
pub(crate) fn pg_get_constraintdef(conn: &Connection, target_oid: i64) -> Option<String> {
    let schema = conn.current_schema();
    let constraint =
        catalog_constraints(&schema).find(|constraint| constraint.oid == target_oid)?;
    let btree = constraint.table;
    let declared_column_list = |names: &mut dyn Iterator<Item = &str>| {
        names
            .map(|name| {
                let (_, column) = btree.get_column(name).expect("constraint columns exist");
                quote_identifier(&column.name)
            })
            .collect::<Vec<_>>()
            .join(", ")
    };
    let def = match constraint.source {
        ConstraintSource::RowidPrimaryKey => format!(
            "PRIMARY KEY ({})",
            declared_column_list(
                &mut btree
                    .primary_key_columns
                    .iter()
                    .map(|(name, _)| name.as_str())
            )
        ),
        ConstraintSource::Unique(us) => {
            let kw = if unique_set_is_primary_key(btree, us) {
                "PRIMARY KEY"
            } else {
                "UNIQUE"
            };
            let col_names =
                declared_column_list(&mut us.columns.iter().map(|column| column.name.as_str()));
            format!("{kw} ({col_names})")
        }
        ConstraintSource::ForeignKey(fk) => {
            let parent = schema.get_btree_table(fk.parent_namespace, fk.parent_table.as_str());
            let child_cols =
                constraint_column_list(Some(btree), fk.child_columns.iter().map(String::as_str));
            let parent_cols = constraint_column_list(
                parent.as_deref(),
                referenced_columns(fk, parent.as_deref()),
            );
            let parent_name =
                relation_name(conn, &schema, fk.parent_namespace, &fk.parent_table.key());
            let mut def =
                format!("FOREIGN KEY ({child_cols}) REFERENCES {parent_name}({parent_cols})");
            let on_update = ref_act_to_char(&fk.on_update);
            let on_delete = ref_act_to_char(&fk.on_delete);
            if on_update != "a" {
                def.push_str(&format!(" ON UPDATE {}", ref_act_to_sql(on_update)));
            }
            if on_delete != "a" {
                def.push_str(&format!(" ON DELETE {}", ref_act_to_sql(on_delete)));
            }
            def
        }
        ConstraintSource::Check(chk) => {
            format!("CHECK ({})", check_condition_text(conn, &chk.expr, btree))
        }
    };
    Some(def)
}

/// A constraint that pg_constraint lists.
struct CatalogConstraint<'a> {
    /// The oid of the constraint in pg_constraint, pg_depend and
    /// pg_get_constraintdef.
    oid: i64,
    /// The namespace of the table of the constraint.
    namespace: NamespaceId,
    /// The table of the constraint.
    table: &'a Arc<BTreeTable>,
    source: ConstraintSource<'a>,
}

/// The part of a table's schema that a constraint comes from.
#[derive(Clone, Copy)]
enum ConstraintSource<'a> {
    /// The primary key of a table whose primary key is the rowid.
    RowidPrimaryKey,
    /// A PRIMARY KEY or UNIQUE constraint.
    Unique(&'a UniqueSet),
    ForeignKey(&'a ForeignKey),
    Check(&'a CheckConstraint),
}

/// The constraints of the user tables. The order gives each constraint its
/// oid, from `CONSTRAINT_OID_START` up: the tables in the order of
/// [`user_tables_sorted`], and for each table the primary key of a rowid
/// table, then its unique sets, its foreign keys and its checks.
fn catalog_constraints(schema: &Schema) -> impl Iterator<Item = CatalogConstraint<'_>> {
    user_tables_sorted(schema)
        .into_iter()
        .filter_map(|(namespace, _, table)| match table.as_ref() {
            Table::BTree(btree) => Some((namespace, btree)),
            _ => None,
        })
        .flat_map(|(namespace, table)| {
            table_constraint_sources(table).map(move |source| (namespace, table, source))
        })
        .zip(CONSTRAINT_OID_START..)
        .map(|((namespace, table, source), oid)| CatalogConstraint {
            oid,
            namespace,
            table,
            source,
        })
}

/// The parts of the schema of `table` that its constraints come from: the
/// primary key of a rowid table, then its unique sets, its foreign keys and
/// its checks.
fn table_constraint_sources(table: &BTreeTable) -> impl Iterator<Item = ConstraintSource<'_>> {
    let rowid_primary_key = table
        .get_rowid_alias_column()
        .map(|_| ConstraintSource::RowidPrimaryKey);
    rowid_primary_key
        .into_iter()
        .chain(table.unique_sets.iter().map(ConstraintSource::Unique))
        .chain(
            table
                .foreign_keys
                .iter()
                .map(|fk| ConstraintSource::ForeignKey(fk)),
        )
        .chain(table.check_constraints.iter().map(ConstraintSource::Check))
}

/// The names of the parent columns that foreign key `fk` references: the
/// columns its REFERENCES clause names, or the primary key of `parent` when
/// the clause names none. With no `parent` and no named columns, the list is
/// empty.
pub(crate) fn referenced_columns<'a>(
    fk: &'a ForeignKey,
    parent: Option<&'a BTreeTable>,
) -> Vec<&'a str> {
    if fk.parent_columns.is_empty() {
        parent.map_or_else(Vec::new, |parent| {
            parent
                .primary_key_columns
                .iter()
                .map(|(name, _)| name.as_str())
                .collect()
        })
    } else {
        fk.parent_columns.iter().map(String::as_str).collect()
    }
}

/// The index of `parent` that the foreign key `fk` depends on, which
/// pg_constraint gives in conindid. `parent_oid` is the oid of `parent`.
///
/// PostgreSQL chooses the index when it creates the foreign key. When the
/// foreign key names no columns, it is the primary key index
/// (transformFkeyGetPrimaryKey). Otherwise it is the first index in oid order
/// that is unique, has no WHERE clause and no expressions, and has the
/// referenced columns in any order (transformFkeyCheckAttrs). An index that
/// is made later has a higher oid, so this function gives the index of the
/// creation while that index exists.
fn foreign_key_index<'a>(
    indexes: &'a [CatalogIndex],
    parent_oid: i64,
    fk: &ForeignKey,
    parent: &BTreeTable,
) -> Option<&'a CatalogIndex> {
    // FIXME(pg-constraint): PostgreSQL stores conindid in the pg_constraint
    // row when it creates the foreign key. Turso stores no pg_constraint rows,
    // so this function chooses the index again on each read, with the rules
    // of the creation. A conindid stored at creation would replace it.
    let mut parent_indexes = indexes.iter().filter(|index| index.table_oid == parent_oid);
    if fk.parent_columns.is_empty() {
        return parent_indexes.find(|index| index.primary);
    }
    let columns = fk
        .parent_columns
        .iter()
        .map(|name| parent.get_column(name).map(|(pos, _)| pos))
        .collect::<Option<BTreeSet<usize>>>()?;
    parent_indexes
        .filter(|index| {
            index.unique
                && index.where_clause.is_none()
                && index.columns.len() == fk.parent_columns.len()
                && index
                    .columns
                    .iter()
                    .all(|column| column.expression.is_none())
                && index
                    .columns
                    .iter()
                    .map(|column| column.position)
                    .collect::<BTreeSet<usize>>()
                    == columns
        })
        .min_by_key(|index| index.oid)
}

/// The 1-based numbers of the columns `names` of `table`, separated by
/// spaces, as pg_constraint's conkey and confkey show them. A column that
/// `table` does not have, or any column when there is no `table`, is 0.
fn column_numbers_text<'a>(
    table: Option<&BTreeTable>,
    names: impl IntoIterator<Item = &'a str>,
) -> String {
    names
        .into_iter()
        .map(|name| {
            table
                .and_then(|table| table.get_column(name))
                .map(|(pos, _)| (pos + 1).to_string())
                .unwrap_or_else(|| "0".to_string())
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// The conkey of a CHECK constraint with expression `expr` on `table`: the
/// 1-based numbers of the columns that `expr` uses, each once, in the order
/// that they first appear, separated by spaces. None when `expr` uses no
/// column. PostgreSQL's StoreRelCheck sets conkey this way, so a CHECK
/// written on one column but that uses others lists them all.
/// `turso_core::schema::collect_column_dependencies_of_expr` does not fit:
/// it returns a set, which loses the order of first use.
fn check_column_numbers_text(expr: &ast::Expr, table: &BTreeTable) -> Option<String> {
    let mut numbers = Vec::new();
    push_check_column_numbers(expr, table, &mut numbers);
    (!numbers.is_empty()).then(|| numbers.join(" "))
}

/// Adds to `numbers` the 1-based number of each column of `table` that
/// `expr` uses and that `numbers` does not hold yet, in the order in which
/// PostgreSQL's analyzed expression tree holds them.
fn push_check_column_numbers(expr: &ast::Expr, table: &BTreeTable, numbers: &mut Vec<String>) {
    // FIXME(pg-catalog): PostgreSQL's make_row_comparison_op turns a row =
    // or <>, and make_row_distinct_op a row IS [NOT] DISTINCT FROM, into one
    // comparison per pair of fields. transformAExprIn does the same for each
    // row of an IN list. So the tree holds the columns pair by pair, and
    // conkey follows that order. A row <, <=, > or >= stays a RowCompareExpr
    // with the rows as written, and a row in a pair stays one record. An
    // expression tree with PostgreSQL types would give this order directly.
    let push_pairs = |lhs: &ast::Expr, rhs: &ast::Expr, numbers: &mut Vec<String>| {
        let (ast::Expr::Parenthesized(lhs), ast::Expr::Parenthesized(rhs)) = (lhs, rhs) else {
            return false;
        };
        if lhs.len() < 2 || lhs.len() != rhs.len() {
            return false;
        }
        for (lhs, rhs) in lhs.iter().zip(rhs) {
            push_check_column_numbers(lhs, table, numbers);
            push_check_column_numbers(rhs, table, numbers);
        }
        true
    };
    walk_expr(expr, &mut |expr| {
        match expr {
            ast::Expr::Id(name)
            | ast::Expr::Qualified(_, name)
            | ast::Expr::DoublyQualified(_, _, name) => {
                if let Some((pos, _)) = table.get_column(name.as_str()) {
                    let number = (pos + 1).to_string();
                    if !numbers.contains(&number) {
                        numbers.push(number);
                    }
                }
            }
            ast::Expr::Binary(
                lhs,
                ast::Operator::Equals
                | ast::Operator::NotEquals
                | ast::Operator::Is
                | ast::Operator::IsNot,
                rhs,
            ) if push_pairs(lhs, rhs, numbers) => return Ok(WalkControl::SkipChildren),
            ast::Expr::InList { lhs, rhs, .. }
                if matches!(&**lhs, ast::Expr::Parenthesized(fields) if fields.len() > 1) =>
            {
                for row in rhs {
                    if !push_pairs(lhs, row, numbers) {
                        push_check_column_numbers(lhs, table, numbers);
                        push_check_column_numbers(row, table, numbers);
                    }
                }
                return Ok(WalkControl::SkipChildren);
            }
            _ => {}
        }
        Ok(WalkControl::Continue)
    })
    .expect("collecting the columns of a CHECK expression does not fail");
}

/// The name of relation `name` of `namespace` as PostgreSQL writes it in
/// definitions and messages: bare when the search path finds this relation
/// by that name, and qualified with its schema otherwise, each part quoted
/// where needed. A table is named as it was created, as pg_class shows it.
pub(crate) fn relation_name(
    conn: &Connection,
    schema: &Schema,
    namespace: NamespaceId,
    name: &str,
) -> String {
    let class = crate::classes::class_catalog(schema)
        .and_then(|catalog| catalog.get_by_name(namespace, name));
    if let Some(class) = class {
        return class_name(conn, schema, class);
    }

    format!(
        "{}.{}",
        quote_identifier(schema_name_of(schema, namespace)),
        quote_identifier(&declared_relation_name(schema, namespace, name))
    )
}

/// The name of the relation of the pg_class row `class`, as
/// [relation_name] writes it.
pub(crate) fn class_name(
    conn: &Connection,
    schema: &Schema,
    class: &crate::classes::RelationClass,
) -> String {
    // The name alone finds this relation when the exact lookup of the name
    // does, as the cast to regclass does it.
    if visible_relation_oid(conn, schema, &class.relname) == Some(class.oid) {
        return quote_identifier(&class.relname);
    }
    format!(
        "{}.{}",
        quote_identifier(schema_name_of(schema, class.relnamespace)),
        quote_identifier(&class.relname)
    )
}

/// The bare name of relation `name` of `namespace`, as it was declared.
fn declared_relation_name(schema: &Schema, namespace: NamespaceId, name: &str) -> String {
    crate::classes::class_catalog(schema)
        .and_then(|catalog| catalog.get_by_name(namespace, name))
        .map(|class| class.relname.clone())
        .or_else(|| {
            schema
                .get_btree_table(namespace, name)
                .map(|table| table.name.as_str().to_string())
        })
        .unwrap_or_else(|| name.to_string())
}

/// The oid of the relation that the name `name`, written without a schema,
/// finds: a catalog, since pg_catalog is searched first, or else the first
/// relation of that name in the search path. Names are compared exactly.
fn visible_relation_oid(conn: &Connection, schema: &Schema, name: &str) -> Option<i64> {
    let catalog = crate::classes::class_catalog(schema)?;
    if let Some(class) = catalog.get_by_relname(NamespaceId::ROOT, name) {
        return Some(class.oid);
    }
    if let Some(oid) = catalog_oid_by_name(name) {
        return Some(oid);
    }
    conn.search_order()
        .into_iter()
        .filter(|qualifier| qualifier.target.database_id == MAIN_DB_ID)
        .map(|qualifier| qualifier.target.id)
        .filter(|namespace| !namespace.is_root())
        .find_map(|namespace| {
            catalog
                .classes()
                .find(|class| class.relnamespace == namespace && is_named(class, name))
                .map(|class| class.oid)
        })
}

/// Whether the relation of `class` has the name `name`.
fn is_named(class: &crate::classes::RelationClass, name: &str) -> bool {
    class.relname == name
}

fn constraint_column_list<'a>(
    table: Option<&BTreeTable>,
    names: impl IntoIterator<Item = &'a str>,
) -> String {
    names
        .into_iter()
        .map(|name| {
            let declared_name = table
                .and_then(|table| table.get_column(name))
                .map_or(name, |(_, column)| column.name.as_str());
            quote_identifier(declared_name)
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// The text of a CHECK condition of `table` as PostgreSQL's `pg_get_expr`
/// prints it. A condition with a form the printer does not know is shown as
/// the engine's SQL.
fn check_condition_text(conn: &Connection, condition: &ast::Expr, table: &BTreeTable) -> String {
    crate::deparse::condition_text(conn, condition, table)
        .unwrap_or_else(|| render_expr(conn, condition))
}

fn render_expr(conn: &Connection, expr: &ast::Expr) -> String {
    let mut expr = crate::deparse::name_reg_constants(conn, expr);
    walk_expr_mut(&mut expr, &mut |expr| {
        // The translator compiles PostgreSQL's binary collations to BINARY.
        if let ast::Expr::Collate(_, collation) = expr {
            if collation.as_str().eq_ignore_ascii_case("binary") {
                *collation = ast::Name::from_string("\"C\"");
            }
        }
        // The word of a role keyword literal is the form that the engine
        // stores. PostgreSQL prints the keyword.
        if let ast::Expr::Literal(ast::Literal::Keyword(word)) = expr {
            if let Some(keyword) = RoleKeyword::from_word(word) {
                *word = keyword.as_str().to_string();
            }
        }
        name_min_max_call(expr);
        Ok(WalkControl::Continue)
    })
    .expect("rewriting keywords, functions and collations does not fail");
    let mut sql = String::new();
    let mut writer = SchemaFunctionCallWriter {
        sql: &mut sql,
        held: None,
    };
    write!(writer, "{expr}")
        .and_then(|()| writer.finish())
        .expect("writing to a string does not fail");
    sql
}

/// Writes the SQL text of an expression as the engine's printer writes it,
/// except for the call of a function of a schema. Its name is the schema and
/// the function in one name, which the engine prints as one quoted
/// identifier: `"auth.uid" ()`. PostgreSQL prints `auth.uid()`. The printer
/// writes each token with its own call, so a quoted identifier is held until
/// the next token shows whether it names a function, followed by `(`, or
/// something else.
// FIXME(pg-function-schema): ast::Expr::FunctionCall has no schema, so the
// translator joins the schema and the function into one name. A schema in
// FunctionCall, which the printer writes as `schema.function`, would
// replace this writer.
struct SchemaFunctionCallWriter<'a> {
    sql: &'a mut String,
    /// The quoted name of a function of a schema that the printer wrote
    /// last, as it wrote it, and whether a space came after it.
    held: Option<(String, bool)>,
}

impl fmt::Write for SchemaFunctionCallWriter<'_> {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        if let Some((held, space)) = self.held.take() {
            match text {
                " " if !space => {
                    self.held = Some((held, true));
                    return Ok(());
                }
                "(" => {
                    let name = ast::Name::from_string(&held);
                    let (schema, function) =
                        turso_pg_parser::translator::split_function_name(name.as_str());
                    let schema = schema.expect("only a name with a schema is held");
                    self.sql.push_str(&quote_identifier(schema));
                    self.sql.push('.');
                    self.sql.push_str(&quote_identifier(function));
                    self.sql.push('(');
                    return Ok(());
                }
                _ => self.write_held(&held, space),
            }
        }
        if text.starts_with('"') {
            let name = ast::Name::from_string(text);
            if turso_pg_parser::translator::split_function_name(name.as_str())
                .0
                .is_some()
            {
                self.held = Some((text.to_string(), false));
                return Ok(());
            }
        }
        self.sql.push_str(text);
        Ok(())
    }
}

impl SchemaFunctionCallWriter<'_> {
    /// Writes the name that the expression may end with.
    fn finish(&mut self) -> fmt::Result {
        if let Some((held, space)) = self.held.take() {
            self.write_held(&held, space);
        }
        Ok(())
    }

    /// Writes a held name that turned out not to name a function, as the
    /// printer wrote it.
    fn write_held(&mut self, held: &str, space: bool) {
        self.sql.push_str(held);
        if space {
            self.sql.push(' ');
        }
    }
}

/// What pg_get_indexdef prints of an index.
pub(crate) enum IndexDefinitionPart {
    /// The CREATE INDEX statement. With `pretty`, the name of a table that
    /// the search path finds has no schema.
    Statement { pretty: bool },
    /// The key at this position, counted from 1, without its order. A
    /// position that has no key gives an empty text.
    Key(i64),
}

/// Look up an index by OID and return its definition (CREATE INDEX ...).
/// Uses the same OID assignment as [PgClassTable].
pub(crate) fn pg_get_indexdef(
    conn: &Connection,
    target_oid: i64,
    part: IndexDefinitionPart,
) -> Option<String> {
    let schema = conn.current_schema();
    let index = catalog_index_by_oid(&schema, target_oid)?;
    Some(match part {
        IndexDefinitionPart::Statement { pretty } => {
            let table_is_visible =
                crate::functions::table_is_visible(conn, index.table_oid) == Some(true);
            let table_schema =
                (!(pretty && table_is_visible)).then(|| schema_name_of(&schema, index.namespace));
            index_definition(conn, &index, table_schema)
        }
        IndexDefinitionPart::Key(position) => position
            .checked_sub(1)
            .and_then(|key| usize::try_from(key).ok())
            .and_then(|key| index_keys(conn, &index).into_iter().nth(key))
            .map(|(key, _, _)| key)
            .unwrap_or_default(),
    })
}

fn index_definition(conn: &Connection, index: &CatalogIndex, table_schema: Option<&str>) -> String {
    IndexDefinition {
        name: &index.name,
        table_schema,
        table_name: index.table.name.as_str(),
        unique: index.unique,
        keys: index_keys(conn, index),
        where_clause: index
            .where_clause
            .as_deref()
            .map(|predicate| index.expression_text(conn, predicate)),
    }
    .to_string()
}

/// The text of each key of `index`, with its order.
fn index_keys(conn: &Connection, index: &CatalogIndex) -> Vec<(String, SortOrder, NullsOrder)> {
    index
        .columns
        .iter()
        .map(|column| {
            let key = match column.expression.as_deref() {
                // FIXME(pg-catalog): PostgreSQL decides this on the node of
                // the key (looks_like_function in ruleutils.c): a function
                // call is printed as it is, and any other expression in
                // parentheses. An expression tree with PostgreSQL's nodes
                // would replace this test on the engine's syntax tree.
                Some(expression) if is_function_call(expression) => {
                    index.expression_text(conn, expression)
                }
                Some(expression) => format!("({})", index.expression_text(conn, expression)),
                None => quote_identifier(&column.name),
            };
            (key, column.order, column.nulls_order)
        })
        .collect()
}

/// Whether `expression` is a call of a function, in parentheses or not.
fn is_function_call(expression: &ast::Expr) -> bool {
    match expression {
        ast::Expr::FunctionCall { .. } | ast::Expr::FunctionCallStar { .. } => true,
        ast::Expr::Parenthesized(inner) if inner.len() == 1 => is_function_call(&inner[0]),
        _ => false,
    }
}

struct IndexDefinition<'a> {
    name: &'a str,
    /// None when the name of the table is written without its schema.
    table_schema: Option<&'a str>,
    table_name: &'a str,
    unique: bool,
    /// The text of each key, with its order.
    keys: Vec<(String, SortOrder, NullsOrder)>,
    where_clause: Option<String>,
}

impl Display for IndexDefinition<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("CREATE ")?;
        if self.unique {
            f.write_str("UNIQUE ")?;
        }
        write!(f, "INDEX {} ON ", quote_identifier(self.name))?;
        if let Some(table_schema) = self.table_schema {
            write!(f, "{}.", quote_identifier(table_schema))?;
        }
        write!(f, "{} USING btree (", quote_identifier(self.table_name))?;
        for (position, (key, order, nulls_order)) in self.keys.iter().enumerate() {
            if position != 0 {
                f.write_str(", ")?;
            }
            f.write_str(key)?;
            match order {
                SortOrder::Asc => match nulls_order {
                    NullsOrder::First => f.write_str(" NULLS FIRST")?,
                    NullsOrder::Last => {}
                },
                SortOrder::Desc => match nulls_order {
                    NullsOrder::First => f.write_str(" DESC")?,
                    NullsOrder::Last => f.write_str(" DESC NULLS LAST")?,
                },
            }
        }
        f.write_str(")")?;
        if let Some(where_clause) = &self.where_clause {
            write!(f, " WHERE {where_clause}")?;
        }
        Ok(())
    }
}

/// An index of a user table, from its class row and the engine's index.
pub(crate) struct CatalogIndex {
    pub(crate) oid: i64,
    table_oid: i64,
    namespace: NamespaceId,
    table: Arc<BTreeTable>,
    name: String,
    columns: Vec<CatalogIndexColumn>,
    unique: bool,
    primary: bool,
    /// Whether the index belongs to a PRIMARY KEY or UNIQUE constraint.
    for_constraint: bool,
    /// The predicate, as the engine keeps it.
    where_clause: Option<Box<ast::Expr>>,
}

impl CatalogIndex {
    /// The position in the table of each key column, None for an
    /// expression.
    pub(crate) fn key_positions(&self) -> impl Iterator<Item = Option<usize>> + '_ {
        self.columns
            .iter()
            .map(|column| column.expression.is_none().then_some(column.position))
    }

    /// PostgreSQL's text of `expression`, an expression or the predicate of
    /// this index, as pg_get_expr prints it. An expression that the printer
    /// cannot print in that form is shown as the engine prints it.
    fn expression_text(&self, conn: &Connection, expression: &ast::Expr) -> String {
        crate::deparse::condition_text(conn, expression, &self.table).unwrap_or_else(|| {
            let mut expression = crate::deparse::name_reg_constants(conn, expression);
            walk_expr_mut(&mut expression, &mut |node| {
                name_min_max_call(node);
                Ok(WalkControl::Continue)
            })
            .expect("naming GREATEST and LEAST does not fail");
            expression.to_string()
        })
    }
}

/// Gives the call that the translator wrote for `GREATEST` or `LEAST` the name
/// that PostgreSQL prints.
fn name_min_max_call(expr: &mut ast::Expr) {
    let ast::Expr::FunctionCall { name, .. } = expr else {
        return;
    };
    let pg_name = match name.as_str() {
        turso_pg_parser::functions::GREATEST_FUNCTION => "greatest",
        turso_pg_parser::functions::LEAST_FUNCTION => "least",
        _ => return,
    };
    *name = ast::Name::from_string(pg_name);
}

/// PostgreSQL's text of what `expression` stands for: the expressions of an
/// index separated by commas, or its predicate. None when the index has
/// none, is not an index of a user table, or is not on the table with the
/// oid `relation`.
pub(crate) fn index_expression_text(
    conn: &Connection,
    expression: crate::indexes::IndexExpression,
    relation: i64,
) -> Option<String> {
    use crate::indexes::IndexExpression;
    let (IndexExpression::Expressions(oid) | IndexExpression::Predicate(oid)) = expression;
    let index = catalog_index_by_oid(&conn.current_schema(), oid)?;
    if index.table_oid != relation {
        return None;
    }
    match expression {
        IndexExpression::Predicate(_) => index
            .where_clause
            .as_deref()
            .map(|predicate| index.expression_text(conn, predicate)),
        IndexExpression::Expressions(_) => {
            let expressions: Vec<String> = index
                .columns
                .iter()
                .filter_map(|column| column.expression.as_deref())
                .map(|expression| index.expression_text(conn, expression))
                .collect();
            (!expressions.is_empty()).then(|| expressions.join(", "))
        }
    }
}

/// The indexes of the user tables, from their class rows, in the order of
/// the tables. An index is named as its class row names it.
fn catalog_indexes(schema: &Schema) -> Vec<CatalogIndex> {
    let mut indexes = Vec::new();
    for (namespace, _, table, table_oid) in user_tables_with_oids(schema) {
        let Table::BTree(btree) = table.as_ref() else {
            continue;
        };
        indexes.extend(catalog_indexes_of(schema, namespace, btree, table_oid));
    }
    indexes
}

/// The index with the oid `oid`, None when it is not an index of a user
/// table.
fn catalog_index_by_oid(schema: &Schema, oid: i64) -> Option<CatalogIndex> {
    let classes = crate::classes::class_catalog(schema)?;
    let class = classes.get_by_oid(oid)?;
    if class.relkind != RelationKind::Index {
        return None;
    }
    let table_class = classes.get_by_oid(class.relindrelid)?;
    let table =
        schema.get_btree_table(table_class.relnamespace, table_class.engine_name.as_ref()?)?;
    Some(catalog_index(
        schema,
        class,
        table_class.relnamespace,
        &table,
        table_class.oid,
    ))
}

/// The indexes of `table`, the table with the oid `table_oid`.
pub(crate) fn catalog_indexes_of(
    schema: &Schema,
    namespace: NamespaceId,
    table: &Arc<BTreeTable>,
    table_oid: i64,
) -> Vec<CatalogIndex> {
    let Some(classes) = crate::classes::class_catalog(schema) else {
        return Vec::new();
    };
    classes
        .indexes_of(table_oid)
        .map(|class| catalog_index(schema, class, namespace, table, table_oid))
        .collect()
}

/// The index of the class row `class`, an index on `btree`, the table with
/// the oid `table_oid`.
fn catalog_index(
    schema: &Schema,
    class: &crate::classes::RelationClass,
    namespace: NamespaceId,
    btree: &Arc<BTreeTable>,
    table_oid: i64,
) -> CatalogIndex {
    let Some(engine_name) = &class.engine_name else {
        let (position, column) = btree
            .get_rowid_alias_column()
            .expect("an index without a schema object belongs to a rowid table");
        return CatalogIndex {
            oid: class.oid,
            table_oid,
            namespace,
            table: btree.clone(),
            name: class.relname.clone(),
            columns: vec![CatalogIndexColumn {
                name: column.name.clone(),
                position,
                expression: None,
                order: SortOrder::Asc,
                nulls_order: NullsOrder::Last,
            }],
            unique: true,
            primary: true,
            for_constraint: true,
            where_clause: None,
        };
    };
    let index = schema
        .get_indices(namespace, btree.name.as_str())
        .find(|index| index.name.is(engine_name))
        .expect("every index class row has an index in the schema");
    let for_constraint = index
        .name
        .as_str()
        .starts_with(PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX);
    let primary = btree.get_rowid_alias_column().is_none()
        && for_constraint
        && index
            .columns
            .iter()
            .map(|column| column.pos_in_table)
            .eq(btree
                .primary_key_columns
                .iter()
                .map(|(name, _)| btree.get_column(name).expect("primary key columns exist").0));
    CatalogIndex {
        oid: class.oid,
        table_oid,
        namespace,
        table: btree.clone(),
        name: class.relname.clone(),
        columns: index
            .columns
            .iter()
            .map(|column| {
                let expression = column.expression();
                CatalogIndexColumn {
                    name: if expression.is_some() {
                        column.name.clone()
                    } else {
                        btree.columns()[column.pos_in_table].name.clone()
                    },
                    position: column.pos_in_table,
                    expression: expression.cloned().map(Box::new),
                    order: column.order,
                    nulls_order: index_columns_nulls_order(column, btree, for_constraint),
                }
            })
            .collect(),
        unique: index.unique,
        primary,
        for_constraint,
        where_clause: index.where_clause.clone(),
    }
}

/// An index column with no NULL order in its SQL keeps NULLs in SQLite's default order. A NOT NULL
/// column has no NULLs to place, so it gets PostgreSQL's default, which the definition leaves out.
/// The index of a PRIMARY KEY or UNIQUE constraint also gets PostgreSQL's default, although it
/// keeps NULLs first: its definition is shown as before, until such an index gets PostgreSQL's NULL
/// order.
fn index_columns_nulls_order(
    column: &IndexColumn,
    btree: &Arc<BTreeTable>,
    for_constraint: bool,
) -> NullsOrder {
    if for_constraint
        || (column.expression().is_none() && btree.columns()[column.pos_in_table].notnull())
    {
        column.nulls_order.unwrap_or_else(|| {
            turso_pg_parser::translator::PostgreSQLTranslator::postgres_default_nulls_order(
                column.order,
            )
        })
    } else {
        column.effective_nulls_order()
    }
}

struct CatalogIndexColumn {
    name: String,
    position: usize,
    /// The expression of the key, as the engine keeps it. None for a column.
    expression: Option<Box<ast::Expr>>,
    order: SortOrder,
    nulls_order: NullsOrder,
}

pub(crate) fn unique_set_is_primary_key(table: &BTreeTable, set: &UniqueSet) -> bool {
    table.get_rowid_alias_column().is_none()
        && set.columns.len() == table.primary_key_columns.len()
        && set
            .columns
            .iter()
            .zip(&table.primary_key_columns)
            .all(|(column, (name, _))| column.name.as_str() == name)
}

// TODO: Fix tests to use correct API
#[cfg(test)]
#[allow(dead_code)]
mod tests {
    use super::*;
    use crate::{Database, Numeric, PlatformIO, StepResult};

    #[test]
    fn builtin_schemas_are_the_rows_of_pg_namespace_with_the_same_oids() {
        assert_eq!(builtin_schemas().count(), BUILTIN_SCHEMA_NAMES.len());
        for name in BUILTIN_SCHEMA_NAMES {
            let row = turso_pg_catalog::PG_NAMESPACE
                .iter()
                .find(|row| row.nspname == name)
                .unwrap_or_else(|| panic!("{name} has no row in PG_NAMESPACE"));
            assert!(builtin_schemas().any(|schema| schema == (row.oid, name)));
        }
        assert_eq!(
            turso_pg_catalog::PgNamespace::by_oid(crate::procs::PG_CATALOG).map(|row| row.nspname),
            Some("pg_catalog")
        );
    }

    #[test]
    fn column_index_finds_a_column_by_its_name_in_the_declared_schema() {
        assert_eq!(column_index::<PgClassTable>("oid"), RelationRow::OID_COLUMN);
        assert_eq!(
            column_index::<PgClassTable>("relnamespace"),
            RelationRow::NAMESPACE_OID_COLUMN
        );
        assert_eq!(
            column_index::<PgClassTable>("relkind"),
            RelationRow::KIND_COLUMN
        );
        assert_eq!(column_index::<PgAttributeTable>("attname"), 1);
        assert_eq!(column_index::<PgAttributeTable>("tableoid"), 26);
    }
    use tempfile::tempdir;
    use turso_core::{ConnectOpts, SessionRole};

    /// Connects like the frontend does: with the `public` schema in place
    /// and on the search path.
    fn connect_with_public(db: &Arc<Database>) -> Arc<Connection> {
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.set_search_path(Some(vec!["public".to_string()]));
        conn
    }

    #[test]
    fn a_domain_array_oid_identifies_the_domain_element() {
        let (_io, db) = crate::open_database(
            ":memory:",
            None,
            crate::OpenFlags::default(),
            crate::DatabaseOpts::new(),
        )
        .unwrap();
        let conn = crate::Connection::connect(&db).unwrap();
        conn.execute("CREATE DOMAIN amount AS int").unwrap();
        let schema = conn.inner().current_schema();
        let element = user_types(&schema).next().unwrap();
        let array = custom_type(&schema, element.array_oid).unwrap();
        assert!(array.def.is_domain);
        assert_eq!(array.oid, element.oid);
        assert_ne!(array.oid, array.array_oid);
    }

    #[test]
    fn builtin_catalog_column_changes_preserve_stored_relations() {
        let db = crate::session::open_database_with_io(
            Arc::new(turso_core::MemoryIO::new()),
            "builtin-catalog-column-changes.db",
            crate::OpenFlags::default(),
            crate::DatabaseOpts::new(),
        )
        .unwrap();
        let conn = connect_with_public(&db);
        conn.execute("CREATE TABLE kept (id int PRIMARY KEY)")
            .unwrap();
        let mut schema =
            turso_core::alloc::TryClone::try_clone(conn.current_schema().as_ref()).unwrap();
        let rows = conn
            .prepare_engine_schema_statement(
                &crate::classes::schema_state_query(&schema)
                    .unwrap()
                    .unwrap(),
            )
            .unwrap()
            .run_collect_rows()
            .unwrap();
        let oid = crate::classes::class_catalog(&schema)
            .unwrap()
            .classes()
            .find(|class| class.relname == "kept")
            .unwrap()
            .oid;
        // Simulate a new binary exposing fewer columns without changing the file.
        let table = schema.table_mut(NamespaceId::ROOT, "pg_am").unwrap();
        let Table::Virtual(table) = Arc::make_mut(table) else {
            panic!("pg_am is virtual")
        };
        Arc::make_mut(table).columns[0].set_hidden(true);
        let index_rows = conn
            .prepare_engine_schema_statement(&crate::indexes::schema_state_query(&schema).unwrap())
            .unwrap()
            .run_collect_rows()
            .unwrap();
        let mut catalog = crate::classes::ClassCatalog::from_rows(&rows).unwrap();
        catalog.set_index_tables(&index_rows).unwrap();
        let catalog = catalog.complete(&schema).unwrap();
        assert_eq!(catalog.get_by_oid(oid).unwrap().relname, "kept");
        let am = catalog
            .rows(&schema)
            .into_iter()
            .find(|row| row[0].as_int() == Some(2601))
            .unwrap();
        assert_eq!(
            am[18].as_int(),
            Some(builtin_catalog_columns(&schema, "pg_am").len() as i64)
        );
    }

    #[test]
    fn nan_survives_postgres_registers_and_sorting() {
        use turso_core::function::ExternalFunc;
        use turso_core::native_ext::FunctionArity;
        let db = Database::open(
            Arc::new(turso_core::MemoryIO::new()),
            ":memory:",
            OpenOptions::new(Arc::new(PostgresDialect::default())).extension_function(
                ExternalFunc::new_native_scalar(
                    "test_nan".into(),
                    FunctionArity::Exact(0),
                    false,
                    TestNan,
                )
                .unwrap(),
            ),
        )
        .unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let rows = conn
            .prepare_sqlite("SELECT test_nan(), test_nan() IS NULL")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert!(rows[0][0].is_nan());
        assert_eq!(rows[0][1], Value::from_i64(0));

        // UNION and ORDER BY encode and decode temporary records. The NaN
        // must survive both routes and sort after finite numbers.
        for sql in [
            "SELECT $1 AS v UNION ALL SELECT $2 ORDER BY v",
            "SELECT $1 AS v UNION SELECT $2 ORDER BY v",
        ] {
            let mut stmt = conn.prepare(sql).unwrap();
            stmt.bind_at(
                std::num::NonZeroUsize::new(1).unwrap(),
                Value::from_f64(f64::NAN),
            )
            .unwrap();
            stmt.bind_at(
                std::num::NonZeroUsize::new(2).unwrap(),
                Value::from_f64(1.5),
            )
            .unwrap();
            let rows = stmt.run_collect_rows().unwrap();
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0][0], Value::from_f64(1.5));
            assert!(rows[1][0].is_nan(), "{sql}: {rows:?}");
        }
        for bits in [
            0xfff8_0000_0000_0001,
            0x7ff0_0000_0000_0001,
            0x7fff_ffff_ffff_ffff,
        ] {
            for (direction, expected) in [("ASC", [0, 1, 2]), ("DESC", [1, 2, 0])] {
                let sql = format!("SELECT id FROM (SELECT $1 AS v, 2 AS id UNION ALL SELECT $2, 1 UNION ALL SELECT $3, 0) AS t ORDER BY v {direction}, id");
                let mut stmt = conn.prepare(&sql).unwrap();
                for (index, value) in [f64::from_bits(bits), f64::NAN, f64::INFINITY]
                    .into_iter()
                    .enumerate()
                {
                    stmt.bind_at(
                        std::num::NonZeroUsize::new(index + 1).unwrap(),
                        Value::from_f64(value),
                    )
                    .unwrap();
                }
                assert_eq!(
                    stmt.run_collect_rows().unwrap(),
                    expected.map(|id| vec![Value::from_i64(id)])
                );
            }
            for sql in [
                "SELECT count(*) FROM (SELECT $1 AS v UNION SELECT $2) AS t",
                "SELECT ARRAY[$1] = ARRAY[$2]",
                "SELECT ARRAY[$1] <> ARRAY[NULL]",
            ] {
                let mut stmt = conn.prepare(sql).unwrap();
                stmt.bind_at(
                    std::num::NonZeroUsize::new(1).unwrap(),
                    Value::from_f64(f64::from_bits(bits)),
                )
                .unwrap();
                if sql.contains("$2") {
                    stmt.bind_at(
                        std::num::NonZeroUsize::new(2).unwrap(),
                        Value::from_f64(f64::NAN),
                    )
                    .unwrap();
                }
                assert_eq!(
                    stmt.run_collect_rows().unwrap(),
                    vec![vec![Value::from_i64(1)]],
                    "{sql}"
                );
            }
        }
    }

    #[test]
    fn a_stored_nan_is_read_back_as_a_nan() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("stored-nan.db");
        let io = Arc::new(PlatformIO::new().unwrap());
        let nan = "'Infinity'::float8 - 'Infinity'::float8";
        for reopen in [false, true] {
            let db = crate::session::open_database_with_io(
                io.clone(),
                path.to_str().unwrap(),
                crate::OpenFlags::default(),
                crate::DatabaseOpts::new(),
            )
            .unwrap();
            let conn = connect_with_public(&db);
            if !reopen {
                conn.execute("CREATE TABLE t(id int PRIMARY KEY, x float8)")
                    .unwrap();
                conn.execute("CREATE UNIQUE INDEX t_x ON t(x)").unwrap();
                conn.execute(format!(
                    "INSERT INTO t VALUES (1, {nan}), (2, 1.5), (3, 'Infinity'::float8)"
                ))
                .unwrap();
            }
            let ids = |sql: &str| -> Vec<Value> {
                conn.prepare(sql)
                    .unwrap()
                    .run_collect_rows()
                    .unwrap()
                    .into_iter()
                    .map(|mut row| row.remove(0))
                    .collect()
            };
            let [nan_row, number, infinity] = [1, 2, 3].map(Value::from_i64);
            assert_eq!(
                ids("SELECT id FROM t ORDER BY x DESC"),
                [nan_row.clone(), infinity, number]
            );
            assert_eq!(
                ids(&format!("SELECT id FROM t WHERE x = {nan}")),
                [nan_row.clone()]
            );
            assert!(ids("SELECT id FROM t WHERE x IS NULL").is_empty());
            assert!(ids("SELECT x FROM t WHERE id = 1")[0].is_nan());
            assert!(conn
                .execute(format!("INSERT INTO t VALUES (4, -({nan}))"))
                .is_err());
            if reopen {
                conn.execute(format!("DELETE FROM t WHERE x = {nan}"))
                    .unwrap();
                assert_eq!(ids("SELECT count(*) FROM t"), [Value::from_i64(2)]);
            }
        }
    }

    #[test]
    fn array_orderings_survive_postgres_schema_reload() {
        use std::num::NonZeroUsize;
        use turso_core::types::ImmutableRecord;

        let dir = tempdir().unwrap();
        let path = dir.path().join("array-orderings.db");
        let io = Arc::new(PlatformIO::new().unwrap());
        let array = |value| {
            Value::Blob(
                ImmutableRecord::from_values(&[value], 1)
                    .unwrap()
                    .into_payload(),
            )
        };
        let nan = array(Value::from_f64(f64::NAN));
        let null = array(Value::Null);
        for reopen in [false, true] {
            let db = crate::session::open_database_with_io(
                io.clone(),
                path.to_str().unwrap(),
                crate::OpenFlags::default(),
                crate::DatabaseOpts::new().with_custom_types(true),
            )
            .unwrap();
            let conn = connect_with_public(&db);
            if !reopen {
                conn.execute("CREATE TABLE t(a integer[])").unwrap();
                conn.execute("CREATE INDEX t_a ON t(a)").unwrap();
            }
            let schema = conn.current_schema();
            let namespace = schema.namespace_named("public").unwrap();
            let index = schema.get_index(namespace, "t", "t_a").unwrap();
            // Index metadata must select the same array order after reloading SQL.
            assert_eq!(
                index.columns[0]
                    .collation
                    .compare(nan.as_ref(), null.as_ref()),
                std::cmp::Ordering::Less,
            );
            // A bound blob bypasses array construction. Its elements still use
            // the order selected by the expression's type.
            for (sql, expected) in [
                ("SELECT $1 <> ARRAY[NULL]", 1),
                (
                    "SELECT count(DISTINCT a) FROM (VALUES ($1), (ARRAY[NULL])) AS t(a)",
                    2,
                ),
            ] {
                let mut stmt = conn.prepare(sql).unwrap();
                stmt.bind_at(NonZeroUsize::new(1).unwrap(), nan.clone())
                    .unwrap();
                assert_eq!(
                    stmt.run_collect_rows().unwrap(),
                    vec![vec![Value::from_i64(expected)]],
                    "{sql}"
                );
            }
        }
    }

    #[derive(Debug, Clone, Copy)]
    struct TestNan;

    impl turso_core::native_ext::ScalarFunction for TestNan {
        type Call = Self;
        fn create_call(&self) -> Result<Self> {
            Ok(*self)
        }
    }

    impl turso_core::native_ext::ScalarCall for TestNan {
        type Output = f64;
        fn step(
            &mut self,
            _context: &ScalarFuncContext<'_>,
            _args: &[Register],
        ) -> turso_core::types::IOResultOr<f64> {
            Ok(IOResult::Done(f64::NAN))
        }
    }

    #[test]
    fn dialect_parse_preserves_explain_command() {
        use turso_core::ast::{Cmd, EqpFormat};

        for sql in ["EXPLAIN SELECT 7", "EXPLAIN SELECT 7::text"] {
            let (cmd, consumed) = PostgresDialect::default().parse(sql).unwrap();
            assert_eq!(consumed, sql.len());
            assert!(
                matches!(
                    cmd,
                    Some(Cmd::ExplainQueryPlan {
                        format: EqpFormat::Text,
                        ..
                    })
                ),
                "{cmd:?}"
            );
        }
    }

    #[test]
    fn postgres_rejects_without_rowid_schema() {
        let sql = "CREATE TABLE t(a TEXT PRIMARY KEY, b) WITHOUT ROWID";
        assert!(
            !BTreeTable::from_stored_sql(&PostgresDialect::default(), sql, 2, false)
                .unwrap()
                .has_rowid
        );
        let error = PostgresDialect::default()
            .parse_table_sql(sql, 2)
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "PostgreSQL does not support WITHOUT ROWID table 't'"
        );
        assert!(PostgresDialect::default()
            .parse_table_sql("CREATE TABLE t(a TEXT PRIMARY KEY, b)", 2)
            .is_ok());
    }

    #[test]
    fn catalogs_registered_at_open_survive_schema_refresh() {
        let catalog_names = [
            "pg_attribute",
            "pg_roles",
            "pg_auth_members",
            "pg_am",
            "pg_proc",
            "pg_database",
            "pg_tables",
            "pg_indexes",
            "pg_get_tabledef",
            "pg_constraint",
            "pg_type",
            "pg_input_error_info",
            "pg_sequences",
            "pg_settings",
            "pg_extension",
            "pg_policies",
            "pg_trigger",
            "pg_statistic_ext",
            "pg_inherits",
            "pg_rewrite",
            "pg_foreign_table",
            "pg_partitioned_table",
            "pg_collation",
            "pg_publication",
            "pg_publication_namespace",
            "pg_publication_rel",
        ];
        for mvcc in [false, true] {
            let db = crate::session::open_database_with_io(
                Arc::new(turso_core::MemoryIO::new()),
                "catalog.db",
                crate::OpenFlags::default(),
                crate::DatabaseOpts::new(),
            )
            .unwrap();
            let conn = connect_with_public(&db);
            if mvcc {
                conn.pragma_update("journal_mode", "'mvcc'").unwrap();
            }
            for name in catalog_names {
                assert!(
                    matches!(
                        conn.current_schema()
                            .get_table(NamespaceId::ROOT, name)
                            .as_deref(),
                        Some(Table::Virtual(_))
                    ),
                    "{name}"
                );
            }
            assert_eq!(
                conn.prepare("SELECT setting FROM pg_settings WHERE name = 'search_path'")
                    .unwrap()
                    .run_collect_rows()
                    .unwrap(),
                vec![vec![Value::build_text("\"$user\", public")]]
            );
            let mut methods = conn
                .prepare_sqlite("SELECT amname FROM pg_am() ORDER BY amname")
                .unwrap();
            assert_eq!(
                methods.run_collect_rows().unwrap(),
                vec![
                    vec![Value::build_text("btree")],
                    vec![Value::build_text("heap")],
                ]
            );
            let mut tables = conn
                .prepare("SELECT relname FROM pg_class WHERE relname = 'second_connection'")
                .unwrap();
            assert!(tables.run_collect_rows().unwrap().is_empty());
            let other = connect_with_public(&db);
            other
                .execute("CREATE TABLE second_connection (v INT)")
                .unwrap();
            tables.reset().unwrap();
            assert_eq!(
                tables.run_collect_rows().unwrap(),
                vec![vec![Value::build_text("second_connection")]]
            );
            conn.force_reparse_schema().unwrap();
            for name in catalog_names {
                assert!(
                    matches!(
                        conn.current_schema()
                            .get_table(NamespaceId::ROOT, name)
                            .as_deref(),
                        Some(Table::Virtual(_))
                    ),
                    "{name}"
                );
            }
            let mut error_info = conn
                .prepare("SELECT sql_error_code FROM pg_input_error_info('abc', 'integer')")
                .unwrap();
            assert_eq!(
                error_info.run_collect_rows().unwrap(),
                vec![vec![Value::build_text("22P02")]]
            );
            conn.execute("CREATE TABLE catalog_counts (n INT)").unwrap();
            conn.execute("CREATE TRIGGER catalog_check AFTER INSERT ON second_connection BEGIN INSERT INTO catalog_counts SELECT COUNT(*) FROM main.pg_am LEFT JOIN main.pg_policy ON 1; END").unwrap();
            conn.execute("INSERT INTO second_connection VALUES (7)")
                .unwrap();
            let mut counts = conn.prepare("SELECT n FROM catalog_counts").unwrap();
            assert_eq!(
                counts.run_collect_rows().unwrap(),
                vec![vec![Value::from_i64(2)]]
            );
        }
    }

    #[test]
    fn catalog_view_columns_survive_schema_refresh() {
        let expected = ["oid", "amname", "amhandler", "amtype"]
            .map(Value::build_text)
            .map(|value| vec![value])
            .to_vec();
        let hidden_expected = ["amname", "tableoid"]
            .map(Value::build_text)
            .map(|value| vec![value])
            .to_vec();
        let views = [
            ("catalog_names", "SELECT * FROM pg_am", false),
            (
                "catalog_qualified_names",
                "SELECT pg_am.* FROM pg_am",
                false,
            ),
            (
                "catalog_group_names",
                "SELECT * FROM (pg_am) AS methods",
                false,
            ),
            (
                "catalog_qualified_group_names",
                "SELECT methods.* FROM (pg_am) AS methods",
                false,
            ),
            ("catalog_hidden", "SELECT amname, tableoid FROM pg_am", true),
            (
                "catalog_group_hidden",
                "SELECT methods.amname, methods.tableoid FROM (pg_am) AS methods",
                true,
            ),
        ];
        let check_columns = |conn: &Arc<Connection>| {
            for (name, _, selects_hidden) in views {
                let columns = conn
                    .prepare_sqlite(format!(
                        "SELECT name FROM pragma_table_info('{name}') ORDER BY cid"
                    ))
                    .unwrap()
                    .run_collect_rows()
                    .unwrap();
                assert_eq!(
                    &columns,
                    if selects_hidden {
                        &hidden_expected
                    } else {
                        &expected
                    },
                    "{name}"
                );
            }
        };
        let dir = tempdir().unwrap();
        for mvcc in [false, true] {
            let path = dir.path().join(format!("catalog-view-{mvcc}.db"));
            let io = Arc::new(PlatformIO::new().unwrap());
            let opts = crate::DatabaseOpts::new()
                .with_views(true)
                .with_experimental_mvcc_passive_checkpoint(true);
            {
                let db = crate::session::open_database_with_io(
                    io.clone(),
                    path.to_str().unwrap(),
                    crate::OpenFlags::default(),
                    opts,
                )
                .unwrap();
                let conn = connect_with_public(&db);
                if mvcc {
                    conn.pragma_update("journal_mode", "'mvcc'").unwrap();
                }
                let stmt = conn.prepare("SELECT * FROM pg_am").unwrap();
                assert_eq!(stmt.num_columns(), 4);
                for (name, select, _) in views {
                    conn.execute(format!("CREATE VIEW {name} AS {select}"))
                        .unwrap();
                }
                conn.execute("CREATE VIEW catalog_join AS WITH methods AS (SELECT * FROM pg_am) SELECT methods.amname FROM methods JOIN pg_am USING (oid)").unwrap();
                check_columns(&conn);
                conn.force_reparse_schema().unwrap();
                check_columns(&conn);
            }
            let db = crate::session::open_database_with_io(
                io,
                path.to_str().unwrap(),
                crate::OpenFlags::default(),
                opts,
            )
            .unwrap();
            let conn = connect_with_public(&db);
            check_columns(&conn);
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
            conn.force_reparse_schema().unwrap();
            check_columns(&conn);
            for name in ["catalog_hidden", "catalog_group_hidden"] {
                let mut stmt = conn
                    .prepare(format!("SELECT * FROM {name} ORDER BY amname"))
                    .unwrap();
                assert_eq!(stmt.num_columns(), 2);
                assert_eq!(
                    stmt.run_collect_rows().unwrap(),
                    vec![
                        vec![Value::build_text("btree"), Value::from_i64(2601)],
                        vec![Value::build_text("heap"), Value::from_i64(2601)],
                    ]
                );
            }
            assert_eq!(
                conn.prepare("SELECT amname FROM catalog_join ORDER BY amname")
                    .unwrap()
                    .run_collect_rows()
                    .unwrap(),
                vec![
                    vec![Value::build_text("btree")],
                    vec![Value::build_text("heap")],
                ]
            );
        }
    }

    #[test]
    fn postgres_rejects_attach_before_opening_the_target() {
        for enabled in [false, true] {
            let dir = tempdir().unwrap();
            let path = dir.path().join("must-not-exist.db");
            let db = crate::session::open_database_with_io(
                Arc::new(turso_core::MemoryIO::new()),
                ":memory:",
                crate::OpenFlags::default(),
                crate::DatabaseOpts::new().with_attach(enabled),
            )
            .unwrap();
            let conn = connect_with_public(&db);
            for sql in [
                format!("ATTACH '{}' AS aux", path.display()),
                "ATTACH ':memory:' AS aux".to_string(),
            ] {
                let error = conn
                    .execute(&sql)
                    .expect_err("PostgreSQL must reject ATTACH");
                assert_eq!(
                    crate::error::sqlstate(&error),
                    SQLSTATE_FEATURE_NOT_SUPPORTED,
                    "{error}"
                );
                assert!(!path.exists());
            }
            let mut state = turso_core::attach::AttachDatabaseState::Start;
            let error = match conn.attach_database(path.to_str().unwrap(), "aux", &mut state) {
                Err(error) => error,
                Ok(_) => panic!("the connection API must reject ATTACH before opening the file"),
            };
            assert_eq!(
                crate::error::sqlstate(&error),
                SQLSTATE_FEATURE_NOT_SUPPORTED
            );
            assert!(!path.exists());
        }
    }

    #[test]
    fn catalogs_available_in_temporary_databases() {
        let dir = tempdir().unwrap();
        let db = crate::session::open_database_with_io(
            Arc::new(PlatformIO::new().unwrap()),
            dir.path().join("main.db").to_str().unwrap(),
            crate::OpenFlags::default(),
            crate::DatabaseOpts::new(),
        )
        .unwrap();
        for temp_store in ["MEMORY", "FILE"] {
            let temp_conn = connect_with_public(&db);
            temp_conn
                .execute(format!("PRAGMA temp_store = {temp_store}"))
                .unwrap();
            assert_eq!(
                temp_conn
                    .prepare_sqlite("SELECT COUNT(*) FROM temp.pg_am")
                    .unwrap()
                    .run_collect_rows()
                    .unwrap(),
                vec![vec![Value::from_i64(2)]]
            );
        }
    }

    #[test]

    fn test_pg_namespace_query() {
        let temp_dir = tempdir().unwrap();
        let db_path = temp_dir.path().join("test.db");
        let io = Arc::new(PlatformIO::new().unwrap());
        let db = crate::session::open_database_with_io(
            io,
            db_path.to_str().unwrap(),
            crate::OpenFlags::default(),
            crate::DatabaseOpts::new(),
        )
        .unwrap();
        let conn = crate::Connection::connect(&db).unwrap();

        // Query pg_namespace
        let mut stmt = conn.prepare("SELECT * FROM pg_namespace").unwrap();

        let mut found_pg_catalog = false;
        let mut found_public = false;
        let mut found_information_schema = false;

        loop {
            match stmt.step().unwrap() {
                StepResult::Row => {
                    let row = stmt.row().unwrap();
                    if let Value::Text(nspname) = row.get_value(1) {
                        match nspname.value.as_ref() {
                            "pg_catalog" => found_pg_catalog = true,
                            "public" => found_public = true,
                            "information_schema" => found_information_schema = true,
                            _ => {}
                        }
                    }
                }
                StepResult::Done => break,
                _ => {}
            }
        }

        assert!(found_pg_catalog, "pg_catalog namespace not found");
        assert!(found_public, "public namespace not found");
        assert!(
            found_information_schema,
            "information_schema namespace not found"
        );
    }

    #[test]

    fn test_pg_class_lists_user_tables() {
        let temp_dir = tempdir().unwrap();
        let db_path = temp_dir.path().join("test.db");
        let io = Arc::new(PlatformIO::new().unwrap());
        let db = crate::session::open_database_with_io(
            io,
            db_path.to_str().unwrap(),
            crate::OpenFlags::default(),
            crate::DatabaseOpts::new(),
        )
        .unwrap();
        let conn = connect_with_public(&db);

        // Create test tables in SQLite mode (default)
        conn.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
            .unwrap();
        conn.execute("CREATE TABLE products (id INTEGER, title TEXT, price REAL)")
            .unwrap();
        conn.execute("CREATE TABLE orders (id INTEGER, user_id INTEGER, product_id INTEGER)")
            .unwrap();

        drop(conn);
        let conn = crate::Connection::connect(&db).unwrap();

        // Query pg_class for regular tables
        let mut stmt = conn
            .prepare("SELECT relname FROM pg_class WHERE relkind = 'r' AND relnamespace = 2200")
            .unwrap();

        let mut tables = Vec::new();
        loop {
            match stmt.step().unwrap() {
                StepResult::Row => {
                    let row = stmt.row().unwrap();
                    if let Value::Text(relname) = row.get_value(0) {
                        tables.push(relname.to_string());
                    }
                }
                StepResult::Done => break,
                _ => {}
            }
        }

        // Should find our three tables
        assert!(
            tables.contains(&"users".to_string()),
            "users table not found"
        );
        assert!(
            tables.contains(&"products".to_string()),
            "products table not found"
        );
        assert!(
            tables.contains(&"orders".to_string()),
            "orders table not found"
        );
        assert_eq!(tables.len(), 3, "Expected exactly 3 tables");
    }

    #[test]

    fn test_pg_class_table_details() {
        let temp_dir = tempdir().unwrap();
        let db_path = temp_dir.path().join("test.db");
        let io = Arc::new(PlatformIO::new().unwrap());
        let db = crate::session::open_database_with_io(
            io,
            db_path.to_str().unwrap(),
            crate::OpenFlags::default(),
            crate::DatabaseOpts::new(),
        )
        .unwrap();
        let conn = connect_with_public(&db);

        // Create a test table with known columns
        conn.execute("CREATE TABLE test_table (id INTEGER, name TEXT, value REAL)")
            .unwrap();

        drop(conn);
        let conn = crate::Connection::connect(&db).unwrap();

        // Query pg_class for table details
        let mut stmt = conn
            .prepare(
                "SELECT oid, relname, relkind::text, relnatts
             FROM pg_class
             WHERE relname = 'test_table'",
            )
            .unwrap();

        if let StepResult::Row = stmt.step().unwrap() {
            let row = stmt.row().unwrap();
            let oid = if let Value::Numeric(Numeric::Integer(v)) = row.get_value(0) {
                *v
            } else {
                panic!("Expected OID")
            };
            let relname = if let Value::Text(v) = row.get_value(1) {
                v
            } else {
                panic!("Expected relname")
            };
            let relkind = if let Value::Text(v) = row.get_value(2) {
                v
            } else {
                panic!("Expected relkind")
            };
            let relnatts = if let Value::Numeric(Numeric::Integer(v)) = row.get_value(3) {
                *v
            } else {
                panic!("Expected relnatts")
            };

            assert!(oid >= 16384, "OID should be >= 16384 for user tables");
            assert_eq!(relname.value, "test_table", "Table name should match");
            assert_eq!(
                relkind.value, "r",
                "relkind should be 'r' for regular table"
            );
            assert_eq!(relnatts, 3, "Table should have 3 columns");
        } else {
            panic!("test_table not found in pg_class");
        }
    }

    #[test]

    fn test_sqlite_tables_hidden_in_postgres_mode() {
        let temp_dir = tempdir().unwrap();
        let db_path = temp_dir.path().join("test.db");
        let io = Arc::new(PlatformIO::new().unwrap());
        let db = crate::session::open_database_with_io(
            io,
            db_path.to_str().unwrap(),
            crate::OpenFlags::default(),
            crate::DatabaseOpts::new(),
        )
        .unwrap();
        let conn = connect_with_public(&db);

        // Create a test table
        conn.execute("CREATE TABLE test_table (id INTEGER)")
            .unwrap();

        drop(conn);
        let conn = crate::Connection::connect(&db).unwrap();

        // Try to query sqlite_master - should fail
        let result = conn.prepare("SELECT * FROM sqlite_master");
        assert!(
            result.is_err(),
            "sqlite_master should not be accessible in PostgreSQL mode"
        );

        // Try to query sqlite_schema - should also fail
        let result = conn.prepare("SELECT * FROM sqlite_schema");
        assert!(
            result.is_err(),
            "sqlite_schema should not be accessible in PostgreSQL mode"
        );
    }

    /// User-created tables are visible through both the SQLite-side catalog
    /// (`sqlite_master`) on a SQLite-mode connection and the PG-side catalog
    /// (`pg_class`) on a PostgreSQL-mode connection. Each direction uses its
    /// own connection — dialect is fixed per connection and we don't
    /// hot-swap at runtime.
    #[test]
    fn user_table_is_listed_in_dialect_specific_catalog() {
        let temp_dir = tempdir().unwrap();
        let db_path = temp_dir.path().join("test.db");
        let io = Arc::new(PlatformIO::new().unwrap());
        let db = crate::session::open_database_with_io(
            io,
            db_path.to_str().unwrap(),
            crate::OpenFlags::default(),
            crate::DatabaseOpts::new(),
        )
        .unwrap();

        // SQLite-mode connection: sqlite_master sees the user table.
        let sqlite_conn = connect_with_public(&db);
        sqlite_conn
            .execute("CREATE TABLE users (id INTEGER, name TEXT)")
            .unwrap();
        let mut stmt = sqlite_conn
            .prepare_sqlite("SELECT name FROM sqlite_master WHERE type = 'table'")
            .unwrap();
        let mut found = false;
        loop {
            match stmt.step().unwrap() {
                StepResult::Row => {
                    if let Value::Text(name) = stmt.row().unwrap().get_value(0) {
                        if name.value == "__turso_ns2200_users" {
                            found = true;
                        }
                    }
                }
                StepResult::Done => break,
                _ => {}
            }
        }
        assert!(
            found,
            "users table not found in sqlite_master under its mangled name"
        );

        // PostgreSQL-mode connection: pg_class sees the user table.
        let pg_conn = crate::Connection::connect(&db).unwrap();
        let mut stmt = pg_conn
            .prepare("SELECT relname FROM pg_class WHERE relkind = 'r'")
            .unwrap();
        let mut found = false;
        loop {
            match stmt.step().unwrap() {
                StepResult::Row => {
                    if let Value::Text(name) = stmt.row().unwrap().get_value(0) {
                        if name.value == "users" {
                            found = true;
                        }
                    }
                }
                StepResult::Done => break,
                _ => {}
            }
        }
        assert!(found, "users table not found in pg_class");
    }

    #[test]

    fn test_pg_class_with_where_constraints() {
        let temp_dir = tempdir().unwrap();
        let db_path = temp_dir.path().join("test.db");
        let io = Arc::new(PlatformIO::new().unwrap());
        let db = crate::session::open_database_with_io(
            io,
            db_path.to_str().unwrap(),
            crate::OpenFlags::default(),
            crate::DatabaseOpts::new(),
        )
        .unwrap();
        let conn = connect_with_public(&db);

        // Create multiple tables
        conn.execute("CREATE TABLE table1 (id INTEGER)").unwrap();
        conn.execute("CREATE TABLE table2 (id INTEGER, name TEXT)")
            .unwrap();
        conn.execute("CREATE TABLE table3 (id INTEGER, name TEXT, value REAL)")
            .unwrap();

        drop(conn);
        let conn = crate::Connection::connect(&db).unwrap();

        // Test various WHERE clause combinations

        // Test 1: Filter by relkind = 'r'
        let mut stmt = conn
            .prepare("SELECT COUNT(*) FROM pg_class WHERE relkind = 'r' AND relnamespace = 2200")
            .unwrap();
        match stmt.step().unwrap() {
            StepResult::Row => {
                let row = stmt.row().unwrap();
                if let Value::Numeric(Numeric::Integer(count)) = row.get_value(0) {
                    assert_eq!(*count, 3, "Should have 3 regular tables");
                }
            }
            _ => panic!("Expected row from COUNT query"),
        }

        // Test 2: Filter by relnamespace = 2200 (public schema)
        let mut stmt = conn
            .prepare("SELECT COUNT(*) FROM pg_class WHERE relnamespace = 2200")
            .unwrap();
        match stmt.step().unwrap() {
            StepResult::Row => {
                let row = stmt.row().unwrap();
                if let Value::Numeric(Numeric::Integer(count)) = row.get_value(0) {
                    assert_eq!(*count, 3, "Should have 3 tables in public schema");
                }
            }
            _ => panic!("Expected row from COUNT query"),
        }

        // Test 3: Combined filters
        let mut stmt = conn.prepare("SELECT relname FROM pg_class WHERE relkind = 'r' AND relnamespace = 2200 ORDER BY relname").unwrap();
        let mut tables = Vec::new();
        loop {
            match stmt.step().unwrap() {
                StepResult::Row => {
                    let row = stmt.row().unwrap();
                    if let Value::Text(name) = row.get_value(0) {
                        tables.push(name.to_string());
                    }
                }
                StepResult::Done => break,
                _ => {}
            }
        }
        assert_eq!(tables, vec!["table1", "table2", "table3"]);
    }

    #[test]
    fn test_pg_tables_lists_user_tables() {
        let temp_dir = tempdir().unwrap();
        let db_path = temp_dir.path().join("test.db");
        let io = Arc::new(PlatformIO::new().unwrap());
        let db = crate::session::open_database_with_io(
            io,
            db_path.to_str().unwrap(),
            crate::OpenFlags::default(),
            crate::DatabaseOpts::new(),
        )
        .unwrap();
        let conn = connect_with_public(&db);

        // Create test tables
        conn.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
            .unwrap();
        conn.execute("CREATE TABLE orders (id INTEGER, user_id INTEGER)")
            .unwrap();

        drop(conn);
        let conn = crate::Connection::connect(&db).unwrap();

        // Query pg_tables
        let mut stmt = conn
            .prepare("SELECT schemaname, tablename FROM pg_tables WHERE schemaname = 'public'")
            .unwrap();

        let mut tables = Vec::new();
        loop {
            match stmt.step().unwrap() {
                StepResult::Row => {
                    let row = stmt.row().unwrap();
                    if let (Value::Text(schema), Value::Text(name)) =
                        (row.get_value(0), row.get_value(1))
                    {
                        assert_eq!(schema.as_str(), "public");
                        tables.push(name.to_string());
                    }
                }
                StepResult::Done => break,
                _ => {}
            }
        }

        tables.sort();
        assert_eq!(tables, vec!["orders", "users"]);
    }

    #[test]
    fn test_pg_tables_excludes_internal_tables() {
        let temp_dir = tempdir().unwrap();
        let db_path = temp_dir.path().join("test.db");
        let io = Arc::new(PlatformIO::new().unwrap());
        let db = crate::session::open_database_with_io(
            io,
            db_path.to_str().unwrap(),
            crate::OpenFlags::default(),
            crate::DatabaseOpts::new(),
        )
        .unwrap();
        let conn = connect_with_public(&db);

        conn.execute("CREATE TABLE mydata (id INTEGER PRIMARY KEY)")
            .unwrap();

        drop(conn);
        let conn = crate::Connection::connect(&db).unwrap();

        let mut stmt = conn.prepare("SELECT tablename FROM pg_tables").unwrap();

        loop {
            match stmt.step().unwrap() {
                StepResult::Row => {
                    let row = stmt.row().unwrap();
                    if let Value::Text(name) = row.get_value(0) {
                        assert!(
                            !name.as_str().starts_with("sqlite_"),
                            "internal table {} should not appear in pg_tables",
                            name.as_str()
                        );
                    }
                }
                StepResult::Done => break,
                _ => {}
            }
        }
    }
}
