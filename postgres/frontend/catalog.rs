use crate::catalog_columns::{key_columns, key_scan_info, typed_schema, ColumnInput, KeyFilter};
use crate::namespace::acl::role_has_namespace_privilege;
use crate::namespace::namespace_oid;
use crate::roles::predefined::{predefined_role_by_oid, predefined_role_oid, predefined_roles};
use crate::roles::{connection_roles, schema_roles, Role, RoleCatalog};
use crate::typing::Oid;
use rustc_hash::{FxHashMap as HashMap, FxHashSet as HashSet};
use serde::{Deserialize, Serialize};
use std::fmt::{self, Debug, Display, Formatter};
use std::marker::PhantomData;
use std::sync::{Arc, LazyLock};
use turso_core::ast::{self, NullsOrder, SortOrder};
use turso_core::schema::{ColumnTyping, ForeignKeyTargetProblem, RelationKind};
use turso_core::{
    dialect::{
        ClauseKind, DialectTyper, DropColumnInTableForeignKey, ExistsQuery,
        ForeignKeyColumnCountCheck, ForeignKeyOrder, ResultAliases, ScalarFuncContext, StoredNames,
        StoredRewrite, StoredTable, TableChange, Visibility, POSTGRES_TABLE_SQL_PREFIX,
    },
    native_ext::{VirtualTable, VirtualTableCursor, VirtualTableModule},
    schema::{
        BTreeTable, ForeignKey, Index, IndexColumn, Schema, Sequence, Table, UniqueSet,
        AUTOINCREMENT_SEQ_PREFIX,
    },
    security::policy::RowPolicy,
    security::roles::RoleId,
    text_array_literal, walk_expr, Connection, Dialect, DialectChecks, DialectError, Func,
    IOResult, LimboError, NamespaceId, NamespaceRef, OpenOptions, Register, Result, ScalarFunc,
    Value, WalkControl, MAIN_DB_ID,
};
use turso_core::{AnalyzedExpression, Dependent, DependentObject};
use turso_ext::{ConstraintInfo, IndexInfo, OrderByInfo, ResultCode, VTabKind};
use turso_pg_catalog::errcodes::{
    ERRCODE_AMBIGUOUS_COLUMN, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_GROUPING_ERROR,
    ERRCODE_INSUFFICIENT_PRIVILEGE, ERRCODE_INTERNAL_ERROR, ERRCODE_INVALID_COLUMN_REFERENCE,
    ERRCODE_INVALID_FOREIGN_KEY, ERRCODE_UNDEFINED_COLUMN, ERRCODE_UNDEFINED_OBJECT,
    ERRCODE_UNDEFINED_TABLE, ERRCODE_WRONG_OBJECT_TYPE,
};
use turso_pg_catalog::{
    CatalogTable, PgAttrdef, PgClass, PgConstraint, PgDatabase, PgDepend, PgDescription, PgEnum,
    PgIndex, PgInitPrivs, PgNamespace, PgPolicy, PgSequence, PgType,
};
use turso_pg_parser::quote_identifier;
use turso_pg_parser::role_keyword::RoleKeyword;

use crate::error::{not_supported, sql_parse_error, sqlstate_error};
use crate::ruleutils::{print_stored_expression, PrintMode};

use turso_pg_parser::translator::BOOTSTRAP_SUPERUSER_NAME;
pub use turso_pg_parser::translator::{
    is_catalog_relation_name, is_catalog_table_name, is_catalog_view_name,
};

pub(crate) const PG_DATABASE_OWNER_OID: i64 = 6171;
/// The owner of the public schema, which PostgreSQL makes for every database.
/// It is listed in pg_roles but is not a role of the engine.
pub(crate) const PG_DATABASE_OWNER_NAME: &str = "pg_database_owner";

/// The name prefix of a table's automatic indexes.
const PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX: &str = "sqlite_autoindex_";

/// The PostgreSQL dialect: core's `Dialect` and `DialectChecks` for the PostgreSQL frontend.
/// A bound value must already be in the stored form of the parameter's type.
/// [crate::Statement::bind_at] converts client values.
#[derive(Debug, Default)]
pub struct PostgresDialect;

impl Dialect for PostgresDialect {
    fn type_of(
        &self,
        _expr: &turso_core::ast::Expr,
        _typer: &turso_core::dialect::ExprTyper,
    ) -> turso_core::dialect::ExprType {
        unreachable!("the typer decides the type of an expression")
    }

    fn name(&self) -> &'static str {
        "postgres"
    }

    fn format_error(&self, error: LimboError) -> LimboError {
        error
    }

    fn parse(&self, sql: &str) -> Result<(Option<turso_core::ast::Cmd>, usize)> {
        // Only user and frontend SQL comes here. Core parses its own SQLite text with
        // `parse_internal`.
        let parse_result = turso_pg_parser::parse(sql).map_err(sql_parse_error)?;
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
        // The text is a statement, not stored table text.
        let translator = turso_pg_parser::translator::PostgreSQLTranslator::new()
            .with_unique_merged_into_primary_key();
        match translator.translate_with_prereqs(&parse_result) {
            Ok(translated) => Ok((Some(translated.cmd), consumed)),
            Err(error) => Err(sql_parse_error(error)),
        }
    }

    fn parse_internal(&self, sql: &str) -> Result<(Option<turso_core::ast::Cmd>, usize)> {
        let mut parser = turso_parser::parser::Parser::new(sql.as_bytes());
        let mut cmd = parser.next_cmd()?;
        if let Some(turso_core::ast::Cmd::Stmt(stmt)) = &mut cmd {
            crate::role_keywords::restore_in_stmt(stmt)?;
        }
        Ok((cmd, parser.offset()))
    }

    fn compile_trigger_body(
        &self,
        _trigger: &turso_core::schema::Trigger,
        _builder: &mut turso_core::trigger_body::TriggerBodyBuilder<'_>,
    ) -> Result<()> {
        // FIXME(pg-triggers): tursopg refuses CREATE TRIGGER, so a database has no trigger
        // to compile. Calling trigger functions from pg_trigger replaces this.
        Err(LimboError::NotSupported(
            "triggers are not supported".to_string(),
        ))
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

    // Core plans its own statements on SQLite tables with the SQLite dialect: the schema
    // table, the `__turso_internal_*` tables, ALTER TABLE rewrites and sequence state.
    fn get_internal_dialect(&self) -> Arc<dyn Dialect> {
        Arc::new(turso_sqlite::SqliteDialect)
    }

    fn parse_table_sql(&self, schema: &Schema, sql: &str, root_page: i64) -> Result<StoredTable> {
        self.read_stored_table(crate::schema_state::schema_state(schema), sql, root_page)
    }

    fn parse_table_sql_ast(&self, sql: &str) -> Result<turso_core::ast::Stmt> {
        // Schema rows written by internal SQLite paths (e.g. sqlite_sequence)
        // carry no frontend marker and are plain SQLite SQL.
        let Some(raw_sql) = decode_stored_pg_schema_sql(sql) else {
            return turso_core::dialect::parse_table_sql_ast(self, sql);
        };

        let parse_result = turso_pg_parser::parse_stored_table(raw_sql).map_err(sql_parse_error)?;
        let translator = turso_pg_parser::translator::PostgreSQLTranslator::new();
        let stmt = translator
            .translate(&parse_result)
            .map_err(sql_parse_error)?;
        match stmt {
            stmt @ turso_core::ast::Stmt::CreateTable { .. } => Ok(stmt),
            _ => Err(sqlstate_error(
                ERRCODE_INTERNAL_ERROR,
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
        let turso_core::ast::Stmt::CreateTable { tbl_name, .. } = stmt else {
            unreachable!("parse_table_sql_ast returned a non-CREATE TABLE statement");
        };
        if tbl_name.namespace.is_none() {
            return Ok(raw_sql.to_string());
        }
        // FIXME(pg-vacuum): a reopen refuses SQLite text for a table in a schema. Only VACUUM
        // replays a table, and VACUUM is refused. Replaying the PostgreSQL text would fix it.
        Err(sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "replay of a schema-qualified table is not supported",
            None,
        ))
    }

    fn format_table_sql(
        &self,
        input: &str,
        tbl_name: &turso_core::ast::QualifiedName,
        _body: &turso_core::ast::CreateTableBody,
    ) -> Result<String> {
        let sql = turso_pg_parser::name_create_table(input, tbl_name.name.as_str())
            .map_err(sql_parse_error)?;
        Ok(encode_pg_schema_sql(&sql))
    }

    fn format_rewritten_table_sql(&self, stmt: &turso_core::ast::Stmt) -> Result<String> {
        let turso_core::ast::Stmt::CreateTable { tbl_name, body, .. } = stmt else {
            return Err(LimboError::InternalError(
                "format_rewritten_table_sql requires CREATE TABLE".to_string(),
            ));
        };
        if is_engine_name_of_user_table(tbl_name.name.as_str()) {
            // FIXME(pg-search-path): PostgreSQL stores the sequence of `DEFAULT nextval('s')`
            // by oid. Stored text keeps the name, and a later open has no search_path. The session
            // writes sequence oids into the text first, so a name that core bound is refused here.
            return Err(sqlstate_error(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                "a table definition that names a sequence without its schema is not supported",
                None,
            ));
        }
        turso_core::dialect::format_table_sql(tbl_name, body)
    }

    fn qualify_calls_in_ddl(
        &self,
        statement: &str,
        calls: &[turso_core::dialect::CallQualifier],
    ) -> Result<String> {
        // FIXME(pg-catalog): PostgreSQL stores function oids in the expression tree. Here
        // the schema is spliced into the stored statement text instead.
        let written = turso_pg_parser::unqualified_calls_of_table_statement(statement)
            .map_err(sql_parse_error)?;
        let mut splices = Vec::new();
        for call in calls {
            let places = written
                .iter()
                .filter(|written| written.name == call.name && written.args == call.args)
                .map(|written| (written.location, call.schema.as_str()));
            let before = splices.len();
            splices.extend(places);
            assert!(
                splices.len() > before,
                "the statement writes each call that the typer chose a function for: {}",
                call.name
            );
        }
        // Splice from the end, so earlier locations stay valid.
        splices.sort_unstable_by_key(|(location, _)| std::cmp::Reverse(*location));
        Ok(splices
            .into_iter()
            .fold(statement.to_string(), |sql, (location, schema)| {
                turso_pg_parser::qualify_name_at(&sql, location, schema)
            }))
    }

    fn rewrite_stored_table_sql(
        &self,
        sql: &str,
        change: &TableChange<'_>,
    ) -> Result<StoredRewrite> {
        let Some(stored) = decode_stored_pg_schema_sql(sql) else {
            let turso_core::ast::Stmt::CreateTable { tbl_name, .. } =
                turso_core::dialect::parse_table_sql_ast(self, sql)?
            else {
                unreachable!("parse_table_sql_ast returned a non-CREATE TABLE statement");
            };
            reject_engine_text_of_user_table(tbl_name.name.as_str(), sql)?;
            return Ok(StoredRewrite::ByEngine);
        };
        let rewritten = match *change {
            TableChange::Alter {
                names: StoredNames::Bound,
                ..
            } => {
                // FIXME(pg-search-path): as in `format_rewritten_table_sql`, the stored text
                // lacks the sequence's schema. PostgreSQL stores its oid.
                return Err(sqlstate_error(
                    ERRCODE_FEATURE_NOT_SUPPORTED,
                    "ALTER TABLE with an expression that names a sequence without its schema \
                     is not supported",
                    None,
                ));
            }
            // The session wrote `statement` with qualified user types, so the column goes into
            // the stored text as it is.
            TableChange::Alter {
                statement,
                names: StoredNames::AsWritten,
            } => Some(turso_pg_parser::alter_stored_table(stored, statement)),
            TableChange::RenameTable { from, to } => {
                turso_pg_parser::rename_table_in_stored_table(stored, from, to).transpose()
            }
            TableChange::RenameColumn { table, from, to } => {
                turso_pg_parser::rename_column_in_stored_table(stored, table, from, to).transpose()
            }
        };
        let Some(rewritten) = rewritten.transpose().map_err(sql_parse_error)? else {
            return Ok(StoredRewrite::Unchanged);
        };
        Ok(StoredRewrite::Text(encode_pg_schema_sql(&rewritten)))
    }

    fn schema_state_tables(&self) -> &'static [&'static str] {
        crate::schema_state::RECOVERED_TABLES
    }

    fn apply_schema_state_rows(
        &self,
        schema: &mut Schema,
        rows: &[turso_core::dialect::SchemaStateRow],
    ) -> Result<()> {
        crate::schema_state::apply_recovered_rows(schema, rows)
    }

    fn format_index_sql(
        &self,
        index: &turso_core::dialect::CreateIndex<'_>,
        engine_sql: String,
        idx_name: &ast::Name,
        tbl_name: &ast::Name,
    ) -> Result<String> {
        // FIXME(pg-catalog): an index with an expression or predicate keeps its statement
        // text, because the PostgreSQL parser cannot read back core's printed form.
        // A stored typed expression tree would replace both text forms.
        if !index.index.has_expressions() {
            return Ok(engine_sql);
        }
        let sql =
            turso_pg_parser::name_stored_index(index.input, idx_name.as_str(), tbl_name.as_str())
                .map_err(sql_parse_error)?;
        Ok(encode_pg_schema_sql(&sql))
    }

    fn parse_index_sql(&self, sql: &str) -> Result<Option<ast::Cmd>> {
        let Some(stored) = decode_stored_pg_schema_sql(sql) else {
            let cmd = turso_core::dialect::parse_statement(self, sql)?;
            if let Some(ast::Cmd::Stmt(ast::Stmt::CreateIndex {
                tbl_name,
                columns,
                where_clause,
                ..
            })) = &cmd
            {
                // The SQLite parser read `sql`. It reads a plain column name as PostgreSQL does,
                // but no other expression, so SQLite text of a user index with one is refused.
                let has_expressions = where_clause.is_some()
                    || columns.iter().any(|column| {
                        !matches!(
                            *column.expr,
                            ast::Expr::Id(_)
                                | ast::Expr::Qualified(..)
                                | ast::Expr::DoublyQualified(..)
                        )
                    });
                if has_expressions {
                    reject_engine_text_of_user_table(tbl_name.as_str(), sql)?;
                }
            }
            return Ok(cmd);
        };
        // FIXME(pg-catalog): PostgreSQL stores the analyzed index expressions with oids.
        // Here each load binds the text again, so a better-matching function created later
        // could change it. CREATE FUNCTION refuses such overloads, so this cannot happen yet.
        let parsed = turso_pg_parser::parse_stored_index(stored).map_err(sql_parse_error)?;
        turso_pg_parser::translator::PostgreSQLTranslator::new()
            .translate(&parsed)
            .map(|stmt| Some(ast::Cmd::Stmt(stmt)))
            .map_err(sql_parse_error)
    }

    fn rewrite_stored_index_sql(
        &self,
        sql: &str,
        change: &TableChange<'_>,
    ) -> Result<StoredRewrite> {
        // SQLite text has only column names ([`Dialect::parse_index_sql`]), which core
        // renames.
        let Some(stored) = decode_stored_pg_schema_sql(sql) else {
            return Ok(StoredRewrite::ByEngine);
        };
        // FIXME(pg-catalog): PostgreSQL names columns by number, so a rename changes no
        // expression. Here a rename edits the parsed tree of the stored text.
        let rewritten = match *change {
            TableChange::RenameTable { from, to } => {
                turso_pg_parser::rename_table_in_stored_index(stored, from, to)
            }
            TableChange::RenameColumn { table, from, to } => {
                turso_pg_parser::rename_column_in_stored_index(stored, table, from, to)
            }
            TableChange::Alter { .. } => {
                unreachable!("the engine changes the text of an index only for a rename")
            }
        };
        let Some(rewritten) = rewritten.map_err(sql_parse_error)? else {
            return Ok(StoredRewrite::Unchanged);
        };
        let rewritten = encode_pg_schema_sql(&rewritten);
        // A later open reads the index from this text. If it fails, the statement fails.
        self.parse_index_sql(&rewritten)?;
        Ok(StoredRewrite::Text(rewritten))
    }

    fn schema_builder(&self) -> Result<turso_core::schema::SchemaBuilder> {
        // No PostgreSQL types go into the schema. They are pg_type rows, which the typer reads.
        turso_core::schema::builtin::schema_builder(self.ident_rules())
    }

    fn register_native_extensions(&self, options: OpenOptions) -> OpenOptions {
        register_catalog_modules(options)
    }

    fn engine_table_modules(&self) -> turso_core::dialect::EngineTableModules {
        turso_core::dialect::EngineTableModules::None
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
        // Core calls this only for a word that `is_value_keyword` accepted.
        let keyword = RoleKeyword::from_word(name)
            .unwrap_or_else(|| panic!("{name} is not a value keyword of PostgreSQL"));
        Ok(Value::build_text(
            crate::catalog_functions::role_keyword_name(conn, keyword)?,
        ))
    }

    fn is_value_keyword(&self, word: &str) -> bool {
        RoleKeyword::from_word(word).is_some()
    }

    /// False: the typer makes literal constants, so the translator writes no cast.
    fn is_constant_that_cannot_fail(&self, _expr: &ast::Expr) -> bool {
        false
    }

    /// None: the typer chooses each call's function from pg_proc.
    fn resolve_function(&self, _name: &str, _arg_count: usize) -> Result<Option<Func>> {
        Ok(None)
    }

    fn resolve_sql_function(
        &self,
        scope: &turso_core::FunctionScope<'_>,
        name: &str,
        argument_count: usize,
    ) -> Result<Option<turso_core::SqlFunction>> {
        crate::sql_functions::resolve_sql_function(scope, name, argument_count)
    }

    fn call_scalar(
        &self,
        context: &ScalarFuncContext<'_>,
        func: &ScalarFunc,
        args: &[Register],
    ) -> Result<Value> {
        match func {
            // Core's typed setval code checks the value with this function.
            ScalarFunc::SetVal => turso_core::dialect::call_builtin_scalar(context, func, args),
            _ => unreachable!(
                "the typer decides the function of a call, and the implementation of its pg_proc row runs it"
            ),
        }
    }

    fn core_checks_check_constraint_types(&self) -> bool {
        false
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
            // In a typed statement, a cast is a Relabel, CoerceViaIo, ArrayCoerce,
            // CoerceToDomain, or a Func on its first argument. The typer can add casts too.
            ast::Expr::Typed(typed) => match typed.as_ref() {
                ast::Typed::Relabel { arg, .. }
                | ast::Typed::CoerceViaIo { arg, .. }
                | ast::Typed::ArrayCoerce { arg, .. }
                | ast::Typed::Collate { arg, .. }
                | ast::Typed::CoerceToDomain { arg, .. } => name_from(arg),
                ast::Typed::Func { args, .. } => name_from(args.first()?),
                ast::Typed::Case {
                    default: Some(default),
                    ..
                } => name_from(default),
                ast::Typed::SubscriptingRef { container, .. } => name_from(container),
                _ => None,
            },
            ast::Expr::SubqueryResult {
                subquery_id,
                lhs: None,
                query_type: ast::SubqueryType::RowValue { .. },
                ..
            } => first_column_name(*subquery_id),
            ast::Expr::Cast { expr, .. } | ast::Expr::Collate(expr, _) => name_from(expr),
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
                ClauseKind::Where | ClauseKind::On | ClauseKind::Having => ResultAliases::None,
            },
            enclosing_queries: true,
        }
    }

    fn cte_body_sees_queries_around_its_use(&self) -> bool {
        false
    }

    fn plain_with_query_sees_itself_and_later_queries(&self) -> bool {
        false
    }

    fn compound_order_by_terms(&self) -> turso_core::dialect::CompoundOrderByTerms {
        turso_core::dialect::CompoundOrderByTerms::FirstArmName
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
        // aggregates or what its LIMIT is, so the target list may be kept. PostgreSQL's parse
        // analysis checks the whole target list before its planner drops it.
        let aggregates_or_windows = aggregates_or_windows.unwrap_or(true);
        let limit_not_positive_constant = limit_not_positive_constant.unwrap_or(true);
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

    // PostgreSQL's transformUpdateStmt binds WHERE first, then RETURNING, then SET.
    fn update_clause_order(&self) -> [turso_core::dialect::UpdateClause; 3] {
        use turso_core::dialect::UpdateClause::*;
        [Where, Returning, Set]
    }

    fn having_makes_query_grouped(&self) -> bool {
        true
    }

    fn binds_names_at_create(&self) -> bool {
        true
    }

    fn binds_stored_expressions_after_load_steps(&self) -> bool {
        true
    }

    // FIXME(pg-search-path): a load binds stored text without a session's search_path,
    // so an unqualified name that the statement found is missing (for example a
    // sequence in a function body). Internal errors stay schema load errors.
    fn stored_expression_bind_failure(
        &self,
        cause: &LimboError,
        malformed: LimboError,
    ) -> LimboError {
        // FIXME(pg-engine-errors): `sqlstate` falls back to XX000 for some variants. Match
        // on `LimboError` variants once it has no default.
        if crate::error::sqlstate(cause).starts_with("XX") {
            return malformed;
        }
        let malformed = match malformed {
            LimboError::Corrupt(message) => message,
            error => error.to_string(),
        };
        LimboError::NotSupported(format!(
            "a change after which a stored expression of a table cannot be bound is not \
             supported: {malformed}"
        ))
    }

    fn refusal_error(&self, refusal: turso_core::dialect::Refusal<'_>) -> LimboError {
        crate::refusal::refusal_error(refusal)
    }

    // `oid` is not a rowid name either. User tables have no `oid` column since PostgreSQL
    // 12, so `SELECT oid FROM t` fails with 42703.
    fn row_id_names(&self) -> &'static [&'static str] {
        &[]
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

    // FIXME(pg-triggers): PostgreSQL's FK triggers act only when the key's stored bytes
    // change (RI_FKey_pk_upd_check_required). Core compares the keys as records.
    // A port of those triggers would replace this.
    fn referenced_key_change(&self) -> turso_core::dialect::ReferencedKeyChange {
        turso_core::dialect::ReferencedKeyChange::OtherStoredBytes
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

    // FIXME(pg-catalog): the expression is untyped, so the regclass constant is found by
    // its form. PostgreSQL uses the typed expression (recordDependencyOnExpr).
    fn sequence_named_by<'a>(
        &self,
        argument: &'a ast::Expr,
    ) -> Option<turso_core::dialect::SequenceArgument<'a>> {
        use turso_core::dialect::SequenceArgument;
        match argument {
            ast::Expr::Literal(ast::Literal::String(text)) => Some(SequenceArgument::Name(text)),
            // `'name'::regclass`. A stored definition holds the oid instead of the name.
            ast::Expr::Cast {
                expr,
                type_name: Some(type_name),
            } if type_name.name.eq_ignore_ascii_case("regclass") => {
                let ast::Expr::Literal(ast::Literal::String(text)) = expr.as_ref() else {
                    return None;
                };
                // The AST keeps the string's quotes. An oid's text has none.
                let oid = text
                    .strip_prefix('\'')
                    .and_then(|text| text.strip_suffix('\''))
                    .and_then(|text| text.parse::<u32>().ok());
                Some(match oid {
                    Some(oid) => SequenceArgument::Value(ast::Datum::Integer(i64::from(oid))),
                    None => SequenceArgument::Name(text),
                })
            }
            _ => None,
        }
    }

    fn boolean_value_evaluation(&self) -> turso_core::dialect::BooleanEvaluation {
        turso_core::dialect::BooleanEvaluation::StopWhenDecided
    }

    fn limit_offset_evaluation(&self) -> turso_core::dialect::LimitOffsetEvaluation {
        turso_core::dialect::LimitOffsetEvaluation::ByDialect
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

    fn write_array_blob_element(&self, _out: &mut String, _blob: &[u8]) {
        unreachable!("the output function of the type of an array writes its text")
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

    fn primary_key_implies_not_null(&self) -> bool {
        true
    }

    // FIXME(pg-identifiers): PostgreSQL fires the triggers of an event in the
    // byte order of their names: `tgname` has the collation C, so `"B"` and
    // `"Z_"` run before `a`. The schema keeps a quoted name of tursopg in
    // lowercase, so `"B"` runs after `a`. A schema that keeps the case of a
    // quoted name, as PostgreSQL does, makes this order the same.
    fn fires_triggers_in_name_order(&self) -> bool {
        true
    }

    /// CREATE TABLE AS gives each column its result column's type, as PostgreSQL does.
    fn ctas_declares_registered_types(&self) -> bool {
        true
    }
    fn drop_column_in_table_foreign_key(&self) -> DropColumnInTableForeignKey {
        DropColumnInTableForeignKey::DropConstraint
    }

    fn foreign_key_column_count_check(&self) -> ForeignKeyColumnCountCheck {
        ForeignKeyColumnCountCheck::AfterTargetLookup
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

    fn checks(&self) -> &dyn DialectChecks {
        self
    }

    /// The typer of `schema`'s frontend state, or the built-in typer before that state loads.
    // Workaround: the built-in typer has no user types, so StoredTable::Wait delays tables
    // that use them.
    // FIXME(pg-schema-load): a fixed load order would load the state first.
    fn typer<'a>(&'a self, schema: Option<&'a Schema>) -> Option<&'a dyn DialectTyper> {
        Some(match schema.and_then(crate::schema_state::schema_state) {
            Some(state) => state.typer(),
            None => crate::typer::PgTyper::of_no_database(),
        })
    }
}

impl PostgresDialect {
    /// Builds the table from its stored CREATE TABLE text `sql`. Without `state`, a table
    /// with a column of a user type returns [StoredTable::Wait].
    fn read_stored_table(
        &self,
        state: Option<&crate::schema_state::SchemaState>,
        sql: &str,
        root_page: i64,
    ) -> Result<StoredTable> {
        // Rows that internal SQLite paths write (sqlite_sequence) have no marker.
        let Some(raw_sql) = decode_stored_pg_schema_sql(sql) else {
            let turso_core::ast::Stmt::CreateTable { tbl_name, body, .. } =
                turso_core::dialect::parse_table_sql_ast(self, sql)?
            else {
                unreachable!("parse_table_sql_ast returned a non-CREATE TABLE statement");
            };
            reject_engine_text_of_user_table(tbl_name.name.as_str(), sql)?;
            // A SQLite table, with SQLite types.
            let table = BTreeTable::from_create_table_ast(
                &tbl_name,
                &body,
                root_page,
                true,
                self.ident_rules(),
                ColumnTyping {
                    typer: None,
                    search_order: &[],
                    usage_role: &turso_core::UsageRole::none(),
                    primary_key_implies_not_null: false,
                },
            )?;
            if !table.has_rowid {
                return Err(sqlstate_error(
                    ERRCODE_FEATURE_NOT_SUPPORTED,
                    format!(
                        "PostgreSQL does not support WITHOUT ROWID table '{}'",
                        table.name.key()
                    ),
                    None,
                ));
            }
            return Ok(StoredTable::Table(Box::new(table)));
        };
        let parse_result = turso_pg_parser::parse_stored_table(raw_sql).map_err(sql_parse_error)?;
        let translator = turso_pg_parser::translator::PostgreSQLTranslator::new();
        let stmt = translator
            .translate(&parse_result)
            .map_err(sql_parse_error)?;
        match stmt {
            turso_core::ast::Stmt::CreateTable { tbl_name, body, .. } => {
                let typer: &dyn DialectTyper = match state {
                    Some(state) => state.typer(),
                    // Workaround: part of StoredTable::Wait. A table with only pg_catalog
                    // types can use the built-in typer. FIXME(pg-schema-load): deleted with it.
                    None if !names_a_type_of_a_user(&body) => {
                        crate::typer::PgTyper::of_no_database()
                    }
                    // Workaround: StoredTable::Wait. User types are in catalog tables that
                    // load later. FIXME(pg-schema-load): deleted with it.
                    None => return Ok(StoredTable::Wait),
                };
                let mut table = BTreeTable::from_create_table_ast(
                    &tbl_name,
                    &body,
                    root_page,
                    true,
                    self.ident_rules(),
                    // The stored definition has no session. It qualifies every type
                    // outside pg_catalog.
                    ColumnTyping {
                        typer: Some(typer),
                        search_order: &[],
                        usage_role: &turso_core::UsageRole::none(),
                        primary_key_implies_not_null: self.primary_key_implies_not_null(),
                    },
                )?;
                // ALTER TABLE edits this text, not a print of the table.
                table.dialect_sql = Some(sql.into());
                Ok(StoredTable::Table(Box::new(table)))
            }
            _ => Err(sqlstate_error(
                ERRCODE_INTERNAL_ERROR,
                "expected CREATE TABLE statement",
                None,
            )),
        }
    }
}

impl DialectChecks for PostgresDialect {
    fn check_recursive_term(&self, term: turso_core::dialect::RecursiveTerm) -> Result<()> {
        let not_supported =
            |what: &str| Err(turso_core::LimboError::NotSupported(what.to_string()));
        if term.set_operation {
            // FIXME(pg-recursive-union): core runs each SELECT of a set-operation recursive
            // term once per queued row. PostgreSQL runs the set operation on the whole step.
            return not_supported("a recursive query whose recursive term is a set operation");
        }
        if term.aggregates {
            // PostgreSQL fails with 42P19 here (parseCheckAggregates in parse_agg.c).
            return Err(sqlstate_error(
                turso_pg_catalog::errcodes::ERRCODE_INVALID_RECURSION,
                "aggregate functions are not allowed in a recursive query's recursive term",
                None,
            ));
        }
        if term.distinct {
            // FIXME(pg-recursive-union): core runs the recursive term once per queued row, so
            // DISTINCT sees one row. In PostgreSQL it sees the whole step.
            return not_supported("DISTINCT in the recursive term of a recursive query");
        }
        if term.group_by || term.window {
            // FIXME(pg-recursive-union): same cause for GROUP BY and window functions.
            return not_supported(
                "GROUP BY or a window function in the recursive term of a recursive query",
            );
        }
        Ok(())
    }

    // PostgreSQL checks this in cookDefault, ComputeIndexAttrs and CheckPredicate. It
    // accepts a CHECK or policy that is not immutable: `CHECK (a < now())` works.
    fn check_schema_expression_is_immutable(
        &self,
        kind: turso_core::dialect::SelfReference,
        calls_not_immutable: &dyn Fn() -> Result<bool>,
    ) -> Result<()> {
        use turso_core::dialect::SelfReference;
        let message = match kind {
            SelfReference::GeneratedColumn => "generation expression is not immutable",
            SelfReference::IndexExpression => {
                "functions in index expression must be marked IMMUTABLE"
            }
            SelfReference::PartialIndexWhere => {
                "functions in index predicate must be marked IMMUTABLE"
            }
            SelfReference::Check | SelfReference::RowSecurityPolicy => return Ok(()),
        };
        if calls_not_immutable()? {
            return Err(sqlstate_error(
                turso_pg_catalog::errcodes::ERRCODE_INVALID_OBJECT_DEFINITION,
                message,
                None,
            ));
        }
        Ok(())
    }

    // The typer gives a column its array type.
    fn check_array_column_type(&self) -> Result<()> {
        Ok(())
    }

    // The typer refuses a type name that pg_type does not have (42704).
    fn check_column_type(
        &self,
        _column: &ast::ColumnDefinition,
        _table_name: &str,
        _is_strict: bool,
    ) -> Result<()> {
        Ok(())
    }

    // FIXME(pg-typer-hooks): PostgreSQL accepts `SELECT last_value FROM s`. Core reads sequence
    // state into untyped registers. Typed constants or a scan of the sequence would replace this.
    fn check_reads_sequence_as_relation(&self) -> Result<()> {
        Err(turso_core::LimboError::NotSupported(
            "reading a sequence as a relation is not supported".to_string(),
        ))
    }

    // FIXME(pg-opfamily): a WITHOUT ROWID table orders rows by SQLite comparison, not
    // by opclass. PostgreSQL has no such tables, and the parser writes none.
    fn check_without_rowid_table(&self) -> Result<()> {
        Err(turso_core::LimboError::NotSupported(
            "a WITHOUT ROWID table".to_string(),
        ))
    }

    fn check_collate_clause(&self, place: turso_core::dialect::CollatePlace) -> Result<()> {
        use turso_core::dialect::CollatePlace;
        Err(turso_core::LimboError::NotSupported(
            match place {
                // FIXME(pg-collation): PostgreSQL accepts `CREATE INDEX ON t (a COLLATE "C")`
                // (pg_index.indcollation). Here a key has only its column's collation.
                CollatePlace::IndexKey => "COLLATE in an index key",
                // PostgreSQL's grammar has no COLLATE in a constraint key, so this cannot happen.
                CollatePlace::ConstraintKey => "COLLATE in the key of a constraint",
                // A set operation's ORDER BY takes only result column names or positions
                // (CompoundOrderByTerms::FirstArmName), so this cannot happen.
                CollatePlace::CompoundOrderBy => "COLLATE in the ORDER BY of a set operation",
            }
            .to_string(),
        ))
    }

    // check_ungrouped_columns_walker of parse_agg.c.
    fn check_ungrouped_columns<'a>(
        &self,
        first_ungrouped: &dyn Fn() -> Result<Option<turso_core::dialect::UngroupedColumn<'a>>>,
    ) -> Result<()> {
        let Some(turso_core::dialect::UngroupedColumn {
            table,
            column,
            from_outer_query,
            primary_key_is_grouped,
        }) = first_ungrouped()?
        else {
            return Ok(());
        };
        if primary_key_is_grouped {
            // FIXME(pg-functional-dependency): `SELECT b FROM t GROUP BY id` works in PostgreSQL
            // when `id` is the primary key (check_functional_grouping), with view dependencies.
            return Err(turso_core::LimboError::NotSupported(
                "a column that depends on the grouped primary key of its table is not supported"
                    .to_string(),
            ));
        }
        let message = if from_outer_query {
            format!("subquery uses ungrouped column \"{table}.{column}\" from outer query")
        } else {
            format!(
                "column \"{table}.{column}\" must appear in the GROUP BY clause or be used in an aggregate function"
            )
        };
        Err(sqlstate_error(ERRCODE_GROUPING_ERROR, message, None))
    }

    fn validate_attach(&self) -> Result<()> {
        Err(sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "ATTACH and DETACH are not supported by the PostgreSQL frontend",
            None,
        ))
    }

    fn check_reprepared_parameters(
        &self,
        old: Option<&[ast::DialectType]>,
        new: Option<&[ast::DialectType]>,
    ) -> Result<()> {
        if old == new {
            return Ok(());
        }
        // FIXME(pg-plancache): PostgreSQL replans with the parameter types fixed. Core
        // retypes from scratch, and old bound values have the old types' stored form.
        Err(sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "a change of the schema gives a parameter of a prepared statement another type, which is not supported",
            None,
        ))
    }

    fn check_capture_data_changes(&self) -> Result<()> {
        Err(crate::error::not_supported("capture_data_changes"))
    }

    // FIXME(pg-storage-names): core reserves the prefixes sqlite_ and __turso_.
    // PostgreSQL accepts `CREATE TABLE sqlite_x (a int)`.
    fn check_reserved_object_name(&self, name: &str) -> Result<()> {
        Err(sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!(
                "the name \"{name}\" is not supported: tursopg keeps the name prefixes \
                 sqlite_ and __turso_ for its own objects"
            ),
            None,
        ))
    }

    // The typer refuses a declared type that pg_type does not have.
    fn check_declared_parameter_type(
        &self,
        _schema: &Schema,
        _parameter: &ast::Parameter,
        _ty: &ast::Type,
    ) -> Result<()> {
        Ok(())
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
                ERRCODE_UNDEFINED_TABLE,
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
                    ERRCODE_INSUFFICIENT_PRIVILEGE,
                    format!("permission denied: \"{table}\" is a system catalog"),
                    None,
                )
            }
            ForeignKeyTargetProblem::ViewOrSequence { relation }
            | ForeignKeyTargetProblem::VirtualTable { table: relation } => sqlstate_error(
                ERRCODE_WRONG_OBJECT_TYPE,
                format!("referenced relation \"{relation}\" is not a table"),
                None,
            ),
            // PostgreSQL fails to open an index as a table before it checks
            // the relation kind.
            ForeignKeyTargetProblem::Index { index } => sqlstate_error(
                ERRCODE_WRONG_OBJECT_TYPE,
                format!("cannot open relation \"{index}\""),
                Some("This operation is not supported for indexes.".to_owned()),
            ),
            ForeignKeyTargetProblem::NoPrimaryKey { table } => sqlstate_error(
                ERRCODE_UNDEFINED_OBJECT,
                format!("there is no primary key for referenced table \"{table}\""),
                None,
            ),
            ForeignKeyTargetProblem::MissingColumn { column } => sqlstate_error(
                ERRCODE_UNDEFINED_COLUMN,
                format!("column \"{column}\" referenced in foreign key constraint does not exist"),
                None,
            ),
            ForeignKeyTargetProblem::RepeatedColumn => sqlstate_error(
                ERRCODE_INVALID_FOREIGN_KEY,
                "foreign key referenced-columns list must not contain duplicates",
                None,
            ),
            ForeignKeyTargetProblem::ColumnCountMismatch => sqlstate_error(
                ERRCODE_INVALID_FOREIGN_KEY,
                "number of referencing and referenced columns for foreign key disagree",
                None,
            ),
            ForeignKeyTargetProblem::ColumnsInOtherOrder { table } => not_supported(format!(
                "a foreign key that references the columns of a unique constraint of table \"{table}\" in another order than the constraint"
            )),
            ForeignKeyTargetProblem::NoMatchingUniqueKey { table } => sqlstate_error(
                ERRCODE_INVALID_FOREIGN_KEY,
                format!(
                    "there is no unique constraint matching given keys for referenced table \"{table}\""
                ),
                None,
            ),
        })
    }

    fn check_join_using_column(
        &self,
        column: &str,
        side_with_name_twice: &dyn Fn() -> Option<turso_core::dialect::JoinSide>,
    ) -> Result<()> {
        let side = match side_with_name_twice() {
            None => return Ok(()),
            Some(turso_core::dialect::JoinSide::Left) => "left",
            Some(turso_core::dialect::JoinSide::Right) => "right",
        };
        Err(sqlstate_error(
            ERRCODE_AMBIGUOUS_COLUMN,
            format!("common column name \"{column}\" appears more than once in {side} table"),
            None,
        ))
    }

    fn check_qualified_name_in_schema_expression(&self, _place: &str) -> Result<()> {
        Ok(())
    }

    fn check_conflict_target_predicate(&self) -> Result<()> {
        // FIXME(pg-predtest): PostgreSQL matches a partial unique index when the target's
        // WHERE implies it (predtest.c). This frontend can only compare them as written.
        Err(sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "an ON CONFLICT target whose WHERE is not the WHERE of a partial unique index with its keys is not supported",
            None,
        ))
    }

    fn check_returning_subquery_reads_target(&self, table: &str) -> Result<()> {
        // FIXME(pg-snapshot): PostgreSQL's RETURNING subquery sees the table before the
        // statement. Core's subquery sees each write.
        Err(sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!("a subquery in RETURNING that reads the table \"{table}\" of the statement is not supported"),
            None,
        ))
    }

    fn check_returning_names_from_table(
        &self,
        binds_with_from: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()> {
        // A list that does not bind with the FROM tables either gets that bind's error.
        binds_with_from()?;
        // FIXME(pg-update-from-returning): core keeps only the target row for RETURNING,
        // not the joined FROM rows.
        Err(sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "RETURNING a column of a table of FROM in UPDATE is not supported",
            None,
        ))
    }

    fn check_cte_column_names(
        &self,
        cte: &str,
        columns: usize,
        names: usize,
        _recursive: bool,
    ) -> Result<()> {
        // analyzeCTETargetList. Unnamed columns keep the query's names.
        if names <= columns {
            return Ok(());
        }
        Err(sqlstate_error(
            ERRCODE_INVALID_COLUMN_REFERENCE,
            format!("WITH query \"{cte}\" has {columns} columns available but {names} columns specified"),
            None,
        ))
    }

    fn check_row_count_column(
        &self,
        clause: &str,
        column: &mut dyn FnMut() -> Result<turso_core::dialect::RowCountColumn>,
    ) -> Result<()> {
        match column()? {
            turso_core::dialect::RowCountColumn::OfQuery => Err(sqlstate_error(
                ERRCODE_INVALID_COLUMN_REFERENCE,
                format!("argument of {clause} must not contain variables"),
                None,
            )),
            // FIXME(pg-correlated-limit): PostgreSQL's LIMIT and OFFSET can read an outer
            // column and are computed per outer row. Core binds them with no tables, once.
            turso_core::dialect::RowCountColumn::OfEnclosingQuery => Err(sqlstate_error(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                format!("a column of an enclosing query in {clause} is not supported"),
                None,
            )),
        }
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
            code: ERRCODE_FEATURE_NOT_SUPPORTED,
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

        let index_oid = stored_relation_oid(schema, namespace, index.name.as_str());
        let (depending, others): (Vec<_>, Vec<_>) = referencing.into_iter().partition(|key| {
            let used = crate::constraints::foreign_key_index_oid(
                schema,
                key.child_namespace,
                key.child,
                key.fk,
            );
            used.is_some() && used == index_oid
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
            ERRCODE_FEATURE_NOT_SUPPORTED,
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
                ERRCODE_FEATURE_NOT_SUPPORTED,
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

    fn check_insert_value_count(
        &self,
        _table: &turso_core::schema::Table,
        targets: turso_core::dialect::InsertTargets,
        columns: usize,
        values: usize,
    ) -> Result<()> {
        crate::refusal::check_insert_value_count(targets, columns, values)
    }

    fn check_names_stored_root_table(
        &self,
        namespace: Option<&str>,
        table: &str,
        is_stored_root_table: &dyn Fn() -> bool,
    ) -> Result<()> {
        if !is_stored_root_table() {
            return Ok(());
        }
        // FIXME(pg-catalog): core's schema table and internal tables are not
        // PostgreSQL relations, so a stored table in the root namespace without a catalog
        // overlay is refused. A pg_class lookup would replace this.
        let relation = match namespace {
            // The parser maps pg_catalog and information_schema to `main` and refuses `main`,
            // so the error says pg_catalog.
            Some("main") => format!("pg_catalog.{table}"),
            Some(namespace) => format!("{namespace}.{table}"),
            None => table.to_owned(),
        };
        Err(sqlstate_error(
            ERRCODE_UNDEFINED_TABLE,
            format!("relation \"{relation}\" does not exist"),
            None,
        ))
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
                key.constraint_name()
            )
        })
        .collect()
}

fn encode_pg_schema_sql(sql: &str) -> String {
    format!("{POSTGRES_TABLE_SQL_PREFIX}{sql}")
}

pub(crate) fn decode_stored_pg_schema_sql(sql: &str) -> Option<&str> {
    sql.strip_prefix(POSTGRES_TABLE_SQL_PREFIX)
}

/// Refuses SQLite text as the stored text of a user table. User tables are always
/// stored as marked PostgreSQL text.
fn reject_engine_text_of_user_table(name: &str, sql: &str) -> Result<()> {
    if is_engine_name_of_user_table(name) {
        return Err(LimboError::Corrupt(format!(
            "the stored definition of table {name} is not PostgreSQL text: {sql}"
        )));
    }
    Ok(())
}

/// True when the stored table name `name` has a schema prefix, as `__turso_ns2200_t` has.
// FIXME(pg-catalog): a temporary table is in no engine namespace, so its name does
// not say that a user made it.
fn is_engine_name_of_user_table(name: &str) -> bool {
    turso_core::namespace::demangle_name(true, name).0 != NamespaceId::ROOT
}

/// Whether a column of `body` has a type outside pg_catalog.
fn names_a_type_of_a_user(body: &ast::CreateTableBody) -> bool {
    table_columns(body).iter().any(|column| {
        column
            .col_type
            .as_ref()
            .and_then(|ty| ty.namespace.as_deref())
            .is_some_and(|namespace| namespace != "pg_catalog")
    })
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
pub(crate) fn schema_name_of(schema: &Schema, namespace: NamespaceId) -> &str {
    schema.namespace_name(namespace).unwrap_or("")
}

/// Whether `name` is a table that the engine or this frontend owns, rather
/// than the user.
pub(crate) fn is_system_table_name(name: &str) -> bool {
    ["sqlite_", "pg_", "pragma_", "json_", "__turso_internal_"]
        .iter()
        .any(|prefix| name.starts_with(prefix))
}

/// The oid from the stored class row. None when `name` is not a relation of `namespace`.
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

/// The oid of a relation in core's schema. Every such relation has a class
/// row, because a database whose relations predate the catalog is refused.
fn relation_oid(schema: &Schema, namespace: NamespaceId, name: &str) -> i64 {
    stored_relation_oid(schema, namespace, name).expect("each relation has a class row")
}

/// The name of the role that owns relation `name`, for the owner columns of
/// the information views, such as `pg_tables.tableowner`.
fn relation_owner_name(
    conn: &Connection,
    schema: &Schema,
    namespace: NamespaceId,
    name: &str,
) -> String {
    let owner = crate::classes::relation_owner(schema, namespace, name)
        .expect("each relation has a class row");
    // pg_get_userbyid returns this text for an oid that no role has.
    postgres_roles(&connection_roles(conn))
        .find(|role| role.id == owner)
        .map_or_else(
            || format!("unknown (OID={})", role_oid(owner)),
            |role| role.name,
        )
}

/// The user tables with their oids, sorted like [`user_tables_sorted`].
fn user_tables_with_oids(schema: &Schema) -> Vec<(NamespaceId, String, &Arc<Table>, i64)> {
    user_tables_sorted(schema)
        .into_iter()
        .map(|(namespace, name, table)| {
            let oid = relation_oid(schema, namespace, &name);
            (namespace, name, table, oid)
        })
        .collect()
}

/// The oid of the PostgreSQL catalog `name`, from the catalogs of
/// turso_pg_catalog, for a catalog that pg_class does not list.
pub(crate) fn catalog_oid_by_name(name: &str) -> Option<i64> {
    turso_pg_catalog::BUILTIN_CATALOGS
        .iter()
        .find(|catalog| catalog.name == name)
        .map(|catalog| i64::from(catalog.oid))
}

/// The name of the PostgreSQL catalog with the oid `oid`.
pub(crate) fn catalog_name_by_oid(oid: i64) -> Option<&'static str> {
    turso_pg_catalog::BUILTIN_CATALOGS
        .iter()
        .find(|catalog| i64::from(catalog.oid) == oid)
        .map(|catalog| catalog.name)
}

// The catalogs and system views whose rows are built on each read, with their
// pg_class identity. Checked against PostgreSQL 18 after initdb.
macro_rules! snapshot_catalogs {
    ($(($oid:expr, $name:literal, $table:ident, $kind:ident, $shared:expr)),* $(,)?) => {
        $(impl $table {
            const CATALOG_OID: i64 = $oid;
        })*

        const SNAPSHOT_CATALOGS: &[(i64, &str, RelationKind, bool)] = &[
            $(($table::CATALOG_OID, $name, RelationKind::$kind, $shared),)*
        ];

        fn register_snapshot_catalogs(mut options: OpenOptions) -> OpenOptions {
            $(options = options.native_module(
                $name, VTabKind::TableValuedFunction, SnapshotCatalog::<$table>::new()
            );)*
            options
        }
    };
}

snapshot_catalogs! {
    (1249, "pg_attribute", PgAttributeTable, Table, false),
    (1261, "pg_auth_members", PgAuthMembersTable, Table, true),
    (PgClass::OID as i64, "pg_class", PgClassTable, Table, false),
    (12043, "pg_indexes", PgIndexesTable, View, false),
    (12018, "pg_policies", PgPoliciesTable, View, false),
    (1255, "pg_proc", PgProcTable, Table, false),
    (PG_REWRITE_OID, "pg_rewrite", PgRewriteTable, Table, false),
    (12000, "pg_roles", PgRolesTable, View, false),
    (12048, "pg_sequences", PgSequencesTable, View, false),
    (12104, "pg_settings", PgSettingsTable, View, false),
    (PgDatabase::OID as i64, "pg_database", PgDatabaseTable, Table, true),
    (12033, "pg_tables", PgTablesTable, View, false),
}

const UNSERVED_CATALOGS: &[&str] = &[
    // Core holds the roles, and pg_roles shows them. Built-in rows would miss
    // the roles that statements created.
    "pg_authid",
];

/// The catalogs that no statement writes. Their rows are the built-in rows.
fn builtin_row_catalogs() -> impl Iterator<Item = &'static turso_pg_catalog::BuiltinCatalog> {
    turso_pg_catalog::BUILTIN_CATALOGS.iter().filter(|catalog| {
        !SNAPSHOT_CATALOGS
            .iter()
            .any(|&(_, name, _, _)| name == catalog.name)
            && !crate::catalog_table::is_catalog_table(catalog.name)
            && !UNSERVED_CATALOGS.contains(&catalog.name)
    })
}

/// The pg_class oid, name, kind and shared flag of each served catalog and system view.
pub(crate) static BUILTIN_CATALOGS: LazyLock<Vec<(i64, &'static str, RelationKind, bool)>> =
    LazyLock::new(|| {
        let mut catalogs = SNAPSHOT_CATALOGS.to_vec();
        // catalog_table registers the virtual tables of these.
        catalogs.extend(
            [
                (PgAttrdef::OID, PgAttrdef::NAME),
                (PgConstraint::OID, PgConstraint::NAME),
                (PgDepend::OID, PgDepend::NAME),
                (PgDescription::OID, PgDescription::NAME),
                (PgEnum::OID, PgEnum::NAME),
                (PgIndex::OID, PgIndex::NAME),
                (PgInitPrivs::OID, PgInitPrivs::NAME),
                (PgNamespace::OID, PgNamespace::NAME),
                (PgPolicy::OID, PgPolicy::NAME),
                (PgSequence::OID, PgSequence::NAME),
                (PgType::OID, PgType::NAME),
            ]
            .map(|(oid, name)| (i64::from(oid), name, RelationKind::Table, false)),
        );
        catalogs.extend(builtin_row_catalogs().map(|catalog| {
            let shared =
                turso_pg_catalog::PgClass::by_oid(catalog.oid).is_some_and(|row| row.relisshared);
            (
                i64::from(catalog.oid),
                catalog.name,
                RelationKind::Table,
                shared,
            )
        }));
        catalogs
    });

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
        fallback = PostgresDialect
            .parse_table_sql(schema, PgClassTable::SCHEMA, 0)
            .expect("catalog DDL is valid")
            .into_table();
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

    fn load_rows(conn: &Connection) -> Vec<Vec<Value>> {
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

    fn load_rows(conn: &Connection) -> Vec<Vec<Value>> {
        let db_name = current_database_name(conn);
        schema_names(conn)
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
            .collect()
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
    let mut relations: Vec<_> = PgClassTable::load_rows(conn)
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

    fn load_rows(conn: &Connection) -> Vec<Vec<Value>> {
        let catalog = current_database_name(conn);
        information_schema_relations(conn)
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
            .collect()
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

    fn load_rows(conn: &Connection) -> Vec<Vec<Value>> {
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
        let catalog = current_database_name(conn);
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
        rows.into_iter()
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
            .collect()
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

/// FIXME(pg-information-schema): port of the `_pg_char_max_length` family of
/// helpers of `information_schema.sql`. See the FIXME on `InformationSchemaColumnsTable`.
fn type_facts(type_oid: Oid, typmod: i64) -> TypeFacts {
    const BPCHAR: Oid = 1042;
    const VARCHAR: Oid = 1043;
    const TEXT: Oid = 25;
    const BIT: Oid = 1560;
    const VARBIT: Oid = 1562;
    const INT2: Oid = 21;
    const INT4: Oid = 23;
    const INT8: Oid = 20;
    const FLOAT4: Oid = 700;
    const FLOAT8: Oid = 701;
    const NUMERIC: Oid = 1700;
    const DATE: Oid = 1082;
    const TIME: Oid = 1083;
    const TIMESTAMP: Oid = 1114;
    const TIMESTAMPTZ: Oid = 1184;
    const TIMETZ: Oid = 1266;
    const INTERVAL: Oid = 1186;
    // pg_encoding_max_length of UTF8, the only tursopg encoding.
    const UTF8_MAXIMUM_OCTETS: i64 = 4;

    let character_maximum_length = match type_oid {
        _ if typmod == -1 => None,
        BPCHAR | VARCHAR => Some(typmod - 4),
        BIT | VARBIT => Some(typmod),
        _ => None,
    };
    let character_octet_length = match type_oid {
        TEXT | BPCHAR | VARCHAR if typmod == -1 => Some(1 << 30),
        TEXT | BPCHAR | VARCHAR => {
            character_maximum_length.map(|length| length * UTF8_MAXIMUM_OCTETS)
        }
        _ => None,
    };
    let numeric_precision = match type_oid {
        INT2 => Some(16),
        INT4 => Some(32),
        INT8 => Some(64),
        NUMERIC => (typmod != -1).then(|| ((typmod - 4) >> 16) & 65535),
        FLOAT4 => Some(24),
        FLOAT8 => Some(53),
        _ => None,
    };
    let numeric_precision_radix = match type_oid {
        INT2 | INT4 | INT8 | FLOAT4 | FLOAT8 => Some(2),
        NUMERIC => Some(10),
        _ => None,
    };
    let numeric_scale = match type_oid {
        INT2 | INT4 | INT8 => Some(0),
        NUMERIC => (typmod != -1).then(|| (typmod - 4) & 65535),
        _ => None,
    };
    let datetime_precision = match type_oid {
        DATE => Some(0),
        TIME | TIMESTAMP | TIMESTAMPTZ | TIMETZ => Some(if typmod < 0 { 6 } else { typmod }),
        INTERVAL => Some(if typmod < 0 || typmod & 65535 == 65535 {
            6
        } else {
            typmod & 65535
        }),
        _ => None,
    };
    TypeFacts {
        character_maximum_length,
        character_octet_length,
        numeric_precision,
        numeric_precision_radix,
        numeric_scale,
        datetime_precision,
    }
}

/// The type of a column as information_schema.columns names it.
struct ColumnType {
    data_type: String,
    udt_schema: String,
    udt_name: String,
    /// For a domain: its schema, name, typnotnull and typtypmod.
    domain: Option<(String, String, bool, i32)>,
    /// `_pg_truetypid`: a domain's base type, else the column's type.
    true_type: Oid,
}

/// FIXME(pg-information-schema): port of `data_type`, `domain_schema`, `domain_name`
/// and `udt_name` of the `information_schema.columns` view. See the FIXME on
/// `InformationSchemaColumnsTable`.
fn column_type(
    namespaces: &HashMap<i64, String>,
    user_types: Option<&crate::user_types::TypeCatalog>,
    typer: &crate::typing::Typer,
    type_oid: Oid,
) -> ColumnType {
    let namespace_name = |namespace: Oid| {
        namespaces
            .get(&i64::from(namespace))
            .cloned()
            .unwrap_or_default()
    };
    let row = information_schema_type(user_types, type_oid);
    let (domain, base_oid, base) = if row.typtype == 'd' {
        let base_oid = row.typbasetype;
        let base = information_schema_type(user_types, base_oid);
        (Some(row), base_oid, base)
    } else {
        (None, type_oid, row)
    };
    let schema = namespace_name(base.typnamespace);
    let data_type = if base.typelem != 0 && base.typlen == -1 {
        "ARRAY".to_string()
    } else if schema == "pg_catalog" {
        typer
            .format_type_be(base_oid)
            .expect("a type of a column is in pg_type")
    } else {
        "USER-DEFINED".to_string()
    };
    ColumnType {
        data_type,
        udt_schema: schema,
        udt_name: base.typname,
        domain: domain.map(|domain| {
            (
                namespace_name(domain.typnamespace),
                domain.typname,
                domain.typnotnull,
                domain.typtypmod,
            )
        }),
        true_type: base_oid,
    }
}

/// The pg_type columns that information_schema.columns reads.
struct InformationSchemaType {
    typname: String,
    typnamespace: Oid,
    typlen: i16,
    typtype: char,
    typelem: Oid,
    typnotnull: bool,
    typbasetype: Oid,
    typtypmod: i32,
}

/// A built-in type, or a user type from `user_types`.
fn information_schema_type(
    user_types: Option<&crate::user_types::TypeCatalog>,
    type_oid: Oid,
) -> InformationSchemaType {
    if let Some(row) = PgType::by_oid(type_oid) {
        return InformationSchemaType {
            typname: row.typname.to_string(),
            typnamespace: row.typnamespace,
            typlen: row.typlen,
            typtype: row.typtype,
            typelem: row.typelem,
            typnotnull: row.typnotnull,
            typbasetype: row.typbasetype,
            typtypmod: row.typtypmod,
        };
    }
    let stored = user_types
        .and_then(|types| types.by_oid(type_oid))
        .expect("the type of a column is a row of pg_type");
    InformationSchemaType {
        typname: stored.typname.clone(),
        typnamespace: stored.typnamespace,
        typlen: stored.typlen,
        typtype: stored.typtype,
        typelem: stored.typelem,
        typnotnull: stored.typnotnull,
        typbasetype: stored.typbasetype,
        typtypmod: stored.typtypmod,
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

    fn load_rows(conn: &Connection) -> Vec<Vec<Value>> {
        let attrelid = column_index::<PgAttributeTable>("attrelid");
        let attname = column_index::<PgAttributeTable>("attname");
        let atttypid = column_index::<PgAttributeTable>("atttypid");
        let attnum = column_index::<PgAttributeTable>("attnum");
        let atttypmod = column_index::<PgAttributeTable>("atttypmod");
        let attnotnull = column_index::<PgAttributeTable>("attnotnull");
        let attidentity = column_index::<PgAttributeTable>("attidentity");
        let attgenerated = column_index::<PgAttributeTable>("attgenerated");
        let integer = |value: &Value| value.as_int().expect("catalog numbers are integers");
        let text = |value: &Value| value.to_text().expect("catalog names are text").to_string();
        let nullable_integer = |value: Option<i64>| value.map_or(Value::Null, Value::from_i64);

        let catalog = current_database_name(conn);
        let namespaces = namespace_names(conn);
        // Without the frontend state, there are no user types.
        let schema = conn.current_schema();
        let state = crate::schema_state::schema_state(&schema);
        let user_types = state.map(|state| state.types.clone());
        // format_type uses the session's search_path.
        let typer = crate::sql_functions::schema_typer(&schema)
            .typer()
            .searching(crate::typer::session_search_path(conn));

        // PostgreSQL's view uses pg_get_expr, so an unprintable default fails its cell.
        let defaults: HashMap<(i64, i64), Value> = attrdef_entries(conn)
            .iter()
            .map(|entry| {
                let text = entry
                    .text(conn, PrintMode::PLAIN)
                    .map_or_else(|_| crate::ruleutils::unprintable_cell(), Value::build_text);
                ((entry.table_oid, entry.column_number), text)
            })
            .collect();
        let mut attributes: HashMap<i64, Vec<Vec<Value>>> = HashMap::default();
        for row in PgAttributeTable::load_rows(conn) {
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
                let type_oid =
                    Oid::try_from(integer(&attribute[atttypid])).expect("atttypid is an oid");
                let column_type = column_type(&namespaces, user_types.as_deref(), &typer, type_oid);
                // _pg_truetypmod: a domain column uses the domain's typtypmod.
                let true_typmod = match &column_type.domain {
                    Some((_, _, _, typtypmod)) => i64::from(*typtypmod),
                    None => integer(&attribute[atttypmod]),
                };
                let facts = type_facts(column_type.true_type, true_typmod);
                let not_null = integer(&attribute[attnotnull]) != 0
                    || column_type
                        .domain
                        .as_ref()
                        .is_some_and(|(_, _, typnotnull, _)| *typnotnull);
                let (domain_catalog, domain_schema, domain_name) = match &column_type.domain {
                    Some((schema, name, _, _)) => (
                        Value::build_text(catalog.clone()),
                        Value::build_text(schema.clone()),
                        Value::build_text(name.clone()),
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
                let optional_text = |value: Option<Value>| value.unwrap_or(Value::Null);
                rows.push(vec![
                    Value::build_text(catalog.clone()),
                    Value::build_text(relation.schema.clone()),
                    Value::build_text(relation.name.clone()),
                    attribute[attname].clone(),
                    Value::from_i64(ordinal),
                    optional_text(column_default),
                    Value::build_text(if not_null { "NO" } else { "YES" }),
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
        rows
    }
}

/// Virtual table implementation for pg_catalog.pg_attribute
/// Maps column information to PostgreSQL's pg_attribute
#[derive(Debug)]
struct PgAttributeTable;

impl SnapshotRows for PgAttributeTable {
    const SCHEMA: &'static str = "CREATE TABLE pg_attribute (
            attrelid oid,
            attname name,
            atttypid oid,
            attlen int2,
            attnum int2,
            atttypmod int4,
            attndims int2,
            attbyval bool,
            attalign \"char\",
            attstorage \"char\",
            attcompression \"char\",
            attnotnull bool,
            atthasdef bool,
            atthasmissing bool,
            attidentity \"char\",
            attgenerated \"char\",
            attisdropped bool,
            attislocal bool,
            attinhcount int2,
            attcollation oid,
            attstattarget int2,
            attacl aclitem[],
            attoptions text[],
            attfdwoptions text[],
            attmissingval anyarray,
            tableoid oid HIDDEN
        )";
    const TABLE_OID: Option<i64> = Some(Self::CATALOG_OID);
    const ESTIMATED_COST: f64 = 1000.0;
    const ESTIMATED_ROWS: u32 = 1000;

    fn load_rows(conn: &Connection) -> Vec<Vec<Value>> {
        let schema = conn.current_schema();
        let mut rows = Vec::new();
        // Without the frontend state, there are no user types.
        let user_types =
            crate::schema_state::schema_state(&schema).map(|state| state.types.clone());
        let attribute_row = |relation_oid: i64,
                             position: usize,
                             column: AttributeColumn,
                             extras: &AttributeExtras| {
            attribute_row(
                relation_oid,
                position,
                &column,
                extras,
                user_types.as_deref(),
            )
        };

        let roles = schema_roles(&schema);
        let classes = crate::classes::class_catalog(&schema);
        // The attacl of `column`, given its relation's column ACLs.
        let column_acl = |acls: Option<&crate::acl::ColumnAcls>, column: &str| {
            acls.and_then(|acls| acls.get(column))
                .map_or(Value::Null, |acl| {
                    Value::build_text(acl.display_text(&|oid| {
                        role_name_by_oid(roles, oid).unwrap_or_else(|| oid.to_string())
                    }))
                })
        };
        for (namespace, name, table, table_oid) in user_tables_with_oids(&schema) {
            let column_acls = classes
                .and_then(|catalog| catalog.get_by_name(namespace, &name))
                .map(|class| &class.attacls);
            for (position, column) in table.columns().iter().enumerate() {
                let acl = column_acl(column_acls, &column.name);
                let extras = AttributeExtras {
                    has_default: (column.default.is_some() && column.identity.is_none())
                        || column.is_stored_generated(),
                    identity: match column.identity {
                        Some(ast::IdentityKind::Always) => "a",
                        Some(ast::IdentityKind::ByDefault) => "d",
                        None => "",
                    },
                    generated: if column.is_stored_generated() {
                        "s"
                    } else {
                        ""
                    },
                    acl,
                };
                rows.push(attribute_row(table_oid, position, column.into(), &extras));
            }
        }

        for rule in view_rules(&schema) {
            for (position, column) in rule.view.columns.iter().enumerate() {
                rows.push(attribute_row(
                    rule.view_oid,
                    position,
                    column.into(),
                    &AttributeExtras::NONE,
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
                let column = match &indexed.bound_expression {
                    // ConstructTupleDescriptor: an expression column gets the expression's type,
                    // typmod and collation, and no dimensions. Its name comes later (row_queries).
                    Some(expression) => AttributeColumn {
                        name: None,
                        value_type: Some(index_expression_type(&schema, &table, expression)),
                        dimensions: 0,
                        not_null: false,
                    },
                    // FIXME(pg-catalog): PostgreSQL index attributes have no NOT NULL
                    // constraint. A stored pg_attribute should own this flag.
                    None => AttributeColumn {
                        name: Some(&indexed.name),
                        not_null: false,
                        ..(&table.columns()[indexed.position]).into()
                    },
                };
                rows.push(attribute_row(
                    index.oid,
                    position,
                    column,
                    &AttributeExtras::NONE,
                ));
            }
        }
        let sequence = crate::catalog_columns::typed_columns(
            "CREATE TABLE sequence_columns (last_value int8, log_cnt int8, is_called bool)",
        );
        for (oid, _, _) in sequence_catalog_entries(&schema) {
            for (position, column) in sequence.iter().enumerate() {
                rows.push(attribute_row(
                    oid,
                    position,
                    column.into(),
                    &AttributeExtras::NONE,
                ));
            }
        }
        for &(oid, name, _, _) in BUILTIN_CATALOGS.iter() {
            let column_acls = classes
                .and_then(|catalog| catalog.get_by_oid(oid))
                .map(|class| &class.attacls);
            for (position, column) in builtin_catalog_columns(&schema, name).iter().enumerate() {
                let extras = AttributeExtras {
                    acl: column_acl(column_acls, &column.name),
                    ..AttributeExtras::NONE
                };
                rows.push(attribute_row(oid, position, column.into(), &extras));
            }
        }
        rows
    }

    /// Names the expression columns of indexes from the index's stored text.
    fn row_queries(conn: &Connection, rows: &[Vec<Value>]) -> Vec<RowQuery> {
        let schema = conn.current_schema();
        let Some(classes) = crate::classes::class_catalog(&schema) else {
            return Vec::new();
        };
        let mut queries = Vec::new();
        for (position, row) in rows.iter().enumerate() {
            if row[ATTRIBUTE_ATTNAME] != expression_column_name_cell() {
                continue;
            }
            let index = row[ATTRIBUTE_ATTRELID]
                .as_int()
                .expect("attrelid is an oid");
            let class = classes
                .get_by_oid(index)
                .expect("a column of an expression belongs to an index of the schema");
            let engine_name = class
                .engine_name
                .as_deref()
                .expect("an index with an expression has a schema object");
            let stored_name = turso_core::namespace::mangle_name(class.relnamespace, engine_name);
            let attnum = row[ATTRIBUTE_ATTNUM].as_int().expect("attnum is a number");
            queries.push(RowQuery {
                row: position,
                sql: format!(
                    "SELECT sql, {attnum} FROM sqlite_schema WHERE type = 'index' AND name = '{}'",
                    stored_name.replace('\'', "''")
                ),
                fill: index_expression_column_name,
            });
        }
        queries
    }
}

/// pg_attribute column positions that [PgAttributeTable::row_queries] reads.
const ATTRIBUTE_ATTRELID: usize = 0;
const ATTRIBUTE_ATTNAME: usize = 1;
const ATTRIBUTE_ATTNUM: usize = 4;

/// Placeholder until [PgAttributeTable::row_queries] fills the name.
fn expression_column_name_cell() -> Value {
    crate::catalog_columns::unsupported_cell("the name of an expression column of an index")
}

/// Fills an index expression column's attname from the index's stored text, as
/// ChooseIndexColumnNames does from the statement.
fn index_expression_column_name(row: &turso_core::Row, cells: &mut [Value]) -> Result<()> {
    let sql = row.get::<&str>(0)?;
    let attnum = row.get::<i64>(1)?;
    let stored = decode_stored_pg_schema_sql(sql)
        .expect("an index with an expression keeps the PostgreSQL text of its statement");
    let names = turso_pg_parser::stored_index_column_names(stored).map_err(sql_parse_error)?;
    let name = usize::try_from(attnum - 1)
        .ok()
        .and_then(|position| names.into_iter().nth(position))
        .expect("the stored text has each column of the index");
    cells[ATTRIBUTE_ATTNAME] = Value::build_text(name);
    Ok(())
}

/// pg_attribute values that only a table column can have.
struct AttributeExtras {
    has_default: bool,
    identity: &'static str,
    generated: &'static str,
    /// attacl as text. Null when no role has a privilege on the column alone.
    acl: Value,
}

impl AttributeExtras {
    /// For columns of catalogs, views, indexes and sequences.
    const NONE: Self = Self {
        has_default: false,
        identity: "",
        generated: "",
        acl: Value::Null,
    };
}

/// What a pg_attribute row shows of a relation's column.
struct AttributeColumn<'a> {
    /// None for an index expression column. A query fills it later
    /// ([PgAttributeTable::row_queries]).
    name: Option<&'a str>,
    /// None when core has no type for the column.
    value_type: Option<ast::ValueType>,
    dimensions: u32,
    not_null: bool,
}

impl<'a> From<&'a turso_core::schema::Column> for AttributeColumn<'a> {
    fn from(column: &'a turso_core::schema::Column) -> Self {
        Self {
            name: Some(&column.name),
            value_type: column.value_type(),
            dimensions: column.array_dimensions(),
            not_null: column.notnull(),
        }
    }
}

/// exprType, exprTypmod and exprCollation of a bound index key.
fn index_expression_type(
    schema: &Schema,
    table: &BTreeTable,
    expression: &ast::Expr,
) -> ast::ValueType {
    let typer = match crate::schema_state::schema_state(schema) {
        Some(state) => state.typer(),
        // Workaround: part of StoredTable::Wait. The load binds index expressions before
        // the state loads. FIXME(pg-schema-load): deleted with it.
        None => crate::typer::PgTyper::of_no_database(),
    };
    typer
        .typer()
        .statement()
        .value_type(expression, &IndexedTable(table))
        .unwrap_or_else(|error| panic!("a bound key of an index has a type: {error}"))
}

/// The columns of a bound index key: those bound to [ast::TableInternalId::SELF_TABLE].
struct IndexedTable<'a>(&'a BTreeTable);

impl ast::ColumnTypes for IndexedTable<'_> {
    fn column_type(&self, table: ast::TableInternalId, column: usize) -> ast::ValueType {
        assert!(
            table.is_self_table(),
            "a key of an index reads only its table"
        );
        self.0.columns()[column]
            .value_type()
            .expect("each column of a table of a user has a type")
    }

    fn subquery_columns(&self, _: ast::TableInternalId) -> Vec<ast::ValueType> {
        unreachable!("a key of an index has no subquery")
    }
}

fn attribute_row(
    relation_oid: i64,
    position: usize,
    column: &AttributeColumn,
    extras: &AttributeExtras,
    user_types: Option<&crate::user_types::TypeCatalog>,
) -> Vec<Value> {
    let char_text = |value: char| Value::build_text(value.to_string());
    let [typid, len, typmod, byval, align, storage, collation] = match column.value_type {
        Some(ty) => {
            let oid = ty.ty.id.0;
            let (typlen, typbyval, typalign, typstorage) =
                match user_types.and_then(|types| types.by_oid(oid)) {
                    Some(stored) => stored.attribute_shape(),
                    None => {
                        let row = PgType::by_oid(oid).expect("the type of a column is in pg_type");
                        (row.typlen, row.typbyval, row.typalign, row.typstorage)
                    }
                };
            [
                Value::from_i64(i64::from(oid)),
                Value::from_i64(i64::from(typlen)),
                Value::from_i64(i64::from(ty.ty.modifier.0)),
                Value::from_i64(i64::from(typbyval)),
                char_text(typalign),
                char_text(typstorage),
                Value::from_i64(i64::from(ty.collation.0)),
            ]
        }
        // FIXME(pg-typer-contract): core does not type view columns, index
        // expressions, or virtual table columns that the typer refuses. Reading them fails.
        None => std::array::from_fn(|_| {
            crate::catalog_columns::unsupported_cell(
                "the type of a column that is not a column of a table",
            )
        }),
    };
    let attname = match column.name {
        Some(name) => Value::build_text(name.to_string()),
        None => expression_column_name_cell(),
    };
    vec![
        Value::from_i64(relation_oid),                  // attrelid
        attname,                                        // attname
        typid,                                          // atttypid
        len,                                            // attlen
        Value::from_i64(position as i64 + 1),           // attnum
        typmod,                                         // atttypmod
        Value::from_i64(i64::from(column.dimensions)),  // attndims
        byval,                                          // attbyval
        align,                                          // attalign
        storage,                                        // attstorage
        Value::build_text(""),                          // attcompression
        Value::from_i64(i64::from(column.not_null)),    // attnotnull
        Value::from_i64(i64::from(extras.has_default)), // atthasdef
        Value::from_i64(0),                             // atthasmissing
        Value::build_text(extras.identity),             // attidentity
        Value::build_text(extras.generated),            // attgenerated
        Value::from_i64(0),                             // attisdropped
        Value::from_i64(1),                             // attislocal
        Value::from_i64(0),                             // attinhcount
        collation,                                      // attcollation
        Value::Null,                                    // attstattarget
        extras.acl.clone(),                             // attacl
        Value::Null,                                    // attoptions
        Value::Null,                                    // attfdwoptions
        Value::Null,                                    // attmissingval
    ]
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

    fn load_rows(conn: &Connection) -> Vec<Vec<Value>> {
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
        rows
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

    fn load_rows(conn: &Connection) -> Vec<Vec<Value>> {
        connection_roles(conn)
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
            .collect()
    }
}

/// pg_proc: the built-in rows and the user functions.
#[derive(Debug)]
struct PgProcTable;

impl SnapshotRows for PgProcTable {
    const SCHEMA: &'static str = "CREATE TABLE pg_proc (
            oid oid,
            proname name,
            pronamespace oid,
            proowner oid,
            prolang oid,
            procost float4,
            prorows float4,
            provariadic oid,
            prosupport regproc,
            prokind \"char\",
            prosecdef bool,
            proleakproof bool,
            proisstrict bool,
            proretset bool,
            provolatile \"char\",
            proparallel \"char\",
            pronargs int2,
            pronargdefaults int2,
            prorettype oid,
            proargtypes oidvector,
            proallargtypes oid[],
            proargmodes \"char\"[],
            proargnames text[],
            proargdefaults pg_node_tree,
            protrftypes oid[],
            prosrc text,
            probin text,
            prosqlbody pg_node_tree,
            proconfig text[],
            proacl aclitem[],
            tableoid oid HIDDEN
        )";
    const TABLE_OID: Option<i64> = Some(Self::CATALOG_OID);
    const ESTIMATED_COST: f64 = 3500.0;
    const ESTIMATED_ROWS: u32 = 3500;

    fn load_rows(conn: &Connection) -> Vec<Vec<Value>> {
        let builtin = turso_pg_catalog::BUILTIN_CATALOGS
            .iter()
            .find(|catalog| catalog.name == "pg_proc")
            .expect("pg_proc is a catalog");
        let mut rows: Vec<Vec<Value>> = (0..builtin.rows.len())
            .map(|index| {
                let mut row = Vec::new();
                builtin
                    .rows
                    .row(index, &mut crate::catalog_columns::PrintedRow(&mut row));
                row
            })
            .collect();
        rows.extend(sql_function_rows(conn));
        rows
    }
}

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
        .map(|function| {
            let definition = &function.definition;
            let argument_types = definition
                .argument_types
                .iter()
                .map(|oid| oid.to_string())
                .collect::<Vec<_>>()
                .join(" ");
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
            vec![
                Value::from_i64(function.oid),                      // oid
                Value::build_text(function.name.clone()),           // proname
                Value::from_i64(namespace_oid(function.namespace)), // pronamespace
                Value::from_i64(role_oid(function.owner)),          // proowner
                Value::from_i64(i64::from(crate::type_catalog::SQL_LANGUAGE_OID)), // prolang
                Value::from_f64(definition.hints.cost),             // procost
                Value::from_f64(0.0),                               // prorows
                Value::from_i64(0),                                 // provariadic
                Value::from_i64(0),                                 // prosupport
                Value::build_text("f"),                             // prokind
                Value::from_i64(0),                                 // prosecdef
                Value::from_i64(definition.hints.leakproof.into()), // proleakproof
                Value::from_i64(definition.hints.strict.into()),    // proisstrict
                Value::from_i64(0),                                 // proretset
                Value::build_text(definition.volatility.letter()),  // provolatile
                Value::build_text(definition.hints.parallel.to_string()), // proparallel
                Value::from_i64(function.argument_count as i64),    // pronargs
                Value::from_i64(0),                                 // pronargdefaults
                Value::from_i64(i64::from(definition.return_type)), // prorettype
                Value::build_text(argument_types),                  // proargtypes
                Value::Null,                                        // proallargtypes
                Value::Null,                                        // proargmodes
                argument_names,                                     // proargnames
                Value::Null,                                        // proargdefaults
                Value::Null,                                        // protrftypes
                Value::build_text(definition.source.clone()),       // prosrc
                Value::Null,                                        // probin
                Value::Null,                                        // prosqlbody
                Value::Null,                                        // proconfig
                Value::Null,                                        // proacl
            ]
        })
        .collect()
}
/// The current database's name: its file stem, or `:memory:`. Every place that
/// names the database uses this.
pub(crate) fn current_database_name(conn: &Connection) -> String {
    let path = conn.db_file_path();
    std::path::Path::new(path)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or(path)
        .to_string()
}

/// `pg_database`: the built-in rows, with `postgres` renamed to the current database.
#[derive(Debug)]
struct PgDatabaseTable;

impl SnapshotRows for PgDatabaseTable {
    const SCHEMA: &'static str = "CREATE TABLE pg_database (
            oid oid,
            datname name,
            datdba oid,
            encoding int4,
            datlocprovider \"char\",
            datistemplate bool,
            datallowconn bool,
            dathasloginevt bool,
            datconnlimit int4,
            datfrozenxid xid,
            datminmxid xid,
            dattablespace oid,
            datcollate text,
            datctype text,
            datlocale text,
            daticurules text,
            datcollversion text,
            datacl aclitem[],
            tableoid oid HIDDEN
        )";
    const TABLE_OID: Option<i64> = Some(Self::CATALOG_OID);
    const ESTIMATED_COST: f64 = 3.0;
    const ESTIMATED_ROWS: u32 = 3;

    fn load_rows(conn: &Connection) -> Vec<Vec<Value>> {
        let name = current_database_name(conn);
        let oid = column_index::<Self>("oid");
        let datname = column_index::<Self>("datname");
        let rows = turso_pg_catalog::PG_DATABASE_CATALOG.rows;
        (0..rows.len())
            .filter_map(|index| {
                let mut row = Vec::new();
                rows.row(index, &mut crate::catalog_columns::PrintedRow(&mut row));
                if row[oid].as_int() == Some(i64::from(turso_pg_catalog::MY_DATABASE_ID)) {
                    row[datname] = Value::build_text(name.clone());
                    return Some(row);
                }
                // A file named like a template database (`template1.db`): the current database
                // takes the name, and datname is unique.
                (row[datname].to_text() != Some(name.as_str())).then_some(row)
            })
            .collect()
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
        Ok(typed_schema(&self.create_sql))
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

    fn load_rows(conn: &Connection) -> Vec<Vec<Value>> {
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

        rows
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
    fn load_rows(conn: &Connection) -> Vec<Vec<Value>> {
        let schema = conn.current_schema();
        let role_catalog = schema_roles(&schema);
        catalog_policies(conn, &schema)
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
                    policy.qual.unwrap_or(Value::Null),
                    policy.with_check.unwrap_or(Value::Null),
                ]
            })
            .collect()
    }
}

/// A row-level security policy as `pg_policies` shows it.
struct CatalogPolicy<'a> {
    namespace: NamespaceId,
    table_name: &'a str,
    policy: &'a RowPolicy,
    /// The `USING` condition as PostgreSQL prints it, or an unprintable cell.
    qual: Option<Value>,
    /// The `WITH CHECK` condition, like `qual`.
    with_check: Option<Value>,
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
        let Some(table) = schema.get_table(class.relnamespace, &class.relname) else {
            continue;
        };
        // PostgreSQL's view uses pg_get_expr, so an unprintable condition fails its cell.
        let condition_text = |sql: &Option<String>| {
            let text = crate::policies::condition_text(
                conn,
                class.relnamespace,
                &table,
                sql.as_deref()?,
                PrintMode::PLAIN,
            );
            Some(text.map_or_else(|_| crate::ruleutils::unprintable_cell(), Value::build_text))
        };
        for (details, policy) in class.relpolicies.iter() {
            policies.push(CatalogPolicy {
                namespace: class.relnamespace,
                table_name: &class.relname,
                policy,
                qual: condition_text(&details.using_sql),
                with_check: condition_text(&details.check_sql),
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

    fn load_rows(conn: &Connection) -> Vec<Vec<Value>> {
        let schema = conn.current_schema();
        let mut rows = Vec::new();

        for index in catalog_indexes(&schema) {
            rows.push(vec![
                Value::build_text(schema_name_of(&schema, index.namespace).to_string()),
                Value::build_text(index.table.name.as_str().to_string()),
                Value::build_text(index.name.clone()),
                Value::Null,
                // PostgreSQL's view uses pg_get_indexdef, so an unprintable index fails its cell.
                index_definition(
                    conn,
                    &index,
                    Some(schema_name_of(&schema, index.namespace)),
                    PrintMode::PLAIN,
                )
                .map_or_else(|_| crate::ruleutils::unprintable_cell(), Value::build_text),
            ]);
        }

        rows
    }
}

// ──────────────────────────────────────────────────────────────────────
// pg_constraint
// ──────────────────────────────────────────────────────────────────────

/// Constraint names of a namespace, each with the oids of the tables that use it.
/// A domain CHECK has no table.
pub(crate) type ConstraintNames = HashMap<String, Vec<i64>>;

/// The constraint names of `namespace`, of its tables and its domains.
pub(crate) fn constraint_names(schema: &Schema, namespace: NamespaceId) -> ConstraintNames {
    let mut names = ConstraintNames::default();
    let namespace_oid = namespace_oid(namespace);
    let constraints = crate::constraints::constraint_catalog(schema);
    for constraint in constraints.into_iter().flat_map(|catalog| catalog.iter()) {
        if constraint.namespace_oid == namespace_oid {
            names
                .entry(constraint.name.clone())
                .or_default()
                .push(constraint.table_oid);
        }
    }
    // Domain and NOT NULL constraints have no stored pg_constraint row, so their names
    // come from the types and tables. Without the frontend state, there are no domains.
    if let Some(state) = crate::schema_state::schema_state(schema) {
        for (domain, constraints) in state.types.domains_with_constraints() {
            if i64::from(domain.typnamespace) != namespace_oid {
                continue;
            }
            // A domain constraint belongs to no table.
            for constraint in constraints {
                names.entry(constraint.name.clone()).or_default();
            }
        }
    }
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
        for name in crate::constraints::not_null_constraint_names(btree) {
            names.entry(name).or_default().push(table_class.oid);
        }
    }
    names
}

// ──────────────────────────────────────────────────────────────────────
// pg_attrdef
// ──────────────────────────────────────────────────────────────────────

/// The stored form of `pg_attrdef.adbin` and a table CHECK's `pg_constraint.conbin`.
/// It only names the expression (`{"adbin":<oid>}` or `{"conbin":<oid>}`), so only
/// the printing functions print it, as for `indexprs` and `indpred`.
#[derive(Serialize, Deserialize)]
enum StoredExpression {
    /// A column's default or generation expression: its pg_attrdef oid.
    #[serde(rename = "adbin")]
    Default(i64),
    /// A table CHECK's condition.
    #[serde(rename = "conbin")]
    Check(i64),
}

impl StoredExpression {
    fn to_text(&self) -> String {
        serde_json::to_string(self).expect("a stored expression is JSON")
    }
}

/// The `adbin` or `conbin` expression as pg_get_expr prints it. None when `stored` is
/// not that form. Fails with 0A000 when it cannot be printed or no longer exists.
pub(crate) fn stored_expression_text(
    conn: &Connection,
    stored: &str,
    mode: PrintMode,
) -> Option<Result<String>> {
    let stored: StoredExpression = serde_json::from_str(stored).ok()?;
    // FIXME(pg-ruleutils): PostgreSQL prints the node tree, which outlives the
    // expression. The stored form only names it, so a dropped one is refused.
    let gone =
        || crate::environment::unsupported("pg_get_expr of a dropped expression is not supported");
    Some(match stored {
        StoredExpression::Default(oid) => {
            let schema = conn.current_schema();
            crate::attrdefs::column_defaults(&schema)
                .and_then(|defaults| defaults.get(oid))
                .and_then(|default| attrdef_entry(&schema, default))
                .ok_or_else(gone)
                .and_then(|entry| entry.text(conn, mode))
        }
        StoredExpression::Check(oid) => {
            match crate::constraints::check_expression_text(conn, oid, mode) {
                Some(text) => text,
                None => domain_check_text(conn, oid, mode)
                    .and_then(Result::transpose)
                    .unwrap_or_else(|| Err(gone())),
            }
        }
    })
}

/// The stored `conbin` of the CHECK constraint `oid`.
pub(crate) fn stored_check_text(oid: i64) -> String {
    StoredExpression::Check(oid).to_text()
}

/// A domain constraint: Some(None) for NOT NULL, the CHECK condition text for a
/// CHECK. None when no domain has it.
pub(crate) fn domain_check_text(
    conn: &Connection,
    oid: i64,
    mode: PrintMode,
) -> Option<Result<Option<String>>> {
    let schema = conn.current_schema();
    let state = crate::schema_state::schema_state(&schema)?;
    let (domain, constraint) =
        state
            .types
            .domains_with_constraints()
            .find_map(|(domain, constraints)| {
                constraints
                    .iter()
                    .find(|constraint| i64::from(constraint.oid) == oid)
                    .map(|constraint| (domain, constraint))
            })?;
    let Some(condition) = constraint.check.as_deref() else {
        return Some(Ok(None));
    };
    Some((|| {
        let expr = crate::user_types::domain_check_expr(condition, domain)?;
        let text = print_stored_expression(
            conn,
            crate::namespace::namespace_of_oid(domain.typnamespace),
            AnalyzedExpression::DomainCheck,
            &expr,
            mode,
        )?;
        Ok(Some(text))
    })())
}

/// A column default or generation expression.
struct AttrdefEntry {
    table_oid: i64,
    column_number: i64,
    default: ast::Expr,
    table: Arc<Table>,
    namespace: NamespaceId,
    /// True for a generation expression.
    generated: bool,
}

impl AttrdefEntry {
    /// The expression as pg_get_expr prints it.
    fn text(&self, conn: &Connection, mode: PrintMode) -> Result<String> {
        print_stored_expression(conn, self.namespace, self.what(), &self.default, mode)
    }

    fn what(&self) -> AnalyzedExpression<'_> {
        let position =
            usize::try_from(self.column_number - 1).expect("a column number is positive");
        if self.generated {
            AnalyzedExpression::Generated(&self.table, position)
        } else {
            AnalyzedExpression::Default(&self.table.columns()[position])
        }
    }
}

/// The relations that a column's default names through regclass constants, each
/// once, in order. pg_depend records them. `table` is the new form, which the
/// schema does not have yet.
pub(crate) fn default_relations_referenced(
    ctx: &turso_core::CmdContext<'_>,
    namespace: NamespaceId,
    table: &BTreeTable,
    column_number: i64,
) -> Result<Vec<i64>> {
    const REGCLASSOID: u32 = 2205;
    let position = usize::try_from(column_number - 1).expect("a column number is positive");
    let column = &table.columns()[position];
    let Some(expr) = crate::attrdefs::default_expression(table, column_number) else {
        return Ok(Vec::new());
    };
    let table_of_column;
    let what = if column.default.is_none() {
        // A table being created still has its namespace prefix (CreateTable::table). The
        // expression names the table as the schema will have it.
        let mut named = table.clone();
        let name = turso_core::namespace::demangle_name(true, table.name.as_str()).1;
        named.name =
            turso_core::schema::ident::Ident::with_rules(name.to_string(), table.name.rules());
        table_of_column = Table::BTree(Arc::new(named));
        AnalyzedExpression::Generated(&table_of_column, position)
    } else {
        AnalyzedExpression::Default(column)
    };
    let mut analyzed = ctx.analyze_new_expression(namespace, what, expr)?;
    crate::ruleutils::keep_calls(&mut analyzed)?;
    let mut relations = vec![];
    turso_core::walk_expr(&analyzed, &mut |node: &ast::Expr| {
        if let ast::Expr::Typed(typed) = node {
            if let ast::Typed::Const {
                value: ast::Datum::Integer(oid),
                ty,
                ..
            } = &**typed
            {
                if ty.id.0 == REGCLASSOID && !relations.contains(oid) {
                    relations.push(*oid);
                }
            }
        }
        Ok(WalkControl::Continue)
    })
    .expect("the walk fails only when its function fails");
    Ok(relations)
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
    let namespace = classes.get_by_oid(default.table_oid)?.relnamespace;
    let table = crate::attrdefs::default_table(schema, classes, default.table_oid)?;
    let expr = crate::attrdefs::default_expression(&table, default.column_number)?.clone();
    let position = usize::try_from(default.column_number - 1).ok()?;
    let generated = table.columns()[position].default.is_none();
    Some(AttrdefEntry {
        table_oid: default.table_oid,
        column_number: default.column_number,
        default: expr,
        table: Arc::new(Table::BTree(table)),
        namespace,
        generated,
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
            let oid = relation_oid(schema, namespace, name);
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

    fn load_rows(conn: &Connection) -> Vec<Vec<Value>> {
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
        rows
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
                        "SELECT seqtypid, seqstart, seqmin, seqmax, seqincrement, \
                         seqcycle, seqcache FROM pg_sequence WHERE seqrelid = {oid}"
                    ),
                    // data_type is regtype, which holds the type oid.
                    fill: |row, cells| {
                        cells[SEQUENCES_DATA_TYPE] = Value::from_i64(row.get::<i64>(0)?);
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
                // The sequence's stored state, which PostgreSQL reads with
                // pg_sequence_last_value.
                queries.push(RowQuery {
                    row: position,
                    sql: sequence_state_query(schema_name.as_str(), sequence.as_str()),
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

/// The SQLite query that reads a sequence's state: one row with `last_value` and
/// `is_called` as integers.
pub(crate) fn sequence_state_query(schema_name: &str, sequence: &str) -> String {
    format!(
        "SELECT last_value, is_called FROM {}.{}",
        quote_identifier(schema_name),
        quote_identifier(sequence)
    )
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

fn register_catalog_modules(mut options: OpenOptions) -> OpenOptions {
    options = register_snapshot_catalogs(options);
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
        "pg_seclabels",
        VTabKind::TableValuedFunction,
        EmptyPgCatalogTable {
            create_sql: "CREATE TABLE pg_seclabels (
                objoid oid, classoid oid, objsubid int4, objtype text,
                objnamespace oid, objname text, provider text, label text
            )"
            .to_string(),
        },
    );
    options = crate::catalog_table::register_catalog_tables(options);
    for catalog in builtin_row_catalogs() {
        options = options.native_module(
            catalog.name,
            VTabKind::TableValuedFunction,
            crate::catalog_columns::BuiltinCatalogTable::new(catalog),
        );
    }
    options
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

    fn load_rows(conn: &Connection) -> Vec<Vec<Value>> {
        use crate::session::{search_path_setting, DEFAULT_SEARCH_PATH};

        let setting = search_path_setting(conn);
        let source = if setting.is_some() {
            "session"
        } else {
            "default"
        };
        vec![vec![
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
        ]]
    }
}

/// The oids of the tables and views that a view of `namespace` with the
/// query `select` reads, in order, each once. The `_RETURN` rule of the
/// view depends on them in pg_depend.
pub(crate) fn relations_read_by_view(
    schema: &Schema,
    namespace: NamespaceId,
    select: &ast::Select,
) -> Vec<i64> {
    let mut read_oids: Vec<i64> = schema
        .referenced_tables_of(namespace, select)
        .iter()
        .filter_map(|(namespace, name)| stored_relation_oid(schema, *namespace, name))
        .collect();
    read_oids.sort_unstable();
    read_oids.dedup();
    read_oids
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
        // The oid of each view with the oids of the relations it reads.
        views: &[(i64, Vec<i64>)],
        classes: &crate::classes::ClassCatalog,
        seen: &mut HashSet<i64>,
        dependents: &mut Vec<Dependent>,
    ) {
        let Some(relation) = classes.get_by_oid(relation_oid) else {
            return;
        };
        let mut view_oids: Vec<i64> = views
            .iter()
            .filter(|(_, read_oids)| read_oids.contains(&relation_oid))
            .map(|(view_oid, _)| *view_oid)
            .collect();
        view_oids.sort_unstable();
        for view_oid in view_oids {
            let Some(view) = classes.get_by_oid(view_oid) else {
                continue;
            };
            if !seen.insert(view_oid) {
                continue;
            }
            visit(view_oid, views, classes, seen, dependents);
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
    let views: Vec<(i64, Vec<i64>)> = view_rules(schema)
        .into_iter()
        .map(|rule| {
            let read_oids = relations_read_by_view(schema, rule.namespace, &rule.view.select_stmt);
            (rule.view_oid, read_oids)
        })
        .collect();
    visit(relation.oid, &views, classes, &mut seen, &mut dependents);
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
                    constraint: key.constraint_name(),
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
    fn constraint_name(&self) -> String {
        self.fk
            .constraint_name
            .clone()
            .expect("the translator names each foreign key")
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

    fn load_rows(conn: &Connection) -> Vec<Vec<Value>> {
        // FIXME(pg-rewrite): PostgreSQL has each view's _RETURN rule here. This frontend refuses
        // views, so this table is empty.
        assert!(
            view_rules(&conn.current_schema()).is_empty(),
            "a database of tursopg has no view"
        );
        Vec::new()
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
pub(crate) const VIEW_RULE_OID_OFFSET: i64 = 3 << 30;

trait SnapshotRows: Debug + Send + Sync + 'static {
    const SCHEMA: &'static str;
    const TABLE_OID: Option<i64>;
    const ESTIMATED_COST: f64;
    const ESTIMATED_ROWS: u32;

    fn load_rows(conn: &Connection) -> Vec<Vec<Value>>;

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

/// A catalog whose rows a cursor builds in memory (see `SnapshotCursor::keeps_rows`).
#[derive(Debug)]
struct SnapshotCatalog<T> {
    inputs: Arc<[ColumnInput]>,
    keys: Arc<[usize]>,
    rows: PhantomData<T>,
}

impl<T: SnapshotRows> SnapshotCatalog<T> {
    fn new() -> Self {
        let schema = typed_schema(T::SCHEMA);
        let inputs = ColumnInput::of_schema(&schema);
        Self {
            keys: key_columns(T::TABLE_OID, &schema, &inputs),
            inputs: inputs.into(),
            rows: PhantomData,
        }
    }
}

impl<T: SnapshotRows> VirtualTableModule for SnapshotCatalog<T> {
    type Table = Self;

    fn schema(&self, _args: &[Value]) -> Result<String> {
        Ok(typed_schema(T::SCHEMA))
    }

    fn create(&self, _args: &[Value]) -> Result<Self::Table> {
        Ok(Self {
            inputs: self.inputs.clone(),
            keys: self.keys.clone(),
            rows: PhantomData,
        })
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
            inputs: self.inputs.clone(),
            rows: Vec::new(),
            current_row: 0,
            queries: Vec::new(),
            next_query: 0,
            statement: None,
            filled: false,
            keeps_rows: false,
            key: None,
        })
    }

    fn best_index(
        &self,
        constraints: &[ConstraintInfo],
        _order_by: &[OrderByInfo],
    ) -> Result<IndexInfo, ResultCode> {
        Ok(key_scan_info(
            &self.keys,
            constraints,
            T::ESTIMATED_COST,
            T::ESTIMATED_ROWS,
        ))
    }
}

struct SnapshotCursor {
    conn: Arc<Connection>,
    load_rows: fn(&Connection) -> Vec<Vec<Value>>,
    row_queries: RowQueries,
    table_oid: Option<i64>,
    inputs: Arc<[ColumnInput]>,
    rows: Vec<Vec<Value>>,
    current_row: usize,
    queries: Vec<RowQuery>,
    next_query: usize,
    statement: Option<turso_core::Statement>,
    filled: bool,
    /// Whether later filters reuse `rows` instead of loading again. The inner side of a
    /// join is filtered once per outer row, and a load reads the whole schema. Row
    /// query cells are not kept, because the statement can change them.
    keeps_rows: bool,
    key: Option<KeyFilter>,
}

impl SnapshotCursor {
    /// Moves to the next row from `current_row` that can match the key
    /// term. False when there is none.
    fn skip_to_match(&mut self) -> bool {
        while let Some(row) = self.rows.get(self.current_row) {
            if self.key.is_none_or(|key| key.may_match(row)) {
                return true;
            }
            self.current_row += 1;
        }
        false
    }
}

impl VirtualTableCursor for SnapshotCursor {
    fn next(&mut self) -> turso_core::types::IOResultOr<bool> {
        self.current_row += 1;
        Ok(IOResult::Done(self.skip_to_match()))
    }

    fn rowid(&self) -> i64 {
        self.current_row as i64
    }

    fn column(&mut self, column: usize) -> turso_core::types::IOResultOr<Value> {
        if self.current_row < self.rows.len() {
            if column < self.rows[self.current_row].len() {
                let value =
                    self.inputs[column].stored(&self.conn, &self.rows[self.current_row][column])?;
                return Ok(IOResult::Done(value));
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
        args: &[Value],
        _idx_str: Option<&str>,
        idx_num: i32,
    ) -> turso_core::types::IOResultOr<bool> {
        self.key = KeyFilter::of_scan(&self.inputs, idx_num, args);
        if self.keeps_rows {
            assert!(
                self.statement.is_none() && self.next_query == 0,
                "a cursor keeps its rows only after its row queries are done"
            );
            self.current_row = 0;
            return Ok(IOResult::Done(self.skip_to_match()));
        }
        if self.next_query == 0 && self.statement.is_none() {
            self.current_row = 0;
            self.rows = (self.load_rows)(&self.conn);
            self.queries = (self.row_queries)(&self.conn, &self.rows);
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
        // Skip rows after the row queries, because a row query can fill any cell, the key cell too.
        Ok(IOResult::Done(self.skip_to_match()))
    }
}

// ──────────────────────────────────────────────────────────────────────
// pg_get_constraintdef / pg_get_indexdef helper functions
// ──────────────────────────────────────────────────────────────────────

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

/// The conkey of a CHECK constraint with expression `expr` on `table`: the
/// 1-based numbers of the columns that `expr` uses, each once, in the order
/// that they first appear. PostgreSQL's StoreRelCheck sets conkey this way,
/// so a CHECK written on one column but that uses others lists them all.
/// `turso_core::schema::collect_column_dependencies_of_expr` does not fit:
/// it returns a set, which loses the order of first use.
pub(crate) fn check_column_numbers(expr: &ast::Expr, table: &BTreeTable) -> Vec<i64> {
    let mut numbers = Vec::new();
    push_check_column_numbers(expr, table, &mut numbers);
    numbers
}

/// Adds to `numbers` the 1-based number of each column of `table` that
/// `expr` uses and that `numbers` does not hold yet, in the order in which
/// PostgreSQL's analyzed expression tree holds them.
fn push_check_column_numbers(expr: &ast::Expr, table: &BTreeTable, numbers: &mut Vec<i64>) {
    // FIXME(pg-catalog): PostgreSQL's make_row_comparison_op turns a row =
    // or <>, and make_row_distinct_op a row IS [NOT] DISTINCT FROM, into one
    // comparison per pair of fields. transformAExprIn does the same for each
    // row of an IN list. So the tree holds the columns pair by pair, and
    // conkey follows that order. A row <, <=, > or >= stays a RowCompareExpr
    // with the rows as written, and a row in a pair stays one record. An
    // expression tree with PostgreSQL types would give this order directly.
    let push_pairs = |lhs: &ast::Expr, rhs: &ast::Expr, numbers: &mut Vec<i64>| {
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
                    let number = pos as i64 + 1;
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

/// What pg_get_indexdef prints of an index.
pub(crate) enum IndexDefinitionPart {
    Statement,
    /// The key at this position, counted from 1, without its order. A
    /// position that has no key gives an empty text.
    Key(i64),
}

/// Look up an index by OID and return its definition (CREATE INDEX ...).
/// Uses the same OID assignment as [PgClassTable].
/// None when no index has the oid. With `pretty`, a table that the search_path finds
/// is unqualified (PRETTYFLAG_SCHEMA), and expressions print in pretty mode.
pub(crate) fn pg_get_indexdef(
    conn: &Connection,
    target_oid: i64,
    part: IndexDefinitionPart,
    pretty: bool,
) -> Result<Option<String>> {
    let schema = conn.current_schema();
    let Some(index) = catalog_index_by_oid(&schema, target_oid) else {
        return Ok(None);
    };
    let mode = PrintMode {
        pretty,
        relation: crate::ruleutils::NamedRelation::Own,
    };
    Ok(Some(match part {
        IndexDefinitionPart::Statement => {
            let table_is_visible =
                crate::catalog_functions::table_is_visible(conn, index.table_oid) == Some(true);
            let table_schema =
                (!(pretty && table_is_visible)).then(|| schema_name_of(&schema, index.namespace));
            index_definition(conn, &index, table_schema, mode)?
        }
        IndexDefinitionPart::Key(position) => position
            .checked_sub(1)
            .and_then(|key| usize::try_from(key).ok())
            .and_then(|key| index.columns.get(key))
            .map(|column| index_key(conn, &index, column, mode))
            .transpose()?
            .unwrap_or_default(),
    }))
}

/// `pg_index.indexprs` or `indpred` as pg_get_expr prints it. None when `stored`
/// is not that form ([crate::indexes::StoredExpression]).
pub(crate) fn index_expression_text(
    conn: &Connection,
    stored: &str,
    mode: PrintMode,
) -> Option<Result<String>> {
    use crate::indexes::StoredExpression;
    let stored = StoredExpression::parse(stored)?;
    let (StoredExpression::Expressions(oid) | StoredExpression::Predicate(oid)) = stored;
    let schema = conn.current_schema();
    // FIXME(pg-ruleutils): PostgreSQL prints the node tree, which outlives the index.
    // The stored form only names the index, so a dropped one is refused.
    let Some(index) = catalog_index_by_oid(&schema, oid) else {
        return Some(Err(crate::environment::unsupported(
            "pg_get_expr of an expression of a dropped index is not supported",
        )));
    };
    Some(match stored {
        StoredExpression::Expressions(_) => {
            let table = Table::BTree(Arc::clone(&index.table));
            let keys: Vec<&ast::Expr> = index
                .columns
                .iter()
                .filter_map(|column| column.expression.as_deref())
                .collect();
            crate::ruleutils::print_index_expressions(conn, index.namespace, &table, &keys, mode)
        }
        StoredExpression::Predicate(_) => index.predicate_text(conn, mode).map(|predicate| {
            predicate.expect("the row of an index has indpred only when the index is partial")
        }),
    })
}

fn index_definition(
    conn: &Connection,
    index: &CatalogIndex,
    table_schema: Option<&str>,
    mode: PrintMode,
) -> Result<String> {
    Ok(IndexDefinition {
        name: &index.name,
        table_schema,
        table_name: index.table.name.as_str(),
        unique: index.unique,
        keys: index
            .columns
            .iter()
            .map(|column| {
                Ok((
                    index_key(conn, index, column, mode)?,
                    column.order,
                    column.nulls_order,
                ))
            })
            .collect::<Result<_>>()?,
        where_clause: index.predicate_text(conn, mode)?,
    }
    .to_string())
}

/// The text of key `column`, without its order.
fn index_key(
    conn: &Connection,
    index: &CatalogIndex,
    column: &CatalogIndexColumn,
    mode: PrintMode,
) -> Result<String> {
    match column.expression.as_deref() {
        Some(expression) => {
            let table = Table::BTree(Arc::clone(&index.table));
            crate::ruleutils::print_index_key(conn, index.namespace, &table, expression, mode)
        }
        None => Ok(quote_identifier(&column.name)),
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
    pub(crate) primary: bool,
    /// The predicate, as the engine keeps it.
    where_clause: Option<Box<ast::Expr>>,
}

impl CatalogIndex {
    /// The positions in the table of the key columns of a unique index
    /// that has no WHERE clause and no expression: an index that a foreign
    /// key can reference. None for any other index.
    pub(crate) fn plain_unique_key(&self) -> Option<Vec<usize>> {
        if !self.unique || self.where_clause.is_some() {
            return None;
        }
        self.key_positions().collect()
    }

    /// The position in the table of each key column, None for an
    /// expression.
    pub(crate) fn key_positions(&self) -> impl Iterator<Item = Option<usize>> + '_ {
        self.columns
            .iter()
            .map(|column| column.expression.is_none().then_some(column.position))
    }

    /// The predicate as pg_get_expr prints it. None when the index is not partial.
    fn predicate_text(&self, conn: &Connection, mode: PrintMode) -> Result<Option<String>> {
        let Some(predicate) = self.where_clause.as_deref() else {
            return Ok(None);
        };
        let table = Table::BTree(Arc::clone(&self.table));
        let what = AnalyzedExpression::IndexPredicate(&table);
        print_stored_expression(conn, self.namespace, what, predicate, mode).map(Some)
    }
}

/// Adds the name of the PRIMARY KEY or UNIQUE constraint to `error` when core does
/// not know it. An unnamed constraint has its index's name from the class row.
pub(crate) fn name_violated_key(conn: &Connection, mut error: LimboError) -> LimboError {
    let LimboError::ConstraintViolation(violation) = &mut error else {
        return error;
    };
    if violation.constraint_name.is_some()
        || !matches!(
            violation.kind,
            turso_core::ConstraintKind::PrimaryKey | turso_core::ConstraintKind::Unique
        )
    {
        return error;
    }
    // Only a violation with a table name can be matched to a constraint.
    let Some(table) = violation.table_name.as_deref() else {
        return error;
    };
    let schema = conn.current_schema();
    let (namespace, table) = schema.demangle_name(table);
    let classes = crate::classes::class_catalog(&schema)
        .expect("a PostgreSQL database has the class catalog");
    let table_class = classes
        .get_by_name(namespace, table)
        .expect("a table with a key has a class row");
    let index = classes
        .indexes_of(table_class.oid)
        .find(|index| match &violation.index_name {
            Some(name) => index.engine_name.as_deref() == Some(name.as_str()),
            // A rowid table's key has no index in core's schema.
            None => index.engine_name.is_none(),
        })
        .expect("the index of a key has a class row");
    violation.constraint_name = Some(index.relname.clone());
    error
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
                bound_expression: None,
                order: SortOrder::Asc,
                nulls_order: NullsOrder::Last,
            }],
            unique: true,
            primary: true,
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
            .enumerate()
            .map(|(key, column)| {
                let expression = column.expression();
                CatalogIndexColumn {
                    name: if expression.is_some() {
                        column.name.clone()
                    } else {
                        btree.columns()[column.pos_in_table].name.clone()
                    },
                    position: column.pos_in_table,
                    expression: expression.cloned().map(Box::new),
                    bound_expression: index.bound_key_expr(key).cloned(),
                    order: column.order,
                    nulls_order: index_columns_nulls_order(column, btree, for_constraint),
                }
            })
            .collect(),
        unique: index.unique,
        primary,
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
    /// `expression` as the schema load bound it.
    bound_expression: Option<ast::Expr>,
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

    /// The dialect changes only text that it wrote. SQLite text belongs to core for
    /// core's own tables, and is corrupt for a user table.
    #[test]
    fn stored_text_of_a_table_of_a_user_is_postgresql_text_or_it_is_corrupt() {
        let rename = TableChange::RenameTable {
            from: "__turso_ns2200_t",
            to: "__turso_ns2200_u",
        };
        let is_corrupt = |result: Result<()>| matches!(result, Err(LimboError::Corrupt(_)));
        let sqlstate = |error: LimboError| crate::error::sqlstate(&error);

        // Text that the dialect wrote.
        let own = encode_pg_schema_sql("CREATE TABLE __turso_ns2200_t (id int4, d date)");
        assert_eq!(
            PostgresDialect
                .rewrite_stored_table_sql(&own, &rename)
                .unwrap(),
            StoredRewrite::Text(encode_pg_schema_sql(
                "CREATE TABLE __turso_ns2200_u (id int4, d date)"
            ))
        );
        let other = encode_pg_schema_sql("CREATE TABLE __turso_ns2200_o (id int4)");
        assert_eq!(
            PostgresDialect
                .rewrite_stored_table_sql(&other, &rename)
                .unwrap(),
            StoredRewrite::Unchanged
        );
        assert_eq!(
            PostgresDialect
                .read_stored_table(None, &own, 2)
                .unwrap()
                .into_table()
                .dialect_sql
                .as_deref(),
            Some(own.as_str())
        );

        // SQLite text of an engine table.
        for engine_table in [
            "CREATE TABLE sqlite_sequence (name, seq)",
            "CREATE TABLE __turso_internal_seq___turso_ns2200_s (value INTEGER PRIMARY KEY)",
            "CREATE TABLE pg_description (objoid INTEGER NOT NULL) STRICT",
        ] {
            assert_eq!(
                PostgresDialect
                    .rewrite_stored_table_sql(engine_table, &rename)
                    .unwrap(),
                StoredRewrite::ByEngine,
                "{engine_table}"
            );
            let table = PostgresDialect
                .read_stored_table(None, engine_table, 2)
                .unwrap()
                .into_table();
            assert_eq!(table.dialect_sql, None, "{engine_table}");
        }

        // SQLite text of a user table, as old ALTER TABLE code stored it.
        let engine_text = "CREATE TABLE __turso_ns2200_t (id int4, d date)";
        assert!(is_corrupt(
            PostgresDialect
                .rewrite_stored_table_sql(engine_text, &rename)
                .map(drop)
        ));
        assert!(is_corrupt(
            PostgresDialect
                .read_stored_table(None, engine_text, 2)
                .map(drop)
        ));

        // The dialect has no text for an engine syntax tree.
        let table = |name: &str| {
            turso_core::dialect::parse_table_sql_ast(
                &PostgresDialect,
                &format!("CREATE TABLE {name} (id)"),
            )
            .unwrap()
        };
        assert_eq!(
            sqlstate(
                PostgresDialect
                    .format_rewritten_table_sql(&table("__turso_ns2200_t"))
                    .unwrap_err()
            ),
            ERRCODE_FEATURE_NOT_SUPPORTED
        );
        assert_eq!(
            PostgresDialect
                .format_rewritten_table_sql(&table("sqlite_sequence"))
                .unwrap(),
            "CREATE TABLE sqlite_sequence (id)"
        );

        // A PostgreSQL CREATE TABLE is stored as is, with core's table name. Other text gets
        // no marker.
        let turso_core::ast::Stmt::CreateTable { tbl_name, body, .. } = table("__turso_ns2200_t")
        else {
            unreachable!("the text is CREATE TABLE");
        };
        assert_eq!(
            PostgresDialect
                .format_table_sql("CREATE TABLE public.t (id int4)", &tbl_name, &body)
                .unwrap(),
            encode_pg_schema_sql("CREATE TABLE __turso_ns2200_t (id int4)")
        );
        for not_a_table_of_postgresql in [
            "CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT)",
            "CREATE TABLE t (id int4",
            "CREATE VIEW t AS SELECT 1",
        ] {
            assert!(
                PostgresDialect
                    .format_table_sql(not_a_table_of_postgresql, &tbl_name, &body)
                    .is_err(),
                "{not_a_table_of_postgresql}"
            );
        }

        let bound = TableChange::Alter {
            statement: "ALTER TABLE t ADD COLUMN n int4 DEFAULT nextval('s')",
            names: StoredNames::Bound,
        };
        assert_eq!(
            sqlstate(
                PostgresDialect
                    .rewrite_stored_table_sql(&own, &bound)
                    .unwrap_err()
            ),
            ERRCODE_FEATURE_NOT_SUPPORTED
        );
    }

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
            turso_pg_catalog::PgNamespace::by_oid(turso_pg_catalog::PG_CATALOG_NAMESPACE)
                .map(|row| row.nspname),
            Some("pg_catalog")
        );
    }

    #[test]
    fn column_index_finds_a_column_by_its_name_in_the_declared_schema() {
        assert_eq!(column_index::<PgClassTable>("oid"), 0);
        assert_eq!(column_index::<PgClassTable>("relnamespace"), 2);
        assert_eq!(column_index::<PgClassTable>("relkind"), 17);
        assert_eq!(column_index::<PgAttributeTable>("attname"), 1);
        assert_eq!(column_index::<PgAttributeTable>("tableoid"), 25);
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
        // The frontend's Statement converts bound values. Every parameter is float8, so
        // the float stays as it is.
        let db = crate::session::open_database_with_io(
            Arc::new(turso_core::MemoryIO::new()),
            "nan-registers.db",
            crate::OpenFlags::default(),
            crate::DatabaseOpts::new(),
        )
        .unwrap();
        let conn = crate::session::PgConnection::connect(&db).unwrap();
        let rows = conn
            .prepare("SELECT 'NaN'::float8, 'NaN'::float8 IS NULL")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert!(rows[0][0].is_nan());
        assert_eq!(rows[0][1], Value::from_i64(0));

        // UNION and ORDER BY encode and decode temporary records. The NaN
        // must survive both routes and sort after finite numbers.
        for sql in [
            "SELECT $1::float8 AS v UNION ALL SELECT $2::float8 ORDER BY v",
            "SELECT $1::float8 AS v UNION SELECT $2::float8 ORDER BY v",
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
                let sql = format!("SELECT id FROM (SELECT $1::float8 AS v, 2 AS id UNION ALL SELECT $2::float8, 1 UNION ALL SELECT $3::float8, 0) AS t ORDER BY v {direction}, id");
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
                "SELECT count(*) FROM (SELECT $1::float8 AS v UNION SELECT $2::float8) AS t",
                "SELECT ARRAY[$1::float8] = ARRAY[$2::float8]",
                "SELECT ARRAY[$1::float8] <> ARRAY[NULL::float8]",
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
            let conn = crate::session::PgConnection::connect(&db).unwrap();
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

    /// Sorting an array column gives PostgreSQL's order before and after a reload.
    /// CREATE INDEX on the column fails each time.
    #[test]
    fn array_orderings_survive_postgres_schema_reload() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("array-orderings.db");
        let io = Arc::new(PlatformIO::new().unwrap());
        for reopen in [false, true] {
            let db = crate::session::open_database_with_io(
                io.clone(),
                path.to_str().unwrap(),
                crate::OpenFlags::default(),
                crate::DatabaseOpts::new(),
            )
            .unwrap();
            let conn = crate::session::PgConnection::connect(&db).unwrap();
            if !reopen {
                conn.execute("CREATE TABLE u(a integer[])").unwrap();
                conn.execute(
                    "INSERT INTO u VALUES (ARRAY[2]), (ARRAY[1, 5]), (ARRAY[NULL::integer]), (ARRAY[1])",
                )
                .unwrap();
            }
            let sorted = conn
                .prepare("SELECT a::text AS shown FROM u ORDER BY a")
                .unwrap()
                .run_collect_rows()
                .unwrap();
            // PostgreSQL 18's order: a NULL element sorts after every other element.
            let texts: Vec<String> = sorted.iter().map(|row| row[0].to_string()).collect();
            assert_eq!(texts, ["{1}", "{1,5}", "{2}", "{NULL}"], "reopen {reopen}");
            // FIXME(pg-opfamily): MVCC refuses btarraycmp keys, because the function can fail
            // (DialectCompareFunc::infallible). PostgreSQL makes the index.
            let error = conn.execute("CREATE INDEX u_a ON u(a)").unwrap_err();
            assert_eq!(
                crate::error::sqlstate(error.core_error()),
                ERRCODE_FEATURE_NOT_SUPPORTED,
                "reopen {reopen}: {error}"
            );
            let schema = conn.inner().current_schema();
            let namespace = schema.namespace_named("public").unwrap();
            assert!(schema.get_index(namespace, "u", "u_a").is_none());
        }
    }

    #[test]
    fn postgres_rejects_without_rowid_schema() {
        let sql = "CREATE TABLE t(a text PRIMARY KEY, b int4) WITHOUT ROWID";
        assert!(
            !BTreeTable::from_stored_sql(&PostgresDialect, sql, 2, false)
                .unwrap()
                .has_rowid
        );
        let schema = Schema::default();
        let error = PostgresDialect
            .parse_table_sql(&schema, sql, 2)
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "PostgreSQL does not support WITHOUT ROWID table 't'"
        );
        assert!(PostgresDialect
            .parse_table_sql(&schema, "CREATE TABLE t(a text PRIMARY KEY, b int4)", 2)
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
            "pg_type",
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
        // The frontend serves some catalogs as virtual tables and some as stored tables.
        let kinds = |conn: &crate::session::PgConnection| {
            let schema = conn.inner().current_schema();
            catalog_names.map(
                |name| match schema.get_table(NamespaceId::ROOT, name).as_deref() {
                    Some(Table::Virtual(_)) => "virtual",
                    Some(Table::BTree(_)) => "stored",
                    Some(_) => "other",
                    None => "missing",
                },
            )
        };
        for mvcc in [false, true] {
            let db = crate::session::open_database_with_io(
                Arc::new(turso_core::MemoryIO::new()),
                "catalog.db",
                crate::OpenFlags::default(),
                crate::DatabaseOpts::new(),
            )
            .unwrap();
            let conn = crate::session::PgConnection::connect(&db).unwrap();
            if mvcc {
                conn.inner()
                    .pragma_update("journal_mode", "'mvcc'")
                    .unwrap();
            }
            let at_open = kinds(&conn);
            for (name, kind) in catalog_names.iter().zip(at_open) {
                assert_ne!(kind, "missing", "{name}");
            }
            assert_eq!(
                conn.prepare("SELECT setting FROM pg_settings WHERE name = 'search_path'")
                    .unwrap()
                    .run_collect_rows()
                    .unwrap(),
                vec![vec![Value::build_text("\"$user\", public")]]
            );
            let mut tables = conn
                .prepare("SELECT relname FROM pg_class WHERE relname = 'second_connection'")
                .unwrap();
            assert!(tables.run_collect_rows().unwrap().is_empty());
            let other = crate::session::PgConnection::connect(&db).unwrap();
            other
                .execute("CREATE TABLE second_connection (v INT)")
                .unwrap();
            tables.reset().unwrap();
            assert_eq!(
                tables.run_collect_rows().unwrap(),
                vec![vec![Value::build_text("second_connection")]]
            );
            conn.inner().force_reparse_schema().unwrap();
            assert_eq!(kinds(&conn), at_open);
            let mut error_info = conn
                .prepare("SELECT sql_error_code FROM pg_input_error_info('abc', 'integer')")
                .unwrap();
            assert_eq!(
                error_info.run_collect_rows().unwrap(),
                vec![vec![Value::build_text("22P02")]]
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
                // PostgreSQL has no ATTACH statement, so it is a syntax error.
                let error = conn
                    .execute(&sql)
                    .expect_err("PostgreSQL must reject ATTACH");
                assert_eq!(
                    crate::error::sqlstate(&error),
                    turso_pg_catalog::errcodes::ERRCODE_SYNTAX_ERROR,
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
                ERRCODE_FEATURE_NOT_SUPPORTED
            );
            assert!(!path.exists());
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
