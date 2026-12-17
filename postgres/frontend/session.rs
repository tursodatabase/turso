use std::borrow::Cow;
use std::collections::HashSet;
use std::num::NonZero;
use std::str;
use std::sync::Arc;
use std::task::Waker;

use crate::catalog::{self, ExecutionMode, PostgresDialect, BUILTIN_SCHEMA_NAMES};
use crate::descriptions::check_table_owner;
use crate::error::{
    in_failed_sql_transaction_error, not_supported, sql_parse_error, sqlstate_error,
};
use crate::identifiers::PostgresIdentRules;
use crate::namespace::acl::{check_schema_privilege, check_schema_usage, has_schema_usage};
use crate::pg_type::{regtype_oid_of_text, type_exists, type_has_array, RegClassInput};
use crate::roles::connection_roles;
use crate::settings::{
    find_parameter, ConfigParameter, ConnectionSettings, Parameter, PgSessionState, SetRole,
    SettingScope,
};
use crate::sql_functions;
use crate::statement::{PgTxState, PostRunFn, StatementResultKind, TxRole};
use turso_core::ast::{self};
use turso_core::dialect::Dialect;
use turso_core::function::Func;
use turso_core::schema::ident::Ident;
use turso_core::schema::type_key::TypeKey;
use turso_core::schema::{Schema, Table};
use turso_core::security::permission::{Action, Object, PermissionDenied};
use turso_core::{
    Connection, IOResult, LimboError, Qualifier, RemovalScope, Result, Statement, StepResult, Value,
};
use turso_core::{DependentObject, NamespaceId, NamespaceRef};
use turso_pg_parser::cmdtag::CommandTag;
use turso_pg_parser::foreign_key_tables;
use turso_pg_parser::prepared::{PgExecuteStmt, PgPrepareStmt};
use turso_pg_parser::sqlstate::{
    SQLSTATE_ACTIVE_SQL_TRANSACTION, SQLSTATE_DEPENDENT_OBJECTS_STILL_EXIST,
    SQLSTATE_DUPLICATE_SCHEMA, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INSUFFICIENT_PRIVILEGE,
    SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_NAME, SQLSTATE_INVALID_PARAMETER_VALUE,
    SQLSTATE_INVALID_SCHEMA_NAME, SQLSTATE_IO_ERROR, SQLSTATE_OBJECT_NOT_IN_PREREQUISITE_STATE,
    SQLSTATE_RESERVED_NAME, SQLSTATE_UNDEFINED_FILE, SQLSTATE_UNDEFINED_OBJECT,
    SQLSTATE_UNDEFINED_TABLE, SQLSTATE_WRONG_OBJECT_TYPE,
};
use turso_pg_parser::translator::{
    check_enum_labels, create_table_if_not_exists_name, execution_takes_snapshot, frontend_stmt,
    is_drop_matview, is_information_schema_view, is_tx_exit_stmt, set_transaction_access_mode,
    unnamed_index_name, unqualified_create_table_name_location, unsupported_alter_enum,
    FrontendStmt, NameUse, PgCopyFromStmt, PgCreateSchemaStmt, PgDropRelationsStmt,
    PgDropSchemaStmt, PgGrantStmt, PgGrantTables, PgGrantee, PgSetStmt, PgSetTo, PgSetValue,
    PgShowStmt, PgTruncateStmt, PostgreSQLTranslator, SerialSequence, TranslateResult,
};
use turso_pg_parser::ParseError;
use turso_pg_parser::RegKind;
use turso_pg_parser::StatementTarget;

use crate::copy::parse_copy_text_format;
use turso_core::SessionRole;

#[derive(Clone)]
pub struct PgConnection {
    inner: Arc<PgConnectionInner>,
}

struct PgConnectionInner {
    conn: Arc<Connection>,
    tx: Arc<PgTxState>,
}

/// The transaction state of a session as PostgreSQL reports it in
/// ReadyForQuery: idle, inside a transaction block, or inside a failed
/// transaction block.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum TransactionState {
    Idle,
    Active,
    Aborted,
}

const SEARCH_PATH_SETTING: &str = "search_path";

pub(crate) const DEFAULT_SEARCH_PATH: &str = "\"$user\", public";

/// The features that the tursopg CLI and its server open a database with.
pub fn tursopg_database_opts() -> turso_core::DatabaseOpts {
    turso_core::DatabaseOpts::new()
        .with_views(true)
        .with_custom_types(true)
        .with_encryption(true)
        .with_index_method(true)
}

/// Open a database with the PostgreSQL schema dialect, resolving the IO
/// backend from `vfs` or the path like [`turso_core::Database::open_new`].
pub fn open_database(
    path: &str,
    vfs: Option<&str>,
    flags: turso_core::OpenFlags,
    opts: turso_core::DatabaseOpts,
) -> crate::Result<(Arc<dyn turso_core::IO>, Arc<turso_core::Database>)> {
    open_database_with_execution_mode(path, vfs, flags, opts, ExecutionMode::default())
}

/// Like [open_database], with control over how typed operations run.
pub fn open_database_with_execution_mode(
    path: &str,
    vfs: Option<&str>,
    flags: turso_core::OpenFlags,
    opts: turso_core::DatabaseOpts,
    execution: ExecutionMode,
) -> crate::Result<(Arc<dyn turso_core::IO>, Arc<turso_core::Database>)> {
    let io = match vfs {
        Some(vfs) => turso_core::Database::io_for_vfs(vfs)?,
        None => turso_core::Database::io_for_path(path)?,
    };
    let db = open_with_execution_mode(io.clone(), path, flags, opts, execution)?;
    Ok((io, db))
}

/// Open a database with the PostgreSQL schema dialect on an existing IO
/// backend.
pub fn open_database_with_io(
    io: Arc<dyn turso_core::IO>,
    path: &str,
    flags: turso_core::OpenFlags,
    opts: turso_core::DatabaseOpts,
) -> crate::Result<Arc<turso_core::Database>> {
    open_with_execution_mode(io, path, flags, opts, ExecutionMode::default())
}

fn open_with_execution_mode(
    io: Arc<dyn turso_core::IO>,
    path: &str,
    flags: turso_core::OpenFlags,
    opts: turso_core::DatabaseOpts,
    execution: ExecutionMode,
) -> crate::Result<Arc<turso_core::Database>> {
    let is_empty =
        turso_core::is_memory_like(path) || io.open_file(path, flags, true)?.size()? == 0;
    if !is_empty {
        refuse_a_file_with_tables_in_no_schema(&io, path, flags, opts)?;
    }
    let file = io.open_file(path, flags, true)?;
    let db_file = Arc::new(turso_core::storage::database::DatabaseFile::new(file));
    let options =
        turso_core::OpenOptions::new(Arc::new(PostgresDialect::with_execution_mode(execution)))
            .storage(db_file)
            .flags(flags)
            .db_opts(opts.with_mvcc(true));
    let mut state = crate::OpenDatabaseState::default();
    loop {
        match crate::open_database_async(
            &mut state,
            io.clone(),
            path,
            &options,
            turso_core::ConnectOpts::new(SessionRole::Superuser),
        )
        .map_err(|error| *error)?
        {
            IOResult::Done(db) => return Ok(db),
            IOResult::IO(completions) => completions.wait(io.as_ref())?,
        }
    }
}

/// Refuses an existing file whose tables are in no schema before it is
/// opened with MVCC, which converts a file that is not in MVCC mode yet:
/// looking at it read-only and without MVCC first leaves a refused file as
/// it was. A file in MVCC mode is not converted, so connecting checks it.
fn refuse_a_file_with_tables_in_no_schema(
    io: &Arc<dyn turso_core::IO>,
    path: &str,
    flags: turso_core::OpenFlags,
    opts: turso_core::DatabaseOpts,
) -> crate::Result<()> {
    let db = turso_core::Database::open(
        io.clone(),
        path,
        turso_core::OpenOptions::new(Arc::new(PostgresDialect::default()))
            .flags(flags | turso_core::OpenFlags::ReadOnly)
            .db_opts(opts.with_mvcc(false)),
    )?;
    if db.mvcc_enabled() {
        return Ok(());
    }
    let conn = db.connect(turso_core::ConnectOpts::new(SessionRole::Superuser))?;
    refuse_tables_in_no_schema(&conn)?;
    Ok(())
}

impl PgConnection {
    pub fn connect(db: &Arc<turso_core::Database>) -> crate::Result<Self> {
        Self::connect_with(db, turso_core::ConnectOpts::new(SessionRole::Superuser))
    }

    /// Opens a session on `db`, connecting with `opts`, such as the
    /// encryption key. The session has its own transaction and settings.
    pub fn connect_with(
        db: &Arc<turso_core::Database>,
        opts: turso_core::ConnectOpts,
    ) -> crate::Result<Self> {
        let conn = db.connect_with_hooks(opts, Arc::new(PgSessionState::default()))?;
        refuse_tables_in_no_schema(&conn)?;
        set_search_path(&conn, None, SettingScope::Session)?;
        Ok(Self {
            inner: Arc::new(PgConnectionInner {
                conn,
                tx: Arc::new(PgTxState::default()),
            }),
        })
    }

    pub fn inner(&self) -> &Arc<Connection> {
        &self.inner.conn
    }

    /// Record an error the caller raised on this session's behalf before
    /// reaching prepare — the wire server failing to parse a query string,
    /// for example. In PostgreSQL any error inside a transaction block
    /// aborts the block.
    pub fn abort_transaction_block_on_error(&self) {
        if !self.inner.conn.get_auto_commit() {
            self.inner.tx.abort();
        }
    }

    pub fn transaction_state(&self) -> TransactionState {
        if self.inner.tx.is_aborted() {
            TransactionState::Aborted
        } else if !self.inner.conn.get_auto_commit() {
            TransactionState::Active
        } else {
            TransactionState::Idle
        }
    }

    pub fn prepare(&self, sql: impl AsRef<str>) -> crate::Result<crate::Statement> {
        self.prepare_with_types(sql, &[])
    }

    /// Prepare with the parameter OIDs supplied by the client. Zero requests inference.
    pub fn prepare_with_types(
        &self,
        sql: impl AsRef<str>,
        parameters: &[u32],
    ) -> crate::Result<crate::Statement> {
        prepare_statement(&self.inner, sql.as_ref(), parameters).map_err(Into::into)
    }

    pub fn prepare_copy_to_stdout(
        &self,
        spec: &turso_pg_parser::copy::CopyToStdout,
    ) -> crate::Result<crate::Statement> {
        // Same aborted-block rules as prepare_statement: COPY is rejected
        // with 25P02 while the block is aborted, and a prepare error inside
        // a transaction block aborts it.
        if self.inner.tx.is_aborted() {
            return Err(in_failed_sql_transaction_error().into());
        }
        let result = crate::copy::prepare_copy_to_stdout(&self.inner.conn, spec);
        if result.is_err() && !self.inner.conn.get_auto_commit() {
            self.inner.tx.abort();
            self.inner.tx.mark_query_started();
        }
        result
            .map(|stmt| {
                crate::Statement::new(stmt)
                    .with_result_kind(StatementResultKind::CopyOut)
                    .with_tx_tracking(
                        Arc::clone(&self.inner.conn),
                        Arc::clone(&self.inner.tx),
                        TxRole::Other,
                    )
                    .with_query_start_marking(true)
            })
            .map_err(Into::into)
    }

    pub fn query(&self, sql: impl AsRef<str>) -> crate::Result<Option<crate::Statement>> {
        let sql = sql.as_ref().trim();
        if sql.is_empty() {
            return Ok(None);
        }
        self.prepare(sql).map(Some)
    }

    pub fn execute(&self, sql: impl AsRef<str>) -> crate::Result<()> {
        for stmt in self.query_runner(sql.as_ref().as_bytes()) {
            if let Some(mut stmt) = stmt? {
                turso_macros::funnel_bypass!(
                    id = "pg-nonblocking-step",
                    reason = "a blocking API for callers outside the nonblocking path",
                    stmt.run_ignore_rows()
                )?;
            }
        }
        Ok(())
    }

    pub fn close(&self) -> crate::Result<()> {
        self.inner.conn.close().map_err(Into::into)
    }

    pub fn pragma_update(&self, name: &str, value: impl std::fmt::Display) -> Result<()> {
        self.inner.conn.pragma_update(name, value)?;
        Ok(())
    }

    pub fn query_runner<'a>(&'a self, sql: &'a [u8]) -> PgQueryRunner<'a> {
        PgQueryRunner::new(&self.inner, sql)
    }
}

pub struct PgQueryRunner<'a> {
    conn: &'a Arc<PgConnectionInner>,
    stmts: Vec<String>,
    index: usize,
}

impl<'a> PgQueryRunner<'a> {
    fn new(conn: &'a Arc<PgConnectionInner>, sql: &'a [u8]) -> Self {
        let sql = str::from_utf8(sql).unwrap_or("");
        Self {
            conn,
            stmts: split_statements(sql)
                .unwrap_or_else(|_| vec![sql.trim().to_string()])
                .into_iter()
                .filter(|stmt| !stmt.trim().is_empty())
                .collect(),
            index: 0,
        }
    }
}

impl Iterator for PgQueryRunner<'_> {
    type Item = crate::Result<Option<crate::Statement>>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.index >= self.stmts.len() {
            return None;
        }

        let sql = &self.stmts[self.index];
        self.index += 1;
        let res = prepare_statement(self.conn, sql, &[])
            .map(Some)
            .map_err(Into::into);
        Some(res)
    }
}

pub fn split_statements(sql: &str) -> crate::Result<Vec<String>> {
    match turso_pg_parser::split_statements(sql) {
        Ok(stmts) if stmts.is_empty() && !sql.trim().is_empty() => Ok(vec![sql.trim().to_string()]),
        Ok(stmts) => Ok(stmts),
        // Preparing the whole text reports its syntax error, and none of its
        // statements run.
        Err(_) => Ok(vec![sql.trim().to_string()]),
    }
}

/// A database whose tables are in the root namespace, in no schema, was
/// made by an earlier version of tursopg or by SQLite. This version keeps
/// every table in a schema and would hide those, so it refuses the
/// database instead.
pub(crate) fn refuse_tables_in_no_schema(conn: &Arc<Connection>) -> Result<()> {
    let schema = conn.current_schema();
    let has_tables_in_no_schema =
        schema.tables(turso_core::NamespaceId::ROOT).any(|table| {
            table.btree().is_some() && !catalog::is_system_table_name(&table.legacy_name())
        }) || schema.views(turso_core::NamespaceId::ROOT).next().is_some();
    if has_tables_in_no_schema {
        return Err(sqlstate_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            "the database keeps its tables in no schema, as an earlier version of tursopg or \
             SQLite made it; this version does not open it",
            None,
        ));
    }
    Ok(())
}

fn apply_tx_access_mode(
    conn: &Arc<Connection>,
    tx: &PgTxState,
    read_only: bool,
) -> crate::Result<()> {
    if !read_only && conn.is_tx_read_only() {
        if tx.inside_savepoint() {
            return Err(sqlstate_error(
                SQLSTATE_ACTIVE_SQL_TRANSACTION,
                "cannot set transaction read-write mode inside a read-only transaction",
                None,
            )
            .into());
        }
        if tx.query_started() {
            return Err(sqlstate_error(
                SQLSTATE_ACTIVE_SQL_TRANSACTION,
                "transaction read-write mode must be set before any query",
                None,
            )
            .into());
        }
    }
    conn.set_tx_read_only(read_only);
    Ok(())
}

fn is_no_active_tx_error(e: &crate::Error) -> bool {
    matches!(e.core_error(), LimboError::NoActiveTransaction { .. })
}

fn is_nested_begin_error(e: &crate::Error) -> bool {
    matches!(e.core_error(), LimboError::TransactionAlreadyActive)
}

fn prepare_statement(
    pg_conn: &Arc<PgConnectionInner>,
    sql: &str,
    parameters: &[u32],
) -> Result<crate::Statement> {
    let sql = sql.trim();
    if sql.is_empty() {
        return Err(LimboError::InvalidArgument(
            "The supplied SQL string contains no statements".to_string(),
        ));
    }
    let was_aborted = pg_conn.tx.is_aborted();
    let result = prepare_statement_inner(pg_conn, sql, parameters).and_then(|mut stmt| {
        stmt.complete_types(parameters)?;
        Ok(stmt)
    });
    // In PostgreSQL any error inside a transaction block aborts the block,
    // including errors raised before execution: syntax errors, unknown
    // objects, unsupported statements. A snapshot-taking statement that
    // parses but fails later, like one naming an unknown table, has already
    // taken its snapshot in PostgreSQL, so it also counts as the
    // transaction's first query — unless the block was already aborted, in
    // which case PostgreSQL rejects it before doing anything.
    if result.is_err() && !pg_conn.conn.get_auto_commit() {
        pg_conn.tx.abort();
        if !was_aborted
            && turso_pg_parser::parse(sql).is_ok_and(|parsed| execution_takes_snapshot(&parsed))
        {
            pg_conn.tx.mark_query_started();
        }
    }
    result
}

fn prepare_statement_inner(
    pg_conn: &Arc<PgConnectionInner>,
    sql: &str,
    parameters: &[u32],
) -> Result<crate::Statement> {
    if !parameters.is_empty() {
        let schema = pg_conn.conn.current_schema();
        for &oid in parameters {
            if oid != 0 && crate::catalog::type_properties(&schema, i64::from(oid)).is_none() {
                return Err(crate::error::not_supported(format!("parameter type {oid}")));
            }
        }
    }
    let TranslatedStatement {
        query,
        types,
        translated,
        sql,
        result_kind,
        marks_query_start,
        enum_labels,
    } = match translate_statement(pg_conn, sql, parameters)? {
        Translation::Prepared(stmt) => return Ok(*stmt),
        Translation::Translated(translated) => *translated,
    };
    let conn = Arc::clone(&pg_conn.conn);
    let tx = Arc::clone(&pg_conn.tx);
    let role = tx_role(translated.cmd.stmt());
    let post_run = tx_state_post_run(pg_conn, translated.cmd.stmt(), role);

    if translated.prereqs.is_empty() && translated.postreqs.is_empty() {
        let labels_checked_first = enum_labels.is_err()
            && creates_type_with_free_name(&pg_conn.conn, translated.cmd.stmt());
        let prepared =
            if !query && matches!(translated.cmd, ast::Cmd::Stmt(ast::Stmt::Select(_))) {
                pg_conn.conn.prepare_generated_cmd(translated.cmd, &sql)
            } else {
                pg_conn.conn.prepare_translated_cmd(translated.cmd, &sql)
            }
            .map_err(schema_error);
        let stmt = match (labels_checked_first, enum_labels) {
            (true, Err(labels_error)) => {
                return Err(translation_error(&pg_conn.conn, labels_error))
            }
            (_, labels) => {
                let stmt = prepared?;
                labels.map_err(|e| translation_error(&pg_conn.conn, e))?;
                stmt
            }
        };
        return Ok(crate::Statement::new(stmt)
            .with_types(types)
            .with_result_kind(result_kind)
            .with_tx_tracking(conn, tx, role)
            .with_query_start_marking(marks_query_start)
            .with_post_run(post_run));
    }

    // Validate the prerequisites and the target command during prepare
    // without executing any writes. What follows the command names what the
    // command creates, so it can only be prepared once the command has run.
    // Side-effecting prerequisites run atomically with the command only when
    // the returned Statement is actually executed.
    for prereq in &translated.prereqs {
        let input = prereq.to_string();
        let _ = pg_conn
            .conn
            .prepare_translated_stmt(prereq.clone(), &input)
            .map_err(schema_error)?;
    }
    let cmd = translated.cmd;
    let inner = pg_conn
        .conn
        .prepare_translated_cmd(cmd.clone(), &sql)
        .map_err(schema_error)?;
    Ok(crate::Statement::with_deferred(
        inner,
        DeferredExecution::new(
            pg_conn,
            DeferredOperation::Translated {
                prereqs: translated.prereqs,
                cmd: Box::new(cmd),
                postreqs: translated.postreqs,
                sql: sql.into_owned(),
            },
        ),
    )
    .with_types(types)
    .with_result_kind(result_kind)
    .with_tx_tracking(conn, tx, role)
    .with_query_start_marking(marks_query_start)
    .with_post_run(post_run))
}

/// What [`translate_statement`] returns.
enum Translation<'a> {
    /// A statement that the frontend prepared without translating it.
    Prepared(Box<crate::Statement>),
    /// A statement translated to the statements that run it, not yet prepared.
    Translated(Box<TranslatedStatement<'a>>),
}

/// A PostgreSQL statement translated to the statements that run it.
struct TranslatedStatement<'a> {
    query: bool,
    types: turso_core::dialect::StatementTypes,
    translated: TranslateResult,
    /// The SQL text of the statement, rewritten when the frontend named
    /// what the statement creates.
    sql: Cow<'a, str>,
    result_kind: StatementResultKind,
    marks_query_start: bool,
    /// The result of checking the labels of `CREATE TYPE ... AS ENUM`.
    enum_labels: std::result::Result<(), ParseError>,
}

/// Parses `sql` and translates it, or prepares it when the frontend runs it
/// without translating it.
///
/// Never inlined: inlined into [`prepare_statement_inner`], the stack that
/// parsing and translating use would stay in use while the translated
/// statement is prepared, which recurses deep into the planner.
#[inline(never)]
fn translate_statement<'a>(
    pg_conn: &Arc<PgConnectionInner>,
    sql: &'a str,
    parameters: &[u32],
) -> Result<Translation<'a>> {
    reject_sqlite_catalog_access(sql)?;

    let parse_result = turso_pg_parser::parse(sql).map_err(crate::error::sql_parse_error)?;

    // In an aborted transaction block PostgreSQL accepts only the statements
    // that end it and rejects everything else with 25P02.
    if pg_conn.tx.is_aborted() && !is_tx_exit_stmt(&parse_result) {
        return Err(in_failed_sql_transaction_error());
    }

    if let Some(execute) = turso_pg_parser::prepared::try_extract_execute(&parse_result)
        .map_err(|e| translation_error(&pg_conn.conn, e))?
    {
        return Ok(Translation::Prepared(Box::new(execute_prepared(
            pg_conn, &execute,
        )?)));
    }

    // The single definition of what counts as the transaction's first
    // query, for every kind of statement this function returns.
    let marks_query_start = execution_takes_snapshot(&parse_result);
    let result_kind = if turso_pg_parser::returns_rows(&parse_result) {
        StatementResultKind::Rows
    } else {
        StatementResultKind::Command
    };

    check_statement_target(&pg_conn.conn, &parse_result)?;
    if let Some(stmt) = try_prepare_special(pg_conn, sql, &parse_result, result_kind)? {
        return Ok(Translation::Prepared(Box::new(
            stmt.with_tx_tracking(
                Arc::clone(&pg_conn.conn),
                Arc::clone(&pg_conn.tx),
                TxRole::Other,
            )
            .with_query_start_marking(marks_query_start),
        )));
    }

    let rewritten_sql = if let Some((location, schema)) =
        create_table_schema_from_search_path(pg_conn, &parse_result)?
    {
        Some(turso_pg_parser::qualify_name_at(sql, location, &schema))
    } else {
        unnamed_index_name(sql, &parse_result, |schema, table, name| {
            relation_name_is_taken(&pg_conn.conn, schema, table, name)
        })?
        .map(|(location, name)| turso_pg_parser::name_create_index(sql, location, &name))
    };
    let (sql, parse_result) = match rewritten_sql {
        Some(sql) => {
            let parse_result = turso_pg_parser::parse(&sql).map_err(sql_parse_error)?;
            (Cow::Owned(sql), parse_result)
        }
        None => (Cow::Borrowed(sql), parse_result),
    };
    // PostgreSQL skips CREATE TABLE IF NOT EXISTS of a table that exists
    // before it resolves any name of the statement, and it decides that when
    // the statement runs.
    if let Some(table) = create_table_if_not_exists_name(&parse_result) {
        if pg_conn
            .conn
            .create_table_if_not_exists_is_noop(&table)
            .map_err(schema_error)?
        {
            let operation = DeferredOperation::CreateTableIfNotExistsRecheck {
                table,
                sql: sql.into_owned(),
            };
            return Ok(Translation::Prepared(Box::new(
                crate::Statement::with_deferred(
                    noop_statement(&pg_conn.conn)?,
                    DeferredExecution::new(pg_conn, operation),
                )
                .with_result_kind(result_kind)
                .with_tx_tracking(
                    Arc::clone(&pg_conn.conn),
                    Arc::clone(&pg_conn.tx),
                    TxRole::Other,
                )
                .with_query_start_marking(marks_query_start),
            )));
        }
    }
    refuse_sequences_in_write_from(&pg_conn.conn, &parse_result)?;
    let (sql, parse_result) = resolve_reg_constants(&pg_conn.conn, sql, parse_result)?;
    // Keep this rewrite last: it writes engine names into the statement, and
    // only its own parse keeps a long engine name whole.
    let (sql, parse_result) = name_foreign_key_tables(&pg_conn.conn, sql, parse_result)?;
    let existing_generated = turso_pg_parser::alter_table_add_table(&parse_result)
        .and_then(|(schema, table)| {
            relation_lookup_namespaces(&pg_conn.conn, schema.as_deref())
                .into_iter()
                .find_map(|ns| {
                    pg_conn.conn.with_schema(ns.database_id(), |s| {
                        s.get_btree_table(ns.target.id, &table).map(|t| {
                            t.columns()
                                .iter()
                                .filter(|c| c.is_generated())
                                .map(|c| c.name.clone())
                                .collect::<Vec<_>>()
                        })
                    })
                })
        })
        .unwrap_or_default();
    if let Some((schema, table)) = turso_pg_parser::positional_insert_table(&parse_result) {
        let has_generated = relation_lookup_namespaces(&pg_conn.conn, schema.as_deref())
            .into_iter()
            .find_map(|ns| {
                pg_conn.conn.with_schema(ns.database_id(), |s| {
                    s.get_btree_table(ns.target.id, &table)
                        .map(|t| t.columns().iter().any(|c| c.is_generated()))
                })
            })
            .unwrap_or(false);
        if has_generated {
            return Err(sqlstate_error(
                SQLSTATE_FEATURE_NOT_SUPPORTED,
                format!(
                    "positional INSERT into table \"{table}\" with generated columns \
                     requires an explicit column list"
                ),
                None,
            ));
        }
    }
    let mut types = turso_core::dialect::StatementTypes::default();
    let conn_for_names = Arc::clone(&pg_conn.conn);
    let conn_for_functions = Arc::clone(&pg_conn.conn);
    let conn_for_types = Arc::clone(&pg_conn.conn);
    let conn_for_constraints = Arc::clone(&pg_conn.conn);
    // CREATE TABLE and ALTER TABLE ADD CONSTRAINT choose or check constraint
    // names in the schema of their table. A new table is in the schema that
    // the statement creates it in. The statement fails later for a table that
    // does not exist.
    let constraint_namespace = created_table(&pg_conn.conn, &parse_result)
        .map(|(namespace, _)| namespace)
        .or_else(|| {
            let (schema, table) = turso_pg_parser::alter_table_add_table(&parse_result)?;
            table_namespace(&pg_conn.conn, schema.as_deref(), &table)
        });
    // pg_constraint lists the constraints of the main database only.
    let constraint_names = constraint_namespace
        .as_ref()
        .filter(|namespace| namespace.database_id() == turso_core::MAIN_DB_ID)
        .map(|namespace| {
            catalog::constraint_names(&pg_conn.conn.current_schema(), namespace.target.id)
        })
        .unwrap_or_default();
    let translator = PostgreSQLTranslator::new()
        .with_source_text(&sql)
        .with_type_resolver(move |schema, name, resolution| {
            crate::pg_type::resolve_user_type(&conn_for_types, schema, name, resolution)
        })
        .with_relation_name_check(move |schema, name| {
            schema_has_relation(&conn_for_names, schema, name)
        })
        .with_scalar_function_check(move |name| is_scalar_function(&conn_for_functions, name))
        .with_type_modifier_check(crate::pg_type::check_written_modifiers)
        .with_internal_function_check(crate::procs::is_internal_name)
        .with_existing_generated_columns(existing_generated)
        .with_constraint_name_check(move |_, table, name| {
            constraint_namespace
                .as_ref()
                .map_or_else(NameUse::default, |namespace| {
                    constraint_name_use(
                        &conn_for_constraints,
                        namespace,
                        &constraint_names,
                        table,
                        name,
                    )
                })
        })
        .with_repeated_unique_column_check();
    let translator = translator.with_parameter_types(parameters.to_vec());
    let translated = translator
        .prepare_with_prereqs(&parse_result)
        .map_err(|e| translation_error(&pg_conn.conn, e))?;
    sql_functions::check_catalog_qualified_calls(
        &pg_conn.conn,
        &translated.catalog_qualified_calls,
    )?;
    let sql = splice_names(
        sql,
        &translator.type_name_splices(),
        &translated.chosen_constraint_names,
    )?;
    let sql = write_out_renamed_serial_columns(&pg_conn.conn, sql, &translated.serial_sequences)?;
    reject_catalog_dml(translated.cmd.stmt())?;
    reject_catalog_ddl(translated.cmd.stmt())?;
    if let ast::Stmt::AlterType {
        body: ast::AlterTypeBody::AddValue { position, .. },
        ..
    } = translated.cmd.stmt()
    {
        if let Some(reason) = unsupported_alter_enum(&sql, position.is_some()) {
            return Err(sqlstate_error(SQLSTATE_FEATURE_NOT_SUPPORTED, reason, None));
        }
        if !pg_conn.conn.get_auto_commit() {
            return Err(sqlstate_error(
                SQLSTATE_ACTIVE_SQL_TRANSACTION,
                "ALTER TYPE ... ADD cannot run inside a transaction block",
                None,
            ));
        }
    }
    match translated.cmd.stmt() {
        ast::Stmt::DropView { view_name, .. } => {
            let expected_kind = if is_drop_matview(&parse_result) {
                "materialized view"
            } else {
                "view"
            };
            reject_drop_of_other_relation_kind(&pg_conn.conn, view_name, expected_kind)?;
        }
        ast::Stmt::DropTable { tbl_name, .. } => {
            reject_drop_of_other_relation_kind(&pg_conn.conn, tbl_name, "table")?;
        }
        _ => {}
    }
    if matches!(translated.cmd, ast::Cmd::ExplainQueryPlan { .. }) {
        // EXPLAIN returns the plan columns from core, independent of the query targets.
        types.results = [23, 23, 23, 25]
            .map(|oid| ast::DialectType {
                id: ast::TypeId(oid),
                modifier: ast::TypeMod::NONE,
            })
            .to_vec();
    }
    Ok(Translation::Translated(Box::new(TranslatedStatement {
        query: turso_pg_parser::is_query(&parse_result),
        types,
        translated,
        sql,
        result_kind,
        marks_query_start,
        enum_labels: check_enum_labels(&parse_result),
    })))
}

/// Checks that the current role may create or alter what the statement
/// names as its target: CREATE on the schema of a new table, domain or
/// function, and the ownership of the table of ALTER TABLE, CREATE INDEX or
/// CREATE POLICY. PostgreSQL checks this before it resolves the types,
/// tables and functions that the statement names, and so does this function,
/// so that a role that may not run the statement learns that first, not that
/// it lacks USAGE on the schema of one of those names. Core checks the same
/// privileges again when it prepares the statement.
fn check_statement_target(
    conn: &Arc<Connection>,
    parse_result: &turso_pg_parser::ParseResult,
) -> Result<()> {
    let Some(target) = turso_pg_parser::statement_target(parse_result) else {
        return Ok(());
    };
    // As when core prepares the statement, see what other connections
    // committed: a table that one of them created is not missing.
    conn.maybe_update_schema();
    match target {
        StatementTarget::CreatedIn(schema) => {
            let schema = match schema {
                Some(schema) => schema,
                None => current_schema(conn).ok_or_else(no_schema_to_create_in)?,
            };
            check_schema_exists(conn, &schema)?;
            check_schema_privilege(conn, &schema, ast::Privilege::Create)
        }
        StatementTarget::FunctionCreatedIn(schema) => {
            check_create_function_in(conn, schema.as_deref())
        }
        StatementTarget::Table(schema, name) => check_table_owner(conn, schema.as_deref(), &name),
    }
}

/// The query that `PREPARE` kept, with the arguments of `execute` bound as
/// the extended protocol binds the parameters of a Bind message.
fn execute_prepared(
    pg_conn: &Arc<PgConnectionInner>,
    execute: &PgExecuteStmt,
) -> Result<crate::Statement> {
    let prepared = session_state(&pg_conn.conn)?
        .prepared(&execute.name)
        .map_err(|e| translation_error(&pg_conn.conn, e))?;
    if execute.args.len() != prepared.parameter_count {
        return Err(translation_error(
            &pg_conn.conn,
            turso_pg_parser::prepared::wrong_argument_count(&prepared.name),
        ));
    }
    let values = execute
        .args
        .iter()
        .map(|arg| match arg {
            Some(text) => crate::pg_type::oid_input(text),
            None => Ok(Value::Null),
        })
        .collect::<Result<Vec<_>>>()?;
    let tag = CommandTag::of(
        &turso_pg_parser::parse(&prepared.query).map_err(crate::error::sql_parse_error)?,
    );
    let mut stmt = prepare_statement_inner(
        pg_conn,
        &prepared.query,
        &vec![26; prepared.parameter_count],
    )?;
    for (i, value) in values.into_iter().enumerate() {
        let index = stmt
            .parameter_index(&format!("${}", i + 1))
            .or_else(|| NonZero::new(i + 1));
        if let Some(index) = index {
            stmt.bind_at(index, value)
                .map_err(crate::error::Error::into_core_error)?;
        }
    }
    Ok(stmt.with_executed_tag(tag))
}

/// Refuses the modifiers written after the types of a function, as
/// PostgreSQL does before it ignores them.
fn check_function_modifiers(
    definition: &turso_pg_parser::translator::SqlFunctionDefinition,
) -> std::result::Result<(), ParseError> {
    for parameter in &definition.parameters {
        crate::pg_type::check_written_modifiers(&parameter.type_name, &parameter.type_modifiers)?;
    }
    crate::pg_type::check_written_modifiers(
        &definition.return_type,
        &definition.return_type_modifiers,
    )
}

/// Prepares the query of a `PREPARE`, so that an error in it comes when
/// PREPARE runs, as in PostgreSQL. A write in a read-only transaction fails
/// when EXECUTE runs it.
fn check_prepare(pg_conn: &Arc<PgConnectionInner>, stmt: &PgPrepareStmt) -> Result<()> {
    match prepare_statement_inner(pg_conn, &stmt.query, &vec![26; stmt.parameter_count]) {
        Ok(_) | Err(LimboError::ReadOnly) => Ok(()),
        Err(error) => Err(error),
    }
}

/// Connection and session state changes that must follow a statement's
/// execute-time outcome, and error replacements that depend on it.
///
/// A non-nested BEGIN applies its access mode in the VDBE, so its post_run
/// only handles the nested case: PostgreSQL warns, keeps the transaction,
/// and still applies the access mode, which replaces the core error. A
/// COMMIT or ROLLBACK outside a transaction block warns and succeeds in
/// PostgreSQL, so the core error is dropped. Savepoint statements maintain
/// the per-savepoint access modes, which PostgreSQL restores when the
/// subtransaction ends.
fn tx_state_post_run(
    pg_conn: &Arc<PgConnectionInner>,
    stmt: &ast::Stmt,
    role: TxRole,
) -> PostRunFn {
    let conn = Arc::clone(&pg_conn.conn);
    let tx = Arc::clone(&pg_conn.tx);
    match role {
        TxRole::Begin => {
            let access_mode = match stmt {
                ast::Stmt::Begin { access_mode, .. } => *access_mode,
                _ => None,
            };
            Arc::new(move |result: crate::Result<()>| match result {
                Ok(()) => {
                    tx.transaction_began();
                    Ok(())
                }
                Err(ref e) if is_nested_begin_error(e) => {
                    if let Some(mode) = access_mode {
                        apply_tx_access_mode(&conn, &tx, mode == ast::AccessMode::ReadOnly)?;
                    }
                    Ok(())
                }
                other => other,
            })
        }
        TxRole::Commit | TxRole::Rollback => Arc::new(|result: crate::Result<()>| match result {
            Err(ref e) if is_no_active_tx_error(e) => Ok(()),
            other => other,
        }),
        TxRole::RollbackToSavepoint => {
            let name = savepoint_name(stmt);
            Arc::new(move |result: crate::Result<()>| {
                result?;
                if let Some(name) = &name {
                    tx.savepoint_rolled_back(&conn, name);
                }
                Ok(())
            })
        }
        TxRole::Other => match stmt {
            ast::Stmt::Savepoint { name } => {
                let name = name.as_str().to_string();
                Arc::new(move |result: crate::Result<()>| {
                    result?;
                    tx.savepoint_created(&conn, &name);
                    Ok(())
                })
            }
            ast::Stmt::Release { name } => {
                let name = name.as_str().to_string();
                Arc::new(move |result: crate::Result<()>| {
                    result?;
                    tx.savepoint_released(&conn, &name);
                    Ok(())
                })
            }
            _ => Arc::new(|result| result),
        },
    }
}

fn savepoint_name(stmt: &ast::Stmt) -> Option<String> {
    match stmt {
        ast::Stmt::Rollback {
            savepoint_name: Some(name),
            ..
        } => Some(name.as_str().to_string()),
        _ => None,
    }
}

fn tx_role(stmt: &ast::Stmt) -> TxRole {
    match stmt {
        ast::Stmt::Begin { .. } => TxRole::Begin,
        ast::Stmt::Commit { .. } => TxRole::Commit,
        ast::Stmt::Rollback {
            savepoint_name: Some(_),
            ..
        } => TxRole::RollbackToSavepoint,
        ast::Stmt::Rollback { .. } => TxRole::Rollback,
        _ => TxRole::Other,
    }
}

const PG_STMT_SAVEPOINT: &str = "__turso_pg_stmt";

#[derive(Clone, Copy, PartialEq, Eq)]
enum DeferredPhase {
    Start,
    Inspect,
    Savepoint,
    Execute,
    Release,
    Rollback,
    RollbackRelease,
    Done,
}

enum DeferredOperation {
    Translated {
        prereqs: Vec<ast::Stmt>,
        cmd: Box<ast::Cmd>,
        /// Statements that run after the command, as `ALTER SEQUENCE ...
        /// OWNED BY` does for a serial column's sequence.
        postreqs: Vec<ast::Stmt>,
        sql: String,
    },
    Frontend(FrontendStmt),
    /// CREATE TABLE IF NOT EXISTS of a table that existed when the statement
    /// was prepared. If the table is gone when the statement runs, `sql` is
    /// translated again then, because a name that the statement resolved
    /// before can now resolve to another relation or to none.
    CreateTableIfNotExistsRecheck {
        table: ast::QualifiedName,
        sql: String,
    },
}

enum DeferredCommand {
    Translated(ast::Cmd, String),
    /// A statement the frontend built as an AST, with no text of its own
    /// that a dialect parses: CREATE SCHEMA, DROP SCHEMA and GRANT.
    Ast(ast::Stmt),
    Postgres(String),
    Sqlite(String),
    /// A statement of the engine that writes a table of the frontend's own,
    /// which no role has the privilege to write.
    Engine(String),
}

struct DeferredStatement {
    command: DeferredCommand,
    context: CommandContext,
}

enum CommandContext {
    Default,
    SchemaElement {
        schema: String,
    },
    /// One statement of `DROP SCHEMA schema`. `scope` is the namespace of
    /// the schema.
    DropSchema {
        schema: String,
        scope: RemovalScope,
    },
    /// One statement of a DROP of tables or views with CASCADE. `scope` has
    /// all the relations that the DROP removes.
    Cascade {
        scope: RemovalScope,
    },
    /// One statement of a DROP of several tables or views without CASCADE.
    DropSeveral {
        scope: RemovalScope,
    },
    /// One statement of a TRUNCATE of several tables.
    TruncateSeveral {
        scope: RemovalScope,
    },
}

enum DeferredWork {
    Prerequisites(PrerequisiteState),
    Commands(CommandSequence),
    Copy(CopyState),
}

struct PrerequisiteState {
    commands: CommandSequence,
    /// The position of the command itself among the statements, after the
    /// prerequisites and before what follows it.
    target_index: usize,
    target_exists: bool,
}

struct CommandSequence {
    statements: Vec<DeferredStatement>,
    index: usize,
}

struct CopyState {
    stmt: PgCopyFromStmt,
    columns: usize,
    rows: Vec<Vec<Option<String>>>,
    sql: String,
    index: usize,
}

pub(crate) struct DeferredExecution {
    pg_conn: Arc<PgConnectionInner>,
    operation: DeferredOperation,
    work: Option<DeferredWork>,
    phase: DeferredPhase,
    active: Option<crate::Statement>,
    pub(crate) io_completions: Option<turso_core::types::IOCompletions>,
    cleaning_up: bool,
    pub(crate) was_in_tx: Option<bool>,
    savepoint_open: bool,
    error: Option<LimboError>,
    pub(crate) interrupted: bool,
}

impl DeferredExecution {
    fn new(pg_conn: &Arc<PgConnectionInner>, operation: DeferredOperation) -> Self {
        Self {
            pg_conn: Arc::clone(pg_conn),
            operation,
            work: None,
            phase: DeferredPhase::Start,
            active: None,
            io_completions: None,
            cleaning_up: false,
            was_in_tx: None,
            savepoint_open: false,
            error: None,
            interrupted: false,
        }
    }

    pub(crate) fn step(
        &mut self,
        inner: &mut Statement,
        waker: Option<&Waker>,
    ) -> Result<StepResult> {
        assert!(
            !self.cleaning_up,
            "deferred cleanup must finish before execution"
        );
        self.io_completions = None;
        loop {
            if self.phase == DeferredPhase::Done {
                return self.error.clone().map_or(Ok(StepResult::Done), Err);
            }
            match self.run_phase(inner) {
                Ok(IOResult::Done(())) => continue,
                Ok(IOResult::IO(io)) => {
                    io.set_waker(waker);
                    let result = if io.is_explicit_yield() {
                        StepResult::Yield
                    } else {
                        StepResult::IO
                    };
                    self.io_completions = Some(io);
                    return Ok(result);
                }
                Err(error) => self.fail(error),
            }
        }
    }

    fn run_phase(&mut self, inner: &mut Statement) -> Result<IOResult<()>> {
        use DeferredPhase::*;

        let context = match self.phase {
            Start => {
                self.start()?;
                return Ok(IOResult::Done(()));
            }
            Execute => self.work.as_ref().unwrap().context(),
            Inspect | Savepoint | Release | Rollback | RollbackRelease => &CommandContext::Default,
            Done => unreachable!(),
        };
        let conn = Arc::clone(&self.pg_conn.conn);
        match context {
            CommandContext::Default => self.run_phase_inner(inner),
            CommandContext::SchemaElement { schema } => {
                let setting = search_path_setting(&conn);
                let mut path = turso_pg_parser::quote_identifier(schema);
                let rest = setting.as_deref().unwrap_or(DEFAULT_SEARCH_PATH).trim();
                if !rest.is_empty() {
                    path = format!("{path}, {rest}");
                }
                set_search_path(&conn, Some(&path), SettingScope::Session)?;
                let result = self.run_phase_inner(inner);
                set_search_path(&conn, setting.as_deref(), SettingScope::Session)?;
                result
            }
            CommandContext::DropSchema { schema, scope } => {
                let schema = schema.clone();
                let scope = scope.clone();

                self.run_in_removal_scope(inner, scope)
                    .map_err(|error| unsupported_cascade_to_other_schemas(&schema, error))
            }
            CommandContext::Cascade { scope } => {
                let scope = scope.clone();

                self.run_in_removal_scope(inner, scope)
                    .map_err(unsupported_cascade_to_other_objects)
            }
            CommandContext::DropSeveral { scope } => {
                let scope = scope.clone();

                self.run_in_removal_scope(inner, scope)
                    .map_err(crate::error::several_dropped_objects_have_dependents)
            }
            CommandContext::TruncateSeveral { scope } => {
                let scope = scope.clone();
                self.run_in_removal_scope(inner, scope)
            }
        }
    }

    /// Runs one statement of a DROP or TRUNCATE that removes the objects of
    /// `scope` together. As in PostgreSQL, a dependent object in `scope`
    /// does not stop the removal, even in a cycle: the checks that refuse a
    /// removal skip the objects of the connection's removal scope, and DROP
    /// TABLE and TRUNCATE run no foreign key actions
    /// (`table_removal_runs_foreign_key_actions`). A dependent object
    /// outside `scope` still stops the statement, and the savepoint around
    /// the statements undoes the ones that ran before the refusal.
    fn run_in_removal_scope(
        &mut self,
        inner: &mut Statement,
        scope: RemovalScope,
    ) -> Result<IOResult<()>> {
        let conn = Arc::clone(&self.pg_conn.conn);
        conn.set_removal_scope(Some(scope));
        let result = self.run_phase_inner(inner);
        conn.set_removal_scope(None);
        result
    }

    fn run_phase_inner(&mut self, inner: &mut Statement) -> Result<IOResult<()>> {
        use DeferredPhase::*;

        match self.phase {
            Inspect => {}
            Savepoint | Execute | Release | Rollback | RollbackRelease => {
                if self.active.is_none() {
                    self.prepare_active()?;
                }
            }
            Start | Done => unreachable!(),
        }
        let Some(active) = self.active.as_mut() else {
            return Ok(IOResult::Done(()));
        };
        match self.phase {
            Rollback | RollbackRelease => active.set_query_timeout_override(Some(None)),
            _ if self.interrupted => active.interrupt(),
            _ => {}
        }
        let result = match self.phase {
            Inspect => self.work.as_mut().unwrap().inspect_nonblock(active),
            Savepoint | Execute | Release | Rollback | RollbackRelease => {
                active.run_ignore_rows_nonblock()
            }
            Start | Done => unreachable!(),
        }
        .map_err(crate::Error::into_core_error)?;
        match result {
            IOResult::IO(io) => return Ok(IOResult::IO(io)),
            IOResult::Done(()) => {}
        }
        match self.phase {
            Savepoint if self.interrupted => {
                self.savepoint_open = true;
                return Err(LimboError::Interrupt);
            }
            Inspect | Execute if self.interrupted => {
                return Err(LimboError::Interrupt);
            }
            _ => {}
        }
        self.finish_phase(inner)?;
        Ok(IOResult::Done(()))
    }

    fn prepare_active(&mut self) -> Result<()> {
        use DeferredPhase::*;

        let conn = &self.pg_conn.conn;
        let sql = self.phase_sql();
        self.active = match self.phase {
            Execute => {
                let active = self
                    .work
                    .as_ref()
                    .unwrap()
                    .prepare_active(&self.pg_conn, &sql)?;
                if active.is_none() {
                    self.phase = Release;
                }
                active
            }
            Savepoint | Release | Rollback | RollbackRelease => {
                Some(crate::Statement::new(conn.prepare_sqlite(&sql)?))
            }
            Start | Inspect | Done => unreachable!(),
        };
        Ok(())
    }

    fn finish_phase(&mut self, inner: &mut Statement) -> Result<()> {
        use DeferredPhase::*;

        self.phase = match self.phase {
            Inspect => {
                self.active = None;
                let needs_savepoint = self
                    .work
                    .as_mut()
                    .unwrap()
                    .finish_inspection(self.was_in_tx.unwrap())?;
                if needs_savepoint {
                    Savepoint
                } else {
                    Execute
                }
            }
            Savepoint => {
                self.active = None;
                self.savepoint_open = true;
                Execute
            }
            Execute => {
                let done = self
                    .work
                    .as_mut()
                    .unwrap()
                    .finish_statement(&mut self.active, inner)?;
                if !done {
                    return Ok(());
                }
                if self.savepoint_open {
                    Release
                } else {
                    Done
                }
            }
            Rollback if self.was_in_tx == Some(true) => {
                self.active = None;
                RollbackRelease
            }
            Release | Rollback | RollbackRelease => {
                self.active = None;
                self.savepoint_open = false;
                if self.phase == Release {
                    self.work.as_ref().unwrap().complete(inner);
                }
                Done
            }
            Start | Done => unreachable!(),
        };
        Ok(())
    }

    fn start(&mut self) -> Result<()> {
        let conn = &self.pg_conn.conn;
        self.was_in_tx = Some(!conn.get_auto_commit());
        if self.interrupted {
            return Err(LimboError::Interrupt);
        }
        self.work = self.operation.start(conn, &mut self.active)?;
        self.phase = match &self.work {
            None => DeferredPhase::Done,
            Some(_) if self.active.is_some() => DeferredPhase::Inspect,
            Some(_) => DeferredPhase::Savepoint,
        };
        Ok(())
    }

    fn phase_sql(&self) -> Cow<'_, str> {
        use DeferredPhase::*;

        match self.phase {
            Savepoint => format!("SAVEPOINT \"{PG_STMT_SAVEPOINT}\"").into(),
            Execute => self.work.as_ref().unwrap().sql(),
            Release | RollbackRelease => {
                format!("RELEASE SAVEPOINT \"{PG_STMT_SAVEPOINT}\"").into()
            }
            Rollback if self.was_in_tx == Some(true) => {
                format!("ROLLBACK TO SAVEPOINT \"{PG_STMT_SAVEPOINT}\"").into()
            }
            Rollback => Cow::Borrowed("ROLLBACK"),
            Start | Inspect | Done => unreachable!(),
        }
    }

    fn fail(&mut self, error: LimboError) {
        let cleaning_up = matches!(
            self.phase,
            DeferredPhase::Rollback | DeferredPhase::RollbackRelease
        );
        self.active = None;
        self.error = Some(error);
        if self.pg_conn.conn.get_auto_commit() {
            self.savepoint_open = false;
        }
        self.phase = if self.savepoint_open && !cleaning_up {
            DeferredPhase::Rollback
        } else {
            if self.savepoint_open {
                self.pg_conn.tx.abort();
            }
            DeferredPhase::Done
        };
    }

    pub(crate) fn reset(&mut self) -> Result<()> {
        loop {
            match self.cleanup_nonblock()? {
                IOResult::Done(()) => return Ok(()),
                IOResult::IO(io) => {
                    io.wait(self.active.as_ref().unwrap()._io())?;
                }
            }
        }
    }

    pub(crate) fn cleanup_nonblock(&mut self) -> Result<IOResult<()>> {
        if !self.cleaning_up {
            if let Some(io) = &self.io_completions {
                if !io.0.is_wait() && !io.finished() {
                    return Ok(IOResult::IO(turso_core::types::IOCompletions(io.0.clone())));
                }
            }
            let mut cleanup_error = self
                .io_completions
                .as_ref()
                .and_then(|io| io.get_error())
                .map(Into::into);
            if let Some(active) = self.active.as_mut() {
                match active.cleanup_nonblock() {
                    Ok(IOResult::IO(io)) => return Ok(IOResult::IO(io)),
                    Ok(IOResult::Done(())) => {}
                    Err(error) => {
                        cleanup_error.get_or_insert(error.into_core_error());
                    }
                }
            }
            self.error = cleanup_error;
            let active_result = self.active.as_mut().map_or(Ok(()), crate::Statement::reset);
            if let Err(error) = active_result {
                self.error.get_or_insert(error.into_core_error());
            }
            self.active = None;
            self.io_completions = None;
            self.cleaning_up = true;
            self.phase = if self.savepoint_open && !self.pg_conn.conn.get_auto_commit() {
                DeferredPhase::Rollback
            } else {
                DeferredPhase::Done
            };
        }
        while self.phase != DeferredPhase::Done {
            if self.active.is_none() {
                if let Err(error) = self.prepare_active() {
                    self.fail(error);
                    continue;
                }
            }
            let active = self.active.as_mut().unwrap();
            active.set_query_timeout_override(Some(None));
            match active.run_ignore_rows_nonblock() {
                Ok(IOResult::IO(io)) => return Ok(IOResult::IO(io)),
                Ok(IOResult::Done(())) => {
                    self.active = None;
                    self.phase =
                        if self.phase == DeferredPhase::Rollback && self.was_in_tx == Some(true) {
                            DeferredPhase::RollbackRelease
                        } else {
                            self.savepoint_open = false;
                            DeferredPhase::Done
                        };
                }
                Err(error) => self.fail(error.into_core_error()),
            }
        }
        let result = self.error.take().map_or(Ok(()), Err);
        self.phase = DeferredPhase::Start;
        self.work = None;
        self.was_in_tx = None;
        self.savepoint_open = false;
        self.interrupted = false;
        self.cleaning_up = false;
        result.map(|()| IOResult::Done(()))
    }
}

impl Drop for DeferredExecution {
    fn drop(&mut self) {
        if let Err(error) = self.reset() {
            self.pg_conn.tx.abort();
            tracing::error!("Failed to clean up PostgreSQL deferred statement: {error}");
        }
    }
}

impl DeferredOperation {
    fn start(
        &self,
        conn: &Arc<Connection>,
        active: &mut Option<crate::Statement>,
    ) -> Result<Option<DeferredWork>> {
        match self {
            Self::Translated {
                prereqs,
                cmd,
                postreqs,
                sql,
            } => {
                let translated = |stmt: &ast::Stmt| DeferredStatement {
                    command: DeferredCommand::Translated(
                        ast::Cmd::Stmt(stmt.clone()),
                        stmt.to_string(),
                    ),
                    context: CommandContext::Default,
                };
                let mut statements: Vec<_> = prereqs.iter().map(translated).collect();
                let target_index = statements.len();
                statements.push(DeferredStatement {
                    command: DeferredCommand::Translated((**cmd).clone(), sql.clone()),
                    context: CommandContext::Default,
                });
                statements.extend(postreqs.iter().map(translated));
                *active = prepare_create_table_target_check(conn, cmd)?.map(crate::Statement::new);
                Ok(Some(DeferredWork::Prerequisites(PrerequisiteState {
                    commands: CommandSequence {
                        statements,
                        index: 0,
                    },
                    target_index,
                    target_exists: false,
                })))
            }
            Self::CreateTableIfNotExistsRecheck { table, sql } => {
                // Core checks the privileges first, as PostgreSQL does.
                if conn
                    .create_table_if_not_exists_is_noop(table)
                    .map_err(schema_error)?
                {
                    return Ok(None);
                }
                Ok(Some(DeferredWork::Commands(CommandSequence {
                    statements: vec![DeferredStatement {
                        command: DeferredCommand::Postgres(sql.clone()),
                        context: CommandContext::Default,
                    }],
                    index: 0,
                })))
            }
            Self::Frontend(stmt) => {
                check_frontend_privileges(conn, stmt)?;
                let statements = match stmt {
                    FrontendStmt::ResetAll => {
                        reset_all_settings(conn)?;
                        return Ok(None);
                    }
                    FrontendStmt::DiscardAll => {
                        discard_all(conn)?;
                        return Ok(None);
                    }
                    FrontendStmt::Prepare(stmt) => {
                        session_state(conn)?
                            .prepare(stmt.clone())
                            .map_err(|e| translation_error(conn, e))?;
                        return Ok(None);
                    }
                    FrontendStmt::Deallocate(stmt) => {
                        let state = session_state(conn)?;
                        match &stmt.name {
                            Some(name) => state
                                .deallocate(name)
                                .map_err(|e| translation_error(conn, e))?,
                            None => state.deallocate_all(),
                        }
                        return Ok(None);
                    }
                    FrontendStmt::CreateSchema(stmt) => {
                        if conn.is_tx_read_only() {
                            return Err(LimboError::ReadOnly);
                        }
                        create_schema_commands(conn, stmt)?
                    }
                    FrontendStmt::DropSchema(stmt) => {
                        if conn.is_tx_read_only() {
                            return Err(LimboError::ReadOnly);
                        }
                        drop_schema_commands(conn, stmt)?
                    }
                    FrontendStmt::DropRelations(stmt) => {
                        if conn.is_tx_read_only() {
                            return Err(LimboError::ReadOnly);
                        }
                        drop_relations_commands(conn, stmt)?
                    }
                    FrontendStmt::CreateFunction(stmt) => {
                        if conn.is_tx_read_only() {
                            return Err(LimboError::ReadOnly);
                        }
                        vec![ast_statement(sql_functions::create_statement(conn, stmt)?)]
                    }
                    FrontendStmt::DropFunction(stmt) => {
                        if conn.is_tx_read_only() {
                            return Err(LimboError::ReadOnly);
                        }
                        sql_functions::drop_statement(conn, stmt)?
                            .map(ast_statement)
                            .into_iter()
                            .collect()
                    }
                    FrontendStmt::Truncate(stmt) => {
                        if conn.is_tx_read_only() {
                            return Err(LimboError::ReadOnly);
                        }

                        truncate_commands(conn, stmt)?
                    }
                    FrontendStmt::CopyFrom(stmt) => {
                        *active = Some(crate::Statement::new(prepare_copy_columns(
                            conn,
                            &stmt.table_name,
                            stmt.schema_name.as_deref(),
                        )?));
                        return Ok(Some(DeferredWork::Copy(CopyState {
                            stmt: stmt.clone(),
                            columns: 0,
                            rows: Vec::new(),
                            sql: String::new(),
                            index: 0,
                        })));
                    }
                    FrontendStmt::RefreshMatview(_) => {
                        if conn.is_tx_read_only() {
                            return Err(LimboError::ReadOnly);
                        }
                        return Ok(None);
                    }
                    FrontendStmt::CommentOn(stmt) => {
                        if conn.is_tx_read_only() {
                            return Err(LimboError::ReadOnly);
                        }
                        crate::descriptions::comment_statements(conn, stmt)?
                            .into_iter()
                            .map(engine_statement)
                            .collect()
                    }
                    FrontendStmt::Grant(stmt) => {
                        if conn.is_tx_read_only() {
                            return Err(LimboError::ReadOnly);
                        }
                        grant_commands(conn, stmt)?
                    }
                    FrontendStmt::Set(_)
                    | FrontendStmt::SetTransaction
                    | FrontendStmt::Show(_)
                    | FrontendStmt::CopyTo(_) => {
                        unreachable!()
                    }
                };
                if statements.is_empty() {
                    return Ok(None);
                }
                Ok(Some(DeferredWork::Commands(CommandSequence {
                    statements,
                    index: 0,
                })))
            }
        }
    }
}

impl DeferredWork {
    fn context(&self) -> &CommandContext {
        match self {
            Self::Prerequisites(state) => &state.commands.current().context,
            Self::Commands(commands) => &commands.current().context,
            Self::Copy(_) => &CommandContext::Default,
        }
    }

    fn inspect_nonblock(&mut self, active: &mut crate::Statement) -> crate::Result<IOResult<()>> {
        match self {
            Self::Prerequisites(state) => active.run_with_row_callback_nonblock(|row| {
                state.target_exists = row.get_value(0) == &Value::from_i64(1);
                Ok(())
            }),
            Self::Copy(state) => active.run_with_row_callback_nonblock(|_| {
                state.columns += 1;
                Ok(())
            }),
            Self::Commands(_) => unreachable!(),
        }
    }

    fn prepare_active(
        &self,
        pg_conn: &Arc<PgConnectionInner>,
        sql: &str,
    ) -> Result<Option<crate::Statement>> {
        match self {
            Self::Prerequisites(state) => state.commands.prepare_active(pg_conn, sql).map(Some),
            Self::Commands(commands) => commands.prepare_active(pg_conn, sql).map(Some),
            Self::Copy(state) => state.prepare_active(&pg_conn.conn, sql),
        }
    }

    fn finish_inspection(&mut self, was_in_tx: bool) -> Result<bool> {
        match self {
            Self::Prerequisites(state) => Ok(state.finish_inspection()),
            Self::Copy(state) => {
                state.finish_inspection(was_in_tx)?;
                Ok(true)
            }
            Self::Commands(_) => unreachable!(),
        }
    }

    fn finish_statement(
        &mut self,
        active: &mut Option<crate::Statement>,
        inner: &mut Statement,
    ) -> Result<bool> {
        match self {
            Self::Prerequisites(state) => {
                let done = state.commands.advance();
                let finished = active.take().unwrap();
                if done {
                    *inner = finished.inner;
                }
                Ok(done)
            }
            Self::Commands(commands) => {
                *active = None;
                Ok(commands.advance())
            }
            Self::Copy(state) => state.finish_statement(active),
        }
    }

    fn complete(&self, inner: &mut Statement) {
        match self {
            Self::Copy(state) => inner.set_n_change(state.rows.len() as i64),
            Self::Prerequisites(_) | Self::Commands(_) => {}
        }
    }

    fn sql(&self) -> Cow<'_, str> {
        match self {
            Self::Prerequisites(state) => state.commands.sql(),
            Self::Commands(commands) => commands.sql(),
            Self::Copy(state) => Cow::Borrowed(&state.sql),
        }
    }
}

impl PrerequisiteState {
    fn finish_inspection(&mut self) -> bool {
        if self.target_exists {
            // Only the command itself runs, which then does nothing, as
            // CREATE TABLE IF NOT EXISTS does: neither the prerequisites nor
            // what follows the command.
            self.commands.statements.truncate(self.target_index + 1);
            self.commands.index = self.target_index;
        }
        !self.target_exists
    }
}

impl CommandSequence {
    fn prepare_active(
        &self,
        pg_conn: &Arc<PgConnectionInner>,
        sql: &str,
    ) -> Result<crate::Statement> {
        let conn = &pg_conn.conn;
        Ok(match &self.current().command {
            DeferredCommand::Translated(cmd, _) => crate::Statement::new(
                conn.prepare_translated_cmd(cmd.clone(), sql)
                    .map_err(schema_error)?,
            ),
            DeferredCommand::Ast(stmt) => {
                crate::Statement::new(conn.prepare_ast_stmt(stmt.clone()).map_err(schema_error)?)
            }
            DeferredCommand::Postgres(_) => {
                prepare_statement_inner(pg_conn, sql, &[])?.without_tx_tracking()
            }
            DeferredCommand::Sqlite(_) => crate::Statement::new(conn.prepare_sqlite(sql)?),
            DeferredCommand::Engine(_) => {
                crate::Statement::new(conn.prepare_engine_schema_statement(sql)?)
            }
        })
    }

    fn advance(&mut self) -> bool {
        self.index += 1;
        self.index == self.statements.len()
    }

    fn sql(&self) -> Cow<'_, str> {
        match &self.current().command {
            DeferredCommand::Translated(_, sql)
            | DeferredCommand::Sqlite(sql)
            | DeferredCommand::Engine(sql)
            | DeferredCommand::Postgres(sql) => Cow::Borrowed(sql),
            DeferredCommand::Ast(stmt) => stmt.to_string().into(),
        }
    }

    fn current(&self) -> &DeferredStatement {
        &self.statements[self.index]
    }
}

impl CopyState {
    fn prepare_active(
        &self,
        conn: &Arc<Connection>,
        sql: &str,
    ) -> Result<Option<crate::Statement>> {
        let mut stmt = crate::Statement::new(prepare_copy_insert(conn, sql)?);
        if self.rows.is_empty() {
            return Ok(None);
        }
        bind_copy_row(&mut stmt, &self.rows[self.index])?;
        Ok(Some(stmt))
    }

    fn finish_inspection(&mut self, was_in_tx: bool) -> Result<()> {
        let (sql, rows) = prepare_copy_rows(&self.stmt, self.columns)?;
        self.sql = sql;
        self.rows = rows;
        if was_in_tx {
            return Err(LimboError::TransactionAlreadyActive);
        }
        Ok(())
    }

    fn finish_statement(&mut self, active: &mut Option<crate::Statement>) -> Result<bool> {
        let next = self.index + 1;
        if next == self.rows.len() {
            *active = None;
            return Ok(true);
        }
        let active = active.as_mut().unwrap();
        active.reset().map_err(crate::Error::into_core_error)?;
        active.clear_bindings();
        bind_copy_row(active, &self.rows[next])?;
        self.index = next;
        Ok(false)
    }
}

fn prepare_create_table_target_check(
    conn: &Arc<Connection>,
    cmd: &ast::Cmd,
) -> Result<Option<Statement>> {
    let ast::Cmd::Stmt(ast::Stmt::CreateTable {
        if_not_exists: true,
        tbl_name,
        ..
    }) = cmd
    else {
        return Ok(None);
    };
    let default_schema;
    let schema = match &tbl_name.namespace {
        Some(ns) => Some(ns.as_str()),
        None => {
            default_schema = current_schema(conn);
            default_schema.as_deref()
        }
    };
    let Some(namespace) = relation_lookup_namespaces(conn, schema).into_iter().next() else {
        return Ok(None);
    };
    let database = database_of(conn, &namespace);
    let name_collation = conn.with_schema(namespace.database_id(), |schema| {
        schema.ident_rules().collation().name()
    });
    let mut stmt = conn.prepare_sqlite(format!(
        "SELECT EXISTS (SELECT 1 FROM \"{database}\".sqlite_schema \
         WHERE type IN ('table', 'view') AND name COLLATE {name_collation} = ?1)"
    ))?;
    stmt.bind_at(
        NonZero::new(1).unwrap(),
        Value::build_text(namespace.mangle_name(tbl_name.name.as_str())),
    )?;
    Ok(Some(stmt))
}

/// `sql` with each table that a foreign key names replaced by the name the
/// table is stored under, so that the stored text of the statement names
/// the table as it is stored, which is how the text is read when the
/// schema loads. A table named with a schema is in that schema. A table
/// named without one is in the first schema of the search path that has
/// it, as in PostgreSQL, or else in the schema the statement creates its
/// table in, so a table can reference itself.
fn name_foreign_key_tables<'a>(
    conn: &Arc<Connection>,
    sql: Cow<'a, str>,
    mut parse_result: turso_pg_parser::ParseResult,
) -> Result<(Cow<'a, str>, turso_pg_parser::ParseResult)> {
    let tables = foreign_key_tables(&mut parse_result);
    if tables.is_empty() {
        return Ok((sql, parse_result));
    }
    let created = created_table(conn, &parse_result);
    // Resolve in source order so the first invalid target is reported first,
    // then rewrite from right to left so earlier byte offsets stay valid.
    let mut mangled = Vec::with_capacity(tables.len());
    for table in &tables {
        let name = table.name.as_str();
        let namespace = match table.schema.as_deref() {
            Some("pg_catalog") if catalog::is_catalog_relation_name(name) => {
                catalog_namespace(conn)
            }
            Some("pg_catalog") => {
                return Err(sqlstate_error(
                    SQLSTATE_UNDEFINED_TABLE,
                    format!("relation \"pg_catalog.{name}\" does not exist"),
                    None,
                ))
            }
            Some("information_schema") if is_information_schema_view(name) => {
                return Err(information_schema_view_error(name))
            }
            Some("information_schema") => {
                return Err(sqlstate_error(
                    SQLSTATE_UNDEFINED_TABLE,
                    format!("relation \"information_schema.{name}\" does not exist"),
                    None,
                ))
            }
            Some(schema) => {
                // Refuses main and temp, which name databases of the engine.
                turso_pg_parser::schema_qualifier(schema).map_err(sql_parse_error)?;
                let namespace = conn
                    .qualifier(schema)
                    .ok_or_else(|| undefined_schema(schema))?;
                check_schema_usage(conn, schema)?;
                namespace
            }
            None => foreign_key_table_namespace(conn, name, created.as_ref())?,
        };
        mangled.push((table.location, namespace.mangle_name(&table.name)));
    }
    let mut sql = sql.into_owned();
    for (location, engine_name) in mangled.into_iter().rev() {
        sql = turso_pg_parser::name_at(&sql, location, &engine_name).map_err(sql_parse_error)?;
    }
    // An engine name can be longer than PostgreSQL's identifier limit, where
    // `parse` cuts a name.
    let parse_result = turso_pg_parser::parse_stored_table(&sql).map_err(sql_parse_error)?;
    Ok((Cow::Owned(sql), parse_result))
}

/// Fails when the FROM list of an UPDATE, or the USING list of a DELETE, names
/// a sequence, because PostgreSQL cannot lock the rows of a sequence.
fn refuse_sequences_in_write_from(
    conn: &Arc<Connection>,
    parse_result: &turso_pg_parser::ParseResult,
) -> Result<()> {
    for (schema, name) in turso_pg_parser::write_from_relations(parse_result) {
        let is_sequence = relation_lookup_namespaces(conn, schema.as_deref())
            .into_iter()
            .find_map(|namespace| {
                conn.with_schema(namespace.database_id(), |s| {
                    let namespace = namespace.target.id;
                    let is_relation = s.get_table(namespace, &name).is_some()
                        || s.get_view(namespace, &name).is_some()
                        || s.get_materialized_view(namespace, &name).is_some();
                    let is_sequence = s.get_sequence(namespace, &name).is_some();
                    (is_relation || is_sequence).then_some(is_sequence)
                })
            })
            .unwrap_or(false);
        if is_sequence {
            return Err(sqlstate_error(
                SQLSTATE_WRONG_OBJECT_TYPE,
                format!("cannot lock rows in sequence \"{name}\""),
                None,
            ));
        }
    }
    Ok(())
}

/// `sql` with each regclass or regtype constant that the statement stores
/// replaced by the oid of its relation or type, as PostgreSQL does when it analyzes the
/// statement: a view, a default or a check then keeps the relation or type when it is
/// renamed, and a name with none fails the statement.
fn resolve_reg_constants<'a>(
    conn: &Arc<Connection>,
    sql: Cow<'a, str>,
    parse_result: turso_pg_parser::ParseResult,
) -> Result<(Cow<'a, str>, turso_pg_parser::ParseResult)> {
    let constants = turso_pg_parser::reg_constants_to_resolve(&parse_result);
    if constants.is_empty() {
        return Ok((sql, parse_result));
    }
    let created = created_table(conn, &parse_result);
    let mut sql = sql.into_owned();
    for constant in constants.iter().rev() {
        // The table that the statement creates does not exist yet, so a
        // constant that names it keeps its name.
        if constant.kind == RegKind::Class
            && names_created_table(conn, &constant.text, created.as_ref())
        {
            continue;
        }
        let oid = match constant.kind {
            RegKind::Class => crate::catalog::regclass_oid_of_text(conn, &constant.text)?,
            RegKind::Type => regtype_oid_of_text(conn, &constant.text)?,
        };
        sql = turso_pg_parser::replace_string_constant(&sql, constant.location, &oid.to_string())
            .map_err(sql_parse_error)?;
    }
    let parse_result = turso_pg_parser::parse(&sql).map_err(sql_parse_error)?;
    Ok((Cow::Owned(sql), parse_result))
}

/// Whether the regclass `text` names `created`, the table that the statement
/// creates.
fn names_created_table(
    conn: &Arc<Connection>,
    text: &str,
    created: Option<&(Qualifier, String)>,
) -> bool {
    let Some((namespace, table)) = created else {
        return false;
    };
    let Ok(RegClassInput::Name { schema, name }) = crate::pg_type::parse_regclass(text) else {
        return false;
    };
    name == *table
        && match schema {
            Some(schema) => conn
                .qualifier(&schema)
                .is_some_and(|qualifier| qualifier.target.id == namespace.target.id),
            None => true,
        }
}

/// The schema and name of the table that a CREATE TABLE statement creates.
fn created_table(
    conn: &Arc<Connection>,
    parse_result: &turso_pg_parser::ParseResult,
) -> Option<(Qualifier, String)> {
    let (schema, name) = turso_pg_parser::create_table_name(parse_result)?;
    let schema = match schema {
        Some(schema) => schema,
        None => current_schema(conn)?,
    };
    Some((conn.qualifier(&schema)?, name))
}

/// The schema that a foreign key target named without a schema is in, as
/// PostgreSQL finds it: the first schema of `current_schemas` that has a
/// relation of that name, counting the table the statement creates, which
/// PostgreSQL makes before its foreign keys. pg_catalog comes first unless
/// search_path lists it. With no such schema, it is the first schema of the
/// search path, where CREATE TABLE then finds no table. The relation can be
/// a view or a sequence, which CREATE TABLE then refuses.
fn foreign_key_table_namespace(
    conn: &Arc<Connection>,
    name: &str,
    created: Option<&(Qualifier, String)>,
) -> Result<Qualifier> {
    let schema = conn.current_schema();
    let is_in_main = |namespace: &Qualifier| namespace.database_id() == turso_core::MAIN_DB_ID;
    for schema_name in current_schemas(conn, true) {
        match schema_name.as_str() {
            "pg_catalog" if catalog::is_catalog_relation_name(name) => {
                return Ok(catalog_namespace(conn))
            }
            "information_schema" if is_information_schema_view(name) => {
                return Err(information_schema_view_error(name))
            }
            "pg_catalog" | "information_schema" => continue,
            _ => {}
        }
        let Some(namespace) = conn.qualifier(&schema_name).filter(is_in_main) else {
            continue;
        };
        let is_created = created.is_some_and(|(created_namespace, created_name)| {
            *created_namespace == namespace && created_name == name
        });
        if is_created || schema.relation_kind(namespace.target.id, name).is_some() {
            return Ok(namespace);
        }
    }
    conn.search_order()
        .into_iter()
        .find(is_in_main)
        .ok_or_else(|| {
            sqlstate_error(
                SQLSTATE_UNDEFINED_TABLE,
                format!("relation \"{name}\" does not exist"),
                None,
            )
        })
}

/// The namespace of the relations of pg_catalog. They are stored in the
/// main database, together with tables of the engine that a foreign key
/// must not name.
fn catalog_namespace(conn: &Connection) -> Qualifier {
    conn.qualifier("main")
        .expect("the main database always has a namespace")
}

/// The error for a foreign key to `name`, a view of information_schema.
fn information_schema_view_error(name: &str) -> LimboError {
    sqlstate_error(
        SQLSTATE_WRONG_OBJECT_TYPE,
        format!("referenced relation \"{name}\" is not a table"),
        None,
    )
}

/// Whether `stmt` is a CREATE TYPE whose type name no type of the connection
/// has.
fn creates_type_with_free_name(conn: &Connection, stmt: &ast::Stmt) -> bool {
    let ast::Stmt::CreateType { type_name, .. } = stmt else {
        return false;
    };
    conn.current_schema()
        .get_type_def_unchecked(type_name)
        .is_none()
}

/// Core reports a name whose namespace does not exist as a missing
/// database; in PostgreSQL that is a missing schema.
fn schema_error(error: LimboError) -> LimboError {
    let LimboError::InvalidArgument(message) = &error else {
        return error;
    };
    match message.strip_prefix("no such database: ") {
        Some(schema) => undefined_schema(schema),
        None => error,
    }
}

/// The schema that a CREATE TABLE statement naming its table without a
/// schema creates the table in, with the byte offset of the table name: the
/// first schema of `search_path` that exists, like PostgreSQL. None when the
/// statement is not such a CREATE TABLE.
fn create_table_schema_from_search_path(
    pg_conn: &Arc<PgConnectionInner>,
    parse_result: &turso_pg_parser::ParseResult,
) -> Result<Option<(usize, String)>> {
    let Some(location) = unqualified_create_table_name_location(parse_result) else {
        return Ok(None);
    };
    let schema = current_schema(&pg_conn.conn).ok_or_else(no_schema_to_create_in)?;
    Ok(Some((location, schema)))
}

/// PostgreSQL's error for a statement that creates an object without naming
/// a schema, when the search path has no schema to create it in.
fn no_schema_to_create_in() -> LimboError {
    sqlstate_error(
        SQLSTATE_INVALID_SCHEMA_NAME,
        "no schema has been selected to create in",
        None,
    )
}

/// Whether the schema of table `table` already has a table, index, view or
/// sequence named `name`, which makes PostgreSQL choose another name for a
/// new index on the table.
fn relation_name_is_taken(
    conn: &Arc<Connection>,
    schema: Option<&str>,
    table: &str,
    name: &str,
) -> Result<bool> {
    // The statement fails later for a table that does not exist.
    Ok(table_namespace(conn, schema, table)
        .is_some_and(|namespace| class_name_is_taken(conn, &namespace, name)))
}

/// Whether schema `schema` has a table, index, view or sequence named
/// `name`, which makes PostgreSQL name a serial column's sequence otherwise.
fn schema_has_relation(conn: &Arc<Connection>, schema: &str, name: &str) -> bool {
    relation_lookup_namespaces(conn, Some(schema))
        .iter()
        .any(|namespace| {
            conn.with_schema(namespace.database_id(), |s| {
                s.relation_kind(namespace.target.id, name).is_some()
            })
        })
}

/// What `namespace`, the schema of table `table`, uses `name` for: the name of
/// a relation, of a constraint, or of a constraint of `table` itself.
/// `constraint_names` has the names of the constraints of the schema.
/// PostgreSQL refuses a constraint name that ALTER TABLE ADD CONSTRAINT gives
/// if the name is already in use. If a statement gives no name, PostgreSQL
/// chooses a free name.
fn constraint_name_use(
    conn: &Arc<Connection>,
    namespace: &Qualifier,
    constraint_names: &catalog::ConstraintNames,
    table: &str,
    name: &str,
) -> NameUse {
    let tables = constraint_names.get(name);
    let table_oid =
        catalog::stored_relation_oid(&conn.current_schema(), namespace.target.id, table);
    NameUse {
        relation: class_name_is_taken(conn, namespace, name),
        constraint: tables.is_some(),
        constraint_of_table: tables
            .is_some_and(|tables| table_oid.is_some_and(|oid| tables.contains(&oid))),
    }
}

/// The namespace of the table `table`. If `schema` names a schema, the table is
/// in that schema. If not, this function finds the table in the order that core
/// uses: temp first, then the namespaces of the search path.
fn table_namespace(conn: &Arc<Connection>, schema: Option<&str>, table: &str) -> Option<Qualifier> {
    relation_lookup_namespaces(conn, schema)
        .into_iter()
        .find(|namespace| {
            conn.with_schema(namespace.database_id(), |s| {
                let ns = namespace.target.id;
                s.get_table(ns, table).is_some() && !s.is_materialized_view(ns, table)
            })
        })
}

/// Whether `namespace` has a table, index, view or sequence named `name`.
fn class_name_is_taken(conn: &Arc<Connection>, namespace: &Qualifier, name: &str) -> bool {
    conn.with_schema(namespace.database_id(), |s| {
        crate::classes::class_catalog(s)
            .is_some_and(|catalog| catalog.name_is_taken(namespace.target.id, name))
    })
}

/// Whether `name`, called with no arguments, resolves to a function that is
/// neither an aggregate nor a window function. The lookup order is core's:
/// the dialect's functions, then the registered ones.
fn is_scalar_function(conn: &Arc<Connection>, name: &str) -> bool {
    match PostgresDialect::default().resolve_function(name, 0) {
        Ok(Some(Func::Agg(_) | Func::Window(_))) => false,
        Ok(Some(_)) => true,
        Ok(None) => {
            conn.get_syms_functions()
                .iter()
                .any(|(function, is_aggregate, arg_count, _)| {
                    !is_aggregate
                        && matches!(arg_count, 0 | -1)
                        && function.eq_ignore_ascii_case(name)
                })
        }
        Err(_) => false,
    }
}

/// `sql` with each type name of `type_keys` replaced by its key, and with
/// `CONSTRAINT name` before each constraint of `constraint_names`. All the
/// byte offsets are in `sql` as it is now, so the changes go in from the last
/// offset to the first.
fn splice_names<'a>(
    sql: Cow<'a, str>,
    type_keys: &[(usize, String)],
    constraint_names: &[(usize, String)],
) -> Result<Cow<'a, str>> {
    if type_keys.is_empty() && constraint_names.is_empty() {
        return Ok(sql);
    }
    let mut splices: Vec<(usize, &str, bool)> = type_keys
        .iter()
        .map(|(location, key)| (*location, key.as_str(), true))
        .chain(
            constraint_names
                .iter()
                .map(|(location, name)| (*location, name.as_str(), false)),
        )
        .collect();
    splices.sort_by_key(|(location, ..)| std::cmp::Reverse(*location));
    let mut sql = sql.into_owned();
    for (location, name, is_type_key) in splices {
        sql = if is_type_key {
            turso_pg_parser::name_at(&sql, location, name).map_err(sql_parse_error)?
        } else {
            turso_pg_parser::name_added_constraint(&sql, location, name)
        };
    }
    Ok(Cow::Owned(sql))
}

/// `sql`, a CREATE TABLE statement, with each serial column whose sequence
/// is not named `<table>_<column>_seq` written out with its sequence. The
/// table is loaded from its stored text, which otherwise implies that name.
fn write_out_renamed_serial_columns<'a>(
    conn: &Arc<Connection>,
    sql: Cow<'a, str>,
    sequences: &[SerialSequence],
) -> Result<Cow<'a, str>> {
    let mut sql = sql;
    for sequence in sequences
        .iter()
        .filter(|sequence| !sequence.has_default_name)
    {
        let stored_name = stored_sequence_name(conn, &sequence.schema, &sequence.name)?;
        let parts: Vec<&str> = stored_name.iter().map(String::as_str).collect();
        let written_out = turso_pg_parser::write_out_serial_column(&sql, &sequence.column, &parts)
            .map_err(sql_parse_error)?;
        sql = Cow::Owned(written_out);
    }
    Ok(sql)
}

/// The name the stored text of a table calls sequence `name` of schema
/// `schema` by, which is how the loader resolves it: `public.name` for a
/// sequence of the public schema, otherwise the mangled name, which is how
/// the stored text names the table itself. The result is the parts of the name.
fn stored_sequence_name(conn: &Arc<Connection>, schema: &str, name: &str) -> Result<Vec<String>> {
    let namespace = relation_lookup_namespaces(conn, Some(schema))
        .into_iter()
        .next()
        .ok_or_else(|| undefined_schema(schema))?;
    Ok(if namespace.is_database() {
        vec!["public".to_string(), name.to_string()]
    } else {
        vec![namespace.mangle_name(name)]
    })
}

/// PostgreSQL refuses DROP TABLE, DROP VIEW and DROP MATERIALIZED VIEW on a
/// relation of another kind, but core's DROP VIEW drops both kinds of view
/// and its DROP TABLE does not find a view. The relation is the first table
/// or view named `view_name` in the databases that core looks it up in. A
/// view is materialized when it has a root page.
fn reject_drop_of_other_relation_kind(
    conn: &Arc<Connection>,
    view_name: &ast::QualifiedName,
    expected_kind: &str,
) -> Result<()> {
    let schema = view_name.namespace.as_ref().map(|name| name.as_str());
    let name = view_name.name.as_str();
    let Some(namespace) = namespace_with_relation(conn, schema, name) else {
        return Ok(());
    };
    let kind = conn.with_schema(namespace.database_id(), |schema| {
        let ns = namespace.target.id;
        if schema.is_materialized_view(ns, name) {
            "materialized view"
        } else if schema.get_view(ns, name).is_some() {
            "view"
        } else {
            "table"
        }
    });
    if kind != expected_kind {
        return Err(crate::error::wrong_relation_kind(name, expected_kind, kind));
    }
    Ok(())
}

/// The namespaces that a relation is looked up in, in order. A relation
/// named with a schema is in that schema. Otherwise it is looked up in the
/// same order as core does: temp first, then the namespaces of the search
/// path.
pub(crate) fn relation_lookup_namespaces(
    conn: &Arc<Connection>,
    schema: Option<&str>,
) -> Vec<Qualifier> {
    match schema {
        Some(schema) => conn.qualifier(schema).into_iter().collect(),
        None => {
            let has_temp = conn
                .list_all_databases()
                .iter()
                .any(|(id, _, _)| *id == turso_core::TEMP_DB_ID);
            has_temp
                .then(|| Qualifier::database("temp", turso_core::TEMP_DB_ID))
                .into_iter()
                .chain(conn.search_order())
                .collect()
        }
    }
}

/// The name of the database that has the objects of `namespace`, for
/// reading its sqlite_schema.
pub(crate) fn database_of(conn: &Connection, namespace: &Qualifier) -> String {
    conn.namespace_name(namespace.database_id())
        .expect("the database of a namespace has a name")
}

/// The first schema of `search_path` that exists, which is what PostgreSQL's
/// current_schema() returns. None when no schema of `search_path` exists.
/// The default search_path, "$user", public, gives public, since there is no
/// schema named after a user.
pub(crate) fn current_schema(conn: &Connection) -> Option<String> {
    conn.search_order()
        .into_iter()
        .next()
        .map(|namespace| namespace.name)
}

pub(crate) fn current_schemas(conn: &Connection, include_implicit: bool) -> Vec<String> {
    let mut schemas = Vec::new();
    for name in conn
        .search_path()
        .unwrap_or_else(|| vec!["public".to_owned()])
    {
        if catalog::namespace_exists(conn, &name)
            && has_schema_usage(conn, &name)
            && !schemas.contains(&name)
        {
            schemas.push(name);
        }
    }
    if include_implicit && !schemas.iter().any(|name| name == "pg_catalog") {
        schemas.insert(0, "pg_catalog".to_owned());
    }
    schemas
}

fn reject_catalog_dml(stmt: &ast::Stmt) -> Result<()> {
    let table_name = match stmt {
        ast::Stmt::Insert { tbl_name, .. } => Some(tbl_name.name.as_str()),
        ast::Stmt::Delete { tbl_name, .. } => Some(tbl_name.name.as_str()),
        ast::Stmt::Update(update) => Some(update.tbl_name.name.as_str()),
        _ => None,
    };

    let Some(table_name) = table_name else {
        return Ok(());
    };

    if !catalog::is_catalog_table_name(table_name) {
        return Ok(());
    }

    let verb = match stmt {
        ast::Stmt::Insert { .. } => "insert into",
        ast::Stmt::Delete { .. } => "delete from",
        ast::Stmt::Update { .. } => "update",
        _ => unreachable!(),
    };
    if catalog::is_catalog_view_name(table_name) {
        return Err(sqlstate_error(
            SQLSTATE_OBJECT_NOT_IN_PREREQUISITE_STATE,
            format!("cannot {verb} view \"{table_name}\""),
            None,
        ));
    }
    Err(sqlstate_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        format!("cannot {verb} pg_catalog table \"{table_name}\""),
        None,
    ))
}

/// Refuses a statement that changes the definition of a catalog table, as
/// PostgreSQL does. A table of the same name in a schema of the user's is
/// not a catalog table.
fn reject_catalog_ddl(stmt: &ast::Stmt) -> Result<()> {
    let (schema, table_name) = match stmt {
        ast::Stmt::AlterTable(ast::AlterTable { name, .. }) => {
            (name.namespace.as_ref(), &name.name)
        }
        ast::Stmt::DropTable { tbl_name, .. } | ast::Stmt::CreateTrigger { tbl_name, .. } => {
            (tbl_name.namespace.as_ref(), &tbl_name.name)
        }
        ast::Stmt::CreateIndex {
            idx_name, tbl_name, ..
        } => (idx_name.namespace.as_ref(), tbl_name),
        _ => return Ok(()),
    };
    let table_name = table_name.as_str();
    let is_in_catalog_schema = schema.is_none_or(|schema| schema.as_str() == "main");
    if !is_in_catalog_schema
        || !catalog::is_catalog_table_name(table_name)
        || catalog::is_catalog_view_name(table_name)
    {
        return Ok(());
    }
    Err(sqlstate_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        format!("permission denied: \"{table_name}\" is a system catalog"),
        None,
    ))
}

fn reject_sqlite_catalog_access(sql: &str) -> Result<()> {
    let lower = sql.to_ascii_lowercase();
    for table_name in ["sqlite_master", "sqlite_schema"] {
        if lower.contains(table_name) {
            return Err(sqlstate_error(
                SQLSTATE_UNDEFINED_TABLE,
                format!("no such table: {table_name}"),
                None,
            ));
        }
    }
    Ok(())
}

fn try_prepare_special(
    pg_conn: &Arc<PgConnectionInner>,
    sql: &str,
    parse_result: &turso_pg_parser::ParseResult,
    mut result_kind: StatementResultKind,
) -> Result<Option<crate::Statement>> {
    let Some(stmt) =
        frontend_stmt(sql, parse_result).map_err(|e| translation_error(&pg_conn.conn, e))?
    else {
        return Ok(None);
    };
    if let FrontendStmt::Prepare(prepare) = &stmt {
        check_prepare(pg_conn, prepare)?;
    }
    if let FrontendStmt::CreateFunction(create) = &stmt {
        check_function_modifiers(&create.definition)
            .map_err(|e| translation_error(&pg_conn.conn, e))?;
    }
    let stmt = match stmt {
        FrontendStmt::Set(set_stmt) => crate::Statement::new(handle_pg_set(pg_conn, &set_stmt)?),
        FrontendStmt::SetTransaction => prepare_set_transaction(pg_conn, parse_result)?,
        FrontendStmt::Show(show_stmt) => {
            crate::Statement::new(handle_pg_show(pg_conn, &show_stmt)?).with_text_results()
        }
        FrontendStmt::CopyTo(copy) => {
            result_kind = StatementResultKind::CopyOut;
            crate::Statement::new(crate::copy::prepare_copy_to_stdout(&pg_conn.conn, &copy)?)
        }
        stmt @ (FrontendStmt::ResetAll
        | FrontendStmt::DiscardAll
        | FrontendStmt::CreateSchema(_)
        | FrontendStmt::DropSchema(_)
        | FrontendStmt::DropRelations(_)
        | FrontendStmt::CreateFunction(_)
        | FrontendStmt::DropFunction(_)
        | FrontendStmt::Truncate(_)
        | FrontendStmt::CopyFrom(_)
        | FrontendStmt::RefreshMatview(_)
        | FrontendStmt::CommentOn(_)
        | FrontendStmt::Grant(_)
        | FrontendStmt::Prepare(_)
        | FrontendStmt::Deallocate(_)) => crate::Statement::with_deferred(
            noop_statement(&pg_conn.conn)?,
            DeferredExecution::new(pg_conn, DeferredOperation::Frontend(stmt)),
        ),
    };
    Ok(Some(stmt.with_result_kind(result_kind)))
}

/// The engine error for an error of the translator.
fn translation_error(conn: &Arc<Connection>, error: ParseError) -> LimboError {
    match error {
        ParseError::PgQuery(_) | ParseError::Sqlstate { .. } => sql_parse_error(error),
        ParseError::SchemaQualifiedName {
            ref kind,
            ref schema,
            ref name,
        } => {
            if let Err(missing_schema) = check_schema_exists(conn, schema) {
                return missing_schema;
            }
            // As in PostgreSQL, a role without USAGE on the schema learns
            // that, not whether the schema has the type.
            if let Err(denied) = check_schema_usage(conn, schema) {
                return denied;
            }
            if kind == "type" && !type_exists(conn, Some(schema), name) {
                return sqlstate_error(
                    SQLSTATE_UNDEFINED_OBJECT,
                    format!("type \"{schema}.{name}\" does not exist"),
                    None,
                );
            }
            sqlstate_error(SQLSTATE_FEATURE_NOT_SUPPORTED, error.to_string(), None)
        }
        ParseError::UnresolvedFunctionType {
            ref schema,
            ref name,
            ref full_name,
            is_array,
            used_as,
        } => {
            if let Some(schema) = schema {
                if let Err(missing_schema) = check_schema_exists(conn, schema) {
                    return missing_schema;
                }
                if let Err(denied) = check_schema_usage(conn, schema) {
                    return denied;
                }
            }
            let exists = if is_array {
                type_has_array(conn, schema.as_deref(), name)
            } else {
                type_exists(conn, schema.as_deref(), name)
            };
            if exists {
                sqlstate_error(SQLSTATE_FEATURE_NOT_SUPPORTED, error.to_string(), None)
            } else {
                sqlstate_error(
                    SQLSTATE_UNDEFINED_OBJECT,
                    used_as.missing_message(full_name),
                    None,
                )
            }
        }
    }
}

/// PostgreSQL applies SET TRANSACTION only inside a transaction block;
/// outside one it warns and changes nothing.
fn prepare_set_transaction(
    pg_conn: &Arc<PgConnectionInner>,
    parse_result: &turso_pg_parser::ParseResult,
) -> Result<crate::Statement> {
    let access_mode = set_transaction_access_mode(parse_result);
    let inner = noop_statement(&pg_conn.conn)?;
    let conn = pg_conn.conn.clone();
    let tx = Arc::clone(&pg_conn.tx);
    let post_run = std::sync::Arc::new(move |result: crate::Result<()>| {
        result?;
        if conn.get_auto_commit() {
            return Ok(());
        }
        if let Some(read_only) = access_mode {
            apply_tx_access_mode(&conn, &tx, read_only)?;
        }
        Ok(())
    });
    Ok(crate::Statement::new_with_post_run(inner, post_run))
}

/// Checks that the current role may run a statement that the frontend runs
/// itself, outside the privilege checks of core. Only a superuser may create
/// or drop schemas or read files. A function needs CREATE on its schema.
fn check_frontend_privileges(conn: &Connection, stmt: &FrontendStmt) -> Result<()> {
    if conn.current_role_is_superuser() {
        return Ok(());
    }
    let denial = match stmt {
        // Core checks the statements that these prepare.
        FrontendStmt::Set(_)
        | FrontendStmt::SetTransaction
        | FrontendStmt::Show(_)
        | FrontendStmt::ResetAll
        | FrontendStmt::DiscardAll
        | FrontendStmt::Prepare(_)
        | FrontendStmt::Deallocate(_)
        | FrontendStmt::CopyTo(_) => return Ok(()),
        // Who may grant or revoke on each table is decided from its stored
        // privileges when the engine's GRANT or REVOKE runs.
        FrontendStmt::Grant(_) => return Ok(()),
        // Who may comment on an object is decided when the object is found.
        FrontendStmt::CommentOn(_) => return Ok(()),
        // Core checks each DROP or TRUNCATE statement that the frontend runs
        // for it.
        FrontendStmt::DropRelations(_) | FrontendStmt::Truncate(_) => return Ok(()),
        FrontendStmt::CreateSchema(_) => PermissionDenied::privilege(
            Action::Create,
            Object::Database(catalog::db_name_from_path(conn.db_file_path())),
        ),
        FrontendStmt::DropSchema(stmt) => {
            PermissionDenied::owner(Action::Drop, Object::Schema(stmt.name.clone()))
        }
        FrontendStmt::CreateFunction(stmt) => {
            return check_create_function_in(conn, stmt.schema.as_deref())
        }
        // Who may drop a function is decided when the function is found.
        FrontendStmt::DropFunction(_) => return Ok(()),
        FrontendStmt::CopyFrom(stmt) => {
            PermissionDenied::privilege(Action::Read, Object::File(stmt.filename.clone()))
        }
        FrontendStmt::RefreshMatview(stmt) => {
            return Err(sqlstate_error(
                SQLSTATE_INSUFFICIENT_PRIVILEGE,
                format!("permission denied for materialized view {}", stmt.name),
                None,
            ));
        }
    };
    Err(LimboError::PermissionDenied(Box::new(denial)))
}

/// Fails unless the current role has CREATE on the schema that CREATE
/// FUNCTION makes a function of `schema` in.
fn check_create_function_in(conn: &Connection, schema: Option<&str>) -> Result<()> {
    let schema = sql_functions::creation_schema_name(conn, schema)?;
    check_schema_privilege(conn, &schema, ast::Privilege::Create)
}

/// The engine statement that stores a GRANT or REVOKE. The engine checks
/// the tables and the dialect the roles, tables first as in PostgreSQL. `ALL
/// TABLES IN SCHEMA` names the tables, views and materialized views of each
/// schema, `ALL SEQUENCES IN SCHEMA` its sequences, and no statement when
/// there are none.
fn grant_commands(conn: &Arc<Connection>, stmt: &PgGrantStmt) -> Result<Vec<DeferredStatement>> {
    let relations = match &stmt.tables {
        PgGrantTables::Schemas(schemas) => return grant_on_schemas_commands(stmt, schemas, conn),
        PgGrantTables::Named(tables) => tables.clone(),
        PgGrantTables::AllInSchemas(schemas) => {
            let mut relations = Vec::new();
            for schema in schemas {
                check_schema_exists(conn, schema)?;
                let schema = schema.clone();
                // The catalog views are not listed among the schema's
                // objects. A GRANT on them changes nothing, since every role
                // reads them, but a REVOKE would leave every role reading
                // them.
                if stmt.revoke
                    && !stmt.on_sequences
                    && matches!(schema.as_str(), "pg_catalog" | "information_schema")
                {
                    return Err(not_supported(format!(
                        "REVOKE on the system catalogs of schema {schema}"
                    )));
                }
                relations.extend(
                    schema_objects(conn, &schema)?
                        .into_iter()
                        .filter_map(|object| match object {
                            SchemaObject::Table(name) | SchemaObject::View(name) => {
                                (!stmt.on_sequences).then_some(name)
                            }
                            SchemaObject::Sequence(name) => stmt.on_sequences.then_some(name),
                            SchemaObject::Type(_) => None,
                        })
                        .map(|name| {
                            ast::QualifiedName::fullname(
                                ast::Name::exact(schema.clone()),
                                ast::Name::exact(name),
                            )
                        }),
                );
            }
            relations
        }
    };
    if relations.is_empty() {
        // With no relation to change, the roles are still checked, as in
        // PostgreSQL; otherwise the dialect checks them.
        let roles = connection_roles(conn);
        for grantee in &stmt.roles {
            if let PgGrantee::Role(name) = grantee {
                if catalog::role_oid_by_name(&roles, name).is_none() {
                    return Err(crate::auth_members::role_does_not_exist(name));
                }
            }
        }
        return Ok(Vec::new());
    }
    Ok(vec![DeferredStatement {
        command: DeferredCommand::Ast(ast::Stmt::Grant(ast::Grant {
            revoke: stmt.revoke,
            objects: ast::GrantObjects::Relations {
                privileges: stmt.privileges.clone(),
                on_sequences: stmt.on_sequences,
                relations,
            },
            grantees: stmt.roles.iter().map(PgGrantee::to_ast).collect(),
        })),
        context: CommandContext::Default,
    }])
}

/// The engine statement that stores a GRANT or REVOKE on schemas. The
/// built-in schemas other than `public` have built-in rows that a statement
/// cannot replace, so a GRANT or REVOKE on one is refused.
fn grant_on_schemas_commands(
    stmt: &PgGrantStmt,
    schemas: &[String],
    conn: &Arc<Connection>,
) -> Result<Vec<DeferredStatement>> {
    let statement = if stmt.revoke { "REVOKE" } else { "GRANT" };
    for schema in schemas {
        check_schema_exists(conn, schema)?;
        if BUILTIN_SCHEMA_NAMES.contains(&schema.as_str()) {
            return Err(not_supported(format!("{statement} on schema {schema}")));
        }
    }
    Ok(vec![DeferredStatement {
        command: DeferredCommand::Ast(ast::Stmt::Grant(ast::Grant {
            revoke: stmt.revoke,
            objects: ast::GrantObjects::Schemas {
                // The parser refuses a privilege on columns of a schema.
                privileges: stmt
                    .privileges
                    .iter()
                    .map(|privilege| privilege.privilege)
                    .collect(),
                schemas: schemas
                    .iter()
                    .map(|schema| ast::Name::exact(schema.clone()))
                    .collect(),
            },
            grantees: stmt.roles.iter().map(PgGrantee::to_ast).collect(),
        })),
        context: CommandContext::Default,
    }])
}

fn check_schema_exists(conn: &Connection, schema: &str) -> Result<()> {
    if catalog::namespace_exists(conn, schema) {
        return Ok(());
    }
    Err(undefined_schema(schema))
}

/// PostgreSQL's error for a schema name that names no schema.
pub(crate) fn undefined_schema(schema: &str) -> LimboError {
    sqlstate_error(
        SQLSTATE_INVALID_SCHEMA_NAME,
        format!("schema \"{schema}\" does not exist"),
        None,
    )
}

fn noop_statement(conn: &Arc<Connection>) -> Result<Statement> {
    conn.prepare_sqlite("SELECT 0 WHERE 0")
}

fn handle_pg_set(pg_conn: &Arc<PgConnectionInner>, set_stmt: &PgSetStmt) -> Result<Statement> {
    let name = &set_stmt.name;
    let quote = |text: &str| format!("'{}'", text.replace('\'', "''"));
    let value = match (find_parameter(name), &set_stmt.to) {
        // A NULL value sets the default, as RESET does.
        (Some(_), PgSetTo::Default) => "NULL".to_string(),
        (Some(_), PgSetTo::Current) => format!("current_setting({})", quote(name)),
        (Some(Parameter::BuiltIn(ConfigParameter::SearchPath)), PgSetTo::Values(values)) => quote(
            &values
                .iter()
                .map(|value| {
                    value
                        .as_search_path_name()
                        .map(turso_pg_parser::quote_identifier)
                })
                .collect::<Option<Vec<_>>>()
                .ok_or_else(unsupported_set_value)?
                .join(", "),
        ),
        (Some(Parameter::Custom(_)), PgSetTo::Values(values)) => match values.as_slice() {
            [PgSetValue::Identifier(value)
            | PgSetValue::StringLiteral(value)
            | PgSetValue::Number(value)] => quote(value),
            [_] => return Err(unsupported_set_value()),
            _ => {
                return Err(sqlstate_error(
                    SQLSTATE_INVALID_PARAMETER_VALUE,
                    format!("SET {name} takes only one argument"),
                    None,
                ))
            }
        },
        (Some(Parameter::BuiltIn(parameter)), PgSetTo::Values(values)) => {
            if values.len() != 1 && !parameter.accepts_list() {
                return Err(sqlstate_error(
                    SQLSTATE_INVALID_PARAMETER_VALUE,
                    format!("SET {name} takes only one argument"),
                    None,
                ));
            }
            let values = values
                .iter()
                .map(|value| match value {
                    PgSetValue::Identifier(s)
                    | PgSetValue::StringLiteral(s)
                    | PgSetValue::Number(s) => Ok(s.as_str()),
                    PgSetValue::Bool(true) => Ok("on"),
                    PgSetValue::Bool(false) => Ok("off"),
                    _ => Err(unsupported_set_value()),
                })
                .collect::<Result<Vec<_>>>()?;
            quote(&values.join(", "))
        }
        (None, to) => {
            let command = match to {
                PgSetTo::Default => "RESET",
                PgSetTo::Values(_) | PgSetTo::Current => "SET",
            };
            return Err(not_supported(format!("{command} {name}")));
        }
    };
    // Change the setting when the statement runs, not when it is prepared.
    // set_config returns text, so IS NULL prevents SET from returning rows.
    pg_conn.conn.prepare(format!(
        "SELECT 0 WHERE set_config({}, {value}, {}) IS NULL",
        quote(name),
        set_stmt.is_local
    ))
}

fn handle_pg_show(pg_conn: &Arc<PgConnectionInner>, show_stmt: &PgShowStmt) -> Result<Statement> {
    let name = &show_stmt.name;
    // PostgreSQL names the column after the parameter, not after the name
    // SHOW was given.
    let column = match find_parameter(name) {
        Some(Parameter::BuiltIn(parameter)) => parameter.name().to_owned(),
        Some(Parameter::Custom(_)) => session_state(&pg_conn.conn)?
            .name_as_defined(name)
            .unwrap_or_else(|| name.clone()),
        None => return Err(not_supported(format!("SHOW {name}"))),
    };
    pg_conn.conn.prepare(format!(
        "SELECT current_setting('{}') AS {}",
        name.replace('\'', "''"),
        turso_pg_parser::quote_identifier(&column)
    ))
}

/// Sets every parameter to its default value, as RESET ALL does.
fn reset_all_settings(conn: &Connection) -> Result<()> {
    session_state(conn)?.mutate(conn, ConnectionSettings::reset_all);
    set_search_path(conn, None, SettingScope::Session)?;
    Ok(())
}

/// Resets the session as DISCARD ALL does, including the current role.
/// tursopg has no temporary tables, SQL-level prepared statements or cached
/// plans to drop. A server client's protocol-level prepared statements are
/// not dropped.
fn discard_all(conn: &Connection) -> Result<()> {
    if !conn.get_auto_commit() {
        return Err(sqlstate_error(
            SQLSTATE_ACTIVE_SQL_TRANSACTION,
            "DISCARD ALL cannot run inside a transaction block",
            None,
        ));
    }
    reset_all_settings(conn)?;
    conn.clear_sequence_currvals();
    set_role(conn, None, SettingScope::Session)?;
    session_state(conn)?.deallocate_all();
    Ok(())
}

/// `$user` stands for a schema named after the session user, which does
/// not exist, so it is not a name that core looks up.
pub(crate) fn set_search_path(
    conn: &Connection,
    value: Option<&str>,
    scope: SettingScope,
) -> Result<String> {
    let mut path = parse_search_path(value.unwrap_or(DEFAULT_SEARCH_PATH))?;
    path.retain(|name| name != "$user" && !is_core_database_name(name));
    session_state(conn)?.mutate(conn, |settings| {
        settings.set_search_path(Some(path.clone()), scope);
        settings.set(SEARCH_PATH_SETTING, value.map(str::to_owned), scope);
    });
    conn.set_search_path(Some(path));
    Ok(value.unwrap_or(DEFAULT_SEARCH_PATH).to_owned())
}

/// `main` and `temp` name databases in core, not PostgreSQL schemas, so a
/// search_path that lists them finds nothing there, as in PostgreSQL.
fn is_core_database_name(name: &str) -> bool {
    name.eq_ignore_ascii_case("main") || name.eq_ignore_ascii_case("temp")
}

/// Makes `value` the current role, as SET ROLE does. `none`, or no value,
/// makes the session's login role current again.
pub(crate) fn set_role(
    conn: &Connection,
    value: Option<&str>,
    scope: SettingScope,
) -> Result<String> {
    let role = match value.filter(|name| *name != "none") {
        None => None,
        Some(name) => {
            let roles = connection_roles(conn);
            let Some(role) = catalog::postgres_roles(&roles).find(|role| role.name == name) else {
                return Err(crate::auth_members::role_does_not_exist(name));
            };
            if !roles.can_set_role(conn.session_role(), role.id) {
                return Err(LimboError::PermissionDenied(Box::new(
                    PermissionDenied::privilege(Action::SetRole, Object::Role(name.to_owned())),
                )));
            }
            Some(SetRole {
                id: role.id,
                name: name.to_owned(),
            })
        }
    };
    let role_id = role
        .as_ref()
        .map_or_else(|| conn.session_role(), |role| role.id);
    session_state(conn)?.mutate(conn, |settings| settings.set_role(role, scope));
    conn.set_current_role(role_id);
    Ok(value.unwrap_or("none").to_owned())
}

pub(crate) fn search_path_setting(conn: &Connection) -> Option<String> {
    conn.context::<PgSessionState>()?
        .setting(SEARCH_PATH_SETTING)
}

pub(crate) fn set_custom_parameter(
    conn: &Connection,
    name: &str,
    value: Option<&str>,
    scope: SettingScope,
) -> Result<String> {
    if !is_valid_custom_parameter_name(name) {
        return Err(sqlstate_error(
            SQLSTATE_INVALID_NAME,
            format!("invalid configuration parameter name \"{name}\""),
            None,
        ));
    }
    session_state(conn)?.mutate(conn, |settings| {
        settings.set(name, value.map(str::to_owned), scope)
    });
    Ok(value.unwrap_or_default().to_owned())
}

pub(crate) fn custom_parameter(conn: &Connection, name: &str) -> Option<String> {
    let state = conn.context::<PgSessionState>()?;
    let name = name.to_ascii_lowercase();
    state
        .has_setting(&name)
        .then(|| state.setting(&name).unwrap_or_default())
}

pub(crate) fn session_state(conn: &Connection) -> Result<&PgSessionState> {
    conn.context::<PgSessionState>().ok_or_else(|| {
        LimboError::InvalidArgument("PostgreSQL session state is not initialized".to_string())
    })
}

/// The error of a SET whose value is valid in PostgreSQL but not of a kind
/// that tursopg stores for that parameter, such as a number in search_path.
fn unsupported_set_value() -> LimboError {
    sqlstate_error(SQLSTATE_FEATURE_NOT_SUPPORTED, "incorrect format", None)
}

fn is_valid_custom_parameter_name(name: &str) -> bool {
    name.contains('.') && name.split('.').all(is_simple_identifier)
}

fn is_simple_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_' || !first.is_ascii())
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$' || !c.is_ascii())
}

fn parse_search_path(value: &str) -> Result<Vec<String>> {
    turso_pg_parser::split_identifier_string(value, ',').ok_or_else(|| {
        sqlstate_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            "invalid value for parameter \"search_path\"",
            None,
        )
    })
}

fn create_schema_commands(
    conn: &Arc<Connection>,
    stmt: &PgCreateSchemaStmt,
) -> Result<Vec<DeferredStatement>> {
    let name = stmt.name.clone();
    let already_exists = || {
        if stmt.if_not_exists {
            return Ok(Vec::new());
        }
        Err(sqlstate_error(
            SQLSTATE_DUPLICATE_SCHEMA,
            format!("schema \"{name}\" already exists"),
            None,
        ))
    };
    if conn.qualifier(&name).is_some() {
        return already_exists();
    }
    if name.starts_with("pg_") {
        return Err(sqlstate_error(
            SQLSTATE_RESERVED_NAME,
            format!(
                "unacceptable schema name \"{name}\": the prefix \"pg_\" is reserved for system schemas"
            ), None,
        ));
    }
    // A built-in schema that is not a namespace of core, which is
    // `information_schema`: the connection has no qualifier for it.
    if catalog::namespace_exists(conn, &name) {
        return already_exists();
    }

    if !stmt.elements.is_empty() && !conn.get_auto_commit() {
        return Err(sqlstate_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            "CREATE SCHEMA with schema elements cannot run inside a transaction block",
            None,
        ));
    }

    let mut commands = vec![DeferredStatement {
        command: DeferredCommand::Ast(ast::Stmt::CreateSchema {
            name: ast::Name::exact(name.clone()),
        }),
        context: CommandContext::Default,
    }];
    commands.extend(stmt.elements.iter().map(|sql| DeferredStatement {
        command: DeferredCommand::Postgres(sql.clone()),
        context: CommandContext::SchemaElement {
            schema: name.clone(),
        },
    }));
    Ok(commands)
}

fn drop_schema_commands(
    conn: &Arc<Connection>,
    stmt: &PgDropSchemaStmt,
) -> Result<Vec<DeferredStatement>> {
    let name = stmt.name.clone();
    // These schemas are rows of `pg_namespace` and not namespaces of core.
    if let Some((oid, _)) = crate::catalog::builtin_schemas().find(|(_, builtin)| *builtin == name)
    {
        if turso_pg_catalog::is_pinned_object(
            <turso_pg_catalog::PgNamespace as turso_pg_catalog::CatalogTable>::OID,
            oid,
        ) {
            return Err(sqlstate_error(
                SQLSTATE_DEPENDENT_OBJECTS_STILL_EXIST,
                format!("cannot drop schema {name} because it is required by the database system"),
                None,
            ));
        }
        // PostgreSQL drops information_schema with its views.
        return Err(not_supported(format!("DROP SCHEMA {name}")));
    }
    if !schema_exists(conn, &name) {
        if stmt.if_exists {
            return Ok(Vec::new());
        }
        return Err(undefined_schema(&name));
    }
    let objects = schema_objects(conn, &name)?;
    let namespace = conn.qualifier(&name).expect("the schema exists").target.id;
    let has_functions = sql_functions::schema_has_functions(conn, namespace);
    if !stmt.cascade && (!objects.is_empty() || has_functions) {
        return Err(sqlstate_error(
            SQLSTATE_DEPENDENT_OBJECTS_STILL_EXIST,
            format!("cannot drop schema \"{name}\" because other objects depend on it"),
            None,
        ));
    }
    reject_users_of_types_outside(conn, &name)?;

    if let Some(dependent) = sql_functions::dependent_on_schema_functions(conn, namespace)? {
        return Err(sqlstate_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            format!(
                "DROP SCHEMA \"{name}\" CASCADE is not supported when an object of another \
                 schema depends on an object of the schema: {dependent}"
            ),
            None,
        ));
    }

    let dropped_with_a_table = sequences_owned_by_tables(conn, &name, &objects);
    let mut commands: Vec<_> = views_of_other_schemas_that_read(conn, &name, &objects)
        .into_iter()
        .map(|sql| DeferredStatement {
            command: DeferredCommand::Postgres(sql),
            context: CommandContext::DropSchema {
                schema: name.clone(),
                scope: RemovalScope::Namespace(namespace),
            },
        })
        .collect();
    commands.extend(objects
        .iter()
        .filter(|object| {
            !matches!(object, SchemaObject::Sequence(sequence) if dropped_with_a_table.contains(sequence))
        })
        .map(|object| DeferredStatement {
            command: object.drop_command(&name),
            context: CommandContext::DropSchema {
                schema: name.clone(),
                scope: RemovalScope::Namespace(namespace),
            },
        }));
    if let Some(namespace) = conn.qualifier(&name) {
        let delete_comment = crate::descriptions::delete_schema_comment_statements(
            &conn.current_schema(),
            namespace.target.id,
        )?;
        commands.extend(delete_comment.into_iter().map(engine_statement));
    }
    commands.push(DeferredStatement {
        command: DeferredCommand::Ast(ast::Stmt::DropSchema {
            name: ast::Name::exact(name.clone()),
        }),
        context: CommandContext::DropSchema {
            schema: name,
            scope: RemovalScope::Namespace(namespace),
        },
    });
    Ok(commands)
}

/// Refuses DROP SCHEMA ... CASCADE when a column or a type of another schema
/// uses a type of the schema.
// FIXME(pg-depend): The users of a type are found by reading every table and type. The pg_depend rows of a type replace this scan, and CASCADE then drops them.
fn reject_users_of_types_outside(conn: &Arc<Connection>, schema_name: &str) -> Result<()> {
    let Some(namespace) = conn.qualifier(schema_name) else {
        return Ok(());
    };
    let namespace = namespace.target.id;
    let current = conn.current_schema();
    let dialect = conn.dialect();
    for type_def in current.type_registry().types_of(namespace) {
        if let Some(user) =
            current.first_use_of_type_outside(dialect.as_ref(), type_def, namespace)?
        {
            return Err(not_supported(format!(
                "DROP SCHEMA \"{schema_name}\" CASCADE with {user} that uses the type \"{}\"",
                type_def.display_name()
            )));
        }
    }
    Ok(())
}

fn engine_statement(sql: String) -> DeferredStatement {
    DeferredStatement {
        command: DeferredCommand::Engine(sql),
        context: CommandContext::Default,
    }
}

fn ast_statement(stmt: ast::Stmt) -> DeferredStatement {
    DeferredStatement {
        command: DeferredCommand::Ast(stmt),
        context: CommandContext::Default,
    }
}

/// The DROP statements that `stmt` runs, one for each relation: the
/// relations it names, and with CASCADE the views that read them. A relation
/// is dropped after the views among them that read it.
fn drop_relations_commands(
    conn: &Arc<Connection>,
    stmt: &PgDropRelationsStmt,
) -> Result<Vec<DeferredStatement>> {
    let schema = conn.current_schema();
    let if_exists = if stmt.if_exists { "IF EXISTS " } else { "" };
    // Core drops tables with DropTable and views and materialized views with
    // DropView, and names the relation the same way in its refusal.
    let object = if stmt.kind == "TABLE" {
        Object::Table
    } else {
        Object::View
    };
    let RelationTargets {
        missing: mut statements,
        found: targets,
        names_found,
    } = resolve_removal_targets(
        conn,
        &stmt.names,
        |quoted| format!("DROP {} {if_exists}{quoted}", stmt.kind),
        RemovalPrivilege::Owner(object),
        if stmt.if_exists {
            MissingName::Skipped
        } else {
            MissingName::Fails
        },
    )?;
    let relations: Vec<Relation> = targets.iter().map(|(target, _)| target.clone()).collect();
    let dropped = in_drop_order(&schema, &relations, stmt.cascade);

    for relation in &dropped {
        let target_sql = targets
            .iter()
            .find(|(target, _)| target == relation)
            .map(|(_, sql)| sql.clone());
        statements.extend(target_sql.or_else(|| drop_view_sql(&schema, relation)));
    }

    // PostgreSQL names the relation in its refusal when one name finds a
    // relation, as when IF EXISTS skips the other names, so that DROP runs as
    // a DROP of one relation. A relation named twice counts twice.
    let removes_one = names_found == 1;
    let scope = removal_scope_of(dropped);

    Ok(statements
        .into_iter()
        .map(|sql| DeferredStatement {
            command: DeferredCommand::Postgres(sql),
            context: if stmt.cascade {
                CommandContext::Cascade {
                    scope: scope.clone(),
                }
            } else if removes_one {
                CommandContext::Default
            } else {
                CommandContext::DropSeveral {
                    scope: scope.clone(),
                }
            },
        })
        .collect())
}

/// The TRUNCATE statements that `stmt` runs, one for each table.
fn truncate_commands(
    conn: &Arc<Connection>,
    stmt: &PgTruncateStmt,
) -> Result<Vec<DeferredStatement>> {
    let RelationTargets {
        missing: mut statements,
        found: targets,
        ..
    } = resolve_removal_targets(
        conn,
        &stmt.names,
        |quoted| format!("TRUNCATE {quoted}"),
        RemovalPrivilege::Truncate,
        MissingName::Fails,
    )?;
    let (relations, target_statements): (Vec<Relation>, Vec<String>) = targets.into_iter().unzip();
    statements.extend(target_statements);
    let scope = removal_scope_of(relations);

    Ok(statements
        .into_iter()
        .map(|sql| DeferredStatement {
            command: DeferredCommand::Postgres(sql),
            context: CommandContext::TruncateSeveral {
                scope: scope.clone(),
            },
        })
        .collect())
}

/// What a DROP or TRUNCATE needs on each relation that it names.
#[derive(Clone, Copy)]
enum RemovalPrivilege {
    /// The privileges of the owner, for DROP. The constructor names the
    /// relation in the refusal.
    Owner(fn(String) -> Object),
    /// The TRUNCATE privilege.
    Truncate,
}

/// What a DROP or TRUNCATE does at a name that finds no relation.
#[derive(Clone, Copy)]
enum MissingName {
    /// The statement fails there.
    Fails,
    /// The statement skips the name, as with IF EXISTS.
    Skipped,
}

/// The removal scope of a statement that removes `relations` together.
fn removal_scope_of(relations: Vec<Relation>) -> RemovalScope {
    RemovalScope::Relations(
        relations
            .into_iter()
            .map(|(namespace, name)| {
                (
                    namespace,
                    Ident::with_rules(name, PostgresIdentRules::get()),
                )
            })
            .collect(),
    )
}

/// The relations that the names of a DROP or TRUNCATE find.
struct RelationTargets {
    /// The SQL for each name that finds no relation, which runs first to
    /// report the error, or to do nothing with IF EXISTS.
    missing: Vec<String>,
    /// Each relation found, once, with its SQL, in the order written.
    found: Vec<(Relation, String)>,
    /// How many names find a relation, counting a relation each time a name
    /// finds it.
    names_found: usize,
}

/// Resolves the names of a DROP or TRUNCATE, and checks the privileges as
/// PostgreSQL checks them while it resolves the names, in the order
/// written: USAGE on a schema that a name writes, then `needed` on the
/// relation that the name finds, with core's own check of it. So a missing
/// privilege on a later relation wins over a dependent of an earlier one,
/// which the statements of the relations report. A name that finds nothing
/// ends the checks, because its statement runs first and fails, unless the
/// statement skips such names.
fn resolve_removal_targets(
    conn: &Arc<Connection>,
    names: &[Vec<String>],
    sql_for: impl Fn(&str) -> String,
    needed: RemovalPrivilege,
    missing_name: MissingName,
) -> Result<RelationTargets> {
    let mut checks = !conn.current_role_is_superuser();
    let mut missing = Vec::new();
    let mut found: Vec<(Relation, String)> = Vec::new();
    let mut names_found = 0;

    for name in names {
        let quoted: Vec<String> = name
            .iter()
            .map(|part| turso_pg_parser::quote_identifier(part))
            .collect();
        let sql = sql_for(&quoted.join("."));

        if let (true, [schema_name, _]) = (checks, name.as_slice()) {
            check_schema_usage(conn, schema_name)?;
        }

        match find_relation(conn, name) {
            Some(relation) => {
                names_found += 1;

                if checks {
                    let namespace = NamespaceRef {
                        database_id: turso_core::MAIN_DB_ID,
                        id: relation.0,
                    };

                    match needed {
                        RemovalPrivilege::Owner(object) => conn.check_drop_privilege(
                            namespace,
                            &relation.1,
                            object(relation.1.clone()),
                        )?,
                        RemovalPrivilege::Truncate => {
                            conn.check_truncate_privilege(namespace, &relation.1)?
                        }
                    }
                }

                if !found.iter().any(|(target, _)| *target == relation) {
                    found.push((relation, sql));
                }
            }
            None => {
                match missing_name {
                    MissingName::Fails => checks = false,
                    MissingName::Skipped => {}
                }

                missing.push(sql);
            }
        }
    }

    Ok(RelationTargets {
        missing,
        found,
        names_found,
    })
}

/// A table or view: its namespace and its name.
type Relation = (NamespaceId, String);

/// The table or view of the main database that `name` names: a relation
/// name, or a schema name and a relation name.
fn find_relation(conn: &Arc<Connection>, name: &[String]) -> Option<Relation> {
    let (schema_name, relation) = match name {
        [relation] => (None, relation),
        [schema_name, relation] => (Some(schema_name.as_str()), relation),
        _ => return None,
    };
    let namespace = namespace_with_relation(conn, schema_name, relation)?;
    (namespace.database_id() == turso_core::MAIN_DB_ID)
        .then(|| (namespace.target.id, relation.to_string()))
}

/// The first namespace that has a table, view or materialized view named
/// `name`, of the namespaces that a relation of schema `schema` is looked up
/// in.
fn namespace_with_relation(
    conn: &Arc<Connection>,
    schema: Option<&str>,
    name: &str,
) -> Option<Qualifier> {
    relation_lookup_namespaces(conn, schema)
        .into_iter()
        .find(|namespace| {
            conn.with_schema(namespace.database_id(), |schema| {
                let id = namespace.target.id;
                schema.get_table(id, name).is_some()
                    || schema.get_view(id, name).is_some()
                    || schema.is_materialized_view(id, name)
            })
        })
}

/// `relations` in an order in which they can be dropped: each one after the
/// views that depend on it in pg_depend. With `with_dependents` those views
/// are all in the result; otherwise only the ones among `relations` are.
fn in_drop_order(schema: &Schema, relations: &[Relation], with_dependents: bool) -> Vec<Relation> {
    let mut order: Vec<Relation> = Vec::new();
    for relation in relations {
        for dependent in crate::catalog::relation_dependents(schema, relation.0, &relation.1) {
            let view = match dependent.object {
                DependentObject::View { namespace, name } => (namespace, name),
                // A foreign key that references a dropped table is not
                // dropped. It refuses the DROP of that table, also with
                // CASCADE.
                DependentObject::ForeignKey { .. } => continue,
            };

            if (with_dependents || relations.contains(&view)) && !order.contains(&view) {
                order.push(view);
            }
        }
        if !order.contains(relation) {
            order.push(relation.clone());
        }
    }
    order
}

/// The statement that drops view `view`, when its namespace has a name.
fn drop_view_sql(schema: &Schema, view: &Relation) -> Option<String> {
    let schema_name = schema.namespace_name(view.0)?;
    Some(drop_relation_sql("VIEW", schema_name, &view.1))
}

/// `DROP ... CASCADE` drops the views that read what it drops. A statement
/// that still fails because another object depends on what it drops would
/// need that object dropped or changed too, as PostgreSQL does, which is not
/// supported (0A000).
fn unsupported_cascade_to_other_objects(error: LimboError) -> LimboError {
    if crate::error::sqlstate(&error) != SQLSTATE_DEPENDENT_OBJECTS_STILL_EXIST {
        return error;
    }
    let report = crate::error::ErrorReport::from(&error);
    sqlstate_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!(
            "DROP ... CASCADE is not supported when an object that is not a view depends on \
             what it drops: {}",
            report.detail.unwrap_or(report.message)
        ),
        None,
    )
}

/// The DROP VIEW statements for the views outside schema `schema` that read
/// the tables and views among `objects` of the schema, which DROP SCHEMA ...
/// CASCADE drops too, in an order in which they can be dropped.
fn views_of_other_schemas_that_read(
    conn: &Arc<Connection>,
    schema: &str,
    objects: &[SchemaObject],
) -> Vec<String> {
    let Some(namespace) = conn.qualifier(schema) else {
        return Vec::new();
    };
    let namespace = namespace.target.id;
    let current = conn.current_schema();
    let relations: Vec<Relation> = objects
        .iter()
        .filter_map(|object| match object {
            SchemaObject::View(name) | SchemaObject::Table(name) => Some((namespace, name.clone())),
            SchemaObject::Sequence(_) | SchemaObject::Type(_) => None,
        })
        .collect();
    in_drop_order(&current, &relations, true)
        .iter()
        .filter(|view| view.0 != namespace)
        .filter_map(|view| drop_view_sql(&current, view))
        .collect()
}

/// The sequences that the tables among `objects` of schema `schema` own.
fn sequences_owned_by_tables(
    conn: &Arc<Connection>,
    schema: &str,
    objects: &[SchemaObject],
) -> HashSet<String> {
    let Some(namespace) = conn.qualifier(schema) else {
        return HashSet::new();
    };
    let current = conn.current_schema();
    objects
        .iter()
        .filter_map(|object| match object {
            SchemaObject::Table(table) => Some(table),
            SchemaObject::View(_) | SchemaObject::Sequence(_) | SchemaObject::Type(_) => None,
        })
        .flat_map(|table| {
            crate::classes::owned_sequences(&current, namespace.target.id, table, None)
        })
        .collect()
}

/// `DROP SCHEMA schema CASCADE` drops the objects of the schema one statement
/// at a time. A statement that fails because an object outside the schema
/// depends on what it drops would need that object dropped too, as
/// PostgreSQL does, which is not supported (0A000).
fn unsupported_cascade_to_other_schemas(schema: &str, error: LimboError) -> LimboError {
    if crate::error::sqlstate(&error) != SQLSTATE_DEPENDENT_OBJECTS_STILL_EXIST {
        return error;
    }
    sqlstate_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!(
            "DROP SCHEMA \"{schema}\" CASCADE is not supported when an object of another schema \
             depends on an object of the schema: {error}"
        ),
        None,
    )
}

/// An object of a schema, which DROP SCHEMA ... CASCADE drops.
enum SchemaObject {
    View(String),
    Table(String),
    Sequence(String),
    Type(TypeKey),
}

impl SchemaObject {
    /// The command that drops the object.
    fn drop_command(&self, schema: &str) -> DeferredCommand {
        match self {
            SchemaObject::View(name) => {
                DeferredCommand::Sqlite(drop_relation_sql("VIEW", schema, name))
            }
            SchemaObject::Table(name) => {
                DeferredCommand::Sqlite(drop_relation_sql("TABLE", schema, name))
            }
            SchemaObject::Sequence(name) => {
                DeferredCommand::Sqlite(drop_relation_sql("SEQUENCE", schema, name))
            }
            SchemaObject::Type(key) => DeferredCommand::Ast(ast::Stmt::DropType {
                if_exists: false,
                type_name: key.to_string(),
            }),
        }
    }
}

/// The statement that drops a relation, named with its schema so that the
/// search path does not change what it names.
fn drop_relation_sql(kind: &str, schema: &str, name: &str) -> String {
    format!(
        "DROP {kind} \"{}\".\"{}\"",
        schema.replace('"', "\"\""),
        name.replace('"', "\"\"")
    )
}

/// The objects of schema `schema`, in the order that DROP SCHEMA drops them:
/// views, tables, sequences, and types last.
fn schema_objects(conn: &Arc<Connection>, schema: &str) -> Result<Vec<SchemaObject>> {
    let Some(namespace) = conn.qualifier(schema) else {
        return Ok(Vec::new());
    };
    let namespace = namespace.target.id;
    let current = conn.current_schema();
    let is_user_object =
        |name: &str| !name.starts_with("sqlite_") && !name.starts_with("__turso_internal_");
    let mut views: Vec<String> = current
        .views(namespace)
        .map(|(name, _)| name.to_string())
        .collect();
    let mut tables: Vec<String> = Vec::new();
    for table in current.tables(namespace) {
        let name = table.legacy_name();
        if !is_user_object(&name) || !matches!(table.as_ref(), Table::BTree(_)) {
            continue;
        }
        if current.is_materialized_view(namespace, &name) {
            views.push(name);
        } else {
            tables.push(name);
        }
    }
    let mut sequences: Vec<String> = current
        .sequences_by_name(namespace)
        .keys()
        .filter(|name| is_user_object(name))
        .cloned()
        .collect();
    views.sort();
    tables.sort();
    sequences.sort();
    let types = current.user_types_in_drop_order(namespace)?;
    Ok(views
        .into_iter()
        .map(SchemaObject::View)
        .chain(tables.into_iter().map(SchemaObject::Table))
        .chain(sequences.into_iter().map(SchemaObject::Sequence))
        .chain(
            types
                .into_iter()
                .map(|type_def| SchemaObject::Type(type_def.key().clone())),
        )
        .collect())
}

/// Whether `schema_name` is a schema: a namespace stored in the main
/// database. `main` and `temp` name databases, not schemas.
fn schema_exists(conn: &Connection, schema_name: &str) -> bool {
    conn.qualifier(schema_name)
        .is_some_and(|namespace| !namespace.is_database())
}

fn prepare_copy_rows(
    stmt: &PgCopyFromStmt,
    column_count: usize,
) -> Result<(String, Vec<Vec<Option<String>>>)> {
    let data = std::fs::read_to_string(&stmt.filename).map_err(|e| {
        // The SQLSTATEs that PostgreSQL gives a failed open of a file.
        let sqlstate = match e.kind() {
            std::io::ErrorKind::NotFound => SQLSTATE_UNDEFINED_FILE,
            std::io::ErrorKind::PermissionDenied => SQLSTATE_INSUFFICIENT_PRIVILEGE,
            _ => SQLSTATE_IO_ERROR,
        };
        sqlstate_error(
            sqlstate,
            format!("COPY FROM: cannot read '{}': {}", stmt.filename, e),
            None,
        )
    })?;

    let table_name = match &stmt.schema_name {
        Some(schema) => format!("\"{schema}\".\"{}\"", stmt.table_name),
        None => format!("\"{}\"", stmt.table_name),
    };
    if column_count == 0 {
        return Err(sqlstate_error(
            SQLSTATE_UNDEFINED_TABLE,
            format!(
                "COPY FROM: table '{}' not found or has no columns",
                stmt.table_name
            ),
            None,
        ));
    }

    let (insert_cols, num_columns) = match &stmt.columns {
        Some(cols) => {
            let col_list = cols
                .iter()
                .map(|c| format!("\"{c}\""))
                .collect::<Vec<_>>()
                .join(", ");
            (format!(" ({col_list})"), cols.len())
        }
        None => (String::new(), column_count),
    };

    let placeholders = (0..num_columns).map(|_| "?").collect::<Vec<_>>().join(", ");
    let insert_sql = format!("INSERT INTO {table_name}{insert_cols} VALUES ({placeholders})");

    let delimiter = stmt
        .delimiter
        .as_ref()
        .and_then(|d| d.chars().next())
        .unwrap_or('\t');
    let null_string = stmt.null_string.as_deref().unwrap_or("\\N");

    let rows = parse_copy_text_format(&data, delimiter, null_string, num_columns, stmt.header)?;
    Ok((insert_sql, rows))
}

fn prepare_copy_insert(conn: &Arc<Connection>, sql: &str) -> Result<Statement> {
    let mut parser = turso_parser::parser::Parser::new(sql.as_bytes());
    let cmd = parser
        .next_cmd()
        .map_err(|e| sqlstate_error(SQLSTATE_INTERNAL_ERROR, e.to_string(), None))?;
    let Some(ast::Cmd::Stmt(mut stmt)) = cmd else {
        return Err(LimboError::InternalError(
            "COPY FROM builds no INSERT".into(),
        ));
    };
    let ast::Stmt::Insert {
        overriding_system_value,
        ..
    } = &mut stmt
    else {
        return Err(LimboError::InternalError(
            "COPY FROM builds no INSERT".into(),
        ));
    };
    *overriding_system_value = true;
    conn.prepare_ast_stmt(stmt)
}

fn bind_copy_row(stmt: &mut crate::Statement, row: &[Option<String>]) -> Result<()> {
    for (index, value) in row.iter().enumerate() {
        let value = value
            .as_ref()
            .map_or(Value::Null, |s| Value::build_text(s.clone()));
        stmt.bind_at(NonZero::new(index + 1).unwrap(), value)
            .map_err(crate::Error::into_core_error)?;
    }
    Ok(())
}

fn prepare_copy_columns(
    conn: &Arc<Connection>,
    table_name: &str,
    schema_name: Option<&str>,
) -> Result<Statement> {
    // The pragma runs as an engine statement, without the search path, so
    // a table named without a schema is looked up here, as a query would.
    let schema = match schema_name {
        Some(schema) => Some(schema.to_string()),
        None => relation_lookup_namespaces(conn, None)
            .into_iter()
            .find(|namespace| {
                namespace.database_id() == turso_core::MAIN_DB_ID
                    && conn
                        .current_schema()
                        .has_table(namespace.target.id, table_name)
            })
            .map(|namespace| namespace.name),
    };
    let sql = match schema {
        Some(schema) => format!("PRAGMA \"{schema}\".table_info('{table_name}')"),
        None => format!("PRAGMA table_info('{table_name}')"),
    };
    conn.prepare_internal(&sql)
}

#[cfg(test)]
mod tests {
    use super::{open_database_with_io, PgConnection};
    use crate::PostgresDialect;
    use std::sync::Arc;
    use turso_core::{
        Database, DatabaseOpts, MemoryIO, OpenFlags, OpenOptions, SessionRole, Value,
    };

    /// A connection to a database in memory without MVCC, which
    /// `open_database_with_io` turns on, and under which materialized
    /// views do not work.
    fn connect_without_mvcc() -> PgConnection {
        let io: Arc<dyn turso_core::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file(":memory:", turso_core::OpenFlags::default(), true)
            .unwrap();
        let options = OpenOptions::new(Arc::new(PostgresDialect::default()))
            .storage(Arc::new(turso_core::storage::database::DatabaseFile::new(
                file,
            )))
            .db_opts(DatabaseOpts::new().with_views(true));
        let mut state = crate::OpenDatabaseState::default();
        let db = loop {
            match crate::open_database_async(
                &mut state,
                io.clone(),
                ":memory:",
                &options,
                turso_core::ConnectOpts::new(SessionRole::Superuser),
            )
            .unwrap()
            {
                turso_core::IOResult::Done(db) => break db,
                turso_core::IOResult::IO(completions) => completions.wait(io.as_ref()).unwrap(),
            }
        };
        PgConnection::connect(&db).unwrap()
    }

    #[test]
    fn create_materialized_view_needs_usage_on_the_schemas_that_its_query_names() {
        let conn = connect_without_mvcc();
        conn.execute(
            "CREATE SCHEMA su; \
             CREATE TABLE su.t (x int); \
             GRANT SELECT ON su.t TO PUBLIC; \
             CREATE FUNCTION su.answer() RETURNS int LANGUAGE sql AS 'SELECT 42'; \
             CREATE ROLE creator; \
             GRANT CREATE ON SCHEMA public TO creator; \
             SET ROLE creator;",
        )
        .unwrap();
        for query in ["SELECT x FROM su.t", "SELECT su.answer() AS a"] {
            let error = conn
                .execute(format!("CREATE MATERIALIZED VIEW mv AS {query}"))
                .unwrap_err();
            assert_eq!(
                error.to_string(),
                "permission denied for schema su",
                "{query}"
            );
        }
    }

    #[test]
    fn a_materialized_view_of_a_schema_is_maintained_and_dropped_with_the_schema() {
        let conn = connect_without_mvcc();
        conn.execute(
            "CREATE SCHEMA app; \
             CREATE TABLE t (x int); \
             CREATE TABLE app.t (x int); \
             CREATE MATERIALIZED VIEW mv AS SELECT count(*) AS n FROM t; \
             CREATE MATERIALIZED VIEW app.mv AS SELECT count(*) AS n FROM t; \
             INSERT INTO t VALUES (1); \
             INSERT INTO app.t VALUES (1), (2);",
        )
        .unwrap();
        let count = |sql: &str| -> i64 {
            let mut rows = conn.query(sql).unwrap().unwrap();
            let turso_core::StepResult::Row = rows.step().unwrap() else {
                panic!("expected a row");
            };
            let turso_core::Value::Numeric(turso_core::Numeric::Integer(n)) =
                rows.row().unwrap().get_value(0)
            else {
                panic!("expected an integer");
            };
            *n
        };
        assert_eq!(count("SELECT n FROM mv"), 1);
        assert_eq!(count("SELECT n FROM app.mv"), 2);
        conn.execute("DROP SCHEMA app CASCADE").unwrap();
        assert!(conn.query("SELECT n FROM app.mv").is_err());
        assert_eq!(count("SELECT n FROM mv"), 1);
    }

    #[test]
    fn drop_view_refuses_a_relation_of_another_kind() {
        let db = Database::open(
            Arc::new(MemoryIO::new()),
            ":memory:",
            OpenOptions::new(Arc::new(PostgresDialect::default()))
                .db_opts(DatabaseOpts::new().with_views(true)),
        )
        .unwrap();
        let conn = PgConnection::connect(&db).unwrap();
        conn.execute(
            "CREATE TABLE t (a int); \
             CREATE MATERIALIZED VIEW m AS SELECT * FROM t;",
        )
        .unwrap();
        for (sql, error) in [
            (
                "DROP MATERIALIZED VIEW t",
                "\"t\" is not a materialized view",
            ),
            ("DROP VIEW m", "\"m\" is not a view"),
            ("DROP VIEW IF EXISTS public.m", "\"m\" is not a view"),
            ("DROP VIEW t", "\"t\" is not a view"),
        ] {
            let err = conn.execute(sql).unwrap_err();
            assert_eq!(err.to_string(), error, "{sql}");
            assert_eq!(err.sqlstate, "42809", "{sql}");
        }
        conn.execute("SELECT * FROM m; SELECT * FROM t;").unwrap();
        conn.execute("DROP MATERIALIZED VIEW m;").unwrap();
        assert!(conn.execute("SELECT * FROM m").is_err());
    }

    #[test]
    fn create_schema_on_an_in_memory_database_stores_the_schema_in_it() {
        for path in [":memory:", ":memory:named", "file::memory:"] {
            let db = open_database_with_io(
                Arc::new(MemoryIO::new()),
                path,
                turso_core::OpenFlags::default(),
                DatabaseOpts::new(),
            )
            .unwrap();
            let conn = PgConnection::connect(&db).unwrap();
            conn.execute("CREATE SCHEMA s").unwrap();
            assert!(
                conn.inner()
                    .qualifier("s")
                    .is_some_and(|namespace| !namespace.is_database()),
                "{path}"
            );
            let mut stmt = conn
                .inner()
                .prepare_internal("SELECT name FROM pragma_database_list")
                .unwrap();
            assert_eq!(
                stmt.run_collect_rows().unwrap(),
                vec![vec![Value::build_text("main")]],
                "{path}"
            );
        }
    }

    #[test]
    fn a_dropped_public_schema_stays_dropped_for_later_connections() {
        let db = open_database_with_io(
            Arc::new(MemoryIO::new()),
            ":memory:",
            OpenFlags::default(),
            DatabaseOpts::new(),
        )
        .unwrap();
        let conn = PgConnection::connect(&db).unwrap();
        conn.execute("CREATE TABLE t (x int)").unwrap();
        conn.execute("DROP SCHEMA public CASCADE").unwrap();

        let later = PgConnection::connect(&db).unwrap();
        assert!(later.inner().qualifier("public").is_none());
        let error = later
            .execute("CREATE TABLE t (x int)")
            .unwrap_err()
            .to_string();
        assert!(error.contains("no schema has been selected"), "{error}");
        later.execute("CREATE SCHEMA public").unwrap();
        later.execute("CREATE TABLE t (x int)").unwrap();
    }

    #[test]
    fn a_database_with_tables_in_no_schema_is_refused() {
        let db = Database::open(
            Arc::new(MemoryIO::new()),
            ":memory:",
            OpenOptions::new(Arc::new(PostgresDialect::default())),
        )
        .unwrap();
        db.connect(turso_core::ConnectOpts::new(SessionRole::Superuser))
            .unwrap()
            .execute("CREATE TABLE users (id INTEGER PRIMARY KEY)")
            .unwrap();
        let error = match PgConnection::connect(&db) {
            Ok(_) => panic!("expected the database to be refused"),
            Err(error) => error.to_string(),
        };
        assert!(error.contains("in no schema"), "{error}");
    }

    fn test_connection() -> super::PgConnection {
        let (io, db) = super::open_database(
            ":memory:",
            None,
            turso_core::OpenFlags::default(),
            turso_core::DatabaseOpts::new(),
        )
        .unwrap();
        drop(io);
        super::PgConnection::connect(&db).unwrap()
    }

    #[test]
    fn a_row_description_needs_an_oid_for_every_column() {
        let conn = test_connection();
        // Prepare the storage query alone to simulate losing the binding.
        for results in [
            vec![],
            vec![turso_core::ast::DialectType {
                id: turso_core::ast::TypeId(0),
                modifier: turso_core::ast::TypeMod::NONE,
            }],
        ] {
            let mut stmt = crate::Statement::new(conn.inner().prepare_sqlite("SELECT 1").unwrap())
                .with_types(turso_core::dialect::StatementTypes {
                    results,
                    parameters: vec![],
                })
                .with_result_kind(crate::StatementResultKind::Rows);
            let err = stmt.complete_types(&[]).expect_err("missing result OID");
            assert_eq!(crate::error::sqlstate(&err), "0A000");
        }
    }

    #[test]
    fn set_transaction_read_only_applies_inside_transaction() {
        let conn = test_connection();
        conn.execute("BEGIN").unwrap();
        conn.execute("SET TRANSACTION READ ONLY").unwrap();
        assert!(
            conn.inner().is_tx_read_only(),
            "SET TRANSACTION READ ONLY inside a transaction must set tx read-only mode"
        );
        conn.execute("SET TRANSACTION READ WRITE").unwrap();
        assert!(
            !conn.inner().is_tx_read_only(),
            "SET TRANSACTION READ WRITE inside a transaction must clear tx read-only mode"
        );
        conn.execute("ROLLBACK").unwrap();
    }

    #[test]
    fn set_transaction_read_only_outside_transaction_is_ignored() {
        let conn = test_connection();
        conn.execute("SET TRANSACTION READ ONLY").unwrap();
        assert!(
            !conn.inner().is_tx_read_only(),
            "SET TRANSACTION outside a transaction block must change nothing"
        );
    }

    #[test]
    fn set_transaction_read_write_after_first_query_is_rejected() {
        let conn = test_connection();
        conn.execute("BEGIN READ ONLY").unwrap();
        conn.execute("SELECT 1").unwrap();
        let err = conn.execute("SET TRANSACTION READ WRITE").unwrap_err();
        assert_eq!(err.sqlstate, "25001");
        assert_eq!(
            err.message,
            "transaction read-write mode must be set before any query"
        );
        assert!(
            conn.inner().is_tx_read_only(),
            "the rejected access-mode change must leave the transaction read-only"
        );
        conn.execute("ROLLBACK").unwrap();
    }

    #[test]
    fn set_transaction_read_only_after_first_query_is_allowed() {
        let conn = test_connection();
        conn.execute("BEGIN").unwrap();
        conn.execute("SELECT 1").unwrap();
        conn.execute("SET TRANSACTION READ ONLY").unwrap();
        assert!(
            conn.inner().is_tx_read_only(),
            "downgrading to READ ONLY after the first query must be allowed"
        );
        let err = conn.execute("SET TRANSACTION READ WRITE").unwrap_err();
        assert_eq!(
            err.sqlstate, "25001",
            "upgrading back to READ WRITE after the first query must be rejected"
        );
        conn.execute("ROLLBACK").unwrap();
    }

    #[test]
    fn set_transaction_same_mode_after_first_query_is_allowed() {
        let conn = test_connection();
        conn.execute("BEGIN READ ONLY").unwrap();
        conn.execute("SELECT 1").unwrap();
        conn.execute("SET TRANSACTION READ ONLY").unwrap();
        conn.execute("ROLLBACK").unwrap();
        conn.execute("BEGIN").unwrap();
        conn.execute("SELECT 1").unwrap();
        conn.execute("SET TRANSACTION READ WRITE").unwrap();
        conn.execute("ROLLBACK").unwrap();
    }

    #[test]
    fn set_transaction_does_not_count_as_a_query() {
        let conn = test_connection();
        conn.execute("BEGIN").unwrap();
        conn.execute("SET TRANSACTION READ ONLY").unwrap();
        conn.execute("SET TRANSACTION READ WRITE").unwrap();
        assert!(
            !conn.inner().is_tx_read_only(),
            "SET TRANSACTION itself must not block later access-mode changes"
        );
        conn.execute("ROLLBACK").unwrap();
    }

    #[test]
    fn set_transaction_prepared_but_never_run_changes_nothing() {
        let conn = test_connection();
        conn.execute("BEGIN").unwrap();
        let mut stmt = conn.prepare("SET TRANSACTION READ ONLY").unwrap();
        assert!(
            !conn.inner().is_tx_read_only(),
            "preparing SET TRANSACTION must not apply the access mode"
        );
        stmt.run_ignore_rows().unwrap();
        assert!(
            conn.inner().is_tx_read_only(),
            "running the prepared SET TRANSACTION must apply the access mode"
        );
        conn.execute("ROLLBACK").unwrap();
    }

    #[test]
    fn set_transaction_prepared_inside_transaction_runs_against_execute_time_state() {
        let conn = test_connection();
        conn.execute("BEGIN").unwrap();
        let mut stmt = conn.prepare("SET TRANSACTION READ ONLY").unwrap();
        conn.execute("ROLLBACK").unwrap();
        stmt.run_ignore_rows().unwrap();
        assert!(
            !conn.inner().is_tx_read_only(),
            "SET TRANSACTION run outside a transaction block must change nothing, \
             even when it was prepared inside one"
        );
    }

    #[test]
    fn set_transaction_applies_last_access_mode_option() {
        let conn = test_connection();
        conn.execute("BEGIN").unwrap();
        conn.execute("SET TRANSACTION READ WRITE, READ ONLY")
            .unwrap();
        assert!(
            conn.inner().is_tx_read_only(),
            "the last access-mode option must win"
        );
        conn.execute("ROLLBACK").unwrap();
    }

    #[test]
    fn nested_begin_keeps_transaction_and_applies_access_mode() {
        let conn = test_connection();
        conn.execute("CREATE TABLE t (a int)").unwrap();
        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO t VALUES (1)").unwrap();
        conn.execute("BEGIN READ ONLY").unwrap();
        assert!(
            !conn.inner().get_auto_commit(),
            "nested BEGIN must keep the open transaction"
        );
        assert!(
            conn.inner().is_tx_read_only(),
            "nested BEGIN READ ONLY must apply its access mode"
        );
        let err = conn.execute("BEGIN READ WRITE").unwrap_err();
        assert_eq!(
            err.sqlstate, "25001",
            "nested BEGIN READ WRITE after the first query of a read-only \
             transaction must be rejected like SET TRANSACTION READ WRITE"
        );
        assert!(
            conn.inner().is_tx_read_only(),
            "the rejected access-mode change must leave the transaction read-only"
        );
        conn.execute("ROLLBACK").unwrap();
        let mut stmt = conn.query("SELECT count(*) FROM t").unwrap().unwrap();
        let rows = stmt.run_collect_rows().unwrap();
        assert_eq!(rows, vec![vec![turso_core::Value::from_i64(0)]]);
    }

    #[test]
    fn commit_and_rollback_outside_transaction_succeed() {
        let conn = test_connection();
        conn.execute("COMMIT").unwrap();
        conn.execute("ROLLBACK").unwrap();
        conn.execute("END").unwrap();
        conn.execute("ABORT").unwrap();
    }

    #[test]
    fn error_inside_read_only_transaction_does_not_leak_read_only_mode() {
        let conn = test_connection();
        conn.execute("CREATE TABLE t (a int)").unwrap();
        conn.execute("BEGIN READ ONLY").unwrap();
        assert!(conn.inner().is_tx_read_only());
        conn.execute("SELECT 1/0").unwrap_err();
        conn.execute("ROLLBACK").unwrap();
        assert!(
            !conn.inner().is_tx_read_only(),
            "read-only mode must end with the transaction, even after an error aborted it"
        );
        conn.execute("INSERT INTO t VALUES (1)").unwrap();
    }

    #[test]
    fn savepoint_survives_runtime_error_inside_transaction() {
        let conn = test_connection();
        conn.execute("CREATE TABLE t (a int)").unwrap();
        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO t VALUES (1)").unwrap();
        conn.execute("SAVEPOINT s").unwrap();
        conn.execute("INSERT INTO t VALUES (2)").unwrap();
        conn.execute("SELECT 1/0").unwrap_err();
        assert!(
            !conn.inner().get_auto_commit(),
            "a failed read statement must not roll back the transaction"
        );
        conn.execute("ROLLBACK TO s").unwrap();
        conn.execute("COMMIT").unwrap();
        let mut stmt = conn.query("SELECT a FROM t").unwrap().unwrap();
        let rows = stmt.run_collect_rows().unwrap();
        assert_eq!(rows, vec![vec![turso_core::Value::from_i64(1)]]);
    }

    #[test]
    fn savepoint_end_restores_the_access_mode_it_was_created_with() {
        let conn = test_connection();
        conn.execute("CREATE TABLE t (a int)").unwrap();
        for end in ["ROLLBACK TO a", "RELEASE a"] {
            conn.execute("BEGIN").unwrap();
            conn.execute("SAVEPOINT a").unwrap();
            conn.execute("SET TRANSACTION READ ONLY").unwrap();
            conn.execute(end).unwrap();
            assert!(
                !conn.inner().is_tx_read_only(),
                "{end} must restore the access mode the savepoint was created with"
            );
            conn.execute("INSERT INTO t VALUES (3)").unwrap();
            conn.execute("COMMIT").unwrap();
        }
        let mut stmt = conn.prepare("SELECT count(*) FROM t").unwrap();
        let rows = stmt.run_collect_rows().unwrap();
        assert_eq!(rows, vec![vec![turso_core::Value::from_i64(2)]]);
    }

    #[test]
    fn rollback_to_savepoint_in_a_read_only_transaction_stays_read_only() {
        let conn = test_connection();
        conn.execute("CREATE TABLE t (a int)").unwrap();
        conn.execute("BEGIN READ ONLY").unwrap();
        conn.execute("SAVEPOINT sp").unwrap();
        conn.execute("ROLLBACK TO sp").unwrap();
        assert!(conn.inner().is_tx_read_only());
        let err = conn.execute("INSERT INTO t VALUES (1)").unwrap_err();
        assert_eq!(err.sqlstate, "25006");
        conn.execute("ROLLBACK").unwrap();
    }

    #[test]
    fn savepoint_release_and_lock_do_not_count_as_the_first_query() {
        let conn = test_connection();
        conn.execute("CREATE TABLE t (a int)").unwrap();
        for stmts in [
            &["SAVEPOINT s", "RELEASE s"][..],
            &["LOCK TABLE t IN ACCESS SHARE MODE"][..],
        ] {
            conn.execute("BEGIN READ ONLY").unwrap();
            for stmt in stmts {
                conn.execute(*stmt).unwrap();
            }
            conn.execute("SET TRANSACTION READ WRITE")
                .unwrap_or_else(|e| panic!("switch after {stmts:?} must be allowed: {e}"));
            conn.execute("INSERT INTO t VALUES (1)").unwrap();
            conn.execute("COMMIT").unwrap();
        }
    }

    #[test]
    fn sequence_writes_are_rejected_in_a_read_only_transaction() {
        let conn = test_connection();
        conn.execute("CREATE SEQUENCE seq1").unwrap();
        for stmt in ["SELECT nextval('seq1')", "SELECT setval('seq1', 100)"] {
            conn.execute("BEGIN READ ONLY").unwrap();
            let err = conn.execute(stmt).unwrap_err();
            assert_eq!(err.sqlstate, "25006", "{stmt} must be rejected");
            conn.execute("ROLLBACK").unwrap();
        }
        let mut stmt = conn.prepare("SELECT nextval('seq1')").unwrap();
        let rows = stmt.run_collect_rows().unwrap();
        assert_eq!(
            rows,
            vec![vec![turso_core::Value::from_i64(1)]],
            "the rejected calls must not have advanced the sequence"
        );
    }

    #[test]
    fn read_write_switch_inside_savepoint_of_read_only_transaction_is_rejected() {
        let conn = test_connection();
        conn.execute("CREATE TABLE t (a int)").unwrap();
        for switch in ["SET TRANSACTION READ WRITE", "BEGIN READ WRITE"] {
            conn.execute("BEGIN READ ONLY").unwrap();
            conn.execute("SAVEPOINT a").unwrap();
            let err = conn.execute(switch).unwrap_err();
            assert_eq!(err.sqlstate, "25001", "{switch} must be rejected");
            assert_eq!(
                err.message,
                "cannot set transaction read-write mode inside a read-only transaction"
            );
            conn.execute("ROLLBACK").unwrap();
        }
        let mut stmt = conn.prepare("SELECT count(*) FROM t").unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![turso_core::Value::from_i64(0)]]
        );
    }

    #[test]
    fn noop_write_statements_are_rejected_in_a_read_only_transaction() {
        let conn = test_connection();
        conn.execute("CREATE TABLE t (a int)").unwrap();
        for stmt in [
            "COMMENT ON TABLE t IS 'x'",
            "REFRESH MATERIALIZED VIEW some_view",
        ] {
            conn.execute("BEGIN READ ONLY").unwrap();
            let err = conn.execute(stmt).unwrap_err();
            assert_eq!(err.sqlstate, "25006", "{stmt} must be rejected");
            conn.execute("ROLLBACK").unwrap();
        }
    }

    #[test]
    fn noop_write_statements_count_as_the_first_query() {
        let conn = test_connection();
        conn.execute("CREATE TABLE t (a int)").unwrap();
        conn.execute("BEGIN").unwrap();
        conn.execute("COMMENT ON TABLE t IS 'x'").unwrap();
        conn.execute("SET TRANSACTION READ ONLY").unwrap();
        let err = conn.execute("SET TRANSACTION READ WRITE").unwrap_err();
        assert_eq!(err.sqlstate, "25001");
        conn.execute("ROLLBACK").unwrap();
    }

    #[test]
    fn copy_to_stdout_counts_as_the_first_query() {
        let conn = test_connection();
        conn.execute("CREATE TABLE t (a int)").unwrap();
        conn.execute("BEGIN READ ONLY").unwrap();
        let mut stmt = conn.prepare("COPY t TO STDOUT").unwrap();
        stmt.run_ignore_rows().unwrap();
        drop(stmt);
        let err = conn.execute("SET TRANSACTION READ WRITE").unwrap_err();
        assert_eq!(err.sqlstate, "25001");
        conn.execute("ROLLBACK").unwrap();
    }

    #[test]
    fn statement_that_fails_at_prepare_counts_as_the_first_query() {
        let conn = test_connection();
        conn.execute("CREATE TABLE t (a int)").unwrap();
        conn.execute("BEGIN READ ONLY").unwrap();
        conn.execute("SAVEPOINT s").unwrap();
        conn.execute("SELECT * FROM nosuch_tbl").unwrap_err();
        conn.execute("ROLLBACK TO s").unwrap();
        conn.execute("RELEASE s").unwrap();
        let err = conn.execute("SET TRANSACTION READ WRITE").unwrap_err();
        assert_eq!(
            err.sqlstate, "25001",
            "the failed statement took a snapshot in PostgreSQL, so the switch must be rejected"
        );
        conn.execute("ROLLBACK").unwrap();
    }

    #[test]
    fn failed_utility_statement_does_not_count_as_the_first_query() {
        let conn = test_connection();
        conn.execute("CREATE TABLE t (a int)").unwrap();
        conn.execute("BEGIN").unwrap();
        conn.execute("SET TRANSACTION READ ONLY").unwrap();
        conn.execute("SAVEPOINT s").unwrap();
        conn.execute("SET nosuch_param = 1").unwrap_err();
        conn.execute("ROLLBACK TO s").unwrap();
        conn.execute("RELEASE s").unwrap();
        conn.execute("SET TRANSACTION READ WRITE")
            .expect("a failed SET takes no snapshot in PostgreSQL, so the switch must be allowed");
        conn.execute("INSERT INTO t VALUES (1)").unwrap();
        conn.execute("COMMIT").unwrap();
        let mut stmt = conn.prepare("SELECT count(*) FROM t").unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![turso_core::Value::from_i64(1)]]
        );
    }

    #[test]
    fn explain_of_a_write_is_allowed_in_a_read_only_transaction() {
        let conn = test_connection();
        conn.execute("CREATE TABLE t (a int)").unwrap();
        conn.execute("CREATE SEQUENCE s").unwrap();
        conn.execute("BEGIN READ ONLY").unwrap();
        for sql in [
            "EXPLAIN INSERT INTO t VALUES (1)",
            "EXPLAIN SELECT nextval('s')",
        ] {
            let mut stmt = conn.prepare(sql).unwrap();
            stmt.run_collect_rows()
                .unwrap_or_else(|e| panic!("{sql} must not error in a read-only transaction: {e}"));
        }
        conn.execute("ROLLBACK").unwrap();
    }

    #[test]
    fn unevaluated_sequence_writes_are_allowed_in_a_read_only_transaction() {
        let conn = test_connection();
        conn.execute("CREATE SEQUENCE s").unwrap();
        conn.execute("BEGIN READ ONLY").unwrap();
        let mut stmt = conn.prepare("SELECT nextval('s') WHERE false").unwrap();
        assert_eq!(stmt.run_collect_rows().unwrap(), Vec::<Vec<_>>::new());
        let mut stmt = conn
            .prepare("SELECT CASE WHEN false THEN nextval('s') END")
            .unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![turso_core::Value::Null]]
        );
        let err = conn.execute("SELECT nextval('s')").unwrap_err();
        assert_eq!(
            err.sqlstate, "25006",
            "an evaluated nextval must still fail"
        );
        conn.execute("ROLLBACK").unwrap();
        let mut stmt = conn.prepare("SELECT nextval('s')").unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![turso_core::Value::from_i64(1)]],
            "nothing in the read-only transaction may have advanced the sequence"
        );
    }

    #[test]
    fn failed_ddl_counts_as_the_first_query() {
        let conn = test_connection();
        conn.execute("CREATE TABLE t (a int)").unwrap();
        conn.execute("BEGIN READ ONLY").unwrap();
        conn.execute("SAVEPOINT s").unwrap();
        conn.execute("CREATE TABLE x (a int)").unwrap_err();
        conn.execute("ROLLBACK TO s").unwrap();
        conn.execute("RELEASE s").unwrap();
        let err = conn.execute("SET TRANSACTION READ WRITE").unwrap_err();
        assert_eq!(
            err.sqlstate, "25001",
            "PostgreSQL snapshots every non-exempt utility statement, so the failed              CREATE TABLE counts as the first query"
        );
        conn.execute("ROLLBACK").unwrap();
    }

    #[test]
    fn statement_rejected_in_an_aborted_block_does_not_count_as_the_first_query() {
        let conn = test_connection();
        conn.execute("CREATE TABLE r1 (a int)").unwrap();
        conn.execute("BEGIN").unwrap();
        conn.execute("SET TRANSACTION READ ONLY").unwrap();
        conn.execute("SAVEPOINT s").unwrap();
        conn.execute("SET nosuch_param = 1").unwrap_err();
        let err = conn.execute("SELECT 1").unwrap_err();
        assert_eq!(err.sqlstate, "25P02");
        conn.execute("ROLLBACK TO s").unwrap();
        conn.execute("RELEASE s").unwrap();
        conn.execute("SET TRANSACTION READ WRITE")
            .expect("PostgreSQL never analyzed the rejected SELECT, so the switch must be allowed");
        conn.execute("INSERT INTO r1 VALUES (1)").unwrap();
        conn.execute("COMMIT").unwrap();
        let mut stmt = conn.prepare("SELECT count(*) FROM r1").unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![turso_core::Value::from_i64(1)]]
        );
    }

    #[test]
    fn writes_on_missing_tables_report_the_name_error_in_a_read_only_transaction() {
        let conn = test_connection();
        conn.execute("BEGIN READ ONLY").unwrap();
        let err = conn
            .execute("INSERT INTO nosuch_tbl VALUES (1)")
            .unwrap_err();
        assert_eq!(
            err.sqlstate, "42P01",
            "name resolution comes before the read-only check, as in PostgreSQL"
        );
        conn.execute("ROLLBACK").unwrap();
    }

    #[test]
    fn show_does_not_count_as_the_first_query() {
        let conn = test_connection();
        conn.execute("BEGIN READ ONLY").unwrap();
        conn.execute("SHOW search_path").unwrap();
        conn.execute("SET TRANSACTION READ WRITE").unwrap();
        conn.execute("ROLLBACK").unwrap();
    }

    #[test]
    fn rejected_access_mode_change_aborts_the_block() {
        let conn = test_connection();
        conn.execute("BEGIN READ ONLY").unwrap();
        conn.execute("SELECT 1").unwrap();
        let err = conn.execute("SET TRANSACTION READ WRITE").unwrap_err();
        assert_eq!(err.sqlstate, "25001");
        let err = conn.execute("SELECT 1").unwrap_err();
        assert_eq!(
            err.sqlstate, "25P02",
            "an error inside a transaction block must abort the block"
        );
        conn.execute("ROLLBACK").unwrap();
        conn.execute("SELECT 1").unwrap();
    }

    #[test]
    fn partially_consumed_query_blocks_switch_to_read_write() {
        let conn = test_connection();
        conn.execute("CREATE TABLE t (v int)").unwrap();
        conn.execute("INSERT INTO t VALUES (1), (2)").unwrap();
        conn.execute("BEGIN").unwrap();
        conn.execute("SET TRANSACTION READ ONLY").unwrap();
        let mut stmt = conn.prepare("SELECT v FROM t").unwrap();
        assert!(stmt
            .run_one_step_blocking(|| Ok(()), || Ok(()))
            .unwrap()
            .is_some());
        stmt.reset().unwrap();
        drop(stmt);
        let err = conn.execute("SET TRANSACTION READ WRITE").unwrap_err();
        assert_eq!(err.sqlstate, "25001");
        conn.execute("INSERT INTO t VALUES (3)").unwrap_err();
        conn.execute("ROLLBACK").unwrap();
    }

    #[test]
    fn abandoned_query_blocks_switch_to_read_write() {
        let conn = test_connection();
        conn.execute("CREATE TABLE t (v int)").unwrap();
        conn.execute("INSERT INTO t VALUES (1), (2)").unwrap();
        conn.execute("BEGIN READ ONLY").unwrap();
        let mut stmt = conn.prepare("SELECT v FROM t").unwrap();
        assert!(stmt
            .run_one_step_blocking(|| Ok(()), || Ok(()))
            .unwrap()
            .is_some());
        drop(stmt);
        let err = conn.execute("SET TRANSACTION READ WRITE").unwrap_err();
        assert_eq!(err.sqlstate, "25001");
        conn.execute("ROLLBACK").unwrap();
    }

    #[test]
    fn create_and_drop_schema_are_rejected_in_a_read_only_transaction() {
        let conn = test_connection();
        conn.execute("CREATE SCHEMA pre_existing").unwrap();
        conn.execute("BEGIN READ ONLY").unwrap();
        let err = conn.execute("CREATE SCHEMA readonly_schema").unwrap_err();
        assert_eq!(err.sqlstate, "25006");
        conn.execute("ROLLBACK").unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT count(*) FROM information_schema.schemata \
                 WHERE schema_name = 'readonly_schema'",
            )
            .unwrap();
        let rows = stmt.run_collect_rows().unwrap();
        assert_eq!(
            rows,
            vec![vec![turso_core::Value::from_i64(0)]],
            "CREATE SCHEMA in a READ ONLY transaction must create nothing"
        );
        conn.execute("BEGIN READ ONLY").unwrap();
        let err = conn.execute("DROP SCHEMA pre_existing").unwrap_err();
        assert_eq!(err.sqlstate, "25006");
        conn.execute("ROLLBACK").unwrap();
    }

    #[test]
    fn statement_prepared_before_begin_read_only_cannot_write() {
        let conn = test_connection();
        conn.execute("CREATE TABLE t (a int)").unwrap();
        let mut insert = conn.prepare("INSERT INTO t VALUES (1)").unwrap();
        conn.execute("BEGIN READ ONLY").unwrap();
        insert.run_ignore_rows().unwrap_err();
        conn.execute("ROLLBACK").unwrap();
        insert.run_ignore_rows().unwrap();
    }

    #[test]
    fn prepare_applies_no_transaction_state_before_execute() {
        let conn = test_connection();
        let _begin = conn.prepare("BEGIN READ ONLY").unwrap();
        assert!(
            !conn.inner().is_tx_read_only(),
            "prepare(BEGIN READ ONLY) must not set read-only mode before execute"
        );
        conn.execute("BEGIN READ ONLY").unwrap();
        let _commit = conn.prepare("COMMIT").unwrap();
        assert!(
            conn.inner().is_tx_read_only(),
            "prepare(COMMIT) must not clear read-only mode before execute"
        );
        conn.execute("ROLLBACK").unwrap();
    }

    #[test]
    fn prepared_commit_actually_commits_when_run_in_transaction() {
        let conn = test_connection();
        conn.execute("CREATE TABLE t (v INT)").unwrap();
        // Prepare COMMIT while idle — must not bake in a noop.
        let mut commit = conn.prepare("COMMIT").unwrap();
        // Prepare ROLLBACK while idle — same requirement.
        let mut rollback = conn.prepare("ROLLBACK").unwrap();

        // Run the prepared COMMIT while still idle — must succeed without error.
        commit.run_ignore_rows().unwrap();

        // Now start a transaction, insert a row, and commit with the prepared statement.
        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO t VALUES (1)").unwrap();
        commit.run_ignore_rows().unwrap();
        let rows = conn
            .prepare("SELECT count(*) FROM t")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(
            rows,
            vec![vec![turso_core::Value::from_i64(1)]],
            "INSERT must be committed"
        );

        // Now start another transaction, insert, and roll back with the prepared statement.
        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO t VALUES (2)").unwrap();
        rollback.run_ignore_rows().unwrap();
        let rows = conn
            .prepare("SELECT count(*) FROM t")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(
            rows,
            vec![vec![turso_core::Value::from_i64(1)]],
            "INSERT must be rolled back"
        );

        // Run ROLLBACK while idle — must succeed without error.
        rollback.run_ignore_rows().unwrap();
    }

    #[test]
    fn prepared_begin_read_only_run_inside_transaction_keeps_transaction_and_applies_mode() {
        let conn = test_connection();
        // Prepare BEGIN READ ONLY while idle.
        let mut begin_ro = conn.prepare("BEGIN READ ONLY").unwrap();
        conn.execute("BEGIN").unwrap();
        // Run the prepared BEGIN READ ONLY while already in a transaction.
        // Must succeed (warning-level, like PostgreSQL), keep the transaction
        // open, and apply the READ ONLY access mode.
        begin_ro.run_ignore_rows().unwrap();
        assert!(
            conn.inner().is_tx_read_only(),
            "nested prepared BEGIN READ ONLY must apply read-only mode"
        );
        assert!(
            !conn.inner().get_auto_commit(),
            "nested prepared BEGIN READ ONLY must keep the transaction open"
        );
        conn.execute("ROLLBACK").unwrap();
    }

    #[test]
    fn prepared_begin_inside_transaction_starts_new_transaction_after_commit() {
        let conn = test_connection();
        conn.execute("CREATE TABLE t (v INT)").unwrap();

        conn.execute("BEGIN").unwrap();
        // Prepare BEGIN while already inside a transaction. The returned statement
        // must compile the real BEGIN, not a noop — otherwise re-using it after
        // this transaction ends would silently skip starting a new transaction.
        let mut begin = conn.prepare("BEGIN").unwrap();
        conn.execute("COMMIT").unwrap();

        // Execute the prepared BEGIN: must start a real transaction.
        begin.run_ignore_rows().unwrap();
        conn.execute("INSERT INTO t VALUES (42)").unwrap();
        conn.execute("ROLLBACK").unwrap();

        // If BEGIN was a noop, the INSERT auto-committed and count would be 1.
        let rows = conn
            .prepare("SELECT count(*) FROM t")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(
            rows,
            vec![vec![turso_core::Value::from_i64(0)]],
            "ROLLBACK must have undone the INSERT (prepared BEGIN must start a real transaction)"
        );
    }

    #[test]
    fn prepared_commit_does_not_clear_read_only_mode_before_it_runs() {
        let conn = test_connection();
        conn.execute("CREATE TABLE t (v INT)").unwrap();

        conn.execute("BEGIN READ ONLY").unwrap();
        assert!(
            conn.inner().is_tx_read_only(),
            "BEGIN READ ONLY must set tx read-only mode"
        );
        // Preparing COMMIT must not immediately clear tx read-only: the transaction
        // is still open and write attempts before running COMMIT must be rejected.
        let mut commit = conn.prepare("COMMIT").unwrap();
        assert!(
            conn.inner().is_tx_read_only(),
            "prepare(COMMIT) must not clear tx read-only mode before it runs"
        );
        // Running the prepared COMMIT must clear tx read-only.
        commit.run_ignore_rows().unwrap();
        assert!(
            !conn.inner().is_tx_read_only(),
            "running the prepared COMMIT must clear tx read-only mode"
        );
        // Writes must now be allowed.
        conn.execute("INSERT INTO t VALUES (1)").unwrap();
    }
}
