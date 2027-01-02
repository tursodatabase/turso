use std::borrow::Cow;
use std::collections::HashSet;
use std::num::NonZero;
use std::str;
use std::sync::Arc;
use std::task::Waker;

use crate::catalog::{self, PostgresDialect, BUILTIN_SCHEMA_NAMES};
use crate::catalog_functions::{
    parse_regclass, regclass_oid_of_text, regtype_oid_of_text, RegClassInput,
};
use crate::catalog_statement::CatalogStatement;
use crate::classes::resolve_policy_role;
use crate::descriptions::check_table_owner;
use crate::error::{
    in_failed_sql_transaction_error, not_supported, sql_parse_error, sqlstate_error,
    sqlstate_error_with_hint,
};
use crate::functions::lsyscache::{REGCLASSOID, UNKNOWNOID};
use crate::identifiers::PostgresIdentRules;
use crate::namespace::acl::{check_schema_privilege, check_schema_usage, has_schema_usage};
use crate::roles::connection_roles;
use crate::settings::{
    find_parameter, ConfigParameter, ConnectionSettings, Parameter, PgSessionState, SetRole,
    SettingScope,
};
use crate::sql_functions;
use crate::statement::{PgTxState, PostRunFn, StatementResultKind, TxRole, Warning};
use turso_core::ast::{self};
use turso_core::schema::ident::Ident;
use turso_core::schema::{Schema, Table};
use turso_core::security::permission::{Action, Object, PermissionDenied};
use turso_core::{
    Connection, IOResult, LimboError, Qualifier, RemovalScope, Result, Statement, StepResult, Value,
};
use turso_core::{NamespaceId, NamespaceRef};
use turso_pg_parser::cmdtag::CommandTag;
use turso_pg_parser::errcodes::{
    ERRCODE_ACTIVE_SQL_TRANSACTION, ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST,
    ERRCODE_DUPLICATE_SCHEMA, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INSUFFICIENT_PRIVILEGE,
    ERRCODE_INVALID_NAME, ERRCODE_INVALID_PARAMETER_VALUE, ERRCODE_INVALID_SCHEMA_NAME,
    ERRCODE_IO_ERROR, ERRCODE_NO_ACTIVE_SQL_TRANSACTION, ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE,
    ERRCODE_READ_ONLY_SQL_TRANSACTION, ERRCODE_RESERVED_NAME, ERRCODE_UNDEFINED_FILE,
    ERRCODE_UNDEFINED_TABLE, ERRCODE_WRONG_OBJECT_TYPE,
};
use turso_pg_parser::foreign_key_tables;
use turso_pg_parser::prepared::{PgExecuteStmt, PgPrepareStmt};
use turso_pg_parser::translator::{
    create_table_if_not_exists_name, created_relation, execution_takes_snapshot, frontend_stmt,
    is_drop_matview, is_information_schema_view, is_tx_exit_stmt, lock_table_names,
    set_transaction_access_mode, unnamed_index_name, CreatedRelation, FrontendStmt, NameUse,
    PgCopyFromStmt, PgCreateSchemaStmt, PgDropRelationsStmt, PgDropSchemaStmt, PgGrantStmt,
    PgGrantTables, PgGrantee, PgSetStmt, PgSetTo, PgSetValue, PgShowStmt, PgTruncateStmt,
    PostgreSQLTranslator, SerialSequence, TranslateResult,
};
use turso_pg_parser::type_stmt::PgTypeStmt;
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
    let io = match vfs {
        Some(vfs) => turso_core::Database::io_for_vfs(vfs)?,
        None => turso_core::Database::io_for_path(path)?,
    };
    let db = open_with_io(io.clone(), path, flags, opts)?;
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
    open_with_io(io, path, flags, opts)
}

fn open_with_io(
    io: Arc<dyn turso_core::IO>,
    path: &str,
    flags: turso_core::OpenFlags,
    opts: turso_core::DatabaseOpts,
) -> crate::Result<Arc<turso_core::Database>> {
    let is_empty =
        turso_core::is_memory_like(path) || io.open_file(path, flags, true)?.size()? == 0;
    if !is_empty {
        refuse_a_file_with_tables_in_no_schema(&io, path, flags, opts)?;
    }
    let file = io.open_file(path, flags, true)?;
    let db_file = Arc::new(turso_core::storage::database::DatabaseFile::new(file));
    let options = turso_core::OpenOptions::new(Arc::new(PostgresDialect))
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
        turso_core::OpenOptions::new(Arc::new(PostgresDialect))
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

    /// Core's connection. A value bound on its statements must already be a stored value.
    /// [crate::Statement::bind_at] converts a client value.
    pub fn inner(&self) -> &Arc<Connection> {
        &self.inner.conn
    }

    /// The PostgreSQL backend process ID, as `pg_backend_pid()` returns it. The server sends it to
    /// the client in the BackendKeyData message. In tursopg it is a session number.
    pub fn backend_pid(&self) -> i32 {
        session_state(&self.inner.conn)
            .expect("connect_with gives the connection its session state")
            .backend_pid()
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

    /// Takes the warnings raised since the last call, oldest first.
    pub fn take_warnings(&self) -> Vec<Warning> {
        self.inner.tx.take_warnings()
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

    #[cfg(test)]
    pub(crate) fn analyze(
        &self,
        sql: &str,
    ) -> crate::Result<(Vec<Option<turso_core::ast::DialectType>>, usize)> {
        let Translation::Translated(stmt) = translate_statement(&self.inner, sql, &[])? else {
            return Err(crate::error::not_supported("analysis of a frontend command").into());
        };
        let translated = stmt.translated;
        let turso_core::ast::Cmd::Stmt(query) = translated.cmd else {
            return Err(crate::error::not_supported("analysis of EXPLAIN").into());
        };
        if !translated.prereqs.is_empty() || !translated.postreqs.is_empty() {
            return Err(crate::error::not_supported("analysis of a multi-step command").into());
        }
        Ok(self.inner().analyze_query(query)?)
    }

    pub fn prepare(&self, sql: impl AsRef<str>) -> crate::Result<crate::Statement> {
        prepare_statement(&self.inner, sql.as_ref()).map_err(Into::into)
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
        for stmt in self.query_runner(sql.as_ref()) {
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

    pub fn query_runner<'a>(&'a self, sql: &'a str) -> PgQueryRunner<'a> {
        PgQueryRunner::new(&self.inner, sql)
    }
}

pub struct PgQueryRunner<'a> {
    conn: &'a Arc<PgConnectionInner>,
    stmts: Vec<String>,
    index: usize,
}

impl<'a> PgQueryRunner<'a> {
    fn new(conn: &'a Arc<PgConnectionInner>, sql: &'a str) -> Self {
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
        let res = prepare_statement(self.conn, sql)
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
            ERRCODE_FEATURE_NOT_SUPPORTED,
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
                ERRCODE_ACTIVE_SQL_TRANSACTION,
                "cannot set transaction read-write mode inside a read-only transaction",
                None,
            )
            .into());
        }
        if tx.query_started() {
            return Err(sqlstate_error(
                ERRCODE_ACTIVE_SQL_TRANSACTION,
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

fn prepare_statement(pg_conn: &Arc<PgConnectionInner>, sql: &str) -> Result<crate::Statement> {
    let sql = sql.trim();
    if sql.is_empty() {
        return Err(LimboError::InvalidArgument(
            "The supplied SQL string contains no statements".to_string(),
        ));
    }
    // Warnings belong to one statement. Drop those that the caller did not take.
    pg_conn.tx.take_warnings();
    let was_aborted = pg_conn.tx.is_aborted();
    let result = prepare_statement_inner(pg_conn, sql, &[]);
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

/// Prepares `sql`. `parameter_types` are the types that PREPARE declares for `$1`, `$2`, ...
fn prepare_statement_inner(
    pg_conn: &Arc<PgConnectionInner>,
    sql: &str,
    parameter_types: &[ast::Type],
) -> Result<crate::Statement> {
    let TranslatedStatement {
        translated,
        command,
        sql,
        result_kind,
        marks_query_start,
    } = match translate_statement(pg_conn, sql, parameter_types)? {
        Translation::Prepared(stmt) => return Ok(*stmt),
        Translation::Translated(translated) => *translated,
    };
    let conn = Arc::clone(&pg_conn.conn);
    let tx = Arc::clone(&pg_conn.tx);
    let role = tx_role(translated.cmd.stmt());
    let post_run = tx_state_post_run(pg_conn, translated.cmd.stmt(), role);

    if translated.prereqs.is_empty() && translated.postreqs.is_empty() {
        let stmt = pg_conn
            .conn
            .prepare_translated_cmd(translated.cmd, &sql)
            .map_err(|error| read_only_transaction_error(error, command))?;
        return Ok(crate::Statement::new(stmt)
            .with_result_kind(result_kind)
            .with_tx_tracking(conn, tx, role)
            .with_query_start_marking(marks_query_start)
            .with_post_run(post_run));
    }

    // Prepare the prerequisites without running them, such as the CREATE SEQUENCE of
    // `CREATE TABLE t (id serial)`. The command names what they create, so it can only be
    // prepared after they run. They run in the statement's savepoint.
    let mut validated = None;
    for prereq in &translated.prereqs {
        let input = prereq.to_string();
        validated = Some(
            pg_conn
                .conn
                .prepare_translated_stmt(prereq.clone(), &input)
                .map_err(|error| read_only_transaction_error(error, command))?,
        );
    }
    let cmd = translated.cmd;
    // A placeholder for the command until it runs. DeferredWork::finish_statement swaps it in.
    let inner = match validated {
        Some(prereq) => prereq,
        None => pg_conn
            .conn
            .prepare_translated_cmd(cmd.clone(), &sql)
            .map_err(|error| read_only_transaction_error(error, command))?,
    };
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
            command,
        ),
    )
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
    translated: TranslateResult,
    /// The command of the statement, for its errors.
    command: CommandTag,
    /// The SQL text of the statement, rewritten when the frontend named
    /// what the statement creates.
    sql: Cow<'a, str>,
    result_kind: StatementResultKind,
    marks_query_start: bool,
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
    parameter_types: &[ast::Type],
) -> Result<Translation<'a>> {
    let parse_result = turso_pg_parser::parse(sql).map_err(crate::error::sql_parse_error)?;
    let command = CommandTag::of(&parse_result);
    translate_parsed(pg_conn, sql, parse_result, parameter_types)
        .map_err(|error| read_only_transaction_error(error, command))
}

/// [`translate_statement`] after the parse of `sql`.
#[inline(never)]
fn translate_parsed<'a>(
    pg_conn: &Arc<PgConnectionInner>,
    sql: &'a str,
    parse_result: turso_pg_parser::ParseResult,
    parameter_types: &[ast::Type],
) -> Result<Translation<'a>> {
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

    check_statement_target(pg_conn, &parse_result)?;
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

    if let Some(names) = lock_table_names(&parse_result) {
        return Ok(Translation::Prepared(Box::new(
            prepare_lock_table(pg_conn, sql, &parse_result, names)?
                .with_result_kind(result_kind)
                .with_tx_tracking(
                    Arc::clone(&pg_conn.conn),
                    Arc::clone(&pg_conn.tx),
                    TxRole::Other,
                )
                .with_query_start_marking(marks_query_start),
        )));
    }

    // As in PostgreSQL, a new table or sequence without a written schema goes in the first schema
    // of search_path that exists.
    let rewritten_sql = if let Some(CreatedRelation {
        schema: None,
        location,
        ..
    }) = created_relation(&parse_result)
    {
        let schema = schema_to_create_in(&pg_conn.conn, None)?;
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
    let (sql, parse_result) =
        crate::user_types::qualify_stored_type_names(&pg_conn.conn, sql, parse_result)?;
    let built_in_schema = built_in_schema_of_new_relation(&pg_conn.conn, &parse_result);
    // PostgreSQL skips CREATE TABLE IF NOT EXISTS of a table that exists
    // before it resolves any name of the statement, and it decides that when
    // the statement runs.
    // Core must not look for the name of a refused table. It has no schema pg_toast, and it finds
    // the tables of pg_catalog in information_schema too.
    // FIXME(pg-composite): core looks for the name in the schema of the engine only, where a
    // composite type has no relation, so IF NOT EXISTS of its name fails with 42P07 where
    // PostgreSQL skips. A name lookup that asks the dialect for its own relations would replace this.
    if let Some(table) =
        create_table_if_not_exists_name(&parse_result).filter(|_| built_in_schema.is_none())
    {
        if pg_conn.conn.create_table_if_not_exists_is_noop(&table)? {
            let operation = DeferredOperation::CreateTableIfNotExistsRecheck {
                table,
                sql: sql.into_owned(),
            };
            return Ok(Translation::Prepared(Box::new(
                crate::Statement::with_deferred(
                    noop_statement(&pg_conn.conn)?,
                    DeferredExecution::new(pg_conn, operation, CommandTag::of(&parse_result)),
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
    let (sql, mut parse_result) = resolve_reg_constants(&pg_conn.conn, sql, parse_result)?;
    if matches!(built_in_schema, Some("pg_catalog" | "pg_toast")) {
        // PostgreSQL refuses the table before it looks at the foreign keys, so their errors must
        // not come first. In information_schema it does look at them.
        turso_pg_parser::remove_foreign_keys(&mut parse_result);
    }
    // Keep this rewrite last: it writes engine names into the statement, and
    // only its own parse keeps a long engine name whole.
    let (sql, parse_result) = name_foreign_key_tables(&pg_conn.conn, sql, parse_result)?;
    check_altered_column_type(&pg_conn.conn, &parse_result)?;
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
    let conn_for_names = Arc::clone(&pg_conn.conn);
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
        .with_relation_name_check(move |schema, name| {
            schema_has_relation(&conn_for_names, schema, name)
        })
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
        .with_unique_merged_into_primary_key()
        .with_parameter_types(parameter_types.to_vec());
    let translated = translator
        .translate_with_prereqs(&parse_result)
        .map_err(|e| translation_error(&pg_conn.conn, e))?;
    let sql = name_added_constraints(sql, &translated.chosen_constraint_names);
    // FIXME(pg-sequence-functions): PostgreSQL accepts `ALTER TABLE t ADD COLUMN id serial`.
    // This frontend fails with 0A000, because only CREATE TABLE text can name a serial column's
    // sequence. A stored default tree that names the sequence by oid replaces this refusal.
    if !translated.serial_sequences.is_empty()
        && !matches!(translated.cmd.stmt(), ast::Stmt::CreateTable { .. })
    {
        return Err(sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "a serial or identity column that ALTER TABLE adds is not supported",
            None,
        ));
    }
    // Before write_out_serial_columns, which does not find the schema pg_toast.
    if let (Some(schema), Some(relation)) = (built_in_schema, created_relation(&parse_result)) {
        return Err(new_relation_in_built_in_schema_error(
            &pg_conn.conn,
            schema,
            relation.name,
            translated,
            &sql,
        ));
    }
    let sql = write_out_serial_columns(&pg_conn.conn, sql, &translated.serial_sequences)?;
    reject_catalog_dml(&pg_conn.conn, translated.cmd.stmt())?;
    reject_catalog_ddl(&pg_conn.conn, translated.cmd.stmt())?;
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
    Ok(Translation::Translated(Box::new(TranslatedStatement {
        translated,
        command: CommandTag::of(&parse_result),
        sql,
        result_kind,
        marks_query_start,
    })))
}

/// The schema of [BUILTIN_SCHEMA_NAMES] that a statement tries to add a table or sequence to. Such a
/// statement always fails, with [new_relation_in_built_in_schema_error]. None for other statements,
/// and when the name is taken and the statement has IF NOT EXISTS, which skips it.
fn built_in_schema_of_new_relation(
    conn: &Connection,
    parse_result: &turso_pg_parser::ParseResult,
) -> Option<&'static str> {
    let relation = created_relation(parse_result)?;
    let schema = BUILTIN_SCHEMA_NAMES
        .into_iter()
        .find(|built_in| relation.schema == Some(built_in))?;
    let is_skipped =
        relation.if_not_exists && built_in_relation_exists(conn, schema, relation.name);
    (!is_skipped).then_some(schema)
}

/// The error of a statement that tries to add table or sequence `name` to the built-in `schema`.
/// PostgreSQL reports some other errors first, such as an unknown type, and preparing the statement
/// finds those. It also finds errors in a default or a check, where PostgreSQL gives 42501.
/// Example: `CREATE TABLE pg_catalog.x (a int)` fails with 42501, and
/// `CREATE TABLE pg_catalog.x (a nosuch)` with 42704.
fn new_relation_in_built_in_schema_error(
    conn: &Arc<Connection>,
    schema: &str,
    name: &str,
    translated: TranslateResult,
    sql: &str,
) -> LimboError {
    let ast::Cmd::Stmt(stmt) = translated.cmd else {
        unreachable!("a statement that creates a relation is not an EXPLAIN");
    };
    let prepared = translated
        .prereqs
        .into_iter()
        .chain([stmt])
        .try_for_each(|mut stmt| {
            // The parser writes pg_catalog and information_schema as `main`. Core has no schema
            // pg_toast, and finds the same errors in `main`.
            if let ast::Stmt::CreateTable {
                tbl_name: target, ..
            }
            | ast::Stmt::CreateSequence {
                seq_name: target, ..
            } = &mut stmt
            {
                *target = relation_name("main", target.name.as_str());
            }
            conn.prepare_translated_stmt(stmt, sql).map(drop)
        });
    match prepared {
        Ok(()) => {}
        Err(LimboError::DuplicateTable(_)) if built_in_relation_exists(conn, schema, name) => {
            // Core's error has the engine's name of a view, such as `pg_information_schema_tables`.
            return LimboError::DuplicateTable(format!("relation \"{name}\" already exists"));
        }
        // FIXME(pg-catalog): another built-in schema has the name, not `schema`. Core cannot tell
        // them apart, see built_in_relation_exists.
        Err(LimboError::DuplicateTable(_)) => {}
        // The role lacks CREATE. Core's error cannot name the schema, so check_schema_privilege
        // gives the error below.
        Err(LimboError::PermissionDenied(denial)) if denial.action == Action::Create => {}
        // The sequence of a serial column is not made yet, so core does not find it.
        Err(error)
            if !translated.serial_sequences.is_empty()
                && crate::error::sqlstate(&error) == ERRCODE_UNDEFINED_TABLE => {}
        Err(error) => return error,
    }

    if let Err(error) = check_schema_privilege(conn, schema, ast::Privilege::Create) {
        return error;
    }
    if schema == "information_schema" {
        // FIXME(pg-catalog): PostgreSQL lets a superuser create it. tursopg would store it with
        // the engine's tables, where no statement finds it. A namespace of its own for
        // information_schema replaces this refusal.
        return not_supported(format!("a table or sequence in the schema {schema}"));
    }
    // The sequence of a serial column is made before its table, so the error names the sequence.
    let name = translated
        .serial_sequences
        .first()
        .map_or(name, |sequence| sequence.name.as_str());
    sqlstate_error(
        ERRCODE_INSUFFICIENT_PRIVILEGE,
        format!("permission denied to create \"{schema}.{name}\""),
        Some("System catalog modifications are currently disallowed.".to_string()),
    )
}

/// Whether `schema`, one of [BUILTIN_SCHEMA_NAMES], has a relation `name`.
///
/// FIXME(pg-catalog): core has the relations of all these schemas in the root namespace, so this
/// function hand-codes which schema has which names. PostgreSQL looks up the name and the schema in
/// pg_class. A namespace in core for each built-in schema would replace this function.
fn built_in_relation_exists(conn: &Connection, schema: &str, name: &str) -> bool {
    match schema {
        "pg_catalog" => conn.with_schema(turso_core::MAIN_DB_ID, |relations| {
            relations.relation_kind(NamespaceId::ROOT, name).is_some()
        }),
        "information_schema" => is_information_schema_view(name),
        _ => false,
    }
}

/// Turns core's read-only refusal of `command` into PostgreSQL's error.
fn read_only_transaction_error(error: LimboError, command: CommandTag) -> LimboError {
    match error {
        // FIXME(pg-command-tag): an unknown tag keeps core's error. A complete tag table
        // replaces this case.
        LimboError::ReadOnly if command != CommandTag::Unknown => sqlstate_error(
            ERRCODE_READ_ONLY_SQL_TRANSACTION,
            format!(
                "cannot execute {} in a read-only transaction",
                command.name()
            ),
            None,
        ),
        error => error,
    }
}

/// Checks that the current role may create or alter what the statement
/// names as its target: CREATE on the schema of a new table, domain or
/// function, and the ownership of the table of ALTER TABLE, CREATE INDEX or
/// CREATE POLICY. PostgreSQL checks this before it resolves the types,
/// tables and functions that the statement names, and so does this function,
/// so that a role that may not run the statement learns that first, not that
/// it lacks USAGE on the schema of one of those names. Core checks the same
/// privileges again when it prepares the statement.
/// PostgreSQL looks up the roles of CREATE POLICY even before its table.
fn check_statement_target(
    pg_conn: &PgConnectionInner,
    parse_result: &turso_pg_parser::ParseResult,
) -> Result<()> {
    let Some(target) = turso_pg_parser::statement_target(parse_result) else {
        return Ok(());
    };
    let conn = &pg_conn.conn;
    // As when core prepares the statement, see what other connections
    // committed: a table that one of them created is not missing.
    conn.maybe_update_schema();
    match target {
        StatementTarget::CreatedIn(schema) => {
            // PostgreSQL refuses the command before it looks at the schema.
            if conn.is_tx_read_only() {
                return Err(LimboError::ReadOnly);
            }
            let schema = schema_to_create_in(conn, schema.as_deref())?;
            check_schema_exists(conn, &schema)?;
            check_schema_privilege(conn, &schema, ast::Privilege::Create)
        }
        StatementTarget::FunctionCreatedIn(schema) => {
            check_create_function_in(conn, schema.as_deref())
        }
        StatementTarget::Table(schema, name) => check_table_owner(conn, schema.as_deref(), &name),
        StatementTarget::Policy {
            schema,
            table,
            roles,
        } => {
            if roles.ignores_roles {
                pg_conn.tx.warn(Warning {
                    sqlstate: ERRCODE_INVALID_PARAMETER_VALUE,
                    message: "ignoring specified roles other than PUBLIC",
                    hint: Some("All roles are members of the PUBLIC role."),
                });
            }
            let current_schema = conn.current_schema();
            for role in &roles.roles {
                resolve_policy_role(&current_schema, conn, role)?;
            }
            check_table_owner(conn, schema.as_deref(), &table)
        }
    }
}

/// The query that PREPARE kept, with EXECUTE's arguments bound when it runs.
fn execute_prepared(
    pg_conn: &Arc<PgConnectionInner>,
    execute: &PgExecuteStmt,
) -> Result<crate::Statement> {
    let (prepared, transaction) = session_state(&pg_conn.conn)?
        .prepared(&execute.name)
        .map_err(|e| translation_error(&pg_conn.conn, e))?;
    let tag = CommandTag::of(
        &turso_pg_parser::parse(&prepared.query).map_err(crate::error::sql_parse_error)?,
    );
    let stmt = prepare_statement_inner(pg_conn, &prepared.query, &prepared.parameter_types)?;
    stmt.check_constants_read_in(transaction)
        .map_err(crate::Error::into_core_error)?;
    let parameter_types = crate::values::TextType::of_parameters(&stmt);
    let Some(arguments) = execute_arguments_query(pg_conn, execute, &parameter_types)? else {
        return Ok(stmt.with_executed_tag(tag));
    };
    let parameters = (1..=parameter_types.len())
        .map(|position| {
            stmt.parameter_index(&format!("${position}"))
                .unwrap_or_else(|| NonZero::new(position).expect("a position starts at 1"))
        })
        .collect();
    Ok(stmt
        .with_execute_arguments(arguments, parameters)
        .with_executed_tag(tag))
}

/// Port of the checks of `EvaluateParams` (prepare.c): checks that each EXECUTE argument
/// converts to its parameter type, and returns a query that gives the converted values.
/// None when EXECUTE has no arguments.
fn execute_arguments_query(
    pg_conn: &Arc<PgConnectionInner>,
    execute: &PgExecuteStmt,
    parameter_types: &[ast::DialectType],
) -> Result<Option<crate::Statement>> {
    let conn = &pg_conn.conn;
    let args = &execute.args;
    if args.len() != parameter_types.len() {
        let (message, detail) = turso_pg_parser::prepared::wrong_argument_count(
            &execute.name,
            parameter_types.len(),
            args.len(),
        );
        return Err(crate::error::sqlstate_error(
            turso_pg_parser::errcodes::ERRCODE_SYNTAX_ERROR,
            message,
            Some(detail),
        ));
    }
    if args.is_empty() {
        return Ok(None);
    }
    let functions = turso_pg_parser::prepared::check_execute_arguments(args)
        .map_err(|e| translation_error(conn, e))?;
    let schema = conn.current_schema();
    check_execute_argument_functions(sql_functions::schema_typer(&schema), &functions)?;
    let typer = sql_functions::searching_typer(conn, &schema);
    let typing_sql = turso_pg_parser::prepared::arguments_query(args, None)
        .map_err(|e| translation_error(conn, e))?;
    let typing = prepare_statement_inner(pg_conn, &typing_sql, &[])?.without_tx_tracking();
    let mut target_names = Vec::with_capacity(args.len());
    for (index, (arg, target)) in args.iter().zip(parameter_types).enumerate() {
        let given = if turso_pg_parser::prepared::argument_is_unknown(arg) {
            UNKNOWNOID
        } else {
            crate::values::TextType::of_column(&typing, index)
                .oid_and_modifier()
                .0
        };
        let target = target.id.0;
        if !typer.can_coerce_type(
            &[given],
            &[target],
            crate::typing::CoercionContext::Assignment,
        )? {
            return Err(crate::error::sqlstate_error_with_hint(
                turso_pg_parser::errcodes::ERRCODE_DATATYPE_MISMATCH,
                format!(
                    "parameter ${} of type {} cannot be coerced to the expected type {}",
                    index + 1,
                    crate::functions::lsyscache::format_type_be(&typer, given)?,
                    crate::functions::lsyscache::format_type_be(&typer, target)?
                ),
                "You will need to rewrite or cast the expression.",
            ));
        }
        target_names.push(crate::functions::lsyscache::format_type_be(&typer, target)?);
    }
    // A CAST converts as an assignment does here (checked above). Parameters have no typmod.
    let sql = turso_pg_parser::prepared::arguments_query(args, Some(&target_names))
        .map_err(|e| translation_error(conn, e))?;
    Ok(Some(
        prepare_statement_inner(pg_conn, &sql, &[])?.without_tx_tracking(),
    ))
}

/// Refuses an aggregate or set-returning call in an EXECUTE argument.
// FIXME(pg-catalog): checks every pg_proc row with the name, not the chosen one, so a mixed
// name fails with 0A000. A typer check for EXECUTE arguments replaces this.
fn check_execute_argument_functions(
    typer: &crate::typer::PgTyper,
    functions: &[String],
) -> Result<()> {
    use crate::typing::Catalog;
    for name in functions {
        let procs = typer.catalog().procs_by_name(name);
        if procs.is_empty() {
            continue;
        }
        if procs.iter().all(|proc| proc.prokind == 'a') {
            return Err(crate::error::sqlstate_error(
                turso_pg_parser::errcodes::ERRCODE_GROUPING_ERROR,
                "aggregate functions are not allowed in EXECUTE parameters",
                None,
            ));
        }
        if procs.iter().all(|proc| proc.proretset) {
            return Err(crate::error::sqlstate_error(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                "set-returning functions are not allowed in EXECUTE parameters",
                None,
            ));
        }
        if procs
            .iter()
            .any(|proc| proc.prokind == 'a' || proc.proretset)
        {
            return Err(not_supported(format!(
                "a call of {name} in an argument of EXECUTE"
            )));
        }
    }
    Ok(())
}

/// Prepares the query of a `PREPARE`, so that an error in it comes when
/// PREPARE runs, as in PostgreSQL. A write in a read-only transaction fails
/// when EXECUTE runs it.
fn check_prepare(pg_conn: &Arc<PgConnectionInner>, stmt: &PgPrepareStmt) -> Result<()> {
    match prepare_statement_inner(pg_conn, &stmt.checked_query, &stmt.parameter_types) {
        Ok(_) => Ok(()),
        Err(error) if crate::error::sqlstate(&error) == ERRCODE_READ_ONLY_SQL_TRANSACTION => Ok(()),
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
                // Warn and keep the open transaction, as PostgreSQL does.
                Err(ref e) if is_nested_begin_error(e) => {
                    tx.warn(Warning {
                        sqlstate: ERRCODE_ACTIVE_SQL_TRANSACTION,
                        message: "there is already a transaction in progress",
                        hint: None,
                    });
                    if let Some(mode) = access_mode {
                        apply_tx_access_mode(&conn, &tx, mode == ast::AccessMode::ReadOnly)?;
                    }
                    Ok(())
                }
                other => other,
            })
        }
        // PostgreSQL warns when no transaction block is open.
        TxRole::Commit | TxRole::Rollback => {
            Arc::new(move |result: crate::Result<()>| match result {
                Err(ref e) if is_no_active_tx_error(e) => {
                    tx.warn(Warning {
                        sqlstate: ERRCODE_NO_ACTIVE_SQL_TRANSACTION,
                        message: "there is no transaction in progress",
                        hint: None,
                    });
                    Ok(())
                }
                other => other,
            })
        }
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
    /// One statement of `DROP SCHEMA schema CASCADE`. `scope` is the namespace
    /// of the schema.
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
    rows: Vec<Vec<Option<String>>>,
    sql: String,
    index: usize,
    /// The rows that the INSERT statements of the rows before `index` wrote.
    /// A BEFORE trigger can skip a row, and PostgreSQL does not count it.
    inserted: i64,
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
    /// The command of the statement, for its errors.
    command: CommandTag,
}

impl DeferredExecution {
    fn new(
        pg_conn: &Arc<PgConnectionInner>,
        operation: DeferredOperation,
        command: CommandTag,
    ) -> Self {
        Self {
            pg_conn: Arc::clone(pg_conn),
            operation,
            command,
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
    /// (`foreign_keys.table_removal_runs_actions`). A dependent object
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
        self.active = match self.phase {
            Execute => {
                let work = self.work.as_ref().unwrap();
                let active = work.prepare_active(&self.pg_conn, &work.sql())?;
                if active.is_none() {
                    self.phase = Release;
                }
                active
            }
            Savepoint | Release | Rollback | RollbackRelease => Some(crate::Statement::new(
                conn.prepare_ast_stmt(self.savepoint_statement())?,
            )),
            Start | Inspect | Done => unreachable!(),
        };
        Ok(())
    }

    /// The savepoint statement, built as a tree so that no parser reads it.
    fn savepoint_statement(&self) -> ast::Stmt {
        use DeferredPhase::*;

        let savepoint = || ast::Name::exact(PG_STMT_SAVEPOINT.to_string());
        match self.phase {
            Savepoint => ast::Stmt::Savepoint { name: savepoint() },
            Release | RollbackRelease => ast::Stmt::Release { name: savepoint() },
            Rollback if self.was_in_tx == Some(true) => ast::Stmt::Rollback {
                tx_name: None,
                savepoint_name: Some(savepoint()),
            },
            Rollback => ast::Stmt::Rollback {
                tx_name: None,
                savepoint_name: None,
            },
            Start | Inspect | Execute | Done => unreachable!(),
        }
    }

    fn finish_phase(&mut self, inner: &mut Statement) -> Result<()> {
        use DeferredPhase::*;

        self.phase = match self.phase {
            Inspect => {
                self.active = None;
                let needs_savepoint = self.work.as_mut().unwrap().finish_inspection();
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

    fn fail(&mut self, error: LimboError) {
        let cleaning_up = matches!(
            self.phase,
            DeferredPhase::Rollback | DeferredPhase::RollbackRelease
        );
        self.active = None;
        // A statement that is prepared only when it runs gets core's ReadOnly here.
        self.error = Some(read_only_transaction_error(error, self.command));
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

    fn reset(&mut self) -> Result<()> {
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
                if conn.create_table_if_not_exists_is_noop(table)? {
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
                            .prepare(stmt.clone(), conn.transaction_start())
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
                        let statement = CatalogStatement::CreateFunction(stmt.clone());
                        catalog_commands(conn, statement.into_stmt(stmt.sql.clone()))?
                    }
                    FrontendStmt::DropFunction(stmt) => {
                        if conn.is_tx_read_only() {
                            return Err(LimboError::ReadOnly);
                        }
                        let statement = CatalogStatement::DropFunction(stmt.clone());
                        catalog_commands(conn, statement.into_stmt(stmt.sql.clone()))?
                    }
                    FrontendStmt::TypeCatalog(stmt) => {
                        if conn.is_tx_read_only() {
                            return Err(LimboError::ReadOnly);
                        }
                        // FIXME(pg-user-types): PostgreSQL accepts ADD VALUE in a transaction
                        // block, and fails with 55P04 only when the block uses the new label.
                        // This frontend fails with 0A000 for ADD VALUE in a block.
                        if matches!(stmt.stmt, PgTypeStmt::AddEnumValue { .. })
                            && !conn.get_auto_commit()
                        {
                            return Err(sqlstate_error(
                                ERRCODE_FEATURE_NOT_SUPPORTED,
                                "ALTER TYPE ... ADD VALUE inside a transaction block is not supported",
                                None,
                            ));
                        }
                        let statement = CatalogStatement::Type(stmt.stmt.clone());
                        catalog_commands(conn, statement.into_stmt(stmt.sql.clone()))?
                    }
                    FrontendStmt::ExtensionCatalog(stmt) => {
                        if conn.is_tx_read_only() {
                            return Err(LimboError::ReadOnly);
                        }
                        let statement = CatalogStatement::Extension(stmt.stmt.clone());
                        catalog_commands(conn, statement.into_stmt(stmt.sql.clone()))?
                    }
                    FrontendStmt::CreateTrigger(stmt) => {
                        if conn.is_tx_read_only() {
                            return Err(LimboError::ReadOnly);
                        }
                        let statement = CatalogStatement::CreateTrigger(stmt.clone());
                        catalog_commands(conn, statement.into_stmt(stmt.sql.clone()))?
                    }
                    FrontendStmt::DropTrigger(stmt) => {
                        if conn.is_tx_read_only() {
                            return Err(LimboError::ReadOnly);
                        }
                        let statement = CatalogStatement::DropTrigger(stmt.clone());
                        catalog_commands(conn, statement.into_stmt(stmt.sql.clone()))?
                    }
                    FrontendStmt::Truncate(stmt) => {
                        if conn.is_tx_read_only() {
                            return Err(LimboError::ReadOnly);
                        }

                        truncate_commands(conn, stmt)?
                    }
                    FrontendStmt::CopyFrom(stmt) => {
                        let (sql, rows) = prepare_copy_rows(conn, stmt)?;
                        return Ok(Some(DeferredWork::Copy(CopyState {
                            rows,
                            sql,
                            index: 0,
                            inserted: 0,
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
            Self::Copy(_) | Self::Commands(_) => unreachable!(),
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

    fn finish_inspection(&mut self) -> bool {
        match self {
            Self::Prerequisites(state) => state.finish_inspection(),
            Self::Copy(_) | Self::Commands(_) => unreachable!(),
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
            Self::Copy(state) => inner.set_n_change(state.inserted),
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
            DeferredCommand::Translated(cmd, _) => {
                crate::Statement::new(conn.prepare_translated_cmd(cmd.clone(), sql)?)
            }
            DeferredCommand::Ast(stmt) => {
                crate::Statement::new(conn.prepare_ast_stmt(stmt.clone())?)
            }
            DeferredCommand::Postgres(_) => {
                prepare_statement_inner(pg_conn, sql, &[])?.without_tx_tracking()
            }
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
        let mut stmt = crate::Statement::new(conn.prepare(sql)?);
        if self.rows.is_empty() {
            return Ok(None);
        }
        bind_copy_row(&mut stmt, &self.rows[self.index])?;
        Ok(Some(stmt))
    }

    fn finish_statement(&mut self, active: &mut Option<crate::Statement>) -> Result<bool> {
        let finished = active
            .as_mut()
            .expect("the INSERT of a row of COPY runs before it finishes");
        self.inserted += finished.inner.n_change();
        let next = self.index + 1;
        if next == self.rows.len() {
            *active = None;
            return Ok(true);
        }
        let active = finished;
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
    // An engine statement, because a session statement would look up sqlite_schema in pg_catalog.
    let mut stmt = conn.prepare_internal(format!(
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
                    ERRCODE_UNDEFINED_TABLE,
                    format!("relation \"pg_catalog.{name}\" does not exist"),
                    None,
                ))
            }
            Some("information_schema") if is_information_schema_view(name) => {
                return Err(information_schema_view_error(name))
            }
            Some("information_schema") => {
                return Err(sqlstate_error(
                    ERRCODE_UNDEFINED_TABLE,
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
                ERRCODE_WRONG_OBJECT_TYPE,
                format!("cannot lock rows in sequence \"{name}\""),
                None,
            ));
        }
    }
    Ok(())
}

/// PostgreSQL looks up the new type of `ALTER COLUMN TYPE` after the table and the column, and
/// before it changes anything, so a bad type fails with its own error. Example: `TYPE text(3)`
/// fails with 42601. The translator then refuses each valid statement with 0A000.
fn check_altered_column_type(
    conn: &Arc<Connection>,
    parse_result: &turso_pg_parser::ParseResult,
) -> Result<()> {
    let Some((schema, table, column, type_name)) =
        turso_pg_parser::altered_column_type(parse_result)
    else {
        return Ok(());
    };
    // The translator refuses the statement when the table or the column is missing.
    let has_column = relation_lookup_namespaces(conn, schema.as_deref())
        .into_iter()
        .find_map(|ns| {
            conn.with_schema(ns.database_id(), |s| {
                s.get_btree_table(ns.target.id, &table)
                    .map(|t| t.get_column(&column).is_some())
            })
        })
        .unwrap_or(false);
    if has_column {
        crate::sql_functions::schema_typer(&conn.current_schema())
            .typer()
            .searching(crate::typer::session_search_path(conn))
            .type_of_declaration(&type_name, None)?;
    }
    Ok(())
}

/// Parses the CREATE DOMAIN statement `sql` and resolves the names in its DEFAULT and CHECKs. The
/// domain stores these expressions as text, so the text gets the results, as in CREATE TABLE.
// FIXME(pg-stored-text): PostgreSQL stores the analyzed expressions in typdefaultbin and conbin.
// When the catalog stores them, the analysis of an expression resolves its names.
pub(crate) fn create_domain_with_resolved_names(
    conn: &Arc<Connection>,
    sql: &str,
) -> Result<PgTypeStmt> {
    let parse_result = turso_pg_parser::parse(sql).map_err(sql_parse_error)?;
    let (sql, parse_result) =
        crate::user_types::qualify_stored_type_names(conn, Cow::Borrowed(sql), parse_result)?;
    let (sql, parse_result) = resolve_reg_constants(conn, sql, parse_result)?;
    turso_pg_parser::type_stmt::type_statement_of(&sql, &parse_result).map_err(sql_parse_error)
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
    refuse_reg_constants_of_domains(conn, &parse_result)?;
    let mut constants = turso_pg_parser::reg_constants_to_resolve(&parse_result);
    let arguments = regclass_arguments(conn, &parse_result)?;
    let argument_locations: HashSet<usize> =
        arguments.iter().map(|argument| argument.location).collect();
    constants.extend(arguments);
    if constants.is_empty() {
        return Ok((sql, parse_result));
    }
    constants.sort_by_key(|constant| constant.location);
    let creates_domain = CommandTag::of(&parse_result) == CommandTag::CreateDomain;
    let created = created_table(conn, &parse_result);
    let created_sequences = created_sequences(conn, &parse_result)?;
    let mut sql = sql.into_owned();
    for constant in constants.iter().rev() {
        // The table that the statement creates does not exist yet, so a
        // constant that names it keeps its name.
        if constant.kind == RegKind::Class
            && names_created_table(conn, &constant.text, created.as_ref())
        {
            continue;
        }
        if constant.kind == RegKind::Class {
            if let Some(sequence) = created_sequence(conn, &constant.text, &created_sequences) {
                // FIXME(pg-sequence-order): PostgreSQL creates a serial's sequence before it
                // analyzes the table and stores the sequence's oid. The sequence has no oid yet,
                // so the text names it with its schema, as the serial column's own default does.
                // Creating the sequence first replaces this name with the oid.
                let name = stored_sequence_name(conn, &sequence.schema, &sequence.name)?
                    .iter()
                    .map(|part| turso_pg_parser::quote_identifier(part))
                    .collect::<Vec<_>>()
                    .join(".");
                sql = turso_pg_parser::replace_string_constant(&sql, constant.location, &name)
                    .map_err(sql_parse_error)?;
                continue;
            }
        }
        let oid = match constant.kind {
            RegKind::Class => regclass_oid_of_text(conn, &constant.text),
            RegKind::Type => regtype_oid_of_text(conn, &constant.text),
        };
        let oid = match oid {
            Ok(oid) => oid,
            // PostgreSQL first reports the errors of the parts before this constant, such as a
            // name that is in use. The name stays, and the typer refuses it when CREATE DOMAIN
            // comes to its DEFAULT or CHECK.
            Err(_) if creates_domain => continue,
            Err(error) => return Err(error),
        };
        let oid = oid.to_string();
        sql = turso_pg_parser::replace_string_constant(&sql, constant.location, &oid)
            .map_err(sql_parse_error)?;
        if argument_locations.contains(&constant.location) {
            // Store the constant as PostgreSQL does: `nextval('16385'::regclass)`.
            sql.insert_str(constant.location + oid.len() + 2, "::regclass");
        }
    }
    let parse_result = turso_pg_parser::parse(&sql).map_err(sql_parse_error)?;
    Ok((Cow::Owned(sql), parse_result))
}

/// Fails with 0A000 for a string constant of a domain over regclass or regtype.
// FIXME(pg-stored-text): the stored text keeps the name, not the oid, and a schema load has
// no search path. A stored expression tree with the oid replaces this refusal.
fn refuse_reg_constants_of_domains(
    conn: &Arc<Connection>,
    parse_result: &turso_pg_parser::ParseResult,
) -> Result<()> {
    use crate::functions::lsyscache::REGTYPEOID;
    let constants = turso_pg_parser::named_type_constants(parse_result);
    if constants.is_empty() {
        return Ok(());
    }
    let session = crate::runtime::ConnectionSession::of(conn)?;
    for constant in constants {
        // Leave a bad name to the typer, which gives PostgreSQL's error.
        let Ok(oid) = regtype_oid_of_text(conn, &constant.type_name) else {
            continue;
        };
        let mut typid = crate::typing::Oid::try_from(oid).expect("a type oid fits in 32 bits");
        loop {
            let element = crate::functions::lsyscache::get_element_type(&session, typid)?;
            if element == 0 {
                break;
            }
            typid = element;
        }
        if crate::functions::lsyscache::get_typtype(&session, typid)?
            != crate::functions::lsyscache::TYPTYPE_DOMAIN
        {
            continue;
        }
        let base = crate::functions::lsyscache::get_base_type(&session, typid)?;
        let base = match crate::functions::lsyscache::get_element_type(&session, base)? {
            0 => base,
            element => element,
        };
        if base == REGCLASSOID || base == REGTYPEOID {
            return Err(sqlstate_error(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                format!(
                    "a string constant of the type {}, a domain over {}, in a stored expression is not supported",
                    crate::functions::lsyscache::format_type_be(&session, typid)?,
                    if base == REGCLASSOID { "regclass" } else { "regtype" },
                ),
                None,
            ));
        }
    }
    Ok(())
}

/// String constants passed uncast to a regclass parameter, such as `'s'` in `nextval('s')`.
// FIXME(pg-catalog): rewrites the text before the typer picks the function, so only calls
// with one possible pg_catalog candidate qualify. A stored tree with the oid replaces this.
fn regclass_arguments(
    conn: &Arc<Connection>,
    parse_result: &turso_pg_parser::ParseResult,
) -> Result<Vec<turso_pg_parser::RegConstant>> {
    let is_policy = CommandTag::of(parse_result) == CommandTag::CreatePolicy;
    let mut constants = Vec::new();
    for argument in turso_pg_parser::string_arguments_of_table_statement(parse_result) {
        let name = match argument.function.as_slice() {
            [name] => name,
            [schema, name] if schema == "pg_catalog" => name,
            _ => continue,
        };
        if !only_builtin_candidate_takes_regclass(
            conn,
            name,
            argument.arguments,
            argument.position,
        )? {
            continue;
        }
        if sql_functions::user_function_is_named(conn, name) {
            if is_policy {
                return Err(sqlstate_error(
                    ERRCODE_FEATURE_NOT_SUPPORTED,
                    format!(
                        "a policy condition that gives the string '{}' to {name}, a name that \
                         a function of a user also has, is not supported",
                        argument.text
                    ),
                    None,
                ));
            }
            continue;
        }
        constants.push(turso_pg_parser::RegConstant {
            kind: RegKind::Class,
            location: argument.location,
            text: argument.text,
        });
    }
    Ok(constants)
}

/// Whether the pg_catalog function `name` with `argument_count` arguments has exactly one
/// candidate, with a regclass parameter at `position` that is not VARIADIC.
fn only_builtin_candidate_takes_regclass(
    conn: &Connection,
    name: &str,
    argument_count: usize,
    position: usize,
) -> Result<bool> {
    let schema = conn.current_schema();
    let candidates = sql_functions::schema_typer(&schema)
        .typer()
        .call_candidates("pg_catalog", name, argument_count)?;
    Ok(match candidates.as_slice() {
        [(arguments, false)] => arguments.get(position) == Some(&REGCLASSOID),
        _ => false,
    })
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
    let Ok(RegClassInput::Name { schema, name }) = parse_regclass(text) else {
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

/// The sequence in `created` that `text` names, as the search path finds it.
fn created_sequence<'a>(
    conn: &Arc<Connection>,
    text: &str,
    created: &'a [SerialSequence],
) -> Option<&'a SerialSequence> {
    let Ok(RegClassInput::Name { schema, name }) = parse_regclass(text) else {
        return None;
    };
    created.iter().find(|sequence| {
        let Some(namespace) = conn.qualifier(&sequence.schema) else {
            return false;
        };
        let is_sequence_namespace = |other: &Qualifier| {
            other.database_id() == namespace.database_id() && other.target.id == namespace.target.id
        };
        // An unqualified name is the sequence when the search path finds no other
        // relation of that name first.
        sequence.name == name
            && relation_lookup_namespaces(conn, schema.as_deref())
                .into_iter()
                .find(|other| {
                    is_sequence_namespace(other)
                        || conn.with_schema(other.database_id(), |s| {
                            s.relation_kind(other.target.id, &name).is_some()
                        })
                })
                .is_some_and(|other| is_sequence_namespace(&other))
    })
}

/// The sequences that a CREATE or ALTER TABLE creates for serial and identity columns.
/// Fails when the statement cannot be translated.
fn created_sequences(
    conn: &Arc<Connection>,
    parse_result: &turso_pg_parser::ParseResult,
) -> Result<Vec<SerialSequence>> {
    if turso_pg_parser::create_table_name(parse_result).is_none()
        && turso_pg_parser::alter_table_add_table(parse_result).is_none()
    {
        return Ok(Vec::new());
    }
    let conn_for_names = Arc::clone(conn);
    PostgreSQLTranslator::new()
        .with_relation_name_check(move |schema, name| {
            schema_has_relation(&conn_for_names, schema, name)
        })
        .translate_with_prereqs(parse_result)
        .map(|translated| translated.serial_sequences)
        .map_err(|error| translation_error(conn, error))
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
                ERRCODE_UNDEFINED_TABLE,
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
        ERRCODE_WRONG_OBJECT_TYPE,
        format!("referenced relation \"{name}\" is not a table"),
        None,
    )
}

/// The schema that a statement creates an object in: `written`, the schema that the statement
/// names, or else the current schema. Fails as PostgreSQL does when there is no current schema.
pub(crate) fn schema_to_create_in(conn: &Connection, written: Option<&str>) -> Result<String> {
    match written {
        Some(schema) => Ok(schema.to_string()),
        None => current_schema(conn).ok_or_else(|| {
            sqlstate_error(
                ERRCODE_INVALID_SCHEMA_NAME,
                "no schema has been selected to create in",
                None,
            )
        }),
    }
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
            }) || class_name_is_taken(conn, namespace, name)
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

/// Inserts `CONSTRAINT name` before each constraint. Goes from the last offset to the first,
/// so the earlier offsets stay valid.
fn name_added_constraints<'a>(
    sql: Cow<'a, str>,
    constraint_names: &[(usize, String)],
) -> Cow<'a, str> {
    if constraint_names.is_empty() {
        return sql;
    }
    let mut constraint_names: Vec<&(usize, String)> = constraint_names.iter().collect();
    constraint_names.sort_by_key(|(location, _)| std::cmp::Reverse(*location));
    let mut sql = sql.into_owned();
    for (location, name) in constraint_names {
        sql = turso_pg_parser::name_added_constraint(&sql, *location, name);
    }
    Cow::Owned(sql)
}

/// Writes out each serial or identity column with its schema-qualified sequence, because the
/// stored text is loaded with no search path.
fn write_out_serial_columns<'a>(
    conn: &Arc<Connection>,
    sql: Cow<'a, str>,
    sequences: &[SerialSequence],
) -> Result<Cow<'a, str>> {
    let mut sql = sql;
    for sequence in sequences {
        let stored_name = stored_sequence_name(conn, &sequence.schema, &sequence.name)?;
        let parts: Vec<&str> = stored_name.iter().map(String::as_str).collect();
        let written_out = turso_pg_parser::write_out_serial_column(&sql, &sequence.column, &parts)
            .map_err(sql_parse_error)?;
        sql = Cow::Owned(written_out);
    }
    Ok(sql)
}

/// The parts of the qualified name with which a table's stored text names the sequence
/// `schema`.`name`.
// FIXME(pg-catalog): PostgreSQL stores the sequence oid, so a rename does not break the
// default. The stored text names it by name.
fn stored_sequence_name(conn: &Arc<Connection>, schema: &str, name: &str) -> Result<Vec<String>> {
    let namespace = relation_lookup_namespaces(conn, Some(schema))
        .into_iter()
        .next()
        .ok_or_else(|| undefined_schema(schema))?;
    let schema = if namespace.is_database() {
        "public"
    } else {
        schema
    };
    Ok(vec![schema.to_string(), name.to_string()])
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
fn database_of(conn: &Connection, namespace: &Qualifier) -> String {
    conn.namespace_name(namespace.database_id())
        .expect("the database of a namespace has a name")
}

/// PostgreSQL's current_schema(): the first schema of `search_path` that exists, or None when
/// none exists. The default search_path, "$user", public, gives public, since there is no schema
/// named after a user.
pub(crate) fn current_schema(conn: &Connection) -> Option<String> {
    current_schemas(conn, false).into_iter().next()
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

/// Whether `name`, a relation name written without a schema, names a relation of pg_catalog.
/// Example: with `search_path = s, pg_catalog` and a table `s.pg_class`, `pg_class` names
/// `s.pg_class`.
// FIXME(pg-search-path): this is core's lookup of a relation, for the checks that run before
// core looks up the name. Checks at core's lookup of the relation replace this.
pub(crate) fn finds_catalog_relation(conn: &Connection, name: &str) -> bool {
    let schema = conn.current_schema();
    catalog::is_catalog_relation_name(name)
        && !conn
            .search_order_with_catalog()
            .into_iter()
            .take_while(|namespace| !namespace.id.is_root())
            .filter_map(|namespace| schema.relation_kind(namespace.id, name))
            .any(|kind| kind != turso_core::schema::RelationKind::Index)
}

/// Refuses INSERT, UPDATE or DELETE on a catalog table (no privilege) or view (55000).
fn reject_catalog_dml(conn: &Arc<Connection>, stmt: &ast::Stmt) -> Result<()> {
    let table = match stmt {
        ast::Stmt::Insert { tbl_name, .. } => Some(tbl_name),
        ast::Stmt::Delete { tbl_name, .. } => Some(tbl_name),
        ast::Stmt::Update(update) => Some(&update.tbl_name),
        _ => None,
    };

    let Some(table) = table else {
        return Ok(());
    };
    let table_name = table.name.as_str();
    let names_catalog = match &table.namespace {
        // The parser writes pg_catalog as `main`.
        Some(namespace) => {
            namespace.as_str() == "main" && catalog::is_catalog_table_name(table_name)
        }
        None => finds_catalog_relation(conn, table_name),
    };
    if !names_catalog {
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
            ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE,
            format!("cannot {verb} view \"{table_name}\""),
            None,
        ));
    }
    if !conn.current_role_is_superuser() {
        return Err(LimboError::PermissionDenied(Box::new(
            PermissionDenied::privilege(Action::Write, Object::Table(table_name.to_string())),
        )));
    }
    // FIXME(pg-catalog-dml): PostgreSQL lets a superuser write catalog rows. Ours are built from
    // the schema, so a write would change nothing. Catalogs that store objects replace this.
    Err(not_supported(format!(
        "{verb} pg_catalog table \"{table_name}\""
    )))
}

/// Refuses a statement that changes the definition of a catalog table, as
/// PostgreSQL does. A table of the same name in a schema of the user's is
/// not a catalog table.
fn reject_catalog_ddl(conn: &Connection, stmt: &ast::Stmt) -> Result<()> {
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
    let names_catalog = match schema {
        // The parser writes pg_catalog as `main`.
        Some(schema) => schema.as_str() == "main" && catalog::is_catalog_table_name(table_name),
        None => finds_catalog_relation(conn, table_name),
    };
    if !names_catalog || catalog::is_catalog_view_name(table_name) {
        return Ok(());
    }
    Err(sqlstate_error(
        ERRCODE_INSUFFICIENT_PRIVILEGE,
        format!("permission denied: \"{table_name}\" is a system catalog"),
        None,
    ))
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
    let stmt = match stmt {
        FrontendStmt::Set(set_stmt) => crate::Statement::new(handle_pg_set(pg_conn, &set_stmt)?),
        FrontendStmt::SetTransaction => prepare_set_transaction(pg_conn, parse_result)?,
        FrontendStmt::Show(show_stmt) => {
            crate::Statement::new(handle_pg_show(pg_conn, &show_stmt)?)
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
        | FrontendStmt::CreateTrigger(_)
        | FrontendStmt::DropTrigger(_)
        | FrontendStmt::Truncate(_)
        | FrontendStmt::CopyFrom(_)
        | FrontendStmt::RefreshMatview(_)
        | FrontendStmt::CommentOn(_)
        | FrontendStmt::Grant(_)
        | FrontendStmt::Prepare(_)
        | FrontendStmt::Deallocate(_)
        | FrontendStmt::TypeCatalog(_)
        | FrontendStmt::ExtensionCatalog(_)) => crate::Statement::with_deferred(
            noop_statement(&pg_conn.conn)?,
            DeferredExecution::new(
                pg_conn,
                DeferredOperation::Frontend(stmt),
                CommandTag::of(parse_result),
            ),
        ),
    };
    Ok(Some(stmt.with_result_kind(result_kind)))
}

/// The engine error for an error of the translator.
fn translation_error(_conn: &Arc<Connection>, error: ParseError) -> LimboError {
    sql_parse_error(error)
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

/// LOCK TABLE. Checks run when it executes, in PostgreSQL's order: 25P01 outside a
/// transaction block, then per table: schema USAGE, existence, lock privilege.
fn prepare_lock_table(
    pg_conn: &Arc<PgConnectionInner>,
    sql: &str,
    parse_result: &turso_pg_parser::ParseResult,
    names: Vec<Vec<String>>,
) -> Result<crate::Statement> {
    // The translation refuses modes other than ACCESS SHARE. `SELECT 0 FROM t1, t2 LIMIT 0`
    // reports a missing table as SELECT does.
    let check = PostgreSQLTranslator::new()
        .translate_with_prereqs(parse_result)
        .map_err(|e| translation_error(&pg_conn.conn, e))?
        .cmd;
    let sql = sql.to_string();
    let conn = Arc::clone(&pg_conn.conn);
    let post_run = std::sync::Arc::new(move |result: crate::Result<()>| {
        result?;
        if conn.get_auto_commit() {
            return Err(sqlstate_error(
                ERRCODE_NO_ACTIVE_SQL_TRANSACTION,
                "LOCK TABLE can only be used in transaction blocks",
                None,
            )
            .into());
        }
        let checks = !conn.current_role_is_superuser();
        for name in &names {
            if let (true, [schema_name, _]) = (checks, name.as_slice()) {
                check_schema_usage(&conn, schema_name)?;
            }
            match find_relation(&conn, name) {
                Some((namespace, relation)) => {
                    if checks && !may_lock_in_access_share_mode(&conn, namespace, &relation) {
                        return Err(LimboError::PermissionDenied(Box::new(
                            PermissionDenied::privilege(Action::Read, Object::Table(relation)),
                        ))
                        .into());
                    }
                }
                None => {
                    conn.prepare_translated_cmd(check.clone(), &sql)?;
                }
            }
        }
        Ok(())
    });
    Ok(crate::Statement::new_with_post_run(
        noop_statement(&pg_conn.conn)?,
        post_run,
    ))
}

/// Whether the current role may lock `name` in ACCESS SHARE mode.
fn may_lock_in_access_share_mode(
    conn: &Arc<Connection>,
    namespace: NamespaceId,
    name: &str,
) -> bool {
    let role = conn.current_role();
    let dialect = conn.dialect();
    conn.with_schema(turso_core::MAIN_DB_ID, |schema| {
        [
            ast::Privilege::Select,
            ast::Privilege::Insert,
            ast::Privilege::Update,
            ast::Privilege::Delete,
            ast::Privilege::Truncate,
            ast::Privilege::Maintain,
        ]
        .into_iter()
        .any(|privilege| {
            dialect.role_has_relation_privilege(schema, namespace, name, role, privilege)
        })
    })
}

/// Checks that the current role may run a statement that the frontend runs
/// itself, outside the privilege checks of core. Only a superuser may create
/// or drop schemas or read files.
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
            Object::Database(catalog::current_database_name(conn)),
        ),
        FrontendStmt::DropSchema(stmt) => {
            PermissionDenied::owner(Action::Drop, Object::Schema(stmt.name.clone()))
        }
        // The catalog checks the privileges with the other rules of the statement.
        FrontendStmt::CreateFunction(_)
        | FrontendStmt::DropFunction(_)
        | FrontendStmt::ExtensionCatalog(_)
        | FrontendStmt::CreateTrigger(_)
        | FrontendStmt::DropTrigger(_)
        | FrontendStmt::TypeCatalog(_) => return Ok(()),
        FrontendStmt::CopyFrom(stmt) => {
            PermissionDenied::privilege(Action::Read, Object::File(stmt.filename.clone()))
        }
        FrontendStmt::RefreshMatview(stmt) => {
            return Err(sqlstate_error(
                ERRCODE_INSUFFICIENT_PRIVILEGE,
                format!("permission denied for materialized view {}", stmt.name),
                None,
            ));
        }
    };
    Err(LimboError::PermissionDenied(Box::new(denial)))
}

/// Fails unless the current role has CREATE on the schema that CREATE
/// FUNCTION makes a function of `schema` in.
pub(crate) fn check_create_function_in(conn: &Connection, schema: Option<&str>) -> Result<()> {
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
                            SchemaObject::Types(_) => None,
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
        ERRCODE_INVALID_SCHEMA_NAME,
        format!("schema \"{schema}\" does not exist"),
        None,
    )
}

fn noop_statement(conn: &Arc<Connection>) -> Result<Statement> {
    conn.prepare("SELECT 0 WHERE false")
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
                    ERRCODE_INVALID_PARAMETER_VALUE,
                    format!("SET {name} takes only one argument"),
                    None,
                ))
            }
        },
        (Some(Parameter::BuiltIn(parameter)), PgSetTo::Values(values)) => {
            if values.len() != 1 && !parameter.accepts_list() {
                return Err(sqlstate_error(
                    ERRCODE_INVALID_PARAMETER_VALUE,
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
            ERRCODE_ACTIVE_SQL_TRANSACTION,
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
            ERRCODE_INVALID_NAME,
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
    sqlstate_error(ERRCODE_FEATURE_NOT_SUPPORTED, "incorrect format", None)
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
            ERRCODE_INVALID_PARAMETER_VALUE,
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
            ERRCODE_DUPLICATE_SCHEMA,
            format!("schema \"{name}\" already exists"),
            None,
        ))
    };
    if conn.qualifier(&name).is_some() {
        return already_exists();
    }
    if name.starts_with("pg_") {
        return Err(sqlstate_error(
            ERRCODE_RESERVED_NAME,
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
            ERRCODE_FEATURE_NOT_SUPPORTED,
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
                ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST,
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
    let namespace = conn.qualifier(&name).expect("the schema exists").target.id;
    // Without CASCADE, the catalog refuses a schema that has objects when core compiles
    // DROP SCHEMA.
    let (objects, extensions) = if stmt.cascade {
        (
            schema_objects(conn, &name)?,
            crate::extension_catalog::extensions_in_schema(conn, namespace),
        )
    } else {
        (Vec::new(), Vec::new())
    };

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
    commands.extend(extensions.into_iter().map(|extension| DeferredStatement {
        command: DeferredCommand::Postgres(format!(
            "DROP EXTENSION \"{}\"",
            extension.name.replace('"', "\"\"")
        )),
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
        context: if stmt.cascade {
            CommandContext::DropSchema {
                schema: name,
                scope: RemovalScope::Namespace(namespace),
            }
        } else {
            CommandContext::Default
        },
    });
    Ok(commands)
}

fn engine_statement(sql: String) -> DeferredStatement {
    DeferredStatement {
        command: DeferredCommand::Engine(sql),
        context: CommandContext::Default,
    }
}

/// The command for `stmt`, a statement that only the frontend's catalog knows. There is no command
/// if the statement changes nothing, such as `DROP FUNCTION IF EXISTS` for a missing function.
fn catalog_commands(conn: &Arc<Connection>, stmt: ast::Stmt) -> Result<Vec<DeferredStatement>> {
    // The savepoint around a command starts the snapshot of a BEGIN block. A block cannot write
    // when another connection commits after its snapshot. So a statement that changes nothing
    // must not start the snapshot.
    if conn
        .prepare_ast_stmt(stmt.clone())?
        .get_program()
        .is_readonly()
    {
        return Ok(Vec::new());
    }
    Ok(vec![ast_statement(stmt)])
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
        // A foreign key that references a dropped table is not dropped. It refuses the DROP of
        // that table, also with CASCADE.
        for view in crate::catalog::views_reading(schema, relation.0, &relation.1) {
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
    if crate::error::sqlstate(&error) != ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST {
        return error;
    }
    let report = crate::error::ErrorReport::from(&error);
    sqlstate_error(
        ERRCODE_FEATURE_NOT_SUPPORTED,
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
            SchemaObject::Sequence(_) | SchemaObject::Types(_) => None,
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
            SchemaObject::View(_) | SchemaObject::Sequence(_) | SchemaObject::Types(_) => None,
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
    if crate::error::sqlstate(&error) != ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST {
        return error;
    }
    let report = crate::error::ErrorReport::from(&error);
    sqlstate_error(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        format!(
            "DROP SCHEMA \"{schema}\" CASCADE is not supported when an object of another schema \
             depends on an object of the schema"
        ),
        Some(report.detail.unwrap_or(report.message)),
    )
}

/// An object of a schema, which DROP SCHEMA ... CASCADE drops.
enum SchemaObject {
    View(String),
    Table(String),
    Sequence(String),
    /// All user types of the schema, by name. One statement drops them, because the CHECK of a
    /// domain can use any other type of the schema.
    Types(Vec<String>),
}

impl SchemaObject {
    /// The command that drops the object.
    fn drop_command(&self, schema: &str) -> DeferredCommand {
        match self {
            SchemaObject::View(name) => DeferredCommand::Ast(ast::Stmt::DropView {
                if_exists: false,
                view_name: relation_name(schema, name),
            }),
            SchemaObject::Table(name) => DeferredCommand::Ast(ast::Stmt::DropTable {
                if_exists: false,
                tbl_name: relation_name(schema, name),
            }),
            SchemaObject::Sequence(name) => DeferredCommand::Ast(ast::Stmt::DropSequence {
                if_exists: false,
                seq_name: relation_name(schema, name),
            }),
            SchemaObject::Types(names) => {
                let quoted_schema = turso_pg_parser::quote_identifier(schema);
                let written: Vec<String> = names
                    .iter()
                    .map(|name| {
                        format!(
                            "{quoted_schema}.{}",
                            turso_pg_parser::quote_identifier(name)
                        )
                    })
                    .collect();
                let drop = PgTypeStmt::DropType {
                    names: names
                        .iter()
                        .map(|name| ast::Type {
                            namespace: Some(schema.to_string()),
                            name: name.clone(),
                            size: None,
                            array_dimensions: 0,
                        })
                        .collect(),
                    if_exists: false,
                    cascade: true,
                    domain: false,
                };
                let sql = format!("DROP TYPE {} CASCADE", written.join(", "));
                DeferredCommand::Ast(CatalogStatement::Type(drop).into_stmt(sql))
            }
        }
    }
}

/// The DROP for a relation, schema-qualified so that the search path cannot change it.
fn drop_relation_sql(kind: &str, schema: &str, name: &str) -> String {
    format!(
        "DROP {kind} \"{}\".\"{}\"",
        schema.replace('"', "\"\""),
        name.replace('"', "\"\"")
    )
}

/// The schema-qualified name of a relation, for a DROP.
fn relation_name(schema: &str, name: &str) -> ast::QualifiedName {
    ast::QualifiedName::fullname(
        ast::Name::exact(schema.to_string()),
        ast::Name::exact(name.to_string()),
    )
}

/// The objects of schema `schema`, in the order that DROP SCHEMA drops them:
/// views, tables, types and sequences. The default of a domain can use a sequence.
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
    // Without frontend state, the database has no user types.
    let types = match crate::schema_state::schema_state(&current) {
        Some(state) => crate::user_types::types_in_drop_order(
            state,
            crate::typing::Oid::try_from(crate::namespace::namespace_oid(namespace))
                .expect("the oid of a schema is an oid"),
        ),
        None => Vec::new(),
    };
    Ok(views
        .into_iter()
        .map(SchemaObject::View)
        .chain(tables.into_iter().map(SchemaObject::Table))
        .chain((!types.is_empty()).then_some(SchemaObject::Types(types)))
        .chain(sequences.into_iter().map(SchemaObject::Sequence))
        .collect())
}

/// Whether `schema_name` is a schema: a namespace stored in the main
/// database. `main` and `temp` name databases, not schemas.
fn schema_exists(conn: &Connection, schema_name: &str) -> bool {
    conn.qualifier(schema_name)
        .is_some_and(|namespace| !namespace.is_database())
}

/// The INSERT of COPY FROM and the file's rows. Checks the table and columns before it
/// reads the file, as PostgreSQL does.
fn prepare_copy_rows(
    conn: &Arc<Connection>,
    stmt: &PgCopyFromStmt,
) -> Result<(String, Vec<Vec<Option<String>>>)> {
    let target = crate::copy::CopyTarget::find(
        conn,
        crate::copy::CopyDirection::From,
        stmt.schema_name.as_deref(),
        &stmt.table_name,
        stmt.columns.as_deref().unwrap_or_default(),
    )?;
    let data = std::fs::read_to_string(&stmt.filename)
        .map_err(|error| copy_file_error(&stmt.filename, &error))?;
    if let Some(view) = &target.view {
        return Err(crate::copy::view_copy_from_error(view));
    }
    let columns = target
        .columns
        .iter()
        .map(|column| turso_pg_parser::quote_identifier(column))
        .collect::<Vec<_>>()
        .join(", ");
    let placeholders = (1..=target.columns.len())
        .map(|index| format!("${index}"))
        .collect::<Vec<_>>()
        .join(", ");
    // COPY writes identity columns as given, like OVERRIDING SYSTEM VALUE.
    let insert_sql = format!(
        "INSERT INTO {} ({columns}) OVERRIDING SYSTEM VALUE VALUES ({placeholders})",
        target.relation
    );
    let delimiter = stmt
        .delimiter
        .as_ref()
        .and_then(|d| d.chars().next())
        .unwrap_or('\t');
    let null_string = stmt.null_string.as_deref().unwrap_or("\\N");
    let rows = parse_copy_text_format(&data, delimiter, null_string, &target.columns, stmt.header)?;
    Ok((insert_sql, rows))
}

/// PostgreSQL's error for a file that COPY FROM cannot read.
fn copy_file_error(filename: &str, error: &std::io::Error) -> LimboError {
    let (sqlstate, reason) = match error.kind() {
        std::io::ErrorKind::NotFound => (ERRCODE_UNDEFINED_FILE, "No such file or directory"),
        std::io::ErrorKind::PermissionDenied => {
            (ERRCODE_INSUFFICIENT_PRIVILEGE, "Permission denied")
        }
        // FIXME(pg-copy): PostgreSQL gives the strerror() text. Rust has its own text for these.
        _ => {
            return sqlstate_error(
                ERRCODE_IO_ERROR,
                format!("could not read file \"{filename}\": {error}"),
                None,
            )
        }
    };
    sqlstate_error_with_hint(
        sqlstate,
        format!("could not open file \"{filename}\" for reading: {reason}"),
        "COPY FROM instructs the PostgreSQL server process to read a file. You may want a \
         client-side facility such as psql's \\copy.",
    )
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

#[cfg(test)]
mod tests {
    use super::{
        frontend_stmt, noop_statement, open_database_with_io, CommandTag, DeferredExecution,
        DeferredOperation, PgConnection,
    };
    use crate::PostgresDialect;
    use std::sync::Arc;
    use turso_core::{
        Database, DatabaseOpts, MemoryIO, OpenFlags, OpenOptions, SessionRole, Value,
    };

    /// An OFD lock conflicts with a POSIX lock as a lock of another process does.
    #[cfg(target_os = "linux")]
    #[test]
    fn second_open_of_a_path_keeps_the_file_lock() {
        use turso_core::{io::SharedWalLockKind, UnixIO, IO};

        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("lock.db");
        let path = path.to_str().unwrap();
        let io: Arc<dyn IO> = Arc::new(UnixIO::new().unwrap());
        let open = || {
            open_database_with_io(io.clone(), path, OpenFlags::default(), DatabaseOpts::new())
                .unwrap()
        };
        let first = open();
        let probe = io.open_file(path, OpenFlags::NoLock, false).unwrap();
        let is_locked = || {
            !probe
                .shared_wal_probe_exclusive_byte(0, SharedWalLockKind::LinuxOfd)
                .unwrap()
        };
        assert!(is_locked());

        drop(open());
        assert!(is_locked());

        drop(first);
        assert!(!is_locked());
    }

    /// A connection to a database in memory without MVCC, which
    /// `open_database_with_io` turns on, and under which materialized
    /// views do not work.
    fn connect_without_mvcc() -> PgConnection {
        let io: Arc<dyn turso_core::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file(":memory:", turso_core::OpenFlags::default(), true)
            .unwrap();
        let options = OpenOptions::new(Arc::new(PostgresDialect))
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

    /// Fails if the session has no valid cached cast to the domain `pos`.
    fn kept_cast(connection: &PgConnection) -> Result<(), turso_core::LimboError> {
        let inner = connection.inner();
        let mut oid = connection.prepare("SELECT 'pos'::regtype::oid").unwrap();
        let oid = oid.run_collect_rows().unwrap()[0][0].as_int().unwrap();
        let state = super::session_state(inner).unwrap();
        let compile = || {
            Err(turso_core::LimboError::InternalError(
                "compiles".to_string(),
            ))
        };
        state
            .domain_cast(inner, oid.try_into().unwrap(), compile)
            .map(|_| ())
    }

    #[test]
    fn session_keeps_the_check_of_a_domain_until_the_catalog_or_a_setting_changes() {
        let connection = connect_without_mvcc();
        let read = || connection.execute("SELECT '{1}'::pos[]").unwrap();
        connection
            .execute("CREATE DOMAIN pos AS int CHECK (VALUE > 0)")
            .unwrap();
        connection.execute("CREATE TABLE t (a int)").unwrap();
        assert!(kept_cast(&connection).is_err());
        read();
        connection.execute("INSERT INTO t VALUES (1)").unwrap();
        kept_cast(&connection).unwrap();
        for change in [
            "CREATE DOMAIN other AS int",
            "SET search_path TO public",
            "SET ROLE postgres",
        ] {
            connection.execute(change).unwrap();
            assert!(kept_cast(&connection).is_err(), "{change}");
            read();
            kept_cast(&connection).unwrap();
        }
    }

    #[test]
    fn kept_check_of_a_domain_does_not_keep_the_connection() {
        let connection = connect_without_mvcc();
        connection
            .execute("CREATE DOMAIN pos AS int CHECK (VALUE > 0)")
            .unwrap();
        connection.execute("SELECT '{1}'::pos[]").unwrap();
        kept_cast(&connection).unwrap();
        let inner = Arc::downgrade(connection.inner());
        drop(connection);
        assert!(inner.upgrade().is_none());
    }

    /// The atttypid, atttypmod and attcollation of each column of `t`, before and after a reopen.
    /// Each test needs its own `path`, because the process keeps open databases by path.
    fn column_types_before_and_after_reopen(path: &str, ddl: &str) -> [Vec<String>; 2] {
        let io: Arc<dyn turso_core::IO> = Arc::new(MemoryIO::new());
        // Without MVCC: see `connect_without_mvcc`.
        let open = || {
            let file = io
                .open_file(path, turso_core::OpenFlags::default(), true)
                .unwrap();
            let options = OpenOptions::new(Arc::new(PostgresDialect)).storage(Arc::new(
                turso_core::storage::database::DatabaseFile::new(file),
            ));
            let mut state = crate::OpenDatabaseState::default();
            loop {
                match crate::open_database_async(
                    &mut state,
                    io.clone(),
                    path,
                    &options,
                    turso_core::ConnectOpts::new(SessionRole::Superuser),
                )
                .unwrap()
                {
                    turso_core::IOResult::Done(db) => break db,
                    turso_core::IOResult::IO(completions) => completions.wait(io.as_ref()).unwrap(),
                }
            }
        };
        let column_types = |conn: &PgConnection| {
            conn.query(
                "SELECT attname, atttypid, atttypmod, attcollation FROM pg_attribute \
                 WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 't') AND attnum > 0",
            )
            .unwrap()
            .unwrap()
            .run_collect_rows()
            .unwrap()
            .into_iter()
            .map(|row| {
                row.iter()
                    .map(|value| value.to_string())
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .collect::<Vec<_>>()
        };
        let db = open();
        let conn = PgConnection::connect(&db).unwrap();
        conn.execute(ddl).unwrap();
        let before = column_types(&conn);
        conn.close().unwrap();
        drop(conn);
        drop(db);

        let db = open();
        let conn = PgConnection::connect(&db).unwrap();
        [before, column_types(&conn)]
    }

    #[test]
    fn column_types_and_modifiers_survive_a_reopen() {
        let expected = [
            "a 1043 9 100",
            // numeric(10,2): ((10 << 16) | 2) + 4.
            "b 1700 655366 0",
            "c 25 -1 100",
            "d 1042 7 100",
        ];
        let [before, after] = column_types_before_and_after_reopen(
            "types-survive-a-reopen.db",
            "CREATE TABLE t (a varchar(5), b numeric(10,2), c text, d char(3)); \
             CREATE INDEX i ON t (c)",
        );
        assert_eq!(before, expected);
        assert_eq!(after, expected);
    }

    #[test]
    fn column_collations_survive_a_reopen() {
        // 950 is the collation "C" in pg_collation.
        let expected = ["a 1043 9 950", "c 25 -1 950"];
        let [before, after] = column_types_before_and_after_reopen(
            "collations-survive-a-reopen.db",
            "CREATE TABLE t (a varchar(5) COLLATE \"C\", c text COLLATE \"C\")",
        );
        assert_eq!(before, expected);
        assert_eq!(after, expected);
    }

    /// Core's own tables use SQLite type names, which are not PostgreSQL types.
    /// The second open replays the MVCC log of the first.
    #[test]
    fn a_database_file_opens_and_opens_again() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("opens-again.db");
        let open = || connect_to_file(&path);
        // `sql` orders by `name` without a sort, so it reads through the index on `name`.
        let rows_in_index_order = |conn: &PgConnection, sql: &str| {
            let (rows, sorts) = rows_and_sorts(conn, sql);
            assert_eq!(sorts, 0, "{sql}");
            rows
        };
        {
            let conn = open();
            conn.execute(
                "CREATE TABLE t (id int PRIMARY KEY, name text, price numeric(10,2), qty int); \
                 CREATE INDEX t_name ON t (name); \
                 INSERT INTO t VALUES (1, 'pear', 2.25, 20), (2, 'apple', 1.5, 10), (3, 'fig', 9, 30)",
            )
            .unwrap();
            assert_eq!(
                rows_in_index_order(&conn, "SELECT id, name FROM t ORDER BY name"),
                ["2 apple", "3 fig", "1 pear"]
            );
        }
        let conn = open();
        assert_eq!(
            rows_in_index_order(
                &conn,
                "SELECT id, name, price::text, qty FROM t ORDER BY name"
            ),
            ["2 apple 1.50 10", "3 fig 9.00 30", "1 pear 2.25 20"]
        );
        conn.execute("INSERT INTO t VALUES (4, 'kiwi', 0.75, 40)")
            .unwrap();
        assert_eq!(
            rows_in_index_order(&conn, "SELECT id FROM t WHERE qty > 10 ORDER BY name"),
            ["3", "4", "1"]
        );
        let error = conn
            .execute("INSERT INTO t VALUES (4, 'plum', 1, 1)")
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "duplicate key value violates unique constraint \"t_pkey\""
        );
    }

    /// Core types its own UPDATE of `sqlite_schema`, a SQLite table. The new column keeps
    /// its PostgreSQL type in the session that added it.
    #[test]
    fn alter_table_changes_the_row_of_its_table() {
        let dir = tempfile::tempdir().unwrap();
        let conn = connect_to_file(&dir.path().join("alter-table.db"));
        let rows = |sql: &str| rows_and_sorts(&conn, sql).0;
        conn.execute(
            "CREATE TABLE t (id int PRIMARY KEY, name text); \
             INSERT INTO t VALUES (1, 'pear'), (2, 'apple'); \
             ALTER TABLE t ADD COLUMN price numeric(10,2); \
             ALTER TABLE t ADD COLUMN qty int; \
             INSERT INTO t VALUES (3, 'fig', 9, 30)",
        )
        .unwrap();
        assert_eq!(
            rows("SELECT id, name, price::text, qty + 1 FROM t ORDER BY id"),
            ["1 pear NULL NULL", "2 apple NULL NULL", "3 fig 9.00 31"]
        );
        conn.execute("ALTER TABLE t ADD CONSTRAINT t_name_key UNIQUE (name)")
            .unwrap();
        let error = conn
            .execute("INSERT INTO t VALUES (4, 'fig', 1, 1)")
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "duplicate key value violates unique constraint \"t_name_key\""
        );
        conn.execute(
            "ALTER TABLE t DROP COLUMN price; \
             ALTER TABLE t RENAME COLUMN name TO title",
        )
        .unwrap();
        assert_eq!(
            rows("SELECT id, title || '!', qty FROM t ORDER BY id"),
            ["1 pear! NULL", "2 apple! NULL", "3 fig! 30"]
        );
    }

    /// Text printed from core's own tree would have SQLite type names and lose the types.
    #[test]
    fn alter_table_stores_postgresql_text_that_a_later_open_reads() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("alter-reopen.db");
        let columns = "SELECT column_name, data_type, numeric_precision, numeric_scale \
                       FROM information_schema.columns WHERE table_name = 'u' \
                       ORDER BY ordinal_position";
        {
            let conn = connect_to_file(&path);
            conn.execute(
                "CREATE TABLE t (id int PRIMARY KEY, name text, \
                     price numeric(10,2) CONSTRAINT positive_price CHECK (price > 0), \
                     note text); \
                 INSERT INTO t VALUES (1, 'pear', 2.25, 'n'); \
                 ALTER TABLE t RENAME COLUMN name TO title; \
                 ALTER TABLE t RENAME COLUMN price TO cost; \
                 ALTER TABLE t RENAME TO u; \
                 ALTER TABLE u ADD COLUMN qty int; \
                 ALTER TABLE u DROP COLUMN note; \
                 ALTER TABLE u ADD CONSTRAINT u_qty_check CHECK (qty < 100); \
                 ALTER TABLE u ADD CONSTRAINT u_title_key UNIQUE (title); \
                 INSERT INTO u VALUES (2, 'fig', 9, 30); \
                 CREATE TABLE \"Old Name\" (\"Key\" int PRIMARY KEY, \"A b\" date); \
                 ALTER TABLE \"Old Name\" RENAME COLUMN \"A b\" TO \"select\"; \
                 ALTER TABLE \"Old Name\" RENAME TO \"New Name\"; \
                 INSERT INTO \"New Name\" VALUES (1, '2024-02-29')",
            )
            .unwrap();
            assert_eq!(
                stored_table_sql(&conn, "u"),
                "/* turso_frontend:postgres */ CREATE TABLE __turso_ns2200_u (id int CONSTRAINT t_pkey \
                 PRIMARY KEY, \
                 title text, cost numeric(10, 2) CONSTRAINT positive_price CHECK (cost > 0), \
                 qty int, \
                 CONSTRAINT u_qty_check CHECK (qty < 100), CONSTRAINT u_title_key UNIQUE (title))"
            );
        }
        {
            let conn = connect_to_file(&path);
            let rows = |sql: &str| rows_and_sorts(&conn, sql).0;
            assert_eq!(
                rows(columns),
                [
                    "id integer 32 0",
                    "title text NULL NULL",
                    "cost numeric 10 2",
                    "qty integer 32 0"
                ]
            );
            assert_eq!(
                rows("SELECT id, title || '!', cost::text, qty + 1 FROM u ORDER BY id"),
                ["1 pear! 2.25 NULL", "2 fig! 9.00 31"]
            );
            // A name that needs quotes keeps them in the stored text.
            assert_eq!(
                rows("SELECT \"Key\", (\"select\" + 1)::text FROM \"New Name\""),
                ["1 2024-03-01"]
            );
            for (insert, error) in [
                (
                    "INSERT INTO u VALUES (3, 'kiwi', 0, 1)",
                    "new row for relation \"u\" violates check constraint \"positive_price\"",
                ),
                (
                    "INSERT INTO u VALUES (3, 'kiwi', 1, 100)",
                    "new row for relation \"u\" violates check constraint \"u_qty_check\"",
                ),
                (
                    "INSERT INTO u VALUES (3, 'fig', 1, 1)",
                    "duplicate key value violates unique constraint \"u_title_key\"",
                ),
            ] {
                assert_eq!(conn.execute(insert).unwrap_err().to_string(), error);
            }
            // Alter the text that the reopen read.
            conn.execute(
                "ALTER TABLE u ADD COLUMN weight numeric(6,3); \
                 ALTER TABLE u RENAME COLUMN qty TO amount; \
                 INSERT INTO u VALUES (3, 'kiwi', 1, 5, 0.5)",
            )
            .unwrap();
        }
        let conn = connect_to_file(&path);
        assert_eq!(
            rows_and_sorts(
                &conn,
                "SELECT id, cost::text, amount, weight::text FROM u ORDER BY id"
            )
            .0,
            ["1 2.25 NULL NULL", "2 9.00 30 NULL", "3 1.00 5 0.500"]
        );
        assert_eq!(
            conn.execute("INSERT INTO u VALUES (4, 'plum', 1, 100, 1)")
                .unwrap_err()
                .to_string(),
            "new row for relation \"u\" violates check constraint \"u_qty_check\""
        );
    }

    /// ADD COLUMN writes the typed default into each existing row, because core has no
    /// typed value for old rows (`FIXME(pg-attmissingval)` in `translate/alter.rs`).
    #[test]
    fn add_column_gives_the_rows_that_exist_the_typed_default() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("add-column-default.db");
        let select = "SELECT id, n + 1, price::text, (day + 1)::text, note, nothing FROM t \
                      ORDER BY id";
        {
            let conn = connect_to_file(&path);
            conn.execute(
                "CREATE TABLE t (id int PRIMARY KEY); \
                 INSERT INTO t VALUES (1); \
                 ALTER TABLE t ADD COLUMN n int NOT NULL DEFAULT 7; \
                 ALTER TABLE t ADD COLUMN price numeric(10,2) DEFAULT 1.5; \
                 ALTER TABLE t ADD COLUMN day date DEFAULT '2024-02-28'; \
                 ALTER TABLE t ADD COLUMN note text DEFAULT 'none'; \
                 ALTER TABLE t ADD COLUMN nothing int DEFAULT NULL; \
                 INSERT INTO t (id) VALUES (2); \
                 INSERT INTO t VALUES (3, 1, 2, '2025-01-01', 'x', 4)",
            )
            .unwrap();
            assert_eq!(
                rows_and_sorts(&conn, select).0,
                [
                    "1 8 1.50 2024-02-29 none NULL",
                    "2 8 1.50 2024-02-29 none NULL",
                    "3 2 2.00 2025-01-02 x 4"
                ]
            );
            assert_eq!(
                stored_table_sql(&conn, "t"),
                "/* turso_frontend:postgres */ CREATE TABLE __turso_ns2200_t (id int CONSTRAINT t_pkey \
                 PRIMARY KEY, \
                 n int NOT NULL DEFAULT 7, price numeric(10, 2) DEFAULT 1.5, \
                 day date DEFAULT '2024-02-28', note text DEFAULT 'none', \
                 nothing int DEFAULT NULL)"
            );
        }
        let conn = connect_to_file(&path);
        conn.execute("INSERT INTO t (id) VALUES (4)").unwrap();
        assert_eq!(
            rows_and_sorts(&conn, select).0,
            [
                "1 8 1.50 2024-02-29 none NULL",
                "2 8 1.50 2024-02-29 none NULL",
                "3 2 2.00 2025-01-02 x 4",
                "4 8 1.50 2024-02-29 none NULL"
            ]
        );
    }

    /// The stored text qualifies each user function that a DEFAULT or CHECK calls, with the
    /// schema that the typer chose. A reopen has no search path. pg_catalog functions stay bare.
    #[test]
    fn table_text_gets_the_schema_of_each_function_of_a_user_that_it_calls() {
        for mvcc in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("function-in-table-text.db");
            let connect = || {
                if mvcc {
                    connect_to_file(&path)
                } else {
                    connect_to_file_without_mvcc(&path)
                }
            };
            let stored = [
                "/* turso_frontend:postgres */ CREATE TABLE __turso_ns2200_a (id int, \
                 v int DEFAULT public.k(), CONSTRAINT a_pos CHECK (public.pos(id)))",
                "/* turso_frontend:postgres */ CREATE TABLE __turso_ns2200_c (id int, \
                 v int CONSTRAINT c_v_check CHECK (public.pos(v)), \
                 CONSTRAINT c_id_check CHECK (public.pos(id) AND public.pos(id)))",
                "/* turso_frontend:postgres */ CREATE TABLE __turso_ns2200_d (id int, \
                 v int DEFAULT public.k(), w int DEFAULT abs(s2.twice(-2)) + s2.twice(1))",
            ];
            {
                let conn = connect();
                conn.execute(
                    "CREATE SCHEMA s2; \
                     CREATE FUNCTION k() RETURNS int LANGUAGE sql AS 'SELECT 7'; \
                     CREATE FUNCTION pos(x int) RETURNS boolean LANGUAGE sql AS 'SELECT x > 0'; \
                     CREATE FUNCTION s2.twice(x int) RETURNS int LANGUAGE sql AS 'SELECT x * 2'; \
                     SET search_path = public, s2; \
                     CREATE TABLE d (id int, v int DEFAULT k(), \
                         w int DEFAULT abs(twice(-2)) + twice(1)); \
                     CREATE TABLE c (id int, v int CHECK (pos(v)), \
                         CHECK (pos(id) AND public.pos(id))); \
                     CREATE TABLE a (id int); \
                     INSERT INTO a VALUES (5); \
                     ALTER TABLE a ADD COLUMN v int DEFAULT k(); \
                     ALTER TABLE a ADD CONSTRAINT a_pos CHECK (pos(id))",
                )
                .unwrap();
                assert_eq!(stored_sql_of_tables(&conn), stored, "mvcc {mvcc}");
            }
            // The search path of the new session does not have s2.
            let conn = connect();
            assert_eq!(stored_sql_of_tables(&conn), stored, "mvcc {mvcc}");
            conn.execute(
                "INSERT INTO d (id) VALUES (1); \
                 INSERT INTO a (id) VALUES (6); \
                 INSERT INTO c VALUES (1, 1)",
            )
            .unwrap();
            let rows = |sql: &str| rows_and_sorts(&conn, sql).0;
            assert_eq!(rows("SELECT id, v, w FROM d"), ["1 7 6"], "mvcc {mvcc}");
            assert_eq!(
                rows("SELECT id, v FROM a ORDER BY id"),
                ["5 7", "6 7"],
                "mvcc {mvcc}"
            );
            for (insert, constraint) in [
                ("INSERT INTO c VALUES (1, -1)", "c_v_check"),
                ("INSERT INTO c VALUES (-1, 1)", "c_id_check"),
                ("INSERT INTO a (id) VALUES (-1)", "a_pos"),
            ] {
                let error = conn.execute(insert).unwrap_err();
                assert_eq!(
                    (error.sqlstate.as_str(), error.constraint_name.as_deref()),
                    ("23514", Some(constraint)),
                    "mvcc {mvcc}: {insert}: {error}"
                );
            }
        }
    }

    /// The stored text can name only one schema per function name, so unqualified calls of one
    /// name that resolve to two schemas are refused.
    #[test]
    fn table_text_that_calls_functions_of_two_schemas_by_one_name_is_refused() {
        let refused = |name: &str| {
            format!(
                "a table definition that calls functions of more than one schema by the \
                 name {name} without a schema is not supported"
            )
        };
        let conn = test_connection();
        conn.execute(
            "CREATE SCHEMA s2; \
             CREATE FUNCTION pos(x int) RETURNS boolean LANGUAGE sql AS 'SELECT x > 0'; \
             CREATE FUNCTION s2.pos(x text) RETURNS boolean LANGUAGE sql AS 'SELECT x > '''''; \
             CREATE FUNCTION abs(x int, y int) RETURNS int LANGUAGE sql AS 'SELECT x + y'; \
             SET search_path = public, s2; \
             CREATE TABLE a (id int, t text)",
        )
        .unwrap();
        for (sql, name) in [
            (
                "CREATE TABLE two (id int CHECK (pos(id)), t text CHECK (pos(t)))",
                "pos",
            ),
            (
                "CREATE TABLE two (id int DEFAULT abs(1, 2), v int CHECK (abs(v) > 0))",
                "abs",
            ),
            (
                "ALTER TABLE a ADD CONSTRAINT a_pos CHECK (pos(id) AND pos(t))",
                "pos",
            ),
            (
                "ALTER TABLE a ADD COLUMN v int DEFAULT abs(1, 2) + abs(-1)",
                "abs",
            ),
        ] {
            let error = conn.execute(sql).unwrap_err();
            assert_eq!(
                (error.sqlstate.as_str(), error.message.as_str()),
                ("0A000", refused(name).as_str()),
                "{sql}"
            );
        }
        assert_eq!(
            stored_sql_of_tables(&conn),
            ["/* turso_frontend:postgres */ CREATE TABLE __turso_ns2200_a (id int, t text)"]
        );

        conn.execute(
            "CREATE TABLE two (id int CHECK (pos(id)), t text CHECK (s2.pos(t))); \
             ALTER TABLE a ADD COLUMN v int DEFAULT abs(1, 2) + pg_catalog.abs(-1)",
        )
        .unwrap();
        assert_eq!(
            stored_sql_of_tables(&conn),
            [
                "/* turso_frontend:postgres */ CREATE TABLE __turso_ns2200_a (id int, t text, \
                 v int DEFAULT public.abs(1, 2) + pg_catalog.abs(-1))",
                "/* turso_frontend:postgres */ CREATE TABLE __turso_ns2200_two (id int \
                 CONSTRAINT two_id_check CHECK (public.pos(id)), \
                 t text CONSTRAINT two_t_check CHECK (s2.pos(t)))",
            ]
        );
    }

    /// A reopen binds a called function's body with no search path, so an unqualified call in the
    /// body would fail. The definition is refused up front.
    #[test]
    fn stored_expression_with_a_body_that_calls_a_function_without_a_schema_is_refused() {
        let conn = test_connection();
        conn.execute(
            "CREATE FUNCTION g(x int) RETURNS int LANGUAGE sql AS 'SELECT x * 3'; \
             CREATE FUNCTION f(x int) RETURNS int LANGUAGE sql AS 'SELECT g(x) + 1'; \
             CREATE FUNCTION f2(x int) RETURNS int LANGUAGE sql AS 'SELECT public.g(x) + 1'; \
             CREATE TABLE a (id int)",
        )
        .unwrap();
        for (sql, place) in [
            ("CREATE TABLE t (id int, b int DEFAULT f(1))", "a DEFAULT"),
            (
                "CREATE TABLE t (id int, b int DEFAULT public.f(1))",
                "a DEFAULT",
            ),
            ("ALTER TABLE a ADD COLUMN b int DEFAULT f(1)", "a DEFAULT"),
            (
                "CREATE TABLE t (id int CHECK (f(id) > 0))",
                "a CHECK constraint",
            ),
        ] {
            let error = conn.execute(sql).unwrap_err();
            assert_eq!(
                (error.sqlstate.as_str(), error.message.as_str()),
                (
                    "0A000",
                    format!("function g is not supported in {place}").as_str()
                ),
                "{sql}"
            );
        }
        conn.execute(
            "CREATE TABLE t (id int CHECK (f2(id) > 0), b int DEFAULT f2(1)); \
             INSERT INTO t (id) VALUES (1)",
        )
        .unwrap();
        assert_eq!(rows_and_sorts(&conn, "SELECT id, b FROM t").0, ["1 4"]);
        assert_eq!(
            stored_sql_of_tables(&conn),
            [
                "/* turso_frontend:postgres */ CREATE TABLE __turso_ns2200_a (id int)",
                "/* turso_frontend:postgres */ CREATE TABLE __turso_ns2200_t (id int \
                 CONSTRAINT t_id_check CHECK (public.f2(id) > 0), b int DEFAULT public.f2(1))",
            ]
        );
    }

    /// DEFAULT and CHECK use the function's current body, as in PostgreSQL. The schema rebinds
    /// its stored expressions after CREATE OR REPLACE FUNCTION.
    #[test]
    fn default_and_check_compute_the_body_of_a_replaced_function() {
        let (io, db) = super::open_database(
            ":memory:",
            None,
            turso_core::OpenFlags::default(),
            turso_core::DatabaseOpts::new(),
        )
        .unwrap();
        drop(io);
        let first = super::PgConnection::connect(&db).unwrap();
        let second = super::PgConnection::connect(&db).unwrap();
        first
            .execute(
                "CREATE FUNCTION h(x int) RETURNS int LANGUAGE sql AS 'SELECT x + 1'; \
                 CREATE FUNCTION lim() RETURNS int LANGUAGE sql AS 'SELECT 10'; \
                 CREATE TABLE t (a int CHECK (a < lim()), b int DEFAULT h(4), \
                     c int DEFAULT public.h(5)); \
                 INSERT INTO t (a) VALUES (1); \
                 ALTER TABLE t ADD COLUMN d int DEFAULT h(6)",
            )
            .unwrap();
        second.execute("INSERT INTO t (a) VALUES (2)").unwrap();
        first
            .execute(
                "CREATE OR REPLACE FUNCTION h(x int) RETURNS int LANGUAGE sql AS 'SELECT x + 100'; \
                 CREATE OR REPLACE FUNCTION lim() RETURNS int LANGUAGE sql AS 'SELECT 100'; \
                 INSERT INTO t (a) VALUES (50)",
            )
            .unwrap();
        second.execute("INSERT INTO t (a) VALUES (51)").unwrap();
        for conn in [&first, &second] {
            let error = conn.execute("INSERT INTO t (a) VALUES (500)").unwrap_err();
            assert_eq!(
                (error.sqlstate.as_str(), error.constraint_name.as_deref()),
                ("23514", Some("t_a_check")),
                "{error}"
            );
        }

        // A change of a function that is rolled back changes nothing.
        first
            .execute(
                "BEGIN; \
                 CREATE OR REPLACE FUNCTION h(x int) RETURNS int LANGUAGE sql AS 'SELECT x + 1000'; \
                 INSERT INTO t (a) VALUES (60); \
                 ROLLBACK; \
                 INSERT INTO t (a) VALUES (61)",
            )
            .unwrap();
        assert_eq!(
            rows_and_sorts(&first, "SELECT a, b, c, d FROM t ORDER BY a").0,
            [
                "1 5 6 7",
                "2 5 6 7",
                "50 104 105 106",
                "51 104 105 106",
                "61 104 105 106"
            ]
        );
    }

    /// A reopen binds the same DEFAULT and would fail. Functions and tables stay unchanged.
    #[test]
    fn function_change_that_a_stored_default_cannot_be_bound_after_is_refused() {
        const REFUSED: &str = "a change after which a stored expression of a table cannot be \
                               bound is not supported: malformed database schema (r) - function \
                               g(integer) does not exist";
        for mvcc in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("function-change-refused.db");
            let connect = || {
                if mvcc {
                    connect_to_file(&path)
                } else {
                    connect_to_file_without_mvcc(&path)
                }
            };
            let old_results = |conn: &PgConnection, id: i64| {
                conn.execute(format!("INSERT INTO r (id) VALUES ({id})"))
                    .unwrap();
                assert_eq!(
                    rows_and_sorts(
                        conn,
                        &format!("SELECT f(1), public.g(1), b, c FROM r WHERE id = {id}")
                    )
                    .0,
                    ["2 3 2 4"],
                    "mvcc {mvcc}, row {id}"
                );
            };
            {
                let conn = connect();
                conn.execute(
                    "CREATE FUNCTION g(x int) RETURNS int LANGUAGE sql AS 'SELECT x * 3'; \
                     CREATE FUNCTION f(x int) RETURNS int LANGUAGE sql AS 'SELECT x + 1'; \
                     CREATE FUNCTION f2(x int) RETURNS int LANGUAGE sql AS 'SELECT public.g(x) + 1'; \
                     CREATE TABLE r (id int, b int DEFAULT f(1), c int DEFAULT f2(1))",
                )
                .unwrap();
                // The new body calls g unqualified, and the schema binds with no search path.
                let error = conn
                    .execute(
                        "CREATE OR REPLACE FUNCTION f(x int) RETURNS int LANGUAGE sql \
                         AS 'SELECT g(x) + 1'",
                    )
                    .unwrap_err();
                assert_eq!(
                    (error.sqlstate.as_str(), error.message.as_str()),
                    ("0A000", REFUSED),
                    "mvcc {mvcc}"
                );
                old_results(&conn, 1);
                // f2's body calls g, and PostgreSQL tracks no dependency for a call in a body.
                let error = conn.execute("DROP FUNCTION g(int)").unwrap_err();
                assert_eq!(error.sqlstate, "0A000", "mvcc {mvcc}: {error}");
                old_results(&conn, 2);
                // The DEFAULT of r calls f itself.
                let error = conn.execute("DROP FUNCTION f(int)").unwrap_err();
                assert_eq!(error.sqlstate, "2BP01", "mvcc {mvcc}: {error}");
                old_results(&conn, 3);
            }
            old_results(&connect(), 4);
        }
    }

    /// `nv`'s body names a sequence unqualified. The session finds it on its search path, a load
    /// does not. Without the refusal, ADD COLUMN stored the DEFAULT and the next open failed.
    #[test]
    fn statement_whose_stored_expression_a_load_cannot_bind_is_refused() {
        const REFUSED: &str = "a change after which a stored expression of a table cannot be \
                               bound is not supported: malformed database schema";
        for mvcc in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("stored-expression-refused.db");
            let connect = || {
                if mvcc {
                    connect_to_file(&path)
                } else {
                    connect_to_file_without_mvcc(&path)
                }
            };
            {
                let conn = connect();
                conn.execute(
                    "CREATE SEQUENCE s; \
                     CREATE FUNCTION nv() RETURNS bigint LANGUAGE sql AS $$ SELECT nextval('s') $$; \
                     CREATE FUNCTION nv2() RETURNS bigint LANGUAGE sql \
                     AS $$ SELECT nextval('public.s') $$; \
                     CREATE TABLE t (v text)",
                )
                .unwrap();
                for (sql, table) in [
                    ("ALTER TABLE t ADD COLUMN id bigint DEFAULT nv()", "t"),
                    (
                        "ALTER TABLE t ADD CONSTRAINT c CHECK (length(v) < nv() + 9)",
                        "t",
                    ),
                    ("CREATE TABLE u (id bigint DEFAULT nv())", "u"),
                    ("CREATE TABLE u (id bigint CHECK (id < nv()))", "u"),
                ] {
                    let error = conn.execute(sql).unwrap_err();
                    assert_eq!(
                        (error.sqlstate.as_str(), error.message.as_str()),
                        (
                            "0A000",
                            format!("{REFUSED} ({table}) - relation \"s\" does not exist").as_str()
                        ),
                        "mvcc {mvcc}: {sql}"
                    );
                    // The session has the tables that it had.
                    conn.execute("INSERT INTO t VALUES ('a')").unwrap();
                    let error = conn.execute("SELECT * FROM u").unwrap_err();
                    assert_eq!(error.sqlstate, "42P01", "mvcc {mvcc}: {sql}: {error}");
                }
                conn.execute(
                    "ALTER TABLE t ADD COLUMN id bigint DEFAULT nv2(); \
                     INSERT INTO t (v) VALUES ('b'); \
                     CREATE FUNCTION other() RETURNS int LANGUAGE sql AS 'SELECT 1'",
                )
                .unwrap();
            }
            let conn = connect();
            conn.execute("INSERT INTO t (v) VALUES ('c')").unwrap();
            // The column's DEFAULT still uses the sequence after the reopen.
            assert_eq!(
                rows_and_sorts(
                    &conn,
                    "SELECT c.id - b.id FROM t b, t c WHERE b.v = 'b' AND c.v = 'c'"
                )
                .0,
                ["1"],
                "mvcc {mvcc}"
            );
        }
    }

    /// PostgreSQL stores the sequence oid of `nextval('q')`, so the stored text has the oid in
    /// place of the name. Values and printed expressions match PostgreSQL 18.
    #[test]
    fn default_and_check_keep_the_sequence_that_the_statement_found() {
        for mvcc in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("sequence-of-default.db");
            let connect = || {
                if mvcc {
                    connect_to_file(&path)
                } else {
                    connect_to_file_without_mvcc(&path)
                }
            };
            {
                let conn = connect();
                conn.execute(
                    "CREATE SCHEMA a; \
                     CREATE SEQUENCE a.q START 100; \
                     CREATE SEQUENCE q2 START 5; \
                     SET search_path TO a, public; \
                     CREATE TABLE public.t (id bigint DEFAULT nextval('q'), \
                     n bigint DEFAULT currval('q') + setval('q2', 7), v text, \
                     CHECK (id <= nextval('q') + 100)); \
                     ALTER TABLE public.t ADD COLUMN w bigint DEFAULT nextval('\"q2\"'); \
                     RESET search_path; \
                     INSERT INTO t (v) VALUES ('a')",
                )
                .unwrap();
                let error = conn.execute("DROP SEQUENCE a.q").unwrap_err();
                assert_eq!(error.sqlstate, "2BP01", "mvcc {mvcc}: {error}");
                // A function change makes the schema rebind its stored expressions.
                conn.execute("CREATE FUNCTION other() RETURNS int LANGUAGE sql AS 'SELECT 1'")
                    .unwrap();
            }
            let conn = connect();
            conn.execute("INSERT INTO t (v) VALUES ('b')").unwrap();
            assert_eq!(
                rows_and_sorts(&conn, "SELECT id, n, v, w FROM t ORDER BY v").0,
                ["100 107 a 8", "102 109 b 8"],
                "mvcc {mvcc}"
            );
            assert_eq!(
                rows_and_sorts(
                    &conn,
                    "SELECT pg_get_expr(adbin, adrelid) FROM pg_attrdef \
                     WHERE adrelid = 't'::regclass ORDER BY adnum"
                )
                .0,
                [
                    "nextval('a.q'::regclass)",
                    "(currval('a.q'::regclass) + setval('q2'::regclass, (7)::bigint))",
                    "nextval('q2'::regclass)",
                ],
                "mvcc {mvcc}"
            );
            assert_eq!(
                rows_and_sorts(
                    &conn,
                    "SELECT pg_get_constraintdef(oid) FROM pg_constraint \
                     WHERE conrelid = 't'::regclass"
                )
                .0,
                ["CHECK ((id <= (nextval('a.q'::regclass) + 100)))"],
                "mvcc {mvcc}"
            );
            let error = conn.execute("DROP SEQUENCE a.q").unwrap_err();
            assert_eq!(error.sqlstate, "2BP01", "mvcc {mvcc}: {error}");

            // PostgreSQL 18 picks a user `nextval(text)` for `nextval('q2')`, so the constant
            // stays text, and the default gives 7. The frontend does not write the sequence
            // oid for a name that a user function also has, and refuses the default.
            conn.execute(
                "CREATE FUNCTION public.nextval(text) RETURNS bigint \
                 LANGUAGE sql AS 'SELECT 7::bigint'",
            )
            .unwrap();
            let error = conn
                .execute("CREATE TABLE public.u (id int, v bigint DEFAULT nextval('q2'))")
                .unwrap_err();
            assert_eq!(error.sqlstate, "0A000", "mvcc {mvcc}: {error}");
        }
    }

    #[test]
    fn default_that_names_a_sequence_needs_usage_on_its_schema() {
        let conn = connect_without_mvcc();
        conn.execute(
            "CREATE SCHEMA su; \
             CREATE SEQUENCE su.s; \
             CREATE ROLE r; \
             GRANT CREATE ON SCHEMA public TO r; \
             CREATE TABLE t0 (a bigint); \
             ALTER TABLE t0 OWNER TO r; \
             SET ROLE r",
        )
        .unwrap();
        for sql in [
            "CREATE TABLE t (a bigint DEFAULT nextval('su.s'))",
            "CREATE TABLE t (a bigint DEFAULT nextval('su.s'::regclass))",
            "ALTER TABLE t0 ADD COLUMN b bigint DEFAULT nextval('su.s')",
        ] {
            let error = conn.execute(sql).unwrap_err();
            assert_eq!(
                (error.sqlstate.as_str(), error.message.as_str()),
                ("42501", "permission denied for schema su"),
                "{sql}"
            );
        }
        conn.execute("RESET ROLE; GRANT USAGE ON SCHEMA su TO r; SET ROLE r")
            .unwrap();
        conn.execute("CREATE TABLE t (a bigint DEFAULT nextval('su.s'))")
            .unwrap();
    }

    /// PostgreSQL creates a serial's sequence before the table, so the statement can name it.
    /// The name finds the new sequence, not another schema's sequence of that name.
    #[test]
    fn expression_that_names_a_sequence_of_its_own_statement_uses_the_new_sequence() {
        let conn = connect_without_mvcc();
        conn.execute(
            "CREATE SCHEMA other; \
             CREATE SEQUENCE other.t_id_seq; \
             CREATE TABLE a (v int); \
             SET search_path TO public, other",
        )
        .unwrap();
        for sql in [
            "CREATE TABLE t (id serial, x bigint DEFAULT nextval('t_id_seq'))",
            "CREATE TABLE t (id serial, x bigint DEFAULT nextval('t_id_seq'::regclass))",
            "CREATE TABLE t (id serial, x bigint DEFAULT nextval('public.t_id_seq'))",
            "CREATE TABLE t (id int GENERATED ALWAYS AS IDENTITY, \
             x bigint CHECK (x <= nextval('t_id_seq')))",
        ] {
            conn.execute(sql).unwrap();
            // The search path shows the new sequence as t_id_seq and the other as other.t_id_seq.
            let uses = rows_and_sorts(
                &conn,
                "SELECT refobjid::regclass::text FROM pg_depend \
                 WHERE classid <> 'pg_class'::regclass AND refobjid IN \
                 ('public.t_id_seq'::regclass, 'other.t_id_seq'::regclass)",
            )
            .0;
            assert!(
                !uses.is_empty() && uses.iter().all(|name| name == "t_id_seq"),
                "{sql}: {uses:?}"
            );
            conn.execute("DROP TABLE t").unwrap();
        }
        // ALTER TABLE cannot add a serial column yet. That is the error, not a missing sequence.
        let error = conn
            .execute("ALTER TABLE a ADD COLUMN id serial CHECK (id <= nextval('a_id_seq'))")
            .unwrap_err();
        assert_eq!(
            (error.sqlstate.as_str(), error.message.as_str()),
            ("0A000", "serial in ALTER TABLE is not supported")
        );
        // PostgreSQL 18 names u's serial sequence u_id_seq1, since u_id_seq exists. x's DEFAULT
        // names the existing one.
        conn.execute(
            "CREATE SEQUENCE u_id_seq; \
             CREATE TABLE u (id serial, x bigint DEFAULT nextval('u_id_seq')); \
             INSERT INTO u DEFAULT VALUES; \
             INSERT INTO u DEFAULT VALUES",
        )
        .unwrap();
        assert_eq!(
            rows_and_sorts(&conn, "SELECT id, x FROM u ORDER BY id").0,
            vec!["1 1", "2 2"]
        );
        assert_eq!(
            rows_and_sorts(
                &conn,
                "SELECT pg_get_expr(adbin, adrelid) FROM pg_attrdef \
                 WHERE adrelid = 'u'::regclass ORDER BY adnum"
            )
            .0,
            vec![
                "nextval('u_id_seq1'::regclass)",
                "nextval('u_id_seq'::regclass)"
            ]
        );
    }

    /// The table text qualifies user functions. PostgreSQL prints the schema only when the
    /// search path does not find the function.
    #[test]
    fn checks_and_defaults_of_a_table_print_as_postgres_prints_them() {
        let conn = test_connection();
        conn.execute(
            "CREATE FUNCTION dep(a int) RETURNS int LANGUAGE sql AS 'SELECT a + 1'; \
             CREATE SCHEMA s; \
             CREATE FUNCTION s.f(a int) RETURNS int LANGUAGE sql AS 'SELECT a'",
        )
        .unwrap();
        for (written, expected) in [
            ("id > 0", "(id > 0)"),
            ("owner LIKE 'a%'", "(owner ~~ 'a%'::text)"),
            ("owner NOT LIKE 'a%'", "(owner !~~ 'a%'::text)"),
            ("v <> 'x'", "((v)::text <> 'x'::text)"),
            ("v != 'x'", "((v)::text <> 'x'::text)"),
            ("id IN (1, 2)", "(id = ANY (ARRAY[1, 2]))"),
            ("price > 0", "(price > (0)::numeric)"),
            ("id > 0 AND id < 10", "((id > 0) AND (id < 10))"),
            ("published", "published"),
            ("id > -2147483648", "(id > '-2147483648'::integer)"),
            (
                "n > -9223372036854775808",
                "(n > '-9223372036854775808'::bigint)",
            ),
            ("- id < n", "((- id) < n)"),
            ("id + 1 >= n * 2", "((id + 1) >= (n * 2))"),
            ("coalesce(id, 0) > 0", "(COALESCE(id, 0) > 0)"),
            (
                "owner < 'a' COLLATE \"C\"",
                "(owner < ('a'::text COLLATE \"C\"))",
            ),
            (
                "v COLLATE \"C\" <> 'x'",
                "(((v)::text COLLATE \"C\") <> 'x'::text)",
            ),
            (
                "owner COLLATE \"default\" <> 'd'",
                "((owner COLLATE \"default\") <> 'd'::text)",
            ),
            ("dep(id) > 0", "(dep(id) > 0)"),
            ("public.dep(id) > 0", "(dep(id) > 0)"),
            ("s.f(id) > 0", "(s.f(id) > 0)"),
        ] {
            conn.execute(format!(
                "CREATE TABLE t (id int, owner text, published bool, n bigint, \
                 v varchar(10), price numeric, CHECK ({written}))"
            ))
            .unwrap();
            assert_eq!(
                rows_and_sorts(
                    &conn,
                    "SELECT pg_get_constraintdef(oid) FROM pg_constraint \
                     WHERE conrelid = 't'::regclass"
                )
                .0,
                [format!("CHECK ({expected})")],
                "{written}"
            );
            conn.execute("DROP TABLE t").unwrap();
        }
        conn.execute(
            "CREATE TABLE t (a int DEFAULT dep(1), b int DEFAULT 1 + 2, c int DEFAULT s.f(1), \
             d int DEFAULT dep(NULL))",
        )
        .unwrap();
        assert_eq!(
            rows_and_sorts(
                &conn,
                "SELECT pg_get_expr(adbin, adrelid) FROM pg_attrdef ORDER BY adnum"
            )
            .0,
            ["dep(1)", "(1 + 2)", "s.f(1)", "dep(NULL::integer)"]
        );
    }

    /// A domain CHECK reads no column, so pg_get_expr prints it with relation 0 too.
    #[test]
    fn constraints_of_a_domain_print_as_postgres_prints_them() {
        let conn = test_connection();
        conn.execute(
            "CREATE DOMAIN zdom AS int NOT NULL CHECK (VALUE > 0) CHECK (VALUE < length('abc'))",
        )
        .unwrap();
        assert_eq!(
            rows_and_sorts(
                &conn,
                "SELECT pg_get_constraintdef(oid), coalesce(pg_get_expr(conbin, 0), '-') \
                 FROM pg_constraint WHERE contypid = 'zdom'::regtype ORDER BY oid"
            )
            .0,
            [
                "NOT NULL -",
                "CHECK ((VALUE > 0)) (VALUE > 0)",
                "CHECK ((VALUE < length('abc'::text))) (VALUE < length('abc'::text))"
            ]
        );
    }

    /// The bound DEFAULT inlines an SQL function's body. The analyzed form keeps the call,
    /// because PostgreSQL prints `dep(1)`, not `(1 + 1)`.
    #[test]
    fn analysis_keeps_the_call_that_the_bind_of_a_statement_inlines() {
        use turso_core::ast;
        let conn = test_connection();
        conn.execute(
            "CREATE FUNCTION dep(a int) RETURNS int LANGUAGE sql AS 'SELECT a + 1'; \
             CREATE TABLE t (id int, v int DEFAULT dep(1)); \
             INSERT INTO t (id) VALUES (1)",
        )
        .unwrap();
        assert_eq!(rows_and_sorts(&conn, "SELECT v FROM t").0, ["2"]);
        let schema = conn.inner().current_schema();
        let public = schema.namespace_named("public").unwrap();
        let table = schema.get_table(public, "t").unwrap();
        let column = &table.columns()[1];
        let calls = |expr: &ast::Expr| {
            let mut calls = vec![];
            turso_core::walk_expr(expr, &mut |e: &ast::Expr| {
                let ast::Expr::Typed(typed) = e else {
                    return Ok(turso_core::WalkControl::Continue);
                };
                match &**typed {
                    ast::Typed::Func { .. } => calls.push("call"),
                    ast::Typed::InlinableCall { call, body: _ } => {
                        let is_call = matches!(call, ast::Expr::Typed(call)
                            if matches!(**call, ast::Typed::Func { .. }));
                        assert!(is_call, "the node keeps the call of the function");
                        calls.push("call with its body");
                    }
                    _ => {}
                }
                Ok(turso_core::WalkControl::Continue)
            })
            .unwrap();
            calls
        };
        // The bound form that INSERT runs has no call: the body is inlined.
        assert_eq!(calls(column.bound_default().unwrap()), [] as [&str; 0]);
        let analyzed = conn
            .inner()
            .analyze_stored_expression(
                &schema,
                public,
                turso_core::AnalyzedExpression::Default(column),
                column.default.as_deref().unwrap(),
            )
            .unwrap();
        assert_eq!(calls(&analyzed), ["call with its body"]);
    }

    /// Stored expressions that call user functions bind at open, after the functions load.
    /// With MVCC (the frontend's default), the open replays them from the log.
    #[test]
    fn stored_expressions_with_a_function_of_a_user_are_bound_at_an_open() {
        for mvcc in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("function-in-stored-expression.db");
            let connect = || {
                if mvcc {
                    connect_to_file(&path)
                } else {
                    connect_to_file_without_mvcc(&path)
                }
            };
            {
                let conn = connect();
                conn.execute(
                    "CREATE FUNCTION k() RETURNS int LANGUAGE sql AS 'SELECT 7'; \
                     CREATE FUNCTION pos(x int) RETURNS boolean LANGUAGE sql AS 'SELECT x > 0'; \
                     CREATE TABLE t (id int, v int DEFAULT public.k(), \
                         CONSTRAINT t_id CHECK (public.pos(id))); \
                     INSERT INTO t (id) VALUES (1); \
                     ALTER TABLE t ADD COLUMN w int DEFAULT public.k() + 1; \
                     ALTER TABLE t ADD CONSTRAINT t_v CHECK (public.pos(v))",
                )
                .unwrap();
            }
            {
                let conn = connect();
                conn.execute("INSERT INTO t (id) VALUES (2)").unwrap();
                assert_eq!(
                    rows_and_sorts(&conn, "SELECT id, v, w FROM t ORDER BY id").0,
                    ["1 7 8", "2 7 8"],
                    "mvcc={mvcc}"
                );
                for (insert, constraint) in [
                    ("INSERT INTO t (id) VALUES (0)", "t_id"),
                    ("INSERT INTO t (id, v) VALUES (3, -1)", "t_v"),
                ] {
                    assert_eq!(
                        conn.execute(insert).unwrap_err().to_string(),
                        format!(
                            "new row for relation \"t\" violates check constraint \"{constraint}\""
                        ),
                        "mvcc={mvcc}"
                    );
                }
                // The next open reads `k` from the previous session and `m` from this one.
                conn.execute(
                    "CREATE FUNCTION m() RETURNS int LANGUAGE sql AS 'SELECT 3'; \
                     CREATE TABLE u (id int, v int DEFAULT public.k() * public.m())",
                )
                .unwrap();
            }
            let conn = connect();
            conn.execute("INSERT INTO u (id) VALUES (1)").unwrap();
            assert_eq!(
                rows_and_sorts(&conn, "SELECT id, v FROM u").0,
                ["1 21"],
                "mvcc={mvcc}"
            );
        }
    }

    /// The stored text qualifies a user type, also in a column that ALTER TABLE adds.
    #[test]
    fn alter_table_keeps_the_schema_of_a_type_of_a_user_in_the_stored_text() {
        for mvcc in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("alter-with-type-of-a-user.db");
            let connect = || {
                if mvcc {
                    connect_to_file(&path)
                } else {
                    connect_to_file_without_mvcc(&path)
                }
            };
            {
                let conn = connect();
                conn.execute(
                    "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy'); \
                     CREATE TABLE t (id int, m mood, note text); \
                     INSERT INTO t VALUES (1, 'ok', 'n'); \
                     ALTER TABLE t RENAME COLUMN m TO feeling; \
                     ALTER TABLE t RENAME TO u; \
                     ALTER TABLE u ADD COLUMN later mood DEFAULT 'happy'; \
                     ALTER TABLE u DROP COLUMN note; \
                     INSERT INTO u (id, feeling) VALUES (2, 'sad')",
                )
                .unwrap();
                assert_eq!(
                    stored_table_sql(&conn, "u"),
                    "/* turso_frontend:postgres */ CREATE TABLE __turso_ns2200_u (id int, \
                     feeling public.mood, later public.mood DEFAULT 'happy')",
                    "mvcc={mvcc}"
                );
            }
            let conn = connect();
            assert_eq!(
                rows_and_sorts(
                    &conn,
                    "SELECT id, feeling::text, later::text FROM u WHERE feeling < later ORDER BY id"
                )
                .0,
                ["1 ok happy", "2 sad happy"],
                "mvcc={mvcc}"
            );
        }
    }

    /// The stored `sql` of each table in schema public, ordered by name.
    fn stored_sql_of_tables(conn: &PgConnection) -> Vec<String> {
        let prefix = turso_core::namespace::mangle_name(turso_core::NamespaceId::new(2200), "");
        let mut stmt = conn
            .inner
            .conn
            .prepare_internal(
                "SELECT name, sql FROM sqlite_schema WHERE type = 'table' ORDER BY name",
            )
            .unwrap();
        stmt.run_collect_rows()
            .unwrap()
            .iter()
            .filter(|row| row[0].to_string().starts_with(&prefix))
            .map(|row| row[1].to_string())
            .collect()
    }

    /// The stored `sql` of table `name` in schema public.
    fn stored_table_sql(conn: &PgConnection, name: &str) -> String {
        let mut stmt = conn
            .inner
            .conn
            .prepare_internal(format!(
                "SELECT sql FROM sqlite_schema WHERE type = 'table' AND name = '{}'",
                turso_core::namespace::mangle_name(turso_core::NamespaceId::new(2200), name)
            ))
            .unwrap();
        match stmt.run_collect_rows().unwrap().as_slice() {
            [row] => row[0].to_string(),
            rows => panic!("{name} has {} rows in the schema table", rows.len()),
        }
    }

    /// A new session on the file `path`, which the frontend's open creates or opens.
    fn connect_to_file(path: &std::path::Path) -> PgConnection {
        let (_io, db) = super::open_database(
            path.to_str().unwrap(),
            None,
            OpenFlags::default(),
            crate::tursopg_database_opts(),
        )
        .unwrap();
        PgConnection::connect(&db).unwrap()
    }

    /// As [`connect_to_file`], but without MVCC.
    fn connect_to_file_without_mvcc(path: &std::path::Path) -> PgConnection {
        let path = path.to_str().unwrap();
        let io = Database::io_for_path(path).unwrap();
        let file = io.open_file(path, OpenFlags::default(), true).unwrap();
        let options = OpenOptions::new(Arc::new(PostgresDialect))
            .storage(Arc::new(turso_core::storage::database::DatabaseFile::new(
                file,
            )))
            .db_opts(crate::tursopg_database_opts());
        let mut state = crate::OpenDatabaseState::default();
        let db = loop {
            match crate::open_database_async(
                &mut state,
                io.clone(),
                path,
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

    /// The rows of `sql` (values joined by spaces, NULL as `NULL`) and the number of sorts.
    fn rows_and_sorts(conn: &PgConnection, sql: &str) -> (Vec<String>, u64) {
        let mut stmt = conn.query(sql).unwrap().unwrap();
        let rows = stmt.run_collect_rows().unwrap();
        let rows = rows
            .iter()
            .map(|row| {
                row.iter()
                    .map(|value| match value {
                        turso_core::Value::Null => "NULL".to_string(),
                        value => value.to_string(),
                    })
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .collect();
        (
            rows,
            stmt.stmt_status(turso_core::StatementStatusCounter::Sort),
        )
    }

    #[test]
    fn create_materialized_view_is_refused_before_the_usage_on_the_schemas_of_its_query() {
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
            // FIXME(pg-matview): PostgreSQL analyzes the query first and fails with 42501. Our
            // parser refuses the statement before it binds.
            assert_eq!(
                error.to_string(),
                "CREATE MATERIALIZED VIEW is not supported",
                "{query}"
            );
        }
    }

    /// PostgreSQL 18.7 gives these errors.
    #[test]
    fn the_typer_sees_the_schemas_of_the_transaction_until_a_rollback() {
        let conn = test_connection();
        let sqlstate = |sql: &str| conn.execute(sql).unwrap_err().sqlstate;
        conn.execute("BEGIN").unwrap();
        conn.execute("CREATE SCHEMA s").unwrap();
        // function s.lower(integer) does not exist
        assert_eq!(sqlstate("SELECT s.lower(1)"), "42883");
        conn.execute("ROLLBACK").unwrap();
        // schema "s" does not exist
        assert_eq!(sqlstate("SELECT s.lower(1)"), "3F000");
        conn.execute("CREATE SCHEMA s").unwrap();
        assert_eq!(sqlstate("SELECT s.lower(1)"), "42883");
        conn.execute("BEGIN").unwrap();
        conn.execute("DROP SCHEMA s").unwrap();
        assert_eq!(sqlstate("SELECT s.lower(1)"), "3F000");
        conn.execute("ROLLBACK").unwrap();
        assert_eq!(sqlstate("SELECT s.lower(1)"), "42883");
    }

    #[test]
    fn the_typer_sees_the_types_of_the_transaction_until_a_rollback() {
        let conn = test_connection();
        let sqlstate = |sql: &str| conn.execute(sql).unwrap_err().sqlstate;
        conn.execute("BEGIN").unwrap();
        conn.execute("CREATE TYPE mood AS ENUM ('sad', 'ok')")
            .unwrap();
        conn.execute("SELECT NULL::mood, NULL::mood[]").unwrap();
        conn.execute("ROLLBACK").unwrap();
        // type "mood" does not exist
        assert_eq!(sqlstate("SELECT NULL::mood"), "42704");
        assert_eq!(sqlstate("DROP TYPE mood"), "42704");
        conn.execute("CREATE TYPE mood AS ENUM ('sad', 'ok')")
            .unwrap();
        conn.execute("SELECT NULL::mood").unwrap();
        conn.execute("BEGIN").unwrap();
        conn.execute("DROP TYPE mood").unwrap();
        assert_eq!(sqlstate("SELECT NULL::mood"), "42704");
        conn.execute("ROLLBACK").unwrap();
        conn.execute("SELECT NULL::mood").unwrap();
        // type "mood" already exists
        assert_eq!(sqlstate("CREATE TYPE mood AS ENUM ()"), "42710");
    }

    /// The stored text qualifies an enum type from the search path, so a reopen finds it.
    #[test]
    fn a_column_of_an_enum_type_survives_a_reopen() {
        let io: Arc<dyn turso_core::IO> = Arc::new(MemoryIO::new());
        let path = "enum-column-survives-a-reopen.db";
        let open = || {
            open_database_with_io(
                io.clone(),
                path,
                OpenFlags::default(),
                turso_core::DatabaseOpts::new(),
            )
            .unwrap()
        };
        let rows = |conn: &PgConnection, sql: &str| {
            conn.query(sql)
                .unwrap()
                .unwrap()
                .run_collect_rows()
                .unwrap()
                .into_iter()
                .map(|row| {
                    row.iter()
                        .map(|value| value.to_string())
                        .collect::<Vec<_>>()
                        .join(" ")
                })
                .collect::<Vec<_>>()
        };
        let query = "SELECT id, m::text FROM t WHERE m = 'ok' OR m > 'ok' ORDER BY id";
        let expected = ["1 ok", "2 happy"];
        let db = open();
        let conn = PgConnection::connect(&db).unwrap();
        conn.execute(
            "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy'); \
             CREATE TABLE t (id int, m mood DEFAULT 'sad'::mood); \
             INSERT INTO t VALUES (1, 'ok'), (2, 'happy'); \
             INSERT INTO t (id) VALUES (3)",
        )
        .unwrap();
        assert_eq!(rows(&conn, query), expected);
        conn.close().unwrap();
        drop(conn);
        drop(db);

        let db = open();
        let conn = PgConnection::connect(&db).unwrap();
        assert_eq!(rows(&conn, query), expected);
        assert_eq!(rows(&conn, "SELECT m::text FROM t WHERE id = 3"), ["sad"]);
        assert_eq!(
            rows(
                &conn,
                "SELECT atttypid FROM pg_attribute \
                 WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 't') \
                 AND attname = 'm'"
            ),
            rows(&conn, "SELECT oid FROM pg_type WHERE typname = 'mood'")
        );
    }

    #[test]
    fn the_stored_text_of_a_table_names_the_schema_of_each_type_of_a_user() {
        let conn = test_connection();
        conn.execute(
            "CREATE SCHEMA s2; \
             CREATE TYPE mood AS ENUM ('ok'); \
             CREATE TYPE \"Mood\" AS ENUM ('ok'); \
             CREATE TYPE s2.other AS ENUM ('ok'); \
             SET search_path = public, s2; \
             CREATE TABLE t (a mood, b mood[], c \"Mood\", d other, \
                 e mood DEFAULT 'ok'::mood, f int4, g text)",
        )
        .unwrap();
        let mut stmt = conn
            .inner()
            .prepare_internal("SELECT sql FROM sqlite_schema WHERE type = 'table'")
            .unwrap();
        let rows: Vec<String> = stmt
            .run_collect_rows()
            .unwrap()
            .into_iter()
            .map(|row| row[0].to_string())
            .filter(|sql| sql.contains("mood"))
            .collect();
        let [stored] = rows.as_slice() else {
            panic!("one table names mood: {rows:?}");
        };
        let stored = crate::catalog::decode_stored_pg_schema_sql(stored)
            .expect("the text of a table of a user has the marker");
        let columns = |sql: &str| {
            let parsed = turso_pg_parser::parse(sql).unwrap();
            let stmt = turso_pg_parser::translator::PostgreSQLTranslator::new()
                .translate(&parsed)
                .unwrap();
            let turso_core::ast::Stmt::CreateTable {
                body: turso_core::ast::CreateTableBody::ColumnsAndConstraints { columns, .. },
                ..
            } = stmt
            else {
                panic!("{sql} is CREATE TABLE");
            };
            columns
        };
        assert_eq!(
            columns(stored),
            columns(
                "CREATE TABLE t (a public.mood, b public.mood[], c public.\"Mood\", \
                 d s2.other, e public.mood DEFAULT 'ok'::public.mood, f int4, g text)"
            ),
            "{stored}"
        );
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
    fn drop_schema_cascade_sees_a_new_object_that_uses_a_function_of_the_schema() {
        for (create, insert) in [
            (
                "CREATE TABLE u (a int DEFAULT s.f())",
                "INSERT INTO u DEFAULT VALUES",
            ),
            (
                "CREATE TABLE s.u (a int DEFAULT s.f())",
                "INSERT INTO s.u DEFAULT VALUES",
            ),
            (
                "CREATE INDEX i ON t ((a + s.f()))",
                "INSERT INTO t VALUES (1)",
            ),
        ] {
            let (conn, error) = run_next_to(
                &[
                    "CREATE SCHEMA s",
                    "CREATE FUNCTION s.f() RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT 1'",
                    "CREATE TABLE t (a int)",
                ],
                "DROP SCHEMA s CASCADE",
                &[create],
            );

            assert_eq!(error.as_deref(), Some("0A000"), "{create}");
            conn.execute(insert).unwrap();
            conn.execute("SELECT s.f()").unwrap();
        }
    }

    #[test]
    fn drop_schema_sees_a_new_object_of_the_schema() {
        for (create, read) in [
            ("CREATE TABLE s.t (a int)", "SELECT a FROM s.t"),
            ("CREATE SEQUENCE s.q", "SELECT nextval('s.q')"),
            ("CREATE TYPE s.m AS ENUM ('x')", "SELECT 'x'::s.m"),
            ("CREATE DOMAIN s.d AS int", "SELECT 1::s.d"),
            (
                "CREATE EXTENSION pgcrypto SCHEMA s",
                "SELECT s.gen_random_uuid()",
            ),
        ] {
            for (drop, sqlstate) in [
                ("DROP SCHEMA s", "2BP01"),
                ("DROP SCHEMA s CASCADE", "0A000"),
            ] {
                let (conn, error) = run_next_to(&["CREATE SCHEMA s"], drop, &[create]);

                assert_eq!(error.as_deref(), Some(sqlstate), "{drop} next to {create}");
                conn.execute(read).unwrap();
            }
        }
    }

    #[test]
    fn drop_schema_sees_a_new_function_of_the_schema() {
        let (conn, error) = run_next_to(
            &["CREATE SCHEMA s"],
            "DROP SCHEMA s",
            &["CREATE FUNCTION s.f() RETURNS int LANGUAGE sql AS 'SELECT 1'"],
        );

        assert_eq!(error.as_deref(), Some("2BP01"));
        conn.execute("SELECT s.f()").unwrap();
    }

    #[test]
    fn create_domain_sees_that_an_object_of_its_expressions_is_gone() {
        for (create, domain, drop, sqlstate) in [
            (
                "CREATE SEQUENCE s",
                "CREATE DOMAIN d AS int DEFAULT nextval('s')",
                "DROP SEQUENCE s",
                "42P01",
            ),
            (
                "CREATE TABLE t (a int)",
                "CREATE DOMAIN d AS oid CHECK (VALUE <> 't'::regclass)",
                "DROP TABLE t",
                "42P01",
            ),
            (
                "CREATE TYPE mood AS ENUM ('ok')",
                "CREATE DOMAIN d AS oid DEFAULT 'mood'::regtype",
                "DROP TYPE mood",
                "42704",
            ),
            (
                "CREATE TYPE mood AS ENUM ('ok')",
                "CREATE DOMAIN d AS text CHECK (VALUE::mood = 'ok')",
                "DROP TYPE mood",
                "42704",
            ),
        ] {
            let (conn, error) = run_next_to(&[create], domain, &[drop]);

            assert_eq!(error.as_deref(), Some(sqlstate), "{domain}");
            conn.execute(create).unwrap();
            conn.execute(domain).unwrap();
        }
    }

    #[test]
    fn create_domain_uses_the_sequence_that_replaced_the_old_one() {
        let (conn, error) = run_next_to(
            &["CREATE SEQUENCE s"],
            "CREATE DOMAIN d AS int DEFAULT nextval('s')",
            &["DROP SEQUENCE s", "CREATE SEQUENCE s START 7"],
        );

        assert_eq!(error, None);
        conn.execute("CREATE TABLE t (a int, b d)").unwrap();
        conn.execute("INSERT INTO t (a) VALUES (1)").unwrap();
        let rows = conn
            .prepare("SELECT b FROM t")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(rows, [[Value::from_i64(7)]]);
    }

    #[test]
    fn create_type_sees_that_the_role_lost_a_privilege() {
        for create in ["CREATE TYPE mood AS ENUM ('ok')", "CREATE DOMAIN d AS int"] {
            let (_, error) = run_next_to(
                &[
                    "CREATE ROLE alice",
                    "GRANT CREATE ON SCHEMA public TO alice",
                    "SET ROLE alice",
                ],
                create,
                &["REVOKE CREATE ON SCHEMA public FROM alice"],
            );

            assert_eq!(error.as_deref(), Some("42501"), "{create}");
        }
    }

    /// Runs `sql` on a connection that ran `before`. Another connection runs `meanwhile` after the
    /// frontend made the list of the commands of `sql`, and before the first of them runs. Returns
    /// the first connection, and the SQLSTATE of the error of `sql`.
    fn run_next_to(
        before: &[&str],
        sql: &str,
        meanwhile: &[&str],
    ) -> (PgConnection, Option<String>) {
        let (_, db) =
            crate::open_database(":memory:", None, OpenFlags::default(), DatabaseOpts::new())
                .unwrap();
        let conn = PgConnection::connect(&db).unwrap();
        for sql in before {
            conn.execute(*sql).unwrap();
        }
        let parse_result = turso_pg_parser::parse(sql).unwrap();
        let mut execution = DeferredExecution::new(
            &conn.inner,
            DeferredOperation::Frontend(frontend_stmt(sql, &parse_result).unwrap().unwrap()),
            CommandTag::of(&parse_result),
        );
        execution.start().unwrap();
        let other = PgConnection::connect(&db).unwrap();
        for sql in meanwhile {
            other.execute(*sql).unwrap();
        }
        let mut stmt =
            crate::Statement::with_deferred(noop_statement(conn.inner()).unwrap(), execution);
        let result = stmt.run_ignore_rows();
        (conn, result.err().map(|error| error.sqlstate.to_string()))
    }

    #[test]
    fn a_database_with_tables_in_no_schema_is_refused() {
        let db = Database::open(
            Arc::new(MemoryIO::new()),
            ":memory:",
            OpenOptions::new(Arc::new(PostgresDialect)),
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

    /// EXPLAIN does not run the statement, so PostgreSQL allows it.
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
