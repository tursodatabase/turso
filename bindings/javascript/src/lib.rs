//! JavaScript bindings for the Turso library.
//!
//! These bindings provide a thin layer that exposes Turso's Rust API to JavaScript,
//! maintaining close alignment with the underlying implementation while offering
//! the following core database operations:
//!
//! - Opening and closing database connections
//! - Preparing SQL statements
//! - Binding parameters to prepared statements
//! - Iterating through query results
//! - Managing the I/O event loop

#[cfg(feature = "browser")]
pub mod browser;

use napi::bindgen_prelude::*;
use napi::{Env, Task};
use napi_derive::napi;
use std::sync::{Mutex, OnceLock, Weak};
use std::{
    cell::{Cell, RefCell},
    num::NonZeroUsize,
    sync::Arc,
};
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::fmt::format::FmtSpan;
use turso_core::{ConnectOpts, SessionRole};
use turso_sqlite::SqliteDialect;

/// Shared ownership of a `turso_core::Statement` that can be explicitly finalized.
///
/// Both `Statement`/`BatchExecutor` and `DatabaseInner` hold an `Arc` to this
/// handle. When `Database::close()` is called it sets every live handle to
/// `None`, which drops the `turso_core::Statement` and — crucially — releases the
/// `Arc<Connection>` held inside `Program`, breaking the reference chain that
/// would otherwise keep the `turso_core::Database` alive in the
/// `DATABASE_MANAGER` registry.
type StatementHandle = Arc<RefCell<Option<turso_core::Statement>>>;

/// Step result constants
const STEP_ROW: u32 = 1;
const STEP_DONE: u32 = 2;
const STEP_IO: u32 = 3;
const STEP_SLEEP: u32 = 4;

/// The presentation mode for rows.
#[derive(Debug, Clone)]
enum PresentationMode {
    Expanded,
    Raw,
    Pluck,
}

/// A database connection.
#[napi]
#[derive(Clone)]
pub struct Database {
    inner: Option<Arc<DatabaseInner>>,
}

/// database inner is Send to the worker for initial connection
/// that's why we use OnceLock here - in order to make DatabaseInner Send and Sync
pub struct DatabaseInner {
    path: String,
    opts: Option<DatabaseOpts>,
    io: Arc<dyn turso_core::IO>,
    connect: OnceLock<DatabaseConnect>,
    default_safe_integers: Mutex<bool>,
    /// Weak refs to every shared statement handle created by this database.
    /// `close()` upgrades each live handle and sets it to `None`, which
    /// finalizes the statement and releases its `Arc<Connection>`.
    /// `prepare()` drops the handles of collected statements whenever the
    /// vector is full, then keeps room for as many new handles as there are
    /// live ones, so it scans the vector once per that many prepares.
    stmts: Mutex<Vec<Weak<RefCell<Option<turso_core::Statement>>>>>,
}

pub struct DatabaseConnect {
    // hold db reference in order to keep it alive
    // _db can be None if DB is controlled externally (for example, by sync-engine)
    _db: Option<Arc<turso_core::Database>>,
    conn: Arc<turso_core::Connection>,
}

pub(crate) fn is_memory(path: &str) -> bool {
    path == ":memory:"
}

static TRACING_INIT: OnceLock<()> = OnceLock::new();
pub(crate) fn init_tracing(level_filter: &Option<String>) {
    let Some(level_filter) = level_filter else {
        return;
    };
    let level_filter = match level_filter.as_ref() {
        "error" => LevelFilter::ERROR,
        "warn" => LevelFilter::WARN,
        "info" => LevelFilter::INFO,
        "debug" => LevelFilter::DEBUG,
        "trace" => LevelFilter::TRACE,
        _ => return,
    };
    TRACING_INIT.get_or_init(|| {
        tracing_subscriber::fmt()
            .with_ansi(false)
            .with_thread_ids(true)
            .with_span_events(FmtSpan::ACTIVE)
            .with_max_level(level_filter)
            .init();
    });
}

// for now we make DbTask unsound as turso_core::Database and turso_core::Connection are not fully thread-safe
unsafe impl Send for DbTask {}

pub enum DbTask {
    Connect { db: Arc<DatabaseInner> },
}

impl Task for DbTask {
    type Output = std::result::Result<(), napi::Error<String>>;
    type JsValue = ();

    fn compute(&mut self) -> Result<Self::Output> {
        match self {
            DbTask::Connect { db } => Ok(connect_sync(db)),
        }
    }

    fn resolve(&mut self, env: Env, output: Self::Output) -> Result<Self::JsValue> {
        output.map_err(|e| task_error(&env, e))
    }
}

/// napi lets a task fail only with a napi `Status` as its code, so a task
/// whose error has a SQLite result code name returns that error from
/// `compute` and turns it into a JS error here.
fn task_error(env: &Env, e: napi::Error<String>) -> napi::Error {
    let js_error = env
        .create_error(Error::from_reason(&e.reason))
        .and_then(|mut js_error| {
            js_error.set_named_property("code", e.status.as_str())?;
            Ok(js_error.to_unknown())
        });
    match js_error {
        Ok(js_error) => js_error.into(),
        Err(err) => err,
    }
}

/// Supported encryption ciphers for local database encryption.
#[napi]
#[derive(Clone, Copy)]
pub enum EncryptionCipher {
    Aes128Gcm,
    Aes256Gcm,
    Aegis256,
    Aegis256x2,
    Aegis128l,
    Aegis128x2,
    Aegis128x4,
    Aegis256x4,
}

impl EncryptionCipher {
    fn as_str(&self) -> &'static str {
        match self {
            EncryptionCipher::Aes128Gcm => "aes128gcm",
            EncryptionCipher::Aes256Gcm => "aes256gcm",
            EncryptionCipher::Aegis256 => "aegis256",
            EncryptionCipher::Aegis256x2 => "aegis256x2",
            EncryptionCipher::Aegis256x4 => "aegis256x4",
            EncryptionCipher::Aegis128l => "aegis128l",
            EncryptionCipher::Aegis128x2 => "aegis128x2",
            EncryptionCipher::Aegis128x4 => "aegis128x4",
        }
    }
}

/// Encryption configuration for local database encryption.
#[napi(object)]
#[derive(Clone)]
pub struct EncryptionOpts {
    /// The cipher to use for encryption
    pub cipher: EncryptionCipher,
    /// The hex-encoded encryption key
    pub hexkey: String,
}

/// Most of the options are aligned with better-sqlite API
/// (see <https://github.com/WiseLibs/better-sqlite3/blob/master/docs/api.md#new-databasepath-options>)
#[napi(object)]
#[derive(Clone)]
pub struct DatabaseOpts {
    pub readonly: Option<bool>,
    pub timeout: Option<u32>,
    pub default_query_timeout: Option<u32>,
    pub file_must_exist: Option<bool>,
    pub tracing: Option<String>,
    /// Experimental features to enable
    pub experimental: Option<Vec<String>>,
    /// Optional encryption configuration for local database encryption
    pub encryption: Option<EncryptionOpts>,
}

#[napi(object)]
#[derive(Clone)]
pub struct QueryOptions {
    pub query_timeout: Option<u32>,
}

#[napi(object)]
pub struct TableColumn {
    pub name: String,
    #[napi(ts_type = "string | null")]
    pub r#type: Option<String>,
    #[napi(ts_type = "string | null")]
    pub column: Option<String>,
    #[napi(ts_type = "string | null")]
    pub table: Option<String>,
    #[napi(ts_type = "string | null")]
    pub database: Option<String>,
}

/// Step one statement. Returns the step constant plus the requested sleep in
/// milliseconds, which is nonzero only for `STEP_SLEEP`.
fn step_sync(stmt: &StatementHandle) -> napi::Result<(u32, u32), String> {
    let mut guard = stmt.borrow_mut();
    let core_stmt = guard
        .as_mut()
        .ok_or_else(|| with_string_code(create_generic_error("statement has been finalized")))?;
    match core_stmt.step_with_structured_errors() {
        Ok(turso_core::StepResult::Row) => Ok((STEP_ROW, 0)),
        Ok(turso_core::StepResult::IO) => Ok((STEP_IO, 0)),
        Ok(turso_core::StepResult::Yield) => Ok((STEP_SLEEP, 1)),
        Ok(turso_core::StepResult::Sleep { duration }) => {
            // Round sub-millisecond delays up to 1ms: a 0ms setTimeout would
            // make the JS step loop spin without letting the backoff expire.
            let sleep_ms = duration.as_millis().clamp(1, u32::MAX as u128) as u32;
            Ok((STEP_SLEEP, sleep_ms))
        }
        Ok(turso_core::StepResult::Done) => Ok((STEP_DONE, 0)),
        Ok(turso_core::StepResult::Interrupt) => Err(Error::new(
            "SQLITE_INTERRUPT".to_string(),
            "statement was interrupted",
        )),
        Ok(turso_core::StepResult::Busy) => {
            Err(Error::new("SQLITE_BUSY".to_string(), "database is locked"))
        }
        Err(e) => Err(to_sqlite_error(e)),
    }
}

/// Converts an engine error the way better-sqlite3 reports SQLite errors: the
/// message is the engine's message and `code` is the name of the extended
/// SQLite result code.
fn to_sqlite_error(e: turso_core::LimboError) -> napi::Error<String> {
    Error::new(
        sqlite_result_code_name(e.sqlite_extended_result_code()).to_string(),
        e.to_string(),
    )
}

fn sqlite_result_code_name(code: i32) -> &'static str {
    match code {
        275 => "SQLITE_CONSTRAINT_CHECK",
        787 => "SQLITE_CONSTRAINT_FOREIGNKEY",
        1299 => "SQLITE_CONSTRAINT_NOTNULL",
        1555 => "SQLITE_CONSTRAINT_PRIMARYKEY",
        1811 => "SQLITE_CONSTRAINT_TRIGGER",
        2067 => "SQLITE_CONSTRAINT_UNIQUE",
        3091 => "SQLITE_CONSTRAINT_DATATYPE",
        // An extended code without a name here is reported by its primary code.
        code if code > 0xff => sqlite_result_code_name(code & 0xff),
        1 => "SQLITE_ERROR",
        2 => "SQLITE_INTERNAL",
        3 => "SQLITE_PERM",
        4 => "SQLITE_ABORT",
        5 => "SQLITE_BUSY",
        6 => "SQLITE_LOCKED",
        7 => "SQLITE_NOMEM",
        8 => "SQLITE_READONLY",
        9 => "SQLITE_INTERRUPT",
        10 => "SQLITE_IOERR",
        11 => "SQLITE_CORRUPT",
        12 => "SQLITE_NOTFOUND",
        13 => "SQLITE_FULL",
        14 => "SQLITE_CANTOPEN",
        15 => "SQLITE_PROTOCOL",
        16 => "SQLITE_EMPTY",
        17 => "SQLITE_SCHEMA",
        18 => "SQLITE_TOOBIG",
        19 => "SQLITE_CONSTRAINT",
        20 => "SQLITE_MISMATCH",
        21 => "SQLITE_MISUSE",
        22 => "SQLITE_NOLFS",
        23 => "SQLITE_AUTH",
        24 => "SQLITE_FORMAT",
        25 => "SQLITE_RANGE",
        26 => "SQLITE_NOTADB",
        27 => "SQLITE_NOTICE",
        28 => "SQLITE_WARNING",
        _ => unreachable!("{code} is not a SQLite result code"),
    }
}

/// Lets a function that returns engine errors with a SQLite result code name
/// also return the binding's own errors, which keep their napi status as code.
fn with_string_code(e: napi::Error) -> napi::Error<String> {
    Error::new(e.status.as_ref().to_string(), &e.reason)
}

fn to_generic_error<E: std::error::Error>(message: &str, e: E) -> napi::Error {
    Error::new(Status::GenericFailure, format!("{message}: {e}"))
}

fn to_error<E: std::error::Error>(status: napi::Status, message: &str, e: E) -> napi::Error {
    Error::new(status, format!("{message}: {e}"))
}

fn create_generic_error(message: &str) -> napi::Error {
    Error::new(Status::GenericFailure, message)
}

fn create_error(status: napi::Status, message: &str) -> napi::Error {
    Error::new(status, message)
}

fn query_timeout_duration(timeout_ms: u32) -> Option<std::time::Duration> {
    if timeout_ms > 0 {
        Some(std::time::Duration::from_millis(timeout_ms as u64))
    } else {
        None
    }
}

fn query_timeout_override_from_query_options(
    query_options: Option<QueryOptions>,
) -> Option<Option<std::time::Duration>> {
    query_options
        .and_then(|o| o.query_timeout)
        .map(query_timeout_duration)
}

/// Apply the JS-facing experimental feature list (e.g. `["views", "vacuum"]`)
/// to [`turso_core::DatabaseOpts`]. The feature-name tokens match the SDK/CLI
/// names; unknown names are ignored and `"strict"` is a no-op (strict tables
/// are always enabled). This lives in the binding layer (and is shared with the
/// sync binding) rather than in `turso_core`, because the string feature-name
/// representation is a binding concern, not an engine one.
pub fn apply_experimental_features(
    mut opts: turso_core::DatabaseOpts,
    experimental: &[String],
) -> turso_core::DatabaseOpts {
    for feature in experimental {
        opts = match feature.as_str() {
            "views" => opts.with_views(true),
            // always enabled, kept for backwards compatibility
            "strict" | "generated_columns" => opts,
            "custom_types" => opts.with_custom_types(true),
            "encryption" | "sync_encryption" => opts.with_encryption(true),
            "index_method" => opts.with_index_method(true),
            "autovacuum" => opts.with_autovacuum(true),
            "vacuum" => opts.with_vacuum(true),
            "attach" => opts.with_attach(true),
            "multiprocess_wal" => opts.with_multiprocess_wal(true),
            "without_rowid" => opts.with_without_rowid(true),
            _ => opts,
        };
    }
    opts
}

fn connect_sync(db: &DatabaseInner) -> napi::Result<(), String> {
    if db.connect.get().is_some() {
        return Ok(());
    }

    let mut flags = turso_core::OpenFlags::Create;
    let mut busy_timeout = None;
    let mut query_timeout = None;
    let mut core_opts = turso_core::DatabaseOpts::new();
    let mut encryption_opts = None;
    if let Some(opts) = &db.opts {
        if opts.readonly == Some(true) {
            flags.set(turso_core::OpenFlags::ReadOnly, true);
            flags.set(turso_core::OpenFlags::Create, false);
        }
        if opts.file_must_exist == Some(true) {
            flags.set(turso_core::OpenFlags::Create, false);
        }
        if let Some(timeout) = opts.timeout {
            busy_timeout = Some(std::time::Duration::from_millis(timeout as u64));
        }
        if let Some(timeout) = opts.default_query_timeout {
            query_timeout = query_timeout_duration(timeout);
        }
        if let Some(experimental) = &opts.experimental {
            core_opts = apply_experimental_features(core_opts, experimental);
        }
        if let Some(encryption) = &opts.encryption {
            encryption_opts = Some(turso_core::EncryptionOpts {
                cipher: encryption.cipher.as_str().to_string(),
                hexkey: encryption.hexkey.clone(),
            });
            // Ensure encryption is enabled if encryption opts are provided
            core_opts = core_opts.with_encryption(true);
        }
    }
    let io = &db.io;
    // Parse encryption key if encryption options are provided
    let encryption_key = if let Some(opts) = &db.opts {
        if let Some(encryption) = &opts.encryption {
            Some(
                turso_core::EncryptionKey::from_hex_string(&encryption.hexkey)
                    .map_err(|e| with_string_code(to_generic_error("invalid encryption key", e)))?,
            )
        } else {
            None
        }
    } else {
        None
    };

    let db_core = turso_core::Database::open_file_with_flags(
        io.clone(),
        &db.path,
        flags,
        core_opts,
        encryption_opts,
        Arc::new(SqliteDialect),
    )
    .map_err(to_sqlite_error)?;

    // Pass the encryption key at connect time to set up the encryption context
    // before the pager reads page 1. This is required for encrypted databases.
    let conn = db_core
        .connect(ConnectOpts::new(SessionRole::Superuser).with_encryption_key(encryption_key))
        .map_err(to_sqlite_error)?;

    if let Some(busy_timeout) = busy_timeout {
        conn.set_busy_timeout(busy_timeout);
    }
    if let Some(query_timeout) = query_timeout {
        conn.set_query_timeout(query_timeout);
    }

    let connect = DatabaseConnect {
        _db: Some(db_core),
        conn,
    };
    // there can be races between concurrent connect - so let's ignore error in case of
    let _ = db.connect.set(connect);
    Ok(())
}

#[napi]
impl Database {
    /// Creates a new database instance.
    ///
    /// # Arguments
    /// * `path` - The path to the database file.
    #[napi(constructor)]
    pub fn new(path: String, opts: Option<DatabaseOpts>) -> napi::Result<Self> {
        let io: Arc<dyn turso_core::IO> = if is_memory(&path) {
            Arc::new(turso_core::MemoryIO::new())
        } else {
            #[cfg(not(feature = "browser"))]
            {
                Arc::new(
                    turso_core::PlatformIO::new()
                        .map_err(|e| to_generic_error("failed to create IO", e))?,
                )
            }
            #[cfg(feature = "browser")]
            {
                browser::opfs()
            }
        };
        Self::new_with_io(path, io, opts)
    }

    pub fn new_with_io(
        path: String,
        io: Arc<dyn turso_core::IO>,
        opts: Option<DatabaseOpts>,
    ) -> napi::Result<Self> {
        if let Some(opts) = &opts {
            init_tracing(&opts.tracing);
        }
        Ok(Self {
            #[allow(clippy::arc_with_non_send_sync)]
            inner: Some(Arc::new(DatabaseInner {
                path,
                opts,
                io,
                connect: OnceLock::new(),
                default_safe_integers: Mutex::new(false),
                stmts: Mutex::new(Vec::new()),
            })),
        })
    }

    pub fn set_connected(&self, conn: Arc<turso_core::Connection>) -> napi::Result<()> {
        let inner = self.inner()?;
        inner
            .connect
            .set(DatabaseConnect { _db: None, conn })
            .map_err(|_| create_generic_error("database was already connected"))?;

        Ok(())
    }

    fn inner(&self) -> napi::Result<&Arc<DatabaseInner>> {
        let Some(inner) = &self.inner else {
            return Err(create_generic_error("database must be connected"));
        };
        Ok(inner)
    }

    /// Connect the database synchronously
    /// This method is idempotent and can be called multiple times safely until the database will be closed
    #[napi]
    pub fn connect_sync(&self) -> napi::Result<(), String> {
        connect_sync(self.inner().map_err(with_string_code)?)
    }

    /// Connect the database asynchronously
    /// This method is idempotent and can be called multiple times safely until the database will be closed
    #[napi(ts_return_type = "Promise<void>")]
    pub fn connect_async(&self) -> napi::Result<AsyncTask<DbTask>> {
        Ok(AsyncTask::new(DbTask::Connect {
            db: self.inner()?.clone(),
        }))
    }

    fn conn(&self) -> Result<Arc<turso_core::Connection>> {
        let Some(DatabaseConnect { conn, .. }) = self.inner()?.connect.get() else {
            return Err(create_generic_error("database must be connected"));
        };
        Ok(conn.clone())
    }

    /// Returns whether the database is in readonly-only mode.
    #[napi(getter)]
    pub fn readonly(&self) -> napi::Result<bool> {
        Ok(self.conn()?.is_readonly(0))
    }

    /// Returns whether the database is in memory-only mode.
    #[napi(getter)]
    pub fn memory(&self) -> napi::Result<bool> {
        Ok(is_memory(&self.inner()?.path))
    }

    /// Returns whether the database is in memory-only mode.
    #[napi(getter)]
    pub fn path(&self) -> napi::Result<String> {
        Ok(self.inner()?.path.clone())
    }

    /// Returns whether the database connection is open.
    #[napi(getter)]
    pub fn open(&self) -> napi::Result<bool> {
        if self.inner.is_none() {
            return Ok(false);
        }
        Ok(self.inner()?.connect.get().is_some())
    }

    /// Prepares a statement for execution.
    ///
    /// # Arguments
    ///
    /// * `sql` - The SQL statement to prepare.
    ///
    /// # Returns
    ///
    /// A promise resolving to a `Statement` instance.
    #[napi(ts_return_type = "Promise<Statement>")]
    pub fn prepare(&self, sql: String) -> napi::Result<Statement, String> {
        let inner = self.inner().map_err(with_string_code)?;
        let stmt = self
            .conn()
            .map_err(with_string_code)?
            .prepare(&sql)
            .map_err(to_sqlite_error)?;
        #[allow(clippy::arc_with_non_send_sync)]
        let stmt: StatementHandle = Arc::new(RefCell::new(Some(stmt)));
        {
            let mut stmts = inner.stmts.lock().unwrap();
            if stmts.len() == stmts.capacity() {
                stmts.retain(|handle| handle.strong_count() > 0);
                let live = stmts.len();
                stmts.reserve(live);
            }
            stmts.push(Arc::downgrade(&stmt));
        }
        Ok(Statement {
            stmt,
            column_names: RefCell::default(),
            reprepare_count: Cell::default(),
            mode: RefCell::new(PresentationMode::Expanded),
            safe_integers: Cell::new(*inner.default_safe_integers.lock().unwrap()),
        })
    }

    #[napi]
    pub fn executor(
        &self,
        sql: String,
        query_options: Option<QueryOptions>,
    ) -> napi::Result<BatchExecutor> {
        Ok(BatchExecutor {
            conn: Some(self.conn()?),
            sql,
            position: 0,
            stmt: None,
            query_timeout_override: query_timeout_override_from_query_options(query_options),
        })
    }

    /// Returns the rowid of the last row inserted.
    ///
    /// # Returns
    ///
    /// The rowid of the last row inserted.
    #[napi]
    pub fn last_insert_rowid(&self) -> napi::Result<i64> {
        Ok(self.conn()?.last_insert_rowid())
    }

    /// Returns the number of changes made by the last statement.
    ///
    /// # Returns
    ///
    /// The number of changes made by the last statement.
    #[napi]
    pub fn changes(&self) -> napi::Result<i64> {
        Ok(self.conn()?.changes())
    }

    /// Returns the total number of changes made by all statements.
    ///
    /// # Returns
    ///
    /// The total number of changes made by all statements.
    #[napi]
    pub fn total_changes(&self) -> napi::Result<i64> {
        Ok(self.conn()?.total_changes())
    }

    /// Returns whether the connection is currently inside a transaction.
    ///
    /// This is the inverse of `sqlite3_get_autocommit()`: a connection in
    /// autocommit mode is not in a transaction. It reflects the connection's
    /// real state, including transactions opened with a raw `BEGIN`.
    ///
    /// # Returns
    ///
    /// `true` if a transaction is open, `false` if in autocommit mode.
    #[napi]
    pub fn in_transaction(&self) -> napi::Result<bool> {
        Ok(!self.conn()?.get_auto_commit())
    }

    /// Closes the database connection.
    ///
    /// # Returns
    ///
    /// `Ok(())` if the database is closed successfully.
    #[napi]
    pub fn close(&mut self) -> napi::Result<()> {
        if let Some(inner) = self.inner.take() {
            // Finalize all outstanding statements.  Each turso_core::Statement
            // holds Program { connection: Arc<Connection> } which in turn holds
            // Arc<Database>.  If we don't clear them, the Weak in
            // DATABASE_MANAGER can still be upgraded after the file is renamed,
            // causing a stale Database to be returned on the next open().
            let mut stmts = inner.stmts.lock().unwrap();
            for weak in stmts.drain(..) {
                if let Some(stmt) = weak.upgrade() {
                    *stmt.borrow_mut() = None;
                }
            }
        }
        Ok(())
    }

    /// Sets the default safe integers mode for all statements from this database.
    ///
    /// # Arguments
    ///
    /// * `toggle` - Whether to use safe integers by default.
    #[napi(js_name = "defaultSafeIntegers")]
    pub fn default_safe_integers(&self, toggle: Option<bool>) -> napi::Result<()> {
        *self.inner()?.default_safe_integers.lock().unwrap() = toggle.unwrap_or(true);
        Ok(())
    }

    /// Runs the I/O loop synchronously.
    #[napi]
    pub fn io_loop_sync(&self) -> napi::Result<(), String> {
        let io = &self.inner().map_err(with_string_code)?.io;
        io.step().map_err(to_sqlite_error)?;
        Ok(())
    }

    /// Runs the I/O loop asynchronously, returning a Promise.
    #[napi(ts_return_type = "Promise<void>")]
    pub fn io_loop_async(&self) -> napi::Result<AsyncTask<IoLoopTask>> {
        let io = self.inner()?.io.clone();
        Ok(AsyncTask::new(IoLoopTask { io }))
    }

    /// Classify SQL statement. Returns "read", "write", "begin", "commit", or "rollback".
    #[napi(js_name = "classifySql")]
    pub fn classify_sql(&self, sql: String) -> napi::Result<String> {
        use turso_core::ast::Stmt;
        use turso_parser::parser::Parser;
        let mut parser = Parser::new(sql.as_bytes());
        match parser.next_cmd() {
            Ok(Some(cmd)) => {
                if cmd.is_explain() {
                    return Ok("read".to_string());
                }
                let category = match cmd.stmt() {
                    Stmt::Select(..)
                    | Stmt::Pragma { .. }
                    | Stmt::Attach { .. }
                    | Stmt::Detach { .. } => "read",
                    Stmt::Begin { .. } | Stmt::Savepoint { .. } => "begin",
                    Stmt::Commit { .. } | Stmt::Release { .. } => "commit",
                    Stmt::Rollback { .. } => "rollback",
                    _ => "write",
                };
                Ok(category.to_string())
            }
            Ok(None) => Ok("read".to_string()),
            Err(e) => Err(napi::Error::from_reason(format!("classify failed: {e}"))),
        }
    }
}

#[napi]
pub struct BatchExecutor {
    conn: Option<Arc<turso_core::Connection>>,
    sql: String,
    position: usize,
    stmt: Option<StatementHandle>,
    query_timeout_override: Option<Option<std::time::Duration>>,
}

#[napi]
impl BatchExecutor {
    /// Step the current statement. Returns `[step, sleepMs]`; `sleepMs` is the
    /// delay to wait before stepping again and is nonzero only for `STEP_SLEEP`.
    #[napi]
    pub fn step_sync(&mut self) -> Result<(u32, u32), String> {
        loop {
            if self.stmt.is_none() && self.position >= self.sql.len() {
                return Ok((STEP_DONE, 0));
            }
            if self.stmt.is_none() {
                let conn = self.conn.as_ref().unwrap();
                match conn.consume_stmt(&self.sql[self.position..]) {
                    #[allow(clippy::arc_with_non_send_sync)]
                    Ok(Some((stmt, offset))) => {
                        self.position += offset;
                        let stmt: StatementHandle = Arc::new(RefCell::new(Some(stmt)));
                        stmt.borrow_mut()
                            .as_mut()
                            .unwrap()
                            .set_query_timeout_override(self.query_timeout_override);
                        self.stmt = Some(stmt);
                    }
                    Ok(None) => return Ok((STEP_DONE, 0)),
                    Err(err) => return Err(to_sqlite_error(err)),
                }
            }
            let stmt = self.stmt.as_ref().unwrap();
            match step_sync(stmt) {
                Ok((STEP_DONE, _)) => {
                    let _ = self.stmt.take();
                    continue;
                }
                result => return result,
            }
        }
    }

    #[napi]
    pub fn reset(&mut self) {
        let _ = self.conn.take();
        let _ = self.stmt.take();
    }
}

/// A prepared statement.
#[napi]
pub struct Statement {
    stmt: StatementHandle,
    column_names: RefCell<Vec<std::ffi::CString>>,
    /// The [`turso_core::Statement::reprepare_count`] that `column_names` was read at,
    /// or `None` before the first read.
    reprepare_count: Cell<Option<u64>>,
    mode: RefCell<PresentationMode>,
    safe_integers: Cell<bool>,
}

#[napi]
impl Statement {
    fn statement_handle(&self) -> napi::Result<&StatementHandle> {
        if self.stmt.borrow().is_none() {
            return Err(create_generic_error("statement has been finalized"));
        }
        Ok(&self.stmt)
    }
    #[napi]
    pub fn reset(&self) -> Result<(), String> {
        let mut guard = self
            .statement_handle()
            .map_err(with_string_code)?
            .borrow_mut();
        guard
            .as_mut()
            .ok_or_else(|| with_string_code(create_generic_error("statement has been finalized")))?
            .reset()
            .map_err(to_sqlite_error)?;
        Ok(())
    }

    #[napi(js_name = "setQueryTimeout")]
    pub fn set_query_timeout(&self, query_options: Option<QueryOptions>) -> Result<()> {
        let timeout_override = query_timeout_override_from_query_options(query_options);
        let mut guard = self.statement_handle()?.borrow_mut();
        guard
            .as_mut()
            .ok_or_else(|| create_generic_error("statement has been finalized"))?
            .set_query_timeout_override(timeout_override);
        Ok(())
    }

    /// Returns the number of parameters in the statement.
    #[napi]
    pub fn parameter_count(&self) -> Result<u32> {
        let guard = self.statement_handle()?.borrow();
        let stmt = guard
            .as_ref()
            .ok_or_else(|| create_generic_error("statement has been finalized"))?;
        Ok(stmt.parameters_count() as u32)
    }

    /// Returns the name of a parameter at a specific 1-based index.
    ///
    /// # Arguments
    ///
    /// * `index` - The 1-based parameter index.
    #[napi]
    pub fn parameter_name(&self, index: u32) -> Result<Option<String>> {
        let non_zero_idx = NonZeroUsize::new(index as usize).ok_or_else(|| {
            create_error(Status::InvalidArg, "parameter index must be greater than 0")
        })?;

        let guard = self.statement_handle()?.borrow();
        let stmt = guard
            .as_ref()
            .ok_or_else(|| create_generic_error("statement has been finalized"))?;
        Ok(stmt.parameters().name(non_zero_idx))
    }

    /// Binds a parameter at a specific 1-based index with explicit type.
    ///
    /// # Arguments
    ///
    /// * `index` - The 1-based parameter index.
    /// * `value_type` - The type constant (0=null, 1=int, 2=float, 3=text, 4=blob).
    /// * `value` - The value to bind.
    #[napi]
    pub fn bind_at(&self, env: &Env, index: u32, value: Unknown) -> Result<()> {
        let non_zero_idx = NonZeroUsize::new(index as usize).ok_or_else(|| {
            create_error(Status::InvalidArg, "parameter index must be greater than 0")
        })?;
        let value_type = value.get_type()?;
        let turso_value = match value_type {
            ValueType::Null | ValueType::Undefined => turso_core::Value::Null,
            ValueType::Number => {
                let n: f64 = unsafe { value.cast()? };
                // `i64::MAX as f64` is 2^63, one past the largest i64, so the upper bound is exclusive.
                if n.fract() == 0.0 && n >= i64::MIN as f64 && n < i64::MAX as f64 {
                    turso_core::Value::from_i64(n as i64)
                } else {
                    turso_core::Value::from_f64(n)
                }
            }
            ValueType::BigInt => {
                let bigint_str = value.coerce_to_string()?.into_utf8()?.as_str()?.to_owned();
                let bigint_value = bigint_str
                    .parse::<i64>()
                    .map_err(|e| to_error(Status::NumberExpected, "failed to parse BigInt", e))?;
                turso_core::Value::from_i64(bigint_value)
            }
            ValueType::String => {
                let s = value.coerce_to_string()?.into_utf8()?;
                turso_core::Value::Text(s.as_str()?.to_owned().into())
            }
            ValueType::Boolean => {
                let b: bool = unsafe { value.cast()? };
                turso_core::Value::from_i64(if b { 1 } else { 0 })
            }
            ValueType::Object => {
                let obj = value.coerce_to_object()?;

                if obj.is_buffer()? || obj.is_typedarray()? || obj.is_dataview()? {
                    turso_core::Value::Blob(array_buffer_view_bytes(env, value)?)
                } else {
                    return throw_unbindable_value(env);
                }
            }
            _ => return throw_unbindable_value(env),
        };

        self.statement_handle()?
            .borrow_mut()
            .as_mut()
            .ok_or_else(|| create_generic_error("statement has been finalized"))?
            .bind_at(non_zero_idx, turso_value)
            .map_err(|err| create_generic_error(&err.to_string()))?;
        Ok(())
    }

    /// Step the statement (executed on the main thread). Returns `[step, sleepMs]`
    /// where `step` is 1 = Row available, 2 = Done, 3 = I/O needed, 4 = Sleep
    /// requested, and `sleepMs` is the delay to wait before stepping again
    /// (nonzero only for `STEP_SLEEP`).
    #[napi]
    pub fn step_sync(&self) -> Result<(u32, u32), String> {
        step_sync(self.statement_handle().map_err(with_string_code)?)
    }

    /// Get the current row data according to the presentation mode
    #[napi]
    pub fn row<'env>(&self, env: &'env Env) -> Result<Unknown<'env>> {
        let guard = self.statement_handle()?.borrow();
        let stmt = guard
            .as_ref()
            .ok_or_else(|| create_generic_error("statement has been finalized"))?;
        let row_data = stmt
            .row()
            .ok_or_else(|| create_generic_error("no row data available"))?;

        let mode = self.mode.borrow();
        let safe_integers = self.safe_integers.get();
        let row_value = match *mode {
            PresentationMode::Raw => {
                let mut raw_array = env.create_array(row_data.len() as u32)?;
                for (idx, value) in row_data.get_values().enumerate() {
                    let js_value = to_js_value(env, value, safe_integers)?;
                    raw_array.set(idx as u32, js_value)?;
                }
                raw_array.coerce_to_object()?.to_unknown()
            }
            PresentationMode::Pluck => {
                let (_, value) = row_data.get_values().enumerate().next().ok_or_else(|| {
                    create_generic_error("pluck mode requires at least one column in the result")
                })?;
                to_js_value(env, value, safe_integers)?
            }
            PresentationMode::Expanded => {
                // A step prepares the statement again after a schema change, and that can
                // change the result columns.
                let reprepare_count = Some(stmt.reprepare_count());
                if self.reprepare_count.replace(reprepare_count) != reprepare_count {
                    *self.column_names.borrow_mut() = (0..stmt.num_columns())
                        .map(|i| {
                            std::ffi::CString::new(stmt.get_column_name(i).to_string()).unwrap()
                        })
                        .collect();
                }
                let column_names = self.column_names.borrow();
                let row = Object::new(env)?;
                let raw_row = row.raw();
                let raw_env = env.raw();
                for idx in 0..row_data.len() {
                    let value = row_data.get_value(idx);
                    let column_name = &column_names[idx];
                    let js_value = to_js_value(env, value, safe_integers)?;
                    check_status!(unsafe {
                        napi::sys::napi_set_named_property(
                            raw_env,
                            raw_row,
                            column_name.as_ptr(),
                            js_value.raw(),
                        )
                    })?;
                }
                row.to_unknown()
            }
        };

        Ok(row_value)
    }

    /// Sets the presentation mode to raw.
    #[napi]
    pub fn raw(&mut self, raw: Option<bool>) {
        self.mode = RefCell::new(match raw {
            Some(false) => PresentationMode::Expanded,
            _ => PresentationMode::Raw,
        });
    }

    /// Sets the presentation mode to pluck.
    #[napi]
    pub fn pluck(&mut self, pluck: Option<bool>) {
        self.mode = RefCell::new(match pluck {
            Some(false) => PresentationMode::Expanded,
            _ => PresentationMode::Pluck,
        });
    }

    /// Sets safe integers mode for this statement.
    ///
    /// # Arguments
    ///
    /// * `toggle` - Whether to use safe integers.
    #[napi(js_name = "safeIntegers")]
    pub fn safe_integers(&self, toggle: Option<bool>) {
        self.safe_integers.set(toggle.unwrap_or(true));
    }

    /// Get column information for the statement
    #[napi(ts_return_type = "Promise<TableColumn[]>")]
    pub fn columns<'env>(&self, env: &'env Env) -> Result<Array<'env>> {
        let guard = self.statement_handle()?.borrow();
        let stmt = guard
            .as_ref()
            .ok_or_else(|| create_generic_error("statement has been finalized"))?;
        let column_count = stmt.num_columns();
        let mut js_array = env.create_array(column_count as u32)?;

        for i in 0..column_count {
            let mut js_obj = Object::new(env)?;
            let origin = stmt.get_column_origin(i);
            js_obj.set("name", stmt.get_column_name(i).as_ref())?;
            js_obj.set("column", origin.as_ref().map(|o| o.column.as_str()))?;
            js_obj.set("table", origin.as_ref().map(|o| o.table.as_str()))?;
            js_obj.set("database", origin.as_ref().map(|o| o.database.as_str()))?;
            js_obj.set(
                "type",
                origin.as_ref().and_then(|o| o.declared_type.as_deref()),
            )?;
            js_array.set(i as u32, js_obj)?;
        }

        Ok(js_array)
    }

    /// Finalizes the statement.
    #[napi]
    pub fn finalize(&mut self) -> Result<()> {
        *self.stmt.borrow_mut() = None;
        Ok(())
    }
}

fn throw_unbindable_value(env: &Env) -> Result<()> {
    env.throw_type_error(
        "SQLite3 can only bind numbers, strings, bigints, buffers, and null",
        None,
    )?;
    Err(Error::from_status(Status::PendingException))
}

/// Copies the bytes a typed array, Buffer or DataView covers.
///
/// The view's buffer, byte offset and byte length are read with the built-in
/// getters of `%TypedArray%.prototype` or `DataView.prototype`. The N-API layer
/// of the WASM build (emnapi) reads them as ordinary properties and checks the
/// view type with `instanceof`, so passing the view to it directly gives wrong
/// bytes for a view with overridden properties and fails for a view from
/// another realm (an iframe or a `vm` context) or with a changed prototype.
fn array_buffer_view_bytes(env: &Env, view: Unknown) -> Result<Vec<u8>> {
    let global = env.get_global()?;
    let reflect_get: Function<FnArgs<(Object, Unknown, Unknown)>, Unknown> = global
        .get_named_property::<Object>("Reflect")?
        .get_named_property("get")?;
    let uint8_array: Function<FnArgs<(Unknown, Unknown, f64)>> =
        global.get_named_property("Uint8Array")?;
    let typed_array_prototype: Object = uint8_array
        .get_named_property::<Object>("prototype")?
        .get_prototype_unchecked()?;
    // The `Symbol.toStringTag` getter of `%TypedArray%.prototype` returns
    // undefined for anything that is not a typed array.
    let to_string_tag = global
        .get_named_property::<Function>("Symbol")?
        .get_named_property::<Unknown>("toStringTag")?;
    let tag = reflect_get.call((typed_array_prototype, to_string_tag, view).into())?;
    let is_data_view = tag.get_type()? == ValueType::Undefined;
    let prototype = if is_data_view {
        global
            .get_named_property::<Function>("DataView")?
            .get_named_property("prototype")?
    } else {
        typed_array_prototype
    };
    let get = |name: &str| -> Result<Unknown> {
        let name = env.create_string(name)?.to_unknown();
        reflect_get.call((prototype, name, view).into())
    };
    // When the buffer is detached or was resized to end before the view does,
    // the typed array getter returns 0 and the DataView getter throws. The view
    // then covers no bytes, and a Uint8Array cannot be created over it.
    let byte_length = match get("byteLength") {
        Ok(byte_length) => f64::from_unknown(byte_length)?,
        Err(_) if is_data_view => 0.0,
        Err(err) => return Err(err),
    };
    if byte_length == 0.0 {
        return Ok(Vec::new());
    }
    let bytes = uint8_array
        .new_instance((get("buffer")?, get("byteOffset")?, byte_length).into())?
        .coerce_to_object()?;
    // Reading the elements one at a time avoids `napi_get_buffer_info`, which in
    // emnapi copies the whole underlying ArrayBuffer into WASM memory and keeps
    // that copy, sized at first use, until the ArrayBuffer is garbage collected.
    (0..byte_length as u32)
        .map(|i| Ok(bytes.get_element::<u32>(i)? as u8))
        .collect()
}

/// Async task for running the I/O loop.
pub struct IoLoopTask {
    // this field is public because it is also set in the sync package
    pub io: Arc<dyn turso_core::IO>,
}

impl Task for IoLoopTask {
    type Output = std::result::Result<(), napi::Error<String>>;
    type JsValue = ();

    fn compute(&mut self) -> napi::Result<Self::Output> {
        Ok(self.io.step().map_err(to_sqlite_error))
    }

    fn resolve(&mut self, env: Env, output: Self::Output) -> napi::Result<Self::JsValue> {
        output.map_err(|e| task_error(&env, e))
    }
}

/// Convert a Turso value to a JavaScript value.
fn to_js_value<'a>(
    env: &'a napi::Env,
    value: &turso_core::Value,
    safe_integers: bool,
) -> napi::Result<Unknown<'a>> {
    match value {
        turso_core::Value::Null => ToNapiValue::into_unknown(Null, env),
        turso_core::Value::Numeric(turso_core::Numeric::Integer(i)) => {
            if safe_integers {
                let bigint = BigInt::from(*i);
                ToNapiValue::into_unknown(bigint, env)
            } else {
                ToNapiValue::into_unknown(*i as f64, env)
            }
        }
        turso_core::Value::Numeric(turso_core::Numeric::Float(f)) => {
            ToNapiValue::into_unknown(f64::from(*f), env)
        }
        turso_core::Value::Text(s) => ToNapiValue::into_unknown(s.as_str(), env),
        turso_core::Value::Blob(b) => {
            #[cfg(not(feature = "browser"))]
            {
                let buffer = Buffer::from(b.as_slice());
                ToNapiValue::into_unknown(buffer, env)
            }
            // emnapi do not support Buffer
            #[cfg(feature = "browser")]
            {
                let buffer = Uint8Array::from(b.as_slice());
                ToNapiValue::into_unknown(buffer, env)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{apply_experimental_features, Database};

    #[test]
    fn prepare_does_not_keep_handles_of_dropped_statements() {
        let mut db = Database::new(":memory:".to_string(), None).unwrap();
        db.connect_sync().unwrap();

        let live = db.prepare("SELECT 1".to_string()).unwrap();
        for _ in 0..10_000 {
            drop(db.prepare("SELECT 1".to_string()).unwrap());
        }
        assert!(db.inner().unwrap().stmts.lock().unwrap().len() < 100);

        db.close().unwrap();
        assert!(live.stmt.borrow().is_none());
    }

    #[test]
    fn apply_experimental_features_maps_feature_list() {
        // No features -> defaults.
        assert_eq!(
            apply_experimental_features(turso_core::DatabaseOpts::new(), &[]),
            turso_core::DatabaseOpts::new()
        );

        let features: Vec<String> = [
            "views",
            "index_method",
            "custom_types",
            "autovacuum",
            "vacuum",
            "encryption",
            "attach",
            "multiprocess_wal",
            "without_rowid",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let opts = apply_experimental_features(turso_core::DatabaseOpts::new(), &features);
        assert!(opts.enable_views);
        assert!(opts.enable_index_method);
        assert!(opts.enable_custom_types);
        assert!(opts.enable_autovacuum);
        assert!(opts.enable_vacuum);
        assert!(opts.enable_encryption);
        assert!(opts.enable_attach);
        assert!(opts.enable_multiprocess_wal);
        assert!(opts.enable_without_rowid);

        // `strict`, `generated_columns` and unknown names are no-ops.
        assert_eq!(
            apply_experimental_features(
                turso_core::DatabaseOpts::new(),
                &[
                    "strict".to_string(),
                    "generated_columns".to_string(),
                    "unknown".to_string()
                ]
            ),
            turso_core::DatabaseOpts::new()
        );
    }
}
