//! The stress server: the one place that has the database open.
//!
//! A test command talks to the server through a session. The server gives each
//! session one database connection, runs the statements of the session on that
//! connection, and rolls back the open transaction when the session ends.
//!
//! The server keeps the connection of a session that ends. A later session
//! can continue with it, as a client of a connection pool does. Thus the
//! state that one test command leaves in a connection is part of the test of
//! the next command: the page cache, and what a statement that failed left
//! behind.
//!
//! This file has no IPC. `tcp.rs` puts a TCP listener in front of the server,
//! and the local mode calls the server directly.

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use turso::{Builder, Connection, Database, Value};
use turso_core::clear_database_registry;
use turso_core::storage::sqlite3_ondisk::Version;
use turso_stress_server::sync::atomic::{AtomicU64, Ordering};
use turso_stress_server::sync::{Arc, AsyncRwLock, Mutex};

use crate::checks;
use crate::faults::FaultLibrary;
use crate::protocol::{
    Check, ErrorKind, FaultKind, Request, Response, Schema, Setup, SqlError, SqliteCheck,
    StatementOutcome, TxMode, Workload,
};
use crate::sql_logging::{result_text, shortened, SqlLogger};

/// The session name in the SQL log of the statements that the server runs for
/// itself.
const SERVER_LABEL: &str = "server";

/// The session name in the SQL log of the statements that the server runs on
/// the copy of the database that SQLite examines.
const COPY_LABEL: &str = "copy";

/// The server keeps at most this number of rows of a statement. It reads the
/// other rows and discards them.
const MAX_FETCHED_ROWS: usize = 1000;

/// The number of times that the setup tries a statement that fails with a
/// busy error.
const SETUP_BUSY_TRIES: usize = 10;

/// The server writes at most this number of characters of the rows of a
/// statement to the SQL log.
const MAX_LOGGED_ROW_CHARS: usize = 200;

/// The name of the IO backend that makes each call to the system through the
/// C library. A workload without a backend name uses this backend too.
const SYSCALL_BACKEND: &str = "syscall";

/// The start of the text of `LimboError::CheckpointFailed` for an IO error.
const CHECKPOINT_IO_ERROR: &str = "Checkpoint failed: I/O error (";

/// The start of the error for a table that the schema does not have. The
/// name of the table follows. No statement of the workload drops a table.
/// Thus this error for a table that the setup made shows that the engine
/// lost the table, for example in a recovery. A trigger of a reference
/// database can name a table that the database never had, and that table
/// is not a table of the setup.
const NO_SUCH_TABLE: &str = "no such table: ";

/// The server keeps at most this number of connections of sessions that
/// ended. Each connection has its own page cache, so the limit also limits
/// the memory of the server.
const MAX_KEPT_CONNECTIONS: usize = 8;

/// The time between two looks of a request that waits for sessions or
/// statements to end.
const WAIT_POLL: Duration = Duration::from_millis(20);

/// Identifies a session of the server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct SessionId(u64);

pub(crate) struct Server {
    db_file: String,
    /// True if the server keeps the setup in a file, so that a new server
    /// process continues with the database of the process before it.
    durable: bool,
    /// The time when this server started. A request can stop only a server
    /// process that is old enough.
    started: Instant,
    sql_logger: SqlLogger,
    /// A statement holds this lock for reading while it runs. An operation
    /// that closes the database holds it for writing. Thus no statement runs
    /// on a connection of a database that the server closed.
    gate: AsyncRwLock<Store>,
    /// The map has a fixed order, so that a run with a seed closes the
    /// connections of the sessions in the same order each time.
    sessions: Mutex<BTreeMap<SessionId, SessionState>>,
    /// The number of sessions that started and whose end is not complete.
    /// The end of a session rolls back its transaction after the session
    /// leaves `sessions`, so this number is not the size of `sessions`.
    unfinished_sessions: AtomicU64,
    /// The busy timeout of the workload in milliseconds, or 0 before the
    /// setup. A statement waits for a lock for at most this time. A request
    /// reads this value without the lock of the database, because a request
    /// that does not end can hold that lock.
    busy_timeout_ms: AtomicU64,
    next_session: AtomicU64,
    next_connection: AtomicU64,
    /// The database handle holds a lock of the standard library while it
    /// makes a connection, and Shuttle cannot see that lock. If two tasks
    /// connect at the same time, the Shuttle run stops and does not continue.
    /// Thus a task holds this lock, which Shuttle can see, while it connects.
    connecting: Mutex<()>,
    /// The fault library, if this process loaded it.
    fault_library: Option<FaultLibrary>,
    /// The names of the tables that the setup made, in lower case. The
    /// engine never drops one of them, so an error for one that the schema
    /// does not have shows an engine bug.
    tables: Mutex<Vec<String>>,
}

/// The database and what the server knows about it.
struct Store {
    /// `None` until a setup completes.
    setup: Option<Setup>,
    /// `None` while the database is closed. The next statement opens it.
    db: Option<Database>,
    /// The IO object of a backend that keeps its files in memory. The files
    /// are in this object, so the server keeps it while the database is
    /// closed.
    memory_io: Option<Arc<dyn turso_core::IO>>,
    /// True while the database does not have the schema of the setup. The
    /// server makes the schema when it opens the database.
    schema_missing: bool,
    /// True if an earlier server process made the database, and its files
    /// are on the disk. The first open of this process then recovers what
    /// the earlier process left.
    from_earlier_process: bool,
    /// The connections to `db` of the sessions that ended. The connection
    /// that waited longest is first. A task that holds the read lock of the
    /// store can change this queue. A task that needs this lock and the lock
    /// of the sessions takes the lock of the sessions first.
    kept: Mutex<VecDeque<NumberedConnection>>,
}

struct SessionState {
    /// The name of the session in the SQL log, without its connection.
    name: String,
    conn: Option<NumberedConnection>,
    /// True if the server closed the database after the session got a
    /// connection. The next statement of the session fails one time.
    reset: bool,
    /// True if the session is the check after the faults. Only that check
    /// waits for the end of the other sessions.
    after_faults: bool,
    /// True if the session stopped the faults of the fault library. The
    /// server arms no fault while such a session is open.
    no_faults: bool,
}

/// What the server does with the rows of a statement.
#[derive(Clone, Copy, PartialEq)]
enum Rows<'a> {
    /// Read all the rows and discard them.
    Discard,
    /// Read all the rows and give the first `MAX_FETCHED_ROWS` of them.
    Give,
    /// Give the first row. If the row passes this check, drop the statement
    /// before it reads more. If not, read the statement to its end.
    First(&'a Check),
}

struct NumberedConnection {
    conn: Connection,
    /// The SQL log shows this number, so that a reader of the log sees which
    /// sessions used the same connection. The numbers start at 0 in each
    /// server process.
    number: u64,
}

impl Server {
    pub(crate) fn new(db_file: String, durable: bool) -> std::io::Result<Arc<Self>> {
        Self::with_fault_library(db_file, durable, FaultLibrary::find())
    }

    /// Make a server that injects its faults with `fault_library`. A server
    /// process has the library only if it loaded the library at its start.
    fn with_fault_library(
        db_file: String,
        durable: bool,
        fault_library: Option<FaultLibrary>,
    ) -> std::io::Result<Arc<Self>> {
        if turso_core::is_memory_like(&db_file) {
            // The engine makes a new empty database for such a name each
            // time that the server opens the database again, so the tables
            // of the setup go away. A memory backend keeps its files.
            let cause = "the database cannot have a name that the engine reads as a database in \
                         memory, such as :memory:. Use --vfs memory with a file name";
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, cause));
        }
        if let Some(parent) = Path::new(&db_file).parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let setup = if durable { load_setup(&db_file)? } else { None };
        // The server refused a setup with a backend that this build does not
        // have. If the backend of the saved setup fails at this time, the
        // open of the database gives the error.
        let memory_io = setup
            .as_ref()
            .and_then(|setup| memory_io(setup.workload.vfs.as_deref()).ok().flatten());
        let sql_logger = SqlLogger::new(&format!("{db_file}.sql"), setup.is_some())?;
        let tables = setup.as_ref().map_or_else(Vec::new, workload_tables);
        let busy_timeout_ms = setup
            .as_ref()
            .map_or(0, |setup| setup.workload.busy_timeout_ms);
        // The numbers of the sessions and of the connections start again in
        // each server process. This line shows where the lines of a process
        // start.
        sql_logger.log(SERVER_LABEL, "-- the server process starts", "OK");
        Ok(Arc::new(Self {
            sql_logger,
            db_file,
            durable,
            started: Instant::now(),
            gate: AsyncRwLock::new(Store {
                // The files of a memory backend went away with the earlier
                // process. This process has an empty database, and it makes
                // the schema again.
                schema_missing: memory_io.is_some(),
                from_earlier_process: setup.is_some() && memory_io.is_none(),
                kept: Mutex::new(VecDeque::new()),
                setup,
                db: None,
                memory_io,
            }),
            sessions: Mutex::new(BTreeMap::new()),
            unfinished_sessions: AtomicU64::new(0),
            busy_timeout_ms: AtomicU64::new(busy_timeout_ms),
            next_session: AtomicU64::new(0),
            next_connection: AtomicU64::new(0),
            connecting: Mutex::new(()),
            fault_library,
            tables: Mutex::new(tables),
        }))
    }

    /// Start a session. `label` is the name of the session in the SQL log.
    pub(crate) fn open_session(&self, label: &str) -> SessionId {
        self.unfinished_sessions.fetch_add(1, Ordering::SeqCst);
        let id = SessionId(self.next_session.fetch_add(1, Ordering::Relaxed));
        self.sessions.lock().unwrap().insert(
            id,
            SessionState {
                name: format!("{}:{label}", id.0),
                conn: None,
                reset: false,
                after_faults: false,
                no_faults: false,
            },
        );
        id
    }

    /// End a session. The server rolls back the open transaction of the
    /// session, as a database server does when a client disconnects, and
    /// keeps the connection for a later session.
    pub(crate) async fn close_session(&self, session: SessionId) {
        let _finished = FinishedSession(&self.unfinished_sessions);
        // No request closes the database while this task holds the lock.
        // Thus each connection that the server keeps is a connection to the
        // open database.
        let store = self.gate.read().await;
        let closed = self
            .sessions
            .lock()
            .unwrap()
            .remove(&session)
            .expect("a session closes one time");
        let label = closed.label();
        let Some(conn) = closed.conn else {
            return;
        };
        if !autocommit(&conn.conn) {
            let _ = self
                .run(&label, &conn.conn, "ROLLBACK", Rows::Discard)
                .await;
        }
        if !autocommit(&conn.conn) {
            // The rollback failed. The connection goes away, and that rolls
            // back the transaction too.
            self.sql_logger.forget_transaction(&label);
            return;
        }
        let removed = {
            let mut kept = store.kept.lock().unwrap();
            kept.push_back(conn);
            (kept.len() > MAX_KEPT_CONNECTIONS)
                .then(|| kept.pop_front())
                .flatten()
        };
        // The close of a connection can do IO, so it happens after the
        // unlock.
        drop(removed);
    }

    pub(crate) async fn handle(&self, session: SessionId, request: Request) -> Response {
        // A request that closes the database can hang, as a statement can.
        // Thus the report of a failure and the search for statements that
        // do not end show it as a statement that runs.
        let closes_database = match &request {
            Request::Setup(_) => Some("-- set up the database"),
            Request::SwitchMode { .. } => Some("-- change the journal mode or the backend"),
            Request::Reopen => Some("-- open the database again"),
            Request::SqliteIntegrityCheck => Some("-- run the integrity check of SQLite"),
            // A statement shows itself when it runs, and so does the open
            // of the database. The other requests do not wait for the
            // database. A new request needs a decision here.
            Request::Describe
            | Request::KeptConnection { .. }
            | Request::Statement { .. }
            | Request::OtherSessionsEnd { .. }
            | Request::LongStatements { .. }
            | Request::LongStatementsEnd { .. }
            | Request::Faults { .. }
            | Request::StopFaults
            | Request::Crash { .. } => None,
        };
        let _running =
            closes_database.map(|step| self.sql_logger.start(&self.session_label(session), step));
        // The integrity checks examine the database, so the faults of the
        // fault library stop for the session. The server does this here,
        // so that a new command with such a check cannot forget it.
        let integrity_check = matches!(
            &request,
            Request::SqliteIntegrityCheck
                | Request::Statement {
                    check: Some(Check::Integrity { .. }),
                    ..
                }
        );
        if integrity_check {
            self.stop_faults(session);
        }
        match request {
            Request::Describe => self.describe().await,
            Request::Setup(setup) => self.setup(session, setup).await,
            Request::SwitchMode { tx_mode, vfs } => self.switch_mode(session, tx_mode, vfs).await,
            Request::KeptConnection { choice } => self.kept_connection(session, choice).await,
            Request::Statement { sql, check } => {
                self.statement(session, &sql, check.as_ref()).await
            }
            Request::Reopen => self.reopen(session).await,
            Request::SqliteIntegrityCheck => self.sqlite_integrity_check(session).await,
            Request::OtherSessionsEnd { limit_ms } => {
                if let Some(state) = self.sessions.lock().unwrap().get_mut(&session) {
                    state.after_faults = true;
                }
                let limit = Duration::from_millis(limit_ms);
                self.other_sessions_end(session, limit).await
            }
            Request::LongStatements { margin_ms } => {
                let long = self.long_statements(margin_ms).into_iter();
                let statements: Vec<String> = long.map(|(_, line)| line).collect();
                // If this property never holds in a run, no test command
                // looked for a statement that does not end.
                turso_macros::turso_assert_reachable!(
                    "a test command looks for statements that run for a long time"
                );
                // The command runs no statement. This line shows in the SQL
                // log that the command looked.
                let step = "-- look for statements that run for a long time";
                let found = format!("OK {statements:?}");
                self.sql_logger
                    .log(&self.session_label(session), step, &found);
                Response::Running(statements)
            }
            Request::LongStatementsEnd {
                margin_ms,
                limit_ms,
            } => {
                let limit = Duration::from_millis(limit_ms);
                self.long_statements_end(session, margin_ms, limit).await
            }
            Request::Faults { kind, count, seed } => {
                self.arm_faults(session, kind, count, seed).await
            }
            Request::StopFaults => self.stop_faults(session),
            Request::Crash { min_uptime_secs } => {
                self.crash(Duration::from_secs(min_uptime_secs)).await
            }
        }
    }

    /// Arm the fault library for a test command.
    async fn arm_faults(
        &self,
        session: SessionId,
        kind: FaultKind,
        count: u32,
        seed: u64,
    ) -> Response {
        let Some(library) = self.fault_library else {
            let cause = "the server process does not have the fault library. Start the \
                         server with LD_PRELOAD and testing/stress-server/fault-library/stress-faults.so";
            return Response::Refused(cause.to_string());
        };
        self.report_injected_faults(library);
        let label = self.session_label(session);
        let step = format!("-- fail {count} calls with the fault {kind:?}");
        let backend = match self.gate.read().await.workload() {
            Some(workload) => workload.vfs.clone(),
            None => return Response::NotSetUp,
        };
        if let Some(backend) = backend.filter(|backend| backend.as_str() != SYSCALL_BACKEND) {
            // The library sees only the calls to the C library. With this
            // backend, a fault that waits fails only a call that the
            // server makes for a file of its own.
            let skipped = format!("OK no fault: the backend {backend} does not call the C library");
            self.sql_logger.log(&label, &step, &skipped);
            return Response::Done;
        }
        // The lock makes this check and the arming one step for a session
        // that stops the faults.
        let sessions = self.sessions.lock().unwrap();
        if sessions.values().any(|state| state.no_faults) {
            let skipped = "OK no fault: a command stopped the faults";
            self.sql_logger.log(&label, &step, skipped);
            return Response::Done;
        }
        library.arm(kind, count, seed);
        drop(sessions);
        // If this property never holds in a run, the fault commands of the
        // run did nothing.
        turso_macros::turso_assert_reachable!("a test command arms the fault library");
        self.sql_logger.log(&label, &step, "OK");
        Response::Done
    }

    /// Stop the faults of the fault library until `session` ends.
    fn stop_faults(&self, session: SessionId) -> Response {
        let mut sessions = self.sessions.lock().unwrap();
        let state = sessions
            .get_mut(&session)
            .expect("a request comes from an open session");
        state.no_faults = true;
        let label = state.label();
        if let Some(library) = self.fault_library {
            library.disarm();
            drop(sessions);
            self.report_injected_faults(library);
            self.sql_logger.log(&label, "-- stop the faults", "OK");
        }
        Response::Done
    }

    /// Tell Antithesis if the fault library failed a call of this process.
    /// If this property never holds in a run, the faults that the commands
    /// armed got to no call.
    fn report_injected_faults(&self, library: FaultLibrary) {
        turso_macros::turso_assert_sometimes!(
            library.injected() > 0,
            "the fault library fails a call of the stress server"
        );
    }

    /// Start a statement that runs until the caller drops the value that
    /// this function gives. Only a test has a statement that does not end.
    #[cfg(all(test, not(shuttle)))]
    pub(crate) fn start_statement(
        &self,
        label: &str,
        sql: &str,
    ) -> crate::sql_logging::RunningStatement<'_> {
        self.sql_logger.start(label, sql)
    }

    /// Give the name of a session in the SQL log.
    fn session_label(&self, session: SessionId) -> String {
        let sessions = self.sessions.lock().unwrap();
        let state = sessions
            .get(&session)
            .expect("a request comes from an open session");
        state.label()
    }

    /// Wait until `session` is the only session that has not ended. A
    /// session ends when its test command goes away, after the statement
    /// that it runs at that time. Thus a session that stays longer than
    /// `limit` shows a statement that does not end, or a transaction that
    /// the server cannot roll back.
    async fn other_sessions_end(&self, session: SessionId, limit: Duration) -> Response {
        // The session that asks has not ended, so the number is 1 or more.
        let others = || self.unfinished_sessions.load(Ordering::SeqCst) - 1;
        if wait_until(limit, || others() == 0).await {
            return Response::Done;
        }
        // A session that is in its end is not in the map of the sessions.
        // The report shows the statement that it runs.
        let names: Vec<String> = {
            let sessions = self.sessions.lock().unwrap();
            let other = sessions.iter().filter(|(id, _)| **id != session);
            other.map(|(_, state)| state.label()).collect()
        };
        let running = self.sql_logger.running();
        let limit_ms = limit.as_millis() as u64;
        turso_macros::turso_soft_unreachable!(
            "a session of a stopped command does not end after the faults stopped",
            { "sessions": names, "running": running, "limit_ms": limit_ms }
        );
        let cause = format!(
            "{} of the sessions of the stopped commands did not end in {limit:?}: {}",
            others(),
            names.join(", ")
        );
        self.report_failure(&self.session_label(session), &cause);
        Response::CheckFailed(cause)
    }

    /// Give the statements that run for longer than a statement can wait for
    /// a lock, and `margin_ms` milliseconds more.
    fn long_statements(&self, margin_ms: u64) -> Vec<(u64, String)> {
        let busy_timeout_ms = self.busy_timeout_ms.load(Ordering::Relaxed);
        // A busy timeout near the largest number is a valid option.
        let age = Duration::from_millis(busy_timeout_ms.saturating_add(margin_ms));
        self.sql_logger.running_for(age)
    }

    /// Wait until each statement that runs for a long time ended. The test
    /// command stopped the faults, so a statement that stays longer than
    /// `limit` is a statement that does not end.
    async fn long_statements_end(
        &self,
        session: SessionId,
        margin_ms: u64,
        limit: Duration,
    ) -> Response {
        let long = self.long_statements(margin_ms).into_iter();
        let ids: Vec<u64> = long.map(|(id, _)| id).collect();
        let running = || self.sql_logger.still_running(&ids);
        if wait_until(limit, || running().is_empty()).await {
            return Response::Done;
        }
        let statements = running();
        let limit_ms = limit.as_millis() as u64;
        turso_macros::turso_soft_unreachable!(
            "a statement does not end while the faults are stopped",
            { "statements": statements, "limit_ms": limit_ms }
        );
        let cause = format!(
            "{} statements did not end in {limit:?} while the faults were stopped: {}",
            statements.len(),
            statements.join(", ")
        );
        self.report_failure(&self.session_label(session), &cause);
        Response::CheckFailed(cause)
    }

    /// Stop the process without a close of the database, as a kill does.
    async fn crash(&self, min_uptime: Duration) -> Response {
        if !self.durable {
            return Response::Refused("only a server process can stop itself".to_string());
        }
        if self.gate.read().await.memory_io.is_some() {
            // A stop erases files that are in memory, so the new process
            // has no database to recover. Thus the server continues.
            return Response::Done;
        }
        if self.started.elapsed() < min_uptime {
            // The next server process writes the catalog of its assertions
            // and their first results to the output of Antithesis again,
            // and Antithesis limits that output. The random numbers of the
            // fuzzer select the commands that ask for a stop, so only this
            // limit keeps the number of server processes small.
            return Response::Done;
        }
        eprintln!("the stress server stops because a test command asked for it");
        // If this property never holds in a run, no test command stopped a
        // server process, for example because each process was too new.
        turso_macros::turso_assert_reachable!("a test command stops the stress server process");
        // An exit runs no destructor of Rust, so the files stay as a process
        // that the system kills leaves them. An abort does the same, but it
        // can also write a core file.
        std::process::exit(1);
    }

    async fn describe(&self) -> Response {
        match self.gate.read().await.workload() {
            Some(workload) => Response::Workload(workload.clone()),
            None => Response::NotSetUp,
        }
    }

    async fn setup(&self, session: SessionId, setup: Setup) -> Response {
        let mut store = self.gate.write().await;
        if store.setup.is_some() {
            return Response::Refused("the server has a database".to_string());
        }
        store.memory_io = match memory_io(setup.workload.vfs.as_deref()) {
            Ok(io) => io,
            Err(error) => return Response::Refused(error.to_string()),
        };
        store.schema_missing = true;
        let setup = store.setup.insert(setup).clone();
        self.busy_timeout_ms
            .store(setup.workload.busy_timeout_ms, Ordering::Relaxed);
        *self.tables.lock().unwrap() = workload_tables(&setup);
        let created = match self.ensure_open(&mut store).await {
            // A new server process must find this database. If the server
            // cannot save the setup, a new process starts without a database,
            // and the test commands of the timeline then do nothing.
            Ok(()) => self.save_setup(&setup),
            Err(error) => Err(sql_error(&error)),
        };
        match created {
            Ok(()) => Response::Done,
            Err(error) => {
                // The setup is not complete. The server forgets the
                // database, so that no test command uses it.
                self.close_database(&mut store, session);
                store.setup = None;
                self.busy_timeout_ms.store(0, Ordering::Relaxed);
                self.tables.lock().unwrap().clear();
                store.memory_io = None;
                store.schema_missing = false;
                Response::Failed(error)
            }
        }
    }

    async fn switch_mode(
        &self,
        session: SessionId,
        tx_mode: TxMode,
        vfs: Option<String>,
    ) -> Response {
        let mut store = self.gate.write().await;
        let Some(mut setup) = store.setup.clone() else {
            return Response::NotSetUp;
        };
        if setup.workload.vfs != vfs {
            // The server must refuse a backend that it cannot open before
            // it saves the name. If not, no later statement, also of a new
            // server process, opens the database.
            let new_memory_io = match memory_io(vfs.as_deref()) {
                Ok(io) => io,
                Err(error) => return Response::Refused(error.to_string()),
            };
            if store.memory_io.is_some() || new_memory_io.is_some() {
                return Response::Refused(
                    "a memory backend cannot give its files to a different backend".to_string(),
                );
            }
        }
        self.close_database(&mut store, session);
        let earlier_mode = setup.workload.tx_mode;
        setup.workload.tx_mode = tx_mode;
        setup.workload.vfs = vfs;
        // The server keeps the mode that a new server process continues
        // with. Thus it changes its mode only after it saved the new mode.
        if let Err(error) = self.save_setup(&setup) {
            return Response::Failed(error);
        }
        store.setup = Some(setup);
        // A command that started before this change has the workload of the
        // earlier mode, and its statements are for that mode. Thus its next
        // statement fails, and the command stops.
        for (id, other) in self.sessions.lock().unwrap().iter_mut() {
            if *id != session {
                other.reset = true;
            }
        }
        // The database file has the new mode only after the server opens it.
        // If that fails, the next statement tries again.
        match self.ensure_open(&mut store).await {
            Ok(()) => {
                // If one of these properties never holds in a run, no test
                // command changed the journal mode in that direction while
                // the workload ran. The check after the faults also changes
                // the mode, and that change does not show this.
                let in_workload = !self.is_after_faults(session);
                turso_macros::turso_assert_sometimes!(
                    in_workload && earlier_mode == TxMode::SQLite && tx_mode == TxMode::Concurrent,
                    "the journal mode of the database changed from WAL to MVCC"
                );
                turso_macros::turso_assert_sometimes!(
                    in_workload && earlier_mode == TxMode::Concurrent && tx_mode == TxMode::SQLite,
                    "the journal mode of the database changed from MVCC to WAL"
                );
                Response::Done
            }
            Err(error) => Response::Failed(sql_error(&error)),
        }
    }

    async fn reopen(&self, session: SessionId) -> Response {
        let mut store = self.gate.write().await;
        if store.setup.is_none() {
            return Response::NotSetUp;
        }
        self.close_database(&mut store, session);
        match self.ensure_open(&mut store).await {
            Ok(()) => {
                turso_macros::turso_assert_reachable!("the database opened again after a close");
                Response::Done
            }
            Err(error) => Response::Failed(sql_error(&error)),
        }
    }

    async fn sqlite_integrity_check(&self, session: SessionId) -> Response {
        let response = self.check_copy_with_sqlite(session).await;
        if matches!(response, Response::SqliteCheck(_)) && self.is_after_faults(session) {
            // This is the last step of the check after the faults. If no
            // timeline reports this property, no timeline of the run
            // completed that check.
            turso_macros::turso_assert_reachable!("the check after the faults completed");
        }
        response
    }

    /// True if `session` is the check after the faults.
    fn is_after_faults(&self, session: SessionId) -> bool {
        let sessions = self.sessions.lock().unwrap();
        sessions
            .get(&session)
            .is_some_and(|state| state.after_faults)
    }

    async fn check_copy_with_sqlite(&self, session: SessionId) -> Response {
        let mut store = self.gate.write().await;
        let Some(workload) = store.workload().cloned() else {
            return Response::NotSetUp;
        };
        if store.memory_io.is_some() {
            return Response::SqliteCheck(SqliteCheck::Skipped(
                "the files of the database are in memory".to_string(),
            ));
        }
        if matches!(*workload.schema, Schema::Fts { .. }) {
            return Response::SqliteCheck(SqliteCheck::Skipped(
                "SQLite cannot read a schema that has an FTS index".to_string(),
            ));
        }
        if cfg!(miri) {
            return Response::SqliteCheck(SqliteCheck::Skipped(
                "Miri cannot run SQLite".to_string(),
            ));
        }
        // Turso writes no file of a closed database. Thus the copy has all
        // of each transaction that committed.
        self.close_database(&mut store, session);
        let rows = match tempfile::tempdir() {
            Ok(dir) => match self.copy_for_sqlite(&workload, dir.path()).await {
                Ok(copy) => sqlite_integrity_check(&copy),
                Err(error) => return Response::Failed(error),
            },
            Err(error) => return Response::Failed(copy_error(&error)),
        };
        self.sql_logger.log(
            SERVER_LABEL,
            "-- SQLite: PRAGMA integrity_check of a copy",
            &format!("{rows:?}"),
        );
        match rows {
            Ok(rows) => match checks::sqlite_integrity(&rows) {
                Ok(()) => Response::SqliteCheck(SqliteCheck::Passed),
                Err(cause) => {
                    self.report_failure(SERVER_LABEL, &cause);
                    Response::CheckFailed(cause)
                }
            },
            Err(error) => Response::Failed(SqlError {
                kind: sqlite_error_kind(&error),
                message: format!("SQLite: {error}"),
            }),
        }
    }

    /// Make a copy of the files of the closed database in `dir` that SQLite
    /// can read, and give the path of the copy.
    ///
    /// SQLite gets a copy for these reasons:
    ///
    /// - SQLite makes a checkpoint when it closes a database, and it cannot
    ///   read the MVCC log. A check must not change the database that it
    ///   examines, and a change of the journal mode is a large change.
    /// - A disk fault of Antithesis makes a read of SQLite fail, and SQLite
    ///   then reports damage. The faults are only on the volume of the
    ///   database, and the temporary directory is not on that volume. Thus
    ///   damage that SQLite reports is in the bytes of the files.
    async fn copy_for_sqlite(&self, workload: &Workload, dir: &Path) -> Result<PathBuf, SqlError> {
        let copy = dir.join("copy.db");
        copy_database_files(Path::new(&self.db_file), &copy).map_err(|error| copy_error(&error))?;
        // The header of the file decides, and not the mode of the workload.
        // After a change of the journal mode that failed, the file can have
        // the earlier mode until the server opens it again.
        if in_mvcc_mode(&copy).map_err(|error| copy_error(&error))? {
            // Turso moves the MVCC log into the database file when it
            // changes the journal mode to WAL.
            let switched = self.switch_copy_to_wal(&copy, workload).await;
            // The registry of the engine keeps a database that closes.
            clear_database_registry();
            switched.map_err(|error| sql_error(&error))?;
        }
        Ok(copy)
    }

    async fn switch_copy_to_wal(&self, copy: &Path, workload: &Workload) -> turso::Result<()> {
        let path = copy
            .to_str()
            .expect("the path of the temporary directory is UTF-8 text");
        let mut builder = Builder::new_local(path);
        if let Some(vfs) = &workload.vfs {
            builder = builder.with_io(vfs.clone());
        }
        let db = self
            .open(builder, COPY_LABEL, "open the copy of the database")
            .await?;
        let conn = self.connect_to(&db, workload, COPY_LABEL).await?;
        self.align_journal_mode(COPY_LABEL, &conn, TxMode::SQLite)
            .await
    }

    /// Give the session one of the connections that the server keeps. If
    /// the server keeps none, the session gets a new connection for its
    /// first statement.
    async fn kept_connection(&self, session: SessionId, choice: u64) -> Response {
        // No request closes the database while this task holds the lock.
        // Thus a session does not get a connection to a closed database.
        let store = self.gate.read().await;
        let label = {
            let mut sessions = self.sessions.lock().unwrap();
            let entry = sessions
                .get_mut(&session)
                .expect("a request comes from an open session");
            if entry.conn.is_some() || entry.reset {
                return Response::Done;
            }
            let mut kept = store.kept.lock().unwrap();
            if kept.is_empty() {
                return Response::Done;
            }
            let index = (choice % kept.len() as u64) as usize;
            entry.conn = kept.remove(index);
            entry.label()
        };
        self.sql_logger
            .log(&label, "-- continue with a kept connection", "OK");
        Response::Done
    }

    async fn statement(&self, session: SessionId, sql: &str, check: Option<&Check>) -> Response {
        let rows = match check {
            Some(check) if checks::examines_one_row(check) => Rows::First(check),
            Some(_) => Rows::Give,
            None => Rows::Discard,
        };
        match self.statement_rows(session, sql, rows, check).await {
            Ok((_, autocommit)) => Response::Statement(StatementOutcome {
                result: Ok(()),
                autocommit,
            }),
            Err(response) => response,
        }
    }

    /// Run a statement on the connection of a session and give its rows. A
    /// test command does not read rows, because the server examines them.
    /// Thus only tests call this function, and a Shuttle build does not have
    /// these tests.
    #[cfg(all(test, not(shuttle)))]
    pub(crate) async fn query(
        &self,
        session: SessionId,
        sql: &str,
    ) -> Result<Vec<Vec<Value>>, SqlError> {
        match self.statement_rows(session, sql, Rows::Give, None).await {
            Ok((rows, _)) => Ok(rows),
            Err(Response::Statement(StatementOutcome {
                result: Err(error), ..
            })) => Err(error),
            Err(response) => panic!("a statement gave {response:?}"),
        }
    }

    /// Run a statement on the connection of a session. If the statement
    /// completes and its rows pass `check`, give the rows that `rows` asks
    /// for, and the autocommit state of the connection. If not, give the
    /// answer to the request.
    async fn statement_rows(
        &self,
        session: SessionId,
        sql: &str,
        rows: Rows<'_>,
        check: Option<&Check>,
    ) -> Result<(Vec<Vec<Value>>, bool), Response> {
        let failed = |error: SqlError, autocommit: bool| {
            Response::Statement(StatementOutcome {
                result: Err(error),
                autocommit,
            })
        };
        loop {
            let store = self.gate.read().await;
            if store.setup.is_none() {
                return Err(Response::NotSetUp);
            }
            if store.db.is_none() {
                drop(store);
                let mut store = self.gate.write().await;
                if store.setup.is_none() {
                    return Err(Response::NotSetUp);
                }
                if let Err(error) = self.ensure_open(&mut store).await {
                    return Err(failed(sql_error(&error), true));
                }
                // A different request can close the database again before
                // this request has the lock for reading.
                continue;
            }
            let (label, conn) = self
                .session_connection(&store, session)
                .await
                .map_err(|error| failed(error, true))?;
            let fetched = self
                .run(&label, &conn, sql, rows)
                .await
                .map_err(|error| failed(sql_error(&error), autocommit(&conn)))?;
            if let Some(check) = check {
                let tx_mode = store
                    .workload()
                    .expect("a statement runs on a database with a setup")
                    .tx_mode;
                if let Err(cause) = checks::examine(check, tx_mode, &fetched) {
                    self.report_failure(&label, &cause);
                    return Err(Response::CheckFailed(cause));
                }
            }
            return Ok((fetched, autocommit(&conn)));
        }
    }

    /// Give the database connection of a session, and the name of the
    /// session in the SQL log. A session that has no connection gets a new
    /// one when it runs its first statement.
    async fn session_connection(
        &self,
        store: &Store,
        session: SessionId,
    ) -> Result<(String, Connection), SqlError> {
        let name = {
            let mut sessions = self.sessions.lock().unwrap();
            let entry = sessions
                .get_mut(&session)
                .expect("a request comes from an open session");
            if std::mem::take(&mut entry.reset) {
                return Err(SqlError {
                    kind: ErrorKind::SessionReset,
                    message: "the server closed the database of this session".to_string(),
                });
            }
            if let Some(conn) = &entry.conn {
                return Ok((entry.label(), conn.conn.clone()));
            }
            entry.name.clone()
        };
        let number = self.next_connection.fetch_add(1, Ordering::Relaxed);
        let label = session_label(&name, number);
        let conn = self
            .connect(store, &label)
            .await
            .map_err(|error| sql_error(&error))?;
        self.sessions
            .lock()
            .unwrap()
            .get_mut(&session)
            .expect("a request comes from an open session")
            .conn = Some(NumberedConnection {
            conn: conn.clone(),
            number,
        });
        Ok((label, conn))
    }

    /// Open the database if it is closed. Make its schema if the database
    /// does not have it, and give the file the journal mode of the workload
    /// if it has a different one. The modes differ after a change of the
    /// workload.
    async fn ensure_open(&self, store: &mut Store) -> turso::Result<()> {
        if store.db.is_some() {
            return Ok(());
        }
        // The open reads the files and recovers what an earlier process
        // left, and it can hang, as a statement can. Thus the report of a
        // failure and the search for statements that do not end show it as
        // a statement that runs.
        let _running = self.sql_logger.start(SERVER_LABEL, "-- open the database");
        self.open_database(store).await?;
        let prepared = self.prepare_database(store).await;
        if prepared.is_err() {
            store.close();
        }
        prepared
    }

    async fn open_database(&self, store: &mut Store) -> turso::Result<()> {
        let workload = store
            .workload()
            .expect("only a database with a setup opens");
        let fts = matches!(*workload.schema, Schema::Fts { .. });
        let mut builder = Builder::new_local(&self.db_file).experimental_index_method(fts);
        if let Some(io) = &store.memory_io {
            builder = builder.with_io_impl(io.clone());
        } else if let Some(vfs) = &workload.vfs {
            builder = builder.with_io(vfs.clone());
        }
        let db = self
            .open(builder, SERVER_LABEL, "open the database")
            .await?;
        store.db = Some(db);
        // If this property never holds in a run, nothing stopped the server,
        // and the run did not exercise recovery after a crash. The server
        // reports the property here, and not at its start: the first report
        // of a process writes the catalog of all the assertions to the
        // output of Antithesis, and a server process that starts again and
        // gets no request must not do that.
        turso_macros::turso_assert_sometimes!(
            store.from_earlier_process,
            "the stress server opens the database of an earlier process"
        );
        Ok(())
    }

    /// Open a database, and write the result to the SQL log as `step`.
    async fn open(&self, builder: Builder, label: &str, step: &str) -> turso::Result<Database> {
        let opened = builder.build().await;
        self.sql_logger
            .log_result(label, &format!("-- {step}"), &opened);
        if let Err(error) = &opened {
            self.assert_not_engine_bug(label, step, error);
        }
        opened
    }

    /// Make the schema of an open database that does not have it, and give
    /// the file the journal mode of the workload.
    async fn prepare_database(&self, store: &mut Store) -> turso::Result<()> {
        let conn = self.connect(store, SERVER_LABEL).await?;
        let setup = store
            .setup
            .as_ref()
            .expect("only a database with a setup opens");
        let tx_mode = setup.workload.tx_mode;
        if store.schema_missing {
            self.create_schema(&conn, setup).await?;
            store.schema_missing = false;
        }
        self.align_journal_mode(SERVER_LABEL, &conn, tx_mode).await
    }

    async fn create_schema(&self, conn: &Connection, setup: &Setup) -> turso::Result<()> {
        // The page size can only change while the database is empty.
        if let Some(page_size) = setup.page_size {
            let sql = format!("PRAGMA page_size = {page_size}");
            self.run(SERVER_LABEL, conn, &sql, Rows::Discard).await?;
        }
        for sql in &setup.ddl {
            self.run_with_busy_retry(conn, sql).await?;
        }
        Ok(())
    }

    async fn run_with_busy_retry(&self, conn: &Connection, sql: &str) -> turso::Result<()> {
        let mut tries = 0;
        loop {
            tries += 1;
            match self.run(SERVER_LABEL, conn, sql, Rows::Discard).await {
                Err(turso::Error::Busy(_) | turso::Error::BusySnapshot(_))
                    if tries < SETUP_BUSY_TRIES => {}
                result => return result.map(|_| ()),
            }
        }
    }

    /// Make a connection to the database of the test.
    async fn connect(&self, store: &Store, label: &str) -> turso::Result<Connection> {
        let (Some(db), Some(workload)) = (&store.db, store.workload()) else {
            panic!("a connection needs an open database");
        };
        self.connect_to(db, workload, label).await
    }

    /// Make a connection to a database, with the settings that each
    /// connection of the server has.
    async fn connect_to(
        &self,
        db: &Database,
        workload: &Workload,
        label: &str,
    ) -> turso::Result<Connection> {
        let conn = {
            let _connecting = self.connecting.lock().unwrap();
            db.connect()?
        };
        conn.busy_timeout(Duration::from_millis(workload.busy_timeout_ms))?;
        // Without this setting, a failed fsync stops the server process, and
        // the test then reports a bug that the database does not have.
        self.run(label, &conn, "PRAGMA data_sync_retry = 1", Rows::Discard)
            .await?;
        Ok(conn)
    }

    async fn align_journal_mode(
        &self,
        label: &str,
        conn: &Connection,
        tx_mode: TxMode,
    ) -> turso::Result<()> {
        let wanted = tx_mode.journal_mode();
        let current = self
            .run(label, conn, "PRAGMA journal_mode", Rows::Give)
            .await?;
        if journal_mode_is(&current, wanted) {
            return Ok(());
        }
        let sql = format!("PRAGMA journal_mode = {wanted}");
        let changed = self.run(label, conn, &sql, Rows::Give).await?;
        if journal_mode_is(&changed, wanted) {
            Ok(())
        } else {
            Err(turso::Error::Error(format!(
                "the journal mode is {changed:?} after a change to {wanted}"
            )))
        }
    }

    /// Run one statement, write it to the SQL log, and fail the run if its
    /// error shows an engine bug.
    async fn run(
        &self,
        label: &str,
        conn: &Connection,
        sql: &str,
        rows: Rows<'_>,
    ) -> turso::Result<Vec<Vec<Value>>> {
        let running = self.sql_logger.start(label, sql);
        let result = async {
            let mut statement = conn.query(sql, ()).await?;
            let mut fetched = Vec::new();
            // The server reads all rows, so that it also sees the errors
            // that a scan hits after its first row.
            while let Some(row) = statement.next().await? {
                if rows != Rows::Discard && fetched.len() < MAX_FETCHED_ROWS {
                    fetched.push(
                        (0..row.column_count())
                            .map(|column| row.get_value(column))
                            .collect::<turso::Result<Vec<Value>>>()?,
                    );
                }
                if let Rows::First(check) = rows {
                    // The end of a statement can give an error that makes
                    // its rows not valid. With no open transaction, the end
                    // commits what the statement read, and that commit can
                    // fail. Thus the server reports a failed check only for
                    // a statement that completes.
                    if !checks::first_row_fails(check, &fetched[0]) {
                        // The statement did not come to its end, and the
                        // engine must end it when the server drops it. The
                        // tool did this before it had a server, also in an
                        // open transaction and in a savepoint.
                        break;
                    }
                }
            }
            Ok(fetched)
        }
        .await;
        drop(running);
        let text = match &result {
            // The rows of a check are what a reader of the log looks for.
            Ok(fetched) if rows != Rows::Discard => {
                shortened(&format!("OK {fetched:?}"), MAX_LOGGED_ROW_CHARS).into_owned()
            }
            _ => result_text(&result),
        };
        self.sql_logger
            .log_statement(label, sql, &text, !autocommit(conn));
        if let Err(error) = &result {
            self.assert_not_engine_bug(label, sql, error);
        }
        result
    }

    /// Fail the run on errors that only a broken engine returns: damage, an
    /// internal error, and a table of the workload that the schema does not
    /// have. Busy, constraint, conflict and I/O errors are normal under this
    /// workload and pass through.
    fn assert_not_engine_bug(&self, session: &str, sql: &str, error: &turso::Error) {
        if is_engine_bug(&self.tables.lock().unwrap(), error) {
            self.report_failure(
                session,
                &format!("an error that shows an engine bug: {error}"),
            );
            turso_macros::turso_assert_unreachable!("statement failed with an engine bug error", { "session": session, "sql": sql, "error": error });
        }
    }

    /// Write the report of a failure to the output of the server. The SQL
    /// log is not in the output of a run on Antithesis, and the statements
    /// of the other sessions are what explains a failure.
    fn report_failure(&self, session: &str, cause: &str) {
        if let Some(report) = self.sql_logger.failure_report(session, cause) {
            eprint!("{report}");
        }
    }

    /// Close the database and forget it, so that the next open reads the
    /// files again. The sessions lose their connections. Each session other
    /// than `requester` gets an error for its next statement, because its
    /// open transaction is gone.
    fn close_database(&self, store: &mut Store, requester: SessionId) {
        for (id, session) in self.sessions.lock().unwrap().iter_mut() {
            if session.conn.take().is_some() && *id != requester {
                session.reset = true;
            }
        }
        // The open transactions went away with the connections.
        self.sql_logger.forget_transactions();
        store.close();
    }

    /// Save the setup, so that a new server process continues with the
    /// database of this process.
    fn save_setup(&self, setup: &Setup) -> Result<(), SqlError> {
        if !self.durable {
            return Ok(());
        }
        save_setup(&self.db_file, setup).map_err(|error| SqlError {
            kind: ErrorKind::Storage,
            message: format!("the server cannot save the setup of the database: {error}"),
        })
    }
}

impl Store {
    fn workload(&self) -> Option<&Workload> {
        self.setup.as_ref().map(|setup| &setup.workload)
    }

    /// Close the database, and the connections to it that the server keeps.
    fn close(&mut self) {
        self.kept.lock().unwrap().clear();
        self.db = None;
        // This is what triggers MVCC recovery
        clear_database_registry();
    }
}

/// Look at `done` until it gives true, and give true then. Give false after
/// the number of looks that takes the time `limit`. The wait counts its
/// looks, and not the time: a fault can stop the server process for some
/// time, and no statement ends in that time.
async fn wait_until(limit: Duration, done: impl Fn() -> bool) -> bool {
    for _ in 0..limit.as_millis() / WAIT_POLL.as_millis() {
        if done() {
            return true;
        }
        turso_stress_server::future::sleep(WAIT_POLL).await;
    }
    done()
}

/// Counts the end of a session when this value goes away. The end of a
/// session has more than one exit.
struct FinishedSession<'a>(&'a AtomicU64);

impl Drop for FinishedSession<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl SessionState {
    /// Give the name of the session and of its connection in the SQL log.
    fn label(&self) -> String {
        match &self.conn {
            Some(conn) => session_label(&self.name, conn.number),
            None => self.name.clone(),
        }
    }
}

/// True if the connection has no open transaction.
fn autocommit(conn: &Connection) -> bool {
    conn.is_autocommit()
        .expect("the server holds only open connections")
}

/// Give the name in the SQL log of a session that uses the connection with
/// this number.
fn session_label(name: &str, connection: u64) -> String {
    format!("{name} conn:{connection}")
}

/// Give the IO object of `vfs` if that backend keeps its files in memory.
/// The error is for a backend that this build does not have, or that the
/// system does not give.
fn memory_io(vfs: Option<&str>) -> turso_core::Result<Option<Arc<dyn turso_core::IO>>> {
    let Some(vfs) = vfs else {
        return Ok(None);
    };
    let io = turso_core::Database::io_for_vfs(vfs)?;
    Ok(io.is_memory().then_some(io))
}

fn journal_mode_is(rows: &[Vec<Value>], wanted: &str) -> bool {
    matches!(rows, [row] if matches!(row.as_slice(), [Value::Text(mode)] if mode.eq_ignore_ascii_case(wanted)))
}

fn sql_error(error: &turso::Error) -> SqlError {
    let kind = match error {
        turso::Error::Busy(_) | turso::Error::BusySnapshot(_) => ErrorKind::Busy,
        turso::Error::DatabaseFull(_) | turso::Error::IoError(..) => ErrorKind::Storage,
        // The engine gives a different error for an IO error that arrives
        // while the pager makes a checkpoint, and the SDK gives that error
        // as its text. A backend that completes its IO later, as io_uring
        // does, reports each IO error of a checkpoint in this way.
        turso::Error::Error(message) if message.starts_with(CHECKPOINT_IO_ERROR) => {
            ErrorKind::Storage
        }
        _ => ErrorKind::Other,
    };
    SqlError {
        kind,
        message: error.to_string(),
    }
}

/// True if the error is one that only a broken engine gives. `tables` has
/// the tables that the setup made.
fn is_engine_bug(tables: &[String], error: &turso::Error) -> bool {
    match error {
        turso::Error::Corrupt(_) | turso::Error::NotAdb(_) => true,
        turso::Error::Error(message) => {
            message.starts_with("Internal error:")
                || message.strip_prefix(NO_SUCH_TABLE).is_some_and(|table| {
                    // The engine gives the table with or without the name
                    // of its database.
                    let table = table.rsplit('.').next().unwrap_or(table);
                    tables.contains(&table.to_lowercase())
                })
        }
        _ => false,
    }
}

/// Give the names of the tables that the setup makes, in lower case.
fn workload_tables(setup: &Setup) -> Vec<String> {
    let mut tables: Vec<String> = match &*setup.workload.schema {
        Schema::Tables(tables) => tables.iter().map(|t| t.name.to_lowercase()).collect(),
        Schema::Fts { tables } => (0..*tables).map(|n| format!("fts_docs_{n}")).collect(),
    };
    tables.push(crate::schema::LIVENESS_TABLE.to_string());
    tables
}

fn copy_error(error: &std::io::Error) -> SqlError {
    SqlError {
        kind: ErrorKind::Storage,
        message: format!("the server cannot copy the database for SQLite: {error}"),
    }
}

/// Copy the file of a database to `copy`, with the two files that have the
/// newest transactions of a database that did not close with a checkpoint.
fn copy_database_files(db_path: &Path, copy: &Path) -> std::io::Result<()> {
    std::fs::copy(db_path, copy)?;
    for path_of in [wal_path, mvcc_log_path] {
        match std::fs::copy(path_of(db_path), path_of(copy)) {
            // A database in WAL mode has no MVCC log, and a new database has
            // no WAL.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            result => {
                result?;
            }
        }
    }
    Ok(())
}

/// True if the header of the database file has the MVCC mode. Turso writes
/// the header to the database file, and not to the WAL, when it changes the
/// journal mode.
fn in_mvcc_mode(db_path: &Path) -> std::io::Result<bool> {
    use std::io::Read;
    // The last byte of this part of the header is the read version of the
    // file format, which is where Turso keeps the journal mode.
    let mut header = Vec::new();
    std::fs::File::open(db_path)?
        .take(20)
        .read_to_end(&mut header)?;
    // A shorter file has no header, thus Turso did not change its mode.
    Ok(header
        .get(19)
        .and_then(|&read_version| Version::try_from(read_version).ok())
        .is_some_and(|version| version.mvcc()))
}

fn wal_path(db_path: &Path) -> PathBuf {
    let mut path = db_path.as_os_str().to_owned();
    path.push("-wal");
    PathBuf::from(path)
}

/// Give the path that `open_mv_store` of the engine gives to the MVCC log of
/// a database.
fn mvcc_log_path(db_path: &Path) -> PathBuf {
    db_path.with_extension("db-log")
}

fn sqlite_error_kind(error: &rusqlite::Error) -> ErrorKind {
    use rusqlite::ErrorCode;

    match error.sqlite_error_code() {
        Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked) => ErrorKind::Busy,
        // SQLite gives `CannotOpen` for each error of the open of a file, and
        // an IO error is one of them.
        Some(ErrorCode::SystemIoFailure | ErrorCode::DiskFull | ErrorCode::CannotOpen) => {
            ErrorKind::Storage
        }
        _ => ErrorKind::Other,
    }
}

/// The rows of the integrity check of SQLite, or the error of the check.
type SqliteRows = Result<Vec<String>, rusqlite::Error>;

fn sqlite_integrity_check(db_path: &Path) -> SqliteRows {
    // Without this flag, SQLite makes an empty database if the file is not
    // there, and the check of an empty database passes.
    let conn = rusqlite::Connection::open_with_flags(
        db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
    )?;
    let mut stmt = conn.prepare("SELECT * FROM pragma_integrity_check;")?;
    let rows = stmt.query_map((), |row| row.get(0))?;
    rows.collect()
}

/// Give the setup that an earlier server process saved, or `None` if no
/// process saved one.
fn load_setup(db_file: &str) -> std::io::Result<Option<Setup>> {
    let text = match std::fs::read_to_string(setup_path(db_file)) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        // The file is there, so an earlier process has a database. A server
        // that starts without that database hides it from the checks. Thus
        // the server does not start, and the next try can read the file.
        Err(error) => return Err(error),
    };
    Ok(Some(serde_json::from_str(&text)?))
}

/// Write the setup so that a stop of the process at any moment leaves the
/// old file or the new file, and not a part of a file.
fn save_setup(db_file: &str, setup: &Setup) -> std::io::Result<()> {
    use std::io::Write;

    let path = setup_path(db_file);
    let temporary = path.with_extension("json.tmp");
    let mut file = std::fs::File::create(&temporary)?;
    file.write_all(serde_json::to_string(setup)?.as_bytes())?;
    file.sync_all()?;
    std::fs::rename(&temporary, &path)?;
    // The new name is durable only after a sync of the directory. Windows
    // cannot open a directory as a file.
    #[cfg(unix)]
    {
        let parent = path.parent().filter(|p| !p.as_os_str().is_empty());
        std::fs::File::open(parent.unwrap_or_else(|| Path::new(".")))?.sync_all()?;
    }
    Ok(())
}

fn setup_path(db_file: &str) -> PathBuf {
    PathBuf::from(format!("{db_file}.setup.json"))
}

#[cfg(test)]
mod tests {
    use super::{is_engine_bug, sql_error};
    use crate::protocol::ErrorKind;

    #[test]
    fn internal_and_corruption_errors_are_engine_bugs() {
        assert!(is_engine_bug(
            &[],
            &turso::Error::Error("Internal error: page not loaded".into())
        ));
        assert!(is_engine_bug(
            &[],
            &turso::Error::Corrupt("Invalid page type: 0".into())
        ));
        assert!(is_engine_bug(
            &[],
            &turso::Error::NotAdb("file is not a database".into())
        ));
    }

    #[test]
    fn errors_the_workload_expects_are_not_engine_bugs() {
        assert!(!is_engine_bug(
            &[],
            &turso::Error::Busy("database is locked".into())
        ));
        assert!(!is_engine_bug(
            &[],
            &turso::Error::Constraint("UNIQUE constraint failed".into())
        ));
        assert!(!is_engine_bug(
            &[],
            &turso::Error::Error("Write-write conflict".into())
        ));
        assert!(!is_engine_bug(
            &[],
            &turso::Error::Error(
                "Transaction error: cannot start a transaction within a transaction".into()
            )
        ));
    }

    /// The workload never drops a table. Thus an error for a table that
    /// the schema does not have shows that the engine lost the table.
    #[tokio::test]
    async fn an_error_for_a_table_that_the_schema_lost_is_an_engine_bug() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lost.db");
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        for sql in [
            "SELECT * FROM lost",
            "INSERT INTO lost VALUES (1, 2)",
            "UPDATE lost SET value = 1 WHERE id = 1",
            "DELETE FROM lost WHERE id = 1",
        ] {
            let error = conn.execute(sql, ()).await.unwrap_err();
            assert!(
                is_engine_bug(&["lost".to_string()], &error),
                "{sql}: {error:?}"
            );
        }
        let with_database = turso::Error::Error("no such table: main.Lost".into());
        assert!(is_engine_bug(&["lost".to_string()], &with_database));
    }

    /// A reference database can have a trigger that names a table which the
    /// database never had. SQLite gives the same error for the statement.
    #[tokio::test]
    async fn an_error_for_a_table_that_only_a_trigger_names_is_not_an_engine_bug() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("trigger.db");
        let sqlite = rusqlite::Connection::open(&path).unwrap();
        // A column has the name of the table that the trigger names.
        let schema = "CREATE TABLE t (a INTEGER PRIMARY KEY, audit);
                      CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO audit VALUES (1); END;";
        sqlite.execute_batch(schema).unwrap();
        drop(sqlite);
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        let sql = "INSERT INTO t (a, audit) VALUES (1, 'x')";

        let error = conn.execute(sql, ()).await.unwrap_err();

        assert!(error.to_string().contains("no such table"), "{error:?}");
        let tables = ["t".to_string(), "stress_liveness".to_string()];
        assert!(!is_engine_bug(&tables, &error), "{error:?}");
    }

    #[test]
    fn an_io_error_in_a_checkpoint_is_a_storage_error() {
        let io_error = turso_core::CompletionError::IOError(std::io::ErrorKind::Other, "pwrite");
        let in_checkpoint = turso_core::LimboError::CheckpointFailed(io_error.to_string());
        // The SDK gives this error of the engine as its text.
        let error = turso::Error::Error(in_checkpoint.to_string());

        assert_eq!(sql_error(&error).kind, ErrorKind::Storage, "{error}");
    }

    #[test]
    fn a_checkpoint_that_fails_without_an_io_error_is_not_a_storage_error() {
        let mismatch = turso_core::CompletionError::WalFramePageMismatch {
            frame_id: 1,
            expected: 2,
            actual: 3,
        };
        let in_checkpoint = turso_core::LimboError::CheckpointFailed(mismatch.to_string());
        let error = turso::Error::Error(in_checkpoint.to_string());

        assert_eq!(sql_error(&error).kind, ErrorKind::Other, "{error}");
    }
}

#[cfg(all(test, not(shuttle)))]
mod copy_tests {
    use super::{copy_database_files, in_mvcc_mode, mvcc_log_path, wal_path};

    #[test]
    fn the_copy_has_the_database_its_wal_and_its_mvcc_log() {
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db");
        std::fs::write(&db_file, b"database").unwrap();
        std::fs::write(dir.path().join("test.db-wal"), b"wal").unwrap();
        std::fs::write(dir.path().join("test.db-log"), b"log").unwrap();
        let copy = dir.path().join("copy.db");

        copy_database_files(&db_file, &copy).unwrap();

        assert_eq!(std::fs::read(&copy).unwrap(), b"database");
        assert_eq!(std::fs::read(wal_path(&copy)).unwrap(), b"wal");
        assert_eq!(std::fs::read(mvcc_log_path(&copy)).unwrap(), b"log");
        assert_eq!(wal_path(&copy), dir.path().join("copy.db-wal"));
        assert_eq!(mvcc_log_path(&copy), dir.path().join("copy.db-log"));
    }

    #[test]
    fn a_database_without_a_wal_and_a_log_has_a_copy_without_them() {
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db");
        std::fs::write(&db_file, b"database").unwrap();
        let copy = dir.path().join("copy.db");

        copy_database_files(&db_file, &copy).unwrap();

        assert_eq!(std::fs::read(&copy).unwrap(), b"database");
        assert!(!wal_path(&copy).exists());
        assert!(!mvcc_log_path(&copy).exists());
    }

    #[test]
    fn a_copy_of_a_database_that_is_not_there_is_an_io_error() {
        let dir = tempfile::tempdir().unwrap();

        let copied = copy_database_files(&dir.path().join("test.db"), &dir.path().join("copy.db"));

        assert_eq!(copied.unwrap_err().kind(), std::io::ErrorKind::NotFound);
    }

    #[test]
    fn the_read_version_of_the_header_shows_the_mvcc_mode() {
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db");
        let mut header = b"SQLite format 3\0".to_vec();
        // The page size, the write version and the read version.
        header.extend([0x10, 0x00, 255, 255]);

        std::fs::write(&db_file, &header).unwrap();
        assert!(in_mvcc_mode(&db_file).unwrap());

        // The WAL mode.
        header[19] = 2;
        std::fs::write(&db_file, &header).unwrap();
        assert!(!in_mvcc_mode(&db_file).unwrap());

        // A process that stops before its first write leaves an empty file.
        std::fs::write(&db_file, b"").unwrap();
        assert!(!in_mvcc_mode(&db_file).unwrap());
    }
}

#[cfg(all(test, not(shuttle)))]
mod session_tests {
    use std::path::Path;
    use std::time::{Duration, Instant};

    use turso::Value;
    use turso_stress_server::sync::Arc;

    use super::{Server, SessionId};
    use crate::faults::FaultLibrary;
    use crate::protocol::{
        Check, Column, Constraint, DataType, ErrorKind, FaultKind, Request, Response, Schema,
        Setup, SqliteCheck, Table, TxMode, Workload,
    };
    use crate::sql_logging::RECENT_LINES;
    use crate::{schema, sql};

    /// A `SELECT` that gives an error and no row.
    const INTEGER_OVERFLOW: &str = "SELECT abs(-9223372036854775808)";

    #[tokio::test]
    async fn a_statement_before_the_setup_has_no_database() {
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db").to_str().unwrap().to_string();
        let server = Server::new(db_file, false).unwrap();
        let session = server.open_session("early");
        let request = Request::Statement {
            sql: "SELECT 1".to_string(),
            check: None,
        };
        let response = server.handle(session, request).await;
        assert!(matches!(response, Response::NotSetUp), "{response:?}");
        let response = server.handle(session, Request::Describe).await;
        assert!(matches!(response, Response::NotSetUp), "{response:?}");
    }

    #[tokio::test]
    async fn the_server_examines_the_rows_of_a_statement_with_a_check() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let session = server.open_session("check");
        let check = Check::Integrity {
            after_faults: false,
        };
        let statement = |sql: &str| Request::Statement {
            sql: sql.to_string(),
            check: Some(check.clone()),
        };

        let response = server
            .handle(session, statement("PRAGMA integrity_check"))
            .await;
        let Response::Statement(outcome) = response else {
            panic!("the check gave {response:?}");
        };
        assert_eq!(outcome.result, Ok(()));

        // These rows are not the rows of a database without damage.
        let response = server
            .handle(session, statement("SELECT 'page 7 is never used'"))
            .await;
        let Response::CheckFailed(cause) = response else {
            panic!("the check gave {response:?}");
        };
        assert!(cause.contains("page 7 is never used"), "{cause}");

        // A statement that fails has no rows to examine.
        let response = server.handle(session, statement(INTEGER_OVERFLOW)).await;
        let Response::Statement(outcome) = response else {
            panic!("the check gave {response:?}");
        };
        assert!(outcome.result.is_err(), "{outcome:?}");
    }

    #[tokio::test]
    async fn the_server_drops_the_statement_of_a_one_row_check_after_its_first_row() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let session = server.open_session("check");
        // The second row of this statement is an error.
        let sql = &format!("SELECT 0, 0, 0 UNION ALL {INTEGER_OVERFLOW}, 0, 0");
        assert!(run(&server, session, sql).await.is_err());
        let one_row_check = Request::Statement {
            sql: sql.to_string(),
            check: Some(Check::Checkpoint {
                mode: "PASSIVE".to_string(),
            }),
        };

        // The statement did not get to the error in its second row.
        let response = server.handle(session, one_row_check.clone()).await;
        let Response::Statement(outcome) = response else {
            panic!("the check gave {response:?}");
        };
        assert_eq!(outcome.result, Ok(()));

        // A transaction continues after a statement that the server dropped.
        run(&server, session, "BEGIN").await.unwrap();
        run(&server, session, "INSERT INTO t (value) VALUES (1)")
            .await
            .unwrap();
        let response = server.handle(session, one_row_check).await;
        let Response::Statement(outcome) = response else {
            panic!("the check gave {response:?}");
        };
        assert_eq!(outcome.result, Ok(()));
        assert!(!outcome.autocommit);
        run(&server, session, "COMMIT").await.unwrap();
        assert_eq!(
            values(&server, session).await,
            vec![vec![Value::Integer(1)]]
        );
    }

    #[tokio::test]
    async fn the_server_reads_a_statement_to_its_end_if_its_first_row_fails_a_check() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let session = server.open_session("check");
        let fts_check = |sql: &str| Request::Statement {
            sql: sql.to_string(),
            check: Some(Check::Fts {
                table: 0,
                token: "alpha".to_string(),
            }),
        };
        // The row says that the index has one row that the table does not
        // have.
        let wrong_row = "SELECT 1, 0, 1";
        let response = server.handle(session, fts_check(wrong_row)).await;
        assert!(matches!(response, Response::CheckFailed(_)), "{response:?}");

        // The engine can give an error after it gave a wrong row. A client
        // that reads this statement to its end gets the error, so the row is
        // not a result of the statement.
        let wrong_row_then_error = format!("{wrong_row} UNION ALL {INTEGER_OVERFLOW}, 0, 0");
        let response = server
            .handle(session, fts_check(&wrong_row_then_error))
            .await;
        let Response::Statement(outcome) = response else {
            panic!("the check gave {response:?}");
        };
        assert!(outcome.result.is_err(), "{outcome:?}");
    }

    #[tokio::test]
    async fn the_unique_column_check_passes_on_a_table_that_agrees_with_its_indexes() {
        let column = |name: &str, data_type, constraints: &[Constraint]| Column {
            name: name.to_string(),
            data_type,
            constraints: constraints.to_vec(),
        };
        let table = Table {
            name: "u".to_string(),
            columns: vec![
                column("k", DataType::Text, &[Constraint::PrimaryKey]),
                column("n", DataType::Integer, &[Constraint::Unique]),
                column("x", DataType::Blob, &[]),
            ],
            pk_values: Vec::new(),
        };
        for tx_mode in [TxMode::SQLite, TxMode::Concurrent] {
            let dir = tempfile::tempdir().unwrap();
            let server = server_with_table(dir.path(), tx_mode, None, false).await;
            let session = server.open_session("check");
            for sql in schema::ddl(std::slice::from_ref(&table)) {
                run(&server, session, &sql).await.unwrap();
            }
            // A unique column can have NULL in more than one row.
            let rows = "('a', 1, x'00'), ('b', NULL, NULL), (NULL, 2, NULL), (NULL, NULL, NULL)";
            run(&server, session, &format!("INSERT INTO u VALUES {rows}"))
                .await
                .unwrap();

            let unique = sql::unique_columns(&table);
            assert_eq!(unique.len(), 2);
            for column in unique {
                let query = sql::unique_check(&table, column);
                // Four rows in the table and in the index, and two values
                // that are not NULL.
                assert_eq!(
                    run(&server, session, &query.sql).await,
                    Ok(vec![[4, 4, 2, 2].map(Value::Integer).to_vec()]),
                    "{tx_mode:?}: {}",
                    query.sql
                );
                let request = Request::Statement {
                    sql: query.sql,
                    check: Some(query.check.clone()),
                };
                let response = server.handle(session, request).await;
                let Response::Statement(outcome) = response else {
                    panic!("the check gave {response:?}");
                };
                assert_eq!(outcome.result, Ok(()));

                // This row says that the index has a row that the table does
                // not have.
                let request = Request::Statement {
                    sql: "SELECT 1, 2, 1, 1".to_string(),
                    check: Some(query.check),
                };
                let response = server.handle(session, request).await;
                let Response::CheckFailed(cause) = response else {
                    panic!("the check gave {response:?}");
                };
                assert!(cause.contains("disagrees with the table"), "{cause}");
            }
        }
    }

    #[tokio::test]
    async fn a_failed_check_reports_the_open_transactions_and_the_statements_that_run() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let writer = server.open_session("writer");
        run(&server, writer, "BEGIN IMMEDIATE").await.unwrap();
        run(&server, writer, "INSERT INTO t (value) VALUES (1)")
            .await
            .unwrap();
        // The statements of the writer are not in the last lines of the log
        // after these statements.
        let reader = server.open_session("reader");
        for _ in 0..RECENT_LINES {
            run(&server, reader, "SELECT 1").await.unwrap();
        }
        // This statement waits for the lock of the writer.
        let blocked = server.open_session("blocked");
        let waiting = tokio::spawn({
            let server = server.clone();
            async move { run(&server, blocked, "BEGIN IMMEDIATE").await }
        });
        tokio::task::yield_now().await;

        let failed_check = Request::Statement {
            sql: "SELECT 1, 0, 1".to_string(),
            check: Some(Check::Fts {
                table: 0,
                token: "alpha".to_string(),
            }),
        };
        let response = server.handle(reader, failed_check).await;
        let Response::CheckFailed(cause) = response else {
            panic!("the check gave {response:?}");
        };

        // The server wrote the first report to its output. The second
        // report shows what the first one had.
        let report = server.sql_logger.failure_report("test", "a cause").unwrap();
        for line in [
            " BEGIN IMMEDIATE; -- [session:1:writer conn:0] OK []\n",
            " INSERT INTO t (value) VALUES (1); -- [session:1:writer conn:0] OK []\n",
            " SELECT 1, 0, 1; -- [session:2:reader conn:1] OK [[Integer(1), Integer(0), Integer(1)]]\n",
            " BEGIN IMMEDIATE; -- [session:3:blocked conn:2] started after #",
        ] {
            assert!(report.contains(line), "`{line}` is not in:\n{report}");
        }
        assert_eq!(server.sql_logger.failure_report("test", "a cause"), None);
        let sql_log = std::fs::read_to_string(dir.path().join("test.db.sql")).unwrap();
        let failure =
            format!("-- the server found a failure; -- [session:2:reader conn:1] {cause}\n");
        assert!(sql_log.contains(&failure), "{sql_log}");

        run(&server, writer, "COMMIT").await.unwrap();
        waiting.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_report_does_not_have_a_transaction_that_a_close_of_the_database_ended() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let writer = server.open_session("writer");
        run(&server, writer, "BEGIN IMMEDIATE").await.unwrap();
        let other = server.open_session("other");
        let response = server.handle(other, Request::Reopen).await;
        assert!(matches!(response, Response::Done), "{response:?}");
        for _ in 0..RECENT_LINES {
            run(&server, other, "SELECT 1").await.unwrap();
        }

        let report = server.sql_logger.failure_report("test", "a cause").unwrap();
        assert!(!report.contains("writer"), "{report}");
    }

    #[tokio::test]
    async fn a_request_waits_until_the_other_sessions_ended() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let check = server.open_session("check");
        let writer = server.open_session("writer");
        run(&server, writer, "BEGIN IMMEDIATE").await.unwrap();
        // The command of the writer is gone, and the server ends its
        // session a short time later.
        let pause = Duration::from_millis(100);
        let ending = tokio::spawn({
            let server = server.clone();
            async move {
                tokio::time::sleep(pause).await;
                server.close_session(writer).await;
            }
        });
        let limit = Duration::from_secs(30);
        let start = Instant::now();

        let response = server.handle(check, wait_for_sessions(limit)).await;

        assert!(matches!(response, Response::Done), "{response:?}");
        // The answer came after the end of the session, and not at the
        // limit.
        let waited = start.elapsed();
        assert!(pause <= waited && waited < limit / 2, "{waited:?}");
        ending.await.unwrap();
    }

    #[tokio::test]
    async fn a_session_that_does_not_end_fails_the_wait_and_the_report_has_its_statement() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let check = server.open_session("check");
        let writer = server.open_session("writer");
        run(&server, writer, "BEGIN IMMEDIATE").await.unwrap();
        // This statement waits for the lock of the writer.
        let blocked = server.open_session("blocked");
        let waiting = tokio::spawn({
            let server = server.clone();
            async move { run(&server, blocked, "BEGIN IMMEDIATE").await }
        });
        tokio::task::yield_now().await;

        let limit = Duration::from_millis(50);
        let response = server.handle(check, wait_for_sessions(limit)).await;

        let Response::CheckFailed(cause) = response else {
            panic!("the wait gave {response:?}");
        };
        let sessions = "2 of the sessions of the stopped commands did not end in 50ms: \
                        2:writer conn:0, 3:blocked conn:1";
        assert_eq!(cause, sessions);
        // The server wrote the first report to its output. The second
        // report shows what the first one had.
        let report = server.sql_logger.failure_report("test", "a cause").unwrap();
        for line in [
            format!(" -- the server found a failure; -- [session:1:check] {cause}\n"),
            " BEGIN IMMEDIATE; -- [session:2:writer conn:0] OK []\n".to_string(),
            " BEGIN IMMEDIATE; -- [session:3:blocked conn:1] started after #".to_string(),
        ] {
            assert!(report.contains(&line), "`{line}` is not in:\n{report}");
        }

        // The wait completes when the two sessions end.
        server.close_session(writer).await;
        waiting.await.unwrap().unwrap();
        server.close_session(blocked).await;
        let response = server.handle(check, wait_for_sessions(limit)).await;
        assert!(matches!(response, Response::Done), "{response:?}");
    }

    #[tokio::test]
    async fn the_end_of_a_session_counts_for_each_state_of_the_session() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let check = server.open_session("check");
        // A session with no connection, a session with a connection, a
        // session with an open transaction, and a session whose connection
        // went away with a close of the database.
        let idle = server.open_session("idle");
        let reader = server.open_session("reader");
        run(&server, reader, "SELECT 1").await.unwrap();
        let reset = server.open_session("reset");
        run(&server, reset, "BEGIN").await.unwrap();
        let response = server.handle(check, Request::Reopen).await;
        assert!(matches!(response, Response::Done), "{response:?}");
        let writer = server.open_session("writer");
        run(&server, writer, "BEGIN IMMEDIATE").await.unwrap();

        for session in [idle, reader, reset, writer] {
            let response = server
                .handle(check, wait_for_sessions(Duration::ZERO))
                .await;
            assert!(matches!(response, Response::CheckFailed(_)), "{response:?}");
            server.close_session(session).await;
        }
        let response = server
            .handle(check, wait_for_sessions(Duration::ZERO))
            .await;
        assert!(matches!(response, Response::Done), "{response:?}");
    }

    #[test]
    fn the_server_refuses_a_database_that_goes_away_when_it_closes() {
        for name in [":memory:", "file::memory:"] {
            let Err(error) = Server::new(name.to_string(), false) else {
                panic!("the server took the name {name}");
            };
            assert!(error.to_string().contains("--vfs memory"), "{error}");
        }
    }

    #[tokio::test]
    async fn a_busy_timeout_near_the_largest_number_is_a_valid_option() {
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db").to_str().unwrap().to_string();
        let server = Server::new(db_file, false).unwrap();
        let session = server.open_session("check");
        let busy_timeout = &server.busy_timeout_ms;
        busy_timeout.store(u64::MAX, super::Ordering::Relaxed);
        let _old = server.start_statement("7:old", "SELECT 1");

        let request = Request::LongStatements { margin_ms: 30_000 };
        let response = server.handle(session, request).await;

        assert!(
            matches!(&response, Response::Running(statements) if statements.is_empty()),
            "{response:?}"
        );
    }

    #[tokio::test]
    async fn a_long_statement_runs_for_longer_than_the_busy_timeout_and_the_margin() {
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db").to_str().unwrap().to_string();
        let server = Server::new(db_file, false).unwrap();
        let session = server.open_session("check");
        let long = |margin_ms: u64| {
            let server = server.clone();
            async move {
                let request = Request::LongStatements { margin_ms };
                match server.handle(session, request).await {
                    Response::Running(statements) => statements,
                    response => panic!("the server gave {response:?}"),
                }
            }
        };
        let old = server.start_statement("7:old", "SELECT 1");
        tokio::time::sleep(Duration::from_millis(600)).await;
        let _new = server.start_statement("8:new", "SELECT 2");
        let old_line = "SELECT 1; -- [session:7:old] started after #1";

        // Before the setup, the server has no busy timeout.
        assert_eq!(long(300).await, [old_line]);
        assert_eq!(long(60_000).await, Vec::<String>::new());
        let sql_log = std::fs::read_to_string(dir.path().join("test.db.sql")).unwrap();
        let looks: Vec<&str> = sql_log.lines().skip(1).collect();
        let step = "-- look for statements that run for a long time; -- [session:0:check] OK";
        assert_eq!(
            looks,
            [format!("{step} [\"{old_line}\"]"), format!("{step} []")]
        );

        // The setup of this test has a busy timeout of 60 s. A statement
        // that waits for a lock can run for that time, so the statement
        // that runs for 600 ms does not run for a long time.
        let mut setup = setup_of_table(TxMode::SQLite, None);
        setup.workload.busy_timeout_ms = 60_000;
        let response = server.handle(session, Request::Setup(setup)).await;
        assert!(matches!(response, Response::Done), "{response:?}");
        assert_eq!(long(300).await, Vec::<String>::new());
        drop(old);
    }

    #[tokio::test]
    async fn a_long_statement_that_does_not_end_fails_the_wait_and_the_report_has_it() {
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db").to_str().unwrap().to_string();
        let server = Server::new(db_file, false).unwrap();
        let session = server.open_session("check");
        let wait = |limit_ms: u64| Request::LongStatementsEnd {
            margin_ms: 300,
            limit_ms,
        };
        let old = server.start_statement("7:old", "SELECT 1");
        tokio::time::sleep(Duration::from_millis(600)).await;
        // This statement did not run for a long time, so the wait does not
        // need its end.
        let _new = server.start_statement("8:new", "SELECT 2");

        let response = server.handle(session, wait(100)).await;

        let Response::CheckFailed(cause) = response else {
            panic!("the wait gave {response:?}");
        };
        let statement = "1 statements did not end in 100ms while the faults were stopped: \
                         SELECT 1; -- [session:7:old] started after #1";
        assert_eq!(cause, statement);
        // The server wrote the first report to its output. The second
        // report shows what the first one had.
        let report = server.sql_logger.failure_report("test", "a cause").unwrap();
        let failure = format!(" -- the server found a failure; -- [session:0:check] {cause}\n");
        assert!(report.contains(&failure), "{report}");

        // The wait completes when the statement ends, and not at the limit.
        let pause = Duration::from_millis(100);
        let ending = async {
            tokio::time::sleep(pause).await;
            drop(old);
        };
        let limit = Duration::from_secs(30);
        let start = Instant::now();
        let waiting = server.handle(session, wait(limit.as_millis() as u64));
        let (response, ()) = tokio::join!(waiting, ending);
        assert!(matches!(response, Response::Done), "{response:?}");
        let waited = start.elapsed();
        assert!(pause <= waited && waited < limit / 2, "{waited:?}");
    }

    #[tokio::test]
    async fn a_request_that_closes_the_database_shows_as_a_statement_that_runs() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let writer = server.open_session("writer");
        run(&server, writer, "BEGIN IMMEDIATE").await.unwrap();
        // This statement waits for the lock of the writer, and the reopen
        // waits for the end of this statement.
        let blocked = server.open_session("blocked");
        let waiting = tokio::spawn({
            let server = server.clone();
            async move { run(&server, blocked, "BEGIN IMMEDIATE").await }
        });
        tokio::task::yield_now().await;
        let reopen = server.open_session("reopen");
        let reopening = tokio::spawn({
            let server = server.clone();
            async move { server.handle(reopen, Request::Reopen).await }
        });
        tokio::task::yield_now().await;

        let running = server.sql_logger.running();
        let step = "-- open the database again; -- [session:3:reopen] started after #";
        assert!(
            running.iter().any(|line| line.starts_with(step)),
            "{running:?}"
        );

        // The reopen starts when the statement of `blocked` ends, which is
        // at the busy timeout.
        let error = waiting.await.unwrap().unwrap_err();
        assert_eq!(error, ErrorKind::Busy);
        let response = reopening.await.unwrap();
        assert!(matches!(response, Response::Done), "{response:?}");
        assert!(server.sql_logger.running().is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_open_of_the_database_shows_as_a_statement_that_runs() {
        let dir = tempfile::tempdir().unwrap();
        drop(server_with_table(dir.path(), TxMode::SQLite, None, true).await);
        // This server is a new process. Its first statement opens the
        // database.
        let db_file = dir.path().join("test.db").to_str().unwrap().to_string();
        let server = Server::new(db_file, true).unwrap();
        let session = server.open_session("first");

        // The open makes a connection, and it waits for this lock to do so.
        let connecting = server.connecting.lock().unwrap();
        let opening = tokio::spawn({
            let server = server.clone();
            async move { run(&server, session, "SELECT 1").await }
        });
        let step = "-- open the database; -- [session:server] started after #";
        let shown = (0..500).any(|_| {
            std::thread::sleep(Duration::from_millis(10));
            let running = server.sql_logger.running();
            running.iter().any(|line| line.starts_with(step))
        });
        drop(connecting);
        assert!(shown);

        opening.await.unwrap().unwrap();
        assert!(server.sql_logger.running().is_empty());
    }

    /// The calls that the server made to the library of
    /// `the_server_arms_the_fault_library_only_while_no_command_stopped_the_faults`.
    static FAULT_CALLS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

    unsafe extern "C" fn arm(kind: std::ffi::c_int, count: u32, _seed: u64) {
        let call = format!("arm kind {kind} for {count} calls");
        FAULT_CALLS.lock().unwrap().push(call);
    }

    unsafe extern "C" fn disarm() {
        FAULT_CALLS.lock().unwrap().push("disarm".to_string());
    }

    unsafe extern "C" fn injected() -> u64 {
        0
    }

    #[tokio::test]
    async fn the_server_arms_the_fault_library_only_while_no_command_stopped_the_faults() {
        let calls = || std::mem::take(&mut *FAULT_CALLS.lock().unwrap());
        let faults = |kind, count| Request::Faults {
            kind,
            count,
            seed: 7,
        };
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db").to_str().unwrap().to_string();
        let library = FaultLibrary::fake(arm, disarm, injected);
        let server = Server::with_fault_library(db_file, false, Some(library)).unwrap();
        let fault = server.open_session("fault");
        // The server has no database, so no backend uses the faults.
        let response = server.handle(fault, faults(FaultKind::IoError, 2)).await;
        assert!(matches!(response, Response::NotSetUp), "{response:?}");
        let setup = Request::Setup(setup_of_table(TxMode::SQLite, None));
        let response = server.handle(fault, setup).await;
        assert!(matches!(response, Response::Done), "{response:?}");

        for (kind, call) in [
            (FaultKind::ShortWrite, "arm kind 0 for 3 calls"),
            (FaultKind::NoSpace, "arm kind 1 for 3 calls"),
            (FaultKind::IoError, "arm kind 2 for 3 calls"),
        ] {
            let response = server.handle(fault, faults(kind, 3)).await;
            assert!(matches!(response, Response::Done), "{response:?}");
            assert_eq!(calls(), [call]);
        }

        // A command that examines the database stops the faults. The
        // server removes the faults that wait, and it arms no fault while
        // the session of that command is open.
        let check = server.open_session("check");
        let response = server.handle(check, Request::StopFaults).await;
        assert!(matches!(response, Response::Done), "{response:?}");
        assert_eq!(calls(), ["disarm"]);
        let response = server.handle(fault, faults(FaultKind::IoError, 2)).await;
        assert!(matches!(response, Response::Done), "{response:?}");
        assert_eq!(calls(), Vec::<String>::new());

        // The end of that session permits the faults again. The command
        // sends no request for this, so a command that the driver stops
        // cannot leave the faults off.
        server.close_session(check).await;
        let response = server.handle(fault, faults(FaultKind::IoError, 2)).await;
        assert!(matches!(response, Response::Done), "{response:?}");
        assert_eq!(calls(), ["arm kind 2 for 2 calls"]);

        // A memory backend does not call the C library, so a fault for it
        // can fail only a call that the server makes for a file of its own.
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db").to_str().unwrap().to_string();
        let server = Server::with_fault_library(db_file, false, Some(library)).unwrap();
        let fault = server.open_session("fault");
        let setup = Request::Setup(setup_of_table(TxMode::SQLite, Some("memory")));
        let response = server.handle(fault, setup).await;
        assert!(matches!(response, Response::Done), "{response:?}");
        let response = server.handle(fault, faults(FaultKind::IoError, 2)).await;
        assert!(matches!(response, Response::Done), "{response:?}");
        assert_eq!(calls(), Vec::<String>::new());
    }

    #[tokio::test]
    async fn a_server_process_without_the_fault_library_refuses_a_fault() {
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db").to_str().unwrap().to_string();
        let server = Server::with_fault_library(db_file, false, None).unwrap();
        let session = server.open_session("fault");
        let request = Request::Faults {
            kind: FaultKind::ShortWrite,
            count: 1,
            seed: 7,
        };
        let response = server.handle(session, request).await;
        assert!(
            matches!(&response, Response::Refused(cause) if cause.contains("LD_PRELOAD")),
            "{response:?}"
        );
        // A command that examines the database runs with each server.
        let response = server.handle(session, Request::StopFaults).await;
        assert!(matches!(response, Response::Done), "{response:?}");
    }

    #[tokio::test]
    async fn a_session_that_closes_rolls_back_its_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let writer = server.open_session("writer");
        run(&server, writer, "BEGIN").await.unwrap();
        run(&server, writer, "INSERT INTO t (value) VALUES (1)")
            .await
            .unwrap();

        server.close_session(writer).await;

        let reader = server.open_session("reader");
        assert_eq!(values(&server, reader).await, Vec::<Vec<Value>>::new());
        // The write lock of the transaction is gone too.
        run(&server, reader, "INSERT INTO t (value) VALUES (2)")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_session_continues_with_the_connection_of_an_earlier_session() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let first = server.open_session("first");
        // The cache size is a setting of one connection.
        run(&server, first, "PRAGMA cache_size = 777")
            .await
            .unwrap();
        server.close_session(first).await;

        // A session that does not ask gets a new connection.
        let second = server.open_session("second");
        assert_ne!(cache_size(&server, second).await, 777);

        let third = server.open_session("third");
        let response = server
            .handle(third, Request::KeptConnection { choice: 5 })
            .await;
        assert!(matches!(response, Response::Done), "{response:?}");
        assert_eq!(cache_size(&server, third).await, 777);

        // The server gave its only kept connection to the third session.
        let fourth = server.open_session("fourth");
        server
            .handle(fourth, Request::KeptConnection { choice: 5 })
            .await;
        assert_ne!(cache_size(&server, fourth).await, 777);

        let sql_log = std::fs::read_to_string(dir.path().join("test.db.sql")).unwrap();
        // The log shows that the two sessions used the same connection.
        assert!(sql_log.contains("[session:1:first conn:0]"), "{sql_log}");
        assert!(sql_log.contains("[session:3:third conn:0]"), "{sql_log}");
    }

    #[tokio::test]
    async fn a_kept_connection_has_no_open_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let writer = server.open_session("writer");
        run(&server, writer, "PRAGMA cache_size = 777")
            .await
            .unwrap();
        run(&server, writer, "BEGIN").await.unwrap();
        run(&server, writer, "INSERT INTO t (value) VALUES (1)")
            .await
            .unwrap();
        server.close_session(writer).await;

        let next = server.open_session("next");
        server
            .handle(next, Request::KeptConnection { choice: 0 })
            .await;
        assert_eq!(cache_size(&server, next).await, 777);
        assert_eq!(values(&server, next).await, Vec::<Vec<Value>>::new());
        // A connection that has an open transaction refuses this statement.
        run(&server, next, "BEGIN").await.unwrap();
    }

    #[tokio::test]
    async fn a_close_of_the_database_closes_the_kept_connections() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let first = server.open_session("first");
        run(&server, first, "PRAGMA cache_size = 777")
            .await
            .unwrap();
        server.close_session(first).await;
        assert_eq!(kept_connections(&server).await, vec![0]);

        let closer = server.open_session("closer");
        let response = server.handle(closer, Request::Reopen).await;
        assert!(matches!(response, Response::Done), "{response:?}");
        assert_eq!(kept_connections(&server).await, Vec::<u64>::new());

        let next = server.open_session("next");
        server
            .handle(next, Request::KeptConnection { choice: 0 })
            .await;
        assert_ne!(cache_size(&server, next).await, 777);
    }

    #[tokio::test]
    async fn the_server_keeps_a_limited_number_of_connections() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let sessions: Vec<SessionId> = (0..super::MAX_KEPT_CONNECTIONS + 2)
            .map(|number| server.open_session(&format!("session-{number}")))
            .collect();
        for session in &sessions {
            run(&server, *session, "SELECT 1").await.unwrap();
        }
        for session in &sessions {
            server.close_session(*session).await;
        }

        // The server closed the two connections that waited longest.
        let newest: Vec<u64> = (2..sessions.len() as u64).collect();
        assert_eq!(kept_connections(&server).await, newest);
    }

    #[tokio::test]
    async fn a_session_selects_the_kept_connection_that_it_gets() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let sessions: Vec<SessionId> = (0..3)
            .map(|number| server.open_session(&format!("session-{number}")))
            .collect();
        for (session, cache_size) in sessions.iter().zip([700, 701, 702]) {
            let sql = format!("PRAGMA cache_size = {cache_size}");
            run(&server, *session, &sql).await.unwrap();
        }
        for session in &sessions {
            server.close_session(*session).await;
        }

        // The choice is a position in the queue of the kept connections. A
        // choice that is too large starts again at the first connection.
        for (choice, cache_size_of_choice) in [(1, 701), (5, 702), (0, 700)] {
            let session = server.open_session("next");
            server
                .handle(session, Request::KeptConnection { choice })
                .await;
            assert_eq!(cache_size(&server, session).await, cache_size_of_choice);
        }
    }

    #[tokio::test]
    async fn a_reopen_ends_the_transactions_of_the_other_sessions() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let writer = server.open_session("writer");
        run(&server, writer, "INSERT INTO t (value) VALUES (1)")
            .await
            .unwrap();
        run(&server, writer, "BEGIN").await.unwrap();
        run(&server, writer, "INSERT INTO t (value) VALUES (2)")
            .await
            .unwrap();
        let other = server.open_session("other");

        let response = server.handle(other, Request::Reopen).await;
        assert!(matches!(response, Response::Done), "{response:?}");

        // The writer learns one time that its transaction is gone.
        assert_eq!(
            run(&server, writer, "INSERT INTO t (value) VALUES (3)").await,
            Err(ErrorKind::SessionReset)
        );
        assert_eq!(values(&server, writer).await, vec![vec![Value::Integer(1)]]);
        // The session that asked for the reopen gets no error.
        assert_eq!(values(&server, other).await, vec![vec![Value::Integer(1)]]);
    }

    #[tokio::test]
    async fn a_memory_database_keeps_its_rows_after_a_reopen() {
        for vfs in ["memory", "memory_yield"] {
            let dir = tempfile::tempdir().unwrap();
            let server = server_with_table(dir.path(), TxMode::SQLite, Some(vfs), false).await;
            let session = server.open_session("writer");
            run(&server, session, "INSERT INTO t (value) VALUES (1)")
                .await
                .unwrap();

            let response = server.handle(session, Request::Reopen).await;
            assert!(matches!(response, Response::Done), "{vfs}: {response:?}");

            assert_eq!(
                values(&server, session).await,
                vec![vec![Value::Integer(1)]],
                "{vfs}"
            );
            // SQLite cannot read files that are in the memory of Turso.
            let response = server.handle(session, Request::SqliteIntegrityCheck).await;
            assert!(
                matches!(response, Response::SqliteCheck(SqliteCheck::Skipped(_))),
                "{vfs}: {response:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_mode_switch_keeps_the_rows() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let session = server.open_session("writer");
        run(&server, session, "INSERT INTO t (value) VALUES (1)")
            .await
            .unwrap();

        for (tx_mode, journal_mode) in [(TxMode::Concurrent, "mvcc"), (TxMode::SQLite, "wal")] {
            let request = Request::SwitchMode { tx_mode, vfs: None };
            let response = server.handle(session, request).await;
            assert!(matches!(response, Response::Done), "{response:?}");

            assert_eq!(
                run(&server, session, "PRAGMA journal_mode").await.unwrap(),
                vec![vec![Value::Text(journal_mode.to_string())]]
            );
            assert_eq!(
                values(&server, session).await,
                vec![vec![Value::Integer(1)]]
            );
            let Response::Workload(workload) = server.handle(session, Request::Describe).await
            else {
                panic!("the server has a workload");
            };
            assert_eq!(workload.tx_mode, tx_mode);
        }
    }

    #[tokio::test]
    async fn a_mode_switch_stops_the_sessions_that_started_before_it() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        // The command of this session has the workload of the WAL mode. The
        // session ran no statement, so it has no connection.
        let early = server.open_session("early");
        let switch = server.open_session("switch");

        let request = Request::SwitchMode {
            tx_mode: TxMode::Concurrent,
            vfs: None,
        };
        let response = server.handle(switch, request).await;
        assert!(matches!(response, Response::Done), "{response:?}");

        // A statement for the WAL mode must not run in the MVCC mode.
        assert_eq!(
            run(&server, early, "SELECT 1").await,
            Err(ErrorKind::SessionReset)
        );
        // The session that asked for the change continues.
        assert_eq!(
            run(&server, switch, "PRAGMA journal_mode").await.unwrap(),
            vec![vec![Value::Text("mvcc".to_string())]]
        );
    }

    #[tokio::test]
    async fn a_memory_database_cannot_change_its_backend() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, Some("memory"), false).await;
        let session = server.open_session("switch");
        let request = Request::SwitchMode {
            tx_mode: TxMode::SQLite,
            vfs: None,
        };
        let response = server.handle(session, request).await;
        assert!(matches!(response, Response::Refused(_)), "{response:?}");
    }

    #[tokio::test]
    async fn the_server_refuses_a_setup_with_a_backend_that_it_does_not_have() {
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db").to_str().unwrap().to_string();
        let server = Server::new(db_file, true).unwrap();
        let session = server.open_session("setup");

        let request = Request::Setup(setup_of_table(TxMode::SQLite, Some("no_such_backend")));
        let response = server.handle(session, request).await;
        assert!(
            matches!(&response, Response::Refused(cause) if cause.contains("no such VFS: no_such_backend")),
            "{response:?}"
        );

        // The server has no database, so a correct setup succeeds.
        let request = Request::Setup(setup_of_table(TxMode::SQLite, None));
        let response = server.handle(session, request).await;
        assert!(matches!(response, Response::Done), "{response:?}");
    }

    #[tokio::test]
    async fn a_switch_to_a_backend_that_the_server_does_not_have_keeps_the_database() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, true).await;
        let session = server.open_session("switch");

        let request = Request::SwitchMode {
            tx_mode: TxMode::Concurrent,
            vfs: Some("no_such_backend".to_string()),
        };
        let response = server.handle(session, request).await;
        assert!(
            matches!(&response, Response::Refused(cause) if cause.contains("no such VFS: no_such_backend")),
            "{response:?}"
        );

        // The server continues with its database.
        assert_eq!(
            run(&server, session, "SELECT count(*) FROM t")
                .await
                .unwrap(),
            vec![vec![Value::Integer(0)]]
        );
        // A new server process must not get the backend that the server
        // refused.
        let saved = super::load_setup(&server.db_file).unwrap().unwrap();
        assert_eq!(saved.workload.vfs, None);
        assert_eq!(saved.workload.tx_mode, TxMode::SQLite);
    }

    #[tokio::test]
    async fn the_sqlite_check_reads_a_database_in_mvcc_mode() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::Concurrent, None, false).await;
        let session = server.open_session("writer");
        run(&server, session, "INSERT INTO t (value) VALUES (1)")
            .await
            .unwrap();

        let response = server.handle(session, Request::SqliteIntegrityCheck).await;
        assert!(
            matches!(response, Response::SqliteCheck(SqliteCheck::Passed)),
            "{response:?}"
        );

        let sql_log = std::fs::read_to_string(dir.path().join("test.db.sql")).unwrap();
        assert!(
            sql_log.contains("PRAGMA journal_mode = wal; -- [session:copy] OK"),
            "{sql_log}"
        );
        // The database of the workload stays in MVCC mode.
        assert_eq!(
            run(&server, session, "PRAGMA journal_mode").await.unwrap(),
            vec![vec![Value::Text("mvcc".to_string())]]
        );
        assert_eq!(
            values(&server, session).await,
            vec![vec![Value::Integer(1)]]
        );
    }

    #[tokio::test]
    async fn the_connection_to_the_copy_gets_an_error_for_a_failed_fsync() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::Concurrent, None, false).await;
        let session = server.open_session("check");

        let response = server.handle(session, Request::SqliteIntegrityCheck).await;
        assert!(
            matches!(response, Response::SqliteCheck(SqliteCheck::Passed)),
            "{response:?}"
        );

        // The setting comes before the first write of the connection.
        let sql_log = std::fs::read_to_string(dir.path().join("test.db.sql")).unwrap();
        let setting = sql_log.find("PRAGMA data_sync_retry = 1; -- [session:copy] OK");
        let first_write = sql_log.find("PRAGMA journal_mode = wal; -- [session:copy] OK");
        assert!(setting.is_some() && setting < first_write, "{sql_log}");
    }

    #[tokio::test]
    async fn the_sqlite_check_reads_a_file_that_does_not_have_the_mode_of_the_workload() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::Concurrent, None, false).await;
        let session = server.open_session("writer");
        run(&server, session, "INSERT INTO t (value) VALUES (1)")
            .await
            .unwrap();
        // The state after a change to the WAL mode that failed: the server
        // has the new mode, and the file has the MVCC mode until the server
        // opens the database again.
        {
            let mut store = server.gate.write().await;
            server.close_database(&mut store, session);
            store.setup.as_mut().unwrap().workload.tx_mode = TxMode::SQLite;
        }

        let response = server.handle(session, Request::SqliteIntegrityCheck).await;

        assert!(
            matches!(response, Response::SqliteCheck(SqliteCheck::Passed)),
            "{response:?}"
        );
    }

    #[tokio::test]
    async fn the_copy_for_sqlite_has_the_rows_of_the_mvcc_log() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::Concurrent, None, false).await;
        let session = server.open_session("writer");
        run(&server, session, "INSERT INTO t (value) VALUES (7)")
            .await
            .unwrap();
        let workload = {
            let mut store = server.gate.write().await;
            server.close_database(&mut store, session);
            store.workload().cloned().unwrap()
        };
        // The row is only in the MVCC log, because no checkpoint ran.
        let log = std::fs::metadata(dir.path().join("test.db-log")).unwrap();
        assert!(log.len() > 0);
        let copies = tempfile::tempdir().unwrap();

        let copy = server
            .copy_for_sqlite(&workload, copies.path())
            .await
            .unwrap();

        let sqlite = rusqlite::Connection::open(copy).unwrap();
        let value: i64 = sqlite
            .query_row("SELECT value FROM t", [], |row| row.get(0))
            .unwrap();
        assert_eq!(value, 7);
    }

    #[tokio::test]
    async fn the_sqlite_check_does_not_change_the_files_of_the_database() {
        for tx_mode in [TxMode::SQLite, TxMode::Concurrent] {
            let dir = tempfile::tempdir().unwrap();
            let server = server_with_table(dir.path(), tx_mode, None, false).await;
            let session = server.open_session("writer");
            run(&server, session, "INSERT INTO t (value) VALUES (1)")
                .await
                .unwrap();
            // Turso writes no file of a closed database, so each change
            // after this close is a change that the check made.
            {
                let mut store = server.gate.write().await;
                server.close_database(&mut store, session);
            }
            let before = database_files(dir.path());

            let response = server.handle(session, Request::SqliteIntegrityCheck).await;

            assert!(
                matches!(response, Response::SqliteCheck(SqliteCheck::Passed)),
                "{tx_mode:?}: {response:?}"
            );
            let after = database_files(dir.path());
            for ((name, before), (_, after)) in before.iter().zip(&after) {
                assert!(
                    before == after,
                    "{tx_mode:?}: the check changed {name}: {:?} bytes before, {:?} bytes after",
                    before.as_ref().map(Vec::len),
                    after.as_ref().map(Vec::len)
                );
            }
        }
    }

    #[tokio::test]
    async fn a_database_that_the_server_cannot_copy_is_a_storage_error() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let session = server.open_session("check");
        std::fs::remove_file(dir.path().join("test.db")).unwrap();

        let response = server.handle(session, Request::SqliteIntegrityCheck).await;

        // An injected IO error stops the copy as a file that is not there
        // does. Thus only the check after the faults reports it.
        let Response::Failed(error) = response else {
            panic!("the check gave {response:?}");
        };
        assert_eq!(error.kind, ErrorKind::Storage, "{error:?}");
    }

    #[tokio::test]
    async fn the_sqlite_check_reports_damage_in_the_bytes_of_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let session = server.open_session("check");
        run(
            &server,
            session,
            "INSERT INTO t (value) SELECT value FROM generate_series(1, 2000)",
        )
        .await
        .unwrap();
        // A checkpoint in this mode removes the frames of the WAL, so the
        // file of the database has all the pages.
        run(&server, session, "PRAGMA wal_checkpoint(TRUNCATE)")
            .await
            .unwrap();
        let response = server.handle(session, Request::Reopen).await;
        assert!(matches!(response, Response::Done), "{response:?}");

        // Fill each page after the first two pages with bytes that are not a
        // page of a database.
        let db_file = dir.path().join("test.db");
        let mut bytes = std::fs::read(&db_file).unwrap();
        assert!(bytes.len() > 4 * 4096, "{} bytes", bytes.len());
        bytes[2 * 4096..].fill(0xAB);
        std::fs::write(&db_file, bytes).unwrap();

        let response = server.handle(session, Request::SqliteIntegrityCheck).await;

        assert!(
            matches!(response, Response::CheckFailed(_) | Response::Failed(_)),
            "{response:?}"
        );
        if let Response::Failed(error) = &response {
            assert_eq!(error.kind, ErrorKind::Other, "{error:?}");
        }
        let sql_log = std::fs::read_to_string(dir.path().join("test.db.sql")).unwrap();
        assert!(
            sql_log.contains("-- SQLite: PRAGMA integrity_check of a copy"),
            "{sql_log}"
        );
    }

    #[tokio::test]
    async fn a_new_server_continues_with_the_database_of_an_earlier_server() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::Concurrent, None, true).await;
        let session = server.open_session("writer");
        run(&server, session, "INSERT INTO t (value) VALUES (1)")
            .await
            .unwrap();
        // A real server process stops without a close. The test must release
        // the database, because the two servers are in one process.
        let response = server.handle(session, Request::Reopen).await;
        assert!(matches!(response, Response::Done), "{response:?}");
        server.close_session(session).await;
        let db_file = server.db_file.clone();
        server.gate.write().await.close();
        drop(server);

        let server = Server::new(db_file, true).unwrap();
        let session = server.open_session("reader");
        let Response::Workload(workload) = server.handle(session, Request::Describe).await else {
            panic!("the new server has the workload of the earlier server");
        };
        assert_eq!(workload.tx_mode, TxMode::Concurrent);
        assert_eq!(
            values(&server, session).await,
            vec![vec![Value::Integer(1)]]
        );
        // The two processes number their sessions and their connections
        // from 0. The log shows where the lines of each process start.
        let sql_log = std::fs::read_to_string(dir.path().join("test.db.sql")).unwrap();
        let starts = sql_log.matches("-- the server process starts;").count();
        assert_eq!(starts, 2, "{sql_log}");
    }

    #[tokio::test]
    async fn a_new_server_makes_a_memory_database_again() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, Some("memory"), true).await;
        let session = server.open_session("writer");
        run(&server, session, "INSERT INTO t (value) VALUES (1)")
            .await
            .unwrap();
        server.close_session(session).await;
        let db_file = server.db_file.clone();
        server.gate.write().await.close();
        drop(server);

        // The rows were in the memory of the first server. The new server
        // has the table again, so the test commands continue to work.
        let server = Server::new(db_file, true).unwrap();
        let session = server.open_session("reader");
        assert_eq!(values(&server, session).await, Vec::<Vec<Value>>::new());
        run(&server, session, "INSERT INTO t (value) VALUES (2)")
            .await
            .unwrap();
        assert_eq!(
            values(&server, session).await,
            vec![vec![Value::Integer(2)]]
        );
    }

    #[tokio::test]
    async fn a_request_does_not_stop_a_server_that_started_a_short_time_ago() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, true).await;
        let session = server.open_session("crash");

        // This server started some milliseconds ago. A server that accepts
        // the request stops its process, which is the process of this test.
        let request = Request::Crash {
            min_uptime_secs: 3600,
        };
        let response = server.handle(session, request).await;
        assert!(matches!(response, Response::Done), "{response:?}");
        run(&server, session, "INSERT INTO t (value) VALUES (1)")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_setup_that_the_server_cannot_save_fails() {
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db").to_str().unwrap().to_string();
        block_the_save_of_the_setup(&db_file);
        let server = Server::new(db_file, true).unwrap();
        let session = server.open_session("setup");

        let request = Request::Setup(setup_of_table(TxMode::SQLite, None));
        let response = server.handle(session, request).await;
        let Response::Failed(error) = response else {
            panic!("the setup gave {response:?}");
        };
        assert_eq!(error.kind, ErrorKind::Storage);
        // A new server process finds no database, and this process agrees.
        let response = server.handle(session, Request::Describe).await;
        assert!(matches!(response, Response::NotSetUp), "{response:?}");
    }

    #[tokio::test]
    async fn a_mode_switch_that_the_server_cannot_save_fails() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, true).await;
        let session = server.open_session("switch");
        block_the_save_of_the_setup(&server.db_file);

        let request = Request::SwitchMode {
            tx_mode: TxMode::Concurrent,
            vfs: None,
        };
        let response = server.handle(session, request).await;
        let Response::Failed(error) = response else {
            panic!("the mode switch gave {response:?}");
        };
        assert_eq!(error.kind, ErrorKind::Storage);
        // A new server process continues with the old mode, and this process
        // agrees.
        assert_eq!(
            run(&server, session, "PRAGMA journal_mode").await.unwrap(),
            vec![vec![Value::Text("wal".to_string())]]
        );
    }

    #[test]
    fn a_server_does_not_start_if_it_cannot_read_a_saved_setup() {
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db").to_str().unwrap().to_string();
        let setup_file = super::setup_path(&db_file);

        // A server that starts without the database of the earlier process
        // hides that database from the checks.
        std::fs::write(&setup_file, "not a setup").unwrap();
        assert!(Server::new(db_file.clone(), true).is_err());
        std::fs::remove_file(&setup_file).unwrap();
        std::fs::create_dir(&setup_file).unwrap();
        assert!(Server::new(db_file.clone(), true).is_err());

        std::fs::remove_dir(&setup_file).unwrap();
        assert!(Server::new(db_file, true).is_ok());
    }

    #[tokio::test]
    async fn a_server_that_is_not_durable_starts_without_a_database() {
        let dir = tempfile::tempdir().unwrap();
        // The first server saves its setup, so the second server has a
        // setup that it must not read.
        let server = server_with_table(dir.path(), TxMode::SQLite, None, true).await;
        let db_file = server.db_file.clone();
        assert!(super::setup_path(&db_file).exists());
        server.gate.write().await.close();
        drop(server);

        let server = Server::new(db_file, false).unwrap();
        let session = server.open_session("reader");
        let response = server.handle(session, Request::Describe).await;
        assert!(matches!(response, Response::NotSetUp), "{response:?}");
    }

    /// Give the numbers of the connections that the server keeps.
    async fn kept_connections(server: &Server) -> Vec<u64> {
        let store = server.gate.read().await;
        let kept = store.kept.lock().unwrap();
        kept.iter().map(|conn| conn.number).collect()
    }

    async fn cache_size(server: &Server, session: SessionId) -> i64 {
        let rows = run(server, session, "PRAGMA cache_size").await.unwrap();
        match rows.as_slice() {
            [row] => *row[0].as_integer().unwrap(),
            rows => panic!("the cache size has the rows {rows:?}"),
        }
    }

    async fn values(server: &Server, session: SessionId) -> Vec<Vec<Value>> {
        run(server, session, "SELECT value FROM t ORDER BY value")
            .await
            .unwrap()
    }

    /// Give the request that waits at most `limit` for the end of the other
    /// sessions.
    fn wait_for_sessions(limit: Duration) -> Request {
        Request::OtherSessionsEnd {
            limit_ms: limit.as_millis() as u64,
        }
    }

    /// Run a statement and give its rows, or the kind of its error.
    async fn run(
        server: &Server,
        session: SessionId,
        sql: &str,
    ) -> Result<Vec<Vec<Value>>, ErrorKind> {
        let rows = server.query(session, sql).await;
        rows.map_err(|error| error.kind)
    }

    /// Give the contents of the database file, of its WAL and of its MVCC
    /// log. A file that is not there has no contents.
    fn database_files(dir: &Path) -> Vec<(&'static str, Option<Vec<u8>>)> {
        ["test.db", "test.db-wal", "test.db-log"]
            .into_iter()
            .map(|name| (name, std::fs::read(dir.join(name)).ok()))
            .collect()
    }

    /// Make a server that has a database with the table `t`.
    async fn server_with_table(
        dir: &Path,
        tx_mode: TxMode,
        vfs: Option<&str>,
        durable: bool,
    ) -> Arc<Server> {
        let db_file = dir.join("test.db").to_str().unwrap().to_string();
        let server = Server::new(db_file, durable).unwrap();
        let session = server.open_session("setup");
        let request = Request::Setup(setup_of_table(tx_mode, vfs));
        let response = server.handle(session, request).await;
        assert!(matches!(response, Response::Done), "{response:?}");
        server.close_session(session).await;
        server
    }

    fn setup_of_table(tx_mode: TxMode, vfs: Option<&str>) -> Setup {
        Setup {
            workload: Workload {
                tx_mode,
                vfs: vfs.map(str::to_string),
                schema: Arc::new(Schema::Tables(Vec::new())),
                busy_timeout_ms: 1000,
                triggers: false,
            },
            page_size: Some(4096),
            ddl: vec!["CREATE TABLE t (id INTEGER PRIMARY KEY, value INTEGER)".to_string()],
        }
    }

    /// Make each later save of the setup fail. The server writes the setup
    /// to a temporary file first, and a directory has the name of that file.
    fn block_the_save_of_the_setup(db_file: &str) {
        std::fs::create_dir(super::setup_path(db_file).with_extension("json.tmp")).unwrap();
    }
}
