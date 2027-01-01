//! The messages between a test command and the stress server.
//!
//! The local mode gives a [`Request`] to the server as a Rust value. Over TCP,
//! each message is one line of JSON.

use std::fmt;
// The schema does not change after the setup, so the tasks of a Shuttle run
// do not need a pointer that Shuttle tracks.
use std::sync::Arc;

use serde::{Deserialize, Serialize};

/// Transaction mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum, Serialize, Deserialize)]
#[clap(rename_all = "lowercase")]
pub(crate) enum TxMode {
    /// SQLite transaction mode with single-writer, multiple-reader semantics.
    SQLite,
    /// Concurrent transaction mode with multiple-writer, multiple-reader semantics.
    Concurrent,
}

impl fmt::Display for TxMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TxMode::SQLite => write!(f, "sqlite"),
            TxMode::Concurrent => write!(f, "concurrent"),
        }
    }
}

impl TxMode {
    /// The value of `PRAGMA journal_mode` that selects this mode.
    pub(crate) fn journal_mode(self) -> &'static str {
        match self {
            TxMode::SQLite => "wal",
            TxMode::Concurrent => "mvcc",
        }
    }
}

/// Represents SQLite data types
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) enum DataType {
    Integer,
    Real,
    Text,
    Blob,
    Numeric,
}

/// Represents column constraints
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) enum Constraint {
    PrimaryKey,
    NotNull,
    Unique,
}

/// Represents a column in a SQLite table
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Column {
    pub(crate) name: String,
    pub(crate) data_type: DataType,
    pub(crate) constraints: Vec<Constraint>,
}

/// Represents a table in a SQLite schema
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Table {
    pub(crate) name: String,
    pub(crate) columns: Vec<Column>,
    /// Primary keys of rows that a reference database has, as SQL literals.
    pub(crate) pk_values: Vec<String>,
}

/// The tables that the test commands write and read.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) enum Schema {
    /// Tables with random columns.
    Tables(Vec<Table>),
    /// `tables` tables with the name `fts_docs_N`. Each one has an FTS index.
    Fts { tables: usize },
}

/// What the test commands of one timeline agree on. A `first_` command sends
/// it to the server, and each later command gets it from the server.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Workload {
    pub(crate) tx_mode: TxMode,
    /// The IO backend of the database. `None` is the default of the platform.
    pub(crate) vfs: Option<String>,
    pub(crate) schema: Arc<Schema>,
    /// The busy timeout of each database connection, in milliseconds.
    pub(crate) busy_timeout_ms: u64,
    /// True if the tables of the workload have triggers.
    pub(crate) triggers: bool,
}

/// The parameters to create the database of a timeline.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Setup {
    pub(crate) workload: Workload,
    /// The page size of a new database. `None` keeps the page size of the file.
    pub(crate) page_size: Option<u32>,
    /// The statements that create the schema.
    pub(crate) ddl: Vec<String>,
}

/// The first line that a test command sends on a TCP connection. A Shuttle
/// build has no TCP transport.
#[cfg(not(shuttle))]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Hello {
    /// The name of the session in the SQL log of the server.
    pub(crate) label: String,
}

/// What a test command asks the server to do.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum Request {
    /// Give the workload of the database.
    Describe,
    /// Create the database and its schema.
    Setup(Setup),
    /// Change the transaction mode or the IO backend of the database.
    SwitchMode {
        tx_mode: TxMode,
        vfs: Option<String>,
    },
    /// Continue with a database connection that an earlier session used, if
    /// the server keeps one. Without this request, the session gets a new
    /// connection for its first statement. `choice` selects one of the
    /// connections that the server keeps.
    KeptConnection { choice: u64 },
    /// Run one SQL statement on the database connection of the session. With
    /// `check`, the server examines the rows of a statement that completes.
    /// The answer has no rows, because no test command reads them.
    Statement { sql: String, check: Option<Check> },
    /// Close the database, forget it, and open the file again. The open
    /// recovers the database.
    Reopen,
    /// Close the database and run the integrity check of SQLite on a copy of
    /// its files.
    SqliteIntegrityCheck,
    /// Wait until each other session ended, for at most `limit_ms`
    /// milliseconds. The driver stops the other test commands before the
    /// check after the faults, and the server then ends their sessions. A
    /// session that stays has a statement that does not end.
    OtherSessionsEnd { limit_ms: u64 },
    /// Give the statements that run for longer than the busy timeout of the
    /// workload and `margin_ms` milliseconds more. A statement waits for a
    /// lock for at most the busy timeout.
    LongStatements { margin_ms: u64 },
    /// Wait until each statement that [`Request::LongStatements`] gives at
    /// this time ended, for at most `limit_ms` milliseconds. The test
    /// command stops the faults before this request, so a statement that
    /// stays is a statement that does not end.
    LongStatementsEnd { margin_ms: u64, limit_ms: u64 },
    /// Fail the next `count` calls of the server process to the C library
    /// with a fault of the kind `kind`. The faults then stop by themselves,
    /// so a test command that the driver stops cannot leave them on. `seed`
    /// selects the sizes of the short writes. The server arms no fault
    /// while a session that sent [`Request::StopFaults`] is open, and for a
    /// backend that does not call the C library.
    Faults {
        kind: FaultKind,
        count: u32,
        seed: u64,
    },
    /// Remove the faults that wait, and arm no fault until this session
    /// ends. A command that examines the database sends this request first.
    /// The end is automatic, so a command that the driver stops cannot
    /// leave the faults off.
    StopFaults,
    /// Stop the server process immediately, without a close of the database.
    /// A server that stops gives no answer. A server that keeps its files in
    /// memory does not stop, because a stop erases its database. A server
    /// process that started less than `min_uptime_secs` seconds ago does not
    /// stop.
    Crash { min_uptime_secs: u64 },
}

/// A fault of the fault library `testing/stress-server/fault-library`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum FaultKind {
    /// A write succeeds and writes only a part of its bytes.
    ShortWrite,
    /// A write, a sync or a truncate fails because the disk is full.
    NoSpace,
    /// A write, a sync or a truncate fails with an IO error.
    IoError,
}

/// A property of the database that the server examines when a statement
/// completes.
///
/// The server reports the properties to Antithesis, and a test command does
/// not. When a process reports its first assertion, the Antithesis SDK writes
/// the catalog of all the assertions of the binary. A test command is a new
/// process each time, so each command that reports an assertion writes the
/// catalog again. The server is one process until a fault or a test command
/// stops it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) enum Check {
    /// The statement is `PRAGMA integrity_check`, and its rows must show no
    /// damage. `after_faults` is true in the check after the faults.
    Integrity { after_faults: bool },
    /// The statement is the query of an FTS check, and its row must show
    /// that the FTS index and the table agree on the rows that have `token`.
    Fts { table: usize, token: String },
    /// The statement is `PRAGMA wal_checkpoint` with this mode, and the
    /// counters of its row must agree with each other.
    Checkpoint { mode: String },
    /// The statement is the query of a unique column check, and its row
    /// must show that the table and the index of the column agree, and that
    /// no value of the column occurs two times.
    UniqueColumn { table: String, column: String },
}

/// Why a statement failed. Each kind is a group of errors that the test
/// commands handle in the same way.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum ErrorKind {
    /// A lock or a stale snapshot stopped the statement. A later try can
    /// succeed.
    Busy,
    /// The disk is full or an IO operation failed.
    Storage,
    /// The server closed the database while the session had a connection. The
    /// open transaction of the session, if it had one, is gone.
    SessionReset,
    /// Any other error, for example a constraint violation.
    Other,
}

/// A statement that failed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct SqlError {
    pub(crate) kind: ErrorKind,
    pub(crate) message: String,
}

impl fmt::Display for SqlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}: {}", self.kind, self.message)
    }
}

/// The answer to [`Request::Statement`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct StatementOutcome {
    /// The error of the statement, if it failed.
    pub(crate) result: Result<(), SqlError>,
    /// False while the connection of the session has an open transaction.
    pub(crate) autocommit: bool,
}

/// The result of the integrity check of SQLite.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) enum SqliteCheck {
    /// SQLite found no damage.
    Passed,
    /// SQLite cannot read this database. The text gives the cause.
    Skipped(String),
}

/// The answer of the server to a [`Request`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum Response {
    /// The server has no database, because no `first_` command completed.
    NotSetUp,
    /// The answer to [`Request::Describe`].
    Workload(Workload),
    /// The request completed and has no data to give.
    Done,
    Statement(StatementOutcome),
    SqliteCheck(SqliteCheck),
    /// The answer to [`Request::LongStatements`]: the statements, as the
    /// report of a failure shows them.
    Running(Vec<String>),
    /// The server did the request and a statement of it failed.
    Failed(SqlError),
    /// The server did the request, and the result does not have the property
    /// that the server examined. The text says what is wrong.
    CheckFailed(String),
    /// The server cannot do the request. The text gives the cause.
    Refused(String),
}
