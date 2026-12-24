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

/// The first line that a test command sends on a TCP connection.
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
    /// Run one SQL statement on the database connection of the session. With
    /// `check`, the server examines the rows of a statement that completes.
    /// With `fetch` or `check`, the answer has the rows. Without them, the
    /// server reads the rows and discards them.
    Statement {
        sql: String,
        fetch: bool,
        check: Option<Check>,
    },
    /// Close the database and forget it, so that the next statement opens the
    /// file again and recovers it.
    Reopen,
    /// Close the database and run the integrity check of SQLite on its file.
    SqliteIntegrityCheck,
    /// Stop the server process immediately, without a close of the database.
    /// A server that stops gives no answer. A server that keeps its files in
    /// memory does not stop, because a stop erases its database.
    Crash,
}

/// A property of the database that the server examines when a statement
/// completes.
///
/// The server reports the properties to Antithesis, and a test command does
/// not. When a process reports its first assertion, the Antithesis SDK writes
/// the catalog of all the assertions of the binary. A test command is a new
/// process each time, so each command that reports an assertion writes the
/// catalog again. The server is one process for the full timeline.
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
}

/// A value of a result row.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) enum Value {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

impl Value {
    pub(crate) fn as_integer(&self) -> Option<i64> {
        match self {
            Value::Integer(value) => Some(*value),
            _ => None,
        }
    }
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
    /// The rows of the statement, if it completed and the request asked for
    /// them.
    pub(crate) result: Result<Vec<Vec<Value>>, SqlError>,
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
    /// The server did the request and a statement of it failed.
    Failed(SqlError),
    /// The server did the request, and the result does not have the property
    /// that the server examined. The text says what is wrong.
    CheckFailed(String),
    /// The server cannot do the request. The text gives the cause.
    Refused(String),
}
