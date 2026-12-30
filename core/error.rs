use thiserror::Error;

use crate::storage::page_cache::CacheError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConstraintKind {
    PrimaryKey,
    Unique,
    ForeignKey,
    NotNull,
    Check,
    /// A trigger's RAISE(ABORT | FAIL | ROLLBACK, ...).
    Trigger,
    /// A value whose type does not match a STRICT table's column type.
    Datatype,
    Other,
}

impl ConstraintKind {
    pub(crate) fn sqlite_extended_result_code(self) -> usize {
        match self {
            Self::PrimaryKey => SQLITE_CONSTRAINT_PRIMARYKEY,
            Self::Unique => SQLITE_CONSTRAINT_UNIQUE,
            Self::ForeignKey => SQLITE_CONSTRAINT_FOREIGNKEY,
            Self::NotNull => SQLITE_CONSTRAINT_NOTNULL,
            Self::Check => SQLITE_CONSTRAINT_CHECK,
            Self::Trigger => SQLITE_CONSTRAINT_TRIGGER,
            Self::Datatype => SQLITE_CONSTRAINT_DATATYPE,
            Self::Other => SQLITE_CONSTRAINT,
        }
    }
}

/// What a statement does for an error, as `Vdbe.errorAction` in SQLite.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorAction {
    /// Roll back the statement, and the transaction in autocommit mode.
    Abort,
    /// Keep the changes that the statement made before the error.
    Fail,
    /// Roll back the transaction.
    Rollback,
}

impl ErrorAction {
    /// The action of an error that conflict resolution `resolve_type` raises.
    /// As in SQLite, FAIL and ROLLBACK keep their action, and every other
    /// one aborts: IGNORE and REPLACE only raise an error when they cannot
    /// resolve the conflict.
    pub(crate) const fn from_resolve_type(resolve_type: crate::ast::ResolveType) -> Self {
        use crate::ast::ResolveType;
        match resolve_type {
            ResolveType::Fail => Self::Fail,
            ResolveType::Rollback => Self::Rollback,
            ResolveType::Abort | ResolveType::Ignore | ResolveType::Replace => Self::Abort,
        }
    }
}

impl std::fmt::Display for ErrorAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Abort => "ABORT",
            Self::Fail => "FAIL",
            Self::Rollback => "ROLLBACK",
        })
    }
}

#[derive(Debug, Clone)]
pub struct ConstraintViolation {
    pub kind: ConstraintKind,
    pub message: String,
    pub table_name: Option<String>,
    pub constraint_name: Option<String>,
    /// The index that found a duplicate key. None for the key of a rowid table.
    pub index: Option<crate::sync::Arc<crate::schema::Index>>,
    pub column_names: Vec<String>,
    pub values: Vec<crate::Value>,
    pub row_values: bool,
    pub foreign_key: Option<ForeignKeyViolation>,
    /// Whether the row that breaks the constraint was in the table before the
    /// statement. In that case, the statement checked a new constraint or index
    /// against the rows of the table.
    pub existing_row: bool,
    /// What the statement does for the violation: the conflict resolution of
    /// the constraint when it is FAIL or ROLLBACK, else ABORT.
    pub(crate) error_action: ErrorAction,
}

/// The side of a foreign key that a violation is on, with the table on the
/// other side.
#[derive(Debug, Clone)]
pub enum ForeignKeyViolation {
    /// A child row references a key that no row of `parent_table` has. The
    /// table and columns of the violation are the child table and its
    /// foreign key columns.
    MissingParent { parent_table: String },
    /// A DELETE or UPDATE of a parent row removes a key that rows of
    /// `child_table` still reference. The table and columns of the violation
    /// are the parent table and its key columns, and its values are the
    /// removed key.
    ReferencedParent {
        child_table: String,
        child_columns: Vec<String>,
        /// Whether the RESTRICT setting of the key caused this violation
        /// (SQLSTATE 23001 in PostgreSQL), rather than a counted NO ACTION
        /// violation (SQLSTATE 23503).
        restrict: bool,
    },
}

impl ConstraintViolation {
    pub fn new(kind: ConstraintKind, message: String) -> Self {
        Self {
            kind,
            message,
            table_name: None,
            constraint_name: None,
            index: None,
            column_names: Vec::new(),
            values: Vec::new(),
            row_values: false,
            foreign_key: None,
            existing_row: false,
            error_action: ErrorAction::Abort,
        }
    }
}

/// An error that code of a dialect raised, which the engine carries without
/// change. `code` is an error code that the dialect defines.
#[derive(Debug, Clone)]
pub struct DialectError {
    pub code: &'static str,
    pub message: String,
    /// More about the error, which a dialect may report apart from the
    /// message, such as the objects that keep it from dropping something.
    pub detail: Option<String>,
    /// What the user can do about the error, which a dialect may report
    /// apart from the message.
    pub hint: Option<String>,
}

/// A DROP that was refused because other objects depend on what it drops.
#[derive(Debug, Clone)]
pub struct DependentObjects {
    /// What the statement drops, such as `table t` or `column c of table t`.
    pub dropped: String,
    /// One description of each dependent object, such as
    /// `view v depends on table t`.
    pub dependents: Vec<String>,
}

/// A sequence that `nextval` could not move, because it reached a bound.
#[derive(Debug, Clone)]
pub struct SequenceExhausted {
    pub name: String,
    pub ascending: bool,
    /// The bound that the sequence reached.
    pub limit: i64,
}

impl LimboError {
    pub fn sequence_exhausted(name: String, ascending: bool, limit: i64) -> Self {
        Self::SequenceExhausted(Box::new(SequenceExhausted {
            name,
            ascending,
            limit,
        }))
    }
}

/// A DROP of one kind of object that named an object of another kind.
#[derive(Debug, Clone)]
pub struct WrongObjectType {
    /// The name of the object.
    pub name: String,
    /// The kind of the object, such as `type`.
    pub kind: &'static str,
    /// The kind of object that the DROP expects, such as `domain`.
    pub expected: &'static str,
}

/// A clause of a function call that only an aggregate or a window function
/// takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregateClause {
    Distinct,
    WithinGroup,
    OrderBy,
    Filter,
    Over,
}

#[derive(Debug, Clone, Error, miette::Diagnostic)]
pub enum LimboError {
    #[error("Corrupt database: {0}")]
    Corrupt(String),
    #[error("file is not a database")]
    NotADB,
    #[error("Internal error: {0}")]
    InternalError(String),
    #[error("{0}")]
    IoBackendUnavailable(String),
    /// An error raised by emitted bytecode (`Insn::Halt` with SQLITE_ERROR),
    /// e.g. ALTER TABLE validation or window-function argument checks.
    /// Displayed bare, like sqlite3_errmsg. Kept distinct from `Constraint`
    /// so `abort()` does not apply ON CONFLICT resolution to it.
    #[error("{0}")]
    SqlError(String),
    #[error(transparent)]
    CacheError(#[from] CacheError),
    #[error("database or disk is full")]
    DatabaseFull,
    #[error(
        "nextval: reached {} value of sequence \"{}\" ({})",
        sequence_bound(&.0.ascending),
        .0.name,
        .0.limit
    )]
    SequenceExhausted(Box<SequenceExhausted>),
    #[error("{0}")]
    ParseError(String),
    /// A statement names a table, a view or an index that does not exist, or
    /// a table that its FROM clause does not have.
    #[error("{0}")]
    UndefinedTable(String),
    #[error("sequence \"{name}\" does not exist")]
    UndefinedSequence { name: String },
    /// A statement names a column that its table does not have. The message
    /// is the one that SQLite gives.
    #[error("{0}")]
    UndefinedColumn(String),
    #[error("{0}")]
    UndefinedFunction(String),
    /// An expression reads a parameter in a place that has none.
    #[error("there is no parameter ${0}")]
    UndefinedParameter(u32),
    /// A name refers to a database, or to a namespace of one, that the
    /// connection does not have.
    #[error("no such database: {name}")]
    UndefinedDatabase { name: String },
    #[error("No such index: {name}")]
    UndefinedIndex { name: String },
    /// A column name without its table, or a name in ORDER BY, can mean more
    /// than one column.
    #[error("{0}")]
    AmbiguousColumn(String),
    /// A statement creates a table, a view, an index or a sequence whose name
    /// another one has.
    #[error("{0}")]
    DuplicateTable(String),
    #[error("{0}")]
    DuplicateColumn(String),
    #[error("{0}")]
    DuplicateSchema(String),
    /// A statement creates an object that exists and that is none of the
    /// other duplicates, such as a type, an enum label or a trigger.
    #[error("{0}")]
    DuplicateObject(String),
    /// The search path has no namespace to create an object in.
    #[error("no schema has been selected to create in")]
    NoSchemaToCreateIn,
    /// An aggregate function in a place that cannot have one.
    #[error("{0}")]
    MisusedAggregate(String),
    /// A window function in a place that cannot have one.
    #[error("{0}")]
    MisusedWindowFunction(String),
    /// A clause refers to a column that exists, but not for that clause, such
    /// as ORDER BY with a position after the last result column.
    #[error("{0}")]
    InvalidColumnReference(String),
    /// A text that is not valid JSON.
    #[error("malformed JSON")]
    MalformedJson,
    /// A statement uses something the engine does not support, such as a
    /// feature in a place where the engine cannot run it.
    #[error("{0}")]
    NotSupported(String),
    /// A call gives function `name` a clause that a function of its type
    /// does not take, such as ORDER BY to a function that is not an
    /// aggregate. The message is the one that SQLite gives.
    #[error("{}", invalid_function_type_message(.name, .clause))]
    InvalidFunctionType {
        name: String,
        clause: AggregateClause,
    },
    /// Boxed: the parser error is ~96 bytes inline and would dominate
    /// `LimboError`'s size, which rides in every hot-path `Result`.
    #[error(transparent)]
    #[diagnostic(transparent)]
    LexerError(#[from] Box<crate::ast::error::Error>),
    #[error("Conversion error: {0}")]
    ConversionError(String),
    #[error("Env variable error: {0}")]
    EnvVarError(#[from] std::env::VarError),
    #[error("{0}")]
    TxError(String),
    /// ROLLBACK TO or RELEASE names a savepoint that does not exist. Like
    /// `TxError`, it does not roll back the transaction.
    #[error("no such savepoint: {name}")]
    UndefinedSavepoint { name: String },
    #[error("cannot {op} - no transaction is active")]
    NoActiveTransaction { op: &'static str },
    #[error("cannot start a transaction within a transaction")]
    TransactionAlreadyActive,
    #[error(transparent)]
    CompletionError(#[from] CompletionError),
    #[error("Locking error: {0}")]
    LockingError(String),
    #[error("Parse error: {0}")]
    ParseIntError(#[from] std::num::ParseIntError),
    #[error("Parse error: {0}")]
    ParseFloatError(#[from] std::num::ParseFloatError),
    #[error("Parse error: {0}")]
    InvalidDate(String),
    #[error("Parse error: {0}")]
    InvalidTime(String),
    #[error("Modifier parsing error: {0}")]
    InvalidModifier(String),
    #[error("{0}")]
    InvalidArgument(String),
    #[error("Invalid formatter supplied: {0}")]
    InvalidFormatter(String),
    /// The current role may not do what the statement needs.
    #[error("{0}")]
    PermissionDenied(Box<crate::security::permission::PermissionDenied>),
    #[error("{0}")]
    Constraint(String),
    /// A value has the wrong type for where it is used, such as a non-integer
    /// value for an INTEGER PRIMARY KEY or a LIMIT. This is SQLITE_MISMATCH,
    /// not a constraint violation, so a statement's conflict clause (such as
    /// OR ROLLBACK or OR FAIL) does not apply to it.
    #[error("datatype mismatch")]
    DatatypeMismatch,
    #[error("{}", .0.message)]
    ConstraintViolation(Box<ConstraintViolation>),
    #[error("{0}")]
    /// A foreign key violation, raised with the message only. As every foreign
    /// key violation, it aborts the statement.
    ForeignKeyConstraint(String),
    /// A RAISE(ABORT | FAIL | ROLLBACK) error, with the action that it gives.
    /// See [LimboError::error_action].
    #[error("{1}")]
    Raise(ErrorAction, Box<LimboError>),
    #[error("RaiseIgnore")]
    RaiseIgnore,
    #[error("Extension error: {0}")]
    ExtensionError(String),
    #[error("integer overflow")]
    IntegerOverflow,
    #[error("division by zero")]
    DivisionByZero,
    #[error("invalid input syntax for type numeric: \"{0}\"")]
    InvalidTextRepresentation(String),
    /// A number does not fit its type, such as a numeric with too many digits.
    #[error("{0}")]
    NumberOutOfRange(String),
    #[error("string or blob too big")]
    TooBig,
    #[error("database table is locked")]
    TableLocked,
    #[error("attempt to write a readonly database")]
    ReadOnly,
    #[error("Database is busy")]
    Busy,
    /// A transaction-control or savepoint operation, or a second concurrent
    /// write statement, was rejected because another statement on the same
    /// connection is still in progress. This carries SQLITE_BUSY semantics at
    /// the API surface (SQLite reports these as SQLITE_BUSY, e.g. "cannot
    /// commit transaction - SQL statements in progress"), but unlike `Busy`
    /// it is not retryable in place and must never invoke the busy handler:
    /// waiting cannot help, only the application finishing or resetting its
    /// own statement can. The payload names the rejected operation.
    #[error("{0} - SQL statements in progress")]
    StatementsInProgress(&'static str),
    #[error("interrupt")]
    Interrupt,
    #[error("Database snapshot is stale. You must rollback and retry the whole transaction.")]
    BusySnapshot,
    #[error("Conflict: {0}")]
    Conflict(String),
    #[error("Database schema changed")]
    SchemaUpdated,
    #[error("Database schema conflict")]
    SchemaConflict,
    #[error(
        "Database is empty, header does not exist - page 1 should've been allocated before this"
    )]
    Page1NotAlloc,
    #[error("Transaction terminated")]
    TxTerminated,
    #[error("Write-write conflict")]
    WriteWriteConflict,
    #[error("Commit dependency aborted")]
    CommitDependencyAborted,
    #[error("No such transaction ID: {0}")]
    NoSuchTransactionID(String),
    #[error("Null value")]
    NullValue,
    #[error("invalid column type")]
    InvalidColumnType,
    #[error("Invalid blob size, expected {0}")]
    InvalidBlobSize(usize),
    /// An incremental-blob handle was invalidated because the row it points to
    /// (or its table) was modified after the handle was opened. Mirrors SQLite's
    /// expired blob handles: every subsequent read/write must fail with
    /// SQLITE_ABORT until the handle is closed.
    #[error("blob handle expired")]
    BlobHandleExpired,
    #[error("Planning error: {0}")]
    PlanningError(String),
    #[error("Checkpoint failed: {0}")]
    CheckpointFailed(String),
    #[error("Unsupported text encoding: {0}. Only UTF-8 is supported.")]
    UnsupportedEncoding(String),
    #[error("Out of memory")]
    OutOfMemory,
    /// An error that code of a dialect raised, for example one of its
    /// functions. Boxed, so that it does not make every `LimboError` larger.
    #[error("{}", .0.message)]
    Dialect(Box<DialectError>),
    #[error("cannot drop {} because other objects depend on it: {}", .0.dropped, .0.dependents.join(", "))]
    DependentObjects(Box<DependentObjects>),
    /// A statement named an object that does not exist. `kind` is the kind
    /// of object the statement expects, such as `type` or `domain`.
    #[error("no such {kind}: {name}")]
    UndefinedObject { kind: &'static str, name: String },
    /// A DROP of one kind of object, such as `domain`, named an object of
    /// another kind, such as `type`.
    #[error("{} is a {}, not a {}. Use DROP {} instead", .0.name, .0.kind, .0.expected, .0.kind.to_ascii_uppercase())]
    WrongObjectType(Box<WrongObjectType>),
}

impl LimboError {
    pub fn dependent_objects(dropped: String, dependents: Vec<String>) -> Self {
        Self::DependentObjects(Box::new(DependentObjects {
            dropped,
            dependents,
        }))
    }
}

/// `?` in functions returning boxed errors (see `InsnResult`) composes
/// `From<X> for LimboError` with the boxing. One impl per source error type
/// that crosses that boundary; a blanket impl would overlap std's
/// `From<T> for Box<T>`.
macro_rules! boxed_from {
    ($ty:ty) => {
        impl From<$ty> for Box<LimboError> {
            fn from(err: $ty) -> Self {
                Box::new(LimboError::from(err))
            }
        }
    };
}
boxed_from!(crate::alloc::TryReserveError);
boxed_from!(std::collections::TryReserveError);
boxed_from!(crate::ast::error::Error);
boxed_from!(CompletionError);
boxed_from!(CacheError);
boxed_from!(bumpalo::AllocErr);
boxed_from!(crate::alloc::AllocError);

impl From<Box<LimboError>> for LimboError {
    fn from(err: Box<LimboError>) -> Self {
        *err
    }
}

impl From<crate::ast::error::Error> for LimboError {
    fn from(err: crate::ast::error::Error) -> Self {
        LimboError::LexerError(Box::new(err))
    }
}

impl LimboError {
    /// The primary SQLite result code for this error, e.g. what the sqlite3
    /// shell appends after a runtime error message ("... (19)").
    pub fn sqlite_result_code(&self) -> i32 {
        match self {
            Self::ForeignKeyConstraint(_) | Self::Raise(..) => 19,
            error if error.is_constraint_failure() => 19,
            Self::Busy | Self::BusySnapshot | Self::StatementsInProgress(_) => 5,
            Self::TableLocked => 6,
            Self::ReadOnly => 8,
            Self::Interrupt => 9,
            Self::Corrupt(_) => 11,
            Self::DatabaseFull | Self::SequenceExhausted(_) => 13,
            Self::CompletionError(CompletionError::IOError(_, "open")) => 14,
            Self::SchemaUpdated | Self::SchemaConflict => 17,
            Self::TooBig => 18,
            Self::DatatypeMismatch => 20,
            Self::PermissionDenied(_) => 23,
            Self::NotADB => 26,
            Self::BlobHandleExpired => 4,
            _ => 1,
        }
    }

    /// The extended SQLite result code for this error, e.g. what
    /// sqlite3_extended_errcode reports. Only constraint violations of a
    /// known kind have a code more specific than the primary one.
    pub fn sqlite_extended_result_code(&self) -> i32 {
        let code = match self {
            Self::ConstraintViolation(violation) => violation.kind.sqlite_extended_result_code(),
            Self::ForeignKeyConstraint(_) => SQLITE_CONSTRAINT_FOREIGNKEY,
            Self::Raise(_, error) => return error.sqlite_extended_result_code(),
            _ => return self.sqlite_result_code(),
        };
        code as i32
    }
}

fn invalid_function_type_message(name: &str, clause: &AggregateClause) -> String {
    let clause = match clause {
        AggregateClause::Distinct => "DISTINCT",
        AggregateClause::WithinGroup => "WITHIN GROUP",
        AggregateClause::OrderBy => "ORDER BY",
        AggregateClause::Filter => "FILTER",
        AggregateClause::Over => return format!("{name}() may not be used as a window function"),
    };
    format!("{clause} may not be used with non-aggregate {name}()")
}

fn sequence_bound(ascending: &bool) -> &'static str {
    if *ascending {
        "maximum"
    } else {
        "minimum"
    }
}

impl From<crate::alloc::AllocError> for LimboError {
    fn from(_: crate::alloc::AllocError) -> Self {
        Self::OutOfMemory
    }
}

impl From<crate::alloc::TryReserveError> for LimboError {
    fn from(_: crate::alloc::TryReserveError) -> Self {
        Self::OutOfMemory
    }
}

#[cfg(not(nightly))]
impl From<allocator_api2::collections::TryReserveError> for LimboError {
    fn from(_: allocator_api2::collections::TryReserveError) -> Self {
        Self::OutOfMemory
    }
}

impl From<std::collections::TryReserveError> for LimboError {
    fn from(_: std::collections::TryReserveError) -> Self {
        Self::OutOfMemory
    }
}

impl From<bumpalo::AllocErr> for LimboError {
    fn from(_: bumpalo::AllocErr) -> Self {
        Self::OutOfMemory
    }
}

impl From<bumpalo::collections::CollectionAllocErr> for LimboError {
    fn from(_: bumpalo::collections::CollectionAllocErr) -> Self {
        Self::OutOfMemory
    }
}

#[cfg(target_family = "unix")]
impl From<rustix::io::Errno> for LimboError {
    fn from(value: rustix::io::Errno) -> Self {
        CompletionError::from(value).into()
    }
}

#[cfg(all(target_os = "linux", feature = "io_uring"))]
impl From<&'static str> for LimboError {
    fn from(value: &'static str) -> Self {
        CompletionError::UringIOError(value).into()
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Error)]
pub enum CompletionError {
    #[error("I/O error ({1}): {0}")]
    IOError(std::io::ErrorKind, &'static str),
    #[cfg(target_family = "unix")]
    #[error("I/O error: {0}")]
    RustixIOError(#[from] rustix::io::Errno),
    #[cfg(all(target_os = "linux", feature = "io_uring"))]
    #[error("I/O error: {0}")]
    // TODO: if needed create an enum for IO Uring errors so that we don't have to pass strings around
    UringIOError(&'static str),
    #[error("Completion was aborted")]
    Aborted,
    #[error("Decryption failed for page={page_idx}")]
    DecryptionError { page_idx: usize },
    #[error("Page codec failed for page={page_idx}")]
    PageCodecError { page_idx: usize },
    #[error("I/O error: partial write")]
    ShortWrite,
    #[error("I/O error: short read on page {page_idx}: expected {expected} bytes, got {actual}")]
    ShortRead {
        page_idx: usize,
        expected: usize,
        actual: usize,
    },
    #[error("I/O error: short read on WAL frame at offset {offset}: expected {expected} bytes, got {actual}")]
    ShortReadWalFrame {
        offset: u64,
        expected: usize,
        actual: usize,
    },
    #[error("WAL frame page mismatch at frame {frame_id}: expected page {expected}, got {actual}")]
    WalFramePageMismatch {
        frame_id: u64,
        expected: usize,
        actual: u32,
    },
    #[error("Checksum mismatch on page {page_id}: expected {expected}, got {actual}")]
    ChecksumMismatch {
        page_id: usize,
        expected: u64,
        actual: u64,
    },
    #[error("tursodb not compiled with checksum feature")]
    ChecksumNotEnabled,
}

/// Convert a `std::io::Error` into a `LimboError` with an operation label.
pub fn io_error(e: std::io::Error, op: &'static str) -> LimboError {
    LimboError::CompletionError(CompletionError::IOError(e.kind(), op))
}

#[cold]
// makes all branches that return errors marked as unlikely
pub(crate) const fn cold_return<T>(v: T) -> T {
    v
}

#[macro_export]
macro_rules! bail_parse_error {
    ($($arg:tt)*) => {
        $crate::error::bail_error!(ParseError, $($arg)*)
    };
}

/// Returns an error of a variant of [LimboError] that holds only a message:
/// `bail_error!(UndefinedTable, "no such table: {name}")`.
macro_rules! bail_error {
    ($variant:ident, $($arg:tt)*) => {
        return $crate::error::cold_return(Err($crate::error::error_with_message(
            $crate::LimboError::$variant,
            format_args!($($arg)*),
        ).into()))
    };
}
pub(crate) use bail_error;

/// Builds the error for [bail_error!]. The message is formatted here, out of
/// line, so that the many functions that can fail with such an error do not
/// each hold the formatting temporaries in their stack frames. This matters
/// for the functions that translate expressions, which recurse once per level
/// of an expression.
#[doc(hidden)]
#[cold]
#[inline(never)]
pub(crate) fn error_with_message(
    variant: fn(String) -> LimboError,
    message: std::fmt::Arguments<'_>,
) -> LimboError {
    variant(std::fmt::format(message))
}

#[macro_export]
macro_rules! bail_corrupt_error {
    ($($arg:tt)*) => {
        return $crate::error::cold_return(Err($crate::error::LimboError::Corrupt(format!($($arg)*)).into()))
    };
}

/// Bounds-checked buffer slicing that returns `LimboError::Corrupt` on out-of-bounds.
///
/// Accepts any range expression: `buf, pos..`, `buf, start..end`, etc.
#[macro_export]
macro_rules! slice_in_bounds_or_corrupt {
    ($buf:expr, $range:expr) => {
        $buf.get($range).ok_or_else(|| {
            $crate::error::cold_return($crate::error::LimboError::Corrupt(format!(
                "range {:?} out of bounds for buffer size {}",
                $range,
                $buf.len()
            )))
        })?
    };
}

/// Asserts a condition or bails with `LimboError::Corrupt`.
///
/// Usage:
///   `assert_or_bail_corrupt!(condition, "message {}", arg)`
#[macro_export]
macro_rules! assert_or_bail_corrupt {
    ($cond:expr, $($arg:tt)*) => {
        if !($cond) {
            $crate::bail_corrupt_error!($($arg)*);
        }
    };
}

#[macro_export]
macro_rules! bail_constraint_error {
    ($($arg:tt)*) => {
        return $crate::error::cold_return(Err($crate::error::LimboError::Constraint(format!($($arg)*)).into()))
    };
}

impl From<turso_ext::ResultCode> for LimboError {
    fn from(err: turso_ext::ResultCode) -> Self {
        cold_return(LimboError::ExtensionError(err.to_string()))
    }
}

pub const SQLITE_ERROR: usize = 1;
const SQLITE_CONSTRAINT: usize = 19;
pub(crate) const SQLITE_CONSTRAINT_CHECK: usize = SQLITE_CONSTRAINT | (1 << 8);
pub(crate) const SQLITE_CONSTRAINT_PRIMARYKEY: usize = SQLITE_CONSTRAINT | (6 << 8);
pub(crate) const SQLITE_CONSTRAINT_FOREIGNKEY: usize = SQLITE_CONSTRAINT | (3 << 8);
pub(crate) const SQLITE_CONSTRAINT_NOTNULL: usize = SQLITE_CONSTRAINT | (5 << 8);
pub(crate) const SQLITE_CONSTRAINT_TRIGGER: usize = SQLITE_CONSTRAINT | (7 << 8);
const SQLITE_CONSTRAINT_DATATYPE: usize = SQLITE_CONSTRAINT | (12 << 8);
pub(crate) const SQLITE_FULL: usize = 13; // we want this in autoincrement - incase if user inserts max allowed int
pub const SQLITE_CONSTRAINT_UNIQUE: usize = 2067;

// Standard SQLite error code; kept for documentation and potential
// reuse. The sequence inner-tx wrap used to emit Insn::Halt with this
// code, but halt()'s constraint catch-all mis-wrapped it; Busy is now
// returned directly via Err(LimboError::Busy) from
// op_sequence_commit_inner_tx.
#[allow(dead_code)]
const SQLITE_BUSY: usize = 5;

impl LimboError {
    pub fn into_sqlite_error(self) -> Self {
        match self {
            Self::ConstraintViolation(violation) => {
                if violation.kind == ConstraintKind::ForeignKey {
                    Self::ForeignKeyConstraint(violation.message)
                } else {
                    Self::Constraint(violation.message)
                }
            }
            error => error,
        }
    }

    pub(crate) fn into_structured_constraint(self) -> Self {
        match self {
            Self::Constraint(message) => Self::ConstraintViolation(Box::new(
                ConstraintViolation::new(ConstraintKind::Other, message),
            )),
            Self::ForeignKeyConstraint(message) => Self::ConstraintViolation(Box::new(
                ConstraintViolation::new(ConstraintKind::ForeignKey, message),
            )),
            error => error,
        }
    }

    /// Whether the error is a failed constraint or a value that a type
    /// refuses. Such an error has the result code SQLITE_CONSTRAINT. What the
    /// statement does for it is [Self::error_action].
    pub fn is_constraint_failure(&self) -> bool {
        matches!(
            self,
            Self::Constraint(_)
                | Self::ConstraintViolation(_)
                | Self::InvalidTextRepresentation(_)
                | Self::NumberOutOfRange(_)
                | Self::DivisionByZero
        )
    }

    /// What the statement does for the error, as `Vdbe.errorAction` in
    /// SQLite: the action of a RAISE error or of a failed constraint, and
    /// ABORT for every other error. So the conflict clause of the statement
    /// does not apply to the other errors, such as a value that a STRICT
    /// column refuses.
    pub(crate) fn error_action(&self) -> ErrorAction {
        match self {
            Self::Raise(action, _) => *action,
            Self::ConstraintViolation(violation) => violation.error_action,
            _ => ErrorAction::Abort,
        }
    }

    /// Whether the error is a `ParseError`, or has one of the types that core
    /// returned as a `ParseError` before the type existed. Code that handles
    /// every statement that core refuses to compile calls this method, so
    /// that it handles the same errors when one of them gets its own type.
    /// The match has no wildcard: a new error type must choose a side.
    pub fn is_parse_error(&self) -> bool {
        match self {
            Self::ParseError(..)
            | Self::UndefinedTable(..)
            | Self::UndefinedSequence { .. }
            | Self::UndefinedColumn(..)
            | Self::UndefinedFunction(..)
            | Self::UndefinedParameter(..)
            | Self::DuplicateTable(..)
            | Self::DuplicateColumn(..)
            | Self::DuplicateSchema(..)
            | Self::DuplicateObject(..)
            | Self::NoSchemaToCreateIn
            | Self::MalformedJson
            | Self::AmbiguousColumn(..)
            | Self::MisusedAggregate(..)
            | Self::MisusedWindowFunction(..)
            | Self::InvalidColumnReference(..) => true,
            Self::Corrupt(..)
            | Self::NotADB
            | Self::InternalError(..)
            | Self::IoBackendUnavailable(..)
            | Self::SqlError(..)
            | Self::CacheError(..)
            | Self::DatabaseFull
            | Self::SequenceExhausted(..)
            | Self::UndefinedDatabase { .. }
            | Self::UndefinedIndex { .. }
            | Self::NotSupported(..)
            | Self::InvalidFunctionType { .. }
            | Self::LexerError(..)
            | Self::ConversionError(..)
            | Self::EnvVarError(..)
            | Self::TxError(..)
            | Self::UndefinedSavepoint { .. }
            | Self::NoActiveTransaction { .. }
            | Self::TransactionAlreadyActive
            | Self::CompletionError(..)
            | Self::LockingError(..)
            | Self::ParseIntError(..)
            | Self::ParseFloatError(..)
            | Self::InvalidDate(..)
            | Self::InvalidTime(..)
            | Self::InvalidModifier(..)
            | Self::InvalidArgument(..)
            | Self::InvalidFormatter(..)
            | Self::PermissionDenied(..)
            | Self::Constraint(..)
            | Self::DatatypeMismatch
            | Self::ConstraintViolation(..)
            | Self::ForeignKeyConstraint(..)
            | Self::Raise(..)
            | Self::RaiseIgnore
            | Self::ExtensionError(..)
            | Self::IntegerOverflow
            | Self::DivisionByZero
            | Self::InvalidTextRepresentation(..)
            | Self::NumberOutOfRange(..)
            | Self::TooBig
            | Self::TableLocked
            | Self::ReadOnly
            | Self::Busy
            | Self::StatementsInProgress(..)
            | Self::Interrupt
            | Self::BusySnapshot
            | Self::Conflict(..)
            | Self::SchemaUpdated
            | Self::SchemaConflict
            | Self::Page1NotAlloc
            | Self::TxTerminated
            | Self::WriteWriteConflict
            | Self::CommitDependencyAborted
            | Self::NoSuchTransactionID(..)
            | Self::NullValue
            | Self::InvalidColumnType
            | Self::InvalidBlobSize(..)
            | Self::BlobHandleExpired
            | Self::PlanningError(..)
            | Self::CheckpointFailed(..)
            | Self::UnsupportedEncoding(..)
            | Self::OutOfMemory
            | Self::Dialect(..)
            | Self::DependentObjects(..)
            | Self::UndefinedObject { .. }
            | Self::WrongObjectType(..) => false,
        }
    }

    /// Whether a value that the statement read can cause the error, for example a
    /// constraint, a row security policy, a type or a function that refuses the value,
    /// or a RAISE of a trigger that a row fired. The match names every kind, so that a
    /// new kind needs a decision. The kinds that `is_parse_error` names, other than
    /// `UndefinedColumn`, were a `ParseError` before they got their own type, and they
    /// keep the answer of `ParseError`.
    pub(crate) fn can_come_from_a_value(&self) -> bool {
        match self {
            Self::SqlError(_)
            | Self::DatabaseFull
            | Self::SequenceExhausted(_)
            | Self::ParseError(_)
            | Self::UndefinedTable(_)
            | Self::UndefinedSequence { .. }
            | Self::UndefinedFunction(_)
            | Self::UndefinedParameter(_)
            | Self::UndefinedDatabase { .. }
            | Self::UndefinedIndex { .. }
            | Self::UndefinedSavepoint { .. }
            | Self::AmbiguousColumn(_)
            | Self::DuplicateTable(_)
            | Self::DuplicateColumn(_)
            | Self::DuplicateSchema(_)
            | Self::DuplicateObject(_)
            | Self::NoSchemaToCreateIn
            | Self::MisusedAggregate(_)
            | Self::MisusedWindowFunction(_)
            | Self::InvalidColumnReference(_)
            | Self::MalformedJson
            | Self::ConversionError(_)
            | Self::ParseIntError(_)
            | Self::ParseFloatError(_)
            | Self::InvalidDate(_)
            | Self::InvalidTime(_)
            | Self::InvalidModifier(_)
            | Self::InvalidArgument(_)
            | Self::InvalidFormatter(_)
            | Self::Constraint(_)
            | Self::DatatypeMismatch
            | Self::ConstraintViolation(_)
            | Self::ForeignKeyConstraint(_)
            | Self::Raise(..)
            | Self::ExtensionError(_)
            | Self::IntegerOverflow
            | Self::DivisionByZero
            | Self::InvalidTextRepresentation(_)
            | Self::NumberOutOfRange(_)
            | Self::TooBig
            | Self::NullValue
            | Self::InvalidColumnType
            | Self::InvalidBlobSize(_)
            | Self::PermissionDenied(_)
            | Self::Dialect(_) => true,
            Self::Corrupt(_)
            | Self::NotADB
            | Self::InternalError(_)
            | Self::IoBackendUnavailable(_)
            | Self::CacheError(_)
            | Self::UndefinedColumn(_)
            | Self::NotSupported(_)
            | Self::InvalidFunctionType { .. }
            | Self::LexerError(_)
            | Self::EnvVarError(_)
            | Self::TxError(_)
            | Self::NoActiveTransaction { .. }
            | Self::TransactionAlreadyActive
            | Self::CompletionError(_)
            | Self::LockingError(_)
            | Self::RaiseIgnore
            | Self::TableLocked
            | Self::ReadOnly
            | Self::Busy
            | Self::StatementsInProgress(_)
            | Self::Interrupt
            | Self::BusySnapshot
            | Self::Conflict(_)
            | Self::SchemaUpdated
            | Self::SchemaConflict
            | Self::Page1NotAlloc
            | Self::TxTerminated
            | Self::WriteWriteConflict
            | Self::CommitDependencyAborted
            | Self::NoSuchTransactionID(_)
            | Self::BlobHandleExpired
            | Self::PlanningError(_)
            | Self::CheckpointFailed(_)
            | Self::UnsupportedEncoding(_)
            | Self::OutOfMemory
            | Self::DependentObjects(_)
            | Self::UndefinedObject { .. }
            | Self::WrongObjectType(_) => false,
        }
    }

    pub(crate) fn is_foreign_key_constraint(&self) -> bool {
        match self {
            Self::ForeignKeyConstraint(_) => true,
            Self::ConstraintViolation(violation) => violation.kind == ConstraintKind::ForeignKey,
            _ => false,
        }
    }

    /// Whether the SQL of a statement raised the error, because a value that
    /// it reads or writes is wrong, or because a constraint or a trigger
    /// refused a row. It is false for an error of the engine, the storage, the
    /// schema or the transaction, such as an IO error, `Busy` or `Interrupt`,
    /// and for a feature that is not supported. The match has no wildcard: a
    /// new error type must choose a side.
    pub(crate) fn is_raised_by_statement(&self) -> bool {
        match self {
            Self::Constraint(..)
            | Self::ConstraintViolation(..)
            | Self::ForeignKeyConstraint(..)
            | Self::Raise(..)
            | Self::DatatypeMismatch
            | Self::IntegerOverflow
            | Self::DivisionByZero
            | Self::InvalidTextRepresentation(..)
            | Self::MalformedJson
            | Self::NumberOutOfRange(..)
            | Self::TooBig
            | Self::InvalidDate(..)
            | Self::InvalidTime(..)
            | Self::InvalidModifier(..)
            | Self::InvalidArgument(..)
            | Self::InvalidFormatter(..)
            | Self::ConversionError(..)
            | Self::ParseIntError(..)
            | Self::ParseFloatError(..)
            | Self::NullValue
            | Self::SequenceExhausted(..)
            | Self::ExtensionError(..)
            | Self::Dialect(..) => true,
            Self::Corrupt(..)
            | Self::NotADB
            | Self::InternalError(..)
            | Self::IoBackendUnavailable(..)
            | Self::SqlError(..)
            | Self::CacheError(..)
            | Self::DatabaseFull
            | Self::ParseError(..)
            | Self::UndefinedTable(..)
            | Self::UndefinedSequence { .. }
            | Self::UndefinedColumn(..)
            | Self::AmbiguousColumn(..)
            | Self::MisusedAggregate(..)
            | Self::MisusedWindowFunction(..)
            | Self::InvalidColumnReference(..)
            | Self::UndefinedFunction(..)
            | Self::UndefinedParameter(..)
            | Self::UndefinedDatabase { .. }
            | Self::UndefinedIndex { .. }
            | Self::DuplicateTable(..)
            | Self::DuplicateColumn(..)
            | Self::DuplicateSchema(..)
            | Self::DuplicateObject(..)
            | Self::NoSchemaToCreateIn
            | Self::NotSupported(..)
            | Self::InvalidFunctionType { .. }
            | Self::LexerError(..)
            | Self::EnvVarError(..)
            | Self::TxError(..)
            | Self::UndefinedSavepoint { .. }
            | Self::NoActiveTransaction { .. }
            | Self::TransactionAlreadyActive
            | Self::CompletionError(..)
            | Self::LockingError(..)
            | Self::PermissionDenied(..)
            | Self::RaiseIgnore
            | Self::TableLocked
            | Self::ReadOnly
            | Self::Busy
            | Self::StatementsInProgress(..)
            | Self::Interrupt
            | Self::BusySnapshot
            | Self::Conflict(..)
            | Self::SchemaUpdated
            | Self::SchemaConflict
            | Self::Page1NotAlloc
            | Self::TxTerminated
            | Self::WriteWriteConflict
            | Self::CommitDependencyAborted
            | Self::NoSuchTransactionID(..)
            | Self::InvalidColumnType
            | Self::InvalidBlobSize(..)
            | Self::BlobHandleExpired
            | Self::PlanningError(..)
            | Self::CheckpointFailed(..)
            | Self::UnsupportedEncoding(..)
            | Self::OutOfMemory
            | Self::DependentObjects(..)
            | Self::UndefinedObject { .. }
            | Self::WrongObjectType(..) => false,
        }
    }
}
