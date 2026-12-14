#![cfg_attr(
    nightly,
    feature(
        allocator_api,
        btreemap_alloc,
        clone_from_ref,
        min_specialization,
        try_with_capacity,
        trusted_len,
        vec_push_within_capacity
    )
)]
#![recursion_limit = "256"]

pub mod alloc;
pub use turso_ast as ast;
pub mod busy;
pub mod cdc;
#[cfg(feature = "cli_only")]
pub mod dbpage;
#[cfg(any(feature = "fuzz", feature = "bench"))]
pub mod functions;
pub mod index_method;
pub mod io;
#[cfg(all(feature = "json", any(feature = "fuzz", feature = "bench")))]
pub mod json;
#[cfg(all(
    test,
    feature = "fs",
    host_shared_wal,
    any(not(target_os = "windows"), feature = "experimental_win_iocp")
))]
mod multiprocess_tests;
pub mod mvcc;
pub mod namespace;
pub mod native_ext;
#[cfg(any(feature = "fuzz", feature = "bench"))]
pub mod numeric;
pub mod schema;
pub mod security;
pub mod skiplist;
pub mod state_machine;
pub mod storage;
pub mod type_ordering;
pub mod types;
#[cfg(any(feature = "fuzz", feature = "bench"))]
pub mod vdbe;
pub mod vector;

#[cfg(feature = "cli_only")]
pub(crate) mod btree_dump;
pub mod sync;
pub(crate) mod thread;

mod assert;
pub mod attach;
pub mod connection;
mod connection_hooks;
mod database;
pub mod dialect;
mod error;
mod ext;
mod fast_lock;
pub mod function;
#[cfg(not(any(feature = "fuzz", feature = "bench")))]
mod functions;
mod incremental;
mod incremental_blob;
pub use incremental_blob::Blob;
mod info;
#[cfg(all(feature = "json", not(any(feature = "fuzz", feature = "bench"))))]
mod json;
#[cfg(not(any(feature = "fuzz", feature = "bench")))]
mod numeric;
mod parameters;
#[cfg(feature = "percentile")]
mod percentile;
mod pragma;
mod progress;
mod pseudo;
mod regexp;
#[cfg(feature = "series")]
mod series;
mod stack;
mod statement;
mod stats;
#[cfg(feature = "time")]
mod time;
mod translate;
mod util;
#[cfg(feature = "uuid")]
mod uuid;
#[cfg(not(any(feature = "fuzz", feature = "bench")))]
mod vdbe;
pub mod vtab;

#[cfg(any(feature = "fuzz", feature = "bench"))]
pub use function::MathFunc;
pub use function::{Deterministic, ExternalFunc, Func, ScalarFunc};
/// The ENCODE of the built-in date and time types, also used by the PostgreSQL
/// frontend to check input in `pg_input_is_valid`.
/// The printf engine backing the SQL printf()/format() functions, also used
/// by the C API's sqlite3_mprintf/sqlite3_snprintf so both share one
/// formatting implementation.
pub use functions::printf::{exec_printf_values, printf_c_arg_plan, PrintfCArg};

use crate::ast::Cmd;
use crate::{
    busy::{BusyHandler, BusyHandlerCallback},
    index_method::IndexMethod,
    schema::Trigger,
    sync::{atomic::AtomicBool, Arc, RwLock},
    vdbe::metrics::ConnectionMetrics,
};
pub use rustc_hash::{FxHashMap as HashMap, FxHashSet as HashSet};
use schema::Schema;
use std::time::Duration;
use storage::sqlite3_ondisk::PageSize;
use tracing::instrument;
pub use translate::alter::REPEATED_UNIQUE_COLUMNS_NOT_SUPPORTED;
pub use translate::collate::{
    GENERATION_EXPRESSION_NOT_IMMUTABLE, INDEX_EXPRESSION_NOT_IMMUTABLE,
    INDEX_PREDICATE_NOT_IMMUTABLE,
};
pub use translate::emitter::TransactionMode;
use turso_macros::AtomicEnum;

pub use crate::ast::EqpFormat;
pub use cdc::{
    CaptureDataChangesExt, CaptureDataChangesInfo, CaptureDataChangesMode, CdcVersion,
    CDC_VERSION_CURRENT,
};
#[cfg(feature = "simulator")]
pub use connection::SubqueryUnnestingMode;
pub(crate) use connection::TransactionState;
pub use connection::{
    resolve_ext_path, Connection, ReparseSchemaState, Row, StepResult, StorageStats,
    StorageStatsRead, SymbolTable,
};
pub use connection_hooks::{ConnectionHooks, SavepointMemo};
pub use database::is_memory_like;
#[cfg(feature = "simulator")]
pub use database::{clear_database_registry, SharedWalTestingSnapshot};
pub use database::{
    ConnectAsyncState, ConnectOpts, Database, DatabaseAllocators, DatabaseOpts, EncryptionOpts,
    OpenDbAsyncPhase, OpenDbAsyncState, OpenOptions, SharedWalCoordinationOpenTelemetryMode,
    SharedWalOpenTelemetry,
};
pub(crate) use database::{DatabaseCatalog, InitState};
#[cfg(test)]
pub(crate) use database::{DatabaseKey, RegistryEntry, DATABASE_MANAGER};
pub use dialect::{
    AccessStatement, AddColumn, AddConstraint, AlterColumn, AutomaticIndex, Catalog, CatalogApply,
    CatalogCmd, CmdContext, CmdOrigin, CreateFunction, CreateIndex, CreateMaterializedView,
    CreateSchema, CreateSequence, CreateTable, CreateTrigger, CreateType, CreateView,
    CreateVirtualTable, Dependent, DependentObject, Dialect, DialectChecks, DialectTyping,
    DropColumn, DropFunction, DropIndex, DropSchema, DropSequence, DropTable, DropTrigger,
    DropType, DropView, EnumLabelChange, FunctionScope, NewOwner, OwnerColumn, RelationName,
    RenameColumn, RenameTable, RewrittenTrigger, RewrittenView, SqlFunction, SqlFunctionLookup,
    SqliteCatalog, StatementTimes, TableText, TempTriggerOfRenamedTable,
};
pub use error::{
    io_error, AggregateClause, CompletionError, ConstraintKind, ConstraintViolation, DialectError,
    ForeignKeyViolation, LimboError, SQLITE_CONSTRAINT_UNIQUE, SQLITE_ERROR,
};
pub use function::ContextCollationFunction;
#[cfg(feature = "io_memory_yield")]
pub use io::MemoryYieldIO;
#[cfg(all(feature = "fs", target_family = "unix", not(miri)))]
pub use io::UnixIO;
#[cfg(all(feature = "fs", target_os = "linux", feature = "io_uring", not(miri)))]
pub use io::UringIO;
#[cfg(all(
    feature = "fs",
    target_os = "windows",
    feature = "experimental_win_iocp",
    not(miri)
))]
pub use io::WindowsIOCP;
pub use io::{
    clock::{Clock, MonotonicInstant, WallClockInstant},
    get_registered_io, list_registered_io, register_io, unregister_io, Buffer, Completion,
    CompletionType, File, GroupCompletion, MemoryIO, OpenFlags, PlatformIO, SharedBufferData,
    SyscallIO, WriteCompletion, IO,
};
pub use namespace::{NamespaceId, NamespaceRef, Qualifier, Qualifiers};
pub use numeric::{
    decimal::{
        fit_stored_numeric, format_numeric_text, numeric_arithmetic, numeric_function,
        numeric_typmod_error, stored_numeric_from_text, stored_numeric_text, Decimal,
        NumericFunction, NumericOperator,
    },
    double::Double,
    Numeric,
};
pub use schema::load::{LoadQuery, LoadStep, QueryFailure, SchemaLoad};
pub use security::roles::SessionRole;
pub use statement::{
    ColumnOrigin, ColumnTypeInfo, ColumnTypeKind, Statement, StatementStatusCounter,
};
pub use storage::{
    buffer_pool::BufferPool,
    database::{DatabaseStorage, IOContext},
    encryption::{CipherMode, EncryptionContext, EncryptionKey},
    page_transform::{PageCodec, PageCodecContext, PageCodecHeaderInfo, PageCodecId, PageLocation},
    pager::{Page, PageRef, Pager},
    wal::{
        CheckpointFrameCap, CheckpointMode, CheckpointResult, Wal, WalAutoActions, WalFile,
        WalFileShared,
    },
};
pub use translate::collate::CollationSeq;
pub use translate::expr::{walk_expr, walk_expr_mut, WalkControl};
pub use translate::sequence::{emit_sqlite_sequence_row_read, emit_sqlite_sequence_row_write};
pub use turso_ext::ContextDestructor;
pub use turso_macros::{
    turso_assert, turso_assert_all, turso_assert_eq, turso_assert_greater_than,
    turso_assert_greater_than_or_equal, turso_assert_less_than, turso_assert_less_than_or_equal,
    turso_assert_ne, turso_assert_reachable, turso_assert_some, turso_assert_sometimes,
    turso_assert_sometimes_greater_than, turso_assert_sometimes_greater_than_or_equal,
    turso_assert_sometimes_less_than, turso_assert_sometimes_less_than_or_equal,
    turso_assert_unreachable, turso_debug_assert, turso_soft_unreachable,
};
pub use types::array_text::{
    array_text, parse_text_array_of_texts, parse_text_array_of_texts_value, parse_text_array_value,
    read_text_array_of_texts, text_array_literal, ArrayTextError,
};
pub use types::{IOResult, Value, ValueBlob, ValueRef};
pub use util::{
    database_path_from_uri, rewrite_select_expressions, walk_schema_expressions, IOExt,
    SchemaExprOwner,
};
pub use vdbe::array::{array_contains_all, array_leaves, array_values_from_any};
pub use vdbe::array_value::ArrayValue;
pub use vdbe::builder::{CursorType, ProgramBuilder};
pub use vdbe::insn::{
    to_u32, CmpInsFlags, IdxInsertFlags, InsertFlags, Insn, RegisterOrLiteral, TypeText,
};
pub use vdbe::metrics::CursorWork;
pub use vdbe::{
    builder::QueryMode, explain::EXPLAIN_COLUMNS, explain::EXPLAIN_QUERY_PLAN_COLUMNS,
    explain::EXPLAIN_QUERY_PLAN_JSON_COLUMNS, BranchOffset, FromValueRow, PrepareContext,
    PreparedProgram, Program, Register,
};
pub use vtab::{InternalVirtualTable, InternalVirtualTableCursor, VirtualTable};

/// Database index for the main database (always 0 in SQLite).
pub const MAIN_DB_ID: usize = 0;

mod turso_types_vtab;

/// Database index for the temp database (always 1 in SQLite).
pub const TEMP_DB_ID: usize = 1;

/// First database index used for ATTACH-ed databases.
/// SQLite reserves 0 for "main" and 1 for "temp", so attached databases
/// start at index 2.
pub const FIRST_ATTACHED_DB_ID: usize = 2;

/// Sentinel used when a SQL schema qualifier references an attached
/// database name that cannot be resolved against the current
/// connection's attached catalog (e.g. after reloading a
/// `CREATE TEMP TRIGGER tr ON aux.x ...` row from `temp.sqlite_schema`
/// without `aux` being attached). Stored in
/// `Trigger::target_database_id` so filters never accidentally match a
/// real database. Never equal to any real db id — guaranteed by
/// `usize::MAX`.
pub const INVALID_DB_ID: usize = usize::MAX;

/// Returns true if the database index refers to "main" or "temp"
pub const fn is_main_or_temp_db(database_id: usize) -> bool {
    database_id == MAIN_DB_ID || database_id == TEMP_DB_ID
}

/// Returns true if the database index refers to an attached database
/// (i.e. not "main" and not "temp").
pub const fn is_attached_db(database_id: usize) -> bool {
    database_id >= FIRST_ATTACHED_DB_ID
}

pub type Result<T, E = LimboError> = std::result::Result<T, E>;

#[derive(Debug, AtomicEnum, Clone, Copy, PartialEq, Eq)]
pub enum SyncMode {
    Off = 0,
    Normal = 1,
    Full = 2,
}

/// Control where temporary tables and indices are stored.
/// Matches SQLite's PRAGMA temp_store values:
/// - 0 = DEFAULT (use compile-time default, which is FILE)
/// - 1 = FILE (always use temp files on disk)
/// - 2 = MEMORY (always use in-memory storage)
#[derive(Debug, AtomicEnum, Clone, Copy, PartialEq, Eq, Default)]
pub enum TempStore {
    #[default]
    Default = 0,
    File = 1,
    Memory = 2,
}

/// Isolation level of a `BEGIN CONCURRENT` transaction in MVCC mode.
/// Other transactions are serial and need no choice.
#[derive(Debug, AtomicEnum, Clone, Copy, PartialEq, Eq, Default)]
pub enum IsolationLevel {
    /// Snapshot isolation (SI): reads see the snapshot at the begin timestamp, and
    /// COMMIT checks only the write set.
    #[default]
    Snapshot = 0,
    Serializable = 1,
}

impl IsolationLevel {
    /// The level that a user-written name stands for, ignoring ASCII case.
    pub fn parse(value: &[u8]) -> Option<Self> {
        if value.eq_ignore_ascii_case(b"snapshot") {
            Some(Self::Snapshot)
        } else if value.eq_ignore_ascii_case(b"serializable") {
            Some(Self::Serializable)
        } else {
            None
        }
    }

    /// The lowercase name of the level, as `parse` accepts it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Snapshot => "snapshot",
            Self::Serializable => "serializable",
        }
    }
}

pub(crate) type MvStore = mvcc::MvStore<mvcc::MvccClock, alloc::DynAllocator>;

pub(crate) type MvCursor = mvcc::cursor::MvccLazyCursor<mvcc::MvccClock, alloc::DynAllocator>;
