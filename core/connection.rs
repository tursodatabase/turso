#[cfg(feature = "conn_raw_api")]
use crate::alloc::TryClone;
use crate::connection_hooks::{ConnectionContext, ConnectionHooks, SavepointMemo};
use crate::error::io_error;
use crate::incremental::view::TransactionChanges;
#[cfg(any(test, injected_yields))]
use crate::mvcc::yield_points::{FailureInjector, YieldInjector};
use crate::namespace::{NamespaceId, NamespaceRef, Qualifier, Qualifiers};
use crate::schema::ident::Ident;
use crate::security::roles::RoleId;
use crate::state_machine::StateMachine;
use crate::statement::{SqlText, StatementOrigin};
use crate::storage::encryption::{encryption_pragma_refused, EncryptionSetting};
use crate::storage::{checksum::CHECKSUM_REQUIRED_RESERVED_BYTES, pager::SavepointResult};
use crate::sync::{
    atomic::{
        AtomicBool, AtomicI32, AtomicI64, AtomicIsize, AtomicU32, AtomicU64, AtomicU8, Ordering,
    },
    Arc, Mutex, OnceLock, RwLock,
};
use crate::translate::catalog::{namespace_usage_denied, role_may_use_namespace};
use crate::types::IOResult;
#[cfg(all(feature = "fs", feature = "conn_raw_api"))]
use crate::types::{WalFrameInfo, WalState};
#[cfg(feature = "fs")]
use crate::util::{OpenMode, OpenOptions};
use crate::vdbe::builder::ProgramBuilder;
use crate::vdbe::insn::{DeferredFkCounter, Insn};
use crate::vdbe::MvccCommitStateMachine;
#[cfg(all(feature = "fs", feature = "conn_raw_api"))]
use crate::Page;
use crate::{
    ast, function,
    io::{MemoryIO, IO},
    progress::{ProgressHandler, ProgressHandlerCallback},
    translate,
    translate::collate::TextCollation,
    util::IOExt,
    vdbe, AtomicSyncMode, AtomicTempStore, BusyHandler, BusyHandlerCallback,
    CaptureDataChangesInfo, CheckpointMode, CheckpointResult, CipherMode, Cmd, Completion,
    ConnectOpts, ConnectionMetrics, Database, DatabaseCatalog, DatabaseOpts, Duration,
    EncryptionKey, IndexMethod, LimboError, MvStore, OpenFlags, PageSize, Pager, Program,
    QueryMode, Result, Schema, Statement, SyncMode, TransactionMode, Trigger, Value, VirtualTable,
    WalAutoActions, WallClockInstant,
};
use crate::{is_memory_like, turso_assert};
use crate::{MAIN_DB_ID, TEMP_DB_ID};
use arc_swap::ArcSwap;
use rustc_hash::{FxHashMap as HashMap, FxHashSet as HashSet};
use smallvec::SmallVec;
use std::any::Any;
use std::borrow::Cow;

use crate::security::roles::SessionRole;
use std::fmt::Display;
use std::ops::Deref;
#[cfg(feature = "simulator")]
use std::path::Path;
#[cfg(not(target_family = "wasm"))]
use tempfile::TempDir;
use tracing::{instrument, Level};
use turso_macros::{turso_assert_ne, AtomicEnum};

mod reparse;
pub use reparse::{ReparseSchemaInner, ReparseSchemaState};

#[cfg(feature = "simulator")]
fn db_identity_for_testing(db_path: &Path) -> Result<(u32, u32)> {
    let bytes =
        std::fs::read(db_path).map_err(|e| io_error(e, "read db header for simulator testing"))?;
    let db_header_size = crate::storage::sqlite3_ondisk::DatabaseHeader::SIZE;
    if bytes.len() < db_header_size {
        return Err(LimboError::InternalError(format!(
            "database file is smaller than the header: got {}, need at least {}",
            bytes.len(),
            db_header_size
        )));
    }
    let db_size_pages = u32::from_be_bytes(bytes[28..32].try_into().unwrap());
    let crc = crc32c::crc32c(&bytes[..db_header_size]);
    Ok((db_size_pages, crc))
}

#[derive(Clone, AtomicEnum, Copy, PartialEq, Eq, Debug)]
pub enum TransactionState {
    Write {
        schema_did_change: bool,
    },
    Read,
    /// PendingUpgrade remembers what transaction state was before upgrade to write (has_read_txn is true if before transaction were in Read state)
    /// This is important, because if we failed to initialize write transaction immediatley - we need to end implicitly started read txn (e.g. for simiple INSERT INTO operation)
    /// But for late upgrade of transaction we should keep read transaction active (e.g. BEGIN; SELECT ...; INSERT INTO ...)
    PendingUpgrade {
        has_read_txn: bool,
    },
    Pending {
        concurrent: bool,
    },
    None,
}

impl TransactionState {
    pub(crate) fn no_btree_tx_open(&self) -> bool {
        matches!(self, Self::None | Self::Pending { .. })
    }

    fn is_pending_concurrent(&self) -> bool {
        matches!(self, Self::Pending { concurrent: true })
    }
}

pub(crate) struct TempDatabase {
    pub(crate) db: Arc<Database>,
    pub(crate) pager: Arc<Pager>,
    #[cfg(not(target_family = "wasm"))]
    _temp_dir: Option<TempDir>,
}

/// All of the connection-local state needed to manage the `TEMP` schema.
///
/// Grouped so that anything that touches the temp database (the pager,
/// the last committed schema snapshot, the dirty-schema flag) lives in
/// one place. The individual fields keep their own locks because their
/// access patterns differ: `database` is read on every temp-qualified
/// lookup while `committed_schema` is only touched at commit/rollback
/// boundaries, and `schema_did_change` is flipped from inside `SetCookie`.
pub(crate) struct TempDbContext {
    /// Per-connection temp database (`TEMP_DB_ID`/schema `temp`).
    /// Lazily initialized on first temp DDL. Boxed, because most
    /// connections make no temp database, and each connection keeps this
    /// field.
    pub(crate) database: RwLock<Option<Box<TempDatabase>>>,
    /// Last committed snapshot of `database.read().as_ref().unwrap().db.schema`.
    /// Updated on successful commit and consulted on full-txn rollback
    /// to restore the in-memory temp schema (there is no shared
    /// `Database::schema` for temp the way main has). `None` until the
    /// first temp DDL is committed; a rollback with `None` resets the
    /// temp schema to empty.
    committed_schema: RwLock<Option<Arc<Schema>>>,
    /// Set by `SetCookie` when a temp DDL runs; read by commit/rollback
    /// to decide whether to snapshot/restore. Cleared on transaction
    /// end. Mirrors the `schema_did_change` field inside
    /// `TransactionState::Write` for the main DB.
    schema_did_change: AtomicBool,
}

impl TempDbContext {
    pub(crate) fn new() -> Self {
        Self {
            database: RwLock::new(None),
            committed_schema: RwLock::new(None),
            schema_did_change: AtomicBool::new(false),
        }
    }
}

/// The foreign key violations that a transaction counts until COMMIT, one
/// count for each [DeferredFkCounter]. Savepoints and statements keep a copy
/// and give it back when they roll back.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct DeferredFkViolations {
    deferred_keys: isize,
    immediate_keys: isize,
}

impl DeferredFkViolations {
    /// The number of violations that make COMMIT fail.
    pub(crate) fn total(self) -> isize {
        self.deferred_keys + self.immediate_keys
    }
}

#[derive(Debug, Clone)]
pub(crate) struct NamedSavepointFrame {
    pub(crate) name: String,
    pub(crate) starts_transaction: bool,
    pub(crate) deferred_fk_violations: DeferredFkViolations,
    /// Snapshot of `conn.schema` taken at SAVEPOINT begin. Used by
    /// ROLLBACK TO to restore the in-memory main schema without re-
    /// reading sqlite_schema from disk — disk reparse from inside a
    /// vdbe opcode would block on cursor I/O (and additionally, for
    /// sequences, on `prepare_internal + run_with_row_callback`),
    /// violating the vdbe async contract. Cheap to capture: bumps
    /// the `Arc<Schema>` refcount. DDL after SAVEPOINT goes through
    /// `Connection::with_schema_mut` which uses `Arc::make_mut`, so
    /// the snapshot keeps pointing to the pre-DDL schema even when
    /// the current schema diverges.
    pub(crate) main_schema_snapshot: Arc<Schema>,
    /// Snapshot of `temp_db.db.schema` taken at SAVEPOINT begin. `None`
    /// when the temp database had not been initialized yet. Used by
    /// ROLLBACK TO to restore the in-memory temp schema after the
    /// on-disk pages have been rolled back via the mirror call.
    pub(crate) temp_schema_snapshot: Option<Arc<Schema>>,
    /// Snapshot of the connection-local `database_schemas` map at
    /// SAVEPOINT begin. Cheap — values are `Arc`. Used by ROLLBACK TO
    /// to restore staged DDL on attached databases.
    pub(crate) staged_schema_snapshot: HashMap<usize, Arc<Schema>>,
    pub(crate) hooks_memo: Option<SavepointMemo>,
}

/// Info returned by `rollback_named_savepoint_frame` so callers can
/// restore in-memory schema state after the pager has rolled back.
pub(crate) struct RollbackFrameInfo {
    pub(crate) main_schema_snapshot: Arc<Schema>,
    pub(crate) temp_schema_snapshot: Option<Arc<Schema>>,
    pub(crate) staged_schema_snapshot: HashMap<usize, Arc<Schema>>,
    pub(crate) hooks_memo: Option<SavepointMemo>,
}

struct SchemaReparseGuard {
    connection: Arc<Connection>,
}

impl Drop for SchemaReparseGuard {
    fn drop(&mut self) {
        self.connection
            .schema_reparse_in_progress
            .store(false, Ordering::SeqCst);
    }
}

/// Test-only control over correlated-subquery rewrites.
#[cfg(feature = "simulator")]
#[derive(Debug, AtomicEnum, Clone, Copy, PartialEq, Eq)]
pub enum SubqueryUnnestingMode {
    /// Let the cost model choose between the correlated and rewritten plans.
    Auto = 0,
    /// Keep the original correlated plan.
    Disabled = 1,
    /// Use the rewritten plan whenever the rewrite applies.
    Forced = 2,
}

/// Re-entrant driver state for
/// [`Connection::load_sequence_descriptors_via_sql_nonblock`]. Walks every
/// `__turso_internal_seq_*` backing table and registers its descriptor,
/// carrying the worklist and the in-flight descriptor read across IO yields.
#[derive(Default)]
pub enum LoadSequenceDescriptorsState {
    #[default]
    Start,
    Reading {
        /// `(backing_table_name, seq_name)` worklist captured from the schema.
        pending: crate::alloc::Vec<(String, String)>,
        /// Index of the backing table currently being read.
        idx: usize,
        /// In-flight descriptor `SELECT`, created lazily per backing table.
        stmt: Option<Box<Statement>>,
        /// Descriptor row `(start, inc, min, max, cycle)` captured from `stmt`.
        meta: Option<(i64, i64, i64, i64, bool)>,
        /// Sequence reconstructed from `meta`, retained while the watermark
        /// query yields IO.
        seq: Option<crate::schema::Sequence>,
        /// In-flight watermark `SELECT`, created after `seq` is known.
        watermark_stmt: Option<Box<Statement>>,
        /// Watermark row `(value, is_called)` captured from `watermark_stmt`.
        watermark_row: Option<(i64, bool)>,
    },
}

/// Re-entrant driver state for
/// [`Connection::sync_autoincrement_backing_tables_from_sqlite_sequence_nonblock`].
#[derive(Default)]
pub enum SyncAutoincrementState {
    #[default]
    Start,
    /// Reading all `(name, seq)` rows from `sqlite_sequence`.
    ReadSeqRows {
        stmt: Box<Statement>,
        rows: Vec<(String, i64)>,
    },
    /// Per table: read its sequence row, and advance it if it is behind
    /// `sqlite_sequence`.
    Process {
        rows: Vec<(String, i64)>,
        idx: usize,
        sub: SyncRowStep,
    },
    /// Committing the MVCC transaction the sync statements ran in.
    Commit {
        mv_store: Arc<MvStore>,
        state_machine: StateMachine<Box<MvccCommitStateMachine>>,
    },
}

/// Per-row sub-state of [`SyncAutoincrementState::Process`].
#[derive(Default)]
pub enum SyncRowStep {
    /// Find `rows[idx]`'s backing table and start reading its sequence row.
    #[default]
    Start,
    /// Reading `(value, is_called)` of the backing table row with the largest value.
    ReadSequenceRow {
        backing_table_name: String,
        seq: Arc<crate::schema::Sequence>,
        stmt: Option<Box<Statement>>,
        sequence_row: Option<(i64, bool)>,
    },
    /// Running the `INSERT OR REPLACE` watermark upsert.
    Upsert { stmt: Box<Statement> },
}

#[derive(Default)]
struct StatementActivity {
    explicit_checkpoint_active: bool,
}

pub(crate) struct ExplicitCheckpointGuard {
    activity: Arc<Mutex<StatementActivity>>,
    pager: Arc<Pager>,
}

impl Drop for ExplicitCheckpointGuard {
    fn drop(&mut self) {
        if self.pager.is_checkpointing() {
            self.pager.cleanup_after_checkpoint_failure();
        }
        let mut activity = self.activity.lock();
        turso_assert!(
            activity.explicit_checkpoint_active,
            "dropping an inactive explicit checkpoint guard"
        );
        activity.explicit_checkpoint_active = false;
    }
}

/// How much storage the main database uses, read by
/// [`Connection::storage_stats`].
///
/// The pages of the database are `file_bytes`, which is `used_bytes` plus
/// `free_bytes`. The MVCC logical log is not made of pages, so no other
/// size counts `logical_log_bytes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StorageStats {
    page_size: u32,
    page_count: u32,
    /// Less than `page_count`, or 0 in a database without pages:
    /// [`StorageStatsRead::read`] refuses a header that counts otherwise.
    freelist_count: u32,
    logical_log_bytes: u64,
}

impl StorageStats {
    /// The page size in bytes, as `PRAGMA page_size` returns it.
    pub fn page_size(&self) -> u32 {
        self.page_size
    }

    /// The pages in the database, as `PRAGMA page_count` returns it. Under
    /// MVCC this counts the pages as of the last checkpoint of the logical
    /// log: rows committed since then are only in the log.
    pub fn page_count(&self) -> u32 {
        self.page_count
    }

    /// The unused pages, as `PRAGMA freelist_count` returns it. Under MVCC,
    /// as of the last checkpoint, like `page_count`.
    pub fn freelist_count(&self) -> u32 {
        self.freelist_count
    }

    /// The bytes written to the MVCC logical log since its last checkpoint,
    /// which holds every change committed since then, deleted and replaced
    /// rows included. 0 without MVCC.
    pub fn logical_log_bytes(&self) -> u64 {
        self.logical_log_bytes
    }

    /// The bytes of all the pages of the database, used and free. After a
    /// `TRUNCATE` checkpoint that copies all of the WAL, the database file
    /// has this size. At other times the file can be smaller, because some
    /// pages are only in the WAL, or larger, because only that checkpoint
    /// makes the file shorter.
    pub fn file_bytes(&self) -> u64 {
        u64::from(self.page_size) * u64::from(self.page_count)
    }

    /// The bytes of the unused pages. They stay in the database file, and
    /// the database uses them again before it makes the file larger.
    pub fn free_bytes(&self) -> u64 {
        u64::from(self.page_size) * u64::from(self.freelist_count)
    }

    /// The bytes of the pages that are not free: `file_bytes` without
    /// `free_bytes`. These pages hold the schema, the tables and the
    /// indexes. Under MVCC, as of the last checkpoint, like `page_count`.
    #[turso_macros::spec(
        requires: self.freelist_count <= self.page_count,
        ensures: |out| *out + self.free_bytes() == self.file_bytes(),
    )]
    pub fn used_bytes(&self) -> u64 {
        u64::from(self.page_size) * u64::from(self.page_count - self.freelist_count)
    }
}

/// A read of [`StorageStats`], started by [`Connection::storage_stats`].
pub struct StorageStatsRead {
    connection: Arc<Connection>,
    statement: Option<Statement>,
    stats: Option<StorageStats>,
}

impl StorageStatsRead {
    /// Reads the counts with a query of the engine's own, which the role the
    /// connection's user set does not limit. It runs like a top-level
    /// statement, in its own read transaction when no transaction is open.
    /// Returns [`IOResult::IO`] when the query waits for storage: wait for
    /// the completions and call `read` again. Do not run other statements
    /// on the connection until it returns [`IOResult::Done`] or an error,
    /// or until this value is dropped. Returns [`LimboError::Corrupt`]
    /// when the header counts free pages, but not more pages than free
    /// pages. That error is about the read only: it does not undo a write
    /// that the caller made before the read.
    pub fn read(&mut self) -> Result<IOResult<StorageStats>> {
        let statement = match &mut self.statement {
            Some(statement) => statement,
            None => self
                .statement
                .insert(self.connection.prepare_engine_metadata_read(
                "SELECT * FROM pragma_page_size(), pragma_page_count(), pragma_freelist_count()",
            )?),
        };
        let stats = &mut self.stats;
        crate::return_if_io!(statement.run_with_row_callback_nonblock(|row| {
            let count = |idx| {
                u32::try_from(row.get::<i64>(idx)?)
                    .map_err(|_| LimboError::InternalError("negative storage count".to_string()))
            };
            *stats = Some(StorageStats {
                page_size: count(0)?,
                page_count: count(1)?,
                freelist_count: count(2)?,
                logical_log_bytes: 0,
            });
            Ok(())
        }));
        let mut stats = self.stats.ok_or_else(|| {
            LimboError::InternalError("storage stats query returned no row".to_string())
        })?;
        // Page 1 is never free, so the free pages are fewer than the pages.
        // A database without pages has no free pages. Only a damaged header
        // counts otherwise. Without this check the used pages would be 0
        // or a negative count.
        if stats.freelist_count != 0 && stats.freelist_count >= stats.page_count {
            return Err(LimboError::Corrupt(format!(
                "the header counts {} free pages, but only {} pages",
                stats.freelist_count, stats.page_count
            )));
        }
        if let Some(mv_store) = self.connection.mv_store().as_ref() {
            stats.logical_log_bytes = mv_store.logical_log_offset();
        }
        Ok(IOResult::Done(stats))
    }
}

/// The objects that the running statement removes together with its
/// target. A dependent object in the scope does not stop the removal,
/// because the same statement removes it too. The order in which the
/// statement removes the objects does not matter.
#[derive(Clone, Debug)]
pub enum RemovalScope {
    /// Every object of the namespace, for `DROP SCHEMA ... CASCADE`.
    Namespace(NamespaceId),
    /// The tables and views of the main database that one `DROP` or
    /// `TRUNCATE` of several relations, or `DROP ... CASCADE`, drops or
    /// empties.
    Relations(Arc<[(NamespaceId, Ident)]>),
}

impl RemovalScope {
    /// Whether the statement removes the table or view `relation` of
    /// `namespace`: drops it with what it owns, or for `TRUNCATE` deletes
    /// all of its rows.
    pub fn removes(&self, namespace: NamespaceId, relation: &str) -> bool {
        match self {
            Self::Namespace(removed) => *removed == namespace,
            Self::Relations(relations) => relations.iter().any(|(removed_namespace, removed)| {
                *removed_namespace == namespace && removed.is(relation)
            }),
        }
    }
}

/// A stack of triggers: the triggers that a connection executes.
pub struct TriggerStack {
    triggers: RwLock<Vec<Arc<Trigger>>>,
}

impl TriggerStack {
    pub(crate) fn new() -> Self {
        Self {
            triggers: RwLock::new(Vec::new()),
        }
    }

    /// True if `trigger` is on the stack.
    pub(crate) fn contains(&self, trigger: &Arc<Trigger>) -> bool {
        self.triggers.read().iter().any(|t| Arc::ptr_eq(t, trigger))
    }

    pub(crate) fn push(&self, trigger: Arc<Trigger>) {
        tracing::debug!("Starting trigger execution: {}", trigger.name);
        self.triggers.write().push(trigger);
    }

    pub(crate) fn pop(&self) {
        let trigger = self.triggers.write().pop();
        tracing::debug!(
            "Ending trigger execution: {:?}",
            trigger.as_ref().map(|t| &t.name)
        );
    }

    pub fn len(&self) -> usize {
        self.triggers.read().len()
    }

    pub fn is_empty(&self) -> bool {
        self.triggers.read().is_empty()
    }
}

/// A boolean setting of the connection that the compiler reads into prepared
/// statements. Only `Connection::store_setting` changes it. After a change
/// through the Rust API (`Connection::set_compiled_flag`), each prepared
/// statement prepares again before it runs. A flag PRAGMA
/// (`Connection::set_pragma_flag`) leaves that to its `Expire` instruction, as
/// in SQLite.
pub(crate) struct CompiledFlag(AtomicBool);

impl CompiledFlag {
    pub(crate) fn new(value: bool) -> Self {
        Self(AtomicBool::new(value))
    }

    pub(crate) fn get(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/// The name of each `CompiledFlag` of a connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CompiledSetting {
    ForeignKeys,
    DeferForeignKeys,
    IgnoreCheckConstraints,
    AutomaticIndex,
    QueryOnly,
    TxReadOnly,
    RequireWhere,
    CountChanges,
    DqsDml,
    FullColumnNames,
    ShortColumnNames,
    TriggersEnabled,
    WritesStoredValues,
}

/// The MVCC transaction of each attached database, by database id.
type AttachedMvTxs = HashMap<usize, (crate::mvcc::database::TxID, TransactionMode)>;

/// The last value that each sequence gave to a connection, by the database
/// and the normalized name of the sequence.
type SequenceCurrvals = HashMap<(usize, String), i64>;

/// Resumable state of `PRAGMA hexkey = ...` on a locked connection. See
/// [Connection::unlock_nonblock].
#[derive(Default)]
pub(crate) struct UnlockConnectionState {
    database: crate::database::UnlockState,
    step: UnlockConnectionStep,
}

#[derive(Default)]
enum UnlockConnectionStep {
    /// Unlocks the database when it is still locked.
    #[default]
    Database,
    /// Builds a pager with the key, which the sample of the database checks.
    Pager(crate::database::InitState),
    /// Reads the default cache size from page 1, as a new connection does,
    /// and then unlocks the connection.
    CacheSize(Arc<Pager>),
}

impl Drop for UnlockConnectionState {
    fn drop(&mut self) {
        if let UnlockConnectionStep::Pager(init) = &mut self.step {
            init.cancel();
        }
    }
}

/// Database connection handle.
///
/// If you add a setting that affects SQL compilation or execution, make it a
/// `CompiledFlag` when it is a boolean. Otherwise call
/// `bump_prepare_context_generation()` in its setter so cached prepared
/// statements know they need to be reprepared.
pub struct Connection {
    pub db: Arc<Database>,
    context: Option<Arc<dyn Any + Send + Sync>>,
    hooks: Option<Arc<dyn ConnectionHooks>>,
    pub(crate) pager: ArcSwap<Pager>,
    pub(crate) schema: RwLock<Arc<Schema>>,
    /// Per-database schema cache (database_index -> schema)
    /// Loaded lazily to avoid copying all schemas on connection open
    pub(super) database_schemas: RwLock<HashMap<usize, Arc<Schema>>>,
    /// Whether to automatically commit transaction
    pub(crate) auto_commit: AtomicBool,
    /// When the explicit transaction started. Valid only while autocommit is
    /// off; see `start_explicit_transaction`.
    explicit_transaction_start: RwLock<Option<WallClockInstant>>,
    /// The times of the client command being executed, set by a server that
    /// receives commands. See `Connection::set_command_times`. Boxed because
    /// most connections never set them.
    command_times: RwLock<Option<Box<crate::dialect::StatementTimes>>>,
    pub(super) transaction_state: AtomicTransactionState,
    /// True when an unfinished write statement inside an explicit transaction
    /// was reset or dropped and there was no statement savepoint to undo only
    /// that statement. COMMIT must roll back the whole transaction.
    poisoned_tx: AtomicBool,
    last_insert_rowid: AtomicI64,
    pub(crate) changes: AtomicI64,
    pub(crate) total_changes: AtomicI64,
    pub syms: parking_lot::RwLock<SymbolTable>,
    _shared_cache: bool,
    cache_size: AtomicI32,
    /// Page size from the last `PRAGMA page_size` on any database of this connection, or 0.
    /// Like SQLite's `db->nextPagesize`, `VACUUM INTO` uses it for the output database.
    pub(super) next_page_size: AtomicU32,
    /// Allowed automatic WAL maintenance actions for this connection.
    /// Stored as the `bits()` of a `WalAutoActions`. Default is
    /// `WalAutoActions::all_enabled()`. `wal_auto_actions_disable` clears
    /// every bit, opting out of both auto-checkpoint and WAL header
    /// restart — sync-engine consumers rely on the latter staying disabled
    /// because rotating the WAL header invalidates their published
    /// watermarks.
    wal_auto_actions: AtomicU8,
    wal_autocheckpoint: AtomicU32,
    /// Whether MVCC commits should include portable logical-change metadata in
    /// the logical log.
    ///
    /// This is off by default because the metadata is only useful for raw-log
    /// consumers such as sync clients.
    #[cfg(feature = "conn_raw_api")]
    portable_logical_changes_enabled: AtomicBool,
    #[cfg(feature = "conn_raw_api")]
    mvcc_log_metadata: RwLock<HashMap<String, String>>,
    capture_data_changes: RwLock<Option<CaptureDataChangesInfo>>,
    /// CDC v2: transaction ID for grouping CDC records by transaction.
    /// -1 means unset (will be assigned on first CDC write in the transaction).
    cdc_transaction_id: AtomicI64,
    closed: AtomicBool,
    /// Per-connection state for the `TEMP` schema (pager, last-committed
    /// snapshot, dirty-schema flag). See `TempDbContext`.
    pub(crate) temp: TempDbContext,
    /// Attached databases
    pub(super) attached_databases: RwLock<DatabaseCatalog>,
    /// The names that qualify object names in SQL, each referring to a
    /// database.
    pub(super) qualifiers: Qualifiers,
    /// The namespace names that a name without a namespace is looked up
    /// through, in order. None means main, then the other databases by id.
    search_path: RwLock<Option<Vec<String>>>,
    /// Set before the first temp or attached database is installed and
    /// never cleared, so the statement paths that visit the non-main pagers
    /// can skip the catalog locks while no such pager can exist.
    pub(super) has_non_main_pagers: AtomicBool,
    query_only: CompiledFlag,
    /// True while a READ ONLY transaction is active. Cleared when the
    /// transaction ends (COMMIT, ROLLBACK, or any implicit rollback).
    /// Unlike query_only, this is per-transaction: it resets automatically
    /// when the transaction ends, so it is safe to use for BEGIN READ ONLY.
    tx_read_only: CompiledFlag,
    vdbe_trace: AtomicBool,
    /// If enabled, the UPDATE/DELETE statements must have a WHERE clause
    dml_require_where: CompiledFlag,
    /// PRAGMA count_changes: when ON, each INSERT, UPDATE and DELETE returns
    /// one row with the number of rows it changed.
    count_changes: CompiledFlag,
    /// PRAGMA fts_merge_threshold: number of visible FTS index segments a
    /// statement flush may leave behind before the write path merges them.
    /// 0 disables write-path merging.
    fts_merge_threshold: AtomicI64,
    /// SQLite DQS misfeature: when ON (default), unresolved double-quoted identifiers
    /// in DML statements fall back to string literals instead of raising an error.
    dqs_dml: CompiledFlag,
    /// Deprecated pragma: when ON, column names include table prefix (TABLE.COLUMN)
    full_column_names: CompiledFlag,
    /// Deprecated pragma: when ON (default), column refs use just the column name
    short_column_names: CompiledFlag,
    /// Simulator-only planner control used by the differential fuzzer.
    #[cfg(feature = "simulator")]
    subquery_unnesting_mode: AtomicSubqueryUnnestingMode,
    /// Per-connection runtime extension loading flag.
    enable_load_extension: AtomicBool,
    /// Cumulative count of autonomous sequence inner-tx retries (each
    /// `WriteWriteConflict` / `BusySnapshot` / `Conflict` that
    /// `op_sequence_commit_inner_tx` absorbs via its retry budget bumps
    /// this). Lives on the connection rather than `ProgramState` because
    /// autocommit nextval/setval allocates a fresh `ProgramState` per
    /// statement — the per-state counter resets on every Step and can't
    /// witness across-statement contention. Tests use this counter to
    /// assert the hot path is conflict-free: any non-zero increment on
    /// a non-CYCLE nextval means inline backing-table compaction
    /// (or another contended write) was reintroduced.
    pub(crate) sequence_inner_retries: AtomicU64,
    /// Next value returned by the test-only `test_nondet_counter()` function.
    #[cfg(feature = "test_helper")]
    pub(crate) test_nondet_counter: AtomicI64,
    mv_tx: RwLock<Option<(crate::mvcc::database::TxID, TransactionMode)>>,
    /// Per-attached-database MVCC transactions.
    /// Main DB uses `mv_tx` above for zero-cost hot path access. None until
    /// the first transaction on an attached database, because most
    /// connections attach no MVCC database.
    attached_mv_txs: RwLock<Option<Box<AttachedMvTxs>>>,
    #[cfg(any(test, injected_yields))]
    yield_injector: RwLock<Option<Arc<dyn YieldInjector>>>,
    #[cfg(any(test, injected_yields))]
    failure_injector: RwLock<Option<Arc<dyn FailureInjector>>>,
    #[cfg(any(test, injected_yields))]
    yield_instance_id_counter: AtomicU64,

    /// Ordered row changes captured once per connection transaction, with
    /// consumer indexes for materialized-view maintenance.
    pub(crate) transaction_changes: crate::incremental::view::TransactionChanges,
    /// Prepared IVM bytecode keyed by schema epoch and physical view layout.
    pub(crate) maintenance_program_cache:
        crate::incremental::vdbe_maintenance::MaintenanceProgramCache,
    /// Connection-level metrics aggregation
    pub metrics: RwLock<ConnectionMetrics>,
    /// Greater than zero if connection executes a program within a program
    /// This is necessary in order for connection to not "finalize" transaction (commit/abort) when program ends
    /// (because parent program is still pending and it will handle "finalization" instead)
    ///
    /// The state is integer as we may want to spawn deep nested programs (e.g. Root -[run]-> S1 -[run]-> S2 -[run]-> ...)
    /// and we need to track current nestedness depth in order to properly understand when we will reach the root back again
    nestedness: AtomicI32,
    /// The triggers that run now, the innermost last. A trigger does not fire
    /// while it runs (see `op_program`), but other triggers on the same table
    /// fire.
    pub executing_triggers: TriggerStack,
    /// The key of the main database. It is set when the connection is
    /// created, or one time by `PRAGMA cipher` and `PRAGMA hexkey`. Boxed,
    /// because only the connections of an encrypted database have a key,
    /// and inline it takes 33 bytes.
    pub(crate) encryption_key: OnceLock<Box<EncryptionKey>>,
    /// The value that `PRAGMA cipher` or `PRAGMA hexkey` accepted while the
    /// other value is not known yet.
    pending_encryption: Mutex<Option<EncryptionSetting>>,
    /// True while `pending_encryption` holds a value. Lets each statement
    /// check for an incomplete encryption setup without taking the lock.
    encryption_setup_pending: AtomicBool,
    /// True when the connection refuses `PRAGMA cipher = ...` and
    /// `PRAGMA hexkey = ...`. See [Connection::disable_encryption_pragmas].
    encryption_pragmas_disabled: AtomicBool,
    /// True while the connection has no key for its encrypted database. See
    /// [Connection::is_locked].
    locked: AtomicBool,
    sync_mode: AtomicSyncMode,
    temp_store: AtomicTempStore,
    data_sync_retry: AtomicBool,
    /// Busy handler for lock contention
    /// Default is BusyHandler::None (return SQLITE_BUSY immediately)
    busy_handler: RwLock<BusyHandler>,
    /// Step-based progress callback for SQLite-compatible cancellation hooks.
    progress_handler: ProgressHandler,
    /// Maximum execution time for a single statement on this connection.
    /// `Duration::ZERO` means disabled.
    query_timeout_ms: AtomicU64,
    /// True when sqlite3_interrupt()-style cancellation is pending for active root statements.
    interrupt_requested: AtomicBool,
    /// Whether this is an internal connection used for MVCC bootstrap
    is_mvcc_bootstrap_connection: AtomicBool,
    /// Whether pragma foreign_keys=ON for this connection
    fk_pragma: CompiledFlag,
    /// What the statements that this connection prepares remove together
    /// with their targets. Boxed because most connections never set it.
    removal_scope: RwLock<Option<Box<RemovalScope>>>,
    /// Whether pragma defer_foreign_keys=ON for this connection
    defer_fk_pragma: CompiledFlag,
    /// The count of [DeferredFkCounter::DeferredKeys].
    fk_deferred_violations_of_deferred_keys: AtomicIsize,
    /// The count of [DeferredFkCounter::ImmediateKeys].
    fk_deferred_violations_of_immediate_keys: AtomicIsize,
    /// Whether non-TEMP triggers fire for statements prepared on this
    /// connection. TEMP triggers always fire, matching SQLite's
    /// `SQLITE_DBCONFIG_ENABLE_TRIGGER`. Not exposed as a PRAGMA: a SQL
    /// client must not be able to turn off triggers a database relies on
    /// for its own rules. Only a Rust API caller (the sync engine's row
    /// replay) can set it.
    triggers_enabled: CompiledFlag,
    /// Whether INSERT and UPDATE statements prepared on this connection write
    /// the values they are given as values that a table already stored,
    /// without converting them. Set only on the connection VACUUM builds its copy of
    /// the database with, like SQLite's `DBFLAG_Vacuum`.
    writes_stored_values: CompiledFlag,
    /// Number of active top-level write statements on this connection.
    ///
    /// This is currently only 0 or 1. We return Busy instead of allowing a
    /// second same-connection writer to start.
    pub(crate) n_active_writes: AtomicI32,
    /// Number of active root statements currently executing on this connection.
    /// This is Turso's equivalent of SQLite's top-level active-VDBE count
    /// (`db->nVdbeActive`) for user statements, excluding internal helpers and
    /// subprogram execution.
    pub(crate) n_active_root_statements: AtomicI32,
    /// How many of `n_active_root_statements` are parked incremental blob
    /// handles. A blob handle keeps a Root statement open from `blob_open`
    /// until close, but between blob operations it just sits on its row, so
    /// explicit checkpoints subtract these instead of treating them as
    /// statements in progress (SQLite checkpoints fine with open blob
    /// handles; a handle re-positions on its next blob operation after the
    /// checkpoint's cache clear).
    pub(crate) n_active_blob_statements: AtomicI32,
    /// How many unfinished statements have opened a transaction with a
    /// `Transaction` instruction, that is, read or write a database file.
    /// SQLite's `db->nVdbeRead`.
    pub(crate) n_active_read_statements: AtomicI32,
    /// How many of `n_active_read_statements` free a b-tree
    /// (`PreparedProgram::destroys_btree`), as DROP TABLE and DROP INDEX do.
    pub(crate) n_active_destroy_statements: AtomicI32,
    /// How many MVCC commit state machines of this connection exist, from
    /// `CommitStateMachine::new` until they are dropped. While it is above 0,
    /// only the statement stepping the commit may step (see `Statement::_step`).
    pub(crate) n_active_mvcc_commits: AtomicI32,
    /// Prevents root statements and explicit checkpoints from overlapping on this connection.
    statement_activity: Arc<Mutex<StatementActivity>>,
    /// Whether pragma ignore_check_constraints=ON for this connection
    check_constraints_pragma: CompiledFlag,
    automatic_index_pragma: CompiledFlag,
    /// Track when each virtual table instance is currently in transaction.
    /// None until the first virtual table transaction, because most
    /// connections use no virtual table module with transactions.
    pub(crate) vtab_txn_states: RwLock<Option<Box<HashSet<u64>>>>,
    /// One prepared cursor per index-method attachment touched by the active
    /// database transaction. Statement reset transfers cursors here so the
    /// eventual transaction outcome is delivered exactly once per attachment.
    index_method_tx_cursors: Mutex<Vec<crate::index_method::TransactionIndexMethodCursor>>,
    /// True while `index_method_tx_cursors` may be non-empty. Lets every
    /// commit/rollback skip the mutex and sort when no index method was ever
    /// touched — the overwhelmingly common case.
    has_index_method_tx_cursors: crate::sync::atomic::AtomicBool,
    /// Connection-level named savepoint stack used to mirror savepoint state
    /// onto temp/attached databases that start participating after SAVEPOINT.
    named_savepoints: RwLock<Vec<NamedSavepointFrame>>,
    /// True while this connection is rebuilding its schema from sqlite_schema.
    /// Internal helper statements used during reload must not recursively
    /// trigger another schema reparse on the same connection.
    schema_reparse_in_progress: AtomicBool,
    /// Generation counter bumped whenever any setting that affects PrepareContext
    /// changes. Allows prepared statements to cheaply detect when they need to be
    /// reprepared (single u64 comparison instead of rebuilding the full context).
    /// A boolean setting is a `CompiledFlag`, whose only setter increments the
    /// counter. The setter of a setting of another type must increment it.
    pub(crate) prepare_context_generation: AtomicU64,
    /// Per-connection last-returned value for each sequence (for currval()),
    /// by the database and normalized name of the sequence. None until the
    /// first value, because most connections use no sequence.
    sequence_currvals: RwLock<Option<Box<SequenceCurrvals>>>,
    /// The role the session logged in as. `SET ROLE` checks against it.
    session_role: RoleId,
    /// The role whose privileges statements are checked against.
    current_role: RwLock<RoleId>,
}

// SAFETY: This needs to be audited for thread safety.
// See: https://github.com/tursodatabase/turso/issues/1552
crate::assert::assert_send_sync!(Connection);

impl Drop for Connection {
    fn drop(&mut self) {
        if !self.is_closed() {
            // A handle dropped mid-transaction rolls that transaction back
            // below, so parked index-method cursors must receive the same
            // rollback outcome they would get from an explicit close().
            self.index_methods_on_transaction_rolled_back();

            // Roll back any active MVCC transactions so that MvStore entries
            // don't leak and block future checkpoints.  The tx may have
            // already been committed/aborted externally (e.g. by tests that
            // manipulate MvStore directly), so only rollback if still active.
            if let Some(mv_store) = self.db.get_mv_store().as_ref() {
                if let Some(tx_id) = self.get_mv_tx_id() {
                    let pager = self.pager.load();
                    if mv_store.is_tx_rollbackable(tx_id) {
                        mv_store.rollback_tx(tx_id, pager.clone(), self, MAIN_DB_ID);
                    } else {
                        self.set_mv_tx(None);
                    }
                    pager.end_read_tx();
                }
            }
            self.rollback_attached_mvcc_txs(false);

            // Release any WAL locks the connection might be holding.
            // This prevents deadlocks if a connection is dropped (e.g., due to a panic)
            // while holding a read or write lock.
            let pager = self.pager.load();
            if let Some(wal) = &pager.wal {
                if wal.holds_write_lock() {
                    wal.end_write_tx();
                }
                if wal.holds_read_lock() {
                    wal.end_read_tx();
                }
            }

            // Also release WAL locks on all attached database pagers
            self.with_all_attached_pagers_with_index(|attached_pagers| {
                for (_, attached_pager) in attached_pagers {
                    if let Some(wal) = &attached_pager.wal {
                        if wal.holds_write_lock() {
                            wal.end_write_tx();
                        }
                        if wal.holds_read_lock() {
                            wal.end_read_tx();
                        }
                    }
                }
            });

            // A connection that was not closed is still in `n_connections`,
            // unless it is locked (see `Database::n_connections`).
            if !self.is_locked() {
                self.db
                    .n_connections
                    .fetch_sub(1, crate::sync::atomic::Ordering::SeqCst);
            }
        }
        // No cursor or statement reaches the injectors of this connection after
        // the drop, so they no longer count as installed. This runs last, so
        // that the rollback above still reaches the injection points.
        #[cfg(any(test, injected_yields))]
        for installed in [
            self.yield_injector.read().is_some(),
            self.failure_injector.read().is_some(),
        ] {
            if installed {
                crate::mvcc::yield_hooks::count_installed_injector(false);
            }
        }
    }
}

impl Connection {
    /// Builds a connection to `db` that uses `pager` and `schema`, and counts
    /// it in the connections of `db` when it is not locked. The connection
    /// starts in autocommit mode, with the default settings and the built-in
    /// symbols of the database. `locked` is true for a connection without the
    /// key of an encrypted database.
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn new(
        db: &Arc<Database>,
        role: RoleId,
        is_mvcc_bootstrap_connection: bool,
        pager: Arc<Pager>,
        encryption_key: Option<EncryptionKey>,
        default_cache_size: i32,
        context: ConnectionContext,
        schema: Arc<Schema>,
        locked: bool,
    ) -> Arc<Connection> {
        // The connection shares the maps of the built-in symbols until it
        // changes one of them.
        let syms = db.builtin_syms.read().clone();
        let conn = Arc::new(Connection {
            db: db.clone(),
            context: context.value,
            hooks: context.hooks,
            pager: ArcSwap::new(pager),
            schema: RwLock::new(schema),
            database_schemas: RwLock::new(HashMap::default()),
            auto_commit: AtomicBool::new(true),
            explicit_transaction_start: RwLock::new(None),
            command_times: RwLock::new(None),
            transaction_state: AtomicTransactionState::new(TransactionState::None),
            poisoned_tx: AtomicBool::new(false),
            last_insert_rowid: AtomicI64::new(0),
            changes: AtomicI64::new(0),
            total_changes: AtomicI64::new(0),
            syms: parking_lot::RwLock::new(syms),
            _shared_cache: false,
            cache_size: AtomicI32::new(default_cache_size),
            next_page_size: AtomicU32::new(0),
            wal_auto_actions: AtomicU8::new(WalAutoActions::all_enabled().bits()),
            wal_autocheckpoint: AtomicU32::new(1000),
            #[cfg(feature = "conn_raw_api")]
            portable_logical_changes_enabled: AtomicBool::new(false),
            #[cfg(feature = "conn_raw_api")]
            mvcc_log_metadata: RwLock::new(HashMap::default()),
            capture_data_changes: RwLock::new(None),
            cdc_transaction_id: AtomicI64::new(-1),
            closed: AtomicBool::new(false),
            temp: crate::connection::TempDbContext::new(),
            attached_databases: RwLock::new(DatabaseCatalog::new()),
            qualifiers: crate::Qualifiers::default(),
            search_path: RwLock::new(None),
            has_non_main_pagers: AtomicBool::new(false),
            query_only: CompiledFlag::new(false),
            tx_read_only: CompiledFlag::new(false),
            vdbe_trace: AtomicBool::new(false),
            dml_require_where: CompiledFlag::new(false),
            count_changes: CompiledFlag::new(false),
            fts_merge_threshold: AtomicI64::new(crate::index_method::DEFAULT_FTS_MERGE_THRESHOLD),
            dqs_dml: CompiledFlag::new(true),
            sequence_inner_retries: AtomicU64::new(0),
            #[cfg(feature = "test_helper")]
            test_nondet_counter: AtomicI64::new(0),
            mv_tx: RwLock::new(None),
            attached_mv_txs: RwLock::new(None),
            #[cfg(any(test, injected_yields))]
            yield_injector: RwLock::new(None),
            #[cfg(any(test, injected_yields))]
            failure_injector: RwLock::new(None),
            #[cfg(any(test, injected_yields))]
            yield_instance_id_counter: AtomicU64::new(1),
            transaction_changes: TransactionChanges::with_io(db.io.clone()),
            maintenance_program_cache:
                crate::incremental::vdbe_maintenance::MaintenanceProgramCache::new(),
            metrics: RwLock::new(ConnectionMetrics::new()),
            nestedness: AtomicI32::new(0),
            executing_triggers: crate::connection::TriggerStack::new(),
            encryption_key: encryption_key
                .map_or_else(OnceLock::new, |key| OnceLock::from(Box::new(key))),
            pending_encryption: Mutex::new(None),
            encryption_setup_pending: AtomicBool::new(false),
            encryption_pragmas_disabled: AtomicBool::new(false),
            locked: AtomicBool::new(locked),
            sync_mode: AtomicSyncMode::new(SyncMode::Full),
            temp_store: AtomicTempStore::new(crate::TempStore::Default),
            data_sync_retry: AtomicBool::new(false),
            busy_handler: RwLock::new(BusyHandler::None),
            progress_handler: ProgressHandler::new(),
            query_timeout_ms: AtomicU64::new(0),
            interrupt_requested: AtomicBool::new(false),
            is_mvcc_bootstrap_connection: AtomicBool::new(is_mvcc_bootstrap_connection),
            full_column_names: CompiledFlag::new(false),
            short_column_names: CompiledFlag::new(true),
            #[cfg(feature = "simulator")]
            subquery_unnesting_mode: crate::connection::AtomicSubqueryUnnestingMode::new(
                crate::connection::SubqueryUnnestingMode::Auto,
            ),
            enable_load_extension: AtomicBool::new(db.can_load_extensions()),
            fk_pragma: CompiledFlag::new(db.dialect_ref().facts().foreign_keys.enforced_by_default),
            removal_scope: RwLock::new(None),
            defer_fk_pragma: CompiledFlag::new(false),
            fk_deferred_violations_of_deferred_keys: AtomicIsize::new(0),
            fk_deferred_violations_of_immediate_keys: AtomicIsize::new(0),
            triggers_enabled: CompiledFlag::new(true),
            writes_stored_values: CompiledFlag::new(false),
            n_active_writes: AtomicI32::new(0),
            n_active_root_statements: AtomicI32::new(0),
            n_active_blob_statements: AtomicI32::new(0),
            n_active_read_statements: AtomicI32::new(0),
            n_active_destroy_statements: AtomicI32::new(0),
            n_active_mvcc_commits: AtomicI32::new(0),
            statement_activity: Arc::new(Mutex::new(
                crate::connection::StatementActivity::default(),
            )),
            check_constraints_pragma: CompiledFlag::new(false),
            automatic_index_pragma: CompiledFlag::new(true),
            vtab_txn_states: RwLock::new(None),
            index_method_tx_cursors: crate::sync::Mutex::new(Vec::new()),
            has_index_method_tx_cursors: crate::sync::atomic::AtomicBool::new(false),
            named_savepoints: RwLock::new(Vec::new()),
            schema_reparse_in_progress: AtomicBool::new(false),
            prepare_context_generation: AtomicU64::new(0),
            session_role: role,
            current_role: RwLock::new(role),
            sequence_currvals: RwLock::new(None),
        });
        // A locked connection counts when it gets its key. Close and drop of
        // the connection lower this count.
        if !locked {
            db.n_connections.fetch_add(1, Ordering::SeqCst);
        }
        conn
    }

    pub fn context<C: Any>(&self) -> Option<&C> {
        self.context.as_deref()?.downcast_ref()
    }

    pub fn has_active_root_statement(&self) -> bool {
        self.n_active_root_statements.load(Ordering::SeqCst) > 0
    }

    pub(crate) fn hooks(&self) -> Option<&dyn ConnectionHooks> {
        self.hooks.as_deref()
    }

    fn schema_reparse_guard(self: &Arc<Connection>) -> SchemaReparseGuard {
        let was_reparsing = self.schema_reparse_in_progress.swap(true, Ordering::SeqCst);
        turso_assert!(
            !was_reparsing,
            "schema reparse must not recurse on the same connection"
        );
        SchemaReparseGuard {
            connection: self.clone(),
        }
    }

    pub(crate) fn schema_reparse_in_progress(&self) -> bool {
        self.schema_reparse_in_progress.load(Ordering::Acquire)
    }

    pub(crate) fn empty_temp_schema(&self) -> Arc<Schema> {
        // new_schema only fails if built-in type SQL is malformed (programmer bug).
        let mut schema = self
            .db
            .new_schema()
            .expect("built-in type definitions are malformed");
        schema.copy_table_valued_functions(&self.db.clone_schema());
        Arc::new(schema)
    }

    fn make_temp_database_opts(&self) -> DatabaseOpts {
        DatabaseOpts::new()
            .with_views(self.db.experimental_views_enabled())
            .with_index_method(self.db.experimental_index_method_enabled())
            .with_vacuum(self.db.experimental_vacuum_enabled())
            .with_without_rowid(self.db.experimental_without_rowid_enabled())
    }

    fn effective_temp_store(&self) -> crate::TempStore {
        let temp_store = self.get_temp_store();
        #[cfg(feature = "fs")]
        {
            temp_store
        }
        #[cfg(not(feature = "fs"))]
        {
            let _ = temp_store;
            crate::TempStore::Memory
        }
    }

    #[cfg(feature = "fs")]
    fn create_temp_database(&self) -> Result<TempDatabase> {
        let temp_store = self.effective_temp_store();
        let db_opts = self.make_temp_database_opts();
        let page_size = self.get_page_size();

        if matches!(temp_store, crate::TempStore::Memory) {
            let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
            let db = Database::open_file_with_flags(
                io,
                crate::util::MEMORY_PATH,
                OpenFlags::Create,
                db_opts,
                None,
                self.db.dialect(),
            )?;
            let pager = db._init(None, None)?;
            pager.set_initial_page_size(page_size)?;
            return Ok(TempDatabase {
                db,
                pager,
                #[cfg(not(target_family = "wasm"))]
                _temp_dir: None,
            });
        }

        #[cfg(not(target_family = "wasm"))]
        {
            let temp_dir = self.create_tempdir()?;
            let temp_path = temp_dir.path().join("tursodb-temp.db");
            let temp_path_str = temp_path.to_str().ok_or_else(|| {
                LimboError::InternalError("temp db path is not valid UTF-8".into())
            })?;
            // Always create a fresh IO for the temp file. Cloning the
            // main db's IO is wrong when the main db uses a mock /
            // simulated backend (e.g. the deterministic simulator
            // with `--io-backend=memory`) that can't access real
            // filesystem paths produced by `tempfile::tempdir()`.
            let io = Database::io_for_path(temp_path_str)?;
            let db = Database::open_file_with_flags(
                io,
                temp_path_str,
                OpenFlags::Create,
                db_opts,
                None,
                self.db.dialect(),
            )?;
            let pager = db._init(None, None)?;
            pager.set_initial_page_size(page_size)?;
            Ok(TempDatabase {
                db,
                pager,
                _temp_dir: Some(temp_dir),
            })
        }

        #[cfg(target_family = "wasm")]
        {
            let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
            let db = Database::open_file_with_flags(
                io,
                crate::util::MEMORY_PATH,
                OpenFlags::Create,
                db_opts,
                None,
                self.db.dialect(),
            )?;
            let pager = db._init(None, None)?;
            pager.set_initial_page_size(page_size)?;
            Ok(TempDatabase { db, pager })
        }
    }

    #[cfg(not(feature = "fs"))]
    fn create_temp_database(&self) -> Result<TempDatabase> {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file_with_flags(
            io,
            crate::util::MEMORY_PATH,
            OpenFlags::Create,
            self.make_temp_database_opts(),
            None,
            self.db.dialect(),
        )?;
        let pager = db._init(None, None)?;
        pager.set_initial_page_size(self.get_page_size())?;
        Ok(TempDatabase {
            db,
            pager,
            #[cfg(not(target_family = "wasm"))]
            _temp_dir: None,
        })
    }

    /// Returns true once the per-connection temp database has been created.
    pub fn has_temp_database(&self) -> bool {
        self.temp.database.read().is_some()
    }

    pub(crate) fn ensure_temp_database(&self) -> Result<()> {
        if self.has_temp_database() {
            return Ok(());
        }

        let temp_db = self.create_temp_database()?;
        let mut guard = self.temp.database.write();
        if guard.is_none() {
            self.has_non_main_pagers.store(true, Ordering::Release);
            *guard = Some(Box::new(temp_db));
        }
        Ok(())
    }

    /// Tear down the per-connection temp database.
    ///
    /// Drops the temp pager, clears the committed schema snapshot and
    /// the dirty-schema flag. Called by `set_temp_store` when the user
    /// changes `PRAGMA temp_store` outside of an explicit transaction.
    #[turso_macros::spec(
        captures: self.has_non_main_pagers.load(Ordering::Acquire) as had_non_main_pagers,
        ensures: |_| !had_non_main_pagers || self.has_non_main_pagers.load(Ordering::Acquire),
    )]
    fn reset_temp_database(&self) {
        if let Some(temp_db) = self.temp.database.write().take() {
            temp_db.pager.rollback_attached();
        }
        *self.temp.committed_schema.write() = None;
        self.temp.schema_did_change.store(false, Ordering::Release);
    }

    /// Flag a temp-schema mutation within the current transaction so the
    /// commit/rollback path knows to snapshot or restore the in-memory
    /// temp schema. Called from `SetCookie` for `TEMP_DB_ID`.
    pub(crate) fn mark_temp_schema_did_change(&self) {
        // If we're marking the temp schema dirty, temp DDL must have
        // just run against the temp pager — which means the temp
        // database was initialized. The opposite state is unreachable.
        turso_assert!(
            self.temp.database.read().is_some(),
            "mark_temp_schema_did_change called without an initialized temp database"
        );
        self.temp.schema_did_change.store(true, Ordering::Release);
    }

    /// On successful commit, snapshot the current `temp_db.db.schema`
    /// into `committed_temp_schema` so a future full-txn rollback can
    /// restore it. No-op if no temp DDL ran in this transaction.
    pub(crate) fn commit_temp_schema(&self) {
        if !self.temp.schema_did_change.load(Ordering::Acquire) {
            return;
        }
        // `schema_did_change` is only ever set by
        // `mark_temp_schema_did_change`, which asserts temp is
        // initialized. If it's somehow clear here we have a logic
        // bug — no safe recovery, so fail loud.
        let guard = self.temp.database.read();
        turso_assert!(
            guard.is_some(),
            "commit_temp_schema: schema_did_change set but temp is uninitialized"
        );
        let snap = guard
            .as_ref()
            .expect("asserted above")
            .db
            .schema
            .lock()
            .clone();
        drop(guard);
        // save snapshot for potential future rollback.
        *self.temp.committed_schema.write() = Some(snap);
        self.temp.schema_did_change.store(false, Ordering::Release);
    }

    /// On full-txn rollback, restore `temp_db.db.schema` from the last
    /// committed snapshot. If nothing was ever committed, reset to an
    /// empty schema (matches the disk state the pager rolled back to).
    pub(crate) fn rollback_temp_schema(&self) {
        if !self.temp.schema_did_change.load(Ordering::Acquire) {
            return;
        }
        // Same invariant as `commit_temp_schema` — the flag can only
        // be set while temp is initialized.
        let committed = self.temp.committed_schema.read().clone();
        {
            let guard = self.temp.database.read();
            turso_assert!(
                guard.is_some(),
                "rollback_temp_schema: schema_did_change set but temp is uninitialized"
            );
            let temp_db = guard.as_ref().expect("asserted above");
            match committed {
                Some(snap) => *temp_db.db.schema.lock() = snap,
                None => *temp_db.db.schema.lock() = self.empty_temp_schema(),
            }
        }
        self.temp.schema_did_change.store(false, Ordering::Release);
        self.bump_prepare_context_generation();
    }

    /// Bump the prepare context generation counter. Must be called whenever any
    /// connection setting that is tracked in `PrepareContext` changes, so that
    /// prepared statements know they need to be reprepared.
    #[inline]
    pub fn bump_prepare_context_generation(&self) {
        self.prepare_context_generation
            .fetch_add(1, Ordering::Release);
    }

    #[inline]
    pub(crate) fn prepare_context_generation(&self) -> u64 {
        self.prepare_context_generation.load(Ordering::Acquire)
    }

    /// Choose how correlated subqueries are planned in newly prepared statements.
    #[cfg(feature = "simulator")]
    pub fn set_subquery_unnesting_mode(&self, mode: SubqueryUnnestingMode) {
        self.subquery_unnesting_mode.set(mode);
        self.bump_prepare_context_generation();
    }

    #[cfg(feature = "simulator")]
    pub(crate) fn subquery_unnesting_mode(&self) -> SubqueryUnnestingMode {
        self.subquery_unnesting_mode.get()
    }

    /// check if connection executes nested program (so it must not do any "finalization" work as parent program will handle it)
    pub fn is_nested_stmt(&self) -> bool {
        self.nestedness.load(Ordering::SeqCst) > 0
    }
    /// starts nested program execution
    pub fn start_nested(&self) {
        self.nestedness.fetch_add(1, Ordering::SeqCst);
    }
    /// ends nested program execution
    pub fn end_nested(&self) {
        self.nestedness.fetch_add(-1, Ordering::SeqCst);
    }

    fn should_retry_cross_process_schema_lookup(
        self: &Arc<Connection>,
        err: &LimboError,
    ) -> Result<bool> {
        if !matches!(err, LimboError::UndefinedTable(_)) {
            return Ok(false);
        }
        if self.get_tx_state() != TransactionState::None {
            return Ok(false);
        }
        if self.db.shared_wal_coordination()?.is_none() {
            return Ok(false);
        }
        self.maybe_reparse_schema()?;
        Ok(true)
    }

    #[turso_macros::trace_stack]
    pub(crate) fn compile_cmd(
        self: &Arc<Connection>,
        cmd: Cmd,
        input: &str,
        origin: StatementOrigin,
    ) -> Result<(Program, Arc<Pager>, QueryMode)> {
        self.maybe_update_schema();

        let syms = self.syms.read();
        let pager = self.pager.load().clone();
        let mode = QueryMode::new(&cmd);
        let (Cmd::Stmt(stmt) | Cmd::Explain(stmt) | Cmd::ExplainQueryPlan { stmt, .. }) = cmd;
        let schema = self.schema.read().clone();
        match translate::translate(
            &schema,
            stmt,
            pager.clone(),
            self.clone(),
            &syms,
            mode,
            input,
            origin,
        ) {
            Ok(program) => Ok((program, pager, mode)),
            Err(err) if self.should_retry_cross_process_schema_lookup(&err)? => {
                // Cold path: re-parse the SQL from scratch after schema refresh rather
                // than cloning the original AST, which can overflow the stack
                // on deeply nested expression trees.
                drop(syms);
                let cmd = {
                    crate::stack::trace_stack!("schema_retry_parse");
                    let (cmd, _) = self.parse_sql(input)?;
                    let Some(cmd) = cmd else {
                        return Err(err);
                    };
                    cmd
                };
                self.maybe_update_schema();
                let syms = self.syms.read();
                let pager = self.pager.load().clone();
                let mode = QueryMode::new(&cmd);
                let (Cmd::Stmt(stmt) | Cmd::Explain(stmt) | Cmd::ExplainQueryPlan { stmt, .. }) =
                    cmd;
                let schema = self.schema.read().clone();
                translate::translate(
                    &schema,
                    stmt,
                    pager.clone(),
                    self.clone(),
                    &syms,
                    mode,
                    input,
                    origin,
                )
                .map(|program| (program, pager, mode))
            }
            Err(err) => Err(err),
        }
    }

    pub fn prepare(self: &Arc<Connection>, sql: impl AsRef<str>) -> Result<Statement> {
        self._prepare(sql)
    }

    /// The rules that say when two names are the same name in the databases
    /// of this connection.
    pub(crate) fn ident_rules(&self) -> &'static dyn crate::schema::ident::IdentRules {
        self.dialect().ident_rules()
    }

    /// Prepares `sql`, which is in SQLite syntax whatever the dialect of the
    /// database is. Only the parser is SQLite's: the dialect resolves and types the
    /// statement. The engine's own statements need [`StatementOrigin::is_engine`].
    pub fn prepare_sqlite(self: &Arc<Connection>, sql: impl AsRef<str>) -> Result<Statement> {
        self.prepare_with_text(sql, StatementOrigin::Root, SqlText::Engine)
    }

    #[doc(hidden)]
    pub fn prepare_internal(self: &Arc<Connection>, sql: impl AsRef<str>) -> Result<Statement> {
        self.prepare_with_origin(sql, StatementOrigin::InternalHelper)
    }

    #[instrument(skip_all, level = Level::DEBUG)]
    fn _prepare(self: &Arc<Connection>, sql: impl AsRef<str>) -> Result<Statement> {
        self.prepare_with_origin(sql, StatementOrigin::Root)
    }

    #[turso_macros::trace_stack]
    pub(crate) fn prepare_with_origin(
        self: &Arc<Connection>,
        sql: impl AsRef<str>,
        origin: StatementOrigin,
    ) -> Result<Statement> {
        let text = if origin.is_engine() {
            SqlText::Engine
        } else {
            SqlText::Dialect
        };
        self.prepare_with_text(sql, origin, text)
    }

    fn prepare_with_text(
        self: &Arc<Connection>,
        sql: impl AsRef<str>,
        origin: StatementOrigin,
        text: SqlText,
    ) -> Result<Statement> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        if sql.as_ref().is_empty() {
            return Err(LimboError::InvalidArgument(
                "The supplied SQL string contains no statements".to_string(),
            ));
        }

        let needs_nested_guard = origin.needs_nested_guard();
        if needs_nested_guard {
            self.start_nested();
        }
        let result = (|| {
            let sql = sql.as_ref();
            tracing::debug!("Preparing: {}", sql);

            let (cmd, byte_offset_end) = {
                crate::stack::trace_stack!("parse");
                self.parse_sql_as(sql, text)?
            };
            let cmd = match cmd {
                Some(cmd) => cmd,
                None => {
                    return Err(LimboError::InvalidArgument(
                        "The supplied SQL string contains no statements".to_string(),
                    ));
                }
            };
            let input = str::from_utf8(&sql.as_bytes()[..byte_offset_end])
                .unwrap()
                .trim();
            let (program, pager, mode) = self.compile_cmd(cmd, input, origin)?;

            Statement::new_with_origin(
                program,
                self.clone(),
                pager,
                mode,
                byte_offset_end,
                origin,
                needs_nested_guard,
            )
            .map(|mut statement| {
                statement.read_sql_as(text);
                statement
            })
        })();
        if result.is_err() && needs_nested_guard {
            self.end_nested();
        }
        result
    }

    /// Prepare an already-translated statement while keeping the original
    /// SQL text.
    ///
    /// A frontend that already has an engine AST can call this instead of
    /// parsing through [`Dialect::parse`](crate::Dialect::parse), while the
    /// original text remains available for schema storage, diagnostics, and
    /// later re-preparation through the dialect.
    pub fn prepare_translated_stmt(
        self: &Arc<Connection>,
        stmt: ast::Stmt,
        input: &str,
    ) -> Result<Statement> {
        self.prepare_translated_cmd(ast::Cmd::Stmt(stmt), input)
    }

    /// Prepare an already-translated command while keeping the original SQL
    /// text.
    pub fn prepare_translated_cmd(
        self: &Arc<Connection>,
        cmd: ast::Cmd,
        input: &str,
    ) -> Result<Statement> {
        self.prepare_cmd_with_input_and_origin(cmd, input, StatementOrigin::Root)
    }

    #[turso_macros::trace_stack]
    fn prepare_cmd_with_input_and_origin(
        self: &Arc<Connection>,
        cmd: ast::Cmd,
        input: &str,
        origin: StatementOrigin,
    ) -> Result<Statement> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        let needs_nested_guard = origin.needs_nested_guard();
        if needs_nested_guard {
            self.start_nested();
        }
        let result = (|| {
            let (program, pager, mode) = self.compile_cmd(cmd, input, origin)?;
            Statement::new_with_origin(
                program,
                self.clone(),
                pager,
                mode,
                0,
                origin,
                needs_nested_guard,
            )
        })();
        if result.is_err() && needs_nested_guard {
            self.end_nested();
        }
        result
    }

    /// Whether this is an internal connection used for MVCC bootstrap
    pub fn is_mvcc_bootstrap_connection(&self) -> bool {
        self.is_mvcc_bootstrap_connection.load(Ordering::SeqCst)
    }

    /// Promote MVCC bootstrap connection to a regular connection so it reads from the MV store again.
    pub fn promote_to_regular_connection(&self) {
        assert!(self.is_mvcc_bootstrap_connection.load(Ordering::SeqCst));
        self.is_mvcc_bootstrap_connection
            .store(false, Ordering::SeqCst);
    }

    /// Demote regular connection to MVCC bootstrap connection so it does not read from the MV store.
    pub fn demote_to_mvcc_connection(&self) {
        assert!(!self.is_mvcc_bootstrap_connection.load(Ordering::SeqCst));
        self.is_mvcc_bootstrap_connection
            .store(true, Ordering::SeqCst);
    }

    /// Reads the schema cookie that is committed in the database file. Must be called outside of
    /// any transaction, because it starts a read transaction by itself.
    #[turso_macros::spec(requires: self.get_tx_state() == TransactionState::None)]
    fn read_committed_schema_cookie(&self) -> Result<u32> {
        if self.mv_store().is_some() {
            return self.read_current_schema_cookie().or_else(|err| match err {
                LimboError::Page1NotAlloc => Ok(0),
                other => Err(other),
            });
        }
        let pager = self.pager.load().clone();
        pager.begin_read_tx()?;
        let cookie = pager
            .io
            .block(|| pager.with_header(|header| header.schema_cookie));
        pager.end_read_tx();
        match cookie {
            Ok(cookie) => Ok(cookie.get()),
            // A fresh database has no page 1, so its schema version is 0.
            Err(LimboError::Page1NotAlloc) => Ok(0),
            Err(err) => Err(err),
        }
    }

    /// Parse schema from scratch if version of schema for the connection differs from the schema cookie in the root page.
    /// This function must be called outside of any transaction because internally it will start transaction session by itself.
    /// In multi-process mode, this is the only way to discover schema changes made by other processes.
    pub fn maybe_reparse_schema(self: &Arc<Connection>) -> Result<()> {
        // A locked connection has no schema to keep current, and it must not
        // read the schema of the database.
        if self.is_locked() {
            return Ok(());
        }
        let pager = self.pager.load().clone();

        // maybe_reparse_schema must be called outside any explicit transaction
        // because it starts its own read transaction to load a fresh view of
        // sqlite_schema from disk.
        if self.get_tx_state() != TransactionState::None {
            return Ok(());
        }
        let had_main_mv_tx = self.get_mv_tx().is_some();

        if self.db.shared_wal_coordination()?.is_some() {
            // Cross-process schema changes can leave page 1 and sqlite_schema
            // pages cached from an earlier WAL snapshot. Drop the cache before
            // probing the cookie so reparsing observes the current committed view.
            pager.clear_page_cache(false);
            pager.set_schema_cookie(None);
        }

        let on_disk_schema_version = self.read_committed_schema_cookie()?;

        let db_schema_version = self.db.schema.lock().schema_version;
        tracing::debug!(
            "path: {}, db_schema_version={} vs on_disk_schema_version={}",
            self.db.path,
            db_schema_version,
            on_disk_schema_version
        );
        // if schema_versions matches - exit early
        if db_schema_version == on_disk_schema_version {
            return Ok(());
        }

        // start read transaction manually, because we will read schema cookie once again and
        // we must be sure that it will consistent with schema content
        //
        // from now on we must be very careful with errors propagation
        // in order to not accidentally keep read transaction opened
        pager.begin_read_tx()?;
        self.set_tx_state(TransactionState::Read);

        let reparse_result = self.reparse_schema();

        let previous = self.transaction_state.swap(TransactionState::None);
        turso_assert!(
            matches!(previous, TransactionState::None | TransactionState::Read),
            "unexpected end transaction state"
        );
        // close opened transaction if it was kept open
        // (in most cases, it will be automatically closed if stmt was executed properly)
        if previous == TransactionState::Read {
            pager.end_read_tx();
        }
        if !had_main_mv_tx {
            self.clear_internal_main_mvcc_tx(&pager);
        }

        reparse_result?;

        let schema = self.schema.read().clone();
        self.db.update_schema_if_newer(schema);
        Ok(())
    }

    /// Parse schema from scratch even if the schema cookie did not change.
    ///
    /// Sync replace-base can install a page snapshot outside ordinary SQL DDL.
    /// The replacement may reuse the same schema cookie while changing root
    /// pages, so cookie-based refresh would keep stale btree metadata.
    #[cfg(feature = "conn_raw_api")]
    pub fn force_reparse_schema(self: &Arc<Connection>) -> Result<()> {
        self.force_reparse_schema_inner(true)
    }

    /// Like [`Self::force_reparse_schema`], but refreshes only this connection's
    /// own schema snapshot without publishing it to the shared database cache.
    ///
    /// Use this when the caller must further mutate the schema before it becomes
    /// visible to other connections.
    pub fn force_reparse_schema_without_publish(self: &Arc<Connection>) -> Result<()> {
        self.force_reparse_schema_inner(false)
    }

    fn force_reparse_schema_inner(self: &Arc<Connection>, publish: bool) -> Result<()> {
        self.check_unlocked()?;
        if self.get_tx_state() != TransactionState::None {
            return Err(LimboError::Busy);
        }
        if self.get_mv_tx().is_some() || self.next_attached_mv_tx().is_some() {
            return Err(LimboError::Busy);
        }

        let pager = self.pager.load().clone();
        pager.clear_page_cache(false);
        pager.set_schema_cookie(None);
        pager.begin_read_tx()?;
        self.set_tx_state(TransactionState::Read);

        let reparse_result = self.reparse_schema();

        let previous = self.transaction_state.swap(TransactionState::None);
        turso_assert!(
            matches!(previous, TransactionState::None | TransactionState::Read),
            "unexpected end transaction state"
        );
        if previous == TransactionState::Read {
            pager.end_read_tx();
        }
        self.clear_internal_main_mvcc_tx(&pager);

        reparse_result?;

        if publish {
            let schema = self.schema.read().clone();
            self.db.update_schema_if_newer(schema);
        }
        Ok(())
    }

    fn clear_internal_main_mvcc_tx(&self, pager: &Arc<Pager>) {
        let Some(tx_id) = self.get_mv_tx_id() else {
            return;
        };
        if let Some(mv_store) = self.mv_store().as_ref() {
            if mv_store.is_tx_rollbackable(tx_id) {
                mv_store.rollback_tx(tx_id, pager.clone(), self, MAIN_DB_ID);
            } else {
                self.set_mv_tx(None);
            }
        } else {
            self.set_mv_tx(None);
        }
        pager.cleanup_read_tx();
    }

    /// Prepares a read of an engine table that holds state the schema is
    /// built from: the schema table or the dialect's own schema state. The table belongs to the engine, so its name is looked up in
    /// every database, whatever the search path says, and no role's
    /// privileges limit the read. The read is a top-level statement, so it
    /// runs in its own read transaction when the schema is read outside a
    /// transaction.
    pub(crate) fn prepare_engine_metadata_read(
        self: &Arc<Connection>,
        sql: &str,
    ) -> Result<Statement> {
        self.prepare_with_origin(sql, StatementOrigin::EngineMetadataRead)
    }

    /// Prepares `SELECT * FROM sqlite_schema` as an engine metadata read
    /// (see [`Self::prepare_engine_metadata_read`]). It is built as a
    /// statement so that reading the schema parses no SQL.
    pub(crate) fn prepare_schema_table_read(self: &Arc<Connection>) -> Result<Statement> {
        self.prepare_ast_stmt_with_origin(
            select_all_from(crate::schema::SCHEMA_TABLE_NAME),
            StatementOrigin::EngineMetadataRead,
        )
    }

    /// Prepares a schema statement of the engine's own: SQLite text whatever
    /// the database's dialect, allowed to name the engine's reserved objects,
    /// and run as an ordinary top-level statement with its own transaction
    /// work. Frontends use it to create and fill their internal tables at
    /// open, like the relation catalog of the PostgreSQL frontend.
    pub fn prepare_engine_schema_statement(self: &Arc<Connection>, sql: &str) -> Result<Statement> {
        self.start_nested();
        let statement = self.prepare_with_origin(sql, StatementOrigin::EngineSchemaWrite);
        self.end_nested();
        statement
    }

    pub(crate) fn read_current_schema_cookie(&self) -> Result<u32> {
        if let Some(mv_store) = self.mv_store().as_ref() {
            let tx_id = self.get_mv_tx_id();
            mv_store.with_header(|header| header.schema_cookie.get(), tx_id.as_ref())
        } else {
            let pager = self.pager.load();
            pager
                .io
                .block(|| pager.with_header(|header| header.schema_cookie))
                .map(|cookie| cookie.get())
        }
    }

    /// Non-blocking variant of [`Self::read_current_schema_cookie`]. The MVCC
    /// path reads an in-memory header (never yields); the pager path may yield
    /// while reading page 1. Idempotent across re-entry.
    fn read_current_schema_cookie_nonblock(&self) -> crate::types::IOResultOr<u32> {
        use crate::types::IOResult;
        if let Some(mv_store) = self.mv_store().as_ref() {
            let tx_id = self.get_mv_tx_id();
            let cookie =
                mv_store.with_header(|header| header.schema_cookie.get(), tx_id.as_ref())?;
            Ok(crate::types::IOResult::Done(cookie))
        } else {
            let pager = self.pager.load();
            let cookie = crate::return_if_io!(pager.with_header(|header| header.schema_cookie));
            Ok(crate::types::IOResult::Done(cookie.get()))
        }
    }

    #[instrument(skip_all, level = Level::DEBUG)]
    pub fn prepare_execute_batch(self: &Arc<Connection>, sql: impl AsRef<str>) -> Result<()> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        if sql.as_ref().is_empty() {
            return Err(LimboError::InvalidArgument(
                "The supplied SQL string contains no statements".to_string(),
            ));
        }
        let sql = sql.as_ref();
        tracing::trace!("Preparing and executing batch: {}", sql);

        let mut remaining = sql;
        while let (Some(cmd), byte_offset_end) = self.parse_sql(remaining)? {
            let input = str::from_utf8(&remaining.as_bytes()[..byte_offset_end])
                .unwrap()
                .trim();
            let (program, pager, mode) = self.compile_cmd(cmd, input, StatementOrigin::Root)?;
            Statement::new(program, self.clone(), pager, mode, 0)?.run_ignore_rows()?;
            remaining = &remaining[byte_offset_end..];
        }
        Ok(())
    }

    #[instrument(skip_all, level = Level::DEBUG)]
    pub fn query(self: &Arc<Connection>, sql: impl AsRef<str>) -> Result<Option<Statement>> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        let sql = sql.as_ref();
        tracing::trace!("Querying: {}", sql);

        let (cmd, byte_offset_end) = self.parse_sql(sql)?;
        let input = str::from_utf8(&sql.as_bytes()[..byte_offset_end])
            .unwrap()
            .trim();
        let Some(cmd) = cmd else {
            return Ok(None);
        };
        let (program, pager, mode) = self.compile_cmd(cmd, input, StatementOrigin::Root)?;
        Ok(Some(Statement::new(program, self.clone(), pager, mode, 0)?))
    }

    /// Execute will run a query from start to finish taking ownership of I/O because it will run pending I/Os if it didn't finish.
    /// TODO: make this api async
    #[instrument(skip_all, level = Level::DEBUG)]
    #[turso_macros::trace_stack]
    pub fn execute(self: &Arc<Connection>, sql: impl AsRef<str>) -> Result<()> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        let sql = sql.as_ref();
        let mut remaining = sql;
        while let (Some(cmd), byte_offset_end) = self.parse_sql(remaining)? {
            let input = str::from_utf8(&remaining.as_bytes()[..byte_offset_end])
                .unwrap()
                .trim();
            let (program, pager, mode) = self.compile_cmd(cmd, input, StatementOrigin::Root)?;
            {
                crate::stack::trace_stack!("run");
                Statement::new(program, self.clone(), pager.clone(), mode, 0)?.run_ignore_rows()?;
            }
            remaining = &remaining[byte_offset_end..];
        }
        Ok(())
    }

    #[instrument(skip_all, level = Level::DEBUG)]
    pub fn consume_stmt(
        self: &Arc<Connection>,
        sql: impl AsRef<str>,
    ) -> Result<Option<(Statement, usize)>> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        let (cmd, byte_offset_end) = self.parse_sql(sql.as_ref())?;
        let Some(cmd) = cmd else {
            return Ok(None);
        };
        let input = str::from_utf8(&sql.as_ref().as_bytes()[..byte_offset_end])
            .unwrap()
            .trim();
        let (program, pager, mode) = self.compile_cmd(cmd, input, StatementOrigin::Root)?;
        let stmt = Statement::new(program, self.clone(), pager, mode, 0)?;
        Ok(Some((stmt, byte_offset_end)))
    }

    pub(crate) fn parse_sql_as(&self, sql: &str, text: SqlText) -> Result<(Option<Cmd>, usize)> {
        match text {
            SqlText::Dialect => self.parse_sql(sql),
            SqlText::Engine => self.dialect().parse_internal(sql),
        }
    }

    fn parse_sql(&self, sql: &str) -> Result<(Option<Cmd>, usize)> {
        self.db.dialect().parse(sql)
    }

    #[cfg(feature = "fs")]
    pub fn from_uri(
        uri: &str,
        db_opts: DatabaseOpts,
        dialect: Arc<dyn crate::Dialect>,
    ) -> Result<(Arc<dyn IO>, Arc<Connection>)> {
        use crate::util::MEMORY_PATH;
        let opts = OpenOptions::parse(uri)?;
        let flags = opts.get_flags()?;
        let encryption_opts = opts.encryption_opts()?;
        if opts.path == MEMORY_PATH || matches!(opts.mode, OpenMode::Memory) {
            let io = Arc::new(MemoryIO::new());
            let db = Database::open_file_with_flags(
                io.clone(),
                MEMORY_PATH,
                flags,
                db_opts,
                encryption_opts.clone(),
                dialect,
            )?;
            let conn = db.connect(
                ConnectOpts::new(SessionRole::Superuser).with_encryption_key(
                    encryption_opts
                        .as_ref()
                        .map(|opts| EncryptionKey::from_hex_string(&opts.hexkey))
                        .transpose()?,
                ),
            )?;
            return Ok((io, conn));
        }
        let (io, db) = Database::open_new(
            &opts.path,
            opts.vfs.as_ref(),
            flags,
            db_opts,
            encryption_opts,
            dialect,
        )?;
        if let Some(modeof) = opts.modeof {
            let perms = std::fs::metadata(modeof).map_err(|e| io_error(e, "metadata"))?;
            std::fs::set_permissions(&opts.path, perms.permissions())
                .map_err(|e| io_error(e, "set_permissions"))?;
        }
        let key = opts
            .hexkey
            .as_deref()
            .map(EncryptionKey::from_hex_string)
            .transpose()?;
        let conn = db.connect(ConnectOpts::new(SessionRole::Superuser).with_encryption_key(key))?;
        Ok((io, conn))
    }

    #[cfg(feature = "fs")]
    pub(crate) fn from_uri_attached(
        uri: &str,
        mut db_opts: DatabaseOpts,
        main_db_flags: OpenFlags,
        io: Arc<dyn IO>,
        dialect: Arc<dyn crate::Dialect>,
        page_size: PageSize,
    ) -> Result<(Arc<Database>, Option<EncryptionKey>)> {
        let opts = OpenOptions::parse(uri)?;
        let mut flags = opts.get_flags()?;
        if main_db_flags.contains(OpenFlags::ReadOnly) {
            flags |= OpenFlags::ReadOnly;
        }
        let encryption_opts = opts.encryption_opts()?;
        let encryption_key = encryption_opts
            .as_ref()
            .map(|opts| EncryptionKey::from_hex_string(&opts.hexkey))
            .transpose()?;
        db_opts = db_opts.with_encryption(encryption_opts.is_some());
        let io = opts.vfs.map(Database::io_for_vfs).unwrap_or(Ok(io))?;
        let db = Database::open(
            io.clone(),
            &opts.path,
            crate::OpenOptions::new(dialect)
                .flags(flags)
                .db_opts(db_opts)
                .encryption(encryption_opts)
                .page_size(page_size),
        )?;
        if let Some(modeof) = opts.modeof {
            let perms = std::fs::metadata(modeof).map_err(|e| io_error(e, "metadata"))?;
            std::fs::set_permissions(&opts.path, perms.permissions())
                .map_err(|e| io_error(e, "set_permissions"))?;
        }
        Ok((db, encryption_key))
    }

    pub fn set_foreign_keys_enabled(&self, enable: bool) {
        self.set_compiled_flag(CompiledSetting::ForeignKeys, enable);
    }

    pub fn foreign_keys_enabled(&self) -> bool {
        self.fk_pragma.get()
    }

    /// Sets what the statements prepared from now on remove together with
    /// their targets, or None. A dependent object in `scope` does not stop
    /// such a statement.
    ///
    /// Unlike the other settings that statements are compiled with, this
    /// does not make the prepared statements of the connection prepare again:
    /// a caller sets the scope only around the preparing and stepping of the
    /// statements that it removes the objects with, and clears it before the
    /// connection runs any other statement. So no statement prepared with one
    /// scope runs with another, and a `TRUNCATE` of several tables does not
    /// make every prepared statement of the connection prepare again.
    pub fn set_removal_scope(&self, scope: Option<RemovalScope>) {
        *self.removal_scope.write() = scope.map(Box::new);
    }

    pub fn removal_scope(&self) -> Option<RemovalScope> {
        self.removal_scope.read().as_deref().cloned()
    }

    /// Turns non-TEMP triggers on or off for statements prepared from now on.
    /// TEMP triggers keep firing either way (SQLite's
    /// `SQLITE_DBCONFIG_ENABLE_TRIGGER` rule). Already-prepared statements are
    /// unaffected until they are reprepared.
    pub fn set_triggers_enabled(&self, enable: bool) {
        self.set_compiled_flag(CompiledSetting::TriggersEnabled, enable);
    }

    pub fn triggers_enabled(&self) -> bool {
        self.triggers_enabled.get()
    }

    pub(crate) fn set_writes_stored_values(&self, enable: bool) {
        self.set_compiled_flag(CompiledSetting::WritesStoredValues, enable);
    }

    pub(crate) fn writes_stored_values(&self) -> bool {
        self.writes_stored_values.get()
    }

    /// Like SQLite, turning the pragma off also drops every counted foreign
    /// key violation, including those of DEFERRABLE INITIALLY DEFERRED keys.
    pub(crate) fn set_defer_foreign_keys(&self, enable: bool) {
        self.set_compiled_flag(CompiledSetting::DeferForeignKeys, enable);
    }

    pub(crate) fn defer_foreign_keys(&self) -> bool {
        self.defer_fk_pragma.get()
    }

    pub(crate) fn set_check_constraints_ignored(&self, ignore: bool) {
        self.set_compiled_flag(CompiledSetting::IgnoreCheckConstraints, ignore);
    }

    pub(crate) fn check_constraints_ignored(&self) -> bool {
        self.check_constraints_pragma.get()
    }

    pub(crate) fn automatic_index(&self) -> bool {
        self.automatic_index_pragma.get()
    }

    /// The foreign key violations that COMMIT checks.
    pub(crate) fn deferred_fk_violations(&self) -> DeferredFkViolations {
        DeferredFkViolations {
            deferred_keys: self
                .fk_deferred_violations_of_deferred_keys
                .load(Ordering::Acquire),
            immediate_keys: self
                .fk_deferred_violations_of_immediate_keys
                .load(Ordering::Acquire),
        }
    }

    /// Gives back the violations that a savepoint or a statement saved when
    /// it started.
    pub(crate) fn restore_deferred_fk_violations(&self, violations: DeferredFkViolations) {
        self.fk_deferred_violations_of_deferred_keys
            .store(violations.deferred_keys, Ordering::Release);
        self.fk_deferred_violations_of_immediate_keys
            .store(violations.immediate_keys, Ordering::Release);
    }

    /// Forgets the violations that COMMIT checks, and returns them.
    pub(crate) fn clear_deferred_fk_violations(&self) -> DeferredFkViolations {
        DeferredFkViolations {
            deferred_keys: self
                .fk_deferred_violations_of_deferred_keys
                .swap(0, Ordering::AcqRel),
            immediate_keys: self
                .fk_deferred_violations_of_immediate_keys
                .swap(0, Ordering::AcqRel),
        }
    }

    pub(crate) fn deferred_fk_violation_count(&self, counter: DeferredFkCounter) -> isize {
        self.deferred_fk_counter(counter).load(Ordering::Acquire)
    }

    pub(crate) fn add_deferred_fk_violations(&self, counter: DeferredFkCounter, delta: isize) {
        self.deferred_fk_counter(counter)
            .fetch_add(delta, Ordering::AcqRel);
    }

    fn deferred_fk_counter(&self, counter: DeferredFkCounter) -> &AtomicIsize {
        match counter {
            DeferredFkCounter::DeferredKeys => &self.fk_deferred_violations_of_deferred_keys,
            DeferredFkCounter::ImmediateKeys => &self.fk_deferred_violations_of_immediate_keys,
        }
    }

    pub fn maybe_update_schema(&self) {
        // A locked connection must not see the schema that another
        // connection loaded.
        if self.schema_reparse_in_progress() || self.is_locked() {
            return;
        }
        // Inside a transaction the schema cannot change under the
        // connection, so there is nothing to adopt. This runs on every step
        // of every statement in MVCC mode, and the check below takes the
        // database's shared schema lock, which every connection contends
        // for: decide without it whenever possible.
        if !self.has_no_open_transaction_state() {
            return;
        }
        let current_schema = self.schema.read().clone();
        let schema = self.db.schema.lock();
        // MVCC checkpoint can publish physical btree roots into the shared
        // schema without changing SQLite's schema cookie. If this connection
        // still has the older schema snapshot, prepared statements must be
        // invalidated and recompiled with the published roots.
        if current_schema.schema_version != schema.schema_version
            || self.has_mvcc_schema_snapshot_changed_with_same_version(&current_schema, &schema)
        {
            let mut adopted = schema.clone();
            // Resolve placeholder (negative) roots to the real pages a checkpoint has
            // materialized, so consumers that skip negative roots (integrity_check) see them.
            let mv_store_guard = self.db.get_mv_store();
            if let Some(mv_store) = mv_store_guard.as_ref() {
                if let Ok(schema) = Schema::try_make_mut(&mut adopted) {
                    mv_store.resolve_schema_negative_roots(schema);
                }
            }
            *self.schema.write() = adopted;
            self.bump_prepare_context_generation();
        }
    }

    pub(crate) fn begin_concurrent_is_pending(&self) -> bool {
        self.get_tx_state().is_pending_concurrent()
    }

    fn has_no_open_transaction_state(&self) -> bool {
        self.get_tx_state().no_btree_tx_open()
            && self.get_mv_tx().is_none()
            && self.next_attached_mv_tx().is_none()
    }

    fn has_mvcc_schema_snapshot_changed_with_same_version(
        &self,
        current_schema: &Arc<Schema>,
        schema: &Arc<Schema>,
    ) -> bool {
        self.mvcc_enabled()
            && current_schema.schema_version == schema.schema_version
            && !Arc::ptr_eq(current_schema, schema)
    }

    pub(crate) fn mvcc_schema_requires_reprepare_before_tx(&self) -> bool {
        if !self.has_no_open_transaction_state() {
            return false;
        }
        let current_schema = self.schema.read().clone();
        let schema = self.db.schema.lock();
        self.has_mvcc_schema_snapshot_changed_with_same_version(&current_schema, &schema)
    }

    /// Begin-tx schema gate for MVCC. Returns the `MvStore::schema_generation` this connection's
    /// prepared schema is valid as of, or `SchemaUpdated` if it is already stale (a passive
    /// checkpoint republished physical roots without a cookie change). The returned generation is
    /// re-checked inside `begin_tx`'s clock callback: a publish bumps `schema_generation` under the
    /// same clock, so if one lands between here and the begin clock the generations differ and the
    /// statement is forced to reprepare against the published roots.
    pub(crate) fn mvcc_begin_schema_generation(&self) -> Result<Option<u64>> {
        let mv_guard = self.db.get_mv_store();
        let Some(mv) = mv_guard.as_ref() else {
            return Ok(None);
        };
        // Mid-transaction (e.g. a multi-statement BEGIN): the snapshot and schema are fixed at the
        // first begin, so a later checkpoint republication must not gate or reprepare here. Mirror
        // the guard of `mvcc_schema_requires_reprepare_before_tx`.
        if !self.has_no_open_transaction_state() {
            return Ok(None);
        }
        // Read the generation before the snapshot comparison: any publish that mutates the shared
        // schema after this read is caught by the comparison below (it changes the Arc), and any
        // publish that lands during begin is caught by the clock re-check (it bumps the generation).
        let generation = mv.schema_generation();
        let current_schema = self.schema.read().clone();
        let schema = self.db.schema.lock();
        if self.has_mvcc_schema_snapshot_changed_with_same_version(&current_schema, &schema) {
            return Err(LimboError::SchemaUpdated);
        }
        Ok(Some(generation))
    }

    pub(crate) fn refresh_schema_for_reprepare(self: &Arc<Self>) -> Result<()> {
        // See maybe_update_schema.
        if self.is_locked() {
            return Ok(());
        }
        let in_snapshot_without_ddl = matches!(
            self.get_tx_state(),
            TransactionState::Read
                | TransactionState::Write {
                    schema_did_change: false
                }
        );
        if self.mv_store().is_none() && in_snapshot_without_ddl {
            // Compile against the schema cookie in this connection's read snapshot. The schema
            // cache shared by all connections can be older (a writer's commit is visible before
            // it calls `publish_schema_if_newer`) or newer (another connection committed after
            // this snapshot was taken).
            let cookie = match self.read_current_schema_cookie() {
                Ok(cookie) => cookie,
                // An empty database has no page 1 yet, and its schema cookie is 0.
                Err(LimboError::Page1NotAlloc) => 0,
                Err(err) => return Err(err),
            };
            if self.schema.read().schema_version == cookie {
                return Ok(());
            }
            // Copy the shared schema when it matches the snapshot. Reparse only if neither the
            // connection's schema nor the shared one does.
            let shared_schema = self.db.schema.lock().clone();
            if shared_schema.schema_version == cookie {
                *self.schema.write() = shared_schema;
            } else {
                self.reparse_schema()?;
            }
            self.bump_prepare_context_generation();
            return Ok(());
        }
        let current_schema = self.schema.read().clone();
        let schema = self.db.schema.lock().clone();
        if current_schema.schema_version < schema.schema_version
            || (self.has_no_open_transaction_state()
                && self
                    .has_mvcc_schema_snapshot_changed_with_same_version(&current_schema, &schema))
        {
            *self.schema.write() = schema;
            self.bump_prepare_context_generation();
        }
        Ok(())
    }

    /// Read schema version at current transaction
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn read_schema_version(&self) -> Result<u32> {
        self.check_unlocked()?;
        let pager = self.pager.load();
        pager
            .io
            .block(|| pager.with_header(|header| header.schema_cookie))
            .map(|version| version.get())
    }

    /// Update schema version to the new value within opened write transaction
    ///
    /// New version of the schema must be strictly greater than previous one - otherwise method will panic
    /// Write transaction must be opened in advance - otherwise method will panic
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn write_schema_version(self: &Arc<Connection>, version: u32) -> Result<()> {
        self.check_unlocked()?;
        let TransactionState::Write { .. } = self.get_tx_state() else {
            return Err(LimboError::InternalError(
                "write_schema_version must be called from within Write transaction".to_string(),
            ));
        };
        let pager = self.pager.load();
        pager.io.block(|| {
            pager.with_header_mut(|header| {
                turso_assert!(
                    header.schema_cookie.get() < version,
                    "cookie can't go back in time"
                );
                self.with_schema_mut(|schema| schema.schema_version = version)
                    .map(|()| {
                        self.set_tx_state(TransactionState::Write {
                            schema_did_change: true,
                        });
                        header.schema_cookie = version.into();
                    })
            })
        })??;
        self.reparse_schema()?;
        Ok(())
    }

    /// Try to read page with given ID with fixed WAL watermark position
    /// This method return false if page is not found (so, this is probably new page created after watermark position which wasn't checkpointed to the DB file yet)
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn try_wal_watermark_read_page(
        &self,
        page_idx: u32,
        page: &mut [u8],
        frame_watermark: Option<u64>,
    ) -> Result<bool> {
        let Some((page_ref, c)) =
            self.try_wal_watermark_read_page_begin(page_idx, frame_watermark)?
        else {
            return Ok(false);
        };
        match self.get_pager().io.wait_for_completion(c) {
            Err(LimboError::CompletionError(err))
                if Self::wal_watermark_read_error_is_absent_page(&err) =>
            {
                return Ok(false);
            }
            Err(e) => return Err(e),
            _ => {}
        }

        self.try_wal_watermark_read_page_end(page, page_ref)
    }

    /// Classify a completion error raised while reading a page at a fixed WAL
    /// watermark. On Windows under `experimental_win_iocp`, an absent /
    /// zero-length page read surfaces as `UnexpectedEof` (see
    /// `core/io/win_iocp.rs`); every watermark-read site must treat that as
    /// "page absent" (size 0) rather than a hard error. Centralized here so the
    /// platform handling cannot drift across the (now four) call sites.
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn wal_watermark_read_error_is_absent_page(err: &crate::error::CompletionError) -> bool {
        #[cfg(all(target_os = "windows", feature = "experimental_win_iocp"))]
        {
            matches!(
                err,
                crate::error::CompletionError::IOError(std::io::ErrorKind::UnexpectedEof, _)
            )
        }
        #[cfg(not(all(target_os = "windows", feature = "experimental_win_iocp")))]
        {
            let _ = err;
            false
        }
    }

    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn try_wal_watermark_read_page_begin(
        &self,
        page_idx: u32,
        frame_watermark: Option<u64>,
    ) -> Result<Option<(Arc<Page>, Completion)>> {
        self.check_unlocked()?;
        let pager = self.pager.load();
        let (page_ref, c) =
            match pager.read_page_no_cache(page_idx as i64, frame_watermark, true, None) {
                Ok(result) => result,
                // on windows, zero read will trigger UnexpectedEof
                #[cfg(target_os = "windows")]
                Err(LimboError::CompletionError(crate::error::CompletionError::IOError(
                    std::io::ErrorKind::UnexpectedEof,
                    _,
                ))) => return Ok(None),
                Err(err) => return Err(err),
            };

        Ok(Some((page_ref, c)))
    }

    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn try_wal_watermark_read_page_end(
        &self,
        page: &mut [u8],
        page_ref: Arc<Page>,
    ) -> Result<bool> {
        let content = page_ref.get_contents();
        // empty read - attempt to read absent page
        if content.buffer().is_none_or(|b| b.is_empty()) {
            return Ok(false);
        }
        page.copy_from_slice(content.as_ptr());
        Ok(true)
    }

    /// Return unique set of page numbers changes after WAL watermark position in the current WAL session
    /// (so, if concurrent connection wrote something to the WAL - this method will not see this change)
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn wal_changed_pages_after(&self, frame_watermark: u64) -> Result<Vec<u32>> {
        self.check_unlocked()?;
        self.pager.load().wal_changed_pages_after(frame_watermark)
    }

    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn wal_state(&self) -> Result<WalState> {
        self.check_unlocked()?;
        self.pager.load().wal_state()
    }

    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn wal_get_frame(&self, frame_no: u64, frame: &mut [u8]) -> Result<WalFrameInfo> {
        use crate::storage::sqlite3_ondisk::parse_wal_frame_header;
        use crate::Buffer;

        self.check_unlocked()?;
        let buffer = Arc::new(Buffer::new_temporary(frame.len()));
        let pager = self.pager.load();
        let started_read_tx = !pager.holds_read_lock();
        if started_read_tx {
            pager.begin_read_tx()?;
        }
        let result = pager
            .wal_get_frame(frame_no, buffer.clone())
            .and_then(|c| self.db.io.wait_for_completion(c));
        if started_read_tx {
            pager.end_read_tx();
        }
        result?;
        frame.copy_from_slice(buffer.as_slice());
        let (header, _) = parse_wal_frame_header(frame);
        Ok(WalFrameInfo {
            page_no: header.page_number,
            db_size: header.db_size,
        })
    }

    /// Insert `frame` (header included) at the position `frame_no` in the WAL
    /// If WAL already has frame at that position - turso-db will compare content of the page and either report conflict or return OK
    /// If attempt to write frame at the position `frame_no` will create gap in the WAL - method will return error
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn wal_insert_frame(&self, frame_no: u64, frame: &[u8]) -> Result<WalFrameInfo> {
        self.check_unlocked()?;
        self.pager.load().wal_insert_frame(frame_no, frame)
    }

    /// Start WAL session by initiating read+write transaction for this connection
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn wal_insert_begin(&self) -> Result<()> {
        // WAL frames are written without SQL, so this API needs its own checks.
        self.check_unlocked()?;
        self.check_encryption_setup_complete()?;
        let pager = self.pager.load();
        pager.begin_read_tx()?;
        // Sync-engine drives WAL maintenance explicitly: any auto-restart of
        // the WAL header here would invalidate the watermarks the caller has
        // already published (see `wal_changed_pages_after`), so opt out of
        // every auto action for this write transaction.
        pager
            .io
            .block(|| pager.begin_write_tx(WalAutoActions::empty()))
            .inspect_err(|_| {
                pager.end_read_tx();
            })?;

        // start write transaction and disable auto-commit mode as SQL can be executed within WAL session (at caller own risk)
        self.set_tx_state(TransactionState::Write {
            schema_did_change: false,
        });
        self.start_explicit_transaction(pager.io.current_time_wall_clock());

        Ok(())
    }

    /// Finish WAL session by ending read+write transaction taken in the [Self::wal_insert_begin] method
    /// All frames written after last commit frame (db_size > 0) within the session will be rolled back
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn wal_insert_end(self: &Arc<Connection>, force_commit: bool) -> Result<()> {
        use crate::{return_if_io, types::IOResult};

        self.check_unlocked()?;
        {
            let pager = self.pager.load();

            let Some(wal) = pager.wal.as_ref() else {
                return Err(LimboError::InternalError(
                    "wal_insert_end called without a wal".to_string(),
                ));
            };

            let commit_err = if force_commit {
                pager
                    .io
                    .block(|| {
                        return_if_io!(pager.commit_wal(
                            WalAutoActions::empty(),
                            self.get_wal_autocheckpoint(),
                            self.get_sync_mode(),
                            self.get_data_sync_retry(),
                        ));
                        pager.commit_wal_end();
                        Ok(IOResult::Done(()))
                    })
                    .err()
            } else if self.get_sync_mode() == SyncMode::Full && wal.is_dirty() {
                let synced = wal
                    .sync(pager.get_sync_type())
                    .and_then(|c| pager.io.wait_for_completion(c));
                if let Err(err) = &synced {
                    crate::storage::pager::assert_sync_error_may_retry(
                        self.get_data_sync_retry(),
                        err,
                    );
                }
                synced.err()
            } else {
                None
            };

            self.auto_commit.store(true, Ordering::SeqCst);
            self.set_tx_state(TransactionState::None);

            if !force_commit {
                // remove all non-commited changes in case if WAL session left some suffix without commit frame
                if let Some(mv_store) = self.mv_store().as_ref() {
                    if let Some(tx_id) = self.get_mv_tx_id() {
                        mv_store.rollback_tx(tx_id, pager.clone(), self, MAIN_DB_ID);
                    }
                }
                pager.rollback(false, self, true);
            }
            wal.end_write_tx();
            wal.end_read_tx();
            if let Some(err) = commit_err {
                return Err(err);
            }
        }

        // let's re-parse schema from scratch if schema cookie changed compared to the our in-memory view of schema
        self.maybe_reparse_schema()?;
        Ok(())
    }

    /// Flush dirty pages to disk.
    pub fn cacheflush(&self) -> Result<Vec<Completion>> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        self.check_unlocked()?;
        let pager = self.pager.load();
        pager.io.block(|| pager.cacheflush())
    }

    pub fn checkpoint(self: &Arc<Self>, mode: CheckpointMode) -> Result<CheckpointResult> {
        use crate::mvcc::database::CheckpointStateMachine;
        use crate::state_machine::{StateTransition, TransitionResult};
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        self.check_unlocked()?;
        // Checkpointing invalidates this connection's cursors and page cache,
        // which breaks any statement suspended mid-execution, so refuse to run
        // while statements are active — same rule as PRAGMA wal_checkpoint.
        // The guard also rejects new statements until the checkpoint finishes
        // and cleans up pager checkpoint state if we bail out mid-flight.
        let _checkpoint_guard = self.begin_explicit_checkpoint(self.pager.load().clone(), false)?;
        if let Some(mv_store) = self.mv_store().as_ref() {
            let mode = if self.experimental_mvcc_passive_checkpoint_enabled() {
                assert!(
                    matches!(
                        mode,
                        CheckpointMode::Passive { .. } | CheckpointMode::Truncate { .. }
                    ),
                    "MVCC checkpoint supports only Truncate or Passive when experimental_mvcc_passive_checkpoint is enabled"
                );
                mode
            } else {
                CheckpointMode::Truncate {
                    upper_bound_inclusive: None,
                }
            };
            let pager = self.pager.load().clone();
            let io = pager.io.clone();
            let mut ckpt_sm = CheckpointStateMachine::new(
                pager,
                mv_store.clone(),
                self.clone(),
                true,
                self.get_sync_mode(),
                MAIN_DB_ID,
                mode,
            );
            loop {
                match ckpt_sm.step(&()) {
                    Ok(TransitionResult::Continue) => {}
                    Ok(TransitionResult::Done(result)) => return Ok(result),
                    Ok(TransitionResult::Io(iocompletions)) => {
                        if let Err(err) = iocompletions.wait(io.as_ref()) {
                            ckpt_sm.cleanup_after_external_io_error(err.clone())?;
                            return Err(err);
                        }
                    }
                    Err(err) => return Err(err),
                }
            }
        } else {
            self.pager
                .load()
                .blocking_checkpoint(mode, self.get_sync_mode())
        }
    }

    /// Close a connection and checkpoint. Fails with `StatementsInProgress`
    /// while an MVCC commit of this connection is in progress.
    pub fn close(&self) -> Result<()> {
        if self.is_closed() {
            return Ok(());
        }
        // Rolling back a transaction whose commit has built its log record
        // would remove its rows in memory while recovery still replays them.
        if self.n_active_mvcc_commits.load(Ordering::SeqCst) > 0 {
            return Err(LimboError::StatementsInProgress(
                "cannot close a connection while a commit is in progress",
            ));
        }
        self.closed.store(true, Ordering::SeqCst);
        if self.is_locked() {
            // A locked connection read and wrote nothing, so it has nothing
            // to roll back. It does not checkpoint either: its pager has no
            // key, and checkpoint pages are encrypted. It is not in
            // `n_connections` (see `Database::n_connections`).
            return Ok(());
        }
        let pager = self.pager.load();

        match self.get_tx_state() {
            TransactionState::None => {
                // No active transaction
            }
            _ => {
                if self.mvcc_enabled() {
                    if let Some(mv_store) = self.mv_store().as_ref() {
                        if let Some(tx_id) = self.get_mv_tx_id() {
                            mv_store.rollback_tx(tx_id, pager.clone(), self, MAIN_DB_ID);
                        }
                    }
                    pager.end_read_tx();
                } else {
                    pager.rollback_tx(self);
                }
                // Roll back all attached DB transactions regardless of main
                // DB mode — a :memory: attached DB may use WAL even when the
                // main DB uses MVCC.
                self.rollback_attached_mvcc_txs(false);
                self.rollback_attached_wal_txns();
                self.set_tx_state(TransactionState::None);
            }
        }
        self.index_methods_on_transaction_rolled_back();
        self.clear_mvcc_log_meta();

        let is_memory_db = is_memory_like(&self.db.path);
        // For MVCC the shutdown checkpoint only fsyncs the WAL, which is needed only while
        // the WAL holds frames that are not yet copied into the database file.
        let should_checkpoint_on_close = pager.wal.as_ref().is_none_or(|wal| {
            wal.should_checkpoint_on_close()
                && (!self.mvcc_enabled() || wal.get_max_frame_in_wal() > wal.backfill_frame())
        });
        if self.db.n_connections.fetch_sub(1, Ordering::SeqCst).eq(&1)
            && !self.db.is_readonly()
            && !is_memory_db
            && should_checkpoint_on_close
        {
            self.pager
                .load()
                .checkpoint_shutdown(self.wal_auto_actions(), self.get_sync_mode())?;
        };
        Ok(())
    }

    /// Disable every automatic WAL maintenance action for this connection
    /// (auto-checkpoint AND WAL header restart). Sync-engine consumers call
    /// this so they own all WAL bookkeeping themselves.
    pub fn wal_auto_actions_disable(&self) {
        self.wal_auto_actions
            .store(WalAutoActions::empty().bits(), Ordering::SeqCst);
    }

    /// Returns the set of automatic WAL maintenance actions this connection
    /// permits. MVCC connections always return an empty set because the
    /// MVCC checkpoint state machine drives WAL maintenance explicitly.
    pub fn wal_auto_actions(&self) -> WalAutoActions {
        if self.db.get_mv_store().is_some() {
            return WalAutoActions::empty();
        }
        WalAutoActions::from_bits_truncate(self.wal_auto_actions.load(Ordering::SeqCst))
    }

    pub(crate) fn get_wal_autocheckpoint(&self) -> u32 {
        self.wal_autocheckpoint.load(Ordering::SeqCst)
    }

    pub(crate) fn set_wal_autocheckpoint(&self, frames: u32) {
        self.wal_autocheckpoint.store(frames, Ordering::SeqCst);
        self.bump_prepare_context_generation();
    }

    /// Publish the connection's current schema snapshot to the shared database
    /// cache after a successful commit so other live connections can refresh.
    pub fn publish_schema_if_newer(&self) {
        // The schema of a locked connection is empty, not the schema of the
        // database.
        if self.is_locked() {
            return;
        }
        let schema = self.schema.read().clone();
        self.db.update_schema_if_newer(schema);
    }

    /// Publish the connection's current schema snapshot after pages were
    /// replaced outside normal SQL commit ordering.
    ///
    /// External restore paths can move the schema cookie backwards. In that
    /// case the shared schema cache must be replaced rather than updated
    /// monotonically, otherwise new connections can re-adopt stale metadata.
    #[cfg(feature = "conn_raw_api")]
    pub fn publish_schema_after_external_restore(&self) -> Result<()> {
        self.check_unlocked()?;
        if self.get_tx_state() != TransactionState::None {
            return Err(LimboError::Busy);
        }
        if self.get_mv_tx().is_some() || self.next_attached_mv_tx().is_some() {
            return Err(LimboError::Busy);
        }

        let schema = self.schema.read().clone();
        self.db.with_schema_mut(|current| {
            *current = schema.as_ref().try_clone()?;
            Ok(())
        })?;
        Ok(())
    }

    /// Like [`Self::publish_schema_after_external_restore`], for a caller that published its
    /// last commit and released the write lock before it calls this.
    ///
    /// Another connection can commit DDL after that commit. Replacing the shared schema with this
    /// connection's schema would then hide the other connection's change from every connection
    /// that opens later, until something forces a reparse. So this reparses first when the
    /// committed schema cookie differs from the version of this connection's schema. It replaces
    /// the shared schema only if nothing published a schema since the cookie was read. A commit
    /// that lands after the replace publishes its own, newer schema.
    #[cfg(feature = "conn_raw_api")]
    pub fn publish_schema_after_external_restore_if_current(self: &Arc<Self>) -> Result<()> {
        const ATTEMPTS: usize = 8;
        for _ in 0..ATTEMPTS {
            if self.get_tx_state() != TransactionState::None {
                return Err(LimboError::Busy);
            }
            if self.get_mv_tx().is_some() || self.next_attached_mv_tx().is_some() {
                return Err(LimboError::Busy);
            }

            let shared_before = self.db.clone_schema();
            let schema = self.schema.read().clone();
            if self.read_committed_schema_cookie()? != schema.schema_version {
                self.force_reparse_schema_without_publish()?;
                continue;
            }
            let schema = Arc::new(schema.as_ref().try_clone()?);
            if self.db.replace_schema_if_unchanged(&shared_before, schema) {
                return Ok(());
            }
        }
        // Other connections kept committing and publishing schemas. Their schemas are newer
        // than this connection's, so leaving the shared schema alone is correct.
        tracing::warn!(
            "schema publish skipped: the shared schema kept changing during {ATTEMPTS} attempts"
        );
        Ok(())
    }

    /// Roll back the main-database MVCC transaction while keeping the
    /// surrounding raw WAL-insert session open.
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn reset_main_mvcc_tx_for_wal_session(&self) {
        let mv_store = self.mv_store();
        let Some(mv_store) = mv_store.as_ref() else {
            return;
        };
        let Some(tx_id) = self.get_mv_tx_id() else {
            return;
        };
        let pager = self.pager.load();
        mv_store.rollback_tx(tx_id, pager.clone(), self, MAIN_DB_ID);
    }

    /// Discard the main-db MVCC transaction left by a sync raw-WAL session
    /// before reparsing state after external file replacement.
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn discard_main_mvcc_tx_after_external_restore(&self) {
        let pager = self.pager.load();
        self.clear_internal_main_mvcc_tx(&pager);
    }

    /// Returns whether the main database currently has a live MVCC transaction.
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn has_main_mvcc_tx_for_wal_session(&self) -> bool {
        self.get_mv_tx_id().is_some()
    }

    /// Commit the main-database MVCC transaction while keeping the surrounding
    /// raw WAL-insert session open.
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn commit_main_mvcc_tx_for_wal_session(self: &Arc<Self>) -> Result<()> {
        self.check_unlocked()?;
        let mv_store_handle = self.mv_store();
        let Some(mv_store) = mv_store_handle.as_ref() else {
            return Ok(());
        };
        let Some(tx_id) = self.get_mv_tx_id() else {
            return Ok(());
        };

        let mut state_machine = mv_store.commit_tx(tx_id, self, MAIN_DB_ID)?;
        while let crate::types::IOResult::IO(io) = state_machine.step(mv_store)? {
            io.wait(self.db.io.as_ref())?;
        }
        assert!(state_machine.is_finalized());
        self.set_mv_tx(None);
        self.publish_schema_if_newer();
        Ok(())
    }

    #[cfg(feature = "conn_raw_api")]
    pub fn reload_wal_after_external_restore(&self) -> Result<()> {
        self.check_unlocked()?;
        // The restored frames come without SQL, so this API needs its own check.
        self.check_encryption_setup_complete()?;
        let encryption_key = self.encryption_key.get().map(Box::as_ref).cloned();
        self.db
            .reload_wal_after_external_restore_with_encryption_key(encryption_key)
    }

    /// Enable or disable writing portable logical-change metadata into MVCC
    /// logical-log frames.
    pub fn set_portable_logical_changes_enabled(&self, enabled: bool) {
        #[cfg(feature = "conn_raw_api")]
        {
            self.portable_logical_changes_enabled
                .store(enabled, Ordering::Release);
        }
        let _ = enabled;
    }

    pub(crate) fn portable_logical_changes_enabled(&self) -> bool {
        #[cfg(feature = "conn_raw_api")]
        {
            self.portable_logical_changes_enabled
                .load(Ordering::Acquire)
        }
        #[cfg(not(feature = "conn_raw_api"))]
        {
            false
        }
    }

    pub fn set_mvcc_log_meta(&self, key: String, value: Option<String>) {
        #[cfg(feature = "conn_raw_api")]
        {
            let mut metadata = self.mvcc_log_metadata.write();
            match value {
                Some(value) => {
                    metadata.insert(key, value);
                }
                None => {
                    metadata.remove(&key);
                }
            }
        }
        #[cfg(not(feature = "conn_raw_api"))]
        {
            let _ = (key, value);
        }
    }

    #[cfg(feature = "conn_raw_api")]
    pub(crate) fn mvcc_log_meta_snapshot(&self) -> HashMap<String, String> {
        self.mvcc_log_metadata.read().clone()
    }

    fn clear_mvcc_log_meta(&self) {
        #[cfg(feature = "conn_raw_api")]
        {
            self.mvcc_log_metadata.write().clear();
        }
    }

    pub fn mvcc_log_meta(&self, key: &str) -> Option<String> {
        #[cfg(feature = "conn_raw_api")]
        {
            return self.mvcc_log_metadata.read().get(key).cloned();
        }
        #[cfg(not(feature = "conn_raw_api"))]
        {
            let _ = key;
            None
        }
    }

    #[cfg(feature = "simulator")]
    pub fn checkpoint_for_testing(&self, mode: CheckpointMode) -> Result<CheckpointResult> {
        self.check_unlocked()?;
        let pager = self.pager.load();
        pager
            .io
            .block(|| pager.checkpoint(mode, SyncMode::Full, true))
    }

    #[cfg(all(feature = "simulator", target_pointer_width = "64", host_shared_wal))]
    pub fn install_unpublished_backfill_proof_for_testing(
        &self,
        upper_bound_inclusive: u64,
    ) -> Result<()> {
        self.check_unlocked()?;
        let pager = self.pager.load();
        let proof_nbackfills =
            pager.run_checkpoint_until_post_sync_gap_for_testing(CheckpointMode::Passive {
                upper_bound_inclusive: Some(upper_bound_inclusive),
            })?;
        let authority = self.db.shared_wal_coordination()?.ok_or_else(|| {
            LimboError::InternalError("shared WAL authority is unavailable".into())
        })?;
        let snapshot_before_publish = authority.snapshot();
        if snapshot_before_publish.nbackfills != 0 {
            return Err(LimboError::InternalError(
                "unpublished-proof setup requires nbackfills to remain unpublished".into(),
            ));
        }

        let (db_size_pages, db_header_crc32c) = db_identity_for_testing(Path::new(&self.db.path))?;
        authority.install_backfill_proof(
            crate::storage::shared_wal_coordination::SharedWalCoordinationHeader {
                nbackfills: proof_nbackfills,
                ..snapshot_before_publish
            },
            db_size_pages,
            db_header_crc32c,
        );
        Ok(())
    }

    pub fn last_insert_rowid(&self) -> i64 {
        self.last_insert_rowid.load(Ordering::SeqCst)
    }

    pub(crate) fn update_last_rowid(&self, rowid: i64) {
        self.last_insert_rowid.store(rowid, Ordering::SeqCst);
    }

    pub(crate) fn add_total_changes(&self, num_changes: i64) {
        self.total_changes.fetch_add(num_changes, Ordering::SeqCst);
    }

    pub(crate) fn set_changes(&self, num_changes: i64) {
        self.changes.store(num_changes, Ordering::SeqCst);
    }

    pub fn changes(&self) -> i64 {
        self.changes.load(Ordering::SeqCst)
    }

    pub fn total_changes(&self) -> i64 {
        self.total_changes.load(Ordering::SeqCst)
    }

    pub(crate) fn get_cache_size(&self) -> i32 {
        self.cache_size.load(Ordering::SeqCst)
    }
    pub(crate) fn set_cache_size(&self, size: i32) {
        self.cache_size.store(size, Ordering::SeqCst);
        self.bump_prepare_context_generation();
    }

    pub fn get_capture_data_changes_info(
        &self,
    ) -> crate::sync::RwLockReadGuard<'_, Option<CaptureDataChangesInfo>> {
        self.capture_data_changes.read()
    }
    pub(crate) fn set_capture_data_changes_info(&self, opts: Option<CaptureDataChangesInfo>) {
        *self.capture_data_changes.write() = opts;
        self.bump_prepare_context_generation();
    }
    pub(crate) fn get_cdc_transaction_id(&self) -> i64 {
        self.cdc_transaction_id.load(Ordering::SeqCst)
    }
    pub(crate) fn set_cdc_transaction_id(&self, id: i64) {
        self.cdc_transaction_id.store(id, Ordering::SeqCst);
    }
    pub fn get_page_size(&self) -> PageSize {
        // A locked connection to a locked database knows only the page size
        // of the header, which no key authenticated yet.
        if let Some(page_size) = self
            .is_locked()
            .then(|| self.db.locked_page_size())
            .flatten()
        {
            return page_size;
        }
        self.pager.load().get_page_size_unchecked()
    }

    /// Starts reading the page size, page count and freelist count of the
    /// main database, and the size of its MVCC logical log. An embedder uses
    /// it to measure the database on a user's connection, whatever role the
    /// user set.
    pub fn storage_stats(self: &Arc<Connection>) -> StorageStatsRead {
        StorageStatsRead {
            connection: self.clone(),
            statement: None,
            stats: None,
        }
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    pub(crate) fn is_query_only(&self) -> bool {
        self.query_only.get()
    }

    pub fn get_database_canonical_path(&self) -> String {
        self.db.get_database_canonical_path()
    }

    /// Check if a specific attached database is read only or not, by its index
    pub fn is_readonly(&self, index: usize) -> bool {
        match index {
            crate::MAIN_DB_ID => self.db.is_readonly(),
            crate::TEMP_DB_ID => self
                .temp
                .database
                .read()
                .as_ref()
                .is_some_and(|temp_db| temp_db.db.is_readonly()),
            _ => {
                let db = self.attached_databases.read().get_database_by_index(index);
                db.expect("Should never have called this without being sure the database exists")
                    .is_readonly()
            }
        }
    }

    /// Reset the page size for the current connection.
    ///
    /// Specifying a new page size does not change the page size immediately.
    /// Instead, the new page size is remembered and is used to set the page size when the database
    /// is first created, if it does not already exist when the page_size pragma is issued,
    /// or at the next VACUUM command that is run on the same database connection while not in WAL mode.
    /// `VACUUM INTO` uses it for the output database even in WAL mode.
    pub fn reset_page_size(&self, database_id: usize, size: u32) -> Result<()> {
        self.check_unlocked()?;
        // A statement cannot set the page size while an encryption value
        // waits, so this API cannot either.
        self.check_encryption_setup_complete()?;
        if self
            .get_pager_from_database_index(&database_id)?
            .encryption_cipher()
            != CipherMode::None
        {
            return Err(LimboError::InvalidArgument(
                "encrypted database page size is fixed when opening the database".into(),
            ));
        }
        self.next_page_size.store(size, Ordering::SeqCst);
        if self.get_source_database(database_id).initialized() {
            return Ok(());
        }
        let Some(size) = PageSize::new(size) else {
            return Ok(());
        };

        let pager = self.get_pager_from_database_index(&database_id)?;
        pager.set_initial_page_size(size)?;
        // MvStore caches a copy of the database header in `global_header`, captured from the
        // pager during bootstrap (before any PRAGMA page_size can run). Propagate the new
        // page size so subsequent transactions and any header lookups see the same value the
        // pager will write to disk; otherwise paths like op_open_ephemeral allocate buffers
        // sized to the connection's page_size but compute usable_space from the stale 4 KiB
        // global header, tripping the btree_init_page assertion.
        if let Some(mv_store) = self.mv_store_for_db(database_id).as_ref() {
            mv_store.set_global_page_size(size);
        }
        self.bump_prepare_context_generation();

        Ok(())
    }

    #[cfg(feature = "fs")]
    pub fn open_new(
        &self,
        path: &str,
        vfs: &str,
        dialect: Arc<dyn crate::Dialect>,
    ) -> Result<(Arc<dyn IO>, Arc<Database>)> {
        Database::open_with_vfs(&self.db, path, vfs, dialect)
    }

    pub fn list_vfs(&self) -> Vec<String> {
        #[allow(unused_mut)]
        let mut all_vfs = vec![String::from("memory")];
        #[cfg(feature = "fs")]
        {
            #[cfg(target_family = "unix")]
            {
                all_vfs.push("syscall".to_string());
            }
            #[cfg(all(target_os = "linux", feature = "io_uring"))]
            {
                all_vfs.push("io_uring".to_string());
            }
            #[cfg(all(target_os = "windows", feature = "experimental_win_iocp"))]
            {
                all_vfs.push("experimental_win_iocp".to_string());
            }
            all_vfs.extend(crate::ext::list_vfs_modules());
        }
        all_vfs
    }

    pub fn get_auto_commit(&self) -> bool {
        self.auto_commit.load(Ordering::SeqCst)
    }

    /// Sets the times of the client command that is about to run, or clears
    /// them with `None`. While set, every statement of the command reports
    /// `times.statement` as its start, and a statement in autocommit mode
    /// reports `times.transaction` as the start of its transaction, instead
    /// of the time at which the statement starts. A server calls this when
    /// it receives a command message that holds several statements.
    pub fn set_command_times(&self, times: Option<crate::dialect::StatementTimes>) {
        *self.command_times.write() = times.map(Box::new);
    }

    /// The times set by `set_command_times`.
    pub(crate) fn command_times(&self) -> Option<crate::dialect::StatementTimes> {
        self.command_times.read().as_deref().copied()
    }

    /// The start of the transaction of a statement that starts now, which PostgreSQL's `now()`
    /// reports. In autocommit mode with no command times, each statement is a transaction of
    /// its own, so each call returns a new time.
    pub fn transaction_start(&self) -> WallClockInstant {
        crate::dialect::StatementTimes::new(self.current_time_wall_clock(), self).transaction
    }

    /// The wall clock now.
    pub fn current_time_wall_clock(&self) -> WallClockInstant {
        self.pager.load().io.current_time_wall_clock()
    }

    /// Turns autocommit off because the user starts a transaction at `now`,
    /// which PostgreSQL's `now()` then returns until the transaction ends. A
    /// command that starts several transactions gives them all the start of
    /// the command.
    pub(crate) fn start_explicit_transaction(&self, now: WallClockInstant) {
        let start = self.command_times().map_or(now, |times| times.transaction);
        *self.explicit_transaction_start.write() = Some(start);
        self.auto_commit.store(false, Ordering::SeqCst);
    }

    /// When the open explicit transaction started.
    pub(crate) fn explicit_transaction_start(&self) -> WallClockInstant {
        turso_assert!(
            !self.get_auto_commit(),
            "only an explicit transaction has a start time"
        );
        self.explicit_transaction_start
            .read()
            .expect("every explicit transaction starts in start_explicit_transaction")
    }

    /// Mark the active explicit transaction poisoned so COMMIT rolls it back.
    ///
    /// This is used when a write statement under BEGIN is abandoned before it
    /// reaches Halt/Done and that statement did not open a statement savepoint.
    pub(crate) fn mark_tx_poisoned(&self) {
        self.poisoned_tx.store(true, Ordering::SeqCst);
    }

    /// Return whether the active explicit transaction must roll back at COMMIT.
    pub(crate) fn tx_is_poisoned(&self) -> bool {
        self.poisoned_tx.load(Ordering::SeqCst)
    }

    /// Clear the poison marker after BEGIN, COMMIT, or ROLLBACK.
    fn clear_tx_poison(&self) {
        self.poisoned_tx.store(false, Ordering::SeqCst);
    }

    pub fn set_load_extension_enabled(&self, enabled: bool) {
        self.enable_load_extension.store(enabled, Ordering::Release);
    }

    pub(crate) fn can_load_extensions(&self) -> bool {
        self.enable_load_extension.load(Ordering::Acquire)
    }

    pub fn reparse_schema_after_extension_load(self: &Arc<Connection>) -> Result<()> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        // A locked connection has no schema yet. It takes the schema of the
        // database when a key unlocks it.
        if self.is_locked() {
            return Ok(());
        }
        // Collect row data from the Statement first, then drop the Statement
        // before taking the schema write lock. This prevents a deadlock in MVCC
        // mode where Statement::drop -> abort -> rollback_tx -> schema.read()
        // would deadlock against the schema write lock.
        let mut rows_data: Vec<(String, String, String, i64, Option<String>)> = Vec::new();
        {
            let mut rows = self.prepare_schema_table_read()?;
            rows.run_with_row_callback(|row| {
                let ty = row.get::<&str>(0)?.to_string();
                let name = row.get::<&str>(1)?.to_string();
                let table_name = row.get::<&str>(2)?.to_string();
                let root_page = row.get::<i64>(3)?;
                let sql = row.get::<&str>(4).ok().map(|s| s.to_string());
                rows_data.push((ty, name, table_name, root_page, sql));
                Ok(())
            })?;
        } // Statement dropped here, before schema write lock

        let syms = self.syms.read();
        self.with_schema_mut(|schema| -> Result<()> {
            // Incremental re-parse after extension loading. The schema already has
            // tables/indices/views from initial parse. We only need to pick up
            // entries that previously failed (e.g. virtual tables whose module
            // wasn't loaded yet). "Already exists" errors are expected and skipped.
            let mut unbuilt = crate::schema::UnbuiltViewsAndIndexes::default();

            let attached_resolver = |name: &str| -> Option<usize> {
                self.qualifiers
                    .database_id(&crate::util::normalize_ident(self.ident_rules(), name))
            };
            let dialect = self.db.dialect();
            for (ty, name, table_name, root_page, sql) in &rows_data {
                match dialect.catalog().add_stored_row(
                    schema,
                    &crate::dialect::StoredSchemaRow {
                        kind: ty,
                        name,
                        table_name,
                        root_page: *root_page,
                        definition: sql.as_deref(),
                    },
                    &syms,
                    &mut unbuilt,
                    &attached_resolver,
                    dialect.as_ref(),
                ) {
                    Ok(()) => {}
                    Err(LimboError::DuplicateTable(_)) => {}
                    Err(LimboError::ExtensionError(msg)) => {
                        eprintln!("Warning: {msg}");
                    }
                    Err(e) => return Err(e),
                }
            }
            match dialect.catalog().build_views_and_indexes(
                schema,
                &dialect,
                &syms,
                unbuilt,
                false,
                Some(crate::schema::StoredBindFailure::OfLoad),
            ) {
                Ok(()) => {}
                Err(LimboError::DuplicateTable(_)) => {}
                Err(LimboError::ExtensionError(msg)) => eprintln!("Warning: {msg}"),
                Err(e) => return Err(e),
            }
            Ok(())
        })?
    }

    // Clearly there is something to improve here, Vec<Vec<Value>> isn't a couple of tea
    /// Query the current rows/values of `pragma_name`.
    pub fn pragma_query(self: &Arc<Connection>, pragma_name: &str) -> Result<Vec<Vec<Value>>> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        let pragma = format!("PRAGMA {pragma_name}");
        let mut stmt = self.prepare_sqlite(pragma)?;
        stmt.run_collect_rows()
    }

    /// Set a new value to `pragma_name`.
    ///
    /// Some pragmas will return the updated value which cannot be retrieved
    /// with this method.
    pub fn pragma_update<V: Display>(
        self: &Arc<Connection>,
        pragma_name: &str,
        pragma_value: V,
    ) -> Result<Vec<Vec<Value>>> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        let pragma = format!("PRAGMA {pragma_name} = {pragma_value}");
        let mut stmt = self.prepare_sqlite(pragma)?;
        stmt.run_collect_rows()
    }

    /// The NaN rule of the database this connection belongs to.
    pub(crate) fn nan_policy(&self) -> crate::types::NanPolicy {
        self.db.nan_policy()
    }

    /// The SQL dialect of the database this connection belongs to.
    pub fn dialect(&self) -> Arc<dyn crate::Dialect> {
        self.db.dialect()
    }

    /// The dialect of the database, as a reference. Opcodes call this for
    /// each row: a clone of the `Arc` and its drop each change the shared
    /// reference count with an atomic operation.
    pub(crate) fn dialect_ref(&self) -> &dyn crate::Dialect {
        self.db.dialect_ref()
    }

    /// Registers `table` in the schema of the database, as
    /// [Database::register_internal_vtab] does, and copies that schema into
    /// this connection. A locked connection refuses this with "file is not a
    /// database", because the schema shows the tables of the database after
    /// another connection unlocks it (see [Connection::is_locked]).
    pub fn register_internal_vtab<T>(&self, table: T) -> Result<String>
    where
        T: crate::vtab::InternalVirtualTable + 'static,
    {
        self.check_unlocked()?;
        let name = self.db.register_internal_vtab(table)?;
        *self.schema.write() = self.db.clone_schema();
        self.bump_prepare_context_generation();
        Ok(name)
    }

    /// Registers `table` in the schema of the database, as
    /// [Database::register_virtual_table] does, and copies that schema into
    /// this connection. A locked connection refuses this, as
    /// [Connection::register_internal_vtab] does.
    pub fn register_virtual_table(&self, table: Arc<crate::VirtualTable>) -> Result<String> {
        self.check_unlocked()?;
        let name = self.db.register_virtual_table(table)?;
        *self.schema.write() = self.db.clone_schema();
        self.bump_prepare_context_generation();
        Ok(name)
    }

    pub fn current_schema(&self) -> Arc<Schema> {
        self.schema.read().clone()
    }

    /// Binds and types a stored expression as a schema load does, and keeps each SQL
    /// function call as a call ([crate::translate::expr::analyze_stored_expression]).
    /// For code that prints stored expressions. No statement runs the result.
    pub fn analyze_stored_expression(
        &self,
        schema: &Schema,
        namespace: crate::namespace::NamespaceId,
        what: crate::AnalyzedExpression<'_>,
        expr: &ast::Expr,
    ) -> Result<ast::Expr> {
        let syms = self.syms.read();
        let stored_scope = schema.stored_schema_scope();
        let resolver = schema.stored_schema_resolver(&stored_scope, &syms, self.dialect());
        let mut expr = expr.clone();
        let namespace = crate::namespace::NamespaceRef {
            database_id: crate::MAIN_DB_ID,
            id: namespace,
        };
        crate::translate::expr::analyze_stored_expression(&mut expr, what, namespace, &resolver)?;
        Ok(expr)
    }

    pub fn attached_database_names(&self) -> Vec<String> {
        self.qualifiers
            .attached_databases()
            .into_iter()
            .map(|namespace| namespace.name)
            .collect()
    }

    pub(crate) fn experimental_views_enabled(&self) -> bool {
        self.db.experimental_views_enabled()
    }

    pub(crate) fn experimental_index_method_enabled(&self) -> bool {
        self.db.experimental_index_method_enabled()
    }

    pub(crate) fn experimental_attach_enabled(&self) -> bool {
        self.db.experimental_attach_enabled()
    }

    pub(crate) fn experimental_vacuum_enabled(&self) -> bool {
        self.db.experimental_vacuum_enabled()
    }

    pub(crate) fn experimental_mvcc_passive_checkpoint_enabled(&self) -> bool {
        self.db.experimental_mvcc_passive_checkpoint_enabled()
    }

    pub(crate) fn experimental_multiprocess_wal_enabled(&self) -> bool {
        self.db.experimental_multiprocess_wal_enabled()
    }

    pub(crate) fn experimental_without_rowid_enabled(&self) -> bool {
        self.db.experimental_without_rowid_enabled()
    }

    pub fn mvcc_enabled(&self) -> bool {
        self.db.mvcc_enabled()
    }

    pub fn mv_store(&self) -> impl Deref<Target = Option<Arc<MvStore>>> {
        struct TransparentWrapper<T>(T);

        impl<T> Deref for TransparentWrapper<T> {
            type Target = T;

            fn deref(&self) -> &Self::Target {
                &self.0
            }
        }

        // Never use MV store for bootstrapping - we read state directly from sqlite_schema in the DB file.
        // A locked connection must not see the rows that another connection loaded.
        if !self.is_mvcc_bootstrap_connection() && !self.is_locked() {
            either::Left(self.db.get_mv_store())
        } else {
            either::Right(TransparentWrapper(None))
        }
    }

    #[cfg(any(test, injected_yields))]
    pub fn set_yield_injector(&self, injector: Option<Arc<dyn YieldInjector>>) {
        let mut slot = self.yield_injector.write();
        match injector {
            Some(injector) => {
                turso_assert!(
                    slot.is_none(),
                    "yield injector should be empty before installing a new one"
                );
                *slot = Some(injector);
                crate::mvcc::yield_hooks::count_installed_injector(true);
            }
            None => {
                turso_assert!(
                    slot.is_some(),
                    "yield injector should be installed before it is cleared"
                );
                *slot = None;
                crate::mvcc::yield_hooks::count_installed_injector(false);
            }
        }
    }

    #[cfg(any(test, injected_yields))]
    pub(crate) fn yield_injector(&self) -> Option<Arc<dyn YieldInjector>> {
        self.yield_injector.read().clone()
    }

    #[cfg(any(test, injected_yields))]
    pub fn set_failure_injector(&self, injector: Option<Arc<dyn FailureInjector>>) {
        let mut slot = self.failure_injector.write();
        match injector {
            Some(injector) => {
                turso_assert!(
                    slot.is_none(),
                    "failure injector should be empty before installing a new one"
                );
                *slot = Some(injector);
                crate::mvcc::yield_hooks::count_installed_injector(true);
            }
            None => {
                turso_assert!(
                    slot.is_some(),
                    "failure injector should be installed before it is cleared"
                );
                *slot = None;
                crate::mvcc::yield_hooks::count_installed_injector(false);
            }
        }
    }

    #[cfg(any(test, injected_yields))]
    pub(crate) fn failure_injector(&self) -> Option<Arc<dyn FailureInjector>> {
        self.failure_injector.read().clone()
    }

    #[cfg(any(test, injected_yields))]
    #[inline(always)]
    pub(crate) fn next_yield_instance_id(&self) -> u64 {
        self.yield_instance_id_counter
            .fetch_add(1, Ordering::Relaxed)
    }

    /// Query the current value(s) of `pragma_name` associated to
    /// `pragma_value`.
    ///
    /// This method can be used with query-only pragmas which need an argument
    /// (e.g. `table_info('one_tbl')`) or pragmas which returns value(s)
    /// (e.g. `integrity_check`).
    pub fn pragma<V: Display>(
        self: &Arc<Connection>,
        pragma_name: &str,
        pragma_value: V,
    ) -> Result<Vec<Vec<Value>>> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        let pragma = format!("PRAGMA {pragma_name}({pragma_value})");
        self.prepare_sqlite(pragma)?.run_collect_rows()
    }

    #[inline]
    pub fn with_schema_mut<T>(&self, f: impl FnOnce(&mut Schema) -> T) -> Result<T> {
        let mut schema_ref = self.schema.write();
        let schema = Schema::try_make_mut(&mut schema_ref)?;
        Ok(f(schema))
    }

    /// Mutate the schema for a specific database (main or attached).
    pub(crate) fn with_database_schema_mut<T>(
        &self,
        database_id: usize,
        f: impl FnOnce(&mut Schema) -> T,
    ) -> Result<T> {
        match database_id {
            crate::MAIN_DB_ID => self.with_schema_mut(f),
            crate::TEMP_DB_ID => {
                // The temp database is connection-local, no other connection can
                // reference its schema, so we can mutate it directly without cloning
                // into `database_schemas`.
                let temp_db_guard = self.temp.database.read();
                let temp_db = temp_db_guard
                    .as_ref()
                    .expect("temp database should be initialized before schema mutation");
                let mut schema_guard = temp_db.db.schema.lock();
                let schema = Schema::try_make_mut(&mut schema_guard)?;
                let result = f(schema);
                self.bump_prepare_context_generation();
                Ok(result)
            }
            _ => {
                // For attached databases, update a connection-local copy of the schema.
                // We don't update the shared db.schema until after the WAL commit, so
                // other connections won't see uncommitted schema changes (which would
                // cause SchemaUpdated mismatches).
                let mut schemas = self.database_schemas.write();
                let schema_arc = schemas.entry(database_id).or_insert_with(|| {
                    let attached_dbs = self.attached_databases.read();
                    let entry = attached_dbs
                        .index_to_data
                        .get(&database_id)
                        .expect("Database ID should be valid");
                    let schema = entry.db.schema.lock().clone();
                    schema
                });
                let schema = Schema::try_make_mut(schema_arc)?;
                let result = f(schema);
                self.bump_prepare_context_generation();
                Ok(result)
            }
        }
    }

    pub(crate) fn is_db_initialized(&self) -> bool {
        self.db.initialized()
    }

    pub fn get_pager_from_database_index(&self, index: &usize) -> Result<Arc<Pager>> {
        match *index {
            crate::MAIN_DB_ID => Ok(self.pager.load().clone()),
            crate::TEMP_DB_ID => {
                // Lazily initialize the temp database if it hasn't been created yet.
                if self.temp.database.read().is_none() {
                    self.ensure_temp_database()?;
                }
                Ok(self
                    .temp
                    .database
                    .read()
                    .as_ref()
                    .map(|temp_db| temp_db.pager.clone())
                    .expect("temp database should be initialized after ensure_temp_database"))
            }
            _ => self
                .attached_databases
                .read()
                .get_pager_by_index(index)
                .ok_or_else(|| {
                    LimboError::InternalError(format!(
                        "database index {index} is missing from the attached catalog"
                    ))
                }),
        }
    }

    /// Get the database id for a schema name ("main", "temp", or an attached db alias).
    pub fn get_database_id_by_name(&self, name: &str) -> Result<usize> {
        self.current_qualifiers()
            .database_id(&crate::util::normalize_ident(self.ident_rules(), name))
            .ok_or_else(|| LimboError::UndefinedDatabase {
                name: name.to_string(),
            })
    }

    /// Get the Database object for a given database id.
    pub(crate) fn get_source_database(&self, database_id: usize) -> Arc<Database> {
        match database_id {
            MAIN_DB_ID => self.db.clone(),
            TEMP_DB_ID => self
                .temp
                .database
                .read()
                .as_ref()
                .map(|temp_db| temp_db.db.clone())
                .unwrap_or_else(|| self.db.clone()),
            _ => self
                .attached_databases
                .read()
                .get_database_by_index(database_id)
                .expect("database index should be valid"),
        }
    }

    pub(crate) fn is_attached(&self, alias: &str) -> bool {
        self.qualifiers
            .attached_databases()
            .iter()
            .any(|namespace| namespace.name == alias)
    }

    /// List all attached database aliases
    pub fn list_attached_databases(&self) -> Vec<String> {
        self.attached_database_names()
    }

    /// Invoke `f` with a slice of all non-main database (index, pager) pairs
    /// (temp + attached).The internal locks are released before `f` runs, which also
    /// makes it safe for `f` to call back into the connection (e.g. `mv_store_for_db`,
    /// which re-reads the attached-database catalog).
    #[inline(always)]
    pub(crate) fn with_all_attached_pagers_with_index<F, R>(&self, f: F) -> R
    where
        F: FnOnce(&[(usize, Arc<Pager>)]) -> R,
    {
        return if !self.has_non_main_pagers.load(Ordering::Acquire) {
            f(&[])
        } else {
            attach_all_pagers_cold(self, f)
        };

        #[inline(never)]
        fn attach_all_pagers_cold<F, R>(conn: &Connection, f: F) -> R
        where
            F: FnOnce(&[(usize, Arc<Pager>)]) -> R,
        {
            let mut pagers: SmallVec<[(usize, Arc<Pager>); 8]> = SmallVec::new();
            if let Some(temp_db) = conn.temp.database.read().as_ref() {
                pagers.push((crate::TEMP_DB_ID, temp_db.pager.clone()));
            }
            {
                let catalog = conn.attached_databases.read();
                for (&idx, entry) in catalog.index_to_data.iter() {
                    pagers.push((idx, entry.pager.clone()));
                }
            }
            f(&pagers)
        }
    }

    pub(crate) fn database_schemas(&self) -> &RwLock<HashMap<usize, Arc<Schema>>> {
        &self.database_schemas
    }

    fn cached_non_main_schema(&self, database_id: usize) -> Arc<Schema> {
        turso_assert_ne!(database_id, crate::MAIN_DB_ID);
        // TEMP is the sole source-of-truth path: writes go directly to
        // `temp_db.db.schema` (see `with_database_schema_mut`), so skip
        // `database_schemas` entirely to avoid stale reads.
        if database_id == crate::TEMP_DB_ID {
            return self
                .temp
                .database
                .read()
                .as_ref()
                .map(|temp_db| temp_db.db.schema.lock().clone())
                .unwrap_or_else(|| self.empty_temp_schema());
        }
        if let Some(schema) = self.database_schemas.read().get(&database_id).cloned() {
            return schema;
        }

        let attached_dbs = self.attached_databases.read();
        let entry = attached_dbs
            .index_to_data
            .get(&database_id)
            .expect("Database ID should be valid after resolve_namespace");
        let schema = entry.db.schema.lock().clone();
        schema
    }

    /// Publish a connection-local non-main schema after commit.
    ///
    /// TEMP is not staged in `database_schemas` — writes go directly to
    /// `temp_db.db.schema` via `with_database_schema_mut`, so there is
    /// nothing to publish here. Attached databases still stage mutations
    /// in `database_schemas` so other connections don't see uncommitted
    /// DDL; those get published to the shared `db.schema` on commit.
    pub(crate) fn publish_database_schema(&self, database_id: usize) {
        if database_id == crate::TEMP_DB_ID {
            return;
        }
        let mut schemas = self.database_schemas.write();
        if let Some(local_schema) = schemas.remove(&database_id) {
            let attached_dbs = self.attached_databases.read();
            if let Some(entry) = attached_dbs.index_to_data.get(&database_id) {
                *entry.db.schema.lock() = local_schema;
            }
            self.bump_prepare_context_generation();
        }
    }

    pub(crate) fn attached_databases(&self) -> &RwLock<DatabaseCatalog> {
        &self.attached_databases
    }

    /// The database and the pager of the database attached as `alias`.
    #[cfg(feature = "test_helper")]
    pub fn attached_database(&self, alias: &str) -> Option<(Arc<Database>, Arc<Pager>)> {
        let index = self.qualifiers.database_id(alias)?;
        let catalog = self.attached_databases.read();
        let entry = catalog.index_to_data.get(&index)?;
        Some((entry.db.clone(), entry.pager.clone()))
    }

    /// The address of the schema the connection uses for `database`: "main",
    /// "temp" or the alias of an attached database. It changes when the
    /// schema is copied.
    #[cfg(feature = "test_helper")]
    pub fn schema_address(&self, database: &str) -> usize {
        let database_id = self
            .qualifier(database)
            .expect("the database is attached")
            .database_id();
        match database_id {
            crate::MAIN_DB_ID => Arc::as_ptr(&self.schema.read()) as usize,
            crate::TEMP_DB_ID => Arc::as_ptr(
                &self
                    .temp
                    .database
                    .read()
                    .as_ref()
                    .expect("the temp database is open")
                    .db
                    .schema
                    .lock(),
            ) as usize,
            _ => Arc::as_ptr(&self.database_schemas.read()[&database_id]) as usize,
        }
    }

    /// The qualifiers the connection accepts, as of the schema it has: its
    /// databases and the namespaces of its main database.
    pub(crate) fn current_qualifiers(&self) -> Qualifiers {
        self.maybe_update_schema();
        let schema = self.schema.read().clone();
        self.qualifiers(&schema).into_owned()
    }

    /// The qualifiers the connection accepts as of `schema`, the main
    /// database's schema: its databases and the namespaces of `schema`.
    /// They are the connection's own when `schema` has no namespaces.
    pub(crate) fn qualifiers(&self, schema: &Schema) -> Cow<'_, Qualifiers> {
        if schema.namespaces().next().is_none() {
            return Cow::Borrowed(&self.qualifiers);
        }
        Cow::Owned(self.qualifiers.with_namespaces(schema.namespaces()))
    }

    /// Adds `qualifier`, so that `name.t` names the objects of the
    /// namespace it refers to.
    #[turso_macros::spec(
        captures: self.prepare_context_generation() as old_generation,
        ensures: |_| self.prepare_context_generation() > old_generation,
    )]
    pub(crate) fn add_qualifier(&self, qualifier: Qualifier) {
        self.qualifiers.add(qualifier);
        self.bump_prepare_context_generation();
    }

    /// Removes the qualifier `name` and returns the database it referred to.
    #[turso_macros::spec(
        captures: self.prepare_context_generation() as old_generation,
        ensures: |_| self.prepare_context_generation() > old_generation,
    )]
    pub(crate) fn remove_qualifier(&self, name: &str) -> Option<usize> {
        let database_id = self.qualifiers.remove(name);
        self.bump_prepare_context_generation();
        database_id
    }

    /// Creates namespace `name` in the main database, as DDL of the
    /// connection's transaction, and returns it. The schema keeps the
    /// objects of the namespace under its id, so `name` can be anything
    /// that no namespace is called yet.
    pub fn create_namespace(self: &Arc<Self>, name: &str) -> Result<Qualifier> {
        let statement = crate::ast::Stmt::CreateSchema {
            name: crate::ast::Name::exact(name.to_string()),
        };
        self.prepare_ast_stmt(statement)?.run_ignore_rows()?;
        let namespace = self
            .current_qualifiers()
            .get(name)
            .expect("CREATE SCHEMA added the namespace");
        Ok(namespace)
    }

    /// Drops namespace `name` from the main database, as DDL of the
    /// connection's transaction. Its objects stay stored under its id, so
    /// the caller drops them first.
    pub fn drop_namespace(self: &Arc<Self>, name: &str) -> Result<()> {
        if self
            .current_qualifiers()
            .get(name)
            .is_none_or(|namespace| namespace.is_database())
        {
            return Err(LimboError::InvalidArgument(format!(
                "no such namespace: {name}"
            )));
        }
        let statement = crate::ast::Stmt::DropSchema {
            name: crate::ast::Name::exact(name.to_string()),
        };
        self.prepare_ast_stmt(statement)?.run_ignore_rows()
    }

    /// Prepares a statement that a frontend built as an AST, such as CREATE
    /// SCHEMA, DROP SCHEMA or GRANT. No dialect parses their text, so
    /// preparing the statement again, after another connection changes the
    /// schema, translates the AST itself.
    pub fn prepare_ast_stmt(self: &Arc<Self>, statement: crate::ast::Stmt) -> Result<Statement> {
        self.prepare_ast_stmt_with_origin(statement, StatementOrigin::Root)
    }

    /// Prepares `statement`, a statement of `origin` that its maker built as
    /// an AST. See [`Self::prepare_ast_stmt`].
    pub(crate) fn prepare_ast_stmt_with_origin(
        self: &Arc<Self>,
        statement: crate::ast::Stmt,
        origin: StatementOrigin,
    ) -> Result<Statement> {
        let sql = statement.to_string();
        let cmd = crate::ast::Cmd::Stmt(statement);
        let mut stmt = self.prepare_cmd_with_input_and_origin(cmd.clone(), &sql, origin)?;
        stmt.reprepare_from(cmd);
        Ok(stmt)
    }

    /// The name of the namespace that is the whole of database `database_id`.
    pub fn namespace_name(&self, database_id: usize) -> Option<String> {
        self.qualifiers
            .of_database(database_id)
            .map(|namespace| namespace.name)
    }

    /// The qualifier `name`. `name` is normalized.
    pub fn qualifier(&self, name: &str) -> Option<Qualifier> {
        self.current_qualifiers().get(name)
    }

    /// Sets the namespace names that a name without a namespace is looked
    /// up through, in order, or None for the default: main, then the other
    /// databases by id. Names that do not exist are skipped when a name is
    /// looked up. Prepared statements compile again with the new search
    /// path when they next run.
    #[turso_macros::spec(
        captures: self.prepare_context_generation() as old_generation,
        ensures: |_| self.prepare_context_generation() > old_generation,
    )]
    pub fn set_search_path(&self, search_path: Option<Vec<String>>) {
        *self.search_path.write() = search_path;
        self.bump_prepare_context_generation();
    }

    /// The search path set with [`Connection::set_search_path`].
    pub fn search_path(&self) -> Option<Vec<String>> {
        self.search_path.read().clone()
    }

    /// The namespaces that a name without a namespace is looked up in, in
    /// order. The first one is where CREATE puts an object whose name has
    /// no namespace. As for a statement, a namespace of the main database
    /// that the current role has no USAGE on is left out.
    pub fn search_order(&self) -> Vec<Qualifier> {
        let mut order = self
            .current_qualifiers()
            .search_order(self.search_path.read().as_deref());
        let role = self.current_role();
        let dialect = self.db.dialect();
        self.with_schema(MAIN_DB_ID, |schema| {
            if dialect.role_is_superuser(schema, role) {
                return;
            }
            order.retain(|namespace| {
                role_may_use_namespace(&*dialect, schema, namespace.target, role)
            });
        });
        order
    }

    /// [`Connection::search_order`], and the root namespace of main, which holds the dialect's
    /// catalog, at the catalog's place: where a statement looks up a type, function, operator
    /// or catalog table that is written without a schema.
    pub fn search_order_with_catalog(&self) -> Vec<NamespaceRef> {
        let usable = self.search_order();
        let mut order = self.current_qualifiers().search_order_with_catalog(
            self.search_path.read().as_deref(),
            self.db.dialect().facts().schema.catalog_namespace_name,
        );
        order.retain(|target| {
            *target == NamespaceRef::root_of(MAIN_DB_ID)
                || usable.iter().any(|namespace| namespace.target == *target)
        });
        order.into_vec()
    }

    pub fn session_role(&self) -> RoleId {
        self.session_role
    }

    pub fn current_role(&self) -> RoleId {
        *self.current_role.read()
    }

    /// Whether the current role passes every privilege check. Outside a
    /// transaction, this sees role changes that other connections committed.
    pub fn current_role_is_superuser(&self) -> bool {
        self.maybe_update_schema();
        let role = self.current_role();
        self.with_schema(MAIN_DB_ID, |schema| {
            self.db.dialect().role_is_superuser(schema, role)
        })
    }

    /// Whether CREATE TABLE IF NOT EXISTS of `tbl_name`, a table that is not
    /// temporary, does nothing because a relation already has the name, as
    /// the statement decides it when it is prepared. An error is the error
    /// that the statement gives first, such as a missing privilege. Outside
    /// a transaction, this sees what other connections committed.
    pub fn create_table_if_not_exists_is_noop(
        self: &Arc<Self>,
        tbl_name: &ast::QualifiedName,
    ) -> Result<bool> {
        self.maybe_update_schema();
        translate::create_table_if_not_exists_is_noop(self, tbl_name)
    }

    /// Fails as DROP TABLE or DROP VIEW of relation `name` of `namespace`
    /// fails when the current role may not act as its owner. `object` names
    /// the relation in the refusal. Outside a transaction, this sees role
    /// changes that other connections committed.
    pub fn check_drop_privilege(
        self: &Arc<Self>,
        namespace: NamespaceRef,
        name: &str,
        object: crate::security::permission::Object,
    ) -> Result<()> {
        self.maybe_update_schema();
        translate::check_drop_privilege(self, namespace, name, object)
    }

    /// Fails as TRUNCATE of table `name` of `namespace` fails when the
    /// current role has no TRUNCATE privilege on it. Outside a transaction,
    /// this sees role changes that other connections committed.
    pub fn check_truncate_privilege(
        self: &Arc<Self>,
        namespace: NamespaceRef,
        name: &str,
    ) -> Result<()> {
        self.maybe_update_schema();
        translate::check_truncate_privilege(self, namespace, name)
    }

    /// Whether the current role may read the value of `sequence` of
    /// `namespace`, which needs SELECT or USAGE on it, as in PostgreSQL.
    pub fn may_read_sequence(&self, namespace: NamespaceRef, sequence: &str) -> bool {
        if namespace.database_id != MAIN_DB_ID || self.current_role_is_superuser() {
            return true;
        }
        let role = self.current_role();
        let dialect = self.dialect();
        self.with_schema(MAIN_DB_ID, |schema| {
            [ast::Privilege::Select, ast::Privilege::Usage]
                .into_iter()
                .any(|privilege| {
                    dialect.role_has_relation_privilege(
                        schema,
                        namespace.id,
                        sequence,
                        role,
                        privilege,
                    )
                })
        })
    }

    /// Statements prepared under the previous role are prepared again, because
    /// a statement is compiled for one role: the checks that run when it is
    /// prepared, and the row-level security that limits it, are of that role.
    #[turso_macros::spec(
        captures: self.prepare_context_generation() as old_generation,
        ensures: |_| self.prepare_context_generation() > old_generation,
    )]
    pub fn set_current_role(&self, role: RoleId) {
        *self.current_role.write() = role;
        self.bump_prepare_context_generation();
    }

    /// Access schema for a database using a closure pattern to avoid cloning
    pub fn with_schema<T>(&self, database_id: usize, f: impl FnOnce(&Schema) -> T) -> T {
        match database_id {
            crate::MAIN_DB_ID => {
                let schema = self.schema.read();
                f(&schema)
            }
            _ => {
                let schema = self.cached_non_main_schema(database_id);
                f(&schema)
            }
        }
    }

    /// Clone the shared schema for `database_id`, bypassing the connection-local cache.
    ///
    /// Panics if `database_id` is neither main nor an attached database.
    pub(crate) fn clone_shared_schema(&self, database_id: usize) -> Arc<Schema> {
        if database_id == crate::MAIN_DB_ID {
            self.db.clone_schema()
        } else {
            let attached_databases = self.attached_databases.read();
            let entry = attached_databases
                .index_to_data
                .get(&database_id)
                .expect("shared schema requested for unknown attached database");
            entry.db.clone_schema()
        }
    }

    // Get the canonical path for a database given its Database object
    fn get_canonical_path_for_database(db: &Database) -> String {
        if db.is_in_memory_db() {
            // For in-memory databases, SQLite shows empty string
            String::new()
        } else {
            // For file databases, try to show the full absolute path if that doesn't fail
            match std::fs::canonicalize(&db.path) {
                Ok(abs_path) => abs_path.to_string_lossy().to_string(),
                Err(_) => db.path.to_string(),
            }
        }
    }

    /// List all databases (main + attached) with their sequence numbers, names, and file paths
    /// Returns a vector of tuples: (seq_number, name, file_path)
    pub fn list_all_databases(&self) -> Vec<(usize, String, String)> {
        let mut databases = Vec::new();

        // Add main database (always seq=0, name="main")
        let main_path = Self::get_canonical_path_for_database(&self.db);
        databases.push((MAIN_DB_ID, "main".to_string(), main_path));

        // SQLite only exposes the temp schema in database_list after it has
        // been initialized, and reports an empty path rather than the backing
        // temp filename.
        if self.temp.database.read().is_some() {
            databases.push((crate::TEMP_DB_ID, "temp".to_string(), String::new()));
        }

        // Add attached databases
        let attached_dbs = self.attached_databases.read();
        for namespace in self.qualifiers.attached_databases() {
            let seq_number = namespace.database_id();
            let file_path = if let Some(entry) = attached_dbs.index_to_data.get(&seq_number) {
                Self::get_canonical_path_for_database(&entry.db)
            } else {
                String::new()
            };
            databases.push((seq_number, namespace.name, file_path));
        }

        // Sort by sequence number to ensure consistent ordering
        databases.sort_by_key(|&(seq, _, _)| seq);
        databases
    }

    pub fn get_pager(&self) -> Arc<Pager> {
        self.pager.load().clone()
    }

    pub(crate) fn get_query_only(&self) -> bool {
        self.is_query_only()
    }

    pub fn set_query_only(&self, value: bool) {
        self.set_compiled_flag(CompiledSetting::QueryOnly, value);
    }

    pub fn is_tx_read_only(&self) -> bool {
        self.tx_read_only.get()
    }

    pub fn set_tx_read_only(&self, value: bool) {
        self.set_compiled_flag(CompiledSetting::TxReadOnly, value);
    }

    pub fn set_vdbe_trace(&self, value: bool) {
        self.vdbe_trace.store(value, Ordering::SeqCst);
    }

    pub(crate) fn get_vdbe_trace(&self) -> bool {
        self.vdbe_trace.load(Ordering::SeqCst)
    }

    pub(crate) fn get_dml_require_where(&self) -> bool {
        self.dml_require_where.get()
    }

    pub(crate) fn get_fts_merge_threshold(&self) -> i64 {
        self.fts_merge_threshold.load(Ordering::SeqCst)
    }

    pub(crate) fn set_fts_merge_threshold(&self, value: i64) {
        self.fts_merge_threshold.store(value, Ordering::SeqCst);
    }

    pub fn set_dml_require_where(&self, value: bool) {
        self.set_compiled_flag(CompiledSetting::RequireWhere, value);
    }

    pub(crate) fn get_count_changes(&self) -> bool {
        self.count_changes.get()
    }

    pub fn set_count_changes(&self, value: bool) {
        self.set_compiled_flag(CompiledSetting::CountChanges, value);
    }

    pub fn get_dqs_dml(&self) -> bool {
        self.dqs_dml.get()
    }

    pub fn set_dqs_dml(&self, value: bool) {
        self.set_compiled_flag(CompiledSetting::DqsDml, value);
    }

    pub(crate) fn get_full_column_names(&self) -> bool {
        self.full_column_names.get()
    }

    pub fn set_full_column_names(&self, value: bool) {
        self.set_compiled_flag(CompiledSetting::FullColumnNames, value);
    }

    pub(crate) fn get_short_column_names(&self) -> bool {
        self.short_column_names.get()
    }

    pub fn set_short_column_names(&self, value: bool) {
        self.set_compiled_flag(CompiledSetting::ShortColumnNames, value);
    }

    /// Set a setting that the compiler reads, through the Rust API. A change
    /// increments the prepare generation, so that a statement prepared with
    /// the old value is prepared again before it runs.
    fn set_compiled_flag(&self, setting: CompiledSetting, value: bool) {
        if self.store_setting(setting, value) {
            self.bump_prepare_context_generation();
        }
    }

    /// Set a flag while the PRAGMA that changes it is prepared, and add the
    /// `Expire` instruction to the program of the PRAGMA. As in SQLite,
    /// statements prepared from now on see the new value, but a statement
    /// that is already prepared keeps its program until the PRAGMA runs
    /// `Expire`. Thus a PRAGMA that is prepared and not run does not change
    /// the statements that were prepared before it.
    pub(crate) fn set_pragma_flag(
        &self,
        program: &mut ProgramBuilder,
        setting: CompiledSetting,
        value: bool,
    ) {
        self.store_setting(setting, value);
        program.emit_insn(Insn::Expire);
    }

    /// Store a compiled flag and do the side effects of its new value.
    /// Returns whether the value changed.
    fn store_setting(&self, setting: CompiledSetting, value: bool) -> bool {
        let changed = self.compiled_flag(setting).0.swap(value, Ordering::AcqRel) != value;
        if setting == CompiledSetting::DeferForeignKeys && !value {
            // Like SQLite, turning the pragma off also drops every counted
            // foreign key violation.
            self.clear_deferred_fk_violations();
        }
        changed
    }

    fn compiled_flag(&self, setting: CompiledSetting) -> &CompiledFlag {
        match setting {
            CompiledSetting::ForeignKeys => &self.fk_pragma,
            CompiledSetting::DeferForeignKeys => &self.defer_fk_pragma,
            CompiledSetting::IgnoreCheckConstraints => &self.check_constraints_pragma,
            CompiledSetting::AutomaticIndex => &self.automatic_index_pragma,
            CompiledSetting::QueryOnly => &self.query_only,
            CompiledSetting::TxReadOnly => &self.tx_read_only,
            CompiledSetting::RequireWhere => &self.dml_require_where,
            CompiledSetting::CountChanges => &self.count_changes,
            CompiledSetting::DqsDml => &self.dqs_dml,
            CompiledSetting::FullColumnNames => &self.full_column_names,
            CompiledSetting::ShortColumnNames => &self.short_column_names,
            CompiledSetting::TriggersEnabled => &self.triggers_enabled,
            CompiledSetting::WritesStoredValues => &self.writes_stored_values,
        }
    }

    pub fn get_sync_mode(&self) -> SyncMode {
        self.sync_mode.get()
    }

    pub fn set_sync_mode(&self, mode: SyncMode) {
        self.sync_mode.set(mode);
        self.bump_prepare_context_generation();
    }

    pub(crate) fn get_sync_mode_for_database(&self, database_id: usize) -> Result<SyncMode> {
        match database_id {
            MAIN_DB_ID => Ok(self.get_sync_mode()),
            TEMP_DB_ID => Ok(SyncMode::Off),
            _ => self
                .attached_databases
                .read()
                .index_to_data
                .get(&database_id)
                .map(|entry| entry.sync_mode)
                .ok_or_else(|| {
                    LimboError::InternalError(format!(
                        "database index {database_id} is missing from the attached catalog"
                    ))
                }),
        }
    }

    pub(crate) fn set_sync_mode_for_database(
        &self,
        database_id: usize,
        mode: SyncMode,
    ) -> Result<()> {
        match database_id {
            MAIN_DB_ID => self.sync_mode.set(mode),
            // SQLite fixes temp databases at synchronous=OFF.
            TEMP_DB_ID => return Ok(()),
            _ => {
                let mut attached_databases = self.attached_databases.write();
                let entry = attached_databases
                    .index_to_data
                    .get_mut(&database_id)
                    .ok_or_else(|| {
                        LimboError::InternalError(format!(
                            "database index {database_id} is missing from the attached catalog"
                        ))
                    })?;
                entry.sync_mode = mode;
            }
        }
        self.bump_prepare_context_generation();
        Ok(())
    }

    pub(crate) fn get_temp_store(&self) -> crate::TempStore {
        self.temp_store.get()
    }

    #[turso_macros::spec(
        captures: [self.temp_store.get() as old_value, self.prepare_context_generation() as old_generation],
        ensures: |_| old_value == value || self.prepare_context_generation() > old_generation,
    )]
    pub(crate) fn set_temp_store(&self, value: crate::TempStore) {
        if self.temp_store.get() == value {
            return;
        }
        self.reset_temp_database();
        self.temp_store.set(value);
        self.bump_prepare_context_generation();
    }

    /// The sequence that `name` refers to and its database. `aux.my_seq`
    /// names the sequence of the namespace `aux`. A name without a
    /// namespace is looked up like the resolver does when a statement is
    /// compiled: in temp when there is a temp database, then through the
    /// search order.
    pub(crate) fn find_sequence(
        &self,
        name: &str,
    ) -> Result<(NamespaceRef, Arc<crate::schema::Sequence>)> {
        let not_found = |seq_name: &str| LimboError::UndefinedSequence {
            name: seq_name.to_string(),
        };
        let get = |namespace: NamespaceRef, seq_name: &str| {
            self.with_schema(namespace.database_id, |schema| {
                schema.get_sequence(namespace.id, seq_name).map(Arc::clone)
            })
            .map(|sequence| (namespace, sequence))
        };
        let names = self
            .ident_rules()
            .names_in_text(name)
            .ok_or_else(|| not_found(name))?;
        if let [namespace, seq] = names.as_slice() {
            let namespace = self
                .current_qualifiers()
                .get(&crate::util::normalize_ident(self.ident_rules(), namespace))
                .ok_or_else(|| not_found(name))?;
            return get(namespace.target, seq)
                .ok_or_else(|| not_found(&crate::util::normalize_ident(self.ident_rules(), seq)));
        }
        let [bare_name] = names.as_slice() else {
            return Err(not_found(name));
        };
        let mut namespaces = Vec::new();
        if self.temp.database.read().is_some() {
            namespaces.push(NamespaceRef::root_of(TEMP_DB_ID));
        }
        namespaces.extend(
            self.search_order()
                .into_iter()
                .map(|namespace| namespace.target),
        );
        namespaces
            .into_iter()
            .find_map(|namespace| get(namespace, bare_name))
            .ok_or_else(|| not_found(&crate::util::normalize_ident(self.ident_rules(), bare_name)))
    }

    /// Fails with `permission denied for schema` when `name`, the text of a
    /// sequence name that a statement computed when it ran, gives a
    /// namespace that the current role has no USAGE on. PostgreSQL reads
    /// such a text as a regclass when the statement runs, and that lookup
    /// needs USAGE before it looks for the sequence.
    pub(crate) fn check_usage_of_sequence_name(&self, name: &str) -> Result<()> {
        let rules = self.ident_rules();
        let names = rules.names_in_text(name);
        let Some([qualifier, _]) = names.as_deref() else {
            return Ok(());
        };
        let qualifier = crate::util::normalize_ident(rules, qualifier);
        let Some(namespace) = self.current_qualifiers().get(&qualifier) else {
            return Ok(());
        };
        let role = self.current_role();
        let dialect = self.db.dialect();
        let may_use = self.with_schema(MAIN_DB_ID, |schema| {
            dialect.role_is_superuser(schema, role)
                || role_may_use_namespace(&*dialect, schema, namespace.target, role)
        });
        if may_use {
            return Ok(());
        }
        Err(namespace_usage_denied(&qualifier))
    }

    /// Record that this connection has seen a value from the named sequence (for currval).
    pub(crate) fn set_sequence_currval(&self, database_id: usize, name: &str, value: i64) {
        let normalized = crate::util::normalize_ident(self.ident_rules(), name);
        self.sequence_currvals
            .write()
            .get_or_insert_with(Box::default)
            .insert((database_id, normalized), value);
    }

    /// Get the last value returned by nextval/setval for the named sequence on this connection.
    pub fn get_sequence_currval(&self, database_id: usize, name: &str) -> Option<i64> {
        let normalized = crate::util::normalize_ident(self.ident_rules(), name);
        self.sequence_currvals
            .read()
            .as_deref()?
            .get(&(database_id, normalized))
            .copied()
    }

    /// Drop this connection's currval entry for a sequence. Called on DROP
    /// SEQUENCE (and implicit drops via DROP TABLE on AUTOINCREMENT) so that
    /// a subsequent `CREATE SEQUENCE <same-name>` does not silently inherit
    /// the stale per-session currval from the prior sequence — `currval()`
    /// on the fresh sequence must error with "not yet defined in this
    /// session" until a nextval/setval establishes it.
    pub(crate) fn clear_sequence_currval(&self, database_id: usize, name: &str) {
        let normalized = crate::util::normalize_ident(self.ident_rules(), name);
        if let Some(currvals) = self.sequence_currvals.write().as_deref_mut() {
            currvals.remove(&(database_id, normalized));
        }
    }

    /// Drop this connection's currval entries for every sequence.
    pub fn clear_sequence_currvals(&self) {
        if let Some(currvals) = self.sequence_currvals.write().as_deref_mut() {
            currvals.clear();
        }
    }

    /// Drop this connection's currval entries of every sequence of a
    /// database. Called on DETACH, since the next ATTACH can get the same
    /// database id.
    pub(crate) fn clear_sequence_currvals_of_database(&self, database_id: usize) {
        if let Some(currvals) = self.sequence_currvals.write().as_deref_mut() {
            currvals.retain(|(db, _), _| *db != database_id);
        }
    }

    /// Total times this connection's autonomous sequence inner-tx ran into
    /// a transient conflict (`WriteWriteConflict` / `BusySnapshot` /
    /// `Conflict(_)`) and was retried by `op_sequence_commit_inner_tx`.
    /// A non-CYCLE nextval on a non-contended seq must keep this at zero —
    /// the regression test for "no inline backing-table compaction"
    /// asserts the delta is 0 across the concurrent-nextval scenario.
    pub fn sequence_inner_retries(&self) -> u64 {
        self.sequence_inner_retries
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Reset the inner-tx retry counter. Test-only helper so a setup
    /// phase (priming the backing table, etc.) doesn't pollute the
    /// counter the assertion phase observes.
    #[doc(hidden)]
    pub fn reset_sequence_inner_retries(&self) {
        self.sequence_inner_retries
            .store(0, std::sync::atomic::Ordering::Relaxed);
    }

    /// Bootstrap-time sequence descriptor loader. Used by MVCC bootstrap
    /// after log recovery: walks `__turso_internal_seq_*` tables and registers
    /// a pure descriptor for each into the active schema. No atomic state is
    /// seeded — the runtime watermark is always read from disk by
    /// nextval/setval.
    ///
    /// Non-blocking: driven by the bootstrap state machine via `return_if_io!`,
    /// so the per-backing-table descriptor read yields IO rather than pumping
    /// `io.step()`. Re-entrant — the worklist and in-flight read live in
    /// `state`.
    pub(crate) fn load_sequence_descriptors_via_sql_nonblock(
        self: &Arc<Connection>,
        state: &mut LoadSequenceDescriptorsState,
    ) -> crate::types::IOResultOr<()> {
        use crate::types::IOResult;
        loop {
            match state {
                LoadSequenceDescriptorsState::Start => {
                    // Walk schema.tables in-memory rather than issuing a SELECT
                    // against sqlite_master — avoids the side-effects of running
                    // a fresh statement here, which can leave the connection's
                    // mv_tx in a non-exclusive state and cause the next DDL to
                    // trip the exclusive-tx guard in op_open_write.
                    let pending =
                        self.with_schema(MAIN_DB_ID, |s| s.sequence_backing_table_names());
                    *state = LoadSequenceDescriptorsState::Reading {
                        pending,
                        idx: 0,
                        stmt: None,
                        meta: None,
                        seq: None,
                        watermark_stmt: None,
                        watermark_row: None,
                    };
                }
                LoadSequenceDescriptorsState::Reading {
                    pending,
                    idx,
                    stmt,
                    meta,
                    seq,
                    watermark_stmt,
                    watermark_row,
                } => loop {
                    let entry = {
                        if *idx >= pending.len() {
                            return Ok(IOResult::Done(()));
                        }
                        pending[*idx].clone()
                    };
                    let (backing_table_name, seq_name) = entry;
                    let normalized = crate::util::normalize_ident(self.ident_rules(), &seq_name);
                    let (namespace, sequence_name) = crate::namespace::demangle_name(
                        self.dialect().facts().schema.supports_namespaces,
                        &normalized,
                    );
                    let already_present =
                        self.with_schema(MAIN_DB_ID, |s| s.has_sequence(namespace, sequence_name));
                    if already_present {
                        *idx += 1;
                        *stmt = None;
                        *meta = None;
                        *seq = None;
                        *watermark_stmt = None;
                        *watermark_row = None;
                        continue;
                    }
                    if seq.is_none() {
                        crate::return_if_io!(self.read_seq_descriptor_row_nonblock(
                            &backing_table_name,
                            &seq_name,
                            stmt,
                            meta,
                        ));
                        *seq = Some(Self::sequence_from_descriptor_meta(
                            sequence_name,
                            &backing_table_name,
                            *meta,
                        )?);
                        *stmt = None;
                        *meta = None;
                    }
                    let sequence = seq.as_ref().expect("sequence set above");
                    crate::return_if_io!(self.read_sequence_watermark_row_nonblock(
                        &backing_table_name,
                        sequence,
                        watermark_stmt,
                        watermark_row,
                    ));
                    let watermark = Self::sequence_watermark_from_row(
                        &backing_table_name,
                        sequence,
                        *watermark_row,
                    )?;
                    if let Some(mv_store) = self.db.get_mv_store().as_ref() {
                        mv_store.set_sequence_watermark(self.ident_rules(), &normalized, watermark);
                    }
                    let sequence = seq.take().expect("sequence set above");
                    self.with_database_schema_mut(MAIN_DB_ID, |schema| {
                        schema.insert_sequence_under_mangled_name(&normalized, Arc::new(sequence));
                    })?;
                    *idx += 1;
                    *stmt = None;
                    *meta = None;
                    *watermark_stmt = None;
                    *watermark_row = None;
                },
            }
        }
    }

    /// Drive one backing-table descriptor read to completion (re-entrant).
    /// Lazily prepares the `SELECT` into `*stmt`, then runs it non-blocking,
    /// stashing the captured row in `*meta`. The backing table is internal
    /// (`__turso_internal_seq_*`); a prepare/read failure is on-disk
    /// corruption, not "the sequence doesn't exist", so it surfaces
    /// `LimboError::Corrupt` — silently dropping the sequence would manifest
    /// as a misleading "sequence does not exist" error on the next nextval
    /// that masks the real problem.
    fn read_seq_descriptor_row_nonblock(
        self: &Arc<Connection>,
        backing_table_name: &str,
        seq_name: &str,
        stmt: &mut Option<Box<Statement>>,
        meta: &mut Option<(i64, i64, i64, i64, bool)>,
    ) -> crate::types::IOResultOr<()> {
        use crate::types::IOResult;
        if stmt.is_none() {
            let sql = Self::sequence_descriptor_query(backing_table_name);
            let prepared = self.prepare_internal(sql).map_err(|err| {
                Self::sequence_backing_table_corrupt(
                    backing_table_name,
                    seq_name,
                    "cannot prepare descriptor SELECT",
                    &err,
                )
            })?;
            *stmt = Some(Box::new(prepared));
            // Fresh statement → clear any descriptor captured for a prior backing
            // table, so an empty backing table is detected as missing-row
            // corruption rather than silently reusing the previous descriptor.
            *meta = None;
        }
        let s = stmt.as_mut().expect("stmt set above");
        match s.run_with_row_callback_nonblock(|row| {
            *meta = Some(Self::sequence_descriptor_from_row(row)?);
            Ok(())
        }) {
            Ok(IOResult::IO(io)) => Ok(IOResult::IO(io)),
            Ok(IOResult::Done(())) => Ok(IOResult::Done(())),
            Err(err) => Err(Self::sequence_backing_table_corrupt(
                backing_table_name,
                seq_name,
                "descriptor row read failed",
                &err,
            )
            .into()),
        }
    }

    /// Build a `Sequence` from a descriptor row captured by
    /// [`Self::read_seq_descriptor_row_nonblock`]. An absent/invalid descriptor
    /// is on-disk corruption (see that method's doc).
    pub(crate) fn sequence_from_descriptor_meta(
        seq_name: &str,
        backing_table_name: &str,
        meta: Option<(i64, i64, i64, i64, bool)>,
    ) -> Result<crate::schema::Sequence> {
        let (start, inc, min, max, cycle) = meta.ok_or_else(|| {
            LimboError::Corrupt(format!(
                "internal sequence backing table \"{backing_table_name}\" for sequence \
                 \"{seq_name}\" is empty; the descriptor metadata row must always be present"
            ))
        })?;
        crate::schema::Sequence::new(
            seq_name.to_string(),
            Some(start),
            Some(inc),
            Some(min),
            Some(max),
            cycle,
        )
        .map_err(|err| {
            LimboError::Corrupt(format!(
                "internal sequence backing table \"{backing_table_name}\" for sequence \
                 \"{seq_name}\" descriptor is invalid: {err}"
            ))
        })
    }

    /// Drive one backing-table watermark read to completion (re-entrant).
    ///
    /// The returned row is converted by [`Self::sequence_watermark_from_row`]
    /// into the exclusive upper bound used by `sequence_watermark_experimental()`.
    fn read_sequence_watermark_row_nonblock(
        self: &Arc<Connection>,
        backing_table_name: &str,
        seq: &crate::schema::Sequence,
        stmt: &mut Option<Box<Statement>>,
        row: &mut Option<(i64, bool)>,
    ) -> crate::types::IOResultOr<()> {
        use crate::types::IOResult;
        if stmt.is_none() {
            let sql = Self::sequence_watermark_query(backing_table_name, seq);
            let prepared = self.prepare_internal(sql).map_err(|err| {
                Self::sequence_backing_table_corrupt(
                    backing_table_name,
                    &seq.name,
                    "cannot prepare watermark SELECT",
                    &err,
                )
            })?;
            *stmt = Some(Box::new(prepared));
            *row = None;
        }
        let s = stmt.as_mut().expect("stmt set above");
        match s.run_with_row_callback_nonblock(|r| {
            *row = Some(Self::sequence_watermark_row(r)?);
            Ok(())
        }) {
            Ok(IOResult::IO(io)) => Ok(IOResult::IO(io)),
            Ok(IOResult::Done(())) => Ok(IOResult::Done(())),
            Err(err) => Err(Self::sequence_backing_table_corrupt(
                backing_table_name,
                &seq.name,
                "watermark row read failed",
                &err,
            )
            .into()),
        }
    }

    pub(crate) fn sequence_watermark_from_row(
        backing_table_name: &str,
        seq: &crate::schema::Sequence,
        row: Option<(i64, bool)>,
    ) -> Result<i64> {
        let (value, is_called) = row.ok_or_else(|| {
            LimboError::Corrupt(format!(
                "internal sequence backing table \"{backing_table_name}\" for sequence \
                 \"{}\" is empty; cannot derive sequence watermark",
                seq.name
            ))
        })?;
        Ok(crate::mvcc::database::first_unsafe_sequence_watermark(
            seq, value, is_called,
        ))
    }

    /// The statement that reads the row `(start, inc, min, max, cycle)` of a
    /// sequence backing table.
    pub(crate) fn sequence_descriptor_query(backing_table_name: &str) -> String {
        let escaped = backing_table_name.replace('"', "\"\"");
        format!("SELECT start, inc, min, max, cycle FROM \"{escaped}\" LIMIT 1")
    }

    /// The row of [`Self::sequence_descriptor_query`].
    pub(crate) fn sequence_descriptor_from_row(row: &Row) -> Result<(i64, i64, i64, i64, bool)> {
        Ok((
            row.get::<i64>(0)?,
            row.get::<i64>(1)?,
            row.get::<i64>(2)?,
            row.get::<i64>(3)?,
            row.get::<i64>(4)? != 0,
        ))
    }

    /// The statement that reads the row `(value, is_called)` that the
    /// watermark of `seq` is derived from.
    pub(crate) fn sequence_watermark_query(
        backing_table_name: &str,
        seq: &crate::schema::Sequence,
    ) -> String {
        let escaped = backing_table_name.replace('"', "\"\"");
        let direction = if seq.increment_by >= 0 { "DESC" } else { "ASC" };
        format!("SELECT value, is_called FROM \"{escaped}\" ORDER BY value {direction} LIMIT 1")
    }

    /// The row of [`Self::sequence_watermark_query`].
    pub(crate) fn sequence_watermark_row(row: &Row) -> Result<(i64, bool)> {
        Ok((row.get::<i64>(0)?, row.get::<i64>(1)? != 0))
    }

    /// The error for a statement on a sequence backing table that failed
    /// with `err`. The backing table is the engine's own, so the failure
    /// means the file is corrupt, except when no memory was available: then
    /// the error stays `OutOfMemory`, and the statement can run again later.
    pub(crate) fn sequence_backing_table_corrupt(
        backing_table_name: &str,
        seq_name: &str,
        problem: &str,
        err: &LimboError,
    ) -> LimboError {
        if matches!(err, LimboError::OutOfMemory) {
            return LimboError::OutOfMemory;
        }
        LimboError::Corrupt(format!(
            "internal sequence backing table \"{backing_table_name}\" for sequence \
             \"{seq_name}\": {problem}: {err}"
        ))
    }

    /// Sync AUTOINCREMENT backing-table watermarks from `sqlite_sequence`.
    ///
    /// Covers the WAL→MVCC mode-switch compatibility path: a WAL-mode
    /// database with AUTOINCREMENT tables tracks the high-water mark in
    /// `sqlite_sequence` (legacy SQLite contract) and never writes to
    /// the backing table created by CREATE TABLE bytecode. The MVCC
    /// AUTOINCREMENT path reads the backing table to compute the next
    /// rowid, so without a sync step the next INSERT would regress to
    /// start_value and collide with the existing rowid.
    ///
    /// For each `name` in `sqlite_sequence`, locate the backing table
    /// `__turso_internal_seq___turso_internal_autoincrement_<name>` and,
    /// unless its next value is already past the sqlite_sequence value,
    /// INSERT OR REPLACE a watermark row to advance it, then commit the
    /// MVCC transaction the sync ran in. This is the same
    /// pattern the translator emits for `emit_disk_advance_past`,
    /// expressed as statement-level SQL so it can run at bootstrap.
    ///
    /// Tables whose backing table is missing are skipped — that
    /// indicates the table was never an AUTOINCREMENT under Turso's
    /// CREATE TABLE bytecode (i.e. it predates this engine touching
    /// the DB), and synthesising a backing table here would forge data
    /// the user did not author. Importing a foreign SQLite database is
    /// out of scope for this helper.
    ///
    /// Non-blocking: driven by the bootstrap state machine via `return_if_io!`.
    /// Each step is on the correctness path documented above — a silent failure
    /// leaves MVCC AUTOINCREMENT able to re-emit a rowid already in use after a
    /// WAL→MVCC mode switch, so errors propagate to fail the open rather than
    /// continue into a state where the next INSERT NULL collides on disk.
    /// A row whose `name` is not text names no table and is logged and skipped
    /// (WAL mode can never look it up); the table that row once described is
    /// left without an imported watermark. Unlike WAL mode, which falls back
    /// to the table's largest rowid when a sequence row is absent, this sync
    /// has no such floor — closing that gap is a separate fix.
    pub(crate) fn sync_autoincrement_backing_tables_from_sqlite_sequence_nonblock(
        self: &Arc<Connection>,
        state: &mut SyncAutoincrementState,
    ) -> crate::types::IOResultOr<()> {
        use crate::schema::{autoincrement_sequence_name, SQLITE_SEQUENCE_TABLE_NAME};
        use crate::translate::sequence::sequence_backing_table_name;
        use crate::types::IOResult;
        use crate::vdbe::execute::extract_int_value;

        loop {
            match state {
                SyncAutoincrementState::Start => {
                    let has_seq_table = self.with_schema(MAIN_DB_ID, |s| {
                        s.get_btree_table(NamespaceId::ROOT, SQLITE_SEQUENCE_TABLE_NAME)
                            .is_some()
                    });
                    if !has_seq_table {
                        return Ok(IOResult::Done(()));
                    }
                    let stmt = self.prepare_internal(format!(
                        "SELECT name, seq FROM {SQLITE_SEQUENCE_TABLE_NAME}"
                    ))?;
                    *state = SyncAutoincrementState::ReadSeqRows {
                        stmt: Box::new(stmt),
                        rows: Vec::new(),
                    };
                }
                SyncAutoincrementState::ReadSeqRows { stmt, rows } => {
                    crate::return_if_io!(stmt.run_with_row_callback_nonblock(|row| {
                        // A row only matters for the table it names, so a
                        // name that is not text names no table and the row is
                        // skipped — WAL mode can never look it up either.
                        // The seq value is coerced to an integer with the same
                        // conversion the INSERT path uses.
                        let Ok(name) = row.get::<&str>(0) else {
                            tracing::warn!(
                                "skipping sqlite_sequence row with non-text name during autoincrement sync"
                            );
                            return Ok(());
                        };
                        let seq = extract_int_value(row.get_value(1));
                        rows.push((name.to_string(), seq));
                        Ok(())
                    }));
                    let rows = std::mem::take(rows);
                    *state = SyncAutoincrementState::Process {
                        rows,
                        idx: 0,
                        sub: SyncRowStep::Start,
                    };
                }
                SyncAutoincrementState::Process { rows, idx, sub } => {
                    if *idx >= rows.len() {
                        // The statements above are internal helpers. Helpers never
                        // commit: they expect a parent statement to do it. At
                        // bootstrap there is no parent statement, so commit here.
                        // Without this, the watermark writes are thrown away and
                        // the next insert reuses id 1, replacing an existing row.
                        let mv_store = self
                            .db
                            .get_mv_store()
                            .clone()
                            .expect("the watermark sync runs only in MVCC mode");
                        let tx_id = self
                            .get_mv_tx_id()
                            .expect("the watermark sync statements run in an MVCC transaction");
                        let state_machine = mv_store.commit_tx(tx_id, self, MAIN_DB_ID)?;
                        *state = SyncAutoincrementState::Commit {
                            mv_store,
                            state_machine,
                        };
                        continue;
                    }
                    match sub {
                        SyncRowStep::Start => {
                            // The row has the table name as CREATE TABLE
                            // wrote it, or the normalized name when an older
                            // Turso version wrote the row. The sequence has
                            // the normalized name. A row with another
                            // spelling names no table, as in SQLite.
                            let row_name = &rows[*idx].0;
                            let normalized_name =
                                crate::util::normalize_ident(self.ident_rules(), row_name);
                            let names_table = *row_name == normalized_name
                                || self.with_schema(MAIN_DB_ID, |s| {
                                    s.written_table_row_name(&normalized_name).as_ref()
                                        == Some(row_name)
                                });
                            if !names_table {
                                *idx += 1;
                                continue;
                            }
                            let sequence_name = autoincrement_sequence_name(&normalized_name);
                            let backing_table_name = sequence_backing_table_name(&sequence_name);
                            let has_backing = self.with_schema(MAIN_DB_ID, |s| {
                                s.get_btree_table(NamespaceId::ROOT, &backing_table_name)
                                    .is_some()
                            });
                            if !has_backing {
                                *idx += 1;
                                continue;
                            }
                            let seq = self
                                .with_schema(MAIN_DB_ID, |s| s.get_sequence(NamespaceId::ROOT, &sequence_name).cloned())
                                .ok_or_else(|| {
                                    LimboError::InternalError(format!(
                                        "sequence \"{sequence_name}\" is not loaded although its backing table exists"
                                    ))
                                })?;
                            *sub = SyncRowStep::ReadSequenceRow {
                                backing_table_name,
                                seq,
                                stmt: None,
                                sequence_row: None,
                            };
                        }
                        SyncRowStep::ReadSequenceRow {
                            backing_table_name,
                            seq,
                            stmt,
                            sequence_row,
                        } => {
                            crate::return_if_io!(self.read_sequence_watermark_row_nonblock(
                                backing_table_name,
                                seq,
                                stmt,
                                sequence_row,
                            ));
                            // sqlite_sequence holds the largest id the table ever used.
                            let last_used_id = rows[*idx].1;
                            // A sequence row (value, is_called) hands out `value` next
                            // when is_called is false, and `value + 1` when it is true.
                            // The sequence is up to date when its next id is above
                            // last_used_id. Skipping it then matters: every open runs
                            // this sync, and a write on each open would grow the MVCC
                            // log and fail on a read-only open.
                            // A new table's row is (1, false), whose next id is 1. With
                            // last_used_id = 1, that row must still be advanced.
                            let next_id_is_above_last_used =
                                sequence_row.is_some_and(|(value, is_called)| {
                                    value > last_used_id || (value == last_used_id && is_called)
                                });
                            if next_id_is_above_last_used {
                                *idx += 1;
                                *sub = SyncRowStep::Start;
                                continue;
                            }
                            // Write (last_used_id, is_called = 1), so the next id is
                            // last_used_id + 1. The other columns are the standard
                            // AUTOINCREMENT ones (start=1, inc=1, min=1,
                            // max=i64::MAX, cycle=0) that CREATE TABLE writes.
                            let escaped = backing_table_name.replace('"', "\"\"");
                            let insert_sql = format!(
                                "INSERT OR REPLACE INTO \"{escaped}\"\
                                 (value, is_called, start, inc, min, max, cycle) \
                                 VALUES ({last_used_id}, 1, 1, 1, 1, {}, 0)",
                                i64::MAX
                            );
                            let stmt = self.prepare_internal(insert_sql)?;
                            *sub = SyncRowStep::Upsert {
                                stmt: Box::new(stmt),
                            };
                        }
                        SyncRowStep::Upsert { stmt } => {
                            crate::return_if_io!(stmt.run_with_row_callback_nonblock(|_| Ok(())));
                            if let Some(mv_store) = self.db.get_mv_store().as_ref() {
                                let last_used_id = rows[*idx].1;
                                let first_unsafe =
                                    last_used_id.checked_add(1).unwrap_or(last_used_id);
                                mv_store.set_sequence_watermark(
                                    self.ident_rules(),
                                    &autoincrement_sequence_name(&rows[*idx].0),
                                    first_unsafe,
                                );
                            }
                            *idx += 1;
                            *sub = SyncRowStep::Start;
                        }
                    }
                }
                SyncAutoincrementState::Commit {
                    mv_store,
                    state_machine,
                } => {
                    crate::return_if_io!(state_machine.step(mv_store));
                    assert!(state_machine.is_finalized());
                    self.end_committed_main_mvcc_tx(&self.pager.load());
                    return Ok(IOResult::Done(()));
                }
            }
        }
    }

    #[doc(hidden)]
    pub fn db_file_path(&self) -> &str {
        &self.db.path
    }

    /// Create a `TempDir` honoring `TURSO_TMPDIR` and `SQLITE_TMPDIR`,
    /// falling back to the OS default (`env::temp_dir()`).
    ///
    /// `&self` is reserved for a future per-connection
    /// `temp_store_directory` setting (e.g. `PRAGMA temp_store_directory`)
    /// so call sites don't need to change when that lands.
    #[cfg(not(target_family = "wasm"))]
    pub(crate) fn create_tempdir(&self) -> Result<TempDir> {
        let res = if let Some(d) = std::env::var_os("TURSO_TMPDIR") {
            tempfile::tempdir_in(d)
        } else if let Some(d) = std::env::var_os("SQLITE_TMPDIR") {
            tempfile::tempdir_in(d)
        } else {
            tempfile::tempdir()
        };
        res.map_err(|e| io_error(e, "tempdir"))
    }

    pub(crate) fn get_data_sync_retry(&self) -> bool {
        self.data_sync_retry
            .load(crate::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn set_data_sync_retry(&self, value: bool) {
        self.data_sync_retry
            .store(value, crate::sync::atomic::Ordering::SeqCst);
        self.bump_prepare_context_generation();
    }

    /// Get the sync type setting.
    pub fn get_sync_type(&self) -> crate::io::FileSyncType {
        self.pager.load().get_sync_type()
    }

    /// Set the sync type (for PRAGMA fullfsync).
    pub fn set_sync_type(&self, value: crate::io::FileSyncType) {
        self.pager.load().set_sync_type(value);
    }

    /// Creates a HashSet of modules that have been loaded
    pub fn get_syms_vtab_mods(&self) -> HashSet<String> {
        self.syms.read().vtab_modules.keys().cloned().collect()
    }

    /// Names of the collations registered on this connection, sorted.
    pub(crate) fn get_syms_collation_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .syms
            .read()
            .collations
            .values()
            .map(|c| c.name.clone())
            .collect();
        names.sort();
        names
    }

    /// Returns external (extension) functions: (name, is_aggregate, argc, deterministic)
    pub fn get_syms_functions(&self) -> Vec<(String, bool, i32, bool)> {
        self.syms
            .read()
            .functions
            .values()
            .flat_map(|f| {
                let is_agg = f.func.is_aggregate();
                f.func.arg_counts().into_iter().map(move |argc| {
                    (
                        f.name.clone(),
                        is_agg,
                        argc,
                        function::Deterministic::is_deterministic(f.as_ref()),
                    )
                })
            })
            .collect()
    }

    pub fn register_external_collation(
        &self,
        name: String,
        context: usize,
        callback: crate::ContextCollationFunction,
        context_destructor: Option<crate::ContextDestructor>,
    ) {
        let normalized_name = crate::util::fold_ascii_case(&name).into_owned();
        Arc::make_mut(&mut self.syms.write().collations).insert(
            normalized_name.clone(),
            function::ExternalCollation::new(
                normalized_name,
                context,
                callback,
                context_destructor,
            ),
        );
        self.bump_prepare_context_generation();
    }

    pub fn unregister_external_collation(&self, name: &str) {
        if Arc::make_mut(&mut self.syms.write().collations)
            .remove(crate::util::fold_ascii_case(name).as_ref())
            .is_some()
        {
            self.bump_prepare_context_generation();
        }
    }

    /// The custom collations registered on this connection. A program keeps
    /// them so that their callbacks live as long as it does.
    pub(crate) fn custom_collations(&self) -> Vec<Arc<function::ExternalCollation>> {
        self.syms.read().collations.values().cloned().collect()
    }

    pub(crate) fn database_ptr(&self) -> usize {
        Arc::as_ptr(&self.db) as usize
    }

    /// Always returns an error. Give the key in [ConnectOpts] and the cipher
    /// in the open options, or use `PRAGMA cipher` and `PRAGMA hexkey` on a
    /// new, empty database.
    pub fn set_encryption_key(&self, _key: EncryptionKey) -> Result<()> {
        Err(LimboError::InvalidArgument(
            "encryption must be configured when opening the database".into(),
        ))
    }

    /// Always returns an error. See [Connection::set_encryption_key].
    pub fn set_encryption_cipher(&self, _cipher_mode: CipherMode) -> Result<()> {
        Err(LimboError::InvalidArgument(
            "encryption must be configured when opening the database".into(),
        ))
    }

    /// Returns true while the connection has no key for its encrypted
    /// database. A connection without a key to an encrypted database starts
    /// locked. It refuses every statement except `PRAGMA cipher` and
    /// `PRAGMA hexkey` with "file is not a database", and so do the methods
    /// that read or write the database. Its pager refuses all I/O.
    pub fn is_locked(&self) -> bool {
        self.locked.load(Ordering::Acquire)
    }

    /// Refuses an operation that reads or writes the database while the
    /// connection is locked. See [Connection::is_locked].
    pub(crate) fn check_unlocked(&self) -> Result<()> {
        if self.is_locked() {
            return Err(LimboError::NotADB);
        }
        Ok(())
    }

    /// Makes the connection refuse `PRAGMA cipher = ...` and
    /// `PRAGMA hexkey = ...`. A server that runs the SQL of its clients on a
    /// shared connection calls it, so that a client cannot encrypt the
    /// database with a key that the server does not have.
    pub fn disable_encryption_pragmas(&self) {
        self.encryption_pragmas_disabled
            .store(true, Ordering::Release);
    }

    /// Checks an assignment to `PRAGMA cipher` or `PRAGMA hexkey` when it is
    /// prepared, so that a refused assignment fails before it runs.
    /// [Connection::set_encryption_pragma] checks again when it runs.
    pub(crate) fn check_encryption_pragma(&self, database_id: usize) -> Result<()> {
        if database_id != MAIN_DB_ID {
            return Err(encryption_pragma_refused(
                "an attached database takes its key from the ATTACH URI",
            ));
        }
        if self.db.encryption_cipher() != CipherMode::None {
            return self.check_encryption_pragmas_enabled();
        }
        self.check_new_database_encryption(false)
    }

    /// Runs `PRAGMA cipher = ...` or `PRAGMA hexkey = ...` on the main
    /// database.
    ///
    /// On a plaintext database, the values can make a new, empty database
    /// encrypted (see [Connection::set_encryption_pragma]). On an encrypted
    /// database, `PRAGMA cipher` must name its cipher, and `PRAGMA hexkey`
    /// unlocks a locked connection (see [Connection::unlock_nonblock]). On a
    /// connection that has its key, the same key changes nothing, and
    /// another key is an error. `st` keeps an unlock across its I/O.
    ///
    /// Returns true when the PRAGMA unlocked the connection. The statement
    /// then loads the ANALYZE stats after it is done.
    pub(crate) fn run_encryption_pragma(
        self: &Arc<Self>,
        setting: &EncryptionSetting,
        st: &mut Option<Box<UnlockConnectionState>>,
    ) -> crate::types::IOResultOr<bool> {
        if self.db.encryption_cipher() == CipherMode::None {
            self.set_encryption_pragma(setting.clone())?;
            return Ok(IOResult::Done(false));
        }
        if st.is_none() {
            self.check_encryption_pragmas_enabled()?;
            self.check_encryption_setting(setting)?;
        }
        // A cipher, and the key of a connection that has its key, need only
        // the checks.
        let EncryptionSetting::Key(key) = setting else {
            return Ok(IOResult::Done(false));
        };
        if !self.is_locked() {
            return Ok(IOResult::Done(false));
        }
        // The unlock gives the connection another pager.
        if st.is_none() && self.n_active_root_statements.load(Ordering::SeqCst) > 1 {
            return Err(LimboError::InvalidArgument(
                "PRAGMA hexkey cannot unlock the connection while another statement runs".into(),
            )
            .into());
        }
        let st = st.get_or_insert_with(Default::default);
        crate::return_if_io!(self.unlock_nonblock(key, st));
        Ok(IOResult::Done(true))
    }

    /// Checks the value of `PRAGMA cipher = ...` or `PRAGMA hexkey = ...` on
    /// an encrypted database. The statement checks it when it is prepared, so
    /// that a value that it would refuse fails before it runs, and again when
    /// it runs. Only a key for a locked connection needs I/O to be checked:
    /// the unlock checks it.
    pub(crate) fn check_encryption_setting(&self, setting: &EncryptionSetting) -> Result<()> {
        let cipher = self.db.encryption_cipher();
        if cipher == CipherMode::None {
            return Ok(());
        }
        match setting {
            EncryptionSetting::Cipher(other) => self.check_database_cipher(*other),
            EncryptionSetting::Key(key) if self.is_locked() => cipher.check_key_size(key),
            EncryptionSetting::Key(key) => self.check_connection_key(key),
        }
    }

    /// Checks that `cipher` is the cipher of the encrypted database. A locked
    /// connection takes the cipher from the header, so `PRAGMA cipher` is not
    /// needed there, but a cipher that it names must match.
    fn check_database_cipher(&self, cipher: CipherMode) -> Result<()> {
        if cipher == self.db.encryption_cipher() {
            return Ok(());
        }
        if self.is_locked() {
            return Err(LimboError::InvalidArgument(
                "encryption cipher does not match the database".into(),
            ));
        }
        Err(encryption_pragma_refused(
            "the database is already encrypted with another cipher",
        ))
    }

    /// Checks that `key` is the key of a connection that has its key. The
    /// key of a connection does not change.
    fn check_connection_key(&self, key: &EncryptionKey) -> Result<()> {
        match self.encryption_key.get() {
            Some(current) if current.as_slice() == key.as_slice() => Ok(()),
            _ => Err(encryption_pragma_refused(
                "the database is already encrypted with another key",
            )),
        }
    }

    /// Unlocks a locked connection with `key`: unlocks the database when it
    /// is still locked, checks the key, and gives the connection a pager with
    /// the key and the schema of the database. A wrong key returns the error
    /// of a keyed open with that key, and the connection stays locked. While
    /// another caller unlocks the database, it returns `LimboError::Busy`, so
    /// that the statement does not wait for a statement that the host keeps
    /// and does not step.
    fn unlock_nonblock(
        self: &Arc<Self>,
        key: &EncryptionKey,
        st: &mut UnlockConnectionState,
    ) -> crate::types::IOResultOr<()> {
        loop {
            match &mut st.step {
                UnlockConnectionStep::Database => {
                    // The next step checks the key of a database that is open.
                    if self.db.is_locked() {
                        crate::return_if_io!(self.db.unlock_nonblock(
                            &mut st.database,
                            key,
                            crate::database::OtherUnlock::Busy
                        ));
                    }
                    st.step = UnlockConnectionStep::Pager(crate::database::InitState::default());
                }
                UnlockConnectionStep::Pager(init) => {
                    // A key that unlocked the database left a sample, so this
                    // checks the key without I/O, and then reads page 1.
                    let pager = crate::return_if_io!(self.db._init_nonblock(init, Some(key), None));
                    st.step = UnlockConnectionStep::CacheSize(pager);
                }
                UnlockConnectionStep::CacheSize(pager) => {
                    // As in `Database::_connect`, a failed read keeps the default.
                    let cache_size =
                        match pager.with_header(|header| header.default_page_cache_size) {
                            Ok(IOResult::IO(io)) => return Ok(IOResult::IO(io)),
                            Ok(IOResult::Done(cache_size)) => cache_size.get(),
                            Err(_) => crate::storage::sqlite3_ondisk::CacheSize::default().get(),
                        };
                    let UnlockConnectionStep::CacheSize(pager) = std::mem::take(&mut st.step)
                    else {
                        unreachable!("step is CacheSize");
                    };
                    self.install_key(pager, key.clone(), cache_size);
                    // The ANALYZE stats are loaded after the statement is
                    // done (see `ProgramState::unlocked_connection`).
                    return Ok(IOResult::Done(()));
                }
            }
        }
    }

    /// Gives a locked connection its key, a pager with the key, and the
    /// schema of the database, and unlocks it.
    fn install_key(&self, pager: Arc<Pager>, key: EncryptionKey, cache_size: i32) {
        turso_assert!(
            pager.is_authenticated(),
            "an unlocked connection has a pager with its key"
        );
        let stored = self.encryption_key.set(Box::new(key));
        turso_assert!(stored.is_ok(), "a locked connection has no key");
        self.pager.store(pager);
        self.cache_size.store(cache_size, Ordering::SeqCst);
        *self.schema.write() = self.db.clone_schema();
        // Statements prepared while the connection was locked must be
        // prepared again, for the pager with the key.
        self.bump_prepare_context_generation();
        // A connection with its key counts (see `Database::n_connections`).
        self.db.n_connections.fetch_add(1, Ordering::SeqCst);
        self.locked.store(false, Ordering::Release);
    }

    /// Runs `PRAGMA cipher = ...` or `PRAGMA hexkey = ...` on the main
    /// database. The value waits until the other value is known. Then the
    /// new, empty database becomes encrypted and the connection gets the key.
    ///
    /// While only one value is known, the connection refuses other statements
    /// (see [Connection::check_encryption_setup_complete]), so it cannot write
    /// a plaintext database that the user wanted encrypted. A refused value
    /// changes nothing: a value that was accepted before stays.
    pub(crate) fn set_encryption_pragma(&self, setting: EncryptionSetting) -> Result<()> {
        self.check_new_database_encryption(true)?;
        if let EncryptionSetting::Cipher(cipher) = setting {
            // Check the page size now, not when the key comes: the setup
            // must not wait for a key that cannot finish it.
            self.pager.load().check_cipher_fits_page_size(cipher)?;
        }
        let mut pending = self.pending_encryption.lock();
        match (pending.as_ref(), &setting) {
            (Some(EncryptionSetting::Cipher(cipher)), EncryptionSetting::Key(key))
            | (Some(EncryptionSetting::Key(key)), EncryptionSetting::Cipher(cipher)) => {
                let (cipher, key) = (*cipher, key.clone());
                self.pager.load().encrypt_new_database(cipher, &key)?;
                // The database was plaintext, and a connection to a plaintext
                // database has no key.
                let stored = self.encryption_key.set(Box::new(key));
                turso_assert!(
                    stored.is_ok(),
                    "connection to a plaintext database had a key"
                );
                *pending = None;
            }
            // The first value, or a value that replaces the waiting one.
            _ => *pending = Some(setting),
        }
        self.encryption_setup_pending
            .store(pending.is_some(), Ordering::Release);
        // Statements prepared before this one must be prepared again, because
        // they were prepared for the plaintext page layout and before the check
        // for an incomplete setup.
        self.bump_prepare_context_generation();
        Ok(())
    }

    /// Checks that the main database can become encrypted through this
    /// connection. `running` is true when the PRAGMA runs. Only then are the
    /// active statements checked: the running PRAGMA is one of them, and a
    /// PRAGMA that is prepared again when it starts to run is one as well.
    fn check_new_database_encryption(&self, running: bool) -> Result<()> {
        self.check_encryption_pragmas_enabled()?;
        let pager = self.pager.load();
        if !pager.is_encryption_enabled() {
            return Err(LimboError::InvalidArgument(
                "encryption is an opt in feature".into(),
            ));
        }
        if pager.encryption_cipher() != CipherMode::None {
            return Err(encryption_pragma_refused(
                "the database is already encrypted",
            ));
        }
        if self.mvcc_enabled() {
            return Err(encryption_pragma_refused("MVCC is enabled"));
        }
        // Other processes can use the same new database file.
        if self.db.opts.enable_multiprocess_wal {
            return Err(encryption_pragma_refused("multiprocess WAL is enabled"));
        }
        // The PRAGMAs write nothing, but they decide how each later write of
        // each connection is encrypted.
        if self.db.is_readonly() {
            return Err(encryption_pragma_refused("the database is read-only"));
        }
        if self.is_query_only() {
            return Err(encryption_pragma_refused("PRAGMA query_only is on"));
        }
        if !self.get_auto_commit() || self.get_tx_state() != TransactionState::None {
            return Err(encryption_pragma_refused("a transaction is open"));
        }
        if running && self.n_active_root_statements.load(Ordering::SeqCst) > 1 {
            return Err(encryption_pragma_refused("another statement is running"));
        }
        pager.check_can_encrypt_new_database()
    }

    /// Refuses `PRAGMA cipher = ...` and `PRAGMA hexkey = ...` on a
    /// connection that [Connection::disable_encryption_pragmas] disabled them
    /// on.
    fn check_encryption_pragmas_enabled(&self) -> Result<()> {
        if self.encryption_pragmas_disabled.load(Ordering::Acquire) {
            return Err(encryption_pragma_refused(
                "this connection does not accept them",
            ));
        }
        Ok(())
    }

    /// Refuses a statement while `PRAGMA cipher` or `PRAGMA hexkey` waits for
    /// the other value, because the statement could write the database as
    /// plaintext. Callers do not call it for the encryption PRAGMAs, which
    /// give the value that is missing.
    pub(crate) fn check_encryption_setup_complete(&self) -> Result<()> {
        if !self.encryption_setup_pending.load(Ordering::Acquire) {
            return Ok(());
        }
        let missing = match *self.pending_encryption.lock() {
            None => return Ok(()),
            Some(EncryptionSetting::Key(_)) => "PRAGMA cipher",
            Some(EncryptionSetting::Cipher(_)) => "PRAGMA hexkey",
        };
        // Another connection can write the database while a value waits.
        // Then the setup can never finish, so do not ask for the other value.
        let pager = self.pager.load();
        if pager.db_initialized() || pager.encryption_cipher() != CipherMode::None {
            return Err(LimboError::InvalidArgument(
                "encryption setup is incomplete and cannot finish, because the database is no longer new and empty; close the connection".into(),
            ));
        }
        Err(LimboError::InvalidArgument(format!(
            "encryption setup is incomplete: set {missing} before other statements, or close the connection"
        )))
    }

    pub fn set_reserved_bytes(&self, reserved_bytes: u8) -> Result<()> {
        // The encryption PRAGMAs set the reserved bytes, so this API waits
        // for them as a statement does.
        self.check_encryption_setup_complete()?;
        let pager = self.pager.load();
        if let Some(codec) = pager.page_codec_external() {
            let required_reserved_bytes = codec.required_reserved_bytes();
            if reserved_bytes != required_reserved_bytes {
                return Err(LimboError::InvalidArgument(format!(
                    "page codec requires exactly {required_reserved_bytes} reserved bytes"
                )));
            }
        }
        pager.set_reserved_space_bytes(reserved_bytes)?;
        if reserved_bytes != CHECKSUM_REQUIRED_RESERVED_BYTES {
            pager.reset_checksum_context();
        }
        Ok(())
    }

    /// Get the reserved bytes value from the pager cache.
    /// Returns None if not yet set (database not initialized).
    pub fn get_reserved_bytes(&self) -> Option<u8> {
        let pager = self.pager.load();
        pager.get_reserved_space()
    }

    pub fn get_encryption_cipher_mode(&self) -> Option<CipherMode> {
        match self.pager.load().encryption_cipher() {
            CipherMode::None => None,
            mode => Some(mode),
        }
    }

    /// Sets a custom busy handler callback.
    pub fn set_busy_handler(&self, handler: Option<BusyHandlerCallback>) {
        *self.busy_handler.write() = match handler {
            Some(callback) => BusyHandler::Custom { callback },
            None => BusyHandler::None,
        };
        self.bump_prepare_context_generation();
    }

    /// Sets maximum total accumulated timeout. If the duration is Zero, we unset the busy handler.
    pub fn set_busy_timeout(&self, duration: Duration) {
        *self.busy_handler.write() = if duration.is_zero() {
            BusyHandler::None
        } else {
            BusyHandler::Timeout(duration)
        };
        self.bump_prepare_context_generation();
    }

    /// Get the busy timeout duration.
    pub(crate) fn get_busy_timeout(&self) -> Duration {
        match &*self.busy_handler.read() {
            BusyHandler::Timeout(d) => *d,
            _ => Duration::ZERO,
        }
    }

    /// Sets the maximum duration a statement is allowed to run.
    /// `Duration::ZERO` disables query timeout.
    pub fn set_query_timeout(&self, duration: Duration) {
        let millis = duration.as_millis().min(u128::from(u64::MAX)) as u64;
        self.query_timeout_ms.store(millis, Ordering::SeqCst);
    }

    /// Get the query timeout duration.
    pub fn get_query_timeout_ms(&self) -> u64 {
        self.query_timeout_ms.load(Ordering::SeqCst)
    }

    /// Get a reference to the busy handler.
    pub(crate) fn get_busy_handler(&self) -> crate::sync::RwLockReadGuard<'_, BusyHandler> {
        self.busy_handler.read()
    }

    /// Sets a progress handler invoked approximately every `ops` VM steps.
    /// Passing `ops == 0` or `None` disables the progress handler.
    pub fn set_progress_handler(&self, ops: u64, handler: Option<ProgressHandlerCallback>) {
        self.progress_handler.set(ops, handler);
    }

    /// Configured progress-handler interval in VM steps; 0 when disabled.
    pub(crate) fn progress_ops(&self) -> u64 {
        self.progress_handler.ops()
    }

    /// Returns true when the step-based progress handler requests interruption
    /// for the VM steps executed in `(prev_steps, vm_steps]`.
    pub(crate) fn should_interrupt_for_progress(&self, prev_steps: u64, vm_steps: u64) -> bool {
        self.progress_handler.should_interrupt(prev_steps, vm_steps)
    }

    /// Request interruption of currently running root statements on this connection.
    /// If no root statement is active, the request is ignored to match SQLite semantics.
    pub fn interrupt(&self) {
        if self.n_active_root_statements.load(Ordering::SeqCst) > 0 {
            self.interrupt_requested.store(true, Ordering::SeqCst);
        }
    }

    /// Returns true if an interrupt is currently pending for this connection.
    pub(crate) fn is_interrupted(&self) -> bool {
        self.interrupt_requested.load(Ordering::SeqCst)
    }

    /// Clear the connection interrupt once no root statements remain active.
    pub(crate) fn clear_interrupt_if_idle(&self) {
        if self.n_active_root_statements.load(Ordering::SeqCst) == 0 {
            self.interrupt_requested.store(false, Ordering::SeqCst);
        }
    }

    pub(crate) fn start_root_statement(&self) -> Result<()> {
        let activity = self.statement_activity.lock();
        if activity.explicit_checkpoint_active {
            return Err(LimboError::StatementsInProgress(
                "cannot start a statement while a checkpoint is active",
            ));
        }
        self.n_active_root_statements.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    /// `from_statement` is true when the checkpoint runs inside a root
    /// statement (PRAGMA wal_checkpoint), which itself counts as one active
    /// root statement; the direct `Connection::checkpoint` API runs outside
    /// any statement, so it requires zero.
    pub(crate) fn begin_explicit_checkpoint(
        &self,
        pager: Arc<Pager>,
        from_statement: bool,
    ) -> Result<ExplicitCheckpointGuard> {
        let statements_expected = if from_statement { 1 } else { 0 };
        let mut activity = self.statement_activity.lock();
        // Parked incremental blob handles don't count: they hold a Root
        // statement open for their whole lifetime, but between blob
        // operations they just sit on their row and re-position on their
        // next blob operation after the checkpoint's cache clear. Counting
        // them would make one open blob handle block every explicit
        // checkpoint until it is closed.
        let active_non_blob = self.n_active_root_statements.load(Ordering::SeqCst)
            - self.n_active_blob_statements.load(Ordering::SeqCst);
        if activity.explicit_checkpoint_active || active_non_blob != statements_expected {
            return Err(LimboError::StatementsInProgress(
                "cannot checkpoint while another statement is active",
            ));
        }
        activity.explicit_checkpoint_active = true;
        Ok(ExplicitCheckpointGuard {
            activity: self.statement_activity.clone(),
            pager,
        })
    }

    pub(crate) fn set_tx_state(&self, state: TransactionState) {
        self.transaction_state.set(state);
    }

    pub fn get_tx_state(&self) -> TransactionState {
        self.transaction_state.get()
    }

    /// Finish a commit of this connection's own MVCC transaction that was
    /// abandoned before it completed. The dropped `CommitStateMachine` rolls
    /// back the MVCC transaction itself; this releases the read lock and
    /// transaction state the connection holds for it, which the state machine
    /// does not own. Nested transactions, such as the one `nextval()` opens
    /// inside a user transaction, must not call this.
    pub(crate) fn end_abandoned_mvcc_commit(&self, db_id: usize) {
        self.get_pager_from_database_index(&db_id)
            .expect("the database of an abandoned MVCC commit must still have its pager")
            .end_read_tx();
        // `transaction_state` tracks only the main database. An attached database
        // records its transaction in `attached_mv_txs` and in its pager locks, and
        // the dropped state machine has already cleared that slot.
        if db_id == MAIN_DB_ID {
            self.set_tx_state(TransactionState::None);
        }
    }

    /// Returns true if the connection is currently in a write transaction.
    /// Used by index methods to determine if it's safe to flush writes.
    pub fn is_in_write_tx(&self) -> bool {
        matches!(self.get_tx_state(), TransactionState::Write { .. })
    }

    pub(crate) fn get_mv_tx_id(&self) -> Option<u64> {
        self.mv_tx.read().map(|(tx_id, _)| tx_id)
    }

    pub fn get_mv_tx(&self) -> Option<(u64, TransactionMode)> {
        *self.mv_tx.read()
    }

    #[inline(always)]
    pub(crate) fn set_mv_tx(&self, tx_id_and_mode: Option<(u64, TransactionMode)>) {
        tracing::debug!("set_mv_tx: {:?}", tx_id_and_mode);
        *self.mv_tx.write() = tx_id_and_mode;
    }

    /// After an MVCC commit of the main database: forget the MVCC transaction,
    /// mark the connection as outside a transaction, and release the pager's
    /// read lock.
    pub(crate) fn end_committed_main_mvcc_tx(&self, pager: &Pager) {
        self.set_mv_tx(None);
        self.set_tx_state(TransactionState::None);
        pager.end_read_tx();
    }

    /// Get MVCC transaction ID for a specific database.
    /// Uses fast path for main DB, O(1) HashMap lookup for attached DBs.
    pub(crate) fn get_mv_tx_id_for_db(&self, db: usize) -> Option<u64> {
        if db == crate::MAIN_DB_ID {
            self.get_mv_tx_id()
        } else {
            self.attached_mv_txs
                .read()
                .as_deref()?
                .get(&db)
                .map(|(tx_id, _)| *tx_id)
        }
    }

    /// Get MVCC transaction ID and mode for a specific database.
    pub fn get_mv_tx_for_db(&self, db: usize) -> Option<(u64, TransactionMode)> {
        if db == crate::MAIN_DB_ID {
            self.get_mv_tx()
        } else {
            self.attached_mv_txs.read().as_deref()?.get(&db).copied()
        }
    }

    /// Set MVCC transaction for a specific database.
    pub(crate) fn set_mv_tx_for_db(&self, db: usize, val: Option<(u64, TransactionMode)>) {
        if db == crate::MAIN_DB_ID {
            self.set_mv_tx(val);
        } else {
            let mut txs = self.attached_mv_txs.write();
            match val {
                Some(v) => {
                    txs.get_or_insert_with(Box::default).insert(db, v);
                }
                None => {
                    if let Some(txs) = txs.as_deref_mut() {
                        txs.remove(&db);
                    }
                }
            }
        }
    }

    /// Rollback MVCC transactions on all attached databases and clear the
    /// attached transaction list.  When `clear_schemas` is true the
    /// connection-local schema cache for each attached DB is also removed so
    /// that post-rollback queries see the committed schema.
    ///
    /// This is the single source of truth for attached-MVCC rollback logic —
    /// callers in `close()`, `rollback_current_txn()`, and `op_auto_commit`
    /// should all delegate here.
    pub(crate) fn rollback_attached_mvcc_txs(&self, clear_schemas: bool) {
        let txs: AttachedMvTxs = self
            .attached_mv_txs
            .read()
            .as_deref()
            .cloned()
            .unwrap_or_default();
        let mut cleared_any_schema = false;
        for (&db_id, &(tx_id, _mode)) in &txs {
            if let Some(attached_mv_store) = self.mv_store_for_db(db_id) {
                let attached_pager = self
                    .get_pager_from_database_index(&db_id)
                    .expect("attached MVCC transaction should always have a pager");
                if attached_mv_store.is_tx_rollbackable(tx_id) {
                    attached_mv_store.rollback_tx(tx_id, attached_pager.clone(), self, db_id);
                } else {
                    self.set_mv_tx_for_db(db_id, None);
                }
                if clear_schemas {
                    self.database_schemas().write().remove(&db_id);
                    cleared_any_schema = true;
                }
                attached_pager.end_read_tx();
            }
        }
        if let Some(txs) = self.attached_mv_txs.write().as_deref_mut() {
            txs.clear();
        }
        if cleared_any_schema {
            self.bump_prepare_context_generation();
        }
    }

    /// Rollback WAL-mode transactions on all attached databases and discard
    /// their connection-local schema caches.  MVCC-enabled attached databases
    /// are skipped — those are handled by `rollback_attached_mvcc_txs`.
    pub(crate) fn rollback_attached_wal_txns(&self) {
        self.with_all_attached_pagers_with_index(|pagers| {
            // Record indices of WAL-mode entries so we can batch the schema
            // removal under a single write lock and avoid calling
            // `mv_store_for_db` more than once per entry.
            let mut wal_indices: SmallVec<[usize; 4]> = SmallVec::new();
            for (i, (db_id, _)) in pagers.iter().enumerate() {
                if self.mv_store_for_db(*db_id).is_none() {
                    wal_indices.push(i);
                }
            }
            if wal_indices.is_empty() {
                return;
            }
            {
                let mut schemas = self.database_schemas().write();
                for &i in &wal_indices {
                    schemas.remove(&pagers[i].0);
                }
            }
            self.bump_prepare_context_generation();
            for &i in &wal_indices {
                pagers[i].1.rollback_attached();
            }
        });
    }

    pub(crate) fn with_named_savepoints<F, T>(&self, f: F) -> T
    where
        F: FnOnce(&[NamedSavepointFrame]) -> T,
    {
        let savepoints = self.named_savepoints.read();
        f(&savepoints)
    }

    pub(crate) fn push_named_savepoint(&self, frame: NamedSavepointFrame) {
        self.named_savepoints.write().push(frame);
    }

    /// Snapshot the in-memory schemas (main, temp, attached) for a
    /// savepoint frame so ROLLBACK TO can restore them without re-
    /// reading sqlite_schema from disk. Disk reparse from inside the
    /// vdbe ROLLBACK TO opcode would block on cursor I/O and violate
    /// the vdbe async contract.
    pub(crate) fn with_savepoint_schema_snapshot<F, T>(&self, f: F) -> T
    where
        F: FnOnce(Arc<Schema>, Option<Arc<Schema>>, HashMap<usize, Arc<Schema>>) -> T,
    {
        let main_schema_snapshot = self.schema.read().clone();
        let temp_schema_snapshot = self
            .temp
            .database
            .read()
            .as_ref()
            .map(|temp_db| temp_db.db.schema.lock().clone());
        let staged_schema_snapshot = self.database_schemas.read().clone();
        f(
            main_schema_snapshot,
            temp_schema_snapshot,
            staged_schema_snapshot,
        )
    }

    pub(crate) fn release_named_savepoint_frame(&self, name: &str) -> SavepointResult {
        let mut savepoints = self.named_savepoints.write();
        let Some(target_idx) = savepoints
            .iter()
            .rposition(|savepoint| savepoint.name == name)
        else {
            return SavepointResult::NotFound;
        };
        if savepoints[target_idx].starts_transaction && target_idx == 0 {
            return SavepointResult::Commit;
        }
        savepoints.truncate(target_idx);
        SavepointResult::Release
    }

    pub(crate) fn rollback_named_savepoint_frame(&self, name: &str) -> Option<RollbackFrameInfo> {
        let mut savepoints = self.named_savepoints.write();
        let target_idx = savepoints
            .iter()
            .rposition(|savepoint| savepoint.name == name)?;
        let frame = &savepoints[target_idx];
        let info = RollbackFrameInfo {
            main_schema_snapshot: frame.main_schema_snapshot.clone(),
            temp_schema_snapshot: frame.temp_schema_snapshot.clone(),
            staged_schema_snapshot: frame.staged_schema_snapshot.clone(),
            hooks_memo: frame.hooks_memo.clone(),
        };
        // ROLLBACK TO keeps the target savepoint itself on the stack;
        // only nested savepoints above it are discarded.
        savepoints.truncate(target_idx + 1);
        Some(info)
    }

    fn clear_named_savepoints(&self) {
        self.named_savepoints.write().clear();
    }

    /// Remove every savepoint of the ended transaction: the connection's
    /// named savepoint frames and the savepoint stacks of the main, temp and
    /// attached pagers.
    fn close_all_savepoints(&self) {
        self.clear_pager_savepoints(&self.pager.load())
            .expect("clear_savepoints uses memory IO, which completes immediately");
        self.clear_named_savepoints();
    }

    /// Clear the savepoint stacks of `main_pager` and of the temp and
    /// attached pagers. The non-main pagers accumulate savepoints from the
    /// mirror path, and the main pager's commit or rollback does not clear
    /// them.
    fn clear_pager_savepoints(&self, main_pager: &Pager) -> Result<()> {
        main_pager.clear_savepoints()?;
        self.with_all_attached_pagers_with_index(|pagers| -> Result<()> {
            for (_, attached_pager) in pagers {
                attached_pager.clear_savepoints()?;
            }
            Ok(())
        })
    }

    /// Park a statement's index-method cursor on the connection until the
    /// transaction's outcome is known. A cursor replaced by a later
    /// statement's cursor for the same attachment is closed immediately and
    /// receives neither `on_transaction_committed` nor `on_transaction_rolled_back`
    /// — that replacement is the third legitimate end of a cursor's life
    /// (see the `IndexMethodCursor` trait docs). Only the newest cursor per
    /// attachment gets the final outcome.
    pub(crate) fn register_index_method_transaction_cursor(
        &self,
        mut entry: crate::index_method::TransactionIndexMethodCursor,
    ) {
        entry.cursor.on_statement_committed(&entry.context);
        self.has_index_method_tx_cursors
            .store(true, Ordering::Release);
        let mut entries = self.index_method_tx_cursors.lock();
        let previous = if let Some(position) = entries
            .iter()
            .position(|existing| existing.same_attachment(&entry.context))
        {
            Some(std::mem::replace(&mut entries[position], entry))
        } else {
            entries.push(entry);
            None
        };
        drop(entries);

        if let Some(mut previous) = previous {
            previous.cursor.close(&previous.context);
        }
    }

    fn take_index_method_transaction_cursors(
        &self,
    ) -> Vec<crate::index_method::TransactionIndexMethodCursor> {
        // Fast path for the overwhelmingly common no-index-method case:
        // skip the mutex and the sort below entirely.
        if !self
            .has_index_method_tx_cursors
            .swap(false, Ordering::AcqRel)
        {
            return Vec::new();
        }
        let mut entries = std::mem::take(&mut *self.index_method_tx_cursors.lock());
        entries.sort_by(|left, right| {
            (
                left.context.database().id,
                left.context.index().method_name.as_str(),
                left.context.index().table_name.as_str(),
                left.context.index().index_name.as_str(),
                left.context.index().runtime_id,
            )
                .cmp(&(
                    right.context.database().id,
                    right.context.index().method_name.as_str(),
                    right.context.index().table_name.as_str(),
                    right.context.index().index_name.as_str(),
                    right.context.index().runtime_id,
                ))
        });
        entries
    }

    pub(crate) fn index_methods_on_transaction_committed(&self) {
        let entries = self.take_index_method_transaction_cursors();
        tracing::trace!(
            attachments = entries.len(),
            "publishing transaction-scoped index-method state"
        );
        for mut entry in entries {
            entry.cursor.on_transaction_committed(&entry.context);
            entry.cursor.close(&entry.context);
        }
    }

    pub(crate) fn index_methods_on_transaction_rolled_back(&self) {
        let entries = self.take_index_method_transaction_cursors();
        tracing::trace!(
            attachments = entries.len(),
            "invalidating transaction-scoped index-method state"
        );
        for mut entry in entries {
            entry.cursor.on_transaction_rolled_back(&entry.context);
            entry.cursor.close(&entry.context);
        }
    }

    pub(crate) fn index_methods_on_savepoint_rolled_back(&self) {
        if !self.has_index_method_tx_cursors.load(Ordering::Acquire) {
            return;
        }
        let mut entries = self.index_method_tx_cursors.lock();
        tracing::trace!(
            attachments = entries.len(),
            "invalidating index-method state after savepoint rollback"
        );
        for entry in entries.iter_mut() {
            entry.cursor.on_savepoint_rolled_back(&entry.context);
        }
    }

    /// Roll back the current main-db transaction state and any attached-db
    /// transaction state on this connection.
    pub(crate) fn rollback_current_txn_state(
        &self,
        pager: &Arc<Pager>,
        clear_attached_schemas: bool,
    ) {
        if let Some(mv_store) = self.mv_store().as_ref() {
            if let Some(tx_id) = self.get_mv_tx_id() {
                self.auto_commit.store(true, Ordering::SeqCst);
                if mv_store.is_tx_rollbackable(tx_id) {
                    mv_store.rollback_tx(tx_id, pager.clone(), self, crate::MAIN_DB_ID);
                } else {
                    self.set_mv_tx(None);
                }
            }
            pager.end_read_tx();
            self.rollback_attached_mvcc_txs(clear_attached_schemas);
        } else {
            pager.rollback_tx(self);
            self.auto_commit.store(true, Ordering::SeqCst);
        }
        self.rollback_attached_wal_txns();
        // The temp pager was rolled back with the attached pagers above, so
        // its schema cookie is back at the committed value. The in-memory temp
        // schema must go back to the committed snapshot too; otherwise it keeps
        // DDL from this transaction and every later temp read reports a schema
        // change.
        self.rollback_temp_schema();
        self.index_methods_on_transaction_rolled_back();
        // A pager rolls back its savepoints only when it held a write
        // transaction, so the main pager keeps them when only an attached
        // database was written, and the reverse. A savepoint left on a pager
        // makes the next SAVEPOINT that starts a transaction a nested one, and
        // its RELEASE then does not commit.
        self.close_all_savepoints();
        self.set_tx_state(TransactionState::None);
        self.set_tx_read_only(false);
        self.clear_tx_poison();
        self.set_defer_foreign_keys(false);
        // The entire transaction is being rolled back, so every materialized
        // view delta captured within it is void. Leaving them behind would
        // apply phantom changes to the views at the next successful commit.
        self.transaction_changes.clear();
    }

    /// Roll back transaction state for helpers that start a manual `BEGIN`
    /// outside the normal Transaction opcode path.
    ///
    /// Unlike `rollback_current_txn_state`, this tolerates the attached-only
    /// case where the connection flipped `auto_commit` off but never opened a
    /// main-db read transaction.
    pub(crate) fn rollback_manual_txn_cleanup(
        &self,
        pager: &Arc<Pager>,
        clear_attached_schemas: bool,
    ) {
        let main_has_implicit_state = !self.get_tx_state().no_btree_tx_open()
            || self.get_mv_tx().is_some()
            || pager.holds_read_lock()
            || pager.holds_write_lock();

        if main_has_implicit_state {
            self.rollback_current_txn_state(pager, clear_attached_schemas);
        } else {
            if self.next_attached_mv_tx().is_some() {
                self.rollback_attached_mvcc_txs(clear_attached_schemas);
            }
            self.rollback_attached_wal_txns();
            self.rollback_temp_schema();
            self.index_methods_on_transaction_rolled_back();
            self.set_tx_state(TransactionState::None);
            self.auto_commit.store(true, Ordering::SeqCst);
            self.set_tx_read_only(false);
            self.set_defer_foreign_keys(false);
        }

        self.finish_transaction(pager, true)
            .expect("clear_savepoints uses memory IO, which completes immediately");
    }

    /// Clear the state of the transaction that a COMMIT or a ROLLBACK ended:
    /// the savepoints of the pagers and of the connection, the deferred
    /// foreign key violations, the CDC transaction id and the rollback-only
    /// marker. Then give the outcome of the transaction to the index methods.
    ///
    /// The end of a transaction can wait for IO and resume in a second run of
    /// the instruction that ends it. Both runs call this method, so that both
    /// clear the same state.
    #[turso_macros::spec(ensures: |out| out.is_err()
        || (self.named_savepoints.read().is_empty()
            && self.deferred_fk_violations() == DeferredFkViolations::default()
            && self.get_cdc_transaction_id() == -1
            && !self.tx_is_poisoned()))]
    pub(crate) fn finish_transaction(&self, pager: &Pager, rolled_back: bool) -> Result<()> {
        // A pager that did not write in the transaction keeps its savepoints
        // after the commit. A stale savepoint makes the next SAVEPOINT that
        // starts a transaction a nested one, and a later ROLLBACK TO can
        // match it and undo pages of another transaction (see the fuzz test
        // `named_savepoint_differential_fuzz`). In MVCC mode the savepoints
        // are in the MvStore and end with its transaction.
        if self.mv_store().is_none() {
            self.clear_pager_savepoints(pager)?;
        }
        self.clear_deferred_fk_violations();
        self.set_cdc_transaction_id(-1);
        if rolled_back {
            self.index_methods_on_transaction_rolled_back();
        } else {
            self.index_methods_on_transaction_committed();
        }
        self.clear_tx_poison();
        self.clear_named_savepoints();
        Ok(())
    }

    /// Iterate over all attached MVCC transactions, calling `f(db_id, tx_id)` for each.
    pub(crate) fn for_each_attached_mv_tx(&self, mut f: impl FnMut(usize, u64)) {
        let txs = self.attached_mv_txs.read();
        for (&db_id, &(tx_id, _)) in txs.iter().flat_map(|txs| txs.iter()) {
            f(db_id, tx_id);
        }
    }

    /// Get the next attached MVCC transaction.
    /// Returns an arbitrary entry from `attached_mv_txs`, or `None` if empty.
    pub(crate) fn next_attached_mv_tx(&self) -> Option<(usize, u64, TransactionMode)> {
        self.attached_mv_txs
            .read()
            .as_deref()?
            .iter()
            .next()
            .map(|(&db_id, &(tx_id, mode))| (db_id, tx_id, mode))
    }

    /// Get the MvStore for a specific database.
    /// Returns None for databases without MVCC, for bootstrap connections,
    /// and for a locked connection (see [Connection::is_locked]).
    pub fn mv_store_for_db(&self, db: usize) -> Option<Arc<MvStore>> {
        // A locked connection must not see the rows that another connection
        // loaded, as in `Connection::mv_store`.
        if self.is_mvcc_bootstrap_connection() || self.is_locked() {
            return None;
        }
        match db {
            crate::MAIN_DB_ID => self.db.get_mv_store().as_ref().cloned(),
            crate::TEMP_DB_ID => None,
            _ => {
                let catalog = self.attached_databases.read();
                catalog
                    .index_to_data
                    .get(&db)
                    .and_then(|entry| entry.db.get_mv_store().as_ref().cloned())
            }
        }
    }

    /// Turns off the automatic checkpoint of the MVCC logical log, like
    /// `PRAGMA mvcc_checkpoint_threshold = -1` but without running SQL, so
    /// the role the connection's user set does not limit it. The threshold
    /// belongs to the database, so this applies to all of its connections.
    /// Explicit checkpoints still run. Fails when the database does not use
    /// MVCC.
    pub fn disable_mvcc_auto_checkpoint(&self) -> Result<()> {
        // The threshold belongs to the MVCC store of the database.
        self.check_unlocked()?;
        self.set_mvcc_checkpoint_threshold(-1)
    }

    pub(crate) fn set_mvcc_checkpoint_threshold(&self, threshold: i64) -> Result<()> {
        match self.db.get_mv_store().as_ref() {
            Some(mv_store) => {
                mv_store.set_checkpoint_threshold(threshold);
                self.bump_prepare_context_generation();
                Ok(())
            }
            None => Err(LimboError::InternalError("MVCC not enabled".into())),
        }
    }

    pub(crate) fn mvcc_checkpoint_threshold(&self) -> Result<i64> {
        match self.db.get_mv_store().as_ref() {
            Some(mv_store) => Ok(mv_store.checkpoint_threshold()),
            None => Err(LimboError::InternalError("MVCC not enabled".into())),
        }
    }

    pub(crate) fn set_mvcc_gc_threshold(&self, threshold: i64) -> Result<()> {
        match self.db.get_mv_store().as_ref() {
            Some(mv_store) => {
                mv_store.set_gc_threshold(threshold);
                self.bump_prepare_context_generation();
                Ok(())
            }
            None => Err(LimboError::InternalError("MVCC not enabled".into())),
        }
    }

    pub(crate) fn mvcc_gc_threshold(&self) -> Result<i64> {
        match self.db.get_mv_store().as_ref() {
            Some(mv_store) => Ok(mv_store.gc_threshold()),
            None => Err(LimboError::InternalError("MVCC not enabled".into())),
        }
    }

    pub(crate) fn set_mvcc_group_commit(&self, enabled: bool) -> Result<()> {
        match self.db.get_mv_store().as_ref() {
            Some(mv_store) => {
                mv_store.set_group_commit_enabled(enabled);
                self.bump_prepare_context_generation();
                Ok(())
            }
            None => Err(LimboError::InternalError("MVCC not enabled".into())),
        }
    }

    pub(crate) fn mvcc_group_commit(&self) -> Result<bool> {
        match self.db.get_mv_store().as_ref() {
            Some(mv_store) => Ok(mv_store.group_commit_enabled()),
            None => Err(LimboError::InternalError("MVCC not enabled".into())),
        }
    }

    pub(crate) fn mvcc_tx_should_abort(&self) -> bool {
        match (self.db.get_mv_store().clone(), self.get_mv_tx_id()) {
            (Some(mv_store), Some(tx_id)) => mv_store.tx_should_abort(tx_id),
            _ => false,
        }
    }
}

pub type Row = vdbe::Row;

pub type StepResult = vdbe::StepResult;

/// The functions, collations and modules of a connection or of a database.
///
/// Each map is in an [Arc], so that a connection shares the maps of the
/// built-in symbols of its database. A change to a map copies it first, with
/// [Arc::make_mut], so that the change is visible only to its owner.
#[derive(Clone)]
pub struct SymbolTable {
    pub functions: Arc<HashMap<String, Arc<function::ExternalFunc>>>,
    /// The functions that typed calls run, by the id the dialect registered
    /// them with. A call by name does not find them.
    pub(crate) functions_by_id: Arc<HashMap<ast::FunctionId, Arc<function::ExternalFunc>>>,
    /// Custom collations by normalized name.
    collations: Arc<HashMap<String, Arc<function::ExternalCollation>>>,
    pub(crate) vtabs: Arc<HashMap<String, Arc<VirtualTable>>>,
    pub vtab_modules: Arc<HashMap<String, Arc<crate::ext::VTabImpl>>>,
    pub index_methods: Arc<HashMap<String, Arc<dyn IndexMethod>>>,
    /// The overlay of each stored table of the root namespace of the main
    /// database that has one, by the normalized name of the table. See
    /// [`crate::OpenOptions::table_overlay`].
    pub(crate) table_overlays: Arc<HashMap<String, Arc<VirtualTable>>>,
}

/// An [Arc] of the empty map of type `$map`, which all the callers share.
/// [Arc::make_mut] copies the map before the first change of a caller.
macro_rules! shared_empty_map {
    ($map:ty) => {{
        static EMPTY: std::sync::LazyLock<Arc<$map>> = std::sync::LazyLock::new(Arc::default);
        Arc::clone(&EMPTY)
    }};
}

impl Default for SymbolTable {
    /// A table with no symbols. Its maps are the shared empty maps, so that
    /// a new table, as each database makes one, allocates a map only when
    /// it adds a symbol to it.
    fn default() -> Self {
        Self {
            functions: shared_empty_map!(HashMap<String, Arc<function::ExternalFunc>>),
            functions_by_id: shared_empty_map!(
                HashMap<ast::FunctionId, Arc<function::ExternalFunc>>
            ),
            collations: shared_empty_map!(HashMap<String, Arc<function::ExternalCollation>>),
            vtabs: shared_empty_map!(HashMap<String, Arc<VirtualTable>>),
            vtab_modules: shared_empty_map!(HashMap<String, Arc<crate::ext::VTabImpl>>),
            index_methods: shared_empty_map!(HashMap<String, Arc<dyn IndexMethod>>),
            table_overlays: shared_empty_map!(HashMap<String, Arc<VirtualTable>>),
        }
    }
}

impl std::fmt::Debug for SymbolTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SymbolTable")
            .field("functions", &self.functions)
            .field("functions_by_id", &self.functions_by_id)
            .field("collations", &self.collations)
            .finish()
    }
}

fn is_shared_library(path: &std::path::Path) -> bool {
    path.extension()
        .is_some_and(|ext| ext == "so" || ext == "dylib" || ext == "dll")
}

pub fn resolve_ext_path(extpath: &str) -> Result<std::path::PathBuf> {
    let path = std::path::Path::new(extpath);
    if !path.exists() {
        if is_shared_library(path) {
            return Err(LimboError::ExtensionError(format!(
                "Extension file not found: {extpath}"
            )));
        };
        let maybe = path.with_extension(std::env::consts::DLL_EXTENSION);
        maybe.exists().then_some(maybe).ok_or_else(|| {
            LimboError::ExtensionError(format!("Extension file not found: {extpath}"))
        })
    } else {
        Ok(path.to_path_buf())
    }
}

impl SymbolTable {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn resolve_function(
        &self,
        name: &str,
        arg_count: usize,
    ) -> Option<Arc<function::ExternalFunc>> {
        self.function_named(name)
            .filter(|func| func.func.matches_arg_count(arg_count))
            .cloned()
    }

    /// The function with the name `name`, whatever number of arguments it
    /// takes.
    pub(crate) fn function_named(&self, name: &str) -> Option<&Arc<function::ExternalFunc>> {
        self.functions.get(name).or_else(|| {
            self.functions
                .get(crate::util::fold_ascii_case(name).as_ref())
        })
    }

    pub(crate) fn resolve_collation(&self, name: &str) -> Option<TextCollation> {
        self.collations
            .get(crate::util::fold_ascii_case(name).as_ref())
            .map(|external| external.collation)
    }

    pub fn extend(&mut self, other: &SymbolTable) {
        extend_symbol_map(&mut self.functions, &other.functions);
        extend_symbol_map(&mut self.functions_by_id, &other.functions_by_id);
        extend_symbol_map(&mut self.collations, &other.collations);
        extend_symbol_map(&mut self.vtabs, &other.vtabs);
        extend_symbol_map(&mut self.vtab_modules, &other.vtab_modules);
        extend_symbol_map(&mut self.index_methods, &other.index_methods);
        extend_symbol_map(&mut self.table_overlays, &other.table_overlays);
    }
}

/// Adds the entries of `source` to `target`. An empty `target` shares the map
/// of `source` instead of a copy of it.
pub(crate) fn extend_symbol_map<K: Clone + Eq + std::hash::Hash, V: Clone>(
    target: &mut Arc<HashMap<K, V>>,
    source: &Arc<HashMap<K, V>>,
) {
    if source.is_empty() {
        return;
    }
    if target.is_empty() {
        *target = Arc::clone(source);
        return;
    }
    let target = Arc::make_mut(target);
    for (key, value) in source.iter() {
        target.insert(key.clone(), value.clone());
    }
}

/// `SELECT * FROM <table>`.
fn select_all_from(table: &str) -> ast::Stmt {
    ast::Stmt::Select(ast::Select {
        with: None,
        body: ast::SelectBody {
            select: ast::OneSelect::Select {
                distinctness: None,
                columns: vec![ast::ResultColumn::Star],
                from: Some(ast::FromClause {
                    select: Box::new(ast::SelectTable::Table(
                        ast::QualifiedName::single(ast::Name::exact(table.to_string())),
                        None,
                        None,
                    )),
                    joins: vec![],
                }),
                where_clause: None,
                group_by: None,
                window_clause: vec![],
            },
            compounds: vec![],
        },
        order_by: vec![],
        limit: None,
    })
}

#[cfg(all(test, feature = "fs"))]
mod tests {
    use super::*;
    use crate::attach::AttachDatabaseState;
    use crate::dialect::cannot_parse::DialectThatCannotParse;
    use crate::security::roles::SessionRole;
    use crate::ConnectOpts;
    use crate::IOResult;
    use tempfile::TempDir;

    fn open_connection_with_opts(path: &std::path::Path, opts: DatabaseOpts) -> Arc<Connection> {
        let io: Arc<dyn IO> = Arc::new(crate::PlatformIO::new().unwrap());
        let db = Database::open_file_with_flags(
            io,
            path.to_str().unwrap(),
            OpenFlags::default(),
            opts,
            None,
            Arc::new(DialectThatCannotParse),
        )
        .unwrap();
        db.connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap()
    }

    fn open_connection(path: &std::path::Path) -> Arc<Connection> {
        open_connection_with_opts(path, DatabaseOpts::new())
    }

    fn drive_attach_with_config(
        conn: &Arc<Connection>,
        path: &str,
        alias: &str,
        reserved_space: Option<u8>,
    ) -> Result<()> {
        let mut state = AttachDatabaseState::default();
        loop {
            match conn.attach_database_with_config(path, alias, reserved_space, &mut state)? {
                IOResult::Done(()) => return Ok(()),
                IOResult::IO(io) => io.wait(conn.db.io.as_ref())?,
            }
        }
    }

    // given a attached 'alias', return the Database and Pager for that attached database
    fn attached_entry(conn: &Connection, alias: &str) -> (Arc<Database>, Arc<Pager>) {
        let index = conn.qualifiers.database_id(alias).unwrap();
        let catalog = conn.attached_databases.read();
        let entry = catalog.index_to_data.get(&index).unwrap();
        (entry.db.clone(), entry.pager.clone())
    }

    /// A statement on a sequence backing table can fail because the statement
    /// allocator gives no memory. That is not corruption, so the error must
    /// stay `OutOfMemory`: the concurrent simulator stops at a `Corrupt` error.
    #[test]
    fn sequence_backing_table_error_keeps_out_of_memory() {
        let err = Connection::sequence_backing_table_corrupt(
            "__turso_internal_seq_s",
            "s",
            "cannot prepare descriptor SELECT",
            &LimboError::OutOfMemory,
        );
        assert!(matches!(err, LimboError::OutOfMemory), "{err}");

        let err = Connection::sequence_backing_table_corrupt(
            "__turso_internal_seq_s",
            "s",
            "descriptor row read failed",
            &LimboError::InternalError("no row".to_string()),
        );
        assert!(matches!(err, LimboError::Corrupt(_)), "{err}");
    }

    #[test]
    fn close_marks_connection_closed_and_decrements_count_once() {
        let directory = TempDir::new().unwrap();
        let connection = open_connection(&directory.path().join("close.db"));
        let database = connection.db.clone();
        assert_eq!(database.n_connections.load(Ordering::SeqCst), 1);
        connection.close().unwrap();
        assert!(connection.is_closed());
        assert_eq!(database.n_connections.load(Ordering::SeqCst), 0);
        connection.close().unwrap();
        assert_eq!(database.n_connections.load(Ordering::SeqCst), 0);
        drop(connection);
        assert_eq!(database.n_connections.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn test_attach_database_with_config_overrides_reserved_space_before_initialization() {
        let temp_dir = TempDir::new().unwrap();
        let main_path = temp_dir.path().join("main.db");
        let aux_path = temp_dir.path().join("aux.db");
        let conn = open_connection(&main_path);

        drive_attach_with_config(&conn, aux_path.to_str().unwrap(), "aux", Some(48)).unwrap();

        let (attached_db, pager) = attached_entry(&conn, "aux");
        assert!(!attached_db.initialized());
        assert!(!pager.db_initialized());
        assert_eq!(pager.get_reserved_space(), Some(48));
    }

    #[cfg(feature = "checksum")]
    #[test]
    fn test_attach_database_with_config_rejects_reserved_space_below_minimum() {
        let temp_dir = TempDir::new().unwrap();
        let main_path = temp_dir.path().join("main.db");
        let aux_path = temp_dir.path().join("aux.db");
        let conn = open_connection(&main_path);

        let err = drive_attach_with_config(&conn, aux_path.to_str().unwrap(), "aux", Some(0))
            .unwrap_err()
            .to_string();
        assert_eq!(
            err,
            "cannot attach database 'aux': reserved space 0 is smaller than attached database minimum 8"
        );
    }
}

#[cfg(all(test, shuttle))]
mod shuttle_encryption_tests {
    use super::*;
    use crate::database::database_tests::locked_database;
    use crate::thread;

    #[test]
    fn seeded_connections_authenticate_independent_keys() {
        seeded("connections authenticate independent keys", || {
            let (db, _, _) = connections();
            let first_db = db.clone();
            let second_db = db.clone();
            assert_eq!(
                race(
                    move || first_db
                        .connect(
                            ConnectOpts::new(crate::SessionRole::Superuser)
                                .with_encryption_key(Some(key(1)))
                        )
                        .is_ok(),
                    move || second_db
                        .connect(
                            ConnectOpts::new(crate::SessionRole::Superuser)
                                .with_encryption_key(Some(key(2)))
                        )
                        .is_ok()
                ),
                [true, false]
            );
            assert_single_binding(&db, CipherMode::Aegis256, 1);
        });
    }

    #[test]
    fn seeded_encrypted_schema_publication() {
        seeded("schema publication", || {
            let (db, writer, _) = connections();
            let observer = db.clone();
            assert_eq!(
                race(
                    move || {
                        let pager = writer.get_pager();
                        writer.db.io.block(|| pager.maybe_allocate_page1()).unwrap();
                        writer
                            .with_schema_mut(|schema| schema.schema_version += 1)
                            .unwrap();
                        writer.publish_schema_if_newer();
                        true
                    },
                    move || observer
                        .connect(
                            ConnectOpts::new(crate::SessionRole::Superuser)
                                .with_encryption_key(Some(key(2)))
                        )
                        .is_ok()
                ),
                [true, false]
            );
            assert_eq!(db.clone_schema().schema_version, 1);
            assert_single_binding(&db, CipherMode::Aegis256, 1);
        });
    }

    /// A keyless connect that races `PRAGMA cipher` and `PRAGMA hexkey` on
    /// the only connection of a new database: no plaintext pager exists next
    /// to the encrypted database. Either the PRAGMAs fail because the peer
    /// has a plaintext connection, or the database becomes encrypted and the
    /// peer has no connection or a locked one.
    #[test]
    fn seeded_encryption_pragma_races_keyless_connect() {
        seeded("encryption PRAGMA races a keyless connect", || {
            let db = Database::open(
                Arc::new(crate::MemoryIO::new()),
                ":memory:",
                crate::OpenOptions::new(Arc::new(
                    crate::dialect::cannot_parse::DialectThatCannotParse,
                ))
                .db_opts(DatabaseOpts::new().with_encryption(true)),
            )
            .unwrap();
            let owner = db
                .connect(ConnectOpts::new(crate::SessionRole::Superuser))
                .unwrap();
            let peer_db = db.clone();
            // Each thread returns its connection, so both stay open until the check.
            let owner = thread::spawn(move || {
                let encrypted = owner
                    .set_encryption_pragma(EncryptionSetting::Cipher(CipherMode::Aegis256))
                    .is_ok()
                    && owner
                        .set_encryption_pragma(EncryptionSetting::Key(key(1)))
                        .is_ok();
                (owner, encrypted)
            });
            let peer = thread::spawn(move || {
                peer_db
                    .connect(ConnectOpts::new(crate::SessionRole::Superuser))
                    .ok()
            });
            let (_owner, encrypted) = owner.join().unwrap();
            let peer = peer.join().unwrap();
            if encrypted {
                assert!(peer.as_ref().is_none_or(|peer| peer.is_locked()));
                assert_single_binding(&db, CipherMode::Aegis256, 1);
            } else {
                let peer = peer.expect("only a plaintext peer makes the PRAGMAs fail");
                assert!(!peer.is_locked());
                assert_eq!(peer.get_encryption_cipher_mode(), None);
                assert_eq!(db.encryption_cipher(), CipherMode::None);
            }
        });
    }

    /// While `PRAGMA hexkey` makes the database encrypted, another thread of
    /// the same connection sees the plaintext database, or the encrypted
    /// database with its codec. It never sees an encrypted database that the
    /// pager cannot read yet. The scheduler can run that thread just after the
    /// cipher shows, at the labelled point in `SharedPagerState::set_encryption`.
    #[test]
    fn seeded_encryption_pragma_publishes_the_cipher_last() {
        seeded("encryption PRAGMA publishes the cipher last", || {
            let db = Database::open(
                Arc::new(crate::MemoryIO::new()),
                ":memory:",
                crate::OpenOptions::new(Arc::new(
                    crate::dialect::cannot_parse::DialectThatCannotParse,
                ))
                .db_opts(DatabaseOpts::new().with_encryption(true)),
            )
            .unwrap();
            let owner = db
                .connect(ConnectOpts::new(crate::SessionRole::Superuser))
                .unwrap();
            owner
                .set_encryption_pragma(EncryptionSetting::Cipher(CipherMode::Aegis256))
                .unwrap();
            let pager = owner.get_pager();
            let done = Arc::new(crate::sync::atomic::AtomicBool::new(false));
            let observer = {
                let done = done.clone();
                thread::spawn(move || {
                    while !done.load(Ordering::Acquire) {
                        if pager.encryption_cipher() != CipherMode::None {
                            assert!(
                                pager.is_authenticated(),
                                "the database was encrypted before its pager was verified"
                            );
                            assert!(
                                pager.is_encryption_ctx_set(),
                                "the database was encrypted before its pager had the codec"
                            );
                            assert_eq!(
                                pager.get_reserved_space(),
                                Some(CipherMode::Aegis256.metadata_size() as u8),
                                "the database was encrypted before its pager had the reserved space"
                            );
                        }
                        // A shared-state access, where the scheduler can run the other thread.
                        pager.db_initialized();
                    }
                })
            };
            let owner = thread::spawn(move || {
                owner
                    .set_encryption_pragma(EncryptionSetting::Key(key(1)))
                    .unwrap();
                done.store(true, Ordering::Release);
                owner
            });
            let owner = owner.join().unwrap();
            observer.join().unwrap();
            assert_eq!(
                owner.get_encryption_cipher_mode(),
                Some(CipherMode::Aegis256)
            );
        });
    }

    /// `PRAGMA hexkey` on a locked connection races a connect with the key
    /// and `PRAGMA hexkey` with a wrong key on another locked connection.
    /// The open steps that need the key run once, both right keys unlock, and
    /// the wrong key leaves its connection locked. While the connect runs the
    /// open steps, `PRAGMA hexkey` returns busy and tries again, as with a
    /// busy timeout.
    #[test]
    fn seeded_unlock_races_keyed_connect() {
        seeded("unlock races a keyed connect", || {
            let db = locked_database();
            let io = db.io.clone();
            let unlocking = db
                .connect(ConnectOpts::new(crate::SessionRole::Superuser))
                .unwrap();
            let wrong = db
                .connect(ConnectOpts::new(crate::SessionRole::Superuser))
                .unwrap();
            let connecting = db.clone();
            let pragma = |conn: Arc<Connection>, byte: u8| {
                let io = io.clone();
                thread::spawn(move || {
                    let result = loop {
                        let mut state = None;
                        match io.block(|| {
                            conn.run_encryption_pragma(
                                &EncryptionSetting::Key(key(byte)),
                                &mut state,
                            )
                        }) {
                            Err(LimboError::Busy) => thread::yield_now(),
                            result => break result,
                        }
                    };
                    (conn, result.is_ok())
                })
            };
            let unlocking = pragma(unlocking, 1);
            let wrong = pragma(wrong, 2);
            let keyed = thread::spawn(move || {
                connecting
                    .connect(
                        ConnectOpts::new(crate::SessionRole::Superuser)
                            .with_encryption_key(Some(key(1))),
                    )
                    .unwrap()
            });
            let (unlocked, unlocked_ok) = unlocking.join().unwrap();
            let (wrong, wrong_ok) = wrong.join().unwrap();
            let keyed = keyed.join().unwrap();
            assert!(unlocked_ok && !unlocked.is_locked());
            assert!(!wrong_ok && wrong.is_locked());
            assert!(!keyed.is_locked());
            assert!(!db.is_locked());
            for conn in [&unlocked, &keyed] {
                let pager = conn.get_pager();
                assert_eq!(
                    io.block(|| pager.with_header(|header| header.user_version.get()))
                        .unwrap(),
                    7
                );
            }
            // The internal connections of the open steps are gone, and the
            // connection that is still locked does not count.
            assert_eq!(db.n_connections.load(Ordering::SeqCst), 2);
            assert!(matches!(
                wrong.get_pager().begin_read_tx(),
                Err(LimboError::NotADB)
            ));
        });
    }

    fn connections() -> (Arc<Database>, Arc<Connection>, Arc<Connection>) {
        let db = Database::open(
            Arc::new(crate::MemoryIO::new()),
            ":memory:",
            crate::OpenOptions::new(Arc::new(
                crate::dialect::cannot_parse::DialectThatCannotParse,
            ))
            .db_opts(DatabaseOpts::new().with_encryption(true))
            .encryption(crate::EncryptionOpts {
                cipher: "aegis256".into(),
                hexkey: "01".repeat(32),
            }),
        )
        .unwrap();
        let first = db
            .connect(
                ConnectOpts::new(crate::SessionRole::Superuser).with_encryption_key(Some(key(1))),
            )
            .unwrap();
        let second = db
            .connect(
                ConnectOpts::new(crate::SessionRole::Superuser).with_encryption_key(Some(key(1))),
            )
            .unwrap();
        (db, first, second)
    }

    fn key(byte: u8) -> EncryptionKey {
        EncryptionKey::new_256([byte; 32])
    }

    fn race(
        first: impl FnOnce() -> bool + Send + 'static,
        second: impl FnOnce() -> bool + Send + 'static,
    ) -> [bool; 2] {
        let first = thread::spawn(first);
        let second = thread::spawn(second);
        [first.join().unwrap(), second.join().unwrap()]
    }

    fn assert_single_binding(db: &Arc<Database>, cipher: CipherMode, winner: u8) {
        let valid = db
            .connect(
                ConnectOpts::new(crate::SessionRole::Superuser)
                    .with_encryption_key(Some(key(winner))),
            )
            .unwrap();
        assert_eq!(valid.get_encryption_cipher_mode(), Some(cipher));
        // A connection without a key is locked.
        assert!(db
            .connect(ConnectOpts::new(crate::SessionRole::Superuser))
            .unwrap()
            .is_locked());
        assert!(db
            .connect(
                ConnectOpts::new(crate::SessionRole::Superuser)
                    .with_encryption_key(Some(key(3 - winner)))
            )
            .is_err());
    }

    fn seeded(name: &'static str, body: impl Fn() + Send + Sync + 'static) {
        let iterations = if std::env::var("ENCRYPTION_TEST_FULL").as_deref() == Ok("1") {
            256
        } else {
            8
        };
        let mut config = shuttle::Config::default();
        config.stack_size = 1024 * 1024;
        config.max_steps = shuttle::MaxSteps::FailAfter(10_000);
        let scheduler = EncryptionScheduler {
            inner: shuttle::scheduler::RandomScheduler::new(iterations),
        };
        let executions = shuttle::Runner::new(scheduler, config).run(body);
        assert_eq!(executions, iterations);
        eprintln!("encryption {name}: {executions} complete executions");
    }

    /// Runs the test's root thread alone and lets other threads interleave
    /// at labelled shared-state accesses.
    struct EncryptionScheduler<S> {
        inner: S,
    }

    impl<S: shuttle::scheduler::Scheduler> shuttle::scheduler::Scheduler for EncryptionScheduler<S> {
        fn new_execution(&mut self) -> Option<shuttle::scheduler::Schedule> {
            self.inner.new_execution()
        }

        fn next_task(
            &mut self,
            runnable: &[&shuttle::scheduler::Task],
            current: Option<shuttle::scheduler::TaskId>,
            yielding: bool,
        ) -> Option<shuttle::scheduler::TaskId> {
            if let Some(root) = runnable.iter().find(|task| usize::from(task.id()) == 0) {
                return self.inner.next_task(&[root], current, yielding);
            }
            if let Some(current) = current {
                let shared = shuttle::current::get_label_for_task::<
                    crate::sync::EncryptionSchedulePoint,
                >(current)
                .is_some_and(|point| point.0);
                if !shared {
                    if let Some(task) = runnable.iter().find(|task| task.id() == current) {
                        return self.inner.next_task(&[task], Some(current), yielding);
                    }
                }
            }
            self.inner.next_task(runnable, current, yielding)
        }

        fn next_u64(&mut self) -> u64 {
            self.inner.next_u64()
        }
    }
}
