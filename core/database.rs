//! The [`Database`] object and everything needed to open one: open-time
//! options, the async open state machine, the process-wide registry that
//! keeps a single `Database` per file, and the per-connection catalog of
//! attached databases.

use crate::ast;
use crate::connection_hooks::{ConnectionContext, ConnectionHooks};
use crate::namespace::NamespaceId;
use crate::schema::load::{load_steps, SchemaInstall, SchemaLoader, StepsFor};
use crate::security::roles::{RoleId, SessionRole};
use crate::types::IOResultOr;
use crate::util::IOExt;
#[cfg(feature = "io_memory_yield")]
use crate::MemoryYieldIO;
#[cfg(all(feature = "fs", target_os = "linux", feature = "io_uring", not(miri)))]
use crate::UringIO;
#[cfg(all(
    feature = "fs",
    target_os = "windows",
    feature = "experimental_win_iocp",
    not(miri)
))]
use crate::WindowsIOCP;
use crate::{
    alloc, bail_corrupt_error,
    busy::BusyHandler,
    ext,
    incremental::view::TransactionChanges,
    io, io_error, io_yield_one, mvcc,
    progress::ProgressHandler,
    return_if_io,
    schema::{self, Schema},
    stats::{refresh_analyze_stats, refresh_analyze_stats_nonblock, RefreshAnalyzeStatsState},
    storage::{
        self,
        checksum::CHECKSUM_REQUIRED_RESERVED_BYTES,
        database::IOContext,
        encryption::{EncryptionContext, SQLITE_HEADER, TURSO_HEADER_PREFIX},
        journal_mode,
        page_cache::PageCache,
        page_transform::PageTransform,
        pager::{self, AutoVacuumMode, HeaderRef, HeaderRefMut, SharedPagerState},
        sqlite3_ondisk::{DatabaseHeader, PageSize, RawVersion, TextEncoding, Version},
    },
    sync::{
        self,
        atomic::{
            AtomicBool, AtomicI32, AtomicI64, AtomicIsize, AtomicU32, AtomicU64, AtomicU8,
            AtomicUsize, Ordering,
        },
        Arc, LazyLock, Mutex, RwLock, Weak,
    },
    turso_assert, turso_assert_greater_than_or_equal,
    types::{self, IOCompletions},
    vdbe::metrics::ConnectionMetrics,
    AtomicSyncMode, AtomicTempStore, AtomicTransactionState, Buffer, BufferPool, CipherMode,
    Completion, CompletionError, Connection, DatabaseStorage, Dialect, EncryptionKey, IOResult,
    InternalVirtualTable, LimboError, MemoryIO, MvStore, OpenFlags, PageCodec, PageCodecId,
    PageRef, Pager, PlatformIO, Result, SymbolTable, SyncMode, SyscallIO, TempStore,
    TransactionState, VirtualTable, Wal, WalAutoActions, WalFile, WalFileShared, IO,
};
use arc_swap::{ArcSwap, ArcSwapOption};
use rustc_hash::{FxHashMap as HashMap, FxHashSet as HashSet};
use std::any::Any;
#[cfg(host_shared_wal)]
use std::path::Path;
use std::sync::OnceLock;
use std::{fmt, ops::Deref};
#[cfg(feature = "fs")]
use storage::database::DatabaseFile;
#[cfg(host_shared_wal)]
use storage::shared_wal_coordination::MappedSharedWalCoordination;
use tracing::{instrument, Level};

/// Configuration for database features
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DatabaseOpts {
    pub enable_views: bool,
    pub enable_custom_types: bool,
    pub enable_encryption: bool,
    pub enable_index_method: bool,
    pub enable_autovacuum: bool,
    pub enable_vacuum: bool,
    pub enable_attach: bool,
    pub enable_multiprocess_wal: bool,
    pub enable_without_rowid: bool,
    /// Open the database in MVCC mode. A database that is not in MVCC mode
    /// yet has its journal mode switched during open; read-only opens cannot
    /// write the conversion and keep the current mode.
    pub enable_mvcc: bool,
    pub enable_experimental_mvcc_passive_checkpoint: bool,
    pub unsafe_testing: bool,
    pub(crate) enable_load_extension: bool,
}

impl DatabaseOpts {
    pub fn new() -> Self {
        Self::default()
    }

    #[cfg(feature = "cli_only")]
    pub fn turso_cli(mut self) -> Self {
        self.enable_load_extension = true;
        self
    }

    pub fn with_views(mut self, enable: bool) -> Self {
        self.enable_views = enable;
        self
    }

    pub fn with_custom_types(mut self, enable: bool) -> Self {
        self.enable_custom_types = enable;
        self
    }

    pub fn with_encryption(mut self, enable: bool) -> Self {
        self.enable_encryption = enable;
        self
    }

    pub fn with_index_method(mut self, enable: bool) -> Self {
        self.enable_index_method = enable;
        self
    }

    pub fn with_autovacuum(mut self, enable: bool) -> Self {
        self.enable_autovacuum = enable;
        self
    }

    pub fn with_vacuum(mut self, enable: bool) -> Self {
        self.enable_vacuum = enable;
        self
    }

    pub fn with_mvcc(mut self, enable: bool) -> Self {
        self.enable_mvcc = enable;
        self
    }

    pub fn with_experimental_mvcc_passive_checkpoint(mut self, enable: bool) -> Self {
        self.enable_experimental_mvcc_passive_checkpoint = enable;
        self
    }

    pub fn with_attach(mut self, enable: bool) -> Self {
        self.enable_attach = enable;
        self
    }

    pub fn with_multiprocess_wal(mut self, enable: bool) -> Self {
        self.enable_multiprocess_wal = enable;
        self
    }

    pub fn with_without_rowid(mut self, enable: bool) -> Self {
        self.enable_without_rowid = enable;
        self
    }

    pub fn with_unsafe_testing(mut self, enable: bool) -> Self {
        self.unsafe_testing = enable;
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SharedWalCoordinationOpenTelemetryMode {
    Exclusive,
    MultiProcess,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SharedWalOpenTelemetry {
    pub loaded_from_disk_scan: bool,
    pub reopened_max_frame: u64,
    pub reopened_nbackfills: u64,
    pub reopened_checkpoint_seq: u32,
    pub coordination_open_mode: Option<SharedWalCoordinationOpenTelemetryMode>,
    pub sanitized_backfill_proof_on_open: bool,
}

#[cfg(feature = "simulator")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SharedWalTestingSnapshot {
    pub max_frame: u64,
    pub nbackfills: u64,
    pub checkpoint_seq: u32,
    pub frame_index_overflowed: bool,
}

#[derive(Clone, Debug, Default)]
pub struct EncryptionOpts {
    pub cipher: String,
    pub hexkey: String,
}

impl EncryptionOpts {
    pub fn new() -> Self {
        Self::default()
    }

    /// Checks that the cipher name is known, that the key is valid hex, and that the key has the
    /// size that the cipher needs. It does not check the key against a database.
    ///
    /// The open functions of [`Database`] do this check before they open or create the database
    /// file, so that invalid options do not leave a new, empty file. A caller that opens the file
    /// itself and then gives the storage to [`Database::open_async`] must call it first.
    pub fn validate(&self) -> Result<()> {
        self.parse().map(|_| ())
    }

    /// Parses the cipher name and the hex key, and checks that the key has the size that the
    /// cipher needs. It does not check the key against a database.
    pub(crate) fn parse(&self) -> Result<(CipherMode, EncryptionKey)> {
        let cipher = CipherMode::try_from(self.cipher.as_str())?;
        let key = EncryptionKey::from_hex_string(&self.hexkey)?;
        cipher.check_key_size(&key)?;
        Ok((cipher, key))
    }
}

#[derive(Clone, Debug, Default)]
pub struct DatabaseAllocators<
    M: alloc::ConcurrentAllocator = alloc::DynAllocator,
    F: alloc::ConcurrentAllocator = alloc::DynAllocator,
    S: alloc::ConcurrentAllocator = alloc::DynAllocator,
> {
    pub mv_store: M,
    pub fts: F,
    /// Allocator for these values of statements:
    ///
    /// - The state of each statement.
    /// - The program builders of statements, blob handles, nested trigger
    ///   programs and the maintenance of materialized views, and the builder
    ///   that plans the query of a materialized view. The builders of foreign
    ///   key action programs do not come from this allocator.
    /// - The statement that executes a nested trigger or foreign key action
    ///   program.
    ///
    /// The code of nested programs recurses one time for each level of
    /// nesting, so it keeps its values in the heap and not on the stack. The
    /// memory in the vectors of the builders and the states, for example the
    /// registers and the cursors, does not come from this allocator.
    pub statement: S,
}

/// Options for opening a [`Database`].
///
/// Mirrors the `std::fs::OpenOptions` idiom: configure, then open.
///
/// ```ignore
/// let db = Database::open(
///     io,
///     "app.db",
///     OpenOptions::new(Arc::new(SqliteDialect)).flags(OpenFlags::ReadOnly),
/// )?;
/// ```
#[derive(Clone)]
pub struct OpenOptions {
    /// Pre-opened database storage for the file at the database path.
    storage: Option<Arc<dyn DatabaseStorage>>,
    /// WAL file path override. Defaults to `"{path}-wal"`. Only honored by
    /// [`Database::do_open`]/[`Database::do_open_async`]; the registry-aware
    /// [`Database::open`]/[`Database::open_async`] reject it, because the
    /// process-wide registry keys on the default WAL for a path.
    wal_path: Option<String>,
    flags: OpenFlags,
    db_opts: DatabaseOpts,
    pub native_extensions: crate::native_ext::NativeExtensions,
    encryption: Option<EncryptionOpts>,
    page_size: Option<PageSize>,
    page_codec: Option<Arc<dyn PageCodec>>,
    durable_storage: Option<Arc<dyn crate::mvcc::persistent_storage::DurableStorage>>,
    allocators: DatabaseAllocators,
    /// SQL dialect the database is opened with. The dialect is fixed at open
    /// time and shared by every user of the registered instance; a registry
    /// hit with a different dialect is an error.
    dialect: Arc<dyn Dialect>,
}

impl OpenOptions {
    /// The dialect has no default: it is fixed at open time and shared by
    /// every user of the instance, so the caller must choose it explicitly.
    pub fn new(dialect: Arc<dyn Dialect>) -> Self {
        let options = Self {
            storage: None,
            wal_path: None,
            flags: OpenFlags::default(),
            db_opts: DatabaseOpts::default(),
            native_extensions: crate::native_ext::NativeExtensions::default(),
            encryption: None,
            page_size: None,
            page_codec: None,
            durable_storage: None,
            allocators: DatabaseAllocators::default(),
            dialect: dialect.clone(),
        };
        dialect.register_native_extensions(options)
    }

    pub fn storage(mut self, storage: Arc<dyn DatabaseStorage>) -> Self {
        self.storage = Some(storage);
        self
    }

    /// Override the WAL file path (defaults to `"{path}-wal"`). Only honored
    /// by [`Database::do_open`]/[`Database::do_open_async`]; passing it to the
    /// registry-aware entry points is an error.
    pub fn wal_path(mut self, wal_path: impl Into<String>) -> Self {
        self.wal_path = Some(wal_path.into());
        self
    }

    pub fn flags(mut self, flags: OpenFlags) -> Self {
        self.flags = flags;
        self
    }

    pub fn db_opts(mut self, db_opts: DatabaseOpts) -> Self {
        self.db_opts = db_opts;
        self
    }

    pub fn encryption(mut self, encryption: impl Into<Option<EncryptionOpts>>) -> Self {
        self.encryption = encryption.into();
        self
    }

    /// Select the page size for a new database. Opening an existing or cached
    /// database fails if its page size differs from this value.
    /// An encrypted database's page size cannot change after open.
    pub fn page_size(mut self, page_size: PageSize) -> Self {
        self.page_size = Some(page_size);
        self
    }

    pub fn page_codec(mut self, page_codec: impl Into<Option<Arc<dyn PageCodec>>>) -> Self {
        self.page_codec = page_codec.into();
        self
    }

    pub fn durable_storage(
        mut self,
        durable_storage: impl Into<Option<Arc<dyn crate::mvcc::persistent_storage::DurableStorage>>>,
    ) -> Self {
        self.durable_storage = durable_storage.into();
        self
    }

    pub fn allocators(mut self, allocators: DatabaseAllocators) -> Self {
        self.allocators = allocators;
        self
    }

    /// Checks that the options agree with each other. The open functions of
    /// [`Database`] call it before they open or create the database file.
    fn validate(&self) -> Result<()> {
        if self.page_codec.is_some() && self.db_opts.enable_multiprocess_wal {
            return Err(LimboError::InvalidArgument(
                "external page codecs are not supported with experimental multiprocess WAL"
                    .to_string(),
            ));
        }
        if self.encryption.is_some() && self.page_codec.is_some() {
            return Err(LimboError::InvalidArgument(
                "built-in encryption cannot be combined with an external page codec".to_string(),
            ));
        }
        if let Some(encryption) = &self.encryption {
            Database::validate_encryption_opts(&self.db_opts, encryption)?;
        }
        Ok(())
    }
}

/// Returns true for in memory databases (i.e. databases backed by MemoryIO)
///
/// Turso treats every path with the `:memory:` prefix as a named
/// in-memory database.
pub fn is_memory_like(path: &str) -> bool {
    path.starts_with(":memory:") || path.starts_with("file::memory:") || path.is_empty()
}

/// Creates a read completion for a read of page 1 that fails on a short read.
/// The header is always on page 1, so this function hardcodes that page index.
fn new_header_read_completion(buf: Arc<Buffer>) -> Completion {
    let expected = buf.len();
    Completion::new_read(buf, move |res| {
        let Ok((_buf, bytes_read)) = res else {
            return None; // IO error already captured in completion
        };
        if (bytes_read as usize) < expected {
            tracing::error!(
                "short read on database header: expected {expected} bytes, got {bytes_read}"
            );
            return Some(CompletionError::ShortRead {
                page_idx: 1, // header is on page 1
                expected,
                actual: bytes_read as usize,
            });
        }
        None
    })
}

/// Phase tracking for async database opening
#[derive(Default, Debug, PartialEq, Eq)]
pub enum OpenDbAsyncPhase {
    #[default]
    Init,
    /// Reads the header of an existing database that is opened without a key
    /// while the encryption feature is on. The header of an encrypted
    /// database stops the open here: the database is locked, and the other
    /// phases run when a key unlocks it.
    CheckingEncryption,
    /// Drives `Database::header_validation` (header validation + WAL recovery)
    /// as a sub state machine so WAL recovery on open does not block.
    ValidatingHeader,
    ReadingHeader,
    LoadingSchema,
    BootstrapMvStore,
    /// Runs the load steps that `Schema::make_from_btree` does not do:
    /// reading the names of the namespaces and the dialect's own schema
    /// state. Runs after MVCC bootstrap, because before it an MVCC database
    /// has no table roots and has not replayed its logical log, and recovery
    /// rebuilds the schema from the schema rows.
    RunningLoadSteps,
    Done,
}

/// Result of [`Database::read_db_header_buf`].
pub(crate) enum DbHeaderRead {
    /// The full 512-byte header was read.
    Full(Arc<Buffer>),
    /// The file is shorter than the header. Only the first `len` bytes of
    /// `buf` came from the file, and `err` is the short-read error.
    Short {
        buf: Arc<Buffer>,
        len: usize,
        err: CompletionError,
    },
}

impl DbHeaderRead {
    /// The bytes that actually came from the file.
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Full(buf) => buf.as_slice(),
            Self::Short { buf, len, .. } => &buf.as_slice()[..*len],
        }
    }

    /// The short-read error, if the file is shorter than the header.
    fn short_read(&self) -> Option<CompletionError> {
        match self {
            Self::Full(_) => None,
            Self::Short { err, .. } => Some(*err),
        }
    }
}

/// Sub state machine for [`Database::read_db_header_buf`], the non-blocking
/// read of the 512-byte database header. Not an open phase: it is driven
/// from connect-time pager init ([`Database::_init`]), which
/// runs outside the open state machine.
#[derive(Default)]
pub(crate) enum DbHeaderReadState {
    #[default]
    Start,
    Reading {
        buf: Arc<Buffer>,
        completion: Completion,
        /// The number of bytes that the read got from the file. It is set
        /// when the read completes.
        bytes_read: Arc<AtomicUsize>,
    },
}

/// Resumable pager initialization for opens, connections, and attachments.
/// Reads the page layout and authenticates encryption before building the pager.
/// A read transaction then protects the page-1 read used to determine the
/// autovacuum mode. Each I/O read can yield without blocking.
pub(crate) enum InitState {
    /// Verifies credentials and reads page 1 on cold opens to authenticate its layout.
    AuthenticateHeader(HeaderAuthenticationState),
    /// Pager built and read-tx open; reading page 1 for the autovacuum mode.
    ReadPage1 { pager: Box<Pager> },
}

impl Default for InitState {
    fn default() -> Self {
        Self::AuthenticateHeader(HeaderAuthenticationState::default())
    }
}

impl InitState {
    pub(crate) fn cancel(&mut self) {
        if let Self::ReadPage1 { pager, .. } = self {
            pager.end_read_tx();
        }
        *self = Self::default();
    }
}

pub(crate) enum HeaderAuthenticationState {
    ReadHeader(DbHeaderReadState),
    ReadPage1 {
        database: Arc<SharedPagerState>,
        buf: Arc<Buffer>,
        completion: Completion,
        io_ctx: IOContext,
    },
}

impl Default for HeaderAuthenticationState {
    fn default() -> Self {
        Self::ReadHeader(DbHeaderReadState::default())
    }
}

pub(crate) struct AuthenticatedHeader {
    database: Arc<SharedPagerState>,
    /// The database encryption that the header was authenticated for.
    cipher: CipherMode,
    page_size: PageSize,
    reserved_space: Option<u8>,
    io_ctx: IOContext,
}

impl AuthenticatedHeader {
    pub(crate) fn into_parts(
        self,
        database: &Arc<SharedPagerState>,
    ) -> Result<(PageSize, Option<u8>, IOContext)> {
        if !Arc::ptr_eq(&self.database, database) {
            return Err(LimboError::InvalidArgument(
                "authenticated header belongs to another database".into(),
            ));
        }
        database.check_authenticated_cipher(self.cipher)?;
        Ok((self.page_size, self.reserved_space, self.io_ctx))
    }
}

/// Sub state machine for [`Database::header_validation`], driven from
/// [`OpenDbAsyncPhase::ValidatingHeader`]. Keeps WAL recovery on open
/// non-blocking by yielding through its IO instead of `io.block`.
enum HeaderValidationState {
    Start {
        init: InitState,
    },
    /// Pager created; (re-entrant) header reads + validation. Holds the owned
    /// `Pager` because `set_wal` needs `&mut Pager`; it is `Arc`-wrapped only
    /// once validation completes. `is_readonly`/`log_exists` are captured in
    /// `Start` (before the autovacuum check may force ReadOnly) so re-entry
    /// observes the original values.
    Validate {
        pager: Box<Pager>,
        is_readonly: bool,
        log_exists: bool,
    },
    /// A modified header (e.g. Legacy→WAL conversion) must be written to disk
    /// before the WAL is attached. `completion` is the in-flight write.
    WriteHeader {
        pager: Box<Pager>,
        page: PageRef,
        open_mv_store: bool,
        completion: Option<Completion>,
    },
    /// Open/recover the shared WAL. On non-host builds `driver` drives the
    /// `OpenSharedWal` recovery scan; on host builds the WAL is produced
    /// synchronously (native, where `io.step` pumps).
    OpenWal {
        pager: Box<Pager>,
        open_mv_store: bool,
        driver: Option<storage::wal::OpenSharedWal>,
        /// Set once the WAL of an empty database file has been thrown away
        /// (see the orphan-WAL handling in [`Database::header_validation`]).
        /// The WAL is reopened after that, and the reopened WAL must come
        /// back empty, so this can only ever happen once per open.
        discarded_orphan_wal: bool,
    },
}

impl Default for HeaderValidationState {
    fn default() -> Self {
        Self::Start {
            init: InitState::default(),
        }
    }
}

/// How `Database::_connect` loads the connection's ANALYZE stats.
///
/// A new connection starts from a clone of the shared schema, which carries
/// no `sqlite_stat1` contents until some connection has loaded them, and the
/// planner uses those stats for its cost estimates. `_connect` therefore
/// refreshes them. The refresh is a `SELECT` over `sqlite_stat1`, and that
/// statement can have to wait: on page I/O, or on another transaction when
/// it speculatively reads a version whose writer is still preparing. Two
/// states exist because there are two kinds of caller for that wait:
///
/// - `Blocking`: the caller may block, so `_connect` runs the scan to
///   completion right here by pumping `io.step()`. This is the public
///   `connect` family for embedded users, where whatever the scan waits for
///   can make progress on its own, and the internal open-time and MVCC
///   bootstrap connections, for which the refresh is a no-op because the
///   database is not initialized yet.
/// - `Deferred`: the caller must not block, so `_connect` returns the bare
///   connection and the caller drives the same scan through
///   `refresh_analyze_stats_nonblock`, handing every wait to its own
///   scheduler. This is `connect_async`, for hosts that run every connection
///   cooperatively on one thread: there an explicit yield from the scan is a
///   request to run *other* connections, which `io.step()` can never satisfy,
///   so `Blocking` would spin forever.
///
/// Stats loading is never skipped outright; `Deferred` only moves it to the
/// caller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StatsRefresh {
    Blocking,
    Deferred,
}

/// Settings for a single connection, passed to [`Database::connect`] and
/// [`Database::connect_async`].
#[derive(Clone)]
pub struct ConnectOpts {
    role: SessionRole,
    encryption_key: Option<EncryptionKey>,
    page_codec: Option<Arc<dyn PageCodec>>,
}

impl ConnectOpts {
    /// Creates settings for a connection that runs as `role`, without
    /// encryption and without an external page codec.
    pub fn new(role: SessionRole) -> Self {
        Self {
            role,
            encryption_key: None,
            page_codec: None,
        }
    }

    /// Sets the key used to open an encrypted database. Use this when the key
    /// is known at connect time.
    pub fn with_encryption_key(mut self, encryption_key: Option<EncryptionKey>) -> Self {
        self.encryption_key = encryption_key;
        self
    }

    /// Sets the external page codec for this connection. The codec may
    /// contain sensitive key material, so it is installed only on the pager
    /// for this connection and is not cached on the shared `Database`.
    pub fn with_page_codec(mut self, page_codec: Arc<dyn PageCodec>) -> Self {
        self.page_codec = Some(page_codec);
        self
    }
}

/// Resumable state for [`Database::connect_async`]. Create one per
/// connect and pass it to every call until `IOResult::Done`.
/// Options from the first call remain in effect until completion.
/// Resuming it on another database returns an error without consuming the state.
#[derive(Default)]
pub struct ConnectAsyncState {
    /// The connection, once created; handed out when the stats refresh ends.
    conn: Option<Arc<Connection>>,
    /// The in-flight `sqlite_stat1` scan.
    refresh: RefreshAnalyzeStatsState,
    opts: Option<ConnectOpts>,
    /// The unlock of a locked database by a connection with a key.
    unlock: UnlockState,
    init: InitState,
    database: Option<Arc<Database>>,
}

impl ConnectAsyncState {
    pub fn new() -> Self {
        Self::default()
    }
}

impl Drop for ConnectAsyncState {
    fn drop(&mut self) {
        self.init.cancel();
    }
}

/// State machine for async database opening
pub struct OpenDbAsyncState {
    phase: OpenDbAsyncPhase,
    db: Option<Arc<Database>>,
    pager: Option<Arc<Pager>>,
    encryption_key: Option<EncryptionKey>,
    make_from_btree_state: schema::MakeFromBtreeState,
    /// The schema that the ReadingHeader and LoadingSchema phases load.
    loading_schema: Option<LoadingSchema>,
    /// An open with a key that found a locked database in the registry, and
    /// unlocks it before it returns it.
    registry_unlock: Option<RegistryUnlock>,
    /// Registry key for insertion (computed once at start)
    pub(crate) registry_key: Option<DatabaseKey>,
    /// The database being built, held across the ValidatingHeader phase yields
    /// before it is wrapped in an `Arc`.
    building_db: Option<Database>,
    /// The header read of `CheckingEncryption`, held across its yield.
    encryption_header: DbHeaderReadState,
    requested_page_size: Option<PageSize>,
    /// Sub state machine for `header_validation`, driven in ValidatingHeader.
    header_validation_state: HeaderValidationState,
    /// The dedicated bootstrap connection used by `BootstrapMvStore`, held
    /// across yields from `MvStore::bootstrap_nonblock`.
    mvcc_bootstrap_conn: Option<Arc<Connection>>,
    /// Sub state machine for `MvStore::bootstrap_nonblock`, driven in
    /// `BootstrapMvStore`.
    mvcc_bootstrap_state: mvcc::database::BootstrapState,
    /// The `PRAGMA journal_mode = 'mvcc'` statement that converts the database
    /// when `DatabaseOpts::with_mvcc` is set, held across yields.
    mvcc_convert_stmt: Option<crate::Statement>,
    /// The loader of `RunningLoadSteps`, held across yields.
    schema_loader: Option<SchemaLoader>,
    conn: Option<Arc<Connection>>,
}

impl Default for OpenDbAsyncState {
    fn default() -> Self {
        Self::new()
    }
}

impl OpenDbAsyncState {
    pub fn new() -> Self {
        Self {
            phase: OpenDbAsyncPhase::Init,
            db: None,
            pager: None,
            conn: None,
            encryption_key: None,
            make_from_btree_state: schema::MakeFromBtreeState::new(),
            loading_schema: None,
            registry_unlock: None,
            registry_key: None,
            building_db: None,
            encryption_header: DbHeaderReadState::default(),
            requested_page_size: None,
            header_validation_state: HeaderValidationState::default(),
            mvcc_bootstrap_conn: None,
            mvcc_bootstrap_state: mvcc::database::BootstrapState::default(),
            mvcc_convert_stmt: None,
            schema_loader: None,
        }
    }
}

impl Drop for OpenDbAsyncState {
    fn drop(&mut self) {
        if let HeaderValidationState::Start { init, .. } = &mut self.header_validation_state {
            init.cancel();
        }
        if let Some(registry_key) = self.registry_key.take() {
            let mut registry = DATABASE_MANAGER.lock();
            registry.remove(&registry_key);
        }
    }
}

impl OpenDbAsyncState {
    fn clear_open_resources(&mut self) {
        self.loading_schema = None;
        self.registry_unlock = None;
        self.make_from_btree_state = schema::MakeFromBtreeState::new();
        self.mvcc_convert_stmt = None;
        self.mvcc_bootstrap_state = mvcc::database::BootstrapState::default();
        self.schema_loader = None;
        self.mvcc_bootstrap_conn = None;
        self.conn = None;
        self.pager = None;
        self.db = None;
        self.building_db = None;
        self.encryption_header = DbHeaderReadState::default();
        self.encryption_key = None;
        if let HeaderValidationState::Start { init, .. } = &mut self.header_validation_state {
            init.cancel();
        }
        self.header_validation_state = HeaderValidationState::default();
    }

    /// The state of the open steps that unlock `db`, a database that an open
    /// without a key left locked. `key` decrypted page 1 of `db`.
    fn for_unlock(db: Arc<Database>, key: EncryptionKey) -> Self {
        let mut state = Self::new();
        state.phase = OpenDbAsyncPhase::ValidatingHeader;
        state.db = Some(db);
        state.encryption_key = Some(key);
        state
    }
}

/// The schema that the open steps load, from the ReadingHeader phase to the
/// end of the LoadingSchema phase.
enum LoadingSchema {
    /// An open holds the schema lock across I/O, so that the schema version
    /// and `make_from_btree` are atomic.
    Locked(sync::ArcMutexGuard<Arc<Schema>>),
    /// Other connections of the database exist while an unlock runs, so it
    /// does not hold the schema lock across I/O: it loads a copy and
    /// installs it at the end of the LoadingSchema phase.
    Copied(Arc<Schema>),
}

impl LoadingSchema {
    fn make_mut(&mut self) -> Result<&mut Schema> {
        let schema: &mut Arc<Schema> = match self {
            Self::Locked(guard) => guard,
            Self::Copied(schema) => schema,
        };
        Ok(Schema::try_make_mut(schema)?)
    }
}

/// An open with a key that found a locked database in the registry.
struct RegistryUnlock {
    db: Arc<Database>,
    key: EncryptionKey,
    unlock: UnlockState,
}

/// Resumable state of [`Database::unlock_nonblock`].
#[derive(Default)]
pub(crate) struct UnlockState {
    step: UnlockStep,
}

/// What [`Database::unlock_nonblock`] does while another caller runs the
/// open steps of the database.
#[derive(Clone, Copy)]
pub(crate) enum OtherUnlock {
    /// Waits until the other caller ends, as an open waits for another open
    /// of the same path. Opens and connects use it.
    Wait,
    /// Returns `LimboError::Busy`, as a statement does when another
    /// connection holds a lock. The other caller can be a statement that the
    /// host keeps and does not step, and a statement that waits for it never
    /// ends.
    Busy,
}

#[derive(Default)]
enum UnlockStep {
    /// Checks that the database is locked and that the key fits the cipher.
    #[default]
    Start,
    /// Checks the key against page 1, before anything changes.
    VerifyKey(HeaderAuthenticationState),
    /// Takes the right to run the open steps that the locked open did not
    /// run. While another caller runs them, it waits or returns busy (see
    /// [OtherUnlock]).
    Claim,
    /// Runs those steps. `open` comes before `claim`, so that a drop
    /// releases the connections and the pager of the steps before the claim
    /// undoes what they changed.
    RunOpenSteps {
        open: Box<OpenDbAsyncState>,
        claim: UnlockClaim,
    },
}

/// The right of one caller to run the open steps of a locked database.
/// Dropping it before [`UnlockClaim::finish`] undoes what the steps changed
/// in memory and makes the database locked again, so that a retry can run
/// them. Changes on disk stay: the steps make only the changes that an open
/// with the key makes, after the key decrypted page 1.
struct UnlockClaim {
    db: Arc<Database>,
    /// The schema of the database before the steps ran.
    schema: Arc<Schema>,
    finished: bool,
}

impl UnlockClaim {
    /// Marks the database open. The claim then undoes nothing when it drops.
    fn finish(&mut self) {
        let mut lock = self.db.open_lock.lock();
        turso_assert!(
            matches!(*lock, OpenLock::Unlocking { .. }),
            "only the claim of an unlock opens a locked database"
        );
        *lock = OpenLock::Open;
        self.finished = true;
    }
}

impl Drop for UnlockClaim {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        // The pagers of the steps are gone, so no pager uses the WAL state
        // or the MVCC store that the steps installed.
        self.db.mv_store.store(None);
        self.db.install_shared_wal(WalFileShared::new_noop());
        self.db.forced_read_only.store(false, Ordering::Release);
        self.db.replace_schema(self.schema.clone());
        let mut lock = self.db.open_lock.lock();
        let OpenLock::Unlocking { page_size } = *lock else {
            unreachable!("an unlock claim is released one time");
        };
        *lock = OpenLock::Locked { page_size };
    }
}

/// The result of [`Database::claim_unlock`].
enum UnlockClaimResult {
    /// The database is open: no step is left.
    Open,
    /// Another caller runs the steps now.
    Busy,
    Claimed(UnlockClaim),
}

/// How far the open of a database went. An open without a key stops after
/// it reads the header of an encrypted database: no key can check that
/// header yet. The open runs its other steps when a key unlocks the database.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OpenLock {
    /// The open ran all its steps.
    Open,
    /// The open stopped at the header of an encrypted database.
    /// `page_size` comes from that header, which is not authenticated.
    Locked { page_size: PageSize },
    /// A connection runs the steps that the open did not run.
    Unlocking { page_size: PageSize },
}

/// Per-path entry in the database registry.
pub(crate) enum RegistryEntry {
    /// Another caller is currently opening this database. Callers that see
    /// this should yield and retry later.
    Opening,
    /// The database has been opened and is (or was) live.
    Ready(Weak<Database>),
}

/// The database manager ensures that there is a single, shared
/// `Database` object per a database file. We need because it is not safe
/// to have multiple independent WAL files open because coordination
/// happens at process-level POSIX file advisory locks.
///
/// Uses parking_lot::Mutex instead of crate::sync::Mutex because this static
/// must persist across shuttle test iterations. Shuttle resets its execution
/// state between iterations, but static variables persist - using shuttle's
/// Mutex here would cause panics when the second iteration tries to lock a
/// mutex that belongs to a stale execution context.
/// Registry key for the process-wide database manager.
/// File-backed databases are keyed by their OS-level identity (dev, ino),
/// matching SQLite's inodeList approach. Shared in-memory databases use
/// their name as the key.
///
/// IMPORTANT: The mutex must only be held for brief HashMap operations, never
/// across I/O yields. Holding it across yields deadlocks single-threaded
/// event loops because the blocked thread
/// can never resume the coroutine that owns the lock.
///
/// Never drop an `Arc<Database>` while holding the mutex either: dropping the
/// last one runs `Database::drop`, which locks the mutex to remove the entry.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum DatabaseKey {
    File(io::FileId),
    SharedMemory(String),
}

#[allow(clippy::type_complexity)]
pub(crate) static DATABASE_MANAGER: LazyLock<
    Arc<parking_lot::Mutex<HashMap<DatabaseKey, RegistryEntry>>>,
> = LazyLock::new(|| Arc::new(parking_lot::Mutex::new(HashMap::default())));

#[cfg(feature = "simulator")]
pub fn clear_database_registry() {
    DATABASE_MANAGER.lock().clear();
}

#[cfg(test)]
pub(crate) fn remove_file_from_database_registry(path: &str) {
    let file_id = io::get_file_id(path).unwrap();
    DATABASE_MANAGER.lock().remove(&DatabaseKey::File(file_id));
}

/// The `Database` object contains per database file state that is shared
/// between multiple connections.
///
/// Do that `Database` object is cached and can be long lived. DO NOT store anything sensitive like
/// encryption key here.
pub struct Database<
    A: alloc::ConcurrentAllocator = alloc::DynAllocator,
    F: alloc::ConcurrentAllocator = alloc::DynAllocator,
> {
    pub(crate) mv_store: ArcSwapOption<mvcc::MvStore<mvcc::MvccClock, A>>,
    pub(crate) allocators: DatabaseAllocators<A, F>,
    pub(crate) schema: Arc<Mutex<Arc<Schema>>>,
    /// The ranks of the enum types of this database, shared by all of its
    /// schemas.
    pub(crate) enum_ranks: Arc<crate::type_ordering::EnumRanks>,
    pub db_file: Arc<dyn DatabaseStorage>,
    pub path: String,
    wal_path: String,
    pub io: Arc<dyn IO>,
    pub(crate) buffer_pool: Arc<BufferPool>,
    // Shared structures of a Database are the parts that are common to multiple threads that might
    // create DB connections.
    _shared_page_cache: Arc<RwLock<PageCache>>,

    /// Optional per-database MVCC durable storage override.
    ///
    /// When set, MVCC will use this implementation for logical-log durability
    /// (commit, sync, checkpoint thresholds, etc.) instead of the built-in storage.
    pub(crate) durable_storage: Option<Arc<dyn crate::mvcc::persistent_storage::DurableStorage>>,
    pub(crate) shared_wal: Arc<RwLock<WalFileShared>>,
    #[cfg(host_shared_wal)]
    shared_wal_coordination: OnceLock<Arc<MappedSharedWalCoordination>>,
    /// The flags that the caller gave to the open. Read the flags of the
    /// database with [Database::open_flags], which adds `forced_read_only`.
    open_flags: OpenFlags,
    /// True when the open found a database that uses autovacuum while the
    /// autovacuum feature is off. Such a database is opened read-only. An
    /// atomic, so that the open steps can run on a database that other
    /// threads can already use.
    forced_read_only: AtomicBool,
    // Use parking lot RwLock here and not `crate::sync::RwLock` because it relies on `data_ptr` and that is experimental
    // in std.
    pub builtin_syms: parking_lot::RwLock<SymbolTable>,
    /// SQL dialect this database runs under, interpreting `sqlite_schema`
    /// SQL rows. Passed explicitly by every open path, fixed at open time,
    /// and shared by all connections because the parsed [`Schema`] is
    /// shared per database.
    dialect: Arc<dyn Dialect>,
    pub(crate) opts: DatabaseOpts,
    /// The number of open connections that are not locked. The close of the
    /// last one checkpoints the WAL. A locked connection cannot checkpoint,
    /// so it does not count until it gets its key.
    pub(crate) n_connections: AtomicUsize,
    /// Process-unique id minted at construction. Unlike the `Arc`'s heap
    /// address, this can never repeat within a process, so detach/reattach
    /// and close/reopen produce distinguishable values.
    pub(crate) incarnation: u64,

    pager_state: Arc<SharedPagerState>,
    /// How far the open went. An open without the key of an encrypted
    /// database stops early, and the database is locked: its connections
    /// read and write nothing before a key unlocks it.
    open_lock: Mutex<OpenLock>,
    /// Key of this database's entry in `DATABASE_MANAGER`, set once the
    /// database is registered. `Drop` uses it to remove the entry.
    registry_key: OnceLock<DatabaseKey>,

    page_codec_id: Option<PageCodecId>,
}

// SAFETY: This needs to be audited for thread safety.
// See: https://github.com/tursodatabase/turso/issues/1552
crate::assert::assert_send_sync!(Database);

impl fmt::Debug for Database {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug_struct = f.debug_struct("Database");
        debug_struct
            .field("path", &self.path)
            .field("open_flags", &self.open_flags());

        // Database state information
        let db_state_value = if self.initialized() {
            "initialized"
        } else {
            "uninitialized"
        };
        debug_struct.field("db_state", &db_state_value);

        let mv_store_status = if self.get_mv_store().is_some() {
            "present"
        } else {
            "none"
        };
        debug_struct.field("mv_store", &mv_store_status);

        let init_lock_status = if self.pager_state.is_init_locked() {
            "locked"
        } else {
            "unlocked"
        };
        debug_struct.field("init_lock", &init_lock_status);

        let wal_status = match self.shared_wal.try_read() {
            Some(wal) if wal.metadata.enabled.load(Ordering::SeqCst) => "enabled",
            Some(_) => "disabled",
            None => "locked_for_write",
        };
        debug_struct.field("wal_state", &wal_status);

        // Page cache info (just basic stats, not full contents)
        let cache_info = match self._shared_page_cache.try_read() {
            Some(cache) => format!("( capacity {}, used: {} )", cache.capacity(), cache.len()),
            None => "locked".to_string(),
        };
        debug_struct.field("page_cache", &cache_info);

        debug_struct.field(
            "n_connections",
            &self
                .n_connections
                .load(crate::sync::atomic::Ordering::SeqCst),
        );
        debug_struct.finish()
    }
}

impl<A: alloc::ConcurrentAllocator, F: alloc::ConcurrentAllocator> Drop for Database<A, F> {
    fn drop(&mut self) {
        let Some(key) = self.registry_key.get() else {
            return;
        };
        let mut registry = DATABASE_MANAGER.lock();
        // Another open of the same file may have replaced the entry already.
        if matches!(registry.get(key), Some(RegistryEntry::Ready(weak)) if weak.strong_count() == 0)
        {
            registry.remove(key);
        }
    }
}

const CUSTOM_TYPES_REMOVED: &str =
    "the custom types flag is no longer supported: custom types were removed from SQLite mode. Remove the flag";

impl Database {
    /// Returns true if this database is backed by MemoryIO.
    pub fn is_in_memory_db(&self) -> bool {
        is_memory_like(&self.path)
    }

    /// Creates the database for the file at `path`. It uses `db_file` and
    /// `flags`, not `options.storage` and `options.flags`. The open functions
    /// unwrap the storage, and [`Database::open_async`] changes the lock mode
    /// of the flags for a multiprocess WAL.
    fn new(
        path: &str,
        io: &Arc<dyn IO>,
        db_file: Arc<dyn DatabaseStorage>,
        flags: OpenFlags,
        options: &OpenOptions,
        initial_page_size: PageSize,
    ) -> Result<Self> {
        let opts = options.db_opts;
        let dialect = options.dialect.clone();
        if opts.enable_custom_types && !dialect.requires_custom_types() {
            return Err(LimboError::InvalidArgument(
                CUSTOM_TYPES_REMOVED.to_string(),
            ));
        }
        let wal_path = options
            .wal_path
            .clone()
            .unwrap_or_else(|| format!("{path}-wal"));
        let path = path.to_string();
        let shared_wal = WalFileShared::new_noop();
        let mv_store = ArcSwapOption::empty();

        let db_size = db_file.size()?;

        let shared_page_cache = Arc::new(RwLock::new(PageCache::default()));
        let syms = SymbolTable::new();
        let arena_size = if std::env::var("TESTING").is_ok_and(|v| v.eq_ignore_ascii_case("true")) {
            BufferPool::TEST_ARENA_SIZE
        } else {
            BufferPool::DEFAULT_ARENA_SIZE
        };

        let encryption = options
            .encryption
            .as_ref()
            .map(EncryptionOpts::parse)
            .transpose()?;
        let encryption_cipher_mode = encryption.as_ref().map(|(cipher, _)| *cipher);

        let init_page_1 = if db_size == 0 {
            let default_page_1 =
                pager::default_page1_with_size(encryption_cipher_mode.as_ref(), initial_page_size);

            Some(default_page_1)
        } else {
            None
        };

        let enable_custom_types = opts.enable_custom_types || dialect.requires_custom_types();

        let enum_ranks = Arc::new(crate::type_ordering::EnumRanks::default());
        let db = Database {
            mv_store,
            allocators: options.allocators.clone(),
            path,
            wal_path,
            schema: Arc::new(Mutex::new(Arc::new({
                let mut schema = dialect.new_schema(enable_custom_types)?;
                schema.set_enum_ranks(Arc::clone(&enum_ranks));
                schema
            }))),
            enum_ranks,
            _shared_page_cache: shared_page_cache,
            shared_wal,
            #[cfg(host_shared_wal)]
            shared_wal_coordination: OnceLock::new(),
            db_file,
            builtin_syms: parking_lot::RwLock::new(syms),
            dialect,
            io: io.clone(),
            open_flags: flags,
            forced_read_only: AtomicBool::new(false),
            opts,
            buffer_pool: BufferPool::begin_init(io, arena_size),
            n_connections: AtomicUsize::new(0),
            incarnation: {
                // Deliberately std, not crate::sync: this static outlives a
                // shuttle test execution, and a shuttle-tracked atomic that
                // survives into the next execution corrupts shuttle's vector
                // clocks (task ids restart, the stale clock is longer than
                // the new task table, and clock bookkeeping underflows).
                // A plain std atomic is fine here: the counter only mints
                // process-unique ids and needs no ordering guarantees.
                static NEXT_DATABASE_INCARNATION: std::sync::atomic::AtomicU64 =
                    std::sync::atomic::AtomicU64::new(1);
                NEXT_DATABASE_INCARNATION.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            },

            pager_state: Arc::new(SharedPagerState::with_encryption(
                init_page_1,
                encryption_cipher_mode.unwrap_or(CipherMode::None),
                encryption.as_ref().map(|(_, key)| key),
            )?),
            open_lock: Mutex::new(OpenLock::Open),
            registry_key: OnceLock::new(),

            page_codec_id: options.page_codec.as_deref().map(PageCodec::codec_id),

            durable_storage: options.durable_storage.clone(),
        };

        db.register_global_builtin_extensions()
            .expect("unable to register global extensions");
        options.native_extensions.register(&db)?;
        Ok(db)
    }

    /// Deprecated convenience shim: prefer [`Database::open`] with
    /// [`OpenOptions`]. Equivalent to
    /// `Database::open(io, path, OpenOptions::new(dialect))`. Kept for existing
    /// callers; new code should not use it.
    #[cfg(feature = "fs")]
    pub fn open_file(
        io: Arc<dyn IO>,
        path: &str,
        dialect: Arc<dyn Dialect>,
    ) -> Result<Arc<Database>> {
        Self::open(io, path, OpenOptions::new(dialect))
    }

    /// Open or retrieve a shared named in-memory database.
    /// Multiple connections to the same `name` share a single `Database`,
    /// matching SQLite's `file:name?mode=memory&cache=shared` semantics.
    #[cfg(feature = "fs")]
    pub fn open_shared_memory(name: &str, dialect: Arc<dyn Dialect>) -> Result<Arc<Database>> {
        let key = DatabaseKey::SharedMemory(name.to_string());

        {
            let registry = DATABASE_MANAGER.lock();
            if let Some(RegistryEntry::Ready(weak)) = registry.get(&key) {
                if let Some(db) = weak.upgrade() {
                    drop(registry);
                    Self::check_registry_dialect(&db, dialect.as_ref())?;
                    return Ok(db);
                }
            }
        }
        // `:memory:` paths bypass DATABASE_MANAGER internally, so no deadlock.
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Self::open_file(io, ":memory:", dialect.clone())?;

        let mut registry = DATABASE_MANAGER.lock();
        if let Some(RegistryEntry::Ready(weak)) = registry.get(&key) {
            if let Some(existing) = weak.upgrade() {
                drop(registry);
                Self::check_registry_dialect(&existing, dialect.as_ref())?;
                return Ok(existing);
            }
        }
        db.registry_key
            .set(key.clone())
            .expect("database is registered once");
        registry.insert(key, RegistryEntry::Ready(Arc::downgrade(&db)));
        Ok(db)
    }

    #[cfg(feature = "fs")]
    #[cfg(host_shared_wal)]
    fn effective_open_flags_for_path(
        io: &Arc<dyn IO>,
        path: &str,
        flags: OpenFlags,
        opts: DatabaseOpts,
    ) -> Result<OpenFlags> {
        if !opts.enable_multiprocess_wal {
            return Ok(flags);
        }

        if is_memory_like(path) {
            return Err(LimboError::InvalidArgument(format!(
                "experimental multiprocess WAL is not supported for in-memory database path '{path}'"
            )));
        }
        if !io.supports_shared_wal_coordination() {
            return Err(LimboError::InvalidArgument(format!(
                "experimental multiprocess WAL is not supported by the active IO backend for '{path}'"
            )));
        }
        if !Self::path_allows_shared_wal_coordination(Path::new(path))? {
            return Err(LimboError::InvalidArgument(format!(
                "experimental multiprocess WAL is not supported on the filesystem backing '{path}'"
            )));
        }

        if !flags.contains(OpenFlags::ReadOnly) {
            return Ok(flags | OpenFlags::NoLock);
        }

        Ok(flags)
    }

    #[cfg(feature = "fs")]
    #[cfg(not(host_shared_wal))]
    fn effective_open_flags_for_path(
        _io: &Arc<dyn IO>,
        _path: &str,
        flags: OpenFlags,
        _opts: DatabaseOpts,
    ) -> Result<OpenFlags> {
        // On unsupported platforms, keep the flag as a no-op so generic
        // cross-platform helpers/tests can request multiprocess WAL without
        // breaking legacy single-process behavior.
        Ok(flags)
    }

    /// Checks the encryption options of a database that is not open yet: the opt-in first, and
    /// then the cipher and the key. Returns the cipher and the key that it parsed. VACUUM INTO
    /// uses it for its destination, so that both report the same error for the same options.
    pub(crate) fn validate_encryption_opts(
        db_opts: &DatabaseOpts,
        encryption: &EncryptionOpts,
    ) -> Result<(CipherMode, EncryptionKey)> {
        if !db_opts.enable_encryption {
            return Err(LimboError::InvalidArgument(
                "encryption is an opt in feature".into(),
            ));
        }
        // The open parses the cipher and the key only after it has opened the file. Check
        // them here, before the file is created, so that invalid options leave no empty file.
        encryption.parse()
    }

    #[cfg(feature = "fs")]
    #[cfg(host_shared_wal)]
    pub(crate) fn reject_live_multiprocess_wal_for_legacy_open(
        io: &Arc<dyn IO>,
        path: &str,
        wal_path: Option<&str>,
        opts: DatabaseOpts,
    ) -> Result<()> {
        if opts.enable_multiprocess_wal
            || is_memory_like(path)
            || !io.supports_shared_wal_coordination()
            || !Self::path_allows_shared_wal_coordination(Path::new(path))?
        {
            return Ok(());
        }

        // The coordination file is derived from the WAL path, so probe the
        // configured WAL (not a hard-coded `{path}-wal`) or a custom-WAL open
        // would check the wrong coordination file and miss a live authority.
        let wal_path = wal_path
            .map(str::to_owned)
            .unwrap_or_else(|| format!("{path}-wal"));
        let coordination_path = storage::wal::coordination_path_for_wal_path(&wal_path);
        let Some(authority) =
            MappedSharedWalCoordination::open_existing(io, Path::new(&coordination_path), 64)?
        else {
            return Ok(());
        };

        if matches!(
            authority.open_mode(),
            storage::shared_wal_coordination::SharedWalCoordinationOpenMode::MultiProcess
        ) {
            return Err(LimboError::LockingError(format!(
                "Failed opening database '{path}'. Database is already open with experimental multiprocess WAL in another process"
            )));
        }

        Ok(())
    }

    #[cfg(feature = "fs")]
    #[cfg(not(host_shared_wal))]
    pub(crate) fn reject_live_multiprocess_wal_for_legacy_open(
        _io: &Arc<dyn IO>,
        _path: &str,
        _wal_path: Option<&str>,
        _opts: DatabaseOpts,
    ) -> Result<()> {
        Ok(())
    }

    #[cfg(feature = "fs")]
    #[cfg(host_shared_wal)]
    fn reject_live_legacy_wal_for_multiprocess_open(
        io: &Arc<dyn IO>,
        path: &str,
        flags: OpenFlags,
        opts: DatabaseOpts,
    ) -> Result<()> {
        if !opts.enable_multiprocess_wal || flags.contains(OpenFlags::ReadOnly) {
            return Ok(());
        }

        let probe_flags = (flags | OpenFlags::Create) & !OpenFlags::NoLock & !OpenFlags::ReadOnly;
        match io.open_file(path, probe_flags, true) {
            Ok(_probe_file) => Ok(()),
            Err(LimboError::LockingError(_)) => Err(LimboError::LockingError(format!(
                "Failed opening database '{path}'. Database is already open without experimental multiprocess WAL in another process"
            ))),
            Err(err) => Err(err),
        }
    }

    #[cfg(feature = "fs")]
    #[cfg(not(host_shared_wal))]
    fn reject_live_legacy_wal_for_multiprocess_open(
        _io: &Arc<dyn IO>,
        _path: &str,
        _flags: OpenFlags,
        _opts: DatabaseOpts,
    ) -> Result<()> {
        Ok(())
    }

    /// Check that a registry hit was opened with the dialect the caller
    /// requested. The dialect is fixed at open time and shared by every
    /// user of the registered instance, so a mismatch is an error rather
    /// than a silent share.
    fn check_registry_dialect(db: &Database, requested: &dyn Dialect) -> Result<()> {
        let requested_name = requested.name();
        if db.dialect.name() != requested_name {
            return Err(LimboError::InvalidArgument(format!(
                "database is already open with dialect '{}'; requested '{}'",
                db.dialect.name(),
                requested_name
            )));
        }
        Ok(())
    }

    /// Look up a database in the process-wide registry by file identity.
    /// Returns the cached Database if found, with encryption validation.
    /// This avoids opening a file (and acquiring a file lock) when the
    /// database is already open in this process.
    fn lookup_in_registry(path: &str, options: &OpenOptions) -> Result<Option<Arc<Database>>> {
        if is_memory_like(path) {
            return Ok(None);
        }
        let file_id = match io::get_file_id(path) {
            Ok(id) => id,
            Err(_) => return Ok(None), // file doesn't exist yet
        };
        let key = DatabaseKey::File(file_id);
        let registry = DATABASE_MANAGER.lock();
        let db = match registry.get(&key) {
            Some(RegistryEntry::Ready(weak)) => match weak.upgrade() {
                Some(db) => db,
                None => return Ok(None),
            },
            _ => return Ok(None),
        };
        drop(registry);

        let unlock_key = db.validate_encryption_options(options)?;
        db.validate_page_codec(options.page_codec.as_deref())?;

        Self::check_registry_dialect(&db, options.dialect.as_ref())?;
        if let Some(key) = unlock_key {
            let mut unlock = UnlockState::default();
            db.io
                .block(|| db.unlock_nonblock(&mut unlock, &key, OtherUnlock::Wait))?;
        }
        db.validate_requested_page_size(options.page_size)?;

        Ok(Some(db))
    }

    /// Checks the encryption options of an open that found this database in
    /// the registry. Only an open that turns on the encryption feature gets an
    /// encrypted database without a key, and its connections are locked until
    /// they give the key.
    ///
    /// Returns the key of the options when the database is locked: the open
    /// must unlock the database with it (see [`Database::unlock_nonblock`]).
    fn validate_encryption_options(&self, options: &OpenOptions) -> Result<Option<EncryptionKey>> {
        match options.encryption.as_ref() {
            Some(encryption) => {
                if self.page_codec_id.is_some() {
                    return Err(LimboError::InvalidArgument(
                        "built-in encryption cannot be combined with an external page codec"
                            .to_string(),
                    ));
                }
                // The caller's opt-in was checked before the registry lookup. A plaintext
                // database refuses every key, so name that cause before the opt-in of the
                // open database.
                let current = self.pager_state.encryption_cipher();
                if current == CipherMode::None {
                    return Err(LimboError::InvalidArgument(
                        "database is already open without encryption".into(),
                    ));
                }
                if !self.opts.enable_encryption {
                    return Err(LimboError::InvalidArgument(
                        "encryption is an opt in feature".to_string(),
                    ));
                }
                let cipher = CipherMode::try_from(encryption.cipher.as_str())?;
                let key = EncryptionKey::from_hex_string(&encryption.hexkey)?;
                if current != cipher {
                    return Err(LimboError::InvalidArgument(
                        "encryption cipher does not match the database".into(),
                    ));
                }
                if self.is_locked() {
                    return Ok(Some(key));
                }
                self.pager_state.verify_encryption_key(&key)?;
                Ok(None)
            }
            None if self.pager_state.encryption_cipher() != CipherMode::None
                && !options.db_opts.enable_encryption =>
            {
                Err(LimboError::InvalidArgument(
                    "encrypted database requires an encryption key".to_string(),
                ))
            }
            None => Ok(None),
        }
    }

    fn validate_page_codec(&self, page_codec: Option<&dyn PageCodec>) -> Result<()> {
        match (self.page_codec_id, page_codec) {
            (Some(_), None) => Err(LimboError::InvalidArgument(
                "Database was opened with an external page codec; reopen with a page codec"
                    .to_string(),
            )),
            (None, Some(_)) => Err(LimboError::InvalidArgument(
                "Database is already open without an external page codec".to_string(),
            )),
            (Some(expected), Some(codec)) if expected != codec.codec_id() => {
                Err(LimboError::InvalidArgument(
                    "page codec identity does not match the existing database".to_string(),
                ))
            }
            _ => Ok(()),
        }
    }

    /// Deprecated convenience shim: prefer [`Database::open`] with
    /// [`OpenOptions`]. Equivalent to `Database::open(io, path,
    /// OpenOptions::new(dialect).flags(flags).db_opts(opts).encryption(enc))`.
    /// Kept for existing callers; new code should not use it.
    #[cfg(feature = "fs")]
    pub fn open_file_with_flags(
        io: Arc<dyn IO>,
        path: &str,
        flags: OpenFlags,
        opts: DatabaseOpts,
        encryption_opts: Option<EncryptionOpts>,
        dialect: Arc<dyn Dialect>,
    ) -> Result<Arc<Database>> {
        Self::open(
            io,
            path,
            OpenOptions::new(dialect)
                .flags(flags)
                .db_opts(opts)
                .encryption(encryption_opts),
        )
    }

    /// Resolve `OpenOptions::storage` for a file-backed open when the caller
    /// did not supply pre-opened storage: optionally consult the registry, run
    /// the legacy/multiprocess WAL probes, open the file, and fill in
    /// `options.storage` and the effective flags in place. Returns `Some(db)`
    /// when a registry hit short-circuits the open (only possible when
    /// `use_registry` is set).
    #[cfg(feature = "fs")]
    fn resolve_default_storage(
        io: &Arc<dyn IO>,
        path: &str,
        options: &mut OpenOptions,
        use_registry: bool,
    ) -> Result<Option<Arc<Database>>> {
        // Check the registry before opening the file to avoid acquiring a file
        // lock that would conflict with an already-open Database in this process.
        if use_registry {
            if let Some(db) = Self::lookup_in_registry(path, options)? {
                if options.durable_storage.is_some() && db.durable_storage.is_none() {
                    return Err(LimboError::InvalidArgument(
                        "database already open without custom durable storage; \
                         close the existing instance before reopening with a custom DurableStorage"
                            .to_string(),
                    ));
                }
                return Ok(Some(db));
            }
        }
        // Mixed legacy/multiprocess opens are incompatible, but the two modes
        // advertise themselves through different lock domains (`.tshm` vs DB
        // file lock). We therefore probe both directions around the actual file
        // open to narrow the TOCTOU window:
        //
        // 1. legacy open rejects an already-live multiprocess authority
        Self::reject_live_multiprocess_wal_for_legacy_open(
            io,
            path,
            options.wal_path.as_deref(),
            options.db_opts,
        )?;
        let effective_flags =
            Self::effective_open_flags_for_path(io, path, options.flags, options.db_opts)?;

        // 2. multiprocess open rejects an already-live legacy DB-file lock
        Self::reject_live_legacy_wal_for_multiprocess_open(
            io,
            path,
            options.flags,
            options.db_opts,
        )?;
        let file = io.open_file(path, effective_flags, true)?;

        // 3. legacy open re-checks after `open_file()` in case a multiprocess
        //    authority appeared between the initial probe and the actual open
        Self::reject_live_multiprocess_wal_for_legacy_open(
            io,
            path,
            options.wal_path.as_deref(),
            options.db_opts,
        )?;
        options.flags = effective_flags;
        options.storage = Some(Arc::new(DatabaseFile::new(file)));
        Ok(None)
    }

    #[cfg(not(feature = "fs"))]
    fn resolve_default_storage(
        _io: &Arc<dyn IO>,
        _path: &str,
        _options: &mut OpenOptions,
        _use_registry: bool,
    ) -> Result<Option<Arc<Database>>> {
        Err(LimboError::InvalidArgument(
            "OpenOptions::storage is required to open a database without the `fs` feature"
                .to_string(),
        ))
    }

    /// The registry-aware entry points reject a custom WAL path: the
    /// process-wide registry keys on the default WAL, so an instance reading a
    /// nonstandard WAL must go through [`Database::do_open`]/
    /// [`Database::do_open_async`] instead.
    fn reject_wal_path_for_registry_open(options: &OpenOptions) -> Result<()> {
        if options.wal_path.is_some() {
            return Err(LimboError::InvalidArgument(
                "OpenOptions::wal_path is only supported by Database::do_open/do_open_async, \
                 which skip the process-wide registry; the registry keys on the default WAL path"
                    .to_string(),
            ));
        }
        Ok(())
    }

    /// Open a database with the given [`OpenOptions`].
    ///
    /// Drives the IO loop internally. When `OpenOptions::storage` is unset,
    /// opens the file at `path` (consulting the process-wide registry first).
    pub fn open(io: Arc<dyn IO>, path: &str, mut options: OpenOptions) -> Result<Arc<Database>> {
        // Reject before resolving default storage: a registry hit there would
        // otherwise return the cached default-WAL instance and silently ignore
        // the custom wal_path before open_async runs its own check.
        Self::reject_wal_path_for_registry_open(&options)?;
        options.validate()?;
        if options.storage.is_none() {
            if let Some(db) = Self::resolve_default_storage(&io, path, &mut options, true)? {
                return Ok(db);
            }
        }
        let mut state = OpenDbAsyncState::new();
        loop {
            match Self::open_async(&mut state, io.clone(), path, &options)? {
                IOResult::Done(db) => return Ok(db),
                IOResult::IO(io_completion) => {
                    io_completion.wait(&*io)?;
                }
            }
        }
    }

    /// IOResult-driven twin of [`Database::open`]: the caller drives the IO
    /// loop and passes `state` between calls. `OpenOptions::storage` must be
    /// set.
    ///
    /// This matters for the sync engine, which must yield on IO when the
    /// schema table spans multiple pages (potentially needing network IO to
    /// load them).
    ///
    /// Uses the database registry to ensure a single Database instance per
    /// file within a process; an `Opening` sentinel prevents concurrent opens
    /// of the same path without holding the mutex across I/O yields. Callers
    /// that need a second Database instance for one file (e.g. a copied or
    /// revert WAL) use [`Database::do_open_async`] with `OpenOptions::wal_path`;
    /// passing `wal_path` here is an error, because the registry keys on the
    /// default WAL path.
    pub fn open_async(
        state: &mut OpenDbAsyncState,
        io: Arc<dyn IO>,
        path: &str,
        options: &OpenOptions,
    ) -> IOResultOr<Arc<Database>> {
        Self::reject_wal_path_for_registry_open(options)?;
        options.validate()?;
        let Some(storage) = options.storage.clone() else {
            return Err(LimboError::InvalidArgument(
                "OpenOptions::storage is required for Database::open_async".to_string(),
            )
            .into());
        };
        // Re-derive lock-mode flags from opts: multiprocess WAL must open the
        // WAL file with NoLock or the second process fails to lock `-wal`.
        // Callers may hand us default flags on every poll, so this runs each
        // time; the rewrite is idempotent. The raw do_open_async path does not
        // do this — it is reserved for the registry-aware entry point.
        #[cfg(feature = "fs")]
        let flags = Self::effective_open_flags_for_path(&io, path, options.flags, options.db_opts)?;
        #[cfg(not(feature = "fs"))]
        let flags = options.flags;

        if state.registry_unlock.is_some() {
            return Self::continue_registry_unlock(state, &io, options);
        }

        // turso-sync-engine creates 2 databases with different names in the same IO if MemoryIO is used
        // in this case we need to bypass registry (as this is MemoryIO DB) but also preserve original distinction in names (e.g. :memory:-draft and :memory:-synced)
        // so, we bypass registry for all in memory dbs (i.e. db paths which starts with ":memory:")
        if matches!(state.phase, OpenDbAsyncPhase::Init) && !is_memory_like(path) {
            // Briefly lock the registry to check/reserve — never hold across I/O yields.
            let mut registry = DATABASE_MANAGER.lock();

            // Look up by file identity (dev, ino). If file doesn't exist
            // yet (CREATE mode), skip lookup — no cached entry is possible.
            if let Ok(file_id) = io.file_id(path) {
                let key = DatabaseKey::File(file_id);
                match registry.get(&key) {
                    Some(RegistryEntry::Ready(weak)) => {
                        if let Some(db) = weak.upgrade() {
                            drop(registry);
                            tracing::debug!("took database {path:?} from the registry");

                            let unlock_key = db.validate_encryption_options(options)?;
                            db.validate_page_codec(options.page_codec.as_deref())?;
                            Self::check_registry_dialect(&db, options.dialect.as_ref())?;
                            if let Some(key) = unlock_key {
                                state.registry_unlock = Some(RegistryUnlock {
                                    db,
                                    key,
                                    unlock: UnlockState::default(),
                                });
                                return Self::continue_registry_unlock(state, &io, options);
                            }
                            db.validate_requested_page_size(options.page_size)?;
                            return Ok(IOResult::Done(db));
                        }
                        // Weak ref expired — treat as absent, fall through to insert Opening.
                        registry.insert(key.clone(), RegistryEntry::Opening);
                    }
                    Some(RegistryEntry::Opening) => {
                        // Another caller is already opening this path. Yield so the
                        // event loop can make progress and we retry later.
                        return Ok(IOResult::IO(types::IOCompletions(
                            io::Completion::new_yield(),
                        )));
                    }
                    None => {
                        // Not in registry — mark as Opening and proceed.
                        registry.insert(key.clone(), RegistryEntry::Opening);
                    }
                }
                state.registry_key = Some(key);
            }
            // Lock is dropped here — the Opening sentinel prevents concurrent opens
            // of the same path without holding the mutex across yields.
        }

        state.requested_page_size = options.page_size;

        // Open the database (no registry lock held; never re-consults it).
        let result = Self::do_open_async_guarded(state, io.clone(), path, storage, flags, options);

        match &result {
            Ok(IOResult::Done(db)) => {
                // Register the opened database and remove the Opening sentinel.
                if let Some(registry_key) = state.registry_key.take() {
                    db.registry_key
                        .set(registry_key.clone())
                        .expect("database is registered once");
                    let mut registry = DATABASE_MANAGER.lock();
                    registry.insert(registry_key, RegistryEntry::Ready(Arc::downgrade(db)));
                }
            }
            Err(_) => {
                // On error, remove the Opening sentinel so other callers can proceed.
                if let Some(registry_key) = state.registry_key.take() {
                    let mut registry = DATABASE_MANAGER.lock();
                    registry.remove(&registry_key);
                }
            }
            Ok(IOResult::IO(_)) => {}
        }
        result
    }

    /// Drives the unlock of a locked database that a keyed open found in the
    /// registry, and returns the database when it is open.
    ///
    /// The I/O of the unlock goes through the IO of the database, which the
    /// open that registered it gave. When `io`, the IO of this open, is
    /// another object, the caller waits on `io` and does not run that I/O.
    /// So the unlock then waits on the IO of the database here, as
    /// `lookup_in_registry` does.
    fn continue_registry_unlock(
        state: &mut OpenDbAsyncState,
        io: &Arc<dyn IO>,
        options: &OpenOptions,
    ) -> IOResultOr<Arc<Database>> {
        let RegistryUnlock { db, key, unlock } = state
            .registry_unlock
            .as_mut()
            .expect("an unlock is in progress");
        let result = if Arc::ptr_eq(io, &db.io) {
            db.unlock_nonblock(unlock, key, OtherUnlock::Wait)
        } else {
            db.io
                .block(|| db.unlock_nonblock(unlock, key, OtherUnlock::Wait))
                .map(IOResult::Done)
                .map_err(Box::new)
        };
        match result {
            Ok(IOResult::IO(completion)) => Ok(IOResult::IO(completion)),
            Ok(IOResult::Done(())) => {
                let unlock = state
                    .registry_unlock
                    .take()
                    .expect("an unlock is in progress");
                unlock.db.validate_requested_page_size(options.page_size)?;
                Ok(IOResult::Done(unlock.db))
            }
            Err(err) => {
                state.registry_unlock = None;
                Err(err)
            }
        }
    }

    /// Synchronous [`Database::do_open_async`] that drives the IO loop.
    ///
    /// Test-only helper for scenarios that intentionally open a second
    /// Database instance for one file (e.g. reading through a copied WAL);
    /// production code uses the registry-aware [`Database::open`].
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn do_open(io: Arc<dyn IO>, path: &str, mut options: OpenOptions) -> Result<Arc<Database>> {
        options.validate()?;
        if options.storage.is_none() {
            // `use_registry = false`: the raw path never consults the registry,
            // so this only opens the file and never returns a cached Database.
            Self::resolve_default_storage(&io, path, &mut options, false)?;
        }
        let mut state = OpenDbAsyncState::new();
        loop {
            match Self::do_open_async(&mut state, io.clone(), path, &options)? {
                IOResult::Done(db) => return Ok(db),
                IOResult::IO(io_completion) => {
                    io_completion.wait(&*io)?;
                }
            }
        }
    }

    /// Raw open that never consults the process-wide registry, driven by the
    /// caller's IO loop. This is the only entry point that honors
    /// `OpenOptions::wal_path`. Prefer [`Database::open_async`] unless you
    /// deliberately need a second Database instance for a file (e.g. the sync
    /// engine's revert WAL).
    pub fn do_open_async(
        state: &mut OpenDbAsyncState,
        io: Arc<dyn IO>,
        path: &str,
        options: &OpenOptions,
    ) -> IOResultOr<Arc<Database>> {
        options.validate()?;
        let Some(storage) = options.storage.clone() else {
            return Err(LimboError::InvalidArgument(
                "OpenOptions::storage is required for Database::do_open_async".to_string(),
            )
            .into());
        };
        state.requested_page_size = options.page_size;
        Self::do_open_async_guarded(state, io, path, storage, options.flags, options)
    }

    /// Run the open state machine and release the schema guard if it fails.
    /// Never touches the registry; both the registry-aware and raw entry
    /// points funnel through here, after they validate `options`.
    #[turso_macros::spec(requires: options.validate().is_ok())]
    fn do_open_async_guarded(
        state: &mut OpenDbAsyncState,
        io: Arc<dyn IO>,
        path: &str,
        db_file: Arc<dyn DatabaseStorage>,
        flags: OpenFlags,
        options: &OpenOptions,
    ) -> IOResultOr<Arc<Database>> {
        let result = Self::do_open_async_internal(state, io, path, db_file, flags, options);
        if result.is_err() {
            state.clear_open_resources();
        }
        result
    }

    fn do_open_async_internal(
        state: &mut OpenDbAsyncState,
        io: Arc<dyn IO>,
        path: &str,
        db_file: Arc<dyn DatabaseStorage>,
        flags: OpenFlags,
        options: &OpenOptions,
    ) -> IOResultOr<Arc<Database>> {
        loop {
            tracing::debug!("do_open_async_internal: state.phase={:?}", state.phase);
            match &state.phase {
                OpenDbAsyncPhase::Init => {
                    // Parse encryption key from the options if provided
                    let encryption_key = if let Some(enc_opts) = &options.encryption {
                        Some(EncryptionKey::from_hex_string(&enc_opts.hexkey)?)
                    } else {
                        None
                    };

                    let db = Self::new(
                        path,
                        &io,
                        db_file.clone(),
                        flags,
                        options,
                        state.requested_page_size.unwrap_or_default(),
                    )?;

                    // Header validation + WAL recovery runs as a sub state
                    // machine in the ValidatingHeader phase so it can yield
                    // through IO instead of blocking. Stash the owned db and
                    // the parsed key for that phase.
                    // Without a key, an existing database can be encrypted. Read
                    // its header before any step that needs the key.
                    let may_be_locked = encryption_key.is_none()
                        && options.page_codec.is_none()
                        && options.db_opts.enable_encryption
                        && db.initialized();
                    state.building_db = Some(db);
                    state.encryption_key = encryption_key;
                    state.header_validation_state = HeaderValidationState::default();
                    state.phase = if may_be_locked {
                        state.encryption_header = DbHeaderReadState::default();
                        OpenDbAsyncPhase::CheckingEncryption
                    } else {
                        OpenDbAsyncPhase::ValidatingHeader
                    };
                }

                OpenDbAsyncPhase::CheckingEncryption => {
                    let db = state
                        .building_db
                        .as_ref()
                        .expect("building_db must be set in Init phase");
                    let header = return_if_io!(db.read_db_header_buf(&mut state.encryption_header));
                    if !db.lock_if_encrypted(&header)? {
                        state.phase = OpenDbAsyncPhase::ValidatingHeader;
                        continue;
                    }
                    let db = state
                        .building_db
                        .take()
                        .expect("building_db must be set in Init phase");
                    db.validate_requested_page_size(state.requested_page_size)?;
                    state.phase = OpenDbAsyncPhase::Done;
                    state.clear_open_resources();
                    return Ok(IOResult::Done(Arc::new(db)));
                }

                _ => return Self::run_open_steps(state, options.page_codec.as_ref()),
            }
        }
    }

    /// Runs the open from `ValidatingHeader` to the end. An open runs it on
    /// the database that it builds. An unlock runs it on a database that an
    /// open without a key left locked (see [`OpenDbAsyncState::for_unlock`]).
    fn run_open_steps(
        state: &mut OpenDbAsyncState,
        page_codec: Option<&Arc<dyn PageCodec>>,
    ) -> IOResultOr<Arc<Database>> {
        loop {
            tracing::debug!("run_open_steps: state.phase={:?}", state.phase);
            match &state.phase {
                OpenDbAsyncPhase::Init | OpenDbAsyncPhase::CheckingEncryption => {
                    unreachable!("the open steps start at ValidatingHeader")
                }

                OpenDbAsyncPhase::ValidatingHeader => {
                    // An unlock validates the locked database, which is in an
                    // `Arc` already.
                    let db: &Database = match (&state.building_db, &state.db) {
                        (Some(db), _) => db,
                        (None, Some(db)) => db,
                        (None, None) => unreachable!("an open has a database to validate"),
                    };
                    let mut hv_state = std::mem::take(&mut state.header_validation_state);
                    let result = db.header_validation(
                        &mut hv_state,
                        state.encryption_key.as_ref(),
                        page_codec,
                    );
                    state.header_validation_state = hv_state;
                    let pager = return_if_io!(result);
                    db.validate_requested_page_size(state.requested_page_size)?;

                    let unlocking = state.building_db.is_none();
                    let db = match state.building_db.take() {
                        Some(db) => Arc::new(db),
                        None => state.db.take().expect("an unlock runs on a database"),
                    };

                    #[cfg(debug_assertions)]
                    {
                        let wal_enabled =
                            db.shared_wal.read().metadata.enabled.load(Ordering::SeqCst);
                        let mv_store_enabled = db.get_mv_store().is_some();
                        assert!(
                            db.is_readonly() || wal_enabled || mv_store_enabled,
                            "Either WAL or MVStore must be enabled"
                        );
                    }

                    // Check: https://github.com/tursodatabase/turso/pull/1761#discussion_r2154013123
                    let conn = db._connect(
                        ConnectOpts {
                            role: SessionRole::Superuser,
                            encryption_key: state.encryption_key.clone(),
                            page_codec: page_codec.cloned(),
                        },
                        ConnectionContext::default(),
                        false,
                        Some(pager.clone()),
                        StatsRefresh::Blocking,
                    )?;

                    state.loading_schema = Some(if unlocking {
                        LoadingSchema::Copied(db.schema.lock().clone())
                    } else {
                        // Acquire schema lock and hold it through ReadingHeader and LoadingSchema phases
                        // to ensure schema_version and make_from_btree are atomic
                        LoadingSchema::Locked(db.schema.lock_arc())
                    });

                    state.db = Some(db);
                    state.pager = Some(pager);
                    state.conn = Some(conn);

                    state.phase = OpenDbAsyncPhase::ReadingHeader;
                }

                OpenDbAsyncPhase::ReadingHeader => {
                    let pager = state
                        .pager
                        .as_ref()
                        .expect("pager must be initialized in Init phase");
                    let header_schema_cookie =
                        return_if_io!(pager.with_header(|header| header.schema_cookie.get()));
                    // We logically exclusively own schema via the Opening sentinel in the
                    // registry which prevents concurrent opens of the same path.
                    // At this point we already created a connection which cloned the schema
                    // internally, so we can't use get_mut here.
                    //
                    // it's not ideal but correctness is OK - before prepare connection call maybe_update_schema and in case of divergence update schema ref from the db + we always check connection cookie in the VDBE program itself
                    let schema = state
                        .loading_schema
                        .as_mut()
                        .expect("the schema to load must be set in Init phase")
                        .make_mut()?;
                    schema.schema_version = header_schema_cookie;

                    state.phase = OpenDbAsyncPhase::LoadingSchema;
                }

                OpenDbAsyncPhase::LoadingSchema => {
                    let pager = state
                        .pager
                        .as_ref()
                        .expect("pager must be initialized in Init phase");
                    let conn = state
                        .conn
                        .as_ref()
                        .expect("conn must be initialized in Init phase");
                    let syms = conn.syms.read();

                    // while we logically exclusively own schema as we hold DATABASE_MANAGER lock in the top level `open_async` function
                    // at the moment we already created connection which cloned the schema internally
                    // so, we can't use get_mut here for now
                    //
                    // it's not ideal but correctness is OK - before prepare connection call maybe_update_schema and in case of divergence update schema ref from the db + we always check connection cookie in the VDBE program itself
                    let schema = state
                        .loading_schema
                        .as_mut()
                        .expect("the schema to load must be set in Init phase")
                        .make_mut()?;

                    let dialect = conn.dialect();
                    let result = schema.make_from_btree(
                        &mut state.make_from_btree_state,
                        pager,
                        &syms,
                        &dialect,
                        conn.experimental_custom_types_enabled(),
                    );

                    match result {
                        Ok(IOResult::IO(io)) => return Ok(IOResult::IO(io)),
                        Ok(IOResult::Done(())) => {
                            // Release the schema lock, or install the schema
                            // that an unlock loaded.
                            if let Some(LoadingSchema::Copied(schema)) = state.loading_schema.take()
                            {
                                state
                                    .db
                                    .as_ref()
                                    .expect("db must be initialized in Init phase")
                                    .replace_schema(schema);
                            }
                        }
                        Err(e) => return Err(e),
                    }

                    state.phase = OpenDbAsyncPhase::BootstrapMvStore;
                }

                OpenDbAsyncPhase::BootstrapMvStore => {
                    let db = state
                        .db
                        .as_ref()
                        .expect("db must be initialized in Init phase");
                    let pager = state
                        .pager
                        .as_ref()
                        .expect("pager must be initialized in Init phase");

                    // DatabaseOpts::with_mvcc on a database that is not in MVCC
                    // mode yet: switch the journal mode as part of the open. A
                    // read-only open cannot write the conversion, so it keeps
                    // the current mode. The pragma performs the full MVCC
                    // bootstrap itself, so the bootstrap arm below is skipped.
                    // The in-flight statement gates re-entry: the pragma sets
                    // the MvStore before it finishes, so `get_mv_store()` alone
                    // would route a resumed open into the bootstrap arm.
                    if state.mvcc_convert_stmt.is_some()
                        || (db.opts.enable_mvcc
                            && db.get_mv_store().is_none()
                            && !db.open_flags().contains(OpenFlags::ReadOnly))
                    {
                        if state.mvcc_convert_stmt.is_none() {
                            let conn = state
                                .conn
                                .as_ref()
                                .expect("conn must be initialized in Init phase");
                            state.mvcc_convert_stmt =
                                Some(conn.prepare_ast_stmt(journal_mode_mvcc_pragma())?);
                        }
                        let stmt = state.mvcc_convert_stmt.as_mut().expect("created above");
                        return_if_io!(stmt.run_ignore_rows_nonblock());
                        state.mvcc_convert_stmt = None;
                    } else if let Some(mv_store) = db.get_mv_store().as_ref() {
                        // Create the dedicated bootstrap connection once and
                        // hold it across yields. Re-entry reuses the existing
                        // connection and the persisted `BootstrapState`.
                        if state.mvcc_bootstrap_conn.is_none() {
                            state.mvcc_bootstrap_conn = Some(db._connect(
                                ConnectOpts {
                                    role: SessionRole::Superuser,
                                    encryption_key: state.encryption_key.clone(),
                                    page_codec: page_codec.cloned(),
                                },
                                ConnectionContext::default(),
                                true,
                                Some(pager.clone()),
                                StatsRefresh::Blocking,
                            )?);
                        }
                        let conn = state.mvcc_bootstrap_conn.as_ref().expect("created above");
                        return_if_io!(
                            mv_store.bootstrap_nonblock(conn, &mut state.mvcc_bootstrap_state)
                        );
                        // Done — drop the bootstrap connection.
                        state.mvcc_bootstrap_conn = None;
                    }

                    state.phase = OpenDbAsyncPhase::RunningLoadSteps;
                }

                OpenDbAsyncPhase::RunningLoadSteps => {
                    let db = state
                        .db
                        .as_ref()
                        .expect("db must be initialized in Init phase");
                    let conn = state
                        .conn
                        .as_ref()
                        .expect("conn must be initialized in Init phase");
                    // No other connection exists yet, so the steps may write
                    // to the shared schema before the whole schema is read.
                    let loader = state.schema_loader.get_or_insert_with(|| {
                        SchemaLoader::new(
                            db.schema.lock().clone(),
                            load_steps(conn, StepsFor::Open),
                            SchemaInstall::Shared,
                        )
                    });
                    return_if_io!(loader.run(conn));
                    let loader = state.schema_loader.take().expect("set above");
                    db.replace_schema(loader.into_schema());

                    state.phase = OpenDbAsyncPhase::Done;
                    let db = state
                        .db
                        .take()
                        .expect("db must be initialized in Init phase");
                    // A caller can keep the state after the open, as the SDK
                    // kit does. Release the connection, pager and key of the
                    // open now, like a blocking open that drops its state, so
                    // the caller does not keep a hidden connection open.
                    state.clear_open_resources();
                    return Ok(IOResult::Done(db));
                }

                OpenDbAsyncPhase::Done => {
                    panic!("do_open_async_internal called after completion");
                }
            }
        }
    }

    /// Makes an open without a key stop at the header of an encrypted
    /// database: records the cipher of the header, makes the database
    /// locked, and returns true. Returns false for any other header, which
    /// the next steps of the open judge.
    ///
    /// No key authenticated the header yet, so the database keeps nothing
    /// that depends on it except the cipher and the page size, which a key
    /// checks when it decrypts page 1.
    fn lock_if_encrypted(&self, header: &DbHeaderRead) -> Result<bool> {
        let Some(cipher) = crate::storage::encryption::cipher_of_turso_header(header.bytes())
        else {
            return Ok(false);
        };
        let cipher = cipher?;
        let (reserved_space, page_size) = Self::plain_header_page_info(header, true)?;
        if reserved_space as usize != cipher.metadata_size()
            || !page_size.has_valid_reserved_space(reserved_space)
        {
            return Err(LimboError::NotADB);
        }
        // The open of another process can start between this open and the
        // unlock, which would join the multiprocess WAL only then.
        if self.opts.enable_multiprocess_wal {
            return Err(LimboError::InvalidArgument(
                "an encrypted database with experimental multiprocess WAL must be opened with its encryption key".into(),
            ));
        }
        // A custom DurableStorage encrypts the MVCC log with its own key.
        if self.durable_storage.is_some() {
            return Err(LimboError::InvalidArgument(
                "an encrypted database with a custom DurableStorage must be opened with its encryption key".into(),
            ));
        }
        self.pager_state.set_locked_cipher(cipher);
        *self.open_lock.lock() = OpenLock::Locked { page_size };
        Ok(true)
    }

    /// Returns true while the database waits for a key, because it was
    /// opened without the key of its encryption. Its connections read and
    /// write nothing in that state.
    pub fn is_locked(&self) -> bool {
        !matches!(*self.open_lock.lock(), OpenLock::Open)
    }

    /// The page size in the header of a locked database. No key
    /// authenticated it yet. `None` when the database is not locked.
    pub(crate) fn locked_page_size(&self) -> Option<PageSize> {
        match *self.open_lock.lock() {
            OpenLock::Open => None,
            OpenLock::Locked { page_size } | OpenLock::Unlocking { page_size } => Some(page_size),
        }
    }

    /// Unlocks a database that an open without a key left locked, with
    /// `key`. Returns when the database is open. When it is not locked, it
    /// only checks the key against the sample of the database, if the
    /// database has one. A wrong key returns the error of a keyed open with
    /// that key, and nothing changes.
    ///
    /// The key is checked first: against the sample of a key that page 1
    /// verified before, or against page 1. Then one caller runs the open
    /// steps that the locked open did not run: the header checks, WAL
    /// recovery, the MVCC store and its log, the schema, and the load steps of
    /// the dialect. While it runs them, another caller waits or gets
    /// `LimboError::Busy`, as `other` says. If a step fails, the database is
    /// locked again, and a later call can retry.
    pub(crate) fn unlock_nonblock(
        self: &Arc<Self>,
        st: &mut UnlockState,
        key: &EncryptionKey,
        other: OtherUnlock,
    ) -> IOResultOr<()> {
        let result = self.unlock_step(st, key, other);
        if result.is_err() {
            // This drops a claim, which undoes the steps that ran.
            *st = UnlockState::default();
        }
        result
    }

    fn unlock_step(
        self: &Arc<Self>,
        st: &mut UnlockState,
        key: &EncryptionKey,
        other: OtherUnlock,
    ) -> IOResultOr<()> {
        loop {
            match &mut st.step {
                UnlockStep::Start => {
                    if !self.is_locked() {
                        // Another caller can unlock the database after this
                        // caller found it locked, for example a keyed open
                        // that found it in the registry and returns the
                        // database without a connection. That unlock left a
                        // sample, so the key is checked here without I/O. A
                        // database without a sample was never locked: a
                        // connection checks its key against page 1.
                        if self.pager_state.has_verifier() {
                            self.pager_state.verify_encryption_key(key)?;
                        }
                        return Ok(IOResult::Done(()));
                    }
                    self.encryption_cipher().check_key_size(key)?;
                    st.step = UnlockStep::VerifyKey(HeaderAuthenticationState::default());
                }
                UnlockStep::VerifyKey(header_st) => {
                    if self.pager_state.has_verifier() {
                        self.pager_state.verify_encryption_key(key)?;
                    } else {
                        // A key that decrypts page 1 leaves a sample, so later
                        // keys are checked without I/O.
                        return_if_io!(self.read_authenticated_header(
                            header_st,
                            Some(key),
                            None,
                            true
                        ));
                    }
                    st.step = UnlockStep::Claim;
                }
                UnlockStep::Claim => match self.claim_unlock() {
                    UnlockClaimResult::Open => {
                        st.step = UnlockStep::Start;
                        return Ok(IOResult::Done(()));
                    }
                    UnlockClaimResult::Busy => match other {
                        // Another caller runs the steps; retry when it ends.
                        OtherUnlock::Wait => {
                            io_yield_one!(Completion::new_yield());
                        }
                        OtherUnlock::Busy => return Err(LimboError::Busy.into()),
                    },
                    UnlockClaimResult::Claimed(claim) => {
                        st.step = UnlockStep::RunOpenSteps {
                            open: Box::new(OpenDbAsyncState::for_unlock(self.clone(), key.clone())),
                            claim,
                        };
                    }
                },
                UnlockStep::RunOpenSteps { open, claim } => {
                    return_if_io!(Self::run_open_steps(open, None));
                    claim.finish();
                    st.step = UnlockStep::Start;
                    return Ok(IOResult::Done(()));
                }
            }
        }
    }

    /// Takes the right to run the open steps of a locked database. The
    /// lock is held only to change the state, never across I/O.
    fn claim_unlock(self: &Arc<Self>) -> UnlockClaimResult {
        #[cfg(all(test, shuttle))]
        crate::sync::encryption_schedule_point(true);
        let found = {
            let mut lock = self.open_lock.lock();
            let found = *lock;
            if let OpenLock::Locked { page_size } = found {
                *lock = OpenLock::Unlocking { page_size };
            }
            found
        };
        #[cfg(all(test, shuttle))]
        {
            crate::thread::yield_now();
            crate::sync::encryption_schedule_point(false);
        }
        match found {
            OpenLock::Open => UnlockClaimResult::Open,
            OpenLock::Unlocking { .. } => UnlockClaimResult::Busy,
            OpenLock::Locked { .. } => UnlockClaimResult::Claimed(UnlockClaim {
                db: self.clone(),
                schema: self.schema.lock().clone(),
                finished: false,
            }),
        }
    }

    fn validate_requested_page_size(&self, requested: Option<PageSize>) -> Result<()> {
        if let Some(requested) = requested {
            // A locked database has only the page size of its header.
            let actual = self
                .pager_state
                .page_size()
                .or_else(|| self.locked_page_size())
                .expect("opened database page size must be initialized");
            if requested != actual {
                return Err(LimboError::InvalidArgument(format!(
                    "page size mismatch: requested {} bytes, database uses {} bytes",
                    requested.get(),
                    actual.get()
                )));
            }
        }
        Ok(())
    }

    /// Necessary Pager initialization, so that we are prepared to read from Page 1.
    /// For encrypted databases, the encryption key must be provided to properly decrypt page 1.
    /// Blocking shim over [`Database::_init_nonblock`], retained for the
    /// synchronous callers (connection setup paths). The open state machine
    /// uses `_init_nonblock` directly so a fresh open never blocks here.
    pub(crate) fn _init(
        &self,
        encryption_key: Option<&EncryptionKey>,
        page_codec: Option<Arc<dyn PageCodec>>,
    ) -> Result<Pager> {
        let mut st = InitState::default();
        let result = self
            .io
            .block(|| self._init_nonblock(&mut st, encryption_key, page_codec.as_ref()));
        if result.is_err() {
            st.cancel();
        }
        result
    }

    /// Necessary Pager initialization, so that we are prepared to read from
    /// Page 1. For encrypted databases, the encryption key must be provided to
    /// properly decrypt page 1. Non-blocking: drives header authentication
    /// and the page-1 autovacuum read through their IO.
    pub(crate) fn _init_nonblock(
        &self,
        st: &mut InitState,
        encryption_key: Option<&EncryptionKey>,
        page_codec: Option<&Arc<dyn PageCodec>>,
    ) -> IOResultOr<Pager> {
        loop {
            match st {
                InitState::AuthenticateHeader(header_st) => {
                    let header = return_if_io!(self.read_authenticated_header(
                        header_st,
                        encryption_key,
                        page_codec,
                        true
                    ));
                    let pager = self.init_pager(header)?;

                    // Start a read transaction before reading page 1 to prevent a concurrent
                    // checkpoint from truncating the WAL underneath bootstrap. Under heavy
                    // same-process connection churn, the shared WAL bootstrap path can
                    // briefly contend on short-lived in-process locks, so treat Busy here as
                    // a transient and retry rather than failing `connect()`.
                    let mut read_tx_attempts = 0u32;
                    loop {
                        match pager.begin_read_tx() {
                            Ok(()) => break,
                            Err(LimboError::Busy) => {
                                read_tx_attempts += 1;
                                if read_tx_attempts > 1 {
                                    return Err(LimboError::Busy.into());
                                }
                                pager.io.yield_now();
                            }
                            Err(err) => return Err(err.into()),
                        }
                    }

                    *st = InitState::ReadPage1 {
                        pager: Box::new(pager),
                    };
                }
                InitState::ReadPage1 { pager } => {
                    // Read page 1 within the read transaction to determine the
                    // autovacuum mode. The read tx stays open across an IO
                    // yield here (re-entry resumes the read); we only end it
                    // once the read completes or errors.
                    let mode = match HeaderRef::from_pager(pager) {
                        Ok(IOResult::Done(header_ref)) => {
                            let header = header_ref.borrow();
                            let validate_codec_header = || -> Result<()> {
                                if self.initialized() {
                                    let page_transform =
                                        pager.io_ctx.read().page_transform().clone();
                                    if let PageTransform::Codec(codec) = page_transform {
                                        let bootstrap_page_size =
                                            pager.get_page_size_unchecked().get() as usize;
                                        let bootstrap_reserved_space =
                                            pager.get_reserved_space().ok_or_else(|| {
                                                LimboError::InternalError(
                                                    "page codec reserved space was not initialized"
                                                        .to_string(),
                                                )
                                            })?;
                                        let decoded_page_size = header.page_size.get() as usize;
                                        if decoded_page_size != bootstrap_page_size {
                                            return Err(LimboError::InvalidArgument(format!(
                                                "page codec bootstrap page size {bootstrap_page_size} does not match decoded page-1 size {decoded_page_size}"
                                            )));
                                        }
                                        if header.reserved_space != bootstrap_reserved_space {
                                            return Err(LimboError::InvalidArgument(format!(
                                                "page codec bootstrap reserved space {bootstrap_reserved_space} does not match decoded page-1 reserved space {}",
                                                header.reserved_space
                                            )));
                                        }
                                        let required_reserved_space =
                                            codec.required_reserved_bytes();
                                        if header.reserved_space != required_reserved_space {
                                            return Err(LimboError::InvalidArgument(format!(
                                                "page codec requires exactly {required_reserved_space} reserved bytes, but decoded page 1 provides {}",
                                                header.reserved_space
                                            )));
                                        }
                                    }
                                }
                                Ok(())
                            };
                            if let Err(err) = validate_codec_header() {
                                pager.end_read_tx();
                                return Err(err.into());
                            }
                            if header.vacuum_mode_largest_root_page.get() > 0 {
                                if header.incremental_vacuum_enabled.get() > 0 {
                                    AutoVacuumMode::Incremental
                                } else {
                                    AutoVacuumMode::Full
                                }
                            } else {
                                AutoVacuumMode::None
                            }
                        }
                        Ok(IOResult::IO(io)) => return Ok(IOResult::IO(io)),
                        Err(err) => {
                            pager.end_read_tx();
                            return Err(err);
                        }
                    };

                    pager.end_read_tx();
                    pager.set_auto_vacuum_mode(mode);

                    let InitState::ReadPage1 { pager, .. } = std::mem::take(st) else {
                        unreachable!("state is ReadPage1");
                    };
                    return Ok(IOResult::Done(*pager));
                }
            }
        }
    }

    /// Checks the Version numbers in the DatabaseHeader, and changes it according to the required options
    ///
    /// Will also open MVStore and WAL if needed.
    ///
    /// Driven as a sub state machine (see [`HeaderValidationState`]) from the
    /// `ValidatingHeader` open phase so that WAL recovery on open yields
    /// through its IO instead of blocking — this is what lets a fresh open
    /// make progress on runtimes (e.g. WASM) that cannot pump `io.step`
    /// synchronously.
    fn header_validation(
        &self,
        st: &mut HeaderValidationState,
        encryption_key: Option<&EncryptionKey>,
        page_codec: Option<&Arc<dyn PageCodec>>,
    ) -> IOResultOr<Arc<Pager>> {
        loop {
            match st {
                HeaderValidationState::Start { init } => {
                    // `_init` does not change the open flags (the autovacuum
                    // override happens later in `Validate`), so capturing
                    // `is_readonly` across the `_init` yields is stable.
                    let pager =
                        return_if_io!(self._init_nonblock(init, encryption_key, page_codec));
                    let log_exists =
                        journal_mode::logical_log_exists(std::path::Path::new(&self.path));
                    let is_readonly = self.open_flags().contains(OpenFlags::ReadOnly);
                    turso_assert!(pager.wal.is_none(), "Pager should have no WAL yet");
                    *st = HeaderValidationState::Validate {
                        pager: Box::new(pager),
                        is_readonly,
                        log_exists,
                    };
                }
                HeaderValidationState::Validate {
                    pager,
                    is_readonly,
                    log_exists,
                } => {
                    let is_readonly = *is_readonly;
                    let log_exists = *log_exists;

                    // Re-entrant reads: both `with_header` and `from_pager`
                    // resume via their own state machines, and the autovacuum
                    // flag update is idempotent.
                    let is_autovacuumed_db = return_if_io!(pager.with_header(|header| {
                        header.vacuum_mode_largest_root_page.get() > 0
                            || header.incremental_vacuum_enabled.get() > 0
                    }));
                    if is_autovacuumed_db && !self.opts.enable_autovacuum {
                        tracing::warn!(
                            "Database has autovacuum enabled but --experimental-autovacuum flag is not set. Opening in readonly mode."
                        );
                        self.forced_read_only.store(true, Ordering::Release);
                    }

                    let header: HeaderRefMut = return_if_io!(HeaderRefMut::from_pager(pager));
                    let header_mut = header.borrow_mut();

                    if !header_mut.text_encoding.is_utf8() {
                        return Err(LimboError::UnsupportedEncoding(
                            header_mut.text_encoding.to_string(),
                        )
                        .into());
                    }

                    let (read_version, write_version) =
                        { (header_mut.read_version, header_mut.write_version) };

                    if encryption_key.is_none() && header_mut.magic != SQLITE_HEADER {
                        tracing::error!(
                            "invalid value of database header magic bytes: {:?}",
                            header_mut.magic
                        );
                        return Err(LimboError::NotADB.into());
                    }
                    // when we open fresh db with encryption params - header will be SQLite at this point
                    if encryption_key.is_some()
                        && (header_mut.magic != SQLITE_HEADER
                            && !header_mut.magic.starts_with(TURSO_HEADER_PREFIX))
                    {
                        tracing::error!(
                            "invalid value of database header magic bytes: {:?}",
                            header_mut.magic
                        );
                        return Err(LimboError::NotADB.into());
                    }

                    // TODO: right now we don't support READ ONLY and no READ or WRITE in the Version header
                    // https://www.sqlite.org/fileformat.html#file_format_version_numbers
                    if read_version != write_version {
                        return Err(LimboError::Corrupt(format!(
                            "Read version `{read_version:?}` is not equal to Write version `{write_version:?} in database header`"
                        )).into());
                    }

                    let (read_version, _write_version) = (
                        read_version.to_version().map_err(|val| {
                            LimboError::Corrupt(format!("Invalid read_version: {val}"))
                        })?,
                        write_version.to_version().map_err(|val| {
                            LimboError::Corrupt(format!("Invalid write_version: {val}"))
                        })?,
                    );

                    // Validate fixed header fields per SQLite spec
                    if header_mut.max_embed_frac != 64 {
                        return Err(LimboError::Corrupt(format!(
                            "Invalid max_embed_frac: expected 64, got {}",
                            header_mut.max_embed_frac
                        ))
                        .into());
                    }
                    if header_mut.min_embed_frac != 32 {
                        return Err(LimboError::Corrupt(format!(
                            "Invalid min_embed_frac: expected 32, got {}",
                            header_mut.min_embed_frac
                        ))
                        .into());
                    }
                    if header_mut.leaf_frac != 32 {
                        return Err(LimboError::Corrupt(format!(
                            "Invalid leaf_frac: expected 32, got {}",
                            header_mut.leaf_frac
                        ))
                        .into());
                    }
                    let schema_format = header_mut.schema_format.get();
                    // If the database is completely empty, if it has no schema, then the schema format number can be zero.
                    if !(0..=4).contains(&schema_format) {
                        return Err(LimboError::Corrupt(format!(
                            "Invalid schema_format: expected 1-4, got {schema_format}"
                        ))
                        .into());
                    }
                    if !matches!(
                        header_mut.text_encoding,
                        TextEncoding::Unset
                            | TextEncoding::Utf8
                            | TextEncoding::Utf16Le
                            | TextEncoding::Utf16Be
                    ) {
                        return Err(LimboError::Corrupt(format!(
                            "Invalid text_encoding: {}",
                            header_mut.text_encoding
                        ))
                        .into());
                    }
                    if !matches!(
                        header_mut.text_encoding,
                        TextEncoding::Unset | TextEncoding::Utf8
                    ) {
                        return Err(LimboError::Corrupt(format!(
                            "Only utf8 text_encoding is supported by tursodb: got={}",
                            header_mut.text_encoding
                        ))
                        .into());
                    }

                    // Determine if we should open in MVCC mode based on the database header version
                    // MVCC is controlled only by the database header (set via PRAGMA journal_mode)
                    let open_mv_store = matches!(read_version, Version::Mvcc);
                    if open_mv_store && page_codec.is_some() {
                        return Err(LimboError::InvalidArgument(
                            "external page codecs are not supported with MVCC databases"
                                .to_string(),
                        )
                        .into());
                    }

                    // MVCC has no cross-process coordination: commit
                    // serialization, the logical-log append offset, and
                    // checkpoint exclusion are all process-local, so
                    // concurrent multiprocess access silently loses committed
                    // transactions and corrupts live views.
                    if open_mv_store && self.opts.enable_multiprocess_wal {
                        return Err(LimboError::InvalidArgument(format!(
                            "cannot open MVCC database '{}' with experimental multiprocess WAL: MVCC does not support multiprocess access",
                            self.path
                        )).into());
                    }

                    // Now check the Header Version to see which mode the DB file really is on
                    // Track if header was modified so we can write it to disk
                    let header_modified = match read_version {
                        Version::Legacy => {
                            if is_readonly {
                                tracing::warn!(
                                    "Database {} is opened in readonly mode, cannot convert Legacy mode to WAL. Running in Legacy mode.",
                                    self.path
                                );
                                false
                            } else {
                                // Convert Legacy to WAL mode
                                header_mut.read_version = RawVersion::from(Version::Wal);
                                header_mut.write_version = RawVersion::from(Version::Wal);
                                true
                            }
                        }
                        Version::Wal => false,
                        Version::Mvcc => false,
                    };

                    // In WAL mode, a logical log is always unexpected.
                    // In MVCC mode, WAL and logical-log coexistence can happen across interrupted checkpoint
                    // recovery and is reconciled in MvStore::bootstrap().
                    if !open_mv_store && log_exists {
                        return Err(LimboError::Corrupt(format!(
                            "MVCC logical log file exists for database {}, but database header indicates WAL mode. The database may be corrupted.",
                            self.path
                        )).into());
                    }

                    let page = header.page().clone();
                    // `header` (a cheap Arc<Page> wrapper, no lock) is dropped
                    // here; the page ref carries the (possibly modified) header
                    // buffer forward.
                    drop(header);

                    // Move the owned pager out of the state to build the next.
                    let HeaderValidationState::Validate { pager, .. } = std::mem::take(st) else {
                        unreachable!("state is Validate");
                    };
                    *st = if header_modified {
                        HeaderValidationState::WriteHeader {
                            pager,
                            page,
                            open_mv_store,
                            completion: None,
                        }
                    } else {
                        HeaderValidationState::OpenWal {
                            pager,
                            open_mv_store,
                            driver: None,
                            discarded_orphan_wal: false,
                        }
                    };
                }
                HeaderValidationState::WriteHeader {
                    pager,
                    page,
                    open_mv_store,
                    completion,
                } => {
                    // If header was modified, write it directly to disk before we attach the
                    // WAL / clear the cache (must hit the DB file, not the WAL).
                    let c = match completion.take() {
                        Some(c) => c,
                        None => storage::sqlite3_ondisk::begin_write_btree_page(pager, page, None)?,
                    };
                    if !c.succeeded() {
                        *completion = Some(c.clone());
                        io_yield_one!(c);
                    }
                    let open_mv_store = *open_mv_store;
                    let HeaderValidationState::WriteHeader { pager, .. } = std::mem::take(st)
                    else {
                        unreachable!("state is WriteHeader");
                    };
                    *st = HeaderValidationState::OpenWal {
                        pager,
                        open_mv_store,
                        driver: None,
                        discarded_orphan_wal: false,
                    };
                }
                HeaderValidationState::OpenWal {
                    open_mv_store,
                    driver,
                    discarded_orphan_wal,
                    ..
                } => {
                    // Always open shared WAL and set it in the Database and Pager.
                    // MVCC currently requires a WAL open to function.
                    let mut shared_wal = {
                        #[cfg(not(host_shared_wal))]
                        {
                            if driver.is_none() {
                                *driver = Some(WalFileShared::open_shared_if_exists_begin(
                                    &self.io,
                                    &self.wal_path,
                                    self.open_flags(),
                                )?);
                            }
                            return_if_io!(driver.as_mut().expect("driver initialized above").poll())
                        }
                        #[cfg(host_shared_wal)]
                        {
                            // Native-only coordination path: `io.step` pumps
                            // synchronously here, so the blocking shims are
                            // fine. (Driver field is unused on host.)
                            let _ = &driver;
                            let flags = self.open_flags();
                            let shared_authority = self.open_shared_wal_coordination_for_open()?;
                            if let Some(authority) = shared_authority.as_ref() {
                                WalFileShared::open_shared_from_authority_if_exists(
                                    &self.io,
                                    &self.wal_path,
                                    flags,
                                    authority,
                                    &self.db_file,
                                )?
                            } else {
                                WalFileShared::open_shared_if_exists(
                                    &self.io,
                                    &self.wal_path,
                                    flags,
                                )?
                            }
                        }
                    };

                    // A WAL never belongs to a database file with zero pages:
                    // `Pager::allocate_page1` fsyncs page 1 to the main file
                    // before any commit can fsync WAL frames, so no crash of
                    // ours leaves frames next to an empty database file. When
                    // that pair shows up anyway, the database file was deleted
                    // (a common way to reset a database is to remove the `.db`
                    // and forget the `-wal`) or the image predates the page-1
                    // fsync. Either way the frames describe a database that no
                    // longer exists: replaying them would splice a dead
                    // database's pages into this one as soon as it grows past
                    // zero pages.
                    //
                    // Throw the orphan WAL away and open the database empty,
                    // which is what SQLite does — `pagerOpenWalIfPresent()`
                    // deletes a WAL it finds next to a zero-page database —
                    // and what upstream tests expect.
                    if shared_wal.read().last_checksum_and_max_frame().1 > 0
                        && self.db_file.size()? == 0
                    {
                        turso_assert!(
                            !*discarded_orphan_wal,
                            "orphan WAL reopened with frames after being discarded"
                        );
                        *discarded_orphan_wal = true;
                        tracing::warn!(
                            "discarding WAL '{}': it holds frames but database file '{}' has no pages, so the WAL does not belong to it",
                            self.wal_path,
                            self.path
                        );
                        if self.open_flags().contains(OpenFlags::ReadOnly) {
                            // A read-only open must not delete files, so just
                            // detach the WAL. This is the same state a
                            // read-only open reaches when there is no WAL file
                            // at all.
                            shared_wal = WalFileShared::new_noop();
                        } else {
                            drop(shared_wal);
                            *driver = None;
                            self.io.remove_file(&self.wal_path)?;
                            // Reopen the (now absent) WAL: `open_file` recreates
                            // it empty and recovery of a WAL shorter than its
                            // header finishes without any IO.
                            continue;
                        }
                    }

                    let open_mv_store = *open_mv_store;
                    let HeaderValidationState::OpenWal { mut pager, .. } = std::mem::take(st)
                    else {
                        unreachable!("state is OpenWal");
                    };

                    self.install_shared_wal(shared_wal);
                    let last_checksum_and_max_frame =
                        self.shared_wal.read().last_checksum_and_max_frame();
                    let wal =
                        self.build_wal(last_checksum_and_max_frame, pager.buffer_pool.clone())?;
                    pager.set_wal(wal);

                    // Clear page cache after attaching WAL since pages may have been cached
                    // from disk reads before WAL was attached. The WAL may contain newer
                    // versions of these pages (e.g., page 1 with updated schema_cookie).
                    pager.clear_page_cache(true);
                    pager.set_schema_cookie(None);

                    if open_mv_store {
                        let canonical_path = self.get_database_canonical_path();
                        let enc_ctx = pager.io_ctx.read().encryption_context().cloned();
                        let mv_store = journal_mode::open_mv_store(
                            self.io.clone(),
                            &canonical_path,
                            self.open_flags(),
                            self.durable_storage.clone(),
                            enc_ctx,
                            self.allocators.mv_store.clone(),
                            self.experimental_mvcc_passive_checkpoint_enabled(),
                        )?;
                        self.mv_store.store(Some(mv_store));
                    }

                    return Ok(IOResult::Done(Arc::new(*pager)));
                }
            }
        }
    }

    /// Makes the state in `shared_wal` the WAL state of the database. The
    /// pagers keep the `Arc` of `self.shared_wal`, so the state moves into it.
    /// The locks of `self.shared_wal` stay: the open steps run while no pager
    /// holds them, and an external restore replaces the state below its
    /// connections.
    fn install_shared_wal(&self, shared_wal: Arc<RwLock<WalFileShared>>) {
        // Completed recovery callbacks may retain the Arc; leave them an empty state.
        let state = std::mem::replace(&mut *shared_wal.write(), WalFileShared::new_noop_state());
        self.shared_wal
            .write()
            .replace_after_external_restore(state);
    }

    pub fn get_database_canonical_path(&self) -> String {
        if self.is_in_memory_db() {
            // For in-memory databases, SQLite shows empty string
            String::new()
        } else {
            // For file databases, try show the full absolute path if that doesn't fail
            match std::fs::canonicalize(&self.path) {
                Ok(abs_path) => abs_path.to_string_lossy().to_string(),
                Err(_) => self.path.to_string(),
            }
        }
    }

    pub(crate) fn encryption_cipher(&self) -> CipherMode {
        self.pager_state.encryption_cipher()
    }

    #[cfg(feature = "conn_raw_api")]
    /// Rebuild the process-local shared WAL view after a caller restores the
    /// database and WAL files outside the pager.
    pub fn reload_wal_after_external_restore(self: &Arc<Self>) -> Result<()> {
        self.reload_wal_after_external_restore_with_encryption_key(None)
    }

    #[cfg(feature = "conn_raw_api")]
    pub fn reload_wal_after_external_restore_with_encryption_key(
        self: &Arc<Self>,
        encryption_key: Option<EncryptionKey>,
    ) -> Result<()> {
        if self.page_codec_id.is_some() {
            return Err(LimboError::InvalidArgument(
                "reloading a WAL after external restore is not supported with an external page codec"
                    .to_string(),
            ));
        }
        let encryption_context =
            self.validate_external_restore_encryption(encryption_key.as_ref())?;
        let flags = self.open_flags();
        #[cfg(host_shared_wal)]
        let shared_authority = self.open_shared_wal_coordination_for_open()?;
        #[cfg(not(host_shared_wal))]
        let shared_authority: Option<()> = None;

        let new_shared_wal = {
            #[cfg(host_shared_wal)]
            {
                if let Some(authority) = shared_authority.as_ref() {
                    WalFileShared::open_shared_from_authority_if_exists(
                        &self.io,
                        &self.wal_path,
                        flags,
                        authority,
                        &self.db_file,
                    )?
                } else {
                    WalFileShared::open_shared_if_exists(&self.io, &self.wal_path, flags)?
                }
            }
            #[cfg(not(host_shared_wal))]
            {
                WalFileShared::open_shared_if_exists(&self.io, &self.wal_path, flags)?
            }
        };
        if let Some(context) = encryption_context.as_ref() {
            self.validate_external_restore_wal(&new_shared_wal.read(), context)?;
        }
        let new_mv_store = if self.mvcc_enabled()
            || journal_mode::logical_log_exists(std::path::Path::new(&self.path))
        {
            let mv_store = journal_mode::open_mv_store(
                self.io.clone(),
                &self.path,
                self.open_flags(),
                self.durable_storage.clone(),
                encryption_context.clone(),
                self.allocators.mv_store.clone(),
                self.experimental_mvcc_passive_checkpoint_enabled(),
            )?;
            if encryption_context.is_some() {
                // Authenticate before publication so rejection preserves the live state.
                mvcc::persistent_storage::logical_log::StreamingLogicalLogReader::new(
                    mv_store.get_logical_log_file(),
                    encryption_context,
                )
                .validate_encryption_key(&self.io)?;
            }
            Some(mv_store)
        } else {
            None
        };
        self.install_shared_wal(new_shared_wal);
        self.mv_store.store(new_mv_store.clone());
        if let Some(mv_store) = new_mv_store {
            let mvcc_bootstrap_conn = self._connect(
                ConnectOpts::new(SessionRole::Superuser).with_encryption_key(encryption_key),
                ConnectionContext::default(),
                true,
                None,
                StatsRefresh::Blocking,
            )?;
            match mv_store.bootstrap(mvcc_bootstrap_conn.clone()) {
                Ok(()) => {}
                Err(LimboError::SchemaUpdated) => {
                    mvcc_bootstrap_conn.force_reparse_schema()?;
                    mv_store.bootstrap(mvcc_bootstrap_conn)?;
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    #[cfg(feature = "conn_raw_api")]
    fn validate_external_restore_wal(
        &self,
        wal: &WalFileShared,
        context: &EncryptionContext,
    ) -> Result<()> {
        use storage::sqlite3_ondisk::{
            parse_wal_frame_header, WAL_FRAME_HEADER_SIZE, WAL_HEADER_SIZE,
        };
        let Some(file) = wal.runtime.file.as_ref() else {
            return Ok(());
        };
        let max_frame = wal.metadata.max_frame.load(Ordering::Acquire);
        if max_frame == 0 {
            return Ok(());
        }
        if wal.page_size() as usize != context.page_size() {
            return Err(LimboError::InvalidArgument(
                "restored WAL page size does not match the database".into(),
            ));
        }
        let context = Arc::new(context.clone());
        let buffer = Arc::new(Buffer::new_temporary(
            context.page_size() + WAL_FRAME_HEADER_SIZE,
        ));
        for frame in 1..=max_frame {
            let offset = WAL_HEADER_SIZE as u64
                + (frame - 1) * (WAL_FRAME_HEADER_SIZE as u64 + wal.page_size() as u64);
            let context = context.clone();
            let complete = Box::new(
                move |result: std::result::Result<(Arc<Buffer>, i32), CompletionError>| {
                    let Ok((buffer, actual)) = result else {
                        return None;
                    };
                    if actual as usize != buffer.len() {
                        return Some(CompletionError::ShortReadWalFrame {
                            offset,
                            expected: buffer.len(),
                            actual: actual as usize,
                        });
                    }
                    let (header, page) = parse_wal_frame_header(buffer.as_slice());
                    context
                        .decrypt_page(page, header.page_number as usize)
                        .err()
                        .map(|_| CompletionError::DecryptionError {
                            page_idx: header.page_number as usize,
                        })
                },
            );
            let completion = file.pread(offset, Completion::new_read(buffer.clone(), complete))?;
            self.io.wait_for_completion(completion)?;
        }
        Ok(())
    }

    #[cfg(feature = "conn_raw_api")]
    fn validate_external_restore_encryption(
        &self,
        key: Option<&EncryptionKey>,
    ) -> Result<Option<EncryptionContext>> {
        // No key checked the header of a locked database yet, and its WAL is
        // not open: a restore would replace state that the open did not load.
        if self.is_locked() {
            return Err(LimboError::NotADB);
        }
        let cipher = self.encryption_cipher();
        if cipher == CipherMode::None {
            if key.is_some() {
                return Err(LimboError::InvalidArgument(
                    "database was opened without encryption".into(),
                ));
            }
            return Ok(None);
        }
        let key = key.ok_or_else(|| {
            LimboError::InvalidArgument("encrypted database requires an encryption key".into())
        })?;
        let mut context = self.pager_state.verify_encryption_key(key)?;
        if self.db_file.size()? == 0 {
            if let Some(page_size) = self.pager_state.page_size() {
                context.set_page_size(page_size);
            }
            return Ok(Some(context));
        }
        let mut state = HeaderAuthenticationState::default();
        let header = self
            .io
            .block(|| self.read_authenticated_header(&mut state, Some(key), None, false))?;
        Ok(header.io_ctx.encryption_context().cloned())
    }

    #[instrument(skip_all, level = Level::DEBUG)]
    pub fn connect(self: &Arc<Database>, opts: ConnectOpts) -> Result<Arc<Connection>> {
        self.connect_with(opts, ConnectionContext::default())
    }

    /// Connects with `opts`, and with `context` as the value that
    /// [`Connection::context`] returns for the connection.
    #[instrument(skip_all, level = Level::DEBUG)]
    pub fn connect_with_context<C: Any + Send + Sync>(
        self: &Arc<Database>,
        opts: ConnectOpts,
        context: Arc<C>,
    ) -> Result<Arc<Connection>> {
        self.connect_with(
            opts,
            ConnectionContext {
                value: Some(context),
                hooks: None,
            },
        )
    }

    /// Connects with `opts`, and with `hooks` as the hooks that the
    /// connection calls, which are also the value that
    /// [`Connection::context`] returns for it.
    pub fn connect_with_hooks<C: ConnectionHooks + Any>(
        self: &Arc<Database>,
        opts: ConnectOpts,
        hooks: Arc<C>,
    ) -> Result<Arc<Connection>> {
        self.connect_with(
            opts,
            ConnectionContext {
                value: Some(hooks.clone()),
                hooks: Some(hooks),
            },
        )
    }

    fn connect_with(
        self: &Arc<Database>,
        opts: ConnectOpts,
        context: ConnectionContext,
    ) -> Result<Arc<Connection>> {
        self._connect(opts, context, false, None, StatsRefresh::Blocking)
    }

    /// Non-blocking [`Self::connect`].
    ///
    /// Pager initialization and key verification can wait on page I/O. The connect-time
    /// ANALYZE stats refresh runs a `SELECT` over `sqlite_stat1`, and that
    /// statement can have to wait: on page I/O, or on another transaction
    /// (a read that speculatively saw a version whose writer is still
    /// preparing waits for that writer at its own commit). `connect` pumps
    /// `io.step()` until the statement finishes, which is only correct when
    /// the other transaction can make progress on its own. In a host that
    /// schedules every connection cooperatively on one thread it cannot:
    /// the wait is an explicit yield asking the host to run *other*
    /// connections, and `io.step()` never does that, so `connect` spins.
    ///
    /// This variant hands every wait back to the caller as
    /// `IOResult::IO(..)`. Drive it like `open_async`: on `IO`, run the host
    /// scheduler if the completion is an explicit yield, wait for the
    /// completion, then call again with the same `state`. The stats refresh
    /// stays best-effort: a failure to prepare or scan `sqlite_stat1` is
    /// logged and the connection is returned without stats.
    ///
    /// Only the first call uses `opts`; later calls resume initialization or
    /// the stats refresh on the same database.
    pub fn connect_async(
        self: &Arc<Database>,
        opts: ConnectOpts,
        state: &mut ConnectAsyncState,
    ) -> IOResultOr<Arc<Connection>> {
        if state
            .database
            .as_ref()
            .is_some_and(|database| !Arc::ptr_eq(database, self))
        {
            return Err(LimboError::InvalidArgument(
                "connect state belongs to another database".into(),
            )
            .into());
        }
        let result = (|| {
            let conn = match &state.conn {
                Some(conn) => conn.clone(),
                None => {
                    if state.opts.is_none() {
                        self.validate_page_codec(opts.page_codec.as_deref())?;
                        state.database = Some(self.clone());
                        state.opts = Some(opts);
                    }
                    let opts = state
                        .opts
                        .as_ref()
                        .expect("initial connect options are set");
                    if self.connects_locked(opts.encryption_key.as_ref(), opts.page_codec.as_ref())
                    {
                        // A locked connection reads nothing, so it has no
                        // stats to load.
                        let opts = state.opts.take().expect("initial connect options are set");
                        let conn = self._connect(
                            opts,
                            ConnectionContext::default(),
                            false,
                            None,
                            StatsRefresh::Deferred,
                        )?;
                        *state = ConnectAsyncState::default();
                        return Ok(IOResult::Done(conn));
                    }
                    if let Some(key) = opts.encryption_key.as_ref().filter(|_| self.is_locked()) {
                        // A connection with a key unlocks a database that an
                        // open without a key left locked. `_init_nonblock`
                        // checks the key of a database that is open.
                        return_if_io!(self.unlock_nonblock(
                            &mut state.unlock,
                            key,
                            OtherUnlock::Wait
                        ));
                    }
                    let pager = return_if_io!(self._init_nonblock(
                        &mut state.init,
                        opts.encryption_key.as_ref(),
                        opts.page_codec.as_ref()
                    ));
                    let opts = state.opts.take().expect("initial connect options are set");
                    let conn = self._connect(
                        opts,
                        ConnectionContext::default(),
                        false,
                        Some(Arc::new(pager)),
                        StatsRefresh::Deferred,
                    )?;
                    state.conn = Some(conn.clone());
                    conn
                }
            };
            match refresh_analyze_stats_nonblock(&conn, &mut state.refresh) {
                Ok(IOResult::IO(io)) => return Ok(IOResult::IO(io)),
                Ok(IOResult::Done(())) => {}
                Err(err) => {
                    tracing::warn!("Failed to refresh analyze stats on connect: {err}");
                }
            }
            *state = ConnectAsyncState::default();
            Ok(IOResult::Done(conn))
        })();
        if result.is_err() {
            *state = ConnectAsyncState::default();
        }
        result
    }

    #[instrument(skip_all, level = Level::DEBUG)]
    fn _connect(
        self: &Arc<Database>,
        opts: ConnectOpts,
        context: ConnectionContext,
        is_mvcc_bootstrap_connection: bool,
        pager: Option<Arc<Pager>>,
        stats: StatsRefresh,
    ) -> Result<Arc<Connection>> {
        let ConnectOpts {
            encryption_key,
            page_codec,
            ..
        } = opts;
        if self.page_codec_id.is_some() && page_codec.is_none() {
            return Err(LimboError::InvalidArgument(
                "database requires an external page codec".to_string(),
            ));
        }
        if self.page_codec_id.is_none() && page_codec.is_some() {
            return Err(LimboError::InvalidArgument(
                "database was opened without an external page codec".to_string(),
            ));
        }
        if let Some(page_codec) = page_codec.as_deref() {
            self.validate_page_codec(Some(page_codec))?;
        }
        let pager = if let Some(pager) = pager {
            pager
        } else {
            if self.connects_locked(encryption_key.as_ref(), page_codec.as_ref()) {
                return self.connect_locked(&opts.role, context);
            }
            if let Some(key) = encryption_key.as_ref().filter(|_| self.is_locked()) {
                // A connection with a key unlocks a database that an open
                // without a key left locked. `_init` checks the key of a
                // database that is open.
                let mut unlock = UnlockState::default();
                self.io
                    .block(|| self.unlock_nonblock(&mut unlock, key, OtherUnlock::Wait))?;
            }
            // Pass encryption key to _init so it can set up encryption context
            // before reading page 1. This is required for reopening encrypted databases.
            Arc::new(self._init(encryption_key.as_ref(), page_codec.clone())?)
        };
        turso_assert!(
            pager.is_authenticated(),
            "connection initialization must authenticate its pager"
        );
        let default_cache_size = pager
            .io
            .block(|| pager.with_header(|header| header.default_page_cache_size))
            .unwrap_or_default()
            .get();
        let role = self.resolve_session_role(&opts.role)?;
        let conn = self.new_connection(
            role,
            is_mvcc_bootstrap_connection,
            pager,
            encryption_key,
            default_cache_size,
            context,
        )?;
        if stats == StatsRefresh::Blocking {
            refresh_analyze_stats(&conn);
        }
        Ok(conn)
    }

    /// Returns the id of the role a new connection runs as. A named role
    /// that does not exist fails the connection.
    fn resolve_session_role(&self, role: &SessionRole) -> Result<RoleId> {
        let SessionRole::Named(name) = role else {
            return Ok(RoleId::SUPERUSER);
        };
        let role = self.dialect().role_by_name(&self.schema.lock(), name);
        match role {
            Some(role) => Ok(role),
            None => Err(LimboError::InvalidArgument(format!(
                "role \"{name}\" does not exist"
            ))),
        }
    }

    /// Returns true when a connection with `encryption_key` and `page_codec`
    /// is locked: it has no key for this encrypted database.
    fn connects_locked(
        &self,
        encryption_key: Option<&EncryptionKey>,
        page_codec: Option<&Arc<dyn PageCodec>>,
    ) -> bool {
        encryption_key.is_none()
            && page_codec.is_none()
            && self.encryption_cipher() != CipherMode::None
    }

    /// Creates a connection without a key to this encrypted database. The
    /// connection is locked: it refuses every statement except
    /// `PRAGMA cipher` and `PRAGMA hexkey`, and its pager refuses all I/O.
    /// It does not see the schema that another connection loaded.
    fn connect_locked(
        self: &Arc<Database>,
        role: &SessionRole,
        context: ConnectionContext,
    ) -> Result<Arc<Connection>> {
        // The roles are stored in the encrypted database.
        if !matches!(role, SessionRole::Superuser) {
            return Err(LimboError::InvalidArgument(
                "a connection without the encryption key of the database cannot use a named role"
                    .into(),
            ));
        }
        let pager = Pager::new(
            self.db_file.clone(),
            None,
            self.io.clone(),
            PageCache::default(),
            self.buffer_pool.clone(),
            self.pager_state.clone(),
        )?;
        pager.enable_encryption(self.opts.enable_encryption);
        turso_assert!(
            !pager.is_authenticated(),
            "a pager without a key cannot read an encrypted database"
        );
        let schema = Arc::new(self.new_schema()?);
        self.build_connection(
            RoleId::SUPERUSER,
            false,
            Arc::new(pager),
            None,
            storage::sqlite3_ondisk::CacheSize::DEFAULT,
            context,
            schema,
            true,
        )
    }

    /// Create a connection and run the blocking connect-time stats refresh.
    /// Hosts that schedule connections cooperatively must use
    /// [`Self::connect_async`] instead; see its docs.
    pub(crate) fn _connect_with_pager_and_default_cache_size(
        self: &Arc<Database>,
        is_mvcc_bootstrap_connection: bool,
        pager: Arc<Pager>,
        encryption_key: Option<EncryptionKey>,
        default_cache_size: i32,
    ) -> Result<Arc<Connection>> {
        let conn = self.new_connection(
            RoleId::SUPERUSER,
            is_mvcc_bootstrap_connection,
            pager,
            encryption_key,
            default_cache_size,
            ConnectionContext::default(),
        )?;
        refresh_analyze_stats(&conn);
        Ok(conn)
    }

    /// Build the `Connection` object. Does not touch the database: the
    /// ANALYZE stats refresh is the caller's job, blocking or not.
    fn new_connection(
        self: &Arc<Database>,
        role: RoleId,
        is_mvcc_bootstrap_connection: bool,
        pager: Arc<Pager>,
        encryption_key: Option<EncryptionKey>,
        default_cache_size: i32,
        context: ConnectionContext,
    ) -> Result<Arc<Connection>> {
        if !pager.shares_database_state(&self.pager_state) {
            return Err(LimboError::InvalidArgument(
                "connection pager belongs to another database".into(),
            ));
        }
        if !pager.is_authenticated() {
            return Err(LimboError::InvalidArgument(
                "connection pager has not completed authentication".into(),
            ));
        }
        let schema = self.schema.lock().clone();
        self.build_connection(
            role,
            is_mvcc_bootstrap_connection,
            pager,
            encryption_key,
            default_cache_size,
            context,
            schema,
            false,
        )
    }

    /// Builds the `Connection` object for [Self::new_connection] and
    /// [Self::connect_locked]. `locked` is true for a connection without the
    /// key of an encrypted database.
    #[allow(clippy::too_many_arguments)]
    fn build_connection(
        self: &Arc<Database>,
        role: RoleId,
        is_mvcc_bootstrap_connection: bool,
        pager: Arc<Pager>,
        encryption_key: Option<EncryptionKey>,
        default_cache_size: i32,
        context: ConnectionContext,
        schema: Arc<Schema>,
        locked: bool,
    ) -> Result<Arc<Connection>> {
        let conn = Arc::new(Connection {
            db: self.clone(),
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
            syms: parking_lot::RwLock::new(SymbolTable::new()),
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
            query_only: AtomicBool::new(false),
            tx_read_only: AtomicBool::new(false),
            vdbe_trace: AtomicBool::new(false),
            dml_require_where: AtomicBool::new(false),
            count_changes: AtomicBool::new(false),
            fts_merge_threshold: AtomicI64::new(crate::index_method::DEFAULT_FTS_MERGE_THRESHOLD),
            dqs_dml: AtomicBool::new(true),
            sequence_inner_retries: AtomicU64::new(0),
            #[cfg(feature = "test_helper")]
            test_nondet_counter: AtomicI64::new(0),
            mv_tx: RwLock::new(None),
            attached_mv_txs: RwLock::new(HashMap::default()),
            #[cfg(any(test, injected_yields))]
            yield_injector: RwLock::new(None),
            #[cfg(any(test, injected_yields))]
            failure_injector: RwLock::new(None),
            #[cfg(any(test, injected_yields))]
            yield_instance_id_counter: AtomicU64::new(1),
            transaction_changes: TransactionChanges::with_io(self.io.clone()),
            maintenance_program_cache:
                crate::incremental::vdbe_maintenance::MaintenanceProgramCache::new(),
            metrics: RwLock::new(ConnectionMetrics::new()),
            nestedness: AtomicI32::new(0),
            compiling_triggers: crate::connection::TriggerStack::new("compilation"),
            executing_triggers: crate::connection::TriggerStack::new("execution"),
            encryption_key: encryption_key.map_or_else(OnceLock::new, OnceLock::from),
            pending_encryption: Mutex::new(None),
            encryption_setup_pending: AtomicBool::new(false),
            encryption_pragmas_disabled: AtomicBool::new(false),
            locked: AtomicBool::new(locked),
            sync_mode: AtomicSyncMode::new(SyncMode::Full),
            temp_store: AtomicTempStore::new(TempStore::Default),
            data_sync_retry: AtomicBool::new(false),
            busy_handler: RwLock::new(BusyHandler::None),
            progress_handler: ProgressHandler::new(),
            query_timeout_ms: AtomicU64::new(0),
            interrupt_requested: AtomicBool::new(false),
            is_mvcc_bootstrap_connection: AtomicBool::new(is_mvcc_bootstrap_connection),
            full_column_names: AtomicBool::new(false),
            short_column_names: AtomicBool::new(true),
            #[cfg(feature = "simulator")]
            subquery_unnesting_mode: crate::connection::AtomicSubqueryUnnestingMode::new(
                crate::connection::SubqueryUnnestingMode::Auto,
            ),
            enable_load_extension: AtomicBool::new(self.can_load_extensions()),
            fk_pragma: AtomicBool::new(false),
            namespace_being_dropped: RwLock::new(None),
            defer_fk_pragma: AtomicBool::new(false),
            fk_deferred_violations: AtomicIsize::new(0),
            triggers_enabled: AtomicBool::new(true),
            writes_stored_values: AtomicBool::new(false),
            n_active_writes: AtomicI32::new(0),
            n_active_root_statements: AtomicI32::new(0),
            n_active_blob_statements: AtomicI32::new(0),
            n_active_read_statements: AtomicI32::new(0),
            n_active_destroy_statements: AtomicI32::new(0),
            n_active_mvcc_commits: AtomicI32::new(0),
            statement_activity: Arc::new(Mutex::new(
                crate::connection::StatementActivity::default(),
            )),
            check_constraints_pragma: AtomicBool::new(false),
            automatic_index_pragma: AtomicBool::new(true),
            vtab_txn_states: RwLock::new(HashSet::default()),
            index_method_tx_cursors: crate::sync::Mutex::new(Vec::new()),
            has_index_method_tx_cursors: crate::sync::atomic::AtomicBool::new(false),
            named_savepoints: RwLock::new(Vec::new()),
            schema_reparse_in_progress: AtomicBool::new(false),
            prepare_context_generation: AtomicU64::new(0),
            session_role: role,
            current_role: RwLock::new(role),
            sequence_currvals: RwLock::new(HashMap::default()),
        });
        // A locked connection counts when it gets its key.
        if !locked {
            self.n_connections
                .fetch_add(1, crate::sync::atomic::Ordering::SeqCst);
        }
        let builtin_syms = self.builtin_syms.read();
        // add built-in extensions symbols to the connection to prevent having to load each time
        conn.syms.write().extend(&builtin_syms);
        Ok(conn)
    }

    pub fn is_readonly(&self) -> bool {
        self.open_flags().contains(OpenFlags::ReadOnly)
    }

    /// The flags of the open, with `ReadOnly` when the open found an
    /// autovacuum database while the autovacuum feature is off.
    pub(crate) fn open_flags(&self) -> OpenFlags {
        if self.forced_read_only.load(Ordering::Acquire) {
            self.open_flags | OpenFlags::ReadOnly
        } else {
            self.open_flags
        }
    }

    /// Non-blocking read of the 512-byte database file header (page 1's
    /// header region). Yields the read completion via the supplied state until
    /// it finishes. The header may not be complete, in which case a
    /// [`DbHeaderRead::Short`] is returned.
    fn read_db_header_buf(&self, st: &mut DbHeaderReadState) -> IOResultOr<DbHeaderRead> {
        loop {
            match st {
                DbHeaderReadState::Start => {
                    turso_assert!(
                        PageSize::MIN % 512 == 0,
                        "header read must be a multiple of 512 for O_DIRECT"
                    );
                    let buf = Arc::new(Buffer::new_temporary(PageSize::MIN as usize));
                    let bytes_read = Arc::new(AtomicUsize::new(0));
                    // A short read is not an error of the completion here. An
                    // I/O back end that completes the read later, such as
                    // io_uring, gives the error of the completion to the caller
                    // that waits for it, and then this state machine does not
                    // run again to return `DbHeaderRead::Short`.
                    let c = {
                        let bytes_read = bytes_read.clone();
                        Completion::new_read(buf.clone(), move |res| {
                            if let Ok((_buf, n)) = res {
                                bytes_read.store(n as usize, Ordering::Release);
                            }
                            None
                        })
                    };
                    let c = self.db_file.read_header(c)?;
                    *st = DbHeaderReadState::Reading {
                        buf,
                        completion: c,
                        bytes_read,
                    };
                }
                DbHeaderReadState::Reading { completion, .. } => {
                    if let Some(err) = completion.get_error() {
                        return Err(err.into());
                    }
                    if !completion.succeeded() {
                        io_yield_one!(completion.clone());
                    }
                    let DbHeaderReadState::Reading {
                        buf, bytes_read, ..
                    } = std::mem::take(st)
                    else {
                        unreachable!("header read state must be Reading here");
                    };
                    let expected = buf.len();
                    let actual = bytes_read.load(Ordering::Acquire);
                    if actual >= expected {
                        return Ok(IOResult::Done(DbHeaderRead::Full(buf)));
                    }
                    return Ok(IOResult::Done(DbHeaderRead::Short {
                        buf,
                        len: actual,
                        err: CompletionError::ShortRead {
                            page_idx: 1, // header is on page 1
                            expected,
                            actual,
                        },
                    }));
                }
            }
        }
    }

    /// Determine the actual page size, in order of preference:
    /// 1. From the WAL header if it exists and is initialized
    /// 2. From `header_page_size` (read from the DB header by the caller) if
    ///    the database is initialized
    ///
    /// Otherwise, fall back to, in order of preference:
    /// 1. From the requested page size if it is provided
    /// 2. PageSize::default(), i.e. 4096
    fn determine_actual_page_size(
        &self,
        shared_wal: &WalFileShared,
        requested_page_size: Option<usize>,
        header_page_size: Option<PageSize>,
    ) -> Result<PageSize> {
        if shared_wal.metadata.enabled.load(Ordering::SeqCst) {
            let size_in_wal = shared_wal.page_size();
            if size_in_wal != 0 {
                let Some(page_size) = PageSize::new(size_in_wal) else {
                    bail_corrupt_error!("invalid page size in WAL: {size_in_wal}");
                };
                return Ok(page_size);
            }
        }
        if let Some(page_size) = header_page_size {
            Ok(page_size)
        } else {
            let Some(size) = requested_page_size else {
                return Ok(PageSize::default());
            };
            let Some(page_size) = PageSize::new(size as u32) else {
                bail_corrupt_error!("invalid requested page size: {size}");
            };
            Ok(page_size)
        }
    }

    #[cfg(all(unix, target_pointer_width = "64", target_os = "macos"))]
    fn filesystem_type_allows_shared_wal(fs_type: &str) -> bool {
        // Network and distributed filesystems where mmap'd shared memory
        // cannot guarantee cross-process coherency.
        !matches!(
            fs_type,
            "nfs" | "smbfs" | "afpfs" | "webdav" | "cifs" | "acfs"
        )
    }

    #[cfg(all(
        unix,
        target_pointer_width = "64",
        not(any(target_os = "linux", target_os = "android")),
        not(target_os = "macos")
    ))]
    fn filesystem_type_allows_shared_wal(_fs_type: &str) -> bool {
        true
    }

    #[cfg(all(
        unix,
        target_pointer_width = "64",
        any(target_os = "linux", target_os = "android")
    ))]
    pub(crate) fn filesystem_magic_allows_shared_wal(filesystem_magic: libc::c_long) -> bool {
        const AFS_SUPER_MAGIC: libc::c_long = 0x5346_414f;
        const CIFS_SUPER_MAGIC: libc::c_long = 0xFF53_4D42u32 as libc::c_long;
        const CODA_SUPER_MAGIC: libc::c_long = 0x7375_7245;
        const CEPH_SUPER_MAGIC: libc::c_long = 0x00C3_6400;
        const GFS2_SUPER_MAGIC: libc::c_long = 0x0116_1970;
        const LUSTRE_SUPER_MAGIC: libc::c_long = 0x0BD0_0BD0;
        const NCP_SUPER_MAGIC: libc::c_long = 0x564c;
        const NFS_SUPER_MAGIC: libc::c_long = 0x6969;
        const OCFS2_SUPER_MAGIC: libc::c_long = 0x7461_636f;
        const SMB2_SUPER_MAGIC: libc::c_long = 0xFE53_4D42u32 as libc::c_long;
        const V9FS_SUPER_MAGIC: libc::c_long = 0x0102_1997;

        !matches!(
            filesystem_magic,
            AFS_SUPER_MAGIC
                | CIFS_SUPER_MAGIC
                | CODA_SUPER_MAGIC
                | CEPH_SUPER_MAGIC
                | GFS2_SUPER_MAGIC
                | LUSTRE_SUPER_MAGIC
                | NCP_SUPER_MAGIC
                | NFS_SUPER_MAGIC
                | OCFS2_SUPER_MAGIC
                | SMB2_SUPER_MAGIC
                | V9FS_SUPER_MAGIC
        )
    }

    #[cfg(all(
        unix,
        target_pointer_width = "64",
        any(target_os = "linux", target_os = "android")
    ))]
    pub(crate) fn path_allows_shared_wal_coordination(path: &Path) -> Result<bool> {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;

        let probe_path = if path.exists() {
            path
        } else {
            path.parent()
                .filter(|parent| !parent.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."))
        };
        let c_path = CString::new(probe_path.as_os_str().as_bytes()).map_err(|_| {
            LimboError::InvalidArgument(format!(
                "path contains interior NUL bytes: {}",
                probe_path.display()
            ))
        })?;
        let mut stat = std::mem::MaybeUninit::<libc::statfs>::uninit();
        let rc = unsafe { libc::statfs(c_path.as_ptr(), stat.as_mut_ptr()) };
        if rc != 0 {
            return Err(io_error(
                std::io::Error::last_os_error(),
                "statfs shared WAL coordination path",
            ));
        }
        let stat = unsafe { stat.assume_init() };
        Ok(Self::filesystem_magic_allows_shared_wal(
            stat.f_type as libc::c_long,
        ))
    }

    #[cfg(all(
        unix,
        target_pointer_width = "64",
        not(any(target_os = "linux", target_os = "android"))
    ))]
    pub(crate) fn path_allows_shared_wal_coordination(path: &Path) -> Result<bool> {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;

        let probe_path = if path.exists() {
            path
        } else {
            path.parent()
                .filter(|parent| !parent.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."))
        };
        let c_path = CString::new(probe_path.as_os_str().as_bytes()).map_err(|_| {
            LimboError::InvalidArgument(format!(
                "path contains interior NUL bytes: {}",
                probe_path.display()
            ))
        })?;
        let mut stat = std::mem::MaybeUninit::<libc::statfs>::uninit();
        let rc = unsafe { libc::statfs(c_path.as_ptr(), stat.as_mut_ptr()) };
        if rc != 0 {
            return Err(io_error(
                std::io::Error::last_os_error(),
                "statfs shared WAL coordination path",
            ));
        }
        let stat = unsafe { stat.assume_init() };
        // macOS and other BSDs expose the filesystem type as a
        // null-terminated string in f_fstypename rather than an
        // integer magic number.
        let fs_type = unsafe {
            std::ffi::CStr::from_ptr(stat.f_fstypename.as_ptr())
                .to_str()
                .unwrap_or("")
        };
        Ok(Self::filesystem_type_allows_shared_wal(fs_type))
    }

    #[cfg(all(target_os = "windows", target_pointer_width = "64"))]
    pub(crate) fn path_allows_shared_wal_coordination(path: &Path) -> Result<bool> {
        use std::iter::once;
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Storage::FileSystem::{GetDriveTypeW, GetVolumePathNameW};

        const DRIVE_REMOVABLE: u32 = 2;
        const DRIVE_FIXED: u32 = 3;
        const DRIVE_REMOTE: u32 = 4;
        const DRIVE_RAMDISK: u32 = 6;

        let probe_path = if path.exists() {
            path.to_path_buf()
        } else {
            path.parent()
                .filter(|parent| !parent.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."))
                .to_path_buf()
        };
        let probe_path = if probe_path.is_absolute() {
            probe_path
        } else {
            std::env::current_dir()
                .map_err(|err| io_error(err, "resolve shared WAL coordination path"))?
                .join(probe_path)
        };
        let probe_path_wide: Vec<u16> = probe_path
            .as_os_str()
            .encode_wide()
            .chain(once(0))
            .collect();
        let mut volume_path = vec![0u16; 261];
        let result = unsafe {
            GetVolumePathNameW(
                probe_path_wide.as_ptr(),
                volume_path.as_mut_ptr(),
                volume_path.len() as u32,
            )
        };
        if result == 0 {
            return Err(io_error(
                std::io::Error::last_os_error(),
                "GetVolumePathNameW shared WAL coordination path",
            ));
        }

        let drive_type = unsafe { GetDriveTypeW(volume_path.as_ptr()) };
        Ok(
            matches!(drive_type, DRIVE_FIXED | DRIVE_RAMDISK | DRIVE_REMOVABLE)
                && drive_type != DRIVE_REMOTE,
        )
    }

    #[cfg(host_shared_wal)]
    pub(crate) fn shared_wal_coordination(
        &self,
    ) -> Result<Option<Arc<MappedSharedWalCoordination>>> {
        let shared_wal = self.shared_wal.read();
        if !shared_wal.metadata.enabled.load(Ordering::Acquire) {
            return Ok(None);
        }
        drop(shared_wal);
        self.open_shared_wal_coordination_inner()
    }

    #[cfg(not(host_shared_wal))]
    pub(crate) fn shared_wal_coordination(&self) -> Result<Option<()>> {
        Ok(None)
    }

    #[cfg(host_shared_wal)]
    pub(crate) fn open_shared_wal_coordination_for_open(
        &self,
    ) -> Result<Option<Arc<MappedSharedWalCoordination>>> {
        self.open_shared_wal_coordination_inner()
    }

    #[cfg(host_shared_wal)]
    fn open_shared_wal_coordination_inner(
        &self,
    ) -> Result<Option<Arc<MappedSharedWalCoordination>>> {
        if !self.opts.enable_multiprocess_wal {
            return Ok(None);
        }
        if !self.io.supports_shared_wal_coordination() {
            return Err(LimboError::InvalidArgument(format!(
                "experimental multiprocess WAL is not supported by the active IO backend for '{}'",
                self.path
            )));
        }
        if is_memory_like(&self.path) || is_memory_like(&self.wal_path) {
            return Err(LimboError::InvalidArgument(format!(
                "experimental multiprocess WAL is not supported for in-memory database path '{}'",
                self.path
            )));
        }
        if !Self::path_allows_shared_wal_coordination(Path::new(&self.path))? {
            return Err(LimboError::InvalidArgument(format!(
                "experimental multiprocess WAL is not supported on the filesystem backing '{}'",
                self.path
            )));
        }
        if let Some(authority) = self.shared_wal_coordination.get() {
            return Ok(Some(authority.clone()));
        }

        let path = storage::wal::coordination_path_for_wal_path(&self.wal_path);
        let authority = if self.open_flags().contains(OpenFlags::ReadOnly) {
            let Some(authority) = MappedSharedWalCoordination::open_existing(
                &self.io,
                std::path::Path::new(&path),
                64,
            )?
            else {
                // Read-only opens cannot create `.tshm`. If no shared
                // coordination file exists, degrade to the legacy read-only WAL
                // path rather than failing the open. This keeps binding-level
                // option plumbing advisory for readers while writable opens
                // still enforce the stricter multiprocess contract.
                return Ok(None);
            };
            Arc::new(authority)
        } else {
            Arc::new(MappedSharedWalCoordination::create_or_open(
                &self.io,
                std::path::Path::new(&path),
                64,
            )?)
        };
        let _ = self.shared_wal_coordination.set(authority.clone());
        Ok(Some(
            self.shared_wal_coordination
                .get()
                .cloned()
                .unwrap_or(authority),
        ))
    }

    pub fn shared_wal_open_telemetry(&self) -> Result<SharedWalOpenTelemetry> {
        let shared_wal = self.shared_wal.read();
        let loaded_from_disk_scan = shared_wal
            .metadata
            .loaded_from_disk_scan
            .load(Ordering::Acquire);
        let reopened_max_frame = shared_wal.metadata.max_frame.load(Ordering::Acquire);
        let reopened_nbackfills = shared_wal.metadata.nbackfills.load(Ordering::Acquire);
        let reopened_checkpoint_seq = shared_wal.metadata.wal_header.lock().checkpoint_seq;
        drop(shared_wal);

        #[cfg(host_shared_wal)]
        let (coordination_open_mode, sanitized_backfill_proof_on_open) =
            if let Some(authority) = self.shared_wal_coordination()? {
                let mode = match authority.open_mode() {
                storage::shared_wal_coordination::SharedWalCoordinationOpenMode::Exclusive => {
                    SharedWalCoordinationOpenTelemetryMode::Exclusive
                }
                storage::shared_wal_coordination::SharedWalCoordinationOpenMode::MultiProcess => {
                    SharedWalCoordinationOpenTelemetryMode::MultiProcess
                }
            };
                (Some(mode), authority.sanitized_backfill_proof_on_open())
            } else {
                (None, false)
            };
        #[cfg(not(host_shared_wal))]
        let (coordination_open_mode, sanitized_backfill_proof_on_open) = (None, false);

        Ok(SharedWalOpenTelemetry {
            loaded_from_disk_scan,
            reopened_max_frame,
            reopened_nbackfills,
            reopened_checkpoint_seq,
            coordination_open_mode,
            sanitized_backfill_proof_on_open,
        })
    }

    /// The address of the WAL state that the connections of this database
    /// share, to compare with [Pager::wal_shared_ptr].
    #[cfg(feature = "test_helper")]
    pub fn shared_wal_ptr(&self) -> usize {
        Arc::as_ptr(&self.shared_wal) as usize
    }

    /// Indexes of the WAL read-lock slots that a connection of this database
    /// holds.
    #[cfg(feature = "test_helper")]
    pub fn wal_read_slots_with_readers(&self) -> Vec<usize> {
        self.shared_wal.read().read_slots_with_readers()
    }

    /// The oldest WAL frame that a reader in any process holds, or `None` if
    /// no reader holds a WAL frame.
    #[cfg(all(feature = "test_helper", host_shared_wal))]
    pub fn shared_wal_min_active_reader_frame(&self) -> Option<u64> {
        self.shared_wal_coordination_for_tests()
            .min_active_reader_frame()
    }

    /// Whether a reader in any process reads only the database file.
    #[cfg(all(feature = "test_helper", host_shared_wal))]
    pub fn shared_wal_has_active_db_file_reader(&self) -> bool {
        self.shared_wal_coordination_for_tests()
            .has_active_db_file_reader()
    }

    /// The number of shared WAL frame index blocks that page lookups scanned
    /// since the previous call.
    #[cfg(all(feature = "test_helper", host_shared_wal))]
    pub fn take_shared_wal_frame_index_blocks_scanned(&self) -> u64 {
        self.shared_wal_coordination_for_tests()
            .take_frame_index_blocks_scanned_for_tests()
    }

    #[cfg(all(feature = "test_helper", host_shared_wal))]
    fn shared_wal_coordination_for_tests(&self) -> Arc<MappedSharedWalCoordination> {
        self.shared_wal_coordination()
            .unwrap()
            .expect("the database must use shared WAL coordination")
    }

    #[cfg(feature = "simulator")]
    pub fn shared_wal_snapshot_for_testing(&self) -> Result<Option<SharedWalTestingSnapshot>> {
        #[cfg(host_shared_wal)]
        if let Some(authority) = self.shared_wal_coordination()? {
            let snapshot = authority.snapshot();
            return Ok(Some(SharedWalTestingSnapshot {
                max_frame: snapshot.max_frame,
                nbackfills: snapshot.nbackfills,
                checkpoint_seq: snapshot.checkpoint_seq,
                frame_index_overflowed: authority.frame_index_overflowed(),
            }));
        }

        Ok(None)
    }

    #[cfg(feature = "simulator")]
    pub fn shared_wal_find_frame_for_testing(&self, page_id: u64) -> Result<Option<u64>> {
        #[cfg(host_shared_wal)]
        if let Some(authority) = self.shared_wal_coordination()? {
            let snapshot = authority.snapshot();
            return Ok(authority.find_frame(page_id, 0, snapshot.max_frame, None));
        }

        Ok(None)
    }

    #[cfg(feature = "simulator")]
    pub fn local_wal_find_frame_for_testing(&self, page_id: u64) -> Result<Option<u64>> {
        let shared = self.shared_wal.read();
        let max_frame = shared.metadata.max_frame.load(Ordering::Acquire);
        let frame_cache = shared.runtime.frame_cache.lock();
        Ok(frame_cache.get(&page_id).and_then(|frames| {
            frames
                .iter()
                .rfind(|&&frame_id| frame_id <= max_frame)
                .copied()
        }))
    }

    #[cfg(feature = "simulator")]
    pub fn local_wal_max_frame_for_testing(&self) -> Result<u64> {
        Ok(self
            .shared_wal
            .read()
            .metadata
            .max_frame
            .load(Ordering::Acquire))
    }

    #[cfg(feature = "simulator")]
    pub fn clear_backfill_proof_for_testing(&self) -> Result<()> {
        #[cfg(host_shared_wal)]
        {
            let authority = self.shared_wal_coordination()?.ok_or_else(|| {
                LimboError::InternalError("shared WAL authority is unavailable".into())
            })?;
            authority.clear_backfill_proof();
            Ok(())
        }

        #[cfg(not(host_shared_wal))]
        {
            Err(LimboError::InternalError(
                "shared WAL authority is unavailable on this platform".into(),
            ))
        }
    }

    pub(crate) fn build_wal(
        &self,
        last_checksum_and_max_frame: ((u32, u32), u64),
        buffer_pool: Arc<BufferPool>,
    ) -> Result<Arc<dyn Wal>> {
        #[cfg(host_shared_wal)]
        if let Some(authority) = self.shared_wal_coordination()? {
            return Ok(Arc::new(WalFile::new_with_shared_coordination(
                self.io.clone(),
                self.shared_wal.clone(),
                authority,
                last_checksum_and_max_frame,
                buffer_pool,
            )));
        }

        Ok(Arc::new(WalFile::new(
            self.io.clone(),
            self.shared_wal.clone(),
            last_checksum_and_max_frame,
            buffer_pool,
        )))
    }

    fn init_pager(&self, header: AuthenticatedHeader) -> Result<Pager> {
        // The WAL of a locked database is not open yet, so a pager would read
        // old pages and write past the WAL. Only the steps that unlock the
        // database build a pager before it is open.
        turso_assert!(
            !matches!(*self.open_lock.lock(), OpenLock::Locked { .. }),
            "a locked database gives no pager before a key unlocks it"
        );
        let shared_wal = self.shared_wal.read();
        let wal_enabled = shared_wal.metadata.enabled.load(Ordering::SeqCst);
        let last_checksum_and_max_frame = shared_wal.last_checksum_and_max_frame();
        drop(shared_wal);
        let pager_wal = if wal_enabled {
            Some(self.build_wal(last_checksum_and_max_frame, self.buffer_pool.clone())?)
        } else {
            None
        };
        let mut pager = Pager::new(
            self.db_file.clone(),
            pager_wal,
            self.io.clone(),
            PageCache::default(),
            self.buffer_pool.clone(),
            self.pager_state.clone(),
        )?;
        pager.set_authenticated_header(header)?;
        pager.enable_encryption(self.opts.enable_encryption);
        if self.initialized() {
            self.buffer_pool
                .finalize_with_page_size(pager.get_page_size_unchecked().get() as usize)?;
        }
        Ok(pager)
    }

    fn read_authenticated_header(
        &self,
        st: &mut HeaderAuthenticationState,
        encryption_key: Option<&EncryptionKey>,
        page_codec: Option<&Arc<dyn PageCodec>>,
        use_cached_header: bool,
    ) -> IOResultOr<AuthenticatedHeader> {
        if encryption_key.is_some() && page_codec.is_some() {
            return Err(LimboError::InvalidArgument(
                "built-in encryption cannot be combined with an external page codec".to_string(),
            )
            .into());
        }
        let cipher = self.pager_state.encryption_cipher();
        if cipher == CipherMode::None && encryption_key.is_some() {
            return Err(LimboError::InvalidArgument(
                "database was opened without encryption".into(),
            )
            .into());
        }
        if cipher != CipherMode::None && encryption_key.is_none() {
            return Err(LimboError::InvalidArgument(
                "encrypted database requires an encryption key".into(),
            )
            .into());
        }
        if encryption_key.is_some() && !self.opts.enable_encryption {
            return Err(
                LimboError::InvalidArgument("encryption is an opt in feature".into()).into(),
            );
        }
        loop {
            match st {
                HeaderAuthenticationState::ReadHeader(hdr_st) => {
                    if let Some(key) = encryption_key {
                        // Without a sample, no key was verified yet, and only
                        // page 1 can verify this one.
                        if let Some(page_size) = self
                            .pager_state
                            .page_size()
                            .filter(|_| use_cached_header && self.pager_state.has_verifier())
                        {
                            // The key check needs no I/O, so a wrong key fails before any read.
                            let mut context = self.pager_state.verify_encryption_key(key)?;
                            // Then read the header of an initialized database, although the page
                            // size is cached. A connect then first waits for this read, before
                            // its pager takes the WAL read lock for page 1, as for a plaintext
                            // database. A host that suspends a connect in its first read
                            // suspends it without that lock, so a blocking checkpoint that runs
                            // meanwhile does not find a WAL reader. An MVCC checkpoint checks for
                            // WAL readers only at its WAL step, after it has started.
                            if self.initialized() {
                                return_if_io!(self.read_db_header_buf(hdr_st));
                            }
                            context.set_page_size(page_size);
                            let mut io_ctx = IOContext::default();
                            io_ctx.set_encryption(context);
                            return Ok(IOResult::Done(AuthenticatedHeader {
                                database: self.pager_state.clone(),
                                cipher,
                                page_size,
                                reserved_space: Some(cipher.metadata_size() as u8),
                                io_ctx,
                            }));
                        }

                        // Read the 512-byte header to recover the page size and reserved-space
                        // byte before reading the complete encrypted page.
                        let header = return_if_io!(self.read_db_header_buf(hdr_st));
                        let (reserved_space, page_size) =
                            Self::plain_header_page_info(&header, true)?;
                        if !use_cached_header
                            && (reserved_space as usize != cipher.metadata_size()
                                || self
                                    .pager_state
                                    .page_size()
                                    .is_some_and(|current| current != page_size))
                        {
                            return Err(LimboError::InvalidArgument(
                                "external restore cannot change the encrypted database page layout"
                                    .into(),
                            )
                            .into());
                        }
                        if reserved_space as usize != cipher.metadata_size() {
                            return Err(LimboError::InvalidArgument(
                                "encryption cipher does not match the database reserved bytes"
                                    .into(),
                            )
                            .into());
                        }
                        // Set up encryption context BEFORE decoding the full header page.
                        // For encrypted databases, page 1 has:
                        // - Bytes 0-15: Turso magic header (replaces SQLite magic)
                        // - Bytes 16-99: Unencrypted header metadata
                        // - Bytes 100+: Encrypted content and per-page encryption metadata
                        // The encryption context is needed to properly decrypt page 1 when reopening.
                        let mut io_ctx = IOContext::default();
                        io_ctx.set_encryption(EncryptionContext::new(
                            cipher,
                            key,
                            page_size.get() as usize,
                        )?);
                        // Keep this authentication read out of the page cache. Normal pager
                        // reads must still choose the current page from the WAL or database file.
                        let buf = Arc::new(Buffer::new_temporary(page_size.get() as usize));
                        let completion = new_header_read_completion(buf.clone());
                        let completion = self.db_file.read_page(1, &io_ctx, completion)?;
                        *st = HeaderAuthenticationState::ReadPage1 {
                            database: self.pager_state.clone(),
                            buf,
                            completion,
                            io_ctx,
                        };
                        continue;
                    }

                    let (mut reserved_space, header_page_size) = if self.initialized() {
                        let header = return_if_io!(self.read_db_header_buf(hdr_st));
                        if let Some(codec) = page_codec {
                            // A codec may transform the magic bytes, so a short codec
                            // file cannot be judged here.
                            if let Some(err) = header.short_read() {
                                return Err(err.into());
                            }
                            let info = codec.bootstrap_page_info(header.bytes())?;
                            let page_size = u32::try_from(info.page_size)
                                .ok()
                                .and_then(PageSize::new)
                                .ok_or_else(|| {
                                    LimboError::InvalidArgument(format!(
                                        "page codec reported invalid page size {}",
                                        info.page_size
                                    ))
                                })?;
                            if !page_size.has_valid_reserved_space(info.reserved_space) {
                                return Err(LimboError::InvalidArgument(format!(
                                    "page codec reported invalid reserved space {} for page size {}",
                                    info.reserved_space,
                                    page_size.get()
                                )).into());
                            }
                            (Some(info.reserved_space), Some(page_size))
                        } else {
                            let (reserved, size) = Self::plain_header_page_info(&header, false)?;
                            (Some(reserved), Some(size))
                        }
                    } else {
                        (None, self.pager_state.page_size())
                    };
                    let page_size = self.determine_actual_page_size(
                        &self.shared_wal.read(),
                        None,
                        header_page_size,
                    )?;
                    let mut io_ctx = IOContext::default();
                    if reserved_space.is_some_and(|space| space != CHECKSUM_REQUIRED_RESERVED_BYTES)
                    {
                        // Disable checksums when the required reserved bytes are not present.
                        io_ctx.reset_checksum();
                    }
                    if let Some(codec) = page_codec {
                        let required = codec.required_reserved_bytes();
                        if let Some(reserved) = reserved_space {
                            if reserved != required {
                                return Err(LimboError::InvalidArgument(format!(
                                    "page codec requires exactly {required} reserved bytes, but database provides {reserved}"
                                )).into());
                            }
                        } else if !page_size.has_valid_reserved_space(required) {
                            return Err(LimboError::InvalidArgument(format!(
                                "page codec requires {} reserved bytes, which leaves less than {} usable bytes for page size {}",
                                required, PageSize::MIN_USABLE_SPACE, page_size.get()
                            )).into());
                        }
                        io_ctx.set_page_codec(codec.clone());
                        reserved_space = Some(required);
                    }
                    return Ok(IOResult::Done(AuthenticatedHeader {
                        database: self.pager_state.clone(),
                        cipher,
                        page_size,
                        reserved_space,
                        io_ctx,
                    }));
                }
                HeaderAuthenticationState::ReadPage1 { completion, .. } => {
                    if let Some(err) = completion.get_error() {
                        return Err(err.into());
                    }
                    if !completion.succeeded() {
                        io_yield_one!(completion.clone());
                    }
                    let HeaderAuthenticationState::ReadPage1 {
                        database,
                        buf,
                        io_ctx,
                        ..
                    } = std::mem::take(st)
                    else {
                        unreachable!("state is ReadPage1");
                    };
                    let header = bytemuck::from_bytes::<DatabaseHeader>(
                        &buf.as_slice()[..DatabaseHeader::SIZE],
                    );
                    // The key decrypted page 1, so it is the key of the
                    // database. A database that was opened without a key keeps
                    // a sample now, to check later keys without I/O.
                    if let Some(key) = encryption_key {
                        database.set_verifier_from_page_1_key(key)?;
                    }
                    return Ok(IOResult::Done(AuthenticatedHeader {
                        database,
                        cipher,
                        page_size: header.page_size,
                        reserved_space: Some(header.reserved_space),
                        io_ctx,
                    }));
                }
            }
        }
    }

    /// Recovers the page size and reserved-space byte from a database header
    /// that is not handled by a page codec.
    ///
    /// The magic bytes are not judged here: an encrypted database carries the
    /// Turso prefix instead. The magic is checked at open validation, where
    /// the key is known.
    fn plain_header_page_info(header: &DbHeaderRead, encrypted: bool) -> Result<(u8, PageSize)> {
        // SQLite zero-fills a file shorter than a page before judging its
        // header (btree.c lockBtree), so a short file is judged the same way.
        let mut bytes = [0u8; DatabaseHeader::SIZE];
        let read = header.bytes();
        let len = read.len().min(bytes.len());
        bytes[..len].copy_from_slice(&read[..len]);

        let reserved = bytes[20];
        let page_size = PageSize::new_from_header_u16(u16::from_be_bytes([bytes[16], bytes[17]]));

        let judge_as_sqlite = !encrypted && !bytes.starts_with(TURSO_HEADER_PREFIX);
        if judge_as_sqlite
            && !page_size
                .as_ref()
                .is_ok_and(|page_size| page_size.has_valid_reserved_space(reserved))
        {
            return Err(LimboError::NotADB);
        }
        if let Some(err) = header.short_read() {
            return Err(err.into());
        }
        Ok((reserved, page_size?))
    }

    #[cfg(feature = "fs")]
    pub fn io_for_path(path: &str) -> Result<Arc<dyn IO>> {
        let io: Arc<dyn IO> = if is_memory_like(path.trim()) {
            Arc::new(MemoryIO::new())
        } else {
            Arc::new(PlatformIO::new()?)
        };
        Ok(io)
    }

    #[cfg(feature = "fs")]
    pub fn io_for_vfs<S: AsRef<str> + std::fmt::Display>(vfs: S) -> Result<Arc<dyn IO>> {
        if let Some(io) = crate::io::get_registered_io(vfs.as_ref()) {
            return Ok(io);
        }
        let vfsmods = ext::add_builtin_vfs_extensions(None)?;
        let io: Arc<dyn IO> = match vfsmods
            .iter()
            .find(|v| v.0 == vfs.as_ref())
            .map(|v| v.1.clone())
        {
            Some(vfs) => vfs,
            None => match vfs.as_ref() {
                "memory" => Arc::new(MemoryIO::new()),
                #[cfg(feature = "io_memory_yield")]
                "memory_yield" => Arc::new(MemoryYieldIO::new()),
                "syscall" => Arc::new(SyscallIO::new()?),
                #[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
                "io_uring" => Arc::new(UringIO::new()?),
                #[cfg(all(target_os = "windows", feature = "experimental_win_iocp", not(miri)))]
                "experimental_win_iocp" => Arc::new(WindowsIOCP::new()?),

                other => {
                    return Err(LimboError::InvalidArgument(format!("no such VFS: {other}")));
                }
            },
        };
        Ok(io)
    }

    /// Open a new database file with optionally specifying a VFS without an existing database
    /// connection and symbol table to register extensions.
    #[cfg(feature = "fs")]
    pub fn open_new<S>(
        path: &str,
        vfs: Option<S>,
        flags: OpenFlags,
        opts: DatabaseOpts,
        encryption_opts: Option<EncryptionOpts>,
        dialect: Arc<dyn Dialect>,
    ) -> Result<(Arc<dyn IO>, Arc<Database>)>
    where
        S: AsRef<str> + std::fmt::Display,
    {
        let io = vfs
            .map(|vfs| Self::io_for_vfs(vfs))
            .or_else(|| Some(Self::io_for_path(path)))
            .transpose()?
            .unwrap();
        let db =
            Self::open_file_with_flags(io.clone(), path, flags, opts, encryption_opts, dialect)?;
        Ok((io, db))
    }

    #[inline]
    pub(crate) fn initialized(&self) -> bool {
        self.pager_state.initialized()
    }

    pub(crate) fn can_load_extensions(&self) -> bool {
        self.opts.enable_load_extension
    }

    #[inline]
    pub(crate) fn with_schema_mut<T>(&self, f: impl FnOnce(&mut Schema) -> Result<T>) -> Result<T> {
        let mut schema_ref = self.schema.lock();
        let schema = Schema::try_make_mut(&mut schema_ref)?;
        f(schema)
    }

    /// An empty schema for this database, which shares the ranks of its enum
    /// types with the others.
    pub(crate) fn new_schema(&self) -> Result<Schema> {
        let mut schema = self
            .dialect
            .new_schema(self.experimental_custom_types_enabled())?;
        schema.set_enum_ranks(Arc::clone(&self.enum_ranks));
        Ok(schema)
    }

    pub(crate) fn replace_schema(&self, schema: Arc<Schema>) {
        *self.schema.lock() = schema;
    }

    /// Replaces the shared schema with `schema` if it is still `expected`, the schema that was
    /// read earlier. Returns whether it replaced it.
    #[cfg(feature = "conn_raw_api")]
    pub(crate) fn replace_schema_if_unchanged(
        &self,
        expected: &Arc<Schema>,
        schema: Arc<Schema>,
    ) -> bool {
        let mut current = self.schema.lock();
        if !Arc::ptr_eq(&current, expected) {
            return false;
        }
        *current = schema;
        true
    }

    /// Register an `InternalVirtualTable` into this database's catalog. The
    /// table is visible to connections opened after this call and is queryable
    /// like any other table.
    ///
    /// Intended for callers that want to surface state as a queryable table
    /// without going through `CREATE VIRTUAL TABLE` — for example, extensions
    /// contributing metadata tables or alternative-dialect catalogs.
    ///
    /// Call before opening connections. Connections that already exist will
    /// not pick up the new table unless they re-read the shared schema (e.g.
    /// via the usual schema-change path).
    pub fn register_internal_vtab<T>(&self, table: T) -> Result<String>
    where
        T: InternalVirtualTable + 'static,
    {
        self.with_schema_mut(|schema| schema.register_internal_vtab(table))
    }

    /// Whether a REAL can be NaN in this database, from its dialect.
    pub(crate) fn nan_policy(&self) -> crate::types::NanPolicy {
        crate::types::NanPolicy::for_dialect(self.dialect.as_ref())
    }

    /// The SQL dialect this database was opened with.
    pub fn dialect(&self) -> Arc<dyn Dialect> {
        self.dialect.clone()
    }

    /// The SQL dialect this database was opened with, as a reference.
    pub(crate) fn dialect_ref(&self) -> &dyn Dialect {
        self.dialect.as_ref()
    }

    pub fn register_virtual_table(&self, table: Arc<VirtualTable>) -> Result<String> {
        let name = table.name.clone();
        self.with_schema_mut(|schema| schema.add_virtual_table(NamespaceId::ROOT, table))?;
        Ok(name)
    }

    /// The schema that new connections start with.
    ///
    /// The lock of an encrypted database does not apply to this method. A
    /// caller without the key, for example one with a locked connection (see
    /// [crate::Connection::is_locked]), gets the schema after another
    /// connection unlocks the database. The lock keeps a caller without the
    /// key from reading the files, not from reading the memory of the
    /// process. While the database is locked, the schema has none of the
    /// tables of the database file.
    pub fn clone_schema(&self) -> Arc<Schema> {
        let schema = self.schema.lock();
        schema.clone()
    }

    pub(crate) fn update_schema_if_newer(&self, another: Arc<Schema>) {
        let mut schema = self.schema.lock();
        if schema.schema_version < another.schema_version {
            tracing::debug!(
                "DB schema is outdated: {} < {}",
                schema.schema_version,
                another.schema_version
            );
            *schema = another;
        } else {
            tracing::debug!(
                "DB schema is up to date: {} >= {}",
                schema.schema_version,
                another.schema_version
            );
        }
    }

    /// The MVCC store of the database, or `None` when the database does not
    /// use MVCC.
    ///
    /// The lock of an encrypted database does not apply to this method. A
    /// caller without the key, for example one with a locked connection (see
    /// [crate::Connection::is_locked]), gets the store and its rows after
    /// another connection unlocks the database. The lock keeps a caller
    /// without the key from reading the files, not from reading the memory
    /// of the process. While the database is locked, it has no store.
    /// [crate::Connection::mv_store] does not give the store to a locked
    /// connection.
    pub fn get_mv_store(&self) -> impl Deref<Target = Option<Arc<MvStore>>> {
        self.mv_store.load()
    }

    pub fn experimental_views_enabled(&self) -> bool {
        self.opts.enable_views
    }

    pub fn experimental_index_method_enabled(&self) -> bool {
        self.opts.enable_index_method
    }

    pub fn experimental_custom_types_enabled(&self) -> bool {
        self.opts.enable_custom_types || self.dialect.requires_custom_types()
    }

    pub fn experimental_encryption_enabled(&self) -> bool {
        self.opts.enable_encryption
    }

    pub fn experimental_autovacuum_enabled(&self) -> bool {
        self.opts.enable_autovacuum
    }

    pub fn experimental_vacuum_enabled(&self) -> bool {
        self.opts.enable_vacuum
    }

    pub fn experimental_mvcc_passive_checkpoint_enabled(&self) -> bool {
        self.opts.enable_experimental_mvcc_passive_checkpoint
    }

    pub fn experimental_attach_enabled(&self) -> bool {
        self.opts.enable_attach
    }

    pub fn experimental_multiprocess_wal_enabled(&self) -> bool {
        self.opts.enable_multiprocess_wal
    }

    pub fn experimental_without_rowid_enabled(&self) -> bool {
        self.opts.enable_without_rowid
    }

    /// Sets the last WAL frame that checkpoints of this database may copy into the database
    /// file. `None` removes the cap. See [`CheckpointFrameCap`].
    pub fn set_checkpoint_frame_cap(&self, cap: Option<crate::CheckpointFrameCap>) {
        *self.shared_wal.read().runtime.checkpoint_frame_cap.lock() = cap;
    }

    /// check if database is currently in MVCC mode
    pub fn mvcc_enabled(&self) -> bool {
        self.mv_store.load().is_some()
    }

    #[cfg(feature = "test_helper")]
    pub fn set_pending_byte(val: u32) {
        Pager::set_pending_byte(val);
    }

    #[cfg(feature = "test_helper")]
    pub fn get_pending_byte() -> u32 {
        Pager::get_pending_byte()
    }

    /// Whether a reader could take WAL read lock 0 now, which is the lock
    /// that readers take when every WAL frame is backfilled into the database
    /// file. A checkpoint holds it exclusively while it backfills.
    #[cfg(feature = "test_helper")]
    pub fn wal_read_lock_0_is_free_for_testing(&self) -> bool {
        let shared = self.shared_wal.read();
        let lock = &shared.runtime.read_locks[0];
        let taken = lock.read();
        if taken {
            lock.unlock();
        }
        taken
    }
}

/// `PRAGMA journal_mode = 'mvcc'`, which converts a database to MVCC. It is
/// built as a statement so that opening a database parses no SQL.
fn journal_mode_mvcc_pragma() -> ast::Stmt {
    ast::Stmt::Pragma {
        name: ast::QualifiedName::single(ast::Name::exact("journal_mode".to_string())),
        body: Some(ast::PragmaBody::Equals(Box::new(ast::Expr::Name(
            ast::Name::from_string("'mvcc'"),
        )))),
    }
}

pub(crate) struct AttachedDatabase {
    pub(crate) db: Arc<Database>,
    pub(crate) pager: Arc<Pager>,
    pub(crate) sync_mode: SyncMode,
}

/// The databases of a connection other than main and temp, by database id.
/// Their names are in the connection's [`crate::Qualifiers`].
// Optimized for fast get() operations and supports unlimited attached databases.
pub(crate) struct DatabaseCatalog {
    allocated: Vec<u64>,
    pub(crate) index_to_data: HashMap<usize, AttachedDatabase>,
}

#[allow(unused)]
impl DatabaseCatalog {
    pub(crate) fn new() -> Self {
        Self {
            index_to_data: HashMap::default(),
            allocated: vec![3], // 0 | 1, as those are reserved for main and temp
        }
    }

    pub(crate) fn get_database_by_index(&self, index: usize) -> Option<Arc<Database>> {
        self.index_to_data.get(&index).map(|entry| entry.db.clone())
    }

    pub(crate) fn get_pager_by_index(&self, idx: &usize) -> Option<Arc<Pager>> {
        self.index_to_data.get(idx).map(|entry| entry.pager.clone())
    }

    pub(crate) fn insert(&mut self, db: Arc<Database>, pager: Arc<Pager>) -> usize {
        let idx = self.allocate_index();
        self.index_to_data.insert(
            idx,
            AttachedDatabase {
                db,
                pager,
                sync_mode: SyncMode::Full,
            },
        );
        idx
    }

    pub(crate) fn remove(&mut self, index: usize) {
        // Should be impossible to remove main or temp.
        turso_assert_greater_than_or_equal!(index, 2);
        self.deallocate_index(index);
        self.index_to_data.remove(&index);
    }

    #[inline(always)]
    fn deallocate_index(&mut self, index: usize) {
        let word_idx = index / 64;
        let bit_idx = index % 64;

        if word_idx < self.allocated.len() {
            self.allocated[word_idx] &= !(1u64 << bit_idx);
        }
    }

    fn allocate_index(&mut self) -> usize {
        for word_idx in 0..self.allocated.len() {
            let word = self.allocated[word_idx];

            if word != u64::MAX {
                let free_bit = Self::find_first_zero_bit(word);
                let index = word_idx * 64 + free_bit;

                self.allocated[word_idx] |= 1u64 << free_bit;

                return index;
            }
        }

        // Need to expand bitmap
        let word_idx = self.allocated.len();
        self.allocated.push(1u64); // Mark first bit as allocated
        word_idx * 64
    }

    #[inline(always)]
    fn find_first_zero_bit(word: u64) -> usize {
        // Invert to find first zero as first one
        let inverted = !word;

        // Use trailing zeros count (compiles to single instruction on most CPUs)
        inverted.trailing_zeros() as usize
    }
}

#[cfg(test)]
pub(crate) mod database_tests {
    use std::sync::Arc;

    use super::{is_memory_like, Database, DatabaseKey, InitState, DATABASE_MANAGER};
    use crate::dialect::cannot_parse::DialectThatCannotParse;
    use crate::storage::encryption::EncryptionKey;
    use crate::storage::page_transform::{PageCodec, PageCodecContext, PageCodecId};
    use crate::{
        storage::database::DatabaseFile, ConnectOpts, DatabaseOpts, DatabaseStorage,
        EncryptionOpts, IOResult, OpenDbAsyncState, OpenFlags, OpenOptions, PlatformIO,
        SessionRole, IO,
    };

    #[test]
    fn memory_path_classifies_named_memory_databases() {
        assert!(is_memory_like(":memory:"));
        assert!(is_memory_like(":memory:sync-draft"));
        assert!(is_memory_like("file::memory:?cache=shared"));
        assert!(is_memory_like(""));
        assert!(!is_memory_like("memory.db"));
        assert!(!is_memory_like("file:memory.db"));
    }

    #[test]
    fn new_connection_requires_completed_pager_authentication() {
        let io: Arc<dyn IO> = Arc::new(crate::MemoryIO::new());
        let db = Database::open(
            io.clone(),
            ":memory:publication-key",
            OpenOptions::new(Arc::new(DialectThatCannotParse))
                .db_opts(DatabaseOpts::new().with_encryption(true))
                .encryption(EncryptionOpts {
                    cipher: "aegis256".into(),
                    hexkey: "01".repeat(32),
                }),
        )
        .unwrap();
        for (byte, accepted) in [(None, false), (Some(1), true), (Some(2), false)] {
            let key = byte.map(|byte| EncryptionKey::new_256([byte; 32]));
            let pager = crate::Pager::new(
                db.db_file.clone(),
                None,
                io.clone(),
                crate::storage::page_cache::PageCache::default(),
                db.buffer_pool.clone(),
                db.pager_state.clone(),
            )
            .unwrap();
            assert!(!pager.is_authenticated());
            assert!(db
                .new_connection(
                    crate::security::roles::RoleId::SUPERUSER,
                    false,
                    Arc::new(pager),
                    key.clone(),
                    0,
                    super::ConnectionContext::default()
                )
                .is_err());

            let pager = db._init(key.as_ref(), None);
            assert_eq!(pager.is_ok(), accepted);
            if let Ok(pager) = pager {
                assert!(pager.is_authenticated());
                assert!(db
                    .new_connection(
                        crate::security::roles::RoleId::SUPERUSER,
                        false,
                        Arc::new(pager),
                        key,
                        0,
                        super::ConnectionContext::default()
                    )
                    .is_ok());
            }
        }
    }

    /// A pager of an encrypted database that has no verified key must not
    /// read encrypted pages as plaintext or write plaintext pages into the
    /// file. Each entry point that does I/O refuses it.
    #[test]
    fn pager_without_a_verified_key_refuses_io() {
        use crate::storage::wal::CheckpointMode;
        use crate::{LimboError, WalAutoActions};

        let io: Arc<dyn IO> = Arc::new(crate::MemoryIO::new());
        let key = EncryptionKey::new_256([1; 32]);
        let db = Database::open(
            io.clone(),
            ":memory:refused-io",
            OpenOptions::new(Arc::new(DialectThatCannotParse))
                .db_opts(DatabaseOpts::new().with_encryption(true))
                .encryption(EncryptionOpts {
                    cipher: "aegis256".into(),
                    hexkey: "01".repeat(32),
                }),
        )
        .unwrap();
        let owner = db
            .connect(ConnectOpts::new(SessionRole::Superuser).with_encryption_key(Some(key)))
            .unwrap();
        let owner_pager = owner.get_pager();
        crate::util::IOExt::block(io.as_ref(), || owner_pager.maybe_allocate_page1()).unwrap();
        let page_1 = crate::storage::pager::default_page1(Some(&crate::CipherMode::Aegis256));

        let pager = crate::Pager::new(
            db.db_file.clone(),
            None,
            io.clone(),
            crate::storage::page_cache::PageCache::default(),
            db.buffer_pool.clone(),
            db.pager_state.clone(),
        )
        .unwrap();
        assert!(!pager.is_authenticated());
        let refused = |error: &LimboError| matches!(error, LimboError::NotADB);
        let refused_io =
            |result: crate::types::IOResultOr<()>| matches!(result, Err(error) if refused(&error));
        assert!(matches!(pager.begin_read_tx(), Err(error) if refused(&error)));
        assert!(refused_io(pager.begin_write_tx(WalAutoActions::empty())));
        assert!(refused_io(pager.maybe_allocate_page1()));
        assert!(refused_io(
            pager.allocate_page1().map(|_| IOResult::Done(()))
        ));
        assert!(refused_io(pager.read_page(2).map(|_| IOResult::Done(()))));
        assert!(matches!(
            pager.read_page_no_cache(1, None, false, None),
            Err(error) if refused(&error)
        ));
        assert!(refused_io(pager.cacheflush().map(|_| IOResult::Done(()))));
        assert!(refused_io(
            pager
                .checkpoint(
                    CheckpointMode::Passive {
                        upper_bound_inclusive: None
                    },
                    crate::SyncMode::Full,
                    false
                )
                .map(|_| IOResult::Done(()))
        ));
        assert!(matches!(
            pager.checkpoint_shutdown(WalAutoActions::all_enabled(), crate::SyncMode::Full),
            Err(error) if refused(&error)
        ));
        assert!(matches!(pager.wal_state(), Err(error) if refused(&error)));
        assert!(matches!(
            crate::storage::sqlite3_ondisk::begin_write_btree_page(&pager, &page_1, None),
            Err(error) if refused(&error)
        ));
    }

    #[test]
    fn authenticated_header_is_bound_to_its_database() {
        let io: Arc<dyn IO> = Arc::new(crate::MemoryIO::new());
        let options = |byte| {
            OpenOptions::new(Arc::new(DialectThatCannotParse))
                .db_opts(DatabaseOpts::new().with_encryption(true))
                .encryption(crate::EncryptionOpts {
                    cipher: "aegis256".into(),
                    hexkey: format!("{byte:02x}").repeat(32),
                })
        };
        let source = Database::open(io.clone(), ":memory:header-source", options(1)).unwrap();
        for target_options in [
            OpenOptions::new(Arc::new(DialectThatCannotParse)),
            options(2),
        ] {
            let target =
                Database::open(io.clone(), ":memory:header-target", target_options).unwrap();
            let mut state = super::HeaderAuthenticationState::default();
            let header = crate::util::IOExt::block(io.as_ref(), || {
                source.read_authenticated_header(
                    &mut state,
                    Some(&EncryptionKey::new_256([1; 32])),
                    None,
                    true,
                )
            })
            .unwrap();
            let original_size = target.pager_state.page_size();
            let original_cipher = target.encryption_cipher();
            let error = target.init_pager(header).err().unwrap();
            assert!(error.to_string().contains("belongs to another database"));
            assert_eq!(target.pager_state.page_size(), original_size);
            assert_eq!(target.encryption_cipher(), original_cipher);
        }
    }

    /// PRAGMA cipher and PRAGMA hexkey can make a new database encrypted
    /// while another connection is opening. A header authenticated for the
    /// plaintext database before that change must not give a pager.
    #[test]
    fn plaintext_header_is_refused_after_the_database_becomes_encrypted() {
        let io: Arc<dyn IO> = Arc::new(crate::MemoryIO::new());
        let db = Database::open(
            io.clone(),
            ":memory:header-before-encryption",
            OpenOptions::new(Arc::new(DialectThatCannotParse))
                .db_opts(DatabaseOpts::new().with_encryption(true)),
        )
        .unwrap();
        let mut state = super::HeaderAuthenticationState::default();
        let header = crate::util::IOExt::block(io.as_ref(), || {
            db.read_authenticated_header(&mut state, None, None, true)
        })
        .unwrap();

        let key = EncryptionKey::new_256([1; 32]);
        db.pager_state
            .encrypt_for_test(crate::CipherMode::Aegis256, &key);

        let error = db.init_pager(header).err().unwrap();
        assert!(error.to_string().contains("encryption changed"), "{error}");
        assert!(db._init(None, None).is_err());
        assert!(db._init(Some(&key), None).is_ok());
    }

    /// A caller that keeps its open state after the open, as the SDK kit
    /// does, must not keep a connection or a pager of the database.
    #[test]
    fn completed_async_open_keeps_no_connection() {
        let io: Arc<dyn IO> = Arc::new(crate::MemoryIO::new());
        let path = ":memory:kept-open-state";
        let file = io.open_file(path, OpenFlags::Create, true).unwrap();
        let options = OpenOptions::new(Arc::new(DialectThatCannotParse))
            .storage(Arc::new(DatabaseFile::new(file)))
            .flags(OpenFlags::Create);
        let mut state = OpenDbAsyncState::new();
        let db = loop {
            match Database::open_async(&mut state, io.clone(), path, &options).unwrap() {
                IOResult::Done(db) => break db,
                IOResult::IO(completion) => completion.wait(&*io).unwrap(),
            }
        };
        assert_eq!(
            db.n_connections.load(crate::sync::atomic::Ordering::SeqCst),
            0
        );
        assert_eq!(Arc::strong_count(&db.pager_state), 1);
        drop(state);
    }

    #[cfg(feature = "fs")]
    #[test]
    fn cold_encrypted_init_authenticates_before_configuring_shared_buffers() {
        let io: Arc<dyn IO> = Arc::new(crate::MemoryIO::new());
        let path = ":memory:authenticated-cold-header";
        let size = crate::storage::sqlite3_ondisk::PageSize::new(8192).unwrap();
        let opts = DatabaseOpts::new().with_encryption(true);
        let encryption = crate::EncryptionOpts {
            cipher: "aegis256".into(),
            hexkey: "01".repeat(32),
        };
        let options = OpenOptions::new(Arc::new(DialectThatCannotParse))
            .db_opts(opts)
            .encryption(encryption)
            .page_size(size);
        let warm = Database::open(io.clone(), path, options.clone()).unwrap();
        let owner = warm
            .connect(
                ConnectOpts::new(SessionRole::Superuser)
                    .with_encryption_key(Some(EncryptionKey::new_256([1; 32]))),
            )
            .unwrap();
        let pager = owner.get_pager();
        crate::util::IOExt::block(io.as_ref(), || pager.maybe_allocate_page1()).unwrap();
        let file = Arc::new(DatabaseFile::new(
            io.open_file(path, OpenFlags::Create, false).unwrap(),
        ));
        let cold = Database::new(path, &io, file, OpenFlags::Create, &options, size).unwrap();
        assert_eq!(cold.pager_state.page_size(), None);
        assert_eq!(cold.buffer_pool.get_page().len(), 4096);
        assert!(cold
            ._init(Some(&EncryptionKey::new_256([2; 32])), None)
            .is_err());
        assert_eq!(cold.pager_state.page_size(), None);
        assert_eq!(cold.buffer_pool.get_page().len(), 4096);
        let pager = cold
            ._init(Some(&EncryptionKey::new_256([1; 32])), None)
            .unwrap();
        assert!(pager.is_authenticated());
        assert!(Arc::ptr_eq(&pager.buffer_pool, &cold.buffer_pool));
        assert_eq!(cold.pager_state.page_size(), Some(size));
        assert_eq!(cold.buffer_pool.get_page().len(), 8192);
    }

    #[cfg(feature = "fs")]
    #[test]
    fn io_for_path_uses_memory_io_for_named_memory_database() {
        let path = format!(":memory:named-io-selection-{}", std::process::id());
        assert!(std::fs::metadata(&path).is_err());

        let io = Database::io_for_path(&path).unwrap();

        assert!(io.file_id(&path).is_ok());
        assert!(std::fs::metadata(&path).is_err());
    }

    #[derive(Debug)]
    struct IdentityPageCodec;

    impl PageCodec for IdentityPageCodec {
        fn codec_id(&self) -> PageCodecId {
            PageCodecId::new(*b"identity-codec--")
        }

        fn required_reserved_bytes(&self) -> u8 {
            0
        }

        fn encode_page(
            &self,
            _context: PageCodecContext,
            input: &[u8],
            output: &mut [u8],
        ) -> crate::Result<()> {
            output.copy_from_slice(input);
            Ok(())
        }

        fn decode_page(
            &self,
            _context: PageCodecContext,
            input: &[u8],
            output: &mut [u8],
        ) -> crate::Result<()> {
            output.copy_from_slice(input);
            Ok(())
        }
    }

    #[cfg(feature = "fs")]
    #[test]
    fn registry_entry_is_removed_when_last_database_reference_drops() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let path = temp_dir.path().join("registry-drop.db");
        let path = path.to_str().unwrap();
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());

        let db = Database::open_file(io.clone(), path, Arc::new(DialectThatCannotParse)).unwrap();
        let file_key = DatabaseKey::File(crate::io::get_file_id(path).unwrap());
        let reopened = Database::open_file(io, path, Arc::new(DialectThatCannotParse)).unwrap();
        assert!(Arc::ptr_eq(&db, &reopened));
        drop(reopened);
        assert!(DATABASE_MANAGER.lock().contains_key(&file_key));
        drop(db);
        assert!(!DATABASE_MANAGER.lock().contains_key(&file_key));

        let name = "registry-entry-is-removed-when-last-database-reference-drops";
        let memory_key = DatabaseKey::SharedMemory(name.to_string());
        let db = Database::open_shared_memory(name, Arc::new(DialectThatCannotParse)).unwrap();
        assert!(DATABASE_MANAGER.lock().contains_key(&memory_key));
        drop(db);
        assert!(!DATABASE_MANAGER.lock().contains_key(&memory_key));
    }

    #[cfg(feature = "fs")]
    #[test]
    fn page_codec_and_encryption_cannot_share_pager() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let path = temp_dir.path().join("codec-encryption-conflict.db");
        let path = path.to_str().unwrap();
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
        let codec: Arc<dyn PageCodec> = Arc::new(IdentityPageCodec);
        let db = open_with_page_codec(io, path, codec.clone());
        let encryption_key = EncryptionKey::from_hex_string(&"00".repeat(32)).unwrap();
        let mut state = InitState::default();

        let err = match db._init_nonblock(&mut state, Some(&encryption_key), Some(&codec)) {
            Ok(_) => panic!("encryption and an external page codec must not share a pager"),
            Err(err) => err,
        };
        assert!(err
            .to_string()
            .contains("built-in encryption cannot be combined with an external page codec"));
    }

    #[cfg(feature = "fs")]
    fn open_with_page_codec(
        io: Arc<dyn IO>,
        path: &str,
        codec: Arc<dyn PageCodec>,
    ) -> Arc<Database> {
        let file = io.open_file(path, OpenFlags::Create, true).unwrap();
        let db_file: Arc<dyn DatabaseStorage> = Arc::new(DatabaseFile::new(file));
        let mut state = OpenDbAsyncState::new();
        let options = OpenOptions::new(Arc::new(DialectThatCannotParse))
            .storage(db_file)
            .flags(OpenFlags::Create)
            .page_codec(codec);

        loop {
            match Database::open_async(&mut state, io.clone(), path, &options).unwrap() {
                IOResult::Done(db) => return db,
                IOResult::IO(completion) => completion.wait(&*io).unwrap(),
            }
        }
    }

    /// A keyed open that finds a locked database unlocks it with its key.
    /// When another caller unlocks the database first, the unlock of the
    /// open finds the database open, and must still check the key, against
    /// the sample that the other unlock left. A wrong key must not get the
    /// database.
    #[test]
    fn unlock_of_an_open_database_checks_the_key() {
        use crate::util::IOExt;
        let db = locked_database();
        let unlock = |byte: u8| {
            let key = EncryptionKey::new_256([byte; 32]);
            let mut state = super::UnlockState::default();
            db.io
                .block(|| db.unlock_nonblock(&mut state, &key, super::OtherUnlock::Wait))
        };
        assert!(unlock(2).is_err());
        assert!(db.is_locked());
        unlock(1).unwrap();
        assert!(!db.is_locked());
        let error = unlock(2).unwrap_err();
        assert!(
            matches!(
                error,
                crate::LimboError::CompletionError(crate::CompletionError::DecryptionError {
                    page_idx: 1
                })
            ),
            "{error}"
        );
        unlock(1).unwrap();
    }

    /// An encrypted database whose page 1 has user version 7, opened again
    /// without its key `[1; 32]`.
    pub(crate) fn locked_database() -> Arc<Database> {
        use crate::util::IOExt;
        let io: Arc<dyn IO> = Arc::new(crate::MemoryIO::new());
        let options = || {
            OpenOptions::new(Arc::new(DialectThatCannotParse))
                .db_opts(DatabaseOpts::new().with_encryption(true))
        };
        {
            let db = Database::open(
                io.clone(),
                ":memory:",
                options().encryption(EncryptionOpts {
                    cipher: "aegis256".into(),
                    hexkey: "01".repeat(32),
                }),
            )
            .unwrap();
            let owner = db
                .connect(
                    ConnectOpts::new(SessionRole::Superuser)
                        .with_encryption_key(Some(EncryptionKey::new_256([1; 32]))),
                )
                .unwrap();
            let pager = owner.get_pager();
            io.block(|| pager.maybe_allocate_page1()).unwrap();
            io.block(|| pager.with_header_mut(|header| header.user_version = 7.into()))
                .unwrap();
            // Page 1 is in the cache, so the read does no I/O.
            let (page_1, _) = io.block(|| pager.read_page(1)).unwrap();
            let completion =
                crate::storage::sqlite3_ondisk::begin_write_btree_page(&pager, &page_1, None)
                    .unwrap();
            io.wait_for_completion(completion).unwrap();
        }
        let db = Database::open(io, ":memory:", options()).unwrap();
        assert!(db.is_locked());
        db
    }
}
