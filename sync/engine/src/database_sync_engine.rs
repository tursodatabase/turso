use std::{
    collections::{BTreeMap, HashSet},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
};
use turso_sqlite::SqliteDialect;

use turso_core::storage::sqlite3_ondisk::DatabaseHeader;
use turso_core::{
    Buffer, Completion, ConnectOpts, DatabaseStorage, LimboError, OpenDbAsyncState, OpenFlags,
};

use crate::{
    changes_file::ChangesFile,
    database_sync_engine_io::{DataCompletion, SyncEngineIo},
    database_sync_lazy_storage::LazyDatabaseStorage,
    database_sync_operations::{
        acquire_slot, apply_logical_transactions_staging_without_commit, apply_transformation,
        bootstrap_db_file, connect_untracked, count_local_changes, has_table,
        is_logically_replayable_table, list_user_tables, max_local_change_id,
        pull_updates_to_staging, push_logical_changes, read_last_change_id,
        read_logical_replay_table_map, read_wal_salt, reset_wal_file, should_replay_local_change,
        sync_file, update_last_change_id, wait_all_results, wait_file_completion,
        wal_apply_from_file, wal_apply_from_staging, wal_pull_to_staging, PullUpdatesV1Result,
        SyncEngineIoStats, SyncOperationCtx, PAGE_SIZE, WAL_FRAME_HEADER, WAL_FRAME_SIZE,
    },
    database_tape::{
        begin_immediate, replay_without_triggers, run_stmt_ignore_rows,
        try_wal_watermark_read_page, DatabaseChangesIteratorMode, DatabaseChangesIteratorOpts,
        DatabaseReplaySession, DatabaseReplaySessionOpts, DatabaseTape, DatabaseTapeOpts,
        DatabaseWalSession, CDC_PRAGMA_NAME,
    },
    errors::Error,
    io_operations::IoOperations,
    types::{
        Coro, DatabaseMetadata, DatabasePullRevision, DatabaseRowTransformResult,
        DatabaseSavedConfiguration, DatabaseSyncEngineProtocolVersion, DatabaseTapeOperation,
        DatabaseTapeRowChange, DatabaseTapeRowChangeType, DbChangesStatus, DbChangesStreamKind,
        PartialSyncOpts, RemotePullProtocol, SyncEngineIoResult, SyncEngineStats,
        DATABASE_METADATA_VERSION,
    },
    wal_session::{BusyWait, WalSession},
    Result,
};
use turso_core::SessionRole;

#[derive(Clone, Debug)]
pub struct DatabaseSyncEngineOpts {
    pub encryption: Option<crate::sync_encryption::SyncEncryption>,
    pub remote_url: Option<String>,
    pub client_name: String,
    pub tables_ignore: Vec<String>,
    pub use_transform: bool,
    pub wal_pull_batch_size: u64,
    pub long_poll_timeout: Option<std::time::Duration>,
    pub protocol_version_hint: DatabaseSyncEngineProtocolVersion,
    pub bootstrap_if_empty: bool,
    pub reserved_bytes: usize,
    /// Experimental [`turso_core::DatabaseOpts`] applied whenever the sync
    /// engine opens the local database itself (the main connection in
    /// [`DatabaseSyncEngine::create_db`] and the revert connection in
    /// `DatabaseSyncEngine::open_revert_db_conn`). Bindings translate their
    /// user-facing experimental feature list into these options. Note that
    /// callers which open the main database on their own (e.g. the sdk-kit
    /// path) must still apply the same options there — this field only governs
    /// databases opened internally by the engine.
    pub db_opts: turso_core::DatabaseOpts,
    pub partial_sync_opts: Option<PartialSyncOpts>,
    /// When set, [`DatabaseSyncEngine::push_changes_to_remote`] sends the local change set to the
    /// remote in multiple HTTP batches, sealing the current batch as soon as it
    /// has accumulated >= `push_operations_threshold` operations *and* the
    /// next batch boundary lines up with a transaction boundary in the local
    /// CDC log. Splits never happen mid-transaction. `None` preserves the
    /// previous behaviour of pushing the whole change set in one batch.
    pub push_operations_threshold: Option<usize>,
    /// Optional hint, in bytes, to chunk the initial bootstrap download into
    /// multiple `/pull-updates` HTTP requests using the `server_pages_selector`
    /// bitmap. Each chunk covers the smallest contiguous range of pages whose
    /// total size is >= `pull_bytes_threshold`. `None` (default) bootstraps in
    /// a single HTTP round-trip. Currently applied only to the bootstrap phase
    /// — incremental pulls are unaffected. **No-op when partial-sync uses the
    /// `Query` bootstrap strategy** — the server picks the page set, so the
    /// client can't chunk it locally. Locally encrypted bootstrap rejects positive
    /// values; use `None` or zero for its unfiltered bootstrap request.
    pub pull_bytes_threshold: Option<usize>,
    /// Maximum number of bootstrap chunk requests in flight at once when
    /// `pull_bytes_threshold` splits the bootstrap. All chunks after the first
    /// are pinned to the first chunk's server revision. `None` means 1.
    pub pull_parallel_requests: Option<usize>,
    /// Sync-protocol override for incremental pulls.
    ///
    /// `None` (default) auto-detects the remote protocol from the first
    /// pull-updates response and persists it in the metadata. `Some(true)`
    /// forces raw MVCC logical-log streams; `Some(false)` forces page streams.
    /// Explicit values exist for tests and as an escape hatch — users should
    /// not need to set this.
    pub logical_mvcc_pull: Option<bool>,
    /// How long the sync engine waits for a lock held by another connection (for example the
    /// app's write transaction) before it fails with `Busy`. Applies to the engine's own
    /// connections and to starting WAL transactions. Pulls on MVCC databases, logical and
    /// replace-base pulls, and checkpoints do not wait: they need the SDK's sync busy gate (see `apply_needs_sync_busy_gate`).
    /// [`DEFAULT_SYNC_BUSY_TIMEOUT`] is a reasonable value.
    pub busy_timeout: std::time::Duration,
}

pub const DEFAULT_SYNC_BUSY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// How often an up-to-date legacy replica asks the server for new frames
/// while it waits out `long_poll_timeout`.
const LEGACY_LONG_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

pub struct DataStats {
    written_bytes: AtomicUsize,
    read_bytes: AtomicUsize,
}

impl DatabaseSyncEngineOpts {
    pub fn local_encryption_context(&self) -> Result<Option<turso_core::EncryptionContext>> {
        let crypto = self
            .encryption
            .as_ref()
            .map(|config| config.local_context())
            .transpose()?
            .flatten();
        if crypto.is_some() {
            if !self.db_opts.enable_encryption {
                return Err(Error::DatabaseSyncEngineError(
                    "encryption must be enabled in database options".into(),
                ));
            }
            if self.partial_sync_opts.is_some()
                || self.protocol_version_hint == DatabaseSyncEngineProtocolVersion::Legacy
            {
                return Err(Error::DatabaseSyncEngineError(
                    "local encryption requires full sync with protocol V1".into(),
                ));
            }
        }
        Ok(crypto)
    }

    fn connect_options(&self) -> ConnectOpts {
        self.encryption
            .as_ref()
            .map(|config| config.connect_options())
            .unwrap_or_else(|| ConnectOpts::new(SessionRole::Superuser))
    }

    fn local_key(&self) -> Option<turso_core::EncryptionKey> {
        self.encryption
            .as_ref()
            .and_then(|config| config.local_key())
            .cloned()
    }

    fn local_options(&self) -> Option<turso_core::EncryptionOpts> {
        self.encryption
            .as_ref()
            .and_then(|config| config.local_options())
    }
}

impl Default for DataStats {
    fn default() -> Self {
        Self::new()
    }
}

impl DataStats {
    pub fn new() -> Self {
        Self {
            written_bytes: AtomicUsize::new(0),
            read_bytes: AtomicUsize::new(0),
        }
    }
    pub fn write(&self, size: usize) {
        self.written_bytes.fetch_add(size, Ordering::SeqCst);
    }
    pub fn read(&self, size: usize) {
        self.read_bytes.fetch_add(size, Ordering::SeqCst);
    }
}

pub struct DatabaseSyncEngine<IO: SyncEngineIo> {
    io: Arc<dyn turso_core::IO>,
    sync_engine_io: SyncEngineIoStats<IO>,
    db_file: Arc<dyn turso_core::storage::database::DatabaseStorage>,
    main_tape: DatabaseTape,
    main_db_wal_path: String,
    revert_db_wal_path: String,
    main_db_path: String,
    meta_path: String,
    changes_file: Arc<Mutex<Option<ChangesFile>>>,
    opts: DatabaseSyncEngineOpts,
    meta: Mutex<DatabaseMetadata>,
    client_unique_id: String,
    local_crypto: Option<turso_core::EncryptionContext>,
}

/// Yields [SyncEngineIoResult::Sleep] until `wake_at`.
async fn sleep_until<Ctx>(
    coro: &Coro<Ctx>,
    io: &dyn turso_core::IO,
    wake_at: turso_core::MonotonicInstant,
) -> Result<()> {
    loop {
        let now = io.current_time_monotonic();
        if now >= wake_at {
            return Ok(());
        }
        coro.yield_(SyncEngineIoResult::Sleep {
            duration: wake_at.duration_since(now),
        })
        .await?;
    }
}

fn db_size_from_page(page: &[u8]) -> u32 {
    u32::from_be_bytes(page[28..28 + 4].try_into().unwrap())
}
fn is_memory(main_db_path: &str) -> bool {
    main_db_path == ":memory:"
}
pub fn sync_database_file_paths(main_db_path: &str) -> Vec<String> {
    let mut paths = vec![
        // Core opens the database and its WAL.
        main_db_path.to_string(),
        create_main_db_wal_path(main_db_path),
        // Sync keeps rollback data, metadata, and downloaded changes separately.
        create_revert_db_wal_path(main_db_path),
        create_meta_path(main_db_path),
        create_changes_path(main_db_path),
        // MVCC may be selected only after the remote protocol is known.
        create_main_db_log_path(main_db_path),
        create_replace_base_marker_path(main_db_path),
    ];
    paths.extend(
        replace_base_file_specs(main_db_path)
            .map(|(_, name)| replace_base_backup_path(main_db_path, name)),
    );
    paths
}
fn create_main_db_wal_path(main_db_path: &str) -> String {
    format!("{main_db_path}-wal")
}
fn create_main_db_log_path(main_db_path: &str) -> String {
    std::path::Path::new(main_db_path)
        .with_extension("db-log")
        .to_string_lossy()
        .to_string()
}
fn create_revert_db_wal_path(main_db_path: &str) -> String {
    format!("{main_db_path}-wal-revert")
}
fn create_meta_path(main_db_path: &str) -> String {
    format!("{main_db_path}-info")
}
fn create_changes_path(main_db_path: &str) -> String {
    format!("{main_db_path}-changes")
}
fn create_replace_base_marker_path(main_db_path: &str) -> String {
    format!("{main_db_path}-replace-base-apply")
}
fn replace_base_backup_path(main_db_path: &str, name: &str) -> String {
    format!("{main_db_path}-replace-base-apply-{name}.backup")
}

fn replace_base_file_specs(main_db_path: &str) -> [(String, &'static str); 5] {
    [
        (main_db_path.to_string(), "main-db"),
        (create_main_db_wal_path(main_db_path), "main-wal"),
        (create_main_db_log_path(main_db_path), "main-log"),
        (create_revert_db_wal_path(main_db_path), "revert-wal"),
        (create_meta_path(main_db_path), "metadata"),
    ]
}

#[cfg(test)]
thread_local! {
    static REPLACE_BASE_LOCAL_REPLAY_FAILURE_AFTER: std::cell::Cell<usize> =
        const { std::cell::Cell::new(usize::MAX) };
}

#[cfg(test)]
fn replace_base_local_replay_failure_after() -> usize {
    REPLACE_BASE_LOCAL_REPLAY_FAILURE_AFTER.with(|value| value.get())
}

fn maybe_inject_replace_base_local_replay_failure(
    replace_base_pages: bool,
    replay_index: usize,
) -> Result<()> {
    #[cfg(test)]
    {
        if replace_base_pages && replay_index == replace_base_local_replay_failure_after() {
            return Err(Error::DatabaseSyncEngineError(format!(
                "injected replace-base local replay failure at change {replay_index}"
            )));
        }
    }
    let _ = (replace_base_pages, replay_index);
    Ok(())
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct ReplaceBaseBackupFile {
    path: String,
    backup_path: String,
    present: bool,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct ReplaceBaseBackupManifest {
    version: u32,
    operation: String,
    main_db_path: String,
    previous_synced_revision: Option<DatabasePullRevision>,
    files: Vec<ReplaceBaseBackupFile>,
}

struct ReplaceBaseApplyGuard<IO: SyncEngineIo> {
    io: Arc<dyn turso_core::IO>,
    sync_engine_io: SyncEngineIoStats<IO>,
    main_db_path: String,
    manifest: ReplaceBaseBackupManifest,
}

/// Metadata uses host storage except for in-memory databases; recovery files
/// always use core IO, alongside the database files they preserve.
async fn full_read<Ctx, IO: SyncEngineIo>(
    coro: &Coro<Ctx>,
    io: Option<Arc<dyn turso_core::IO>>,
    sync_engine_io: Arc<IO>,
    path: &str,
    use_core_io: bool,
) -> Result<Option<Vec<u8>>> {
    if !use_core_io {
        let completion = sync_engine_io.full_read(path)?;
        let data = wait_all_results(coro, &completion, None).await?;
        return Ok((!data.is_empty()).then_some(data));
    }
    let Some(io) = io else {
        return Err(Error::DatabaseSyncEngineError("core IO must be set".into()));
    };
    let Some(file) = io.try_open(path)? else {
        return Ok(None);
    };
    let mut content = Vec::new();
    let mut offset = 0;
    let buffer = Arc::new(Buffer::new_temporary(64 * 1024));
    let read_len = Arc::new(Mutex::new(0));
    loop {
        let c = Completion::new_read(buffer.clone(), {
            let read_len = read_len.clone();
            let read_file = file.clone();
            move |r| {
                let _keep_alive = &read_file;
                if let Ok((_, length)) = r {
                    *read_len.lock().unwrap() = length;
                }
                None
            }
        });
        let read = file.pread(offset, c)?;
        wait_file_completion(coro, &read).await?;
        let read_len = *read_len.lock().unwrap() as usize;
        if read_len == 0 {
            break;
        }
        if read_len > buffer.len() {
            return Err(Error::IoError("invalid recovery file read length".into()));
        }
        content.extend_from_slice(&buffer.as_slice()[..read_len]);
        offset += read_len as u64;
    }
    Ok(Some(content))
}

async fn full_write<Ctx, IO: SyncEngineIo>(
    coro: &Coro<Ctx>,
    io: Arc<dyn turso_core::IO>,
    sync_engine_io: Arc<IO>,
    path: &str,
    use_core_io: bool,
    content: Vec<u8>,
) -> Result<()> {
    if !use_core_io {
        let completion = sync_engine_io.full_write(path, content)?;
        wait_all_results(coro, &completion, None).await?;
        return Ok(());
    }
    let file = io.open_file(path, OpenFlags::Create, false)?;
    let trunc = file.truncate(
        0,
        Completion::new_trunc({
            let truncate_file = file.clone();
            move |_| {
                let _keep_alive = &truncate_file;
            }
        }),
    )?;
    wait_file_completion(coro, &trunc).await?;
    let expected = content.len();
    let written = Arc::new(Mutex::new(0));
    let write = file.pwrite(
        0,
        Arc::new(Buffer::new(content)),
        Completion::new_write({
            let written = written.clone();
            let write_file = file.clone();
            move |result| {
                let _keep_alive = &write_file;
                if let Ok(length) = result {
                    *written.lock().unwrap() = length as usize;
                }
            }
        }),
    )?;
    wait_file_completion(coro, &write).await?;
    if *written.lock().unwrap() != expected {
        return Err(Error::IoError("short recovery file write".into()));
    }
    Ok(())
}

async fn sync_path_if_present<Ctx>(
    coro: &Coro<Ctx>,
    io: &Arc<dyn turso_core::IO>,
    path: &str,
) -> Result<()> {
    let Some(file) = io.try_open(path)? else {
        return Ok(());
    };
    let sync = file.sync(
        Completion::new_sync({
            let sync_file = file.clone();
            move |_| {
                let _keep_alive = &sync_file;
            }
        }),
        turso_core::io::FileSyncType::Fsync,
    )?;
    wait_file_completion(coro, &sync).await?;
    Ok(())
}

async fn remove_file_if_present<Ctx>(
    coro: &Coro<Ctx>,
    io: &Arc<dyn turso_core::IO>,
    path: &str,
) -> Result<()> {
    if let Some(file) = io.try_open(path)? {
        // OPFS keeps pre-registered handles and cannot unlink through core IO.
        // Persist an empty file before removal so both backends clear recovery.
        let trunc = file.truncate(
            0,
            Completion::new_trunc({
                let truncate_file = file.clone();
                move |_| {
                    let _keep_alive = &truncate_file;
                }
            }),
        )?;
        wait_file_completion(coro, &trunc).await?;
        sync_path_if_present(coro, io, path).await?;
        io.remove_file(path)?;
    }
    Ok(())
}

/// Fsync the directory that contains `path`, making newly created or removed
/// directory entries (the replace-base marker and backups) durable across a
/// crash. Fsyncing a file's contents does not guarantee its *directory entry*
/// survives a crash, so the guard's crash-safety ordering (marker/backups
/// created before the apply mutates real files; marker removed before backups
/// during cleanup) is only meaningful once the containing directory is synced.
///
/// The replace-base guard requires real durable storage (memory paths are
/// rejected in [`ReplaceBaseApplyGuard::create`]), so a direct `std::fs`
/// directory fsync is appropriate here even though normal file IO flows through
/// [`turso_core::IO`], which has no directory concept. On platforms without
/// POSIX directory-fsync semantics this is a no-op.
fn sync_parent_dir(path: &str) -> Result<()> {
    #[cfg(unix)]
    {
        let parent = std::path::Path::new(path)
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .map(std::path::Path::to_path_buf)
            .unwrap_or_else(|| std::path::PathBuf::from("."));
        let dir = std::fs::File::open(&parent).map_err(|err| {
            Error::DatabaseSyncEngineError(format!(
                "failed to open directory {parent:?} for fsync: {err}"
            ))
        })?;
        dir.sync_all().map_err(|err| {
            Error::DatabaseSyncEngineError(format!("failed to fsync directory {parent:?}: {err}"))
        })?;
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

async fn copy_sync_engine_file<Ctx, IO: SyncEngineIo>(
    coro: &Coro<Ctx>,
    io: Arc<dyn turso_core::IO>,
    sync_engine_io: Arc<IO>,
    source_path: &str,
    target_path: &str,
    metadata_path: &str,
) -> Result<bool> {
    let Some(content) = full_read(
        coro,
        Some(io.clone()),
        sync_engine_io.clone(),
        source_path,
        source_path != metadata_path,
    )
    .await?
    else {
        remove_file_if_present(coro, &io, target_path).await?;
        return Ok(false);
    };
    full_write(
        coro,
        io.clone(),
        sync_engine_io,
        target_path,
        target_path != metadata_path,
        content,
    )
    .await?;
    sync_path_if_present(coro, &io, target_path).await?;
    Ok(true)
}

impl<IO: SyncEngineIo> ReplaceBaseApplyGuard<IO> {
    #[allow(dead_code)]
    async fn create<Ctx>(
        coro: &Coro<Ctx>,
        io: Arc<dyn turso_core::IO>,
        sync_engine_io: SyncEngineIoStats<IO>,
        main_db_path: &str,
        previous_synced_revision: Option<DatabasePullRevision>,
    ) -> Result<Self> {
        if is_memory(main_db_path) {
            return Err(Error::DatabaseSyncEngineError(
                "replace-base local replay preservation requires durable local storage".to_string(),
            ));
        }
        let metadata_path = create_meta_path(main_db_path);
        let file_specs = replace_base_file_specs(main_db_path);
        let mut files = Vec::with_capacity(file_specs.len());
        for (path, name) in file_specs {
            let backup_path = replace_base_backup_path(main_db_path, name);
            let present = copy_sync_engine_file(
                coro,
                io.clone(),
                sync_engine_io.io.clone(),
                &path,
                &backup_path,
                &metadata_path,
            )
            .await?;
            files.push(ReplaceBaseBackupFile {
                path,
                backup_path,
                present,
            });
        }
        let manifest = ReplaceBaseBackupManifest {
            version: 1,
            operation: "replace_base_apply".to_string(),
            main_db_path: main_db_path.to_string(),
            previous_synced_revision,
            files,
        };
        let marker_path = create_replace_base_marker_path(main_db_path);
        full_write(
            coro,
            io.clone(),
            sync_engine_io.io.clone(),
            &marker_path,
            true,
            serde_json::to_vec(&manifest)?,
        )
        .await?;
        sync_path_if_present(coro, &io, &marker_path).await?;
        // Barrier: the marker and all backups (contents already fsynced above and
        // in `copy_sync_engine_file`) must have durable *directory entries* before
        // the caller begins mutating the real db/wal/log/meta files. Otherwise a
        // crash mid-apply could leave the real files partially replaced with no
        // recoverable marker to roll them back.
        sync_parent_dir(main_db_path)?;
        Ok(Self {
            io,
            sync_engine_io,
            main_db_path: main_db_path.to_string(),
            manifest,
        })
    }

    async fn recover_pending<Ctx>(
        coro: &Coro<Ctx>,
        io: Arc<dyn turso_core::IO>,
        sync_engine_io: SyncEngineIoStats<IO>,
        main_db_path: &str,
    ) -> Result<bool> {
        let marker_path = create_replace_base_marker_path(main_db_path);
        let Some(marker) = full_read(
            coro,
            Some(io.clone()),
            sync_engine_io.io.clone(),
            &marker_path,
            true,
        )
        .await?
        .filter(|marker| !marker.is_empty()) else {
            return Ok(false);
        };
        let manifest: ReplaceBaseBackupManifest =
            serde_json::from_slice(&marker).map_err(|err| {
                Error::DatabaseSyncEngineError(format!(
                    "failed to parse pending replace-base recovery marker {marker_path}: {err}"
                ))
            })?;
        tracing::warn!(
            "recover_pending_replace_base(path={}): restoring local files from pending marker",
            main_db_path
        );
        Self {
            io,
            sync_engine_io,
            main_db_path: main_db_path.to_string(),
            manifest,
        }
        .restore(coro)
        .await?;
        Ok(true)
    }

    async fn restore<Ctx>(&self, coro: &Coro<Ctx>) -> Result<()> {
        let metadata_path = create_meta_path(&self.main_db_path);
        for file in &self.manifest.files {
            if file.present {
                let restored = copy_sync_engine_file(
                    coro,
                    self.io.clone(),
                    self.sync_engine_io.io.clone(),
                    &file.backup_path,
                    &file.path,
                    &metadata_path,
                )
                .await?;
                if !restored {
                    return Err(Error::DatabaseSyncEngineError(format!(
                        "replace-base recovery backup is missing: {}",
                        file.backup_path
                    )));
                }
            } else {
                if file.path == metadata_path {
                    full_write(
                        coro,
                        self.io.clone(),
                        self.sync_engine_io.io.clone(),
                        &file.path,
                        false,
                        Vec::new(),
                    )
                    .await?;
                }
                remove_file_if_present(coro, &self.io, &file.path).await?;
            }
        }
        self.cleanup(coro).await
    }

    async fn cleanup<Ctx>(&self, coro: &Coro<Ctx>) -> Result<()> {
        // Clear and sync the marker BEFORE removing the backups. The marker is the sole signal
        // that "backups are authoritative and must be restored on recovery", so
        // its removal must be made durable before any backup disappears.
        // Removing backups first would let a crash in this window leave a marker
        // pointing at missing backups, which fails `restore` on the next open and
        // bricks the database. Once the marker is durably gone, leftover backups
        // are merely orphaned files (harmless, overwritten by the next apply).
        remove_file_if_present(
            coro,
            &self.io,
            &create_replace_base_marker_path(&self.main_db_path),
        )
        .await?;
        sync_parent_dir(&self.main_db_path)?;
        for file in &self.manifest.files {
            remove_file_if_present(coro, &self.io, &file.backup_path).await?;
        }
        sync_path_if_present(coro, &self.io, &self.main_db_path).await?;
        Ok(())
    }

    #[allow(dead_code)]
    async fn mark_complete<Ctx>(&mut self, coro: &Coro<Ctx>) -> Result<()> {
        self.cleanup(coro).await
    }

    #[allow(dead_code)]
    async fn restore_after_error<Ctx>(&self, coro: &Coro<Ctx>, apply_error: Error) -> Error {
        match self.restore(coro).await {
            Ok(()) => apply_error,
            Err(restore_error) => Error::DatabaseSyncEngineError(format!(
                "{apply_error}; additionally failed to restore replace-base backup: {restore_error}"
            )),
        }
    }
}

/// Applies the explicit `logical_mvcc_pull` override on top of the persisted
/// (detected) remote protocol. `None` (auto) defers entirely to detection.
fn resolve_remote_pull_protocol(
    logical_mvcc_pull_override: Option<bool>,
    persisted: RemotePullProtocol,
) -> RemotePullProtocol {
    match logical_mvcc_pull_override {
        Some(true) => RemotePullProtocol::MvccLogical,
        Some(false) => RemotePullProtocol::Pages,
        None => persisted,
    }
}

/// MVCC logical sync is incompatible with partial sync.
/// This used to silently downgrade to page pulls, but the server rejects page
/// incremental pulls for MVCC databases, so a silent downgrade just defers the
/// failure to an opaque protocol error on every pull. Fail fast and loudly
/// instead. Never called for page-mode (legacy) replicas.
fn ensure_logical_mvcc_pull_supported(partial_sync_active: bool) -> Result<()> {
    if partial_sync_active {
        return Err(Error::DatabaseSyncEngineError(
            "MVCC logical sync does not support partial sync; disable partialSyncExperimental for this database".to_string(),
        ));
    }
    Ok(())
}

#[cfg(test)]
fn should_request_logical_pull(
    logical_mvcc_pull_active: bool,
    revision: &Option<DatabasePullRevision>,
) -> bool {
    logical_mvcc_pull_active && matches!(revision, Some(DatabasePullRevision::V1 { .. }))
}

#[cfg(test)]
fn ensure_stream_kind_can_use_legacy_page_apply(stream_kind: DbChangesStreamKind) -> Result<()> {
    match stream_kind {
        DbChangesStreamKind::LegacyPages | DbChangesStreamKind::Pages => Ok(()),
        DbChangesStreamKind::Logical => Err(Error::DatabaseSyncEngineError(
            "logical MVCC apply is not wired into the sync loop yet".to_string(),
        )),
        DbChangesStreamKind::ReplaceBasePages => Err(Error::DatabaseSyncEngineError(
            "replace-base page apply is not wired into the sync loop yet".to_string(),
        )),
    }
}

fn stream_kind_for_pull_updates_v1_result(result: &PullUpdatesV1Result) -> DbChangesStreamKind {
    match result {
        PullUpdatesV1Result::Logical { .. } => DbChangesStreamKind::Logical,
        PullUpdatesV1Result::Pages {
            replace_base: false,
        } => DbChangesStreamKind::Pages,
        PullUpdatesV1Result::Pages { replace_base: true } => DbChangesStreamKind::ReplaceBasePages,
    }
}

/// Executes schema-sensitive SQL and retries transient schema-cookie races.
///
/// Replace-base and raw-page apply can swap database files underneath an open
/// connection. A `SchemaUpdated` error in that window usually means the SQL
/// applied or observed the new schema boundary; reparsing and retrying lets the
/// connection converge without masking persistent SQL errors.
///
/// Returns control to the caller while the statement waits for IO or for the busy timeout.
/// `Connection::execute` would block the thread for the whole wait.
async fn execute_with_schema_retry<Ctx>(
    coro: &Coro<Ctx>,
    conn: &Arc<turso_core::Connection>,
    sql: &str,
) -> Result<()> {
    for attempt in 0..=4 {
        let result = async {
            let mut stmt = conn.prepare(sql)?;
            run_stmt_ignore_rows(coro, &mut stmt).await
        }
        .await;
        match result {
            Ok(()) => return Ok(()),
            Err(Error::TursoError(LimboError::SchemaUpdated)) if attempt < 4 => {
                force_reparse_schema_with_retry(conn)?;
                publish_schema_after_external_restore(conn, "schema retry")?;
            }
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

/// Forces a schema reparse with a small bounded retry for restore races.
#[allow(dead_code)]
fn force_reparse_schema_with_retry(conn: &Arc<turso_core::Connection>) -> Result<()> {
    for attempt in 0..=2 {
        match conn.force_reparse_schema() {
            Ok(()) => return Ok(()),
            Err(LimboError::SchemaUpdated) if attempt < 2 => continue,
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

/// Reparse only this connection's own schema after a raw page/WAL replay,
/// without publishing it to the shared database cache. The caller must publish
/// once the schema is complete (see [`Connection::force_reparse_schema_without_publish`]).
fn force_reparse_schema_without_publish_with_retry(
    conn: &Arc<turso_core::Connection>,
) -> Result<()> {
    for attempt in 0..=2 {
        match conn.force_reparse_schema_without_publish() {
            Ok(()) => return Ok(()),
            Err(LimboError::SchemaUpdated) if attempt < 2 => continue,
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

/// Refresh this connection's own schema from freshly replayed pages without
/// publishing to the shared cache. Publishing is deferred to the caller so the
/// shared schema is only ever updated once the CDC table has been recreated,
/// preventing concurrent statements from observing a `turso_cdc`-less schema.
fn refresh_schema_after_raw_wal_replay_local(
    conn: &Arc<turso_core::Connection>,
    context: &str,
) -> Result<()> {
    conn.get_pager().clear_page_cache(true);
    force_reparse_schema_without_publish_with_retry(conn).map_err(|error| {
        Error::DatabaseSyncEngineError(
            format!("failed to refresh schema after {context}: {error}",),
        )
    })
}

/// Refreshes an open connection after sync has restored files outside SQLite.
///
/// This rebuilds WAL/MVCC state, clears cached pages, reparses schema, and
/// publishes that schema so subsequent replay uses the restored database view.
#[allow(dead_code)]
fn reload_connection_after_external_restore(
    conn: &Arc<turso_core::Connection>,
    context: &str,
) -> Result<()> {
    conn.discard_main_mvcc_tx_after_external_restore();
    match conn.reload_wal_after_external_restore() {
        Ok(()) => {}
        Err(LimboError::SchemaUpdated) => {
            force_reparse_schema_with_retry(conn).map_err(|error| {
                Error::DatabaseSyncEngineError(format!(
                    "failed to refresh schema before retrying WAL reload after {context}: {error}",
                ))
            })?;
            conn.reload_wal_after_external_restore().map_err(|error| {
                Error::DatabaseSyncEngineError(format!(
                    "failed to reload WAL state after {context}: {error}",
                ))
            })?;
        }
        Err(error) => {
            return Err(Error::DatabaseSyncEngineError(format!(
                "failed to reload WAL state after {context}: {error}",
            )));
        }
    }
    conn.get_pager().clear_page_cache(true);
    force_reparse_schema_with_retry(conn).map_err(|error| {
        Error::DatabaseSyncEngineError(
            format!("failed to refresh schema after {context}: {error}",),
        )
    })?;
    publish_schema_after_external_restore(conn, context)?;
    Ok(())
}

/// Publishes the schema of a pull that already committed and released the write lock. Other
/// connections are not gated for these pulls, so one of them can commit DDL in between, and its
/// schema must stay in the shared cache.
fn publish_schema_after_pull_commit(
    conn: &Arc<turso_core::Connection>,
    context: &str,
) -> Result<()> {
    conn.publish_schema_after_external_restore_if_current()
        .map_err(|error| {
            Error::DatabaseSyncEngineError(format!(
                "failed to publish schema after {context}: {error}",
            ))
        })
}

fn publish_schema_after_sync_checkpoint(conn: &Arc<turso_core::Connection>) -> Result<()> {
    conn.get_pager().clear_page_cache(true);
    match force_reparse_schema_with_retry(conn) {
        Ok(()) => match conn.publish_schema_after_external_restore() {
            Ok(()) => Ok(()),
            Err(LimboError::Busy) => {
                tracing::debug!(
                        "checkpoint: schema publish after sync checkpoint skipped due to local busy connection"
                    );
                Ok(())
            }
            Err(error) => Err(Error::DatabaseSyncEngineError(format!(
                "failed to publish schema after sync checkpoint: {error}",
            ))),
        },
        Err(Error::TursoError(LimboError::Busy)) => {
            tracing::debug!(
                "checkpoint: schema refresh after sync checkpoint skipped due to local busy connection"
            );
            Ok(())
        }
        Err(error) => Err(Error::DatabaseSyncEngineError(format!(
            "failed to refresh schema after sync checkpoint: {error}",
        ))),
    }
}

fn publish_schema_after_external_restore(
    conn: &Arc<turso_core::Connection>,
    context: &str,
) -> Result<()> {
    conn.publish_schema_after_external_restore()
        .map_err(|error| {
            Error::DatabaseSyncEngineError(format!(
                "failed to publish schema after {context}: {error}",
            ))
        })
}

/// Marks all current CDC rows as already observed by `client_id`.
#[allow(dead_code)]
async fn acknowledge_existing_cdc_for_client<Ctx>(
    coro: &Coro<Ctx>,
    conn: &Arc<turso_core::Connection>,
    client_id: &str,
    context: &str,
) -> Result<()> {
    let Some(max_change_id) = max_local_change_id(coro, conn).await? else {
        tracing::info!("{context}: no existing local CDC rows to acknowledge");
        return Ok(());
    };
    let (pull_gen, current_change_id) = read_last_change_id(coro, conn, client_id).await?;
    if current_change_id.is_some_and(|change_id| change_id >= max_change_id) {
        tracing::info!(
            "{context}: local CDC already acknowledged through change_id={max_change_id}"
        );
        return Ok(());
    }
    tracing::info!(
        "{context}: acknowledging imported local CDC through change_id={max_change_id} for client_id={client_id}"
    );
    update_last_change_id(coro, conn, client_id, pull_gen, max_change_id).await
}

/// Recreates the local sync metadata table after page-level restore.
///
/// Raw page replay can replace the table contents along with ordinary pages.
/// This helper writes the high-water mark that should survive the restore. It does not publish
/// a sync table it creates; the caller publishes the schema once the write is committed.
#[allow(dead_code)]
async fn rebuild_local_sync_metadata_table<Ctx>(
    coro: &Coro<Ctx>,
    conn: &Arc<turso_core::Connection>,
    client_id: &str,
    pull_gen: i64,
    change_id: i64,
) -> Result<()> {
    publish_schema_after_external_restore(conn, "local sync metadata rebuild")?;
    update_last_change_id(coro, conn, client_id, pull_gen, change_id).await
}

/// Drives a core I/O completion from the sync coroutine executor.
#[allow(dead_code)]
async fn drive_core_completion<Ctx>(
    coro: &Coro<Ctx>,
    io: &Arc<dyn turso_core::IO>,
    completion: Completion,
) -> Result<()> {
    wait_file_completion(coro, &completion).await?;
    io.wait_for_completion(completion)?;
    Ok(())
}

/// Returns true for pull-update streams that physically install remote pages.
#[allow(dead_code)]
fn stream_kind_applies_remote_pages(stream_kind: DbChangesStreamKind) -> bool {
    matches!(
        stream_kind,
        DbChangesStreamKind::LegacyPages
            | DbChangesStreamKind::Pages
            | DbChangesStreamKind::ReplaceBasePages
    )
}

/// Decides whether page updates should be replayed through a SQL connection.
///
/// Legacy protocol keeps the original WAL-session path. V1 page streams use the
/// SQL connection only when there is no active logical replay connection.
#[allow(dead_code)]
fn should_replay_raw_pages_on_sql_conn(
    protocol_version_hint: DatabaseSyncEngineProtocolVersion,
    logical_mvcc_pull_active: bool,
    logical_replay_conn_active: bool,
    stream_kind: DbChangesStreamKind,
    mvcc_active: bool,
) -> bool {
    protocol_version_hint != DatabaseSyncEngineProtocolVersion::Legacy
        && logical_mvcc_pull_active
        && mvcc_active
        && !logical_replay_conn_active
        && matches!(
            stream_kind,
            DbChangesStreamKind::Pages | DbChangesStreamKind::ReplaceBasePages
        )
}

fn resolve_local_replay_floor_change_id(
    use_pushed_change_hint: bool,
    local_pull_gen: i64,
    remote_pull_gen: i64,
    remote_last_change_id: Option<i64>,
    last_pushed_pull_gen_hint: i64,
    last_pushed_change_id_hint: i64,
) -> Option<i64> {
    let mut last_change_id = if remote_pull_gen == local_pull_gen {
        remote_last_change_id
    } else {
        Some(0)
    };

    if use_pushed_change_hint
        && last_pushed_pull_gen_hint == local_pull_gen
        && last_pushed_change_id_hint > 0
        && last_change_id.unwrap_or(0) < last_pushed_change_id_hint
    {
        last_change_id = Some(last_pushed_change_id_hint);
    }

    last_change_id
}

fn synced_change_id_after_remote_apply(
    replayed_local_changes: bool,
    local_replay_floor_change_id: Option<i64>,
    post_apply_change_id: i64,
) -> i64 {
    let change_id = if replayed_local_changes {
        local_replay_floor_change_id.unwrap_or(0)
    } else {
        post_apply_change_id
    };
    change_id.min(post_apply_change_id)
}

fn use_pushed_change_hint_for_local_replay(
    stream_kind: DbChangesStreamKind,
    raw_page_replay_on_sql_conn: bool,
) -> bool {
    !raw_page_replay_on_sql_conn && matches!(stream_kind, DbChangesStreamKind::LegacyPages)
}

mod synced_wal {
    use crate::wal_session::WalSession;
    use crate::Result;
    use turso_core::{types::WalState, LimboError};

    /// Main WAL state after the PASSIVE checkpoint of its synced frames. The fields are
    /// private to this module, so a caller gets the watermark only from `check_under_session`.
    pub(super) struct SyncedWalCheckpoint {
        /// Main WAL frames up to this one hold the last synced state.
        watermark: u64,
        /// Main WAL frames up to this one are in the DB file.
        backfilled: u64,
        /// Salt of the main WAL that `watermark` counts frames of.
        wal_salt: Option<Vec<u32>>,
    }

    /// The synced part of the main WAL, read under a WAL session on the main DB.
    pub(super) struct SyncedWal {
        /// Main WAL frames up to this one hold the last synced state.
        pub(super) watermark: u64,
        /// State of the main WAL under the session.
        pub(super) wal_state: WalState,
        /// Salt of the main WAL under the session.
        pub(super) wal_salt: Option<Vec<u32>>,
    }

    impl SyncedWalCheckpoint {
        pub(super) fn new(watermark: u64, backfilled: u64, wal_salt: Option<Vec<u32>>) -> Self {
            Self {
                watermark,
                backfilled,
                wal_salt,
            }
        }

        /// Whether the DB file has every main WAL frame up to the watermark.
        pub(super) fn backfilled_to_watermark(&self) -> bool {
            self.backfilled >= self.watermark
        }

        /// Returns the synced part of the main WAL. `main_session` is a begun session on the
        /// main DB, so the WAL cannot change meanwhile. `wal_salt` is the salt of the main WAL
        /// file, read under that session.
        ///
        /// On a WAL database, fails with Busy if the WAL was restarted after the PASSIVE
        /// checkpoint. Between the two, a TRUNCATE or RESTART checkpoint on an app connection
        /// can empty the WAL, and an app write can start a new one. The watermark counts frames
        /// of the old WAL, so the frames of the new WAL, which are local changes, would count
        /// as synced. On an MVCC database (`mvcc`), the SDK's sync busy gate stops the app's
        /// statements during sync operations, and the PASSIVE checkpoint itself empties the
        /// WAL.
        pub(super) fn check_under_session(
            self,
            main_session: &WalSession,
            wal_salt: Option<Vec<u32>>,
            mvcc: bool,
        ) -> Result<SyncedWal> {
            assert!(main_session.in_txn(), "the main WAL session must be begun");
            let wal_state = main_session.conn().wal_state()?;
            if !mvcc
                && self.watermark > 0
                && (wal_salt != self.wal_salt || wal_state.max_frame < self.watermark)
            {
                tracing::info!(
                    "the main WAL was restarted after the PASSIVE checkpoint: watermark={}, salt={:?}, now {:?}, salt={:?}",
                    self.watermark,
                    self.wal_salt,
                    wal_state,
                    wal_salt
                );
                return Err(LimboError::Busy.into());
            }
            Ok(SyncedWal {
                watermark: self.watermark,
                wal_state,
                wal_salt,
            })
        }
    }
}
use synced_wal::{SyncedWal, SyncedWalCheckpoint};

impl<IO: SyncEngineIo> DatabaseSyncEngine<IO> {
    pub async fn read_db_meta<Ctx>(
        coro: &Coro<Ctx>,
        io: Option<Arc<dyn turso_core::IO>>,
        sync_engine_io: SyncEngineIoStats<IO>,
        main_db_path: &str,
    ) -> Result<Option<DatabaseMetadata>> {
        Self::read_db_meta_with_encryption(coro, io, sync_engine_io, main_db_path, None).await
    }

    pub async fn read_db_meta_with_encryption<Ctx>(
        coro: &Coro<Ctx>,
        io: Option<Arc<dyn turso_core::IO>>,
        sync_engine_io: SyncEngineIoStats<IO>,
        main_db_path: &str,
        crypto: Option<&turso_core::EncryptionContext>,
    ) -> Result<Option<DatabaseMetadata>> {
        let path = create_meta_path(main_db_path);
        let is_memory = is_memory(main_db_path);
        let meta = if is_memory {
            full_read(coro, io, sync_engine_io.io.clone(), &path, true).await?
        } else {
            let completion = sync_engine_io.full_read(&path)?;
            let data = wait_all_results(coro, &completion, None).await?;
            match completion.status()? {
                // Hosts can keep metadata outside core's filesystem (localStorage
                // and OPFS in browsers). Their existence result is authoritative.
                Some(404) => None,
                _ if !data.is_empty() => Some(data),
                _ => None,
            }
        };
        match meta {
            Some(meta) => Ok(Some(DatabaseMetadata::load_with_encryption(&meta, crypto)?)),
            None => Ok(None),
        }
    }

    pub async fn bootstrap_db<Ctx>(
        coro: &Coro<Ctx>,
        io: Arc<dyn turso_core::IO>,
        sync_engine_io: SyncEngineIoStats<IO>,
        main_db_path: &str,
        opts: &DatabaseSyncEngineOpts,
        meta: Option<DatabaseMetadata>,
    ) -> Result<DatabaseMetadata> {
        tracing::info!("bootstrap_db(path={}): opts={:?}", main_db_path, opts);
        let local_crypto = opts.local_encryption_context()?;
        if local_crypto.is_some() && meta.is_none() {
            if !opts.bootstrap_if_empty
                || opts
                    .encryption
                    .as_ref()
                    .and_then(|config| config.cloud_key())
                    .is_none()
            {
                return Err(Error::DatabaseSyncEngineError(
                    "encrypted sync creation requires a cloud key and full bootstrap".into(),
                ));
            }
            // Recovery runs before bootstrap. Remaining artifacts must not be
            // silently reused by fresh creation, even when they are empty.
            // The browser pre-registers empty core files; host storage still
            // distinguishes user artifacts from those automatically created files.
            let recovery_paths = std::iter::once(create_replace_base_marker_path(main_db_path))
                .chain(
                    replace_base_file_specs(main_db_path)
                        .into_iter()
                        .map(|(_, name)| replace_base_backup_path(main_db_path, name)),
                );
            for path in recovery_paths {
                let exists = if is_memory(main_db_path) {
                    io.try_open(&path)?.is_some()
                } else {
                    let completion = sync_engine_io.full_read(&path)?;
                    let data = wait_all_results(coro, &completion, None).await?;
                    match completion.status()? {
                        // Host storage can differ from core IO (e.g. localStorage).
                        Some(404) => false,
                        Some(204) => true,
                        _ if !data.is_empty() => true,
                        // Legacy hosts conflate absent and empty files.
                        _ => io.try_open(&path)?.is_some(),
                    }
                };
                if exists {
                    return Err(Error::DatabaseSyncEngineError(format!(
                        "cannot bootstrap encrypted sync over existing recovery artifact without valid metadata: {path}"
                    )));
                }
            }
            for path in sync_database_file_paths(main_db_path) {
                if let Some(file) = io.try_open(&path)? {
                    if file.size()? != 0 {
                        return Err(Error::DatabaseSyncEngineError(format!(
                            "cannot bootstrap encrypted sync over existing replica file without valid metadata: {path}"
                        )));
                    }
                }
            }
        }
        if meta.is_none() {
            let nonempty = io
                .try_open(main_db_path)?
                .map(|file| file.size())
                .transpose()?
                .is_some_and(|size| size != 0);
            if nonempty {
                // Omitting the local key must not let bootstrap overwrite encrypted data.
                let plaintext_magic = DatabaseHeader::default().magic;
                let header = Arc::new(Buffer::new_temporary(plaintext_magic.len()));
                let file = io.open_file(main_db_path, OpenFlags::ReadOnly, false)?;
                let read_file = file.clone();
                let completion = file.pread(
                    0,
                    Completion::new_read(header.clone(), move |result| {
                        let _keep_alive = &read_file;
                        if let Ok((buffer, length)) = result {
                            if length as usize != buffer.len() {
                                buffer.as_mut_slice().fill(0);
                            }
                        }
                        None
                    }),
                )?;
                wait_file_completion(coro, &completion).await?;
                if header.as_slice() != plaintext_magic
                    && (!opts.bootstrap_if_empty || !bootstrap_file_is_zeroed(coro, &file).await?)
                {
                    return Err(LimboError::NotADB.into());
                }
            }
        }
        let meta_path = create_meta_path(main_db_path);
        let partial_sync_opts = opts.partial_sync_opts.clone();
        let partial = partial_sync_opts.is_some();
        // Explicit override for tests / escape hatch. None (the default)
        // auto-detects the remote protocol from the first pull-updates
        // response and persists it in the metadata.
        let forced_protocol = match opts.logical_mvcc_pull {
            Some(true) => Some(RemotePullProtocol::MvccLogical),
            Some(false) => Some(RemotePullProtocol::Pages),
            None => None,
        };
        if forced_protocol == Some(RemotePullProtocol::MvccLogical) {
            // The legacy wire protocol has no MVCC variant; reject the
            // override at open time instead of failing on the first pull.
            if opts.protocol_version_hint == DatabaseSyncEngineProtocolVersion::Legacy {
                return Err(Error::DatabaseSyncEngineError(
                    "the logical_mvcc_pull override is not supported with the legacy sync protocol"
                        .to_string(),
                ));
            }
            ensure_logical_mvcc_pull_supported(partial)?;
        }

        let configuration = DatabaseSavedConfiguration {
            remote_url: opts.remote_url.clone(),
            partial_sync_prefetch: opts.partial_sync_opts.as_ref().map(|p| p.prefetch),
            partial_sync_segment_size: opts.partial_sync_opts.as_ref().map(|p| p.segment_size),
        };
        let meta = match meta {
            Some(mut meta) => {
                let mut metadata_changed = meta.update_configuration(configuration);
                if let Some(forced) = forced_protocol {
                    if meta.remote_pull_protocol != forced {
                        meta.remote_pull_protocol = forced;
                        metadata_changed = true;
                    }
                }
                // A replica already syncing logically must fail fast if the
                // configuration drifted into an unsupported combination.
                if meta.remote_pull_protocol == RemotePullProtocol::MvccLogical {
                    ensure_logical_mvcc_pull_supported(partial)?;
                }
                if metadata_changed {
                    full_write(
                        coro,
                        io.clone(),
                        sync_engine_io.io.clone(),
                        &meta_path,
                        is_memory(main_db_path),
                        meta.dump_with_encryption(local_crypto.as_ref())?,
                    )
                    .await?;
                }
                meta
            }
            None if opts.bootstrap_if_empty => {
                let client_unique_id = format!("{}-{}", opts.client_name, uuid::Uuid::new_v4());
                let (revision, detected_protocol) = bootstrap_db_file(
                    &SyncOperationCtx::new(
                        coro,
                        &sync_engine_io,
                        opts.remote_url.clone(),
                        opts.encryption.as_ref(),
                    ),
                    &io,
                    main_db_path,
                    opts.protocol_version_hint,
                    partial_sync_opts,
                    opts.pull_bytes_threshold,
                    opts.pull_parallel_requests,
                    local_crypto.as_ref(),
                )
                .await?;
                let remote_pull_protocol = forced_protocol.unwrap_or(detected_protocol);
                if remote_pull_protocol == RemotePullProtocol::MvccLogical {
                    ensure_logical_mvcc_pull_supported(partial)?;
                }
                let meta = DatabaseMetadata {
                    version: DATABASE_METADATA_VERSION.to_string(),
                    client_unique_id,
                    synced_revision: Some(revision.clone()),
                    revert_since_wal_salt: None,
                    revert_since_wal_watermark: 0,
                    last_pushed_change_id_hint: 0,
                    last_pushed_pull_gen_hint: 0,
                    last_pushed_replay_floor_change_id_hint: 0,
                    last_pull_unix_time: Some(io.current_time_wall_clock().secs),
                    last_push_unix_time: None,
                    partial_bootstrap_server_revision: if partial {
                        Some(revision.clone())
                    } else {
                        None
                    },
                    fresh_bootstrap_pending_cdc_ack: false,
                    fresh_bootstrap_catch_up_pending: remote_pull_protocol
                        == RemotePullProtocol::MvccLogical,
                    remote_pull_protocol,
                    logical_table_names_by_stable_id: Default::default(),
                    saved_configuration: Some(configuration),
                };
                tracing::info!("write metadata after successful bootstrap");

                full_write(
                    coro,
                    io.clone(),
                    sync_engine_io.io.clone(),
                    &meta_path,
                    is_memory(main_db_path),
                    meta.dump_with_encryption(local_crypto.as_ref())?,
                )
                .await?;
                // todo: what happen if we will actually update the metadata on disk but fail and so in memory state will not be updated
                meta
            }
            None => {
                if opts.protocol_version_hint == DatabaseSyncEngineProtocolVersion::Legacy {
                    return Err(Error::DatabaseSyncEngineError(
                        "deferred bootstrap is not supported for legacy protocol".to_string(),
                    ));
                }
                if partial {
                    return Err(Error::DatabaseSyncEngineError(
                        "deferred bootstrap is not supported for partial sync".to_string(),
                    ));
                }
                let client_unique_id = format!("{}-{}", opts.client_name, uuid::Uuid::new_v4());
                // Deferred bootstrap: the remote's protocol is unknowable
                // until the first server contact; the first pull resolves it.
                let remote_pull_protocol = forced_protocol.unwrap_or(RemotePullProtocol::Unknown);
                let meta = DatabaseMetadata {
                    version: DATABASE_METADATA_VERSION.to_string(),
                    client_unique_id,
                    synced_revision: None,
                    revert_since_wal_salt: None,
                    revert_since_wal_watermark: 0,
                    last_pushed_change_id_hint: 0,
                    last_pushed_pull_gen_hint: 0,
                    last_pushed_replay_floor_change_id_hint: 0,
                    last_pull_unix_time: None,
                    last_push_unix_time: None,
                    partial_bootstrap_server_revision: None,
                    fresh_bootstrap_pending_cdc_ack: false,
                    fresh_bootstrap_catch_up_pending: false,
                    remote_pull_protocol,
                    logical_table_names_by_stable_id: Default::default(),
                    saved_configuration: Some(configuration),
                };
                tracing::info!("write metadata after successful bootstrap");
                full_write(
                    coro,
                    io.clone(),
                    sync_engine_io.io.clone(),
                    &meta_path,
                    is_memory(main_db_path),
                    meta.dump_with_encryption(local_crypto.as_ref())?,
                )
                .await?;
                // todo: what happen if we will actually update the metadata on disk but fail and so in memory state will not be updated
                meta
            }
        };

        if meta.version != DATABASE_METADATA_VERSION {
            return Err(Error::DatabaseSyncEngineError(format!(
                "unsupported metadata version: {}",
                meta.version
            )));
        }

        tracing::info!("check if main db file exists");

        let main_exists = io.try_open(main_db_path)?.is_some();
        if !main_exists && meta.synced_revision.is_some() {
            let error = "main DB file doesn't exists, but metadata is".to_string();
            return Err(Error::DatabaseSyncEngineError(error));
        }

        Ok(meta)
    }

    pub fn init_db_storage(
        io: Arc<dyn turso_core::IO>,
        sync_engine_io: SyncEngineIoStats<IO>,
        meta: &DatabaseMetadata,
        main_db_path: &str,
        encryption: Option<&crate::sync_encryption::SyncEncryption>,
    ) -> Result<Arc<dyn DatabaseStorage>> {
        let db_file = io.open_file(main_db_path, turso_core::OpenFlags::Create, false)?;
        let db_file: Arc<dyn DatabaseStorage> = if let Some(partial_sync_opts) =
            meta.partial_sync_opts()
        {
            let Some(partial_bootstrap_server_revision) = &meta.partial_bootstrap_server_revision
            else {
                return Err(Error::DatabaseSyncEngineError(
                    "partial_bootstrap_server_revision must be set in the metadata".to_string(),
                ));
            };
            let DatabasePullRevision::V1 { revision } = &partial_bootstrap_server_revision else {
                return Err(Error::DatabaseSyncEngineError(
                    "partial sync is supported only for V1 protocol".to_string(),
                ));
            };
            tracing::info!("create LazyDatabaseStorage database storage");
            Arc::new(LazyDatabaseStorage::new(
                db_file,
                None, // todo(sivukhin): allocate dirty file for FS IO
                sync_engine_io.clone(),
                revision.to_string(),
                partial_sync_opts,
                meta.saved_configuration
                    .as_ref()
                    .and_then(|x| x.remote_url.as_ref())
                    .cloned(),
                encryption.cloned(),
            )?)
        } else {
            Arc::new(turso_core::storage::database::DatabaseFile::new(db_file))
        };

        Ok(db_file)
    }

    pub async fn open_db<Ctx>(
        coro: &Coro<Ctx>,
        io: Arc<dyn turso_core::IO>,
        sync_engine_io: SyncEngineIoStats<IO>,
        main_db: Arc<turso_core::Database>,
        opts: DatabaseSyncEngineOpts,
    ) -> Result<Self> {
        let main_db_path = main_db.path.to_string();
        let local_crypto = opts.local_encryption_context()?;
        tracing::info!("open_db(path={}): opts={:?}", main_db_path, opts);
        // A previous process may have crashed after writing the replace-base
        // marker but before completing local replay. Restore the backed-up
        // files before reading metadata or creating tape connections.
        let recovered = ReplaceBaseApplyGuard::recover_pending(
            coro,
            io.clone(),
            sync_engine_io.clone(),
            &main_db_path,
        )
        .await?;
        if recovered {
            // Recovery restored files behind this already-open Database handle,
            // so rebuild its shared WAL/MVCC view before continuing.
            main_db.reload_wal_after_external_restore_with_encryption_key(opts.local_key())?;
        }

        let meta_path = create_meta_path(&main_db_path);

        let meta = full_read(
            coro,
            Some(io.clone()),
            sync_engine_io.io.clone(),
            &meta_path,
            is_memory(&main_db_path),
        )
        .await?;
        let Some(meta) = meta else {
            return Err(Error::DatabaseSyncEngineError(
                "meta must be initialized before open".to_string(),
            ));
        };
        let meta = DatabaseMetadata::load_with_encryption(&meta, local_crypto.as_ref())?;

        // DB wasn't synced with remote but will be encrypted on remote - so we must properly set reserved bytes field in advance
        if meta.synced_revision.is_none() && opts.reserved_bytes != 0 {
            let conn = main_db.connect(opts.connect_options())?;
            conn.wal_auto_actions_disable();
            conn.set_reserved_bytes(opts.reserved_bytes as u8)?;

            // write transaction forces allocation of root DB page
            conn.execute("BEGIN IMMEDIATE")?;
            conn.execute("COMMIT")?;
        }

        let tape_opts = DatabaseTapeOpts {
            cdc_table: None,
            cdc_mode: Some("full".to_string()),
            disable_auto_checkpoint: true,
            busy_timeout: opts.busy_timeout,
        };
        tracing::info!("initialize database tape connection: path={}", main_db_path);
        let main_db_io = main_db.io.clone();
        let main_db_file = main_db.db_file.clone();
        let main_tape =
            DatabaseTape::new_with_opts(main_db, tape_opts).with_encryption_key(opts.local_key());
        // Initialize CDC pragma and cache CDC version so iterate_changes() can work
        main_tape.connect(coro).await?;

        let changes_path = create_changes_path(&main_db_path);
        let changes_file = main_db_io.open_file(&changes_path, OpenFlags::Create, false)?;

        let db = Self {
            io: main_db_io,
            sync_engine_io,
            db_file: main_db_file,
            main_tape,
            main_db_path: main_db_path.to_string(),
            main_db_wal_path: create_main_db_wal_path(&main_db_path),
            revert_db_wal_path: create_revert_db_wal_path(&main_db_path),
            meta_path: create_meta_path(&main_db_path),
            changes_file: Arc::new(Mutex::new(Some(ChangesFile::new(
                changes_file,
                local_crypto.clone(),
            )))),
            opts,
            meta: Mutex::new(meta.clone()),
            client_unique_id: meta.client_unique_id.clone(),
            local_crypto,
        };
        db.set_checkpoint_frame_cap(&meta);

        let synced_revision = meta.synced_revision.as_ref();
        if let Some(DatabasePullRevision::Legacy {
            synced_frame_no: None,
            ..
        }) = synced_revision
        {
            // sync WAL from the remote in case of bootstrap - all subsequent initializations will be fast.
            // Long-polling is disabled: connect() must not wait for future changes.
            let changes = db.wait_changes_from_remote_inner(coro, None).await?;
            db.apply_changes_from_remote(coro, changes).await?;
        }
        // An MVCC bootstrap serves the last durable generation base so commits
        // since the last natural checkpoint exist only in the retained
        // logical log. Catch up with one incremental pull so a freshly
        // bootstrapped database is current at connect time, matching what
        // page-protocol bootstraps always provided.
        if meta.fresh_bootstrap_catch_up_pending
            && meta.remote_pull_protocol == RemotePullProtocol::MvccLogical
        {
            // An empty generation base has no page-one journal-mode header to inherit.
            db.ensure_local_mvcc_journal_mode(coro).await?;
        }
        db.catch_up_after_fresh_bootstrap(coro).await?;

        tracing::info!("sync engine was initialized");
        Ok(db)
    }

    /// Creates new instance of SyncEngine and initialize it immediately if no consistent local data exists
    pub async fn create_db<Ctx>(
        coro: &Coro<Ctx>,
        io: Arc<dyn turso_core::IO>,
        sync_engine_io: SyncEngineIoStats<IO>,
        main_db_path: &str,
        opts: DatabaseSyncEngineOpts,
    ) -> Result<Self> {
        let local_crypto = opts.local_encryption_context()?;
        ReplaceBaseApplyGuard::recover_pending(
            coro,
            io.clone(),
            sync_engine_io.clone(),
            main_db_path,
        )
        .await?;
        let meta = Self::read_db_meta_with_encryption(
            coro,
            Some(io.clone()),
            sync_engine_io.clone(),
            main_db_path,
            local_crypto.as_ref(),
        )
        .await?;
        let meta = Self::bootstrap_db(
            coro,
            io.clone(),
            sync_engine_io.clone(),
            main_db_path,
            &opts,
            meta,
        )
        .await?;
        let main_db_storage = Self::init_db_storage(
            io.clone(),
            sync_engine_io.clone(),
            &meta,
            main_db_path,
            opts.encryption.as_ref(),
        )?;

        // Use async database opening that yields on IO for large schemas
        let main_db_options = turso_core::OpenOptions::new(Arc::new(SqliteDialect))
            .storage(main_db_storage)
            .flags(OpenFlags::Create)
            .db_opts(opts.db_opts)
            .encryption(opts.local_options());
        let mut open_state = turso_core::OpenDbAsyncState::new();
        let main_db = loop {
            match turso_core::Database::open_async(
                &mut open_state,
                io.clone(),
                main_db_path,
                &main_db_options,
            )? {
                turso_core::IOResult::Done(db) => break db,
                turso_core::IOResult::IO(io_completion) => {
                    while !io_completion.finished() {
                        coro.yield_(SyncEngineIoResult::IO).await?;
                    }
                }
            }
        };

        Self::open_db(coro, io, sync_engine_io, main_db, opts).await
    }

    async fn open_revert_db_conn<Ctx>(
        &self,
        coro: &Coro<Ctx>,
    ) -> Result<Arc<turso_core::Connection>> {
        let db = {
            let options = turso_core::OpenOptions::new(Arc::new(SqliteDialect))
                .storage(self.db_file.clone())
                .wal_path(self.revert_db_wal_path.clone())
                .flags(OpenFlags::Create)
                .db_opts(self.opts.db_opts)
                .encryption(self.opts.local_options());
            let mut state = OpenDbAsyncState::new();
            loop {
                match turso_core::Database::do_open_async(
                    &mut state,
                    self.io.clone(),
                    &self.main_db_path,
                    &options,
                )? {
                    turso_core::IOResult::Done(db) => break db,
                    turso_core::IOResult::IO(io_completion) => {
                        while !io_completion.finished() {
                            coro.yield_(SyncEngineIoResult::IO).await?;
                        }
                        continue;
                    }
                }
            }
        };
        let conn = db.connect(self.opts.connect_options())?;
        conn.wal_auto_actions_disable();
        Ok(conn)
    }

    async fn checkpoint_passive<Ctx>(&self, coro: &Coro<Ctx>) -> Result<SyncedWalCheckpoint> {
        let watermark = self.meta().revert_since_wal_watermark;
        tracing::info!(
            "checkpoint(path={:?}): revert_since_wal_watermark={}",
            self.main_db_path,
            watermark
        );
        let main_conn = connect_untracked(&self.main_tape)?;
        let main_wal_salt = self.main_wal_salt(coro).await?;

        tracing::info!(
            "checkpoint(path={:?}): main_wal_salt={:?}",
            self.main_db_path,
            main_wal_salt
        );

        let revert_since_wal_salt = self.meta().revert_since_wal_salt.clone();
        if revert_since_wal_salt.is_some() && main_wal_salt != revert_since_wal_salt {
            self.update_meta(coro, |meta| {
                meta.revert_since_wal_watermark = 0;
                meta.revert_since_wal_salt = main_wal_salt.clone();
            })
            .await?;
            return Ok(SyncedWalCheckpoint::new(0, 0, main_wal_salt));
        }
        // we do this Passive checkpoint in order to transfer all synced frames to the DB file and make history of revert DB valid
        // if we will not do that we will be in situation where WAL in the revert DB is not valid relative to the DB file
        // the checkpoint stops early if another connection reads a snapshot older than the watermark
        aristo::intent_stmt!(
            "This PASSIVE checkpoint does not copy frames after the revert watermark. \
             These frames contain local changes that are not synced. Sync checkpoints and \
             pulls read pages as they were at the revert watermark. For a correct read, \
             the DB file must not contain these changes. If you remove the upper bound, \
             the checkpoint copies these changes to the DB file.",
            verify = "test",
            id = "passive_checkpoint_stops_at_revert_watermark",
            parent = "db_file_contains_exactly_synced_frames_before_revert_wal"
        );
        let result = main_conn.checkpoint(turso_core::CheckpointMode::Passive {
            upper_bound_inclusive: Some(watermark),
        })?;
        tracing::info!(
            "checkpoint(path={:?}): checkpointed portion of WAL: {:?}",
            self.main_db_path,
            result
        );
        if result.wal_max_frame < watermark {
            // The WAL has fewer frames than the watermark counts, so a TRUNCATE or RESTART
            // checkpoint on an app connection restarted it. A restart copies every frame to the
            // DB file first, so treat it as a new WAL, as above. The salt check above can miss
            // it: after RESTART, the WAL file keeps its old salt until the next write.
            self.update_meta(coro, |meta| {
                meta.revert_since_wal_watermark = 0;
                meta.revert_since_wal_salt = None;
            })
            .await?;
            return Ok(SyncedWalCheckpoint::new(0, 0, None));
        }
        Ok(SyncedWalCheckpoint::new(
            watermark,
            result.wal_total_backfilled,
            main_wal_salt,
        ))
    }

    pub async fn stats<Ctx>(&self, coro: &Coro<Ctx>) -> Result<SyncEngineStats> {
        let main_conn = connect_untracked(&self.main_tape)?;
        let change_id = self.meta().last_pushed_change_id_hint;
        let last_pull_unix_time = self.meta().last_pull_unix_time;
        let revision = self.meta().synced_revision.clone().map(|x| match x {
            DatabasePullRevision::Legacy {
                generation,
                synced_frame_no,
            } => format!("generation={generation},synced_frame_no={synced_frame_no:?}"),
            DatabasePullRevision::V1 { revision } => revision,
        });
        let last_push_unix_time = self.meta().last_push_unix_time;
        let revert_wal_path = &self.revert_db_wal_path;
        let revert_wal_file = self.io.try_open(revert_wal_path)?;
        let revert_wal_size = revert_wal_file.map(|f| f.size()).transpose()?.unwrap_or(0);
        let main_wal_frames = main_conn.wal_state()?.max_frame;
        let main_wal_size = if main_wal_frames == 0 {
            0
        } else {
            WAL_FRAME_HEADER as u64 + WAL_FRAME_SIZE as u64 * main_wal_frames
        };
        Ok(SyncEngineStats {
            cdc_operations: count_local_changes(coro, &main_conn, &self.opts, change_id).await?,
            main_wal_size,
            revert_wal_size,
            last_pull_unix_time,
            last_push_unix_time,
            revision,
            network_sent_bytes: self
                .sync_engine_io
                .network_stats
                .written_bytes
                .load(Ordering::SeqCst),
            network_received_bytes: self
                .sync_engine_io
                .network_stats
                .read_bytes
                .load(Ordering::SeqCst),
        })
    }

    pub async fn checkpoint<Ctx>(&self, coro: &Coro<Ctx>) -> Result<()> {
        let main_conn = connect_untracked(&self.main_tape)?;
        if self.meta().logical_mvcc_pull_active() && main_conn.mvcc_enabled() {
            let main_wal_state = main_conn.wal_state()?;
            let result = main_conn.checkpoint(turso_core::CheckpointMode::Truncate {
                upper_bound_inclusive: Some(main_wal_state.max_frame),
            })?;
            tracing::info!(
                "checkpoint(path={:?}): logical MVCC TRUNCATE checkpoint result: {:?}",
                self.main_db_path,
                result
            );
            if !result.everything_backfilled() {
                return Err(LimboError::Busy.into());
            }
            self.update_meta(coro, |meta| {
                meta.revert_since_wal_salt = None;
                meta.revert_since_wal_watermark = 0;
            })
            .await?;
            publish_schema_after_sync_checkpoint(&main_conn)?;
            return Ok(());
        }

        let busy_timeout = if self.checkpoint_needs_sync_busy_gate() {
            // The SDK fails the app's statements meanwhile, so the app cannot release a lock.
            std::time::Duration::ZERO
        } else {
            self.opts.busy_timeout
        };
        aristo::intent_stmt!(
            "For a correct revert WAL, the DB file must contain all synced frames and no \
             other frames. If a reader has a snapshot that ends before the revert \
             watermark, a PASSIVE checkpoint stops at that snapshot. The checkpoint does \
             not return an error. Without this check, the sync checkpoint writes an \
             incorrect revert WAL. Then a later pull damages b-trees.",
            verify = "test",
            id = "db_file_contains_exactly_synced_frames_before_revert_wal"
        );
        // A reader whose snapshot ends before the watermark started before the last pull or
        // checkpoint. New readers see the whole synced part, so wait for the old ones to end.
        // Wait the same way while another connection holds a lock the PASSIVE checkpoint needs.
        let mut busy_wait = BusyWait::new(self.io.clone(), busy_timeout);
        let passive = loop {
            match self.checkpoint_passive(coro).await {
                Ok(passive) if passive.backfilled_to_watermark() => break passive,
                Ok(_) => tracing::info!(
                    "checkpoint(path={:?}): not all synced WAL frames are in the DB file because a connection reads an older snapshot",
                    self.main_db_path,
                ),
                Err(Error::TursoError(LimboError::Busy)) => tracing::info!(
                    "checkpoint(path={:?}): PASSIVE checkpoint is busy",
                    self.main_db_path,
                ),
                Err(error) => return Err(error),
            }
            busy_wait.wait(coro).await?;
        };
        tracing::info!(
            "checkpoint(path={:?}): passive checkpoint is done",
            self.main_db_path
        );
        let revert_conn = self.open_revert_db_conn(coro).await?;

        let mut page = [0u8; PAGE_SIZE];
        let db_size = if try_wal_watermark_read_page(coro, &revert_conn, 1, &mut page, None).await?
        {
            db_size_from_page(&page)
        } else {
            0
        };

        tracing::info!(
            "checkpoint(path={:?}): revert DB initial size: {}",
            self.main_db_path,
            db_size
        );

        let watermark;
        let main_wal_state;
        let main_wal_salt;
        {
            let mut revert_session = WalSession::new(revert_conn.clone());
            revert_session.begin(coro, busy_timeout).await?;

            let mut main_session = WalSession::new(main_conn.clone());
            main_session.begin(coro, busy_timeout).await?;

            // The metadata pairs the watermark with the salt of the WAL it counts, so read
            // the salt under the same session as `max_frame`. Before the session begins, a
            // local write can add frames to a WAL file that a TRUNCATE checkpoint emptied.
            SyncedWal {
                watermark,
                wal_state: main_wal_state,
                wal_salt: main_wal_salt,
            } = self.synced_wal(coro, passive, &main_session).await?;

            let mut revert_session = DatabaseWalSession::new(coro, revert_session).await?;

            let main_changed_pages = main_conn.wal_changed_pages_after(watermark)?;
            tracing::info!(
                "checkpoint(path={:?}): collected {} changed pages",
                self.main_db_path,
                main_changed_pages.len()
            );
            let revert_changed_pages: HashSet<u32> = revert_conn
                .wal_changed_pages_after(0)?
                .into_iter()
                .collect();
            for page_no in main_changed_pages {
                if revert_changed_pages.contains(&page_no) {
                    tracing::debug!(
                        "checkpoint(path={:?}): skip page {} as it present in revert WAL",
                        self.main_db_path,
                        page_no
                    );
                    continue;
                }
                if page_no > db_size {
                    tracing::debug!(
                        "checkpoint(path={:?}): skip page {} as it ahead of revert-DB size",
                        self.main_db_path,
                        page_no
                    );
                    continue;
                }

                let end_read_result = try_wal_watermark_read_page(
                    coro,
                    &main_conn,
                    page_no,
                    &mut page,
                    Some(watermark),
                )
                .await?;
                if !end_read_result {
                    tracing::debug!(
                        "checkpoint(path={:?}): skip page {} as it was allocated in the WAL portion for revert",
                        self.main_db_path,
                        page_no
                    );
                    continue;
                }
                tracing::debug!(
                    "checkpoint(path={:?}): append page {} (current db_size={})",
                    self.main_db_path,
                    page_no,
                    db_size
                );
                revert_session.append_page(page_no, &page)?;
            }
            revert_session.commit(db_size)?;
            revert_session.wal_session.end(false)?;
        }
        // The revert frames above are written through raw WAL inserts (pwrite
        // without fsync) and the session is closed with force_commit=false,
        // which doesn't sync either. Persist them durably before update_meta
        // records the new revert watermark: otherwise a crash could lose revert
        // frames the metadata claims exist, corrupting the next rollback.
        if let Some(revert_wal_file) = self.io.try_open(&self.revert_db_wal_path)? {
            sync_file(coro, &revert_wal_file).await?;
        }
        self.update_meta(coro, |meta| {
            meta.revert_since_wal_salt = main_wal_salt;
            meta.revert_since_wal_watermark = main_wal_state.max_frame;
        })
        .await?;

        // The metadata above is valid whether or not this TRUNCATE runs: the revert WAL holds
        // the synced pages of every frame up to the new watermark, and the next checkpoint
        // copies these frames to the DB file. So on a WAL database the TRUNCATE is best effort:
        // a reader that uses the WAL, or an app commit after the watermark, stops it, and new
        // readers can keep the WAL in use, so waiting for them can take the whole busy timeout.
        match main_conn.checkpoint(turso_core::CheckpointMode::Truncate {
            upper_bound_inclusive: Some(main_wal_state.max_frame),
        }) {
            Ok(result) => tracing::info!(
                "checkpoint(path={:?}): main DB TRUNCATE checkpoint result: {:?}",
                self.main_db_path,
                result
            ),
            Err(LimboError::Busy) if !self.checkpoint_needs_sync_busy_gate() => tracing::info!(
                "checkpoint(path={:?}): other connections use the WAL, so it stays; the next checkpoint copies it",
                self.main_db_path,
            ),
            Err(error) => return Err(error.into()),
        }
        if self.checkpoint_needs_sync_busy_gate() {
            publish_schema_after_sync_checkpoint(&main_conn)?;
        } else {
            // The app can commit DDL during the checkpoint. Keep its newer shared schema.
            main_conn.get_pager().clear_page_cache(true);
            publish_schema_after_pull_commit(&main_conn, "sync checkpoint")?;
        }

        Ok(())
    }

    /// Runs `SyncedWalCheckpoint::check_under_session` with the salt of the main WAL file.
    async fn synced_wal<Ctx>(
        &self,
        coro: &Coro<Ctx>,
        passive: SyncedWalCheckpoint,
        main_session: &WalSession,
    ) -> Result<SyncedWal> {
        let wal_salt = self.main_wal_salt(coro).await?;
        passive.check_under_session(main_session, wal_salt, self.main_tape.mvcc_enabled())
    }

    /// Salt from the header of the main WAL file, or `None` if the file is missing or empty.
    async fn main_wal_salt<Ctx>(&self, coro: &Coro<Ctx>) -> Result<Option<Vec<u32>>> {
        match self.io.try_open(&self.main_db_wal_path)? {
            Some(main_wal) => read_wal_salt(coro, &main_wal).await,
            None => Ok(None),
        }
    }

    /// Converts the local database to MVCC journal mode when the remote
    /// speaks the MVCC logical-log protocol but the local database is still
    /// in WAL mode.
    ///
    /// This happens for deferred-bootstrap replicas ("converted to cloud
    /// sync later"): a fresh bootstrap inherits MVCC-ness from the base
    /// image's page-1 header, but a deferred replica opened its WAL database
    /// before ever contacting the server. Applying an MVCC page base into a
    /// WAL-mode process would leave the file header and the in-process
    /// journal mode disagreeing — this process would keep WAL semantics (no
    /// logical log, WAL checkpoint path) while the next open reads the MVCC
    /// header and starts an empty MvStore, an uncoordinated mode flip.
    /// Converting up front via `PRAGMA journal_mode = 'mvcc'` (WAL
    /// checkpoint, header rewrite, MvStore bootstrap over the existing
    /// btree) puts the replica on the same footing as a fresh MVCC bootstrap
    /// before the replace-base apply runs.
    async fn ensure_local_mvcc_journal_mode<Ctx>(&self, coro: &Coro<Ctx>) -> Result<()> {
        // The pragma rejects connections with CDC capture enabled, so use an
        // untracked connection (the tape connection has capture on).
        let main_conn = connect_untracked(&self.main_tape)?;
        if main_conn.mvcc_enabled() {
            return Ok(());
        }
        // Replace-base preserves local data by replaying the CDC log on top
        // of the new base. Changes without CDC provenance (a database file
        // that lived outside the sync engine) would be silently dropped —
        // reject loudly instead. This runs only before the first sync, when
        // nothing has been pruned from the CDC log yet, so "user tables exist
        // but the CDC log is empty" reliably means foreign data. (The
        // turso_cdc table itself is created eagerly by the capture pragma,
        // so its existence proves nothing.)
        let cdc_high_water = max_local_change_id(coro, &main_conn).await?.unwrap_or(0);
        if cdc_high_water == 0 {
            let user_tables = list_user_tables(coro, &main_conn).await?;
            if !user_tables.is_empty() {
                return Err(Error::DatabaseSyncEngineError(format!(
                    "local database contains tables without CDC history ({}); the sync engine cannot preserve their data across the initial sync with an MVCC-mode remote (create the local database through the sync engine, or start from an empty local file)",
                    user_tables.join(", "),
                )));
            }
        }
        tracing::info!(
            "ensure_local_mvcc_journal_mode(path={}): converting local database to MVCC journal mode for MVCC-protocol remote",
            self.main_db_path
        );
        // The conversion checkpoints the whole WAL, past the revert watermark. That is fine here:
        // the first pull from an MVCC remote replaces the base and replays local changes from the
        // CDC log, so it never reads pages at the watermark.
        self.main_tape.database().set_checkpoint_frame_cap(None);
        let mut stmt = main_conn.prepare("PRAGMA journal_mode = 'mvcc'")?;
        let converted = run_stmt_ignore_rows(coro, &mut stmt).await;
        if let Err(error) = converted {
            self.set_checkpoint_frame_cap(&self.meta());
            return Err(Error::DatabaseSyncEngineError(format!(
                "failed to convert local database to MVCC journal mode: {error}"
            )));
        }
        assert!(
            main_conn.mvcc_enabled(),
            "journal_mode=mvcc pragma succeeded but MvStore is not open"
        );
        Ok(())
    }

    /// Catches a freshly bootstrapped MVCC replica up to the retained
    /// logical log. The bootstrap page image is the last durable generation
    /// base (the server deliberately never checkpoints for a bootstrap), so
    /// without this pull `connect()` would hand out a database missing every
    /// commit since the last natural checkpoint. Long-polling is disabled:
    /// when the base is already current this must return immediately rather
    /// than hold `connect()` open waiting for future changes.
    ///
    /// No-op unless an MVCC bootstrap still has to catch up; a failed catch-up
    /// is retried by the next open.
    async fn catch_up_after_fresh_bootstrap<Ctx>(&self, coro: &Coro<Ctx>) -> Result<()> {
        if !self.meta().fresh_bootstrap_catch_up_pending {
            return Ok(());
        }
        let changes = self.wait_changes_from_remote_inner(coro, None).await?;
        if changes.file_slot.is_some() {
            self.apply_changes_from_remote(coro, changes).await?;
        }
        self.update_meta(coro, |m| {
            m.fresh_bootstrap_catch_up_pending = false;
        })
        .await
    }

    /// Pulls WAL frames into `staging`. The legacy pull endpoint has no
    /// server long poll: it answers an up-to-date replica at once. So for a
    /// legacy revision the client polls it every
    /// `LEGACY_LONG_POLL_INTERVAL` until frames come or `long_poll_timeout`
    /// ends.
    async fn wal_pull_to_staging_with_legacy_poll<Ctx>(
        &self,
        ctx: &SyncOperationCtx<'_, IO, Ctx>,
        staging: &mut ChangesFile,
        revision: &Option<DatabasePullRevision>,
        long_poll_timeout: Option<std::time::Duration>,
    ) -> Result<DatabasePullRevision> {
        let deadline = match (revision, long_poll_timeout) {
            (Some(DatabasePullRevision::Legacy { .. }), Some(timeout)) => {
                Some(self.io.current_time_monotonic() + timeout)
            }
            _ => None,
        };
        let mut revision = revision.clone();
        loop {
            let next_revision = wal_pull_to_staging(
                ctx,
                staging,
                &revision,
                self.opts.wal_pull_batch_size,
                long_poll_timeout,
            )
            .await?;
            let Some(deadline) = deadline else {
                return Ok(next_revision);
            };
            let now = self.io.current_time_monotonic();
            if staging.raw_file().size()? > 0 || now >= deadline {
                return Ok(next_revision);
            }
            let wake_at = (now + LEGACY_LONG_POLL_INTERVAL).min(deadline);
            sleep_until(ctx.coro, self.io.as_ref(), wake_at).await?;
            revision = Some(next_revision);
        }
    }

    pub async fn wait_changes_from_remote<Ctx>(&self, coro: &Coro<Ctx>) -> Result<DbChangesStatus> {
        self.wait_changes_from_remote_inner(coro, self.opts.long_poll_timeout)
            .await
    }

    async fn wait_changes_from_remote_inner<Ctx>(
        &self,
        coro: &Coro<Ctx>,
        long_poll_timeout: Option<std::time::Duration>,
    ) -> Result<DbChangesStatus> {
        tracing::info!("wait_changes(path={})", self.main_db_path);

        let mut file = acquire_slot(&self.changes_file)?;

        let now = self.io.current_time_wall_clock();
        let revision = self.meta().synced_revision.clone();
        let ctx = &SyncOperationCtx::new(
            coro,
            &self.sync_engine_io,
            self.meta().remote_url(),
            self.opts.encryption.as_ref(),
        );
        let stream_kind;
        let remote_pull_protocol = resolve_remote_pull_protocol(
            self.opts.logical_mvcc_pull,
            self.meta().remote_pull_protocol,
        );
        let next_revision = match (remote_pull_protocol, &revision) {
            (RemotePullProtocol::MvccLogical, Some(DatabasePullRevision::V1 { revision })) => {
                match pull_updates_to_staging(
                    ctx,
                    file.value_mut(),
                    revision,
                    long_poll_timeout,
                    true,
                )
                .await?
                {
                    (next_revision, result @ PullUpdatesV1Result::Logical { txns, ops }, _) => {
                        tracing::info!(
                            "wait_changes(path={}): logical pull returned {} transactions / {} ops",
                            self.main_db_path,
                            txns,
                            ops
                        );
                        stream_kind = stream_kind_for_pull_updates_v1_result(&result);
                        next_revision
                    }
                    (next_revision, result @ PullUpdatesV1Result::Pages { replace_base }, _) => {
                        tracing::info!(
                            "wait_changes(path={}): logical pull returned a page stream fallback; replace_base={replace_base}",
                            self.main_db_path,
                        );
                        stream_kind = stream_kind_for_pull_updates_v1_result(&result);
                        next_revision
                    }
                }
            }
            (RemotePullProtocol::MvccLogical, None) => {
                let (next_revision, result, _) =
                    pull_updates_to_staging(ctx, file.value_mut(), "", long_poll_timeout, false)
                        .await?;
                tracing::info!(
                    "wait_changes(path={}): initial logical MVCC sync returned page base",
                    self.main_db_path,
                );
                // Deferred replicas may still be in WAL mode locally; the
                // MVCC page base must be applied to an MVCC-mode database.
                self.ensure_local_mvcc_journal_mode(coro).await?;
                stream_kind = match result {
                    PullUpdatesV1Result::Pages { .. } => DbChangesStreamKind::ReplaceBasePages,
                    PullUpdatesV1Result::Logical { txns, ops } => {
                        tracing::info!(
                            "wait_changes(path={}): initial logical MVCC sync returned logical stream with {} transactions / {} ops",
                            self.main_db_path,
                            txns,
                            ops
                        );
                        DbChangesStreamKind::Logical
                    }
                };
                next_revision
            }
            // A Legacy revision only exists on replicas that synced with the
            // legacy wire protocol, which has no MVCC variant — detection
            // never selects MvccLogical for them, so this combination can
            // only be a caller forcing `logical_mvcc_pull: Some(true)` on a
            // legacy replica. The server cannot resume an MVCC logical
            // stream from a legacy revision; fail loudly rather than
            // silently ignoring the override.
            (RemotePullProtocol::MvccLogical, Some(DatabasePullRevision::Legacy { .. })) => {
                return Err(Error::DatabaseSyncEngineError(
                    "the logical_mvcc_pull override is not supported for replicas synced with the legacy protocol; remove the override to keep using legacy page sync".to_string(),
                ));
            }
            // First server contact of an auto-mode replica whose remote
            // protocol is not yet known (deferred bootstrap). The request is
            // identical on the wire to the page path's no-revision request;
            // the response header tells us which protocol the remote speaks.
            (RemotePullProtocol::Unknown, None) => {
                let (next_revision, result, detected) =
                    pull_updates_to_staging(ctx, file.value_mut(), "", long_poll_timeout, false)
                        .await?;
                if detected == RemotePullProtocol::MvccLogical {
                    ensure_logical_mvcc_pull_supported(self.opts.partial_sync_opts.is_some())?;
                    // Deferred replicas may still be in WAL mode locally; the
                    // MVCC page base must be applied to an MVCC-mode database.
                    self.ensure_local_mvcc_journal_mode(coro).await?;
                }
                tracing::info!(
                    "wait_changes(path={}): detected remote pull protocol {:?} on first contact",
                    self.main_db_path,
                    detected
                );
                self.update_meta(coro, |m| {
                    m.remote_pull_protocol = detected;
                })
                .await?;
                stream_kind = match (detected, &result) {
                    // Page-protocol remote: mirror the page path exactly,
                    // including its rejection of replace-base streams.
                    (
                        RemotePullProtocol::Pages | RemotePullProtocol::Unknown,
                        PullUpdatesV1Result::Pages { replace_base },
                    ) => {
                        if *replace_base {
                            return Err(Error::DatabaseSyncEngineError(
                                "wait_changes_from_remote does not support replace-base page streams yet".to_string(),
                            ));
                        }
                        DbChangesStreamKind::Pages
                    }
                    // MVCC remote: the page base applies as replace-base so
                    // local (deferred) changes are preserved and replayed.
                    (RemotePullProtocol::MvccLogical, PullUpdatesV1Result::Pages { .. }) => {
                        DbChangesStreamKind::ReplaceBasePages
                    }
                    (_, PullUpdatesV1Result::Logical { .. }) => {
                        return Err(Error::DatabaseSyncEngineError(
                            "server returned a logical stream for a page-stream first-contact request".to_string(),
                        ));
                    }
                };
                next_revision
            }
            (RemotePullProtocol::Pages | RemotePullProtocol::Unknown, _) => {
                let next_revision = self
                    .wal_pull_to_staging_with_legacy_poll(
                        ctx,
                        file.value_mut(),
                        &revision,
                        long_poll_timeout,
                    )
                    .await?;
                // Existing replicas keep their saved protocol even when the SDK's hint changes.
                stream_kind = match &next_revision {
                    DatabasePullRevision::Legacy { .. } => DbChangesStreamKind::LegacyPages,
                    DatabasePullRevision::V1 { .. } => DbChangesStreamKind::Pages,
                };
                next_revision
            }
        };

        let empty = if matches!(stream_kind, DbChangesStreamKind::LegacyPages) {
            file.value_mut().raw_file().size()? == 0
        } else {
            file.value_mut().validate_boundary(coro).await?
        };
        if empty {
            tracing::info!(
                "wait_changes(path={}): no changes detected",
                self.main_db_path
            );
            self.update_meta(coro, |m| {
                m.synced_revision = Some(next_revision.clone());
                m.last_pull_unix_time = Some(now.secs);
            })
            .await?;
            return Ok(DbChangesStatus {
                time: now,
                revision: next_revision,
                file_slot: None,
                stream_kind,
            });
        }

        tracing::info!(
            "wait_changes_from_remote(path={}): revision: {:?} -> {:?}",
            self.main_db_path,
            revision,
            next_revision
        );

        Ok(DbChangesStatus {
            time: now,
            revision: next_revision,
            file_slot: Some(file),
            stream_kind,
        })
    }

    /// True when applying `changes` must fail other connections' statements with Busy while it
    /// runs (the SDK's `SyncBusyGate`). Checkpoints always need the gate, whatever this
    /// returns.
    ///
    /// The answer follows the stream being applied, not only the local journal mode: a pull can
    /// return a logical or a replace-base stream for a WAL database.
    pub fn apply_needs_sync_busy_gate(&self, changes: &DbChangesStatus) -> bool {
        !changes.is_empty() && self.stream_needs_sync_busy_gate(changes.stream_kind)
    }

    /// The rule behind `apply_needs_sync_busy_gate` and `pull_busy_timeout`.
    ///
    /// Every pull on an MVCC database needs the gate. A logical apply reads the local changes
    /// before it begins its write transaction, so a change committed in between is missing
    /// after the pull. A replace-base apply commits the remote pages first and replays the
    /// local changes in a later commit, so a statement that runs between the two commits reads
    /// the database without the local changes. These two stream kinds have those problems on a
    /// WAL database too. Other pulls on a WAL database apply the remote pages and replay the
    /// local changes in one commit, so other connections run during them.
    fn stream_needs_sync_busy_gate(&self, stream_kind: DbChangesStreamKind) -> bool {
        // No wildcard arm: a new stream kind must state whether its apply code needs the gate.
        let stream_needs_gate = match stream_kind {
            DbChangesStreamKind::Logical | DbChangesStreamKind::ReplaceBasePages => true,
            DbChangesStreamKind::LegacyPages | DbChangesStreamKind::Pages => false,
        };
        self.main_tape.mvcc_enabled() || stream_needs_gate
    }

    /// Whether the SDK must fail the app's statements while `checkpoint` runs.
    ///
    /// An MVCC database needs it: there `Connection::checkpoint` ignores
    /// `upper_bound_inclusive` and the engine sets no checkpoint frame cap, so nothing keeps a
    /// change that the app commits during the checkpoint out of the DB file. On a WAL database,
    /// `checkpoint` waits for locks like other writers, and fails with Busy when another
    /// connection restarts the WAL under it.
    pub fn checkpoint_needs_sync_busy_gate(&self) -> bool {
        self.main_tape.mvcc_enabled()
    }

    /// Sync all new changes from remote DB and apply them locally
    /// This method will **not** send local changed to the remote
    /// This method will block writes for the period of pull
    pub async fn apply_changes_from_remote<Ctx>(
        &self,
        coro: &Coro<Ctx>,
        mut remote_changes: DbChangesStatus,
    ) -> Result<()> {
        let mut new_revision = remote_changes.revision.clone();
        if remote_changes.is_empty() {
            self.update_meta(coro, |m| {
                m.synced_revision = Some(new_revision.clone());
                m.last_pull_unix_time = Some(remote_changes.time.secs);
            })
            .await?;
            return Ok(());
        }
        let changes_file = remote_changes
            .file_slot
            .as_mut()
            .expect("non-empty remote changes must keep a file slot")
            .value_mut();
        if !matches!(remote_changes.stream_kind, DbChangesStreamKind::LegacyPages) {
            changes_file.validate_boundary(coro).await?;
        }
        if matches!(remote_changes.stream_kind, DbChangesStreamKind::Logical) {
            let logical_table_names_by_stable_id = self
                .apply_logical_mvcc_changes_internal(coro, changes_file)
                .await?;
            self.update_meta(coro, |m| {
                m.revert_since_wal_salt = None;
                m.revert_since_wal_watermark = 0;
                m.synced_revision = Some(new_revision.clone());
                m.last_pushed_pull_gen_hint = 0;
                m.last_pushed_change_id_hint = 0;
                m.last_pushed_replay_floor_change_id_hint = 0;
                m.last_pull_unix_time = Some(remote_changes.time.secs);
                m.logical_table_names_by_stable_id = logical_table_names_by_stable_id;
            })
            .await?;
            return Ok(());
        }
        let pull_result = self
            .apply_changes_internal(
                coro,
                changes_file,
                remote_changes.stream_kind,
                &remote_changes.revision,
            )
            .await;
        let Ok((revert_since_wal_watermark, logical_table_names_by_stable_id, followup_revision)) =
            pull_result
        else {
            return Err(pull_result.err().unwrap());
        };
        if let Some(revision) = followup_revision {
            new_revision = revision;
        }

        let revert_wal_file = self.io.open_file(
            &self.revert_db_wal_path,
            turso_core::OpenFlags::Create,
            false,
        )?;
        reset_wal_file(coro, revert_wal_file, 0).await?;

        self.update_meta(coro, |m| {
            m.revert_since_wal_watermark = revert_since_wal_watermark;
            m.synced_revision = Some(new_revision);
            m.last_pushed_pull_gen_hint = 0;
            m.last_pushed_change_id_hint = 0;
            m.last_pushed_replay_floor_change_id_hint = 0;
            m.last_pull_unix_time = Some(remote_changes.time.secs);
            m.logical_table_names_by_stable_id = logical_table_names_by_stable_id;
        })
        .await?;
        Ok(())
    }

    async fn apply_logical_mvcc_changes_internal<Ctx>(
        &self,
        coro: &Coro<Ctx>,
        changes_file: &mut ChangesFile,
    ) -> Result<BTreeMap<u64, String>> {
        tracing::info!("apply_logical_mvcc_changes(path={})", self.main_db_path);

        let conn = self.connect_for_pull(DbChangesStreamKind::Logical)?;
        let had_cdc_table = has_table(coro, &conn, "turso_cdc").await?;
        let (local_pull_gen, local_last_change_id) =
            read_last_change_id(coro, &conn, &self.client_unique_id).await?;
        let resolve_replay_floor = || {
            let meta = self.meta();
            resolve_local_replay_floor_change_id(
                true,
                local_pull_gen,
                local_pull_gen,
                local_last_change_id,
                meta.last_pushed_pull_gen_hint,
                meta.last_pushed_change_id_hint,
            )
        };
        let mut precollected_local_changes = Vec::new();
        if had_cdc_table {
            let iterate_opts = DatabaseChangesIteratorOpts {
                // The CDC table also has the changes that the remote already has, back to
                // the bootstrap. A push during this pull can only raise the replay floor.
                first_change_id: resolve_replay_floor().map(|change_id| change_id + 1),
                mode: DatabaseChangesIteratorMode::Apply,
                ignore_schema_changes: false,
                ..Default::default()
            };
            let mut iterator = self.main_tape.iterate_changes(iterate_opts)?;
            while let Some(operation) = iterator.next(coro).await? {
                match operation {
                    DatabaseTapeOperation::RowChange(change) => {
                        precollected_local_changes.push(change)
                    }
                    DatabaseTapeOperation::Commit => continue,
                    DatabaseTapeOperation::StmtReplay(_)
                    | DatabaseTapeOperation::SchemaReplay(_) => {
                        panic!("changes iterator must not use replay-only operations")
                    }
                }
            }
        }

        begin_immediate(coro, &conn).await?;
        let mut logical_table_names_by_stable_id =
            self.meta().logical_table_names_by_stable_id.clone();
        let mut replay = DatabaseReplaySession::new(
            conn.clone(),
            DatabaseReplaySessionOpts {
                use_implicit_rowid: true,
            },
        );
        let apply_result = async {
            let remote_apply_stats =
                apply_logical_transactions_staging_without_commit(
                    coro,
                    &mut replay,
                    changes_file,
                    &self.client_unique_id,
                    &mut logical_table_names_by_stable_id,
                )
                .await?;
	            tracing::info!(
	                "apply_logical_mvcc_changes(path={}): applied remote logical transactions; row_changes={}",
	                self.main_db_path,
	                remote_apply_stats.row_changes
	            );

            // Raise the replay floor to the pushed change-id hint so already-pushed
            // local changes are excluded from replay. A subsequent remote update to
            // a row this replica pushed (e.g. sync-fuzzer phase 3 push then phase 4
            // remote update of the same rows) then wins, instead of being clobbered
            // by re-replaying the stale pushed value.
            let last_change_id = resolve_replay_floor();
            let replay_floor = last_change_id.unwrap_or(0);
            let local_changes = precollected_local_changes
                .into_iter()
                .filter(|change| change.change_id > replay_floor)
                .collect::<Vec<_>>();
            let mut skipped_internal_local_changes = 0usize;
            let local_changes = local_changes
                .into_iter()
                .filter_map(|change| match should_replay_local_change(&change) {
                    Ok(true) => Some(Ok(change)),
                    Ok(false) => {
                        skipped_internal_local_changes += 1;
                        None
                    }
                    Err(error) => Some(Err(error)),
                })
                .collect::<Result<Vec<_>>>()?;
            let replayed_local_changes = !local_changes.is_empty();
            tracing::info!(
                "apply_logical_mvcc_changes(path={}): logical local replay floor={replay_floor}; local_changes={} skipped_internal_local_changes={}",
                self.main_db_path,
                local_changes.len(),
                skipped_internal_local_changes,
            );

            if replayed_local_changes {
                let mut local_replay = DatabaseReplaySession::new(
                    conn.clone(),
                    DatabaseReplaySessionOpts {
                        use_implicit_rowid: false,
                    },
                );

                let mut transformed = if self.opts.use_transform {
                    let ctx = &SyncOperationCtx::new(
                        coro,
                        &self.sync_engine_io,
                        self.meta().remote_url(),
                        self.opts.encryption.as_ref(),
                    );
                    Some(apply_transformation(ctx, &local_changes, &local_replay.generator).await?)
                } else {
                    None
                };

                assert!(!local_replay.conn().get_auto_commit());
                for (i, change) in local_changes.into_iter().enumerate() {
                    let operation = if let Some(transformed) = &mut transformed {
                        match std::mem::replace(
                            &mut transformed[i],
                            DatabaseRowTransformResult::Skip,
                        ) {
                            DatabaseRowTransformResult::Keep => {
                                DatabaseTapeOperation::RowChange(change)
                            }
                            DatabaseRowTransformResult::Skip => continue,
                            DatabaseRowTransformResult::Rewrite(replay) => {
                                DatabaseTapeOperation::StmtReplay(replay)
                            }
                        }
                    } else {
                        DatabaseTapeOperation::RowChange(change)
                    };
                    local_replay.replay(coro, operation).await?;
                }
                assert!(!local_replay.conn().get_auto_commit());
            }

            tracing::info!(
                "apply_logical_mvcc_changes(path={}): logical local replay complete; reading CDC high-water",
                self.main_db_path
            );
            let post_apply_change_id = max_local_change_id(coro, &conn).await?.unwrap_or(0);
            let synced_change_id = synced_change_id_after_remote_apply(
                replayed_local_changes,
                last_change_id,
                post_apply_change_id,
            );
            tracing::info!(
                "apply_logical_mvcc_changes(path={}): updating sync high-water to {synced_change_id}",
                self.main_db_path
            );
            update_last_change_id(
                coro,
                &conn,
                &self.client_unique_id,
                local_pull_gen,
                synced_change_id,
            )
            .await?;
            replay.replay(coro, DatabaseTapeOperation::Commit).await?;
            Result::Ok(logical_table_names_by_stable_id)
        }
        .await;

        if let Err(error) = &apply_result {
            tracing::error!(
                "apply_logical_mvcc_changes(path={}): rolling back failed logical apply: {error}",
                self.main_db_path
            );
            if !conn.get_auto_commit() {
                if let Err(rollback_error) = conn.execute("ROLLBACK") {
                    tracing::error!(
                        "apply_logical_mvcc_changes(path={}): rollback failed after logical apply error: {rollback_error}",
                        self.main_db_path
                    );
                }
            }
        }
        apply_result
    }

    /// Opens a connection for a pull's apply code, with the pull's busy timeout.
    fn connect_for_pull(
        &self,
        stream_kind: DbChangesStreamKind,
    ) -> Result<Arc<turso_core::Connection>> {
        let conn = connect_untracked(&self.main_tape)?;
        conn.set_busy_timeout(self.pull_busy_timeout(stream_kind));
        Ok(conn)
    }

    /// How long a pull waits for other connections' transactions before it fails with Busy.
    ///
    /// A pull that needs the SDK's sync busy gate does not wait. The gate fails the app's
    /// statements while the pull runs, so the app cannot commit to end the wait. An app
    /// without the gate could commit during the wait, and the apply code of those pulls is
    /// not safe against that (see `apply_needs_sync_busy_gate`).
    fn pull_busy_timeout(&self, stream_kind: DbChangesStreamKind) -> std::time::Duration {
        if self.stream_needs_sync_busy_gate(stream_kind) {
            std::time::Duration::ZERO
        } else {
            self.opts.busy_timeout
        }
    }

    #[allow(dead_code)]
    async fn reject_replace_base_pages_apply_until_wired<Ctx>(
        &self,
        coro: &Coro<Ctx>,
    ) -> Result<()> {
        let conn = connect_untracked(&self.main_tape)?;
        if has_table(coro, &conn, "turso_cdc").await? {
            let (_, local_last_change_id) =
                read_last_change_id(coro, &conn, &self.client_unique_id).await?;
            let pending_local_changes =
                count_local_changes(coro, &conn, &self.opts, local_last_change_id.unwrap_or(0))
                    .await?;
            if pending_local_changes != 0 {
                return Err(Error::DatabaseSyncEngineError(format!(
                    "replace-base page apply with pending local CDC changes is not wired yet: {pending_local_changes} local changes need replay"
                )));
            }
        }
        Err(Error::DatabaseSyncEngineError(
            "replace-base page apply is not wired yet".to_string(),
        ))
    }

    async fn apply_changes_internal<Ctx>(
        &self,
        coro: &Coro<Ctx>,
        changes_file: &mut ChangesFile,
        stream_kind: DbChangesStreamKind,
        remote_revision: &DatabasePullRevision,
    ) -> Result<(u64, BTreeMap<u64, String>, Option<DatabasePullRevision>)> {
        tracing::info!("apply_changes(path={})", self.main_db_path);

        // Unlike `checkpoint`, a pull does not need every synced frame in the DB
        // file: it copies revert WAL frames as raw pages and reads the pages of
        // local changes as of the watermark.
        let passive = self.checkpoint_passive(coro).await?;

        let revert_conn = self.open_revert_db_conn(coro).await?;
        let main_conn = connect_untracked(&self.main_tape)?;
        let replace_base_pages = matches!(stream_kind, DbChangesStreamKind::ReplaceBasePages);

        let mut revert_session = WalSession::new(revert_conn.clone());
        revert_session
            .begin(coro, self.pull_busy_timeout(stream_kind))
            .await?;

        // start of the pull updates apply process
        // during this process we need to be very careful with the state of the WAL as at some points it can be not safe to read data from it
        // the reasons why this can be not safe:
        // 1. we are in the middle of rollback or apply from remote WAL - so DB now is in some weird state and no operations can be made safely
        // 2. after rollback or apply from remote WAL it's unsafe to prepare statements because schema cookie can go "back in time" and we first need to adjust it before executing any statement over DB
        let mut main_session = WalSession::new(main_conn.clone());
        main_session
            .begin(coro, self.pull_busy_timeout(stream_kind))
            .await?;
        let watermark = self
            .synced_wal(coro, passive, &main_session)
            .await?
            .watermark;

        // we need to make sure that updates from the session will not be commited accidentally in the middle of the pull process
        // in order to achieve that we mark current session as "nested program" which eliminates possibility that data will be actually commited without our explicit command
        //
        // the reason to not use auto-commit is because it has its own rules which resets the flag in case of statement reset - which we do under the hood sometimes
        // that's why nested executed was chosen instead of auto-commit=false mode
        main_conn.start_nested();

        let had_cdc_table = has_table(coro, &main_conn, "turso_cdc").await?;
        let pre_apply_local_change_id = if had_cdc_table {
            max_local_change_id(coro, &main_conn).await?
        } else {
            None
        };
        tracing::info!(
            "apply_changes(path={}): pre-apply local CDC high-water mark: {:?}",
            self.main_db_path,
            pre_apply_local_change_id
        );

        // read current pull generation from local table for the given client
        let (local_pull_gen, local_last_change_id) =
            read_last_change_id(coro, &main_conn, &self.client_unique_id).await?;
        let no_checkpoint_replace_base =
            replace_base_pages && self.meta().logical_mvcc_pull_active();
        tracing::info!(
            "apply_changes(path={}): local sync high-water before remote apply: client_id={} pull_gen={} change_id={:?} replace_base={}",
            self.main_db_path,
            self.client_unique_id,
            local_pull_gen,
            local_last_change_id,
            replace_base_pages,
        );
        let (last_pushed_pull_gen_hint, last_pushed_change_id_hint) = {
            let meta = self.meta();
            (
                meta.last_pushed_pull_gen_hint,
                meta.last_pushed_change_id_hint,
            )
        };

        // read schema version after initiating WAL session (in order to read it with consistent max_frame_no)
        // note, that as we initiated WAL session earlier - no changes can be made in between and we will have consistent race-free view of schema version
        let main_conn_schema_version = main_conn.read_schema_version()?;

        let precollect_local_changes_before_remote_apply = replace_base_pages
            || matches!(stream_kind, DbChangesStreamKind::Logical)
            || should_replay_raw_pages_on_sql_conn(
                self.opts.protocol_version_hint,
                self.meta().logical_mvcc_pull_active(),
                false,
                stream_kind,
                main_conn.mv_store().as_ref().is_some(),
            );
        let replace_base_precollection_floor = if replace_base_pages {
            if no_checkpoint_replace_base {
                None
            } else {
                resolve_local_replay_floor_change_id(
                    true,
                    local_pull_gen,
                    local_pull_gen,
                    local_last_change_id,
                    last_pushed_pull_gen_hint,
                    last_pushed_change_id_hint,
                )
            }
        } else {
            None
        };
        let mut precollected_local_changes = Vec::with_capacity(64);
        if precollect_local_changes_before_remote_apply {
            let iterate_opts = DatabaseChangesIteratorOpts {
                first_change_id: if replace_base_pages {
                    replace_base_precollection_floor.map(|change_id| change_id + 1)
                } else {
                    None
                },
                mode: DatabaseChangesIteratorMode::Apply,
                ignore_schema_changes: false,
                ..Default::default()
            };
            let mut iterator = self.main_tape.iterate_changes(iterate_opts)?;
            while let Some(operation) = iterator.next(coro).await? {
                match operation {
                    DatabaseTapeOperation::RowChange(change) => {
                        precollected_local_changes.push(change)
                    }
                    DatabaseTapeOperation::Commit => continue,
                    DatabaseTapeOperation::StmtReplay(_)
                    | DatabaseTapeOperation::SchemaReplay(_) => {
                        panic!("changes iterator must not use replay-only operations")
                    }
                }
            }
            tracing::info!(
                "apply_changes(path={}): precollected {} local changes for replay",
                self.main_db_path,
                precollected_local_changes.len(),
            );
        } else {
            tracing::info!(
                "apply_changes(path={}): using post-apply local change collection",
                self.main_db_path,
            );
        }
        let previous_synced_revision = self.meta().synced_revision.clone();
        let mut logical_table_names_by_stable_id =
            self.meta().logical_table_names_by_stable_id.clone();
        let mut replace_base_guard = if replace_base_pages {
            Some(
                ReplaceBaseApplyGuard::create(
                    coro,
                    self.io.clone(),
                    self.sync_engine_io.clone(),
                    &self.main_db_path,
                    previous_synced_revision,
                )
                .await?,
            )
        } else {
            None
        };

        let apply_result: Result<(
            u64,
            BTreeMap<u64, String>,
            Option<DatabasePullRevision>,
        )> = async {
            let mut main_session = Some(DatabaseWalSession::new(coro, main_session).await?);

            // Phase 1 (start): rollback local changes from the WAL

            // Phase 1.a: rollback local changes not checkpointed to the revert-db
            tracing::info!(
                "apply_changes(path={}): rolling back frames after {} watermark, max_frame={}",
                self.main_db_path,
                watermark,
                main_conn.wal_state()?.max_frame
            );
            let local_rollback = main_session
                .as_mut()
                .expect("main WAL session must be active")
                .rollback_changes_after(coro, watermark)
                .await?;
            let mut frame = [0u8; WAL_FRAME_SIZE];

            let remote_rollback = revert_conn.wal_state()?.max_frame;
            tracing::info!(
                "apply_changes(path={}): rolling back {} frames from revert DB",
                self.main_db_path,
                remote_rollback
            );
            // Phase 1.b: rollback local changes by using frames from revert-db
            // it's important to append pages from revert-db after local revert - because pages from revert-db must overwrite rollback from main DB
            for frame_no in 1..=remote_rollback {
                let info = revert_session.read_at(frame_no, &mut frame)?;
                main_session
                    .as_mut()
                    .expect("main WAL session must be active")
                    .append_page(info.page_no, &frame[WAL_FRAME_HEADER..])?;
            }
            revert_session.end(false)?;

            // Phase 2: after revert DB has no local changes in its latest state - so its safe to apply changes from remote
            let mut logical_replay_conn = None;
            let applied_raw_db_size: u32;
            let mut revert_since_wal_watermark = None;
            let mut followup_revision = None;
            match stream_kind {
                stream_kind if stream_kind_applies_remote_pages(stream_kind) => {
                    if matches!(stream_kind, DbChangesStreamKind::ReplaceBasePages) {
                        tracing::warn!(
                            "apply_changes(path={}): applying replace-base page snapshot from remote",
                            self.main_db_path,
                        );
                    }
                    let session = main_session.as_mut().expect("main WAL session must be active");
                    let db_size = if matches!(stream_kind, DbChangesStreamKind::LegacyPages) {
                        wal_apply_from_file(coro, changes_file.raw_file(), session).await?
                    } else {
                        wal_apply_from_staging(coro, changes_file, session).await?
                    };
                    tracing::info!(
                        "apply_changes(path={}): applied changes from remote: db_size={}",
                        self.main_db_path,
                        db_size,
                    );
                    applied_raw_db_size = db_size;
                    if replace_base_pages {
                        let mut finished_main_session = main_session
                            .take()
                            .expect("main WAL session must be active");
                        finished_main_session.commit(applied_raw_db_size)?;
                        main_conn.end_nested();
                        finished_main_session.wal_session.end(true).map_err(|error| {
                            Error::DatabaseSyncEngineError(format!(
                                "failed to finalize replace-base raw WAL session: {error}",
                            ))
                        })?;
                        drop(finished_main_session);
                        if let Some(mv_store) = main_conn.mv_store().as_ref() {
                            let pager = main_conn.get_pager();
                            let reset = mv_store.reset_logical_log_after_external_restore().map_err(
                                |error| {
                                    Error::DatabaseSyncEngineError(format!(
                                        "failed to reset MVCC logical log after replace-base snapshot: {error}",
                                    ))
                                },
                            )?;
                            drive_core_completion(coro, &pager.io, reset).await.map_err(
                                |error| {
                                    Error::DatabaseSyncEngineError(format!(
                                        "failed to complete MVCC logical log reset after replace-base snapshot: {error}",
                                    ))
                                },
                            )?;
                            if let Some(sync) = mv_store
                                .sync_logical_log(&main_conn)
                                .map_err(|error| {
                                    Error::DatabaseSyncEngineError(format!(
                                        "failed to sync MVCC logical log after replace-base snapshot: {error}",
                                    ))
                                })?
                            {
                                drive_core_completion(coro, &pager.io, sync).await.map_err(
                                    |error| {
                                        Error::DatabaseSyncEngineError(format!(
                                            "failed to complete MVCC logical log sync after replace-base snapshot: {error}",
                                        ))
                                    },
                                )?;
                            }
                        }
                        reload_connection_after_external_restore(
                            &main_conn,
                            "replace-base snapshot",
                        )?;

                        let mut conn = match self.connect_for_pull(stream_kind) {
                            Ok(conn) => conn,
                            Err(Error::TursoError(LimboError::SchemaUpdated)) => {
                                force_reparse_schema_with_retry(&main_conn).map_err(|error| {
                                    Error::DatabaseSyncEngineError(format!(
                                        "failed to refresh schema after replace-base reconnect schema update: {error}",
                                    ))
                                })?;
                                self.connect_for_pull(stream_kind).map_err(|error| {
                                    Error::DatabaseSyncEngineError(format!(
                                        "failed to reconnect after replace-base schema refresh: {error}",
                                    ))
                                })?
                            }
                            Err(error) => return Err(error),
                        };
                        force_reparse_schema_with_retry(&conn).map_err(|error| {
                            Error::DatabaseSyncEngineError(format!(
                                "failed to refresh replay connection schema after replace-base snapshot: {error}",
                            ))
                        })?;
                        crate::database_sync_operations::ensure_sync_last_change_id_table(&conn)
                        .map_err(|error| {
                            Error::DatabaseSyncEngineError(format!(
                                "failed to initialize sync high-water mark table after replace-base snapshot: {error}"
                            ))
                        })?;
                        publish_schema_after_external_restore(
                            &conn,
                            "replace-base sync table initialization",
                        )?;
                        conn = match self.connect_for_pull(stream_kind) {
                            Ok(conn) => conn,
                            Err(Error::TursoError(LimboError::SchemaUpdated)) => {
                                force_reparse_schema_with_retry(&main_conn).map_err(|error| {
                                    Error::DatabaseSyncEngineError(format!(
                                        "failed to refresh schema after replace-base sync table initialization: {error}",
                                    ))
                                })?;
                                self.connect_for_pull(stream_kind).map_err(|error| {
                                    Error::DatabaseSyncEngineError(format!(
                                        "failed to reconnect after replace-base sync table initialization: {error}",
                                    ))
                                })?
                            }
                            Err(error) => return Err(error),
                        };
                        force_reparse_schema_with_retry(&conn).map_err(|error| {
                            Error::DatabaseSyncEngineError(format!(
                                "failed to refresh replay connection schema after replace-base sync table initialization: {error}",
                            ))
                        })?;
                        publish_schema_after_external_restore(
                            &conn,
                            "replace-base sync table reconnect",
                        )?;
                        execute_with_schema_retry(coro, &conn, "BEGIN IMMEDIATE")
                            .await
                            .map_err(|error| {
                                Error::DatabaseSyncEngineError(format!(
                                    "failed to begin replace-base replay transaction: {error}",
                                ))
                            })?;
                        logical_replay_conn = Some(conn);

                        if self.meta().logical_mvcc_pull_active() {
                            let DatabasePullRevision::V1 { revision } = remote_revision else {
                                return Err(Error::DatabaseSyncEngineError(format!(
                                    "replace-base follow-up logical pull requires a V1 revision, got {remote_revision:?}"
                                )));
                            };
                            tracing::info!(
                                "apply_changes(path={}): replace-base snapshot installed; issuing one follow-up logical pull from revision {} before local replay",
                                self.main_db_path,
                                revision,
                            );
                            let ctx = &SyncOperationCtx::new(
                                coro,
                                &self.sync_engine_io,
                                self.meta().remote_url(),
                                self.opts.encryption.as_ref(),
                            );
                            match pull_updates_to_staging(ctx, changes_file, revision, None, true).await? {
                                (next_revision, PullUpdatesV1Result::Logical { txns, ops }, _) => {
                                    tracing::info!(
                                        "apply_changes(path={}): replace-base follow-up logical pull returned {} transactions / {} ops",
                                        self.main_db_path,
                                        txns,
                                        ops,
                                    );
                                    followup_revision = Some(next_revision);
                                    let empty = changes_file.validate_boundary(coro).await?;
                                    if txns != 0 || ops != 0 || !empty {
                                        let replay_conn = logical_replay_conn
                                            .as_ref()
                                            .expect("replace-base replay connection should exist");
                                        let mut replay = DatabaseReplaySession::new(
                                            replay_conn.clone(),
                                            DatabaseReplaySessionOpts {
                                                use_implicit_rowid: true,
                                            },
                                        );
                                        apply_logical_transactions_staging_without_commit(
                                            coro,
                                            &mut replay,
                                            changes_file,
                                            &self.client_unique_id,
                                            &mut logical_table_names_by_stable_id,
                                        )
                                        .await
                                        .map_err(|error| {
                                            Error::DatabaseSyncEngineError(format!(
                                                "failed to apply replace-base follow-up logical transactions: {error}",
                                            ))
                                        })?;
                                    }
                                }
                                (
                                    advertised_revision,
                                    PullUpdatesV1Result::Pages { replace_base },
                                    _,
                                ) => {
                                    // A second page snapshot means the remote still cannot serve a
                                    // direct logical range from this revision: its logical log for
                                    // that generation has no replayable prefix. Either the
                                    // generation predates portable logical changes, or its first
                                    // commits carry only internal recovery ops (`turso_sync_*`
                                    // bookkeeping from a push whose user statements matched no
                                    // row) and were written by a remote that predates marking such
                                    // commits explicitly.
                                    //
                                    // Installing this snapshot here is not possible: the WAL
                                    // sessions for the one we just applied are still open, and the
                                    // apply path is a single linear pass. Retrying in place would
                                    // also be pointless - the remote's answer only changes when its
                                    // log state does. So fail cleanly and let the caller's next
                                    // pull() re-enter apply from scratch: that retry succeeds once
                                    // the remote rolls over to a new generation, without recreating
                                    // the database.
                                    return Err(Error::DatabaseSyncEngineError(format!(
                                        "remote cannot serve a logical MVCC range for {main_db_path} from revision {revision}: \
                                         the replace-base follow-up pull returned another page snapshot \
                                         (replace_base={replace_base}, advertised revision {advertised_revision:?}). \
                                         The remote's logical log for that generation has no prefix this client can replay. \
                                         This is safe to retry: pull again after the remote checkpoints to a new generation, \
                                         or upgrade the remote to a build that marks internal-only commits explicitly.",
                                        main_db_path = self.main_db_path,
                                    )));
                                }
                            }
                        }
                    }
                }
                DbChangesStreamKind::Logical => {
                    unreachable!("logical streams are handled by apply_logical_mvcc_changes_internal")
                }
                DbChangesStreamKind::LegacyPages
                | DbChangesStreamKind::Pages
                | DbChangesStreamKind::ReplaceBasePages => {
                    unreachable!("page stream kinds are handled by stream_kind_applies_remote_pages")
                }
            }

            let raw_page_replay_on_sql_conn = should_replay_raw_pages_on_sql_conn(
                self.opts.protocol_version_hint,
                self.meta().logical_mvcc_pull_active(),
                logical_replay_conn.is_some(),
                stream_kind,
                main_conn.mv_store().as_ref().is_some(),
            );
            if raw_page_replay_on_sql_conn {
                let mut finished_main_session = main_session
                    .take()
                    .expect("main WAL session must be active");
                finished_main_session.commit(applied_raw_db_size)?;
                main_conn.end_nested();
                finished_main_session.wal_session.end(true).map_err(|error| {
                    Error::DatabaseSyncEngineError(format!(
                        "failed to finalize raw page WAL session before local replay: {error}",
                    ))
                })?;
                drop(finished_main_session);
                // Refresh main_conn's own schema from the replayed pages, but do NOT publish
                // it to the shared cache. Publishing the intermediate schema here would expose
                // a turso_cdc-less view (the raw pages replace the local-only CDC table) to
                // concurrent CDC-enabled statements on other connections, which would then fail
                // to compile with "no such table: turso_cdc". The shared cache is published
                // once, at the end of apply, after the replay connection recreates turso_cdc.
                refresh_schema_after_raw_wal_replay_local(&main_conn, "raw WAL replay")?;

                let conn = self.connect_for_pull(stream_kind).map_err(|error| {
                    Error::DatabaseSyncEngineError(format!(
                        "failed to open post-raw-apply replay connection: {error}",
                    ))
                })?;
                // The replay connection is seeded from the (deliberately not-yet-updated)
                // shared schema, so reparse it locally from the freshly replayed pages before
                // it replays local changes.
                refresh_schema_after_raw_wal_replay_local(&conn, "raw WAL replay replay-conn")?;
                execute_with_schema_retry(coro, &conn, "BEGIN IMMEDIATE")
                    .await
                    .map_err(|error| {
                        Error::DatabaseSyncEngineError(format!(
                            "failed to begin post-raw-apply replay transaction: {error}",
                        ))
                    })?;
                logical_replay_conn = Some(conn);
            }
            let phase_conn = logical_replay_conn.as_ref().unwrap_or(&main_conn);
            if logical_replay_conn.is_none() {
                main_session
                    .as_mut()
                    .expect("main WAL session must be active")
                    .commit(0)?;
                revert_since_wal_watermark = Some(
                    main_session
                        .as_ref()
                        .expect("main WAL session must be active")
                        .frames_count()?,
                );
                if stream_kind_applies_remote_pages(stream_kind) && !replace_base_pages {
                    let current_schema_version = main_conn.read_schema_version()?;
                    let final_schema_version =
                        current_schema_version.max(main_conn_schema_version) + 1;
                    main_conn.write_schema_version(final_schema_version)?;
                    tracing::info!(
                        "apply_changes(path={}): updated schema version to {}",
                        self.main_db_path,
                        final_schema_version
                    );
                }
            }
            let use_pushed_change_hint =
                use_pushed_change_hint_for_local_replay(stream_kind, raw_page_replay_on_sql_conn);

            // Phase 4: as now DB has all data from remote - let's read pull generation and last change id for current client
            let (remote_pull_gen, remote_last_change_id) =
                read_last_change_id(coro, phase_conn, &self.client_unique_id)
                    .await
                    .map_err(|error| {
                        Error::DatabaseSyncEngineError(format!(
                            "failed to read last_change_id after remote apply: {error}",
                        ))
                    })?;

            if remote_pull_gen > local_pull_gen {
                return Err(Error::DatabaseSyncEngineError(format!(
                    "protocol error: remote_pull_gen > local_pull_gen: {remote_pull_gen} > {local_pull_gen}"
                )));
            }
            let last_change_id = resolve_local_replay_floor_change_id(
                use_pushed_change_hint,
                local_pull_gen,
                remote_pull_gen,
                remote_last_change_id,
                last_pushed_pull_gen_hint,
                last_pushed_change_id_hint,
            );
            tracing::info!(
                "apply_changes(path={}): local replay floor: use_pushed_change_hint={} local_pull_gen={} remote_pull_gen={} remote_last_change_id={:?} last_pushed_pull_gen_hint={} last_pushed_change_id_hint={} resolved_last_change_id={:?}",
                self.main_db_path,
                use_pushed_change_hint,
                local_pull_gen,
                remote_pull_gen,
                remote_last_change_id,
                last_pushed_pull_gen_hint,
                last_pushed_change_id_hint,
                last_change_id,
            );

            // Phase 5: collect/filter local changes for replay.
            let replay_floor = last_change_id.unwrap_or(0);
            let local_changes = if precollect_local_changes_before_remote_apply {
                precollected_local_changes
                    .into_iter()
                    .filter(|change| change.change_id > replay_floor)
                    .collect::<Vec<_>>()
            } else {
                let iterate_opts = DatabaseChangesIteratorOpts {
                    first_change_id: Some(replay_floor + 1),
                    mode: DatabaseChangesIteratorMode::Apply,
                    ignore_schema_changes: false,
                    ..Default::default()
                };
                let mut local_changes = Vec::new();
                let mut iterator = self.main_tape.iterate_changes(iterate_opts)?;
                while let Some(operation) = iterator.next(coro).await? {
                    match operation {
                        DatabaseTapeOperation::RowChange(change) => local_changes.push(change),
                        DatabaseTapeOperation::Commit => continue,
                        DatabaseTapeOperation::StmtReplay(_)
                        | DatabaseTapeOperation::SchemaReplay(_) => {
                            panic!("changes iterator must not use replay-only operations")
                        }
                    }
                }
                local_changes
            };
            let mut skipped_internal_local_changes = 0usize;
            let local_changes = local_changes
                .into_iter()
                .filter_map(|change| match should_replay_local_change(&change) {
                    Ok(true) => Some(Ok(change)),
                    Ok(false) => {
                        skipped_internal_local_changes += 1;
                        None
                    }
                    Err(error) => Some(Err(error)),
                })
                .collect::<Result<Vec<_>>>()?;
            let replayed_local_changes = !local_changes.is_empty();
            let recaptured_local_changes = replayed_local_changes;
            let mut preserve_local_replay_floor = None;
            tracing::info!(
                "apply_changes(path={}): collected {} changes, skipped_internal_local_changes={}",
                self.main_db_path,
                local_changes.len(),
                skipped_internal_local_changes,
            );
            let post_remote_apply_change_id = if replace_base_pages || raw_page_replay_on_sql_conn {
                max_local_change_id(coro, phase_conn).await?.unwrap_or(0)
            } else {
                0
            };

            // Phase 6: replay local changes.
            if !local_changes.is_empty()
                || local_rollback != 0
                || remote_rollback != 0
                || had_cdc_table
            {
                if logical_replay_conn.is_none() {
                    phase_conn.reset_main_mvcc_tx_for_wal_session();
                }
                if replace_base_pages || raw_page_replay_on_sql_conn {
                    tracing::info!(
                        "apply_changes(path={}): skipping pre-replay sync high-water reset; final high-water will be persisted after replay commit",
                        self.main_db_path
                    );
                } else {
                    update_last_change_id(
                        coro,
                        phase_conn,
                        &self.client_unique_id,
                        local_pull_gen + 1,
                        0,
                    )
                    .await
                    .map_err(|error| {
                        Error::DatabaseSyncEngineError(format!(
                            "failed to reset sync high-water mark before local replay: {error}",
                        ))
                    })
                    .inspect_err(|e| tracing::error!("update_last_change_id failed: {e}"))?;
                }

                let mut cdc_enabled_for_local_replay = false;
                if replayed_local_changes && had_cdc_table {
                    tracing::info!(
                        "apply_changes(path={}): reinitialize CDC pragma before local replay",
                        self.main_db_path,
                    );
                    phase_conn
                        .pragma_update(CDC_PRAGMA_NAME, "'full'")
                        .map_err(|error| {
                            Error::DatabaseSyncEngineError(format!(
                                "failed to reinitialize CDC pragma before local replay: {error}",
                            ))
                        })?;
                    cdc_enabled_for_local_replay = true;
                }

                // `phase_conn` is reused after this replay (CDC pragma updates, the
                // commit below, and more), unlike the other `DatabaseReplaySession`
                // call sites that each get their own connection and are done with it
                // once the session ends. `replay_without_triggers` restores triggers
                // on every exit path, success or error.
                replay_without_triggers(phase_conn, || async {
                    let mut replay = DatabaseReplaySession::new(
                        phase_conn.clone(),
                        DatabaseReplaySessionOpts {
                            use_implicit_rowid: raw_page_replay_on_sql_conn,
                        },
                    );

                    let should_transform_local_change = |change: &DatabaseTapeRowChange| {
                        is_logically_replayable_table(&change.table_name)
                            && !self
                                .opts
                                .tables_ignore
                                .iter()
                                .any(|table| table == &change.table_name)
                    };
                    let transform_changes = if self.opts.use_transform {
                        local_changes
                            .iter()
                            .filter(|change| should_transform_local_change(change))
                            .cloned()
                            .collect::<Vec<_>>()
                    } else {
                        Vec::new()
                    };
                    let mut transformed = if self.opts.use_transform {
                        let ctx = &SyncOperationCtx::new(
                            coro,
                            &self.sync_engine_io,
                            self.meta().remote_url(),
                            self.opts.encryption.as_ref(),
                        );
                        Some(apply_transformation(ctx, &transform_changes, &replay.generator).await?)
                    } else {
                        None
                    };
                    let mut transform_index = 0usize;

                    assert!(!replay.conn().get_auto_commit());
                    for (i, change) in local_changes.into_iter().enumerate() {
                        let preserve_original_change_floor =
                            matches!(&change.change, DatabaseTapeRowChangeType::Delete { .. });
                        let original_change_floor = change.change_id.saturating_sub(1);
                        let operation = if should_transform_local_change(&change) {
                            if let Some(transformed) = &mut transformed {
                                let transform_result = std::mem::replace(
                                    &mut transformed[transform_index],
                                    DatabaseRowTransformResult::Skip,
                                );
                                transform_index += 1;
                                match transform_result {
                                    DatabaseRowTransformResult::Keep => {
                                        DatabaseTapeOperation::RowChange(change)
                                    }
                                    DatabaseRowTransformResult::Skip => continue,
                                    DatabaseRowTransformResult::Rewrite(replay) => {
                                        DatabaseTapeOperation::StmtReplay(replay)
                                    }
                                }
                            } else {
                                DatabaseTapeOperation::RowChange(change)
                            }
                        } else {
                            DatabaseTapeOperation::RowChange(change)
                        };
                        if had_cdc_table && !cdc_enabled_for_local_replay {
                            tracing::info!(
                                "apply_changes(path={}): reinitialize CDC pragma before unpushed local replay",
                                self.main_db_path,
                            );
                            phase_conn
                                .pragma_update(CDC_PRAGMA_NAME, "'full'")
                                .map_err(|error| {
                                    Error::DatabaseSyncEngineError(format!(
                                        "failed to reinitialize CDC pragma before unpushed local replay: {error}",
                                    ))
                                })?;
                            cdc_enabled_for_local_replay = true;
                        }
                        if preserve_original_change_floor {
                            preserve_local_replay_floor = Some(
                                preserve_local_replay_floor.map_or(
                                    original_change_floor,
                                    |floor: i64| floor.min(original_change_floor),
                                ),
                            );
                        }
                        maybe_inject_replace_base_local_replay_failure(replace_base_pages, i)?;
                        replay.replay(coro, operation).await.map_err(|error| {
                            Error::DatabaseSyncEngineError(format!(
                                "failed to replay local change after remote apply: {error}",
                            ))
                        })?;
                    }
                    assert!(!replay.conn().get_auto_commit());
                    Ok(())
                })
                .await?;
            }

            if let Some(logical_conn) = logical_replay_conn {
                let persist_synced_change_id = had_cdc_table || replace_base_pages;
                let synced_change_id_for = |change_id: i64| {
                    let synced_change_id = synced_change_id_after_remote_apply(
                        recaptured_local_changes,
                        pre_apply_local_change_id,
                        change_id,
                    );
                    let synced_change_id = if recaptured_local_changes && raw_page_replay_on_sql_conn
                    {
                        post_remote_apply_change_id
                    } else {
                        synced_change_id
                    };
                    let synced_change_id = preserve_local_replay_floor
                        .map_or(synced_change_id, |floor| synced_change_id.min(floor));
                    synced_change_id.min(change_id)
                };
                if persist_synced_change_id && !raw_page_replay_on_sql_conn {
                    // Write the last synced change id in the same commit as the remote pages.
                    // Otherwise another connection can commit a change in between, and the id
                    // then counts that change as synced, so it is never pushed.
                    let change_id = max_local_change_id(coro, &logical_conn).await?.unwrap_or(0);
                    tracing::info!(
                        "apply_changes(path={}): pre-commit CDC high-water mark: {}",
                        self.main_db_path,
                        change_id
                    );
                    update_last_change_id(
                        coro,
                        &logical_conn,
                        &self.client_unique_id,
                        local_pull_gen + 1,
                        synced_change_id_for(change_id),
                    )
                    .await?;
                }
                logical_conn.execute("COMMIT").map_err(|error| {
                    Error::DatabaseSyncEngineError(format!(
                        "failed to commit remote apply replay transaction: {error}",
                    ))
                })?;
                if persist_synced_change_id {
                    tracing::info!(
                        "apply_changes(path={}): reinitialize CDC pragma after logical replay commit",
                        self.main_db_path,
                    );
                    logical_conn
                        .pragma_update(CDC_PRAGMA_NAME, "'full'")
                        .map_err(|error| {
                            Error::DatabaseSyncEngineError(format!(
                                "failed to reinitialize CDC pragma after remote apply: {error}",
                            ))
                        })?;
                    if raw_page_replay_on_sql_conn {
                        let change_id =
                            max_local_change_id(coro, &logical_conn).await?.unwrap_or(0);
                        tracing::info!(
                            "apply_changes(path={}): post-logical-replay CDC high-water mark: {}",
                            self.main_db_path,
                            change_id
                        );
                        rebuild_local_sync_metadata_table(
                            coro,
                            &logical_conn,
                            &self.client_unique_id,
                            local_pull_gen + 1,
                            synced_change_id_for(change_id),
                        )
                        .await?;
                    }
                }
                // Publish the post-apply schema to the shared cache exactly once, and only
                // after any turso_cdc recreation above. Publishing between the replay commit
                // and the CDC-table recreation would briefly expose a version-bumped schema
                // that omits turso_cdc.
                logical_conn.publish_schema_if_newer();
                let logical_table_names_by_stable_id =
                    read_logical_replay_table_map(coro, &logical_conn).await?;
                return Ok((
                    logical_conn.wal_state()?.max_frame,
                    logical_table_names_by_stable_id,
                    followup_revision,
                ));
            }
            let raw_replay_refresh = replace_base_pages || raw_page_replay_on_sql_conn;
            // These pulls commit the remote pages before the local replay, so other
            // connections must be kept out by the SDK's busy gate in between.
            assert!(
                !raw_replay_refresh || self.stream_needs_sync_busy_gate(stream_kind),
                "a pull that commits remote pages before the local replay must need the busy gate"
            );
            let recreate_cdc =
                replace_base_pages || had_cdc_table && stream_kind_applies_remote_pages(stream_kind);

            // Common path (no external page replacement): recreate turso_cdc *inside* the apply
            // transaction, before the commit below, so the committed on-disk state is never
            // observed without turso_cdc. A concurrent reader that sees the new schema cookie
            // reparses its schema from disk (see Connection::maybe_reparse_schema); if turso_cdc
            // were missing from the committed image at that instant, a CDC-enabled statement
            // would fail to compile with "no such table: turso_cdc". Recreating within the same
            // commit keeps the transition atomic (this matches the pre-MVCC apply ordering).
            //
            // The raw-replay path cannot do this: it must commit first so the schema can be
            // reparsed from the externally replaced pages, so it recreates turso_cdc after the
            // commit instead (see below).
            if recreate_cdc && !raw_replay_refresh {
                tracing::info!(
                    "apply_changes(path={}): reinitialize CDC pragma before remote apply commit",
                    self.main_db_path,
                );
                main_conn
                    .pragma_update(CDC_PRAGMA_NAME, "'full'")
                    .map_err(|error| {
                        Error::DatabaseSyncEngineError(format!(
                            "failed to reinitialize CDC pragma before remote apply commit: {error}",
                        ))
                    })?;
            }
            // Write the last synced change id in the same commit as the remote pages. Otherwise
            // another connection can commit a change in between, and the id then counts that
            // change as synced, so it is never pushed.
            if recreate_cdc {
                let change_id = max_local_change_id(coro, &main_conn).await?.unwrap_or(0);
                tracing::info!(
                    "apply_changes(path={}): post-WAL-replay CDC high-water mark: {}",
                    self.main_db_path,
                    change_id
                );
                let synced_change_id = synced_change_id_after_remote_apply(
                    recaptured_local_changes,
                    pre_apply_local_change_id,
                    change_id,
                );
                let synced_change_id =
                    if recaptured_local_changes && (replace_base_pages || raw_page_replay_on_sql_conn)
                    {
                        post_remote_apply_change_id
                    } else {
                        synced_change_id
                };
                let synced_change_id = preserve_local_replay_floor
                    .map_or(synced_change_id, |floor| synced_change_id.min(floor));
                let synced_change_id = synced_change_id.min(change_id);
                // The WAL commit below publishes the schema (see "post-raw-WAL-replay schema
                // publish"), so a sync table created here must not be published yet.
                update_last_change_id(
                    coro,
                    &main_conn,
                    &self.client_unique_id,
                    local_pull_gen + 1,
                    synced_change_id,
                )
                .await
                .map_err(|error| {
                    Error::DatabaseSyncEngineError(format!(
                        "failed to persist sync high-water mark after raw remote apply: {error}",
                    ))
                })?;
            }

            if main_conn.has_main_mvcc_tx_for_wal_session() {
                main_conn
                    .commit_main_mvcc_tx_for_wal_session()
                    .map_err(|error| {
                        Error::DatabaseSyncEngineError(format!(
                            "failed to commit main MVCC transaction after remote apply: {error}",
                        ))
                    })?;
            }
            main_conn.end_nested();
            // wal_session.end(force_commit=true) fsyncs the WAL before returning, so the
            // caller can durably record this revision as synced in the metadata.
            main_session
                .take()
                .expect("main WAL session must be active")
                .wal_session
                .end(true)
                .map_err(|error| {
                    Error::DatabaseSyncEngineError(format!(
                        "failed to finalize raw WAL session after remote apply: {error}",
                    ))
                })?;
            if raw_replay_refresh {
                // Refresh this connection's own schema from the replayed pages, but do NOT
                // publish it to the shared cache yet. Publishing happens once below, after
                // any turso_cdc recreation, so a concurrent CDC-enabled statement on another
                // connection never reparses to a schema that lacks turso_cdc.
                refresh_schema_after_raw_wal_replay_local(&main_conn, "raw WAL replay")?;
                if recreate_cdc {
                    tracing::info!(
                        "apply_changes(path={}): reinitialize CDC pragma after WAL replay commit",
                        self.main_db_path,
                    );
                    execute_with_schema_retry(
                        coro,
                        &main_conn,
                        &format!("PRAGMA {CDC_PRAGMA_NAME} = 'full'"),
                    )
                    .await
                    .map_err(|error| {
                        Error::DatabaseSyncEngineError(format!(
                            "failed to reinitialize CDC pragma after remote apply: {error}",
                        ))
                    })?;
                }
            }
            // Publish the post-replay schema to the shared cache once turso_cdc has been
            // recreated (either pre-commit for the common path, or just above for the
            // raw-replay path). The published schema always contains turso_cdc, so the
            // transition is atomic — a concurrent CDC-enabled statement never observes a
            // schema lacking turso_cdc ("no such table: turso_cdc").
            if raw_replay_refresh || recreate_cdc {
                publish_schema_after_pull_commit(&main_conn, "post-raw-WAL-replay schema publish")?;
            }

            let logical_table_names_by_stable_id =
                read_logical_replay_table_map(coro, &main_conn).await?;
            let revert_since_wal_watermark =
                revert_since_wal_watermark.unwrap_or(main_conn.wal_state()?.max_frame);
            Ok((
                revert_since_wal_watermark,
                logical_table_names_by_stable_id,
                followup_revision,
            ))
        }
        .await;

        match apply_result {
            Ok(frame) => {
                if let Some(guard) = &mut replace_base_guard {
                    guard.mark_complete(coro).await?;
                }
                Ok(frame)
            }
            Err(error) => {
                if let Some(guard) = &replace_base_guard {
                    let error = guard.restore_after_error(coro, error).await;
                    match reload_connection_after_external_restore(
                        &main_conn,
                        "replace-base error recovery",
                    ) {
                        Ok(()) => Err(error),
                        Err(reload_error) => Err(Error::DatabaseSyncEngineError(format!(
                            "{error}; additionally failed to reload restored database state: {reload_error}",
                        ))),
                    }
                } else {
                    Err(error)
                }
            }
        }
    }

    /// Sync local changes to remote DB
    /// This method will **not** pull remote changes to the local DB
    /// This method will **not** block writes for the period of sync
    pub async fn push_changes_to_remote<Ctx>(&self, coro: &Coro<Ctx>) -> Result<()> {
        tracing::info!("push_changes(path={})", self.main_db_path);

        let ctx = &SyncOperationCtx::new(
            coro,
            &self.sync_engine_io,
            self.meta().remote_url(),
            self.opts.encryption.as_ref(),
        );
        let (pull_gen, replay_floor_change_id, change_id) =
            push_logical_changes(ctx, &self.main_tape, &self.client_unique_id, &self.opts).await?;

        self.update_meta(coro, |m| {
            m.last_pushed_pull_gen_hint = pull_gen;
            m.last_pushed_replay_floor_change_id_hint = replay_floor_change_id;
            m.last_pushed_change_id_hint = change_id;
            m.last_push_unix_time = Some(self.io.current_time_wall_clock().secs);
        })
        .await?;

        Ok(())
    }

    /// Create read/write database connection and appropriately configure it before use
    pub async fn connect_rw<Ctx>(&self, coro: &Coro<Ctx>) -> Result<Arc<turso_core::Connection>> {
        let conn = self.main_tape.connect(coro).await?;
        assert_eq!(
            conn.wal_auto_actions(),
            turso_core::WalAutoActions::empty(),
            "tape must be configured to have all auto-WAL actions disabled"
        );
        Ok(conn)
    }

    /// Sync local changes to remote DB and bring new changes from remote to local
    /// This method will block writes for the period of sync
    pub async fn sync<Ctx>(&self, coro: &Coro<Ctx>) -> Result<()> {
        // todo(sivukhin): this is bit suboptimal as both 'push' and 'pull' will call pull_synced_from_remote
        // but for now - keep it simple
        self.push_changes_to_remote(coro).await?;
        self.pull_changes_from_remote(coro).await?;
        Ok(())
    }

    pub async fn pull_changes_from_remote<Ctx>(&self, coro: &Coro<Ctx>) -> Result<()> {
        let changes = self.wait_changes_from_remote(coro).await?;
        self.apply_changes_from_remote(coro, changes).await?;
        Ok(())
    }

    fn meta(&self) -> std::sync::MutexGuard<'_, DatabaseMetadata> {
        self.meta.lock().unwrap()
    }

    async fn update_meta<Ctx>(
        &self,
        coro: &Coro<Ctx>,
        update: impl FnOnce(&mut DatabaseMetadata),
    ) -> Result<()> {
        let mut meta = self.meta().clone();
        update(&mut meta);
        tracing::info!("update sync metadata");
        full_write(
            coro,
            self.io.clone(),
            self.sync_engine_io.io.clone(),
            &self.meta_path,
            is_memory(&self.main_db_path),
            meta.dump_with_encryption(self.local_crypto.as_ref())?,
        )
        .await?;
        // todo: what happen if we will actually update the metadata on disk but fail and so in memory state will not be updated
        self.set_checkpoint_frame_cap(&meta);
        *self.meta.lock().unwrap() = meta;
        Ok(())
    }

    /// Caps every checkpoint of the main DB at the revert watermark. A pull rolls back local
    /// changes by reading pages as they were at the watermark, so the frames after it must stay
    /// out of the DB file. The engine's own checkpoints stop at the watermark too, and its final
    /// TRUNCATE runs after `update_meta` moves the watermark to the end of the WAL.
    ///
    /// An MVCC database gets no cap: a pull of logical changes does not read pages at the
    /// watermark, and the MVCC checkpoint must copy the whole WAL.
    fn set_checkpoint_frame_cap(&self, meta: &DatabaseMetadata) {
        let database = self.main_tape.database();
        let cap = if database.mvcc_enabled() {
            None
        } else {
            Some(turso_core::CheckpointFrameCap {
                wal_salt: meta
                    .revert_since_wal_salt
                    .as_ref()
                    .map(|salt| (salt[0], salt[1])),
                max_frame: meta.revert_since_wal_watermark,
            })
        };
        database.set_checkpoint_frame_cap(cap);
    }
}

// Bootstrap resizes the file before receiving its first page. A retry may
// overwrite that zero placeholder, but must preserve any nonzero contents.
async fn bootstrap_file_is_zeroed<Ctx>(
    coro: &Coro<Ctx>,
    file: &Arc<dyn turso_core::File>,
) -> Result<bool> {
    let buffer = Arc::new(Buffer::new_temporary(64 * 1024));
    let read_len = Arc::new(AtomicUsize::new(0));
    let mut offset = 0;
    loop {
        let completion = file.pread(
            offset,
            Completion::new_read(buffer.clone(), {
                let read_len = read_len.clone();
                let read_file = file.clone();
                move |result| {
                    let _keep_alive = &read_file;
                    if let Ok((_, length)) = result {
                        read_len.store(length as usize, Ordering::SeqCst);
                    }
                    None
                }
            }),
        )?;
        wait_file_completion(coro, &completion).await?;
        let length = read_len.load(Ordering::SeqCst);
        let bytes = buffer
            .as_slice()
            .get(..length)
            .ok_or_else(|| Error::IoError("invalid bootstrap file read length".into()))?;
        if bytes.iter().any(|byte| *byte != 0) {
            return Ok(false);
        }
        if length == 0 {
            return Ok(true);
        }
        offset += length as u64;
    }
}

#[cfg(test)]
mod tests {
    use super::{
        create_main_db_log_path, create_main_db_wal_path, create_meta_path,
        create_replace_base_marker_path, create_revert_db_wal_path,
        ensure_logical_mvcc_pull_supported, ensure_stream_kind_can_use_legacy_page_apply,
        replace_base_backup_path, resolve_local_replay_floor_change_id,
        resolve_remote_pull_protocol, should_replay_raw_pages_on_sql_conn,
        should_request_logical_pull, stream_kind_applies_remote_pages,
        stream_kind_for_pull_updates_v1_result, sync_database_file_paths,
        synced_change_id_after_remote_apply, use_pushed_change_hint_for_local_replay,
        DatabaseSyncEngine, DatabaseSyncEngineOpts, ReplaceBaseApplyGuard,
        REPLACE_BASE_LOCAL_REPLAY_FAILURE_AFTER,
    };
    use crate::{
        client_proto::{
            LogicalOp, LogicalOpType, LogicalSchemaAction, LogicalSchemaKind, LogicalTxnData,
        },
        database_sync_engine_io::{DataCompletion, DataPollResult, SyncEngineIo},
        database_sync_operations::{
            count_local_changes, max_local_change_id, read_last_change_id, update_last_change_id,
            MutexSlot, PullUpdatesV1Result, SyncEngineIoStats,
        },
        database_tape::{run_stmt_once, DatabaseTape, DatabaseTapeOpts},
        errors::Error,
        io_operations::IoOperations,
        server_proto::{
            PageData, PageSetRawEncodingProto, PullUpdatesApplyMode, PullUpdatesProtocol,
            PullUpdatesReqProtoBody, PullUpdatesRespProtoBody, PullUpdatesStreamKind,
        },
        types::{
            Coro, DatabaseMetadata, DatabasePullRevision, DatabaseSavedConfiguration,
            DatabaseSyncEngineProtocolVersion, DbChangesStatus, DbChangesStreamKind,
            PartialSyncOpts, RemotePullProtocol, Secret, SyncEngineIoResult,
            DATABASE_METADATA_VERSION,
        },
        Result,
    };
    use bytes::Bytes;
    use prost::Message;
    use std::{
        sync::{Arc, Mutex},
        time::Duration,
    };
    use tempfile::NamedTempFile;
    use turso_core::{ConnectOpts, SessionRole};
    use turso_sqlite::SqliteDialect;

    #[test]
    fn sync_database_paths_include_core_sync_and_mvcc_files() {
        assert_eq!(
            sync_database_file_paths("replica.sqlite"),
            vec![
                "replica.sqlite",
                "replica.sqlite-wal",
                "replica.sqlite-wal-revert",
                "replica.sqlite-info",
                "replica.sqlite-changes",
                "replica.db-log",
                "replica.sqlite-replace-base-apply",
                "replica.sqlite-replace-base-apply-main-db.backup",
                "replica.sqlite-replace-base-apply-main-wal.backup",
                "replica.sqlite-replace-base-apply-main-log.backup",
                "replica.sqlite-replace-base-apply-revert-wal.backup",
                "replica.sqlite-replace-base-apply-metadata.backup",
            ]
        );
    }

    #[test]
    fn explicit_override_wins_over_persisted_protocol() {
        for persisted in [
            RemotePullProtocol::Unknown,
            RemotePullProtocol::Pages,
            RemotePullProtocol::MvccLogical,
        ] {
            assert_eq!(
                resolve_remote_pull_protocol(Some(true), persisted),
                RemotePullProtocol::MvccLogical
            );
            assert_eq!(
                resolve_remote_pull_protocol(Some(false), persisted),
                RemotePullProtocol::Pages
            );
            assert_eq!(resolve_remote_pull_protocol(None, persisted), persisted);
        }
    }

    #[test]
    fn logical_mvcc_pull_with_partial_sync_is_a_hard_error() {
        // Silent downgrade to page pull would just defer the failure to an
        // opaque server-side protocol error on every incremental pull.
        assert!(ensure_logical_mvcc_pull_supported(true).is_err());
    }

    #[test]
    fn logical_mvcc_pull_remains_enabled_for_plain_full_sync() {
        assert!(ensure_logical_mvcc_pull_supported(false).is_ok());
    }

    #[test]
    fn logical_pull_is_requested_only_for_active_v1_revisions() {
        assert!(!should_request_logical_pull(false, &None));
        assert!(!should_request_logical_pull(true, &None));
        assert!(!should_request_logical_pull(
            true,
            &Some(DatabasePullRevision::Legacy {
                generation: 1,
                synced_frame_no: Some(10),
            })
        ));
        assert!(should_request_logical_pull(
            true,
            &Some(DatabasePullRevision::V1 {
                revision: "g1:o42".to_string(),
            })
        ));
    }

    #[test]
    fn legacy_page_apply_rejects_non_page_streams() {
        assert!(
            ensure_stream_kind_can_use_legacy_page_apply(DbChangesStreamKind::LegacyPages).is_ok()
        );
        assert!(ensure_stream_kind_can_use_legacy_page_apply(DbChangesStreamKind::Pages).is_ok());
        let logical_err =
            ensure_stream_kind_can_use_legacy_page_apply(DbChangesStreamKind::Logical).unwrap_err();
        assert!(
            logical_err.to_string().contains("logical MVCC apply"),
            "unexpected error: {logical_err:?}"
        );
        let replace_base_err =
            ensure_stream_kind_can_use_legacy_page_apply(DbChangesStreamKind::ReplaceBasePages)
                .unwrap_err();
        assert!(
            replace_base_err
                .to_string()
                .contains("replace-base page apply"),
            "unexpected error: {replace_base_err:?}"
        );
    }

    #[test]
    fn logical_pull_page_fallback_preserves_replace_base_kind() {
        assert_eq!(
            stream_kind_for_pull_updates_v1_result(&PullUpdatesV1Result::Pages {
                replace_base: false
            }),
            DbChangesStreamKind::Pages
        );
        assert_eq!(
            stream_kind_for_pull_updates_v1_result(&PullUpdatesV1Result::Pages {
                replace_base: true
            }),
            DbChangesStreamKind::ReplaceBasePages
        );
        assert_eq!(
            stream_kind_for_pull_updates_v1_result(&PullUpdatesV1Result::Logical {
                txns: 1,
                ops: 2
            }),
            DbChangesStreamKind::Logical
        );
    }

    #[test]
    fn replace_base_pages_use_remote_page_transport() {
        assert!(stream_kind_applies_remote_pages(
            DbChangesStreamKind::LegacyPages
        ));
        assert!(stream_kind_applies_remote_pages(DbChangesStreamKind::Pages));
        assert!(stream_kind_applies_remote_pages(
            DbChangesStreamKind::ReplaceBasePages
        ));
        assert!(!stream_kind_applies_remote_pages(
            DbChangesStreamKind::Logical
        ));
    }

    #[test]
    fn sql_replay_page_routing_keeps_legacy_on_wal_session() {
        assert!(!should_replay_raw_pages_on_sql_conn(
            DatabaseSyncEngineProtocolVersion::Legacy,
            true,
            false,
            DbChangesStreamKind::LegacyPages,
            true,
        ));
        assert!(!should_replay_raw_pages_on_sql_conn(
            DatabaseSyncEngineProtocolVersion::Legacy,
            true,
            false,
            DbChangesStreamKind::ReplaceBasePages,
            true,
        ));
        assert!(!should_replay_raw_pages_on_sql_conn(
            DatabaseSyncEngineProtocolVersion::V1,
            false,
            false,
            DbChangesStreamKind::Pages,
            true,
        ));
        assert!(!should_replay_raw_pages_on_sql_conn(
            DatabaseSyncEngineProtocolVersion::V1,
            true,
            false,
            DbChangesStreamKind::Pages,
            false,
        ));
        assert!(should_replay_raw_pages_on_sql_conn(
            DatabaseSyncEngineProtocolVersion::V1,
            true,
            false,
            DbChangesStreamKind::Pages,
            true,
        ));
        assert!(should_replay_raw_pages_on_sql_conn(
            DatabaseSyncEngineProtocolVersion::V1,
            true,
            false,
            DbChangesStreamKind::ReplaceBasePages,
            true,
        ));
        assert!(!should_replay_raw_pages_on_sql_conn(
            DatabaseSyncEngineProtocolVersion::V1,
            true,
            true,
            DbChangesStreamKind::ReplaceBasePages,
            true,
        ));
        assert!(!should_replay_raw_pages_on_sql_conn(
            DatabaseSyncEngineProtocolVersion::V1,
            true,
            false,
            DbChangesStreamKind::Logical,
            true,
        ));
    }

    #[test]
    fn v1_page_replay_uses_remote_snapshot_sync_row_not_later_push_hint() {
        assert!(!use_pushed_change_hint_for_local_replay(
            DbChangesStreamKind::Pages,
            false
        ));
        let floor = resolve_local_replay_floor_change_id(false, 7, 7, Some(12), 7, 34);
        assert_eq!(floor, Some(12));
    }

    #[test]
    fn legacy_page_replay_can_use_last_pushed_hint_when_sync_row_is_stale() {
        assert!(use_pushed_change_hint_for_local_replay(
            DbChangesStreamKind::LegacyPages,
            false
        ));
        let floor = resolve_local_replay_floor_change_id(true, 7, 7, Some(12), 7, 34);
        assert_eq!(floor, Some(34));
    }

    #[test]
    fn local_replay_ignores_last_pushed_hint_from_stale_pull_generation() {
        let floor = resolve_local_replay_floor_change_id(true, 7, 7, Some(12), 6, 34);
        assert_eq!(floor, Some(12));
    }

    #[test]
    fn raw_wal_replay_preserves_existing_floor_when_hints_are_disabled() {
        let floor = resolve_local_replay_floor_change_id(false, 7, 7, Some(12), 7, 34);
        assert_eq!(floor, Some(12));
    }

    #[test]
    fn remote_apply_acknowledges_pre_apply_cdc_when_local_changes_are_recaptured() {
        assert_eq!(
            synced_change_id_after_remote_apply(false, Some(12), 40),
            40,
            "without local replay, all CDC generated by remote apply is acknowledged"
        );
        assert_eq!(
            synced_change_id_after_remote_apply(true, Some(12), 40),
            12,
            "with local replay, preserve the replay floor so local rows remain pushable"
        );
        assert_eq!(
            synced_change_id_after_remote_apply(true, Some(11), 8),
            8,
            "the persisted sync floor must never advance beyond the local CDC high-water"
        );
        assert_eq!(
            synced_change_id_after_remote_apply(true, None, 40),
            0,
            "a database with no pre-existing CDC still starts from zero"
        );
    }

    struct EmptyPollResult<T>(Vec<T>);

    impl<T: Send + Sync + 'static> DataPollResult<T> for EmptyPollResult<T> {
        fn data(&self) -> &[T] {
            &self.0
        }
    }

    struct EmptyCompletion<T> {
        status: u16,
        data: Mutex<Option<Vec<T>>>,
    }

    impl<T> EmptyCompletion<T> {
        fn empty() -> Self {
            Self::with_data(Vec::new())
        }

        fn with_data(data: Vec<T>) -> Self {
            Self::with_status(200, data)
        }

        fn with_status(status: u16, data: Vec<T>) -> Self {
            Self {
                status,
                data: Mutex::new(Some(data)),
            }
        }
    }

    impl<T: Send + Sync + 'static> DataCompletion<T> for EmptyCompletion<T> {
        type DataPollResult = EmptyPollResult<T>;

        fn status(&self) -> Result<Option<u16>> {
            Ok(Some(self.status))
        }

        fn poll_data(&self) -> Result<Option<Self::DataPollResult>> {
            let data = self.data.lock().unwrap().take().unwrap_or_default();
            if data.is_empty() {
                Ok(None)
            } else {
                Ok(Some(EmptyPollResult(data)))
            }
        }

        fn is_done(&self) -> Result<bool> {
            Ok(self.data.lock().unwrap().as_ref().is_none_or(Vec::is_empty))
        }
    }

    #[derive(Default)]
    struct NoopSyncEngineIo;

    impl SyncEngineIo for NoopSyncEngineIo {
        type DataCompletionBytes = EmptyCompletion<u8>;
        type DataCompletionTransform = EmptyCompletion<crate::types::DatabaseRowTransformResult>;

        fn full_read(&self, path: &str) -> Result<Self::DataCompletionBytes> {
            let data = match std::fs::read(path) {
                Ok(data) => data,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
                Err(error) => {
                    return Err(crate::errors::Error::DatabaseSyncEngineError(format!(
                        "test full_read failed for {path}: {error}"
                    )));
                }
            };
            Ok(EmptyCompletion::with_data(data))
        }

        fn full_write(&self, path: &str, content: Vec<u8>) -> Result<Self::DataCompletionBytes> {
            std::fs::write(path, content).map_err(|error| {
                crate::errors::Error::DatabaseSyncEngineError(format!(
                    "test full_write failed for {path}: {error}"
                ))
            })?;
            Ok(EmptyCompletion::empty())
        }

        fn transform(
            &self,
            _mutations: Vec<crate::types::DatabaseRowMutation>,
        ) -> Result<Self::DataCompletionTransform> {
            Ok(EmptyCompletion::empty())
        }

        fn http(
            &self,
            _url: Option<&str>,
            _method: &str,
            _path: &str,
            _body: Option<Vec<u8>>,
            _headers: &[(&str, &str)],
        ) -> Result<Self::DataCompletionBytes> {
            Ok(EmptyCompletion::empty())
        }

        fn add_io_callback(&self, _callback: Box<dyn FnMut() -> bool + Send>) {}

        fn step_io_callbacks(&self) {}
    }

    struct CapturingSyncEngineIo {
        response: Mutex<Option<Vec<u8>>>,
        #[allow(clippy::type_complexity)]
        request: Mutex<Option<(String, String, Option<Vec<u8>>)>>,
    }

    impl SyncEngineIo for CapturingSyncEngineIo {
        type DataCompletionBytes = EmptyCompletion<u8>;
        type DataCompletionTransform = EmptyCompletion<crate::types::DatabaseRowTransformResult>;

        fn full_read(&self, path: &str) -> Result<Self::DataCompletionBytes> {
            let data = std::fs::read(path).unwrap_or_default();
            Ok(EmptyCompletion::with_data(data))
        }

        fn full_write(&self, path: &str, content: Vec<u8>) -> Result<Self::DataCompletionBytes> {
            std::fs::write(path, content).map_err(|error| {
                crate::errors::Error::DatabaseSyncEngineError(format!(
                    "test full_write failed for {path}: {error}"
                ))
            })?;
            Ok(EmptyCompletion::empty())
        }

        fn transform(
            &self,
            _mutations: Vec<crate::types::DatabaseRowMutation>,
        ) -> Result<Self::DataCompletionTransform> {
            Ok(EmptyCompletion::empty())
        }

        fn http(
            &self,
            _url: Option<&str>,
            method: &str,
            path: &str,
            body: Option<Vec<u8>>,
            _headers: &[(&str, &str)],
        ) -> Result<Self::DataCompletionBytes> {
            self.request
                .lock()
                .unwrap()
                .replace((method.to_string(), path.to_string(), body));
            let response = self.response.lock().unwrap().take().unwrap_or_default();
            Ok(EmptyCompletion::with_data(response))
        }

        fn add_io_callback(&self, _callback: Box<dyn FnMut() -> bool + Send>) {}

        fn step_io_callbacks(&self) {}
    }

    /// Serves canned HTTP responses in order; panics if the engine makes more
    /// requests than responses were queued. Records every request for
    /// assertions on the wire traffic.
    struct QueuedSyncEngineIo {
        responses: Mutex<std::collections::VecDeque<EmptyCompletion<u8>>>,
        #[allow(clippy::type_complexity)]
        requests: Mutex<Vec<(String, String, Option<Vec<u8>>)>>,
    }

    impl SyncEngineIo for QueuedSyncEngineIo {
        type DataCompletionBytes = EmptyCompletion<u8>;
        type DataCompletionTransform = EmptyCompletion<crate::types::DatabaseRowTransformResult>;

        fn full_read(&self, path: &str) -> Result<Self::DataCompletionBytes> {
            let data = std::fs::read(path).unwrap_or_default();
            Ok(EmptyCompletion::with_data(data))
        }

        fn full_write(&self, path: &str, content: Vec<u8>) -> Result<Self::DataCompletionBytes> {
            std::fs::write(path, content).map_err(|error| {
                crate::errors::Error::DatabaseSyncEngineError(format!(
                    "test full_write failed for {path}: {error}"
                ))
            })?;
            Ok(EmptyCompletion::empty())
        }

        fn transform(
            &self,
            _mutations: Vec<crate::types::DatabaseRowMutation>,
        ) -> Result<Self::DataCompletionTransform> {
            Ok(EmptyCompletion::empty())
        }

        fn http(
            &self,
            _url: Option<&str>,
            method: &str,
            path: &str,
            body: Option<Vec<u8>>,
            _headers: &[(&str, &str)],
        ) -> Result<Self::DataCompletionBytes> {
            self.requests
                .lock()
                .unwrap()
                .push((method.to_string(), path.to_string(), body));
            let response = self
                .responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("engine made more HTTP requests than queued responses");
            Ok(response)
        }

        fn add_io_callback(&self, _callback: Box<dyn FnMut() -> bool + Send>) {}

        fn step_io_callbacks(&self) {}
    }

    fn record(values: &[turso_core::Value]) -> Bytes {
        Bytes::from(
            turso_core::types::ImmutableRecord::from_values(values, values.len())
                .unwrap()
                .into_payload(),
        )
    }

    fn encoded_logical_txns(txns: &[LogicalTxnData]) -> Vec<u8> {
        let mut bytes = Vec::new();
        for txn in txns {
            bytes.extend_from_slice(&txn.encode_length_delimited_to_vec());
        }
        bytes
    }

    fn default_test_opts() -> DatabaseSyncEngineOpts {
        DatabaseSyncEngineOpts {
            encryption: None,
            remote_url: None,
            client_name: "test-client".to_string(),
            tables_ignore: vec![],
            use_transform: false,
            wal_pull_batch_size: 0,
            long_poll_timeout: Some(Duration::from_millis(1)),
            protocol_version_hint: DatabaseSyncEngineProtocolVersion::V1,
            bootstrap_if_empty: false,
            reserved_bytes: 0,
            db_opts: turso_core::DatabaseOpts::default(),
            partial_sync_opts: None::<PartialSyncOpts>,
            push_operations_threshold: None,
            pull_bytes_threshold: None,
            pull_parallel_requests: None,
            logical_mvcc_pull: Some(true),
            busy_timeout: crate::database_sync_engine::DEFAULT_SYNC_BUSY_TIMEOUT,
        }
    }

    #[test]
    fn opts_debug_output_hides_the_remote_encryption_key() {
        let mut opts = default_test_opts();
        opts.encryption = Some(
            crate::sync_encryption::SyncEncryption::new(
                turso_core::CipherMode::Aes256Gcm,
                None,
                Some(Secret::new("c2VjcmV0LWtleQ==")),
            )
            .unwrap(),
        );
        let printed = format!("{opts:?}");
        assert!(!printed.contains("c2VjcmV0LWtleQ=="));
        assert!(printed.contains("cloud_key: Some(<redacted>)"));
        assert!(printed.contains("client_name: \"test-client\""));
    }

    #[test]
    fn local_encryption_rejects_partial_and_legacy_sync_before_io() {
        for partial in [false, true] {
            let mut opts = default_test_opts();
            opts.db_opts = turso_core::DatabaseOpts::new().with_encryption(true);
            opts.encryption = Some(
                crate::sync_encryption::SyncEncryption::new(
                    turso_core::CipherMode::Aes256Gcm,
                    Some(turso_core::EncryptionKey::new_256([22; 32])),
                    None,
                )
                .unwrap(),
            );
            if partial {
                opts.partial_sync_opts = Some(PartialSyncOpts {
                    bootstrap_strategy: None,
                    segment_size: 4096,
                    prefetch: false,
                });
            } else {
                opts.protocol_version_hint = DatabaseSyncEngineProtocolVersion::Legacy;
            }
            let error = opts
                .local_encryption_context()
                .expect_err("unsupported configuration");
            assert!(
                error.to_string().contains("full sync with protocol V1"),
                "{error}"
            );
            opts.encryption = Some(
                crate::sync_encryption::SyncEncryption::new(
                    turso_core::CipherMode::Aes256Gcm,
                    None,
                    None,
                )
                .unwrap(),
            );
            assert!(
                opts.local_encryption_context().unwrap().is_none(),
                "cloud-only configuration keeps existing behavior"
            );
        }
    }

    #[test]
    fn encrypted_offline_open_keys_internal_connections_and_metadata() {
        let dir = tempfile::tempdir().expect("directory");
        let path = dir.path().join("encrypted.db");
        let path = path.to_str().expect("path").to_string();
        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().expect("IO"));
        let mut opts = default_test_opts();
        opts.db_opts = turso_core::DatabaseOpts::new().with_encryption(true);
        opts.remote_url = Some("https://example.invalid/private-database".into());
        opts.encryption = Some(
            crate::sync_encryption::SyncEncryption::new(
                turso_core::CipherMode::Aes256Gcm,
                Some(turso_core::EncryptionKey::new_256([11; 32])),
                None,
            )
            .expect("config"),
        );
        let crypto = opts
            .local_encryption_context()
            .expect("crypto")
            .expect("local");
        {
            let db = turso_core::Database::open_file_with_flags(
                io.clone(),
                &path,
                turso_core::OpenFlags::Create,
                opts.db_opts,
                opts.local_options(),
                Arc::new(SqliteDialect),
            )
            .expect("open encrypted database");
            let conn = db
                .connect(opts.connect_options())
                .expect("keyed connection");
            conn.execute("PRAGMA journal_mode = 'mvcc'").expect("MVCC");
            conn.execute("CREATE TABLE private_table(value TEXT)")
                .expect("schema");
            conn.execute("INSERT INTO private_table VALUES ('private initial value')")
                .expect("insert");
        }
        let meta = DatabaseMetadata::load(
            &serde_json::to_vec(&serde_json::json!({
                "version": "v1", "client_unique_id": "private-client",
                "synced_revision": {"type": "v1", "revision": "g1:o56"},
                "revert_since_wal_watermark": 0,
                "last_pushed_pull_gen_hint": 0, "last_pushed_change_id_hint": 0,
                "remote_pull_protocol": "mvcc_logical"
            }))
            .expect("metadata JSON"),
        )
        .expect("metadata");
        let original = meta
            .dump_with_encryption(Some(&crypto))
            .expect("seal metadata");
        std::fs::write(create_meta_path(&path), &original).expect("write fixture");
        let stats = SyncEngineIoStats::new(Arc::new(NoopSyncEngineIo));
        let mut gen = genawaiter::sync::Gen::new(|co| async {
            let coro: Coro<()> = co.into();
            let engine = DatabaseSyncEngine::create_db(
                &coro,
                io.clone(),
                stats.clone(),
                &path,
                opts.clone(),
            )
            .await?;
            let conn = engine.connect_rw(&coro).await?;
            assert!(conn.get_pager().is_encryption_ctx_set());
            conn.execute("INSERT INTO private_table VALUES ('private new value')")?;
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
            let untracked = engine.main_tape.connect_untracked()?;
            assert!(untracked.get_pager().is_encryption_ctx_set());
            assert_eq!(
                untracked
                    .prepare("SELECT count(*) FROM private_table")?
                    .run_collect_rows()?,
                vec![vec![turso_core::Value::from_i64(2)]]
            );
            drop(untracked);
            let mut iterator = engine.main_tape.iterate_changes(Default::default())?;
            assert!(iterator.next(&coro).await?.is_some());
            drop(iterator);
            drop(conn);
            let revert = engine.open_revert_db_conn(&coro).await?;
            assert!(revert.get_pager().is_encryption_ctx_set());
            assert_eq!(
                revert
                    .prepare("SELECT count(*) FROM private_table")?
                    .run_collect_rows()?,
                vec![vec![turso_core::Value::from_i64(2)]]
            );
            drop(revert);
            engine
                .update_meta(&coro, |meta| meta.last_push_unix_time = Some(123))
                .await?;
            let updated = std::fs::read(create_meta_path(&path))?;
            assert_ne!(updated, original);
            for secret in ["private-client", "private-database", "private_table"] {
                assert!(!updated
                    .windows(secret.len())
                    .any(|part| part == secret.as_bytes()));
            }
            let decoded = DatabaseMetadata::load_with_encryption(&updated, Some(&crypto))?;
            assert_eq!(decoded.last_push_unix_time, Some(123));
            assert_eq!(decoded.remote_url(), opts.remote_url);
            assert!(DatabaseMetadata::load_with_encryption(&updated, None).is_err());
            drop(engine);
            let main_db = turso_core::Database::open(
                io.clone(),
                &path,
                turso_core::OpenOptions::new(Arc::new(SqliteDialect))
                    .db_opts(opts.db_opts)
                    .encryption(opts.local_options()),
            )?;
            let _guard =
                ReplaceBaseApplyGuard::create(&coro, io.clone(), stats.clone(), &path, None)
                    .await?;
            let interrupted = main_db.connect(opts.connect_options())?;
            interrupted.execute("INSERT INTO private_table VALUES ('interrupted replacement')")?;
            drop(interrupted);
            std::fs::write(create_meta_path(&path), b"interrupted metadata")?;
            let reopened = DatabaseSyncEngine::open_db(
                &coro,
                io.clone(),
                stats.clone(),
                main_db,
                opts.clone(),
            )
            .await?;
            assert_eq!(reopened.meta().last_push_unix_time, Some(123));
            assert_replace_base_backups_removed(&path);
            let conn = reopened.connect_rw(&coro).await?;
            assert_eq!(
                conn.prepare("SELECT count(*) FROM private_table")?
                    .run_collect_rows()?,
                vec![vec![turso_core::Value::from_i64(2)]]
            );
            conn.execute("INSERT INTO private_table VALUES ('after recovery')")?;
            Ok::<_, crate::errors::Error>(())
        });
        loop {
            match gen.resume_with(Ok(())) {
                genawaiter::GeneratorState::Yielded(_) => {
                    io.step().expect("drive IO");
                }
                genawaiter::GeneratorState::Complete(result) => {
                    result.expect("encrypted offline roundtrip");
                    break;
                }
            }
        }
    }

    #[test]
    fn encrypted_metadata_treats_empty_file_as_missing_and_requires_key_for_nonempty() {
        let dir = tempfile::tempdir().expect("directory");
        let path = dir.path().join("db");
        let path = path.to_str().expect("path");
        std::fs::write(create_meta_path(path), []).expect("empty metadata");
        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().expect("IO"));
        let crypto = turso_core::EncryptionContext::new(
            turso_core::CipherMode::Aes256Gcm,
            &turso_core::EncryptionKey::new_256([1; 32]),
            4096,
        )
        .expect("crypto");
        let mut gen = genawaiter::sync::Gen::new(|co| async {
            let coro: Coro<()> = co.into();
            let result = DatabaseSyncEngine::read_db_meta_with_encryption(
                &coro,
                Some(io.clone()),
                SyncEngineIoStats::new(Arc::new(NoopSyncEngineIo)),
                path,
                Some(&crypto),
            )
            .await;
            assert!(result.expect("empty metadata is missing").is_none());
        });
        assert!(matches!(
            gen.resume_with(Ok(())),
            genawaiter::GeneratorState::Complete(())
        ));
        assert!(DatabaseMetadata::load_with_encryption(b"TSYNMETA\x01\x00", None).is_err());
    }

    fn replace_base_guard_test_paths(
        main_path: &str,
    ) -> Vec<(&'static str, String, Option<&'static [u8]>)> {
        vec![
            ("main-db", main_path.to_string(), Some(b"main-old")),
            (
                "main-wal",
                create_main_db_wal_path(main_path),
                Some(b"wal-old"),
            ),
            (
                "main-log",
                create_main_db_log_path(main_path),
                Some(b"log-old"),
            ),
            ("revert-wal", create_revert_db_wal_path(main_path), None),
            ("metadata", create_meta_path(main_path), Some(b"meta-old")),
        ]
    }

    fn write_replace_base_guard_test_files(main_path: &str) {
        for (_, path, content) in replace_base_guard_test_paths(main_path) {
            if let Some(content) = content {
                std::fs::write(path, content).unwrap();
            }
        }
    }

    fn assert_replace_base_backups_removed(main_path: &str) {
        assert!(std::fs::read(create_replace_base_marker_path(main_path)).is_err());
        for (name, _, _) in replace_base_guard_test_paths(main_path) {
            assert!(std::fs::read(replace_base_backup_path(main_path, name)).is_err());
        }
    }

    async fn write_replace_base_pages_file<Ctx>(
        coro: &Coro<Ctx>,
        io: &Arc<dyn turso_core::IO>,
        source_db_path: &str,
        changes_path: &str,
    ) -> Result<Arc<dyn turso_core::File>> {
        let pages = std::fs::read(source_db_path).unwrap();
        assert_eq!(pages.len() % super::PAGE_SIZE, 0);
        let db_size = (pages.len() / super::PAGE_SIZE) as u32;
        let changes_file = io.open_file(changes_path, turso_core::OpenFlags::Create, false)?;

        let truncate = changes_file.truncate(0, turso_core::Completion::new_trunc(|_| {}))?;
        while !truncate.succeeded() {
            coro.yield_(SyncEngineIoResult::IO).await?;
        }

        for (page_idx, page) in pages.chunks_exact(super::PAGE_SIZE).enumerate() {
            let mut frame = vec![0; super::WAL_FRAME_SIZE];
            frame[super::WAL_FRAME_HEADER..].copy_from_slice(page);
            let frame_info = turso_core::types::WalFrameInfo {
                page_no: page_idx as u32 + 1,
                db_size: if page_idx + 1 == db_size as usize {
                    db_size
                } else {
                    0
                },
            };
            frame_info.put_to_frame_header(&mut frame);
            let offset = (page_idx * super::WAL_FRAME_SIZE) as u64;
            let len = frame.len();
            let write = changes_file.pwrite(
                offset,
                Arc::new(turso_core::Buffer::new(frame)),
                turso_core::Completion::new_write(move |result| {
                    let Ok(size) = result else {
                        return;
                    };
                    assert_eq!(size as usize, len);
                }),
            )?;
            while !write.succeeded() {
                coro.yield_(SyncEngineIoResult::IO).await?;
            }
        }

        let sync = changes_file.sync(
            turso_core::Completion::new_sync(|_| {}),
            turso_core::io::FileSyncType::Fsync,
        )?;
        while !sync.succeeded() {
            coro.yield_(SyncEngineIoResult::IO).await?;
        }
        Ok(changes_file)
    }

    // OPFS pre-registers paths, completes IO asynchronously, and cannot unlink
    // files through core IO. Its metadata lives in a separate host store.
    struct RegisteredFilesIo(turso_core::MemoryYieldIO);

    impl turso_core::Clock for RegisteredFilesIo {
        fn current_time_monotonic(&self) -> turso_core::MonotonicInstant {
            turso_core::MonotonicInstant::now()
        }
        fn current_time_wall_clock(&self) -> turso_core::WallClockInstant {
            turso_core::WallClockInstant::now()
        }
    }

    impl turso_core::IO for RegisteredFilesIo {
        fn open_file(
            &self,
            path: &str,
            _: turso_core::OpenFlags,
            _: bool,
        ) -> turso_core::Result<Arc<dyn turso_core::File>> {
            self.0.open_file(path, turso_core::OpenFlags::None, false)
        }
        fn remove_file(&self, _: &str) -> turso_core::Result<()> {
            Ok(())
        }
        fn step(&self) -> turso_core::Result<()> {
            self.0.step()
        }
        fn file_id(&self, path: &str) -> turso_core::Result<turso_core::io::FileId> {
            self.0.file_id(path)
        }
    }

    struct SeparateMetadataIo {
        path: String,
        content: Mutex<Vec<u8>>,
    }

    impl SyncEngineIo for SeparateMetadataIo {
        type DataCompletionBytes = EmptyCompletion<u8>;
        type DataCompletionTransform = EmptyCompletion<crate::types::DatabaseRowTransformResult>;
        fn full_read(&self, path: &str) -> Result<Self::DataCompletionBytes> {
            assert_eq!(
                path, self.path,
                "database files must be read through core IO"
            );
            Ok(EmptyCompletion::with_data(
                self.content.lock().unwrap().clone(),
            ))
        }
        fn full_write(&self, path: &str, content: Vec<u8>) -> Result<Self::DataCompletionBytes> {
            assert_eq!(
                path, self.path,
                "database files must be written through core IO"
            );
            *self.content.lock().unwrap() = content;
            Ok(EmptyCompletion::empty())
        }
        fn transform(
            &self,
            _: Vec<crate::types::DatabaseRowMutation>,
        ) -> Result<Self::DataCompletionTransform> {
            unreachable!()
        }
        fn http(
            &self,
            _: Option<&str>,
            _: &str,
            _: &str,
            _: Option<Vec<u8>>,
            _: &[(&str, &str)],
        ) -> Result<Self::DataCompletionBytes> {
            unreachable!()
        }
        fn add_io_callback(&self, _: Box<dyn FnMut() -> bool + Send>) {}
        fn step_io_callbacks(&self) {}
    }

    #[test]
    fn replace_base_guard_recovers_with_separate_host_storage_and_registered_files() {
        use turso_core::{Buffer, Completion, OpenFlags, IO};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("replica.db").to_string_lossy().to_string();
        let registered = RegisteredFilesIo(turso_core::MemoryYieldIO::new());
        for file_path in sync_database_file_paths(&path) {
            registered
                .0
                .open_file(&file_path, OpenFlags::Create, false)
                .unwrap();
        }
        let io: Arc<dyn IO> = Arc::new(registered);
        let original: Vec<u8> = (0..(64 * 1024 + 13)).map(|i| (i % 256) as u8).collect();
        let file = io.open_file(&path, OpenFlags::None, false).unwrap();
        let write = file
            .pwrite(
                0,
                Arc::new(Buffer::new(original.clone())),
                Completion::new_write(|_| {}),
            )
            .unwrap();
        io.wait_for_completion(write).unwrap();
        let host = Arc::new(SeparateMetadataIo {
            path: create_meta_path(&path),
            content: Mutex::new(b"original metadata".to_vec()),
        });
        let stats = SyncEngineIoStats::new(host.clone());
        let mut gen = genawaiter::sync::Gen::new(|co| async {
            let coro: Coro<()> = co.into();
            let _guard =
                ReplaceBaseApplyGuard::create(&coro, io.clone(), stats.clone(), &path, None)
                    .await?;
            super::full_write(
                &coro,
                io.clone(),
                host.clone(),
                &path,
                true,
                b"replacement".to_vec(),
            )
            .await?;
            *host.content.lock().unwrap() = b"replacement metadata".to_vec();
            assert!(
                ReplaceBaseApplyGuard::recover_pending(&coro, io.clone(), stats.clone(), &path)
                    .await?
            );
            assert_eq!(
                super::full_read(&coro, Some(io.clone()), host.clone(), &path, true).await?,
                Some(original)
            );
            assert_eq!(*host.content.lock().unwrap(), b"original metadata");
            assert!(
                !ReplaceBaseApplyGuard::recover_pending(&coro, io.clone(), stats.clone(), &path)
                    .await?
            );
            let mut guard =
                ReplaceBaseApplyGuard::create(&coro, io.clone(), stats, &path, None).await?;
            guard.mark_complete(&coro).await?;
            for name in std::iter::once(create_replace_base_marker_path(&path)).chain(
                super::replace_base_file_specs(&path)
                    .map(|(_, name)| replace_base_backup_path(&path, name)),
            ) {
                assert_eq!(
                    io.open_file(&name, OpenFlags::None, false)?.size()?,
                    0,
                    "cleared artifact: {name}"
                );
            }
            Ok::<_, Error>(())
        });
        loop {
            match gen.resume_with(Ok(())) {
                genawaiter::GeneratorState::Yielded(_) => io.step().unwrap(),
                genawaiter::GeneratorState::Complete(result) => break result.unwrap(),
            }
        }
    }

    #[test]
    fn replace_base_guard_restores_original_files_and_removes_created_files() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let main_path = temp_dir
            .path()
            .join("guard-restore.db")
            .to_string_lossy()
            .to_string();
        write_replace_base_guard_test_files(&main_path);

        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
        let sync_io = Arc::new(CapturingSyncEngineIo {
            response: Mutex::new(None),
            request: Mutex::new(None),
        });
        let sync_stats = SyncEngineIoStats::new(sync_io);
        let old_revision = DatabasePullRevision::V1 {
            revision: "old-revision".to_string(),
        };

        let mut gen = genawaiter::sync::Gen::new({
            let io = io.clone();
            let main_path = main_path.clone();
            move |coro| async move {
                let coro: Coro<()> = coro.into();
                let guard = ReplaceBaseApplyGuard::create(
                    &coro,
                    io.clone(),
                    sync_stats,
                    &main_path,
                    Some(old_revision),
                )
                .await?;

                std::fs::write(&main_path, b"main-new").unwrap();
                std::fs::write(create_main_db_wal_path(&main_path), b"wal-new").unwrap();
                std::fs::write(create_main_db_log_path(&main_path), b"log-new").unwrap();
                std::fs::write(create_revert_db_wal_path(&main_path), b"revert-created").unwrap();
                std::fs::write(create_meta_path(&main_path), b"meta-new").unwrap();

                guard.restore(&coro).await?;
                Result::Ok(())
            }
        });
        loop {
            match gen.resume_with(Ok(())) {
                genawaiter::GeneratorState::Yielded(..) => io.step().unwrap(),
                genawaiter::GeneratorState::Complete(result) => break result.unwrap(),
            }
        }

        assert_eq!(std::fs::read(&main_path).unwrap(), b"main-old");
        assert_eq!(
            std::fs::read(create_main_db_wal_path(&main_path)).unwrap(),
            b"wal-old"
        );
        assert_eq!(
            std::fs::read(create_main_db_log_path(&main_path)).unwrap(),
            b"log-old"
        );
        assert!(std::fs::read(create_revert_db_wal_path(&main_path)).is_err());
        assert_eq!(
            std::fs::read(create_meta_path(&main_path)).unwrap(),
            b"meta-old"
        );
        assert_replace_base_backups_removed(&main_path);
    }

    #[test]
    fn replace_base_guard_recovers_pending_marker() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let main_path = temp_dir
            .path()
            .join("guard-recover.db")
            .to_string_lossy()
            .to_string();
        write_replace_base_guard_test_files(&main_path);

        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
        let sync_io = Arc::new(CapturingSyncEngineIo {
            response: Mutex::new(None),
            request: Mutex::new(None),
        });
        let sync_stats = SyncEngineIoStats::new(sync_io);

        let mut gen = genawaiter::sync::Gen::new({
            let io = io.clone();
            let main_path = main_path.clone();
            move |coro| async move {
                let coro: Coro<()> = coro.into();
                let _guard = ReplaceBaseApplyGuard::create(
                    &coro,
                    io.clone(),
                    sync_stats.clone(),
                    &main_path,
                    None,
                )
                .await?;

                std::fs::write(&main_path, b"main-new").unwrap();
                std::fs::write(create_meta_path(&main_path), b"meta-new").unwrap();

                let recovered = ReplaceBaseApplyGuard::recover_pending(
                    &coro,
                    io.clone(),
                    sync_stats,
                    &main_path,
                )
                .await?;
                assert!(recovered);
                Result::Ok(())
            }
        });
        loop {
            match gen.resume_with(Ok(())) {
                genawaiter::GeneratorState::Yielded(..) => io.step().unwrap(),
                genawaiter::GeneratorState::Complete(result) => break result.unwrap(),
            }
        }

        assert_eq!(std::fs::read(&main_path).unwrap(), b"main-old");
        assert_eq!(
            std::fs::read(create_meta_path(&main_path)).unwrap(),
            b"meta-old"
        );
        assert_replace_base_backups_removed(&main_path);
    }

    #[test]
    fn replace_base_guard_mark_complete_removes_marker_without_restoring() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let main_path = temp_dir
            .path()
            .join("guard-complete.db")
            .to_string_lossy()
            .to_string();
        write_replace_base_guard_test_files(&main_path);

        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
        let sync_io = Arc::new(CapturingSyncEngineIo {
            response: Mutex::new(None),
            request: Mutex::new(None),
        });
        let sync_stats = SyncEngineIoStats::new(sync_io);

        let mut gen = genawaiter::sync::Gen::new({
            let io = io.clone();
            let main_path = main_path.clone();
            move |coro| async move {
                let coro: Coro<()> = coro.into();
                let mut guard =
                    ReplaceBaseApplyGuard::create(&coro, io.clone(), sync_stats, &main_path, None)
                        .await?;
                std::fs::write(&main_path, b"main-new").unwrap();
                guard.mark_complete(&coro).await?;
                Result::Ok(())
            }
        });
        loop {
            match gen.resume_with(Ok(())) {
                genawaiter::GeneratorState::Yielded(..) => io.step().unwrap(),
                genawaiter::GeneratorState::Complete(result) => break result.unwrap(),
            }
        }

        assert_eq!(std::fs::read(&main_path).unwrap(), b"main-new");
        assert_replace_base_backups_removed(&main_path);
    }

    /// A pull publishes its schema after it committed and released the write lock. A DDL
    /// statement that another connection committed in between has published a newer schema, and
    /// connections that open later must still see its table.
    #[test]
    fn schema_publish_after_a_pull_commit_keeps_a_newer_schema() {
        let temp_file = NamedTempFile::new().unwrap();
        let path = temp_file.path().to_str().unwrap().to_string();
        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
        let db = turso_core::Database::open_file(io, &path, Arc::new(SqliteDialect)).unwrap();
        let connect = || {
            db.connect(turso_core::ConnectOpts::new(
                turso_core::SessionRole::Superuser,
            ))
            .unwrap()
        };

        let pull_conn = connect();
        pull_conn.execute("CREATE TABLE t(x)").unwrap();
        let app_conn = connect();
        app_conn.execute("CREATE TABLE t2(y)").unwrap();

        super::publish_schema_after_pull_commit(&pull_conn, "test").unwrap();

        connect().execute("INSERT INTO t2 VALUES (1)").unwrap();
    }

    #[test]
    fn initial_logical_mvcc_pull_page_bootstrap_uses_replace_base_apply() {
        let temp_file = NamedTempFile::new().unwrap();
        let main_path = temp_file.path().to_str().unwrap().to_string();
        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
        let main_db =
            turso_core::Database::open_file(io.clone(), &main_path, Arc::new(SqliteDialect))
                .unwrap();

        let meta = DatabaseMetadata {
            version: DATABASE_METADATA_VERSION.to_string(),
            client_unique_id: "initial-client".to_string(),
            synced_revision: None,
            revert_since_wal_salt: None,
            revert_since_wal_watermark: 0,
            last_pull_unix_time: None,
            last_push_unix_time: None,
            last_pushed_pull_gen_hint: 0,
            last_pushed_change_id_hint: 0,
            last_pushed_replay_floor_change_id_hint: 0,
            partial_bootstrap_server_revision: None,
            fresh_bootstrap_pending_cdc_ack: false,
            fresh_bootstrap_catch_up_pending: false,
            remote_pull_protocol: RemotePullProtocol::MvccLogical,
            logical_table_names_by_stable_id: Default::default(),
            saved_configuration: Some(DatabaseSavedConfiguration {
                remote_url: Some("https://example.com".to_string()),
                partial_sync_prefetch: None,
                partial_sync_segment_size: None,
            }),
        };
        std::fs::write(create_meta_path(&main_path), meta.dump().unwrap()).unwrap();

        let header = PullUpdatesRespProtoBody {
            protocol: 0,
            server_revision: "g1:o10".to_string(),
            db_size: 0,
            raw_encoding: None,
            zstd_encoding: None,
            stream_kind: PullUpdatesStreamKind::Pages as i32,
            apply_mode: PullUpdatesApplyMode::Incremental as i32,
            mvcc_log: None,
        };
        let sync_io = Arc::new(CapturingSyncEngineIo {
            response: Mutex::new(Some(header.encode_length_delimited_to_vec())),
            request: Mutex::new(None),
        });
        let sync_stats = SyncEngineIoStats::new(sync_io.clone());
        let mut opts = default_test_opts();
        opts.remote_url = Some("https://example.com".to_string());
        opts.logical_mvcc_pull = Some(true);

        let mut gen = genawaiter::sync::Gen::new({
            let io = io.clone();
            let main_db = main_db.clone();
            move |coro| async move {
                let coro: Coro<()> = coro.into();
                let engine =
                    DatabaseSyncEngine::open_db(&coro, io, sync_stats, main_db, opts).await?;
                let status = engine.wait_changes_from_remote(&coro).await?;
                assert!(status.file_slot.is_none());
                assert!(matches!(
                    status.stream_kind,
                    DbChangesStreamKind::ReplaceBasePages
                ));
                Result::Ok(())
            }
        });
        loop {
            match gen.resume_with(Ok(())) {
                genawaiter::GeneratorState::Yielded(..) => io.step().unwrap(),
                genawaiter::GeneratorState::Complete(result) => break result.unwrap(),
            }
        }

        let (_method, path, body) = sync_io.request.lock().unwrap().clone().unwrap();
        assert_eq!(path, "/pull-updates");
        let request = PullUpdatesReqProtoBody::decode(body.unwrap().as_slice()).unwrap();
        assert_eq!(request.stream_kind, PullUpdatesStreamKind::Pages as i32);
        assert_eq!(request.client_revision, "");
        assert_eq!(request.server_revision, "");
    }

    #[test]
    fn apply_changes_from_remote_applies_logical_stream_without_local_replay() {
        apply_logical_staging_without_local_replay(false);
    }

    #[test]
    fn apply_changes_from_remote_decrypts_logical_staging() {
        apply_logical_staging_without_local_replay(true);
    }

    fn apply_logical_staging_without_local_replay(encrypted: bool) {
        let db_temp = NamedTempFile::new().unwrap();
        let meta_temp = NamedTempFile::new().unwrap();
        let changes_temp = NamedTempFile::new().unwrap();
        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());

        let txns = vec![
            LogicalTxnData {
                end_offset: 1,
                commit_ts: 1,
                origin_client_id: "remote".to_string(),
                ops: vec![LogicalOp {
                    op_type: LogicalOpType::Schema as i32,
                    table_name: String::new(),
                    rowid: 0,
                    record: Bytes::new(),
                    sql: "CREATE TABLE items(x TEXT)".to_string(),
                    user_version: None,
                    application_id: None,
                    schema_action: Some(LogicalSchemaAction::Create as i32),
                    schema_kind: Some(LogicalSchemaKind::Table as i32),
                    schema_name: "items".to_string(),
                    stable_table_id: 7,
                }],
            },
            LogicalTxnData {
                end_offset: 2,
                commit_ts: 2,
                origin_client_id: "remote".to_string(),
                ops: vec![LogicalOp {
                    op_type: LogicalOpType::UpsertRow as i32,
                    table_name: String::new(),
                    rowid: 2,
                    record: record(&[turso_core::Value::Text(turso_core::types::Text::new(
                        "remote".to_string(),
                    ))]),
                    sql: String::new(),
                    user_version: None,
                    application_id: None,
                    schema_action: None,
                    schema_kind: None,
                    schema_name: String::new(),
                    stable_table_id: 7,
                }],
            },
        ];
        std::fs::write(changes_temp.path(), encoded_logical_txns(&txns)).unwrap();

        let db = turso_core::Database::open_file(
            io.clone(),
            db_temp.path().to_str().unwrap(),
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let db_file = db.db_file.clone();
        let db_io = db.io.clone();
        let main_tape = DatabaseTape::new_with_opts(
            db,
            DatabaseTapeOpts {
                cdc_table: None,
                cdc_mode: Some("full".to_string()),
                disable_auto_checkpoint: true,
                busy_timeout: crate::database_sync_engine::DEFAULT_SYNC_BUSY_TIMEOUT,
            },
        );
        let sync_io = Arc::new(NoopSyncEngineIo);
        let sync_engine_io = SyncEngineIoStats::new(sync_io);
        let changes_file = io
            .open_file(
                changes_temp.path().to_str().unwrap(),
                turso_core::OpenFlags::None,
                false,
            )
            .unwrap();
        let slot = Arc::new(Mutex::new(None));
        let meta = DatabaseMetadata {
            version: DATABASE_METADATA_VERSION.to_string(),
            client_unique_id: "client-a".to_string(),
            synced_revision: Some(DatabasePullRevision::V1 {
                revision: "g1:o1".to_string(),
            }),
            revert_since_wal_salt: None,
            revert_since_wal_watermark: 0,
            last_pull_unix_time: None,
            last_push_unix_time: None,
            last_pushed_pull_gen_hint: 0,
            last_pushed_change_id_hint: 0,
            last_pushed_replay_floor_change_id_hint: 0,
            partial_bootstrap_server_revision: None,
            fresh_bootstrap_pending_cdc_ack: false,
            fresh_bootstrap_catch_up_pending: false,
            remote_pull_protocol: RemotePullProtocol::MvccLogical,
            logical_table_names_by_stable_id: Default::default(),
            saved_configuration: Some(DatabaseSavedConfiguration {
                remote_url: None,
                partial_sync_prefetch: None,
                partial_sync_segment_size: None,
            }),
        };
        let engine = DatabaseSyncEngine {
            local_crypto: None,
            io: db_io,
            sync_engine_io,
            db_file,
            main_tape,
            main_db_path: db_temp.path().to_str().unwrap().to_string(),
            main_db_wal_path: super::create_main_db_wal_path(db_temp.path().to_str().unwrap()),
            revert_db_wal_path: super::create_revert_db_wal_path(db_temp.path().to_str().unwrap()),
            meta_path: meta_temp.path().to_str().unwrap().to_string(),
            changes_file: Arc::new(Mutex::new(None)),
            opts: default_test_opts(),
            meta: Mutex::new(meta),
            client_unique_id: "client-a".to_string(),
        };
        let mut remote_changes = DbChangesStatus {
            time: io.current_time_wall_clock(),
            revision: DatabasePullRevision::V1 {
                revision: "g1:o2".to_string(),
            },
            file_slot: Some(crate::database_sync_operations::MutexSlot {
                value: Some(crate::changes_file::ChangesFile::from_plaintext_test_file(
                    changes_file,
                    crate::sync_cipher::ChangeKind::Logical,
                    txns.len(),
                    txns.iter().map(prost::Message::encoded_len).sum(),
                )),
                slot,
            }),
            stream_kind: DbChangesStreamKind::Logical,
        };

        let mut gen = genawaiter::sync::Gen::new({
            let engine = engine;
            move |coro| async move {
                let coro: Coro<()> = coro.into();
                if encrypted {
                    let slot = remote_changes.file_slot.as_mut().unwrap();
                    let file = slot.value_mut().raw_file().clone();
                    let crypto = turso_core::EncryptionContext::new(
                        turso_core::CipherMode::Aes256Gcm,
                        &turso_core::EncryptionKey::new_256([3; 32]),
                        4096,
                    )
                    .unwrap();
                    let mut staging = crate::changes_file::ChangesFile::new(file, Some(crypto));
                    staging
                        .reset(&coro, crate::sync_cipher::ChangeKind::Logical)
                        .await
                        .unwrap();
                    for txn in &txns {
                        staging
                            .append_record(&coro, &txn.encode_to_vec())
                            .await
                            .unwrap();
                    }
                    staging.finish(&coro).await.unwrap();
                    slot.value = Some(staging);
                }
                engine
                    .apply_changes_from_remote(&coro, remote_changes)
                    .await
                    .unwrap();
                let conn = engine.main_tape.connect(&coro).await.unwrap();
                let mut stmt = conn.prepare("SELECT rowid, x FROM items").unwrap();
                let mut rows = Vec::new();
                while let Some(row) = run_stmt_once(&coro, &mut stmt).await.unwrap() {
                    rows.push(row.get_values().cloned().collect::<Vec<_>>());
                }
                let (pull_gen, change_id) =
                    read_last_change_id(&coro, &conn, &engine.client_unique_id)
                        .await
                        .unwrap();
                let pending_local_changes =
                    count_local_changes(&coro, &conn, &engine.opts, change_id.unwrap())
                        .await
                        .unwrap();
                let meta = engine.meta.lock().unwrap().clone();
                (rows, meta, pull_gen, change_id, pending_local_changes)
            }
        });
        let (rows, meta, pull_gen, change_id, pending_local_changes) = loop {
            match gen.resume_with(Ok(())) {
                genawaiter::GeneratorState::Yielded(..) => io.step().unwrap(),
                genawaiter::GeneratorState::Complete(result) => break result,
            }
        };

        assert_eq!(
            rows,
            vec![vec![
                turso_core::Value::from_i64(2),
                turso_core::Value::Text(turso_core::types::Text::new("remote".to_string())),
            ]]
        );
        assert_eq!(
            meta.synced_revision,
            Some(DatabasePullRevision::V1 {
                revision: "g1:o2".to_string(),
            })
        );
        assert_eq!(
            meta.logical_table_names_by_stable_id.get(&7).unwrap(),
            "items"
        );
        assert_eq!(meta.revert_since_wal_watermark, 0);
        assert_eq!(pull_gen, 0);
        assert!(change_id.is_some());
        assert_eq!(pending_local_changes, 0);
    }

    #[test]
    fn apply_changes_from_remote_replays_pending_local_changes() {
        let db_temp = NamedTempFile::new().unwrap();
        let meta_temp = NamedTempFile::new().unwrap();
        let changes_temp = NamedTempFile::new().unwrap();
        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());

        let txns = vec![LogicalTxnData {
            end_offset: 1,
            commit_ts: 1,
            origin_client_id: "remote".to_string(),
            ops: vec![
                LogicalOp {
                    op_type: LogicalOpType::Schema as i32,
                    table_name: String::new(),
                    rowid: 0,
                    record: Bytes::new(),
                    sql: "CREATE TABLE remote_items(id INTEGER PRIMARY KEY, x TEXT)".to_string(),
                    user_version: None,
                    application_id: None,
                    schema_action: Some(LogicalSchemaAction::Create as i32),
                    schema_kind: Some(LogicalSchemaKind::Table as i32),
                    schema_name: "remote_items".to_string(),
                    stable_table_id: 9,
                },
                LogicalOp {
                    op_type: LogicalOpType::UpsertRow as i32,
                    table_name: String::new(),
                    rowid: 2,
                    record: record(&[
                        turso_core::Value::from_i64(2),
                        turso_core::Value::Text(turso_core::types::Text::new("remote".to_string())),
                    ]),
                    sql: String::new(),
                    user_version: None,
                    application_id: None,
                    schema_action: None,
                    schema_kind: None,
                    schema_name: String::new(),
                    stable_table_id: 9,
                },
            ],
        }];
        std::fs::write(changes_temp.path(), encoded_logical_txns(&txns)).unwrap();

        let db = turso_core::Database::open_file(
            io.clone(),
            db_temp.path().to_str().unwrap(),
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let db_file = db.db_file.clone();
        let db_io = db.io.clone();
        let main_tape = DatabaseTape::new_with_opts(
            db,
            DatabaseTapeOpts {
                cdc_table: None,
                cdc_mode: Some("full".to_string()),
                disable_auto_checkpoint: true,
                busy_timeout: crate::database_sync_engine::DEFAULT_SYNC_BUSY_TIMEOUT,
            },
        );
        let sync_engine_io = SyncEngineIoStats::new(Arc::new(NoopSyncEngineIo));
        let changes_file = io
            .open_file(
                changes_temp.path().to_str().unwrap(),
                turso_core::OpenFlags::None,
                false,
            )
            .unwrap();
        let old_revision = DatabasePullRevision::V1 {
            revision: "g1:o1".to_string(),
        };
        let meta = DatabaseMetadata {
            version: DATABASE_METADATA_VERSION.to_string(),
            client_unique_id: "client-a".to_string(),
            synced_revision: Some(old_revision.clone()),
            revert_since_wal_salt: None,
            revert_since_wal_watermark: 0,
            last_pull_unix_time: None,
            last_push_unix_time: None,
            last_pushed_pull_gen_hint: 0,
            last_pushed_change_id_hint: 0,
            last_pushed_replay_floor_change_id_hint: 0,
            partial_bootstrap_server_revision: None,
            fresh_bootstrap_pending_cdc_ack: false,
            fresh_bootstrap_catch_up_pending: false,
            remote_pull_protocol: RemotePullProtocol::MvccLogical,
            logical_table_names_by_stable_id: Default::default(),
            saved_configuration: Some(DatabaseSavedConfiguration {
                remote_url: None,
                partial_sync_prefetch: None,
                partial_sync_segment_size: None,
            }),
        };
        let engine = DatabaseSyncEngine {
            local_crypto: None,
            io: db_io,
            sync_engine_io,
            db_file,
            main_tape,
            main_db_path: db_temp.path().to_str().unwrap().to_string(),
            main_db_wal_path: super::create_main_db_wal_path(db_temp.path().to_str().unwrap()),
            revert_db_wal_path: super::create_revert_db_wal_path(db_temp.path().to_str().unwrap()),
            meta_path: meta_temp.path().to_str().unwrap().to_string(),
            changes_file: Arc::new(Mutex::new(None)),
            opts: default_test_opts(),
            meta: Mutex::new(meta),
            client_unique_id: "client-a".to_string(),
        };
        let remote_changes = DbChangesStatus {
            time: io.current_time_wall_clock(),
            revision: DatabasePullRevision::V1 {
                revision: "g1:o2".to_string(),
            },
            file_slot: Some(crate::database_sync_operations::MutexSlot {
                value: Some(crate::changes_file::ChangesFile::from_plaintext_test_file(
                    changes_file,
                    crate::sync_cipher::ChangeKind::Logical,
                    txns.len(),
                    txns.iter().map(prost::Message::encoded_len).sum(),
                )),
                slot: Arc::new(Mutex::new(None)),
            }),
            stream_kind: DbChangesStreamKind::Logical,
        };

        let mut gen = genawaiter::sync::Gen::new({
            let engine = engine;
            move |coro| async move {
                let coro: Coro<()> = coro.into();
                let conn = engine.main_tape.connect(&coro).await.unwrap();
                conn.execute("CREATE TABLE local_items(id INTEGER PRIMARY KEY, x TEXT)")
                    .unwrap();
                conn.execute("INSERT INTO local_items(id, x) VALUES (1, 'local')")
                    .unwrap();

                engine
                    .apply_changes_from_remote(&coro, remote_changes)
                    .await
                    .unwrap();

                let mut stmt = conn
                    .prepare("SELECT id, x FROM remote_items ORDER BY id")
                    .unwrap();
                let remote_row = run_stmt_once(&coro, &mut stmt)
                    .await
                    .unwrap()
                    .unwrap()
                    .get_values()
                    .cloned()
                    .collect::<Vec<_>>();
                assert!(run_stmt_once(&coro, &mut stmt).await.unwrap().is_none());

                let mut stmt = conn
                    .prepare("SELECT id, x FROM local_items ORDER BY id")
                    .unwrap();
                let local_row = run_stmt_once(&coro, &mut stmt)
                    .await
                    .unwrap()
                    .unwrap()
                    .get_values()
                    .cloned()
                    .collect::<Vec<_>>();
                assert!(run_stmt_once(&coro, &mut stmt).await.unwrap().is_none());

                let (_, synced_change_id) =
                    read_last_change_id(&coro, &conn, &engine.client_unique_id)
                        .await
                        .unwrap();
                let pending_local_changes =
                    count_local_changes(&coro, &conn, &engine.opts, synced_change_id.unwrap())
                        .await
                        .unwrap();
                let meta = engine.meta.lock().unwrap().clone();
                (remote_row, local_row, pending_local_changes, meta)
            }
        });
        let (remote_row, local_row, pending_local_changes, meta) = loop {
            match gen.resume_with(Ok(())) {
                genawaiter::GeneratorState::Yielded(..) => io.step().unwrap(),
                genawaiter::GeneratorState::Complete(result) => break result,
            }
        };
        assert_eq!(
            remote_row,
            vec![
                turso_core::Value::from_i64(2),
                turso_core::Value::Text(turso_core::types::Text::new("remote".to_string())),
            ]
        );
        assert_eq!(
            local_row,
            vec![
                turso_core::Value::from_i64(1),
                turso_core::Value::Text(turso_core::types::Text::new("local".to_string())),
            ]
        );
        assert!(
            pending_local_changes > 0,
            "recaptured local CDC should remain pending for push"
        );
        assert_eq!(
            meta.synced_revision,
            Some(DatabasePullRevision::V1 {
                revision: "g1:o2".to_string(),
            })
        );
    }

    #[test]
    fn failed_replace_base_local_replay_does_not_advance_synced_revision() {
        let main_file = NamedTempFile::new().unwrap();
        let remote_file = NamedTempFile::new().unwrap();
        let changes_file = NamedTempFile::new().unwrap();
        let main_path = main_file.path().to_str().unwrap().to_string();
        let remote_path = remote_file.path().to_str().unwrap().to_string();
        let changes_path = changes_file.path().to_str().unwrap().to_string();

        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
        let remote_db =
            turso_core::Database::open_file(io.clone(), &remote_path, Arc::new(SqliteDialect))
                .unwrap();
        let remote_conn = remote_db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        remote_conn
            .execute("CREATE TABLE items(id INTEGER PRIMARY KEY, value TEXT)")
            .unwrap();
        remote_conn
            .execute("INSERT INTO items VALUES (1, 'duplicate'), (2, 'duplicate')")
            .unwrap();
        remote_conn
            .checkpoint(turso_core::CheckpointMode::Truncate {
                upper_bound_inclusive: None,
            })
            .unwrap();

        let sync_engine_io = SyncEngineIoStats::new(Arc::new(NoopSyncEngineIo));
        let old_revision = DatabasePullRevision::V1 {
            revision: "old-revision".to_string(),
        };
        let new_revision = DatabasePullRevision::V1 {
            revision: "new-revision".to_string(),
        };

        let mut gen = genawaiter::sync::Gen::new({
            let io = io.clone();
            let sync_engine_io = sync_engine_io.clone();
            let main_path = main_path.clone();
            let remote_path = remote_path.clone();
            let changes_path = changes_path.clone();
            let old_revision = old_revision.clone();
            let new_revision = new_revision.clone();
            move |coro| async move {
                let coro: Coro<()> = coro.into();
                let engine = DatabaseSyncEngine::create_db(
                    &coro,
                    io.clone(),
                    sync_engine_io.clone(),
                    &main_path,
                    default_test_opts(),
                )
                .await
                .map_err(|error| {
                    Error::DatabaseSyncEngineError(format!("test create_db failed: {error}"))
                })?;
                engine
                    .update_meta(&coro, |meta| {
                        meta.synced_revision = Some(old_revision.clone());
                        meta.remote_pull_protocol = RemotePullProtocol::Pages;
                    })
                    .await
                    .map_err(|error| {
                        Error::DatabaseSyncEngineError(format!("test update_meta failed: {error}"))
                    })?;

                let conn = engine.connect_rw(&coro).await.map_err(|error| {
                    Error::DatabaseSyncEngineError(format!("test connect_rw failed: {error}"))
                })?;
                conn.execute("CREATE TABLE items(id INTEGER PRIMARY KEY, value TEXT)")?;
                conn.execute("INSERT INTO items VALUES (1, 'local-only')")?;
                let base_change_id = max_local_change_id(&coro, &conn).await?.unwrap_or(0);
                update_last_change_id(&coro, &conn, &engine.client_unique_id, 1, base_change_id)
                    .await?;
                conn.execute("CREATE UNIQUE INDEX items_value_unique ON items(value)")?;

                let changes_file =
                    write_replace_base_pages_file(&coro, &io, &remote_path, &changes_path).await?;
                let records =
                    changes_file.size()? as usize / crate::database_sync_operations::WAL_FRAME_SIZE;
                let changes_file = crate::changes_file::ChangesFile::from_plaintext_test_file(
                    changes_file,
                    crate::sync_cipher::ChangeKind::Pages,
                    records,
                    records * crate::database_sync_operations::WAL_FRAME_SIZE,
                );
                let slot = Arc::new(Mutex::new(Some(changes_file)));
                let file_slot = MutexSlot {
                    value: slot.lock().unwrap().take(),
                    slot: slot.clone(),
                };

                REPLACE_BASE_LOCAL_REPLAY_FAILURE_AFTER.with(|value| value.set(0));
                let result = engine
                    .apply_changes_from_remote(
                        &coro,
                        DbChangesStatus {
                            time: turso_core::WallClockInstant {
                                secs: 10,
                                micros: 0,
                            },
                            revision: new_revision.clone(),
                            file_slot: Some(file_slot),
                            stream_kind: DbChangesStreamKind::ReplaceBasePages,
                        },
                    )
                    .await;
                REPLACE_BASE_LOCAL_REPLAY_FAILURE_AFTER.with(|value| value.set(usize::MAX));

                let err = result.unwrap_err();
                assert!(
                    format!("{err:#}").contains("injected replace-base local replay failure"),
                    "{err:#}"
                );
                assert_eq!(engine.meta().synced_revision, Some(old_revision.clone()));

                let on_disk_meta = DatabaseSyncEngine::<NoopSyncEngineIo>::read_db_meta(
                    &coro,
                    Some(io.clone()),
                    sync_engine_io.clone(),
                    &main_path,
                )
                .await
                .map_err(|error| {
                    Error::DatabaseSyncEngineError(format!("test read_db_meta failed: {error}"))
                })?
                .unwrap();
                assert_eq!(on_disk_meta.synced_revision, Some(old_revision));
                assert!(io
                    .try_open(&create_replace_base_marker_path(&main_path))?
                    .is_none());

                drop(conn);
                drop(engine);
                let verify_db = turso_core::Database::open_file(
                    io.clone(),
                    &main_path,
                    Arc::new(SqliteDialect),
                )
                .map_err(|error| {
                    Error::DatabaseSyncEngineError(format!("test verify open failed: {error}"))
                })?;
                let verify_conn = verify_db
                    .connect(ConnectOpts::new(SessionRole::Superuser))
                    .map_err(|error| {
                        Error::DatabaseSyncEngineError(format!(
                            "test verify connect failed: {error}"
                        ))
                    })?;
                let mut value_stmt = verify_conn
                    .prepare("SELECT value FROM items WHERE id = 1")
                    .unwrap();
                let row = run_stmt_once(&coro, &mut value_stmt).await?.unwrap();
                assert_eq!(
                    row.get_values().cloned().collect::<Vec<_>>(),
                    vec![turso_core::Value::Text(turso_core::types::Text::new(
                        "local-only"
                    ))]
                );
                assert!(run_stmt_once(&coro, &mut value_stmt).await?.is_none());

                let mut index_stmt = verify_conn
                    .prepare("SELECT sql FROM sqlite_schema WHERE name = 'items_value_unique'")
                    .unwrap();
                let row = run_stmt_once(&coro, &mut index_stmt).await?.unwrap();
                assert!(row
                    .get_value(0)
                    .to_text()
                    .unwrap()
                    .contains("CREATE UNIQUE INDEX items_value_unique"));
                assert!(run_stmt_once(&coro, &mut index_stmt).await?.is_none());
                Result::Ok(())
            }
        });

        loop {
            match gen.resume_with(Ok(())) {
                genawaiter::GeneratorState::Yielded(..) => io.step().unwrap(),
                genawaiter::GeneratorState::Complete(result) => {
                    REPLACE_BASE_LOCAL_REPLAY_FAILURE_AFTER.with(|value| value.set(usize::MAX));
                    result.unwrap();
                    break;
                }
            }
        }
    }

    fn wal_frame(page_no: u32, db_size: u32) -> Vec<u8> {
        let mut frame = vec![0; super::WAL_FRAME_SIZE];
        turso_core::types::WalFrameInfo { page_no, db_size }.put_to_frame_header(&mut frame);
        frame
    }

    /// Applies a page-stream changes file made of `changes_bytes` to a replica
    /// that has one local row. The changes file comes from the network and the
    /// disk, so a broken one must come back as an error: the process must not
    /// abort, the synced revision must not move, and the local row must survive.
    fn assert_broken_changes_file_is_rejected(changes_bytes: Vec<u8>) {
        let main_file = NamedTempFile::new().unwrap();
        let changes_file = NamedTempFile::new().unwrap();
        let main_path = main_file.path().to_str().unwrap().to_string();
        let changes_path = changes_file.path().to_str().unwrap().to_string();
        std::fs::write(&changes_path, changes_bytes).unwrap();

        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
        let sync_engine_io = SyncEngineIoStats::new(Arc::new(NoopSyncEngineIo));
        let old_revision = DatabasePullRevision::V1 {
            revision: "old-revision".to_string(),
        };
        let new_revision = DatabasePullRevision::V1 {
            revision: "new-revision".to_string(),
        };

        let mut gen = genawaiter::sync::Gen::new({
            let io = io.clone();
            move |coro| async move {
                let coro: Coro<()> = coro.into();
                let engine = DatabaseSyncEngine::create_db(
                    &coro,
                    io.clone(),
                    sync_engine_io.clone(),
                    &main_path,
                    default_test_opts(),
                )
                .await?;
                engine
                    .update_meta(&coro, |meta| {
                        meta.synced_revision = Some(old_revision.clone());
                        meta.remote_pull_protocol = RemotePullProtocol::Pages;
                    })
                    .await?;
                let conn = engine.connect_rw(&coro).await?;
                conn.execute("CREATE TABLE items(id INTEGER PRIMARY KEY, value TEXT)")?;
                conn.execute("INSERT INTO items VALUES (1, 'local')")?;

                let changes_file =
                    io.open_file(&changes_path, turso_core::OpenFlags::None, false)?;
                let records = changes_file.size()? as usize / super::WAL_FRAME_SIZE;
                let changes_file = crate::changes_file::ChangesFile::from_plaintext_test_file(
                    changes_file,
                    crate::sync_cipher::ChangeKind::Pages,
                    records,
                    records * super::WAL_FRAME_SIZE,
                );
                let result = engine
                    .apply_changes_from_remote(
                        &coro,
                        DbChangesStatus {
                            time: turso_core::WallClockInstant {
                                secs: 10,
                                micros: 0,
                            },
                            revision: new_revision,
                            file_slot: Some(MutexSlot {
                                value: Some(changes_file),
                                slot: Arc::new(Mutex::new(None)),
                            }),
                            stream_kind: DbChangesStreamKind::Pages,
                        },
                    )
                    .await;
                assert!(result.is_err(), "a broken changes file must be rejected");
                assert_eq!(engine.meta().synced_revision, Some(old_revision));

                drop(conn);
                drop(engine);
                let verify_db = turso_core::Database::open_file(
                    io.clone(),
                    &main_path,
                    Arc::new(SqliteDialect),
                )?;
                let verify_conn = verify_db.connect(ConnectOpts::new(SessionRole::Superuser))?;
                let mut stmt = verify_conn.prepare("SELECT id, value FROM items")?;
                let mut rows = Vec::new();
                while let Some(row) = run_stmt_once(&coro, &mut stmt).await? {
                    rows.push(row.get_values().cloned().collect::<Vec<_>>());
                }
                assert_eq!(
                    rows,
                    vec![vec![
                        turso_core::Value::from_i64(1),
                        turso_core::Value::Text(turso_core::types::Text::new("local")),
                    ]]
                );
                Result::Ok(())
            }
        });

        loop {
            match gen.resume_with(Ok(())) {
                genawaiter::GeneratorState::Yielded(..) => io.step().unwrap(),
                genawaiter::GeneratorState::Complete(result) => {
                    result.unwrap();
                    break;
                }
            }
        }
    }

    #[test]
    fn apply_changes_from_remote_rejects_an_empty_changes_file() {
        assert_broken_changes_file_is_rejected(Vec::new());
    }

    #[test]
    fn apply_changes_from_remote_rejects_a_changes_file_cut_in_the_middle_of_a_frame() {
        let mut bytes = wal_frame(1, 1);
        bytes.extend_from_slice(&wal_frame(2, 2)[..100]);
        assert_broken_changes_file_is_rejected(bytes);
    }

    #[test]
    fn apply_changes_from_remote_rejects_a_changes_file_without_a_commit_frame() {
        assert_broken_changes_file_is_rejected(wal_frame(1, 0));
    }

    /// Full-fidelity page-stream response: header (with the given protocol
    /// hint) followed by one PageData message per page of `db_bytes`.
    fn encoded_page_stream_response(
        db_bytes: &[u8],
        server_revision: &str,
        protocol: PullUpdatesProtocol,
    ) -> Vec<u8> {
        assert_eq!(db_bytes.len() % super::PAGE_SIZE, 0);
        let header = PullUpdatesRespProtoBody {
            server_revision: server_revision.to_string(),
            db_size: (db_bytes.len() / super::PAGE_SIZE) as u64,
            raw_encoding: Some(PageSetRawEncodingProto {}),
            zstd_encoding: None,
            stream_kind: PullUpdatesStreamKind::Pages as i32,
            apply_mode: PullUpdatesApplyMode::Incremental as i32,
            mvcc_log: None,
            protocol: protocol as i32,
        };
        let mut bytes = header.encode_length_delimited_to_vec();
        for (page_idx, page) in db_bytes.chunks_exact(super::PAGE_SIZE).enumerate() {
            let page_data = PageData {
                page_id: page_idx as u64,
                encoded_page: Bytes::copy_from_slice(page),
            };
            bytes.extend_from_slice(&page_data.encode_length_delimited_to_vec());
        }
        bytes
    }

    /// Deferred-bootstrap replica ("converted to cloud sync later"): a local
    /// WAL-mode database with local writes meets an MVCC-protocol remote on
    /// first contact. The engine must detect the protocol, convert the local
    /// database to MVCC journal mode, apply the remote base as replace-base,
    /// replay the local changes on top, and stay MVCC across a reopen.
    #[test]
    fn deferred_first_contact_converts_wal_replica_to_mvcc_and_applies_base() {
        let main_file = NamedTempFile::new().unwrap();
        let remote_file = NamedTempFile::new().unwrap();
        let main_path = main_file.path().to_str().unwrap().to_string();
        let remote_path = remote_file.path().to_str().unwrap().to_string();

        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
        let remote_db =
            turso_core::Database::open_file(io.clone(), &remote_path, Arc::new(SqliteDialect))
                .unwrap();
        let remote_conn = remote_db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        remote_conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
        assert!(remote_conn.mvcc_enabled());
        remote_conn
            .execute("CREATE TABLE items(id INTEGER PRIMARY KEY, value TEXT)")
            .unwrap();
        remote_conn
            .execute("INSERT INTO items VALUES (1, 'remote-a'), (2, 'remote-b')")
            .unwrap();
        let remote_wal_state = remote_conn.wal_state().unwrap();
        remote_conn
            .checkpoint(turso_core::CheckpointMode::Truncate {
                upper_bound_inclusive: Some(remote_wal_state.max_frame),
            })
            .unwrap();
        drop(remote_conn);
        drop(remote_db);
        let remote_bytes = std::fs::read(&remote_path).unwrap();
        assert!(!remote_bytes.is_empty());

        let server_revision = "g1:o0";
        let first_contact_response = encoded_page_stream_response(
            &remote_bytes,
            server_revision,
            PullUpdatesProtocol::MvccLogical,
        );
        // The replace-base apply issues one follow-up logical pull from the
        // new revision; serve it an empty logical stream.
        let followup_logical_response = PullUpdatesRespProtoBody {
            server_revision: server_revision.to_string(),
            db_size: (remote_bytes.len() / super::PAGE_SIZE) as u64,
            raw_encoding: Some(PageSetRawEncodingProto {}),
            zstd_encoding: None,
            stream_kind: PullUpdatesStreamKind::MvccLogicalLog as i32,
            apply_mode: PullUpdatesApplyMode::Incremental as i32,
            mvcc_log: None,
            protocol: PullUpdatesProtocol::MvccLogical as i32,
        }
        .encode_length_delimited_to_vec();
        let sync_io = Arc::new(QueuedSyncEngineIo {
            responses: Mutex::new(
                vec![first_contact_response, followup_logical_response]
                    .into_iter()
                    .map(EmptyCompletion::with_data)
                    .collect(),
            ),
            requests: Mutex::new(Vec::new()),
        });
        let sync_engine_io = SyncEngineIoStats::new(sync_io);

        let mut opts = default_test_opts();
        opts.remote_url = Some("https://example.com".to_string());
        opts.bootstrap_if_empty = false;
        opts.logical_mvcc_pull = None; // auto-detect

        let mut gen = genawaiter::sync::Gen::new({
            let io = io.clone();
            let main_path = main_path.clone();
            move |coro| async move {
                let coro: Coro<()> = coro.into();
                let engine = DatabaseSyncEngine::create_db(
                    &coro,
                    io.clone(),
                    sync_engine_io.clone(),
                    &main_path,
                    opts,
                )
                .await
                .map_err(|error| {
                    Error::DatabaseSyncEngineError(format!("test create_db failed: {error}"))
                })?;
                assert_eq!(
                    engine.meta().remote_pull_protocol,
                    RemotePullProtocol::Unknown
                );

                // Local writes before ever contacting the server.
                let conn = engine.connect_rw(&coro).await.map_err(|error| {
                    Error::DatabaseSyncEngineError(format!("test connect_rw failed: {error}"))
                })?;
                assert!(!conn.mvcc_enabled());
                conn.execute("CREATE TABLE local_notes(id INTEGER PRIMARY KEY, note TEXT)")?;
                conn.execute("INSERT INTO local_notes VALUES (1, 'kept-across-conversion')")?;
                let base_change_id = max_local_change_id(&coro, &conn).await?.unwrap_or(0);
                update_last_change_id(&coro, &conn, &engine.client_unique_id, 1, base_change_id)
                    .await?;
                drop(conn);

                // First contact: detection, conversion, replace-base pull.
                let status = engine.wait_changes_from_remote(&coro).await?;
                assert!(matches!(
                    status.stream_kind,
                    DbChangesStreamKind::ReplaceBasePages
                ));
                assert!(status.file_slot.is_some());
                assert_eq!(
                    engine.meta().remote_pull_protocol,
                    RemotePullProtocol::MvccLogical
                );
                assert!(engine.meta().logical_mvcc_pull_active());

                engine.apply_changes_from_remote(&coro, status).await?;
                assert_eq!(
                    engine.meta().synced_revision,
                    Some(DatabasePullRevision::V1 {
                        revision: server_revision.to_string(),
                    })
                );

                // Remote base and replayed local data both present, on an
                // MVCC-mode connection.
                let conn = engine.connect_rw(&coro).await.map_err(|error| {
                    Error::DatabaseSyncEngineError(format!("test reconnect failed: {error}"))
                })?;
                assert!(conn.mvcc_enabled());
                let mut stmt = conn.prepare("SELECT value FROM items ORDER BY id")?;
                let mut values = Vec::new();
                while let Some(row) = run_stmt_once(&coro, &mut stmt).await? {
                    values.push(row.get_value(0).to_text().unwrap().to_string());
                }
                assert_eq!(values, vec!["remote-a".to_string(), "remote-b".to_string()]);
                let mut stmt = conn.prepare("SELECT note FROM local_notes")?;
                let row = run_stmt_once(&coro, &mut stmt).await?.unwrap();
                assert_eq!(
                    row.get_value(0).to_text().unwrap(),
                    "kept-across-conversion"
                );
                assert!(run_stmt_once(&coro, &mut stmt).await?.is_none());
                drop(stmt);
                drop(conn);
                drop(engine);

                // The conversion must survive a reopen: header version and
                // logical log agree, so a fresh open comes up in MVCC mode
                // with the same data.
                let verify_db = turso_core::Database::open_file(
                    io.clone(),
                    &main_path,
                    Arc::new(SqliteDialect),
                )
                .map_err(|error| {
                    Error::DatabaseSyncEngineError(format!("test verify open failed: {error}"))
                })?;
                let verify_conn = verify_db
                    .connect(ConnectOpts::new(SessionRole::Superuser))
                    .map_err(|error| {
                        Error::DatabaseSyncEngineError(format!(
                            "test verify connect failed: {error}"
                        ))
                    })?;
                assert!(verify_conn.mvcc_enabled());
                let mut stmt = verify_conn.prepare("SELECT COUNT(*) FROM items")?;
                let row = run_stmt_once(&coro, &mut stmt).await?.unwrap();
                assert_eq!(row.get_value(0).as_int(), Some(2));
                Result::Ok(())
            }
        });

        loop {
            match gen.resume_with(Ok(())) {
                genawaiter::GeneratorState::Yielded(..) => io.step().unwrap(),
                genawaiter::GeneratorState::Complete(result) => break result.unwrap(),
            }
        }
    }

    /// A fresh bootstrap of an MVCC database serves the last durable
    /// generation base only. `create_db` must follow it with exactly one
    /// non-long-polling incremental logical pull so `connect()` hands out a
    /// current database instead of one missing every commit since the last
    /// natural checkpoint.
    #[test]
    fn fresh_mvcc_bootstrap_catches_up_with_one_logical_pull() {
        let main_file = NamedTempFile::new().unwrap();
        let remote_file = NamedTempFile::new().unwrap();
        let main_path = main_file.path().to_str().unwrap().to_string();
        let remote_path = remote_file.path().to_str().unwrap().to_string();

        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
        let remote_db =
            turso_core::Database::open_file(io.clone(), &remote_path, Arc::new(SqliteDialect))
                .unwrap();
        let remote_conn = remote_db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        remote_conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
        remote_conn
            .execute("CREATE TABLE items(id INTEGER PRIMARY KEY)")
            .unwrap();
        let remote_wal_state = remote_conn.wal_state().unwrap();
        remote_conn
            .checkpoint(turso_core::CheckpointMode::Truncate {
                upper_bound_inclusive: Some(remote_wal_state.max_frame),
            })
            .unwrap();
        drop(remote_conn);
        drop(remote_db);
        let remote_bytes = std::fs::read(&remote_path).unwrap();

        let server_revision = "g1:o64";
        let bootstrap_response = encoded_page_stream_response(
            &remote_bytes,
            server_revision,
            PullUpdatesProtocol::MvccLogical,
        );
        // The catch-up pull gets an empty logical stream: already current.
        let catch_up_response = PullUpdatesRespProtoBody {
            server_revision: server_revision.to_string(),
            db_size: (remote_bytes.len() / super::PAGE_SIZE) as u64,
            raw_encoding: Some(PageSetRawEncodingProto {}),
            zstd_encoding: None,
            stream_kind: PullUpdatesStreamKind::MvccLogicalLog as i32,
            apply_mode: PullUpdatesApplyMode::Incremental as i32,
            mvcc_log: None,
            protocol: PullUpdatesProtocol::MvccLogical as i32,
        }
        .encode_length_delimited_to_vec();
        let sync_io = Arc::new(QueuedSyncEngineIo {
            responses: Mutex::new(
                vec![bootstrap_response, catch_up_response]
                    .into_iter()
                    .map(EmptyCompletion::with_data)
                    .collect(),
            ),
            requests: Mutex::new(Vec::new()),
        });
        let sync_engine_io = SyncEngineIoStats::new(sync_io.clone());

        let mut opts = default_test_opts();
        opts.remote_url = Some("https://example.com".to_string());
        opts.bootstrap_if_empty = true;
        opts.logical_mvcc_pull = None; // auto-detect

        let mut gen = genawaiter::sync::Gen::new({
            let io = io.clone();
            let main_path = main_path.clone();
            move |coro| async move {
                let coro: Coro<()> = coro.into();
                let engine = DatabaseSyncEngine::create_db(
                    &coro,
                    io.clone(),
                    sync_engine_io.clone(),
                    &main_path,
                    opts,
                )
                .await
                .map_err(|error| {
                    Error::DatabaseSyncEngineError(format!("test create_db failed: {error}"))
                })?;
                assert_eq!(
                    engine.meta().remote_pull_protocol,
                    RemotePullProtocol::MvccLogical
                );
                assert_eq!(
                    engine.meta().synced_revision,
                    Some(DatabasePullRevision::V1 {
                        revision: server_revision.to_string(),
                    })
                );
                Result::Ok(())
            }
        });
        loop {
            match gen.resume_with(Ok(())) {
                genawaiter::GeneratorState::Yielded(..) => io.step().unwrap(),
                genawaiter::GeneratorState::Complete(result) => break result.unwrap(),
            }
        }

        // Both queued responses were consumed: the bootstrap plus exactly one
        // catch-up pull, and the catch-up was a non-long-polling logical pull
        // from the bootstrap revision.
        assert!(sync_io.responses.lock().unwrap().is_empty());
        let requests = sync_io.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        let catch_up =
            PullUpdatesReqProtoBody::decode(requests[1].2.as_ref().unwrap().as_slice()).unwrap();
        assert_eq!(
            catch_up.stream_kind,
            PullUpdatesStreamKind::MvccLogicalLog as i32
        );
        assert_eq!(catch_up.client_revision, server_revision);
        assert_eq!(catch_up.long_poll_timeout_ms, 0);
    }

    #[test]
    fn legacy_replica_empty_pull_preserves_progress_with_v1_hint() {
        check_legacy_replica_pull(false);
    }

    #[test]
    fn legacy_replica_pull_applies_frames_and_preserves_local_writes_with_v1_hint() {
        check_legacy_replica_pull(true);
    }

    struct LegacyWaitRun {
        open_time: Duration,
        wait_time: Duration,
        changes_empty: bool,
        sleep_yields: u64,
        io_yields: u64,
        requests: Vec<String>,
    }

    /// Bootstraps a replica through the legacy endpoints, then, if `pulls` is
    /// not empty, calls `wait_changes_from_remote` once. `pulls` answer the
    /// legacy pull requests after the bootstrap. The driver sleeps on
    /// [SyncEngineIoResult::Sleep], as the JS SDK does, and counts the
    /// yields of the wait.
    fn run_legacy_bootstrap_then_wait(
        long_poll: Duration,
        pulls: Vec<EmptyCompletion<u8>>,
    ) -> LegacyWaitRun {
        let dir = tempfile::tempdir().unwrap();
        let main_path = dir.path().join("replica.db").to_str().unwrap().to_string();
        let (base, _) = legacy_remote_db(dir.path(), false);
        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
        let mut responses = vec![
            EmptyCompletion::with_data(
                serde_json::to_vec(&serde_json::json!({"current_generation": 1})).unwrap(),
            ),
            EmptyCompletion::with_data(base),
            legacy_checkpoint_needed(0),
        ];
        let open_only = pulls.is_empty();
        responses.extend(pulls);
        let sync_io = Arc::new(QueuedSyncEngineIo {
            responses: Mutex::new(responses.into()),
            requests: Mutex::new(Vec::new()),
        });
        let mut opts = default_test_opts();
        opts.remote_url = Some("https://example.com".into());
        opts.bootstrap_if_empty = true;
        opts.logical_mvcc_pull = None;
        opts.protocol_version_hint = DatabaseSyncEngineProtocolVersion::Legacy;
        opts.wal_pull_batch_size = 100;
        opts.long_poll_timeout = Some(long_poll);
        let times = Arc::new(Mutex::new(None));
        let in_wait = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut gen = genawaiter::sync::Gen::new({
            let io = io.clone();
            let sync_io = sync_io.clone();
            let times = times.clone();
            let in_wait = in_wait.clone();
            move |coro| async move {
                let coro: Coro<()> = coro.into();
                let stats = SyncEngineIoStats::new(sync_io.clone());
                let start = std::time::Instant::now();
                let engine =
                    DatabaseSyncEngine::create_db(&coro, io.clone(), stats, &main_path, opts)
                        .await?;
                let open_time = start.elapsed();
                if open_only {
                    *times.lock().unwrap() = Some((open_time, Duration::ZERO, true));
                    return Result::Ok(());
                }
                in_wait.store(true, std::sync::atomic::Ordering::SeqCst);
                let start = std::time::Instant::now();
                let changes = engine.wait_changes_from_remote(&coro).await?;
                *times.lock().unwrap() = Some((open_time, start.elapsed(), changes.is_empty()));
                Result::Ok(())
            }
        });
        let (mut sleep_yields, mut io_yields) = (0, 0);
        loop {
            match gen.resume_with(Ok(())) {
                genawaiter::GeneratorState::Yielded(SyncEngineIoResult::Sleep { duration }) => {
                    sleep_yields += 1;
                    std::thread::sleep(duration);
                }
                genawaiter::GeneratorState::Yielded(SyncEngineIoResult::IO) => {
                    if in_wait.load(std::sync::atomic::Ordering::SeqCst) {
                        io_yields += 1;
                    }
                    io.step().unwrap();
                }
                genawaiter::GeneratorState::Complete(result) => break result.unwrap(),
            }
        }
        assert!(sync_io.responses.lock().unwrap().is_empty());
        let (open_time, wait_time, changes_empty) = times.lock().unwrap().unwrap();
        let requests = sync_io.requests.lock().unwrap();
        LegacyWaitRun {
            open_time,
            wait_time,
            changes_empty,
            sleep_yields,
            io_yields,
            requests: requests
                .iter()
                .map(|(method, path, _)| format!("{method} {path}"))
                .collect(),
        }
    }

    /// The pull at open after a legacy bootstrap must not wait for future
    /// changes, even with `long_poll_timeout` set.
    #[test]
    fn legacy_bootstrap_open_skips_long_poll() {
        let run = run_legacy_bootstrap_then_wait(Duration::from_secs(5), Vec::new());
        assert_eq!(
            run.requests,
            ["GET /info", "GET /export/1", "GET /sync/1/1/101"]
        );
        assert!(
            run.open_time < Duration::from_secs(1),
            "open took {:?}",
            run.open_time
        );
    }

    /// An up-to-date legacy replica gets no server long poll, so an empty
    /// pull polls until `long_poll_timeout` and sleeps between polls.
    #[test]
    fn legacy_empty_pull_sleeps_until_long_poll_timeout() {
        let run = run_legacy_bootstrap_then_wait(
            Duration::from_millis(300),
            vec![legacy_checkpoint_needed(0), legacy_checkpoint_needed(0)],
        );
        assert!(run.changes_empty);
        assert_eq!(
            run.requests,
            [
                "GET /info",
                "GET /export/1",
                "GET /sync/1/1/101",
                "GET /sync/1/1/101",
                "GET /sync/1/1/101",
            ]
        );
        assert!(
            run.wait_time >= Duration::from_millis(300),
            "{:?}",
            run.wait_time
        );
        assert_eq!(run.sleep_yields, 1);
        assert!(run.io_yields < 100, "{} IO yields", run.io_yields);
    }

    /// Frames that reach the server during the wait end it at the next poll.
    #[test]
    fn legacy_pull_returns_frames_written_during_long_poll() {
        let dir = tempfile::tempdir().unwrap();
        let (_, frames) = legacy_remote_db(dir.path(), true);
        let run = run_legacy_bootstrap_then_wait(
            Duration::from_secs(5),
            vec![
                legacy_checkpoint_needed(0),
                EmptyCompletion::with_data(frames),
            ],
        );
        assert!(!run.changes_empty);
        assert_eq!(
            run.requests,
            [
                "GET /info",
                "GET /export/1",
                "GET /sync/1/1/101",
                "GET /sync/1/1/101",
                "GET /sync/1/1/101",
            ]
        );
        assert_eq!(run.sleep_yields, 1);
        assert!(
            run.wait_time >= Duration::from_secs(1) && run.wait_time < Duration::from_secs(5),
            "{:?}",
            run.wait_time
        );
    }

    /// Builds a remote database at generation 1 and returns its base file
    /// and, with `with_frames`, the WAL frames of one more remote commit.
    fn legacy_remote_db(dir: &std::path::Path, with_frames: bool) -> (Vec<u8>, Vec<u8>) {
        let remote_path = dir.join("remote.db").to_str().unwrap().to_string();
        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
        let remote_db =
            turso_core::Database::open_file(io.clone(), &remote_path, Arc::new(SqliteDialect))
                .unwrap();
        let remote_conn = remote_db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        remote_conn.wal_auto_actions_disable();
        remote_conn
            .execute("CREATE TABLE items(id INTEGER PRIMARY KEY, value TEXT)")
            .unwrap();
        remote_conn
            .execute("INSERT INTO items VALUES (1, 'base')")
            .unwrap();
        remote_conn
            .checkpoint(turso_core::CheckpointMode::Truncate {
                upper_bound_inclusive: None,
            })
            .unwrap();
        let base = std::fs::read(&remote_path).unwrap();
        let frames = if with_frames {
            remote_conn
                .execute("INSERT INTO items VALUES (2, 'remote')")
                .unwrap();
            let wal = std::fs::read(format!("{remote_path}-wal")).unwrap();
            wal[32..].to_vec()
        } else {
            Vec::new()
        };
        assert_eq!(frames.len() % super::WAL_FRAME_SIZE, 0);
        assert_eq!(frames.is_empty(), !with_frames);
        assert!(frames.len() / super::WAL_FRAME_SIZE < 100);
        (base, frames)
    }

    /// The legacy server's reply when the replica asks for frames past
    /// `max_frame_no` of generation 1.
    fn legacy_checkpoint_needed(max_frame_no: u64) -> EmptyCompletion<u8> {
        EmptyCompletion::with_status(
            400,
            serde_json::to_vec(&serde_json::json!({
                "status": "checkpoint_needed",
                "generation": 1,
                "max_frame_no": max_frame_no,
            }))
            .unwrap(),
        )
    }

    fn check_legacy_replica_pull(with_frames: bool) {
        for hint in [
            DatabaseSyncEngineProtocolVersion::V1,
            DatabaseSyncEngineProtocolVersion::Legacy,
        ] {
            for remote_protocol in [RemotePullProtocol::Pages, RemotePullProtocol::Unknown] {
                let dir = tempfile::tempdir().unwrap();
                let main_path = dir.path().join("replica.db").to_str().unwrap().to_string();
                let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
                let (base, frames) = legacy_remote_db(dir.path(), with_frames);
                let frame_count = frames.len() as u64 / super::WAL_FRAME_SIZE as u64;
                let checkpoint_needed = || legacy_checkpoint_needed(frame_count);
                let response = if with_frames {
                    EmptyCompletion::with_data(frames)
                } else {
                    checkpoint_needed()
                };
                let sync_io = Arc::new(QueuedSyncEngineIo {
                    responses: Mutex::new(
                        [
                            EmptyCompletion::with_data(encoded_page_stream_response(
                                &base,
                                "base",
                                PullUpdatesProtocol::Pages,
                            )),
                            response,
                            checkpoint_needed(),
                        ]
                        .into(),
                    ),
                    requests: Mutex::new(Vec::new()),
                });
                let mut opts = default_test_opts();
                opts.remote_url = Some("https://example.com".into());
                opts.bootstrap_if_empty = true;
                opts.logical_mvcc_pull = None;
                opts.wal_pull_batch_size = 100;
                // One request per pull: no client poll on an empty legacy pull.
                opts.long_poll_timeout = None;
                let expected_revision = DatabasePullRevision::Legacy {
                    generation: 1,
                    synced_frame_no: Some(frame_count),
                };
                let mut gen = genawaiter::sync::Gen::new({
                    let io = io.clone();
                    let sync_io = sync_io.clone();
                    let main_path = main_path.clone();
                    move |coro| async move {
                        let coro: Coro<()> = coro.into();
                        let stats = SyncEngineIoStats::new(sync_io.clone());
                        let engine = DatabaseSyncEngine::create_db(
                            &coro,
                            io.clone(),
                            stats.clone(),
                            &main_path,
                            opts.clone(),
                        )
                        .await?;
                        // Model an existing plaintext replica with legacy progress on disk.
                        engine
                            .update_meta(&coro, |meta| {
                                meta.synced_revision = Some(DatabasePullRevision::Legacy {
                                    generation: 1,
                                    synced_frame_no: Some(0),
                                });
                                meta.remote_pull_protocol = remote_protocol;
                            })
                            .await?;
                        let conn = engine.connect_rw(&coro).await?;
                        conn.execute("INSERT INTO items VALUES (3, 'local')")?;
                        drop(conn);
                        drop(engine);

                        opts.protocol_version_hint = hint;
                        let engine = DatabaseSyncEngine::create_db(
                            &coro,
                            io.clone(),
                            stats.clone(),
                            &main_path,
                            opts.clone(),
                        )
                        .await?;
                        let changes = engine.wait_changes_from_remote(&coro).await?;
                        assert_eq!(changes.stream_kind, DbChangesStreamKind::LegacyPages);
                        assert_eq!(changes.is_empty(), !with_frames);
                        engine.apply_changes_from_remote(&coro, changes).await?;
                        assert_eq!(
                            engine.meta().synced_revision,
                            Some(expected_revision.clone())
                        );
                        assert!(engine.meta().last_pull_unix_time.is_some());
                        drop(engine);

                        // Reopening must resume from the saved legacy frame number.
                        let engine =
                            DatabaseSyncEngine::create_db(&coro, io, stats, &main_path, opts)
                                .await?;
                        assert_eq!(
                            engine.meta().synced_revision,
                            Some(expected_revision.clone())
                        );
                        engine.pull_changes_from_remote(&coro).await?;
                        assert_eq!(engine.meta().synced_revision, Some(expected_revision));
                        let conn = engine.connect_rw(&coro).await?;
                        let mut stmt = conn.prepare("SELECT id, value FROM items ORDER BY id")?;
                        let mut rows = Vec::new();
                        while let Some(row) = run_stmt_once(&coro, &mut stmt).await? {
                            rows.push((row.get::<i64>(0)?, row.get::<String>(1)?));
                        }
                        let mut expected = vec![(1, "base".to_string())];
                        if with_frames {
                            expected.push((2, "remote".to_string()));
                        }
                        expected.push((3, "local".to_string()));
                        assert_eq!(rows, expected);
                        Result::Ok(())
                    }
                });
                loop {
                    match gen.resume_with(Ok(())) {
                        genawaiter::GeneratorState::Yielded(..) => io.step().unwrap(),
                        genawaiter::GeneratorState::Complete(result) => break result.unwrap(),
                    }
                }
                assert!(sync_io.responses.lock().unwrap().is_empty());
                let requests = sync_io.requests.lock().unwrap();
                assert_eq!(requests.len(), 3);
                assert_eq!(requests[0].1, "/pull-updates");
                assert_eq!((&*requests[1].0, &*requests[1].1), ("GET", "/sync/1/1/101"));
                assert_eq!(requests[2].0, "GET");
                assert_eq!(
                    requests[2].1,
                    format!("/sync/1/{}/{}", frame_count + 1, frame_count + 101)
                );
            }
        }
    }

    /// Forcing `logical_mvcc_pull: Some(true)` on a replica whose revision
    /// came from the legacy wire protocol is a misconfiguration: the server
    /// cannot resume an MVCC logical stream from a legacy revision.
    #[test]
    fn forced_logical_pull_on_legacy_revision_replica_is_rejected() {
        let temp_file = NamedTempFile::new().unwrap();
        let main_path = temp_file.path().to_str().unwrap().to_string();
        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
        let main_db =
            turso_core::Database::open_file(io.clone(), &main_path, Arc::new(SqliteDialect))
                .unwrap();

        let meta = DatabaseMetadata {
            version: DATABASE_METADATA_VERSION.to_string(),
            client_unique_id: "legacy-client".to_string(),
            synced_revision: Some(DatabasePullRevision::Legacy {
                generation: 3,
                synced_frame_no: Some(17),
            }),
            revert_since_wal_salt: None,
            revert_since_wal_watermark: 0,
            last_pull_unix_time: None,
            last_push_unix_time: None,
            last_pushed_pull_gen_hint: 0,
            last_pushed_change_id_hint: 0,
            last_pushed_replay_floor_change_id_hint: 0,
            partial_bootstrap_server_revision: None,
            fresh_bootstrap_pending_cdc_ack: false,
            fresh_bootstrap_catch_up_pending: false,
            remote_pull_protocol: RemotePullProtocol::Pages,
            logical_table_names_by_stable_id: Default::default(),
            saved_configuration: Some(DatabaseSavedConfiguration {
                remote_url: Some("https://example.com".to_string()),
                partial_sync_prefetch: None,
                partial_sync_segment_size: None,
            }),
        };
        std::fs::write(create_meta_path(&main_path), meta.dump().unwrap()).unwrap();

        let sync_stats = SyncEngineIoStats::new(Arc::new(NoopSyncEngineIo));
        let mut opts = default_test_opts();
        opts.remote_url = Some("https://example.com".to_string());
        opts.logical_mvcc_pull = Some(true);

        let mut gen = genawaiter::sync::Gen::new({
            let io = io.clone();
            let main_db = main_db.clone();
            move |coro| async move {
                let coro: Coro<()> = coro.into();
                let engine =
                    DatabaseSyncEngine::open_db(&coro, io, sync_stats, main_db, opts).await?;
                let err = engine.wait_changes_from_remote(&coro).await.unwrap_err();
                assert!(format!("{err:#}").contains("legacy protocol"), "{err:#}");
                Result::Ok(())
            }
        });
        loop {
            match gen.resume_with(Ok(())) {
                genawaiter::GeneratorState::Yielded(..) => io.step().unwrap(),
                genawaiter::GeneratorState::Complete(result) => break result.unwrap(),
            }
        }
    }

    /// A database file that lived outside the sync engine has rows without
    /// CDC provenance; replace-base replay would silently drop them, so the
    /// MVCC conversion must refuse instead.
    #[test]
    fn first_contact_mvcc_conversion_rejects_local_data_without_cdc_history() {
        let main_file = NamedTempFile::new().unwrap();
        let main_path = main_file.path().to_str().unwrap().to_string();

        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
        let foreign_db =
            turso_core::Database::open_file(io.clone(), &main_path, Arc::new(SqliteDialect))
                .unwrap();
        let foreign_conn = foreign_db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        foreign_conn
            .execute("CREATE TABLE orphaned(id INTEGER PRIMARY KEY)")
            .unwrap();
        foreign_conn
            .execute("INSERT INTO orphaned VALUES (1)")
            .unwrap();
        drop(foreign_conn);
        drop(foreign_db);

        let sync_engine_io = SyncEngineIoStats::new(Arc::new(NoopSyncEngineIo));
        let mut opts = default_test_opts();
        opts.remote_url = Some("https://example.com".to_string());
        opts.bootstrap_if_empty = false;
        opts.logical_mvcc_pull = None;

        let mut gen = genawaiter::sync::Gen::new({
            let io = io.clone();
            let main_path = main_path.clone();
            move |coro| async move {
                let coro: Coro<()> = coro.into();
                let engine = DatabaseSyncEngine::create_db(
                    &coro,
                    io.clone(),
                    sync_engine_io.clone(),
                    &main_path,
                    opts,
                )
                .await
                .map_err(|error| {
                    Error::DatabaseSyncEngineError(format!("test create_db failed: {error}"))
                })?;
                let err = engine
                    .ensure_local_mvcc_journal_mode(&coro)
                    .await
                    .unwrap_err();
                assert!(
                    format!("{err:#}").contains("without CDC history"),
                    "{err:#}"
                );
                Result::Ok(())
            }
        });

        loop {
            match gen.resume_with(Ok(())) {
                genawaiter::GeneratorState::Yielded(..) => io.step().unwrap(),
                genawaiter::GeneratorState::Complete(result) => break result.unwrap(),
            }
        }
    }
    /// Bootstraps a replica from a canned page stream, makes one local write,
    /// then checkpoints twice: the first checkpoint folds the WAL frames and
    /// truncates the WAL file to zero, the second one runs with an empty WAL.
    fn bootstrap_and_checkpoint_twice(
        io: Arc<dyn turso_core::IO>,
        partial_sync_opts: Option<PartialSyncOpts>,
        db_name: &str,
    ) -> Result<()> {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let main_path = temp_dir.path().join(db_name).to_string_lossy().to_string();
        let remote_path = temp_dir
            .path()
            .join("remote.db")
            .to_string_lossy()
            .to_string();

        let platform_io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
        let remote_db = turso_core::Database::open_file(
            platform_io.clone(),
            &remote_path,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let remote_conn = remote_db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        remote_conn
            .execute("CREATE TABLE items(id INTEGER PRIMARY KEY, value TEXT)")
            .unwrap();
        remote_conn
            .execute("INSERT INTO items VALUES (1, 'remote-a')")
            .unwrap();
        let remote_wal_state = remote_conn.wal_state().unwrap();
        remote_conn
            .checkpoint(turso_core::CheckpointMode::Truncate {
                upper_bound_inclusive: Some(remote_wal_state.max_frame),
            })
            .unwrap();
        drop(remote_conn);
        drop(remote_db);
        let remote_bytes = std::fs::read(&remote_path).unwrap();
        assert!(!remote_bytes.is_empty());

        let bootstrap_response =
            encoded_page_stream_response(&remote_bytes, "g1:o0", PullUpdatesProtocol::Pages);
        let sync_io = Arc::new(QueuedSyncEngineIo {
            responses: Mutex::new([EmptyCompletion::with_data(bootstrap_response)].into()),
            requests: Mutex::new(Vec::new()),
        });
        let sync_engine_io = SyncEngineIoStats::new(sync_io);

        let mut opts = default_test_opts();
        opts.remote_url = Some("https://example.com".to_string());
        opts.bootstrap_if_empty = true;
        opts.logical_mvcc_pull = Some(false);
        opts.partial_sync_opts = partial_sync_opts;

        let main_wal_path = create_main_db_wal_path(&main_path);
        let mut gen = genawaiter::sync::Gen::new({
            let io = io.clone();
            move |coro| async move {
                let coro: Coro<()> = coro.into();
                let engine = DatabaseSyncEngine::create_db(
                    &coro,
                    io.clone(),
                    sync_engine_io.clone(),
                    &main_path,
                    opts,
                )
                .await?;

                let conn = engine.connect_rw(&coro).await?;
                conn.execute("INSERT INTO items VALUES (2, 'local-b')")?;
                drop(conn);

                assert!(
                    std::fs::metadata(&main_wal_path).unwrap().len() > 0,
                    "local write must leave frames in the main WAL"
                );
                engine.checkpoint(&coro).await?;
                assert_eq!(
                    std::fs::metadata(&main_wal_path).unwrap().len(),
                    0,
                    "TRUNCATE checkpoint must leave an empty main WAL file"
                );

                engine.checkpoint(&coro).await
            }
        });

        loop {
            match gen.resume_with(Ok(())) {
                genawaiter::GeneratorState::Yielded(..) => io.step().unwrap(),
                genawaiter::GeneratorState::Complete(result) => break result,
            }
        }
    }

    /// Reported bug: on a partial-sync database `checkpoint()` succeeds while
    /// the main WAL holds frames, and then fails with
    /// `I/O error (pread): unexpected end of file` on every checkpoint that
    /// runs while the WAL is empty. Linux-only, because `SparseLinuxIo` is.
    #[test]
    #[cfg(target_os = "linux")]
    fn partial_sync_checkpoint_succeeds_when_main_wal_is_empty() {
        let io: Arc<dyn turso_core::IO> = Arc::new(crate::sparse_io::SparseLinuxIo::new().unwrap());
        // A prefix covering the whole remote database leaves no holes, so the
        // failure does not depend on any page being unmaterialized.
        let result = bootstrap_and_checkpoint_twice(
            io,
            Some(PartialSyncOpts {
                bootstrap_strategy: Some(crate::types::PartialBootstrapStrategy::Prefix {
                    length: usize::MAX / 2,
                }),
                segment_size: 128 * 1024,
                prefetch: false,
            }),
            "partial.db",
        );
        assert!(
            result.is_ok(),
            "checkpoint on an empty WAL must not fail: {:?}",
            result.err()
        );
    }

    /// Control for [`partial_sync_checkpoint_succeeds_when_main_wal_is_empty`]:
    /// the very same sequence over a full-sync replica, which always worked
    /// because `PlatformIO` reports a short read at end of file.
    #[test]
    fn full_sync_checkpoint_succeeds_when_main_wal_is_empty() {
        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
        let result = bootstrap_and_checkpoint_twice(io, None, "full.db");
        assert!(result.is_ok(), "{:?}", result.err());
    }

    /// A checkpoint first copies the synced main WAL frames into the DB file
    /// with a PASSIVE checkpoint, then writes the revert WAL relative to that
    /// file. A read transaction that started before a pull stops the PASSIVE
    /// checkpoint before the pulled frames. Before the fix, the checkpoint went
    /// on anyway and read the schema of the revert database from pages past
    /// the end of the DB file ("short read on page N"). The checkpoint must
    /// fail with Busy until the reader is done.
    #[test]
    fn checkpoint_is_busy_while_a_reader_is_older_than_the_pulled_frames() {
        // Enough tables that sqlite_schema no longer fits in page 1. Its new
        // pages are then past the end of the reader's version of the DB file.
        let mut second_pull = (0..64)
            .map(|i| {
                format!("CREATE TABLE table_with_a_long_name_that_fills_the_schema_{i}(key, value)")
            })
            .collect::<Vec<_>>();
        second_pull.push("INSERT INTO t VALUES (2, randomblob(16 * 4096))".to_string());
        let responses = page_pull_responses(&remote_db_versions(&[
            vec!["CREATE TABLE t(x INTEGER PRIMARY KEY, y BLOB)".to_string()],
            vec!["INSERT INTO t VALUES (1, randomblob(4096))".to_string()],
            second_pull,
            vec!["INSERT INTO t VALUES (4, randomblob(4096))".to_string()],
        ]));
        let (io, sync_engine_io, main_path, opts, _temp_dir) = replica_setup(responses);

        let mut gen = genawaiter::sync::Gen::new({
            let io = io.clone();
            move |coro| async move {
                let coro: Coro<()> = coro.into();
                let engine = DatabaseSyncEngine::create_db(
                    &coro,
                    io.clone(),
                    sync_engine_io,
                    &main_path,
                    opts,
                )
                .await?;
                pull(&coro, &engine).await?;
                let reader = engine.connect_rw(&coro).await?;
                reader.execute("BEGIN")?;
                assert_eq!(
                    select_x_and_length_of_y(&coro, &reader).await?,
                    vec![(1, 4096)]
                );

                pull(&coro, &engine).await?;
                let writer = engine.connect_rw(&coro).await?;
                writer.execute("INSERT INTO t VALUES (3, randomblob(8 * 4096))")?;

                let result = engine.checkpoint(&coro).await;
                assert!(
                    matches!(result, Err(Error::TursoError(turso_core::LimboError::Busy))),
                    "checkpoint must wait for the reader: {result:?}"
                );
                assert_eq!(
                    select_x_and_length_of_y(&coro, &reader).await?,
                    vec![(1, 4096)]
                );
                reader.execute("COMMIT")?;
                engine.checkpoint(&coro).await?;

                // This pull reverts the local insert with the revert WAL that
                // the checkpoint wrote, then replays it on the remote changes.
                pull(&coro, &engine).await?;
                assert_eq!(
                    select_x_and_length_of_y(&coro, &writer).await?,
                    vec![(1, 4096), (2, 16 * 4096), (3, 8 * 4096), (4, 4096)]
                );
                assert_integrity_check_ok(&coro, &writer).await
            }
        });
        loop {
            match gen.resume_with(Ok(())) {
                genawaiter::GeneratorState::Yielded(..) => io.step().unwrap(),
                genawaiter::GeneratorState::Complete(result) => break result.unwrap(),
            }
        }
    }

    /// Same race as
    /// [`checkpoint_is_busy_while_a_reader_is_older_than_the_pulled_frames`],
    /// but the schema fits in page 1, so the checkpoint never reads a missing
    /// page. Before the fix, the checkpoint then returned Busy only from its
    /// final TRUNCATE step, after it had already written a revert WAL that
    /// missed the pulled pages. The pull after the next checkpoint reverted
    /// the local inserts with that revert WAL and broke the index b-tree.
    #[test]
    fn pull_after_checkpoint_blocked_by_a_reader_keeps_the_index_valid() {
        // Long index keys give the index several levels of interior pages, all
        // past the end of the reader's version of the DB file.
        let mut second_pull = vec![
            "CREATE TABLE u(x INTEGER PRIMARY KEY, y TEXT)".to_string(),
            "CREATE INDEX u_y ON u(y)".to_string(),
        ];
        for i in 0..300 {
            second_pull.push(format!(
                "INSERT INTO u VALUES ({i}, printf('%0900d', {i} * 2))"
            ));
        }
        let responses = page_pull_responses(&remote_db_versions(&[
            vec!["CREATE TABLE t(x INTEGER PRIMARY KEY, y BLOB)".to_string()],
            vec!["INSERT INTO t VALUES (1, randomblob(4096))".to_string()],
            second_pull,
            vec!["INSERT INTO t VALUES (2, randomblob(4096))".to_string()],
        ]));
        let (io, sync_engine_io, main_path, opts, _temp_dir) = replica_setup(responses);

        let mut gen = genawaiter::sync::Gen::new({
            let io = io.clone();
            move |coro| async move {
                let coro: Coro<()> = coro.into();
                let engine = DatabaseSyncEngine::create_db(
                    &coro,
                    io.clone(),
                    sync_engine_io,
                    &main_path,
                    opts,
                )
                .await?;
                pull(&coro, &engine).await?;
                let reader = engine.connect_rw(&coro).await?;
                reader.execute("BEGIN")?;
                assert_eq!(
                    select_x_and_length_of_y(&coro, &reader).await?,
                    vec![(1, 4096)]
                );

                pull(&coro, &engine).await?;
                // Keys between the remote ones split index pages all over the
                // b-tree.
                let writer = engine.connect_rw(&coro).await?;
                for i in 0..300 {
                    writer.execute(format!(
                        "INSERT INTO u VALUES ({}, printf('%0900d', {i} * 2 + 1))",
                        1000 + i
                    ))?;
                }

                let result = engine.checkpoint(&coro).await;
                assert!(
                    matches!(result, Err(Error::TursoError(turso_core::LimboError::Busy))),
                    "checkpoint must wait for the reader: {result:?}"
                );
                reader.execute("COMMIT")?;
                engine.checkpoint(&coro).await?;

                pull(&coro, &engine).await?;
                let expected_sum = (0..300).sum::<i64>() + (1000..1300).sum::<i64>();
                let mut stmt = writer.prepare("SELECT COUNT(*), SUM(x) FROM u")?;
                let row = run_stmt_once(&coro, &mut stmt).await?.unwrap();
                assert_eq!(
                    (row.get::<i64>(0)?, row.get::<i64>(1)?),
                    (600, expected_sum)
                );
                let mut stmt =
                    writer.prepare("SELECT COUNT(*) FROM u INDEXED BY u_y WHERE y > ''")?;
                let row = run_stmt_once(&coro, &mut stmt).await?.unwrap();
                assert_eq!(row.get::<i64>(0)?, 600);
                drop(stmt);
                assert_integrity_check_ok(&coro, &writer).await
            }
        });
        loop {
            match gen.resume_with(Ok(())) {
                genawaiter::GeneratorState::Yielded(..) => io.step().unwrap(),
                genawaiter::GeneratorState::Complete(result) => break result.unwrap(),
            }
        }
    }

    /// A sync checkpoint ends with a TRUNCATE checkpoint, so the next one can start with
    /// an empty WAL file. A local write that runs while that checkpoint waits for its first
    /// read starts a new WAL. Before the fix, the checkpoint read the WAL salt before that
    /// write and stored no salt with a watermark that counted the new frames. Its TRUNCATE
    /// checkpoint then emptied the WAL, and every later checkpoint failed with "unable to
    /// checkpoint synced portion of WAL".
    #[test]
    fn checkpoint_after_local_write_into_empty_wal_during_checkpoint() {
        let responses = page_pull_responses(&remote_db_versions(&[
            vec!["CREATE TABLE t(x INTEGER PRIMARY KEY, y BLOB)".to_string()],
            vec!["INSERT INTO t VALUES (3, randomblob(4096))".to_string()],
        ]));
        let (_, sync_engine_io, main_path, opts, _temp_dir) = replica_setup(responses);
        // MemoryYieldIO makes every read yield, so the test can write between two steps
        // of the checkpoint.
        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::MemoryYieldIO::new());
        let writer = Arc::new(Mutex::new(None::<Arc<turso_core::Connection>>));

        let mut gen = genawaiter::sync::Gen::new({
            let io = io.clone();
            let writer = writer.clone();
            move |coro| async move {
                let coro: Coro<()> = coro.into();
                let engine = DatabaseSyncEngine::create_db(
                    &coro,
                    io.clone(),
                    sync_engine_io,
                    &main_path,
                    opts,
                )
                .await?;
                let conn = engine.connect_rw(&coro).await?;
                conn.execute("INSERT INTO t VALUES (1, randomblob(4096))")?;
                engine.checkpoint(&coro).await?;

                *writer.lock().unwrap() = Some(conn.clone());
                engine.checkpoint(&coro).await?;
                assert!(writer.lock().unwrap().is_none());
                engine.checkpoint(&coro).await?;

                // The pull reverts the local inserts with the revert WAL that the
                // checkpoints wrote, then replays them on the remote changes.
                pull(&coro, &engine).await?;
                assert_eq!(
                    select_x_and_length_of_y(&coro, &conn).await?,
                    vec![(1, 4096), (2, 4096), (3, 4096)]
                );
                assert_integrity_check_ok(&coro, &conn).await
            }
        });
        loop {
            match gen.resume_with(Ok(())) {
                genawaiter::GeneratorState::Yielded(..) => {
                    if let Some(conn) = writer.lock().unwrap().take() {
                        conn.execute("INSERT INTO t VALUES (2, randomblob(4096))")
                            .unwrap();
                    }
                    io.step().unwrap()
                }
                genawaiter::GeneratorState::Complete(result) => break result.unwrap(),
            }
        }
    }

    /// Runs each batch of SQL on a fresh database and returns the database
    /// file after each batch.
    fn remote_db_versions(batches: &[Vec<String>]) -> Vec<Vec<u8>> {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let path = temp_dir
            .path()
            .join("remote.db")
            .to_string_lossy()
            .to_string();
        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
        let db = turso_core::Database::open_file(io, &path, Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        batches
            .iter()
            .map(|batch| {
                for sql in batch {
                    conn.execute(sql).unwrap();
                }
                let max_frame = conn.wal_state().unwrap().max_frame;
                conn.checkpoint(turso_core::CheckpointMode::Truncate {
                    upper_bound_inclusive: Some(max_frame),
                })
                .unwrap();
                std::fs::read(&path).unwrap()
            })
            .collect()
    }

    /// Server responses for a bootstrap from the first version and one pull
    /// per later version. Like the server, a pull sends only the pages that
    /// changed since the previous version.
    fn page_pull_responses(versions: &[Vec<u8>]) -> Vec<Vec<u8>> {
        let mut responses = vec![encoded_page_stream_response(
            &versions[0],
            "g1:o0",
            PullUpdatesProtocol::Pages,
        )];
        for (i, pair) in versions.windows(2).enumerate() {
            let (old_db, new_db) = (&pair[0], &pair[1]);
            let header = PullUpdatesRespProtoBody {
                server_revision: format!("g1:o{}", i + 1),
                db_size: (new_db.len() / super::PAGE_SIZE) as u64,
                raw_encoding: Some(PageSetRawEncodingProto {}),
                zstd_encoding: None,
                stream_kind: PullUpdatesStreamKind::Pages as i32,
                apply_mode: PullUpdatesApplyMode::Incremental as i32,
                mvcc_log: None,
                protocol: PullUpdatesProtocol::Pages as i32,
            };
            let mut response = header.encode_length_delimited_to_vec();
            for (page_idx, page) in new_db.chunks_exact(super::PAGE_SIZE).enumerate() {
                let offset = page_idx * super::PAGE_SIZE;
                if old_db.get(offset..offset + super::PAGE_SIZE) == Some(page) {
                    continue;
                }
                let page_data = PageData {
                    page_id: page_idx as u64,
                    encoded_page: Bytes::copy_from_slice(page),
                };
                response.extend_from_slice(&page_data.encode_length_delimited_to_vec());
            }
            responses.push(response);
        }
        responses
    }

    #[allow(clippy::type_complexity)]
    fn replica_setup(
        responses: Vec<Vec<u8>>,
    ) -> (
        Arc<dyn turso_core::IO>,
        SyncEngineIoStats<QueuedSyncEngineIo>,
        String,
        DatabaseSyncEngineOpts,
        tempfile::TempDir,
    ) {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let main_path = temp_dir
            .path()
            .join("local.db")
            .to_string_lossy()
            .to_string();
        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
        let sync_io = Arc::new(QueuedSyncEngineIo {
            responses: Mutex::new(
                responses
                    .into_iter()
                    .map(EmptyCompletion::with_data)
                    .collect(),
            ),
            requests: Mutex::new(Vec::new()),
        });
        let mut opts = default_test_opts();
        opts.remote_url = Some("https://example.com".to_string());
        opts.bootstrap_if_empty = true;
        opts.logical_mvcc_pull = Some(false);
        (
            io,
            SyncEngineIoStats::new(sync_io),
            main_path,
            opts,
            temp_dir,
        )
    }

    async fn pull(coro: &Coro<()>, engine: &DatabaseSyncEngine<QueuedSyncEngineIo>) -> Result<()> {
        let changes = engine.wait_changes_from_remote(coro).await?;
        engine.apply_changes_from_remote(coro, changes).await
    }

    async fn select_x_and_length_of_y(
        coro: &Coro<()>,
        conn: &Arc<turso_core::Connection>,
    ) -> Result<Vec<(i64, i64)>> {
        let mut stmt = conn.prepare("SELECT x, length(y) FROM t")?;
        let mut rows = Vec::new();
        while let Some(row) = run_stmt_once(coro, &mut stmt).await? {
            rows.push((row.get::<i64>(0)?, row.get::<i64>(1)?));
        }
        Ok(rows)
    }

    async fn assert_integrity_check_ok(
        coro: &Coro<()>,
        conn: &Arc<turso_core::Connection>,
    ) -> Result<()> {
        let mut stmt = conn.prepare("PRAGMA integrity_check")?;
        let row = run_stmt_once(coro, &mut stmt)
            .await?
            .map(|row| row.get_values().cloned().collect::<Vec<_>>());
        assert_eq!(
            row,
            Some(vec![turso_core::Value::Text(turso_core::types::Text::new(
                "ok".to_string()
            ))])
        );
        Ok(())
    }

    /// `read_wal_salt` is the first read `checkpoint()` performs, and it is
    /// written for a WAL file that may be shorter than one header: a short
    /// read means "no salt". Every IO backend must report that short read
    /// rather than an error, otherwise partial sync (the only user of
    /// `SparseLinuxIo`) cannot checkpoint an empty WAL. Linux-only, because
    /// `SparseLinuxIo` is.
    #[test]
    #[cfg(target_os = "linux")]
    fn read_wal_salt_of_empty_wal_file_is_none_on_every_io() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let wal_path = temp_dir
            .path()
            .join("empty.db-wal")
            .to_string_lossy()
            .to_string();
        std::fs::write(&wal_path, []).unwrap();

        let platform_io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
        let sparse_io: Arc<dyn turso_core::IO> =
            Arc::new(crate::sparse_io::SparseLinuxIo::new().unwrap());

        for (name, io) in [("PlatformIO", platform_io), ("SparseLinuxIo", sparse_io)] {
            let mut gen = genawaiter::sync::Gen::new({
                let io = io.clone();
                let wal_path = wal_path.clone();
                move |coro| async move {
                    let coro: Coro<()> = coro.into();
                    let wal = io.try_open(&wal_path)?.expect("wal file exists");
                    super::read_wal_salt(&coro, &wal).await
                }
            });
            let result = loop {
                match gen.resume_with(Ok(())) {
                    genawaiter::GeneratorState::Yielded(..) => io.step().unwrap(),
                    genawaiter::GeneratorState::Complete(result) => break result,
                }
            };
            assert!(matches!(result, Ok(None)), "{name}: {result:?}");
        }
    }
}
