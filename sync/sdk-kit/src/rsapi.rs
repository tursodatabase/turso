use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

use parking_lot::Mutex;
use turso_core::{MemoryIO, IO};
use turso_sdk_kit::rsapi::{str_from_c_str, SyncBusyGate, SyncBusyGuard, TursoError};
use turso_sync_engine::{
    database_sync_engine::{self, DatabaseSyncEngine},
    database_sync_engine_io::SyncEngineIo,
    database_sync_operations::SyncEngineIoStats,
    types::SyncEngineIoResult,
};

use crate::{
    capi,
    sync_engine_io::{self, SyncEngineIoQueue},
    turso_async_operation::{TursoAsyncOperationResult, TursoDatabaseAsyncOperation},
};

#[derive(Clone)]
pub struct TursoDatabaseSyncConfig {
    /// Shared native cipher for local and cloud encryption.
    pub cipher: Option<String>,
    pub remote_url: Option<String>,
    pub path: String,
    pub client_name: String,
    pub long_poll_timeout_ms: Option<u32>,
    pub bootstrap_if_empty: bool,
    pub reserved_bytes: Option<usize>,
    pub partial_sync_opts: Option<turso_sync_engine::types::PartialSyncOpts>,
    /// Base64-encoded encryption key for the Turso Cloud encrypted database.
    pub remote_encryption_key: Option<String>,
    /// Optional cap on the number of CDC operations bundled into a single
    /// push batch. `None` => send everything in one batch. When set, the push
    /// is split on transaction boundaries once the batch has accumulated at
    /// least this many operations.
    pub push_operations_threshold: Option<usize>,
    /// Optional hint, in bytes, that splits the bootstrap download into
    /// multiple `/pull-updates` HTTP requests of >= this many bytes each.
    /// `None` => single-request bootstrap. No-op when partial-sync uses the
    /// query bootstrap strategy.
    pub pull_bytes_threshold: Option<usize>,
    /// Maximum number of bootstrap chunk requests in flight when
    /// `pull_bytes_threshold` splits the bootstrap. `None` => 1.
    pub pull_parallel_requests: Option<usize>,
    /// Sync-protocol override for incremental V1 pulls. `None` (default)
    /// auto-detects the remote protocol from the first pull-updates response
    /// and persists it in the sync metadata; `Some(true)` forces MVCC
    /// logical-log streams; `Some(false)` forces page streams.
    pub logical_mvcc_pull: Option<bool>,
    /// How long the sync engine waits for a lock held by another connection (for example the
    /// app's write transaction) before failing with Busy, in milliseconds. `None` => 5000.
    pub busy_timeout_ms: Option<u32>,
}

pub type PartialSyncOpts = turso_sync_engine::types::PartialSyncOpts;
pub type PartialBootstrapStrategy = turso_sync_engine::types::PartialBootstrapStrategy;
pub type DatabaseSyncStats = turso_sync_engine::types::SyncEngineStats;

impl TursoDatabaseSyncConfig {
    /// helper method to restore [TursoDatabaseSyncConfig] instance from C representation
    /// this method is used in the capi wrappers
    ///
    /// # Safety
    /// [capi::c::turso_sync_database_config_t::path] field must be valid C-string pointer
    /// [capi::c::turso_sync_database_config_t::client_name] field must be valid C-string pointer
    /// [capi::c::turso_sync_database_config_t::partial_bootstrap_strategy_query] field must be valid C-string pointer or null
    pub unsafe fn from_capi(
        config: *const capi::c::turso_sync_database_config_t,
    ) -> Result<Self, turso_sdk_kit::rsapi::TursoError> {
        if config.is_null() {
            return Err(TursoError::Misuse(
                "config pointer must be not null".to_string(),
            ));
        }
        let config = *config;
        Ok(Self {
            cipher: if config.remote_encryption_cipher.is_null() {
                None
            } else {
                Some(str_from_c_str(config.remote_encryption_cipher)?.to_string())
            },
            path: str_from_c_str(config.path)?.to_string(),
            remote_url: if config.remote_url.is_null() {
                None
            } else {
                Some(str_from_c_str(config.remote_url)?.to_string())
            },
            client_name: str_from_c_str(config.client_name)?.to_string(),
            long_poll_timeout_ms: if config.long_poll_timeout_ms == 0 {
                None
            } else {
                Some(config.long_poll_timeout_ms as u32)
            },
            bootstrap_if_empty: config.bootstrap_if_empty,
            reserved_bytes: if config.reserved_bytes == 0 {
                None
            } else {
                Some(config.reserved_bytes as usize)
            },
            partial_sync_opts: if config.partial_bootstrap_strategy_prefix != 0 {
                Some(turso_sync_engine::types::PartialSyncOpts {
                    bootstrap_strategy: Some(
                        turso_sync_engine::types::PartialBootstrapStrategy::Prefix {
                            length: config.partial_bootstrap_strategy_prefix as usize,
                        },
                    ),
                    segment_size: config.partial_bootstrap_segment_size,
                    prefetch: config.partial_bootstrap_prefetch,
                })
            } else if !config.partial_bootstrap_strategy_query.is_null() {
                let query = str_from_c_str(config.partial_bootstrap_strategy_query)?;
                Some(turso_sync_engine::types::PartialSyncOpts {
                    bootstrap_strategy: Some(
                        turso_sync_engine::types::PartialBootstrapStrategy::Query {
                            query: query.to_string(),
                        },
                    ),
                    segment_size: config.partial_bootstrap_segment_size,
                    prefetch: config.partial_bootstrap_prefetch,
                })
            } else {
                None
            },
            remote_encryption_key: if config.remote_encryption_key.is_null() {
                None
            } else {
                Some(str_from_c_str(config.remote_encryption_key)?.to_string())
            },
            push_operations_threshold: if config.push_operations_threshold == 0 {
                None
            } else {
                Some(config.push_operations_threshold)
            },
            pull_bytes_threshold: if config.pull_bytes_threshold == 0 {
                None
            } else {
                Some(config.pull_bytes_threshold)
            },
            pull_parallel_requests: None,
            // The C ABI has no tri-state: `true` forces MVCC logical pulls,
            // `false` means auto-detect (which behaves identically to page
            // pulls against page-protocol remotes).
            logical_mvcc_pull: if config.logical_mvcc_pull {
                Some(true)
            } else {
                None
            },
            busy_timeout_ms: None,
        })
    }
}

pub struct TursoDatabaseSyncChanges {
    changes: turso_sync_engine::types::DbChangesStatus,
}

impl TursoDatabaseSyncChanges {
    pub fn empty(&self) -> bool {
        self.changes.is_empty()
    }
    pub fn to_capi(self: Box<Self>) -> *mut capi::c::turso_sync_changes_t {
        Box::into_raw(self) as *mut capi::c::turso_sync_changes_t
    }
    /// helper method to restore [TursoDatabaseSyncChanges] ref from C raw container
    /// this method is used in the capi wrappers
    ///
    /// # Safety
    /// value must be a pointer returned from [Self::to_capi] method
    pub unsafe fn ref_from_capi<'a>(
        value: *mut capi::c::turso_sync_changes_t,
    ) -> Result<&'a Self, TursoError> {
        if value.is_null() {
            Err(TursoError::Misuse("got null pointer".to_string()))
        } else {
            Ok(&*(value as *const Self))
        }
    }
    /// helper method to restore [TursoDatabaseSyncChanges] instance from C raw container
    /// this method is used in the capi wrappers
    ///
    /// # Safety
    /// value must be a pointer returned from [Self::to_capi] method
    pub unsafe fn box_from_capi(value: *const capi::c::turso_sync_changes_t) -> Box<Self> {
        Box::from_raw(value as *mut Self)
    }
}

type SharedSyncEngine<TBytes> = Arc<DatabaseSyncEngine<SyncEngineIoQueue<TBytes>>>;

pub struct TursoDatabaseSync<TBytes: AsRef<[u8]> + Send + Sync + 'static> {
    db_config: turso_sdk_kit::rsapi::TursoDatabaseConfig,
    sync_config: TursoDatabaseSyncConfig,
    sync_engine_opts: turso_sync_engine::database_sync_engine::DatabaseSyncEngineOpts,
    sync_engine_io_queue: SyncEngineIoStats<SyncEngineIoQueue<TBytes>>,
    sync_engine: Arc<Mutex<Option<SharedSyncEngine<TBytes>>>>,
    db_io: Option<Arc<dyn IO>>,
    sync_busy: Arc<SyncBusyGate>,
    operation_gate: Arc<SyncOperationGate>,
}

#[allow(unused_variables)]
fn persistent_io(partial: bool) -> Result<Arc<dyn IO>, turso_sync_engine::errors::Error> {
    #[cfg(target_os = "linux")]
    {
        if !partial {
            Ok(Arc::new(turso_core::PlatformIO::new().map_err(|e| {
                turso_sync_engine::errors::Error::DatabaseSyncEngineError(format!(
                    "Failed to create platform IO: {e}"
                ))
            })?))
        } else {
            use turso_sync_engine::sparse_io::SparseLinuxIo;

            Ok(Arc::new(SparseLinuxIo::new().map_err(|e| {
                turso_sync_engine::errors::Error::DatabaseSyncEngineError(format!(
                    "Failed to create sparse IO: {e}"
                ))
            })?))
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = partial;
        Ok(Arc::new(turso_core::PlatformIO::new().map_err(|e| {
            turso_sync_engine::errors::Error::DatabaseSyncEngineError(format!(
                "Failed to create platform IO: {e}"
            ))
        })?))
    }
}

/// Helper async function to open a TursoDatabase with proper IO yielding for large schemas
async fn open_turso_database_async<Ctx>(
    coro: &turso_sync_engine::types::Coro<Ctx>,
    main_db: &Arc<turso_sdk_kit::rsapi::TursoDatabase>,
) -> Result<Arc<turso_core::Database>, turso_sync_engine::errors::Error> {
    loop {
        match main_db.open().map_err(|e| {
            turso_sync_engine::errors::Error::DatabaseSyncEngineError(format!(
                "unable to open database file: {e}"
            ))
        })? {
            turso_core::IOResult::Done(()) => break,
            turso_core::IOResult::IO(io_completion) => {
                while !io_completion.finished() {
                    coro.yield_(SyncEngineIoResult::IO).await?;
                }
            }
        }
    }
    main_db.db_core().map_err(|e| {
        turso_sync_engine::errors::Error::DatabaseSyncEngineError(format!(
            "unable to get core database instance: {e}",
        ))
    })
}

impl<TBytes: AsRef<[u8]> + Send + Sync + 'static> TursoDatabaseSync<TBytes> {
    /// create database sync holder struct but do not initialize it yet
    /// this can be useful for some environments, where IO operations must be executed in certain fashion (and open do IO under the hood)
    pub fn new(
        db_config: turso_sdk_kit::rsapi::TursoDatabaseConfig,
        sync_config: TursoDatabaseSyncConfig,
    ) -> Result<Arc<Self>, turso_sdk_kit::rsapi::TursoError> {
        turso_sync_engine::sync_encryption::validate_experimental_opt_in(
            db_config.encryption.is_some(),
            db_config
                .experimental_features
                .as_deref()
                .unwrap_or_default()
                .split(',')
                .map(str::trim),
        )
        .map_err(|error| TursoError::Misuse(error.to_string()))?;
        // Mirror the database's experimental features onto the connections the
        // sync engine opens internally (e.g. the revert connection), so they
        // match the main database opened via TursoDatabase below.
        let db_opts = db_config.database_opts();
        let cloud_key = sync_config
            .remote_encryption_key
            .clone()
            .map(turso_sync_engine::types::Secret::new);
        let encryption = turso_sync_engine::sync_encryption::SyncEncryption::from_options(
            sync_config.cipher.as_deref(),
            db_config.encryption.as_ref(),
            cloud_key,
        )
        .map_err(|error| TursoError::Misuse(error.to_string()))?;
        let sync_engine_opts = turso_sync_engine::database_sync_engine::DatabaseSyncEngineOpts {
            encryption,
            remote_url: sync_config.remote_url.clone(),
            client_name: sync_config.client_name.clone(),
            tables_ignore: vec![],
            use_transform: false,
            wal_pull_batch_size: 0,
            long_poll_timeout: sync_config
                .long_poll_timeout_ms
                .map(|t| std::time::Duration::from_millis(t as u64)),
            protocol_version_hint: turso_sync_engine::types::DatabaseSyncEngineProtocolVersion::V1,
            bootstrap_if_empty: sync_config.bootstrap_if_empty,
            reserved_bytes: sync_config.reserved_bytes.unwrap_or(0),
            db_opts,
            partial_sync_opts: sync_config.partial_sync_opts.clone(),
            push_operations_threshold: sync_config.push_operations_threshold,
            pull_bytes_threshold: sync_config.pull_bytes_threshold,
            pull_parallel_requests: sync_config.pull_parallel_requests,
            logical_mvcc_pull: sync_config.logical_mvcc_pull,
            busy_timeout: sync_config.busy_timeout_ms.map_or(
                turso_sync_engine::database_sync_engine::DEFAULT_SYNC_BUSY_TIMEOUT,
                |ms| std::time::Duration::from_millis(ms as u64),
            ),
        };
        let is_memory = db_config.path == ":memory:";
        let local_crypto = sync_engine_opts
            .local_encryption_context()
            .map_err(|error| TursoError::Misuse(error.to_string()))?;
        if local_crypto.is_some() && db_config.page_codec.is_some() {
            return Err(TursoError::Misuse(
                "built-in encryption cannot be combined with an external page codec".into(),
            ));
        }
        let db_io: Option<Arc<dyn IO>> = if let Some(io) = &db_config.io {
            Some(io.clone())
        } else if is_memory {
            Some(Arc::new(MemoryIO::new()))
        } else if local_crypto.is_some() {
            Some(persistent_io(false).map_err(|error| TursoError::Misuse(error.to_string()))?)
        } else {
            // persitent IO initialized later in order to read metadata first and decide if we need partial DB IO
            None
        };
        let sync_engine_io_queue = SyncEngineIoStats::new(SyncEngineIoQueue::new());
        Ok(Arc::new(Self {
            db_config,
            sync_config,
            sync_engine_opts,
            sync_engine_io_queue,
            sync_engine: Arc::new(Mutex::new(None)),
            db_io,
            sync_busy: Arc::new(SyncBusyGate::default()),
            operation_gate: Arc::new(SyncOperationGate::default()),
        }))
    }
    /// open the database which must be created earlier (e.g. through [Self::init])
    pub fn open(&self) -> Box<TursoDatabaseAsyncOperation> {
        let io = self.db_io.clone();
        let sync_engine_io = self.sync_engine_io_queue.clone();
        let main_db_path = self.sync_config.path.clone();
        let db_config = self.db_config.clone();
        let sync_engine_opts = self.sync_engine_opts.clone();
        let sync_engine = self.sync_engine.clone();
        Box::new(TursoDatabaseAsyncOperation::new(Box::new(move |coro| {
            Box::pin(async move {
                let local_crypto = sync_engine_opts.local_encryption_context()?;
                let metadata =
                    database_sync_engine::DatabaseSyncEngine::read_db_meta_with_encryption(
                        &coro,
                        io.clone(),
                        sync_engine_io.clone(),
                        &main_db_path,
                        local_crypto.as_ref(),
                    )
                    .await?;
                let Some(metadata) = metadata else {
                    return Err(turso_sync_engine::errors::Error::DatabaseSyncEngineError(
                        "metadata not found".to_string(),
                    ));
                };
                let io = match io {
                    Some(io) => io,
                    None => persistent_io(metadata.partial_bootstrap_server_revision.is_some())?,
                };
                let db_file = database_sync_engine::DatabaseSyncEngine::init_db_storage(
                    io.clone(),
                    sync_engine_io.clone(),
                    &metadata,
                    &main_db_path,
                    sync_engine_opts.encryption.as_ref(),
                )?;
                let main_db = turso_sdk_kit::rsapi::TursoDatabase::new(
                    turso_sdk_kit::rsapi::TursoDatabaseConfig {
                        db_file: Some(db_file),
                        io: Some(io.clone()),
                        ..db_config
                    },
                );

                let main_db_core = open_turso_database_async(&coro, &main_db).await?;
                let sync_engine_opened = database_sync_engine::DatabaseSyncEngine::open_db(
                    &coro,
                    io,
                    sync_engine_io,
                    main_db_core,
                    sync_engine_opts,
                )
                .await?;
                *sync_engine.lock() = Some(Arc::new(sync_engine_opened));
                Ok(None)
            })
        })))
    }
    /// initialize and open the database
    pub fn create(&self) -> Box<TursoDatabaseAsyncOperation> {
        let io = self.db_io.clone();
        let sync_engine_io = self.sync_engine_io_queue.clone();
        let main_db_path = self.sync_config.path.clone();
        let db_config = self.db_config.clone();
        let sync_engine_opts = self.sync_engine_opts.clone();
        let sync_engine = self.sync_engine.clone();
        Box::new(TursoDatabaseAsyncOperation::new(Box::new(move |coro| {
            Box::pin(async move {
                let local_crypto = sync_engine_opts.local_encryption_context()?;
                let metadata =
                    database_sync_engine::DatabaseSyncEngine::read_db_meta_with_encryption(
                        &coro,
                        io.clone(),
                        sync_engine_io.clone(),
                        &main_db_path,
                        local_crypto.as_ref(),
                    )
                    .await?;
                let io = match io {
                    Some(io) => io,
                    None => persistent_io(if let Some(metadata) = &metadata {
                        metadata.partial_sync_opts().is_some()
                    } else {
                        sync_engine_opts.partial_sync_opts.is_some()
                    })?,
                };
                let metadata = database_sync_engine::DatabaseSyncEngine::bootstrap_db(
                    &coro,
                    io.clone(),
                    sync_engine_io.clone(),
                    &main_db_path,
                    &sync_engine_opts,
                    metadata,
                )
                .await?;
                let db_file = database_sync_engine::DatabaseSyncEngine::init_db_storage(
                    io.clone(),
                    sync_engine_io.clone(),
                    &metadata,
                    &main_db_path,
                    sync_engine_opts.encryption.as_ref(),
                )?;
                let main_db = turso_sdk_kit::rsapi::TursoDatabase::new(
                    turso_sdk_kit::rsapi::TursoDatabaseConfig {
                        db_file: Some(db_file),
                        io: Some(io.clone()),
                        ..db_config
                    },
                );

                let main_db_core = open_turso_database_async(&coro, &main_db).await?;
                let sync_engine_opened = database_sync_engine::DatabaseSyncEngine::open_db(
                    &coro,
                    io,
                    sync_engine_io,
                    main_db_core,
                    sync_engine_opts,
                )
                .await?;
                *sync_engine.lock() = Some(Arc::new(sync_engine_opened));
                Ok(None)
            })
        })))
    }

    /// create tursodb connection for already opened database (with [Self::open] or [Self::create] methods)
    pub fn connect(&self) -> Box<TursoDatabaseAsyncOperation> {
        let db_config = self.db_config.clone();
        let sync_engine = self.sync_engine.clone();
        let operation_gate = self.operation_gate.clone();
        let sync_busy = self.sync_busy.clone();
        Box::new(TursoDatabaseAsyncOperation::new(Box::new(move |coro| {
            Box::pin(async move {
                let (sync_engine, _operation) = start_operation(&sync_engine, operation_gate)?;
                let connection = sync_engine.connect_rw(&coro).await?;
                Ok(Some(TursoAsyncOperationResult::Connection {
                    connection: turso_sdk_kit::rsapi::TursoConnection::new_with_sync_busy(
                        &db_config,
                        connection,
                        Some(sync_busy),
                    ),
                }))
            })
        })))
    }

    /// Like [Self::connect], but the connection does not check the sync busy gate: its
    /// statements run while a pull or a checkpoint runs, as in the JavaScript binding. Tests use
    /// it to check that sync operations are correct without the gate.
    pub fn connect_ungated(&self) -> Box<TursoDatabaseAsyncOperation> {
        let db_config = self.db_config.clone();
        let sync_engine = self.sync_engine.clone();
        let operation_gate = self.operation_gate.clone();
        Box::new(TursoDatabaseAsyncOperation::new(Box::new(move |coro| {
            Box::pin(async move {
                let (sync_engine, _operation) = start_operation(&sync_engine, operation_gate)?;
                let connection = sync_engine.connect_rw(&coro).await?;
                Ok(Some(TursoAsyncOperationResult::Connection {
                    connection: turso_sdk_kit::rsapi::TursoConnection::new(&db_config, connection),
                }))
            })
        })))
    }

    /// get stats of synced database
    pub fn stats(&self) -> Box<TursoDatabaseAsyncOperation> {
        let sync_engine = self.sync_engine.clone();
        let operation_gate = self.operation_gate.clone();
        Box::new(TursoDatabaseAsyncOperation::new(Box::new(move |coro| {
            Box::pin(async move {
                let (sync_engine, _operation) = start_operation(&sync_engine, operation_gate)?;
                let stats = sync_engine.stats(&coro).await?;
                Ok(Some(TursoAsyncOperationResult::Stats { stats }))
            })
        })))
    }
    /// checkpoint WAL of synced database
    pub fn checkpoint(&self) -> Box<TursoDatabaseAsyncOperation> {
        let sync_engine = self.sync_engine.clone();
        let operation_gate = self.operation_gate.clone();
        let sync_busy = self.sync_busy.clone();
        Box::new(TursoDatabaseAsyncOperation::new(Box::new(move |coro| {
            Box::pin(async move {
                let (sync_engine, _operation) = start_operation(&sync_engine, operation_gate)?;
                // A TRUNCATE checkpoint fails with Busy while any other connection reads or
                // writes, so the app's statements fail with "database is locked" until it ends.
                let _sync_busy = SyncBusyGuard::new(sync_busy);
                sync_engine.checkpoint(&coro).await?;
                Ok(None)
            })
        })))
    }
    /// push local changes to remote for synced database
    pub fn push_changes(&self) -> Box<TursoDatabaseAsyncOperation> {
        let sync_engine = self.sync_engine.clone();
        let operation_gate = self.operation_gate.clone();
        Box::new(TursoDatabaseAsyncOperation::new(Box::new(move |coro| {
            Box::pin(async move {
                let (sync_engine, _operation) = start_operation(&sync_engine, operation_gate)?;
                sync_engine.push_changes_to_remote(&coro).await?;
                Ok(None)
            })
        })))
    }
    /// wait changes from remote to apply them later with [Self::apply_changes] methods
    pub fn wait_changes(&self) -> Box<TursoDatabaseAsyncOperation> {
        let sync_engine = self.sync_engine.clone();
        let operation_gate = self.operation_gate.clone();
        Box::new(TursoDatabaseAsyncOperation::new(Box::new(move |coro| {
            Box::pin(async move {
                let (sync_engine, _operation) = start_operation(&sync_engine, operation_gate)?;
                let changes = sync_engine.wait_changes_from_remote(&coro).await?;
                Ok(Some(TursoAsyncOperationResult::Changes {
                    changes: Box::new(TursoDatabaseSyncChanges { changes }),
                }))
            })
        })))
    }
    /// apply changes from remote locally fetched with [Self::wait_changes] method
    pub fn apply_changes(
        &self,
        changes: Box<TursoDatabaseSyncChanges>,
    ) -> Box<TursoDatabaseAsyncOperation> {
        let sync_engine = self.sync_engine.clone();
        let operation_gate = self.operation_gate.clone();
        let sync_busy = self.sync_busy.clone();
        Box::new(TursoDatabaseAsyncOperation::new(Box::new(move |coro| {
            Box::pin(async move {
                let (sync_engine, _operation) = start_operation(&sync_engine, operation_gate)?;
                let changes = changes.changes;
                let _sync_busy = sync_engine
                    .apply_needs_sync_busy_gate(&changes)
                    .then(|| SyncBusyGuard::new(sync_busy));
                sync_engine
                    .apply_changes_from_remote(&coro, changes)
                    .await?;
                Ok(None)
            })
        })))
    }

    /// take sync engine IO item to process
    /// note, that sync engine extends IO operation from tursodatabase with atomic file operations and HTTP
    /// that's why there is another flow to process sync-engine specific IO operations
    pub fn take_io_item(&self) -> Option<Box<sync_engine_io::SyncEngineIoQueueItem<TBytes>>> {
        self.sync_engine_io_queue.pop_front()
    }

    /// run synced database extra callbacks after execution of IO operation on the caller side
    pub fn step_io_callbacks(&self) {
        self.sync_engine_io_queue.step_io_callbacks();
    }

    /// helper method to get C raw container to the TursoDatabaseSync instance
    /// this method is used in the capi wrappers
    pub fn to_capi(self: Arc<Self>) -> *mut capi::c::turso_sync_database_t {
        Arc::into_raw(self.clone()) as *mut capi::c::turso_sync_database_t
    }

    /// helper method to restore [TursoDatabaseSync] ref from C raw container
    /// this method is used in the capi wrappers
    ///
    /// # Safety
    /// value must be a pointer returned from [Self::to_capi] method
    pub unsafe fn ref_from_capi<'a>(
        value: *const capi::c::turso_sync_database_t,
    ) -> Result<&'a Self, TursoError> {
        if value.is_null() {
            Err(TursoError::Misuse("got null pointer".to_string()))
        } else {
            Ok(&*(value as *const Self))
        }
    }

    /// helper method to restore [TursoDatabaseSync] instance from C raw container
    /// this method is used in the capi wrappers
    ///
    /// # Safety
    /// value must be a pointer returned from [Self::to_capi] method
    pub unsafe fn arc_from_capi(value: *const capi::c::turso_sync_database_t) -> Arc<Self> {
        Arc::from_raw(value as *const Self)
    }
}

fn start_operation<TBytes: AsRef<[u8]> + Send + Sync + 'static>(
    sync_engine: &Mutex<Option<SharedSyncEngine<TBytes>>>,
    operation_gate: Arc<SyncOperationGate>,
) -> Result<(SharedSyncEngine<TBytes>, SyncOperationPermit), turso_sync_engine::errors::Error> {
    let sync_engine = initialized_engine(sync_engine)?;
    let permit = SyncOperationPermit::acquire(operation_gate)?;
    Ok((sync_engine, permit))
}

fn initialized_engine<TBytes: AsRef<[u8]> + Send + Sync + 'static>(
    sync_engine: &Mutex<Option<SharedSyncEngine<TBytes>>>,
) -> Result<SharedSyncEngine<TBytes>, turso_sync_engine::errors::Error> {
    sync_engine.lock().clone().ok_or_else(|| {
        turso_sync_engine::errors::Error::DatabaseSyncEngineError(
            "sync engine must be initialized".to_string(),
        )
    })
}

#[derive(Default)]
struct SyncOperationGate {
    in_progress: AtomicBool,
}

struct SyncOperationPermit {
    gate: Arc<SyncOperationGate>,
}

impl SyncOperationPermit {
    fn acquire(gate: Arc<SyncOperationGate>) -> Result<Self, turso_sync_engine::errors::Error> {
        gate.in_progress
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| {
                turso_sync_engine::errors::Error::DatabaseSyncEngineError(
                    "another sync operation is in progress".to_string(),
                )
            })?;
        Ok(Self { gate })
    }
}

impl Drop for SyncOperationPermit {
    fn drop(&mut self) {
        self.gate.in_progress.store(false, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use turso_core::{MemoryIO, OpenFlags, IO};
    use turso_sdk_kit::rsapi::{TursoDatabaseConfig, TursoStatusCode};

    use super::{TursoDatabaseSync, TursoDatabaseSyncConfig};

    #[test]
    fn local_encryption_reaches_sync_engine_before_metadata_io() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let config = TursoDatabaseConfig {
            path: ":memory:".into(),
            experimental_features: Some("sync_encryption".into()),
            async_io: true,
            encryption: Some(turso_core::EncryptionOpts {
                cipher: "aes256gcm".into(),
                hexkey: "ab".repeat(32),
            }),
            vfs: Default::default(),
            io: Some(io.clone()),
            db_file: None,
            page_codec: None,
            open_flags: OpenFlags::default(),
        };
        let sync_config = TursoDatabaseSyncConfig {
            cipher: None,
            remote_url: None,
            path: ":memory:".into(),
            client_name: "test".into(),
            long_poll_timeout_ms: None,
            bootstrap_if_empty: false,
            reserved_bytes: None,
            partial_sync_opts: None,
            remote_encryption_key: None,
            push_operations_threshold: None,
            pull_bytes_threshold: None,
            pull_parallel_requests: None,
            logical_mvcc_pull: None,
            busy_timeout_ms: None,
        };
        for features in [
            Some("encryption"),
            None,
            Some("sync_encryption_disabled"),
            Some("encryption,sync_encryption_extra"),
            Some("sync-encryption"),
        ] {
            let mut missing_opt_in = config.clone();
            missing_opt_in.experimental_features = features.map(str::to_string);
            let error = TursoDatabaseSync::<Vec<u8>>::new(missing_opt_in, sync_config.clone())
                .err()
                .expect("local encrypted sync must require an explicit opt-in");
            assert!(error.to_string().contains("sync_encryption"), "{error}");
            assert!(io
                .open_file(":memory:-info", OpenFlags::None, false)
                .is_err());
        }
        let mut cloud_database = config.clone();
        cloud_database.encryption = None;
        cloud_database.experimental_features = None;
        let mut cloud_sync = sync_config.clone();
        cloud_sync.remote_encryption_key = Some("cloud-key".into());
        for cipher in [None, Some("chacha20poly1305"), Some("future-cloud-cipher")] {
            cloud_sync.cipher = cipher.map(str::to_string);
            assert!(
                TursoDatabaseSync::<Vec<u8>>::new(cloud_database.clone(), cloud_sync.clone())
                    .is_err()
            );
            assert!(io
                .open_file(":memory:-info", OpenFlags::None, false)
                .is_err());
        }
        cloud_sync.cipher = Some("aes256gcm".into());
        let cloud = TursoDatabaseSync::<Vec<u8>>::new(cloud_database, cloud_sync).unwrap();
        let encryption = cloud.sync_engine_opts.encryption.as_ref().unwrap();
        assert_eq!(encryption.cipher(), turso_core::CipherMode::Aes256Gcm);
        assert!(encryption.local_key().is_none());
        assert_eq!(encryption.cloud_key().unwrap().expose(), "cloud-key");
        let mut whitespace = config.clone();
        whitespace.experimental_features = Some(" views, sync_encryption , encryption ".into());
        assert!(TursoDatabaseSync::<Vec<u8>>::new(whitespace, sync_config.clone()).is_ok());
        let mut mismatched = sync_config.clone();
        mismatched.cipher = Some("aes128gcm".into());
        assert!(TursoDatabaseSync::<Vec<u8>>::new(config.clone(), mismatched).is_err());
        let mut disabled = config.clone();
        disabled.experimental_features = None;
        assert!(TursoDatabaseSync::<Vec<u8>>::new(disabled, sync_config.clone()).is_err());
        struct UnexpectedPageCodec;
        impl turso_core::PageCodec for UnexpectedPageCodec {
            fn codec_id(&self) -> turso_core::PageCodecId {
                panic!("codec must not be initialized")
            }
            fn required_reserved_bytes(&self) -> u8 {
                panic!("codec must not be initialized")
            }
            fn encode_page(
                &self,
                _: turso_core::PageCodecContext,
                _: &[u8],
                _: &mut [u8],
            ) -> turso_core::Result<()> {
                panic!("codec must not encode")
            }
            fn decode_page(
                &self,
                _: turso_core::PageCodecContext,
                _: &[u8],
                _: &mut [u8],
            ) -> turso_core::Result<()> {
                panic!("codec must not decode")
            }
        }
        let mut with_codec = config.clone();
        with_codec.page_codec = Some(Arc::new(UnexpectedPageCodec));
        let error = TursoDatabaseSync::<Vec<u8>>::new(with_codec, sync_config.clone())
            .err()
            .expect("conflicting codecs");
        assert!(
            error
                .to_string()
                .contains("cannot be combined with an external page codec"),
            "{error}"
        );
        let mut partial = sync_config.clone();
        partial.partial_sync_opts = Some(turso_sync_engine::types::PartialSyncOpts {
            bootstrap_strategy: None,
            segment_size: 4096,
            prefetch: false,
        });
        let error = TursoDatabaseSync::<Vec<u8>>::new(config.clone(), partial)
            .err()
            .expect("partial encryption");
        assert!(
            error.to_string().contains("full sync with protocol V1"),
            "{error}"
        );
        let sync = TursoDatabaseSync::<Vec<u8>>::new(config, sync_config).expect("sync config");
        let encryption = sync
            .sync_engine_opts
            .encryption
            .as_ref()
            .expect("engine crypto");
        assert_eq!(encryption.cipher(), turso_core::CipherMode::Aes256Gcm);
        assert_eq!(
            encryption.local_key().expect("local key").as_slice(),
            &[0xab; 32]
        );
        assert!(Arc::ptr_eq(sync.db_io.as_ref().expect("IO"), &io));
        assert!(!format!("{:?}", sync.sync_engine_opts).contains(&"ab".repeat(32)));
        assert!(
            sync.create().resume().is_err(),
            "encrypted creation without cloud credentials and bootstrap must fail"
        );
        assert!(io
            .open_file(":memory:-info", OpenFlags::None, false)
            .is_err());
    }

    #[test]
    fn create_writes_sync_metadata_through_the_io_from_the_database_config() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let sync = TursoDatabaseSync::<Vec<u8>>::new(
            TursoDatabaseConfig {
                path: ":memory:".to_string(),
                experimental_features: None,
                async_io: true,
                encryption: None,
                vfs: Default::default(),
                io: Some(io.clone()),
                db_file: None,
                page_codec: None,
                open_flags: OpenFlags::default(),
            },
            TursoDatabaseSyncConfig {
                cipher: None,
                remote_url: None,
                path: ":memory:".to_string(),
                client_name: "test".to_string(),
                long_poll_timeout_ms: None,
                bootstrap_if_empty: false,
                reserved_bytes: None,
                partial_sync_opts: None,
                remote_encryption_key: None,
                push_operations_threshold: None,
                pull_bytes_threshold: None,
                pull_parallel_requests: None,
                logical_mvcc_pull: None,
                busy_timeout_ms: None,
            },
        )
        .unwrap();

        let operation = sync.create();
        while let TursoStatusCode::Io = operation.resume().unwrap() {}

        assert!(io
            .open_file(":memory:-info", OpenFlags::None, false)
            .is_ok());
    }
}
