use std::{
    future::Future,
    io::ErrorKind,
    pin::Pin,
    sync::{Arc, Mutex, Weak},
    task::{Context, Poll, Waker},
    time::Duration,
};

use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::{header::AUTHORIZATION, Request};
use hyper_rustls::HttpsConnector;
use hyper_util::{
    client::legacy::{connect::HttpConnector, Client},
    rt::TokioExecutor,
};
use tokio::sync::{mpsc, oneshot};
use turso_sdk_kit::IoBackend;

use crate::{connection::Connection, Error, Result};

// Public re-exports of sync types for users of this crate.
pub use turso_sync_sdk_kit::rsapi::DatabaseSyncStats;
pub use turso_sync_sdk_kit::rsapi::PartialBootstrapStrategy;
pub use turso_sync_sdk_kit::rsapi::PartialSyncOpts;

#[cfg(not(any(feature = "tls-aws-lc", feature = "tls-ring")))]
compile_error!("the `sync` feature needs a TLS crypto provider: enable `tls-aws-lc` or `tls-ring`");

// Constants used across the sync module
const DEFAULT_CLIENT_NAME: &str = "turso-sync-rust";
const SYNC_BUSY_RETRY_DELAY: Duration = Duration::from_millis(10);
const SYNC_BUSY_MAX_ATTEMPTS: usize = 100;

/// Future returned by an auth token provider. Resolves to a bearer token string
/// (without the `Bearer ` prefix — that prefix is added when building the header).
pub type AuthTokenFut = Pin<Box<dyn Future<Output = Result<String>> + Send + 'static>>;

/// Async callback that produces an auth token on demand. Invoked before every
/// HTTP request issued by the sync engine, so it can return a freshly-rotated
/// token (e.g. fetched from a secrets manager or refreshed via OAuth).
pub type AuthTokenFn = Arc<dyn Fn() -> AuthTokenFut + Send + Sync + 'static>;

/// Encryption cipher for Turso Cloud remote encryption.
/// These match the server-side encryption settings.
#[derive(Debug, Clone, Copy)]
pub enum RemoteEncryptionCipher {
    Aes256Gcm,
    Aes128Gcm,
    ChaCha20Poly1305,
    Aegis128L,
    Aegis128X2,
    Aegis128X4,
    Aegis256,
    Aegis256X2,
    Aegis256X4,
}

impl RemoteEncryptionCipher {
    fn cipher_name(self) -> &'static str {
        match self {
            Self::Aes256Gcm => "aes256gcm",
            Self::Aes128Gcm => "aes128gcm",
            Self::ChaCha20Poly1305 => "chacha20poly1305",
            Self::Aegis128L => "aegis128l",
            Self::Aegis128X2 => "aegis128x2",
            Self::Aegis128X4 => "aegis128x4",
            Self::Aegis256 => "aegis256",
            Self::Aegis256X2 => "aegis256x2",
            Self::Aegis256X4 => "aegis256x4",
        }
    }

    /// Returns the total reserved bytes as required by the server
    pub fn reserved_bytes(&self) -> usize {
        match self {
            Self::Aes256Gcm | Self::Aes128Gcm | Self::ChaCha20Poly1305 => 28,
            Self::Aegis128L | Self::Aegis128X2 | Self::Aegis128X4 => 32,
            Self::Aegis256 | Self::Aegis256X2 | Self::Aegis256X4 => 48,
        }
    }
}

impl std::str::FromStr for RemoteEncryptionCipher {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "aes256gcm" | "aes-256-gcm" => Ok(Self::Aes256Gcm),
            "aes128gcm" | "aes-128-gcm" => Ok(Self::Aes128Gcm),
            "chacha20poly1305" | "chacha20-poly1305" => Ok(Self::ChaCha20Poly1305),
            "aegis128l" | "aegis-128l" => Ok(Self::Aegis128L),
            "aegis128x2" | "aegis-128x2" => Ok(Self::Aegis128X2),
            "aegis128x4" | "aegis-128x4" => Ok(Self::Aegis128X4),
            "aegis256" | "aegis-256" => Ok(Self::Aegis256),
            "aegis256x2" | "aegis-256x2" => Ok(Self::Aegis256X2),
            "aegis256x4" | "aegis-256x4" => Ok(Self::Aegis256X4),
            _ => Err(format!(
                "unknown cipher: '{s}'. Supported: aes256gcm, aes128gcm, chacha20poly1305, \
                 aegis128l, aegis128x2, aegis128x4, aegis256, aegis256x2, aegis256x4"
            )),
        }
    }
}

// Builder for a synced database.
pub struct Builder {
    // Absolute or relative path to local database file (":memory:" is supported).
    path: String,
    // Remote URL base. Supports https://, http://, libsql:// and turso:// (the latter two are
    // translated to https://).
    remote_url: Option<String>,
    // Optional authorization token provider (static string or async callback).
    auth_token: Option<AuthTokenFn>,
    // Optional custom client identifier used by the sync engine for telemetry/tracing.
    client_name: Option<String>,
    // Optional long-poll timeout when waiting for server changes.
    long_poll_timeout: Option<Duration>,
    // Whether to bootstrap a database if it's empty (download schema and initial data).
    bootstrap_if_empty: bool,
    // Partial sync configuration (EXPERIMENTAL).
    partial_sync_config_experimental: Option<PartialSyncOpts>,
    // Encryption key (base64-encoded) for the Turso Cloud database
    remote_encryption_key: Option<String>,
    local_encryption_key: Option<String>,
    // Encryption cipher for the Turso Cloud database
    remote_encryption_cipher: Option<RemoteEncryptionCipher>,
    // Sync-protocol override: None (default) auto-detects the remote protocol
    // from the first pull-updates response; Some(true) forces MVCC logical-log
    // pulls; Some(false) forces page-stream pulls.
    logical_mvcc_pull: Option<bool>,
    // Bootstrap chunk size in bytes; None bootstraps in one request.
    pull_bytes_threshold: Option<usize>,
    // Maximum number of bootstrap chunk requests in flight; None means 1.
    pull_parallel_requests: Option<usize>,
    // Experimental engine features to enable on the local synced database.
    // These mirror the local [`crate::Builder`] flags so synced databases
    // expose the same SQL surface as their local-only counterparts.
    // The sync encryption opt-in also enables core encryption.
    enable_attach: bool,
    enable_custom_types: bool,
    enable_index_method: bool,
    enable_materialized_views: bool,
    enable_vacuum: bool,
    enable_autovacuum: bool,
    enable_multiprocess_wal: bool,
    enable_without_rowid: bool,
    enable_sync_encryption: bool,
}

impl Builder {
    // Create a new Builder for a synced database.
    pub fn new_remote(path: &str) -> Self {
        Self {
            path: path.to_string(),
            remote_url: None,
            auth_token: None,
            client_name: None,
            long_poll_timeout: None,
            bootstrap_if_empty: true,
            partial_sync_config_experimental: None,
            remote_encryption_key: None,
            local_encryption_key: None,
            remote_encryption_cipher: None,
            logical_mvcc_pull: None,
            pull_bytes_threshold: None,
            pull_parallel_requests: None,
            enable_attach: false,
            enable_custom_types: false,
            enable_index_method: false,
            enable_materialized_views: false,
            enable_vacuum: false,
            enable_autovacuum: false,
            enable_multiprocess_wal: false,
            enable_without_rowid: false,
            enable_sync_encryption: false,
        }
    }

    /// Enable the experimental `attach` engine feature for the synced database.
    /// Mirrors the local [`crate::Builder::experimental_attach`] method.
    pub fn experimental_attach(mut self, enable: bool) -> Self {
        self.enable_attach = enable;
        self
    }

    /// Enable the experimental `custom_types` engine feature for the synced
    /// database. Mirrors the local [`crate::Builder::experimental_custom_types`].
    pub fn experimental_custom_types(mut self, enable: bool) -> Self {
        self.enable_custom_types = enable;
        self
    }

    /// Enable the experimental `index_method` engine feature for the synced
    /// database. When enabled, SQL statements like
    /// `CREATE INDEX idx ON t USING fts (...)` are accepted by the local
    /// engine. Mirrors the local [`crate::Builder::experimental_index_method`]
    /// method so callers can use the same SQL surface in synced mode.
    pub fn experimental_index_method(mut self, enable: bool) -> Self {
        self.enable_index_method = enable;
        self
    }

    /// Enable the experimental materialized `views` engine feature for the
    /// synced database. Mirrors the local
    /// [`crate::Builder::experimental_materialized_views`].
    pub fn experimental_materialized_views(mut self, enable: bool) -> Self {
        self.enable_materialized_views = enable;
        self
    }

    /// Enable the experimental `vacuum` engine feature for the synced database.
    /// Mirrors the local [`crate::Builder::experimental_vacuum`].
    pub fn experimental_vacuum(mut self, enable: bool) -> Self {
        self.enable_vacuum = enable;
        self
    }

    /// Enable the experimental `autovacuum` engine feature for the synced database.
    /// Mirrors the local [`crate::Builder::experimental_autovacuum`].
    pub fn experimental_autovacuum(mut self, enable: bool) -> Self {
        self.enable_autovacuum = enable;
        self
    }

    /// Kept for backwards compatibility. Generated columns are now always enabled.
    pub fn experimental_generated_columns(self, _enable: bool) -> Self {
        self
    }

    /// Enable the experimental `multiprocess_wal` engine feature for the synced
    /// database. Mirrors the local
    /// [`crate::Builder::experimental_multiprocess_wal`].
    pub fn experimental_multiprocess_wal(mut self, enable: bool) -> Self {
        self.enable_multiprocess_wal = enable;
        self
    }

    /// Enable the experimental `without_rowid` engine feature for the synced
    /// database. Mirrors the local
    /// [`crate::Builder::experimental_without_rowid`].
    pub fn experimental_without_rowid(mut self, enable: bool) -> Self {
        self.enable_without_rowid = enable;
        self
    }

    /// Opt in to experimental local encryption for synced replicas.
    /// Required when a local encryption key is configured, including offline reopen.
    pub fn experimental_sync_encryption(mut self, enable: bool) -> Self {
        self.enable_sync_encryption = enable;
        self
    }

    // Set remote_url for HTTP requests.
    // If remote_url omitted in configuration - tursodb will try to load it from the metadata file
    pub fn with_remote_url(mut self, remote_url: impl Into<String>) -> Self {
        self.remote_url = Some(remote_url.into());
        self
    }

    // Set optional authorization token for HTTP requests.
    pub fn with_auth_token(mut self, token: impl Into<String>) -> Self {
        let token = token.into();
        self.auth_token = Some(Arc::new(move || {
            let token = token.clone();
            Box::pin(async move { Ok(token) })
        }));
        self
    }

    /// Set an async callback that produces an auth token on demand.
    ///
    /// The callback is invoked before every HTTP request, so it can return a
    /// freshly rotated token (e.g. fetched from a secrets manager or refreshed
    /// via OAuth). If the callback returns an error, the in-flight sync
    /// operation fails with that error.
    ///
    /// Calling this overrides any previously configured static token.
    pub fn with_auth_token_fn<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String>> + Send + 'static,
    {
        self.auth_token = Some(Arc::new(move || Box::pin(f())));
        self
    }

    // Set custom client name (defaults to 'turso-sync-rust').
    pub fn with_client_name(mut self, name: impl Into<String>) -> Self {
        self.client_name = Some(name.into());
        self
    }

    // Set long poll timeout for waiting remote changes.
    pub fn with_long_poll_timeout(mut self, timeout: Duration) -> Self {
        self.long_poll_timeout = Some(timeout);
        self
    }

    // Configure bootstrap behavior for empty databases.
    pub fn bootstrap_if_empty(mut self, enable: bool) -> Self {
        self.bootstrap_if_empty = enable;
        self
    }

    // Set experimental partial sync configuration.
    pub fn with_partial_sync_opts_experimental(mut self, opts: PartialSyncOpts) -> Self {
        self.partial_sync_config_experimental = Some(opts);
        self
    }

    /// Set encryption key (base64-encoded) and cipher for the Turso Cloud database.
    /// Both credentials are sent on encrypted sync requests.
    pub fn with_remote_encryption(
        mut self,
        base64_key: impl Into<String>,
        cipher: RemoteEncryptionCipher,
    ) -> Self {
        self.remote_encryption_key = Some(base64_key.into());
        self.remote_encryption_cipher = Some(cipher);
        self
    }

    /// Configure a single cipher and independent local (hex) and cloud (base64) keys.
    /// The cloud key may be omitted when reopening an initialized replica offline.
    pub fn with_encryption(
        mut self,
        cipher: RemoteEncryptionCipher,
        local_key: Option<String>,
        cloud_key: Option<String>,
    ) -> Self {
        self.remote_encryption_cipher = Some(cipher);
        self.local_encryption_key = local_key;
        self.remote_encryption_key = cloud_key;
        self
    }

    /// Encrypt local database and sync files with this hex-encoded key.
    /// Uses the same cipher selected by `with_remote_encryption`.
    /// Requires `experimental_sync_encryption(true)`.
    pub fn with_local_encryption_key(mut self, hex_key: impl Into<String>) -> Self {
        self.local_encryption_key = Some(hex_key.into());
        self
    }

    /// Set encryption key (base64-encoded) for the Turso Cloud database.
    /// A cipher must also be configured before `build`; use `with_remote_encryption`
    /// to set both. Key-only encrypted sync configurations are rejected.
    pub fn with_remote_encryption_key(mut self, base64_key: impl Into<String>) -> Self {
        self.remote_encryption_key = Some(base64_key.into());
        self
    }

    /// Override the sync protocol used for incremental pulls.
    ///
    /// By default the protocol is auto-detected from the first pull-updates
    /// response and persisted in the sync metadata, so calling this is only
    /// needed for tests or as an escape hatch: `true` forces MVCC logical-log
    /// pulls, `false` forces page-stream pulls.
    pub fn with_logical_mvcc_pull(mut self, enable: bool) -> Self {
        self.logical_mvcc_pull = Some(enable);
        self
    }

    /// Split the initial bootstrap download into `/pull-updates` requests of
    /// at least `bytes` each. By default the bootstrap is one request. Has no
    /// effect with the query partial-sync bootstrap strategy.
    pub fn with_pull_bytes_threshold(mut self, bytes: usize) -> Self {
        self.pull_bytes_threshold = Some(bytes);
        self
    }

    /// Maximum number of bootstrap chunk requests in flight at once when the
    /// bootstrap is split with [`Builder::with_pull_bytes_threshold`].
    /// Defaults to 1. With 0, [`Builder::build`] returns an error.
    pub fn with_pull_parallel_requests(mut self, requests: usize) -> Self {
        self.pull_parallel_requests = Some(requests);
        self
    }

    /// Compose the `experimental_features` comma-separated string consumed by
    /// [`turso_sdk_kit::rsapi::TursoDatabaseConfig`] (and ultimately
    /// `turso_core::DatabaseOpts::with_experimental_feature`) from the boolean
    /// flags on this Builder. Returns `None` when no feature is enabled. The
    /// feature tokens must match the names parsed by the core.
    fn experimental_features_string(&self) -> Option<String> {
        let mut features: Vec<&str> = Vec::new();
        if self.enable_sync_encryption {
            features.push("sync_encryption");
        }
        if self.enable_attach {
            features.push("attach");
        }
        if self.enable_custom_types {
            features.push("custom_types");
        }
        if self.enable_index_method {
            features.push("index_method");
        }
        if self.enable_materialized_views {
            features.push("views");
        }
        if self.enable_vacuum {
            features.push("vacuum");
        }
        if self.enable_autovacuum {
            features.push("autovacuum");
        }
        if self.enable_multiprocess_wal {
            features.push("multiprocess_wal");
        }
        if self.enable_without_rowid {
            features.push("without_rowid");
        }
        if features.is_empty() {
            None
        } else {
            Some(features.join(","))
        }
    }

    // Build the synced database object, initialize and open it.
    pub async fn build(self) -> Result<Database> {
        if self.pull_parallel_requests == Some(0) {
            return Err(Error::Misuse(
                "pull_parallel_requests must be at least 1".to_string(),
            ));
        }

        // Compose the experimental_features string from the boolean flags
        // exposed on this Builder.
        let experimental_features = self.experimental_features_string();
        let local_encryption = self
            .local_encryption_key
            .as_ref()
            .map(|key| {
                let cipher = self.remote_encryption_cipher.ok_or_else(|| {
                    Error::Error("local sync encryption requires a shared cipher".into())
                })?;
                Ok::<_, Error>(turso_core::EncryptionOpts {
                    cipher: cipher.cipher_name().into(),
                    hexkey: key.clone(),
                })
            })
            .transpose()?;
        // Build core database config for the embedded engine.
        let db_config = turso_sdk_kit::rsapi::TursoDatabaseConfig {
            path: self.path.clone(),
            experimental_features,
            // IMPORTANT: async IO must be turned on to delegate IO to this layer.
            async_io: true,
            encryption: local_encryption,
            vfs: IoBackend::Default,
            io: None,
            db_file: None,
            page_codec: None,
            open_flags: Default::default(),
        };

        let url = if let Some(remote_url) = &self.remote_url {
            Some(normalize_base_url(remote_url).map_err(Error::Error)?)
        } else {
            None
        };

        // Calculate reserved_bytes from cipher if provided.
        let reserved_bytes = self
            .remote_encryption_cipher
            .map(|cipher| cipher.reserved_bytes());

        // Build sync engine config.
        let sync_config = turso_sync_sdk_kit::rsapi::TursoDatabaseSyncConfig {
            cipher: self
                .remote_encryption_cipher
                .map(|cipher| cipher.cipher_name().to_string()),
            path: self.path.clone(),
            remote_url: url.clone(),
            client_name: self
                .client_name
                .clone()
                .unwrap_or_else(|| DEFAULT_CLIENT_NAME.to_string()),
            long_poll_timeout_ms: self
                .long_poll_timeout
                .map(|d| d.as_millis().min(u32::MAX as u128) as u32),
            bootstrap_if_empty: self.bootstrap_if_empty,
            reserved_bytes,
            partial_sync_opts: self.partial_sync_config_experimental.clone(),
            remote_encryption_key: self.remote_encryption_key.clone(),
            push_operations_threshold: None,
            pull_bytes_threshold: self.pull_bytes_threshold,
            pull_parallel_requests: self.pull_parallel_requests,
            logical_mvcc_pull: self.logical_mvcc_pull,
            busy_timeout_ms: None,
        };

        // Create sync wrapper.
        let sync =
            turso_sync_sdk_kit::rsapi::TursoDatabaseSync::<Bytes>::new(db_config, sync_config)
                .map_err(Error::from)?;

        // IO worker will process SyncEngine IO queue on a dedicated tokio thread.
        let io_worker = IoWorker::spawn(sync.clone(), url, self.auth_token.clone()).await?;

        // Create (bootstrap + open) database in one go.
        let op = sync.create();
        drive_operation(op, io_worker.clone()).await?;

        Ok(Database {
            sync,
            io: io_worker,
            operation_lock: Arc::new(tokio::sync::Mutex::new(())),
        })
    }
}

/// Synced database handle.
///
/// Sync operations on one database run one at a time: a call made while
/// another is in progress waits its turn. `pull` holds that turn for the
/// whole wait, so with a long-poll timeout a queued operation can wait up
/// to that timeout.
#[derive(Clone)]
pub struct Database {
    sync: Arc<turso_sync_sdk_kit::rsapi::TursoDatabaseSync<Bytes>>,
    io: Arc<IoWorker>,
    operation_lock: Arc<tokio::sync::Mutex<()>>,
}

impl Database {
    // Push local changes to the remote.
    pub async fn push(&self) -> Result<()> {
        let _operation = self.operation_lock.lock().await;
        let op = self.sync.push_changes();
        drive_operation(op, self.io.clone()).await?;
        Ok(())
    }

    // Pull remote changes; returns true if any changes were applied.
    pub async fn pull(&self) -> Result<bool> {
        for attempt in 0..SYNC_BUSY_MAX_ATTEMPTS {
            // Applying changes fails with Busy while a user connection is writing. The failed
            // apply consumed the downloaded changes, so the retry downloads them again; the
            // revision was not advanced, so the server answers at once.
            let result = {
                let _operation = self.operation_lock.lock().await;
                self.pull_once().await
            };
            match result {
                Err(error)
                    if is_sync_busy_error(&error) && attempt + 1 < SYNC_BUSY_MAX_ATTEMPTS =>
                {
                    tokio::time::sleep(SYNC_BUSY_RETRY_DELAY).await;
                }
                result => return result,
            }
        }
        unreachable!("the last attempt returns its result")
    }

    // Force WAL checkpoint for the main database.
    pub async fn checkpoint(&self) -> Result<()> {
        for attempt in 0..SYNC_BUSY_MAX_ATTEMPTS {
            let result = {
                let _operation = self.operation_lock.lock().await;
                drive_operation(self.sync.checkpoint(), self.io.clone()).await
            };
            match result {
                Ok(()) => return Ok(()),
                Err(error)
                    if is_sync_busy_error(&error) && attempt + 1 < SYNC_BUSY_MAX_ATTEMPTS =>
                {
                    tokio::time::sleep(SYNC_BUSY_RETRY_DELAY).await;
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    async fn pull_once(&self) -> Result<bool> {
        // First, wait for changes...
        let op = self.sync.wait_changes();
        let result = drive_operation_result(op, self.io.clone()).await?;
        let mut has_changes = false;

        if let Some(
            turso_sync_sdk_kit::turso_async_operation::TursoAsyncOperationResult::Changes {
                changes,
            },
        ) = result
        {
            if !changes.empty() {
                has_changes = true;
                // Then, apply them.
                let op_apply = self.sync.apply_changes(changes);
                drive_operation(op_apply, self.io.clone()).await?;
            }
        }

        Ok(has_changes)
    }

    // Retrieve sync statistics for the database.
    pub async fn stats(&self) -> Result<DatabaseSyncStats> {
        let _operation = self.operation_lock.lock().await;
        let op = self.sync.stats();
        let result = drive_operation_result(op, self.io.clone()).await?;
        match result {
            Some(turso_sync_sdk_kit::turso_async_operation::TursoAsyncOperationResult::Stats {
                stats,
            }) => Ok(stats),
            _ => Err(Error::Misuse(
                "unexpected result type from stats operation".to_string(),
            )),
        }
    }

    // Create a SQL connection to the synced database.
    pub async fn connect(&self) -> Result<Connection> {
        let _operation = self.operation_lock.lock().await;
        let op = self.sync.connect();
        let result = drive_operation_result(op, self.io.clone()).await?;
        match result {
            Some(
                turso_sync_sdk_kit::turso_async_operation::TursoAsyncOperationResult::Connection {
                    connection,
                },
            ) => {
                // Provide extra_io callback to kick IO worker when driver needs to make progress.
                let io = self.io.clone();
                let extra_io = Arc::new(move |waker| {
                    io.register(waker);
                    io.kick();
                    Ok(())
                });
                Ok(Connection::create(connection, Some(extra_io)))
            }
            _ => Err(Error::Misuse(
                "unexpected result type from connect operation".to_string(),
            )),
        }
    }
}

// Drive an operation that has no result (returns None when done).
async fn drive_operation(
    op: Box<turso_sync_sdk_kit::turso_async_operation::TursoDatabaseAsyncOperation>,
    io: Arc<IoWorker>,
) -> Result<()> {
    let fut = AsyncOpFuture::new(op, io);
    fut.await.map(|_| ())
}

// Drive an operation and retrieve its result (if any).
async fn drive_operation_result(
    op: Box<turso_sync_sdk_kit::turso_async_operation::TursoDatabaseAsyncOperation>,
    io: Arc<IoWorker>,
) -> Result<Option<turso_sync_sdk_kit::turso_async_operation::TursoAsyncOperationResult>> {
    let fut = AsyncOpFuture::new(op, io);
    fut.await
}

fn is_sync_busy_error(error: &Error) -> bool {
    matches!(error, Error::Busy(_))
}

// Custom Future that integrates with TursoDatabaseAsyncOperation and our IO worker.
struct AsyncOpFuture {
    op: Option<Box<turso_sync_sdk_kit::turso_async_operation::TursoDatabaseAsyncOperation>>,
    io: Arc<IoWorker>,
}

impl AsyncOpFuture {
    fn new(
        op: Box<turso_sync_sdk_kit::turso_async_operation::TursoDatabaseAsyncOperation>,
        io: Arc<IoWorker>,
    ) -> Self {
        Self { op: Some(op), io }
    }
}

impl Future for AsyncOpFuture {
    type Output =
        Result<Option<turso_sync_sdk_kit::turso_async_operation::TursoAsyncOperationResult>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = unsafe { self.get_unchecked_mut() };
        let Some(op) = &this.op else {
            return Poll::Ready(Err(Error::Misuse(
                "operation future has been already completed".to_string(),
            )));
        };

        this.io.register(cx.waker().clone());

        // Try to resume the operation.
        match op.resume() {
            Ok(turso_sdk_kit::rsapi::TursoStatusCode::Done) => {
                let result = op.take_result();
                // Drop the op and complete.
                this.op.take();
                Poll::Ready(Ok(result))
            }
            Ok(turso_sdk_kit::rsapi::TursoStatusCode::Io) => {
                // Kick IO worker to process queued IO.
                this.io.kick();
                // Wait until IO worker makes progress and wakes us.
                Poll::Pending
            }
            Ok(turso_sdk_kit::rsapi::TursoStatusCode::Row) => {
                // Not expected from top-level sync operations.
                Poll::Ready(Err(Error::Misuse(
                    "unexpected row status in sync operation".to_string(),
                )))
            }
            Err(e) => Poll::Ready(Err(Error::from(e))),
        }
    }
}

// Normalize remote base URL, mapping libsql:// and turso:// to https:// and validating allowed
// schemes.
fn normalize_base_url(input: &str) -> std::result::Result<String, String> {
    let s = input.trim();
    let s = if let Some(rest) = s
        .strip_prefix("libsql://")
        .or_else(|| s.strip_prefix("turso://"))
    {
        format!("https://{rest}")
    } else {
        s.to_string()
    };
    // Accept http or https only
    if !(s.starts_with("https://") || s.starts_with("http://")) {
        return Err(format!("unsupported remote URL scheme: {input}"));
    }
    // Ensure no trailing slash to make join predictable.
    let base = s.trim_end_matches('/').to_string();
    Ok(base)
}

// Largest body frame we hand to hyper in one piece. Hyper turns each frame
// into a single IoSlice for vectored socket writes, and on Windows
// IoSlice::new panics for buffers larger than u32::MAX because WSABUF stores
// the length as a 32-bit integer. Keep frames far below that limit.
const MAX_BODY_FRAME_SIZE: usize = 4 * 1024 * 1024;

// Request body that yields its payload in frames of at most
// MAX_BODY_FRAME_SIZE bytes. Frames are zero-copy slices of the original
// buffer, so this adds no extra memory over sending the body whole.
struct ChunkedBody {
    rest: Bytes,
}

impl ChunkedBody {
    fn new(data: Bytes) -> Self {
        Self { rest: data }
    }
}

impl hyper::body::Body for ChunkedBody {
    type Data = Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<hyper::body::Frame<Bytes>, Self::Error>>> {
        let this = self.get_mut();
        if this.rest.is_empty() {
            return Poll::Ready(None);
        }
        let len = this.rest.len().min(MAX_BODY_FRAME_SIZE);
        let chunk = this.rest.split_to(len);
        Poll::Ready(Some(Ok(hyper::body::Frame::data(chunk))))
    }

    fn is_end_stream(&self) -> bool {
        self.rest.is_empty()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        hyper::body::SizeHint::with_exact(self.rest.len() as u64)
    }
}

// The IO worker owns a dedicated Tokio runtime on a separate thread, and processes
// the SyncEngine IO queue (HTTP and atomic file operations).
struct IoWorker {
    // Channel to wake the worker to process IO.
    tx: mpsc::UnboundedSender<()>,
    // Wakers to notify pending futures when IO makes progress.
    wakers: Arc<Mutex<Vec<Waker>>>,
}

impl IoWorker {
    async fn spawn(
        sync: Arc<turso_sync_sdk_kit::rsapi::TursoDatabaseSync<Bytes>>,
        base_url: Option<String>,
        auth_token: Option<AuthTokenFn>,
    ) -> Result<Arc<Self>> {
        let (tx, rx) = mpsc::unbounded_channel::<()>();
        let (ready_tx, ready_rx) = oneshot::channel();
        let wakers = Arc::new(Mutex::new(Vec::new()));
        let weak_sync = Arc::downgrade(&sync);

        let worker = Arc::new(Self {
            tx,
            wakers: wakers.clone(),
        });

        // Keep the worker thread independent from the handle so dropping the
        // last Database releases the sync engine immediately on Windows.
        std::thread::Builder::new()
            .name("turso-sync-io".to_string())
            .spawn(move || {
                let rt = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(rt) => rt,
                    Err(err) => {
                        let _ = ready_tx.send(Err(Error::Error(format!(
                            "failed to build IO runtime: {err}"
                        ))));
                        return;
                    }
                };

                rt.block_on(async move {
                    let tls = match sync_tls_config() {
                        Ok(tls) => tls,
                        Err(err) => {
                            let _ = ready_tx.send(Err(Error::Error(format!(
                                "failed to load native root CA certificates: {err}"
                            ))));
                            return;
                        }
                    };
                    let https = HttpsConnector::<HttpConnector>::builder()
                        .with_tls_config(tls)
                        .https_or_http()
                        .enable_http1()
                        .build();
                    let client = Client::builder(TokioExecutor::new()).build(https);
                    if ready_tx.send(Ok(())).is_ok() {
                        IoWorker::run_loop(weak_sync, base_url, auth_token, rx, wakers, client)
                            .await;
                    }
                });
            })
            .map_err(|err| Error::Error(format!("failed to spawn IO worker thread: {err}")))?;

        ready_rx
            .await
            .map_err(|err| Error::Error(format!("IO worker stopped during startup: {err}")))??;
        Ok(worker)
    }

    // Register a waker to be awakened upon IO progress.
    fn register(&self, waker: Waker) {
        let mut wakers = self.wakers.lock().unwrap();
        wakers.push(waker);
    }

    // Kick the IO worker to process IO queue.
    fn kick(&self) {
        let _ = self.tx.send(());
    }

    // Called from the IO thread once progress has been made to notify all pending futures.
    fn notify_progress(wakers: &Mutex<Vec<Waker>>) {
        let wakers = {
            let mut guard = wakers.lock().unwrap();
            std::mem::take(&mut *guard)
        };
        for w in wakers {
            w.wake();
        }
    }

    async fn run_loop(
        sync: Weak<turso_sync_sdk_kit::rsapi::TursoDatabaseSync<Bytes>>,
        base_url: Option<String>,
        auth_token: Option<AuthTokenFn>,
        mut rx: mpsc::UnboundedReceiver<()>,
        wakers: Arc<Mutex<Vec<Waker>>>,
        client: Client<HttpsConnector<HttpConnector>, ChunkedBody>,
    ) {
        let open_requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        while rx.recv().await.is_some() {
            let Some(sync) = sync.upgrade() else {
                break;
            };
            // Process all pending items in the sync IO queue.
            let mut made_progress = false;
            loop {
                let item = sync.take_io_item();
                let Some(item) = item else {
                    sync.step_io_callbacks();
                    // An open HTTP request wakes the waiting futures itself
                    // when it has progress. Waking them here as well would
                    // make them poll and kick this loop without pause.
                    if open_requests.load(std::sync::atomic::Ordering::SeqCst) == 0 {
                        IoWorker::notify_progress(&wakers);
                    }
                    break;
                };

                made_progress = true;

                // Take the request by value so large HTTP bodies move into
                // the outgoing request instead of being copied.
                let (request, completion) = item.into_parts();
                match request {
                    turso_sync_sdk_kit::sync_engine_io::SyncEngineIoRequest::Http {
                        url,
                        method,
                        path,
                        body,
                        headers,
                    } => {
                        // Each request streams its body on its own task, so
                        // requests the engine issues together run in parallel.
                        let sync = sync.clone();
                        let base_url = base_url.clone();
                        let auth_token = auth_token.clone();
                        let wakers = wakers.clone();
                        let client = client.clone();
                        let open_requests = open_requests.clone();
                        open_requests.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        tokio::spawn(async move {
                            IoWorker::process_http(
                                &sync,
                                base_url.as_deref(),
                                auth_token.as_ref(),
                                &wakers,
                                &client,
                                url.as_deref(),
                                &method,
                                &path,
                                body.map(Bytes::from),
                                &headers,
                                completion,
                            )
                            .await;
                            open_requests.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                            IoWorker::notify_progress(&wakers);
                        });
                    }
                    turso_sync_sdk_kit::sync_engine_io::SyncEngineIoRequest::FullRead { path } => {
                        IoWorker::process_full_read(&path, completion, &sync).await;
                    }
                    turso_sync_sdk_kit::sync_engine_io::SyncEngineIoRequest::FullWrite {
                        path,
                        content,
                    } => {
                        IoWorker::process_full_write(&path, &content, completion, &sync).await;
                    }
                }
            }

            // Run queued IO callbacks and wake all pending ops, yielding control
            // to allow them to make progress before we loop again.
            if made_progress {
                sync.step_io_callbacks();
                IoWorker::notify_progress(&wakers);
                // Let waiting tasks run on their executors.
                tokio::task::yield_now().await;
            }
        }
    }

    #[expect(clippy::too_many_arguments)]
    async fn process_http(
        sync: &turso_sync_sdk_kit::rsapi::TursoDatabaseSync<Bytes>,
        base_url: Option<&str>,
        auth_token: Option<&AuthTokenFn>,
        wakers: &Mutex<Vec<Waker>>,
        client: &Client<HttpsConnector<HttpConnector>, ChunkedBody>,
        url: Option<&str>,
        method: &str,
        path: &str,
        body: Option<Bytes>,
        headers: &[(String, String)],
        completion: turso_sync_sdk_kit::sync_engine_io::SyncEngineIoCompletion<Bytes>,
    ) {
        // Build full URL.
        let full_url = if path.starts_with("http://") || path.starts_with("https://") {
            path.to_string()
        } else {
            // Ensure the path begins with '/'
            let p = if path.starts_with('/') {
                path.to_string()
            } else {
                format!("/{path}")
            };
            let Some(url) = base_url.or(url) else {
                completion.poison("remote_url is not available".to_string());
                return;
            };
            format!("{url}{p}")
        };

        // Resolve auth token (may fail if a dynamic provider returns an error).
        // Resolved here rather than once at spawn so dynamic providers can rotate
        // the token between requests.
        let auth_token = match auth_token {
            Some(provider) => match provider().await {
                Ok(token) => Some(token),
                Err(err) => {
                    completion.poison(format!("failed to resolve auth token: {err}"));
                    sync.step_io_callbacks();
                    return;
                }
            },
            None => None,
        };

        let mut builder = Request::builder().method(method).uri(&full_url);

        // Set headers from request
        if let Some(headers_map) = builder.headers_mut() {
            for (k, v) in headers {
                if let Ok(name) = hyper::header::HeaderName::try_from(k.as_str()) {
                    if let Ok(value) = hyper::header::HeaderValue::try_from(v.as_str()) {
                        headers_map.insert(name, value);
                    }
                }
            }
            // Add Authorization header if not already set
            if let Some(token) = &auth_token {
                if !headers_map.contains_key(AUTHORIZATION) {
                    let value = format!("Bearer {token}");
                    if let Ok(hv) = hyper::header::HeaderValue::try_from(value.as_str()) {
                        headers_map.insert(AUTHORIZATION, hv);
                    }
                }
            }
        }

        let req_body = ChunkedBody::new(body.unwrap_or_default());

        let request = match builder.body(req_body) {
            Ok(r) => r,
            Err(err) => {
                completion.poison(format!("failed to build request: {err}"));
                sync.step_io_callbacks();
                return;
            }
        };

        let mut response = match client.request(request).await {
            Ok(r) => r,
            Err(err) => {
                completion.poison(format!("http request failed: {err}"));
                sync.step_io_callbacks();
                return;
            }
        };

        // Propagate status
        let status = response.status().as_u16();
        completion.status(status as u32);
        sync.step_io_callbacks();
        IoWorker::notify_progress(wakers);

        // Stream response body in chunks
        while let Some(frame_res) = response.body_mut().frame().await {
            match frame_res {
                Ok(frame) => {
                    if let Some(chunk) = frame.data_ref() {
                        completion.push_buffer(chunk.clone());
                        sync.step_io_callbacks();
                        IoWorker::notify_progress(wakers);
                    }
                }
                Err(err) => {
                    completion.poison(format!("error reading response body: {err}"));
                    sync.step_io_callbacks();
                    IoWorker::notify_progress(wakers);
                    return;
                }
            }
        }

        // Done streaming
        completion.done();
        sync.step_io_callbacks();
        IoWorker::notify_progress(wakers);
    }

    async fn process_full_read(
        path: &str,
        completion: turso_sync_sdk_kit::sync_engine_io::SyncEngineIoCompletion<Bytes>,
        sync: &turso_sync_sdk_kit::rsapi::TursoDatabaseSync<Bytes>,
    ) {
        match tokio::fs::read(path).await {
            Ok(content) => {
                completion.push_buffer(Bytes::from(content));
                completion.done();
            }
            Err(err) if err.kind() == ErrorKind::NotFound => completion.done(),
            Err(err) => {
                completion.poison(format!("full read failed for {path}: {err}"));
            }
        }
        // Step callbacks after progress.
        sync.step_io_callbacks();
    }

    async fn process_full_write(
        path: &str,
        content: &Vec<u8>,
        completion: turso_sync_sdk_kit::sync_engine_io::SyncEngineIoCompletion<Bytes>,
        sync: &turso_sync_sdk_kit::rsapi::TursoDatabaseSync<Bytes>,
    ) {
        // Write the whole content in one go (non-chunked)
        match tokio::fs::write(path, content).await {
            Ok(_) => {
                // For full write there is no data to stream back; just finish.
                completion.done();
            }
            Err(err) => {
                completion.poison(format!("full write failed for {path}: {err}"));
            }
        }
        // Step callbacks after progress.
        sync.step_io_callbacks();
    }
}

fn sync_tls_config() -> std::io::Result<rustls::ClientConfig> {
    use hyper_rustls::ConfigBuilderExt;

    let native = tls_client_builder()?.with_native_roots();
    #[cfg(target_os = "android")]
    if native.is_err()
        && std::env::var_os("SSL_CERT_FILE").is_none()
        && std::env::var_os("SSL_CERT_DIR").is_none()
    {
        let apex = std::path::Path::new("/apex/com.android.conscrypt/cacerts");
        let system = std::path::Path::new("/system/etc/security/cacerts");
        let has_apex_certs = apex
            .read_dir()
            .map(|mut entries| entries.next().is_some())
            .unwrap_or(false);
        return android_tls_config(if has_apex_certs { apex } else { system });
    }

    Ok(native?.with_no_client_auth())
}

#[cfg(any(target_os = "android", test))]
fn android_tls_config(cert_dir: &std::path::Path) -> std::io::Result<rustls::ClientConfig> {
    let loaded = rustls_native_certs::load_certs_from_paths(None, Some(cert_dir));
    if !loaded.errors.is_empty() {
        tracing::warn!(errors = ?loaded.errors, "Android root CA certificate loading errors");
    }
    let mut roots = rustls::RootCertStore::empty();
    roots.add_parsable_certificates(loaded.certs);
    if roots.is_empty() {
        return Err(std::io::Error::new(
            ErrorKind::NotFound,
            format!(
                "no valid root CA certificates in {} (errors: {:?})",
                cert_dir.display(),
                loaded.errors
            ),
        ));
    }
    Ok(tls_client_builder()?
        .with_root_certificates(roots)
        .with_no_client_auth())
}

/// Starts a TLS client config with an explicit crypto provider. Without one,
/// rustls panics when it finds zero or more than one provider in the build.
fn tls_client_builder(
) -> std::io::Result<rustls::ConfigBuilder<rustls::ClientConfig, rustls::WantsVerifier>> {
    rustls::ClientConfig::builder_with_provider(tls_crypto_provider())
        .with_safe_default_protocol_versions()
        .map_err(std::io::Error::other)
}

/// Returns the process-level crypto provider if the application installed
/// one, else the provider that the `tls-*` features select.
fn tls_crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    if let Some(provider) = rustls::crypto::CryptoProvider::get_default() {
        return provider.clone();
    }
    #[cfg(feature = "tls-aws-lc")]
    return Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    #[cfg(all(feature = "tls-ring", not(feature = "tls-aws-lc")))]
    return Arc::new(rustls::crypto::ring::default_provider());
}

#[cfg(test)]
mod tests {
    use anyhow::{anyhow, Context, Result};
    use rand::{distr::Alphanumeric, Rng};
    use reqwest::Client;
    use serde_json::json;
    use std::{
        env,
        path::{Path, PathBuf},
        process::{Child, Command, Stdio},
        thread::sleep,
        time::{Duration, Instant},
    };
    use tempfile::TempDir;
    use turso_sync_sdk_kit::rsapi::PartialBootstrapStrategy;

    use crate::sync::PartialSyncOpts;
    use crate::{Rows, Value};

    const ADMIN_URL: &str = "http://localhost:8081";
    const USER_URL: &str = "http://localhost:8080";

    #[tokio::test]
    async fn local_encryption_requires_a_shared_cipher_before_io() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("missing-cipher.db");
        let result = super::Builder::new_remote(path.to_str().unwrap())
            .experimental_sync_encryption(true)
            .with_local_encryption_key("16".repeat(32))
            .build()
            .await;
        assert!(
            matches!(result, Err(crate::Error::Error(message)) if message.contains("requires a shared cipher"))
        );
        assert!(!path.exists());
    }

    #[test]
    fn missing_native_roots_returns_build_error() {
        const CHILD: &str = "TURSO_TEST_MISSING_NATIVE_ROOTS";
        if env::var_os(CHILD).is_none() {
            let dir = TempDir::new().unwrap();
            let cert_file = dir.path().join("empty.pem");
            std::fs::write(&cert_file, "").unwrap();
            let status = Command::new(env::current_exe().unwrap())
                .args([
                    "--exact",
                    "sync::tests::missing_native_roots_returns_build_error",
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .env("SSL_CERT_FILE", cert_file)
                .env("SSL_CERT_DIR", dir.path())
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }

        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let dir = TempDir::new().unwrap();
            let path = dir.path().join("local.db");
            let result = tokio::time::timeout(
                Duration::from_secs(5),
                crate::sync::Builder::new_remote(path.to_str().unwrap())
                    .with_remote_url("https://localhost:1")
                    .bootstrap_if_empty(false)
                    .build(),
            )
            .await
            .expect("build must return a certificate error instead of hanging");
            let Err(err) = result else {
                panic!("build must reject an empty root certificate store");
            };
            assert!(
                err.to_string()
                    .contains("failed to load native root CA certificates"),
                "unexpected error: {err}"
            );
        });
    }

    #[test]
    fn native_tls_preserves_certificate_overrides() {
        const CHILD: &str = "TURSO_TEST_CERTIFICATE_OVERRIDE";
        if env::var_os(CHILD).is_none() {
            for mode in ["file", "directory", "untrusted"] {
                let dir = TempDir::new().unwrap();
                let cert = if mode == "untrusted" {
                    include_str!("../tests/fixtures/tls/untrusted-ca.pem")
                } else {
                    include_str!("../tests/fixtures/tls/ca.pem")
                };
                let cert_file = dir.path().join("ca.pem");
                std::fs::write(&cert_file, cert).unwrap();
                let mut child = Command::new(env::current_exe().unwrap());
                child
                    .args([
                        "--exact",
                        "sync::tests::native_tls_preserves_certificate_overrides",
                        "--nocapture",
                    ])
                    .env(CHILD, mode)
                    .env_remove("SSL_CERT_FILE")
                    .env_remove("SSL_CERT_DIR");
                if mode == "directory" {
                    child.env("SSL_CERT_DIR", dir.path());
                } else {
                    child.env("SSL_CERT_FILE", cert_file);
                }
                assert!(child.status().unwrap().success(), "override mode: {mode}");
            }
            return;
        }

        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let tls = super::sync_tls_config().unwrap();
            let result = test_https_request(tls.clone(), "localhost").await;
            if env::var(CHILD).unwrap() == "untrusted" {
                assert!(result.is_err(), "an untrusted server must be rejected");
            } else {
                assert_eq!(result.unwrap(), hyper::StatusCode::OK);
                assert!(test_https_request(tls, "127.0.0.1").await.is_err());
            }
        });
    }

    #[tokio::test]
    async fn android_tls_verifies_certificates() {
        let dir = TempDir::new().unwrap();
        let cert_file = dir.path().join("ca.pem");
        assert!(super::android_tls_config(dir.path()).is_err());
        std::fs::write(&cert_file, "not a certificate").unwrap();
        assert!(super::android_tls_config(dir.path()).is_err());
        std::fs::write(&cert_file, include_str!("../tests/fixtures/tls/ca.pem")).unwrap();
        let tls = super::android_tls_config(dir.path()).unwrap();
        assert_eq!(
            test_https_request(tls.clone(), "localhost").await.unwrap(),
            hyper::StatusCode::OK
        );
        assert!(test_https_request(tls, "127.0.0.1").await.is_err());
        std::fs::write(
            &cert_file,
            include_str!("../tests/fixtures/tls/untrusted-ca.pem"),
        )
        .unwrap();
        let tls = super::android_tls_config(dir.path()).unwrap();
        assert!(test_https_request(tls, "localhost").await.is_err());
    }

    // A server that follows client order, as rustls does, picks the first
    // group that both sides support. Classical X25519 first would let a
    // passive attacker record traffic and decrypt it later.
    #[cfg(feature = "tls-aws-lc")]
    #[test]
    fn sync_tls_offers_post_quantum_key_exchange_first() {
        let config = super::tls_client_builder()
            .unwrap()
            .with_root_certificates(rustls::RootCertStore::empty())
            .with_no_client_auth();
        let mut client = rustls::ClientConnection::new(
            std::sync::Arc::new(config),
            "localhost".try_into().unwrap(),
        )
        .unwrap();
        let mut hello = Vec::new();
        client.write_tls(&mut hello).unwrap();
        let mut acceptor = rustls::server::Acceptor::default();
        acceptor.read_tls(&mut hello.as_slice()).unwrap();
        let accepted = acceptor
            .accept()
            .map_err(|(err, _)| err)
            .unwrap()
            .expect("the client must send a whole ClientHello");
        let groups = accepted.client_hello().named_groups().unwrap();
        assert_eq!(groups.first(), Some(&rustls::NamedGroup::X25519MLKEM768));
    }

    #[cfg(target_os = "android")]
    #[tokio::test]
    async fn sync_build_uses_android_system_roots() {
        assert!(env::var_os("SSL_CERT_FILE").is_none());
        assert!(env::var_os("SSL_CERT_DIR").is_none());
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("local.db");
        let db = tokio::time::timeout(
            Duration::from_secs(5),
            crate::sync::Builder::new_remote(path.to_str().unwrap())
                .with_remote_url("https://localhost:1")
                .bootstrap_if_empty(false)
                .build(),
        )
        .await
        .expect("Android sync build must not hang")
        .expect("Android system certificates must load without environment overrides");
        let conn = db.connect().await.unwrap();
        conn.execute("CREATE TABLE t(x)", ()).await.unwrap();
    }

    async fn test_https_request(
        tls: rustls::ClientConfig,
        host: &str,
    ) -> std::result::Result<hyper::StatusCode, hyper_util::client::legacy::Error> {
        use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let cert =
            CertificateDer::from_pem_slice(include_bytes!("../tests/fixtures/tls/localhost.pem"))
                .unwrap();
        let key =
            PrivateKeyDer::from_pem_slice(include_bytes!("../tests/fixtures/tls/localhost.key"))
                .unwrap();
        let server_tls = rustls::ServerConfig::builder_with_provider(super::tls_crypto_provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(server_tls));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let Ok(mut stream) = acceptor.accept(stream).await else {
                return;
            };
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(stream.read_u8().await.unwrap());
            }
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
        });
        let https = hyper_rustls::HttpsConnectorBuilder::new()
            .with_tls_config(tls)
            .https_or_http()
            .enable_http1()
            .build();
        let client =
            hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
                .build(https);
        let request = hyper::Request::get(format!("https://{host}:{port}/"))
            .body(super::ChunkedBody::new(bytes::Bytes::new()))
            .unwrap();
        let result = tokio::time::timeout(Duration::from_secs(5), client.request(request))
            .await
            .expect("loopback HTTPS request must finish")
            .map(|response| response.status());
        server.abort();
        result
    }

    fn random_str() -> String {
        rand::rng()
            .sample_iter(&Alphanumeric)
            .take(8)
            .map(char::from)
            .collect()
    }

    // Regression test for a Windows panic: hyper turns each body frame into
    // one IoSlice, and IoSlice::new panics on Windows for buffers larger than
    // u32::MAX. The request body must therefore never yield a frame that big.
    #[test]
    fn http_body_never_yields_a_frame_larger_than_the_frame_limit() {
        use std::pin::Pin;
        use std::task::{Context, Poll, Waker};

        use hyper::body::Body;

        use crate::sync::{ChunkedBody, MAX_BODY_FRAME_SIZE};

        let payload = bytes::Bytes::from(vec![7u8; MAX_BODY_FRAME_SIZE * 2 + 123]);
        let mut body = ChunkedBody::new(payload.clone());
        let mut cx = Context::from_waker(Waker::noop());
        let mut collected = Vec::with_capacity(payload.len());
        loop {
            match Pin::new(&mut body).poll_frame(&mut cx) {
                Poll::Ready(Some(Ok(frame))) => {
                    let data = frame.into_data().expect("body yields only data frames");
                    assert!(data.len() <= MAX_BODY_FRAME_SIZE);
                    collected.extend_from_slice(&data);
                }
                Poll::Ready(None) => break,
                Poll::Ready(Some(Err(err))) => match err {},
                Poll::Pending => panic!("in-memory body must never be pending"),
            }
        }
        assert_eq!(collected, payload);
        assert!(body.is_end_stream());
    }

    #[test]
    fn normalize_base_url_schemes() {
        use crate::sync::normalize_base_url;

        assert_eq!(
            normalize_base_url("libsql://db.turso.io").unwrap(),
            "https://db.turso.io"
        );
        assert_eq!(
            normalize_base_url("turso://db.turso.io").unwrap(),
            "https://db.turso.io"
        );
        assert_eq!(
            normalize_base_url("https://db.turso.io/").unwrap(),
            "https://db.turso.io"
        );
        assert_eq!(
            normalize_base_url("http://localhost:8080").unwrap(),
            "http://localhost:8080"
        );
        assert!(normalize_base_url("ftp://db.turso.io").is_err());
    }

    #[test]
    fn experimental_features_string_composition() {
        use crate::sync::Builder;

        assert_eq!(
            Builder::new_remote(":memory:")
                .experimental_sync_encryption(true)
                .experimental_features_string()
                .as_deref(),
            Some("sync_encryption")
        );
        assert!(Builder::new_remote(":memory:")
            .experimental_sync_encryption(true)
            .experimental_sync_encryption(false)
            .experimental_features_string()
            .is_none());

        // No features enabled -> no experimental_features string at all.
        assert_eq!(
            Builder::new_remote(":memory:").experimental_features_string(),
            None
        );

        // Generated columns are always enabled, so the method adds nothing.
        assert_eq!(
            Builder::new_remote(":memory:")
                .experimental_generated_columns(true)
                .experimental_features_string(),
            None
        );

        // A single feature.
        assert_eq!(
            Builder::new_remote(":memory:")
                .experimental_index_method(true)
                .experimental_features_string()
                .as_deref(),
            Some("index_method")
        );

        // Multiple features are emitted in a stable, comma-separated order
        // using the exact tokens the core parser understands.
        assert_eq!(
            Builder::new_remote(":memory:")
                .experimental_attach(true)
                .experimental_custom_types(true)
                .experimental_index_method(true)
                .experimental_materialized_views(true)
                .experimental_vacuum(true)
                .experimental_autovacuum(true)
                .experimental_multiprocess_wal(true)
                .experimental_without_rowid(true)
                .experimental_features_string()
                .as_deref(),
            Some(
                "attach,custom_types,index_method,views,vacuum,autovacuum,multiprocess_wal,without_rowid"
            )
        );
    }

    #[test]
    fn logical_mvcc_pull_defaults_to_auto_detection() {
        use crate::sync::Builder;

        assert_eq!(Builder::new_remote(":memory:").logical_mvcc_pull, None);
        assert_eq!(
            Builder::new_remote(":memory:")
                .with_logical_mvcc_pull(true)
                .logical_mvcc_pull,
            Some(true)
        );
        assert_eq!(
            Builder::new_remote(":memory:")
                .with_logical_mvcc_pull(false)
                .logical_mvcc_pull,
            Some(false)
        );
    }

    async fn handle_response(resp: reqwest::Response) -> Result<()> {
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();

        if status == 400 && text.contains("already exists") {
            return Ok(());
        }

        if !status.is_success() {
            return Err(anyhow!("request failed: {status} {text}"));
        }

        Ok(())
    }

    pub struct TursoServer {
        user_url: String,
        db_url: String,
        host: String,
        db_prefix: String,
        server: Option<Child>,
        _sync_dir_created_by_harness: Option<TempDir>,
        client: Client,
    }

    impl TursoServer {
        pub async fn new() -> Result<Self> {
            Self::new_with_ports(std::iter::repeat_with(random_port)).await
        }

        /// Like `new`, but a local server tries the ports from `ports` in order.
        async fn new_with_ports(ports: impl Iterator<Item = u16>) -> Result<Self> {
            let client = Client::new();

            if env::var("LOCAL_SYNC_SERVER").is_err() {
                let name = random_str();
                let tokens: Vec<&str> = USER_URL.split("://").collect();

                handle_response(
                    client
                        .post(format!("{ADMIN_URL}/v1/tenants/{name}"))
                        .send()
                        .await?,
                )
                .await?;
                handle_response(
                    client
                        .post(format!("{ADMIN_URL}/v1/tenants/{name}/groups/{name}"))
                        .send()
                        .await?,
                )
                .await?;
                handle_response(
                    client
                        .post(format!(
                            "{ADMIN_URL}/v1/tenants/{name}/groups/{name}/databases/{name}"
                        ))
                        .send()
                        .await?,
                )
                .await?;

                Ok(Self {
                    user_url: USER_URL.to_string(),
                    db_url: format!("{}://{}--{}--{}.{}", tokens[0], name, name, name, tokens[1]),
                    host: format!("{name}--{name}--{name}.localhost"),
                    db_prefix: String::new(),
                    server: None,
                    _sync_dir_created_by_harness: None,
                    client,
                })
            } else {
                let server_bin = env::var("LOCAL_SYNC_SERVER").unwrap();

                let sync_dir = env::var("LOCAL_SYNC_SERVER_DIR")
                    .is_ok()
                    .then(|| TempDir::new().context("failed to create --sync-dir tempdir"))
                    .transpose()?;
                let dir_mode = sync_dir.is_some();
                // In single-database mode the server opens a file in a tempdir
                // instead of :memory:, so that the database path it reports
                // tells this server apart from servers of other tests.
                let data_dir = match sync_dir {
                    Some(dir) => dir,
                    None => TempDir::new().context("failed to create sync database tempdir")?,
                };
                let data_dir_path = data_dir.path().canonicalize()?;

                // The random port can be unusable: Windows runners reserve
                // large chunks of 10_000..=65_535 for Hyper-V (bind fails with
                // WSAEACCES), and concurrently running tests can collide on
                // the same port. In both cases the server child exits right
                // away, so waiting for readiness without watching the child
                // hangs the test forever. Detect child exit and retry with a
                // fresh port instead.
                const SPAWN_ATTEMPTS: u32 = 10;
                const READY_TIMEOUT: Duration = Duration::from_secs(60);
                for (attempt, port) in (1..=SPAWN_ATTEMPTS).zip(ports) {
                    let mut args = vec!["--sync-server".to_string(), format!("0.0.0.0:{port}")];
                    if dir_mode {
                        args.push("--sync-dir".to_string());
                        args.push(data_dir.path().to_string_lossy().into_owned());
                    } else {
                        // One file per port: a child of an earlier attempt
                        // can still hold its file open.
                        let db_path = data_dir.path().join(format!("{port}.db"));
                        args.push(db_path.to_string_lossy().into_owned());
                    }

                    // IMPORTANT: do not use Stdio::piped() here. Nothing reads from
                    // those pipes, so once the kernel pipe buffer (~64 KiB on Linux)
                    // fills, the child blocks forever inside write() and stops
                    // servicing HTTP requests, deadlocking sync operations in
                    // long-running tests like test_sync_parallel_writes_with_sync_ops.
                    let mut child = Command::new(&server_bin)
                        .args(&args)
                        .stdout(Stdio::null())
                        .stderr(Stdio::null())
                        .spawn()
                        .context("failed to spawn local sync server")?;

                    let user_url = format!("http://localhost:{port}");

                    // wait for server readiness
                    let started = Instant::now();
                    loop {
                        if client.get(&user_url).send().await.is_ok() {
                            let db_prefix = if dir_mode {
                                format!("/db/{}", random_str().to_ascii_lowercase())
                            } else {
                                String::new()
                            };
                            let db_url = format!("{user_url}{db_prefix}");
                            let mut server = Self {
                                user_url,
                                db_url,
                                host: String::new(),
                                db_prefix,
                                server: Some(child),
                                _sync_dir_created_by_harness: None,
                                client: client.clone(),
                            };
                            // When a server of another test already listens on
                            // the port, it answers the GET above and the child
                            // fails to bind and exits. Accept the server only
                            // if its database is in this harness's directory.
                            match server.main_db_file().await {
                                Ok(file) if file.starts_with(&data_dir_path) => {
                                    server._sync_dir_created_by_harness = Some(data_dir);
                                    return Ok(server);
                                }
                                other => eprintln!(
                                    "port {port} is served by another sync server: {other:?} \
                                     (attempt {attempt}/{SPAWN_ATTEMPTS})"
                                ),
                            }
                            // Dropping the server kills the child.
                            break;
                        }
                        match child
                            .try_wait()
                            .context("failed to poll local sync server")?
                        {
                            Some(status) => {
                                // Child exited (most likely the port was
                                // reserved or already taken): retry.
                                eprintln!(
                                    "local sync server on port {port} exited with {status} \
                                     before becoming ready (attempt {attempt}/{SPAWN_ATTEMPTS})"
                                );
                                break;
                            }
                            None => {
                                if started.elapsed() > READY_TIMEOUT {
                                    let _ = child.kill();
                                    let _ = child.wait();
                                    return Err(anyhow!(
                                        "local sync server on port {port} did not become ready \
                                         within {READY_TIMEOUT:?}"
                                    ));
                                }
                            }
                        }
                        sleep(Duration::from_millis(100));
                    }
                }
                Err(anyhow!(
                    "local sync server failed to start after {SPAWN_ATTEMPTS} attempts"
                ))
            }
        }

        pub fn db_url(&self) -> &str {
            &self.db_url
        }

        /// Returns the canonical path of the file that holds the main
        /// database of the server.
        async fn main_db_file(&self) -> Result<PathBuf> {
            let rows = self.db_sql("PRAGMA database_list").await?;
            let file = rows
                .iter()
                .find_map(|row| match row.as_slice() {
                    [_, Value::Text(name), Value::Text(file)] if name == "main" => Some(file),
                    _ => None,
                })
                .ok_or_else(|| anyhow!("no main database in {rows:?}"))?;
            Ok(Path::new(file).canonicalize()?)
        }

        pub async fn db_sql(&self, sql: &str) -> Result<Vec<Vec<Value>>> {
            let resp = self
                .client
                .post(format!("{}{}/v2/pipeline", self.user_url, self.db_prefix))
                .header("Host", &self.host)
                .json(&json!({
                    "requests": [{
                        "type": "execute",
                        "stmt": { "sql": sql }
                    }]
                }))
                .send()
                .await?
                .error_for_status()?;

            let value: serde_json::Value = resp.json().await?;

            let result = &value["results"][0];
            if result["type"] != "ok" {
                return Err(anyhow!("remote sql execution failed: {value}"));
            }

            let rows = result["response"]["result"]["rows"]
                .as_array()
                .ok_or_else(|| anyhow!("invalid response shape"))?;

            Ok(rows
                .iter()
                .map(|row| {
                    row.as_array()
                        .unwrap()
                        .iter()
                        .map(|cell| match cell["value"].clone() {
                            serde_json::Value::Null => Value::Null,
                            serde_json::Value::Number(number) => {
                                if number.is_i64() {
                                    Value::Integer(number.as_i64().unwrap())
                                } else {
                                    Value::Real(number.as_f64().unwrap())
                                }
                            }
                            serde_json::Value::String(s) => Value::Text(s),
                            _ => panic!("unexpected json output"),
                        })
                        .collect()
                })
                .collect())
        }
    }

    impl Drop for TursoServer {
        fn drop(&mut self) {
            if let Some(child) = &mut self.server {
                let _ = child.kill();
            }
        }
    }

    fn random_port() -> u16 {
        rand::rng().random_range(10_000..=65_535)
    }

    async fn all_rows(mut rows: Rows) -> Result<Vec<Vec<Value>>> {
        let mut result = Vec::new();
        while let Some(row) = rows.next().await? {
            result.push(row.values.into_iter().map(|x| x.into()).collect());
        }
        Ok(result)
    }

    #[test]
    pub fn test_sync_concurrent_operations_do_not_deadlock() {
        let _ = tracing_subscriber::fmt::try_init();
        let server_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let server = server_runtime.block_on(async {
            let server = TursoServer::new().await.unwrap();
            server.db_sql("CREATE TABLE t(x)").await.unwrap();
            server
        });
        let db_url = server.db_url().to_string();

        run_with_deadline(2, Duration::from_secs(30), || async move {
            let db = crate::sync::Builder::new_remote(":memory:")
                .with_remote_url(db_url)
                .build()
                .await
                .unwrap();
            let conn = db.connect().await.unwrap();
            conn.execute("INSERT INTO t VALUES (1), (2), (3)", ())
                .await
                .unwrap();

            let mut tasks = Vec::new();
            for i in 0..16 {
                let db = db.clone();
                tasks.push(tokio::spawn(async move {
                    match i % 4 {
                        0 => db.push().await,
                        1 => db.pull().await.map(|_| ()),
                        2 => db.connect().await.map(|_| ()),
                        _ => db.stats().await.map(|_| ()),
                    }
                }));
            }
            for task in tasks {
                task.await.unwrap().unwrap();
            }
        });

        let rows = server_runtime
            .block_on(server.db_sql("SELECT count(*) FROM t"))
            .unwrap();
        assert_eq!(rows, vec![vec![Value::Text("3".to_string())]]);
    }

    #[test]
    pub fn test_sync_every_operation_started_during_push_fails_fast() {
        let _ = tracing_subscriber::fmt::try_init();
        let server_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let server = server_runtime.block_on(async {
            let server = TursoServer::new().await.unwrap();
            server.db_sql("CREATE TABLE t(x)").await.unwrap();
            server
        });
        let db_url = server.db_url().to_string();

        run_with_deadline(1, Duration::from_secs(30), || async move {
            let db = crate::sync::Builder::new_remote(":memory:")
                .with_remote_url(db_url)
                .build()
                .await
                .unwrap();

            let push = db.sync.push_changes();
            assert!(matches!(
                push.resume().unwrap(),
                turso_sdk_kit::rsapi::TursoStatusCode::Io
            ));

            for (name, op) in [
                ("checkpoint", db.sync.checkpoint()),
                ("wait_changes", db.sync.wait_changes()),
                ("push_changes", db.sync.push_changes()),
                ("connect", db.sync.connect()),
                ("stats", db.sync.stats()),
            ] {
                let error = op.resume().err().unwrap_or_else(|| {
                    panic!("{name} started while a push was in progress");
                });
                assert!(
                    error
                        .to_string()
                        .contains("another sync operation is in progress"),
                    "{name} failed with an unexpected error: {error}"
                );
            }

            super::drive_operation(push, db.io.clone()).await.unwrap();
            super::drive_operation_result(db.sync.connect(), db.io.clone())
                .await
                .unwrap();
            super::drive_operation_result(db.sync.stats(), db.io.clone())
                .await
                .unwrap();
            db.push().await.unwrap();
        });
    }

    #[test]
    pub fn test_sync_dropping_a_started_operation_releases_the_gate() {
        let _ = tracing_subscriber::fmt::try_init();
        let server_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let server = server_runtime.block_on(async {
            let server = TursoServer::new().await.unwrap();
            server.db_sql("CREATE TABLE t(x)").await.unwrap();
            server
        });
        let db_url = server.db_url().to_string();

        run_with_deadline(1, Duration::from_secs(30), || async move {
            let db = crate::sync::Builder::new_remote(":memory:")
                .with_remote_url(db_url)
                .build()
                .await
                .unwrap();

            for op in [
                db.sync.push_changes(),
                db.sync.wait_changes(),
                db.sync.checkpoint(),
            ] {
                let _ = op.resume();
                drop(op);
                db.push().await.unwrap();
            }
        });
    }

    #[tokio::test]
    pub async fn test_sync_server_skips_a_port_served_by_another_server() {
        let other = TursoServer::new().await.unwrap();
        other.db_sql("CREATE TABLE t(x)").await.unwrap();
        let other_port: u16 = other.user_url.rsplit(':').next().unwrap().parse().unwrap();

        let ports = std::iter::once(other_port).chain(std::iter::repeat_with(random_port));
        let server = TursoServer::new_with_ports(ports).await.unwrap();
        assert_ne!(server.db_url(), other.db_url());
        // The database of the new server is empty.
        server.db_sql("CREATE TABLE t(x)").await.unwrap();
    }

    fn run_with_deadline<F, Fut>(worker_threads: usize, deadline: Duration, test: F)
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = ()>,
    {
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(worker_threads)
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(test());
            let _ = done_tx.send(());
        });
        match done_rx.recv_timeout(deadline) {
            Ok(()) => {}
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                panic!("sync operations deadlocked: test did not finish within {deadline:?}")
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                panic!("test panicked on its runtime thread")
            }
        }
    }

    #[tokio::test]
    pub async fn test_sync_bootstrap() {
        let _ = tracing_subscriber::fmt::try_init();
        let server = TursoServer::new().await.unwrap();
        server.db_sql("CREATE TABLE t(x)").await.unwrap();
        server
            .db_sql("INSERT INTO t VALUES ('hello'), ('turso'), ('sync')")
            .await
            .unwrap();
        server.db_sql("SELECT * FROM t").await.unwrap();
        let db = crate::sync::Builder::new_remote(":memory:")
            .with_remote_url(server.db_url())
            .build()
            .await
            .unwrap();
        let conn = db.connect().await.unwrap();
        let rows = conn.query("SELECT * FROM t", ()).await.unwrap();
        let all = all_rows(rows).await.unwrap();
        assert_eq!(
            all,
            vec![
                vec![Value::Text("hello".to_string())],
                vec![Value::Text("turso".to_string())],
                vec![Value::Text("sync".to_string())],
            ]
        );
    }

    #[tokio::test]
    pub async fn test_sync_bootstrap_parallel_chunks() {
        let _ = tracing_subscriber::fmt::try_init();
        let server = TursoServer::new().await.unwrap();
        server
            .db_sql("CREATE TABLE t(x INTEGER PRIMARY KEY, y BLOB)")
            .await
            .unwrap();
        server
            .db_sql("INSERT INTO t SELECT value, randomblob(1024) FROM generate_series(1, 200)")
            .await
            .unwrap();
        // The token provider runs at the start of every HTTP request. It
        // stays open for 20 ms and records how many calls were open together.
        let open = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let max_open = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let db = crate::sync::Builder::new_remote(":memory:")
            .with_remote_url(server.db_url())
            .with_pull_bytes_threshold(8192)
            .with_pull_parallel_requests(4)
            .with_auth_token_fn({
                let open = open.clone();
                let max_open = max_open.clone();
                move || {
                    let open = open.clone();
                    let max_open = max_open.clone();
                    async move {
                        let now = open.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                        max_open.fetch_max(now, std::sync::atomic::Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        open.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                        Ok("token".to_string())
                    }
                }
            })
            .build()
            .await
            .unwrap();
        assert_eq!(max_open.load(std::sync::atomic::Ordering::SeqCst), 4);
        let conn = db.connect().await.unwrap();
        let rows = conn
            .query("SELECT COUNT(*), SUM(x), SUM(length(y)) FROM t", ())
            .await
            .unwrap();
        let all = all_rows(rows).await.unwrap();
        assert_eq!(
            all,
            vec![vec![
                Value::Integer(200),
                Value::Integer(20100),
                Value::Integer(200 * 1024)
            ]]
        );
        let rows = conn.query("PRAGMA integrity_check", ()).await.unwrap();
        let all = all_rows(rows).await.unwrap();
        assert_eq!(all, vec![vec![Value::Text("ok".to_string())]]);
    }

    #[tokio::test]
    pub async fn test_sync_bootstrap_persistence() {
        let _ = tracing_subscriber::fmt::try_init();
        let dir = TempDir::new().unwrap();
        let server = TursoServer::new().await.unwrap();
        server.db_sql("CREATE TABLE t(x)").await.unwrap();
        server
            .db_sql("INSERT INTO t VALUES ('hello'), ('turso'), ('sync')")
            .await
            .unwrap();
        server.db_sql("SELECT * FROM t").await.unwrap();
        let db = crate::sync::Builder::new_remote(dir.path().join("local.db").to_str().unwrap())
            .with_remote_url(server.db_url())
            .build()
            .await
            .unwrap();
        let conn = db.connect().await.unwrap();
        let rows = conn.query("SELECT * FROM t", ()).await.unwrap();
        let all = all_rows(rows).await.unwrap();
        assert_eq!(
            all,
            vec![
                vec![Value::Text("hello".to_string())],
                vec![Value::Text("turso".to_string())],
                vec![Value::Text("sync".to_string())],
            ]
        );
    }

    #[tokio::test]
    pub async fn test_sync_config_persistence() {
        let _ = tracing_subscriber::fmt::try_init();
        let dir = TempDir::new().unwrap();
        let server = TursoServer::new().await.unwrap();
        server.db_sql("CREATE TABLE t(x)").await.unwrap();
        server.db_sql("INSERT INTO t VALUES (42)").await.unwrap();
        {
            let db1 =
                crate::sync::Builder::new_remote(dir.path().join("local.db").to_str().unwrap())
                    .with_remote_url(server.db_url())
                    .build()
                    .await
                    .unwrap();
            let conn = db1.connect().await.unwrap();
            let rows = conn.query("SELECT * FROM t", ()).await.unwrap();
            let all = all_rows(rows).await.unwrap();
            assert_eq!(all, vec![vec![Value::Integer(42)],]);
        }
        server.db_sql("INSERT INTO t VALUES (41)").await.unwrap();
        {
            let db2 =
                crate::sync::Builder::new_remote(dir.path().join("local.db").to_str().unwrap())
                    .build()
                    .await
                    .unwrap();
            db2.pull().await.unwrap();
            let conn = db2.connect().await.unwrap();
            let rows = conn.query("SELECT * FROM t", ()).await.unwrap();
            let all = all_rows(rows).await.unwrap();
            assert_eq!(
                all,
                vec![vec![Value::Integer(42)], vec![Value::Integer(41)],]
            );
        }
    }

    #[tokio::test]
    pub async fn test_sync_pull() {
        let _ = tracing_subscriber::fmt::try_init();
        let server = TursoServer::new().await.unwrap();
        server.db_sql("CREATE TABLE t(x)").await.unwrap();
        server
            .db_sql("INSERT INTO t VALUES ('hello'), ('turso'), ('sync')")
            .await
            .unwrap();
        server.db_sql("SELECT * FROM t").await.unwrap();
        let db = crate::sync::Builder::new_remote(":memory:")
            .with_remote_url(server.db_url())
            .build()
            .await
            .unwrap();
        let conn = db.connect().await.unwrap();
        let rows = conn.query("SELECT * FROM t", ()).await.unwrap();
        let all = all_rows(rows).await.unwrap();
        assert_eq!(
            all,
            vec![
                vec![Value::Text("hello".to_string())],
                vec![Value::Text("turso".to_string())],
                vec![Value::Text("sync".to_string())],
            ]
        );

        server
            .db_sql("INSERT INTO t VALUES ('pull works')")
            .await
            .unwrap();

        let rows = conn.query("SELECT * FROM t", ()).await.unwrap();
        let all = all_rows(rows).await.unwrap();
        assert_eq!(
            all,
            vec![
                vec![Value::Text("hello".to_string())],
                vec![Value::Text("turso".to_string())],
                vec![Value::Text("sync".to_string())],
            ]
        );

        db.pull().await.unwrap();

        let rows = conn.query("SELECT * FROM t", ()).await.unwrap();
        let all = all_rows(rows).await.unwrap();
        assert_eq!(
            all,
            vec![
                vec![Value::Text("hello".to_string())],
                vec![Value::Text("turso".to_string())],
                vec![Value::Text("sync".to_string())],
                vec![Value::Text("pull works".to_string())],
            ]
        );
    }

    #[tokio::test]
    pub async fn test_sync_pull_no_changes_updates_last_pull_unix_time() {
        let _ = tracing_subscriber::fmt::try_init();
        let server = TursoServer::new().await.unwrap();
        server.db_sql("CREATE TABLE t(x)").await.unwrap();
        server.db_sql("INSERT INTO t VALUES (1)").await.unwrap();

        let db = crate::sync::Builder::new_remote(":memory:")
            .with_remote_url(server.db_url())
            .build()
            .await
            .unwrap();

        let before = db.stats().await.unwrap().last_pull_unix_time.unwrap();

        // unix time has 1s resolution - wait long enough for the timestamp to advance
        tokio::time::sleep(Duration::from_millis(1500)).await;

        // remote has no new changes since bootstrap - pull is a no-op
        assert!(!db.pull().await.unwrap());

        let after = db.stats().await.unwrap().last_pull_unix_time.unwrap();
        assert!(
            after > before,
            "last_pull_unix_time must advance after a no-op pull: before={before}, after={after}"
        );
    }

    #[tokio::test]
    pub async fn test_sync_push() {
        let _ = tracing_subscriber::fmt::try_init();
        let server = TursoServer::new().await.unwrap();
        server.db_sql("CREATE TABLE t(x)").await.unwrap();
        server
            .db_sql("INSERT INTO t VALUES ('hello'), ('turso'), ('sync')")
            .await
            .unwrap();
        server.db_sql("SELECT * FROM t").await.unwrap();
        let db = crate::sync::Builder::new_remote(":memory:")
            .with_remote_url(server.db_url())
            .build()
            .await
            .unwrap();
        let conn = db.connect().await.unwrap();
        let rows = conn.query("SELECT * FROM t", ()).await.unwrap();
        let all = all_rows(rows).await.unwrap();
        assert_eq!(
            all,
            vec![
                vec![Value::Text("hello".to_string())],
                vec![Value::Text("turso".to_string())],
                vec![Value::Text("sync".to_string())],
            ]
        );

        conn.execute("INSERT INTO t VALUES ('push works')", ())
            .await
            .unwrap();

        let all = server.db_sql("SELECT * FROM t").await.unwrap();
        assert_eq!(
            all,
            vec![
                vec![Value::Text("hello".to_string())],
                vec![Value::Text("turso".to_string())],
                vec![Value::Text("sync".to_string())],
            ]
        );

        db.push().await.unwrap();

        let rows = conn.query("SELECT * FROM t", ()).await.unwrap();
        let all = all_rows(rows).await.unwrap();
        assert_eq!(
            all,
            vec![
                vec![Value::Text("hello".to_string())],
                vec![Value::Text("turso".to_string())],
                vec![Value::Text("sync".to_string())],
                vec![Value::Text("push works".to_string())],
            ]
        );
    }

    #[tokio::test]
    pub async fn test_sync_checkpoint() {
        let _ = tracing_subscriber::fmt::try_init();
        let server = TursoServer::new().await.unwrap();
        let db = crate::sync::Builder::new_remote(":memory:")
            .with_remote_url(server.db_url())
            .build()
            .await
            .unwrap();
        let conn = db.connect().await.unwrap();
        conn.execute("CREATE TABLE t(x)", ()).await.unwrap();
        for i in 0..1024 {
            conn.execute("INSERT INTO t VALUES (?)", (i,))
                .await
                .unwrap();
        }

        let stats1 = db.stats().await.unwrap();
        assert!(stats1.main_wal_size > 1024 * 1024);
        db.checkpoint().await.unwrap();
        let stats2 = db.stats().await.unwrap();
        assert!(stats2.main_wal_size < 8 * 1024);
    }

    #[tokio::test]
    pub async fn test_sync_partial() {
        let _ = tracing_subscriber::fmt::try_init();
        let server = TursoServer::new().await.unwrap();
        server.db_sql("CREATE TABLE t(x)").await.unwrap();
        server
            .db_sql("INSERT INTO t SELECT randomblob(1024) FROM generate_series(1, 2000)")
            .await
            .unwrap();
        {
            let full_db = crate::sync::Builder::new_remote(":memory:")
                .with_remote_url(server.db_url())
                .build()
                .await
                .unwrap();
            let conn = full_db.connect().await.unwrap();
            let _ = all_rows(
                conn.query("SELECT LENGTH(x) FROM t LIMIT 1", ())
                    .await
                    .unwrap(),
            )
            .await
            .unwrap();
            assert!(full_db.stats().await.unwrap().network_received_bytes > 2000 * 1024);
        }
        {
            let partial_db = crate::sync::Builder::new_remote(":memory:")
                .with_remote_url(server.db_url())
                .with_partial_sync_opts_experimental(PartialSyncOpts {
                    bootstrap_strategy: Some(PartialBootstrapStrategy::Prefix {
                        length: 128 * 1024,
                    }),
                    segment_size: 128 * 1024,
                    prefetch: false,
                })
                .build()
                .await
                .unwrap();
            let conn = partial_db.connect().await.unwrap();
            let _ = all_rows(
                conn.query("SELECT LENGTH(x) FROM t LIMIT 1", ())
                    .await
                    .unwrap(),
            )
            .await
            .unwrap();
            assert!(partial_db.stats().await.unwrap().network_received_bytes < 256 * (1024 + 10));
            let before = tokio::time::Instant::now();
            let all = all_rows(
                conn.query("SELECT SUM(LENGTH(x)) FROM t", ())
                    .await
                    .unwrap(),
            )
            .await
            .unwrap();
            println!(
                "duration: {:?}",
                tokio::time::Instant::now().duration_since(before)
            );
            assert_eq!(all, vec![vec![Value::Integer(2000 * 1024)]]);
            assert!(partial_db.stats().await.unwrap().network_received_bytes > 2000 * 1024);
        }
    }

    #[tokio::test]
    pub async fn test_sync_partial_segment_size() {
        let _ = tracing_subscriber::fmt::try_init();
        let server = TursoServer::new().await.unwrap();
        server.db_sql("CREATE TABLE t(x)").await.unwrap();
        server
            .db_sql("INSERT INTO t SELECT randomblob(1024) FROM generate_series(1, 256)")
            .await
            .unwrap();
        {
            let full_db = crate::sync::Builder::new_remote(":memory:")
                .with_remote_url(server.db_url())
                .build()
                .await
                .unwrap();
            let conn = full_db.connect().await.unwrap();
            let _ = all_rows(
                conn.query("SELECT LENGTH(x) FROM t LIMIT 1", ())
                    .await
                    .unwrap(),
            )
            .await
            .unwrap();
            assert!(full_db.stats().await.unwrap().network_received_bytes > 256 * 1024);
        }
        {
            let partial_db = crate::sync::Builder::new_remote(":memory:")
                .with_remote_url(server.db_url())
                .with_partial_sync_opts_experimental(PartialSyncOpts {
                    bootstrap_strategy: Some(PartialBootstrapStrategy::Prefix {
                        length: 128 * 1024,
                    }),
                    segment_size: 4 * 1024,
                    prefetch: false,
                })
                .build()
                .await
                .unwrap();
            let conn = partial_db.connect().await.unwrap();
            let _ = all_rows(
                conn.query("SELECT LENGTH(x) FROM t LIMIT 1", ())
                    .await
                    .unwrap(),
            )
            .await
            .unwrap();
            assert!(partial_db.stats().await.unwrap().network_received_bytes < 128 * 1024 * 3 / 2);
            let before = tokio::time::Instant::now();
            let all = all_rows(
                conn.query("SELECT SUM(LENGTH(x)) FROM t", ())
                    .await
                    .unwrap(),
            )
            .await
            .unwrap();
            println!(
                "duration segment size: {:?}",
                tokio::time::Instant::now().duration_since(before)
            );
            assert_eq!(all, vec![vec![Value::Integer(256 * 1024)]]);
            assert!(partial_db.stats().await.unwrap().network_received_bytes > 256 * 1024);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    pub async fn test_sync_partial_prefetch() {
        let _ = tracing_subscriber::fmt::try_init();
        let server = TursoServer::new().await.unwrap();
        server.db_sql("CREATE TABLE t(x)").await.unwrap();
        server
            .db_sql("INSERT INTO t SELECT randomblob(1024) FROM generate_series(1, 2000)")
            .await
            .unwrap();
        {
            let full_db = crate::sync::Builder::new_remote(":memory:")
                .with_remote_url(server.db_url())
                .build()
                .await
                .unwrap();
            let conn = full_db.connect().await.unwrap();
            let _ = all_rows(
                conn.query("SELECT LENGTH(x) FROM t LIMIT 1", ())
                    .await
                    .unwrap(),
            )
            .await
            .unwrap();
            assert!(full_db.stats().await.unwrap().network_received_bytes > 2000 * 1024);
        }
        {
            let partial_db = crate::sync::Builder::new_remote(":memory:")
                .with_remote_url(server.db_url())
                .with_partial_sync_opts_experimental(PartialSyncOpts {
                    bootstrap_strategy: Some(PartialBootstrapStrategy::Prefix {
                        length: 128 * 1024,
                    }),
                    segment_size: 128 * 1024,
                    prefetch: true,
                })
                .build()
                .await
                .unwrap();
            let conn = partial_db.connect().await.unwrap();
            let _ = all_rows(
                conn.query("SELECT LENGTH(x) FROM t LIMIT 1", ())
                    .await
                    .unwrap(),
            )
            .await
            .unwrap();
            assert!(partial_db.stats().await.unwrap().network_received_bytes < 1300 * (1024 + 10));
            let before = tokio::time::Instant::now();
            let all = all_rows(
                conn.query("SELECT SUM(LENGTH(x)) FROM t", ())
                    .await
                    .unwrap(),
            )
            .await
            .unwrap();
            println!(
                "duration prefetch: {:?}",
                tokio::time::Instant::now().duration_since(before)
            );
            assert_eq!(all, vec![vec![Value::Integer(2000 * 1024)]]);
            assert!(partial_db.stats().await.unwrap().network_received_bytes > 2000 * 1024);
        }
    }

    /// A partial-sync replica on a real file uses `SparseLinuxIo`, unlike the
    /// `:memory:` replicas the other partial-sync tests build. Checkpointing
    /// twice must work: the first call folds the WAL frames and truncates the
    /// WAL file to zero bytes, the second call runs with an empty WAL.
    ///
    /// Linux-only: elsewhere a file-backed partial replica gets `PlatformIO`,
    /// whose `has_hole` panics, so partial sync needs a memory database there.
    #[tokio::test]
    #[cfg(target_os = "linux")]
    pub async fn test_sync_partial_checkpoint_with_empty_wal() {
        let _ = tracing_subscriber::fmt::try_init();
        let server = TursoServer::new().await.unwrap();
        server.db_sql("CREATE TABLE t(x)").await.unwrap();
        server
            .db_sql("INSERT INTO t SELECT randomblob(1024) FROM generate_series(1, 2000)")
            .await
            .unwrap();

        let dir = TempDir::new().unwrap();
        let path = dir.path().join("partial.db");
        let wal_path = dir.path().join("partial.db-wal");
        let db = crate::sync::Builder::new_remote(path.to_str().unwrap())
            .with_remote_url(server.db_url())
            .with_partial_sync_opts_experimental(PartialSyncOpts {
                bootstrap_strategy: Some(PartialBootstrapStrategy::Prefix { length: 128 * 1024 }),
                segment_size: 128 * 1024,
                prefetch: false,
            })
            .build()
            .await
            .unwrap();

        let conn = db.connect().await.unwrap();
        conn.execute("INSERT INTO t VALUES (randomblob(1024))", ())
            .await
            .unwrap();
        assert!(
            std::fs::metadata(&wal_path).unwrap().len() > 0,
            "local write must leave frames in the main WAL"
        );

        db.checkpoint().await.unwrap();
        assert_eq!(
            std::fs::metadata(&wal_path).unwrap().len(),
            0,
            "checkpoint must leave an empty main WAL file"
        );

        db.checkpoint().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    pub async fn test_sync_parallel_writes_with_sync_ops() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;
        use tokio::sync::Mutex as TokioMutex;

        let _ = tracing_subscriber::fmt::try_init();
        let server = TursoServer::new().await.unwrap();

        let db = crate::sync::Builder::new_remote(":memory:")
            .with_remote_url(server.db_url())
            .build()
            .await
            .unwrap();

        let conn = db.connect().await.unwrap();
        conn.execute(
            "CREATE TABLE test_data (id INTEGER PRIMARY KEY AUTOINCREMENT, payload TEXT NOT NULL)",
            (),
        )
        .await
        .unwrap();

        // ~200KB payload per row
        let payload = "X".repeat(200 * 1024);

        let done = Arc::new(AtomicBool::new(false));
        let sync_lock = Arc::new(TokioMutex::new(()));

        // Spawn periodic push/pull/checkpoint task (sequential, guarded by sync_lock)
        let sync_db = db.clone();
        let sync_done = done.clone();
        let sync_lock_clone = sync_lock.clone();
        let sync_task = tokio::spawn(async move {
            let mut cycle = 0u32;
            while !sync_done.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let _guard = sync_lock_clone.lock().await;
                eprintln!("sync cycle {cycle}: push");
                if let Err(e) = sync_db.push().await {
                    eprintln!("push error (cycle {cycle}): {e}");
                }
                eprintln!("sync cycle {cycle}: pull");
                if let Err(e) = sync_db.pull().await {
                    eprintln!("pull error (cycle {cycle}): {e}");
                }
                eprintln!("sync cycle {cycle}: checkpoint");
                if let Err(e) = sync_db.checkpoint().await {
                    eprintln!("checkpoint error (cycle {cycle}): {e}");
                }
                cycle += 1;
            }
            cycle
        });

        // Parallel writes: 4 connections, each inserting 5 rows (~200KB each)
        let mut write_handles = Vec::new();
        let mut connections = Vec::new();
        let (conn_cnt, iterations_cnt, after_cnt) = (8u32, 100u32, 100u32);
        for _ in 0..conn_cnt {
            let db = db.clone();
            let conn = db.connect().await.unwrap();
            conn.execute("PRAGMA busy_timeout=5000", ()).await.unwrap();
            connections.push(Some((db, conn)));
        }
        for conn_id in 0..conn_cnt {
            let (_, conn) = connections[conn_id as usize].take().unwrap();
            let payload = payload.clone();
            write_handles.push(tokio::spawn(async move {
                for row_id in 0..iterations_cnt {
                    let tag = format!("conn{conn_id}_row{row_id}");
                    let data = format!("{tag}_{payload}");
                    loop {
                        match conn
                            .execute(
                                "INSERT INTO test_data (payload) VALUES (?)",
                                crate::params::Params::Positional(vec![Value::Text(data.clone())]),
                            )
                            .await
                        {
                            Ok(_) => break,
                            Err(crate::Error::Busy(_)) => {
                                tokio::time::sleep(Duration::from_millis(10)).await;
                                continue;
                            }
                            Err(e) => panic!("insert failed (conn{conn_id}, row{row_id}): {e:?}"),
                        }
                    }
                }
            }));
        }
        for h in write_handles {
            h.await.unwrap();
        }

        // Sequential writes: 3 more large inserts
        for i in 0..after_cnt {
            let data = format!("sequential_{i}_{payload}");
            // A running pull or checkpoint makes inserts fail with Busy right away.
            loop {
                let result = conn
                    .execute(
                        "INSERT INTO test_data (payload) VALUES (?)",
                        crate::params::Params::Positional(vec![Value::Text(data.clone())]),
                    )
                    .await;
                match result {
                    Err(crate::Error::Busy(_)) => {
                        tokio::time::sleep(Duration::from_millis(10)).await
                    }
                    result => {
                        result.unwrap();
                        break;
                    }
                }
            }
        }

        // Signal sync task to stop and wait for it
        done.store(true, Ordering::Relaxed);
        let sync_cycles = sync_task.await.unwrap();
        eprintln!("completed {sync_cycles} sync cycles during writes");

        let rows = conn
            .query("SELECT count(*) FROM test_data", ())
            .await
            .unwrap();
        let all = all_rows(rows).await.unwrap();
        assert_eq!(
            all,
            vec![vec![Value::Integer(
                (after_cnt + conn_cnt * iterations_cnt) as i64
            )]]
        );

        // Report WAL size via stats
        let stats = db.stats().await.unwrap();
        eprintln!(
            "WAL size after all writes: {} bytes ({:.2} KB)",
            stats.main_wal_size,
            stats.main_wal_size as f64 / 1024.0
        );
    }

    /// Reproducer for schema-divergence during sync.
    ///
    /// 1. Bootstrap a local client from the remote (table `t` with some rows).
    /// 2. Push + pull so both sides are even.
    /// 3. Locally: insert more rows, CREATE two new tables, insert into all three tables.
    /// 4. Add data on the remote side (simulating another client).
    /// 5. Push the local changes so the remote has the new schema too.
    /// 6. Pull into the local client – this must succeed despite the schema having changed.
    #[tokio::test]
    pub async fn test_sync_pull_after_local_ddl_and_remote_writes() {
        let _ = tracing_subscriber::fmt::try_init();
        let server = TursoServer::new().await.unwrap();

        server
            .db_sql("CREATE TABLE t(x TEXT PRIMARY KEY, y)")
            .await
            .unwrap();
        server
            .db_sql("INSERT INTO t VALUES ('a', '1'), ('b', '2'), ('c', '3')")
            .await
            .unwrap();

        let db = crate::sync::Builder::new_remote(":memory:")
            .with_remote_url(server.db_url())
            .build()
            .await
            .unwrap();
        let conn = db.connect().await.unwrap();

        let rows = all_rows(conn.query("SELECT * FROM t", ()).await.unwrap())
            .await
            .unwrap();
        assert_eq!(rows.len(), 3);

        db.push().await.unwrap();
        db.pull().await.unwrap();

        conn.execute(
            "INSERT INTO t VALUES ('d', '4-local'), ('e', '5-local')",
            (),
        )
        .await
        .unwrap();

        conn.execute("CREATE TABLE t2(y INTEGER, z TEXT)", ())
            .await
            .unwrap();
        conn.execute("CREATE TABLE t3(id INTEGER PRIMARY KEY, payload TEXT)", ())
            .await
            .unwrap();
        conn.execute("INSERT INTO t2 VALUES (1, 'hello'), (2, 'world')", ())
            .await
            .unwrap();
        conn.execute(
            "INSERT INTO t3 VALUES (100, 'payload1'), (200, 'payload2')",
            (),
        )
        .await
        .unwrap();

        server
            .db_sql("INSERT INTO t VALUES ('e', '5-remote'), ('f', '6-remote')")
            .await
            .unwrap();

        db.pull().await.unwrap();

        let rows_t = all_rows(
            conn.query("SELECT x, y FROM t ORDER BY x", ())
                .await
                .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(
            rows_t,
            vec![
                vec![Value::Text("a".to_string()), Value::Text("1".to_string())],
                vec![Value::Text("b".to_string()), Value::Text("2".to_string())],
                vec![Value::Text("c".to_string()), Value::Text("3".to_string())],
                vec![
                    Value::Text("d".to_string()),
                    Value::Text("4-local".to_string())
                ],
                vec![
                    Value::Text("e".to_string()),
                    Value::Text("5-local".to_string())
                ],
                vec![
                    Value::Text("f".to_string()),
                    Value::Text("6-remote".to_string())
                ],
            ]
        );

        let rows_t2 = all_rows(
            conn.query("SELECT y, z FROM t2 ORDER BY y", ())
                .await
                .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(
            rows_t2,
            vec![
                vec![Value::Integer(1), Value::Text("hello".to_string())],
                vec![Value::Integer(2), Value::Text("world".to_string())],
            ]
        );

        let rows_t3 = all_rows(
            conn.query("SELECT id, payload FROM t3 ORDER BY id", ())
                .await
                .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(
            rows_t3,
            vec![
                vec![Value::Integer(100), Value::Text("payload1".to_string())],
                vec![Value::Integer(200), Value::Text("payload2".to_string())],
            ]
        );
    }

    /// Pull test: remote adds a column that local already has.
    /// The pull must succeed (idempotent ALTER TABLE ADD COLUMN).
    #[tokio::test]
    pub async fn test_sync_pull_alter_table_add_column_idempotent() {
        let _ = tracing_subscriber::fmt::try_init();
        let server = TursoServer::new().await.unwrap();

        // Remote: create table with 2 columns and insert data
        server
            .db_sql("CREATE TABLE t(x TEXT PRIMARY KEY, y TEXT)")
            .await
            .unwrap();
        server
            .db_sql("INSERT INTO t VALUES ('a', 'alpha')")
            .await
            .unwrap();

        // Local: bootstrap from remote
        let db = crate::sync::Builder::new_remote(":memory:")
            .with_remote_url(server.db_url())
            .build()
            .await
            .unwrap();
        let conn = db.connect().await.unwrap();

        let rows = all_rows(conn.query("SELECT x, y FROM t", ()).await.unwrap())
            .await
            .unwrap();
        assert_eq!(
            rows,
            vec![vec![
                Value::Text("a".to_string()),
                Value::Text("alpha".to_string())
            ]]
        );

        // Both sides independently add the same column z
        server
            .db_sql("ALTER TABLE t ADD COLUMN z TEXT")
            .await
            .unwrap();
        server
            .db_sql("INSERT INTO t VALUES ('b', 'beta', 'from-remote')")
            .await
            .unwrap();

        conn.execute("ALTER TABLE t ADD COLUMN z TEXT", ())
            .await
            .unwrap();

        // Pull should succeed despite both sides having column z
        db.pull().await.unwrap();

        // Verify local data is accessible after pull
        let rows = all_rows(
            conn.query("SELECT x, y, z FROM t ORDER BY x", ())
                .await
                .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][0], Value::Text("a".to_string()));
        assert_eq!(rows[1][0], Value::Text("b".to_string()));
        assert_eq!(rows[1][2], Value::Text("from-remote".to_string()));
    }

    /// Push test: local adds a column that remote already has.
    /// The push must succeed (the batch skips ALTER TABLE ADD COLUMN when remote has the column).
    #[tokio::test]
    pub async fn test_sync_push_alter_table_add_column_idempotent() {
        let _ = tracing_subscriber::fmt::try_init();
        let server = TursoServer::new().await.unwrap();

        // Remote: create table with 2 columns and insert data
        server
            .db_sql("CREATE TABLE t(x TEXT PRIMARY KEY, y TEXT)")
            .await
            .unwrap();
        server
            .db_sql("INSERT INTO t VALUES ('a', 'alpha')")
            .await
            .unwrap();

        // Local: bootstrap from remote
        let db = crate::sync::Builder::new_remote(":memory:")
            .with_remote_url(server.db_url())
            .build()
            .await
            .unwrap();
        let conn = db.connect().await.unwrap();

        let rows = all_rows(conn.query("SELECT x, y FROM t", ()).await.unwrap())
            .await
            .unwrap();
        assert_eq!(
            rows,
            vec![vec![
                Value::Text("a".to_string()),
                Value::Text("alpha".to_string())
            ]]
        );

        // Remote adds column z first
        server
            .db_sql("ALTER TABLE t ADD COLUMN z TEXT")
            .await
            .unwrap();

        // Local also adds column z and inserts data
        conn.execute("ALTER TABLE t ADD COLUMN z TEXT", ())
            .await
            .unwrap();
        conn.execute("INSERT INTO t VALUES ('b', 'beta', 'from-local')", ())
            .await
            .unwrap();

        // Push should succeed despite remote already having column z
        db.push().await.unwrap();

        // Verify the data row made it to remote
        let remote_rows = server
            .db_sql("SELECT x, y, z FROM t ORDER BY x")
            .await
            .unwrap();
        assert_eq!(remote_rows.len(), 2);
        assert_eq!(remote_rows[1][0], Value::Text("b".to_string()));
        assert_eq!(remote_rows[1][1], Value::Text("beta".to_string()));
        assert_eq!(remote_rows[1][2], Value::Text("from-local".to_string()));
    }

    /// Push test: remote rejects ALTER TABLE ADD COLUMN for a reason other than
    /// an existing column. The push must fail and the remote must stay unchanged.
    #[tokio::test]
    pub async fn test_sync_push_alter_table_add_column_error_fails_push() {
        let _ = tracing_subscriber::fmt::try_init();
        // Each ALTER TABLE passes locally, but fails on the remote: the first two
        // because the remote table has a row that this replica did not pull, the
        // last because the remote no longer has the table.
        for (remote_sql, alter, expected_error) in [
            (
                "INSERT INTO t VALUES ('remote')",
                "ALTER TABLE t ADD COLUMN c TEXT DEFAULT CURRENT_TIMESTAMP",
                "Cannot add a column with non-constant default",
            ),
            (
                "INSERT INTO t VALUES ('remote')",
                "ALTER TABLE t ADD COLUMN d TEXT NOT NULL",
                "Cannot add a NOT NULL column with default value NULL",
            ),
            (
                "DROP TABLE t",
                "ALTER TABLE t ADD COLUMN e TEXT",
                "no such table",
            ),
        ] {
            let server = TursoServer::new().await.unwrap();
            server
                .db_sql("CREATE TABLE t (x TEXT PRIMARY KEY)")
                .await
                .unwrap();
            let db = crate::sync::Builder::new_remote(":memory:")
                .with_remote_url(server.db_url())
                .build()
                .await
                .unwrap();
            let conn = db.connect().await.unwrap();
            server.db_sql(remote_sql).await.unwrap();
            conn.execute(alter, ()).await.unwrap();

            let err = db.push().await.unwrap_err().to_string();
            assert!(err.contains(expected_error), "{alter}: {err}");
            // the remote must not commit the rest of the batch: if it records the
            // change id of the ALTER TABLE, the next push sends only the INSERT
            conn.execute("INSERT INTO t VALUES ('local', 'v')", ())
                .await
                .unwrap();
            let err = db.push().await.unwrap_err().to_string();
            assert!(err.contains(expected_error), "{alter}: {err}");
            if remote_sql != "DROP TABLE t" {
                let remote_columns = server
                    .db_sql("SELECT name FROM pragma_table_info('t')")
                    .await
                    .unwrap();
                assert_eq!(
                    remote_columns,
                    vec![vec![Value::Text("x".to_string())]],
                    "{alter}"
                );
                let remote_rows = server.db_sql("SELECT x FROM t").await.unwrap();
                assert_eq!(
                    remote_rows,
                    vec![vec![Value::Text("remote".to_string())]],
                    "{alter}"
                );
            }
        }
    }

    /// Push test: ALTER TABLE ADD COLUMN gets to the remote for column names
    /// that the remote could confuse with something else: `rowid` (the implicit
    /// rowid of the table) and names with quotes.
    #[tokio::test]
    pub async fn test_sync_push_alter_table_add_column_special_names() {
        let _ = tracing_subscriber::fmt::try_init();
        let server = TursoServer::new().await.unwrap();
        server
            .db_sql(r#"CREATE TABLE "t ""1" (x TEXT PRIMARY KEY)"#)
            .await
            .unwrap();
        let db = crate::sync::Builder::new_remote(":memory:")
            .with_remote_url(server.db_url())
            .build()
            .await
            .unwrap();
        let conn = db.connect().await.unwrap();
        conn.execute(r#"ALTER TABLE "t ""1" ADD COLUMN rowid TEXT"#, ())
            .await
            .unwrap();
        conn.execute(r#"ALTER TABLE "t ""1" ADD COLUMN 'c''1' TEXT"#, ())
            .await
            .unwrap();
        conn.execute(r#"INSERT INTO "t ""1" VALUES ('a', 'b', 'c')"#, ())
            .await
            .unwrap();
        db.push().await.unwrap();
        // A second push replays nothing; the remote must not change.
        db.push().await.unwrap();

        let remote_columns = server
            .db_sql(r#"SELECT name FROM pragma_table_info('t "1')"#)
            .await
            .unwrap();
        assert_eq!(
            remote_columns,
            vec![
                vec![Value::Text("x".to_string())],
                vec![Value::Text("rowid".to_string())],
                vec![Value::Text("c'1".to_string())],
            ]
        );
        let remote_rows = server.db_sql(r#"SELECT * FROM "t ""1""#).await.unwrap();
        assert_eq!(
            remote_rows,
            vec![vec![
                Value::Text("a".to_string()),
                Value::Text("b".to_string()),
                Value::Text("c".to_string()),
            ]]
        );
    }

    /// Pull test: local and remote drop the same column, then local pulls.
    /// Local replays its own DROP COLUMN after the remote changes, so the
    /// replay must skip a column that the table no longer has.
    #[tokio::test]
    async fn test_sync_pull_drop_column_that_remote_dropped() {
        let _ = tracing_subscriber::fmt::try_init();
        let server = TursoServer::new().await.unwrap();
        server
            .db_sql("CREATE TABLE t(x TEXT PRIMARY KEY, y TEXT, b TEXT)")
            .await
            .unwrap();

        let db = crate::sync::Builder::new_remote(":memory:")
            .with_remote_url(server.db_url())
            .build()
            .await
            .unwrap();
        let conn = db.connect().await.unwrap();

        server.db_sql("ALTER TABLE t DROP COLUMN b").await.unwrap();
        conn.execute("ALTER TABLE t DROP COLUMN b", ())
            .await
            .unwrap();
        conn.execute("INSERT INTO t(x, y) VALUES ('b', 'beta')", ())
            .await
            .unwrap();

        db.pull().await.unwrap();
        let mut rows = conn
            .query("SELECT name FROM pragma_table_info('t') ORDER BY cid", ())
            .await
            .unwrap();
        let mut columns = Vec::new();
        while let Some(row) = rows.next().await.unwrap() {
            columns.push(row.get::<String>(0).unwrap());
        }
        assert_eq!(columns, vec!["x".to_string(), "y".to_string()]);
        let mut rows = conn.query("SELECT x, y FROM t", ()).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<String>(0).unwrap(), "b");
        assert_eq!(row.get::<String>(1).unwrap(), "beta");
        assert!(rows.next().await.unwrap().is_none());

        db.push().await.unwrap();
        assert_eq!(
            server.db_sql("SELECT x, y FROM t").await.unwrap(),
            vec![vec![
                Value::Text("b".to_string()),
                Value::Text("beta".to_string())
            ]]
        );
    }

    /// Push test: local drops a table, an index or a column, and the remote
    /// either still has it or already dropped it (e.g. another client pushed
    /// the same migration first). The push must succeed, the object must be
    /// gone from the remote, and the other changes must reach the remote.
    #[tokio::test]
    async fn test_sync_push_drop_idempotent() {
        let _ = tracing_subscriber::fmt::try_init();
        let cases = [
            (
                "CREATE TABLE old(v TEXT)",
                "DROP TABLE old",
                "SELECT 1 FROM sqlite_schema WHERE name = 'old'",
            ),
            (
                "CREATE INDEX t_y ON t(y)",
                "DROP INDEX t_y",
                "SELECT 1 FROM sqlite_schema WHERE name = 't_y'",
            ),
            (
                "ALTER TABLE t ADD COLUMN z TEXT",
                "ALTER TABLE t DROP COLUMN z",
                "SELECT 1 FROM pragma_table_info('t') WHERE name = 'z'",
            ),
            // these names also refer to the rowid of t
            (
                "ALTER TABLE t ADD COLUMN rowid TEXT",
                "ALTER TABLE t DROP COLUMN rowid",
                "SELECT 1 FROM pragma_table_info('t') WHERE name = 'rowid'",
            ),
            (
                "ALTER TABLE t ADD COLUMN OID TEXT",
                "ALTER TABLE t DROP COLUMN OID",
                "SELECT 1 FROM pragma_table_info('t') WHERE name = 'OID'",
            ),
            (
                "ALTER TABLE t ADD COLUMN _rowid_ TEXT",
                "ALTER TABLE t DROP COLUMN _rowid_",
                "SELECT 1 FROM pragma_table_info('t') WHERE name = '_rowid_'",
            ),
        ];
        for (create, drop, find_dropped) in cases {
            for remote_drops_first in [false, true] {
                let server = TursoServer::new().await.unwrap();
                server
                    .db_sql("CREATE TABLE t(x TEXT PRIMARY KEY, y TEXT)")
                    .await
                    .unwrap();
                server.db_sql(create).await.unwrap();

                let db = crate::sync::Builder::new_remote(":memory:")
                    .with_remote_url(server.db_url())
                    .build()
                    .await
                    .unwrap();
                let conn = db.connect().await.unwrap();

                if remote_drops_first {
                    server.db_sql(drop).await.unwrap();
                }
                conn.execute(drop, ()).await.unwrap();
                conn.execute("INSERT INTO t(x, y) VALUES ('b', 'beta')", ())
                    .await
                    .unwrap();

                let result = db.push().await;
                assert!(
                    result.is_ok(),
                    "{drop} (remote_drops_first={remote_drops_first}): push failed: {result:?}"
                );
                assert_eq!(
                    server.db_sql(find_dropped).await.unwrap(),
                    Vec::<Vec<Value>>::new(),
                    "{drop} (remote_drops_first={remote_drops_first})"
                );
                assert_eq!(
                    server.db_sql("SELECT x, y FROM t").await.unwrap(),
                    vec![vec![
                        Value::Text("b".to_string()),
                        Value::Text("beta".to_string())
                    ]],
                    "{drop} (remote_drops_first={remote_drops_first})"
                );
            }
        }
    }

    /// Push test: a step fails before a DROP COLUMN that the remote already ran.
    /// The push skips the DROP COLUMN, but must not commit the steps after it.
    #[tokio::test]
    async fn test_sync_push_skipped_drop_column_does_not_hide_error() {
        let _ = tracing_subscriber::fmt::try_init();
        let server = TursoServer::new().await.unwrap();
        server
            .db_sql("CREATE TABLE t(x TEXT PRIMARY KEY, z TEXT)")
            .await
            .unwrap();
        let db = crate::sync::Builder::new_remote(":memory:")
            .with_remote_url(server.db_url())
            .build()
            .await
            .unwrap();
        let conn = db.connect().await.unwrap();

        server.db_sql("ALTER TABLE t DROP COLUMN z").await.unwrap();
        server
            .db_sql("INSERT INTO t VALUES ('remote')")
            .await
            .unwrap();
        // the remote rejects this statement because its table has a row
        conn.execute("ALTER TABLE t ADD COLUMN n TEXT NOT NULL", ())
            .await
            .unwrap();
        conn.execute("ALTER TABLE t DROP COLUMN z", ())
            .await
            .unwrap();
        conn.execute("CREATE TABLE later(v TEXT)", ())
            .await
            .unwrap();

        // the second push fails too, because the remote did not record the change
        // id of the first one
        for _ in 0..2 {
            let err = db.push().await.unwrap_err().to_string();
            assert!(err.contains("Cannot add a NOT NULL column"), "{err}");
            assert_eq!(
                server
                    .db_sql("SELECT 1 FROM sqlite_schema WHERE name = 'later'")
                    .await
                    .unwrap(),
                Vec::<Vec<Value>>::new()
            );
        }
    }

    /// Local and remote run migrations that share a DROP. The push, with or
    /// without a pull before it, must skip each DROP that has no object left, and
    /// the other changes must reach the remote.
    #[tokio::test]
    async fn test_sync_migration_with_drop_that_remote_ran() {
        let _ = tracing_subscriber::fmt::try_init();
        const DROP_COLUMN: &str = "ALTER TABLE t DROP COLUMN b";
        const ADD_COLUMN: &str = "ALTER TABLE t ADD COLUMN z TEXT";
        const DROP_TABLE: &str = "DROP TABLE t";
        const CREATE_TABLE: &str = "CREATE TABLE t2(id INTEGER, a TEXT, b TEXT)";
        let cases: [(&[&str], &[&str]); 7] = [
            (&[DROP_COLUMN, ADD_COLUMN], &[DROP_COLUMN, ADD_COLUMN]),
            (&[DROP_COLUMN], &[DROP_COLUMN, ADD_COLUMN]),
            (&[DROP_COLUMN, DROP_TABLE], &[DROP_COLUMN, DROP_TABLE]),
            (&[DROP_COLUMN, DROP_TABLE], &[DROP_COLUMN]),
            (&[DROP_COLUMN], &[DROP_COLUMN, DROP_TABLE]),
            (&[DROP_TABLE, CREATE_TABLE], &[DROP_TABLE, CREATE_TABLE]),
            (&[DROP_TABLE], &[DROP_TABLE, CREATE_TABLE]),
        ];
        for (local, remote) in cases {
            for (mvcc, pulls) in [(false, 0), (false, 2), (true, 0), (true, 2)] {
                let context = format!("local={local:?}, remote={remote:?}, mvcc={mvcc}, {pulls}");
                let server = TursoServer::new().await.unwrap();
                if mvcc {
                    server.db_sql("PRAGMA journal_mode = 'mvcc'").await.unwrap();
                }
                for sql in [
                    "CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT, b TEXT)",
                    "CREATE TABLE log(v TEXT)",
                ] {
                    server.db_sql(sql).await.unwrap();
                }
                let db = crate::sync::Builder::new_remote(":memory:")
                    .with_remote_url(server.db_url())
                    .build()
                    .await
                    .unwrap();
                let conn = db.connect().await.unwrap();
                for sql in local {
                    conn.execute(sql, ()).await.unwrap();
                }
                conn.execute("INSERT INTO log VALUES ('b')", ())
                    .await
                    .unwrap();
                for sql in remote {
                    server.db_sql(sql).await.unwrap();
                }

                for i in 0..pulls {
                    // a new remote change makes each pull replay the local changes
                    server
                        .db_sql(&format!("CREATE TABLE fresh{i}(v TEXT)"))
                        .await
                        .unwrap();
                    db.pull().await.expect(&context);
                }
                db.push().await.expect(&context);
                db.pull().await.expect(&context);
                assert_eq!(
                    server.db_sql("SELECT v FROM log").await.unwrap(),
                    vec![vec![Value::Text("b".to_string())]],
                    "{context}"
                );
                assert_eq!(
                    server
                        .db_sql("SELECT 1 FROM pragma_table_info('t') WHERE name = 'b'")
                        .await
                        .unwrap(),
                    Vec::<Vec<Value>>::new(),
                    "{context}"
                );
            }
        }
    }

    /// Read-only consumer: pull + checkpoint loop with concurrent readers must
    /// not panic with `frame_count must be not less than frame_watermark` when
    /// a checkpoint backfills every frame and the next write tx restarts the
    /// WAL header behind a stale sync-engine watermark.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    pub async fn test_sync_pull_panics_after_full_backfill() {
        use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
        use std::sync::Arc;

        let _ = tracing_subscriber::fmt::try_init();
        let dir = TempDir::new().unwrap();
        let server = TursoServer::new().await.unwrap();

        let db = crate::sync::Builder::new_remote(dir.path().join("local.db").to_str().unwrap())
            .with_remote_url(server.db_url())
            .build()
            .await
            .unwrap();

        server.db_sql("CREATE TABLE t(y BLOB)").await.unwrap();
        db.pull().await.unwrap();

        // Read-only consumer: only opens a connection and queries.
        let conn = db.connect().await.unwrap();

        // Spawn random readers on independent connections that race against
        // the pull+checkpoint loop. Each reader picks a random query out of a
        // small set, sleeps a random short interval, and verifies that the
        // observed row count never goes backward and never exceeds what the
        // pull loop has already applied.
        let done = Arc::new(AtomicBool::new(false));
        let applied_total = Arc::new(AtomicI64::new(0));
        let mut readers = Vec::new();
        for _ in 0..4 {
            let reader_conn = db.connect().await.unwrap();
            let done = done.clone();
            let applied_total = applied_total.clone();
            readers.push(tokio::spawn(async move {
                let mut last_seen: i64 = 0;
                while !done.load(Ordering::Relaxed) {
                    let sleep_ms = rand::rng().random_range(0..=4);
                    tokio::time::sleep(Duration::from_millis(sleep_ms)).await;

                    let sql = match rand::rng().random_range(0..3) {
                        0 => "SELECT count(*) FROM t",
                        1 => "SELECT count(length(y)) FROM t",
                        _ => "SELECT count(*) FROM t WHERE length(y) > 0",
                    };
                    let rows = match reader_conn.query(sql, ()).await {
                        Ok(rows) => rows,
                        // Acceptable transient errors during pull/checkpoint;
                        // anything else (including the WAL panic) propagates.
                        Err(crate::Error::Busy(_)) => continue,
                        Err(e) => panic!("reader query failed: {e:?}"),
                    };
                    let all = match all_rows(rows).await {
                        Ok(all) => all,
                        Err(e)
                            if e.downcast_ref::<crate::Error>()
                                .is_some_and(|error| matches!(error, crate::Error::Busy(_))) =>
                        {
                            continue;
                        }
                        Err(e) => panic!("reader query failed: {e:?}"),
                    };
                    let Value::Integer(n) = all[0][0] else {
                        panic!("unexpected reader value: {:?}", all[0][0]);
                    };
                    let upper = applied_total.load(Ordering::Acquire);
                    assert!(
                        n >= last_seen && n <= upper,
                        "reader saw inconsistent count {n}, last_seen={last_seen}, upper={upper}"
                    );
                    last_seen = n;
                }
            }));
        }

        let mut total: i64 = 0;
        for _ in 0..25 {
            let cnt: u16 = rand::rng().random_range(1..=16);
            let size: u32 = rand::rng().random_range(1..=4 * 1024);

            server
                .db_sql(&format!(
                    "INSERT INTO t SELECT randomblob({size}) FROM generate_series(1, {cnt})"
                ))
                .await
                .unwrap();
            total += cnt as i64;

            applied_total.store(total, Ordering::Release);
            loop {
                match db.pull().await {
                    Ok(_) => break,
                    Err(e) if super::is_sync_busy_error(&e) => {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    Err(e) => panic!("pull failed: {e:?}"),
                }
            }

            let _ = db.checkpoint().await;

            let rows = all_rows(conn.query("SELECT count(*) FROM t", ()).await.unwrap())
                .await
                .unwrap();
            assert_eq!(rows, vec![vec![Value::Integer(total)]]);
        }

        done.store(true, Ordering::Relaxed);
        for h in readers {
            h.await.unwrap();
        }
    }

    /// Spin up a minimal mock HTTP server that captures the headers of every
    /// request, returns 500, and closes the connection. Returns the bound URL
    /// and a snapshot handle.
    async fn spawn_mock_http_server() -> (
        String,
        std::sync::Arc<std::sync::Mutex<Vec<Vec<String>>>>,
        std::sync::Arc<tokio::sync::Notify>,
    ) {
        use std::sync::Arc as StdArc;
        use std::sync::Mutex as StdMutex;
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;
        use tokio::sync::Notify;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let url = format!("http://127.0.0.1:{port}");

        let captured: StdArc<StdMutex<Vec<Vec<String>>>> = StdArc::new(StdMutex::new(Vec::new()));
        let notify = StdArc::new(Notify::new());

        let server_captured = captured.clone();
        let server_notify = notify.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let captured = server_captured.clone();
                let notify = server_notify.clone();
                tokio::spawn(async move {
                    let (read_half, mut write_half) = socket.split();
                    let mut reader = BufReader::new(read_half);
                    let mut headers = Vec::new();
                    loop {
                        let mut line = String::new();
                        match reader.read_line(&mut line).await {
                            Ok(0) => return,
                            Ok(_) => {
                                if line == "\r\n" || line == "\n" {
                                    break;
                                }
                                headers.push(line.trim_end().to_string());
                            }
                            Err(_) => return,
                        }
                    }
                    captured.lock().unwrap().push(headers);
                    notify.notify_waiters();
                    let _ = write_half
                        .write_all(
                            b"HTTP/1.1 500 Internal Server Error\r\n\
                              Content-Length: 0\r\n\
                              Connection: close\r\n\r\n",
                        )
                        .await;
                });
            }
        });

        (url, captured, notify)
    }

    #[tokio::test]
    pub async fn test_sync_open_request_does_not_poll_in_a_loop() {
        // The first request stays open for 500 ms in the token provider,
        // then fails.
        let build = crate::sync::Builder::new_remote(":memory:")
            .with_remote_url("http://127.0.0.1:9")
            .with_auth_token_fn(|| async {
                tokio::time::sleep(Duration::from_millis(500)).await;
                Err(crate::Error::Error("no token".to_string()))
            })
            .build();
        let mut build = std::pin::pin!(build);
        let mut polls = 0;
        let result = std::future::poll_fn(|cx| {
            polls += 1;
            std::future::Future::poll(build.as_mut(), cx)
        })
        .await;
        assert!(result.is_err());
        assert!(polls < 100, "build was polled {polls} times");
    }

    #[tokio::test]
    pub async fn test_sync_zero_pull_parallel_requests_is_an_error() {
        let result = crate::sync::Builder::new_remote(":memory:")
            .with_remote_url("http://127.0.0.1:9")
            .with_pull_parallel_requests(0)
            .build()
            .await;
        let message = result.err().map(|e| e.to_string());
        assert_eq!(
            message.as_deref(),
            Some("pull_parallel_requests must be at least 1")
        );
    }

    fn extract_bearer_token(headers: &[String]) -> Option<String> {
        let auth = headers
            .iter()
            .find(|h| h.to_ascii_lowercase().starts_with("authorization:"))?;
        let prefix = "Bearer ";
        let pos = auth.find(prefix)?;
        Some(auth[pos + prefix.len()..].trim().to_string())
    }

    /// Mock-server test: every HTTP request the sync engine issues must carry
    /// `Authorization: Bearer <token>` when the builder was configured with an
    /// auth token. Uses a raw `tokio::net::TcpListener` instead of a full
    /// sync server so the test runs without any external infrastructure.
    #[tokio::test]
    pub async fn test_sync_sends_bearer_auth_header() {
        let _ = tracing_subscriber::fmt::try_init();

        let (url, captured, notify) = spawn_mock_http_server().await;

        let dir = TempDir::new().unwrap();
        let path = dir.path().join("local.db");
        let build_task = tokio::spawn({
            let url = url.clone();
            let path = path.to_str().unwrap().to_string();
            async move {
                // Build is expected to fail (mock server returns 500) — we
                // only care that it issued a request with the right header.
                let _ = crate::sync::Builder::new_remote(&path)
                    .with_remote_url(&url)
                    .with_auth_token("my-secret-token-XYZ")
                    .build()
                    .await;
            }
        });

        tokio::time::timeout(Duration::from_secs(10), notify.notified())
            .await
            .expect("mock server did not receive any HTTP request from build");
        build_task.abort();

        let requests = captured.lock().unwrap().clone();
        let first = requests.first().expect("expected at least one request");
        let token = extract_bearer_token(first)
            .unwrap_or_else(|| panic!("no Bearer Authorization in request: {first:?}"));
        assert_eq!(token, "my-secret-token-XYZ");
    }

    /// `with_auth_token_fn` is documented to invoke its callback before every
    /// HTTP request so callers can rotate the token between requests. Verify
    /// that: (1) the callback fires once per request the engine issues, and
    /// (2) the value it produced is the value sent in `Authorization`.
    #[tokio::test]
    pub async fn test_sync_auth_token_fn_called_per_request() {
        use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
        use std::sync::Arc as StdArc;

        let _ = tracing_subscriber::fmt::try_init();

        let (url, captured, notify) = spawn_mock_http_server().await;

        let counter = StdArc::new(AtomicUsize::new(0));
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("local.db");

        // bootstrap_if_empty(false) keeps `build()` from issuing any HTTP
        // requests so we control invocations purely through `pull()` calls.
        let db = crate::sync::Builder::new_remote(path.to_str().unwrap())
            .with_remote_url(&url)
            .bootstrap_if_empty(false)
            .with_auth_token_fn({
                let counter = counter.clone();
                move || {
                    let n = counter.fetch_add(1, AtomicOrdering::SeqCst) + 1;
                    async move { Ok(format!("rotating-token-{n}")) }
                }
            })
            .build()
            .await
            .expect("build with bootstrap_if_empty(false) must not issue HTTP");

        // Each pull issues at least one HTTP request; mock returns 500 so
        // pull errors, but the auth callback was invoked before the send.
        const PULLS: usize = 3;
        for _ in 0..PULLS {
            let _ = db.pull().await;
        }

        // Drain in case responses raced ahead of the captured-vector push.
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if captured.lock().unwrap().len() >= PULLS {
                    break;
                }
                notify.notified().await;
            }
        })
        .await
        .expect("did not see expected requests");

        let requests = captured.lock().unwrap().clone();
        assert!(
            requests.len() >= PULLS,
            "expected >= {PULLS} captured requests, got {}",
            requests.len()
        );

        let invocations = counter.load(AtomicOrdering::SeqCst);
        assert!(
            invocations >= requests.len(),
            "auth callback called {invocations} times for {} requests",
            requests.len()
        );

        // Every captured request carries a unique `Bearer rotating-token-N`
        // value drawn from `1..=invocations`.
        let mut tokens: Vec<String> = Vec::new();
        for (i, req) in requests.iter().enumerate() {
            let tok = extract_bearer_token(req)
                .unwrap_or_else(|| panic!("no Bearer in request {i}: {req:?}"));
            assert!(
                tok.starts_with("rotating-token-"),
                "unexpected token shape in request {i}: {tok:?}"
            );
            println!("token: {tok}");
            let n: usize = tok["rotating-token-".len()..]
                .parse()
                .unwrap_or_else(|_| panic!("bad token suffix: {tok:?}"));
            assert!(
                (1..=invocations).contains(&n),
                "token {n} outside expected range 1..={invocations}"
            );
            tokens.push(tok);
        }
        let unique: std::collections::HashSet<_> = tokens.iter().cloned().collect();
        assert_eq!(
            unique.len(),
            tokens.len(),
            "tokens must be unique per request: {tokens:?}"
        );
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    pub async fn test_sync_connect_and_stats_never_run_inside_apply_or_checkpoint() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::{Arc, Mutex};

        let _ = tracing_subscriber::fmt::try_init();
        let dir = TempDir::new().unwrap();
        let server = TursoServer::new().await.unwrap();
        server.db_sql("CREATE TABLE t(x BLOB)").await.unwrap();
        let db = crate::sync::Builder::new_remote(dir.path().join("local.db").to_str().unwrap())
            .with_remote_url(server.db_url())
            .build()
            .await
            .unwrap();
        db.pull().await.unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let errors = Arc::new(Mutex::new(Vec::<String>::new()));
        let prober = tokio::spawn({
            let db = db.clone();
            let stop = stop.clone();
            let errors = errors.clone();
            async move {
                while !stop.load(Ordering::Relaxed) {
                    let connect =
                        super::drive_operation_result(db.sync.connect(), db.io.clone()).await;
                    record_error(&errors, "connect", connect);
                    let stats = super::drive_operation_result(db.sync.stats(), db.io.clone()).await;
                    record_error(&errors, "stats", stats);
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
        });

        let rounds = 4;
        let rows_per_round = 1500;
        for _ in 0..rounds {
            server
                .db_sql(&format!(
                    "WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < {rows_per_round}) \
                     INSERT INTO t SELECT randomblob(1000) FROM c"
                ))
                .await
                .unwrap();
            record_error(&errors, "pull", retry_while_refused(|| db.pull()).await);
            record_error(
                &errors,
                "checkpoint",
                retry_while_refused(|| db.checkpoint()).await,
            );
        }
        stop.store(true, Ordering::Relaxed);
        prober.await.unwrap();

        db.pull().await.unwrap();
        let conn = db.connect().await.unwrap();
        let mut rows = conn.query("SELECT count(*) FROM t", ()).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(
            row.get_value(0).unwrap(),
            Value::Integer(rounds * rows_per_round)
        );

        let errors = errors.lock().unwrap();
        assert!(errors.is_empty(), "{}", summarize_errors(&errors));
    }

    fn record_error<T>(
        errors: &std::sync::Mutex<Vec<String>>,
        operation: &str,
        result: crate::Result<T>,
    ) {
        if let Err(error) = result {
            if !refused_because_another_operation_runs(&error) {
                errors.lock().unwrap().push(format!("{operation}: {error}"));
            }
        }
    }

    async fn retry_while_refused<T, F, Fut>(mut operation: F) -> crate::Result<T>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = crate::Result<T>>,
    {
        for _ in 0..10_000 {
            match operation().await {
                Err(error) if refused_because_another_operation_runs(&error) => {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                result => return result,
            }
        }
        panic!("operation was refused for 10 seconds");
    }

    fn refused_because_another_operation_runs(error: &crate::Error) -> bool {
        error
            .to_string()
            .contains("another sync operation is in progress")
    }

    fn summarize_errors(errors: &[String]) -> String {
        let mut counts = std::collections::BTreeMap::<&str, usize>::new();
        for error in errors {
            *counts.entry(error).or_default() += 1;
        }
        counts
            .iter()
            .map(|(error, count)| format!("{count} x {error}"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    // A pull that starts while a user transaction is writing must wait for it, not fail
    // with "database is busy".
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    pub async fn test_sync_pull_waits_for_open_write_transaction() {
        let _ = tracing_subscriber::fmt::try_init();
        let dir = TempDir::new().unwrap();
        let server = TursoServer::new().await.unwrap();
        server.db_sql("CREATE TABLE t(x)").await.unwrap();
        let db = crate::sync::Builder::new_remote(dir.path().join("local.db").to_str().unwrap())
            .with_remote_url(server.db_url())
            .build()
            .await
            .unwrap();
        db.pull().await.unwrap();
        let conn = db.connect().await.unwrap();
        conn.execute("INSERT INTO t VALUES ('local')", ())
            .await
            .unwrap();
        server
            .db_sql("INSERT INTO t VALUES ('remote')")
            .await
            .unwrap();

        conn.execute("BEGIN IMMEDIATE", ()).await.unwrap();
        conn.execute("INSERT INTO t VALUES ('in transaction')", ())
            .await
            .unwrap();
        let pull = tokio::spawn({
            let db = db.clone();
            async move { db.pull().await }
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        conn.execute("COMMIT", ()).await.unwrap();

        assert!(pull.await.unwrap().unwrap());
        let rows = all_rows(conn.query("SELECT x FROM t ORDER BY x", ()).await.unwrap())
            .await
            .unwrap();
        assert_eq!(
            rows,
            vec![
                vec![Value::Text("in transaction".into())],
                vec![Value::Text("local".into())],
                vec![Value::Text("remote".into())],
            ]
        );
    }

    // Each task does what a web request would: open a connection, write a row, push.
    // Only user statements may see Busy; sync operations must wait their turn instead.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    pub async fn test_sync_connect_write_push_per_task() {
        let _ = tracing_subscriber::fmt::try_init();
        let dir = TempDir::new().unwrap();
        let server = TursoServer::new().await.unwrap();
        server.db_sql("CREATE TABLE t(id INTEGER)").await.unwrap();
        let db = crate::sync::Builder::new_remote(dir.path().join("local.db").to_str().unwrap())
            .with_remote_url(server.db_url())
            .build()
            .await
            .unwrap();
        db.pull().await.unwrap();

        const TASKS: i64 = 30;
        let mut tasks = Vec::new();
        for i in 0..TASKS {
            let db = db.clone();
            tasks.push(tokio::spawn(async move {
                let conn = db.connect().await.unwrap();
                loop {
                    match conn.execute("INSERT INTO t VALUES (?)", (i,)).await {
                        Ok(_) => break,
                        Err(e) if super::is_sync_busy_error(&e) => {
                            tokio::time::sleep(Duration::from_millis(1)).await;
                        }
                        Err(e) => panic!("insert failed: {e}"),
                    }
                }
                db.push().await.unwrap();
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        let rows = server.db_sql("SELECT count(*) FROM t").await.unwrap();
        assert_eq!(rows, vec![vec![Value::Text(TASKS.to_string())]]);
    }

    // Sync calls are cancelled at random points (tokio::time::timeout), as a server would
    // do with per-request deadlines, while local and remote writes happen concurrently.
    // Afterwards every row must exist exactly once on both sides.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    pub async fn test_sync_cancelled_operations_lose_no_rows() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::{Arc, Mutex};

        let _ = tracing_subscriber::fmt::try_init();
        let dir = TempDir::new().unwrap();
        let server = Arc::new(TursoServer::new().await.unwrap());
        server
            .db_sql("CREATE TABLE t(id INTEGER PRIMARY KEY, origin TEXT)")
            .await
            .unwrap();
        let db = crate::sync::Builder::new_remote(dir.path().join("local.db").to_str().unwrap())
            .with_remote_url(server.db_url())
            .build()
            .await
            .unwrap();
        db.pull().await.unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let errors = Arc::new(Mutex::new(Vec::<String>::new()));
        let record = |errors: &Arc<Mutex<Vec<String>>>, what: &str, r: crate::Result<()>| {
            if let Err(e) = r {
                errors.lock().unwrap().push(format!("{what}: {e}"));
            }
        };

        const LOCAL_ROWS: i64 = 200;
        const REMOTE_ROWS: i64 = 50;

        let local_writer = tokio::spawn({
            let db = db.clone();
            let errors = errors.clone();
            async move {
                let conn = db.connect().await.unwrap();
                for i in 0..LOCAL_ROWS {
                    let started = Instant::now();
                    loop {
                        match conn
                            .execute("INSERT INTO t VALUES (?, 'local')", (i,))
                            .await
                        {
                            Ok(_) => break,
                            Err(e)
                                if super::is_sync_busy_error(&e)
                                    && started.elapsed() < Duration::from_secs(5) =>
                            {
                                tokio::time::sleep(Duration::from_millis(1)).await;
                            }
                            Err(e) => panic!("local insert failed: {e}"),
                        }
                    }
                    if i % 3 == 0 {
                        let ms = rand::rng().random_range(0..8);
                        if let Ok(r) =
                            tokio::time::timeout(Duration::from_millis(ms), db.push()).await
                        {
                            record(&errors, "push", r);
                        }
                    }
                }
            }
        });

        let remote_writer = tokio::spawn({
            let server = server.clone();
            async move {
                for j in 0..REMOTE_ROWS {
                    server
                        .db_sql(&format!(
                            "INSERT INTO t VALUES ({}, 'remote')",
                            1_000_000 + j
                        ))
                        .await
                        .unwrap();
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            }
        });

        let puller = tokio::spawn({
            let db = db.clone();
            let stop = stop.clone();
            let errors = errors.clone();
            async move {
                while !stop.load(Ordering::Relaxed) {
                    let ms = rand::rng().random_range(0..8);
                    if let Ok(r) = tokio::time::timeout(Duration::from_millis(ms), db.pull()).await
                    {
                        record(&errors, "pull", r.map(|_| ()));
                    }
                    let ms = rand::rng().random_range(0..8);
                    if let Ok(r) =
                        tokio::time::timeout(Duration::from_millis(ms), db.checkpoint()).await
                    {
                        record(&errors, "checkpoint", r);
                    }
                }
            }
        });

        local_writer.await.unwrap();
        remote_writer.await.unwrap();
        stop.store(true, Ordering::Relaxed);
        puller.await.unwrap();

        db.push().await.unwrap();
        db.pull().await.unwrap();

        let conn = db.connect().await.unwrap();
        let local = all_rows(
            conn.query(
                "SELECT origin, count(*) FROM t GROUP BY origin ORDER BY origin",
                (),
            )
            .await
            .unwrap(),
        )
        .await
        .unwrap();
        let integrity = all_rows(conn.query("PRAGMA integrity_check", ()).await.unwrap())
            .await
            .unwrap();
        let remote = server
            .db_sql("SELECT origin, count(*) FROM t GROUP BY origin ORDER BY origin")
            .await
            .unwrap();
        let expected = vec![
            vec![Value::Text("local".into()), Value::Integer(LOCAL_ROWS)],
            vec![Value::Text("remote".into()), Value::Integer(REMOTE_ROWS)],
        ];
        let errors = errors.lock().unwrap();
        eprintln!("non-timeout errors:\n{}", summarize_errors(&errors));
        assert_eq!(integrity, vec![vec![Value::Text("ok".into())]]);
        assert_eq!(local, expected, "local rows");
        assert_eq!(
            remote,
            vec![
                vec![
                    Value::Text("local".into()),
                    Value::Text(LOCAL_ROWS.to_string())
                ],
                vec![
                    Value::Text("remote".into()),
                    Value::Text(REMOTE_ROWS.to_string())
                ],
            ],
            "remote rows"
        );
        assert!(errors.is_empty(), "{}", summarize_errors(&errors));
    }
}
