use super::pg_connection::PgConnection;
use super::{
    BackendError, DatabaseFileHandle, DatabaseInstance, MAIN_CONNECTION, QueryResult, SqlBackend,
    wire,
};
use crate::backends::DefaultDatabaseResolver;
use crate::parser::ast::{Backend, Capability, DatabaseConfig, DatabaseLocation, WireTest};
use async_trait::async_trait;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::NamedTempFile;
use turso_pg_client::ConnParams;

/// How long to wait for a spawned tursopg server to accept connections.
const SERVER_STARTUP_TIMEOUT: Duration = Duration::from_secs(10);

/// Backend that runs tests on tursopg. Each database instance spawns its own
/// `tursopg --server` on an ephemeral port and drives it over
/// [PgConnection]s, one for each `@conn` name.
pub(crate) struct TursopgBackend {
    /// Path to the tursopg binary
    binary_path: PathBuf,
    /// Timeout for query execution
    timeout: Duration,
    /// Resolver for default database paths
    default_db_resolver: Option<Arc<dyn DefaultDatabaseResolver>>,
}

impl TursopgBackend {
    /// Create a new tursopg backend with the given tursopg binary path
    pub(crate) fn new(binary_path: impl Into<PathBuf>) -> Self {
        Self {
            binary_path: binary_path.into(),
            timeout: Duration::from_secs(30),
            default_db_resolver: None,
        }
    }

    /// Set the timeout for query execution
    pub(crate) fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Set the default database resolver
    pub(crate) fn with_default_db_resolver(
        mut self,
        resolver: Arc<dyn DefaultDatabaseResolver>,
    ) -> Self {
        self.default_db_resolver = Some(resolver);
        self
    }
}

#[async_trait]
impl SqlBackend for TursopgBackend {
    fn name(&self) -> &str {
        "tursopg"
    }

    fn backend_type(&self) -> Backend {
        Backend::Tursopg
    }

    fn capabilities(&self) -> HashSet<Capability> {
        // The pg frontend's feature surface is distinct from the sqlite
        // capabilities tests can require; grow this set as pg coverage
        // starts needing capability gating.
        HashSet::new()
    }

    fn reports_sqlstate(&self) -> bool {
        true
    }

    fn supports_wire_protocol(&self) -> bool {
        true
    }

    async fn create_database(
        &self,
        config: &DatabaseConfig,
    ) -> Result<Box<dyn DatabaseInstance>, BackendError> {
        let (db_path, temp_file) = database_path(config, self.default_db_resolver.as_deref())?;
        let server = Server {
            binary_path: self.binary_path.clone(),
            db_path,
            readonly: config.readonly,
            timeout: self.timeout,
        };
        let (child, params, conn) = server.start().await.map_err(BackendError::CreateDatabase)?;
        Ok(Box::new(TursopgDatabaseInstance {
            server,
            child,
            params,
            connections: HashMap::from([(MAIN_CONNECTION.to_string(), conn)]),
            _temp_file: temp_file,
        }))
    }
}

/// How to start the tursopg server of one database instance.
struct Server {
    binary_path: PathBuf,
    db_path: String,
    readonly: bool,
    timeout: Duration,
}

impl Server {
    /// Starts the server and opens its first connection.
    async fn start(&self) -> Result<(tokio::process::Child, ConnParams, PgConnection), String> {
        let mut cmd = tokio::process::Command::new(&self.binary_path);
        cmd.arg(&self.db_path)
            .arg("--server")
            .arg("127.0.0.1:0")
            .arg("-q");
        if self.readonly {
            cmd.arg("--readonly");
        }
        cmd.stdin(std::process::Stdio::null());
        cmd.stdout(std::process::Stdio::piped());
        cmd.stderr(std::process::Stdio::piped());
        cmd.kill_on_drop(true);
        let mut child = cmd
            .spawn()
            .map_err(|e| format!("failed to spawn {}: {e}", self.binary_path.display()))?;

        let port = match tokio::time::timeout(
            SERVER_STARTUP_TIMEOUT,
            read_listening_port(&mut child),
        )
        .await
        {
            Ok(Some(port)) => port,
            Ok(None) => {
                let stderr = read_stderr(&mut child).await;
                return Err(format!(
                    "tursopg did not report its listening address: {stderr}"
                ));
            }
            Err(_) => {
                return Err(format!(
                    "tursopg did not report its listening address within {SERVER_STARTUP_TIMEOUT:?}"
                ));
            }
        };

        let params = ConnParams {
            host: "127.0.0.1".to_string(),
            port,
            user: "sqltest".to_string(),
            password: None,
            database: "main".to_string(),
        };

        // Wait for the server to accept the startup handshake.
        let deadline = Instant::now() + SERVER_STARTUP_TIMEOUT;
        loop {
            match PgConnection::connect(&params, self.timeout).await {
                Ok(conn) => return Ok((child, params, conn)),
                Err(e) => {
                    if let Some(status) = child.try_wait().ok().flatten() {
                        let stderr = read_stderr(&mut child).await;
                        return Err(format!(
                            "tursopg exited with {status} before accepting connections: {stderr}"
                        ));
                    }
                    if Instant::now() >= deadline {
                        return Err(format!(
                            "tursopg did not accept connections within {SERVER_STARTUP_TIMEOUT:?}: {e}"
                        ));
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        }
    }
}

/// The path of the database that `config` names, and the temporary file that
/// must stay alive while the database is in use.
pub fn database_path(
    config: &DatabaseConfig,
    default_db_resolver: Option<&dyn DefaultDatabaseResolver>,
) -> Result<(String, Option<NamedTempFile>), BackendError> {
    Ok(match &config.location {
        DatabaseLocation::Memory => (":memory:".to_string(), None),
        DatabaseLocation::TempFile => {
            let temp =
                NamedTempFile::new().map_err(|e| BackendError::CreateDatabase(e.to_string()))?;
            let path = temp.path().to_string_lossy().to_string();
            (path, Some(temp))
        }
        DatabaseLocation::Path(path) => (path.to_string_lossy().to_string(), None),
        DatabaseLocation::Default | DatabaseLocation::DefaultNoRowidAlias => {
            let resolved = default_db_resolver
                .and_then(|r| r.resolve(&config.location))
                .ok_or_else(|| {
                    BackendError::CreateDatabase(
                        "default database not generated - no resolver configured".to_string(),
                    )
                })?;
            (resolved.to_string_lossy().to_string(), None)
        }
    })
}

/// Reads the server's `PostgreSQL server listening on <host>:<port> ...`
/// line and returns the port. Returns `None` if the server exits first.
async fn read_listening_port(child: &mut tokio::process::Child) -> Option<u16> {
    use tokio::io::AsyncBufReadExt;
    let stdout = child.stdout.take()?;
    let mut lines = tokio::io::BufReader::new(stdout).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let Some(rest) = line.strip_prefix("PostgreSQL server listening on ") else {
            continue;
        };
        let address = rest.split_whitespace().next()?;
        let port = address.rsplit_once(':')?.1.parse().ok()?;
        tokio::spawn(async move { while let Ok(Some(_)) = lines.next_line().await {} });
        return Some(port);
    }
    None
}

async fn read_stderr(child: &mut tokio::process::Child) -> String {
    use tokio::io::AsyncReadExt;
    let mut buf = String::new();
    if let Some(mut stderr) = child.stderr.take() {
        let _ = stderr.read_to_string(&mut buf).await;
    }
    buf.trim().to_string()
}

/// A database instance backed by a dedicated tursopg server process.
struct TursopgDatabaseInstance {
    server: Server,
    child: tokio::process::Child,
    params: ConnParams,
    /// The open connections by `@conn` name
    connections: HashMap<String, PgConnection>,
    /// Keep temp file alive - it's deleted when this is dropped
    _temp_file: Option<NamedTempFile>,
}

#[async_trait]
impl DatabaseInstance for TursopgDatabaseInstance {
    async fn execute(&mut self, sql: &str) -> Result<QueryResult, BackendError> {
        self.execute_on(MAIN_CONNECTION, sql).await
    }

    async fn execute_on(
        &mut self,
        connection: &str,
        sql: &str,
    ) -> Result<QueryResult, BackendError> {
        if !self.connections.contains_key(connection) {
            let conn = PgConnection::connect(&self.params, self.server.timeout)
                .await
                .map_err(|e| BackendError::Execute(e.to_string()))?;
            self.connections.insert(connection.to_string(), conn);
        }
        self.connections
            .get_mut(connection)
            .expect("connected above")
            .execute(sql)
            .await
    }

    /// Stops the server process and starts a new one on the same database
    /// file.
    async fn reopen(&mut self) -> Result<(), BackendError> {
        self.connections.clear();
        stop(&mut self.child).await;
        let (child, params, conn) = self
            .server
            .start()
            .await
            .map_err(|e| BackendError::Execute(format!("reopen failed: {e}")))?;
        self.child = child;
        self.params = params;
        self.connections.insert(MAIN_CONNECTION.to_string(), conn);
        Ok(())
    }

    async fn execute_wire(&mut self, test: &WireTest) -> Result<QueryResult, BackendError> {
        wire::run(&self.params, self.server.timeout, test).await
    }

    async fn close(mut self: Box<Self>) -> Result<DatabaseFileHandle, BackendError> {
        let _ = self.child.kill().await;
        match self._temp_file {
            Some(tf) => Ok(DatabaseFileHandle::temp(tf)),
            None => Ok(DatabaseFileHandle::none()),
        }
    }
}

/// How long a server can take to stop after SIGINT before it is killed.
const SERVER_STOP_TIMEOUT: Duration = Duration::from_secs(10);

/// Stops the server as a user does with Ctrl-C, so that it closes the
/// database. A server that does not stop in time is killed.
async fn stop(child: &mut tokio::process::Child) {
    if let Some(pid) = child.id() {
        let _ = tokio::process::Command::new("kill")
            .arg("-INT")
            .arg(pid.to_string())
            .status()
            .await;
    }
    if tokio::time::timeout(SERVER_STOP_TIMEOUT, child.wait())
        .await
        .is_err()
    {
        let _ = child.kill().await;
    }
}
