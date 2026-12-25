//! The bundled SQLite library as a backend, in the runner process.
//!
//! It prints values with the same formatter as the Rust backend, so a test file whose
//! expectations come from SQLite passes on this backend unchanged. Unlike the `cli`
//! backend with a sqlite3 binary, it keeps its connections open for the whole test, so
//! tests with `@conn` lines can hold a transaction open on one connection while another
//! connection runs statements.

use async_trait::async_trait;
use rusqlite::OpenFlags;
use rusqlite::fallible_iterator::FallibleIterator;
use sqltest::backends::{
    BackendError, DatabaseFileHandle, DatabaseInstance, DefaultDatabaseResolver, MAIN_CONNECTION,
    QueryResult, SqlBackend,
};
use sqltest::format_value;
use sqltest::parser::ast::{Backend, Capability, DatabaseConfig, DatabaseLocation};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tempfile::NamedTempFile;

pub struct SqliteBackend {
    default_db_resolver: Option<Arc<dyn DefaultDatabaseResolver>>,
}

impl SqliteBackend {
    pub fn new() -> Self {
        Self {
            default_db_resolver: None,
        }
    }

    pub fn with_default_db_resolver(mut self, resolver: Arc<dyn DefaultDatabaseResolver>) -> Self {
        self.default_db_resolver = Some(resolver);
        self
    }
}

impl Default for SqliteBackend {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl SqlBackend for SqliteBackend {
    fn name(&self) -> &str {
        "sqlite"
    }

    fn backend_type(&self) -> Backend {
        Backend::Sqlite
    }

    fn capabilities(&self) -> HashSet<Capability> {
        HashSet::from_iter([Capability::Trigger, Capability::Strict])
    }

    fn is_sqlite(&self) -> bool {
        true
    }

    async fn create_database(
        &self,
        config: &DatabaseConfig,
    ) -> Result<Box<dyn DatabaseInstance>, BackendError> {
        let (path, temp_file) = match &config.location {
            DatabaseLocation::Memory => (None, None),
            DatabaseLocation::TempFile => {
                let temp = NamedTempFile::new()
                    .map_err(|e| BackendError::CreateDatabase(e.to_string()))?;
                (Some(temp.path().to_path_buf()), Some(temp))
            }
            DatabaseLocation::Path(path) => (Some(path.clone()), None),
            DatabaseLocation::Default | DatabaseLocation::DefaultNoRowidAlias => {
                let resolved = self
                    .default_db_resolver
                    .as_ref()
                    .and_then(|r| r.resolve(&config.location))
                    .ok_or_else(|| {
                        BackendError::CreateDatabase(
                            "default database not generated - no resolver configured".to_string(),
                        )
                    })?;
                (Some(resolved), None)
            }
        };
        let mut instance = SqliteDatabaseInstance {
            path,
            readonly: config.readonly,
            conns: HashMap::new(),
            _temp_file: temp_file,
        };
        instance
            .connection(MAIN_CONNECTION)
            .map_err(|e| BackendError::CreateDatabase(e.to_string()))?;
        Ok(Box::new(instance))
    }
}

struct SqliteDatabaseInstance {
    /// None for an in-memory database
    path: Option<PathBuf>,
    readonly: bool,
    /// rusqlite connections are not Sync; the mutex makes the instance Sync.
    conns: HashMap<String, Mutex<rusqlite::Connection>>,
    _temp_file: Option<NamedTempFile>,
}

impl SqliteDatabaseInstance {
    fn connection(&mut self, name: &str) -> rusqlite::Result<&Mutex<rusqlite::Connection>> {
        if !self.conns.contains_key(name) {
            let conn = match &self.path {
                None if self.conns.is_empty() => rusqlite::Connection::open_in_memory()?,
                None => {
                    return Err(rusqlite::Error::InvalidParameterName(
                        "@conn needs a database file: use @database :temp:".to_string(),
                    ));
                }
                Some(path) if self.readonly => rusqlite::Connection::open_with_flags(
                    path,
                    OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
                )?,
                Some(path) => {
                    let conn = rusqlite::Connection::open(path)?;
                    // Turso always uses a WAL. Readers then do not block the writer.
                    conn.query_row("PRAGMA journal_mode = wal", [], |_| Ok(()))?;
                    conn
                }
            };
            // Turso returns "database is locked" at once instead of waiting.
            conn.busy_timeout(std::time::Duration::ZERO)?;
            // The sqlite3 shell has generate_series, and Turso has it too.
            rusqlite::vtab::series::load_module(&conn)?;
            self.conns.insert(name.to_string(), Mutex::new(conn));
        }
        Ok(&self.conns[name])
    }

    fn run(&mut self, connection: &str, sql: &str) -> QueryResult {
        let result: rusqlite::Result<Vec<Vec<String>>> = (|| {
            let conn = self.connection(connection)?.lock().unwrap();
            let mut batch = rusqlite::Batch::new(&conn, sql);
            let mut out = Vec::new();
            while let Some(mut stmt) = batch.next()? {
                let columns = stmt.column_count();
                let mut rows = stmt.query([])?;
                while let Some(row) = rows.next()? {
                    let mut values = Vec::with_capacity(columns);
                    for i in 0..columns {
                        values.push(format_value(row.get_ref(i)?));
                    }
                    out.push(values);
                }
            }
            Ok(out)
        })();
        match result {
            Ok(rows) => QueryResult::success(rows),
            Err(e) => QueryResult::error(e.to_string()),
        }
    }
}

#[async_trait]
impl DatabaseInstance for SqliteDatabaseInstance {
    async fn execute_setup(&mut self, sql: &str) -> Result<(), BackendError> {
        let conn = self
            .connection(MAIN_CONNECTION)
            .map_err(|e| BackendError::Execute(e.to_string()))?
            .lock()
            .unwrap();
        conn.execute_batch(sql)
            .map_err(|e| BackendError::Execute(e.to_string()))
    }

    async fn execute(&mut self, sql: &str) -> Result<QueryResult, BackendError> {
        Ok(self.run(MAIN_CONNECTION, sql))
    }

    async fn execute_on(
        &mut self,
        connection: &str,
        sql: &str,
    ) -> Result<QueryResult, BackendError> {
        Ok(self.run(connection, sql))
    }

    async fn reopen(&mut self) -> Result<(), BackendError> {
        if self.path.is_none() {
            return Err(BackendError::NotAvailable(
                "@reopen needs a database file: use @database :temp:".to_string(),
            ));
        }
        self.conns.clear();
        Ok(())
    }

    async fn close(self: Box<Self>) -> Result<DatabaseFileHandle, BackendError> {
        let this = *self;
        drop(this.conns);
        Ok(match this._temp_file {
            Some(tf) => DatabaseFileHandle::temp(tf),
            None => DatabaseFileHandle::none(),
        })
    }
}
