//! Workloads that keep many databases, connections, prepared statements or
//! sorted rows in memory at the same time. The peak memory of such a workload
//! grows with the memory that one database, connection, statement or sorted
//! row keeps, so the CodSpeed benchmarks in `codspeed/benches/footprint.rs`
//! show changes of that memory.

use anyhow::Result;
use turso::{Connection, Database};

use crate::workload::clean_db_files;

/// Rows in the table of the fixture. The statements read them.
const ROWS: usize = 100;

/// Page cache size of [FootprintFixture::sort_rows_spilled], the smallest
/// that a connection accepts.
const SPILL_CACHE_PAGES: i64 = 200;

/// A WAL database with one table of [ROWS] rows.
pub struct FootprintFixture {
    /// `None` only while the fixture is dropped, so that the database closes
    /// before its files are removed.
    db: Option<Database>,
    path: String,
}

impl FootprintFixture {
    /// Creates the database at `path`. A database file that is already there
    /// is removed first.
    pub async fn create(path: &str) -> Result<Self> {
        Self::with_rows(path, ROWS).await
    }

    /// Creates the database at `path`, with `rows` rows in its table. A
    /// database file that is already there is removed first.
    pub async fn with_rows(path: &str, rows: usize) -> Result<Self> {
        Ok(Self {
            db: Some(create_database(path, rows).await?),
            path: path.to_string(),
        })
    }

    /// Opens `count` connections and reads the table with each of them, so
    /// that each connection has started its pager and its WAL. All the
    /// connections stay open until the end. Returns the number of rows read.
    pub async fn open_connections(&self, count: usize) -> Result<usize> {
        let mut connections = Vec::with_capacity(count);
        let mut rows_read = 0;
        for _ in 0..count {
            let conn = self.db().connect()?;
            let mut rows = conn.query("SELECT count(*) FROM t", ()).await?;
            while rows.next().await?.is_some() {
                rows_read += 1;
            }
            drop(rows);
            connections.push(conn);
        }
        Ok(rows_read)
    }

    /// Prepares `count` different statements on one connection. All the
    /// statements stay prepared until the end. Returns the number of
    /// statements.
    pub async fn prepare_statements(&self, count: usize) -> Result<usize> {
        let conn = self.db().connect()?;
        let mut statements = Vec::with_capacity(count);
        for i in 0..count {
            let sql = match i % 3 {
                0 => format!("SELECT id, name, value FROM t WHERE id = {i}"),
                1 => format!("UPDATE t SET value = value + 1 WHERE id = {i}"),
                _ => format!("SELECT name FROM t WHERE value > {i} ORDER BY name LIMIT 10"),
            };
            statements.push(conn.prepare(&sql).await?);
        }
        Ok(statements.len())
    }

    /// Reads all the rows of the table in the order of a column that has no
    /// index. The sorter keeps all the rows until the sort ends. Returns the
    /// number of rows read.
    pub async fn sort_rows(&self) -> Result<usize> {
        let conn = self.db().connect()?;
        Self::read_sorted_rows(&conn).await
    }

    /// As [Self::sort_rows], with a page cache of [SPILL_CACHE_PAGES] pages.
    /// When the rows in the sorter reach the size of the page cache, the
    /// sorter writes them to a file as one sorted run. At the end it merges
    /// the runs.
    pub async fn sort_rows_spilled(&self) -> Result<usize> {
        let conn = self.db().connect()?;
        conn.pragma_update("cache_size", SPILL_CACHE_PAGES).await?;
        Self::read_sorted_rows(&conn).await
    }

    async fn read_sorted_rows(conn: &Connection) -> Result<usize> {
        let mut rows = conn
            .query("SELECT id, name, value FROM t ORDER BY name", ())
            .await?;
        let mut rows_read = 0;
        while rows.next().await?.is_some() {
            rows_read += 1;
        }
        Ok(rows_read)
    }

    fn db(&self) -> &Database {
        self.db.as_ref().expect("the database is open until drop")
    }
}

impl Drop for FootprintFixture {
    fn drop(&mut self) {
        drop(self.db.take());
        clean_db_files(&self.path);
    }
}

/// Closed WAL databases, each with the table of [FootprintFixture]. They are
/// made before the measurement, so that the measured run opens them.
pub struct DatabaseFiles {
    paths: Vec<String>,
}

impl DatabaseFiles {
    /// Creates `count` databases at the paths `{prefix}-{i}.db`.
    pub async fn create(prefix: &str, count: usize) -> Result<Self> {
        let mut files = Self {
            paths: Vec::with_capacity(count),
        };
        for i in 0..count {
            let path = format!("{prefix}-{i}.db");
            // The files are removed on drop, also when a later create fails.
            files.paths.push(path.clone());
            create_database(&path, ROWS).await?;
        }
        Ok(files)
    }

    /// Opens each database with one connection, and reads the table with
    /// it. All the databases and connections stay open until the end.
    /// Returns the number of rows read.
    pub async fn open_all(&self) -> Result<usize> {
        let mut open = Vec::with_capacity(self.paths.len());
        let mut rows_read = 0;
        for path in &self.paths {
            let db = turso::Builder::new_local(path).build().await?;
            let conn = db.connect()?;
            let mut rows = conn.query("SELECT count(*) FROM t", ()).await?;
            while rows.next().await?.is_some() {
                rows_read += 1;
            }
            drop(rows);
            open.push((db, conn));
        }
        Ok(rows_read)
    }
}

impl Drop for DatabaseFiles {
    fn drop(&mut self) {
        for path in &self.paths {
            clean_db_files(path);
        }
    }
}

/// Creates a WAL database at `path` with a table of `rows` rows, and returns
/// it open. A database file that is already there is removed first.
async fn create_database(path: &str, rows: usize) -> Result<Database> {
    clean_db_files(path);
    let db = turso::Builder::new_local(path).build().await?;
    let conn = db.connect()?;
    conn.pragma_update("journal_mode", "'wal'").await?;
    conn.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT NOT NULL, value REAL)",
        (),
    )
    .await?;
    conn.execute("BEGIN", ()).await?;
    for id in 0..rows {
        conn.execute(
            "INSERT INTO t VALUES (?, ?, ?)",
            (id as i64, format!("row-{id}"), id as f64 * 0.5),
        )
        .await?;
    }
    conn.execute("COMMIT", ()).await?;
    Ok(db)
}
