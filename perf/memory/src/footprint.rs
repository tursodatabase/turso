//! Workloads that keep many connections or many prepared statements open at
//! the same time. The peak memory of such a workload grows with the memory
//! that one connection or one statement keeps, so the CodSpeed benchmarks in
//! `codspeed/benches/footprint.rs` show changes of that memory.

use anyhow::Result;
use turso::Database;

use crate::workload::clean_db_files;

/// Rows in the table of the fixture. The statements read them.
const ROWS: usize = 100;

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
        for id in 0..ROWS {
            conn.execute(
                "INSERT INTO t VALUES (?, ?, ?)",
                (id as i64, format!("row-{id}"), id as f64 * 0.5),
            )
            .await?;
        }
        conn.execute("COMMIT", ()).await?;
        Ok(Self {
            db: Some(db),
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
