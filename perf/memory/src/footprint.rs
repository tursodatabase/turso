//! Workloads that keep many databases, connections, prepared statements,
//! sorted rows, joined rows or foreign key reads in memory at the same time.
//! The peak memory of such a workload grows with the memory that one
//! database, connection, statement, sorted row, joined row or foreign key
//! read keeps, so the CodSpeed benchmarks in `codspeed/benches/footprint.rs`
//! show changes of that memory.
//!
//! Two more workloads write a large transaction and a large row. Their peak
//! shows how many copies of the pages and of the row the engine keeps. One
//! workload opens a database that has many tables, so its peak shows the
//! memory of the schema. One workload prepares statements that have a long
//! list of values, so its peak shows the memory of one value while the engine
//! compiles a statement.

use std::fmt::Write;

use anyhow::Result;
use turso::{Connection, Database};

use crate::workload::clean_db_files;

/// Rows in the table of the fixture. The statements read them.
const ROWS: usize = 100;

/// Page cache size of [FootprintFixture::sort_rows_spilled], the smallest
/// that a connection accepts.
const SPILL_CACHE_PAGES: i64 = 200;

/// BLOB size of the rows of [FootprintFixture::write_pages]. One such row fits
/// on a page of 4096 bytes, and two do not.
const PAGE_BLOB_BYTES: i64 = 3900;

/// A WAL database with one table of [ROWS] rows, or the MVCC database of
/// [Self::with_parent_rows].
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

    /// As [Self::with_rows], with a second table `u` that has the `id` and the
    /// `value` of each row of `t`, for [Self::join_rows].
    pub async fn with_join_tables(path: &str, rows: usize) -> Result<Self> {
        let fixture = Self::with_rows(path, rows).await?;
        let conn = fixture.db().connect()?;
        conn.execute("CREATE TABLE u (id INTEGER PRIMARY KEY, value REAL)", ())
            .await?;
        conn.execute("INSERT INTO u SELECT id, value FROM t", ())
            .await?;
        Ok(fixture)
    }

    /// As [Self::create], with an empty table `blobs` for [Self::write_pages]
    /// and [Self::write_large_row].
    pub async fn with_blob_table(path: &str) -> Result<Self> {
        let fixture = Self::create(path).await?;
        let conn = fixture.db().connect()?;
        conn.execute(
            "CREATE TABLE blobs (id INTEGER PRIMARY KEY, tag TEXT, data BLOB)",
            (),
        )
        .await?;
        Ok(fixture)
    }

    /// Creates an MVCC database at `path` with a table `parent` of `rows`
    /// rows, and an empty table `child` whose rows reference a row of
    /// `parent`, for [Self::read_parent_rows]. A database file that is
    /// already there is removed first.
    pub async fn with_parent_rows(path: &str, rows: usize) -> Result<Self> {
        clean_db_files(path);
        let db = turso::Builder::new_local(path).build().await?;
        let conn = db.connect()?;
        conn.pragma_update("journal_mode", "'mvcc'").await?;
        conn.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY)", ())
            .await?;
        conn.execute(
            "CREATE TABLE child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id))",
            (),
        )
        .await?;
        conn.execute("BEGIN", ()).await?;

        for id in 0..rows {
            conn.execute("INSERT INTO parent VALUES (?)", (id as i64,))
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
            rows_read += read_rows(&conn, "SELECT count(*) FROM t").await?;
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

    /// Prepares an INSERT of `count` rows, and then a SELECT with an IN list of
    /// `count` values. All the values are in the text of the statements.
    /// Returns the number of values of the SELECT.
    pub async fn prepare_value_lists(&self, count: usize) -> Result<usize> {
        let conn = self.db().connect()?;
        let mut insert = "INSERT INTO t (name, value) VALUES ('name', 0)".to_string();
        let mut select = "SELECT name FROM t WHERE value IN (0".to_string();
        for i in 1..count {
            write!(insert, ", ('name {i}', {i})")?;
            write!(select, ", {i}")?;
        }
        select.push(')');
        conn.prepare(&insert).await?;
        conn.prepare(&select).await?;
        Ok(count)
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
        read_rows(conn, "SELECT id, name, value FROM t ORDER BY name").await
    }

    /// Joins the tables `t` and `u` of [Self::with_join_tables] on a column
    /// that has no index. The join keeps the rows of `u` in a hash table, and
    /// probes it once for each row of `t`. Returns the number of rows read.
    pub async fn join_rows(&self) -> Result<usize> {
        let conn = self.db().connect()?;
        read_rows(
            &conn,
            "SELECT t.name, u.id FROM t JOIN u ON t.value = u.value",
        )
        .await
    }

    /// Writes `count` rows in one transaction. Each row fills one page, so the
    /// transaction has `count` leaf pages. When they do not fit in the page
    /// cache, the pager writes the oldest ones to the WAL before the commit.
    /// Returns the number of rows.
    pub async fn write_pages(&self, count: usize) -> Result<usize> {
        let conn = self.db().connect()?;
        conn.execute(
            "INSERT INTO blobs (data) SELECT zeroblob(?) FROM generate_series(1, ?)",
            (PAGE_BLOB_BYTES, count as i64),
        )
        .await?;
        Ok(count)
    }

    /// Inserts a row with a BLOB of `size` bytes, and then changes only its
    /// `tag` column. Returns the number of changed rows.
    pub async fn write_large_row(&self, size: usize) -> Result<u64> {
        let conn = self.db().connect()?;
        let inserted = conn
            .execute(
                "INSERT INTO blobs (id, tag, data) VALUES (1, 'new', zeroblob(?))",
                (size as i64,),
            )
            .await?;
        let updated = conn
            .execute("UPDATE blobs SET tag = 'changed' WHERE id = 1", ())
            .await?;
        Ok(inserted + updated)
    }

    /// Inserts one child row for each row of `parent` in one transaction of
    /// the database of [Self::with_parent_rows]. The foreign key check of each
    /// child row reads its parent key, and the transaction keeps each key that
    /// it read, to check it again at COMMIT. The transaction stays open until
    /// the end. Returns the number of child rows.
    pub async fn read_parent_rows(&self) -> Result<usize> {
        let conn = self.db().connect()?;
        conn.execute("PRAGMA foreign_keys = ON", ()).await?;
        conn.execute("BEGIN CONCURRENT", ()).await?;
        let children = conn
            .execute("INSERT INTO child SELECT id, id FROM parent", ())
            .await?;

        Ok(children as usize)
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

    /// Creates one database at the path `{prefix}-0.db` that also has `count`
    /// empty tables, each with ten columns and three indexes. The WAL is empty,
    /// so the open reads only the schema.
    pub async fn with_tables(prefix: &str, count: usize) -> Result<Self> {
        let files = Self::create(prefix, 1).await?;
        let db = turso::Builder::new_local(&files.paths[0]).build().await?;
        let conn = db.connect()?;
        conn.execute("BEGIN", ()).await?;
        for i in 0..count {
            conn.execute(
                &format!(
                    "CREATE TABLE table_{i} (
                        id INTEGER PRIMARY KEY,
                        email VARCHAR(255) UNIQUE,
                        first_name TEXT NOT NULL,
                        last_name TEXT,
                        status INTEGER DEFAULT 0,
                        amount REAL,
                        note TEXT,
                        parent_id INTEGER REFERENCES t(id),
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        updated_at TIMESTAMP
                    )"
                ),
                (),
            )
            .await?;
            conn.execute(
                &format!("CREATE INDEX table_{i}_parent ON table_{i} (parent_id)"),
                (),
            )
            .await?;
            conn.execute(
                &format!("CREATE INDEX table_{i}_name ON table_{i} (last_name, first_name)"),
                (),
            )
            .await?;
        }
        conn.execute("COMMIT", ()).await?;
        read_rows(&conn, "PRAGMA wal_checkpoint(TRUNCATE)").await?;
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
            rows_read += read_rows(&conn, "SELECT count(*) FROM t").await?;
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

/// Runs the query `sql` on `conn` and reads all its rows. Returns the number
/// of rows.
async fn read_rows(conn: &Connection, sql: &str) -> Result<usize> {
    let mut rows = conn.query(sql, ()).await?;
    let mut count = 0;
    while rows.next().await?.is_some() {
        count += 1;
    }
    Ok(count)
}
