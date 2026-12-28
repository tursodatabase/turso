//! Checkpoint with a WAL read that fails.
//!
//! [`ReadFailIo`] stores files in memory and, when armed, fails one read of
//! the WAL file when the read is issued. A checkpoint that fails must not keep
//! the pages that it collected for its next write batch: a later checkpoint of
//! the same connection would write those old pages over newer data in the
//! database file.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use turso_core::{
    io::FileSyncType, Buffer, Clock, Completion, CompletionError, ConnectOpts, Connection,
    Database, DatabaseOpts, File, OpenFlags, SessionRole, IO,
};
use turso_sqlite::SqliteDialect;

struct ReadFailIo {
    inner: Arc<dyn IO>,
    wal_path: String,
    /// Number of WAL reads to let through before one read fails. A negative
    /// value disarms the injection.
    reads_before_failure: Arc<AtomicI64>,
}

#[turso_macros::delegate(to = *self.inner)]
impl Clock for ReadFailIo {}

impl IO for ReadFailIo {
    fn open_file(
        &self,
        path: &str,
        flags: OpenFlags,
        direct: bool,
    ) -> turso_core::Result<Arc<dyn File>> {
        let inner = self.inner.open_file(path, flags, direct)?;
        let counter = (path == self.wal_path).then(|| self.reads_before_failure.clone());
        Ok(Arc::new(ReadFailFile { inner, counter }))
    }
    fn remove_file(&self, path: &str) -> turso_core::Result<()> {
        self.inner.remove_file(path)
    }
    fn step(&self) -> turso_core::Result<()> {
        self.inner.step()
    }
    fn cancel(&self, completions: &[Completion]) -> turso_core::Result<()> {
        self.inner.cancel(completions)
    }
    fn drain_completions(&self, completions: &[Completion]) -> turso_core::Result<()> {
        self.inner.drain_completions(completions)
    }
    fn file_id(&self, path: &str) -> turso_core::Result<turso_core::io::FileId> {
        self.inner.file_id(path)
    }
    fn fill_bytes(&self, dest: &mut [u8]) {
        self.inner.fill_bytes(dest)
    }
    fn generate_random_number(&self) -> i64 {
        self.inner.generate_random_number()
    }
}

struct ReadFailFile {
    inner: Arc<dyn File>,
    /// Set for the WAL file only.
    counter: Option<Arc<AtomicI64>>,
}

impl File for ReadFailFile {
    fn lock_file(&self, exclusive: bool) -> turso_core::Result<()> {
        self.inner.lock_file(exclusive)
    }
    fn unlock_file(&self) -> turso_core::Result<()> {
        self.inner.unlock_file()
    }
    fn pread(&self, pos: u64, c: Completion) -> turso_core::Result<Completion> {
        if let Some(counter) = &self.counter {
            if counter.load(Ordering::SeqCst) >= 0 && counter.fetch_sub(1, Ordering::SeqCst) == 0 {
                // The read fails when it is issued, not in its completion.
                return Err(turso_core::LimboError::CompletionError(
                    CompletionError::IOError(
                        std::io::ErrorKind::Other,
                        "injected WAL read failure",
                    ),
                ));
            }
        }
        self.inner.pread(pos, c)
    }
    fn pwrite(
        &self,
        pos: u64,
        buffer: Arc<Buffer>,
        c: Completion,
    ) -> turso_core::Result<Completion> {
        self.inner.pwrite(pos, buffer, c)
    }
    fn sync(&self, c: Completion, sync_type: FileSyncType) -> turso_core::Result<Completion> {
        self.inner.sync(c, sync_type)
    }
    fn truncate(&self, len: u64, c: Completion) -> turso_core::Result<Completion> {
        self.inner.truncate(len, c)
    }
    fn size(&self) -> turso_core::Result<u64> {
        self.inner.size()
    }
}

fn query_text(conn: &Arc<Connection>, sql: &str) -> anyhow::Result<Vec<String>> {
    let mut stmt = conn.prepare(sql)?;
    let mut out = Vec::new();
    stmt.run_with_row_callback(|row| {
        out.push(row.get::<String>(0)?);
        Ok(())
    })?;
    Ok(out)
}

/// Runs `PRAGMA wal_checkpoint(<mode>)` and returns its busy column.
fn wal_checkpoint(conn: &Arc<Connection>, mode: &str) -> anyhow::Result<i64> {
    let mut stmt = conn.prepare(format!("PRAGMA wal_checkpoint({mode})"))?;
    let mut busy = None;
    stmt.run_with_row_callback(|row| {
        busy = Some(row.get::<i64>(0)?);
        Ok(())
    })?;
    Ok(busy.expect("PRAGMA wal_checkpoint returns a row"))
}

#[test]
fn failed_checkpoint_read_does_not_leave_stale_pages_for_next_checkpoint() -> anyhow::Result<()> {
    let db_path = "checkpoint-read-failure.db".to_string();
    let reads_before_failure = Arc::new(AtomicI64::new(-1));
    let io = Arc::new(ReadFailIo {
        inner: Arc::new(turso_core::MemoryIO::new()),
        wal_path: format!("{db_path}-wal"),
        reads_before_failure: reads_before_failure.clone(),
    });
    let db = Database::open_file_with_flags(
        io,
        &db_path,
        OpenFlags::default(),
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )?;
    let writer = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    // Each table has one row, so each table is one page.
    writer.execute("CREATE TABLE a(v TEXT)")?;
    writer.execute("CREATE TABLE b(v TEXT)")?;
    writer.execute("CREATE TABLE c(v TEXT)")?;
    writer.execute("INSERT INTO a VALUES('a0')")?;
    writer.execute("INSERT INTO b VALUES('b0')")?;
    writer.execute("INSERT INTO c VALUES('c0')")?;
    assert_eq!(wal_checkpoint(&writer, "TRUNCATE")?, 0);

    // The checkpointer has read no table page yet, so its page cache holds no
    // page of a, b or c.
    let checkpointer = db.connect(ConnectOpts::new(SessionRole::Superuser))?;

    writer.execute("BEGIN")?;
    writer.execute("UPDATE a SET v = 'a1'")?;
    writer.execute("UPDATE b SET v = 'b1'")?;
    writer.execute("COMMIT")?;
    // The checkpointer reads the page of a from the WAL into its page cache.
    // Its checkpoint then takes that page from the cache, and the read of the
    // page of b from the WAL fails.
    assert_eq!(
        query_text(&checkpointer, "SELECT v FROM a")?,
        vec!["a1".to_string()]
    );

    reads_before_failure.store(0, Ordering::SeqCst);
    let busy = wal_checkpoint(&checkpointer, "TRUNCATE")?;
    assert!(
        reads_before_failure.load(Ordering::SeqCst) < 0,
        "the injected WAL read failure did not happen"
    );
    reads_before_failure.store(-1, Ordering::SeqCst);
    assert_eq!(busy, 1, "the checkpoint must fail when a WAL read fails");

    // Another connection writes a newer version of the page of a and copies
    // it into the database file.
    writer.execute("UPDATE a SET v = 'a2'")?;
    assert_eq!(wal_checkpoint(&writer, "TRUNCATE")?, 0);

    // The checkpointer copies a WAL that has only the page of c.
    writer.execute("UPDATE c SET v = 'c1'")?;
    assert_eq!(wal_checkpoint(&checkpointer, "TRUNCATE")?, 0);

    // The WAL is empty, so a new connection reads the database file.
    let reader = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    assert_eq!(
        query_text(&reader, "SELECT v FROM a")?,
        vec!["a2".to_string()]
    );
    assert_eq!(
        query_text(&reader, "SELECT v FROM c")?,
        vec!["c1".to_string()]
    );
    assert_eq!(
        query_text(&reader, "PRAGMA integrity_check")?,
        vec!["ok".to_string()]
    );
    Ok(())
}
