//! A page read that fails with `Busy` in the middle of a B-tree walk. After
//! `Busy`, an application retries the same `step()`. The statement must then
//! give the same result as with no `Busy`: a scan returns every row exactly
//! once, `count(*)` counts every row once, and `DELETE` and `DROP` free every
//! page of the tree.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use turso_core::{
    io::{FileId, FileSyncType},
    Buffer, Clock, Completion, ConnectOpts, Connection, Database, File, LimboError, MemoryIO,
    MonotonicInstant, OpenFlags, OpenOptions, SessionRole, StepResult, Value, WallClockInstant, IO,
};
use turso_sqlite::SqliteDialect;

const ROWS: i64 = 200;

/// Gives each database its own path. The process shares one `Database` per
/// path, and the tests run in parallel.
static NEXT_DB: AtomicU64 = AtomicU64::new(0);

#[derive(Default)]
struct BusyRead {
    /// The Nth `pread` from now returns `Err(Busy)`. 0 means no fault.
    countdown: AtomicU64,
    fired: AtomicBool,
}

struct BusyReadIo {
    inner: Arc<dyn IO>,
    fault: Arc<BusyRead>,
}

impl Clock for BusyReadIo {
    fn current_time_monotonic(&self) -> MonotonicInstant {
        self.inner.current_time_monotonic()
    }
    fn current_time_wall_clock(&self) -> WallClockInstant {
        self.inner.current_time_wall_clock()
    }
}

impl IO for BusyReadIo {
    fn open_file(
        &self,
        path: &str,
        flags: OpenFlags,
        direct: bool,
    ) -> turso_core::Result<Arc<dyn File>> {
        Ok(Arc::new(BusyReadFile {
            inner: self.inner.open_file(path, flags, direct)?,
            fault: self.fault.clone(),
        }))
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
    fn file_id(&self, path: &str) -> turso_core::Result<FileId> {
        self.inner.file_id(path)
    }
    fn is_memory(&self) -> bool {
        self.inner.is_memory()
    }
    fn fill_bytes(&self, dest: &mut [u8]) {
        self.inner.fill_bytes(dest)
    }
    fn generate_random_number(&self) -> i64 {
        self.inner.generate_random_number()
    }
}

struct BusyReadFile {
    inner: Arc<dyn File>,
    fault: Arc<BusyRead>,
}

impl File for BusyReadFile {
    fn lock_file(&self, exclusive: bool) -> turso_core::Result<()> {
        self.inner.lock_file(exclusive)
    }
    fn unlock_file(&self) -> turso_core::Result<()> {
        self.inner.unlock_file()
    }
    fn pread(&self, pos: u64, c: Completion) -> turso_core::Result<Completion> {
        let hit = self
            .fault
            .countdown
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok_and(|previous| previous == 1);
        if hit {
            self.fault.fired.store(true, Ordering::SeqCst);
            return Err(LimboError::Busy);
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

/// Runs `sql` on a new connection, whose page cache is cold. The `busy_at`-th
/// page read of the statement fails with `Busy`, and the statement retries the
/// step. Returns the database, the connection and column 0 of each row, or
/// `None` if the statement has fewer than `busy_at` page reads.
fn run_with_busy_read(
    sql: &str,
    busy_at: u64,
) -> Option<(Arc<Database>, Arc<Connection>, Vec<Value>)> {
    let fault = Arc::new(BusyRead::default());
    let io: Arc<dyn IO> = Arc::new(BusyReadIo {
        inner: Arc::new(MemoryIO::new()),
        fault: fault.clone(),
    });
    let path = format!("busy-read-{}.db", NEXT_DB.fetch_add(1, Ordering::Relaxed));
    let db = Database::open(io, &path, OpenOptions::new(Arc::new(SqliteDialect))).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, k TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX tk ON t(k)").unwrap();
    for i in 1..=ROWS {
        // 100-byte keys put about 35 rows on a page, so the trees have
        // several leaf pages below an interior page.
        conn.execute(format!("INSERT INTO t VALUES ({i}, '{i:0>100}')"))
            .unwrap();
    }
    // Move the pages to the database file. A new connection has a cold page
    // cache, so it reads each page with `pread`.
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let reader = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let mut stmt = reader.prepare(sql).unwrap();

    fault.countdown.store(busy_at, Ordering::SeqCst);
    let mut rows = Vec::new();
    for _ in 0..10_000 {
        match stmt.step() {
            Ok(StepResult::Row) => rows.push(stmt.row().unwrap().get_value(0).clone()),
            Ok(StepResult::IO) => stmt._io().step().unwrap(),
            Ok(StepResult::Busy) | Err(LimboError::Busy) => {}
            Ok(StepResult::Done) => {
                drop(stmt);
                return fault
                    .fired
                    .load(Ordering::SeqCst)
                    .then_some((db, reader, rows));
            }
            other => panic!("{sql}: unexpected {other:?}"),
        }
    }
    panic!("{sql}: the statement did not finish");
}

/// The integers in column 0 of the rows of `sql`.
fn query_ints(conn: &Arc<Connection>, sql: &str) -> Vec<i64> {
    let mut stmt = conn.prepare(sql).unwrap();
    stmt.run_collect_rows()
        .unwrap()
        .into_iter()
        .map(|row| row[0].as_int().unwrap())
        .collect()
}

#[test]
fn test_scan_returns_all_rows_after_a_retried_busy_page_read() {
    let scans = [
        ("SELECT id FROM t ORDER BY id", false),
        ("SELECT id FROM t ORDER BY id DESC", true),
        (
            "SELECT id FROM t INDEXED BY tk WHERE k >= '' ORDER BY k",
            false,
        ),
        (
            "SELECT id FROM t INDEXED BY tk WHERE k >= '' ORDER BY k DESC",
            true,
        ),
    ];
    for (sql, descending) in scans {
        let mut want: Vec<i64> = (1..=ROWS).collect();
        if descending {
            want.reverse();
        }
        let mut faults = 0;
        for busy_at in 1..=8 {
            let Some((_db, _conn, rows)) = run_with_busy_read(sql, busy_at) else {
                continue;
            };
            faults += 1;
            let ids: Vec<i64> = rows.iter().map(|v| v.as_int().unwrap()).collect();
            assert_eq!(ids, want, "{sql}: page read {busy_at} failed with Busy");
        }
        assert!(faults > 0, "{sql}: no page read failed with Busy");
    }
}

#[test]
fn test_count_is_exact_after_a_retried_busy_page_read() {
    // `count(*)` with no WHERE clause walks the pages and adds their cell
    // counts. It does not use the scan of the test above.
    let sql = "SELECT count(*) FROM t";
    let mut faults = 0;
    for busy_at in 1..=8 {
        let Some((_db, _conn, rows)) = run_with_busy_read(sql, busy_at) else {
            continue;
        };
        faults += 1;
        assert_eq!(
            rows,
            [Value::from_i64(ROWS)],
            "{sql}: page read {busy_at} failed with Busy"
        );
    }
    assert!(faults > 0, "{sql}: no page read failed with Busy");
}

#[test]
fn test_delete_and_drop_free_every_page_after_a_retried_busy_page_read() {
    // Each statement frees whole B-trees. `check` shows that the statement
    // did its work. `PRAGMA integrity_check` shows that it freed every page
    // of the trees: a page that is in no tree and not on the freelist is
    // "never used".
    let cases = [
        ("DELETE FROM t", "SELECT count(*) FROM t", 0),
        ("DROP INDEX tk", "SELECT count(*) FROM sqlite_schema", 1),
        ("DROP TABLE t", "SELECT count(*) FROM sqlite_schema", 0),
    ];
    for (sql, check, want) in cases {
        let mut faults = 0;
        for busy_at in 1..=20 {
            let Some((_db, conn, _)) = run_with_busy_read(sql, busy_at) else {
                continue;
            };
            faults += 1;
            assert_eq!(
                query_ints(&conn, check),
                [want],
                "{sql}: page read {busy_at} failed with Busy"
            );
            let mut stmt = conn.prepare("PRAGMA integrity_check").unwrap();
            let report: Vec<String> = stmt
                .run_collect_rows()
                .unwrap()
                .into_iter()
                .map(|row| row[0].to_string())
                .collect();
            assert_eq!(
                report,
                ["ok"],
                "{sql}: page read {busy_at} failed with Busy"
            );
        }
        assert!(faults > 0, "{sql}: no page read failed with Busy");
    }
}
