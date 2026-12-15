//! A write transaction that spills the same pages to the WAL many times.
//!
//! When the page cache is full, the pager writes dirty pages to the WAL: it
//! spills them. A DELETE that changes an index in random order changes a page
//! again after the page spilled, so the same page spills many times. These
//! benchmarks show the cost of such a transaction and of the WAL that it
//! leaves:
//!
//!   - delete_with_repeated_spills : `DELETE FROM t WHERE id % 2 = 0`,
//!     including the commit, with a page cache of 200 pages.
//!   - open_after_repeated_spills  : opening a copy of the database and of the
//!     WAL that this DELETE left, and one point query. WAL recovery reads and
//!     checks each frame of the WAL.
//!
//! The table has an INTEGER PRIMARY KEY and an index on a text column whose
//! order is not the order of the rowids. The table and the index have about
//! 500 pages each. Each measurement uses a new WAL database on `MemoryIO`,
//! made from a copy of prepared files. The setup is not measured.
//!
//! Run:  cargo bench -p turso_benches --bench wal_spill_benchmark

use divan::{black_box, Bencher};
use mimalloc::MiMalloc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use turso_core::storage::sqlite3_ondisk::WAL_HEADER_SIZE;
use turso_core::{
    Buffer, Completion, ConnectOpts, Connection, Database, MemoryIO, OpenFlags, SessionRole,
    Statement, IO,
};
use turso_sqlite::SqliteDialect;

#[global_allocator]
static ALLOC: MiMalloc = MiMalloc;

#[cfg(not(feature = "codspeed"))]
fn main() {
    divan::Divan::default().sample_count(20).main();
}

#[cfg(feature = "codspeed")]
fn main() {
    divan::main();
}

/// Number of rows in `t`.
const ROWS: i64 = 20_000;
/// Size of the page cache, in pages. The table and the index have about 1,100
/// pages, so the DELETE must spill. `PRAGMA cache_size` raises a smaller value
/// to 200.
const CACHE_PAGES: i64 = 200;

/// Each database gets its own file name, because a file name that is open
/// already gives the open Database again.
static NEXT_DB: AtomicUsize = AtomicUsize::new(0);

#[turso_macros::divan_bench_single_call]
fn delete_with_repeated_spills(bencher: Bencher) {
    // Make sure that the DELETE does what the benchmark says before measuring.
    LazyLock::force(&SPILLED_IMAGE);

    bencher
        .with_inputs(DeleteFixture::new)
        .bench_local_values(|mut fixture| {
            black_box(&mut fixture.delete).run_ignore_rows().unwrap();
            fixture
        });
}

#[turso_macros::divan_bench_single_call]
fn open_after_repeated_spills(bencher: Bencher) {
    let image = &*SPILLED_IMAGE;
    // Make sure that WAL recovery accepts the DELETE before measuring.
    let conn = MemoryFiles::new(&image.db, &image.wal).open();
    assert_eq!(
        query_i64(&conn, "SELECT count(*) FROM t"),
        ROWS / 2,
        "WAL recovery did not apply the DELETE ({} WAL bytes)",
        image.wal.len()
    );

    bencher
        .with_inputs(|| MemoryFiles::new(&image.db, &image.wal))
        .bench_local_values(|files| {
            let conn = files.open();
            black_box(query_i64(&conn, "SELECT id FROM t WHERE id = 1"));
            (files, conn)
        });
}

/// A database whose DELETE is prepared.
struct DeleteFixture {
    files: MemoryFiles,
    conn: Arc<Connection>,
    delete: Statement,
}

impl DeleteFixture {
    fn new() -> Self {
        let files = MemoryFiles::new(&SEEDED_DB, &[]);
        let conn = files.open();
        conn.execute("PRAGMA synchronous = OFF").unwrap();
        conn.execute("PRAGMA wal_autocheckpoint = 0").unwrap();
        conn.execute(format!("PRAGMA cache_size = {CACHE_PAGES}"))
            .unwrap();
        assert_eq!(
            query_i64(&conn, "PRAGMA cache_size"),
            CACHE_PAGES,
            "the page cache must have {CACHE_PAGES} pages"
        );
        let delete = conn.prepare("DELETE FROM t WHERE id % 2 = 0").unwrap();
        Self {
            files,
            conn,
            delete,
        }
    }
}

/// The database file with `ROWS` rows in `t` and every page checkpointed, so
/// that the WAL is empty.
static SEEDED_DB: LazyLock<Vec<u8>> = LazyLock::new(|| {
    let files = MemoryFiles::new(&[], &[]);
    let conn = files.open();
    conn.execute("PRAGMA journal_mode = WAL").unwrap();
    conn.execute("PRAGMA synchronous = OFF").unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT NOT NULL)")
        .unwrap();
    conn.execute("CREATE INDEX t_v ON t(v)").unwrap();
    // `(id * 7919) % ROWS` puts the keys of the index in an order that is not
    // the order of the rowids. The suffix makes each key about 100 bytes long,
    // so that the index has many pages.
    conn.execute(format!(
        "INSERT INTO t SELECT value, printf('%08d', (value * 7919) % {ROWS}) || '{}' \
         FROM generate_series(1, {ROWS})",
        "x".repeat(92)
    ))
    .unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let wal_len = files.read(&files.wal_path()).len();
    assert_eq!(
        wal_len, 0,
        "wal_checkpoint(TRUNCATE) left {wal_len} WAL bytes"
    );
    files.read(&files.db_path)
});

/// The database file and the WAL that the DELETE of
/// `delete_with_repeated_spills` leaves, before any checkpoint. Making them
/// checks that the DELETE spills and deletes half of the rows.
static SPILLED_IMAGE: LazyLock<Image> = LazyLock::new(|| {
    let mut fixture = DeleteFixture::new();
    let conn = &fixture.conn;
    let files = &fixture.files;
    conn.execute("BEGIN").unwrap();
    fixture.delete.run_ignore_rows().unwrap();
    // Before the commit, only a spill writes frames to the WAL.
    let wal_len = files.read(&files.wal_path()).len();
    assert!(
        wal_len > WAL_HEADER_SIZE,
        "the DELETE did not spill: before the commit, the WAL has {wal_len} bytes"
    );
    conn.execute("COMMIT").unwrap();
    assert_eq!(
        query_i64(conn, "SELECT count(*) FROM t"),
        ROWS / 2,
        "the DELETE must delete half of the rows"
    );
    Image {
        db: files.read(&files.db_path),
        wal: files.read(&files.wal_path()),
    }
});

/// A copy of the bytes of a database file and of its WAL.
struct Image {
    db: Vec<u8>,
    wal: Vec<u8>,
}

/// A database file and its WAL on a new `MemoryIO`.
struct MemoryFiles {
    io: Arc<MemoryIO>,
    db_path: String,
}

impl MemoryFiles {
    fn new(db: &[u8], wal: &[u8]) -> Self {
        #[allow(clippy::arc_with_non_send_sync)]
        let io = Arc::new(MemoryIO::new());
        let db_path = format!("wal-spill-{}.db", NEXT_DB.fetch_add(1, Ordering::Relaxed));
        let files = Self { io, db_path };
        files.write(&files.db_path, db);
        files.write(&files.wal_path(), wal);
        files
    }

    fn open(&self) -> Arc<Connection> {
        let db =
            Database::open_file(self.io.clone(), &self.db_path, Arc::new(SqliteDialect)).unwrap();
        db.connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap()
    }

    fn wal_path(&self) -> String {
        format!("{}-wal", self.db_path)
    }

    /// Creates the file at `path` with the bytes `bytes`.
    fn write(&self, path: &str, bytes: &[u8]) {
        let file = self.io.open_file(path, OpenFlags::Create, false).unwrap();
        if bytes.is_empty() {
            return;
        }
        let buf = Arc::new(Buffer::new(bytes.to_vec()));
        let c = file.pwrite(0, buf, Completion::new_write(|_| {})).unwrap();
        self.io.wait_for_completion(c).unwrap();
    }

    fn read(&self, path: &str) -> Vec<u8> {
        let file = self
            .io
            .open_file(path, OpenFlags::None, false)
            .unwrap_or_else(|err| panic!("cannot open {path}: {err}"));
        let len = file.size().unwrap() as usize;
        if len == 0 {
            return Vec::new();
        }
        let buf = Arc::new(Buffer::new_temporary(len));
        let c = file
            .pread(0, Completion::new_read(buf.clone(), |_| None))
            .unwrap();
        self.io.wait_for_completion(c).unwrap();
        buf.as_slice().to_vec()
    }
}

/// The integer in the first column of the last row of `sql`.
fn query_i64(conn: &Arc<Connection>, sql: &str) -> i64 {
    let mut result = None;
    conn.query(sql)
        .unwrap()
        .unwrap()
        .run_with_row_callback(|row| {
            result = Some(row.get::<i64>(0)?);
            Ok(())
        })
        .unwrap();
    result.unwrap_or_else(|| panic!("expected an integer row from {sql}"))
}
