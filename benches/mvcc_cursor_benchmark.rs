//! Benchmarks for reads through MVCC cursors when the database holds entries that
//! the reading transaction cannot see (hidden entries). A change to the MVCC cursor
//! can make each hidden entry cost much more, or make a query visit hidden entries
//! that it did not visit before. These benchmarks make such a change show in CodSpeed.
//!
//! There are two kinds of hidden entries:
//!
//!   - mvstore : rows inserted and then deleted after the last checkpoint. Only the
//!     MvStore has these rows. The B-tree does not have them.
//!   - btree   : rows that a checkpoint wrote to the B-tree and that a later
//!     transaction deleted or updated. The B-tree has these rows, and MvStore
//!     versions hide them.
//!
//! `PRAGMA mvcc_checkpoint_threshold = -1` stops automatic checkpoints, so the
//! benchmarks control with `PRAGMA wal_checkpoint(TRUNCATE)` which rows are in the
//! B-tree. A checkpoint also removes unused row versions, so the setup does not
//! checkpoint after it makes the hidden entries.
//!
//! The benchmarks:
//!
//!   - scan        : count(*), max(v), min(k) and full scans of the table and of an
//!     index over hidden entries before (and after) a few visible rows.
//!   - queue       : equality and range seeks on an index where MvStore versions hide
//!     almost all B-tree entries (`UPDATE t SET status = 'done'`).
//!   - join_probe  : a LEFT JOIN that probes a UNIQUE index, in key order and in
//!     random order, with and without hidden entries.
//!   - first_rowid : the first INSERT after the database opens again, on a table where
//!     all rows are hidden. The first insert finds the largest rowid of the table.
//!   - scan_with_writes : a scan where another connection inserts rows between the
//!     steps of the scan.
//!   - ends        : ORDER BY ... LIMIT 1 at each end of the table and of an index.
//!   - range       : a range scan of the table and of an index whose range ends at the
//!     last visible row, with hidden entries after the end of the range. The `_all`
//!     variants have a range that holds all the hidden entries, so they measure the
//!     cost of a hidden entry in a range with an end.
//!
//! Only the query is measured. The database is built before the measurement.
//!
//! Run:  cargo bench -p turso_benches --bench mvcc_cursor_benchmark

use divan::{black_box, Bencher};
use mimalloc::MiMalloc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use turso_core::{
    ConnectOpts, Connection, Database, MemoryIO, SessionRole, Statement, StepResult, Value,
};
use turso_sqlite::SqliteDialect;

#[global_allocator]
static ALLOC: MiMalloc = MiMalloc;

/// Number of hidden entries in each table. With this many entries, a query that
/// visits all of them takes milliseconds, so a change in the cost of one hidden
/// entry is easy to see.
const HIDDEN: i64 = 10_000;

/// Number of visible rows in the tables of the scan and ends benchmarks.
const VISIBLE: i64 = 10;

/// The visible rows of the scan and ends benchmarks have the ids from `FIRST_VISIBLE`
/// to `LAST_VISIBLE`. Half of the hidden rows come before them, and half after them.
const FIRST_VISIBLE: i64 = HIDDEN / 2;
const LAST_VISIBLE: i64 = FIRST_VISIBLE + VISIBLE - 1;
const VISIBLE_SUM: i64 = (FIRST_VISIBLE + LAST_VISIBLE) * VISIBLE / 2;

/// Number of rows in the outer table of the join benchmarks.
const PROBES: i64 = 5_000;

/// Number of rows of the scan between two inserts in scan_with_writes.
const ROWS_PER_WRITE: usize = 100;

#[cfg(not(feature = "codspeed"))]
fn main() {
    divan::Divan::default().sample_count(20).main();
}

#[cfg(feature = "codspeed")]
fn main() {
    divan::main();
}

// --- scan ----------------------------------------------------------------------

#[turso_macros::divan_bench_single_call(args = ["mvstore", "btree"])]
fn scan_count(bencher: Bencher, kind: &str) {
    let plan = "SCAN t USING COVERING INDEX t_v";
    bench_scan(bencher, kind, "SELECT count(*) FROM t", plan, VISIBLE);
}

#[turso_macros::divan_bench_single_call(args = ["mvstore", "btree"])]
fn scan_table(bencher: Bencher, kind: &str) {
    bench_scan(bencher, kind, "SELECT sum(w) FROM t", "SCAN t", VISIBLE_SUM);
}

#[turso_macros::divan_bench_single_call(args = ["mvstore", "btree"])]
fn scan_index(bencher: Bencher, kind: &str) {
    let plan = "SEARCH t USING COVERING INDEX t_k (k>=?)";
    bench_scan(
        bencher,
        kind,
        "SELECT sum(k) FROM t WHERE k >= 0",
        plan,
        VISIBLE_SUM,
    );
}

#[turso_macros::divan_bench_single_call(args = ["mvstore", "btree"])]
fn scan_min_index(bencher: Bencher, kind: &str) {
    let plan = "SCAN t USING COVERING INDEX t_k";
    bench_scan(bencher, kind, "SELECT min(k) FROM t", plan, FIRST_VISIBLE);
}

#[turso_macros::divan_bench_single_call(args = ["mvstore", "btree"])]
fn scan_max_index(bencher: Bencher, kind: &str) {
    let plan = "SCAN t USING COVERING INDEX t_v";
    bench_scan(bencher, kind, "SELECT max(v) FROM t", plan, LAST_VISIBLE);
}

// --- ends ----------------------------------------------------------------------

#[turso_macros::divan_bench_single_call(args = ["mvstore", "btree"])]
fn ends_rowid_first(bencher: Bencher, kind: &str) {
    let sql = "SELECT id FROM t ORDER BY id LIMIT 1";
    bench_scan(bencher, kind, sql, "SCAN t", FIRST_VISIBLE);
}

#[turso_macros::divan_bench_single_call(args = ["mvstore", "btree"])]
fn ends_rowid_last(bencher: Bencher, kind: &str) {
    let sql = "SELECT id FROM t ORDER BY id DESC LIMIT 1";
    bench_scan(bencher, kind, sql, "SCAN t", LAST_VISIBLE);
}

#[turso_macros::divan_bench_single_call(args = ["mvstore", "btree"])]
fn ends_index_first(bencher: Bencher, kind: &str) {
    let sql = "SELECT k FROM t ORDER BY k LIMIT 1";
    bench_scan(
        bencher,
        kind,
        sql,
        "SCAN t USING COVERING INDEX t_k",
        FIRST_VISIBLE,
    );
}

#[turso_macros::divan_bench_single_call(args = ["mvstore", "btree"])]
fn ends_index_last(bencher: Bencher, kind: &str) {
    let sql = "SELECT k FROM t ORDER BY k DESC LIMIT 1";
    bench_scan(
        bencher,
        kind,
        sql,
        "SCAN t USING COVERING INDEX t_k",
        LAST_VISIBLE,
    );
}

// --- range ---------------------------------------------------------------------

#[turso_macros::divan_bench_single_call(args = ["mvstore", "btree"])]
fn range_rowid(bencher: Bencher, kind: &str) {
    let sql = format!("SELECT sum(w) FROM t WHERE {}", visible_range("id"));
    let plan = "SEARCH t USING INTEGER PRIMARY KEY (rowid>=? AND rowid<=?)";
    bench_scan(bencher, kind, &sql, plan, VISIBLE_SUM);
}

#[turso_macros::divan_bench_single_call(args = ["mvstore", "btree"])]
fn range_index(bencher: Bencher, kind: &str) {
    let sql = format!("SELECT sum(k) FROM t WHERE {}", visible_range("k"));
    let plan = "SEARCH t USING COVERING INDEX t_k (k>=? AND k<=?)";
    bench_scan(bencher, kind, &sql, plan, VISIBLE_SUM);
}

#[turso_macros::divan_bench_single_call(args = ["mvstore", "btree"])]
fn range_rowid_all(bencher: Bencher, kind: &str) {
    let sql = format!("SELECT sum(w) FROM t WHERE {}", full_range("id"));
    let plan = "SEARCH t USING INTEGER PRIMARY KEY (rowid>=? AND rowid<=?)";
    bench_scan(bencher, kind, &sql, plan, VISIBLE_SUM);
}

#[turso_macros::divan_bench_single_call(args = ["mvstore", "btree"])]
fn range_index_all(bencher: Bencher, kind: &str) {
    let sql = format!("SELECT sum(k) FROM t WHERE {}", full_range("k"));
    let plan = "SEARCH t USING COVERING INDEX t_k (k>=? AND k<=?)";
    bench_scan(bencher, kind, &sql, plan, VISIBLE_SUM);
}

/// The range of the visible rows. `HIDDEN / 2` hidden entries come after its end, and
/// the scan must not step over them.
fn visible_range(column: &str) -> String {
    format!("{column} BETWEEN {FIRST_VISIBLE} AND {LAST_VISIBLE}")
}

/// A range that holds all the rows of the table.
fn full_range(column: &str) -> String {
    format!("{column} BETWEEN 0 AND {}", HIDDEN + VISIBLE)
}

/// Runs `sql` on the table of [`build_scan_table`]. `sql` must have the query plan
/// `plan`, so that a change of the planner fails the benchmark instead of changing
/// what it measures. `sql` must return one row with the one value `expected`, so a
/// query that sees hidden rows fails the benchmark.
fn bench_scan(bencher: Bencher, kind: &str, sql: &str, plan: &str, expected: i64) {
    let bench = BenchDb::new();
    build_scan_table(&bench, HiddenKind::parse(kind));
    assert_eq!(bench.plan(sql), [plan], "query plan of {sql}");
    bench.assert_one_value(sql, expected);
    let mut stmt = bench.conn.prepare(sql).unwrap();
    bencher.bench_local(|| drain(black_box(&bench.db), black_box(&mut stmt)));
}

/// Creates `t(id, k, v, w)` with indexes on `k` and `v`, and `k = v = w = id`. The
/// rows from `FIRST_VISIBLE` to `LAST_VISIBLE` are visible and in the B-tree. The
/// `HIDDEN` other rows are hidden. So a walk from either
/// end of the table or of an index passes `HIDDEN / 2` hidden entries before it
/// finds a visible row.
fn build_scan_table(bench: &BenchDb, kind: HiddenKind) {
    bench.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER, v INTEGER, w INTEGER)");
    bench.execute("CREATE INDEX t_k ON t(k)");
    bench.execute("CREATE INDEX t_v ON t(v)");
    let visible = FIRST_VISIBLE..=LAST_VISIBLE;
    let all = 0..HIDDEN + VISIBLE;
    let insert = "INSERT INTO t VALUES (?1, ?1, ?1, ?1)";
    let delete_hidden = format!("DELETE FROM t WHERE id < {FIRST_VISIBLE} OR id > {LAST_VISIBLE}");
    match kind {
        HiddenKind::MvStore => {
            bench.insert_ids(insert, visible.clone());
            bench.checkpoint();
            bench.insert_ids(insert, all.filter(|id| !visible.contains(id)));
            bench.execute(&delete_hidden);
        }
        HiddenKind::BTree => {
            bench.insert_ids(insert, all);
            bench.checkpoint();
            bench.execute(&delete_hidden);
        }
    }
    bench.assert_one_value("SELECT count(*) FROM t", VISIBLE);
}

// --- queue ---------------------------------------------------------------------

#[turso_macros::divan_bench_single_call]
fn queue_count_equal(bencher: Bencher) {
    bench_queue(
        bencher,
        "SELECT count(*) FROM t WHERE status = 'pending'",
        10,
    );
}

#[turso_macros::divan_bench_single_call]
fn queue_next_job(bencher: Bencher) {
    bench_queue(
        bencher,
        "SELECT id FROM t WHERE status = 'pending' LIMIT 1",
        HIDDEN,
    );
}

#[turso_macros::divan_bench_single_call]
fn queue_count_range(bencher: Bencher) {
    bench_queue(
        bencher,
        "SELECT count(*) FROM t WHERE status >= 'p' AND status < 'q'",
        10,
    );
}

/// A job queue: `HIDDEN + 10` jobs were 'pending' at the last checkpoint, and then
/// all but the last 10 became 'done'. The index on `status` in the B-tree still has
/// `HIDDEN + 10` 'pending' entries, and MvStore versions hide all but 10 of them.
/// `expected` is the one value that the query returns.
fn bench_queue(bencher: Bencher, sql: &str, expected: i64) {
    let bench = BenchDb::new();
    bench.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, status TEXT NOT NULL, payload TEXT)");
    bench.execute("CREATE INDEX t_status ON t(status)");
    bench.insert_ids(
        "INSERT INTO t VALUES (?1, 'pending', 'job payload')",
        0..HIDDEN + 10,
    );
    bench.checkpoint();
    bench.execute(&format!("UPDATE t SET status = 'done' WHERE id < {HIDDEN}"));
    let plan = bench.plan(sql);
    assert!(
        plan.iter().any(|line| line.contains("USING")),
        "{sql} does not use the index: {plan:?}"
    );
    let mut stmt = bench.conn.prepare(sql).unwrap();
    assert_eq!(collect(&bench.db, &mut stmt), [[Value::from_i64(expected)]]);
    bencher.bench_local(|| drain(black_box(&bench.db), black_box(&mut stmt)));
}

// --- join_probe ----------------------------------------------------------------

#[turso_macros::divan_bench_single_call(args = ["none", "mvstore", "btree"])]
fn join_probe_in_order(bencher: Bencher, hidden: &str) {
    bench_join(bencher, hidden, false);
}

#[turso_macros::divan_bench_single_call(args = ["none", "mvstore", "btree"])]
fn join_probe_random(bencher: Bencher, hidden: &str) {
    bench_join(bencher, hidden, true);
}

/// `p` has `PROBES` rows, and `p.x` takes each value from `0` to `PROBES - 1`, in
/// order of the rowid or in random order. `t` has a UNIQUE column `u` with the even
/// values from `0` to `PROBES - 1`, so half of the probes find a row. With hidden
/// entries, `t` also has hidden rows with the odd values of `u`, so each probe that
/// finds no visible row lands on a hidden entry. `p` and the visible rows of `t` are
/// in the B-tree.
fn bench_join(bencher: Bencher, hidden: &str, random: bool) {
    let sql = "SELECT count(*), count(t.u) FROM p LEFT JOIN t ON t.u = p.x";
    let bench = BenchDb::new();
    bench.execute("CREATE TABLE p(id INTEGER PRIMARY KEY, x INTEGER)");
    bench.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, u INTEGER UNIQUE, v INTEGER)");
    let insert_p = if random {
        // 7919 is prime and does not divide PROBES, so this is a permutation of
        // 0..PROBES.
        format!("INSERT INTO p VALUES (?1, ?1 * 7919 % {PROBES})")
    } else {
        "INSERT INTO p VALUES (?1, ?1)".to_string()
    };
    bench.insert_ids(&insert_p, 0..PROBES);
    let insert_t = "INSERT INTO t VALUES (?1, ?1, ?1)";
    let even = (0..PROBES).filter(|id| id % 2 == 0);
    let odd = (0..PROBES).filter(|id| id % 2 == 1);
    match hidden {
        "none" => {
            bench.insert_ids(insert_t, even);
            bench.checkpoint();
        }
        "mvstore" => {
            bench.insert_ids(insert_t, even);
            bench.checkpoint();
            bench.insert_ids(insert_t, odd);
            bench.execute("DELETE FROM t WHERE u % 2 = 1");
        }
        "btree" => {
            bench.insert_ids(insert_t, 0..PROBES);
            bench.checkpoint();
            bench.execute("DELETE FROM t WHERE u % 2 = 1");
        }
        _ => panic!("unknown kind of hidden entries: {hidden}"),
    }
    let plan = bench.plan(sql);
    assert!(
        plan.iter().any(|line| line.starts_with("SEARCH t USING")),
        "{sql} does not probe the index on t.u: {plan:?}"
    );
    let mut stmt = bench.conn.prepare(sql).unwrap();
    assert_eq!(
        collect(&bench.db, &mut stmt),
        [[Value::from_i64(PROBES), Value::from_i64(PROBES / 2)]]
    );
    bencher.bench_local(|| drain(black_box(&bench.db), black_box(&mut stmt)));
}

// --- first_rowid ---------------------------------------------------------------

/// `sample_size = 1`, because each call needs its own open Database. If two inputs
/// were open at the same time, they would share one Database and its rowid allocator.
#[turso_macros::divan_bench_single_call(args = ["mvstore", "btree"], sample_size = 1)]
fn first_rowid(bencher: Bencher, kind: &str) {
    let kind = HiddenKind::parse(kind);
    let bench = BenchDb::new();
    bench.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER)");
    let insert = "INSERT INTO t VALUES (?1, ?1)";
    match kind {
        HiddenKind::MvStore => {
            // One row, so that the table has a B-tree with a page.
            bench.insert_ids(insert, 0..1);
            bench.checkpoint();
            bench.insert_ids(insert, 1..HIDDEN);
        }
        HiddenKind::BTree => {
            bench.insert_ids(insert, 0..HIDDEN);
            bench.checkpoint();
        }
    }
    bench.execute("DELETE FROM t");
    let BenchDb { io, path, db, conn } = bench;
    drop(conn);
    drop(db);
    // The rowid allocator is in the MvStore, which the Database shares among its
    // connections. So only a new Database allocates the first rowid again.
    bencher
        .with_inputs(|| {
            let reopened = BenchDb::open(io.clone(), path.clone());
            // The insert is rolled back when the measurement ends, so all calls
            // see the same database.
            reopened.execute("BEGIN");
            let stmt = reopened
                .conn
                .prepare("INSERT INTO t(a) VALUES (1)")
                .unwrap();
            RollbackOnDrop {
                stmt,
                bench: reopened,
            }
        })
        .bench_local_values(|mut input: RollbackOnDrop| {
            drain(&input.bench.db, &mut input.stmt);
            input
        });
}

/// Rolls back the transaction of the first_rowid benchmark after the measurement.
struct RollbackOnDrop {
    stmt: Statement,
    bench: BenchDb,
}

impl Drop for RollbackOnDrop {
    fn drop(&mut self) {
        self.bench.execute("ROLLBACK");
    }
}

// --- scan_with_writes ----------------------------------------------------------

/// A scan of `t` on one connection, while a second connection inserts a row into `t`
/// after each `ROWS_PER_WRITE` rows of the scan. The insert changes the MvStore under
/// the open cursor, so the cursor must find its place again.
///
/// The benchmark uses MemoryIO and all pages are in the page cache, so the scan does
/// not return for IO. A cursor that does more work only after it returns for IO is
/// not measured here.
///
/// `sample_size = 1`, because each input is a full database, and divan makes all
/// inputs of a sample before it measures them.
#[turso_macros::divan_bench_single_call(args = ["mvstore", "btree"], sample_size = 1)]
fn scan_with_writes(bencher: Bencher, kind: &str) {
    let kind = HiddenKind::parse(kind);
    bencher
        .with_inputs(|| {
            // Each call inserts rows, so each call gets a new database.
            let bench = BenchDb::new();
            bench.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)");
            let insert = "INSERT INTO t VALUES (?1, ?1)";
            // Even rows are visible, odd rows are hidden.
            match kind {
                HiddenKind::MvStore => {
                    bench.insert_ids(insert, (0..2 * HIDDEN).filter(|id| id % 2 == 0));
                    bench.checkpoint();
                    bench.insert_ids(insert, (0..2 * HIDDEN).filter(|id| id % 2 == 1));
                }
                HiddenKind::BTree => {
                    bench.insert_ids(insert, 0..2 * HIDDEN);
                    bench.checkpoint();
                }
            }
            bench.execute("DELETE FROM t WHERE id % 2 = 1");
            let writer = bench
                .db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            let scan = bench.conn.prepare("SELECT v FROM t").unwrap();
            let write = writer.prepare("INSERT INTO t(v) VALUES (-1)").unwrap();
            ScanWithWrites {
                scan,
                write,
                _writer: writer,
                bench,
            }
        })
        .bench_local_values(|mut input: ScanWithWrites| {
            let rows = input.run();
            // The scan reads a snapshot from before the inserts.
            assert_eq!(rows, HIDDEN as usize);
            input
        });
}

struct ScanWithWrites {
    scan: Statement,
    write: Statement,
    _writer: Arc<Connection>,
    bench: BenchDb,
}

impl ScanWithWrites {
    /// Steps the scan to the end and inserts a row after each `ROWS_PER_WRITE` rows.
    /// Returns the number of rows of the scan.
    fn run(&mut self) -> usize {
        let db = &self.bench.db;
        let mut rows = 0;
        loop {
            match self.scan.step().unwrap() {
                StepResult::Row => {
                    black_box(self.scan.row());
                    rows += 1;
                    if rows % ROWS_PER_WRITE == 0 {
                        drain(db, &mut self.write);
                    }
                }
                StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                    db.io.step().unwrap()
                }
                StepResult::Done => break,
                StepResult::Interrupt | StepResult::Busy => unreachable!(),
            }
        }
        self.scan.reset().unwrap();
        rows
    }
}

// --- helpers -------------------------------------------------------------------

#[derive(Clone, Copy)]
enum HiddenKind {
    /// Rows inserted and deleted after the last checkpoint.
    MvStore,
    /// Rows written by the last checkpoint and deleted after it.
    BTree,
}

impl HiddenKind {
    fn parse(kind: &str) -> Self {
        match kind {
            "mvstore" => Self::MvStore,
            "btree" => Self::BTree,
            _ => panic!("unknown kind of hidden entries: {kind}"),
        }
    }
}

/// Each database gets its own file name, because a file name that is open already
/// gives the open Database again.
static NEXT_DB: AtomicUsize = AtomicUsize::new(0);

struct BenchDb {
    io: Arc<MemoryIO>,
    path: String,
    db: Arc<Database>,
    conn: Arc<Connection>,
}

impl BenchDb {
    /// Creates an empty MVCC database.
    fn new() -> Self {
        #[allow(clippy::arc_with_non_send_sync)]
        let io = Arc::new(MemoryIO::new());
        let path = format!("mvcc-cursor-{}.db", NEXT_DB.fetch_add(1, Ordering::Relaxed));
        Self::open(io, path)
    }

    fn open(io: Arc<MemoryIO>, path: String) -> Self {
        let db = Database::open_file(io.clone(), &path, Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let bench = Self { io, path, db, conn };
        // A database that is MVCC already stays MVCC.
        bench.execute("PRAGMA journal_mode = 'mvcc'");
        // No automatic checkpoint, so the setup decides what is in the B-tree.
        bench.execute("PRAGMA mvcc_checkpoint_threshold = -1");
        // 64 MiB, more than each database, so the measurement does no IO.
        bench.execute("PRAGMA cache_size = -65536");
        bench
    }

    fn execute(&self, sql: &str) {
        let mut stmt = self.conn.prepare(sql).unwrap();
        drain(&self.db, &mut stmt);
    }

    /// Moves all committed rows to the B-tree.
    fn checkpoint(&self) {
        self.execute("PRAGMA wal_checkpoint(TRUNCATE)");
    }

    /// Runs `sql` once for each id, with the id as `?1`, in one transaction.
    fn insert_ids(&self, sql: &str, ids: impl IntoIterator<Item = i64>) {
        self.execute("BEGIN");
        let mut stmt = self.conn.prepare(sql).unwrap();
        for id in ids {
            stmt.bind_at(1.try_into().unwrap(), Value::from_i64(id))
                .unwrap();
            drain(&self.db, &mut stmt);
        }
        self.execute("COMMIT");
    }

    /// Fails if `sql` does not return exactly one row with the one value `expected`.
    fn assert_one_value(&self, sql: &str, expected: i64) {
        let mut stmt = self.conn.prepare(sql).unwrap();
        assert_eq!(
            collect(&self.db, &mut stmt),
            [[Value::from_i64(expected)]],
            "{sql}"
        );
    }

    /// Returns the lines of `EXPLAIN QUERY PLAN sql`.
    fn plan(&self, sql: &str) -> Vec<String> {
        let mut stmt = self
            .conn
            .prepare(format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap();
        collect(&self.db, &mut stmt)
            .into_iter()
            .map(|row| row[3].to_string())
            .collect()
    }
}

/// Steps `stmt` to the end, resets it and returns all rows.
fn collect(db: &Database, stmt: &mut Statement) -> Vec<Vec<Value>> {
    let mut rows = Vec::new();
    loop {
        match stmt.step().unwrap() {
            StepResult::Row => rows.push(stmt.row().unwrap().get_values().cloned().collect()),
            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => db.io.step().unwrap(),
            StepResult::Done => break,
            StepResult::Interrupt | StepResult::Busy => unreachable!(),
        }
    }
    stmt.reset().unwrap();
    rows
}

/// Steps `stmt` to the end, resets it and returns the number of rows.
fn drain(db: &Database, stmt: &mut Statement) -> usize {
    let mut rows = 0;
    loop {
        match stmt.step().unwrap() {
            StepResult::Row => {
                black_box(stmt.row());
                rows += 1;
            }
            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => db.io.step().unwrap(),
            StepResult::Done => break,
            StepResult::Interrupt | StepResult::Busy => unreachable!(),
        }
    }
    stmt.reset().unwrap();
    rows
}
