//! SELECT statements that test a condition for each row of a table scan.
//!
//! No other benchmark measures these conditions: a comparison in CASE, iif() and FILTER, a
//! long IN list on a column without an index, and LIKE with text that is not ASCII. One more
//! statement reads several columns of each row in MVCC mode.
//!
//! Each measurement executes one prepared statement on a database on `MemoryIO` with
//! 5,000 rows. The setup is not measured.
//!
//! Run:  cargo bench -p turso_benches --bench condition_benchmark

use divan::{black_box, Bencher};
use mimalloc::MiMalloc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use turso_core::{ConnectOpts, Database, MemoryIO, SessionRole, Statement};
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

#[turso_macros::divan_bench_single_call]
fn case_when(bencher: Bencher) {
    bench_scan(
        bencher,
        "WAL",
        "SELECT sum(CASE WHEN a < 25 THEN 1 WHEN a < 50 AND b > 100 THEN 2 ELSE 3 END) FROM t",
    );
}

#[turso_macros::divan_bench_single_call]
fn case_with_base(bencher: Bencher) {
    bench_scan(
        bencher,
        "WAL",
        "SELECT sum(CASE a WHEN 1 THEN 10 WHEN 2 THEN 20 ELSE 0 END) FROM t",
    );
}

#[turso_macros::divan_bench_single_call]
fn iif(bencher: Bencher) {
    bench_scan(bencher, "WAL", "SELECT sum(iif(a > 50, b, a)) FROM t");
}

#[turso_macros::divan_bench_single_call]
fn filter_clause(bencher: Bencher) {
    bench_scan(
        bencher,
        "WAL",
        "SELECT count(*) FILTER (WHERE a > 50), sum(b) FILTER (WHERE a < 10) FROM t",
    );
}

#[turso_macros::divan_bench_single_call(args = [10, 200])]
fn in_list(bencher: Bencher, len: i64) {
    let values: Vec<String> = (0..len).map(|i| (i * 7919 % 20011).to_string()).collect();
    let sql = format!("SELECT count(*) FROM t WHERE b IN ({})", values.join(","));
    bench_scan(bencher, "WAL", &sql);
}

#[turso_macros::divan_bench_single_call]
fn like_text_that_is_not_ascii(bencher: Bencher) {
    bench_scan(
        bencher,
        "WAL",
        "SELECT count(*) FROM t WHERE c LIKE '%ñandú 1%'",
    );
}

#[turso_macros::divan_bench_single_call]
fn four_columns_mvcc(bencher: Bencher) {
    bench_scan(
        bencher,
        "'mvcc'",
        "SELECT sum(id), sum(a), sum(b), count(c) FROM t",
    );
}

fn bench_scan(bencher: Bencher, journal_mode: &str, sql: &str) {
    let mut statement = prepare_statement(journal_mode, sql);
    bencher.bench_local(|| {
        black_box(&mut statement).run_ignore_rows().unwrap();
        statement.reset().unwrap();
    });
}

fn prepare_statement(journal_mode: &str, sql: &str) -> Statement {
    /// Each database gets its own file name, because a file name that is
    /// open already gives the open Database again.
    static NEXT_DB: AtomicUsize = AtomicUsize::new(0);
    #[allow(clippy::arc_with_non_send_sync)]
    let io = Arc::new(MemoryIO::new());
    let path = format!("condition-{}.db", NEXT_DB.fetch_add(1, Ordering::Relaxed));
    let db = Database::open_file(io, &path, Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    for sql in [
        format!("PRAGMA journal_mode = {journal_mode}").as_str(),
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, c TEXT)",
        "INSERT INTO t SELECT value, value % 100, (value * 7919) % 10007, 'wörld ñandú ' || value \
         FROM generate_series(1, 5000)",
    ] {
        conn.execute(sql).unwrap();
    }
    conn.prepare(sql).unwrap()
}
