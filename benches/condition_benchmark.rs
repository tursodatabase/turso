//! SELECT statements that scan a table of 5,000 rows.
//!
//! Ten benchmarks test a condition for each row: a comparison in CASE, iif() or FILTER, an IN
//! list or an IN subquery for a column without an index, or LIKE with text that is not ASCII. One
//! benchmark reads four columns of each row in MVCC mode. No other benchmark that CodSpeed runs
//! measures these statements.
//!
//! Each measurement executes one prepared statement on a database on `MemoryIO`. The setup is not
//! measured.
//!
//! Run:  cargo bench -p turso_benches --bench condition_benchmark

use divan::{black_box, Bencher};
use mimalloc::MiMalloc;
use turso_benches::prepare_on_new_database;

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

/// The 1,000 values are in an index, they are the rowids of a table, or they have no index.
#[turso_macros::divan_bench_single_call(args = ["indexed", "id", "not_indexed"])]
fn in_subquery(bencher: Bencher, column: &str) {
    let sql = format!("SELECT count(*) FROM t WHERE b IN (SELECT {column} FROM s)");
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

/// Measures `sql` on a new database in `journal_mode` with 5,000 rows in `t` and
/// 1,000 rows in `s`.
fn bench_scan(bencher: Bencher, journal_mode: &str, sql: &str) {
    let journal_mode = format!("PRAGMA journal_mode = {journal_mode}");
    let setup = [
        journal_mode.as_str(),
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, c TEXT)",
        "INSERT INTO t SELECT value, value % 100, (value * 7919) % 10007, 'wörld ñandú ' || value \
         FROM generate_series(1, 5000)",
        "CREATE TABLE s(id INTEGER PRIMARY KEY, indexed INTEGER, not_indexed INTEGER)",
        "CREATE INDEX s_indexed ON s(indexed)",
        "INSERT INTO s SELECT value * 10, value * 10, value * 10 FROM generate_series(1, 1000)",
    ];
    let mut statement = prepare_on_new_database(setup, sql);
    bencher.bench_local(|| {
        black_box(&mut statement).run_ignore_rows().unwrap();
        statement.reset().unwrap();
    });
}
