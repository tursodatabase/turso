//! Hash joins and hash DISTINCT, run from SQL through the whole engine.
//!
//! hash_spill_benchmark measures the hash table alone, with small memory budgets.
//! These benchmarks run SQL with the default budget of a release build (64 MiB),
//! so they show if a build side spills in a real query, and what the spill costs
//! next to the rest of the query. CodSpeed builds the benchmarks without
//! `test_helper`, so a benchmark cannot set a smaller budget. Thus the size of each
//! build side is chosen against 64 MiB:
//!
//! - join_200k_rows: 200,000 small build rows. They fit in the budget, so the
//!   join does not spill.
//! - join_1300k_rows: 1,300,000 small build rows, near the budget. Whether the
//!   join spills depends on how much memory the budget counts for a row: if it
//!   counts the memory that the rows really use, the join spills from about
//!   1,050,000 rows; if it counts an estimate of 40 bytes for a row, it does not
//!   spill below about 1,680,000 rows. Thus this case shows the cost of such a
//!   spill.
//! - join_100k_wide_rows: 100,000 build rows with 1,000-byte payloads, about
//!   100 MB. The join spills, and loads each spilled partition again for the
//!   probe rows.
//! - distinct_1300k_keys: SELECT DISTINCT over the 1,300,000 different keys of
//!   join_1300k_rows. As there, whether it spills depends on how much memory
//!   the budget counts for a key: with an estimate of 24 bytes for a key, it
//!   does not spill below about 2,800,000 keys.
//! - left_join_200k_rows: the rows of join_200k_rows in a LEFT JOIN. The hash
//!   table marks the build rows that match, and then scans for the rows that
//!   did not match.
//! - nocase_join_200k_rows: 200,000 build rows with a NOCASE text key, 4 rows
//!   for each key. The probe keys have other letter case, so each match
//!   compares two keys under NOCASE, and each probe that matches reads 4 rows.
//!
//! The joins above probe with the 200,000 rows of `p`. The first table in FROM
//! is the build side, because there are no statistics. The database is in
//! memory, so the benchmarks measure CPU work and not disk IO.
//!
//! The cases below join on an equality and a range. For them, the planner
//! chooses between a hash join, a temporary index and a seek in the inner table
//! for each outer row, and the seek can read most of the inner table for each
//! outer row. Thus their tables are small:
//!
//! - join_range_2k_rows: `b.user_id = a.user_id AND b.id < a.id` in a table of
//!   2,000 rows, 10 rows for each user.
//! - left_join_constant_range_2k_rows: the same table in a LEFT JOIN with the
//!   constant bound `b.id > 10`, which holds almost all rows.
//! - range_and_key_join_3k_by_100k_rows: `rk.a = lk.x AND rk.id < lk.id * 10`,
//!   with 3,000 outer rows and 100,000 inner rows, 100 inner rows for each key.
//! - narrow_constant_range_left_join: 10 outer rows and 200,000 inner rows with
//!   statistics, and `bo.id > 199990`, which holds 10 rows.
//! - wide_constant_range_left_join: the same tables with `bo.id > 10`, which
//!   holds almost all rows.
//!
//! ANALYZE runs only on the tables of the last two cases, so the other cases
//! have no statistics.
//!
//! CodSpeed runs the whole process in a CPU simulation that is much slower than
//! a real CPU, also the setup. Thus all cases share one database, whose tables
//! are made once, and each run of a query takes less than half a second on a
//! real CPU. CodSpeed runs each query 6 times: 5 runs to warm up and 1 run that
//! it measures.
//!
//! Before the measurement, each benchmark checks its query plan, runs the query
//! once, checks its result and prints the hash join metrics, such as the bytes
//! that the build side and the probe side spilled. A wrong result fails the
//! benchmark, so that a bug cannot show as a faster run.
//!
//! A build with debug assertions has a hash table budget of 32 KiB, so the
//! benchmark needs a build without them, such as `cargo bench`.
//!
//! Run:  cargo bench -p turso_benches --bench hash_join_sql_benchmark --features bench

#[cfg(not(feature = "codspeed"))]
use criterion::{criterion_group, criterion_main, Criterion, SamplingMode};

#[cfg(feature = "codspeed")]
use codspeed_criterion_compat::{criterion_group, criterion_main, Criterion, SamplingMode};

use std::sync::Arc;
use turso_core::{ConnectOpts, Connection, Database, MemoryIO, SessionRole, Statement};
use turso_sqlite::SqliteDialect;

#[cfg(not(target_family = "wasm"))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// The tables of all cases
const SETUP: &[&str] = &[
    "CREATE TABLE m(id INTEGER PRIMARY KEY, k INTEGER, v INTEGER)",
    "CREATE TABLE s(id INTEGER PRIMARY KEY, k INTEGER, v INTEGER)",
    "CREATE TABLE w(id INTEGER PRIMARY KEY, k INTEGER, pad BLOB)",
    "CREATE TABLE p(id INTEGER PRIMARY KEY, k INTEGER)",
    "INSERT INTO m SELECT value, value * 2, value * 7 FROM generate_series(1, 200000)",
    "INSERT INTO s SELECT value, value * 2, value * 7 FROM generate_series(1, 1300000)",
    "INSERT INTO w SELECT value, value * 2, zeroblob(1000) FROM generate_series(1, 100000)",
    "INSERT INTO p SELECT value, value * 3 FROM generate_series(1, 200000)",
    "CREATE TABLE n(id INTEGER PRIMARY KEY, t TEXT COLLATE NOCASE, v INTEGER)",
    "INSERT INTO n SELECT value, 'Key_' || (value / 4), value FROM generate_series(1, 200000)",
    "CREATE TABLE ev(id INTEGER PRIMARY KEY, user_id INTEGER)",
    "INSERT INTO ev SELECT value, value % 200 FROM generate_series(1, 2000)",
    "CREATE TABLE lk(id INTEGER PRIMARY KEY, x INTEGER)",
    "INSERT INTO lk SELECT value, value % 1000 FROM generate_series(1, 3000)",
    "CREATE TABLE rk(id INTEGER PRIMARY KEY, a INTEGER)",
    "INSERT INTO rk SELECT value, value % 1000 FROM generate_series(1, 100000)",
    "CREATE TABLE ao(id INTEGER PRIMARY KEY, k INTEGER)",
    "INSERT INTO ao SELECT value, value + 89 FROM generate_series(1, 10)",
    "CREATE TABLE bo(id INTEGER PRIMARY KEY, k INTEGER)",
    "INSERT INTO bo SELECT value, value % 100 FROM generate_series(1, 200000)",
    "ANALYZE ao",
    "ANALYZE bo",
];

struct Case {
    name: &'static str,
    query: &'static str,
    /// The rows of `EXPLAIN QUERY PLAN` for `query`
    plan: &'static [&'static str],
    /// The one result row of `query`, as computed by SQLite
    result: &'static [i64],
    /// `Some(true)` if the hash table must spill, `Some(false)` if it must not
    /// spill, or `None` if it depends on how much memory a row uses
    spills: Option<bool>,
}

const CASES: &[Case] = &[
    Case {
        name: "join_200k_rows",
        query: "SELECT count(*), sum(m.v) FROM m JOIN p ON p.k = m.k",
        plan: &["HASH JOIN p", "SCAN m"],
        result: &[66666, 46666433331],
        spills: Some(false),
    },
    Case {
        name: "join_1300k_rows",
        query: "SELECT count(*), sum(s.v) FROM s JOIN p ON p.k = s.k",
        plan: &["HASH JOIN p", "SCAN s"],
        result: &[100000, 105001050000],
        spills: None,
    },
    Case {
        name: "join_100k_wide_rows",
        query: "SELECT count(*), sum(length(w.pad)) FROM w JOIN p ON p.k = w.k",
        plan: &["HASH JOIN p", "SCAN w"],
        result: &[33333, 33333000],
        spills: Some(true),
    },
    Case {
        name: "distinct_1300k_keys",
        query: "SELECT count(*) FROM (SELECT DISTINCT k FROM s)",
        plan: &["SCAN (subquery-0)", "SCAN s", "USE HASH TABLE FOR DISTINCT"],
        result: &[1300000],
        spills: None,
    },
    Case {
        name: "left_join_200k_rows",
        query: "SELECT count(*), count(p.id) FROM m LEFT JOIN p ON p.k = m.k",
        plan: &["HASH JOIN p", "SCAN m"],
        result: &[200000, 66666],
        spills: Some(false),
    },
    Case {
        name: "nocase_join_200k_rows",
        query: "SELECT count(*), sum(n.v) FROM n JOIN p ON n.t = 'key_' || p.k",
        plan: &["HASH JOIN p", "SCAN n"],
        result: &[66664, 6666633324],
        spills: Some(false),
    },
    Case {
        name: "join_range_2k_rows",
        query: "SELECT count(*) FROM ev a JOIN ev b ON b.user_id = a.user_id AND b.id < a.id",
        plan: &[
            "SCAN ev AS a",
            "SEARCH b USING INTEGER PRIMARY KEY (rowid<?)",
        ],
        result: &[9000],
        spills: Some(false),
    },
    Case {
        name: "left_join_constant_range_2k_rows",
        query: "SELECT count(*), count(b.id) FROM ev a \
                LEFT JOIN ev b ON b.user_id = a.user_id AND b.id > 10",
        plan: &[
            "SCAN ev AS a",
            "SEARCH b USING INTEGER PRIMARY KEY (rowid>?) LEFT-JOIN",
        ],
        result: &[19900, 19900],
        spills: Some(false),
    },
    Case {
        name: "range_and_key_join_3k_by_100k_rows",
        query: "SELECT count(*), sum(rk.id) FROM lk JOIN rk ON rk.a = lk.x AND rk.id < lk.id * 10",
        plan: &["HASH JOIN lk", "SCAN rk"],
        result: &[45012, 449940280],
        spills: Some(false),
    },
    Case {
        name: "narrow_constant_range_left_join",
        query: "SELECT count(*), count(bo.id) FROM ao \
                LEFT JOIN bo ON bo.k = ao.k AND bo.id > 199990",
        plan: &[
            "SCAN ao",
            "SEARCH bo USING INTEGER PRIMARY KEY (rowid>?) LEFT-JOIN",
        ],
        result: &[10, 9],
        spills: Some(false),
    },
    Case {
        name: "wide_constant_range_left_join",
        query: "SELECT count(*), count(bo.id) FROM ao \
                LEFT JOIN bo ON bo.k = ao.k AND bo.id > 10",
        plan: &[
            "SCAN ao",
            "SEARCH bo USING INTEGER PRIMARY KEY (rowid>?) LEFT-JOIN",
        ],
        result: &[20000, 20000],
        spills: Some(false),
    },
];

#[turso_macros::codspeed_criterion_benchmark]
fn bench_hash_sql(c: &mut Criterion) {
    assert!(
        !cfg!(debug_assertions),
        "a build with debug assertions has a hash table budget of 32 KiB, not 64 MiB"
    );
    let conn = create_database();

    let mut group = c.benchmark_group("Hash SQL");
    // One run takes tens to hundreds of milliseconds, so take few samples with the
    // same number of runs in each.
    group.sampling_mode(SamplingMode::Flat);
    group.sample_size(10);

    for case in CASES {
        assert_plan(&conn, case.query, case.plan);

        let mut stmt = conn.prepare(case.query).unwrap();
        assert_eq!(
            result_row(&mut stmt),
            case.result,
            "result of {}",
            case.name
        );
        // A statement that ran no hash join has no hash join metrics.
        let metrics = stmt
            .metrics()
            .hash_join
            .as_deref()
            .cloned()
            .unwrap_or_default();
        eprintln!("{}: {metrics:?}", case.name);
        if let Some(spills) = case.spills {
            assert_eq!(
                metrics.spill_bytes_written > 0,
                spills,
                "{}: the build side spilled {} bytes with the 64 MiB budget, \
                 but the case expects spill = {spills}",
                case.name,
                metrics.spill_bytes_written
            );
        }

        group.bench_function(case.name, |b| b.iter(|| drain(&mut stmt)));
    }

    group.finish();
}

fn create_database() -> Arc<Connection> {
    let io = Arc::new(MemoryIO::new());
    let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    for sql in SETUP {
        let mut stmt = conn.prepare(sql).unwrap();
        drain(&mut stmt);
    }
    conn
}

/// Fails if the query plan of `sql` is not `expected`, so that a change to the
/// planner fails the benchmark instead of changing what it measures.
fn assert_plan(conn: &Arc<Connection>, sql: &str, expected: &[&str]) {
    let mut explain = conn.prepare(format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
    let mut plan = Vec::new();
    explain
        .run_with_row_callback(|row| {
            plan.push(row.get::<String>(3)?);
            Ok(())
        })
        .unwrap();
    assert_eq!(plan, expected, "query plan of {sql}");
}

/// Runs `stmt`, which must return one row of integers, returns that row and
/// resets `stmt` so that it can run again
fn result_row(stmt: &mut Statement) -> Vec<i64> {
    let num_columns = stmt.num_columns();
    let mut rows = Vec::new();
    stmt.run_with_row_callback(|row| {
        rows.push(
            (0..num_columns)
                .map(|i| row.get::<i64>(i))
                .collect::<turso_core::Result<Vec<_>>>()?,
        );
        Ok(())
    })
    .unwrap();
    stmt.reset().unwrap();
    let [row] = <[Vec<i64>; 1]>::try_from(rows).expect("the query returns one row");
    row
}

/// Runs `stmt` to the end, then resets it so that it can run again
fn drain(stmt: &mut Statement) {
    stmt.run_ignore_rows().unwrap();
    stmt.reset().unwrap();
}

criterion_group!(benches, bench_hash_sql);
criterion_main!(benches);
