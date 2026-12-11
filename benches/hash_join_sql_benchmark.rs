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
//!   1,050,000 rows; if it counts a smaller estimate, it does not spill below
//!   1,700,000 rows. Thus this case shows the cost of such a spill.
//! - join_100k_wide_rows: 100,000 build rows with 1,000-byte payloads, about
//!   100 MB. The join spills, and loads each spilled partition again for the
//!   probe rows.
//! - distinct_1300k_keys: SELECT DISTINCT over 1,300,000 different keys, near
//!   the budget as in join_1300k_rows.
//!
//! The joins probe with the 200,000 rows of `p`. The first table in FROM is the
//! build side, because there are no statistics. The database is in memory, so the
//! benchmarks measure CPU work and not disk IO.
//!
//! CodSpeed runs the whole process in a CPU simulation that is much slower than
//! a real CPU, also the setup. Thus all cases use the same tables, which are made
//! once, and each run of a query takes less than half a second on a real CPU.
//!
//! Before the measurement, each benchmark checks its query plan, runs the query
//! once and prints the number of bytes that the hash table spilled.
//!
//! Run:  cargo bench -p turso_benches --bench hash_join_sql_benchmark --features bench

#[cfg(not(feature = "codspeed"))]
use criterion::{black_box, criterion_group, criterion_main, Criterion, SamplingMode};

#[cfg(feature = "codspeed")]
use codspeed_criterion_compat::{
    black_box, criterion_group, criterion_main, Criterion, SamplingMode,
};

use std::sync::Arc;
use turso_core::{ConnectOpts, Connection, Database, MemoryIO, SessionRole, Statement, StepResult};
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
];

struct Case {
    name: &'static str,
    query: &'static str,
    /// The rows of `EXPLAIN QUERY PLAN` for `query`
    plan: &'static [&'static str],
    /// Whether the hash table must spill, or `None` if it depends on how much
    /// memory a row uses
    spills: Option<bool>,
}

const CASES: &[Case] = &[
    Case {
        name: "join_200k_rows",
        query: "SELECT count(*), sum(m.v) FROM m JOIN p ON p.k = m.k",
        plan: &["HASH JOIN p", "SCAN m"],
        spills: Some(false),
    },
    Case {
        name: "join_1300k_rows",
        query: "SELECT count(*), sum(s.v) FROM s JOIN p ON p.k = s.k",
        plan: &["HASH JOIN p", "SCAN s"],
        spills: None,
    },
    Case {
        name: "join_100k_wide_rows",
        query: "SELECT count(*), sum(length(w.pad)) FROM w JOIN p ON p.k = w.k",
        plan: &["HASH JOIN p", "SCAN w"],
        spills: Some(true),
    },
    Case {
        name: "distinct_1300k_keys",
        query: "SELECT count(*) FROM (SELECT DISTINCT k FROM s)",
        plan: &["SCAN (subquery-0)", "SCAN s", "USE HASH TABLE FOR DISTINCT"],
        spills: None,
    },
];

#[turso_macros::codspeed_criterion_benchmark]
fn bench_hash_sql(c: &mut Criterion) {
    let (db, conn) = create_database();

    let mut group = c.benchmark_group("Hash SQL");
    // One run takes tens to hundreds of milliseconds, so take few samples with the
    // same number of runs in each.
    group.sampling_mode(SamplingMode::Flat);
    group.sample_size(10);

    for case in CASES {
        assert_plan(&db, &conn, case.query, case.plan);

        let mut stmt = conn.prepare(case.query).unwrap();
        drain(&db, &mut stmt);
        let spill_bytes = stmt.metrics().hash_join.spill_bytes_written;
        eprintln!("{}: the hash table spilled {spill_bytes} bytes", case.name);
        if let Some(spills) = case.spills {
            assert_eq!(spill_bytes > 0, spills, "spill of {}", case.name);
        }

        group.bench_function(case.name, |b| b.iter(|| drain(&db, &mut stmt)));
    }

    group.finish();
}

fn create_database() -> (Arc<Database>, Arc<Connection>) {
    #[allow(clippy::arc_with_non_send_sync)]
    let io = Arc::new(MemoryIO::new());
    let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    for sql in SETUP {
        let mut stmt = conn.prepare(sql).unwrap();
        drain(&db, &mut stmt);
    }
    (db, conn)
}

/// Fails if the query plan of `sql` is not `expected`, so that a change to the
/// planner fails the benchmark instead of changing what it measures.
fn assert_plan(db: &Database, conn: &Arc<Connection>, sql: &str, expected: &[&str]) {
    let mut explain = conn.prepare(format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
    let mut plan = Vec::new();
    loop {
        match explain.step().unwrap() {
            StepResult::Row => plan.push(explain.row().unwrap().get::<String>(3).unwrap()),
            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => db.io.step().unwrap(),
            StepResult::Done => break,
            StepResult::Interrupt | StepResult::Busy => unreachable!(),
        }
    }
    assert_eq!(plan, expected, "query plan of {sql}");
}

/// Step `stmt` to the end, then reset it so that it can run again
fn drain(db: &Database, stmt: &mut Statement) {
    loop {
        match stmt.step().unwrap() {
            StepResult::Row => {
                black_box(stmt.row());
            }
            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                db.io.step().unwrap();
            }
            StepResult::Done => break,
            StepResult::Interrupt | StepResult::Busy => unreachable!(),
        }
    }
    stmt.reset().unwrap();
}

criterion_group!(benches, bench_hash_sql);
criterion_main!(benches);
