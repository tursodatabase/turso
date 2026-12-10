//! Benchmarks for reads that seek a B-tree instead of scanning it.
//!
//!   - point_rowid : SELECT v FROM t WHERE id = ?   (seek on the table B-tree)
//!   - point_index : SELECT v FROM t WHERE k = ?    (seek on an index, then on the table)
//!   - range_rowid : SELECT v FROM t WHERE id >= ? AND id < ?  (10, 100 and 1000 rows)
//!   - range_index : SELECT v FROM t WHERE k >= ? AND k < ?    (10, 100 and 1000 rows)
//!   - in_after_eq_prefix : SELECT d FROM pk4 WHERE a = ? AND b = ? AND c IN (10 values)
//!   - in_on_second_column : SELECT d FROM pk4 WHERE a = ? AND b IN (10 values) AND c = ?
//!   - in_on_two_columns : SELECT d FROM pk4 WHERE a IN (2 values) AND b = ? AND c IN (10 values)
//!   - in_subquery_after_eq_prefix : SELECT d FROM pk4 WHERE a = ? AND b = ? AND c IN (SELECT c FROM keys)
//!   - in_filter_after_analyze : SELECT d FROM pk4 WHERE a = ? AND b IN (10 values) AND c IN (10 values)
//!     AND d IN (10 values), after ANALYZE
//!
//! Each call of the measured closure binds a different key, steps the prepared
//! statement to the end and resets it. The keys are spread over the table, so the
//! benchmarks do not read the same leaf page each time. The page cache holds the
//! whole database, so the benchmarks measure CPU work and not IO.
//!
//! The index benchmarks read `v` from the table, so each row found in the index
//! also needs a seek on the table B-tree. In range_index, most of the cost is these
//! table seeks.
//!
//! The `in_*` benchmarks use `pk4(a, b, c, d)` with PRIMARY KEY (a, b, c, d). SQLite
//! puts each `IN` column into the index seek key and seeks once for each `IN` value.
//! When Turso cannot do that, it seeks with the columns before the `IN` and reads all
//! index entries with that prefix. The expected plans show which columns Turso seeks.
//! Each `in_*` lookup returns at most 20 rows, so the time shows how many index
//! entries the search reads, and not the cost to return the rows.
//!
//! in_filter_after_analyze runs ANALYZE first. Each `(a, b, c)` prefix has one row,
//! so SQLite does not seek once for each value of the `IN` on `d`: it reads the row
//! of each `(a, b, c)` and uses the `IN` on `d` as a filter. This benchmark returns
//! 100 rows.
//!
//! The `in_*` benchmarks make `PK4_LOOKUPS` different lookups before the
//! measurement, check the number of rows of each one, and then run them in turn.
//!
//! Run:  cargo bench -p turso_benches --bench seek_benchmark

use divan::{black_box, AllocProfiler};
use mimalloc::MiMalloc;
use std::sync::Arc;
use turso_benches::Bencher;
use turso_core::{
    ConnectOpts, Connection, Database, MemoryIO, SessionRole, Statement, StepResult, Value,
};
use turso_sqlite::SqliteDialect;

#[global_allocator]
static ALLOC: AllocProfiler<MiMalloc> = AllocProfiler::new(MiMalloc);

/// Number of rows in the table. With 100,000 rows the table B-tree and the index
/// have interior pages, so a seek goes through more than one level.
const ROWS: i64 = 100_000;

/// Row `id` has `k = id * K_FACTOR % ROWS`. The factor is prime and does not divide
/// `ROWS`, so each `k` occurs once, and rows that are next to each other in the index
/// are far apart in the table.
const K_FACTOR: i64 = 7_919;

/// The key of the next lookup is the previous key plus this step, modulo the number
/// of keys. The step is prime and does not divide the number of keys, so the lookups
/// visit all keys before one repeats, and two lookups in a row are far apart in the
/// B-tree. The step is not `K_FACTOR`, because with that step the lookups by `k` would
/// read the table rows in order.
const KEY_STEP: i64 = 4_099;

/// Number of distinct values of `a`, `b` and `c` in `pk4`. Each `(a, b, c)`
/// occurs once, so `pk4` has 4 * 20 * 500 = 40,000 rows. Each `a` prefix has
/// 10,000 index entries, and each `(a, b)` prefix has 500.
const PK4_A: i64 = 4;
const PK4_B: i64 = 20;
const PK4_C: i64 = 500;

/// Number of values in each `IN` list on `b` or `c`.
const IN_VALUES: i64 = 10;

/// Number of values in the `IN` list on `a`. It is less than `PK4_A`, so the
/// `IN` does not select all rows.
const IN_A_VALUES: i64 = 2;

/// Distance between two values of one `IN` list. The step has no common factor
/// with `PK4_A`, `PK4_B` or `PK4_C`, and no `IN` list has more values than its
/// column, so the values of one list are all different.
const IN_STEP: i64 = 7;

/// Number of different lookups that an `in_*` benchmark runs.
const PK4_LOOKUPS: i64 = 500;

#[cfg(not(feature = "codspeed"))]
fn main() {
    divan::Divan::default().sample_count(50).main();
}

#[cfg(feature = "codspeed")]
fn main() {
    divan::main();
}

#[turso_macros::divan_bench]
fn point_rowid(bencher: Bencher) {
    bench_point(
        bencher,
        "SELECT v FROM t WHERE id = ?1",
        &["SEARCH t USING INTEGER PRIMARY KEY (rowid=?)"],
    );
}

#[turso_macros::divan_bench]
fn point_index(bencher: Bencher) {
    bench_point(
        bencher,
        "SELECT v FROM t WHERE k = ?1",
        &["SEARCH t USING INDEX t_k (k=?)"],
    );
}

#[turso_macros::divan_bench(args = [10, 100, 1000])]
fn range_rowid(bencher: Bencher, rows: i64) {
    bench_range(
        bencher,
        "SELECT v FROM t WHERE id >= ?1 AND id < ?2",
        &["SEARCH t USING INTEGER PRIMARY KEY (rowid>=? AND rowid<?)"],
        rows,
    );
}

#[turso_macros::divan_bench(args = [10, 100, 1000])]
fn range_index(bencher: Bencher, rows: i64) {
    bench_range(
        bencher,
        "SELECT v FROM t WHERE k >= ?1 AND k < ?2",
        &["SEARCH t USING INDEX t_k (k>=? AND k<?)"],
        rows,
    );
}

#[turso_macros::divan_bench]
fn in_after_eq_prefix(bencher: Bencher) {
    bench_in(
        bencher,
        "SELECT d FROM pk4 WHERE a = ?1 AND b = ?2 \
         AND c IN (?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
        &["SEARCH pk4 USING COVERING INDEX sqlite_autoindex_pk4_1 (a=? AND b=? AND c=?)"],
        IN_VALUES,
        |n| {
            let mut params = vec![pk4_a(n, 0), pk4_b(n, 0)];
            params.extend((0..IN_VALUES).map(|i| pk4_c(n, i)));
            params
        },
    );
}

#[turso_macros::divan_bench]
fn in_on_second_column(bencher: Bencher) {
    bench_in(
        bencher,
        "SELECT d FROM pk4 WHERE a = ?1 \
         AND b IN (?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11) AND c = ?12",
        &["SEARCH pk4 USING COVERING INDEX sqlite_autoindex_pk4_1 (a=? AND b=? AND c=?)"],
        IN_VALUES,
        |n| {
            let mut params = vec![pk4_a(n, 0)];
            params.extend((0..IN_VALUES).map(|i| pk4_b(n, i)));
            params.push(pk4_c(n, 0));
            params
        },
    );
}

#[turso_macros::divan_bench]
fn in_on_two_columns(bencher: Bencher) {
    bench_in(
        bencher,
        "SELECT d FROM pk4 WHERE a IN (?1, ?2) AND b = ?3 \
         AND c IN (?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
        &["SEARCH pk4 USING COVERING INDEX sqlite_autoindex_pk4_1 (a=? AND b=? AND c=?)"],
        IN_A_VALUES * IN_VALUES,
        |n| {
            let mut params: Vec<Value> = (0..IN_A_VALUES).map(|i| pk4_a(n, i)).collect();
            params.push(pk4_b(n, 0));
            params.extend((0..IN_VALUES).map(|i| pk4_c(n, i)));
            params
        },
    );
}

#[turso_macros::divan_bench]
fn in_subquery_after_eq_prefix(bencher: Bencher) {
    bench_in(
        bencher,
        "SELECT d FROM pk4 WHERE a = ?1 AND b = ?2 AND c IN (SELECT c FROM keys)",
        &[
            "LIST SUBQUERY 1",
            "SCAN keys",
            "SEARCH pk4 USING COVERING INDEX sqlite_autoindex_pk4_1 (a=? AND b=? AND c=?)",
        ],
        IN_VALUES,
        |n| vec![pk4_a(n, 0), pk4_b(n, 0)],
    );
}

#[turso_macros::divan_bench]
fn in_filter_after_analyze(bencher: Bencher) {
    bench_in_with_setup(
        bencher,
        "ANALYZE",
        "SELECT d FROM pk4 WHERE a = ?1 \
         AND b IN (?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11) \
         AND c IN (?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21) \
         AND d IN ('d', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm')",
        &["SEARCH pk4 USING COVERING INDEX sqlite_autoindex_pk4_1 (a=? AND b=? AND c=?)"],
        IN_VALUES * IN_VALUES,
        |n| {
            let mut params = vec![pk4_a(n, 0)];
            params.extend((0..IN_VALUES).map(|i| pk4_b(n, i)));
            params.extend((0..IN_VALUES).map(|i| pk4_c(n, i)));
            params
        },
    );
}

fn bench_point(bencher: Bencher, sql: &str, expected_plan: &[&str]) {
    let (db, conn) = seed_database();
    assert_plan(&db, &conn, sql, expected_plan);
    let mut stmt = conn.prepare(sql).unwrap();
    // Run every key once before the measurement, to check that each lookup finds
    // exactly one row.
    for key in 0..ROWS {
        bind_int(&mut stmt, 1, key);
        assert_eq!(drain(&db, &mut stmt), 1, "{sql} with key {key}");
    }
    let mut key = 0;
    bencher.bench_local(|| {
        key = (key + KEY_STEP) % ROWS;
        bind_int(&mut stmt, 1, key);
        drain(black_box(&db), black_box(&mut stmt))
    });
}

fn bench_range(bencher: Bencher, sql: &str, expected_plan: &[&str], rows: i64) {
    let (db, conn) = seed_database();
    assert_plan(&db, &conn, sql, expected_plan);
    let mut stmt = conn.prepare(sql).unwrap();
    // The range starts at most at `ROWS - rows`, so that every range is full.
    let starts = ROWS - rows + 1;
    // Before the measurement, run the last range and the first 100 ranges that the
    // measurement uses, to check that each range returns `rows` rows.
    assert_eq!(read_range(&db, &mut stmt, starts - 1, rows), rows, "{sql}");
    let mut start = 0;
    for _ in 0..100 {
        start = (start + KEY_STEP) % starts;
        assert_eq!(read_range(&db, &mut stmt, start, rows), rows, "{sql}");
    }
    let mut start = 0;
    bencher.bench_local(|| {
        start = (start + KEY_STEP) % starts;
        read_range(black_box(&db), black_box(&mut stmt), start, rows)
    });
}

/// Reads the range of `rows` keys from `start` and returns the number of rows.
fn read_range(db: &Database, stmt: &mut Statement, start: i64, rows: i64) -> i64 {
    bind_int(stmt, 1, start);
    bind_int(stmt, 2, start + rows);
    drain(db, stmt) as i64
}

/// Runs `sql` on `pk4`. `params(n)` gives the parameters of lookup `n`, and
/// each lookup returns `rows` rows.
fn bench_in(
    bencher: Bencher,
    sql: &str,
    expected_plan: &[&str],
    rows: i64,
    params: impl Fn(i64) -> Vec<Value>,
) {
    bench_in_with_setup(bencher, "", sql, expected_plan, rows, params);
}

/// Runs `sql` on `pk4` as [bench_in] does, after it runs `setup` on `pk4`.
fn bench_in_with_setup(
    bencher: Bencher,
    setup: &str,
    sql: &str,
    expected_plan: &[&str],
    rows: i64,
    params: impl Fn(i64) -> Vec<Value>,
) {
    let (db, conn) = seed_pk4_database();
    if !setup.is_empty() {
        execute(&db, &conn, setup);
    }
    assert_plan(&db, &conn, sql, expected_plan);
    let mut stmt = conn.prepare(sql).unwrap();
    // Make the parameters before the measurement, so that the measurement does
    // not include the work to make them.
    let lookups: Vec<Vec<Value>> = (0..PK4_LOOKUPS).map(params).collect();
    // Run each lookup once before the measurement, to check that it returns
    // `rows` rows.
    for (n, lookup) in lookups.iter().enumerate() {
        bind_all(&mut stmt, lookup);
        assert_eq!(drain(&db, &mut stmt) as i64, rows, "{sql} with lookup {n}");
    }
    let mut lookup = lookups.iter().cycle();
    bencher.bench_local(|| {
        bind_all(&mut stmt, lookup.next().unwrap());
        drain(black_box(&db), black_box(&mut stmt))
    });
}

/// Binds `values` to the parameters from ?1.
fn bind_all(stmt: &mut Statement, values: &[Value]) {
    for (i, value) in values.iter().enumerate() {
        stmt.bind_at((i + 1).try_into().unwrap(), value.clone())
            .unwrap();
    }
}

/// The value of the `n`-th lookup on a column with `count` values: `i` = 0
/// gives the value of an `=` term, and `i` from 0 gives the values of an `IN`
/// list. The lookups are spread over the column, as `KEY_STEP` does for `t`.
fn pk4_value(n: i64, i: i64, count: i64) -> i64 {
    (n * KEY_STEP + i * IN_STEP) % count
}

fn pk4_a(n: i64, i: i64) -> Value {
    Value::build_text(format!("a{}", pk4_value(n, i, PK4_A)))
}

fn pk4_b(n: i64, i: i64) -> Value {
    Value::build_text(format!("b{:02}", pk4_value(n, i, PK4_B)))
}

fn pk4_c(n: i64, i: i64) -> Value {
    Value::build_text(format!("c{:03}", pk4_value(n, i, PK4_C)))
}

/// Creates `t(id, k, v)` with `ROWS` rows and an index on `k`. `id` and `k` both take
/// each value from 0 to `ROWS - 1` once, but in a different order, so the index order
/// is not the table order.
fn seed_database() -> (Arc<Database>, Arc<Connection>) {
    #[allow(clippy::arc_with_non_send_sync)]
    let io = Arc::new(MemoryIO::new());
    let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    // 64 MiB. The database is about 8 MiB, so after the first read no page leaves
    // the cache.
    execute(&db, &conn, "PRAGMA cache_size = -65536");
    execute(
        &db,
        &conn,
        "CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER NOT NULL, v TEXT NOT NULL)",
    );
    execute(&db, &conn, "BEGIN");
    let mut insert = conn.prepare("INSERT INTO t VALUES (?1, ?2, ?3)").unwrap();
    for id in 0..ROWS {
        bind_int(&mut insert, 1, id);
        bind_int(&mut insert, 2, (id * K_FACTOR) % ROWS);
        insert
            .bind_at(
                3.try_into().unwrap(),
                Value::build_text(format!("value-{id:06}-{}", "x".repeat(48))),
            )
            .unwrap();
        drain(&db, &mut insert);
    }
    execute(&db, &conn, "COMMIT");
    execute(&db, &conn, "CREATE INDEX t_k ON t(k)");
    (db, conn)
}

/// Creates `pk4(a, b, c, d)` with PRIMARY KEY (a, b, c, d) and one row for each
/// combination of `PK4_A` values of `a`, `PK4_B` values of `b` and `PK4_C`
/// values of `c`. All columns are TEXT. `keys(c)` holds the `IN_VALUES` values
/// of `c` of lookup 0, for the subquery benchmark.
fn seed_pk4_database() -> (Arc<Database>, Arc<Connection>) {
    #[allow(clippy::arc_with_non_send_sync)]
    let io = Arc::new(MemoryIO::new());
    let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    // 64 MiB. The database is about 2 MiB, so after the first read no page leaves
    // the cache.
    execute(&db, &conn, "PRAGMA cache_size = -65536");
    execute(
        &db,
        &conn,
        "CREATE TABLE pk4(a TEXT NOT NULL, b TEXT NOT NULL, c TEXT NOT NULL, \
         d TEXT NOT NULL, PRIMARY KEY (a, b, c, d))",
    );
    execute(&db, &conn, "CREATE TABLE keys(c TEXT NOT NULL)");
    // One statement inserts all rows. This is faster than one INSERT for each
    // row, also in the CodSpeed simulator, which runs the setup too.
    execute(
        &db,
        &conn,
        &format!(
            "INSERT INTO pk4 SELECT printf('a%d', value / ({PK4_B} * {PK4_C})), \
             printf('b%02d', value / {PK4_C} % {PK4_B}), printf('c%03d', value % {PK4_C}), 'd' \
             FROM generate_series(0, {PK4_A} * {PK4_B} * {PK4_C} - 1)"
        ),
    );
    let mut insert = conn.prepare("INSERT INTO keys VALUES (?1)").unwrap();
    for i in 0..IN_VALUES {
        bind_all(&mut insert, &[pk4_c(0, i)]);
        drain(&db, &mut insert);
    }
    (db, conn)
}

/// Fails if the query plan of `sql` is not `expected`. A plan that seeks with only one
/// bound, or that scans, has a different plan text, so a change to the planner fails
/// the benchmark instead of changing its numbers.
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

fn execute(db: &Database, conn: &Arc<Connection>, sql: &str) {
    let mut stmt = conn.prepare(sql).unwrap();
    drain(db, &mut stmt);
}

fn bind_int(stmt: &mut Statement, index: usize, value: i64) {
    stmt.bind_at(index.try_into().unwrap(), Value::from_i64(value))
        .unwrap();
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
