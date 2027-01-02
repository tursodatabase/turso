//! The 22 TPC-H queries: the questions that a business asks about its orders,
//! such as which supplier brought the most revenue, or which orders arrived
//! late.
//!
//! One iteration does what an application does to get a report. It sends the
//! SQL text of the query to an open connection of the `turso` crate and reads
//! all rows. Thus the time includes the parser, the planner and the execution.
//! q15 also creates a view and drops it.
//!
//! The database is a file with the TPC-H data at scale factor 0.01: 60,175 line
//! items of 15,000 orders. The setup generates the same data each time. The
//! database has no statistics, as if the application never ran `ANALYZE`. At
//! this scale, no rows match the conditions of q18 and q19, so these two
//! measure only the search.
//!
//! Before it measures a query, the benchmark checks that SQLite returns the
//! same rows. Without this check, a bug that skips work would look like an
//! improvement. A change of the query plan does not fail the benchmark, so that
//! a better plan shows as a faster query.
//!
//! `perf/tpc-h` measures the same queries at scale factor 1, in Turso and in
//! SQLite.
//!
//! Run:  cargo bench -p turso_benches --bench tpc_h_benchmark

#[cfg(not(feature = "codspeed"))]
use criterion::{black_box, criterion_group, criterion_main, Criterion, SamplingMode};

#[cfg(feature = "codspeed")]
use codspeed_criterion_compat::{
    black_box, criterion_group, criterion_main, Criterion, SamplingMode,
};

use std::fmt::Display;
use std::path::Path;
use tokio::runtime;
use tpchgen::generators::{
    CustomerGenerator, LineItemGenerator, NationGenerator, OrderGenerator, PartGenerator,
    PartSuppGenerator, RegionGenerator, SupplierGenerator,
};
use turso::{params_from_iter, Builder, Connection, Value};

const SCALE_FACTOR: f64 = 0.01;

const SCHEMA: &str = include_str!("../perf/tpc-h/schema.sql");

macro_rules! queries {
    ($($number:literal),*) => {
        [$((
            concat!("q", $number),
            include_str!(concat!("../perf/tpc-h/queries/", $number, ".sql")),
        )),*]
    };
}

/// The name and the SQL text of each query
const QUERIES: [(&str, &str); 22] =
    queries!(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22);

#[turso_macros::codspeed_criterion_benchmark]
fn bench_tpc_h(criterion: &mut Criterion) {
    let runtime = runtime::Builder::new_current_thread().build().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tpc-h.db");
    let conn = runtime.block_on(create_database(&path));
    let sqlite_path = dir.path().join("sqlite.db");
    std::fs::copy(&path, &sqlite_path).unwrap();
    let sqlite = rusqlite::Connection::open(&sqlite_path).unwrap();

    let mut group = criterion.benchmark_group("TPC-H");
    group.sampling_mode(SamplingMode::Flat);
    group.sample_size(10);

    for (name, sql) in QUERIES {
        assert_same_rows(
            name,
            &runtime.block_on(run(&conn, sql)),
            &run_in_sqlite(&sqlite, sql),
        );
        group.bench_function(name, |b| {
            b.iter(|| runtime.block_on(run(&conn, black_box(sql))))
        });
    }

    group.finish();
}

/// Runs the statements of `sql` and returns their rows
async fn run(conn: &Connection, sql: &str) -> Vec<Vec<Value>> {
    let mut result = Vec::new();

    for statement in statements(sql) {
        let mut rows = conn
            .query(statement, ())
            .await
            .unwrap_or_else(|e| panic!("{e} in {statement}"));

        while let Some(row) = rows
            .next()
            .await
            .unwrap_or_else(|e| panic!("{e} in {statement}"))
        {
            let values = (0..row.column_count()).map(|column| row.get_value(column).unwrap());
            result.push(values.collect());
        }
    }

    result
}

fn run_in_sqlite(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<rusqlite::types::Value>> {
    let mut result = Vec::new();

    for statement in statements(sql) {
        let mut statement = conn.prepare(statement).unwrap();
        let columns = statement.column_count();
        let mut rows = statement.query(()).unwrap();

        while let Some(row) = rows.next().unwrap() {
            result.push(
                (0..columns)
                    .map(|column| row.get(column).unwrap())
                    .collect(),
            );
        }
    }

    result
}

/// q15 has three statements, and each of the other queries has one. A comment
/// follows the semicolon of q14, so only a semicolon at the end of a line ends
/// a statement.
fn statements(sql: &str) -> impl Iterator<Item = &str> {
    sql.split(";\n").filter(|s| !s.trim().is_empty())
}

fn assert_same_rows(name: &str, turso: &[Vec<Value>], sqlite: &[Vec<rusqlite::types::Value>]) {
    use rusqlite::types::Value as SqliteValue;

    let same_value = |pair: (&Value, &SqliteValue)| match pair {
        (Value::Null, SqliteValue::Null) => true,
        (Value::Integer(a), SqliteValue::Integer(b)) => a == b,
        (Value::Text(a), SqliteValue::Text(b)) => a == b,
        // The order in which a plan adds numbers can change the last digits of
        // a sum.
        (Value::Real(a), SqliteValue::Real(b)) => (a - b).abs() <= 1e-9 * b.abs(),
        _ => false,
    };
    let same_row = |(a, b): (&Vec<Value>, &Vec<SqliteValue>)| {
        a.len() == b.len() && a.iter().zip(b).all(same_value)
    };
    assert!(
        turso.len() == sqlite.len() && turso.iter().zip(sqlite).all(same_row),
        "{name} returned\n{turso:?}\nbut SQLite returned\n{sqlite:?}"
    );
}

async fn create_database(path: &Path) -> Connection {
    let db = Builder::new_local(path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let mut conn = db.connect().unwrap();
    // Make the page cache larger than the database. The default cache is about
    // as large as lineitem, so a small change in the size of a row could change
    // how many pages a query has to read again.
    conn.pragma_update("cache_size", -65536).await.unwrap();
    conn.execute_batch(SCHEMA).await.unwrap();

    let tx = conn.transaction().await.unwrap();
    // The generators can split a table into parts. This is part 1 of 1.
    let (sf, part, parts) = (SCALE_FACTOR, 1, 1);
    insert(&tx, "region", RegionGenerator::new(sf, part, parts).iter()).await;
    insert(&tx, "nation", NationGenerator::new(sf, part, parts).iter()).await;
    insert(&tx, "part", PartGenerator::new(sf, part, parts).iter()).await;
    insert(
        &tx,
        "supplier",
        SupplierGenerator::new(sf, part, parts).iter(),
    )
    .await;
    insert(
        &tx,
        "partsupp",
        PartSuppGenerator::new(sf, part, parts).iter(),
    )
    .await;
    insert(
        &tx,
        "customer",
        CustomerGenerator::new(sf, part, parts).iter(),
    )
    .await;
    insert(&tx, "orders", OrderGenerator::new(sf, part, parts).iter()).await;
    insert(
        &tx,
        "lineitem",
        LineItemGenerator::new(sf, part, parts).iter(),
    )
    .await;
    tx.commit().await.unwrap();

    // Move all pages from the WAL to the database file, so that the copy for
    // SQLite has all the data.
    let checkpoint = run(&conn, "PRAGMA wal_checkpoint(TRUNCATE)").await;
    assert_eq!(checkpoint[0][0], Value::Integer(0), "the checkpoint failed");
    conn
}

/// Inserts `rows` into `table`. A row displays as its column values with a `|`
/// after each one. The values are inserted as text, and the types of the
/// columns convert them to numbers.
async fn insert(conn: &Connection, table: &str, rows: impl Iterator<Item = impl Display>) {
    let columns = conn
        .prepare(format!("SELECT * FROM {table}"))
        .await
        .unwrap()
        .column_count();
    let placeholders = vec!["?"; columns].join(", ");
    let mut insert = conn
        .prepare(format!("INSERT INTO {table} VALUES ({placeholders})"))
        .await
        .unwrap();

    for row in rows {
        let row = row.to_string();
        let values = row.trim_end_matches('|').split('|');
        insert.execute(params_from_iter(values)).await.unwrap();
    }
}

criterion_group!(benches, bench_tpc_h);
criterion_main!(benches);
