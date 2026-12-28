//! INSERT, UPDATE, DELETE and CREATE INDEX statements that write many rows, and
//! prepared statements that write one row and run many times in a transaction.
//!
//! `write_perf_benchmark` measures INSERT with more or fewer indexes, the UPDATE
//! of one row by its primary key, and the DELETE of a range. These benchmarks
//! measure the other paths of a statement that writes many rows: INSERT ...
//! SELECT, a UNIQUE index, a foreign key, an UPSERT, an UPDATE that changes an
//! index or reads another table, a DELETE that reads an index, and nested
//! triggers.
//!
//! Each measurement executes one prepared statement on a new WAL database on
//! `MemoryIO`. The setup is not measured. A statement that writes many rows
//! executes one time, and the measurement includes its commit.
//!
//! Run:  cargo bench -p turso_benches --bench dml_benchmark

use divan::{black_box, Bencher};
use mimalloc::MiMalloc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use turso_core::{ConnectOpts, Database, MemoryIO, SessionRole, Statement, Value};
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

/// `t` has 2,000 rows. The values of `b` are different and not in the order of
/// the rowids.
const TABLE: &[&str] = &[
    "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, c TEXT, d REAL)",
    "INSERT INTO t SELECT value, value % 100, (value * 7919) % 10007, \
     'name ' || ((value * 31) % 2000) || ' of the row', value * 0.5 \
     FROM generate_series(1, 2000)",
];

/// The SELECT gives a value for each column of the table.
#[turso_macros::divan_bench_single_call]
fn insert_complete_rows(bencher: Bencher) {
    bench_statement(
        bencher,
        &["CREATE TABLE z(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, c TEXT, d REAL)"],
        "INSERT INTO z SELECT * FROM t",
    );
}

#[turso_macros::divan_bench_single_call]
fn insert_into_unique_index(bencher: Bencher) {
    bench_statement(
        bencher,
        &["CREATE TABLE z(id INTEGER PRIMARY KEY, b INTEGER UNIQUE, c TEXT)"],
        "INSERT INTO z(b, c) SELECT b, c FROM t",
    );
}

#[turso_macros::divan_bench_single_call]
fn insert_child_rows(bencher: Bencher) {
    bench_statement(
        bencher,
        &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE z(id INTEGER PRIMARY KEY, t_id INTEGER REFERENCES t(id))",
        ],
        "INSERT INTO z(t_id) SELECT id FROM t",
    );
}

/// Each new row conflicts with a row on the primary key.
#[turso_macros::divan_bench_single_call]
fn upsert_existing_rows(bencher: Bencher) {
    bench_statement(
        bencher,
        &[
            "CREATE INDEX t_a ON t(a)",
            "CREATE TABLE s(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, c TEXT, d REAL)",
            "INSERT INTO s SELECT * FROM t",
        ],
        "INSERT INTO t SELECT * FROM s WHERE true \
         ON CONFLICT(id) DO UPDATE SET b = excluded.b + 1",
    );
}

/// The UPDATE changes the index on `a`, and not the index on `c`.
#[turso_macros::divan_bench_single_call]
fn update_indexed_column_of_all_rows(bencher: Bencher) {
    bench_statement(bencher, INDEXES, "UPDATE t SET a = a + 1");
}

/// The UPDATE finds its rows in the index that it changes.
#[turso_macros::divan_bench_single_call]
fn update_searched_index(bencher: Bencher) {
    bench_statement(bencher, INDEXES, "UPDATE t SET a = a + 1000 WHERE a > 25");
}

#[turso_macros::divan_bench_single_call]
fn update_from_table(bencher: Bencher) {
    bench_statement(
        bencher,
        &[
            "CREATE TABLE s(k INTEGER PRIMARY KEY, v INTEGER)",
            "INSERT INTO s SELECT id, b FROM t",
        ],
        "UPDATE t SET b = s.v + 1 FROM s WHERE s.k = t.id",
    );
}

#[turso_macros::divan_bench_single_call]
fn delete_rows_of_two_indexes(bencher: Bencher) {
    bench_statement(bencher, INDEXES, "DELETE FROM t WHERE id > 0");
}

/// The DELETE finds its rows in the index on `a`.
#[turso_macros::divan_bench_single_call]
fn delete_searched_index(bencher: Bencher) {
    bench_statement(bencher, INDEXES, "DELETE FROM t WHERE a > 25");
}

#[turso_macros::divan_bench_single_call]
fn create_text_index(bencher: Bencher) {
    bench_statement(bencher, &[], "CREATE INDEX t_c ON t(c)");
}

/// The trigger `outer_ai` calls the trigger `inner_ai` from 200 places.
#[turso_macros::divan_bench_single_call]
fn nested_triggers(bencher: Bencher) {
    let inserts: String = (0..200)
        .map(|i| format!("INSERT INTO inner_t VALUES ({i}); "))
        .collect();
    let outer_trigger =
        format!("CREATE TRIGGER outer_ai AFTER INSERT ON outer_t BEGIN {inserts}END");
    bench_statement(
        bencher,
        &[
            "CREATE TABLE outer_t(x)",
            "CREATE TABLE inner_t(x)",
            "CREATE TABLE log(x)",
            "CREATE TRIGGER inner_ai AFTER INSERT ON inner_t \
             BEGIN INSERT INTO log VALUES (new.x); END",
            &outer_trigger,
        ],
        "INSERT INTO outer_t VALUES (1)",
    );
}

#[turso_macros::divan_bench_single_call]
fn insert_row(bencher: Bencher) {
    bench_row_statement(
        bencher,
        "INSERT INTO t(a, b, c, d) VALUES (?1, 5, 'some text', 1.5)",
    );
}

#[turso_macros::divan_bench_single_call]
fn insert_row_returning(bencher: Bencher) {
    bench_row_statement(
        bencher,
        "INSERT INTO t(a, b, c, d) VALUES (?1, 5, 'some text', 1.5) RETURNING id",
    );
}

#[turso_macros::divan_bench_single_call]
fn update_row(bencher: Bencher) {
    bench_row_statement(bencher, "UPDATE t SET b = b + 1 WHERE id = ?1");
}

#[turso_macros::divan_bench_single_call]
fn update_row_returning(bencher: Bencher) {
    bench_row_statement(bencher, "UPDATE t SET b = b + 1 WHERE id = ?1 RETURNING b");
}

/// The row conflicts with a row on the primary key.
#[turso_macros::divan_bench_single_call]
fn upsert_row(bencher: Bencher) {
    bench_row_statement(
        bencher,
        "INSERT INTO t(id, b) VALUES (?1, 1) ON CONFLICT(id) DO UPDATE SET b = b + excluded.b",
    );
}

#[turso_macros::divan_bench_single_call]
fn delete_row(bencher: Bencher) {
    bench_row_statement(bencher, "DELETE FROM t WHERE id = ?1");
}

const INDEXES: &[&str] = &["CREATE INDEX t_a ON t(a)", "CREATE INDEX t_c ON t(c)"];

/// Measures `sql` on a database with [TABLE] and the result of `setup`.
fn bench_statement(bencher: Bencher, setup: &[&str], sql: &str) {
    bencher
        .with_inputs(|| prepare_statement(setup, sql))
        .bench_local_values(|mut statement| {
            black_box(&mut statement).run_ignore_rows().unwrap();
            // The statement and its database are dropped after the measurement.
            statement
        });
}

/// Measures 200 executions of `sql` in one transaction on a database with
/// [TABLE]. `?1` is the rowid of another row each time.
fn bench_row_statement(bencher: Bencher, sql: &str) {
    bencher
        .with_inputs(|| prepare_statement(&["BEGIN"], sql))
        .bench_local_values(|mut statement| {
            for i in 1..=200 {
                statement
                    .bind_at(1.try_into().unwrap(), Value::from_i64(i * 7))
                    .unwrap();
                black_box(&mut statement).run_ignore_rows().unwrap();
                statement.reset().unwrap();
            }
            // The statement and its database are dropped after the measurement.
            statement
        });
}

fn prepare_statement(setup: &[&str], sql: &str) -> Statement {
    /// Each database gets its own file name, because a file name that is
    /// open already gives the open Database again.
    static NEXT_DB: AtomicUsize = AtomicUsize::new(0);
    #[allow(clippy::arc_with_non_send_sync)]
    let io = Arc::new(MemoryIO::new());
    let path = format!("dml-{}.db", NEXT_DB.fetch_add(1, Ordering::Relaxed));
    let db = Database::open_file(io, &path, Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    for sql in ["PRAGMA journal_mode = WAL", "PRAGMA synchronous = OFF"]
        .iter()
        .chain(TABLE)
        .chain(setup)
    {
        conn.execute(sql).unwrap();
    }
    conn.prepare(sql).unwrap()
}
