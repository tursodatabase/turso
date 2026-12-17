//! End-to-end SQL benchmarks for savepoint, statement-abort, and transaction
//! rollbacks against a populated WAL and page cache.
//!
//!   - savepoint_update_rollback : SAVEPOINT s; UPDATE one row; ROLLBACK TO s; RELEASE s
//!   - savepoint_grow_rollback   : SAVEPOINT s; INSERT a new page; ROLLBACK TO s; RELEASE s
//!   - statement_abort_rollback  : multi-row INSERT hitting a PRIMARY KEY conflict inside BEGIN
//!   - tx_rollback_no_spill      : BEGIN; UPDATE one row; ROLLBACK against a populated WAL
//!
//! Each benchmark seeds a WAL database on `MemoryIO` with `rows` 2 KiB rows
//! (~`rows / 2` pages in both the WAL frame cache and the page cache), disables
//! auto-checkpointing, and keeps the full database in cache so the benchmarks
//! measure CPU work instead of disk I/O.
//!
//! Run:  cargo bench -p turso_benches --bench savepoint_rollback_benchmark

use divan::{black_box, AllocProfiler};
use mimalloc::MiMalloc;
use std::sync::Arc;
use turso_benches::Bencher;
use turso_core::{
    ConnectOpts, Connection, Database, LimboError, MemoryIO, SessionRole, Statement, StepResult,
    Value,
};
use turso_sqlite::SqliteDialect;

#[global_allocator]
static ALLOC: AllocProfiler<MiMalloc> = AllocProfiler::new(MiMalloc);

/// Payload size chosen so each 2 rows fill roughly one 4 KiB page.
const ROW_BLOB_BYTES: usize = 2_000;

/// Larger payload inserted inside `savepoint_grow_rollback` and
/// `statement_abort_rollback` so each attempt allocates at least one page past
/// the savepoint's `db_size`.
const GROW_BLOB_BYTES: usize = 4_000;

#[cfg(not(feature = "codspeed"))]
fn main() {
    divan::Divan::default().sample_count(50).main();
}

#[cfg(feature = "codspeed")]
fn main() {
    divan::main();
}

#[turso_macros::divan_bench(args = [2_000, 20_000])]
fn savepoint_update_rollback(bencher: Bencher, rows: i64) {
    let (db, conn) = seed_wal_database(rows);
    dirty_half_table(&db, &conn, rows);

    let mut savepoint = conn.prepare("SAVEPOINT s").unwrap();
    let mut update = conn.prepare("UPDATE t SET pad = ?1 WHERE id = 1").unwrap();
    let mut rollback = conn.prepare("ROLLBACK TO s").unwrap();
    let mut release = conn.prepare("RELEASE s").unwrap();
    let scratch_blob = vec![0x55u8; ROW_BLOB_BYTES];

    // Verify one cycle before measuring so a planner or rollback regression
    // fails the benchmark instead of measuring the wrong path.
    let before_byte = query_i64(
        &db,
        &conn,
        "SELECT hex(substr(pad, 1, 1)) = '22' FROM t WHERE id = 1",
    );
    assert_eq!(before_byte, 1);
    run_savepoint_update(
        &db,
        &mut savepoint,
        &mut update,
        &mut rollback,
        &mut release,
        &scratch_blob,
    );
    let after_byte = query_i64(
        &db,
        &conn,
        "SELECT hex(substr(pad, 1, 1)) = '22' FROM t WHERE id = 1",
    );
    assert_eq!(after_byte, 1);

    bencher.bench_local(|| {
        run_savepoint_update(
            black_box(&db),
            black_box(&mut savepoint),
            black_box(&mut update),
            black_box(&mut rollback),
            black_box(&mut release),
            black_box(&scratch_blob),
        );
    });
}

#[turso_macros::divan_bench(args = [2_000, 20_000])]
fn savepoint_grow_rollback(bencher: Bencher, rows: i64) {
    let (db, conn) = seed_wal_database(rows);
    dirty_half_table(&db, &conn, rows);

    let mut savepoint = conn.prepare("SAVEPOINT s").unwrap();
    let mut insert = conn.prepare("INSERT INTO t VALUES (?1, ?2)").unwrap();
    let mut rollback = conn.prepare("ROLLBACK TO s").unwrap();
    let mut release = conn.prepare("RELEASE s").unwrap();
    let new_id = rows + 1;
    let grow_blob = vec![0x33u8; GROW_BLOB_BYTES];

    // Verify that the insert grows the database and ROLLBACK TO shrinks it back.
    let pages_before = query_i64(&db, &conn, "PRAGMA page_count");
    drain(&db, &mut savepoint);
    bind_int(&mut insert, 1, new_id);
    bind_blob(&mut insert, 2, &grow_blob);
    drain(&db, &mut insert);
    let pages_during = query_i64(&db, &conn, "PRAGMA page_count");
    assert!(
        pages_during > pages_before,
        "expected insert to allocate a page: before={pages_before}, during={pages_during}"
    );
    drain(&db, &mut rollback);
    drain(&db, &mut release);
    assert_eq!(query_i64(&db, &conn, "PRAGMA page_count"), pages_before);
    assert_eq!(query_i64(&db, &conn, "SELECT count(*) FROM t"), rows);

    bencher.bench_local(|| {
        run_savepoint_grow(
            black_box(&db),
            black_box(&mut savepoint),
            black_box(&mut insert),
            black_box(&mut rollback),
            black_box(&mut release),
            new_id,
            black_box(&grow_blob),
        );
    });
}

#[turso_macros::divan_bench(args = [2_000, 20_000])]
fn statement_abort_rollback(bencher: Bencher, rows: i64) {
    let (db, conn) = seed_wal_database(rows);
    dirty_half_table(&db, &conn, rows);

    // The first row inserts a new key and allocates a page; the second row hits
    // a PRIMARY KEY conflict on id = 1, triggering a statement-savepoint
    // rollback of the partial insert while keeping the outer transaction open.
    let mut failing_insert = conn
        .prepare("INSERT INTO t VALUES (?1, ?2), (1, ?2)")
        .unwrap();
    let new_id = rows + 1;
    let grow_blob = vec![0x44u8; GROW_BLOB_BYTES];

    let pages_before = query_i64(&db, &conn, "PRAGMA page_count");
    run_expect_constraint(&db, &mut failing_insert, new_id, &grow_blob);
    assert_eq!(query_i64(&db, &conn, "PRAGMA page_count"), pages_before);
    assert_eq!(query_i64(&db, &conn, "SELECT count(*) FROM t"), rows);

    bencher.bench_local(|| {
        run_expect_constraint(
            black_box(&db),
            black_box(&mut failing_insert),
            new_id,
            black_box(&grow_blob),
        );
    });
}

#[turso_macros::divan_bench(args = [2_000, 20_000])]
fn tx_rollback_no_spill(bencher: Bencher, rows: i64) {
    let (db, conn) = seed_wal_database(rows);

    let mut begin = conn.prepare("BEGIN").unwrap();
    let mut update = conn.prepare("UPDATE t SET pad = ?1 WHERE id = 1").unwrap();
    let mut rollback = conn.prepare("ROLLBACK").unwrap();
    let scratch_blob = vec![0x66u8; ROW_BLOB_BYTES];

    run_tx_rollback(&db, &mut begin, &mut update, &mut rollback, &scratch_blob);
    let intact = query_i64(
        &db,
        &conn,
        "SELECT hex(substr(pad, 1, 1)) = '11' FROM t WHERE id = 1",
    );
    assert_eq!(intact, 1);

    bencher.bench_local(|| {
        run_tx_rollback(
            black_box(&db),
            black_box(&mut begin),
            black_box(&mut update),
            black_box(&mut rollback),
            black_box(&scratch_blob),
        );
    });
}

fn run_savepoint_update(
    db: &Database,
    savepoint: &mut Statement,
    update: &mut Statement,
    rollback: &mut Statement,
    release: &mut Statement,
    blob: &[u8],
) {
    drain(db, savepoint);
    bind_blob(update, 1, blob);
    drain(db, update);
    drain(db, rollback);
    drain(db, release);
}

fn run_savepoint_grow(
    db: &Database,
    savepoint: &mut Statement,
    insert: &mut Statement,
    rollback: &mut Statement,
    release: &mut Statement,
    new_id: i64,
    blob: &[u8],
) {
    drain(db, savepoint);
    bind_int(insert, 1, new_id);
    bind_blob(insert, 2, blob);
    drain(db, insert);
    drain(db, rollback);
    drain(db, release);
}

fn run_expect_constraint(db: &Database, stmt: &mut Statement, new_id: i64, blob: &[u8]) {
    bind_int(stmt, 1, new_id);
    bind_blob(stmt, 2, blob);
    loop {
        match stmt.step() {
            Ok(StepResult::Row) => {}
            Ok(StepResult::IO | StepResult::Yield | StepResult::Sleep { .. }) => {
                db.io.step().unwrap();
            }
            Ok(StepResult::Done) => panic!("expected PRIMARY KEY constraint violation"),
            Ok(StepResult::Interrupt | StepResult::Busy) => unreachable!(),
            Err(LimboError::Constraint(_)) => break,
            Err(err) => panic!("unexpected error during statement abort: {err:?}"),
        }
    }
    stmt.reset().unwrap();
}

fn run_tx_rollback(
    db: &Database,
    begin: &mut Statement,
    update: &mut Statement,
    rollback: &mut Statement,
    blob: &[u8],
) {
    drain(db, begin);
    bind_blob(update, 1, blob);
    drain(db, update);
    drain(db, rollback);
}

/// Creates a WAL database on `MemoryIO` containing `rows` committed rows of
/// `ROW_BLOB_BYTES` each, with auto-checkpointing disabled so every page stays
/// in the WAL frame cache and the page cache.
fn seed_wal_database(rows: i64) -> (Arc<Database>, Arc<Connection>) {
    #[allow(clippy::arc_with_non_send_sync)]
    let io = Arc::new(MemoryIO::new());
    let db = Database::open_file(io, "savepoint_rollback.db", Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    let mode = query_string(&db, &conn, "PRAGMA journal_mode = WAL");
    assert_eq!(mode.to_ascii_lowercase(), "wal");
    execute(&db, &conn, "PRAGMA synchronous = OFF");
    execute(&db, &conn, "PRAGMA wal_autocheckpoint = 0");
    // 64 MiB cache holds the entire database without spilling.
    execute(&db, &conn, "PRAGMA cache_size = -65536");
    execute(
        &db,
        &conn,
        "CREATE TABLE t(id INTEGER PRIMARY KEY, pad BLOB NOT NULL)",
    );

    let initial_blob = vec![0x11u8; ROW_BLOB_BYTES];
    execute(&db, &conn, "BEGIN");
    let mut insert = conn.prepare("INSERT INTO t VALUES (?1, ?2)").unwrap();
    for id in 1..=rows {
        bind_int(&mut insert, 1, id);
        bind_blob(&mut insert, 2, &initial_blob);
        drain(&db, &mut insert);
    }
    execute(&db, &conn, "COMMIT");

    let page_count = query_i64(&db, &conn, "PRAGMA page_count");
    assert!(
        page_count >= rows / 3,
        "expected multi-page table: rows={rows}, page_count={page_count}"
    );
    (db, conn)
}

/// Opens a write transaction and dirties the first half of `t` so the active
/// transaction holds many dirty pages before savepoint rollbacks run.
fn dirty_half_table(db: &Database, conn: &Arc<Connection>, rows: i64) {
    let dirty_blob = vec![0x22u8; ROW_BLOB_BYTES];
    execute(db, conn, "BEGIN");
    let mut update = conn
        .prepare("UPDATE t SET pad = ?1 WHERE id <= ?2")
        .unwrap();
    bind_blob(&mut update, 1, &dirty_blob);
    bind_int(&mut update, 2, rows / 2);
    drain(db, &mut update);
}

fn query_i64(db: &Database, conn: &Arc<Connection>, sql: &str) -> i64 {
    let mut stmt = conn.prepare(sql).unwrap();
    let mut result = None;
    loop {
        match stmt.step().unwrap() {
            StepResult::Row => {
                result = Some(stmt.row().unwrap().get::<i64>(0).unwrap());
            }
            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => db.io.step().unwrap(),
            StepResult::Done => break,
            StepResult::Interrupt | StepResult::Busy => unreachable!(),
        }
    }
    stmt.reset().unwrap();
    result.unwrap_or_else(|| panic!("expected one integer row from {sql}"))
}

fn query_string(db: &Database, conn: &Arc<Connection>, sql: &str) -> String {
    let mut stmt = conn.prepare(sql).unwrap();
    let mut result = None;
    loop {
        match stmt.step().unwrap() {
            StepResult::Row => {
                result = Some(stmt.row().unwrap().get::<String>(0).unwrap());
            }
            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => db.io.step().unwrap(),
            StepResult::Done => break,
            StepResult::Interrupt | StepResult::Busy => unreachable!(),
        }
    }
    stmt.reset().unwrap();
    result.unwrap_or_else(|| panic!("expected one text row from {sql}"))
}

fn execute(db: &Database, conn: &Arc<Connection>, sql: &str) {
    let mut stmt = conn.prepare(sql).unwrap();
    drain(db, &mut stmt);
}

fn bind_int(stmt: &mut Statement, index: usize, value: i64) {
    stmt.bind_at(index.try_into().unwrap(), Value::from_i64(value))
        .unwrap();
}

fn bind_blob(stmt: &mut Statement, index: usize, value: &[u8]) {
    stmt.bind_at(index.try_into().unwrap(), Value::from_slice(value).unwrap())
        .unwrap();
}

/// Steps `stmt` to completion and resets it for reuse.
fn drain(db: &Database, stmt: &mut Statement) {
    loop {
        match stmt.step().unwrap() {
            StepResult::Row => {
                black_box(stmt.row());
            }
            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => db.io.step().unwrap(),
            StepResult::Done => break,
            StepResult::Interrupt | StepResult::Busy => unreachable!(),
        }
    }
    stmt.reset().unwrap();
}
