//! DROP TABLE of a table with rows, with and without foreign keys.
//!
//! With `PRAGMA foreign_keys = ON`, DROP TABLE of a table that a foreign key
//! references must apply the keys to each row of the table, as SQLite's
//! `sqlite3FkDropTable` does. So the cost of the statement grows with the
//! number of rows, while DROP TABLE of other tables only frees pages. These
//! benchmarks show how much each row costs.
//!
//!   - drop_referenced_table         : a child table with an index on its key
//!     references the table, and has no rows.
//!   - drop_referenced_table_cascade : the child table has one row for each row
//!     of the table, and its key is ON DELETE CASCADE.
//!   - drop_referenced_table_null_child_keys : the child table has one row for
//!     each row of the table, and each child row has a NULL key.
//!   - drop_referenced_table_fk_off  : as drop_referenced_table, with foreign
//!     keys off.
//!   - drop_unreferenced_table       : no key references the table.
//!
//! The dropped table has an INTEGER PRIMARY KEY and an index on a text column.
//! Each measurement executes one prepared DROP TABLE on a new WAL database on
//! `MemoryIO`, including the commit. The setup is not measured.
//!
//! Run:  cargo bench -p turso_benches --bench drop_table_benchmark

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

#[cfg(not(feature = "codspeed"))]
fn main() {
    divan::Divan::default().sample_count(20).main();
}

#[cfg(feature = "codspeed")]
fn main() {
    divan::main();
}

#[turso_macros::divan_bench_single_call(args = [1_000, 10_000])]
fn drop_referenced_table(bencher: Bencher, rows: i64) {
    bench_drop(bencher, rows, ForeignKeys::On, Child::Empty);
}

#[turso_macros::divan_bench_single_call(args = [1_000, 10_000])]
fn drop_referenced_table_cascade(bencher: Bencher, rows: i64) {
    bench_drop(bencher, rows, ForeignKeys::On, Child::CascadeRows);
}

// Smaller sizes, because a check that scans the child table for each row of
// the dropped table takes time in proportion to the square of the size.
#[turso_macros::divan_bench_single_call(args = [100, 1_000])]
fn drop_referenced_table_null_child_keys(bencher: Bencher, rows: i64) {
    bench_drop(bencher, rows, ForeignKeys::On, Child::NullKeys);
}

#[turso_macros::divan_bench_single_call(args = [1_000, 10_000])]
fn drop_referenced_table_fk_off(bencher: Bencher, rows: i64) {
    bench_drop(bencher, rows, ForeignKeys::Off, Child::Empty);
}

#[turso_macros::divan_bench_single_call(args = [1_000, 10_000])]
fn drop_unreferenced_table(bencher: Bencher, rows: i64) {
    bench_drop(bencher, rows, ForeignKeys::On, Child::None);
}

#[derive(Clone, Copy)]
enum ForeignKeys {
    On,
    Off,
}

/// The table `c` whose key references the dropped table `p`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Child {
    None,
    /// `c` has no rows and its key is NO ACTION.
    Empty,
    /// `c` has one row for each row of `p`, and its key is ON DELETE CASCADE.
    CascadeRows,
    /// `c` has one row for each row of `p`, with a NULL key, so no row of `c`
    /// references a row of `p`. Its key is NO ACTION.
    NullKeys,
}

/// A database that is ready for the drop. The fields are dropped after the
/// measurement, because the benchmark returns the fixture.
struct Fixture {
    db: Arc<Database>,
    conn: Arc<Connection>,
    drop_table: Statement,
}

/// Each database gets its own file name, because a file name that is open
/// already gives the open Database again.
static NEXT_DB: AtomicUsize = AtomicUsize::new(0);

fn bench_drop(bencher: Bencher, rows: i64, foreign_keys: ForeignKeys, child: Child) {
    // Make sure that the drop does what the benchmark says before measuring.
    let mut fixture = seed(rows, foreign_keys, child);
    drain(&fixture.db, &mut fixture.drop_table);
    let db = &fixture.db;
    let conn = &fixture.conn;
    assert_eq!(
        query_i64(
            db,
            conn,
            "SELECT count(*) FROM sqlite_schema WHERE name = 'p'"
        ),
        0
    );
    let expected_child_rows = match child {
        Child::None => None,
        Child::Empty | Child::CascadeRows => Some(0),
        Child::NullKeys => Some(rows),
    };
    if let Some(expected) = expected_child_rows {
        assert_eq!(query_i64(db, conn, "SELECT count(*) FROM c"), expected);
    }

    bencher
        .with_inputs(|| seed(rows, foreign_keys, child))
        .bench_local_values(|mut fixture| {
            drain(black_box(&fixture.db), black_box(&mut fixture.drop_table));
            fixture
        });
}

fn seed(rows: i64, foreign_keys: ForeignKeys, child: Child) -> Fixture {
    #[allow(clippy::arc_with_non_send_sync)]
    let io = Arc::new(MemoryIO::new());
    let path = format!("drop-table-{}.db", NEXT_DB.fetch_add(1, Ordering::Relaxed));
    let db = Database::open_file(io, &path, Arc::new(SqliteDialect)).unwrap();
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
        "CREATE TABLE p(id INTEGER PRIMARY KEY, v TEXT NOT NULL)",
    );
    execute(&db, &conn, "CREATE INDEX p_v ON p(v)");
    match child {
        Child::None => {}
        Child::Empty | Child::NullKeys => execute(
            &db,
            &conn,
            "CREATE TABLE c(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id))",
        ),
        Child::CascadeRows => execute(
            &db,
            &conn,
            "CREATE TABLE c(id INTEGER PRIMARY KEY, \
             pid INTEGER REFERENCES p(id) ON DELETE CASCADE)",
        ),
    }
    if child != Child::None {
        // Without this index, each row of `p` scans all of `c`.
        execute(&db, &conn, "CREATE INDEX c_pid ON c(pid)");
    }

    execute(&db, &conn, "BEGIN");
    let mut insert_parent = conn.prepare("INSERT INTO p VALUES (?1, ?2)").unwrap();
    for id in 1..=rows {
        bind(&mut insert_parent, 1, Value::from_i64(id));
        bind(
            &mut insert_parent,
            2,
            Value::from_text(format!("value {id:010} of the dropped table")),
        );
        drain(&db, &mut insert_parent);
    }
    match child {
        Child::None | Child::Empty => {}
        Child::CascadeRows => execute(&db, &conn, "INSERT INTO c SELECT id, id FROM p"),
        Child::NullKeys => execute(&db, &conn, "INSERT INTO c SELECT id, NULL FROM p"),
    }
    execute(&db, &conn, "COMMIT");

    match foreign_keys {
        ForeignKeys::On => execute(&db, &conn, "PRAGMA foreign_keys = ON"),
        ForeignKeys::Off => execute(&db, &conn, "PRAGMA foreign_keys = OFF"),
    }
    let drop_table = conn.prepare("DROP TABLE p").unwrap();
    Fixture {
        db,
        conn,
        drop_table,
    }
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
    result.unwrap_or_else(|| panic!("expected one text row from {sql}"))
}

fn execute(db: &Database, conn: &Arc<Connection>, sql: &str) {
    let mut stmt = conn.prepare(sql).unwrap();
    drain(db, &mut stmt);
}

fn bind(stmt: &mut Statement, index: usize, value: Value) {
    stmt.bind_at(index.try_into().unwrap(), value).unwrap();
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
