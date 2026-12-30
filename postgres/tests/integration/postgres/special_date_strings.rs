//! Tests of `'now'` and the other special date strings in a prepared statement that runs
//! twice, and in a statement that core prepares again. A `.sqltest` file cannot run one
//! prepared statement twice.

use crate::common::TempDatabase;
use turso_pg::Connection;

/// The row of one run of `stmt`, with its cells joined by `|`.
fn run_once(stmt: &mut turso_pg::Statement) -> String {
    let rows = stmt.run_collect_rows().unwrap();
    assert_eq!(rows.len(), 1);
    rows[0]
        .iter()
        .map(|value| value.to_string())
        .collect::<Vec<_>>()
        .join("|")
}

const NOW_AND_NOW: &str = "SELECT 'now'::timestamptz = now(), 'now'::timestamptz < now()";

fn prepare(conn: &Connection) -> turso_pg::Statement {
    conn.prepare(NOW_AND_NOW).unwrap()
}

/// The prepare and the first run are one transaction. The second run is a new transaction:
/// the constant keeps the value of the prepare and now() changes, as for a second EXECUTE of
/// a prepared statement in PostgreSQL.
#[turso_macros::test]
fn a_second_run_keeps_the_constant_of_the_prepare(db: TempDatabase) {
    let conn = db.connect_postgres();
    let mut stmt = prepare(&conn);
    std::thread::sleep(std::time::Duration::from_millis(2));
    assert_eq!(run_once(&mut stmt), "1|0");
    std::thread::sleep(std::time::Duration::from_millis(2));
    stmt.reset().unwrap();
    assert_eq!(run_once(&mut stmt), "0|1");
}

/// In a transaction block, the constant and now() are the start of the block in each run.
#[turso_macros::test]
fn each_run_in_a_transaction_block_gets_the_start_of_the_block(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("BEGIN").unwrap();
    let mut stmt = prepare(&conn);
    assert_eq!(run_once(&mut stmt), "1|0");
    std::thread::sleep(std::time::Duration::from_millis(2));
    stmt.reset().unwrap();
    assert_eq!(run_once(&mut stmt), "1|0");
    conn.execute("COMMIT").unwrap();
}

/// A first run in a block that starts after the prepare is another transaction than the
/// prepare: the constant keeps the value of the prepare, and now() is the start of the block.
#[turso_macros::test]
fn a_first_run_in_a_later_transaction_block_keeps_the_constant(db: TempDatabase) {
    let conn = db.connect_postgres();
    let mut stmt = prepare(&conn);
    std::thread::sleep(std::time::Duration::from_millis(2));
    conn.execute("BEGIN").unwrap();
    assert_eq!(run_once(&mut stmt), "0|1");
    conn.execute("COMMIT").unwrap();
}

/// A first run in autocommit after the block of the prepare is another transaction too.
#[turso_macros::test]
fn a_first_run_after_the_transaction_block_keeps_the_constant(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("BEGIN").unwrap();
    let mut stmt = prepare(&conn);
    conn.execute("COMMIT").unwrap();
    std::thread::sleep(std::time::Duration::from_millis(2));
    assert_eq!(run_once(&mut stmt), "0|1");
}

/// A statement that reads no constant of the clock gets the time of its run, not of its
/// prepare.
#[turso_macros::test]
fn now_without_a_constant_is_the_time_of_the_run(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE t (a timestamptz)").unwrap();
    conn.execute("INSERT INTO t VALUES (now())").unwrap();
    let mut stmt = conn.prepare("SELECT now() > a FROM t").unwrap();
    std::thread::sleep(std::time::Duration::from_millis(2));
    assert_eq!(run_once(&mut stmt), "1");
}

/// A query of a table, which core prepares again after a change of the schema.
const NOW_FROM_TABLE: &str = "SELECT 'now'::timestamptz = now(), 'now'::timestamptz < now() FROM k";

/// A connection with the table `k` of one row.
fn connect_with_table(db: &TempDatabase) -> Connection {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE k (a int)").unwrap();
    conn.execute("INSERT INTO k VALUES (1)").unwrap();
    conn
}

/// After a change of the schema, core prepares the statement again. In the first run in
/// autocommit, no one saw the constant, and the run takes the new time. In a later run,
/// PostgreSQL keeps the old value unless the change touched the statement, so the run fails
/// with 0A000.
#[turso_macros::test]
fn a_statement_prepared_again_in_a_later_transaction_is_refused(db: TempDatabase) {
    let conn = connect_with_table(&db);
    let mut stmt = conn.prepare(NOW_FROM_TABLE).unwrap();
    conn.execute("CREATE TABLE t (a int)").unwrap();
    std::thread::sleep(std::time::Duration::from_millis(2));
    assert_eq!(run_once(&mut stmt), "1|0");
    stmt.reset().unwrap();
    conn.execute("CREATE TABLE u (a int)").unwrap();
    let error = stmt.run_collect_rows().unwrap_err();
    assert_eq!(error.sqlstate.to_string(), "0A000", "{error}");
}

/// In one transaction block, a statement that core prepares again keeps its constant.
#[turso_macros::test]
fn a_statement_prepared_again_in_its_transaction_block_runs(db: TempDatabase) {
    let conn = connect_with_table(&db);
    conn.execute("BEGIN").unwrap();
    let mut stmt = conn.prepare(NOW_FROM_TABLE).unwrap();
    assert_eq!(run_once(&mut stmt), "1|0");
    stmt.reset().unwrap();
    conn.execute("CREATE TABLE t (a int)").unwrap();
    assert_eq!(run_once(&mut stmt), "1|0");
    conn.execute("COMMIT").unwrap();
}
