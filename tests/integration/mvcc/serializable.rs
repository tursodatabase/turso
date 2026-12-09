//! The COMMIT check of read ranges: SERIALIZABLE `BEGIN CONCURRENT` transactions, and
//! foreign key checks at each isolation level.
//!
//! A transaction that writes checks at COMMIT each key range that it read. When another
//! transaction changed a range after the snapshot and before the end_ts of the checking
//! transaction, COMMIT fails with `ReadWriteConflict` and rolls the transaction back.

use super::test_db::MvccTestDbNoConn;
use std::sync::Arc;
use turso_core::{Connection, LimboError};

/// The integer values of the single column of each row of `sql`.
fn ints(conn: &Arc<Connection>, sql: &str) -> Vec<i64> {
    let mut stmt = conn.prepare(sql).unwrap();
    let mut values = Vec::new();
    stmt.run_with_row_callback(|row| {
        values.push(row.get_values().next().unwrap().as_int().unwrap());
        Ok(())
    })
    .unwrap();
    values
}

/// Asserts that `sql` fails with `ReadWriteConflict`.
fn assert_read_write_conflict(conn: &Arc<Connection>, sql: &str) {
    match conn.execute(sql) {
        Err(LimboError::ReadWriteConflict) => {}
        other => panic!("{sql}: expected ReadWriteConflict, got {other:?}"),
    }
}

// Foreign keys. A foreign key check reads the parent or the child at statement time, so
// COMMIT checks those reads at each isolation level. These tests run at REPEATABLE READ.

/// The schema of the foreign key tests: parent `p` with row 1, child `c` with an index on
/// its foreign key column. `on_delete` is the action of the foreign key.
fn fk_setup(on_delete: &str) -> MvccTestDbNoConn {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("CREATE TABLE p(id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    conn.execute(format!(
        "CREATE TABLE c(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id) {on_delete})"
    ))
    .unwrap();
    conn.execute("CREATE INDEX c_pid ON c(pid)").unwrap();
    conn.execute("INSERT INTO p VALUES (1, 'a')").unwrap();
    db
}

/// A connection with foreign keys on or off.
fn fk_connect(db: &MvccTestDbNoConn, foreign_keys: bool) -> Arc<Connection> {
    let conn = db.connect();
    let value = if foreign_keys { "ON" } else { "OFF" };
    conn.execute(format!("PRAGMA foreign_keys = {value}"))
        .unwrap();
    conn
}

/// What this test checks: A parent delete fails at COMMIT when a child of the parent
/// committed after the snapshot of the delete.
/// Why this matters: Without the check, both commit and the child row is an orphan.
#[test]
fn fk_child_insert_then_parent_delete() {
    let db = fk_setup("");
    let child = fk_connect(&db, true);
    let parent = fk_connect(&db, true);

    child.execute("BEGIN CONCURRENT").unwrap();
    child.execute("INSERT INTO c VALUES (1, 1)").unwrap();
    parent.execute("BEGIN CONCURRENT").unwrap();
    parent.execute("DELETE FROM p WHERE id = 1").unwrap();
    child.execute("COMMIT").unwrap();
    assert_read_write_conflict(&parent, "COMMIT");

    let observer = db.connect();
    assert_eq!(ints(&observer, "SELECT count(*) FROM c"), vec![1]);
    assert_eq!(ints(&observer, "SELECT count(*) FROM p"), vec![1]);
}

/// What this test checks: A child insert fails at COMMIT when its parent was deleted after
/// the snapshot of the insert.
/// Why this matters: Without the check, both commit and the child row is an orphan.
#[test]
fn fk_parent_delete_then_child_insert() {
    let db = fk_setup("");
    let child = fk_connect(&db, true);
    let parent = fk_connect(&db, true);

    child.execute("BEGIN CONCURRENT").unwrap();
    child.execute("INSERT INTO c VALUES (1, 1)").unwrap();
    parent.execute("BEGIN CONCURRENT").unwrap();
    parent.execute("DELETE FROM p WHERE id = 1").unwrap();
    parent.execute("COMMIT").unwrap();
    assert_read_write_conflict(&child, "COMMIT");

    let observer = db.connect();
    assert_eq!(ints(&observer, "SELECT count(*) FROM c"), vec![0]);
    assert_eq!(ints(&observer, "SELECT count(*) FROM p"), vec![0]);
}

/// What this test checks: Two transactions that insert children of the same parent both
/// commit.
/// Why this matters: A foreign key check only reads the parent, so two child writers do not
/// conflict, as with PostgreSQL's FOR KEY SHARE lock.
#[test]
fn fk_two_child_inserts_both_commit() {
    let db = fk_setup("");
    let first = fk_connect(&db, true);
    let second = fk_connect(&db, true);

    first.execute("BEGIN CONCURRENT").unwrap();
    first.execute("INSERT INTO c VALUES (1, 1)").unwrap();
    second.execute("BEGIN CONCURRENT").unwrap();
    second.execute("INSERT INTO c VALUES (2, 1)").unwrap();
    first.execute("COMMIT").unwrap();
    second.execute("COMMIT").unwrap();

    let observer = db.connect();
    assert_eq!(ints(&observer, "SELECT count(*) FROM c"), vec![2]);
}

/// What this test checks: An update of a non-key column of the parent does not fail a
/// child insert at COMMIT.
/// Why this matters: The check asks whether the parent key still exists, not whether the
/// parent row changed, so such an update causes no false abort.
#[test]
fn fk_parent_nonkey_update_does_not_abort_child_insert() {
    let db = fk_setup("");
    let child = fk_connect(&db, true);
    let parent = fk_connect(&db, true);

    child.execute("BEGIN CONCURRENT").unwrap();
    child.execute("INSERT INTO c VALUES (1, 1)").unwrap();
    parent.execute("BEGIN CONCURRENT").unwrap();
    parent
        .execute("UPDATE p SET name = 'b' WHERE id = 1")
        .unwrap();
    parent.execute("COMMIT").unwrap();
    child.execute("COMMIT").unwrap();

    let observer = db.connect();
    assert_eq!(ints(&observer, "SELECT count(*) FROM c"), vec![1]);
}

/// What this test checks: A parent delete with ON DELETE CASCADE fails at COMMIT when a
/// child of the parent committed after the snapshot of the delete.
/// Why this matters: The cascade did not see the new child, so it did not delete it, and
/// the child would be an orphan.
#[test]
fn fk_cascade_delete_vs_child_insert() {
    let db = fk_setup("ON DELETE CASCADE");
    let child = fk_connect(&db, true);
    let parent = fk_connect(&db, true);

    child.execute("BEGIN CONCURRENT").unwrap();
    child.execute("INSERT INTO c VALUES (1, 1)").unwrap();
    parent.execute("BEGIN CONCURRENT").unwrap();
    parent.execute("DELETE FROM p WHERE id = 1").unwrap();
    child.execute("COMMIT").unwrap();
    assert_read_write_conflict(&parent, "COMMIT");

    let observer = db.connect();
    assert_eq!(ints(&observer, "SELECT count(*) FROM c"), vec![1]);
    assert_eq!(ints(&observer, "SELECT count(*) FROM p"), vec![1]);
}

/// What this test checks: With foreign keys off, a child insert and a parent delete both
/// commit.
/// Why this matters: Only the checks of foreign keys record reads. With them off, Turso
/// behaves as SQLite does and keeps the orphan.
#[test]
fn fk_off_records_nothing() {
    let db = fk_setup("");
    let child = fk_connect(&db, false);
    let parent = fk_connect(&db, false);

    child.execute("BEGIN CONCURRENT").unwrap();
    child.execute("INSERT INTO c VALUES (1, 1)").unwrap();
    parent.execute("BEGIN CONCURRENT").unwrap();
    parent.execute("DELETE FROM p WHERE id = 1").unwrap();
    parent.execute("COMMIT").unwrap();
    child.execute("COMMIT").unwrap();

    let observer = db.connect();
    assert_eq!(ints(&observer, "SELECT count(*) FROM c"), vec![1]);
    assert_eq!(ints(&observer, "SELECT count(*) FROM p"), vec![0]);
}
