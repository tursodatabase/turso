//! The COMMIT check of read ranges: SERIALIZABLE `BEGIN CONCURRENT` transactions, and
//! foreign key checks at each isolation level.
//!
//! A transaction that writes checks at COMMIT each key range that it read. When another
//! transaction changed a range after the snapshot and before the end_ts of the checking
//! transaction, COMMIT fails with `ReadWriteConflict` and rolls the transaction back.

use super::checkpoint::FixedYieldInjector;
use super::test_db::MvccTestDbNoConn;
use std::sync::Arc;
use turso_core::mvcc::database::{CommitYieldPoint, TransactionState};
use turso_core::mvcc::yield_hooks::YieldPointMarker;
use turso_core::{Connection, LimboError, StepResult};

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
// COMMIT checks those reads at each isolation level. These tests run at the default isolation level.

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

/// What this test checks: A child insert fails at COMMIT when a parent delete with a lower
/// end_ts is still Preparing, and the parent delete then commits.
/// Why this matters: The parent delete has the lower end_ts, so it is first in the commit
/// order before its COMMIT ends. If the check skipped it, both commit and the child row is
/// an orphan.
#[test]
fn fk_child_insert_against_preparing_parent_delete() {
    let db = commit_while_other_is_preparing(
        "DELETE FROM p WHERE id = 1",
        "INSERT INTO c VALUES (1, 1)",
    );

    let observer = db.connect();
    assert_eq!(ints(&observer, "SELECT count(*) FROM c"), vec![0]);
    assert_eq!(ints(&observer, "SELECT count(*) FROM p"), vec![0]);
}

/// What this test checks: A parent delete fails at COMMIT when a child insert with a lower
/// end_ts is still Preparing, and the child insert then commits.
/// Why this matters: If the check skipped the Preparing child insert, both commit and the
/// child row is an orphan.
#[test]
fn fk_parent_delete_against_preparing_child_insert() {
    let db = commit_while_other_is_preparing(
        "INSERT INTO c VALUES (1, 1)",
        "DELETE FROM p WHERE id = 1",
    );

    let observer = db.connect();
    assert_eq!(ints(&observer, "SELECT count(*) FROM c"), vec![1]);
    assert_eq!(ints(&observer, "SELECT count(*) FROM p"), vec![1]);
}

/// Runs `preparing` and `other` in two `BEGIN CONCURRENT` transactions of the schema of
/// `fk_setup`. The COMMIT of `preparing` stops when it is Preparing, before it checks its
/// reads. Then the COMMIT of `other` fails with `ReadWriteConflict`, and the COMMIT of
/// `preparing` ends.
fn commit_while_other_is_preparing(preparing: &str, other: &str) -> MvccTestDbNoConn {
    let db = fk_setup("");
    let first = fk_connect(&db, true);
    let second = fk_connect(&db, true);

    first.execute("BEGIN CONCURRENT").unwrap();
    first.execute(preparing).unwrap();
    second.execute("BEGIN CONCURRENT").unwrap();
    second.execute(other).unwrap();

    let tx = first.get_mv_tx().unwrap().0;
    first.set_yield_injector(Some(FixedYieldInjector::new([
        CommitYieldPoint::CommitValidation.point(),
    ])));
    let mut commit = first.prepare("COMMIT").unwrap();
    assert!(matches!(commit.step().unwrap(), StepResult::Yield));
    assert!(matches!(
        db.get_mvcc_store().tx_snapshot(tx).unwrap().state,
        TransactionState::Preparing(_)
    ));

    assert_read_write_conflict(&second, "COMMIT");
    commit.run_ignore_rows().unwrap();
    db
}

/// What this test checks: A child insert fails at COMMIT when its parent was deleted after
/// the snapshot and a Preparing writer inserts the parent again, and that writer then
/// aborts.
/// Why this matters: The parent exists at the end of the window only if the Preparing
/// writer commits. If the check took that as given, both would commit, the writer would
/// abort, and the child row would be an orphan.
#[test]
fn fk_child_insert_against_parent_reinsert_that_aborts() {
    let db = commit_against_aborting_writer(
        "INSERT INTO c VALUES (1, 1)",
        "DELETE FROM p WHERE id = 1",
        "INSERT INTO p VALUES (1, 'again')",
    );

    let observer = db.connect();
    assert_eq!(
        ints(&observer, "SELECT id FROM c ORDER BY id"),
        Vec::<i64>::new()
    );
    assert_eq!(
        ints(&observer, "SELECT id FROM p ORDER BY id"),
        Vec::<i64>::new()
    );
}

/// What this test checks: A parent delete fails at COMMIT when a child of the parent was
/// inserted after the snapshot and a Preparing writer deletes the child, and that writer
/// then aborts.
/// Why this matters: The child is gone at the end of the window only if the Preparing
/// writer commits. If the check took that as given, the child row would be an orphan.
#[test]
fn fk_parent_delete_against_child_delete_that_aborts() {
    let db = commit_against_aborting_writer(
        "DELETE FROM p WHERE id = 1",
        "INSERT INTO c VALUES (1, 1)",
        "DELETE FROM c WHERE id = 1",
    );

    let observer = db.connect();
    assert_eq!(ints(&observer, "SELECT id FROM c ORDER BY id"), vec![1]);
    assert_eq!(ints(&observer, "SELECT id FROM p ORDER BY id"), vec![1]);
}

/// Runs the schema of `fk_setup` with a second parent, 2. The checker runs `checked` in
/// `BEGIN CONCURRENT`. Then a writer runs `changed` in `BEGIN CONCURRENT` and commits. Then
/// a third writer runs `hides` in `BEGIN CONCURRENT`, which puts back the key that
/// `changed` changed, and inserts a child of parent 2. Then an autocommit statement deletes
/// parent 2. The COMMIT of the
/// third writer stops when it is Preparing, the COMMIT of the checker fails with
/// `ReadWriteConflict`, and then the COMMIT of the third writer fails too.
fn commit_against_aborting_writer(checked: &str, changed: &str, hides: &str) -> MvccTestDbNoConn {
    let db = fk_setup("");
    let checker = fk_connect(&db, true);
    let changer = fk_connect(&db, true);
    let hider = fk_connect(&db, true);
    let parent_2_deleter = fk_connect(&db, true);
    changer.execute("INSERT INTO p VALUES (2, 'b')").unwrap();

    checker.execute("BEGIN CONCURRENT").unwrap();
    checker.execute(checked).unwrap();
    changer.execute("BEGIN CONCURRENT").unwrap();
    changer.execute(changed).unwrap();
    changer.execute("COMMIT").unwrap();
    hider.execute("BEGIN CONCURRENT").unwrap();
    hider.execute(hides).unwrap();
    hider.execute("INSERT INTO c VALUES (2, 2)").unwrap();
    parent_2_deleter
        .execute("DELETE FROM p WHERE id = 2")
        .unwrap();

    let tx = hider.get_mv_tx().unwrap().0;
    hider.set_yield_injector(Some(FixedYieldInjector::new([
        CommitYieldPoint::CommitValidation.point(),
    ])));
    let mut commit = hider.prepare("COMMIT").unwrap();
    assert!(matches!(commit.step().unwrap(), StepResult::Yield));
    assert!(matches!(
        db.get_mvcc_store().tx_snapshot(tx).unwrap().state,
        TransactionState::Preparing(_)
    ));

    assert_read_write_conflict(&checker, "COMMIT");
    assert!(matches!(
        commit.run_ignore_rows(),
        Err(LimboError::ReadWriteConflict)
    ));
    db
}

/// What this test checks: The COMMIT check of a child insert walks no version chain when no
/// writer changed the parent table after the snapshot, and walks the chain of the parent
/// key when a writer did.
/// Why this matters: Without the skip, the cost of COMMIT grows with the number of versions
/// that unrelated transactions write.
#[cfg(debug_assertions)]
#[test]
fn fk_check_walks_only_changed_tables() {
    let db = fk_setup("");
    let child = fk_connect(&db, true);
    let writer = fk_connect(&db, true);
    writer.execute("CREATE TABLE other(x)").unwrap();
    // A walk of the whole parent table, not only of the key, would walk two chains.
    writer.execute("INSERT INTO p VALUES (2, 'x')").unwrap();
    let store = db.get_mvcc_store();

    child.execute("BEGIN CONCURRENT").unwrap();
    child.execute("INSERT INTO c VALUES (1, 1)").unwrap();
    writer.execute("INSERT INTO other VALUES (1)").unwrap();
    let walked = store.read_check_chains();
    child.execute("COMMIT").unwrap();
    assert_eq!(store.read_check_chains(), walked);

    child.execute("BEGIN CONCURRENT").unwrap();
    child.execute("INSERT INTO c VALUES (2, 1)").unwrap();
    writer
        .execute("UPDATE p SET name = 'b' WHERE id = 1")
        .unwrap();
    let walked = store.read_check_chains();
    child.execute("COMMIT").unwrap();
    assert_eq!(store.read_check_chains(), walked + 1);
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
