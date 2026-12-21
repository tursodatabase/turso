//! Foreign key checks in concurrent transactions (#5955).
//!
//! A child row that one transaction writes depends on its parent row. The
//! foreign key check locks the parent key, so a concurrent transaction cannot
//! delete the parent row or change its key. One of the two transactions fails
//! with `RowLockConflict`, in either commit order, and no child row is left
//! without a parent row.

use super::checkpoint::FixedYieldInjector;
use super::test_db::MvccTestDbNoConn;
use super::transactions::step_until_done;
use crate::assertions::{AssertColumn, Cell};
use crate::common::{limbo_exec_rows, TempDatabase};
use asserting::prelude::*;
use std::sync::Arc;
use turso_core::mvcc::database::CommitYieldPoint;
use turso_core::mvcc::yield_hooks::YieldPointMarker;
use turso_core::{Connection, LimboError, StepResult};

/// A database with parents 1 and 2, and child 10 of parent 1. `on_delete` is
/// the action of the foreign key, for example `ON DELETE CASCADE`.
fn parents_and_children(on_delete: &str) -> MvccTestDbNoConn {
    let db = MvccTestDbNoConn::new_with_random_db();
    create_parents_and_children(&connect(&db), on_delete);
    db
}

fn create_parents_and_children(conn: &Arc<Connection>, on_delete: &str) {
    conn.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY, code TEXT UNIQUE, name TEXT)")
        .unwrap();
    conn.execute(format!(
        "CREATE TABLE child(id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id) {on_delete}, \
         parent_code TEXT REFERENCES parent(code))"
    ))
    .unwrap();
    conn.execute("INSERT INTO parent VALUES (1, 'a', 'one'), (2, 'b', 'two')")
        .unwrap();
    conn.execute("INSERT INTO child VALUES (10, 1, 'a')")
        .unwrap();
}

fn connect(db: &MvccTestDbNoConn) -> Arc<Connection> {
    let conn = db.connect();
    conn.execute("PRAGMA foreign_keys = ON").unwrap();
    conn
}

/// A connection with an open concurrent transaction that has taken its
/// snapshot: the transaction begins at its first statement, not at `BEGIN`.
fn begin(db: &MvccTestDbNoConn) -> Arc<Connection> {
    let conn = connect(db);
    conn.execute("BEGIN CONCURRENT").unwrap();
    let mut stmt = conn.prepare("SELECT count(*) FROM parent").unwrap();
    stmt.run_with_row_callback(|_| Ok(())).unwrap();
    drop(stmt);
    conn
}

fn assert_row_lock_conflict(result: turso_core::Result<()>) {
    assert!(
        matches!(result, Err(LimboError::RowLockConflict)),
        "expected RowLockConflict, got {result:?}"
    );
}

/// The ids of the child rows whose parent row does not exist.
fn orphans(db: &MvccTestDbNoConn) -> Vec<i64> {
    let conn = connect(db);
    let mut stmt = conn
        .prepare(
            "SELECT id FROM child WHERE \
             (parent_id IS NOT NULL AND parent_id NOT IN (SELECT id FROM parent)) \
             OR (parent_code IS NOT NULL AND parent_code NOT IN (SELECT code FROM parent)) \
             ORDER BY id",
        )
        .unwrap();
    let mut ids = Vec::new();
    stmt.run_with_row_callback(|row| {
        ids.push(row.get_values().next().unwrap().as_int().unwrap());
        Ok(())
    })
    .unwrap();
    ids
}

fn count(db: &MvccTestDbNoConn, sql: &str) -> i64 {
    let conn = connect(db);
    let mut stmt = conn.prepare(sql).unwrap();
    let mut value = None;
    stmt.run_with_row_callback(|row| {
        value = row.get_values().next().unwrap().as_int();
        Ok(())
    })
    .unwrap();
    value.unwrap()
}

#[test]
fn child_insert_fails_when_a_concurrent_transaction_deleted_the_parent() {
    let db = parents_and_children("");
    let child_writer = begin(&db);
    connect(&db)
        .execute("DELETE FROM parent WHERE id = 2")
        .unwrap();

    // The snapshot of the child writer still has parent 2.
    assert_row_lock_conflict(child_writer.execute("INSERT INTO child VALUES (20, 2, NULL)"));
    assert_eq!(orphans(&db), Vec::<i64>::new());
}

#[test]
fn parent_delete_fails_when_a_concurrent_transaction_inserted_a_child() {
    let db = parents_and_children("");
    let parent_deleter = begin(&db);
    connect(&db)
        .execute("INSERT INTO child VALUES (20, 2, NULL)")
        .unwrap();

    // The snapshot of the parent deleter has no child of parent 2.
    parent_deleter
        .execute("DELETE FROM parent WHERE id = 2")
        .unwrap();
    assert_row_lock_conflict(parent_deleter.execute("COMMIT"));
    assert_eq!(orphans(&db), Vec::<i64>::new());
    assert_eq!(count(&db, "SELECT count(*) FROM parent WHERE id = 2"), 1);
}

#[test]
fn second_commit_fails_when_both_transactions_are_open() {
    for child_commits_first in [true, false] {
        let db = parents_and_children("");
        let child_writer = begin(&db);
        let parent_deleter = begin(&db);
        child_writer
            .execute("INSERT INTO child VALUES (20, 2, NULL)")
            .unwrap();
        parent_deleter
            .execute("DELETE FROM parent WHERE id = 2")
            .unwrap();

        let (first, second) = if child_commits_first {
            (&child_writer, &parent_deleter)
        } else {
            (&parent_deleter, &child_writer)
        };
        first.execute("COMMIT").unwrap();
        assert_row_lock_conflict(second.execute("COMMIT"));
        assert_eq!(
            orphans(&db),
            Vec::<i64>::new(),
            "child commits first: {child_commits_first}"
        );
    }
}

#[test]
fn cascading_parent_delete_fails_when_a_concurrent_transaction_inserted_a_child() {
    let db = parents_and_children("ON DELETE CASCADE");
    let parent_deleter = begin(&db);
    connect(&db)
        .execute("INSERT INTO child VALUES (20, 2, NULL)")
        .unwrap();

    // The cascade does not see child 20, so without the lock it would stay.
    parent_deleter
        .execute("DELETE FROM parent WHERE id = 2")
        .unwrap();
    assert_row_lock_conflict(parent_deleter.execute("COMMIT"));
    assert_eq!(orphans(&db), Vec::<i64>::new());
    assert_eq!(count(&db, "SELECT count(*) FROM child WHERE id = 20"), 1);
}

#[test]
fn cascading_delete_of_every_parent_fails_when_a_concurrent_transaction_inserted_a_child() {
    let db = parents_and_children("ON DELETE CASCADE");
    let parent_deleter = begin(&db);
    connect(&db)
        .execute("INSERT INTO child VALUES (20, 2, NULL)")
        .unwrap();

    parent_deleter.execute("DELETE FROM child").unwrap();
    parent_deleter.execute("DELETE FROM parent").unwrap();
    assert_row_lock_conflict(parent_deleter.execute("COMMIT"));
    assert_eq!(orphans(&db), Vec::<i64>::new());
}

#[test]
fn parent_rowid_change_fails_when_a_concurrent_transaction_inserted_a_child() {
    let db = parents_and_children("");
    let key_changer = begin(&db);
    connect(&db)
        .execute("INSERT INTO child VALUES (20, 2, NULL)")
        .unwrap();

    key_changer
        .execute("UPDATE parent SET id = 3 WHERE id = 2")
        .unwrap();
    assert_row_lock_conflict(key_changer.execute("COMMIT"));
    assert_eq!(orphans(&db), Vec::<i64>::new());
}

#[test]
fn child_key_change_fails_when_a_concurrent_transaction_deleted_the_new_parent() {
    let db = parents_and_children("");
    let child_writer = begin(&db);
    let parent_deleter = begin(&db);
    child_writer
        .execute("UPDATE child SET parent_id = 2 WHERE id = 10")
        .unwrap();
    parent_deleter
        .execute("DELETE FROM parent WHERE id = 2")
        .unwrap();

    parent_deleter.execute("COMMIT").unwrap();
    assert_row_lock_conflict(child_writer.execute("COMMIT"));
    assert_eq!(orphans(&db), Vec::<i64>::new());
}

#[test]
fn parent_key_change_fails_when_a_concurrent_transaction_inserted_a_child() {
    let db = parents_and_children("");
    let key_changer = begin(&db);
    connect(&db)
        .execute("INSERT INTO child VALUES (20, NULL, 'b')")
        .unwrap();

    key_changer
        .execute("UPDATE parent SET code = 'c' WHERE id = 2")
        .unwrap();
    assert_row_lock_conflict(key_changer.execute("COMMIT"));
    assert_eq!(orphans(&db), Vec::<i64>::new());
}

#[test]
fn child_insert_by_unique_key_fails_when_a_concurrent_transaction_deleted_the_parent() {
    let db = parents_and_children("");
    let child_writer = begin(&db);
    connect(&db)
        .execute("DELETE FROM parent WHERE id = 2")
        .unwrap();

    assert_row_lock_conflict(child_writer.execute("INSERT INTO child VALUES (20, NULL, 'b')"));
    assert_eq!(orphans(&db), Vec::<i64>::new());
}

#[test]
fn parent_update_that_keeps_the_key_does_not_conflict_with_a_child_insert() {
    let db = parents_and_children("");
    let child_writer = begin(&db);
    child_writer
        .execute("INSERT INTO child VALUES (20, 2, 'b')")
        .unwrap();
    connect(&db)
        .execute("UPDATE parent SET name = 'zwei' WHERE id = 2")
        .unwrap();

    child_writer.execute("COMMIT").unwrap();
    assert_eq!(count(&db, "SELECT count(*) FROM child WHERE id = 20"), 1);
}

#[test]
fn child_inserts_of_the_same_parent_do_not_conflict() {
    let db = parents_and_children("");
    let first = begin(&db);
    let second = begin(&db);
    first
        .execute("INSERT INTO child VALUES (20, 2, 'b')")
        .unwrap();
    second
        .execute("INSERT INTO child VALUES (21, 2, 'b')")
        .unwrap();

    first.execute("COMMIT").unwrap();
    second.execute("COMMIT").unwrap();
    assert_eq!(
        count(&db, "SELECT count(*) FROM child WHERE parent_id = 2"),
        2
    );
}

#[test]
fn rows_that_the_transaction_wrote_are_not_locked() {
    let db = parents_and_children("");
    // An older snapshot keeps every lock that a later commit leaves.
    let _older = begin(&db);
    let store = db.get_mvcc_store();
    let locked_before = store.debug_gc_snapshot().locked_rows;

    let writer = connect(&db);
    writer.execute("BEGIN CONCURRENT").unwrap();
    writer
        .execute("INSERT INTO parent VALUES (3, 'c', 'three')")
        .unwrap();
    writer
        .execute("INSERT INTO child VALUES (30, 3, 'c'), (31, 3, 'c')")
        .unwrap();
    writer.execute("COMMIT").unwrap();

    assert_eq!(store.debug_gc_snapshot().locked_rows, locked_before);
}

#[test]
fn child_insert_under_a_parent_that_the_transaction_updated_conflicts_with_an_older_parent_delete()
{
    let db = parents_and_children("");
    let parent_deleter = begin(&db);
    // The child insert takes no lock on parent 2, which its own UPDATE wrote.
    let child_writer = connect(&db);
    child_writer.execute("BEGIN CONCURRENT").unwrap();
    child_writer
        .execute("UPDATE parent SET name = 'zwei' WHERE id = 2")
        .unwrap();
    child_writer
        .execute("INSERT INTO child VALUES (20, 2, NULL)")
        .unwrap();
    child_writer.execute("COMMIT").unwrap();

    let result = parent_deleter
        .execute("DELETE FROM parent WHERE id = 2")
        .and_then(|()| parent_deleter.execute("COMMIT"));
    assert!(
        matches!(result, Err(LimboError::WriteWriteConflict)),
        "expected WriteWriteConflict, got {result:?}"
    );
    assert_eq!(orphans(&db), Vec::<i64>::new());
}

#[test]
fn rolled_back_child_insert_does_not_block_a_parent_delete() {
    let db = parents_and_children("");
    let child_writer = begin(&db);
    let parent_deleter = begin(&db);
    child_writer
        .execute("INSERT INTO child VALUES (20, 2, NULL)")
        .unwrap();
    child_writer.execute("ROLLBACK").unwrap();

    parent_deleter
        .execute("DELETE FROM parent WHERE id = 2")
        .unwrap();
    parent_deleter.execute("COMMIT").unwrap();
    assert_eq!(count(&db, "SELECT count(*) FROM parent WHERE id = 2"), 0);
}

#[test]
fn failed_child_insert_statement_does_not_block_a_parent_delete() {
    for failing_insert in [
        // The second row fails the primary key, so the statement takes back
        // the first row and its lock on parent 2.
        "INSERT INTO child VALUES (20, 2, NULL), (10, 1, NULL)",
        // The check of `parent_id` locks parent 2, and then the check of
        // `parent_code` finds no parent.
        "INSERT INTO child VALUES (20, 2, 'no parent has this code')",
    ] {
        let db = parents_and_children("");
        let parent_deleter = begin(&db);
        let child_writer = begin(&db);
        // A write that stays, so that the commit of `child_writer` is not
        // read-only and keeps its locks.
        child_writer
            .execute("INSERT INTO child VALUES (30, 1, NULL)")
            .unwrap();
        assert!(child_writer.execute(failing_insert).is_err());
        child_writer.execute("COMMIT").unwrap();

        parent_deleter
            .execute("DELETE FROM parent WHERE id = 2")
            .unwrap();
        parent_deleter
            .execute("COMMIT")
            .unwrap_or_else(|error| panic!("{failing_insert}: {error}"));
        assert_eq!(orphans(&db), Vec::<i64>::new());
    }
}

#[test]
fn rollback_to_a_savepoint_releases_only_the_locks_taken_after_it() {
    let db = parents_and_children("ON DELETE CASCADE");
    let deleter_of_1 = begin(&db);
    let deleter_of_2 = begin(&db);
    let child_writer = begin(&db);
    child_writer
        .execute("INSERT INTO child VALUES (20, 1, NULL)")
        .unwrap();
    child_writer.execute("SAVEPOINT s").unwrap();
    child_writer
        .execute("INSERT INTO child VALUES (21, 2, NULL)")
        .unwrap();
    child_writer.execute("ROLLBACK TO s").unwrap();
    // ROLLBACK TO keeps the savepoint, so this round rolls back to the
    // savepoint that the first round put back.
    child_writer
        .execute("INSERT INTO child VALUES (22, 2, NULL)")
        .unwrap();
    child_writer.execute("ROLLBACK TO s").unwrap();
    child_writer.execute("COMMIT").unwrap();

    deleter_of_2
        .execute("DELETE FROM parent WHERE id = 2")
        .unwrap();
    deleter_of_2.execute("COMMIT").unwrap();
    deleter_of_1
        .execute("DELETE FROM parent WHERE id = 1")
        .unwrap();
    assert_row_lock_conflict(deleter_of_1.execute("COMMIT"));
    assert_eq!(orphans(&db), Vec::<i64>::new());
}

#[test]
fn parent_update_that_keeps_the_key_does_not_conflict_with_a_committed_child_insert() {
    let db = parents_and_children("");
    let updater = begin(&db);
    connect(&db)
        .execute("INSERT INTO child VALUES (20, 2, 'b')")
        .unwrap();

    updater
        .execute("UPDATE parent SET name = 'zwei' WHERE id = 2")
        .unwrap();
    updater.execute("COMMIT").unwrap();
    assert_eq!(count(&db, "SELECT count(*) FROM child WHERE id = 20"), 1);
}

#[test]
fn parent_delete_after_the_child_writer_and_its_contemporaries_ended_checks_the_child_itself() {
    let db = parents_and_children("");
    connect(&db)
        .execute("INSERT INTO child VALUES (20, 2, NULL)")
        .unwrap();

    // A transaction that began after the child commit sees the child, so it
    // gets the foreign key error and not a lock conflict.
    let result = connect(&db).execute("DELETE FROM parent WHERE id = 2");
    assert!(
        matches!(
            result,
            Err(LimboError::ForeignKeyConstraint(_) | LimboError::ConstraintViolation(_))
        ),
        "expected a foreign key error, got {result:?}"
    );
    let conn = connect(&db);
    conn.execute("DELETE FROM child WHERE id = 20").unwrap();
    conn.execute("DELETE FROM parent WHERE id = 2").unwrap();
}

#[test]
fn locks_on_parents_in_the_btree_conflict_like_locks_on_new_parents() {
    // A child row of the rowid key, then one of the unique key alone, so that
    // each kind of lock is the only one that can catch the conflict.
    for (child_of_deleted_parent, child_of_kept_parent) in [
        ("(20, 2, NULL)", "(21, 1, NULL)"),
        ("(20, NULL, 'b')", "(21, NULL, 'a')"),
    ] {
        let db = parents_and_children("");
        connect(&db)
            .execute("PRAGMA wal_checkpoint(TRUNCATE)")
            .unwrap();

        let child_writer = begin(&db);
        connect(&db)
            .execute("DELETE FROM parent WHERE id = 2")
            .unwrap();
        assert_row_lock_conflict(child_writer.execute(format!(
            "INSERT INTO child VALUES {child_of_deleted_parent}"
        )));

        let parent_deleter = begin(&db);
        connect(&db)
            .execute(format!("INSERT INTO child VALUES {child_of_kept_parent}"))
            .unwrap();
        parent_deleter
            .execute("DELETE FROM child WHERE id = 10")
            .unwrap();
        parent_deleter
            .execute("DELETE FROM parent WHERE id = 1")
            .unwrap();
        assert_row_lock_conflict(parent_deleter.execute("COMMIT"));
        assert_eq!(
            orphans(&db),
            Vec::<i64>::new(),
            "child of the kept parent: {child_of_kept_parent}"
        );
    }
}

#[test]
fn garbage_collection_keeps_a_lock_until_every_older_snapshot_ended() {
    let db = parents_and_children("");
    let older = begin(&db);
    connect(&db)
        .execute("INSERT INTO child VALUES (20, 2, NULL)")
        .unwrap();
    let store = db.get_mvcc_store();

    // `older` cannot see child 20, so the lock on parent 2 must stay. The locks
    // of the setup are older than every snapshot, so they go.
    store.drop_unused_row_versions();
    assert_eq!(store.debug_gc_snapshot().locked_rows, 1);

    older.execute("COMMIT").unwrap();
    store.drop_unused_row_versions();
    assert_eq!(store.debug_gc_snapshot().locked_rows, 0);
}

#[test]
fn rollback_removes_the_lock_entries_of_its_transaction() {
    let db = parents_and_children("");
    let store = db.get_mvcc_store();
    // The locks of the setup are older than every snapshot, so they go.
    store.drop_unused_row_versions();
    assert_eq!(store.debug_gc_snapshot().locked_rows, 0);

    let child_writer = begin(&db);
    child_writer
        .execute("INSERT INTO child VALUES (20, 2, 'b')")
        .unwrap();
    // One lock on the row of parent 2, and one on its entry in the index of `code`.
    assert_eq!(store.debug_gc_snapshot().locked_rows, 2);

    // The check of `parent_id` locks parent 1, and then the check of
    // `parent_code` fails, so the statement takes the lock back.
    assert!(child_writer
        .execute("INSERT INTO child VALUES (21, 1, 'no parent has this code')")
        .is_err());
    assert_eq!(store.debug_gc_snapshot().locked_rows, 2);

    child_writer.execute("ROLLBACK").unwrap();
    assert_eq!(store.debug_gc_snapshot().locked_rows, 0);
}

#[test]
fn garbage_collection_keeps_up_with_locks_on_new_rows() {
    const PARENTS: i64 = 10_000;
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = connect(&db);
    // A checkpoint removes the locks too, so this test runs without one.
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute(
        "CREATE TABLE child(id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id))",
    )
    .unwrap();
    conn.execute("BEGIN CONCURRENT").unwrap();
    for id in 1..=PARENTS {
        conn.execute(format!("INSERT INTO parent VALUES ({id})"))
            .unwrap();
    }
    conn.execute("COMMIT").unwrap();

    // Each transaction locks another parent row, and no older snapshot needs
    // the locks of the transactions before it.
    for id in 1..=PARENTS {
        conn.execute(format!("INSERT INTO child VALUES ({id}, {id})"))
            .unwrap();
    }

    let locked_rows = db.get_mvcc_store().debug_gc_snapshot().locked_rows;
    assert!(
        locked_rows < PARENTS as usize / 2,
        "{locked_rows} of {PARENTS} locks are left"
    );
}

#[test]
fn of_two_preparing_transactions_the_one_with_the_later_commit_timestamp_fails() {
    for child_prepares_first in [true, false] {
        let db = parents_and_children("");
        let child_writer = begin(&db);
        let parent_deleter = begin(&db);
        child_writer
            .execute("INSERT INTO child VALUES (20, 2, NULL)")
            .unwrap();
        parent_deleter
            .execute("DELETE FROM parent WHERE id = 2")
            .unwrap();
        let (first, second) = if child_prepares_first {
            (&child_writer, &parent_deleter)
        } else {
            (&parent_deleter, &child_writer)
        };

        // The first transaction gets its commit timestamp and stops before
        // its checks, so both are preparing when the second one checks.
        first.set_yield_injector(Some(FixedYieldInjector::new([
            CommitYieldPoint::CommitValidation.point(),
        ])));
        let mut first_commit = first.prepare("COMMIT").unwrap();
        assert!(matches!(first_commit.step().unwrap(), StepResult::Yield));

        assert_row_lock_conflict(second.execute("COMMIT"));
        step_until_done(&mut first_commit).unwrap();
        drop(first_commit);
        first.set_yield_injector(None);
        assert_eq!(
            orphans(&db),
            Vec::<i64>::new(),
            "child prepares first: {child_prepares_first}"
        );
    }
}

#[test]
fn cascading_parent_delete_after_preparing_child_insert_commits_without_conflict() {
    let db = parents_and_children("ON DELETE CASCADE");
    let child_writer = begin(&db);
    child_writer
        .execute("INSERT INTO child VALUES (20, 2, NULL)")
        .unwrap();

    // Pause the child writer in Preparing(end_ts) before it validates or
    // rewrites its row locks to its commit timestamp.
    child_writer.set_yield_injector(Some(FixedYieldInjector::new([
        CommitYieldPoint::CommitValidation.point(),
    ])));
    let mut child_commit = child_writer.prepare("COMMIT").unwrap();
    assert!(matches!(child_commit.step().unwrap(), StepResult::Yield));

    // A deleter that begins after the child writer's commit timestamp
    // speculatively sees child 20, cascades its delete, and registers a commit
    // dependency on the child writer. Its validation must not report a spurious
    // row lock conflict against the preparing child writer.
    let parent_deleter = begin(&db);
    parent_deleter
        .execute("DELETE FROM parent WHERE id = 2")
        .unwrap();
    let mut parent_commit = parent_deleter.prepare("COMMIT").unwrap();
    let step = parent_commit.step();
    assert!(
        matches!(step, Ok(StepResult::Yield)),
        "parent deleter should wait for its commit dependency instead of conflicting, got {step:?}"
    );

    step_until_done(&mut child_commit).unwrap();
    drop(child_commit);
    child_writer.set_yield_injector(None);

    step_until_done(&mut parent_commit).unwrap();
    drop(parent_commit);
    assert_eq!(orphans(&db), Vec::<i64>::new());
    assert_eq!(count(&db, "SELECT count(*) FROM parent WHERE id = 2"), 0);
    assert_eq!(count(&db, "SELECT count(*) FROM child WHERE id = 20"), 0);
}

#[test]
fn only_a_program_of_an_mvcc_database_locks_the_parent_row() {
    let child_insert = "EXPLAIN INSERT INTO child VALUES (20, 2, 'b')";

    let mvcc_db = parents_and_children("");
    assert_that!(limbo_exec_rows(&connect(&mvcc_db), child_insert))
        .named("opcodes of a child insert in the MVCC journal mode")
        .column(1)
        .contains_any_of([Cell::from("LockRow")]);

    let wal_db = TempDatabase::new_empty();
    let conn = wal_db.connect_limbo();
    conn.execute("PRAGMA foreign_keys = ON").unwrap();
    create_parents_and_children(&conn, "");
    assert_that!(limbo_exec_rows(&conn, child_insert))
        .named("opcodes of a child insert in the WAL journal mode")
        .column(1)
        .does_not_contain_any_of([Cell::from("LockRow")]);
}

#[test]
fn row_lock_conflict_of_a_statement_rolls_back_only_that_statement() {
    let db = parents_and_children("");
    let child_writer = begin(&db);
    child_writer
        .execute("INSERT INTO child VALUES (30, 1, NULL)")
        .unwrap();
    child_writer.execute("SAVEPOINT before_conflict").unwrap();
    connect(&db)
        .execute("DELETE FROM parent WHERE id = 2")
        .unwrap();

    // The statement writes child 31 of parent 1, and then it cannot lock
    // parent 2.
    assert_row_lock_conflict(
        child_writer.execute("INSERT INTO child VALUES (31, 1, NULL), (20, 2, NULL)"),
    );

    // The transaction is still open, with its savepoint and without child 31.
    assert!(!child_writer.get_auto_commit());
    child_writer.execute("ROLLBACK TO before_conflict").unwrap();
    child_writer
        .execute("INSERT INTO child VALUES (32, 1, NULL)")
        .unwrap();
    child_writer.execute("COMMIT").unwrap();
    assert_eq!(
        count(&db, "SELECT count(*) FROM child WHERE id IN (30, 32)"),
        2
    );
    assert_eq!(
        count(&db, "SELECT count(*) FROM child WHERE id IN (31, 20)"),
        0
    );
}

#[test]
fn row_lock_conflict_of_a_commit_rolls_back_the_transaction() {
    let db = parents_and_children("");
    let parent_deleter = begin(&db);
    parent_deleter
        .execute("UPDATE parent SET name = 'kept?' WHERE id = 1")
        .unwrap();
    connect(&db)
        .execute("INSERT INTO child VALUES (20, 2, NULL)")
        .unwrap();
    parent_deleter
        .execute("DELETE FROM parent WHERE id = 2")
        .unwrap();

    assert_row_lock_conflict(parent_deleter.execute("COMMIT"));

    assert!(parent_deleter.get_auto_commit());
    assert_eq!(
        count(&db, "SELECT count(*) FROM parent WHERE name = 'kept?'"),
        0
    );
}

#[test]
fn child_insert_fails_at_once_while_a_parent_delete_is_open() {
    let db = parents_and_children("ON DELETE CASCADE");
    let parent_deleter = begin(&db);
    parent_deleter
        .execute("DELETE FROM parent WHERE id = 2")
        .unwrap();

    // A transaction that begins after the DELETE still sees parent 2.
    let child_writer = begin(&db);
    assert_row_lock_conflict(child_writer.execute("INSERT INTO child VALUES (20, 2, NULL)"));
    // So does a child insert that is its own transaction.
    assert_row_lock_conflict(connect(&db).execute("INSERT INTO child VALUES (21, 2, NULL)"));

    // No child row was written, so the DELETE commits.
    parent_deleter.execute("COMMIT").unwrap();
    assert_eq!(count(&db, "SELECT count(*) FROM parent WHERE id = 2"), 0);
    assert_eq!(orphans(&db), Vec::<i64>::new());
}

#[test]
fn child_insert_succeeds_after_the_open_parent_delete_rolled_back() {
    let db = parents_and_children("");
    let parent_deleter = begin(&db);
    parent_deleter
        .execute("DELETE FROM parent WHERE id = 2")
        .unwrap();
    let child_writer = begin(&db);
    assert_row_lock_conflict(child_writer.execute("INSERT INTO child VALUES (20, 2, NULL)"));

    parent_deleter.execute("ROLLBACK").unwrap();

    // The transaction of the child writer is still open, and now the same
    // statement takes the lock.
    child_writer
        .execute("INSERT INTO child VALUES (20, 2, NULL)")
        .unwrap();
    child_writer.execute("COMMIT").unwrap();
    assert_eq!(count(&db, "SELECT count(*) FROM child WHERE id = 20"), 1);
}

#[test]
fn child_insert_does_not_fail_while_a_parent_update_that_keeps_the_key_is_open() {
    let db = parents_and_children("");
    let parent_updater = begin(&db);
    parent_updater
        .execute("UPDATE parent SET name = 'zwei' WHERE id = 2")
        .unwrap();

    let child_writer = begin(&db);
    child_writer
        .execute("INSERT INTO child VALUES (20, 2, 'b')")
        .unwrap();
    child_writer.execute("COMMIT").unwrap();
    parent_updater.execute("COMMIT").unwrap();
    assert_eq!(count(&db, "SELECT count(*) FROM child WHERE id = 20"), 1);
}

#[test]
fn child_insert_conflicts_only_when_later_writes_of_the_parent_removed_it() {
    const RENAME: &str = "UPDATE parent SET name = name || '!' WHERE id = 2";
    const DELETE: &str = "DELETE FROM parent WHERE id = 2";
    const INSERT: &str = "INSERT INTO parent VALUES (2, 'b', 'again')";
    // The statements that another connection runs after the child writer took
    // its snapshot, and whether one of their transactions removed parent 2.
    let cases: [(&[&str], bool); 8] = [
        (&[RENAME, RENAME, RENAME], false),
        (&[RENAME, DELETE], true),
        (&[DELETE, INSERT], true),
        (&[DELETE, INSERT, RENAME], true),
        (&["BEGIN CONCURRENT", RENAME, RENAME, "COMMIT"], false),
        (
            &["BEGIN CONCURRENT", RENAME, RENAME, DELETE, "COMMIT"],
            true,
        ),
        (&["BEGIN CONCURRENT", DELETE, INSERT, "COMMIT"], false),
        (
            &["BEGIN CONCURRENT", DELETE, INSERT, "COMMIT", RENAME],
            false,
        ),
    ];
    for (parent_writes, removed) in cases {
        let db = parents_and_children("");
        let child_writer = begin(&db);
        let parent_writer = connect(&db);
        for statement in parent_writes {
            parent_writer.execute(statement).unwrap();
        }

        let inserted = child_writer.execute("INSERT INTO child VALUES (20, 2, NULL)");
        if removed {
            assert!(
                matches!(inserted, Err(LimboError::RowLockConflict)),
                "{parent_writes:?}: expected RowLockConflict, got {inserted:?}"
            );
        } else {
            inserted.unwrap_or_else(|err| panic!("{parent_writes:?}: {err}"));
            child_writer
                .execute("COMMIT")
                .unwrap_or_else(|err| panic!("{parent_writes:?}: {err}"));
        }
        assert_eq!(orphans(&db), Vec::<i64>::new(), "{parent_writes:?}");
    }
}

#[test]
fn transaction_that_has_the_lock_does_not_fail_at_a_later_child_insert() {
    let db = parents_and_children("");
    let child_writer = begin(&db);
    child_writer
        .execute("INSERT INTO child VALUES (20, 2, NULL)")
        .unwrap();
    child_writer
        .execute("INSERT INTO child VALUES (21, 1, NULL)")
        .unwrap();
    let parent_deleter = begin(&db);
    parent_deleter
        .execute("DELETE FROM parent WHERE id = 2")
        .unwrap();

    // The child writer has the lock on parent 2 already, so the commits
    // decide: the first one wins.
    child_writer
        .execute("INSERT INTO child VALUES (22, 2, NULL)")
        .unwrap();
    child_writer.execute("COMMIT").unwrap();
    assert_row_lock_conflict(parent_deleter.execute("COMMIT"));
    assert_eq!(orphans(&db), Vec::<i64>::new());
}

#[test]
fn transaction_without_foreign_keys_does_not_conflict_with_a_row_lock() {
    let db = parents_and_children("");
    let parent_deleter = connect(&db);
    parent_deleter.set_foreign_keys_enabled(false);
    parent_deleter.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(snapshot_parents(&parent_deleter), 2);
    connect(&db)
        .execute("INSERT INTO child VALUES (20, 2, NULL)")
        .unwrap();

    parent_deleter
        .execute("DELETE FROM parent WHERE id = 2")
        .unwrap();
    parent_deleter.execute("COMMIT").unwrap();

    // The connection of the DELETE enforces no foreign key, so child 20 has
    // no parent, as when the DELETE runs after the INSERT.
    assert_eq!(orphans(&db), vec![20]);
}

#[test]
fn foreign_keys_that_were_on_in_a_transaction_keep_its_row_lock_check() {
    for foreign_keys_at_begin in [true, false] {
        let db = parents_and_children("");
        let parent_deleter = connect(&db);
        parent_deleter.set_foreign_keys_enabled(foreign_keys_at_begin);
        parent_deleter.execute("BEGIN CONCURRENT").unwrap();
        assert_eq!(snapshot_parents(&parent_deleter), 2);
        connect(&db)
            .execute("INSERT INTO child VALUES (20, 2, NULL)")
            .unwrap();

        // The DELETE runs with foreign keys on. Its check does not see child
        // 20, so only the row lock of child 20 can stop it.
        parent_deleter.set_foreign_keys_enabled(true);
        parent_deleter
            .execute("DELETE FROM parent WHERE id = 2")
            .unwrap();
        parent_deleter.set_foreign_keys_enabled(false);

        assert_row_lock_conflict(parent_deleter.execute("COMMIT"));
        assert_eq!(
            orphans(&db),
            Vec::<i64>::new(),
            "foreign keys at begin: {foreign_keys_at_begin}"
        );
    }
}

/// Reads the parent rows in the open transaction of `conn`, which takes its
/// snapshot if it has none. Returns their number.
fn snapshot_parents(conn: &Arc<Connection>) -> i64 {
    let mut stmt = conn.prepare("SELECT count(*) FROM parent").unwrap();
    let mut parents = None;
    stmt.run_with_row_callback(|row| {
        parents = row.get_values().next().unwrap().as_int();
        Ok(())
    })
    .unwrap();
    parents.unwrap()
}
