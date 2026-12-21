//! Foreign key checks in concurrent transactions (#5955).
//!
//! A child row that one transaction writes depends on its parent row. The
//! foreign key check locks the parent key, so a concurrent transaction cannot
//! delete the parent row or change its key. One of the two transactions fails
//! with `RowLockConflict`, in either commit order, and no child row is left
//! without a parent row.

use super::checkpoint::{step_commit_until_state, FixedYieldInjector};
use super::test_db::MvccTestDbNoConn;
use super::transactions::step_until_done;
use crate::assertions::{AssertColumn, Cell};
use crate::common::{limbo_exec_rows, TempDatabase};
use asserting::prelude::*;
use std::sync::Arc;
use turso_core::mvcc::database::{CommitYieldPoint, TransactionState};
use turso_core::mvcc::yield_hooks::YieldPointMarker;
use turso_core::{Connection, LimboError, StepResult};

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
fn child_insert_after_an_open_parent_delete_leaves_the_commits_to_decide() {
    for child_commits_first in [true, false] {
        let db = parents_and_children("ON DELETE CASCADE");
        let parent_deleter = begin(&db);
        parent_deleter
            .execute("DELETE FROM parent WHERE id = 2")
            .unwrap();

        // A transaction that begins after the DELETE still sees parent 2. The
        // DELETE is not committing yet, so the INSERT takes the lock.
        let child_writer = begin(&db);
        child_writer
            .execute("INSERT INTO child VALUES (20, 2, NULL)")
            .unwrap();

        assert_second_commit_conflicts(&child_writer, &parent_deleter, child_commits_first);
        assert_eq!(orphans(&db), Vec::<i64>::new());
    }
}

#[test]
fn child_insert_commits_after_the_open_parent_delete_rolled_back() {
    let db = parents_and_children("");
    let parent_deleter = begin(&db);
    parent_deleter
        .execute("DELETE FROM parent WHERE id = 2")
        .unwrap();
    let child_writer = begin(&db);
    child_writer
        .execute("INSERT INTO child VALUES (20, 2, NULL)")
        .unwrap();

    parent_deleter.execute("ROLLBACK").unwrap();

    child_writer.execute("COMMIT").unwrap();
    assert_eq!(count(&db, "SELECT count(*) FROM child WHERE id = 20"), 1);
}

#[test]
fn child_insert_fails_at_once_while_a_parent_delete_is_committing() {
    let db = parents_and_children("");
    let child_writer = begin(&db);
    let parent_deleter = begin(&db);
    parent_deleter
        .execute("DELETE FROM parent WHERE id = 2")
        .unwrap();
    // The DELETE gets its commit timestamp and stops before its checks.
    parent_deleter.set_yield_injector(Some(FixedYieldInjector::new([
        CommitYieldPoint::CommitValidation.point(),
    ])));
    let mut delete_commit = parent_deleter.prepare("COMMIT").unwrap();
    assert!(matches!(delete_commit.step().unwrap(), StepResult::Yield));

    // The snapshot of the child writer still has parent 2.
    assert_row_lock_conflict(child_writer.execute("INSERT INTO child VALUES (20, 2, NULL)"));

    step_until_done(&mut delete_commit).unwrap();
    drop(delete_commit);
    parent_deleter.set_yield_injector(None);

    // Only the statement failed, so the child writer goes on.
    child_writer
        .execute("INSERT INTO child VALUES (21, 1, NULL)")
        .unwrap();
    child_writer.execute("COMMIT").unwrap();
    assert_eq!(count(&db, "SELECT count(*) FROM parent WHERE id = 2"), 0);
    assert_eq!(orphans(&db), Vec::<i64>::new());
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
    // The DELETE is committing, so a first lock on parent 2 would fail now.
    parent_deleter.set_yield_injector(Some(FixedYieldInjector::new([
        CommitYieldPoint::CommitValidation.point(),
    ])));
    let mut delete_commit = parent_deleter.prepare("COMMIT").unwrap();
    assert!(matches!(delete_commit.step().unwrap(), StepResult::Yield));

    // The child writer has the lock on parent 2 already, so it runs no check
    // until it commits.
    child_writer
        .execute("INSERT INTO child VALUES (22, 2, NULL)")
        .unwrap();

    // The child writer is not committing, so the DELETE wins.
    step_until_done(&mut delete_commit).unwrap();
    drop(delete_commit);
    parent_deleter.set_yield_injector(None);
    assert_row_lock_conflict(child_writer.execute("COMMIT"));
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

#[test]
fn deferred_foreign_key_check_locks_the_parent_row() {
    for child_commits_first in [true, false] {
        let db = parents_and_children("DEFERRABLE INITIALLY DEFERRED");
        let child_writer = begin(&db);
        let parent_deleter = begin(&db);
        child_writer
            .execute("INSERT INTO child VALUES (20, 2, NULL)")
            .unwrap();
        parent_deleter
            .execute("DELETE FROM parent WHERE id = 2")
            .unwrap();

        assert_second_commit_conflicts(&child_writer, &parent_deleter, child_commits_first);
        assert_eq!(orphans(&db), Vec::<i64>::new());
    }
}

#[test]
fn set_default_action_locks_the_default_parent_row() {
    for action_commits_first in [true, false] {
        let db = MvccTestDbNoConn::new_with_random_db();
        let setup = connect(&db);
        setup
            .execute("CREATE TABLE parent(id INTEGER PRIMARY KEY, code TEXT UNIQUE, name TEXT)")
            .unwrap();
        setup
            .execute(
                "CREATE TABLE child(id INTEGER PRIMARY KEY, \
                 parent_id INTEGER DEFAULT 3 REFERENCES parent(id) ON DELETE SET DEFAULT, \
                 parent_code TEXT)",
            )
            .unwrap();
        setup
            .execute(
                "INSERT INTO parent VALUES (1, 'a', 'one'), (2, 'b', 'two'), (3, 'c', 'three')",
            )
            .unwrap();
        setup
            .execute("INSERT INTO child VALUES (10, 2, NULL)")
            .unwrap();

        let parent_deleter = begin(&db);
        let default_deleter = begin(&db);
        // The action moves child 10 to parent 3, the default parent.
        parent_deleter
            .execute("DELETE FROM parent WHERE id = 2")
            .unwrap();
        // Parent 3 has no child row in this snapshot.
        default_deleter
            .execute("DELETE FROM parent WHERE id = 3")
            .unwrap();

        assert_second_commit_conflicts(&parent_deleter, &default_deleter, action_commits_first);
        assert_eq!(orphans(&db), Vec::<i64>::new());
    }
}

#[test]
fn child_insert_of_a_trigger_locks_the_parent_row() {
    for child_commits_first in [true, false] {
        let db = parents_and_children("");
        let setup = connect(&db);
        setup
            .execute("CREATE TABLE request(id INTEGER PRIMARY KEY, parent_id INTEGER)")
            .unwrap();
        setup
            .execute(
                "CREATE TRIGGER request_child AFTER INSERT ON request BEGIN \
                 INSERT INTO child VALUES (new.id, new.parent_id, NULL); END",
            )
            .unwrap();

        let requester = begin(&db);
        let parent_deleter = begin(&db);
        // The trigger inserts child 20 of parent 2.
        requester
            .execute("INSERT INTO request VALUES (20, 2)")
            .unwrap();
        parent_deleter
            .execute("DELETE FROM parent WHERE id = 2")
            .unwrap();

        assert_second_commit_conflicts(&requester, &parent_deleter, child_commits_first);
        assert_eq!(orphans(&db), Vec::<i64>::new());
    }
}

#[test]
fn failed_statement_takes_back_the_locks_of_its_trigger() {
    let db = parents_and_children("");
    let setup = connect(&db);
    setup
        .execute("CREATE TABLE request(id INTEGER PRIMARY KEY, parent_id INTEGER)")
        .unwrap();
    // The first child row locks its parent row, and the second one has no
    // parent row.
    setup
        .execute(
            "CREATE TRIGGER request_children AFTER INSERT ON request BEGIN \
             INSERT INTO child VALUES (new.id, new.parent_id, NULL); \
             INSERT INTO child VALUES (new.id + 1, new.parent_id + 100, NULL); END",
        )
        .unwrap();

    let parent_deleter = begin(&db);
    let requester = begin(&db);
    // A write that stays, so that the commit of `requester` is not read-only
    // and keeps its locks.
    requester
        .execute("INSERT INTO child VALUES (30, 1, NULL)")
        .unwrap();
    assert!(requester
        .execute("INSERT INTO request VALUES (20, 2)")
        .is_err());
    requester.execute("COMMIT").unwrap();

    parent_deleter
        .execute("DELETE FROM parent WHERE id = 2")
        .unwrap();
    parent_deleter.execute("COMMIT").unwrap();
    assert_eq!(orphans(&db), Vec::<i64>::new());
    assert_eq!(count(&db, "SELECT count(*) FROM request"), 0);
}

#[test]
fn lock_by_a_nocase_key_conflicts_with_a_delete_of_the_parent_row() {
    for child_commits_first in [true, false] {
        let db = MvccTestDbNoConn::new_with_random_db();
        let setup = connect(&db);
        setup
            .execute("CREATE TABLE parent(id INTEGER PRIMARY KEY, code TEXT COLLATE NOCASE UNIQUE)")
            .unwrap();
        setup
            .execute(
                "CREATE TABLE child(id INTEGER PRIMARY KEY, parent_code TEXT REFERENCES parent(code))",
            )
            .unwrap();
        setup
            .execute("INSERT INTO parent VALUES (1, 'a'), (2, 'b')")
            .unwrap();

        let child_writer = begin(&db);
        let parent_deleter = begin(&db);
        // The key of the child row is equal to the key 'b' of parent 2 in the
        // collation of the parent key.
        child_writer
            .execute("INSERT INTO child VALUES (20, 'B')")
            .unwrap();
        parent_deleter
            .execute("DELETE FROM parent WHERE id = 2")
            .unwrap();

        assert_second_commit_conflicts(&child_writer, &parent_deleter, child_commits_first);
        assert_eq!(
            count(
                &db,
                "SELECT count(*) FROM child \
                 WHERE NOT EXISTS (SELECT 1 FROM parent WHERE code = child.parent_code)"
            ),
            0
        );
    }
}

#[test]
fn self_referencing_foreign_key_locks_the_parent_row() {
    for child_commits_first in [true, false] {
        let db = MvccTestDbNoConn::new_with_random_db();
        let setup = connect(&db);
        setup
            .execute("CREATE TABLE parent(id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id))")
            .unwrap();
        setup
            .execute("INSERT INTO parent VALUES (1, NULL), (2, NULL)")
            .unwrap();

        let child_writer = begin(&db);
        let parent_deleter = begin(&db);
        child_writer
            .execute("INSERT INTO parent VALUES (20, 2)")
            .unwrap();
        // A row that is its own parent row takes no lock.
        child_writer
            .execute("INSERT INTO parent VALUES (21, 21)")
            .unwrap();
        parent_deleter
            .execute("DELETE FROM parent WHERE id = 2")
            .unwrap();

        assert_second_commit_conflicts(&child_writer, &parent_deleter, child_commits_first);
        assert_eq!(
            count(
                &db,
                "SELECT count(*) FROM parent \
                 WHERE parent_id IS NOT NULL AND parent_id NOT IN (SELECT id FROM parent)"
            ),
            0
        );
    }
}

#[test]
fn parent_replace_conflicts_only_when_it_removes_the_locked_key() {
    // The REPLACE of the parent writer, the INSERT of the child writer, and
    // whether the two conflict.
    let cases = [
        // The new row has the rowid and the code of the old row.
        (
            "INSERT OR REPLACE INTO parent VALUES (2, 'b', 'zwei')",
            "INSERT INTO child VALUES (20, 2, 'b')",
            false,
        ),
        // The new row takes the code of parent 2 with another rowid, so the
        // entry of parent 2 in the index of `code` goes.
        (
            "INSERT OR REPLACE INTO parent VALUES (7, 'b', 'sieben')",
            "INSERT INTO child VALUES (20, NULL, 'b')",
            true,
        ),
    ];
    for (replace, child_insert, conflicts) in cases {
        for child_commits_first in [true, false] {
            let db = parents_and_children("");
            let child_writer = begin(&db);
            let parent_writer = begin(&db);
            child_writer.execute(child_insert).unwrap();
            parent_writer.execute(replace).unwrap();

            if conflicts {
                assert_second_commit_conflicts(&child_writer, &parent_writer, child_commits_first);
            } else {
                child_writer.execute("COMMIT").unwrap();
                parent_writer.execute("COMMIT").unwrap();
            }
            assert_eq!(orphans(&db), Vec::<i64>::new(), "{replace}");
        }
    }
}

#[test]
fn cascade_from_a_grandparent_conflicts_with_a_child_insert() {
    for child_commits_first in [true, false] {
        let db = MvccTestDbNoConn::new_with_random_db();
        let setup = connect(&db);
        setup
            .execute("CREATE TABLE grandparent(id INTEGER PRIMARY KEY)")
            .unwrap();
        setup
            .execute(
                "CREATE TABLE parent(id INTEGER PRIMARY KEY, code TEXT UNIQUE, \
                 grandparent_id INTEGER REFERENCES grandparent(id) ON DELETE CASCADE)",
            )
            .unwrap();
        setup
            .execute(
                "CREATE TABLE child(id INTEGER PRIMARY KEY, \
                 parent_id INTEGER REFERENCES parent(id) ON DELETE CASCADE, parent_code TEXT)",
            )
            .unwrap();
        setup.execute("INSERT INTO grandparent VALUES (1)").unwrap();
        setup
            .execute("INSERT INTO parent VALUES (2, 'b', 1)")
            .unwrap();

        let child_writer = begin(&db);
        let grandparent_deleter = begin(&db);
        child_writer
            .execute("INSERT INTO child VALUES (20, 2, NULL)")
            .unwrap();
        // The cascade deletes parent 2. It does not see child 20.
        grandparent_deleter
            .execute("DELETE FROM grandparent WHERE id = 1")
            .unwrap();

        assert_second_commit_conflicts(&child_writer, &grandparent_deleter, child_commits_first);
        assert_eq!(orphans(&db), Vec::<i64>::new());
    }
}

#[test]
fn passive_checkpoint_between_the_commits_keeps_the_conflict() {
    for child_commits_first in [true, false] {
        let db = MvccTestDbNoConn::new_with_random_db_passive();
        create_parents_and_children(&connect(&db), "");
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
        // The checkpoint writes the rows of the first transaction to the
        // B-tree. The second transaction still needs the lock or the version
        // of the first one.
        connect(&db)
            .execute("PRAGMA wal_checkpoint(PASSIVE)")
            .unwrap();
        assert_row_lock_conflict(second.execute("COMMIT"));
        assert_eq!(
            orphans(&db),
            Vec::<i64>::new(),
            "child commits first: {child_commits_first}"
        );
    }
}

#[test]
fn check_that_reads_a_parent_delete_that_fails_on_a_lock_fails_too() {
    for check_in_transaction in [true, false] {
        let db = parents_and_children("");
        let parent_deleter = begin(&db);
        connect(&db)
            .execute("INSERT INTO child VALUES (20, 2, NULL)")
            .unwrap();
        parent_deleter
            .execute("DELETE FROM parent WHERE id = 2")
            .unwrap();
        // The DELETE gets its commit timestamp and stops before its checks.
        parent_deleter.set_yield_injector(Some(FixedYieldInjector::new([
            CommitYieldPoint::CommitValidation.point(),
        ])));
        let mut delete_commit = parent_deleter.prepare("COMMIT").unwrap();
        assert!(matches!(delete_commit.step().unwrap(), StepResult::Yield));

        // A check that begins now reads the DELETE before it is committed, so
        // it finds child 20 without a parent row.
        let checker = connect(&db);
        if check_in_transaction {
            checker.execute("BEGIN CONCURRENT").unwrap();
        }
        let mut check = checker
            .prepare("SELECT id FROM child WHERE parent_id NOT IN (SELECT id FROM parent)")
            .unwrap();
        let mut found = Vec::new();
        let stopped_at = loop {
            match check.step().unwrap() {
                StepResult::Row => {
                    let row = check.row().unwrap();
                    found.push(row.get_values().next().unwrap().as_int().unwrap());
                }
                other => break other,
            }
        };
        assert_eq!(
            found,
            vec![20],
            "check in transaction: {check_in_transaction}"
        );

        // The DELETE fails on the row lock of child 20, so the check read
        // rows that were never committed.
        assert_row_lock_conflict(step_until_done(&mut delete_commit));
        drop(delete_commit);
        parent_deleter.set_yield_injector(None);

        // The transaction of the check cannot commit. A check that is its own
        // statement waited for the DELETE before it could end.
        let check_end = if check_in_transaction {
            assert!(matches!(stopped_at, StepResult::Done));
            drop(check);
            checker.execute("COMMIT")
        } else {
            assert!(matches!(stopped_at, StepResult::Yield | StepResult::IO));
            step_until_done(&mut check)
        };
        assert!(
            matches!(check_end, Err(LimboError::CommitDependencyAborted)),
            "check in transaction: {check_in_transaction}: {check_end:?}"
        );
        assert_eq!(orphans(&db), Vec::<i64>::new());
    }
}

#[test]
fn lock_of_a_committed_child_insert_stays_after_the_child_row_is_deleted() {
    let db = parents_and_children("");
    let parent_deleter = begin(&db);
    let child_writer = connect(&db);
    child_writer
        .execute("INSERT INTO child VALUES (20, 2, NULL)")
        .unwrap();
    child_writer
        .execute("DELETE FROM child WHERE id = 20")
        .unwrap();

    // Parent 2 has no child row anymore. The lock stays until every
    // transaction that began before the insert has ended, so this delete
    // fails without need.
    parent_deleter
        .execute("DELETE FROM parent WHERE id = 2")
        .unwrap();
    assert_row_lock_conflict(parent_deleter.execute("COMMIT"));
    assert_eq!(count(&db, "SELECT count(*) FROM parent WHERE id = 2"), 1);

    // A transaction that begins now does not see the lock.
    connect(&db)
        .execute("DELETE FROM parent WHERE id = 2")
        .unwrap();
    assert_eq!(count(&db, "SELECT count(*) FROM parent WHERE id = 2"), 0);
}

/// How [`commit_with_more_locks_than_one_step_moves_keeps_all_of_them`] ends
/// the COMMIT.
#[derive(Clone, Copy, Debug)]
enum CommitEnd {
    Finish,
    /// The statement is dropped at the first step that stops after the
    /// transaction is committed.
    Drop,
}

#[test]
fn commit_with_more_locks_than_one_step_moves_keeps_all_of_them() {
    // One step of COMMIT rewrites `MVCC_COMMIT_BATCH_SIZE` (1,024) rows, or it
    // moves that many locks to the commit timestamp, the last ones first. It
    // moves the locks after it has rewritten all rows.
    //
    // The number of child rows, and whether a child row also references its
    // parent row by `code`, which takes a second lock.
    let cases = [
        // More rows than one step rewrites, so a dropped COMMIT stops before
        // it moved a lock.
        (1_500, false),
        // Fewer rows than one step rewrites, and 1,200 locks, so a dropped
        // COMMIT stops after it moved the last 1,024 locks.
        (600, true),
    ];
    const FIRST_PARENT: i64 = 3;
    for (children, references_code) in cases {
        for commit_end in [CommitEnd::Finish, CommitEnd::Drop] {
            let case = format!("{children} child rows, {commit_end:?}");
            let last_parent = FIRST_PARENT + children - 1;
            let db = parents_and_children("");
            let setup = connect(&db);
            setup.execute("BEGIN CONCURRENT").unwrap();
            for parent in FIRST_PARENT..=last_parent {
                setup
                    .execute(format!(
                        "INSERT INTO parent VALUES ({parent}, 'code {parent}', NULL)"
                    ))
                    .unwrap();
            }
            setup.execute("COMMIT").unwrap();

            let deleter_of_first = begin(&db);
            let deleter_of_last = begin(&db);
            let child_writer = begin(&db);
            for parent in FIRST_PARENT..=last_parent {
                let parent_code = if references_code {
                    format!("'code {parent}'")
                } else {
                    "NULL".to_string()
                };
                child_writer
                    .execute(format!(
                        "INSERT INTO child VALUES ({}, {parent}, {parent_code})",
                        parent + 100_000
                    ))
                    .unwrap();
            }
            let child_tx = child_writer.get_mv_tx().unwrap().0;
            let mut commit = child_writer.prepare("COMMIT").unwrap();
            match commit_end {
                CommitEnd::Finish => step_until_done(&mut commit).unwrap(),
                CommitEnd::Drop => {
                    step_commit_until_state(&mut commit, &db.get_mvcc_store(), child_tx, |state| {
                        matches!(state, TransactionState::Committed(_))
                    });
                }
            }
            drop(commit);

            for (deleter, parent) in [
                (deleter_of_first, FIRST_PARENT),
                (deleter_of_last, last_parent),
            ] {
                deleter
                    .execute(format!("DELETE FROM parent WHERE id = {parent}"))
                    .unwrap();
                let commit = deleter.execute("COMMIT");
                assert!(
                    matches!(commit, Err(LimboError::RowLockConflict)),
                    "{case}: the delete of parent {parent} must fail, got {commit:?}"
                );
            }
            assert_eq!(orphans(&db), Vec::<i64>::new(), "{case}");
            assert_eq!(
                count(&db, "SELECT count(*) FROM child WHERE id > 100000"),
                children,
                "{case}"
            );
        }
    }
}

/// Commits the transaction that locked a row and the transaction that removed
/// the row, `locker` first if `locker_commits_first`. The second commit must
/// fail with a row lock conflict.
fn assert_second_commit_conflicts(
    locker: &Arc<Connection>,
    remover: &Arc<Connection>,
    locker_commits_first: bool,
) {
    let (first, second) = if locker_commits_first {
        (locker, remover)
    } else {
        (remover, locker)
    };
    first.execute("COMMIT").unwrap();
    let second_commit = second.execute("COMMIT");
    assert!(
        matches!(second_commit, Err(LimboError::RowLockConflict)),
        "locker commits first: {locker_commits_first}: expected RowLockConflict, got {second_commit:?}"
    );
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

/// A database with parents 1 and 2, and child 10 of parent 1. `options` is
/// the rest of the foreign key of `child.parent_id`, for example
/// `ON DELETE CASCADE`.
fn parents_and_children(options: &str) -> MvccTestDbNoConn {
    let db = MvccTestDbNoConn::new_with_random_db();
    create_parents_and_children(&connect(&db), options);
    db
}

fn create_parents_and_children(conn: &Arc<Connection>, options: &str) {
    conn.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY, code TEXT UNIQUE, name TEXT)")
        .unwrap();
    conn.execute(format!(
        "CREATE TABLE child(id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id) {options}, \
         parent_code TEXT REFERENCES parent(code))"
    ))
    .unwrap();
    conn.execute("INSERT INTO parent VALUES (1, 'a', 'one'), (2, 'b', 'two')")
        .unwrap();
    conn.execute("INSERT INTO child VALUES (10, 1, 'a')")
        .unwrap();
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

fn connect(db: &MvccTestDbNoConn) -> Arc<Connection> {
    let conn = db.connect();
    conn.execute("PRAGMA foreign_keys = ON").unwrap();
    conn
}
