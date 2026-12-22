//! The COMMIT check of the reads of foreign key checks in `BEGIN CONCURRENT`
//! transactions.
//!
//! A foreign key check reads the parent or the child rows at statement time, in
//! the snapshot of its transaction. A transaction that writes checks at COMMIT
//! each key range that its foreign key checks read. When another transaction
//! changed a range after the snapshot and before the end_ts of the checking
//! transaction, COMMIT fails with `ReadWriteConflict` and rolls the transaction
//! back.

use super::checkpoint::FixedYieldInjector;
use super::test_db::MvccTestDbNoConn;
use super::transactions::step_until_done;
use crate::common::rng_from_time_or_env;
use rand::Rng;
use std::sync::Arc;
use turso_core::mvcc::database::{CommitYieldPoint, TransactionState};
use turso_core::mvcc::yield_hooks::YieldPointMarker;
use turso_core::{Connection, ConstraintKind, LimboError, StepResult};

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

/// The schema of the foreign key tests: parent `p` with row 1, child `c` with
/// an index on its foreign key column. `on_delete` is the action of the foreign
/// key.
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

/// What this test checks: A child insert fails at COMMIT when a parent delete
/// with a lower end_ts is still Preparing, and the parent delete then commits.
/// Why this matters: The parent delete has the lower end_ts, so it is first in
/// the commit order before its COMMIT ends. If the check skipped it, both
/// commit and the child row is an orphan.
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

/// What this test checks: A parent delete fails at COMMIT when a child insert
/// with a lower end_ts is still Preparing, and the child insert then commits.
/// Why this matters: If the check skipped the Preparing child insert, both
/// commit and the child row is an orphan.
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

/// Runs `preparing` and `other` in two `BEGIN CONCURRENT` transactions of the
/// schema of `fk_setup`. The COMMIT of `preparing` stops when it is Preparing,
/// before it checks its reads. Then the COMMIT of `other` fails with
/// `ReadWriteConflict`, and the COMMIT of `preparing` ends.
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

/// What this test checks: A child insert fails at COMMIT when its parent was
/// deleted after the snapshot and a Preparing writer inserts the parent again,
/// and that writer then aborts. Why this matters: The parent exists at the end
/// of the window only if the Preparing writer commits. If the check took that
/// as given, both would commit, the writer would abort, and the child row would
/// be an orphan.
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

/// What this test checks: A parent delete fails at COMMIT when a child of the
/// parent was inserted after the snapshot and a Preparing writer deletes the
/// child, and that writer then aborts. Why this matters: The child is gone at
/// the end of the window only if the Preparing writer commits. If the check
/// took that as given, the child row would be an orphan.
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

/// Runs the schema of `fk_setup` with a second parent, 2. The checker runs
/// `checked` in `BEGIN CONCURRENT`. Then a writer runs `changed` in `BEGIN
/// CONCURRENT` and commits. Then a third writer runs `hides` in `BEGIN
/// CONCURRENT`, which puts back the key that `changed` changed, and inserts a
/// child of parent 2. Then an autocommit statement deletes parent 2. The COMMIT
/// of the third writer stops when it is Preparing, the COMMIT of the checker
/// fails with `ReadWriteConflict`, and then the COMMIT of the third writer
/// fails too.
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

/// What this test checks: The COMMIT check of a child insert walks no version
/// chain when no writer changed the parent table after the snapshot, and walks
/// the chain of the parent key when a writer did. Why this matters: Without the
/// skip, the cost of COMMIT grows with the number of versions that unrelated
/// transactions write.
#[cfg(debug_assertions)]
#[test]
fn fk_check_walks_only_changed_tables() {
    let db = fk_setup("");
    let child = fk_connect(&db, true);
    let writer = fk_connect(&db, true);
    writer.execute("CREATE TABLE other(x)").unwrap();
    // A walk of the whole parent table, not only of the key, would walk two
    // chains.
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

/// What this test checks: Random interleavings of child and parent writes in
/// concurrent `BEGIN CONCURRENT` transactions, with foreign keys on, never
/// commit a child row whose parent does not exist. Each case picks the delete
/// and update actions, whether the key is deferred, whether the parent key is
/// the rowid or a UNIQUE column, and whether the child has an index on its key.
/// Some writers are not concurrent, some statements are undone by a savepoint,
/// and checkpoints move rows to the B-tree. Set `SEED` to replay a run. Why
/// this matters: A foreign key check reads the snapshot, so without the COMMIT
/// check two transactions can each pass their check and leave an orphan.
#[test]
fn fk_fuzz_concurrent_writes_leave_no_orphan() {
    const CASES: usize = 20;
    const STEPS: usize = 200;
    const CONNECTIONS: usize = 3;
    const PARENTS: i64 = 4;
    const CHILDREN: i64 = 12;
    const ACTIONS: [&str; 3] = ["NO ACTION", "CASCADE", "SET NULL"];

    let (mut rng, seed) = rng_from_time_or_env();
    println!("seed: {seed}");
    let mut read_write_conflicts = 0;

    for case in 0..CASES {
        let on_delete = ACTIONS[rng.random_range(0..ACTIONS.len())];
        let on_update = ACTIONS[rng.random_range(0..ACTIONS.len())];
        let deferred = rng.random_bool(0.3);
        let key = if rng.random_bool(0.5) { "id" } else { "k" };
        let db = MvccTestDbNoConn::new_with_random_db();
        let setup = db.connect();
        setup
            .execute("CREATE TABLE p(id INTEGER PRIMARY KEY, k INTEGER UNIQUE, v INTEGER)")
            .unwrap();
        setup
            .execute(format!(
                "CREATE TABLE c(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p({key}) \
                 ON DELETE {on_delete} ON UPDATE {on_update} {})",
                if deferred {
                    "DEFERRABLE INITIALLY DEFERRED"
                } else {
                    ""
                }
            ))
            .unwrap();

        if rng.random_bool(0.5) {
            setup.execute("CREATE INDEX c_pid ON c(pid)").unwrap();
        }

        for value in 1..=PARENTS {
            setup
                .execute(format!("INSERT INTO p({key}) VALUES ({value})"))
                .unwrap();
        }

        // A later checkpoint is often busy, so half of the cases start in the
        // B-tree.
        if rng.random_bool(0.5) {
            setup.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        }

        let observer = db.connect();
        let conns: Vec<_> = (0..CONNECTIONS).map(|_| fk_connect(&db, true)).collect();

        for step in 0..STEPS {
            let conn = &conns[rng.random_range(0..CONNECTIONS)];
            let parent = rng.random_range(1..=PARENTS + 1);
            let child = rng.random_range(1..=CHILDREN);
            let write = match rng.random_range(0..11) {
                0..=2 => format!("INSERT INTO c VALUES ({child}, {parent})"),
                3 => format!("UPDATE c SET pid = {parent} WHERE id = {child}"),
                4 => format!("DELETE FROM c WHERE id = {child}"),
                5 | 6 => format!("DELETE FROM p WHERE {key} = {parent}"),
                7 => {
                    let new_value = rng.random_range(1..=PARENTS + 1);
                    format!("UPDATE p SET {key} = {new_value} WHERE {key} = {parent}")
                }
                8 => format!("INSERT INTO p({key}) VALUES ({parent})"),
                9 => format!("REPLACE INTO p({key}) VALUES ({parent})"),
                _ => format!(
                    "INSERT INTO p({key}) VALUES ({parent}) ON CONFLICT({key}) DO UPDATE SET v = 1"
                ),
            };
            let statements: Vec<&str> = if conn.get_auto_commit() {
                match rng.random_range(0..20) {
                    0 => vec!["BEGIN IMMEDIATE"],
                    1 => vec![&write],
                    2 | 3 => vec!["PRAGMA wal_checkpoint(TRUNCATE)"],
                    _ => vec!["BEGIN CONCURRENT"],
                }
            } else {
                match rng.random_range(0..13) {
                    0 | 1 => vec!["COMMIT"],
                    2 => vec!["ROLLBACK"],
                    3 => vec!["SAVEPOINT s", &write, "ROLLBACK TO s", "RELEASE s"],
                    _ => vec![&write],
                }
            };
            let is_open = !conn.get_auto_commit();

            for sql in statements {
                let conflict = run_fuzz_statement(conn, sql, deferred, seed, case, step);
                read_write_conflicts += usize::from(conflict);

                if is_open && conn.get_auto_commit() {
                    break;
                }
            }

            if conn.get_auto_commit() {
                assert_no_orphans(&observer, key, seed, case, step);
            }
        }

        for conn in &conns {
            if !conn.get_auto_commit() {
                run_fuzz_statement(conn, "COMMIT", deferred, seed, case, STEPS);

                if !conn.get_auto_commit() {
                    conn.execute("ROLLBACK").unwrap();
                }
            }
        }

        assert_no_orphans(&observer, key, seed, case, STEPS);
    }

    assert!(
        read_write_conflicts > 0,
        "seed {seed}: no COMMIT failed its check, so the run did not test it"
    );
}

/// Runs `sql` and accepts the errors that a concurrent foreign key workload
/// expects. A conflict rolls the transaction back. A statement can fail a
/// constraint. COMMIT can fail a foreign key only when the key is `deferred`,
/// and then the transaction stays open. A checkpoint or a writer that is not
/// concurrent can be busy. Returns whether `sql` failed with a read-write
/// conflict.
fn run_fuzz_statement(
    conn: &Arc<Connection>,
    sql: &str,
    deferred: bool,
    seed: u64,
    case: usize,
    step: usize,
) -> bool {
    let at = format!("seed {seed} case {case} step {step}: {sql}");

    match conn.execute(sql) {
        Ok(_) => {}
        Err(e @ (LimboError::ReadWriteConflict | LimboError::WriteWriteConflict)) => {
            assert!(
                conn.get_auto_commit(),
                "{at}: a conflict must end the transaction"
            );
            return matches!(e, LimboError::ReadWriteConflict);
        }
        Err(LimboError::Busy) if conn.get_auto_commit() => {}
        Err(e) if sql == "COMMIT" => {
            assert!(
                deferred && is_foreign_key_failure(&e),
                "{at}: unexpected COMMIT error {e:?}"
            );
            assert!(
                !conn.get_auto_commit(),
                "{at}: a deferred key failure keeps the transaction"
            );
        }
        Err(
            LimboError::Constraint(_)
            | LimboError::ForeignKeyConstraint(_)
            | LimboError::ConstraintViolation(_),
        ) => {}
        Err(e) => panic!("{at}: {e:?}"),
    }

    false
}

/// Whether `e` is a failed foreign key.
fn is_foreign_key_failure(e: &LimboError) -> bool {
    match e {
        LimboError::ForeignKeyConstraint(_) => true,
        LimboError::ConstraintViolation(violation) => violation.kind == ConstraintKind::ForeignKey,
        _ => false,
    }
}

/// Asserts that each child row with a parent key has a parent with column `key`
/// equal to it.
fn assert_no_orphans(observer: &Arc<Connection>, key: &str, seed: u64, case: usize, step: usize) {
    let orphans = ints(
        observer,
        &format!(
            "SELECT id FROM c WHERE pid IS NOT NULL \
             AND NOT EXISTS (SELECT 1 FROM p WHERE p.{key} = c.pid)"
        ),
    );
    assert!(
        orphans.is_empty(),
        "seed {seed} case {case} step {step}: orphan children {orphans:?}"
    );
}

// The tests below use a parent table with a rowid key and a UNIQUE key, and a
// child table with one foreign key to each. They run with and without an index
// on the foreign key columns of the child table.

/// Whether the child table has an index on each of its foreign key columns.
/// Without one, a check of the children of a parent row scans the child table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChildIndexes {
    Yes,
    No,
}

const WITH_AND_WITHOUT_CHILD_INDEXES: [ChildIndexes; 2] = [ChildIndexes::Yes, ChildIndexes::No];

#[test]
fn child_insert_fails_at_commit_when_a_concurrent_transaction_deleted_the_parent() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        let db = parents_and_children("", child_indexes);
        let child_writer = begin(&db);
        connect(&db)
            .execute("DELETE FROM parent WHERE id = 2")
            .unwrap();

        // The snapshot of the child writer still has parent 2.
        child_writer
            .execute("INSERT INTO child VALUES (20, 2, NULL)")
            .unwrap();
        assert_conflict(child_writer.execute("COMMIT"), child_indexes);
        assert_eq!(orphans(&db), Vec::<i64>::new());
    }
}

#[test]
fn parent_delete_fails_at_commit_when_a_concurrent_transaction_inserted_a_child() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        let db = parents_and_children("", child_indexes);
        let parent_deleter = begin(&db);
        connect(&db)
            .execute("INSERT INTO child VALUES (20, 2, NULL)")
            .unwrap();

        // The snapshot of the parent deleter has no child of parent 2.
        parent_deleter
            .execute("DELETE FROM parent WHERE id = 2")
            .unwrap();
        assert_conflict(parent_deleter.execute("COMMIT"), child_indexes);
        assert_eq!(orphans(&db), Vec::<i64>::new());
        assert_eq!(count(&db, "SELECT count(*) FROM parent WHERE id = 2"), 1);
    }
}

#[test]
fn second_commit_fails_when_both_transactions_are_open() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        for child_commits_first in [true, false] {
            let db = parents_and_children("", child_indexes);
            let child_writer = begin(&db);
            let parent_deleter = begin(&db);
            child_writer
                .execute("INSERT INTO child VALUES (20, 2, NULL)")
                .unwrap();
            parent_deleter
                .execute("DELETE FROM parent WHERE id = 2")
                .unwrap();

            assert_second_commit_conflicts(&child_writer, &parent_deleter, child_commits_first);
            assert_eq!(
                orphans(&db),
                Vec::<i64>::new(),
                "{child_indexes:?}, child commits first: {child_commits_first}"
            );
        }
    }
}

#[test]
fn cascading_delete_of_every_parent_fails_when_a_concurrent_transaction_inserted_a_child() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        let db = parents_and_children("ON DELETE CASCADE", child_indexes);
        let parent_deleter = begin(&db);
        connect(&db)
            .execute("INSERT INTO child VALUES (20, 2, NULL)")
            .unwrap();

        // Neither statement sees child 20, so without the check it would stay.
        parent_deleter.execute("DELETE FROM child").unwrap();
        parent_deleter.execute("DELETE FROM parent").unwrap();
        assert_conflict(parent_deleter.execute("COMMIT"), child_indexes);
        assert_eq!(orphans(&db), Vec::<i64>::new());
        assert_eq!(count(&db, "SELECT count(*) FROM child WHERE id = 20"), 1);
    }
}

#[test]
fn parent_key_change_fails_when_a_concurrent_transaction_inserted_a_child() {
    // The change of the parent key, and the child row of the old key.
    let cases = [
        ("UPDATE parent SET id = 3 WHERE id = 2", "(20, 2, NULL)"),
        (
            "UPDATE parent SET code = 'c' WHERE id = 2",
            "(20, NULL, 'b')",
        ),
    ];

    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        for (key_change, child) in cases {
            let db = parents_and_children("", child_indexes);
            let key_changer = begin(&db);
            connect(&db)
                .execute(format!("INSERT INTO child VALUES {child}"))
                .unwrap();

            key_changer.execute(key_change).unwrap();
            assert_conflict(key_changer.execute("COMMIT"), child_indexes);
            assert_eq!(orphans(&db), Vec::<i64>::new(), "{key_change}");
        }
    }
}

#[test]
fn child_key_change_fails_when_a_concurrent_transaction_deleted_the_new_parent() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        let db = parents_and_children("", child_indexes);
        let child_writer = begin(&db);
        let parent_deleter = begin(&db);
        child_writer
            .execute("UPDATE child SET parent_id = 2 WHERE id = 10")
            .unwrap();
        parent_deleter
            .execute("DELETE FROM parent WHERE id = 2")
            .unwrap();

        parent_deleter.execute("COMMIT").unwrap();
        assert_conflict(child_writer.execute("COMMIT"), child_indexes);
        assert_eq!(orphans(&db), Vec::<i64>::new());
    }
}

#[test]
fn child_insert_by_unique_key_fails_when_a_concurrent_transaction_deleted_the_parent() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        let db = parents_and_children("", child_indexes);
        let child_writer = begin(&db);
        connect(&db)
            .execute("DELETE FROM parent WHERE id = 2")
            .unwrap();

        child_writer
            .execute("INSERT INTO child VALUES (20, NULL, 'b')")
            .unwrap();
        assert_conflict(child_writer.execute("COMMIT"), child_indexes);
        assert_eq!(orphans(&db), Vec::<i64>::new());
    }
}

#[test]
fn parent_update_that_keeps_the_key_does_not_conflict_with_a_child_insert() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        for child_commits_first in [true, false] {
            let db = parents_and_children("", child_indexes);
            let child_writer = begin(&db);
            let parent_updater = begin(&db);
            child_writer
                .execute("INSERT INTO child VALUES (20, 2, 'b')")
                .unwrap();
            parent_updater
                .execute("UPDATE parent SET name = 'zwei' WHERE id = 2")
                .unwrap();

            let (first, second) = if child_commits_first {
                (&child_writer, &parent_updater)
            } else {
                (&parent_updater, &child_writer)
            };
            first.execute("COMMIT").unwrap();
            second.execute("COMMIT").unwrap();
            assert_eq!(count(&db, "SELECT count(*) FROM child WHERE id = 20"), 1);
            assert_eq!(
                count(&db, "SELECT count(*) FROM parent WHERE name = 'zwei'"),
                1
            );
        }
    }
}

#[test]
fn child_inserts_of_the_same_parent_do_not_conflict() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        let db = parents_and_children("", child_indexes);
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
}

#[test]
fn write_of_a_parent_that_the_child_writer_wrote_too_is_a_write_write_conflict() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        let db = parents_and_children("", child_indexes);
        let parent_deleter = begin(&db);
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
}

#[test]
fn rolled_back_child_insert_does_not_fail_a_parent_delete() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        let db = parents_and_children("", child_indexes);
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
}

#[test]
fn failed_child_insert_statement_does_not_fail_a_parent_delete() {
    for failing_insert in [
        // The second row fails the primary key, so the statement takes back the
        // first row, a child of parent 2.
        "INSERT INTO child VALUES (20, 2, NULL), (10, 1, NULL)",
        // The check of `parent_id` finds parent 2, and then the check of
        // `parent_code` finds no parent.
        "INSERT INTO child VALUES (20, 2, 'no parent has this code')",
    ] {
        // Without an index on the foreign key columns of the child table, the
        // DELETE reads the whole child table, and child 30 is a change of it.
        let db = parents_and_children("", ChildIndexes::Yes);
        let parent_deleter = begin(&db);
        let child_writer = begin(&db);
        // A write that stays, so that the COMMIT of `child_writer` is not
        // read-only.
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
fn parent_delete_after_the_child_commit_fails_the_foreign_key_itself() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        let db = parents_and_children("", child_indexes);
        connect(&db)
            .execute("INSERT INTO child VALUES (20, 2, NULL)")
            .unwrap();

        // A transaction that began after the child commit sees the child, so it
        // gets the foreign key error and not a conflict.
        let result = connect(&db).execute("DELETE FROM parent WHERE id = 2");
        assert!(is_foreign_key_failure_result(&result), "{result:?}");
        let conn = connect(&db);
        conn.execute("DELETE FROM child WHERE id = 20").unwrap();
        conn.execute("DELETE FROM parent WHERE id = 2").unwrap();
    }
}

#[test]
fn rows_in_the_btree_conflict_like_rows_in_memory() {
    // A child row of the rowid key, then one of the unique key alone, so that
    // each kind of key is the only one that can find the conflict.
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        for (child_of_deleted_parent, child_of_kept_parent) in [
            ("(20, 2, NULL)", "(21, 1, NULL)"),
            ("(20, NULL, 'b')", "(21, NULL, 'a')"),
        ] {
            let db = parents_and_children("", child_indexes);
            connect(&db)
                .execute("PRAGMA wal_checkpoint(TRUNCATE)")
                .unwrap();

            let child_writer = begin(&db);
            connect(&db)
                .execute("DELETE FROM parent WHERE id = 2")
                .unwrap();
            child_writer
                .execute(format!(
                    "INSERT INTO child VALUES {child_of_deleted_parent}"
                ))
                .unwrap();
            assert_conflict(child_writer.execute("COMMIT"), child_indexes);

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
            assert_conflict(parent_deleter.execute("COMMIT"), child_indexes);
            assert_eq!(
                orphans(&db),
                Vec::<i64>::new(),
                "{child_indexes:?}, child of the kept parent: {child_of_kept_parent}"
            );
        }
    }
}

#[test]
fn cascading_parent_delete_after_a_preparing_child_insert_commits_without_conflict() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        let db = parents_and_children("ON DELETE CASCADE", child_indexes);
        let child_writer = begin(&db);
        child_writer
            .execute("INSERT INTO child VALUES (20, 2, NULL)")
            .unwrap();

        // The child writer gets its commit timestamp and stops before its
        // checks.
        child_writer.set_yield_injector(Some(FixedYieldInjector::new([
            CommitYieldPoint::CommitValidation.point(),
        ])));
        let mut child_commit = child_writer.prepare("COMMIT").unwrap();
        assert!(matches!(child_commit.step().unwrap(), StepResult::Yield));

        // A deleter that begins after the commit timestamp of the child writer
        // reads child 20 before it is committed, deletes it too, and depends on
        // the commit of the child writer. Its check must not report a conflict
        // with that insert.
        let parent_deleter = begin(&db);
        parent_deleter
            .execute("DELETE FROM parent WHERE id = 2")
            .unwrap();
        let mut parent_commit = parent_deleter.prepare("COMMIT").unwrap();
        let step = parent_commit.step();
        assert!(
            matches!(step, Ok(StepResult::Yield)),
            "{child_indexes:?}: the parent deleter must wait for the child writer, got {step:?}"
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
}

#[test]
fn conflict_at_commit_rolls_back_the_transaction() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        let db = parents_and_children("", child_indexes);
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

        assert_conflict(parent_deleter.execute("COMMIT"), child_indexes);

        assert!(parent_deleter.get_auto_commit());
        assert_eq!(
            count(&db, "SELECT count(*) FROM parent WHERE name = 'kept?'"),
            0
        );
    }
}

#[test]
fn child_insert_after_an_open_parent_delete_leaves_the_commits_to_decide() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        for child_commits_first in [true, false] {
            let db = parents_and_children("ON DELETE CASCADE", child_indexes);
            let parent_deleter = begin(&db);
            parent_deleter
                .execute("DELETE FROM parent WHERE id = 2")
                .unwrap();

            // A transaction that begins after the DELETE still sees parent 2.
            let child_writer = begin(&db);
            child_writer
                .execute("INSERT INTO child VALUES (20, 2, NULL)")
                .unwrap();

            assert_second_commit_conflicts(&child_writer, &parent_deleter, child_commits_first);
            assert_eq!(orphans(&db), Vec::<i64>::new());
        }
    }
}

#[test]
fn child_insert_commits_after_the_open_parent_delete_rolled_back() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        let db = parents_and_children("", child_indexes);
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
}

#[test]
fn child_insert_while_a_parent_delete_is_committing_fails_at_its_commit() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        let db = parents_and_children("", child_indexes);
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
        child_writer
            .execute("INSERT INTO child VALUES (20, 2, NULL)")
            .unwrap();

        step_until_done(&mut delete_commit).unwrap();
        drop(delete_commit);
        parent_deleter.set_yield_injector(None);

        assert_conflict(child_writer.execute("COMMIT"), child_indexes);
        assert_eq!(count(&db, "SELECT count(*) FROM parent WHERE id = 2"), 0);
        assert_eq!(orphans(&db), Vec::<i64>::new());
    }
}

#[test]
fn child_insert_conflicts_only_when_the_parent_key_is_gone_at_its_commit() {
    const RENAME: &str = "UPDATE parent SET name = name || '!' WHERE id = 2";
    const DELETE: &str = "DELETE FROM parent WHERE id = 2";
    const INSERT: &str = "INSERT INTO parent VALUES (2, 'b', 'again')";
    const UPSERT: &str =
        "INSERT INTO parent VALUES (2, 'b', 'again') ON CONFLICT(id) DO UPDATE SET name = 'again'";
    // The statements that another connection runs after the child writer took
    // its snapshot, and whether parent 2 is gone after them.
    let cases: &[(&[&str], bool)] = &[
        (&[RENAME, RENAME, RENAME], false),
        (&[RENAME, DELETE], true),
        (&[DELETE, INSERT], false),
        (&[DELETE, INSERT, RENAME], false),
        (&["BEGIN CONCURRENT", RENAME, RENAME, "COMMIT"], false),
        (
            &["BEGIN CONCURRENT", RENAME, RENAME, DELETE, "COMMIT"],
            true,
        ),
        (&["BEGIN CONCURRENT", DELETE, INSERT, "COMMIT"], false),
        (&[DELETE, INSERT, DELETE], true),
        (&[UPSERT], false),
        (&[UPSERT, RENAME], false),
        (&[UPSERT, DELETE], true),
        (&["BEGIN CONCURRENT", UPSERT, DELETE, "COMMIT"], true),
    ];

    // A checkpoint moves parent 2 to the B-tree, so that no version in memory
    // has it.
    for checkpointed in [false, true] {
        for &(parent_writes, gone) in cases {
            let db = parents_and_children("", ChildIndexes::Yes);

            if checkpointed {
                connect(&db)
                    .execute("PRAGMA wal_checkpoint(TRUNCATE)")
                    .unwrap();
            }

            let child_writer = begin(&db);
            let parent_writer = connect(&db);

            for statement in parent_writes {
                parent_writer.execute(statement).unwrap();
            }

            child_writer
                .execute("INSERT INTO child VALUES (20, 2, 'b')")
                .unwrap();
            let committed = child_writer.execute("COMMIT");

            if gone {
                assert!(
                    matches!(committed, Err(LimboError::ReadWriteConflict)),
                    "checkpointed {checkpointed}, {parent_writes:?}: expected \
                     ReadWriteConflict, got {committed:?}"
                );
            } else {
                committed.unwrap_or_else(|err| {
                    panic!("checkpointed {checkpointed}, {parent_writes:?}: {err}")
                });
            }

            assert_eq!(orphans(&db), Vec::<i64>::new(), "{parent_writes:?}");
        }
    }
}

#[test]
fn transaction_without_foreign_keys_checks_no_read() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        let db = parents_and_children("", child_indexes);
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
}

#[test]
fn statement_that_ran_with_foreign_keys_on_keeps_its_check_at_commit() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        for foreign_keys_at_begin in [true, false] {
            let db = parents_and_children("", child_indexes);
            let parent_deleter = connect(&db);
            parent_deleter.set_foreign_keys_enabled(foreign_keys_at_begin);
            parent_deleter.execute("BEGIN CONCURRENT").unwrap();
            assert_eq!(snapshot_parents(&parent_deleter), 2);
            connect(&db)
                .execute("INSERT INTO child VALUES (20, 2, NULL)")
                .unwrap();

            // The DELETE runs with foreign keys on. Its check does not see
            // child 20, so only the check at COMMIT can stop it.
            parent_deleter.set_foreign_keys_enabled(true);
            parent_deleter
                .execute("DELETE FROM parent WHERE id = 2")
                .unwrap();
            parent_deleter.set_foreign_keys_enabled(false);

            assert_conflict(parent_deleter.execute("COMMIT"), child_indexes);
            assert_eq!(
                orphans(&db),
                Vec::<i64>::new(),
                "foreign keys at begin: {foreign_keys_at_begin}"
            );
        }
    }
}

#[test]
fn deferred_foreign_key_check_is_checked_at_commit() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        for child_commits_first in [true, false] {
            let db = parents_and_children("DEFERRABLE INITIALLY DEFERRED", child_indexes);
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
}

#[test]
fn deferred_parent_delete_fails_when_a_concurrent_transaction_inserted_a_later_child() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        let db = parents_and_children("DEFERRABLE INITIALLY DEFERRED", child_indexes);
        // Child 10 references parent 1 only by the deferred key.
        connect(&db)
            .execute("UPDATE child SET parent_code = NULL WHERE id = 10")
            .unwrap();
        let parent_deleter = begin(&db);
        // The check of the DELETE finds child 10 and counts it. The delete of
        // child 10 takes the count back to zero.
        parent_deleter
            .execute("DELETE FROM parent WHERE id = 1")
            .unwrap();
        parent_deleter
            .execute("DELETE FROM child WHERE id = 10")
            .unwrap();
        // Child 11 comes after child 10 in the order of the child rows and of
        // the index.
        connect(&db)
            .execute("INSERT INTO child VALUES (11, 1, NULL)")
            .unwrap();

        assert_conflict(parent_deleter.execute("COMMIT"), child_indexes);
        assert_eq!(orphans(&db), Vec::<i64>::new());
    }
}

#[test]
fn set_default_action_reads_the_default_parent_row() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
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

            if child_indexes == ChildIndexes::Yes {
                setup
                    .execute("CREATE INDEX child_parent_id ON child(parent_id)")
                    .unwrap();
            }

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
}

#[test]
fn child_insert_of_a_trigger_is_checked_at_commit() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        for child_commits_first in [true, false] {
            let db = parents_and_children("", child_indexes);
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
}

#[test]
fn key_that_is_equal_in_the_collation_of_the_parent_conflicts() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        for child_commits_first in [true, false] {
            let db = MvccTestDbNoConn::new_with_random_db();
            let setup = connect(&db);
            setup
                .execute(
                    "CREATE TABLE parent(id INTEGER PRIMARY KEY, code TEXT COLLATE NOCASE UNIQUE)",
                )
                .unwrap();
            setup
                .execute(
                    "CREATE TABLE child(id INTEGER PRIMARY KEY, parent_code TEXT REFERENCES parent(code))",
                )
                .unwrap();

            if child_indexes == ChildIndexes::Yes {
                setup
                    .execute("CREATE INDEX child_parent_code ON child(parent_code)")
                    .unwrap();
            }

            setup
                .execute("INSERT INTO parent VALUES (1, 'a'), (2, 'b')")
                .unwrap();

            let child_writer = begin(&db);
            let parent_deleter = begin(&db);
            // The key of the child row is equal to the key 'b' of parent 2 in
            // the collation of the parent key.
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
                0,
                "{child_indexes:?}, child commits first: {child_commits_first}"
            );
        }
    }
}

#[test]
fn self_referencing_foreign_key_is_checked_at_commit() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        for child_commits_first in [true, false] {
            let db = MvccTestDbNoConn::new_with_random_db();
            let setup = connect(&db);
            setup
                .execute(
                    "CREATE TABLE parent(id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id))",
                )
                .unwrap();

            if child_indexes == ChildIndexes::Yes {
                setup
                    .execute("CREATE INDEX parent_parent_id ON parent(parent_id)")
                    .unwrap();
            }

            setup
                .execute("INSERT INTO parent VALUES (1, NULL), (2, NULL)")
                .unwrap();

            let child_writer = begin(&db);
            let parent_deleter = begin(&db);
            child_writer
                .execute("INSERT INTO parent VALUES (20, 2)")
                .unwrap();
            // A row that is its own parent row.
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
                0,
                "{child_indexes:?}, child commits first: {child_commits_first}"
            );
        }
    }
}

#[test]
fn parent_replace_conflicts_when_it_removes_the_key_that_the_child_read() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        for child_commits_first in [true, false] {
            let db = parents_and_children("", child_indexes);
            let child_writer = begin(&db);
            let parent_writer = begin(&db);
            child_writer
                .execute("INSERT INTO child VALUES (20, NULL, 'b')")
                .unwrap();
            // The new row takes the code of parent 2 with another rowid, so the
            // entry of parent 2 in the index of `code` goes.
            parent_writer
                .execute("INSERT OR REPLACE INTO parent VALUES (7, 'b', 'sieben')")
                .unwrap();

            assert_second_commit_conflicts(&child_writer, &parent_writer, child_commits_first);
            assert_eq!(orphans(&db), Vec::<i64>::new());
        }
    }
}

#[test]
fn parent_replace_that_keeps_the_key_does_not_fail_a_later_child_insert() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        let db = parents_and_children("", child_indexes);
        let child_writer = begin(&db);
        let parent_writer = begin(&db);
        child_writer
            .execute("INSERT INTO child VALUES (20, 2, 'b')")
            .unwrap();
        // The new row has the rowid and the code of the old row.
        parent_writer
            .execute("INSERT OR REPLACE INTO parent VALUES (2, 'b', 'zwei')")
            .unwrap();

        // In the other order of the commits, the REPLACE fails: it deletes the
        // old row, and its check of the children of that row read the key that
        // child 20 has.
        parent_writer.execute("COMMIT").unwrap();
        child_writer
            .execute("COMMIT")
            .unwrap_or_else(|error| panic!("{child_indexes:?}: {error}"));
        assert_eq!(orphans(&db), Vec::<i64>::new());
        assert_eq!(count(&db, "SELECT count(*) FROM child WHERE id = 20"), 1);
    }
}

#[test]
fn cascade_from_a_grandparent_conflicts_with_a_child_insert() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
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

            if child_indexes == ChildIndexes::Yes {
                setup
                    .execute("CREATE INDEX parent_grandparent_id ON parent(grandparent_id)")
                    .unwrap();
                setup
                    .execute("CREATE INDEX child_parent_id ON child(parent_id)")
                    .unwrap();
            }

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

            assert_second_commit_conflicts(
                &child_writer,
                &grandparent_deleter,
                child_commits_first,
            );
            assert_eq!(orphans(&db), Vec::<i64>::new());
        }
    }
}

#[test]
fn passive_checkpoint_between_the_commits_keeps_the_conflict() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        for child_commits_first in [true, false] {
            let db = MvccTestDbNoConn::new_with_random_db_passive();
            create_parents_and_children(&connect(&db), "", child_indexes);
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
            // B-tree. The second transaction still needs the versions of the
            // first one.
            connect(&db)
                .execute("PRAGMA wal_checkpoint(PASSIVE)")
                .unwrap();
            assert_conflict(second.execute("COMMIT"), child_indexes);
            assert_eq!(
                orphans(&db),
                Vec::<i64>::new(),
                "{child_indexes:?}, child commits first: {child_commits_first}"
            );
        }
    }
}

#[test]
fn garbage_collection_between_the_commits_keeps_the_conflict() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        for child_commits_first in [true, false] {
            let db = parents_and_children("", child_indexes);
            let other = connect(&db);
            other.execute("PRAGMA mvcc_gc_threshold = 1").unwrap();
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

            // Each of these commits can collect versions. The second
            // transaction still needs the versions of the first one.
            for _ in 0..50 {
                other
                    .execute("UPDATE parent SET name = name || '!' WHERE id = 1")
                    .unwrap();
            }

            assert_conflict(second.execute("COMMIT"), child_indexes);
            assert_eq!(
                orphans(&db),
                Vec::<i64>::new(),
                "{child_indexes:?}, child commits first: {child_commits_first}"
            );
        }
    }
}

/// The parent delete cannot check a child table that did not exist at its
/// snapshot.
#[test]
fn parent_delete_fails_when_a_child_table_was_created_after_its_snapshot() {
    let db = parents_and_children("", ChildIndexes::Yes);
    let parent_deleter = begin(&db);
    parent_deleter
        .execute("DELETE FROM parent WHERE id = 2")
        .unwrap();
    let other = connect(&db);
    other
        .execute("CREATE TABLE late_child(parent_id INTEGER REFERENCES parent(id))")
        .unwrap();
    other.execute("INSERT INTO late_child VALUES (2)").unwrap();

    let committed = parent_deleter.execute("COMMIT");
    assert!(
        matches!(committed, Err(LimboError::SchemaConflict)),
        "expected SchemaConflict, got {committed:?}"
    );
    assert_eq!(count(&db, "SELECT count(*) FROM parent WHERE id = 2"), 1);
}

#[test]
fn read_of_a_parent_delete_that_fails_its_check_fails_too() {
    for check_in_transaction in [true, false] {
        let db = parents_and_children("", ChildIndexes::Yes);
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

        // A query that begins now reads the DELETE before it is committed, so
        // it sees child 20 without a parent row. The query runs until it ends
        // or waits for the DELETE. The test does not look at the rows that the
        // query returns before the DELETE ends, because the engine can hold
        // them until then.
        let reader = connect(&db);

        if check_in_transaction {
            reader.execute("BEGIN CONCURRENT").unwrap();
        }

        let mut query = reader
            .prepare("SELECT id FROM child WHERE parent_id NOT IN (SELECT id FROM parent)")
            .unwrap();
        let stopped_at = loop {
            match query.step().unwrap() {
                StepResult::Row => {}
                other => break other,
            }
        };

        // The DELETE fails its check of child 20, so the query read rows that
        // were never committed.
        assert_conflict(step_until_done(&mut delete_commit), ChildIndexes::Yes);
        drop(delete_commit);
        parent_deleter.set_yield_injector(None);

        // The query must not end well: it fails, or the COMMIT of its
        // transaction fails.
        let query_end = match stopped_at {
            StepResult::Done => Ok(()),
            _ => step_until_done(&mut query),
        };
        drop(query);
        let reader_end = match query_end {
            Ok(()) if check_in_transaction => reader.execute("COMMIT"),
            other => other,
        };
        assert!(
            matches!(reader_end, Err(LimboError::CommitDependencyAborted)),
            "query in transaction: {check_in_transaction}: {reader_end:?}"
        );
        assert_eq!(orphans(&db), Vec::<i64>::new());
    }
}

#[test]
fn writer_that_is_not_concurrent_commits_and_the_concurrent_transaction_fails() {
    // The statements of the BEGIN CONCURRENT transaction and of the other
    // writer.
    let cases = [
        (
            "INSERT INTO child VALUES (20, 2, NULL)",
            "DELETE FROM parent WHERE id = 2",
        ),
        (
            "DELETE FROM parent WHERE id = 2",
            "INSERT INTO child VALUES (20, 2, NULL)",
        ),
    ];

    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        for (concurrent, other) in cases {
            for other_in_transaction in [true, false] {
                let db = parents_and_children("", child_indexes);
                let concurrent_writer = begin(&db);
                concurrent_writer.execute(concurrent).unwrap();

                let other_writer = connect(&db);

                if other_in_transaction {
                    other_writer.execute("BEGIN").unwrap();
                }

                other_writer.execute(other).unwrap();

                if other_in_transaction {
                    other_writer.execute("COMMIT").unwrap();
                }

                assert_conflict(concurrent_writer.execute("COMMIT"), child_indexes);
                assert_eq!(
                    orphans(&db),
                    Vec::<i64>::new(),
                    "{child_indexes:?}, {concurrent}, in a transaction: {other_in_transaction}"
                );
            }
        }
    }
}

/// A transaction that is not BEGIN CONCURRENT records no read, because it is
/// serial: it cannot write after another transaction committed something that
/// its snapshot does not have. So its foreign key checks never pass on an old
/// snapshot.
#[test]
fn writer_that_is_not_concurrent_cannot_write_on_an_old_snapshot() {
    // The statement of the BEGIN transaction, and of the other writer that
    // commits first.
    let cases = [
        (
            "INSERT INTO child VALUES (20, 2, NULL)",
            "DELETE FROM parent WHERE id = 2",
        ),
        (
            "DELETE FROM parent WHERE id = 2",
            "INSERT INTO child VALUES (20, 2, NULL)",
        ),
    ];

    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        for (statement, other) in cases {
            let db = parents_and_children("", child_indexes);
            let writer = connect(&db);
            writer.execute("BEGIN").unwrap();
            snapshot_parents(&writer);
            connect(&db).execute(other).unwrap();

            // In the snapshot of the BEGIN transaction, the statement passes
            // its check.
            let result = writer.execute(statement);
            assert!(
                matches!(result, Err(LimboError::Busy | LimboError::BusySnapshot)),
                "{child_indexes:?}, {statement}: {result:?}"
            );
            assert_eq!(
                orphans(&db),
                Vec::<i64>::new(),
                "{child_indexes:?}, {statement}"
            );
        }
    }
}

#[test]
fn child_inserts_of_many_parents_do_not_conflict_with_a_new_parent() {
    for child_indexes in WITH_AND_WITHOUT_CHILD_INDEXES {
        let db = parents_and_children("", child_indexes);
        connect(&db)
            .execute(
                "INSERT INTO parent SELECT value, 'code ' || value, NULL \
                 FROM generate_series(100, 1699)",
            )
            .unwrap();
        let child_writer = begin(&db);
        // One statement with a child of each parent, in an order that is not
        // the order of the parents, and then one statement for each of 1,100
        // other children.
        child_writer
            .execute(
                "INSERT INTO child SELECT 1000 + value, 100 + (value * 7) % 500, NULL \
                 FROM generate_series(0, 499)",
            )
            .unwrap();

        for i in 0..1100 {
            child_writer
                .execute(format!(
                    "INSERT INTO child VALUES ({}, {}, 'code {}')",
                    5000 + i,
                    600 + i,
                    600 + (i * 13) % 1100
                ))
                .unwrap();
        }

        connect(&db)
            .execute("INSERT INTO parent VALUES (5, 'e', 'five')")
            .unwrap();

        child_writer
            .execute("COMMIT")
            .unwrap_or_else(|error| panic!("{child_indexes:?}: {error}"));
        assert_eq!(orphans(&db), Vec::<i64>::new());
    }
}

#[test]
fn delete_of_many_parents_does_not_conflict_with_a_child_of_another_parent() {
    let db = parents_and_children("", ChildIndexes::Yes);
    connect(&db)
        .execute(
            "INSERT INTO parent SELECT value, 'code ' || value, NULL \
             FROM generate_series(100, 1699)",
        )
        .unwrap();
    let parent_deleter = begin(&db);
    parent_deleter
        .execute("DELETE FROM parent WHERE id >= 100")
        .unwrap();
    connect(&db)
        .execute("INSERT INTO child VALUES (20, 2, 'b')")
        .unwrap();

    parent_deleter.execute("COMMIT").unwrap();
    assert_eq!(orphans(&db), Vec::<i64>::new());
    assert_eq!(count(&db, "SELECT count(*) FROM parent"), 2);
}

#[test]
fn delete_of_a_parent_without_children_does_not_conflict_with_a_child_of_another_parent() {
    // Without an index on the foreign key columns of the child table, the
    // DELETE reads the whole child table, and child 20 is a change of it.
    let db = parents_and_children("", ChildIndexes::Yes);
    let parent_deleter = begin(&db);
    parent_deleter
        .execute("DELETE FROM parent WHERE id = 2")
        .unwrap();
    connect(&db)
        .execute("INSERT INTO child VALUES (20, 1, 'a')")
        .unwrap();

    parent_deleter.execute("COMMIT").unwrap();
    assert_eq!(orphans(&db), Vec::<i64>::new());
}

#[test]
fn statement_that_is_not_reset_does_not_widen_the_check_of_its_transaction() {
    let db = parents_and_children("", ChildIndexes::Yes);
    let child_writer = begin(&db);
    let mut insert = child_writer
        .prepare("INSERT INTO child VALUES (20, 2, NULL) RETURNING id")
        .unwrap();
    assert!(matches!(insert.step().unwrap(), StepResult::Row));
    step_until_done(&mut insert).unwrap();
    connect(&db)
        .execute("INSERT INTO parent VALUES (5, 'e', 'five')")
        .unwrap();

    // The statement is done, but the application did not reset or drop it yet.
    child_writer.execute("COMMIT").unwrap();
    drop(insert);
    assert_eq!(count(&db, "SELECT count(*) FROM child WHERE id = 20"), 1);
}

/// Commits the transaction `reader`, whose foreign key check read a key, and
/// the transaction `writer`, which changed that key: `reader` first if
/// `reader_commits_first`. The second COMMIT must fail with a read-write
/// conflict.
fn assert_second_commit_conflicts(
    reader: &Arc<Connection>,
    writer: &Arc<Connection>,
    reader_commits_first: bool,
) {
    let (first, second) = if reader_commits_first {
        (reader, writer)
    } else {
        (writer, reader)
    };
    first.execute("COMMIT").unwrap();
    let second_commit = second.execute("COMMIT");
    assert!(
        matches!(second_commit, Err(LimboError::ReadWriteConflict)),
        "reader commits first: {reader_commits_first}: expected ReadWriteConflict, got {second_commit:?}"
    );
}

/// Reads the parent rows in the open transaction of `conn`, which takes its
/// snapshot if it has none. Returns their number.
fn snapshot_parents(conn: &Arc<Connection>) -> i64 {
    ints(conn, "SELECT count(*) FROM parent")[0]
}

/// A database with parents 1 and 2, and child 10 of parent 1. `options` is the
/// rest of the foreign key of `child.parent_id`, for example `ON DELETE
/// CASCADE`.
fn parents_and_children(options: &str, child_indexes: ChildIndexes) -> MvccTestDbNoConn {
    let db = MvccTestDbNoConn::new_with_random_db();
    create_parents_and_children(&connect(&db), options, child_indexes);
    db
}

fn create_parents_and_children(conn: &Arc<Connection>, options: &str, child_indexes: ChildIndexes) {
    conn.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY, code TEXT UNIQUE, name TEXT)")
        .unwrap();
    conn.execute(format!(
        "CREATE TABLE child(id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id) {options}, \
         parent_code TEXT REFERENCES parent(code))"
    ))
    .unwrap();

    if child_indexes == ChildIndexes::Yes {
        conn.execute("CREATE INDEX child_parent_id ON child(parent_id)")
            .unwrap();
        conn.execute("CREATE INDEX child_parent_code ON child(parent_code)")
            .unwrap();
    }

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
    snapshot_parents(&conn);
    conn
}

fn assert_conflict(result: turso_core::Result<()>, child_indexes: ChildIndexes) {
    assert!(
        matches!(result, Err(LimboError::ReadWriteConflict)),
        "{child_indexes:?}: expected ReadWriteConflict, got {result:?}"
    );
}

fn is_foreign_key_failure_result(result: &turso_core::Result<()>) -> bool {
    result.as_ref().is_err_and(is_foreign_key_failure)
}

/// The ids of the child rows whose parent row does not exist.
fn orphans(db: &MvccTestDbNoConn) -> Vec<i64> {
    ints(
        &connect(db),
        "SELECT id FROM child WHERE \
         (parent_id IS NOT NULL AND parent_id NOT IN (SELECT id FROM parent)) \
         OR (parent_code IS NOT NULL AND parent_code NOT IN (SELECT code FROM parent)) \
         ORDER BY id",
    )
}

fn count(db: &MvccTestDbNoConn, sql: &str) -> i64 {
    ints(&connect(db), sql)[0]
}

fn connect(db: &MvccTestDbNoConn) -> Arc<Connection> {
    fk_connect(db, true)
}
