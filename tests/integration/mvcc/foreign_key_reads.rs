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

/// What this test checks: A parent delete fails at COMMIT when a child of the
/// parent committed after the snapshot of the delete. Why this matters: Without
/// the check, both commit and the child row is an orphan.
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

/// What this test checks: A child insert fails at COMMIT when its parent was
/// deleted after the snapshot of the insert. Why this matters: Without the
/// check, both commit and the child row is an orphan.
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

/// What this test checks: Two transactions that insert children of the same
/// parent both commit. Why this matters: A foreign key check only reads the
/// parent, so two child writers do not conflict, as with PostgreSQL's FOR KEY
/// SHARE lock.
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

/// What this test checks: An update of a non-key column of the parent does not
/// fail a child insert at COMMIT. Why this matters: The check asks whether the
/// parent key still exists, not whether the parent row changed, so such an
/// update causes no false abort.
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

/// What this test checks: A parent delete with ON DELETE CASCADE fails at
/// COMMIT when a child of the parent committed after the snapshot of the
/// delete. Why this matters: The cascade did not see the new child, so it did
/// not delete it, and the child would be an orphan.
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

/// What this test checks: With foreign keys off, a child insert and a parent
/// delete both commit. Why this matters: Only the checks of foreign keys record
/// reads. With them off, Turso behaves as SQLite does and keeps the orphan.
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
