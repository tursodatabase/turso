//! The COMMIT check of read ranges: SERIALIZABLE `BEGIN CONCURRENT` transactions, and
//! foreign key checks at each isolation level.
//!
//! A transaction that writes checks at COMMIT each key range that it read. When another
//! transaction changed a range after the snapshot and before the end_ts of the checking
//! transaction, COMMIT fails with `ReadWriteConflict` and rolls the transaction back.

use super::checkpoint::{get_rows, FixedYieldInjector};
use super::test_db::MvccTestDbNoConn;
use super::transactions::step_until_done;
use crate::common::rng_from_time_or_env;
use rand::Rng;
use std::sync::Arc;
use turso_core::mvcc::database::{CommitYieldPoint, TransactionState};
use turso_core::mvcc::yield_hooks::YieldPointMarker;
use turso_core::{Connection, ConstraintKind, DatabaseOpts, LimboError, StepResult};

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

/// The table of the Hermitage tests, `test(id, value)` with rows (1, 10) and (2, 20).
fn setup() -> MvccTestDbNoConn {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("CREATE TABLE test (id INTEGER PRIMARY KEY, value INT)")
        .unwrap();
    conn.execute("INSERT INTO test VALUES (1, 10), (2, 20)")
        .unwrap();
    db
}

/// A connection whose BEGIN CONCURRENT transactions are SERIALIZABLE.
fn serializable_connect(db: &MvccTestDbNoConn) -> Arc<Connection> {
    let conn = db.connect();
    conn.execute("PRAGMA default_transaction_isolation = 'serializable'")
        .unwrap();
    conn
}

/// The rows of `test`, as (id, value).
fn rows(db: &MvccTestDbNoConn) -> Vec<(i64, i64)> {
    get_rows(&db.connect(), "SELECT id, value FROM test ORDER BY id")
        .iter()
        .map(|row| (row[0].as_int().unwrap(), row[1].as_int().unwrap()))
        .collect()
}

/// Runs the write skew of Hermitage G2-item: each connection reads both rows and then
/// updates one. Returns the result of the second COMMIT.
fn write_skew(first: &Arc<Connection>, second: &Arc<Connection>) -> turso_core::Result<()> {
    first.execute("BEGIN CONCURRENT").unwrap();
    second.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(
        ints(first, "SELECT value FROM test ORDER BY id"),
        vec![10, 20]
    );
    assert_eq!(
        ints(second, "SELECT value FROM test ORDER BY id"),
        vec![10, 20]
    );
    first
        .execute("UPDATE test SET value = 11 WHERE id = 1")
        .unwrap();
    second
        .execute("UPDATE test SET value = 21 WHERE id = 2")
        .unwrap();
    first.execute("COMMIT").unwrap();
    second.execute("COMMIT")
}

/// What this test checks: Write skew (Hermitage G2-item) fails at the second COMMIT at
/// SERIALIZABLE.
/// Why this matters: Write skew is the anomaly that snapshot isolation allows and
/// SERIALIZABLE must prevent.
#[test]
fn write_skew_aborts_second_committer() {
    let db = setup();
    let first = serializable_connect(&db);
    let second = serializable_connect(&db);

    match write_skew(&first, &second) {
        Err(LimboError::ReadWriteConflict) => {}
        other => panic!("expected ReadWriteConflict, got {other:?}"),
    }
    assert_eq!(rows(&db), vec![(1, 11), (2, 20)]);
    // The failed COMMIT rolled the transaction back.
    assert!(second.get_auto_commit());
}

/// What this test checks: Write skew still commits at the snapshot level.
/// Why this matters: The check runs only at SERIALIZABLE; the default level keeps the
/// behavior of snapshot isolation.
#[test]
fn write_skew_still_allowed_at_snapshot() {
    let db = setup();
    let first = db.connect();
    let second = db.connect();

    write_skew(&first, &second).unwrap();
    assert_eq!(rows(&db), vec![(1, 11), (2, 21)]);
}

/// What this test checks: An insert into a key range that a SERIALIZABLE transaction
/// scanned fails that transaction at COMMIT.
/// Why this matters: The check covers phantoms, not only the rows that were read.
#[test]
fn phantom_insert_into_scanned_range_aborts() {
    let db = setup();
    let scanner = serializable_connect(&db);
    let inserter = serializable_connect(&db);

    scanner.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(
        ints(
            &scanner,
            "SELECT count(*) FROM test WHERE id BETWEEN 1 AND 10"
        ),
        vec![2]
    );
    scanner.execute("INSERT INTO test VALUES (100, 0)").unwrap();
    inserter.execute("BEGIN CONCURRENT").unwrap();
    inserter.execute("INSERT INTO test VALUES (5, 50)").unwrap();
    inserter.execute("COMMIT").unwrap();
    assert_read_write_conflict(&scanner, "COMMIT");

    assert_eq!(rows(&db), vec![(1, 10), (2, 20), (5, 50)]);
}

/// What this test checks: An insert outside the key range that a SERIALIZABLE transaction
/// scanned does not fail it. The scan of ids 1 to 10 stops at the next row, 30, so its
/// range ends there.
/// Why this matters: The check must not abort a transaction for a change that it did not
/// read.
#[test]
fn insert_outside_scanned_range_commits() {
    let db = setup();
    db.connect()
        .execute("INSERT INTO test VALUES (30, 300)")
        .unwrap();
    let scanner = serializable_connect(&db);
    let inserter = serializable_connect(&db);

    scanner.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(
        ints(
            &scanner,
            "SELECT count(*) FROM test WHERE id BETWEEN 1 AND 10"
        ),
        vec![2]
    );
    scanner.execute("INSERT INTO test VALUES (100, 0)").unwrap();
    inserter.execute("BEGIN CONCURRENT").unwrap();
    inserter.execute("INSERT INTO test VALUES (50, 0)").unwrap();
    inserter.execute("COMMIT").unwrap();
    scanner.execute("COMMIT").unwrap();

    assert_eq!(
        rows(&db),
        vec![(1, 10), (2, 20), (30, 300), (50, 0), (100, 0)]
    );
}

/// What this test checks: An insert of an index key equal to the key of an index lookup
/// fails the SERIALIZABLE transaction that made the lookup.
/// Why this matters: The range of an equality lookup on an index is a prefix of the index
/// key, and it must cover each key that starts with it.
#[test]
fn index_prefix_phantom_aborts() {
    let db = setup();
    db.connect()
        .execute("CREATE INDEX test_v ON test(value)")
        .unwrap();
    let reader = serializable_connect(&db);
    let inserter = serializable_connect(&db);

    reader.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(
        ints(&reader, "SELECT id FROM test WHERE value = 10"),
        vec![1]
    );
    reader.execute("INSERT INTO test VALUES (3, 0)").unwrap();
    inserter.execute("BEGIN CONCURRENT").unwrap();
    inserter.execute("INSERT INTO test VALUES (4, 10)").unwrap();
    inserter.execute("COMMIT").unwrap();
    assert_read_write_conflict(&reader, "COMMIT");

    assert_eq!(rows(&db), vec![(1, 10), (2, 20), (4, 10)]);
}

/// What this test checks: A SERIALIZABLE transaction that only reads commits, even when
/// another transaction changed what it read.
/// Why this matters: A read-only transaction is serialized at its snapshot, so it never
/// needs to fail.
#[test]
fn read_only_never_aborts() {
    let db = setup();
    let reader = serializable_connect(&db);
    let writer = serializable_connect(&db);

    reader.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(
        ints(&reader, "SELECT value FROM test ORDER BY id"),
        vec![10, 20]
    );
    writer.execute("BEGIN CONCURRENT").unwrap();
    writer.execute("UPDATE test SET value = value + 1").unwrap();
    writer.execute("COMMIT").unwrap();
    reader.execute("COMMIT").unwrap();

    assert_eq!(rows(&db), vec![(1, 11), (2, 21)]);
}

/// What this test checks: A writer that is Preparing with a lower end timestamp, and has
/// not committed yet, fails a SERIALIZABLE transaction that read what it wrote.
/// Why this matters: The writer can still commit before the checking transaction. A check
/// that saw only committed writers would let both commit (config ignorePreparing of the
/// MvccSerializable model).
#[test]
fn lower_preparing_writer_counts() {
    let db = setup();
    let checker = serializable_connect(&db);
    let writer = serializable_connect(&db);

    checker.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(
        ints(&checker, "SELECT value FROM test WHERE id = 2"),
        vec![20]
    );
    checker
        .execute("UPDATE test SET value = 11 WHERE id = 1")
        .unwrap();
    writer.execute("BEGIN CONCURRENT").unwrap();
    writer
        .execute("UPDATE test SET value = 21 WHERE id = 2")
        .unwrap();
    let writer_tx = writer.get_mv_tx().unwrap().0;
    writer.set_yield_injector(Some(FixedYieldInjector::new([
        CommitYieldPoint::CommitValidation.point(),
    ])));
    let mut writer_commit = writer.prepare("COMMIT").unwrap();
    assert!(matches!(writer_commit.step().unwrap(), StepResult::Yield));
    let mvcc_store = db.get_mvcc_store();
    assert!(matches!(
        mvcc_store.tx_snapshot(writer_tx).unwrap().state,
        TransactionState::Preparing(_)
    ));

    assert_read_write_conflict(&checker, "COMMIT");
    step_until_done(&mut writer_commit).unwrap();

    assert_eq!(rows(&db), vec![(1, 10), (2, 21)]);
}

/// What this test checks: A checkpoint and a GC run while a SERIALIZABLE transaction is
/// open do not hide from its COMMIT check a change of what it read.
/// Why this matters: The check reads only the versions in memory, so GC must keep each
/// version that committed after the oldest open snapshot (config eagerGc of the model).
#[test]
fn checkpoint_and_gc_during_transaction() {
    let db = MvccTestDbNoConn::new_with_random_db_passive();
    let conn = db.connect();
    conn.execute("CREATE TABLE test (id INTEGER PRIMARY KEY, value INT)")
        .unwrap();
    conn.execute("INSERT INTO test VALUES (1, 10), (2, 20)")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let reader = serializable_connect(&db);
    let writer = serializable_connect(&db);

    reader.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(
        ints(&reader, "SELECT value FROM test WHERE id = 1"),
        vec![10]
    );
    writer.execute("BEGIN CONCURRENT").unwrap();
    writer
        .execute("UPDATE test SET value = 11 WHERE id = 1")
        .unwrap();
    writer.execute("COMMIT").unwrap();

    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    db.get_mvcc_store().drop_unused_row_versions();
    // A blocking checkpoint waits for the open transaction, so it fails at once.
    assert!(matches!(
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)"),
        Err(LimboError::Busy)
    ));

    reader
        .execute("UPDATE test SET value = 21 WHERE id = 2")
        .unwrap();
    assert_read_write_conflict(&reader, "COMMIT");

    assert_eq!(rows(&db), vec![(1, 11), (2, 20)]);
}

/// What this test checks: `ROLLBACK TO` keeps the ranges that the transaction read
/// before it.
/// Why this matters: A read before the savepoint can still decide the writes that the
/// transaction keeps.
#[test]
fn rollback_to_keeps_ranges() {
    let db = setup();
    let reader = serializable_connect(&db);
    let writer = serializable_connect(&db);

    reader.execute("BEGIN CONCURRENT").unwrap();
    reader.execute("SAVEPOINT s").unwrap();
    assert_eq!(
        ints(&reader, "SELECT value FROM test WHERE id = 2"),
        vec![20]
    );
    reader.execute("ROLLBACK TO s").unwrap();
    reader
        .execute("UPDATE test SET value = 11 WHERE id = 1")
        .unwrap();
    writer.execute("BEGIN CONCURRENT").unwrap();
    writer
        .execute("UPDATE test SET value = 21 WHERE id = 2")
        .unwrap();
    writer.execute("COMMIT").unwrap();
    assert_read_write_conflict(&reader, "COMMIT");

    assert_eq!(rows(&db), vec![(1, 10), (2, 21)]);
}

/// What this test checks: A read statement that is still open at COMMIT makes the check
/// cover the whole table that it reads.
/// Why this matters: The cursor of the open statement has not given its ranges to the
/// transaction yet, so COMMIT cannot know which keys it read.
#[test]
fn open_statement_at_commit_validates_whole_table() {
    let db = setup();
    let reader = serializable_connect(&db);
    let writer = serializable_connect(&db);

    reader.execute("BEGIN CONCURRENT").unwrap();
    let mut scan = reader.prepare("SELECT id FROM test").unwrap();
    loop {
        match scan.step().unwrap() {
            StepResult::Row => break,
            StepResult::IO => scan._io().step().unwrap(),
            other => panic!("expected a row, got {other:?}"),
        }
    }
    reader
        .execute("UPDATE test SET value = 11 WHERE id = 1")
        .unwrap();
    writer.execute("BEGIN CONCURRENT").unwrap();
    writer.execute("INSERT INTO test VALUES (9, 9)").unwrap();
    writer.execute("COMMIT").unwrap();
    assert_read_write_conflict(&reader, "COMMIT");
    drop(scan);

    assert_eq!(rows(&db), vec![(1, 10), (2, 20), (9, 9)]);
}

/// What this test checks: One prepared statement records its reads in a SERIALIZABLE
/// transaction and not in a snapshot one.
/// Why this matters: Each transaction decides what its cursors record, not the statement
/// when it is prepared.
#[test]
fn prepared_statement_at_both_levels() {
    let db = setup();
    let reader = db.connect();
    let writer = db.connect();
    let mut read = reader
        .prepare("SELECT value FROM test WHERE id = 2")
        .unwrap();
    let mut read_value = || {
        let mut values = Vec::new();
        read.run_with_row_callback(|row| {
            values.push(row.get_values().next().unwrap().as_int().unwrap());
            Ok(())
        })
        .unwrap();
        read.reset().unwrap();
        values
    };

    for (level, read_back, value, commit_fails) in
        [("snapshot", 20, 21, false), ("serializable", 21, 22, true)]
    {
        reader.execute("BEGIN CONCURRENT").unwrap();
        reader
            .execute(format!("PRAGMA transaction_isolation = '{level}'"))
            .unwrap();
        assert_eq!(read_value(), vec![read_back]);
        reader
            .execute(format!(
                "UPDATE test SET value = {} WHERE id = 1",
                value - 10
            ))
            .unwrap();
        writer.execute("BEGIN CONCURRENT").unwrap();
        writer
            .execute(format!("UPDATE test SET value = {value} WHERE id = 2"))
            .unwrap();
        writer.execute("COMMIT").unwrap();
        if commit_fails {
            assert_read_write_conflict(&reader, "COMMIT");
        } else {
            reader.execute("COMMIT").unwrap();
        }
    }

    assert_eq!(rows(&db), vec![(1, 11), (2, 22)]);
}

/// What this test checks: After a COMMIT that the connection abandoned, the next
/// SERIALIZABLE transaction of the connection commits.
/// Why this matters: The reads of the abandoned transaction must not leak into the next
/// one.
#[test]
fn abandoned_commit() {
    let db = setup();
    let reader = serializable_connect(&db);
    let writer = serializable_connect(&db);

    reader.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(
        ints(&reader, "SELECT value FROM test WHERE id = 2"),
        vec![20]
    );
    reader
        .execute("UPDATE test SET value = 11 WHERE id = 1")
        .unwrap();
    writer.execute("BEGIN CONCURRENT").unwrap();
    writer
        .execute("UPDATE test SET value = 21 WHERE id = 2")
        .unwrap();
    writer.execute("COMMIT").unwrap();
    reader.set_yield_injector(Some(FixedYieldInjector::new([
        CommitYieldPoint::CommitValidation.point(),
    ])));
    let mut commit = reader.prepare("COMMIT").unwrap();
    assert!(matches!(commit.step().unwrap(), StepResult::Yield));
    drop(commit);
    assert_eq!(rows(&db), vec![(1, 10), (2, 21)]);

    // Dropping the COMMIT statement rolled the transaction back.
    assert!(reader.get_auto_commit());
    reader.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(
        ints(&reader, "SELECT value FROM test WHERE id = 2"),
        vec![21]
    );
    reader
        .execute("UPDATE test SET value = 12 WHERE id = 1")
        .unwrap();
    reader.execute("COMMIT").unwrap();

    assert_eq!(rows(&db), vec![(1, 12), (2, 21)]);
}

/// What this test checks: The COMMIT check walks no version of a table that no other
/// transaction changed, however many rows other tables got, and walks only the keys of
/// its ranges in a table that changed.
/// Why this matters: The common case, reads that did not change, must cost one atomic
/// load per table.
#[cfg(debug_assertions)]
#[test]
fn untouched_table_skips_validation() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    for table in ["a", "b", "c"] {
        conn.execute(format!(
            "CREATE TABLE {table} (id INTEGER PRIMARY KEY, x INT)"
        ))
        .unwrap();
    }
    conn.execute("INSERT INTO a VALUES (1, 1), (2, 2), (3, 3)")
        .unwrap();
    let checker = serializable_connect(&db);
    let writer = serializable_connect(&db);
    let mvcc_store = db.get_mvcc_store();

    checker.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(ints(&checker, "SELECT x FROM a WHERE id = 1"), vec![1]);
    checker.execute("INSERT INTO b VALUES (1, 1)").unwrap();
    writer.execute("BEGIN CONCURRENT").unwrap();
    for id in 1..=1000 {
        writer
            .execute(format!("INSERT INTO c VALUES ({id}, {id})"))
            .unwrap();
    }
    writer.execute("COMMIT").unwrap();
    let before = mvcc_store.read_check_chains();
    checker.execute("COMMIT").unwrap();
    assert_eq!(mvcc_store.read_check_chains() - before, 0);

    // A change to another key of the table that it read makes the check walk the one
    // key of its range, and the check passes.
    checker.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(ints(&checker, "SELECT x FROM a WHERE id = 1"), vec![1]);
    checker.execute("INSERT INTO b VALUES (2, 2)").unwrap();
    writer.execute("BEGIN CONCURRENT").unwrap();
    writer.execute("UPDATE a SET x = 30 WHERE id = 3").unwrap();
    writer.execute("COMMIT").unwrap();
    let before = mvcc_store.read_check_chains();
    checker.execute("COMMIT").unwrap();
    assert_eq!(mvcc_store.read_check_chains() - before, 1);
}

/// What this test checks: Write skew in which one side is an autocommit statement, or a
/// plain BEGIN transaction, fails the SERIALIZABLE transaction at COMMIT.
/// Why this matters: Each writer bumps the commit stamps of what it writes, not only a
/// BEGIN CONCURRENT writer, so the check sees a change by any kind of writer.
#[test]
fn autocommit_and_exclusive_writers_fail_reader() {
    for exclusive in [false, true] {
        let db = setup();
        let reader = serializable_connect(&db);
        let writer = db.connect();

        reader.execute("BEGIN CONCURRENT").unwrap();
        assert_eq!(
            ints(&reader, "SELECT value FROM test ORDER BY id"),
            vec![10, 20]
        );
        reader
            .execute("UPDATE test SET value = 11 WHERE id = 1")
            .unwrap();
        if exclusive {
            writer.execute("BEGIN").unwrap();
        }
        writer
            .execute("UPDATE test SET value = 21 WHERE id = 2")
            .unwrap();
        if exclusive {
            writer.execute("COMMIT").unwrap();
        }
        assert_read_write_conflict(&reader, "COMMIT");

        assert_eq!(rows(&db), vec![(1, 10), (2, 21)], "exclusive: {exclusive}");
    }
}

/// What this test checks: A SERIALIZABLE transaction that counted a whole table fails at
/// COMMIT when a plain BEGIN transaction that started first inserted into that table and
/// committed first.
/// Why this matters: The plain BEGIN transaction reads `b` and writes `a`, and the
/// SERIALIZABLE one reads `a` and writes `b`. If both commit, the history is write skew.
#[test]
fn exclusive_writer_started_first_fails_whole_table_reader() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let setup = db.connect();
    setup
        .execute("CREATE TABLE a (id INTEGER PRIMARY KEY, x INT)")
        .unwrap();
    setup
        .execute("CREATE TABLE b (id INTEGER PRIMARY KEY, x INT)")
        .unwrap();
    let exclusive = db.connect();
    let reader = serializable_connect(&db);

    exclusive.execute("BEGIN").unwrap();
    assert_eq!(ints(&exclusive, "SELECT count(*) FROM b"), vec![0]);
    exclusive.execute("INSERT INTO a VALUES (1, 1)").unwrap();
    reader.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(ints(&reader, "SELECT count(*) FROM a"), vec![0]);
    reader.execute("INSERT INTO b VALUES (1, 1)").unwrap();
    exclusive.execute("COMMIT").unwrap();
    assert_read_write_conflict(&reader, "COMMIT");

    let observer = db.connect();
    assert_eq!(ints(&observer, "SELECT count(*) FROM a"), vec![1]);
    assert_eq!(ints(&observer, "SELECT count(*) FROM b"), vec![0]);
}

/// What this test checks: An insert into a range where `count(*)` found no row fails the
/// SERIALIZABLE transaction that counted.
/// Why this matters: An empty range has no row version to check, so only the range of the
/// scan shows the phantom.
#[test]
fn phantom_in_empty_counted_range_aborts() {
    let db = setup();
    let reader = serializable_connect(&db);
    let inserter = serializable_connect(&db);

    reader.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(
        ints(
            &reader,
            "SELECT count(*) FROM test WHERE id BETWEEN 5 AND 9"
        ),
        vec![0]
    );
    reader.execute("INSERT INTO test VALUES (100, 0)").unwrap();
    inserter.execute("BEGIN CONCURRENT").unwrap();
    inserter.execute("INSERT INTO test VALUES (7, 70)").unwrap();
    inserter.execute("COMMIT").unwrap();
    assert_read_write_conflict(&reader, "COMMIT");

    assert_eq!(rows(&db), vec![(1, 10), (2, 20), (7, 70)]);
}

/// What this test checks: An insert into a range that a SERIALIZABLE transaction scanned
/// through a DESC index fails that transaction.
/// Why this matters: In a DESC index the keys of a range are in reverse order, so the
/// recorded range must still cover them.
#[test]
fn phantom_in_desc_index_range_aborts() {
    let db = setup();
    db.connect()
        .execute("CREATE INDEX test_v_desc ON test(value DESC)")
        .unwrap();
    let reader = serializable_connect(&db);
    let inserter = serializable_connect(&db);

    reader.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(
        ints(&reader, "SELECT id FROM test WHERE value BETWEEN 5 AND 15"),
        vec![1]
    );
    reader.execute("INSERT INTO test VALUES (100, 0)").unwrap();
    inserter.execute("BEGIN CONCURRENT").unwrap();
    inserter.execute("INSERT INTO test VALUES (9, 12)").unwrap();
    inserter.execute("COMMIT").unwrap();
    assert_read_write_conflict(&reader, "COMMIT");

    assert_eq!(rows(&db), vec![(1, 10), (2, 20), (9, 12)]);
}

/// What this test checks: An insert into a range of the second column of a two-column
/// index, under an equal first column, fails the SERIALIZABLE transaction that scanned it.
/// Why this matters: The range is a prefix of the index key plus a range of the next
/// column, and it must cover each key that the scan could return.
#[test]
fn phantom_in_two_column_index_range_aborts() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("CREATE TABLE m (id INTEGER PRIMARY KEY, a INT, b INT)")
        .unwrap();
    conn.execute("CREATE INDEX m_ab ON m(a, b)").unwrap();
    conn.execute("INSERT INTO m VALUES (1, 1, 1), (2, 1, 9), (3, 2, 5)")
        .unwrap();
    let reader = serializable_connect(&db);
    let inserter = serializable_connect(&db);

    reader.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(
        ints(&reader, "SELECT id FROM m WHERE a = 1 AND b > 5"),
        vec![2]
    );
    reader.execute("INSERT INTO m VALUES (100, 9, 9)").unwrap();
    inserter.execute("BEGIN CONCURRENT").unwrap();
    inserter.execute("INSERT INTO m VALUES (4, 1, 7)").unwrap();
    inserter.execute("COMMIT").unwrap();
    assert_read_write_conflict(&reader, "COMMIT");

    assert_eq!(
        ints(&conn, "SELECT id FROM m ORDER BY id"),
        vec![1, 2, 3, 4]
    );
}

/// Opens a database with ATTACH on, and a second MVCC database at `aux.path()`. Each has a
/// table with row (1, 1): `a` in the main database and `b` in the other one.
fn attach_setup() -> (MvccTestDbNoConn, MvccTestDbNoConn) {
    let main =
        MvccTestDbNoConn::new_with_random_db_with_opts(DatabaseOpts::new().with_attach(true));
    let aux = MvccTestDbNoConn::new_with_random_db();
    let conn = aux.connect();
    conn.execute("CREATE TABLE b (id INTEGER PRIMARY KEY, v INT)")
        .unwrap();
    conn.execute("INSERT INTO b VALUES (1, 1)").unwrap();
    let conn = main.connect();
    conn.execute("CREATE TABLE a (id INTEGER PRIMARY KEY, v INT)")
        .unwrap();
    conn.execute("INSERT INTO a VALUES (1, 1)").unwrap();
    (main, aux)
}

/// A connection to `main` with `aux` attached as `aux`.
fn attach_connect(main: &MvccTestDbNoConn, aux: &MvccTestDbNoConn) -> Arc<Connection> {
    let conn = main.connect();
    conn.execute(format!("ATTACH '{}' AS aux", aux.path()))
        .unwrap();
    conn
}

/// The sum of `a.v` and `aux.b.v`, the invariant of the write skew across databases.
const ATTACH_SUM: &str =
    "SELECT (SELECT v FROM a WHERE id = 1) + (SELECT v FROM aux.b WHERE id = 1)";

/// What this test checks: A SERIALIZABLE BEGIN CONCURRENT transaction fails when it starts
/// to use a second MVCC database, the attached one beside main or main beside the attached
/// one, and the transaction can then roll back. Autocommit statements are not refused.
/// Why this matters: Each database checks its part of the transaction alone at COMMIT. The
/// part in a database that the transaction only read never checks its reads, so write skew
/// across two databases would commit.
#[test]
fn serializable_refuses_second_mvcc_database() {
    let (main, aux) = attach_setup();
    let t1 = attach_connect(&main, &aux);
    let t2 = attach_connect(&main, &aux);
    for conn in [&t1, &t2] {
        conn.execute("PRAGMA default_transaction_isolation = 'serializable'")
            .unwrap();
    }
    let assert_refused = |conn: &Arc<Connection>, sql: &str| match conn.execute(sql) {
        Err(LimboError::TxError(message)) => assert_eq!(
            message, "a SERIALIZABLE transaction cannot use more than one MVCC database",
            "{sql}"
        ),
        other => panic!("{sql}: expected TxError, got {other:?}"),
    };

    // The write skew of the review: both read a and b, t1 writes b and t2 writes a.
    t1.execute("BEGIN CONCURRENT").unwrap();
    assert_refused(&t1, ATTACH_SUM);
    t1.execute("ROLLBACK").unwrap();

    // Main first, then the attached database in a later statement.
    t1.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(ints(&t1, "SELECT v FROM a"), vec![1]);
    assert_refused(&t1, "UPDATE aux.b SET v = 0 WHERE id = 1");
    t1.execute("ROLLBACK").unwrap();

    // Each statement also reads main, after the databases that it writes. So a statement
    // that writes only the attached database begins it first, and then main is refused.
    t2.execute("BEGIN CONCURRENT").unwrap();
    assert_refused(&t2, "UPDATE aux.b SET v = 0 WHERE id = 1");
    t2.execute("ROLLBACK").unwrap();

    // A SERIALIZABLE transaction in main alone works, and so do autocommit statements
    // over both databases.
    t1.execute("BEGIN CONCURRENT").unwrap();
    t1.execute("UPDATE a SET v = 2 WHERE id = 1").unwrap();
    t1.execute("COMMIT").unwrap();
    t2.execute("UPDATE aux.b SET v = 3 WHERE id = 1").unwrap();
    assert_eq!(ints(&t1, ATTACH_SUM), vec![5]);
}

/// What this test checks: The write skew across two MVCC databases still commits at
/// the snapshot level.
/// Why this matters: Only SERIALIZABLE refuses a second database; the default level keeps
/// the behavior of snapshot isolation across ATTACH.
#[test]
fn snapshot_write_skew_across_attach_commits() {
    let (main, aux) = attach_setup();
    let t1 = attach_connect(&main, &aux);
    let t2 = attach_connect(&main, &aux);

    t1.execute("BEGIN CONCURRENT").unwrap();
    t2.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(ints(&t1, ATTACH_SUM), vec![2]);
    assert_eq!(ints(&t2, ATTACH_SUM), vec![2]);
    t1.execute("UPDATE aux.b SET v = 0 WHERE id = 1").unwrap();
    t2.execute("UPDATE a SET v = 0 WHERE id = 1").unwrap();
    t1.execute("COMMIT").unwrap();
    t2.execute("COMMIT").unwrap();

    assert_eq!(ints(&attach_connect(&main, &aux), ATTACH_SUM), vec![0]);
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

/// What this test checks: Random interleavings of child and parent writes in concurrent
/// `BEGIN CONCURRENT` transactions, with foreign keys on, never commit a child row whose
/// parent does not exist. Each case picks the delete and update actions, whether the key
/// is deferred, whether the parent key is the rowid or a UNIQUE column, and whether the
/// child has an index on its key. Set `SEED` to replay a run.
/// Why this matters: A foreign key check reads the snapshot, so without the COMMIT check
/// two transactions can each pass their check and leave an orphan.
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
    for case in 0..CASES {
        let on_delete = ACTIONS[rng.random_range(0..ACTIONS.len())];
        let on_update = ACTIONS[rng.random_range(0..ACTIONS.len())];
        let deferred = rng.random_bool(0.3);
        let key = if rng.random_bool(0.5) { "id" } else { "k" };
        let db = MvccTestDbNoConn::new_with_random_db();
        let setup = db.connect();
        setup
            .execute("CREATE TABLE p(id INTEGER PRIMARY KEY, k INTEGER UNIQUE)")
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
        let observer = db.connect();
        let conns: Vec<_> = (0..CONNECTIONS).map(|_| fk_connect(&db, true)).collect();

        for step in 0..STEPS {
            let conn = &conns[rng.random_range(0..CONNECTIONS)];
            let sql = if conn.get_auto_commit() {
                "BEGIN CONCURRENT".to_string()
            } else {
                let parent = rng.random_range(1..=PARENTS + 1);
                let child = rng.random_range(1..=CHILDREN);
                match rng.random_range(0..12) {
                    0..=2 => format!("INSERT INTO c VALUES ({child}, {parent})"),
                    3 => format!("UPDATE c SET pid = {parent} WHERE id = {child}"),
                    4 => format!("DELETE FROM c WHERE id = {child}"),
                    5 | 6 => format!("DELETE FROM p WHERE {key} = {parent}"),
                    7 => {
                        let new_value = rng.random_range(1..=PARENTS + 1);
                        format!("UPDATE p SET {key} = {new_value} WHERE {key} = {parent}")
                    }
                    8 => format!("INSERT INTO p({key}) VALUES ({parent})"),
                    9 | 10 => "COMMIT".to_string(),
                    _ => "ROLLBACK".to_string(),
                }
            };
            run_fuzz_statement(conn, &sql, deferred, seed, case, step);
            if sql == "COMMIT" {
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
}

/// Runs `sql` and accepts the errors that a concurrent foreign key workload expects. A
/// conflict rolls the transaction back. A statement can fail a constraint. COMMIT can fail
/// a foreign key only when the key is `deferred`, and then the transaction stays open.
fn run_fuzz_statement(
    conn: &Arc<Connection>,
    sql: &str,
    deferred: bool,
    seed: u64,
    case: usize,
    step: usize,
) {
    let at = format!("seed {seed} case {case} step {step}: {sql}");
    match conn.execute(sql) {
        Ok(_) => {}
        Err(LimboError::ReadWriteConflict | LimboError::WriteWriteConflict) => {
            assert!(
                conn.get_auto_commit(),
                "{at}: a conflict must end the transaction"
            );
        }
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
}

/// Whether `e` is a failed foreign key.
fn is_foreign_key_failure(e: &LimboError) -> bool {
    match e {
        LimboError::ForeignKeyConstraint(_) => true,
        LimboError::ConstraintViolation(violation) => violation.kind == ConstraintKind::ForeignKey,
        _ => false,
    }
}

/// Asserts that each child row with a parent key has a parent with column `key` equal to it.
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
