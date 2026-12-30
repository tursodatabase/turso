//! Statements of one connection that take turns while one of them waits for
//! I/O. [`QueuedIo`] completes a request only when the test runs it, so a
//! statement returns to the caller at each I/O point.

use std::sync::Arc;

use turso_core::{
    ConnectOpts, Connection, Database, DatabaseOpts, LimboError, OpenFlags, SessionRole, Statement,
    StepResult, IO,
};
use turso_sqlite::SqliteDialect;

use crate::common::ExecRows;
use crate::queued_io::{QueuedIo, QueuedIoOpKind};
use crate::unreliable_io::{SyncFailure, UnreliableIo};

fn open(io: &Arc<impl IO + 'static>, path: &str) -> (Arc<Database>, Arc<Connection>) {
    let db = Database::open_file_with_flags(
        io.clone(),
        path,
        OpenFlags::default(),
        DatabaseOpts::new().with_attach(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = connect(&db);
    (db, conn)
}

fn connect(db: &Arc<Database>) -> Arc<Connection> {
    db.connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap()
}

fn is_rejected(result: &turso_core::Result<StepResult>) -> bool {
    matches!(result, Err(LimboError::StatementsInProgress(_)))
}

/// Steps the statement until it waits for a write. A statement that changes
/// one cached page writes nothing before its commit.
fn step_to_first_write(io: &QueuedIo, stmt: &mut Statement) {
    loop {
        assert!(matches!(stmt.step().unwrap(), StepResult::IO));
        let pending = io.pending_events();
        if pending
            .iter()
            .any(|event| matches!(event.kind, QueuedIoOpKind::Pwrite | QueuedIoOpKind::Pwritev))
        {
            return;
        }
        io.step_one().unwrap();
    }
}

/// Runs a statement that returns no more rows to its end.
fn finish(io: &QueuedIo, stmt: &mut Statement) {
    assert!(finish_rows(io, stmt).is_empty(), "expected no row");
}

fn step_to_row(io: &QueuedIo, stmt: &mut Statement) {
    let result = step_past_io(io, stmt).unwrap();
    assert!(matches!(result, StepResult::Row), "got {result:?}");
}

fn step_to_busy(io: &QueuedIo, stmt: &mut Statement) {
    let result = step_past_io(io, stmt).unwrap();
    assert!(matches!(result, StepResult::Busy), "got {result:?}");
}

/// Runs the statement to its end and returns the first column of its rows.
fn finish_rows(io: &QueuedIo, stmt: &mut Statement) -> Vec<i64> {
    let mut rows = Vec::new();
    loop {
        match step_past_io(io, stmt).unwrap() {
            StepResult::Done => return rows,
            StepResult::Row => rows.push(stmt.row().unwrap().get(0).unwrap()),
            other => panic!("expected the statement to finish, got {other:?}"),
        }
    }
}

/// Steps the statement, and runs the requests that it waits for, until it
/// returns something other than `IO` or `Yield`.
fn step_past_io(io: &QueuedIo, stmt: &mut Statement) -> turso_core::Result<StepResult> {
    loop {
        match stmt.step() {
            // `Yield` can wait for a page that another statement has requested.
            Ok(StepResult::IO | StepResult::Yield) => drop(io.step_one().unwrap()),
            result => return result,
        }
    }
}

/// Steps the statement to its I/O point number `wait`, counted from 1. Returns
/// false if the statement has fewer I/O points.
fn step_to_wait(io: &QueuedIo, stmt: &mut Statement, wait: usize) -> bool {
    for waits in 1..=wait {
        if !matches!(stmt.step().unwrap(), StepResult::IO) {
            return false;
        }
        if waits < wait {
            io.step_one().unwrap();
        }
    }
    true
}

/// Two write statements take turns, and one queued request runs between the
/// turns. The second one is rejected, and the first one keeps its change.
fn two_write_statements(path: &str, setup: &[&str]) {
    let io = Arc::new(QueuedIo::new());
    let (_db, conn) = open(&io, path);
    for sql in setup {
        conn.execute(sql).unwrap();
    }
    let mut first = conn.prepare("CREATE TABLE t(x)").unwrap();
    let mut second = conn.prepare("CREATE TABLE u(x)").unwrap();
    let mut rejected = false;
    loop {
        match first.step().unwrap() {
            StepResult::Done => break,
            StepResult::IO => {}
            other => panic!("unexpected result {other:?}"),
        }
        let result = second.step();
        assert!(is_rejected(&result), "second statement got {result:?}");
        rejected = true;
        io.step_one().unwrap();
    }
    assert!(rejected, "the first statement never waited for I/O");
    // The rejected statement runs after the first one ends.
    finish(&io, &mut second);
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    conn.execute("INSERT INTO u VALUES (1)").unwrap();
}

#[test]
fn two_write_statements_on_a_new_database() {
    two_write_statements("two-writes-new.db", &[]);
}

#[test]
fn two_write_statements_on_an_initialized_database() {
    two_write_statements("two-writes-initialized.db", &["CREATE TABLE seed(x)"]);
}

/// A write that joined the read transaction of a SELECT ends the transaction,
/// also when the SELECT ends while the write waits for page 1.
#[test]
fn reader_ends_while_a_write_transaction_starts() {
    for reset_reader in [true, false] {
        for reset_writer in [true, false] {
            let io = Arc::new(QueuedIo::new());
            let path = format!("reader-ends-in-start-{reset_reader}-{reset_writer}.db");
            let (db, conn) = open(&io, &path);
            let mut reader = conn
                .prepare(
                    "SELECT value, (SELECT count(*) FROM sqlite_schema) FROM generate_series(1, 2)",
                )
                .unwrap();
            assert!(matches!(reader.step().unwrap(), StepResult::Row));
            let mut writer = conn.prepare("CREATE TABLE t(x)").unwrap();
            step_to_first_write(&io, &mut writer);
            if reset_reader {
                reader.reset().unwrap();
            } else {
                assert!(matches!(reader.step().unwrap(), StepResult::Row));
                assert!(matches!(reader.step().unwrap(), StepResult::Done));
            }

            let observer = connect(&db);
            if reset_writer {
                writer.reset().unwrap();
                // The connection has no open transaction, so it sees the
                // table of the other connection and can write to it.
                observer.execute("CREATE TABLE t(x)").unwrap();
            } else {
                finish(&io, &mut writer);
            }
            conn.execute("INSERT INTO t VALUES (1)").unwrap();
            let rows: Vec<(i64,)> = observer.exec_rows("SELECT x FROM t");
            assert_eq!(rows, [(1,)], "{path}");
        }
    }
}

/// Every statement that can end a transaction, and every kind of statement
/// that another caller can run while the commit waits for I/O.
#[test]
fn other_statements_wait_for_a_commit_in_progress() {
    let commits: [(&[&str], &str); 4] = [
        (&[], "INSERT INTO seed VALUES (2)"),
        (&["BEGIN", "INSERT INTO seed VALUES (2)"], "COMMIT"),
        (&["SAVEPOINT s", "INSERT INTO seed VALUES (2)"], "RELEASE s"),
        (&[], "INSERT INTO aux.seed VALUES (2)"),
    ];
    let others = [
        "INSERT INTO seed VALUES (3)",
        "CREATE TABLE u(x)",
        "SELECT * FROM seed",
        "BEGIN",
        "BEGIN IMMEDIATE",
        "COMMIT",
        "ROLLBACK",
        "SAVEPOINT s2",
    ];
    for (case, (setup, commit)) in commits.into_iter().enumerate() {
        for (index, other) in others.into_iter().enumerate() {
            let io = Arc::new(QueuedIo::new());
            let path = format!("commit-in-progress-{case}-{index}.db");
            let (db, conn) = open(&io, &path);
            conn.execute(format!("ATTACH '{path}-aux' AS aux")).unwrap();
            conn.execute("CREATE TABLE seed(x)").unwrap();
            conn.execute("CREATE TABLE aux.seed(x)").unwrap();
            conn.execute("INSERT INTO seed VALUES (1)").unwrap();
            conn.execute("INSERT INTO aux.seed VALUES (1)").unwrap();
            for sql in setup {
                conn.execute(sql).unwrap();
            }

            let mut commit_stmt = conn.prepare(commit).unwrap();
            let mut other_stmt = conn.prepare(other).unwrap();
            step_to_first_write(&io, &mut commit_stmt);
            loop {
                let result = other_stmt.step();
                assert!(is_rejected(&result), "{other} in {commit}: {result:?}");
                io.step_one().unwrap();
                match commit_stmt.step().unwrap() {
                    StepResult::Done => break,
                    StepResult::IO => {}
                    result => panic!("{commit}: unexpected result {result:?}"),
                }
            }
            drop(other_stmt);

            let (main, aux) = if commit.contains("aux") {
                (1, 2)
            } else {
                (2, 1)
            };
            let rows: Vec<(i64, i64)> = conn
                .exec_rows("SELECT (SELECT count(*) FROM seed), (SELECT count(*) FROM aux.seed)");
            assert_eq!(rows, [(main, aux)], "{other} in {commit}");
            // The connection is back in autocommit mode with no open
            // transaction: another connection sees the next write.
            conn.execute("INSERT INTO seed VALUES (4)").unwrap();
            let observer = connect(&db);
            let rows: Vec<(i64,)> = observer.exec_rows("SELECT count(*) FROM seed");
            assert_eq!(rows, [(main + 1,)], "{other} in {commit}");
        }
    }
}

/// A reader that started before the commit continues after it.
#[test]
fn reader_continues_after_a_commit_in_progress() {
    let io = Arc::new(QueuedIo::new());
    let (_db, conn) = open(&io, "reader-and-commit.db");
    conn.execute("CREATE TABLE seed(x)").unwrap();
    conn.execute("INSERT INTO seed VALUES (1), (2)").unwrap();

    let mut reader = conn.prepare("SELECT x FROM seed").unwrap();
    assert!(matches!(reader.step().unwrap(), StepResult::Row));
    let mut writer = conn.prepare("CREATE TABLE t(x)").unwrap();
    step_to_first_write(&io, &mut writer);
    assert!(is_rejected(&reader.step()));
    finish(&io, &mut writer);

    assert!(matches!(reader.step().unwrap(), StepResult::Row));
    assert_eq!(reader.row().unwrap().get::<i64>(0).unwrap(), 2);
    finish(&io, &mut reader);
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
}

/// A reader that ends while another statement commits does not roll back the
/// transaction that they share.
#[test]
fn reader_that_ends_in_a_commit_keeps_the_transaction() {
    for insert in [
        "INSERT INTO seed VALUES (3)",
        "INSERT INTO aux.seed VALUES (3)",
    ] {
        for explicit in [false, true] {
            for drop_reader in [false, true] {
                let io = Arc::new(QueuedIo::new());
                let path = format!("reader-ends-{insert}-{explicit}-{drop_reader}.db");
                let (db, conn) = open(&io, &path);
                let observer = connect(&db);
                for conn in [&conn, &observer] {
                    conn.execute(format!("ATTACH '{path}-aux' AS aux")).unwrap();
                }
                conn.execute("CREATE TABLE seed(x)").unwrap();
                conn.execute("CREATE TABLE aux.seed(x)").unwrap();
                conn.execute("INSERT INTO seed VALUES (1), (2)").unwrap();

                let mut reader = conn.prepare("SELECT x FROM seed").unwrap();
                assert!(matches!(reader.step().unwrap(), StepResult::Row));
                let mut writer = if explicit {
                    conn.execute("BEGIN").unwrap();
                    conn.execute(insert).unwrap();
                    conn.prepare("COMMIT").unwrap()
                } else {
                    conn.prepare(insert).unwrap()
                };
                step_to_first_write(&io, &mut writer);
                if drop_reader {
                    drop(reader);
                } else {
                    reader.reset().unwrap();
                }
                finish(&io, &mut writer);

                let sql =
                    "SELECT count(*) FROM (SELECT x FROM seed UNION ALL SELECT x FROM aux.seed)";
                let rows: Vec<(i64,)> = observer.exec_rows(sql);
                assert_eq!(rows, [(3,)], "{path}");
                // The connection holds no lock.
                observer.execute(insert).unwrap();
                conn.execute(insert).unwrap();
            }
        }
    }
}

/// A statement whose commit failed, or that was reset during its commit, no
/// longer blocks the other statements. The failed statement is not reset.
#[test]
fn ended_commit_does_not_block_other_statements() {
    for fail in [true, false] {
        let io = Arc::new(QueuedIo::new());
        let (_db, conn) = open(&io, &format!("ended-commit-{fail}.db"));
        conn.execute("CREATE TABLE seed(x)").unwrap();

        let mut writer = conn.prepare("INSERT INTO seed VALUES (1)").unwrap();
        step_to_first_write(&io, &mut writer);
        if fail {
            io.step_at(0, true).unwrap();
            assert!(matches!(writer.step(), Err(LimboError::CompletionError(_))));
        } else {
            writer.reset().unwrap();
        }

        conn.execute("INSERT INTO seed VALUES (2)").unwrap();
        let rows: Vec<(i64,)> = conn.exec_rows("SELECT x FROM seed");
        assert_eq!(rows, [(2,)], "fail={fail}");
    }
}

/// BEGIN IMMEDIATE is the one writer of its connection from its first I/O
/// point to its end. It opens a write transaction on each attached database
/// too, and creates page 1 of a new one.
#[test]
fn begin_immediate_is_the_one_writer() {
    let cases: [(&[&str], &str, &str); 6] = [
        (&[], "BEGIN IMMEDIATE", "BEGIN IMMEDIATE"),
        (&[], "BEGIN IMMEDIATE", "CREATE TABLE aux.u(x)"),
        (&[], "CREATE TABLE aux.u(x)", "BEGIN IMMEDIATE"),
        (&[], "BEGIN IMMEDIATE", "SAVEPOINT s"),
        (&["BEGIN"], "BEGIN IMMEDIATE", "COMMIT"),
        (&["BEGIN"], "BEGIN IMMEDIATE", "ROLLBACK"),
    ];
    for seed in [true, false] {
        for (case, (setup, first, second)) in cases.into_iter().enumerate() {
            let io = Arc::new(QueuedIo::new());
            let path = format!("begin-immediate-{seed}-{case}.db");
            let (db, conn) = open(&io, &path);
            if seed {
                conn.execute("CREATE TABLE seed(x)").unwrap();
            }
            conn.execute(format!("ATTACH '{path}-aux' AS aux")).unwrap();
            for sql in setup {
                conn.execute(sql).unwrap();
            }
            let mut first_stmt = conn.prepare(first).unwrap();
            let mut second_stmt = conn.prepare(second).unwrap();
            let mut rejected = false;
            loop {
                match first_stmt.step() {
                    Ok(StepResult::IO) => {}
                    Ok(StepResult::Done) => break,
                    Err(LimboError::TransactionAlreadyActive) if !setup.is_empty() => break,
                    result => panic!("{first} before {second}: {result:?}"),
                }
                let result = second_stmt.step();
                assert!(is_rejected(&result), "{second} in {first}: {result:?}");
                rejected = true;
                io.step_one().unwrap();
            }
            assert!(rejected, "{first} never waited for I/O");

            // The first statement ended but is not reset. It no longer
            // blocks the writes of the connection.
            conn.execute("CREATE TABLE IF NOT EXISTS aux.u(x)").unwrap();
            conn.execute("CREATE TABLE t(x)").unwrap();
            if !conn.get_auto_commit() {
                conn.execute("COMMIT").unwrap();
            }
            let observer = connect(&db);
            observer.execute("INSERT INTO t VALUES (1)").unwrap();
        }
    }
}

/// Opens a database with two attached ones, and creates `table`. Nothing is in
/// `empty`, so BEGIN IMMEDIATE must create its page 1.
fn open_with_attached(
    io: &Arc<QueuedIo>,
    path: &str,
    table: &str,
) -> (Arc<Connection>, Arc<Connection>) {
    let (db, conn) = open(io, path);
    let observer = connect(&db);
    for conn in [&conn, &observer] {
        conn.execute(format!("ATTACH '{path}-aux' AS aux")).unwrap();
        conn.execute(format!("ATTACH '{path}-empty' AS empty"))
            .unwrap();
    }
    conn.execute(format!("CREATE TABLE {table}(x)")).unwrap();
    (conn, observer)
}

/// Another connection cannot write to a database that `open_with_attached` opens.
fn assert_databases_are_locked(other: &Arc<Connection>, path: &str) {
    for schema in ["main", "aux", "empty"] {
        let result = other.execute(format!("CREATE TABLE {schema}.other(x)"));
        assert!(
            matches!(result, Err(LimboError::Busy)),
            "{path}: {schema} is not locked: {result:?}"
        );
    }
}

fn assert_databases_are_unlocked(other: &Arc<Connection>) {
    for schema in ["main", "aux", "empty"] {
        let sql = format!("CREATE TABLE {schema}.other(x)");
        other.execute(sql).unwrap();
    }
}

/// BEGIN IMMEDIATE uses the transaction of an INSERT that has more rows to
/// return, and locks the databases that the INSERT has not locked. The INSERT
/// cannot end the transaction while BEGIN waits for I/O.
#[test]
fn begin_immediate_locks_the_databases_that_the_active_writer_did_not_lock() {
    for begin_sql in ["BEGIN IMMEDIATE", "BEGIN EXCLUSIVE"] {
        for table in ["main.t", "aux.t", "temp.t"] {
            let io = Arc::new(QueuedIo::new());
            let path = format!("begin-joins-{begin_sql}-{table}.db");
            let (conn, observer) = open_with_attached(&io, &path, table);
            let insert_sql = format!("INSERT INTO {table} VALUES (1), (2) RETURNING x");
            let mut insert = conn.prepare(insert_sql).unwrap();
            step_to_row(&io, &mut insert);

            let mut begin = conn.prepare(begin_sql).unwrap();
            let mut select = conn.prepare(format!("SELECT x FROM {table}")).unwrap();
            let mut waited = false;
            while matches!(begin.step().unwrap(), StepResult::IO) {
                for (name, stmt) in [("INSERT", &mut insert), ("SELECT", &mut select)] {
                    let result = stmt.step();
                    assert!(is_rejected(&result), "{path}: {name} got {result:?}");
                }
                waited = true;
                io.step_one().unwrap();
            }
            assert!(waited, "{path}: BEGIN never waited for I/O");
            assert!(!conn.get_auto_commit());
            assert_eq!(finish_rows(&io, &mut insert), [2], "{path}");

            assert_databases_are_locked(&observer, &path);
            if table != "temp.t" {
                let count: Vec<(i64,)> =
                    observer.exec_rows(&format!("SELECT count(*) FROM {table}"));
                assert_eq!(count, [(0,)], "{path}: the INSERT must not commit");
            }
            conn.execute("COMMIT").unwrap();
            assert_eq!(finish_rows(&io, &mut select), [1, 2], "{path}");
            assert_databases_are_unlocked(&observer);
        }
    }
}

/// The caller resets the INSERT or the BEGIN at each I/O point of a BEGIN
/// IMMEDIATE that uses the transaction of the INSERT.
#[test]
fn reset_while_begin_immediate_uses_the_transaction_of_a_writer() {
    for table in ["main.t", "aux.t", "temp.t"] {
        for reset_begin in [false, true] {
            for wait in 1.. {
                let io = Arc::new(QueuedIo::new());
                let path = format!("begin-joins-reset-{table}-{reset_begin}-{wait}.db");
                let (conn, observer) = open_with_attached(&io, &path, table);
                let insert_sql = format!("INSERT INTO {table} VALUES (1), (2) RETURNING x");
                let mut insert = conn.prepare(insert_sql).unwrap();
                step_to_row(&io, &mut insert);
                let mut begin = conn.prepare("BEGIN IMMEDIATE").unwrap();
                if !step_to_wait(&io, &mut begin, wait) {
                    assert!(wait > 1, "{path}: BEGIN never waited for I/O");
                    break;
                }

                if reset_begin {
                    begin.reset().unwrap();
                    assert_eq!(finish_rows(&io, &mut insert), [2], "{path}");
                    assert!(conn.get_auto_commit());
                } else {
                    // The INSERT has returned a row, so its reset commits it.
                    insert.reset().unwrap();
                    finish(&io, &mut begin);
                    assert!(!conn.get_auto_commit());
                    assert_databases_are_locked(&observer, &path);
                    conn.execute("ROLLBACK").unwrap();
                }
                let rows: Vec<(i64,)> = conn.exec_rows(&format!("SELECT x FROM {table}"));
                assert_eq!(rows, [(1,), (2,)], "{path}");
                assert_databases_are_unlocked(&observer);
            }
        }
    }
}

/// The caller interrupts a BEGIN IMMEDIATE that uses the transaction of an
/// INSERT, at each I/O point of the BEGIN. The other statements can run before
/// the caller resets the BEGIN.
#[test]
fn interrupt_of_begin_immediate_that_uses_the_transaction_of_a_writer() {
    for table in ["main.t", "aux.t", "temp.t"] {
        for step_again in [false, true] {
            for wait in 1.. {
                let io = Arc::new(QueuedIo::new());
                let path = format!("begin-joins-interrupt-{table}-{step_again}-{wait}.db");
                let (conn, observer) = open_with_attached(&io, &path, table);
                let insert_sql = format!("INSERT INTO {table} VALUES (1), (2) RETURNING x");
                let mut insert = conn.prepare(insert_sql).unwrap();
                step_to_row(&io, &mut insert);
                let mut begin = conn.prepare("BEGIN IMMEDIATE").unwrap();
                if !step_to_wait(&io, &mut begin, wait) {
                    assert!(wait > 1, "{path}: BEGIN never waited for I/O");
                    break;
                }

                begin.interrupt();
                let result = step_past_io(&io, &mut begin).unwrap();
                assert!(matches!(result, StepResult::Interrupt), "{path}");
                assert!(conn.get_auto_commit());
                let mut select = conn.prepare(format!("SELECT x FROM {table}")).unwrap();
                assert_eq!(finish_rows(&io, &mut select), [1, 2], "{path}");
                assert_eq!(finish_rows(&io, &mut insert), [2], "{path}");

                if step_again {
                    finish(&io, &mut begin);
                    assert!(!conn.get_auto_commit());
                    assert_databases_are_locked(&observer, &path);
                    conn.execute("ROLLBACK").unwrap();
                }
                let rows: Vec<(i64,)> = conn.exec_rows(&format!("SELECT x FROM {table}"));
                assert_eq!(rows, [(1,), (2,)], "{path}");
                assert_databases_are_unlocked(&observer);
            }
        }
    }
}

/// Each I/O request of a BEGIN IMMEDIATE that uses the transaction of an INSERT
/// fails. The INSERT keeps its rows and continues before the BEGIN is reset.
#[test]
fn failed_begin_immediate_keeps_the_transaction_of_a_writer() {
    for table in ["main.t", "aux.t", "temp.t"] {
        for wait in 1.. {
            let io = Arc::new(QueuedIo::new());
            let path = format!("begin-joins-failed-{table}-{wait}.db");
            let (conn, observer) = open_with_attached(&io, &path, table);
            let insert_sql = format!("INSERT INTO {table} VALUES (1), (2) RETURNING x");
            let mut insert = conn.prepare(insert_sql).unwrap();
            step_to_row(&io, &mut insert);
            let mut begin = conn.prepare("BEGIN IMMEDIATE").unwrap();
            if !step_to_wait(&io, &mut begin, wait) {
                assert!(wait > 1, "{path}: BEGIN never waited for I/O");
                break;
            }

            io.step_at(0, true).unwrap();
            let result = step_past_io(&io, &mut begin);
            assert!(
                matches!(result, Err(LimboError::CompletionError(_))),
                "{path}: {result:?}"
            );
            assert_eq!(finish_rows(&io, &mut insert), [2], "{path}");
            // The reset reports the failed request again.
            assert!(begin.reset().is_err(), "{path}");
            finish(&io, &mut begin);
            assert_databases_are_locked(&observer, &path);
            conn.execute("ROLLBACK").unwrap();
            let rows: Vec<(i64,)> = conn.exec_rows(&format!("SELECT x FROM {table}"));
            assert_eq!(rows, [(1,), (2,)], "{path}");
        }
    }
}

/// The caller resets an INSERT that has written nothing or only a part of its
/// rows, while a BEGIN IMMEDIATE that uses its transaction waits for I/O. The
/// INSERT rolls back, and BEGIN opens its own transaction.
#[test]
fn begin_immediate_continues_after_the_active_writer_rolls_back() {
    let mut joined = 0;
    for insert_waits in 1.. {
        let io = Arc::new(QueuedIo::new());
        let path = format!("begin-joins-rollback-{insert_waits}.db");
        let (setup, observer) = open_with_attached(&io, &path, "main.t");
        setup.execute("CREATE TABLE u(x)").unwrap();
        setup.execute("INSERT INTO u VALUES (1), (2)").unwrap();
        // The page cache of this connection is empty.
        let conn = observer;
        let mut insert = conn.prepare("INSERT INTO t SELECT x FROM u").unwrap();
        conn.get_pager().clear_page_cache(false);
        if !step_to_wait(&io, &mut insert, insert_waits) {
            break;
        }
        let mut begin = conn.prepare("BEGIN IMMEDIATE").unwrap();
        match begin.step() {
            Ok(StepResult::IO) => joined += 1,
            Err(LimboError::StatementsInProgress(_)) => continue,
            result => panic!("{path}: BEGIN got {result:?}"),
        }
        insert.reset().unwrap();
        finish(&io, &mut begin);
        assert_databases_are_locked(&setup, &path);
        conn.execute("INSERT INTO t VALUES (3)").unwrap();
        conn.execute("COMMIT").unwrap();
        let rows: Vec<(i64,)> = setup.exec_rows("SELECT x FROM t");
        assert_eq!(rows, [(3,)], "{path}");
    }
    assert!(joined > 0, "BEGIN never used the transaction of the INSERT");
}

/// BEGIN IMMEDIATE is busy on an attached database while it uses the
/// transaction of an INSERT. The INSERT then commits and releases its locks,
/// so BEGIN must lock every database again when it retries.
#[test]
fn busy_begin_immediate_locks_again_after_the_active_writer_commits() {
    for next_writer in [false, true] {
        let io = Arc::new(QueuedIo::new());
        let path = format!("begin-joins-busy-{next_writer}.db");
        let (conn, blocker) = open_with_attached(&io, &path, "main.t");
        conn.execute("CREATE TABLE aux.u(x)").unwrap();
        blocker.execute("BEGIN").unwrap();
        blocker.execute("INSERT INTO aux.u VALUES (1)").unwrap();

        let insert_sql = "INSERT INTO t VALUES (1), (2) RETURNING x";
        let mut insert = conn.prepare(insert_sql).unwrap();
        step_to_row(&io, &mut insert);
        let mut begin = conn.prepare("BEGIN IMMEDIATE").unwrap();
        step_to_busy(&io, &mut begin);
        assert_eq!(finish_rows(&io, &mut insert), [2]);
        assert!(conn.get_auto_commit());
        blocker.execute("COMMIT").unwrap();
        let rows: Vec<(i64,)> = blocker.exec_rows("SELECT x FROM t");
        assert_eq!(rows, [(1,), (2,)], "the INSERT committed");

        // The retry can use the transaction of another write statement.
        let mut next = conn
            .prepare("INSERT INTO aux.u VALUES (3), (4) RETURNING x")
            .unwrap();
        if next_writer {
            step_to_row(&io, &mut next);
        }
        finish(&io, &mut begin);
        for table in ["t", "aux.u"] {
            let result = blocker.execute(format!("INSERT INTO {table} VALUES (5)"));
            assert!(
                matches!(result, Err(LimboError::Busy)),
                "{path}: {table} is not locked: {result:?}"
            );
        }
        if next_writer {
            assert_eq!(finish_rows(&io, &mut next), [4]);
        }
        conn.execute("COMMIT").unwrap();
        blocker.execute("INSERT INTO t VALUES (5)").unwrap();
    }
}

/// Two statements that wait for the same read of page 1. Another connection
/// has committed, so page 1 is no longer in the page cache.
#[test]
fn statements_wait_for_the_same_header_page() {
    let select = "SELECT count(*) FROM t";
    let pairs = [
        ("INSERT INTO t VALUES (3)", select),
        ("BEGIN IMMEDIATE", select),
        (select, select),
        (select, "INSERT INTO t VALUES (3)"),
        (select, "BEGIN IMMEDIATE"),
    ];
    for (case, (first, second)) in pairs.into_iter().enumerate() {
        for reset_first in [false, true] {
            let io = Arc::new(QueuedIo::new());
            let (db, conn) = open(&io, &format!("header-page-{case}-{reset_first}.db"));
            conn.execute("CREATE TABLE t(x)").unwrap();
            conn.execute("INSERT INTO t VALUES (1)").unwrap();
            let other = connect(&db);
            other.execute("INSERT INTO t VALUES (2)").unwrap();

            let mut first_stmt = conn.prepare(first).unwrap();
            let mut second_stmt = conn.prepare(second).unwrap();
            assert!(matches!(first_stmt.step().unwrap(), StepResult::IO));
            assert!(io
                .pending_events()
                .iter()
                .any(|event| event.kind == QueuedIoOpKind::Pread));
            assert!(matches!(second_stmt.step().unwrap(), StepResult::IO));
            if reset_first {
                first_stmt.reset().unwrap();
            }
            for (sql, stmt) in [(second, &mut second_stmt), (first, &mut first_stmt)] {
                for count in finish_rows(&io, stmt) {
                    assert!((2..=3).contains(&count), "{sql} counted {count}");
                }
            }
            if !conn.get_auto_commit() {
                conn.execute("COMMIT").unwrap();
            }
            let inserted = first.starts_with("INSERT") || second.starts_with("INSERT");
            let rows: Vec<(i64,)> = other.exec_rows(select);
            assert_eq!(rows, [(2 + i64::from(inserted),)], "{first}, {second}");
        }
    }
}

/// The page cache is cleared after a statement started to read page 1 and
/// before it uses the page. The other statements read the page again.
#[test]
fn page_cache_is_cleared_while_a_statement_reads_the_header_page() {
    let select = "SELECT x FROM t";
    for next in [select, "BEGIN IMMEDIATE"] {
        let io = Arc::new(QueuedIo::new());
        let (db, conn) = open(&io, &format!("header-page-cleared-{next}.db"));
        conn.execute("CREATE TABLE t(x)").unwrap();
        conn.execute("INSERT INTO t VALUES (1), (2)").unwrap();
        let other = connect(&db);

        // This SELECT has no b-tree cursor that is between two rows, so it can
        // end after the cache is cleared. Its end ends the read transaction.
        let mut first = conn
            .prepare("SELECT value, (SELECT count(*) FROM t) FROM generate_series(1, 2)")
            .unwrap();
        assert!(matches!(first.step().unwrap(), StepResult::Row));
        other.execute("UPDATE t SET x = x + 10").unwrap();
        // This SELECT runs to its end, which ends the read transaction. The
        // next statement starts a new one, so it reads page 1 again.
        let rows: Vec<(i64,)> = conn.exec_rows(select);
        assert_eq!(rows, [(1,), (2,)]);
        let mut waiting = conn.prepare(select).unwrap();
        assert!(matches!(waiting.step().unwrap(), StepResult::IO));
        other.execute("UPDATE t SET x = x + 10").unwrap();
        finish_rows(&io, &mut first);

        let mut next_stmt = conn.prepare(next).unwrap();
        finish_rows(&io, &mut next_stmt);
        if !conn.get_auto_commit() {
            conn.execute("ROLLBACK").unwrap();
        }
        assert_eq!(finish_rows(&io, &mut waiting), [21, 22], "{next}");
    }
}

/// A SELECT loses its snapshot, because another SELECT of the connection ends
/// the read transaction and a third one starts a transaction on newer data.
/// The first SELECT fails: with its other rows from the new data, its result
/// would mix two snapshots.
#[test]
fn new_snapshot_fails_a_scan_of_the_old_snapshot() {
    let io = Arc::new(QueuedIo::new());
    let (db, conn) = open(&io, "new-snapshot-in-scan.db");
    conn.execute("CREATE TABLE t(x)").unwrap();
    conn.execute("INSERT INTO t VALUES (1), (2)").unwrap();
    let other = connect(&db);

    let mut first = conn.prepare("SELECT x FROM t").unwrap();
    step_to_row(&io, &mut first);
    other.execute("UPDATE t SET x = x + 10").unwrap();
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT x FROM t");
    assert_eq!(rows, [(1,), (2,)]);
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT x FROM t");
    assert_eq!(rows, [(11,), (12,)]);
    let result = step_past_io(&io, &mut first);
    assert!(
        matches!(result, Err(LimboError::CursorPositionLost)),
        "{result:?}"
    );
}

/// The INSERT statements that a loop runs for the rows of a SELECT checkpoint
/// the WAL and then restart it. No other connection commits, so the SELECT
/// still returns each row. A checkpoint of another connection changes no row
/// either.
#[test]
fn scan_continues_after_a_checkpoint() {
    for (name, setup, checkpoint_from_other) in [
        ("auto", "PRAGMA wal_autocheckpoint = 5", false),
        ("other", "PRAGMA wal_autocheckpoint = 0", true),
    ] {
        for sql in SCANS {
            let io = Arc::new(QueuedIo::new());
            let (db, conn) = open(&io, &format!("checkpoint-in-scan-{name}.db"));
            create_scan_table(&conn, "main");
            conn.execute("CREATE TABLE w(x)").unwrap();
            conn.execute(setup).unwrap();
            let other = connect(&db);
            let mut insert = conn
                .prepare("INSERT INTO w VALUES (zeroblob(3000))")
                .unwrap();
            let mut select = conn.prepare(sql).unwrap();
            let mut rows: Vec<i64> = Vec::new();
            while let StepResult::Row = step_past_io(&io, &mut select).unwrap() {
                rows.push(select.row().unwrap().get(0).unwrap());
                for _ in 0..3 {
                    finish(&io, &mut insert);
                    insert.reset().unwrap();
                }
                if checkpoint_from_other {
                    let mode = ["PASSIVE", "RESTART", "TRUNCATE"][rows.len() % 3];
                    let checkpoint: Vec<(i64, i64, i64)> =
                        other.exec_rows(&format!("PRAGMA wal_checkpoint({mode})"));
                    assert_eq!(checkpoint[0].0, 0, "the checkpoint is busy");
                }
            }
            assert_eq!(rows, scan_result(sql), "{name}, {sql}");
            let written: Vec<(i64,)> = conn.exec_rows("SELECT count(*) FROM w");
            assert_eq!(written, [(3 * SCAN_ROWS,)]);
            let check: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
            assert_eq!(check, [("ok".to_string(),)]);
        }
    }
}

/// ROLLBACK ends the wait of a SELECT for page 1, but the read is still in
/// progress. A statement that is prepared again reads page 1 in a blocking
/// loop, and this loop must run the read.
#[test]
fn blocking_read_waits_for_the_header_page_of_another_statement() {
    let io = Arc::new(QueuedIo::new());
    let (db, setup) = open(&io, "blocking-header-read.db");
    setup.execute("CREATE TABLE t(x)").unwrap();
    setup.execute("INSERT INTO t VALUES (1)").unwrap();
    let conn = connect(&db);
    let mut select = conn.prepare("SELECT x FROM t").unwrap();
    let mut stale = conn.prepare("SELECT x + 1 FROM t").unwrap();
    conn.execute("PRAGMA foreign_keys = ON").unwrap();
    conn.get_pager().clear_page_cache(false);
    conn.execute("BEGIN").unwrap();
    assert!(step_to_wait(&io, &mut select, 1));
    assert_eq!(io.pending_events().len(), 1);
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(finish_rows(&io, &mut stale), [2]);
}

/// BEGIN IMMEDIATE that is busy on an attached database keeps its write
/// transaction on the main database, so it is still the one writer.
#[test]
fn busy_begin_immediate_is_the_one_writer() {
    for retry in [true, false] {
        let io = Arc::new(QueuedIo::new());
        let path = format!("busy-begin-immediate-{retry}.db");
        let (db, conn) = open(&io, &path);
        let blocker = connect(&db);
        for conn in [&conn, &blocker] {
            conn.execute(format!("ATTACH '{path}-aux' AS aux")).unwrap();
        }
        conn.execute("CREATE TABLE seed(x)").unwrap();
        conn.execute("CREATE TABLE aux.seed(x)").unwrap();
        blocker.execute("BEGIN").unwrap();
        blocker.execute("INSERT INTO aux.seed VALUES (1)").unwrap();

        let mut begin = conn.prepare("BEGIN IMMEDIATE").unwrap();
        step_to_busy(&io, &mut begin);
        let mut insert = conn.prepare("INSERT INTO seed VALUES (1)").unwrap();
        let result = insert.step();
        assert!(is_rejected(&result), "INSERT got {result:?}");
        blocker.execute("ROLLBACK").unwrap();

        if retry {
            finish(&io, &mut begin);
            // The main database is locked since the first attempt.
            assert!(matches!(
                blocker.execute("INSERT INTO seed VALUES (2)"),
                Err(LimboError::Busy)
            ));
            finish(&io, &mut insert);
            conn.execute("COMMIT").unwrap();
        } else {
            begin.reset().unwrap();
        }
        blocker.execute("INSERT INTO seed VALUES (2)").unwrap();
    }
}

/// A SELECT that runs while the first write to a new database waits for
/// page 1 reads an empty database, and does not end the transaction that the
/// write opens. The SELECT starts at each I/O point of the other statement.
#[test]
fn select_while_a_write_transaction_starts() {
    let starts: [(&[&str], &str); 3] = [
        (&[], "CREATE TABLE t(x)"),
        (&["BEGIN"], "CREATE TABLE t(x)"),
        (&[], "BEGIN IMMEDIATE"),
    ];
    for (case, (setup, start)) in starts.into_iter().enumerate() {
        for wait in 1.. {
            let io = Arc::new(QueuedIo::new());
            let (_db, conn) = open(&io, &format!("select-and-start-{case}-{wait}.db"));
            for sql in setup {
                conn.execute(sql).unwrap();
            }
            let mut start_stmt = conn.prepare(start).unwrap();
            let mut select = conn.prepare("SELECT * FROM sqlite_schema").unwrap();
            if !step_to_wait(&io, &mut start_stmt, wait) {
                assert!(wait > 2, "{start} never waited for I/O");
                break;
            }
            match step_past_io(&io, &mut select) {
                Ok(StepResult::Done) => {}
                // The write is in its commit already.
                Err(LimboError::StatementsInProgress(_)) => {}
                result => panic!("SELECT in {start} at I/O point {wait}: {result:?}"),
            }
            drop(select);
            finish(&io, &mut start_stmt);
            drop(start_stmt);
            if !conn.get_auto_commit() {
                conn.execute("COMMIT").unwrap();
            }
            conn.execute("CREATE TABLE IF NOT EXISTS t(x)").unwrap();
            conn.execute("INSERT INTO t VALUES (1)").unwrap();
        }
    }
}

/// COMMIT and ROLLBACK are rejected while a statement of the transaction
/// waits for its write transaction. BEGIN IMMEDIATE fails in the end, because
/// a transaction is open, but it opens the write transaction first.
#[test]
fn commit_while_a_write_transaction_starts() {
    for start in ["CREATE TABLE t(x)", "BEGIN IMMEDIATE"] {
        for end in ["COMMIT", "ROLLBACK"] {
            let io = Arc::new(QueuedIo::new());
            let (_db, conn) = open(&io, &format!("{end}-and-{start}.db"));
            conn.execute("BEGIN").unwrap();
            let mut start_stmt = conn.prepare(start).unwrap();
            step_to_first_write(&io, &mut start_stmt);
            let mut end_stmt = conn.prepare(end).unwrap();
            let result = end_stmt.step();
            assert!(is_rejected(&result), "{end} in {start}: {result:?}");
            match step_past_io(&io, &mut start_stmt) {
                Ok(StepResult::Done) | Err(LimboError::TransactionAlreadyActive) => {}
                result => panic!("{start}: {result:?}"),
            }
            drop(end_stmt);
            conn.execute(end).unwrap();
            conn.execute("CREATE TABLE IF NOT EXISTS t(x)").unwrap();
            conn.execute("INSERT INTO t VALUES (1)").unwrap();
        }
    }
}

/// A statement that is reset while it waits for its write transaction has
/// written nothing. The open transaction continues, and it can commit.
#[test]
fn reset_while_a_write_transaction_starts() {
    for start in ["CREATE TABLE t(x)", "BEGIN IMMEDIATE"] {
        for next in ["SELECT * FROM sqlite_schema", "CREATE TABLE u(x)"] {
            let io = Arc::new(QueuedIo::new());
            let (db, conn) = open(&io, &format!("reset-{start}-{next}.db"));
            conn.execute("BEGIN").unwrap();
            let mut start_stmt = conn.prepare(start).unwrap();
            step_to_first_write(&io, &mut start_stmt);
            start_stmt.reset().unwrap();

            let mut next_stmt = conn.prepare(next).unwrap();
            finish(&io, &mut next_stmt);
            conn.execute("COMMIT").unwrap();

            let observer = connect(&db);
            let rows: Vec<(i64,)> = observer.exec_rows("SELECT count(*) FROM sqlite_schema");
            assert_eq!(rows, [(i64::from(next.starts_with("CREATE")),)]);
            observer.execute("CREATE TABLE v(x)").unwrap();
        }
    }
}

/// The same with a SELECT that shares the read transaction of the statement
/// that is reset.
#[test]
fn reset_while_a_write_transaction_starts_keeps_a_reader() {
    for start in ["CREATE TABLE t(x)", "BEGIN IMMEDIATE"] {
        let io = Arc::new(QueuedIo::new());
        let (db, conn) = open(&io, &format!("reset-with-reader-{start}.db"));
        let mut start_stmt = conn.prepare(start).unwrap();
        step_to_first_write(&io, &mut start_stmt);
        let mut reader = conn
            .prepare(
                "SELECT value, (SELECT count(*) FROM sqlite_schema) FROM generate_series(1, 2)",
            )
            .unwrap();
        assert!(matches!(reader.step().unwrap(), StepResult::Row));
        start_stmt.reset().unwrap();
        assert!(matches!(reader.step().unwrap(), StepResult::Row));
        finish(&io, &mut reader);

        conn.execute("CREATE TABLE u(x)").unwrap();
        let observer = connect(&db);
        observer.execute("INSERT INTO u VALUES (1)").unwrap();
    }
}

/// A read fails while an INSERT and a SELECT of one connection take turns. The
/// failed statement does not end the transaction of the other one: an INSERT
/// that reports success keeps its row.
#[test]
fn failed_read_keeps_the_transaction_of_a_write() {
    for explicit in [false, true] {
        let mut select_failed_alone = false;
        for insert_first in [false, true] {
            for failed_read in 0.. {
                let io = Arc::new(QueuedIo::new());
                let path = format!("failed-read-{explicit}-{insert_first}-{failed_read}.db");
                let (db, setup) = open(&io, &path);
                setup.execute("CREATE TABLE t(x)").unwrap();
                setup.execute("CREATE TABLE u(x)").unwrap();
                setup.execute("INSERT INTO u VALUES (1), (2)").unwrap();

                // The page cache of a new connection is empty.
                let conn = connect(&db);
                let mut insert = conn.prepare("INSERT INTO t VALUES (1)").unwrap();
                let mut select = conn.prepare("SELECT x FROM u").unwrap();
                conn.get_pager().clear_page_cache(false);
                if explicit {
                    conn.execute("BEGIN").unwrap();
                }

                let mut inserted = None;
                let mut selected = None;
                let mut reads = 0;
                let mut insert_turn = insert_first;
                while inserted.is_none() || selected.is_none() {
                    let (stmt, ended) = if insert_turn {
                        (&mut insert, &mut inserted)
                    } else {
                        (&mut select, &mut selected)
                    };
                    insert_turn = !insert_turn;
                    if ended.is_none() {
                        match stmt.step() {
                            Ok(StepResult::Done) => *ended = Some(true),
                            Ok(StepResult::IO | StepResult::Row) => {}
                            Err(LimboError::StatementsInProgress(_)) => {}
                            Err(LimboError::CompletionError(_)) => {
                                *ended = Some(false);
                                if explicit && inserted.is_none() {
                                    assert!(!conn.get_auto_commit(), "{path}");
                                }
                            }
                            result => panic!("{path}: unexpected result {result:?}"),
                        }
                    }
                    // Both statements wait before a request ends.
                    if insert_turn != insert_first {
                        continue;
                    }
                    let is_read = io
                        .pending_events()
                        .first()
                        .is_some_and(|event| event.kind == QueuedIoOpKind::Pread);
                    io.step_at(0, is_read && reads == failed_read).unwrap();
                    reads += usize::from(is_read);
                }
                drop(insert);
                drop(select);

                let inserted = inserted.unwrap();
                // As in SQLite, a read that fails after the INSERT ended rolls
                // back the explicit transaction.
                let mut kept = inserted;
                if !conn.get_auto_commit() {
                    conn.execute("COMMIT").unwrap();
                } else if explicit {
                    kept = false;
                }
                let observer = connect(&db);
                let rows: Vec<(i64,)> = observer.exec_rows("SELECT count(*) FROM t");
                assert_eq!(rows, [(i64::from(kept),)], "{path}");
                // The connection holds no lock.
                observer.execute("INSERT INTO t VALUES (2)").unwrap();
                conn.execute("INSERT INTO t VALUES (3)").unwrap();

                select_failed_alone |= kept && selected == Some(false);
                if reads <= failed_read {
                    break;
                }
            }
        }
        assert!(select_failed_alone, "no read failed only the SELECT");
    }
}

/// A SELECT that fails before it starts to read does not end the read
/// transaction of another SELECT.
#[test]
fn failed_read_keeps_the_snapshot_of_a_reader() {
    let io = Arc::new(QueuedIo::new());
    let (db, conn) = open(&io, "failed-read-and-reader.db");
    conn.execute("CREATE TABLE t(x)").unwrap();
    conn.execute("INSERT INTO t VALUES (1), (2)").unwrap();

    // Between its rows, this SELECT needs no page that is in the cache.
    let mut reader = conn
        .prepare("SELECT value, (SELECT count(*) FROM t) FROM generate_series(1, 2)")
        .unwrap();
    assert!(matches!(reader.step().unwrap(), StepResult::Row));
    let mut failed = conn.prepare("SELECT x FROM t").unwrap();
    conn.get_pager().clear_page_cache(false);
    assert!(matches!(failed.step().unwrap(), StepResult::IO));
    io.step_at(0, true).unwrap();
    assert!(matches!(failed.step(), Err(LimboError::CompletionError(_))));
    drop(failed);

    let pager = conn.get_pager();
    assert!(pager.holds_read_lock());
    let observer = connect(&db);
    observer.execute("INSERT INTO t VALUES (3)").unwrap();
    assert_eq!(finish_rows(&io, &mut reader), [2]);
    assert!(!pager.holds_read_lock());
}

/// A SELECT that ends in the middle of its scan does not end the read
/// transaction of another SELECT. Another connection then cannot truncate the
/// WAL and change the pages that the open SELECT still reads.
#[test]
fn reader_that_ends_in_its_scan_keeps_the_snapshot_of_a_reader() {
    for end in ["error", "reset", "drop"] {
        let io = Arc::new(QueuedIo::new());
        let path = format!("reader-ends-in-scan-{end}.db");
        let (db, setup) = open(&io, &path);
        for table in ["t", "u"] {
            setup.execute(format!("CREATE TABLE {table}(x)")).unwrap();
            let rows = "SELECT randomblob(3000) FROM generate_series(1, 50)";
            setup
                .execute(format!("INSERT INTO {table} {rows}"))
                .unwrap();
        }

        // The page cache of a new connection is empty.
        let conn = connect(&db);
        let mut reader = conn.prepare("SELECT length(x) FROM t").unwrap();
        let mut ending = conn.prepare("SELECT length(x) FROM u").unwrap();
        for stmt in [&mut reader, &mut ending] {
            step_to_row(&io, stmt);
        }
        if end == "error" {
            loop {
                match ending.step() {
                    Ok(StepResult::Row) => {}
                    Ok(StepResult::IO) => drop(io.step_at(0, true).unwrap()),
                    Err(LimboError::CompletionError(_)) => break,
                    other => panic!("the read did not fail: {other:?}"),
                }
            }
        } else if end == "reset" {
            ending.reset().unwrap();
        } else {
            drop(ending);
        }
        assert!(conn.get_pager().holds_read_lock(), "{end}");

        let other = connect(&db);
        other.execute("DELETE FROM t WHERE rowid > 5").unwrap();
        let _ = other.execute("PRAGMA wal_checkpoint(TRUNCATE)");
        assert_eq!(finish_rows(&io, &mut reader), [3000; 49], "{end}");
        assert!(!conn.get_pager().holds_read_lock(), "{end}");
    }
}

/// A write that ends after it locked the database, and before it wrote,
/// releases the lock and leaves the read transaction to an open SELECT.
#[test]
fn write_that_ends_before_it_writes_keeps_the_snapshot_of_a_reader() {
    for fail in [true, false] {
        let io = Arc::new(QueuedIo::new());
        let (db, conn) = open(&io, &format!("ended-start-and-reader-{fail}.db"));
        conn.execute("CREATE TABLE t(x)").unwrap();
        conn.execute("INSERT INTO t VALUES (1), (2)").unwrap();

        // Between its rows, this SELECT needs no page that is in the cache.
        let mut reader = conn
            .prepare("SELECT value, (SELECT count(*) FROM t) FROM generate_series(1, 2)")
            .unwrap();
        step_to_row(&io, &mut reader);
        let mut insert = conn.prepare("INSERT INTO t VALUES (3)").unwrap();
        let pager = conn.get_pager();
        pager.clear_page_cache(false);
        assert!(matches!(insert.step().unwrap(), StepResult::IO));
        assert!(pager.holds_write_lock());
        if fail {
            io.step_at(0, true).unwrap();
            assert!(matches!(insert.step(), Err(LimboError::CompletionError(_))));
        } else {
            insert.reset().unwrap();
        }
        assert!(pager.holds_read_lock());
        assert!(!pager.holds_write_lock());

        let other = connect(&db);
        other.execute("INSERT INTO t VALUES (4)").unwrap();
        assert_eq!(finish_rows(&io, &mut reader), [2]);
        assert!(!pager.holds_read_lock());
        let rows: Vec<(i64,)> = conn.exec_rows("SELECT x FROM t");
        assert_eq!(rows, [(1,), (2,), (4,)]);
    }
}

/// A write whose commit fails rolls back while a SELECT is open. With this
/// back end the commit fails in its first call, before it waits for I/O.
#[test]
fn failed_commit_rolls_back_while_a_reader_is_open() {
    for table in ["main.t", "aux.t"] {
        let io = Arc::new(UnreliableIo::new());
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("main.db");
        let aux_path = dir.path().join("aux.db");
        let (path, aux_path) = (path.to_str().unwrap(), aux_path.to_str().unwrap());
        let (db, conn) = open(&io, path);
        let attach = format!("ATTACH '{aux_path}' AS aux");
        conn.execute(&attach).unwrap();
        // Without this, a failed fsync panics.
        conn.execute("PRAGMA data_sync_retry = 1").unwrap();
        conn.execute("CREATE TABLE seed(x)").unwrap();
        conn.execute("INSERT INTO seed VALUES (1), (2)").unwrap();
        conn.execute(format!("CREATE TABLE {table}(x)")).unwrap();
        conn.execute(format!("INSERT INTO {table} VALUES (1), (2)"))
            .unwrap();

        let mut reader = conn.prepare("SELECT x FROM seed").unwrap();
        assert!(matches!(reader.step().unwrap(), StepResult::Row));
        let written = if table == "main.t" { path } else { aux_path };
        io.fail_next_sync(&format!("{written}-wal"), SyncFailure::Returned);
        let result = conn.execute(format!("INSERT INTO {table} VALUES (3)"));
        assert!(
            matches!(result, Err(LimboError::CompletionError(_))),
            "{table}: {result:?}"
        );
        drop(reader);

        let observer = connect(&db);
        observer.execute(&attach).unwrap();
        for conn in [observer, conn] {
            let rows: Vec<(i64,)> = conn.exec_rows(&format!("SELECT x FROM {table} WHERE x < 4"));
            assert_eq!(rows, [(1,), (2,)], "{table}");
            conn.execute(format!("INSERT INTO {table} VALUES (4)"))
                .unwrap();
        }
    }
}

/// A SELECT that moves to its first row waits for a page read, and a write is
/// rolled back in that time. The rollback drops the pages that the SELECT has
/// visited, so the SELECT must start its move again.
#[test]
fn rollback_while_a_reader_moves_to_its_first_row() {
    let key = |x: &str| format!("printf('%03d', {x}) || hex(zeroblob(3000))");
    let selects = [
        ("SELECT x FROM t ORDER BY x LIMIT 1".to_string(), 1),
        ("SELECT x FROM t ORDER BY x DESC LIMIT 1".to_string(), 400),
        ("SELECT max(x) FROM t".to_string(), 400),
        ("SELECT count(*) FROM t NOT INDEXED".to_string(), 400),
        ("SELECT x FROM t WHERE x = 300".to_string(), 300),
        ("SELECT x FROM t WHERE x > 300 LIMIT 1".to_string(), 301),
        // The search compares keys that have overflow pages.
        (format!("SELECT x FROM t WHERE y = {}", key("7")), 7),
        (format!("SELECT x FROM t WHERE y > {} LIMIT 1", key("7")), 8),
    ];
    let io = Arc::new(QueuedIo::new());
    let (db, setup) = open(&io, "rollback-and-first-row.db");
    setup
        .execute("CREATE TABLE t(x INTEGER PRIMARY KEY, y, z)")
        .unwrap();
    setup.execute("CREATE TABLE u(x CHECK (x < 3))").unwrap();
    setup
        .execute(format!(
            "INSERT INTO t SELECT value, {}, zeroblob(300) FROM generate_series(1, 400)",
            key("value")
        ))
        .unwrap();
    setup.execute("CREATE INDEX t_y ON t(y)").unwrap();

    for (sql, expected) in selects {
        for wait in 1.. {
            // The page cache of a new connection is empty.
            let conn = connect(&db);
            let mut select = conn.prepare(&sql).unwrap();
            if !step_to_wait(&io, &mut select, wait) {
                assert!(wait > 2, "{sql} did not wait for a page below the root");
                break;
            }
            // The third row fails after two rows have changed a page.
            let mut insert = conn
                .prepare("INSERT INTO u SELECT value FROM generate_series(1, 3)")
                .unwrap();
            let result = step_past_io(&io, &mut insert);
            assert!(
                matches!(result, Err(LimboError::Constraint(_))),
                "{result:?}"
            );
            drop(insert);
            assert_eq!(finish_rows(&io, &mut select), [expected], "{sql}, {wait}");
            assert!(!conn.get_pager().holds_read_lock());
        }
    }
    let rows: Vec<(i64,)> = setup.exec_rows("SELECT count(*) FROM u");
    assert_eq!(rows, [(0,)]);
}

/// An INSERT that is dropped after its first row commits. The back end first
/// completes the read that a SELECT has queued, so the commit must continue to
/// wait for its own request.
#[test]
fn dropped_insert_commits_while_a_reader_waits_for_a_page() {
    let io = Arc::new(QueuedIo::new());
    let (db, setup) = open(&io, "dropped-insert-and-reader.db");
    setup.execute("CREATE TABLE t(x)").unwrap();
    setup.execute("CREATE TABLE u(x)").unwrap();
    setup.execute("INSERT INTO t VALUES (1)").unwrap();
    // The next commit writes a new WAL header.
    let _: Vec<(i64, i64, i64)> = setup.exec_rows("PRAGMA wal_checkpoint(TRUNCATE)");

    // The page cache of a new connection is empty.
    let conn = connect(&db);
    let mut insert = conn
        .prepare("INSERT INTO u VALUES (1) RETURNING x")
        .unwrap();
    step_to_row(&io, &mut insert);
    let mut select = conn.prepare("SELECT x FROM t").unwrap();
    assert!(matches!(select.step().unwrap(), StepResult::IO));
    drop(insert);
    assert_eq!(finish_rows(&io, &mut select), [1]);

    let observer = connect(&db);
    let rows: Vec<(i64,)> = observer.exec_rows("SELECT x FROM u");
    assert_eq!(rows, [(1,)]);
}

/// A write to the table of an open SELECT saves the position of the SELECT.
/// The SELECT then seeks to this position, and a second write is rolled back
/// while the seek waits for a page read.
#[test]
fn rollback_while_a_reader_seeks_to_its_saved_position() {
    let io = Arc::new(QueuedIo::new());
    let (db, setup) = open(&io, "rollback-and-saved-position.db");
    setup
        .execute("CREATE TABLE t(x INTEGER PRIMARY KEY, y)")
        .unwrap();
    setup
        .execute("INSERT INTO t SELECT value, zeroblob(3000) FROM generate_series(1, 8)")
        .unwrap();

    let conn = connect(&db);
    let mut select = conn.prepare("SELECT x FROM t").unwrap();
    step_to_row(&io, &mut select);
    let mut insert = conn
        .prepare("INSERT INTO t VALUES (10, zeroblob(6000))")
        .unwrap();
    assert!(step_to_wait(&io, &mut insert, 2));
    drop(insert);
    while io.step_one().unwrap().is_some() {}
    let _: Vec<(i64,)> = conn.exec_rows("PRAGMA schema_version");

    assert!(matches!(select.step().unwrap(), StepResult::IO));
    let mut insert = conn
        .prepare("INSERT INTO t VALUES (11, zeroblob(6000))")
        .unwrap();
    let result = insert.step().unwrap();
    assert!(!matches!(result, StepResult::Done), "the INSERT ended");
    drop(insert);
    assert_eq!(finish_rows(&io, &mut select), [2, 3, 4, 5, 6, 7, 8]);
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT count(*) FROM t");
    assert_eq!(rows, [(8,)]);
}

/// A SELECT can fail because the page cache could not write a changed page to
/// the WAL. It leaves the transaction to the active write, and the transaction
/// must then not commit.
#[test]
fn failed_spill_in_a_select_prevents_the_commit() {
    for explicit in [false, true] {
        let io = Arc::new(QueuedIo::new());
        let (db, conn) = open(&io, &format!("failed-spill-{explicit}.db"));
        conn.execute("CREATE TABLE t(x)").unwrap();
        conn.execute("CREATE TABLE u(x)").unwrap();
        let rows = "SELECT randomblob(3000) FROM generate_series(1, 400)";
        conn.execute(format!("INSERT INTO u {rows}")).unwrap();
        conn.execute("PRAGMA cache_size = 200").unwrap();

        if explicit {
            conn.execute("BEGIN").unwrap();
        }
        let mut insert = conn
            .prepare(
                "INSERT INTO t SELECT randomblob(3000) FROM generate_series(1, 100) RETURNING 1",
            )
            .unwrap();
        step_to_row(&io, &mut insert);

        let mut select = conn.prepare("SELECT count(x) FROM u").unwrap();
        loop {
            match select.step() {
                Ok(StepResult::IO) => {}
                Err(LimboError::CompletionError(_)) => break,
                other => panic!("the SELECT did not spill: {other:?}"),
            }
            let is_write = io.pending_events().first().is_some_and(|event| {
                matches!(event.kind, QueuedIoOpKind::Pwrite | QueuedIoOpKind::Pwritev)
            });
            io.step_at(0, is_write).unwrap();
        }
        drop(select);
        assert_eq!(conn.get_auto_commit(), !explicit);

        let mut result = loop {
            match step_past_io(&io, &mut insert) {
                Ok(StepResult::Row) => {}
                Ok(StepResult::Done) => break Ok(()),
                Ok(other) => panic!("unexpected result {other:?}"),
                Err(err) => break Err(err),
            }
        };
        drop(insert);
        if explicit && result.is_ok() {
            result = conn.execute("COMMIT");
        }
        assert!(
            matches!(result, Err(LimboError::CompletionError(_))),
            "explicit={explicit}: {result:?}"
        );

        assert!(conn.get_auto_commit());
        let observer = connect(&db);
        for conn in [&observer, &conn] {
            let rows: Vec<(i64,)> = conn.exec_rows("SELECT count(*) FROM t");
            assert_eq!(rows, [(0,)]);
            let rows: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
            assert_eq!(rows, [("ok".to_string(),)]);
            conn.execute("DELETE FROM u WHERE rowid % 2").unwrap();
        }
    }
}

/// Rows of the b-trees that the tests below scan. Each has several levels.
const SCAN_ROWS: i64 = 60;

/// A scan forward and backward through a table and through an index.
const SCANS: [&str; 4] = [
    "SELECT x FROM t",
    "SELECT x FROM t ORDER BY x DESC",
    "SELECT x FROM t INDEXED BY t_y ORDER BY y",
    "SELECT x FROM t INDEXED BY t_y ORDER BY y DESC",
];

fn create_scan_table(conn: &Arc<Connection>, schema: &str) {
    conn.execute("PRAGMA page_size = 512").unwrap();
    conn.execute(format!("CREATE TABLE {schema}.t(x INTEGER PRIMARY KEY, y)"))
        .unwrap();
    conn.execute(format!("CREATE TABLE {schema}.u(x CHECK (x < 3))"))
        .unwrap();
    conn.execute(format!(
        "INSERT INTO {schema}.t SELECT value * 10, printf('%05d%050d', value * 10, 0) FROM generate_series(1, {SCAN_ROWS})"
    ))
    .unwrap();
    conn.execute(format!("CREATE INDEX {schema}.t_y ON t(y)"))
        .unwrap();
}

fn scan_result(sql: &str) -> Vec<i64> {
    let rows = (1..=SCAN_ROWS).map(|x| x * 10);
    if sql.ends_with("DESC") {
        rows.rev().collect()
    } else {
        rows.collect()
    }
}

/// What a scan did after another statement ran in one of its waits.
enum ScanEnd {
    /// The scan has fewer waits than the test asked for.
    NotReached,
    Rows(Vec<i64>),
    Error(LimboError),
}

/// Steps the scan to its I/O point number `wait`, runs `other`, and then runs
/// the scan to its end.
fn scan_with_statement_in_wait(
    io: &QueuedIo,
    select: &mut Statement,
    wait: usize,
    other: impl FnOnce(),
) -> ScanEnd {
    let mut rows = Vec::new();
    let mut waits = 0;
    let mut other = Some(other);
    loop {
        match select.step() {
            Ok(StepResult::IO) => {
                waits += 1;
                if waits == wait {
                    other.take().unwrap()();
                }
                io.step_one().unwrap();
            }
            Ok(StepResult::Yield) => drop(io.step_one().unwrap()),
            Ok(StepResult::Row) => rows.push(select.row().unwrap().get(0).unwrap()),
            Ok(StepResult::Done) if other.is_some() => return ScanEnd::NotReached,
            Ok(StepResult::Done) => return ScanEnd::Rows(rows),
            Ok(result) => panic!("unexpected result {result:?}"),
            Err(error) => return ScanEnd::Error(error),
        }
    }
}

/// Another statement of the connection runs in each wait of a scan. The scan
/// returns all its rows, or it fails: it never ends early without an error.
fn statement_in_each_wait_of_a_scan(
    path: &str,
    other: impl Fn(&QueuedIo, &Arc<Connection>),
    is_complete: impl Fn(&str, &[i64]) -> bool,
) {
    for (case, sql) in SCANS.into_iter().enumerate() {
        let (mut complete, mut failed) = (0, 0);
        for wait in 1.. {
            let io = Arc::new(QueuedIo::new());
            let (db, setup) = open(&io, &format!("{path}-{case}-{wait}.db"));
            create_scan_table(&setup, "main");
            // The page cache of a new connection is empty.
            let conn = connect(&db);
            let mut select = conn.prepare(sql).unwrap();
            match scan_with_statement_in_wait(&io, &mut select, wait, || other(&io, &conn)) {
                ScanEnd::NotReached => break,
                ScanEnd::Rows(rows) => {
                    assert!(is_complete(sql, &rows), "{sql}, wait {wait}: {rows:?}");
                    complete += 1;
                }
                ScanEnd::Error(error) => {
                    assert!(
                        matches!(error, LimboError::CursorPositionLost),
                        "{sql}, wait {wait}: {error:?}"
                    );
                    failed += 1;
                }
            }
            drop(select);
            // The statement can run again, and the connection holds no lock.
            let mut select = conn.prepare(sql).unwrap();
            let rows = finish_rows(&io, &mut select);
            assert!(is_complete(sql, &rows), "{sql}, wait {wait}: {rows:?}");
            drop(select);
            assert!(!conn.get_pager().holds_read_lock());
            setup.execute("INSERT INTO u VALUES (1)").unwrap();
        }
        // The scan waits on its way to the first row and between two rows.
        assert!(complete > 1 && failed > 1, "{sql}: {complete}, {failed}");
    }
}

#[test]
fn rollback_in_each_wait_of_a_scan() {
    let other = |io: &QueuedIo, conn: &Arc<Connection>| {
        let mut insert = conn
            .prepare("INSERT INTO u SELECT value FROM generate_series(1, 3)")
            .unwrap();
        let result = step_past_io(io, &mut insert);
        assert!(
            matches!(result, Err(LimboError::Constraint(_))),
            "{result:?}"
        );
    };
    statement_in_each_wait_of_a_scan("rollback-in-scan", other, |sql, rows| {
        rows == scan_result(sql)
    });
}

/// The write adds rows between the rows of the scan, so it splits the pages
/// that the scan has visited and adds a level to the tree.
#[test]
fn write_to_the_table_in_each_wait_of_a_scan() {
    let other = |io: &QueuedIo, conn: &Arc<Connection>| {
        let mut insert = conn
            .prepare(
                "INSERT INTO t SELECT value * 2 + 1, printf('%05d%050d', value * 2 + 1, 0) FROM generate_series(1, 400)",
            )
            .unwrap();
        finish(io, &mut insert);
    };
    statement_in_each_wait_of_a_scan("write-in-scan", other, |sql, rows| {
        // It is not defined which of the new rows the scan returns.
        let old_rows: Vec<i64> = rows.iter().copied().filter(|x| x % 2 == 0).collect();
        old_rows == scan_result(sql)
            && (rows.is_sorted_by(|a, b| a < b) || rows.is_sorted_by(|a, b| a > b))
    });
}

/// `DELETE` without `WHERE` frees all pages of the table. A scan that is on a
/// row ends without an error, also if the index key has overflow pages. A scan
/// that waits for a page can fail.
#[test]
fn delete_of_all_rows_in_a_scan() {
    for sql in SCANS {
        let io = Arc::new(QueuedIo::new());
        let (_db, conn) = open(&io, "delete-all-at-row.db");
        conn.execute("CREATE TABLE t(x INTEGER PRIMARY KEY, y)")
            .unwrap();
        conn.execute("CREATE INDEX t_y ON t(y)").unwrap();
        for stop in 1..=3 {
            conn.execute("INSERT INTO t VALUES (10, zeroblob(9000)), (20, zeroblob(9001)), (30, zeroblob(9002))")
                .unwrap();
            let mut select = conn.prepare(sql).unwrap();
            for _ in 0..stop {
                step_to_row(&io, &mut select);
            }
            conn.execute("DELETE FROM t").unwrap();
            assert!(
                finish_rows(&io, &mut select).is_empty(),
                "{sql}, row {stop}"
            );
        }
        for wait in 1.. {
            let io = Arc::new(QueuedIo::new());
            let (db, setup) = open(&io, &format!("delete-all-{wait}.db"));
            create_scan_table(&setup, "main");
            let conn = connect(&db);
            let mut select = conn.prepare(sql).unwrap();
            let delete = || finish(&io, &mut conn.prepare("DELETE FROM t").unwrap());
            match scan_with_statement_in_wait(&io, &mut select, wait, delete) {
                ScanEnd::NotReached => break,
                ScanEnd::Rows(rows) => assert!(scan_result(sql).starts_with(&rows), "{rows:?}"),
                ScanEnd::Error(error) => {
                    assert!(matches!(error, LimboError::CursorPositionLost), "{error:?}")
                }
            }
            drop(select);
            let rows: Vec<(i64,)> = conn.exec_rows("SELECT count(*) FROM t");
            assert_eq!(rows, [(0,)]);
            let rows: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
            assert_eq!(rows, [("ok".to_string(),)]);
        }
    }
}

/// Runs `others` while each row of a scan is the current row. Unlike in a wait
/// for a page, the scan has a position, and it continues after that.
#[test]
fn rollback_at_each_row_of_a_scan() {
    // The first case has no write transaction, and the last one that the
    // connection had is the CREATE INDEX of the setup.
    let others: [&[&str]; 5] = [
        &["BEGIN", "SAVEPOINT s", "ROLLBACK TO s", "ROLLBACK"],
        &["INSERT INTO u VALUES (1), (2), (3)"],
        &["BEGIN", "INSERT INTO u VALUES (1), (2), (3)", "ROLLBACK"],
        &["BEGIN", "INSERT INTO u VALUES (1)", "ROLLBACK"],
        &[
            "BEGIN",
            "SAVEPOINT s",
            "INSERT INTO u VALUES (1)",
            "ROLLBACK TO s",
            "ROLLBACK",
        ],
    ];
    for schema in ["main", "aux", "temp"] {
        let io = Arc::new(QueuedIo::new());
        let path = format!("rollback-at-row-{schema}.db");
        let (_db, conn) = open(&io, &path);
        conn.execute(format!("ATTACH '{path}-aux' AS aux")).unwrap();
        create_scan_table(&conn, schema);
        for others in others {
            for sql in SCANS {
                for stop in 1..=SCAN_ROWS as usize {
                    let mut select = conn.prepare(sql).unwrap();
                    let mut rows = Vec::new();
                    for _ in 0..stop {
                        step_to_row(&io, &mut select);
                        rows.push(select.row().unwrap().get(0).unwrap());
                    }
                    for other in others {
                        let result = conn.execute(other);
                        assert_eq!(result.is_err(), other.contains("(3)"), "{result:?}");
                    }
                    rows.extend(finish_rows(&io, &mut select));
                    assert_eq!(
                        rows,
                        scan_result(sql),
                        "{schema}, {sql}, {others:?}, row {stop}"
                    );
                }
            }
        }
        let rows: Vec<(i64,)> = conn.exec_rows("SELECT count(*) FROM u");
        assert_eq!(rows, [(0,)]);
    }
}

/// ROLLBACK removes the table that a SELECT reads. The root page of the table
/// can then belong to a different b-tree, so the SELECT must not continue.
#[test]
fn rollback_of_the_scanned_table_fails_the_scan() {
    for (schema, rollback) in ["main", "aux", "temp"]
        .into_iter()
        .flat_map(|schema| [(schema, "ROLLBACK"), (schema, "ROLLBACK TO s")])
    {
        let io = Arc::new(QueuedIo::new());
        let path = format!("rollback-table-{schema}-{}.db", rollback.len());
        let (_db, conn) = open(&io, &path);
        conn.execute(format!("ATTACH '{path}-aux' AS aux")).unwrap();
        conn.execute(format!("CREATE TABLE {schema}.seed(x)"))
            .unwrap();
        conn.execute("BEGIN").unwrap();
        conn.execute("SAVEPOINT s").unwrap();
        conn.execute(format!("CREATE TABLE {schema}.t(x)")).unwrap();
        conn.execute("INSERT INTO t VALUES (1), (2), (3)").unwrap();
        let mut select = conn.prepare("SELECT x FROM t").unwrap();
        step_to_row(&io, &mut select);
        // This saves the position of the SELECT.
        conn.execute("INSERT INTO t VALUES (4)").unwrap();
        conn.execute(rollback).unwrap();
        let result = step_past_io(&io, &mut select);
        assert!(
            matches!(result, Err(LimboError::CursorPositionLost)),
            "{schema}, {rollback}: {result:?}"
        );
        drop(select);
        if rollback != "ROLLBACK" {
            conn.execute("ROLLBACK").unwrap();
        }
        conn.execute("INSERT INTO seed VALUES (1)").unwrap();
    }
}

/// The position of a scan is saved without a page read. If the index key of the
/// current row has overflow pages, the scan fails after a rollback, and after a
/// checkpoint when a new transaction starts.
#[test]
fn rollback_fails_a_scan_whose_position_is_not_saved() {
    let sql = "SELECT x FROM t INDEXED BY t_y ORDER BY y";
    let rollback = ["BEGIN", "INSERT INTO u VALUES (1)", "ROLLBACK"];
    // Each INSERT checkpoints the WAL when it commits.
    let checkpoint = [
        "PRAGMA wal_autocheckpoint = 1",
        "INSERT INTO u VALUES (1)",
        "INSERT INTO u VALUES (2)",
    ];
    for others in [rollback, checkpoint] {
        let io = Arc::new(QueuedIo::new());
        let (_db, conn) = open(&io, "position-not-saved.db");
        for setup in [
            "CREATE TABLE t(x, y)",
            "CREATE TABLE u(x)",
            "CREATE INDEX t_y ON t(y)",
            "INSERT INTO t VALUES (1, zeroblob(9000)), (2, zeroblob(9001))",
        ] {
            conn.execute(setup).unwrap();
        }
        let mut select = conn.prepare(sql).unwrap();
        step_to_row(&io, &mut select);
        for other in others {
            conn.execute(other).unwrap();
        }
        let result = step_past_io(&io, &mut select);
        assert!(
            matches!(result, Err(LimboError::CursorPositionLost)),
            "{others:?}: {result:?}"
        );
        assert_eq!(finish_rows(&io, &mut conn.prepare(sql).unwrap()), [1, 2]);
    }
}
