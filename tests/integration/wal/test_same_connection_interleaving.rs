//! Statements of one connection that take turns while one of them waits for
//! I/O. [`QueuedIo`] completes a request only when the test runs it, so a
//! statement returns to the caller at each I/O point.

use std::sync::Arc;

use turso_core::{
    ConnectOpts, Connection, Database, DatabaseOpts, LimboError, OpenFlags, SessionRole, Statement,
    StepResult,
};
use turso_sqlite::SqliteDialect;

use crate::common::ExecRows;
use crate::queued_io::{QueuedIo, QueuedIoOpKind};

fn open(io: &Arc<QueuedIo>, path: &str) -> (Arc<Database>, Arc<Connection>) {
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
/// returns something other than `IO`.
fn step_past_io(io: &QueuedIo, stmt: &mut Statement) -> turso_core::Result<StepResult> {
    loop {
        match stmt.step() {
            Ok(StepResult::IO) => drop(io.step_one().unwrap()),
            result => return result,
        }
    }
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
