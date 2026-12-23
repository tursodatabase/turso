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
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    (db, conn)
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

fn finish(io: &QueuedIo, stmt: &mut Statement) {
    loop {
        match stmt.step().unwrap() {
            StepResult::Done => return,
            StepResult::IO => drop(io.step_one().unwrap()),
            other => panic!("expected the statement to finish, got {other:?}"),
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

            let observer = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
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
            let observer = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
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
                let observer = db
                    .connect(ConnectOpts::new(SessionRole::Superuser))
                    .unwrap();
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
            let observer = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            observer.execute("INSERT INTO t VALUES (1)").unwrap();
        }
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
            let other = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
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
                loop {
                    match stmt.step().unwrap() {
                        StepResult::Done => break,
                        StepResult::Row => {
                            let count = stmt.row().unwrap().get::<i64>(0).unwrap();
                            assert!((2..=3).contains(&count), "{sql} counted {count}");
                        }
                        StepResult::IO => drop(io.step_one().unwrap()),
                        result => panic!("{sql}: unexpected result {result:?}"),
                    }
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

/// BEGIN IMMEDIATE that is busy on an attached database keeps its write
/// transaction on the main database, so it is still the one writer.
#[test]
fn busy_begin_immediate_is_the_one_writer() {
    for retry in [true, false] {
        let io = Arc::new(QueuedIo::new());
        let path = format!("busy-begin-immediate-{retry}.db");
        let (db, conn) = open(&io, &path);
        let blocker = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        for conn in [&conn, &blocker] {
            conn.execute(format!("ATTACH '{path}-aux' AS aux")).unwrap();
        }
        conn.execute("CREATE TABLE seed(x)").unwrap();
        conn.execute("CREATE TABLE aux.seed(x)").unwrap();
        blocker.execute("BEGIN").unwrap();
        blocker.execute("INSERT INTO aux.seed VALUES (1)").unwrap();

        let mut begin = conn.prepare("BEGIN IMMEDIATE").unwrap();
        loop {
            match begin.step().unwrap() {
                StepResult::Busy => break,
                StepResult::IO => drop(io.step_one().unwrap()),
                other => panic!("expected busy, got {other:?}"),
            }
        }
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
        let mut delay = 0;
        loop {
            let io = Arc::new(QueuedIo::new());
            let (_db, conn) = open(&io, &format!("select-and-start-{case}-{delay}.db"));
            for sql in setup {
                conn.execute(sql).unwrap();
            }
            let mut start_stmt = conn.prepare(start).unwrap();
            let mut select = conn.prepare("SELECT * FROM sqlite_schema").unwrap();
            let mut done = false;
            for turn in 0..=delay {
                done = matches!(start_stmt.step().unwrap(), StepResult::Done);
                if done {
                    break;
                }
                if turn < delay {
                    io.step_one().unwrap();
                }
            }
            if done {
                break;
            }
            loop {
                match select.step() {
                    Ok(StepResult::Done) => break,
                    Ok(StepResult::IO) => drop(io.step_one().unwrap()),
                    // The write is in its commit already.
                    Err(LimboError::StatementsInProgress(_)) => break,
                    result => panic!("SELECT in {start} after {delay}: {result:?}"),
                }
            }
            drop(select);
            finish(&io, &mut start_stmt);
            drop(start_stmt);
            if !conn.get_auto_commit() {
                conn.execute("COMMIT").unwrap();
            }
            conn.execute("CREATE TABLE IF NOT EXISTS t(x)").unwrap();
            conn.execute("INSERT INTO t VALUES (1)").unwrap();
            delay += 1;
        }
        assert!(delay > 1, "{start} never waited for I/O");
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
            loop {
                match start_stmt.step() {
                    Ok(StepResult::IO) => drop(io.step_one().unwrap()),
                    Ok(StepResult::Done) => break,
                    Err(LimboError::TransactionAlreadyActive) => break,
                    result => panic!("{start}: {result:?}"),
                }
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

            let observer = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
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
        let observer = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        observer.execute("INSERT INTO u VALUES (1)").unwrap();
    }
}
