//! `IO::step` can fail while a request of a checkpoint or a commit is still in flight.
//! The connection must keep its locks until that request finishes. Otherwise another
//! connection commits, and the late request overwrites or deletes the commit.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;

use turso_core::{
    CheckpointMode, ConnectOpts, Connection, Database, LimboError, MemoryIO, OpenFlags, Result,
    SessionRole, Statement, StepResult, IO,
};
use turso_sdk_kit::{
    rsapi::{TursoConnection, TursoDatabaseConfig},
    IoBackend,
};
use turso_sqlite::SqliteDialect;

use crate::common::ExecRows;
use crate::queued_io::{QueuedIo, QueuedIoEvent, QueuedIoOpKind};

#[derive(Clone, Copy, Debug, PartialEq)]
enum JournalMode {
    Wal,
    Mvcc,
}

/// The request that is in flight when the wait fails.
#[derive(Clone, Copy, Debug)]
enum InFlight {
    WalWrite,
    LogicalLogWrite,
    WalTruncate,
    BackfillWrite,
}

/// Inserts rows for about 1500 pages. A cache flush writes at most 1024 pages at a time.
const INSERT_1500_PAGES: &str = "INSERT INTO t \
    SELECT value, zeroblob(3000) FROM generate_series(10, 1509)";

/// The requests of a commit. The last one belongs to its automatic checkpoint.
const COMMIT_REQUESTS: [(JournalMode, InFlight); 3] = [
    (JournalMode::Wal, InFlight::WalWrite),
    (JournalMode::Mvcc, InFlight::LogicalLogWrite),
    (JournalMode::Wal, InFlight::BackfillWrite),
];

#[test]
fn connection_checkpoint_keeps_later_commit() {
    for journal_mode in [JournalMode::Wal, JournalMode::Mvcc] {
        for in_flight in [InFlight::WalTruncate, InFlight::BackfillWrite] {
            for failed_steps in [1, 3] {
                let result = commit_after_failed_wait(
                    journal_mode,
                    in_flight,
                    failed_steps,
                    checkpoint_truncate,
                );
                assert!(result.is_err(), "the checkpoint must report the failure");
            }
        }
    }
}

#[test]
fn pragma_wal_checkpoint_keeps_later_commit() {
    let checkpoint = |conn: &Arc<Connection>| conn.execute("PRAGMA wal_checkpoint(TRUNCATE)");
    for journal_mode in [JournalMode::Wal, JournalMode::Mvcc] {
        for in_flight in [InFlight::WalTruncate, InFlight::BackfillWrite] {
            for failed_steps in [1, 3] {
                let _ = commit_after_failed_wait(journal_mode, in_flight, failed_steps, checkpoint);
            }
        }
    }
}

/// `PRAGMA journal_mode` runs a TRUNCATE checkpoint before it changes the mode.
#[test]
fn journal_mode_change_keeps_later_commit() {
    for (journal_mode, pragma) in [
        (JournalMode::Wal, "PRAGMA journal_mode = 'mvcc'"),
        (JournalMode::Mvcc, "PRAGMA journal_mode = 'wal'"),
    ] {
        for in_flight in [InFlight::WalTruncate, InFlight::BackfillWrite] {
            for failed_steps in [1, 3] {
                let result =
                    commit_after_failed_wait(journal_mode, in_flight, failed_steps, |conn| {
                        conn.execute(pragma)
                    });
                assert!(result.is_err(), "the pragma must report the failure");
            }
        }
    }
}

/// `PRAGMA journal_mode = 'mvcc'` runs one checkpoint before it changes the mode and one
/// when it prepares the MVCC store. A dropped statement can end it at each request, and a
/// failed or refused request can end each checkpoint.
#[test]
fn unfinished_journal_mode_change_releases_locks() {
    assert_locks_are_free_after("dropped statement", |io, stmt, requests| {
        for _ in 0..=requests {
            while io.pending_events().is_empty() {
                if !matches!(stmt.step().unwrap(), StepResult::IO) {
                    return false;
                }
            }
            io.step().unwrap();
        }
        stmt.reset().unwrap();
        true
    });
    for (file, kind) in [
        ("-wal", QueuedIoOpKind::Truncate),
        ("journal_mode.db", QueuedIoOpKind::Pwritev),
    ] {
        // The statement is not reset, because the locks must be free when it returns the error.
        let run_until_error = |stmt: &mut Statement| loop {
            match stmt.step() {
                Ok(StepResult::IO) => stmt._io().step().unwrap(),
                Ok(_) => return false,
                Err(_) => return true,
            }
        };
        assert_locks_are_free_after(&format!("failed {kind:?}"), |io, stmt, requests| {
            io.fault_after(file, kind, requests);
            run_until_error(stmt)
        });
        assert_locks_are_free_after(&format!("refused {kind:?}"), |io, stmt, requests| {
            io.fail_submissions_after(file, kind, requests);
            run_until_error(stmt)
        });
    }
}

/// Runs `interrupt` on a new database for 0, 1, 2, ... requests, until it returns false
/// because the pragma finished. After each run, another connection must be able to write
/// and to checkpoint, and a second attempt of the pragma must succeed.
fn assert_locks_are_free_after(
    name: &str,
    interrupt: impl Fn(&QueuedIo, &mut Statement, usize) -> bool,
) {
    for requests in 0.. {
        let case = format!("{name}, after {requests} requests");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal_mode.db");
        let io = Arc::new(QueuedIo::new());
        let db = open(io.clone(), path.to_str().unwrap());
        let conn = connect(&db);
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1)").unwrap();

        let mut stmt = conn.prepare("PRAGMA journal_mode = 'mvcc'").unwrap();
        if !interrupt(&io, &mut stmt, requests) {
            assert!(requests > 1, "one checkpoint was not interrupted: {name}");
            return;
        }
        io.clear_fault();

        let writer = connect(&db);
        writer.execute("INSERT INTO t VALUES (2)").expect(&case);
        let busy: Vec<(i64, i64, i64)> = writer.exec_rows("PRAGMA wal_checkpoint(TRUNCATE)");
        assert_eq!(busy, [(0, 0, 0)], "{case}");
        let rows: Vec<(i64,)> = writer.exec_rows("SELECT id FROM t ORDER BY id");
        assert_eq!(rows, [(1,), (2,)], "{case}");
        drop(stmt);
        let mode: Vec<(String,)> = conn.exec_rows("PRAGMA journal_mode = 'mvcc'");
        assert_eq!(mode, [("mvcc".to_string(),)], "{case}");
    }
}

/// A journal mode change must not use or release the checkpoint of another statement of the
/// same connection. The INSERT is stopped at each of its requests, also in its automatic
/// checkpoint.
#[test]
fn journal_mode_change_is_refused_while_a_statement_is_active() {
    for (journal_mode, auto_checkpoint, pragma) in [
        (
            "wal",
            "PRAGMA wal_autocheckpoint = 1",
            "PRAGMA journal_mode = 'mvcc'",
        ),
        (
            "mvcc",
            "PRAGMA mvcc_checkpoint_threshold = 1",
            "PRAGMA journal_mode = 'wal'",
        ),
    ] {
        let mut stopped_in_checkpoint = false;
        for requests in 0.. {
            let case = format!("{pragma}, after {requests} requests");
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("journal_mode.db");
            let io = Arc::new(QueuedIo::new());
            let db = open(io.clone(), path.to_str().unwrap());
            let conn = connect(&db);
            conn.execute(format!("PRAGMA journal_mode = '{journal_mode}'"))
                .unwrap();
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
                .unwrap();
            conn.execute(auto_checkpoint).unwrap();

            let mut insert = conn.prepare("INSERT INTO t VALUES (1)").unwrap();
            let mut finished = false;
            for _ in 0..=requests {
                while io.pending_events().is_empty() && !finished {
                    finished = !matches!(insert.step().unwrap(), StepResult::IO);
                }
                if finished {
                    break;
                }
                stopped_in_checkpoint |= io.pending_events().iter().any(|event| {
                    event.path.ends_with("journal_mode.db")
                        && matches!(event.kind, QueuedIoOpKind::Pwrite | QueuedIoOpKind::Pwritev)
                });
                io.step().unwrap();
            }
            if finished {
                break;
            }

            let result = conn.execute(pragma);
            assert!(
                matches!(result, Err(LimboError::StatementsInProgress(_))),
                "{case}: {result:?}"
            );
            insert.run_ignore_rows().expect(&case);
            drop(insert);

            conn.execute(pragma).expect(&case);
            let writer = connect(&db);
            writer.execute("INSERT INTO t VALUES (2)").expect(&case);
            let rows: Vec<(i64,)> = writer.exec_rows("SELECT id FROM t ORDER BY id");
            assert_eq!(rows, [(1,), (2,)], "{case}");
        }
        assert!(stopped_in_checkpoint, "no checkpoint ran: {pragma}");
    }
}

/// The other order: a statement cannot start while the same connection changes the journal
/// mode, also while the change prepares the MVCC store.
#[test]
fn statement_is_refused_during_journal_mode_change() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal_mode.db");
    let io = Arc::new(QueuedIo::new());
    let db = open(io.clone(), path.to_str().unwrap());
    let conn = connect(&db);
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    for pragma in [
        "PRAGMA journal_mode = 'mvcc'",
        "PRAGMA journal_mode = 'wal'",
    ] {
        let mut insert = conn.prepare("INSERT INTO t VALUES (1)").unwrap();
        let mut change = conn.prepare(pragma).unwrap();
        let mut requests = 0;
        while matches!(change.step().unwrap(), StepResult::IO) {
            let result = insert.step();
            assert!(
                matches!(result, Err(LimboError::StatementsInProgress(_))),
                "{pragma}, after {requests} requests: {result:?}"
            );
            io.step().unwrap();
            requests += 1;
        }
        assert!(requests > 1, "{pragma} did no IO");
        change.run_ignore_rows().unwrap();
        drop(change);
        drop(insert);
        conn.execute("INSERT INTO t VALUES (1)").unwrap();
        conn.execute("DELETE FROM t").unwrap();
    }
}

/// `PRAGMA journal_mode = 'mvcc'` commits the MVCC metadata table and its first row in
/// nested statements. A failed fsync of these commits must stop the process when
/// `data_sync_retry` is off, as for every other commit. The other fsyncs of the WAL belong
/// to checkpoints, which return the error.
#[test]
fn failed_wal_fsync_of_journal_mode_change_follows_data_sync_retry() {
    for (data_sync_retry, expected_panics) in [(0, 2), (1, 0)] {
        let mut panics = 0;
        for syncs in 0.. {
            let case = format!("data_sync_retry={data_sync_retry}, after {syncs} fsyncs");
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("journal_mode.db");
            let io = Arc::new(QueuedIo::new());
            let db = open(io.clone(), path.to_str().unwrap());
            let conn = connect(&db);
            conn.execute(format!("PRAGMA data_sync_retry = {data_sync_retry}"))
                .unwrap();
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
                .unwrap();

            io.fault_after("-wal", QueuedIoOpKind::Sync, syncs);
            let result = catch_unwind(AssertUnwindSafe(|| {
                conn.execute("PRAGMA journal_mode = 'mvcc'")
            }));
            io.clear_fault();
            match result {
                Ok(Ok(())) => break,
                Ok(Err(_)) => {
                    let writer = connect(&db);
                    writer.execute("INSERT INTO t VALUES (1)").expect(&case);
                    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                        .expect(&case);
                }
                Err(panic) => {
                    let message = panic.downcast_ref::<String>().expect(&case);
                    assert!(
                        message.contains("fsync error (data_sync_retry=off)"),
                        "{case}: {message}"
                    );
                    panics += 1;
                }
            }
        }
        assert_eq!(panics, expected_panics, "data_sync_retry={data_sync_retry}");
    }
}

/// The checkpoint writes two pages that are not adjacent. The first write is in flight
/// when the second one cannot be submitted.
#[test]
fn checkpoint_with_failed_submission_keeps_later_commit() {
    for journal_mode in [JournalMode::Wal, JournalMode::Mvcc] {
        let case = format!("{journal_mode:?}");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("checkpoint.db");
        let path = path.to_str().unwrap();
        let files = Arc::new(MemoryIO::new());
        let io = Arc::new(QueuedIo::new_with_io(files.clone()));
        {
            let db = open(io.clone(), path);
            let conn = connect(&db);
            if journal_mode == JournalMode::Mvcc {
                conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
            }
            for table in ["t", "gap", "u"] {
                conn.execute(format!("CREATE TABLE {table}(id INTEGER PRIMARY KEY)"))
                    .unwrap();
            }
            checkpoint_truncate(&conn).unwrap();
            conn.execute("INSERT INTO t VALUES (1)").unwrap();
            conn.execute("INSERT INTO u VALUES (1)").unwrap();

            io.run_newest_first();
            io.fail_submissions_after(path, QueuedIoOpKind::Pwritev, 1);
            checkpoint_truncate(&conn).expect_err(&case);
            io.clear_fault();

            let writer = connect(&db);
            writer.execute("INSERT INTO t VALUES (2)").unwrap();
            let busy: Vec<(i64, i64, i64)> = writer.exec_rows("PRAGMA wal_checkpoint(TRUNCATE)");
            assert_eq!(busy, [(0, 0, 0)], "the locks were not released: {case}");
            io.drain_all().unwrap();
        }
        assert_both_rows(files, path, &case);
    }
}

/// The checkpoint has WAL reads in flight when it cannot submit another read, or a write
/// to the database file. Another connection then truncates the WAL, and a read that is
/// still queued would find no frame.
#[test]
fn checkpoint_with_failed_submission_leaves_no_wal_read() {
    for (file, kind, allowed) in [
        ("-wal", QueuedIoOpKind::Pread, 1),
        ("checkpoint.db", QueuedIoOpKind::Pwritev, 0),
    ] {
        let case = format!("refused {kind:?}");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("checkpoint.db");
        let path = path.to_str().unwrap();
        let files = Arc::new(MemoryIO::new());
        let io = Arc::new(QueuedIo::new_with_io(files.clone()));
        {
            let db = open(io.clone(), path);
            let conn = connect(&db);
            let writer = connect(&db);
            for table in ["t", "u", "cached"] {
                conn.execute(format!(
                    "CREATE TABLE {table}(id INTEGER PRIMARY KEY, value BLOB)"
                ))
                .unwrap();
            }
            checkpoint_truncate(&conn).unwrap();
            // The checkpoint of `conn` must read these two pages from the WAL. Then it finds
            // enough pages in its cache to start a write in the same step.
            writer.execute("INSERT INTO t(id) VALUES (1)").unwrap();
            writer.execute("INSERT INTO u(id) VALUES (1)").unwrap();
            conn.execute(
                "INSERT INTO cached \
                 SELECT value, zeroblob(3000) FROM generate_series(1, 700)",
            )
            .unwrap();

            io.run_newest_first();
            io.clear_records();
            io.fail_submissions_after(file, kind, allowed);
            checkpoint_truncate(&conn).expect_err(&case);
            io.clear_fault();
            let wal_reads = |event: &QueuedIoEvent| {
                event.path.ends_with("-wal") && event.kind == QueuedIoOpKind::Pread
            };
            let finished = io.records().iter().filter(|r| wal_reads(&r.event)).count();
            let queued = io.pending_events().iter().filter(|e| wal_reads(e)).count();
            assert!(finished + queued > 0, "no WAL read was submitted: {case}");

            writer.execute("INSERT INTO t(id) VALUES (2)").unwrap();
            checkpoint_truncate(&writer).expect(&case);
            io.drain_all().unwrap();
        }
        assert_both_rows(files, path, &case);
    }
}

#[test]
fn close_of_last_connection_keeps_later_commit() {
    for in_flight in [InFlight::WalTruncate, InFlight::BackfillWrite] {
        for failed_steps in [1, 3] {
            // `close` ignores a failure of its checkpoint.
            commit_after_failed_wait(JournalMode::Wal, in_flight, failed_steps, |conn| {
                conn.close()
            })
            .unwrap();
        }
    }
}

#[test]
fn commit_of_statement_keeps_later_commit() {
    for (journal_mode, in_flight) in COMMIT_REQUESTS {
        for failed_steps in [1, 3] {
            let result = commit_after_failed_wait(journal_mode, in_flight, failed_steps, |conn| {
                conn.execute("PRAGMA wal_autocheckpoint = 1")?;
                conn.execute("UPDATE t SET id = id")
            });
            assert!(result.is_err(), "the statement must report the failure");
        }
    }
}

/// A reset or a drop of a statement that returned a row of `RETURNING` commits it.
#[test]
fn commit_of_reset_statement_keeps_later_commit() {
    for (journal_mode, in_flight) in COMMIT_REQUESTS {
        for failed_steps in [1, 3] {
            let result = commit_after_failed_wait(journal_mode, in_flight, failed_steps, |conn| {
                conn.execute("PRAGMA wal_autocheckpoint = 1")?;
                let mut stmt = conn.prepare("UPDATE t SET id = id RETURNING id")?;
                while !matches!(stmt.step()?, StepResult::Row) {
                    stmt._io().step()?;
                }
                stmt.reset()
            });
            let error = result.expect_err("the reset must report the failure");
            assert_eq!(
                matches!(error, LimboError::CheckpointFailed(_)),
                matches!(in_flight, InFlight::BackfillWrite),
                "{error:?}"
            );
        }
    }
}

/// The steps fail until the test clears the fault, so the checkpoint is still waiting
/// when the other connection writes.
#[test]
fn writer_is_busy_while_truncate_is_in_flight() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("checkpoint.db");
    let io = Arc::new(QueuedIo::new());
    let db = open(io.clone(), path.to_str().unwrap());
    let conn = connect(&db);
    let writer = connect(&db);
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    writer.execute("INSERT INTO t VALUES (1)").unwrap();

    io.fail_steps_after("-wal", QueuedIoOpKind::Truncate, usize::MAX);
    let checkpoint = std::thread::spawn(move || checkpoint_truncate(&conn));
    while io.step_fault_pending() {
        std::thread::yield_now();
    }
    let insert = writer.execute("INSERT INTO t VALUES (2)");
    assert!(matches!(insert, Err(LimboError::Busy)), "{insert:?}");

    io.clear_fault();
    assert!(checkpoint.join().unwrap().is_err());
    writer.execute("INSERT INTO t VALUES (2)").unwrap();
    let rows: Vec<(i64,)> = writer.exec_rows("SELECT id FROM t ORDER BY id");
    assert_eq!(rows, [(1,), (2,)]);
}

/// The first WAL write of the flush is in flight when the second one cannot be submitted.
#[test]
fn cacheflush_with_failed_submission_keeps_later_commit() {
    for failed_steps in [1, 3] {
        commit_after_failed_cacheflush(failed_steps, |io, conn| {
            conn.execute(INSERT_1500_PAGES).unwrap();
            io.fail_steps_after("-wal", QueuedIoOpKind::Pwritev, failed_steps);
            io.fail_submissions_after("-wal", QueuedIoOpKind::Pwritev, 1);
        });
    }
}

/// The flush reads pages that are not in the cache any more. The steps fail during the
/// first read, or during the first read after the flush submits a WAL write.
#[test]
fn cacheflush_with_failed_read_wait_keeps_later_commit() {
    for request in [QueuedIoOpKind::Pread, QueuedIoOpKind::Pwritev] {
        for failed_steps in [1, 3] {
            commit_after_failed_cacheflush(failed_steps, |io, conn| {
                conn.execute("PRAGMA cache_size = 200").unwrap();
                conn.execute(INSERT_1500_PAGES).unwrap();
                io.clear_records();
                // Needs a new page, so the cache evicts pages down to its size.
                conn.execute("INSERT INTO t VALUES (1510, zeroblob(3000))")
                    .unwrap();
                io.fail_steps_after("-wal", request, failed_steps);
            });
        }
    }
}

/// `TursoConnection::cacheflush` waits for the writes that `Connection::cacheflush` returns.
/// The first one is in flight when a step fails, or fails itself, and the second one is
/// still queued.
#[test]
fn cacheflush_of_sdk_kit_keeps_later_commit() {
    let fail_step = |io: &QueuedIo| io.fail_steps_after("-wal", QueuedIoOpKind::Pwritev, 1);
    let fail_write = |io: &QueuedIo| io.fail_next_request(QueuedIoOpKind::Pwritev);
    for (case, inject) in [
        ("failed step", &fail_step as &dyn Fn(&QueuedIo)),
        ("failed write", &fail_write),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cacheflush.db");
        let path = path.to_str().unwrap();
        let files = Arc::new(MemoryIO::new());
        let io = Arc::new(QueuedIo::new_with_io(files.clone()));
        {
            let db = open(io.clone(), path);
            let conn = connect(&db);
            let writer = connect(&db);
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, value BLOB)")
                .unwrap();
            conn.execute("INSERT INTO t(id) VALUES (1)").unwrap();
            conn.execute("BEGIN IMMEDIATE").unwrap();
            conn.execute(INSERT_1500_PAGES).unwrap();

            inject(&io);
            let config = TursoDatabaseConfig {
                path: path.to_string(),
                experimental_features: None,
                async_io: false,
                encryption: None,
                vfs: IoBackend::Default,
                io: Some(io.clone()),
                db_file: None,
                page_codec: None,
                open_flags: OpenFlags::default(),
            };
            let flush = TursoConnection::new(&config, conn.clone()).cacheflush();
            assert!(flush.is_err(), "the flush must report it: {case}");
            io.clear_fault();
            conn.execute("ROLLBACK").unwrap();

            // Writes more frames than the first write of the flush, so a late second
            // write overwrites some of them.
            io.run_newest_first();
            writer
                .execute("INSERT INTO t VALUES (2, zeroblob(6000000))")
                .unwrap();
            io.drain_all().unwrap();
        }
        assert_both_rows(files, path, case);
    }
}

/// An open of an MVCC database completes an interrupted checkpoint: it copies the WAL to
/// the database file and writes a new header to the logical log. The async open must not
/// return an error before such a write finishes, because the caller can then open the
/// database again and commit.
#[tokio::test]
async fn async_open_keeps_later_commit() {
    for (file, kind) in [
        ("open.db", QueuedIoOpKind::Pwritev),
        ("-log", QueuedIoOpKind::Pwrite),
    ] {
        for failed_steps in [1, 3] {
            let case = format!("{kind:?} of {file}, {failed_steps} failed steps");
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("open.db");
            let path = path.to_str().unwrap();
            let files = Arc::new(MemoryIO::new());
            {
                let io = Arc::new(QueuedIo::new_with_io(files.clone()));
                let conn = connect(&open(io.clone(), path));
                conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
                conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
                    .unwrap();
                conn.execute("INSERT INTO t VALUES (1)").unwrap();
                // Ends the checkpoint when the log is empty and the WAL is not. The fault
                // stays, so that no later checkpoint completes it.
                io.fault_after("-wal", QueuedIoOpKind::Truncate, 0);
                assert!(checkpoint_truncate(&conn).is_err(), "{case}");
            }

            let io = Arc::new(QueuedIo::new_with_io(files.clone()));
            io.run_newest_first();
            io.fail_steps_after(file, kind, failed_steps);
            let opened = turso::Builder::new_local(path)
                .with_io_impl(io.clone())
                .build()
                .await;
            assert!(!io.step_fault_pending(), "no step failed: {case}");
            assert!(opened.is_err(), "the open must report the failure: {case}");
            io.clear_fault();

            {
                let conn = connect(&open(io.clone(), path));
                conn.execute("INSERT INTO t VALUES (2)").unwrap();
                if kind == QueuedIoOpKind::Pwritev {
                    // Copies row 2 to the page that the late write has an old image of.
                    checkpoint_truncate(&conn).unwrap();
                }
            }
            io.drain_all().unwrap();
            assert_both_rows(files, path, &case);
        }
    }
}

/// Inserts rows and fails a flush of the page cache, then rolls the rows back and commits
/// a row on another connection. `prepare` inserts the rows and injects the failure.
fn commit_after_failed_cacheflush(
    failed_steps: usize,
    prepare: impl Fn(&QueuedIo, &Arc<Connection>),
) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cacheflush.db");
    let path = path.to_str().unwrap();
    let files = Arc::new(MemoryIO::new());
    let io = Arc::new(QueuedIo::new_with_io(files.clone()));
    {
        let db = open(io.clone(), path);
        let conn = connect(&db);
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, value BLOB)")
            .unwrap();
        conn.execute("INSERT INTO t(id) VALUES (1)").unwrap();
        conn.execute("BEGIN IMMEDIATE").unwrap();

        io.run_newest_first();
        prepare(&io, &conn);
        assert!(conn.cacheflush().is_err(), "the flush must report it");
        assert!(!io.step_fault_pending(), "no step failed");
        io.clear_fault();
        conn.execute("ROLLBACK").unwrap();

        let writer = connect(&db);
        writer.execute("INSERT INTO t(id) VALUES (2)").unwrap();
        // A new flush must not continue the failed one, whose pages are rolled back.
        conn.cacheflush().unwrap();
        io.drain_all().unwrap();
    }
    assert_both_rows(files, path, &format!("{failed_steps} failed steps"));
}

/// Runs `operation` and makes `failed_steps` I/O steps fail while the `in_flight` request
/// is queued. Then commits a row on another connection, lets every request that is still
/// queued run, reopens the database and checks that the row is there. Returns the result
/// of `operation`.
fn commit_after_failed_wait(
    journal_mode: JournalMode,
    in_flight: InFlight,
    failed_steps: usize,
    operation: impl Fn(&Arc<Connection>) -> Result<()>,
) -> Result<()> {
    let case = format!("{journal_mode:?}, {in_flight:?}, {failed_steps} failed steps");
    // Tests that run at the same time must not share a path.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("checkpoint.db");
    let path = path.to_str().unwrap();
    let files = Arc::new(MemoryIO::new());
    let io = Arc::new(QueuedIo::new_with_io(files.clone()));
    let result = {
        let db = open(io.clone(), path);
        let conn = connect(&db);
        if journal_mode == JournalMode::Mvcc {
            conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
        }
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1)").unwrap();

        io.run_newest_first();
        match in_flight {
            InFlight::WalWrite => {
                io.fail_steps_after("-wal", QueuedIoOpKind::Pwritev, failed_steps)
            }
            InFlight::LogicalLogWrite => {
                io.fail_steps_after("-log", QueuedIoOpKind::Pwrite, failed_steps)
            }
            InFlight::WalTruncate => {
                io.fail_steps_after("-wal", QueuedIoOpKind::Truncate, failed_steps)
            }
            InFlight::BackfillWrite => {
                io.fail_steps_after(path, QueuedIoOpKind::Pwritev, failed_steps)
            }
        }
        let result = operation(&conn);
        assert!(!io.step_fault_pending(), "no step failed: {case}");
        io.clear_fault();

        let writer = connect(&db);
        writer.execute("INSERT INTO t VALUES (2)").unwrap();
        if matches!(in_flight, InFlight::BackfillWrite) {
            // Copies row 2 to the page that the late write has an old image of.
            let busy: Vec<(i64, i64, i64)> = writer.exec_rows("PRAGMA wal_checkpoint(TRUNCATE)");
            assert_eq!(busy, [(0, 0, 0)], "the locks were not released: {case}");
        }
        io.drain_all().unwrap();
        result
    };

    assert_both_rows(files, path, &case);
    result
}

/// Reopens the database and checks that the rows of both commits are there.
fn assert_both_rows(files: Arc<MemoryIO>, path: &str, case: &str) {
    let db = open(files, path);
    let conn = connect(&db);
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT id FROM t ORDER BY id");
    assert_eq!(rows, [(1,), (2,)], "a committed row was lost: {case}");
    let check: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
    assert_eq!(check, [("ok".to_string(),)], "{case}");
}

fn checkpoint_truncate(conn: &Arc<Connection>) -> Result<()> {
    conn.checkpoint(CheckpointMode::Truncate {
        upper_bound_inclusive: None,
    })
    .map(|_| ())
}

fn open(io: Arc<dyn IO>, path: &str) -> Arc<Database> {
    Database::open_file(io, path, Arc::new(SqliteDialect)).unwrap()
}

fn connect(db: &Arc<Database>) -> Arc<Connection> {
    db.connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap()
}
