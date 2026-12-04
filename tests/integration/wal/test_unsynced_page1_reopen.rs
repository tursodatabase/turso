//! Regression tests for https://github.com/tursodatabase/turso/issues/12939
//!
//! The first write of a new database writes page 1 and fsyncs it. If that
//! fsync fails, or the process stops before it finishes, page 1 is not durable
//! (it does not survive a power loss). A later open sees a database file with
//! one page, so it does not write page 1 again. Its commits go only to the
//! WAL. After a power loss, the database file is empty, and the open deletes
//! the WAL with all its commits.
//!
//! An open with `Database::do_open` does not use the process-wide registry of
//! databases, so it reads the files again, as a new process does. A process
//! stops with `std::mem::forget`, so that no close runs. A close checkpoints
//! the WAL and fsyncs the database file, and that hides the bug.

use asserting::prelude::*;
use std::sync::Arc;

use turso_core::{
    ConnectOpts, Connection, Database, DatabaseOpts, LimboError, OpenOptions, SessionRole,
    StepResult, IO,
};
use turso_sqlite::SqliteDialect;

use crate::common::limbo_exec_rows;
use crate::queued_io::{QueuedIo, QueuedIoOpKind};
use crate::unreliable_io::UnreliableIo;

/// The control case: the fsync of page 1 succeeds.
#[test]
fn test_commits_survive_power_loss_after_page1_fsync_succeeds() {
    let path = "page1-ok.db";
    let unreliable = Arc::new(UnreliableIo::new());
    let (db, conn) = open(unreliable.clone(), path);
    limbo_exec_rows(&conn, "CREATE TABLE t(x)");
    kill(db, conn);

    assert_new_process_commits_survive_power_loss(&unreliable, path);
}

/// The fsync of page 1 fails. As on Linux, page 1 then does not become
/// durable, also after a later fsync that succeeds. So an fsync alone does
/// not make this test pass. The fix must write page 1 again.
#[test]
fn test_commits_survive_power_loss_after_page1_fsync_fails() {
    let path = "page1-fsync-fails.db";
    let unreliable = Arc::new(UnreliableIo::new());
    let (db, conn) = open(unreliable.clone(), path);
    unreliable.fail_next_sync(path);
    assert!(conn.execute("CREATE TABLE t(x)").is_err());
    assert!(
        unreliable
            .durable_files()
            .get(path)
            .is_none_or(Vec::is_empty),
        "page 1 is not durable"
    );
    kill(db, conn);

    assert_new_process_commits_survive_power_loss(&unreliable, path);
}

/// The process stops after the write of page 1 and before its fsync finishes.
#[test]
fn test_commits_survive_power_loss_after_a_stop_before_page1_fsync() {
    let path = "page1-stop.db";
    let unreliable = Arc::new(UnreliableIo::new());
    // QueuedIo runs a request only when the test steps it. This lets the test
    // stop the process between the write of page 1 and its fsync.
    let queued = Arc::new(QueuedIo::new_with_io(unreliable.clone()));
    let (db, conn) = open(queued.clone(), path);
    let mut stmt = conn.prepare("CREATE TABLE t(x)").unwrap();
    loop {
        assert!(matches!(stmt.step().unwrap(), StepResult::IO));
        let next = queued.pending_events().into_iter().next().unwrap();
        if next.kind == QueuedIoOpKind::Sync && next.path == path {
            break;
        }
        queued.step_one().unwrap();
    }
    assert!(unreliable.has_unsynced_writes(path), "page 1 is written");
    assert!(
        unreliable
            .durable_files()
            .get(path)
            .is_none_or(Vec::is_empty),
        "page 1 is not durable"
    );
    std::mem::forget(stmt);
    kill(db, conn);

    assert_new_process_commits_survive_power_loss(&unreliable, path);
}

/// The fsync of page 1 fails, and the same connection writes again.
#[test]
fn test_commits_survive_power_loss_after_a_retry_of_a_failed_page1_fsync() {
    let path = "page1-fsync-retry.db";
    let unreliable = Arc::new(UnreliableIo::new());
    let (db, conn) = open(unreliable.clone(), path);
    unreliable.fail_next_sync(path);
    assert!(conn.execute("CREATE TABLE t(x)").is_err());
    commit_rows(&conn);
    kill(db, conn);

    assert_rows_survive_power_loss(&unreliable, path);
}

/// The write of page 1 of a new database fails, and the same connection
/// writes again. The retry must write page 1 again: the database file has no
/// page 1 to read back.
#[test]
fn test_commits_survive_power_loss_after_a_retry_of_a_failed_page1_write() {
    let path = "page1-write-retry.db";
    let unreliable = Arc::new(UnreliableIo::new());
    let queued = Arc::new(QueuedIo::new_with_io(unreliable.clone()));
    let (db, conn) = open(queued.clone(), path);
    queued.fail_next_request(QueuedIoOpKind::Pwrite);
    assert!(conn.execute("CREATE TABLE t(x)").is_err());
    commit_rows(&conn);
    kill(db, conn);

    assert_rows_survive_power_loss(&unreliable, path);
}

/// A checkpoint does not run while a first write writes page 1 again.
/// Otherwise the checkpoint can copy the newer page 1 from the WAL to the
/// database file, and then the write puts the old page 1 back over it.
#[test]
fn test_checkpoint_does_not_run_during_the_new_write_of_page1() {
    let path = "page1-checkpoint.db";
    let unreliable = Arc::new(UnreliableIo::new());
    // Page 1 in the WAL has table t. Page 1 in the database file does not.
    let (db, conn) = open(unreliable.clone(), path);
    commit_rows(&conn);
    kill(db, conn);

    let queued = Arc::new(QueuedIo::new_with_io(unreliable.clone()));
    let (db, writer) = open(queued.clone(), path);
    let checkpointer = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let mut insert = writer.prepare("INSERT INTO t VALUES (4)").unwrap();
    let write_of_page1 = loop {
        assert!(matches!(insert.step().unwrap(), StepResult::IO));
        let next = queued.pending_events().into_iter().next().unwrap();
        if next.kind == QueuedIoOpKind::Pwrite && next.path == path {
            break next.id;
        }
        queued.step_one().unwrap();
    };
    let mut checkpoint = checkpointer
        .prepare("PRAGMA wal_checkpoint(PASSIVE)")
        .unwrap();
    loop {
        match checkpoint.step() {
            Ok(StepResult::IO) => {
                let next = queued
                    .pending_events()
                    .into_iter()
                    .find(|event| event.id != write_of_page1)
                    .expect("the checkpoint waits for a request of its own");
                queued.step_request(&next.id, false).unwrap();
            }
            Ok(StepResult::Row | StepResult::Yield) => {}
            Ok(StepResult::Done | StepResult::Busy) | Err(LimboError::Busy) => break,
            result => panic!("unexpected checkpoint result: {result:?}"),
        }
    }
    drop(checkpoint);
    loop {
        match insert.step().unwrap() {
            StepResult::IO => {
                queued.step_one().unwrap();
            }
            StepResult::Done => break,
            result => panic!("unexpected insert result: {result:?}"),
        }
    }
    drop(insert);
    limbo_exec_rows(&checkpointer, "PRAGMA wal_checkpoint(TRUNCATE)");
    std::mem::forget(checkpointer);
    kill(db, writer);

    let (_db, conn) = open(unreliable.clone(), path);
    assert_that!(limbo_exec_rows(&conn, "SELECT x FROM t ORDER BY x")).is_equal_to(vec![
        row![1],
        row![2],
        row![3],
        row![4],
    ]);
}

/// A first write does not get `Busy` while a checkpoint is in progress, if
/// the WAL has commits. Their writer made page 1 durable before it committed
/// them, so the write does not need the checkpoint lock.
#[test]
fn test_first_write_runs_during_a_checkpoint_when_the_wal_has_commits() {
    let path = "page1-busy.db";
    let unreliable = Arc::new(UnreliableIo::new());
    let (db, conn) = open(unreliable.clone(), path);
    commit_rows(&conn);
    kill(db, conn);

    let queued = Arc::new(QueuedIo::new_with_io(unreliable.clone()));
    let (db, checkpointer) = open(queued.clone(), path);
    let writer = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let mut checkpoint = checkpointer
        .prepare("PRAGMA wal_checkpoint(PASSIVE)")
        .unwrap();
    // The checkpoint holds the checkpoint lock until it finishes. Stop it at
    // its write to the database file.
    loop {
        assert!(matches!(checkpoint.step().unwrap(), StepResult::IO));
        let next = queued.pending_events().into_iter().next().unwrap();
        if next.kind == QueuedIoOpKind::Pwritev && next.path == path {
            break;
        }
        queued.step_one().unwrap();
    }
    let mut insert = writer.prepare("INSERT INTO t VALUES (4)").unwrap();
    loop {
        match insert.step() {
            Ok(StepResult::IO) => {
                queued.step_one().unwrap();
            }
            Ok(StepResult::Done) => break,
            result => panic!("unexpected insert result: {result:?}"),
        }
    }
    drop(insert);
    loop {
        match checkpoint.step().unwrap() {
            StepResult::IO => {
                queued.step_one().unwrap();
            }
            StepResult::Row | StepResult::Yield => {}
            StepResult::Done => break,
            result => panic!("unexpected checkpoint result: {result:?}"),
        }
    }
    drop(checkpoint);
    std::mem::forget(checkpointer);
    kill(db, writer);

    let (_dir, recovered) = unreliable.crash_now_and_recover(path).unwrap();
    assert_that!(limbo_exec_rows(&recovered, "SELECT x FROM t ORDER BY x")).is_equal_to(vec![
        row![1],
        row![2],
        row![3],
        row![4],
    ]);
}

/// The fsync of page 1 of an attached database fails. After DETACH and a new
/// ATTACH, the first commit to that database must write page 1 again.
#[test]
fn test_commits_survive_power_loss_after_a_new_attach() {
    let path = "page1-attach-main.db";
    let aux_path = "page1-attach-aux.db";
    let unreliable = Arc::new(UnreliableIo::new());
    let (db, conn) = open(unreliable.clone(), path);
    limbo_exec_rows(&conn, &format!("ATTACH '{aux_path}' AS aux"));
    unreliable.fail_next_sync(aux_path);
    assert!(conn.execute("CREATE TABLE aux.t(x)").is_err());
    limbo_exec_rows(&conn, "DETACH aux");
    limbo_exec_rows(&conn, &format!("ATTACH '{aux_path}' AS aux"));
    limbo_exec_rows(&conn, "CREATE TABLE IF NOT EXISTS aux.t(x)");
    limbo_exec_rows(&conn, "INSERT INTO aux.t VALUES (1), (2), (3)");
    kill(db, conn);

    assert_rows_survive_power_loss(&unreliable, aux_path);
}

/// In-place VACUUM makes page 1 durable before it fsyncs the WAL, also when
/// it is the first write of a process.
#[test]
fn test_vacuum_makes_page1_durable_before_it_fsyncs_the_wal() {
    let path = "page1-vacuum.db";
    let unreliable = Arc::new(UnreliableIo::new());
    let (db, conn) = open(unreliable.clone(), path);
    unreliable.fail_next_sync(path);
    assert!(conn.execute("CREATE TABLE t(x)").is_err());
    kill(db, conn);

    let (db, conn) = open(unreliable.clone(), path);
    unreliable.arm_crash_on_sync(&format!("{path}-wal"));
    limbo_exec_rows(&conn, "VACUUM");
    kill(db, conn);
    let snapshot = unreliable
        .take_crash_snapshot()
        .expect("VACUUM fsyncs the WAL");
    assert_that!(snapshot.files.get(path).map_or(0, Vec::len)).is_at_least(4096);
}

/// A new process commits 3 rows and stops. Then the power fails, and the next
/// open must find the 3 rows.
fn assert_new_process_commits_survive_power_loss(unreliable: &Arc<UnreliableIo>, path: &str) {
    let (db, conn) = open(unreliable.clone(), path);
    commit_rows(&conn);
    kill(db, conn);

    assert_rows_survive_power_loss(unreliable, path);
}

/// Commits the rows 1, 2 and 3 to table `t`.
fn commit_rows(conn: &Arc<Connection>) {
    limbo_exec_rows(conn, "CREATE TABLE IF NOT EXISTS t(x)");
    limbo_exec_rows(conn, "INSERT INTO t VALUES (1), (2), (3)");
}

/// The power fails, and the next open must find the rows of [`commit_rows`].
fn assert_rows_survive_power_loss(unreliable: &Arc<UnreliableIo>, path: &str) {
    let (_dir, recovered) = unreliable.crash_now_and_recover(path).unwrap();
    assert_that!(limbo_exec_rows(&recovered, "SELECT x FROM t ORDER BY x")).is_equal_to(vec![
        row![1],
        row![2],
        row![3],
    ]);
}

/// Opens the database as a new process does. VACUUM and ATTACH are on for the
/// tests that use them.
fn open(io: Arc<dyn IO>, path: &str) -> (Arc<Database>, Arc<Connection>) {
    let options = OpenOptions::new(Arc::new(SqliteDialect))
        .db_opts(DatabaseOpts::new().with_vacuum(true).with_attach(true));
    let db = Database::do_open(io, path, options).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    (db, conn)
}

/// Stops the process at once, as `kill -9` does. No destructor runs.
fn kill(db: Arc<Database>, conn: Arc<Connection>) {
    std::mem::forget(conn);
    std::mem::forget(db);
}
