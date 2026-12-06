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
    Buffer, Completion, ConnectOpts, Connection, Database, DatabaseOpts, EncryptionKey,
    EncryptionOpts, LimboError, OpenFlags, OpenOptions, PlatformIO, SessionRole, Statement,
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

/// A TRUNCATE checkpoint restarts the WAL before it fsyncs the database file.
/// If that fsync fails, the old WAL frames are the only durable copy of the
/// pages that the checkpoint copied. The first write must then not make the
/// new page 1 durable without those pages, and must not overwrite the frames.
#[test]
fn test_first_write_after_a_failed_checkpoint_fsync_keeps_the_database_consistent() {
    let path = "page1-failed-checkpoint.db";
    let unreliable = Arc::new(UnreliableIo::new());
    let (db, conn) = open(unreliable.clone(), path);
    commit_rows(&conn);
    kill(db, conn);

    let (db, conn) = open(unreliable.clone(), path);
    unreliable.fail_next_sync(path);
    assert!(conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").is_err());
    assert!(conn.execute("INSERT INTO t VALUES (4)").is_err());
    kill(db, conn);

    assert_rows_survive_power_loss(&unreliable, path);
}

/// A TRUNCATE checkpoint statement is dropped while its fsync of the database
/// file is in flight. The drop waits for the fsync. If the fsync succeeds,
/// writes on all connections run. If it fails, the first write fails.
#[test]
fn test_first_write_after_a_dropped_checkpoint_depends_on_its_fsync() {
    for fsync_fails in [false, true] {
        let path = format!("page1-dropped-checkpoint-{fsync_fails}.db");
        let unreliable = Arc::new(UnreliableIo::new());
        let (db, conn) = open(unreliable.clone(), &path);
        commit_rows(&conn);
        kill(db, conn);

        let queued = Arc::new(QueuedIo::new_with_io(unreliable.clone()));
        let (db, conn) = open(queued.clone(), &path);
        let mut checkpoint = conn.prepare("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        step_until_request(&mut checkpoint, &queued, QueuedIoOpKind::Sync, &path);
        if fsync_fails {
            unreliable.fail_next_sync(&path);
        }
        drop(checkpoint);
        if fsync_fails {
            assert!(conn.execute("INSERT INTO t VALUES (4)").is_err());
            kill(db, conn);
            assert_rows_survive_power_loss(&unreliable, &path);
            continue;
        }
        limbo_exec_rows(&conn, "INSERT INTO t VALUES (4)");
        let other = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        limbo_exec_rows(&other, "INSERT INTO t VALUES (5)");
        std::mem::forget(other);
        kill(db, conn);

        let (_dir, recovered) = unreliable.crash_now_and_recover(&path).unwrap();
        assert_that!(limbo_exec_rows(&recovered, "SELECT x FROM t ORDER BY x")).is_equal_to(vec![
            row![1],
            row![2],
            row![3],
            row![4],
            row![5],
        ]);
    }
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
    let file = snapshot.files.get(path).map_or(&[][..], Vec::as_slice);
    assert_that!(file.len()).is_at_least(4096);
    assert_that!(&file[..16]).is_equal_to(&b"SQLite format 3\0"[..]);
}

/// A VACUUM that stops during the page 1 step must not keep the checkpoint
/// lock.
#[test]
fn test_a_vacuum_stopped_during_the_page1_step_releases_the_checkpoint_lock() {
    for kind in [
        QueuedIoOpKind::Pread,
        QueuedIoOpKind::Pwrite,
        QueuedIoOpKind::Sync,
    ] {
        let path = format!("page1-vacuum-stopped-{kind:?}.db");
        let unreliable = Arc::new(UnreliableIo::new());
        commit_rows_with_an_empty_wal(&unreliable, &path);

        let queued = Arc::new(QueuedIo::new_with_io(unreliable.clone()));
        let (db, conn) = open(queued.clone(), &path);
        let mut vacuum = conn.prepare("VACUUM").unwrap();
        step_until_request(&mut vacuum, &queued, kind, &path);
        drop(vacuum);

        let other = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        limbo_exec_rows(&other, "INSERT INTO t VALUES (5)");
        assert_that!(limbo_exec_rows(&other, "PRAGMA wal_checkpoint(TRUNCATE)"))
            .is_equal_to(vec![row![0, 0, 0]]);
    }
}

/// With encryption, the new write of page 1 writes the bytes that the file
/// has. A new encryption of the page gives different bytes, and a power loss
/// can then tear the write: some sectors of page 1 are new and the others are
/// old, and the page does not decrypt.
#[test]
fn test_a_torn_new_write_of_an_encrypted_page1_keeps_the_database_readable() {
    let path = "page1-encrypted.db";
    let unreliable = Arc::new(UnreliableIo::new());
    let (db, conn) = open_encrypted(unreliable.clone(), path);
    commit_rows(&conn);
    kill(db, conn);
    let old_page1 = unreliable.durable_files()[path][..4096].to_vec();

    let (db, conn) = open_encrypted(unreliable.clone(), path);
    limbo_exec_rows(&conn, "INSERT INTO t VALUES (4)");
    kill(db, conn);

    let files = unreliable.durable_files();
    let mut torn = files[path].clone();
    torn[512..4096].copy_from_slice(&old_page1[512..]);
    let dir = tempfile::TempDir::new().unwrap();
    let torn_path = dir.path().join("torn.db");
    std::fs::write(&torn_path, torn).unwrap();
    std::fs::write(
        dir.path().join("torn.db-wal"),
        &files[&format!("{path}-wal")],
    )
    .unwrap();
    let io = Arc::new(PlatformIO::new().unwrap());
    let (_db, conn) = open_encrypted(io, torn_path.to_str().unwrap());
    assert_that!(limbo_exec_rows(&conn, "SELECT x FROM t ORDER BY x")).is_equal_to(vec![
        row![1],
        row![2],
        row![3],
        row![4],
    ]);
}

/// A write that stops during the page 1 step must not keep the checkpoint
/// lock. Otherwise every checkpoint fails, and with an empty WAL the first
/// write of every other connection gets `Busy`. The write stops at each I/O of
/// the step: the read, the write and the fsync of page 1.
#[test]
fn test_a_write_stopped_during_the_page1_step_releases_the_checkpoint_lock() {
    for kind in [
        QueuedIoOpKind::Pread,
        QueuedIoOpKind::Pwrite,
        QueuedIoOpKind::Sync,
    ] {
        for in_transaction in [false, true] {
            let path = format!("page1-stopped-{kind:?}-{in_transaction}.db");
            let unreliable = Arc::new(UnreliableIo::new());
            commit_rows_with_an_empty_wal(&unreliable, &path);

            let queued = Arc::new(QueuedIo::new_with_io(unreliable.clone()));
            let (db, conn) = open(queued.clone(), &path);
            // In autocommit, an open read statement keeps the read
            // transaction after the write stops.
            let mut select = conn.prepare("SELECT x FROM t").unwrap();
            if in_transaction {
                conn.execute("BEGIN").unwrap();
            } else {
                step_to_row(&mut select, &queued);
            }
            let mut insert = conn.prepare("INSERT INTO t VALUES (4)").unwrap();
            step_until_request(&mut insert, &queued, kind, &path);
            drop(insert);
            if in_transaction {
                // The write stopped before it finished, so the transaction
                // is rollback-only, and the COMMIT rolls it back.
                assert!(conn.execute("COMMIT").is_err());
            } else {
                while !matches!(step(&mut select, &queued), StepResult::Done) {}
            }
            drop(select);

            let other = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            limbo_exec_rows(&other, "INSERT INTO t VALUES (5)");
            assert_that!(limbo_exec_rows(&other, "PRAGMA wal_checkpoint(TRUNCATE)"))
                .is_equal_to(vec![row![0, 0, 0]]);
        }
    }
}

/// A read statement on the same connection can run while a write waits in the
/// page 1 step.
#[test]
fn test_a_read_runs_while_a_write_waits_in_the_page1_step() {
    let path = "page1-read-during-step.db";
    let unreliable = Arc::new(UnreliableIo::new());
    commit_rows_with_an_empty_wal(&unreliable, path);

    let queued = Arc::new(QueuedIo::new_with_io(unreliable.clone()));
    let (_db, conn) = open(queued.clone(), path);
    let mut insert = conn.prepare("INSERT INTO t VALUES (4)").unwrap();
    step_until_request(&mut insert, &queued, QueuedIoOpKind::Pread, path);
    assert_that!(limbo_exec_rows(&conn, "SELECT count(*) FROM t")).is_equal_to(vec![row![3]]);
    while !matches!(step(&mut insert, &queued), StepResult::Done) {}
    drop(insert);
    assert_that!(limbo_exec_rows(&conn, "SELECT count(*) FROM t")).is_equal_to(vec![row![4]]);
}

/// A new process commits 3 rows and stops. Then the power fails, and the next
/// open must find the 3 rows.
fn assert_new_process_commits_survive_power_loss(unreliable: &Arc<UnreliableIo>, path: &str) {
    let (db, conn) = open(unreliable.clone(), path);
    commit_rows(&conn);
    kill(db, conn);

    assert_rows_survive_power_loss(unreliable, path);
}

/// Commits the rows 1, 2 and 3 to table `t` in a process that stops after a
/// TRUNCATE checkpoint, so the WAL is empty.
fn commit_rows_with_an_empty_wal(unreliable: &Arc<UnreliableIo>, path: &str) {
    let (db, conn) = open(unreliable.clone(), path);
    commit_rows(&conn);
    limbo_exec_rows(&conn, "PRAGMA wal_checkpoint(TRUNCATE)");
    kill(db, conn);
}

/// Steps `stmt` once. When it waits for I/O, runs the next queued request.
fn step(stmt: &mut Statement, queued: &QueuedIo) -> StepResult {
    let result = stmt.step().unwrap();
    if matches!(result, StepResult::IO) {
        queued.step().unwrap();
    }
    result
}

/// Steps `stmt` until it returns its first row.
fn step_to_row(stmt: &mut Statement, queued: &QueuedIo) {
    while !matches!(step(stmt, queued), StepResult::Row) {}
}

/// Steps `stmt` until the next queued request is a `kind` request on `path`,
/// and leaves that request in the queue.
fn step_until_request(stmt: &mut Statement, queued: &QueuedIo, kind: QueuedIoOpKind, path: &str) {
    loop {
        assert!(matches!(stmt.step().unwrap(), StepResult::IO));
        let next = queued.pending_events().into_iter().next();
        if next.is_some_and(|next| next.kind == kind && next.path == path) {
            return;
        }
        queued.step().unwrap();
    }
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

/// After a failed fsync, the OS can drop page 1 from its cache. A read of
/// page 1 then gets the bytes on the disk, for example zeros. The new write of
/// page 1 must then fail, and not report page 1 as durable.
#[test]
fn test_new_write_of_page1_fails_when_the_file_has_no_valid_page1() {
    let path = "page1-zeros.db";
    let unreliable = Arc::new(UnreliableIo::new());
    let (db, conn) = open(unreliable.clone(), path);
    commit_rows(&conn);
    kill(db, conn);

    let (db, conn) = open(unreliable.clone(), path);
    let file = unreliable.open_file(path, OpenFlags::None, false).unwrap();
    let zeros = Arc::new(Buffer::new_temporary_zeroed(4096));
    let write = file
        .pwrite(0, zeros, Completion::new_write(|_| {}))
        .unwrap();
    unreliable.wait_for_completion(write).unwrap();
    let err = conn.execute("INSERT INTO t VALUES (4)").unwrap_err();
    assert!(matches!(err, LimboError::Corrupt(_)), "{err:?}");
    kill(db, conn);
}

/// Opens the encrypted database as a new process does.
fn open_encrypted(io: Arc<dyn IO>, path: &str) -> (Arc<Database>, Arc<Connection>) {
    let hexkey = "01".repeat(32);
    let options = OpenOptions::new(Arc::new(SqliteDialect))
        .db_opts(DatabaseOpts::new().with_encryption(true))
        .encryption(EncryptionOpts {
            cipher: "aegis256".to_string(),
            hexkey: hexkey.clone(),
        });
    let db = Database::do_open(io, path, options).unwrap();
    let key = EncryptionKey::from_hex_string(&hexkey).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser).with_encryption_key(Some(key)))
        .unwrap();
    (db, conn)
}

/// Stops the process at once, as `kill -9` does. No destructor runs.
fn kill(db: Arc<Database>, conn: Arc<Connection>) {
    std::mem::forget(conn);
    std::mem::forget(db);
}
