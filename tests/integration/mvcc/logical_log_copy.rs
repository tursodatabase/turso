//! Tests of `Connection::read_mvcc_logical_log`, which returns a consistent
//! copy of the MVCC logical log: the header and the frames written up to the
//! end offset.

use super::checkpoint::{
    step_until_checkpoint_before_pager_commit_yield, step_until_done, FixedYieldInjector,
};
use super::group_commit::{step_until_done as step_until_commit_done, step_until_yield_or_done};
use super::test_db::MvccTestDbNoConn;
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use turso_core::io::{Buffer, FileSyncType};
use turso_core::mvcc::database::checkpoint::CheckpointYieldPoint;
use turso_core::mvcc::database::CommitYieldPoint;
use turso_core::mvcc::persistent_storage::logical_log::LOG_HDR_SIZE;
use turso_core::mvcc::persistent_storage::{DurableStorage, LogicalLogCopy, Storage};
use turso_core::mvcc::yield_hooks::YieldPointMarker;
use turso_core::{
    Completion, ConnectOpts, Connection, Database, File, LimboError, Result, SessionRole,
    StepResult, IO,
};

/// Right after `PRAGMA journal_mode = 'mvcc'` the file holds only the header
/// and the offset is 0. The copy has the header from the file and no frames.
#[test]
fn copy_of_header_only_log_has_the_header() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    let file = std::fs::read(log_path(&db)).unwrap();
    assert_eq!(
        file.len(),
        LOG_HDR_SIZE,
        "the log must hold only the header"
    );

    // Check the copy before and after the database is opened again, because
    // after the open the header comes from recovery.
    for _ in 0..2 {
        let conn = db.connect();
        let copy = read_log(&conn);
        assert_eq!(copy.header.as_ref().map(|h| h.as_slice()), Some(&file[..]));
        assert!(copy.salt.is_some());
        assert!(copy.header_in_file);
        assert!(copy.frames.is_empty());
        assert_eq!(copy.end_offset, 0);
        drop(conn);
        db.restart();
    }
}

/// A blocking checkpoint empties the file and keeps the header with its new
/// salt only in memory. The copy returns that header and says that the file
/// does not hold it. The next commit writes the same header to the file.
#[test]
fn copy_of_log_emptied_by_a_checkpoint_has_the_in_memory_header() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
    let before = read_log(&conn);

    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert_eq!(std::fs::metadata(log_path(&db)).unwrap().len(), 0);
    let after = read_log(&conn);
    assert!(after.header.is_some());
    assert!(!after.header_in_file);
    assert_ne!(after.salt, before.salt, "a checkpoint must change the salt");
    assert!(after.frames.is_empty());
    assert_eq!(after.end_offset, 0);

    conn.execute("INSERT INTO t VALUES (2, 'b')").unwrap();
    let file = std::fs::read(log_path(&db)).unwrap();
    assert_eq!(after.header.unwrap().as_slice(), &file[..LOG_HDR_SIZE]);
    assert_eq!(read_log(&conn).salt, after.salt);
}

/// After a TRUNCATE checkpoint the database is opened again with an empty log
/// file. Recovery sets no header, so the copy has no header and says that the
/// file does not hold one.
#[test]
fn copy_of_empty_log_after_a_restart_has_no_header() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    {
        let conn = db.connect();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    }
    db.restart();
    assert_eq!(std::fs::metadata(log_path(&db)).unwrap().len(), 0);

    let copy = read_log(&db.connect());
    assert_eq!(copy.header, None);
    assert_eq!(copy.salt, None);
    assert!(!copy.header_in_file);
    assert!(copy.frames.is_empty());
    assert_eq!(copy.end_offset, 0);
}

/// Recovery ends the log at the last whole frame and does not truncate the
/// file. The copy must stop at the end offset, not at the end of the file.
/// When the torn frame is the first frame, the end offset is the header size
/// and the copy has no frames.
#[test]
fn copy_stops_at_the_end_offset_when_the_file_has_a_torn_tail() {
    for with_frames in [false, true] {
        let mut db = MvccTestDbNoConn::new_with_random_db();
        if with_frames {
            let conn = db.connect();
            conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
                .unwrap();
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
                .unwrap();
            conn.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
        }
        db.close();
        let file_before = std::fs::read(log_path(&db)).unwrap();
        assert_eq!(file_before.len() > LOG_HDR_SIZE, with_frames);
        std::fs::OpenOptions::new()
            .append(true)
            .open(log_path(&db))
            .unwrap()
            .write_all(&[0xAB; 100])
            .unwrap();
        db.restart();

        let copy = read_log(&db.connect());
        assert_eq!(
            copy.header.as_ref().map(|h| h.as_slice()),
            Some(&file_before[..LOG_HDR_SIZE])
        );
        assert!(copy.header_in_file);
        assert_eq!(copy.end_offset as usize, file_before.len());
        assert_eq!(copy.frames, &file_before[LOG_HDR_SIZE..]);
    }
}

/// A blocking checkpoint holds the checkpoint lock in write mode and can empty
/// the log. The copy must return Busy while the checkpoint holds the lock.
#[test]
fn copy_is_busy_while_a_blocking_checkpoint_holds_the_lock() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let writer = db.connect();
    writer
        .execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    writer
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    writer.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
    // With threshold 0 the commit of the next INSERT runs a blocking
    // checkpoint. The checkpoint stops at the yield point with the lock held.
    writer
        .execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();

    let injector = FixedYieldInjector::new([CheckpointYieldPoint::BeforePagerCommit.point()]);
    writer.set_yield_injector(Some(injector.clone()));
    let mut checkpoint = writer.prepare("INSERT INTO t VALUES (2, 'b')").unwrap();
    let io = checkpoint.get_pager().io.clone();
    step_until_checkpoint_before_pager_commit_yield(&mut checkpoint, &injector, &io, "checkpoint");

    let reader = db.connect();
    assert!(matches!(
        reader.read_mvcc_logical_log(),
        Err(LimboError::Busy)
    ));

    writer.set_yield_injector(None);
    step_until_done(&mut checkpoint, &io, "checkpoint");
    let copy = read_log(&reader);
    assert!(copy.frames.is_empty());
    assert_eq!(copy.end_offset, 0);
}

/// The group commit leader has written the record of a waiting transaction,
/// but the offset did not move yet. The copy must not have that record.
#[test]
fn copy_does_not_have_a_record_whose_offset_did_not_move() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let setup = db.connect();
    setup
        .execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    setup
        .execute("CREATE TABLE t (pk INTEGER PRIMARY KEY, v INTEGER)")
        .unwrap();
    setup.execute("PRAGMA mvcc_group_commit = yes").unwrap();
    let before = read_log(&setup);

    let conn_a = db.connect();
    let conn_b = db.connect();
    conn_a.execute("BEGIN CONCURRENT").unwrap();
    conn_b.execute("BEGIN CONCURRENT").unwrap();
    conn_a.execute("INSERT INTO t VALUES (1, 1)").unwrap();
    conn_b.execute("INSERT INTO t VALUES (2, 1)").unwrap();
    for conn in [&conn_a, &conn_b] {
        conn.set_yield_injector(Some(FixedYieldInjector::new([
            CommitYieldPoint::LogRecordPrepared.point(),
            CommitYieldPoint::LogicalLogWriteIssued.point(),
        ])));
    }

    // Hold the commit lock so that both commits join one batch.
    let store = db.get_mvcc_store();
    assert!(store.lock_commits_for_testing());
    let mut commit_a = conn_a.prepare("COMMIT").unwrap();
    let mut commit_b = conn_b.prepare("COMMIT").unwrap();
    assert!(matches!(
        step_until_yield_or_done(&mut commit_a),
        StepResult::Yield
    ));
    assert!(matches!(
        step_until_yield_or_done(&mut commit_b),
        StepResult::Yield
    ));
    assert!(matches!(commit_a.step().unwrap(), StepResult::IO));
    assert!(matches!(commit_b.step().unwrap(), StepResult::IO));
    store.unlock_commits_for_testing();
    assert!(
        matches!(step_until_yield_or_done(&mut commit_a), StepResult::Yield),
        "the leader must yield after it issued the write of the waiter's record"
    );

    let during = read_log(&setup);
    let file_len = std::fs::metadata(log_path(&db)).unwrap().len();
    assert!(
        during.end_offset < file_len,
        "the file must hold a record after the end offset"
    );
    let file = std::fs::read(log_path(&db)).unwrap();
    assert_eq!(
        during.frames,
        &file[LOG_HDR_SIZE..during.end_offset as usize]
    );
    assert!(during.end_offset >= before.end_offset);

    conn_a.set_yield_injector(None);
    conn_b.set_yield_injector(None);
    step_until_commit_done(&mut commit_a);
    step_until_commit_done(&mut commit_b);
    let after = read_log(&setup);
    let file = std::fs::read(log_path(&db)).unwrap();
    assert_eq!(after.end_offset as usize, file.len());
    assert_eq!(after.frames, &file[LOG_HDR_SIZE..]);
}

/// A passive checkpoint empties the log without the checkpoint lock, so the
/// copy refuses to run when passive checkpoints are on.
#[test]
fn copy_fails_when_passive_checkpoints_are_on() {
    let db = MvccTestDbNoConn::new_with_random_db_passive();
    let conn = db.connect();
    assert!(matches!(
        conn.read_mvcc_logical_log(),
        Err(LimboError::InternalError(_))
    ));
}

/// A database that does not use MVCC has no logical log to copy.
#[test]
fn copy_is_none_without_mvcc() {
    let db = crate::common::TempDatabase::new_empty();
    let conn = db.connect_limbo();
    assert!(conn.read_mvcc_logical_log().unwrap().is_none());
}

/// A reset of the log after an external restore does not take the checkpoint
/// lock. If the reset runs while the copy reads the frames, the file is
/// shorter than the end offset. The copy must return `Busy` and not an error.
#[test]
fn copy_is_busy_when_the_log_is_reset_during_the_read() {
    let temp_dir = tempfile::TempDir::new().unwrap();
    let path = temp_dir.path().join("test.db");
    let (db, during_read) = open_mvcc_db_with_hooked_log(&path);
    let conn = connect(&db);
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
    let before = read_log(&conn);
    assert!(before.end_offset > LOG_HDR_SIZE as u64);

    *during_read.lock().unwrap() = Some(Box::new({
        let conn = conn.clone();
        move || reset_log(&conn)
    }));
    assert!(matches!(
        conn.read_mvcc_logical_log(),
        Err(LimboError::Busy)
    ));
    assert!(during_read.lock().unwrap().is_none(), "the reset must run");
    let after = read_log(&conn);
    assert_ne!(after.salt, before.salt, "a reset must change the salt");
    assert!(after.frames.is_empty());
}

/// After a reset during the read, commits can make the new log longer than
/// the old end offset. The read of the frames then returns bytes of the new
/// log. The copy must return `Busy` and not the old header with new bytes.
#[test]
fn copy_is_busy_when_a_new_log_grows_past_the_end_offset_during_the_read() {
    let temp_dir = tempfile::TempDir::new().unwrap();
    let path = temp_dir.path().join("test.db");
    let log_path = path.with_extension("db-log");
    let (db, during_read) = open_mvcc_db_with_hooked_log(&path);
    let conn = connect(&db);
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
    let before = read_log(&conn);
    assert!(before.end_offset > LOG_HDR_SIZE as u64);

    *during_read.lock().unwrap() = Some(Box::new({
        let writer = connect(&db);
        let log_path = log_path.clone();
        // One row that is longer than the old log.
        let value = "x".repeat(before.end_offset as usize);
        move || {
            reset_log(&writer);
            writer
                .execute(format!("INSERT INTO t VALUES (2, '{value}')"))
                .unwrap();
            assert!(
                std::fs::metadata(&log_path).unwrap().len() > before.end_offset,
                "the new log must be longer than the old end offset"
            );
        }
    }));
    assert!(matches!(
        conn.read_mvcc_logical_log(),
        Err(LimboError::Busy)
    ));
    assert!(during_read.lock().unwrap().is_none(), "the reset must run");
    let after = read_log(&conn);
    assert_ne!(after.salt, before.salt, "a reset must change the salt");
    let file = std::fs::read(&log_path).unwrap();
    assert_eq!(after.end_offset as usize, file.len());
    assert_eq!(after.frames, &file[LOG_HDR_SIZE..]);
}

/// If the header write of a reset fails, the log keeps its salt but its end
/// offset is 0. The copy that was reading must return `Busy`, because the log
/// no longer has the frames.
#[test]
fn copy_is_busy_when_a_reset_fails_during_the_read() {
    let temp_dir = tempfile::TempDir::new().unwrap();
    let path = temp_dir.path().join("test.db");
    let during_read = DuringRead::default();
    let fail_header_write = Arc::new(AtomicBool::new(false));
    let db = open_mvcc_db_with_storage(&path, {
        let during_read = during_read.clone();
        let fail_header_write = fail_header_write.clone();
        move |inner, io| {
            let file = Arc::new(HookedLogFile {
                inner,
                during_read,
                fail_header_write,
            });
            Arc::new(Storage::new(file, io, None))
        }
    });
    let conn = connect(&db);
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    let before = read_log(&conn);
    assert!(before.end_offset > LOG_HDR_SIZE as u64);

    *during_read.lock().unwrap() = Some(Box::new({
        let conn = conn.clone();
        move || {
            fail_header_write.store(true, Ordering::SeqCst);
            let store = conn.mv_store().clone().unwrap();
            assert!(store.reset_logical_log_after_external_restore().is_err());
            fail_header_write.store(false, Ordering::SeqCst);
        }
    }));
    assert!(matches!(
        conn.read_mvcc_logical_log(),
        Err(LimboError::Busy)
    ));
    assert!(during_read.lock().unwrap().is_none(), "the reset must run");
    let after = read_log(&conn);
    assert_eq!(after.salt, before.salt, "a failed reset keeps the salt");
    assert_eq!(after.end_offset, 0);
}

/// The copy holds the checkpoint lock until it has read the frames. A
/// TRUNCATE checkpoint that starts during the read must return `Busy`, and
/// the copy must have all frames.
#[test]
fn copy_blocks_a_checkpoint_during_the_read() {
    let temp_dir = tempfile::TempDir::new().unwrap();
    let path = temp_dir.path().join("test.db");
    let log_path = path.with_extension("db-log");
    let (db, during_read) = open_mvcc_db_with_hooked_log(&path);
    let conn = connect(&db);
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b')")
        .unwrap();
    let file = std::fs::read(&log_path).unwrap();
    assert!(file.len() > LOG_HDR_SIZE);

    let checkpoint_result = Arc::new(Mutex::new(None));
    *during_read.lock().unwrap() = Some(Box::new({
        let checkpointer = connect(&db);
        let checkpoint_result = checkpoint_result.clone();
        move || {
            let result = checkpointer.execute("PRAGMA wal_checkpoint(TRUNCATE)");
            *checkpoint_result.lock().unwrap() = Some(result);
        }
    }));
    let copy = read_log(&conn);
    let checkpoint_result = checkpoint_result.lock().unwrap().take();
    assert!(
        matches!(checkpoint_result, Some(Err(LimboError::Busy))),
        "the checkpoint during the read must be busy: {checkpoint_result:?}"
    );
    assert_eq!(copy.end_offset as usize, file.len());
    assert_eq!(copy.frames, &file[LOG_HDR_SIZE..]);

    // The copy released the lock, so a checkpoint now empties the log.
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert!(read_log(&conn).frames.is_empty());
}

/// A reload after an external restore gives the database a new MVCC store.
/// The lock and the checks of the copy belong to the old store, so a copy
/// that was reading during the reload must return `Busy`.
#[test]
fn copy_is_busy_when_the_store_is_replaced_during_the_read() {
    let temp_dir = tempfile::TempDir::new().unwrap();
    let path = temp_dir.path().join("test.db");
    let (db, during_read) = open_mvcc_db_with_hooked_log(&path);
    let conn = connect(&db);
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
    let before = read_log(&conn);
    assert!(!before.frames.is_empty());

    *during_read.lock().unwrap() = Some(Box::new({
        let conn = conn.clone();
        move || conn.reload_wal_after_external_restore().unwrap()
    }));
    assert!(matches!(
        conn.read_mvcc_logical_log(),
        Err(LimboError::Busy)
    ));
    assert!(during_read.lock().unwrap().is_none(), "the reload must run");
    // The new store recovered the same log.
    assert_eq!(read_log(&conn), before);
}

/// A read can return fewer bytes than asked without an error. The copy must
/// read again until it has all frames up to the end offset.
#[test]
fn copy_reads_again_after_a_short_read() {
    /// Returns at most 7 bytes from each read while `short` is set.
    struct ShortReadFile {
        inner: Arc<dyn File>,
        short: Arc<AtomicBool>,
    }

    impl File for ShortReadFile {
        fn lock_file(&self, exclusive: bool) -> Result<()> {
            self.inner.lock_file(exclusive)
        }
        fn unlock_file(&self) -> Result<()> {
            self.inner.unlock_file()
        }
        fn pread(&self, pos: u64, c: Completion) -> Result<Completion> {
            let len = c.as_read().buf().len();
            if !self.short.load(Ordering::SeqCst) || len <= 7 {
                return self.inner.pread(pos, c);
            }
            let short_buf = Arc::new(Buffer::new_temporary(7));
            let outer = c.clone();
            let inner_c = Completion::new_read(short_buf, move |res| {
                let (buf, n) = res.expect("read of the short buffer");
                let dst = outer.as_read().buf().as_mut_ptr();
                // SAFETY: `dst` holds more than 7 bytes and `n` is at most 7.
                unsafe { std::ptr::copy_nonoverlapping(buf.as_ptr(), dst, n as usize) };
                outer.complete(n);
                None
            });
            let _inner_c = self.inner.pread(pos, inner_c)?;
            Ok(c)
        }
        fn pwrite(&self, pos: u64, buffer: Arc<Buffer>, c: Completion) -> Result<Completion> {
            self.inner.pwrite(pos, buffer, c)
        }
        fn sync(&self, c: Completion, sync_type: FileSyncType) -> Result<Completion> {
            self.inner.sync(c, sync_type)
        }
        fn size(&self) -> Result<u64> {
            self.inner.size()
        }
        fn truncate(&self, len: u64, c: Completion) -> Result<Completion> {
            self.inner.truncate(len, c)
        }
    }

    let temp_dir = tempfile::TempDir::new().unwrap();
    let path = temp_dir.path().join("test.db");
    let short = Arc::new(AtomicBool::new(false));
    let db = open_mvcc_db_with_storage(&path, {
        let short = short.clone();
        move |inner, io| {
            let file = Arc::new(ShortReadFile { inner, short });
            Arc::new(Storage::new(file, io, None))
        }
    });
    let conn = connect(&db);
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b')")
        .unwrap();
    let file = std::fs::read(path.with_extension("db-log")).unwrap();

    short.store(true, Ordering::SeqCst);
    let copy = read_log(&conn);
    short.store(false, Ordering::SeqCst);
    assert_eq!(copy.end_offset as usize, file.len());
    assert_eq!(copy.frames, &file[LOG_HDR_SIZE..]);
}

/// Resets the log as the sync engine does after an external restore, and
/// waits for the reset.
fn reset_log(conn: &Arc<Connection>) {
    let store = conn
        .mv_store()
        .clone()
        .expect("an MVCC database has a store");
    let reset = store.reset_logical_log_after_external_restore().unwrap();
    conn.get_pager().io.wait_for_completion(reset).unwrap();
}

/// A closure that [`HookedLogFile`] runs inside a read of the frames.
type DuringRead = Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>;

/// Creates an MVCC database at `path`, then opens it again with a log file
/// that runs the closure in the returned slot inside the next read of the
/// frames.
fn open_mvcc_db_with_hooked_log(path: &std::path::Path) -> (Arc<Database>, DuringRead) {
    let during_read = DuringRead::default();
    let db = open_mvcc_db_with_storage(path, {
        let during_read = during_read.clone();
        move |inner, io| {
            let file = Arc::new(HookedLogFile {
                inner,
                during_read,
                fail_header_write: Arc::default(),
            });
            Arc::new(Storage::new(file, io, None))
        }
    });
    (db, during_read)
}

/// A log file that runs the closure in `during_read` once, inside the next
/// read of the frames. The file drops the closure after the run, so the
/// connections that the closure holds do not keep the database open. While
/// `fail_header_write` is set, a write of the header fails.
struct HookedLogFile {
    inner: Arc<dyn File>,
    during_read: DuringRead,
    fail_header_write: Arc<AtomicBool>,
}

impl File for HookedLogFile {
    fn lock_file(&self, exclusive: bool) -> Result<()> {
        self.inner.lock_file(exclusive)
    }
    fn unlock_file(&self) -> Result<()> {
        self.inner.unlock_file()
    }
    fn pread(&self, pos: u64, c: Completion) -> Result<Completion> {
        if pos == LOG_HDR_SIZE as u64 {
            let during_read = self.during_read.lock().unwrap().take();
            if let Some(during_read) = during_read {
                during_read();
            }
        }
        self.inner.pread(pos, c)
    }
    fn pwrite(&self, pos: u64, buffer: Arc<Buffer>, c: Completion) -> Result<Completion> {
        if pos == 0 && self.fail_header_write.load(Ordering::SeqCst) {
            return Err(LimboError::InternalError("header write failed".to_string()));
        }
        self.inner.pwrite(pos, buffer, c)
    }
    fn sync(&self, c: Completion, sync_type: FileSyncType) -> Result<Completion> {
        self.inner.sync(c, sync_type)
    }
    fn size(&self) -> Result<u64> {
        self.inner.size()
    }
    fn truncate(&self, len: u64, c: Completion) -> Result<Completion> {
        self.inner.truncate(len, c)
    }
}

/// Creates an MVCC database at `path`, then opens it again with the durable
/// storage that `make_storage` builds from the log file.
fn open_mvcc_db_with_storage(
    path: &std::path::Path,
    make_storage: impl FnOnce(Arc<dyn File>, Arc<dyn IO>) -> Arc<dyn DurableStorage>,
) -> Arc<Database> {
    use turso_core::io::PlatformIO;
    use turso_core::{DatabaseOpts, OpenFlags, OpenOptions};
    use turso_sqlite::SqliteDialect;

    let path_str = path.to_str().unwrap();
    {
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
        let db = Database::open_file_with_flags(
            io,
            path_str,
            OpenFlags::default(),
            DatabaseOpts::new(),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let conn = connect(&db);
        conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
        conn.close().unwrap();
    }
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let log_file = io
        .open_file(
            path.with_extension("db-log").to_str().unwrap(),
            OpenFlags::default(),
            false,
        )
        .unwrap();
    let storage = make_storage(log_file, io.clone());
    Database::open(
        io,
        path_str,
        OpenOptions::new(Arc::new(SqliteDialect)).durable_storage(storage),
    )
    .unwrap()
}

/// Opens a connection as a superuser.
fn connect(db: &Arc<Database>) -> Arc<Connection> {
    db.connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap()
}

/// Returns the path of the logical log file of `db`.
fn log_path(db: &MvccTestDbNoConn) -> PathBuf {
    PathBuf::from(db.path()).with_extension("db-log")
}

/// Copies the logical log of an MVCC database.
fn read_log(conn: &Arc<Connection>) -> LogicalLogCopy {
    conn.read_mvcc_logical_log()
        .unwrap()
        .expect("an MVCC database has a logical log")
}
