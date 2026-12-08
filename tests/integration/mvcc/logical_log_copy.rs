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
use std::sync::Arc;
use turso_core::mvcc::database::checkpoint::CheckpointYieldPoint;
use turso_core::mvcc::database::CommitYieldPoint;
use turso_core::mvcc::persistent_storage::logical_log::LOG_HDR_SIZE;
use turso_core::mvcc::persistent_storage::LogicalLogCopy;
use turso_core::mvcc::yield_hooks::YieldPointMarker;
use turso_core::{Connection, LimboError, StepResult};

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

/// With frames in the log, the copy is the header and exactly the frames up to
/// the end offset.
#[test]
fn copy_of_log_with_frames_has_the_written_frames() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b')")
        .unwrap();

    let copy = read_log(&conn);
    let file = std::fs::read(log_path(&db)).unwrap();
    let end = copy.end_offset as usize;
    assert!(end > LOG_HDR_SIZE);
    assert_eq!(end, file.len());
    assert_eq!(copy.header.unwrap().as_slice(), &file[..LOG_HDR_SIZE]);
    assert!(copy.header_in_file);
    assert_eq!(copy.frames, &file[LOG_HDR_SIZE..end]);
}

/// Recovery ends the log at the last valid frame and does not truncate the
/// file. The copy must stop at the end offset, not at the end of the file.
#[test]
fn copy_stops_at_the_end_offset_when_the_file_has_a_torn_tail() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    {
        let conn = db.connect();
        conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
            .unwrap();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
    }
    db.close();
    let file_before = std::fs::read(log_path(&db)).unwrap();
    std::fs::OpenOptions::new()
        .append(true)
        .open(log_path(&db))
        .unwrap()
        .write_all(&[0xAB; 100])
        .unwrap();
    db.restart();

    let conn = db.connect();
    let copy = read_log(&conn);
    let file_len = std::fs::metadata(log_path(&db)).unwrap().len();
    assert_eq!(copy.end_offset as usize, file_before.len());
    assert!(
        copy.end_offset < file_len,
        "the file must have bytes after the end offset"
    );
    assert_eq!(copy.frames, &file_before[LOG_HDR_SIZE..]);
}

/// A TRUNCATE checkpoint empties the file and keeps the header with its new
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

/// A crash can tear the first frame after the header. Recovery then sets the
/// end offset to the header size. The copy has the header and no frames.
#[test]
fn copy_of_header_with_torn_first_frame_has_no_frames() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    db.close();
    let header = std::fs::read(log_path(&db)).unwrap();
    assert_eq!(header.len(), LOG_HDR_SIZE);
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
        Some(&header[..])
    );
    assert!(copy.header_in_file);
    assert!(copy.frames.is_empty());
    assert_eq!(copy.end_offset, LOG_HDR_SIZE as u64);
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

/// A storage that does not forward `logical_log_header_and_end` gets the
/// default of the trait. The copy returns its error, not wrong data, and
/// releases the checkpoint lock, so a blocking checkpoint still runs.
#[test]
fn copy_fails_for_a_storage_without_the_method() {
    use turso_core::io::FileSyncType;
    use turso_core::mvcc::database::{LogRecord, RowID, RowVersion};
    use turso_core::mvcc::persistent_storage::logical_log::{LogHeader, OnSerializationComplete};
    use turso_core::mvcc::persistent_storage::{
        DurableStorage, LogicalLogTruncateOutcome, Storage,
    };
    use turso_core::storage::sqlite3_ondisk::DatabaseHeader;
    use turso_core::{Completion, File, Result};

    /// Forwards every method of the trait that has no default.
    #[derive(Debug)]
    struct StorageWithoutCopy(Arc<dyn DurableStorage>);

    impl DurableStorage for StorageWithoutCopy {
        fn serialize_row_version(
            &self,
            log_record: &mut LogRecord,
            row_id: &RowID,
            row_version: &RowVersion,
            portable_extension: Option<&[u8]>,
        ) -> Result<()> {
            self.0
                .serialize_row_version(log_record, row_id, row_version, portable_extension)
        }
        fn serialize_database_header(
            &self,
            log_record: &mut LogRecord,
            header: &DatabaseHeader,
        ) -> Result<()> {
            self.0.serialize_database_header(log_record, header)
        }
        fn log_tx(
            &self,
            m: LogRecord,
            c: OnSerializationComplete<'_>,
        ) -> Result<(Completion, u64)> {
            self.0.log_tx(m, c)
        }
        fn upgrade_header_for_log_tx(&self, m: &LogRecord) -> Result<Option<Completion>> {
            self.0.upgrade_header_for_log_tx(m)
        }
        fn sync(&self, t: FileSyncType) -> Result<Completion> {
            self.0.sync(t)
        }
        fn update_header(&self) -> Result<Completion> {
            self.0.update_header()
        }
        fn truncate(&self, ts: u64) -> Result<(Completion, LogicalLogTruncateOutcome)> {
            self.0.truncate(ts)
        }
        fn finish_truncate(&self) {
            self.0.finish_truncate()
        }
        fn reset_to_fresh_header(&self) -> Result<Completion> {
            self.0.reset_to_fresh_header()
        }
        fn get_logical_log_file(&self) -> Arc<dyn File> {
            self.0.get_logical_log_file()
        }
        fn logical_log_offset(&self) -> u64 {
            self.0.logical_log_offset()
        }
        fn should_checkpoint(&self) -> bool {
            self.0.should_checkpoint()
        }
        fn set_checkpoint_threshold(&self, t: i64) {
            self.0.set_checkpoint_threshold(t)
        }
        fn checkpoint_threshold(&self) -> i64 {
            self.0.checkpoint_threshold()
        }
        fn advance_logical_log_offset_after_success(&self, b: u64) -> Result<()> {
            self.0.advance_logical_log_offset_after_success(b)
        }
        fn discard_pending_log_write(&self) -> Result<()> {
            self.0.discard_pending_log_write()
        }
        fn restore_logical_log_state_after_recovery(&self, o: u64, c: u32) {
            self.0.restore_logical_log_state_after_recovery(o, c)
        }
        fn set_header(&self, h: LogHeader) {
            self.0.set_header(h)
        }
    }

    let temp_dir = tempfile::TempDir::new().unwrap();
    let path = temp_dir.path().join("test.db");
    let conn = open_mvcc_db_with_storage(&path, |log_file, io| {
        Arc::new(StorageWithoutCopy(Arc::new(Storage::new(
            log_file, io, None,
        ))))
    });
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'a')").unwrap();

    assert!(matches!(
        conn.read_mvcc_logical_log(),
        Err(LimboError::InternalError(message))
            if message.contains("does not support copying the logical log")
    ));
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert_eq!(
        std::fs::metadata(path.with_extension("db-log"))
            .unwrap()
            .len(),
        0,
        "the checkpoint must run, so the copy released the lock"
    );
}

/// A read can return fewer bytes than asked without an error. The copy must
/// read again until it has all frames up to the end offset.
#[test]
fn copy_reads_again_after_a_short_read() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use turso_core::io::{Buffer, FileSyncType};
    use turso_core::mvcc::persistent_storage::Storage;
    use turso_core::{Completion, File, Result};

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
    let conn = open_mvcc_db_with_storage(&path, {
        let short = short.clone();
        move |inner, io| {
            let file = Arc::new(ShortReadFile { inner, short });
            Arc::new(Storage::new(file, io, None))
        }
    });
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

/// Creates an MVCC database at `path`, then opens it again with the durable
/// storage that `make_storage` builds from the log file.
fn open_mvcc_db_with_storage(
    path: &std::path::Path,
    make_storage: impl FnOnce(
        Arc<dyn turso_core::File>,
        Arc<dyn turso_core::IO>,
    ) -> Arc<dyn turso_core::mvcc::persistent_storage::DurableStorage>,
) -> Arc<Connection> {
    use turso_core::io::PlatformIO;
    use turso_core::{
        ConnectOpts, Database, DatabaseOpts, OpenFlags, OpenOptions, SessionRole, IO,
    };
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
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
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
    let db = Database::open(
        io,
        path_str,
        OpenOptions::new(Arc::new(SqliteDialect)).durable_storage(storage),
    )
    .unwrap();
    db.connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap()
}

fn log_path(db: &MvccTestDbNoConn) -> PathBuf {
    PathBuf::from(db.path()).with_extension("db-log")
}

fn read_log(conn: &Arc<Connection>) -> LogicalLogCopy {
    conn.read_mvcc_logical_log()
        .unwrap()
        .expect("an MVCC database has a logical log")
}
