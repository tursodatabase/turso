use crate::common::ExecRows;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use turso_core::io::{File, FileId, FileSyncType};
use turso_core::mvcc::replication::{MvccLogCursor, MvccLogRead};
use turso_core::{
    Buffer, Clock, Completion, CompletionError, ConnectOpts, Connection, Database, DatabaseOpts,
    MemoryIO, OpenFlags, OpenOptions, Result, SessionRole, StepResult, SyncMode, IO,
};
use turso_sqlite::SqliteDialect;

#[test]
fn mvcc_replication_waits_for_a_successful_full_sync() {
    let path = "mvcc-replication-group-sync.db";
    let (db, writer, io, cursor) = replication_fixture(path);
    let reader = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    writer.execute("INSERT INTO t VALUES (1)").unwrap();
    let (confirmed_end, confirmed_bytes) = exported(&reader, &cursor);
    assert!(!confirmed_bytes.is_empty());
    let log = io
        .inner
        .open_file(&format!("{path}-log"), OpenFlags::default(), false)
        .unwrap();
    let assert_confirmed_prefix = || {
        let syncs = io.syncs.load(Ordering::Acquire);
        let (end, bytes) = exported(&reader, &cursor);
        assert_eq!(end, confirmed_end);
        assert_eq!(bytes, confirmed_bytes);
        match reader
            .read_mvcc_replication_log(&confirmed_end, 4096)
            .unwrap()
        {
            MvccLogRead::Batch { end, bytes } => {
                assert_eq!(end, confirmed_end);
                assert!(bytes.is_empty());
            }
            MvccLogRead::Unsynced { tail_bytes } => assert!(tail_bytes > 0),
            other => panic!("unexpected result: {other:?}"),
        }
        assert_eq!(io.syncs.load(Ordering::Acquire), syncs);
    };
    writer.execute("BEGIN CONCURRENT").unwrap();
    writer.execute("INSERT INTO t VALUES (2)").unwrap();
    let mut commit = writer.prepare("COMMIT").unwrap();
    let (hold, held) = mpsc::channel();
    *io.next_log_sync.lock().unwrap() = Some(LogSync::Hold(hold));
    let (completion, sync_type) = (0..1000)
        .find_map(|_| {
            assert!(matches!(
                commit.step().unwrap(),
                StepResult::IO | StepResult::Yield
            ));
            held.try_recv().ok()
        })
        .expect("writer never submitted its log sync");
    assert_eq!(sync_type, writer.get_pager().get_sync_type());
    let pending_offset = log.size().unwrap();
    assert!(pending_offset > confirmed_end.offset);
    assert_confirmed_prefix();
    completion.error(failed_log_sync());
    assert!(commit.step().is_err());
    drop(commit);
    assert_confirmed_prefix();

    *io.next_log_sync.lock().unwrap() = Some(LogSync::Fail);
    assert!(writer.execute("INSERT INTO t VALUES (3)").is_err());
    assert!(io.next_log_sync.lock().unwrap().is_none());
    let failed_offset = log.size().unwrap();
    assert!(failed_offset > pending_offset);
    assert_confirmed_prefix();

    writer.execute("INSERT INTO t VALUES (4)").unwrap();
    let (end, suffix) = exported(&reader, &confirmed_end);
    assert!(end.offset > failed_offset);
    assert_eq!(suffix.len() as u64, end.offset - confirmed_end.offset);
    let (whole_end, whole) = exported(&reader, &cursor);
    assert_eq!(whole_end, end);
    assert_eq!([confirmed_bytes, suffix].concat(), whole);
}

#[test]
#[cfg(target_vendor = "apple")]
fn mvcc_replication_requires_device_flush_for_new_apple_log_frames() {
    let (db, writer, io, start) = replication_fixture("mvcc-replication-ordinary-fsync.db");
    let reader = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    writer.execute("INSERT INTO t VALUES (1)").unwrap();
    let (first, bytes) = exported(&reader, &start);
    assert!(!bytes.is_empty());
    writer.execute("PRAGMA fullfsync=0").unwrap();
    writer.execute("INSERT INTO t VALUES (2)").unwrap();
    let syncs = io.syncs.load(Ordering::Acquire);
    assert!(
        matches!(reader.read_mvcc_replication_log(&first, 4096).unwrap(),
        MvccLogRead::Unsynced { tail_bytes } if tail_bytes > 0)
    );
    assert_eq!(io.syncs.load(Ordering::Acquire), syncs);
    reader.sync_mvcc_commit_log().unwrap();
    let (end, suffix) = exported(&reader, &first);
    assert!(end.offset > first.offset);
    assert_eq!(suffix.len() as u64, end.offset - first.offset);
}

#[test]
fn mvcc_replication_snapshot_requires_successful_log_sync() {
    let (_db, reader, io, cursor) = replication_fixture("mvcc-replication-snapshot-sync.db");
    *io.next_log_sync.lock().unwrap() = Some(LogSync::Fail);
    assert!(reader
        .with_mvcc_replication_snapshot(|_| -> Result<()> { panic!("published after failure") })
        .is_err());
    assert!(io.next_log_sync.lock().unwrap().is_none());
    let (hold, held) = mpsc::channel();
    *io.next_log_sync.lock().unwrap() = Some(LogSync::Hold(hold));
    std::thread::scope(|scope| {
        let export = scope.spawn(|| {
            reader.with_mvcc_replication_snapshot(|_| -> Result<()> {
                panic!("published before successful sync")
            })
        });
        let (completion, sync_type) = held
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        let replied_early = export.is_finished();
        completion.error(failed_log_sync());
        #[cfg(target_vendor = "apple")]
        assert_eq!(sync_type, FileSyncType::FullFsync);
        #[cfg(not(target_vendor = "apple"))]
        let _ = sync_type;
        assert!(!replied_early);
        assert!(export.join().unwrap().is_err());
    });

    let recaptured = reader
        .with_mvcc_replication_snapshot(|cursor| Ok(cursor.clone()))
        .unwrap();
    assert_eq!(recaptured, cursor);
}

#[test]
fn mvcc_replication_snapshot_initializes_an_empty_log_with_one_write() {
    let path = "mvcc-replication-empty-log.db";
    let (db, writer, io, _) = replication_fixture(path);
    writer.execute("INSERT INTO t VALUES (1)").unwrap();
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    drop((writer, db));

    let db = Database::open(
        io.clone(),
        path,
        OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(DatabaseOpts::new().with_mvcc_replication(true)),
    )
    .unwrap();
    let writer = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    writer.execute("PRAGMA fullfsync=1").unwrap();
    let file = writer.mv_store().as_ref().unwrap().get_logical_log_file();
    assert_eq!(file.size().unwrap(), 0);
    io.fail_log_truncate.store(true, Ordering::Release);
    let cursor = writer
        .with_mvcc_replication_snapshot(|cursor| Ok(cursor.clone()))
        .unwrap();
    assert_eq!(file.size().unwrap(), cursor.offset);
    writer.execute("INSERT INTO t VALUES (2)").unwrap();
    assert!(!exported(&writer, &cursor).1.is_empty());
}

#[test]
fn mvcc_replication_ignores_unowned_tail_and_rejects_a_torn_owned_frame() {
    let path = "mvcc-replication-torn-log.db";
    let (_db, conn, io, cursor) = replication_fixture(path);
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    let (end, expected) = exported(&conn, &cursor);
    assert!(!expected.is_empty());
    let file = io
        .inner
        .open_file(&format!("{path}-log"), OpenFlags::default(), false)
        .unwrap();
    let owned = file.size().unwrap();
    assert_eq!(end.offset, owned);
    io.inner
        .wait_for_completion(
            file.pwrite(
                owned,
                Arc::new(Buffer::new(vec![0xa5; 9])),
                Completion::new_write(|_| {}),
            )
            .unwrap(),
        )
        .unwrap();
    let (observed_end, observed) = exported(&conn, &cursor);
    assert_eq!(observed_end, end);
    assert_eq!(observed, expected);
    let (same, remaining) = exported(&conn, &end);
    assert_eq!(same, end);
    assert!(remaining.is_empty());

    io.inner
        .wait_for_completion(
            file.truncate(owned - 1, Completion::new_trunc(|_| {}))
                .unwrap(),
        )
        .unwrap();
    match conn.read_mvcc_replication_log(&cursor, 4096) {
        Err(_) | Ok(MvccLogRead::SnapshotRequired) => {}
        Ok(_) => panic!("torn owned frame accepted without requiring recovery"),
    }
}

#[test]
fn mvcc_replication_reads_short_positive_preads_to_completion() {
    let (_db, conn, io, start) = replication_fixture("mvcc-replication-short-pread.db");
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    let expected = exported(&conn, &start);
    io.max_log_read.store(3, Ordering::Release);
    assert_eq!(exported(&conn, &start), expected);
}

#[test]
fn mvcc_replication_persisted_cursor_roundtrip_rejects_invalid_boundaries() {
    let (_db, conn, _, start) = replication_fixture("mvcc-replication-cursor.db");
    let bytes = start.to_bytes();
    assert_eq!(MvccLogCursor::from_bytes(&bytes).unwrap(), start);
    for n in 0..bytes.len() {
        assert!(MvccLogCursor::from_bytes(&bytes[..n]).is_err());
    }
    let mut wrong = bytes;
    wrong[3] = b'2';
    assert!(MvccLogCursor::from_bytes(&wrong).is_err());
    let mut wrong = bytes;
    wrong[12] ^= 1;
    assert!(MvccLogCursor::from_bytes(&wrong).is_err());
    let mut wrong = bytes;
    *wrong.last_mut().unwrap() ^= 1;
    assert!(MvccLogCursor::from_bytes(&wrong).is_err());
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    let (end, _) = exported(&conn, &start);
    assert_eq!(MvccLogCursor::from_bytes(&end.to_bytes()).unwrap(), end);
}

#[test]
fn mvcc_replication_resumes_unbroken_frames_under_a_byte_limit() {
    let (_db, conn, _, start) = replication_fixture("mvcc-replication-resume.db");
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    let (first_end, first_bytes) = exported(&conn, &start);
    conn.execute("INSERT INTO t VALUES (2)").unwrap();
    conn.execute("INSERT INTO t VALUES (3)").unwrap();
    let (end, whole) = exported(&conn, &start);

    match conn
        .read_mvcc_replication_log(&start, first_bytes.len() - 1)
        .unwrap()
    {
        MvccLogRead::LimitExceeded { required_bytes } => {
            assert_eq!(required_bytes, first_bytes.len() as u64)
        }
        _ => panic!("expected the size of the first complete frame"),
    }
    match conn
        .read_mvcc_replication_log(&start, first_bytes.len())
        .unwrap()
    {
        MvccLogRead::Batch { end, bytes } => {
            assert_eq!(end, first_end);
            assert_eq!(bytes, first_bytes);
        }
        _ => panic!("first frame did not fit its exact byte size"),
    }
    let (resumed_end, suffix) = exported(&conn, &first_end);
    assert_eq!(resumed_end, end);
    assert_eq!([first_bytes, suffix].concat(), whole);
}

#[test]
fn mvcc_replication_mode_applies_to_every_handle_for_the_open_database() -> Result<()> {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("source.db");
    let io = Arc::new(turso_core::io::PlatformIO::new()?);
    let open = |replication| {
        Database::open(
            io.clone(),
            path.to_str().unwrap(),
            OpenOptions::new(Arc::new(SqliteDialect)).db_opts(
                DatabaseOpts::new()
                    .with_mvcc_replication(replication)
                    .with_mvcc(false),
            ),
        )
    };
    let plain = open(false)?;
    let ordinary = plain.connect(ConnectOpts::new(SessionRole::Superuser))?;
    ordinary.execute("PRAGMA journal_mode=mvcc")?;
    assert!(matches!(
        ordinary.sync_mvcc_commit_log(),
        Err(turso_core::LimboError::InvalidArgument(_))
    ));
    assert!(
        matches!(open(true), Err(turso_core::LimboError::InvalidArgument(message)) if message.contains("already open without MVCC replication"))
    );
    let options = OpenOptions::new(Arc::new(SqliteDialect))
        .db_opts(DatabaseOpts::new().with_mvcc_replication(true))
        .storage(plain.db_file.clone());
    assert!(matches!(
        Database::open(io.clone(), path.to_str().unwrap(), options),
        Err(turso_core::LimboError::InvalidArgument(message)) if message.contains("already open without MVCC replication")
    ));
    ordinary.execute("PRAGMA journal_mode=wal")?;
    drop((ordinary, plain));

    let source = open(true)?;
    assert!(source.mvcc_enabled());
    for (flags, opts) in [
        (OpenFlags::ReadOnly, DatabaseOpts::new()),
        (OpenFlags::NoLock, DatabaseOpts::new()),
        (
            OpenFlags::default(),
            DatabaseOpts::new().with_multiprocess_wal(true),
        ),
        (
            OpenFlags::default(),
            DatabaseOpts::new().with_experimental_mvcc_passive_checkpoint(true),
        ),
    ] {
        let options = OpenOptions::new(Arc::new(SqliteDialect))
            .flags(flags)
            .db_opts(opts);
        assert!(
            matches!(Database::open(io.clone(), path.to_str().unwrap(), options), Err(turso_core::LimboError::InvalidArgument(message)) if message.contains("MVCC replication"))
        );
    }
    let reused = open(false)?;
    assert!(Arc::ptr_eq(&source, &reused));
    let conn = source.connect(ConnectOpts::new(SessionRole::Superuser))?;
    let other = reused.connect(ConnectOpts::new(SessionRole::Superuser))?;
    conn.execute("CREATE TABLE t(x)")?;
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    conn.with_mvcc_replication_snapshot(|_| {
        other.execute("PRAGMA journal_mode")?;
        other.execute("PRAGMA journal_mode=mvcc")?;
        assert!(matches!(
            other.execute("PRAGMA journal_mode=wal"),
            Err(turso_core::LimboError::InvalidArgument(_))
        ));
        Ok(())
    })?;
    assert!(other.execute("PRAGMA journal_mode=wal").is_err());
    other.execute("INSERT INTO t VALUES(1)")?;
    drop((conn, other, reused, source));
    open(false)?
        .connect(ConnectOpts::new(SessionRole::Superuser))?
        .execute("PRAGMA journal_mode=wal")?;
    Ok(())
}

#[test]
fn mvcc_replication_source_cannot_be_written_through_an_attachment() -> Result<()> {
    let temp = tempfile::tempdir().unwrap();
    let io = Arc::new(turso_core::io::PlatformIO::new()?);
    let open = |name: &str, opts| {
        Database::open(
            io.clone(),
            temp.path().join(name).to_str().unwrap(),
            OpenOptions::new(Arc::new(SqliteDialect)).db_opts(opts),
        )
    };
    let source = open("source.db", DatabaseOpts::new().with_mvcc_replication(true))?;
    let writer = source.connect(ConnectOpts::new(SessionRole::Superuser))?;
    writer.execute("CREATE TABLE t(x)")?;
    let other = open(
        "other.db",
        DatabaseOpts::new().with_mvcc(true).with_attach(true),
    )?;
    let conn = other.connect(ConnectOpts::new(SessionRole::Superuser))?;
    let attach = format!(
        "ATTACH '{}' AS aux",
        temp.path().join("source.db").display()
    );
    assert!(
        matches!(conn.execute(&attach), Err(turso_core::LimboError::InvalidArgument(message)) if message.contains("MVCC replication"))
    );
    drop((writer, source));
    conn.execute(&attach)?;
    conn.execute("INSERT INTO aux.t VALUES(1)")?;
    Ok(())
}

#[test]
fn mvcc_replication_rejects_incompatible_open_options() -> Result<()> {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("source.db");
    let path = path.to_str().unwrap();
    let io = Arc::new(turso_core::io::PlatformIO::new()?);
    let opts = DatabaseOpts::new().with_mvcc_replication(true);
    for (path, flags, opts) in [
        (":memory:", OpenFlags::default(), opts),
        (path, OpenFlags::ReadOnly, opts),
        (path, OpenFlags::NoLock, opts),
        (path, OpenFlags::default(), opts.with_multiprocess_wal(true)),
        (
            path,
            OpenFlags::default(),
            opts.with_experimental_mvcc_passive_checkpoint(true),
        ),
    ] {
        let options = OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(opts)
            .flags(flags);
        assert!(
            matches!(Database::open(io.clone(), path, options), Err(turso_core::LimboError::InvalidArgument(message)) if message.contains("MVCC replication"))
        );
    }
    assert!(!std::path::Path::new(path).exists());
    Ok(())
}

#[test]
fn mvcc_commit_receipts_follow_the_user_transaction_and_its_snapshot() {
    let path = "mvcc-receipts.db";
    let (db, first, io, start) = replication_fixture(path);
    let second = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let observer = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let old_reader = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert!(first.stage_mvcc_commit_receipt(1, [1; 16]).is_err());
    for (conn, pk) in [(&first, 10), (&second, 20)] {
        conn.set_sync_mode(SyncMode::Off);
        conn.execute("BEGIN CONCURRENT").unwrap();
        conn.execute(format!("INSERT INTO t VALUES ({pk})"))
            .unwrap();
    }
    old_reader.execute("BEGIN").unwrap();
    assert_eq!(old_reader.latest_mvcc_commit_receipt().unwrap(), None);

    first.stage_mvcc_commit_receipt(1, [1; 16]).unwrap();
    assert_eq!(first.mvcc_commit_receipt(1).unwrap(), Some([1; 16]));
    assert_eq!(observer.mvcc_commit_receipt(1).unwrap(), None);
    first.execute("COMMIT").unwrap();
    assert_eq!(second.latest_mvcc_commit_receipt().unwrap(), None);
    assert_eq!(
        observer.latest_mvcc_commit_receipt().unwrap(),
        Some((1, [1; 16]))
    );
    second.stage_mvcc_commit_receipt(2, [2; 16]).unwrap();
    second.execute("COMMIT").unwrap();
    assert_eq!(old_reader.latest_mvcc_commit_receipt().unwrap(), None);

    let syncs = io.syncs.load(Ordering::Acquire);
    let unsynced = observer.read_mvcc_replication_log(&start, 4096).unwrap();
    assert!(matches!(unsynced, MvccLogRead::Unsynced { tail_bytes } if tail_bytes > 0));
    *io.next_log_sync.lock().unwrap() = Some(LogSync::Fail);
    assert!(observer.sync_mvcc_commit_log().is_err());
    assert_eq!(
        observer.read_mvcc_replication_log(&start, 4096).unwrap(),
        unsynced
    );
    observer.sync_mvcc_commit_log().unwrap();
    assert!(exported(&observer, &start).0.offset > start.offset);
    assert_eq!(io.syncs.load(Ordering::Acquire), syncs + 2);
    old_reader.execute("COMMIT").unwrap();

    first.execute("BEGIN CONCURRENT").unwrap();
    first.execute("INSERT INTO t VALUES (30)").unwrap();
    first.stage_mvcc_commit_receipt(3, [9; 16]).unwrap();
    first.execute("ROLLBACK").unwrap();
    assert_eq!(observer.mvcc_commit_receipt(3).unwrap(), None);
    first.execute("BEGIN CONCURRENT").unwrap();
    first.execute("INSERT INTO t VALUES (31)").unwrap();
    first.stage_mvcc_commit_receipt(3, [3; 16]).unwrap();
    first.execute("COMMIT").unwrap();
    observer.sync_mvcc_commit_log().unwrap();

    for sql in [
        "DELETE FROM __turso_internal_mvcc_meta",
        "UPDATE main.__TURSO_INTERNAL_MVCC_META SET v=0",
        "INSERT INTO __turso_internal_mvcc_meta VALUES ('commit_receipt:00000000000000000000000000000000', 1)",
        "DROP TABLE __turso_internal_mvcc_meta",
        "ALTER TABLE __turso_internal_mvcc_meta RENAME TO fake",
    ] {
        assert!(observer.execute(sql).is_err(), "{sql}");
        assert!(observer.prepare_internal(sql).is_err(), "{sql}");
    }
    observer.execute("CREATE TRIGGER receipt_test AFTER INSERT ON t BEGIN DELETE FROM __turso_internal_mvcc_meta; END").unwrap();
    assert!(observer.execute("INSERT INTO t VALUES (40)").is_err());
    observer.execute("DROP TRIGGER receipt_test").unwrap();
    assert_eq!(
        observer.latest_mvcc_commit_receipt().unwrap(),
        Some((3, [3; 16]))
    );
    observer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    drop((observer, old_reader, first, second, db));

    let reopened = Database::open_file(io, path, Arc::new(SqliteDialect)).unwrap();
    let reader = reopened
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert_eq!(
        reader.latest_mvcc_commit_receipt().unwrap(),
        Some((3, [3; 16]))
    );
    assert_eq!(reader.mvcc_commit_receipt(1).unwrap(), Some([1; 16]));
    assert_eq!(reader.mvcc_commit_receipt(2).unwrap(), Some([2; 16]));
    let mut pks = Vec::new();
    reader
        .prepare("SELECT pk FROM t ORDER BY pk")
        .unwrap()
        .run_with_row_callback(|row| {
            pks.push(row.get::<i64>(0)?);
            Ok(())
        })
        .unwrap();
    assert_eq!(pks, [10, 20, 31]);
}

#[test]
fn mvcc_replication_checks_the_current_role() {
    let (_db, conn, _io, cursor) = replication_fixture("mvcc-replication-role.db");
    conn.execute("BEGIN").unwrap();
    conn.set_current_role(turso_core::security::roles::RoleId::from_stored(1));
    for result in [
        conn.with_mvcc_replication_snapshot(|_| panic!("capture ran for an unprivileged role")),
        conn.read_mvcc_replication_log(&cursor, 4096).map(|_| ()),
        conn.sync_mvcc_commit_log(),
        conn.stage_mvcc_commit_receipt(1, [1; 16]),
        conn.mvcc_commit_receipt(1).map(|_| ()),
        conn.latest_mvcc_commit_receipt().map(|_| ()),
    ] {
        assert!(matches!(
            result,
            Err(turso_core::LimboError::PermissionDenied(_))
        ));
    }
}

#[test]
fn vacuum_into_preserves_commit_receipts() -> Result<()> {
    let db = crate::common::TempDatabase::new_with_mvcc("receipts-vacuum-source.db");
    let conn = db.connect_limbo();
    for revision in [1, u64::MAX] {
        conn.execute("BEGIN")?;
        conn.stage_mvcc_commit_receipt(revision, [revision as u8; 16])?;
        conn.execute("COMMIT")?;
    }
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    let dir = tempfile::tempdir().unwrap();
    for mode in ["mvcc", "wal"] {
        conn.execute(format!("PRAGMA journal_mode={mode}"))?;
        let path = dir.path().join(format!("{mode}-backup.db"));
        conn.execute(format!("VACUUM INTO '{}'", path.display()))?;
        let open_copy = || {
            Database::open_file(
                Arc::new(turso_core::io::PlatformIO::new()?),
                path.to_str().unwrap(),
                Arc::new(SqliteDialect),
            )?
            .connect(ConnectOpts::new(SessionRole::Superuser))
        };
        if mode == "wal" {
            let copy = open_copy()?;
            let keys: Vec<(String,)> =
                copy.exec_rows("SELECT k FROM __turso_internal_mvcc_meta WHERE rowid = 1");
            assert_eq!(keys, [("persistent_tx_ts_max".into(),)]);
            copy.execute("PRAGMA journal_mode=mvcc")?;
            copy.close()?;
        }
        let copy = open_copy()?;
        assert_eq!(copy.mvcc_commit_receipt(1)?, Some([1; 16]));
        assert_eq!(
            copy.latest_mvcc_commit_receipt()?,
            Some((u64::MAX, [255; 16]))
        );
        copy.execute("BEGIN")?;
        copy.stage_mvcc_commit_receipt(2, [2; 16])?;
        copy.execute("COMMIT")?;
        assert_eq!(conn.mvcc_commit_receipt(2)?, None);
    }
    Ok(())
}

#[test]
fn receipt_waits_for_a_pending_write_statement() {
    let (_db, conn, _io, _) = replication_fixture("mvcc-receipt-active-statement.db");
    conn.execute("BEGIN").unwrap();
    let mut insert = conn
        .prepare("INSERT INTO t VALUES (1), (2) RETURNING pk")
        .unwrap();
    assert!(matches!(insert.step().unwrap(), StepResult::Row));
    assert!(matches!(
        conn.stage_mvcc_commit_receipt(1, [5; 16]),
        Err(turso_core::LimboError::StatementsInProgress(_))
    ));
    insert.run_ignore_rows().unwrap();
    assert_eq!(conn.mvcc_commit_receipt(1).unwrap(), None);
    conn.stage_mvcc_commit_receipt(1, [5; 16]).unwrap();
    conn.execute("COMMIT").unwrap();
}

#[test]
fn duplicate_receipts_leave_application_changes_and_cdc_untouched() -> Result<()> {
    let (_db, conn, _, _) = replication_fixture("mvcc-duplicate-receipts.db");
    conn.execute("PRAGMA capture_data_changes_conn('full')")?;
    conn.execute("BEGIN")?;
    conn.execute("INSERT INTO t VALUES(41), (42)")?;
    let changes = (
        conn.last_insert_rowid(),
        conn.changes(),
        conn.total_changes(),
    );
    let cdc_count = || -> Vec<(i64,)> { conn.exec_rows("SELECT count(*) FROM turso_cdc") };
    let before = cdc_count();
    conn.stage_mvcc_commit_receipt(7, [7; 16])?;
    assert!(matches!(
        conn.stage_mvcc_commit_receipt(7, [8; 16]),
        Err(turso_core::LimboError::InvalidArgument(_))
    ));
    assert_eq!(
        (
            conn.last_insert_rowid(),
            conn.changes(),
            conn.total_changes()
        ),
        changes
    );
    assert_eq!(cdc_count(), before);
    conn.execute("COMMIT")?;
    assert_eq!(conn.mvcc_commit_receipt(7)?, Some([7; 16]));

    conn.execute("BEGIN")?;
    assert!(conn.stage_mvcc_commit_receipt(7, [9; 16]).is_err());
    conn.execute("ROLLBACK")?;
    Ok(())
}

#[test]
fn mvcc_commit_receipt_for_a_conflicting_writer_leaves_no_gap() {
    let (db, first, _, _) = replication_fixture("mvcc-receipt-conflict.db");
    let second = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    for conn in [&first, &second] {
        conn.execute("BEGIN CONCURRENT").unwrap();
        conn.execute("INSERT INTO t VALUES (1)").unwrap();
    }
    first.stage_mvcc_commit_receipt(1, [1; 16]).unwrap();
    first.execute("COMMIT").unwrap();
    second.stage_mvcc_commit_receipt(2, [9; 16]).unwrap();
    assert!(matches!(
        second.execute("COMMIT"),
        Err(turso_core::LimboError::WriteWriteConflict)
    ));
    assert_eq!(first.mvcc_commit_receipt(2).unwrap(), None);
    first.execute("BEGIN CONCURRENT").unwrap();
    first.execute("INSERT INTO t VALUES (2)").unwrap();
    first.stage_mvcc_commit_receipt(2, [2; 16]).unwrap();
    first.execute("COMMIT").unwrap();
    assert_eq!(
        first.latest_mvcc_commit_receipt().unwrap(),
        Some((2, [2; 16]))
    );
}

#[test]
fn two_mvcc_writers_cannot_commit_the_same_receipt_revision() -> Result<()> {
    let (db, first, _, _) = replication_fixture("mvcc-same-revision.db");
    let second = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    first.execute("BEGIN CONCURRENT")?;
    second.execute("BEGIN CONCURRENT")?;
    assert_eq!(second.mvcc_commit_receipt(1)?, None);
    first.stage_mvcc_commit_receipt(1, [1; 16])?;
    first.execute("COMMIT")?;
    assert_eq!(second.mvcc_commit_receipt(1)?, None);
    let result = second
        .stage_mvcc_commit_receipt(1, [2; 16])
        .and_then(|()| second.execute("COMMIT"));
    assert!(matches!(
        result,
        Err(turso_core::LimboError::WriteWriteConflict)
    ));
    assert_eq!(first.mvcc_commit_receipt(1)?, Some([1; 16]));
    Ok(())
}

#[test]
fn mvcc_commit_receipt_upgrades_deferred_transactions_and_obeys_savepoints() {
    let (db, writer, _, _) = replication_fixture("mvcc-receipt-deferred.db");
    let reader = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    writer.execute("PRAGMA foreign_keys=ON").unwrap();
    writer.execute("BEGIN").unwrap();
    writer
        .execute("SELECT rootpage FROM main.sqlite_schema LIMIT 1")
        .unwrap();
    writer.execute("CREATE TABLE child(id INTEGER PRIMARY KEY, parent_id REFERENCES t(pk) DEFERRABLE INITIALLY DEFERRED)").unwrap();
    writer.execute("SAVEPOINT receipt").unwrap();
    writer.stage_mvcc_commit_receipt(1, [1; 16]).unwrap();
    writer.execute("COMMIT").unwrap();
    assert_eq!(reader.mvcc_commit_receipt(1).unwrap(), Some([1; 16]));

    writer.execute("BEGIN").unwrap();
    writer
        .execute("SELECT rootpage FROM main.sqlite_schema LIMIT 1")
        .unwrap();
    writer.execute("INSERT INTO child VALUES(17, 9)").unwrap();
    writer.execute("SAVEPOINT receipt").unwrap();
    let counters = (
        writer.last_insert_rowid(),
        writer.changes(),
        writer.total_changes(),
    );
    writer.stage_mvcc_commit_receipt(2, [8; 16]).unwrap();
    assert_eq!(
        counters,
        (
            writer.last_insert_rowid(),
            writer.changes(),
            writer.total_changes()
        )
    );
    assert!(writer.execute("COMMIT").is_err());
    assert!(!writer.get_auto_commit());
    writer.execute("ROLLBACK TO receipt").unwrap();
    writer.execute("RELEASE receipt").unwrap();
    assert_eq!(writer.mvcc_commit_receipt(2).unwrap(), None);
    writer.execute("INSERT INTO t VALUES (9)").unwrap();
    writer.stage_mvcc_commit_receipt(2, [2; 16]).unwrap();
    writer.execute("COMMIT").unwrap();
    assert_eq!(reader.mvcc_commit_receipt(2).unwrap(), Some([2; 16]));

    for revision in 3..=4 {
        writer.execute("BEGIN").unwrap();
        if revision == 3 {
            writer
                .execute("SELECT rootpage FROM main.sqlite_schema LIMIT 1")
                .unwrap();
        }
        let counters = (
            writer.last_insert_rowid(),
            writer.changes(),
            writer.total_changes(),
        );
        writer.stage_mvcc_commit_receipt(revision, [3; 16]).unwrap();
        assert_eq!(
            counters,
            (
                writer.last_insert_rowid(),
                writer.changes(),
                writer.total_changes()
            )
        );
        writer.execute("COMMIT").unwrap();
        assert_eq!(reader.mvcc_commit_receipt(revision).unwrap(), Some([3; 16]));
    }
}

#[test]
fn mvcc_replication_requires_a_new_snapshot_after_vacuum_and_reopen() {
    let opts = DatabaseOpts::new().with_mvcc_replication(true);
    let db = crate::common::TempDatabase::builder()
        .with_db_name("mvcc-replication-vacuum.db")
        .with_opts(opts)
        .build();
    let writer = db.connect_limbo();
    writer
        .execute("CREATE TABLE t(pk INTEGER PRIMARY KEY)")
        .unwrap();
    writer.execute("BEGIN").unwrap();
    writer.stage_mvcc_commit_receipt(1, [19; 16]).unwrap();
    writer.execute("COMMIT").unwrap();
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let before = writer
        .with_mvcc_replication_snapshot(|c| Ok(c.clone()))
        .unwrap();
    writer.execute("VACUUM").unwrap();
    let path = db.path.clone();
    drop((writer, db));

    let db = crate::common::TempDatabase::new_with_existent_with_opts(&path, opts);
    let writer = db.connect_limbo();
    assert_eq!(writer.mvcc_commit_receipt(1).unwrap(), Some([19; 16]));
    writer.execute("PRAGMA fullfsync=1").unwrap();
    let after = writer
        .with_mvcc_replication_snapshot(|cursor| Ok(cursor.clone()))
        .unwrap();
    writer.execute("INSERT INTO t VALUES (1)").unwrap();
    assert_eq!(
        writer.read_mvcc_replication_log(&before, 4096).unwrap(),
        MvccLogRead::SnapshotRequired
    );
    assert!(!exported(&writer, &after).1.is_empty());
}

fn replication_fixture(
    path: &str,
) -> (
    Arc<Database>,
    Arc<Connection>,
    Arc<SyncCountingIo>,
    MvccLogCursor,
) {
    let io = Arc::new(SyncCountingIo::default());
    let db = Database::open(
        io.clone(),
        path,
        OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(DatabaseOpts::new().with_mvcc_replication(true)),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.set_sync_mode(SyncMode::Full);
    conn.execute("PRAGMA fullfsync=1").unwrap();
    conn.execute("PRAGMA mvcc_checkpoint_threshold=-1").unwrap();
    conn.execute("CREATE TABLE t(pk INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let cursor = conn
        .with_mvcc_replication_snapshot(|cursor| Ok(cursor.clone()))
        .unwrap();
    (db, conn, io, cursor)
}

fn exported(conn: &Connection, after: &MvccLogCursor) -> (MvccLogCursor, Vec<u8>) {
    match conn.read_mvcc_replication_log(after, 4096).unwrap() {
        MvccLogRead::Batch { end, bytes } => (end, bytes),
        MvccLogRead::SnapshotRequired => panic!("unexpected log generation change"),
        MvccLogRead::Unsynced { tail_bytes } => {
            panic!("{tail_bytes} bytes still need a device flush")
        }
        MvccLogRead::LimitExceeded { required_bytes } => {
            panic!("unexpected frame size {required_bytes}")
        }
        other => panic!("unexpected log read: {other:?}"),
    }
}

#[derive(Default)]
pub(super) struct SyncCountingIo {
    inner: MemoryIO,
    max_log_read: Arc<AtomicUsize>,
    fail_log_truncate: Arc<std::sync::atomic::AtomicBool>,
    pub(super) syncs: Arc<AtomicUsize>,
    next_log_sync: Arc<Mutex<Option<LogSync>>>,
}

#[turso_macros::delegate(to = self.inner)]
impl Clock for SyncCountingIo {}

impl IO for SyncCountingIo {
    fn open_file(&self, path: &str, flags: OpenFlags, direct: bool) -> Result<Arc<dyn File>> {
        Ok(Arc::new(SyncCountingFile {
            inner: self.inner.open_file(path, flags, direct)?,
            max_log_read: path.ends_with("-log").then(|| self.max_log_read.clone()),
            fail_log_truncate: path
                .ends_with("-log")
                .then(|| self.fail_log_truncate.clone()),
            syncs: self.syncs.clone(),
            next_log_sync: path.ends_with("-log").then(|| self.next_log_sync.clone()),
        }))
    }
    fn remove_file(&self, path: &str) -> Result<()> {
        self.inner.remove_file(path)
    }
    fn file_id(&self, path: &str) -> Result<FileId> {
        self.inner.file_id(path)
    }
}

enum LogSync {
    Fail,
    Hold(mpsc::Sender<(Completion, FileSyncType)>),
}

struct SyncCountingFile {
    max_log_read: Option<Arc<AtomicUsize>>,
    fail_log_truncate: Option<Arc<std::sync::atomic::AtomicBool>>,
    inner: Arc<dyn File>,
    syncs: Arc<AtomicUsize>,
    next_log_sync: Option<Arc<Mutex<Option<LogSync>>>>,
}

impl File for SyncCountingFile {
    fn lock_file(&self, exclusive: bool) -> Result<()> {
        self.inner.lock_file(exclusive)
    }
    fn unlock_file(&self) -> Result<()> {
        self.inner.unlock_file()
    }
    fn pread(&self, pos: u64, c: Completion) -> Result<Completion> {
        if let Some(limit) = self
            .max_log_read
            .as_ref()
            .map(|n| n.load(Ordering::Acquire))
            .filter(|n| *n > 0)
        {
            let original = c.clone();
            let short = Completion::new_read(c.as_read().buf_arc(), move |result| {
                match result {
                    Ok((_, n)) => original.complete(n.min(limit as i32)),
                    Err(e) => original.error(e),
                }
                None
            });
            let _submitted = self.inner.pread(pos, short)?;
            return Ok(c);
        }
        self.inner.pread(pos, c)
    }
    fn pwrite(&self, pos: u64, buffer: Arc<Buffer>, c: Completion) -> Result<Completion> {
        self.inner.pwrite(pos, buffer, c)
    }
    fn sync(&self, c: Completion, sync_type: FileSyncType) -> Result<Completion> {
        self.syncs.fetch_add(1, Ordering::AcqRel);
        if let Some(action) = self
            .next_log_sync
            .as_ref()
            .and_then(|s| s.lock().unwrap().take())
        {
            match action {
                LogSync::Fail => return Err(failed_log_sync().into()),
                LogSync::Hold(sender) => {
                    sender.send((c.clone(), sync_type)).unwrap();
                    return Ok(c);
                }
            }
        }
        self.inner.sync(c, sync_type)
    }
    fn size(&self) -> Result<u64> {
        self.inner.size()
    }
    fn truncate(&self, len: u64, c: Completion) -> Result<Completion> {
        if self
            .fail_log_truncate
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
        {
            return Err(CompletionError::IOError(
                std::io::ErrorKind::Other,
                "test logical log truncate failure",
            )
            .into());
        }
        self.inner.truncate(len, c)
    }
}

fn failed_log_sync() -> CompletionError {
    CompletionError::IOError(std::io::ErrorKind::Other, "test logical log sync failure")
}
