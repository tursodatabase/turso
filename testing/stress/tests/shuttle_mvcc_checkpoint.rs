#![cfg(shuttle)]

use shuttle::scheduler::PctScheduler;
use shuttle::sync::Barrier;
use turso::Builder;
use turso_stress::sync::Arc;

fn shuttle_config() -> shuttle::Config {
    turso_stress::shuttle_config()
}

async fn query_i64s(conn: &turso::Connection, sql: &str) -> Vec<i64> {
    let mut rows = conn.query(sql, ()).await.unwrap();
    let mut values = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        values.push(row.get::<i64>(0).unwrap());
    }
    values
}

async fn truncate_checkpoint(conn: &turso::Connection) -> turso::Result<bool> {
    let mut rows = conn.query("PRAGMA wal_checkpoint(TRUNCATE)", ()).await?;
    let row = rows
        .next()
        .await?
        .expect("wal_checkpoint must return its status row");
    let succeeded = row.get::<i64>(0)? == 0;
    assert!(
        rows.next().await?.is_none(),
        "wal_checkpoint must return exactly one status row"
    );
    Ok(succeeded)
}

async fn passive_truncate_late_commit_scenario() -> bool {
    const CHECKPOINT_ROWS: i64 = 256;
    const LATE_WRITES: i64 = 128;

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("test.db");
    let path = db_path.to_str().unwrap();
    let db = Builder::new_local(path)
        .experimental_mvcc_passive_checkpoint(true)
        .build()
        .await
        .unwrap();
    let setup = db.connect().unwrap();
    let mut rows = setup
        .query("PRAGMA journal_mode = 'experimental_mvcc'", ())
        .await
        .unwrap();
    while rows.next().await.unwrap().is_some() {}
    drop(rows);

    setup
        .execute("PRAGMA mvcc_checkpoint_threshold = -1", ())
        .await
        .unwrap();
    setup
        .execute_batch(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, value TEXT);
             INSERT INTO t VALUES(1, 'baseline');",
        )
        .await
        .unwrap();
    assert!(
        truncate_checkpoint(&setup).await.unwrap(),
        "baseline TRUNCATE must succeed"
    );

    use std::fmt::Write as _;
    let mut checkpoint_work = String::from("BEGIN CONCURRENT;");
    for id in 2..=CHECKPOINT_ROWS + 1 {
        write!(
            checkpoint_work,
            "INSERT INTO t VALUES({id}, 'checkpoint-target-{id}');"
        )
        .unwrap();
    }
    checkpoint_work.push_str("COMMIT;");
    setup.execute_batch(&checkpoint_work).await.unwrap();

    let start = Arc::new(Barrier::new(2));
    let checkpoint_conn = db.connect().unwrap();
    let checkpoint_start = start.clone();
    let checkpoint = turso_stress::future::spawn(async move {
        checkpoint_start.wait();
        truncate_checkpoint(&checkpoint_conn).await
    });

    let writer_conn = db.connect().unwrap();
    let writer = turso_stress::future::spawn(async move {
        start.wait();
        let mut acknowledged = Vec::new();
        for id in CHECKPOINT_ROWS + 2..CHECKPOINT_ROWS + 2 + LATE_WRITES {
            match writer_conn
                .execute(
                    &format!("INSERT INTO t VALUES({id}, 'after-snapshot-{id}')"),
                    (),
                )
                .await
            {
                Ok(_) => acknowledged.push(id),
                Err(turso::Error::Busy(_) | turso::Error::BusySnapshot(_)) => {}
                Err(err) => panic!("late writer failed unexpectedly: {err:?}"),
            }
        }
        acknowledged
    });

    let checkpoint_succeeded = match checkpoint.await.unwrap() {
        Ok(succeeded) => succeeded,
        Err(turso::Error::Busy(_) | turso::Error::BusySnapshot(_)) => false,
        Err(err) => panic!("checkpoint failed unexpectedly: {err:?}"),
    };
    let acknowledged = writer.await.unwrap();
    assert!(
        !acknowledged.is_empty(),
        "writer must commit at least one row"
    );

    let mut expected_ids = (1..=CHECKPOINT_ROWS + 1).collect::<Vec<_>>();
    expected_ids.extend(acknowledged);
    assert_eq!(
        query_i64s(&setup, "SELECT id FROM t ORDER BY id").await,
        expected_ids,
        "every acknowledged row must be visible before restart"
    );

    drop(setup);
    drop(db);

    let reopened = Builder::new_local(path)
        .experimental_mvcc_passive_checkpoint(true)
        .build()
        .await
        .unwrap();
    let reopened_conn = reopened.connect().unwrap();
    assert_eq!(
        query_i64s(&reopened_conn, "SELECT id FROM t ORDER BY id").await,
        expected_ids,
        "TRUNCATE discarded an acknowledged concurrent commit \
         (checkpoint succeeded: {checkpoint_succeeded})"
    );

    checkpoint_succeeded
}

#[test]
fn shuttle_test_passive_truncate_preserves_late_commit() {
    let scheduler = PctScheduler::new(3, 100);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    let executions = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    runner.run(move || {
        let first = executions.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0;
        let completed = shuttle::future::block_on(passive_truncate_late_commit_scenario());
        // The first PCT schedule makes no random priority changes, so in it the
        // checkpoint task has a higher priority than the writer task, which was
        // spawned later. TRUNCATE completes in this schedule. The random schedules
        // complete it less often, so a check on them fails only on some runs when a
        // change makes TRUNCATE rare. This check fails on every run of such a change.
        assert!(
            !first || completed,
            "the first explored schedule must complete TRUNCATE"
        );
    });
}

/// Counts the copies with frames over all schedules. It is a std atomic, not a
/// shuttle atomic, because the test reads it after the schedules ran.
static COPIES_WITH_FRAMES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Writes rows, runs TRUNCATE checkpoints and copies the logical log on three
/// threads. Checks that each read returns a copy or `Busy`, that the end
/// offset of a copy agrees with its frames, and that a copy with the same salt
/// as the copy before it extends that copy. It does not check that the copy
/// holds the checkpoint lock: without the lock the read returns `Busy` after a
/// checkpoint. `copy_blocks_a_checkpoint_during_the_read` in
/// `tests/integration/mvcc/logical_log_copy.rs` checks the lock.
fn logical_log_copy_scenario() {
    const WRITES: usize = 200;
    const CHECKPOINTS: usize = 6;
    const CHECKPOINT_ATTEMPTS: usize = 200;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db");
    let io: std::sync::Arc<dyn turso_core::IO> =
        std::sync::Arc::new(turso_core::PlatformIO::new().unwrap());
    let db = turso_core::Database::open_file(
        io,
        path.to_str().unwrap(),
        std::sync::Arc::new(turso_sqlite::SqliteDialect),
    )
    .unwrap();
    let connect = || {
        db.connect(turso_core::ConnectOpts::new(
            turso_core::SessionRole::Superuser,
        ))
        .unwrap()
    };
    let setup = connect();
    setup.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
    setup
        .execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    setup
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, value TEXT)")
        .unwrap();

    let checkpoints_done = std::sync::Arc::new(shuttle::sync::atomic::AtomicBool::new(false));
    let writer_conn = connect();
    let writer_done = checkpoints_done.clone();
    let writer = shuttle::thread::spawn(move || {
        for id in 0..WRITES {
            if writer_done.load(shuttle::sync::atomic::Ordering::SeqCst) {
                break;
            }
            match writer_conn.execute(format!("INSERT INTO t VALUES({id}, 'row-{id}')")) {
                Ok(())
                | Err(turso_core::LimboError::Busy | turso_core::LimboError::BusySnapshot) => {}
                Err(err) => panic!("writer failed: {err:?}"),
            }
        }
    });
    let checkpoint_conn = connect();
    let done = checkpoints_done.clone();
    let checkpointer = shuttle::thread::spawn(move || {
        let mut succeeded = 0;
        for _ in 0..CHECKPOINT_ATTEMPTS {
            match checkpoint_conn.execute("PRAGMA wal_checkpoint(TRUNCATE)") {
                Ok(()) => succeeded += 1,
                Err(turso_core::LimboError::Busy | turso_core::LimboError::BusySnapshot) => {}
                Err(err) => panic!("checkpoint failed: {err:?}"),
            }
            if succeeded == CHECKPOINTS {
                break;
            }
            shuttle::thread::yield_now();
        }
        done.store(true, shuttle::sync::atomic::Ordering::SeqCst);
    });
    let reader_conn = connect();
    let reader = shuttle::thread::spawn(move || {
        let mut last: Option<turso_core::mvcc::persistent_storage::LogicalLogCopy> = None;
        while !checkpoints_done.load(shuttle::sync::atomic::Ordering::SeqCst) {
            let copy = match reader_conn.read_mvcc_logical_log() {
                Ok(Some(copy)) => copy,
                Ok(None) => panic!("the database does not use MVCC"),
                Err(turso_core::LimboError::Busy) => {
                    shuttle::thread::yield_now();
                    continue;
                }
                Err(err) => panic!("copy of the logical log failed: {err:?}"),
            };
            let header_size =
                turso_core::mvcc::persistent_storage::logical_log::LOG_HDR_SIZE as u64;
            if copy.frames.is_empty() {
                assert!(
                    copy.end_offset == 0 || copy.end_offset == header_size,
                    "a copy with no frames ends at {}",
                    copy.end_offset
                );
            } else {
                assert_eq!(copy.end_offset, header_size + copy.frames.len() as u64);
                COPIES_WITH_FRAMES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            if let Some(last) = &last {
                if copy.salt.is_some() && copy.salt == last.salt {
                    assert!(
                        copy.frames.starts_with(&last.frames),
                        "a copy with the same salt does not extend the copy before it"
                    );
                }
            }
            last = Some(copy);
            shuttle::thread::yield_now();
        }
    });
    writer.join().unwrap();
    checkpointer.join().unwrap();
    reader.join().unwrap();
}

#[test]
fn shuttle_test_logical_log_copy_with_truncate_checkpoints() {
    let scheduler = shuttle::scheduler::RandomScheduler::new(100);
    let runner = shuttle::Runner::new(scheduler, shuttle_config());
    runner.run(logical_log_copy_scenario);
    assert!(
        COPIES_WITH_FRAMES.load(std::sync::atomic::Ordering::Relaxed) > 0,
        "no schedule copied a log with frames, so the test checked nothing"
    );
}
