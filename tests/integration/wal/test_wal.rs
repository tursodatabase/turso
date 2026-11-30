use crate::common::{compute_dbhash, do_flush, maybe_setup_tracing, TempDatabase};
use asserting::prelude::*;
use std::ops::Deref;
use std::sync::{Arc, Mutex};
use turso_core::{ConnectOpts, Connection, LimboError, Result, SessionRole};

#[allow(clippy::arc_with_non_send_sync)]
#[turso_macros::test]
fn test_wal_checkpoint_result(tmp_db: TempDatabase) -> Result<()> {
    maybe_setup_tracing();
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t1 (id text);")?;

    let res = execute_and_get_strings(&conn, "pragma journal_mode;")?;
    assert_eq!(res, vec!["wal"]);

    conn.execute("insert into t1(id) values (1), (2);")?;
    do_flush(&conn, &tmp_db).unwrap();
    conn.execute("select * from t1;")?;
    do_flush(&conn, &tmp_db).unwrap();

    // hash BEFORE checkpoint
    let hash_before = compute_dbhash(&tmp_db);

    // checkpoint result should return > 0 num pages now as database has data
    let res = execute_and_get_ints(&conn, "pragma wal_checkpoint;")?;
    println!("'pragma wal_checkpoint;' returns: {res:?}");
    // [busy, pages in the wal, pages checkpointed]
    assert_that!(res)
        .has_length(3)
        .satisfies_with_message("report no busy flag and some pages", |res| {
            res[0] == 0 && res[1] > 0 && res[2] > 0
        });

    do_flush(&conn, &tmp_db).unwrap();

    // hash AFTER checkpoint - must be identical
    let hash_after = compute_dbhash(&tmp_db);
    // A checkpoint must not change the database content.
    assert_that!(hash_after.hash).is_equal_to(hash_before.hash);

    Ok(())
}

#[allow(clippy::arc_with_non_send_sync)]
#[turso_macros::test]
fn test_passive_checkpoint_between_read_and_write_does_not_fail_the_write(
    tmp_db: TempDatabase,
) -> Result<()> {
    let writer = tmp_db.connect_limbo();
    let checkpointer = tmp_db.connect_limbo();
    writer.execute("CREATE TABLE t (x)")?;
    writer.execute("INSERT INTO t VALUES (1)")?;

    writer.execute("BEGIN")?;
    assert_eq!(execute_and_get_ints(&writer, "SELECT x FROM t")?, vec![1]);
    let res = execute_and_get_ints(&checkpointer, "PRAGMA wal_checkpoint(PASSIVE)")?;
    assert_eq!(res[0], 0, "checkpoint must not be busy");
    assert_eq!(res[1], res[2], "checkpoint must backfill every frame");
    writer.execute("INSERT INTO t VALUES (2)")?;
    writer.execute("COMMIT")?;

    assert_eq!(
        execute_and_get_ints(&checkpointer, "SELECT x FROM t ORDER BY x")?,
        vec![1, 2]
    );
    Ok(())
}

#[allow(clippy::arc_with_non_send_sync)]
#[turso_macros::test]
fn test_truncate_checkpoint_not_busy_after_rollback(tmp_db: TempDatabase) -> Result<()> {
    maybe_setup_tracing();
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(x);")?;
    conn.execute("INSERT INTO t VALUES (randomblob(10 * 4096 + 0));")?;
    conn.execute("INSERT INTO t VALUES (randomblob(10 * 4096 + 1));")?;
    conn.execute("INSERT INTO t VALUES (randomblob(10 * 4096 + 2));")?;

    conn.execute("BEGIN;")?;
    conn.execute("INSERT INTO t VALUES (1);")?;
    conn.execute("ROLLBACK;")?;

    let checkpoint = execute_and_get_ints(&conn, "PRAGMA wal_checkpoint(TRUNCATE);")?;
    // A truncate checkpoint must not come back busy after a rollback.
    assert_that!(checkpoint).is_equal_to(vec![0, 0, 0]);
    Ok(())
}

/// With a reader pinned to an old snapshot, FULL/RESTART/TRUNCATE backfill what the
/// reader allows and report busy=1, the WAL frame count and the backfilled count.
fn assert_blocked_checkpoint_row(tmp_db: &TempDatabase, mode: &str) -> Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(x);")?;
    conn.execute("INSERT INTO t VALUES (1);")?;

    let reader = tmp_db.connect_limbo();
    reader.execute("BEGIN;")?;
    assert_eq!(execute_and_get_ints(&reader, "SELECT x FROM t")?, vec![1]);
    conn.execute("INSERT INTO t VALUES (2);")?;

    let checkpoint = execute_and_get_ints(&conn, &format!("PRAGMA wal_checkpoint({mode});"))?;
    assert_that!(checkpoint).is_equal_to(vec![1, 4, 3]);
    reader.execute("COMMIT;")?;
    Ok(())
}

#[allow(clippy::arc_with_non_send_sync)]
#[turso_macros::test]
fn test_truncate_checkpoint_blocked_by_reader_reports_frames(tmp_db: TempDatabase) -> Result<()> {
    maybe_setup_tracing();
    assert_blocked_checkpoint_row(&tmp_db, "TRUNCATE")
}

#[allow(clippy::arc_with_non_send_sync)]
#[turso_macros::test]
fn test_restart_checkpoint_blocked_by_reader_reports_frames(tmp_db: TempDatabase) -> Result<()> {
    maybe_setup_tracing();
    assert_blocked_checkpoint_row(&tmp_db, "RESTART")
}

#[allow(clippy::arc_with_non_send_sync)]
#[turso_macros::test]
fn test_full_checkpoint_blocked_by_reader_reports_frames(tmp_db: TempDatabase) -> Result<()> {
    maybe_setup_tracing();
    assert_blocked_checkpoint_row(&tmp_db, "FULL")
}

/// PASSIVE never reports busy: with the reader pinned it backfills up to the reader (SQLite: 0|4|3).
#[allow(clippy::arc_with_non_send_sync)]
#[turso_macros::test]
fn test_passive_checkpoint_with_reader_is_not_busy(tmp_db: TempDatabase) -> Result<()> {
    maybe_setup_tracing();
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(x);")?;
    conn.execute("INSERT INTO t VALUES (1);")?;

    let reader = tmp_db.connect_limbo();
    reader.execute("BEGIN;")?;
    assert_eq!(execute_and_get_ints(&reader, "SELECT x FROM t")?, vec![1]);
    conn.execute("INSERT INTO t VALUES (2);")?;

    let checkpoint = execute_and_get_ints(&conn, "PRAGMA wal_checkpoint(PASSIVE);")?;
    assert_that!(checkpoint).is_equal_to(vec![0, 4, 3]);
    reader.execute("COMMIT;")?;
    Ok(())
}

/// Without readers TRUNCATE succeeds and empties the WAL (SQLite: 0|0|0).
#[allow(clippy::arc_with_non_send_sync)]
#[turso_macros::test]
fn test_truncate_checkpoint_without_reader_is_not_busy(tmp_db: TempDatabase) -> Result<()> {
    maybe_setup_tracing();
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(x);")?;
    conn.execute("INSERT INTO t VALUES (1);")?;
    conn.execute("INSERT INTO t VALUES (2);")?;

    let checkpoint = execute_and_get_ints(&conn, "PRAGMA wal_checkpoint(TRUNCATE);")?;
    assert_that!(checkpoint).is_equal_to(vec![0, 0, 0]);
    Ok(())
}

#[allow(clippy::arc_with_non_send_sync)]
#[turso_macros::test]
fn test_savepoint_rollback_after_cache_spill_preserves_wal_pages(
    tmp_db: TempDatabase,
) -> Result<()> {
    maybe_setup_tracing();
    let conn = tmp_db.connect_limbo();

    conn.execute("PRAGMA page_size=512;")?;
    conn.execute("PRAGMA journal_mode=WAL;")?;
    conn.execute("PRAGMA cache_size=50;")?;

    conn.execute("CREATE TABLE filler(x INTEGER PRIMARY KEY);")?;
    conn.execute("INSERT INTO filler(x) VALUES (1),(2),(3),(4),(5),(6),(7),(8),(9),(10);")?;

    conn.execute("BEGIN;")?;
    conn.execute("CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT NOT NULL);")?;
    conn.execute("CREATE TABLE b(k INTEGER PRIMARY KEY, v TEXT NOT NULL);")?;
    conn.execute(
        "INSERT INTO t(v)
         SELECT printf('%0*d', 4000, f1.x*1000 + f2.x)
         FROM filler f1, filler f2
         LIMIT 25;",
    )?;
    conn.execute(
        "UPDATE t
         SET v = printf('%0*d', 4000, k + 10000000)
         WHERE k BETWEEN 1 AND 23;",
    )?;
    conn.execute("SAVEPOINT s1;")?;
    conn.execute(
        "INSERT INTO b(v)
         SELECT printf('%0*d', 4000, f1.x*1000 + f2.x)
         FROM filler f1, filler f2
         LIMIT 40;",
    )?;
    conn.execute("ROLLBACK TO s1;")?;
    conn.execute("RELEASE s1;")?;
    conn.execute("COMMIT;")?;

    let res = execute_and_get_strings(&conn, "PRAGMA integrity_check;")?;
    assert_eq!(res, vec!["ok"]);

    Ok(())
}

#[allow(clippy::arc_with_non_send_sync)]
#[turso_macros::test]
fn test_wal_cacheflush_savepoint_rollback_preserves_pre_savepoint_indexed_rows(
    tmp_db: TempDatabase,
) -> Result<()> {
    maybe_setup_tracing();
    let conn = tmp_db.connect_limbo();

    conn.execute("PRAGMA page_size=512;")?;
    conn.execute("PRAGMA journal_mode=WAL;")?;
    conn.execute("PRAGMA cache_size=200;")?;
    conn.execute("PRAGMA data_sync_retry=1;")?;

    conn.execute(
        "CREATE TABLE shy_rain_806 (
            hot_cave_669 BLOB NOT NULL,
            blue_wind_834 TEXT,
            hard_star_751 NUMERIC UNIQUE,
            angry_stone_202 INTEGER,
            slow_sun_632 NUMERIC NOT NULL,
            fast_fish_819 REAL PRIMARY KEY,
            happy_lake_980 REAL NOT NULL,
            brave_fish_935 NUMERIC NOT NULL
        );",
    )?;

    for i in 0..260 {
        conn.execute(format!(
            "INSERT INTO shy_rain_806
             (hot_cave_669, blue_wind_834, hard_star_751, angry_stone_202,
              slow_sun_632, fast_fish_819, happy_lake_980, brave_fish_935)
             VALUES (x'73656564', 'seed_{i}', {}, {}, {}, {:.2}, {:.2}, {});",
            10_000 + i,
            20_000 + i,
            30_000 + i,
            i as f64 + 0.25,
            i as f64 + 0.75,
            40_000 + i,
        ))?;
    }

    conn.execute("BEGIN;")?;
    conn.execute(
        "UPDATE shy_rain_806
         SET hot_cave_669 = x'75706461746564',
             blue_wind_834 = 'updated',
             hard_star_751 = hard_star_751 + 100000,
             angry_stone_202 = angry_stone_202 + 1,
             happy_lake_980 = happy_lake_980 + 1.0
         WHERE fast_fish_819 BETWEEN 180.25 AND 240.25;",
    )?;
    conn.execute("SAVEPOINT sp_55;")?;
    for completion in conn.cacheflush()? {
        tmp_db.io.wait_for_completion(completion)?;
    }
    conn.execute(
        "UPDATE shy_rain_806
         SET blue_wind_834 = 'rolled_back',
             hard_star_751 = hard_star_751 + 50000
         WHERE fast_fish_819 = 204.25;",
    )?;
    conn.execute("ROLLBACK TO sp_55;")?;
    conn.execute("RELEASE sp_55;")?;
    conn.execute("COMMIT;")?;

    let res = execute_and_get_strings(&conn, "PRAGMA integrity_check;")?;
    assert_eq!(res, vec!["ok"]);
    let count = execute_and_get_ints(&conn, "SELECT COUNT(*) FROM shy_rain_806;")?;
    assert_eq!(count, vec![260]);
    let updated = execute_and_get_ints(
        &conn,
        "SELECT COUNT(*) FROM shy_rain_806 WHERE hard_star_751 >= 110000;",
    )?;
    assert_eq!(updated, vec![61]);

    Ok(())
}

#[test]
#[ignore = "ignored for now because it's flaky"]
fn test_wal_1_writer_1_reader() -> Result<()> {
    maybe_setup_tracing();
    let tmp_db = Arc::new(Mutex::new(TempDatabase::new("test_wal.db")));
    let db = tmp_db.lock().unwrap().limbo_database();

    {
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        match conn.query("CREATE TABLE t (id)")? {
            Some(ref mut rows) => {
                rows.run_with_row_callback(|_| Ok(())).unwrap();
            }
            None => todo!(),
        }
        do_flush(&conn, tmp_db.lock().unwrap().deref()).unwrap();
    }
    let rows = Arc::new(std::sync::Mutex::new(0));
    let rows_ = rows.clone();
    const ROWS_WRITE: usize = 1000;
    let tmp_db_w = db.clone();
    let writer_thread = std::thread::spawn(move || {
        let conn = tmp_db_w
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        for i in 0..ROWS_WRITE {
            conn.execute(format!("INSERT INTO t values({i})").as_str())
                .unwrap();
            let mut rows = rows_.lock().unwrap();
            *rows += 1;
        }
    });
    let rows_ = rows.clone();
    let reader_thread = std::thread::spawn(move || {
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        loop {
            let rows = *rows_.lock().unwrap();
            let mut i = 0;
            match conn.query("SELECT * FROM t") {
                Ok(Some(ref mut rows)) => {
                    rows.run_with_row_callback(|row| {
                        let id = row.get::<i64>(0).unwrap();
                        assert_eq!(id, i);
                        i += 1;
                        Ok(())
                    })
                    .unwrap();
                }
                Ok(None) => {}
                Err(err) => {
                    eprintln!("{err}");
                }
            }
            if rows == ROWS_WRITE {
                break;
            }
        }
    });

    writer_thread.join().unwrap();
    reader_thread.join().unwrap();
    Ok(())
}

/// Execute a statement and get strings result
pub(crate) fn execute_and_get_strings(conn: &Arc<Connection>, sql: &str) -> Result<Vec<String>> {
    let mut stmt = conn.prepare(sql)?;
    let mut result = Vec::new();

    stmt.run_with_row_callback(|row| {
        for el in row.get_values() {
            result.push(format!("{el}"));
        }
        Ok(())
    })?;
    Ok(result)
}

/// Execute a statement and get integers
pub(crate) fn execute_and_get_ints(conn: &Arc<Connection>, sql: &str) -> Result<Vec<i64>> {
    let mut stmt = conn.prepare(sql)?;
    let mut result = Vec::new();

    stmt.run_with_row_callback(|row| {
        for value in row.get_values() {
            let out = match value {
                turso_core::Value::Numeric(turso_core::Numeric::Integer(i)) => i,
                _ => {
                    return Err(LimboError::ConversionError(format!(
                        "cannot convert {value} to int"
                    )))
                }
            };
            result.push(*out);
        }
        Ok(())
    })?;

    Ok(result)
}

#[test]
fn test_wal_read_lock_released_on_conn_drop() {
    maybe_setup_tracing();
    let tmp_db = TempDatabase::new("test_wal_read_lock_released.db");
    let db = tmp_db.limbo_database();

    // Setup: create table and insert data so WAL has content
    let setup_conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    setup_conn
        .execute("CREATE TABLE t (id integer primary key)")
        .unwrap();
    setup_conn.execute("INSERT INTO t VALUES (1)").unwrap();

    let conn1 = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let conn2 = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    // conn1 starts a read transaction and panics while holding the read lock
    let join_result = std::thread::spawn(move || {
        conn1.execute("BEGIN").unwrap();
        conn1.execute("SELECT * FROM t").unwrap();
        panic!("intentional panic while holding read tx");
    })
    .join();
    assert!(join_result.is_err(), "conn1 thread should panic");

    // TRUNCATE checkpoint requires that there be no readers - this would hang/fail if read lock wasn't released
    let res = conn2.pragma_update("wal_checkpoint", "TRUNCATE").unwrap();
    let row = res.first().unwrap();
    let truncate_succeeded = row.first().unwrap() == &turso_core::Value::from_i64(0)
        && row.get(1).unwrap() == &turso_core::Value::from_i64(0)
        && row.get(2).unwrap() == &turso_core::Value::from_i64(0);

    // Expect full truncate, i.e. 0 0 0 result.
    assert!(
        truncate_succeeded,
        "truncate should have succeeded, got checkpoint result: {res:?}"
    );
}

#[test]
fn test_deferred_transaction_first_write_retries_stale_snapshot() {
    maybe_setup_tracing();
    use std::sync::atomic::{AtomicBool, Ordering};

    let tmp_db = TempDatabase::new("test_deferred_first_write_stale_snapshot.db");
    let db = tmp_db.limbo_database();
    let setup = tmp_db.connect_limbo();
    setup
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY AUTOINCREMENT, source TEXT)")
        .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let writer_stop = stop.clone();
    let writer_db = db.clone();
    let writer = std::thread::spawn(move || {
        let conn = writer_db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        while !writer_stop.load(Ordering::Relaxed) {
            match conn.execute("INSERT INTO t(source) VALUES ('writer')") {
                Ok(()) | Err(LimboError::Busy) => {}
                Err(err) => panic!("writer failed: {err:?}"),
            }
        }
    });

    let conn = tmp_db.connect_limbo();
    let mut result = Ok(());
    for _ in 0..20_000 {
        conn.execute("BEGIN DEFERRED").unwrap();
        result = match conn.execute("INSERT INTO t(source) VALUES ('deferred')") {
            Ok(()) | Err(LimboError::Busy) => Ok(()),
            Err(err) => Err(err),
        };
        conn.execute("ROLLBACK").unwrap();
        if result.is_err() {
            break;
        }
    }
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();
    assert!(
        result.is_ok(),
        "first write after BEGIN DEFERRED must not fail on a stale snapshot, got {result:?}"
    );
}

#[test]
fn test_wal_write_lock_released_on_conn_drop() {
    maybe_setup_tracing();
    let tmp_db = TempDatabase::new("test_wal_write_lock_released.db");
    let db = tmp_db.limbo_database();

    let conn1 = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let conn2 = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    let join_result = std::thread::spawn(move || {
        conn1.execute("BEGIN IMMEDIATE").unwrap();
        panic!("intentional panic while holding write tx");
    })
    .join();
    assert!(join_result.is_err(), "conn1 thread should panic");

    conn2.set_busy_handler(Some(Box::new(move |_| {
        panic!("Got busy, this should not happen");
    })));

    conn2
        .execute("CREATE TABLE t (id integer primary key)")
        .unwrap();
}

/// A WAL whose header checksum is wrong must be ignored, the way SQLite's
/// `walIndexRecover()` ignores it. Its page size must not be used either: a
/// header claiming 512-byte pages next to a 4096-byte-page database used to
/// make the next write fail and truncate the main file on close.
#[test]
fn test_wal_with_bad_header_checksum_is_ignored() -> anyhow::Result<()> {
    let temp_dir = tempfile::TempDir::new()?;
    let source_path = temp_dir.path().join("source.db");
    let db_path = temp_dir.path().join("bad_wal_header.db");
    let wal_path = db_path.with_extension("db-wal");

    // Copy the pair aside while the WAL still holds uncheckpointed rows,
    // because SQLite checkpoints and removes the WAL when it closes.
    let sqlite = rusqlite::Connection::open(&source_path)?;
    sqlite.pragma_update(None, "journal_mode", "WAL")?;
    sqlite.execute_batch(
        "CREATE TABLE t(x TEXT);
         WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i<50)
         INSERT INTO t SELECT printf('%0100d', i) FROM c;
         PRAGMA wal_checkpoint(TRUNCATE);
         WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i<20)
         INSERT INTO t SELECT printf('%0100d', i) FROM c;",
    )?;
    std::fs::copy(&source_path, &db_path)?;
    std::fs::copy(source_path.with_extension("db-wal"), &wal_path)?;
    drop(sqlite);

    let mut wal = std::fs::read(&wal_path)?;
    wal[8..12].copy_from_slice(&512u32.to_be_bytes());
    wal[24..32].fill(0xab);
    std::fs::write(&wal_path, wal)?;

    {
        let tmp_db = TempDatabase::new_with_existent(&db_path);
        let conn = tmp_db.connect_limbo();
        assert_eq!(
            execute_and_get_ints(&conn, "SELECT count(*) FROM t")?,
            vec![50]
        );
        conn.execute("INSERT INTO t VALUES ('after')")?;
        assert_eq!(
            execute_and_get_ints(&conn, "SELECT count(*) FROM t")?,
            vec![51]
        );
        conn.close()?;
    }

    let sqlite = rusqlite::Connection::open(&db_path)?;
    let quick_check: String = sqlite.query_row("PRAGMA quick_check", (), |row| row.get(0))?;
    assert_eq!(quick_check, "ok");
    let count: i64 = sqlite.query_row("SELECT count(*) FROM t", (), |row| row.get(0))?;
    assert_eq!(count, 51);
    Ok(())
}

/// Another connection holds the write lock with no frames written. FULL, RESTART and TRUNCATE
/// try the writer lock first, so they report busy=1 with the WAL totals every time, even when
/// the WAL is already fully backfilled (SQLite: 1|3|3 on both calls).
fn assert_checkpoint_busy_while_writer_holds_lock(tmp_db: &TempDatabase, mode: &str) -> Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("PRAGMA wal_autocheckpoint=0;")?;
    conn.execute("CREATE TABLE t(x INTEGER PRIMARY KEY);")?;
    conn.execute("INSERT INTO t VALUES (1);")?;

    let writer = tmp_db.connect_limbo();
    writer.execute("BEGIN IMMEDIATE;")?;
    let sql = format!("PRAGMA wal_checkpoint({mode});");
    assert_that!(execute_and_get_ints(&conn, &sql)?).is_equal_to(vec![1, 3, 3]);
    assert_that!(execute_and_get_ints(&conn, &sql)?).is_equal_to(vec![1, 3, 3]);
    writer.execute("COMMIT;")?;
    assert_that!(execute_and_get_ints(&conn, &sql)?[0]).is_equal_to(0);
    Ok(())
}

#[allow(clippy::arc_with_non_send_sync)]
#[turso_macros::test]
fn test_full_checkpoint_busy_while_writer_holds_lock(tmp_db: TempDatabase) -> Result<()> {
    maybe_setup_tracing();
    assert_checkpoint_busy_while_writer_holds_lock(&tmp_db, "FULL")
}

#[allow(clippy::arc_with_non_send_sync)]
#[turso_macros::test]
fn test_restart_checkpoint_busy_while_writer_holds_lock(tmp_db: TempDatabase) -> Result<()> {
    maybe_setup_tracing();
    assert_checkpoint_busy_while_writer_holds_lock(&tmp_db, "RESTART")
}

#[allow(clippy::arc_with_non_send_sync)]
#[turso_macros::test]
fn test_truncate_checkpoint_busy_while_writer_holds_lock(tmp_db: TempDatabase) -> Result<()> {
    maybe_setup_tracing();
    assert_checkpoint_busy_while_writer_holds_lock(&tmp_db, "TRUNCATE")
}

/// FULL with nothing left to backfill takes the writer lock but not read mark 0, so a reader
/// whose transaction started on the fully backfilled WAL does not make it busy (SQLite: 0|3|3
/// on both calls, and 0|0|0 once TRUNCATE has emptied the WAL).
fn assert_full_checkpoint_with_reader_and_nothing_to_backfill(
    tmp_db: &TempDatabase,
    first_mode: &str,
    expected: Vec<i64>,
) -> Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("PRAGMA wal_autocheckpoint=0;")?;
    conn.execute("CREATE TABLE t(x);")?;
    conn.execute("INSERT INTO t VALUES (1);")?;
    assert_that!(execute_and_get_ints(
        &conn,
        &format!("PRAGMA wal_checkpoint({first_mode});")
    )?)
    .is_equal_to(expected.clone());

    let reader = tmp_db.connect_limbo();
    reader.execute("BEGIN;")?;
    assert_eq!(
        execute_and_get_ints(&reader, "SELECT count(*) FROM t")?,
        vec![1]
    );

    let sql = "PRAGMA wal_checkpoint(FULL);";
    assert_that!(execute_and_get_ints(&conn, sql)?).is_equal_to(expected.clone());
    assert_that!(execute_and_get_ints(&conn, sql)?).is_equal_to(expected.clone());
    let result = conn.checkpoint(turso_core::CheckpointMode::Full)?;
    assert_that!((result.wal_max_frame, result.wal_total_backfilled))
        .is_equal_to((expected[1] as u64, expected[2] as u64));
    reader.execute("COMMIT;")?;
    Ok(())
}

#[allow(clippy::arc_with_non_send_sync)]
#[turso_macros::test]
fn test_full_checkpoint_not_busy_for_reader_after_passive(tmp_db: TempDatabase) -> Result<()> {
    maybe_setup_tracing();
    assert_full_checkpoint_with_reader_and_nothing_to_backfill(&tmp_db, "PASSIVE", vec![0, 3, 3])
}

#[allow(clippy::arc_with_non_send_sync)]
#[turso_macros::test]
fn test_full_checkpoint_not_busy_for_reader_after_truncate(tmp_db: TempDatabase) -> Result<()> {
    maybe_setup_tracing();
    assert_full_checkpoint_with_reader_and_nothing_to_backfill(&tmp_db, "TRUNCATE", vec![0, 0, 0])
}

/// A reader that started on the emptied WAL pins read mark 0 while another connection commits
/// a frame. FULL, RESTART and TRUNCATE are busy and still report the WAL frame count and the
/// backfill count, never -1 (SQLite: 1|1|0 for all three).
fn assert_busy_row_has_counts_with_mark_zero_reader(
    tmp_db: &TempDatabase,
    mode: &str,
) -> Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("PRAGMA wal_autocheckpoint=0;")?;
    conn.execute("CREATE TABLE t(x);")?;
    conn.execute("INSERT INTO t VALUES (1);")?;
    assert_that!(execute_and_get_ints(
        &conn,
        "PRAGMA wal_checkpoint(TRUNCATE);"
    )?)
    .is_equal_to(vec![0, 0, 0]);

    let reader = tmp_db.connect_limbo();
    reader.execute("BEGIN;")?;
    assert_eq!(
        execute_and_get_ints(&reader, "SELECT count(*) FROM t")?,
        vec![1]
    );
    conn.execute("INSERT INTO t VALUES (2);")?;

    let sql = format!("PRAGMA wal_checkpoint({mode});");
    assert_that!(execute_and_get_ints(&conn, &sql)?).is_equal_to(vec![1, 1, 0]);
    reader.execute("COMMIT;")?;
    Ok(())
}

#[allow(clippy::arc_with_non_send_sync)]
#[turso_macros::test]
fn test_full_checkpoint_busy_row_has_counts_with_mark_zero_reader(
    tmp_db: TempDatabase,
) -> Result<()> {
    maybe_setup_tracing();
    assert_busy_row_has_counts_with_mark_zero_reader(&tmp_db, "FULL")
}

#[allow(clippy::arc_with_non_send_sync)]
#[turso_macros::test]
fn test_restart_checkpoint_busy_row_has_counts_with_mark_zero_reader(
    tmp_db: TempDatabase,
) -> Result<()> {
    maybe_setup_tracing();
    assert_busy_row_has_counts_with_mark_zero_reader(&tmp_db, "RESTART")
}

#[allow(clippy::arc_with_non_send_sync)]
#[turso_macros::test]
fn test_truncate_checkpoint_busy_row_has_counts_with_mark_zero_reader(
    tmp_db: TempDatabase,
) -> Result<()> {
    maybe_setup_tracing();
    assert_busy_row_has_counts_with_mark_zero_reader(&tmp_db, "TRUNCATE")
}

/// A read-only connection on a database with an empty WAL has nothing to backfill or truncate:
/// every mode returns 0|0|0 instead of failing on the read-only WAL file (SQLite: 0|0|0).
#[test]
fn test_checkpoint_on_readonly_connection_with_clean_wal() -> Result<()> {
    maybe_setup_tracing();
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("ro_clean_truncate.db");
    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        conn.execute("PRAGMA wal_autocheckpoint=0;")?;
        conn.execute("CREATE TABLE t(x INTEGER PRIMARY KEY);")?;
        conn.execute("INSERT INTO t VALUES (1);")?;
        assert_that!(execute_and_get_ints(
            &conn,
            "PRAGMA wal_checkpoint(TRUNCATE);"
        )?)
        .is_equal_to(vec![0, 0, 0]);
        conn.close()?;
    }
    let wal_path = dir.path().join("ro_clean_truncate.db-wal");
    assert_eq!(
        std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0),
        0
    );

    let db = TempDatabase::new_with_existent_with_flags(
        &path,
        turso_core::OpenFlags::default() | turso_core::OpenFlags::ReadOnly,
    );
    let conn = db.connect_limbo();
    assert_that!(execute_and_get_ints(&conn, "SELECT count(*) FROM t")?).is_equal_to(vec![1]);
    for mode in ["PASSIVE", "FULL", "RESTART", "TRUNCATE"] {
        let sql = format!("PRAGMA wal_checkpoint({mode});");
        assert_that!(execute_and_get_ints(&conn, &sql)?).is_equal_to(vec![0, 0, 0]);
        assert_that!(execute_and_get_ints(&conn, &sql)?).is_equal_to(vec![0, 0, 0]);
    }
    Ok(())
}

/// Finished statements that are kept alive (not reset or dropped) can still pin page 1.
/// TRUNCATE must still succeed and keep the data; it skips shrinking the DB file then.
#[allow(clippy::arc_with_non_send_sync)]
#[turso_macros::test]
fn test_truncate_checkpoint_with_finished_statements_still_alive(
    tmp_db: TempDatabase,
) -> Result<()> {
    maybe_setup_tracing();
    let conn = tmp_db.connect_limbo();
    let mut create = conn.prepare("CREATE TABLE t(x);")?;
    create.run_with_row_callback(|_| Ok(()))?;
    let mut insert = conn.prepare("INSERT INTO t VALUES (1), (2);")?;
    insert.run_with_row_callback(|_| Ok(()))?;
    let mut schema = conn.prepare("SELECT count(*) FROM sqlite_schema;")?;
    schema.run_with_row_callback(|_| Ok(()))?;

    let checkpoint = execute_and_get_ints(&conn, "PRAGMA wal_checkpoint(TRUNCATE);")?;
    assert_that!(checkpoint).is_equal_to(vec![0, 0, 0]);
    assert_eq!(
        execute_and_get_ints(&conn, "SELECT count(*) FROM t")?,
        vec![2]
    );

    drop((create, insert, schema));
    let reopened = tmp_db.connect_limbo();
    assert_eq!(
        execute_and_get_ints(&reopened, "SELECT count(*) FROM t")?,
        vec![2]
    );
    Ok(())
}

/// Copies a database and its WAL while the writer connection is still open, so the
/// copy has a non-empty WAL whose frames are already backfilled into the DB file.
fn copy_backfilled_db_with_wal(dir: &std::path::Path) -> std::path::PathBuf {
    let src = dir.join("src.db");
    let db = TempDatabase::new_with_existent(&src);
    let conn = db.connect_limbo();
    conn.execute("PRAGMA wal_autocheckpoint=0;").unwrap();
    conn.execute("CREATE TABLE t(x INTEGER PRIMARY KEY);")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1);").unwrap();
    let res = execute_and_get_ints(&conn, "PRAGMA wal_checkpoint(PASSIVE);").unwrap();
    assert_eq!(res[0], 0, "PASSIVE must not be busy: {res:?}");
    assert!(res[1] > 0, "the WAL must hold frames: {res:?}");
    assert_eq!(
        res[1], res[2],
        "every WAL frame must be backfilled: {res:?}"
    );
    let dst = dir.join("copy.db");
    std::fs::copy(&src, &dst).unwrap();
    std::fs::copy(dir.join("src.db-wal"), dir.join("copy.db-wal")).unwrap();
    assert!(std::fs::metadata(dir.join("copy.db-wal")).unwrap().len() > 0);
    // Keep the writer alive until the files are copied.
    drop(conn);
    std::mem::forget(db);
    dst
}

/// A checkpoint on a read-only connection that has frames to backfill fails in every mode,
/// with or without another reader pinning the snapshot, and writes nothing (`sqlite3
/// -readonly`: "disk I/O error" for PASSIVE, FULL, RESTART and TRUNCATE). The copy's frames
/// are not backfilled: the backfill count is not persisted.
#[test]
fn test_checkpoint_on_readonly_connection_with_frames_to_backfill_fails() -> Result<()> {
    maybe_setup_tracing();
    let dir = tempfile::TempDir::new().unwrap();
    let path = copy_backfilled_db_with_wal(dir.path());
    let wal_path = dir.path().join("copy.db-wal");
    let wal_len = std::fs::metadata(&wal_path).unwrap().len();
    let db_bytes = std::fs::read(&path).unwrap();

    let db = TempDatabase::new_with_existent_with_flags(
        &path,
        turso_core::OpenFlags::default() | turso_core::OpenFlags::ReadOnly,
    );
    let conn = db.connect_limbo();
    assert_that!(execute_and_get_ints(&conn, "SELECT count(*) FROM t")?).is_equal_to(vec![1]);
    let reader = db.connect_limbo();
    for pinned in [false, true] {
        if pinned {
            reader.execute("BEGIN;")?;
            assert_that!(execute_and_get_ints(&reader, "SELECT count(*) FROM t")?)
                .is_equal_to(vec![1]);
        }
        for pragma in [
            "PRAGMA wal_checkpoint;",
            "PRAGMA wal_checkpoint(PASSIVE);",
            "PRAGMA wal_checkpoint(FULL);",
            "PRAGMA wal_checkpoint(RESTART);",
            "PRAGMA wal_checkpoint(TRUNCATE);",
        ] {
            let err = execute_and_get_ints(&conn, pragma).unwrap_err();
            assert!(
                matches!(err, LimboError::ReadOnly),
                "{pragma} pinned={pinned} must fail: {err:?}"
            );
        }
        assert_that!(execute_and_get_ints(&conn, "SELECT count(*) FROM t")?).is_equal_to(vec![1]);
    }
    reader.execute("ROLLBACK;")?;
    assert_eq!(std::fs::metadata(&wal_path).unwrap().len(), wal_len);
    assert_eq!(std::fs::read(&path).unwrap(), db_bytes);
    Ok(())
}
