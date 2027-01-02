use crate::common::{compute_dbhash, do_flush, maybe_setup_tracing, TempDatabase};
use crate::unreliable_io::{UnreliableIo, UnsyncedWrite};
use anyhow::Context;
use asserting::prelude::*;
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::ops::Deref;
use std::sync::{Arc, Mutex};
use turso_core::storage::sqlite3_ondisk::{
    checksum_wal, PageSize, WalHeader, WAL_FRAME_HEADER_SIZE, WAL_HEADER_SIZE, WAL_MAGIC_BE,
    WAL_MAGIC_LE,
};
use turso_core::{
    ConnectOpts, Connection, Database, DatabaseOpts, EncryptionKey, EncryptionOpts, LimboError,
    OpenOptions, PlatformIO, Result, SessionRole,
};
use turso_sqlite::SqliteDialect;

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
fn execute_and_get_strings(conn: &Arc<Connection>, sql: &str) -> Result<Vec<String>> {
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
fn execute_and_get_ints(conn: &Arc<Connection>, sql: &str) -> Result<Vec<i64>> {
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

/// A WAL whose header has an unknown magic number must be ignored, also when
/// all of its checksums are correct. The next write must start a new WAL that
/// SQLite can read.
#[test]
fn test_wal_with_unknown_magic_number_is_ignored() -> anyhow::Result<()> {
    for magic in [WAL_MAGIC_LE, WAL_MAGIC_BE] {
        let (db, wal) = sqlite_files_with_wal_header(magic, 3007000)?;
        let (_sqlite_dir, sqlite) = open_with_sqlite(&db, &wal)?;
        assert_eq!(sqlite_table_count(&sqlite)?, 1, "{magic:#x}");
        let dir = write_database_files(&db, &wal)?;
        let turso = open_turso(&dir)?;
        assert_eq!(execute_and_get_ints(&turso, TABLE_COUNT_QUERY)?, [1]);
        assert_eq!(
            execute_and_get_ints(&turso, "SELECT count(*) FROM t")?,
            [2],
            "{magic:#x}"
        );
    }

    for magic in [0x1234_5678, 0x1234_5679, 0] {
        let (db, wal) = sqlite_files_with_wal_header(magic, 3007000)?;
        assert_wal_is_ignored(&format!("{magic:#x}"), &db, &wal)?;
    }
    Ok(())
}

/// A WAL with a valid header and an unknown format version can hold committed
/// data that Turso cannot read. The open must fail and must not change the
/// WAL, as in SQLite.
#[test]
fn test_wal_with_unknown_format_version_is_refused() -> anyhow::Result<()> {
    for version in [0, 3006999, 3007001] {
        let (db, wal) = sqlite_files_with_wal_header(WAL_MAGIC_LE, version)?;
        // SQLite reads the header only if the WAL is longer than it.
        for wal in [&wal[..], &wal[..WAL_HEADER_SIZE + 1]] {
            let (_sqlite_dir, sqlite) = open_with_sqlite(&db, wal)?;
            let err = sqlite_table_count(&sqlite).unwrap_err();
            assert_eq!(
                err.sqlite_error_code(),
                Some(rusqlite::ErrorCode::CannotOpen)
            );

            let dir = write_database_files(&db, wal)?;
            let err = open_turso(&dir).err().context("the open must fail")?;
            assert_eq!(err.sqlite_result_code(), 14, "{err}");
            assert_that!(err.to_string()).contains(version.to_string());
            assert!(std::fs::read(dir.path().join("copy.db-wal"))? == wal);
        }
    }
    Ok(())
}

/// SQLite checks the format version last, so it does not matter in a WAL that
/// SQLite ignores: one with a wrong header checksum, one that has only a
/// header, and one next to a database file with zero pages.
#[test]
fn test_unknown_format_version_of_an_ignored_wal_is_not_an_error() -> anyhow::Result<()> {
    let (db, wal) = sqlite_files_with_wal_header(WAL_MAGIC_LE, 3007001)?;
    let mut bad_checksum = wal.clone();
    bad_checksum[24] ^= 1;
    for (name, db, wal) in [
        ("wrong header checksum", &db[..], &bad_checksum[..]),
        ("only a header", &db[..], &wal[..WAL_HEADER_SIZE]),
        ("empty database file", &[][..], &wal[..]),
    ] {
        assert_wal_is_ignored(name, db, wal)?;
    }
    Ok(())
}

/// A write transaction that spills the same pages many times must reuse the
/// frame of each page, as SQLite does, instead of appending a new frame on
/// each spill. Before the commit, the spills must leave the committed frames
/// in the WAL unchanged. After the commit, WAL recovery must accept the
/// transaction.
#[test]
fn test_repeated_spills_of_a_page_overwrite_its_frame() -> anyhow::Result<()> {
    let tmp_db = TempDatabase::new_empty();
    let conn = tmp_db.connect_limbo();
    create_table_for_repeated_spills(&conn, 10_000)?;
    // Commit changes to pages that the DELETE spills later, so that the WAL
    // has committed frames that a spill must not write over.
    conn.execute("UPDATE t SET v = v || 'c' WHERE id % 100 = 1")?;
    let committed_check = "SELECT count(*) FROM t WHERE v LIKE '%c'";
    let page_count = execute_and_get_ints(&conn, "PRAGMA page_count")?[0] as u64;
    let committed_frames = wal_frame_count(&tmp_db, SPILL_TEST_PAGE_SIZE)?;

    conn.execute("BEGIN")?;
    conn.execute("DELETE FROM t WHERE id % 2 = 0")?;
    {
        let (_dir, sqlite) = open_copy_with_sqlite(&tmp_db)?;
        let quick_check: String = sqlite.query_row("PRAGMA quick_check", (), |r| r.get(0))?;
        assert_eq!(quick_check, "ok");
        let count: i64 = sqlite.query_row("SELECT count(*) FROM t", (), |r| r.get(0))?;
        assert_eq!(count, 10_000, "uncommitted frames must not be visible");
        let committed: i64 = sqlite.query_row(committed_check, (), |r| r.get(0))?;
        assert_eq!(
            committed, 100,
            "spills must not write over committed frames"
        );
    }
    conn.execute("COMMIT")?;

    // The spills write each page once, and the commit writes the dirty pages
    // again, so the DELETE writes about 2 frames per page. Without the
    // overwrite, each spill of a page appends a frame: about 9 frames per page
    // here. The bound leaves room for changes in B-tree balancing. It counts
    // only the frames of the DELETE: the UPDATE is setup, and its number of
    // frames changes with the build features.
    let frames = wal_frame_count(&tmp_db, SPILL_TEST_PAGE_SIZE)? - committed_frames;
    assert!(
        frames <= 3 * page_count,
        "the DELETE wrote {frames} frames for a database of {page_count} pages: \
         a spill must write over the frame of a page that spilled before"
    );

    let (_dir, sqlite) = open_copy_with_sqlite(&tmp_db)?;
    let quick_check: String = sqlite.query_row("PRAGMA quick_check", (), |r| r.get(0))?;
    assert_eq!(quick_check, "ok");
    let count: i64 = sqlite.query_row("SELECT count(*) FROM t", (), |r| r.get(0))?;
    assert_eq!(
        count, 5_000,
        "WAL recovery must accept the committed frames"
    );
    assert_eq!(
        execute_and_get_ints(&conn, "SELECT count(*) FROM t")?,
        vec![5_000]
    );
    Ok(())
}

/// A commit writes its dirty pages in batches of 1024 frames. Here the page
/// cache keeps only the last pages of the transaction, so the commit reads
/// the others from the WAL again, one batch after the other. The batches must
/// have one checksum chain, and only the last frame of the transaction can
/// have the commit marker. Else the recovery loses the transaction, or finds a
/// part of it after a power loss in the middle of the commit.
#[test]
fn test_commit_writes_many_pages_in_batches() -> anyhow::Result<()> {
    const ROWS: i64 = 3_000;
    let db_path = "commit-in-batches.db";
    let wal_path = format!("{db_path}-wal");
    let io = Arc::new(UnreliableIo::new());
    let db = Database::open_file(io.clone(), db_path, Arc::new(SqliteDialect))?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    conn.execute("PRAGMA synchronous=FULL")?;
    create_table_for_repeated_spills(&conn, 1)?;
    io.mark_all_durable();
    let committed_max_frame = conn.wal_state()?.max_frame;

    // Each row fills a page.
    io.arm_crash_on_sync(&wal_path);
    conn.execute(format!(
        "INSERT INTO t SELECT value + 1, printf('%0400d', value) FROM generate_series(1, {ROWS})"
    ))?;
    let snapshot = io
        .take_crash_snapshot()
        .expect("the commit must fsync the WAL");
    let (_dir, recovered) = UnreliableIo::recover_image(&snapshot.files, db_path, None)?;
    assert_eq!(
        execute_and_get_strings(&recovered, "PRAGMA integrity_check")?,
        vec!["ok"]
    );
    let count = execute_and_get_ints(&recovered, "SELECT count(*) FROM t")?[0];
    assert!(
        count == 1 || count == ROWS + 1,
        "recovery must give the state before or after the transaction, got {count} rows"
    );

    let durable = io.durable_files();
    let frame_size = WAL_FRAME_HEADER_SIZE + SPILL_TEST_PAGE_SIZE as usize;
    let commit_frames: Vec<u64> = durable[&wal_path][WAL_HEADER_SIZE..]
        .chunks_exact(frame_size)
        .zip(1..)
        .filter(|(frame, frame_id)| *frame_id > committed_max_frame && frame[4..8] != [0; 4])
        .map(|(_, frame_id)| frame_id)
        .collect();
    let max_frame = conn.wal_state()?.max_frame;
    assert_eq!(commit_frames, vec![max_frame]);
    assert!(
        max_frame - committed_max_frame > 2 * 1024,
        "the commit must write more than two batches"
    );

    let (_sqlite_dir, sqlite) = open_with_sqlite(&durable[db_path], &durable[&wal_path])?;
    let integrity: String = sqlite.query_row("PRAGMA integrity_check", (), |r| r.get(0))?;
    assert_eq!(integrity, "ok");
    let rows: i64 = sqlite.query_row(
        "SELECT count(*) FROM t WHERE id > 1 AND v = printf('%0400d', id - 1)",
        (),
        |r| r.get(0),
    )?;
    assert_eq!(
        rows, ROWS,
        "SQLite must recover all rows of the transaction"
    );
    Ok(())
}

/// Spills after a savepoint write over frames from before it, so these frames
/// no longer hold the pages of the savepoint. `ROLLBACK TO` must still restore
/// these pages, from the subjournal.
#[test]
fn test_savepoint_rollback_restores_pages_with_overwritten_frames() -> anyhow::Result<()> {
    let tmp_db = TempDatabase::new_empty();
    let conn = tmp_db.connect_limbo();
    create_table_for_repeated_spills(&conn, 10_000)?;

    conn.execute("BEGIN")?;
    conn.execute("UPDATE t SET v = 'a' || v")?;
    conn.execute("SAVEPOINT sp")?;
    conn.execute("UPDATE t SET v = 'b' || v")?;
    conn.execute("ROLLBACK TO sp")?;
    conn.execute("RELEASE sp")?;
    conn.execute("COMMIT")?;

    let check = "SELECT count(*) FROM t WHERE v LIKE 'a%'";
    assert_eq!(execute_and_get_ints(&conn, check)?, vec![10_000]);
    assert_eq!(
        execute_and_get_strings(&conn, "PRAGMA integrity_check")?,
        vec!["ok"]
    );
    let (_dir, sqlite) = open_copy_with_sqlite(&tmp_db)?;
    let quick_check: String = sqlite.query_row("PRAGMA quick_check", (), |r| r.get(0))?;
    assert_eq!(quick_check, "ok");
    let count: i64 = sqlite.query_row(check, (), |r| r.get(0))?;
    assert_eq!(count, 10_000);
    Ok(())
}

/// A spill must not write over a frame that `wal_insert_frame` wrote in the
/// same raw-insert session (between `wal_insert_begin` and `wal_insert_end`):
/// the sync engine reads such frames later to get pages as they were at a
/// given frame, and expects their original content.
#[test]
fn test_spill_keeps_raw_frames_of_the_wal_session() -> anyhow::Result<()> {
    let tmp_db = TempDatabase::new_empty();
    let conn = tmp_db.connect_limbo();
    create_table_for_repeated_spills(&conn, 10_000)?;
    let page_size = SPILL_TEST_PAGE_SIZE as usize;
    let db_file = std::fs::read(&tmp_db.path)?;
    let raw_pages = 2..=50;

    conn.wal_insert_begin()?;
    for (frame_no, page_no) in (1..).zip(raw_pages.clone()) {
        let page = &db_file[(page_no - 1) * page_size..page_no * page_size];
        let mut frame = vec![0u8; WAL_FRAME_HEADER_SIZE];
        frame[0..4].copy_from_slice(&(page_no as u32).to_be_bytes());
        frame.extend_from_slice(page);
        conn.wal_insert_frame(frame_no, &frame)?;
    }
    // The pages of the raw frames are pages of `t`, so the UPDATE changes and
    // spills them.
    conn.execute("UPDATE t SET v = 'x' || v")?;

    let mut frame = vec![0u8; WAL_FRAME_HEADER_SIZE + page_size];
    for (frame_no, page_no) in (1..).zip(raw_pages) {
        conn.wal_get_frame(frame_no, &mut frame)?;
        assert_eq!(
            &frame[WAL_FRAME_HEADER_SIZE..],
            &db_file[(page_no - 1) * page_size..page_no * page_size],
            "raw frame {frame_no} must keep its content"
        );
    }
    Ok(())
}

/// A raw commit frame continues the checksum chain, so `wal_insert_frame` must
/// make the chain valid after spills wrote over frames of the session.
#[test]
fn test_raw_commit_frame_after_spills_overwrote_frames() -> anyhow::Result<()> {
    let tmp_db = TempDatabase::new_empty();
    let conn = tmp_db.connect_limbo();
    create_table_for_repeated_spills(&conn, 10_000)?;

    conn.wal_insert_begin()?;
    conn.execute("DELETE FROM t WHERE id % 2 = 0")?;
    for c in conn.cacheflush()? {
        tmp_db.io.wait_for_completion(c)?;
    }
    let page_count = execute_and_get_ints(&conn, "PRAGMA page_count")?[0] as u32;
    // The cache flush wrote every changed page. A copy of the last frame with
    // the database size set commits them and changes no page.
    let last_frame = conn.wal_state()?.max_frame;
    let mut frame = vec![0u8; WAL_FRAME_HEADER_SIZE + SPILL_TEST_PAGE_SIZE as usize];
    conn.wal_get_frame(last_frame, &mut frame)?;
    frame[4..8].copy_from_slice(&page_count.to_be_bytes());
    conn.wal_insert_frame(last_frame + 1, &frame)?;
    conn.wal_insert_end(false)?;

    let (_dir, sqlite) = open_copy_with_sqlite(&tmp_db)?;
    let quick_check: String = sqlite.query_row("PRAGMA quick_check", (), |r| r.get(0))?;
    assert_eq!(quick_check, "ok");
    let count: i64 = sqlite.query_row("SELECT count(*) FROM t", (), |r| r.get(0))?;
    assert_eq!(
        count, 5_000,
        "WAL recovery must accept the raw commit frame"
    );
    Ok(())
}

/// Cuts power at the commit fsync of a transaction whose spills wrote over
/// frames. `UnreliableIo` keeps the 1st, 3rd, 5th, ... unsynced WAL write and
/// drops the others. Recovery must give the state before or after the
/// transaction, and must keep the transaction committed before it. Once the
/// commit returns, power loss must keep the transaction, because the commit
/// fsync returns only after the rewritten checksums are on disk. Turso and
/// SQLite must recover the same state from each crash image.
#[test]
fn test_power_loss_during_commit_after_spills_overwrote_frames() -> anyhow::Result<()> {
    let db_path = "power-loss-spill-overwrite.db";
    let wal_path = format!("{db_path}-wal");
    let io = Arc::new(UnreliableIo::new());
    let db = Database::open_file(io.clone(), db_path, Arc::new(SqliteDialect))?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    conn.execute("PRAGMA synchronous=FULL")?;
    create_table_for_repeated_spills(&conn, 10_000)?;
    conn.execute("INSERT INTO t VALUES (20000, 'committed before')")?;
    io.mark_all_durable();

    io.arm_crash_on_sync(&wal_path);
    conn.execute("DELETE FROM t WHERE id % 2 = 0")?;
    let snapshot = io
        .take_crash_snapshot()
        .expect("the commit must fsync the WAL");
    assert!(
        snapshot.writes_persisted >= 1 && snapshot.writes_dropped >= 1,
        "the crash must keep only part of the unsynced writes"
    );

    let (_dir, recovered) = UnreliableIo::recover_image(&snapshot.files, db_path, None)?;
    assert_eq!(
        execute_and_get_strings(&recovered, "PRAGMA integrity_check")?,
        vec!["ok"]
    );
    let count = execute_and_get_ints(&recovered, "SELECT count(*) FROM t")?[0];
    assert!(
        count == 10_001 || count == 5_000,
        "recovery must give the state before or after the transaction, got {count} rows"
    );
    let (_sqlite_dir, sqlite) =
        open_with_sqlite(&snapshot.files[db_path], &snapshot.files[&wal_path])?;
    let integrity: String = sqlite.query_row("PRAGMA integrity_check", (), |r| r.get(0))?;
    assert_eq!(integrity, "ok");
    let sqlite_count: i64 = sqlite.query_row("SELECT count(*) FROM t", (), |r| r.get(0))?;
    assert_eq!(
        sqlite_count, count,
        "SQLite must recover the same state as Turso"
    );

    let (_dir, recovered) = io.crash_now_and_recover(db_path)?;
    assert_eq!(
        execute_and_get_strings(&recovered, "PRAGMA integrity_check")?,
        vec!["ok"]
    );
    assert_eq!(
        execute_and_get_ints(&recovered, "SELECT count(*) FROM t")?,
        vec![5_000],
        "an acknowledged commit must survive power loss"
    );
    let durable = io.durable_files();
    let (_sqlite_dir, sqlite) = open_with_sqlite(&durable[db_path], &durable[&wal_path])?;
    let integrity: String = sqlite.query_row("PRAGMA integrity_check", (), |r| r.get(0))?;
    assert_eq!(integrity, "ok");
    let sqlite_count: i64 = sqlite.query_row("SELECT count(*) FROM t", (), |r| r.get(0))?;
    assert_eq!(
        sqlite_count, 5_000,
        "SQLite must recover the acknowledged commit"
    );
    Ok(())
}

/// Cuts power at each frame write of a transaction whose spills write over
/// frames, so also in the middle of the checksum rewrite and of the commit
/// frames. Storage can persist a part of one write, so one WAL write of many
/// frames counts as one write per frame. A part of one frame is not tried:
/// the frame checksum covers the whole frame, so recovery rejects such a
/// frame as it rejects a frame that is not on disk. Storage can also persist
/// unsynced writes in any order, so each crash point is tried with all
/// earlier writes on disk and with only every second one. Power loss during
/// the commit fsync is tried with each single write lost. Recovery must give
/// the state before or after the transaction, and must keep the transaction
/// committed before it. Turso and SQLite must recover the same state.
#[test]
fn test_power_loss_at_each_wal_write_after_spills_overwrote_frames() -> anyhow::Result<()> {
    power_loss_at_each_wal_write_after_spills_overwrote_frames("power-loss-each-wal-write.db", None)
}

/// As [test_power_loss_at_each_wal_write_after_spills_overwrote_frames], for
/// an encrypted database: the checksum rewrite must use the encrypted bytes of
/// the frames, as the frame writer does. SQLite cannot read the database, so
/// only Turso recovers it.
#[test]
fn test_power_loss_at_each_wal_write_of_an_encrypted_database_after_spills_overwrote_frames(
) -> anyhow::Result<()> {
    power_loss_at_each_wal_write_after_spills_overwrote_frames(
        "power-loss-each-wal-write-encrypted.db",
        Some(EncryptionOpts {
            cipher: "aegis256".into(),
            hexkey: "b1bbfda4f589dc9daaf004fe21111e00dc00c98237102f5c7002a5669fc76327".into(),
        }),
    )
}

fn power_loss_at_each_wal_write_after_spills_overwrote_frames(
    db_path: &str,
    encryption: Option<EncryptionOpts>,
) -> anyhow::Result<()> {
    const ROWS: i64 = 4_000;
    let frame_size = WAL_FRAME_HEADER_SIZE + SPILL_TEST_PAGE_SIZE as usize;
    let wal_path = format!("{db_path}-wal");
    let io = Arc::new(UnreliableIo::new());
    let mut options = OpenOptions::new(Arc::new(SqliteDialect))
        .page_size(PageSize::new(SPILL_TEST_PAGE_SIZE as u32).expect("a valid page size"));
    let mut key = None;
    if let Some(encryption) = &encryption {
        options = options
            .db_opts(DatabaseOpts::new().with_encryption(true))
            .encryption(Some(encryption.clone()));
        key = Some(EncryptionKey::from_hex_string(&encryption.hexkey)?);
    }
    let db = Database::open(io.clone(), db_path, options)?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser).with_encryption_key(key))?;
    conn.execute("PRAGMA synchronous=FULL")?;
    create_table_for_repeated_spills(&conn, ROWS as u64)?;
    // An odd id, so that the DELETE keeps the row.
    conn.execute(format!(
        "INSERT INTO t VALUES ({}, 'committed before')",
        2 * ROWS + 1
    ))?;
    io.mark_all_durable();
    let committed_max_frame = conn.wal_state()?.max_frame;

    io.arm_crash_on_sync(&wal_path);
    conn.execute("DELETE FROM t WHERE id % 2 = 0")?;
    let mut snapshot = io
        .take_crash_snapshot()
        .expect("the commit must fsync the WAL");
    let final_max_frame = conn.wal_state()?.max_frame;
    let wal_end = |max_frame: u64| WAL_HEADER_SIZE + max_frame as usize * frame_size;
    let writes = snapshot.unsynced_writes();
    assert_eq!(
        writes.iter().map(|write| write.range().end).max(),
        Some(wal_end(final_max_frame)),
        "precondition: the crash snapshot must hold the writes up to the commit frame"
    );
    assert!(
        writes.iter().enumerate().any(|(i, write)| {
            frame_checksums(write, frame_size).any(|(frame, checksum)| {
                checksum == [0; 8]
                    && writes[i + 1..].iter().any(|later| {
                        frame_checksums(later, frame_size).any(|(later_frame, later_checksum)| {
                            later_frame == frame && later_checksum != [0; 8]
                        })
                    })
            })
        }),
        "precondition: a spill must write over a frame, which leaves a frame with a stale \
         (zero) checksum that the checksum rewrite writes again before the commit"
    );
    let committed_end = wal_end(committed_max_frame);
    if let Some(write) = writes.iter().find(|write| write.pos < committed_end) {
        panic!(
            "the transaction wrote WAL bytes {:?}, but the WAL header and the committed \
             frames end at byte {committed_end}",
            write.range()
        );
    }
    snapshot.split_unsynced_writes(WAL_HEADER_SIZE, frame_size);

    let before = RecoveredState {
        rows: ROWS + 1,
        committed_before: 1,
    };
    let after = RecoveredState {
        rows: ROWS / 2 + 1,
        committed_before: 1,
    };
    // Many images are equal, for example when the lost write is one that a
    // later write replaces. Each distinct WAL is recovered once.
    let mut recovered_wals = HashMap::new();
    // Recovery gives the state of the last valid commit frame. Two images
    // that recover to the same frame have the same frames up to it, so the
    // slow integrity checks run once for each recovered frame.
    let mut integrity_checked_frames = HashSet::new();
    let mut recover_and_check =
        |context: &str, image: HashMap<String, Vec<u8>>| -> anyhow::Result<u64> {
            let wal_hash = {
                let mut hasher = std::hash::DefaultHasher::new();
                image[&wal_path].hash(&mut hasher);
                hasher.finish()
            };
            if let Some(&max_frame) = recovered_wals.get(&wal_hash) {
                return Ok(max_frame);
            }
            let max_frame = recover_and_check_image(
                &image,
                db_path,
                encryption.as_ref(),
                &mut integrity_checked_frames,
                |max_frame| {
                    if max_frame == committed_max_frame {
                        Some(&before)
                    } else if max_frame == final_max_frame {
                        Some(&after)
                    } else {
                        None
                    }
                },
            )
            .with_context(|| context.to_string())?;
            recovered_wals.insert(wal_hash, max_frame);
            Ok(max_frame)
        };

    let n = snapshot.unsynced_writes().len();
    for writes_on_disk in 0..=n {
        let recovered_max_frame = recover_and_check(
            &format!("power loss after {writes_on_disk} of {n} WAL writes, all on disk"),
            snapshot.image_keeping(|i| i < writes_on_disk),
        )?;
        if writes_on_disk == n {
            assert_eq!(
                recovered_max_frame, final_max_frame,
                "with all writes on disk, recovery must give the state after the transaction"
            );
        }
        recover_and_check(
            &format!("power loss after {writes_on_disk} of {n} WAL writes, every second on disk"),
            snapshot.image_keeping(|i| i < writes_on_disk && i % 2 == 0),
        )?;
    }
    for lost in 0..n {
        recover_and_check(
            &format!("power loss in the commit fsync, WAL write at index {lost} of {n} lost"),
            snapshot.image_keeping(|i| i != lost),
        )?;
    }
    Ok(())
}

/// The frame number and the stored checksum of each whole frame header in
/// `write`.
fn frame_checksums(
    write: &UnsyncedWrite,
    frame_size: usize,
) -> impl Iterator<Item = (usize, [u8; 8])> + '_ {
    let first_frame = write
        .pos
        .saturating_sub(WAL_HEADER_SIZE)
        .div_ceil(frame_size)
        + 1;
    (first_frame..)
        .map(move |frame| (frame, WAL_HEADER_SIZE + (frame - 1) * frame_size))
        .take_while(move |&(_, start)| start + WAL_FRAME_HEADER_SIZE <= write.range().end)
        .map(move |(frame, start)| {
            let checksum = start - write.pos + WAL_FRAME_HEADER_SIZE - 8;
            let checksum: [u8; 8] = write.data[checksum..checksum + 8]
                .try_into()
                .expect("a checksum is 8 bytes");
            (frame, checksum)
        })
}

/// Recovers `image` with Turso and, for a database that is not encrypted,
/// with SQLite. Checks that recovery stops at a frame that `expected_at`
/// knows, with its state, and that both agree. Runs the integrity checks for
/// a recovered frame that is not in `integrity_checked_frames` yet. Returns
/// the recovered max frame.
fn recover_and_check_image<'a>(
    image: &HashMap<String, Vec<u8>>,
    db_path: &str,
    encryption: Option<&EncryptionOpts>,
    integrity_checked_frames: &mut HashSet<u64>,
    expected_at: impl Fn(u64) -> Option<&'a RecoveredState>,
) -> anyhow::Result<u64> {
    let (_dir, recovered) =
        UnreliableIo::recover_image(image, db_path, encryption).context("Turso recovery")?;
    let state = RecoveredState::of(&execute_and_get_ints(&recovered, RECOVERED_STATE_QUERY)?);
    let max_frame = recovered.wal_state()?.max_frame;
    let Some(expected) = expected_at(max_frame) else {
        anyhow::bail!(
            "recovery must stop at the last frame before or after the transaction, \
             but stopped at frame {max_frame}"
        );
    };
    anyhow::ensure!(
        &state == expected,
        "Turso recovered {state:?} at frame {max_frame}, expected {expected:?}"
    );
    let check_integrity = integrity_checked_frames.insert(max_frame);
    if check_integrity {
        let integrity = execute_and_get_strings(&recovered, "PRAGMA integrity_check")?;
        anyhow::ensure!(
            integrity == ["ok"],
            "Turso integrity_check at frame {max_frame}: {integrity:?}"
        );
    }
    if encryption.is_none() {
        let wal_path = format!("{db_path}-wal");
        let (_sqlite_dir, sqlite) =
            open_with_sqlite(&image[db_path], &image[&wal_path]).context("SQLite recovery")?;
        let sqlite_state = sqlite.query_row(RECOVERED_STATE_QUERY, (), |r| {
            Ok(RecoveredState {
                rows: r.get(0)?,
                committed_before: r.get(1)?,
            })
        })?;
        anyhow::ensure!(
            &sqlite_state == expected,
            "SQLite recovered {sqlite_state:?}, Turso recovered {state:?} at frame {max_frame}"
        );
        if check_integrity {
            let integrity: String = sqlite.query_row("PRAGMA integrity_check", (), |r| r.get(0))?;
            anyhow::ensure!(
                integrity == "ok",
                "SQLite integrity_check at frame {max_frame}: {integrity}"
            );
        }
    }
    Ok(max_frame)
}

/// The number of rows of `t` and the number of rows that the transaction
/// before the crash committed.
const RECOVERED_STATE_QUERY: &str = "SELECT count(*), sum(v = 'committed before') FROM t";

#[derive(Debug, PartialEq)]
struct RecoveredState {
    rows: i64,
    committed_before: i64,
}

impl RecoveredState {
    fn of(row: &[i64]) -> Self {
        let [rows, committed_before] = row else {
            panic!("expected 2 columns, got {row:?}");
        };
        Self {
            rows: *rows,
            committed_before: *committed_before,
        }
    }
}

const SPILL_TEST_PAGE_SIZE: u64 = 512;

/// Fills `t` with rows whose index keys are in a different order than their
/// rowids, so that a change in rowid order changes index pages at random. The
/// pages are small and the cache has its minimum size, so that a large write
/// transaction spills the same pages many times. Automatic checkpoints are off,
/// so that the committed pages stay in the WAL for the recovery checks. An
/// encrypted database fixes its page size when it opens, so its caller must
/// open it with [SPILL_TEST_PAGE_SIZE].
fn create_table_for_repeated_spills(conn: &Arc<Connection>, rows: u64) -> Result<()> {
    if execute_and_get_ints(conn, "PRAGMA page_size")?[0] as u64 != SPILL_TEST_PAGE_SIZE {
        conn.execute(format!("PRAGMA page_size={SPILL_TEST_PAGE_SIZE}"))?;
    }
    conn.execute("PRAGMA cache_size=200")?;
    conn.execute("PRAGMA wal_autocheckpoint=0")?;
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")?;
    conn.execute("CREATE INDEX t_v ON t(v)")?;
    conn.execute(format!(
        "INSERT INTO t SELECT value, printf('%08d', (value * 7919) % {rows})
         FROM generate_series(1, {rows})"
    ))?;
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    Ok(())
}

/// Opens a copy of the database file and the WAL of `tmp_db` with SQLite, as
/// [open_with_sqlite] does.
fn open_copy_with_sqlite(
    tmp_db: &TempDatabase,
) -> anyhow::Result<(tempfile::TempDir, rusqlite::Connection)> {
    open_with_sqlite(
        &std::fs::read(&tmp_db.path)?,
        &std::fs::read(format!("{}-wal", tmp_db.path.display()))?,
    )
}

/// Number of frames in the WAL file of `tmp_db`.
fn wal_frame_count(tmp_db: &TempDatabase, page_size: u64) -> anyhow::Result<u64> {
    let wal_len = std::fs::metadata(format!("{}-wal", tmp_db.path.display()))?.len();
    Ok(wal_len.saturating_sub(WAL_HEADER_SIZE as u64) / (page_size + WAL_FRAME_HEADER_SIZE as u64))
}

/// Writes `db` and its WAL `wal` into a new directory and opens them with
/// SQLite, which recovers the WAL from disk: it accepts a transaction only if
/// the checksum chain of its frames is valid.
fn open_with_sqlite(
    db: &[u8],
    wal: &[u8],
) -> anyhow::Result<(tempfile::TempDir, rusqlite::Connection)> {
    let dir = write_database_files(db, wal)?;
    let conn = rusqlite::Connection::open(dir.path().join("copy.db"))?;
    // The copy is only read, so the checkpoint on close is wasted work.
    conn.set_db_config(
        rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
        true,
    )?;
    Ok((dir, conn))
}

/// Checks that SQLite and Turso open `db` without the content of `wal`, and
/// that the next write of Turso starts a new WAL that SQLite can read.
fn assert_wal_is_ignored(name: &str, db: &[u8], wal: &[u8]) -> anyhow::Result<()> {
    let (_sqlite_dir, sqlite) = open_with_sqlite(db, wal)?;
    assert_eq!(sqlite_table_count(&sqlite)?, 0, "{name}");
    let dir = write_database_files(db, wal)?;
    let turso = open_turso(&dir)?;
    assert_eq!(
        execute_and_get_ints(&turso, TABLE_COUNT_QUERY)?,
        [0],
        "{name}"
    );

    turso.execute("CREATE TABLE after(x)")?;
    let (_sqlite_dir, sqlite) = open_with_sqlite(
        &std::fs::read(dir.path().join("copy.db"))?,
        &std::fs::read(dir.path().join("copy.db-wal"))?,
    )?;
    assert_eq!(sqlite_table_count(&sqlite)?, 1, "{name}");
    Ok(())
}

/// Opens the database that [write_database_files] wrote into `dir`.
fn open_turso(dir: &tempfile::TempDir) -> Result<Arc<Connection>> {
    let db_path = dir.path().join("copy.db");
    let db = Database::open_file(
        Arc::new(PlatformIO::new()?),
        db_path.to_str().expect("the path is UTF-8"),
        Arc::new(SqliteDialect),
    )?;
    db.connect(ConnectOpts::new(SessionRole::Superuser))
}

/// Writes `db` and its WAL `wal` into a new directory.
fn write_database_files(db: &[u8], wal: &[u8]) -> std::io::Result<tempfile::TempDir> {
    let dir = tempfile::TempDir::new()?;
    std::fs::write(dir.path().join("copy.db"), db)?;
    std::fs::write(dir.path().join("copy.db-wal"), wal)?;
    Ok(dir)
}

const TABLE_COUNT_QUERY: &str = "SELECT count(*) FROM sqlite_schema";

fn sqlite_table_count(conn: &rusqlite::Connection) -> rusqlite::Result<i64> {
    conn.query_row(TABLE_COUNT_QUERY, (), |row| row.get(0))
}

/// A database file without tables and its WAL, which creates the table `t`
/// with two rows. SQLite writes both. Then the WAL header gets `magic` and
/// `version`, and all checksums of the WAL are calculated again.
fn sqlite_files_with_wal_header(magic: u32, version: u32) -> anyhow::Result<(Vec<u8>, Vec<u8>)> {
    let dir = tempfile::TempDir::new()?;
    let db_path = dir.path().join("source.db");
    let sqlite = rusqlite::Connection::open(&db_path)?;
    sqlite.pragma_update(None, "journal_mode", "WAL")?;
    sqlite.execute_batch("CREATE TABLE t(x); INSERT INTO t VALUES (1), (2);")?;
    let page_size: usize = sqlite.pragma_query_value(None, "page_size", |row| row.get(0))?;
    // Read the WAL before SQLite closes, because the close removes it.
    let db = std::fs::read(&db_path)?;
    let mut wal = std::fs::read(dir.path().join("source.db-wal"))?;

    wal[0..4].copy_from_slice(&magic.to_be_bytes());
    wal[4..8].copy_from_slice(&version.to_be_bytes());
    let native_endian = cfg!(target_endian = "big") == (magic & 1 != 0);
    let checksum =
        |bytes: &[u8], seed| checksum_wal(bytes, &WalHeader::default(), seed, native_endian);
    let store = |bytes: &mut [u8], (c1, c2): (u32, u32)| {
        bytes[..4].copy_from_slice(&c1.to_be_bytes());
        bytes[4..].copy_from_slice(&c2.to_be_bytes());
    };
    let (header, frames) = wal.split_at_mut(WAL_HEADER_SIZE);
    let mut sum = checksum(&header[..24], (0, 0));
    store(&mut header[24..], sum);
    for frame in frames.chunks_exact_mut(WAL_FRAME_HEADER_SIZE + page_size) {
        sum = checksum(&frame[..8], sum);
        sum = checksum(&frame[WAL_FRAME_HEADER_SIZE..], sum);
        store(&mut frame[16..WAL_FRAME_HEADER_SIZE], sum);
    }
    Ok((db, wal))
}
