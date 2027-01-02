use crate::assertions::{AssertColumn, Cell};
use crate::common::{
    limbo_exec_rows, limbo_exec_rows_fallible, rng_from_time_or_env, TempDatabase,
};
use crate::queued_io::QueuedIo;
use asserting::prelude::*;
use rand::Rng;
use rusqlite::types::Value as RValue;
use std::sync::Arc;
use turso_core::{
    ConnectOpts, Connection, Database, IOResult, LimboError, SessionRole, StepResult, StorageStats,
    Value,
};
use turso_sqlite::SqliteDialect;

#[turso_macros::test(mvcc)]
fn test_pragma_module_list_returns_list(db: TempDatabase) {
    let conn = db.connect_limbo();

    let mut module_list = conn.query("PRAGMA module_list;").unwrap();

    let mut counter = 0;

    if let Some(ref mut rows) = module_list {
        while let StepResult::Row = rows.step().unwrap() {
            counter += 1;
        }
    }

    assert!(counter > 0)
}

#[turso_macros::test(mvcc)]
fn test_pragma_module_list_generate_series(db: TempDatabase) {
    let conn = db.connect_limbo();

    assert_that!(limbo_exec_rows(
        &conn,
        "SELECT * FROM generate_series(1, 3);"
    ))
    .is_equal_to(vec![row![1], row![2], row![3]]);

    assert_that!(limbo_exec_rows(&conn, "PRAGMA module_list;"))
        .named("module_list")
        .column(0)
        .contains(Cell::from("generate_series"));
}

#[turso_macros::test(mvcc)]
fn test_pragma_page_sizes_without_writes_persists(db: TempDatabase) {
    let opts = db.db_opts;
    let flags = db.db_flags;
    let builder = TempDatabase::builder().with_flags(flags).with_opts(opts);

    for test_page_size in [512, 1024, 2048, 4096, 8192, 16384, 32768, 65536] {
        let db = builder.clone().build();
        {
            let conn = db.connect_limbo();
            let pragma_query = format!("PRAGMA page_size={test_page_size}");
            conn.execute(&pragma_query).unwrap();
            conn.execute("PRAGMA user_version=1").unwrap(); // even sqlite behavior is that just changing page_size pragma doesn't persist it, so we do this to make a minimal persistent change
        }

        let conn = db.connect_limbo();
        assert_that!(limbo_exec_rows(&conn, "PRAGMA page_size"))
            .is_equal_to(vec![row![test_page_size]]);

        // Reopen database and verify page size
        let db = builder.clone().with_db_path(&db.path).build();
        let conn = db.connect_limbo();
        assert_that!(limbo_exec_rows(&conn, "PRAGMA page_size"))
            .named("page_size after reopen")
            .is_equal_to(vec![row![test_page_size]]);
    }
}

#[turso_macros::test(mvcc)]
fn test_pragma_page_sizes_with_writes_persists(db: TempDatabase) {
    let opts = db.db_opts;
    let flags = db.db_flags;
    let builder = TempDatabase::builder().with_flags(flags).with_opts(opts);

    for test_page_size in [512, 1024, 2048, 4096, 8192, 16384, 32768, 65536] {
        let db = builder.clone().build();
        {
            {
                let conn = db.connect_limbo();
                let pragma_query = format!("PRAGMA page_size={test_page_size}");
                conn.execute(&pragma_query).unwrap();

                // Create table and insert data
                conn.execute("CREATE TABLE test (id INTEGER PRIMARY KEY, value TEXT)")
                    .unwrap();
                conn.execute("INSERT INTO test (id, value) VALUES (1, 'test data')")
                    .unwrap();
                // Insert a big blob just as a small smoke test that our btree handles this well with different page sizes.
                conn.execute("INSERT INTO test (id, value) VALUES (2, randomblob(1024*1024))")
                    .unwrap();
                assert_that!(conn.pragma_query("page_size").unwrap())
                    .is_equal_to(vec![row![test_page_size]]);
            } // Connection is dropped here

            // Reopen database and verify page size and data
            let conn = db.connect_limbo();

            // Check page size is still test_page_size
            assert_that!(conn.pragma_query("page_size").unwrap())
                .named("page_size after reconnect")
                .is_equal_to(vec![row![test_page_size]]);

            // Verify data can still be read
            assert_that!(limbo_exec_rows(
                &conn,
                "SELECT value FROM test WHERE id = 1"
            ))
            .is_equal_to(vec![row!["test data"]]);
        }

        // Drop the db and reopen it, and verify the same
        let db = builder.clone().with_db_path(&db.path).build();
        let conn = db.connect_limbo();
        assert_that!(conn.pragma_query("page_size").unwrap())
            .named("page_size after reopen")
            .is_equal_to(vec![row![test_page_size]]);
    }
}

#[cfg(target_vendor = "apple")]
#[turso_macros::test(mvcc)]
fn test_pragma_fullfsync(db: TempDatabase) {
    let conn = db.connect_limbo();

    // Create a test table
    conn.execute("CREATE TABLE test (id INTEGER PRIMARY KEY, value TEXT)")
        .unwrap();

    // Query default value (should be 0/off)
    assert_that!(limbo_exec_rows(&conn, "PRAGMA fullfsync"))
        .named("fullfsync default")
        .is_equal_to(vec![row![0]]);

    // Enable fullfsync
    conn.execute("PRAGMA fullfsync=1").unwrap();
    assert_that!(limbo_exec_rows(&conn, "PRAGMA fullfsync"))
        .named("enabled fullfsync")
        .is_equal_to(vec![row![1]]);

    // Do an insert with fullfsync enabled
    conn.execute("INSERT INTO test (id, value) VALUES (1, 'with fullfsync')")
        .unwrap();
    assert_that!(limbo_exec_rows(&conn, "PRAGMA fullfsync"))
        .named("fullfsync after an insert")
        .is_equal_to(vec![row![1]]);

    // Disable fullfsync
    conn.execute("PRAGMA fullfsync=0").unwrap();
    assert_that!(limbo_exec_rows(&conn, "PRAGMA fullfsync"))
        .named("disabled fullfsync")
        .is_equal_to(vec![row![0]]);

    // Do an insert with fullfsync disabled
    conn.execute("INSERT INTO test (id, value) VALUES (2, 'without fullfsync')")
        .unwrap();
    assert_that!(limbo_exec_rows(&conn, "PRAGMA fullfsync"))
        .named("fullfsync after an insert")
        .is_equal_to(vec![row![0]]);

    // Verify both rows exist
    assert_that!(limbo_exec_rows(&conn, "SELECT COUNT(*) FROM test"))
        .named("row count")
        .is_equal_to(vec![row![2]]);
}

#[cfg(not(target_vendor = "apple"))]
#[turso_macros::test(mvcc)]
fn test_pragma_fullfsync(db: TempDatabase) {
    let conn = db.connect_limbo();

    // Create a test table
    conn.execute("CREATE TABLE test (id INTEGER PRIMARY KEY, value TEXT)")
        .unwrap();

    // On non-Apple platforms, fullfsync is unknown and silently ignored (SQLite behavior).
    conn.execute("PRAGMA fullfsync=1").unwrap();
}

#[turso_macros::test(mvcc)]
fn test_pragma_synchronous_normal(db: TempDatabase) {
    let conn = db.connect_limbo();

    // Create a test table
    conn.execute("CREATE TABLE test (id INTEGER PRIMARY KEY, value TEXT)")
        .unwrap();

    // Set synchronous=NORMAL (1)
    conn.execute("PRAGMA synchronous=NORMAL").unwrap();

    // Do inserts with synchronous=NORMAL (should skip WAL commit fsync)
    conn.execute("INSERT INTO test (id, value) VALUES (1, 'first')")
        .unwrap();
    conn.execute("INSERT INTO test (id, value) VALUES (2, 'second')")
        .unwrap();

    // Verify data is there
    assert_that!(limbo_exec_rows(&conn, "SELECT COUNT(*) FROM test"))
        .named("row count with synchronous=NORMAL")
        .is_equal_to(vec![row![2]]);

    // Set synchronous=FULL (2) and do another insert
    conn.execute("PRAGMA synchronous=FULL").unwrap();
    conn.execute("INSERT INTO test (id, value) VALUES (3, 'third')")
        .unwrap();
    assert_that!(limbo_exec_rows(&conn, "SELECT COUNT(*) FROM test"))
        .named("row count with synchronous=FULL")
        .is_equal_to(vec![row![3]]);

    // Set synchronous=OFF (0) and do another insert
    conn.execute("PRAGMA synchronous=OFF").unwrap();
    conn.execute("INSERT INTO test (id, value) VALUES (4, 'fourth')")
        .unwrap();
    assert_that!(limbo_exec_rows(&conn, "SELECT COUNT(*) FROM test"))
        .named("row count with synchronous=OFF")
        .is_equal_to(vec![row![4]]);

    // Also test numeric values: 0, 1, 2
    conn.execute("PRAGMA synchronous=0").unwrap(); // OFF
    conn.execute("INSERT INTO test (id, value) VALUES (5, 'fifth')")
        .unwrap();
    conn.execute("PRAGMA synchronous=1").unwrap(); // NORMAL
    conn.execute("INSERT INTO test (id, value) VALUES (6, 'sixth')")
        .unwrap();
    conn.execute("PRAGMA synchronous=2").unwrap(); // FULL
    conn.execute("INSERT INTO test (id, value) VALUES (7, 'seventh')")
        .unwrap();

    assert_that!(limbo_exec_rows(&conn, "SELECT COUNT(*) FROM test"))
        .named("row count with numeric synchronous values")
        .is_equal_to(vec![row![7]]);
}

#[turso_macros::test(mvcc)]
fn test_pragma_cache_size_min_value(db: TempDatabase) {
    let conn = db.connect_limbo();

    // Verify it doesn't panic on i64::MIN
    let min_val = i64::MIN;
    let query = format!("PRAGMA cache_size = {min_val}");
    conn.execute(&query).unwrap();

    // Check the value was reset to default (0 in this implementation's logic for overflow)
    assert_that!(limbo_exec_rows(&conn, "PRAGMA cache_size")).is_equal_to(vec![row![200]]);
}

#[turso_macros::test(mvcc)]
fn test_pragma_cache_size_i32_min_order_by(db: TempDatabase) {
    let conn = db.connect_limbo();

    // Regression test for issue #7150: setting cache_size to i32::MIN and then
    // running an ORDER BY query used to panic in op_sorter_open due to i32::abs()
    // overflowing on i32::MIN.
    let min_val = i32::MIN;
    conn.execute(format!("PRAGMA cache_size = {min_val}"))
        .unwrap();

    // Sanity check: the connection must actually hold i32::MIN, otherwise the
    // ORDER BY below no longer exercises the overflow path in op_sorter_open.
    assert_that!(limbo_exec_rows(&conn, "PRAGMA cache_size"))
        .is_equal_to(vec![row![min_val as i64]]);

    conn.execute("CREATE TABLE items (id TEXT)").unwrap();
    conn.execute("INSERT INTO items VALUES ('b'), ('a')")
        .unwrap();

    assert_that!(limbo_exec_rows(&conn, "SELECT id FROM items ORDER BY id"))
        .is_equal_to(vec![row!["a"], row!["b"]]);
}

#[turso_macros::test]
fn test_pragma_wal_checkpoint_targets_attached_database(db: TempDatabase) {
    let conn = db.connect_limbo();

    // Attach an in-memory database
    conn.execute("ATTACH ':memory:' AS aux").unwrap();

    // Write to the attached database to generate WAL frames on its pager
    conn.execute("CREATE TABLE aux.t1(id INTEGER PRIMARY KEY, val TEXT)")
        .unwrap();
    conn.execute("INSERT INTO aux.t1 VALUES(1, 'hello')")
        .unwrap();

    // Checkpoint the attached database — before the fix, this would target the
    // main pager instead. The aux pager should have WAL frames, so the returned
    // frame counts must be non-zero.
    assert_that!(limbo_exec_rows(&conn, "PRAGMA aux.wal_checkpoint"))
        .named("aux.wal_checkpoint")
        .single_element()
        .satisfies_with_message(
            "report [busy, log, checkpointed] with busy 0 and more than zero frames",
            |row| {
                matches!(
                    row[..],
                    [
                        RValue::Integer(0),
                        RValue::Integer(log),
                        RValue::Integer(checkpointed)
                    ] if log > 0 && checkpointed > 0
                )
            },
        );
}

#[turso_macros::test]
fn test_pragma_wal_autocheckpoint_zero_keeps_every_frame_in_the_wal(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("PRAGMA wal_autocheckpoint = 0").unwrap();
    conn.execute("CREATE TABLE t1(a)").unwrap();
    conn.execute("INSERT INTO t1 SELECT randomblob(4000) FROM generate_series(1, 1500)")
        .unwrap();
    conn.execute("INSERT INTO t1 VALUES (1)").unwrap();

    assert_that!(limbo_exec_rows(&conn, "PRAGMA wal_checkpoint"))
        .single_element()
        .satisfies_with_message(
            "keep a frame for each of the 1500 rows in the WAL",
            |row| matches!(row[..], [RValue::Integer(0), RValue::Integer(log), _] if log > 1500),
        );
}

#[turso_macros::test]
fn test_pragma_wal_autocheckpoint_small_threshold_checkpoints_after_commit(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("PRAGMA wal_autocheckpoint = 10").unwrap();
    conn.execute("CREATE TABLE t1(a)").unwrap();
    conn.execute("INSERT INTO t1 SELECT randomblob(4000) FROM generate_series(1, 20)")
        .unwrap();
    conn.execute("INSERT INTO t1 VALUES (1)").unwrap();

    assert_that!(limbo_exec_rows(&conn, "PRAGMA wal_checkpoint"))
        .single_element()
        .satisfies_with_message(
            "restart the WAL after the 20 rows were checkpointed",
            |row| matches!(row[..], [RValue::Integer(0), RValue::Integer(log), _] if log < 20),
        );
}

#[turso_macros::test]
fn test_pragma_wal_autocheckpoint_is_per_connection(db: TempDatabase) {
    let conn1 = db.connect_limbo();
    let conn2 = db.connect_limbo();
    conn1.execute("PRAGMA wal_autocheckpoint = 0").unwrap();

    assert_that!(limbo_exec_rows(&conn2, "PRAGMA wal_autocheckpoint"))
        .is_equal_to(vec![row![1000]]);
}

fn data_version(conn: &std::sync::Arc<turso_core::Connection>) -> i64 {
    match limbo_exec_rows(conn, "PRAGMA data_version")[..] {
        [ref row] => match row[..] {
            [RValue::Integer(version)] => version,
            _ => panic!("PRAGMA data_version returned {row:?}"),
        },
        ref rows => panic!("PRAGMA data_version returned {rows:?}"),
    }
}

#[turso_macros::test]
fn test_pragma_data_version_changes_only_for_other_connections_commits(db: TempDatabase) {
    let conn1 = db.connect_limbo();
    let conn2 = db.connect_limbo();
    let (v1, v2) = (data_version(&conn1), data_version(&conn2));

    conn1.execute("CREATE TABLE t(x)").unwrap();
    conn1.execute("INSERT INTO t VALUES (1)").unwrap();
    assert_that!(data_version(&conn1))
        .named("data_version after the connection's own commits")
        .is_equal_to(v1);
    let v2_after = data_version(&conn2);
    assert_that!(v2_after)
        .named("data_version after another connection's commits")
        .is_not_equal_to(v2);

    conn2.execute("INSERT INTO t VALUES (2)").unwrap();
    assert_that!(data_version(&conn2)).is_equal_to(v2_after);
    assert_that!(data_version(&conn1)).is_not_equal_to(v1);
}

#[turso_macros::test]
fn test_pragma_data_version_ignores_rollbacks_and_checkpoints(db: TempDatabase) {
    let conn1 = db.connect_limbo();
    let conn2 = db.connect_limbo();
    conn1.execute("PRAGMA wal_autocheckpoint = 0").unwrap();
    conn1.execute("CREATE TABLE t(x)").unwrap();
    let (v1, v2) = (data_version(&conn1), data_version(&conn2));

    conn1.execute("BEGIN").unwrap();
    conn1.execute("INSERT INTO t VALUES (1)").unwrap();
    conn1.execute("ROLLBACK").unwrap();
    assert_that!(data_version(&conn2))
        .named("data_version after another connection's rollback")
        .is_equal_to(v2);

    // A checkpoint moves pages into the database file without changing what a reader sees,
    // so no mode counts, whether the WAL has frames or is already empty. (SQLite also
    // changes data_version after a TRUNCATE checkpoint, because it rewrites its WAL header.)
    for mode in ["PASSIVE", "RESTART", "TRUNCATE", "RESTART", "PASSIVE"] {
        limbo_exec_rows(&conn1, &format!("PRAGMA wal_checkpoint({mode})"));
        assert_that!(data_version(&conn2))
            .named(format!(
                "data_version after another connection's {mode} checkpoint"
            ))
            .is_equal_to(v2);
    }
    assert_that!(data_version(&conn1))
        .named("data_version after the connection's own checkpoints")
        .is_equal_to(v1);
}

#[turso_macros::test]
fn test_pragma_data_version_sees_a_commit_before_its_own_checkpoint(db: TempDatabase) {
    let conn1 = db.connect_limbo();
    let conn2 = db.connect_limbo();
    conn1.execute("PRAGMA wal_autocheckpoint = 0").unwrap();
    conn2.execute("PRAGMA wal_autocheckpoint = 0").unwrap();
    conn1.execute("CREATE TABLE t(x)").unwrap();

    // The checkpoint replaces the connection's view of the WAL; a commit it hadn't read yet
    // must still change data_version.
    for mode in ["TRUNCATE", "RESTART"] {
        let v1 = data_version(&conn1);
        conn2.execute("INSERT INTO t VALUES (1)").unwrap();
        limbo_exec_rows(&conn1, &format!("PRAGMA wal_checkpoint({mode})"));
        assert_that!(data_version(&conn1))
            .named(format!(
                "data_version after another connection's commit and an own {mode} checkpoint"
            ))
            .is_not_equal_to(v1);
    }
}

#[test]
fn test_pragma_data_version_is_an_error_in_mvcc_mode() {
    // In MVCC mode commits reach the WAL only at checkpoint, so the counter would miss them.
    let db = TempDatabase::new_with_mvcc("test_pragma_data_version_mvcc.db");
    let conn = db.connect_limbo();
    let err = limbo_exec_rows_fallible(&db, &conn, "PRAGMA data_version").unwrap_err();
    assert_that!(err.to_string()).contains("MVCC");
}

#[turso_macros::test]
fn test_pragma_data_version_is_stable_inside_a_read_transaction(db: TempDatabase) {
    let conn1 = db.connect_limbo();
    let conn2 = db.connect_limbo();
    conn1.execute("CREATE TABLE t(x)").unwrap();

    conn2.execute("BEGIN").unwrap();
    let v2 = data_version(&conn2);
    conn1.execute("INSERT INTO t VALUES (1)").unwrap();
    assert_that!(data_version(&conn2))
        .named("data_version inside the read transaction")
        .is_equal_to(v2);
    conn2.execute("COMMIT").unwrap();
    assert_that!(data_version(&conn2))
        .named("data_version once the read transaction ends")
        .is_not_equal_to(v2);
}

// Regression tests for https://github.com/tursodatabase/turso/issues/7466:
// querying a pragma virtual table (pragma_table_info, pragma_function_list, ...)
// left the connection's implicit read transaction open, so every subsequent
// write on that connection reported success but was never committed.

#[turso_macros::test(mvcc)]
fn test_pragma_vtab_query_does_not_break_subsequent_writes(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t (a INTEGER, b TEXT)").unwrap();

    // Full scan of a pragma virtual table.
    let mut stmt = conn
        .query("SELECT * FROM pragma_table_info('t')")
        .unwrap()
        .unwrap();
    while let StepResult::Row = stmt.step().unwrap() {}
    drop(stmt);

    assert!(
        conn.get_auto_commit(),
        "autocommit must survive a pragma vtab query"
    );

    // This write must auto-commit at Halt like any other statement.
    conn.execute("INSERT INTO t VALUES (1, 'one')").unwrap();

    // A second connection only sees committed data.
    let conn2 = db.connect_limbo();
    assert_that!(limbo_exec_rows(&conn2, "SELECT a, b FROM t"))
        .named("rows committed after a pragma vtab query")
        .is_equal_to(vec![row![1, "one"]]);
}

#[turso_macros::test(mvcc)]
fn test_pragma_function_list_then_create_and_insert(db: TempDatabase) {
    let conn = db.connect_limbo();

    let mut stmt = conn
        .query("SELECT name FROM pragma_function_list()")
        .unwrap()
        .unwrap();
    let mut n = 0;
    while let StepResult::Row = stmt.step().unwrap() {
        n += 1;
    }
    assert!(n > 0, "pragma_function_list should return rows");
    drop(stmt);

    conn.execute("CREATE TABLE t (x)").unwrap();
    conn.execute("INSERT INTO t VALUES (42)").unwrap();

    let conn2 = db.connect_limbo();
    assert_that!(limbo_exec_rows(&conn2, "SELECT x FROM t"))
        .named("rows committed after a pragma_function_list query")
        .is_equal_to(vec![row![42]]);
}

#[turso_macros::test(mvcc)]
fn test_pragma_vtab_partial_scan_does_not_break_subsequent_writes(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t (a INTEGER, b TEXT, c REAL)")
        .unwrap();

    // Partial scan: step once, then abandon the statement mid-scan so cleanup
    // goes through the abort path instead of Halt.
    let mut stmt = conn
        .query("SELECT * FROM pragma_table_info('t')")
        .unwrap()
        .unwrap();
    let StepResult::Row = stmt.step().unwrap() else {
        panic!("expected at least one row from pragma_table_info");
    };
    drop(stmt);

    conn.execute("INSERT INTO t VALUES (1, 'one', 1.5)")
        .unwrap();

    let conn2 = db.connect_limbo();
    assert_that!(limbo_exec_rows(&conn2, "SELECT a FROM t"))
        .named("rows committed after an abandoned pragma vtab scan")
        .is_equal_to(vec![row![1]]);
}

#[turso_macros::test(mvcc)]
fn test_pragma_vtab_query_with_limit_then_write(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t (a INTEGER, b TEXT, c REAL)")
        .unwrap();

    // LIMIT terminates the scan before the virtual table cursor is exhausted,
    // so the program halts while the cursor still holds its helper statement.
    let mut stmt = conn
        .query("SELECT * FROM pragma_table_info('t') LIMIT 1")
        .unwrap()
        .unwrap();
    while let StepResult::Row = stmt.step().unwrap() {}
    drop(stmt);

    conn.execute("INSERT INTO t VALUES (2, 'two', 2.5)")
        .unwrap();

    let conn2 = db.connect_limbo();
    assert_that!(limbo_exec_rows(&conn2, "SELECT a FROM t"))
        .named("rows committed after a pragma vtab query with LIMIT")
        .is_equal_to(vec![row![2]]);
}

/// `Connection::pragma` must wait for page reads instead of returning the rows
/// it has collected so far.
#[test]
fn test_connection_pragma_waits_for_io() -> anyhow::Result<()> {
    let io = Arc::new(QueuedIo::new());
    let db = Database::open_file(io, "pragma-waits-for-io.db", Arc::new(SqliteDialect))?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    conn.execute("CREATE TABLE t1(a)")?;
    conn.execute("INSERT INTO t1 VALUES (1)")?;
    // A new connection starts with an empty page cache.
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    assert_that!(conn.pragma("integrity_check", 10)?)
        .is_equal_to(vec![vec![Value::from_text("ok")]]);
    Ok(())
}

/// `Connection::storage_stats` returns the page reads it needs to the
/// caller instead of waiting for them, and then gives what the PRAGMAs give.
#[test]
fn test_storage_stats_returns_io_and_matches_pragmas() -> anyhow::Result<()> {
    let io = Arc::new(QueuedIo::new());
    let db = Database::open_file(
        io.clone(),
        "storage-stats-returns-io.db",
        Arc::new(SqliteDialect),
    )?;
    let writer = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    // The writes make the page cache of `conn` stale, so it reads page 1
    // again.
    writer.execute("CREATE TABLE t1(a)")?;
    writer.execute("INSERT INTO t1 VALUES (randomblob(10000))")?;
    writer.execute("DELETE FROM t1")?;

    let mut read = conn.storage_stats();
    let mut waits = 0;
    let stats = loop {
        match read.read()? {
            IOResult::Done(stats) => break stats,
            IOResult::IO(completions) => {
                waits += 1;
                completions.wait(&*io)?;
            }
        }
    };
    drop(read);

    assert!(waits > 0, "page 1 was read without returning IO");
    let pragma = |name: &str| -> anyhow::Result<i64> {
        Ok(conn.pragma_query(name)?[0][0].as_int().unwrap())
    };
    assert_eq!(stats.page_size() as i64, pragma("page_size")?);
    assert_eq!(stats.page_count() as i64, pragma("page_count")?);
    assert_eq!(stats.freelist_count() as i64, pragma("freelist_count")?);
    assert!(stats.freelist_count() > 0, "{stats:?}");
    assert_eq!(stats.logical_log_bytes(), 0);
    // The read ended its read transaction, so the connection can write.
    conn.execute("INSERT INTO t1 VALUES (1)")?;
    Ok(())
}

/// After any writes and a checkpoint, the used bytes and the free bytes
/// add up to the file bytes, and the database file has that size.
#[turso_macros::test(mvcc)]
fn test_storage_stats_sizes_add_up_to_the_database_file(db: TempDatabase) {
    let (mut rng, seed) = rng_from_time_or_env();
    println!("seed: {seed}");
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, b)")
        .unwrap();
    for step in 0..20 {
        let write = if rng.random_bool(0.7) {
            let bytes = rng.random_range(1..20_000);
            format!("INSERT INTO t(b) VALUES (randomblob({bytes}))")
        } else {
            let divisor = rng.random_range(1..4);
            format!("DELETE FROM t WHERE id % {divisor} = 0")
        };
        conn.execute(&write).unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

        let stats = read_storage_stats(&db, &conn).unwrap();
        let context = format!("seed {seed}, step {step}, after {write}: {stats:?}");
        assert_eq!(
            stats.used_bytes() + stats.free_bytes(),
            stats.file_bytes(),
            "{context}"
        );
        assert_eq!(
            stats.file_bytes(),
            std::fs::metadata(&db.path).unwrap().len(),
            "{context}"
        );
    }
}

/// A database that has no pages has 0 free pages in 0 pages. These equal
/// counts are not a damaged header, and each size is 0.
#[test]
fn test_storage_stats_of_a_database_without_pages_are_zero() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    let stats = read_storage_stats(&db, &conn).unwrap();

    assert_eq!(stats.page_count(), 0);
    assert_eq!(stats.freelist_count(), 0);
    assert_eq!(stats.file_bytes(), 0);
    assert_eq!(stats.free_bytes(), 0);
    assert_eq!(stats.used_bytes(), 0);
}

/// A DELETE leaves its pages in the database file, so their bytes move
/// from the used bytes to the free bytes.
#[turso_macros::test(mvcc)]
fn test_storage_stats_count_the_pages_of_deleted_rows_as_free(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(b)").unwrap();
    conn.execute("INSERT INTO t VALUES (randomblob(100000))")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let full = read_storage_stats(&db, &conn).unwrap();

    conn.execute("DELETE FROM t").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let emptied = read_storage_stats(&db, &conn).unwrap();

    assert!(
        emptied.free_bytes() > full.free_bytes(),
        "{full:?} {emptied:?}"
    );
    let freed = emptied.free_bytes() - full.free_bytes();
    assert_eq!(emptied.file_bytes(), full.file_bytes());
    assert_eq!(emptied.used_bytes(), full.used_bytes() - freed);
}

/// Under MVCC a committed row is only in the logical log until a
/// checkpoint, so the used bytes count it only after the checkpoint.
#[test]
fn test_storage_stats_count_mvcc_rows_as_used_after_a_checkpoint() {
    let db = TempDatabase::new_with_mvcc("storage-stats-mvcc.db");
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(b)").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let before = read_storage_stats(&db, &conn).unwrap();

    conn.execute("INSERT INTO t VALUES (randomblob(100000))")
        .unwrap();
    let in_log = read_storage_stats(&db, &conn).unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let checkpointed = read_storage_stats(&db, &conn).unwrap();

    assert_eq!(in_log.used_bytes(), before.used_bytes());
    assert!(
        in_log.logical_log_bytes() > before.logical_log_bytes(),
        "{before:?} {in_log:?}"
    );
    assert!(
        checkpointed.used_bytes() > in_log.used_bytes(),
        "{in_log:?} {checkpointed:?}"
    );
    assert_eq!(checkpointed.logical_log_bytes(), 0);
}

/// Page 1 is never free. So a header that counts as many free pages as
/// pages, or more, is damaged. The read reports the damage, and gives no
/// size.
#[cfg(not(feature = "checksum"))]
#[turso_macros::test]
fn test_storage_stats_refuses_as_many_free_pages_as_pages(db: TempDatabase) {
    use std::io::{Seek, SeekFrom, Write};

    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(a)").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let page_count = read_storage_stats(&db, &conn).unwrap().page_count();
    // Close the database, so that the next open reads the header from the
    // file.
    let path = db.path.clone();
    drop(conn);
    drop(db);

    for free_pages in [page_count, page_count + 1] {
        // The 4 bytes at offset 36 of the header are the count of freelist
        // pages.
        let mut file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.seek(SeekFrom::Start(36)).unwrap();
        file.write_all(&free_pages.to_be_bytes()).unwrap();
        file.sync_all().unwrap();
        drop(file);

        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        let error = read_storage_stats(&db, &conn).unwrap_err();
        assert!(
            matches!(error, turso_core::LimboError::Corrupt(_)),
            "{free_pages} free pages in {page_count} pages: {error}"
        );
    }
}

/// Reads the storage stats of `conn`, and waits for the page reads.
fn read_storage_stats(
    db: &TempDatabase,
    conn: &Arc<Connection>,
) -> turso_core::Result<StorageStats> {
    let mut read = conn.storage_stats();
    loop {
        match read.read()? {
            IOResult::Done(stats) => return Ok(stats),
            IOResult::IO(completions) => completions.wait(&*db.io)?,
        }
    }
}

/// A pragma table-valued function must wait for the page reads of the
/// statement that runs the pragma instead of reporting a row.
#[test]
fn test_pragma_vtab_waits_for_io() -> anyhow::Result<()> {
    let io = Arc::new(QueuedIo::new());
    let db = Database::open_file(io, "pragma-vtab-waits-for-io.db", Arc::new(SqliteDialect))?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    conn.execute("CREATE TABLE t1(a)")?;
    conn.execute("INSERT INTO t1 VALUES (1), (2)")?;
    // A new connection starts with an empty page cache.
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    assert_that!(conn
        .prepare("SELECT * FROM pragma_integrity_check()")?
        .run_collect_rows()?)
    .is_equal_to(vec![vec![Value::from_text("ok")]]);
    // The pragma scan starts again for each row of t1, the first time on an
    // empty page cache.
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    assert_that!(conn
        .prepare("SELECT t1.a, ic.* FROM t1, pragma_integrity_check() AS ic")?
        .run_collect_rows()?)
    .is_equal_to(vec![
        vec![Value::from_i64(1), Value::from_text("ok")],
        vec![Value::from_i64(2), Value::from_text("ok")],
    ]);
    Ok(())
}

/// SQLite refuses a write in query_only mode when the write transaction starts,
/// and not when it compiles the statement. So a write statement prepares, and
/// EXPLAIN of a write runs.
#[turso_macros::test]
fn query_only_refuses_a_write_when_it_runs(db: TempDatabase) -> anyhow::Result<()> {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(a)")?;
    conn.execute("PRAGMA query_only = 1")?;
    let mut stmt = conn.prepare("INSERT INTO t VALUES (1)")?;
    let err = stmt.run_ignore_rows().unwrap_err();
    assert!(matches!(err, LimboError::ReadOnly), "{err:?}");
    conn.prepare("EXPLAIN INSERT INTO t VALUES (1)")?
        .run_ignore_rows()?;
    Ok(())
}
