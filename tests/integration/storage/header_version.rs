use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;
use turso_core::{ConnectOpts, Database, DatabaseOpts, OpenFlags};
use turso_sqlite::SqliteDialect;

use crate::common::ExecRows;
use asserting::prelude::*;
use turso_core::SessionRole;

/// Read header version bytes (write_version at offset 18, read_version at offset 19) from database file
fn read_header_versions(db_path: &Path) -> (u8, u8) {
    let bytes = std::fs::read(db_path).expect("Failed to read database file");
    assert_that!(&bytes).has_at_least_length(20);
    // Offset 18 = write_version, Offset 19 = read_version (per SQLite format)
    (bytes[18], bytes[19])
}

/// Create a Legacy mode database using rusqlite (journal_mode = DELETE)
fn create_legacy_db(db_path: &Path) {
    let conn = rusqlite::Connection::open(db_path).unwrap();
    conn.pragma_update(None, "journal_mode", "delete").unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)", ())
        .unwrap();
    conn.execute("INSERT INTO t (val) VALUES ('test')", ())
        .unwrap();
    drop(conn);

    // Verify it's Legacy mode (version 1)
    assert_that!(read_header_versions(db_path)).is_equal_to((1, 1));
}

/// Create a WAL mode database using rusqlite
fn create_wal_db(db_path: &Path) {
    let conn = rusqlite::Connection::open(db_path).unwrap();
    conn.pragma_update(None, "journal_mode", "wal").unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)", ())
        .unwrap();
    conn.execute("INSERT INTO t (val) VALUES ('test')", ())
        .unwrap();
    // Checkpoint to ensure header is updated
    conn.pragma_update(None, "wal_checkpoint", "TRUNCATE")
        .unwrap();
    drop(conn);

    // Verify it's WAL mode (version 2)
    assert_that!(read_header_versions(db_path)).is_equal_to((2, 2));
}

/// Open database with limbo and close it, then check header versions
fn open_with_limbo_and_check(db_path: &Path, enable_mvcc: bool) -> (u8, u8) {
    let io = std::sync::Arc::new(turso_core::PlatformIO::new().unwrap());
    let opts = DatabaseOpts::new();

    let db = Database::open_file_with_flags(
        io.clone(),
        db_path.to_str().unwrap(),
        OpenFlags::default(),
        opts,
        None,
        Arc::new(SqliteDialect),
    )
    .expect("Failed to open database with limbo");

    // Connect to ensure initialization is complete
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    // Enable MVCC if requested
    if enable_mvcc {
        conn.pragma_update("journal_mode", "'mvcc'")
            .expect("enable mvcc");
    }

    // Do a simple query to ensure everything is initialized
    if let Some(mut stmt) = conn.query("SELECT 1").unwrap() {
        stmt.run_with_row_callback(|_| Ok(())).unwrap();
    }

    // Drop connection and database
    drop(conn);
    drop(db);

    // Read header versions after limbo has closed
    read_header_versions(db_path)
}

#[test]
fn test_legacy_db_opened_without_mvcc_converts_to_wal() {
    let tmp_dir = TempDir::new().unwrap();
    let db_path = tmp_dir.path().join("test.db");

    // Create a Legacy mode database
    create_legacy_db(&db_path);

    // Open with limbo (without MVCC)
    let (write_ver, read_ver) = open_with_limbo_and_check(&db_path, false);

    // Should be converted to WAL mode (version 2)
    assert_eq!(
        write_ver, 2,
        "Legacy DB opened without MVCC should convert to WAL (write_version=2), got {write_ver}"
    );
    assert_eq!(
        read_ver, 2,
        "Legacy DB opened without MVCC should convert to WAL (read_version=2), got {read_ver}"
    );
}

#[test]
fn test_legacy_db_opened_with_mvcc_converts_to_mvcc() {
    let tmp_dir = TempDir::new().unwrap();
    let db_path = tmp_dir.path().join("test.db");

    // Create a Legacy mode database
    create_legacy_db(&db_path);

    // Open with limbo (with MVCC enabled)
    let (write_ver, read_ver) = open_with_limbo_and_check(&db_path, true);

    // Should be converted to MVCC mode (version 255)
    assert_eq!(
        write_ver, 255,
        "Legacy DB opened with MVCC should convert to MVCC (write_version=255), got {write_ver}"
    );
    assert_eq!(
        read_ver, 255,
        "Legacy DB opened with MVCC should convert to MVCC (read_version=255), got {read_ver}"
    );
}

#[test]
fn test_wal_db_opened_without_mvcc_stays_wal() {
    let tmp_dir = TempDir::new().unwrap();
    let db_path = tmp_dir.path().join("test.db");

    // Create a WAL mode database
    create_wal_db(&db_path);

    // Open with limbo (without MVCC)
    let (write_ver, read_ver) = open_with_limbo_and_check(&db_path, false);

    // Should stay WAL mode (version 2)
    assert_eq!(
        write_ver, 2,
        "WAL DB opened without MVCC should stay WAL (write_version=2), got {write_ver}"
    );
    assert_eq!(
        read_ver, 2,
        "WAL DB opened without MVCC should stay WAL (read_version=2), got {read_ver}"
    );
}

#[test]
fn test_wal_db_opened_with_mvcc_converts_to_mvcc() {
    let tmp_dir = TempDir::new().unwrap();
    let db_path = tmp_dir.path().join("test.db");

    // Create a WAL mode database
    create_wal_db(&db_path);

    // Open with limbo (with MVCC enabled)
    let (write_ver, read_ver) = open_with_limbo_and_check(&db_path, true);

    // Should be converted to MVCC mode (version 255)
    assert_eq!(
        write_ver, 255,
        "WAL DB opened with MVCC should convert to MVCC (write_version=255), got {write_ver}"
    );
    assert_eq!(
        read_ver, 255,
        "WAL DB opened with MVCC should convert to MVCC (read_version=255), got {read_ver}"
    );
}

#[test]
fn test_mvcc_db_opened_without_mvcc_flag_stays_mvcc() {
    let tmp_dir = TempDir::new().unwrap();
    let db_path = tmp_dir.path().join("test.db");

    // Create a WAL mode database first
    create_wal_db(&db_path);

    // Open with limbo with MVCC to convert it to MVCC mode
    let _ = open_with_limbo_and_check(&db_path, true);

    // Verify it's now MVCC
    assert_that!(read_header_versions(&db_path)).is_equal_to((255, 255));

    // Now open WITHOUT MVCC flag - should auto-enable MVCC and stay at version 255
    let (write_ver, read_ver) = open_with_limbo_and_check(&db_path, false);

    assert_eq!(
        write_ver, 255,
        "MVCC DB opened without MVCC flag should stay MVCC (write_version=255), got {write_ver}"
    );
    assert_eq!(
        read_ver, 255,
        "MVCC DB opened without MVCC flag should stay MVCC (read_version=255), got {read_ver}"
    );
}

#[test]
fn test_mvcc_db_opened_with_mvcc_stays_mvcc() {
    let tmp_dir = TempDir::new().unwrap();
    let db_path = tmp_dir.path().join("test.db");

    // Create a WAL mode database first
    create_wal_db(&db_path);

    // Open with limbo with MVCC to convert it to MVCC mode
    let _ = open_with_limbo_and_check(&db_path, true);

    // Verify it's now MVCC
    assert_that!(read_header_versions(&db_path)).is_equal_to((255, 255));

    // Open again with MVCC flag - should stay MVCC
    let (write_ver, read_ver) = open_with_limbo_and_check(&db_path, true);

    assert_eq!(
        write_ver, 255,
        "MVCC DB opened with MVCC should stay MVCC (write_version=255), got {write_ver}"
    );
    assert_eq!(
        read_ver, 255,
        "MVCC DB opened with MVCC should stay MVCC (read_version=255), got {read_ver}"
    );
}

/// Create a WAL mode database with a non-empty WAL file (no checkpoint)
fn create_wal_db_with_pending_wal(db_path: &Path) {
    // Use exclusive locking mode to prevent automatic checkpoint on close
    let conn = rusqlite::Connection::open(db_path).unwrap();
    conn.pragma_update(None, "journal_mode", "wal").unwrap();
    // Disable automatic checkpointing
    conn.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)", ())
        .unwrap();
    conn.execute("INSERT INTO t (val) VALUES ('test')", ())
        .unwrap();

    // Check WAL file before closing
    let wal_path = db_path.with_extension("db-wal");

    // If WAL doesn't exist yet, it means the data is still in memory
    // We need another connection to force the WAL to be created
    if !wal_path.exists() {
        // Open a second connection to force WAL file creation
        let conn2 = rusqlite::Connection::open(db_path).unwrap();
        conn2.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        let _: i64 = conn2
            .query_row("SELECT COUNT(*) FROM t", [], |row| row.get(0))
            .unwrap();
        drop(conn2);
    }

    drop(conn);

    // Verify WAL file exists and is non-empty
    let wal_exists = wal_path.exists();
    let wal_size = if wal_exists {
        std::fs::metadata(&wal_path).unwrap().len()
    } else {
        0
    };

    // If WAL doesn't exist or is empty, the test setup didn't work as expected
    // This is okay - it means we don't have pending WAL data to test
    // The test will still verify that mode switching works
    if !wal_exists || wal_size == 0 {
        eprintln!("Note: WAL file is empty or doesn't exist - test will verify mode switching without pending WAL data");
    }

    // Verify it's WAL mode (version 2)
    assert_that!(read_header_versions(db_path)).is_equal_to((2, 2));
}

/// Test switching from WAL to MVCC mode via PRAGMA when there's a non-empty WAL.
/// This tests the scenario where:
/// 1. A database is opened in WAL mode with pending WAL data
/// 2. User runs `PRAGMA journal_mode = "mvcc"` to switch to MVCC
/// 3. The Checkpoint instruction should use the newly opened MvStore
#[test]
fn test_pragma_journal_mode_wal_to_mvcc_with_pending_wal() {
    let tmp_dir = TempDir::new().unwrap();
    let db_path = tmp_dir.path().join("test.db");

    // Step 1: Create a WAL mode database with rusqlite
    create_wal_db_with_pending_wal(&db_path);

    // Step 2: Open with limbo WITHOUT MVCC to create WAL data, then close without checkpointing
    {
        let io = std::sync::Arc::new(turso_core::PlatformIO::new().unwrap());
        let opts = DatabaseOpts::new();

        let db = Database::open_file_with_flags(
            io.clone(),
            db_path.to_str().unwrap(),
            OpenFlags::default(),
            opts,
            None,
            Arc::new(SqliteDialect),
        )
        .expect("Failed to open database with limbo (non-MVCC)");

        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();

        // Insert some data to ensure WAL has content
        conn.execute("INSERT INTO t (val) VALUES ('limbo_data')")
            .expect("INSERT should work");

        // Drop without checkpointing - this should leave data in WAL
        drop(conn);
        drop(db);
    }

    // Verify WAL file exists and has content
    let wal_path = db_path.with_extension("db-wal");
    assert!(
        wal_path.exists(),
        "WAL file should exist after limbo operations"
    );
    let wal_size = std::fs::metadata(&wal_path).unwrap().len();
    assert!(wal_size > 0, "WAL file should be non-empty");

    // Step 3: Reopen with MVCC enabled and try to switch via PRAGMA
    let io = std::sync::Arc::new(turso_core::PlatformIO::new().unwrap());
    let opts = DatabaseOpts::new();

    let db = Database::open_file_with_flags(
        io.clone(),
        db_path.to_str().unwrap(),
        OpenFlags::default(),
        opts,
        None,
        Arc::new(SqliteDialect),
    )
    .expect("Failed to open database with limbo (MVCC enabled)");

    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    // Switch to MVCC mode via PRAGMA
    // This should work even with pending WAL data
    let result = conn
        .pragma_update("journal_mode", "'mvcc'")
        .expect("PRAGMA journal_mode update should not fail");

    // Verify the journal mode was set
    assert!(!result.is_empty(), "PRAGMA should return a result");
    let mode = result[0][0].to_string();
    assert_eq!(
        mode, "mvcc",
        "Journal mode should be mvcc after PRAGMA, got {mode}"
    );

    // Verify we can still query data (both original and new data)
    let mut stmt = conn.prepare("SELECT val FROM t ORDER BY val").unwrap();
    let mut rows = Vec::new();
    stmt.run_with_row_callback(|row| {
        let val: String = row.get::<String>(0).unwrap();
        rows.push(val);
        Ok(())
    })
    .unwrap();
    assert!(
        rows.contains(&"test".to_string()),
        "Should have original test row"
    );
    assert!(
        rows.contains(&"limbo_data".to_string()),
        "Should have limbo_data row"
    );

    drop(conn);
    drop(db);

    // Verify header is now MVCC (version 255)
    assert_that!(read_header_versions(&db_path)).is_equal_to((255, 255));
}

/// Test switching from MVCC to WAL mode via PRAGMA.
/// This tests the scenario where:
/// 1. A database is in MVCC mode with data
/// 2. User runs `PRAGMA journal_mode = "wal"` to switch to WAL
/// 3. The data should be preserved and mode should switch correctly
#[test]
fn test_pragma_journal_mode_mvcc_to_wal() {
    let tmp_dir = TempDir::new().unwrap();
    let db_path = tmp_dir.path().join("test.db");

    // Step 1: Create a WAL mode database and convert to MVCC
    create_wal_db(&db_path);

    // Step 2: Open and switch to MVCC mode via PRAGMA, then add some data
    {
        let io = std::sync::Arc::new(turso_core::PlatformIO::new().unwrap());
        let opts = DatabaseOpts::new();

        let db = Database::open_file_with_flags(
            io.clone(),
            db_path.to_str().unwrap(),
            OpenFlags::default(),
            opts,
            None,
            Arc::new(SqliteDialect),
        )
        .expect("Failed to open database with limbo");

        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();

        // Switch to MVCC mode via PRAGMA
        conn.pragma_update("journal_mode", "'mvcc'")
            .expect("PRAGMA journal_mode = 'mvcc' should work");

        // Insert some data in MVCC mode
        conn.execute("INSERT INTO t (val) VALUES ('mvcc_data')")
            .expect("INSERT should work in MVCC mode");

        drop(conn);
        drop(db);
    }

    // Verify it's now MVCC mode
    assert_that!(read_header_versions(&db_path)).is_equal_to((255, 255));

    // Step 3: Reopen and switch to WAL mode via PRAGMA
    let io = std::sync::Arc::new(turso_core::PlatformIO::new().unwrap());
    // Open with MVCC true since the file is MVCC, but we'll switch to WAL
    let opts = DatabaseOpts::new();

    let db = Database::open_file_with_flags(
        io.clone(),
        db_path.to_str().unwrap(),
        OpenFlags::default(),
        opts,
        None,
        Arc::new(SqliteDialect),
    )
    .expect("Failed to open MVCC database with limbo");

    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    let result = conn
        .pragma_query("journal_mode")
        .expect("PRAGMA journal_mode update should not fail");

    assert!(!result.is_empty(), "PRAGMA should return a result");
    let mode = result[0][0].to_string();
    assert_eq!(
        mode, "mvcc",
        "Journal mode should be wal after PRAGMA, got {mode}"
    );

    // Switch to WAL mode via PRAGMA
    let result = conn
        .pragma_update("journal_mode", "'wal'")
        .expect("PRAGMA journal_mode update should not fail");

    // Verify the journal mode was set
    assert!(!result.is_empty(), "PRAGMA should return a result");
    let mode = result[0][0].to_string();
    assert_eq!(
        mode, "wal",
        "Journal mode should be wal after PRAGMA, got {mode}"
    );

    // Verify we can still query data (both original and MVCC data)
    let rows: Vec<(String,)> = conn.exec_rows("SELECT val FROM t ORDER BY val");

    dbg!(&rows);
    assert!(
        rows.contains(&("test".to_string(),)),
        "Should have original test row"
    );
    assert!(
        rows.contains(&("mvcc_data".to_string(),)),
        "Should have mvcc_data row"
    );

    drop(conn);
    drop(db);

    // Verify header is now WAL (version 2)
    assert_that!(read_header_versions(&db_path)).is_equal_to((2, 2));
}

/// Test switching modes multiple times: WAL -> MVCC -> WAL -> MVCC
/// This ensures mode switching is robust and doesn't corrupt data
#[test]
fn test_pragma_journal_mode_multiple_switches() {
    let tmp_dir = TempDir::new().unwrap();
    let db_path = tmp_dir.path().join("test.db");

    // Create a WAL mode database
    create_wal_db(&db_path);

    let io = std::sync::Arc::new(turso_core::PlatformIO::new().unwrap());
    let opts = DatabaseOpts::new();

    let db = Database::open_file_with_flags(
        io.clone(),
        db_path.to_str().unwrap(),
        OpenFlags::default(),
        opts,
        None,
        Arc::new(SqliteDialect),
    )
    .expect("Failed to open database");

    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    // Switch to MVCC
    let result = conn
        .pragma_update("journal_mode", "'mvcc'")
        .expect("Switch to MVCC should work");
    assert_eq!(result[0][0].to_string(), "mvcc");

    // Verify header is MVCC (version 255)
    assert_that!(read_header_versions(&db_path)).is_equal_to((255, 255));

    // Insert data in MVCC mode
    conn.execute("INSERT INTO t (val) VALUES ('after_mvcc_switch')")
        .expect("INSERT should work");

    // Switch back to WAL
    let result = conn
        .pragma_update("journal_mode", "'wal'")
        .expect("Switch to WAL should work");
    assert_eq!(result[0][0].to_string(), "wal");

    // Verify header is MVCC (version 255)
    assert_that!(read_header_versions(&db_path)).is_equal_to((2, 2));

    // Insert data in WAL mode
    conn.execute("INSERT INTO t (val) VALUES ('after_wal_switch')")
        .expect("INSERT should work");

    // Switch to MVCC again
    let result = conn
        .pragma_update("journal_mode", "'mvcc'")
        .expect("Switch to MVCC again should work");
    assert_eq!(result[0][0].to_string(), "mvcc");

    assert_that!(read_header_versions(&db_path)).is_equal_to((255, 255));

    // Insert data in MVCC mode
    conn.execute("INSERT INTO t (val) VALUES ('after_second_mvcc_switch')")
        .expect("INSERT should work");

    // Verify all data is present
    let mut stmt = conn.prepare("SELECT val FROM t ORDER BY val").unwrap();
    let mut rows = Vec::new();
    stmt.run_with_row_callback(|row| {
        let val: String = row.get::<String>(0).unwrap();
        rows.push(val);
        Ok(())
    })
    .unwrap();

    assert!(
        rows.contains(&"test".to_string()),
        "Should have original row"
    );
    assert!(
        rows.contains(&"after_mvcc_switch".to_string()),
        "Should have after_mvcc_switch row"
    );
    assert!(
        rows.contains(&"after_wal_switch".to_string()),
        "Should have after_wal_switch row"
    );
    assert!(
        rows.contains(&"after_second_mvcc_switch".to_string()),
        "Should have after_second_mvcc_switch row"
    );

    drop(conn);
    drop(db);

    // Verify final header is MVCC (version 255)
    assert_that!(read_header_versions(&db_path)).is_equal_to((255, 255));
}

/// Test that PRAGMA journal_mode query returns the current mode correctly
#[test]
fn test_pragma_journal_mode_query() {
    let tmp_dir = TempDir::new().unwrap();
    let db_path = tmp_dir.path().join("test.db");

    // Create a WAL mode database
    create_wal_db(&db_path);

    let io = std::sync::Arc::new(turso_core::PlatformIO::new().unwrap());
    let opts = DatabaseOpts::new();

    let db = Database::open_file_with_flags(
        io.clone(),
        db_path.to_str().unwrap(),
        OpenFlags::default(),
        opts,
        None,
        Arc::new(SqliteDialect),
    )
    .expect("Failed to open database");

    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    // Query current journal mode (should be WAL)
    if let Some(mut stmt) = conn.query("PRAGMA journal_mode").unwrap() {
        stmt.run_with_row_callback(|row| {
            let mode: String = row.get::<String>(0).unwrap();
            assert_eq!(mode, "wal", "Initial mode should be WAL, got {mode}");
            Ok(())
        })
        .unwrap();
    }

    drop(conn);
    drop(db);

    // Now open and switch to MVCC via PRAGMA, then verify query returns mvcc
    let opts = DatabaseOpts::new();

    let db = Database::open_file_with_flags(
        io.clone(),
        db_path.to_str().unwrap(),
        OpenFlags::default(),
        opts,
        None,
        Arc::new(SqliteDialect),
    )
    .expect("Failed to open database");

    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    // Switch to MVCC mode via PRAGMA
    conn.pragma_update("journal_mode", "'mvcc'")
        .expect("PRAGMA journal_mode = 'mvcc' should work");

    // Query current journal mode (should be mvcc after switching)
    if let Some(mut stmt) = conn.query("PRAGMA journal_mode").unwrap() {
        stmt.run_with_row_callback(|row| {
            let mode: String = row.get::<String>(0).unwrap();
            assert_eq!(
                mode, "mvcc",
                "Mode should be mvcc after PRAGMA switch, got {mode}"
            );
            Ok(())
        })
        .unwrap();
    }

    drop(conn);
    drop(db);
}

/// Test that data inserted after mode switch persists after reopening
#[test]
fn test_pragma_journal_mode_data_persistence_after_switch() {
    let tmp_dir = TempDir::new().unwrap();
    let db_path = tmp_dir.path().join("test.db");

    // Create a WAL mode database
    create_wal_db(&db_path);

    // Open and switch to MVCC, insert data
    {
        let io = std::sync::Arc::new(turso_core::PlatformIO::new().unwrap());
        let opts = DatabaseOpts::new();

        let db = Database::open_file_with_flags(
            io.clone(),
            db_path.to_str().unwrap(),
            OpenFlags::default(),
            opts,
            None,
            Arc::new(SqliteDialect),
        )
        .expect("Failed to open database");

        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();

        // Switch to MVCC
        conn.pragma_update("journal_mode", "'mvcc'")
            .expect("Switch to MVCC should work");

        // Insert data after switch
        conn.execute("INSERT INTO t (val) VALUES ('persisted_data')")
            .expect("INSERT should work");

        drop(conn);
        drop(db);
    }

    // Reopen and verify data persisted
    {
        let io = std::sync::Arc::new(turso_core::PlatformIO::new().unwrap());
        let opts = DatabaseOpts::new();

        let db = Database::open_file_with_flags(
            io.clone(),
            db_path.to_str().unwrap(),
            OpenFlags::default(),
            opts,
            None,
            Arc::new(SqliteDialect),
        )
        .expect("Failed to reopen database");

        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();

        // Verify data persisted
        let mut stmt = conn
            .prepare("SELECT val FROM t WHERE val = 'persisted_data'")
            .unwrap();
        let mut found = false;
        stmt.run_with_row_callback(|_| {
            found = true;
            Ok(())
        })
        .unwrap();
        assert!(found, "Data inserted after mode switch should persist");

        drop(conn);
        drop(db);
    }
}

/// Regression for #9504: after switching an existing database with an
/// AUTOINCREMENT table to MVCC, the sequence must continue instead of reusing
/// id 1 and replacing that row, both right after the switch and after a reopen.
/// Reopening without writes must not write to the log.
#[test]
fn test_autoincrement_continues_after_switch_to_mvcc_and_reopen() {
    let tmp_dir = TempDir::new().unwrap();
    let db_path = tmp_dir.path().join("test.db");
    let posts = |conn: &Arc<turso_core::Connection>| -> Vec<(i64, String)> {
        conn.exec_rows("SELECT id, title FROM posts ORDER BY id")
    };
    let row = |id: i64, title: &str| (id, title.to_string());

    {
        let db = open_db(&db_path);
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute("CREATE TABLE posts (id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT)")
            .unwrap();
        conn.execute("INSERT INTO posts (title) VALUES ('a'), ('b')")
            .unwrap();
    }
    {
        let db = open_db(&db_path);
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.pragma_update("journal_mode", "'mvcc'").unwrap();
        let other_conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        other_conn
            .execute("INSERT INTO posts (title) VALUES ('c')")
            .unwrap();
        assert_eq!(
            posts(&other_conn),
            vec![row(1, "a"), row(2, "b"), row(3, "c")]
        );
    }
    let log_path = tmp_dir.path().join("test.db-log");
    let log_size = || std::fs::metadata(&log_path).unwrap().len();
    let log_size_before_reopen = log_size();
    for _ in 0..2 {
        let db = open_db(&db_path);
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        assert_eq!(posts(&conn).len(), 3);
    }
    assert_eq!(log_size(), log_size_before_reopen);
    {
        let db = Database::open_file_with_flags(
            Arc::new(turso_core::PlatformIO::new().unwrap()),
            db_path.to_str().unwrap(),
            OpenFlags::ReadOnly,
            DatabaseOpts::new(),
            None,
            Arc::new(SqliteDialect),
        )
        .expect("a read-only open must not need to write");
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        assert_eq!(posts(&conn).len(), 3);
    }
    {
        let db = open_db(&db_path);
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute("INSERT INTO posts (title) VALUES ('d')")
            .unwrap();
        assert_eq!(
            posts(&conn),
            vec![row(1, "a"), row(2, "b"), row(3, "c"), row(4, "d")]
        );
        let sequence: Vec<(String, i64)> = conn.exec_rows("SELECT name, seq FROM sqlite_sequence");
        assert_eq!(sequence, vec![("posts".to_string(), 4)]);
    }
}

/// A database switched to MVCC by a build that did not sync the
/// AUTOINCREMENT watermarks gets them synced and committed on the next open.
#[test]
fn test_autoincrement_watermark_is_committed_when_opening_mvcc_database() {
    let tmp_dir = TempDir::new().unwrap();
    let db_path = tmp_dir.path().join("test.db");
    {
        let db = open_db(&db_path);
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute("CREATE TABLE posts (id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT)")
            .unwrap();
        conn.execute("INSERT INTO posts (title) VALUES ('a'), ('b')")
            .unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    }
    mark_header_as_mvcc(&db_path);
    {
        let db = open_db(&db_path);
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let rows: Vec<(i64,)> = conn.exec_rows("SELECT count(*) FROM posts");
        assert_eq!(rows, vec![(2,)]);
    }
    let db = open_db(&db_path);
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("INSERT INTO posts (title) VALUES ('c')")
        .unwrap();
    let rows: Vec<(i64, String)> = conn.exec_rows("SELECT id, title FROM posts ORDER BY id");
    assert_eq!(
        rows,
        vec![
            (1, "a".to_string()),
            (2, "b".to_string()),
            (3, "c".to_string())
        ]
    );
}

/// Set the header's read and write versions to 255 (MVCC), as a build that
/// switched to MVCC without syncing the AUTOINCREMENT watermarks left them.
/// With the `checksum` feature, page 1 ends in an 8-byte checksum of the rest
/// of the page, so it is written again for the changed header.
fn mark_header_as_mvcc(db_path: &Path) {
    let mut bytes = std::fs::read(db_path).unwrap();
    bytes[18] = 255;
    bytes[19] = 255;
    #[cfg(feature = "checksum")]
    {
        const PAGE_SIZE: usize = 4096;
        const CHECKSUM_SIZE: usize = 8;
        let checksum = twox_hash::XxHash3_64::oneshot(&bytes[..PAGE_SIZE - CHECKSUM_SIZE]);
        bytes[PAGE_SIZE - CHECKSUM_SIZE..PAGE_SIZE].copy_from_slice(&checksum.to_le_bytes());
    }
    std::fs::write(db_path, bytes).unwrap();
}

/// Switching to MVCC inside a transaction is refused, as in SQLite. Before,
/// the switch ran, and after COMMIT or ROLLBACK the database could not be
/// opened again ("Missing MVCC metadata table while logical log state exists").
#[test]
fn test_switch_to_mvcc_inside_transaction_is_rejected() {
    let tmp_dir = TempDir::new().unwrap();
    let db_path = tmp_dir.path().join("test.db");
    {
        let db = open_db(&db_path);
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute("CREATE TABLE posts (id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT)")
            .unwrap();
        conn.execute("INSERT INTO posts (title) VALUES ('a')")
            .unwrap();
        conn.execute("BEGIN").unwrap();
        let result = conn.pragma_update("journal_mode", "'mvcc'");
        assert!(
            matches!(result, Err(turso_core::LimboError::TxError(_))),
            "got: {result:?}"
        );
        conn.execute("COMMIT").unwrap();
    }
    let db = open_db(&db_path);
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let rows: Vec<(i64, String)> = conn.exec_rows("SELECT id, title FROM posts");
    assert_eq!(rows, vec![(1, "a".to_string())]);
}

fn open_db(db_path: &Path) -> Arc<Database> {
    let io = Arc::new(turso_core::PlatformIO::new().unwrap());
    Database::open_file_with_flags(
        io,
        db_path.to_str().unwrap(),
        OpenFlags::default(),
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )
    .expect("Failed to open database")
}

/// Open database in readonly mode with limbo and check header versions
fn open_with_limbo_readonly_and_check(db_path: &Path, enable_mvcc: bool) -> (u8, u8) {
    let io = std::sync::Arc::new(turso_core::PlatformIO::new().unwrap());
    let opts = DatabaseOpts::new();

    let db = Database::open_file_with_flags(
        io.clone(),
        db_path.to_str().unwrap(),
        OpenFlags::ReadOnly,
        opts,
        None,
        Arc::new(SqliteDialect),
    )
    .expect("Failed to open database with limbo in readonly mode");

    // Connect to ensure initialization is complete
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    // Try to enable MVCC if requested (will fail in readonly mode, which is expected)
    if enable_mvcc {
        let _ = conn.pragma_update("journal_mode", "'mvcc'");
    }

    // Do a simple query to ensure everything is initialized
    if let Some(mut stmt) = conn.query("SELECT 1").unwrap() {
        stmt.run_with_row_callback(|_| Ok(())).unwrap();
    }

    // Drop connection and database
    drop(conn);
    drop(db);

    // Read header versions after limbo has closed
    read_header_versions(db_path)
}

/// Test that readonly database cannot modify header when opening a Legacy mode database
#[test]
fn test_readonly_legacy_db_header_not_modified() {
    let tmp_dir = TempDir::new().unwrap();
    let db_path = tmp_dir.path().join("test.db");

    // Create a Legacy mode database
    create_legacy_db(&db_path);

    // Get the original header versions
    let (orig_write_ver, orig_read_ver) = read_header_versions(&db_path);
    assert_eq!(orig_write_ver, 1, "Original should be Legacy mode");
    assert_eq!(orig_read_ver, 1, "Original should be Legacy mode");

    // Open with limbo in readonly mode (without MVCC)
    let (write_ver, read_ver) = open_with_limbo_readonly_and_check(&db_path, false);

    // Header should NOT be modified - should still be Legacy mode
    assert_eq!(
        write_ver, 1,
        "Readonly DB should NOT convert Legacy to WAL (write_version should stay 1), got {write_ver}"
    );
    assert_eq!(
        read_ver, 1,
        "Readonly DB should NOT convert Legacy to WAL (read_version should stay 1), got {read_ver}"
    );
}

/// Test that readonly database cannot modify header when MVCC is requested
#[test]
fn test_readonly_legacy_db_with_mvcc_header_not_modified() {
    let tmp_dir = TempDir::new().unwrap();
    let db_path = tmp_dir.path().join("test.db");

    // Create a Legacy mode database
    create_legacy_db(&db_path);

    // Get the original header versions
    let (orig_write_ver, orig_read_ver) = read_header_versions(&db_path);
    assert_eq!(orig_write_ver, 1, "Original should be Legacy mode");
    assert_eq!(orig_read_ver, 1, "Original should be Legacy mode");

    // Open with limbo in readonly mode with MVCC enabled
    let (write_ver, read_ver) = open_with_limbo_readonly_and_check(&db_path, true);

    // Header should NOT be modified - should still be Legacy mode
    // even though MVCC was requested
    assert_eq!(
        write_ver, 1,
        "Readonly DB should NOT convert Legacy to MVCC (write_version should stay 1), got {write_ver}"
    );
    assert_eq!(
        read_ver, 1,
        "Readonly DB should NOT convert Legacy to MVCC (read_version should stay 1), got {read_ver}"
    );
}

/// Test that readonly WAL database cannot be converted to MVCC
#[test]
fn test_readonly_wal_db_with_mvcc_header_not_modified() {
    let tmp_dir = TempDir::new().unwrap();
    let db_path = tmp_dir.path().join("test.db");

    // Create a WAL mode database
    create_wal_db(&db_path);

    // Get the original header versions
    let (orig_write_ver, orig_read_ver) = read_header_versions(&db_path);
    assert_eq!(orig_write_ver, 2, "Original should be WAL mode");
    assert_eq!(orig_read_ver, 2, "Original should be WAL mode");

    // Open with limbo in readonly mode with MVCC enabled
    let (write_ver, read_ver) = open_with_limbo_readonly_and_check(&db_path, true);

    // Header should NOT be modified - should still be WAL mode
    // even though MVCC was requested
    assert_eq!(
        write_ver, 2,
        "Readonly DB should NOT convert WAL to MVCC (write_version should stay 2), got {write_ver}"
    );
    assert_eq!(
        read_ver, 2,
        "Readonly DB should NOT convert WAL to MVCC (read_version should stay 2), got {read_ver}"
    );
}

/// Test that PRAGMA journal_mode cannot change mode on readonly database
#[test]
fn test_readonly_pragma_journal_mode_cannot_change() {
    let tmp_dir = TempDir::new().unwrap();
    let db_path = tmp_dir.path().join("test.db");

    // Create a WAL mode database
    create_wal_db(&db_path);

    let io = std::sync::Arc::new(turso_core::PlatformIO::new().unwrap());
    let opts = DatabaseOpts::new();

    let db = Database::open_file_with_flags(
        io.clone(),
        db_path.to_str().unwrap(),
        OpenFlags::ReadOnly,
        opts,
        None,
        Arc::new(SqliteDialect),
    )
    .expect("Failed to open database in readonly mode");

    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    // Try to switch to MVCC mode via PRAGMA - this should return an error
    // because we cannot change mode on readonly databases
    let result = conn.pragma_update("journal_mode", "'mvcc'");

    // The result should be a ReadOnly error
    assert!(
        matches!(result, Err(turso_core::LimboError::ReadOnly)),
        "PRAGMA journal_mode should return ReadOnly error on readonly database, got: {result:?}"
    );

    drop(conn);
    drop(db);

    // Verify header was NOT modified
    assert_that!(read_header_versions(&db_path)).is_equal_to((2, 2));
}

/// Test that readonly MVCC database can still be opened and read
#[test]
fn test_readonly_mvcc_db_can_be_read() {
    let tmp_dir = TempDir::new().unwrap();
    let db_path = tmp_dir.path().join("test.db");

    // Create a WAL mode database and convert to MVCC
    create_wal_db(&db_path);

    // First, convert to MVCC by opening in read-write mode and using PRAGMA
    {
        let io = std::sync::Arc::new(turso_core::PlatformIO::new().unwrap());
        let opts = DatabaseOpts::new();

        let db = Database::open_file_with_flags(
            io.clone(),
            db_path.to_str().unwrap(),
            OpenFlags::default(),
            opts,
            None,
            Arc::new(SqliteDialect),
        )
        .expect("Failed to open database");

        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();

        // Switch to MVCC mode via PRAGMA
        conn.pragma_update("journal_mode", "'mvcc'")
            .expect("PRAGMA journal_mode = 'mvcc' should work");

        // Insert some data in MVCC mode
        conn.execute("INSERT INTO t (val) VALUES ('mvcc_readonly_test')")
            .expect("INSERT should work in MVCC mode");

        drop(conn);
        drop(db);
    }

    // Verify it's now MVCC mode
    assert_that!(read_header_versions(&db_path)).is_equal_to((255, 255));

    // Now open in readonly mode - this should work and we should be able to read data
    let io = std::sync::Arc::new(turso_core::PlatformIO::new().unwrap());
    let opts = DatabaseOpts::new();

    let db = Database::open_file_with_flags(
        io.clone(),
        db_path.to_str().unwrap(),
        OpenFlags::ReadOnly,
        opts,
        None,
        Arc::new(SqliteDialect),
    )
    .expect("Failed to open MVCC database in readonly mode");

    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    // Verify we can read data
    let mut stmt = conn
        .prepare("SELECT val FROM t WHERE val = 'mvcc_readonly_test'")
        .unwrap();
    let mut found = false;
    stmt.run_with_row_callback(|_| {
        found = true;
        Ok(())
    })
    .unwrap();
    assert!(found, "Should be able to read MVCC data in readonly mode");

    drop(conn);
    drop(db);

    // Verify header was NOT modified
    assert_that!(read_header_versions(&db_path)).is_equal_to((255, 255));
}

/// Regression test for #12899: readonly open of an MVCC database must succeed
/// without panicking when the `-wal` file is missing, across both checkpointed
/// B-tree rows and logical-log overlays, as well as attached readonly reads
/// inside an exclusive main transaction.
#[test]
fn test_readonly_mvcc_db_can_be_read_when_wal_missing() {
    let tmp_dir = TempDir::new().unwrap();
    let db_path = tmp_dir.path().join("app.db");
    let wal_path = tmp_dir.path().join("app.db-wal");

    {
        let io = std::sync::Arc::new(turso_core::PlatformIO::new().unwrap());
        let db = Database::open_file_with_flags(
            io,
            db_path.to_str().unwrap(),
            OpenFlags::default(),
            DatabaseOpts::new(),
            None,
            Arc::new(SqliteDialect),
        )
        .expect("Failed to create database");

        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.pragma_update("journal_mode", "'mvcc'")
            .expect("PRAGMA journal_mode = 'mvcc' should work");
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')")
            .unwrap();
        // Checkpoint base rows into the B-tree, then layer log-only overlay mutations.
        conn.checkpoint(turso_core::CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })
        .unwrap();
        conn.execute("UPDATE t SET val = 'b2' WHERE id = 2")
            .unwrap();
        conn.execute("DELETE FROM t WHERE id = 3").unwrap();
        conn.execute("INSERT INTO t VALUES (4, 'd')").unwrap();
    }

    if wal_path.exists() {
        std::fs::remove_file(&wal_path).unwrap();
    }
    assert!(!wal_path.exists(), "-wal file should be removed");

    // 1. Direct readonly open (blocking checkpoint mode): reads merged B-tree + log rows
    //    and rejects Connection::checkpoint without panicking.
    {
        let io = std::sync::Arc::new(turso_core::PlatformIO::new().unwrap());
        let db = Database::open_file_with_flags(
            io,
            db_path.to_str().unwrap(),
            OpenFlags::ReadOnly,
            DatabaseOpts::new(),
            None,
            Arc::new(SqliteDialect),
        )
        .expect("Failed to open MVCC database readonly without -wal");

        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();

        let rows: Vec<(i64, String)> = conn.exec_rows("SELECT id, val FROM t ORDER BY id");
        assert_eq!(
            rows,
            vec![
                (1, "a".to_string()),
                (2, "b2".to_string()),
                (4, "d".to_string()),
            ]
        );

        assert!(matches!(
            conn.execute("INSERT INTO t VALUES (5, 'e')"),
            Err(turso_core::LimboError::ReadOnly)
        ));
        assert!(matches!(
            conn.checkpoint(turso_core::CheckpointMode::Truncate {
                upper_bound_inclusive: None,
            }),
            Err(turso_core::LimboError::ReadOnly)
        ));
    }

    // 2. Readonly open with passive checkpoint enabled also rejects Connection::checkpoint cleanly.
    {
        let io = std::sync::Arc::new(turso_core::PlatformIO::new().unwrap());
        let db = Database::open_file_with_flags(
            io,
            db_path.to_str().unwrap(),
            OpenFlags::ReadOnly,
            DatabaseOpts::new().with_experimental_mvcc_passive_checkpoint(true),
            None,
            Arc::new(SqliteDialect),
        )
        .expect("Failed to open passive MVCC database readonly without -wal");

        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        assert!(matches!(
            conn.checkpoint(turso_core::CheckpointMode::Passive {
                upper_bound_inclusive: None,
            }),
            Err(turso_core::LimboError::ReadOnly)
        ));
    }

    // 3. Writable MVCC main DB attaching the WAL-less readonly MVCC DB under BEGIN IMMEDIATE
    //    exercises `begin_exclusive_tx_with_checkpoint_read_guard` on the attached DB.
    {
        let main_path = tmp_dir.path().join("main.db");
        let io = std::sync::Arc::new(turso_core::PlatformIO::new().unwrap());
        let db = Database::open_file_with_flags(
            io,
            main_path.to_str().unwrap(),
            OpenFlags::default(),
            DatabaseOpts::new().with_attach(true),
            None,
            Arc::new(SqliteDialect),
        )
        .expect("Failed to create writable main database");

        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.pragma_update("journal_mode", "'mvcc'")
            .expect("PRAGMA journal_mode = 'mvcc' should work");
        conn.execute(&format!(
            "ATTACH 'file:{}?mode=ro' AS aux",
            db_path.display()
        ))
        .unwrap();
        // Normal attached read succeeds without recreating -wal.
        let rows: Vec<(i64, String)> = conn.exec_rows("SELECT id, val FROM aux.t ORDER BY id");
        assert_eq!(
            rows,
            vec![
                (1, "a".to_string()),
                (2, "b2".to_string()),
                (4, "d".to_string()),
            ]
        );

        // Inside a write transaction on main, attached reads inherit Write mode
        // and reach `begin_exclusive_tx_with_checkpoint_read_guard`; this must
        // succeed cleanly without panicking on the missing WAL read mark.
        conn.execute("CREATE TABLE main_t(x)").unwrap();
        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO main_t VALUES (1)").unwrap();
        let rows_in_write_tx: Vec<(i64, String)> =
            conn.exec_rows("SELECT id, val FROM aux.t ORDER BY id");
        assert_eq!(rows_in_write_tx, rows);
        conn.execute("ROLLBACK").unwrap();
    }

    assert!(
        !wal_path.exists(),
        "readonly opens must not recreate the missing -wal file"
    );
}

fn read_text_encoding(db_path: &Path) -> u32 {
    let bytes = std::fs::read(db_path).expect("Failed to read database file");
    assert!(
        bytes.len() >= 60,
        "Database file too small for encoding check"
    );
    // Text encoding is at offset 56, 4-byte big-endian
    u32::from_be_bytes([bytes[56], bytes[57], bytes[58], bytes[59]])
}

fn create_utf16le_db(db_path: &Path) {
    {
        let conn = rusqlite::Connection::open(db_path).unwrap();
        conn.pragma_update(None, "encoding", "UTF-16le").unwrap();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)", ())
            .unwrap();
        conn.execute("INSERT INTO t (val) VALUES ('test')", ())
            .unwrap();
    }

    let encoding = read_text_encoding(db_path);
    assert_eq!(encoding, 2, "Expected UTF-16le encoding=2, got {encoding}");
}

#[test]
fn test_utf16_db_returns_unsupported_encoding_error() {
    let tmp_dir = TempDir::new().unwrap();
    let db_path = tmp_dir.path().join("test.db");

    create_utf16le_db(&db_path);

    let io = std::sync::Arc::new(turso_core::PlatformIO::new().unwrap());
    let opts = DatabaseOpts::new();

    let result = Database::open_file_with_flags(
        io.clone(),
        db_path.to_str().unwrap(),
        OpenFlags::default(),
        opts,
        None,
        Arc::new(SqliteDialect),
    );

    assert!(
        matches!(result, Err(turso_core::LimboError::UnsupportedEncoding(_))),
        "Opening UTF-16 database should return UnsupportedEncoding error, got: {result:?}"
    );

    if let Err(turso_core::LimboError::UnsupportedEncoding(msg)) = result {
        assert!(
            msg.contains("UTF-16le"),
            "Error message should mention UTF-16le encoding, got: {msg}"
        );
    }
}
