//! Integration tests for PRAGMA integrity_check corruption detection.
//!
//! These tests create databases, checkpoint them to disk, manually corrupt records,
//! and verify that integrity_check detects the corruption.
//!
//! NOTE: Corruption tests are disabled when the "checksum" feature is enabled,
//! because checksums will detect byte-level corruption before integrity_check runs.

#[cfg(not(feature = "checksum"))]
use asserting::prelude::*;

#[cfg(not(feature = "checksum"))]
use crate::common::ExecRows;
use crate::common::{page_usage_errors, TempDatabase};
#[cfg(not(feature = "checksum"))]
use std::fs::OpenOptions;
#[cfg(not(feature = "checksum"))]
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::Arc;
use turso_core::{Numeric, Value};

// SQLite treats every NaN encoding in a REAL field as NULL, including index keys.
#[test]
#[cfg(not(feature = "checksum"))]
fn indexed_real_nan_is_null_for_reads_integrity_and_delete() {
    check_indexed_real_nan(false);
}

#[test]
#[cfg(not(feature = "checksum"))]
fn indexed_real_nan_is_null_in_mvcc() {
    check_indexed_real_nan(true);
}

#[cfg(not(feature = "checksum"))]
fn check_indexed_real_nan(mvcc: bool) {
    for bits in [
        0x7ff8_0000_0000_0000u64,
        0xfff8_0000_0000_0001,
        0x7ff0_0000_0000_0001,
    ] {
        for padding in [0, 10000] {
            for update in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("nan.db");
                {
                    let conn = rusqlite::Connection::open(&path).unwrap();
                    conn.execute_batch("CREATE TABLE t(c TEXT, a REAL, b INTEGER); CREATE INDEX t_a ON t(a); CREATE INDEX t_ba ON t(b, a); CREATE INDEX t_ca ON t(c, a);").unwrap();
                    conn.execute("INSERT INTO t VALUES (?1, 1.25, 1)", ["x".repeat(padding)])
                        .unwrap();
                }
                let mut bytes = std::fs::read(&path).unwrap();
                let positions: Vec<_> = bytes
                    .windows(8)
                    .enumerate()
                    .filter_map(|(i, b)| (b == 1.25f64.to_be_bytes()).then_some(i))
                    .collect();
                assert_eq!(positions.len(), 4, "one table field and three index fields");
                for position in positions {
                    bytes[position..position + 8].copy_from_slice(&bits.to_be_bytes());
                }
                std::fs::write(&path, bytes).unwrap();
                let mut db = TempDatabase::new_with_existent(&path);
                let mut conn = db.connect_limbo();
                if mvcc {
                    conn.execute("PRAGMA journal_mode = mvcc").unwrap();
                }
                assert_eq!(run_integrity_check(&conn), "ok");
                for access in [
                    "NOT INDEXED",
                    "INDEXED BY t_a",
                    "INDEXED BY t_ba",
                    "INDEXED BY t_ca",
                ] {
                    let rows = crate::common::limbo_exec_rows(
                        &conn,
                        &format!("SELECT b FROM t {access} WHERE a IS NULL AND b = 1"),
                    );
                    assert_eq!(rows, vec![vec![rusqlite::types::Value::Integer(1)]]);
                }
                if update {
                    conn.execute("UPDATE t SET b = 2 WHERE b = 1").unwrap();
                    assert_indexed_nan_row(&conn, 2);
                    // Reopen before checkpointing to exercise MVCC log replay.
                    drop(conn);
                    drop(db);
                    db = TempDatabase::new_with_existent(&path);
                    conn = db.connect_limbo();
                    assert_indexed_nan_row(&conn, 2);
                    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
                    drop(conn);
                    drop(db);
                    db = TempDatabase::new_with_existent(&path);
                    conn = db.connect_limbo();
                    assert_indexed_nan_row(&conn, 2);
                }
                conn.execute(if update {
                    "DELETE FROM t WHERE b = 2"
                } else {
                    "DELETE FROM t WHERE b = 1"
                })
                .unwrap();
                assert_eq!(run_integrity_check(&conn), "ok");
                assert_eq!(
                    crate::common::limbo_exec_rows(&conn, "SELECT count(*) FROM t"),
                    vec![vec![rusqlite::types::Value::Integer(0)]]
                );
            }
        }
    }
}

#[cfg(not(feature = "checksum"))]
fn assert_indexed_nan_row(conn: &Arc<turso_core::Connection>, b: i64) {
    assert_eq!(run_integrity_check(conn), "ok");
    for access in [
        "NOT INDEXED",
        "INDEXED BY t_a",
        "INDEXED BY t_ba",
        "INDEXED BY t_ca",
    ] {
        assert_eq!(
            crate::common::limbo_exec_rows(
                conn,
                &format!("SELECT b FROM t {access} WHERE a IS NULL AND b = {b}")
            ),
            vec![vec![rusqlite::types::Value::Integer(b)]]
        );
    }
}

// A NaN REAL reads as NULL, but its serial type is still REAL, so SQLite
// reports it in a STRICT column of another type.
#[test]
#[cfg(not(feature = "checksum"))]
fn strict_non_real_column_with_nan_fails_integrity_check() {
    check_strict_nan(false);
}

#[test]
#[cfg(not(feature = "checksum"))]
fn strict_non_real_column_with_nan_fails_integrity_check_in_mvcc() {
    check_strict_nan(true);
}

#[cfg(not(feature = "checksum"))]
fn check_strict_nan(mvcc: bool) {
    // A NOT NULL column reports only the NULL, not also the REAL serial type.
    let expected = "non-INT value in t.i\nnon-TEXT value in t.t\nnon-BLOB value in t.b\n\
                    NULL value in t.ni\nNULL value in t.nt\nNULL value in t.nb\n\
                    NULL value in t.nr";
    for bits in [
        0x7ff8_0000_0000_0000u64,
        0xfff8_0000_0000_0001,
        0x7ff8_0054_5552_534f,
    ] {
        for padding in [0, 10000] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("nan.db");
            {
                let conn = rusqlite::Connection::open(&path).unwrap();
                conn.execute_batch(
                    "CREATE TABLE t(i REAL, t REAL, b REAL, r REAL, ni REAL NOT NULL,
                     nt REAL NOT NULL, nb REAL NOT NULL, nr REAL NOT NULL, pad TEXT) STRICT;",
                )
                .unwrap();
                conn.execute(
                    "INSERT INTO t VALUES (1.25, 1.25, 1.25, 1.25, 1.25, 1.25, 1.25, 1.25, ?1)",
                    ["x".repeat(padding)],
                )
                .unwrap();
                conn.execute_batch(
                    "PRAGMA writable_schema = ON;
                     UPDATE sqlite_schema
                     SET sql = 'CREATE TABLE t(i INT, t TEXT, b BLOB, r REAL, ni INT NOT NULL,
                     nt TEXT NOT NULL, nb BLOB NOT NULL, nr REAL NOT NULL, pad TEXT) STRICT'
                     WHERE name = 't';",
                )
                .unwrap();
            }
            let mut bytes = std::fs::read(&path).unwrap();
            let positions: Vec<_> = bytes
                .windows(8)
                .enumerate()
                .filter_map(|(i, b)| (b == 1.25f64.to_be_bytes()).then_some(i))
                .collect();
            assert_eq!(positions.len(), 8);
            for position in positions {
                bytes[position..position + 8].copy_from_slice(&bits.to_be_bytes());
            }
            std::fs::write(&path, bytes).unwrap();

            let sqlite_conn = rusqlite::Connection::open(&path).unwrap();
            for pragma in ["integrity_check", "quick_check"] {
                let mut stmt = sqlite_conn.prepare(&format!("PRAGMA {pragma}")).unwrap();
                let rows: Vec<String> = stmt
                    .query_map([], |row| row.get(0))
                    .unwrap()
                    .map(Result::unwrap)
                    .collect();
                assert_eq!(rows.join("\n"), expected, "sqlite3 {pragma}");
            }
            drop(sqlite_conn);

            let db = TempDatabase::new_with_existent(&path);
            let conn = db.connect_limbo();
            if mvcc {
                conn.execute("PRAGMA journal_mode = mvcc").unwrap();
            }
            assert_eq!(run_integrity_check(&conn), expected);
            assert_eq!(run_quick_check(&conn), expected);
        }
    }
}

#[test]
fn test_integrity_check_strict_stored_types() {
    for (ty, value, expected) in [
        ("INT", "'abc'", "non-INT value in t.b"),
        ("int", "'abc'", "non-INT value in t.b"),
        ("INTEGER", "'123'", "non-INTEGER value in t.b"),
        ("REAL", "'abc'", "non-REAL value in t.b"),
        ("TEXT", "42", "non-TEXT value in t.b"),
        ("BLOB", "'abc'", "non-BLOB value in t.b"),
        ("INT", "1.5", "non-INT value in t.b"),
        ("REAL", "42", "ok"),
        ("ANY", "'abc'", "ok"),
        ("INT", "NULL", "ok"),
        ("INT NOT NULL", "NULL", "NULL value in t.b"),
    ] {
        check_strict_column("CREATE TABLE t(a, b)", ty, value, false, expected);
    }
}

#[test]
fn test_integrity_check_strict_generated_types() {
    for (ty, value, expected) in [
        ("INT", "'abc'", "non-INT value in t.b"),
        ("int", "'abc'", "non-INT value in t.b"),
        ("INT", "'123'", "ok"),
        ("INT NOT NULL", "'abc'", "non-INT value in t.b"),
        ("TEXT", "42", "ok"),
        ("REAL", "42", "ok"),
        ("ANY", "'abc'", "ok"),
        ("INT", "NULL", "ok"),
        ("INT NOT NULL", "NULL", "NULL value in t.b"),
    ] {
        check_strict_column("CREATE TABLE t(a, b AS(a))", ty, value, true, expected);
    }
}

#[test]
fn test_integrity_check_healthy_strict_table() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a ANY, b INT AS(a) NOT NULL, c REAL, d TEXT, e BLOB) STRICT").unwrap();
    conn.execute(
        "INSERT INTO t(a,c,d,e) VALUES ('123', 42, 'text', x'0102'), (456, 1.5, NULL, NULL)",
    )
    .unwrap();
    assert_eq!(run_integrity_check(&conn), "ok");
}

#[test]
fn test_delete_reports_missing_partial_index_entry() {
    // SQLite builds p without row 1 (c0 = 1). Changing p's WHERE afterwards
    // means row 1 should be in p but is not, like a corrupt index. DELETE must
    // report that, as SQLite does, instead of skipping the missing entry.
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("missing_partial_index_entry.db");
    let sqlite_conn = rusqlite::Connection::open(&path).unwrap();
    sqlite_conn
        .execute_batch(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, c0 INT);
             CREATE INDEX p ON t(c0) WHERE c0 > 5;
             INSERT INTO t VALUES (1, 1);
             PRAGMA writable_schema = ON;
             UPDATE sqlite_schema SET sql = 'CREATE INDEX p ON t(c0) WHERE c0 > 0' WHERE name = 'p';",
        )
        .unwrap();
    sqlite_conn.close().unwrap();

    let sqlite_conn = rusqlite::Connection::open(&path).unwrap();
    let sqlite_result = sqlite_conn.execute("DELETE FROM t WHERE id = 1", []);
    assert!(
        matches!(
            sqlite_result,
            Err(rusqlite::Error::SqliteFailure(ref e, _)) if e.code == rusqlite::ErrorCode::DatabaseCorrupt
        ),
        "{sqlite_result:?}"
    );
    drop(sqlite_conn);

    let db = TempDatabase::new_with_existent(&path);
    let conn = db.connect_limbo();
    let result = conn.execute("DELETE FROM t WHERE id = 1");
    assert!(
        matches!(result, Err(turso_core::LimboError::Corrupt(_))),
        "{result:?}"
    );
}

fn check_strict_column(schema: &str, ty: &str, value: &str, generated: bool, expected: &str) {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(schema).unwrap();
    let insert = if generated {
        format!("INSERT INTO t(a) VALUES ({value})")
    } else {
        format!("INSERT INTO t VALUES (NULL, {value})")
    };
    conn.execute(&insert).unwrap();
    let generated_sql = if generated { " AS(a)" } else { "" };
    let update_schema = format!(
        "UPDATE sqlite_schema SET sql = 'CREATE TABLE t(a ANY, b {ty}{generated_sql}) STRICT' WHERE name = 't'"
    );
    // Turso has no writable_schema pragma. Use the same schema-write bypass as
    // VACUUM during prepare, then execute normally so the write is committed.
    conn.start_nested();
    let stmt = conn.prepare(&update_schema);
    conn.end_nested();
    stmt.unwrap().run_ignore_rows().unwrap();
    checkpoint_database(&conn);
    let path = db.path.clone();
    drop(conn);
    drop(db);

    let reopened = TempDatabase::new_with_existent(&path);
    let conn = reopened.connect_limbo();
    assert_eq!(run_integrity_check(&conn), expected, "{ty}, {value}");
    assert_eq!(run_quick_check(&conn), expected, "{ty}, {value}");

    let sqlite_dir = tempfile::TempDir::new().unwrap();
    let sqlite_path = sqlite_dir.path().join("strict_column.db");
    let sqlite_conn = rusqlite::Connection::open(&sqlite_path).unwrap();
    sqlite_conn.execute_batch(schema).unwrap();
    sqlite_conn.execute_batch(&insert).unwrap();
    sqlite_conn
        .execute_batch("PRAGMA writable_schema = ON")
        .unwrap();
    sqlite_conn.execute_batch(&update_schema).unwrap();
    sqlite_conn.close().unwrap();

    let sqlite_conn = rusqlite::Connection::open(&sqlite_path).unwrap();
    for pragma in ["integrity_check", "quick_check"] {
        let mut stmt = sqlite_conn.prepare(&format!("PRAGMA {pragma}")).unwrap();
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(rows.join("\n"), expected, "SQLite {pragma}: {ty}, {value}");
    }
}

/// Default page size
#[cfg(not(feature = "checksum"))]
const PAGE_SIZE: usize = 4096;

/// Helper to run integrity_check and return the result string
fn run_integrity_check(conn: &Arc<turso_core::Connection>) -> String {
    let rows = conn
        .pragma_query("integrity_check")
        .expect("integrity_check should succeed");

    rows.into_iter()
        .filter_map(|row| {
            row.into_iter().next().and_then(|v| {
                if let Value::Text(text) = v {
                    Some(text.as_str().to_string())
                } else {
                    None
                }
            })
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Helper to run quick_check and return the result string
fn run_quick_check(conn: &Arc<turso_core::Connection>) -> String {
    let rows = conn
        .pragma_query("quick_check")
        .expect("quick_check should succeed");

    rows.into_iter()
        .filter_map(|row| {
            row.into_iter().next().and_then(|v| {
                if let Value::Text(text) = v {
                    Some(text.as_str().to_string())
                } else {
                    None
                }
            })
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Helper to checkpoint the database (flush WAL to main db file)
fn checkpoint_database(conn: &Arc<turso_core::Connection>) {
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
}

/// Helper to run integrity_check, catching panics
/// Returns Ok(result_string) or Err(panic_message)
#[cfg(not(feature = "checksum"))]
fn run_integrity_check_catching_panic(
    conn: &Arc<turso_core::Connection>,
) -> Result<String, String> {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        run_integrity_check_or_error(conn)
    }));

    match result {
        Ok(Ok(msg)) => Ok(msg),
        Ok(Err(err_msg)) => Ok(err_msg),
        Err(panic_info) => {
            let panic_msg = panic_info
                .downcast_ref::<&str>()
                .map(|s| s.to_string())
                .or_else(|| panic_info.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "unknown panic".to_string());
            Err(panic_msg)
        }
    }
}

/// Helper that returns Ok(result_string) or Err(error_string) instead of panicking
#[cfg(not(feature = "checksum"))]
fn run_integrity_check_or_error(conn: &Arc<turso_core::Connection>) -> Result<String, String> {
    match conn.pragma_query("integrity_check") {
        Ok(rows) => {
            let msg = rows
                .into_iter()
                .filter_map(|row| {
                    row.into_iter().next().and_then(|v| {
                        if let Value::Text(text) = v {
                            Some(text.as_str().to_string())
                        } else {
                            None
                        }
                    })
                })
                .collect::<Vec<_>>()
                .join("\n");
            Ok(msg)
        }
        Err(e) => Err(format!("{e}")),
    }
}

/// Read a 2-byte big-endian integer from a buffer
#[cfg(not(feature = "checksum"))]
fn read_u16_be(buf: &[u8], offset: usize) -> u16 {
    u16::from_be_bytes([buf[offset], buf[offset + 1]])
}

/// Write a 2-byte big-endian integer to a buffer
#[cfg(not(feature = "checksum"))]
fn write_u16_be(buf: &mut [u8], offset: usize, value: u16) {
    let bytes = value.to_be_bytes();
    buf[offset] = bytes[0];
    buf[offset + 1] = bytes[1];
}

// =============================================================================
// VALID DATABASE TESTS
// =============================================================================

/// Test that integrity_check returns "ok" for a valid database
#[turso_macros::test]
fn test_integrity_check_valid_database(db: TempDatabase) {
    let conn = db.connect_limbo();

    conn.execute("CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT, value INTEGER);")
        .unwrap();
    conn.execute("CREATE INDEX idx_name ON t1(name);").unwrap();
    conn.execute("INSERT INTO t1 VALUES (1, 'alice', 100);")
        .unwrap();
    conn.execute("INSERT INTO t1 VALUES (2, 'bob', 200);")
        .unwrap();
    conn.execute("INSERT INTO t1 VALUES (3, 'charlie', 300);")
        .unwrap();

    checkpoint_database(&conn);

    let result = run_integrity_check(&conn);
    assert_eq!(result, "ok", "Valid database should pass integrity_check");
}

/// Test that quick_check returns "ok" for a valid database
#[turso_macros::test]
fn test_quick_check_valid_database(db: TempDatabase) {
    let conn = db.connect_limbo();

    conn.execute("CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT);")
        .unwrap();
    conn.execute("CREATE INDEX idx_name ON t1(name);").unwrap();
    conn.execute("INSERT INTO t1 VALUES (1, 'test');").unwrap();

    checkpoint_database(&conn);

    let result = run_quick_check(&conn);
    assert_eq!(result, "ok", "Valid database should pass quick_check");
}

/// Test that database with multiple indexes validates correctly
#[turso_macros::test]
fn test_integrity_check_multiple_indexes(db: TempDatabase) {
    let conn = db.connect_limbo();

    conn.execute("CREATE TABLE t1(a INTEGER PRIMARY KEY, b TEXT, c REAL, d BLOB);")
        .unwrap();
    conn.execute("CREATE INDEX idx_b ON t1(b);").unwrap();
    conn.execute("CREATE INDEX idx_c ON t1(c);").unwrap();
    conn.execute("CREATE INDEX idx_bc ON t1(b, c);").unwrap();

    for i in 0..50 {
        conn.execute(format!(
            "INSERT INTO t1 VALUES ({i}, 'text{i}', {i}.5, X'DEADBEEF');",
        ))
        .unwrap();
    }

    checkpoint_database(&conn);

    let result = run_integrity_check(&conn);
    assert_eq!(
        result, "ok",
        "Database with multiple indexes should pass integrity_check"
    );
}

/// Test that integrity_check with max_errors parameter works
#[turso_macros::test]
fn test_integrity_check_max_errors(db: TempDatabase) {
    let conn = db.connect_limbo();

    conn.execute("CREATE TABLE t1(id INTEGER PRIMARY KEY);")
        .unwrap();
    conn.execute("INSERT INTO t1 VALUES (1);").unwrap();

    checkpoint_database(&conn);

    let rows = conn
        .pragma_query("integrity_check(10)")
        .expect("integrity_check(10) should succeed");

    let result: String = rows
        .into_iter()
        .filter_map(|row| {
            row.into_iter().next().and_then(|v| {
                if let Value::Text(text) = v {
                    Some(text.as_str().to_string())
                } else {
                    None
                }
            })
        })
        .collect::<Vec<_>>()
        .join("\n");

    assert_eq!(
        result, "ok",
        "Valid database should pass integrity_check(10)"
    );
}

// =============================================================================
// REGRESSION TESTS
// =============================================================================

/// Regression test for issue #5124:
/// PRAGMA freelist_count must not mark page 1 dirty outside a write transaction.
#[turso_macros::test]
fn test_freelist_count_does_not_dirty_read_txn(db: TempDatabase) {
    {
        let conn = db.connect_limbo();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, data TEXT);")
            .unwrap();
        for i in 0..200 {
            conn.execute(format!(
                "INSERT INTO t VALUES ({i}, '{}');",
                "x".repeat(200)
            ))
            .unwrap();
        }
        checkpoint_database(&conn);
        conn.execute("DELETE FROM t WHERE id > 10;").unwrap();
        checkpoint_database(&conn);
    }

    let db = TempDatabase::new_with_existent(&db.path);
    let conn = db.connect_limbo();

    let rows = conn.pragma_query("freelist_count").unwrap();
    let count = match rows.as_slice() {
        [row] => match row.as_slice() {
            [Value::Numeric(Numeric::Integer(count))] => *count,
            other => panic!("unexpected freelist_count row: {other:?}"),
        },
        other => panic!("unexpected freelist_count result: {other:?}"),
    };
    assert!(count > 0, "expected freelist_count > 0");

    conn.execute("BEGIN;").unwrap();
    conn.execute("ROLLBACK;").unwrap();
}

// =============================================================================
// ERROR CASE TESTS: CellOutOfRange
// =============================================================================

/// Test detection of CellOutOfRange error
/// Corrupts a cell pointer to point before the content area
#[cfg(not(feature = "checksum"))]
#[turso_macros::test]
fn test_integrity_check_cell_out_of_range(db: TempDatabase) {
    let conn = db.connect_limbo();

    // Create table with enough data to have content in page 2
    conn.execute("CREATE TABLE t1(id INTEGER PRIMARY KEY, data TEXT);")
        .unwrap();
    for i in 0..100 {
        conn.execute(format!(
            "INSERT INTO t1 VALUES ({}, '{}');",
            i,
            "x".repeat(30) // Enough to ensure data is on page 2
        ))
        .unwrap();
    }

    checkpoint_database(&conn);

    let result = run_integrity_check(&conn);
    assert_eq!(result, "ok", "Database should be valid before corruption");

    drop(conn);

    // Read page 2, find the content area start, then set a cell pointer to before it
    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db.path)
            .unwrap();

        let file_size = file.metadata().unwrap().len();
        if file_size < 2 * PAGE_SIZE as u64 {
            panic!("Database should have at least 2 pages");
        }

        // Read page 2 (offset 4096)
        let mut page2 = [0u8; PAGE_SIZE];
        file.seek(SeekFrom::Start(PAGE_SIZE as u64)).unwrap();
        file.read_exact(&mut page2).unwrap();

        // Page 2 header (leaf table page = 0x0d):
        // - byte 0: page type
        // - bytes 1-2: first freeblock
        // - bytes 3-4: cell count
        // - bytes 5-6: cell content start (content area begins here)
        // - byte 7: fragmented bytes
        // - bytes 8+: cell pointer array

        let page_type = page2[0];
        let cell_count = read_u16_be(&page2, 3);
        let content_start = read_u16_be(&page2, 5);

        // Page 2 must be a leaf table page with cells
        assert_eq!(page_type, 0x0d, "Expected leaf table page");
        assert!(cell_count > 0, "Expected at least one cell");
        assert!(content_start > 8, "Expected content area after header");

        // Set first cell pointer to point BEFORE content area (e.g., offset 10)
        // This is invalid because cells must be within content area
        write_u16_be(&mut page2, 8, 10); // Cell pointer at offset 10, before content_start

        // Write corrupted page back
        file.seek(SeekFrom::Start(PAGE_SIZE as u64)).unwrap();
        file.write_all(&page2).unwrap();
        file.sync_all().unwrap();
    }

    let db = TempDatabase::new_with_existent(&db.path);
    let conn = db.connect_limbo();

    assert_that!(run_integrity_check_catching_panic(&conn))
        .ok()
        .contains("out of range");
}

// =============================================================================
// ERROR CASE TESTS: FreelistCountMismatch
// =============================================================================

/// Test detection of FreelistCountMismatch error
/// Creates a database with freelist pages, then corrupts the count
#[cfg(not(feature = "checksum"))]
#[turso_macros::test]
fn test_integrity_check_freelist_count_mismatch(db: TempDatabase) {
    let conn = db.connect_limbo();

    // Create a table with data
    conn.execute("CREATE TABLE t1(id INTEGER PRIMARY KEY, data TEXT);")
        .unwrap();
    for i in 0..100 {
        conn.execute(format!(
            "INSERT INTO t1 VALUES ({}, '{}');",
            i,
            "x".repeat(100)
        ))
        .unwrap();
    }

    checkpoint_database(&conn);

    // Delete rows to create freelist pages
    conn.execute("DELETE FROM t1 WHERE id > 10;").unwrap();

    checkpoint_database(&conn);

    let result = run_integrity_check(&conn);
    assert_eq!(result, "ok", "Database should be valid before corruption");

    drop(conn);

    // Read the current freelist trunk page and count, then corrupt the count
    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db.path)
            .unwrap();

        // Read current freelist trunk page (offset 32-35) and count (offset 36-39)
        let mut header = [0u8; 100];
        file.seek(SeekFrom::Start(0)).unwrap();
        file.read_exact(&mut header).unwrap();

        let freelist_trunk = u32::from_be_bytes([header[32], header[33], header[34], header[35]]);
        let freelist_count = u32::from_be_bytes([header[36], header[37], header[38], header[39]]);

        // We deleted 90 rows, so we must have freelist pages
        assert!(freelist_trunk > 0, "Expected freelist trunk page");
        assert!(freelist_count > 0, "Expected freelist count > 0");

        // Increase the freelist count by 10, creating a mismatch
        let corrupted_count = freelist_count + 10;
        file.seek(SeekFrom::Start(36)).unwrap();
        file.write_all(&corrupted_count.to_be_bytes()).unwrap();
        file.sync_all().unwrap();
    }

    let db = TempDatabase::new_with_existent(&db.path);
    let conn = db.connect_limbo();

    assert_that!(run_integrity_check_catching_panic(&conn))
        .ok()
        .contains("Freelist: size is")
        .contains("should be");
}

// =============================================================================
// ERROR CASE TESTS: IndexEntryCountMismatch
// =============================================================================

/// Test detection of IndexEntryCountMismatch error
/// Creates a table with an index, then truncates the index page to have fewer cells
#[cfg(not(feature = "checksum"))]
#[turso_macros::test]
fn test_integrity_check_index_entry_count_mismatch(db: TempDatabase) {
    let conn = db.connect_limbo();

    // Create a table with an index
    conn.execute("CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT);")
        .unwrap();
    conn.execute("CREATE INDEX idx_name ON t1(name);").unwrap();

    // Insert exactly 10 rows
    for i in 0..10 {
        conn.execute(format!("INSERT INTO t1 VALUES ({i}, 'name{i}');"))
            .unwrap();
    }

    checkpoint_database(&conn);

    let result = run_integrity_check(&conn);
    assert_eq!(result, "ok", "Database should be valid before corruption");

    drop(conn);

    // The database structure after checkpoint:
    // - Page 1: sqlite_master (schema)
    // - Page 2: t1 table data
    // - Page 3: idx_name index data
    //
    // To create an index entry count mismatch, we corrupt the index page (page 3)
    // by reducing its cell count in the header. This makes the B-tree cursor
    // count fewer index entries than table rows.
    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db.path)
            .unwrap();

        // Read page 3 (index page, offset 8192)
        let mut page3 = [0u8; PAGE_SIZE];
        file.seek(SeekFrom::Start(2 * PAGE_SIZE as u64)).unwrap();
        file.read_exact(&mut page3).unwrap();

        let page_type = page3[0];
        let cell_count = read_u16_be(&page3, 3);

        // We inserted 10 rows with an index, so page 3 must be a leaf index page with 10 cells
        assert_eq!(page_type, 0x0a, "Expected leaf index page");
        assert_eq!(cell_count, 10, "Expected 10 index entries");

        // Reduce cell count from 10 to 5, creating a mismatch
        write_u16_be(&mut page3, 3, 5);

        file.seek(SeekFrom::Start(2 * PAGE_SIZE as u64)).unwrap();
        file.write_all(&page3).unwrap();
        file.sync_all().unwrap();
    }

    let db = TempDatabase::new_with_existent(&db.path);
    let conn = db.connect_limbo();

    assert_that!(run_integrity_check_catching_panic(&conn))
        .ok()
        .contains("wrong # of entries");
}

// =============================================================================
// ERROR CASE TESTS: NotNullViolation
// =============================================================================

/// Test detection of NotNullViolation error
/// Creates a NOT NULL column, then corrupts a record's serial type to NULL
#[cfg(not(feature = "checksum"))]
#[turso_macros::test]
fn test_integrity_check_not_null_violation(db: TempDatabase) {
    let conn = db.connect_limbo();

    // Create table with NOT NULL constraint
    conn.execute("CREATE TABLE t1(id INTEGER PRIMARY KEY, value INTEGER NOT NULL);")
        .unwrap();
    // Insert a few rows with non-null values
    conn.execute("INSERT INTO t1 VALUES (1, 100);").unwrap();
    conn.execute("INSERT INTO t1 VALUES (2, 200);").unwrap();
    conn.execute("INSERT INTO t1 VALUES (3, 300);").unwrap();

    checkpoint_database(&conn);

    let result = run_integrity_check(&conn);
    assert_eq!(result, "ok", "Database should be valid before corruption");

    drop(conn);

    // To create a NOT NULL violation, we need to change a record's serial type to NULL.
    // SQLite record format:
    // - header_size (varint)
    // - serial types (varints) for each column
    // - column values
    //
    // For (1, 100): header is ~3 bytes, types are [1, 2] (int8, int16)
    // For (2, 200): similar
    // For (3, 300): similar
    //
    // We need to find a cell in page 2 and change the serial type of the second
    // column from a non-zero type to 0 (NULL).
    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db.path)
            .unwrap();

        let file_size = file.metadata().unwrap().len();
        if file_size < 2 * PAGE_SIZE as u64 {
            panic!("Database should have at least 2 pages");
        }

        // Read page 2 (table data)
        let mut page2 = [0u8; PAGE_SIZE];
        file.seek(SeekFrom::Start(PAGE_SIZE as u64)).unwrap();
        file.read_exact(&mut page2).unwrap();

        let page_type = page2[0];
        let cell_count = read_u16_be(&page2, 3);

        // Page 2 must be a leaf table page with cells
        assert_eq!(page_type, 0x0d, "Expected leaf table page");
        assert!(cell_count > 0, "Expected at least one cell");

        // Get first cell pointer
        let cell_ptr = read_u16_be(&page2, 8) as usize;
        assert!(cell_ptr + 5 < PAGE_SIZE, "Cell pointer out of bounds");

        // Cell format for leaf table page:
        // - payload_size (varint)
        // - rowid (varint)
        // - payload (record)
        //
        // Record format:
        // - header_size (varint)
        // - serial_type for col 0 (varint)
        // - serial_type for col 1 (varint)  <-- this is the NOT NULL column
        //
        // For small values:
        // cell_ptr + 0: payload_size varint
        // cell_ptr + 1: rowid varint
        // cell_ptr + 2: header_size varint (value 3 means 3 bytes of header)
        // cell_ptr + 3: type for col0
        // cell_ptr + 4: type for col1 <-- change this to 0
        page2[cell_ptr + 4] = 0; // Set type to NULL

        // Write corrupted page back
        file.seek(SeekFrom::Start(PAGE_SIZE as u64)).unwrap();
        file.write_all(&page2).unwrap();
        file.sync_all().unwrap();
    }

    let db = TempDatabase::new_with_existent(&db.path);
    let conn = db.connect_limbo();

    assert_that!(run_integrity_check_catching_panic(&conn))
        .ok()
        .contains("NULL value");
}

// =============================================================================
// ERROR CASE TESTS: PageReferencedMultipleTimes
// =============================================================================

/// Test detection of PageReferencedMultipleTimes error
/// Creates a B-tree with multiple pages, then corrupts a child pointer to reference
/// an already-referenced page
#[cfg(not(feature = "checksum"))]
#[turso_macros::test]
fn test_integrity_check_page_referenced_multiple_times(db: TempDatabase) {
    let conn = db.connect_limbo();

    // Create enough data to have multiple pages in the B-tree
    conn.execute("CREATE TABLE t1(id INTEGER PRIMARY KEY, data TEXT);")
        .unwrap();

    // Insert enough data to create multiple leaf pages and possibly interior pages
    for i in 0..500 {
        conn.execute(format!(
            "INSERT INTO t1 VALUES ({}, '{}');",
            i,
            "x".repeat(100) // Large enough to fill multiple pages
        ))
        .unwrap();
    }

    checkpoint_database(&conn);

    let result = run_integrity_check(&conn);
    assert_eq!(result, "ok", "Database should be valid before corruption");

    drop(conn);

    // With 500 rows of ~100 bytes each, we should have multiple pages.
    // Find an interior page and modify its rightmost pointer to point to
    // a page that's also referenced by a cell pointer.
    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db.path)
            .unwrap();

        let file_size = file.metadata().unwrap().len();
        let num_pages = file_size as usize / PAGE_SIZE;

        // Find an interior table page (type 0x05)
        let mut found_interior_page = None;
        for page_num in 2..num_pages {
            let page_offset = (page_num - 1) * PAGE_SIZE;
            let mut page = [0u8; PAGE_SIZE];
            file.seek(SeekFrom::Start(page_offset as u64)).unwrap();
            file.read_exact(&mut page).unwrap();

            if page[0] == 0x05 {
                found_interior_page = Some((page_num, page_offset, page));
                break;
            }
        }

        let (page_num, page_offset, mut page) =
            found_interior_page.expect("With 500 rows, should have an interior table page");

        // Interior table page header:
        // type(1) + freeblock(2) + cellcount(2) + contentstart(2) + frag(1) + rightmost(4)
        // Cell pointer array starts at offset 12
        let cell_count = read_u16_be(&page, 3);
        assert!(
            cell_count >= 2,
            "Interior page {page_num} should have at least 2 cells, got {cell_count}"
        );

        // Read first cell pointer
        let first_cell_ptr = read_u16_be(&page, 12) as usize;
        // First 4 bytes of cell is the left child page number
        // Set rightmost pointer (at offset 8) to same value as left_child
        // This creates a duplicate page reference
        page[8] = page[first_cell_ptr];
        page[9] = page[first_cell_ptr + 1];
        page[10] = page[first_cell_ptr + 2];
        page[11] = page[first_cell_ptr + 3];

        file.seek(SeekFrom::Start(page_offset as u64)).unwrap();
        file.write_all(&page).unwrap();
        file.sync_all().unwrap();
    }

    let db = TempDatabase::new_with_existent(&db.path);
    let conn = db.connect_limbo();

    assert_that!(run_integrity_check_catching_panic(&conn))
        .ok()
        .contains("referenced multiple times");
}

// =============================================================================
// ERROR CASE TESTS: CellOverlap
// =============================================================================

/// Test detection of CellOverlap error
/// Corrupts cell pointers to make two cells overlap
#[cfg(not(feature = "checksum"))]
#[turso_macros::test]
fn test_integrity_check_cell_overlap(db: TempDatabase) {
    let conn = db.connect_limbo();

    conn.execute("CREATE TABLE t1(id INTEGER PRIMARY KEY, data TEXT);")
        .unwrap();
    // Insert enough rows to have multiple cells
    for i in 0..20 {
        conn.execute(format!("INSERT INTO t1 VALUES ({i}, 'data_{i}');"))
            .unwrap();
    }

    checkpoint_database(&conn);

    let result = run_integrity_check(&conn);
    assert_eq!(result, "ok", "Database should be valid before corruption");

    drop(conn);

    // To cause cell overlap, we modify a cell pointer to point into another cell's range
    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db.path)
            .unwrap();

        // Read page 2
        let mut page2 = [0u8; PAGE_SIZE];
        file.seek(SeekFrom::Start(PAGE_SIZE as u64)).unwrap();
        file.read_exact(&mut page2).unwrap();

        let page_type = page2[0];
        let cell_count = read_u16_be(&page2, 3);

        // Page 2 must be a leaf table page with at least 2 cells
        assert_eq!(page_type, 0x0d, "Expected leaf table page");
        assert!(cell_count >= 2, "Expected at least two cells");

        // Read first cell pointer
        let cell1_ptr = read_u16_be(&page2, 8);

        // Set second cell pointer to overlap with first cell (first_ptr + 2)
        // This creates an overlap because the second cell now starts inside the first
        let overlapping_ptr = cell1_ptr.saturating_add(2);
        write_u16_be(&mut page2, 10, overlapping_ptr);

        file.seek(SeekFrom::Start(PAGE_SIZE as u64)).unwrap();
        file.write_all(&page2).unwrap();
        file.sync_all().unwrap();
    }

    let db = TempDatabase::new_with_existent(&db.path);
    let conn = db.connect_limbo();

    assert_that!(run_integrity_check_catching_panic(&conn))
        .ok()
        .contains("overlap");
}

// =============================================================================
// ERROR CASE TESTS: UnexpectedFragmentation
// =============================================================================

/// Test detection of UnexpectedFragmentation error
/// Corrupts the fragmented bytes count in the page header to not match actual fragmentation
#[cfg(not(feature = "checksum"))]
#[turso_macros::test]
fn test_integrity_check_unexpected_fragmentation(db: TempDatabase) {
    let conn = db.connect_limbo();

    conn.execute("CREATE TABLE t1(id INTEGER PRIMARY KEY, data TEXT);")
        .unwrap();
    for i in 0..10 {
        conn.execute(format!("INSERT INTO t1 VALUES ({i}, 'data{i}');"))
            .unwrap();
    }

    checkpoint_database(&conn);

    let result = run_integrity_check(&conn);
    assert_eq!(result, "ok", "Database should be valid before corruption");

    drop(conn);

    // Corrupt the fragmented bytes field in page 2's header
    // For leaf pages: offset 7 is the fragmented bytes count (1 byte)
    // Set it to a value that doesn't match the actual fragmentation
    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db.path)
            .unwrap();

        // Read page 2
        let mut page2 = [0u8; PAGE_SIZE];
        file.seek(SeekFrom::Start(PAGE_SIZE as u64)).unwrap();
        file.read_exact(&mut page2).unwrap();

        // Set fragmented bytes to 50 (should be 0 or very small in a fresh page)
        // The integrity check calculates actual fragmentation by coverage analysis
        // and compares it to this header value
        page2[7] = 50;

        file.seek(SeekFrom::Start(PAGE_SIZE as u64)).unwrap();
        file.write_all(&page2).unwrap();
        file.sync_all().unwrap();
    }

    let db = TempDatabase::new_with_existent(&db.path);
    let conn = db.connect_limbo();

    assert_that!(run_integrity_check_catching_panic(&conn))
        .ok()
        .contains("fragmentation");
}

// =============================================================================
// ERROR CASE TESTS: PageNeverUsed
// =============================================================================

/// Test detection of PageNeverUsed error
/// Corrupts the database size in header to claim more pages exist than are referenced
#[cfg(not(feature = "checksum"))]
#[turso_macros::test]
fn test_integrity_check_page_never_used(db: TempDatabase) {
    let conn = db.connect_limbo();

    conn.execute("CREATE TABLE t1(id INTEGER PRIMARY KEY);")
        .unwrap();
    conn.execute("INSERT INTO t1 VALUES (1);").unwrap();

    checkpoint_database(&conn);

    let result = run_integrity_check(&conn);
    assert_eq!(result, "ok", "Database should be valid before corruption");

    drop(conn);

    // Corrupt the database size in header (offset 28-31) to claim more pages exist
    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db.path)
            .unwrap();

        // Set database size to 10 pages when only 2 actually exist
        // This means pages 3-10 are "never used" according to the header
        file.seek(SeekFrom::Start(28)).unwrap();
        file.write_all(&10u32.to_be_bytes()).unwrap();
        file.sync_all().unwrap();
    }

    let db = TempDatabase::new_with_existent(&db.path);
    let conn = db.connect_limbo();

    assert_that!(run_integrity_check_catching_panic(&conn))
        .ok()
        .contains("never used");
}

/// In an auto-vacuum database, only the pointer map pages are exempt from the
/// "never used" check.
#[cfg(not(feature = "checksum"))]
#[test]
fn test_integrity_check_page_never_used_with_autovacuum() {
    for mode in ["FULL", "INCREMENTAL"] {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("test.db");
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch(&format!(
            "PRAGMA auto_vacuum={mode}; CREATE TABLE t(x); INSERT INTO t VALUES (1);"
        ))
        .unwrap();
        drop(conn);

        // Append a page of zeros that nothing uses, and count it in the header.
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let mut header = [0u8; 32];
        file.read_exact(&mut header).unwrap();
        let page_count = u32::from_be_bytes(header[28..32].try_into().unwrap());
        assert_eq!(
            page_count, 3,
            "{mode}: pages 1-3 are schema, pointer map, t"
        );
        file.seek(SeekFrom::Start(28)).unwrap();
        file.write_all(&(page_count + 1).to_be_bytes()).unwrap();
        file.seek(SeekFrom::Start(page_count as u64 * PAGE_SIZE as u64))
            .unwrap();
        file.write_all(&[0u8; PAGE_SIZE]).unwrap();
        file.sync_all().unwrap();
        drop(file);

        let (sqlite, turso) = page_usage_errors(&path);
        assert_eq!(sqlite, vec!["Page 4: never used"], "{mode}");
        assert_eq!(turso, sqlite, "{mode}");
    }
}

/// `PRAGMA integrity_check(t)` checks only the table t and its indexes. As in
/// SQLite, it does not check page usage, because it does not walk the other
/// b-trees, and it walks the freelist only for the schema table.
#[cfg(not(feature = "checksum"))]
#[test]
fn test_integrity_check_of_one_table() {
    for mode in ["NONE", "FULL", "INCREMENTAL"] {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("test.db");
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch(&format!(
            "PRAGMA auto_vacuum={mode};
             CREATE TABLE t1(x); CREATE INDEX i1 ON t1(x);
             CREATE TABLE t2(y); CREATE VIEW v AS SELECT 1;
             INSERT INTO t1 VALUES ('k1'), ('k2'), ('k3'); INSERT INTO t2 VALUES (1);
             CREATE TABLE d(z); DROP TABLE d;"
        ))
        .unwrap();
        let index_root: u64 = conn
            .query_row(
                "SELECT rootpage FROM sqlite_schema WHERE name = 'i1'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        drop(conn);

        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        // Change the key 'k3' of i1 to 'k4', so that row 3 is missing from i1.
        let index_page_offset = (index_root - 1) * PAGE_SIZE as u64;
        let mut index_page = [0u8; PAGE_SIZE];
        file.seek(SeekFrom::Start(index_page_offset)).unwrap();
        file.read_exact(&mut index_page).unwrap();
        let key_offset = index_page
            .windows(2)
            .position(|bytes| bytes == b"k3")
            .unwrap();
        file.seek(SeekFrom::Start(index_page_offset + key_offset as u64))
            .unwrap();
        file.write_all(b"k4").unwrap();
        // Append a page of zeros that nothing uses, and count it in the header.
        // Also add 1 to the freelist count, which only a check of the schema
        // table compares with the freelist.
        let mut header = [0u8; 40];
        file.seek(SeekFrom::Start(0)).unwrap();
        file.read_exact(&mut header).unwrap();
        let page_count = u32::from_be_bytes(header[28..32].try_into().unwrap());
        let freelist_count = u32::from_be_bytes(header[36..40].try_into().unwrap());
        file.seek(SeekFrom::Start(28)).unwrap();
        file.write_all(&(page_count + 1).to_be_bytes()).unwrap();
        file.seek(SeekFrom::Start(36)).unwrap();
        file.write_all(&(freelist_count + 1).to_be_bytes()).unwrap();
        file.seek(SeekFrom::Start(page_count as u64 * PAGE_SIZE as u64))
            .unwrap();
        file.write_all(&[0u8; PAGE_SIZE]).unwrap();
        file.sync_all().unwrap();
        drop(file);

        // The full check is not compared: SQLite can read the root page 0 of
        // the view as its marker of a partial check, and then skip page usage.
        let pragmas = [
            "integrity_check(t1)",
            "quick_check(t1)",
            "integrity_check(t2)",
            "quick_check(t2)",
            "integrity_check('T2')",
            "main.integrity_check(t2)",
            "integrity_check(sqlite_schema)",
            "integrity_check(v)",
        ];
        let sqlite_conn = rusqlite::Connection::open(&path).unwrap();
        let sqlite_rows: Vec<Vec<String>> = pragmas
            .iter()
            .map(|pragma| {
                sqlite_conn
                    .prepare(&format!("PRAGMA {pragma}"))
                    .unwrap()
                    .query_map([], |row| row.get::<_, String>(0))
                    .unwrap()
                    .collect::<rusqlite::Result<_>>()
                    .unwrap()
            })
            .collect();
        drop(sqlite_conn);

        let opts = turso_core::DatabaseOpts::new().with_autovacuum(true);
        let db = TempDatabase::new_with_existent_with_opts(&path, opts);
        let conn = db.connect_limbo();
        for (pragma, sqlite_rows) in pragmas.iter().zip(sqlite_rows) {
            let turso_rows: Vec<String> = conn
                .pragma_query(pragma)
                .unwrap()
                .into_iter()
                .flatten()
                .map(|value| value.to_string())
                .collect();
            assert_eq!(turso_rows, sqlite_rows, "{mode}: PRAGMA {pragma}");
        }
        assert_eq!(
            conn.pragma_query("integrity_check(t2)").unwrap(),
            vec![vec![Value::build_text("ok")]],
            "{mode}"
        );

        let error = conn.pragma_query("integrity_check(i1)").unwrap_err();
        assert!(
            error.to_string().contains("no such table: i1"),
            "{mode}: {error}"
        );
        let error = conn.pragma_query("main.integrity_check(nope)").unwrap_err();
        assert!(
            error.to_string().contains("no such table: main.nope"),
            "{mode}: {error}"
        );
    }
}

/// A b-tree page at a pointer map position is reported. With reserved bytes,
/// the pointer map positions follow the usable size: 4096 - 48 = 4048 bytes hold
/// 809 entries, so the pointer map pages are 2 and 812.
#[cfg(not(feature = "checksum"))]
#[test]
fn test_integrity_check_pointer_map_referenced() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.set_reserved_bytes(48).unwrap();
    conn.execute("CREATE TABLE t(x)").unwrap();
    conn.execute(
        "WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i<900) \
         INSERT INTO t SELECT zeroblob(3900) FROM c",
    )
    .unwrap();
    checkpoint_database(&conn);
    drop(conn);

    // Turn on auto-vacuum in the header (largest root page at offset 52), so the
    // b-tree pages 2 and 812 are now at pointer map positions.
    let mut file = OpenOptions::new().write(true).open(&db.path).unwrap();
    file.seek(SeekFrom::Start(52)).unwrap();
    file.write_all(&2u32.to_be_bytes()).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let (sqlite, turso) = page_usage_errors(&db.path);
    assert_eq!(
        sqlite,
        vec![
            "Page 2: pointer map referenced",
            "Page 812: pointer map referenced"
        ]
    );
    assert_eq!(turso, sqlite);
}

/// Turso places the pointer map pages by the usable size, as SQLite does, so
/// SQLite and Turso find no page in the wrong position.
#[test]
fn test_autovacuum_pointer_map_pages_with_reserved_bytes() {
    let opts = turso_core::DatabaseOpts::new().with_autovacuum(true);
    let db = TempDatabase::builder().with_opts(opts).build();
    let conn = db.connect_limbo();
    conn.set_reserved_bytes(48).unwrap();
    conn.execute("PRAGMA auto_vacuum = FULL").unwrap();
    conn.execute("CREATE TABLE t(x)").unwrap();
    conn.execute(
        "WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i<900) \
         INSERT INTO t SELECT zeroblob(3900) FROM c",
    )
    .unwrap();
    checkpoint_database(&conn);
    drop(conn);

    let (sqlite, turso) = page_usage_errors(&db.path);
    assert_eq!(sqlite, Vec::<String>::new());
    assert_eq!(turso, sqlite);
}

/// When Turso grows a file that SQLite made with reserved bytes, Turso writes the
/// second pointer map page at 812, where SQLite looks for it. Before, Turso wrote
/// it at 822, and SQLite reported "Page 812: pointer map referenced" and
/// "Page 822: never used".
#[cfg(not(feature = "checksum"))]
#[test]
fn test_autovacuum_pointer_map_pages_with_reserved_bytes_in_sqlite_file() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("test.db");
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch("PRAGMA auto_vacuum=FULL; PRAGMA user_version=1;")
        .unwrap();
    drop(conn);

    // Page 1 has no cells yet, so setting the reserved bytes (offset 20) and
    // the start of the cell content area (offset 105) to the usable size
    // gives the file that SQLite makes with SQLITE_FCNTL_RESERVE_BYTES=48.
    let mut file = OpenOptions::new().write(true).open(&path).unwrap();
    file.seek(SeekFrom::Start(20)).unwrap();
    file.write_all(&[48]).unwrap();
    file.seek(SeekFrom::Start(105)).unwrap();
    file.write_all(&(4096u16 - 48).to_be_bytes()).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch("CREATE TABLE t(x);").unwrap();
    drop(conn);

    let opts = turso_core::DatabaseOpts::new().with_autovacuum(true);
    let db = TempDatabase::new_with_existent_with_opts(&path, opts);
    let conn = db.connect_limbo();
    assert_eq!(conn.get_reserved_bytes(), Some(48));
    conn.execute(
        "WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i<900) \
         INSERT INTO t SELECT zeroblob(3900) FROM c",
    )
    .unwrap();
    checkpoint_database(&conn);
    drop(conn);
    drop(db);

    let (sqlite, turso) = page_usage_errors(&path);
    assert_eq!(sqlite, Vec::<String>::new());
    assert_eq!(turso, sqlite);
}

/// As in SQLite, Turso creates the pointer map pages in an INCREMENTAL file too, so
/// no b-tree page is at a pointer map position. 900 pages of 4096 bytes need the
/// second pointer map page, 822.
#[test]
fn test_autovacuum_incremental_pointer_map_pages() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("test.db");
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch("PRAGMA auto_vacuum=INCREMENTAL; CREATE TABLE t(x);")
        .unwrap();
    drop(conn);

    let opts = turso_core::DatabaseOpts::new().with_autovacuum(true);
    let db = TempDatabase::new_with_existent_with_opts(&path, opts);
    let conn = db.connect_limbo();
    conn.execute(
        "WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i<900) \
         INSERT INTO t SELECT zeroblob(3900) FROM c",
    )
    .unwrap();
    checkpoint_database(&conn);
    drop(conn);
    drop(db);

    let (sqlite, turso) = page_usage_errors(&path);
    assert_eq!(sqlite, Vec::<String>::new());
    assert_eq!(turso, sqlite);
}

/// Writes `value` at `offset` in the header of the SQLite database at `path`, and
/// returns what SQLite and Turso report for `PRAGMA integrity_check`.
#[cfg(not(feature = "checksum"))]
fn integrity_check_after_header_write(
    path: &std::path::Path,
    offset: u64,
    value: u32,
) -> (Vec<String>, Vec<String>) {
    integrity_check_after_header_writes(path, &[(offset, value)], "integrity_check")
}

/// Writes each `(offset, value)` as a big-endian u32 into the header, then runs
/// `PRAGMA <pragma>` in SQLite and in Turso and returns both results.
#[cfg(not(feature = "checksum"))]
fn integrity_check_after_header_writes(
    path: &std::path::Path,
    writes: &[(u64, u32)],
    pragma: &str,
) -> (Vec<String>, Vec<String>) {
    let mut file = OpenOptions::new().write(true).open(path).unwrap();
    for (offset, value) in writes {
        file.seek(SeekFrom::Start(*offset)).unwrap();
        file.write_all(&value.to_be_bytes()).unwrap();
    }
    file.sync_all().unwrap();
    drop(file);

    let sqlite_conn = rusqlite::Connection::open(path).unwrap();
    let sqlite_rows = sqlite_conn
        .prepare(&format!("PRAGMA {pragma}"))
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    drop(sqlite_conn);

    let opts = turso_core::DatabaseOpts::new().with_autovacuum(true);
    let db = TempDatabase::new_with_existent_with_opts(path, opts);
    let conn = db.connect_limbo();
    let turso_rows = conn
        .pragma_query(pragma)
        .unwrap()
        .into_iter()
        .flatten()
        .map(|value| value.to_string())
        .collect();
    (sqlite_rows, turso_rows)
}

/// In an auto-vacuum database, the largest root page in the header (offset 52)
/// must be the largest root page of the b-trees.
#[cfg(not(feature = "checksum"))]
#[test]
fn test_integrity_check_largest_root_page_mismatch() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("test.db");
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch("PRAGMA auto_vacuum=FULL; CREATE TABLE t(x); CREATE TABLE u(x);")
        .unwrap();
    drop(conn);

    let (sqlite, turso) = integrity_check_after_header_write(&path, 52, 9);
    assert_eq!(
        sqlite,
        vec!["*** in database main ***\nmax rootpage (4) disagrees with header (9)"]
    );
    assert_eq!(turso, sqlite);
}

/// In a database without auto-vacuum, the incremental-vacuum flag in the header
/// (offset 64) must be zero.
#[cfg(not(feature = "checksum"))]
#[test]
fn test_integrity_check_incremental_vacuum_without_autovacuum() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("test.db");
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch("CREATE TABLE t(x);").unwrap();
    drop(conn);

    let (sqlite, turso) = integrity_check_after_header_write(&path, 64, 1);
    assert_eq!(
        sqlite,
        vec!["*** in database main ***\nincremental_vacuum enabled with a max rootpage of zero"]
    );
    assert_eq!(turso, sqlite);
}

/// A first freelist trunk page in the header (offset 32) past the end of the file
/// is reported as SQLite does, and is not read.
#[cfg(not(feature = "checksum"))]
#[test]
fn test_integrity_check_freelist_trunk_page_past_end_of_file() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("test.db");
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch("CREATE TABLE t(x);").unwrap();
    drop(conn);

    let (sqlite, turso) =
        integrity_check_after_header_writes(&path, &[(32, 100), (36, 1)], "integrity_check");
    assert_eq!(
        sqlite,
        vec!["*** in database main ***\nFreelist: invalid page number 100"]
    );
    assert_eq!(turso, sqlite);
}

/// SQLite walks the freelist before it checks the header fields, so a freelist
/// error comes first, also when the error limit lets only one error through.
#[cfg(not(feature = "checksum"))]
#[test]
fn test_integrity_check_freelist_error_before_header_field_error() {
    // Header offsets: 32 is the first freelist trunk page, 36 is the freelist
    // count and 64 is the incremental-vacuum flag.
    let header_error = "incremental_vacuum enabled with a max rootpage of zero";
    for pragma in ["integrity_check", "integrity_check(1)"] {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("test.db");
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch("CREATE TABLE t(x);").unwrap();
        drop(conn);

        let (sqlite, turso) =
            integrity_check_after_header_writes(&path, &[(36, 3), (64, 1)], pragma);
        let freelist_error = "Freelist: size is 0 but should be 3";
        let expected = if pragma == "integrity_check" {
            format!("*** in database main ***\n{freelist_error}\n{header_error}")
        } else {
            format!("*** in database main ***\n{freelist_error}")
        };
        assert_eq!(sqlite, vec![expected], "{pragma}");
        assert_eq!(turso, sqlite, "{pragma}");
    }

    // The leaf page of table t is the freelist trunk page. Turso words some of
    // the errors differently from SQLite, so only the order is compared.
    for pragma in ["integrity_check", "integrity_check(1)"] {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("test.db");
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch("CREATE TABLE t(x);").unwrap();
        drop(conn);

        let (_, turso) =
            integrity_check_after_header_writes(&path, &[(32, 2), (36, 1), (64, 1)], pragma);
        let lines: Vec<&str> = turso[0].lines().skip(1).collect();
        assert!(lines[0].starts_with("Freelist: "), "{pragma}: {lines:?}");
        if pragma == "integrity_check" {
            let header_idx = lines.iter().position(|line| *line == header_error).unwrap();
            assert!(
                lines[..header_idx]
                    .iter()
                    .all(|line| line.starts_with("Freelist: ")),
                "{lines:?}"
            );
        } else {
            assert_eq!(lines.len(), 1, "{lines:?}");
        }
    }
}

// =============================================================================
// ERROR CASE TESTS: UniqueViolation
// =============================================================================

/// Test detection of UniqueViolation error
/// Creates a UNIQUE index, then corrupts it to have duplicate key entries
#[cfg(not(feature = "checksum"))]
#[turso_macros::test]
fn test_integrity_check_unique_violation(db: TempDatabase) {
    let conn = db.connect_limbo();

    // Create table with UNIQUE constraint on name column
    conn.execute("CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT UNIQUE);")
        .unwrap();

    // Insert rows with unique values - using same length strings for easier corruption
    // We use 3-char strings so the record format is consistent
    conn.execute("INSERT INTO t1 VALUES (1, 'AAA');").unwrap();
    conn.execute("INSERT INTO t1 VALUES (2, 'BBB');").unwrap();
    conn.execute("INSERT INTO t1 VALUES (3, 'CCC');").unwrap();

    checkpoint_database(&conn);

    let result = run_integrity_check(&conn);
    assert_eq!(result, "ok", "Database should be valid before corruption");

    drop(conn);

    // The database structure after checkpoint:
    // - Page 1: sqlite_master (schema)
    // - Page 2: t1 table data
    // - Page 3: sqlite_autoindex_t1_1 index data (UNIQUE index on name)
    //
    // To create a unique violation, we corrupt the index page (page 3)
    // by modifying one of the index entries to have the same key as another.
    // Index entries are: [name_value, rowid]
    // We change 'BBB' to 'AAA' in the second entry, creating a duplicate.
    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db.path)
            .unwrap();

        // Read page 3 (index page, offset 8192)
        let mut page3 = [0u8; PAGE_SIZE];
        file.seek(SeekFrom::Start(2 * PAGE_SIZE as u64)).unwrap();
        file.read_exact(&mut page3).unwrap();

        let page_type = page3[0];
        let cell_count = read_u16_be(&page3, 3);

        // We inserted 3 rows with a UNIQUE index, so page 3 must be a leaf index page with 3 cells
        assert_eq!(page_type, 0x0a, "Expected leaf index page");
        assert_eq!(cell_count, 3, "Expected 3 index entries");

        // Get pointer to second cell (we'll modify it to match first)
        let cell2_ptr = read_u16_be(&page3, 10) as usize;

        // Search for 'BBB' in cell2 and replace with 'AAA' to create a duplicate
        let bbb = b"BBB";
        let aaa = b"AAA";

        let mut found = false;
        for i in cell2_ptr..cell2_ptr + 20 {
            if i + 3 <= PAGE_SIZE && &page3[i..i + 3] == bbb {
                page3[i..i + 3].copy_from_slice(aaa);
                found = true;
                break;
            }
        }
        assert!(found, "Should have found 'BBB' in cell2 to corrupt");

        file.seek(SeekFrom::Start(2 * PAGE_SIZE as u64)).unwrap();
        file.write_all(&page3).unwrap();
        file.sync_all().unwrap();
    }

    let db = TempDatabase::new_with_existent(&db.path);
    let conn = db.connect_limbo();

    assert_that!(run_integrity_check_catching_panic(&conn))
        .ok()
        .contains("non-unique entry");
}

// =============================================================================
// ERROR CASE TESTS: CellOverflowsPage
// =============================================================================

/// Test detection of CellOverflowsPage error
/// Corrupts a cell to extend beyond the page boundary
#[cfg(not(feature = "checksum"))]
#[turso_macros::test]
fn test_integrity_check_cell_overflows_page(db: TempDatabase) {
    let conn = db.connect_limbo();

    conn.execute("CREATE TABLE t1(id INTEGER PRIMARY KEY, data TEXT);")
        .unwrap();
    for i in 0..20 {
        conn.execute(format!("INSERT INTO t1 VALUES ({i}, 'data_{i}');"))
            .unwrap();
    }

    checkpoint_database(&conn);

    let result = run_integrity_check(&conn);
    assert_eq!(result, "ok", "Database should be valid before corruption");

    drop(conn);

    // Corrupt a cell pointer to make the cell extend beyond the page
    // We set a cell pointer near the end of the page with a large payload size
    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db.path)
            .unwrap();

        // Read page 2 (table data)
        let mut page2 = [0u8; PAGE_SIZE];
        file.seek(SeekFrom::Start(PAGE_SIZE as u64)).unwrap();
        file.read_exact(&mut page2).unwrap();

        let page_type = page2[0];
        let cell_count = read_u16_be(&page2, 3);

        // Page 2 must be a leaf table page with cells
        assert_eq!(page_type, 0x0d, "Expected leaf table page");
        assert!(cell_count > 0, "Expected at least one cell");

        // Get first cell pointer
        let cell_ptr = read_u16_be(&page2, 8) as usize;
        assert!(cell_ptr < PAGE_SIZE - 10, "Cell pointer out of bounds");

        // Modify the cell to have a very large payload size that would overflow
        // Cell format: payload_size (varint), rowid (varint), payload
        // A 2-byte varint can encode values up to 16383
        // This creates a cell that claims to extend past the page boundary
        page2[cell_ptr] = 0xFF; // First byte of varint (continuation bit set)
        page2[cell_ptr + 1] = 0x7F; // Large payload size

        file.seek(SeekFrom::Start(PAGE_SIZE as u64)).unwrap();
        file.write_all(&page2).unwrap();
        file.sync_all().unwrap();
    }

    let db = TempDatabase::new_with_existent(&db.path);
    let conn = db.connect_limbo();

    assert_that!(run_integrity_check_catching_panic(&conn))
        .ok()
        .matches("extends out of page|out of range|out of bounds|corrupt");
}

// =============================================================================
// ERROR CASE TESTS: CellPointerOutOfBounds
// =============================================================================

/// Test that corrupt cell pointers pointing beyond the page do not cause a panic.
/// Instead, the error should be returned gracefully as a Corrupt error.
#[cfg(not(feature = "checksum"))]
#[turso_macros::test]
fn test_corrupt_cell_pointer_beyond_page(db: TempDatabase) {
    let conn = db.connect_limbo();

    conn.execute("CREATE TABLE t1(id INTEGER PRIMARY KEY, data TEXT);")
        .unwrap();
    for i in 0..10 {
        conn.execute(format!("INSERT INTO t1 VALUES ({i}, 'data_{i}');"))
            .unwrap();
    }

    checkpoint_database(&conn);

    let result = run_integrity_check(&conn);
    assert_eq!(result, "ok", "Database should be valid before corruption");

    drop(conn);

    // Corrupt a cell pointer to point beyond the page boundary
    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db.path)
            .unwrap();

        let mut page2 = [0u8; PAGE_SIZE];
        file.seek(SeekFrom::Start(PAGE_SIZE as u64)).unwrap();
        file.read_exact(&mut page2).unwrap();

        let page_type = page2[0];
        let cell_count = read_u16_be(&page2, 3);

        assert_eq!(page_type, 0x0d, "Expected leaf table page");
        assert!(cell_count > 0, "Expected at least one cell");

        // Set first cell pointer to point beyond the page (0xFFFF > 4096)
        write_u16_be(&mut page2, 8, 0xFFFF);

        file.seek(SeekFrom::Start(PAGE_SIZE as u64)).unwrap();
        file.write_all(&page2).unwrap();
        file.sync_all().unwrap();
    }

    let db = TempDatabase::new_with_existent(&db.path);
    let conn = db.connect_limbo();

    assert_that!(run_integrity_check_catching_panic(&conn))
        .ok()
        .is_not_equal_to("ok");
}

/// Test that corrupt cell pointers on interior pages do not cause a panic.
#[cfg(not(feature = "checksum"))]
#[turso_macros::test]
fn test_corrupt_cell_pointer_interior_page(db: TempDatabase) {
    let conn = db.connect_limbo();

    // Insert enough data to create interior pages in the B-tree
    conn.execute("CREATE TABLE t1(id INTEGER PRIMARY KEY, data TEXT);")
        .unwrap();
    for i in 0..500 {
        conn.execute(format!(
            "INSERT INTO t1 VALUES ({}, '{}');",
            i,
            "x".repeat(100)
        ))
        .unwrap();
    }

    checkpoint_database(&conn);

    let result = run_integrity_check(&conn);
    assert_eq!(result, "ok", "Database should be valid before corruption");

    drop(conn);

    // Find an interior table page and corrupt its cell pointer
    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db.path)
            .unwrap();

        let file_size = file.metadata().unwrap().len();
        let num_pages = file_size as usize / PAGE_SIZE;

        let mut found_interior_page = None;
        for page_num in 2..num_pages {
            let page_offset = (page_num - 1) * PAGE_SIZE;
            let mut page = [0u8; PAGE_SIZE];
            file.seek(SeekFrom::Start(page_offset as u64)).unwrap();
            file.read_exact(&mut page).unwrap();

            // 0x05 = interior table page
            if page[0] == 0x05 {
                let cell_count = read_u16_be(&page, 3);
                if cell_count > 0 {
                    found_interior_page = Some((page_offset, page));
                    break;
                }
            }
        }

        let (page_offset, mut page) =
            found_interior_page.expect("With 500 rows, should have an interior table page");

        // Interior page header is 12 bytes, cell pointer array starts at offset 12
        // Set first cell pointer to point beyond the page
        write_u16_be(&mut page, 12, 0xFFFF);

        file.seek(SeekFrom::Start(page_offset as u64)).unwrap();
        file.write_all(&page).unwrap();
        file.sync_all().unwrap();
    }

    let db = TempDatabase::new_with_existent(&db.path);
    let conn = db.connect_limbo();

    assert_that!(run_integrity_check_catching_panic(&conn))
        .ok()
        .is_not_equal_to("ok");
}

/// Test that a SELECT on a table with a corrupt cell pointer does not panic.
#[cfg(not(feature = "checksum"))]
#[turso_macros::test]
fn test_select_with_corrupt_cell_pointer_no_panic(db: TempDatabase) {
    let conn = db.connect_limbo();

    conn.execute("CREATE TABLE t1(id INTEGER PRIMARY KEY, val TEXT);")
        .unwrap();
    conn.execute("INSERT INTO t1 VALUES (1, 'hello');").unwrap();
    conn.execute("INSERT INTO t1 VALUES (2, 'world');").unwrap();

    checkpoint_database(&conn);
    drop(conn);

    // Corrupt the first cell pointer on page 2 to point beyond the page
    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db.path)
            .unwrap();

        let mut page2 = [0u8; PAGE_SIZE];
        file.seek(SeekFrom::Start(PAGE_SIZE as u64)).unwrap();
        file.read_exact(&mut page2).unwrap();

        assert_eq!(page2[0], 0x0d, "Expected leaf table page");

        // Set first cell pointer to point beyond the page
        write_u16_be(&mut page2, 8, 0xFFFF);

        file.seek(SeekFrom::Start(PAGE_SIZE as u64)).unwrap();
        file.write_all(&page2).unwrap();
        file.sync_all().unwrap();
    }

    let db = TempDatabase::new_with_existent(&db.path);
    let conn = db.connect_limbo();

    // A SELECT should return an error, not panic
    assert_that!(conn.execute("SELECT * FROM t1;")).is_err();
}

// =============================================================================
// ERROR CASE TESTS: CellRowidOutOfRange
// =============================================================================

/// Test detection of CellRowidOutOfRange error
/// Corrupts a cell's rowid to violate the monotonically increasing rowid invariant
#[cfg(not(feature = "checksum"))]
#[turso_macros::test]
fn test_integrity_check_cell_rowid_out_of_range(db: TempDatabase) {
    let conn = db.connect_limbo();

    // Create a table with small payloads so payload_size fits in 1 byte
    // This makes the cell format predictable: payload_size (1 byte), rowid (1 byte for small rowids)
    conn.execute("CREATE TABLE t1(id INTEGER PRIMARY KEY, v INTEGER);")
        .unwrap();

    // Insert enough rows to get multiple cells per page
    for i in 1..50 {
        conn.execute(format!("INSERT INTO t1 VALUES ({i}, {i});"))
            .unwrap();
    }

    checkpoint_database(&conn);

    let result = run_integrity_check(&conn);
    assert_eq!(result, "ok", "Database should be valid before corruption");

    drop(conn);

    // Corrupt the second cell's rowid to be smaller than the first cell's rowid
    // This violates the B-tree invariant that rowids must be monotonically increasing
    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db.path)
            .unwrap();

        // Read page 2 (first data page after sqlite_master)
        let mut page = [0u8; PAGE_SIZE];
        file.seek(SeekFrom::Start(PAGE_SIZE as u64)).unwrap();
        file.read_exact(&mut page).unwrap();

        let page_type = page[0];
        let cell_count = read_u16_be(&page, 3);

        assert_eq!(page_type, 0x0d, "Expected leaf table page");
        assert!(cell_count >= 2, "Expected at least 2 cells");

        // Get second cell pointer (cell2 should have rowid > cell1's rowid)
        let cell2_ptr = read_u16_be(&page, 10) as usize;

        // Cell format for small INTEGER values:
        // - payload_size: 1 byte (value ~3 for header + 2 small ints)
        // - rowid: 1 byte for rowids 1-127
        // - payload: the record

        // Set cell2's rowid (at offset +1) to 0, which is smaller than cell1's rowid
        // This makes cell1's rowid > cell2's rowid, triggering the check
        page[cell2_ptr + 1] = 0;

        file.seek(SeekFrom::Start(PAGE_SIZE as u64)).unwrap();
        file.write_all(&page).unwrap();
        file.sync_all().unwrap();
    }

    let db = TempDatabase::new_with_existent(&db.path);
    let conn = db.connect_limbo();

    assert_that!(run_integrity_check_catching_panic(&conn))
        .ok()
        .contains("rowid")
        .contains("wrong order");
}

// =============================================================================
// ERROR CASE TESTS: FreeBlockOutOfRange
// =============================================================================

/// Test detection of FreeBlockOutOfRange error
/// Corrupts the freeblock chain to point outside valid range
///
/// FIXME: The pager may panic on this corruption instead of returning an error.
/// We should handle invalid freeblock pointers gracefully.
#[cfg(not(feature = "checksum"))]
#[turso_macros::test]
fn test_integrity_check_freeblock_out_of_range(db: TempDatabase) {
    let conn = db.connect_limbo();

    conn.execute("CREATE TABLE t1(id INTEGER PRIMARY KEY, data TEXT);")
        .unwrap();
    for i in 0..10 {
        conn.execute(format!("INSERT INTO t1 VALUES ({i}, 'data{i}');"))
            .unwrap();
    }

    checkpoint_database(&conn);

    // Delete some rows to potentially create freeblocks
    conn.execute("DELETE FROM t1 WHERE id > 5;").unwrap();

    checkpoint_database(&conn);

    let result = run_integrity_check(&conn);
    assert_eq!(result, "ok", "Database should be valid before corruption");

    drop(conn);

    // Corrupt the freeblock pointer in page 2's header
    // Freeblock pointer is at offset 1-2 in the page header
    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db.path)
            .unwrap();

        // Read page 2
        let mut page2 = [0u8; PAGE_SIZE];
        file.seek(SeekFrom::Start(PAGE_SIZE as u64)).unwrap();
        file.read_exact(&mut page2).unwrap();

        // Set first freeblock pointer to an invalid offset near end of page
        // but leave room for the freeblock header (4 bytes)
        // Freeblock: next_freeblock (2 bytes), size (2 bytes)
        let freeblock_offset = PAGE_SIZE - 8; // Safe offset
        write_u16_be(&mut page2, 1, freeblock_offset as u16);

        // Write freeblock structure at that location with invalid size
        write_u16_be(&mut page2, freeblock_offset, 0); // next = 0 (end of chain)
        write_u16_be(&mut page2, freeblock_offset + 2, 100); // size = 100 (extends beyond page)

        file.seek(SeekFrom::Start(PAGE_SIZE as u64)).unwrap();
        file.write_all(&page2).unwrap();
        file.sync_all().unwrap();
    }

    let db = TempDatabase::new_with_existent(&db.path);
    let conn = db.connect_limbo();

    assert_that!(run_integrity_check_catching_panic(&conn))
        .ok()
        .is_not_equal_to("ok");
}

#[cfg(not(feature = "checksum"))]
#[turso_macros::test]
fn test_integrity_check_freeblock_loop(db: TempDatabase) {
    let conn = db.connect_limbo();

    conn.execute("CREATE TABLE t1(id INTEGER PRIMARY KEY, data TEXT);")
        .unwrap();
    for i in 0..10 {
        conn.execute(format!("INSERT INTO t1 VALUES ({i}, 'data{i}');"))
            .unwrap();
    }

    checkpoint_database(&conn);

    let result = run_integrity_check(&conn);
    assert_eq!(result, "ok", "Database should be valid before corruption");

    drop(conn);

    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db.path)
            .unwrap();

        let mut page2 = [0u8; PAGE_SIZE];
        file.seek(SeekFrom::Start(PAGE_SIZE as u64)).unwrap();
        file.read_exact(&mut page2).unwrap();

        let freeblock_offset = 0x800;
        write_u16_be(&mut page2, 1, freeblock_offset as u16);
        write_u16_be(&mut page2, freeblock_offset, freeblock_offset as u16);
        write_u16_be(&mut page2, freeblock_offset + 2, 4);

        file.seek(SeekFrom::Start(PAGE_SIZE as u64)).unwrap();
        file.write_all(&page2).unwrap();
        file.sync_all().unwrap();
    }

    let db = TempDatabase::new_with_existent(&db.path);
    let conn = db.connect_limbo();

    assert_that!(run_integrity_check_catching_panic(&conn))
        .ok()
        .contains("freeblock list not in ascending order");
}

// =============================================================================
// ERROR CASE TESTS: RowMissingFromIndex
// =============================================================================

/// Test detection of RowMissingFromIndex error
/// Creates a table with index, then corrupts the index to remove an entry
/// while keeping the table row.
#[cfg(not(feature = "checksum"))]
#[turso_macros::test]
fn test_integrity_check_row_missing_from_index(db: TempDatabase) {
    let conn = db.connect_limbo();

    // Create table with an index
    conn.execute("CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT);")
        .unwrap();
    conn.execute("CREATE INDEX idx_t1_name ON t1(name);")
        .unwrap();

    // Insert rows - using fixed-length strings for predictable layout
    for i in 0..10 {
        conn.execute(format!("INSERT INTO t1 VALUES ({i}, 'name_{i:03}');"))
            .unwrap();
    }

    checkpoint_database(&conn);

    let result = run_integrity_check(&conn);
    assert_eq!(result, "ok", "Database should be valid before corruption");

    drop(conn);

    // Corrupt the index by reducing the cell count in the index page header
    // This makes the index "forget" about the last entry, while the table still has the row
    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db.path)
            .unwrap();

        // The index is on page 3 (page 1 = schema, page 2 = table, page 3 = index)
        let mut page3 = [0u8; PAGE_SIZE];
        file.seek(SeekFrom::Start(2 * PAGE_SIZE as u64)).unwrap();
        file.read_exact(&mut page3).unwrap();

        let page_type = page3[0];
        let cell_count = read_u16_be(&page3, 3);

        // We inserted 10 rows with an index, so page 3 must be a leaf index page with 10 cells
        assert_eq!(page_type, 0x0a, "Expected leaf index page");
        assert_eq!(cell_count, 10, "Expected 10 index entries");

        // Reduce cell count by 1 - this makes the last row "missing" from the index
        write_u16_be(&mut page3, 3, cell_count - 1);

        file.seek(SeekFrom::Start(2 * PAGE_SIZE as u64)).unwrap();
        file.write_all(&page3).unwrap();
        file.sync_all().unwrap();
    }

    let db = TempDatabase::new_with_existent(&db.path);
    let conn = db.connect_limbo();

    // Should detect both: wrong count AND row missing from index
    assert_that!(run_integrity_check_catching_panic(&conn))
        .ok()
        .contains("wrong # of entries")
        .contains("missing from index");
}

/// Test integrity_check with index on column added via ALTER TABLE ADD COLUMN with DEFAULT.
///
/// This is a regression test for a bug where integrity_check would report false positives
/// ("row X missing from index") because it used NULL for missing columns instead of the
/// column's DEFAULT value.
///
/// The bug occurs because:
/// 1. Old rows (inserted before ALTER TABLE) don't physically store the new column
/// 2. When CREATE INDEX builds the index, it uses the DEFAULT value for these rows
/// 3. But integrity_check was using NULL when reading these rows to verify the index
/// 4. This caused a seek mismatch: index has (DEFAULT, rowid), but check looked for (NULL, rowid)
#[turso_macros::test]
fn test_integrity_check_index_on_column_with_default(db: TempDatabase) {
    let conn = db.connect_limbo();

    // Create table and insert rows BEFORE adding the column with DEFAULT
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT);")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'alice');").unwrap();
    conn.execute("INSERT INTO t VALUES (2, 'bob');").unwrap();
    conn.execute("INSERT INTO t VALUES (3, 'charlie');")
        .unwrap();

    // Add column with DEFAULT - old rows don't physically have this column,
    // but its value is implicitly the DEFAULT (42)
    conn.execute("ALTER TABLE t ADD COLUMN extra INTEGER DEFAULT 42;")
        .unwrap();

    // Create index on the new column - index entries will contain the DEFAULT value (42)
    conn.execute("CREATE INDEX idx_extra ON t(extra);").unwrap();

    checkpoint_database(&conn);

    // Integrity check must use DEFAULT (42) not NULL when checking old rows
    let result = run_integrity_check(&conn);
    assert_eq!(
        result, "ok",
        "Integrity check should pass - must use DEFAULT value for missing columns"
    );
}

/// More complex test: multiple tables, multiple columns with different DEFAULT types,
/// composite indexes, and a mix of rows inserted before and after ALTER TABLE.
#[turso_macros::test]
fn test_integrity_check_multiple_tables_with_defaults(db: TempDatabase) {
    let conn = db.connect_limbo();

    // Table 1: Will have INTEGER and TEXT defaults
    conn.execute("CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT);")
        .unwrap();
    conn.execute("INSERT INTO users VALUES (1, 'alice');")
        .unwrap();
    conn.execute("INSERT INTO users VALUES (2, 'bob');")
        .unwrap();

    // Table 2: Will have REAL default
    conn.execute("CREATE TABLE products(id INTEGER PRIMARY KEY, title TEXT);")
        .unwrap();
    conn.execute("INSERT INTO products VALUES (100, 'Widget');")
        .unwrap();
    conn.execute("INSERT INTO products VALUES (101, 'Gadget');")
        .unwrap();
    conn.execute("INSERT INTO products VALUES (102, 'Gizmo');")
        .unwrap();

    // Add columns with various DEFAULT types to table 1
    conn.execute("ALTER TABLE users ADD COLUMN age INTEGER DEFAULT 0;")
        .unwrap();
    conn.execute("ALTER TABLE users ADD COLUMN status TEXT DEFAULT 'active';")
        .unwrap();

    // Add column with REAL default to table 2
    conn.execute("ALTER TABLE products ADD COLUMN price REAL DEFAULT 9.99;")
        .unwrap();

    // Insert some rows AFTER the ALTER TABLE (these will have the columns physically)
    conn.execute("INSERT INTO users VALUES (3, 'charlie', 30, 'inactive');")
        .unwrap();
    conn.execute("INSERT INTO products VALUES (103, 'Doohickey', 19.99);")
        .unwrap();

    // Create indexes on the new columns - these must use DEFAULT values for old rows
    conn.execute("CREATE INDEX idx_users_age ON users(age);")
        .unwrap();
    conn.execute("CREATE INDEX idx_users_status ON users(status);")
        .unwrap();
    conn.execute("CREATE INDEX idx_products_price ON products(price);")
        .unwrap();

    // Create a composite index spanning original and new columns
    conn.execute("CREATE INDEX idx_users_composite ON users(name, age, status);")
        .unwrap();

    checkpoint_database(&conn);

    let result = run_integrity_check(&conn);
    assert_eq!(
        result, "ok",
        "Integrity check should pass with multiple tables and various DEFAULT types"
    );
}

#[turso_macros::test]
fn test_reserved_bytes_set_before_page_allocation(db: TempDatabase) {
    /// bug: previously, `set_reserved_bytes()` only updated the pager's cache, but
    /// `allocate_page1()` read from IOContext which returned 0, causing pages to be
    /// created with wrong `cell_content_area` and triggering integrity_check errors
    use std::fs::File;
    use std::io::{Read, Seek, SeekFrom};

    const RESERVED_BYTES: u8 = 48;
    // offset of reserved_space field in SQLite database header
    const RESERVED_SPACE_OFFSET: u64 = 20;

    let conn = db.connect_limbo();

    // set reserved_bytes BEFORE any page allocation
    // This is what the sync engine does for encrypted remotes
    conn.set_reserved_bytes(RESERVED_BYTES).unwrap();

    // trigger page 1 allocation via write transaction
    // the bug was, this would read reserved_space from IOContext (0)
    // instead of using the cached value (48)
    conn.execute("BEGIN IMMEDIATE").unwrap();
    conn.execute("COMMIT").unwrap();
    conn.execute("CREATE TABLE test_table (id INTEGER PRIMARY KEY, data TEXT)")
        .unwrap();
    conn.execute("INSERT INTO test_table VALUES (1, 'yo v!')")
        .unwrap();
    checkpoint_database(&conn);

    assert_eq!(
        conn.get_reserved_bytes(),
        Some(RESERVED_BYTES),
        "Pager should have reserved_bytes={RESERVED_BYTES}"
    );

    // manually, verify reserved_space in the database header file, because why not
    {
        let mut file = File::open(&db.path).expect("Failed to open database file");
        file.seek(SeekFrom::Start(RESERVED_SPACE_OFFSET)).unwrap();
        let mut reserved_space_buf = [0u8; 1];
        file.read_exact(&mut reserved_space_buf).unwrap();

        assert_eq!(
            reserved_space_buf[0], RESERVED_BYTES,
            "Database header should have reserved_space={RESERVED_BYTES}, got {}",
            reserved_space_buf[0]
        );
    }

    let result = run_integrity_check(&conn);
    assert_eq!(
        result, "ok",
        "Integrity check should pass when reserved_bytes is set before page allocation"
    );
}

#[turso_macros::test]
fn test_reserved_bytes_default(db: TempDatabase) {
    use std::fs::File;
    use std::io::{Read, Seek, SeekFrom};

    const RESERVED_SPACE_OFFSET: u64 = 20;

    // checksum feature reserves 8 bytes, otherwise 0
    #[cfg(feature = "checksum")]
    const EXPECTED_RESERVED_BYTES: u8 = 8;
    #[cfg(not(feature = "checksum"))]
    const EXPECTED_RESERVED_BYTES: u8 = 0;

    let conn = db.connect_limbo();
    conn.execute("BEGIN IMMEDIATE").unwrap();
    conn.execute("COMMIT").unwrap();
    conn.execute("CREATE TABLE test_table (id INTEGER PRIMARY KEY, data TEXT)")
        .unwrap();
    conn.execute("INSERT INTO test_table VALUES (1, 'test data')")
        .unwrap();
    checkpoint_database(&conn);

    assert_eq!(
        conn.get_reserved_bytes(),
        Some(EXPECTED_RESERVED_BYTES),
        "Pager should have reserved_bytes={EXPECTED_RESERVED_BYTES} by default"
    );

    {
        let mut file = File::open(&db.path).expect("Failed to open database file");
        file.seek(SeekFrom::Start(RESERVED_SPACE_OFFSET)).unwrap();
        let mut reserved_space_buf = [0u8; 1];
        file.read_exact(&mut reserved_space_buf).unwrap();

        assert_eq!(
            reserved_space_buf[0], EXPECTED_RESERVED_BYTES,
            "Database header should have reserved_space={EXPECTED_RESERVED_BYTES} by default, got {}",
            reserved_space_buf[0]
        );
    }

    let result = run_integrity_check(&conn);
    assert_eq!(
        result, "ok",
        "Integrity check should pass with default reserved_bytes"
    );
}

// =============================================================================
// REGRESSION TEST: Freelist trunk page reuse
// =============================================================================

/// Regression test for freelist trunk page reuse bug.
///
/// When a single page is freed into an empty freelist, it becomes the trunk page
/// with no leaf pointers and no next trunk pointer. The trunk page ITSELF should
/// be reusable for allocation.
///
/// The bug was that when allocating a page and finding a trunk with:
/// - no leaf pointers (number_of_freelist_leaves == 0)
/// - no next trunk (next_trunk_page_id == 0)
///
/// The old code would incorrectly treat this as "empty freelist" and allocate a
/// new page at the end of the database file, leaving the trunk page permanently
/// stuck in the freelist (never reused).
///
/// This test verifies that after:
/// 1. Creating a table (allocates data page)
/// 2. Dropping the table (frees data page -> becomes freelist trunk)
/// 3. Creating another table (should reuse the freelist trunk)
///
/// The freelist_count should be 0 (trunk was properly reused), not 1.
#[turso_macros::test]
fn test_freelist_trunk_page_reuse(db: TempDatabase) {
    let conn = db.connect_limbo();

    // Create a table with some data to occupy a data page (page 2)
    conn.execute("CREATE TABLE t1(x INTEGER PRIMARY KEY, y TEXT);")
        .unwrap();
    conn.execute("INSERT INTO t1 VALUES (1, 'some data to put in the table');")
        .unwrap();

    checkpoint_database(&conn);

    // Verify initial state
    let result = run_integrity_check(&conn);
    assert_eq!(result, "ok", "Database should be valid after initial setup");

    // Drop the table - this frees the data page into the freelist.
    // The freed page becomes the trunk page (no leaves, no next trunk).
    conn.execute("DROP TABLE t1;").unwrap();

    checkpoint_database(&conn);

    // After dropping, freelist should have exactly 1 page (the trunk)
    let freelist_after_drop: Vec<Vec<turso_core::Value>> = conn
        .pragma_query("freelist_count")
        .expect("freelist_count should work");
    let freelist_count_after_drop = match &freelist_after_drop[0][0] {
        turso_core::Value::Numeric(turso_core::Numeric::Integer(n)) => *n,
        _ => panic!("Expected integer from freelist_count"),
    };
    assert_eq!(
        freelist_count_after_drop, 1,
        "Freelist should have exactly 1 page after DROP TABLE"
    );

    let result = run_integrity_check(&conn);
    assert_eq!(result, "ok", "Database should be valid after DROP TABLE");

    // Create a new table and insert data.
    // This should allocate a page from the freelist, reusing the trunk.
    // BUG: Old code would skip the trunk (because next_trunk == 0) and allocate
    // a new page at the end of the database, leaving freelist_count = 1.
    conn.execute("CREATE TABLE t2(a INTEGER PRIMARY KEY, b TEXT);")
        .unwrap();
    conn.execute("INSERT INTO t2 VALUES (1, 'new data');")
        .unwrap();

    checkpoint_database(&conn);

    // After creating t2, the freelist trunk should have been reused.
    // With the fix: freelist_count = 0 (trunk reused).
    // With the bug: freelist_count = 1 (trunk never reused).
    let freelist_after_create: Vec<Vec<turso_core::Value>> = conn
        .pragma_query("freelist_count")
        .expect("freelist_count should work");
    let freelist_count_after_create = match &freelist_after_create[0][0] {
        turso_core::Value::Numeric(turso_core::Numeric::Integer(n)) => *n,
        _ => panic!("Expected integer from freelist_count"),
    };

    assert_eq!(
        freelist_count_after_create, 0,
        "Freelist trunk page should have been reused for allocation"
    );

    let result = run_integrity_check(&conn);
    assert_eq!(
        result, "ok",
        "Database should pass integrity check after freelist trunk reuse"
    );
}

/// A corrupt overflow chain behind an incremental-blob value must surface as an
/// error, never a panic or an out-of-bounds read. We truncate the value's overflow
/// chain on disk (zero the first overflow page's next-pointer) while the record
/// still claims a size that needs a later overflow page, then read that far in
/// through sqlite3_blob_read's engine path.
#[cfg(not(feature = "checksum"))]
#[turso_macros::test]
fn test_blob_read_corrupt_overflow_chain_no_panic(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, data BLOB);")
        .unwrap();
    // ~12000 bytes needs two overflow pages, so the first overflow page has a
    // non-zero next-pointer we can corrupt.
    conn.execute("INSERT INTO t VALUES (1, zeroblob(12000));")
        .unwrap();
    checkpoint_database(&conn);
    drop(conn);

    // Fresh-database page layout: page 1 = header/schema, page 2 = table leaf,
    // page 3 = first overflow page. Zero its 4-byte next-pointer to truncate the
    // chain a page early.
    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db.path)
            .unwrap();
        let mut page3 = [0u8; PAGE_SIZE];
        file.seek(SeekFrom::Start(2 * PAGE_SIZE as u64)).unwrap();
        file.read_exact(&mut page3).unwrap();
        // Sanity: an intact intermediate overflow page points somewhere.
        let next = u32::from_be_bytes([page3[0], page3[1], page3[2], page3[3]]);
        assert!(
            next != 0,
            "expected page 3 to be an intermediate overflow page"
        );
        page3[0..4].copy_from_slice(&[0, 0, 0, 0]);
        file.seek(SeekFrom::Start(2 * PAGE_SIZE as u64)).unwrap();
        file.write_all(&page3).unwrap();
        file.sync_all().unwrap();
    }

    let db = TempDatabase::new_with_existent(&db.path);
    let conn = db.connect_limbo();
    let mut blob = conn.blob_open("t", "data", 1, false).unwrap();
    let mut buf = [0u8; 64];
    // Offset 9000 lives on the (now missing) second overflow page.
    assert_that!(blob.read(9000, &mut buf)).is_err();
}

/// A record header that is corrupt before the requested column must fail the
/// read, as in SQLite, even when the record spills into overflow pages and the
/// column is read on its own. Here `a` claims 8185 bytes instead of 100, which
/// pushes the end of `big` past the end of the record.
#[cfg(not(feature = "checksum"))]
#[turso_macros::test]
fn test_overflow_column_after_corrupt_header_entry_errors(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(a TEXT, big BLOB, c INTEGER);")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (printf('%0100d', 0), zeroblob(12000), 7);")
        .unwrap();
    checkpoint_database(&conn);
    drop(conn);

    // Page 2 is the table's leaf page. Its only cell's record header holds
    // `a`'s serial type 213 (TEXT of 100 bytes) as the varint 0x81 0x55;
    // 0xFF 0x7F is serial type 16383, TEXT of 8185 bytes.
    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db.path)
            .unwrap();
        let mut page2 = [0u8; PAGE_SIZE];
        file.seek(SeekFrom::Start(PAGE_SIZE as u64)).unwrap();
        file.read_exact(&mut page2).unwrap();
        let positions: Vec<usize> = page2
            .windows(2)
            .enumerate()
            .filter(|(_, w)| *w == [0x81, 0x55])
            .map(|(i, _)| i)
            .collect();
        assert_eq!(positions.len(), 1, "expected one serial type 213 on page 2");
        page2[positions[0]..positions[0] + 2].copy_from_slice(&[0xFF, 0x7F]);
        file.seek(SeekFrom::Start(PAGE_SIZE as u64)).unwrap();
        file.write_all(&page2).unwrap();
        file.sync_all().unwrap();
    }

    let db = TempDatabase::new_with_existent(&db.path);
    let conn = db.connect_limbo();
    let read_column_after_corruption = conn
        .prepare("SELECT c FROM t")
        .and_then(|mut stmt| stmt.run_ignore_rows());
    assert_that!(read_column_after_corruption).is_err();
}

/// Like SQLite's OP_Column and accessPayload, a column read follows the
/// overflow chain only as far as the page that holds the value. With the
/// chain cut after its first page, the columns stored on the leaf page and
/// a column stored on that first overflow page read back, and only reading
/// the value that reaches past the cut fails.
#[cfg(not(feature = "checksum"))]
#[turso_macros::test]
fn test_columns_before_cut_in_overflow_chain_are_readable(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, mid BLOB, tail TEXT, data BLOB);",
    )
    .unwrap();
    // The record keeps its first 2743 bytes on the leaf page, so `tail`, at
    // byte 3015, is on the first overflow page and `data` needs the pages after it.
    conn.execute("INSERT INTO t VALUES (1, 7, 'small', zeroblob(3000), 'tail', zeroblob(12000));")
        .unwrap();
    checkpoint_database(&conn);
    drop(conn);

    // Same layout as above: page 3 is the first overflow page. Zeroing its
    // next-pointer cuts the chain after it.
    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db.path)
            .unwrap();
        let mut page3 = [0u8; PAGE_SIZE];
        file.seek(SeekFrom::Start(2 * PAGE_SIZE as u64)).unwrap();
        file.read_exact(&mut page3).unwrap();
        let next = u32::from_be_bytes([page3[0], page3[1], page3[2], page3[3]]);
        assert!(
            next != 0,
            "expected page 3 to be an intermediate overflow page"
        );
        page3[0..4].copy_from_slice(&[0, 0, 0, 0]);
        file.seek(SeekFrom::Start(2 * PAGE_SIZE as u64)).unwrap();
        file.write_all(&page3).unwrap();
        file.sync_all().unwrap();
    }

    let db = TempDatabase::new_with_existent(&db.path);
    let conn = db.connect_limbo();
    let rows: Vec<(i64, String)> = conn.exec_rows("SELECT a, b FROM t");
    assert_eq!(rows, vec![(7, "small".to_string())]);
    let rows: Vec<(i64, i64, String)> = conn.exec_rows("SELECT id, a, tail FROM t");
    assert_eq!(rows, vec![(1, 7, "tail".to_string())]);
    let read_value_past_cut = conn
        .prepare("SELECT data FROM t")
        .and_then(|mut stmt| stmt.run_ignore_rows());
    assert_that!(read_value_past_cut).is_err();
}

/// Companion to the test above for the *record header's* overflow chain. When a row
/// has enough columns that its header (one serial-type byte per column) spills into
/// overflow, locating a column streams header bytes across that chain. Truncating the
/// header's overflow chain must surface as an error, never a panic — exercising the
/// header-parse path inside `blob_ensure_column` rather than the value-read path.
#[cfg(not(feature = "checksum"))]
#[turso_macros::test]
fn test_blob_read_corrupt_spilled_header_overflow_no_panic(db: TempDatabase) {
    const PS: usize = 512;
    let conn = db.connect_limbo();
    conn.execute("PRAGMA page_size = 512;").unwrap();
    // Many columns so the record header alone spans several overflow pages (with
    // 512-byte pages the local payload holds only a few hundred bytes). Integer values
    // of 1 encode as serial type 9 (byte 0x09) with no body, so the header is a long
    // run of 0x09 — a distinctive signature for finding its overflow pages below.
    let cols: Vec<String> = (0..1500).map(|i| format!("c{i} INT")).collect();
    conn.execute(format!(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, {}, data BLOB);",
        cols.join(", ")
    ))
    .unwrap();
    let ones = vec!["1"; 1500].join(", ");
    conn.execute(format!("INSERT INTO t VALUES (1, {ones}, zeroblob(64));"))
        .unwrap();
    checkpoint_database(&conn);
    drop(conn);

    // Truncate the header's overflow chain: find the first overflow page carrying header
    // bytes (a run of serial-type-9 == 0x09) whose next-pointer is non-zero, and zero
    // that pointer so parsing the header runs off the end of the chain before it reaches
    // the last column.
    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db.path)
            .unwrap();
        let n_pages = file.metadata().unwrap().len() as usize / PS;
        let mut truncated = None;
        for pg in 2..=n_pages {
            let off = ((pg - 1) * PS) as u64;
            let mut page = [0u8; PS];
            file.seek(SeekFrom::Start(off)).unwrap();
            file.read_exact(&mut page).unwrap();
            let next = u32::from_be_bytes([page[0], page[1], page[2], page[3]]);
            // Data region (after the 4-byte next-pointer) is all header serial types.
            let is_header_overflow = page[4..104].iter().all(|&b| b == 0x09);
            if next != 0 && is_header_overflow {
                page[0..4].copy_from_slice(&[0, 0, 0, 0]);
                file.seek(SeekFrom::Start(off)).unwrap();
                file.write_all(&page).unwrap();
                truncated = Some(pg);
                break;
            }
        }
        file.sync_all().unwrap();
        assert!(
            truncated.is_some(),
            "expected a spilled-header overflow page to truncate"
        );
    }

    let db = TempDatabase::new_with_existent(&db.path);
    let conn = db.connect_limbo();
    // Reaching the last column (`data`) forces parsing the full, now-broken header.
    let read_result = conn.blob_open("t", "data", 1, false).and_then(|mut blob| {
        let mut buf = [0u8; 8];
        blob.read(0, &mut buf)
    });
    assert_that!(read_result).is_err();
}

/// A freelist trunk that lists the same leaf page twice hands the page out
/// on two allocations, so the second allocation zeroes a page that is
/// already part of a b-tree. The pager used to assert on the page's state;
/// the statement must fail with a corruption error instead (corrupt9.test).
#[cfg(not(feature = "checksum"))]
#[turso_macros::test]
fn test_duplicate_freelist_leaf_returns_error(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t1(x);").unwrap();
    conn.execute(
        "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<5000) \
         INSERT INTO t1(x) SELECT i FROM c;",
    )
    .unwrap();
    conn.execute("CREATE TABLE t2(a, b);").unwrap();
    conn.execute("INSERT INTO t2 SELECT x, x*x FROM t1;")
        .unwrap();
    conn.execute("CREATE INDEX i1 ON t1(x);").unwrap();
    conn.execute("CREATE INDEX i2 ON t2(b, a);").unwrap();
    conn.execute("DROP INDEX i2;").unwrap();
    checkpoint_database(&conn);
    let path = db.path.clone();
    drop(conn);
    drop(db);

    // The header holds the first freelist trunk page at offset 32. On the
    // trunk, offset 4 is the leaf count and the leaf page numbers follow
    // from offset 8. Overwrite the second leaf with a copy of the first.
    let header = read_page(&path, 1);
    let trunk_no = u32::from_be_bytes(header[32..36].try_into().unwrap()) as u64;
    assert!(trunk_no >= 2, "expected a freelist after DROP INDEX");
    let mut trunk = read_page(&path, trunk_no);
    let leaf_count = u32::from_be_bytes(trunk[4..8].try_into().unwrap());
    assert!(leaf_count >= 2, "expected at least two freelist leaves");
    let first_leaf: [u8; 4] = trunk[8..12].try_into().unwrap();
    trunk[12..16].copy_from_slice(&first_leaf);
    write_page(&path, trunk_no, &trunk);

    let db = TempDatabase::new_with_existent(&path);
    let conn = db.connect_limbo();
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        conn.execute("CREATE INDEX i2 ON t2(b, a);")
            .and_then(|_| conn.execute("REINDEX;"))
            .and_then(|_| {
                run_integrity_check_or_error(&conn).map_err(turso_core::LimboError::Corrupt)
            })
    }));
    match outcome {
        Ok(Ok(result)) => assert_ne!(
            result, "ok",
            "a duplicate freelist leaf must not go unnoticed"
        ),
        Ok(Err(_)) => {}
        Err(_) => panic!("rebuilding an index panicked on a duplicate freelist leaf"),
    }
}

/// Reads the page at `page_no` (1-based) from the database file.
#[cfg(not(feature = "checksum"))]
fn read_page(path: &std::path::Path, page_no: u64) -> [u8; PAGE_SIZE] {
    let mut file = OpenOptions::new().read(true).open(path).unwrap();
    let mut page = [0u8; PAGE_SIZE];
    file.seek(SeekFrom::Start((page_no - 1) * PAGE_SIZE as u64))
        .unwrap();
    file.read_exact(&mut page).unwrap();
    page
}

/// Writes `page` back to the database file at `page_no` (1-based).
#[cfg(not(feature = "checksum"))]
fn write_page(path: &std::path::Path, page_no: u64, page: &[u8; PAGE_SIZE]) {
    let mut file = OpenOptions::new().write(true).open(path).unwrap();
    file.seek(SeekFrom::Start((page_no - 1) * PAGE_SIZE as u64))
        .unwrap();
    file.write_all(page).unwrap();
    file.sync_all().unwrap();
}

/// A child pointer that points back at the root page makes the tree a loop.
/// Reading the table and dropping it must both report corruption; the page
/// stack used to assert when the same page was pushed twice, which aborts
/// any process using the C API on a merely corrupt file (corruptJ.test
/// and corrupt4.test).
#[cfg(not(feature = "checksum"))]
#[turso_macros::test]
fn test_child_pointer_back_to_root_returns_error(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t1(a, b);").unwrap();
    conn.execute(
        "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<100) \
         INSERT INTO t1(a, b) SELECT i, zeroblob(700) FROM c;",
    )
    .unwrap();
    checkpoint_database(&conn);
    let path = db.path.clone();
    drop(conn);
    drop(db);

    // Page 2 is the t1 root, an interior table page. Its first cell starts
    // with the left child page number; point it back at the root.
    let mut page = read_page(&path, 2);
    assert_eq!(page[0], 0x05, "expected an interior table page");
    let first_cell = read_u16_be(&page, 12) as usize;
    page[first_cell..first_cell + 4].copy_from_slice(&2u32.to_be_bytes());
    write_page(&path, 2, &page);

    let db = TempDatabase::new_with_existent(&path);
    let conn = db.connect_limbo();
    for sql in ["SELECT count(*) FROM t1;", "DROP TABLE t1;"] {
        assert_statement_fails_without_panic(&conn, sql, "a tree whose child points at its root");
    }
}

#[cfg(not(feature = "checksum"))]
fn assert_statement_fails_without_panic(conn: &Arc<turso_core::Connection>, sql: &str, what: &str) {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut stmt = conn.prepare(sql)?;
        stmt.run_with_row_callback(|_| Ok(()))?;
        Ok::<(), turso_core::LimboError>(())
    }));
    match result {
        Ok(Ok(())) => panic!("{sql} succeeded on {what}"),
        Ok(Err(_)) => {}
        Err(_) => panic!("{sql} panicked instead of returning an error on {what}"),
    }
}
