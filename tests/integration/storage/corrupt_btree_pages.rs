use crate::common::{limbo_exec_rows_fallible, TempDatabase};

const PAGE_SIZE: usize = 512;

/// The root page number of the b-tree `name` in sqlite_schema.
fn root_page_of(path: &std::path::Path, name: &str) -> u32 {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.query_row(
        "SELECT rootpage FROM sqlite_schema WHERE name = ?1",
        [name],
        |r| r.get(0),
    )
    .unwrap()
}

/// Returns true when `err` is a corruption error.
fn is_corrupt(err: &turso_core::LimboError) -> bool {
    matches!(err, turso_core::LimboError::Corrupt(_))
}

/// A scan of a table whose root page in sqlite_schema is the root page of an
/// index must return a corruption error, as SQLite does in moveToRoot. Before
/// the fix, only a seek checked the kind of the root page, so a full scan and
/// count(*) read the index cells as table rows.
#[test]
fn scan_of_table_with_index_root_page_is_corrupt() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("wrong-kind-root.db");
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.pragma_update(None, "page_size", PAGE_SIZE).unwrap();
        conn.execute_batch(
            "CREATE TABLE t(a INTEGER PRIMARY KEY, b);
             CREATE INDEX tb ON t(b);
             INSERT INTO t VALUES (1, 'x'), (2, 'y');",
        )
        .unwrap();
    }
    let index_root = root_page_of(&path, "tb");
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_DEFENSIVE, false)
            .unwrap();
        conn.execute_batch("PRAGMA writable_schema = ON;").unwrap();
        conn.execute(
            "UPDATE sqlite_schema SET rootpage = ?1 WHERE name = 't'",
            [index_root],
        )
        .unwrap();
    }

    let db = TempDatabase::new_with_existent(&path);
    let conn = db.connect_limbo();
    for sql in [
        "SELECT * FROM t",
        "SELECT count(*) FROM t",
        "SELECT max(a) FROM t",
        "SELECT DISTINCT b FROM t",
    ] {
        match limbo_exec_rows_fallible(&db, &conn, sql) {
            Ok(rows) => panic!("`{sql}` must fail on a table root of the wrong kind, got {rows:?}"),
            Err(err) => assert!(is_corrupt(&err), "`{sql}`: expected Corrupt, got {err}"),
        }
    }
}

/// A table b-tree whose rightmost child pointer points to the root of another table has
/// rowids that go down from one leaf to the next. A one-pass UPDATE must return a
/// corruption error. Before the fix, an UPDATE that balanced the tree could seek back to an
/// earlier leaf and scan the same rows forever. A read-only scan ends, and like SQLite it
/// does not check the rowid order.
#[test]
fn update_scan_into_subtree_with_smaller_rowids_is_corrupt() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("rowids-go-down.db");
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.pragma_update(None, "page_size", PAGE_SIZE).unwrap();
        conn.execute_batch(
            "CREATE TABLE t1(a INTEGER PRIMARY KEY, b BLOB);
             CREATE TABLE t2(a INTEGER PRIMARY KEY, b BLOB);
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 300)
             INSERT INTO t1 SELECT i, zeroblob(100) FROM n;
             INSERT INTO t2 SELECT * FROM t1;",
        )
        .unwrap();
    }
    let t1_root = root_page_of(&path, "t1");
    let t2_root = root_page_of(&path, "t2");
    let mut bytes = std::fs::read(&path).unwrap();
    let header = (t1_root as usize - 1) * PAGE_SIZE;
    assert_eq!(
        bytes[header], 5,
        "the root of t1 must be a table interior page"
    );
    // The rightmost child pointer is at byte 8 of the interior page header.
    bytes[header + 8..header + 12].copy_from_slice(&t2_root.to_be_bytes());
    std::fs::write(&path, &bytes).unwrap();

    let db = TempDatabase::new_with_existent(&path);
    let conn = db.connect_limbo();
    limbo_exec_rows_fallible(&db, &conn, "SELECT a FROM t1")
        .expect("a read-only scan does not check the rowid order");
    let err = limbo_exec_rows_fallible(&db, &conn, "UPDATE t1 SET b = zeroblob(1500)")
        .expect_err("an UPDATE scan of rowids that go down must fail");
    assert!(is_corrupt(&err), "expected Corrupt, got {err}");
}

/// An index interior cell whose left child is the page itself makes the
/// b-tree a loop. A seek that goes to that child, and PRAGMA integrity_check,
/// must not panic. Before the fix, an assertion in the index seek panicked.
#[test]
fn index_cell_whose_left_child_is_its_own_page_is_corrupt() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("index-self-child.db");
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.pragma_update(None, "page_size", PAGE_SIZE).unwrap();
        conn.execute_batch(
            "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT);
             CREATE INDEX tb ON t(b);
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200)
             INSERT INTO t SELECT i, printf('key-%04d-padding-padding', i) FROM n;",
        )
        .unwrap();
    }
    let index_root = root_page_of(&path, "tb");
    let mut bytes = std::fs::read(&path).unwrap();
    let header = (index_root as usize - 1) * PAGE_SIZE;
    assert_eq!(bytes[header], 2, "the index root must be an interior page");
    // The first cell pointer is after the 12-byte interior page header. The cell starts with
    // the 4-byte page number of its left child.
    let cell_0 = u16::from_be_bytes([bytes[header + 12], bytes[header + 13]]) as usize;
    bytes[header + cell_0..header + cell_0 + 4].copy_from_slice(&index_root.to_be_bytes());
    std::fs::write(&path, &bytes).unwrap();

    let db = TempDatabase::new_with_existent(&path);
    let conn = db.connect_limbo();
    // The smallest key is in the subtree of cell 0, so the seek goes to its left child.
    let err = limbo_exec_rows_fallible(
        &db,
        &conn,
        "SELECT a FROM t WHERE b = 'key-0001-padding-padding'",
    )
    .expect_err("a seek into a loop of the b-tree must fail");
    assert!(is_corrupt(&err), "expected Corrupt, got {err}");

    // integrity_check reports the loop as rows or fails with a corruption error.
    match limbo_exec_rows_fallible(&db, &conn, "PRAGMA integrity_check") {
        Ok(rows) => assert_ne!(
            rows,
            vec![vec![rusqlite::types::Value::Text("ok".to_string())]],
            "integrity_check must not say ok for a corrupt index"
        ),
        Err(err) => assert!(is_corrupt(&err), "expected Corrupt, got {err}"),
    }
}
