use crate::common::{limbo_exec_rows_fallible, TempDatabase};

const PAGE_SIZE: usize = 512;

/// PRAGMA integrity_check reports corruption. It must report a freeblock
/// pointer that leaves the page as a result row, and must not panic.
///
/// The pointer 510 is inside the page, but the 4-byte header of the freeblock
/// at that offset is not. Reading the size of the freeblock reads past the page.
#[test]
fn integrity_check_reports_freeblock_pointer_past_page_end() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("bad-freeblock.db");
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.pragma_update(None, "page_size", PAGE_SIZE).unwrap();
        conn.execute_batch(
            "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT);
             INSERT INTO t VALUES (1, 'row 1'), (2, 'row 2'), (3, 'row 3'), (4, 'row 4'),
                                  (5, 'row 5'), (6, 'row 6'), (7, 'row 7'), (8, 'row 8');
             DELETE FROM t WHERE a IN (3, 5);",
        )
        .unwrap();
    }
    let root_page: usize = {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.query_row(
            "SELECT rootpage FROM sqlite_schema WHERE name = 't'",
            [],
            |r| r.get(0),
        )
        .unwrap()
    };
    let mut bytes = std::fs::read(&path).unwrap();
    let header = (root_page - 1) * PAGE_SIZE;
    assert_eq!(bytes[header], 13, "the table must be one leaf page");
    let first_freeblock = u16::from_be_bytes([bytes[header + 1], bytes[header + 2]]);
    assert_ne!(first_freeblock, 0, "the page must have a freeblock");
    bytes[header + 1..header + 3].copy_from_slice(&(PAGE_SIZE as u16 - 2).to_be_bytes());
    std::fs::write(&path, &bytes).unwrap();

    let db = TempDatabase::new_with_existent(&path);
    let conn = db.connect_limbo();
    let rows = limbo_exec_rows_fallible(&db, &conn, "PRAGMA integrity_check")
        .expect("integrity_check must report corruption as rows");
    assert_eq!(rows.len(), 1);
    assert_ne!(
        rows[0][0],
        rusqlite::types::Value::Text("ok".to_string()),
        "integrity_check must not say ok for a corrupt page"
    );
}
