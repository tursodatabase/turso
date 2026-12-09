use crate::common::{run_query, TempDatabase};
use std::sync::mpsc;
use std::time::Duration;

const PAGE_SIZE: usize = 512;

/// A cyclic overflow chain must not make DROP TABLE loop forever.
///
/// The free of each overflow page puts it on the freelist. Here the first
/// freelist trunk points to itself, and the last overflow page points back to
/// the first one. The walk of the chain then frees the same pages again and
/// again. A walk of a chain cannot free more pages than the file has, so after
/// that many pages the walk must stop with a corruption error.
#[test]
fn drop_table_with_cyclic_overflow_chain_terminates() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("cyclic-overflow.db");
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.pragma_update(None, "page_size", PAGE_SIZE).unwrap();
        conn.execute_batch(
            "CREATE TABLE t(b BLOB);
             INSERT INTO t VALUES (randomblob(3000));
             CREATE TABLE f(b BLOB);
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 20)
             INSERT INTO f SELECT randomblob(400) FROM n;
             DROP TABLE f;",
        )
        .unwrap();
    }
    let chain: Vec<u32> = {
        let conn = rusqlite::Connection::open(&path).unwrap();
        // dbstat names overflow pages by the cell path plus "+<index in chain>",
        // so the order of `path` is the order of the chain.
        let mut stmt = conn
            .prepare("SELECT pageno FROM dbstat WHERE name = 't' AND pagetype = 'overflow' ORDER BY path")
            .unwrap();
        stmt.query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    assert!(chain.len() >= 2, "the row must have an overflow chain");

    let mut bytes = std::fs::read(&path).unwrap();
    let first_trunk = u32::from_be_bytes(bytes[32..36].try_into().unwrap());
    assert_ne!(first_trunk, 0, "the file must have a freelist");
    let write_u32 = |bytes: &mut [u8], page: u32, value: u32| {
        let at = (page as usize - 1) * PAGE_SIZE;
        bytes[at..at + 4].copy_from_slice(&value.to_be_bytes());
    };
    write_u32(&mut bytes, *chain.last().unwrap(), chain[0]);
    write_u32(&mut bytes, first_trunk, first_trunk);
    std::fs::write(&path, &bytes).unwrap();

    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        let result = run_query(&db, &conn, "DROP TABLE t").map_err(|e| e.to_string());
        let _ = tx.send(result);
    });
    let result = rx
        .recv_timeout(Duration::from_secs(30))
        .expect("DROP TABLE on a cyclic overflow chain did not terminate");
    let err = result.expect_err("DROP TABLE on a cyclic overflow chain must fail");
    assert!(
        err.contains("orrupt"),
        "expected a corruption error, got: {err}"
    );
}
