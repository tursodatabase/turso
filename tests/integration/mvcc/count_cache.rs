//! Tests that the count of a table gives the correct result in MVCC mode:
//! rows that are not committed are invisible, committed rows are visible,
//! deletes are reflected, and index rows are not counted.

use crate::common::{ExecRows, TempDatabase};

#[turso_macros::test]
fn test_count_tracks_insert_of_concurrent_transaction(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")?;

    // Tx A opens. It does not write yet, so Tx B can commit.
    conn.execute("BEGIN")?;
    let conn2 = tmp_db.connect_limbo();
    conn2.execute("INSERT INTO t VALUES (2)")?;

    // Tx A inserts row 1 but does not commit.
    conn.execute("INSERT INTO t VALUES (1)")?;

    // The latest snapshot sees only row 2. Row 1 is not committed yet.
    let rows: Vec<(i64,)> = conn2.exec_rows("SELECT COUNT(*) FROM t");
    assert_eq!(rows, vec![(1,)]);

    // Tx A commits row 1.
    conn.execute("COMMIT")?;
    let rows: Vec<(i64,)> = conn2.exec_rows("SELECT COUNT(*) FROM t");
    assert_eq!(rows, vec![(2,)]);

    Ok(())
}

#[turso_macros::test]
fn test_count_reflects_deletes_and_index_rows(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, x)")?;
    conn.execute("CREATE INDEX idx_t_x ON t(x)")?;
    conn.execute("INSERT INTO t VALUES (1, 10)")?;
    conn.execute("INSERT INTO t VALUES (2, 20)")?;
    conn.execute("DELETE FROM t WHERE id = 1")?;

    // The count covers table rows only; index rows are not counted.
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT COUNT(*) FROM t");
    assert_eq!(rows, vec![(1,)]);

    Ok(())
}

#[turso_macros::test]
fn test_count_ignores_cache_while_transaction_has_uncommitted_writes(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")?;
    conn.execute("INSERT INTO t VALUES (1)")?;
    conn.execute("INSERT INTO t VALUES (2)")?;
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;

    // Prime the count cache with the committed count.
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT COUNT(*) FROM t");
    assert_eq!(rows, vec![(2,)]);

    // Uncommitted writes must not reuse or replace the cached committed count.
    conn.execute("BEGIN")?;
    conn.execute("INSERT INTO t VALUES (3)")?;
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT COUNT(*) FROM t");
    assert_eq!(rows, vec![(3,)]);

    let conn2 = tmp_db.connect_limbo();
    let rows: Vec<(i64,)> = conn2.exec_rows("SELECT COUNT(*) FROM t");
    assert_eq!(rows, vec![(2,)]);

    conn.execute("ROLLBACK")?;
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT COUNT(*) FROM t");
    assert_eq!(rows, vec![(2,)]);

    Ok(())
}
