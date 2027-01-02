//! Tests that the count of a table gives the correct result in MVCC mode:
//! rows that are not committed are invisible, committed rows are visible,
//! deletes are reflected, and index rows are not counted.

use super::checkpoint::get_rows;
use super::test_db::MvccTestDbNoConn;
use crate::common::{ExecRows, TempDatabase};
use turso_core::Value;
use turso_core::MAIN_DB_ID;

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

/// A snapshot that begins after a writer's commit timestamp sees the writer's
/// rows speculatively while the writer is Preparing. The cache seeded by an
/// older snapshot must not answer the newer snapshot.
#[test]
fn test_count_snapshot_after_preparing_commit_sees_rows() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let writer = db.connect();
    writer
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();

    writer.execute("BEGIN CONCURRENT").unwrap();
    writer.execute("INSERT INTO t VALUES (1)").unwrap();
    let writer_tx_id = writer.get_mv_tx().unwrap().0;

    // An older snapshot must see 0 rows and would seed the cache with 0.
    let old = db.connect();
    old.execute("BEGIN CONCURRENT").unwrap();
    let rows = get_rows(&old, "SELECT COUNT(*) FROM t");
    assert_eq!(rows, vec![vec![Value::from_i64(0)]]);

    // The writer gets a commit timestamp newer than the old snapshot but
    // stays Preparing, so the old snapshot still sees 0 rows.
    let mvcc_store = db.get_mvcc_store();
    mvcc_store.start_commit_for_testing(writer_tx_id);

    // A snapshot that starts after the writer's commit timestamp sees its row.
    let new = db.connect();
    new.execute("BEGIN CONCURRENT").unwrap();
    let rows = get_rows(&new, "SELECT COUNT(*) FROM t");
    assert_eq!(rows, vec![vec![Value::from_i64(1)]]);

    mvcc_store.rollback_tx(writer_tx_id, writer.get_pager(), &writer, MAIN_DB_ID);
    let _ = old.execute("ROLLBACK");
    let _ = new.execute("ROLLBACK");
}
