//! Tests that run a prepared statement again after a change that its cursors must see.

use super::test_db::MvccTestDbNoConn;
use crate::common::ExecRows;
use crate::queued_io::QueuedIo;
use std::sync::Arc;
use turso_core::{DatabaseOpts, StepResult, Value};

#[test]
fn prepared_insert_uses_sort_order_of_recreated_index() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)")
        .unwrap();
    // The insert opens a cursor on this index, but it adds no entry.
    conn.execute("CREATE INDEX t_v ON t(v) WHERE v < 0")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let root_page = || -> Vec<(i64,)> {
        conn.exec_rows("SELECT rootpage FROM sqlite_schema WHERE name = 't_v'")
    };
    let old_root_page = root_page();

    let mut insert = conn.prepare("INSERT INTO t(v) VALUES (1), (2)").unwrap();
    insert.run_ignore_rows().unwrap();
    insert.reset().unwrap();
    conn.execute("DELETE FROM t").unwrap();

    conn.execute("DROP INDEX t_v").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    conn.execute("CREATE INDEX t_v ON t(v DESC)").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert_eq!(root_page(), old_root_page);

    insert.run_ignore_rows().unwrap();
    let rows: Vec<(i64,)> =
        conn.exec_rows("SELECT v FROM t INDEXED BY t_v WHERE v > 0 ORDER BY v DESC");
    assert_eq!(rows, [(2,), (1,)]);
}

#[test]
fn prepared_select_reads_rows_committed_after_its_last_run() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)")
        .unwrap();
    conn.execute("CREATE INDEX t_v ON t(v)").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 10)").unwrap();
    let mut select = conn
        .prepare("SELECT id FROM t INDEXED BY t_v WHERE v >= 10 ORDER BY v")
        .unwrap();
    let int = |v| vec![Value::from_i64(v)];
    assert_eq!(select.run_collect_rows().unwrap(), [int(1)]);

    let other = db.connect();
    other.execute("INSERT INTO t VALUES (2, 20)").unwrap();
    select.reset().unwrap();
    assert!(matches!(select.step().unwrap(), StepResult::Row));
    select.reset().unwrap();
    assert_eq!(select.run_collect_rows().unwrap(), [int(1), int(2)]);

    select.reset().unwrap();

    other.execute("DELETE FROM t WHERE id = 1").unwrap();
    assert_eq!(select.run_collect_rows().unwrap(), [int(2)]);
}

#[test]
fn prepared_select_reads_rows_of_checkpoint_after_its_last_run() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    let mut select = conn.prepare("SELECT id FROM t").unwrap();
    let int = |v| vec![Value::from_i64(v)];
    // The table has no B-tree yet, so the statement keeps its cursor.
    assert_eq!(select.run_collect_rows().unwrap(), [int(1)]);
    select.reset().unwrap();

    conn.execute("INSERT INTO t VALUES (2)").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert_eq!(select.run_collect_rows().unwrap(), [int(1), int(2)]);
}

#[test]
fn reset_gives_btree_cursor_of_mvcc_cursor_to_pool() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let mut select = conn.prepare("SELECT id FROM t").unwrap();
    let pool_len = conn.get_pager().cursor_pool_len();
    // The row is in the B-tree, so the statement opens a B-tree cursor.
    assert_eq!(
        select.run_collect_rows().unwrap(),
        [vec![Value::from_i64(1)]]
    );
    select.reset().unwrap();
    assert_eq!(conn.get_pager().cursor_pool_len(), pool_len.max(1));
}

#[test]
fn detach_closes_database_of_reset_statement() {
    let db = MvccTestDbNoConn::new_with_random_db_with_opts(DatabaseOpts::new().with_attach(true));
    let dir = tempfile::TempDir::new().unwrap();
    let conn = db.connect();
    conn.execute(format!(
        "ATTACH '{}' AS aux",
        dir.path().join("aux.db").display()
    ))
    .unwrap();
    conn.execute("PRAGMA aux.journal_mode = 'mvcc'").unwrap();
    conn.execute("CREATE TABLE aux.t(a)").unwrap();
    conn.execute("INSERT INTO aux.t VALUES (1)").unwrap();
    let mut select = conn.prepare("SELECT a FROM aux.t").unwrap();
    select.run_ignore_rows().unwrap();
    select.reset().unwrap();

    let aux = conn.get_database_id_by_name("aux").unwrap();
    let store = Arc::downgrade(&conn.mv_store_for_db(aux).unwrap());
    conn.execute("DETACH aux").unwrap();
    assert!(store.upgrade().is_none(), "the statement keeps aux open");
}

#[test]
fn scan_abandoned_at_a_page_read_runs_again_from_the_start() {
    assert_eq!(
        run_again_after_abandoned_page_read("SELECT count(*) FROM t WHERE id > -1 OR id < 0"),
        [[Value::from_i64(500)]]
    );
}

#[test]
fn seek_abandoned_at_a_page_read_runs_again_from_the_root() {
    assert_eq!(
        run_again_after_abandoned_page_read("SELECT id FROM t WHERE id = 7"),
        [[Value::from_i64(7)]]
    );
}

/// Resets a run of `sql` that waits for a page, and runs it again in the same transaction.
fn run_again_after_abandoned_page_read(sql: &str) -> Vec<Vec<Value>> {
    let db =
        MvccTestDbNoConn::new_with_random_db_and_io(Arc::new(QueuedIo::new()), DatabaseOpts::new());
    let conn = db.connect();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("INSERT INTO t SELECT value FROM generate_series(1, 500)")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let mut stmt = conn.prepare(sql).unwrap();
    conn.execute("BEGIN CONCURRENT").unwrap();
    conn.get_pager().clear_page_cache(false);
    assert!(matches!(stmt.step().unwrap(), StepResult::IO));
    stmt.reset().unwrap();
    stmt.run_collect_rows().unwrap()
}
