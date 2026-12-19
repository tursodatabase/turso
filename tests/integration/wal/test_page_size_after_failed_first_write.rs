//! Regression tests for https://github.com/tursodatabase/turso/issues/12941
//!
//! When the write or the fsync of page 1 of a new database fails, the retry must
//! write page 1 again. The page size is fixed when a pager builds page 1, also
//! when the write fails, as in SQLite (`BTS_PAGESIZE_FIXED` in btree.c). All
//! connections of a `Database` share the pager state, as with the shared cache
//! of SQLite, so `PRAGMA page_size` after that has no effect on any of them.

use std::sync::Arc;

use turso_core::{ConnectOpts, Connection, Database, SessionRole, StepResult};
use turso_sqlite::SqliteDialect;

use crate::queued_io::{QueuedIo, QueuedIoOpKind};
use crate::unreliable_io::UnreliableIo;

fn connect(db: &Arc<Database>) -> Arc<Connection> {
    db.connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap()
}

fn rows(conn: &Arc<Connection>, sql: &str) -> Result<Vec<String>, String> {
    let mut stmt = conn.prepare(sql).map_err(|e| e.to_string())?;
    let rows = stmt.run_collect_rows().map_err(|e| e.to_string())?;
    Ok(rows
        .into_iter()
        .map(|row| {
            row.iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect())
}

fn create_table(conn: &Arc<Connection>) -> turso_core::Result<()> {
    conn.execute("CREATE TABLE t(x)")
}

/// Runs [`retry_after_failed_first_write`] with no `PRAGMA page_size`, and
/// with a smaller and a larger page size.
fn retry_with_each_page_size(
    name: &str,
    inject_fault: fn(&QueuedIo),
    first_write: fn(&Arc<Connection>) -> turso_core::Result<()>,
) {
    for page_size in [None, Some(1024), Some(8192)] {
        retry_after_failed_first_write(name, inject_fault, first_write, page_size);
    }
}

/// `inject_fault` makes the write or the fsync of page 1 fail in `first_write`.
/// Then the test sets the page size (if `page_size` is given), which has no
/// effect, retries, and checks the database before and after a power loss.
fn retry_after_failed_first_write(
    name: &str,
    inject_fault: fn(&QueuedIo),
    first_write: fn(&Arc<Connection>) -> turso_core::Result<()>,
    page_size: Option<u32>,
) {
    let path = format!("retry_after_{name}_{page_size:?}.db");
    let unreliable = Arc::new(UnreliableIo::new());
    let queued = Arc::new(QueuedIo::new_with_io(unreliable.clone()));
    let db = Database::open_file(queued.clone(), &path, Arc::new(SqliteDialect)).unwrap();
    let conn = connect(&db);
    conn.execute("PRAGMA synchronous = FULL").unwrap();
    inject_fault(&queued);
    first_write(&conn).unwrap_err();
    if let Some(page_size) = page_size {
        conn.execute(format!("PRAGMA page_size = {page_size}"))
            .unwrap();
    }
    let page_size = 4096;
    conn.execute("CREATE TABLE t(x)").unwrap();
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    assert_eq!(rows(&conn, "SELECT x FROM t"), Ok(vec!["1".to_string()]));
    assert_eq!(
        rows(&conn, "PRAGMA page_size"),
        Ok(vec![page_size.to_string()])
    );
    assert_eq!(
        rows(&conn, "PRAGMA integrity_check"),
        Ok(vec!["ok".to_string()])
    );
    let conn2 = connect(&db);
    assert_eq!(rows(&conn2, "SELECT x FROM t"), Ok(vec!["1".to_string()]));

    // The retry wrote and fsynced page 1 before the first commit to the WAL.
    let durable_db = unreliable
        .durable_files()
        .get(&path)
        .map_or(0, |bytes| bytes.len());
    assert!(
        durable_db >= page_size as usize,
        "page 1 is not durable in the database file: {durable_db} bytes"
    );
    let (dir, recovered) = unreliable.crash_now_and_recover(&path).unwrap();
    assert_eq!(
        rows(&recovered, "SELECT x FROM t"),
        Ok(vec!["1".to_string()])
    );
    assert_eq!(
        rows(&recovered, "PRAGMA page_size"),
        Ok(vec![page_size.to_string()])
    );
    assert_eq!(
        rows(&recovered, "PRAGMA integrity_check"),
        Ok(vec!["ok".to_string()])
    );
    let sqlite = rusqlite::Connection::open(dir.path().join("recovered.db")).unwrap();
    let x: i64 = sqlite
        .query_row("SELECT x FROM t", [], |row| row.get(0))
        .unwrap();
    assert_eq!(x, 1);
}

/// The write of page 1 fails when it completes.
#[test]
fn retry_after_failed_page_1_write() {
    retry_with_each_page_size(
        "failed_write",
        |io| io.fail_next_request(QueuedIoOpKind::Pwrite),
        create_table,
    );
}

/// The write of page 1 fails when it is submitted.
#[test]
fn retry_after_failed_page_1_write_submit() {
    retry_with_each_page_size(
        "failed_write_submit",
        |io| io.fail_next_submit(QueuedIoOpKind::Pwrite),
        create_table,
    );
}

/// The fsync of page 1 fails.
#[test]
fn retry_after_failed_page_1_fsync() {
    retry_with_each_page_size(
        "failed_fsync",
        |io| io.fail_next_request(QueuedIoOpKind::Sync),
        create_table,
    );
}

/// The fsync of page 1 fails when it is submitted, after the write of page 1
/// completed.
#[test]
fn retry_after_failed_page_1_fsync_submit() {
    retry_with_each_page_size(
        "failed_fsync_submit",
        |io| io.fail_next_submit(QueuedIoOpKind::Sync),
        create_table,
    );
}

/// The write or the fsync of page 1 fails in `wal_insert_begin`, which does not
/// roll back. The retry must still write page 1 again.
#[test]
fn retry_after_failed_page_1_write_in_wal_insert_begin() {
    let wal_insert_begin = |conn: &Arc<Connection>| conn.wal_insert_begin();
    retry_with_each_page_size(
        "wal_insert_begin_failed_write",
        |io| io.fail_next_request(QueuedIoOpKind::Pwrite),
        wal_insert_begin,
    );
    retry_with_each_page_size(
        "wal_insert_begin_failed_fsync",
        |io| io.fail_next_request(QueuedIoOpKind::Sync),
        wal_insert_begin,
    );
    retry_with_each_page_size(
        "wal_insert_begin_failed_fsync_submit",
        |io| io.fail_next_submit(QueuedIoOpKind::Sync),
        wal_insert_begin,
    );
}

/// Steps `CREATE TABLE t(x)` until the write (`Pwrite`) or the fsync (`Sync`) of
/// page 1 waits in the queue.
fn start_first_write(
    conn: &Arc<Connection>,
    queued: &QueuedIo,
    path: &str,
    kind: QueuedIoOpKind,
) -> turso_core::Statement {
    let mut stmt = conn.prepare("CREATE TABLE t(x)").unwrap();
    loop {
        match stmt.step().unwrap() {
            StepResult::IO => {
                let page_1_io_pending = queued
                    .pending_events()
                    .iter()
                    .any(|event| event.kind == kind && event.path == path);
                if page_1_io_pending {
                    return stmt;
                }
                queued.step_one().unwrap();
            }
            result => panic!("CREATE TABLE ended before page 1 was written: {result:?}"),
        }
    }
}

/// `PRAGMA page_size` runs while the write or the fsync of page 1 waits, on the
/// writing connection (`same_connection`) or on another one. Page 1 is already
/// built with 4096 bytes, so the PRAGMA has no effect, as in SQLite.
fn page_size_during_first_write(page_size: u32, kind: QueuedIoOpKind, same_connection: bool) {
    let path = format!("page_size_during_first_write_{page_size}_{kind:?}_{same_connection}.db");
    let queued = Arc::new(QueuedIo::new());
    let db = Database::open_file(queued.clone(), &path, Arc::new(SqliteDialect)).unwrap();
    let writer = connect(&db);
    let other = connect(&db);
    let mut stmt = start_first_write(&writer, &queued, &path, kind);
    let pragma_conn = if same_connection { &writer } else { &other };
    pragma_conn
        .execute(format!("PRAGMA page_size = {page_size}"))
        .unwrap();
    loop {
        match stmt.step().unwrap() {
            StepResult::IO => {
                queued.drain_all().unwrap();
            }
            StepResult::Done => break,
            result => panic!("unexpected step result: {result:?}"),
        }
    }
    drop(stmt);
    writer.execute("INSERT INTO t VALUES (1)").unwrap();
    for conn in [&writer, &other, &connect(&db)] {
        assert_eq!(rows(conn, "SELECT x FROM t"), Ok(vec!["1".to_string()]));
        assert_eq!(rows(conn, "PRAGMA page_size"), Ok(vec!["4096".to_string()]));
        assert_eq!(
            rows(conn, "PRAGMA integrity_check"),
            Ok(vec!["ok".to_string()])
        );
    }
}

#[test]
fn page_size_during_first_write_on_writer() {
    for page_size in [1024, 8192] {
        for kind in [QueuedIoOpKind::Pwrite, QueuedIoOpKind::Sync] {
            page_size_during_first_write(page_size, kind, true);
        }
    }
}

#[test]
fn page_size_during_first_write_on_other_connection() {
    for page_size in [1024, 8192] {
        for kind in [QueuedIoOpKind::Pwrite, QueuedIoOpKind::Sync] {
            page_size_during_first_write(page_size, kind, false);
        }
    }
}

/// The writing statement and connection are dropped while the write or the
/// fsync of page 1 waits. The rollback must not forget the write: it can still
/// put a 4096-byte page 1 in the file, so `PRAGMA page_size` on another
/// connection has no effect, and that connection writes page 1 with 4096 bytes.
#[test]
fn page_size_after_writer_dropped_during_first_write() {
    for kind in [QueuedIoOpKind::Pwrite, QueuedIoOpKind::Sync] {
        let path = format!("page_size_after_writer_dropped_{kind:?}.db");
        let queued = Arc::new(QueuedIo::new());
        let db = Database::open_file(queued.clone(), &path, Arc::new(SqliteDialect)).unwrap();
        let writer = connect(&db);
        let other = connect(&db);
        let stmt = start_first_write(&writer, &queued, &path, kind);
        drop(stmt);
        drop(writer);
        other.execute("PRAGMA page_size = 1024").unwrap();
        queued.drain_all().unwrap();
        other.execute("CREATE TABLE t(x)").unwrap();
        other.execute("INSERT INTO t VALUES (1)").unwrap();
        for conn in [&other, &connect(&db)] {
            assert_eq!(rows(conn, "SELECT x FROM t"), Ok(vec!["1".to_string()]));
            assert_eq!(rows(conn, "PRAGMA page_size"), Ok(vec!["4096".to_string()]));
            assert_eq!(
                rows(conn, "PRAGMA integrity_check"),
                Ok(vec!["ok".to_string()])
            );
        }
    }
}

/// The write of page 1 fails in `wal_insert_begin`, which does not roll back,
/// and then the connection closes. `PRAGMA page_size` on another connection has
/// no effect, and that connection writes page 1 with 4096 bytes.
#[test]
fn page_size_after_writer_closed_after_failed_first_write() {
    let path = "page_size_after_writer_closed_after_failed_first_write.db";
    let queued = Arc::new(QueuedIo::new());
    let db = Database::open_file(queued.clone(), path, Arc::new(SqliteDialect)).unwrap();
    let writer = connect(&db);
    queued.fail_next_request(QueuedIoOpKind::Pwrite);
    writer.wal_insert_begin().unwrap_err();
    drop(writer);
    let other = connect(&db);
    other.execute("PRAGMA page_size = 1024").unwrap();
    other.execute("CREATE TABLE t(x)").unwrap();
    other.execute("INSERT INTO t VALUES (1)").unwrap();
    for conn in [&other, &connect(&db)] {
        assert_eq!(rows(conn, "SELECT x FROM t"), Ok(vec!["1".to_string()]));
        assert_eq!(rows(conn, "PRAGMA page_size"), Ok(vec!["4096".to_string()]));
        assert_eq!(
            rows(conn, "PRAGMA integrity_check"),
            Ok(vec!["ok".to_string()])
        );
    }
}

/// The writing connection closes while the write of page 1 waits, and then the
/// write fails. `PRAGMA page_size` on another connection has no effect, and that
/// connection writes page 1 with 4096 bytes.
#[test]
fn page_size_after_writer_dropped_and_first_write_failed() {
    let path = "page_size_after_writer_dropped_and_first_write_failed.db";
    let queued = Arc::new(QueuedIo::new());
    let db = Database::open_file(queued.clone(), path, Arc::new(SqliteDialect)).unwrap();
    let writer = connect(&db);
    let other = connect(&db);
    queued.fail_next_request(QueuedIoOpKind::Pwrite);
    let stmt = start_first_write(&writer, &queued, path, QueuedIoOpKind::Pwrite);
    drop(stmt);
    drop(writer);
    queued.drain_all().unwrap();
    other.execute("PRAGMA page_size = 1024").unwrap();
    other.execute("CREATE TABLE t(x)").unwrap();
    other.execute("INSERT INTO t VALUES (1)").unwrap();
    for conn in [&other, &connect(&db)] {
        assert_eq!(rows(conn, "SELECT x FROM t"), Ok(vec!["1".to_string()]));
        assert_eq!(rows(conn, "PRAGMA page_size"), Ok(vec!["4096".to_string()]));
        assert_eq!(
            rows(conn, "PRAGMA integrity_check"),
            Ok(vec!["ok".to_string()])
        );
    }
}

/// Steps `stmt` to the end, and runs the queued I/O when it waits.
fn finish(stmt: &mut turso_core::Statement, queued: &QueuedIo) {
    loop {
        match stmt.step().unwrap() {
            StepResult::IO => {
                queued.drain_all().unwrap();
            }
            StepResult::Done => break,
            result => panic!("unexpected step result: {result:?}"),
        }
    }
}

/// Another connection starts its first write while the write or the fsync of
/// page 1 by the first connection waits. It waits for that I/O and does not
/// build a second page 1, so only one write of page 1 can be pending.
#[test]
fn first_write_on_other_connection_waits_for_page_1_io() {
    for kind in [QueuedIoOpKind::Pwrite, QueuedIoOpKind::Sync] {
        let path = format!("first_write_waits_for_page_1_io_{kind:?}.db");
        let queued = Arc::new(QueuedIo::new());
        let db = Database::open_file(queued.clone(), &path, Arc::new(SqliteDialect)).unwrap();
        let writer = connect(&db);
        let other = connect(&db);
        let mut writer_stmt = start_first_write(&writer, &queued, &path, kind);
        let mut other_stmt = other.prepare("CREATE TABLE u(y)").unwrap();
        assert!(matches!(other_stmt.step().unwrap(), StepResult::IO));
        let page_1_ios = queued
            .pending_events()
            .iter()
            .filter(|event| event.path == path)
            .count();
        assert_eq!(page_1_ios, 1, "the other connection queued more page 1 I/O");
        finish(&mut writer_stmt, &queued);
        drop(writer_stmt);
        // The read snapshot of the other statement is older than the first commit.
        drop(other_stmt);
        other.execute("CREATE TABLE u(y)").unwrap();
        for conn in [&writer, &other, &connect(&db)] {
            assert_eq!(
                rows(conn, "SELECT count(*) FROM t, u"),
                Ok(vec!["0".to_string()])
            );
            assert_eq!(
                rows(conn, "PRAGMA integrity_check"),
                Ok(vec!["ok".to_string()])
            );
        }
    }
}

/// A temporary table of a query on an empty database has its own page 1, in the
/// buffer pool of the database. `PRAGMA page_size` after that query must still
/// apply to the database.
#[test]
fn page_size_after_temporary_table_on_empty_database() {
    for page_size in [1024, 8192] {
        let path = format!("page_size_after_temporary_table_{page_size}.db");
        let queued = Arc::new(QueuedIo::new());
        let db = Database::open_file(queued.clone(), &path, Arc::new(SqliteDialect)).unwrap();
        let conn = connect(&db);
        assert_eq!(
            rows(&conn, "SELECT 1 UNION SELECT 2"),
            Ok(vec!["1".to_string(), "2".to_string()])
        );
        conn.execute(format!("PRAGMA page_size = {page_size}"))
            .unwrap();
        // A temporary table with many pages of the new page size, while the
        // database is still empty.
        let union =
            "SELECT count(*) FROM (SELECT value FROM generate_series(1, 2000) UNION SELECT 1)";
        assert_eq!(rows(&conn, union), Ok(vec!["2000".to_string()]));
        create_table(&conn).unwrap();
        conn.execute("INSERT INTO t SELECT value FROM generate_series(1, 2000)")
            .unwrap();
        assert_eq!(
            rows(&conn, "SELECT count(*), sum(x) FROM t"),
            Ok(vec!["2000|2001000".to_string()])
        );
        assert_eq!(
            rows(&conn, "PRAGMA page_size"),
            Ok(vec![page_size.to_string()])
        );
        assert_eq!(
            rows(&conn, "PRAGMA integrity_check"),
            Ok(vec!["ok".to_string()])
        );
        assert_eq!(rows(&conn, union), Ok(vec!["2000".to_string()]));
        assert_eq!(
            rows(&connect(&db), "SELECT count(*) FROM t"),
            Ok(vec!["2000".to_string()])
        );
    }
}
