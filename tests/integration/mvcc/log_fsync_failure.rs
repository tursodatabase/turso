//! Failures of an fsync of the MVCC logical log, and commits that a statement
//! reset drops between the logical-log append and the end of the commit.

use std::sync::Arc;

use turso_core::mvcc::database::CommitYieldPoint;
use turso_core::mvcc::yield_hooks::YieldPointMarker;
use turso_core::{ConnectOpts, Database, DatabaseOpts, OpenFlags, SessionRole, StepResult};
use turso_sqlite::SqliteDialect;

use super::checkpoint::{get_rows, FixedYieldInjector};
use super::test_db::MvccTestDbNoConn;
use crate::unreliable_io::{SyncFailure, UnreliableIo};

/// With `data_sync_retry` off, a failed fsync of the logical log stops the
/// process, however the I/O backend reports the failure. After a failed fsync
/// the kernel can drop the dirty pages of the log. The commits that come next
/// append after the lost frame, and their fsyncs succeed. Recovery stops at the
/// lost frame, so it would lose these commits, which returned Ok.
#[test]
fn failed_logical_log_fsync_in_commit_panics_with_data_sync_retry_off() {
    for failure in [
        SyncFailure::Completion,
        SyncFailure::Deferred,
        SyncFailure::Returned,
        SyncFailure::ReturnedByVfs,
    ] {
        let db_path_sim = format!("failed-log-fsync-{failure:?}.db");
        let io = Arc::new(UnreliableIo::new());
        let db = Database::open_file_with_flags(
            io.clone(),
            &db_path_sim,
            OpenFlags::default(),
            DatabaseOpts::new().with_mvcc(true),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute("PRAGMA synchronous=FULL").unwrap();
        conn.execute("CREATE TABLE t(x)").unwrap();

        io.fail_next_sync_dropping_writes(&format!("{db_path_sim}-log"), failure);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut acked = Vec::new();
            for x in 1..=3 {
                if conn.execute(format!("INSERT INTO t VALUES ({x})")).is_ok() {
                    acked.push(x.to_string());
                }
            }
            acked
        }));
        let panic = match result {
            Err(panic) => panic,
            Ok(acked) => {
                let recovered = io
                    .crash_now_and_recover(&db_path_sim)
                    .map(|(_dir, conn)| get_rows(&conn, "SELECT x FROM t"));
                panic!(
                    "{failure:?}: the commits did not panic. Ok commits: {acked:?}, \
                     rows after power loss: {recovered:?}"
                );
            }
        };
        let message = panic
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| panic.downcast_ref::<&str>().copied())
            .unwrap_or_default();
        assert!(
            message.contains("fsync error (data_sync_retry=off)"),
            "{failure:?}: unexpected panic message: {message}"
        );
    }
}

/// With `data_sync_retry` on, a failed fsync of the logical log returns an
/// error and the database keeps working. The kernel keeps the dirty pages, so
/// the next fsync makes the log durable, and no commit that returned Ok is lost
/// after a power loss.
#[test]
fn failed_logical_log_fsync_in_commit_returns_error_with_data_sync_retry_on() {
    let db_path_sim = "failed-log-fsync-retry.db";
    let io = Arc::new(UnreliableIo::new());
    let db = Database::open_file_with_flags(
        io.clone(),
        db_path_sim,
        OpenFlags::default(),
        DatabaseOpts::new().with_mvcc(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("PRAGMA synchronous=FULL").unwrap();
    conn.execute("PRAGMA data_sync_retry=1").unwrap();
    conn.execute("CREATE TABLE t(x)").unwrap();

    io.fail_next_sync(&format!("{db_path_sim}-log"), SyncFailure::Deferred);
    let result = conn.execute("INSERT INTO t VALUES (1)");
    assert!(result.is_err(), "the commit returned {result:?}");
    conn.execute("INSERT INTO t VALUES (2)").unwrap();

    let (_dir, recovered) = io.crash_now_and_recover(db_path_sim).unwrap();
    let rows = get_rows(&recovered, "SELECT x FROM t ORDER BY x");
    assert!(
        rows.iter()
            .any(|row| row[0] == turso_core::Value::from_i64(2)),
        "a commit that returned Ok is lost after power loss: {rows:?}"
    );
}

/// A statement reset can drop a commit after its logical-log record is
/// written and before the commit ends. The commit is durable, so the drop
/// finishes it, and it must also publish the schema that the commit changed.
/// Otherwise a checkpoint finds the new table and its index in the log but
/// not in the schema.
#[test]
fn dropped_commit_after_log_append_publishes_schema_change() {
    dropped_ddl_commit_publishes_schema("main");
}

/// The same for an attached database, which keeps the uncommitted schema in
/// the connection until the commit publishes it.
#[test]
fn dropped_attached_commit_after_log_append_publishes_schema_change() {
    dropped_ddl_commit_publishes_schema("aux");
}

fn dropped_ddl_commit_publishes_schema(schema: &str) {
    let db = MvccTestDbNoConn::new_with_random_db_with_opts(DatabaseOpts::new().with_attach(true));
    let aux_dir = tempfile::tempdir().unwrap();
    let aux_path = aux_dir.path().join("aux.db");
    let connect = || {
        let conn = db.connect();
        conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))
            .unwrap();
        conn
    };
    let conn = connect();
    conn.execute(format!("CREATE TABLE {schema}.a(x)")).unwrap();

    let log_written = FixedYieldInjector::new([CommitYieldPoint::LogRecordMarkedWritten.point()]);
    conn.set_yield_injector(Some(log_written.clone()));
    let mut create = conn
        .prepare(format!(
            "CREATE TABLE {schema}.t(id INTEGER PRIMARY KEY, v TEXT UNIQUE)"
        ))
        .unwrap();
    for _ in 0..10_000 {
        match create.step().unwrap() {
            StepResult::IO | StepResult::Yield if log_written.is_empty() => break,
            StepResult::IO | StepResult::Yield => {}
            other => panic!("CREATE TABLE ended before LogRecordMarkedWritten: {other:?}"),
        }
    }
    assert!(log_written.is_empty(), "LogRecordMarkedWritten never fired");
    conn.set_yield_injector(None);
    drop(create);

    let other = connect();
    other
        .execute(format!("PRAGMA {schema}.wal_checkpoint(TRUNCATE)"))
        .unwrap();
    other
        .execute(format!("INSERT INTO {schema}.t VALUES (1, 'one')"))
        .unwrap();
    assert_eq!(
        get_rows(&other, &format!("SELECT id, v FROM {schema}.t")),
        vec![vec![
            turso_core::Value::from_i64(1),
            turso_core::Value::build_text("one")
        ]]
    );
}
