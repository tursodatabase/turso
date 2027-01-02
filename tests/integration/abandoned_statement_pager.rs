#![cfg(feature = "io_memory_yield")]

//! Regression tests for write statements abandoned (dropped) at an I/O
//! boundary mid-mutation (#7682).
//!
//! An abandoned partial write must never reach disk. On this branch that is
//! enforced at COMMIT: abandoning an unfinished write statement inside an
//! explicit transaction marks the transaction rollback-only, so a later
//! COMMIT rolls everything back and returns an error instead of persisting a
//! half-applied statement. These tests iterate over every I/O boundary of the
//! abandoned statement and assert that, whatever point it was abandoned at,
//! the database ends up intact (original rows, integrity_check ok, table and
//! index in agreement) and the connection stays usable afterwards.

use std::sync::Arc;

use turso_core::{
    ConnectOpts, Connection, Database, LimboError, MemoryYieldIO, SessionRole, StepResult, IO,
};
use turso_sqlite::SqliteDialect;

fn open_conn(io: Arc<MemoryYieldIO>, path: &str) -> Arc<Connection> {
    Database::open_file(io, path, Arc::new(SqliteDialect))
        .unwrap()
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap()
}

fn integrity_check(conn: &Arc<Connection>) -> Vec<String> {
    conn.prepare("PRAGMA integrity_check")
        .unwrap()
        .run_collect_rows()
        .unwrap()
        .into_iter()
        .map(|row| row[0].to_string())
        .collect()
}

fn ids(conn: &Arc<Connection>, sql: &str) -> Vec<i64> {
    conn.prepare(sql)
        .unwrap()
        .run_collect_rows()
        .unwrap()
        .into_iter()
        .map(|row| row[0].as_int().unwrap())
        .collect()
}

fn expect_unfinished_write_commit_error(result: turso_core::Result<()>, context: &str) {
    let err = result.expect_err(context);
    assert!(
        matches!(&err, LimboError::TxError(message) if message.contains("unfinished write statement was abandoned")),
        "{context}: expected unfinished-write TxError, got {err:?}"
    );
}

/// Steps `sql` until the `target_io`-th `StepResult::IO`, completes that I/O,
/// then drops the statement without stepping it again. Returns false if the
/// statement finished before reaching `target_io` I/Os.
#[must_use]
fn abandon_statement_after_io_completion(
    conn: &Arc<Connection>,
    io: &Arc<MemoryYieldIO>,
    sql: &str,
    target_io: usize,
) -> bool {
    let mut stmt = conn.prepare(sql).unwrap();
    let mut io_count = 0;

    loop {
        match stmt.step().unwrap() {
            StepResult::IO => {
                io_count += 1;
                io.step().unwrap();
                if io_count == target_io {
                    drop(stmt);
                    return true;
                }
            }
            StepResult::Done => return false,
            StepResult::Yield => {}
            other => panic!("unexpected step result while abandoning statement: {other:?}"),
        }
    }
}

/// Steps `sql` until the `target_io`-th `StepResult::IO` and drops the
/// statement while that I/O is still pending. Returns false if the statement
/// finished before reaching `target_io` I/Os.
#[must_use]
fn abandon_statement_before_io_completion(
    conn: &Arc<Connection>,
    io: &Arc<MemoryYieldIO>,
    sql: &str,
    target_io: usize,
) -> bool {
    let mut stmt = conn.prepare(sql).unwrap();
    let mut io_count = 0;

    loop {
        match stmt.step().unwrap() {
            StepResult::IO => {
                io_count += 1;
                if io_count == target_io {
                    drop(stmt);
                    return true;
                }
                io.step().unwrap();
            }
            StepResult::Done => return false,
            StepResult::Yield => {}
            other => panic!("unexpected step result while abandoning statement: {other:?}"),
        }
    }
}

fn seed_indexed_overflow_rows(conn: &Arc<Connection>, payload: &str) {
    conn.execute("PRAGMA journal_mode = 'wal'").unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, x, b TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX t_x ON t(x)").unwrap();
    for id in 1..=8 {
        conn.execute(format!("INSERT INTO t VALUES({id}, {id}, '{payload}')"))
            .unwrap();
    }
    conn.execute("DELETE FROM t WHERE id = 1").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
}

/// Abandoning an INSERT with overflow pages mid-I/O must not poison the
/// freelist. A user savepoint rollback restores the pre-statement page state,
/// but the transaction stays rollback-only, so COMMIT is rejected and rolls
/// everything back. Afterwards the connection must be fully usable and the
/// freelist intact.
#[test]
fn test_abandoned_insert_savepoint_rollback_preserves_freelist() {
    for target_io in 1..=512 {
        let io = Arc::new(MemoryYieldIO::new());
        let temp_dir = tempfile::TempDir::new().unwrap();
        let path = temp_dir
            .path()
            .join(format!("abandoned-overflow-insert-{target_io}.db"));
        let path = path.to_str().unwrap();

        {
            let conn = open_conn(io.clone(), path);
            conn.execute("PRAGMA page_size=512").unwrap();
            conn.execute("PRAGMA journal_mode = 'wal'").unwrap();
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, b BLOB)")
                .unwrap();
            conn.execute(
                "INSERT INTO t VALUES
                 (1, zeroblob(50000)),
                 (2, zeroblob(50000)),
                 (3, zeroblob(50000)),
                 (4, zeroblob(50000)),
                 (5, zeroblob(50000))",
            )
            .unwrap();
            conn.execute("DELETE FROM t WHERE id IN (2,3,4)").unwrap();
        }

        let conn = open_conn(io.clone(), path);
        conn.execute("BEGIN").unwrap();
        conn.execute("SAVEPOINT s").unwrap();

        if !abandon_statement_before_io_completion(
            &conn,
            &io,
            "INSERT INTO t VALUES (100, zeroblob(50000))",
            target_io,
        ) {
            conn.execute("ROLLBACK").unwrap();
            assert!(
                target_io > 1,
                "INSERT finished without any I/O; the abandonment sweep never ran"
            );
            break;
        }

        conn.execute("ROLLBACK TO s").unwrap();
        conn.execute("RELEASE s").unwrap();

        let rows = conn
            .prepare("SELECT id, length(b) FROM t ORDER BY id")
            .unwrap()
            .run_collect_rows()
            .unwrap()
            .into_iter()
            .map(|row| (row[0].as_int().unwrap(), row[1].as_int().unwrap()))
            .collect::<Vec<_>>();
        assert_eq!(
            rows,
            vec![(1, 50000), (5, 50000)],
            "target_io={target_io}: abandoned INSERT changed visible table rows"
        );

        conn.execute("INSERT INTO t VALUES (200, zeroblob(50000))")
            .unwrap();
        // The abandoned writer had no statement savepoint, so the transaction
        // is rollback-only even after ROLLBACK TO s undid its pages.
        expect_unfinished_write_commit_error(
            conn.execute("COMMIT"),
            &format!("target_io={target_io}: COMMIT after abandoned INSERT"),
        );

        assert_eq!(
            ids(&conn, "SELECT id FROM t ORDER BY id"),
            vec![1, 5],
            "target_io={target_io}: rejected COMMIT must roll back the whole transaction"
        );

        // The connection must be usable again and the freelist intact.
        conn.execute("INSERT INTO t VALUES (200, zeroblob(50000))")
            .unwrap();
        assert_eq!(
            ids(&conn, "SELECT id FROM t ORDER BY id"),
            vec![1, 5, 200],
            "target_io={target_io}: post-rollback INSERT missing"
        );
        assert_eq!(
            integrity_check(&conn),
            vec!["ok"],
            "target_io={target_io}: abandoned INSERT poisoned freelist state"
        );
    }
}

#[test]
fn test_abandoned_delete_does_not_poison_next_delete() {
    let payload = "x".repeat(20_000);

    for target_io in 1..=128 {
        let io = Arc::new(MemoryYieldIO::new());
        let temp_dir = tempfile::TempDir::new().unwrap();
        let path = temp_dir
            .path()
            .join(format!("abandoned-delete-{target_io}.db"));
        let path = path.to_str().unwrap();

        {
            let conn = open_conn(io.clone(), path);
            seed_indexed_overflow_rows(&conn, &payload);
        }

        let conn = open_conn(io.clone(), path);
        conn.execute("BEGIN").unwrap();

        if !abandon_statement_after_io_completion(
            &conn,
            &io,
            "DELETE FROM t WHERE id IN (2,3)",
            target_io,
        ) {
            conn.execute("ROLLBACK").unwrap();
            assert!(
                target_io > 1,
                "DELETE finished without any I/O; the abandonment sweep never ran"
            );
            break;
        }

        // The abandoned DELETE's partial effects stay in the uncommitted
        // transaction; a later statement in the same transaction must still
        // execute without corrupting anything.
        conn.execute("DELETE FROM t WHERE id = 4").unwrap();
        expect_unfinished_write_commit_error(
            conn.execute("COMMIT"),
            &format!("target_io={target_io}: COMMIT after abandoned DELETE"),
        );

        assert_eq!(
            ids(&conn, "SELECT id FROM t ORDER BY id"),
            vec![2, 3, 4, 5, 6, 7, 8],
            "target_io={target_io}: rejected COMMIT must roll back the abandoned DELETE"
        );

        conn.execute("DELETE FROM t WHERE id = 4").unwrap();

        assert_eq!(
            integrity_check(&conn),
            vec!["ok"],
            "target_io={target_io}: abandoned DELETE poisoned the next DELETE"
        );
        assert_eq!(
            ids(&conn, "SELECT id FROM t INDEXED BY t_x ORDER BY x"),
            vec![2, 3, 5, 6, 7, 8],
            "target_io={target_io}: indexed scan disagrees after next DELETE"
        );
    }
}

fn run_abandoned_delete_all_sweep(abandon_before_completion: bool) {
    let payload = "x".repeat(20_000);

    for target_io in 1..=128 {
        let io = Arc::new(MemoryYieldIO::new());
        let temp_dir = tempfile::TempDir::new().unwrap();
        let timing = if abandon_before_completion {
            "before"
        } else {
            "after"
        };
        let path = temp_dir
            .path()
            .join(format!("abandoned-delete-all-{timing}-{target_io}.db"));
        let path = path.to_str().unwrap();

        {
            let conn = open_conn(io.clone(), path);
            seed_indexed_overflow_rows(&conn, &payload);
        }

        let conn = open_conn(io.clone(), path);
        conn.execute("BEGIN").unwrap();

        let abandoned = if abandon_before_completion {
            abandon_statement_before_io_completion(&conn, &io, "DELETE FROM t", target_io)
        } else {
            abandon_statement_after_io_completion(&conn, &io, "DELETE FROM t", target_io)
        };
        if !abandoned {
            conn.execute("ROLLBACK").unwrap();
            assert!(
                target_io > 1,
                "whole-table DELETE finished without any I/O. The abandonment sweep never ran"
            );
            break;
        }

        // Run another write after any combination of index and table clears.
        // COMMIT must restore every B-tree because the first statement did not finish.
        conn.execute(format!("INSERT INTO t VALUES(9, 9, '{payload}')"))
            .unwrap();
        expect_unfinished_write_commit_error(
            conn.execute("COMMIT"),
            &format!(
                "target_io={target_io} ({timing} completion): COMMIT after abandoned whole-table DELETE"
            ),
        );

        assert_eq!(
            ids(&conn, "SELECT id FROM t ORDER BY id"),
            vec![2, 3, 4, 5, 6, 7, 8],
            "target_io={target_io} ({timing} completion): rejected COMMIT must restore table rows"
        );
        assert_eq!(
            ids(&conn, "SELECT id FROM t INDEXED BY t_x ORDER BY x"),
            vec![2, 3, 4, 5, 6, 7, 8],
            "target_io={target_io} ({timing} completion): rejected COMMIT must restore index entries"
        );

        // DELETE and INSERT must still work after the rollback. This test detects stale
        // root-page, cursor, or freelist state from the unfinished statement.
        conn.execute("DELETE FROM t").unwrap();
        assert!(ids(&conn, "SELECT id FROM t").is_empty());
        conn.execute(format!("INSERT INTO t VALUES(10, 10, '{payload}')"))
            .unwrap();
        assert_eq!(
            ids(&conn, "SELECT id FROM t INDEXED BY t_x ORDER BY x"),
            vec![10],
            "target_io={target_io} ({timing} completion): refill after rollback is missing"
        );
        assert_eq!(
            integrity_check(&conn),
            vec!["ok"],
            "target_io={target_io} ({timing} completion): abandoned clear poisoned storage"
        );
    }
}

#[test]
fn test_delete_all_abandoned_before_io_completion_restores_every_btree() {
    run_abandoned_delete_all_sweep(true);
}

#[test]
fn test_delete_all_abandoned_after_io_completion_restores_every_btree() {
    run_abandoned_delete_all_sweep(false);
}

#[test]
fn test_abandoned_insert_does_not_poison_next_insert() {
    let payload = "x".repeat(20_000);

    for target_io in 1..=128 {
        let io = Arc::new(MemoryYieldIO::new());
        let temp_dir = tempfile::TempDir::new().unwrap();
        let path = temp_dir
            .path()
            .join(format!("abandoned-insert-{target_io}.db"));
        let path = path.to_str().unwrap();

        {
            let conn = open_conn(io.clone(), path);
            seed_indexed_overflow_rows(&conn, &payload);
        }

        let conn = open_conn(io.clone(), path);
        conn.execute("BEGIN").unwrap();

        if !abandon_statement_after_io_completion(
            &conn,
            &io,
            &format!("INSERT INTO t VALUES(9, 9, '{payload}')"),
            target_io,
        ) {
            conn.execute("ROLLBACK").unwrap();
            assert!(
                target_io > 1,
                "INSERT finished without any I/O; the abandonment sweep never ran"
            );
            break;
        }

        conn.execute(format!("INSERT INTO t VALUES(10, 10, '{payload}')"))
            .unwrap();
        expect_unfinished_write_commit_error(
            conn.execute("COMMIT"),
            &format!("target_io={target_io}: COMMIT after abandoned INSERT"),
        );

        assert_eq!(
            ids(&conn, "SELECT id FROM t ORDER BY id"),
            vec![2, 3, 4, 5, 6, 7, 8],
            "target_io={target_io}: rejected COMMIT must roll back the abandoned INSERT"
        );

        conn.execute(format!("INSERT INTO t VALUES(10, 10, '{payload}')"))
            .unwrap();

        assert_eq!(
            integrity_check(&conn),
            vec!["ok"],
            "target_io={target_io}: abandoned INSERT poisoned the next INSERT"
        );
        assert_eq!(
            ids(&conn, "SELECT id FROM t INDEXED BY t_x ORDER BY x"),
            vec![2, 3, 4, 5, 6, 7, 8, 10],
            "target_io={target_io}: indexed scan disagrees after next INSERT"
        );
    }
}

/// Regression test for issue #8291.
///
/// A single big INSERT pushes the WAL past the 1000-frame auto-checkpoint
/// threshold, so its commit runs a checkpoint that yields for I/O after the
/// WAL commit is durable and the WAL locks are released. Resetting the
/// statement at one of those yields used to panic: the connection's
/// transaction state was still `Write`, so the abort path called
/// `wal.end_write_tx()` for locks that were already released, tripping the
/// "write lock not held" assertion in wal.rs. This sweeps every I/O boundary
/// of the INSERT, resets the statement there, and asserts the reset does not
/// panic and leaves the connection usable.
#[test]
fn test_reset_during_post_commit_auto_checkpoint() {
    // ~1200 overflow pages at page_size 512, so one commit crosses the
    // 1000-frame auto-checkpoint threshold.
    const INSERT: &str = "INSERT INTO t VALUES (1, zeroblob(600000))";

    fn setup(io: &Arc<MemoryYieldIO>, path: &str) -> Arc<Connection> {
        let conn = open_conn(io.clone(), path);
        conn.execute("PRAGMA page_size=512").unwrap();
        conn.execute("PRAGMA journal_mode = 'wal'").unwrap();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, b BLOB)")
            .unwrap();
        conn
    }

    // Dry run: count the INSERT's I/O yields so the sweep below can visit
    // every boundary, including the ones inside the auto-checkpoint at the
    // end.
    let temp_dir = tempfile::TempDir::new().unwrap();
    let total_ios = {
        let io = Arc::new(MemoryYieldIO::new());
        let path = temp_dir.path().join("dry-run.db");
        let conn = setup(&io, path.to_str().unwrap());
        let mut stmt = conn.prepare(INSERT).unwrap();
        let mut count = 0usize;
        loop {
            match stmt.step().unwrap() {
                StepResult::IO => {
                    count += 1;
                    io.step().unwrap();
                }
                StepResult::Done => break,
                StepResult::Yield => {}
                other => panic!("unexpected step result in dry run: {other:?}"),
            }
        }
        count
    };
    assert!(
        total_ios > 2,
        "INSERT must yield for I/O several times for the sweep to mean anything"
    );

    for target_io in 1..=total_ios {
        let io = Arc::new(MemoryYieldIO::new());
        let path = temp_dir.path().join(format!("reset-at-{target_io}.db"));
        let conn = setup(&io, path.to_str().unwrap());

        let mut stmt = conn.prepare(INSERT).unwrap();
        let mut io_count = 0usize;
        loop {
            match stmt.step().unwrap() {
                StepResult::IO => {
                    io_count += 1;
                    io.step().unwrap();
                    if io_count == target_io {
                        break;
                    }
                }
                StepResult::Done => {
                    panic!("target_io={target_io}: INSERT finished before the target boundary")
                }
                StepResult::Yield => {}
                other => panic!("unexpected step result: {other:?}"),
            }
        }

        // Before the fix this panicked with "end_write_tx called while write
        // lock not held according to connection state" when target_io landed
        // inside the post-commit auto-checkpoint.
        stmt.reset()
            .unwrap_or_else(|e| panic!("target_io={target_io}: reset failed: {e}"));
        drop(stmt);

        // The reset either rolled the INSERT back (mid-write) or interrupted
        // only the checkpoint of an already-committed INSERT, so the row
        // count is 0 or 1 and the connection must stay fully usable.
        let count = ids(&conn, "SELECT count(*) FROM t")[0];
        assert!(
            (0..=1).contains(&count),
            "target_io={target_io}: unexpected row count {count}"
        );
        conn.execute("INSERT INTO t VALUES (2, zeroblob(1000))")
            .unwrap();
        assert_eq!(
            integrity_check(&conn),
            vec!["ok"],
            "target_io={target_io}: reset during commit corrupted the database"
        );
    }
}

/// A FAIL error keeps the rows that the statement wrote before the error,
/// and an autocommit statement then commits them. That commit waits for I/O
/// like every other commit, so the statement can be dropped there. This
/// drops a RAISE(FAIL) statement at each I/O boundary, before and after the
/// I/O completes. The statement did not return its error, so its kept row
/// is committed or rolled back, and the connection must stay usable. Runs
/// in WAL and MVCC journal modes.
#[test]
fn test_fail_commit_abandoned_at_each_io() {
    for mvcc in [false, true] {
        for complete_io in [false, true] {
            for target_io in 1.. {
                let context =
                    format!("mvcc={mvcc}, complete_io={complete_io}, target_io={target_io}");
                let io = Arc::new(MemoryYieldIO::new());
                let temp_dir = tempfile::TempDir::new().unwrap();
                let path = temp_dir.path().join("fail-commit.db");
                let conn = open_conn(io.clone(), path.to_str().unwrap());
                if mvcc {
                    conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
                }
                conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, u)")
                    .unwrap();
                conn.execute(
                    "CREATE TRIGGER stop BEFORE INSERT ON t WHEN NEW.u < 0 BEGIN \
                     SELECT RAISE(FAIL, 'stop'); END",
                )
                .unwrap();

                let mut stmt = conn
                    .prepare("INSERT INTO t VALUES (1, 1), (2, -1)")
                    .unwrap();
                let mut io_count = 0;
                let abandoned = loop {
                    match stmt.step() {
                        Ok(StepResult::IO) => {
                            io_count += 1;
                            if io_count == target_io {
                                if complete_io {
                                    io.step().unwrap();
                                }
                                break true;
                            }
                            io.step().unwrap();
                        }
                        Ok(StepResult::Yield) => {}
                        Err(err) => {
                            assert!(err.to_string().contains("stop"), "{context}: {err}");
                            break false;
                        }
                        Ok(other) => panic!("{context}: unexpected step result {other:?}"),
                    }
                };
                drop(stmt);

                let kept = ids(&conn, "SELECT id FROM t ORDER BY id");
                if abandoned {
                    assert!(kept.is_empty() || kept == [1], "{context}: rows {kept:?}");
                } else {
                    assert_eq!(kept, [1], "{context}: FAIL keeps the row before the error");
                }
                conn.execute("INSERT INTO t VALUES (3, 3)").unwrap();
                let other = conn
                    .db
                    .connect(ConnectOpts::new(SessionRole::Superuser))
                    .unwrap();
                other.execute("INSERT INTO t VALUES (4, 4)").unwrap();
                assert_eq!(integrity_check(&conn), vec!["ok"], "{context}");
                if !abandoned {
                    assert!(
                        target_io > 1,
                        "{context}: the FAIL commit waited for no I/O"
                    );
                    break;
                }
            }
        }
    }
}

#[test]
fn abandoned_insert_in_raw_wal_session_is_not_committed() {
    let payload = "x".repeat(20_000);
    for target_io in 1..=128 {
        let io = Arc::new(MemoryYieldIO::new());
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join(format!("abandoned-{target_io}.db"));
        let path = path.to_str().unwrap();
        seed_indexed_overflow_rows(&open_conn(io.clone(), path), &payload);

        let conn = open_conn(io.clone(), path);
        conn.wal_insert_begin().unwrap();
        let sql = format!("INSERT INTO t VALUES(9, 9, '{payload}')");
        if !abandon_statement_after_io_completion(&conn, &io, &sql, target_io) {
            conn.wal_insert_end(false).unwrap();
            assert!(
                target_io > 1,
                "INSERT finished without any I/O; the abandonment sweep never ran"
            );
            break;
        }

        expect_unfinished_write_commit_error(
            conn.wal_insert_end(true),
            &format!("target_io={target_io}: wal_insert_end(true) after abandoned INSERT"),
        );

        assert_eq!(
            ids(&conn, "SELECT id FROM t ORDER BY id"),
            vec![2, 3, 4, 5, 6, 7, 8],
            "target_io={target_io}: rejected wal_insert_end(true) must roll back the session"
        );
        assert_eq!(
            integrity_check(&open_conn(io.clone(), path)),
            vec!["ok"],
            "target_io={target_io}: database must pass integrity_check after rejected raw commit"
        );

        // The connection must be usable again afterwards.
        conn.execute("INSERT INTO t VALUES(10, 10, 'ok')").unwrap();
        assert_eq!(
            ids(&conn, "SELECT id FROM t ORDER BY id"),
            vec![2, 3, 4, 5, 6, 7, 8, 10],
            "target_io={target_io}: connection must remain usable after rejected raw commit"
        );
    }
}

#[test]
fn wal_insert_end_clears_savepoints() {
    for force_commit in [false, true] {
        let io = Arc::new(MemoryYieldIO::new());
        let conn = open_conn(io, &format!("savepoint-{force_commit}.db"));
        conn.execute("CREATE TABLE t(x)").unwrap();
        conn.wal_insert_begin().unwrap();
        conn.execute("SAVEPOINT sp").unwrap();
        conn.execute("INSERT INTO t VALUES (1)").unwrap();
        conn.wal_insert_end(force_commit).unwrap();
        assert!(
            conn.execute("RELEASE sp").is_err(),
            "savepoint survived wal_insert_end({force_commit})"
        );
    }
}
