use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use turso_sqlite::SqliteDialect;

use crate::assertions::{AssertColumn, Cell};
use crate::common::{limbo_exec_rows, sqlite_exec_rows, TempDatabase};
use crate::queued_io::{QueuedIo, QueuedIoOpKind};
use asserting::prelude::*;
use rusqlite::StatementStatus;
use turso_core::connection::TransactionState;
use turso_core::mvcc::cursor::CursorYieldPoint;
use turso_core::mvcc::yield_hooks::YieldPointMarker;
use turso_core::mvcc::yield_points::{YieldInjector, YieldPoint};
use turso_core::StatementStatusCounter;
use turso_core::{vdbe::StepResult, MemoryIO, SessionRole, IO};
use turso_core::{ConnectOpts, Database, LimboError};

/// Helper: step a statement through IO until it returns Row or Done.
fn step_blocking(stmt: &mut turso_core::Statement) -> turso_core::Result<StepResult> {
    loop {
        match stmt.step()? {
            StepResult::IO => stmt._io().step()?,
            StepResult::Yield => continue,
            other => return Ok(other),
        }
    }
}

#[derive(Clone, Copy)]
enum ResetHook {
    None,
    BusyHandlerAfterPrepare,
}

fn set_busy_handler_if_needed(conn: &Arc<turso_core::Connection>, hook: ResetHook) {
    if matches!(hook, ResetHook::BusyHandlerAfterPrepare) {
        conn.set_busy_handler(Some(Box::new(|_| 0)));
    }
}

fn clear_busy_handler_if_needed(conn: &Arc<turso_core::Connection>, hook: ResetHook) {
    if matches!(hook, ResetHook::BusyHandlerAfterPrepare) {
        conn.set_busy_handler(None);
    }
}

fn exec_with_reset(
    conn: &Arc<turso_core::Connection>,
    sql: &str,
    hook: ResetHook,
) -> anyhow::Result<()> {
    let mut stmt = conn.prepare(sql)?;
    set_busy_handler_if_needed(conn, hook);
    let result = stmt.run_ignore_rows();
    clear_busy_handler_if_needed(conn, hook);
    result?;
    stmt.reset()?;
    Ok(())
}

fn query_rows_with_reset(
    conn: &Arc<turso_core::Connection>,
    sql: &str,
    hook: ResetHook,
) -> anyhow::Result<Vec<Vec<rusqlite::types::Value>>> {
    let mut stmt = conn.prepare(sql)?;
    let mut rows = Vec::new();

    set_busy_handler_if_needed(conn, hook);
    let result = stmt.run_with_row_callback(|row| {
        let row = row
            .get_values()
            .map(|value| match value {
                turso_core::Value::Null => rusqlite::types::Value::Null,
                turso_core::Value::Numeric(turso_core::Numeric::Integer(value)) => {
                    rusqlite::types::Value::Integer(*value)
                }
                turso_core::Value::Numeric(turso_core::Numeric::Float(value)) => {
                    rusqlite::types::Value::Real(f64::from(*value))
                }
                turso_core::Value::Text(value) => {
                    rusqlite::types::Value::Text(value.as_str().to_string())
                }
                turso_core::Value::Blob(value) => rusqlite::types::Value::Blob(value.to_vec()),
            })
            .collect();
        rows.push(row);
        Ok(())
    });
    clear_busy_handler_if_needed(conn, hook);
    result?;
    stmt.reset()?;
    Ok(rows)
}

fn collect_limbo_prepared_rows(
    stmt: &mut turso_core::Statement,
) -> anyhow::Result<Vec<Vec<rusqlite::types::Value>>> {
    let mut rows = Vec::new();
    stmt.run_with_row_callback(|row| {
        let row = row
            .get_values()
            .map(|value| match value {
                turso_core::Value::Null => rusqlite::types::Value::Null,
                turso_core::Value::Numeric(turso_core::Numeric::Integer(value)) => {
                    rusqlite::types::Value::Integer(*value)
                }
                turso_core::Value::Numeric(turso_core::Numeric::Float(value)) => {
                    rusqlite::types::Value::Real(f64::from(*value))
                }
                turso_core::Value::Text(value) => {
                    rusqlite::types::Value::Text(value.as_str().to_string())
                }
                turso_core::Value::Blob(value) => rusqlite::types::Value::Blob(value.to_vec()),
            })
            .collect();
        rows.push(row);
        Ok(())
    })?;
    Ok(rows)
}

fn collect_sqlite_prepared_rows(
    stmt: &mut rusqlite::Statement<'_>,
) -> rusqlite::Result<Vec<Vec<rusqlite::types::Value>>> {
    let mut rows = stmt.query([])?;
    let mut results = Vec::new();
    while let Some(row) = rows.next()? {
        let mut result = Vec::new();
        for i in 0.. {
            let column: rusqlite::types::Value = match row.get(i) {
                Ok(column) => column,
                Err(rusqlite::Error::InvalidColumnIndex(_)) => break,
                Err(err) => return Err(err),
            };
            result.push(column);
        }
        results.push(result);
    }
    Ok(results)
}

fn assert_temp_table_transaction_matches_rusqlite(
    tmp_db: TempDatabase,
    hook: ResetHook,
) -> anyhow::Result<()> {
    let turso = tmp_db.connect_limbo();
    let sqlite = rusqlite::Connection::open_in_memory()?;

    for sql in [
        "CREATE TEMP TABLE temp_reset_probe(id INTEGER PRIMARY KEY, value TEXT NOT NULL)",
        "BEGIN",
        "INSERT INTO temp_reset_probe VALUES (1, 'x')",
    ] {
        exec_with_reset(&turso, sql, hook)?;
        sqlite.execute_batch(sql)?;
    }

    let query = "SELECT id, value FROM temp_reset_probe ORDER BY id";
    assert_eq!(
        query_rows_with_reset(&turso, query, hook)?,
        sqlite_exec_rows(&sqlite, query)
    );

    exec_with_reset(&turso, "COMMIT", hook)?;
    sqlite.execute_batch("COMMIT")?;

    assert_eq!(
        query_rows_with_reset(&turso, query, hook)?,
        sqlite_exec_rows(&sqlite, query)
    );

    Ok(())
}

#[turso_macros::test(mvcc)]
fn temp_table_transaction_survives_statement_reset(tmp_db: TempDatabase) -> anyhow::Result<()> {
    assert_temp_table_transaction_matches_rusqlite(tmp_db, ResetHook::None)
}

#[turso_macros::test]
fn busy_handler_change_after_prepare_does_not_reprepare_temp_transaction(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    assert_temp_table_transaction_matches_rusqlite(tmp_db, ResetHook::BusyHandlerAfterPrepare)
}

#[turso_macros::test]
fn attached_transaction_survives_reprepare_after_schema_change(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let turso = tmp_db.connect_limbo();
    let turso_aux_path = tmp_db.path.with_file_name("attached-reprepare-aux.db");
    turso.execute(format!("ATTACH '{}' AS aux", turso_aux_path.display()))?;

    let sqlite_dir = tempfile::TempDir::new()?;
    let sqlite_main_path = sqlite_dir.path().join("main.db");
    let sqlite_aux_path = sqlite_dir.path().join("aux.db");
    let sqlite = rusqlite::Connection::open(sqlite_main_path)?;
    sqlite.execute(
        &format!("ATTACH '{}' AS aux", sqlite_aux_path.display()),
        [],
    )?;

    for sql in [
        "CREATE TABLE aux.reprepare_probe(id INTEGER PRIMARY KEY, value TEXT NOT NULL)",
        "BEGIN",
        "INSERT INTO aux.reprepare_probe VALUES (1, 'x')",
    ] {
        turso.execute(sql)?;
        sqlite.execute(sql, [])?;
    }

    let query = "SELECT id, value FROM aux.reprepare_probe ORDER BY id";
    let mut turso_stmt = turso.prepare(query)?;
    let mut sqlite_stmt = sqlite.prepare(query)?;

    let schema_change = "CREATE TABLE aux.reprepare_probe_schema_change(marker INTEGER)";
    turso.execute(schema_change)?;
    sqlite.execute(schema_change, [])?;

    let turso_rows = collect_limbo_prepared_rows(&mut turso_stmt)?;
    let sqlite_rows = collect_sqlite_prepared_rows(&mut sqlite_stmt)?;

    assert!(
        turso_stmt.stmt_status(StatementStatusCounter::Reprepare) > 0,
        "expected Turso statement to reprepare after attached schema change"
    );
    assert!(
        sqlite_stmt.get_status(StatementStatus::RePrepare) > 0,
        "expected SQLite statement to reprepare after attached schema change"
    );
    assert_eq!(turso_rows, sqlite_rows);

    turso_stmt.reset()?;
    drop(sqlite_stmt);

    turso.execute("COMMIT")?;
    sqlite.execute("COMMIT", [])?;
    let turso_rows = limbo_exec_rows(&turso, query);
    let sqlite_rows = sqlite_exec_rows(&sqlite, query);
    dbg!(&turso_rows, &sqlite_rows);
    assert_eq!(turso_rows, sqlite_rows);

    Ok(())
}

/// INSERT ... RETURNING: read one row then drop the statement.
/// The DML should be committed because all DML completes before any
/// RETURNING rows are yielded (ephemeral table buffering).
#[turso_macros::test(init_sql = "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")]
fn returning_drop_after_partial_read_commits(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    {
        let mut stmt =
            conn.prepare("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c') RETURNING *")?;
        // Read one row — proves all DML completed.
        let result = step_blocking(&mut stmt)?;
        assert!(
            matches!(result, StepResult::Row),
            "expected Row, got {result:?}"
        );
        // Drop without reading remaining rows.
    }

    // All 3 rows should be committed.
    let rows = limbo_exec_rows(&conn, "SELECT id FROM t ORDER BY id");
    assert_eq!(
        rows.len(),
        3,
        "expected 3 rows committed, got {}",
        rows.len()
    );
    Ok(())
}

/// UPDATE ... RETURNING: read one row then drop.
/// Same principle — all updates complete before scan-back.
#[turso_macros::test(init_sql = "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);")]
fn returning_update_drop_after_partial_read_commits(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)")?;

    {
        let mut stmt = conn.prepare("UPDATE t SET v = v + 1 RETURNING *")?;
        let result = step_blocking(&mut stmt)?;
        assert!(matches!(result, StepResult::Row));
        // Drop without reading all rows.
    }

    // All 3 rows should be updated.
    assert_that!(limbo_exec_rows(&conn, "SELECT v FROM t ORDER BY id"))
        .named("updated rows")
        .column(0)
        .contains_exactly([Cell::from(11), Cell::from(21), Cell::from(31)]);
    Ok(())
}

/// DELETE ... RETURNING: read one row then drop.
#[turso_macros::test(init_sql = "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")]
fn returning_delete_drop_after_partial_read_commits(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')")?;

    {
        let mut stmt = conn.prepare("DELETE FROM t RETURNING *")?;
        let result = step_blocking(&mut stmt)?;
        assert!(matches!(result, StepResult::Row));
        // Drop without reading all rows.
    }

    // All rows should be deleted.
    let rows = limbo_exec_rows(&conn, "SELECT COUNT(*) FROM t");
    let count = match &rows[0][0] {
        rusqlite::types::Value::Integer(i) => *i,
        other => panic!("expected integer, got {other:?}"),
    };
    assert_eq!(count, 0, "expected 0 rows after DELETE, got {count}");
    Ok(())
}

#[turso_macros::test]
fn unrelated_runtime_error_does_not_rollback_open_returning_statement(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE pending (id INTEGER PRIMARY KEY, v TEXT)")?;
    conn.execute("CREATE TABLE overflow (x INTEGER)")?;
    conn.execute("INSERT INTO overflow VALUES (9223372036854775807), (1)")?;

    {
        let mut owner =
            conn.prepare("INSERT INTO pending VALUES (1, 'a'), (2, 'b') RETURNING id")?;
        let result = step_blocking(&mut owner)?;
        assert!(
            matches!(result, StepResult::Row),
            "expected Row, got {result:?}"
        );

        let err = conn
            .execute("SELECT sum(x) FROM overflow")
            .expect_err("sum overflow should fail");
        assert!(matches!(err, LimboError::IntegerOverflow), "{err:?}");
    }

    assert_that!(limbo_exec_rows(&conn, "SELECT id FROM pending ORDER BY id"))
        .column(0)
        .contains_exactly([Cell::from(1), Cell::from(2)]);
    Ok(())
}

/// Plain INSERT (no RETURNING): runs to completion via step(), then drop.
/// This is the normal case — Halt commits the transaction.
#[turso_macros::test(init_sql = "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")]
fn plain_insert_step_to_done_commits(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    {
        let mut stmt = conn.prepare("INSERT INTO t VALUES (1, 'a'), (2, 'b')")?;
        let result = step_blocking(&mut stmt)?;
        assert!(
            matches!(result, StepResult::Done),
            "expected Done, got {result:?}"
        );
    }

    let rows = limbo_exec_rows(&conn, "SELECT COUNT(*) FROM t");
    let count = match &rows[0][0] {
        rusqlite::types::Value::Integer(i) => *i,
        other => panic!("expected integer, got {other:?}"),
    };
    assert_eq!(count, 2);
    Ok(())
}

#[test]
fn dropping_explicit_commit_waiting_on_io_rolls_back_transaction() -> anyhow::Result<()> {
    let io = Arc::new(QueuedIo::new());
    let db = Database::open_file(
        io,
        "queued-explicit-commit-drop.db",
        Arc::new(SqliteDialect),
    )?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;

    conn.execute("CREATE TABLE t(x INTEGER)")?;
    conn.execute("BEGIN")?;
    conn.execute("INSERT INTO t VALUES (1)")?;

    {
        let mut commit = conn.prepare("COMMIT")?;
        assert!(matches!(commit.step()?, StepResult::IO));
    }

    conn.execute("INSERT INTO t VALUES (2)")?;

    let mut stmt = conn.prepare("SELECT x FROM t ORDER BY x")?;
    let mut values = Vec::new();
    stmt.run_with_row_callback(|row| {
        values.push(row.get::<i64>(0)?);
        Ok(())
    })?;
    assert_eq!(values, vec![2]);
    Ok(())
}

/// INSERT ... RETURNING: read ALL rows to completion.
/// Normal completion — Halt commits.
#[turso_macros::test(init_sql = "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")]
fn returning_read_all_rows_commits(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    {
        let mut stmt =
            conn.prepare("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c') RETURNING id")?;
        let mut row_count = 0;
        loop {
            match step_blocking(&mut stmt)? {
                StepResult::Row => row_count += 1,
                StepResult::Done => break,
                other => panic!("unexpected {other:?}"),
            }
        }
        assert_eq!(row_count, 3);
    }

    let rows = limbo_exec_rows(&conn, "SELECT COUNT(*) FROM t");
    let count = match &rows[0][0] {
        rusqlite::types::Value::Integer(i) => *i,
        other => panic!("expected integer, got {other:?}"),
    };
    assert_eq!(count, 3);
    Ok(())
}

#[turso_macros::test(mvcc)]
fn reset_open_autocommit_select_does_not_rollback_explicit_begin(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    assert_open_select_cleanup_preserves_explicit_tx(tmp_db, "BEGIN", "COMMIT", false)
}

#[turso_macros::test(mvcc)]
fn reset_open_autocommit_select_does_not_rollback_begin_immediate(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    assert_open_select_cleanup_preserves_explicit_tx(tmp_db, "BEGIN IMMEDIATE", "COMMIT", false)
}

#[turso_macros::test(mvcc)]
fn reset_open_autocommit_select_does_not_rollback_savepoint(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    assert_open_select_cleanup_preserves_explicit_tx(tmp_db, "SAVEPOINT sp", "RELEASE sp", false)
}

#[turso_macros::test(mvcc)]
fn drop_open_autocommit_select_does_not_rollback_explicit_begin(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    assert_open_select_cleanup_preserves_explicit_tx(tmp_db, "BEGIN", "COMMIT", true)
}

#[turso_macros::test(mvcc)]
fn reset_open_autocommit_select_does_not_rollback_ddl_in_explicit_tx(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")?;
    conn.execute("INSERT INTO t VALUES (1), (2)")?;

    let mut sel = conn.prepare("SELECT id FROM t ORDER BY id")?;
    let first = step_blocking(&mut sel)?;
    assert!(matches!(first, StepResult::Row));

    conn.execute("BEGIN")?;
    conn.execute("CREATE TABLE created_in_tx (x INTEGER)")?;
    conn.execute("INSERT INTO created_in_tx VALUES (42)")?;

    // Resetting the unexhausted autocommit SELECT must not roll back the
    // explicit transaction that started while the SELECT was open.
    sel.reset()?;

    conn.execute("COMMIT")?;
    assert!(conn.get_auto_commit());

    assert_that!(limbo_exec_rows(&conn, "SELECT x FROM created_in_tx"))
        .column(0)
        .contains_exactly([Cell::from(42)]);
    Ok(())
}

#[turso_macros::test(mvcc)]
fn reset_open_autocommit_select_without_begin_closes_read_tx(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")?;
    conn.execute("INSERT INTO t VALUES (1), (2)")?;

    let mut sel = conn.prepare("SELECT id FROM t ORDER BY id")?;
    let first = step_blocking(&mut sel)?;
    assert!(matches!(first, StepResult::Row));
    assert!(conn.get_auto_commit());
    assert_ne!(conn.get_tx_state(), TransactionState::None);

    sel.reset()?;

    assert!(conn.get_auto_commit());
    assert_eq!(conn.get_tx_state(), TransactionState::None);
    assert!(conn.get_mv_tx().is_none());
    Ok(())
}

#[turso_macros::test(mvcc)]
fn reset_open_autocommit_select_preserves_explicit_tx_for_rollback(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")?;
    conn.execute("INSERT INTO t VALUES (1), (2)")?;

    let mut sel = conn.prepare("SELECT id FROM t ORDER BY id")?;
    let first = step_blocking(&mut sel)?;
    assert!(matches!(first, StepResult::Row));

    conn.execute("BEGIN")?;
    conn.execute("INSERT INTO t VALUES (3)")?;

    // Resetting the unexhausted autocommit SELECT must keep the explicit
    // transaction active so ROLLBACK can undo the inserted row cleanly.
    sel.reset()?;
    assert!(!conn.get_auto_commit());

    conn.execute("ROLLBACK")?;
    assert!(conn.get_auto_commit());

    let rows = limbo_exec_rows(&conn, "SELECT COUNT(*) FROM t");
    let count = match &rows[0][0] {
        rusqlite::types::Value::Integer(i) => *i,
        other => panic!("expected integer, got {other:?}"),
    };
    assert_eq!(count, 2);
    Ok(())
}

#[test]
fn autocommit_select_completion_error_in_explicit_tx_rolls_back() -> anyhow::Result<()> {
    let io = Arc::new(QueuedIo::new());
    let db = Database::open_file(
        io.clone(),
        "autocommit-select-ioerr-in-explicit-tx.db",
        Arc::new(SqliteDialect),
    )?;
    let setup = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    setup.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, pad TEXT)")?;
    let pad = "x".repeat(2000);
    for id in 1..=20 {
        setup.execute(format!("INSERT INTO t VALUES ({id}, '{pad}')"))?;
    }
    setup.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    drop(setup);

    // Use a second connection with a cold page cache so scanning past the
    // first leaf page requires a disk read.
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    let mut sel = conn.prepare("SELECT id, pad FROM t ORDER BY id")?;
    let first = step_blocking(&mut sel)?;
    assert!(matches!(first, StepResult::Row));

    conn.execute("BEGIN")?;
    conn.execute("INSERT INTO t VALUES (999, 'in_tx')")?;

    io.fail_next_request(QueuedIoOpKind::Pread);
    let err = loop {
        match sel.step() {
            Ok(StepResult::Row) => continue,
            Ok(StepResult::IO) => io.step()?,
            Ok(StepResult::Yield) => continue,
            Ok(other) => panic!("expected CompletionError, got {other:?}"),
            Err(err) => break err,
        }
    };
    assert!(
        matches!(err, LimboError::CompletionError(_)),
        "expected CompletionError, got {err:?}"
    );
    io.clear_fault();
    drop(sel);

    assert!(
        conn.get_auto_commit(),
        "I/O error on pre-BEGIN autocommit SELECT must roll back the explicit transaction"
    );
    assert!(
        conn.execute("COMMIT").is_err(),
        "COMMIT must fail after I/O error rolled back the explicit transaction"
    );
    let rows = limbo_exec_rows(&conn, "SELECT COUNT(*) FROM t WHERE id = 999");
    let count = match &rows[0][0] {
        rusqlite::types::Value::Integer(i) => *i,
        other => panic!("expected integer, got {other:?}"),
    };
    assert_eq!(count, 0, "uncommitted row must be rolled back on I/O error");
    Ok(())
}

#[test]
fn autocommit_writer_abort_error_in_explicit_tx_rolls_back_wal() -> anyhow::Result<()> {
    let io = Arc::new(QueuedIo::new());
    let db = Database::open_file(
        io.clone(),
        "autocommit-writer-abort-in-explicit-tx-wal.db",
        Arc::new(SqliteDialect),
    )?;
    let setup = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    setup.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")?;
    setup.execute("INSERT INTO t VALUES (1)")?;
    setup.execute("CREATE TABLE src (id INTEGER PRIMARY KEY, val INTEGER, pad TEXT)")?;
    let pad = "x".repeat(2000);
    for id in 1..=20 {
        let val = if id == 20 { 1 } else { 10 + id };
        setup.execute(format!("INSERT INTO src VALUES ({id}, {val}, '{pad}')"))?;
    }
    setup.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    drop(setup);

    // Cold page cache so reading later pages of `src` yields on I/O after the
    // first rows have already been inserted into `t`.
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    let mut ins = conn.prepare("INSERT INTO t(id) SELECT val FROM src")?;
    loop {
        match ins.step()? {
            StepResult::IO => {
                if ins.n_change() > 0 {
                    break;
                }
                io.step()?;
            }
            StepResult::Yield => continue,
            other => panic!("expected writer to suspend on IO after dirtying pages, got {other:?}"),
        }
    }

    conn.execute("BEGIN")?;
    assert!(!conn.get_auto_commit());

    let err = loop {
        match ins.step() {
            Ok(StepResult::IO) => io.step()?,
            Ok(StepResult::Yield) => continue,
            Ok(other) => panic!("expected constraint error, got {other:?}"),
            Err(err) => break err,
        }
    };
    assert!(
        err.is_constraint_failure(),
        "expected constraint failure, got {err:?}"
    );
    drop(ins);

    // Partial writes from an autocommit writer without a statement savepoint
    // must roll back the explicit transaction rather than leak.
    assert!(
        conn.get_auto_commit(),
        "abort error on pre-BEGIN autocommit writer must roll back the explicit transaction"
    );
    assert_that!(limbo_exec_rows(&conn, "SELECT id FROM t ORDER BY id"))
        .column(0)
        .contains_exactly([Cell::from(1)]);
    Ok(())
}

#[test]
fn autocommit_writer_abort_error_in_explicit_tx_rolls_back_mvcc() -> anyhow::Result<()> {
    let io = Arc::new(MemoryIO::new());
    let db = Database::open_file(
        io,
        ":memory:autocommit-writer-abort-in-explicit-tx-mvcc",
        Arc::new(SqliteDialect),
    )?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    conn.execute("PRAGMA journal_mode = 'mvcc'")?;
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")?;
    conn.execute("INSERT INTO t VALUES (1)")?;
    conn.execute("CREATE TABLE src (id INTEGER PRIMARY KEY, val INTEGER)")?;
    conn.execute("INSERT INTO src VALUES (1, 10), (2, 1)")?;

    conn.set_yield_injector(Some(OnceYieldInjector::new(
        CursorYieldPoint::NextStart.point(),
    )));
    let mut ins = conn.prepare("INSERT INTO t(id) SELECT val FROM src")?;
    match ins.step()? {
        StepResult::Yield => {}
        other => panic!("expected writer to suspend at NextStart yield, got {other:?}"),
    }
    assert!(ins.n_change() > 0);
    conn.set_yield_injector(None);

    conn.execute("BEGIN")?;
    assert!(!conn.get_auto_commit());

    let err = step_blocking(&mut ins).expect_err("second row should hit PK constraint");
    assert!(
        err.is_constraint_failure(),
        "expected constraint failure, got {err:?}"
    );
    drop(ins);

    // Partial writes from an autocommit writer without a statement savepoint
    // must roll back the explicit transaction rather than leak.
    assert!(
        conn.get_auto_commit(),
        "abort error on pre-BEGIN autocommit writer must roll back the explicit transaction"
    );
    assert_that!(limbo_exec_rows(&conn, "SELECT id FROM t ORDER BY id"))
        .column(0)
        .contains_exactly([Cell::from(1)]);
    Ok(())
}

#[derive(Debug)]
struct OnceYieldInjector {
    target: YieldPoint,
    armed: AtomicBool,
}

impl OnceYieldInjector {
    fn new(target: YieldPoint) -> Arc<Self> {
        Arc::new(Self {
            target,
            armed: AtomicBool::new(true),
        })
    }
}

impl YieldInjector for OnceYieldInjector {
    fn should_yield(&self, _instance_id: u64, _selection_key: u64, point: YieldPoint) -> bool {
        point == self.target && self.armed.swap(false, Ordering::SeqCst)
    }
}

fn assert_open_select_cleanup_preserves_explicit_tx(
    tmp_db: TempDatabase,
    begin_sql: &str,
    end_sql: &str,
    drop_select: bool,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")?;
    conn.execute("INSERT INTO t VALUES (1), (2)")?;

    let mut sel = conn.prepare("SELECT id FROM t ORDER BY id")?;
    let first = step_blocking(&mut sel)?;
    assert!(matches!(first, StepResult::Row));

    conn.execute(begin_sql)?;
    conn.execute("INSERT INTO t VALUES (3)")?;

    if drop_select {
        drop(sel);
    } else {
        sel.reset()?;
    }

    conn.execute(end_sql)?;
    assert!(conn.get_auto_commit());

    let rows = limbo_exec_rows(&conn, "SELECT COUNT(*) FROM t");
    let count = match &rows[0][0] {
        rusqlite::types::Value::Integer(i) => *i,
        other => panic!("expected integer, got {other:?}"),
    };
    assert_eq!(count, 3);
    Ok(())
}
