use crate::common::{limbo_exec_rows, TempDatabase};
use crate::queued_io::QueuedIo;
use rusqlite::types::Value;
use std::sync::Arc;
use std::time::{Duration, Instant};
use turso_core::vdbe::StepResult;
use turso_core::{ConnectOpts, Database, LimboError, SessionRole, StatementStatusCounter};
use turso_sqlite::SqliteDialect;

fn run_until_terminal(stmt: &mut turso_core::Statement) -> turso_core::Result<StepResult> {
    loop {
        match stmt.step()? {
            StepResult::IO => stmt._io().step()?,
            StepResult::Row | StepResult::Yield => continue,
            result => return Ok(result),
        }
    }
}

/// A row from the first arm of a compound SELECT, then a slow second arm.
/// A sleep between the two rows must not count against a paused timeout.
const TWO_ROWS_WITH_SLOW_SECOND: &str =
    "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<500) \
     SELECT 1 UNION ALL SELECT sum(i) FROM n";

#[turso_macros::test]
fn query_timeout_milliseconds(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    assert_eq!(conn.get_query_timeout_ms(), 0u64);

    conn.set_query_timeout(Duration::from_micros(123_456));
    assert_eq!(conn.get_query_timeout_ms(), 123u64);

    conn.set_query_timeout(Duration::MAX);
    assert_eq!(conn.get_query_timeout_ms(), u64::MAX);

    conn.set_query_timeout(Duration::ZERO);
    assert_eq!(conn.get_query_timeout_ms(), 0u64);
}

#[turso_macros::test]
fn query_timeout_interrupts_long_running_query(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(x INTEGER);")?;
    for i in 0..200 {
        conn.execute(format!("INSERT INTO t VALUES ({i});"))?;
    }
    conn.set_query_timeout(Duration::from_millis(10));

    let mut stmt = conn.prepare("SELECT a.x FROM t a, t b, t c, t d, t e;")?;
    let result = run_until_terminal(&mut stmt)?;
    assert!(
        matches!(result, StepResult::Interrupt),
        "expected interrupt, got {result:?}"
    );
    Ok(())
}

#[turso_macros::test]
fn query_timeout_allows_short_running_query(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.set_query_timeout(Duration::from_millis(10));

    let mut stmt = conn.prepare("SELECT 1 AS value;")?;
    let result = run_until_terminal(&mut stmt)?;
    assert!(
        matches!(result, StepResult::Done),
        "expected done, got {result:?}"
    );
    Ok(())
}

/// Runs for minutes on 200 rows, so a statement that returns quickly was
/// stopped inside the trigger rather than after it.
const SLOW_JOIN: &str = "SELECT count(*) FROM tasks a, tasks b, tasks c, tasks d";

fn run_expecting_prompt_interrupt(stmt: &mut turso_core::Statement) -> anyhow::Result<()> {
    let started = Instant::now();
    let result = run_until_terminal(stmt);
    let elapsed = started.elapsed();
    assert!(
        matches!(result, Ok(StepResult::Interrupt)),
        "expected interrupt, got {result:?}"
    );
    assert!(
        elapsed < Duration::from_secs(5),
        "the trigger body ran for {elapsed:?} before the statement stopped"
    );
    Ok(())
}

fn create_tasks(conn: &std::sync::Arc<turso_core::Connection>) -> anyhow::Result<()> {
    conn.execute("CREATE TABLE tasks(id INTEGER PRIMARY KEY)")?;
    for i in 0..200 {
        conn.execute(format!("INSERT INTO tasks VALUES ({i})"))?;
    }
    Ok(())
}

#[turso_macros::test(mvcc)]
fn query_timeout_interrupts_trigger_body(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    create_tasks(&conn)?;
    conn.execute("CREATE TABLE outbox(id INTEGER PRIMARY KEY, v INTEGER)")?;
    conn.execute("INSERT INTO outbox VALUES (1, 0)")?;
    conn.execute(format!(
        "CREATE TRIGGER slow BEFORE UPDATE ON outbox BEGIN {SLOW_JOIN}; END"
    ))?;
    conn.execute("BEGIN")?;
    conn.execute("INSERT INTO outbox VALUES (2, 0)")?;
    conn.set_query_timeout(Duration::from_millis(10));

    let mut stmt = conn.prepare("UPDATE outbox SET v = v + 1")?;
    run_expecting_prompt_interrupt(&mut stmt)?;
    drop(stmt);

    conn.set_query_timeout(Duration::ZERO);
    // The trigger body cannot abort, so the UPDATE has no statement
    // savepoint, as SQLite opens no statement journal for it. Without one,
    // the interrupted writer cannot be undone alone: COMMIT rolls the whole
    // transaction back. SQLite rolls it back at the interrupt.
    let err = conn
        .execute("COMMIT")
        .expect_err("COMMIT must reject the interrupted UPDATE");
    assert!(
        matches!(&err, LimboError::TxError(message) if message.contains("unfinished write statement was abandoned")),
        "expected unfinished-write TxError, got {err:?}"
    );
    assert!(conn.get_auto_commit(), "the transaction must have ended");
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT id, v FROM outbox ORDER BY id"),
        vec![vec![Value::Integer(1), Value::Integer(0)]],
        "the transaction must be rolled back"
    );
    Ok(())
}

/// Like `query_timeout_interrupts_trigger_body`, but the trigger body may
/// abort, so the UPDATE has a statement savepoint that undoes it alone and
/// the transaction can commit.
#[turso_macros::test(mvcc)]
fn query_timeout_interrupts_trigger_body_with_savepoint(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    create_tasks(&conn)?;
    conn.execute("CREATE TABLE outbox(id INTEGER PRIMARY KEY, v INTEGER)")?;
    conn.execute("INSERT INTO outbox VALUES (1, 0)")?;
    conn.execute(format!(
        "CREATE TRIGGER slow BEFORE UPDATE ON outbox BEGIN {SLOW_JOIN}; \
         SELECT RAISE(ABORT, 'never') WHERE new.v < 0; END"
    ))?;
    conn.execute("BEGIN")?;
    conn.execute("INSERT INTO outbox VALUES (2, 0)")?;
    conn.set_query_timeout(Duration::from_millis(10));

    let mut stmt = conn.prepare("UPDATE outbox SET v = v + 1")?;
    run_expecting_prompt_interrupt(&mut stmt)?;
    drop(stmt);

    conn.set_query_timeout(Duration::ZERO);
    conn.execute("COMMIT")?;
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT id, v FROM outbox ORDER BY id"),
        vec![
            vec![Value::Integer(1), Value::Integer(0)],
            vec![Value::Integer(2), Value::Integer(0)],
        ],
        "the interrupted UPDATE must change no row, and the INSERT before it must commit"
    );
    Ok(())
}

#[turso_macros::test]
fn query_timeout_interrupts_trigger_fired_by_foreign_key_action(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    create_tasks(&conn)?;
    conn.execute("PRAGMA foreign_keys = ON")?;
    conn.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY)")?;
    conn.execute(
        "CREATE TABLE child(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parent(id) ON DELETE CASCADE)",
    )?;
    conn.execute("INSERT INTO parent VALUES (1)")?;
    conn.execute("INSERT INTO child VALUES (1, 1)")?;
    conn.execute(format!(
        "CREATE TRIGGER slow BEFORE DELETE ON child BEGIN {SLOW_JOIN}; END"
    ))?;
    conn.set_query_timeout(Duration::from_millis(10));

    let mut stmt = conn.prepare("DELETE FROM parent WHERE id = 1")?;
    run_expecting_prompt_interrupt(&mut stmt)?;
    Ok(())
}

#[turso_macros::test]
fn connection_interrupt_inside_trigger_returns_interrupt(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    create_tasks(&conn)?;
    conn.execute("CREATE TABLE outbox(id INTEGER PRIMARY KEY, v INTEGER)")?;
    conn.execute("INSERT INTO outbox VALUES (1, 0)")?;
    conn.execute(format!(
        "CREATE TRIGGER slow BEFORE UPDATE ON outbox BEGIN {SLOW_JOIN}; END"
    ))?;
    // The UPDATE itself runs far fewer than 1000 instructions, so the
    // handler first runs, and calls interrupt(), inside the trigger.
    let conn_for_handler = conn.clone();
    conn.set_progress_handler(
        1000,
        Some(Box::new(move || {
            conn_for_handler.interrupt();
            false
        })),
    );

    let mut stmt = conn.prepare("UPDATE outbox SET v = v + 1 WHERE id = 1")?;
    run_expecting_prompt_interrupt(&mut stmt)?;
    conn.set_progress_handler(0, None);
    Ok(())
}

#[turso_macros::test]
fn pause_timeout_between_rows_rejects_a_late_call(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    let mut stmt = conn.prepare("SELECT 1 UNION ALL SELECT 2")?;
    stmt.pause_timeout_between_rows()?;
    assert!(matches!(run_until_row(&mut stmt)?, StepResult::Row));
    let error = stmt
        .pause_timeout_between_rows()
        .expect_err("pause after the first row must fail");
    assert!(matches!(error, LimboError::InvalidArgument(_)));

    stmt.reset()?;
    stmt.pause_timeout_between_rows()?;
    Ok(())
}

#[turso_macros::test]
fn a_ddl_between_prepare_and_first_step_keeps_pause_between_rows(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.set_query_timeout(Duration::from_millis(100));
    let mut stmt = conn.prepare(TWO_ROWS_WITH_SLOW_SECOND)?;
    stmt.pause_timeout_between_rows()?;
    // The schema change makes the statement reprepare on its first step.
    conn.execute("CREATE TABLE unrelated(x)")?;

    assert!(matches!(run_until_row(&mut stmt)?, StepResult::Row));
    assert!(stmt.stmt_status(StatementStatusCounter::Reprepare) >= 1);
    assert_eq!(stmt.row().unwrap().get::<i64>(0)?, 1);
    std::thread::sleep(Duration::from_millis(250));

    assert!(matches!(run_until_row(&mut stmt)?, StepResult::Row));
    assert_eq!(stmt.row().unwrap().get::<i64>(0)?, 125250);
    Ok(())
}

#[turso_macros::test]
fn a_pragma_between_prepare_and_first_step_keeps_the_timeout_override(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.set_query_timeout(Duration::from_millis(100));
    let mut stmt = conn.prepare(TWO_ROWS_WITH_SLOW_SECOND)?;
    stmt.set_query_timeout_override(Some(None));
    // The setting change makes the statement reprepare on its first step.
    conn.execute("PRAGMA cache_size = 512")?;

    assert!(matches!(run_until_row(&mut stmt)?, StepResult::Row));
    assert!(stmt.stmt_status(StatementStatusCounter::Reprepare) >= 1);
    assert_eq!(stmt.row().unwrap().get::<i64>(0)?, 1);
    std::thread::sleep(Duration::from_millis(250));

    assert!(matches!(run_until_row(&mut stmt)?, StepResult::Row));
    assert_eq!(stmt.row().unwrap().get::<i64>(0)?, 125250);
    Ok(())
}

#[turso_macros::test]
fn pause_between_rows_without_a_timeout_still_finishes(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.set_query_timeout(Duration::ZERO);
    let mut stmt = conn.prepare(TWO_ROWS_WITH_SLOW_SECOND)?;
    stmt.pause_timeout_between_rows()?;

    assert!(matches!(run_until_row(&mut stmt)?, StepResult::Row));
    assert_eq!(stmt.row().unwrap().get::<i64>(0)?, 1);
    std::thread::sleep(Duration::from_millis(250));

    assert!(matches!(run_until_row(&mut stmt)?, StepResult::Row));
    assert_eq!(stmt.row().unwrap().get::<i64>(0)?, 125250);
    Ok(())
}

#[turso_macros::test]
fn a_pragma_between_prepare_and_first_step_keeps_a_positive_timeout_override(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    // The connection timeout is disabled, so only the override can stop this.
    conn.set_query_timeout(Duration::ZERO);
    conn.set_progress_handler(
        256,
        Some(Box::new(|| {
            std::thread::sleep(Duration::from_millis(2));
            false
        })),
    );
    let mut stmt = conn.prepare(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1000) \
         SELECT sum(i) FROM n",
    )?;
    stmt.set_query_timeout_override(Some(Some(Duration::from_millis(30))));
    // The setting change makes the statement reprepare on its first step.
    conn.execute("PRAGMA cache_size = 512")?;

    let result = run_until_terminal(&mut stmt)?;
    assert!(stmt.stmt_status(StatementStatusCounter::Reprepare) >= 1);
    assert!(
        matches!(result, StepResult::Interrupt),
        "expected the positive override to interrupt, got {result:?}"
    );
    Ok(())
}

#[turso_macros::test]
fn connection_interrupt_between_paused_rows_stops_short_query(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    let mut stmt = conn.prepare("SELECT 1 UNION ALL SELECT 2")?;
    stmt.pause_timeout_between_rows()?;
    assert!(matches!(run_until_row(&mut stmt)?, StepResult::Row));
    assert_eq!(stmt.row().unwrap().get::<i64>(0)?, 1);

    conn.interrupt();
    assert!(matches!(stmt.step()?, StepResult::Interrupt));
    Ok(())
}

#[turso_macros::test]
fn connection_interrupt_between_paused_returning_rows_rolls_back(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")?;
    let mut stmt = conn.prepare("INSERT INTO t VALUES (1) RETURNING id")?;
    stmt.pause_timeout_between_rows()?;
    assert!(matches!(run_until_row(&mut stmt)?, StepResult::Row));
    assert_eq!(stmt.row().unwrap().get::<i64>(0)?, 1);

    conn.interrupt();
    assert!(matches!(stmt.step()?, StepResult::Interrupt));
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT count(*) FROM t"),
        vec![vec![Value::Integer(0)]],
        "interrupting the paused RETURNING statement must roll back its row"
    );
    Ok(())
}

#[turso_macros::test]
fn connection_interrupt_then_reset_rolls_back_paused_returning(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")?;
    let mut stmt = conn.prepare("INSERT INTO t VALUES (1) RETURNING id")?;
    stmt.pause_timeout_between_rows()?;
    assert!(matches!(run_until_row(&mut stmt)?, StepResult::Row));

    conn.interrupt();
    let error = stmt
        .reset()
        .expect_err("reset must not commit after an interrupt");
    assert!(matches!(error, LimboError::Interrupt), "{error:?}");
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT count(*) FROM t"),
        vec![vec![Value::Integer(0)]],
        "reset must roll back the paused RETURNING row"
    );
    Ok(())
}

#[turso_macros::test]
fn connection_interrupt_then_drop_rolls_back_paused_returning(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")?;
    {
        let mut stmt = conn.prepare("INSERT INTO t VALUES (1) RETURNING id")?;
        stmt.pause_timeout_between_rows()?;
        assert!(matches!(run_until_row(&mut stmt)?, StepResult::Row));
        conn.interrupt();
    }
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT count(*) FROM t"),
        vec![vec![Value::Integer(0)]],
        "dropping the interrupted RETURNING statement must roll back its row"
    );
    Ok(())
}

#[turso_macros::test]
fn statement_interrupt_then_reset_rolls_back_paused_returning(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")?;
    let mut stmt = conn.prepare("INSERT INTO t VALUES (1) RETURNING id")?;
    stmt.pause_timeout_between_rows()?;
    assert!(matches!(run_until_row(&mut stmt)?, StepResult::Row));

    stmt.interrupt();
    let error = stmt
        .reset()
        .expect_err("reset must not commit after a statement interrupt");
    assert!(matches!(error, LimboError::Interrupt), "{error:?}");
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT count(*) FROM t"),
        vec![vec![Value::Integer(0)]],
        "reset must roll back the paused RETURNING row"
    );
    Ok(())
}

#[turso_macros::test]
fn statement_interrupt_then_drop_rolls_back_paused_returning(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")?;
    {
        let mut stmt = conn.prepare("INSERT INTO t VALUES (1) RETURNING id")?;
        stmt.pause_timeout_between_rows()?;
        assert!(matches!(run_until_row(&mut stmt)?, StepResult::Row));
        stmt.interrupt();
    }
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT count(*) FROM t"),
        vec![vec![Value::Integer(0)]],
        "dropping the interrupted RETURNING statement must roll back its row"
    );
    Ok(())
}

#[test]
fn connection_interrupt_does_not_cancel_reset_commit_already_in_progress() -> anyhow::Result<()> {
    let io = Arc::new(QueuedIo::new());
    io.enable_manual_monotonic_clock();
    let path = "reset-commit-in-progress.db";
    let (_db, conn) = open_queued_db(io.clone(), path)?;
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")?;
    let mut stmt = conn.prepare("INSERT INTO t VALUES (1) RETURNING id")?;
    stmt.pause_timeout_between_rows()?;

    loop {
        match stmt.step()? {
            StepResult::Row => break,
            StepResult::IO => {
                io.drain_all()?;
            }
            StepResult::Yield => {}
            other => anyhow::bail!("unexpected result before RETURNING row: {other:?}"),
        }
    }
    match stmt.step()? {
        StepResult::IO => {}
        StepResult::Done => anyhow::bail!("commit completed without pending IO"),
        other => anyhow::bail!("unexpected result starting reset commit: {other:?}"),
    }
    conn.interrupt();
    stmt.reset()?;
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT count(*) FROM t"),
        vec![vec![Value::Integer(1)]],
        "reset must finish a commit that halt already started"
    );
    Ok(())
}

#[test]
fn delaying_pending_io_counts_against_a_paused_timeout() -> anyhow::Result<()> {
    let io = Arc::new(QueuedIo::new());
    io.enable_manual_monotonic_clock();
    let path = "paused-timeout-pending-io.db";
    {
        let (_db, conn) = open_queued_db(io.clone(), path)?;
        conn.execute("CREATE TABLE t1(x INTEGER)")?;
        conn.execute("INSERT INTO t1 VALUES (1)")?;
        conn.execute("CREATE TABLE t2(x INTEGER)")?;
        conn.execute("INSERT INTO t2 VALUES (1)")?;
    }

    let (_db, conn) = open_queued_db(io.clone(), path)?;
    conn.set_query_timeout(Duration::from_millis(100));
    let mut stmt = conn.prepare(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1000) \
         SELECT x FROM t1 UNION ALL SELECT sum(i) FROM t2, n",
    )?;
    stmt.pause_timeout_between_rows()?;

    let mut consumed_before_row = false;
    loop {
        match stmt.step()? {
            StepResult::Row => break,
            StepResult::IO => {
                if !io.pending_events().is_empty() && !consumed_before_row {
                    io.advance_monotonic_time(Duration::from_millis(60));
                    consumed_before_row = true;
                }
                io.drain_all()?;
            }
            StepResult::Yield => {}
            other => anyhow::bail!("unexpected result before the first row: {other:?}"),
        }
    }
    assert!(
        consumed_before_row,
        "delaying the first row should consume 60ms of the timeout"
    );
    assert_eq!(stmt.row().unwrap().get::<i64>(0)?, 1);

    // The 250ms between rows does not count, leaving 40ms. Delaying the
    // resumed I/O by 60ms must then exceed the preserved deadline.
    io.advance_monotonic_time(Duration::from_millis(250));
    let mut delayed_resumed_io = false;
    let result = loop {
        match stmt.step()? {
            StepResult::IO => {
                if !io.pending_events().is_empty() && !delayed_resumed_io {
                    io.advance_monotonic_time(Duration::from_millis(60));
                    delayed_resumed_io = true;
                }
                io.drain_all()?;
            }
            StepResult::Yield => {}
            result => break result,
        }
    };
    assert!(
        delayed_resumed_io,
        "the resumed query should wait on queued I/O"
    );
    assert!(
        matches!(result, StepResult::Interrupt),
        "expected the delayed pending I/O to use up the remaining timeout, got {result:?}"
    );
    Ok(())
}

#[test]
fn paused_timeout_longer_than_u64_nanoseconds_does_not_wrap() -> anyhow::Result<()> {
    let io = Arc::new(QueuedIo::new());
    io.enable_manual_monotonic_clock();
    let path = "paused-timeout-long-duration.db";
    {
        let (_db, conn) = open_queued_db(io.clone(), path)?;
        conn.execute("CREATE TABLE t(x INTEGER)")?;
        conn.execute("INSERT INTO t VALUES (1)")?;
    }

    let (_db, conn) = open_queued_db(io.clone(), path)?;
    // 18_446_744_073_710 ms is more than 584 years, and its nanosecond
    // count is just above 2^64. Truncating it to u64 nanoseconds would leave
    // less than one millisecond on the resumed query.
    conn.set_query_timeout(Duration::from_millis(18_446_744_073_710));
    let mut stmt = conn.prepare(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1000) \
         SELECT 1 UNION ALL SELECT sum(i) FROM t, n",
    )?;
    stmt.pause_timeout_between_rows()?;

    loop {
        match stmt.step()? {
            StepResult::Row => break,
            StepResult::IO => {
                io.drain_all()?;
            }
            StepResult::Yield => {}
            other => anyhow::bail!("unexpected result before the first row: {other:?}"),
        }
    }
    assert_eq!(stmt.row().unwrap().get::<i64>(0)?, 1);

    io.advance_monotonic_time(Duration::from_millis(250));
    let mut advanced_during_io = false;
    let result = loop {
        match stmt.step()? {
            StepResult::IO => {
                if !io.pending_events().is_empty() && !advanced_during_io {
                    io.advance_monotonic_time(Duration::from_millis(1));
                    advanced_during_io = true;
                }
                io.drain_all()?;
            }
            StepResult::Yield => {}
            result => break result,
        }
    };
    assert!(advanced_during_io);
    assert!(
        matches!(result, StepResult::Row),
        "expected the long timeout to keep running, got {result:?}"
    );
    assert_eq!(stmt.row().unwrap().get::<i64>(0)?, 500_500);
    Ok(())
}

#[test]
fn schema_updated_retry_keeps_consumed_timeout_budget() -> anyhow::Result<()> {
    let io = Arc::new(QueuedIo::new());
    io.enable_manual_monotonic_clock();
    let path = "schema-updated-timeout-budget.db";
    let (_db, conn) = open_queued_db(io.clone(), path)?;
    let other = _db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    other.execute("CREATE TABLE t(a INTEGER)")?;
    other.execute("INSERT INTO t VALUES (1)")?;
    other.execute("CREATE TABLE u(b INTEGER)")?;
    other.execute("INSERT INTO u VALUES (1)")?;
    let mut stmt = conn.prepare(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1000) \
         SELECT count(*) FROM t, u, n",
    )?;
    other.execute("ALTER TABLE t ADD COLUMN b INTEGER")?;

    conn.set_query_timeout(Duration::from_millis(100));
    let mut delayed_before_reprepare = false;
    let mut delayed_after_reprepare = false;
    let result = loop {
        match stmt.step()? {
            StepResult::IO => {
                let reprepares = stmt.stmt_status(StatementStatusCounter::Reprepare);
                if reprepares == 0 && !delayed_before_reprepare {
                    io.advance_monotonic_time(Duration::from_millis(60));
                    delayed_before_reprepare = true;
                } else if reprepares >= 1 && !delayed_after_reprepare {
                    io.advance_monotonic_time(Duration::from_millis(60));
                    delayed_after_reprepare = true;
                }
                io.drain_all()?;
            }
            StepResult::Yield => {}
            result => break result,
        }
    };
    assert!(
        delayed_before_reprepare,
        "expected pending I/O before the schema-cookie check"
    );
    assert!(
        delayed_after_reprepare,
        "expected pending I/O after the reprepare"
    );
    assert!(
        stmt.stmt_status(StatementStatusCounter::Reprepare) >= 1,
        "the schema change must trigger reprepare"
    );
    assert!(
        matches!(result, StepResult::Interrupt),
        "expected the reprepared retry to keep the already-consumed timeout, got {result:?}"
    );
    Ok(())
}

/// Steps until the statement returns a row or ends.
fn run_until_row(stmt: &mut turso_core::Statement) -> turso_core::Result<StepResult> {
    loop {
        match stmt.step()? {
            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => stmt._io().step()?,
            result => return Ok(result),
        }
    }
}

fn open_queued_db(
    io: Arc<QueuedIo>,
    path: &str,
) -> anyhow::Result<(Arc<Database>, Arc<turso_core::Connection>)> {
    let db = Database::open_file(io, path, Arc::new(SqliteDialect))?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    Ok((db, conn))
}
