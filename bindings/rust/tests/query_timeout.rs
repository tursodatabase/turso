use turso::{Builder, Error};

const TWO_ROWS_WITH_SLOW_SECOND: &str =
    "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<500) \
     SELECT 1 UNION ALL SELECT sum(i) FROM n";

#[tokio::test]
async fn a_reprepare_between_prepare_and_first_next_keeps_the_row_wait_paused() -> turso::Result<()>
{
    use std::time::Duration;
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.set_query_timeout(Duration::from_millis(100))?;
    let mut stmt = conn.prepare(TWO_ROWS_WITH_SLOW_SECOND).await?;
    let mut rows = stmt.query(()).await?;
    rows.pause_timeout_between_rows()?;
    // The schema change makes the statement reprepare on its first next().
    conn.execute("CREATE TABLE unrelated(x)", ()).await?;

    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 125250);
    Ok(())
}

#[tokio::test]
async fn pausing_after_the_first_row_is_misuse() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    let mut rows = conn.query("SELECT 1 UNION ALL SELECT 2", ()).await?;
    assert!(rows.next().await?.is_some());
    assert!(matches!(
        rows.pause_timeout_between_rows(),
        Err(Error::Misuse(_))
    ));
    Ok(())
}

#[tokio::test]
async fn pausing_without_a_timeout_still_finishes() -> turso::Result<()> {
    use std::time::Duration;
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.set_query_timeout(Duration::ZERO)?;
    let mut stmt = conn.prepare(TWO_ROWS_WITH_SLOW_SECOND).await?;
    let mut rows = stmt.query(()).await?;
    rows.pause_timeout_between_rows()?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 125250);
    Ok(())
}

#[tokio::test]
async fn stale_rows_cannot_enable_pausing_on_a_new_execution() -> turso::Result<()> {
    use std::time::Duration;
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.set_query_timeout(Duration::from_millis(150))?;
    let mut stmt = conn.prepare(TWO_ROWS_WITH_SLOW_SECOND).await?;
    let mut stale_rows = stmt.query(()).await?;
    stale_rows.pause_timeout_between_rows()?;

    let mut rows = stmt.query(()).await?;
    assert!(matches!(
        stale_rows.pause_timeout_between_rows(),
        Err(Error::Misuse(_))
    ));
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(matches!(rows.next().await, Err(Error::Interrupt(_))));
    Ok(())
}

#[tokio::test]
async fn reset_error_still_invalidates_stale_rows() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.execute("PRAGMA foreign_keys = ON", ()).await?;
    conn.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY)", ())
        .await?;
    conn.execute(
        "CREATE TABLE child(pid INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)",
        (),
    )
    .await?;

    let mut stmt = conn
        .prepare("INSERT INTO child VALUES (99) RETURNING pid")
        .await?;
    let mut stale_rows = stmt.query(()).await?;
    stale_rows.pause_timeout_between_rows()?;
    assert_eq!(stale_rows.next().await?.unwrap().get::<i64>(0)?, 99);

    let error = stmt
        .reset()
        .expect_err("deferred foreign key violation must fail reset");
    assert!(matches!(error, Error::Constraint(_)), "{error:?}");
    assert!(matches!(
        stale_rows.pause_timeout_between_rows(),
        Err(Error::Misuse(_))
    ));
    Ok(())
}

#[tokio::test]
async fn interrupted_reset_returns_interrupt_and_rolls_back() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)", ())
        .await?;
    let mut stmt = conn
        .prepare("INSERT INTO t VALUES (1) RETURNING id")
        .await?;
    let mut rows = stmt.query(()).await?;
    rows.pause_timeout_between_rows()?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);

    conn.interrupt()?;
    let error = stmt
        .reset()
        .expect_err("reset must report the pending interrupt");
    assert!(matches!(error, Error::Interrupt(_)), "{error:?}");
    drop(rows);

    let mut count = conn.query("SELECT count(*) FROM t", ()).await?;
    assert_eq!(count.next().await?.unwrap().get::<i64>(0)?, 0);
    Ok(())
}

#[tokio::test]
async fn interrupted_reset_without_pause_commits() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)", ())
        .await?;
    let mut stmt = conn
        .prepare("INSERT INTO t VALUES (1) RETURNING id")
        .await?;
    let mut rows = stmt.query(()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);

    conn.interrupt()?;
    stmt.reset()?;
    drop(rows);

    let mut count = conn.query("SELECT count(*) FROM t", ()).await?;
    assert_eq!(count.next().await?.unwrap().get::<i64>(0)?, 1);
    Ok(())
}

#[tokio::test]
async fn stale_rows_cannot_step_after_interrupted_reset() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)", ())
        .await?;
    let mut stmt = conn
        .prepare("INSERT INTO t VALUES (1) RETURNING id")
        .await?;
    let mut stale_rows = stmt.query(()).await?;
    stale_rows.pause_timeout_between_rows()?;
    assert_eq!(stale_rows.next().await?.unwrap().get::<i64>(0)?, 1);

    conn.interrupt()?;
    let error = stmt
        .reset()
        .expect_err("reset must report the pending interrupt");
    assert!(matches!(error, Error::Interrupt(_)), "{error:?}");
    assert!(matches!(stale_rows.next().await, Err(Error::Misuse(_))));
    drop(stale_rows);

    let mut count = conn.query("SELECT count(*) FROM t", ()).await?;
    assert_eq!(count.next().await?.unwrap().get::<i64>(0)?, 0);
    Ok(())
}

#[tokio::test]
async fn a_row_wait_is_optional_and_reset_restores_the_default() -> turso::Result<()> {
    use std::time::Duration;
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.set_query_timeout(Duration::from_millis(150))?;
    let mut stmt = conn
        .prepare(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<500)
             SELECT 1 UNION ALL SELECT sum(i) FROM n",
        )
        .await?;
    let mut rows = stmt.query(()).await?;
    rows.pause_timeout_between_rows()?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 125250);
    drop(rows);

    let mut rows = stmt.query(()).await?;
    assert!(rows.next().await?.is_some());
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(matches!(rows.next().await, Err(Error::Interrupt(_))));
    Ok(())
}

#[tokio::test]
async fn streaming_rows_share_one_execution_timeout() -> turso::Result<()> {
    use std::time::Duration;
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.set_query_timeout(Duration::from_millis(100))?;
    // Each fetch is cheap, but delays inside the VM add up across rows.
    conn.set_progress_handler(
        256,
        Some(|| {
            std::thread::sleep(Duration::from_millis(10));
            false
        }),
    )?;
    let mut rows = conn
        .query(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1000)
             SELECT i FROM n",
            (),
        )
        .await?;
    rows.pause_timeout_between_rows()?;
    assert!(rows.next().await?.is_some());
    loop {
        match rows.next().await {
            Ok(Some(_)) => continue,
            Ok(None) => break,
            Err(error) => {
                assert!(matches!(error, Error::Interrupt(_)));
                return Ok(());
            }
        }
    }
    panic!("a new timeout for each row let the whole scan finish");
}

#[tokio::test]
async fn an_interrupt_during_a_row_wait_cancels_the_scan() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.set_query_timeout(std::time::Duration::from_secs(60))?;
    let mut rows = conn
        .query(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1000)
             SELECT 1 UNION ALL SELECT sum(i) FROM n",
            (),
        )
        .await?;
    rows.pause_timeout_between_rows()?;
    assert!(rows.next().await?.is_some());
    conn.interrupt()?;
    assert!(matches!(rows.next().await, Err(Error::Interrupt(_))));
    drop(rows);
    assert!(conn.query("SELECT 1", ()).await?.next().await?.is_some());
    Ok(())
}
