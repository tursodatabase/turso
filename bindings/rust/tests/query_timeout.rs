use turso::{Builder, Error};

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
