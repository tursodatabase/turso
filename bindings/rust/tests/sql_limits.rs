use turso::{Builder, Error};

#[tokio::test]
async fn limits_follow_the_connection_and_reject_expansion() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    let other = db.connect()?;
    conn.set_sql_limits(64, 96, 256)?;
    for sql in [
        "SELECT length(zeroblob(65))",
        "SELECT length(randomblob(65))",
        "SELECT length(zeroblob(40) || zeroblob(30))",
        "SELECT length(hex(zeroblob(33)))",
        "SELECT length(CAST(x'FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF' AS TEXT))",
        "SELECT length(substr(zeroblob(65),1,1))",
        "SELECT length(quote(zeroblob(31)))",
        "SELECT length(printf('%1000000s', 'x'))",
        "SELECT length(replace('xxxx','x',hex(zeroblob(10))))",
        "SELECT length(replace(x'FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF', 'x', ''))",
        "SELECT length(concat(zeroblob(48),zeroblob(48)))",
        "SELECT length(group_concat(x)) FROM (SELECT hex(zeroblob(16)) x UNION ALL SELECT hex(zeroblob(16)))",
        "SELECT zeroblob(64), zeroblob(33)",
    ] {
        let result = conn.query(sql, ()).await?.next().await;
        assert!(matches!(result, Err(Error::TooBig(_))), "{sql}: {result:?}");
    }
    assert!(matches!(
        conn.query("SELECT ?", [vec![0u8; 65]]).await,
        Err(Error::TooBig(_))
    ));
    assert!(conn
        .query("SELECT zeroblob(64)", ())
        .await?
        .next()
        .await?
        .is_some());
    assert!(other
        .query("SELECT zeroblob(65)", ())
        .await?
        .next()
        .await?
        .is_some());
    conn.set_sql_limits(usize::MAX, usize::MAX, usize::MAX)?;
    assert!(conn
        .query("SELECT zeroblob(65)", ())
        .await?
        .next()
        .await?
        .is_some());
    Ok(())
}

#[tokio::test]
async fn returning_limit_preserves_an_explicit_transaction() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.execute("CREATE TABLE t(x INTEGER)", ()).await?;
    conn.execute("BEGIN", ()).await?;
    conn.execute("INSERT INTO t VALUES (1)", ()).await?;
    conn.set_sql_limits(128, 128, 100)?;
    let mut rows = conn
        .query("INSERT INTO t VALUES (2),(3) RETURNING zeroblob(60)", ())
        .await?;
    assert!(matches!(rows.next().await, Err(Error::TooBig(_))));
    drop(rows);
    let mut rows = conn.query("SELECT zeroblob(129)", ()).await?;
    assert!(matches!(rows.next().await, Err(Error::TooBig(_))));
    drop(rows);
    conn.execute("COMMIT", ()).await?;
    let mut rows = conn.query("SELECT x FROM t", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);
    assert!(rows.next().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn a_size_error_rolls_back_only_the_failing_statement() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.execute("CREATE TABLE kept(x TEXT)", ()).await?;
    conn.execute("CREATE TABLE src(y TEXT)", ()).await?;
    conn.execute("INSERT INTO src VALUES ('small'), (?)", ("x".repeat(100),))
        .await?;
    conn.execute("BEGIN", ()).await?;
    conn.execute("INSERT INTO kept VALUES ('earlier')", ())
        .await?;
    conn.set_sql_limits(64, usize::MAX, usize::MAX)?;
    let mut rows = conn.query("INSERT INTO kept SELECT y FROM src", ()).await?;
    assert!(matches!(rows.next().await, Err(Error::TooBig(_))));
    drop(rows);
    conn.execute("COMMIT", ()).await?;
    let mut rows = conn.query("SELECT x FROM kept", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, "earlier");
    assert!(rows.next().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn text_cast_counts_utf8_bytes_and_restores_the_default() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    let sql = "SELECT length(CAST(?1 AS TEXT)), octet_length(CAST(?1 AS TEXT))";
    for limit in [usize::MAX, 100, 119, 120, usize::MAX] {
        conn.set_sql_limits(limit, usize::MAX, usize::MAX)?;
        let mut rows = conn.query(sql, [vec![0xffu8; 40]]).await?;
        if limit < 120 {
            assert!(matches!(rows.next().await, Err(Error::TooBig(_))));
        } else {
            let row = rows.next().await?.unwrap();
            assert_eq!(row.get::<i64>(0)?, 40);
            assert_eq!(row.get::<i64>(1)?, 120);
        }
    }
    Ok(())
}

// The smallest such BLOB needs more than 333 million invalid bytes.
#[cfg(target_pointer_width = "64")]
#[tokio::test]
#[ignore = "materializes more than 1 GB of text"]
async fn default_cast_preserves_text_larger_than_the_blob_ceiling() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    let sql = "SELECT length(CAST(? AS TEXT))";
    conn.set_sql_limits(1_000_000_000, usize::MAX, usize::MAX)?;
    let mut rows = conn.query(sql, [vec![0xffu8; 340_000_000]]).await?;
    assert!(matches!(rows.next().await, Err(Error::TooBig(_))));
    drop(rows);
    conn.set_sql_limits(usize::MAX, usize::MAX, usize::MAX)?;
    let mut rows = conn.query(sql, [vec![0xffu8; 340_000_000]]).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 340_000_000);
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
