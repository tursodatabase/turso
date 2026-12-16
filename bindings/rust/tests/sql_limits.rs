use turso::{Builder, Error, SqlLimits};

fn limits(value: Option<usize>, row: Option<usize>, returning: Option<usize>) -> SqlLimits {
    SqlLimits {
        max_value_bytes: value,
        max_row_bytes: row,
        max_returning_bytes: returning,
    }
}

#[tokio::test]
async fn limits_follow_the_connection_and_reject_expansion() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    let other = db.connect()?;
    conn.set_sql_limits(limits(Some(64), Some(96), Some(256)))?;
    assert_eq!(
        conn.get_sql_limits()?,
        limits(Some(64), Some(96), Some(256))
    );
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
    conn.set_sql_limits(SqlLimits::new())?;
    assert_eq!(conn.get_sql_limits()?, SqlLimits::new());
    assert!(conn
        .query("SELECT zeroblob(65)", ())
        .await?
        .next()
        .await?
        .is_some());
    Ok(())
}

#[tokio::test]
async fn value_and_row_boundaries_are_exact() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.set_sql_limits(limits(Some(64), None, None))?;

    // A value of the limit is allowed, one byte more is not.
    assert!(conn
        .query("SELECT zeroblob(64)", ())
        .await?
        .next()
        .await?
        .is_some());
    assert!(matches!(
        conn.query("SELECT zeroblob(65)", ()).await?.next().await,
        Err(Error::TooBig(_))
    ));
    assert!(conn
        .query("SELECT ?", [vec![0u8; 64]])
        .await?
        .next()
        .await?
        .is_some());
    assert!(matches!(
        conn.query("SELECT ?", [vec![0u8; 65]]).await,
        Err(Error::TooBig(_))
    ));

    // Two numbers take 8 bytes each, and NULL takes 1.
    conn.set_sql_limits(limits(None, Some(16), None))?;
    assert!(conn.query("SELECT 1, 2", ()).await?.next().await?.is_some());
    let three = match conn.query("SELECT 1, 2, 3", ()).await {
        Ok(mut rows) => rows.next().await,
        Err(error) => Err(error),
    };
    assert!(matches!(three, Err(Error::TooBig(_))), "{three:?}");
    assert!(conn
        .query("SELECT NULL, NULL", ())
        .await?
        .next()
        .await?
        .is_some());
    let seventeen = match conn
        .query("SELECT NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL", ())
        .await
    {
        Ok(mut rows) => rows.next().await,
        Err(error) => Err(error),
    };
    assert!(matches!(seventeen, Err(Error::TooBig(_))), "{seventeen:?}");
    Ok(())
}

#[tokio::test]
async fn one_returning_row_cannot_exceed_its_budget() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.execute("CREATE TABLE t(x INTEGER)", ()).await?;
    conn.execute("BEGIN", ()).await?;
    conn.execute("INSERT INTO t VALUES (1)", ()).await?;
    conn.set_sql_limits(limits(Some(128), None, Some(32)))?;

    // A small record fits and yields the row.
    assert_eq!(
        conn.query("INSERT INTO t VALUES (2) RETURNING 1", ())
            .await?
            .next()
            .await?
            .unwrap()
            .get::<i64>(0)?,
        1
    );
    // The blob record does not fit before it allocates. The failing
    // statement rolls back its own insert and keeps the transaction open.
    assert!(matches!(
        conn.query("INSERT INTO t VALUES (3) RETURNING zeroblob(60)", ())
            .await?
            .next()
            .await,
        Err(Error::TooBig(_))
    ));
    conn.execute("COMMIT", ()).await?;
    let mut rows = conn.query("SELECT x FROM t ORDER BY x", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 2);
    assert!(rows.next().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn returning_limit_preserves_an_explicit_transaction() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.execute("CREATE TABLE t(x INTEGER)", ()).await?;
    conn.execute("BEGIN", ()).await?;
    conn.execute("INSERT INTO t VALUES (1)", ()).await?;
    conn.set_sql_limits(limits(Some(128), Some(128), Some(100)))?;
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
    conn.set_sql_limits(limits(Some(64), None, None))?;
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
async fn a_statement_prepared_before_the_limit_still_gets_a_journal() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.execute("CREATE TABLE kept(x TEXT)", ()).await?;
    conn.execute("CREATE TABLE src(y TEXT)", ()).await?;
    conn.execute("INSERT INTO src VALUES ('small'), (?)", ("x".repeat(100),))
        .await?;
    let mut insert = conn.prepare("INSERT INTO kept SELECT y FROM src").await?;

    conn.execute("BEGIN", ()).await?;
    conn.execute("INSERT INTO kept VALUES ('earlier')", ())
        .await?;
    conn.set_sql_limits(limits(Some(64), None, None))?;
    let result = insert.query(()).await?.next().await;
    assert!(matches!(result, Err(Error::TooBig(_))), "{result:?}");
    drop(insert);
    conn.execute("COMMIT", ()).await?;
    let mut rows = conn.query("SELECT x FROM kept", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, "earlier");
    assert!(rows.next().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn a_trigger_size_error_rolls_back_the_firing_statement() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.execute("CREATE TABLE t(x INTEGER)", ()).await?;
    conn.execute("CREATE TABLE audit(y BLOB)", ()).await?;
    conn.execute(
        "CREATE TRIGGER t_audit AFTER INSERT ON t BEGIN \
         INSERT INTO audit VALUES (zeroblob(100)); END",
        (),
    )
    .await?;
    conn.execute("BEGIN", ()).await?;
    conn.set_sql_limits(limits(Some(64), None, None))?;
    let result = conn.execute("INSERT INTO t VALUES (1)", ()).await;
    assert!(matches!(result, Err(Error::TooBig(_))), "{result:?}");
    conn.execute("COMMIT", ()).await?;
    let mut rows = conn.query("SELECT count(*) FROM t", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 0);
    let mut rows = conn.query("SELECT count(*) FROM audit", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 0);
    Ok(())
}

#[tokio::test]
async fn a_size_error_rolls_back_only_the_failing_statement_in_mvcc() -> turso::Result<()> {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("mvcc-sql-limits.db");
    let db = Builder::new_local(path.to_str().unwrap()).build().await?;
    let conn = db.connect()?;
    conn.query("PRAGMA journal_mode = 'mvcc'", ())
        .await?
        .next()
        .await?;
    conn.execute("CREATE TABLE kept(x TEXT)", ()).await?;
    conn.execute("CREATE TABLE src(y TEXT)", ()).await?;
    conn.execute("INSERT INTO src VALUES ('small'), (?)", ("x".repeat(100),))
        .await?;
    let mut insert = conn.prepare("INSERT INTO kept SELECT y FROM src").await?;

    conn.execute("BEGIN", ()).await?;
    conn.execute("INSERT INTO kept VALUES ('earlier')", ())
        .await?;
    conn.set_sql_limits(limits(Some(64), None, None))?;
    let result = insert.query(()).await?.next().await;
    assert!(matches!(result, Err(Error::TooBig(_))), "{result:?}");
    drop(insert);
    conn.execute("COMMIT", ()).await?;
    let mut rows = conn.query("SELECT x FROM kept", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, "earlier");
    assert!(rows.next().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn configured_value_limit_does_not_cap_packed_records() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.execute("CREATE TABLE t(a BLOB, b BLOB)", ()).await?;
    conn.set_sql_limits(limits(Some(64), None, Some(1000)))?;
    // Each value is 40 bytes, but the packed row record is larger than 64.
    conn.execute("INSERT INTO t VALUES (zeroblob(40), zeroblob(40))", ())
        .await?;
    let mut rows = conn
        .query(
            "INSERT INTO t VALUES (zeroblob(40), zeroblob(40)) RETURNING a, b",
            (),
        )
        .await?;
    let row = rows.next().await?.unwrap();
    assert!(matches!(row.get_value(0)?, turso::Value::Blob(_)));
    assert!(matches!(row.get_value(1)?, turso::Value::Blob(_)));
    Ok(())
}

#[tokio::test]
async fn explain_rows_respect_limits() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.set_sql_limits(limits(None, Some(1), None))?;
    let result = match conn.query("EXPLAIN SELECT 1", ()).await {
        Ok(mut rows) => rows.next().await,
        Err(error) => Err(error),
    };
    assert!(matches!(result, Err(Error::TooBig(_))), "{result:?}");
    Ok(())
}

#[tokio::test]
async fn affinity_conversion_respects_the_value_limit() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.execute("CREATE TABLE t(x TEXT)", ()).await?;
    conn.set_sql_limits(limits(Some(2), None, None))?;
    let result = conn.execute("INSERT INTO t VALUES (123)", ()).await;
    assert!(matches!(result, Err(Error::TooBig(_))), "{result:?}");
    Ok(())
}

#[tokio::test]
async fn unused_concat_ws_separator_is_not_converted() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    // The raw separator fits the value limit, but its lossy conversion does not.
    conn.set_sql_limits(limits(Some(150), None, None))?;
    let mut rows = conn
        .query("SELECT concat_ws(?, 'a')", [vec![0xffu8; 100]])
        .await?;
    assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, "a");
    Ok(())
}

#[tokio::test]
async fn parameter_bound_before_a_lower_limit_is_checked_at_execution() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    let mut stmt = conn.prepare("SELECT length(?)").await?;
    let mut rows = stmt.query([vec![0u8; 100]]).await?;
    conn.set_sql_limits(limits(Some(64), None, None))?;
    let result = rows.next().await;
    assert!(matches!(result, Err(Error::TooBig(_))), "{result:?}");
    Ok(())
}

#[tokio::test]
async fn a_statement_keeps_its_limit_snapshot_across_rows() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.execute("CREATE TABLE t(x TEXT)", ()).await?;
    conn.execute("INSERT INTO t VALUES ('aaa'), ('bbb')", ())
        .await?;
    conn.set_sql_limits(limits(Some(10), None, None))?;
    let mut rows = conn.query("SELECT x FROM t", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, "aaa");
    conn.set_sql_limits(limits(Some(1), None, None))?;
    assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, "bbb");
    Ok(())
}

#[tokio::test]
async fn group_concat_null_separator_is_empty() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    let mut rows = conn
        .query(
            "SELECT group_concat(x, NULL) FROM (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3)",
            (),
        )
        .await?;
    assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, "123");
    Ok(())
}

#[tokio::test]
async fn lossy_conversions_apply_the_same_limit() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    let blob = vec![0xffu8; 40];
    let expressions = [
        "length(CAST(? AS TEXT))",
        "length(upper(?))",
        "length(concat(?, ''))",
        "length(substr(upper(?), 1, 1))",
        "length(trim(?))",
        "instr(?, 'x')",
    ];

    // 40 invalid bytes become 40 U+FFFD characters, 120 bytes of UTF-8.
    conn.set_sql_limits(limits(Some(119), None, None))?;
    for expression in expressions {
        let sql = format!("SELECT {expression}");
        let result = conn.query(&sql, [blob.clone()]).await?.next().await;
        assert!(matches!(result, Err(Error::TooBig(_))), "{sql}: {result:?}");
    }

    conn.set_sql_limits(limits(Some(120), None, None))?;
    for (expression, expected) in expressions.iter().zip([40, 40, 40, 1, 40, 0]) {
        let sql = format!("SELECT {expression}");
        let value = conn
            .query(&sql, [blob.clone()])
            .await?
            .next()
            .await?
            .unwrap()
            .get::<i64>(0)?;
        assert_eq!(value, expected, "{sql}");
    }
    Ok(())
}
