use turso::Builder;

// Issue #14030: when this passes, remove the marker and move the test to tests/.
#[tokio::test]
#[should_panic(
    expected = "issue #14030: the row after ALTER TABLE ADD COLUMN misses the new column"
)]
async fn row_after_schema_change_has_new_column() {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();
    conn.execute("CREATE TABLE t(a)", ()).await.unwrap();
    conn.execute("INSERT INTO t VALUES (1)", ()).await.unwrap();
    let mut stmt = conn.prepare("SELECT * FROM t").await.unwrap();
    conn.execute("ALTER TABLE t ADD COLUMN b DEFAULT 2", ())
        .await
        .unwrap();
    let row = stmt.query(()).await.unwrap().next().await.unwrap().unwrap();
    assert_eq!(
        row.column_count(),
        2,
        "issue #14030: the row after ALTER TABLE ADD COLUMN misses the new column"
    );
}
