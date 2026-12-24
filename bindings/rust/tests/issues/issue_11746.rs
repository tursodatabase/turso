use turso::{Builder, Value};

// Issue #11746: when this passes, remove the marker and move the test to tests/.
#[tokio::test]
#[should_panic(
    expected = "issue #11746: a prepared statement sees the rows of a dropped transaction"
)]
async fn prepared_statement_does_not_run_inside_dropped_transaction() {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let mut conn = db.connect().unwrap();
    conn.execute("CREATE TABLE foo (x INTEGER)", ())
        .await
        .unwrap();
    {
        let tx = conn.transaction().await.unwrap();
        tx.execute("INSERT INTO foo VALUES(?)", [1]).await.unwrap();
    }
    let row = conn
        .prepare("SELECT count(*) FROM foo")
        .await
        .unwrap()
        .query_row(())
        .await
        .unwrap();
    assert_eq!(
        row.get_value(0).unwrap(),
        Value::Integer(0),
        "issue #11746: a prepared statement sees the rows of a dropped transaction"
    );
}
