use turso::Builder;

// Issue #11759: when this passes, remove the marker and move the test to tests/.
#[tokio::test]
#[should_panic(expected = "cannot rollback - no transaction is active")]
async fn dropped_transaction_that_engine_ended_does_not_break_connection() {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let mut conn = db.connect().unwrap();
    conn.execute("CREATE TABLE foo (x INTEGER)", ())
        .await
        .unwrap();
    {
        let tx = conn.transaction().await.unwrap();
        tx.execute("ROLLBACK", ()).await.unwrap();
    }
    if let Err(err) = conn.query("SELECT 1", ()).await {
        panic!("issue #11759: query after the dropped transaction fails: {err}");
    }
}
