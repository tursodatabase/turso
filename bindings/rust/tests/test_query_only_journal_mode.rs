use tempfile::tempdir;
use turso::{Builder, Connection, Error};

async fn pragma_text(conn: &Connection, sql: &str) -> Result<String, Error> {
    let mut rows = conn.query(sql, ()).await?;
    let row = rows
        .next()
        .await?
        .expect("pragma query should return a row");
    row.get::<String>(0)
}

/// Regression test for #14251: switching to journal_mode=mvcc in query_only
/// mode must fail with Readonly before modifying the database header or
/// creating a logical log file.
#[tokio::test]
async fn test_query_only_refuses_journal_mode_mvcc_without_changing_file() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("wal_to_mvcc.db");
    let db_path_str = db_path.to_str().unwrap();

    {
        let db = Builder::new_local(db_path_str).build().await.unwrap();
        let conn = db.connect().unwrap();
        conn.execute("CREATE TABLE t(a)", ()).await.unwrap();
        assert_eq!(
            pragma_text(&conn, "PRAGMA journal_mode").await.unwrap(),
            "wal"
        );

        conn.execute("PRAGMA query_only = 1", ()).await.unwrap();
        // Setting the current mode is a no-op and remains allowed.
        assert_eq!(
            pragma_text(&conn, "PRAGMA journal_mode = wal")
                .await
                .unwrap(),
            "wal"
        );

        let err = pragma_text(&conn, "PRAGMA journal_mode = mvcc")
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::Readonly(_)),
            "unexpected error: {err:?}"
        );
        assert_eq!(
            pragma_text(&conn, "PRAGMA journal_mode").await.unwrap(),
            "wal"
        );
    }

    assert!(
        !db_path.with_extension("db-log").exists(),
        "failed journal_mode=mvcc must not create a logical log"
    );

    let db = Builder::new_local(db_path_str).build().await.unwrap();
    let conn = db.connect().unwrap();
    assert_eq!(
        pragma_text(&conn, "PRAGMA journal_mode").await.unwrap(),
        "wal"
    );
}

/// Switching out of MVCC mode to WAL in query_only mode must also fail with
/// Readonly without mutating the database file.
#[tokio::test]
async fn test_query_only_refuses_journal_mode_wal_from_mvcc_without_changing_file() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("mvcc_to_wal.db");
    let db_path_str = db_path.to_str().unwrap();

    {
        let db = Builder::new_local(db_path_str).build().await.unwrap();
        let conn = db.connect().unwrap();
        assert_eq!(
            pragma_text(&conn, "PRAGMA journal_mode = mvcc")
                .await
                .unwrap(),
            "mvcc"
        );
        conn.execute("CREATE TABLE t(a)", ()).await.unwrap();

        conn.execute("PRAGMA query_only = 1", ()).await.unwrap();
        // Setting the current mode is a no-op and remains allowed.
        assert_eq!(
            pragma_text(&conn, "PRAGMA journal_mode = mvcc")
                .await
                .unwrap(),
            "mvcc"
        );

        let err = pragma_text(&conn, "PRAGMA journal_mode = wal")
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::Readonly(_)),
            "unexpected error: {err:?}"
        );
        assert_eq!(
            pragma_text(&conn, "PRAGMA journal_mode").await.unwrap(),
            "mvcc"
        );
    }

    let db = Builder::new_local(db_path_str).build().await.unwrap();
    let conn = db.connect().unwrap();
    assert_eq!(
        pragma_text(&conn, "PRAGMA journal_mode").await.unwrap(),
        "mvcc"
    );
}
