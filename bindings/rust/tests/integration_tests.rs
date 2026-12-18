use tokio::fs;
use turso::{Builder, EncryptionOpts, Error, Value};

#[derive(Debug, PartialEq, Eq)]
struct DirectorySnapshot {
    modified: std::time::SystemTime,
    files: Vec<FileSnapshot>,
}

#[derive(Debug, PartialEq, Eq)]
struct FileSnapshot {
    name: std::ffi::OsString,
    contents: Vec<u8>,
    modified: std::time::SystemTime,
    read_only: bool,
}

fn snapshot_directory(path: &std::path::Path) -> DirectorySnapshot {
    let mut files = std::fs::read_dir(path)
        .expect("database directory must be readable")
        .map(|entry| {
            let entry = entry.expect("database directory entry must be readable");
            let metadata = entry
                .metadata()
                .expect("database directory entry metadata must be readable");
            assert!(
                metadata.is_file(),
                "database directory must contain only files: {:?}",
                entry.path()
            );
            FileSnapshot {
                name: entry.file_name(),
                contents: std::fs::read(entry.path())
                    .expect("database directory entry must be readable"),
                modified: metadata
                    .modified()
                    .expect("database file modification time must be available"),
                read_only: metadata.permissions().readonly(),
            }
        })
        .collect::<Vec<_>>();
    files.sort_by(|left, right| left.name.cmp(&right.name));

    DirectorySnapshot {
        modified: std::fs::metadata(path)
            .expect("database directory metadata must be readable")
            .modified()
            .expect("database directory modification time must be available"),
        files,
    }
}

#[tokio::test]
async fn test_builder_read_only_rejects_writes_without_modifying_files() {
    let dir = tempfile::tempdir().expect("temporary directory must be created");
    let db_path = dir.path().join("read-only.db");
    let db_path = db_path.to_str().expect("database path must be valid UTF-8");

    {
        let db = Builder::new_local(db_path)
            .build()
            .await
            .expect("writable database must open");
        let conn = db.connect().expect("writable connection must open");
        conn.execute("CREATE TABLE test (value INTEGER)", ())
            .await
            .expect("table must be created");
        conn.execute("INSERT INTO test VALUES (1)", ())
            .await
            .expect("writable control insert must succeed");
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        std::fs::set_permissions(db_path, std::fs::Permissions::from_mode(0o600))
            .expect("database must be owner-readable and owner-writable");
    }
    let before = snapshot_directory(dir.path());

    let db = Builder::new_local(db_path)
        .read_only(true)
        .build()
        .await
        .expect("read-only database must open");
    let conn = db.connect().expect("read-only connection must open");
    let mut rows = conn
        .query("SELECT value FROM test", ())
        .await
        .expect("read-only query must succeed");
    let row = rows
        .next()
        .await
        .expect("read-only query must execute")
        .expect("seed row must exist");
    assert_eq!(
        row.get_value(0).expect("seed value must be readable"),
        1.into()
    );
    assert!(
        rows.next()
            .await
            .expect("read-only query must finish")
            .is_none(),
        "only the seed row must exist"
    );
    drop(rows);

    let error = conn
        .execute("INSERT INTO test VALUES (2)", ())
        .await
        .expect_err("write through a read-only database must fail");
    assert!(matches!(error, Error::Readonly(_)), "{error}");

    drop(conn);
    drop(db);
    assert_eq!(
        snapshot_directory(dir.path()),
        before,
        "read-only use must not change the database, sidecars, or directory entries"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn test_builder_read_only_opens_os_read_only_database() {
    use std::os::unix::fs::PermissionsExt;

    struct RestorePermissions {
        directory: std::path::PathBuf,
        database: std::path::PathBuf,
    }

    impl Drop for RestorePermissions {
        fn drop(&mut self) {
            let _ =
                std::fs::set_permissions(&self.directory, std::fs::Permissions::from_mode(0o700));
            let _ =
                std::fs::set_permissions(&self.database, std::fs::Permissions::from_mode(0o600));
        }
    }

    let dir = tempfile::tempdir().expect("temporary directory must be created");
    let db_path = dir.path().join("permissions.db");
    let db_path_str = db_path.to_str().expect("database path must be valid UTF-8");

    {
        let db = Builder::new_local(db_path_str)
            .build()
            .await
            .expect("writable database must open");
        let conn = db.connect().expect("writable connection must open");
        conn.execute("CREATE TABLE test (value TEXT)", ())
            .await
            .expect("table must be created");
        conn.execute("INSERT INTO test VALUES ('readable')", ())
            .await
            .expect("seed row must be inserted");
    }

    std::fs::set_permissions(&db_path, std::fs::Permissions::from_mode(0o400))
        .expect("database must be made read-only");
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o500))
        .expect("database directory must be made read-only");
    let _restore_permissions = RestorePermissions {
        directory: dir.path().to_path_buf(),
        database: db_path.clone(),
    };

    if std::fs::OpenOptions::new()
        .write(true)
        .open(&db_path)
        .is_ok()
    {
        // Privileged users can bypass Unix mode bits, so this fixture cannot
        // prove which access mode the database requested in that environment.
        return;
    }

    let before = snapshot_directory(dir.path());
    let read_write_result = Builder::new_local(db_path_str).build().await;
    let Err(error) = read_write_result else {
        panic!("read-write open of a mode-0400 database must fail");
    };
    assert!(
        matches!(
            error,
            Error::IoError(std::io::ErrorKind::PermissionDenied, "open")
        ),
        "unexpected read-write open error: {error:?}"
    );
    assert_eq!(
        snapshot_directory(dir.path()),
        before,
        "failed read-write open must not change database files"
    );

    let db = Builder::new_local(db_path_str)
        .read_only(true)
        .build()
        .await
        .expect("read-only open of a mode-0400 database must succeed");
    let conn = db.connect().expect("read-only connection must open");
    let mut rows = conn
        .query("SELECT value FROM test", ())
        .await
        .expect("read-only query must succeed");
    let row = rows
        .next()
        .await
        .expect("read-only query must execute")
        .expect("seed row must exist");
    assert_eq!(
        row.get_value(0).expect("seed value must be readable"),
        Value::Text("readable".to_string())
    );
    drop(rows);
    drop(conn);
    drop(db);

    assert_eq!(
        snapshot_directory(dir.path()),
        before,
        "read-only open must not change the mode-0400 database or create sidecars"
    );
}

#[tokio::test]
async fn test_rows_next() {
    let builder = Builder::new_local(":memory:");
    let db = builder.build().await.unwrap();
    let conn = db.connect().unwrap();
    conn.execute("CREATE TABLE test (x INTEGER)", ())
        .await
        .unwrap();
    conn.execute("INSERT INTO test (x) VALUES (1)", ())
        .await
        .unwrap();
    assert_eq!(conn.last_insert_rowid(), 1);
    conn.execute("INSERT INTO test (x) VALUES (2)", ())
        .await
        .unwrap();
    assert_eq!(conn.last_insert_rowid(), 2);
    conn.execute(
        "INSERT INTO test (x) VALUES (:x)",
        vec![(":x".to_string(), Value::Integer(3))],
    )
    .await
    .unwrap();
    assert_eq!(conn.last_insert_rowid(), 3);
    conn.execute(
        "INSERT INTO test (x) VALUES (@x)",
        vec![("@x".to_string(), Value::Integer(4))],
    )
    .await
    .unwrap();
    assert_eq!(conn.last_insert_rowid(), 4);
    conn.execute(
        "INSERT INTO test (x) VALUES ($x)",
        vec![("$x".to_string(), Value::Integer(5))],
    )
    .await
    .unwrap();
    assert_eq!(conn.last_insert_rowid(), 5);
    let mut res = conn.query("SELECT * FROM test", ()).await.unwrap();
    assert_eq!(
        res.next().await.unwrap().unwrap().get_value(0).unwrap(),
        1.into()
    );
    assert_eq!(
        res.next().await.unwrap().unwrap().get_value(0).unwrap(),
        2.into()
    );
    assert_eq!(
        res.next().await.unwrap().unwrap().get_value(0).unwrap(),
        3.into()
    );
    assert_eq!(
        res.next().await.unwrap().unwrap().get_value(0).unwrap(),
        4.into()
    );
    assert_eq!(
        res.next().await.unwrap().unwrap().get_value(0).unwrap(),
        5.into()
    );
    assert!(res.next().await.unwrap().is_none());
}

#[tokio::test]
async fn test_cacheflush() {
    let builder = Builder::new_local("test.db");
    let db = builder.build().await.unwrap();

    let conn = db.connect().unwrap();

    conn.execute("CREATE TABLE IF NOT EXISTS asdf (x INTEGER)", ())
        .await
        .unwrap();

    // Tests if cache flush breaks transaction isolation
    conn.execute("BEGIN", ()).await.unwrap();
    conn.execute("INSERT INTO asdf (x) VALUES (1)", ())
        .await
        .unwrap();
    conn.cacheflush().unwrap();
    conn.execute("ROLLBACK", ()).await.unwrap();

    conn.execute("INSERT INTO asdf (x) VALUES (2)", ())
        .await
        .unwrap();
    conn.execute("INSERT INTO asdf (x) VALUES (3)", ())
        .await
        .unwrap();

    let mut res = conn.query("SELECT * FROM asdf", ()).await.unwrap();

    assert_eq!(
        res.next().await.unwrap().unwrap().get_value(0).unwrap(),
        2.into()
    );
    assert_eq!(
        res.next().await.unwrap().unwrap().get_value(0).unwrap(),
        3.into()
    );

    // Tests if cache flush doesn't break a committed transaction
    conn.execute("BEGIN", ()).await.unwrap();
    conn.execute("INSERT INTO asdf (x) VALUES (1)", ())
        .await
        .unwrap();
    conn.cacheflush().unwrap();
    conn.execute("COMMIT", ()).await.unwrap();

    let mut res = conn
        .query("SELECT * FROM asdf WHERE x = 1", ())
        .await
        .unwrap();

    assert_eq!(
        res.next().await.unwrap().unwrap().get_value(0).unwrap(),
        1.into()
    );

    fs::remove_file("test.db").await.unwrap();
    fs::remove_file("test.db-wal").await.unwrap();
}

#[tokio::test]
async fn test_rows_returned() {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    //--- CRUD Operations ---//
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)", ())
        .await
        .unwrap();
    let changed = conn
        .execute("INSERT INTO t VALUES (1,'hello')", ())
        .await
        .unwrap();
    let changed1 = conn
        .execute("INSERT INTO t VALUES (2,'hi')", ())
        .await
        .unwrap();
    let changed2 = conn
        .execute("UPDATE t SET val='hi' WHERE id=1", ())
        .await
        .unwrap();
    let changed3 = conn
        .execute("DELETE FROM t WHERE val='hi'", ())
        .await
        .unwrap();
    assert_eq!(changed, 1);
    assert_eq!(changed1, 1);
    assert_eq!(changed2, 1);
    assert_eq!(changed3, 2);

    //--- A more complicated example of insert with a select join subquery ---//
    conn.execute(
        "CREATE TABLE authors ( id INTEGER PRIMARY KEY, name TEXT NOT NULL);
       ",
        (),
    )
    .await
    .unwrap();

    conn.execute(
       "CREATE TABLE books ( id INTEGER PRIMARY KEY, author_id INTEGER NOT NULL REFERENCES authors(id), title TEXT NOT NULL); "
       ,()
   ).await.unwrap();

    conn.execute(
        "CREATE TABLE prize_winners ( book_id INTEGER PRIMARY KEY, author_name TEXT NOT NULL);",
        (),
    )
    .await
    .unwrap();

    conn.execute(
        "INSERT INTO authors (id, name) VALUES (1, 'Alice'), (2, 'Bob');",
        (),
    )
    .await
    .unwrap();

    conn.execute(
       "INSERT INTO books (id, author_id, title) VALUES (1, 1, 'Rust in Action'), (2, 1, 'Async Adventures'), (3, 1, 'Fearless Concurrency'), (4, 1, 'Unsafe Tales'), (5, 1, 'Zero-Cost Futures'), (6, 2, 'Learning SQL');",
       ()
   ).await.unwrap();

    let rows_changed = conn
        .execute(
            "
       INSERT INTO prize_winners (book_id, author_name)
       SELECT b.id, a.name
       FROM   books b
       JOIN   authors a ON a.id = b.author_id
       WHERE  a.id = 1;       -- Alice's five books
       ",
            (),
        )
        .await
        .unwrap();

    assert_eq!(rows_changed, 5);
}

#[tokio::test]
pub async fn test_execute_batch() {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();
    conn.execute_batch("CREATE TABLE authors ( id INTEGER PRIMARY KEY, name TEXT NOT NULL);CREATE TABLE books ( id INTEGER PRIMARY KEY, author_id INTEGER NOT NULL REFERENCES authors(id), title TEXT NOT NULL); INSERT INTO authors (id, name) VALUES (1, 'Alice'), (2, 'Bob');")
        .await
        .unwrap();
    let mut rows = conn
        .query("SELECT COUNT(*) FROM authors;", ())
        .await
        .unwrap();
    if let Some(row) = rows.next().await.unwrap() {
        assert_eq!(row.get_value(0).unwrap(), Value::Integer(2));
    }
}

#[tokio::test]
async fn test_execute_discards_rows_and_runs_statement_to_completion() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db");
    let db = Builder::new_local(path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();

    for sql in [
        "PRAGMA journal_mode=WAL",
        "PRAGMA table_info(sqlite_schema)",
        "PRAGMA user_version",
        "SELECT 1",
    ] {
        conn.execute(sql, ()).await.unwrap();
    }

    conn.execute_batch(
        "PRAGMA journal_mode=WAL; CREATE TABLE t(x); PRAGMA user_version; PRAGMA user_version=3;",
    )
    .await
    .unwrap();

    let rows_changed = conn
        .execute("INSERT INTO t VALUES (1), (2), (3) RETURNING x", ())
        .await
        .unwrap();
    assert_eq!(rows_changed, 3);

    for (sql, expected) in [
        ("SELECT COUNT(*) FROM t", Value::Integer(3)),
        ("PRAGMA user_version", Value::Integer(3)),
        ("PRAGMA journal_mode", Value::Text("wal".to_string())),
    ] {
        let row = conn
            .prepare(sql)
            .await
            .unwrap()
            .query_row(())
            .await
            .unwrap();
        assert_eq!(row.get_value(0).unwrap(), expected, "{sql}");
    }
}

#[tokio::test]
async fn test_query_row_returns_first_row() {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    conn.execute("CREATE TABLE users (id INTEGER, name TEXT)", ())
        .await
        .unwrap();

    conn.execute("INSERT INTO users VALUES (1, 'Frodo')", ())
        .await
        .unwrap();

    let row = conn
        .prepare("SELECT id FROM users WHERE name = ?")
        .await
        .unwrap()
        .query_row(&["Frodo"])
        .await
        .unwrap();

    let id: i64 = row.get(0).unwrap();
    assert_eq!(id, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_query_row_busy_never_inserts_a_row() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)", ())
        .await?;
    let mut insert = conn
        .prepare("INSERT INTO t VALUES (?) RETURNING id")
        .await?;
    let mut read = conn.clone().prepare("SELECT 1").await?;
    let start = Arc::new(Barrier::new(2));
    let ready = start.clone();
    let reader = tokio::spawn(async move {
        ready.wait().await;
        for _ in 0..10000 {
            if let Err(error) = read.execute(()).await {
                assert_connection_busy(error);
            }
        }
    });
    start.wait().await;
    for id in 1..=256 {
        // A refusal must be safe to retry. If it came after the first
        // RETURNING row, the retry would violate the primary key.
        loop {
            match insert.query_row([id]).await {
                Ok(row) => {
                    assert_eq!(row.get::<i64>(0)?, id);
                    break;
                }
                Err(error) => {
                    assert_connection_busy(error);
                    tokio::task::yield_now().await;
                }
            }
        }
    }
    reader.await.unwrap();
    assert_eq!(
        query_i64(&db.connect()?, "SELECT count(*) FROM t").await,
        256
    );
    Ok(())
}

#[tokio::test]
async fn test_query_row_finishes_after_the_first_row() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)", ())
        .await?;
    let mut insert = conn
        .prepare("INSERT INTO t VALUES (1), (2) RETURNING id")
        .await?;
    assert_eq!(insert.query_row(()).await?.get::<i64>(0)?, 1);
    assert_eq!(query_i64(&db.connect()?, "SELECT count(*) FROM t").await, 2);

    // An error in a later row must still reach the caller.
    let mut query = conn.prepare("SELECT 1 UNION ALL SELECT abs(?1)").await?;
    let error = query.query_row([i64::MIN]).await.unwrap_err();
    assert!(error.to_string().contains("integer overflow"), "{error}");
    assert_eq!(query.query_row([2]).await?.get::<i64>(0)?, 1);
    Ok(())
}

#[tokio::test]
async fn test_query_row_returns_no_rows_error() {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    conn.execute("CREATE TABLE users (id INTEGER, name TEXT)", ())
        .await
        .unwrap();

    let result = conn
        .prepare("SELECT id FROM users WHERE name = ?")
        .await
        .unwrap()
        .query_row(&["Ghost"])
        .await;

    assert!(matches!(result, Err(Error::QueryReturnedNoRows)));
}

#[tokio::test]
async fn test_row_get_column_typed() {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    conn.execute("CREATE TABLE v (n INTEGER, label TEXT)", ())
        .await
        .unwrap();

    conn.execute("INSERT INTO v VALUES (42, 'answer')", ())
        .await
        .unwrap();

    let mut rows = conn.query("SELECT * FROM v", ()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();

    let n: i64 = row.get(0).unwrap();
    let label: String = row.get(1).unwrap();

    assert_eq!(n, 42);
    assert_eq!(label, "answer");
}

#[tokio::test]
async fn test_row_get_conversion_error() {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    conn.execute("CREATE TABLE t (x TEXT)", ()).await.unwrap();

    conn.execute("INSERT INTO t VALUES (NULL)", ())
        .await
        .unwrap();

    let mut rows = conn.query("SELECT x FROM t", ()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();

    // Attempt to convert TEXT into integer (should fail)
    let result: Result<u32, _> = row.get(0);
    assert!(matches!(result, Err(Error::ConversionFailure(_))));
}

#[tokio::test]
async fn test_index() {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    conn.execute("CREATE TABLE users (name TEXT PRIMARY KEY, email TEXT)", ())
        .await
        .unwrap();
    conn.execute("CREATE INDEX email_idx ON users(email)", ())
        .await
        .unwrap();
    conn.execute(
        "INSERT INTO users VALUES ('alice', 'a@b.c'), ('bob', 'b@d.e')",
        (),
    )
    .await
    .unwrap();

    let mut rows = conn
        .query("SELECT * FROM users WHERE email = 'a@b.c'", ())
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert!(row.get::<String>(0).unwrap() == "alice");
    assert!(row.get::<String>(1).unwrap() == "a@b.c");
    assert!(rows.next().await.unwrap().is_none());

    let mut rows = conn
        .query("SELECT * FROM users WHERE email = 'b@d.e'", ())
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert!(row.get::<String>(0).unwrap() == "bob");
    assert!(row.get::<String>(1).unwrap() == "b@d.e");
    assert!(rows.next().await.unwrap().is_none());
}

#[tokio::test]
/// Tests that concurrent statements that error out and rollback can do so without panicking
async fn test_concurrent_unique_constraint_regression() {
    use std::sync::Arc;
    use tokio::sync::Barrier;

    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    conn.execute(
        "CREATE TABLE users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            email TEXT UNIQUE,
            created_at DATETIME
        )",
        (),
    )
    .await
    .unwrap();

    // Insert initial seed data
    conn.execute(
        "INSERT INTO users (email, created_at) VALUES (:email, :created_at)",
        vec![
            (":email".to_string(), Value::Text("seed@example.com".into())),
            (":created_at".to_string(), Value::Text("whatever".into())),
        ],
    )
    .await
    .unwrap();

    let barrier = Arc::new(Barrier::new(8));
    let mut handles = Vec::new();

    // Spawn 8 concurrent workers
    for _ in 0..8 {
        let conn = db.connect().unwrap();
        let barrier = barrier.clone();

        handles.push(tokio::spawn(async move {
            barrier.wait().await;

            let mut prepared_stmt = conn
                .prepare("INSERT INTO users (email, created_at) VALUES (:email, :created_at)")
                .await
                .unwrap();
            for i in 0..1000 {
                let email = match i % 3 {
                    0 => "seed@example.com",
                    1 => "dup@example.com",
                    2 => "dapper@example.com",
                    _ => panic!("Invalid email index: {i}"),
                };
                let result = prepared_stmt
                    .execute(vec![
                        (":email".to_string(), Value::Text(email.into())),
                        (":created_at".to_string(), Value::Text("whatever".into())),
                    ])
                    .await;
                match result {
                    Ok(_) => (),
                    Err(Error::Constraint(e)) if e.contains("UNIQUE constraint failed") => {}
                    Err(Error::Busy(e)) if e.contains("database is locked") => {}
                    Err(e) => {
                        panic!("Error executing statement: {e:?}");
                    }
                }
            }
        }));
    }

    // Wait for all workers to complete
    for handle in handles {
        handle.await.unwrap();
    }
}

#[tokio::test]
async fn test_statement_query_resets_before_execution() {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, value TEXT)", ())
        .await
        .unwrap();

    for i in 0..5 {
        conn.execute(&format!("INSERT INTO t VALUES ({i}, 'value_{i}')"), ())
            .await
            .unwrap();
    }

    let mut stmt = conn
        .prepare("SELECT id, value FROM t ORDER BY id")
        .await
        .unwrap();

    let mut rows = stmt.query(()).await.unwrap();
    let mut count = 0;
    while let Some(row) = rows.next().await.unwrap() {
        let id: i64 = row.get(0).unwrap();
        assert_eq!(id, count);
        count += 1;
    }
    assert_eq!(count, 5);

    let mut rows = stmt.query(()).await.unwrap();
    let mut count = 0;
    while let Some(row) = rows.next().await.unwrap() {
        let id: i64 = row.get(0).unwrap();
        assert_eq!(id, count);
        count += 1;
    }
    // this will return 0 rows if query() does not reset the statement
    assert_eq!(count, 5, "Second query() should return all rows again");
}

#[tokio::test]
async fn test_encryption() {
    let temp_dir = tempfile::tempdir().unwrap();
    let db_file = temp_dir.path().join("test-encrypted.db");
    let db_file = db_file.to_str().unwrap();
    let hexkey = "b1bbfda4f589dc9daaf004fe21111e00dc00c98237102f5c7002a5669fc76327";
    let wrong_key = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff";
    let encryption_opts = EncryptionOpts {
        hexkey: hexkey.to_string(),
        cipher: "aegis256".to_string(),
    };

    // 1. Create encrypted database and insert data
    {
        let builder = Builder::new_local(db_file)
            .experimental_encryption(true)
            .with_encryption(encryption_opts.clone());
        let db = builder.build().await.unwrap();
        let conn = db.connect().unwrap();
        conn.execute(
            "CREATE TABLE test (id INTEGER PRIMARY KEY, value TEXT);",
            (),
        )
        .await
        .unwrap();
        conn.execute("INSERT INTO test (value) VALUES ('secret_data')", ())
            .await
            .unwrap();
        let mut row_count = 0;
        let mut rows = conn.query("SELECT * FROM test", ()).await.unwrap();
        while let Some(row) = rows.next().await.unwrap() {
            assert_eq!(row.get::<i64>(0).unwrap(), 1);
            assert_eq!(row.get::<String>(1).unwrap(), "secret_data");
            row_count += 1;
        }
        assert_eq!(row_count, 1);

        // Checkpoint to ensure data is written to main db file
        let mut rows = conn
            .query("PRAGMA wal_checkpoint(TRUNCATE)", ())
            .await
            .unwrap();
        while rows.next().await.unwrap().is_some() {}
    }

    // 2. Verify data is encrypted on disk
    let content = std::fs::read(db_file).unwrap();
    assert!(content.len() > 1024);
    assert!(
        !content.windows(11).any(|w| w == b"secret_data"),
        "Plaintext should not appear in encrypted database file"
    );

    // 3. Reopen with correct key and verify data
    {
        let builder = Builder::new_local(db_file)
            .experimental_encryption(true)
            .with_encryption(encryption_opts.clone());
        let db = builder.build().await.unwrap();
        let conn = db.connect().unwrap();

        let mut row_count = 0;
        let mut rows = conn.query("SELECT * FROM test", ()).await.unwrap();
        while let Some(row) = rows.next().await.unwrap() {
            assert_eq!(row.get::<i64>(0).unwrap(), 1);
            assert_eq!(row.get::<String>(1).unwrap(), "secret_data");
            row_count += 1;
        }
        assert_eq!(row_count, 1);
    }

    // 4. Verify opening with wrong key fails
    {
        let wrong_opts = EncryptionOpts {
            hexkey: wrong_key.to_string(),
            cipher: "aegis256".to_string(),
        };
        let builder = Builder::new_local(db_file)
            .experimental_encryption(true)
            .with_encryption(wrong_opts);
        let result = builder.build().await;
        assert!(result.is_err(), "Opening with wrong key should fail");
    }

    // 5. Verify opening without encryption fails
    {
        let builder = Builder::new_local(db_file).experimental_encryption(true);
        let result = builder.build().await;
        assert!(
            result.is_err(),
            "Opening encrypted database without key should fail"
        );
    }
}

#[tokio::test]
/// This results in a panic if the query isn't correctly reset
async fn test_query_without_reset_does_not_panic() {
    let tempfile = tempfile::NamedTempFile::new().unwrap();
    let db = Builder::new_local(tempfile.path().to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();

    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, value TEXT)", ())
        .await
        .unwrap();

    for i in 0..10 {
        conn.execute(&format!("INSERT INTO t VALUES ({i}, 'val')"), ())
            .await
            .unwrap();
    }

    let mut stmts: Vec<Option<turso::Statement>> = Vec::new();

    for round in 0..4 {
        for i in 0..30 {
            let id = 100 + round * 100 + i;
            let sql = match i % 4 {
                0 => format!("INSERT INTO t VALUES ({id}, 'new')"),
                1 => "SELECT * FROM t".to_string(),
                2 => format!("UPDATE t SET value = 'upd' WHERE id = {}", i % 10),
                _ => format!("DELETE FROM t WHERE id = {}", 1000 + i),
            };
            if let Ok(s) = conn.prepare(&sql).await {
                stmts.push(Some(s));
            }
        }

        for i in (0..stmts.len()).step_by(7) {
            if let Some(Some(stmt)) = stmts.get_mut(i) {
                if let Ok(mut rows) = stmt.query(()).await {
                    let _ = rows.next().await;
                }
            }
        }

        for i in 0..3 {
            let _ = conn
                .execute(
                    &format!("INSERT INTO t VALUES ({}, 'x')", 2000 + round * 10 + i),
                    (),
                )
                .await;
        }

        for i in (0..stmts.len()).step_by(13) {
            stmts[i] = None;
        }

        for i in (0..stmts.len()).step_by(5) {
            if let Some(Some(stmt)) = stmts.get_mut(i) {
                if let Ok(mut rows) = stmt.query(()).await {
                    let _ = rows.next().await;
                }
            }
        }
    }
}

// Test Transaction.prepare
#[tokio::test]
async fn test_transaction_prepared_statement() {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let mut conn = db.connect().unwrap();

    conn.execute("CREATE TABLE users (id INTEGER, name TEXT)", ())
        .await
        .unwrap();

    let tx = conn.transaction().await.unwrap();
    let mut stmt = tx
        .prepare("INSERT INTO users VALUES (?1, ?2)")
        .await
        .unwrap();
    stmt.execute(["1", "Frodo"]).await.unwrap();
    tx.commit().await.unwrap();

    let row = conn
        .prepare("SELECT id FROM users WHERE name = ?")
        .await
        .unwrap()
        .query_row(&["Frodo"])
        .await
        .unwrap();

    let id: i64 = row.get(0).unwrap();
    assert_eq!(id, 1);
}

// #9328. Poll the competing INSERT exactly when the scan yields, without
// depending on the kernel, the speed of the disk or a particular scheduler.
#[cfg(feature = "io_memory_yield")]
#[tokio::test]
async fn test_clone_cannot_write_while_scan_waits_for_io() -> turso::Result<()> {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};

    for in_transaction in [false, true] {
        let db = Builder::new_local("scan.db")
            .with_io("memory_yield")
            .build()
            .await?;
        let conn = db.connect()?;
        let writer = conn.clone();
        conn.execute_batch("PRAGMA cache_size=4; CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB);")
            .await?;
        if in_transaction {
            conn.execute("BEGIN", ()).await?;
        }
        let mut fill = conn
            .prepare("INSERT INTO t VALUES (?, zeroblob(2000))")
            .await?;
        for id in 1..=800 {
            fill.execute([id]).await?;
        }
        let mut insert = writer
            .prepare_cached("INSERT INTO t VALUES(801, NULL)")
            .await?;
        let mut held = writer.query("SELECT 1 UNION ALL SELECT 2", ()).await?;
        assert_eq!(held.next().await?.unwrap().get::<i64>(0)?, 1);
        let mut rows = conn.query("SELECT id FROM t ORDER BY id", ()).await?;
        let mut waits = 0;
        for id in 1..=800 {
            let mut next = std::pin::pin!(rows.next());
            let mut cx = Context::from_waker(Waker::noop());
            let row = match next.as_mut().poll(&mut cx) {
                Poll::Ready(value) => value?,
                Poll::Pending => {
                    waits += 1;
                    for error in [
                        insert.execute(()).await.unwrap_err(),
                        writer.execute("DELETE FROM t", ()).await.unwrap_err(),
                        held.next().await.unwrap_err(),
                        insert.reset().unwrap_err(),
                    ] {
                        assert_connection_busy(error);
                    }
                    next.await?
                }
            };
            assert_eq!(row.unwrap().get::<i64>(0)?, id);
        }
        assert!(waits > 1, "must suspend between rows");
        assert!(rows.next().await?.is_none());
        assert_eq!(held.next().await?.unwrap().get::<i64>(0)?, 2);
        assert!(held.next().await?.is_none());
        assert_eq!(insert.execute(()).await?, 1);
        if in_transaction {
            conn.execute("COMMIT", ()).await?;
        }
        let observer = db.connect()?;
        assert_eq!(query_i64(&observer, "SELECT count(*) FROM t").await, 801);
        assert_eq!(
            collect_values(&observer, "PRAGMA integrity_check").await,
            vec![vec![Value::Text("ok".into())]]
        );
    }
    Ok(())
}

#[cfg(feature = "io_memory_yield")]
#[tokio::test]
async fn test_clone_can_retry_after_cancelling_prepared_write() -> turso::Result<()> {
    use std::future::Future;
    use std::task::{Context, Waker};

    let db = Builder::new_local("cancel.db")
        .with_io("memory_yield")
        .build()
        .await?;
    let conn = db.connect()?;
    conn.execute("CREATE TABLE t(x)", ()).await?;
    let other = conn.clone();
    let mut insert = conn.prepare("INSERT INTO t VALUES (?)").await?;
    let alias = insert.clone();
    let mut held = other.query("SELECT 42", ()).await?;
    {
        let mut write = std::pin::pin!(insert.execute([1]));
        assert!(write
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending());
        assert!(matches!(held.next().await, Err(Error::Misuse(_))));
        assert!(matches!(alias.reset(), Err(Error::Misuse(_))));
        assert!(matches!(
            other.execute_batch("SELECT 1").await,
            Err(Error::Misuse(_))
        ));
        assert!(matches!(
            other.prepare("SELECT 1").await,
            Err(Error::Misuse(_))
        ));
        db.connect()?.execute("SELECT 1", ()).await?;
    }
    assert_eq!(held.next().await?.unwrap().get::<i64>(0)?, 42);
    assert!(held.next().await?.is_none());
    other.execute_batch("INSERT INTO t VALUES (2)").await?;
    assert_eq!(insert.execute([3]).await?, 1);
    assert_eq!(
        query_i64(&conn, "SELECT sum(x) FROM t WHERE x > 1").await,
        5
    );
    Ok(())
}

#[cfg(feature = "io_memory_yield")]
#[tokio::test]
async fn test_cancelled_next_resumes_or_releases_on_drop() -> turso::Result<()> {
    use std::future::Future;
    use std::task::{Context, Waker};
    let db = Builder::new_local("resume.db")
        .with_io("memory_yield")
        .build()
        .await?;
    let conn = db.connect()?;
    let other = conn.clone();
    conn.execute("CREATE TABLE t(x)", ()).await?;
    let mut stmt = conn.prepare("INSERT INTO t VALUES (?)").await?;
    for resume in [true, false] {
        let mut rows = stmt.query([1]).await?;
        {
            let mut next = std::pin::pin!(rows.next());
            assert!(next
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending());
        }
        assert!(matches!(
            other.execute("SELECT 1", ()).await,
            Err(Error::Misuse(_))
        ));
        if resume {
            assert!(rows.next().await?.is_none());
            assert_eq!(query_i64(&other, "SELECT count(*) FROM t").await, 1);
        }
        drop(rows);
        other.execute_batch("DELETE FROM t").await?;
    }
    Ok(())
}

#[tokio::test]
async fn test_old_rows_cannot_step_or_reset_reused_statement() -> turso::Result<()> {
    let conn = memory_connection().await;
    let mut stmt = conn.prepare("SELECT ? UNION ALL SELECT 2").await?;
    let mut old = stmt.query([1]).await?;
    assert_eq!(old.next().await?.unwrap().get::<i64>(0)?, 1);
    let mut new = stmt.query([3]).await?;
    assert!(matches!(old.next().await, Err(Error::Misuse(_))));
    assert_eq!(new.next().await?.unwrap().get::<i64>(0)?, 3);
    let mut latest = stmt.query([4]).await?;
    assert_eq!(latest.next().await?.unwrap().get::<i64>(0)?, 4);
    drop(new);
    assert_eq!(latest.next().await?.unwrap().get::<i64>(0)?, 2);
    assert!(latest.next().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn test_dropping_returning_rows_releases_retained_statement() -> turso::Result<()> {
    let mut conn = memory_connection().await;
    conn.execute("CREATE TABLE t(x)", ()).await?;
    let tx = conn.transaction().await?;
    let mut stmt = tx
        .prepare("INSERT INTO t VALUES(1),(2) RETURNING x")
        .await?;
    let mut rows = stmt.query(()).await?;
    assert!(rows.next().await?.is_some());
    drop(rows);
    tx.commit().await?;
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM t").await, 2);
    drop(stmt);
    Ok(())
}

#[tokio::test]
async fn test_clone_shares_a_transaction_between_operations() -> turso::Result<()> {
    use turso::transaction::TransactionBehavior;
    let db = Builder::new_local(":memory:").build().await?;
    let mut conn = db.connect()?;
    let other = conn.clone();
    let observer = db.connect()?;
    conn.execute("CREATE TABLE t(x)", ()).await?;
    let mut insert = other.prepare("INSERT INTO t VALUES (1)").await?;
    for commit in [false, true] {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        assert_eq!(insert.execute(()).await?, 1);
        assert_eq!(other.execute("INSERT INTO t VALUES (2)", ()).await?, 1);
        other.batch(["INSERT INTO t VALUES (3)"]).await?;
        assert_eq!(query_i64(&other, "SELECT sum(x) FROM t").await, 6);
        assert_eq!(query_i64(&tx, "SELECT sum(x) FROM t").await, 6);
        assert_eq!(query_i64(&observer, "SELECT count(*) FROM t").await, 0);
        if commit {
            tx.commit().await?;
        } else {
            drop(tx);
            assert_eq!(query_i64(&other, "SELECT count(*) FROM t").await, 0);
        }
    }
    assert_eq!(query_i64(&observer, "SELECT sum(x) FROM t").await, 6);
    Ok(())
}

#[tokio::test]
async fn test_clone_cursor_resumes_in_a_transaction() -> turso::Result<()> {
    let mut conn = memory_connection().await;
    let other = conn.clone();
    let mut rows = other
        .query("SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3", ())
        .await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);
    let tx = conn.transaction().await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 2);
    drop(rows);
    tx.rollback().await?;
    assert!(other.is_autocommit()?);
    Ok(())
}

#[cfg(feature = "io_memory_yield")]
#[tokio::test]
async fn test_drop_during_clone_write_rolls_back_after_io() -> turso::Result<()> {
    use std::future::Future;
    use std::task::{Context, Waker};

    let db = Builder::new_local("drop.db")
        .with_io("memory_yield")
        .build()
        .await?;
    let mut conn = db.connect()?;
    let other = conn.clone();
    // Make the source larger than the cache so the INSERT must wait for I/O.
    conn.execute_batch(
        "PRAGMA cache_size=4;
         CREATE TABLE source(id INTEGER PRIMARY KEY, v BLOB);
         INSERT INTO source SELECT value, zeroblob(2000) FROM generate_series(1, 600);
         CREATE TABLE t(x);",
    )
    .await?;
    let tx = conn.transaction().await?;
    let mut write = std::pin::pin!(other.execute("INSERT INTO t SELECT sum(id) FROM source", ()));
    let result = write.as_mut().poll(&mut Context::from_waker(Waker::noop()));
    assert!(result.is_pending(), "{result:?}");
    drop(tx);
    assert_connection_busy(conn.execute("SELECT 1", ()).await.unwrap_err());
    assert_eq!(write.await?, 1);
    assert_eq!(query_i64(&other, "SELECT count(*) FROM t").await, 0);
    assert!(conn.is_autocommit()?);
    Ok(())
}

#[tokio::test]
async fn test_closing_an_earlier_read_keeps_explicit_writes() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let mut conn = db.connect()?;
    conn.execute_batch("CREATE TABLE t(x); INSERT INTO t VALUES (1), (2), (3)")
        .await?;
    let mut stmt = conn.prepare("SELECT x FROM t").await?;
    let mut rows = stmt.query(()).await?;
    assert!(rows.next().await?.is_some());
    let tx = conn.transaction().await?;
    tx.execute("INSERT INTO t VALUES (4)", ()).await?;
    drop(rows);
    assert!(!tx.is_autocommit()?);
    tx.commit().await?;
    assert_eq!(query_i64(&db.connect()?, "SELECT count(*) FROM t").await, 4);
    drop(stmt);
    Ok(())
}

#[tokio::test]
async fn test_clone_read_after_rollback_does_not_claim_next_begin() -> turso::Result<()> {
    let mut conn = memory_connection().await;
    let other = conn.clone();
    let tx = conn.transaction().await?;
    tx.execute("ROLLBACK", ()).await?;
    other.execute("SELECT 1", ()).await?;
    tx.execute("BEGIN", ()).await?;
    other.execute("SELECT 1", ()).await?;
    tx.rollback().await?;
    assert!(other.is_autocommit()?);
    Ok(())
}

#[tokio::test]
async fn test_clone_sql_begin_replaces_the_rust_transaction() -> turso::Result<()> {
    let mut conn = memory_connection().await;
    let other = conn.clone();
    conn.execute("CREATE TABLE t(x)", ()).await?;
    for drop_old in [false, true] {
        let tx = conn.transaction().await?;
        if drop_old {
            other.execute_batch("ROLLBACK; BEGIN").await?;
        } else {
            tx.execute("ROLLBACK", ()).await?;
            other.execute("BEGIN", ()).await?;
        }
        other.execute("INSERT INTO t VALUES (1)", ()).await?;
        if drop_old {
            drop(tx);
        } else {
            assert!(matches!(tx.commit().await, Err(Error::Misuse(_))));
        }
        assert_eq!(query_i64(&conn, "SELECT count(*) FROM t").await, 1);
        assert!(!other.is_autocommit()?);
        other.execute("ROLLBACK", ()).await?;
        assert_eq!(query_i64(&other, "SELECT count(*) FROM t").await, 0);
    }
    Ok(())
}

#[tokio::test]
async fn test_drop_after_engine_rollback_keeps_connection_usable() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let mut conn = db.connect()?;
    conn.execute("CREATE TABLE t(x UNIQUE)", ()).await?;
    for sql in ["ROLLBACK", "INSERT OR ROLLBACK INTO t VALUES (1)"] {
        let tx = conn.transaction().await?;
        tx.execute("INSERT INTO t VALUES (1)", ()).await?;
        let result = tx.execute(sql, ()).await;
        if sql == "ROLLBACK" {
            result?;
        } else {
            assert!(matches!(result, Err(Error::Constraint(_))));
        }
        assert!(tx.is_autocommit()?);
        drop(tx);
        conn.execute("SELECT 1", ()).await?;
        conn.transaction().await?.rollback().await?;
    }
    Ok(())
}

#[tokio::test]
async fn test_drop_before_prepared_commit_on_one_handle() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let mut conn = db.connect()?;
    conn.execute("CREATE TABLE t(x)", ()).await?;
    let mut commit = conn.prepare_cached("COMMIT").await?;
    let tx = conn.transaction().await?;
    tx.execute("INSERT INTO t VALUES (1)", ()).await?;
    drop(tx);
    assert!(commit.execute(()).await.is_err());
    assert!(conn.is_autocommit()?);
    let row = db
        .connect()?
        .prepare("SELECT count(*) FROM t")
        .await?
        .query_row(())
        .await?;
    assert_eq!(row.get::<i64>(0)?, 0);
    Ok(())
}

#[tokio::test]
async fn test_dropped_transaction_on_clones_and_prepared_statements() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let mut conn = db.connect()?;
    let other = conn.clone();
    conn.execute("CREATE TABLE t(x INTEGER)", ()).await?;
    let mut commit = other.prepare("COMMIT").await?;
    let mut insert = other
        .prepare("INSERT INTO t VALUES (2) RETURNING x")
        .await?;
    let observer = db.connect()?;
    let mut count = observer.prepare("SELECT count(*) FROM t").await?;

    let tx = conn.transaction().await?;
    tx.execute("INSERT INTO t VALUES (1)", ()).await?;
    drop(tx);
    assert!(commit.execute(()).await.is_err());
    assert_eq!(count.query_row(()).await?.get::<i64>(0)?, 0);

    let tx = conn.transaction().await?;
    tx.execute("INSERT INTO t VALUES (1)", ()).await?;
    let mut pending = tx.prepare("COMMIT").await?.query(()).await?;
    drop(tx);
    assert!(pending.next().await.is_err());
    assert_eq!(count.query_row(()).await?.get::<i64>(0)?, 0);

    let tx = conn.transaction().await?;
    tx.execute("INSERT INTO t VALUES (1)", ()).await?;
    drop(tx);
    assert_eq!(insert.query_row(()).await?.get::<i64>(0)?, 2);
    assert_eq!(count.query_row(()).await?.get::<i64>(0)?, 1);

    let mut tx = conn.transaction().await?;
    tx.execute("INSERT INTO t VALUES (3)", ()).await?;
    tx.set_drop_behavior(turso::transaction::DropBehavior::Commit);
    drop(tx);
    other.execute("SELECT 1", ()).await?;
    assert_eq!(count.query_row(()).await?.get::<i64>(0)?, 2);
    Ok(())
}

#[tokio::test]
async fn test_dropped_transaction_with_held_rows() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    let other = conn.clone();
    conn.execute("CREATE TABLE t(x INTEGER)", ()).await?;
    conn.execute("INSERT INTO t VALUES (100), (101)", ())
        .await?;
    let mut held = conn.query("SELECT x FROM t", ()).await?;
    assert_eq!(held.next().await?.unwrap().get::<i64>(0)?, 100);

    let tx = conn.unchecked_transaction().await?;
    tx.execute("INSERT INTO t VALUES (1)", ()).await?;
    drop(tx);
    assert_eq!(other.execute("INSERT INTO t VALUES (7)", ()).await?, 1);
    let count = other
        .prepare("SELECT count(*) FROM t")
        .await?
        .query_row(())
        .await?;
    assert_eq!(count.get::<i64>(0)?, 3);
    assert!(other
        .execute_batch("INSERT INTO t VALUES (8)")
        .await
        .is_err());
    assert_eq!(held.next().await?.unwrap().get::<i64>(0)?, 101);
    drop(held);
    other.execute_batch("INSERT INTO t VALUES (8)").await?;
    Ok(())
}

#[tokio::test]
async fn test_dropped_transaction_retries_cleanup_after_active_write() -> turso::Result<()> {
    use turso::transaction::DropBehavior::{Commit, Rollback};
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.execute("CREATE TABLE t(x INTEGER)", ()).await?;
    for (behavior, drain_rows) in [(Rollback, true), (Rollback, false), (Commit, true)] {
        conn.execute("DELETE FROM t", ()).await?;
        let mut tx = conn.unchecked_transaction().await?;
        tx.set_drop_behavior(behavior);
        let mut rows = tx
            .query("INSERT INTO t VALUES (1), (2) RETURNING x", ())
            .await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);
        drop(tx);
        let err = conn
            .execute("INSERT INTO t VALUES (3)", ())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("statements in progress"), "{err}");
        if drain_rows {
            while rows.next().await?.is_some() {}
        }
        drop(rows);
        assert_eq!(conn.execute("INSERT INTO t VALUES (3)", ()).await?, 1);
        let count = conn
            .prepare("SELECT count(*) FROM t")
            .await?
            .query_row(())
            .await?;
        let expected_count = if behavior == Commit { 3 } else { 1 };
        assert_eq!(count.get::<i64>(0)?, expected_count);
    }
    Ok(())
}

#[tokio::test]
async fn test_dropped_commit_rolls_back_after_deferred_constraint() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    let other = conn.clone();
    conn.execute_batch(
        "PRAGMA foreign_keys=ON;
         CREATE TABLE parent(id INTEGER PRIMARY KEY);
         CREATE TABLE child(id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)",
    )
    .await?;
    let mut tx = conn.unchecked_transaction().await?;
    tx.execute("INSERT INTO child VALUES (1)", ()).await?;
    tx.set_drop_behavior(turso::transaction::DropBehavior::Commit);
    drop(tx);

    let error = other
        .execute("INSERT INTO parent VALUES (1)", ())
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::Constraint(msg) if msg.contains("FOREIGN KEY")),
        "{error}"
    );
    assert!(conn.is_autocommit()?);
    assert_eq!(other.execute("INSERT INTO parent VALUES (1)", ()).await?, 1);
    let count = conn
        .prepare("SELECT count(*) FROM child")
        .await?
        .query_row(())
        .await?;
    assert_eq!(count.get::<i64>(0)?, 0);
    Ok(())
}

#[cfg(feature = "io_memory_yield")]
#[tokio::test]
async fn test_clone_retries_while_dropped_commit_waits_for_io() -> turso::Result<()> {
    use std::future::Future;
    use std::task::{Context, Waker};

    let db = Builder::new_local("cleanup.db")
        .with_io("memory_yield")
        .build()
        .await?;
    let conn = db.connect()?;
    let other = conn.clone();
    conn.execute("CREATE TABLE t(x INTEGER)", ()).await?;
    let mut tx = conn.unchecked_transaction().await?;
    tx.execute("INSERT INTO t VALUES (1)", ()).await?;
    let mut held = tx.query("SELECT x FROM t", ()).await?;
    tx.set_drop_behavior(turso::transaction::DropBehavior::Commit);
    drop(tx);

    // SELECT 1 needs no I/O. This poll suspends in the deferred COMMIT.
    let mut cleanup = std::pin::pin!(conn.execute("SELECT 1", ()));
    assert!(cleanup
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending());
    for error in [
        other
            .execute("INSERT INTO t VALUES (2)", ())
            .await
            .unwrap_err(),
        held.next().await.unwrap_err(),
    ] {
        assert_connection_busy(error);
    }
    cleanup.await?;
    assert_eq!(held.next().await?.unwrap().get::<i64>(0)?, 1);
    assert_eq!(other.execute("INSERT INTO t VALUES (2)", ()).await?, 1);
    Ok(())
}

fn assert_connection_busy(error: Error) {
    assert!(
        matches!(&error, Error::Misuse(msg) if msg == "connection is busy with another operation"),
        "{error}"
    );
}

#[cfg(feature = "io_memory_yield")]
#[tokio::test]
async fn test_cancelled_dropped_commit_reports_once() -> turso::Result<()> {
    use std::future::Future;
    use std::task::{Context, Waker};

    let db = Builder::new_local("cancelled-commit.db")
        .with_io("memory_yield")
        .build()
        .await?;
    let conn = db.connect()?;
    let other = conn.clone();
    conn.execute("CREATE TABLE t(x INTEGER)", ()).await?;
    let mut tx = conn.unchecked_transaction().await?;
    tx.execute("INSERT INTO t VALUES (1)", ()).await?;
    tx.set_drop_behavior(turso::transaction::DropBehavior::Commit);
    drop(tx);

    // This poll suspends in the deferred COMMIT; then the caller cancels it.
    {
        let mut cleanup = std::pin::pin!(conn.execute("SELECT 1", ()));
        assert!(cleanup
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending());
    }
    // The engine rolled the transaction back, so the commit cannot finish.
    // The next statement reports that once instead of continuing silently.
    let error = other.execute("SELECT 1", ()).await.unwrap_err();
    assert!(
        matches!(&error, Error::Error(msg) if msg.contains("commit was interrupted")),
        "{error}"
    );
    assert_eq!(other.execute("INSERT INTO t VALUES (2)", ()).await?, 1);
    let count = db
        .connect()?
        .prepare("SELECT count(*) FROM t")
        .await?
        .query_row(())
        .await?;
    assert_eq!(count.get::<i64>(0)?, 1);

    // A batch reports the interrupted commit too.
    let mut tx = conn.unchecked_transaction().await?;
    tx.execute("INSERT INTO t VALUES (3)", ()).await?;
    tx.set_drop_behavior(turso::transaction::DropBehavior::Commit);
    drop(tx);
    {
        let mut cleanup = std::pin::pin!(conn.execute("SELECT 1", ()));
        assert!(cleanup
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending());
    }
    let error = other.execute_batch("SELECT 1").await.unwrap_err();
    assert!(
        matches!(&error, Error::Error(msg) if msg.contains("commit was interrupted")),
        "{error}"
    );
    assert_eq!(other.execute("INSERT INTO t VALUES (4)", ()).await?, 1);
    Ok(())
}

#[tokio::test]
async fn test_dropped_transaction_cannot_end_a_new_transaction() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let mut conn = db.connect()?;
    let mut other = conn.clone();
    conn.execute("CREATE TABLE t(x INTEGER)", ()).await?;

    let old = conn.transaction().await?;
    old.execute("ROLLBACK", ()).await?;
    let active = other.transaction().await?;
    active.execute("INSERT INTO t VALUES (1)", ()).await?;
    drop(old);
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM t").await, 1);
    active.commit().await?;

    for commit in [true, false] {
        let old = conn.transaction().await?;
        old.execute("ROLLBACK", ()).await?;
        let active = other.transaction().await?;
        active.execute("INSERT INTO t VALUES (2)", ()).await?;
        let result = if commit {
            old.commit().await
        } else {
            old.rollback().await
        };
        let error = result.unwrap_err();
        assert!(
            matches!(&error, Error::Misuse(msg) if msg == "transaction is no longer active"),
            "{error}"
        );
        active.commit().await?;
    }
    let row = db
        .connect()?
        .prepare("SELECT sum(x) FROM t")
        .await?
        .query_row(())
        .await?;
    assert_eq!(row.get::<i64>(0)?, 5);
    Ok(())
}

#[tokio::test]
async fn test_commit_and_rollback_after_own_sql_restarts_transaction() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let mut conn = db.connect()?;
    let observer = db.connect()?;
    conn.execute("CREATE TABLE t(x INTEGER)", ()).await?;
    let mut count = observer.prepare("SELECT count(*) FROM t").await?;

    for commit in [true, false] {
        let tx = conn.transaction().await?;
        tx.execute("ROLLBACK", ()).await?;
        tx.execute("BEGIN", ()).await?;
        tx.execute("INSERT INTO t VALUES (1)", ()).await?;
        if commit {
            tx.commit().await?;
        } else {
            tx.rollback().await?;
        }
        // The transaction is finished, so the connection is back in autocommit
        // mode and another connection can write.
        assert!(conn.is_autocommit()?);
        let expected = i64::from(commit);
        assert_eq!(count.query_row(()).await?.get::<i64>(0)?, expected);
        assert_eq!(
            observer.execute("DELETE FROM t", ()).await?,
            expected as u64
        );
    }
    Ok(())
}

#[tokio::test]
async fn test_drop_rolls_back_transaction_started_by_own_sql() -> turso::Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let mut conn = db.connect()?;
    conn.execute("CREATE TABLE t(x INTEGER)", ()).await?;

    let tx = conn.transaction().await?;
    tx.execute("ROLLBACK", ()).await?;
    tx.execute("BEGIN", ()).await?;
    tx.execute("INSERT INTO t VALUES (1)", ()).await?;
    drop(tx);

    conn.execute("INSERT INTO t VALUES (2)", ()).await?;
    let count = conn
        .prepare("SELECT count(*) FROM t")
        .await?
        .query_row(())
        .await?;
    assert_eq!(count.get::<i64>(0)?, 1);
    Ok(())
}

#[tokio::test]
async fn test_row_get_value_out_of_bounds() {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    conn.execute("CREATE TABLE t (x INTEGER)", ())
        .await
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1)", ()).await.unwrap();

    let mut rows = conn.query("SELECT x FROM t", ()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();

    // Valid index works
    assert!(row.get_value(0).is_ok());

    // Out of bounds returns error instead of panicking
    let result = row.get_value(999);
    assert!(matches!(result, Err(Error::Misuse(_))));

    // Also test get<T>() for OOB
    let result: Result<i64, _> = row.get(999);
    assert!(matches!(result, Err(Error::Misuse(_))));
}

// Test Connection clone
#[tokio::test]
async fn test_connection_clone() {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let mut conn = db.connect().unwrap();

    conn.execute("CREATE TABLE users (id INTEGER, name TEXT)", ())
        .await
        .unwrap();

    let tx = conn.transaction().await.unwrap();
    let mut stmt = tx
        .prepare("INSERT INTO users VALUES (?1, ?2)")
        .await
        .unwrap();
    stmt.execute(["1", "Frodo"]).await.unwrap();
    tx.commit().await.unwrap();

    let conn2 = conn.clone();
    let row = conn2
        .prepare("SELECT id FROM users WHERE name = ?")
        .await
        .unwrap()
        .query_row(&["Frodo"])
        .await
        .unwrap();

    let id: i64 = row.get(0).unwrap();
    assert_eq!(id, 1);
}

#[tokio::test]
async fn test_insert_returning_partial_consume() {
    // Regression test for: INSERT...RETURNING should insert all rows even if
    // only some RETURNING values are consumed before the statement is dropped/reset.
    // This matches the sqlite3 bindings fix in commit e39e60ef1.
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    conn.execute("CREATE TABLE t (x INTEGER)", ())
        .await
        .unwrap();

    // Use query() to get RETURNING values, but only consume first row
    let mut stmt = conn
        .prepare("INSERT INTO t (x) VALUES (1), (2), (3) RETURNING x")
        .await
        .unwrap();
    let mut rows = stmt.query(()).await.unwrap();

    // Only consume first row
    let first_row = rows.next().await.unwrap().unwrap();
    assert_eq!(first_row.get::<i64>(0).unwrap(), 1);

    // Drop the rows iterator without consuming remaining rows
    drop(rows);
    drop(stmt);

    // All 3 rows should have been inserted despite only consuming 1 RETURNING value
    let mut count_rows = conn.query("SELECT COUNT(*) FROM t", ()).await.unwrap();
    let count: i64 = count_rows.next().await.unwrap().unwrap().get(0).unwrap();
    assert_eq!(
        count, 3,
        "All 3 rows should be inserted even if RETURNING was partially consumed"
    );
}

#[tokio::test]
async fn test_transaction_commit_without_mvcc() {
    // Regression test: COMMIT should work for non-MVCC transactions.
    // The op_auto_commit function must check TransactionState, not just MVCC tx.
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    conn.execute("CREATE TABLE test (id INTEGER PRIMARY KEY, value TEXT)", ())
        .await
        .unwrap();

    // Begin explicit transaction
    conn.execute("BEGIN IMMEDIATE TRANSACTION", ())
        .await
        .unwrap();

    // Insert data within transaction
    conn.execute("INSERT INTO test (id, value) VALUES (1, 'hello')", ())
        .await
        .unwrap();

    // Commit should succeed
    conn.execute("COMMIT", ())
        .await
        .expect("COMMIT should succeed for non-MVCC transactions");

    // Verify data was committed
    let mut rows = conn
        .query("SELECT value FROM test WHERE id = 1", ())
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    let value: String = row.get(0).unwrap();
    assert_eq!(value, "hello", "Data should be committed");
}

#[tokio::test]
async fn test_transaction_with_insert_returning_then_commit() {
    // Regression test: Combining INSERT...RETURNING (partial consume) with explicit transaction.
    // This tests the interaction between the reset-to-completion fix and transaction commit.
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    conn.execute("CREATE TABLE t (x INTEGER)", ())
        .await
        .unwrap();

    // Begin transaction
    conn.execute("BEGIN IMMEDIATE TRANSACTION", ())
        .await
        .unwrap();

    // INSERT...RETURNING, only consume first row
    let mut stmt = conn
        .prepare("INSERT INTO t (x) VALUES (1), (2), (3) RETURNING x")
        .await
        .unwrap();
    let mut rows = stmt.query(()).await.unwrap();
    let first = rows.next().await.unwrap().unwrap();
    assert_eq!(first.get::<i64>(0).unwrap(), 1);
    drop(rows);
    drop(stmt);

    // Commit should succeed even after partial RETURNING consumption
    conn.execute("COMMIT", ())
        .await
        .expect("COMMIT should succeed after INSERT...RETURNING");

    // Verify all 3 rows were inserted
    let mut count_rows = conn.query("SELECT COUNT(*) FROM t", ()).await.unwrap();
    let count: i64 = count_rows.next().await.unwrap().unwrap().get(0).unwrap();
    assert_eq!(count, 3, "All rows should be committed");
}

#[tokio::test]
async fn test_prepare_cached_basic() {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    conn.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)", ())
        .await
        .unwrap();

    // First call should cache the statement
    let mut stmt1 = conn
        .prepare_cached("SELECT * FROM users WHERE id = ?")
        .await
        .unwrap();

    // Insert some data and query
    conn.execute("INSERT INTO users VALUES (1, 'Alice')", ())
        .await
        .unwrap();

    let mut rows = stmt1.query(vec![Value::Integer(1)]).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 1);
    assert_eq!(row.get::<String>(1).unwrap(), "Alice");
    drop(rows);
    drop(stmt1);

    // Second call should use cached statement
    let mut stmt2 = conn
        .prepare_cached("SELECT * FROM users WHERE id = ?")
        .await
        .unwrap();

    let mut rows = stmt2.query(vec![Value::Integer(1)]).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 1);
    assert_eq!(row.get::<String>(1).unwrap(), "Alice");
}

#[tokio::test]
async fn test_prepare_cached_reprepare_on_query_only_change() {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    conn.execute("CREATE TABLE t (id INTEGER)", ())
        .await
        .unwrap();

    let mut stmt = conn
        .prepare_cached("INSERT INTO t VALUES (?)")
        .await
        .unwrap();

    conn.execute("PRAGMA query_only=1", ()).await.unwrap();

    let err = stmt.execute(vec![Value::Integer(1)]).await.unwrap_err();
    assert!(err.to_string().to_ascii_lowercase().contains("query_only"));

    let mut rows = conn.query("SELECT COUNT(*) FROM t", ()).await.unwrap();
    let count: i64 = rows.next().await.unwrap().unwrap().get(0).unwrap();
    assert_eq!(count, 0);
}

#[tokio::test]
async fn test_drop_column_after_schema_change_in_txn_with_live_index_statement() {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();
    conn.execute("CREATE TABLE t (a TEXT, other TEXT, b TEXT)", ())
        .await
        .unwrap();
    conn.execute("CREATE INDEX t_b ON t(b)", ()).await.unwrap();
    conn.execute("INSERT INTO t VALUES ('a0', 'discard', 'b0')", ())
        .await
        .unwrap();

    conn.execute("BEGIN", ()).await.unwrap();
    conn.execute("ALTER TABLE t ADD COLUMN extra TEXT", ())
        .await
        .unwrap();
    let mut select = conn.prepare("SELECT a FROM t WHERE b = ?1").await.unwrap();
    let mut rows = select.query(["b0"]).await.unwrap();
    while rows.next().await.unwrap().is_some() {}
    drop(rows);

    conn.execute("ALTER TABLE t DROP COLUMN other", ())
        .await
        .unwrap();

    let mut rows = select.query(["b0"]).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<String>(0).unwrap(), "a0");
    drop(rows);
    drop(select);
    conn.execute("COMMIT", ()).await.unwrap();

    assert_eq!(
        collect_values(&conn, "SELECT * FROM t").await,
        vec![vec![
            Value::Text("a0".into()),
            Value::Text("b0".into()),
            Value::Null
        ]]
    );
    assert_eq!(
        collect_values(&conn, "SELECT a FROM t WHERE b = 'b0'").await,
        vec![vec![Value::Text("a0".into())]]
    );
    assert_eq!(
        collect_values(&conn, "PRAGMA integrity_check").await,
        vec![vec![Value::Text("ok".into())]]
    );
}

#[tokio::test]
async fn test_drop_column_after_schema_change_in_txn_with_cached_index_statement() {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();
    conn.execute("CREATE TABLE t (a TEXT, other TEXT, b TEXT)", ())
        .await
        .unwrap();
    conn.execute("CREATE INDEX t_b ON t(b)", ()).await.unwrap();
    conn.execute("INSERT INTO t VALUES ('a0', 'discard', 'b0')", ())
        .await
        .unwrap();

    conn.execute("BEGIN", ()).await.unwrap();
    conn.execute("CREATE TABLE unrelated (x TEXT)", ())
        .await
        .unwrap();
    {
        let mut select = conn
            .prepare_cached("SELECT a FROM t WHERE b = ?1")
            .await
            .unwrap();
        let mut rows = select.query(["b0"]).await.unwrap();
        while rows.next().await.unwrap().is_some() {}
    }

    conn.execute("ALTER TABLE t DROP COLUMN other", ())
        .await
        .unwrap();
    conn.execute("COMMIT", ()).await.unwrap();

    assert_eq!(
        collect_values(&conn, "SELECT * FROM t").await,
        vec![vec![Value::Text("a0".into()), Value::Text("b0".into())]]
    );
    assert_eq!(
        collect_values(&conn, "SELECT a FROM t WHERE b = 'b0'").await,
        vec![vec![Value::Text("a0".into())]]
    );
    assert_eq!(
        collect_values(&conn, "PRAGMA integrity_check").await,
        vec![vec![Value::Text("ok".into())]]
    );
}

#[tokio::test]
async fn test_drop_column_after_schema_change_in_txn_with_live_upsert_statement() {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();
    conn.execute(
        "CREATE TABLE t (id TEXT PRIMARY KEY, other TEXT, v TEXT)",
        (),
    )
    .await
    .unwrap();

    conn.execute("BEGIN", ()).await.unwrap();
    conn.execute("ALTER TABLE t ADD COLUMN extra TEXT", ())
        .await
        .unwrap();
    let mut upsert = conn
        .prepare(
            "INSERT INTO t (id, v) VALUES (?1, ?2) ON CONFLICT(id) DO UPDATE SET v = excluded.v",
        )
        .await
        .unwrap();
    upsert.execute(["k", "v0"]).await.unwrap();

    conn.execute("ALTER TABLE t DROP COLUMN other", ())
        .await
        .unwrap();
    upsert.execute(["k", "v1"]).await.unwrap();
    drop(upsert);
    conn.execute("COMMIT", ()).await.unwrap();

    assert_eq!(
        collect_values(&conn, "SELECT * FROM t").await,
        vec![vec![
            Value::Text("k".into()),
            Value::Text("v1".into()),
            Value::Null
        ]]
    );
    assert_eq!(
        collect_values(&conn, "PRAGMA integrity_check").await,
        vec![vec![Value::Text("ok".into())]]
    );
}

#[tokio::test]
async fn test_prepare_cached_batch_insert_delete_pattern() {
    #[derive(Clone)]
    struct Host {
        name: String,
        app: String,
        address: String,
        namespace: String,
        cloud_cluster_name: String,
        allowed_ips: Vec<String>,
        updated_at: std::time::SystemTime,
        deleted: bool,
    }

    fn serialize_allowed_ips(allowed_ips: &[String]) -> String {
        allowed_ips.join(",")
    }

    fn system_time_to_unix_seconds(ts: std::time::SystemTime) -> i64 {
        let duration = ts
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system time should be after unix epoch");
        duration.as_secs() as i64
    }

    async fn insert_hosts(conn: &turso::Connection, hosts: &[Host]) -> Result<(), Error> {
        if hosts.is_empty() {
            return Ok(());
        }

        conn.execute("BEGIN", ()).await?;

        let mut insert_stmt = conn
            .prepare_cached(
                "INSERT INTO hosts (name, app, address, namespace, cloud_cluster_name, allowed_ips, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(name) DO UPDATE SET
                 app = excluded.app,
                 address = excluded.address,
                 namespace = excluded.namespace,
                 cloud_cluster_name = excluded.cloud_cluster_name,
                 allowed_ips = excluded.allowed_ips,
                 updated_at = excluded.updated_at",
            )
            .await?;
        let mut delete_stmt = conn
            .prepare_cached("DELETE FROM hosts WHERE name = ?1")
            .await?;

        let result = async {
            for host in hosts {
                if host.deleted {
                    delete_stmt.execute([host.name.as_str()]).await?;
                    continue;
                }

                let allowed_ips = serialize_allowed_ips(&host.allowed_ips);
                let updated_at = system_time_to_unix_seconds(host.updated_at);
                insert_stmt
                    .execute((
                        host.name.as_str(),
                        host.app.as_str(),
                        host.address.as_str(),
                        host.namespace.as_str(),
                        host.cloud_cluster_name.as_str(),
                        allowed_ips,
                        updated_at,
                    ))
                    .await?;
            }
            Ok(())
        }
        .await;

        match result {
            Ok(()) => {
                conn.execute("COMMIT", ()).await?;
                Ok(())
            }
            Err(err) => {
                let _ = conn.execute("ROLLBACK", ()).await;
                Err(err)
            }
        }
    }

    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    conn.execute(
        "CREATE TABLE hosts (
            name TEXT PRIMARY KEY,
            app TEXT,
            address TEXT,
            namespace TEXT,
            cloud_cluster_name TEXT,
            allowed_ips TEXT,
            updated_at INTEGER
        )",
        (),
    )
    .await
    .unwrap();

    let base_time = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
    let hosts = vec![
        Host {
            name: "a".to_string(),
            app: "app_a".to_string(),
            address: "10.0.0.1".to_string(),
            namespace: "ns".to_string(),
            cloud_cluster_name: "cluster".to_string(),
            allowed_ips: vec!["10.0.0.0/24".to_string()],
            updated_at: base_time,
            deleted: false,
        },
        Host {
            name: "b".to_string(),
            app: "app_b".to_string(),
            address: "10.0.0.2".to_string(),
            namespace: "ns".to_string(),
            cloud_cluster_name: "cluster".to_string(),
            allowed_ips: vec!["10.0.1.0/24".to_string()],
            updated_at: base_time,
            deleted: false,
        },
        Host {
            name: "a".to_string(),
            app: "app_a".to_string(),
            address: "10.0.0.1".to_string(),
            namespace: "ns".to_string(),
            cloud_cluster_name: "cluster".to_string(),
            allowed_ips: vec!["10.0.0.0/24".to_string()],
            updated_at: base_time,
            deleted: true,
        },
    ];

    insert_hosts(&conn, &hosts).await.unwrap();

    let mut rows = conn
        .query("SELECT name FROM hosts ORDER BY name", ())
        .await
        .unwrap();
    let first = rows
        .next()
        .await
        .unwrap()
        .unwrap()
        .get::<String>(0)
        .unwrap();
    assert_eq!(first, "b");
    assert!(rows.next().await.unwrap().is_none());
}

#[tokio::test]
async fn test_prepare_cached_multiple_statements() {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    conn.execute("CREATE TABLE t (id INTEGER, value TEXT)", ())
        .await
        .unwrap();

    // Cache multiple different statements
    let queries = vec![
        "SELECT * FROM t WHERE id = ?",
        "SELECT * FROM t WHERE value = ?",
        "INSERT INTO t VALUES (?, ?)",
    ];

    for query in &queries {
        let _ = conn.prepare_cached(*query).await.unwrap();
    }

    // All should be cached and work correctly
    let mut stmt1 = conn.prepare_cached(queries[0]).await.unwrap();
    let mut stmt2 = conn.prepare_cached(queries[1]).await.unwrap();
    let mut stmt3 = conn.prepare_cached(queries[2]).await.unwrap();

    // Insert data
    stmt3
        .execute(vec![Value::Integer(1), Value::Text("test".into())])
        .await
        .unwrap();

    // Query using both cached SELECT statements
    let mut rows = stmt1.query(vec![Value::Integer(1)]).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 1);
    drop(rows);

    let mut rows = stmt2.query(vec![Value::Text("test".into())]).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<String>(1).unwrap(), "test");
}

#[tokio::test]
async fn test_prepare_cached_independent_state() {
    // Verify that each cached statement has independent execution state
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    conn.execute("CREATE TABLE t (id INTEGER)", ())
        .await
        .unwrap();

    for i in 1..=5 {
        conn.execute(&format!("INSERT INTO t VALUES ({i})"), ())
            .await
            .unwrap();
    }

    let query = "SELECT * FROM t ORDER BY id";

    // Get two statements from cache
    let mut stmt1 = conn.prepare_cached(query).await.unwrap();
    let mut stmt2 = conn.prepare_cached(query).await.unwrap();

    // Start iterating with stmt1
    let mut rows1 = stmt1.query(()).await.unwrap();
    let row1 = rows1.next().await.unwrap().unwrap();
    assert_eq!(row1.get::<i64>(0).unwrap(), 1);

    // Start iterating with stmt2 - should have its own state
    let mut rows2 = stmt2.query(()).await.unwrap();
    let row2 = rows2.next().await.unwrap().unwrap();
    assert_eq!(row2.get::<i64>(0).unwrap(), 1);

    // Continue with stmt1 - should be at next row
    let row1 = rows1.next().await.unwrap().unwrap();
    assert_eq!(row1.get::<i64>(0).unwrap(), 2);

    // Continue with stmt2 - should also be at next row (independent state)
    let row2 = rows2.next().await.unwrap().unwrap();
    assert_eq!(row2.get::<i64>(0).unwrap(), 2);
}

#[tokio::test]
async fn test_prepare_cached_with_parameters() {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    conn.execute(
        "CREATE TABLE users (id INTEGER, name TEXT, age INTEGER)",
        (),
    )
    .await
    .unwrap();

    conn.execute("INSERT INTO users VALUES (1, 'Alice', 30)", ())
        .await
        .unwrap();
    conn.execute("INSERT INTO users VALUES (2, 'Bob', 25)", ())
        .await
        .unwrap();
    conn.execute("INSERT INTO users VALUES (3, 'Charlie', 35)", ())
        .await
        .unwrap();

    let query = "SELECT name FROM users WHERE age > ?";

    // Use cached statement with different parameters
    let mut stmt = conn.prepare_cached(query).await.unwrap();

    let mut rows = stmt.query(vec![Value::Integer(25)]).await.unwrap();
    let mut names = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        names.push(row.get::<String>(0).unwrap());
    }
    assert_eq!(names.len(), 2);
    assert!(names.contains(&"Alice".to_string()));
    assert!(names.contains(&"Charlie".to_string()));
    drop(rows);

    // Reuse cached statement with different parameter
    let mut rows = stmt.query(vec![Value::Integer(30)]).await.unwrap();
    let mut names = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        names.push(row.get::<String>(0).unwrap());
    }
    assert_eq!(names.len(), 1);
    assert_eq!(names[0], "Charlie");
}

#[tokio::test]
async fn test_prepare_cached_stress() {
    // Stress test to ensure cache works correctly under repeated use
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, value TEXT)", ())
        .await
        .unwrap();

    let insert_query = "INSERT INTO t (id, value) VALUES (?, ?)";
    let select_query = "SELECT value FROM t WHERE id = ?";

    // Insert many rows using cached statement
    for i in 0..100 {
        let mut stmt = conn.prepare_cached(insert_query).await.unwrap();
        stmt.execute(vec![Value::Integer(i), Value::Text(format!("value_{i}"))])
            .await
            .unwrap();
    }

    // Query many times using cached statement
    for i in 0..100 {
        let mut stmt = conn.prepare_cached(select_query).await.unwrap();
        let mut rows = stmt.query(vec![Value::Integer(i)]).await.unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<String>(0).unwrap(), format!("value_{i}"));
    }
}

#[tokio::test]
async fn test_prepare_vs_prepare_cached_equivalence() {
    // Verify that prepare_cached produces same results as prepare
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    conn.execute("CREATE TABLE t (x INTEGER, y TEXT)", ())
        .await
        .unwrap();

    conn.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')", ())
        .await
        .unwrap();

    let query = "SELECT * FROM t ORDER BY x";

    // Results from prepare
    let mut stmt1 = conn.prepare(query).await.unwrap();
    let mut rows1 = stmt1.query(()).await.unwrap();
    let mut results1 = Vec::new();
    while let Some(row) = rows1.next().await.unwrap() {
        results1.push((row.get::<i64>(0).unwrap(), row.get::<String>(1).unwrap()));
    }

    // Results from prepare_cached
    let mut stmt2 = conn.prepare_cached(query).await.unwrap();
    let mut rows2 = stmt2.query(()).await.unwrap();
    let mut results2 = Vec::new();
    while let Some(row) = rows2.next().await.unwrap() {
        results2.push((row.get::<i64>(0).unwrap(), row.get::<String>(1).unwrap()));
    }

    // Should produce identical results
    assert_eq!(results1, results2);
    assert_eq!(
        results1,
        vec![
            (1, "a".to_string()),
            (2, "b".to_string()),
            (3, "c".to_string()),
        ]
    );
}

/// This will fail if self.once is not reset in ProgramState::reset.
#[tokio::test]
async fn test_once_not_cleared_on_reset_with_coroutine() {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    // This query generates bytecode with Once inside a coroutine:
    // The outer FROM-clause subquery creates a coroutine, and the inner
    // scalar subquery (SELECT 1) uses Once to evaluate only once per execution.
    let mut stmt = conn
        .prepare("SELECT * FROM (SELECT (SELECT 1))")
        .await
        .unwrap();

    let mut rows = stmt.query(()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    let value: i64 = row.get(0).unwrap();
    assert_eq!(value, 1);
    assert!(rows.next().await.unwrap().is_none());
    drop(rows);

    stmt.reset().unwrap();

    let mut rows = stmt.query(()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();

    assert_eq!(
        row.get_value(0).unwrap(),
        Value::Integer(1),
        "Second execution should return 1, not Null. Bug: state.once not cleared in reset()"
    );
}

#[tokio::test]
async fn test_strict_tables() {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    // Create a STRICT table
    conn.execute(
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT) STRICT",
        (),
    )
    .await
    .unwrap();

    // Insert valid data
    conn.execute("INSERT INTO users VALUES (1, 'Alice')", ())
        .await
        .unwrap();

    // Query the data
    let mut rows = conn.query("SELECT id, name FROM users", ()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 1);
    assert_eq!(row.get::<String>(1).unwrap(), "Alice");
}

#[tokio::test]
async fn test_generated_columns_work_without_a_flag() {
    let temp_dir = tempfile::tempdir().unwrap();
    let db_file = temp_dir.path().join("generated-columns.db");
    let db_file = db_file.to_str().unwrap();

    {
        let db = Builder::new_local(db_file).build().await.unwrap();
        let conn = db.connect().unwrap();
        conn.execute(
            "CREATE TABLE t (a INTEGER, b INTEGER GENERATED ALWAYS AS (a * 2))",
            (),
        )
        .await
        .unwrap();
        conn.execute("ALTER TABLE t ADD COLUMN c AS (a + 1)", ())
            .await
            .unwrap();
        conn.execute("INSERT INTO t (a) VALUES (21)", ())
            .await
            .unwrap();
    }

    // Loading a schema that has generated columns does not need a flag either.
    let db = Builder::new_local(db_file).build().await.unwrap();
    let conn = db.connect().unwrap();
    let mut rows = conn.query("SELECT a, b, c FROM t", ()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 21);
    assert_eq!(row.get::<i64>(1).unwrap(), 42);
    assert_eq!(row.get::<i64>(2).unwrap(), 22);
}

// Helper to collect all integer values from a single-column query.
async fn collect_ids(conn: &turso::Connection, sql: &str) -> Vec<i64> {
    let mut rows = conn.query(sql, ()).await.unwrap();
    let mut ids = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        let id: i64 = row.get(0).unwrap();
        ids.push(id);
    }
    ids
}

#[tokio::test]
async fn test_check_on_conflict_fail() {
    // FAIL: error on the violating statement, transaction stays active.
    // Prior inserts within the transaction are preserved and can be committed.
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    conn.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, value INTEGER CHECK(value > 0))",
        (),
    )
    .await
    .unwrap();
    conn.execute("BEGIN", ()).await.unwrap();
    conn.execute("INSERT INTO t VALUES(1, 10)", ())
        .await
        .unwrap();

    // This should fail but keep the transaction active
    let err = conn
        .execute("INSERT OR FAIL INTO t VALUES(2, -5)", ())
        .await;
    assert!(
        err.is_err(),
        "INSERT OR FAIL should error on CHECK violation"
    );

    // Transaction is still active — commit it
    conn.execute("COMMIT", ()).await.unwrap();

    // Row 1 should have survived
    let ids = collect_ids(&conn, "SELECT id FROM t ORDER BY id").await;
    assert_eq!(ids, vec![1]);
}

#[tokio::test]
async fn test_check_on_conflict_abort() {
    // ABORT (default): error on the violating statement, transaction stays active.
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    conn.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, value INTEGER CHECK(value > 0))",
        (),
    )
    .await
    .unwrap();
    conn.execute("BEGIN", ()).await.unwrap();
    conn.execute("INSERT INTO t VALUES(1, 10)", ())
        .await
        .unwrap();

    let err = conn
        .execute("INSERT OR ABORT INTO t VALUES(2, -5)", ())
        .await;
    assert!(
        err.is_err(),
        "INSERT OR ABORT should error on CHECK violation"
    );

    conn.execute("COMMIT", ()).await.unwrap();

    let ids = collect_ids(&conn, "SELECT id FROM t ORDER BY id").await;
    assert_eq!(ids, vec![1]);
}

#[tokio::test]
async fn test_check_on_conflict_rollback() {
    // ROLLBACK: rolls back the entire transaction.
    // Prior inserts within the transaction are lost, but committed rows survive.
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    conn.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, value INTEGER CHECK(value > 0))",
        (),
    )
    .await
    .unwrap();
    // Commit row 1 outside the transaction
    conn.execute("INSERT INTO t VALUES(1, 10)", ())
        .await
        .unwrap();

    conn.execute("BEGIN", ()).await.unwrap();
    conn.execute("INSERT INTO t VALUES(2, 20)", ())
        .await
        .unwrap();

    // This should fail AND roll back the transaction
    let err = conn
        .execute("INSERT OR ROLLBACK INTO t VALUES(3, -5)", ())
        .await;
    assert!(
        err.is_err(),
        "INSERT OR ROLLBACK should error on CHECK violation"
    );

    // Transaction was rolled back — row 2 is lost, row 1 survives
    let ids = collect_ids(&conn, "SELECT id FROM t ORDER BY id").await;
    assert_eq!(ids, vec![1]);
}

#[tokio::test]
async fn test_check_on_conflict_replace() {
    // REPLACE: for CHECK constraints, behaves like ABORT.
    // Error, transaction stays active.
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    conn.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, value INTEGER CHECK(value > 0))",
        (),
    )
    .await
    .unwrap();
    conn.execute("BEGIN", ()).await.unwrap();
    conn.execute("INSERT INTO t VALUES(1, 10)", ())
        .await
        .unwrap();

    let err = conn
        .execute("INSERT OR REPLACE INTO t VALUES(1, -5)", ())
        .await;
    assert!(
        err.is_err(),
        "INSERT OR REPLACE should error on CHECK violation"
    );

    conn.execute("COMMIT", ()).await.unwrap();

    let ids = collect_ids(&conn, "SELECT id FROM t ORDER BY id").await;
    assert_eq!(ids, vec![1]);
}

use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tempfile::tempdir;
use tokio::sync::Barrier;

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_lost_updates() {
    let (db, _dir) = setup_mvcc_db(
        "CREATE TABLE counter(id INTEGER PRIMARY KEY, val INTEGER);
         INSERT INTO counter VALUES(1, 0);",
    )
    .await;

    let num_workers: usize = 16;
    let rounds: i64 = 100;
    let total_committed = Arc::new(AtomicI64::new(0));

    for _round in 0..rounds {
        let barrier = Arc::new(Barrier::new(num_workers));
        let mut handles = Vec::new();

        for _ in 0..num_workers {
            let conn = db.connect().unwrap();
            let barrier = barrier.clone();
            let total_committed = total_committed.clone();
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                if conn.execute("BEGIN CONCURRENT", ()).await.is_err() {
                    return;
                }
                if conn
                    .execute("UPDATE counter SET val = val + 1 WHERE id = 1", ())
                    .await
                    .is_err()
                {
                    let _ = conn.execute("ROLLBACK", ()).await;
                    return;
                }
                match conn.execute("COMMIT", ()).await {
                    Ok(_) => {
                        total_committed.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(_) => {
                        let _ = conn.execute("ROLLBACK", ()).await;
                    }
                }
            }));
        }
        for handle in handles {
            handle.await.unwrap();
        }
    }

    let conn = db.connect().unwrap();
    let val = query_i64(&conn, "SELECT val FROM counter WHERE id = 1").await;
    let committed = total_committed.load(Ordering::Relaxed);
    assert_eq!(
        val, committed,
        "Lost updates! counter={val} but {committed} transactions committed successfully"
    );
}

#[tokio::test]
async fn test_busy_timeout_pragma_does_not_wait_on_unrelated_writer() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("busy-timeout-pragma.db");
    let db = Builder::new_local(db_path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let writer = db.connect().unwrap();
    let reader = db.connect().unwrap();

    writer
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, val INTEGER)", ())
        .await
        .unwrap();
    writer
        .execute("INSERT INTO t VALUES(1, 10)", ())
        .await
        .unwrap();

    writer.execute("BEGIN", ()).await.unwrap();
    writer
        .execute("UPDATE t SET val = 20 WHERE id = 1", ())
        .await
        .unwrap();

    let visible_before_commit = query_i64(&reader, "SELECT val FROM t WHERE id = 1").await;
    assert_eq!(visible_before_commit, 10);

    tokio::time::timeout(
        Duration::from_millis(250),
        reader.execute("PRAGMA busy_timeout = 30000", ()),
    )
    .await
    .expect("busy_timeout pragma should not block on another connection's write txn")
    .unwrap();

    let visible_after_pragma = query_i64(&reader, "SELECT val FROM t WHERE id = 1").await;
    assert_eq!(visible_after_pragma, 10);

    writer.execute("COMMIT", ()).await.unwrap();

    let visible_after_commit = query_i64(&reader, "SELECT val FROM t WHERE id = 1").await;
    assert_eq!(visible_after_commit, 20);
}

/// Helper: create MVCC-enabled file-backed database with given schema
async fn setup_mvcc_db(schema: &str) -> (turso::Database, tempfile::TempDir) {
    setup_mvcc_db_with_options(schema).await
}

/// Helper: create MVCC-enabled file-backed database with options
async fn setup_mvcc_db_with_options(schema: &str) -> (turso::Database, tempfile::TempDir) {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("test.db");
    let builder = Builder::new_local(db_path.to_str().unwrap());
    let db = builder.build().await.unwrap();
    let conn = db.connect().unwrap();
    // PRAGMA journal_mode returns a row, so use query() to consume it
    let mut rows = conn
        .query("PRAGMA journal_mode = 'mvcc'", ())
        .await
        .unwrap();
    while let Ok(Some(_)) = rows.next().await {}
    drop(rows);
    if !schema.is_empty() {
        conn.execute_batch(schema).await.unwrap();
    }
    (db, dir)
}

/// Helper: query a single i64 value
async fn query_i64(conn: &turso::Connection, sql: &str) -> i64 {
    let mut rows = conn.query(sql, ()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    row.get::<i64>(0).unwrap()
}

#[tokio::test]
async fn test_mvcc_reopen_rollback_does_not_reuse_restored_rowid() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("mvcc-rowid-rollback.db");
    let db_path = db_path.to_str().unwrap();

    {
        let db = Builder::new_local(db_path).build().await.unwrap();
        let conn = db.connect().unwrap();
        drain_query(&conn, "PRAGMA journal_mode = 'mvcc'").await;
        conn.execute("CREATE TABLE t (value TEXT UNIQUE)", ())
            .await
            .unwrap();
        conn.execute("INSERT INTO t VALUES ('one'), ('two'), ('three')", ())
            .await
            .unwrap();
        drain_query(&conn, "PRAGMA wal_checkpoint(TRUNCATE)").await;
    }

    {
        let db = Builder::new_local(db_path).build().await.unwrap();
        let conn = db.connect().unwrap();
        conn.execute("PRAGMA data_sync_retry = 1", ())
            .await
            .unwrap();
        conn.execute("BEGIN CONCURRENT", ()).await.unwrap();
        conn.execute("DELETE FROM t WHERE rowid IN (2, 3)", ())
            .await
            .unwrap();
        assert!(matches!(
            conn.execute("INSERT INTO t VALUES ('one')", ()).await,
            Err(Error::Constraint(_))
        ));
        conn.execute("ROLLBACK", ()).await.unwrap();
        conn.execute("INSERT INTO t VALUES ('four')", ())
            .await
            .unwrap();

        assert_eq!(
            collect_values(
                &conn,
                "SELECT rowid, value FROM t NOT INDEXED ORDER BY rowid",
            )
            .await,
            vec![
                vec![Value::Integer(1), Value::Text("one".to_string())],
                vec![Value::Integer(2), Value::Text("two".to_string())],
                vec![Value::Integer(3), Value::Text("three".to_string())],
                vec![Value::Integer(4), Value::Text("four".to_string())],
            ]
        );
    }
}

#[tokio::test]
async fn test_mvcc_savepoint_rollback_does_not_reuse_restored_rowid() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("mvcc-savepoint-rowid-rollback.db");
    let db_path = db_path.to_str().unwrap();

    {
        let db = Builder::new_local(db_path).build().await.unwrap();
        let conn = db.connect().unwrap();
        drain_query(&conn, "PRAGMA journal_mode = 'mvcc'").await;
        conn.execute("CREATE TABLE t (value TEXT UNIQUE)", ())
            .await
            .unwrap();
        conn.execute("INSERT INTO t VALUES ('one')", ())
            .await
            .unwrap();
        conn.execute("INSERT INTO t VALUES ('two')", ())
            .await
            .unwrap();
        conn.execute("INSERT INTO t VALUES ('three')", ())
            .await
            .unwrap();
        drain_query(&conn, "PRAGMA wal_checkpoint(TRUNCATE)").await;
    }

    {
        let db = Builder::new_local(db_path).build().await.unwrap();
        let conn = db.connect().unwrap();
        conn.execute("PRAGMA data_sync_retry = 1", ())
            .await
            .unwrap();
        conn.execute("BEGIN CONCURRENT", ()).await.unwrap();
        conn.execute("SAVEPOINT sp", ()).await.unwrap();
        conn.execute("DELETE FROM t WHERE rowid = 3", ())
            .await
            .unwrap();
        conn.execute("DELETE FROM t WHERE rowid = 2", ())
            .await
            .unwrap();
        assert!(matches!(
            conn.execute("INSERT INTO t VALUES ('one')", ()).await,
            Err(Error::Constraint(_))
        ));
        conn.execute("ROLLBACK TO sp", ()).await.unwrap();
        conn.execute("RELEASE sp", ()).await.unwrap();
        conn.execute("INSERT INTO t VALUES ('four')", ())
            .await
            .unwrap();
        conn.execute("COMMIT", ()).await.unwrap();
        drain_query(&conn, "PRAGMA wal_checkpoint(TRUNCATE)").await;

        assert_eq!(
            collect_values(
                &conn,
                "SELECT rowid, value FROM t NOT INDEXED ORDER BY rowid"
            )
            .await,
            vec![
                vec![Value::Integer(1), Value::Text("one".to_string())],
                vec![Value::Integer(2), Value::Text("two".to_string())],
                vec![Value::Integer(3), Value::Text("three".to_string())],
                vec![Value::Integer(4), Value::Text("four".to_string())],
            ]
        );
        assert_eq!(
            collect_values(&conn, "PRAGMA integrity_check").await,
            vec![vec![Value::Text("ok".to_string())]]
        );
    }
}

async fn drain_query(conn: &turso::Connection, sql: &str) {
    let mut rows = conn.query(sql, ()).await.unwrap();
    while rows.next().await.unwrap().is_some() {}
}

async fn collect_values(conn: &turso::Connection, sql: &str) -> Vec<Vec<Value>> {
    let mut rows = conn.query(sql, ()).await.unwrap();
    let mut output = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        let mut values = Vec::with_capacity(row.column_count());
        for idx in 0..row.column_count() {
            values.push(row.get_value(idx).unwrap());
        }
        output.push(values);
    }
    output
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "FIXME: This test hangs on main"]
async fn test_deadlock_join_during_writes() {
    let (db, _dir) = setup_mvcc_db(
        "CREATE TABLE orders(id INTEGER PRIMARY KEY, customer_id INTEGER, amount INTEGER);
         CREATE TABLE customers(id INTEGER PRIMARY KEY, name TEXT);
         INSERT INTO customers VALUES(1, 'alice');
         INSERT INTO customers VALUES(2, 'bob');
         INSERT INTO customers VALUES(3, 'charlie');",
    )
    .await;

    let done = Arc::new(AtomicBool::new(false));
    let mut handles = vec![];

    // Writers: insert orders for various customers
    for w in 0..4 {
        let db = db.clone();
        let done = done.clone();
        handles.push(tokio::spawn(async move {
            let conn = db.connect().unwrap();
            let mut i = 0u64;
            while !done.load(Ordering::Relaxed) {
                let id = (w as u64) * 100000 + i;
                let cust = (i % 3) + 1;
                let _ = conn.execute("BEGIN CONCURRENT", ()).await;
                let _ = conn
                    .execute(
                        &format!("INSERT INTO orders VALUES({}, {}, {})", id, cust, 10),
                        (),
                    )
                    .await;
                let _ = conn.execute("COMMIT", ()).await;
                i += 1;
            }
        }));
    }

    // Readers: do JOINs (THIS IS WHAT TRIGGERS THE HANG)
    for _ in 0..4 {
        let db = db.clone();
        let done = done.clone();
        handles.push(tokio::spawn(async move {
            let conn = db.connect().unwrap();
            while !done.load(Ordering::Relaxed) {
                let _ = conn.execute("BEGIN CONCURRENT", ()).await;
                let _orphans = match conn
                    .query(
                        "SELECT COUNT(*) FROM orders o LEFT JOIN customers c ON o.customer_id = c.id WHERE c.id IS NULL",
                        (),
                    )
                    .await
                {
                    Ok(mut rows) => match rows.next().await {
                        Ok(Some(row)) => row.get::<i64>(0).unwrap_or(0),
                        _ => 0,
                    },
                    Err(_) => 0,
                };
                let _ = conn.execute("COMMIT", ()).await;
            }
        }));
    }

    // If this test hangs here, the bug is confirmed.
    tokio::time::sleep(Duration::from_secs(3)).await;
    done.store(true, Ordering::Relaxed);
    for handle in handles {
        // This await will never return if threads are deadlocked
        handle.await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_snapshot_isolation_violation() {
    let (db, _dir) = setup_mvcc_db("CREATE TABLE t(id INTEGER PRIMARY KEY, val INTEGER)").await;

    let done = Arc::new(AtomicBool::new(false));
    let violation_found = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();

    // 4 writers: continuously insert batches of 5 rows
    for w in 0..4i64 {
        let conn = db.connect().unwrap();
        let done = done.clone();
        handles.push(tokio::spawn(async move {
            let mut i = 0i64;
            while !done.load(Ordering::Relaxed) {
                if conn.execute("BEGIN CONCURRENT", ()).await.is_err() {
                    continue;
                }
                let mut ok = true;
                for j in 0..5i64 {
                    let id = w * 100_000 + i * 5 + j;
                    if conn
                        .execute(&format!("INSERT INTO t VALUES({id}, {id})"), ())
                        .await
                        .is_err()
                    {
                        ok = false;
                        break;
                    }
                }
                if ok {
                    if conn.execute("COMMIT", ()).await.is_err() {
                        let _ = conn.execute("ROLLBACK", ()).await;
                    }
                } else {
                    let _ = conn.execute("ROLLBACK", ()).await;
                }
                i += 1;
            }
        }));
    }

    // 4 readers: open snapshot, read COUNT(*) twice, assert they match
    for _ in 0..4 {
        let conn = db.connect().unwrap();
        let done = done.clone();
        let violation_found = violation_found.clone();
        handles.push(tokio::spawn(async move {
            while !done.load(Ordering::Relaxed) {
                if conn.execute("BEGIN CONCURRENT", ()).await.is_err() {
                    continue;
                }
                let count1 = query_i64(&conn, "SELECT COUNT(*) FROM t").await;
                tokio::task::yield_now().await; // Let writers commit between reads
                let count2 = query_i64(&conn, "SELECT COUNT(*) FROM t").await;
                let _ = conn.execute("COMMIT", ()).await;
                if count1 != count2 {
                    violation_found.store(true, Ordering::Relaxed);
                    eprintln!(
                        "VIOLATION: COUNT changed {} -> {} within same txn (delta={})",
                        count1,
                        count2,
                        count2 - count1
                    );
                }
            }
        }));
    }

    tokio::time::sleep(Duration::from_secs(3)).await;
    done.store(true, Ordering::Relaxed);
    for handle in handles {
        let _ = handle.await;
    }

    assert!(
        !violation_found.load(Ordering::Relaxed),
        "Snapshot isolation violated: COUNT(*) changed within a single BEGIN CONCURRENT txn"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_ghost_commits() {
    for iteration in 0..100 {
        if iteration % 100 == 0 {
            eprintln!("test_ghost_commits: Iteration {iteration}");
        }
        let (db, _dir) = setup_mvcc_db("CREATE TABLE t(id INTEGER PRIMARY KEY, val INTEGER)").await;

        let num_workers: usize = 8;
        let ops_per_worker: i64 = 100;
        let barrier = Arc::new(Barrier::new(num_workers));
        let mut handles = Vec::new();

        for worker_id in 0..num_workers as i64 {
            let conn = db.connect().unwrap();
            let barrier = barrier.clone();
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                let mut successes = 0i64;
                let mut errors = 0i64;
                for i in 0..ops_per_worker {
                    let id = worker_id * 10_000 + i;
                    // Autocommit INSERT (no explicit BEGIN/COMMIT)
                    match conn
                        .execute(&format!("INSERT INTO t VALUES({id}, {i})"), ())
                        .await
                    {
                        Ok(_) => successes += 1,
                        Err(turso::Error::Busy(_) | turso::Error::BusySnapshot(_)) => errors += 1, // Busy("database is locked")
                        Err(e) => panic!("unexpected error: {e:?}"),
                    }
                }
                (successes, errors)
            }));
        }

        let mut total_successes = 0i64;
        let mut total_errors = 0i64;
        for handle in handles {
            let (s, e) = handle.await.unwrap();
            total_successes += s;
            total_errors += e;
        }

        let conn = db.connect().unwrap();
        let actual_rows = query_i64(&conn, "SELECT COUNT(*) FROM t").await;
        if iteration % 100 == 0 {
            eprintln!(
                "test_ghost_commits: Iteration {iteration}, actual_rows={actual_rows}, total_successes={total_successes}, total_errors={total_errors}"
            );
        }
        assert_eq!(
            actual_rows,
            total_successes,
            "Ghost commits! {actual_rows} rows in DB but only {total_successes} reported as Ok ({total_errors} errors). \
             {} inserts committed despite returning Busy.",
            total_successes - actual_rows,
        );
    }
}

/// AUTOINCREMENT is supported in MVCC mode via the sequence-backed
/// implementation: each AUTOINCREMENT table implicitly creates a
/// `__turso_internal_seq___turso_internal_autoincrement_<table>` backing
/// table, and rowid allocation goes through the shared Sequence atomic so
/// concurrent inserts don't conflict on `sqlite_sequence`. Verify CREATE
/// TABLE with AUTOINCREMENT succeeds and assigns monotonic rowids.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_autoincrement_works_in_mvcc() {
    let (db, _dir) = setup_mvcc_db("").await;
    let conn = db.connect().unwrap();

    conn.execute(
        "CREATE TABLE t(a INTEGER PRIMARY KEY AUTOINCREMENT, b TEXT)",
        (),
    )
    .await
    .unwrap();
    conn.execute("INSERT INTO t(b) VALUES ('one')", ())
        .await
        .unwrap();
    conn.execute("INSERT INTO t(b) VALUES ('two')", ())
        .await
        .unwrap();

    let max = query_i64(&conn, "SELECT MAX(a) FROM t").await;
    assert_eq!(max, 2, "AUTOINCREMENT must assign monotonic rowids");
}

#[tokio::test]
async fn test_invalid_transaction_state_on_rows_drop() {
    const SQL_CREATE: &str = "
    CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER);
    INSERT INTO t(v) VALUES (1), (2), (3);";
    const SQL_QUERY: &str = "SELECT v FROM t;";
    let mut conn = turso::Builder::new_local(":memory:")
        .build()
        .await
        .unwrap()
        .connect()
        .unwrap();
    conn.execute_batch(SQL_CREATE).await.unwrap();
    let tx = conn.transaction().await.unwrap();
    let mut stmt = tx.prepare(SQL_QUERY).await.unwrap();
    let mut rows = stmt.query(()).await.unwrap();
    let _first = rows.next().await.unwrap();
    drop(rows);
    drop(stmt);
    tx.commit().await.unwrap();
}

#[tokio::test]
async fn test_invalid_transaction_state_on_rows_drop_mvcc() {
    const SQL_CREATE: &str = "
    CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER);
    INSERT INTO t(v) VALUES (1), (2), (3);";
    const SQL_QUERY: &str = "SELECT v FROM t;";
    let (db, _dir) = setup_mvcc_db(SQL_CREATE).await;
    let mut conn = db.connect().unwrap();
    let tx = conn.transaction().await.unwrap();
    let mut stmt = tx.prepare(SQL_QUERY).await.unwrap();
    let mut rows = stmt.query(()).await.unwrap();
    let _first = rows.next().await.unwrap();
    drop(rows);
    drop(stmt);
    tx.commit().await.unwrap();
}

#[cfg(all(unix, target_pointer_width = "64"))]
#[tokio::test]
async fn test_multiprocess_wal_second_process_open() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("multiprocess-second-open.db");
    let db_path_str = db_path.to_str().unwrap();

    let db = Builder::new_local(db_path_str)
        .experimental_multiprocess_wal(true)
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    conn.execute("CREATE TABLE test (x INTEGER)", ())
        .await
        .unwrap();
    conn.execute("INSERT INTO test (x) VALUES (1)", ())
        .await
        .unwrap();

    let current_exe = std::env::current_exe().unwrap();
    let child_output = std::process::Command::new(&current_exe)
        .arg("multiprocess_wal_second_open_child_process")
        .arg("--exact")
        .arg("--nocapture")
        .env("TURSO_MULTIPROCESS_DB_PATH", db_path_str)
        .output()
        .unwrap();
    let child_stdout = String::from_utf8_lossy(&child_output.stdout);
    assert!(
        child_output.status.success() && child_stdout.contains("1 passed"),
        "second multiprocess open must succeed in a child process: stdout={child_stdout}; stderr={}",
        String::from_utf8_lossy(&child_output.stderr)
    );
}

#[cfg(all(unix, target_pointer_width = "64"))]
#[tokio::test]
async fn multiprocess_wal_second_open_child_process() {
    let Some(db_path) = std::env::var_os("TURSO_MULTIPROCESS_DB_PATH") else {
        return;
    };

    let db = Builder::new_local(db_path.to_str().unwrap())
        .experimental_multiprocess_wal(true)
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    let mut rows = conn.query("SELECT count(*) FROM test", ()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get_value(0).unwrap(), Value::Integer(1));
}

#[tokio::test]
async fn test_typed_numeric_row_conversions() {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();

    let mut rows = conn
        .query(
            "SELECT
                -2147483649, -2147483648, 2147483647, 2147483648,
                -1, 0, 4294967295, 4294967296, 9223372036854775807,
                9007199254740993",
            (),
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();

    assert!(matches!(
        row.get::<i32>(0),
        Err(Error::ConversionFailure(message))
            if message == "integer overflow"
    ));
    assert_eq!(row.get::<i32>(1).unwrap(), i32::MIN);
    assert_eq!(row.get::<i32>(2).unwrap(), i32::MAX);
    assert!(matches!(
        row.get::<i32>(3),
        Err(Error::ConversionFailure(message))
            if message == "integer overflow"
    ));

    assert!(matches!(
        row.get::<u32>(4),
        Err(Error::ConversionFailure(message))
            if message == "integer overflow"
    ));
    assert_eq!(row.get::<u32>(5).unwrap(), 0);
    assert_eq!(row.get::<u32>(6).unwrap(), u32::MAX);
    assert!(matches!(
        row.get::<u32>(7),
        Err(Error::ConversionFailure(message))
            if message == "integer overflow"
    ));

    assert!(matches!(
        row.get::<u64>(4),
        Err(Error::ConversionFailure(message))
            if message == "integer overflow"
    ));
    assert_eq!(row.get::<u64>(8).unwrap(), i64::MAX as u64);

    assert_eq!(row.get::<f64>(4).unwrap(), -1.0);
    assert_eq!(row.get::<f64>(9).unwrap(), 9_007_199_254_740_993_i64 as f64);
}

async fn memory_connection() -> turso::Connection {
    Builder::new_local(":memory:")
        .build()
        .await
        .expect("in-memory database must open")
        .connect()
        .expect("connection must open")
}

#[tokio::test]
async fn test_batch_executes_parameterized_statements_in_order() {
    use turso::{named_params, BatchStatement};

    let conn = memory_connection().await;
    let results = conn
        .batch(vec![
            BatchStatement::new("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)", ()).unwrap(),
            BatchStatement::new("INSERT INTO t (name) VALUES (?1)", ("Alice",)).unwrap(),
            BatchStatement::new(
                "INSERT INTO t (name) VALUES (:name)",
                named_params![":name": "Bob"],
            )
            .unwrap(),
            BatchStatement::new("SELECT name FROM t ORDER BY id", ()).unwrap(),
        ])
        .await
        .unwrap();

    // One result per statement, in order.
    assert_eq!(results.len(), 4);
    assert_eq!(results[1].rows_affected(), 1);
    assert_eq!(results[1].last_insert_rowid(), Some(1));
    assert_eq!(results[2].last_insert_rowid(), Some(2));
    let select = &results[3];
    assert_eq!(select.columns()[0].name(), "name");
    assert_eq!(select.rows().len(), 2);
    assert_eq!(
        select.rows()[0].get_value(0).unwrap(),
        Value::Text("Alice".to_string())
    );
    assert_eq!(
        select.rows()[1].get_value(0).unwrap(),
        Value::Text("Bob".to_string())
    );
    assert_eq!(conn.last_insert_rowid(), 2);
}

#[tokio::test]
async fn test_batch_accepts_strings_and_pairs() {
    let conn = memory_connection().await;
    conn.execute("CREATE TABLE t (x INTEGER)", ())
        .await
        .unwrap();

    conn.batch(["INSERT INTO t VALUES (1)", "INSERT INTO t VALUES (2)"])
        .await
        .unwrap();
    conn.batch([
        ("INSERT INTO t VALUES (?1)", (3,)),
        ("INSERT INTO t VALUES (?1)", (4,)),
    ])
    .await
    .unwrap();

    let mut rows = conn
        .query("SELECT count(*), sum(x) FROM t", ())
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 4);
    assert_eq!(row.get::<i64>(1).unwrap(), 10);
}

#[tokio::test]
async fn test_batch_error_identifies_the_failing_statement() {
    let conn = memory_connection().await;
    conn.execute("CREATE TABLE t (x INTEGER)", ())
        .await
        .unwrap();

    let error = conn
        .batch([
            ("INSERT INTO t VALUES (?1)", (1,)),
            ("INSERT INTO no_such_table VALUES (?1)", (2,)),
            ("INSERT INTO t VALUES (?1)", (3,)),
        ])
        .await
        .unwrap_err();
    match error {
        Error::BatchStatementFailed {
            index,
            error,
            results,
        } => {
            assert_eq!(index, 1);
            assert!(error.to_string().contains("no_such_table"), "{error}");
            // One entry per statement: the completed first statement's
            // result, None for the failing and skipped ones.
            assert_eq!(results.len(), 3);
            assert_eq!(results[0].as_ref().unwrap().rows_affected(), 1);
            assert!(results[1].is_none());
            assert!(results[2].is_none());
        }
        other => panic!("expected BatchStatementFailed, got {other:?}"),
    }

    // The batch is not transactional: the statement before the failing one
    // keeps its effect, and the one after it never ran.
    let mut rows = conn.query("SELECT count(*) FROM t", ()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 1);
}

#[tokio::test]
async fn test_batch_joins_an_open_transaction() {
    let mut conn = memory_connection().await;
    conn.execute("CREATE TABLE t (x INTEGER)", ())
        .await
        .unwrap();

    let tx = conn.transaction().await.unwrap();
    tx.batch([
        ("INSERT INTO t VALUES (?1)", (1,)),
        ("INSERT INTO t VALUES (?1)", (2,)),
    ])
    .await
    .unwrap();
    // The batch ran inside the transaction rather than committing on its
    // own.
    assert!(!tx.is_autocommit().unwrap());
    tx.rollback().await.unwrap();

    let mut rows = conn.query("SELECT count(*) FROM t", ()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 0);
}

#[tokio::test]
async fn test_empty_batch_returns_no_results() {
    use turso::{transaction::TransactionBehavior, BatchStatement};

    let conn = memory_connection().await;
    let results = conn.batch(Vec::<BatchStatement>::new()).await.unwrap();
    assert!(results.is_empty());
    let results = conn
        .transactional_batch(Vec::<BatchStatement>::new(), TransactionBehavior::Immediate)
        .await
        .unwrap();
    assert!(results.is_empty());
}

#[tokio::test]
async fn test_transactional_batch_commits_atomically() {
    use turso::transaction::TransactionBehavior;

    let conn = memory_connection().await;
    conn.execute("CREATE TABLE t (x INTEGER)", ())
        .await
        .unwrap();

    let results = conn
        .transactional_batch(
            [
                ("INSERT INTO t VALUES (?1)", (1,)),
                ("INSERT INTO t VALUES (?1)", (2,)),
            ],
            TransactionBehavior::Immediate,
        )
        .await
        .unwrap();
    assert_eq!(results.len(), 2);
    assert!(conn.is_autocommit().unwrap());

    let mut rows = conn.query("SELECT count(*) FROM t", ()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 2);
}

#[tokio::test]
async fn test_transactional_batch_rolls_back_on_failure() {
    use turso::transaction::TransactionBehavior;

    let conn = memory_connection().await;
    conn.execute("CREATE TABLE t (x INTEGER)", ())
        .await
        .unwrap();

    let error = conn
        .transactional_batch(
            [
                ("INSERT INTO t VALUES (?1)", (1,)),
                ("INSERT INTO no_such_table VALUES (?1)", (2,)),
            ],
            TransactionBehavior::Immediate,
        )
        .await
        .unwrap_err();
    match error {
        Error::BatchStatementFailed { index, .. } => assert_eq!(index, 1),
        other => panic!("expected BatchStatementFailed, got {other:?}"),
    }
    assert!(conn.is_autocommit().unwrap());

    // The rollback undid the first insert.
    let mut rows = conn.query("SELECT count(*) FROM t", ()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 0);
}

#[tokio::test]
async fn test_batch_validates_every_parameter_before_execution() {
    use turso::BatchStatement;

    let conn = memory_connection().await;
    conn.execute("CREATE TABLE t (x REAL)", ()).await.unwrap();

    let error = conn
        .batch(vec![
            BatchStatement::new("INSERT INTO t VALUES (?1)", (1.0,)).unwrap(),
            BatchStatement::new("INSERT INTO t VALUES (?1)", (f64::INFINITY,)).unwrap(),
        ])
        .await
        .unwrap_err();
    match error {
        Error::BatchStatementFailed { index, results, .. } => {
            assert_eq!(index, 1);
            assert!(results.is_empty());
        }
        other => panic!("expected BatchStatementFailed, got {other:?}"),
    }

    let mut rows = conn.query("SELECT count(*) FROM t", ()).await.unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        0
    );
}

#[tokio::test]
async fn test_transactional_batch_rejects_transaction_control_before_execution() {
    use turso::{transaction::TransactionBehavior, BatchStatement};

    let conn = memory_connection().await;
    conn.execute("CREATE TABLE t (x INTEGER)", ())
        .await
        .unwrap();

    let error = conn
        .transactional_batch(
            vec![
                BatchStatement::new("INSERT INTO t VALUES (1)", ()).unwrap(),
                BatchStatement::new("/* leave the wrapper */ COMMIT", ()).unwrap(),
            ],
            TransactionBehavior::Immediate,
        )
        .await
        .unwrap_err();
    match error {
        Error::BatchStatementFailed { index, results, .. } => {
            assert_eq!(index, 1);
            assert!(results.is_empty());
        }
        other => panic!("expected BatchStatementFailed, got {other:?}"),
    }

    let mut rows = conn.query("SELECT count(*) FROM t", ()).await.unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        0
    );
}

#[tokio::test]
async fn test_batch_does_not_start_while_another_operation_is_active() {
    let conn = memory_connection().await;
    conn.execute("CREATE TABLE t (x INTEGER)", ())
        .await
        .unwrap();

    let rows = conn.query("SELECT 1", ()).await.unwrap();
    let error = conn
        .clone()
        .batch(["INSERT INTO t VALUES (1)"])
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Misuse(message) if message.contains("busy")));
    drop(rows);

    conn.batch(["INSERT INTO t VALUES (1)"]).await.unwrap();
}

#[tokio::test]
async fn test_transactional_batch_joins_an_open_transaction() {
    use turso::transaction::TransactionBehavior;

    let mut conn = memory_connection().await;
    conn.execute("CREATE TABLE t (x INTEGER)", ())
        .await
        .unwrap();

    // With a transaction already open the wrapping is skipped and the
    // statements join it, so the outer rollback undoes them.
    let tx = conn.transaction().await.unwrap();
    tx.transactional_batch(
        [("INSERT INTO t VALUES (?1)", (1,))],
        TransactionBehavior::Immediate,
    )
    .await
    .unwrap();
    assert!(!tx.is_autocommit().unwrap());
    tx.rollback().await.unwrap();

    let mut rows = conn.query("SELECT count(*) FROM t", ()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 0);
}
const RUNAWAY_COUNT: &str =
    "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) FROM c";

async fn first_row_error(conn: &turso::Connection, sql: &str) -> Error {
    let mut rows = conn.query(sql, ()).await.unwrap();
    match rows.next().await {
        Err(err) => err,
        Ok(row) => panic!(
            "expected the statement to be interrupted, got {:?}",
            row.is_some()
        ),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_query_timeout_interrupts_a_runaway_statement() {
    let conn = memory_connection().await;
    conn.set_query_timeout(std::time::Duration::from_millis(100))
        .unwrap();

    let started = std::time::Instant::now();
    let err = first_row_error(&conn, RUNAWAY_COUNT).await;
    assert!(matches!(err, Error::Interrupt(_)), "got {err:?}");
    assert!(started.elapsed() < std::time::Duration::from_secs(10));

    // The deadline is per statement: the connection runs the next one normally.
    let mut rows = conn.query("SELECT 1", ()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 1);

    // Duration::ZERO disables the limit again.
    conn.set_query_timeout(std::time::Duration::ZERO).unwrap();
    let mut rows = conn
        .query(
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 100000) SELECT count(*) FROM c",
            (),
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 100000);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_progress_handler_interrupts_when_it_returns_true() {
    let conn = memory_connection().await;

    let calls = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let counted = calls.clone();
    conn.set_progress_handler(
        1000,
        Some(move || {
            counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            false
        }),
    )
    .unwrap();
    let mut rows = conn
        .query(
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 100000) SELECT count(*) FROM c",
            (),
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 100000);
    drop(rows);
    assert!(
        calls.load(std::sync::atomic::Ordering::Relaxed) > 0,
        "a handler that returns false runs without stopping the statement"
    );

    let cancelled = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let token = cancelled.clone();
    conn.set_progress_handler(
        1000,
        Some(move || token.load(std::sync::atomic::Ordering::Acquire)),
    )
    .unwrap();
    let canceller = cancelled.clone();
    let cancel = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(50));
        canceller.store(true, std::sync::atomic::Ordering::Release);
    });
    let started = std::time::Instant::now();
    let err = first_row_error(&conn, RUNAWAY_COUNT).await;
    cancel.join().unwrap();
    assert!(matches!(err, Error::Interrupt(_)), "got {err:?}");
    assert!(started.elapsed() < std::time::Duration::from_secs(10));

    // Removing the handler lets the next statement run to completion.
    conn.set_progress_handler(0, None::<fn() -> bool>).unwrap();
    let mut rows = conn.query("SELECT 3", ()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_interrupt_from_another_thread_stops_a_running_statement() {
    let conn = memory_connection().await;

    // Interrupting an idle connection does nothing to its next statement.
    conn.interrupt().unwrap();
    let mut rows = conn.query("SELECT 1", ()).await.unwrap();
    assert!(rows.next().await.unwrap().is_some());
    drop(rows);

    // An interrupt that lands before the statement starts is a no-op, so keep
    // interrupting until the statement has returned.
    let handle = conn.clone();
    let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let finished = done.clone();
    let interrupter = std::thread::spawn(move || {
        while !finished.load(std::sync::atomic::Ordering::Acquire) {
            std::thread::sleep(std::time::Duration::from_millis(50));
            handle.interrupt().unwrap();
        }
    });
    let err = first_row_error(&conn, RUNAWAY_COUNT).await;
    done.store(true, std::sync::atomic::Ordering::Release);
    interrupter.join().unwrap();
    assert!(matches!(err, Error::Interrupt(_)), "got {err:?}");

    let mut rows = conn.query("SELECT 2", ()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 2);
}

/// A constraint failure in an UPSERT's DO UPDATE arm, or in a trigger fired
/// under an explicit OR ABORT, carries its own conflict resolution. It is
/// still a constraint failure, so it must reach the caller as one.
#[tokio::test]
async fn test_constraint_failure_with_its_own_conflict_resolution_is_constraint_error() {
    let cases = [
        (
            "CREATE TABLE t(id INTEGER PRIMARY KEY, u INT UNIQUE, c INT UNIQUE); \
             INSERT INTO t VALUES (1,1,10), (2,2,20);",
            "INSERT OR FAIL INTO t VALUES (10,5,50), (11,1,60) \
             ON CONFLICT(u) DO UPDATE SET c = 20",
        ),
        (
            "CREATE TABLE p(a INTEGER PRIMARY KEY, b INT); \
             CREATE TABLE log(x INT UNIQUE); \
             INSERT INTO log VALUES (7); \
             CREATE TRIGGER tp AFTER UPDATE ON p BEGIN INSERT INTO log VALUES (NEW.b); END; \
             INSERT INTO p VALUES (1,1);",
            "UPDATE OR ABORT p SET b = 7",
        ),
    ];
    for (setup, failing) in cases {
        let conn = memory_connection().await;
        conn.execute_batch(setup).await.unwrap();
        match conn.execute(failing, ()).await {
            Err(Error::Constraint(message)) => {
                assert!(message.contains("UNIQUE constraint failed"), "{message}")
            }
            other => panic!("{failing}: expected a constraint error, got {other:?}"),
        }
    }
}

/// SQLite reports a non-integer value written to an INTEGER PRIMARY KEY as
/// SQLITE_MISMATCH, so the caller gets
/// `Error::Mismatch`.
#[tokio::test]
async fn test_datatype_mismatch_is_mismatch_error() {
    let conn = memory_connection().await;
    conn.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT); INSERT INTO t VALUES (1, 1);",
    )
    .await
    .unwrap();
    match conn.execute("UPDATE t SET id = NULL", ()).await {
        Err(Error::Mismatch(message)) => assert_eq!(message, "datatype mismatch"),
        other => panic!("expected a datatype mismatch error, got {other:?}"),
    }
}
