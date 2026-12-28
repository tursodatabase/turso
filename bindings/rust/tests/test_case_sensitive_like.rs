use turso::{Builder, Connection, Statement, Value};

async fn memory_connection() -> Connection {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    db.connect().unwrap()
}

async fn collect_values(conn: &Connection, sql: &str) -> Vec<Vec<Value>> {
    let mut rows = conn.query(sql, ()).await.unwrap();
    let col_count = rows.column_count();
    let mut out = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        let mut values = Vec::with_capacity(col_count);
        for i in 0..col_count {
            values.push(row.get_value(i).unwrap());
        }
        out.push(values);
    }
    out
}

async fn collect_strings(stmt: &mut Statement) -> Vec<String> {
    let mut rows = stmt.query(()).await.unwrap();
    let mut out = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        out.push(row.get::<String>(0).unwrap());
    }
    out
}

#[tokio::test]
async fn test_pragma_case_sensitive_like() {
    let conn = memory_connection().await;

    // Reading PRAGMA case_sensitive_like returns 0 rows (write-only in SQLite).
    assert!(collect_values(&conn, "PRAGMA case_sensitive_like")
        .await
        .is_empty());

    // pragma_case_sensitive_like table-valued function does not exist in SQLite.
    assert!(conn
        .query("SELECT * FROM pragma_case_sensitive_like", ())
        .await
        .is_err());

    // Default behavior: ASCII case-insensitive LIKE.
    assert_eq!(
        collect_values(
            &conn,
            "SELECT 'A' LIKE 'a', 'A' NOT LIKE 'a', 'A%' LIKE 'a\\%' ESCAPE '\\', \
             like('a', 'A'), like('a\\%', 'A%', '\\')"
        )
        .await,
        vec![vec![
            Value::Integer(1),
            Value::Integer(0),
            Value::Integer(1),
            Value::Integer(1),
            Value::Integer(1),
        ]]
    );

    // Enable case-sensitive LIKE with ON.
    assert!(collect_values(&conn, "PRAGMA case_sensitive_like = ON")
        .await
        .is_empty());
    // Still write-only when read back.
    assert!(collect_values(&conn, "PRAGMA case_sensitive_like")
        .await
        .is_empty());

    assert_eq!(
        collect_values(
            &conn,
            "SELECT 'A' LIKE 'a', 'A' LIKE 'A', 'A' NOT LIKE 'a', \
             'A%' LIKE 'a\\%' ESCAPE '\\', 'A%' LIKE 'A\\%' ESCAPE '\\', \
             like('a', 'A'), like('A', 'A'), \
             like('a\\%', 'A%', '\\'), like('A\\%', 'A%', '\\')"
        )
        .await,
        vec![vec![
            Value::Integer(0),
            Value::Integer(1),
            Value::Integer(1),
            Value::Integer(0),
            Value::Integer(1),
            Value::Integer(0),
            Value::Integer(1),
            Value::Integer(0),
            Value::Integer(1),
        ]]
    );

    // Non-UTF-8 BLOB inputs also respect case_sensitive_like for ASCII bytes.
    assert_eq!(
        collect_values(&conn, "SELECT X'41FF' LIKE X'61FF', X'41FF' LIKE X'41FF'").await,
        vec![vec![Value::Integer(0), Value::Integer(1)]]
    );

    // Non-ASCII Unicode characters remain exact codepoint matches in both modes.
    assert_eq!(
        collect_values(&conn, "SELECT 'É' LIKE 'é', 'é' LIKE 'é'").await,
        vec![vec![Value::Integer(0), Value::Integer(1)]]
    );

    // Disable with OFF and verify restoration.
    conn.execute("PRAGMA case_sensitive_like = OFF", ())
        .await
        .unwrap();
    assert_eq!(
        collect_values(
            &conn,
            "SELECT 'A' LIKE 'a', 'A%' LIKE 'a\\%' ESCAPE '\\', \
             X'41FF' LIKE X'61FF', like('a', 'A'), 'É' LIKE 'é'"
        )
        .await,
        vec![vec![
            Value::Integer(1),
            Value::Integer(1),
            Value::Integer(1),
            Value::Integer(1),
            Value::Integer(0),
        ]]
    );

    // Boolean value variants: 1/0, true/false, yes/no, invalid -> false, and call syntax.
    for (pragma_sql, expected_match) in [
        ("PRAGMA case_sensitive_like = 1", 0),
        ("PRAGMA case_sensitive_like = 0", 1),
        ("PRAGMA case_sensitive_like = true", 0),
        ("PRAGMA case_sensitive_like = false", 1),
        ("PRAGMA case_sensitive_like = yes", 0),
        ("PRAGMA case_sensitive_like = no", 1),
        ("PRAGMA case_sensitive_like(ON)", 0),
        ("PRAGMA case_sensitive_like = invalid", 1),
        ("PRAGMA case_sensitive_like = 1", 0),
        ("PRAGMA case_sensitive_like(OFF)", 1),
    ] {
        conn.execute(pragma_sql, ()).await.unwrap();
        assert_eq!(
            collect_values(&conn, "SELECT 'A' LIKE 'a'").await,
            vec![vec![Value::Integer(expected_match)]],
            "after {pragma_sql}"
        );
    }

    // Indexed TEXT column with LIKE under OFF vs ON.
    conn.execute_batch(
        "CREATE TABLE items(name TEXT);
         CREATE INDEX idx_items_name ON items(name);
         INSERT INTO items VALUES ('Apple'), ('apple'), ('Apricot'), ('banana');",
    )
    .await
    .unwrap();

    conn.execute("PRAGMA case_sensitive_like = OFF", ())
        .await
        .unwrap();
    assert_eq!(
        collect_values(
            &conn,
            "SELECT name FROM items WHERE name LIKE 'a%' ORDER BY name"
        )
        .await,
        vec![
            vec![Value::Text("Apple".into())],
            vec![Value::Text("Apricot".into())],
            vec![Value::Text("apple".into())],
        ]
    );

    conn.execute("PRAGMA case_sensitive_like = ON", ())
        .await
        .unwrap();
    assert_eq!(
        collect_values(
            &conn,
            "SELECT name FROM items WHERE name LIKE 'a%' ORDER BY name"
        )
        .await,
        vec![vec![Value::Text("apple".into())]]
    );
    assert_eq!(
        collect_values(
            &conn,
            "SELECT name FROM items WHERE name LIKE 'A%' ORDER BY name"
        )
        .await,
        vec![
            vec![Value::Text("Apple".into())],
            vec![Value::Text("Apricot".into())],
        ]
    );

    // Toggling ON -> OFF -> ON while re-executing the same prepared statement.
    let mut stmt = conn
        .prepare("SELECT name FROM items WHERE name LIKE 'a%' ORDER BY name")
        .await
        .unwrap();

    assert_eq!(collect_strings(&mut stmt).await, vec!["apple"]);

    conn.execute("PRAGMA case_sensitive_like = OFF", ())
        .await
        .unwrap();
    assert_eq!(
        collect_strings(&mut stmt).await,
        vec!["Apple", "Apricot", "apple"]
    );

    conn.execute("PRAGMA case_sensitive_like = ON", ())
        .await
        .unwrap();
    assert_eq!(collect_strings(&mut stmt).await, vec!["apple"]);

    // Also verify a prepared constant LIKE statement respects ON -> OFF -> ON toggling.
    let mut const_stmt = conn.prepare("SELECT 'A' LIKE 'a'").await.unwrap();
    let get_int = async |s: &mut Statement| -> i64 {
        let mut rows = s.query(()).await.unwrap();
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    };

    assert_eq!(get_int(&mut const_stmt).await, 0);
    conn.execute("PRAGMA case_sensitive_like = OFF", ())
        .await
        .unwrap();
    assert_eq!(get_int(&mut const_stmt).await, 1);
    conn.execute("PRAGMA case_sensitive_like = ON", ())
        .await
        .unwrap();
    assert_eq!(get_int(&mut const_stmt).await, 0);
}
