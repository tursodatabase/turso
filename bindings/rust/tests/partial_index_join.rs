use turso::{Builder, Value};

async fn query_rows(conn: &turso::Connection, sql: &str) -> Vec<Vec<Value>> {
    let mut rows = conn.query(sql, ()).await.unwrap();
    let col_count = rows.column_count();
    let mut out = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        let mut vals = Vec::with_capacity(col_count);
        for i in 0..col_count {
            vals.push(row.get_value(i).unwrap());
        }
        out.push(vals);
    }
    out
}

async fn setup_db(schema: &str) -> (turso::Database, turso::Connection) {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();
    conn.execute_batch(schema).await.unwrap();
    (db, conn)
}

#[tokio::test]
async fn test_join_partial_index_where_is_not_null_repro() {
    let (_db, conn) = setup_db(
        "CREATE TABLE t(a, d);
         CREATE TABLE u(b);
         CREATE INDEX i ON t(a) WHERE d IS NOT NULL;
         INSERT INTO t VALUES (1, 2);
         INSERT INTO u VALUES (2);",
    )
    .await;

    let rows = query_rows(&conn, "SELECT * FROM u JOIN t ON t.d = u.b WHERE t.a = 1").await;
    assert_eq!(
        rows,
        vec![vec![
            Value::Integer(2),
            Value::Integer(1),
            Value::Integer(2),
        ]]
    );

    let eqp = query_rows(
        &conn,
        "EXPLAIN QUERY PLAN SELECT * FROM u JOIN t ON t.d = u.b WHERE t.a = 1",
    )
    .await;
    assert!(
        eqp.iter().any(
            |row| matches!(row.last(), Some(Value::Text(detail)) if detail.contains("INDEX i"))
        ),
        "expected partial index i in query plan, got {eqp:?}"
    );
}

#[tokio::test]
async fn test_join_partial_index_variants_with_nulls() {
    let (_db, conn) = setup_db(
        "CREATE TABLE t(a, d);
         CREATE TABLE u(b);
         CREATE INDEX i ON t(a) WHERE d IS NOT NULL;
         INSERT INTO t VALUES (1, 2), (1, NULL), (2, 2), (1, 4);
         INSERT INTO u VALUES (2), (3), (NULL);",
    )
    .await;

    // Inner join (both table orders) and comma join with WHERE
    let expected_u_t = vec![vec![
        Value::Integer(2),
        Value::Integer(1),
        Value::Integer(2),
    ]];
    assert_eq!(
        query_rows(&conn, "SELECT * FROM u JOIN t ON t.d = u.b WHERE t.a = 1").await,
        expected_u_t
    );
    assert_eq!(
        query_rows(&conn, "SELECT * FROM u, t WHERE t.d = u.b AND t.a = 1").await,
        expected_u_t
    );
    assert_eq!(
        query_rows(
            &conn,
            "SELECT * FROM u JOIN t ON t.d = u.b WHERE t.a = 1 AND t.d IS NOT NULL"
        )
        .await,
        expected_u_t
    );

    let expected_t_u = vec![vec![
        Value::Integer(1),
        Value::Integer(2),
        Value::Integer(2),
    ]];
    assert_eq!(
        query_rows(&conn, "SELECT * FROM t JOIN u ON t.d = u.b WHERE t.a = 1").await,
        expected_t_u
    );

    // Range join predicate implying d IS NOT NULL
    let mut gt_rows = query_rows(
        &conn,
        "SELECT u.b, t.a, t.d FROM u JOIN t ON t.d > u.b WHERE t.a = 1 ORDER BY u.b, t.d",
    )
    .await;
    gt_rows.sort_by_key(|r| format!("{r:?}"));
    assert_eq!(
        gt_rows,
        vec![
            vec![Value::Integer(2), Value::Integer(1), Value::Integer(4)],
            vec![Value::Integer(3), Value::Integer(1), Value::Integer(4)],
        ]
    );
}

#[tokio::test]
async fn test_outer_joins_with_partial_index_where_is_not_null() {
    let (_db, conn) = setup_db(
        "CREATE TABLE t(a, d);
         CREATE TABLE u(b);
         CREATE INDEX i ON t(a) WHERE d IS NOT NULL;
         INSERT INTO t VALUES (1, 2), (1, NULL);
         INSERT INTO u VALUES (2), (3), (NULL);",
    )
    .await;

    // LEFT JOIN keeping unmatched u rows (including u.b IS NULL)
    let rows = query_rows(
        &conn,
        "SELECT u.b, t.a, t.d FROM u LEFT JOIN t ON t.d = u.b AND t.a = 1 ORDER BY u.b",
    )
    .await;
    assert_eq!(
        rows,
        vec![
            vec![Value::Null, Value::Null, Value::Null],
            vec![Value::Integer(2), Value::Integer(1), Value::Integer(2)],
            vec![Value::Integer(3), Value::Null, Value::Null],
        ]
    );

    // LEFT JOIN where WHERE t.a = 1 simplifies it to an inner join
    let rows = query_rows(
        &conn,
        "SELECT u.b, t.a, t.d FROM u LEFT JOIN t ON t.d = u.b WHERE t.a = 1",
    )
    .await;
    assert_eq!(
        rows,
        vec![vec![
            Value::Integer(2),
            Value::Integer(1),
            Value::Integer(2),
        ]]
    );

    // t LEFT JOIN u must keep t's (1, NULL) row
    let rows = query_rows(
        &conn,
        "SELECT t.a, t.d, u.b FROM t LEFT JOIN u ON t.d = u.b WHERE t.a = 1 ORDER BY t.d",
    )
    .await;
    assert_eq!(
        rows,
        vec![
            vec![Value::Integer(1), Value::Null, Value::Null],
            vec![Value::Integer(1), Value::Integer(2), Value::Integer(2)],
        ]
    );

    // t LEFT JOIN u with WHERE t.d = u.b (rejects NULLs, simplifies to inner join)
    let rows = query_rows(
        &conn,
        "SELECT t.a, t.d, u.b FROM t LEFT JOIN u ON t.a = u.b WHERE t.d = u.b AND t.a = 1",
    )
    .await;
    assert_eq!(rows, Vec::<Vec<Value>>::new());

    // RIGHT JOIN preserving t's unmatched (1, NULL) row
    let rows = query_rows(
        &conn,
        "SELECT u.b, t.a, t.d FROM u RIGHT JOIN t ON t.d = u.b WHERE t.a = 1 ORDER BY t.d",
    )
    .await;
    assert_eq!(
        rows,
        vec![
            vec![Value::Null, Value::Integer(1), Value::Null],
            vec![Value::Integer(2), Value::Integer(1), Value::Integer(2)],
        ]
    );

    // t RIGHT JOIN u where WHERE t.a = 1 eliminates the right outer join
    let rows = query_rows(
        &conn,
        "SELECT t.a, t.d, u.b FROM t RIGHT JOIN u ON t.d = u.b WHERE t.a = 1",
    )
    .await;
    assert_eq!(
        rows,
        vec![vec![
            Value::Integer(1),
            Value::Integer(2),
            Value::Integer(2),
        ]]
    );
}

#[tokio::test]
async fn test_multi_table_joins_and_subqueries_with_partial_index() {
    let (_db, conn) = setup_db(
        "CREATE TABLE a(id);
         CREATE TABLE t(a, d, e);
         CREATE TABLE u(b);
         CREATE INDEX i ON t(a) WHERE d IS NOT NULL;
         CREATE INDEX i_compound ON t(a, d) WHERE d IS NOT NULL AND e > 0;
         INSERT INTO a VALUES (1);
         INSERT INTO t VALUES (1, 2, 10), (1, NULL, 10);
         INSERT INTO u VALUES (2);",
    )
    .await;

    // Inner-joined t followed by LEFT JOIN u: u's ON term must NOT prove t's partial index
    let rows = query_rows(
        &conn,
        "SELECT a.id, t.a, t.d, u.b
         FROM a
         JOIN t ON a.id = t.a
         LEFT JOIN u ON t.d = u.b
         WHERE t.a = 1
         ORDER BY t.d",
    )
    .await;
    assert_eq!(
        rows,
        vec![
            vec![
                Value::Integer(1),
                Value::Integer(1),
                Value::Null,
                Value::Null,
            ],
            vec![
                Value::Integer(1),
                Value::Integer(1),
                Value::Integer(2),
                Value::Integer(2),
            ],
        ]
    );

    // Three-table inner join with compound covering partial index (join proves d IS NOT NULL,
    // local WHERE matches e > 0)
    let rows = query_rows(
        &conn,
        "SELECT a.id, t.a, t.d, u.b
         FROM a
         JOIN t ON a.id = t.a
         JOIN u ON t.d = u.b
         WHERE t.a = 1 AND t.e > 0",
    )
    .await;
    assert_eq!(
        rows,
        vec![vec![
            Value::Integer(1),
            Value::Integer(1),
            Value::Integer(2),
            Value::Integer(2),
        ]]
    );

    // NOT EXISTS (anti-join): inner correlation must NOT prove outer table's partial index
    let rows = query_rows(
        &conn,
        "SELECT t.a, t.d FROM t WHERE t.a = 1 AND NOT EXISTS (SELECT 1 FROM u WHERE t.d = u.b)",
    )
    .await;
    assert_eq!(rows, vec![vec![Value::Integer(1), Value::Null]]);

    // EXISTS (semi-join): inner correlation validly proves d IS NOT NULL
    let rows = query_rows(
        &conn,
        "SELECT t.a, t.d FROM t WHERE t.a = 1 AND EXISTS (SELECT 1 FROM u WHERE t.d = u.b)",
    )
    .await;
    assert_eq!(rows, vec![vec![Value::Integer(1), Value::Integer(2)]]);
}
