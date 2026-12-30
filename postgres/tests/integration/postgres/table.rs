use crate::common::TempDatabase;
use turso_core::{Numeric, StepResult, Value};

#[turso_macros::test(mvcc)]
fn test_postgres_read_real_table(db: TempDatabase) {
    let conn = db.connect_postgres();

    // Create a table using SQLite dialect (default)
    conn.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, age INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO users (id, name, age) VALUES (1, 'Alice', 30)")
        .unwrap();
    conn.execute("INSERT INTO users (id, name, age) VALUES (2, 'Bob', 25)")
        .unwrap();

    // Switch to PostgreSQL dialect

    // Try to read from the table using PostgreSQL parser
    let result = conn.query("SELECT * FROM users");
    if let Err(ref e) = result {
        panic!("Query failed: {e:?}");
    }
    let mut rows = result.unwrap().unwrap();

    // First row
    let StepResult::Row = rows.step().unwrap() else {
        panic!("expected row");
    };
    let row = rows.row().unwrap();
    // Check we got 3 columns (id, name, age)

    let Value::Numeric(Numeric::Integer(id)) = row.get_value(0) else {
        panic!("expected integer for id");
    };
    assert_eq!(*id, 1);

    let Value::Text(name) = row.get_value(1) else {
        panic!("expected text for name");
    };
    assert_eq!(name.value, "Alice");

    let Value::Numeric(Numeric::Integer(age)) = row.get_value(2) else {
        panic!("expected integer for age");
    };
    assert_eq!(*age, 30);

    // Second row
    let StepResult::Row = rows.step().unwrap() else {
        panic!("expected row");
    };
    let row = rows.row().unwrap();

    let Value::Numeric(Numeric::Integer(id)) = row.get_value(0) else {
        panic!("expected integer for id");
    };
    assert_eq!(*id, 2);

    let Value::Text(name) = row.get_value(1) else {
        panic!("expected text for name");
    };
    assert_eq!(name.value, "Bob");

    // No more rows
    let StepResult::Done = rows.step().unwrap() else {
        panic!("expected done");
    };
}

#[turso_macros::test(mvcc)]
fn test_postgres_select_columns(db: TempDatabase) {
    let conn = db.connect_postgres();

    // Create and populate table
    conn.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, age INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO users (id, name, age) VALUES (1, 'Alice', 30)")
        .unwrap();

    // Switch to PostgreSQL dialect

    // Select specific columns
    let mut rows = conn.query("SELECT id, name FROM users").unwrap().unwrap();

    let StepResult::Row = rows.step().unwrap() else {
        panic!("expected row");
    };
    let row = rows.row().unwrap();
    // Check we got 2 columns (id, name)

    let Value::Numeric(Numeric::Integer(id)) = row.get_value(0) else {
        panic!("expected integer for id");
    };
    assert_eq!(*id, 1);

    let Value::Text(name) = row.get_value(1) else {
        panic!("expected text for name");
    };
    assert_eq!(name.value, "Alice");
}

#[turso_macros::test(mvcc)]
fn test_postgres_where_clause(db: TempDatabase) {
    let conn = db.connect_postgres();

    // Create and populate table
    conn.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, age INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO users (id, name, age) VALUES (1, 'Alice', 30)")
        .unwrap();
    conn.execute("INSERT INTO users (id, name, age) VALUES (2, 'Bob', 25)")
        .unwrap();

    // Switch to PostgreSQL dialect

    // Select with WHERE clause
    let mut rows = conn
        .query("SELECT name FROM users WHERE id = 1")
        .unwrap()
        .unwrap();

    let StepResult::Row = rows.step().unwrap() else {
        panic!("expected row");
    };
    let row = rows.row().unwrap();
    // Check we got 1 column (name)

    let Value::Text(name) = row.get_value(0) else {
        panic!("expected text for name");
    };
    assert_eq!(name.value, "Alice");

    // Should be only one row
    let StepResult::Done = rows.step().unwrap() else {
        panic!("expected done");
    };
}

#[turso_macros::test(mvcc)]
fn test_postgres_create_table_as(db: TempDatabase) {
    let conn = db.connect_postgres();

    conn.execute("CREATE TABLE users (id INT, name TEXT, age INT)")
        .unwrap();
    conn.execute("INSERT INTO users VALUES (1, 'Alice', 30), (2, 'Bob', 25), (3, 'Carol', 41)")
        .unwrap();

    conn.execute("CREATE TABLE adults AS SELECT id, name FROM users WHERE age >= 30")
        .unwrap();

    let mut rows = conn
        .query("SELECT id, name FROM adults ORDER BY id")
        .unwrap()
        .unwrap();

    let StepResult::Row = rows.step().unwrap() else {
        panic!("expected row");
    };
    let row = rows.row().unwrap();
    let Value::Numeric(Numeric::Integer(id)) = row.get_value(0) else {
        panic!("expected integer for id");
    };
    assert_eq!(*id, 1);
    let Value::Text(name) = row.get_value(1) else {
        panic!("expected text for name");
    };
    assert_eq!(name.value, "Alice");

    let StepResult::Row = rows.step().unwrap() else {
        panic!("expected row");
    };
    let row = rows.row().unwrap();
    let Value::Numeric(Numeric::Integer(id)) = row.get_value(0) else {
        panic!("expected integer for id");
    };
    assert_eq!(*id, 3);

    let StepResult::Done = rows.step().unwrap() else {
        panic!("expected done");
    };
}

#[turso_macros::test(mvcc)]
fn test_postgres_create_table_as_with_no_data(db: TempDatabase) {
    let conn = db.connect_postgres();

    conn.execute("CREATE TABLE src (id INT, name TEXT)")
        .unwrap();
    conn.execute("INSERT INTO src VALUES (1, 'Alice'), (2, 'Bob')")
        .unwrap();

    conn.execute("CREATE TABLE dst AS SELECT * FROM src WITH NO DATA")
        .unwrap();

    let mut rows = conn.query("SELECT COUNT(*) FROM dst").unwrap().unwrap();
    let StepResult::Row = rows.step().unwrap() else {
        panic!("expected row");
    };
    let row = rows.row().unwrap();
    let Value::Numeric(Numeric::Integer(count)) = row.get_value(0) else {
        panic!("expected integer count");
    };
    assert_eq!(*count, 0, "WITH NO DATA must not copy rows");

    // The structure must exist and accept inserts.
    conn.execute("INSERT INTO dst VALUES (7, 'New')").unwrap();
}

#[turso_macros::test(mvcc)]
fn test_postgres_select_into(db: TempDatabase) {
    let conn = db.connect_postgres();

    conn.execute("CREATE TABLE src (id INT, name TEXT)")
        .unwrap();
    conn.execute("INSERT INTO src VALUES (1, 'Alice'), (2, 'Bob')")
        .unwrap();

    conn.execute("SELECT id, name INTO dst FROM src WHERE id = 2")
        .unwrap();

    let mut rows = conn.query("SELECT name FROM dst").unwrap().unwrap();
    let StepResult::Row = rows.step().unwrap() else {
        panic!("expected row");
    };
    let row = rows.row().unwrap();
    let Value::Text(name) = row.get_value(0) else {
        panic!("expected text for name");
    };
    assert_eq!(name.value, "Bob");
    let StepResult::Done = rows.step().unwrap() else {
        panic!("expected done");
    };
}

#[turso_macros::test(mvcc)]
fn test_postgres_create_table_as_column_list_rejected(db: TempDatabase) {
    let conn = db.connect_postgres();

    conn.execute("CREATE TABLE src (id INT, name TEXT)")
        .unwrap();

    let err = conn
        .execute("CREATE TABLE dst (a, b) AS SELECT id, name FROM src")
        .unwrap_err();
    assert!(
        err.to_string().contains("column list"),
        "expected column list rejection, got: {err}"
    );
}

#[turso_macros::test(mvcc)]
fn test_postgres_create_table_as_if_not_exists(db: TempDatabase) {
    let conn = db.connect_postgres();

    conn.execute("CREATE TABLE src (id INT)").unwrap();
    conn.execute("INSERT INTO src VALUES (1)").unwrap();
    conn.execute("CREATE TABLE dst AS SELECT * FROM src")
        .unwrap();
    conn.execute("CREATE TABLE IF NOT EXISTS dst AS SELECT * FROM src")
        .unwrap();

    let mut rows = conn.query("SELECT COUNT(*) FROM dst").unwrap().unwrap();
    let StepResult::Row = rows.step().unwrap() else {
        panic!("expected row");
    };
    let row = rows.row().unwrap();
    let Value::Numeric(Numeric::Integer(count)) = row.get_value(0) else {
        panic!("expected integer count");
    };
    assert_eq!(*count, 1, "IF NOT EXISTS must not error or re-insert");
}

#[turso_macros::test(mvcc)]
fn test_postgres_create_table_as_compound_select(db: TempDatabase) {
    let conn = db.connect_postgres();

    conn.execute("CREATE TABLE dst AS SELECT 1 AS x UNION SELECT 2")
        .unwrap();

    let mut rows = conn.query("SELECT x FROM dst ORDER BY x").unwrap().unwrap();
    for expected in [1, 2] {
        let StepResult::Row = rows.step().unwrap() else {
            panic!("expected row");
        };
        let row = rows.row().unwrap();
        let Value::Numeric(Numeric::Integer(x)) = row.get_value(0) else {
            panic!("expected integer for x");
        };
        assert_eq!(*x, expected);
    }
    let StepResult::Done = rows.step().unwrap() else {
        panic!("expected done");
    };
}

#[turso_macros::test(mvcc)]
fn test_postgres_select_into_compound_rejected(db: TempDatabase) {
    let conn = db.connect_postgres();

    // PG allows INTO on the first leaf of a top-level compound; Turso
    // rejects it explicitly rather than silently dropping the INTO.
    let err = conn
        .execute("SELECT 1 INTO dst UNION SELECT 2")
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("SELECT ... INTO is not allowed here"),
        "expected compound INTO rejection, got: {err}"
    );

    let err = conn
        .execute("SELECT * FROM (SELECT 1 INTO dst) sub")
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("SELECT ... INTO is not allowed here"),
        "expected nested INTO rejection, got: {err}"
    );
}

#[test]
fn drop_sequence_of_a_serial_column_is_refused() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE owner (id serial, label text)")
        .unwrap();

    let error = conn
        .execute("DROP SEQUENCE owner_id_seq")
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("cannot drop sequence owner_id_seq because other objects depend on it"),
        "{error}"
    );

    conn.execute("INSERT INTO owner (label) VALUES ('a')")
        .unwrap();
    let rows = conn
        .query("SELECT id FROM owner")
        .unwrap()
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows[0][0].to_string(), "1");
}

#[test]
fn refused_drop_names_the_schema_the_search_path_lacks() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE SCHEMA o").unwrap();
    conn.execute("CREATE SEQUENCE o.s").unwrap();
    conn.execute("CREATE TABLE u (n bigint DEFAULT nextval('o.s'))")
        .unwrap();
    let error = conn.execute("DROP SEQUENCE o.s").unwrap_err();
    assert_eq!(
        error.message,
        "cannot drop sequence o.s because other objects depend on it"
    );
}

#[test]
fn failed_drop_of_several_relations_drops_none() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE kept (a int)").unwrap();
    conn.execute("INSERT INTO kept VALUES (6)").unwrap();
    conn.execute("CREATE TABLE owner (id serial)").unwrap();
    conn.execute("CREATE TABLE borrower (n bigint DEFAULT nextval('owner_id_seq'))")
        .unwrap();

    let error = conn.execute("DROP TABLE kept, missing").unwrap_err();
    assert_eq!(error.sqlstate, "42P01", "{error}");
    let error = conn.execute("DROP TABLE kept, owner CASCADE").unwrap_err();
    assert_eq!(error.sqlstate, "0A000", "{error}");

    let rows = conn
        .query("SELECT a FROM kept")
        .unwrap()
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows[0][0].to_string(), "6");
}

#[test]
fn refused_drop_leaves_the_sequence_and_the_other_default_working() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE owner (id serial, label text)")
        .unwrap();
    conn.execute("CREATE TABLE borrower (n bigint DEFAULT nextval('owner_id_seq'))")
        .unwrap();

    let error = conn.execute("DROP TABLE owner").unwrap_err().to_string();
    assert!(
        error.contains("cannot drop table owner because other objects depend on it"),
        "{error}"
    );
    let error = conn
        .execute("ALTER TABLE owner DROP COLUMN id")
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("cannot drop column id of table owner because other objects depend on it"),
        "{error}"
    );

    conn.execute("INSERT INTO owner (label) VALUES ('a')")
        .unwrap();
    conn.execute("INSERT INTO borrower DEFAULT VALUES").unwrap();
    let rows = conn
        .query("SELECT (SELECT id FROM owner), (SELECT n FROM borrower)")
        .unwrap()
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        (rows[0][0].to_string(), rows[0][1].to_string()),
        ("1".to_string(), "2".to_string())
    );

    conn.execute("DROP TABLE borrower").unwrap();
    conn.execute("DROP TABLE owner").unwrap();
}

#[test]
fn refused_drop_schema_cascade_keeps_the_schema_and_its_objects() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for sql in [
        "CREATE SCHEMA app",
        "CREATE TABLE app.owner (id serial, label text)",
        "CREATE TABLE app.other (x int)",
        "CREATE TABLE borrower (n bigint DEFAULT nextval('app.owner_id_seq'), label text)",
    ] {
        conn.execute(sql).unwrap();
    }

    let error = conn.execute("DROP SCHEMA app CASCADE").unwrap_err();
    assert_eq!(error.sqlstate, "0A000", "{error}");

    for sql in [
        "INSERT INTO app.other VALUES (7)",
        "INSERT INTO app.owner (label) VALUES ('a')",
        "INSERT INTO borrower (label) VALUES ('b')",
    ] {
        conn.execute(sql).unwrap();
    }
    let rows = conn
        .query("SELECT (SELECT x FROM app.other), (SELECT id FROM app.owner), (SELECT n FROM borrower)")
        .unwrap()
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(
        rows[0].iter().map(ToString::to_string).collect::<Vec<_>>(),
        vec!["7", "1", "2"]
    );

    conn.execute("DROP TABLE borrower").unwrap();
    conn.execute("DROP SCHEMA app CASCADE").unwrap();
}

fn key_rows(conn: &turso_pg::Connection, table: &str) -> Vec<(Option<i64>, String)> {
    let mut rows = conn
        .query(format!("SELECT id, v FROM {table} ORDER BY v"))
        .unwrap()
        .unwrap();
    let mut result = Vec::new();
    while let StepResult::Row = rows.step().unwrap() {
        let row = rows.row().unwrap();
        let id = match row.get_value(0) {
            Value::Numeric(Numeric::Integer(id)) => Some(*id),
            Value::Null => None,
            other => panic!("unexpected id {other:?}"),
        };
        let Value::Text(v) = row.get_value(1) else {
            panic!("expected text for v");
        };
        result.push((id, v.value.to_string()));
    }
    result
}

fn null_key_error(conn: &turso_pg::Connection, table: &str) -> String {
    conn.execute(format!("INSERT INTO {table} (id, v) VALUES (NULL, 'n')"))
        .unwrap_err()
        .to_string()
}

// VACUUM is refused in the PostgreSQL dialect. This test waits for VACUUM to be supported there.
// #[test]
// fn vacuum_keeps_the_keys_of_integer_primary_key_tables() {
//     let db = TempDatabase::builder().build();
//     let conn = db.connect_postgres();
//     conn.execute("CREATE TABLE fresh (id integer PRIMARY KEY DEFAULT 7, v text)")
//         .unwrap();
//     conn.execute("INSERT INTO fresh (id, v) VALUES (200, 'a'), (300, 'b')")
//         .unwrap();
//     conn.execute("DELETE FROM fresh WHERE v = 'a'").unwrap();
//     conn.inner()
//         .execute("PRAGMA wal_checkpoint(TRUNCATE)")
//         .unwrap();
//     conn.inner().execute("VACUUM").unwrap();
//
//     assert_eq!(key_rows(&conn, "fresh"), vec![(Some(300), "b".to_string())]);
//     assert!(null_key_error(&conn, "fresh").contains("null value"));
//     conn.close().unwrap();
//     drop(conn);
//
//     let db = db.reopen();
//     let conn = db.connect_postgres();
//     assert_eq!(key_rows(&conn, "fresh"), vec![(Some(300), "b".to_string())]);
//     assert!(null_key_error(&conn, "fresh").contains("null value"));
// }

#[test]
fn altered_table_still_rejects_a_null_integer_primary_key() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE fresh (id integer PRIMARY KEY, v text)")
        .unwrap();
    conn.execute("ALTER TABLE fresh ADD COLUMN w int").unwrap();
    assert!(null_key_error(&conn, "fresh").contains("null value"));
    conn.execute("ALTER TABLE fresh RENAME TO fresher").unwrap();
    assert!(null_key_error(&conn, "fresher").contains("null value"));
    conn.execute("INSERT INTO fresher (id, v) VALUES (5, 'a')")
        .unwrap();
    conn.close().unwrap();
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(key_rows(&conn, "fresher"), vec![(Some(5), "a".to_string())]);
    assert!(null_key_error(&conn, "fresher").contains("null value"));
}

#[test]
fn insert_that_fails_on_a_null_integer_primary_key_keeps_none_of_its_rows() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE t (id integer PRIMARY KEY, v text)")
        .unwrap();
    conn.execute("INSERT INTO t (id, v) VALUES (1, 'a')")
        .unwrap();
    let error = conn
        .execute("INSERT INTO t (id, v) VALUES (2, 'b'), (NULL, 'c')")
        .unwrap_err()
        .to_string();
    assert!(error.contains("null value"), "{error}");
    assert_eq!(key_rows(&conn, "t"), vec![(Some(1), "a".to_string())]);
}

#[test]
fn insert_into_a_serial_primary_key_needs_usage_on_its_sequence() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE t (id serial PRIMARY KEY, v text)")
        .unwrap();
    conn.execute("CREATE ROLE alice").unwrap();
    conn.execute("GRANT INSERT ON t TO alice").unwrap();
    conn.execute("SET ROLE alice").unwrap();
    let error = conn
        .execute("INSERT INTO t (v) VALUES ('a')")
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("permission denied for sequence t_id_seq"),
        "{error}"
    );
}

fn always_identity_error(conn: &turso_pg::Connection, table: &str) -> String {
    conn.execute(format!("INSERT INTO {table} (id) VALUES (42)"))
        .unwrap_err()
        .to_string()
}

#[test]
fn always_identity_rule_is_kept_after_reopen() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE SEQUENCE s").unwrap();
    conn.execute(
        "CREATE TABLE bound (id bigint GENERATED ALWAYS AS IDENTITY, v bigint DEFAULT nextval('s'))",
    )
    .unwrap();
    for table in ["added", "dropped", "renamed", "renamed_column"] {
        conn.execute(format!(
            "CREATE TABLE {table} (id bigint GENERATED ALWAYS AS IDENTITY, v text, w text)"
        ))
        .unwrap();
    }
    conn.execute("ALTER TABLE added ADD COLUMN x text").unwrap();
    conn.execute("ALTER TABLE dropped DROP COLUMN w").unwrap();
    conn.execute("ALTER TABLE renamed RENAME TO renamed2")
        .unwrap();
    conn.execute("ALTER TABLE renamed_column RENAME COLUMN v TO v2")
        .unwrap();
    conn.execute("CREATE TABLE shifted (v text, w text, id bigint GENERATED ALWAYS AS IDENTITY)")
        .unwrap();
    conn.execute("ALTER TABLE shifted DROP COLUMN v").unwrap();
    conn.close().unwrap();
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    for table in [
        "bound",
        "added",
        "dropped",
        "renamed2",
        "renamed_column",
        "shifted",
    ] {
        assert!(
            always_identity_error(&conn, table)
                .contains("cannot insert a non-DEFAULT value into column \"id\""),
            "{table}"
        );
    }
    conn.execute("INSERT INTO bound (id, v) VALUES (DEFAULT, DEFAULT)")
        .unwrap();
    conn.execute("INSERT INTO shifted (w) VALUES ('a')")
        .unwrap();
    let mut rows = conn.query("SELECT id, v FROM bound").unwrap().unwrap();
    let StepResult::Row = rows.step().unwrap() else {
        panic!("expected a row");
    };
    let row = rows.row().unwrap();
    assert_eq!(row.get_value(0), &Value::Numeric(Numeric::Integer(1)));
    assert_eq!(row.get_value(1), &Value::Numeric(Numeric::Integer(1)));
}

#[test]
fn identity_kind_is_kept_after_reopen() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute(
        "CREATE TABLE kinds (a int GENERATED ALWAYS AS IDENTITY, b int GENERATED BY DEFAULT AS IDENTITY, c text)",
    )
    .unwrap();
    conn.execute("ALTER TABLE kinds ADD COLUMN d text").unwrap();
    conn.close().unwrap();
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    let mut rows = conn
        .query(
            "SELECT a.attname, a.attidentity::text FROM pg_attribute a \
             JOIN pg_class c ON c.oid = a.attrelid \
             WHERE c.relname = 'kinds' AND a.attnum > 0 ORDER BY a.attnum",
        )
        .unwrap()
        .unwrap();
    let mut kinds = Vec::new();
    while let StepResult::Row = rows.step().unwrap() {
        let row = rows.row().unwrap();
        kinds.push((row.get_value(0).to_string(), row.get_value(1).to_string()));
    }
    let kinds: Vec<(&str, &str)> = kinds
        .iter()
        .map(|(n, k)| (n.as_str(), k.as_str()))
        .collect();
    assert_eq!(kinds, [("a", "a"), ("b", "d"), ("c", ""), ("d", "")]);
}

/// The dialect of the database refuses a UNIQUE constraint that names a
/// column twice, so the core connection refuses it too.
#[turso_macros::test]
fn core_connection_refuses_unique_with_a_column_named_twice(db: TempDatabase) {
    let raw = db.connect_limbo();
    let error = raw
        .execute("CREATE TABLE public.twice (b int, c int, UNIQUE (b, c, B))")
        .unwrap_err();
    assert!(
        matches!(error, turso_core::LimboError::DuplicateColumn(_)),
        "{error}"
    );
}

/// VACUUM rebuilds the database from the stored text of its tables, which
/// the PostgreSQL frontend does not support yet.
#[test]
fn vacuum_is_refused() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE t (id int)").unwrap();
    for sql in ["VACUUM", "VACUUM FULL", "VACUUM t", "VACUUM (ANALYZE) t"] {
        let error = conn.execute(sql).unwrap_err();
        assert_eq!(error.sqlstate, "0A000", "{sql}: {error}");
    }
}

/// A primary key of one column of an integer type is the rowid of its table,
/// so it has no index of its own.
#[test]
fn primary_key_of_each_integer_type_is_the_rowid() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    let index_count = || {
        // Filtered in Rust because an engine statement cannot call LIKE.
        let rows = conn
            .inner()
            .prepare_engine_schema_statement(
                "SELECT tbl_name FROM sqlite_schema WHERE type = 'index'",
            )
            .unwrap()
            .run_collect_rows()
            .unwrap();
        rows.iter()
            .filter(|row| row[0].to_string().contains("key_of_"))
            .count()
            .to_string()
    };
    for ty in [
        "smallint",
        "integer",
        "bigint",
        "smallserial",
        "serial",
        "bigserial",
    ] {
        conn.execute(format!(
            "CREATE TABLE key_of_{ty} (id {ty} PRIMARY KEY, n {ty})"
        ))
        .unwrap();
        assert_eq!(index_count(), "0", "{ty}");
        conn.execute(format!("DROP TABLE key_of_{ty}")).unwrap();
    }

    conn.execute("CREATE TABLE key_of_two (a smallint, b bigint, PRIMARY KEY (a, b))")
        .unwrap();
    assert_eq!(index_count(), "1");
    conn.execute("CREATE INDEX key_of_two_b ON key_of_two (b)")
        .unwrap();
    assert_eq!(index_count(), "2");
}

// VACUUM is refused in the PostgreSQL dialect. This test waits for VACUUM to be supported there.
// #[test]
// fn vacuum_keeps_identity_values_and_the_always_rule() {
//     let db = TempDatabase::builder().build();
//     let conn = db.connect_postgres();
//     conn.execute("CREATE TABLE ident (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, v text)")
//         .unwrap();
//     conn.execute("INSERT INTO ident (v) VALUES ('a'), ('b')")
//         .unwrap();
//     conn.execute("DELETE FROM ident WHERE v = 'a'").unwrap();
//     conn.inner()
//         .execute("PRAGMA wal_checkpoint(TRUNCATE)")
//         .unwrap();
//     conn.inner().execute("VACUUM").unwrap();
//
//     assert_eq!(key_rows(&conn, "ident"), vec![(Some(2), "b".to_string())]);
//     conn.execute("INSERT INTO ident (v) VALUES ('c')").unwrap();
//     assert!(always_identity_error(&conn, "ident")
//         .contains("cannot insert a non-DEFAULT value into column \"id\""));
//     conn.close().unwrap();
//     drop(conn);
//
//     let db = db.reopen();
//     let conn = db.connect_postgres();
//     conn.execute("INSERT INTO ident (v) VALUES ('d')").unwrap();
//     assert_eq!(
//         key_rows(&conn, "ident"),
//         vec![
//             (Some(2), "b".to_string()),
//             (Some(3), "c".to_string()),
//             (Some(4), "d".to_string())
//         ]
//     );
// }

/// PostgreSQL does not keep where a statement wrote a CHECK. It does the
/// CHECKs of a row in the order of their names, and `DROP COLUMN` drops a
/// CHECK with the one column that the CHECK uses. The test opens the
/// database again after each change, so the stored text and the rows of
/// the catalog must agree.
#[turso_macros::test(mvcc)]
fn checks_follow_the_rules_of_postgresql(db: TempDatabase) {
    let checks = |conn: &turso_pg::Connection| -> Vec<String> {
        conn.query(
            "SELECT conname FROM pg_constraint
             WHERE contype = 'c' AND conrelid >= 16384 ORDER BY 1",
        )
        .unwrap()
        .unwrap()
        .run_collect_rows()
        .unwrap()
        .iter()
        .map(|row| row[0].to_string())
        .collect()
    };
    let conn = db.connect_postgres();
    for sql in [
        // `z_first` is written first, and `a_second` comes first by name.
        "CREATE TABLE t (a int, b int, CONSTRAINT z_first CHECK (a > 0), \
         CONSTRAINT a_second CHECK (a > 1), CONSTRAINT m_both CHECK (a < b))",
        // `only_b` was written after the columns, and `k` with another column.
        "CREATE TABLE u (a int CONSTRAINT k CHECK (b < 9), b int, c int, \
         CONSTRAINT only_b CHECK (b > 0))",
        // `w_a_b` was written with `a`, and `w_b_c` after the columns.
        "CREATE TABLE w (a int CONSTRAINT w_a_b CHECK (a < b), b int, c int, \
         CONSTRAINT w_b_c CHECK (b < c), CONSTRAINT w_c CHECK (c > 0))",
        // The two CHECKs of `c` have the same default name before the number.
        "CREATE TABLE v (a int CHECK (c > 0), b int CHECK (c < 9), c int, \
         d int CHECK (true), e int)",
    ] {
        conn.execute(sql).unwrap();
    }
    let refuses = |conn: &turso_pg::Connection, sql: &str, check: &str| {
        let error = conn.execute(sql).unwrap_err();
        assert_eq!(error.sqlstate, "23514", "{sql}: {error}");
        let error = error.to_string();
        assert!(error.contains(&format!("\"{check}\"")), "{sql}: {error}");
    };
    refuses(&conn, "INSERT INTO t VALUES (0, 5)", "a_second");
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    refuses(&conn, "INSERT INTO t VALUES (0, 5)", "a_second");
    let all = [
        "a_second",
        "k",
        "m_both",
        "only_b",
        "v_c_check",
        "v_c_check1",
        "v_check",
        "w_a_b",
        "w_b_c",
        "w_c",
        "z_first",
    ];
    assert_eq!(checks(&conn), all);
    // The CHECKs that were written with `a` and `d` do not use them, so
    // they stay with their names, as in PostgreSQL.
    for sql in [
        "ALTER TABLE u DROP COLUMN a",
        "ALTER TABLE v DROP COLUMN a",
        "ALTER TABLE v DROP COLUMN d",
    ] {
        conn.execute(sql).unwrap();
    }
    let stay_after_the_drop = |conn: &turso_pg::Connection| {
        assert_eq!(checks(conn), all);
        refuses(conn, "INSERT INTO u VALUES (9, 1)", "k");
        refuses(conn, "INSERT INTO u VALUES (0, 1)", "only_b");
        refuses(conn, "INSERT INTO v VALUES (1, 0, 1)", "v_c_check");
        refuses(conn, "INSERT INTO v VALUES (1, 9, 1)", "v_c_check1");
        conn.execute("INSERT INTO v VALUES (1, 5, 1)").unwrap();
    };
    stay_after_the_drop(&conn);
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    stay_after_the_drop(&conn);
    // The stored text takes a new constraint after the move.
    conn.execute("ALTER TABLE v ADD CONSTRAINT e_small CHECK (e < 100)")
        .unwrap();
    refuses(&conn, "INSERT INTO v VALUES (1, 5, 200)", "e_small");
    // `only_b` and `k` use only `b`, so they go with it.
    conn.execute("ALTER TABLE u DROP COLUMN b").unwrap();
    // A CHECK goes with each column that it uses: `m_both` with `b` of
    // `t`, `w_a_b` with `a` of `w`, and then `w_b_c` with `b` of `w`.
    conn.execute("ALTER TABLE t DROP COLUMN b").unwrap();
    conn.execute("ALTER TABLE w DROP COLUMN a").unwrap();
    refuses(&conn, "INSERT INTO w VALUES (5, 5)", "w_b_c");
    conn.execute("ALTER TABLE w DROP COLUMN b").unwrap();
    let left = [
        "a_second",
        "e_small",
        "v_c_check",
        "v_c_check1",
        "v_check",
        "w_c",
        "z_first",
    ];
    assert_eq!(checks(&conn), left);
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(checks(&conn), left);
    refuses(&conn, "INSERT INTO v VALUES (1, 0, 1)", "v_c_check");
    refuses(&conn, "INSERT INTO v VALUES (1, 5, 200)", "e_small");
    refuses(&conn, "INSERT INTO t VALUES (0)", "a_second");
    refuses(&conn, "INSERT INTO w VALUES (0)", "w_c");
    conn.execute("INSERT INTO w VALUES (5)").unwrap();
    // The stored text has no CHECK of the dropped column, so it takes a
    // new constraint and a row that the dropped CHECKs refused.
    conn.execute("ALTER TABLE u ADD CONSTRAINT c_small CHECK (c < 100)")
        .unwrap();
    conn.execute("INSERT INTO u VALUES (1)").unwrap();
    refuses(&conn, "INSERT INTO u VALUES (200)", "c_small");
}

/// PostgreSQL puts the column in the default name of a CHECK that uses one
/// column, also when the column is in a COLLATE, a subscript or an ARRAY.
/// The CHECKs of a row are done in the order of their names, so a wrong
/// name can make a statement report another CHECK.
#[turso_macros::test(mvcc)]
fn default_check_name_has_the_column_of_each_expression(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute(
        "CREATE TABLE o (a text, b int, c int[], CHECK (a COLLATE \"C\" > 'x'), \
         CONSTRAINT o_b CHECK (b > 0), CHECK (c[1] > 0), CHECK (ARRAY[b] IS NOT NULL))",
    )
    .unwrap();
    conn.execute("ALTER TABLE o ADD CHECK (a COLLATE \"C\" < 'z')")
        .unwrap();
    let names: Vec<String> = conn
        .query(
            "SELECT conname FROM pg_constraint
             WHERE contype = 'c' AND conrelid >= 16384 ORDER BY 1",
        )
        .unwrap()
        .unwrap()
        .run_collect_rows()
        .unwrap()
        .iter()
        .map(|row| row[0].to_string())
        .collect();
    assert_eq!(
        names,
        ["o_a_check", "o_a_check1", "o_b", "o_b_check", "o_c_check"]
    );
    // The row fails `o_a_check` and `o_b`.
    let error = conn.execute("INSERT INTO o VALUES ('a', 0)").unwrap_err();
    assert_eq!(error.sqlstate, "23514", "{error}");
    assert!(error.to_string().contains("\"o_a_check\""), "{error}");
}
