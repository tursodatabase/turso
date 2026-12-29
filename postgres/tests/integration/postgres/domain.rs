use crate::common::TempDatabase;
use turso_core::{Numeric, StepResult, Value};

#[turso_macros::test(mvcc)]
fn test_pg_create_domain_basic_integer(db: TempDatabase) {
    let conn = db.connect_postgres();

    conn.execute("CREATE DOMAIN pos_int AS integer CHECK (VALUE > 0)")
        .unwrap();
    conn.execute("CREATE TABLE t (id pos_int)").unwrap();

    // Valid insert
    conn.execute("INSERT INTO t (id) VALUES (5)").unwrap();
    let mut rows = conn.query("SELECT id FROM t").unwrap().unwrap();
    let StepResult::Row = rows.step().unwrap() else {
        panic!("expected row");
    };
    let row = rows.row().unwrap();
    let Value::Numeric(Numeric::Integer(v)) = row.get_value(0) else {
        panic!("expected integer");
    };
    assert_eq!(*v, 5);
    drop(rows);

    // Invalid insert should fail
    let result = conn.execute("INSERT INTO t (id) VALUES (-1)");
    assert!(result.is_err(), "negative value should violate CHECK");
}

#[turso_macros::test(mvcc)]
fn test_pg_create_domain_text_with_check(db: TempDatabase) {
    let conn = db.connect_postgres();

    conn.execute("CREATE DOMAIN email AS text CHECK (VALUE LIKE '%@%')")
        .unwrap();
    conn.execute("CREATE TABLE contacts (addr email)").unwrap();

    // Valid
    conn.execute("INSERT INTO contacts (addr) VALUES ('user@example.com')")
        .unwrap();
    let mut rows = conn.query("SELECT addr FROM contacts").unwrap().unwrap();
    let StepResult::Row = rows.step().unwrap() else {
        panic!("expected row");
    };
    let row = rows.row().unwrap();
    let Value::Text(v) = row.get_value(0) else {
        panic!("expected text");
    };
    assert_eq!(v.value, "user@example.com");
    drop(rows);

    // Invalid
    let result = conn.execute("INSERT INTO contacts (addr) VALUES ('no-at-sign')");
    assert!(result.is_err(), "value without @ should violate CHECK");
}

#[turso_macros::test(mvcc)]
fn test_pg_create_domain_not_null(db: TempDatabase) {
    let conn = db.connect_postgres();

    conn.execute("CREATE DOMAIN nn_text AS text NOT NULL")
        .unwrap();
    conn.execute("CREATE TABLE t (val nn_text)").unwrap();

    // Valid
    conn.execute("INSERT INTO t (val) VALUES ('hello')")
        .unwrap();

    // NULL should fail
    let result = conn.execute("INSERT INTO t (val) VALUES (NULL)");
    assert!(result.is_err(), "NULL should violate NOT NULL domain");
}

#[turso_macros::test(mvcc)]
fn test_pg_create_domain_default(db: TempDatabase) {
    let conn = db.connect_postgres();

    conn.execute("CREATE DOMAIN d AS integer DEFAULT 42")
        .unwrap();
    conn.execute("CREATE TABLE t (val d)").unwrap();

    // Insert with explicit column using DEFAULT keyword
    conn.execute("INSERT INTO t (val) VALUES (DEFAULT)")
        .unwrap();
    let mut rows = conn.query("SELECT val FROM t").unwrap().unwrap();
    let StepResult::Row = rows.step().unwrap() else {
        panic!("expected row");
    };
    let row = rows.row().unwrap();
    let Value::Numeric(Numeric::Integer(v)) = row.get_value(0) else {
        panic!("expected integer");
    };
    assert_eq!(*v, 42);
}

#[turso_macros::test(mvcc)]
fn test_pg_create_domain_multiple_constraints(db: TempDatabase) {
    let conn = db.connect_postgres();

    conn.execute("CREATE DOMAIN pos_nn AS integer NOT NULL CHECK (VALUE > 0)")
        .unwrap();
    conn.execute("CREATE TABLE t (val pos_nn)").unwrap();

    // Valid
    conn.execute("INSERT INTO t (val) VALUES (10)").unwrap();

    // NULL should fail
    let result = conn.execute("INSERT INTO t (val) VALUES (NULL)");
    assert!(result.is_err(), "NULL should violate NOT NULL");

    // Negative should fail
    let result = conn.execute("INSERT INTO t (val) VALUES (-5)");
    assert!(result.is_err(), "negative should violate CHECK");
}

#[turso_macros::test(mvcc)]
fn test_pg_create_domain_named_constraint(db: TempDatabase) {
    let conn = db.connect_postgres();

    conn.execute("CREATE DOMAIN pos_int AS integer CONSTRAINT mycheck CHECK (VALUE > 0)")
        .unwrap();
    conn.execute("CREATE TABLE t (val pos_int)").unwrap();

    conn.execute("INSERT INTO t (val) VALUES (1)").unwrap();
    let result = conn.execute("INSERT INTO t (val) VALUES (0)");
    assert!(result.is_err(), "zero should violate CHECK (VALUE > 0)");
}

#[turso_macros::test(mvcc)]
fn test_pg_create_domain_in_table(db: TempDatabase) {
    let conn = db.connect_postgres();

    conn.execute("CREATE DOMAIN score AS integer CHECK (VALUE >= 0 AND VALUE <= 100)")
        .unwrap();
    conn.execute("CREATE TABLE students (name text, grade score)")
        .unwrap();

    conn.execute("INSERT INTO students (name, grade) VALUES ('Alice', 95)")
        .unwrap();
    conn.execute("INSERT INTO students (name, grade) VALUES ('Bob', 42)")
        .unwrap();

    let mut rows = conn
        .query("SELECT name, grade FROM students ORDER BY grade")
        .unwrap()
        .unwrap();

    let StepResult::Row = rows.step().unwrap() else {
        panic!("expected row");
    };
    let row = rows.row().unwrap();
    let Value::Text(name) = row.get_value(0) else {
        panic!("expected text");
    };
    assert_eq!(name.value, "Bob");
    let Value::Numeric(Numeric::Integer(grade)) = row.get_value(1) else {
        panic!("expected integer");
    };
    assert_eq!(*grade, 42);

    let StepResult::Row = rows.step().unwrap() else {
        panic!("expected row");
    };
    let row = rows.row().unwrap();
    let Value::Text(name) = row.get_value(0) else {
        panic!("expected text");
    };
    assert_eq!(name.value, "Alice");
    drop(rows);

    // Out of range should fail
    let result = conn.execute("INSERT INTO students (name, grade) VALUES ('Eve', 101)");
    assert!(result.is_err(), "101 should violate CHECK");
}

#[turso_macros::test(mvcc)]
fn test_pg_drop_domain(db: TempDatabase) {
    let conn = db.connect_postgres();

    conn.execute("CREATE DOMAIN d AS integer").unwrap();
    conn.execute("DROP DOMAIN d").unwrap();

    // IF EXISTS on already-dropped domain should succeed
    conn.execute("DROP DOMAIN IF EXISTS d").unwrap();
}

#[turso_macros::test(mvcc)]
fn test_pg_drop_domain_nonexistent(db: TempDatabase) {
    let conn = db.connect_postgres();

    let result = conn.execute("DROP DOMAIN nonexistent");
    assert!(result.is_err(), "DROP DOMAIN on nonexistent should error");

    // IF EXISTS should not error
    conn.execute("DROP DOMAIN IF EXISTS nonexistent").unwrap();
}

#[turso_macros::test]
fn domain_checks_bind_after_reopen(db: TempDatabase) {
    check_domain_checks_after_reopen(db, false);
}

#[turso_macros::test]
fn domain_checks_bind_after_reopen_in_mvcc(db: TempDatabase) {
    check_domain_checks_after_reopen(db, true);
}

/// Each statement binds a domain's stored check text again, so it must still bind after a
/// reopen.
fn check_domain_checks_after_reopen(db: TempDatabase, mvcc: bool) {
    // GIVEN: domain checks that call a user function, compare with an enum label, and cast to
    // another domain, and a table of them.
    if mvcc {
        let conn = db.connect_postgres();
        conn.pragma_update("journal_mode", "'mvcc'").unwrap();
    }
    let conn = db.connect_postgres();
    for sql in [
        "CREATE SCHEMA s",
        "CREATE FUNCTION public.lim(int) RETURNS bool LANGUAGE sql AS 'SELECT $1 < 100'",
        "CREATE TYPE s.mood AS ENUM ('sad', 'ok')",
        "CREATE DOMAIN s.pos AS int NOT NULL CHECK (VALUE > 0)",
        "CREATE DOMAIN small AS int CHECK (public.lim(VALUE)) CHECK (VALUE::s.pos > 0)",
        "CREATE DOMAIN happy AS s.mood CHECK (VALUE <> 'sad')",
        "CREATE TABLE t (a small, m happy)",
        "INSERT INTO t VALUES (5, 'ok')",
    ] {
        conn.execute(sql).unwrap();
    }
    conn.close().unwrap();
    drop(conn);

    // WHEN: the test opens the database again.
    let db = db.reopen();
    let conn = db.connect_postgres();

    // THEN: the checks bind and run as before the reopen.
    conn.execute("INSERT INTO t VALUES (6, 'ok')").unwrap();
    for (sql, message) in [
        (
            "INSERT INTO t VALUES (500, 'ok')",
            "value for domain small violates check constraint \"small_check\"",
        ),
        (
            "INSERT INTO t VALUES (-1, 'ok')",
            "value for domain s.pos violates check constraint \"pos_check\"",
        ),
        (
            "INSERT INTO t VALUES (1, 'sad')",
            "value for domain happy violates check constraint \"happy_check\"",
        ),
    ] {
        let error = conn.execute(sql).unwrap_err();
        assert!(error.to_string().contains(message), "{sql}: {error}");
    }
    let mut rows = conn.query("SELECT count(*) FROM t").unwrap().unwrap();
    let StepResult::Row = rows.step().unwrap() else {
        panic!("expected row");
    };
    let Value::Numeric(Numeric::Integer(count)) = rows.row().unwrap().get_value(0) else {
        panic!("expected integer");
    };
    assert_eq!(*count, 2);
}

#[test]
fn alter_table_does_not_store_the_checks_of_a_domain_in_the_table() {
    // GIVEN: a table with a column of a domain that has a CHECK.
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE DOMAIN pos_int AS integer CHECK (VALUE > 0)")
        .unwrap();
    conn.execute("CREATE TABLE t (a pos_int, b integer)")
        .unwrap();

    // WHEN: ALTER TABLE statements write the definition of the table again.
    conn.execute("ALTER TABLE t ADD CONSTRAINT small CHECK (b < 100)")
        .unwrap();
    conn.execute("ALTER TABLE t RENAME COLUMN b TO bb").unwrap();

    // THEN: the table stores only its own CHECK, also after a reopen. The
    // CHECK uses only the column `bb`, so it belongs to that column, as its
    // `conkey` says in PostgreSQL.
    let expected = [Some("bb".to_string())];
    assert_eq!(stored_check_columns(&conn), expected);
    drop(conn);
    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(stored_check_columns(&conn), expected);
    assert!(conn.execute("INSERT INTO t VALUES (0, 1)").is_err());
    assert!(conn.execute("INSERT INTO t VALUES (1, 100)").is_err());
    conn.execute("INSERT INTO t VALUES (1, 1)").unwrap();
}

#[test]
fn add_column_stores_no_check_of_a_domain_in_the_table() {
    // GIVEN: a table with a column of a domain that has a CHECK, and a CHECK
    // of its own.
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE DOMAIN pos_int AS integer CHECK (VALUE > 0)")
        .unwrap();
    conn.execute("CREATE TABLE t (a pos_int, b integer CHECK (b > 0))")
        .unwrap();

    // WHEN: a second column of the domain is added.
    conn.execute("ALTER TABLE t ADD COLUMN c pos_int").unwrap();

    // THEN: the table stores only its own CHECK.
    assert_eq!(stored_check_columns(&conn), [Some("b".to_string())]);

    // The table has the same CHECK constraints after a statement that
    // stores its definition again, and after the database is opened again.
    conn.execute("ALTER TABLE t ADD CONSTRAINT small CHECK (b < 100)")
        .unwrap();
    // Each of the two CHECKs uses only the column `b`.
    let expected = [Some("b".to_string()), Some("b".to_string())];
    assert_eq!(stored_check_columns(&conn), expected);
    drop(conn);
    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(stored_check_columns(&conn), expected);

    for refused in [
        "INSERT INTO t VALUES (0, 1, 1)",
        "INSERT INTO t VALUES (1, 0, 1)",
        "INSERT INTO t VALUES (1, 1, 0)",
        "INSERT INTO t VALUES (1, 100, 1)",
    ] {
        assert!(conn.execute(refused).is_err(), "{refused}");
    }
    conn.execute("INSERT INTO t VALUES (1, 1, 1)").unwrap();
}

/// The column of each CHECK of `public.t`, in order. None for a table CHECK.
fn stored_check_columns(conn: &turso_pg::PgConnection) -> Vec<Option<String>> {
    let schema = conn.inner().current_schema();
    let public = conn.inner().qualifier("public").unwrap().target.id;
    let table = schema.get_btree_table(public, "t").unwrap();
    let mut columns: Vec<Option<String>> = table
        .check_constraints
        .iter()
        .map(|check| check.column.clone())
        .collect();
    columns.sort();
    columns
}
