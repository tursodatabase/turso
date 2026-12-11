//! `pg_attribute`: a stored table `pg_attribute`, which holds the rows of
//! the columns of the relations that statements made, with an overlay of
//! the same name. A user statement reads the overlay, which returns the
//! built-in rows of PostgreSQL, which are in the binary, and the stored
//! rows. A statement of the engine reads and writes the stored table.

use crate::common::TempDatabase;
use turso_pg::Connection;

/// The rows of `sql` in `conn`, with each value as text.
fn rows(conn: &Connection, sql: &str) -> Vec<Vec<String>> {
    conn.query(sql)
        .unwrap()
        .unwrap()
        .run_collect_rows()
        .unwrap()
        .into_iter()
        .map(|row| row.iter().map(|value| value.to_string()).collect())
        .collect()
}

/// The columns of the relation `relation` as `number name type`, in the
/// order of the numbers.
fn columns(conn: &Connection, relation: &str) -> Vec<String> {
    rows(
        conn,
        &format!(
            "SELECT attnum, attname, format_type(atttypid, atttypmod) FROM pg_attribute \
             WHERE attrelid = '{relation}'::regclass ORDER BY attnum"
        ),
    )
    .into_iter()
    .map(|row| row.join(" "))
    .collect()
}

/// The stored rows as `relation number name`, in the order of the key.
fn stored_rows(conn: &Connection) -> Vec<String> {
    conn.inner()
        .prepare_engine_schema_statement(
            "SELECT c.relname, a.attnum, a.attname FROM pg_attribute a \
             JOIN __turso_internal_classes c ON c.oid = a.attrelid \
             ORDER BY a.attrelid, a.attnum",
        )
        .unwrap()
        .run_collect_rows()
        .unwrap()
        .into_iter()
        .map(|row| format!("{} {} {}", row[0], row[1], row[2]))
        .collect()
}

#[turso_macros::test(mvcc)]
fn the_rows_of_a_table_are_stored_and_survive_a_reopen(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE t (id int PRIMARY KEY, name varchar(10))")
        .unwrap();
    conn.execute("CREATE INDEX t_name ON t (name)").unwrap();
    conn.execute("CREATE SEQUENCE s").unwrap();
    let expected = [
        "t 1 id",
        "t 2 name",
        "t_pkey 1 id",
        "t_name 1 name",
        "s 1 last_value",
        "s 2 log_cnt",
        "s 3 is_called",
    ];
    assert_eq!(stored_rows(&conn), expected);
    assert_eq!(
        columns(&conn, "t"),
        ["1 id integer", "2 name character varying(10)"]
    );
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(stored_rows(&conn), expected);
    conn.execute("ALTER TABLE t ADD COLUMN extra text").unwrap();
    assert_eq!(
        columns(&conn, "t"),
        [
            "1 id integer",
            "2 name character varying(10)",
            "3 extra text"
        ]
    );
}

#[turso_macros::test(mvcc)]
fn each_statement_that_changes_the_columns_of_a_table_writes_its_rows(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE t (a int, b text, c int)")
        .unwrap();
    conn.execute("CREATE INDEX t_b ON t (b)").unwrap();
    conn.execute("ALTER TABLE t RENAME COLUMN b TO b2").unwrap();
    assert_eq!(stored_rows(&conn), ["t 1 a", "t 2 b2", "t 3 c", "t_b 1 b"]);
    conn.execute("ALTER TABLE t DROP COLUMN a").unwrap();
    assert_eq!(stored_rows(&conn), ["t 1 b2", "t 2 c", "t_b 1 b"]);
    conn.execute("ALTER TABLE t ADD CONSTRAINT t_c_key UNIQUE (c)")
        .unwrap();
    assert_eq!(
        stored_rows(&conn),
        ["t 1 b2", "t 2 c", "t_b 1 b", "t_c_key 1 c"]
    );
    conn.execute("DROP INDEX t_b").unwrap();
    assert_eq!(stored_rows(&conn), ["t 1 b2", "t 2 c", "t_c_key 1 c"]);
    conn.execute("DROP TABLE t").unwrap();
    assert!(stored_rows(&conn).is_empty());
}

#[turso_macros::test(mvcc)]
fn a_rolled_back_transaction_leaves_the_rows_as_they_were(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE t (a int)").unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("ALTER TABLE t ADD COLUMN b text").unwrap();
    conn.execute("CREATE TABLE u (x int)").unwrap();
    assert_eq!(stored_rows(&conn), ["t 1 a", "t 2 b", "u 1 x"]);
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(stored_rows(&conn), ["t 1 a"]);
}

/// The schema and `pg_attribute` are two copies of the columns of a table.
/// A database where they differ does not open.
#[turso_macros::test]
fn a_table_whose_rows_do_not_name_its_columns_is_corruption(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE t (a int, b int)").unwrap();
    conn.inner()
        .prepare_engine_schema_statement("DELETE FROM pg_attribute WHERE attname = 'b'")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    drop(conn);
    let TempDatabase { path, io, db } = db;
    drop(db);
    let error = turso_pg::open_database_with_io(
        io,
        path.to_str().unwrap(),
        turso_core::OpenFlags::default(),
        turso_core::DatabaseOpts::new()
            .with_encryption(true)
            .with_custom_types(true),
    )
    .and_then(|db| Connection::connect(&db).map(|_| ()))
    .expect_err("the database does not open");
    let message = error.to_string();
    assert!(
        message.contains("pg_attribute has the columns [\"a\"] for the table \"t\""),
        "{message}"
    );
}

/// The PostgreSQL parser refuses each ALTER COLUMN. The syntax of the
/// engine has one, and the rows of the table would not follow it.
#[turso_macros::test]
fn alter_column_in_the_syntax_of_the_engine_is_refused(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE t (a int, b int)").unwrap();
    let raw = db.connect_limbo();
    let error = raw
        .execute("ALTER TABLE public.t ALTER COLUMN b TO b text")
        .unwrap_err()
        .to_string();
    assert!(error.contains("ALTER COLUMN"), "{error}");
    assert_eq!(stored_rows(&conn), ["t 1 a", "t 2 b"]);
}
