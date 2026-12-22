//! `pg_attrdef`: a stored catalog with a row for each column default and
//! each stored generated column. A reopen loads the rows and checks them
//! against the tables, so the rows that DDL writes must match the tables.

use super::descriptions::integrity_check;
use crate::common::TempDatabase;
use turso_pg::Connection;

/// The rows of `pg_attrdef` of user tables, as
/// `oid|table|adnum|expression`, in the order of the oids. The expression
/// of a serial column is `<serial>`.
fn defaults(conn: &Connection) -> Vec<String> {
    conn.query(
        "SELECT d.oid::bigint, n.nspname || '.' || c.relname, d.adnum, \
         CASE WHEN pg_get_expr(d.adbin, d.adrelid) LIKE '%nextval%' THEN '<serial>' \
         ELSE pg_get_expr(d.adbin, d.adrelid) END \
         FROM pg_attrdef d JOIN pg_class c ON c.oid = d.adrelid \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         ORDER BY d.oid",
    )
    .unwrap()
    .unwrap()
    .run_collect_rows()
    .unwrap()
    .into_iter()
    .map(|row| {
        row.iter()
            .map(|value| value.to_string())
            .collect::<Vec<_>>()
            .join("|")
    })
    .collect()
}

#[turso_macros::test(mvcc)]
fn stored_defaults_keep_their_oids_across_a_reopen_after_ddl(db: TempDatabase) {
    let conn = db.connect_postgres();
    for sql in [
        "CREATE SCHEMA app",
        "CREATE TABLE t (a int DEFAULT 1, b int DEFAULT 2, c serial, \
         d int GENERATED ALWAYS AS (a * 2) STORED, e int GENERATED ALWAYS AS IDENTITY)",
        "CREATE TABLE app.u (x text DEFAULT 'x', y int)",
        "CREATE TABLE gone (z int DEFAULT 9)",
        "CREATE TABLE copied AS SELECT a, b FROM t",
        "ALTER TABLE app.u ADD COLUMN v int DEFAULT 7",
        "ALTER TABLE t DROP COLUMN b",
        "ALTER TABLE t RENAME COLUMN a TO n",
        "DROP TABLE gone",
    ] {
        conn.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        // A reload checks the rows against the tables after each statement.
        conn.inner()
            .force_reparse_schema_without_publish()
            .unwrap_or_else(|e| panic!("reload after {sql}: {e}"));
    }
    let before = defaults(&conn);
    // The default of `t.b` and of `gone.z` are gone, and the columns of `t`
    // after `b` have new numbers. The identity column and the table that
    // CREATE TABLE AS made have no rows.
    assert_eq!(
        before
            .iter()
            .map(|row| row.split_once('|').unwrap().1)
            .collect::<Vec<_>>(),
        [
            "public.t|1|1",
            // The text of the default of a serial column can change
            // after a reopen, so the test does not compare it.
            "public.t|2|<serial>",
            "public.t|3|(n * 2)",
            "app.u|1|'x'::text",
            "app.u|3|7",
        ]
    );

    drop(conn);
    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(
        defaults(&conn),
        before,
        "the rows and their oids load again"
    );

    // A new default after the reopen gets an oid that no other row has.
    conn.execute("ALTER TABLE t ADD COLUMN f int DEFAULT 6")
        .unwrap();
    let after = defaults(&conn);
    assert_eq!(after.len(), before.len() + 1);
    let new_oid: i64 = after
        .last()
        .unwrap()
        .split('|')
        .next()
        .unwrap()
        .parse()
        .unwrap();
    for row in &before {
        let oid: i64 = row.split('|').next().unwrap().parse().unwrap();
        assert!(
            oid < new_oid,
            "{row} has an oid below the new one {new_oid}"
        );
    }
    assert!(after.last().unwrap().ends_with("|public.t|5|6"));

    drop(conn);
    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(defaults(&conn), after);
}

#[turso_macros::test(mvcc)]
fn alter_column_defaults_and_not_null_are_kept_across_a_reopen(db: TempDatabase) {
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE t (id int PRIMARY KEY, s text UNIQUE, d int DEFAULT 5 CHECK (d > 0), \
         n int NOT NULL, c serial, g int GENERATED ALWAYS AS (id * 2) STORED)",
        "INSERT INTO t (id, s, n) VALUES (1, 'a', 1)",
        "ALTER TABLE t ALTER COLUMN s SET DEFAULT lower('X')",
        "ALTER TABLE t ALTER COLUMN d SET DEFAULT 2.6",
        "ALTER TABLE t ALTER COLUMN s SET NOT NULL",
        "ALTER TABLE t ALTER COLUMN n DROP NOT NULL",
        "ALTER TABLE t ALTER COLUMN c DROP DEFAULT",
        "ALTER TABLE t ALTER COLUMN id SET NOT NULL",
        "ALTER TABLE t ALTER COLUMN g SET NOT NULL",
    ] {
        conn.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    // A reload checks the rows against the tables.
    conn.inner()
        .force_reparse_schema_without_publish()
        .expect("the rows that ALTER COLUMN wrote agree with the tables");
    let before = defaults(&conn);
    assert_eq!(
        before
            .iter()
            .map(|row| row.split_once('|').unwrap().1)
            .collect::<Vec<_>>(),
        [
            "public.t|6|(id * 2)",
            "public.t|2|lower('X'::text)",
            "public.t|3|2.6"
        ]
    );

    drop(conn);
    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(
        defaults(&conn),
        before,
        "the rows and their oids load again"
    );
    conn.execute("INSERT INTO t (id, c) VALUES (2, 7)").unwrap();
    let rows = conn
        .query("SELECT s, d, n FROM t WHERE id = 2")
        .unwrap()
        .unwrap()
        .run_collect_rows()
        .unwrap();
    let expected = conn
        .query("SELECT 'x'::text, 3, NULL::int")
        .unwrap()
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(format!("{rows:?}"), format!("{expected:?}"));
    let error = conn
        .execute("INSERT INTO t (id, s, c) VALUES (3, NULL, 8)")
        .unwrap_err();
    assert_eq!(error.sqlstate, "23502");
    let error = conn.execute("INSERT INTO t (id) VALUES (4)").unwrap_err();
    assert_eq!(error.sqlstate, "23502", "the serial column has no default");
}

/// A row from before ADD COLUMN reads NULL after SET DEFAULT too, and its index entry matches.
#[turso_macros::test(mvcc)]
fn rows_from_before_add_column_stay_null_across_a_reopen(db: TempDatabase) {
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE t (a int)",
        "INSERT INTO t VALUES (1), (2)",
        "ALTER TABLE t ADD COLUMN d int",
        "CREATE INDEX i ON t(d)",
        "ALTER TABLE t ALTER COLUMN d SET DEFAULT 7",
    ] {
        conn.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    drop(conn);
    let db = db.reopen();
    let conn = db.connect_postgres();
    let count = |sql: &str| {
        let rows = conn
            .query(sql)
            .unwrap()
            .unwrap()
            .run_collect_rows()
            .unwrap();
        rows[0][0].as_int().unwrap()
    };
    conn.execute("INSERT INTO t (a) VALUES (3)").unwrap();
    assert_eq!(count("SELECT count(*) FROM t WHERE d IS NULL"), 2);
    assert_eq!(count("SELECT count(*) FROM t WHERE d = 7"), 1);
    assert_eq!(integrity_check(&conn), ["ok"]);
    conn.execute("UPDATE t SET d = 8 WHERE a = 1").unwrap();
    conn.execute("DELETE FROM t WHERE a = 2").unwrap();
    assert_eq!(count("SELECT count(*) FROM t WHERE d = 8"), 1);
    assert_eq!(count("SELECT count(*) FROM t WHERE d IS NULL"), 0);
}

/// The engine prepares an ALTER COLUMN again when the schema changed: after another
/// connection's CREATE TABLE, and after an ALTER TABLE that failed.
#[turso_macros::test(mvcc)]
fn alter_column_runs_after_a_schema_change(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE t (id int, s text DEFAULT 'a', d int)")
        .unwrap();
    let mut stmt = conn
        .prepare("ALTER TABLE t ALTER COLUMN s SET DEFAULT 'b'")
        .unwrap();
    let other = db.connect_postgres();
    other.execute("CREATE TABLE u (y int)").unwrap();
    // The new default goes into the column as it is when the statement runs.
    other
        .execute("ALTER TABLE t ALTER COLUMN s SET NOT NULL")
        .unwrap();
    stmt.run_collect_rows().unwrap();
    other.execute("CREATE TABLE v (y int)").unwrap();
    conn.execute("ALTER TABLE t ALTER COLUMN d SET DEFAULT 1")
        .unwrap();
    let error = conn.execute("INSERT INTO t (s) VALUES (NULL)").unwrap_err();
    assert_eq!(error.sqlstate, "23502", "{error:?}");
    conn.execute("INSERT INTO t (d) VALUES (NULL)").unwrap();
    let error = conn
        .execute("ALTER TABLE t ALTER COLUMN d SET NOT NULL")
        .unwrap_err();
    assert_eq!(error.sqlstate, "23502", "{error:?}");
    conn.execute("ALTER TABLE t ALTER COLUMN d SET DEFAULT 2")
        .unwrap();
    assert_eq!(
        defaults(&conn)
            .iter()
            .map(|row| row.split_once('|').unwrap().1)
            .collect::<Vec<_>>(),
        ["public.t|2|'b'::text", "public.t|3|2"]
    );
}

/// The load of the schema state checks the rows against the tables in both
/// directions. `change` is an engine statement that makes them differ.
fn assert_reload_reports_corruption(setup: &[&str], change: &str, expected: &str) {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for sql in setup {
        conn.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    conn.inner()
        .force_reparse_schema_without_publish()
        .expect("the rows that DDL wrote agree with the tables");
    conn.inner()
        .prepare_engine_schema_statement(change)
        .unwrap()
        .run_ignore_rows()
        .unwrap();
    let error = conn
        .inner()
        .force_reparse_schema_without_publish()
        .unwrap_err();
    assert!(
        matches!(&error, turso_core::LimboError::Corrupt(message) if message.contains(expected)),
        "{error:?}"
    );
}

#[test]
fn a_default_without_a_row_fails_the_load() {
    assert_reload_reports_corruption(
        &["CREATE TABLE t (a int, b int DEFAULT 2)"],
        "DELETE FROM pg_attrdef",
        "pg_attrdef has no row for the default of column 2 of \"t\"",
    );
}

#[test]
fn a_row_for_a_column_without_a_default_fails_the_load() {
    assert_reload_reports_corruption(
        &["CREATE TABLE t (a int, b int DEFAULT 2)"],
        "UPDATE pg_attrdef SET adnum = 1",
        "pg_attrdef has a row for column 1 of the relation",
    );
}

#[test]
fn a_row_for_a_relation_that_is_not_a_table_fails_the_load() {
    assert_reload_reports_corruption(
        &[
            "CREATE TABLE t (a int, b int DEFAULT 2)",
            "CREATE SEQUENCE sq",
        ],
        "INSERT INTO pg_attrdef SELECT 99999, oid, 2, '{\"adbin\":99999}' \
         FROM pg_class WHERE relname = 'sq'",
        "pg_attrdef has a row for column 2 of the relation",
    );
}

#[test]
fn a_row_whose_adbin_names_another_default_fails_the_load() {
    assert_reload_reports_corruption(
        &["CREATE TABLE t (a int DEFAULT 1, b int DEFAULT 2)"],
        "UPDATE pg_attrdef SET adbin = '{\"adbin\":1}' WHERE adnum = 2",
        "pg_attrdef has an invalid row",
    );
}
