//! `pg_attrdef`: a stored catalog with a row for each column default and
//! each stored generated column. A reopen loads the rows and checks them
//! against the tables, so the rows that DDL writes must match the tables.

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

#[turso_macros::test]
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
            // gaps/ddl-catalog.sqltest has the text of the default of a
            // serial column, and it changes after a reopen.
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
