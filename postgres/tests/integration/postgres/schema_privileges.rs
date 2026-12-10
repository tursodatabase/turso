//! The privileges on schemas, which `pg_namespace.nspacl` shows, after the
//! database is opened again: the frontend reads them back from the stored
//! rows of `pg_namespace`.

use crate::common::TempDatabase;
use turso_pg::PgConnection;

fn nspacl(conn: &PgConnection, schema: &str) -> String {
    let mut stmt = conn
        .query(format!(
            "SELECT coalesce(nspacl::text, 'null') FROM pg_namespace WHERE nspname = '{schema}'"
        ))
        .unwrap()
        .unwrap();
    stmt.run_collect_rows().unwrap()[0][0].to_string()
}

#[test]
fn privileges_on_a_schema_are_kept_after_reopening_the_database() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE ROLE \"q \"\"role\"").unwrap();
    conn.execute("CREATE ROLE reader").unwrap();
    conn.execute("CREATE SCHEMA app").unwrap();
    conn.execute("GRANT USAGE ON SCHEMA app TO \"q \"\"role\"")
        .unwrap();
    conn.close().unwrap();
    drop(conn);

    let db = db.reopen();

    let conn = db.connect_postgres();
    let quoted = "{postgres=UC/postgres,\"\\\"q \\\"\\\"role\\\"=U/postgres\"}";
    assert_eq!(nspacl(&conn, "app"), quoted);
    // The list read back is the one that the next GRANT adds to.
    conn.execute("GRANT CREATE ON SCHEMA app TO reader")
        .unwrap();
    assert_eq!(
        nspacl(&conn, "app"),
        "{postgres=UC/postgres,\"\\\"q \\\"\\\"role\\\"=U/postgres\",reader=C/postgres}"
    );
    let Err(error) = conn.execute("DROP ROLE reader") else {
        panic!("a role that a schema's list names was dropped");
    };
    assert_eq!(
        error.to_string(),
        "role \"reader\" cannot be dropped because some objects depend on it"
    );
}

/// The first GRANT on `public` replaces its built-in row with a stored row,
/// which DROP SCHEMA deletes.
#[test]
fn the_public_schema_keeps_its_privileges_after_reopening_and_can_be_dropped() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE ROLE writer").unwrap();
    conn.execute("GRANT CREATE ON SCHEMA public TO writer")
        .unwrap();
    conn.close().unwrap();
    drop(conn);

    let db = db.reopen();

    let conn = db.connect_postgres();
    let granted =
        "{pg_database_owner=UC/pg_database_owner,=U/pg_database_owner,writer=C/pg_database_owner}";
    assert_eq!(nspacl(&conn, "public"), granted);
    conn.execute("CREATE TABLE public.t (x int)").unwrap();
    conn.execute("REVOKE CREATE ON SCHEMA public FROM writer")
        .unwrap();
    assert_eq!(
        nspacl(&conn, "public"),
        "{pg_database_owner=UC/pg_database_owner,=U/pg_database_owner}"
    );
    conn.execute("DROP SCHEMA public CASCADE").unwrap();
    conn.close().unwrap();
    drop(conn);

    let db = db.reopen();

    let conn = db.connect_postgres();
    let mut stmt = conn
        .query("SELECT count(*) FROM pg_namespace WHERE nspname = 'public'")
        .unwrap()
        .unwrap();
    assert_eq!(stmt.run_collect_rows().unwrap()[0][0].to_string(), "0");
    conn.execute("CREATE SCHEMA public").unwrap();
    assert_eq!(nspacl(&conn, "public"), "null");
}
