//! Types of two schemas that have the same name, and what a database keeps of
//! them when it is closed and opened again.

use crate::common::TempDatabase;
use turso_pg::Connection;

/// The first column of each row of `sql`, as text.
fn texts(conn: &Connection, sql: &str) -> Vec<String> {
    conn.query(sql)
        .unwrap()
        .unwrap()
        .run_collect_rows()
        .unwrap()
        .into_iter()
        .map(|row| row[0].to_string())
        .collect()
}

const LONG_TYPE: &str = "a_type_whose_name_has_sixty_three_characters_in_total_aaaaaaaa";

fn make_types(conn: &Connection) {
    conn.execute("CREATE SCHEMA s").unwrap();
    conn.execute("CREATE TYPE public.color AS ENUM ('red', 'green')")
        .unwrap();
    conn.execute("CREATE TYPE s.color AS ENUM ('blue', 'yellow', 'red')")
        .unwrap();
    conn.execute("CREATE DOMAIN public.small AS int CHECK (VALUE < 10)")
        .unwrap();
    conn.execute("CREATE DOMAIN s.small AS int CHECK (VALUE < 100)")
        .unwrap();
    conn.execute(format!("CREATE TYPE s.{LONG_TYPE} AS ENUM ('x', 'y')"))
        .unwrap();
    conn.execute(
        "CREATE TABLE public.pa (c public.color DEFAULT 'green'::public.color, v public.small)",
    )
    .unwrap();
    conn.execute(format!(
        "CREATE TABLE s.sb (c s.color DEFAULT 'blue'::s.color, v s.small, l s.{LONG_TYPE})"
    ))
    .unwrap();
}

fn check_types(conn: &Connection) {
    conn.execute("INSERT INTO public.pa (v) VALUES (5)")
        .unwrap();
    conn.execute("INSERT INTO s.sb (v, l) VALUES (50, 'y')")
        .unwrap();
    assert_eq!(texts(conn, "SELECT c::text FROM public.pa"), ["green"]);
    assert_eq!(texts(conn, "SELECT c::text FROM s.sb"), ["blue"]);
    assert_eq!(texts(conn, "SELECT l::text FROM s.sb"), ["y"]);
    assert!(conn
        .execute("INSERT INTO public.pa (v) VALUES (50)")
        .is_err());
    assert!(conn
        .execute("INSERT INTO public.pa (c) VALUES ('blue')")
        .is_err());
    assert!(conn
        .execute("INSERT INTO s.sb (c) VALUES ('green')")
        .is_err());
    assert_eq!(
        texts(
            conn,
            "SELECT n.nspname FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace \
             WHERE t.typname = 'color' AND t.typtype = 'e' ORDER BY n.nspname"
        ),
        ["public", "s"]
    );
    conn.execute("DELETE FROM public.pa").unwrap();
    conn.execute("DELETE FROM s.sb").unwrap();
}

#[turso_macros::test]
fn types_of_two_schemas_with_the_same_name_survive_a_reopen(db: TempDatabase) {
    let conn = db.connect_postgres();
    make_types(&conn);
    check_types(&conn);

    drop(conn);
    let db = db.reopen();
    let conn = db.connect_postgres();
    check_types(&conn);
}

#[turso_macros::test]
fn a_renamed_table_keeps_the_type_of_a_long_name_after_a_reopen(db: TempDatabase) {
    let conn = db.connect_postgres();
    make_types(&conn);
    conn.execute("ALTER TABLE s.sb RENAME TO sb2").unwrap();

    drop(conn);
    let db = db.reopen();
    let conn = db.connect_postgres();
    conn.execute("INSERT INTO s.sb2 (l) VALUES ('x')").unwrap();
    assert_eq!(texts(&conn, "SELECT l::text FROM s.sb2"), ["x"]);
    assert!(conn
        .execute("INSERT INTO s.sb2 (l) VALUES ('red')")
        .is_err());
}

#[turso_macros::test]
fn dropping_a_schema_with_cascade_drops_its_types_for_good(db: TempDatabase) {
    let conn = db.connect_postgres();
    make_types(&conn);
    conn.execute("DROP SCHEMA s CASCADE").unwrap();

    drop(conn);
    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(
        texts(
            &conn,
            "SELECT count(*)::text FROM pg_type WHERE typname = 'color'"
        ),
        ["1"]
    );
    conn.execute("CREATE SCHEMA s").unwrap();
    assert_eq!(
        texts(
            &conn,
            "SELECT count(*)::text FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace \
             WHERE n.nspname = 's'"
        ),
        ["0"]
    );
}

#[turso_macros::test]
fn a_statement_prepared_again_after_another_connection_changed_the_schema_keeps_its_types(
    db: TempDatabase,
) {
    let first = db.connect_postgres();
    let second = db.connect_postgres();
    first.execute("CREATE SCHEMA s").unwrap();
    first
        .execute("CREATE TYPE public.color AS ENUM ('red', 'green')")
        .unwrap();
    first
        .execute("CREATE TYPE s.color AS ENUM ('blue', 'red')")
        .unwrap();

    second.execute("CREATE TABLE one (id int)").unwrap();
    first
        .execute("ALTER TYPE s.color ADD VALUE 'purple'")
        .unwrap();
    second.execute("CREATE TABLE two (id int)").unwrap();
    first.execute("CREATE TABLE s.t (c s.color)").unwrap();
    second.execute("CREATE TABLE three (id int)").unwrap();
    first.execute("INSERT INTO s.t VALUES ('purple')").unwrap();
    second.execute("CREATE TABLE four (id int)").unwrap();
    assert_eq!(texts(&first, "SELECT c::text FROM s.t"), ["purple"]);
    assert!(first.execute("INSERT INTO s.t VALUES ('green')").is_err());
    first.execute("DROP TABLE s.t").unwrap();
    second.execute("CREATE TABLE five (id int)").unwrap();
    first.execute("DROP TYPE s.color").unwrap();
    assert_eq!(
        texts(
            &second,
            "SELECT count(*)::text FROM pg_type WHERE typname = 'color'"
        ),
        ["1"]
    );
}

#[turso_macros::test]
fn a_type_made_by_a_statement_prepared_again_has_its_whole_key(db: TempDatabase) {
    let first = db.connect_postgres();
    let second = db.connect_postgres();
    first.execute("CREATE SCHEMA s").unwrap();

    second.execute("CREATE TABLE one (id int)").unwrap();
    first
        .execute(format!("CREATE TYPE s.{LONG_TYPE} AS ENUM ('a', 'b')"))
        .unwrap();
    second.execute("CREATE TABLE two (id int)").unwrap();
    first
        .execute(format!("ALTER TYPE s.{LONG_TYPE} ADD VALUE 'c'"))
        .unwrap();
    second.execute("CREATE TABLE three (id int)").unwrap();
    first
        .execute(format!("CREATE TABLE s.t (c s.{LONG_TYPE})"))
        .unwrap();
    first.execute("INSERT INTO s.t VALUES ('c')").unwrap();
    assert!(first.execute("INSERT INTO s.t VALUES ('zzz')").is_err());
    first.execute("DROP TABLE s.t").unwrap();
    second.execute("CREATE TABLE four (id int)").unwrap();
    first.execute(format!("DROP TYPE s.{LONG_TYPE}")).unwrap();
}

#[turso_macros::test]
fn the_table_definition_names_a_type_by_the_name_a_user_wrote(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE SCHEMA s").unwrap();
    conn.execute("CREATE TYPE public.color AS ENUM ('a')")
        .unwrap();
    conn.execute("CREATE TYPE s.color AS ENUM ('b')").unwrap();
    conn.execute("CREATE TABLE s.t (own s.color, other public.color)")
        .unwrap();
    let ddl: Vec<String> = texts(
        &conn,
        "SELECT ddl FROM pg_get_tabledef ORDER BY schema_name",
    )
    .into_iter()
    .filter(|ddl| ddl.contains("own"))
    .collect();
    assert_eq!(ddl.len(), 1);
    assert!(!ddl[0].contains("__turso_ns"), "{}", ddl[0]);
    assert!(ddl[0].contains("other public.color"), "{}", ddl[0]);
}

#[turso_macros::test]
fn a_key_column_message_names_the_type_by_the_name_a_user_wrote(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE SCHEMA s").unwrap();
    conn.execute("CREATE TYPE s.color AS ENUM ('b')").unwrap();
    let error = conn
        .execute("CREATE TABLE s.t (c s.color[] PRIMARY KEY)")
        .unwrap_err()
        .to_string();
    assert!(!error.contains("__turso_ns"), "{error}");
}

#[turso_macros::test]
fn a_column_added_with_a_type_of_a_long_name_keeps_the_type_after_a_reopen(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE SCHEMA s").unwrap();
    conn.execute(format!("CREATE TYPE s.{LONG_TYPE} AS ENUM ('x', 'y')"))
        .unwrap();
    conn.execute("CREATE TABLE s.t (id int)").unwrap();
    conn.execute(format!("ALTER TABLE s.t ADD COLUMN c s.{LONG_TYPE}"))
        .unwrap();

    drop(conn);
    let db = db.reopen();
    let conn = db.connect_postgres();
    conn.execute("INSERT INTO s.t (id, c) VALUES (1, 'y')")
        .unwrap();
    assert!(conn
        .execute("INSERT INTO s.t (id, c) VALUES (2, 'zzz')")
        .is_err());
}
