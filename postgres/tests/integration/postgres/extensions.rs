//! The functions that an extension made, read from the stored catalog rows of a database.

use crate::common::TempDatabase;
use turso_core::Value;
use turso_pg::PgConnection;

fn query(conn: &PgConnection, sql: &str) -> Vec<Vec<Value>> {
    conn.prepare(sql).unwrap().run_collect_rows().unwrap()
}

fn error_of(conn: &PgConnection, sql: &str) -> turso_pg::Error {
    match conn.prepare(sql) {
        Ok(mut stmt) => stmt.run_collect_rows().expect_err(sql),
        Err(error) => error,
    }
}

fn write_stored_rows(db: &TempDatabase, extension: &str, rows: &[(&str, &str, &str, u32)]) {
    let conn = db.connect_limbo();
    let mut statements = vec![format!(
        "INSERT INTO pg_extension (oid, extname, extowner, extnamespace, extrelocatable, \
         extversion) VALUES (16400, '{extension}', 10, 2200, 1, '1.0')"
    )];
    for (index, (name, symbol, argument_types, return_type)) in rows.iter().enumerate() {
        let oid = 16401 + index;
        let argument_count = argument_types.split_whitespace().count();
        statements.push(format!(
            "INSERT INTO pg_proc (oid, proname, pronamespace, proowner, prolang, procost, prorows, \
             provariadic, prosupport, prokind, prosecdef, proleakproof, proisstrict, proretset, \
             provolatile, proparallel, pronargs, pronargdefaults, prorettype, proargtypes, prosrc, \
             probin) VALUES ({oid}, '{name}', 2200, 10, 13, 1.0, 0.0, 0, 0, 'f', 0, 0, 1, 0, 'v', \
             's', {argument_count}, 0, {return_type}, '{argument_types}', '{symbol}', \
             '$libdir/{extension}')"
        ));
        statements.push(format!(
            "INSERT INTO pg_depend VALUES (1255, {oid}, 0, 3079, 16400, 0, 'e')"
        ));
    }
    for statement in statements {
        conn.prepare_engine_schema_statement(&statement)
            .unwrap()
            .run_ignore_rows()
            .unwrap();
    }
}

#[turso_macros::test(mvcc)]
fn a_stored_row_of_an_extension_function_runs_the_port_of_this_build(db: TempDatabase) {
    write_stored_rows(&db, "uuid-ossp", &[("uuid_nil", "uuid_nil", "", 2950)]);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(
        query(&conn, "SELECT uuid_nil()::text"),
        [[Value::build_text("00000000-0000-0000-0000-000000000000")]]
    );
}

#[turso_macros::test(mvcc)]
fn a_stored_row_of_pgcrypto_runs_the_port_of_this_build(db: TempDatabase) {
    write_stored_rows(
        &db,
        "pgcrypto",
        &[("gen_random_bytes", "pg_random_bytes", "23", 17)],
    );

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(
        query(&conn, "SELECT length(gen_random_bytes(8))"),
        [[Value::from_i64(8)]]
    );
    assert_eq!(
        error_of(&conn, "SELECT gen_random_bytes(0)").sqlstate,
        "39000"
    );
}

#[turso_macros::test(mvcc)]
fn a_stored_row_that_matches_no_port_fails_at_the_call(db: TempDatabase) {
    write_stored_rows(
        &db,
        "uuid-ossp",
        &[
            ("uuid_nil", "uuid_from_a_later_build", "", 2950),
            ("uuid_generate_v4", "uuid_generate_v4", "", 2950),
        ],
    );

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(error_of(&conn, "SELECT uuid_nil()").sqlstate, "0A000");
    assert_eq!(
        query(&conn, "SELECT length(uuid_generate_v4()::text)"),
        [[Value::from_i64(36)]]
    );
}

#[turso_macros::test(mvcc)]
fn a_function_of_an_extension_cannot_be_dropped(db: TempDatabase) {
    write_stored_rows(&db, "uuid-ossp", &[("uuid_nil", "uuid_nil", "", 2950)]);

    let db = db.reopen();
    let conn = db.connect_postgres();
    let error = error_of(&conn, "DROP FUNCTION uuid_nil()");
    assert_eq!(error.sqlstate, "2BP01");
    assert!(
        error
            .to_string()
            .contains("cannot drop function uuid_nil() because extension uuid-ossp requires it"),
        "{error}"
    );
}

#[turso_macros::test(mvcc)]
fn the_error_for_a_function_of_an_extension_that_a_built_in_function_hides_has_its_schema(
    db: TempDatabase,
) {
    write_stored_rows(
        &db,
        "pgcrypto",
        &[("gen_random_uuid", "pg_random_uuid", "", 2950)],
    );

    let db = db.reopen();
    let conn = db.connect_postgres();
    let error = error_of(&conn, "DROP FUNCTION public.gen_random_uuid()");
    assert_eq!(error.sqlstate, "2BP01");
    assert!(
        error.to_string().contains(
            "cannot drop function public.gen_random_uuid() because extension pgcrypto requires it"
        ),
        "{error}"
    );
}

#[turso_macros::test(mvcc)]
fn a_function_cannot_replace_or_repeat_a_function_of_an_extension(db: TempDatabase) {
    write_stored_rows(&db, "uuid-ossp", &[("uuid_nil", "uuid_nil", "", 2950)]);

    let db = db.reopen();
    let conn = db.connect_postgres();
    let repeat = "CREATE FUNCTION uuid_nil() RETURNS uuid LANGUAGE sql AS 'SELECT NULL::uuid'";
    assert_eq!(error_of(&conn, repeat).sqlstate, "42723");
    let replace = repeat.replace("CREATE", "CREATE OR REPLACE");
    assert_eq!(error_of(&conn, &replace).sqlstate, "0A000");
    assert_eq!(
        query(&conn, "SELECT uuid_nil()::text"),
        [[Value::build_text("00000000-0000-0000-0000-000000000000")]]
    );
}

#[turso_macros::test(mvcc)]
fn a_role_that_does_not_own_a_function_of_an_extension_cannot_drop_it(db: TempDatabase) {
    write_stored_rows(&db, "uuid-ossp", &[("uuid_nil", "uuid_nil", "", 2950)]);

    let db = db.reopen();
    let conn = db.connect_postgres();
    conn.execute("CREATE ROLE other").unwrap();
    conn.execute("SET ROLE other").unwrap();
    let error = error_of(&conn, "DROP FUNCTION uuid_nil()");
    assert_eq!(error.sqlstate, "42501");
    assert!(
        error
            .to_string()
            .contains("must be owner of function uuid_nil"),
        "{error}"
    );
}
