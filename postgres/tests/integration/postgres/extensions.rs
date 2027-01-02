//! The functions that an extension made, and CREATE EXTENSION where the behavior depends on a
//! transaction, on the database file, or on another connection. The SQL behavior that PostgreSQL
//! shares is in `create-extension.sqltest`.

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

fn sqlstate_of(conn: &PgConnection, sql: &str) -> String {
    error_of(conn, sql).sqlstate.to_string()
}

fn installed(conn: &PgConnection) -> Vec<Vec<Value>> {
    query(
        conn,
        "SELECT extname FROM pg_extension WHERE extname <> 'plpgsql' ORDER BY 1",
    )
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

#[turso_macros::test(mvcc)]
fn a_rollback_undoes_create_extension(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("BEGIN").unwrap();
    conn.execute("CREATE EXTENSION pgcrypto").unwrap();
    assert_eq!(installed(&conn), [[Value::build_text("pgcrypto")]]);
    assert_eq!(
        query(&conn, "SELECT length(gen_random_bytes(4))"),
        [[Value::from_i64(4)]]
    );
    conn.execute("ROLLBACK").unwrap();

    assert!(installed(&conn).is_empty());
    assert_eq!(sqlstate_of(&conn, "SELECT gen_random_bytes(4)"), "42883");
    assert_eq!(
        query(
            &conn,
            "SELECT count(*) FROM pg_proc WHERE proname = 'gen_random_bytes'"
        ),
        [[Value::from_i64(0)]]
    );
    assert_eq!(
        query(
            &conn,
            "SELECT count(*) FROM pg_depend WHERE deptype = 'e'::\"char\" AND objid >= 16384"
        ),
        [[Value::from_i64(0)]]
    );
    assert_eq!(
        query(
            &conn,
            "SELECT count(*) FROM pg_description WHERE classoid = 3079 AND objoid >= 16384"
        ),
        [[Value::from_i64(0)]]
    );
    conn.execute("CREATE EXTENSION pgcrypto").unwrap();
    assert_eq!(installed(&conn), [[Value::build_text("pgcrypto")]]);
}

#[turso_macros::test(mvcc)]
fn an_extension_survives_a_reopen(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE SCHEMA ext").unwrap();
    conn.execute("CREATE EXTENSION pgcrypto SCHEMA ext")
        .unwrap();
    conn.execute("CREATE EXTENSION \"uuid-ossp\"").unwrap();
    let members = "SELECT proname, pronamespace::regnamespace::text, prolang, probin, prosrc \
                   FROM pg_proc WHERE prolang = 13 AND oid >= 16384 ORDER BY oid";
    let before = query(&conn, members);
    assert_eq!(before.len(), 8);
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(
        installed(&conn),
        [
            [Value::build_text("pgcrypto")],
            [Value::build_text("uuid-ossp")]
        ]
    );
    assert_eq!(query(&conn, members), before);
    assert_eq!(
        query(
            &conn,
            "SELECT length(ext.gen_random_bytes(3)), uuid_nil()::text"
        ),
        [[
            Value::from_i64(3),
            Value::build_text("00000000-0000-0000-0000-000000000000")
        ]]
    );
    assert_eq!(sqlstate_of(&conn, "CREATE EXTENSION pgcrypto"), "42710");
}

#[turso_macros::test(mvcc)]
fn a_comment_on_an_extension_survives_a_reopen(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE EXTENSION pgcrypto").unwrap();
    conn.execute("COMMENT ON EXTENSION pgcrypto IS 'kept'")
        .unwrap();
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(
        query(
            &conn,
            "SELECT obj_description(oid, 'pg_extension') FROM pg_extension WHERE extname = 'pgcrypto'"
        ),
        [[Value::build_text("kept")]]
    );
}

#[turso_macros::test(mvcc)]
fn another_connection_sees_an_extension_once_it_is_committed(db: TempDatabase) {
    let writer = db.connect_postgres();
    let reader = db.connect_postgres();

    writer.execute("BEGIN").unwrap();
    writer.execute("CREATE EXTENSION \"uuid-ossp\"").unwrap();
    assert_eq!(
        query(&writer, "SELECT uuid_nil()::text"),
        [[Value::build_text("00000000-0000-0000-0000-000000000000")]]
    );
    assert_eq!(sqlstate_of(&reader, "SELECT uuid_nil()"), "42883");
    writer.execute("COMMIT").unwrap();

    assert_eq!(
        query(&reader, "SELECT uuid_nil()::text"),
        [[Value::build_text("00000000-0000-0000-0000-000000000000")]]
    );
    assert_eq!(
        sqlstate_of(&reader, "CREATE EXTENSION \"uuid-ossp\""),
        "42710"
    );
}

#[turso_macros::test(mvcc)]
fn a_default_that_calls_an_extension_function_works_after_a_reopen(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE EXTENSION pgcrypto").unwrap();
    conn.execute("CREATE TABLE t (id int, token bytea DEFAULT gen_random_bytes(8))")
        .unwrap();
    conn.execute("INSERT INTO t (id) VALUES (1)").unwrap();
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    conn.execute("INSERT INTO t (id) VALUES (2)").unwrap();
    assert_eq!(
        query(&conn, "SELECT id, length(token) FROM t ORDER BY id"),
        [
            [Value::from_i64(1), Value::from_i64(8)],
            [Value::from_i64(2), Value::from_i64(8)]
        ]
    );
}

#[turso_macros::test(mvcc)]
fn a_version_name_that_postgres_refuses_has_its_detail(db: TempDatabase) {
    let conn = db.connect_postgres();
    for (version, detail) in [
        ("", "Version names must not be empty."),
        ("1--2", "Version names must not contain \"--\"."),
        ("-1", "Version names must not begin or end with \"-\"."),
        ("1-", "Version names must not begin or end with \"-\"."),
        (
            "1/2",
            "Version names must not contain directory separator characters.",
        ),
    ] {
        let error = error_of(
            &conn,
            &format!("CREATE EXTENSION pgcrypto VERSION '{version}'"),
        );
        assert_eq!(error.sqlstate, "22023", "{version}");
        assert_eq!(
            error.message,
            format!("invalid extension version name: \"{version}\"")
        );
        assert_eq!(error.detail.as_deref(), Some(detail), "{version}");
    }
    assert_eq!(installed(&conn), Vec::<Vec<Value>>::new());
}

#[turso_macros::test(mvcc)]
fn a_version_that_postgres_installs_and_this_build_does_not_is_not_supported(db: TempDatabase) {
    let conn = db.connect_postgres();
    for (statement, sqlstate) in [
        ("CREATE EXTENSION pgcrypto VERSION '1.3'", "0A000"),
        ("CREATE EXTENSION pgcrypto VERSION 'a b'", "22023"),
        ("CREATE EXTENSION pgcrypto VERSION '1.2'", "22023"),
    ] {
        assert_eq!(sqlstate_of(&conn, statement), sqlstate, "{statement}");
    }
    conn.execute("CREATE EXTENSION pgcrypto VERSION '1.4'")
        .unwrap();
    assert_eq!(installed(&conn), [[Value::build_text("pgcrypto")]]);
}

#[turso_macros::test(mvcc)]
fn an_extension_name_that_postgres_refuses_has_its_detail(db: TempDatabase) {
    let conn = db.connect_postgres();
    for (name, detail) in [
        ("a--b", "Extension names must not contain \"--\"."),
        ("-a", "Extension names must not begin or end with \"-\"."),
        ("a-", "Extension names must not begin or end with \"-\"."),
        (
            "a/b",
            "Extension names must not contain directory separator characters.",
        ),
    ] {
        for if_not_exists in ["", "IF NOT EXISTS "] {
            let error = error_of(
                &conn,
                &format!("CREATE EXTENSION {if_not_exists}\"{name}\""),
            );
            assert_eq!(error.sqlstate, "22023", "{name}");
            assert_eq!(error.message, format!("invalid extension name: \"{name}\""));
            assert_eq!(error.detail.as_deref(), Some(detail), "{name}");
        }
    }
}

#[turso_macros::test(mvcc)]
fn a_rollback_undoes_drop_extension(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE EXTENSION pgcrypto").unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("DROP EXTENSION pgcrypto").unwrap();
    assert!(installed(&conn).is_empty());
    assert_eq!(sqlstate_of(&conn, "SELECT gen_random_bytes(4)"), "42883");
    conn.execute("ROLLBACK").unwrap();

    assert_eq!(installed(&conn), [[Value::build_text("pgcrypto")]]);
    assert_eq!(
        query(&conn, "SELECT length(gen_random_bytes(4))"),
        [[Value::from_i64(4)]]
    );
    assert_eq!(
        query(
            &conn,
            "SELECT count(*) FROM pg_depend WHERE refclassid = 'pg_extension'::regclass \
             AND objid >= 16384"
        ),
        [[Value::from_i64(2)]]
    );
}

#[turso_macros::test(mvcc)]
fn a_dropped_extension_stays_dropped_after_a_reopen(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE EXTENSION pgcrypto").unwrap();
    conn.execute("CREATE EXTENSION \"uuid-ossp\"").unwrap();
    conn.execute("DROP EXTENSION pgcrypto").unwrap();
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(installed(&conn), [[Value::build_text("uuid-ossp")]]);
    assert_eq!(sqlstate_of(&conn, "SELECT gen_random_bytes(4)"), "42883");
    assert_eq!(
        query(&conn, "SELECT uuid_nil()::text"),
        [[Value::build_text("00000000-0000-0000-0000-000000000000")]]
    );
    conn.execute("CREATE EXTENSION pgcrypto").unwrap();
    assert_eq!(
        query(&conn, "SELECT length(gen_random_bytes(4))"),
        [[Value::from_i64(4)]]
    );
}

#[turso_macros::test(mvcc)]
fn another_connection_sees_a_dropped_extension_once_it_is_committed(db: TempDatabase) {
    let writer = db.connect_postgres();
    let reader = db.connect_postgres();
    writer.execute("CREATE EXTENSION \"uuid-ossp\"").unwrap();

    writer.execute("BEGIN").unwrap();
    writer.execute("DROP EXTENSION \"uuid-ossp\"").unwrap();
    assert_eq!(
        query(&reader, "SELECT uuid_nil()::text"),
        [[Value::build_text("00000000-0000-0000-0000-000000000000")]]
    );
    writer.execute("COMMIT").unwrap();

    assert_eq!(sqlstate_of(&reader, "SELECT uuid_nil()"), "42883");
    assert!(installed(&reader).is_empty());
}

#[turso_macros::test(mvcc)]
fn drop_schema_cascade_drops_the_extension_of_the_schema(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE SCHEMA ext").unwrap();
    conn.execute("CREATE EXTENSION pgcrypto SCHEMA ext")
        .unwrap();
    conn.execute("DROP SCHEMA ext CASCADE").unwrap();
    assert!(installed(&conn).is_empty());
    assert_eq!(
        query(
            &conn,
            "SELECT count(*) FROM pg_proc WHERE proname = 'gen_random_bytes'"
        ),
        [[Value::from_i64(0)]]
    );
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert!(installed(&conn).is_empty());
    conn.execute("CREATE SCHEMA ext").unwrap();
    conn.execute("CREATE EXTENSION pgcrypto SCHEMA ext")
        .unwrap();
}
