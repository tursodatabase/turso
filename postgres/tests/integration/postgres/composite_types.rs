//! CREATE TYPE ... AS (...) where the behavior depends on a transaction, on the database file,
//! on another connection, or on a role.

use crate::common::TempDatabase;
use turso_core::Value;
use turso_pg::PgConnection;

fn query(conn: &PgConnection, sql: &str) -> Vec<Vec<Value>> {
    conn.prepare(sql).unwrap().run_collect_rows().unwrap()
}

fn sqlstate_of(conn: &PgConnection, sql: &str) -> String {
    match conn.prepare(sql) {
        Ok(mut stmt) => stmt.run_collect_rows().expect_err(sql),
        Err(error) => error,
    }
    .sqlstate
    .to_string()
}

fn rows_of_catalogs(conn: &PgConnection) -> Vec<Vec<Value>> {
    query(
        conn,
        "SELECT (SELECT count(*) FROM pg_class WHERE relkind = 'c'), \
                (SELECT count(*) FROM pg_type WHERE oid >= 16384), \
                (SELECT count(*) FROM pg_attribute WHERE attrelid >= 16384), \
                (SELECT count(*) FROM pg_depend WHERE objid >= 16384)",
    )
}

#[turso_macros::test(mvcc)]
fn a_rollback_undoes_create_type(db: TempDatabase) {
    let conn = db.connect_postgres();
    let empty = rows_of_catalogs(&conn);
    conn.execute("BEGIN").unwrap();
    conn.execute("CREATE TYPE pair AS (a int, b text)").unwrap();
    assert_eq!(
        query(&conn, "SELECT '(1,x)'::pair::text"),
        [[Value::build_text("(1,x)")]]
    );
    conn.execute("ROLLBACK").unwrap();

    assert_eq!(rows_of_catalogs(&conn), empty);
    assert_eq!(sqlstate_of(&conn, "SELECT '(1,x)'::pair"), "42704");
    conn.execute("CREATE TYPE pair AS (c date)").unwrap();
}

#[turso_macros::test(mvcc)]
fn a_rollback_undoes_drop_type(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TYPE pair AS (a int, b text)").unwrap();
    let created = rows_of_catalogs(&conn);
    conn.execute("BEGIN").unwrap();
    conn.execute("DROP TYPE pair").unwrap();
    assert_eq!(sqlstate_of(&conn, "SELECT '(1,x)'::pair"), "42704");
    conn.execute("ROLLBACK").unwrap();

    assert_eq!(rows_of_catalogs(&conn), created);
    assert_eq!(
        query(&conn, "SELECT '(1,x)'::pair::text"),
        [[Value::build_text("(1,x)")]]
    );
}

#[turso_macros::test(mvcc)]
fn a_composite_type_and_its_table_survive_a_reopen(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TYPE pair AS (a int, b text)").unwrap();
    conn.execute("CREATE TYPE nested AS (p pair, n int)")
        .unwrap();
    conn.execute("CREATE TABLE t (id int, p pair, ps pair[], n nested)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, '(1,x)', ARRAY['(2,y)'::pair], '(\"(3,z)\",4)')")
        .unwrap();
    let before = rows_of_catalogs(&conn);
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(rows_of_catalogs(&conn), before);
    assert_eq!(
        query(&conn, "SELECT p::text, ps::text, n::text FROM t"),
        [[
            Value::build_text("(1,x)"),
            Value::build_text("{\"(2,y)\"}"),
            Value::build_text("(\"(3,z)\",4)"),
        ]]
    );
    assert_eq!(sqlstate_of(&conn, "DROP TYPE pair"), "2BP01");
    conn.execute("INSERT INTO t (id, p) VALUES (2, '(5,w)')")
        .unwrap();
    conn.execute("DROP TABLE t").unwrap();
    conn.execute("DROP TYPE nested").unwrap();
    conn.execute("DROP TYPE pair").unwrap();
}

#[turso_macros::test(mvcc)]
fn a_dropped_composite_type_stays_dropped_after_a_reopen(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TYPE pair AS (a int, b text)").unwrap();
    conn.execute("DROP TYPE pair").unwrap();
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(rows_of_catalogs(&conn), [[0, 0, 0, 0].map(Value::from_i64)]);
    conn.execute("CREATE TYPE pair AS (c text)").unwrap();
}

#[turso_macros::test(mvcc)]
fn another_connection_sees_a_composite_type(db: TempDatabase) {
    let first = db.connect_postgres();
    let second = db.connect_postgres();
    first
        .execute("CREATE TYPE pair AS (a int, b text)")
        .unwrap();
    assert_eq!(
        query(&second, "SELECT '(1,x)'::pair::text"),
        [[Value::build_text("(1,x)")]]
    );
    second.execute("CREATE TABLE t (p pair)").unwrap();
    first.execute("INSERT INTO t VALUES ('(2,y)')").unwrap();
    assert_eq!(
        query(&second, "SELECT p::text FROM t"),
        [[Value::build_text("(2,y)")]]
    );
    assert_eq!(sqlstate_of(&first, "DROP TYPE pair"), "2BP01");
    first.execute("DROP TABLE t").unwrap();
    first.execute("DROP TYPE pair").unwrap();
    assert_eq!(sqlstate_of(&second, "SELECT '(1,x)'::pair"), "42704");
}

#[turso_macros::test(mvcc)]
fn a_field_of_a_composite_type_has_its_type_modifier_after_a_reopen(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TYPE sized AS (a varchar(3), b numeric(5,2))")
        .unwrap();
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(
        query(&conn, "SELECT '(abc,1.234)'::sized::text"),
        [[Value::build_text("(abc,1.23)")]]
    );
    assert_eq!(sqlstate_of(&conn, "SELECT '(abcd,1)'::sized"), "22001");
}

#[turso_macros::test(mvcc)]
fn a_type_with_too_many_fields_is_refused_before_it_is_written(db: TempDatabase) {
    let conn = db.connect_postgres();
    let empty = rows_of_catalogs(&conn);
    for count in [1601, 40_000] {
        let fields: Vec<String> = (1..=count).map(|number| format!("f{number} int")).collect();
        let sql = format!("CREATE TYPE wide AS ({})", fields.join(", "));
        assert_eq!(sqlstate_of(&conn, &sql), "54011");
    }
    assert_eq!(rows_of_catalogs(&conn), empty);
}

#[turso_macros::test(mvcc)]
fn drop_role_names_a_composite_type_that_the_role_owns_as_a_type(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE ROLE cty_owner").unwrap();
    conn.execute("GRANT CREATE ON SCHEMA public TO cty_owner")
        .unwrap();
    conn.execute("CREATE SCHEMA other").unwrap();
    conn.execute("GRANT USAGE, CREATE ON SCHEMA other TO cty_owner")
        .unwrap();
    conn.execute("SET ROLE cty_owner").unwrap();
    conn.execute("CREATE TYPE pt AS (a int)").unwrap();
    conn.execute("CREATE TYPE other.ot AS (a int)").unwrap();
    conn.execute("RESET ROLE").unwrap();
    conn.execute("REVOKE CREATE ON SCHEMA public FROM cty_owner")
        .unwrap();
    conn.execute("REVOKE USAGE, CREATE ON SCHEMA other FROM cty_owner")
        .unwrap();

    let error = match conn.prepare("DROP ROLE cty_owner") {
        Ok(mut stmt) => stmt.run_collect_rows().expect_err("the role owns types"),
        Err(error) => error,
    };
    assert_eq!(error.sqlstate, "2BP01");
    assert_eq!(
        error.detail.as_deref(),
        Some("owner of type pt\nowner of type other.ot")
    );
}
