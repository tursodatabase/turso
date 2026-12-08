//! Functions that users define with `CREATE FUNCTION ... LANGUAGE sql`,
//! where the behavior depends on more than one connection, on the database
//! file, or on what tursopg does not support. The SQL behavior that
//! PostgreSQL shares is in `create-function.sqltest`.

use crate::common::TempDatabase;
use turso_core::Value;
use turso_pg::PgConnection;

fn query(conn: &PgConnection, sql: &str) -> Vec<Vec<Value>> {
    conn.prepare(sql).unwrap().run_collect_rows().unwrap()
}

fn sqlstate_of(conn: &PgConnection, sql: &str) -> String {
    let error = match conn.prepare(sql) {
        Ok(mut stmt) => stmt.run_collect_rows().expect_err(sql),
        Err(error) => error,
    };
    error.sqlstate.to_string()
}

#[test]
fn another_connection_sees_a_function_once_it_is_committed() {
    let db = TempDatabase::builder().build();
    let writer = db.connect_postgres();
    let reader = db.connect_postgres();

    writer.execute("BEGIN").unwrap();
    writer
        .execute("CREATE FUNCTION answer() RETURNS int LANGUAGE sql AS 'SELECT 42'")
        .unwrap();
    assert_eq!(query(&writer, "SELECT answer()"), [[Value::from_i64(42)]]);
    assert_eq!(sqlstate_of(&reader, "SELECT answer()"), "42883");
    writer.execute("COMMIT").unwrap();
    assert_eq!(query(&reader, "SELECT answer()"), [[Value::from_i64(42)]]);

    // A statement prepared before the function changed runs the new body.
    let mut prepared = reader.prepare("SELECT answer()").unwrap();
    writer
        .execute("CREATE OR REPLACE FUNCTION answer() RETURNS int LANGUAGE sql AS 'SELECT 43'")
        .unwrap();
    assert_eq!(
        prepared.run_collect_rows().unwrap(),
        [[Value::from_i64(43)]]
    );

    writer.execute("DROP FUNCTION answer()").unwrap();
    assert_eq!(sqlstate_of(&reader, "SELECT answer()"), "42883");
}

/// Runs on a database in the MVCC journal mode too.
#[turso_macros::test(mvcc)]
fn a_rollback_undoes_the_change_of_a_function(db: TempDatabase) {
    let conn = db.connect_postgres();
    let functions = "SELECT count(*) FROM pg_proc WHERE proname = 'answer'";

    conn.execute("BEGIN").unwrap();
    conn.execute("CREATE FUNCTION answer() RETURNS int LANGUAGE sql AS 'SELECT 42'")
        .unwrap();
    assert_eq!(query(&conn, "SELECT answer()"), [[Value::from_i64(42)]]);
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(sqlstate_of(&conn, "SELECT answer()"), "42883");
    assert_eq!(query(&conn, functions), [[Value::from_i64(0)]]);

    conn.execute("CREATE FUNCTION answer() RETURNS int LANGUAGE sql AS 'SELECT 42'")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("CREATE OR REPLACE FUNCTION answer() RETURNS int LANGUAGE sql AS 'SELECT 43'")
        .unwrap();
    assert_eq!(query(&conn, "SELECT answer()"), [[Value::from_i64(43)]]);
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(query(&conn, "SELECT answer()"), [[Value::from_i64(42)]]);

    conn.execute("BEGIN").unwrap();
    conn.execute("DROP FUNCTION answer()").unwrap();
    assert_eq!(sqlstate_of(&conn, "SELECT answer()"), "42883");
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(query(&conn, "SELECT answer()"), [[Value::from_i64(42)]]);

    conn.execute("DROP FUNCTION answer()").unwrap();
    assert_eq!(sqlstate_of(&conn, "SELECT answer()"), "42883");
    assert_eq!(query(&conn, functions), [[Value::from_i64(0)]]);
}

#[test]
fn functions_are_stored_in_the_database_file() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE SCHEMA app").unwrap();
    conn.execute("CREATE TABLE t (id int PRIMARY KEY)").unwrap();
    conn.execute(
        "CREATE FUNCTION app.label(id int, name text) RETURNS text LANGUAGE sql IMMUTABLE \
         AS $$ SELECT name || '''#''' || id::text $$",
    )
    .unwrap();
    conn.execute("CREATE VIEW labels AS SELECT app.label(id, 'row') AS label FROM t")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (7)").unwrap();
    let oid = query(&conn, "SELECT oid FROM pg_proc WHERE proname = 'label'");
    // The table and the index of its primary key took the first two oids,
    // and the view the one after the function's.
    assert_eq!(oid, [[Value::from_i64(16386)]]);
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(
        query(&conn, "SELECT label FROM labels"),
        [[Value::build_text("row'#'7")]]
    );
    assert_eq!(
        query(&conn, "SELECT oid FROM pg_proc WHERE proname = 'label'"),
        oid
    );
    // The oid of a function is not given to a relation made later.
    conn.execute("CREATE TABLE u (id int)").unwrap();
    assert_eq!(
        query(&conn, "SELECT oid FROM pg_class WHERE relname = 'u'"),
        [[Value::from_i64(16388)]]
    );
}

#[test]
fn a_stored_call_keeps_the_schema_and_the_function_that_have_dots_in_their_names() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute(r#"CREATE SCHEMA "my.app""#).unwrap();
    conn.execute(
        r#"CREATE FUNCTION "my.app"."add.one"(a int) RETURNS int LANGUAGE sql AS 'SELECT a + 1'"#,
    )
    .unwrap();
    conn.execute(
        r#"CREATE FUNCTION "add.one"(a int) RETURNS int LANGUAGE sql AS 'SELECT a + 100'"#,
    )
    .unwrap();
    // The view names the schema. The default and the CHECK constraint name
    // none, so tursopg stores the schema that the search path finds now.
    conn.execute(
        r#"CREATE TABLE t (
            id int PRIMARY KEY,
            n int DEFAULT "add.one"(1) CHECK ("add.one"(n) > 100)
        )"#,
    )
    .unwrap();
    conn.execute(r#"CREATE VIEW v AS SELECT "my.app"."add.one"(id) AS next FROM t"#)
        .unwrap();
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    conn.execute(r#"SET search_path = "my.app""#).unwrap();
    conn.execute("INSERT INTO public.t (id) VALUES (7)")
        .unwrap();
    assert_eq!(
        query(&conn, "SELECT n, next FROM public.t, public.v"),
        [[Value::from_i64(101), Value::from_i64(8)]]
    );
    // The CHECK constraint still calls the function of public.
    assert_eq!(
        sqlstate_of(&conn, "INSERT INTO public.t VALUES (8, 0)"),
        "23514"
    );
    assert_eq!(
        query(&conn, "SELECT pg_get_expr(adbin, adrelid) FROM pg_attrdef"),
        [[Value::build_text(r#"public."add.one"(1)"#)]]
    );
    assert_eq!(
        sqlstate_of(&conn, r#"DROP FUNCTION public."add.one"(int)"#),
        "2BP01"
    );
    assert_eq!(
        sqlstate_of(&conn, r#"DROP FUNCTION "add.one"(int)"#),
        "2BP01"
    );
}

#[test]
fn a_database_made_before_functions_gets_the_functions_table_when_opened() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE t (id int PRIMARY KEY)").unwrap();
    drop(conn);
    db.connect_limbo()
        .prepare_engine_schema_statement("DROP TABLE __turso_internal_functions")
        .unwrap()
        .run_ignore_rows()
        .unwrap();

    let db = db.reopen();
    let conn = db.connect_postgres();
    conn.execute("CREATE FUNCTION answer() RETURNS int LANGUAGE sql AS 'SELECT 42'")
        .unwrap();
    assert_eq!(
        query(&conn, "SELECT answer() FROM t UNION ALL SELECT answer()"),
        [[Value::from_i64(42)]]
    );
}

#[test]
fn what_tursopg_cannot_define_is_refused_as_not_supported() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE t (id int PRIMARY KEY)").unwrap();
    for sql in [
        "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS 'BEGIN RETURN 1; END'",
        "CREATE FUNCTION f() RETURNS int LANGUAGE sql RETURN 1",
        "CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; END",
        "CREATE FUNCTION f() RETURNS SETOF int LANGUAGE sql AS 'SELECT 1'",
        "CREATE FUNCTION f() RETURNS void LANGUAGE sql AS 'SELECT 1'",
        "CREATE FUNCTION f() RETURNS TABLE (a int) LANGUAGE sql AS 'SELECT 1'",
        "CREATE FUNCTION f(OUT a int) LANGUAGE sql AS 'SELECT 1'",
        "CREATE FUNCTION f(VARIADIC a int[]) RETURNS int LANGUAGE sql AS 'SELECT 1'",
        "CREATE FUNCTION f(a int DEFAULT 1) RETURNS int LANGUAGE sql AS 'SELECT a'",
        "CREATE FUNCTION f(a anyelement) RETURNS int LANGUAGE sql AS 'SELECT 1'",
        "CREATE FUNCTION f(a int) RETURNS int LANGUAGE sql STRICT AS 'SELECT a'",
        "CREATE FUNCTION f() RETURNS int LANGUAGE sql SECURITY DEFINER AS 'SELECT 1'",
        "CREATE FUNCTION f() RETURNS int LANGUAGE sql SET search_path = public AS 'SELECT 1'",
        "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT id FROM t'",
        "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1, 2'",
        "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1; SELECT 2'",
        "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'INSERT INTO t VALUES (1) RETURNING id'",
        "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT count(*)'",
        "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT max(1)'",
        "CREATE FUNCTION f(a int) RETURNS int LANGUAGE sql AS 'SELECT (SELECT a)'",
        "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT f()'",
        "CREATE PROCEDURE p() LANGUAGE sql AS 'SELECT 1'",
        "CREATE FUNCTION \"F\"() RETURNS int LANGUAGE sql AS 'SELECT 1'",
        "CREATE FUNCTION hex(a int) RETURNS text LANGUAGE sql AS 'SELECT ''h'''",
        "CREATE FUNCTION abs(a int, b int) RETURNS int LANGUAGE sql AS 'SELECT a + b'",
        "CREATE FUNCTION current_setting(a text) RETURNS text LANGUAGE sql AS 'SELECT a'",
    ] {
        assert_eq!(sqlstate_of(&conn, sql), "0A000", "{sql}");
    }
    assert_eq!(
        query(&conn, "SELECT count(*) FROM pg_proc WHERE prolang = 14"),
        [[Value::from_i64(0)]]
    );

    // A function with the same name and number of arguments as another but
    // with other argument types would be a second function in PostgreSQL.
    conn.execute("CREATE FUNCTION f(a int) RETURNS int LANGUAGE sql AS 'SELECT a'")
        .unwrap();
    for sql in [
        "CREATE FUNCTION f(a text) RETURNS int LANGUAGE sql AS 'SELECT 1'",
        "CREATE OR REPLACE FUNCTION f(a text) RETURNS int LANGUAGE sql AS 'SELECT 1'",
    ] {
        assert_eq!(sqlstate_of(&conn, sql), "0A000", "{sql}");
    }
    assert_eq!(query(&conn, "SELECT f(5)"), [[Value::from_i64(5)]]);
}

#[test]
fn a_call_stands_for_an_expression_of_a_limited_depth() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    // Each function calls the one before it, so the expression that a call
    // of it stands for is nested deeper than for the one before.
    conn.execute("CREATE FUNCTION g0(x int) RETURNS int LANGUAGE sql AS 'SELECT x'")
        .unwrap();
    for i in 1..33 {
        conn.execute(format!(
            "CREATE FUNCTION g{i}(x int) RETURNS int LANGUAGE sql AS 'SELECT g{}(x) + 1'",
            i - 1
        ))
        .unwrap();
    }
    assert_eq!(query(&conn, "SELECT g31(1)"), [[Value::from_i64(32)]]);
    assert_eq!(sqlstate_of(&conn, "SELECT g32(1)"), "0A000");
    // A call in an argument is a part of the expression too.
    assert_eq!(sqlstate_of(&conn, "SELECT g31(g31(g31(g31(1))))"), "0A000");
    assert_eq!(
        query(&conn, "SELECT g3(g3(g3(g3(1))))"),
        [[Value::from_i64(13)]]
    );
}

#[test]
fn a_call_stands_for_a_limited_number_of_calls() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    // Each function calls the one before it twice, so each one stands for
    // twice as many calls: d8 for 511 and d9 for 1023.
    conn.execute("CREATE FUNCTION d0(x int) RETURNS int LANGUAGE sql AS 'SELECT x'")
        .unwrap();
    for i in 1..10 {
        conn.execute(format!(
            "CREATE FUNCTION d{i}(x int) RETURNS int LANGUAGE sql AS 'SELECT d{0}(x) + d{0}(x)'",
            i - 1
        ))
        .unwrap();
    }
    assert_eq!(query(&conn, "SELECT d8(1)"), [[Value::from_i64(256)]]);
    assert_eq!(sqlstate_of(&conn, "SELECT d9(1)"), "0A000");
    // CREATE FUNCTION compiles the body, which calls d9.
    assert_eq!(
        sqlstate_of(
            &conn,
            "CREATE FUNCTION d10(x int) RETURNS int LANGUAGE sql AS 'SELECT d9(x) + 1'"
        ),
        "0A000"
    );
}

#[test]
fn a_statement_calls_a_function_any_number_of_times() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE FUNCTION seven() RETURNS int LANGUAGE sql AS 'SELECT 7'")
        .unwrap();
    conn.execute("CREATE TABLE t (a int)").unwrap();
    let values = vec!["(seven())"; 1001].join(", ");
    conn.execute(format!("INSERT INTO t VALUES {values}"))
        .unwrap();
    assert_eq!(
        query(&conn, "SELECT count(*), sum(a) FROM t"),
        [[Value::from_i64(1001), Value::from_i64(7007)]]
    );
}

#[test]
fn an_argument_that_changes_between_reads_is_refused_for_a_parameter_read_twice() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE FUNCTION double(x float8) RETURNS float8 LANGUAGE sql AS 'SELECT x + x'")
        .unwrap();
    conn.execute("CREATE FUNCTION once(x float8) RETURNS float8 LANGUAGE sql AS 'SELECT x + 1'")
        .unwrap();
    conn.execute(
        "CREATE FUNCTION dice() RETURNS float8 LANGUAGE sql AS 'SELECT floor(random() * 6)'",
    )
    .unwrap();
    for sql in [
        "SELECT double(random())",
        "SELECT double(extract(epoch FROM clock_timestamp()))",
        "SELECT double(sum(random())) FROM generate_series(1, 2)",
        "SELECT double(dice())",
        "SELECT double((SELECT 1.5))",
    ] {
        assert_eq!(sqlstate_of(&conn, sql), "0A000", "{sql}");
    }
    assert_eq!(
        query(&conn, "SELECT double(once(1.5)), once(random()) >= 1"),
        [[Value::from_f64(5.0), Value::from_i64(1)]]
    );
}

#[test]
fn only_a_superuser_creates_and_drops_functions() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE FUNCTION answer() RETURNS int LANGUAGE sql AS 'SELECT 42'")
        .unwrap();
    conn.execute("CREATE ROLE alice").unwrap();
    conn.execute("SET ROLE alice").unwrap();
    for sql in [
        "CREATE FUNCTION other() RETURNS int LANGUAGE sql AS 'SELECT 1'",
        "CREATE OR REPLACE FUNCTION answer() RETURNS int LANGUAGE sql AS 'SELECT 1'",
        "DROP FUNCTION answer()",
    ] {
        assert_eq!(sqlstate_of(&conn, sql), "42501", "{sql}");
    }
    // PostgreSQL looks for the function before it checks its owner.
    assert_eq!(sqlstate_of(&conn, "DROP FUNCTION nothing()"), "42883");
    // Every role may call a function, as in PostgreSQL, where PUBLIC has
    // EXECUTE on a new function.
    assert_eq!(query(&conn, "SELECT answer()"), [[Value::from_i64(42)]]);
}

#[test]
fn drop_function_names_each_object_that_calls_the_function() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for sql in [
        "CREATE FUNCTION dep(a int) RETURNS int LANGUAGE sql AS 'SELECT a + 1'",
        "CREATE FUNCTION other() RETURNS int LANGUAGE sql AS 'SELECT 1'",
        "CREATE TABLE d (v int DEFAULT dep(1), w int CHECK (dep(w) > 0), x int DEFAULT other())",
        "CREATE VIEW dv AS SELECT dep(v) FROM d",
    ] {
        conn.execute(sql).unwrap();
    }
    let of_dep = "the default of column v in table d depends on function dep(integer)\n\
                  a CHECK constraint in table d depends on function dep(integer)\n\
                  view dv depends on function dep(integer)";
    let error = conn.execute("DROP FUNCTION dep(int)").unwrap_err();
    assert_eq!(error.sqlstate.to_string(), "2BP01");
    assert_eq!(error.detail.as_deref(), Some(of_dep));
    // A DROP of several functions names the objects of each.
    let error = conn.execute("DROP FUNCTION dep(int), other()").unwrap_err();
    assert_eq!(error.sqlstate.to_string(), "2BP01");
    assert_eq!(
        error.detail,
        Some(format!(
            "{of_dep}\nthe default of column x in table d depends on function other()"
        ))
    );
}

#[test]
fn functions_cannot_change_in_a_read_only_transaction() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE FUNCTION answer() RETURNS int LANGUAGE sql AS 'SELECT 42'")
        .unwrap();
    conn.execute("BEGIN READ ONLY").unwrap();
    assert_eq!(
        sqlstate_of(
            &conn,
            "CREATE FUNCTION other() RETURNS int LANGUAGE sql AS 'SELECT 1'"
        ),
        "25006"
    );
    conn.execute("ROLLBACK").unwrap();
    conn.execute("BEGIN READ ONLY").unwrap();
    assert_eq!(sqlstate_of(&conn, "DROP FUNCTION answer()"), "25006");
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(query(&conn, "SELECT answer()"), [[Value::from_i64(42)]]);
}
