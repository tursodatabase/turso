//! Functions that users define with `CREATE FUNCTION ... LANGUAGE sql`,
//! where the behavior depends on more than one connection, on the database
//! file, or on what tursopg does not support. The SQL behavior that
//! PostgreSQL shares is in `create-function.sqltest`.

use crate::common::TempDatabase;
use turso_core::{Numeric, Value};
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

/// A statement that changes no object of the catalog takes no write lock and does not change the
/// schema cookie, so it completes next to an open transaction of another connection, and this
/// transaction can commit.
#[test]
fn a_statement_that_changes_no_object_lets_another_connection_commit() {
    let db = TempDatabase::builder().build();
    let writer = db.connect_postgres();
    let other = db.connect_postgres();
    writer.execute("CREATE TABLE t (a int)").unwrap();
    writer.execute("CREATE TYPE mood AS ENUM ('ok')").unwrap();

    for change in ["INSERT INTO t VALUES (1)", "CREATE TABLE u (a int)"] {
        writer.execute("BEGIN").unwrap();
        writer.execute(change).unwrap();
        for sql in [
            "DROP FUNCTION IF EXISTS missing()",
            "DROP TYPE IF EXISTS missing",
            "DROP DOMAIN IF EXISTS missing",
            "ALTER TYPE mood ADD VALUE IF NOT EXISTS 'ok'",
            "DROP EXTENSION IF EXISTS missing",
            "CREATE EXTENSION IF NOT EXISTS plpgsql",
            "DROP TRIGGER IF EXISTS missing ON t",
        ] {
            other
                .execute(sql)
                .unwrap_or_else(|error| panic!("{sql} next to {change}: {error}"));
        }
        writer.execute("COMMIT").unwrap();
    }

    assert_eq!(query(&other, "SELECT a FROM t"), [[Value::from_i64(1)]]);
    assert_eq!(
        query(&other, "SELECT count(*) FROM u"),
        [[Value::from_i64(0)]]
    );
}

/// The first statement of the block that changes or reads something starts the snapshot. So the
/// block sees what another connection committed before that statement.
#[test]
fn a_statement_that_changes_no_object_starts_no_snapshot_in_a_block() {
    for no_change in [
        "DROP FUNCTION IF EXISTS missing()",
        "DROP TYPE IF EXISTS missing",
        "DROP DOMAIN IF EXISTS missing",
        "DROP EXTENSION IF EXISTS missing",
        "CREATE EXTENSION IF NOT EXISTS plpgsql",
        "DROP TRIGGER IF EXISTS missing ON t",
    ] {
        for change in ["INSERT INTO t VALUES (1)", "CREATE TABLE u (a int)"] {
            let db = TempDatabase::builder().build();
            let conn = db.connect_postgres();
            let other = db.connect_postgres();
            other.execute("CREATE TABLE t (a int)").unwrap();

            conn.execute("BEGIN").unwrap();
            conn.execute(no_change).unwrap();
            other.execute(change).unwrap();
            for sql in [
                "CREATE TYPE mood AS ENUM ('ok')",
                "INSERT INTO t VALUES (2)",
                "COMMIT",
            ] {
                conn.execute(sql).unwrap_or_else(|error| {
                    panic!("{sql} after {no_change} and {change}: {error}")
                });
            }

            assert_eq!(
                query(&conn, "SELECT count(*) FROM pg_type WHERE typname = 'mood'"),
                [[Value::from_i64(1)]]
            );
        }
    }
}

#[test]
fn the_columns_of_a_function_in_pg_proc_survive_a_reopen() {
    let columns = "SELECT proname, proowner = 10, prolang, procost, proleakproof, proisstrict, \
                   provolatile, proparallel, pronargs, prorettype, proargtypes::text, \
                   proargnames::text, prosrc FROM pg_proc WHERE proname IN ('named', 'plain') \
                   ORDER BY proname";
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute(
        "CREATE FUNCTION named(\"a b\" int, \"c,d\" int, e int, int) RETURNS int LANGUAGE sql \
         STABLE PARALLEL SAFE COST 7 AS 'SELECT \"a b\" + \"c,d\" + e + $4'",
    )
    .unwrap();
    conn.execute(
        "CREATE FUNCTION plain(int, text) RETURNS text LANGUAGE sql IMMUTABLE LEAKPROOF AS \
         $$ SELECT $2 || $1::text $$",
    )
    .unwrap();
    let before = query(&conn, columns);
    assert_eq!(before.len(), 2);
    assert_eq!(
        before[0][12],
        Value::build_text("SELECT \"a b\" + \"c,d\" + e + $4")
    );
    assert_eq!(before[0][11], Value::build_text("{\"a b\",\"c,d\",e,\"\"}"));
    assert_eq!(before[1][11], Value::Null);
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(query(&conn, columns), before);
    assert_eq!(
        query(&conn, "SELECT named(1, 2, 3, 4), plain(5, 'x')"),
        [[Value::from_i64(10), Value::build_text("x5")]]
    );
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
    conn.execute("INSERT INTO t VALUES (7)").unwrap();
    let oid = query(&conn, "SELECT oid FROM pg_proc WHERE proname = 'label'");
    // The schema, table, array type, row type, the NOT NULL constraint of the column, the
    // primary key index and its constraint took the first seven oids.
    assert_eq!(oid, [[Value::from_i64(16391)]]);
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(
        query(&conn, "SELECT app.label(id, 'row') AS label FROM t"),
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
        [[Value::from_i64(16392)]]
    );
}

/// pg_proc keeps type oids, so a parameter of a user type in another schema keeps its type
/// after a reopen with another search path. PostgreSQL 18.7 gives true, false.
#[test]
fn a_function_keeps_the_type_of_a_user_of_its_parameter_after_a_reopen() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE SCHEMA s").unwrap();
    conn.execute("CREATE TYPE s.color AS ENUM ('red', 'blue')")
        .unwrap();
    conn.execute("SET search_path = s, public").unwrap();
    conn.execute(
        "CREATE FUNCTION public.is_red(color) RETURNS bool LANGUAGE sql \
         AS $$ SELECT $1 = 'red' $$",
    )
    .unwrap();
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    conn.execute("CREATE TYPE color AS ENUM ('blue')").unwrap();
    assert_eq!(
        query(&conn, "SELECT is_red('red')::text, is_red('blue')::text"),
        [[Value::build_text("true"), Value::build_text("false")]]
    );
}

#[test]
fn a_database_without_the_stored_pg_proc_table_gets_it_when_opened() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE t (id int PRIMARY KEY)").unwrap();
    drop(conn);
    db.connect_limbo()
        .prepare_engine_schema_statement("DROP TABLE pg_proc")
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

/// A call finds a function by the name and the number of parameters of
/// its row, and the engine inlines the body in `prosrc`. A row with a
/// wrong number of parameters or a body that does not read is corrupt:
/// opening the database fails with XX001.
#[test]
fn a_function_row_that_cannot_be_read_is_corrupt() {
    for (damage, message) in [
        ("SET pronargs = 1", "pg_proc has an invalid row"),
        (
            "SET prosrc = 'SELECT FROM'",
            "the stored body of a function cannot be read",
        ),
    ] {
        let db = TempDatabase::builder().build();
        let conn = db.connect_postgres();
        conn.execute(
            "CREATE FUNCTION add(a int, b int) RETURNS int LANGUAGE sql AS 'SELECT a + b'",
        )
        .unwrap();
        drop(conn);
        db.connect_limbo()
            .prepare_engine_schema_statement(&format!(
                "UPDATE pg_proc {damage} WHERE proname = 'add'"
            ))
            .unwrap()
            .run_ignore_rows()
            .unwrap();

        let error = reopen_error(db);
        assert_eq!(error.sqlstate, "XX001", "{damage}: {error}");
        assert!(error.to_string().contains(message), "{damage}: {error}");
    }
}

/// CREATE FUNCTION refuses a PL/pgSQL function that is not a trigger
/// function. Thus, only a damaged database can contain this type of
/// function. The test makes a damaged database. First, the test creates an
/// SQL function that returns int. Then the test gives its row in `pg_proc`
/// the language plpgsql. Opening the database again fails with XX001.
#[test]
fn a_function_row_in_plpgsql_that_is_not_a_trigger_function_is_corrupt() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE FUNCTION answer() RETURNS int LANGUAGE sql AS 'SELECT 42'")
        .unwrap();
    let language = query(
        &conn,
        "SELECT oid FROM pg_language WHERE lanname = 'plpgsql'",
    );
    let Value::Numeric(Numeric::Integer(language)) = language[0][0] else {
        panic!("the oid of a language is an integer");
    };
    drop(conn);
    db.connect_limbo()
        .prepare_engine_schema_statement(&format!(
            "UPDATE pg_proc SET prolang = {language} WHERE proname = 'answer'"
        ))
        .unwrap()
        .run_ignore_rows()
        .unwrap();

    let error = reopen_error(db);
    assert_eq!(error.sqlstate, "XX001", "{error}");
    assert!(error.to_string().contains("is in PL/pgSQL"), "{error}");
}

/// CREATE FUNCTION refuses a trigger function whose body tursopg cannot
/// run, so only a damaged database contains one. The test makes a damaged
/// database: it replaces the body of a trigger function in `pg_proc` with a
/// body that has PERFORM.
/// Opening the database again fails with XX001.
#[test]
fn a_trigger_function_row_with_a_body_that_tursopg_cannot_run_is_corrupt() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute(
        "CREATE FUNCTION keep_row() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
    )
    .unwrap();
    drop(conn);
    db.connect_limbo()
        .prepare_engine_schema_statement(
            "UPDATE pg_proc SET prosrc = 'BEGIN PERFORM 1; RETURN NEW; END'",
        )
        .unwrap()
        .run_ignore_rows()
        .unwrap();

    let error = reopen_error(db);
    assert_eq!(error.sqlstate, "XX001", "{error}");
    assert!(
        error
            .to_string()
            .contains("the stored body of a function cannot be read"),
        "{error}"
    );
}

#[test]
fn a_trigger_function_in_plpgsql_keeps_its_language_after_a_reopen() {
    let row = "SELECT p.proname, l.lanname, p.prorettype::regtype::text, p.pronargs, p.prosrc \
               FROM pg_proc p JOIN pg_language l ON l.oid = p.prolang \
               WHERE p.proname = 'keep_row'";
    let call = "SELECT keep_row()";
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute(
        "CREATE FUNCTION keep_row() RETURNS trigger LANGUAGE plpgsql AS \
         'BEGIN RETURN NEW; END'",
    )
    .unwrap();
    let before = query(&conn, row);
    assert_eq!(
        before,
        [[
            Value::build_text("keep_row"),
            Value::build_text("plpgsql"),
            Value::build_text("trigger"),
            Value::from_i64(0),
            Value::build_text("BEGIN RETURN NEW; END"),
        ]]
    );
    let refusal = sqlstate_of(&conn, call);
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(query(&conn, row), before);
    assert_eq!(sqlstate_of(&conn, call), refusal);
}

/// PL/pgSQL gives the outermost block of a function the name of the function, so the body can name
/// NEW with it. The function must compile under the same name when the schema loads it.
#[test]
fn a_trigger_function_whose_body_uses_its_name_loads_again_after_a_reopen() {
    // The body names the function without its schema.
    for (name, name_in_body) in [
        ("keep_row", "keep_row"),
        (r#""keep ""row""#, r#""keep ""row""#),
        ("public.keep_row", "keep_row"),
    ] {
        let db = TempDatabase::builder().build();
        let conn = db.connect_postgres();
        for sql in [
            "CREATE TABLE t (a int)",
            &format!(
                "CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql \
                 AS $$ BEGIN RETURN {name_in_body}.new; END $$"
            ),
            &format!(
                "CREATE TRIGGER t_keep BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION {name}()"
            ),
            "INSERT INTO t VALUES (1)",
        ] {
            conn.execute(sql).unwrap();
        }
        drop(conn);

        let db = db.reopen();
        let conn = db.connect_postgres();
        conn.execute("INSERT INTO t VALUES (2)").unwrap();
        assert_eq!(
            query(&conn, "SELECT a FROM t ORDER BY a"),
            [[Value::from_i64(1)], [Value::from_i64(2)]],
            "{name}"
        );
    }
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
        "CREATE PROCEDURE p() LANGUAGE sql AS 'SELECT 1'",
        "CREATE FUNCTION \"F\"() RETURNS int LANGUAGE sql AS 'SELECT 1'",
        "CREATE FUNCTION \"f.g\"() RETURNS int LANGUAGE sql AS 'SELECT 1'",
    ] {
        assert_eq!(sqlstate_of(&conn, sql), "0A000", "{sql}");
    }
    // pg_proc has built-in SQL functions too. A user function has an oid from 16384 up.
    assert_eq!(
        query(
            &conn,
            "SELECT count(*) FROM pg_proc WHERE prolang = 14 AND oid >= 16384"
        ),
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

    // A polymorphic parameter, and an overload of a built-in name, work as in PostgreSQL 18.7.
    for sql in [
        "CREATE FUNCTION g(a anyelement) RETURNS int LANGUAGE sql AS 'SELECT 1'",
        "CREATE FUNCTION hex(a int) RETURNS text LANGUAGE sql AS 'SELECT ''h'''",
        "CREATE FUNCTION abs(a int, b int) RETURNS int LANGUAGE sql AS 'SELECT a + b'",
    ] {
        conn.execute(sql).unwrap();
    }
    assert_eq!(
        query(
            &conn,
            "SELECT g(2), g('x'::text), hex(5), abs(1, 2), abs(-4)"
        ),
        [[
            Value::from_i64(1),
            Value::from_i64(1),
            Value::build_text("h"),
            Value::from_i64(3),
            Value::from_i64(4)
        ]]
    );
}

#[test]
fn a_call_stands_for_an_expression_of_a_limited_depth() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    // Each function calls the one before it, so the expression that a call
    // of it stands for is nested deeper than for the one before.
    conn.execute("CREATE FUNCTION g0(x int) RETURNS int LANGUAGE sql AS 'SELECT x'")
        .unwrap();
    let create = |i: usize| {
        format!(
            "CREATE FUNCTION g{i}(x int) RETURNS int LANGUAGE sql AS 'SELECT g{}(x) + 1'",
            i - 1
        )
    };
    for i in 1..12 {
        conn.execute(create(i)).unwrap();
    }
    assert_eq!(query(&conn, "SELECT g11(1)"), [[Value::from_i64(12)]]);
    // A call in an argument is part of the expression too. PostgreSQL 18.7 gives these values.
    assert_eq!(query(&conn, "SELECT g11(g11(1))"), [[Value::from_i64(23)]]);
    assert_eq!(
        query(&conn, "SELECT g3(g3(g3(g3(1))))"),
        [[Value::from_i64(13)]]
    );
    assert_eq!(
        query(&conn, "SELECT g3(g3(g3(1)))"),
        [[Value::from_i64(10)]]
    );
    // CREATE FUNCTION does not compile calls, so each function is created. A call that expands
    // too deep is refused. PostgreSQL has no such limit.
    for i in 12..100 {
        conn.execute(create(i)).unwrap();
    }
    let refused = (12..100)
        .map(|i| format!("SELECT g{i}(1)"))
        .find(|call| {
            conn.prepare(call)
                .and_then(|mut stmt| stmt.run_collect_rows())
                .is_err()
        })
        .expect("a call that stands for too deep an expression");
    assert_eq!(sqlstate_of(&conn, &refused), "0A000", "{refused}");
}

/// Inlining copies an argument for each time that a body reads its
/// parameter, and a body that makes two calls stands for both. tursopg
/// refuses a call that adds more than 10,000 expressions to its statement,
/// which would take seconds to compile.
#[test]
fn a_call_stands_for_a_limited_number_of_expressions() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    let message_of = |sql: &str| match conn.prepare(sql) {
        Ok(mut stmt) => stmt.run_collect_rows().expect_err(sql).to_string(),
        Err(error) => error.to_string(),
    };

    // The body reads x 100 times, so a call has 100 copies of its argument,
    // and a call of a call has 10,000. concat is stable, and a body more volatile than its
    // function is not inlined.
    let parameters = vec!["x"; 100].join(", ");
    conn.execute(format!(
        "CREATE FUNCTION many(x text) RETURNS text LANGUAGE sql STABLE \
         AS 'SELECT concat({parameters})'"
    ))
    .unwrap();
    let argument = format!("concat({})", vec!["'a'"; 50].join(", "));
    assert_eq!(
        query(&conn, &format!("SELECT length(many({argument}))")),
        [[Value::from_i64(5000)]]
    );
    let nested = format!("SELECT length(many(many({argument})))");
    assert_eq!(sqlstate_of(&conn, &nested), "0A000");
    assert!(
        message_of(&nested).contains("more than 10000 expressions"),
        "{}",
        message_of(&nested)
    );

    // Each function calls the one before it twice, so each one stands for
    // twice as many expressions.
    conn.execute("CREATE FUNCTION d0(x int) RETURNS int LANGUAGE sql AS 'SELECT x'")
        .unwrap();
    for i in 1..=8 {
        conn.execute(format!(
            "CREATE FUNCTION d{i}(x int) RETURNS int LANGUAGE sql AS 'SELECT d{0}(x) + d{0}(x)'",
            i - 1
        ))
        .unwrap();
    }
    assert_eq!(query(&conn, "SELECT d8(1)"), [[Value::from_i64(256)]]);
    // CREATE FUNCTION does not compile calls. A call that expands too far is refused.
    for i in 9..16 {
        conn.execute(format!(
            "CREATE FUNCTION d{i}(x int) RETURNS int LANGUAGE sql AS 'SELECT d{0}(x) + d{0}(x)'",
            i - 1
        ))
        .unwrap();
    }
    let refused = (9..16)
        .map(|i| format!("SELECT d{i}(1)"))
        .find(|call| {
            conn.prepare(call)
                .and_then(|mut stmt| stmt.run_collect_rows())
                .is_err()
        })
        .expect("a call that stands for too many expressions");
    assert_eq!(sqlstate_of(&conn, &refused), "0A000", "{refused}");
    assert!(
        message_of(&refused).contains("more than 10000 expressions"),
        "{}",
        message_of(&refused)
    );
}

/// A call whose argument is a call keeps the argument one time, so the size of `f(f(...))`
/// grows by the same amount for each level. When the call and the body each kept a copy of
/// the argument, the size doubled for each level, and 22 levels took 6 GB of memory.
#[test]
fn nested_calls_keep_each_argument_one_time() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE FUNCTION f(x int) RETURNS int LANGUAGE sql AS 'SELECT x + 1'")
        .unwrap();
    let nested = |levels: usize| format!("{}1{}", "f(".repeat(levels), ")".repeat(levels));

    // A DEFAULT keeps the calls in the form that a printer reads, before the bodies are put in
    // place of the calls. With a doubled argument, 12 levels have more than 4096 expressions.
    // This check stops the test before the 30 levels below can take all the memory.
    conn.execute(format!("CREATE TABLE t (v int DEFAULT {})", nested(12)))
        .unwrap();
    let schema = conn.inner().current_schema();
    let public = schema.namespace_named("public").unwrap();
    let table = schema.get_table(public, "t").unwrap();
    let column = &table.columns()[0];
    let analyzed = conn
        .inner()
        .analyze_stored_expression(
            &schema,
            public,
            turso_core::AnalyzedExpression::Default(column),
            column.default.as_deref().unwrap(),
        )
        .unwrap();
    let size = expressions_with_both_halves_of_calls(&analyzed);
    assert!(size <= 12 * 8, "12 levels of calls hold {size} expressions");

    // PostgreSQL 18.7 gives the same values.
    assert_eq!(
        query(&conn, &format!("SELECT {}", nested(30))),
        [[Value::from_i64(31)]]
    );
    conn.execute("INSERT INTO t DEFAULT VALUES").unwrap();
    assert_eq!(query(&conn, "SELECT v FROM t"), [[Value::from_i64(13)]]);
}

/// The number of expressions in `expr`. A call of an SQL function that is not inlined counts its
/// call and its body.
fn expressions_with_both_halves_of_calls(expr: &turso_core::ast::Expr) -> usize {
    use turso_core::ast::{Expr, Typed};
    let mut size = 0;
    turso_core::walk_expr(expr, &mut |node: &Expr| {
        size += 1;
        if let Expr::Typed(typed) = node {
            if let Typed::InlinableCall { call, body } = &**typed {
                size += expressions_with_both_halves_of_calls(call)
                    + expressions_with_both_halves_of_calls(body);
                return Ok(turso_core::WalkControl::SkipChildren);
            }
        }
        Ok(turso_core::WalkControl::Continue)
    })
    .unwrap();
    size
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
    ] {
        assert_eq!(sqlstate_of(&conn, sql), "0A000", "{sql}");
    }
    // A scalar subquery is stable: it gives one value for the statement.
    assert_eq!(
        query(&conn, "SELECT double((SELECT 1.5))"),
        [[Value::from_f64(3.0)]]
    );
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
    ] {
        conn.execute(sql).unwrap();
    }
    let of_dep = "default value for column v of table d depends on function dep(integer)\n\
                  constraint d_w_check on table d depends on function dep(integer)";
    let error = conn.execute("DROP FUNCTION dep(int)").unwrap_err();
    assert_eq!(error.sqlstate.to_string(), "2BP01");
    assert_eq!(error.detail.as_deref(), Some(of_dep));
    // A DROP of several functions names the objects of each, those of the
    // last function first.
    let error = conn.execute("DROP FUNCTION dep(int), other()").unwrap_err();
    assert_eq!(error.sqlstate.to_string(), "2BP01");
    assert_eq!(
        error.detail,
        Some(format!(
            "default value for column x of table d depends on function other()\n{of_dep}"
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
    // PostgreSQL also refuses a statement that changes nothing.
    conn.execute("BEGIN READ ONLY").unwrap();
    assert_eq!(
        sqlstate_of(&conn, "DROP FUNCTION IF EXISTS missing()"),
        "25006"
    );
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(query(&conn, "SELECT answer()"), [[Value::from_i64(42)]]);
}

/// The HINT of CREATE OR REPLACE FUNCTION names the function so that the
/// DROP FUNCTION statement that it suggests finds the function: with the
/// schema when the function is not on the search path. A .sqltest file
/// cannot read a HINT.
#[test]
fn the_hint_to_drop_a_function_names_a_schema_that_is_not_on_the_search_path() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE SCHEMA app").unwrap();
    for name in ["app.f", "f"] {
        conn.execute(format!(
            "CREATE FUNCTION {name}(x int) RETURNS int LANGUAGE sql AS 'SELECT x'"
        ))
        .unwrap();
        let hint = format!("Use DROP FUNCTION {name}(integer) first.");

        let error = conn
            .execute(format!(
                "CREATE OR REPLACE FUNCTION {name}(y int) RETURNS int LANGUAGE sql AS 'SELECT y'"
            ))
            .unwrap_err();
        assert_eq!(error.message, "cannot change name of input parameter \"x\"");
        assert_eq!(error.hint.as_deref(), Some(hint.as_str()));

        let error = conn
            .execute(format!(
                "CREATE OR REPLACE FUNCTION {name}(x int) RETURNS text LANGUAGE sql AS 'SELECT 1'"
            ))
            .unwrap_err();
        assert_eq!(
            error.message,
            "cannot change return type of existing function"
        );
        assert_eq!(error.hint.as_deref(), Some(hint.as_str()));
    }

    // With the schema on the search path, the name alone finds the function.
    conn.execute("SET search_path = app, public").unwrap();
    conn.execute("DROP FUNCTION public.f(int)").unwrap();
    let error = conn
        .execute("CREATE OR REPLACE FUNCTION app.f(y int) RETURNS int LANGUAGE sql AS 'SELECT y'")
        .unwrap_err();
    assert_eq!(
        error.hint.as_deref(),
        Some("Use DROP FUNCTION f(integer) first.")
    );
}

/// The hint names the type of a parameter with the oid that the function keeps, so a type that is
/// not on the search path does not make the statement fail. A .sqltest file cannot read a HINT.
#[test]
fn the_hint_to_drop_a_function_names_a_parameter_type_that_is_not_on_the_search_path() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE SCHEMA app").unwrap();
    conn.execute("CREATE TYPE app.mood AS ENUM ('a', 'b')")
        .unwrap();
    conn.execute("SET search_path = app, public").unwrap();
    conn.execute("CREATE FUNCTION app.f(mood) RETURNS int LANGUAGE sql AS 'SELECT 1'")
        .unwrap();
    conn.execute("SET search_path = public").unwrap();

    let error = conn
        .execute(
            "CREATE OR REPLACE FUNCTION app.f(app.mood) RETURNS text LANGUAGE sql AS 'SELECT 1'",
        )
        .unwrap_err();
    assert_eq!(
        error.message,
        "cannot change return type of existing function"
    );
    assert_eq!(
        error.hint.as_deref(),
        Some("Use DROP FUNCTION app.f(app.mood) first.")
    );
}

/// A read-only open creates no table. In a database without the stored
/// `pg_proc` table, CREATE FUNCTION fails as a statement that writes in a
/// read-only database, as the statements of the other catalog tables do.
#[test]
fn a_read_only_database_without_the_pg_proc_table_refuses_create_function() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.inner()
        .prepare_engine_schema_statement("DROP TABLE pg_proc")
        .unwrap()
        .run_ignore_rows()
        .unwrap();
    conn.close().unwrap();
    drop(conn);
    let TempDatabase { path, io, db } = db;
    drop(db);
    let db = turso_pg::open_database_with_io(
        io,
        path.to_str().unwrap(),
        turso_core::OpenFlags::default() | turso_core::OpenFlags::ReadOnly,
        turso_core::DatabaseOpts::new().with_encryption(true),
    )
    .unwrap();
    let conn = turso_pg::PgConnection::connect(&db).unwrap();

    let error = conn
        .execute("CREATE FUNCTION answer() RETURNS int LANGUAGE sql AS 'SELECT 42'")
        .unwrap_err();
    assert_eq!(error.sqlstate, "25006", "{error}");
}

/// A CHECK constraint that calls a function of a schema checks new rows
/// after a reopen, with the type that the function returns.
#[test]
fn check_constraint_with_a_function_of_a_schema_after_a_reopen() {
    for (return_type, body, operator, good_row, bad_row) in [
        ("int", "'SELECT 7'", "<", "1", "8"),
        (
            "uuid",
            "$$ SELECT '00000000-0000-0000-0000-000000000002'::uuid $$",
            "<>",
            "'00000000-0000-0000-0000-000000000001'",
            "'00000000-0000-0000-0000-000000000002'",
        ),
    ] {
        let db = TempDatabase::builder().build();
        let conn = db.connect_postgres();
        conn.execute("CREATE SCHEMA auth").unwrap();
        conn.execute(format!(
            "CREATE FUNCTION auth.uid() RETURNS {return_type} LANGUAGE sql AS {body}"
        ))
        .unwrap();
        conn.execute(format!(
            "CREATE TABLE u (b {return_type} CHECK (b {operator} auth.uid()))"
        ))
        .unwrap();
        drop(conn);

        let db = db.reopen();
        let conn = db.connect_postgres();
        conn.execute(format!("INSERT INTO u VALUES ({good_row})"))
            .unwrap();
        let error = conn
            .execute(format!("INSERT INTO u VALUES ({bad_row})"))
            .unwrap_err();
        assert!(
            error.to_string().contains("violates check constraint"),
            "{return_type}: {error}"
        );
        assert_eq!(
            query(&conn, "SELECT count(*) FROM u"),
            [[Value::from_i64(1)]]
        );
    }
}

/// A stored call of a built-in function keeps the built-in function after a function of a user
/// with the same name and a better match for the arguments is created, also after a reopen.
/// PostgreSQL 18.7 stores the function oid and gives 0 for `b`, and the CHECK passes.
#[test]
fn a_stored_call_keeps_the_built_in_function_after_a_reopen() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute(
        "CREATE TABLE z (a int CHECK (num_nulls(a, 2, 3) = 0), b int DEFAULT num_nulls(1, 2, 3))",
    )
    .unwrap();
    conn.execute(
        "CREATE FUNCTION num_nulls(a int, b int, c int) RETURNS int LANGUAGE sql \
         AS $$ SELECT 99 $$",
    )
    .unwrap();
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    conn.execute("INSERT INTO z (a) VALUES (1)").unwrap();
    assert_eq!(
        query(&conn, "SELECT b, num_nulls(1, 2, 3) FROM z"),
        [[Value::from_i64(0), Value::from_i64(99)]]
    );
}

/// The error of the open of the file of `db` again. A test damaged a row of
/// the database, so the open fails.
fn reopen_error(db: TempDatabase) -> turso_pg::Error {
    let TempDatabase { path, io, db } = db;
    drop(db);
    turso_pg::open_database_with_io(
        io,
        path.to_str().unwrap(),
        turso_core::OpenFlags::default(),
        turso_core::DatabaseOpts::new().with_encryption(true),
    )
    .expect_err("the open of a database with a damaged function row fails")
}
