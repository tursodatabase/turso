use super::descriptions::integrity_check;
use crate::common::TempDatabase;
use turso_core::{Numeric, StepResult, Value};
use turso_pg::PgConnection;

#[turso_macros::test(mvcc)]
fn test_pg_array_subquery_rebind_and_reset(db: TempDatabase) {
    let conn = db.connect_postgres();
    let mut stmt = conn
        .prepare("SELECT ARRAY(SELECT 17 AS v UNION ALL SELECT 2 ORDER BY v LIMIT $1)")
        .unwrap();

    for (limit, expected) in [(1, "{2}"), (0, "{}"), (2, "{2,17}"), (1, "{2}")] {
        stmt.bind_at(std::num::NonZero::new(1).unwrap(), Value::from_i64(limit))
            .unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![Value::build_text(expected)]]
        );
        stmt.reset().unwrap();
    }
}

fn query_text(conn: &PgConnection, sql: &str) -> Vec<String> {
    let mut rows = conn.query(sql).unwrap().unwrap();
    let mut result = Vec::new();
    loop {
        match rows.step().unwrap() {
            StepResult::Row => {
                let row = rows.row().unwrap();
                match row.get_value(0) {
                    Value::Text(v) => result.push(v.value.to_string()),
                    Value::Null => result.push("NULL".to_string()),
                    other => panic!("expected text, got {other:?}"),
                }
            }
            StepResult::Done => break,
            _ => {}
        }
    }
    result
}

fn query_integer(conn: &PgConnection, sql: &str) -> Vec<i64> {
    let mut rows = conn.query(sql).unwrap().unwrap();
    let mut result = Vec::new();
    loop {
        match rows.step().unwrap() {
            StepResult::Row => {
                let row = rows.row().unwrap();
                match row.get_value(0) {
                    Value::Numeric(Numeric::Integer(v)) => result.push(*v),
                    other => panic!("expected integer, got {other:?}"),
                }
            }
            StepResult::Done => break,
            _ => {}
        }
    }
    result
}

#[turso_macros::test(mvcc)]
fn test_pg_set_config_shares_connection_state(db: TempDatabase) {
    let conn = db.connect_postgres();
    let other = db.connect_postgres();
    conn.execute("CREATE TABLE config_items (v INT)").unwrap();
    conn.execute("INSERT INTO config_items VALUES (17)")
        .unwrap();
    assert_eq!(
        query_text(&conn, "SELECT set_config('search_path', 'missing', false)"),
        ["missing"]
    );
    assert!(conn.prepare("SELECT v FROM config_items").is_err());
    assert_eq!(query_integer(&other, "SELECT v FROM config_items"), [17]);

    let clone = conn.clone();
    clone.execute("SET search_path TO public").unwrap();
    assert_eq!(query_integer(&conn, "SELECT v FROM config_items"), [17]);
    assert_eq!(
        conn.inner()
            .prepare("SELECT set_config('search_path', 'missing', false)")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![Value::build_text("missing")]]
    );
    assert!(clone.prepare("SELECT v FROM config_items").is_err());
    assert_eq!(query_integer(&other, "SELECT v FROM config_items"), [17]);
}

#[turso_macros::test(mvcc)]
fn test_pg_set_config_empty_and_quoted_search_paths(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE config_items (v INT)").unwrap();
    conn.execute("INSERT INTO config_items VALUES (17)")
        .unwrap();
    assert_eq!(
        query_text(
            &conn,
            "SELECT set_config('search_path', ' \"missing, public\", PUBLIC ', false)"
        ),
        [" \"missing, public\", PUBLIC "]
    );
    assert_eq!(query_integer(&conn, "SELECT v FROM config_items"), [17]);
    assert_eq!(
        query_text(
            &conn,
            "SELECT set_config('search_path', '\"public, missing\"', false)"
        ),
        ["\"public, missing\""]
    );
    assert!(conn.prepare("SELECT v FROM config_items").is_err());
    assert_eq!(
        query_text(
            &conn,
            "SELECT pg_catalog.set_config('search_path', '', false)"
        ),
        [""]
    );
    assert!(conn.prepare("SELECT v FROM config_items").is_err());
    assert_eq!(
        query_integer(&conn, "SELECT v FROM public.config_items"),
        [17]
    );
    assert_eq!(
        query_integer(&conn, "SELECT COUNT(*) FROM pg_catalog.pg_namespace"),
        [4]
    );
    assert_eq!(
        query_integer(&conn, "SELECT COUNT(*) FROM pg_namespace"),
        [4]
    );
    conn.execute("SET search_path TO public").unwrap();
    assert_eq!(query_integer(&conn, "SELECT v FROM config_items"), [17]);
}

#[turso_macros::test(mvcc)]
fn test_pg_set_config_changes_settings_only_when_executed(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE config_items (v INT)").unwrap();
    conn.execute("INSERT INTO config_items VALUES (17)")
        .unwrap();
    let mut setter = conn
        .prepare("SELECT set_config('search_path', '', false)")
        .unwrap();
    assert_eq!(query_integer(&conn, "SELECT v FROM config_items"), [17]);
    assert_eq!(
        setter.run_collect_rows().unwrap(),
        vec![vec![Value::build_text("")]]
    );
    assert!(conn.prepare("SELECT v FROM config_items").is_err());
    conn.execute("SET search_path TO public").unwrap();
    setter.reset().unwrap();
    setter.run_ignore_rows().unwrap();
    assert!(conn.prepare("SELECT v FROM config_items").is_err());
    let mut setter = conn.prepare("SET search_path TO public").unwrap();
    assert!(conn.prepare("SELECT v FROM config_items").is_err());
    setter.run_ignore_rows().unwrap();
    assert_eq!(query_integer(&conn, "SELECT v FROM config_items"), [17]);
}

#[turso_macros::test(mvcc)]
fn test_pg_set_config_validates_arguments(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE config_items (v INT)").unwrap();
    conn.execute("INSERT INTO config_items VALUES (17)")
        .unwrap();
    for (sql, message) in [
        (
            "SELECT set_config('statement_timeout', '100', false)",
            "invalid value for parameter",
        ),
        (
            "SELECT set_config(NULL, 'public', false)",
            "SET requires parameter name",
        ),
        (
            "SELECT set_config('search_path', 5, false)",
            "function set_config(unknown, integer, boolean) does not exist",
        ),
        (
            "SELECT set_config('search_path', '', 2)",
            "function set_config(unknown, unknown, integer) does not exist",
        ),
        (
            "SELECT set_config('search_path', 'public,', false)",
            "invalid value for parameter",
        ),
        (
            "SELECT set_config('search_path', '\"unclosed', false)",
            "invalid value for parameter",
        ),
        (
            "SELECT set_config('search_path', 'one two', false)",
            "invalid value for parameter",
        ),
    ] {
        let error = conn.execute(sql).unwrap_err().to_string();
        assert!(error.contains(message), "{sql}: {error}");
        assert_eq!(query_integer(&conn, "SELECT v FROM config_items"), [17]);
    }
    for sql in [
        "SELECT set_config('search_path', '')",
        "SELECT set_config('search_path', '', false, false)",
    ] {
        assert!(conn.prepare(sql).is_err(), "{sql}");
    }
    assert_eq!(
        query_text(&conn, "SELECT set_config('SEARCH_PATH', '', NULL)"),
        [""]
    );
    assert_eq!(
        query_text(&conn, "SELECT set_config('search_path', NULL, false)"),
        ["\"$user\", public"]
    );
    assert_eq!(query_integer(&conn, "SELECT v FROM config_items"), [17]);
}

#[turso_macros::test(mvcc)]
fn test_pg_current_setting_reads_connection_settings_when_executed(db: TempDatabase) {
    let conn = db.connect_postgres();
    let other = db.connect_postgres();
    let mut reader = conn
        .prepare("SELECT current_setting('search_path')")
        .unwrap();
    assert_eq!(
        reader.run_collect_rows().unwrap(),
        vec![vec![Value::build_text("\"$user\", public")]]
    );
    conn.execute("SET search_path TO public").unwrap();
    reader.reset().unwrap();
    assert_eq!(
        reader.run_collect_rows().unwrap(),
        vec![vec![Value::build_text("public")]]
    );
    assert_eq!(
        query_text(&other, "SELECT current_setting('search_path')"),
        ["\"$user\", public"]
    );
}

#[turso_macros::test(mvcc)]
fn test_pg_current_setting_reports_default_without_session_state(db: TempDatabase) {
    let conn = db.connect_limbo();
    assert_eq!(
        conn.prepare("SELECT current_setting('search_path')")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![Value::build_text("\"$user\", public")]]
    );
}

#[turso_macros::test(mvcc)]
fn test_pg_custom_parameters_belong_to_one_connection(db: TempDatabase) {
    let conn = db.connect_postgres();
    let other = db.connect_postgres();
    assert_eq!(
        query_text(&conn, "SELECT set_config('app.user_id', '42', false)"),
        ["42"]
    );
    assert_eq!(
        query_text(&conn.clone(), "SELECT current_setting('app.user_id')"),
        ["42"]
    );
    assert_eq!(
        query_text(&other, "SELECT current_setting('app.user_id', true)"),
        ["NULL"]
    );
}

#[turso_macros::test(mvcc)]
fn test_pg_local_custom_parameter_ends_with_its_statement_in_autocommit_mode(db: TempDatabase) {
    let conn = db.connect_postgres();
    assert_eq!(
        conn.prepare(
            "SELECT set_config('app.user_id', '42', true), current_setting('app.user_id')"
        )
        .unwrap()
        .run_collect_rows()
        .unwrap(),
        vec![vec![Value::build_text("42"), Value::build_text("42")]]
    );
    assert_eq!(
        query_text(&conn, "SELECT current_setting('app.user_id')"),
        [""]
    );
}

#[turso_macros::test(mvcc)]
fn test_pg_local_custom_parameter_ends_for_statements_prepared_before_the_transaction(
    db: TempDatabase,
) {
    let conn = db.connect_postgres();
    let mut setter = conn
        .prepare("SELECT set_config('app.user_id', '42', true)")
        .unwrap();
    let mut reader = conn
        .prepare("SELECT current_setting('app.user_id', true)")
        .unwrap();

    conn.execute("BEGIN").unwrap();
    setter.run_ignore_rows().unwrap();
    assert_eq!(
        reader.run_collect_rows().unwrap(),
        vec![vec![Value::build_text("42")]]
    );
    conn.execute("COMMIT").unwrap();
    reader.reset().unwrap();
    assert_eq!(
        reader.run_collect_rows().unwrap(),
        vec![vec![Value::build_text("")]]
    );

    conn.execute("BEGIN").unwrap();
    setter.reset().unwrap();
    setter.run_ignore_rows().unwrap();
    conn.execute("ROLLBACK").unwrap();
    reader.reset().unwrap();
    assert_eq!(
        reader.run_collect_rows().unwrap(),
        vec![vec![Value::build_text("")]]
    );
}

#[turso_macros::test(mvcc)]
fn test_pg_local_search_path_ends_with_the_transaction(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE config_items (v INT)").unwrap();
    conn.execute("INSERT INTO config_items VALUES (17)")
        .unwrap();
    assert_eq!(
        query_text(&conn, "SELECT set_config('search_path', 'missing', true)"),
        ["missing"]
    );
    assert_eq!(query_integer(&conn, "SELECT v FROM config_items"), [17]);

    conn.execute("BEGIN").unwrap();
    conn.execute("SET LOCAL search_path TO missing").unwrap();
    assert_eq!(
        query_text(
            &conn,
            "SELECT setting FROM pg_settings WHERE name = 'search_path'"
        ),
        ["missing"]
    );
    // The failing SELECT aborts the transaction block, so COMMIT performs a
    // rollback and the LOCAL setting ends with the transaction.
    assert!(conn.prepare("SELECT v FROM config_items").is_err());
    conn.execute("COMMIT").unwrap();
    assert_eq!(query_integer(&conn, "SELECT v FROM config_items"), [17]);
    assert_eq!(
        query_text(
            &conn,
            "SELECT setting FROM pg_settings WHERE name = 'search_path'"
        ),
        ["\"$user\", public"]
    );
}

#[turso_macros::test(mvcc)]
fn test_pg_statement_prepared_with_a_local_search_path_uses_the_search_path_after_commit(
    db: TempDatabase,
) {
    let conn = db.connect_postgres();
    conn.execute("CREATE SCHEMA other").unwrap();
    conn.execute("CREATE TABLE demo (label TEXT)").unwrap();
    conn.execute("INSERT INTO demo VALUES ('from public')")
        .unwrap();
    conn.execute("CREATE TABLE other.demo (label TEXT)")
        .unwrap();
    conn.execute("INSERT INTO other.demo VALUES ('from other')")
        .unwrap();

    conn.execute("BEGIN").unwrap();
    conn.execute("SET LOCAL search_path TO other").unwrap();
    let mut prepared_in_transaction = conn.prepare("SELECT label FROM demo").unwrap();
    assert_eq!(query_text(&conn, "SELECT label FROM demo"), ["from other"]);
    conn.execute("COMMIT").unwrap();

    assert_eq!(
        prepared_in_transaction.run_collect_rows().unwrap(),
        vec![vec![Value::build_text("from public")]]
    );
}

#[turso_macros::test(mvcc)]
fn test_pg_failed_statement_undoes_its_setting_changes(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE unique_values (v TEXT PRIMARY KEY)")
        .unwrap();
    conn.execute("INSERT INTO unique_values VALUES ('missing')")
        .unwrap();
    let failing_change =
        "INSERT INTO unique_values VALUES (set_config('search_path', 'missing', false))";
    assert!(conn.execute(failing_change).is_err());
    assert_eq!(
        query_text(&conn, "SELECT current_setting('search_path')"),
        ["\"$user\", public"]
    );

    // In an explicit transaction, a constraint violation aborts the entire
    // transaction (PostgreSQL 25P02 semantics). The set_config from the failed
    // statement is undone, and the transaction must end with ROLLBACK or COMMIT
    // before any further queries are allowed.
    conn.execute("BEGIN").unwrap();
    conn.execute("SELECT set_config('search_path', 'public', false)")
        .unwrap();
    assert!(conn.execute(failing_change).is_err()); // tx is now aborted
    conn.execute("ROLLBACK").unwrap(); // end the aborted transaction
    assert_eq!(
        query_text(&conn, "SELECT current_setting('search_path')"),
        ["\"$user\", public"] // ROLLBACK reverts session settings to pre-transaction state
    );
}

#[turso_macros::test(mvcc)]
fn test_pg_setting_change_stays_when_its_statement_is_reset_after_a_row(db: TempDatabase) {
    let conn = db.connect_postgres();
    let mut stmt = conn
        .prepare("SELECT set_config('search_path', 'public', false)")
        .unwrap();
    assert!(matches!(stmt.step().unwrap(), StepResult::Row));
    stmt.reset().unwrap();
    assert_eq!(
        query_text(&conn, "SELECT current_setting('search_path')"),
        ["public"]
    );
}

#[turso_macros::test(mvcc)]
fn test_pg_is_in_recovery_returns_temporary_true(db: TempDatabase) {
    let conn = db.connect_postgres();
    assert_eq!(
        query_text(
            &conn,
            "SELECT pg_catalog.set_config('search_path', '', false)"
        ),
        [""]
    );
    for sql in [
        "SELECT pg_catalog.pg_is_in_recovery()",
        "SELECT pg_is_in_recovery() AS recovery",
    ] {
        assert_eq!(query_integer(&conn, sql), [1]);
    }
    assert!(conn.prepare("SELECT pg_is_in_recovery(1)").is_err());

    let raw = db.connect_limbo();
    assert_eq!(
        raw.prepare("SELECT pg_is_in_recovery()")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![Value::from_i64(1)]]
    );
}

#[turso_macros::test(mvcc)]
fn test_pg_version_is_client_parseable(db: TempDatabase) {
    let conn = db.connect_postgres();

    for sql in [
        "SELECT version()",
        "SELECT pg_catalog.version()",
        "SELECT * FROM version()",
    ] {
        let out = query_text(&conn, sql);
        assert_eq!(out.len(), 1, "{sql} should return one row");
        let version = &out[0];
        // drivers like knex and TypeORM regex-parse this output as /^PostgreSQL ([\d.]+)/,
        // so the string must lead with "PostgreSQL <numeric version>".
        let rest = version
            .strip_prefix("PostgreSQL ")
            .unwrap_or_else(|| panic!("version() must start with 'PostgreSQL ': {version}"));
        let number = rest.split(' ').next().unwrap();
        assert!(
            !number.is_empty() && number.chars().all(|c| c.is_ascii_digit() || c == '.'),
            "version() must lead with a numeric version: {version}"
        );
    }
}

#[turso_macros::test(mvcc)]
fn test_pg_current_database_matches_pg_database(db: TempDatabase) {
    let conn = db.connect_postgres();

    let expected = db.path.file_stem().unwrap().to_str().unwrap().to_string();
    assert_eq!(
        query_text(&conn, "SELECT current_database()"),
        [expected.clone()]
    );
    assert_eq!(
        query_text(&conn, "SELECT * FROM current_database()"),
        [expected.clone()]
    );
    // The bare current_catalog keyword is the same function per PG docs.
    assert_eq!(
        query_text(&conn, "SELECT current_catalog"),
        [expected.clone()]
    );
    // Must agree with what the pg_database catalog reports as datname.
    assert_eq!(
        query_text(&conn, "SELECT datname FROM pg_catalog.pg_database"),
        [expected]
    );
}

#[turso_macros::test(mvcc)]
fn test_pg_current_schema_all_syntactic_forms(db: TempDatabase) {
    let conn = db.connect_postgres();

    // Function call, bare SQLValueFunction keyword,
    // function-in-FROM-position form must all resolve.
    assert_eq!(query_text(&conn, "SELECT current_schema()"), ["public"]);
    assert_eq!(query_text(&conn, "SELECT current_schema"), ["public"]);
    assert_eq!(
        query_text(&conn, "SELECT * FROM current_schema()"),
        ["public"]
    );
}

#[turso_macros::test(mvcc)]
fn test_pg_derived_result_column_names(db: TempDatabase) {
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE t (a integer)",
        "CREATE TABLE s (b text)",
        "CREATE TABLE arr (c integer[])",
    ] {
        conn.execute(sql).unwrap();
    }

    // PostgreSQL names unaliased function-call and keyword columns after the
    // function, casts after the cast expression or else the target type,
    // coalesce/greatest/least/nullif after the keyword, CASE after its ELSE
    // expression or else `case`, ARRAY[] after the keyword, COLLATE and
    // subscripts after the expression they wrap, and other unaliased
    // expressions `?column?`. A scalar subquery is named after the column
    // that it gives, also when a `*` gives the column, EXISTS after the
    // keyword, and ARRAY(SELECT ...) `array`.
    for (sql, expected) in [
        ("SELECT version()", "version"),
        ("SELECT pg_catalog.version()", "version"),
        ("SELECT current_schema()", "current_schema"),
        ("SELECT current_schema", "current_schema"),
        ("SELECT current_catalog", "current_catalog"),
        ("SELECT current_user", "current_user"),
        ("SELECT session_user", "session_user"),
        ("SELECT * FROM current_schema()", "current_schema"),
        ("SELECT * FROM current_schema() AS cs", "cs"),
        ("SELECT count(*) FROM pg_catalog.pg_database", "count"),
        ("SELECT version() AS v", "v"),
        ("SELECT 1", "?column?"),
        ("SELECT * FROM (SELECT 1 + 1) AS s", "?column?"),
        ("SELECT a::int FROM t", "a"),
        ("SELECT CAST(a AS text) FROM t", "a"),
        ("SELECT t.a::bigint FROM t", "a"),
        ("SELECT a::int::text FROM t", "a"),
        ("SELECT version()::text", "version"),
        ("SELECT current_user::text", "current_user"),
        ("SELECT 1::int", "int4"),
        ("SELECT CAST(1 AS integer)", "int4"),
        ("SELECT int '5'", "int4"),
        ("SELECT '2'::varchar", "varchar"),
        ("SELECT 1::int::text", "text"),
        ("SELECT (1 + 1)::int", "int4"),
        ("SELECT * FROM (SELECT 1::bigint) AS s", "int8"),
        ("SELECT coalesce(1, 2)", "coalesce"),
        ("SELECT greatest(1, 2)", "greatest"),
        ("SELECT least(1, 2)", "least"),
        ("SELECT nullif(1, 2)", "nullif"),
        ("SELECT coalesce(1, 2)::text", "coalesce"),
        ("SELECT CASE WHEN true THEN 1 END", "case"),
        ("SELECT CASE WHEN true THEN 1 ELSE abs(1) END", "abs"),
        ("SELECT CASE WHEN true THEN 1 ELSE abs(1)::int END", "abs"),
        ("SELECT CASE WHEN true THEN 1 ELSE 1::int END", "case"),
        ("SELECT CASE WHEN true THEN 1 END::text", "text"),
        ("SELECT CASE WHEN true THEN 1 ELSE 1::int END::text", "text"),
        (
            "SELECT CASE WHEN true THEN now() ELSE now() END::text",
            "now",
        ),
        (
            "SELECT CASE WHEN true THEN 1 ELSE CASE WHEN true THEN 1 ELSE abs(1) END END",
            "abs",
        ),
        ("SELECT ARRAY[1]", "array"),
        ("SELECT (ARRAY[1])[1]", "array"),
        ("SELECT (ARRAY[1]::int[])[1]", "array"),
        ("SELECT lower('a') COLLATE \"C\"", "lower"),
        ("SELECT 'a'::text COLLATE \"C\"", "text"),
        ("SELECT 'a' COLLATE \"C\"", "?column?"),
        ("SELECT (SELECT max(a) FROM t)", "max"),
        ("SELECT (SELECT max(a) AS mx FROM t)", "mx"),
        (
            "SELECT (SELECT max(a) FROM t u WHERE u.a = t.a) FROM t",
            "max",
        ),
        ("SELECT (SELECT a FROM t UNION SELECT 1)", "a"),
        ("SELECT (SELECT max(a) FROM t)::text", "max"),
        ("SELECT (SELECT 1)", "?column?"),
        ("SELECT (SELECT 1)::text", "?column?"),
        ("SELECT (VALUES (1))", "column1"),
        ("SELECT EXISTS (SELECT 1)", "exists"),
        ("SELECT ARRAY(SELECT a FROM t)", "array"),
        ("SELECT 1 IN (SELECT a FROM t)", "?column?"),
        ("SELECT (SELECT * FROM t)", "a"),
        ("SELECT (SELECT t.* FROM t)", "a"),
        ("SELECT (SELECT * FROM t)::text", "a"),
        (
            "SELECT CASE WHEN true THEN 1 ELSE (SELECT * FROM t) END",
            "a",
        ),
        ("SELECT (SELECT * FROM s) COLLATE \"C\"", "b"),
        ("SELECT (SELECT * FROM arr)[1]", "c"),
        ("SELECT (SELECT (SELECT * FROM t))", "a"),
        ("SELECT (SELECT * FROM t UNION SELECT 1)", "a"),
        ("SELECT (SELECT * FROM t JOIN t AS u USING (a))", "a"),
        ("SELECT (SELECT * FROM (SELECT 2 AS y) AS q)", "y"),
        ("WITH w AS (SELECT 1 AS x) SELECT (SELECT * FROM w)", "x"),
        ("SELECT * FROM (SELECT (SELECT * FROM t)) AS q", "a"),
        ("INSERT INTO t VALUES (1) RETURNING (SELECT * FROM s)", "b"),
    ] {
        let stmt = conn.prepare(sql).unwrap();
        assert_eq!(stmt.get_column_name(0), expected, "{sql}");
    }
}

#[turso_macros::test(mvcc)]
fn test_pg_backend_pid_is_positive_integer(db: TempDatabase) {
    let conn = db.connect_postgres();

    let pids = query_integer(&conn, "SELECT pg_backend_pid()");
    assert_eq!(pids.len(), 1);
    assert!(pids[0] > 0, "pg_backend_pid() must be a positive pid");
}

/// `pg_get_expr` prints the expressions of an index only for the table of
/// the index. A client cannot supply a text expression as indexprs.
#[turso_macros::test(mvcc)]
fn pg_get_expr_of_an_index_needs_the_table_of_the_index(db: TempDatabase) {
    let conn = db.connect_limbo();
    for sql in [
        "CREATE TABLE t (a int, name text)",
        "CREATE TABLE u (a int)",
        "CREATE INDEX t_idx ON t (lower(name))",
        "CREATE INDEX t_name ON t (name)",
    ] {
        conn.execute(sql).unwrap();
    }
    for (sql, expected) in [
        (
            "SELECT pg_get_expr(indexprs, indrelid) FROM pg_index \
             WHERE indexrelid = 't_idx'::regclass",
            Value::build_text("lower(name)"),
        ),
        (
            "SELECT pg_get_expr(indexprs, indrelid) FROM pg_index \
             WHERE indexrelid = 't_name'::regclass",
            Value::Null,
        ),
        (
            "SELECT pg_get_expr(indexprs, 'u'::regclass) FROM pg_index \
             WHERE indexrelid = 't_idx'::regclass",
            Value::Null,
        ),
    ] {
        assert_eq!(
            conn.prepare(sql).unwrap().run_collect_rows().unwrap(),
            vec![vec![expected]],
            "{sql}"
        );
    }
    // Concatenation produces text. Only a pg_node_tree can identify
    // an expression, even if the text looks like its stored form.
    let sql = "SELECT pg_get_expr('{\"indexprs\":' || 't_idx'::regclass::oid::text || '}', 'u'::regclass)";
    let error = conn.prepare(sql).err().expect(sql);
    assert!(
        matches!(&error, turso_core::LimboError::Dialect(e) if e.code == "42883"),
        "{error}"
    );
}

#[turso_macros::test(mvcc)]
fn test_pg_native_function_signatures_and_catalogs(db: TempDatabase) {
    let conn = db.connect_limbo();
    for (sql, expected) in [
        ("SELECT quote_ident('Foo')", Value::build_text("\"Foo\"")),
        ("SELECT booleq(true, false)", Value::from_i64(0)),
        ("SELECT boolne(true, false)", Value::from_i64(1)),
        (
            "SELECT format_type(1043, NULL)",
            Value::build_text("character varying"),
        ),
        (
            "SELECT format_type(1043, 17)",
            Value::build_text("character varying(13)"),
        ),
        ("SELECT pg_get_expr('x + 7', 1)", Value::build_text("x + 7")),
        (
            "SELECT pg_get_expr('x + 7', 1, true)",
            Value::build_text("x + 7"),
        ),
        ("SELECT pg_get_expr('x + 7', NULL, true)", Value::Null),
    ] {
        assert_eq!(
            conn.prepare(sql).unwrap().run_collect_rows().unwrap(),
            vec![vec![expected]],
            "{sql}"
        );
    }
    for sql in [
        "SELECT version(1)",
        "SELECT now(1)",
        "SELECT now(1, 2)",
        "SELECT clock_timestamp(1)",
        "SELECT transaction_timestamp(1)",
        "SELECT statement_timestamp('x')",
        "SELECT quote_ident()",
        "SELECT format_type()",
        "SELECT format_type(23, -1, 0)",
        "SELECT pg_get_expr('x')",
        "SELECT pg_get_expr('x', 1, 1, 1)",
    ] {
        assert!(conn.prepare(sql).is_err(), "{sql}");
    }
    let rows = conn
        .prepare_internal(
            "SELECT name, narg, flags FROM pragma_function_list WHERE name IN \
         ('format_type', 'pg_get_constraintdef', 'quote_ident', 'now') ORDER BY name, narg",
        )
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(
        rows,
        [
            ("format_type", 1, 2048),
            ("format_type", 2, 2048),
            ("now", 0, 0),
            ("pg_get_constraintdef", 1, 0),
            ("pg_get_constraintdef", 2, 0),
            ("quote_ident", 1, 2048),
        ]
        .into_iter()
        .map(|(name, count, flags)| vec![
            Value::build_text(name),
            Value::from_i64(count),
            Value::from_i64(flags)
        ])
        .collect::<Vec<_>>()
    );
    let rows = conn
        .prepare(
            "SELECT proname, pronargs, provolatile::text FROM pg_proc WHERE proname IN \
         ('format_type', 'pg_get_constraintdef', 'quote_ident', 'now') ORDER BY proname, pronargs",
        )
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(
        rows,
        [
            ("format_type", 2, "s"),
            ("now", 0, "s"),
            ("pg_get_constraintdef", 1, "s"),
            ("pg_get_constraintdef", 2, "s"),
            ("quote_ident", 1, "i"),
        ]
        .into_iter()
        .map(|(name, count, volatility)| vec![
            Value::build_text(name),
            Value::from_i64(count),
            Value::build_text(volatility)
        ])
        .collect::<Vec<_>>()
    );
}

#[turso_macros::test(mvcc)]
fn test_pg_native_timestamps_are_registered_before_connection_wrapping(db: TempDatabase) {
    let conn = db.connect_limbo();
    for name in [
        "now",
        "clock_timestamp",
        "transaction_timestamp",
        "statement_timestamp",
    ] {
        assert!(conn.get_syms_functions().iter().any(
            |(registered, is_agg, argc, deterministic)| registered == name
                && !is_agg
                && *argc == 0
                && !deterministic
        ));
        let rows = conn
            .prepare(format!("SELECT {name}()::text"))
            .unwrap()
            .run_collect_rows()
            .unwrap();
        let Value::Text(timestamp) = &rows[0][0] else {
            panic!("expected timestamp text for {name}")
        };
        assert!(
            is_timestamp_text(timestamp.as_str()),
            "{name} returned {}",
            timestamp.as_str()
        );
    }
}

/// Whether `text` is `YYYY-MM-DD HH:MM:SS`, optionally followed by `.` and one
/// to six digits and the offset `+00`, the form PostgreSQL prints a timestamptz in.
fn is_timestamp_text(text: &str) -> bool {
    let bytes = text.strip_suffix("+00").unwrap_or(text).as_bytes();
    if bytes.len() < 19 {
        return false;
    }
    let (seconds, fraction) = bytes.split_at(19);
    let seconds_match = seconds
        .iter()
        .zip(b"0000-00-00 00:00:00")
        .all(|(byte, pattern)| match pattern {
            b'0' => byte.is_ascii_digit(),
            _ => byte == pattern,
        });
    let fraction_match = match fraction {
        [] => true,
        [b'.', digits @ ..] => {
            (1..=6).contains(&digits.len()) && digits.iter().all(u8::is_ascii_digit)
        }
        _ => false,
    };
    seconds_match && fraction_match
}

#[turso_macros::test(mvcc)]
fn test_pg_quote_functions(db: TempDatabase) {
    let conn = db.connect_postgres();

    for (input, expected) in [
        ("SELECT quote_ident('abc')", "abc"),
        ("SELECT quote_ident('a_1')", "a_1"),
        ("SELECT quote_ident('Abc')", "\"Abc\""),
        ("SELECT quote_ident('a b')", "\"a b\""),
        ("SELECT quote_ident('a\"b')", "\"a\"\"b\""),
        // Reserved keywords must be quoted, unreserved ones must not.
        ("SELECT quote_ident('select')", "\"select\""),
        ("SELECT quote_ident('table')", "\"table\""),
        ("SELECT quote_ident('commit')", "commit"),
        ("SELECT quote_ident('')", "\"\""),
    ] {
        assert_eq!(query_text(&conn, input), [expected], "{input}");
    }
}

#[turso_macros::test(mvcc)]
fn test_pg_quote_literal(db: TempDatabase) {
    let conn = db.connect_postgres();

    for (input, expected) in [
        ("SELECT quote_literal('abc')", "'abc'"),
        ("SELECT quote_literal('O''Reilly')", "'O''Reilly'"),
        ("SELECT quote_literal(42)", "'42'"),
        ("SELECT quote_literal('a\\b')", "E'a\\\\b'"),
    ] {
        assert_eq!(query_text(&conn, input), [expected], "{input}");
    }
}

#[turso_macros::test(mvcc)]
fn description_lookups_return_null_for_an_object_without_a_comment(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE t (id integer PRIMARY KEY)")
        .unwrap();

    for sql in [
        "SELECT obj_description(16384, 'pg_class')",
        "SELECT obj_description(16384)",
        "SELECT col_description(16384, 1)",
    ] {
        assert_eq!(query_text(&conn, sql), ["NULL"], "{sql}");
    }
}

#[turso_macros::test(mvcc)]
fn test_pg_builtin_settings_validate_all_entry_points(db: TempDatabase) {
    let conn = db.connect_postgres();
    for (name, accepted, canonical, rejected) in [
        ("DateStyle", "iso", "ISO, MDY", "ISO, DMY"),
        ("IntervalStyle", "postgres", "postgres", "sql_standard"),
        ("client_encoding", "unicode", "UTF8", "LATIN1"),
        ("standard_conforming_strings", "true", "on", "off"),
        ("extra_float_digits", "3", "1", "0"),
        ("statement_timeout", "0", "0", "100"),
        ("lock_timeout", "0", "0", "1"),
        ("idle_in_transaction_session_timeout", "0", "0", "1"),
        ("transaction_timeout", "0", "0", "1"),
        ("row_security", "false", "off", "on"),
        ("quote_all_identifiers", "false", "off", "on"),
        ("synchronize_seqscans", "false", "off", "on"),
        ("default_tablespace", "", "", "other"),
        ("default_tablespace", "", "", "   "),
        ("default_table_access_method", "heap", "heap", "HEAP"),
        ("DateStyle", " MDY, ISO ", "ISO, MDY", "ISO, YMD"),
        ("default_table_access_method", "heap", "heap", "other"),
        ("xmloption", "content", "content", "document"),
        ("client_min_messages", "warning", "warning", "debug"),
    ] {
        assert_eq!(query_text(&conn, &format!("SHOW {name}")), [canonical]);
        conn.execute(format!("SET {name} = '{accepted}'")).unwrap();
        assert_eq!(
            query_text(
                &conn,
                &format!("SELECT pg_catalog.set_config('{name}', '{accepted}', true)")
            ),
            [canonical]
        );
        assert_eq!(
            query_text(&conn, &format!("SELECT current_setting('{name}')")),
            [canonical]
        );
        for sql in [
            format!("SET {name} = '{rejected}'"),
            format!("SELECT set_config('{name}', '{rejected}', false)"),
        ] {
            let error = conn.execute(&sql).unwrap_err().to_string();
            assert!(
                error.contains("invalid value for parameter"),
                "{sql}: {error}"
            );
        }
        conn.execute(format!("RESET {name}")).unwrap();
        conn.execute(format!("SET {name} TO DEFAULT")).unwrap();
        assert_eq!(
            query_text(&conn, &format!("SELECT set_config('{name}', NULL, false)")),
            [canonical]
        );
    }
}

#[turso_macros::test(mvcc)]
fn test_pg_application_name_isolation_and_rollback(db: TempDatabase) {
    let conn = db.connect_postgres();
    let other = db.connect_postgres();
    let mut set = conn.prepare("SET application_name = 'prepared'").unwrap();
    assert_eq!(query_text(&conn, "SHOW application_name"), [""]);
    set.run_collect_rows().unwrap();
    assert_eq!(query_text(&conn, "SHOW application_name"), ["prepared"]);
    assert_eq!(query_text(&other, "SHOW application_name"), [""]);
    conn.execute("BEGIN").unwrap();
    conn.execute("SET application_name = 'session'").unwrap();
    conn.execute("SAVEPOINT s").unwrap();
    conn.execute("SET LOCAL application_name = 'local'")
        .unwrap();
    assert_eq!(query_text(&conn, "SHOW application_name"), ["local"]);
    conn.execute("ROLLBACK TO s").unwrap();
    assert_eq!(query_text(&conn, "SHOW application_name"), ["session"]);
    conn.execute("COMMIT").unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("RESET ALL").unwrap();
    assert_eq!(query_text(&conn, "SHOW application_name"), [""]);
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(query_text(&conn, "SHOW application_name"), ["session"]);
    conn.execute("DISCARD ALL").unwrap();
    assert_eq!(query_text(&conn, "SHOW application_name"), [""]);
    assert_eq!(
        query_text(&conn, "SELECT current_setting('unknown_builtin', true)"),
        ["NULL"]
    );
    assert!(conn
        .execute("SELECT current_setting('unknown_builtin')")
        .is_err());
}

/// Older versions stored `f(*)` on a function that is not an aggregate as a
/// call with no arguments. The core connection translates without the check
/// that rejects it, as those versions did, and the tables and views it
/// creates stay usable after the schema loads again.
#[turso_macros::test]
fn test_pg_stored_star_argument_of_scalar_function_still_loads(db: TempDatabase) {
    let raw = db.connect_limbo();
    raw.execute(
        "CREATE TABLE public.star_stored (a float CHECK (random(*) >= 0), b float DEFAULT pi(*), \
         c timestamptz DEFAULT now(*))",
    )
    .unwrap();
    raw.execute(
        "CREATE VIEW public.star_stored_view AS SELECT now(*) IS NOT NULL AS x, pi(*) > 3 AS y",
    )
    .unwrap();
    drop(raw);
    let db = db.reopen();
    let conn = db.connect_postgres();
    conn.execute("INSERT INTO star_stored (a) VALUES (1)")
        .unwrap();
    assert_eq!(
        query_integer(
            &conn,
            "SELECT count(*) FROM star_stored WHERE b > 3 AND c IS NOT NULL"
        ),
        [1]
    );
    assert_eq!(
        query_integer(&conn, "SELECT count(*) FROM star_stored_view WHERE x AND y"),
        [1]
    );
    assert!(conn.execute("SELECT pi(*)").is_err());
}

/// A Data API sends the values of a filter as parameters. `->>` compares them
/// as text, reads a text parameter as the name of a field, and reads an
/// integer parameter as the index of an array element.
#[turso_macros::test(mvcc)]
fn test_pg_jsonb_arrows_with_parameters(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE items (id int PRIMARY KEY, data jsonb)")
        .unwrap();
    conn.execute(
        r#"INSERT INTO items VALUES (1, '{"qty":10,"$.a":"x"}'), (2, '{"qty":2,"dims":{"w":20}}'), (3, '[5,6]')"#,
    )
    .unwrap();
    let param = |index| std::num::NonZero::new(index).unwrap();

    let mut stmt = conn
        .prepare("SELECT id FROM items WHERE data ->> $1 = $2")
        .unwrap();
    for (key, value, expected_id) in [("qty", "2", 2), ("qty", "10", 1), ("$.a", "x", 1)] {
        stmt.bind_at(param(1), Value::build_text(key)).unwrap();
        stmt.bind_at(param(2), Value::build_text(value)).unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![Value::from_i64(expected_id)]],
            "data ->> '{key}' = '{value}'"
        );
        stmt.reset().unwrap();
    }

    let mut stmt = conn
        .prepare("SELECT id FROM items WHERE data -> $1 ->> $2 = $3")
        .unwrap();
    stmt.bind_at(param(1), Value::build_text("dims")).unwrap();
    stmt.bind_at(param(2), Value::build_text("w")).unwrap();
    stmt.bind_at(param(3), Value::build_text("20")).unwrap();
    assert_eq!(
        stmt.run_collect_rows().unwrap(),
        vec![vec![Value::from_i64(2)]]
    );

    let mut stmt = conn
        .prepare("SELECT data ->> $1 FROM items WHERE id = 3")
        .unwrap();
    stmt.bind_at(param(1), Value::from_i64(-1)).unwrap();
    assert_eq!(
        stmt.run_collect_rows().unwrap(),
        vec![vec![Value::build_text("6")]]
    );
}

#[turso_macros::test(mvcc)]
fn test_pg_jsonb_delete_with_parameters(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE items (id int PRIMARY KEY, data jsonb)")
        .unwrap();
    conn.execute(r#"INSERT INTO items VALUES (1, '{"a":1,"b":2}'), (2, '["x","y"]')"#)
        .unwrap();
    let param = |index| std::num::NonZero::new(index).unwrap();

    // A parameter on the right of - is text, as in PostgreSQL, also when its
    // value is a number. A cast chooses another row.
    for (sql, value, expected) in [
        (
            "SELECT data - $1 FROM items WHERE id = 1",
            Value::build_text("a"),
            r#"{"b": 2}"#,
        ),
        (
            "SELECT data - $1 FROM items WHERE id = 2",
            Value::from_i64(1),
            r#"["x", "y"]"#,
        ),
        (
            "SELECT data - $1::int FROM items WHERE id = 2",
            Value::from_i64(-1),
            r#"["x"]"#,
        ),
        (
            "SELECT data - $1::text[] FROM items WHERE id = 1",
            Value::build_text("{a,b}"),
            "{}",
        ),
    ] {
        let mut stmt = conn.prepare(sql).unwrap();
        stmt.bind_at(param(1), value.clone()).unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![Value::build_text(expected)]],
            "{sql} with $1 = {value}"
        );
    }
}

/// The PostgreSQL dialect chooses the function of `-` each time a statement
/// is translated, also for the index expressions of the schema that a reopen
/// reads. An index on the result of `-` stays valid through writes and the
/// reopen.
#[turso_macros::test]
fn test_pg_jsonb_delete_in_index_expression(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE items (id int PRIMARY KEY, data jsonb)")
        .unwrap();
    conn.execute("CREATE INDEX items_rest ON items ((data - 'a'))")
        .unwrap();
    conn.execute(r#"INSERT INTO items VALUES (1, '{"a":1,"b":2}'), (2, '{"a":3,"c":4}')"#)
        .unwrap();
    conn.execute(r#"UPDATE items SET data = '{"a":3,"c":4,"d":5}' WHERE id = 2"#)
        .unwrap();
    conn.execute("DELETE FROM items WHERE id = 1").unwrap();
    assert_eq!(integrity_check(&conn), ["ok"]);
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(
        query_integer(
            &conn,
            r#"SELECT id FROM items WHERE data - 'a' = '{"c":4,"d":5}'"#
        ),
        vec![2]
    );
    assert_eq!(
        query_text(&conn, "SELECT data - 'c' FROM items"),
        vec![r#"{"a": 3, "d": 5}"#.to_string()]
    );
    assert_eq!(integrity_check(&conn), ["ok"]);
}

#[turso_macros::test(mvcc)]
fn test_pg_containment_with_parameters(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE items (id int PRIMARY KEY, data jsonb, tags text[])")
        .unwrap();
    conn.execute(
        r#"INSERT INTO items VALUES (1, '{"qty":10,"tags":["fruit"]}', '{fruit,red}'), (2, '{"qty":2}', '{bakery}')"#,
    )
    .unwrap();
    let param = |index| std::num::NonZero::new(index).unwrap();

    for (sql, value, expected_id) in [
        ("SELECT id FROM items WHERE data @> $1", r#"{"qty":2}"#, 2),
        (
            "SELECT id FROM items WHERE data @> $1",
            r#"{"tags":["fruit"]}"#,
            1,
        ),
        (
            "SELECT id FROM items WHERE data <@ $1",
            r#"{"qty":2,"other":1}"#,
            2,
        ),
        ("SELECT id FROM items WHERE tags @> $1", "{red}", 1),
        ("SELECT id FROM items WHERE tags <@ $1", "{bakery,bread}", 2),
    ] {
        let mut stmt = conn.prepare(sql).unwrap();
        stmt.bind_at(param(1), Value::build_text(value)).unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![Value::from_i64(expected_id)]],
            "{sql} with $1 = {value}"
        );
    }
}

#[turso_macros::test(mvcc)]
fn test_pg_key_and_path_operators_with_parameters(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE items (id int PRIMARY KEY, data jsonb)")
        .unwrap();
    conn.execute(
        r#"INSERT INTO items VALUES (1, '{"dims":{"w":20},"tags":["red"]}'), (2, '{"qty":2,"1":"x"}')"#,
    )
    .unwrap();
    let param = |index| std::num::NonZero::new(index).unwrap();

    for (sql, value, expected_id) in [
        (
            "SELECT id FROM items WHERE data ? $1",
            Value::build_text("qty"),
            2,
        ),
        // The server binds a parameter without a type, such as 1, as a
        // number. It is the text of a key, as PostgreSQL reads such a
        // parameter of ? as text.
        (
            "SELECT id FROM items WHERE data ? $1",
            Value::from_i64(1),
            2,
        ),
        (
            "SELECT id FROM items WHERE data ?| $1",
            Value::build_text("{zzz,tags}"),
            1,
        ),
        (
            "SELECT id FROM items WHERE data ?& $1",
            Value::build_text("{qty,1}"),
            2,
        ),
        (
            "SELECT id FROM items WHERE data #>> $1 = '20'",
            Value::build_text("{dims,w}"),
            1,
        ),
        (
            "SELECT id FROM items WHERE data #> $1 IS NOT NULL",
            Value::build_text("{tags,0}"),
            1,
        ),
    ] {
        let mut stmt = conn.prepare(sql).unwrap();
        stmt.bind_at(param(1), value.clone()).unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![Value::from_i64(expected_id)]],
            "{sql} with $1 = {value}"
        );
    }
}

#[turso_macros::test]
fn stored_generated_index_survives_writes_and_reopen(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE items (id int PRIMARY KEY, n int, doubled int GENERATED ALWAYS AS (n * 2) STORED)")
        .unwrap();
    conn.execute("CREATE INDEX items_doubled ON items (doubled)")
        .unwrap();
    conn.execute("INSERT INTO items (id, n) VALUES (1, 3), (2, 4)")
        .unwrap();
    conn.execute("UPDATE items SET n = 5 WHERE id = 2").unwrap();
    conn.execute("DELETE FROM items WHERE id = 1").unwrap();
    assert_eq!(integrity_check(&conn), ["ok"]);
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(
        query_integer(&conn, "SELECT id FROM items WHERE doubled = 10"),
        vec![2]
    );
    assert!(query_integer(&conn, "SELECT id FROM items WHERE doubled IN (6, 8)").is_empty());
    assert_eq!(integrity_check(&conn), ["ok"]);
}

#[turso_macros::test(mvcc)]
fn partial_expression_index_checks_only_matching_rows_after_reopen(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE t (id int PRIMARY KEY, status text, val int)")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX idx_val ON t ((val + 1)) WHERE status = 'active'")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'active', 100), (2, 'inactive', 100)")
        .unwrap();
    drop(conn);
    let db = db.reopen();
    let conn = db.connect_postgres();
    for (status, id) in [("active", 1), ("inactive", 2)] {
        let sql = format!("SELECT id FROM t WHERE val + 1 = 101 AND status = '{status}'");
        assert_eq!(query_integer(&conn, &sql), vec![id]);
    }
    conn.execute("UPDATE t SET status = 'inactive' WHERE id = 1")
        .unwrap();
    conn.execute("UPDATE t SET status = 'active' WHERE id = 2")
        .unwrap();
    assert_eq!(
        query_integer(
            &conn,
            "SELECT id FROM t WHERE val + 1 = 101 AND status = 'active'"
        ),
        vec![2]
    );
    assert_eq!(integrity_check(&conn), ["ok"]);
}
