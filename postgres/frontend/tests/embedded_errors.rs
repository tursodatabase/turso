use std::sync::Arc;
use turso_core::Value;
use turso_pg::{
    Connection, DatabaseOpts, Error, ErrorReport, LimboError, OpenFlags, StepResult,
    TransactionState,
};

fn pg_connection() -> (Arc<dyn turso_core::IO>, Connection) {
    let (io, db) =
        turso_pg::open_database(":memory:", None, OpenFlags::default(), DatabaseOpts::new())
            .unwrap();
    let conn = Connection::connect(&db).unwrap();
    (io, conn)
}

fn exec_err(conn: &Connection, sql: &str) -> Error {
    conn.execute(sql)
        .expect_err(&format!("statement must fail: {sql}"))
}

fn constraint_violation(error: &Error) -> &ErrorReport {
    assert!(
        matches!(error.core_error(), LimboError::ConstraintViolation(_)),
        "{error:?}"
    );
    error
}

#[test]
fn embedded_execute_formats_postgres_errors() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t (id INT PRIMARY KEY)").unwrap();
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    let error = conn.execute("INSERT INTO t VALUES (1)").unwrap_err();
    assert_eq!(
        error.to_string(),
        "duplicate key value violates unique constraint \"t_pkey\""
    );
}

#[test]
fn embedded_statement_methods_format_postgres_errors() {
    let (io, conn) = pg_connection();
    conn.execute("CREATE TABLE t (id INT PRIMARY KEY)").unwrap();
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    for method in 0..8 {
        let mut stmt = conn.prepare("INSERT INTO t VALUES (1)").unwrap();
        let mut error = None;
        for _ in 0..100 {
            let result = match method {
                0 => stmt.step().map(|_| ()).map_err(|e| e.to_string()),
                1 => stmt
                    .step_with_waker(std::task::Waker::noop())
                    .map(|_| ())
                    .map_err(|e| e.to_string()),
                2 => stmt.run_ignore_rows().map_err(|e| e.to_string()),
                3 => stmt
                    .run_collect_rows()
                    .map(|_| ())
                    .map_err(|e| e.to_string()),
                4 => stmt
                    .run_with_row_callback(|_| Ok(()))
                    .map_err(|e| e.to_string()),
                5 => stmt
                    .run_ignore_rows_nonblock()
                    .map(|_| ())
                    .map_err(|e| e.to_string()),
                6 => stmt
                    .run_with_row_callback_nonblock(|_| Ok(()))
                    .map(|_| ())
                    .map_err(|e| e.to_string()),
                7 => stmt
                    .run_one_step_blocking(|| Ok(()), || Ok(()))
                    .map(|_| ())
                    .map_err(|e| e.to_string()),
                _ => unreachable!(),
            };
            if let Err(message) = result {
                error = Some(message);
                break;
            }
            io.step().unwrap();
        }
        assert_eq!(
            error.as_deref(),
            Some("duplicate key value violates unique constraint \"t_pkey\""),
            "method {method}"
        );
    }
}

#[test]
fn embedded_prepare_errors_keep_the_core_source() {
    let (_io, conn) = pg_connection();
    let error = conn.prepare("SELECT * FROM missing_table").err().unwrap();
    assert!(std::error::Error::source(&error).is_some(), "{error:?}");
    assert_eq!(error.sqlstate, "42P01");
}

#[test]
fn embedded_query_runner_returns_frontend_errors() {
    let (_io, conn) = pg_connection();
    let error = conn
        .query_runner("SELECT * FROM missing_table")
        .next()
        .unwrap()
        .err()
        .unwrap();
    assert_eq!(error.sqlstate, "42P01");
    assert!(std::error::Error::source(&error).is_some());
}

#[test]
fn embedded_callbacks_preserve_frontend_errors() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t (id INT PRIMARY KEY)").unwrap();
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    let expected = conn.execute("INSERT INTO t VALUES (1)").unwrap_err();
    for nonblocking in [false, true] {
        let mut stmt = conn.prepare("SELECT 1").unwrap();
        let error = if nonblocking {
            stmt.run_with_row_callback_nonblock(|_| Err(expected.clone()))
                .err()
                .unwrap()
        } else {
            stmt.run_with_row_callback(|_| Err(expected.clone()))
                .unwrap_err()
        };
        assert_eq!(error.to_string(), expected.to_string());
        assert_eq!(error.sqlstate, expected.sqlstate);
        assert!(matches!(
            error.core_error(),
            LimboError::ConstraintViolation(_)
        ));
    }
}

#[test]
fn primary_key_violation_reports_structured_fields() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t_pk (id INT PRIMARY KEY, name TEXT)")
        .unwrap();
    conn.execute("INSERT INTO t_pk VALUES (1, 'alice')")
        .unwrap();
    let e = exec_err(&conn, "INSERT INTO t_pk VALUES (1, 'bob')");
    assert_eq!(e.sqlstate, "23505");
    let cv = constraint_violation(&e);
    assert_eq!(cv.constraint_name.as_deref(), Some("t_pk_pkey"));
    assert_eq!(cv.table_name.as_deref(), Some("t_pk"));
    assert_eq!(cv.detail.as_deref(), Some("Key (id)=(1) already exists."));
    assert_eq!(
        e.message,
        "duplicate key value violates unique constraint \"t_pk_pkey\""
    );
}

#[test]
fn named_unique_violation_reports_declared_constraint_name() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t_u (id INT PRIMARY KEY, code TEXT CONSTRAINT t_u_code_uq UNIQUE)")
        .unwrap();
    conn.execute("INSERT INTO t_u VALUES (1, 'a')").unwrap();
    let e = exec_err(&conn, "INSERT INTO t_u VALUES (2, 'a')");
    assert_eq!(e.sqlstate, "23505");
    let cv = constraint_violation(&e);
    assert_eq!(cv.constraint_name.as_deref(), Some("t_u_code_uq"));
    assert_eq!(cv.detail.as_deref(), Some("Key (code)=(a) already exists."));
}

#[test]
fn unnamed_unique_violation_reports_generated_constraint_name() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t_uu (id INT PRIMARY KEY, code TEXT UNIQUE)")
        .unwrap();
    conn.execute("INSERT INTO t_uu VALUES (1, 'a')").unwrap();
    let e = exec_err(&conn, "INSERT INTO t_uu VALUES (2, 'a')");
    let cv = constraint_violation(&e);
    assert_eq!(cv.constraint_name.as_deref(), Some("t_uu_code_key"));
}

#[test]
fn foreign_key_violation_reports_structured_fields() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t_parent (id INT PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE TABLE t_child (id INT PRIMARY KEY, pid INT REFERENCES t_parent(id))")
        .unwrap();
    let e = exec_err(&conn, "INSERT INTO t_child VALUES (1, 99)");
    assert_eq!(e.sqlstate, "23503");
    let cv = constraint_violation(&e);
    assert_eq!(cv.constraint_name.as_deref(), Some("t_child_pid_fkey"));
    assert_eq!(cv.table_name.as_deref(), Some("t_child"));
    assert_eq!(
        cv.detail.as_deref(),
        Some("Key (pid)=(99) is not present in table \"t_parent\".")
    );
    assert_eq!(
        e.message,
        "insert or update on table \"t_child\" violates foreign key constraint \"t_child_pid_fkey\""
    );
}

#[test]
fn foreign_key_of_an_array_and_a_scalar_names_the_types_in_the_detail() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t_parent (id INT PRIMARY KEY)")
        .unwrap();
    let e = exec_err(
        &conn,
        "CREATE TABLE t_child (pid BIGINT[] REFERENCES t_parent)",
    );
    assert_eq!(e.sqlstate, "42804");
    assert_eq!(
        e.message,
        "foreign key constraint \"t_child_pid_fkey\" cannot be implemented"
    );
    assert_eq!(
        e.detail.as_deref(),
        Some(
            "Key columns \"pid\" of the referencing table and \"id\" of the referenced table are of incompatible types: bigint[] and integer."
        )
    );
}

/// CREATE TABLE with UNIQUE or PRIMARY KEY, CREATE INDEX and ADD CONSTRAINT each refuse a key
/// whose type is not in `comparison_cannot_fail`.
#[test]
fn a_key_that_the_index_cannot_keep_is_refused_by_the_statement_that_defines_it() {
    let (_io, conn) = pg_connection();
    conn.execute(
        "CREATE TABLE plain (id int, a text[], z timetz, m money, b bit(3), v varbit(5), \
         l pg_lsn, m8 macaddr8, o oidvector)",
    )
    .unwrap();
    for sql in [
        "CREATE TABLE t_pk2 (id int, a text[], PRIMARY KEY (id, a))",
        "CREATE TABLE t_z (z timetz PRIMARY KEY)",
        "CREATE TABLE t_m (m money UNIQUE)",
        "CREATE TABLE t_b (b bit(3) UNIQUE)",
        "CREATE TABLE t_v (v varbit(5) UNIQUE)",
        "CREATE TABLE t_l (l pg_lsn PRIMARY KEY)",
        "CREATE TABLE t_m8 (m8 macaddr8 PRIMARY KEY)",
        "CREATE TABLE t_o (o oidvector UNIQUE)",
        "CREATE UNIQUE INDEX plain_a ON plain (id, a)",
        "CREATE INDEX plain_z ON plain (id, z)",
        "CREATE INDEX plain_m ON plain (m)",
        "CREATE INDEX plain_b ON plain (b)",
        "CREATE INDEX plain_v ON plain (v)",
        "CREATE INDEX plain_l ON plain (l)",
        "CREATE INDEX plain_m8 ON plain (m8)",
        "CREATE INDEX plain_o ON plain (o)",
        "ALTER TABLE plain ADD UNIQUE (id, a)",
    ] {
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, "0A000", "{sql}");
        assert_eq!(
            e.message, "a key that the engine cannot compare as the dialect does",
            "{sql}"
        );
    }
    let mut stmt = conn
        .prepare(
            "SELECT relname FROM pg_class WHERE relname LIKE 't\\_%' OR relname LIKE 'plain\\_%'",
        )
        .unwrap();
    assert!(stmt.run_collect_rows().unwrap().is_empty());
    conn.execute("INSERT INTO plain (id, a) VALUES (1, '{a,b}')")
        .unwrap();
}

#[test]
fn constraint_details_show_the_label_of_an_enum_key() {
    let (_io, conn) = pg_connection();
    for sql in [
        "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')",
        "CREATE TABLE t_u (m mood UNIQUE)",
        "CREATE TABLE t_pk (m mood PRIMARY KEY)",
        "CREATE TABLE t_c (pid mood REFERENCES t_pk (m))",
        "CREATE TABLE t_dup (m mood)",
        "INSERT INTO t_u VALUES ('ok')",
        "INSERT INTO t_pk VALUES ('sad'), ('happy')",
        "INSERT INTO t_c VALUES ('sad')",
        "INSERT INTO t_dup VALUES ('ok'), ('ok')",
    ] {
        conn.execute(sql).unwrap();
    }
    for (sql, detail) in [
        (
            "INSERT INTO t_u VALUES ('ok')",
            "Key (m)=(ok) already exists.",
        ),
        (
            "UPDATE t_pk SET m = 'happy' WHERE m = 'sad'",
            "Key (m)=(happy) already exists.",
        ),
        (
            "INSERT INTO t_c VALUES ('ok')",
            "Key (pid)=(ok) is not present in table \"t_pk\".",
        ),
        (
            "DELETE FROM t_pk WHERE m = 'sad'",
            "Key (m)=(sad) is still referenced from table \"t_c\".",
        ),
        (
            "ALTER TABLE t_dup ADD CONSTRAINT t_dup_m_key UNIQUE (m)",
            "Key (m)=(ok) is duplicated.",
        ),
    ] {
        let e = exec_err(&conn, sql);
        assert_eq!(
            constraint_violation(&e).detail.as_deref(),
            Some(detail),
            "{sql}"
        );
    }
}

/// The keys are as PostgreSQL 18.7 prints them, without the COLLATE.
#[test]
fn constraint_details_show_the_keys_as_postgres_prints_them() {
    let (_io, conn) = pg_connection();
    for sql in [
        "CREATE DOMAIN di AS int",
        "CREATE FUNCTION f(int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT $1 + 1'",
        r#"CREATE TABLE t (s text, n int, "Q x" int PRIMARY KEY)"#,
        "INSERT INTO t VALUES ('a', 1, 1)",
        "CREATE TABLE dup (s text, n int)",
        "INSERT INTO dup VALUES ('a', 1), ('a', 1)",
    ] {
        conn.execute(sql).unwrap();
    }
    let insert = "INSERT INTO t VALUES ('a', 1, 2)";
    for (index, sql, detail) in [
        (
            None,
            "INSERT INTO t VALUES ('b', 2, 1)",
            r#"Key ("Q x")=(1) already exists."#,
        ),
        (
            Some(r#"CREATE UNIQUE INDEX u ON t (lower(s) COLLATE "C")"#),
            insert,
            "Key (lower(s))=(a) already exists.",
        ),
        (
            Some(r#"CREATE UNIQUE INDEX u ON t (s COLLATE "C", (n + 1), (n::text), (s || 'b'))"#),
            insert,
            "Key (s, (n + 1), (n::text), (s || 'b'::text))=(a, 2, 1, ab) already exists.",
        ),
        (
            Some("CREATE UNIQUE INDEX u ON t ((n::di))"),
            insert,
            "Key ((n::di))=(1) already exists.",
        ),
        (
            Some("CREATE UNIQUE INDEX u ON t (f(n))"),
            insert,
            "Key (f(n))=(2) already exists.",
        ),
        (
            None,
            r#"CREATE UNIQUE INDEX d ON dup (upper(s) COLLATE "C", (n * 2))"#,
            "Key (upper(s), (n * 2))=(A, 2) is duplicated.",
        ),
    ] {
        if let Some(index) = index {
            conn.execute(index).unwrap();
        }
        let e = exec_err(&conn, sql);
        assert_eq!(
            constraint_violation(&e).detail.as_deref(),
            Some(detail),
            "{sql}"
        );
        if index.is_some() {
            conn.execute("DROP INDEX u").unwrap();
        }
    }
}

#[test]
fn foreign_key_of_incomparable_types_names_the_first_pair_that_fails_in_the_detail() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t_parent (a INT, b TEXT, PRIMARY KEY (a, b))")
        .unwrap();
    let e = exec_err(
        &conn,
        "CREATE TABLE t_child (x INT, y TEXT, FOREIGN KEY (y, x) REFERENCES t_parent)",
    );
    assert_eq!(e.sqlstate, "42804");
    assert_eq!(
        e.detail.as_deref(),
        Some(
            "Key columns \"y\" of the referencing table and \"a\" of the referenced table are of incompatible types: text and integer."
        )
    );
}

#[test]
fn not_null_violation_reports_column_name() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t_nn (id INT PRIMARY KEY, name TEXT NOT NULL)")
        .unwrap();
    let e = exec_err(&conn, "INSERT INTO t_nn VALUES (1, NULL)");
    assert_eq!(e.sqlstate, "23502");
    let cv = constraint_violation(&e);
    assert_eq!(cv.column_name.as_deref(), Some("name"));
    assert_eq!(cv.table_name.as_deref(), Some("t_nn"));
    assert_eq!(
        e.message,
        "null value in column \"name\" of relation \"t_nn\" violates not-null constraint"
    );
}

/// Also checks generated columns, with the same error as an INSERT.
#[test]
fn not_null_violation_of_on_conflict_do_update_reports_column_name() {
    let (_io, conn) = pg_connection();
    conn.execute(
        "CREATE TABLE t_up (id int PRIMARY KEY, b int NOT NULL, \
         g int GENERATED ALWAYS AS (CASE WHEN b = 5 THEN NULL ELSE b END) STORED NOT NULL)",
    )
    .unwrap();
    conn.execute("INSERT INTO t_up (id, b) VALUES (1, 1)")
        .unwrap();
    for (set, column) in [("b = NULL", "b"), ("b = 5", "g")] {
        let sql =
            format!("INSERT INTO t_up (id, b) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET {set}");
        let e = exec_err(&conn, &sql);
        assert_eq!(e.sqlstate, "23502", "{sql}");
        assert_eq!(
            e.message,
            format!("null value in column \"{column}\" of relation \"t_up\" violates not-null constraint"),
            "{sql}"
        );
        let cv = constraint_violation(&e);
        assert_eq!(cv.column_name.as_deref(), Some(column), "{sql}");
        assert_eq!(cv.table_name.as_deref(), Some("t_up"), "{sql}");
    }
}

#[test]
fn check_violation_reports_constraint_and_table() {
    let (_io, conn) = pg_connection();
    conn.execute(
        "CREATE TABLE t_ck (id INT PRIMARY KEY, age INT CONSTRAINT age_positive CHECK (age > 0))",
    )
    .unwrap();
    let e = exec_err(&conn, "INSERT INTO t_ck VALUES (1, -5)");
    assert_eq!(e.sqlstate, "23514");
    let cv = constraint_violation(&e);
    assert_eq!(cv.constraint_name.as_deref(), Some("age_positive"));
    assert_eq!(cv.table_name.as_deref(), Some("t_ck"));
    assert_eq!(
        e.message,
        "new row for relation \"t_ck\" violates check constraint \"age_positive\""
    );
}

#[test]
fn errors_report_postgres_sqlstates() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t_present (id INT PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE SEQUENCE s_exhaust START 2 INCREMENT 1 MINVALUE 1 MAXVALUE 2")
        .unwrap();
    conn.execute("SELECT nextval('s_exhaust')").unwrap();
    for (sql, code) in [
        ("SELECTT 1", "42601"),
        ("SELECT * FROM no_such_table_xyz", "42P01"),
        ("SELECT bad_col FROM t_present", "42703"),
        ("SELECT nonexistent_fn_xyz()", "42883"),
        ("CREATE TABLE t_present (id INT)", "42P07"),
        ("SELECT abs(-9223372036854775808)", "22003"),
        ("SELECT nextval('s_exhaust')", "2200H"),
    ] {
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, code, "wrong SQLSTATE for: {sql}, got {e:?}");
    }
}

#[test]
fn nested_begin_keeps_the_open_transaction() {
    // PostgreSQL warns "there is already a transaction in progress" for BEGIN
    // inside a transaction block and keeps the transaction.
    let (_io, conn) = pg_connection();
    conn.execute("BEGIN").unwrap();
    conn.execute("BEGIN").unwrap();
    assert!(!conn.inner().get_auto_commit());
    conn.execute("ROLLBACK").unwrap();
}

#[test]
fn division_by_zero_raises_22012() {
    let (_io, conn) = pg_connection();
    for sql in [
        "SELECT 1/0",
        "SELECT 1 % 0",
        "SELECT 1/0.0",
        "SELECT 1.5/0",
        "SELECT mod(1, 0)",
        "SELECT mod(1.5, 0.0)",
    ] {
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, "22012", "{sql}");
        assert_eq!(e.message, "division by zero");
    }
}

#[test]
fn null_divided_by_zero_returns_null() {
    let (_io, conn) = pg_connection();
    let mut stmt = conn.prepare("SELECT NULL/0").unwrap();
    let rows = stmt.run_collect_rows().unwrap();
    assert_eq!(rows.len(), 1);
    assert!(matches!(rows[0][0], Value::Null), "got: {:?}", rows[0][0]);
}

#[test]
fn quoted_zero_divisors_raise_22012() {
    let (_io, conn) = pg_connection();
    for sql in ["SELECT 1 / '0'", "SELECT 1 % '0'", "SELECT 1.5 / '0.0'"] {
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, "22012", "{sql}: {e:?}");
    }
}

#[test]
fn non_numeric_string_divisor_raises_22p02() {
    let (_io, conn) = pg_connection();
    for sql in [
        "SELECT 1 / 'abc'",
        "SELECT 1 % 'abc'",
        "SELECT 1 / ''",
        "SELECT mod(1, 'abc')",
    ] {
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, "22P02", "{sql}: {e:?}");
    }
}

#[test]
fn lookup_and_input_errors_report_postgres_sqlstates() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t (j jsonb)").unwrap();
    for (sql, code) in [
        ("SELECT current_setting('nosuch.x')", "42704"),
        ("SELECT set_config('nodot', 'x', false)", "42704"),
        ("SELECT set_config('a..b', 'x', false)", "42602"),
        ("SELECT current_setting('a..b')", "42704"),
        ("INSERT INTO t VALUES ('not json')", "22P02"),
        ("SELECT * FROM nosuchschema.t", "42P01"),
        ("INSERT INTO nosuchschema.t VALUES ('{}')", "42P01"),
        ("UPDATE nosuchschema.t SET j = '{}'", "42P01"),
        ("DELETE FROM nosuchschema.t", "42P01"),
        ("SELECT nextval('nosuchschema.q')", "42P01"),
        ("SELECT nextval('public.q')", "42P01"),
        ("SELECT currval('nosuchschema.q')", "42P01"),
        ("SELECT setval('nosuchschema.q', 1)", "42P01"),
        ("DROP VIEW nosuchschema.v", "3F000"),
        ("CREATE SEQUENCE nosuchschema.q", "3F000"),
        ("CREATE TABLE nosuchschema.t (a INT)", "3F000"),
        ("DROP TABLE nosuchschema.t", "3F000"),
        ("ALTER TABLE nosuchschema.t ADD COLUMN b INT", "3F000"),
        ("ALTER TABLE nosuchschema.t RENAME TO u", "3F000"),
        ("CREATE INDEX i ON nosuchschema.t (a)", "3F000"),
        ("DROP INDEX nosuchschema.i", "3F000"),
        ("DROP SEQUENCE nosuchschema.q", "3F000"),
        ("DROP SCHEMA nosuchschema", "3F000"),
        ("SELECT 1 x 'malformed JSON'", "42601"),
        ("SELECT '[1'::json", "22P02"),
        ("SELECT '[1'::jsonb", "22P02"),
    ] {
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, code, "{sql}: {e:?}");
    }
    conn.execute("SET search_path = nosuchschema").unwrap();
    for sql in ["CREATE TABLE z (a INT)", "CREATE SEQUENCE zq"] {
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, "3F000", "{sql}: {e:?}");
    }
}

#[test]
fn primary_key_update_reports_structured_fields() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t (id INT PRIMARY KEY)").unwrap();
    conn.execute("INSERT INTO t VALUES (1), (2)").unwrap();
    let e = exec_err(&conn, "UPDATE t SET id = 1 WHERE id = 2");
    assert_eq!(e.sqlstate, "23505");
    let cv = constraint_violation(&e);
    assert_eq!(cv.constraint_name.as_deref(), Some("t_pkey"));
    assert_eq!(cv.table_name.as_deref(), Some("t"));
    assert_eq!(cv.detail.as_deref(), Some("Key (id)=(1) already exists."));
    let mut stmt = conn.prepare("SELECT id FROM t ORDER BY id").unwrap();
    assert_eq!(
        stmt.run_collect_rows().unwrap(),
        vec![vec![Value::from_i64(1)], vec![Value::from_i64(2)]]
    );
}

#[test]
fn named_primary_key_reports_declared_name() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t (id INT CONSTRAINT custom_pk PRIMARY KEY)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    let e = exec_err(&conn, "INSERT INTO t VALUES (1)");
    assert_eq!(
        constraint_violation(&e).constraint_name.as_deref(),
        Some("custom_pk")
    );
}

#[test]
fn text_primary_key_reports_pkey_name() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t (id TEXT PRIMARY KEY)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES ('a'), ('b')").unwrap();
    for sql in [
        "INSERT INTO t VALUES ('a')",
        "UPDATE t SET id = 'a' WHERE id = 'b'",
    ] {
        let e = exec_err(&conn, sql);
        assert_eq!(
            constraint_violation(&e).constraint_name.as_deref(),
            Some("t_pkey")
        );
    }
}

#[test]
fn named_foreign_key_reports_declared_name() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE parent (id INT PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE TABLE child (pid INT CONSTRAINT custom_fk REFERENCES parent(id))")
        .unwrap();
    let e = exec_err(&conn, "INSERT INTO child VALUES (99)");
    assert_eq!(
        constraint_violation(&e).constraint_name.as_deref(),
        Some("custom_fk")
    );
}

#[test]
fn unnamed_check_reports_generated_name() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t (x INT CHECK (x > 0))")
        .unwrap();
    let e = exec_err(&conn, "INSERT INTO t VALUES (-1)");
    assert_eq!(
        constraint_violation(&e).constraint_name.as_deref(),
        Some("t_x_check")
    );
}

#[test]
fn table_constraints_report_declared_names() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE parent (id INT PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE TABLE t (id INT, pid INT, x INT, CONSTRAINT named_pk PRIMARY KEY (id), CONSTRAINT named_fk FOREIGN KEY (pid) REFERENCES parent(id), CONSTRAINT named_check CHECK (x > 0))").unwrap();
    conn.execute("INSERT INTO parent VALUES (1)").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 1, 1)").unwrap();
    for (sql, name) in [
        ("INSERT INTO t VALUES (1, 1, 1)", "named_pk"),
        ("INSERT INTO t VALUES (2, 99, 1)", "named_fk"),
        ("INSERT INTO t VALUES (2, 1, -1)", "named_check"),
    ] {
        let e = exec_err(&conn, sql);
        assert_eq!(
            constraint_violation(&e).constraint_name.as_deref(),
            Some(name),
            "{sql}"
        );
    }
}

#[test]
fn unnamed_checks_have_distinct_names() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t (x INT CHECK (x > 0) CHECK (x < 10))")
        .unwrap();
    for (value, name) in [(-1, "t_x_check"), (11, "t_x_check1")] {
        let e = exec_err(&conn, &format!("INSERT INTO t VALUES ({value})"));
        assert_eq!(
            constraint_violation(&e).constraint_name.as_deref(),
            Some(name)
        );
    }
}

#[test]
fn unnamed_check_with_multiple_columns_reports_table_name() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t (a INT, b INT, CHECK (b > 0 AND a > 0))")
        .unwrap();
    let e = exec_err(&conn, "INSERT INTO t VALUES (-1, -1)");
    assert_eq!(
        constraint_violation(&e).constraint_name.as_deref(),
        Some("t_check")
    );
}

#[test]
fn upsert_do_update_unique_violation_reports_structured_fields() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t (a INT PRIMARY KEY, c TEXT UNIQUE)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'q')").unwrap();
    conn.execute("INSERT INTO t VALUES (2, 'x')").unwrap();
    let e = exec_err(
        &conn,
        "INSERT INTO t VALUES (1, 'q') ON CONFLICT(a) DO UPDATE SET c = 'x'",
    );
    assert_eq!(e.sqlstate, "23505");
    let cv = constraint_violation(&e);
    assert_eq!(cv.constraint_name.as_deref(), Some("t_c_key"));
    assert_eq!(cv.table_name.as_deref(), Some("t"));
}

#[test]
fn upsert_do_update_primary_key_violation_reports_structured_fields() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 1), (2, 2)").unwrap();
    let e = exec_err(
        &conn,
        "INSERT INTO t VALUES (1, 5) ON CONFLICT (id) DO UPDATE SET id = 2",
    );
    assert_eq!(e.sqlstate, "23505");
    let cv = constraint_violation(&e);
    assert_eq!(cv.constraint_name.as_deref(), Some("t_pkey"));
    assert_eq!(cv.table_name.as_deref(), Some("t"));
    assert_eq!(cv.detail.as_deref(), Some("Key (id)=(2) already exists."));
}

#[test]
fn upsert_that_writes_a_row_twice_has_the_hint_of_postgres() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
        .unwrap();
    let e = exec_err(
        &conn,
        "INSERT INTO t VALUES (1, 1), (1, 2) ON CONFLICT (id) DO UPDATE SET v = excluded.v",
    );
    assert_eq!(e.sqlstate, "21000");
    assert_eq!(
        e.message,
        "ON CONFLICT DO UPDATE command cannot affect row a second time"
    );
    assert_eq!(
        e.hint.as_deref(),
        Some("Ensure that no rows proposed for insertion within the same command have duplicate constrained values.")
    );
}

#[test]
fn foreign_key_update_keeps_key_values_when_later_rows_reuse_registers() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE parent (a INT, b TEXT, PRIMARY KEY (a, b))")
        .unwrap();
    conn.execute("CREATE TABLE child (id INT PRIMARY KEY, a INT, b TEXT, CONSTRAINT child_fk FOREIGN KEY (a, b) REFERENCES parent(a, b))").unwrap();
    conn.execute("INSERT INTO parent VALUES (1, 'a')").unwrap();
    conn.execute("INSERT INTO child VALUES (1, 1, 'a'), (2, 1, 'a')")
        .unwrap();
    let mut stmt = conn
        .prepare("UPDATE child SET a = CASE WHEN id = 1 THEN 99 ELSE 1 END")
        .unwrap();
    for _ in 0..2 {
        let e = stmt.run_ignore_rows().unwrap_err();
        let cv = constraint_violation(&e);
        assert_eq!(cv.constraint_name.as_deref(), Some("child_fk"));
        assert_eq!(
            cv.detail.as_deref(),
            Some("Key (a, b)=(99, a) is not present in table \"parent\".")
        );
        stmt.reset().unwrap();
    }
}

#[test]
fn foreign_key_update_reports_structured_fields() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE parent (id INT PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE TABLE child (id INT PRIMARY KEY, pid INT REFERENCES parent(id))")
        .unwrap();
    conn.execute("INSERT INTO parent VALUES (1)").unwrap();
    conn.execute("INSERT INTO child VALUES (1, 1)").unwrap();
    let e = exec_err(&conn, "UPDATE child SET pid = 99 WHERE id = 1");
    assert_eq!(e.sqlstate, "23503");
    let cv = constraint_violation(&e);
    assert_eq!(cv.constraint_name.as_deref(), Some("child_pid_fkey"));
    assert_eq!(cv.table_name.as_deref(), Some("child"));
    assert_eq!(
        cv.detail.as_deref(),
        Some("Key (pid)=(99) is not present in table \"parent\".")
    );
    assert_eq!(
        e.message,
        "insert or update on table \"child\" violates foreign key constraint \"child_pid_fkey\""
    );
    let mut stmt = conn.prepare("SELECT pid FROM child").unwrap();
    assert_eq!(
        stmt.run_collect_rows().unwrap(),
        vec![vec![Value::from_i64(1)]]
    );
}

#[test]
fn foreign_key_removal_of_a_referenced_parent_key_reports_structured_fields() {
    for sql in ["DELETE FROM parent", "UPDATE parent SET id = 2"] {
        let (_io, conn) = pg_connection();
        conn.execute("CREATE TABLE parent (id INT PRIMARY KEY)")
            .unwrap();
        conn.execute("CREATE TABLE child (pid INT REFERENCES parent(id))")
            .unwrap();
        conn.execute("INSERT INTO parent VALUES (1)").unwrap();
        conn.execute("INSERT INTO child VALUES (1)").unwrap();
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, "23503", "{sql}");
        let cv = constraint_violation(&e);
        assert_eq!(cv.table_name.as_deref(), Some("child"), "{sql}");
        assert_eq!(
            cv.constraint_name.as_deref(),
            Some("child_pid_fkey"),
            "{sql}"
        );
        assert_eq!(
            e.message,
            "update or delete on table \"parent\" violates foreign key constraint \"child_pid_fkey\" on table \"child\"",
            "{sql}"
        );
        assert_eq!(
            cv.detail.as_deref(),
            Some("Key (id)=(1) is still referenced from table \"child\"."),
            "{sql}"
        );
        let mut stmt = conn.prepare("SELECT id FROM parent").unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![Value::from_i64(1)]],
            "{sql}"
        );
    }
}

#[test]
fn foreign_key_update_of_a_referenced_composite_key_reports_the_old_key() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE parent (a INT, b TEXT, PRIMARY KEY (a, b))")
        .unwrap();
    conn.execute("CREATE TABLE child (a INT, b TEXT, CONSTRAINT child_fk FOREIGN KEY (a, b) REFERENCES parent(a, b))").unwrap();
    conn.execute("INSERT INTO parent VALUES (1, 'x')").unwrap();
    conn.execute("INSERT INTO child VALUES (1, 'x')").unwrap();
    let e = exec_err(&conn, "UPDATE parent SET a = 2");
    assert_eq!(e.sqlstate, "23503");
    let cv = constraint_violation(&e);
    assert_eq!(cv.constraint_name.as_deref(), Some("child_fk"));
    assert_eq!(
        cv.detail.as_deref(),
        Some("Key (a, b)=(1, x) is still referenced from table \"child\".")
    );
}

#[test]
fn foreign_key_restrict_reports_restrict_violation() {
    for sql in ["DELETE FROM parent", "UPDATE parent SET id = 2"] {
        let (_io, conn) = pg_connection();
        conn.execute("CREATE TABLE parent (id INT PRIMARY KEY)")
            .unwrap();
        conn.execute(
            "CREATE TABLE child (pid INT REFERENCES parent(id) ON DELETE RESTRICT ON UPDATE RESTRICT)",
        )
        .unwrap();
        conn.execute("INSERT INTO parent VALUES (1)").unwrap();
        conn.execute("INSERT INTO child VALUES (1)").unwrap();
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, "23001", "{sql}");
        let cv = constraint_violation(&e);
        assert_eq!(cv.table_name.as_deref(), Some("child"), "{sql}");
        assert_eq!(
            e.message,
            "update or delete on table \"parent\" violates RESTRICT setting of foreign key constraint \"child_pid_fkey\" on table \"child\"",
            "{sql}"
        );
        assert_eq!(
            cv.detail.as_deref(),
            Some("Key (id)=(1) is referenced from table \"child\"."),
            "{sql}"
        );
    }
}

#[test]
fn foreign_key_restrict_applies_only_to_its_own_action() {
    for (actions, sql) in [
        (
            "ON DELETE RESTRICT ON UPDATE NO ACTION",
            "UPDATE parent SET id = 2",
        ),
        (
            "ON DELETE NO ACTION ON UPDATE RESTRICT",
            "DELETE FROM parent",
        ),
    ] {
        let (_io, conn) = pg_connection();
        conn.execute("CREATE TABLE parent (id INT PRIMARY KEY)")
            .unwrap();
        conn.execute(format!(
            "CREATE TABLE child (pid INT REFERENCES parent(id) {actions})"
        ))
        .unwrap();
        conn.execute("INSERT INTO parent VALUES (1)").unwrap();
        conn.execute("INSERT INTO child VALUES (1)").unwrap();
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, "23503", "{actions}: {sql}");
        assert_eq!(
            constraint_violation(&e).detail.as_deref(),
            Some("Key (id)=(1) is still referenced from table \"child\"."),
            "{actions}: {sql}"
        );
    }
}

#[test]
fn foreign_key_violation_of_several_rows_reports_the_first_row() {
    let (_io, conn) = pg_connection();

    for sql in [
        "CREATE TABLE parent (id INT PRIMARY KEY)",
        "CREATE TABLE child (pid INT REFERENCES parent(id))",
        "INSERT INTO parent VALUES (1), (2), (3)",
        "INSERT INTO child VALUES (1), (3)",
    ] {
        conn.execute(sql).unwrap();
    }
    for (sql, detail) in [
        (
            "DELETE FROM parent",
            "Key (id)=(1) is still referenced from table \"child\".",
        ),
        (
            "INSERT INTO child VALUES (98), (99)",
            "Key (pid)=(98) is not present in table \"parent\".",
        ),
    ] {
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, "23503", "{sql}");
        assert_eq!(
            constraint_violation(&e).detail.as_deref(),
            Some(detail),
            "{sql}"
        );
    }
}

/// PostgreSQL 18 names a table that was created with a quoted name as it was
/// written, and so does the default name of its foreign key.
#[test]
fn foreign_key_violation_names_a_quoted_child_table_as_it_was_written() {
    let (_io, conn) = pg_connection();

    for sql in [
        r#"CREATE TABLE "Par" (id INT PRIMARY KEY)"#,
        r#"CREATE TABLE "Chi" (pid INT REFERENCES "Par"(id))"#,
        r#"INSERT INTO "Par" VALUES (1)"#,
        r#"INSERT INTO "Chi" VALUES (1)"#,
    ] {
        conn.execute(sql).unwrap();
    }
    for (sql, detail) in [
        // One row fails at once.
        (
            r#"INSERT INTO "Chi" VALUES (5)"#,
            r#"Key (pid)=(5) is not present in table "Par"."#,
        ),
        // The violation of one of several rows is counted.
        (
            r#"INSERT INTO "Chi" VALUES (5), (6)"#,
            r#"Key (pid)=(5) is not present in table "Par"."#,
        ),
        (
            r#"UPDATE "Chi" SET pid = 7"#,
            r#"Key (pid)=(7) is not present in table "Par"."#,
        ),
    ] {
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, "23503", "{sql}");
        assert_eq!(
            e.message,
            r#"insert or update on table "Chi" violates foreign key constraint "Chi_pid_fkey""#,
            "{sql}"
        );
        let cv = constraint_violation(&e);
        assert_eq!(cv.table_name.as_deref(), Some("Chi"), "{sql}");
        assert_eq!(cv.constraint_name.as_deref(), Some("Chi_pid_fkey"), "{sql}");
        assert_eq!(cv.detail.as_deref(), Some(detail), "{sql}");
    }
}

#[test]
fn foreign_key_violation_does_not_name_a_key_that_a_later_row_repaired() {
    let cases: [(&[&str], &str, &str); 2] = [
        (
            &["CREATE TABLE t (id INT PRIMARY KEY, pid INT REFERENCES t(id))"],
            // Row 3 adds key 12, which row 2 references. Key 99 stays missing.
            "INSERT INTO t VALUES (10, 99), (11, 12), (12, NULL)",
            "Key (pid)=(12)",
        ),
        (
            &[
                "CREATE TABLE parent (id INT PRIMARY KEY)",
                "CREATE TABLE child (pid INT REFERENCES parent(id))",
                "INSERT INTO parent VALUES (1), (2), (3)",
                "INSERT INTO child VALUES (1), (2)",
            ],
            // Row 3 puts back key 2, which row 2 removed. Key 1 stays removed.
            "UPDATE parent SET id = CASE id WHEN 1 THEN 11 WHEN 2 THEN 12 ELSE 2 END",
            "Key (id)=(2)",
        ),
    ];
    for (setup, sql, repaired_key) in cases {
        let (_io, conn) = pg_connection();

        for statement in setup {
            conn.execute(*statement).unwrap();
        }
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, "23503", "{sql}");
        assert!(
            !e.detail
                .as_deref()
                .is_some_and(|detail| detail.starts_with(repaired_key)),
            "{sql}: {:?}",
            e.detail
        );
    }
}

#[test]
fn foreign_key_restrict_reports_a_row_that_references_its_own_old_key() {
    let (_io, conn) = pg_connection();
    conn.execute(
        "CREATE TABLE t (id INT PRIMARY KEY, par INT REFERENCES t(id) ON UPDATE RESTRICT)",
    )
    .unwrap();
    conn.execute("INSERT INTO t VALUES (3, NULL), (4, 3)")
        .unwrap();
    let e = exec_err(&conn, "UPDATE t SET id = 5, par = 4 WHERE id = 4");
    assert_eq!(e.sqlstate, "23001");
    assert_eq!(
        e.message,
        "update or delete on table \"t\" violates RESTRICT setting of foreign key constraint \"t_par_fkey\" on table \"t\""
    );
    assert_eq!(
        constraint_violation(&e).detail.as_deref(),
        Some("Key (id)=(4) is referenced from table \"t\".")
    );
}

/// On one updated row, PostgreSQL fires parent-side triggers
/// (`RI_ConstraintTrigger_a_*`) before child-side triggers
/// (`RI_ConstraintTrigger_c_*`), so a referenced OLD parent key is reported
/// before a missing NEW parent key on the same row.
#[test]
fn foreign_key_update_reports_parent_violation_before_child_violation() {
    // Self-referencing UPDATE: parent key 1 is referenced by row 2 while the
    // same row also sets pid = 99 (missing parent).
    for (action, sqlstate, detail) in [
        (
            "RESTRICT",
            "23001",
            "Key (id)=(1) is referenced from table \"t\".",
        ),
        (
            "NO ACTION",
            "23503",
            "Key (id)=(1) is still referenced from table \"t\".",
        ),
    ] {
        let (_io, conn) = pg_connection();
        conn.execute(format!(
            "CREATE TABLE t (id INT PRIMARY KEY, pid INT REFERENCES t(id) ON UPDATE {action})"
        ))
        .unwrap();
        conn.execute("INSERT INTO t VALUES (1, NULL), (2, 1)")
            .unwrap();
        let e = exec_err(&conn, "UPDATE t SET id = 10, pid = 99 WHERE id = 1");
        assert_eq!(e.sqlstate, sqlstate, "self-ref {action}");
        let cv = constraint_violation(&e);
        assert_eq!(cv.constraint_name.as_deref(), Some("t_pid_fkey"));
        assert_eq!(cv.detail.as_deref(), Some(detail));
    }

    // Separate tables q <- m <- c: even when m's child FK to q was created
    // before c's parent FK to m, updating m reports c's parent violation first.
    for (action, sqlstate, detail) in [
        (
            "RESTRICT",
            "23001",
            "Key (id)=(1) is referenced from table \"c\".",
        ),
        (
            "NO ACTION",
            "23503",
            "Key (id)=(1) is still referenced from table \"c\".",
        ),
    ] {
        let (_io, conn) = pg_connection();

        for sql in [
            "CREATE TABLE q (id INT PRIMARY KEY)",
            "CREATE TABLE m (id INT PRIMARY KEY, qid INT REFERENCES q(id))",
            &format!("CREATE TABLE c (pid INT REFERENCES m(id) ON UPDATE {action})"),
            "INSERT INTO q VALUES (1)",
            "INSERT INTO m VALUES (1, 1)",
            "INSERT INTO c VALUES (1)",
        ] {
            conn.execute(sql).unwrap();
        }
        let e = exec_err(&conn, "UPDATE m SET id = 10, qid = 99 WHERE id = 1");
        assert_eq!(e.sqlstate, sqlstate, "q<-m<-c {action}");
        let cv = constraint_violation(&e);
        assert_eq!(cv.constraint_name.as_deref(), Some("c_pid_fkey"));
        assert_eq!(cv.detail.as_deref(), Some(detail));
    }

    // UPSERT DO UPDATE follows the same per-row parent-before-child order.
    {
        let (_io, conn) = pg_connection();
        conn.execute(
            "CREATE TABLE tu (id INT PRIMARY KEY, u INT UNIQUE, \
             pid INT REFERENCES tu(id) ON UPDATE RESTRICT)",
        )
        .unwrap();
        conn.execute("INSERT INTO tu VALUES (1, 100, NULL), (2, 200, 1)")
            .unwrap();
        let e = exec_err(
            &conn,
            "INSERT INTO tu VALUES (1, 100, 99) ON CONFLICT (u) DO UPDATE SET id = 10, pid = 99",
        );
        assert_eq!(e.sqlstate, "23001");
        let cv = constraint_violation(&e);
        assert_eq!(cv.constraint_name.as_deref(), Some("tu_pid_fkey"));
        assert_eq!(
            cv.detail.as_deref(),
            Some("Key (id)=(1) is referenced from table \"tu\".")
        );
    }

    // Self-referencing row pointing at its own OLD key while also breaking an
    // earlier child FK on another table still reports the parent-side violation.
    {
        let (_io, conn) = pg_connection();

        for sql in [
            "CREATE TABLE q (id INT PRIMARY KEY)",
            "CREATE TABLE t (id INT PRIMARY KEY, qid INT REFERENCES q(id), \
             pid INT REFERENCES t(id) ON UPDATE RESTRICT)",
            "INSERT INTO q VALUES (1)",
            "INSERT INTO t VALUES (1, 1, NULL)",
        ] {
            conn.execute(sql).unwrap();
        }
        let e = exec_err(
            &conn,
            "UPDATE t SET id = 10, qid = 99, pid = 1 WHERE id = 1",
        );
        assert_eq!(e.sqlstate, "23001");
        let cv = constraint_violation(&e);
        assert_eq!(cv.constraint_name.as_deref(), Some("t_pid_fkey"));
        assert_eq!(
            cv.detail.as_deref(),
            Some("Key (id)=(1) is referenced from table \"t\".")
        );
    }

    // Self-referencing row pointing at its own OLD key under ON UPDATE NO ACTION
    // reports the referenced parent key, not a missing parent.
    {
        let (_io, conn) = pg_connection();
        conn.execute("CREATE TABLE t (id INT PRIMARY KEY, pid INT REFERENCES t(id))")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, NULL)").unwrap();
        let e = exec_err(&conn, "UPDATE t SET id = 2, pid = 1 WHERE id = 1");
        assert_eq!(e.sqlstate, "23503");
        assert_eq!(
            e.message,
            "update or delete on table \"t\" violates foreign key constraint \"t_pid_fkey\" on table \"t\""
        );
        let cv = constraint_violation(&e);
        assert_eq!(
            cv.detail.as_deref(),
            Some("Key (id)=(1) is still referenced from table \"t\".")
        );
    }

    // Two parent keys (UNIQUE created before PK) are checked in FK creation
    // order rather than checking PK before UNIQUE.
    {
        let (_io, conn) = pg_connection();

        for sql in [
            "CREATE TABLE p (id INT PRIMARY KEY, u INT UNIQUE)",
            "CREATE TABLE c1 (pu INT REFERENCES p(u) ON UPDATE NO ACTION)",
            "CREATE TABLE c2 (pid INT REFERENCES p(id) ON UPDATE NO ACTION)",
            "INSERT INTO p VALUES (1, 10)",
            "INSERT INTO c1 VALUES (10)",
            "INSERT INTO c2 VALUES (1)",
        ] {
            conn.execute(sql).unwrap();
        }
        let e = exec_err(&conn, "UPDATE p SET id = 2, u = 20 WHERE id = 1");
        assert_eq!(e.sqlstate, "23503");
        let cv = constraint_violation(&e);
        assert_eq!(cv.constraint_name.as_deref(), Some("c1_pu_fkey"));
        assert_eq!(
            cv.detail.as_deref(),
            Some("Key (u)=(10) is still referenced from table \"c1\".")
        );
    }
}

/// PostgreSQL checks both keys at the end of the statement, row by row and
/// within a row in the order the keys were created, and reports the first
/// violation. RESTRICT gives 23001 only when its violation comes first.
#[test]
fn foreign_key_restrict_is_reported_only_when_it_is_the_first_violation() {
    const NO_ACTION_FIRST: &str = "CREATE TABLE c (a INT REFERENCES p(id), \
        b INT REFERENCES p(id) ON DELETE RESTRICT ON UPDATE RESTRICT)";
    const RESTRICT_FIRST: &str = "CREATE TABLE c (\
        b INT REFERENCES p(id) ON DELETE RESTRICT ON UPDATE RESTRICT, \
        a INT REFERENCES p(id))";
    let cases = [
        (
            NO_ACTION_FIRST,
            "(1, NULL), (NULL, 2)",
            "DELETE FROM p",
            "c_a_fkey",
        ),
        (
            NO_ACTION_FIRST,
            "(1, NULL), (NULL, 2)",
            "UPDATE p SET id = id + 10",
            "c_a_fkey",
        ),
        (NO_ACTION_FIRST, "(1, 1)", "DELETE FROM p", "c_a_fkey"),
        (
            NO_ACTION_FIRST,
            "(NULL, 1), (2, NULL)",
            "DELETE FROM p",
            "c_b_fkey",
        ),
        (RESTRICT_FIRST, "(1, 1)", "DELETE FROM p", "c_b_fkey"),
    ];
    for (child, rows, sql, constraint) in cases {
        let (_io, conn) = pg_connection();
        conn.execute("CREATE TABLE p (id INT PRIMARY KEY)").unwrap();
        conn.execute(child).unwrap();
        conn.execute("INSERT INTO p VALUES (1), (2)").unwrap();
        conn.execute(format!("INSERT INTO c VALUES {rows}"))
            .unwrap();
        let e = exec_err(&conn, sql);
        let case = format!("{child}; rows {rows}; {sql}");
        let (sqlstate, detail) = if constraint == "c_b_fkey" {
            ("23001", "Key (id)=(1) is referenced from table \"c\".")
        } else {
            (
                "23503",
                "Key (id)=(1) is still referenced from table \"c\".",
            )
        };
        assert_eq!(e.sqlstate, sqlstate, "{case}");
        let cv = constraint_violation(&e);
        assert_eq!(cv.constraint_name.as_deref(), Some(constraint), "{case}");
        assert_eq!(cv.detail.as_deref(), Some(detail), "{case}");
    }

    // Older NO ACTION on a UNIQUE parent key comes before newer RESTRICT on PK.
    {
        let (_io, conn) = pg_connection();

        for stmt in [
            "CREATE TABLE p (id INT PRIMARY KEY, u INT UNIQUE)",
            "CREATE TABLE c1 (pu INT REFERENCES p(u) ON UPDATE NO ACTION)",
            "CREATE TABLE c2 (pid INT REFERENCES p(id) ON UPDATE RESTRICT)",
            "INSERT INTO p VALUES (1, 10)",
            "INSERT INTO c1 VALUES (10)",
            "INSERT INTO c2 VALUES (1)",
        ] {
            conn.execute(stmt).unwrap();
        }
        let e = exec_err(&conn, "UPDATE p SET id = 2, u = 20 WHERE id = 1");
        assert_eq!(e.sqlstate, "23503");
        let cv = constraint_violation(&e);
        assert_eq!(cv.constraint_name.as_deref(), Some("c1_pu_fkey"));
        assert_eq!(
            cv.detail.as_deref(),
            Some("Key (u)=(10) is still referenced from table \"c1\".")
        );
    }
}

/// The action of a CASCADE or SET NULL key removes the reference of its child
/// row, so that key does not come before the RESTRICT key of another table.
/// PostgreSQL 18 reports the RESTRICT key, whichever table was created first.
#[test]
fn foreign_key_restrict_is_reported_when_another_key_has_an_action() {
    const WITH_RESTRICT: &str =
        "CREATE TABLE o (pid INT REFERENCES p(id) ON DELETE RESTRICT ON UPDATE RESTRICT)";
    for action in ["CASCADE", "SET NULL"] {
        let with_action = format!(
            "CREATE TABLE s (pid INT REFERENCES p(id) ON DELETE {action} ON UPDATE {action})"
        );
        for children in [
            [with_action.as_str(), WITH_RESTRICT],
            [WITH_RESTRICT, with_action.as_str()],
        ] {
            for sql in ["DELETE FROM p", "UPDATE p SET id = 5"] {
                let (_io, conn) = pg_connection();
                conn.execute("CREATE TABLE p (id INT PRIMARY KEY)").unwrap();
                for child in children {
                    conn.execute(child).unwrap();
                }
                for insert in [
                    "INSERT INTO p VALUES (1)",
                    "INSERT INTO s VALUES (1)",
                    "INSERT INTO o VALUES (1)",
                ] {
                    conn.execute(insert).unwrap();
                }
                let e = exec_err(&conn, sql);
                let case = format!("{children:?}; {sql}");
                assert_eq!(e.sqlstate, "23001", "{case}");
                let cv = constraint_violation(&e);
                assert_eq!(cv.constraint_name.as_deref(), Some("o_pid_fkey"), "{case}");
                assert_eq!(
                    cv.detail.as_deref(),
                    Some("Key (id)=(1) is referenced from table \"o\"."),
                    "{case}"
                );
            }
        }
    }
}

/// When a RESTRICT key fires after an earlier counted violation that a later
/// step of the same statement repairs, PostgreSQL reports the RESTRICT key.
/// When an earlier row's child-side violation is not repaired, PostgreSQL
/// reports that earlier row's violation instead of a later row's RESTRICT.
#[test]
fn foreign_key_restrict_respects_repairs_and_earlier_row_violations() {
    // Row 1 breaks NO ACTION (1 -> 99); row 2 repairs it (2 -> 1) and breaks
    // RESTRICT (2). Works both with and without RETURNING.
    for sql in [
        "UPDATE p SET id = CASE WHEN id = 1 THEN 99 ELSE 1 END",
        "UPDATE p SET id = CASE WHEN id = 1 THEN 99 ELSE 1 END RETURNING id",
    ] {
        let (_io, conn) = pg_connection();

        for stmt in [
            "CREATE TABLE p (id INT PRIMARY KEY)",
            "CREATE TABLE c (b INT REFERENCES p(id) ON UPDATE RESTRICT, \
             a INT REFERENCES p(id) ON UPDATE NO ACTION)",
            "INSERT INTO p VALUES (1), (2)",
            "INSERT INTO c VALUES (NULL, 1), (2, NULL)",
        ] {
            conn.execute(stmt).unwrap();
        }
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, "23001", "{sql}");
        let cv = constraint_violation(&e);
        assert_eq!(cv.constraint_name.as_deref(), Some("c_b_fkey"), "{sql}");
        assert_eq!(
            cv.detail.as_deref(),
            Some("Key (id)=(2) is referenced from table \"c\"."),
            "{sql}"
        );
    }

    // Row 1 breaks NO ACTION (1 -> 99), row 2 breaks RESTRICT (2 -> 20), and
    // row 3 repairs row 1 (3 -> 1).
    {
        let (_io, conn) = pg_connection();

        for stmt in [
            "CREATE TABLE p (id INT PRIMARY KEY)",
            "CREATE TABLE c (a INT REFERENCES p(id) ON UPDATE NO ACTION, \
             b INT REFERENCES p(id) ON UPDATE RESTRICT)",
            "INSERT INTO p VALUES (1), (2), (3)",
            "INSERT INTO c VALUES (1, NULL), (NULL, 2)",
        ] {
            conn.execute(stmt).unwrap();
        }
        let e = exec_err(
            &conn,
            "UPDATE p SET id = CASE WHEN id = 1 THEN 99 WHEN id = 2 THEN 20 ELSE 1 END",
        );
        assert_eq!(e.sqlstate, "23001");
        let cv = constraint_violation(&e);
        assert_eq!(cv.constraint_name.as_deref(), Some("c_b_fkey"));
        assert_eq!(
            cv.detail.as_deref(),
            Some("Key (id)=(2) is referenced from table \"c\".")
        );
    }

    // Row 1 breaks NO ACTION (1 -> 99), row 2 breaks RESTRICT (2 -> 20),
    // row 3 repairs row 1 (3 -> 1, returning the open count to zero), and
    // row 4 introduces a later missing-parent violation (qid = 88). Row 2's
    // RESTRICT still precedes row 4's violation.
    {
        let (_io, conn) = pg_connection();

        for stmt in [
            "CREATE TABLE q (id INT PRIMARY KEY)",
            "CREATE TABLE p (id INT PRIMARY KEY, qid INT REFERENCES q(id))",
            "CREATE TABLE c (a INT REFERENCES p(id) ON UPDATE NO ACTION, \
             b INT REFERENCES p(id) ON UPDATE RESTRICT)",
            "INSERT INTO q VALUES (1)",
            "INSERT INTO p VALUES (1, 1), (2, 1), (3, 1), (4, 1)",
            "INSERT INTO c VALUES (1, NULL), (NULL, 2)",
        ] {
            conn.execute(stmt).unwrap();
        }
        let e = exec_err(
            &conn,
            "UPDATE p SET id = CASE WHEN id = 1 THEN 99 WHEN id = 2 THEN 20 WHEN id = 3 THEN 1 ELSE id END, \
             qid = CASE WHEN id = 4 THEN 88 ELSE 1 END",
        );
        assert_eq!(e.sqlstate, "23001");
        let cv = constraint_violation(&e);
        assert_eq!(cv.constraint_name.as_deref(), Some("c_b_fkey"));
        assert_eq!(
            cv.detail.as_deref(),
            Some("Key (id)=(2) is referenced from table \"c\".")
        );
    }

    // Row 1 breaks child-side FK (qid = 99), row 2 breaks parent RESTRICT.
    // Row 1's violation comes first in PostgreSQL's trigger queue.
    {
        let (_io, conn) = pg_connection();

        for stmt in [
            "CREATE TABLE q (id INT PRIMARY KEY)",
            "CREATE TABLE m (id INT PRIMARY KEY, qid INT REFERENCES q(id))",
            "CREATE TABLE c (pid INT REFERENCES m(id) ON UPDATE RESTRICT)",
            "INSERT INTO q VALUES (1)",
            "INSERT INTO m VALUES (1, 1), (2, 1)",
            "INSERT INTO c VALUES (2)",
        ] {
            conn.execute(stmt).unwrap();
        }
        let e = exec_err(
            &conn,
            "UPDATE m SET id = id + 10, qid = CASE WHEN id = 1 THEN 99 ELSE 1 END",
        );
        assert_eq!(e.sqlstate, "23503");
        let cv = constraint_violation(&e);
        assert_eq!(cv.constraint_name.as_deref(), Some("m_qid_fkey"));
        assert_eq!(
            cv.detail.as_deref(),
            Some("Key (qid)=(99) is not present in table \"q\".")
        );
    }

    // CASCADE created 1st, RESTRICT created 2nd, NO ACTION created 3rd:
    // RESTRICT runs before NO ACTION and gives 23001.
    {
        let (_io, conn) = pg_connection();

        for stmt in [
            "CREATE TABLE p (id INT PRIMARY KEY)",
            "CREATE TABLE s (pid INT REFERENCES p(id) ON DELETE CASCADE)",
            "CREATE TABLE o (pid INT REFERENCES p(id) ON DELETE RESTRICT)",
            "CREATE TABLE n (pid INT REFERENCES p(id) ON DELETE NO ACTION)",
            "INSERT INTO p VALUES (1)",
            "INSERT INTO s VALUES (1)",
            "INSERT INTO o VALUES (1)",
            "INSERT INTO n VALUES (1)",
        ] {
            conn.execute(stmt).unwrap();
        }
        let e = exec_err(&conn, "DELETE FROM p");
        assert_eq!(e.sqlstate, "23001");
        let cv = constraint_violation(&e);
        assert_eq!(cv.constraint_name.as_deref(), Some("o_pid_fkey"));
        assert_eq!(
            cv.detail.as_deref(),
            Some("Key (id)=(1) is referenced from table \"o\".")
        );
    }

    // CASCADE created 1st, NO ACTION created 2nd, RESTRICT created 3rd:
    // NO ACTION precedes RESTRICT, so SQLSTATE stays 23503 (not 23001).
    {
        let (_io, conn) = pg_connection();

        for stmt in [
            "CREATE TABLE p (id INT PRIMARY KEY)",
            "CREATE TABLE s (pid INT REFERENCES p(id) ON DELETE CASCADE)",
            "CREATE TABLE n (pid INT REFERENCES p(id) ON DELETE NO ACTION)",
            "CREATE TABLE o (pid INT REFERENCES p(id) ON DELETE RESTRICT)",
            "INSERT INTO p VALUES (1)",
            "INSERT INTO s VALUES (1)",
            "INSERT INTO n VALUES (1)",
            "INSERT INTO o VALUES (1)",
        ] {
            conn.execute(stmt).unwrap();
        }
        let e = exec_err(&conn, "DELETE FROM p");
        assert_eq!(e.sqlstate, "23503");
    }
}

#[test]
fn foreign_key_referenced_parent_key_shows_a_uuid_as_uuid_out_writes_it() {
    let (_io, conn) = pg_connection();

    for sql in [
        "CREATE TABLE parent (id uuid PRIMARY KEY)",
        "CREATE TABLE child (pid uuid REFERENCES parent(id))",
        "INSERT INTO parent VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')",
        "INSERT INTO child VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')",
    ] {
        conn.execute(sql).unwrap();
    }
    let e = exec_err(&conn, "DELETE FROM parent");
    assert_eq!(
        constraint_violation(&e).detail.as_deref(),
        Some(
            "Key (id)=(a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11) is still referenced from table \"child\"."
        )
    );
}

/// Each expected text is PostgreSQL 18's.
#[test]
fn constraint_details_show_uuid_boolean_and_array_values_as_output_text() {
    let (_io, conn) = pg_connection();
    for sql in [
        "CREATE TABLE t_pk (id uuid PRIMARY KEY)",
        "INSERT INTO t_pk VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')",
        "CREATE TABLE t_u (k INT PRIMARY KEY, id uuid UNIQUE)",
        "INSERT INTO t_u VALUES (1, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'), (2, 'b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')",
        // A column named `value` is not the `value` of a type.
        "CREATE TABLE t_ck (value INT, id uuid, n INT CHECK (n > 0))",
        "CREATE TABLE t_nn (id uuid, n INT NOT NULL, b uuid NOT NULL)",
        "CREATE TABLE t_arr (a INT[], ids uuid[], n INT CHECK (n > 0))",
        "CREATE TABLE t_bool (b boolean UNIQUE, bs boolean[], n INT CHECK (n > 0))",
        "INSERT INTO t_bool VALUES (true, NULL, 1)",
        "CREATE TABLE t_j (j jsonb UNIQUE)",
        "INSERT INTO t_j VALUES ('{\"a\":1}')",
        "CREATE TABLE t_ua (a INT[] UNIQUE)",
        "INSERT INTO t_ua VALUES ('{1,2}')",
    ] {
        conn.execute(sql).unwrap();
    }
    for (sql, detail) in [
        (
            "INSERT INTO t_pk VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')",
            "Key (id)=(a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11) already exists.",
        ),
        (
            "UPDATE t_u SET id = 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11' WHERE k = 2",
            "Key (id)=(a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11) already exists.",
        ),
        (
            "INSERT INTO t_u VALUES (1, 'c0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11') \
             ON CONFLICT (k) DO UPDATE SET id = 'b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
            "Key (id)=(b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11) already exists.",
        ),
        (
            "INSERT INTO t_ck VALUES (5, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 0)",
            "Failing row contains (5, a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11, 0).",
        ),
        (
            "INSERT INTO t_nn VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', NULL, 'b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')",
            "Failing row contains (a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11, null, b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11).",
        ),
        (
            "INSERT INTO t_nn VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 1, NULL)",
            "Failing row contains (a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11, 1, null).",
        ),
        (
            "INSERT INTO t_bool VALUES (true, NULL, 1)",
            "Key (b)=(t) already exists.",
        ),
        (
            "INSERT INTO t_bool VALUES (false, '{t,f}', 0)",
            "Failing row contains (f, {t,f}, 0).",
        ),
        (
            "INSERT INTO t_arr VALUES ('{3}', '{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}', 0)",
            "Failing row contains ({3}, {a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}, 0).",
        ),
        (
            "INSERT INTO t_j VALUES ('{\"a\":1}')",
            "Key (j)=({\"a\": 1}) already exists.",
        ),
        (
            "INSERT INTO t_ua VALUES ('{1,2}')",
            "Key (a)=({1,2}) already exists.",
        ),
    ] {
        let e = exec_err(&conn, sql);
        assert_eq!(constraint_violation(&e).detail.as_deref(), Some(detail), "{sql}");
    }
}

/// A BEFORE INSERT trigger reads NULL in NEW for a key that the statement does not give, and
/// the statement checks the key after the triggers. The expected text is PostgreSQL 18's.
#[test]
fn not_null_detail_shows_the_null_key_that_a_before_insert_trigger_read() {
    let (_io, conn) = pg_connection();
    for sql in [
        "CREATE TABLE t (id int PRIMARY KEY, b int)",
        "CREATE FUNCTION copy_id() RETURNS trigger LANGUAGE plpgsql \
         AS $$ BEGIN NEW.b := COALESCE(NEW.id, 0); RETURN NEW; END $$",
        "CREATE TRIGGER t_copy BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION copy_id()",
    ] {
        conn.execute(sql).unwrap();
    }
    let e = exec_err(&conn, "INSERT INTO t (b) VALUES (5)");
    assert_eq!(e.sqlstate, "23502", "{e}");
    assert_eq!(
        constraint_violation(&e).detail.as_deref(),
        Some("Failing row contains (null, 0).")
    );
}

/// Values longer than 64 bytes are cut. Each expected text is PostgreSQL 18's.
#[test]
fn constraint_details_write_values_with_the_output_function_of_their_type() {
    let (_io, conn) = pg_connection();
    for sql in [
        "CREATE TABLE t_ia (id int PRIMARY KEY, a int[] CHECK (cardinality(a) < 2))",
        "CREATE TABLE t_ta (id int PRIMARY KEY, b text[] CHECK (cardinality(b) < 2))",
        "CREATE TABLE t_row (id int PRIMARY KEY, c text CHECK (length(c) < 5), \
         d timestamp, e numeric, f float8, g bool, h bytea, j jsonb)",
        "CREATE TABLE t_key (a timestamp PRIMARY KEY)",
        "INSERT INTO t_key VALUES ('2024-01-02')",
    ] {
        conn.execute(sql).unwrap();
    }
    let long_array = (1000..1031)
        .map(|n| n.to_string())
        .collect::<Vec<_>>()
        .join(",");
    let insert_long_array = format!("INSERT INTO t_ia VALUES (1, '{{{long_array}}}')");
    for (sql, detail) in [
        (
            "INSERT INTO t_ia VALUES (1, ARRAY[1,2,3])",
            "Failing row contains (1, {1,2,3}).",
        ),
        (
            insert_long_array.as_str(),
            "Failing row contains (1, {1000,1001,1002,1003,1004,1005,1006,1007,1008,1009,1010,1011,101...).",
        ),
        (
            "INSERT INTO t_ta VALUES (1, ARRAY['x y', NULL, 'q\"', '', 'NULL'])",
            "Failing row contains (1, {\"x y\",NULL,\"q\\\"\",\"\",\"NULL\"}).",
        ),
        (
            "INSERT INTO t_row VALUES (1, repeat('x', 100), '2024-01-02 03:04:05', 1.50, \
             0.1, true, '\\x01ff', '{\"a\":1}')",
            "Failing row contains (1, xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx..., \
             2024-01-02 03:04:05, 1.50, 0.1, t, \\x01ff, {\"a\": 1}).",
        ),
        // A cut keeps whole characters: 32 characters of 2 bytes.
        (
            "INSERT INTO t_row VALUES (1, repeat('é', 40), NULL, NULL, 1e20, false, NULL, NULL)",
            "Failing row contains (1, éééééééééééééééééééééééééééééééé..., null, null, 1e+20, f, \
             null, null).",
        ),
        (
            "INSERT INTO t_key VALUES ('2024-01-02')",
            "Key (a)=(2024-01-02 00:00:00) already exists.",
        ),
    ] {
        let e = exec_err(&conn, sql);
        assert_eq!(constraint_violation(&e).detail.as_deref(), Some(detail), "{sql}");
    }
}

/// Also a table with no array column. Expected texts are PostgreSQL 18.7's with TimeZone UTC.
#[test]
fn constraint_details_show_uuid_numeric_and_timestamptz_values_as_output_text() {
    let (_io, conn) = pg_connection();
    for sql in [
        "SET timezone = 'UTC'",
        "CREATE TABLE t_nn (id uuid, amount numeric(10,2), at timestamptz, n int NOT NULL)",
        "CREATE TABLE t_nn2 (id uuid NOT NULL, amount numeric NOT NULL, at timestamptz NOT NULL)",
        "CREATE TABLE t_ck (id uuid, amount numeric(10,2) CHECK (amount > 0), \
         at timestamptz CHECK (at > '2000-01-01 00:00:00+00'), \
         CONSTRAINT id_set CHECK (id <> '00000000-0000-0000-0000-000000000000'))",
        "INSERT INTO t_ck VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 1.5, '2024-01-02 03:04:05+00')",
        "CREATE TABLE t_u (id uuid UNIQUE, amount numeric(10,2) UNIQUE, at timestamptz UNIQUE)",
        "INSERT INTO t_u VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 1.50, '2024-01-02 03:04:05+00')",
        "INSERT INTO t_u VALUES ('b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 2, '2025-01-02 03:04:05+00')",
        "CREATE TABLE t_u3 (id uuid, amount numeric, at timestamptz, UNIQUE (id, amount, at))",
        "INSERT INTO t_u3 VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 1.50, '2024-01-02 03:04:05+00')",
    ] {
        conn.execute(sql).unwrap();
    }
    for (sql, detail) in [
        // NOT NULL.
        (
            "INSERT INTO t_nn VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 1.5, '2024-01-02 03:04:05+00', NULL)",
            "Failing row contains (a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11, 1.50, 2024-01-02 03:04:05+00, null).",
        ),
        (
            "INSERT INTO t_nn VALUES (NULL, NULL, NULL, NULL)",
            "Failing row contains (null, null, null, null).",
        ),
        (
            "INSERT INTO t_nn2 VALUES (NULL, 12.340, '2024-01-02 03:04:05.5+02')",
            "Failing row contains (null, 12.340, 2024-01-02 01:04:05.5+00).",
        ),
        (
            "INSERT INTO t_nn2 VALUES ('A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11', NULL, '2024-01-02 03:04:05.5+02')",
            "Failing row contains (a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11, null, 2024-01-02 01:04:05.5+00).",
        ),
        (
            "INSERT INTO t_nn2 VALUES ('A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11', 12.340, NULL)",
            "Failing row contains (a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11, 12.340, null).",
        ),
        // CHECK.
        (
            "INSERT INTO t_ck VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', -1.5, '2024-01-02 03:04:05+00')",
            "Failing row contains (a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11, -1.50, 2024-01-02 03:04:05+00).",
        ),
        (
            "INSERT INTO t_ck VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 1.5, '1999-12-31 23:59:59+00')",
            "Failing row contains (a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11, 1.50, 1999-12-31 23:59:59+00).",
        ),
        (
            "INSERT INTO t_ck VALUES ('00000000-0000-0000-0000-000000000000', 1.5, '2024-01-02 03:04:05+00')",
            "Failing row contains (00000000-0000-0000-0000-000000000000, 1.50, 2024-01-02 03:04:05+00).",
        ),
        (
            "UPDATE t_ck SET amount = -2",
            "Failing row contains (a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11, -2.00, 2024-01-02 03:04:05+00).",
        ),
        // Unique. The key is the new row's.
        (
            "INSERT INTO t_u VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 3, '2026-01-02 03:04:05+00')",
            "Key (id)=(a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11) already exists.",
        ),
        (
            "INSERT INTO t_u VALUES ('c0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 1.5, '2026-01-02 03:04:05+00')",
            "Key (amount)=(1.50) already exists.",
        ),
        (
            "INSERT INTO t_u VALUES ('c0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 3, '2024-01-02 05:04:05+02')",
            "Key (at)=(2024-01-02 03:04:05+00) already exists.",
        ),
        (
            "UPDATE t_u SET amount = 1.5 WHERE amount = 2",
            "Key (amount)=(1.50) already exists.",
        ),
        (
            "INSERT INTO t_u3 VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 1.5, '2024-01-02 03:04:05+00')",
            "Key (id, amount, at)=(a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11, 1.5, 2024-01-02 03:04:05+00) already exists.",
        ),
    ] {
        let e = exec_err(&conn, sql);
        assert_eq!(constraint_violation(&e).detail.as_deref(), Some(detail), "{sql}");
    }
}

#[test]
fn foreign_key_details_show_a_uuid_as_uuid_out_writes_it() {
    let (_io, conn) = pg_connection();

    for sql in [
        "CREATE TABLE parent (id uuid PRIMARY KEY)",
        "CREATE TABLE child (id INT PRIMARY KEY, pid uuid REFERENCES parent(id))",
        "INSERT INTO parent VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')",
        "INSERT INTO child VALUES (1, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')",
    ] {
        conn.execute(sql).unwrap();
    }
    let detail =
        "Key (pid)=(b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11) is not present in table \"parent\".";
    for sql in [
        "INSERT INTO child VALUES (2, 'b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')",
        "UPDATE child SET pid = 'b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
    ] {
        let e = exec_err(&conn, sql);
        assert_eq!(
            constraint_violation(&e).detail.as_deref(),
            Some(detail),
            "{sql}"
        );
    }
}

#[test]
fn zero_divisors_raise_postgres_errors() {
    let (_pg_io, pg) = pg_connection();
    for sql in [
        "SELECT 1 / 0",
        "SELECT 1 % 0",
        "SELECT 1 / 0.0",
        "SELECT 1.5 / 0",
        "SELECT 1 / '0'",
    ] {
        let error = exec_err(&pg, sql);
        assert_eq!(error.sqlstate, "22012", "{sql}");
    }
    for sql in ["SELECT NULL / 0", "SELECT NULL % 0"] {
        let mut stmt = pg.prepare(sql).unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![Value::Null]],
            "{sql}"
        );
    }
}

#[test]
fn runtime_error_in_explicit_transaction_aborts_it() {
    let (_io, conn) = pg_connection();
    conn.execute("BEGIN").unwrap();
    let _err = exec_err(&conn, "SELECT 1/0");
    let e = exec_err(&conn, "SELECT 1");
    assert_eq!(
        e.sqlstate, "25P02",
        "statements after a runtime error in an explicit tx must return 25P02"
    );
    assert_eq!(
        e.message,
        "current transaction is aborted, commands ignored until end of transaction block"
    );
    conn.execute("ROLLBACK").unwrap();
    conn.execute("SELECT 1").unwrap();
}

#[test]
fn commit_of_aborted_transaction_rolls_back() {
    use std::sync::atomic::Ordering::Relaxed;
    use turso_core::IO;

    let io = Arc::new(CountedYieldIO::default());
    let db = turso_pg::open_database_with_io(
        io.clone(),
        "aborted-block.db",
        OpenFlags::default(),
        DatabaseOpts::new(),
    )
    .unwrap();
    let conn = Connection::connect(&db).unwrap();
    conn.execute("CREATE TABLE t (id INT PRIMARY KEY)").unwrap();
    let waker = std::task::Waker::from(Arc::new(WakeCounter::default()));
    for sql in ["COMMIT", "ROLLBACK"] {
        let mut end = conn.prepare(sql).unwrap();
        conn.execute("BEGIN; INSERT INTO t VALUES (1)").unwrap();
        assert_eq!(exec_err(&conn, "SELECT 1/0").sqlstate, "22012");
        loop {
            let before = io.steps.load(Relaxed);
            let result = end.step_with_waker(&waker).unwrap();
            assert_eq!(
                io.steps.load(Relaxed),
                before,
                "aborted block cleanup pumped I/O"
            );
            match result {
                StepResult::Done => break,
                StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                    assert_eq!(conn.transaction_state(), TransactionState::Aborted);
                    assert_eq!(end.command_tag_override(), None);
                    io.step().unwrap();
                }
                other => panic!("unexpected result: {other:?}"),
            }
        }
        assert_eq!(
            end.command_tag_override(),
            (sql == "COMMIT").then_some("ROLLBACK")
        );
        assert_eq!(conn.transaction_state(), TransactionState::Idle);
        assert_eq!(
            conn.prepare("SELECT COUNT(*) FROM t")
                .unwrap()
                .run_collect_rows()
                .unwrap()[0][0],
            Value::from_i64(0)
        );
        end.reset().unwrap();
        conn.execute("BEGIN; INSERT INTO t VALUES (2)").unwrap();
        drive_prerequisites(&io, &mut end).unwrap();
        assert_eq!(end.command_tag_override(), None);
        let count = if sql == "COMMIT" { 1 } else { 0 };
        assert_eq!(
            conn.prepare("SELECT COUNT(*) FROM t")
                .unwrap()
                .run_collect_rows()
                .unwrap()[0][0],
            Value::from_i64(count)
        );
        conn.execute("DELETE FROM t").unwrap();
    }
}

#[test]
fn syntax_error_aborts_transaction() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t (id INT)").unwrap();
    conn.execute("BEGIN").unwrap();
    assert!(conn.execute("SELCT 1").is_err());
    let e = exec_err(&conn, "INSERT INTO t VALUES (1)");
    assert_eq!(e.sqlstate, "25P02", "a syntax error must abort the block");
    conn.execute("ROLLBACK").unwrap();
    let mut stmt = conn.prepare("SELECT COUNT(*) FROM t").unwrap();
    assert_eq!(stmt.run_collect_rows().unwrap()[0][0], Value::from_i64(0));
}

#[test]
fn execute_in_an_aborted_transaction_fails_with_25p02() {
    let (_io, conn) = pg_connection();
    conn.execute("BEGIN").unwrap();
    assert!(conn.prepare("SELCT 1").is_err());
    let e = exec_err(&conn, "EXECUTE nothing");
    assert_eq!(e.sqlstate, "25P02");
    conn.execute("ROLLBACK").unwrap();
}

#[test]
fn execute_reports_the_command_tag_of_the_prepared_statement() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t (id INT)").unwrap();
    conn.execute("PREPARE ins AS INSERT INTO t VALUES (1)")
        .unwrap();
    let stmt = conn.prepare("EXECUTE ins").unwrap();
    assert_eq!(
        stmt.executed_command_tag(),
        Some(turso_pg_parser::cmdtag::CommandTag::Insert)
    );
}

/// PostgreSQL computes the arguments of EXECUTE each time the statement runs, and not
/// when it is only prepared.
#[test]
fn execute_computes_its_arguments_on_each_run() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE SEQUENCE s").unwrap();
    conn.execute("PREPARE p(bigint) AS SELECT $1, $1").unwrap();
    drop(conn.prepare("EXECUTE p(nextval('s'))").unwrap());
    let mut stmt = conn.prepare("EXECUTE p(nextval('s'))").unwrap();
    let one = Value::from_i64(1);
    assert_eq!(stmt.run_collect_rows().unwrap(), [[one.clone(), one]]);
    stmt.reset().unwrap();
    let two = Value::from_i64(2);
    assert_eq!(stmt.run_collect_rows().unwrap(), [[two.clone(), two]]);
}

#[test]
fn an_execute_argument_that_fails_aborts_the_transaction() {
    let (_io, conn) = pg_connection();
    conn.execute("PREPARE p(int) AS SELECT $1").unwrap();
    conn.execute("BEGIN").unwrap();
    let e = exec_err(&conn, "EXECUTE p(3000000000)");
    assert_eq!(e.sqlstate, "22003");
    let e = exec_err(&conn, "SELECT 1");
    assert_eq!(e.sqlstate, "25P02");
    conn.execute("ROLLBACK").unwrap();
}

#[test]
fn prepare_of_a_write_in_a_read_only_transaction_fails_at_execute() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t (id INT)").unwrap();
    conn.execute("BEGIN READ ONLY").unwrap();
    conn.execute("PREPARE p AS INSERT INTO t VALUES (1)")
        .unwrap();
    assert!(conn.prepare("EXECUTE p").is_err());
    conn.execute("ROLLBACK").unwrap();
}

#[test]
fn unknown_table_error_at_prepare_aborts_transaction() {
    let (_io, conn) = pg_connection();
    conn.execute("BEGIN").unwrap();
    assert!(conn.prepare("SELECT * FROM nonexistent").is_err());
    let e = exec_err(&conn, "SELECT 1");
    assert_eq!(e.sqlstate, "25P02", "a prepare error must abort the block");
    conn.execute("ROLLBACK").unwrap();
    conn.execute("SELECT 1").unwrap();
}

#[test]
fn statement_prepared_before_the_error_is_rejected_after_it() {
    let (_io, conn) = pg_connection();
    conn.execute("BEGIN").unwrap();
    let mut stmt = conn.prepare("SELECT 1").unwrap();
    let _err = exec_err(&conn, "SELECT 1/0");
    let e = stmt.run_collect_rows().unwrap_err();
    assert_eq!(
        e.sqlstate, "25P02",
        "executing a statement prepared before the error must be rejected too"
    );
    conn.execute("ROLLBACK").unwrap();
    stmt.reset().unwrap();
    stmt.run_collect_rows().unwrap();
}

#[test]
fn failing_insert_aborts_the_block_and_rollback_recovers() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t (x INT)").unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    assert_eq!(
        exec_err(&conn, "INSERT INTO t VALUES (1/0)").sqlstate,
        "22012"
    );
    assert_eq!(
        exec_err(&conn, "SELECT 1").sqlstate,
        "25P02",
        "a failed write must abort the block like any other error"
    );
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(conn.transaction_state(), TransactionState::Idle);
    let mut stmt = conn.prepare("SELECT COUNT(*) FROM t").unwrap();
    assert_eq!(stmt.run_collect_rows().unwrap()[0][0], Value::from_i64(0));
}

#[test]
fn rollback_to_savepoint_recovers_aborted_transaction() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t (id INT PRIMARY KEY)").unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    conn.execute("SAVEPOINT a").unwrap();
    let _err = exec_err(&conn, "INSERT INTO t VALUES (1)");
    assert_eq!(conn.transaction_state(), TransactionState::Aborted);
    conn.execute("ROLLBACK TO SAVEPOINT a").unwrap();
    assert_eq!(
        conn.transaction_state(),
        TransactionState::Active,
        "ROLLBACK TO SAVEPOINT must return the block to normal"
    );
    conn.execute("INSERT INTO t VALUES (2)").unwrap();
    conn.execute("COMMIT").unwrap();
    let mut stmt = conn.prepare("SELECT COUNT(*) FROM t").unwrap();
    assert_eq!(stmt.run_collect_rows().unwrap()[0][0], Value::from_i64(2));
}

#[test]
fn interrupted_statement_aborts_the_block() {
    // A query timeout interrupts the statement; the core reports that as
    // StepResult::Interrupt rather than an error, but PostgreSQL treats
    // cancellation as an ordinary error that aborts the block.
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t (x INT)").unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    let mut stmt = conn.prepare("SELECT x FROM t").unwrap();
    stmt.set_query_timeout_override(Some(Some(std::time::Duration::from_nanos(1))));
    assert!(matches!(stmt.step(), Ok(StepResult::Interrupt)));
    assert_eq!(
        conn.transaction_state(),
        TransactionState::Aborted,
        "query cancellation is an ordinary error in PostgreSQL and aborts the block"
    );
    assert_eq!(exec_err(&conn, "SELECT 1").sqlstate, "25P02");
    conn.execute("ROLLBACK").unwrap();
    conn.execute("SELECT 1").unwrap();
}

#[test]
fn a_timeout_and_a_cancel_have_the_messages_of_postgres() {
    // PostgreSQL 18.7: a timeout gives 57014 "canceling statement due to statement timeout", and
    // a cancel gives 57014 "canceling statement due to user request".
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t (x INT)").unwrap();
    conn.execute("INSERT INTO t VALUES (1)").unwrap();

    let mut stmt = conn.prepare("SELECT x FROM t").unwrap();
    stmt.set_query_timeout_override(Some(Some(std::time::Duration::from_nanos(1))));
    let error = stmt.run_ignore_rows().unwrap_err();
    assert_eq!(
        (error.sqlstate.as_str(), error.message.as_str()),
        ("57014", "canceling statement due to statement timeout")
    );

    let mut stmt = conn.prepare("SELECT x FROM t").unwrap();
    stmt.interrupt();
    let error = stmt.run_ignore_rows().unwrap_err();
    assert_eq!(
        (error.sqlstate.as_str(), error.message.as_str()),
        ("57014", "canceling statement due to user request")
    );
}

#[test]
fn a_write_in_a_read_only_transaction_names_its_command() {
    // PostgreSQL 18.7: `BEGIN READ ONLY; CREATE TEMP SEQUENCE s` fails with 25006 "cannot execute
    // CREATE SEQUENCE in a read-only transaction". DML names its command the same way.
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t (x INT)").unwrap();
    for (sql, command) in [
        ("INSERT INTO t VALUES (1)", "INSERT"),
        ("UPDATE t SET x = 2", "UPDATE"),
        ("DELETE FROM t", "DELETE"),
        ("CREATE SEQUENCE s", "CREATE SEQUENCE"),
    ] {
        conn.execute("BEGIN READ ONLY").unwrap();
        let error = exec_err(&conn, sql);
        assert_eq!(
            (error.sqlstate.as_str(), error.message.as_str()),
            (
                "25006",
                format!("cannot execute {command} in a read-only transaction").as_str()
            ),
            "{sql}"
        );
        conn.execute("ROLLBACK").unwrap();
    }
}

#[test]
fn error_in_autocommit_does_not_abort_the_session() {
    let (_io, conn) = pg_connection();
    let _err = exec_err(&conn, "SELECT 1/0");
    assert_eq!(conn.transaction_state(), TransactionState::Idle);
    conn.execute("SELECT 1").unwrap();
}

#[test]
fn second_error_keeps_the_transaction_aborted() {
    let (_io, conn) = pg_connection();
    conn.execute("BEGIN").unwrap();
    let _err = exec_err(&conn, "SELECT 1/0");
    assert_eq!(exec_err(&conn, "SELECT 1").sqlstate, "25P02");
    assert_eq!(exec_err(&conn, "SELECT 2").sqlstate, "25P02");
    assert_eq!(conn.transaction_state(), TransactionState::Aborted);
    conn.execute("ROLLBACK").unwrap();
    conn.execute("SELECT 1").unwrap();
}

#[test]
fn commit_of_aborted_transaction_reports_the_rollback_tag() {
    let (_io, conn) = pg_connection();
    conn.execute("BEGIN").unwrap();
    let _err = exec_err(&conn, "SELECT 1/0");
    let mut commit = conn.prepare("COMMIT").unwrap();
    assert_eq!(commit.command_tag_override(), None);
    commit.run_ignore_rows().unwrap();
    assert_eq!(
        commit.command_tag_override(),
        Some("ROLLBACK"),
        "COMMIT that ended an aborted block must report ROLLBACK"
    );
    assert_eq!(conn.transaction_state(), TransactionState::Idle);

    conn.execute("BEGIN").unwrap();
    let mut commit = conn.prepare("COMMIT").unwrap();
    commit.run_ignore_rows().unwrap();
    assert_eq!(
        commit.command_tag_override(),
        None,
        "a normal COMMIT keeps its own tag"
    );
}

#[test]
fn aborted_commit_never_reports_success_with_transaction_still_open() {
    // An unfinished statement makes the core reject ROLLBACK with
    // "SQL statements in progress". COMMIT on the aborted block must then
    // fail and leave the block aborted — reporting success while the
    // transaction is still open would let a later COMMIT persist it.
    let (io, conn) = pg_connection();
    conn.execute("CREATE TABLE t(x INT)").unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO t VALUES(1)").unwrap();

    let mut writer = conn.prepare("INSERT INTO t VALUES(2) RETURNING x").unwrap();
    loop {
        match writer.step().unwrap() {
            StepResult::Row => break,
            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => io.step().unwrap(),
            other => panic!("expected a returned row, got {other:?}"),
        }
    }

    assert!(conn.execute("SELECT 1/0").is_err());

    let result = conn.execute("COMMIT");
    assert!(
        result.is_err() || conn.inner().get_auto_commit(),
        "COMMIT reported success, but the aborted transaction is still open"
    );
    assert_eq!(
        conn.transaction_state(),
        TransactionState::Aborted,
        "the block must stay aborted while it cannot be rolled back"
    );

    // Finishing the statement unblocks the rollback; COMMIT then ends the
    // block and nothing from it survives.
    drop(writer);
    conn.execute("COMMIT").unwrap();
    assert_eq!(conn.transaction_state(), TransactionState::Idle);
    let mut stmt = conn.prepare("SELECT COUNT(*) FROM t").unwrap();
    assert_eq!(stmt.run_collect_rows().unwrap()[0][0], Value::from_i64(0));
}

#[test]
fn copy_to_stdout_is_rejected_while_aborted() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t (x INT)").unwrap();
    conn.execute("BEGIN").unwrap();
    // A COPY prepared before the error is rejected at execution.
    let spec = turso_pg_parser::copy::parse_copy_to_stdout("COPY t TO STDOUT")
        .unwrap()
        .unwrap();
    let mut prepared_before = conn.prepare_copy_to_stdout(&spec).unwrap();
    let _err = exec_err(&conn, "SELECT 1/0");
    let e = prepared_before.run_collect_rows().unwrap_err();
    assert_eq!(e.sqlstate, "25P02", "COPY must respect the aborted block");
    // Preparing a COPY while aborted is rejected outright.
    let e = conn.prepare_copy_to_stdout(&spec).err().unwrap();
    assert_eq!(e.sqlstate, "25P02");
    conn.execute("ROLLBACK").unwrap();
}

#[test]
fn copy_text_encoding_returns_one_record_per_row() {
    use std::sync::atomic::Ordering::Relaxed;
    use turso_core::IO;

    let io = Arc::new(CountedYieldIO::default());
    let db = turso_pg::open_database_with_io(
        io.clone(),
        "copy-encoding.db",
        OpenFlags::default(),
        DatabaseOpts::new(),
    )
    .unwrap();
    let conn = Connection::connect(&db).unwrap();
    conn.execute("CREATE TABLE t (b BOOLEAN, n BIGINT, f FLOAT8, s TEXT, a INT[], z TIMESTAMPTZ, ts TIMESTAMP, data BYTEA)").unwrap();
    conn.execute(r#"INSERT INTO t VALUES
        (true, -17, 1.25, E'\\N\t\n\r\b\f\013é', ARRAY[2,7], '2026-10-31 12:34:56', '2026-10-31 12:34:56', NULL),
        (false, 0, 1e100, '', ARRAY[]::INT[], NULL, NULL, NULL),
        (NULL, NULL, -1e-100, NULL, NULL, NULL, NULL, NULL)"#).unwrap();
    let mut update = conn
        .prepare("UPDATE t SET data = $1 WHERE n = -17")
        .unwrap();
    update
        .bind_at(
            std::num::NonZero::new(1).unwrap(),
            Value::from_slice(&[0, 255]).unwrap(),
        )
        .unwrap();
    update.run_ignore_rows().unwrap();
    // PostgreSQL has no PRAGMA, so call core's checkpoint directly.
    conn.inner()
        .checkpoint(turso_core::CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })
        .unwrap();
    conn.inner().get_pager().clear_page_cache(false);
    let mut stmt = conn.prepare("COPY t TO STDOUT").unwrap();
    let encoder = turso_pg::CopyTextEncoder::new(&stmt);
    let expected = [
        "t\t-17\t1.25\t\\\\N\\t\\n\\r\\b\\f\\vé\t{2,7}\t2026-10-31 12:34:56+00\t2026-10-31 12:34:56\t\\\\x00ff\n",
        "f\t0\t1e+100\t\t{}\t\\N\t\\N\t\\N\n",
        "\\N\t\\N\t-1e-100\t\\N\t\\N\t\\N\t\\N\t\\N\n",
    ];
    let mut rows = 0;
    let mut yields = 0;
    let mut output = Vec::new();
    loop {
        let before = io.steps.load(Relaxed);
        let result = stmt.step().unwrap();
        assert_eq!(io.steps.load(Relaxed), before, "COPY pumped I/O");
        match result {
            StepResult::Row => {
                output.clear();
                encoder
                    .encode_row(stmt.row().unwrap(), &mut output)
                    .unwrap();
                assert_eq!(output, expected[rows].as_bytes());
                assert_eq!(io.steps.load(Relaxed), before, "encoding pumped I/O");
                rows += 1;
            }
            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                yields += 1;
                io.step().unwrap();
            }
            StepResult::Done => break,
            other => panic!("unexpected COPY result: {other:?}"),
        }
    }
    assert_eq!(rows, expected.len());
    assert!(yields > 0);
}

#[test]
fn embedded_copy_returns_values_in_column_order() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE SCHEMA exports").unwrap();
    conn.execute("CREATE TABLE exports.items (id INT, name TEXT, enabled BOOLEAN)")
        .unwrap();
    conn.execute("SET search_path TO exports").unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO items VALUES (7, E'a\tb', true), (19, NULL, false)")
        .unwrap();

    for sql in [
        "COPY items (name, enabled, id) TO STDOUT",
        "COPY exports.items (name, enabled, id) TO STDOUT WITH (FORMAT text)",
    ] {
        let mut stmt = conn.prepare(sql).unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![
                vec![
                    Value::from_text("a\tb"),
                    Value::from_i64(1),
                    Value::from_i64(7)
                ],
                vec![Value::Null, Value::from_i64(0), Value::from_i64(19)],
            ],
            "{sql}"
        );
        assert_eq!(conn.transaction_state(), TransactionState::Active);
    }

    assert!(conn
        .prepare("COPY items TO STDOUT WITH (FORMAT csv)")
        .is_err());
    assert_eq!(conn.transaction_state(), TransactionState::Aborted);
    let error = conn.prepare("COPY items TO STDOUT").err().unwrap();
    assert_eq!(error.sqlstate, "25P02");
    conn.execute("ROLLBACK").unwrap();
    let mut stmt = conn.prepare("COPY items TO STDOUT").unwrap();
    assert!(stmt.run_collect_rows().unwrap().is_empty());
}

#[test]
fn and_chain_is_rejected_in_every_transaction_state() {
    // PostgreSQL's COMMIT/ROLLBACK AND CHAIN ends the transaction and starts
    // a new one with the same characteristics — on an aborted block too
    // (xact.c, the chain handling in the abort paths). The frontend does not
    // support chaining, so both forms must be rejected in every state rather
    // than silently dropping the chain; in particular, a rejected chained
    // COMMIT must leave an aborted block aborted.
    //
    // Implementing AND CHAIN makes this test fail. When that happens, the
    // aborted-block redirect (TxRole::Commit/Rollback in statement.rs
    // tx_gate) must also start the chained transaction, and this test must
    // assert that behavior instead.
    let (_io, conn) = pg_connection();
    conn.execute("BEGIN").unwrap();
    let e = exec_err(&conn, "COMMIT AND CHAIN");
    assert_eq!(e.sqlstate, "0A000", "{e:?}");
    assert_eq!(
        conn.transaction_state(),
        TransactionState::Aborted,
        "the rejected statement is an error inside the block, aborting it"
    );
    let e = exec_err(&conn, "ROLLBACK AND CHAIN");
    assert_eq!(e.sqlstate, "0A000", "{e:?}");
    assert_eq!(
        conn.transaction_state(),
        TransactionState::Aborted,
        "a rejected chained ROLLBACK must not end the aborted block"
    );
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(conn.transaction_state(), TransactionState::Idle);
}

#[test]
fn preparing_commit_while_aborted_has_no_side_effects() {
    let (_io, conn) = pg_connection();
    conn.execute("BEGIN").unwrap();
    let _err = exec_err(&conn, "SELECT 1/0");
    let stmt = conn.prepare("COMMIT").unwrap();
    drop(stmt);
    assert_eq!(
        conn.transaction_state(),
        TransactionState::Aborted,
        "preparing COMMIT without executing it must not end the block"
    );
    assert_eq!(exec_err(&conn, "SELECT 1").sqlstate, "25P02");
    conn.execute("ROLLBACK").unwrap();
}

#[test]
fn failed_commit_returns_the_session_to_idle() {
    // A schema change committed by another connection makes this
    // connection's COMMIT fail with a schema conflict.
    let io = Arc::new(CountedYieldIO::default());
    let db = turso_pg::open_database_with_io(
        io.clone(),
        "failed-commit.db",
        OpenFlags::default(),
        DatabaseOpts::new(),
    )
    .unwrap();
    let conn = Connection::connect(&db).unwrap();
    let ddl_conn = Connection::connect(&db).unwrap();
    conn.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO t VALUES (2, 0)").unwrap();
    ddl_conn.execute("ALTER TABLE t ADD COLUMN w INT").unwrap();
    let mut commit = conn.prepare("COMMIT").unwrap();
    let e = drive_prerequisites(&io, &mut commit).unwrap_err();
    assert_eq!(e.sqlstate, "40001");
    assert_eq!(
        conn.transaction_state(),
        TransactionState::Idle,
        "a failed COMMIT rolls back and goes idle, it does not abort the session"
    );
    conn.execute("SELECT 1").unwrap();
    let mut stmt = conn.prepare("SELECT COUNT(*) FROM t").unwrap();
    assert_eq!(
        stmt.run_collect_rows().unwrap()[0][0],
        Value::from_i64(0),
        "the failed transaction's insert must be rolled back"
    );
}

#[test]
fn transaction_rolled_back_by_the_core_still_reports_aborted() {
    // A write-write conflict makes the core roll the whole transaction back
    // on its own. The session must still be in the aborted state afterwards:
    // without it, later statements would silently run and commit in
    // autocommit while the client believes it is mid-transaction.
    let (_io, db) =
        turso_pg::open_database(":memory:", None, OpenFlags::default(), DatabaseOpts::new())
            .unwrap();
    let conn1 = Connection::connect(&db).unwrap();
    let conn2 = Connection::connect(&db).unwrap();
    conn1
        .execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
        .unwrap();
    conn1.execute("INSERT INTO t VALUES (1, 0)").unwrap();
    conn1.execute("BEGIN").unwrap();
    conn2.execute("BEGIN").unwrap();
    conn1.execute("UPDATE t SET v = 1 WHERE id = 1").unwrap();
    let _conflict = exec_err(&conn2, "UPDATE t SET v = 2 WHERE id = 1");
    assert!(
        conn2.inner().get_auto_commit(),
        "the conflict must have rolled the core transaction back already"
    );
    assert_eq!(conn2.transaction_state(), TransactionState::Aborted);
    assert_eq!(
        exec_err(&conn2, "INSERT INTO t VALUES (3, 3)").sqlstate,
        "25P02"
    );
    conn2.execute("ROLLBACK").unwrap();
    assert_eq!(conn2.transaction_state(), TransactionState::Idle);
    conn1.execute("COMMIT").unwrap();
}

#[test]
fn serial_prerequisites_yield_to_the_caller() {
    use turso_core::{IOResult, IO};

    for method in 0..4 {
        let io = Arc::new(CountedYieldIO::default());
        let db = turso_pg::open_database_with_io(
            io.clone(),
            "serial-yield.db",
            OpenFlags::default(),
            DatabaseOpts::new(),
        )
        .unwrap();
        let conn = Connection::connect(&db).unwrap();
        let mut stmt = conn
            .prepare("CREATE TABLE t (a SERIAL, b SERIAL, payload INT)")
            .unwrap();
        conn.inner()
            .set_yield_injector(Some(Arc::new(NthYield::new(4))));
        let wakes = Arc::new(WakeCounter::default());
        let waker = std::task::Waker::from(wakes.clone());
        let mut yields = 0;
        let mut explicit_yields = 0;
        loop {
            assert_eq!(stmt.result_kind(), turso_pg::StatementResultKind::Command);
            let before = io.steps.load(std::sync::atomic::Ordering::Relaxed);
            let result = match method {
                0 => stmt.step(),
                1 => stmt.step_with_waker(&waker),
                2 | 3 => {
                    let result = if method == 2 {
                        stmt.run_ignore_rows_nonblock()
                    } else {
                        stmt.run_with_row_callback_nonblock(|_| panic!("DDL returned a row"))
                    };
                    result.map(|result| match result {
                        IOResult::Done(()) => StepResult::Done,
                        IOResult::IO(completion) => {
                            assert!(completion.is_explicit_yield() || !completion.finished());
                            if completion.is_explicit_yield() {
                                StepResult::Yield
                            } else {
                                StepResult::IO
                            }
                        }
                    })
                }
                _ => unreachable!(),
            };
            assert_eq!(
                io.steps.load(std::sync::atomic::Ordering::Relaxed),
                before,
                "method {method} pumped I/O inside the nonblocking call"
            );
            let result = result.unwrap();
            match result {
                StepResult::Done => break,
                StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                    yields += 1;
                    if method < 2 {
                        let completion = stmt.io_completions().unwrap();
                        assert!(completion.is_explicit_yield() || !completion.finished());
                    }
                    if matches!(result, StepResult::Yield) {
                        explicit_yields += 1;
                    }
                    let before_wake = wakes.0.load(std::sync::atomic::Ordering::Relaxed);
                    io.step().unwrap();
                    if method == 1 && matches!(result, StepResult::IO) {
                        assert!(wakes.0.load(std::sync::atomic::Ordering::Relaxed) > before_wake);
                    }
                }
                other => panic!("unexpected result: {other:?}"),
            }
        }
        assert!(yields > 0);
        assert!(explicit_yields > 0);
        conn.inner().set_yield_injector(None);
        assert_eq!(conn.transaction_state(), TransactionState::Idle);
        conn.execute("INSERT INTO t (payload) VALUES (42)").unwrap();
        assert_eq!(
            conn.prepare("SELECT a, b FROM t")
                .unwrap()
                .run_collect_rows()
                .unwrap(),
            vec![vec![Value::from_i64(1), Value::from_i64(1)]]
        );
        assert_eq!(
            conn.prepare("SELECT sequencename FROM pg_sequences ORDER BY sequencename")
                .unwrap()
                .run_collect_rows()
                .unwrap(),
            vec![
                vec![Value::build_text("t_a_seq")],
                vec![Value::build_text("t_b_seq")]
            ]
        );
    }
}

#[test]
fn serial_prerequisites_clean_up_when_abandoned() {
    use turso_core::IO;

    for action in 0..3 {
        for pause_at in 1..200 {
            let io = Arc::new(CountedYieldIO::default());
            let db = turso_pg::open_database_with_io(
                io.clone(),
                "abandoned.db",
                OpenFlags::default(),
                DatabaseOpts::new(),
            )
            .unwrap();
            let conn = Connection::connect(&db).unwrap();
            conn.execute(
                "CREATE TABLE kept (v INT); BEGIN; INSERT INTO kept VALUES (42); SAVEPOINT user_sp",
            )
            .unwrap();
            let mut stmt = conn.prepare("CREATE TABLE t (a SERIAL, b SERIAL)").unwrap();
            let injector = Arc::new(NthYield::new(pause_at));
            conn.inner().set_yield_injector(Some(injector.clone()));
            let mut paused = false;
            loop {
                let before = io.steps.load(std::sync::atomic::Ordering::Relaxed);
                let result = stmt.step().unwrap();
                assert_eq!(io.steps.load(std::sync::atomic::Ordering::Relaxed), before);
                match result {
                    StepResult::Done => break,
                    StepResult::Yield
                        if injector.0.load(std::sync::atomic::Ordering::Relaxed) == 0 =>
                    {
                        paused = true;
                        break;
                    }
                    StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                        io.step().unwrap()
                    }
                    other => panic!("unexpected result: {other:?}"),
                }
            }
            conn.inner().set_yield_injector(None);
            if !paused {
                assert!(pause_at > 1);
                break;
            }
            match action {
                0 => drop(stmt),
                1 => {
                    stmt.reset().unwrap();
                    drop(stmt);
                }
                2 => {
                    stmt.interrupt();
                    let error = drive_prerequisites(&io, &mut stmt)
                        .expect_err(&format!("pause {pause_at}"));
                    assert_eq!(error.sqlstate, "57014", "pause {pause_at}: {error}");
                    assert_eq!(conn.transaction_state(), TransactionState::Aborted);
                    conn.execute("ROLLBACK TO SAVEPOINT user_sp").unwrap();
                }
                _ => unreachable!(),
            }
            assert_eq!(
                conn.transaction_state(),
                TransactionState::Active,
                "action {action}, pause {pause_at}"
            );
            assert!(
                conn.prepare("SELECT sequencename FROM pg_sequences")
                    .unwrap()
                    .run_collect_rows()
                    .unwrap()
                    .is_empty(),
                "action {action}, pause {pause_at}"
            );
            assert!(conn
                .prepare("SELECT tablename FROM pg_tables WHERE tablename = 't'")
                .unwrap()
                .run_collect_rows()
                .unwrap()
                .is_empty());
            conn.execute("COMMIT").unwrap();
            assert_eq!(
                conn.prepare("SELECT v FROM kept")
                    .unwrap()
                    .run_collect_rows()
                    .unwrap(),
                vec![vec![Value::from_i64(42)]]
            );
            assert!(pause_at < 199, "did not exhaust yield points");
        }
    }

    for read_completion in [false, true] {
        for reset in [false, true] {
            let io = Arc::new(CountedYieldIO::default());
            let db = turso_pg::open_database_with_io(
                io.clone(),
                "pending.db",
                OpenFlags::default(),
                DatabaseOpts::new(),
            )
            .unwrap();
            let conn = Connection::connect(&db).unwrap();
            let mut stmt = conn.prepare("CREATE TABLE t (a SERIAL, b SERIAL)").unwrap();
            assert!(matches!(stmt.step().unwrap(), StepResult::IO));
            if read_completion {
                assert!(!stmt.io_completions().unwrap().finished());
                assert!(!stmt.io_completions().unwrap().finished());
            }
            if reset {
                stmt.reset().unwrap();
            }
            drop(stmt);
            assert_eq!(conn.transaction_state(), TransactionState::Idle);
            let tables = conn
                .prepare("SELECT tablename FROM pg_tables WHERE tablename = 't'")
                .unwrap()
                .run_collect_rows()
                .unwrap();
            let sequences = conn
                .prepare("SELECT sequencename FROM pg_sequences")
                .unwrap()
                .run_collect_rows()
                .unwrap();
            assert_eq!(sequences.len(), 2 * tables.len());
            conn.execute("CREATE TABLE usable (v INT)").unwrap();
        }
    }
}

#[test]
fn serial_prerequisites_rollback_conflicts_and_reset() {
    for explicit_tx in [false, true] {
        let io = Arc::new(CountedYieldIO::default());
        let db = turso_pg::open_database_with_io(
            io.clone(),
            "conflict.db",
            OpenFlags::default(),
            DatabaseOpts::new(),
        )
        .unwrap();
        let conn = Connection::connect(&db).unwrap();
        if explicit_tx {
            conn.execute("BEGIN; SAVEPOINT user_sp").unwrap();
        }
        let mut stmt = conn.prepare("CREATE TABLE t (a SERIAL, b SERIAL)").unwrap();
        conn.execute("CREATE TABLE t (v INT)").unwrap();
        conn.inner()
            .set_yield_injector(Some(Arc::new(NthYield::new(4))));
        let error = drive_prerequisites(&io, &mut stmt).unwrap_err();
        conn.inner().set_yield_injector(None);
        assert_eq!(error.sqlstate, "42P07");
        if explicit_tx {
            assert_eq!(conn.transaction_state(), TransactionState::Aborted);
            conn.execute("ROLLBACK TO SAVEPOINT user_sp").unwrap();
        } else {
            assert_eq!(conn.transaction_state(), TransactionState::Idle);
            conn.execute("DROP TABLE t").unwrap();
        }
        assert!(conn
            .prepare("SELECT sequencename FROM pg_sequences")
            .unwrap()
            .run_collect_rows()
            .unwrap()
            .is_empty());
        stmt.reset().unwrap();
        drive_prerequisites(&io, &mut stmt).unwrap();
        let mut noop = conn
            .prepare("CREATE TABLE IF NOT EXISTS t (extra SERIAL)")
            .unwrap();
        drive_prerequisites(&io, &mut noop).unwrap();
        noop.reset().unwrap();
        drive_prerequisites(&io, &mut noop).unwrap();
        assert_eq!(
            conn.prepare("SELECT sequencename FROM pg_sequences ORDER BY sequencename")
                .unwrap()
                .run_collect_rows()
                .unwrap(),
            vec![
                vec![Value::build_text("t_a_seq")],
                vec![Value::build_text("t_b_seq")]
            ]
        );
        if explicit_tx {
            conn.execute("COMMIT").unwrap();
        }
    }
}

#[test]
fn session_statements_yield_to_the_caller() {
    let io = Arc::new(CountedYieldIO::default());
    let db = turso_pg::open_database_with_io(
        io.clone(),
        "session-yield.db",
        OpenFlags::default(),
        DatabaseOpts::new(),
    )
    .unwrap();
    let conn = Connection::connect(&db).unwrap();
    let mut create = conn
        .prepare("CREATE SCHEMA app CREATE TABLE t (id SERIAL, payload INT UNIQUE)")
        .unwrap();
    assert!(conn.inner().qualifier("app").is_none());
    drive_prerequisites(&io, &mut create).unwrap();
    let data = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(data.path(), "13\n27\n").unwrap();
    let mut copy = conn
        .prepare(format!(
            "COPY app.t (payload) FROM '{}'",
            data.path().display()
        ))
        .unwrap();
    assert_eq!(copy.result_kind(), turso_pg::StatementResultKind::Command);
    drive_prerequisites(&io, &mut copy).unwrap();
    assert_eq!(copy.result_kind(), turso_pg::StatementResultKind::Command);
    assert_eq!(copy.n_change(), 2);
    assert_eq!(
        conn.prepare("SELECT id, payload FROM app.t ORDER BY id")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![
            vec![Value::from_i64(1), Value::from_i64(13)],
            vec![Value::from_i64(2), Value::from_i64(27)],
        ]
    );
    copy.reset().unwrap();
    std::fs::write(data.path(), "41\n27\n").unwrap();
    assert_eq!(
        drive_prerequisites(&io, &mut copy).unwrap_err().sqlstate,
        "23505"
    );
    assert_eq!(
        conn.prepare("SELECT count(*) FROM app.t")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![Value::from_i64(2)]]
    );
    copy.reset().unwrap();
    std::fs::write(data.path(), "").unwrap();
    assert_eq!(copy.result_kind(), turso_pg::StatementResultKind::Command);
    drive_prerequisites(&io, &mut copy).unwrap();
    assert_eq!(copy.result_kind(), turso_pg::StatementResultKind::Command);
    assert_eq!(copy.n_change(), 0);
    let mut invalid_copy = conn
        .prepare(format!(
            "COPY app.t (missing) FROM '{}'",
            data.path().display()
        ))
        .unwrap();
    assert!(drive_prerequisites(&io, &mut invalid_copy).is_err());
    let mut drop_schema = conn.prepare("DROP SCHEMA app CASCADE").unwrap();
    drive_prerequisites(&io, &mut drop_schema).unwrap();
    assert!(conn.inner().qualifier("app").is_none());
    create.reset().unwrap();
    drive_prerequisites(&io, &mut create).unwrap();
    let mut failure = conn
        .prepare("CREATE SCHEMA failed CREATE TABLE t (v INT) CREATE TABLE t (v INT)")
        .unwrap();
    assert!(drive_prerequisites(&io, &mut failure).is_err());
    assert!(conn.inner().qualifier("failed").is_none());
    assert_eq!(conn.transaction_state(), TransactionState::Idle);

    for sql in ["RESET ALL", "DISCARD ALL"] {
        conn.execute("SET search_path TO app").unwrap();
        let mut stmt = conn.prepare(sql).unwrap();
        assert_eq!(conn.inner().search_path(), Some(vec!["app".to_string()]));
        drive_prerequisites(&io, &mut stmt).unwrap();
        assert_eq!(conn.inner().search_path(), Some(vec!["public".to_string()]));
        conn.execute("SET search_path TO app").unwrap();
        drive_prerequisites(&io, &mut stmt).unwrap();
        assert_eq!(conn.inner().search_path(), Some(vec!["app".to_string()]));
        stmt.reset().unwrap();
        drive_prerequisites(&io, &mut stmt).unwrap();
        assert_eq!(conn.inner().search_path(), Some(vec!["public".to_string()]));
    }
}

#[test]
fn session_statements_clean_up_when_abandoned() {
    use std::sync::atomic::Ordering::Relaxed;
    use turso_core::IO;

    let data = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(data.path(), "13\n27\n").unwrap();
    for operation in 0..3 {
        for action in 0..6 {
            let mut exhausted = false;
            for pause_at in 0..200 {
                let io = Arc::new(CountedYieldIO::default());
                let db = turso_pg::open_database_with_io(
                    io.clone(),
                    "session-abandoned.db",
                    OpenFlags::default(),
                    DatabaseOpts::new(),
                )
                .unwrap();
                let conn = Connection::connect(&db).unwrap();
                conn.execute("SET search_path TO public; CREATE TABLE kept (v INT)")
                    .unwrap();
                let create = "CREATE SCHEMA work CREATE TABLE t (id SERIAL PRIMARY KEY, payload INT) CREATE TABLE u (id INT REFERENCES work.t(id))";
                if operation != 0 {
                    conn.execute(create).unwrap();
                }
                if operation == 1 {
                    conn.execute("BEGIN; INSERT INTO kept VALUES (42); SAVEPOINT user_sp")
                        .unwrap();
                }
                let sql = match operation {
                    0 => create.to_string(),
                    1 => "DROP SCHEMA work CASCADE".to_string(),
                    2 => format!("COPY work.t (payload) FROM '{}'", data.path().display()),
                    _ => unreachable!(),
                };
                let mut stmt = conn.prepare(sql).unwrap();
                let injector = Arc::new(NthYield::new(pause_at));
                conn.inner().set_yield_injector(Some(injector.clone()));
                let wakes = Arc::new(WakeCounter::default());
                let waker = std::task::Waker::from(wakes.clone());
                let mut paused = false;
                loop {
                    let before = io.steps.load(Relaxed);
                    let result = stmt.step_with_waker(&waker).unwrap();
                    assert_eq!(io.steps.load(Relaxed), before);
                    assert_eq!(conn.inner().search_path(), Some(vec!["public".to_string()]));
                    assert!(conn.inner().foreign_keys_enabled());
                    match result {
                        StepResult::Done => break,
                        StepResult::Yield if injector.0.load(Relaxed) == 0 => {
                            paused = true;
                            break;
                        }
                        StepResult::IO if pause_at == 0 => {
                            assert!(!stmt.io_completions().unwrap().finished());
                            assert!(!stmt.io_completions().unwrap().finished());
                            paused = true;
                            break;
                        }
                        StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                            let before_wake = wakes.0.load(Relaxed);
                            io.step().unwrap();
                            if matches!(result, StepResult::IO) {
                                assert!(wakes.0.load(Relaxed) > before_wake);
                            }
                        }
                        other => panic!("unexpected result: {other:?}"),
                    }
                }
                conn.inner().set_yield_injector(None);
                if !paused {
                    if pause_at == 0 {
                        continue;
                    }
                    assert!(pause_at > 1, "operation {operation}, action {action}");
                    exhausted = true;
                    break;
                }
                match action {
                    0 => drop(stmt),
                    1 => {
                        stmt.reset().unwrap();
                        drop(stmt);
                    }
                    2 => {
                        stmt.interrupt();
                        if let Err(error) = drive_prerequisites(&io, &mut stmt) {
                            assert_eq!(error.sqlstate, "57014");
                            if operation == 1 {
                                assert_eq!(conn.transaction_state(), TransactionState::Aborted);
                                conn.execute("ROLLBACK TO SAVEPOINT user_sp").unwrap();
                            }
                        }
                    }
                    3 | 4 => {
                        loop {
                            let before = io.steps.load(Relaxed);
                            let result = stmt.cleanup_nonblock().unwrap();
                            assert_eq!(io.steps.load(Relaxed), before, "cleanup pumped I/O");
                            assert_eq!(
                                conn.inner().search_path(),
                                Some(vec!["public".to_string()])
                            );
                            assert!(conn.inner().foreign_keys_enabled());
                            match result {
                                turso_core::IOResult::Done(()) => break,
                                turso_core::IOResult::IO(completion) => {
                                    completion.set_waker(Some(&waker));
                                    let pending = !completion.finished();
                                    let before_wake = wakes.0.load(Relaxed);
                                    io.step().unwrap();
                                    if pending {
                                        assert!(wakes.0.load(Relaxed) > before_wake);
                                    }
                                }
                            }
                        }
                        let before = io.steps.load(Relaxed);
                        if action == 3 {
                            stmt.reset().unwrap();
                        }
                        drop(stmt);
                        assert_eq!(
                            io.steps.load(Relaxed),
                            before,
                            "reset/drop repeated cleanup I/O"
                        );
                    }
                    5 => {
                        let before = io.steps.load(Relaxed);
                        let _ = stmt.cleanup_nonblock().unwrap();
                        assert_eq!(io.steps.load(Relaxed), before);
                        drop(stmt);
                    }
                    _ => unreachable!(),
                }
                if operation == 1 {
                    assert_eq!(conn.transaction_state(), TransactionState::Active);
                    conn.execute("COMMIT").unwrap();
                    assert_eq!(
                        conn.prepare("SELECT v FROM kept")
                            .unwrap()
                            .run_collect_rows()
                            .unwrap(),
                        vec![vec![Value::from_i64(42)]]
                    );
                }
                assert_eq!(conn.transaction_state(), TransactionState::Idle);
                let tables = conn
                    .prepare("SELECT tablename FROM pg_tables WHERE schemaname = 'work'")
                    .unwrap()
                    .run_collect_rows()
                    .unwrap();
                let sequences = conn
                    .prepare("SELECT sequencename FROM pg_sequences WHERE schemaname = 'work'")
                    .unwrap()
                    .run_collect_rows()
                    .unwrap();
                assert!(
                    tables.is_empty() || tables.len() == 2,
                    "operation {operation}, action {action}, pause {pause_at}: {tables:?}"
                );
                assert_eq!(sequences.len() * 2, tables.len());
                assert_eq!(conn.inner().qualifier("work").is_some(), !tables.is_empty());
                if operation == 2 {
                    let rows = conn
                        .prepare("SELECT payload FROM work.t ORDER BY payload")
                        .unwrap()
                        .run_collect_rows()
                        .unwrap();
                    assert!(
                        rows.is_empty()
                            || rows == vec![vec![Value::from_i64(13)], vec![Value::from_i64(27)]]
                    );
                }
                conn.execute("INSERT INTO kept VALUES (99)").unwrap();
            }
            assert!(exhausted, "did not exhaust yield points");
        }
    }
}

#[test]
fn catalog_checks_do_not_execute_during_prepare() {
    use std::sync::atomic::Ordering::Relaxed;

    let io = Arc::new(CountedYieldIO::default());
    let db = turso_pg::open_database_with_io(
        io.clone(),
        "catalog-prepare.db",
        OpenFlags::default(),
        DatabaseOpts::new(),
    )
    .unwrap();
    let conn = Connection::connect(&db).unwrap();
    let other = Connection::connect(&db).unwrap();
    conn.execute("CREATE TABLE t (v INT)").unwrap();
    other.execute("CREATE SEQUENCE t_v_idx; ALTER TABLE t ADD COLUMN w INT DEFAULT 9; INSERT INTO t (v) VALUES (7)")
        .unwrap();
    let spec = turso_pg_parser::copy::parse_copy_to_stdout("COPY t TO STDOUT")
        .unwrap()
        .unwrap();
    conn.inner()
        .set_yield_injector(Some(Arc::new(NthYield::new(1))));
    let before = io.steps.load(Relaxed);
    let mut copy = conn.prepare_copy_to_stdout(&spec).unwrap();
    assert_eq!(
        io.steps.load(Relaxed),
        before,
        "COPY preparation pumped I/O"
    );
    conn.inner().set_yield_injector(None);
    assert_eq!(
        copy.run_collect_rows().unwrap(),
        vec![vec![Value::from_i64(7), Value::from_i64(9)]]
    );
    drop(copy);
    for sql in ["CREATE INDEX ON t (v)", "DROP VIEW t"] {
        conn.inner()
            .set_yield_injector(Some(Arc::new(NthYield::new(1))));
        let before = io.steps.load(Relaxed);
        let result = conn.prepare(sql);
        assert_eq!(io.steps.load(Relaxed), before, "{sql} pumped I/O");
        conn.inner().set_yield_injector(None);
        if sql == "DROP VIEW t" {
            assert_eq!(result.err().unwrap().sqlstate, "42809");
        } else {
            drive_prerequisites(&io, &mut result.unwrap()).unwrap();
        }
    }
    assert_eq!(
        conn.prepare("SELECT indexname FROM pg_indexes WHERE tablename = 't'")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![Value::build_text("t_v_idx1")]]
    );
}

#[test]
fn engine_connection_parses_a_statement_only_as_postgresql() {
    let db = turso_pg::open_database_with_io(
        Arc::new(turso_core::MemoryIO::new()),
        ":memory:",
        OpenFlags::default(),
        DatabaseOpts::new(),
    )
    .unwrap();
    let conn = Connection::connect(&db).unwrap();
    // PostgreSQL has no PRAGMA. SQLite text that the PostgreSQL parser refuses must not run.
    let error = turso_pg::Error::from(conn.inner().execute("PRAGMA user_version").unwrap_err());
    assert_eq!(error.sqlstate, "42601", "{error}");
    // The translator refuses CREATE VIEW. The SQLite parser must not create a view instead.
    let error = turso_pg::Error::from(
        conn.inner()
            .execute("CREATE VIEW v AS SELECT 1")
            .unwrap_err(),
    );
    assert_eq!(error.sqlstate, "0A000", "{error}");
}

fn drive_prerequisites(
    io: &CountedYieldIO,
    stmt: &mut turso_pg::Statement,
) -> turso_pg::Result<()> {
    use turso_core::{IOResult, IO};
    loop {
        let before = io.steps.load(std::sync::atomic::Ordering::Relaxed);
        let result = stmt.run_ignore_rows_nonblock();
        assert_eq!(
            io.steps.load(std::sync::atomic::Ordering::Relaxed),
            before,
            "nonblocking execution pumped I/O"
        );
        match result? {
            IOResult::Done(()) => return Ok(()),
            IOResult::IO(_) => io.step().unwrap(),
        }
    }
}

#[derive(Debug)]
struct NthYield(std::sync::atomic::AtomicUsize);

impl NthYield {
    fn new(n: usize) -> Self {
        Self(std::sync::atomic::AtomicUsize::new(n))
    }
}

impl turso_core::mvcc::yield_points::YieldInjector for NthYield {
    fn should_yield(
        &self,
        _instance: u64,
        _key: u64,
        _point: turso_core::mvcc::yield_points::YieldPoint,
    ) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        self.0.fetch_update(Relaxed, Relaxed, |n| n.checked_sub(1)) == Ok(1)
    }
}

#[derive(Default)]
struct WakeCounter(std::sync::atomic::AtomicUsize);

impl std::task::Wake for WakeCounter {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

#[derive(Default)]
struct CountedYieldIO {
    inner: turso_core::io::MemoryYieldIO,
    steps: std::sync::atomic::AtomicUsize,
}

#[turso_macros::delegate(to = self.inner)]
impl turso_core::Clock for CountedYieldIO {}

impl turso_core::IO for CountedYieldIO {
    fn open_file(
        &self,
        path: &str,
        flags: OpenFlags,
        direct: bool,
    ) -> turso_core::Result<Arc<dyn turso_core::File>> {
        self.inner.open_file(path, flags, direct)
    }

    fn remove_file(&self, path: &str) -> turso_core::Result<()> {
        self.inner.remove_file(path)
    }

    fn file_id(&self, path: &str) -> turso_core::Result<turso_core::io::FileId> {
        self.inner.file_id(path)
    }

    fn supports_shared_wal_coordination(&self) -> bool {
        false
    }

    fn step(&self) -> turso_core::Result<()> {
        self.steps
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inner.step()
    }
}

#[test]
fn result_kind_uses_original_sql_and_survives_reset() {
    use turso_pg::StatementResultKind::{Command, Rows};

    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE results (v INTEGER)").unwrap();
    for (sql, kind) in [
        (
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
            Command,
        ),
        ("SET application_name = 'metadata'", Command),
        ("RESET ALL", Command),
        ("COMMENT ON TABLE results IS 'metadata'", Command),
        ("INSERT INTO results VALUES (1)", Command),
        ("UPDATE results SET v = 2", Command),
        ("DELETE FROM results", Command),
        ("SELECT 'LOCK TABLE results'", Rows),
        ("SELECT v FROM results WHERE false", Rows),
        ("SHOW application_name", Rows),
        ("INSERT INTO results VALUES (3) RETURNING v", Rows),
        ("UPDATE results SET v = 4 RETURNING v", Rows),
        ("DELETE FROM results RETURNING v", Rows),
    ] {
        let mut stmt = conn.prepare(sql).unwrap();
        assert_eq!(stmt.result_kind(), kind, "{sql}");
        for _ in 0..2 {
            stmt.run_ignore_rows().unwrap();
            assert_eq!(stmt.result_kind(), kind, "{sql}");
            stmt.reset().unwrap();
            assert_eq!(stmt.result_kind(), kind, "{sql}");
        }
    }
    conn.execute("BEGIN").unwrap();
    let mut lock = conn
        .prepare("LOCK TABLE results IN ACCESS SHARE MODE")
        .unwrap();
    assert_eq!(lock.result_kind(), Command);
    assert!(lock.num_columns() > 0);
    for _ in 0..2 {
        lock.run_ignore_rows().unwrap();
        lock.reset().unwrap();
        assert_eq!(lock.result_kind(), Command);
    }
    conn.execute("COMMIT").unwrap();
    let mut stmt = conn.prepare("SELECT $1 WHERE false").unwrap();
    stmt.bind_at(1.try_into().unwrap(), Value::from_i64(7))
        .unwrap();
    assert_eq!(stmt.result_kind(), Rows);
    assert_eq!(stmt.num_columns(), 1);
    assert!(stmt.run_collect_rows().unwrap().is_empty());

    for (stmt, expected) in conn
        .query_runner("SET application_name = 'runner'; SELECT 1")
        .zip([Command, Rows])
    {
        let mut stmt = stmt.unwrap().unwrap();
        assert_eq!(stmt.result_kind(), expected);
        stmt.run_ignore_rows().unwrap();
    }
}

#[test]
fn result_kind_preserves_copy_rows_on_both_prepare_paths() {
    use turso_pg::StatementResultKind::CopyOut;

    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE copy_results (v INTEGER)")
        .unwrap();
    let sql = "COPY copy_results (v) TO STDOUT";
    let spec = turso_pg_parser::copy::parse_copy_to_stdout(sql)
        .unwrap()
        .unwrap();
    let mut statements = [
        conn.prepare(sql).unwrap(),
        conn.prepare_copy_to_stdout(&spec).unwrap(),
    ];
    for stmt in &mut statements {
        assert_eq!(stmt.result_kind(), CopyOut);
        assert_eq!(stmt.num_columns(), 1);
        assert_eq!(stmt.get_column_name(0), "v");
        assert!(stmt.run_collect_rows().unwrap().is_empty());
        stmt.reset().unwrap();
    }
    conn.execute("INSERT INTO copy_results VALUES (42)")
        .unwrap();
    for stmt in &mut statements {
        assert_eq!(stmt.result_kind(), CopyOut);
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![Value::from_i64(42)]]
        );
    }
    assert!(conn
        .prepare("COPY copy_results TO STDOUT WITH (FORMAT binary)")
        .is_err());
    assert!(conn.prepare("COPY (SELECT 1) TO STDOUT").is_err());
}

#[test]
fn command_result_kind_preserves_effects_errors_and_completion() {
    use turso_pg::StatementResultKind::Command;

    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE command_results (v INTEGER)")
        .unwrap();
    let mut set = conn
        .prepare("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .unwrap();
    assert_eq!(set.result_kind(), Command);
    assert!(!conn.inner().is_tx_read_only());
    conn.execute("BEGIN").unwrap();
    assert!(!conn.inner().is_tx_read_only());
    set.run_ignore_rows().unwrap();
    assert!(conn.inner().is_tx_read_only());
    assert_eq!(
        exec_err(&conn, "INSERT INTO command_results VALUES (1)").sqlstate,
        "25006"
    );
    let mut commit = conn.prepare("COMMIT").unwrap();
    assert_eq!(commit.result_kind(), Command);
    commit.run_ignore_rows().unwrap();
    assert_eq!(commit.command_tag_override(), Some("ROLLBACK"));
    commit.reset().unwrap();
    assert_eq!(commit.result_kind(), Command);
    assert_eq!(commit.command_tag_override(), None);
    conn.execute("BEGIN").unwrap();
    commit.run_ignore_rows().unwrap();
    assert_eq!(commit.command_tag_override(), None);

    set.reset().unwrap();
    conn.execute("BEGIN").unwrap();
    set.run_ignore_rows().unwrap();
    conn.execute("SELECT 1").unwrap();
    let mut write = conn.prepare("SET TRANSACTION READ WRITE").unwrap();
    assert_eq!(write.result_kind(), Command);
    assert_eq!(write.run_ignore_rows().unwrap_err().sqlstate, "25001");
    conn.execute("ROLLBACK").unwrap();

    let mut schema = conn.prepare("CREATE SCHEMA metadata_schema").unwrap();
    assert_eq!(schema.result_kind(), Command);
    schema.run_ignore_rows().unwrap();
    schema.reset().unwrap();
    assert_eq!(schema.result_kind(), Command);
    assert!(schema.run_ignore_rows().is_err());
}

#[test]
fn create_table_if_not_exists_resolves_foreign_keys_when_it_runs() {
    // PostgreSQL resolves the foreign keys of CREATE TABLE IF NOT EXISTS
    // only when the statement runs and the table is missing. A statement
    // prepared while the table exists must not keep a target from then.
    for (columns, sqlstate, foreign_keys) in [
        (
            "x int REFERENCES nosuch_schema.p (id)",
            Some("3F000"),
            &[][..],
        ),
        (
            "x text REFERENCES information_schema.tables (table_name)",
            Some("42809"),
            &[],
        ),
        (
            "x int REFERENCES pg_catalog.nosuch (id)",
            Some("42P01"),
            &[],
        ),
        (
            "id serial, x int REFERENCES nosuch_schema.p (id)",
            Some("3F000"),
            &[],
        ),
        ("x int REFERENCES p (id)", None, &["c|p"]),
        ("id serial, x int REFERENCES p (id)", None, &["c|p"]),
    ] {
        for drop_on_other_connection in [false, true] {
            let (_io, db) = turso_pg::open_database(
                ":memory:",
                None,
                OpenFlags::default(),
                DatabaseOpts::new(),
            )
            .unwrap();
            let conn = Connection::connect(&db).unwrap();
            let other = Connection::connect(&db).unwrap();
            conn.execute("CREATE TABLE p (id int PRIMARY KEY)").unwrap();
            conn.execute("CREATE TABLE tables (table_name text PRIMARY KEY)")
                .unwrap();
            conn.execute("CREATE TABLE c (x int)").unwrap();
            let sql = format!("CREATE TABLE IF NOT EXISTS c ({columns})");
            let mut stmt = conn.prepare(&sql).unwrap();
            stmt.run_ignore_rows().unwrap();
            let dropper = if drop_on_other_connection {
                &other
            } else {
                &conn
            };
            dropper.execute("DROP TABLE c").unwrap();
            stmt.reset().unwrap();
            let result = stmt.run_ignore_rows();
            let context = format!("{sql}, DROP on other connection: {drop_on_other_connection}");
            match sqlstate {
                Some(code) => assert_eq!(result.unwrap_err().sqlstate, code, "{context}"),
                None => result.unwrap(),
            }
            let rows = conn
                .prepare(
                    "SELECT conrelid::regclass::text || '|' || confrelid::regclass::text \
                     FROM pg_constraint WHERE contype = 'f'",
                )
                .unwrap()
                .run_collect_rows()
                .unwrap();
            let rows: Vec<String> = rows.iter().map(|row| row[0].to_string()).collect();
            assert_eq!(rows, foreign_keys, "{context}");
        }
    }
}

#[test]
fn create_table_if_not_exists_of_existing_table_refuses_read_only() {
    // PostgreSQL refuses CREATE TABLE in a read-only transaction before it
    // looks for the table, also for a statement prepared before the
    // transaction started.
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE c (x int)").unwrap();
    let mut stmt = conn
        .prepare("CREATE TABLE IF NOT EXISTS c (x int REFERENCES nosuch_schema.p (id))")
        .unwrap();
    conn.execute("BEGIN READ ONLY").unwrap();
    assert_eq!(stmt.run_ignore_rows().unwrap_err().sqlstate, "25006");
    conn.execute("ROLLBACK").unwrap();

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("read_only.db");
    let path = path.to_str().unwrap();
    {
        let (_io, db) =
            turso_pg::open_database(path, None, OpenFlags::default(), DatabaseOpts::new()).unwrap();
        let conn = Connection::connect(&db).unwrap();
        conn.execute("CREATE TABLE c (x int)").unwrap();
    }
    let (_io, db) =
        turso_pg::open_database(path, None, OpenFlags::ReadOnly, DatabaseOpts::new()).unwrap();
    let conn = Connection::connect(&db).unwrap();
    for sql in [
        "CREATE TABLE IF NOT EXISTS c (x int)",
        "CREATE TABLE IF NOT EXISTS c (x int REFERENCES nosuch_schema.p (id))",
    ] {
        assert_eq!(exec_err(&conn, sql).sqlstate, "25006", "{sql}");
    }
}

fn sequence_count(conn: &Connection, name: &str) -> Vec<Vec<Value>> {
    let mut stmt = conn
        .prepare(format!(
            "SELECT count(*) FROM pg_class WHERE relname = '{name}'"
        ))
        .unwrap();
    stmt.run_collect_rows().unwrap()
}

/// A serial column creates its sequence before the table. When the table fails, PostgreSQL
/// drops the sequence, and the user sees the table's error.
#[test]
fn failed_create_table_removes_its_serial_sequence() {
    let (_io, conn) = pg_connection();
    let e = exec_err(&conn, "CREATE TABLE sr_bad (id serial, b sr_nosuchtype)");
    assert_eq!(e.sqlstate, "42704", "{e:?}");
    assert_eq!(e.message, "type \"sr_nosuchtype\" does not exist");
    assert_eq!(
        sequence_count(&conn, "sr_bad_id_seq"),
        vec![vec![Value::from_i64(0)]]
    );
}

/// The rollback leaves no sequence.
#[test]
fn failed_create_table_in_a_transaction_aborts_it() {
    let (_io, conn) = pg_connection();
    conn.execute("BEGIN").unwrap();
    let e = exec_err(&conn, "CREATE TABLE sr_bad (id serial, b sr_nosuchtype)");
    assert_eq!(e.sqlstate, "42704", "{e:?}");
    let e = exec_err(&conn, "SELECT 1");
    assert_eq!(e.sqlstate, "25P02", "{e:?}");
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(
        sequence_count(&conn, "sr_bad_id_seq"),
        vec![vec![Value::from_i64(0)]]
    );
}

/// The table is prepared after its sequence exists.
#[test]
fn serial_default_finds_its_sequence() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE sr_t (id serial, x int)")
        .unwrap();
    conn.execute("INSERT INTO sr_t (x) VALUES (10), (20)")
        .unwrap();
    let mut stmt = conn.prepare("SELECT id, x FROM sr_t ORDER BY id").unwrap();
    assert_eq!(
        stmt.run_collect_rows().unwrap(),
        vec![
            vec![Value::from_i64(1), Value::from_i64(10)],
            vec![Value::from_i64(2), Value::from_i64(20)],
        ]
    );
    assert_eq!(
        sequence_count(&conn, "sr_t_id_seq"),
        vec![vec![Value::from_i64(1)]]
    );
}

/// A statement prepared before a referencing table exists compiles again when
/// it runs, and must refuse to remove the parent instead of running the new
/// table's ON DELETE CASCADE.
#[test]
fn removal_prepared_before_the_referencing_table_exists_is_rejected() {
    for in_tx in [false, true] {
        for (sql, sqlstate) in [("DROP TABLE p", "2BP01"), ("TRUNCATE p", "0A000")] {
            let (_io, conn) = pg_connection();
            conn.execute("CREATE TABLE p (id INT PRIMARY KEY)").unwrap();
            conn.execute("INSERT INTO p VALUES (1)").unwrap();
            let mut stmt = conn.prepare(sql).unwrap();

            if in_tx {
                conn.execute("BEGIN").unwrap();
            }

            conn.execute("CREATE TABLE c (pid INT REFERENCES p (id) ON DELETE CASCADE)")
                .unwrap();
            conn.execute("INSERT INTO c VALUES (1)").unwrap();

            let error = stmt
                .run_ignore_rows()
                .expect_err(&format!("{sql} (in_tx={in_tx}) must fail"));
            assert_eq!(error.sqlstate, sqlstate, "{sql} (in_tx={in_tx}): {error:?}");

            if in_tx {
                conn.execute("ROLLBACK").unwrap();
            } else {
                let rows = conn
                    .prepare("SELECT count(*) FROM c")
                    .unwrap()
                    .run_collect_rows()
                    .unwrap();
                assert_eq!(rows[0][0], Value::from_i64(1), "{sql}");
            }

            let rows = conn
                .prepare("SELECT count(*) FROM p")
                .unwrap()
                .run_collect_rows()
                .unwrap();
            assert_eq!(rows[0][0], Value::from_i64(1), "{sql} (in_tx={in_tx})");
        }
    }
}

#[test]
fn removal_of_referenced_table_reports_postgres_message_detail_and_hint() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE parent (id INT PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE TABLE child (pid INT REFERENCES parent(id))")
        .unwrap();
    conn.execute("CREATE TABLE other (id INT)").unwrap();

    let e = exec_err(&conn, "DROP TABLE parent");
    assert_eq!(e.sqlstate, "2BP01");
    assert_eq!(
        e.message,
        "cannot drop table parent because other objects depend on it"
    );
    assert_eq!(
        e.detail.as_deref(),
        Some("constraint child_pid_fkey on table child depends on table parent")
    );
    assert_eq!(
        e.hint.as_deref(),
        Some("Use DROP ... CASCADE to drop the dependent objects too.")
    );

    let e = exec_err(&conn, "DROP TABLE other, parent");
    assert_eq!(e.sqlstate, "2BP01");
    assert_eq!(
        e.message,
        "cannot drop desired object(s) because other objects depend on them"
    );
    assert_eq!(
        e.detail.as_deref(),
        Some("constraint child_pid_fkey on table child depends on table parent")
    );
    assert_eq!(
        e.hint.as_deref(),
        Some("Use DROP ... CASCADE to drop the dependent objects too.")
    );

    let e = exec_err(&conn, "TRUNCATE parent");
    assert_eq!(e.sqlstate, "0A000");
    assert_eq!(
        e.message,
        "cannot truncate a table referenced in a foreign key constraint"
    );
    assert_eq!(
        e.detail.as_deref(),
        Some("Table \"child\" references \"parent\".")
    );
    assert_eq!(
        e.hint.as_deref(),
        Some("Truncate table \"child\" at the same time, or use TRUNCATE ... CASCADE.")
    );

    // Named constraint and quoted identifiers across schemas.
    conn.execute(r#"CREATE SCHEMA "my schema""#).unwrap();
    conn.execute(r#"CREATE TABLE "my schema"."My Tbl" (id INT PRIMARY KEY)"#)
        .unwrap();
    conn.execute(
        r#"CREATE TABLE "my schema"."My Ref" (
            pid INT CONSTRAINT "My FK" REFERENCES "my schema"."My Tbl"(id)
        )"#,
    )
    .unwrap();
    let e = exec_err(&conn, r#"DROP TABLE "my schema"."My Tbl""#);
    assert_eq!(e.sqlstate, "2BP01");
    assert_eq!(
        e.message,
        r#"cannot drop table "my schema"."My Tbl" because other objects depend on it"#
    );
    assert_eq!(
        e.detail.as_deref(),
        Some(
            r#"constraint My FK on table "my schema"."My Ref" depends on table "my schema"."My Tbl""#
        )
    );
    let e = exec_err(&conn, r#"TRUNCATE "my schema"."My Tbl""#);
    assert_eq!(e.sqlstate, "0A000");
    assert_eq!(
        e.detail.as_deref(),
        Some(r#"Table "My Ref" references "My Tbl"."#)
    );
    assert_eq!(
        e.hint.as_deref(),
        Some(r#"Truncate table "My Ref" at the same time, or use TRUNCATE ... CASCADE."#)
    );

    // Multiple referencing tables are reported in creation order
    // (pg_class.oid), not alphabetical order.
    conn.execute("CREATE TABLE order_parent (id INT PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE TABLE zchild (pid INT REFERENCES order_parent(id))")
        .unwrap();
    conn.execute("CREATE TABLE achild (pid INT REFERENCES order_parent(id))")
        .unwrap();
    let e = exec_err(&conn, "DROP TABLE order_parent");
    assert_eq!(e.sqlstate, "2BP01");
    assert_eq!(
        e.detail.as_deref(),
        Some(
            "constraint zchild_pid_fkey on table zchild depends on table order_parent\n\
             constraint achild_pid_fkey on table achild depends on table order_parent"
        )
    );
    let e = exec_err(&conn, "TRUNCATE order_parent");
    assert_eq!(e.sqlstate, "0A000");
    assert_eq!(
        e.detail.as_deref(),
        Some(r#"Table "zchild" references "order_parent"."#)
    );
    assert_eq!(
        e.hint.as_deref(),
        Some(r#"Truncate table "zchild" at the same time, or use TRUNCATE ... CASCADE."#)
    );
}

/// A TRUNCATE of several tables changes no schema, so a statement that the
/// connection prepared before it runs after it without being prepared again.
#[test]
fn truncate_of_several_tables_keeps_other_prepared_statements() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE p (id INT PRIMARY KEY)").unwrap();
    conn.execute("CREATE TABLE c (pid INT REFERENCES p(id))")
        .unwrap();
    let mut count = conn.prepare("SELECT count(*) FROM p").unwrap();
    count.run_collect_rows().unwrap();
    count.reset().unwrap();

    conn.execute("TRUNCATE p, c").unwrap();

    let rows = count.run_collect_rows().unwrap();
    assert_eq!(rows[0][0], Value::from_i64(0));
    assert_eq!(
        count.stmt_status(turso_core::StatementStatusCounter::Reprepare),
        0
    );
}

#[test]
fn truncate_of_several_tables_rolls_back_and_rechecks_when_prepared() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE p (id INT PRIMARY KEY)").unwrap();
    conn.execute("CREATE TABLE c (pid INT REFERENCES p(id) ON DELETE CASCADE)")
        .unwrap();
    conn.execute("INSERT INTO p VALUES (1)").unwrap();
    conn.execute("INSERT INTO c VALUES (1)").unwrap();

    let mut stmt = conn.prepare("TRUNCATE p, c").unwrap();
    conn.execute("CREATE TABLE extra (pid INT REFERENCES p(id) ON DELETE CASCADE)")
        .unwrap();
    conn.execute("INSERT INTO extra VALUES (1)").unwrap();

    let e = stmt.run_ignore_rows().unwrap_err();
    assert_eq!(e.sqlstate, "0A000");
    assert_eq!(
        e.detail.as_deref(),
        Some(r#"Table "extra" references "p"."#)
    );
    assert_eq!(
        e.hint.as_deref(),
        Some(r#"Truncate table "extra" at the same time, or use TRUNCATE ... CASCADE."#)
    );

    for table in ["p", "c", "extra"] {
        let rows = conn
            .prepare(format!("SELECT count(*) FROM {table}"))
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(rows[0][0], Value::from_i64(1), "{table} must keep its rows");
    }

    // Listing all three tables succeeds even with parent first and ON DELETE
    // CASCADE.
    conn.execute("TRUNCATE p, c, extra").unwrap();

    for table in ["p", "c", "extra"] {
        let rows = conn
            .prepare(format!("SELECT count(*) FROM {table}"))
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(rows[0][0], Value::from_i64(0), "{table} must be empty");
    }

    for sql in ["TRUNCATE p CASCADE", "TRUNCATE p, c CASCADE"] {
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, "0A000", "{sql}");
        assert_eq!(
            e.hint.as_deref(),
            Some("Remove CASCADE, and list the referencing tables in the same TRUNCATE statement."),
            "{sql}"
        );
    }

    assert_eq!(
        exec_err(&conn, "TRUNCATE p, c RESTART IDENTITY").sqlstate,
        "0A000"
    );

    conn.execute("BEGIN TRANSACTION READ ONLY").unwrap();
    assert_eq!(exec_err(&conn, "TRUNCATE p, c").sqlstate, "25006");
    conn.execute("ROLLBACK").unwrap();
}

#[test]
fn removal_of_tables_in_a_foreign_key_cycle_together_succeeds() {
    let (_io, conn) = pg_connection();
    let create_cycle = |conn: &Connection| {
        conn.execute("CREATE TABLE a (id INT PRIMARY KEY, bid INT)")
            .unwrap();
        conn.execute("CREATE TABLE b (id INT PRIMARY KEY, aid INT REFERENCES a(id))")
            .unwrap();
        conn.execute("ALTER TABLE a ADD CONSTRAINT a_bid_fkey FOREIGN KEY (bid) REFERENCES b(id)")
            .unwrap();
        conn.execute("INSERT INTO a VALUES (1, NULL)").unwrap();
        conn.execute("INSERT INTO b VALUES (1, 1)").unwrap();
        conn.execute("UPDATE a SET bid = 1").unwrap();
    };
    create_cycle(&conn);

    conn.execute("TRUNCATE a, b").unwrap();

    for table in ["a", "b"] {
        let rows = conn
            .prepare(format!("SELECT count(*) FROM {table}"))
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(rows[0][0], Value::from_i64(0), "{table} must be empty");
    }

    conn.execute("DROP TABLE a, b").unwrap();
    create_cycle(&conn);
    conn.execute("DROP TABLE b, a").unwrap();
    let rows = conn
        .prepare("SELECT count(*) FROM pg_class WHERE relname IN ('a', 'b')")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows[0][0], Value::from_i64(0));
}

/// A dependent that the same DROP removes does not stop the DROP, so the
/// DETAIL lists only the dependents outside the dropped tables.
#[test]
fn removal_of_several_tables_reports_only_dependents_that_stay() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE p (id SERIAL PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE TABLE q (n INT DEFAULT nextval('p_id_seq'))")
        .unwrap();
    conn.execute("CREATE TABLE c (pid INT REFERENCES p(id))")
        .unwrap();

    let e = exec_err(&conn, "DROP TABLE p, q");
    assert_eq!(e.sqlstate, "2BP01");
    assert_eq!(
        e.message,
        "cannot drop desired object(s) because other objects depend on them"
    );
    assert_eq!(
        e.detail.as_deref(),
        Some("constraint c_pid_fkey on table c depends on table p")
    );
}

/// A refused DROP of several tables keeps all of them, also the ones that it
/// dropped before the refusal. The next statement does not skip the
/// dependents that the refused DROP skipped.
#[test]
fn refused_removal_of_several_tables_keeps_them_all() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE p (id SERIAL PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE TABLE q (n INT DEFAULT nextval('p_id_seq'))")
        .unwrap();
    conn.execute("CREATE TABLE c (pid INT REFERENCES p(id))")
        .unwrap();

    assert_eq!(exec_err(&conn, "DROP TABLE q, p").sqlstate, "2BP01");
    conn.execute("INSERT INTO q DEFAULT VALUES").unwrap();

    conn.execute("DROP TABLE c").unwrap();
    let e = exec_err(&conn, "DROP TABLE p");
    assert_eq!(e.sqlstate, "2BP01");
    assert_eq!(
        e.detail.as_deref(),
        Some("default value for column n of table q depends on sequence p_id_seq")
    );
}

/// A refused DROP of several names uses the message of a DROP of one table
/// when one name finds a relation, because IF EXISTS skips the others, and
/// the message of a DROP of several objects when a table is named twice, as
/// PostgreSQL does.
#[test]
fn refused_drop_message_counts_the_names_that_find_a_relation() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE p (id INT PRIMARY KEY)").unwrap();
    conn.execute("CREATE TABLE c (pid INT REFERENCES p(id))")
        .unwrap();

    let e = exec_err(&conn, "DROP TABLE IF EXISTS nosuch, p");
    assert_eq!(e.sqlstate, "2BP01");
    assert_eq!(
        e.message,
        "cannot drop table p because other objects depend on it"
    );
    assert_eq!(
        e.detail.as_deref(),
        Some("constraint c_pid_fkey on table c depends on table p")
    );

    for sql in ["DROP TABLE p, p", "DROP TABLE p, public.p"] {
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, "2BP01", "{sql}");
        assert_eq!(
            e.message, "cannot drop desired object(s) because other objects depend on them",
            "{sql}"
        );
    }
}

/// A read-only transaction refuses DROP TABLE, TRUNCATE, DROP INDEX and
/// ALTER TABLE ... DROP COLUMN with 25006 before it looks up the relation or
/// the foreign keys that depend on it, as PostgreSQL refuses the command
/// when it starts.
#[test]
fn removal_in_a_read_only_transaction_is_refused_before_its_dependents() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE p (id INT PRIMARY KEY, code INT)")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX p_code_uq ON p (code)")
        .unwrap();
    conn.execute("CREATE TABLE c (pid INT REFERENCES p(id), code INT REFERENCES p(code))")
        .unwrap();

    for sql in [
        "TRUNCATE p",
        "DROP TABLE p",
        "TRUNCATE p, c",
        "DROP TABLE p, c",
        "TRUNCATE nosuch",
        "DROP TABLE nosuch",
        "DROP TABLE IF EXISTS nosuch",
        "DROP INDEX p_code_uq",
        "DROP INDEX nosuch",
        "ALTER TABLE p DROP COLUMN code",
        "ALTER TABLE p DROP COLUMN nosuch",
    ] {
        conn.execute("BEGIN TRANSACTION READ ONLY").unwrap();
        assert_eq!(exec_err(&conn, sql).sqlstate, "25006", "{sql}");
        conn.execute("ROLLBACK").unwrap();
    }
}

#[test]
fn removal_of_what_a_foreign_key_needs_reports_postgres_message_detail_and_hint() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE p (id INT PRIMARY KEY, code INT UNIQUE, alt INT)")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX p_alt_uq ON p (alt)")
        .unwrap();
    conn.execute("CREATE TABLE c (code INT REFERENCES p (code), alt INT REFERENCES p (alt))")
        .unwrap();
    conn.execute("CREATE TABLE d (code INT, CONSTRAINT zz FOREIGN KEY (code) REFERENCES p (code))")
        .unwrap();

    let e = exec_err(&conn, "ALTER TABLE p DROP COLUMN code");
    assert_eq!(e.sqlstate, "2BP01");
    assert_eq!(
        e.message,
        "cannot drop column code of table p because other objects depend on it"
    );
    assert_eq!(
        e.detail.as_deref(),
        Some(
            "constraint c_code_fkey on table c depends on column code of table p\n\
             constraint zz on table d depends on column code of table p"
        )
    );
    assert_eq!(
        e.hint.as_deref(),
        Some("Use DROP ... CASCADE to drop the dependent objects too.")
    );

    let e = exec_err(&conn, "DROP INDEX p_alt_uq");
    assert_eq!(e.sqlstate, "2BP01");
    assert_eq!(
        e.message,
        "cannot drop index p_alt_uq because other objects depend on it"
    );
    assert_eq!(
        e.detail.as_deref(),
        Some("constraint c_alt_fkey on table c depends on index p_alt_uq")
    );
    assert_eq!(
        e.hint.as_deref(),
        Some("Use DROP ... CASCADE to drop the dependent objects too.")
    );
}

/// The DETAIL names the keys in the order in which the statements made them.
#[test]
fn drop_index_names_each_foreign_key_that_depends_on_the_index() {
    let (_io, conn) = pg_connection();
    for sql in [
        "CREATE TABLE p (id int, code int)",
        "CREATE UNIQUE INDEX p_code_uq ON p (code)",
        "CREATE TABLE c1 (code int REFERENCES p (code))",
        "CREATE TABLE c0 (code int)",
        "CREATE TABLE c2 (code int REFERENCES p (code))",
        "ALTER TABLE c0 ADD CONSTRAINT late FOREIGN KEY (code) REFERENCES p (code)",
    ] {
        conn.execute(sql).unwrap();
    }
    let e = exec_err(&conn, "DROP INDEX p_code_uq");
    assert_eq!(e.sqlstate, "2BP01");
    assert_eq!(
        e.detail.as_deref(),
        Some(
            "constraint c1_code_fkey on table c1 depends on index p_code_uq\n\
             constraint c2_code_fkey on table c2 depends on index p_code_uq\n\
             constraint late on table c0 depends on index p_code_uq"
        )
    );
}

/// The error comes from the check of the key, before the foreign key reads the columns of the key.
/// tursopg has no system columns.
#[test]
fn foreign_key_to_a_key_of_its_own_table_with_a_missing_column_fails_for_the_key() {
    let (_io, conn) = pg_connection();
    for sql in [
        "CREATE TABLE t (a int REFERENCES t, PRIMARY KEY (ctid))",
        "CREATE TABLE t (a int REFERENCES t, PRIMARY KEY (a, ctid))",
        "CREATE TABLE t (a int, b int REFERENCES t (a), UNIQUE (ctid))",
        "CREATE TABLE t (a int REFERENCES t, PRIMARY KEY (zz))",
        "CREATE TABLE t (a int PRIMARY KEY, FOREIGN KEY (zz) REFERENCES t)",
    ] {
        assert_eq!(exec_err(&conn, sql).sqlstate, "42703", "{sql}");
    }
    let sql = "CREATE TABLE t (a int PRIMARY KEY, FOREIGN KEY (ctid) REFERENCES t)";
    assert_eq!(exec_err(&conn, sql).sqlstate, "0A000");
}

/// PostgreSQL drops both keys with the column. tursopg cannot drop a key.
#[test]
fn drop_column_names_each_foreign_key_that_has_the_column_on_both_sides() {
    let (_io, conn) = pg_connection();
    for sql in [
        "CREATE TABLE s (t int, id int, up int, down int, UNIQUE (t, id), \
         CONSTRAINT z FOREIGN KEY (t, up) REFERENCES s (t, id))",
        "ALTER TABLE s ADD CONSTRAINT a FOREIGN KEY (t, down) REFERENCES s (t, id)",
    ] {
        conn.execute(sql).unwrap();
    }
    let e = exec_err(&conn, "ALTER TABLE s DROP COLUMN t");
    assert_eq!(e.sqlstate, "0A000");
    assert_eq!(
        e.detail.as_deref(),
        Some(
            "constraint z on table s depends on column t\n\
             constraint a on table s depends on column t"
        )
    );
}

/// The DETAIL has the keys in the order in which they were made, not in the order of their tables.
#[test]
fn drop_index_names_each_foreign_key_that_only_the_index_checks() {
    let (_io, conn) = pg_connection();
    for sql in [
        "CREATE TABLE p (a int, b int)",
        "CREATE UNIQUE INDEX u1 ON p (b, a)",
        "CREATE UNIQUE INDEX u2 ON p (a, b)",
        "CREATE TABLE c0 (x int, y int)",
        "CREATE TABLE c1 (x int, y int, FOREIGN KEY (x, y) REFERENCES p (a, b))",
        "ALTER TABLE c0 ADD CONSTRAINT late FOREIGN KEY (x, y) REFERENCES p (a, b)",
    ] {
        conn.execute(sql).unwrap();
    }
    let e = exec_err(&conn, "DROP INDEX u2");
    assert_eq!(e.sqlstate, "0A000");
    assert_eq!(
        e.detail.as_deref(),
        Some(
            "constraint c1_x_y_fkey on table c1 is checked with index u2\n\
             constraint late on table c0 is checked with index u2"
        )
    );
}

/// A view of information_schema has no pg_class row. The search for foreign keys must not need one.
#[test]
fn truncate_of_a_view_of_information_schema_is_refused() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE t (a int)").unwrap();
    for sql in [
        "TRUNCATE information_schema.tables",
        "TRUNCATE t, information_schema.tables",
    ] {
        assert_eq!(exec_err(&conn, sql).sqlstate, "42809", "{sql}");
    }
}

/// A DROP INDEX prepared before a foreign key uses the index compiles again
/// when it runs. It must refuse, because without the index each later write
/// to the child table fails with "foreign key mismatch".
#[test]
fn index_drop_prepared_before_the_referencing_table_exists_is_rejected() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE p (id INT, code INT)").unwrap();
    conn.execute("CREATE UNIQUE INDEX p_code_uq ON p (code)")
        .unwrap();
    conn.execute("INSERT INTO p VALUES (1, 10)").unwrap();
    let mut stmt = conn.prepare("DROP INDEX p_code_uq").unwrap();
    conn.execute("CREATE TABLE c (code INT REFERENCES p (code))")
        .unwrap();

    let error = stmt.run_ignore_rows().expect_err("DROP INDEX must fail");
    assert_eq!(error.sqlstate, "2BP01", "{error:?}");

    conn.execute("INSERT INTO c VALUES (10)").unwrap();
    let e = exec_err(&conn, "INSERT INTO c VALUES (20)");
    assert_eq!(e.sqlstate, "23503", "{e:?}");
}

/// tursopg checks a foreign key only with a unique index that has the
/// referenced columns in the order of the key. DROP INDEX of such an index
/// succeeds while another one is left, and the key is still checked.
#[test]
fn index_drop_keeps_an_index_that_checks_the_foreign_key_in_key_order() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE p (a INT, b INT)").unwrap();
    conn.execute("CREATE UNIQUE INDEX u1 ON p (b, a)").unwrap();
    conn.execute("CREATE UNIQUE INDEX u2 ON p (a, b)").unwrap();
    conn.execute("CREATE UNIQUE INDEX u3 ON p (a, b)").unwrap();
    conn.execute("CREATE TABLE c (x INT, y INT, FOREIGN KEY (x, y) REFERENCES p (a, b))")
        .unwrap();

    conn.execute("DROP INDEX u2").unwrap();
    let e = exec_err(&conn, "DROP INDEX u3");
    assert_eq!(e.sqlstate, "0A000", "{e:?}");
    assert_eq!(
        e.detail.as_deref(),
        Some("constraint c_x_y_fkey on table c is checked with index u3")
    );

    conn.execute("INSERT INTO p VALUES (1, 2)").unwrap();
    conn.execute("INSERT INTO c VALUES (1, 2)").unwrap();
    let e = exec_err(&conn, "INSERT INTO c VALUES (2, 1)");
    assert_eq!(e.sqlstate, "23503", "{e:?}");
}

/// A syntax error is 42601, and a grammar error with another errcode keeps it (PG 18.7).
#[test]
fn grammar_errors_have_the_message_and_sqlstate_of_postgres() {
    let (_io, conn) = pg_connection();
    for (sql, sqlstate, message) in [
        (
            "SELECT FROM WHERE",
            "42601",
            "syntax error at or near \"WHERE\"",
        ),
        (
            "SELECT count(*) OVER (ROWS BETWEEN UNBOUNDED FOLLOWING AND CURRENT ROW)",
            "42P20",
            "frame start cannot be UNBOUNDED FOLLOWING",
        ),
    ] {
        let error = exec_err(&conn, sql);
        assert_eq!(
            (error.sqlstate.as_str(), error.message.as_str()),
            (sqlstate, message),
            "{sql}"
        );
    }
}

/// A parse error keeps the HINT of PostgreSQL (PG 18.7).
#[test]
fn parse_errors_have_the_hint_of_postgres() {
    let (_io, conn) = pg_connection();
    for (sql, sqlstate, hint) in [
        (
            r"SELECT U&'\zz'",
            "42601",
            r"Unicode escapes must be \XXXX or \+XXXXXX.",
        ),
        (
            r"SELECT E'\u12'",
            "22025",
            r"Unicode escapes must be \uXXXX or \UXXXXXXXX.",
        ),
        (
            r"CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM U&'\zz'; RETURN NEW; END $$",
            "42601",
            r"Unicode escapes must be \XXXX or \+XXXXXX.",
        ),
    ] {
        let error = exec_err(&conn, sql);
        assert_eq!(
            (error.sqlstate.as_str(), error.hint.as_deref()),
            (sqlstate, Some(hint)),
            "{sql}"
        );
    }
}

/// Core reserves the sqlite_ and __turso_ prefixes. PostgreSQL accepts them, so tursopg
/// fails with 0A000.
#[test]
fn engine_name_prefixes_are_not_supported() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE TABLE engine_prefix (a int)").unwrap();
    for sql in [
        "CREATE TABLE sqlite_t (a int)",
        "CREATE TABLE __turso_ns1_t (a int)",
        "CREATE INDEX sqlite_i ON engine_prefix (a)",
        "CREATE SEQUENCE __turso_ns1_s",
        "ALTER TABLE engine_prefix RENAME TO sqlite_t",
    ] {
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, "0A000", "{sql}: {}", e.message);
    }
}

/// DROP DOMAIN and DROP TYPE fail while an index expression or an index
/// predicate converts to the type, with PostgreSQL's DETAIL. The table stays
/// writable.
#[test]
fn a_type_that_an_index_converts_to_is_not_dropped() {
    for (create_type, index, drop) in [
        (
            "CREATE DOMAIN d AS int CHECK (VALUE > 0)",
            "CREATE INDEX ti ON t ((x::d))",
            "DROP DOMAIN d",
        ),
        (
            "CREATE DOMAIN d AS int CHECK (VALUE > 0)",
            "CREATE INDEX ti ON t (x) WHERE x::d > 0",
            "DROP DOMAIN d",
        ),
        (
            "CREATE TYPE d AS ENUM ('a', 'b')",
            "CREATE INDEX ti ON t ((x > 0 AND 'a'::d < 'b'::d))",
            "DROP TYPE d",
        ),
        (
            "CREATE TYPE d AS ENUM ('a', 'b')",
            "CREATE INDEX ti ON t (x) WHERE 'a'::d < 'b'::d",
            "DROP TYPE d",
        ),
    ] {
        let (_io, conn) = pg_connection();
        conn.execute(create_type).unwrap();
        conn.execute("CREATE TABLE t (x int)").unwrap();
        conn.execute(index).unwrap();
        let e = exec_err(&conn, drop);
        assert_eq!(e.sqlstate, "2BP01", "{index}");
        assert_eq!(
            e.message,
            "cannot drop type d because other objects depend on it"
        );
        assert_eq!(e.detail.as_deref(), Some("index ti depends on type d"));
        assert_eq!(
            e.hint.as_deref(),
            Some("Use DROP ... CASCADE to drop the dependent objects too.")
        );
        conn.execute("INSERT INTO t VALUES (1)").unwrap();
    }
}

/// DROP SCHEMA ... CASCADE cannot drop a column of another schema. Its error names the
/// schema, and its DETAIL lists each object that depends on a type of the schema.
#[test]
fn drop_schema_cascade_lists_the_objects_that_use_its_types() {
    let (_io, conn) = pg_connection();
    for statement in [
        "CREATE SCHEMA s",
        "CREATE DOMAIN s.a AS int",
        "CREATE DOMAIN s.b AS int",
        "CREATE TABLE t (x s.a)",
    ] {
        conn.execute(statement).unwrap();
    }
    let e = exec_err(&conn, "DROP SCHEMA s CASCADE");
    assert_eq!(e.sqlstate, "0A000");
    assert_eq!(
        e.message,
        "DROP SCHEMA \"s\" CASCADE is not supported when an object of another schema depends \
         on an object of the schema"
    );
    assert_eq!(
        e.detail.as_deref(),
        Some("column x of table t depends on type s.a")
    );
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
}

/// DROP TYPE lists each object that uses the type, in PostgreSQL's order: the
/// uses of the array type first, and an object that uses another dependent
/// after that dependent.
#[test]
fn drop_type_lists_the_objects_that_use_the_type() {
    for (statements, detail) in [
        (
            &[
                "CREATE TYPE e AS ENUM ('a', 'b')",
                "CREATE TABLE t (a int, x e DEFAULT 'a'::e, \
                 y int GENERATED ALWAYS AS (CASE WHEN 'a'::e < 'b'::e THEN 1 END) STORED, \
                 z e[], CHECK ('a'::e < 'b'::e))",
                "CREATE INDEX ti ON t (a) WHERE 'a'::e < 'b'::e",
                "CREATE DOMAIN d2 AS e",
                "CREATE FUNCTION f(e) RETURNS int LANGUAGE sql AS 'SELECT 1'",
                "CREATE POLICY p ON t USING ('a'::e < 'b'::e)",
            ][..],
            "column z of table t depends on type e[]\n\
             column x of table t depends on type e\n\
             column y of table t depends on type e\n\
             constraint t_check on table t depends on type e\n\
             index ti depends on type e\n\
             type d2 depends on type e\n\
             function f(e) depends on type e\n\
             policy p on table t depends on type e",
        ),
        (
            &[
                "CREATE TYPE e AS ENUM ('a', 'b')",
                "CREATE DOMAIN d2 AS e",
                "CREATE TABLE t (w d2, v e)",
            ][..],
            "type d2 depends on type e\n\
             column w of table t depends on type d2\n\
             column v of table t depends on type e",
        ),
        (
            &[
                "CREATE TYPE e AS ENUM ('a', 'b')",
                "CREATE TABLE t (x e, y e)",
                "CREATE TABLE u (z e)",
                "ALTER TABLE t ADD COLUMN w e",
            ][..],
            "column w of table t depends on type e\n\
             column y of table t depends on type e\n\
             column x of table t depends on type e\n\
             column z of table u depends on type e",
        ),
    ] {
        let (_io, conn) = pg_connection();
        for statement in statements {
            conn.execute(statement).unwrap();
        }
        let e = exec_err(&conn, "DROP TYPE e");
        assert_eq!(e.sqlstate, "2BP01");
        assert_eq!(
            e.message,
            "cannot drop type e because other objects depend on it"
        );
        assert_eq!(e.detail.as_deref(), Some(detail));
    }
}

/// DROP FUNCTION lists each object that uses the function, in PostgreSQL's
/// order. With several functions, the uses of the last one come first. DROP
/// SCHEMA lists the functions of the schema with their uses.
#[test]
fn drop_function_lists_the_objects_that_use_the_function() {
    for (statements, drop, message, detail) in [
        (
            &[
                "CREATE FUNCTION f() RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT 1'",
                "CREATE TABLE t (a int DEFAULT f(), c int)",
                "CREATE INDEX ti ON t ((c + f()))",
                "CREATE INDEX tj ON t (c) WHERE c > f()",
                "CREATE POLICY p ON t USING (c > f()) WITH CHECK (c < f())",
            ][..],
            "DROP FUNCTION f()",
            "cannot drop function f() because other objects depend on it",
            "default value for column a of table t depends on function f()\n\
             index ti depends on function f()\n\
             index tj depends on function f()\n\
             policy p on table t depends on function f()",
        ),
        (
            &[
                "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1'",
                "CREATE FUNCTION g() RETURNS int LANGUAGE sql AS 'SELECT 2'",
                "CREATE TABLE t (a int DEFAULT f(), b int DEFAULT g())",
            ][..],
            "DROP FUNCTION f(), g()",
            "cannot drop desired object(s) because other objects depend on them",
            "default value for column b of table t depends on function g()\n\
             default value for column a of table t depends on function f()",
        ),
        (
            &[
                "CREATE SCHEMA app",
                "CREATE FUNCTION app.f() RETURNS trigger LANGUAGE plpgsql \
                 AS 'BEGIN RETURN NEW; END'",
                "CREATE FUNCTION app.g() RETURNS trigger LANGUAGE plpgsql \
                 AS 'BEGIN RETURN NEW; END'",
                "CREATE TABLE t (a int)",
                "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION app.f()",
            ][..],
            "DROP SCHEMA app",
            "cannot drop schema app because other objects depend on it",
            "function app.f() depends on schema app\n\
             trigger tr on table t depends on function app.f()\n\
             function app.g() depends on schema app",
        ),
    ] {
        let (_io, conn) = pg_connection();
        for statement in statements {
            conn.execute(statement).unwrap();
        }
        let e = exec_err(&conn, drop);
        assert_eq!(e.sqlstate, "2BP01");
        assert_eq!(e.message, message);
        assert_eq!(e.detail.as_deref(), Some(detail));
    }
}

/// DROP SCHEMA lists the objects of the schema and the objects that use them, in PostgreSQL's
/// order. It does not list the parts of a table of the schema.
#[test]
fn drop_schema_lists_the_objects_of_the_schema() {
    for (statements, detail) in [
        (
            &[
                "CREATE TABLE s.t (id serial PRIMARY KEY, a int DEFAULT 3 CHECK (a > 0))",
                "CREATE INDEX ti ON s.t (a)",
                "CREATE SEQUENCE s.q",
                "CREATE TYPE s.m AS ENUM ('x')",
                "CREATE DOMAIN s.d AS int CHECK (VALUE > 0)",
                "CREATE FUNCTION s.f() RETURNS int LANGUAGE sql AS 'SELECT 1'",
                "CREATE TABLE u (m s.m, n int DEFAULT s.f(), t int REFERENCES s.t)",
            ][..],
            "table s.t depends on schema s\n\
             constraint u_t_fkey on table u depends on table s.t\n\
             sequence s.q depends on schema s\n\
             type s.m depends on schema s\n\
             column m of table u depends on type s.m\n\
             type s.d depends on schema s\n\
             function s.f() depends on schema s\n\
             default value for column n of table u depends on function s.f()",
        ),
        (
            &[
                "CREATE SEQUENCE s.q",
                "CREATE TYPE s.m AS ENUM ('x')",
                "CREATE DOMAIN s.d AS int CHECK (VALUE > 0)",
                "CREATE TABLE s.t (
                    id int GENERATED ALWAYS AS IDENTITY,
                    m s.m,
                    d s.d[],
                    g int GENERATED ALWAYS AS (1 + 1) STORED
                )",
                "CREATE INDEX ti ON s.t (m)",
                "ALTER SEQUENCE s.q OWNED BY s.t.id",
                "CREATE SEQUENCE s.r",
                "ALTER SEQUENCE s.r OWNED BY s.t.id",
                "CREATE TABLE s.c (a int, b int GENERATED ALWAYS AS (a + 1) STORED)",
            ][..],
            "type s.m depends on schema s\n\
             type s.d depends on schema s\n\
             table s.t depends on schema s\n\
             table s.c depends on schema s",
        ),
        (
            &[
                "CREATE EXTENSION pgcrypto SCHEMA s",
                "CREATE TABLE u (a uuid DEFAULT s.gen_random_uuid())",
            ][..],
            "extension pgcrypto depends on schema s\n\
             default value for column a of table u depends on function s.gen_random_uuid()",
        ),
    ] {
        let (_io, conn) = pg_connection();
        conn.execute("CREATE SCHEMA s").unwrap();
        for statement in statements {
            conn.execute(statement).unwrap();
        }
        let e = exec_err(&conn, "DROP SCHEMA s");
        assert_eq!(e.sqlstate, "2BP01");
        assert_eq!(
            e.message,
            "cannot drop schema s because other objects depend on it"
        );
        assert_eq!(e.detail.as_deref(), Some(detail));
        assert_eq!(
            e.hint.as_deref(),
            Some("Use DROP ... CASCADE to drop the dependent objects too.")
        );
    }
}

/// DROP TABLE, DROP SEQUENCE and ALTER TABLE ... DROP COLUMN give
/// PostgreSQL's DETAIL for an object that uses what they drop.
#[test]
fn drop_of_a_used_relation_lists_the_objects_that_use_it() {
    for (statements, drop, message, detail) in [
        (
            &[
                "CREATE TABLE u (z int)",
                "CREATE TABLE t (a int, b regclass DEFAULT 'u'::regclass)",
            ][..],
            "DROP TABLE u",
            "cannot drop table u because other objects depend on it",
            "default value for column b of table t depends on table u",
        ),
        (
            &[
                "CREATE SEQUENCE s",
                "CREATE TABLE t (a int, CHECK (a < nextval('s')))",
            ][..],
            "DROP SEQUENCE s",
            "cannot drop sequence s because other objects depend on it",
            "constraint t_a_check on table t depends on sequence s",
        ),
        (
            &[
                "CREATE TABLE u (a serial, c int)",
                "CREATE TABLE t (b int DEFAULT nextval('u_a_seq'))",
            ][..],
            "ALTER TABLE u DROP COLUMN a",
            "cannot drop column a of table u because other objects depend on it",
            "default value for column b of table t depends on sequence u_a_seq",
        ),
    ] {
        let (_io, conn) = pg_connection();
        for statement in statements {
            conn.execute(statement).unwrap();
        }
        let e = exec_err(&conn, drop);
        assert_eq!(e.sqlstate, "2BP01");
        assert_eq!(e.message, message);
        assert_eq!(e.detail.as_deref(), Some(detail));
    }
}
