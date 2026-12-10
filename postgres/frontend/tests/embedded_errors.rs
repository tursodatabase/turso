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

fn pg_connection_with_fk() -> (Arc<dyn turso_core::IO>, Connection) {
    let (io, conn) = pg_connection();
    conn.inner().set_foreign_keys_enabled(true);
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
        .query_runner(b"SELECT * FROM missing_table")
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
    let (_io, conn) = pg_connection_with_fk();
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
        ("SELECT zeroblob(1000000001)", "22001"),
        ("SELECT nextval('s_exhaust')", "2200H"),
    ] {
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, code, "wrong SQLSTATE for: {sql}, got {e:?}");
    }
}

#[test]
fn array_types_with_more_than_seven_dimensions_are_not_supported() {
    let (_io, conn) = pg_connection();
    conn.execute("CREATE DOMAIN posint AS INT").unwrap();
    conn.execute("CREATE TABLE seven (a INT[][][][][][][])")
        .unwrap();
    conn.execute("ALTER TABLE seven ADD COLUMN b posint[][][][][][][]")
        .unwrap();
    conn.execute("SELECT '{}'::int[][][][][][][]").unwrap();
    for sql in [
        "CREATE TABLE v3 (c4 INT[][][][][][][][])",
        "CREATE TABLE v3 (c4 posint[][][][][][][][])",
        "CREATE TABLE v3 (c4 _int4[][][][][][][])",
        "ALTER TABLE seven ADD COLUMN c int[][][][][][][][]",
        "SELECT '{}'::int[][][][][][][][]",
        "SELECT CAST('{}' AS posint[][][][][][][][])",
        "SELECT * FROM json_to_recordset('[]') AS x(a int[][][][][][][][])",
    ] {
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, "0A000", "{sql}: {e:?}");
        assert_eq!(
            e.to_string(),
            "an array type with 8 dimensions (at most 7) is not supported",
            "{sql}"
        );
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
        assert!(
            matches!(e.core_error(), LimboError::DivisionByZero),
            "expected DivisionByZero for {sql}, got: {e:?}"
        );
        assert_eq!(e.sqlstate, "22012");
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
        ("CREATE VIEW nosuchschema.v AS SELECT 1", "3F000"),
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
    let (_io, conn) = pg_connection_with_fk();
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
    let (_io, conn) = pg_connection_with_fk();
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
fn foreign_key_update_keeps_key_values_when_later_rows_reuse_registers() {
    let (_io, conn) = pg_connection_with_fk();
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
    let (_io, conn) = pg_connection_with_fk();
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
        let (_io, conn) = pg_connection_with_fk();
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
    let (_io, conn) = pg_connection_with_fk();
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
        let (_io, conn) = pg_connection_with_fk();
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
        let (_io, conn) = pg_connection_with_fk();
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
    let (_io, conn) = pg_connection_with_fk();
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
    let (_io, conn) = pg_connection_with_fk();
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
        let (_io, conn) = pg_connection_with_fk();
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
    let (_io, conn) = pg_connection_with_fk();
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
        let (_io, conn) = pg_connection_with_fk();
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
        let (_io, conn) = pg_connection_with_fk();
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
        let (_io, conn) = pg_connection_with_fk();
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
        let (_io, conn) = pg_connection_with_fk();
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
        let (_io, conn) = pg_connection_with_fk();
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
        let (_io, conn) = pg_connection_with_fk();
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
        let (_io, conn) = pg_connection_with_fk();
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
        let (_io, conn) = pg_connection_with_fk();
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
                let (_io, conn) = pg_connection_with_fk();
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
        let (_io, conn) = pg_connection_with_fk();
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
        let (_io, conn) = pg_connection_with_fk();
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
        let (_io, conn) = pg_connection_with_fk();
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
        let (_io, conn) = pg_connection_with_fk();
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
        let (_io, conn) = pg_connection_with_fk();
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
        let (_io, conn) = pg_connection_with_fk();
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
fn foreign_key_referenced_parent_key_shows_custom_type_values_as_the_user_wrote_them() {
    let (_io, conn) = pg_connection_with_fk();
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

#[test]
fn constraint_details_show_custom_type_values_as_the_user_wrote_them() {
    let (_io, conn) = pg_connection();
    for sql in [
        "CREATE TABLE t_pk (id uuid PRIMARY KEY)",
        "INSERT INTO t_pk VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')",
        "CREATE TABLE t_j (j jsonb UNIQUE)",
        "INSERT INTO t_j VALUES ('{\"a\":1}')",
        "CREATE TABLE t_u (k INT PRIMARY KEY, id uuid UNIQUE)",
        "INSERT INTO t_u VALUES (1, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'), (2, 'b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')",
        // A column named `value` is not the `value` of a type.
        "CREATE TABLE t_ck (value INT, id uuid, n INT CHECK (n > 0))",
        "CREATE TABLE t_nn (id uuid, n INT NOT NULL, b uuid NOT NULL)",
        "CREATE TABLE t_arr (a INT[] UNIQUE, ids uuid[], n INT CHECK (n > 0))",
        "CREATE TABLE t_bool (b boolean UNIQUE, bs boolean[], n INT CHECK (n > 0))",
        "INSERT INTO t_bool VALUES (true, NULL, 1)",
        "INSERT INTO t_arr VALUES ('{1,2}', NULL, 1)",
    ] {
        conn.execute(sql).unwrap();
    }
    for (sql, detail) in [
        (
            "INSERT INTO t_pk VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')",
            "Key (id)=(a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11) already exists.",
        ),
        (
            "INSERT INTO t_j VALUES ('{\"a\":1}')",
            "Key (j)=({\"a\": 1}) already exists.",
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
        // `n` is checked before the row is encoded, `b` after.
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
            "INSERT INTO t_arr VALUES ('{1,2}', NULL, 1)",
            "Key (a)=({1,2}) already exists.",
        ),
        (
            "INSERT INTO t_arr VALUES ('{3}', '{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}', 0)",
            "Failing row contains ({3}, {a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}, 0).",
        ),
    ] {
        let e = exec_err(&conn, sql);
        assert_eq!(constraint_violation(&e).detail.as_deref(), Some(detail), "{sql}");
    }
}

#[test]
fn foreign_key_details_show_custom_type_values_as_the_user_wrote_them() {
    let (_io, conn) = pg_connection_with_fk();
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
fn a_foreign_key_error_undoes_the_statement_and_keeps_the_transaction() {
    let int = |v: i64| Value::from_i64(v);
    for sql in [
        "UPDATE OR FAIL child SET pid = 99",
        "INSERT OR ROLLBACK INTO child VALUES (2, 99)",
        "INSERT OR FAIL INTO child VALUES (2, 1), (3, 99)",
    ] {
        let (_io, pg) = pg_connection_with_fk();
        let conn = pg.inner();
        conn.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY)")
            .unwrap();
        pg.execute(
            "CREATE TABLE child (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parent(id))",
        )
        .unwrap();
        conn.execute("INSERT INTO parent VALUES (1)").unwrap();
        conn.execute("INSERT INTO child VALUES (1, 1)").unwrap();
        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO parent VALUES (7)").unwrap();
        let error = conn.execute(sql).unwrap_err();
        assert_eq!(ErrorReport::from(&error).sqlstate, "23503", "{sql}");
        assert!(
            matches!(error, LimboError::ConstraintViolation(_)),
            "{error:?}"
        );
        let mut stmt = conn
            .prepare("SELECT id, pid FROM child ORDER BY id")
            .unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![int(1), int(1)]],
            "{sql}"
        );
        let mut stmt = conn.prepare("SELECT id FROM parent ORDER BY id").unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![int(1)], vec![int(7)]],
            "{sql}"
        );
        assert!(!conn.get_auto_commit(), "{sql}");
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
    conn.inner()
        .execute("PRAGMA wal_checkpoint(TRUNCATE)")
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
                encoder.encode_row(stmt.row().unwrap(), &mut output);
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
                conn.inner().set_foreign_keys_enabled(true);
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
    conn.execute("CREATE TABLE t (v INT); CREATE VIEW v AS SELECT v FROM t")
        .unwrap();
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
    for sql in ["CREATE INDEX ON t (v)", "DROP VIEW v", "DROP VIEW t"] {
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

impl turso_core::Clock for CountedYieldIO {
    fn current_time_monotonic(&self) -> turso_core::MonotonicInstant {
        self.inner.current_time_monotonic()
    }

    fn current_time_wall_clock(&self) -> turso_core::WallClockInstant {
        self.inner.current_time_wall_clock()
    }
}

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
        ("EXPLAIN SELECT v FROM results", Rows),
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
        .query_runner(b"SET application_name = 'runner'; SELECT 1")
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
fn transaction_isolation_parameters() {
    let (_io, conn) = pg_connection();
    assert_eq!(
        show(&conn, "SHOW default_transaction_isolation"),
        "repeatable read"
    );
    assert_eq!(show(&conn, "SHOW transaction_isolation"), "repeatable read");

    for sql in [
        "SET default_transaction_isolation = 'read committed'",
        "SET default_transaction_isolation = 'read uncommitted'",
        "SET transaction_isolation = 'read committed'",
    ] {
        conn.execute("BEGIN").unwrap();
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, "0A000", "{sql}: {e:?}");
        conn.execute("ROLLBACK").unwrap();
    }
    // PostgreSQL ignores the case of the value but not its spaces.
    for sql in [
        "SET default_transaction_isolation = 'bogus'",
        "SET default_transaction_isolation = ' repeatable read'",
        "SET transaction_isolation = 'repeatable read '",
        "SET default_transaction_isolation = E'repeatable read\\n'",
        "SELECT set_config('default_transaction_isolation', ' repeatable read', false)",
    ] {
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, "22023", "{sql}: {e:?}");
    }
    conn.execute("SET default_transaction_isolation = 'REPEATABLE READ'")
        .unwrap();

    for sql in [
        "RESET transaction_isolation",
        "SET transaction_isolation TO DEFAULT",
        "SELECT set_config('transaction_isolation', NULL, false)",
    ] {
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, "0A000", "{sql}: {e:?}");
    }

    for reset in [
        "RESET default_transaction_isolation",
        "SET default_transaction_isolation TO DEFAULT",
        "RESET ALL",
    ] {
        conn.execute("SET default_transaction_isolation = 'SERIALIZABLE'")
            .unwrap();
        assert_eq!(
            show(&conn, "SHOW default_transaction_isolation"),
            "serializable"
        );
        conn.execute(reset).unwrap();
        assert_eq!(
            show(&conn, "SHOW default_transaction_isolation"),
            "repeatable read",
            "{reset}"
        );
    }

    // SET LOCAL is accepted and ends with the transaction.
    conn.execute("BEGIN").unwrap();
    conn.execute("SET LOCAL default_transaction_isolation = 'repeatable read'")
        .unwrap();
    assert_eq!(show(&conn, "SHOW transaction_isolation"), "repeatable read");
    conn.execute("COMMIT").unwrap();
    assert_eq!(
        show(&conn, "SHOW default_transaction_isolation"),
        "repeatable read"
    );

    // A statement outside a transaction block reports the default level, also while it reads a
    // table.
    conn.execute("CREATE TABLE iso_t(a int)").unwrap();
    conn.execute("INSERT INTO iso_t VALUES (1)").unwrap();
    assert_eq!(
        show(
            &conn,
            "SELECT current_setting('transaction_isolation') FROM iso_t"
        ),
        "repeatable read"
    );

    // DDL makes the transaction the only writer, but it keeps its level.
    conn.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        .unwrap();
    conn.execute("CREATE TABLE ddl_in_tx(x int)").unwrap();
    assert_eq!(show(&conn, "SHOW transaction_isolation"), "repeatable read");
    conn.execute("ROLLBACK").unwrap();
}

fn show(conn: &Connection, sql: &str) -> String {
    let mut stmt = conn.prepare(sql).unwrap();
    let rows = stmt.run_collect_rows().unwrap();
    assert_eq!(rows.len(), 1, "{sql}");
    rows[0][0].to_text().unwrap().to_string()
}

/// Two connections to one new in-memory database, with table `t` holding (1, 10) and
/// (2, 20).
fn two_pg_connections() -> (Arc<dyn turso_core::IO>, Connection, Connection) {
    let (io, db) =
        turso_pg::open_database(":memory:", None, OpenFlags::default(), DatabaseOpts::new())
            .unwrap();
    let first = Connection::connect(&db).unwrap();
    let second = Connection::connect(&db).unwrap();
    first
        .execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
        .unwrap();
    first
        .execute("INSERT INTO t VALUES (1, 10), (2, 20)")
        .unwrap();
    (io, first, second)
}

#[test]
fn serializable_write_skew_is_40001() {
    let (_io, first, second) = two_pg_connections();
    for conn in [&first, &second] {
        conn.execute("BEGIN ISOLATION LEVEL SERIALIZABLE").unwrap();
        let mut stmt = conn.prepare("SELECT sum(v) FROM t").unwrap();
        assert_eq!(stmt.run_collect_rows().unwrap()[0][0], Value::from_i64(30));
    }
    first.execute("UPDATE t SET v = 11 WHERE id = 1").unwrap();
    second.execute("UPDATE t SET v = 21 WHERE id = 2").unwrap();
    first.execute("COMMIT").unwrap();
    let e = exec_err(&second, "COMMIT");
    assert_eq!(e.sqlstate, "40001", "{e:?}");
    assert_eq!(
        e.message,
        "could not serialize access due to read/write dependencies among transactions"
    );
    assert_eq!(second.transaction_state(), TransactionState::Idle);

    let mut stmt = second.prepare("SELECT v FROM t ORDER BY id").unwrap();
    assert_eq!(
        stmt.run_collect_rows().unwrap(),
        vec![vec![Value::from_i64(11)], vec![Value::from_i64(20)]]
    );
}

/// SAVEPOINT and RELEASE begin the MVCC transaction while it is READ ONLY, and
/// PostgreSQL still accepts a change to READ WRITE after them. The transaction must
/// then check its reads at COMMIT.
#[test]
fn serializable_write_skew_after_read_only_savepoint_is_40001() {
    let (_io, first, second) = two_pg_connections();
    first.execute("BEGIN ISOLATION LEVEL SERIALIZABLE").unwrap();
    for sql in [
        "BEGIN ISOLATION LEVEL SERIALIZABLE, READ ONLY",
        "SAVEPOINT s",
        "RELEASE s",
        "SET TRANSACTION READ WRITE",
    ] {
        second.execute(sql).unwrap();
    }
    for conn in [&first, &second] {
        let mut stmt = conn.prepare("SELECT sum(v) FROM t").unwrap();
        assert_eq!(stmt.run_collect_rows().unwrap()[0][0], Value::from_i64(30));
    }
    first.execute("UPDATE t SET v = 11 WHERE id = 1").unwrap();
    second.execute("UPDATE t SET v = 21 WHERE id = 2").unwrap();
    first.execute("COMMIT").unwrap();
    let e = exec_err(&second, "COMMIT");
    assert_eq!(e.sqlstate, "40001", "{e:?}");
}

#[test]
fn write_skew_commits_at_repeatable_read() {
    let (_io, first, second) = two_pg_connections();
    for conn in [&first, &second] {
        conn.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
            .unwrap();
        let mut stmt = conn.prepare("SELECT sum(v) FROM t").unwrap();
        assert_eq!(stmt.run_collect_rows().unwrap()[0][0], Value::from_i64(30));
    }
    first.execute("UPDATE t SET v = 11 WHERE id = 1").unwrap();
    second.execute("UPDATE t SET v = 21 WHERE id = 2").unwrap();
    first.execute("COMMIT").unwrap();
    second.execute("COMMIT").unwrap();
}

#[test]
fn set_transaction_isolation_after_query_is_25001() {
    let (_io, conn) = pg_connection();
    for (setup, sql, message) in [
        (
            &["BEGIN", "SELECT 1"][..],
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
            "SET TRANSACTION ISOLATION LEVEL must be called before any query",
        ),
        (
            &["BEGIN", "SELECT 1"][..],
            "SET transaction_isolation = 'serializable'",
            "SET TRANSACTION ISOLATION LEVEL must be called before any query",
        ),
        (
            &["BEGIN", "SELECT 1"][..],
            "BEGIN ISOLATION LEVEL SERIALIZABLE",
            "SET TRANSACTION ISOLATION LEVEL must be called before any query",
        ),
        (
            &["BEGIN"][..],
            "SELECT set_config('transaction_isolation', 'serializable', false)",
            "SET TRANSACTION ISOLATION LEVEL must be called before any query",
        ),
        (
            &["BEGIN", "SAVEPOINT s"][..],
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
            "SET TRANSACTION ISOLATION LEVEL must not be called in a subtransaction",
        ),
    ] {
        for statement in setup {
            conn.execute(statement).unwrap();
        }
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, "25001", "{sql}: {e:?}");
        assert_eq!(e.message, message, "{sql}");
        assert_eq!(conn.transaction_state(), TransactionState::Aborted, "{sql}");
        conn.execute("ROLLBACK").unwrap();
    }

    // Setting the level that the transaction already has is accepted after a query.
    conn.execute("BEGIN").unwrap();
    conn.execute("SELECT 1").unwrap();
    conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .unwrap();
    conn.execute("COMMIT").unwrap();
}

/// PostgreSQL runs the statements of a simple query in one implicit transaction, so a
/// snapshot that a statement takes is the first query of a BEGIN later in the query.
#[test]
fn isolation_change_after_query_in_same_simple_query_is_25001() {
    let (_io, conn) = pg_connection();
    let e = exec_err(&conn, "SELECT 1; BEGIN ISOLATION LEVEL SERIALIZABLE");
    assert_eq!(e.sqlstate, "25001", "{e:?}");
    assert_eq!(conn.transaction_state(), TransactionState::Idle);
    assert_eq!(show(&conn, "SHOW transaction_isolation"), "repeatable read");

    let e = exec_err(
        &conn,
        "SELECT 1; BEGIN; SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
    );
    assert_eq!(e.sqlstate, "25001", "{e:?}");
    assert_eq!(conn.transaction_state(), TransactionState::Aborted);
    conn.execute("ROLLBACK").unwrap();

    // Outside a transaction block too, a change after a query fails with 25001.
    for sql in [
        "SELECT 1; SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        "SELECT 1; SET transaction_isolation = 'serializable'",
        "SELECT set_config('transaction_isolation', 'serializable', false)",
    ] {
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, "25001", "{sql}: {e:?}");
        assert_eq!(conn.transaction_state(), TransactionState::Idle, "{sql}");
    }

    // SET takes no snapshot, COMMIT ends the transaction of the snapshot, and a
    // query of its own is a transaction of its own.
    for sql in [
        "SET search_path = public; BEGIN ISOLATION LEVEL SERIALIZABLE",
        "SELECT 1; BEGIN; COMMIT; BEGIN ISOLATION LEVEL SERIALIZABLE",
    ] {
        conn.execute(sql).unwrap();
        assert_eq!(
            show(&conn, "SHOW transaction_isolation"),
            "serializable",
            "{sql}"
        );
        conn.execute("ROLLBACK").unwrap();
    }
    conn.execute("SELECT 1").unwrap();
    conn.execute("BEGIN ISOLATION LEVEL SERIALIZABLE").unwrap();
    conn.execute("ROLLBACK").unwrap();

    // Setting the level that the transaction already has is accepted.
    conn.execute("SELECT 1; BEGIN ISOLATION LEVEL REPEATABLE READ")
        .unwrap();
    conn.execute("ROLLBACK").unwrap();

    // The implicit transaction keeps the level that it began with. A later change of
    // the default does not change it, and COMMIT ends it.
    for sql in [
        "SELECT 1; SET default_transaction_isolation = 'serializable'; \
         BEGIN ISOLATION LEVEL SERIALIZABLE",
        "SET default_transaction_isolation = 'serializable'; SELECT 1; \
         BEGIN ISOLATION LEVEL SERIALIZABLE",
    ] {
        conn.execute("SET default_transaction_isolation = 'repeatable read'")
            .unwrap();
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, "25001", "{sql}: {e:?}");
    }
    for (sql, level) in [
        (
            "SELECT 1; SET default_transaction_isolation = 'serializable'; \
             BEGIN ISOLATION LEVEL REPEATABLE READ",
            "repeatable read",
        ),
        (
            "SELECT 1; SET default_transaction_isolation = 'serializable'; BEGIN",
            "repeatable read",
        ),
        (
            "SET default_transaction_isolation = 'serializable'; BEGIN",
            "repeatable read",
        ),
        (
            "SELECT 1; SET default_transaction_isolation = 'serializable'; BEGIN; \
             SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
            "repeatable read",
        ),
        (
            "SET default_transaction_isolation = 'serializable'; \
             BEGIN ISOLATION LEVEL SERIALIZABLE",
            "serializable",
        ),
        (
            "SET default_transaction_isolation = 'serializable'; BEGIN; COMMIT; BEGIN",
            "serializable",
        ),
    ] {
        conn.execute("SET default_transaction_isolation = 'repeatable read'")
            .unwrap();
        conn.execute(sql).unwrap();
        assert_eq!(show(&conn, "SHOW transaction_isolation"), level, "{sql}");
        conn.execute("ROLLBACK").unwrap();
    }

    // A change of the level outside a block compares with the level of the implicit
    // transaction, not with the new default.
    for sql in [
        "SET default_transaction_isolation = 'serializable'; \
         SET TRANSACTION ISOLATION LEVEL SERIALIZABLE; BEGIN",
        "SET default_transaction_isolation = 'serializable'; \
         SET transaction_isolation = 'serializable'; SELECT 1; \
         BEGIN ISOLATION LEVEL SERIALIZABLE",
    ] {
        conn.execute("SET default_transaction_isolation = 'repeatable read'")
            .unwrap();
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, "0A000", "{sql}: {e:?}");
    }
    conn.execute("SET default_transaction_isolation = 'repeatable read'")
        .unwrap();
    conn.execute(
        "SET default_transaction_isolation = 'serializable'; \
         SET TRANSACTION ISOLATION LEVEL REPEATABLE READ; BEGIN",
    )
    .unwrap();
    assert_eq!(show(&conn, "SHOW transaction_isolation"), "repeatable read");
    conn.execute("ROLLBACK").unwrap();
}

/// The rows of the last statement of a simple query.
fn last_rows(conn: &Connection, sql: &str) -> Vec<String> {
    let mut rows = Vec::new();
    for stmt in conn.query_runner(sql.as_bytes()) {
        let mut stmt = stmt.unwrap().unwrap();
        rows = stmt
            .run_collect_rows()
            .unwrap()
            .iter()
            .map(|row| row[0].to_text().unwrap().to_string())
            .collect();
    }
    rows
}

/// A simple query outside a transaction block runs in one implicit transaction, which
/// keeps the level that it began with.
#[test]
fn show_transaction_isolation_in_implicit_transaction() {
    let (_io, conn) = pg_connection();
    for (default, other) in [
        ("repeatable read", "serializable"),
        ("serializable", "repeatable read"),
    ] {
        conn.execute(format!("SET default_transaction_isolation = '{default}'"))
            .unwrap();
        for show in [
            "SHOW transaction_isolation",
            "SELECT current_setting('transaction_isolation')",
        ] {
            let sql = format!("SET default_transaction_isolation = '{other}'; {show}");
            assert_eq!(last_rows(&conn, &sql), [default], "{sql}");
            assert_eq!(last_rows(&conn, show), [other], "{show}");
            conn.execute(format!("SET default_transaction_isolation = '{default}'"))
                .unwrap();
        }
    }

    // A RELEASE of a savepoint that began the transaction ends it, and the next
    // statement begins a new implicit transaction at the new default.
    conn.execute("SET default_transaction_isolation = 'repeatable read'")
        .unwrap();
    conn.execute("SAVEPOINT a").unwrap();
    let sql = "SET default_transaction_isolation = 'serializable'; RELEASE a; \
               SHOW transaction_isolation";
    assert_eq!(last_rows(&conn, sql), ["serializable"]);
}

#[test]
fn set_transaction_isolation_after_savepoint_ends_is_0a000() {
    let (_io, conn) = pg_connection();
    // PostgreSQL accepts the change after the savepoint ends. In Turso SAVEPOINT
    // begins the transaction of the engine and fixes its level.
    for end in ["RELEASE s", "ROLLBACK TO s"] {
        conn.execute("BEGIN").unwrap();
        conn.execute("SAVEPOINT s").unwrap();
        conn.execute(end).unwrap();
        if end.starts_with("ROLLBACK") {
            conn.execute("RELEASE s").unwrap();
        }
        let e = exec_err(&conn, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE");
        assert_eq!(e.sqlstate, "0A000", "{end}: {e:?}");
        conn.execute("ROLLBACK").unwrap();
    }
}

#[test]
fn read_committed_is_0a000() {
    let (_io, conn) = pg_connection();
    for sql in [
        "BEGIN ISOLATION LEVEL READ COMMITTED",
        "START TRANSACTION ISOLATION LEVEL READ UNCOMMITTED",
    ] {
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, "0A000", "{sql}: {e:?}");
    }
    conn.execute("BEGIN").unwrap();
    let e = exec_err(&conn, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED");
    assert_eq!(e.sqlstate, "0A000", "{e:?}");
    conn.execute("ROLLBACK").unwrap();
}

#[test]
fn show_transaction_isolation() {
    let (_io, conn) = pg_connection();
    conn.execute("BEGIN ISOLATION LEVEL SERIALIZABLE").unwrap();
    assert_eq!(show(&conn, "SHOW transaction_isolation"), "serializable");
    assert_eq!(
        show(&conn, "SHOW default_transaction_isolation"),
        "repeatable read"
    );
    conn.execute("COMMIT").unwrap();
    assert_eq!(show(&conn, "SHOW transaction_isolation"), "repeatable read");

    conn.execute("BEGIN").unwrap();
    conn.execute("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .unwrap();
    assert_eq!(show(&conn, "SHOW transaction_isolation"), "serializable");
    conn.execute("ROLLBACK").unwrap();

    // Outside a transaction block, PostgreSQL applies the level to the rest of the
    // implicit transaction. Turso does not apply a change to the implicit transaction,
    // so it refuses it.
    for sql in [
        "SET transaction_isolation = 'serializable'",
        "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
    ] {
        let e = exec_err(&conn, sql);
        assert_eq!(e.sqlstate, "0A000", "{sql}: {e:?}");
    }
    conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .unwrap();
    assert_eq!(show(&conn, "SHOW transaction_isolation"), "repeatable read");

    conn.execute("SET default_transaction_isolation = 'serializable'")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    assert_eq!(show(&conn, "SHOW transaction_isolation"), "serializable");
    conn.execute("COMMIT").unwrap();
}
