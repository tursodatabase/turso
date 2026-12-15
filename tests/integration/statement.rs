use crate::common::TempDatabase;
use std::sync::Arc;
use std::task::Waker;
use tempfile::TempDir;
use turso_core::security::roles::SessionRole;
use turso_core::vdbe::{ProgramExecutionState, StepResult};
use turso_core::ConnectOpts;
use turso_core::ConstraintKind;
use turso_core::Database;
use turso_core::DatabaseOpts;
use turso_core::ErrorAction;
use turso_core::LimboError;
use turso_core::MemoryIO;
use turso_core::OpenFlags;
use turso_core::StatementStatusCounter;
use turso_core::Value;
use turso_core::IO;
use turso_sqlite::SqliteDialect;

#[test]
fn public_helper_statement_errors_preserve_sqlite_variants() {
    let conn = constraint_test_connection();
    let mut stmt = conn
        .prepare_internal("INSERT INTO parent VALUES (1, 'b', 1)")
        .unwrap();
    let error = stmt.run_ignore_rows().unwrap_err();
    assert!(matches!(error, LimboError::Constraint(_)), "{error:?}");
    assert_eq!(error.to_string(), "UNIQUE constraint failed: parent.id");
    assert_eq!(error.sqlite_result_code(), 19);
}

#[test]
fn public_constraint_errors_preserve_sqlite_variants() {
    for (sql, _, message, foreign_key, _) in constraint_error_cases() {
        for with_waker in [false, true] {
            let conn = constraint_test_connection();
            let mut stmt = conn.prepare(sql).unwrap();
            let error = loop {
                let result = if with_waker {
                    stmt.step_with_waker(Waker::noop())
                } else {
                    stmt.step()
                };
                match result {
                    Err(error) => break error,
                    Ok(StepResult::IO | StepResult::Yield | StepResult::Sleep { .. }) => {
                        stmt._io().step().unwrap();
                    }
                    Ok(result) => panic!("expected constraint error, got {result:?}: {sql}"),
                }
            };
            if foreign_key {
                assert!(
                    matches!(error, LimboError::ForeignKeyConstraint(_)),
                    "{sql}: {error:?}"
                );
            } else {
                assert!(
                    matches!(error, LimboError::Constraint(_)),
                    "{sql}: {error:?}"
                );
            }
            assert_eq!(error.to_string(), message, "{sql}");
            assert_eq!(error.sqlite_result_code(), 19, "{sql}");
        }
    }
}

#[test]
fn public_reset_preserves_sqlite_foreign_key_error() {
    let conn = constraint_test_connection();
    let mut stmt = conn
        .prepare("INSERT INTO deferred_child VALUES (99) RETURNING pid")
        .unwrap();
    loop {
        match stmt.step().unwrap() {
            StepResult::Row => break,
            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                stmt._io().step().unwrap();
            }
            result => panic!("expected RETURNING row, got {result:?}"),
        }
    }
    let error = stmt.reset().unwrap_err();
    assert!(
        matches!(error, LimboError::ForeignKeyConstraint(_)),
        "{error:?}"
    );
    assert_eq!(error.to_string(), "FOREIGN KEY constraint failed");
    assert_eq!(error.sqlite_result_code(), 19);
}

/// RAISE and a constraint's own ON CONFLICT clause halt with their own
/// action, and the error still reports the halt's result code. A RAISE error
/// is a Raise error, and a failed constraint stays a constraint violation
/// whatever its action.
#[test]
fn errors_with_their_own_action_keep_the_extended_result_code() {
    let is_raise_abort: fn(&LimboError) -> bool =
        |error| matches!(error, LimboError::Raise(ErrorAction::Abort, _));
    let is_violation: fn(&LimboError) -> bool =
        |error| matches!(error, LimboError::ConstraintViolation(_));
    for (sql, message, extended_code, has_expected_variant) in [
        (
            "INSERT INTO raise_abort VALUES (1)",
            "nope",
            1811,
            is_raise_abort,
        ),
        (
            "INSERT INTO unique_rollback VALUES (1)",
            "UNIQUE constraint failed: unique_rollback.a",
            2067,
            is_violation,
        ),
    ] {
        let conn = constraint_test_connection();
        let mut stmt = conn.prepare(sql).unwrap();
        let error = loop {
            match stmt.step_with_structured_errors() {
                Err(error) => break error,
                Ok(StepResult::IO | StepResult::Yield | StepResult::Sleep { .. }) => {
                    stmt._io().step().unwrap();
                }
                Ok(result) => panic!("expected constraint error, got {result:?}: {sql}"),
            }
        };
        assert!(has_expected_variant(&error), "{sql}: {error:?}");
        assert_eq!(error.to_string(), message, "{sql}");
        assert_eq!(error.sqlite_result_code(), 19, "{sql}");
        assert_eq!(error.sqlite_extended_result_code(), extended_code, "{sql}");
    }
}

#[test]
fn internal_constraint_errors_are_structured() {
    for (sql, kind, message, foreign_key, extended_code) in constraint_error_cases() {
        let conn = constraint_test_connection();
        let mut stmt = conn.prepare(sql).unwrap();
        let error = step_until_structured_error(&mut stmt, sql);
        let LimboError::ConstraintViolation(violation) = &error else {
            panic!("{sql}: {error:?}");
        };
        assert_eq!(violation.kind, kind, "{sql}");
        assert_eq!(error.to_string(), message, "{sql}");
        assert_eq!(
            violation.kind == ConstraintKind::ForeignKey,
            foreign_key,
            "{sql}"
        );
        assert_eq!(error.sqlite_result_code(), 19, "{sql}");
        assert_eq!(error.sqlite_extended_result_code(), extended_code, "{sql}");
    }
}

/// The instructions that fail a constraint (Halt, HaltIfNull and
/// FkCounter) carry the table, the columns and the values of the
/// violation.
#[test]
fn constraint_violations_name_their_table_columns_and_values() {
    for (sql, kind, table, column) in [
        (
            "INSERT INTO parent VALUES (1, 'b', 1)",
            ConstraintKind::PrimaryKey,
            "parent",
            "id",
        ),
        (
            "INSERT INTO parent VALUES (2, NULL, 1)",
            ConstraintKind::NotNull,
            "parent",
            "code",
        ),
        (
            "UPDATE child SET pid = 99",
            ConstraintKind::ForeignKey,
            "child",
            "pid",
        ),
    ] {
        let conn = constraint_test_connection();
        let mut stmt = conn.prepare(sql).unwrap();
        let error = step_until_structured_error(&mut stmt, sql);
        let LimboError::ConstraintViolation(violation) = error else {
            panic!("{sql}: expected a structured constraint error, got {error:?}");
        };
        assert_eq!(violation.kind, kind, "{sql}");
        assert_eq!(violation.table_name.as_deref(), Some(table), "{sql}");
        assert_eq!(violation.column_names, vec![column], "{sql}");
        assert!(!violation.values.is_empty(), "{sql}");
    }
}

fn step_until_structured_error(stmt: &mut turso_core::Statement, sql: &str) -> LimboError {
    loop {
        match stmt.step_with_structured_errors() {
            Err(error) => return error,
            Ok(StepResult::IO | StepResult::Yield | StepResult::Sleep { .. }) => {
                stmt._io().step().unwrap();
            }
            Ok(result) => panic!("expected constraint error, got {result:?}: {sql}"),
        }
    }
}

fn constraint_error_cases() -> [(&'static str, ConstraintKind, &'static str, bool, i32); 13] {
    [
        (
            "INSERT INTO parent VALUES (1, 'b', 1)",
            ConstraintKind::PrimaryKey,
            "UNIQUE constraint failed: parent.id",
            false,
            1555,
        ),
        (
            "INSERT INTO parent VALUES (2, 'a', 1)",
            ConstraintKind::Unique,
            "UNIQUE constraint failed: parent.code",
            false,
            2067,
        ),
        (
            "INSERT INTO parent VALUES (2, NULL, 1)",
            ConstraintKind::NotNull,
            "NOT NULL constraint failed: parent.code",
            false,
            1299,
        ),
        (
            "INSERT INTO parent VALUES (2, 'b', -1)",
            ConstraintKind::Check,
            "CHECK constraint failed: positive",
            false,
            275,
        ),
        (
            "INSERT INTO child VALUES (99)",
            ConstraintKind::ForeignKey,
            "FOREIGN KEY constraint failed",
            true,
            787,
        ),
        (
            "DELETE FROM parent",
            ConstraintKind::ForeignKey,
            "FOREIGN KEY constraint failed",
            true,
            787,
        ),
        (
            "INSERT INTO deferred_child VALUES (99)",
            ConstraintKind::ForeignKey,
            "FOREIGN KEY constraint failed",
            true,
            787,
        ),
        (
            "INSERT INTO trigger_source VALUES (1)",
            ConstraintKind::PrimaryKey,
            "UNIQUE constraint failed: parent.id",
            false,
            1555,
        ),
        (
            "INSERT INTO text_key VALUES ('k')",
            ConstraintKind::PrimaryKey,
            "UNIQUE constraint failed: text_key.k",
            false,
            1555,
        ),
        (
            "INSERT INTO pair_key VALUES (1, 1)",
            ConstraintKind::PrimaryKey,
            "UNIQUE constraint failed: pair_key.a, pair_key.b",
            false,
            1555,
        ),
        (
            "UPDATE pair_key SET b = 1 WHERE b = 2",
            ConstraintKind::PrimaryKey,
            "UNIQUE constraint failed: pair_key.a, pair_key.b",
            false,
            1555,
        ),
        (
            "INSERT INTO pair_key VALUES (1, 2) ON CONFLICT DO UPDATE SET b = 1",
            ConstraintKind::PrimaryKey,
            "UNIQUE constraint failed: pair_key.a, pair_key.b",
            false,
            1555,
        ),
        (
            "INSERT INTO strict_int VALUES ('x')",
            ConstraintKind::Datatype,
            "cannot store TEXT value in INTEGER column strict_int.a",
            false,
            3091,
        ),
    ]
}

fn constraint_test_connection() -> Arc<turso_core::Connection> {
    let conn = open_test_connection().unwrap();
    conn.set_foreign_keys_enabled(true);
    for sql in [
        "CREATE TABLE parent (id INTEGER PRIMARY KEY, code TEXT NOT NULL UNIQUE, score INTEGER CONSTRAINT positive CHECK (score > 0))",
        "CREATE TABLE child (pid INTEGER REFERENCES parent(id))",
        "CREATE TABLE deferred_child (pid INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)",
        "CREATE TABLE trigger_source (id INTEGER)",
        "CREATE TRIGGER duplicate_parent AFTER INSERT ON trigger_source BEGIN INSERT INTO parent VALUES (NEW.id, 'b', 1); END",
        "INSERT INTO parent VALUES (1, 'a', 1)",
        "INSERT INTO child VALUES (1)",
        "CREATE TABLE text_key (k TEXT PRIMARY KEY)",
        "INSERT INTO text_key VALUES ('k')",
        "CREATE TABLE pair_key (a, b, PRIMARY KEY (a, b))",
        "INSERT INTO pair_key VALUES (1, 1), (1, 2)",
        "CREATE TABLE strict_int (a INTEGER) STRICT",
        "CREATE TABLE raise_abort (a)",
        "CREATE TRIGGER raise_abort_trigger BEFORE INSERT ON raise_abort BEGIN SELECT RAISE(ABORT, 'nope'); END",
        "CREATE TABLE unique_rollback (a UNIQUE ON CONFLICT ROLLBACK)",
        "INSERT INTO unique_rollback VALUES (1)",
    ] {
        conn.execute(sql).unwrap();
    }
    conn
}

fn open_test_connection() -> turso_core::Result<Arc<turso_core::Connection>> {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = Database::open_file_with_flags(
        io,
        ":memory:",
        OpenFlags::Create,
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )?;
    db.connect(ConnectOpts::new(SessionRole::Superuser))
}

#[test]
fn test_expanded_sql() {
    let conn = open_test_connection().unwrap();
    let mut stmt = conn
        .prepare("SELECT ?1, :nm, ':nm' /* ? */, -- ?\n?")
        .unwrap();

    // Unbound parameters render as NULL; markers inside string
    // literals and comments are untouched.
    assert_eq!(
        turso_sqlite::expanded_sql(&stmt),
        "SELECT NULL, NULL, ':nm' /* ? */, -- ?\nNULL"
    );

    stmt.bind_at(1.try_into().unwrap(), Value::from_i64(42))
        .unwrap();
    let nm = stmt.parameter_index(":nm").unwrap();
    stmt.bind_at(nm, Value::build_text("it's")).unwrap();
    stmt.bind_at(3.try_into().unwrap(), Value::from_slice(&[1, 2]).unwrap())
        .unwrap();
    assert_eq!(
        turso_sqlite::expanded_sql(&stmt),
        "SELECT 42, 'it''s', ':nm' /* ? */, -- ?\nx'0102'"
    );

    // Bindings survive reset; clear_bindings reverts them to NULL.
    stmt.reset().unwrap();
    assert_eq!(
        turso_sqlite::expanded_sql(&stmt),
        "SELECT 42, 'it''s', ':nm' /* ? */, -- ?\nx'0102'"
    );
    stmt.clear_bindings();
    assert_eq!(
        turso_sqlite::expanded_sql(&stmt),
        "SELECT NULL, NULL, ':nm' /* ? */, -- ?\nNULL"
    );

    // A marker can occur several times and renders its value at every
    // occurrence; a bare ? after ?2 takes index 3.
    let mut stmt = conn.prepare("SELECT ?2, :a, ?2, ?").unwrap();
    stmt.bind_at(2.try_into().unwrap(), Value::from_i64(7))
        .unwrap();
    stmt.bind_at(3.try_into().unwrap(), Value::build_text("x"))
        .unwrap();
    stmt.bind_at(4.try_into().unwrap(), Value::from_i64(9))
        .unwrap();
    assert_eq!(turso_sqlite::expanded_sql(&stmt), "SELECT 7, 'x', 7, 9");
}

#[test]
fn a_bound_nan_is_null() {
    let conn = open_test_connection().unwrap();
    let mut stmt = conn.prepare("SELECT ?1, typeof(?1)").unwrap();
    for bits in [0x7ff8_0000_0000_0000u64, 0xfff8_0000_0000_0001] {
        stmt.bind_at(1.try_into().unwrap(), Value::from_f64(f64::from_bits(bits)))
            .unwrap();
        assert_eq!(
            turso_sqlite::expanded_sql(&stmt),
            "SELECT NULL, typeof(NULL)"
        );
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![Value::Null, Value::build_text("null")]]
        );
        stmt.reset().unwrap();
    }
}

#[test]
fn test_tcl_style_parameter_names_bind_and_expand() {
    // The TCL binding passes namespace-qualified variables ($::x,
    // $ns::y) and array elements ($arr(k)) as parameter names. Each
    // spelling is one parameter, found by its full text, and expanded
    // SQL — which re-lexes the statement text — sees the same markers
    // the parse did, so the bound values land in the right places.
    let conn = open_test_connection().unwrap();
    let mut stmt = conn
        .prepare("SELECT $::x, $ns::y, $arr(k), $::x, '$::x'")
        .unwrap();
    let x = stmt.parameter_index("$::x").unwrap();
    let y = stmt.parameter_index("$ns::y").unwrap();
    let k = stmt.parameter_index("$arr(k)").unwrap();
    assert_eq!(stmt.parameters_count(), 3);
    stmt.bind_at(x, Value::from_i64(1)).unwrap();
    stmt.bind_at(y, Value::build_text("two")).unwrap();
    stmt.bind_at(k, Value::from_i64(3)).unwrap();

    assert_eq!(
        turso_sqlite::expanded_sql(&stmt),
        "SELECT 1, 'two', 3, 1, '$::x'"
    );
    let rows = stmt.run_collect_rows().unwrap();
    assert_eq!(
        rows,
        vec![vec![
            Value::from_i64(1),
            Value::build_text("two"),
            Value::from_i64(3),
            Value::from_i64(1),
            Value::build_text("$::x"),
        ]]
    );
}

#[test]
fn finish_seek_counts_a_deferred_table_seek() {
    let conn = open_test_connection().unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT)")
        .unwrap();
    conn.execute("CREATE INDEX t_a ON t(a)").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 1, 10), (2, 2, 20)")
        .unwrap();

    // The index finds the row, and FinishSeek moves the table cursor to it.
    let mut stmt = conn.prepare("UPDATE t SET b = 5 WHERE a = 1").unwrap();
    stmt.run_ignore_rows().unwrap();
    assert_eq!(stmt.metrics().btree_deferred_seeks, 1);
    assert_eq!(stmt.metrics().btree_table_seeks, 1);
}

#[test]
fn test_metrics_persist_across_reset() {
    let conn = open_test_connection().unwrap();
    conn.execute("CREATE TABLE t(x)").unwrap();
    conn.metrics.write().reset();

    let mut stmt = conn.prepare("INSERT INTO t VALUES (1)").unwrap();
    stmt.run_ignore_rows().unwrap();
    assert_eq!(stmt.metrics().rows_written, 1);

    stmt.reset().unwrap();
    assert_eq!(stmt.metrics().rows_written, 1);

    stmt.run_ignore_rows().unwrap();
    assert_eq!(stmt.metrics().rows_written, 2);

    stmt.reset_metrics();
    assert_eq!(stmt.metrics().rows_written, 0);
}

#[test]
fn test_seek_metrics_separate_index_and_table_work() {
    let conn = open_test_connection().unwrap();
    conn.execute("CREATE TABLE t(a, b)").unwrap();
    conn.execute("CREATE INDEX t_a ON t(a)").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)")
        .unwrap();

    let mut stmt = conn.prepare("SELECT b FROM t WHERE a = 2").unwrap();
    stmt.run_collect_rows().unwrap();
    let metrics = stmt.metrics();

    assert_eq!(metrics.btree_seeks, 2);
    assert_eq!(metrics.btree_table_seeks, 1);
    assert_eq!(metrics.btree_index_seeks, 1);
    assert_eq!(metrics.btree_deferred_seeks, 1);
}

#[test]
fn test_missing_prefix_skips_large_in_list() {
    let conn = open_test_connection().unwrap();
    conn.execute("CREATE TABLE t(a INT, b INT)").unwrap();
    conn.execute("CREATE INDEX t_ab ON t(a, b)").unwrap();
    conn.execute("INSERT INTO t VALUES (2, 1), (NULL, 3)")
        .unwrap();
    let list = (0..100)
        .map(|i| i.to_string())
        .collect::<Vec<_>>()
        .join(",");
    for prefix in ["a = 1", "a = 3"] {
        let mut stmt = conn
            .prepare(format!("SELECT b FROM t WHERE {prefix} AND b IN ({list})"))
            .unwrap();
        assert!(stmt.run_collect_rows().unwrap().is_empty());
        assert_eq!(stmt.metrics().btree_index_seeks, 1);
    }
    for prefix in ["a = 2", "a IS NULL"] {
        let mut stmt = conn
            .prepare(format!("SELECT b FROM t WHERE {prefix} AND b IN ({list})"))
            .unwrap();
        assert_eq!(stmt.run_collect_rows().unwrap().len(), 1);
    }
}

#[test]
fn test_count_integer_arithmetic_work() {
    let conn = open_test_connection().unwrap();
    conn.execute(
        "CREATE TABLE t(x INTEGER NOT NULL, y INTEGER NOT NULL) STRICT;
         INSERT INTO t SELECT value, value - 1 FROM generate_series(1,1024);",
    )
    .unwrap();

    // None of these expressions can produce NULL. COUNT can skip the rows.
    for expr in [
        "x + y",
        "x * y",
        "x * 0",
        "0 * 0",
        "rowid * 0",
        "x + -1",
        "x * 2",
    ] {
        let sql = format!("SELECT count({expr}) FROM t");
        let mut stmt = conn.prepare(&sql).unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![Value::from_i64(1024)]],
            "{sql}"
        );
        let m = stmt.metrics();
        assert!(m.fullscan_steps == 0 && m.vm_steps <= 16, "{sql}, {m:?}");
    }
}

#[test]
fn test_comparison_seek_work() {
    let conn = open_test_connection().unwrap();
    conn.execute(
        "CREATE TABLE t(a, b INTEGER);
         INSERT INTO t SELECT column1, value FROM (VALUES (NULL),(1),(1.5),('1'),(x'31'))
             CROSS JOIN generate_series(0,1023);
         CREATE INDEX ab ON t(a,b DESC);",
    )
    .unwrap();

    // A rejected equality must skip the entire prefix, including its IN loop.
    for suffix in ["> 0", "< 1023", "IN (1,1023)"] {
        let sql = format!("SELECT b FROM t WHERE a = (0 * 1e999) AND b {suffix}");
        let mut stmt = conn.prepare(&sql).unwrap();
        assert!(stmt.run_collect_rows().unwrap().is_empty(), "{sql}");
        let m = stmt.metrics();
        assert_eq!(
            m.btree_seeks + m.btree_next + m.btree_prev,
            0,
            "{sql}, {m:?}"
        );
    }

    // Reuse a statement across NULL and non-NULL bindings. The type of
    // each key matters because a has no affinity.
    for op in ["=", "IS"] {
        for (suffix, expected) in [
            ("= 1", &[1][..]),
            ("IS 1", &[1]),
            ("> 1021", &[1022, 1023]),
            (">= 1022", &[1022, 1023]),
            ("< 2", &[0, 1]),
            ("<= 1", &[0, 1]),
            ("BETWEEN 1 AND 2", &[1, 2]),
            ("IN (1,1023,1,NULL)", &[1, 1023]),
        ] {
            let sql = format!("SELECT a, b FROM t WHERE a {op} ?1 AND b {suffix} ORDER BY b");
            let mut stmt = conn.prepare(&sql).unwrap();
            for key in [
                Value::from_i64(1),
                Value::Null,
                Value::from_f64(1.5),
                Value::build_text("1"),
                Value::Blob(vec![0x31]),
            ] {
                stmt.reset_metrics();
                stmt.bind_at(1.try_into().unwrap(), key.clone()).unwrap();
                let values: Vec<_> = expected
                    .iter()
                    .filter(|_| op == "IS" || key != Value::Null)
                    .map(|&b| vec![key.clone(), Value::from_i64(b)])
                    .collect();
                assert_eq!(stmt.run_collect_rows().unwrap(), values, "{sql}, {key:?}");
                // At most four list entries and two matching rows. Neither
                // a full scan nor a walk of all 1024 prefix rows is needed.
                let m = stmt.metrics();
                assert!(
                    m.fullscan_steps == 0
                        && m.btree_seeks <= 8
                        && m.btree_next + m.btree_prev <= 8
                        && m.vm_steps <= 128,
                    "{sql}, {key:?}, {m:?}"
                );
                stmt.reset().unwrap();
            }
        }
    }
}

#[test]
fn test_correlated_subquery_runs_after_selective_join() {
    let conn = open_test_connection().unwrap();
    conn.execute("CREATE TABLE outer_rows(id INTEGER PRIMARY KEY, allowed_id INTEGER)")
        .unwrap();
    conn.execute("CREATE TABLE allowed(id INTEGER PRIMARY KEY, enabled INTEGER)")
        .unwrap();
    conn.execute("CREATE TABLE inner_rows(outer_id INTEGER, value INTEGER)")
        .unwrap();
    conn.execute("CREATE INDEX inner_outer_id ON inner_rows(outer_id)")
        .unwrap();
    conn.execute("INSERT INTO allowed VALUES (1, 0), (2, 1)")
        .unwrap();
    conn.execute("INSERT INTO outer_rows VALUES (1, 1), (2, 1), (3, 2)")
        .unwrap();
    conn.execute(
        "INSERT INTO inner_rows
         SELECT id, CASE WHEN id = 3 THEN 0 ELSE id END FROM outer_rows",
    )
    .unwrap();

    let mut stmt = conn
        .prepare(
            "SELECT o.id
             FROM outer_rows o CROSS JOIN allowed a
             WHERE a.id = o.allowed_id
               AND a.enabled = 1
               AND EXISTS (
                   SELECT 1 FROM inner_rows i
                   WHERE i.outer_id = o.id AND i.value <> o.id
               )",
        )
        .unwrap();
    let rows = stmt.run_collect_rows().unwrap();

    assert_eq!(rows, vec![vec![Value::from_i64(3)]]);
    assert_eq!(stmt.metrics().btree_index_seeks, 1);
}

#[test]
fn test_run_with_row_callback_nonblock_collects_all_rows() {
    let conn = open_test_connection().unwrap();
    conn.execute("CREATE TABLE t(x)").unwrap();
    conn.execute("INSERT INTO t VALUES (1), (2), (3), (4), (5)")
        .unwrap();

    let io = conn.db.io.clone();
    let mut stmt = conn.prepare("SELECT x FROM t ORDER BY x").unwrap();

    // Drive the non-blocking runner via the IOResult loop, exactly as a
    // state-machine caller would: collect into an accumulator that persists
    // across yields and wait on each yielded completion.
    let mut collected: Vec<i64> = Vec::new();
    loop {
        let res = stmt
            .run_with_row_callback_nonblock(|row| {
                collected.push(row.get::<i64>(0)?);
                Ok(())
            })
            .unwrap();
        match res {
            turso_core::IOResult::Done(()) => break,
            turso_core::IOResult::IO(c) => c.wait(io.as_ref()).unwrap(),
        }
    }
    assert_eq!(collected, vec![1, 2, 3, 4, 5]);
}

#[test]
fn test_run_ignore_rows_nonblock_completes() {
    let conn = open_test_connection().unwrap();
    conn.execute("CREATE TABLE t(x)").unwrap();

    let io = conn.db.io.clone();
    let mut stmt = conn.prepare("INSERT INTO t VALUES (1), (2)").unwrap();
    loop {
        match stmt.run_ignore_rows_nonblock().unwrap() {
            turso_core::IOResult::Done(()) => break,
            turso_core::IOResult::IO(c) => c.wait(io.as_ref()).unwrap(),
        }
    }
    assert_eq!(stmt.metrics().rows_written, 2);
}

#[test]
fn stmt_status_run_counts_each_run() {
    let conn = open_test_connection().unwrap();
    let mut stmt = conn.prepare("SELECT 1").unwrap();
    assert_eq!(stmt.stmt_status(StatementStatusCounter::Run), 0);

    // A run is counted on its first step, not when it finishes.
    assert!(stmt
        .run_one_step_blocking(|| Ok(()), || Ok(()))
        .unwrap()
        .is_some());
    assert_eq!(stmt.stmt_status(StatementStatusCounter::Run), 1);
    assert!(stmt
        .run_one_step_blocking(|| Ok(()), || Ok(()))
        .unwrap()
        .is_none());
    assert_eq!(stmt.stmt_status(StatementStatusCounter::Run), 1);

    stmt.reset().unwrap();
    stmt.run_ignore_rows().unwrap();
    assert_eq!(stmt.stmt_status(StatementStatusCounter::Run), 2);
    stmt.reset_stmt_status(StatementStatusCounter::Run);
    assert_eq!(stmt.stmt_status(StatementStatusCounter::Run), 0);

    stmt.reset().unwrap();
    stmt.run_ignore_rows().unwrap();
    assert_eq!(stmt.stmt_status(StatementStatusCounter::Run), 1);
}

/// Like SQLite, each trigger or foreign key action program that a
/// statement starts counts as a run of that statement.
#[test]
fn stmt_status_run_counts_trigger_and_foreign_key_action_programs() {
    let conn = open_test_connection().unwrap();
    conn.execute("PRAGMA foreign_keys = ON").unwrap();
    conn.execute("CREATE TABLE t(x)").unwrap();
    conn.execute("CREATE TABLE log(x)").unwrap();
    conn.execute("CREATE TABLE log2(x)").unwrap();
    // A trigger program with two statements is still one run.
    conn.execute(
        "CREATE TRIGGER tr AFTER INSERT ON t BEGIN \
         INSERT INTO log VALUES (NEW.x); INSERT INTO log VALUES (NEW.x); END",
    )
    .unwrap();
    conn.execute(
        "CREATE TRIGGER tr_log AFTER INSERT ON log BEGIN INSERT INTO log2 VALUES (NEW.x); END",
    )
    .unwrap();
    conn.execute("CREATE TABLE p(a PRIMARY KEY)").unwrap();
    conn.execute("CREATE TABLE c(b REFERENCES p(a) ON DELETE CASCADE)")
        .unwrap();
    conn.execute("INSERT INTO p VALUES (1), (2)").unwrap();
    conn.execute("INSERT INTO c VALUES (1), (2)").unwrap();

    let mut insert = conn.prepare("INSERT INTO t VALUES (1), (2)").unwrap();
    insert.run_ignore_rows().unwrap();
    // 1 for the INSERT, 2 for `tr`, 4 for `tr_log`.
    assert_eq!(insert.stmt_status(StatementStatusCounter::Run), 7);
    let vm_steps_one_run = insert.stmt_status(StatementStatusCounter::VmStep);

    // Resetting the statement keeps the counts of the trigger programs.
    insert.reset().unwrap();
    insert.run_ignore_rows().unwrap();
    assert_eq!(insert.stmt_status(StatementStatusCounter::Run), 14);
    assert_eq!(
        insert.stmt_status(StatementStatusCounter::VmStep),
        2 * vm_steps_one_run
    );

    let mut delete = conn.prepare("DELETE FROM p").unwrap();
    delete.run_ignore_rows().unwrap();
    assert_eq!(delete.stmt_status(StatementStatusCounter::Run), 3);
}

/// The dispatch loop moves its step counts into the metrics of the
/// statement at each periodic check, and the interval of the progress
/// handler sets how often these checks run. So the step counts must not
/// depend on this interval. The statements read pages from the file, so
/// some instructions wait for IO. One statement fails, and one is
/// interrupted after its first row.
#[test]
fn vm_step_counts_do_not_depend_on_the_progress_handler_interval() {
    let temp_dir = TempDir::new().unwrap();
    let path = temp_dir.path().join("vm_step_counts.db");
    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        conn.execute("CREATE TABLE t(x INTEGER PRIMARY KEY, y TEXT)")
            .unwrap();
        conn.execute(
            "INSERT INTO t SELECT value, printf('%.500d', value) FROM generate_series(1, 1000)",
        )
        .unwrap();
    }
    let counts = |stmt: &turso_core::Statement| {
        let metrics = stmt.metrics();
        (
            metrics.vm_steps,
            metrics.insn_executed,
            stmt.stmt_status(StatementStatusCounter::VmStep),
        )
    };
    let mut expected = None;
    for interval in [0, 1, 7, 255, 256, 1000] {
        // A new database for each interval, so that each run reads the
        // pages from the file and waits for the same IO.
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        if interval > 0 {
            conn.set_progress_handler(interval, Some(Box::new(|| false)));
        }

        let mut scan = conn
            .prepare("SELECT count(*), sum(length(y)) FROM t")
            .unwrap();
        scan.run_ignore_rows().unwrap();

        let mut failing = conn
            .prepare("SELECT abs(CASE WHEN x = 600 THEN -9223372036854775808 ELSE x END) FROM t")
            .unwrap();
        let error = failing.run_ignore_rows().unwrap_err();
        assert!(matches!(error, LimboError::IntegerOverflow), "{error:?}");

        let mut interrupted = conn.prepare("SELECT y FROM t").unwrap();
        let mut rows = 0;
        loop {
            match interrupted.step().unwrap() {
                StepResult::Row => {
                    rows += 1;
                    if rows == 1 {
                        interrupted.interrupt();
                    }
                }
                StepResult::Interrupt => break,
                StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                    interrupted._io().step().unwrap();
                }
                result => panic!("expected a row or an interrupt, got {result:?}"),
            }
        }
        assert_eq!(rows, 1);

        let all = [counts(&scan), counts(&failing), counts(&interrupted)];
        match &expected {
            None => expected = Some(all),
            Some(expected) => {
                assert_eq!(&all, expected, "progress handler interval {interval}")
            }
        }
    }
}

#[test]
fn test_metrics_include_subprogram_writes() {
    let conn = open_test_connection().unwrap();
    conn.execute("CREATE TABLE src(x)").unwrap();
    conn.execute("CREATE TABLE log(x)").unwrap();
    conn.execute(
        "CREATE TRIGGER src_log AFTER INSERT ON src BEGIN INSERT INTO log VALUES (new.x); END",
    )
    .unwrap();

    let mut stmt = conn.prepare("INSERT INTO src VALUES (1), (2)").unwrap();
    stmt.run_ignore_rows().unwrap();

    assert_eq!(
        stmt.metrics().rows_written,
        6,
        "cumulative metrics should include root and trigger writes"
    );
}

#[test]
fn normal_step_preserves_execution_state_with_and_without_tracing() {
    for trace in [false, true] {
        let io = Arc::new(turso_core::MemoryIO::new());
        let db = turso_core::Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.set_vdbe_trace(trace);
        let mut stmt = conn.prepare("SELECT 1 UNION ALL SELECT 2").unwrap();
        assert_eq!(stmt.execution_state(), ProgramExecutionState::Init);
        assert!(matches!(stmt.step().unwrap(), StepResult::Row));
        assert_eq!(stmt.execution_state(), ProgramExecutionState::Running);
        assert!(matches!(stmt.step().unwrap(), StepResult::Row));
        assert!(matches!(stmt.step().unwrap(), StepResult::Done));
        assert_eq!(stmt.execution_state(), ProgramExecutionState::Done);

        let mut stmt = conn.prepare("SELECT abs(-9223372036854775808)").unwrap();
        assert!(matches!(stmt.step(), Err(LimboError::IntegerOverflow)));
        assert_eq!(stmt.execution_state(), ProgramExecutionState::Failed);

        conn.set_progress_handler(1, Some(Box::new(|| true)));
        let mut stmt = conn.prepare("WITH RECURSIVE t(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM t WHERE x<1000) SELECT sum(x) FROM t").unwrap();
        assert!(matches!(stmt.step().unwrap(), StepResult::Interrupt));
        assert_eq!(stmt.execution_state(), ProgramExecutionState::Interrupted);
    }
}

/// A hash join inside a correlated subquery is built once and probed once per
/// outer row. The budget is forced down so the build spills in every build
/// profile; the second and third passes then go through the grace phase and
/// must count the same rows as the first (#9774).
#[test]
fn test_spilled_hash_join_counts_the_same_on_every_probe_pass() {
    let conn = open_test_connection().unwrap();
    for sql in [
        "CREATE TABLE a(x INTEGER PRIMARY KEY, y INT)",
        "CREATE TABLE c(k INT, v INT)",
        "CREATE TABLE d(k INT, w INT)",
        "INSERT INTO a VALUES (1, 0), (2, 1000000), (3, 1000000)",
        "INSERT INTO c SELECT value % 50, value FROM generate_series(1, 1000)",
        "INSERT INTO d SELECT value % 70, value FROM generate_series(1, 1000)",
    ] {
        conn.execute(sql).unwrap();
    }
    let mut stmt = conn
        .prepare("SELECT a.x, (SELECT count(*) FROM c JOIN d ON c.k = d.k AND d.w < a.y) FROM a")
        .unwrap();
    let hash_builds = stmt.set_hash_build_mem_budget(32 * 1024);
    assert_eq!(hash_builds, 1, "the join must be built once and reused");

    let rows = stmt.run_collect_rows().unwrap();
    let expected: Vec<Vec<Value>> = [[1, 0], [2, 14400], [3, 14400]]
        .iter()
        .map(|row| row.iter().copied().map(Value::from_i64).collect())
        .collect();
    assert_eq!(rows, expected);

    let metrics = stmt
        .metrics()
        .hash_join
        .expect("the statement ran a hash join");
    assert!(metrics.spill_chunks > 0, "build did not spill: {metrics:?}");
    assert!(
        metrics.grace_partitions_processed > 0,
        "no pass went through grace: {metrics:?}"
    );
}
