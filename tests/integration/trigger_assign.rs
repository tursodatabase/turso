//! Assignments to NEW in BEFORE INSERT and UPDATE triggers. No SQL syntax makes an
//! assignment, so these tests use a dialect where the trigger command
//! `SELECT test_assign('column', value)` sets `NEW.column`, as PL/pgSQL
//! `NEW.column := value` will.

use crate::common::{limbo_exec_rows, TempDatabase};
use std::sync::Arc;
use turso_core::ast::{self, TypeParam};
use turso_core::dialect::Dialect;
use turso_core::schema::{SchemaBuilder, Trigger};
use turso_core::trigger_body::TriggerBodyBuilder;
use turso_core::types::{Conversion, Order, Type};
use turso_core::{Connection, Result, Value};

/// The SQLite dialect, with the trigger command
/// `SELECT test_assign('column', value)` read as `NEW.column := value`.
struct AssignDialect {
    /// Whether the dialect has custom types, which CREATE TYPE makes.
    custom_types: bool,
}

#[turso_macros::delegate(to = turso_sqlite::SqliteDialect)]
impl Dialect for AssignDialect {
    fn name(&self) -> &'static str {
        if self.custom_types {
            "test-assign-custom-types"
        } else {
            "test-assign"
        }
    }

    fn requires_custom_types(&self) -> bool {
        self.custom_types
    }

    fn schema_builder(&self, enable_custom_types: bool) -> Result<SchemaBuilder> {
        let builder =
            turso_core::schema::builtin::schema_builder(self.ident_rules(), enable_custom_types)?;
        if self.custom_types {
            builder.builtin_type(&Shout)
        } else {
            Ok(builder)
        }
    }

    fn compile_trigger_body(
        &self,
        trigger: &Trigger,
        builder: &mut TriggerBodyBuilder<'_>,
    ) -> Result<()> {
        for command in &trigger.commands {
            if let Some((column, value)) = test_assignment(command) {
                builder.append_new_row_assignment(&column, value.clone())?;
                continue;
            }
            let statement = match test_statement(command) {
                Some(statement) => statement,
                None => turso_sqlite::trigger_cmd_to_stmt(command, builder),
            };
            builder.append_statement(statement)?;
        }
        Ok(())
    }
}

/// The column and the value of `command` when it is `SELECT
/// test_assign('column', value)` with no other clause. None for any other
/// command. The PostgreSQL frontend reads the same command in its test
/// builds. These tests keep their own reader, because they use the SQLite
/// dialect, and core does not know the command.
fn test_assignment(command: &ast::TriggerCmd) -> Option<(ast::Name, &ast::Expr)> {
    let ast::TriggerCmd::Select(select) = command else {
        return None;
    };
    let ast::Expr::FunctionCall {
        name,
        distinctness: None,
        args,
        order_by,
        within_group,
        filter_over,
        ..
    } = turso_core::single_value_of(select)?
    else {
        return None;
    };
    if !name.as_str().eq_ignore_ascii_case("test_assign")
        || !order_by.is_empty()
        || !within_group.is_empty()
        || filter_over.filter_clause.is_some()
        || filter_over.over_clause.is_some()
    {
        return None;
    }
    let [column, value] = args.as_slice() else {
        return None;
    };
    let ast::Expr::Literal(ast::Literal::String(column)) = column.as_ref() else {
        return None;
    };
    // The literal keeps its quotes, and a quote in the text is doubled.
    let column = column.strip_prefix('\'')?.strip_suffix('\'')?;
    Some((ast::Name::exact(column.replace("''", "'")), value))
}

/// The statement of the command `SELECT test_statement('sql')`, which the
/// dialect gives to the body as the statement `sql`. None for any other
/// command.
fn test_statement(command: &ast::TriggerCmd) -> Option<Box<ast::Stmt>> {
    let ast::TriggerCmd::Select(select) = command else {
        return None;
    };
    let ast::Expr::FunctionCall { name, args, .. } = turso_core::single_value_of(select)? else {
        return None;
    };
    if !name.as_str().eq_ignore_ascii_case("test_statement") {
        return None;
    }
    let [sql] = args.as_slice() else {
        return None;
    };
    let ast::Expr::Literal(ast::Literal::String(sql)) = sql.as_ref() else {
        return None;
    };
    let sql = sql
        .strip_prefix('\'')?
        .strip_suffix('\'')?
        .replace("''", "'");
    let mut parser = turso_parser::parser::Parser::new(sql.as_bytes());
    let Ok(Some(ast::Cmd::Stmt(statement))) = parser.next_cmd() else {
        panic!("test_statement takes one statement: {sql}");
    };
    Some(Box::new(statement))
}

// A dialect can convert a non-NULL lookup value to NULL.
#[test]
fn seek_with_encoded_null() {
    let db = TempDatabase::builder()
        .with_dialect(Arc::new(AssignDialect { custom_types: true }))
        .build();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a shout, b INTEGER, u INTEGER UNIQUE) STRICT;
         CREATE UNIQUE INDEX ab ON t(a, b);
         CREATE UNIQUE INDEX ab_desc ON t(a, b DESC);
         INSERT INTO t VALUES (NULL, 1, 10), (NULL, 1, 20), (NULL, 2, 30), ('ok', 1, 40);",
    )
    .unwrap();

    let check = |condition: &str| {
        let expected = rows(
            &conn,
            &format!("SELECT rowid FROM t NOT INDEXED WHERE {condition} ORDER BY rowid"),
        );
        for index in ["ab", "ab_desc"] {
            let sql =
                format!("SELECT rowid FROM t INDEXED BY {index} WHERE {condition} ORDER BY rowid");
            assert_eq!(rows(&conn, &sql), expected, "{sql}");
        }
    };
    for key in ["'missing'", "'ok'"] {
        for op in ["=", "IS"] {
            check(&format!("{key} {op} a AND b = 1"));
            for suffix in [
                "= 1",
                "IS 1",
                "> 0",
                ">= 1",
                "< 3",
                "<= 2",
                "BETWEEN 1 AND 2",
                "IN (1, 2)",
            ] {
                check(&format!("a {op} {key} AND b {suffix}"));
            }
        }
        for op in ["<", "<=", ">", ">="] {
            check(&format!("a {op} {key}"));
        }
    }

    // A UNIQUE index can have multiple NULL keys. If the second row
    // conflicts, the statement must roll back the change to the first.
    conn.execute("BEGIN; UPDATE t SET u = 41 WHERE u = 40")
        .unwrap();
    let err = error(
        &conn,
        "UPDATE t INDEXED BY ab SET u = 99 WHERE a IS 'missing' AND b = 1",
    );
    assert!(err.contains("UNIQUE constraint failed"), "{err}");
    assert_eq!(
        rows(&conn, "SELECT u FROM t ORDER BY rowid"),
        ["10", "20", "30", "41"]
    );
    conn.execute("ROLLBACK").unwrap();
}

/// Text stored in upper case. The marker 'missing' encodes as NULL.
/// CREATE TYPE cannot give a type its own ENCODE, so the dialect adds this
/// type.
#[derive(Debug)]
struct Shout;

impl Type for Shout {
    fn name(&self) -> &str {
        "shout"
    }

    fn params(&self) -> Vec<TypeParam> {
        vec![TypeParam {
            name: "value".to_string(),
            ty: Some("text".to_string()),
        }]
    }

    fn base(&self) -> &str {
        "text"
    }

    fn encode(&self) -> Option<Conversion> {
        Some(Conversion::Function(|value, _params| {
            if value.to_string() == "missing" {
                return Ok(Value::Null);
            }
            Ok(Value::build_text(value.to_string().to_uppercase()))
        }))
    }

    fn order(&self) -> Order {
        Order::Stored
    }
}

fn open(mvcc: bool) -> TempDatabase {
    TempDatabase::builder()
        .with_dialect(Arc::new(AssignDialect {
            custom_types: false,
        }))
        .with_mvcc(mvcc)
        .build()
}

/// The rows of `query`, each as its values joined with `|`. A text value is
/// in quotes.
fn rows(conn: &Arc<Connection>, query: &str) -> Vec<String> {
    limbo_exec_rows(conn, query)
        .into_iter()
        .map(|row| {
            row.iter()
                .map(|value| match value {
                    rusqlite::types::Value::Null => "NULL".to_string(),
                    rusqlite::types::Value::Integer(value) => value.to_string(),
                    rusqlite::types::Value::Real(value) => value.to_string(),
                    rusqlite::types::Value::Text(value) => format!("'{value}'"),
                    rusqlite::types::Value::Blob(value) => format!("{value:?}"),
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

fn error(conn: &Arc<Connection>, sql: &str) -> String {
    conn.execute(sql)
        .expect_err(&format!("{sql} must fail"))
        .to_string()
}

#[test]
fn assignment_sets_column() {
    for mvcc in [false, true] {
        let db = open(mvcc);
        let conn = db.connect_limbo();
        conn.execute(
            "CREATE TABLE t(a, b);
             CREATE TRIGGER tr BEFORE INSERT ON t BEGIN
               SELECT test_assign('b', NEW.a * 10);
             END;
             INSERT INTO t VALUES (1, 2), (3, 4);
             INSERT INTO t(a) VALUES (5);",
        )
        .unwrap();
        assert_eq!(
            rows(&conn, "SELECT a, b FROM t ORDER BY a"),
            ["1|10", "3|30", "5|50"],
            "mvcc: {mvcc}"
        );
    }
}

/// Each command of the trigger sees the assignments of the commands before it.
/// The commands read NEW in expressions that the program would compute once,
/// at its start, if they were constants.
#[test]
fn later_commands_see_assignment() {
    for mvcc in [false, true] {
        let db = open(mvcc);
        let conn = db.connect_limbo();
        conn.execute(
            "CREATE TABLE t(a, b);
             CREATE TABLE log(step, a, b);
             CREATE TABLE last(a, b);
             INSERT INTO last VALUES (NULL, NULL);
             CREATE TRIGGER tr BEFORE INSERT ON t BEGIN
               INSERT INTO log SELECT 1, NEW.a, NEW.b;
               SELECT test_assign('a', NEW.a + 1);
               INSERT INTO log SELECT 2, NEW.a, NEW.b;
               SELECT test_assign('b', NEW.a * 100);
               SELECT test_assign('a', NEW.a + 1);
               INSERT INTO log VALUES (3, NEW.a, NEW.b);
               UPDATE last SET a = NEW.a, b = NEW.b;
             END;
             INSERT INTO t VALUES (1, 0), (10, 0);",
        )
        .unwrap();
        assert_eq!(
            rows(&conn, "SELECT step, a, b FROM log ORDER BY rowid"),
            ["1|1|0", "2|2|0", "3|3|200", "1|10|0", "2|11|0", "3|12|1100"],
            "mvcc: {mvcc}"
        );
        assert_eq!(
            rows(&conn, "SELECT a, b FROM t ORDER BY a"),
            ["3|200", "12|1100"],
            "mvcc: {mvcc}"
        );
        assert_eq!(
            rows(&conn, "SELECT a, b FROM last"),
            ["12|1100"],
            "mvcc: {mvcc}"
        );
    }
}

/// A trigger sees the assignments of the triggers that ran before it. The two
/// assignments add, so the result does not depend on the order of the
/// triggers.
#[test]
fn later_triggers_see_assignment() {
    let db = open(false);
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a, b);
         CREATE TRIGGER add_one BEFORE INSERT ON t BEGIN
           SELECT test_assign('b', NEW.b + 1);
         END;
         CREATE TRIGGER add_ten BEFORE INSERT ON t BEGIN
           SELECT test_assign('b', NEW.b + 10);
         END;
         INSERT INTO t VALUES (1, 100);",
    )
    .unwrap();
    assert_eq!(rows(&conn, "SELECT a, b FROM t"), ["1|111"]);
}

/// An assignment converts the value to the type of the column, so the later
/// commands read a value of that type, as in PostgreSQL.
#[test]
fn assignment_converts_value_to_column_type() {
    let db = open(false);
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a, b INTEGER);
         CREATE TABLE s(a INTEGER, b INTEGER) STRICT;
         CREATE TABLE log(x);
         CREATE TRIGGER t_set_b BEFORE INSERT ON t BEGIN
           SELECT test_assign('b', '42');
           INSERT INTO log VALUES (typeof(NEW.b) || (NEW.b = 42));
         END;
         CREATE TRIGGER s_set_b BEFORE INSERT ON s BEGIN
           SELECT test_assign('b', '43');
           INSERT INTO log VALUES (typeof(NEW.b) || (NEW.b = 43));
         END;
         INSERT INTO t(a) VALUES (1);
         INSERT INTO s(a) VALUES (1);",
    )
    .unwrap();
    assert_eq!(
        rows(&conn, "SELECT x FROM log ORDER BY rowid"),
        ["'integer1'", "'integer1'"]
    );
    assert_eq!(
        rows(
            &conn,
            "SELECT b, typeof(b) FROM t UNION ALL SELECT b, typeof(b) FROM s"
        ),
        ["42|'integer'", "43|'integer'"]
    );
}

/// The WHEN clause reads the row before the commands of its trigger run.
#[test]
fn when_clause_reads_set_column() {
    let db = open(false);
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a, b);
         CREATE TRIGGER tr BEFORE INSERT ON t WHEN NEW.b IS NULL BEGIN
           SELECT test_assign('b', 0);
         END;
         INSERT INTO t VALUES (1, NULL), (2, 5);",
    )
    .unwrap();
    assert_eq!(rows(&conn, "SELECT a, b FROM t ORDER BY a"), ["1|0", "2|5"]);
}

#[test]
fn assignment_value_with_subquery() {
    let db = open(false);
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a, b);
         CREATE TABLE names(k, v);
         INSERT INTO names VALUES (1, 'one'), (2, 'two');
         CREATE TRIGGER tr BEFORE INSERT ON t BEGIN
           SELECT test_assign('b', (SELECT v FROM names WHERE k = NEW.a));
         END;
         INSERT INTO t(a) VALUES (1), (2), (3);",
    )
    .unwrap();
    assert_eq!(
        rows(&conn, "SELECT a, b FROM t ORDER BY a"),
        ["1|'one'", "2|'two'", "3|NULL"]
    );
}

/// The statement gives each row the constant value of a column that a trigger
/// sets, so the assignment for a row does not change the value of the next
/// rows. The value is a DEFAULT or a value that the statement gives.
#[test]
fn constant_of_set_column_is_computed_for_each_row() {
    for mvcc in [false, true] {
        let db = open(mvcc);
        let conn = db.connect_limbo();
        conn.execute(
            "CREATE TABLE t(a, b DEFAULT 5);
             CREATE TABLE source(a);
             INSERT INTO source VALUES (10), (20);
             CREATE TRIGGER tr BEFORE INSERT ON t BEGIN
               SELECT test_assign('b', NEW.b + NEW.a);
             END;
             INSERT INTO t(a) VALUES (1), (2), (3);
             INSERT INTO t(a) SELECT a FROM source;
             INSERT INTO t(a, b) VALUES (100, 5), (200, 5);
             INSERT INTO t(a, b) SELECT a + 1000, 5 FROM source;",
        )
        .unwrap();
        assert_eq!(
            rows(&conn, "SELECT a, b FROM t ORDER BY a"),
            [
                "1|6",
                "2|7",
                "3|8",
                "10|15",
                "20|25",
                "100|105",
                "200|205",
                "1010|1015",
                "1020|1025"
            ],
            "mvcc: {mvcc}"
        );
    }
}

#[test]
fn after_triggers_and_returning_see_assignment() {
    for mvcc in [false, true] {
        let db = open(mvcc);
        let conn = db.connect_limbo();
        conn.execute(
            "CREATE TABLE t(a, b);
             CREATE TABLE log(b);
             CREATE TRIGGER set_b BEFORE INSERT ON t BEGIN
               SELECT test_assign('b', 'set');
             END;
             CREATE TRIGGER log_b AFTER INSERT ON t BEGIN
               INSERT INTO log VALUES (NEW.b);
             END;",
        )
        .unwrap();
        assert_eq!(
            rows(&conn, "INSERT INTO t VALUES (1, 'given') RETURNING a, b"),
            ["1|'set'"],
            "mvcc: {mvcc}"
        );
        assert_eq!(rows(&conn, "SELECT b FROM log"), ["'set'"], "mvcc: {mvcc}");
    }
}

/// A generated column takes its value from the row after the triggers.
#[test]
fn generated_column_reads_set_column() {
    let db = open(false);
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a, b, g AS (b * 2), s AS (b + 1) STORED);
         CREATE TRIGGER tr BEFORE INSERT ON t BEGIN
           SELECT test_assign('b', 21);
         END;
         INSERT INTO t(a, b) VALUES (1, 0);",
    )
    .unwrap();
    assert_eq!(rows(&conn, "SELECT a, b, g, s FROM t"), ["1|21|42|22"]);
}

/// An assignment makes the statement that fires the trigger need a statement
/// journal only when its value can abort, as a SELECT does. Each command of
/// the body counts, not only the last one. `t` has no constraints, so the
/// trigger decides.
#[test]
fn assignment_decides_statement_journal() {
    for (body, can_abort) in [
        ("SELECT test_assign('b', NEW.a * 10);", false),
        ("SELECT test_assign('b', abs(NEW.a));", true),
        (
            "SELECT test_assign('b', 1); INSERT INTO log VALUES (NEW.a);",
            false,
        ),
        (
            "SELECT test_assign('b', 1); INSERT INTO strict_log VALUES (NEW.a);",
            true,
        ),
        (
            "INSERT INTO strict_log VALUES (NEW.a); SELECT test_assign('b', 1);",
            true,
        ),
        (
            "SELECT test_assign('b', abs(NEW.a)); INSERT INTO log VALUES (NEW.a);",
            true,
        ),
    ] {
        let db = open(false);
        let conn = db.connect_limbo();
        conn.execute(format!(
            "CREATE TABLE t(a, b);
             CREATE TABLE log(x);
             CREATE TABLE strict_log(x NOT NULL);
             CREATE TRIGGER tr BEFORE INSERT ON t BEGIN {body} END;"
        ))
        .unwrap();
        assert_eq!(
            crate::stmt_journal::needs_stmt_journal(&conn, "INSERT INTO t VALUES (1, 2), (3, 4)"),
            can_abort,
            "{body}"
        );
    }
}

/// The constraints of the table and the type of the column apply to the
/// value that the trigger sets, as to a value that the statement gives.
#[test]
fn constraints_check_set_value() {
    let db = open(false);
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE not_null(a, b NOT NULL);
         CREATE TRIGGER not_null_tr BEFORE INSERT ON not_null BEGIN
           SELECT test_assign('b', CASE WHEN NEW.a = 1 THEN 'filled' END);
         END;
         INSERT INTO not_null VALUES (1, NULL);",
    )
    .unwrap();
    assert_eq!(rows(&conn, "SELECT a, b FROM not_null"), ["1|'filled'"]);
    assert!(error(&conn, "INSERT INTO not_null VALUES (2, 'given')")
        .contains("NOT NULL constraint failed: not_null.b"),);

    conn.execute(
        "CREATE TABLE checked(a, b CHECK (b > 0));
         CREATE TRIGGER checked_tr BEFORE INSERT ON checked BEGIN
           SELECT test_assign('b', -NEW.b);
         END;
         INSERT INTO checked VALUES (1, -1);",
    )
    .unwrap();
    assert!(error(&conn, "INSERT INTO checked VALUES (2, 1)").contains("CHECK constraint failed"));

    conn.execute(
        "CREATE TABLE uniq(a, b UNIQUE);
         CREATE TRIGGER uniq_tr BEFORE INSERT ON uniq BEGIN
           SELECT test_assign('b', 'same');
         END;
         INSERT INTO uniq VALUES (1, 'x');",
    )
    .unwrap();
    assert!(error(&conn, "INSERT INTO uniq VALUES (2, 'y')")
        .contains("UNIQUE constraint failed: uniq.b"));
    conn.execute("INSERT OR IGNORE INTO uniq VALUES (3, 'z')")
        .unwrap();
    assert_eq!(rows(&conn, "SELECT a, b FROM uniq"), ["1|'same'"]);
    assert_eq!(rows(&conn, "SELECT a FROM uniq WHERE b = 'same'"), ["1"]);

    conn.execute(
        "CREATE TABLE typed(a, b INTEGER);
         CREATE TRIGGER typed_tr BEFORE INSERT ON typed BEGIN
           SELECT test_assign('b', '42');
         END;
         INSERT INTO typed VALUES (1, 0);",
    )
    .unwrap();
    assert_eq!(
        rows(&conn, "SELECT b, typeof(b) FROM typed"),
        ["42|'integer'"]
    );

    conn.execute(
        "CREATE TABLE strict_t(a INTEGER, b INTEGER) STRICT;
         CREATE TRIGGER strict_tr BEFORE INSERT ON strict_t BEGIN
           SELECT test_assign('b', 'text');
         END;",
    )
    .unwrap();
    assert!(error(&conn, "INSERT INTO strict_t VALUES (1, 2)")
        .contains("cannot store TEXT value in INTEGER column strict_t.b"));

    assert_eq!(rows(&conn, "PRAGMA integrity_check"), ["'ok'"]);
}

/// A conflict check reads the row after the triggers, and `excluded` is that
/// row, as in PostgreSQL.
#[test]
fn upsert_reads_set_column() {
    let db = open(false);
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a PRIMARY KEY, b);
         CREATE TRIGGER tr BEFORE INSERT ON t BEGIN
           SELECT test_assign('b', NEW.b || '!');
         END;
         INSERT INTO t VALUES (1, 'x');
         INSERT INTO t VALUES (1, 'y') ON CONFLICT (a) DO UPDATE SET b = excluded.b;",
    )
    .unwrap();
    assert_eq!(rows(&conn, "SELECT a, b FROM t"), ["1|'y!'"]);

    conn.execute(
        "CREATE TABLE u(a, b UNIQUE);
         CREATE TRIGGER u_tr BEFORE INSERT ON u BEGIN
           SELECT test_assign('b', 'key');
         END;
         INSERT INTO u VALUES (1, 'x');
         INSERT INTO u VALUES (2, 'y') ON CONFLICT (b) DO UPDATE SET a = excluded.a;",
    )
    .unwrap();
    assert_eq!(rows(&conn, "SELECT a, b FROM u"), ["2|'key'"]);
}

/// CREATE TRIGGER accepts any assignment, as PostgreSQL accepts a trigger
/// function that it cannot run. The statement that fires the trigger
/// compiles its body, and an assignment that core cannot compile fails it
/// there, before the statement changes a row. An assignment of an AFTER
/// trigger or of a DELETE trigger fails, because core cannot run it yet.
#[test]
fn firing_statement_refuses_unsupported_assignments() {
    for (trigger, statement, message) in [
        (
            "CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT test_assign('a', 1); END",
            "INSERT INTO t(a) VALUES (1)",
            "only a BEFORE INSERT or UPDATE trigger can set NEW.a",
        ),
        (
            "CREATE TRIGGER tr AFTER UPDATE ON t BEGIN SELECT test_assign('a', 1); END",
            "UPDATE t SET a = 1",
            "only a BEFORE INSERT or UPDATE trigger can set NEW.a",
        ),
        (
            "CREATE TRIGGER tr BEFORE DELETE ON t BEGIN SELECT test_assign('a', 1); END",
            "DELETE FROM t",
            "only a BEFORE INSERT or UPDATE trigger can set NEW.a",
        ),
        (
            "CREATE TRIGGER tr BEFORE UPDATE ON t BEGIN SELECT test_assign('id', 1); END",
            "UPDATE t SET a = 1",
            "a trigger cannot set the rowid NEW.id",
        ),
        (
            "CREATE TRIGGER tr BEFORE INSERT ON t BEGIN SELECT test_assign('nope', 1); END",
            "INSERT INTO t(a) VALUES (1)",
            "no such column: NEW.nope",
        ),
        (
            "CREATE TRIGGER tr BEFORE INSERT ON t BEGIN SELECT test_assign('id', 1); END",
            "INSERT INTO t(a) VALUES (1)",
            "a trigger cannot set the rowid NEW.id",
        ),
    ] {
        let db = open(false);
        let conn = db.connect_limbo();
        conn.execute(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, a);
             INSERT INTO t(a) VALUES (0);",
        )
        .unwrap();
        conn.execute(trigger).unwrap();
        let error = error(&conn, statement);
        assert!(error.contains(message), "{trigger}: {statement}: {error}");
        assert_eq!(rows(&conn, "SELECT id, a FROM t"), ["1|0"], "{trigger}");
    }
}

/// A trigger can assign a generated column, but the assignment has no
/// effect: the statement computes the column after its BEFORE triggers, as
/// PostgreSQL does.
#[test]
fn assignment_to_generated_column_has_no_effect() {
    let db = open(false);
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a UNIQUE, v AS (a * 2), s AS (a * 3) STORED);
         CREATE TRIGGER ti BEFORE INSERT ON t BEGIN
           SELECT test_assign('v', 100);
           SELECT test_assign('s', 100);
         END;
         CREATE TRIGGER tu BEFORE UPDATE ON t BEGIN
           SELECT test_assign('v', 200);
           SELECT test_assign('s', 200);
         END;
         INSERT INTO t(a) VALUES (1);",
    )
    .unwrap();
    assert_eq!(rows(&conn, "SELECT id, a, v, s FROM t"), ["1|1|2|3"]);
    conn.execute("UPDATE t SET a = 2").unwrap();
    assert_eq!(rows(&conn, "SELECT id, a, v, s FROM t"), ["1|2|4|6"]);
    conn.execute("INSERT INTO t(a) VALUES (2) ON CONFLICT (a) DO UPDATE SET a = 5")
        .unwrap();
    assert_eq!(rows(&conn, "SELECT id, a, v, s FROM t"), ["1|5|10|15"]);
    assert_eq!(rows(&conn, "PRAGMA integrity_check"), ["'ok'"]);
}

/// The schema stores the marker call as an ordinary SELECT, and the dialect
/// reads it as an assignment again when the database opens again.
#[test]
fn assignment_survives_reopen() {
    let db = open(false);
    let path = db.path.clone();
    {
        let conn = db.connect_limbo();
        conn.execute(
            "CREATE TABLE t(a, b);
             CREATE TRIGGER tr BEFORE INSERT ON t BEGIN
               SELECT test_assign('b', NEW.a + 1);
             END;",
        )
        .unwrap();
        assert_eq!(
            rows(&conn, "SELECT sql FROM sqlite_schema WHERE name = 'tr'"),
            ["'CREATE TRIGGER tr BEFORE INSERT ON t BEGIN SELECT test_assign ('b', NEW.a + 1); END'"]
        );
        conn.close().unwrap();
    }
    drop(db);
    let db = TempDatabase::builder()
        .with_db_path(&path)
        .with_dialect(Arc::new(AssignDialect {
            custom_types: false,
        }))
        .build();
    let conn = db.connect_limbo();
    conn.execute("INSERT INTO t(a) VALUES (1)").unwrap();
    assert_eq!(rows(&conn, "SELECT a, b FROM t"), ["1|2"]);
}

/// Without a dialect that reads the marker call, the command is an ordinary
/// SELECT of a function that does not exist.
#[test]
fn sqlite_dialect_does_not_read_marker_call() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a, b);
         CREATE TRIGGER tr BEFORE INSERT ON t BEGIN
           SELECT test_assign('b', 1);
         END;",
    )
    .unwrap();
    assert!(error(&conn, "INSERT INTO t VALUES (1, 2)").contains("no such function: test_assign"));
}

/// ALTER TABLE rewrites the value of an assignment, as it rewrites any SELECT
/// of a trigger. The name of the assigned column is a string, so RENAME COLUMN
/// does not change it: the marker is only for tests.
#[test]
fn alter_table_updates_assigned_values() {
    let db = open(false);
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a, b);
         CREATE TRIGGER tr BEFORE INSERT ON t BEGIN
           SELECT test_assign('b', (SELECT count(*) FROM t) + NEW.a);
         END;
         ALTER TABLE t RENAME COLUMN a TO c;
         ALTER TABLE t RENAME TO u;
         INSERT INTO u(c) VALUES (10), (20);",
    )
    .unwrap();
    assert_eq!(
        rows(&conn, "SELECT sql FROM sqlite_schema WHERE name = 'tr'"),
        ["'CREATE TRIGGER tr BEFORE INSERT ON u BEGIN\nSELECT test_assign ('b', (SELECT count (*) FROM u) + NEW.c);\nEND'"]
    );
    assert_eq!(
        rows(&conn, "SELECT c, b FROM u ORDER BY c"),
        ["10|10", "20|21"]
    );
}

/// A BEFORE UPDATE trigger sets a column that SET does not change, and a
/// column that SET changes. The trigger reads OLD and NEW. The test_assign
/// function of the sqltests reads only NEW, and the sqltests of tursopg do
/// not run in MVCC mode, so this is not a sqltest.
#[test]
fn update_trigger_sets_columns() {
    for mvcc in [false, true] {
        let db = open(mvcc);
        let conn = db.connect_limbo();
        conn.execute(
            "CREATE TABLE t(a, b, c);
             INSERT INTO t VALUES (1, 0, 'x'), (2, 0, 'y');
             CREATE TRIGGER tr BEFORE UPDATE ON t BEGIN
               SELECT test_assign('b', NEW.a * 10);
               SELECT test_assign('c', OLD.c || NEW.c);
             END;
             UPDATE t SET a = a + 1, c = 'z';",
        )
        .unwrap();
        assert_eq!(
            rows(&conn, "SELECT a, b, c FROM t ORDER BY a"),
            ["2|20|'xz'", "3|30|'yz'"],
            "mvcc: {mvcc}"
        );
    }
}

/// The statement changes the indexes of a column that only a trigger
/// changes, and checks its UNIQUE constraint. The sqltests test the same in
/// tursopg, but not in MVCC mode and not with PRAGMA integrity_check.
#[test]
fn update_trigger_changes_indexes_of_set_column() {
    for mvcc in [false, true] {
        let db = open(mvcc);
        let conn = db.connect_limbo();
        conn.execute(
            "CREATE TABLE t(a, b, c);
             CREATE INDEX t_b ON t(b);
             CREATE UNIQUE INDEX t_c ON t(c);
             INSERT INTO t VALUES (1, 0, 1), (2, 0, 2);
             CREATE TRIGGER tr BEFORE UPDATE ON t BEGIN
               SELECT test_assign('b', NEW.a * 10);
               SELECT test_assign('c', NEW.a + 100);
             END;
             UPDATE t SET a = a + 1;",
        )
        .unwrap();
        assert_eq!(
            rows(&conn, "SELECT a FROM t WHERE b = 20"),
            ["2"],
            "mvcc: {mvcc}"
        );
        assert_eq!(
            rows(&conn, "SELECT a FROM t WHERE c = 103"),
            ["3"],
            "mvcc: {mvcc}"
        );
        assert_eq!(rows(&conn, "SELECT count(*) FROM t WHERE b = 0"), ["0"]);
        assert_eq!(
            rows(&conn, "PRAGMA integrity_check"),
            ["'ok'"],
            "mvcc: {mvcc}"
        );

        conn.execute(
            "CREATE TRIGGER same_c BEFORE UPDATE ON t BEGIN
               SELECT test_assign('c', 7);
             END;",
        )
        .unwrap();
        assert!(error(&conn, "UPDATE t SET a = a + 1").contains("UNIQUE constraint failed: t.c"));
        assert_eq!(
            rows(&conn, "SELECT a, b, c FROM t ORDER BY a"),
            ["2|20|102", "3|30|103"],
            "mvcc: {mvcc}"
        );
    }
}

/// The AFTER triggers read the row after the BEFORE triggers. tursopg
/// cannot make an AFTER trigger, so this is not a sqltest.
#[test]
fn update_after_trigger_sees_set_column() {
    let db = open(false);
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a, b);
         CREATE TABLE log(old_b, new_b);
         INSERT INTO t VALUES (1, 'given');
         CREATE TRIGGER set_b BEFORE UPDATE ON t BEGIN
           SELECT test_assign('b', 'set');
         END;
         CREATE TRIGGER log_b AFTER UPDATE ON t BEGIN
           INSERT INTO log VALUES (OLD.b, NEW.b);
         END;
         UPDATE t SET a = 2;",
    )
    .unwrap();
    assert_eq!(
        rows(&conn, "SELECT old_b, new_b FROM log"),
        ["'given'|'set'"]
    );
}

/// The foreign keys check a child key that a trigger sets, and act on a
/// parent key that a trigger changes. tursopg does not enforce foreign keys
/// yet, so this is not a sqltest.
#[test]
fn update_foreign_keys_read_set_column() {
    let db = open(false);
    let conn = db.connect_limbo();
    conn.execute(
        "PRAGMA foreign_keys = ON;
         CREATE TABLE parent(k UNIQUE);
         CREATE TABLE child(k REFERENCES parent(k), n);
         INSERT INTO parent VALUES (10), (20);
         INSERT INTO child VALUES (10, 0);
         CREATE TRIGGER child_k BEFORE UPDATE ON child BEGIN
           SELECT test_assign('k', NEW.n);
         END;",
    )
    .unwrap();
    conn.execute("UPDATE child SET n = 20").unwrap();
    assert_eq!(rows(&conn, "SELECT k FROM child"), ["20"]);
    assert!(error(&conn, "UPDATE child SET n = 30").contains("FOREIGN KEY constraint failed"));
    assert_eq!(rows(&conn, "SELECT k, n FROM child"), ["20|20"]);

    conn.execute(
        "CREATE TABLE cascade_parent(k UNIQUE, n);
         CREATE TABLE cascade_child(k REFERENCES cascade_parent(k) ON UPDATE CASCADE);
         INSERT INTO cascade_parent VALUES (10, 0);
         INSERT INTO cascade_child VALUES (10);
         CREATE TRIGGER cascade_parent_k BEFORE UPDATE ON cascade_parent BEGIN
           SELECT test_assign('k', NEW.n);
         END;
         UPDATE cascade_parent SET n = 100;",
    )
    .unwrap();
    assert_eq!(rows(&conn, "SELECT k FROM cascade_parent"), ["100"]);
    assert_eq!(rows(&conn, "SELECT k FROM cascade_child"), ["100"]);
}

/// CDC records the value that a trigger sets as a change of the column.
/// PostgreSQL has no CDC, so this is not a sqltest.
#[test]
fn update_cdc_records_set_column() {
    let db = open(false);
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a, b);
         INSERT INTO t VALUES (1, 0);
         CREATE TRIGGER tr BEFORE UPDATE ON t BEGIN
           SELECT test_assign('b', NEW.a * 10);
         END;
         PRAGMA capture_data_changes_conn('full');
         UPDATE t SET a = 2;",
    )
    .unwrap();
    assert_eq!(
        rows(
            &conn,
            "SELECT bin_record_json_object(table_columns_json_array('t'), after), \
                    bin_record_json_object('[\"a_changed\", \"b_changed\", \"a\", \"b\"]', updates) \
             FROM turso_cdc WHERE change_type = 0"
        ),
        [r#"'{"a":2,"b":20}'|'{"a_changed":1,"b_changed":1,"a":2,"b":20}'"#]
    );
}

/// Before the BEFORE INSERT triggers, INSERT computes the generated columns
/// in the form that a read of the row gives, as UPDATE does, so a trigger
/// reads a generated column of a custom type after its ENCODE. The test needs
/// a type whose ENCODE changes the value, and only a test dialect can make
/// one, so this is not a sqltest.
#[test]
fn insert_trigger_reads_encoded_generated_columns() {
    let db = TempDatabase::builder()
        .with_dialect(Arc::new(AssignDialect { custom_types: true }))
        .build();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a INTEGER PRIMARY KEY, b INTEGER,
           g shout AS ('v' || b) STORED, h shout AS ('w' || b)) STRICT;
         CREATE TABLE log(g, h);
         CREATE TRIGGER tr BEFORE INSERT ON t BEGIN
           INSERT INTO log VALUES (NEW.g, NEW.h);
         END;
         INSERT INTO t(a, b) VALUES (1, 1);",
    )
    .unwrap();
    assert_eq!(rows(&conn, "SELECT g, h FROM log"), ["'V1'|'W1'"]);
    assert_eq!(rows(&conn, "SELECT a, b, g, h FROM t"), ["1|1|'V1'|'W1'"]);
}

/// The statement ENCODEs the value that a trigger sets in a column of a
/// custom type. When the trigger does not set the column, the register keeps
/// the stored value, which ENCODE keeps as it is. The trigger of tursopg
/// cannot have a WHEN clause, so this is not a sqltest.
#[test]
fn update_trigger_sets_custom_type_column() {
    let db = TempDatabase::builder()
        .with_dialect(Arc::new(AssignDialect { custom_types: true }))
        .build();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a INTEGER, name shout) STRICT;
         CREATE TABLE log(name);
         INSERT INTO t VALUES (1, 'x');
         CREATE TRIGGER tr BEFORE UPDATE ON t WHEN NEW.a < 3 BEGIN
           INSERT INTO log VALUES (NEW.name);
           SELECT test_assign('name', 'y' || NEW.a);
         END;
         UPDATE t SET a = 2;",
    )
    .unwrap();
    assert_eq!(rows(&conn, "SELECT name FROM log"), ["'X'"]);
    assert_eq!(rows(&conn, "SELECT a, name FROM t"), ["2|'Y2'"]);
    conn.execute("UPDATE t SET a = 3").unwrap();
    assert_eq!(rows(&conn, "SELECT a, name FROM t"), ["3|'Y2'"]);
}

/// The DO UPDATE of an upsert reads the row again after the BEFORE UPDATE
/// triggers, which can change it in the table, and checks the row after
/// that. The CHECK fails for the row before the trigger. The table stores
/// the value of a column with a custom type as ENCODE gives it, and the
/// ENCODE of the full row keeps that value.
#[test]
fn upsert_reads_custom_type_column_that_before_trigger_changes() {
    let db = TempDatabase::builder()
        .with_dialect(Arc::new(AssignDialect { custom_types: true }))
        .build();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a INTEGER PRIMARY KEY, b INTEGER, name shout,
           CHECK (b < 5 OR name = 'Y')) STRICT;
         INSERT INTO t VALUES (1, 1, 'x');
         CREATE TRIGGER tr BEFORE UPDATE OF b ON t BEGIN
           UPDATE t SET name = 'y' WHERE a = NEW.a;
         END;
         INSERT INTO t VALUES (1, 2, 'z') ON CONFLICT (a) DO UPDATE SET b = 10;",
    )
    .unwrap();
    assert_eq!(rows(&conn, "SELECT a, b, name FROM t"), ["1|10|'Y'"]);
}

/// Before the BEFORE UPDATE triggers, the DO UPDATE computes the generated
/// columns in the form that a read of the row gives, as UPDATE does, so a
/// trigger reads a generated column of a custom type after its ENCODE. The
/// test needs a type whose ENCODE changes the value, and only a test dialect
/// can make one, so this is not a sqltest.
#[test]
fn upsert_trigger_reads_encoded_generated_columns() {
    let db = TempDatabase::builder()
        .with_dialect(Arc::new(AssignDialect { custom_types: true }))
        .build();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a INTEGER PRIMARY KEY, b INTEGER,
           g shout AS ('v' || b) STORED, h shout AS ('w' || b)) STRICT;
         CREATE TABLE log(g, h);
         INSERT INTO t(a, b) VALUES (1, 1);
         CREATE TRIGGER tr BEFORE UPDATE ON t BEGIN
           INSERT INTO log VALUES (NEW.g, NEW.h);
         END;
         UPDATE t SET b = 10;
         INSERT INTO t(a, b) VALUES (1, 2) ON CONFLICT (a) DO UPDATE SET b = 20;",
    )
    .unwrap();
    assert_eq!(
        rows(&conn, "SELECT g, h FROM log"),
        ["'V10'|'W10'", "'V20'|'W20'"]
    );
    assert_eq!(
        rows(&conn, "SELECT a, b, g, h FROM t"),
        ["1|20|'V20'|'W20'"]
    );
}

/// The DO UPDATE of an upsert runs the BEFORE UPDATE triggers. A trigger
/// sets a SET column and a column that SET does not change, and the statement
/// changes the index and checks the constraints of the row after the
/// triggers.
#[test]
fn upsert_update_trigger_sets_columns() {
    for mvcc in [false, true] {
        let db = open(mvcc);
        let conn = db.connect_limbo();
        conn.execute(
            "CREATE TABLE t(a PRIMARY KEY, b, c NOT NULL, d CHECK (d >= 0));
             CREATE INDEX t_c ON t(c);
             INSERT INTO t VALUES (1, 'x', 0, 0);
             CREATE TRIGGER tr BEFORE UPDATE ON t BEGIN
               SELECT test_assign('b', NEW.b || '!');
               SELECT test_assign('c', NEW.a * 10);
             END;
             INSERT INTO t VALUES (1, 'y', 5, 0) ON CONFLICT (a) DO UPDATE SET b = excluded.b;",
        )
        .unwrap();
        assert_eq!(
            rows(&conn, "SELECT a, b, c FROM t"),
            ["1|'y!'|10"],
            "mvcc: {mvcc}"
        );
        assert_eq!(
            rows(&conn, "SELECT a FROM t WHERE c = 10"),
            ["1"],
            "mvcc: {mvcc}"
        );
        assert_eq!(
            rows(&conn, "PRAGMA integrity_check"),
            ["'ok'"],
            "mvcc: {mvcc}"
        );

        conn.execute(
            "DROP TRIGGER tr;
             CREATE TRIGGER clear_c BEFORE UPDATE ON t BEGIN
               SELECT test_assign('c', NULL);
             END;",
        )
        .unwrap();
        assert!(
            error(
                &conn,
                "INSERT INTO t VALUES (1, 'z', 5, 0) ON CONFLICT (a) DO UPDATE SET b = 'z'"
            )
            .contains("NOT NULL constraint failed: t.c"),
            "mvcc: {mvcc}"
        );
        conn.execute(
            "DROP TRIGGER clear_c;
             CREATE TRIGGER negative_d BEFORE UPDATE ON t BEGIN
               SELECT test_assign('d', -1);
             END;",
        )
        .unwrap();
        assert!(
            error(
                &conn,
                "INSERT INTO t VALUES (1, 'z', 5, 0) ON CONFLICT (a) DO UPDATE SET b = 'z'"
            )
            .contains("CHECK constraint failed"),
            "mvcc: {mvcc}"
        );
        assert_eq!(
            rows(&conn, "SELECT a, b, c, d FROM t"),
            ["1|'y!'|10|0"],
            "mvcc: {mvcc}"
        );

        // The checks read the values that the trigger sets, not the SET
        // values that fail them.
        conn.execute(
            "DROP TRIGGER negative_d;
             CREATE TRIGGER repair BEFORE UPDATE ON t BEGIN
               SELECT test_assign('c', 20);
               SELECT test_assign('d', 3);
             END;
             INSERT INTO t VALUES (1, 'z', 5, 0)
               ON CONFLICT (a) DO UPDATE SET c = NULL, d = -1;",
        )
        .unwrap();
        assert_eq!(
            rows(&conn, "SELECT a, b, c, d FROM t"),
            ["1|'y!'|20|3"],
            "mvcc: {mvcc}"
        );
        assert_eq!(
            rows(&conn, "SELECT a FROM t WHERE c = 20"),
            ["1"],
            "mvcc: {mvcc}"
        );
    }
}

/// The foreign keys of the DO UPDATE check a child key that a trigger sets,
/// and act on a parent key that a trigger changes.
#[test]
fn upsert_foreign_keys_read_set_column() {
    let db = open(false);
    let conn = db.connect_limbo();
    conn.execute(
        "PRAGMA foreign_keys = ON;
         CREATE TABLE parent(k UNIQUE);
         CREATE TABLE child(id INTEGER PRIMARY KEY, k REFERENCES parent(k), n);
         INSERT INTO parent VALUES (10), (20);
         INSERT INTO child VALUES (1, 10, 0);
         CREATE TRIGGER child_k BEFORE UPDATE ON child BEGIN
           SELECT test_assign('k', NEW.n);
         END;",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO child VALUES (1, 10, 20) ON CONFLICT (id) DO UPDATE SET n = excluded.n",
    )
    .unwrap();
    assert_eq!(rows(&conn, "SELECT k FROM child"), ["20"]);
    assert!(error(
        &conn,
        "INSERT INTO child VALUES (1, 10, 30) ON CONFLICT (id) DO UPDATE SET n = excluded.n"
    )
    .contains("FOREIGN KEY constraint failed"));
    assert_eq!(rows(&conn, "SELECT k, n FROM child"), ["20|20"]);

    conn.execute(
        "CREATE TABLE cascade_parent(id INTEGER PRIMARY KEY, k UNIQUE, n);
         CREATE TABLE cascade_child(k REFERENCES cascade_parent(k) ON UPDATE CASCADE);
         INSERT INTO cascade_parent VALUES (1, 10, 0);
         INSERT INTO cascade_child VALUES (10);
         CREATE TRIGGER cascade_parent_k BEFORE UPDATE ON cascade_parent BEGIN
           SELECT test_assign('k', NEW.n);
         END;
         INSERT INTO cascade_parent VALUES (1, 99, 100)
           ON CONFLICT (id) DO UPDATE SET n = excluded.n;",
    )
    .unwrap();
    assert_eq!(rows(&conn, "SELECT k FROM cascade_parent"), ["100"]);
    assert_eq!(rows(&conn, "SELECT k FROM cascade_child"), ["100"]);
}

/// When a trigger sets a column that has a custom type, the DO UPDATE
/// computes the generated columns from the column as a read of the row gives
/// it: after ENCODE.
#[test]
fn upsert_generated_column_reads_custom_type_column_that_trigger_sets() {
    let db = TempDatabase::builder()
        .with_dialect(Arc::new(AssignDialect { custom_types: true }))
        .build();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a INTEGER PRIMARY KEY, name shout, n INTEGER,
           g TEXT AS (name || '!') STORED) STRICT;
         INSERT INTO t(a, name, n) VALUES (1, 'x', 0);
         CREATE TRIGGER tr BEFORE UPDATE ON t BEGIN
           SELECT test_assign('name', 'y');
         END;
         INSERT INTO t(a, name, n) VALUES (1, 'z', 2) ON CONFLICT (a) DO UPDATE SET n = excluded.n;",
    )
    .unwrap();
    assert_eq!(rows(&conn, "SELECT name, n, g FROM t"), ["'Y'|2|'Y!'"]);
}

/// A column with a custom type holds its stored value in the row of the DO
/// UPDATE, and the trigger reads that value. The DO UPDATE ENCODEs the value
/// that the trigger sets.
#[test]
fn upsert_update_trigger_sets_custom_type_column() {
    let db = TempDatabase::builder()
        .with_dialect(Arc::new(AssignDialect { custom_types: true }))
        .build();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a INTEGER PRIMARY KEY, name shout, n INTEGER) STRICT;
         CREATE TABLE log(name);
         INSERT INTO t VALUES (1, 'x', 0);
         CREATE TRIGGER tr BEFORE UPDATE ON t BEGIN
           INSERT INTO log VALUES (NEW.name);
           SELECT test_assign('name', 'y' || NEW.n);
         END;
         INSERT INTO t VALUES (1, 'z', 2) ON CONFLICT (a) DO UPDATE SET n = excluded.n;",
    )
    .unwrap();
    assert_eq!(rows(&conn, "SELECT name FROM log"), ["'X'"]);
    assert_eq!(rows(&conn, "SELECT a, name, n FROM t"), ["1|'Y2'|2"]);
}

/// A trigger body runs only INSERT, UPDATE, DELETE and SELECT. The grammar
/// of SQLite keeps the other statements out of a trigger, but a dialect can
/// give one to the body.
#[test]
fn body_runs_only_insert_update_delete_and_select() {
    let db = open(false);
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(a)").unwrap();
    for statement in [
        "BEGIN",
        "COMMIT",
        "ROLLBACK",
        "SAVEPOINT s",
        "RELEASE s",
        "VACUUM",
        "DROP TRIGGER tr",
        "CREATE TABLE u(b)",
        "PRAGMA user_version = 1",
    ] {
        let message = error(
            &conn,
            &format!(
                "CREATE TRIGGER tr BEFORE INSERT ON t BEGIN
                   SELECT test_statement('{statement}');
                 END;
                 INSERT INTO t VALUES (1);"
            ),
        );
        assert!(
            message.contains(
                "a trigger body can run only INSERT, UPDATE, DELETE and SELECT statements"
            ),
            "{statement}: {message}"
        );
        conn.execute("DROP TRIGGER IF EXISTS tr").unwrap();
    }
}
