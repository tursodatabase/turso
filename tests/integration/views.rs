use super::alter_table::{column_names, schema_with_a_table_t_in_two_namespaces, select};
use super::common::{limbo_exec_rows, sqlite_exec_rows, ExecRows, TempDatabase};
use rusqlite::types::Value;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use turso_core::namespace::NamespaceId;
use turso_core::schema::ident::SqliteIdentRules;
use turso_core::schema::view::{extract_view_columns, referenced_tables};
use turso_core::ConnectOpts;
use turso_core::SessionRole;

#[test]
fn concurrent_view_expansion_is_not_spuriously_circular() {
    let tmp_db = TempDatabase::builder().with_views(true).build();
    {
        let conn = tmp_db.connect_limbo();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            .unwrap();
        conn.execute(
            "CREATE VIEW v AS SELECT id FROM t a \
             WHERE NOT EXISTS (SELECT 1 FROM t b WHERE b.id = a.id + 1)",
        )
        .unwrap();
    }

    let db = tmp_db.db.clone();
    let failed = Arc::new(AtomicBool::new(false));
    let handles: Vec<_> = (0..4)
        .map(|_| {
            let db = db.clone();
            let failed = failed.clone();
            std::thread::spawn(move || {
                let conn = db
                    .connect(ConnectOpts::new(SessionRole::Superuser))
                    .unwrap();
                for _ in 0..5000 {
                    if let Err(e) = conn.prepare("SELECT id FROM v") {
                        assert!(
                            e.to_string().contains("circularly defined"),
                            "unexpected prepare error: {e}"
                        );
                        failed.store(true, Ordering::Relaxed);
                        return;
                    }
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    assert!(
        !failed.load(Ordering::Relaxed),
        "concurrent view expansion produced a spurious 'circularly defined' error"
    );
}

#[test]
fn create_materialized_view_is_rejected_in_mvcc_mode() {
    let tmp_db = TempDatabase::builder()
        .with_views(true)
        .with_mvcc(true)
        .build();
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INT)")
        .unwrap();

    let err = conn
        .execute("CREATE MATERIALIZED VIEW mv AS SELECT v, count(*) c FROM t GROUP BY v")
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("Materialized views are not supported in MVCC mode"),
        "unexpected error: {err}"
    );

    conn.execute("INSERT INTO t VALUES (1, 10)").unwrap();
    let rows: Vec<(i64, i64)> = conn.exec_rows("SELECT id, v FROM t");
    assert_eq!(rows, vec![(1, 10)]);
}

#[test]
fn a_view_body_reads_the_tables_of_the_view_namespace() {
    let (schema, other) = schema_with_a_table_t_in_two_namespaces();
    let body = select("SELECT * FROM t");
    assert_eq!(
        column_names(&extract_view_columns(other, &body, &schema).unwrap()),
        ["b", "c"]
    );
    assert_eq!(
        column_names(&extract_view_columns(NamespaceId::ROOT, &body, &schema).unwrap()),
        ["a"]
    );
    let qualified = select("SELECT * FROM main.t");
    assert_eq!(
        column_names(&extract_view_columns(other, &qualified, &schema).unwrap()),
        ["a"]
    );
}

#[test]
fn referenced_tables_finds_subqueries_of_order_by_limit_and_values() {
    assert_eq!(
        tables_read_by("SELECT a FROM u ORDER BY (SELECT max(a) FROM t)"),
        [table("t"), table("u")]
    );
    assert_eq!(
        tables_read_by("SELECT a FROM u LIMIT (SELECT count(*) FROM t) OFFSET (SELECT 1 FROM w)"),
        [table("t"), table("u"), table("w")]
    );
    assert_eq!(
        tables_read_by("VALUES ((SELECT max(a) FROM t))"),
        [table("t")]
    );
}

#[test]
fn referenced_tables_finds_subqueries_of_window_clauses_and_table_function_arguments() {
    assert_eq!(
        tables_read_by(
            "SELECT sum(a) OVER w FROM u WINDOW w AS (PARTITION BY (SELECT max(a) FROM t))"
        ),
        [table("t"), table("u")]
    );
    assert_eq!(
        tables_read_by("SELECT value FROM json_each((SELECT j FROM t))"),
        [table("t")]
    );
}

#[test]
fn referenced_tables_leaves_out_a_cte_only_where_it_is_in_scope() {
    assert_eq!(
        tables_read_by("SELECT a FROM t WHERE EXISTS (WITH t AS (SELECT 1 AS a) SELECT a FROM t)"),
        [table("t")]
    );
    assert_eq!(
        tables_read_by("WITH c AS (SELECT a FROM t) SELECT a FROM c"),
        [table("t")]
    );
}

#[test]
fn referenced_tables_finds_a_table_named_with_a_schema_next_to_a_cte_of_its_name() {
    assert_eq!(
        tables_read_by("WITH t AS (SELECT 1 AS a) SELECT a FROM t UNION ALL SELECT a FROM main.t"),
        [(Some("main".to_string()), "t".to_string())]
    );
}

fn tables_read_by(sql: &str) -> Vec<(Option<String>, String)> {
    let mut tables = referenced_tables(SqliteIdentRules::get(), &select(sql));
    tables.sort();
    tables
}

fn table(name: &str) -> (Option<String>, String) {
    (None, name.to_string())
}

/// Runs each statement of `statements` on Turso and on SQLite, and checks
/// that both give the same error or success, and the same rows for each
/// query of `checks` after each statement. The .sqltest runner stops at the
/// first error of a test, so the rows that a statement keeps after an error
/// are checked here.
fn assert_same_as_sqlite(setup: &str, statements: &[&str], checks: &[&str]) {
    let tmp_db = TempDatabase::new_empty();
    let turso = tmp_db.connect_limbo();
    let sqlite = rusqlite::Connection::open_in_memory().unwrap();
    turso.prepare_execute_batch(setup).unwrap();
    sqlite.execute_batch(setup).unwrap();
    for statement in statements {
        let turso_result = turso.execute(statement).map_err(|e| e.to_string());
        let sqlite_result = sqlite.execute_batch(statement).map_err(|e| e.to_string());
        assert_eq!(
            turso_result.is_ok(),
            sqlite_result.is_ok(),
            "{statement}: turso {turso_result:?}, sqlite {sqlite_result:?}"
        );
        for check in checks {
            assert_eq!(
                limbo_exec_rows(&turso, check),
                sqlite_exec_rows(&sqlite, check),
                "{check} after {statement}"
            );
        }
    }
}

const VIEW_WITH_RAISING_TRIGGERS: &str = "
    CREATE TABLE t(a, b);
    CREATE VIEW v AS SELECT a, b FROM t;
    CREATE TRIGGER v_ins INSTEAD OF INSERT ON v BEGIN
        INSERT INTO t VALUES(new.a, new.b);
    END;
    CREATE TRIGGER v_abort INSTEAD OF INSERT ON v WHEN new.a = 200 BEGIN
        SELECT RAISE(ABORT, 'no 200');
    END;
    CREATE TRIGGER v_fail INSTEAD OF INSERT ON v WHEN new.a = 300 BEGIN
        SELECT RAISE(FAIL, 'no 300');
    END;
    CREATE TRIGGER v_rollback INSTEAD OF INSERT ON v WHEN new.a = 400 BEGIN
        SELECT RAISE(ROLLBACK, 'no 400');
    END";

#[test]
fn raise_in_instead_of_insert_trigger_keeps_the_rows_that_sqlite_keeps() {
    assert_same_as_sqlite(
        VIEW_WITH_RAISING_TRIGGERS,
        &[
            "INSERT INTO v VALUES(1, 'a')",
            // ABORT undoes the rows of the statement, and keeps the rows of
            // the statements before it.
            "INSERT INTO v VALUES(2, 'b'), (200, 'c')",
            // FAIL keeps the rows that the statement wrote before the error.
            "INSERT INTO v VALUES(3, 'd'), (300, 'e'), (4, 'f')",
            "BEGIN",
            "INSERT INTO v VALUES(5, 'g')",
            // ROLLBACK undoes the transaction.
            "INSERT INTO v VALUES(6, 'h'), (400, 'i')",
            "INSERT INTO v VALUES(7, 'j')",
        ],
        &["SELECT a, b FROM t ORDER BY rowid"],
    );
}

/// SQLite uses a statement journal only for a statement that writes more
/// than one row and can abort (usesStmtJournal = isMultiWrite && mayAbort).
/// A STRICT type error does not make a statement able to abort. So in a
/// transaction, a write on a view keeps the rows that its triggers wrote
/// before such an error, unless a trigger body or a function call can abort.
#[test]
fn error_in_instead_of_trigger_keeps_the_rows_that_sqlite_keeps() {
    assert_same_as_sqlite(
        "CREATE TABLE s(a INTEGER PRIMARY KEY, b INTEGER) STRICT;
         CREATE TABLE u(x UNIQUE);
         INSERT INTO s VALUES(1, 1), (2, 2);
         CREATE VIEW v AS SELECT a, b FROM s;
         CREATE VIEW w AS SELECT x FROM u;
         CREATE TRIGGER v_upd INSTEAD OF UPDATE ON v BEGIN
             UPDATE s SET b = new.b WHERE a = old.a;
         END;
         CREATE TRIGGER v_ins INSTEAD OF INSERT ON v BEGIN
             UPDATE s SET b = new.b WHERE a = new.a;
         END;
         CREATE TRIGGER v_del INSTEAD OF DELETE ON v BEGIN
             UPDATE s SET b = CASE old.a WHEN 2 THEN 'y' ELSE 20 END WHERE a = old.a;
         END;
         CREATE TRIGGER w_ins INSTEAD OF INSERT ON w BEGIN
             INSERT INTO u VALUES(new.x);
         END",
        &[
            "BEGIN",
            "UPDATE v SET b = CASE a WHEN 2 THEN 'x' ELSE 10 END",
            "INSERT INTO v VALUES(1, 30), (2, 'z')",
            "DELETE FROM v",
            // A function call can abort, so the statement undoes its rows.
            "UPDATE v SET b = CASE a WHEN 2 THEN 'x' ELSE abs(40) END",
            // The body of w_ins can abort with a UNIQUE error.
            "INSERT INTO w VALUES(1), (2), (1)",
            "COMMIT",
        ],
        &[
            "SELECT a, b FROM s ORDER BY a",
            "SELECT x FROM u ORDER BY x",
        ],
    );
}

/// SQLite codes RETURNING as a trigger of the statement, and only its
/// expressions that can fail, such as a function call, make the statement
/// able to abort. So RETURNING alone does not make a write on a view undo
/// the rows that its triggers wrote before an error. With OR ABORT or no
/// conflict clause, the constraints of the table that the trigger writes
/// can abort.
#[test]
fn returning_of_a_view_write_keeps_the_rows_that_sqlite_keeps() {
    assert_same_as_sqlite(
        "CREATE TABLE t(a INTEGER PRIMARY KEY, b BLOB NOT NULL UNIQUE, c REAL);
         CREATE TABLE log(x);
         CREATE TABLE st(x INTEGER) STRICT;
         CREATE VIEW v(a, b) AS SELECT a, b FROM t;
         CREATE TRIGGER ti INSTEAD OF INSERT ON v BEGIN
             INSERT INTO t(a, b) VALUES (new.a, new.b);
             INSERT INTO t(a, b, c) VALUES (new.b, new.b, new.b);
         END;
         CREATE TRIGGER tu INSTEAD OF UPDATE ON v BEGIN
             INSERT INTO log VALUES (new.a);
             INSERT INTO st VALUES (new.b);
         END;
         CREATE TRIGGER td INSTEAD OF DELETE ON v BEGIN
             INSERT INTO log VALUES (old.a);
             INSERT INTO st VALUES (old.b);
         END",
        &[
            "BEGIN",
            "INSERT OR ROLLBACK INTO v VALUES (1, 'b1') RETURNING 1",
            "INSERT OR FAIL INTO v VALUES (2, 'b2') RETURNING a, b",
            "INSERT OR IGNORE INTO v VALUES (3, 'b3') RETURNING 1",
            "UPDATE v SET b = b WHERE a = 1 RETURNING a",
            "DELETE FROM v WHERE a = 2 RETURNING a",
            "INSERT OR ABORT INTO v VALUES (4, 'b4') RETURNING 1",
            "INSERT INTO v VALUES (5, 'b5') RETURNING 1",
            // A function call can abort, so the statement undoes its rows.
            "INSERT OR ROLLBACK INTO v VALUES (6, 'b6') RETURNING abs(1)",
            "COMMIT",
        ],
        &[
            "SELECT a, b FROM t ORDER BY a",
            "SELECT x FROM log ORDER BY rowid",
        ],
    );
}

/// INSERT on a table or a view names an unknown column of its column list as
/// the statement writes it, as SQLite does. The error patterns of the
/// .sqltest files ignore the letter case, so this test checks the message.
#[test]
fn insert_column_list_error_names_the_column_as_written() {
    let setup = "CREATE TABLE t(a, b);
         CREATE VIEW v AS SELECT a, b FROM t;
         CREATE TRIGGER vi INSTEAD OF INSERT ON v BEGIN SELECT 1; END";
    let tmp_db = TempDatabase::new_empty();
    let turso = tmp_db.connect_limbo();
    let sqlite = rusqlite::Connection::open_in_memory().unwrap();
    turso.prepare_execute_batch(setup).unwrap();
    sqlite.execute_batch(setup).unwrap();
    for statement in ["INSERT INTO t(Z) VALUES (1)", "INSERT INTO v(Z) VALUES (1)"] {
        let turso_error = turso.execute(statement).unwrap_err().to_string();
        let sqlite_error = sqlite.execute_batch(statement).unwrap_err().to_string();
        assert!(
            turso_error.contains(&sqlite_error),
            "{statement}: turso {turso_error:?}, sqlite {sqlite_error:?}"
        );
    }
}

/// A database file that SQLite wrote with INSTEAD OF triggers opens, and the
/// triggers fire.
#[test]
fn instead_of_triggers_of_a_database_that_sqlite_wrote_fire() {
    let tmp_db = TempDatabase::new_empty();
    let path = tmp_db.path.clone();
    drop(tmp_db);
    let sqlite = rusqlite::Connection::open(&path).unwrap();
    sqlite
        .execute_batch(
            "CREATE TABLE t(a INTEGER PRIMARY KEY, b);
             CREATE TABLE log(x);
             CREATE VIEW v AS SELECT a, b FROM t;
             CREATE TRIGGER v_ins INSTEAD OF INSERT ON v BEGIN
                 INSERT INTO t VALUES(new.a, new.b);
                 INSERT INTO log VALUES('ins ' || new.a);
             END;
             CREATE TRIGGER v_upd INSTEAD OF UPDATE OF b ON v BEGIN
                 UPDATE t SET b = new.b WHERE a = old.a;
                 INSERT INTO log VALUES('upd ' || old.a);
             END;
             CREATE TRIGGER v_del INSTEAD OF DELETE ON v WHEN old.a > 1 BEGIN
                 DELETE FROM t WHERE a = old.a;
                 INSERT INTO log VALUES('del ' || old.a);
             END;",
        )
        .unwrap();
    drop(sqlite);

    let tmp_db = TempDatabase::new_with_existent(&path);
    let conn = tmp_db.connect_limbo();
    conn.execute("INSERT INTO v VALUES(1, 'one'), (2, 'two'), (3, 'three')")
        .unwrap();
    conn.execute("UPDATE v SET b = upper(b) WHERE a < 3")
        .unwrap();
    conn.execute("DELETE FROM v WHERE a <> 2").unwrap();
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT a, b FROM t ORDER BY a"),
        vec![
            vec![Value::Integer(1), Value::Text("ONE".into())],
            vec![Value::Integer(2), Value::Text("TWO".into())],
        ]
    );
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT x FROM log ORDER BY rowid"),
        vec![
            vec![Value::Text("ins 1".into())],
            vec![Value::Text("ins 2".into())],
            vec![Value::Text("ins 3".into())],
            vec![Value::Text("upd 1".into())],
            vec![Value::Text("upd 2".into())],
            vec![Value::Text("del 3".into())],
        ]
    );
    conn.execute("DROP VIEW v").unwrap();
    drop(conn);
    drop(tmp_db);

    let sqlite = rusqlite::Connection::open(&path).unwrap();
    assert_eq!(
        sqlite_exec_rows(
            &sqlite,
            "SELECT type, name FROM sqlite_schema ORDER BY name"
        ),
        vec![
            vec![Value::Text("table".into()), Value::Text("log".into())],
            vec![Value::Text("table".into()), Value::Text("t".into())],
        ]
    );
    assert_eq!(
        sqlite_exec_rows(&sqlite, "PRAGMA integrity_check"),
        vec![vec![Value::Text("ok".into())]]
    );
}
