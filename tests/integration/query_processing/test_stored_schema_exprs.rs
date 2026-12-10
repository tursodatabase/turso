//! Databases whose stored schema has an expression that does not bind: a
//! CHECK constraint, an index expression, a partial index WHERE clause or a
//! generated column that calls a function that the connection does not have,
//! or that has another error. SQLite writes such a schema with
//! `PRAGMA writable_schema`, and an extension can add functions that a later
//! connection does not have. As in SQLite, a database whose schema calls an
//! unknown function opens, and a database whose schema has another such
//! error does not.

use crate::common::{limbo_exec_rows, sqlite_exec_rows, ExecRows, TempDatabase};
use tempfile::TempDir;

/// Makes a database with SQLite: runs `create`, then replaces `from` with `to`
/// in the SQL of the schema row named `name`.
fn sqlite_database(dir: &TempDir, create: &str, name: &str, from: &str, to: &str) -> TempDatabase {
    let path = dir.path().join("stored_schema_exprs.db");
    let sqlite = rusqlite::Connection::open(&path).unwrap();
    sqlite.execute_batch(create).unwrap();
    sqlite
        .execute_batch(&format!(
            "PRAGMA writable_schema = ON;
             UPDATE sqlite_schema SET sql = replace(sql, '{from}', '{to}') WHERE name = '{name}';"
        ))
        .unwrap();
    drop(sqlite);
    TempDatabase::new_with_existent(&path)
}

/// As in SQLite, ALTER TABLE DROP COLUMN works on a table whose index
/// expression, partial index WHERE clause or CHECK constraint calls a function
/// that the connection does not have, when the dropped column is not in the
/// expression. DROP COLUMN of a column in the expression fails.
#[test]
fn test_drop_column_with_unknown_function_in_schema() {
    let cases = [
        (
            "CREATE TABLE t(a, b, c); CREATE INDEX ie ON t(abs(a)); INSERT INTO t VALUES (1, 2, 3);",
            "ie",
        ),
        (
            "CREATE TABLE t(a, b, c, CHECK(abs(a) >= 0)); INSERT INTO t VALUES (1, 2, 3);",
            "t",
        ),
        (
            "CREATE TABLE t(a, b, c); CREATE INDEX ip ON t(b) WHERE abs(a) > 0;
             INSERT INTO t VALUES (1, 2, 3);",
            "ip",
        ),
    ];
    for (create, name) in cases {
        let dir = TempDir::new().unwrap();
        let db = sqlite_database(&dir, create, name, "abs(a)", "nofunc(a)");

        // SQLite, which does not have the function either, makes the same
        // decisions.
        let copy = dir.path().join("sqlite_copy.db");
        std::fs::copy(dir.path().join("stored_schema_exprs.db"), &copy).unwrap();
        let sqlite = rusqlite::Connection::open(&copy).unwrap();
        assert!(sqlite.execute_batch("ALTER TABLE t DROP COLUMN a").is_err());
        sqlite.execute_batch("ALTER TABLE t DROP COLUMN c").unwrap();
        drop(sqlite);

        let conn = db.connect_limbo();
        let err = conn.execute("ALTER TABLE t DROP COLUMN a").unwrap_err();
        assert!(err.to_string().contains("drop column"), "{create}: {err}");

        let rows: Vec<(i64, i64, i64)> = conn.exec_rows("SELECT a, b, c FROM t");
        assert_eq!(rows, vec![(1, 2, 3)], "{create}");
        let err = conn.execute("INSERT INTO t VALUES (4, 5, 6)").unwrap_err();
        assert!(err.to_string().contains("nofunc"), "{create}: {err}");

        conn.execute("ALTER TABLE t DROP COLUMN c")
            .unwrap_or_else(|err| panic!("{create}: {err}"));
        let rows: Vec<(i64, i64)> = conn.exec_rows("SELECT * FROM t");
        assert_eq!(rows, vec![(1, 2)], "{create}");
    }
}

/// As in SQLite, an UPDATE runs only the CHECK constraints that read a column
/// it changes. So an UPDATE of another column works on a table whose CHECK
/// calls a function that the connection does not have. An UPDATE of a column
/// that the CHECK reads fails, and so does an INSERT.
#[test]
fn test_update_with_unknown_function_in_check() {
    // (CHECK, error of an UPDATE of column a and of an INSERT, if any)
    let cases = [
        ("nofunc(a)", Some("no such function: nofunc")),
        // Reads no column, so no UPDATE runs it.
        ("sqlite_compileoption_used(''X'')", None),
    ];
    for (check, update_a_error) in cases {
        let dir = TempDir::new().unwrap();
        let db = sqlite_database(
            &dir,
            "CREATE TABLE t(a, b, CHECK(abs(a))); INSERT INTO t VALUES (1, 1);",
            "t",
            "abs(a)",
            check,
        );
        let conn = db.connect_limbo();

        conn.execute("UPDATE t SET b = 2")
            .unwrap_or_else(|err| panic!("{check}: {err}"));
        let rows: Vec<(i64, i64)> = conn.exec_rows("SELECT a, b FROM t");
        assert_eq!(rows, vec![(1, 2)], "{check}");
        match update_a_error {
            Some(expected) => {
                let err = conn.execute("UPDATE t SET a = 7").unwrap_err();
                assert!(err.to_string().contains(expected), "{check}: {err}");
                let err = conn.execute("INSERT INTO t VALUES (3, 5)").unwrap_err();
                assert!(err.to_string().contains(expected), "{check}: {err}");
            }
            None => {
                conn.execute("UPDATE t SET a = 7")
                    .unwrap_or_else(|err| panic!("{check}: {err}"));
                let rows: Vec<(i64, i64)> = conn.exec_rows("SELECT a, b FROM t");
                assert_eq!(rows, vec![(7, 2)], "{check}");
            }
        }
    }
}

/// As in SQLite, an UPDATE works on a table whose index key or partial index
/// WHERE clause calls a function that the connection does not have, when the
/// UPDATE does not change a column that the expression reads. A query that
/// reads the index still gives the rows that SQLite gives.
#[test]
fn test_update_with_unknown_function_in_index() {
    // (index, UPDATE, rows after the UPDATE, query that reads the index and
    // its rows)
    let cases = [
        (
            "CREATE INDEX ti ON t(b) WHERE abs(a)",
            "UPDATE t SET c = 9",
            vec![(1, 1, 9), (2, 2, 9)],
            None,
        ),
        (
            "CREATE INDEX ti ON t(b) WHERE abs(c)",
            "UPDATE t SET a = 9",
            vec![(9, 1, 1), (9, 2, 2)],
            Some(("SELECT count(*) FROM t INDEXED BY ti", vec![(2,)])),
        ),
        (
            "CREATE INDEX ti ON t(abs(a))",
            "UPDATE t SET c = 9",
            vec![(1, 1, 9), (2, 2, 9)],
            Some(("SELECT a FROM t INDEXED BY ti ORDER BY a", vec![(1,), (2,)])),
        ),
    ];
    for (index, update, expected, index_query) in cases {
        let dir = TempDir::new().unwrap();
        let db = sqlite_database(
            &dir,
            &format!(
                "CREATE TABLE t(a, b, c); {index}; INSERT INTO t VALUES (1, 1, 1), (2, 2, 2);"
            ),
            "ti",
            "abs(",
            "foo(",
        );
        let conn = db.connect_limbo();

        conn.execute(update)
            .unwrap_or_else(|err| panic!("{index}: {err}"));
        let rows: Vec<(i64, i64, i64)> = conn.exec_rows("SELECT a, b, c FROM t ORDER BY a, b, c");
        assert_eq!(rows, expected, "{index}");
        if let Some((query, expected)) = index_query {
            let rows: Vec<(i64,)> = conn.exec_rows(query);
            assert_eq!(rows, expected, "{index}: {query}");
        }
    }
}

/// As in SQLite, a statement that does not evaluate a CHECK constraint, an
/// index expression or a partial index WHERE clause works when that
/// expression calls a function that the connection does not have: an UPDATE
/// of another column, and ADD COLUMN and DROP COLUMN of another column.
#[test]
fn test_unknown_function_in_schema_not_evaluated() {
    let cases = [
        (
            "CREATE TABLE t(a, b, CHECK(abs(a) > 0)); INSERT INTO t VALUES (1, 2);",
            "t",
            "UPDATE t SET b = 3",
        ),
        (
            "CREATE TABLE t(a, b); CREATE INDEX ip ON t(a) WHERE abs(a) > 0;
             INSERT INTO t VALUES (1, 2);",
            "ip",
            "UPDATE t SET b = 3",
        ),
        (
            "CREATE TABLE t(a, b); CREATE INDEX ie ON t(abs(b)); INSERT INTO t VALUES (1, 2);",
            "ie",
            "UPDATE t SET a = 1",
        ),
    ];
    for (create, name, update) in cases {
        let dir = TempDir::new().unwrap();
        let db = sqlite_database(&dir, create, name, "abs(", "nofunc(");
        let conn = db.connect_limbo();

        conn.execute(update)
            .unwrap_or_else(|err| panic!("{create}: {err}"));
        conn.execute("ALTER TABLE t ADD COLUMN u")
            .unwrap_or_else(|err| panic!("{create}: {err}"));
        conn.execute("ALTER TABLE t DROP COLUMN u")
            .unwrap_or_else(|err| panic!("{create}: {err}"));
        let rows: Vec<(i64, i64)> = conn.exec_rows("SELECT a, b FROM t");
        let expected = if update.contains("SET b") { 3 } else { 2 };
        assert_eq!(rows, vec![(1, expected)], "{create}");
    }
}

/// In MVCC mode, a connection that loads the schema at open and a connection
/// that sees a schema change from another connection both use the CHECK
/// constraints and index expressions of the table.
#[test]
fn test_mvcc_schema_expressions_after_reopen_and_schema_change() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("mvcc_schema_exprs.db");
    let open = || {
        crate::common::TempDatabase::builder()
            .with_db_path(&path)
            .with_mvcc(true)
            .build()
    };
    {
        let db = open();
        let conn = db.connect_limbo();
        conn.execute("CREATE TABLE t(a, b, CHECK(a >= 0))").unwrap();
        conn.execute("CREATE INDEX ie ON t(a + b)").unwrap();
        conn.execute("INSERT INTO t VALUES (1, 2)").unwrap();
        conn.close().unwrap();
    }
    let db = open();
    let conn1 = db.connect_limbo();
    let conn2 = db.connect_limbo();
    conn2.execute("SELECT 1").unwrap();
    conn1
        .execute("CREATE INDEX ip ON t(b) WHERE a > 0")
        .unwrap();
    for conn in [&conn1, &conn2] {
        let err = conn.execute("INSERT INTO t VALUES (-1, 5)").unwrap_err();
        assert!(err.to_string().contains("CHECK constraint failed"), "{err}");
        conn.execute("UPDATE t SET b = b + 1").unwrap();
        let rows: Vec<(i64,)> = conn.exec_rows("SELECT a FROM t WHERE a + b = a + b");
        assert_eq!(rows, vec![(1,)]);
        let rows: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
        assert_eq!(rows, vec![("ok".to_string(),)]);
    }
}

/// Makes, with SQLite, a table with rows and the indexes `ie` (one key), `ic`
/// (a column and a key) and `ip` (a partial index), with abs(). Then changes
/// abs() in the schema text to `key`. Turso and SQLite read that file. Checks
/// that the planner queries give the rows that SQLite gives on ORDER BY,
/// WHERE, GROUP BY, a covering index and a partial index.
fn planner_matches_sqlite(dir: &TempDir, key: &str) -> (rusqlite::Connection, TempDatabase) {
    let path = dir.path().join("index_keys.db");
    let copy = dir.path().join("sqlite_copy.db");
    let sqlite = rusqlite::Connection::open(&path).unwrap();
    sqlite
        .execute_batch(
            "CREATE TABLE t(a, b);
             INSERT INTO t VALUES (3, 'x'), (1, 'y'), (2, 'x');
             CREATE INDEX ie ON t(abs(b));
             CREATE INDEX ic ON t(a, abs(a));
             CREATE INDEX ip ON t(b) WHERE abs(a) > 0;",
        )
        .unwrap();
    sqlite
        .execute_batch(&format!(
            "PRAGMA writable_schema = ON;
             UPDATE sqlite_schema SET sql = replace(sql, 'abs(b)', '{key}') WHERE name = 'ie';
             UPDATE sqlite_schema SET sql = replace(sql, 'abs(a))', '{key})') WHERE name = 'ic';
             UPDATE sqlite_schema SET sql = replace(sql, 'abs(a) > 0', '{key} > ''2000''')
                 WHERE name = 'ip';"
        ))
        .unwrap();
    drop(sqlite);
    std::fs::copy(&path, &copy).unwrap();
    let sqlite = rusqlite::Connection::open(&copy).unwrap();
    let db = TempDatabase::new_with_existent(&path);
    let conn = db.connect_limbo();
    for query in [
        // ORDER BY: ie has only the key; ic has a column before the key.
        "SELECT a FROM t ORDER BY a",
        "SELECT a FROM t ORDER BY a DESC",
        "SELECT a, b FROM t ORDER BY a, b",
        "SELECT a FROM t INDEXED BY ic ORDER BY a, b",
        "SELECT a FROM t ORDER BY date('now'), a",
        // WHERE on the column and on the expression.
        "SELECT a FROM t WHERE a = 2",
        "SELECT a FROM t WHERE a > 1 ORDER BY a",
        "SELECT a FROM t WHERE date('now') > '2000' ORDER BY a",
        "SELECT a FROM t INDEXED BY ic WHERE a = 1",
        // GROUP BY.
        "SELECT a, count(*) FROM t GROUP BY a",
        "SELECT a, b, count(*) FROM t GROUP BY a, b",
        "SELECT b, count(*) FROM t GROUP BY b",
        "SELECT date('now') > '2000', count(*) FROM t GROUP BY date('now')",
        // A covering index: ic holds a and the key.
        "SELECT a, date('now') > '2000' FROM t WHERE a = 1",
        "SELECT a, date('now') > '2000' FROM t ORDER BY a",
        // The partial index.
        "SELECT b FROM t WHERE b = 'x' AND date('now') > '2000' ORDER BY b",
        "SELECT count(*) FROM t WHERE b = 'x'",
        "SELECT DISTINCT a FROM t ORDER BY a",
        "SELECT max(a), min(a), count(*) FROM t",
    ] {
        let expected = sqlite_exec_rows(&sqlite, query);
        let rows = limbo_exec_rows(&conn, query);
        assert_eq!(rows, expected, "{key}: {query}");
    }
    (sqlite, db)
}

/// SQLite binds `date('now')` in an index, and the planner uses such a key as
/// it uses any other key. Only a statement that computes a key fails.
#[test]
fn test_planner_uses_index_key_with_date_now() {
    let dir = TempDir::new().unwrap();
    let (sqlite, db) = planner_matches_sqlite(&dir, "date(''now'')");
    let conn = db.connect_limbo();
    for write in [
        "INSERT INTO t VALUES (5, 'z')",
        "UPDATE t SET b = b",
        "DELETE FROM t WHERE a = 1",
    ] {
        let sqlite_err = sqlite.execute_batch(write).unwrap_err().to_string();
        assert_eq!(sqlite_err, "non-deterministic use of date() in an index");
        let err = conn.execute(write).unwrap_err();
        assert_eq!(err.to_string(), sqlite_err, "{write}");
    }
}

/// The schema that SQLite makes with `CREATE INDEX i ON t(date('now'))` on an
/// empty table. Before, `ORDER BY a` read the key of `i` as a table column
/// and panicked. PRAGMA integrity_check computes no key, so it gives ok, as
/// in SQLite.
#[test]
fn test_order_by_with_index_on_non_deterministic_function() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("date_now_index.db");
    let sqlite = rusqlite::Connection::open(&path).unwrap();
    sqlite
        .execute_batch("CREATE TABLE t(a, b); CREATE INDEX i ON t(date('now'));")
        .unwrap();
    drop(sqlite);
    let db = TempDatabase::new_with_existent(&path);
    let conn = db.connect_limbo();
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT a FROM t ORDER BY a");
    assert_eq!(rows, vec![]);
    let rows: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
    assert_eq!(rows, vec![("ok".to_string(),)]);
}

/// Makes a database whose stored schema has `bad` in place of `abs(a)` in the
/// schema row `name`. Returns the error of SQLite on the first statement and
/// the error of Turso when it opens the file.
fn malformed_schema_errors(create: &str, name: &str, bad: &str) -> (String, String) {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("malformed.db");
    let sqlite = rusqlite::Connection::open(&path).unwrap();
    sqlite
        .execute_batch(&format!(
            "{create}
             INSERT INTO t(a, b) VALUES (1, 2);
             PRAGMA writable_schema = ON;
             UPDATE sqlite_schema SET sql = replace(sql, 'abs(a)', '{bad}') WHERE name = '{name}';"
        ))
        .unwrap();
    drop(sqlite);
    let sqlite = rusqlite::Connection::open(&path).unwrap();
    let sqlite_err = sqlite.prepare("SELECT 1").unwrap_err().to_string();
    drop(sqlite);
    let result = turso_core::Database::open_file_with_flags(
        std::sync::Arc::new(turso_core::PlatformIO::new().unwrap()),
        path.to_str().unwrap(),
        turso_core::OpenFlags::default(),
        turso_core::DatabaseOpts::new(),
        None,
        std::sync::Arc::new(turso_sqlite::SqliteDialect),
    );
    let Err(turso_core::LimboError::Corrupt(turso_err)) = result else {
        panic!("{bad} in {name}: expected a malformed schema error at open");
    };
    (sqlite_err, turso_err)
}

/// A generated column refuses a qualified column name. The schema qualifier
/// is the "." operator when it names the database of the table, and another
/// schema name is a column that does not exist. SQLite does not load a stored
/// schema with either, and Turso does not open it.
#[test]
fn test_stored_generated_column_with_qualified_name() {
    let generated = "CREATE TABLE t(a, b, c AS (abs(a)));";
    for bad in ["t.a", "main.t.a", "temp.t.a"] {
        let (sqlite_err, turso_err) = malformed_schema_errors(generated, "t", bad);
        assert!(
            sqlite_err.starts_with("malformed database schema (t) - "),
            "{bad}: {sqlite_err}"
        );
        assert_eq!(turso_err, sqlite_err, "{bad}");
    }
}

/// While SQLite reads the stored schema, a call of an unknown function is not
/// an error, but FILTER, OVER and ORDER BY on it are, and on a known function
/// that is not an aggregate, and so is a wrong argument count. Then SQLite
/// does not load the schema, and each statement fails with "malformed
/// database schema". Turso loads the schema when it opens the file, so the
/// open fails with the same message.
#[test]
fn test_non_aggregate_function_with_filter_over_or_order_by_in_schema() {
    let check = "CREATE TABLE t(a, b, CHECK(abs(a) > 0));";
    let index = "CREATE TABLE t(a, b); CREATE INDEX i ON t(abs(a));";
    let partial = "CREATE TABLE t(a, b); CREATE INDEX i ON t(b) WHERE abs(a) > 0;";
    let generated = "CREATE TABLE t(a, b, c AS (abs(a)));";
    let cases = [
        (generated, "t", "nosuchfn(a ORDER BY b)"),
        (generated, "t", "nosuchfn(a) FILTER (WHERE b > 0)"),
        (generated, "t", "nosuchfn(a) OVER ()"),
        (check, "t", "nosuchfn(a ORDER BY b)"),
        (check, "t", "nosuchfn(a) FILTER (WHERE b > 0)"),
        (check, "t", "nosuchfn(a) OVER ()"),
        (check, "t", "nosuchfn(a ORDER BY b) FILTER (WHERE b > 0)"),
        (index, "i", "nosuchfn(a ORDER BY b)"),
        (index, "i", "nosuchfn(a) OVER ()"),
        (partial, "i", "nosuchfn(a) FILTER (WHERE b > 0)"),
        (partial, "i", "nosuchfn(a ORDER BY b)"),
        (generated, "t", "abs(a) OVER ()"),
        (check, "t", "abs(a) FILTER (WHERE b > 0) OVER ()"),
        (generated, "t", "abs(a, b) OVER ()"),
        (generated, "t", "count(a, b)"),
        (generated, "t", "abs(a) FILTER (WHERE a > 0)"),
        (generated, "t", "upper(b ORDER BY a)"),
        (generated, "t", "abs(a, b)"),
        (check, "t", "abs(a) FILTER (WHERE a > 0)"),
        (check, "t", "abs(a ORDER BY b)"),
        (check, "t", "abs(a, b)"),
        (index, "i", "abs(a) FILTER (WHERE a > 0)"),
        (index, "i", "abs(a ORDER BY b)"),
        (index, "i", "abs(a, b)"),
        (partial, "i", "abs(a) FILTER (WHERE a > 0)"),
        (partial, "i", "abs(a ORDER BY b)"),
        (partial, "i", "abs(a, b)"),
    ];
    for (create, name, bad) in cases {
        let (sqlite_err, turso_err) = malformed_schema_errors(create, name, bad);
        assert!(
            sqlite_err.starts_with(&format!("malformed database schema ({name}) - ")),
            "{bad}: {sqlite_err}"
        );
        assert_eq!(turso_err, sqlite_err, "{bad}");
    }
}

/// SQLite does not load a stored schema in which a CHECK constraint, an index
/// key, a partial index WHERE clause or a generated column names a column
/// that the table does not have, and Turso does not open it.
#[test]
fn test_stored_schema_with_missing_column() {
    let check = "CREATE TABLE t(a, b, CHECK(abs(a) > 0));";
    let index = "CREATE TABLE t(a, b); CREATE INDEX i ON t(abs(a));";
    let partial = "CREATE TABLE t(a, b); CREATE INDEX i ON t(b) WHERE abs(a) > 0;";
    let generated = "CREATE TABLE t(a, b, c AS (abs(a)));";
    let cases = [
        (check, "t", "abs(zz)"),
        (index, "i", "a + zz"),
        (partial, "i", "abs(zz)"),
        (generated, "t", "abs(zz)"),
    ];
    for (create, name, bad) in cases {
        let (sqlite_err, turso_err) = malformed_schema_errors(create, name, bad);
        assert_eq!(
            sqlite_err,
            format!("malformed database schema ({name}) - no such column: zz"),
            "{bad}"
        );
        assert_eq!(turso_err, sqlite_err, "{bad}");
    }
}

/// SQLite does not load a stored schema with another expression that does
/// not bind: a bad probability for likelihood(), a misused aggregate or
/// window function, a subquery, a parameter, or a non-deterministic function
/// in an index. Turso does not open it.
#[test]
fn test_stored_schema_with_expression_that_does_not_bind() {
    let check = "CREATE TABLE t(a, b, CHECK(abs(a) > 0));";
    let index = "CREATE TABLE t(a, b); CREATE INDEX i ON t(abs(a));";
    let partial = "CREATE TABLE t(a, b); CREATE INDEX i ON t(b) WHERE abs(a) > 0;";
    let generated = "CREATE TABLE t(a, b, c AS (abs(a)));";
    let cases = [
        (check, "t", "likelihood(a, 2.0)"),
        (index, "i", "likelihood(a, 2)"),
        (partial, "i", "likelihood(a, 2.0)"),
        (generated, "t", "likelihood(a, 2.0)"),
        (check, "t", "max(a)"),
        (index, "i", "row_number()"),
        (check, "t", "(SELECT 1)"),
        (check, "t", "?1"),
        (index, "i", "random()"),
    ];
    for (create, name, bad) in cases {
        let (sqlite_err, turso_err) = malformed_schema_errors(create, name, bad);
        assert!(
            sqlite_err.starts_with(&format!("malformed database schema ({name}) - ")),
            "{bad}: {sqlite_err}"
        );
        assert_eq!(turso_err, sqlite_err, "{bad}");
    }
}

/// SQLite does not load a stored schema that calls a known function with a
/// wrong number of arguments, also when the function takes any number of
/// arguments from a minimum, and Turso does not open it.
#[test]
fn test_stored_schema_with_wrong_argument_count() {
    let creates = [
        ("t", "CREATE TABLE t(a, b, CHECK(abs(a) > 0));"),
        ("i", "CREATE TABLE t(a, b); CREATE INDEX i ON t(abs(a));"),
        (
            "i",
            "CREATE TABLE t(a, b); CREATE INDEX i ON t(b) WHERE abs(a) > 0;",
        ),
        ("t", "CREATE TABLE t(a, b, c AS (abs(a)));"),
        ("t", "CREATE TABLE t(a, b, c AS (abs(a)) STORED);"),
    ];
    let calls = [
        ("coalesce(a)", "coalesce"),
        ("iif(a)", "iif"),
        ("nullif(a)", "nullif"),
        ("log()", "log"),
        ("json(a, b)", "json"),
    ];
    for (name, create) in creates {
        for (bad, function) in calls {
            let (sqlite_err, turso_err) = malformed_schema_errors(create, name, bad);
            assert_eq!(
                sqlite_err,
                format!(
                    "malformed database schema ({name}) - wrong number of arguments to function {function}()"
                ),
                "{bad} in {create}"
            );
            assert_eq!(turso_err, sqlite_err, "{bad} in {create}");
        }
    }
}
