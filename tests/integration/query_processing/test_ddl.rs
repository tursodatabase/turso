use crate::assertions::AssertQueryPlan;
use crate::common::{limbo_exec_rows, rusqlite_integrity_check, ExecRows, TempDatabase};
use crate::queued_io::QueuedIo;
use asserting::prelude::*;
use std::sync::Arc;
use turso_core::{ConnectOpts, Database, LimboError, SessionRole, StepResult, IO};
use turso_sqlite::SqliteDialect;

#[turso_macros::test(init_sql = "CREATE TABLE t (a, b);")]
fn test_fail_drop_indexed_column(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE INDEX i ON t (a)")?;
    assert_that!(conn.execute("ALTER TABLE t DROP COLUMN a")).is_err();
    Ok(())
}

#[turso_macros::test(init_sql = "CREATE TABLE t (a UNIQUE, b);")]
fn test_fail_drop_unique_column(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    assert_that!(conn.execute("ALTER TABLE t DROP COLUMN a")).is_err();
    Ok(())
}

#[turso_macros::test(init_sql = "CREATE TABLE t (a, b, UNIQUE(a, b));")]
fn test_fail_drop_compound_unique_column(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    assert_that!(conn.execute("ALTER TABLE t DROP COLUMN a")).is_err();
    Ok(())
}

#[turso_macros::test(init_sql = "CREATE TABLE t (a PRIMARY KEY, b);")]
fn test_fail_drop_primary_key_column(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    assert_that!(conn.execute("ALTER TABLE t DROP COLUMN a")).is_err();
    Ok(())
}

#[turso_macros::test(init_sql = "CREATE TABLE t (a, b, PRIMARY KEY(a, b));")]
fn test_fail_drop_compound_primary_key_column(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    assert_that!(conn.execute("ALTER TABLE t DROP COLUMN a")).is_err();
    Ok(())
}

#[turso_macros::test(init_sql = "CREATE TABLE t (a, b);")]
fn test_fail_drop_partial_index_column(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE INDEX i ON t (b) WHERE a > 0")?;
    assert_that!(conn.execute("ALTER TABLE t DROP COLUMN a")).is_err();
    Ok(())
}

#[turso_macros::test(mvcc)]
fn test_drop_column_refused_by_a_temp_view_in_a_transaction(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    check_drop_column_refused_by_a_view_in_a_transaction(
        &tmp_db,
        "CREATE TABLE t(a, b);
         INSERT INTO t VALUES (1, 2);
         CREATE TEMP VIEW v AS SELECT b FROM t;",
        "t",
    )
}

#[turso_macros::test(mvcc)]
fn test_drop_column_refused_by_a_view_in_a_transaction(tmp_db: TempDatabase) -> anyhow::Result<()> {
    check_drop_column_refused_by_a_view_in_a_transaction(
        &tmp_db,
        "CREATE TABLE t(a, b);
         INSERT INTO t VALUES (1, 2);
         CREATE VIEW v AS SELECT b FROM t;",
        "t",
    )
}

#[turso_macros::test(mvcc)]
fn test_drop_column_of_an_attached_table_refused_by_a_temp_view_in_a_transaction(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    check_drop_column_refused_by_a_view_in_a_transaction(
        &tmp_db,
        "ATTACH ':memory:' AS aux;
         CREATE TABLE aux.t(a, b);
         INSERT INTO aux.t VALUES (1, 2);
         CREATE TEMP VIEW v AS SELECT b FROM aux.t;",
        "aux.t",
    )
}

#[turso_macros::test(mvcc)]
fn test_drop_column_of_a_temp_table_refused_by_a_view_in_a_transaction(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    check_drop_column_refused_by_a_view_in_a_transaction(
        &tmp_db,
        "CREATE TEMP TABLE t(a, b);
         INSERT INTO t VALUES (1, 2);
         CREATE TEMP VIEW v AS SELECT b FROM t;",
        "t",
    )
}

/// Runs `setup`, which creates the table `table` with the row (1, 2) and a view `v` that reads
/// its column b. Then, in a transaction, a DROP COLUMN b that the view refuses, an UPDATE and
/// the commit. As in SQLite, the error rolls back only the statement, and the connection keeps
/// the table as it was, so the next statements and the commit work. Before, the connection kept
/// the schema after the drop in memory, and each later statement failed with "Database schema
/// changed".
fn check_drop_column_refused_by_a_view_in_a_transaction(
    tmp_db: &TempDatabase,
    setup: &str,
    table: &str,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute(setup)?;
    conn.execute("BEGIN")?;
    assert_that!(conn.execute(format!("ALTER TABLE {table} DROP COLUMN b"))).is_err();
    conn.execute(format!("UPDATE {table} SET a = a + 10"))?;
    conn.execute("COMMIT")?;
    let rows: Vec<(i64, i64)> = conn.exec_rows(&format!("SELECT * FROM {table}"));
    assert_eq!(rows, vec![(11, 2)]);
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT * FROM v");
    assert_eq!(rows, vec![(2,)]);
    Ok(())
}

#[turso_macros::test(mvcc)]
fn test_rename_column_of_a_temp_table_refused_by_a_view_in_a_transaction(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    check_rename_column_refused_by_a_view_in_a_transaction(
        &tmp_db,
        "CREATE TEMP TABLE t(a, b);
         INSERT INTO t VALUES (1, 2);
         CREATE TEMP TABLE x(y);
         CREATE TEMP VIEW v AS SELECT b FROM t, x;
         DROP TABLE x;
         CREATE TEMP VIEW w AS SELECT b FROM t;",
        "t",
    )
}

#[turso_macros::test(mvcc)]
fn test_rename_column_of_an_attached_table_refused_by_a_view_in_a_transaction(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    check_rename_column_refused_by_a_view_in_a_transaction(
        &tmp_db,
        "ATTACH ':memory:' AS aux;
         CREATE TABLE aux.t(a, b);
         INSERT INTO aux.t VALUES (1, 2);
         CREATE TABLE aux.x(y);
         CREATE VIEW aux.v AS SELECT b FROM t, x;
         DROP TABLE aux.x;
         CREATE TEMP VIEW w AS SELECT b FROM aux.t;",
        "aux.t",
    )
}

/// A refused RENAME COLUMN of an attached table puts back the schema of the attached database
/// also when the connection has no temp database. Before, it put back the schema of temp too,
/// which does not exist then, and the process panicked.
#[turso_macros::test(mvcc)]
fn test_rename_column_of_an_attached_table_refused_without_a_temp_database(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute(
        "ATTACH ':memory:' AS aux;
         CREATE TABLE aux.t(a, b);
         INSERT INTO aux.t VALUES (1, 2);
         CREATE TABLE aux.x(y);
         CREATE VIEW aux.v AS SELECT b FROM t, x;
         DROP TABLE aux.x;",
    )?;
    assert_that!(conn.execute("ALTER TABLE aux.t RENAME COLUMN b TO c")).is_err();
    conn.execute("BEGIN")?;
    assert_that!(conn.execute("ALTER TABLE aux.t RENAME COLUMN b TO c")).is_err();
    conn.execute("UPDATE aux.t SET a = a + 10")?;
    conn.execute("COMMIT")?;
    let rows: Vec<(i64, i64)> = conn.exec_rows("SELECT a, b FROM aux.t");
    assert_eq!(rows, vec![(11, 2)]);
    Ok(())
}

/// Runs `setup`, which creates the table `table` with the row (1, 2), a view in the database
/// of the table that reads a table that no longer exists, and a TEMP view `w` that reads the
/// column b of the table. Then, in a transaction, a RENAME COLUMN b that the first view refuses, an UPDATE
/// and the commit. As in SQLite, the error rolls back only the statement, and the connection
/// keeps the table and `w` as they were, so the next statements and the commit work. Before,
/// the connection kept the schemas after the rename in memory, and each later statement
/// failed with "Database schema changed".
fn check_rename_column_refused_by_a_view_in_a_transaction(
    tmp_db: &TempDatabase,
    setup: &str,
    table: &str,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute(setup)?;
    conn.execute("BEGIN")?;
    assert_that!(conn.execute(format!("ALTER TABLE {table} RENAME COLUMN b TO c"))).is_err();
    conn.execute(format!("UPDATE {table} SET a = a + 10"))?;
    conn.execute("COMMIT")?;
    let rows: Vec<(i64, i64)> = conn.exec_rows(&format!("SELECT a, b FROM {table}"));
    assert_eq!(rows, vec![(11, 2)]);
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT * FROM w");
    assert_eq!(rows, vec![(2,)]);
    let rows: Vec<(String,)> =
        conn.exec_rows("SELECT sql FROM sqlite_temp_schema WHERE name = 'w'");
    assert_eq!(rows.len(), 1);
    assert!(rows[0].0.contains("SELECT b FROM"), "{}", rows[0].0);
    Ok(())
}

#[test]
fn test_drop_sqlite_created_mixed_case_index() -> anyhow::Result<()> {
    for drop_sql in [
        "DROP INDEX Idx_A",
        "DROP INDEX idx_a",
        "DROP INDEX \"Idx_A\"",
        "DROP INDEX IF EXISTS Idx_A",
    ] {
        let tmp_dir = tempfile::TempDir::new()?;
        let db_path = tmp_dir.path().join("test.db");
        rusqlite::Connection::open(&db_path)?.execute_batch(
            "CREATE TABLE t(a); CREATE INDEX Idx_A ON t(a); INSERT INTO t VALUES(7)",
        )?;

        let db = TempDatabase::new_with_existent(&db_path);
        db.connect_limbo().execute(drop_sql)?;
        drop(db);

        let sqlite = rusqlite::Connection::open(&db_path)?;
        let indexes: i64 = sqlite.query_row(
            "SELECT count(*) FROM sqlite_schema WHERE type = 'index'",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(indexes, 0, "{drop_sql}");
        sqlite.execute_batch("CREATE TABLE t2(b); INSERT INTO t2 VALUES(9)")?;
        drop(sqlite);
        crate::common::rusqlite_integrity_check(&db_path)?;
    }
    Ok(())
}

/// The parser builds `x IN ()` as FALSE and `x NOT IN ()` as TRUE, as
/// SQLite's parser does. The SQL text of the schema must keep these values
/// for sqlite3, which reads the word `false` or `true` as a column when the
/// table has a column of that name.
#[test]
fn test_sqlite_reads_empty_in_lists_of_the_schema_as_false_and_true() -> anyhow::Result<()> {
    let tmp_dir = tempfile::TempDir::new()?;
    let db_path = tmp_dir.path().join("test.db");
    let db = TempDatabase::builder().with_db_path(&db_path).build();
    let conn = db.connect_limbo();
    conn.execute(r#"CREATE TABLE t(a, "false", "true", c AS (a NOT IN ()))"#)?;
    conn.execute("CREATE INDEX i ON t(a IN ())")?;
    conn.execute("CREATE VIEW v AS SELECT a IN () AS x, a NOT IN () AS y FROM t")?;
    conn.execute("INSERT INTO t VALUES (1, 55, 66)")?;
    drop(conn);
    drop(db);

    let sqlite = rusqlite::Connection::open(&db_path)?;
    let row: (i64, i64, i64) =
        sqlite.query_row("SELECT x, y, (SELECT c FROM t) FROM v", [], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?;
    assert_eq!(row, (0, 1, 1));
    drop(sqlite);
    rusqlite_integrity_check(&db_path)?;
    Ok(())
}

#[turso_macros::test]
fn test_alter_column_rewrites_indexed_affinity_change(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("PRAGMA journal_mode = WAL")?;
    conn.execute("CREATE TABLE t(x NUMERIC)")?;
    conn.execute("CREATE INDEX idx_x ON t(x)")?;
    conn.execute("INSERT INTO t VALUES (10), (2), (30)")?;

    conn.execute("ALTER TABLE t ALTER COLUMN x TO y TEXT")?;

    let rows: Vec<(String, String)> = conn.exec_rows("SELECT y, typeof(y) FROM t ORDER BY rowid");
    assert_eq!(
        rows,
        vec![
            ("10".to_string(), "text".to_string()),
            ("2".to_string(), "text".to_string()),
            ("30".to_string(), "text".to_string()),
        ]
    );

    let indexed_rows: Vec<(String,)> =
        conn.exec_rows("SELECT y FROM t INDEXED BY idx_x WHERE y >= '0' ORDER BY y");
    assert_eq!(
        indexed_rows,
        vec![("10".to_string(),), ("2".to_string(),), ("30".to_string(),),]
    );

    let integrity: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
    assert_eq!(integrity, vec![("ok".to_string(),)]);

    assert_that!(conn.execute("SELECT x FROM t")).is_err();
    Ok(())
}

#[turso_macros::test(init_sql = "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT) STRICT;")]
fn test_alter_column_strict_type_mismatch_keeps_table(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("INSERT INTO t VALUES (1, 'abc')")?;

    assert_that!(conn.execute("ALTER TABLE t ALTER COLUMN v TO v2 INTEGER"))
        .err()
        .display_string()
        .contains("cannot store TEXT value in INTEGER column t.v2");

    let schema: Vec<(String,)> = conn.exec_rows("SELECT sql FROM sqlite_schema WHERE name = 't'");
    assert_eq!(
        schema,
        vec![("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT) STRICT".to_string(),)]
    );
    let rows: Vec<(i64, String, String)> = conn.exec_rows("SELECT id, v, typeof(v) FROM t");
    assert_eq!(rows, vec![(1, "abc".to_string(), "text".to_string())]);
    let integrity: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
    assert_eq!(integrity, vec![("ok".to_string(),)]);
    Ok(())
}

#[turso_macros::test(
    mvcc,
    init_sql = "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT) STRICT;"
)]
fn test_alter_column_strict_int_to_integer_keeps_rows_and_index(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE INDEX t_v ON t(v)")?;
    conn.execute("INSERT INTO t VALUES (1, 5)")?;

    conn.execute("ALTER TABLE t ALTER COLUMN v TO v2 INTEGER")?;

    let rows: Vec<(i64, i64, String)> =
        conn.exec_rows("SELECT id, v2, typeof(v2) FROM t WHERE v2 = 5");
    assert_eq!(rows, vec![(1, 5, "integer".to_string())]);
    let integrity: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
    assert_eq!(integrity, vec![("ok".to_string(),)]);
    Ok(())
}

#[turso_macros::test(mvcc, init_sql = "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER);")]
fn test_alter_column_rejects_rows_failing_new_constraints(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("INSERT INTO t VALUES (1, -1), (2, NULL)")?;

    assert_that!(conn.execute("ALTER TABLE t ALTER COLUMN v TO v2 INTEGER CHECK(v2 > 0)"))
        .err()
        .display_string()
        .contains("CHECK constraint failed");
    assert_that!(conn.execute("ALTER TABLE t ALTER COLUMN v TO v2 INTEGER NOT NULL"))
        .err()
        .display_string()
        .contains("NOT NULL constraint failed");

    let schema: Vec<(String,)> = conn.exec_rows("SELECT sql FROM sqlite_schema WHERE name = 't'");
    assert_eq!(
        schema,
        vec![("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)".to_string(),)]
    );
    let integrity: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
    assert_eq!(integrity, vec![("ok".to_string(),)]);

    conn.execute("UPDATE t SET v = 5 WHERE id = 2")?;
    conn.execute("ALTER TABLE t ALTER COLUMN v TO v2 INTEGER NOT NULL CHECK(v2 < id + 10)")?;
    let rows: Vec<(i64, i64)> = conn.exec_rows("SELECT id, v2 FROM t");
    assert_eq!(rows, vec![(1, -1), (2, 5)]);
    Ok(())
}

#[turso_macros::test(init_sql = "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER);")]
fn test_alter_column_rejects_check_on_missing_column(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    assert_that!(conn.execute("ALTER TABLE t ALTER COLUMN v TO v2 INTEGER CHECK(nosuch > 0)"))
        .err()
        .display_string()
        .contains("no such column: nosuch");
    assert_that!(conn.execute("ALTER TABLE t ALTER COLUMN v TO v2 INTEGER CHECK(v > 0)"))
        .err()
        .display_string()
        .contains("no such column: v");

    let schema: Vec<(String,)> = conn.exec_rows("SELECT sql FROM sqlite_schema WHERE name = 't'");
    assert_eq!(
        schema,
        vec![("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)".to_string(),)]
    );
    conn.execute("INSERT INTO t VALUES (1, 1)")?;

    conn.execute("ALTER TABLE t ALTER COLUMN v TO v2 INTEGER CHECK(v2 > 0)")?;
    assert_that!(conn.execute("INSERT INTO t VALUES (2, 0)"))
        .err()
        .display_string()
        .contains("CHECK constraint failed");
    conn.execute("INSERT INTO t VALUES (3, 3)")?;

    let rows: Vec<(i64, i64)> = conn.exec_rows("SELECT id, v2 FROM t ORDER BY id");
    assert_eq!(rows, vec![(1, 1), (3, 3)]);
    Ok(())
}

#[turso_macros::test(init_sql = "CREATE TABLE t (a, b);")]
fn test_fail_drop_view_column(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE VIEW v AS SELECT a, b FROM t")?;
    assert_that!(conn.execute("ALTER TABLE t DROP COLUMN a")).is_err();
    Ok(())
}

#[turso_macros::test(init_sql = "CREATE TABLE t (a, b);")]
fn test_rename_view_column(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE VIEW v AS SELECT a, b FROM t")?;
    conn.execute("INSERT INTO t VALUES (1, 2)")?;
    conn.execute("ALTER TABLE t RENAME a TO c")?;
    let rows: Vec<(i64, i64)> = conn.exec_rows("SELECT * FROM v");
    assert_eq!(rows, vec![(1, 2)]);
    let sql: Vec<(String,)> =
        conn.exec_rows("SELECT sql FROM sqlite_schema WHERE type = 'view' AND name = 'v'");
    assert_eq!(
        sql,
        vec![("CREATE VIEW v AS SELECT c, b FROM t".to_string(),)]
    );
    Ok(())
}

#[turso_macros::test(
    init_sql = "CREATE TABLE t (pk INTEGER PRIMARY KEY, indexed INTEGER, viewed INTEGER, partial INTEGER, compound1 INTEGER, compound2 INTEGER, unused1 INTEGER, unused2 INTEGER, unused3 INTEGER);"
)]
fn test_allow_drop_unreferenced_columns(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE INDEX idx ON t(indexed)")?;
    conn.execute("CREATE VIEW v AS SELECT viewed FROM t")?;
    conn.execute("CREATE INDEX partial_idx ON t(compound1) WHERE partial > 0")?;
    conn.execute("CREATE INDEX compound_idx ON t(compound1, compound2)")?;

    // Should be able to drop unused columns
    conn.execute("ALTER TABLE t DROP COLUMN unused1")?;
    conn.execute("ALTER TABLE t DROP COLUMN unused2")?;
    conn.execute("ALTER TABLE t DROP COLUMN unused3")?;

    Ok(())
}

#[turso_macros::test]
fn test_create_table_without_rowid_supported(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t(b INTEGER, a TEXT PRIMARY KEY, c TEXT) WITHOUT ROWID")?;

    let sql: Vec<(String,)> =
        conn.exec_rows("SELECT sql FROM sqlite_schema WHERE type = 'table' AND name = 't'");
    assert_eq!(
        sql,
        vec![("CREATE TABLE t (b INTEGER, a TEXT PRIMARY KEY, c TEXT) WITHOUT ROWID".to_string(),)]
    );
    Ok(())
}

#[turso_macros::test]
fn test_create_table_without_rowid_composite_pk_supported(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t(a TEXT, b INT, PRIMARY KEY(a, b)) WITHOUT ROWID")?;
    Ok(())
}

#[turso_macros::test]
fn test_create_table_without_rowid_requires_primary_key(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    assert_that!(conn.execute("CREATE TABLE t(a TEXT, b INT) WITHOUT ROWID"))
        .err()
        .display_string()
        .contains("PRIMARY KEY");
    Ok(())
}

#[turso_macros::test]
fn test_create_table_without_rowid_rejects_secondary_unique(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    assert_that!(
        conn.execute("CREATE TABLE t(a TEXT PRIMARY KEY, b INT UNIQUE, c TEXT) WITHOUT ROWID")
    )
    .err()
    .display_string()
    .contains("secondary UNIQUE constraints on WITHOUT ROWID tables are not supported");
    Ok(())
}

#[turso_macros::test]
fn test_create_table_without_rowid_rejects_autoincrement(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    assert_that!(conn.execute("CREATE TABLE t(a INTEGER PRIMARY KEY AUTOINCREMENT) WITHOUT ROWID"))
        .err()
        .display_string()
        .contains("AUTOINCREMENT is not allowed on WITHOUT ROWID tables");
    Ok(())
}

#[turso_macros::test]
fn test_fail_not_null_in_upsert(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t(a INTEGER PRIMARY KEY, b INTEGER NOT NULL, c TEXT NOT NULL);")?;
    conn.execute("INSERT INTO t VALUES (1, 10, 'first');")?;

    assert_that!(conn.execute("INSERT INTO t VALUES (1, NULL, 'second') ON CONFLICT(a) DO UPDATE SET b = excluded.b, c = excluded.c;"))
        .err()
        .display_string()
        .contains("t.b");
    Ok(())
}

/// test which simulation situation when prepared statement is used within a transaction which changed schema itself
/// in this case DB must not use database schema - but instead use connection schema
#[turso_macros::test]
fn test_prepared_stmt_reprepare_ddl_change_txn(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t(x);")?;
    let mut stmt = conn.prepare("INSERT INTO t VALUES (1)").unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("CREATE TABLE q(x)").unwrap();
    stmt.run_ignore_rows().unwrap();
    conn.execute("COMMIT").unwrap();

    Ok(())
}

/// Older Turso versions stored CREATE VIEW column lists without identifier
/// quoting, leaving sqlite_schema rows whose SQL no longer parses (and which
/// real SQLite refuses to load entirely). Such rows are tolerated at schema
/// load and must be removable with DROP VIEW so affected databases can be
/// cleaned up and the name reused.
///
/// The fixture was generated by a pre-fix tursodb running
/// `CREATE VIEW v([col one]) AS SELECT a FROM t`. Read-only assertions on
/// the same fixture live in
/// sqlite/conformance/turso-sqltests/legacy-unquoted-view-columns.sqltest.
#[test]
fn test_drop_broken_legacy_view_row() -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../sqlite/conformance/database/testing_legacy_unquoted_view_columns.db");
    let tmp_dir = tempfile::TempDir::new()?;
    let db_path = tmp_dir.path().join("legacy_view.db");
    std::fs::copy(&fixture, &db_path)?;

    let db = TempDatabase::builder().with_db_path(&db_path).build();
    let conn = db.connect_limbo();

    // The table is readable; the broken view is unavailable with a
    // diagnosable error; CREATE VIEW over the name is blocked.
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT a FROM t");
    assert_eq!(rows, vec![(42,)]);
    assert_that!(conn.execute("SELECT * FROM v"))
        .err()
        .display_string()
        .contains("could not be loaded");
    assert_that!(conn.execute("CREATE VIEW v AS SELECT a FROM t"))
        .err()
        .display_string()
        .contains("already exists");

    // DROP VIEW removes the orphaned row and frees the name.
    conn.execute("DROP VIEW v")?;
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT count(*) FROM sqlite_master WHERE name = 'v'");
    assert_eq!(rows, vec![(0,)]);
    conn.execute("CREATE VIEW v(\"col one\") AS SELECT a FROM t")?;
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT \"col one\" FROM v");
    assert_eq!(rows, vec![(42,)]);
    Ok(())
}

#[test]
fn test_drop_sqlite_created_mixed_case_table() -> anyhow::Result<()> {
    let cases = [
        (
            "CREATE TABLE T1(a); INSERT INTO T1 VALUES(7)",
            "DROP TABLE T1",
        ),
        ("CREATE TABLE T1(a)", "DROP TABLE t1"),
        ("CREATE TABLE T1(a)", "DROP TABLE \"T1\""),
        ("CREATE TABLE T1(a)", "DROP TABLE IF EXISTS T1"),
        (
            "CREATE TABLE T1(a); CREATE INDEX I1 ON T1(a); \
             CREATE TRIGGER Tr1 AFTER INSERT ON T1 BEGIN SELECT 1; END; \
             INSERT INTO T1 VALUES(7)",
            "DROP TABLE T1",
        ),
    ];

    for (setup, drop_sql) in cases {
        let (_tmp_dir, db_path) = create_database_with_sqlite(setup)?;
        let db = TempDatabase::builder().with_db_path(&db_path).build();
        db.connect_limbo().execute(drop_sql)?;
        drop(db);

        let sqlite = rusqlite::Connection::open(&db_path)?;
        let remaining: i64 =
            sqlite.query_row("SELECT count(*) FROM sqlite_schema", [], |row| row.get(0))?;
        assert_eq!(remaining, 0, "{drop_sql}");
        sqlite.execute_batch("CREATE TABLE t2(b); INSERT INTO t2 VALUES(9)")?;
        drop(sqlite);
        rusqlite_integrity_check(&db_path)?;
    }
    Ok(())
}

#[test]
fn test_drop_sqlite_created_mixed_case_autoincrement_table() -> anyhow::Result<()> {
    let (_tmp_dir, db_path) = create_database_with_sqlite(
        "CREATE TABLE T1(a INTEGER PRIMARY KEY AUTOINCREMENT, b); \
         INSERT INTO T1(a, b) VALUES(99, 1)",
    )?;
    let db = TempDatabase::builder().with_db_path(&db_path).build();
    let conn = db.connect_limbo();
    conn.execute("INSERT INTO T1(b) VALUES(2)")?;
    conn.execute("DROP TABLE T1")?;
    drop(conn);
    drop(db);

    let sqlite = rusqlite::Connection::open(&db_path)?;
    let remaining: i64 =
        sqlite.query_row("SELECT count(*) FROM sqlite_sequence", [], |row| row.get(0))?;
    assert_eq!(remaining, 0);
    drop(sqlite);

    let db = TempDatabase::builder().with_db_path(&db_path).build();
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t1(a INTEGER PRIMARY KEY AUTOINCREMENT, b)")?;
    conn.execute("INSERT INTO t1(b) VALUES(3)")?;
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT a FROM t1");
    assert_eq!(rows, vec![(1,)]);
    Ok(())
}

#[turso_macros::test(mvcc)]
fn test_drop_fails_while_another_statement_is_reading(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE u(id INTEGER PRIMARY KEY, x, b BLOB)")?;
    conn.execute("CREATE INDEX ux ON u(x)")?;
    for id in 1..=32 {
        conn.execute(format!("INSERT INTO u VALUES({id}, {id}, zeroblob(60))"))?;
    }

    for (select_sql, drop_sql) in [
        ("SELECT id FROM u", "DROP TABLE u"),
        ("SELECT x FROM u INDEXED BY ux WHERE x > 0", "DROP INDEX ux"),
        // SQLite refuses any DROP while another statement is reading,
        // even one on a table that statement does not read.
        ("SELECT id FROM u", "DROP TABLE other"),
    ] {
        conn.execute("CREATE TABLE IF NOT EXISTS other(a)")?;
        for in_transaction in [false, true] {
            if in_transaction {
                conn.execute("BEGIN")?;
            }
            let mut select = conn.prepare(select_sql)?;
            let mut ids = vec![next_int(&mut select)?.unwrap()];

            let err = conn.execute(drop_sql).unwrap_err();
            assert!(
                matches!(err, LimboError::TableLocked),
                "{drop_sql} during {select_sql}: {err:?}"
            );
            conn.execute("CREATE TABLE reuse(id INTEGER PRIMARY KEY, b BLOB)")?;
            conn.execute("INSERT INTO reuse VALUES(16, zeroblob(5000))")?;

            while let Some(id) = next_int(&mut select)? {
                ids.push(id);
            }
            assert_eq!(ids, (1..=32).collect::<Vec<_>>(), "{select_sql}");
            drop(select);
            conn.execute("DROP TABLE reuse")?;
            if in_transaction {
                conn.execute("COMMIT")?;
            }

            let objects: Vec<(String,)> = conn.exec_rows(
                "SELECT name FROM sqlite_schema WHERE name NOT LIKE '__turso%' ORDER BY name",
            );
            assert_eq!(
                objects,
                vec![
                    ("other".to_string(),),
                    ("u".to_string(),),
                    ("ux".to_string(),)
                ],
                "{drop_sql} in_transaction={in_transaction}"
            );
            let count: Vec<(i64,)> = conn.exec_rows("SELECT count(*) FROM u");
            assert_eq!(count, vec![(32,)]);
        }
    }

    conn.execute("DROP INDEX ux")?;
    conn.execute("DROP TABLE u")?;
    let integrity: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
    assert_eq!(integrity, vec![("ok".to_string(),)]);
    Ok(())
}

#[turso_macros::test(mvcc)]
fn test_drop_runs_while_a_statement_that_reads_no_table_is_active(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    // Like SQLite, only statements that read a database file block a DROP.
    for sql in [
        "VALUES(1),(2),(3)",
        "SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3",
    ] {
        for drop_sql in ["DROP INDEX oi", "DROP TABLE o"] {
            conn.execute("CREATE TABLE IF NOT EXISTS o(a)")?;
            conn.execute("CREATE INDEX IF NOT EXISTS oi ON o(a)")?;
            let mut stmt = conn.prepare(sql)?;
            let mut values = vec![next_int(&mut stmt)?.unwrap()];
            conn.execute(drop_sql)?;
            while let Some(value) = next_int(&mut stmt)? {
                values.push(value);
            }
            assert_eq!(values, vec![1, 2, 3], "{sql} with {drop_sql}");
        }
        let objects: Vec<(String,)> = conn.exec_rows(
            "SELECT name FROM sqlite_schema WHERE name NOT LIKE '__turso%' ORDER BY name",
        );
        assert!(objects.is_empty(), "{sql}: {objects:?}");
    }
    Ok(())
}

#[test]
fn test_select_fails_while_drop_waits_for_io() -> anyhow::Result<()> {
    // A DROP prepared before its table exists is reprepared on its first
    // step, and must be refused the same way once it is running.
    for (drop_sql, prepare_before_create) in [
        ("DROP TABLE u", false),
        ("DROP INDEX ux", false),
        ("DROP TABLE IF EXISTS u", true),
        ("DROP INDEX IF EXISTS ux", true),
    ] {
        let io = Arc::new(QueuedIo::new());
        let dir = tempfile::TempDir::new()?;
        let path = dir.path().join("select-during-drop-io.db");
        let db = Database::open_file(io.clone(), path.to_str().unwrap(), Arc::new(SqliteDialect))?;
        let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
        conn.execute("PRAGMA page_size=512")?;
        conn.execute("PRAGMA cache_size=9")?;
        conn.execute("PRAGMA journal_mode='wal'")?;
        let early_drop_stmt = if prepare_before_create {
            Some(conn.prepare(drop_sql)?)
        } else {
            None
        };
        conn.execute("CREATE TABLE u(id INTEGER PRIMARY KEY, x, b BLOB)")?;
        conn.execute("CREATE INDEX ux ON u(x)")?;
        conn.execute("CREATE TABLE other(a)")?;
        for id in 1..=300 {
            conn.execute(format!("INSERT INTO u VALUES({id}, {id}, zeroblob(300))"))?;
        }
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;

        let mut drop_stmt = match early_drop_stmt {
            Some(stmt) => stmt,
            None => conn.prepare(drop_sql)?,
        };
        for _ in 0..6 {
            assert!(matches!(drop_stmt.step()?, StepResult::IO), "{drop_sql}");
            io.step()?;
        }
        // Both a reader of the dropped b-tree and a reader of another table
        // are refused, as a DROP refuses to start while any statement reads.
        for select_sql in [
            "SELECT count(*), sum(length(b)) FROM u",
            "SELECT count(*), sum(x) FROM u INDEXED BY ux WHERE x > 0",
            "SELECT count(*) FROM other",
        ] {
            let err = conn.prepare(select_sql)?.step().unwrap_err();
            assert!(
                matches!(err, LimboError::TableLocked),
                "{select_sql} during {drop_sql}: {err:?}"
            );
        }
        loop {
            match drop_stmt.step()? {
                StepResult::IO => io.step()?,
                StepResult::Done => break,
                r => panic!("unexpected step result: {r:?}"),
            }
        }
        drop(drop_stmt);

        let integrity: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
        assert_eq!(integrity, vec![("ok".to_string(),)], "{drop_sql}");
        let count: Vec<(i64,)> = conn.exec_rows("SELECT count(*) FROM other");
        assert_eq!(count, vec![(0,)]);
    }
    Ok(())
}

#[turso_macros::test]
fn test_unstarted_drop_does_not_block_readers(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE u(id INTEGER PRIMARY KEY, x)")?;
    conn.execute("CREATE INDEX ux ON u(x)")?;
    conn.execute("CREATE TABLE other(a)")?;
    for id in 1..=32 {
        conn.execute(format!("INSERT INTO u VALUES({id}, {id})"))?;
    }

    // EXPLAIN lists the program of a DROP without running it.
    for explain_sql in ["EXPLAIN DROP TABLE other", "EXPLAIN DROP INDEX ux"] {
        let mut explain = conn.prepare(explain_sql)?;
        assert!(matches!(explain.step()?, StepResult::Row), "{explain_sql}");
        let count: Vec<(i64,)> = conn.exec_rows("SELECT count(*) FROM u");
        assert_eq!(count, vec![(32,)], "{explain_sql}");
        conn.execute("INSERT INTO other VALUES(1)")?;
    }

    // A DROP that returned busy before starting its transaction has freed
    // nothing, and a reader may run while the caller holds it.
    let writer = tmp_db.connect_limbo();
    writer.execute("BEGIN IMMEDIATE")?;
    writer.execute("INSERT INTO other VALUES(9)")?;
    let mut drop_stmt = conn.prepare("DROP TABLE other")?;
    assert!(matches!(drop_stmt.step()?, StepResult::Busy));
    let count: Vec<(i64,)> = conn.exec_rows("SELECT count(*) FROM u");
    assert_eq!(count, vec![(32,)]);
    writer.execute("COMMIT")?;
    drop_stmt.reset()?;
    loop {
        match drop_stmt.step()? {
            StepResult::IO => drop_stmt._io().step()?,
            StepResult::Done => break,
            r => panic!("unexpected step result: {r:?}"),
        }
    }
    drop(drop_stmt);
    let objects: Vec<(String,)> =
        conn.exec_rows("SELECT name FROM sqlite_schema WHERE name = 'other'");
    assert!(objects.is_empty());
    Ok(())
}

#[test]
fn test_drop_fails_while_select_waits_for_its_first_page() -> anyhow::Result<()> {
    let io = Arc::new(QueuedIo::new());
    let dir = tempfile::TempDir::new()?;
    let path = dir.path().join("drop-during-select-io.db");
    let db = Database::open_file(io, path.to_str().unwrap(), Arc::new(SqliteDialect))?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    conn.execute("PRAGMA page_size=512")?;
    conn.execute("PRAGMA cache_size=9")?;
    conn.execute("PRAGMA cache_spill=ON")?;
    conn.execute("PRAGMA journal_mode='wal'")?;
    conn.execute("CREATE TABLE u(id INTEGER PRIMARY KEY, b BLOB)")?;
    for id in 1..=32 {
        conn.execute(format!("INSERT INTO u VALUES({id}, zeroblob(60))"))?;
    }
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;

    let mut select = conn.prepare("SELECT id, length(b) FROM u WHERE id = 16")?;
    assert!(matches!(select.step()?, StepResult::IO));
    select._io().step()?;

    let err = conn.execute("DROP TABLE u").unwrap_err();
    assert!(matches!(err, LimboError::TableLocked), "{err:?}");
    conn.execute("CREATE TABLE reuse(id INTEGER PRIMARY KEY, b BLOB)")?;
    conn.execute("INSERT INTO reuse VALUES(16, zeroblob(5000))")?;

    let mut rows = Vec::new();
    loop {
        match select.step()? {
            StepResult::Row => {
                let row = select.row().unwrap();
                rows.push((row.get::<i64>(0)?, row.get::<i64>(1)?));
            }
            StepResult::IO => select._io().step()?,
            StepResult::Done => break,
            r => panic!("unexpected step result: {r:?}"),
        }
    }
    assert_eq!(rows, vec![(16, 60)]);
    drop(select);
    conn.execute("DROP TABLE u")?;
    Ok(())
}

#[test]
fn test_drop_fails_while_insert_waits_for_io_after_abandoned_delete() -> anyhow::Result<()> {
    let io = Arc::new(QueuedIo::new());
    let dir = tempfile::TempDir::new()?;
    let path = dir.path().join("drop-during-insert-io.db");
    let db = Database::open_file(io.clone(), path.to_str().unwrap(), Arc::new(SqliteDialect))?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    conn.execute("PRAGMA page_size=512")?;
    conn.execute("PRAGMA cache_size=9")?;
    conn.execute("PRAGMA cache_spill=ON")?;
    conn.execute("PRAGMA journal_mode='wal'")?;
    conn.execute("CREATE TABLE seed(id INTEGER PRIMARY KEY, x, b BLOB)")?;
    conn.execute("CREATE INDEX seed_x ON seed(x)")?;
    for id in 1..=10 {
        conn.execute(format!(
            "INSERT INTO seed VALUES({id}, {id}, zeroblob(20000))"
        ))?;
    }
    conn.execute("DELETE FROM seed WHERE id=1")?;
    conn.execute("CREATE TABLE u(id INTEGER PRIMARY KEY, b BLOB)")?;
    conn.execute("INSERT INTO u VALUES(1, zeroblob(60))")?;
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    conn.execute("BEGIN")?;

    let mut delete = conn.prepare("DELETE FROM seed WHERE id IN (2,3)")?;
    for _ in 0..9 {
        assert!(matches!(delete.step()?, StepResult::IO));
        io.step()?;
    }
    drop(delete);

    let mut insert = conn.prepare("INSERT INTO u VALUES(101, zeroblob(800))")?;
    let mut insert_io = 0;
    loop {
        match insert.step()? {
            StepResult::IO => {
                insert_io += 1;
                io.step()?;
                if insert_io == 2 {
                    assert!(conn.execute("DROP TABLE u").is_err());
                }
            }
            StepResult::Done => break,
            r => panic!("unexpected step result: {r:?}"),
        }
    }
    assert!(insert_io >= 2, "INSERT finished before its second I/O");
    drop(insert);
    conn.execute("ROLLBACK")?;

    let ids: Vec<(i64,)> = conn.exec_rows("SELECT id FROM u");
    assert_eq!(ids, vec![(1,)]);
    let integrity: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
    assert_eq!(integrity, vec![("ok".to_string(),)]);
    Ok(())
}

/// With foreign keys on, DROP TABLE of a referenced table runs a DELETE of
/// its rows first. These are the parts of that program that decide its cost.
#[turso_macros::test]
fn drop_table_with_foreign_keys_writes_parent_indexes_only_when_read(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("PRAGMA foreign_keys = ON")?;

    for (parent, action) in [
        ("parent_no_action", "NO ACTION"),
        ("parent_cascade", "CASCADE"),
    ] {
        conn.execute(format!(
            "CREATE TABLE {parent}(id INTEGER PRIMARY KEY, k INTEGER UNIQUE, v TEXT)"
        ))?;
        conn.execute(format!("CREATE INDEX {parent}_v ON {parent}(v)"))?;
        conn.execute(format!(
            "CREATE TABLE {parent}_child(pk INTEGER REFERENCES {parent}(id) ON DELETE {action})"
        ))?;
        conn.execute(format!(
            "CREATE INDEX {parent}_child_pk ON {parent}_child(pk)"
        ))?;
    }

    // GIVEN only a NO ACTION key references `parent_no_action`
    let index_roots = index_root_pages(&conn, "parent_no_action");
    let program = explain(&conn, "DROP TABLE parent_no_action");

    // THEN the DELETE reads the table once, to collect the rowids
    assert_that!(limbo_exec_rows(
        &conn,
        "EXPLAIN QUERY PLAN DROP TABLE parent_no_action"
    ))
    .scans_table("parent_no_action");
    // AND it checks each row with a seek in the index on the child key, not
    // with a scan of the child table
    assert_that!(root_pages_of(&program, "OpenRead"))
        .named("root pages that DROP TABLE parent_no_action reads")
        .contains(root_page(&conn, "parent_no_action_child_pk"))
        .does_not_contain(root_page(&conn, "parent_no_action_child"));
    // AND it writes no index of the table, because no program reads them
    // before DROP TABLE destroys them
    assert_that!(root_pages_of(&program, "OpenWrite"))
        .named("root pages that DROP TABLE parent_no_action writes")
        .does_not_contain_any_of(index_roots.clone());
    assert_that!(program
        .iter()
        .map(|insn| insn.opcode.as_str())
        .collect::<Vec<_>>())
    .named("opcodes of DROP TABLE parent_no_action")
    .does_not_contain("IdxDelete");
    // AND DROP TABLE frees the table and each of its indexes
    let mut freed = index_roots;
    freed.push(root_page(&conn, "parent_no_action"));
    assert_that!(program
        .iter()
        .filter(|insn| insn.opcode == "Destroy")
        .map(|insn| insn.p1)
        .collect::<Vec<_>>())
    .named("root pages that DROP TABLE parent_no_action frees")
    .contains_exactly_in_any_order(freed);

    // GIVEN a CASCADE key references `parent_cascade`, so its action can read
    // the indexes of `parent_cascade`
    // THEN the DELETE writes them
    assert_that!(root_pages_of(
        &explain(&conn, "DROP TABLE parent_cascade"),
        "OpenWrite"
    ))
    .named("root pages that DROP TABLE parent_cascade writes")
    .contains_all_of(index_root_pages(&conn, "parent_cascade"));

    Ok(())
}

fn next_int(stmt: &mut turso_core::Statement) -> anyhow::Result<Option<i64>> {
    loop {
        match stmt.step()? {
            StepResult::Row => return Ok(Some(stmt.row().unwrap().get(0)?)),
            StepResult::IO => stmt._io().step()?,
            StepResult::Done => return Ok(None),
            r => panic!("unexpected step result: {r:?}"),
        }
    }
}

/// An instruction of a program, as EXPLAIN lists it.
struct ExplainedInsn {
    opcode: String,
    p1: i64,
    p2: i64,
}

fn explain(conn: &Arc<turso_core::Connection>, sql: &str) -> Vec<ExplainedInsn> {
    limbo_exec_rows(conn, &format!("EXPLAIN {sql}"))
        .into_iter()
        .map(|row| match &row[..] {
            [_, rusqlite::types::Value::Text(opcode), rusqlite::types::Value::Integer(p1), rusqlite::types::Value::Integer(p2), ..] => {
                ExplainedInsn {
                    opcode: opcode.clone(),
                    p1: *p1,
                    p2: *p2,
                }
            }
            _ => panic!("EXPLAIN row has no opcode, P1 and P2: {row:?}"),
        })
        .collect()
}

/// The root pages that the `opcode` instructions of `program` open. P2 of
/// OpenRead and OpenWrite is the root page.
fn root_pages_of(program: &[ExplainedInsn], opcode: &str) -> Vec<i64> {
    program
        .iter()
        .filter(|insn| insn.opcode == opcode)
        .map(|insn| insn.p2)
        .collect()
}

fn root_page(conn: &Arc<turso_core::Connection>, name: &str) -> i64 {
    let rows: Vec<(i64,)> = conn.exec_rows(&format!(
        "SELECT rootpage FROM sqlite_schema WHERE name = '{name}'"
    ));

    match rows[..] {
        [(root,)] => root,
        _ => panic!("expected one schema row named {name}, got {rows:?}"),
    }
}

fn index_root_pages(conn: &Arc<turso_core::Connection>, table: &str) -> Vec<i64> {
    let rows: Vec<(i64,)> = conn.exec_rows(&format!(
        "SELECT rootpage FROM sqlite_schema WHERE type = 'index' AND tbl_name = '{table}'"
    ));

    rows.into_iter().map(|(root,)| root).collect()
}

fn create_database_with_sqlite(
    sql: &str,
) -> anyhow::Result<(tempfile::TempDir, std::path::PathBuf)> {
    let tmp_dir = tempfile::TempDir::new()?;
    let db_path = tmp_dir.path().join("test.db");
    rusqlite::Connection::open(&db_path)?.execute_batch(sql)?;
    Ok((tmp_dir, db_path))
}

/// As in SQLite, a view that cannot be read does not stop the open: only a
/// statement that reads the view fails. SQLite makes such views, as with a
/// NATURAL join that finds two columns of one name, or a USING column that a
/// table does not have. Before, the open of such a file failed, so no
/// statement could run, not even DROP VIEW.
#[test]
fn view_that_cannot_be_read_does_not_stop_the_open_of_a_sqlite_file() {
    let temp_dir = tempfile::TempDir::new().unwrap();
    let path = temp_dir.path().join("view_that_cannot_be_read.db");
    let sqlite = rusqlite::Connection::open(&path).unwrap();
    sqlite
        .execute_batch(
            "CREATE TABLE t1(a);
             CREATE TABLE t2(a);
             CREATE TABLE t3(a);
             CREATE TABLE t4(b);
             CREATE VIEW v AS SELECT * FROM t1, t2 NATURAL FULL JOIN t3;
             CREATE VIEW u AS SELECT * FROM t1 JOIN t4 USING (b);",
        )
        .unwrap();
    drop(sqlite);

    let db = TempDatabase::new_with_existent(&path);
    let conn = db.connect_limbo();
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT 7");
    assert_eq!(rows, vec![(7,)]);
    for (view, error) in [
        ("v", "ambiguous reference to a in USING()"),
        (
            "u",
            "cannot join using column b - column not present in both tables",
        ),
    ] {
        let Err(actual) = conn.execute(format!("SELECT * FROM {view}")) else {
            panic!("SELECT * FROM {view} must fail");
        };
        assert!(actual.to_string().contains(error), "{view}: {actual}");
        conn.execute(format!("DROP VIEW {view}")).unwrap();
    }
}

/// As in SQLite, a view with a column list has the columns of the list, also
/// when its body gives another number of columns, as after a table that the
/// view reads gets more or fewer columns. Then the columns of the list have
/// no type. Before, the view lost names of the list or got columns of the
/// body that are not in the list.
#[test]
fn view_with_a_column_list_has_the_columns_of_the_list_at_open() {
    let temp_dir = tempfile::TempDir::new().unwrap();
    let path = temp_dir.path().join("view_with_a_column_list.db");
    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        for sql in [
            "CREATE TABLE t(a INTEGER)",
            "CREATE VIEW more(x) AS SELECT * FROM t",
            "CREATE TABLE u(a INTEGER, b TEXT)",
            "CREATE VIEW fewer(x, y) AS SELECT * FROM u",
            "CREATE TABLE s(a INTEGER)",
            "CREATE VIEW kept(x) AS SELECT * FROM s",
            "ALTER TABLE t ADD COLUMN b TEXT",
            "DROP TABLE u",
            "CREATE TABLE u(a INTEGER)",
        ] {
            conn.execute(sql).unwrap();
        }
        conn.close().unwrap();
    }

    let db = TempDatabase::new_with_existent(&path);
    let conn = db.connect_limbo();
    let columns = |view: &str| -> Vec<(String, String)> {
        conn.exec_rows(&format!(
            "SELECT name, type FROM pragma_table_info('{view}')"
        ))
    };
    assert_eq!(columns("more"), vec![("x".into(), "".into())]);
    assert_eq!(
        columns("fewer"),
        vec![("x".into(), "".into()), ("y".into(), "".into())]
    );
    assert_eq!(columns("kept"), vec![("x".into(), "INTEGER".into())]);
}

/// A file that SQLite made can have a view with a column list whose body has
/// another number of columns, and a view that joins it on a column outside
/// the list. As in SQLite, the file opens, and only a statement that reads
/// such a view fails.
#[test]
fn view_that_joins_a_view_on_a_column_outside_its_list_does_not_stop_the_open() {
    let temp_dir = tempfile::TempDir::new().unwrap();
    let path = temp_dir.path().join("view_joins_outside_list.db");
    let sqlite = rusqlite::Connection::open(&path).unwrap();
    sqlite
        .execute_batch(
            "CREATE TABLE t(a, b);
             CREATE VIEW v(x) AS SELECT * FROM t;
             CREATE VIEW w AS SELECT * FROM v JOIN t USING (b);",
        )
        .unwrap();
    drop(sqlite);

    let db = TempDatabase::new_with_existent(&path);
    let conn = db.connect_limbo();
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT count(*) FROM t");
    assert_eq!(rows, vec![(0,)]);
    let Err(error) = conn.execute("SELECT * FROM v") else {
        panic!("SELECT * FROM v must fail");
    };
    assert_eq!(error.to_string(), "expected 1 columns for 'v' but got 2");
    assert!(conn.execute("SELECT * FROM w").is_err());
    conn.execute("DROP VIEW w").unwrap();
}

/// The schema load reads the rows of `sqlite_schema` in rowid order, and the
/// row of a view can come before the row of a table or a view that it reads,
/// as after DROP TABLE and CREATE TABLE of the table. The load builds each
/// view after all rows, so the view gets the columns that it reads, as in
/// SQLite. Before, the view got one column named `*`. Views that read each
/// other in a cycle do not stop the load, as in SQLite: only a statement that
/// reads them fails.
#[test]
fn view_before_the_rows_that_it_reads_gets_their_columns_at_open() {
    let temp_dir = tempfile::TempDir::new().unwrap();
    let path = temp_dir.path().join("view_before_its_table.db");
    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        for sql in [
            "CREATE TABLE t(a, b)",
            "CREATE VIEW v AS SELECT * FROM t",
            "CREATE VIEW w AS SELECT * FROM v",
            "DROP VIEW v",
            "CREATE VIEW v AS SELECT * FROM t",
            "DROP TABLE t",
            "CREATE TABLE t(a, b)",
            "CREATE VIEW c2 AS SELECT 1 AS x",
            "CREATE VIEW c1 AS SELECT * FROM c2",
            "DROP VIEW c2",
            "CREATE VIEW c2 AS SELECT * FROM c1",
        ] {
            conn.execute(sql).unwrap();
        }
        conn.close().unwrap();
    }

    let db = TempDatabase::new_with_existent(&path);
    let conn = db.connect_limbo();
    for view in ["v", "w"] {
        let columns: Vec<(String,)> =
            conn.exec_rows(&format!("SELECT name FROM pragma_table_info('{view}')"));
        assert_eq!(columns, vec![("a".into(),), ("b".into(),)], "{view}");
    }
    conn.execute("INSERT INTO t VALUES (1, 2)").unwrap();
    let rows: Vec<(i64, i64)> = conn.exec_rows("SELECT * FROM w");
    assert_eq!(rows, vec![(1, 2)]);
    assert!(conn.execute("SELECT * FROM c1").is_err());
}

/// Views that read views with `*` can multiply the number of columns at each
/// view. As in SQLite, a SELECT has at most 2000 result columns, so the load
/// does not build a longer list of columns for a view: it keeps such a view
/// as a view that cannot be read, and only a statement that reads it fails.
/// The rows of the views come before the row of the table, so the load builds
/// them after all rows.
#[test]
fn view_with_too_many_columns_does_not_stop_the_open() {
    let temp_dir = tempfile::TempDir::new().unwrap();
    let path = temp_dir.path().join("view_with_too_many_columns.db");
    let star_of_16 = |view: &str, from: &str| {
        let items: Vec<String> = (0..16).map(|i| format!("{from} x{i}")).collect();
        format!("CREATE VIEW {view} AS SELECT * FROM {}", items.join(", "))
    };
    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        for sql in [
            star_of_16("v3", "v2"),
            star_of_16("v2", "v1"),
            star_of_16("v1", "t"),
            "CREATE TABLE t(a)".to_string(),
        ] {
            conn.execute(sql).unwrap();
        }
        conn.close().unwrap();
    }

    let db = TempDatabase::new_with_existent(&path);
    let conn = db.connect_limbo();
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT count(*) FROM pragma_table_info('v2')");
    assert_eq!(rows, vec![(256,)]);
    let columns: Vec<(String,)> = conn.exec_rows("SELECT name FROM pragma_table_info('v3')");
    assert_eq!(columns, vec![("*".into(),)]);
    let Err(error) = conn.execute("SELECT * FROM v3") else {
        panic!("SELECT * FROM v3 must fail");
    };
    assert!(
        error.to_string().contains("too many columns in result set"),
        "{error}"
    );
}

/// As in SQLite, which resolves the names of a CTE only when a SELECT reads
/// it, a CTE that no SELECT reads does not stop the view code, also when it
/// has more than 2000 columns. So the view gets the columns of its body at the
/// open, and RENAME COLUMN renames the view and the trigger with such a CTE.
#[test]
fn unread_cte_with_too_many_columns_does_not_stop_a_view() {
    let temp_dir = tempfile::TempDir::new().unwrap();
    let path = temp_dir.path().join("unread_cte_with_too_many_columns.db");
    let stars = vec!["*"; 1001].join(", ");
    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        for sql in [
            "CREATE TABLE t(a INT, b INT)".to_string(),
            format!("CREATE VIEW v AS WITH u AS (SELECT {stars} FROM t) SELECT a FROM t"),
            "CREATE TABLE f(x)".to_string(),
            "CREATE TABLE l(y)".to_string(),
            format!(
                "CREATE TRIGGER g AFTER INSERT ON f BEGIN INSERT INTO l WITH u AS (SELECT {stars} FROM t) SELECT b FROM t; END"
            ),
        ] {
            conn.execute(sql).unwrap();
        }
        conn.close().unwrap();
    }

    let db = TempDatabase::new_with_existent(&path);
    let conn = db.connect_limbo();
    let columns: Vec<(String,)> = conn.exec_rows("SELECT name FROM pragma_table_info('v')");
    assert_eq!(columns, vec![("a".into(),)]);
    conn.execute("ALTER TABLE t RENAME COLUMN b TO c").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 2)").unwrap();
    conn.execute("INSERT INTO f VALUES (1)").unwrap();
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT y FROM l");
    assert_eq!(rows, vec![(2,)]);
}

/// As in SQLite, a view that cannot be read does not stop the open: only a
/// statement that reads the view fails. After `t2` is made, the NATURAL join
/// of `v` finds two columns named `a`. After `t4` is made again without `a`,
/// the USING column of `u` is missing.
#[test]
fn view_that_cannot_be_read_does_not_stop_the_open() {
    let temp_dir = tempfile::TempDir::new().unwrap();
    let path = temp_dir.path().join("view_that_cannot_be_read.db");
    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        for sql in [
            "CREATE TABLE t1(a)",
            "CREATE TABLE t3(a)",
            "CREATE VIEW v AS SELECT * FROM t1, t2 NATURAL FULL JOIN t3",
            "CREATE TABLE t2(a)",
            "CREATE TABLE t4(a)",
            "CREATE VIEW u AS SELECT * FROM t1 JOIN t4 USING (a)",
            "DROP TABLE t4",
            "CREATE TABLE t4(b)",
        ] {
            conn.execute(sql).unwrap();
        }
        conn.close().unwrap();
    }

    let db = TempDatabase::new_with_existent(&path);
    let conn = db.connect_limbo();
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT 7");
    assert_eq!(rows, vec![(7,)]);
    for (view, error) in [
        ("v", "ambiguous reference to a in USING()"),
        (
            "u",
            "cannot join using column a - column not present in both tables",
        ),
    ] {
        let Err(actual) = conn.execute(format!("SELECT * FROM {view}")) else {
            panic!("SELECT * FROM {view} must fail");
        };
        assert!(actual.to_string().contains(error), "{view}: {actual}");
        conn.execute(format!("DROP VIEW {view}")).unwrap();
    }
}

/// As in SQLite, two schema rows for one view make the schema malformed, also
/// when the case of their names differs.
#[test]
fn two_rows_for_one_view_stop_the_open() {
    let temp_dir = tempfile::TempDir::new().unwrap();
    let path = temp_dir.path().join("two_rows_for_one_view.db");
    let sqlite = rusqlite::Connection::open(&path).unwrap();
    sqlite
        .execute_batch(
            "CREATE VIEW v AS SELECT 1 AS x;
             PRAGMA writable_schema = ON;
             INSERT INTO sqlite_schema
              VALUES ('view', 'V', 'V', 0, 'CREATE VIEW V AS SELECT 2 AS x');",
        )
        .unwrap();
    drop(sqlite);
    let result = Database::open_file_with_flags(
        Arc::new(turso_core::PlatformIO::new().unwrap()),
        path.to_str().unwrap(),
        turso_core::OpenFlags::default(),
        turso_core::DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    );
    let Err(LimboError::DuplicateTable(error)) = result else {
        panic!("the open must fail with a duplicate view");
    };
    assert_eq!(error, "view V already exists");
}
