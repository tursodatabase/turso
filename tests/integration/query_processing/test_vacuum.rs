use crate::assertions::{AssertQueryPlan, NULL};
use crate::common::{
    compute_dbhash, compute_dbhash_with_database_opts, compute_dbhash_with_options,
    compute_dbhash_with_options_and_database_opts, do_flush, limbo_exec_rows, ExecRows,
    SyncCountingIo, TempDatabase,
};
use crate::queued_io::{QueuedIo, QueuedIoOpKind};
use asserting::prelude::*;
use rusqlite::Connection as SqliteConnection;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering as StdOrdering;
use std::{path::Path, sync::Arc};
use tempfile::TempDir;
use turso_core::ast::Cmd;
use turso_core::mvcc::yield_hooks::YieldPointMarker;
use turso_core::mvcc::yield_points::{YieldInjector, YieldPoint};
use turso_core::vdbe::execute::TransactionYieldPoint;
use turso_core::{
    CompletionError, ConnectOpts, Connection, Database, DatabaseOpts, EncryptionOpts, LimboError,
    SessionRole, StepResult, Value,
};
use turso_core::{MemoryIO, OpenFlags, IO};
use turso_parser::parser::Parser;
use turso_sqlite::SqliteDialect;

#[derive(Debug, Clone, PartialEq, Eq)]
struct NormalizedSchemaRow {
    object_type: String,
    name: String,
    table_name: String,
    sql: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PlainVacuumInvariant {
    hash: String,
    normalized_schema: Vec<NormalizedSchemaRow>,
}

/// Helper to run integrity_check and return the result string
fn run_integrity_check(conn: &Arc<Connection>) -> String {
    let rows: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
    rows.into_iter()
        .map(|(text,)| text)
        .collect::<Vec<_>>()
        .join("\n")
}

fn normalize_sql_whitespace(sql: &str) -> String {
    sql.split_ascii_whitespace().collect::<Vec<_>>().join(" ")
}

fn canonicalize_schema_sql(sql: &str) -> String {
    let mut parser = Parser::new(sql.as_bytes());
    let Ok(Some(cmd)) = parser.next_cmd() else {
        return normalize_sql_whitespace(sql);
    };
    if !matches!(parser.next_cmd(), Ok(None)) {
        return normalize_sql_whitespace(sql);
    }
    match cmd {
        Cmd::Stmt(stmt) | Cmd::Explain(stmt) | Cmd::ExplainQueryPlan { stmt, .. } => {
            stmt.to_string()
        }
    }
}

fn normalized_schema_snapshot(conn: &Arc<Connection>) -> Vec<NormalizedSchemaRow> {
    let rows: Vec<(String, String, String, String)> = conn.exec_rows(
        "SELECT type, name, tbl_name, COALESCE(sql, '') \
         FROM sqlite_schema \
         ORDER BY type, name, tbl_name, COALESCE(sql, '')",
    );
    rows.into_iter()
        .map(|(object_type, name, table_name, sql)| NormalizedSchemaRow {
            object_type,
            name,
            table_name,
            sql: (!sql.is_empty()).then(|| canonicalize_schema_sql(&sql)),
        })
        .collect()
}

fn compute_default_dbhash(tmp_db: &TempDatabase) -> String {
    compute_dbhash_with_database_opts(tmp_db, tmp_db.db_opts).hash
}

fn compute_plain_vacuum_dbhash(tmp_db: &TempDatabase) -> PlainVacuumInvariant {
    let options = turso_dbhash::DbHashOptions {
        without_schema: true,
        ..Default::default()
    };
    let reopened = TempDatabase::new_with_existent_with_opts(&tmp_db.path, tmp_db.db_opts);
    let reopened_conn = reopened.connect_limbo();
    PlainVacuumInvariant {
        hash: compute_dbhash_with_options_and_database_opts(tmp_db, &options, tmp_db.db_opts).hash,
        normalized_schema: normalized_schema_snapshot(&reopened_conn),
    }
}

fn assert_plain_vacuum_integrity_and_hash(
    tmp_db: &TempDatabase,
    conn: &Arc<Connection>,
    expected: &PlainVacuumInvariant,
) {
    assert_eq!(run_integrity_check(conn), "ok");
    assert_eq!(
        compute_plain_vacuum_dbhash(tmp_db).hash,
        expected.hash,
        "plain VACUUM should preserve logical database content"
    );
    assert_eq!(
        normalized_schema_snapshot(conn),
        expected.normalized_schema,
        "plain VACUUM should preserve normalized sqlite_schema entries"
    );
}

fn run_plain_vacuum_and_assert_round_trip(
    tmp_db: &TempDatabase,
    conn: &Arc<Connection>,
) -> anyhow::Result<()> {
    checkpoint_if_mvcc(tmp_db, conn)?;
    let before_hash = compute_plain_vacuum_dbhash(tmp_db);
    conn.execute("VACUUM")?;
    assert_plain_vacuum_integrity_and_hash(tmp_db, conn, &before_hash);
    Ok(())
}

fn assert_vacuum_into_destination_integrity_and_default_hash(
    dest_db: &TempDatabase,
    dest_conn: &Arc<Connection>,
    expected_hash: &str,
) {
    assert_eq!(run_integrity_check(dest_conn), "ok");
    assert_eq!(
        compute_default_dbhash(dest_db),
        expected_hash,
        "VACUUM INTO should preserve logical database content"
    );
}

fn run_vacuum_into_and_assert_round_trip(
    tmp_db: &TempDatabase,
    conn: &Arc<Connection>,
    dest_path: &std::path::Path,
) -> anyhow::Result<(TempDatabase, Arc<Connection>)> {
    let source_hash = compute_default_dbhash(tmp_db);
    conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;

    let dest_db = TempDatabase::new_with_existent_with_opts(dest_path, tmp_db.db_opts);
    let dest_conn = dest_db.connect_limbo();
    assert_vacuum_into_destination_integrity_and_default_hash(&dest_db, &dest_conn, &source_hash);
    Ok((dest_db, dest_conn))
}

fn checkpoint_if_mvcc(tmp_db: &TempDatabase, conn: &Arc<Connection>) -> anyhow::Result<()> {
    if tmp_db.enable_mvcc {
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    }
    Ok(())
}

fn connect_existing_with_opts(
    path: &Path,
    db_opts: DatabaseOpts,
) -> (TempDatabase, Arc<Connection>) {
    let db = TempDatabase::new_with_existent_with_opts(path, db_opts);
    let conn = db.connect_limbo();
    (db, conn)
}

fn escape_sqlite_string_literal(text: &str) -> String {
    text.replace('\'', "''")
}

fn scalar_i64(conn: &Arc<Connection>, sql: &str) -> i64 {
    let rows: Vec<(i64,)> = conn.exec_rows(sql);
    assert_eq!(rows.len(), 1, "expected one row for {sql}");
    rows[0].0
}

fn sqlite_scalar_i64(conn: &SqliteConnection, sql: &str) -> i64 {
    conn.query_row(sql, [], |row| row.get(0))
        .unwrap_or_else(|err| panic!("expected one row for {sql}: {err}"))
}

fn create_employees_with_check_constraints(conn: &Arc<Connection>) -> anyhow::Result<()> {
    conn.execute(
        "CREATE TABLE employees (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL CHECK(length(name) > 0),
            age INTEGER CHECK(age >= 18 AND age <= 120),
            salary REAL CHECK(salary > 0),
            status TEXT CHECK(status IN ('active', 'inactive', 'pending'))
        )",
    )?;
    Ok(())
}

fn insert_valid_employee_rows(conn: &Arc<Connection>) -> anyhow::Result<()> {
    conn.execute("INSERT INTO employees VALUES (1, 'Alice', 30, 50000.0, 'active')")?;
    conn.execute("INSERT INTO employees VALUES (2, 'Bob', 45, 75000.0, 'inactive')")?;
    conn.execute("INSERT INTO employees VALUES (3, 'Charlie', 18, 35000.0, 'pending')")?;
    Ok(())
}

fn employee_rows(conn: &Arc<Connection>) -> Vec<(i64, String, i64, f64, String)> {
    conn.exec_rows("SELECT id, name, age, salary, status FROM employees ORDER BY id")
}

fn wal_file_size(tmp_db: &TempDatabase) -> u64 {
    let wal_path = format!("{}-wal", tmp_db.path.display());
    std::fs::metadata(wal_path).map(|m| m.len()).unwrap_or(0)
}

fn mvcc_log_file_size(tmp_db: &TempDatabase) -> u64 {
    std::fs::metadata(tmp_db.path.with_extension("db-log"))
        .map(|m| m.len())
        .unwrap_or(0)
}

fn assert_plain_vacuum_folded_into_db_file(tmp_db: &TempDatabase, conn: &Arc<Connection>) {
    let page_count = scalar_i64(conn, "PRAGMA page_count") as u64;
    let page_size = scalar_i64(conn, "PRAGMA page_size") as u64;
    let db_size = std::fs::metadata(&tmp_db.path)
        .unwrap_or_else(|err| panic!("database file should exist after VACUUM: {err}"))
        .len();

    assert_eq!(
        db_size,
        page_count * page_size,
        "VACUUM should checkpoint the compacted image into the db file"
    );
    assert_eq!(
        wal_file_size(tmp_db),
        0,
        "VACUUM should truncate the source WAL after checkpoint"
    );
}

fn assert_plain_vacuum_preserves_content_hash(
    tmp_db: &TempDatabase,
    conn: &Arc<Connection>,
) -> anyhow::Result<()> {
    // Plain VACUUM can rebuild equivalent sqlite_schema SQL text with different
    // formatting, so compare a parser-normalized sqlite_schema snapshot rather
    // than raw schema SQL text. Integrity-check still covers the structural
    // side, and the data hash stays schema-free so formatting churn does not
    // create false failures.
    //
    // Intentionally do not `cacheflush()` after VACUUM here. Some callers
    // assert that plain VACUUM left the physical `-wal` folded into the DB
    // file; a post-VACUUM cacheflush can emit a fresh WAL frame from the live
    // connection and obscure that invariant.
    let hash_opts = turso_dbhash::DbHashOptions {
        without_schema: true,
        ..Default::default()
    };
    do_flush(conn, tmp_db)?;
    let before_schema = normalized_schema_snapshot(conn);
    let before = compute_dbhash_with_options_and_database_opts(tmp_db, &hash_opts, tmp_db.db_opts);

    conn.execute("VACUUM")?;

    let after = compute_dbhash_with_options_and_database_opts(tmp_db, &hash_opts, tmp_db.db_opts);
    assert_eq!(
        before.hash, after.hash,
        "plain VACUUM changed logical database content: before={}, after={}",
        before.hash, after.hash
    );
    assert_eq!(
        normalized_schema_snapshot(conn),
        before_schema,
        "plain VACUUM should preserve normalized sqlite_schema entries"
    );
    Ok(())
}

/// `PRAGMA auto_vacuum=1` on a brand-new database must turn autovacuum on.
/// The emptiness check used to count the built-in virtual tables
/// (pragma_*, json_each, ...) as user tables, so it thought every fresh
/// database was non-empty and silently ignored the pragma.
#[test]
fn test_auto_vacuum_pragma_applies_to_fresh_database() -> anyhow::Result<()> {
    let opts = DatabaseOpts::new().with_autovacuum(true);
    let tmp_db = TempDatabase::builder().with_opts(opts).build();
    let conn = tmp_db.connect_limbo();

    conn.execute("PRAGMA auto_vacuum = 1")?;
    conn.execute("CREATE TABLE t(x)")?;
    conn.execute("INSERT INTO t VALUES (1), (2), (3)")?;

    assert_eq!(scalar_i64(&conn, "PRAGMA auto_vacuum"), 1);
    // Page 2 is the first pointer-map page, so the table root lands on page 3.
    assert_eq!(
        scalar_i64(&conn, "SELECT rootpage FROM sqlite_schema WHERE name = 't'"),
        3
    );
    assert_eq!(run_integrity_check(&conn), "ok");

    let reopened = TempDatabase::new_with_existent_with_opts(&tmp_db.path, opts);
    let reopened_conn = reopened.connect_limbo();
    assert_eq!(scalar_i64(&reopened_conn, "PRAGMA auto_vacuum"), 1);
    Ok(())
}

/// On a fresh database, `PRAGMA auto_vacuum` runs without a transaction, so it
/// must not leave page 1 dirty. A dirty page 1 made the rollback of the next
/// read that was dropped before it finished panic, which kept the statement
/// counted as active and blocked every later checkpoint on the connection.
#[test]
fn test_auto_vacuum_pragma_on_fresh_database_leaves_no_dirty_page() -> anyhow::Result<()> {
    for (pragma_value, expected_mode) in [("full", 1), ("incremental", 2)] {
        let opts = DatabaseOpts::new().with_autovacuum(true);
        let tmp_db = TempDatabase::builder().with_opts(opts).build();
        let conn = tmp_db.connect_limbo();

        conn.execute(format!("PRAGMA auto_vacuum = {pragma_value}"))?;

        let mut stmt = conn.prepare("PRAGMA page_count")?;
        loop {
            match stmt.step()? {
                StepResult::Row => break,
                StepResult::IO => stmt._io().step()?,
                other => panic!("unexpected step result for PRAGMA page_count: {other:?}"),
            }
        }
        drop(stmt);

        let rows: Vec<(i64, i64, i64)> = conn.exec_rows("PRAGMA wal_checkpoint(TRUNCATE)");
        assert_eq!(rows, vec![(0, 0, 0)], "auto_vacuum = {pragma_value}");

        // Writing page 1 stores the header that the pragma set up.
        conn.execute("PRAGMA user_version = 1")?;
        drop(conn);
        let reopened = TempDatabase::new_with_existent_with_opts(&tmp_db.path, opts);
        let reopened_conn = reopened.connect_limbo();
        assert_eq!(
            scalar_i64(&reopened_conn, "PRAGMA auto_vacuum"),
            expected_mode,
            "auto_vacuum = {pragma_value}"
        );
    }
    Ok(())
}

/// SQLite fixes the auto-vacuum mode as soon as page 1 exists, even when the
/// database has no tables yet. `PRAGMA user_version` writes page 1, so a
/// later `PRAGMA auto_vacuum=1` must be silently ignored, just like it is
/// once a table exists. The emptiness check used to look at the schema and
/// the page count instead, and treated a one-page database as still empty.
#[test]
fn test_auto_vacuum_pragma_ignored_once_page_one_exists() -> anyhow::Result<()> {
    let opts = DatabaseOpts::new().with_autovacuum(true);
    let tmp_db = TempDatabase::builder().with_opts(opts).build();
    let conn = tmp_db.connect_limbo();

    conn.execute("PRAGMA user_version = 5")?;
    conn.execute("PRAGMA auto_vacuum = 1")?;
    conn.execute("CREATE TABLE t(x)")?;

    assert_eq!(scalar_i64(&conn, "PRAGMA auto_vacuum"), 0);
    // No pointer-map page was reserved, so the table root is page 2.
    assert_eq!(
        scalar_i64(&conn, "SELECT rootpage FROM sqlite_schema WHERE name = 't'"),
        2
    );
    assert_eq!(run_integrity_check(&conn), "ok");

    // SQLite agrees: the same statements leave auto-vacuum off.
    let sqlite_conn = SqliteConnection::open_in_memory()?;
    sqlite_conn
        .execute_batch("PRAGMA user_version = 5; PRAGMA auto_vacuum = 1; CREATE TABLE t(x);")?;
    assert_eq!(sqlite_scalar_i64(&sqlite_conn, "PRAGMA auto_vacuum"), 0);
    assert_eq!(
        sqlite_scalar_i64(
            &sqlite_conn,
            "SELECT rootpage FROM sqlite_schema WHERE name = 't'"
        ),
        2
    );
    Ok(())
}

#[test]
fn test_auto_vacuum_pragma_on_attached_database_leaves_main_unchanged() -> anyhow::Result<()> {
    let opts = DatabaseOpts::new().with_autovacuum(true).with_attach(true);
    let tmp_db = TempDatabase::builder().with_opts(opts).build();
    let conn = tmp_db.connect_limbo();

    conn.execute("ATTACH ':memory:' AS aux")?;
    conn.execute("PRAGMA aux.auto_vacuum = full")?;
    conn.execute("CREATE TABLE aux.a(x)")?;
    conn.execute("CREATE TABLE main.m(x)")?;

    assert_eq!(scalar_i64(&conn, "PRAGMA aux.auto_vacuum"), 1);
    assert_eq!(scalar_i64(&conn, "PRAGMA main.auto_vacuum"), 0);
    Ok(())
}

#[test]
fn test_auto_vacuum_pragma_on_temp_database_leaves_main_unchanged() -> anyhow::Result<()> {
    let opts = DatabaseOpts::new().with_autovacuum(true);
    let tmp_db = TempDatabase::builder().with_opts(opts).build();
    let conn = tmp_db.connect_limbo();

    conn.execute("PRAGMA temp.auto_vacuum = full")?;
    conn.execute("CREATE TEMP TABLE t(x)")?;

    assert_eq!(scalar_i64(&conn, "PRAGMA temp.auto_vacuum"), 1);
    assert_eq!(scalar_i64(&conn, "PRAGMA main.auto_vacuum"), 0);
    Ok(())
}

/// A connection opened while the file is empty must use the auto-vacuum mode
/// that another connection sets later. With a stale NONE, the second
/// connection put table pages on the second pointer-map page, and the next
/// root page written to the pointer map overwrote part of one of them. The
/// page checksums of `--all-features` reserve bytes at the end of each page,
/// which moves the pointer-map pages, as in SQLite.
#[test]
fn test_auto_vacuum_mode_set_by_another_connection_applies_to_inserts() -> anyhow::Result<()> {
    let opts = DatabaseOpts::new().with_autovacuum(true);
    let tmp_db = TempDatabase::builder().with_opts(opts).build();
    let first = tmp_db.connect_limbo();
    let second = tmp_db.connect_limbo();

    first.execute("PRAGMA auto_vacuum = FULL")?;
    first.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")?;
    assert_eq!(scalar_i64(&first, "PRAGMA auto_vacuum"), 1);
    assert_eq!(scalar_i64(&second, "PRAGMA auto_vacuum"), 1);

    second.execute("INSERT INTO t(v) SELECT randomblob(3000) FROM generate_series(1, 900)")?;
    second.execute("CREATE TABLE u(x)")?;
    drop(first);
    drop(second);

    let ptrmap_errors = sqlite_ptrmap_errors(&tmp_db.path)?;
    assert!(ptrmap_errors.is_empty(), "{ptrmap_errors:?}");
    Ok(())
}

/// An INCREMENTAL database also has pointer-map pages, so growing the file
/// must skip them as in FULL mode. Turso cannot create tables in INCREMENTAL
/// mode yet, so SQLite creates the file.
#[test]
fn test_auto_vacuum_incremental_inserts_skip_pointer_map_pages() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let path = dir.path().join("incremental.db");
    {
        let sqlite_conn = SqliteConnection::open(&path)?;
        sqlite_conn.execute_batch(
            "PRAGMA auto_vacuum = INCREMENTAL; CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB);",
        )?;
    }
    let opts = DatabaseOpts::new().with_autovacuum(true);
    let tmp_db = TempDatabase::new_with_existent_with_opts(&path, opts);
    let conn = tmp_db.connect_limbo();
    assert_eq!(scalar_i64(&conn, "PRAGMA auto_vacuum"), 2);
    conn.execute("INSERT INTO t(v) SELECT randomblob(3000) FROM generate_series(1, 900)")?;
    drop(conn);

    let ptrmap_errors = sqlite_ptrmap_errors(&path)?;
    assert!(ptrmap_errors.is_empty(), "{ptrmap_errors:?}");
    Ok(())
}

/// Runs SQLite's integrity_check on `path` and returns the errors of a b-tree
/// page on a pointer-map page. SQLite also reports missing pointer-map entries
/// for non-root pages, which Turso does not write yet, so those are left out.
fn sqlite_ptrmap_errors(path: &Path) -> anyhow::Result<Vec<String>> {
    let sqlite_conn = SqliteConnection::open(path)?;
    let mut stmt = sqlite_conn.prepare("PRAGMA integrity_check(100000)")?;
    let errors = stmt
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(errors
        .iter()
        .flat_map(|e| e.lines())
        .map(str::to_string)
        .filter(|e| e.contains("Bad ptr map entry") || e.contains("pointer map referenced"))
        .collect())
}

/// VACUUM and integrity_check on a connection opened while the file was empty
/// must use the auto-vacuum mode that another connection set later.
#[test]
fn test_auto_vacuum_mode_set_by_another_connection_applies_to_vacuum() -> anyhow::Result<()> {
    let opts = DatabaseOpts::new().with_autovacuum(true);

    let tmp_db = TempDatabase::builder().with_opts(opts).build();
    let first = tmp_db.connect_limbo();
    let second = tmp_db.connect_limbo();
    first.execute("PRAGMA auto_vacuum = FULL")?;
    first.execute("CREATE TABLE t(x)")?;
    first.execute("INSERT INTO t VALUES (1), (2), (3)")?;
    // Page 2 is a pointer-map page, which no b-tree uses.
    assert_eq!(run_integrity_check(&second), "ok");
    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuum-into-autovacuum.db");
    second.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;
    let dest_db = TempDatabase::new_with_existent_with_opts(&dest_path, opts);
    assert_eq!(
        scalar_i64(&dest_db.connect_limbo(), "PRAGMA auto_vacuum"),
        1
    );
    second.execute("VACUUM")?;
    let third = tmp_db.connect_limbo();
    assert_eq!(scalar_i64(&third, "PRAGMA auto_vacuum"), 1);
    assert_eq!(run_integrity_check(&third), "ok");

    let tmp_db = TempDatabase::builder().with_opts(opts).build();
    let first = tmp_db.connect_limbo();
    let second = tmp_db.connect_limbo();
    first.execute("PRAGMA auto_vacuum = INCREMENTAL")?;
    // Turso cannot create tables in an incremental database, so write page 1
    // with another statement.
    first.execute("PRAGMA user_version = 1")?;
    let err = second.execute("VACUUM").unwrap_err();
    assert!(
        err.to_string()
            .contains("Incremental auto-vacuum is not supported"),
        "{err}"
    );
    let err = second
        .execute(format!(
            "VACUUM INTO '{}'",
            dest_dir.path().join("incremental.db").to_str().unwrap()
        ))
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("Incremental auto-vacuum is not supported"),
        "{err}"
    );
    assert_eq!(scalar_i64(&first, "PRAGMA auto_vacuum"), 2);
    Ok(())
}

fn assert_plain_vacuum_preserves_autovacuum_mode(
    pragma_value: &str,
    expected_mode: i64,
) -> anyhow::Result<()> {
    let opts = DatabaseOpts::new()
        .with_encryption(true)
        .with_autovacuum(true);
    let (_temp_dir, tmp_db) = open_sqlite_autovacuum_db(pragma_value, opts)?;
    let conn = tmp_db.connect_limbo();

    assert_eq!(scalar_i64(&conn, "PRAGMA auto_vacuum"), expected_mode);

    checkpoint_if_mvcc(&tmp_db, &conn)?;
    let before_hash = compute_plain_vacuum_dbhash(&tmp_db);
    conn.execute("VACUUM")?;

    assert_eq!(scalar_i64(&conn, "PRAGMA auto_vacuum"), expected_mode);
    assert_eq!(scalar_i64(&conn, "SELECT COUNT(*) FROM t"), 120);
    assert_plain_vacuum_integrity_and_hash(&tmp_db, &conn, &before_hash);
    assert_plain_vacuum_folded_into_db_file(&tmp_db, &conn);

    let reopened = TempDatabase::new_with_existent_with_opts(&tmp_db.path, opts);
    let reopened_conn = reopened.connect_limbo();
    assert_eq!(
        scalar_i64(&reopened_conn, "PRAGMA auto_vacuum"),
        expected_mode
    );
    assert_eq!(run_integrity_check(&reopened_conn), "ok");

    Ok(())
}

fn assert_vacuum_into_preserves_autovacuum_mode(
    pragma_value: &str,
    expected_mode: i64,
) -> anyhow::Result<()> {
    let opts = DatabaseOpts::new()
        .with_encryption(true)
        .with_autovacuum(true);
    let (_temp_dir, tmp_db) = open_sqlite_autovacuum_db(pragma_value, opts)?;
    let conn = tmp_db.connect_limbo();

    assert_eq!(scalar_i64(&conn, "PRAGMA auto_vacuum"), expected_mode);

    let hash_opts = turso_dbhash::DbHashOptions {
        table_filter: Some("t".to_string()),
        without_schema: true,
        ..Default::default()
    };
    let source_hash = compute_dbhash_with_options_and_database_opts(&tmp_db, &hash_opts, opts);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuum-into-autovacuum.db");
    conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;

    let dest_db = TempDatabase::new_with_existent_with_opts(&dest_path, opts);
    let dest_conn = dest_db.connect_limbo();
    assert_eq!(run_integrity_check(&dest_conn), "ok");
    assert_eq!(scalar_i64(&dest_conn, "PRAGMA auto_vacuum"), expected_mode);
    assert_eq!(scalar_i64(&dest_conn, "SELECT COUNT(*) FROM t"), 120);
    assert_eq!(
        compute_dbhash_with_options_and_database_opts(&dest_db, &hash_opts, opts).hash,
        source_hash.hash,
        "VACUUM INTO should preserve logical table content for auto-vacuum databases"
    );

    let reopened = TempDatabase::new_with_existent_with_opts(&dest_path, opts);
    let reopened_conn = reopened.connect_limbo();
    assert_eq!(
        scalar_i64(&reopened_conn, "PRAGMA auto_vacuum"),
        expected_mode
    );
    assert_eq!(run_integrity_check(&reopened_conn), "ok");

    Ok(())
}

fn open_sqlite_autovacuum_db(
    pragma_value: &str,
    opts: DatabaseOpts,
) -> anyhow::Result<(TempDir, TempDatabase)> {
    let temp_dir = TempDir::new()?;
    let db_path = temp_dir.path().join("autovacuum.db");
    let sqlite_conn = SqliteConnection::open(&db_path)?;
    sqlite_conn.pragma_update(None, "page_size", 1024)?;
    sqlite_conn.pragma_update(None, "auto_vacuum", pragma_value)?;
    sqlite_conn.execute_batch("VACUUM")?;
    sqlite_conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, payload TEXT)", ())?;
    sqlite_conn.execute("CREATE INDEX idx_t_payload ON t(payload)", ())?;
    for i in 0..160 {
        sqlite_conn.execute(
            "INSERT INTO t VALUES(?1, ?2)",
            rusqlite::params![i, "autovacuum-payload-".repeat(20)],
        )?;
    }
    sqlite_conn.execute("DELETE FROM t WHERE id % 4 = 0", ())?;
    drop(sqlite_conn);

    let tmp_db = TempDatabase::new_with_existent_with_opts(&db_path, opts);
    Ok((temp_dir, tmp_db))
}

fn populate_until_page_count(
    conn: &Arc<Connection>,
    target_pages: i64,
    payload_len: usize,
) -> anyhow::Result<i64> {
    let payload = "x".repeat(payload_len);
    let mut next_id = 0_i64;

    loop {
        let page_count = scalar_i64(conn, "PRAGMA page_count");
        if page_count == target_pages {
            return Ok(next_id);
        }
        assert!(
            page_count < target_pages,
            "page_count skipped target {target_pages}; current={page_count}, rows={next_id}"
        );
        conn.execute(format!(
            "INSERT INTO t VALUES({next_id}, '{}')",
            escape_sqlite_string_literal(&payload)
        ))?;
        next_id += 1;
        assert!(
            next_id < target_pages * 20 + 100,
            "could not reach page_count {target_pages}"
        );
    }
}

/// `BEGIN DEFERRED` starts no read transaction, so `VACUUM INTO` used to copy what the
/// connection had cached from its last transaction and miss rows that another connection
/// committed after that.
#[turso_macros::test(mvcc, init_sql = "CREATE TABLE t (a INTEGER);")]
fn test_vacuum_into_copies_rows_committed_by_another_connection(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn1 = tmp_db.connect_limbo();
    conn1.execute("INSERT INTO t VALUES (1)")?;
    // Reading warms the page cache of this connection.
    let cached: Vec<(i64,)> = conn1.exec_rows("SELECT a FROM t");
    assert_eq!(cached, vec![(1,)]);

    let conn2 = tmp_db.connect_limbo();
    conn2.execute("INSERT INTO t VALUES (2)")?;

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("copy.db");
    conn1.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;

    let dest_db = TempDatabase::new_with_existent_with_opts(&dest_path, tmp_db.db_opts);
    let dest_conn = dest_db.connect_limbo();
    assert_eq!(run_integrity_check(&dest_conn), "ok");
    let copied: Vec<(i64,)> = dest_conn.exec_rows("SELECT a FROM t ORDER BY a");
    assert_eq!(copied, vec![(1,), (2,)]);
    Ok(())
}

/// A schema change that another connection committed made the first run of `VACUUM INTO`
/// fail with "output file already exists", and left a file behind.
#[turso_macros::test(mvcc, init_sql = "CREATE TABLE t (a INTEGER);")]
fn test_vacuum_into_copies_table_created_by_another_connection(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn1 = tmp_db.connect_limbo();
    conn1.execute("INSERT INTO t VALUES (1)")?;
    let cached: Vec<(i64,)> = conn1.exec_rows("SELECT a FROM t");
    assert_eq!(cached, vec![(1,)]);

    let conn2 = tmp_db.connect_limbo();
    conn2.execute("CREATE TABLE u (b INTEGER)")?;
    conn2.execute("INSERT INTO u VALUES (7)")?;

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("copy.db");
    conn1.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;

    let dest_db = TempDatabase::new_with_existent_with_opts(&dest_path, tmp_db.db_opts);
    let dest_conn = dest_db.connect_limbo();
    assert_eq!(run_integrity_check(&dest_conn), "ok");
    let u_rows: Vec<(i64,)> = dest_conn.exec_rows("SELECT b FROM u");
    assert_eq!(u_rows, vec![(7,)]);
    let t_rows: Vec<(i64,)> = dest_conn.exec_rows("SELECT a FROM t");
    assert_eq!(t_rows, vec![(1,)]);
    Ok(())
}

#[test]
fn test_vacuum_into_copies_one_snapshot_wal() {
    check_vacuum_into_copies_one_snapshot("wal", false);
}

#[test]
fn test_vacuum_into_copies_one_snapshot_wal_attached() {
    check_vacuum_into_copies_one_snapshot("wal", true);
}

#[test]
fn test_vacuum_into_copies_one_snapshot_mvcc() {
    check_vacuum_into_copies_one_snapshot("mvcc", false);
}

#[test]
fn test_vacuum_into_copies_one_snapshot_mvcc_attached() {
    check_vacuum_into_copies_one_snapshot("mvcc", true);
}

/// Runs `VACUUM INTO` again and again. Each run commits from another connection one VM
/// step later than the run before, until the commit comes after the end of the copy.
fn check_vacuum_into_copies_one_snapshot(journal_mode: &str, attached: bool) {
    let mut step = 1;
    while let Some(copy) = vacuum_into_with_commit_at_step(journal_mode, attached, step) {
        assert!(
            copy == [2, 2, 2] || copy == [3, 3, 3],
            "commit at step {step}: [rows, total, user_version] of the copy is {copy:?}"
        );
        step += 1;
    }
    assert!(step > 10, "the commit must land inside VACUUM INTO");
}

/// Commits from another connection when `VACUUM INTO` is at VM step `step`. The commit
/// changes the row count of `t`, `meta.total` and `user_version` from 2 to 3. Returns the
/// three values in the copy, or `None` if `VACUUM INTO` has fewer steps.
fn vacuum_into_with_commit_at_step(
    journal_mode: &str,
    attached: bool,
    step: usize,
) -> Option<[i64; 3]> {
    let dir = TempDir::new().unwrap();
    let opts = DatabaseOpts::new().with_attach(true);
    let set_journal_mode = format!("PRAGMA journal_mode = '{journal_mode}'");

    let source_path = dir.path().join("source.db");
    let source_db = TempDatabase::new_with_existent_with_opts(&source_path, opts);
    let writer = source_db.connect_limbo();
    let _: Vec<(String,)> = writer.exec_rows(&set_journal_mode);
    for sql in [
        "CREATE TABLE t (a INTEGER)",
        "CREATE TABLE meta (total INTEGER)",
        "INSERT INTO t VALUES (1), (2)",
        "INSERT INTO meta VALUES (2)",
        "PRAGMA user_version = 2",
    ] {
        writer.execute(sql).unwrap();
    }

    let main_db = TempDatabase::new_with_existent_with_opts(&dir.path().join("main.db"), opts);
    let (conn, schema) = if attached {
        let conn = main_db.connect_limbo();
        let _: Vec<(String,)> = conn.exec_rows(&set_journal_mode);
        conn.execute(format!("ATTACH '{}' AS aux", source_path.display()))
            .unwrap();
        (conn, "aux")
    } else {
        (source_db.connect_limbo(), "main")
    };
    // Reading t, but not meta, leaves only the page of t in the cache of this connection.
    let rows: Vec<(i64,)> = conn.exec_rows(&format!("SELECT a FROM {schema}.t"));
    assert_eq!(rows.len(), 2);

    let steps = Arc::new(AtomicUsize::new(0));
    let steps_in_handler = steps.clone();
    conn.set_progress_handler(
        1,
        Some(Box::new(move || {
            if steps_in_handler.fetch_add(1, StdOrdering::SeqCst) + 1 == step {
                for sql in [
                    "BEGIN",
                    "INSERT INTO t VALUES (3)",
                    "UPDATE meta SET total = 3",
                    "PRAGMA user_version = 3",
                    "COMMIT",
                ] {
                    writer.execute(sql).unwrap();
                }
            }
            false
        })),
    );
    let dest_path = dir.path().join("copy.db");
    conn.execute(format!("VACUUM {schema} INTO '{}'", dest_path.display()))
        .unwrap();
    conn.set_progress_handler(0, None);
    if steps.load(StdOrdering::SeqCst) < step {
        return None;
    }

    let dest_db = TempDatabase::new_with_existent_with_opts(&dest_path, opts);
    let dest_conn = dest_db.connect_limbo();
    Some(
        [
            "SELECT count(*) FROM t",
            "SELECT total FROM meta",
            "PRAGMA user_version",
        ]
        .map(|sql| {
            let rows: Vec<(i64,)> = dest_conn.exec_rows(sql);
            rows[0].0
        }),
    )
}

#[turso_macros::test(mvcc, init_sql = "CREATE TABLE t (a INTEGER, b TEXT, c BLOB);")]
fn test_vacuum_into_basic(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("INSERT INTO t VALUES (1, 'hello', X'DEADBEEF')")?;
    conn.execute("INSERT INTO t VALUES (2, 'world', X'CAFEBABE')")?;
    conn.execute("INSERT INTO t VALUES (3, 'test', NULL)")?;

    let source_hash = compute_dbhash(&tmp_db);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed.db");
    let dest_path_str = dest_path.to_str().unwrap();

    conn.execute(format!("VACUUM INTO '{dest_path_str}'"))?;

    let dest_db = TempDatabase::new_with_existent_with_opts(&dest_path, tmp_db.db_opts);
    let dest_conn = dest_db.connect_limbo();

    let integrity_result = run_integrity_check(&dest_conn);
    assert_eq!(
        integrity_result, "ok",
        "Destination database should pass integrity check"
    );

    let dest_hash = compute_dbhash(&dest_db);
    if !tmp_db.enable_mvcc {
        // MVCC meta table is removed so content wont match
        assert_eq!(
            source_hash.hash, dest_hash.hash,
            "Source and destination databases should have the same content hash"
        );
    }

    // let's verify the data anyways (to alleviate any bugs in dbhash)
    let rows: Vec<(i64, String)> = dest_conn.exec_rows("SELECT a, b FROM t ORDER BY a, b");

    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].0, 1);
    assert_eq!(rows[0].1, "hello");
    assert_eq!(rows[1].0, 2);
    assert_eq!(rows[1].1, "world");
    assert_eq!(rows[2].0, 3);
    assert_eq!(rows[2].1, "test");

    let mut stmt = dest_conn.prepare("SELECT c FROM t ORDER BY a")?;
    let blob_values = stmt.run_collect_rows()?;
    assert_that!(blob_values).is_equal_to(vec![
        row![vec![0xDE_u8, 0xAD, 0xBE, 0xEF]],
        row![vec![0xCA_u8, 0xFE, 0xBA, 0xBE]],
        row![NULL],
    ]);

    // verify destination also has zero reserved_space (the default value)
    {
        use std::fs::File;
        use std::io::{Read, Seek, SeekFrom};
        const RESERVED_SPACE_OFFSET: u64 = 20;

        let mut file = File::open(&dest_path)?;
        file.seek(SeekFrom::Start(RESERVED_SPACE_OFFSET))?;
        let mut buf = [0u8; 1];
        file.read_exact(&mut buf)?;
        assert_eq!(buf[0], 0, "Destination should have reserved_space=0");
    }

    Ok(())
}

#[turso_macros::test(mvcc, init_sql = "CREATE TABLE t (a INTEGER, path TEXT);")]
fn test_vacuum_into_path_expression(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    let dest_dir = TempDir::new()?;
    let subquery_path = dest_dir.path().join("subquery.db");
    let subquery_path_str = subquery_path.to_str().unwrap().to_string();
    let concat_prefix = dest_dir.path().join("concat");
    let concat_prefix_str = concat_prefix.to_str().unwrap();

    conn.execute(format!(
        "INSERT INTO t VALUES (42, '{}')",
        escape_sqlite_string_literal(&subquery_path_str)
    ))?;
    conn.execute("VACUUM INTO (SELECT path FROM t)")?;
    conn.execute(format!(
        "VACUUM INTO '{}' || '.db'",
        escape_sqlite_string_literal(concat_prefix_str)
    ))?;
    let parameter_path = dest_dir.path().join("parameter.db");
    let mut stmt = conn.prepare("VACUUM INTO ?")?;
    stmt.bind_at(
        1.try_into()?,
        Value::build_text(parameter_path.to_str().unwrap().to_string()),
    )?;
    stmt.run_ignore_rows()?;

    for dest_path in [
        subquery_path,
        dest_dir.path().join("concat.db"),
        parameter_path,
    ] {
        let dest_db = TempDatabase::new_with_existent_with_opts(&dest_path, tmp_db.db_opts);
        let dest_conn = dest_db.connect_limbo();
        assert_eq!(run_integrity_check(&dest_conn), "ok");
        let rows: Vec<(i64, String)> = dest_conn.exec_rows("SELECT a, path FROM t");
        assert_eq!(rows, vec![(42, subquery_path_str.clone())]);
    }

    Ok(())
}

/// Test VACUUM INTO error cases: plain VACUUM, existing non-empty and empty
/// files, within transaction, and query_only mode.
#[turso_macros::test(mvcc)]
fn test_vacuum_into_error_cases(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t (a INTEGER)")?;
    conn.execute("INSERT INTO t VALUES (1)")?;

    let dest_dir = TempDir::new()?;

    // 1. plain VACUUM should succeed; MVCC databases must checkpoint first.
    checkpoint_if_mvcc(&tmp_db, &conn)?;
    let result = conn.execute("VACUUM");
    assert!(result.is_ok(), "Plain VACUUM should succeed");

    // 2. VACUUM INTO existing file should fail
    let existing_path = dest_dir.path().join("existing.db");
    std::fs::write(&existing_path, b"existing content")?;
    let result = conn.execute(format!("VACUUM INTO '{}'", existing_path.to_str().unwrap()));
    assert!(result.is_err(), "VACUUM INTO existing file should fail");
    let err_msg = result.unwrap_err().to_string();
    assert!(
        err_msg.contains("already exists") || err_msg.contains("output file"),
        "Error should mention file exists, got: {err_msg}"
    );

    // 2b. VACUUM INTO an existing empty file should succeed
    let empty_path = dest_dir.path().join("empty.db");
    std::fs::write(&empty_path, b"")?;
    conn.execute(format!("VACUUM INTO '{}'", empty_path.to_str().unwrap()))?;
    let (_dest_db, dest_conn) = connect_existing_with_opts(&empty_path, tmp_db.db_opts);
    let rows: Vec<(i64,)> = dest_conn.exec_rows("SELECT a FROM t");
    assert_eq!(rows, vec![(1,)]);

    // 3. VACUUM INTO within transaction should fail
    conn.execute("BEGIN")?;
    conn.execute("INSERT INTO t VALUES (2)")?;
    let txn_path = dest_dir.path().join("txn.db");
    let result = conn.execute(format!("VACUUM INTO '{}'", txn_path.to_str().unwrap()));
    assert!(
        result.is_err(),
        "VACUUM INTO within transaction should fail"
    );
    let err_msg = result.unwrap_err().to_string();
    assert!(
        err_msg.contains("transaction") || err_msg.contains("VACUUM"),
        "Error should mention transaction, got: {err_msg}"
    );
    assert!(!txn_path.exists(), "File should not be created on failure");

    // rollback and verify original data intact
    conn.execute("ROLLBACK")?;
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT a FROM t");
    assert_eq!(rows, vec![(1,)]);

    // 4. VACUUM / VACUUM INTO should fail in query_only mode with a
    // VACUUM-specific error message.
    conn.set_query_only(true);
    let query_only_path = dest_dir.path().join("query-only.db");
    let escaped_query_only_path = escape_sqlite_string_literal(query_only_path.to_str().unwrap());
    let result = conn.execute(format!("VACUUM INTO '{escaped_query_only_path}'"));
    assert!(
        result.is_err(),
        "VACUUM INTO should fail in query_only mode"
    );
    let err_msg = result.unwrap_err().to_string();
    assert!(
        err_msg.contains("VACUUM") && err_msg.contains("query_only"),
        "Error should mention VACUUM and query_only, got: {err_msg}"
    );
    assert!(
        !query_only_path.exists(),
        "File should not be created in query_only mode"
    );
    conn.set_query_only(false);

    Ok(())
}

#[test]
fn test_vacuum_into_open_empty_destination_accepts_pending_page_size() -> anyhow::Result<()> {
    let tmp_db = TempDatabase::builder()
        .with_opts(DatabaseOpts::new().with_attach(true))
        .build();
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, value TEXT)")?;
    conn.execute("INSERT INTO t VALUES (1, 'copied')")?;

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("open-empty.db");
    let escaped_dest_path = escape_sqlite_string_literal(dest_path.to_str().unwrap());
    conn.execute(format!(
        "ATTACH DATABASE '{escaped_dest_path}' AS vacuum_target"
    ))?;
    assert_eq!(std::fs::metadata(&dest_path)?.len(), 0);

    conn.execute("PRAGMA page_size = 8192")?;
    conn.execute(format!("VACUUM INTO '{escaped_dest_path}'"))?;

    let page_size: Vec<(i64,)> = conn.exec_rows("PRAGMA vacuum_target.page_size");
    assert_eq!(page_size, vec![(8192,)]);
    let rows: Vec<(i64, String)> =
        conn.exec_rows("SELECT id, value FROM vacuum_target.t ORDER BY id");
    assert_eq!(rows, vec![(1, "copied".to_string())]);
    Ok(())
}

/// Active-statement accounting matrix for VACUUM INTO:
///
/// - active other statement, no reprepare -> reject
/// - active other statement, with reprepare -> still reject
/// Active-statement accounting for VACUUM INTO:
///
/// - active other statement, no reprepare -> reject
/// - active other statement, with reprepare -> still reject
///
/// SQLite-compatible behavior: VACUUM INTO must reject if another statement is
/// still active on the same connection.
#[turso_macros::test(mvcc, init_sql = "CREATE TABLE t (a INTEGER);")]
fn test_vacuum_into_rejects_active_select_on_same_connection(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("INSERT INTO t VALUES (1), (2), (3)")?;

    let mut select_stmt = conn.prepare("SELECT a FROM t ORDER BY a")?;
    assert!(
        matches!(select_stmt.step()?, StepResult::Row),
        "SELECT should remain active after yielding its first row"
    );
    assert_eq!(
        select_stmt.row().unwrap().get_values().next(),
        Some(&Value::from_i64(1))
    );

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("active-select-vacuum-into.db");

    let err = conn
        .execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))
        .expect_err("VACUUM INTO should reject same-connection active statements");
    let err_msg = err.to_string();
    assert!(
        err_msg.contains("SQL statements in progress"),
        "error should mention active statements, got: {err_msg}"
    );
    assert!(
        !dest_path.exists(),
        "destination file should not be created on failure"
    );

    let mut seen = vec![1];
    loop {
        match select_stmt.step()? {
            StepResult::Row => {
                let row = select_stmt.row().expect("row should be present");
                match row.get_values().next() {
                    Some(v) => seen.push(v.as_int().expect("expected integer row value")),
                    other => panic!("unexpected row value after VACUUM INTO: {other:?}"),
                }
            }
            StepResult::Done => break,
            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                select_stmt.get_pager().io.step()?
            }
            StepResult::Busy => anyhow::bail!("unexpected Busy while draining SELECT"),
            StepResult::Interrupt => anyhow::bail!("unexpected Interrupt while draining SELECT"),
        }
    }

    assert_eq!(seen, vec![1, 2, 3]);
    Ok(())
}

/// Reprepared active root statements must remain counted so VACUUM INTO still
/// rejects them as "SQL statements in progress".
#[turso_macros::test(mvcc, init_sql = "CREATE TABLE t (a INTEGER);")]
fn test_vacuum_into_rejects_reprepared_active_select_on_same_connection(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("INSERT INTO t VALUES (1), (2), (3)")?;

    let mut select_stmt = conn.prepare("SELECT a FROM t ORDER BY a")?;
    conn.execute("PRAGMA foreign_keys = ON")?;

    assert!(
        matches!(select_stmt.step()?, StepResult::Row),
        "SELECT should remain active after reprepare and first row"
    );
    assert_eq!(
        select_stmt.row().unwrap().get_values().next(),
        Some(&Value::from_i64(1))
    );

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir
        .path()
        .join("reprepared-active-select-vacuum-into.db");

    let err = conn
        .execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))
        .expect_err("VACUUM INTO should reject re-prepared active statements");
    let err_msg = err.to_string();
    assert!(
        err_msg.contains("SQL statements in progress"),
        "error should mention active statements, got: {err_msg}"
    );
    assert!(
        !dest_path.exists(),
        "destination file should not be created on failure"
    );

    let mut seen = vec![1];
    loop {
        match select_stmt.step()? {
            StepResult::Row => {
                let row = select_stmt.row().expect("row should be present");
                match row.get_values().next() {
                    Some(v) => seen.push(v.as_int().expect("expected integer row value")),
                    other => panic!("unexpected row value after VACUUM INTO: {other:?}"),
                }
            }
            StepResult::Done => break,
            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                select_stmt.get_pager().io.step()?
            }
            StepResult::Busy => anyhow::bail!("unexpected Busy while draining SELECT"),
            StepResult::Interrupt => anyhow::bail!("unexpected Interrupt while draining SELECT"),
        }
    }

    assert_eq!(seen, vec![1, 2, 3]);
    Ok(())
}

/// Statement overlap: a live SELECT on one connection can continue after a
/// same-connection write, and it keeps reading its original snapshot.
#[turso_macros::test(mvcc, init_sql = "CREATE TABLE t (a INTEGER);")]
fn test_same_connection_select_then_write_then_continue_select(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("INSERT INTO t VALUES (1), (2), (3)")?;

    let mut select_stmt = conn.prepare("SELECT a FROM t ORDER BY a")?;
    assert!(
        matches!(select_stmt.step()?, StepResult::Row),
        "SELECT should remain active after yielding its first row"
    );
    assert_eq!(
        select_stmt.row().unwrap().get_values().next(),
        Some(&Value::from_i64(1))
    );

    conn.execute("INSERT INTO t VALUES (4)")?;

    let mut seen = vec![1];
    loop {
        match select_stmt.step()? {
            StepResult::Row => {
                let row = select_stmt.row().expect("row should be present");
                match row.get_values().next() {
                    Some(v) => seen.push(v.as_int().expect("expected integer row value")),
                    other => panic!("unexpected row value after INSERT: {other:?}"),
                }
            }
            StepResult::Done => break,
            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                select_stmt.get_pager().io.step()?
            }
            StepResult::Busy => anyhow::bail!("unexpected Busy while draining SELECT"),
            StepResult::Interrupt => anyhow::bail!("unexpected Interrupt while draining SELECT"),
        }
    }

    assert_eq!(
        seen,
        vec![1, 2, 3],
        "active SELECT should continue reading its original snapshot"
    );

    let fresh_rows: Vec<(i64,)> = conn.exec_rows("SELECT a FROM t ORDER BY a");
    assert_eq!(fresh_rows, vec![(1,), (2,), (3,), (4,)]);
    Ok(())
}

#[turso_macros::test(mvcc)]
fn test_vacuum_into_multiple_tables(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t1 (a INTEGER)")?;
    conn.execute("CREATE TABLE t2 (b TEXT)")?;
    conn.execute("INSERT INTO t1 VALUES (1), (2), (3)")?;
    conn.execute("INSERT INTO t2 VALUES ('foo'), ('bar')")?;

    let source_hash = compute_dbhash(&tmp_db);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed.db");
    let dest_path_str = dest_path.to_str().unwrap();

    conn.execute(format!("VACUUM INTO '{dest_path_str}'"))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();

    let integrity_result = run_integrity_check(&dest_conn);
    assert_eq!(
        integrity_result, "ok",
        "Destination database should pass integrity check"
    );
    let dest_hash = compute_dbhash(&dest_db);
    if !tmp_db.enable_mvcc {
        assert_eq!(
            source_hash.hash, dest_hash.hash,
            "Source and destination databases should have the same content hash"
        );
    }

    let rows_t1: Vec<(i64,)> = dest_conn.exec_rows("SELECT a FROM t1 ORDER BY a");
    assert_eq!(rows_t1, vec![(1,), (2,), (3,)]);
    let rows_t2: Vec<(String,)> = dest_conn.exec_rows("SELECT b FROM t2 ORDER BY b");
    assert_eq!(rows_t2, vec![("bar".to_string(),), ("foo".to_string(),)]);
    Ok(())
}

#[turso_macros::test(mvcc, init_sql = "CREATE TABLE t (a INTEGER);")]
fn test_vacuum_into_with_index(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE INDEX idx_t_a ON t (a)")?;
    conn.execute("INSERT INTO t VALUES (1), (2), (3)")?;

    let source_hash = compute_dbhash(&tmp_db);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed.db");
    let dest_path_str = dest_path.to_str().unwrap();

    conn.execute(format!("VACUUM INTO '{dest_path_str}'"))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();

    let integrity_result = run_integrity_check(&dest_conn);
    assert_eq!(
        integrity_result, "ok",
        "Destination database with index should pass integrity check"
    );
    let dest_hash = compute_dbhash(&dest_db);
    if !tmp_db.enable_mvcc {
        assert_eq!(
            source_hash.hash, dest_hash.hash,
            "Source and destination databases should have the same content hash"
        );
    }

    // lets verify that the index exists in the schema
    let schema: Vec<(String, String)> =
        dest_conn.exec_rows("SELECT type, name FROM sqlite_schema WHERE type = 'index'");
    assert!(
        schema.iter().any(|(_, name)| name == "idx_t_a"),
        "Index should exist in vacuumed database"
    );
    let rows: Vec<(i64,)> = dest_conn.exec_rows("SELECT a FROM t ORDER BY a");
    assert_eq!(rows, vec![(1,), (2,), (3,)]);

    Ok(())
}

/// Test VACUUM INTO with views (simple and complex views with aggregations)
/// Note: Views are not yet supported with MVCC
#[turso_macros::test]
fn test_vacuum_into_with_views(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute(
        "CREATE TABLE employees (id INTEGER, name TEXT, department TEXT, salary INTEGER)",
    )?;
    conn.execute("INSERT INTO employees VALUES (1, 'Alice', 'Engineering', 100000)")?;
    conn.execute("INSERT INTO employees VALUES (2, 'Bob', 'Sales', 80000)")?;
    conn.execute("INSERT INTO employees VALUES (3, 'Charlie', 'Engineering', 120000)")?;
    conn.execute("INSERT INTO employees VALUES (4, 'Diana', 'HR', 70000)")?;

    // create multiple views: simple filter, complex filter, aggregation
    conn.execute(
        "CREATE VIEW engineering AS SELECT id, name, salary FROM employees WHERE department = 'Engineering'",
    )?;
    conn.execute(
        "CREATE VIEW high_earners AS SELECT name, salary FROM employees WHERE salary > 90000",
    )?;
    conn.execute(
        "CREATE VIEW dept_summary AS SELECT department, COUNT(*) as cnt FROM employees GROUP BY department",
    )?;

    let source_hash = compute_dbhash(&tmp_db);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed.db");
    conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();

    assert_eq!(run_integrity_check(&dest_conn), "ok");
    if !tmp_db.enable_mvcc {
        assert_eq!(source_hash.hash, compute_dbhash(&dest_db).hash);
    }

    // verify that all views exist
    let views: Vec<(String,)> =
        dest_conn.exec_rows("SELECT name FROM sqlite_schema WHERE type = 'view' ORDER BY name");
    assert_eq!(
        views,
        vec![
            ("dept_summary".to_string(),),
            ("engineering".to_string(),),
            ("high_earners".to_string(),)
        ]
    );

    // verify views query copied data correctly
    let eng: Vec<(i64, String, i64)> =
        dest_conn.exec_rows("SELECT id, name, salary FROM engineering ORDER BY id");
    assert_eq!(
        eng,
        vec![
            (1, "Alice".to_string(), 100000),
            (3, "Charlie".to_string(), 120000)
        ]
    );

    let high: Vec<(String, i64)> =
        dest_conn.exec_rows("SELECT name, salary FROM high_earners ORDER BY salary DESC");
    assert_eq!(
        high,
        vec![
            ("Charlie".to_string(), 120000),
            ("Alice".to_string(), 100000)
        ]
    );

    let summary: Vec<(String, i64)> =
        dest_conn.exec_rows("SELECT department, cnt FROM dept_summary ORDER BY department");
    assert_eq!(
        summary,
        vec![
            ("Engineering".to_string(), 2),
            ("HR".to_string(), 1),
            ("Sales".to_string(), 1)
        ]
    );

    Ok(())
}

/// Test VACUUM INTO with triggers (single and multiple).
/// Verifies that trigger definitions are preserved in the vacuumed database
/// and that data inserted by triggers during initial inserts is copied correctly.
/// Note: Triggers are not yet fully supported with MVCC
#[turso_macros::test]
fn test_vacuum_into_with_triggers(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE products (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    conn.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, product_id INTEGER)")
        .unwrap();
    conn.execute("CREATE TABLE audit_log (action TEXT, tbl TEXT, record_id INTEGER)")
        .unwrap();

    conn.execute(
        "CREATE TRIGGER log_product AFTER INSERT ON products BEGIN
            INSERT INTO audit_log VALUES ('INSERT', 'products', NEW.id);
        END",
    )
    .unwrap();
    conn.execute(
        "CREATE TRIGGER log_order AFTER INSERT ON orders BEGIN
            INSERT INTO audit_log VALUES ('INSERT', 'orders', NEW.id);
        END",
    )
    .unwrap();

    // insert data (triggers will fire)
    conn.execute("INSERT INTO products VALUES (1, 'Item A'), (2, 'Item B')")
        .unwrap();
    conn.execute("INSERT INTO orders VALUES (1, 1), (2, 2)")
        .unwrap();

    let source_hash = compute_dbhash(&tmp_db);

    let dest_dir = TempDir::new().unwrap();
    let dest_path = dest_dir.path().join("vacuumed.db");
    conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))
        .unwrap();

    let dest_opts = turso_core::DatabaseOpts::new();
    let dest_db = TempDatabase::new_with_existent_with_opts(&dest_path, dest_opts);
    let dest_conn = dest_db.connect_limbo();

    assert_eq!(run_integrity_check(&dest_conn), "ok");
    assert_eq!(source_hash.hash, compute_dbhash(&dest_db).hash);

    let triggers: Vec<(String,)> =
        dest_conn.exec_rows("SELECT name FROM sqlite_schema WHERE type = 'trigger' ORDER BY name");
    assert_eq!(
        triggers,
        vec![("log_order".to_string(),), ("log_product".to_string(),)]
    );

    // verify data copied (no duplicates from triggers firing during copy)
    let products: Vec<(i64, String)> =
        dest_conn.exec_rows("SELECT id, name FROM products ORDER BY id");
    assert_eq!(
        products,
        vec![(1, "Item A".to_string()), (2, "Item B".to_string())]
    );

    let audit: Vec<(String, String, i64)> =
        dest_conn.exec_rows("SELECT action, tbl, record_id FROM audit_log ORDER BY tbl, record_id");
    assert_eq!(
        audit,
        vec![
            ("INSERT".to_string(), "orders".to_string(), 1),
            ("INSERT".to_string(), "orders".to_string(), 2),
            ("INSERT".to_string(), "products".to_string(), 1),
            ("INSERT".to_string(), "products".to_string(), 2),
        ]
    );

    // verify triggers work for new inserts
    dest_conn
        .execute("INSERT INTO products VALUES (3, 'New')")
        .unwrap();
    dest_conn
        .execute("INSERT INTO orders VALUES (3, 3)")
        .unwrap();

    let new_audit: Vec<(String, String, i64)> = dest_conn
        .exec_rows("SELECT action, tbl, record_id FROM audit_log WHERE record_id = 3 ORDER BY tbl");
    assert_eq!(
        new_audit,
        vec![
            ("INSERT".to_string(), "orders".to_string(), 3),
            ("INSERT".to_string(), "products".to_string(), 3),
        ]
    );
}

/// Test VACUUM INTO preserves and bumps meta values like SQLite.
/// Note: Some pragmas don't work correctly with MVCC yet
#[turso_macros::test(init_sql = "CREATE TABLE t (a INTEGER);")]
fn test_vacuum_into_preserves_meta_values(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();
    conn.execute("INSERT INTO t VALUES (1)")?;
    let dest_dir = TempDir::new()?;

    // Test 1: Normal positive values
    conn.execute("PRAGMA user_version = 42")?;
    conn.execute("PRAGMA application_id = 12345")?;
    let source_schema_version: Vec<(i64,)> = conn.exec_rows("PRAGMA schema_version");

    let source_hash1 = compute_dbhash(&tmp_db);
    let dest_path1 = dest_dir.path().join("vacuumed1.db");
    conn.execute(format!("VACUUM INTO '{}'", dest_path1.to_str().unwrap()))?;

    let dest_db1 = TempDatabase::new_with_existent(&dest_path1);
    let dest_conn1 = dest_db1.connect_limbo();
    assert_eq!(run_integrity_check(&dest_conn1), "ok");
    assert_eq!(source_hash1.hash, compute_dbhash(&dest_db1).hash);

    let uv: Vec<(i64,)> = dest_conn1.exec_rows("PRAGMA user_version");
    assert_eq!(uv, vec![(42,)], "user_version should be 42");
    let aid: Vec<(i64,)> = dest_conn1.exec_rows("PRAGMA application_id");
    assert_eq!(aid, vec![(12345,)], "application_id should be 12345");
    let schema_version: Vec<(i64,)> = dest_conn1.exec_rows("PRAGMA schema_version");
    assert_eq!(
        schema_version,
        vec![(source_schema_version[0].0 + 1,)],
        "schema_version should be source schema_version + 1"
    );

    // Test 2: Boundary values (negative user_version, max application_id)
    conn.execute("PRAGMA user_version = -1")?;
    conn.execute("PRAGMA application_id = 2147483647")?; // i32::MAX

    let source_hash2 = compute_dbhash(&tmp_db);
    let dest_path2 = dest_dir.path().join("vacuumed2.db");
    conn.execute(format!("VACUUM INTO '{}'", dest_path2.to_str().unwrap()))?;

    let dest_db2 = TempDatabase::new_with_existent(&dest_path2);
    let dest_conn2 = dest_db2.connect_limbo();
    assert_eq!(run_integrity_check(&dest_conn2), "ok");
    assert_eq!(source_hash2.hash, compute_dbhash(&dest_db2).hash);

    let uv: Vec<(i64,)> = dest_conn2.exec_rows("PRAGMA user_version");
    assert_eq!(uv, vec![(-1,)], "Negative user_version should be preserved");
    let aid: Vec<(i64,)> = dest_conn2.exec_rows("PRAGMA application_id");
    assert_eq!(
        aid,
        vec![(2147483647,)],
        "Max application_id should be preserved"
    );

    Ok(())
}

#[turso_macros::test(mvcc)]
fn test_vacuum_into_preserves_page_size(_tmp_db: TempDatabase) -> anyhow::Result<()> {
    // create a new empty database and set page_size before creating tables
    let source_db = TempDatabase::new_empty();
    let conn = source_db.connect_limbo();
    // Set non-default page_size (must be done before any tables are created)
    conn.reset_page_size(turso_core::MAIN_DB_ID, 8192)?;

    conn.execute("CREATE TABLE t (a INTEGER, b TEXT)")?;
    conn.execute("INSERT INTO t VALUES (1, 'hello'), (2, 'world')")?;
    let source_page_size: Vec<(i64,)> = conn.exec_rows("PRAGMA page_size");
    assert_eq!(
        source_page_size[0].0, 8192,
        "Source database should have page_size of 8192"
    );

    let source_hash = compute_dbhash(&source_db);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed.db");
    let dest_path_str = dest_path.to_str().unwrap();

    conn.execute(format!("VACUUM INTO '{dest_path_str}'"))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();

    let dest_page_size: Vec<(i64,)> = dest_conn.exec_rows("PRAGMA page_size");
    assert_eq!(
        dest_page_size[0].0, 8192,
        "page_size should be preserved as 8192 in destination database"
    );

    assert_eq!(run_integrity_check(&dest_conn), "ok");
    assert_eq!(source_hash.hash, compute_dbhash(&dest_db).hash);

    let rows: Vec<(i64, String)> = dest_conn.exec_rows("SELECT a, b FROM t ORDER BY a, b");
    assert_eq!(
        rows,
        vec![(1, "hello".to_string()), (2, "world".to_string())]
    );
    Ok(())
}

/// PRAGMA page_size on an existing database leaves the source unchanged, but
/// VACUUM INTO writes the output with the requested page size, like SQLite.
#[turso_macros::test(mvcc, init_sql = "CREATE TABLE t (a INTEGER);")]
fn test_vacuum_into_uses_pending_page_size(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("INSERT INTO t VALUES (1), (2), (3)")?;
    let dest_dir = TempDir::new()?;

    for page_size in [1024, 8192, 65536] {
        conn.execute(format!("PRAGMA page_size = {page_size}"))?;
        let dest_path = dest_dir.path().join(format!("vacuumed_{page_size}.db"));
        conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;

        let source_page_size: Vec<(i64,)> = conn.exec_rows("PRAGMA page_size");
        assert_eq!(source_page_size, vec![(4096,)]);

        let dest_db = TempDatabase::new_with_existent(&dest_path);
        let dest_conn = dest_db.connect_limbo();
        let dest_page_size: Vec<(i64,)> = dest_conn.exec_rows("PRAGMA page_size");
        assert_eq!(dest_page_size, vec![(page_size,)]);
        assert_eq!(run_integrity_check(&dest_conn), "ok");
        let rows: Vec<(i64,)> = dest_conn.exec_rows("SELECT a FROM t ORDER BY a");
        assert_eq!(rows, vec![(1,), (2,), (3,)]);
    }

    // An invalid size replaces the earlier request, so the output keeps the source page size.
    // 4294968320 is 2^32 + 1024: SQLite reads it as 0, not as 1024. SQLite reads 8.192e3
    // from its leading digits, as 8.
    for invalid_page_size in ["1000", "4294968320", "8.192e3"] {
        conn.execute("PRAGMA page_size = 1024")?;
        conn.execute(format!("PRAGMA page_size = {invalid_page_size}"))?;
        let dest_path = dest_dir
            .path()
            .join(format!("vacuumed_{invalid_page_size}.db"));
        conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;
        let dest_db = TempDatabase::new_with_existent(&dest_path);
        let dest_page_size: Vec<(i64,)> = dest_db.connect_limbo().exec_rows("PRAGMA page_size");
        assert_eq!(dest_page_size, vec![(4096,)]);
    }
    Ok(())
}

/// Like SQLite, VACUUM INTO uses 1024 instead of a requested 512 when the source has
/// more than 32 reserved bytes, so the output keeps enough usable space per page.
#[turso_macros::test]
fn test_vacuum_into_pending_page_size_512_with_large_reserved_space(
    _tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let source_db = TempDatabase::new_empty();
    let conn = source_db.connect_limbo();
    conn.set_reserved_bytes(33)?;
    conn.execute("CREATE TABLE t (a INTEGER)")?;
    conn.execute("INSERT INTO t VALUES (1)")?;

    conn.execute("PRAGMA page_size = 512")?;
    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed.db");
    conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();
    let dest_page_size: Vec<(i64,)> = dest_conn.exec_rows("PRAGMA page_size");
    assert_eq!(dest_page_size, vec![(1024,)]);
    assert_eq!(run_integrity_check(&dest_conn), "ok");
    let rows: Vec<(i64,)> = dest_conn.exec_rows("SELECT a FROM t");
    assert_eq!(rows, vec![(1,)]);
    Ok(())
}

/// Like SQLite, an in-place VACUUM of a WAL database drops the pending page size,
/// so a later VACUUM INTO keeps the source page size.
#[turso_macros::test(init_sql = "CREATE TABLE t (a INTEGER);")]
fn test_vacuum_clears_pending_page_size(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("INSERT INTO t VALUES (1)")?;
    conn.execute("PRAGMA page_size = 1024")?;
    conn.execute("VACUUM")?;

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed.db");
    conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_page_size: Vec<(i64,)> = dest_db.connect_limbo().exec_rows("PRAGMA page_size");
    assert_eq!(dest_page_size, vec![(4096,)]);
    Ok(())
}

/// Test VACUUM INTO with edge cases: empty tables with indexes, completely empty database
#[turso_macros::test(mvcc)]
fn test_vacuum_into_empty_edge_cases(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let dest_dir = TempDir::new()?;

    // Test 1: Completely empty database (no tables)
    {
        let empty_db = TempDatabase::new_empty();
        let conn = empty_db.connect_limbo();

        let schema: Vec<(String,)> =
            conn.exec_rows("SELECT name FROM sqlite_schema WHERE type = 'table'");
        assert!(schema.is_empty(), "Should have no tables");

        let dest_path = dest_dir.path().join("empty1.db");
        conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;

        let dest_db = TempDatabase::new_with_existent(&dest_path);
        let dest_conn = dest_db.connect_limbo();
        assert_eq!(run_integrity_check(&dest_conn), "ok");

        // lets verify this db is usable
        dest_conn.execute("CREATE TABLE t (a INTEGER)")?;
        dest_conn.execute("INSERT INTO t VALUES (1)")?;
        let rows: Vec<(i64,)> = dest_conn.exec_rows("SELECT a FROM t");
        assert_eq!(rows, vec![(1,)]);
    }

    // Test 2: Empty tables with indexes (schema only, no data)
    {
        let conn = tmp_db.connect_limbo();
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")?;
        conn.execute("CREATE TABLE t2 (a INTEGER, b REAL)")?;
        conn.execute("CREATE INDEX idx_t1_name ON t1 (name)")?;
        conn.execute("CREATE UNIQUE INDEX idx_t2_a ON t2 (a)")?;

        let source_hash = compute_dbhash(&tmp_db);

        let dest_path = dest_dir.path().join("empty2.db");
        conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;

        let dest_db = TempDatabase::new_with_existent(&dest_path);
        let dest_conn = dest_db.connect_limbo();

        assert_eq!(run_integrity_check(&dest_conn), "ok");
        if !tmp_db.enable_mvcc {
            assert_eq!(source_hash.hash, compute_dbhash(&dest_db).hash);
        }
        let cnt: Vec<(i64,)> = dest_conn.exec_rows("SELECT COUNT(*) FROM t1");
        assert_eq!(cnt, vec![(0,)]);

        // verify indexes exist and work
        let indexes: Vec<(String,)> = dest_conn
            .exec_rows("SELECT name FROM sqlite_schema WHERE type = 'index' ORDER BY name");
        assert_eq!(
            indexes,
            vec![("idx_t1_name".to_string(),), ("idx_t2_a".to_string(),)]
        );

        // verify unique constraint works
        dest_conn.execute("INSERT INTO t2 VALUES (1, 1.0)")?;
        let dup = dest_conn.execute("INSERT INTO t2 VALUES (1, 2.0)");
        assert!(dup.is_err(), "Unique index should prevent duplicate");
    }

    Ok(())
}

/// Test VACUUM INTO preserves hidden rowid values for ordinary rowid tables.
#[turso_macros::test(mvcc)]
fn test_vacuum_into_preserves_rowid_for_rowid_tables(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t (a TEXT)")?;
    conn.execute("INSERT INTO t(rowid, a) VALUES(5, 'x')")?;
    conn.execute("INSERT INTO t(rowid, a) VALUES(42, 'y')")?;

    let source_rows: Vec<(i64, String)> = conn.exec_rows("SELECT rowid, a FROM t ORDER BY rowid");
    assert_eq!(
        source_rows,
        vec![(5, "x".to_string()), (42, "y".to_string())]
    );

    let source_hash = compute_dbhash(&tmp_db);
    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed_rowid.db");
    conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();
    assert_eq!(run_integrity_check(&dest_conn), "ok");
    if !tmp_db.enable_mvcc {
        assert_eq!(source_hash.hash, compute_dbhash(&dest_db).hash);
    }

    let dest_rows: Vec<(i64, String)> =
        dest_conn.exec_rows("SELECT rowid, a FROM t ORDER BY rowid");
    assert_eq!(dest_rows, vec![(5, "x".to_string()), (42, "y".to_string())]);

    Ok(())
}

/// Compare VACUUM INTO rowid behavior with SQLite reference output.
/// This captures the compatibility expectation that explicit rowids are preserved.
#[turso_macros::test(mvcc)]
fn test_vacuum_into_rowid_compat_with_sqlite_reference(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t (a TEXT)")?;
    conn.execute("INSERT INTO t(rowid, a) VALUES(5, 'x')")?;
    conn.execute("INSERT INTO t(rowid, a) VALUES(42, 'y')")?;
    let hash_opts = turso_dbhash::DbHashOptions {
        table_filter: Some("t".to_string()),
        ..Default::default()
    };
    let source_hash =
        compute_dbhash_with_options_and_database_opts(&tmp_db, &hash_opts, tmp_db.db_opts);

    let dest_dir = TempDir::new()?;
    let turso_dest = dest_dir.path().join("turso_rowid_vacuum.db");
    conn.execute(format!("VACUUM INTO '{}'", turso_dest.to_str().unwrap()))?;
    let turso_dest_db = TempDatabase::new_with_existent_with_opts(&turso_dest, tmp_db.db_opts);
    let turso_dest_conn = turso_dest_db.connect_limbo();
    assert_eq!(run_integrity_check(&turso_dest_conn), "ok");
    assert_eq!(
        source_hash.hash,
        compute_dbhash_with_options_and_database_opts(&turso_dest_db, &hash_opts, tmp_db.db_opts)
            .hash
    );
    let turso_rows: Vec<(i64, String)> =
        turso_dest_conn.exec_rows("SELECT rowid, a FROM t ORDER BY rowid");

    let sqlite_src = dest_dir.path().join("sqlite_rowid_src.db");
    let sqlite_dest = dest_dir.path().join("sqlite_rowid_vacuum.db");
    let sqlite_conn = SqliteConnection::open(&sqlite_src)?;
    sqlite_conn.execute_batch(
        "CREATE TABLE t (a TEXT);
         INSERT INTO t(rowid, a) VALUES(5, 'x');
         INSERT INTO t(rowid, a) VALUES(42, 'y');",
    )?;
    let sqlite_dest_escaped = escape_sqlite_string_literal(sqlite_dest.to_str().unwrap());
    sqlite_conn.execute(&format!("VACUUM INTO '{sqlite_dest_escaped}'"), [])?;
    drop(sqlite_conn);

    let sqlite_dest_conn = SqliteConnection::open(&sqlite_dest)?;
    let mut sqlite_stmt = sqlite_dest_conn.prepare("SELECT rowid, a FROM t ORDER BY rowid")?;
    let sqlite_rows = sqlite_stmt
        .query_map([], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;

    assert_eq!(turso_rows, sqlite_rows);
    assert_eq!(
        turso_rows,
        vec![(5, "x".to_string()), (42, "y".to_string())]
    );

    Ok(())
}

/// Compare VACUUM INTO compatibility for explicit INTEGER PRIMARY KEY and indexed tables.
/// Includes normal, unique, and partial indexes to cover index-heavy table rewrites.
#[turso_macros::test(mvcc)]
fn test_vacuum_into_integer_pk_and_indexes_compat_with_sqlite(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute(
        "CREATE TABLE t_idx (id INTEGER PRIMARY KEY, a TEXT NOT NULL, b INTEGER NOT NULL)",
    )?;
    conn.execute("CREATE INDEX idx_t_idx_b ON t_idx(b)")?;
    conn.execute("CREATE UNIQUE INDEX idx_t_idx_a_unique ON t_idx(a)")?;
    conn.execute("CREATE INDEX idx_t_idx_partial ON t_idx(a) WHERE b >= 100")?;
    conn.execute("INSERT INTO t_idx(id, a, b) VALUES (10, 'alpha', 50)")?;
    conn.execute("INSERT INTO t_idx(id, a, b) VALUES (25, 'beta', 150)")?;
    conn.execute("INSERT INTO t_idx(id, a, b) VALUES (50, 'gamma', 200)")?;
    let hash_opts = turso_dbhash::DbHashOptions {
        table_filter: Some("t_idx".to_string()),
        ..Default::default()
    };
    let source_hash =
        compute_dbhash_with_options_and_database_opts(&tmp_db, &hash_opts, tmp_db.db_opts);

    let dest_dir = TempDir::new()?;
    let turso_dest = dest_dir.path().join("turso_index_vacuum.db");
    conn.execute(format!("VACUUM INTO '{}'", turso_dest.to_str().unwrap()))?;
    let turso_dest_db = TempDatabase::new_with_existent_with_opts(&turso_dest, tmp_db.db_opts);
    let turso_dest_conn = turso_dest_db.connect_limbo();
    assert_eq!(run_integrity_check(&turso_dest_conn), "ok");
    assert_eq!(
        source_hash.hash,
        compute_dbhash_with_options_and_database_opts(&turso_dest_db, &hash_opts, tmp_db.db_opts)
            .hash
    );
    let turso_rows: Vec<(i64, i64, String, i64)> =
        turso_dest_conn.exec_rows("SELECT rowid, id, a, b FROM t_idx ORDER BY id");
    let turso_index_names_rows: Vec<(String,)> = turso_dest_conn.exec_rows(
        "SELECT name FROM sqlite_schema WHERE type = 'index' AND tbl_name = 't_idx' ORDER BY name",
    );
    let turso_index_names: Vec<String> = turso_index_names_rows
        .into_iter()
        .map(|(name,)| name)
        .collect();

    let sqlite_src = dest_dir.path().join("sqlite_index_src.db");
    let sqlite_dest = dest_dir.path().join("sqlite_index_vacuum.db");
    let sqlite_conn = SqliteConnection::open(&sqlite_src)?;
    sqlite_conn.execute_batch(
        "CREATE TABLE t_idx (id INTEGER PRIMARY KEY, a TEXT NOT NULL, b INTEGER NOT NULL);
         CREATE INDEX idx_t_idx_b ON t_idx(b);
         CREATE UNIQUE INDEX idx_t_idx_a_unique ON t_idx(a);
         CREATE INDEX idx_t_idx_partial ON t_idx(a) WHERE b >= 100;
         INSERT INTO t_idx(id, a, b) VALUES (10, 'alpha', 50);
         INSERT INTO t_idx(id, a, b) VALUES (25, 'beta', 150);
         INSERT INTO t_idx(id, a, b) VALUES (50, 'gamma', 200);",
    )?;
    let sqlite_dest_escaped = escape_sqlite_string_literal(sqlite_dest.to_str().unwrap());
    sqlite_conn.execute(&format!("VACUUM INTO '{sqlite_dest_escaped}'"), [])?;
    drop(sqlite_conn);

    let sqlite_dest_conn = SqliteConnection::open(&sqlite_dest)?;
    let mut sqlite_rows_stmt =
        sqlite_dest_conn.prepare("SELECT rowid, id, a, b FROM t_idx ORDER BY id")?;
    let sqlite_rows = sqlite_rows_stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let mut sqlite_index_stmt = sqlite_dest_conn.prepare(
        "SELECT name FROM sqlite_schema WHERE type = 'index' AND tbl_name = 't_idx' ORDER BY name",
    )?;
    let sqlite_index_names = sqlite_index_stmt
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;

    assert_eq!(turso_rows, sqlite_rows);
    assert_eq!(
        turso_rows,
        vec![
            (10, 10, "alpha".to_string(), 50),
            (25, 25, "beta".to_string(), 150),
            (50, 50, "gamma".to_string(), 200),
        ]
    );
    assert_eq!(turso_index_names, sqlite_index_names);
    assert_eq!(
        turso_index_names,
        vec![
            "idx_t_idx_a_unique".to_string(),
            "idx_t_idx_b".to_string(),
            "idx_t_idx_partial".to_string(),
        ]
    );

    Ok(())
}

/// Test VACUUM INTO preserves hidden rowid values when "rowid" column name is shadowed.
#[turso_macros::test(mvcc)]
fn test_vacuum_into_preserves_rowid_when_rowid_alias_is_shadowed(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t (rowid TEXT, a TEXT)")?;
    conn.execute("INSERT INTO t(_rowid_, rowid, a) VALUES(77, 'visible', 'x')")?;

    let source_rows: Vec<(i64, String, String)> =
        conn.exec_rows("SELECT _rowid_, rowid, a FROM t ORDER BY _rowid_");
    assert_eq!(
        source_rows,
        vec![(77, "visible".to_string(), "x".to_string())]
    );
    let source_hash = compute_dbhash(&tmp_db);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed_rowid_shadowed.db");
    conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();
    assert_eq!(run_integrity_check(&dest_conn), "ok");
    if !tmp_db.enable_mvcc {
        assert_eq!(source_hash.hash, compute_dbhash(&dest_db).hash);
    }

    let dest_rows: Vec<(i64, String, String)> =
        dest_conn.exec_rows("SELECT _rowid_, rowid, a FROM t ORDER BY _rowid_");
    assert_eq!(
        dest_rows,
        vec![(77, "visible".to_string(), "x".to_string())]
    );

    Ok(())
}

/// Test VACUUM INTO succeeds when all hidden rowid aliases are shadowed by real columns.
#[turso_macros::test(mvcc)]
fn test_vacuum_into_when_all_rowid_aliases_are_shadowed(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t (rowid TEXT, _rowid_ TEXT, oid TEXT, a TEXT)")?;
    conn.execute("INSERT INTO t(rowid, _rowid_, oid, a) VALUES('r1', 'u1', 'o1', 'x')")?;
    conn.execute("INSERT INTO t(rowid, _rowid_, oid, a) VALUES('r2', 'u2', 'o2', 'y')")?;

    let source_rows: Vec<(String, String, String, String)> =
        conn.exec_rows("SELECT rowid, _rowid_, oid, a FROM t ORDER BY a");
    assert_eq!(
        source_rows,
        vec![
            (
                "r1".to_string(),
                "u1".to_string(),
                "o1".to_string(),
                "x".to_string()
            ),
            (
                "r2".to_string(),
                "u2".to_string(),
                "o2".to_string(),
                "y".to_string()
            ),
        ]
    );
    let source_hash = compute_dbhash(&tmp_db);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed_all_aliases_shadowed.db");
    conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();
    assert_eq!(run_integrity_check(&dest_conn), "ok");
    if !tmp_db.enable_mvcc {
        assert_eq!(source_hash.hash, compute_dbhash(&dest_db).hash);
    }

    let dest_rows: Vec<(String, String, String, String)> =
        dest_conn.exec_rows("SELECT rowid, _rowid_, oid, a FROM t ORDER BY a");
    assert_eq!(
        dest_rows,
        vec![
            (
                "r1".to_string(),
                "u1".to_string(),
                "o1".to_string(),
                "x".to_string()
            ),
            (
                "r2".to_string(),
                "u2".to_string(),
                "o2".to_string(),
                "y".to_string()
            ),
        ]
    );

    Ok(())
}

/// Test that a table with "sqlite_sequence" in its SQL (e.g., default value) is NOT skipped
#[turso_macros::test(mvcc)]
fn test_vacuum_into_table_with_sqlite_sequence_in_sql(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    // create a table that mentions "sqlite_sequence" in a default value
    // this should NOT be skipped during schema copy
    conn.execute(
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, content TEXT DEFAULT 'see sqlite_sequence')",
    )?;
    conn.execute("INSERT INTO notes (id) VALUES (1)")?;
    conn.execute("INSERT INTO notes (id, content) VALUES (2, 'custom')")?;

    let source_hash = compute_dbhash(&tmp_db);
    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed.db");
    let dest_path_str = dest_path.to_str().unwrap();

    conn.execute(format!("VACUUM INTO '{dest_path_str}'"))?;
    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();

    assert_eq!(run_integrity_check(&dest_conn), "ok");
    if !tmp_db.enable_mvcc {
        assert_eq!(
            source_hash.hash,
            compute_dbhash(&dest_db).hash,
            "Source and destination databases should have the same content hash"
        );
    }

    // verify the table was created and data was copied
    let rows: Vec<(i64, String)> = dest_conn.exec_rows("SELECT id, content FROM notes ORDER BY id");
    assert_eq!(
        rows,
        vec![
            (1, "see sqlite_sequence".to_string()),
            (2, "custom".to_string())
        ],
        "Table with 'sqlite_sequence' in SQL should be created and data copied"
    );
    Ok(())
}

/// Test VACUUM INTO with table names containing special characters
/// tests for: spaces, quotes, SQL keywords, unicode, numeric names, and mixed special chars
#[turso_macros::test(mvcc)]
fn test_vacuum_into_special_table_names(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    // 1. Table with spaces
    conn.execute(r#"CREATE TABLE "table with spaces" (id INTEGER, value TEXT)"#)?;
    conn.execute(r#"INSERT INTO "table with spaces" VALUES (1, 'spaces work')"#)?;

    // 2. Table with double quotes
    conn.execute(r#"CREATE TABLE "table""quote" (id INTEGER, data TEXT)"#)?;
    conn.execute(r#"INSERT INTO "table""quote" VALUES (2, 'quotes work')"#)?;

    // 3. SQL reserved keyword as table name
    conn.execute(r#"CREATE TABLE "select" (id INTEGER, val TEXT)"#)?;
    conn.execute(r#"INSERT INTO "select" VALUES (3, 'keyword works')"#)?;

    // 4. Unicode table name
    conn.execute(r#"CREATE TABLE "表格_données_🎉" (id INTEGER, val TEXT)"#)?;
    conn.execute(r#"INSERT INTO "表格_données_🎉" VALUES (4, 'unicode works')"#)?;

    // 5. Numeric table name
    conn.execute(r#"CREATE TABLE "123" (id INTEGER, val TEXT)"#)?;
    conn.execute(r#"INSERT INTO "123" VALUES (5, 'numeric works')"#)?;

    // 6. Mixed special characters (multiple quotes, spaces, SQL-injection-like)
    conn.execute(r#"CREATE TABLE "table ""with"" many; DROP TABLE--" (id INTEGER, val TEXT)"#)?;
    conn.execute(r#"INSERT INTO "table ""with"" many; DROP TABLE--" VALUES (6, 'mixed works')"#)?;

    let source_hash = compute_dbhash(&tmp_db);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed_tables.db");
    let dest_path_str = dest_path.to_str().unwrap();

    conn.execute(format!("VACUUM INTO '{dest_path_str}'"))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();

    assert_eq!(
        run_integrity_check(&dest_conn),
        "ok",
        "Destination should pass integrity check"
    );
    if !tmp_db.enable_mvcc {
        assert_eq!(
            source_hash.hash,
            compute_dbhash(&dest_db).hash,
            "Source and destination databases should have the same content hash"
        );
    }

    // verify all tables were copied correctly
    let r1: Vec<(i64, String)> = dest_conn.exec_rows(r#"SELECT * FROM "table with spaces""#);
    assert_eq!(r1, vec![(1, "spaces work".to_string())]);

    let r2: Vec<(i64, String)> = dest_conn.exec_rows(r#"SELECT * FROM "table""quote""#);
    assert_eq!(r2, vec![(2, "quotes work".to_string())]);

    let r3: Vec<(i64, String)> = dest_conn.exec_rows(r#"SELECT * FROM "select""#);
    assert_eq!(r3, vec![(3, "keyword works".to_string())]);

    let r4: Vec<(i64, String)> = dest_conn.exec_rows(r#"SELECT * FROM "表格_données_🎉""#);
    assert_eq!(r4, vec![(4, "unicode works".to_string())]);

    let r5: Vec<(i64, String)> = dest_conn.exec_rows(r#"SELECT * FROM "123""#);
    assert_eq!(r5, vec![(5, "numeric works".to_string())]);

    let r6: Vec<(i64, String)> =
        dest_conn.exec_rows(r#"SELECT * FROM "table ""with"" many; DROP TABLE--""#);
    assert_eq!(r6, vec![(6, "mixed works".to_string())]);

    Ok(())
}

/// Test VACUUM INTO preserves float precision
#[turso_macros::test(mvcc)]
fn test_vacuum_into_preserves_float_precision(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE floats (id INTEGER PRIMARY KEY, value REAL)")?;

    // Insert various floats that require high precision
    // These values are chosen to test edge cases in float representation
    let test_values: Vec<f64> = vec![
        0.1,                    // Classic binary representation issue
        0.123456789012345,      // Many decimal places
        1.0000000000000002,     // Smallest increment above 1.0
        std::f64::consts::PI,   // Pi (3.141592653589793)
        std::f64::consts::E,    // Euler's number (2.718281828459045)
        1e-10,                  // Very small number
        1e15,                   // Large number
        -0.999999999999999,     // Negative with many 9s
        123_456_789.123_456_79, // Large with decimals
        1.0,                    // Integer-like float (must stay float, not become int)
        -2.0,                   // Negative integer-like float
        0.0,                    // Zero as float
        100.0,                  // Larger integer-like float
    ];

    for (i, &val) in test_values.iter().enumerate() {
        conn.execute(format!(
            "INSERT INTO floats VALUES ({}, {:.17})",
            i + 1,
            val
        ))?;
    }

    let source_hash = compute_dbhash(&tmp_db);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed.db");
    let dest_path_str = dest_path.to_str().unwrap();

    conn.execute(format!("VACUUM INTO '{dest_path_str}'"))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();
    assert_eq!(run_integrity_check(&dest_conn), "ok");
    if !tmp_db.enable_mvcc {
        assert_eq!(
            source_hash.hash,
            compute_dbhash(&dest_db).hash,
            "Source and destination databases should have the same content hash"
        );
    }

    // verify float precision is preserved
    let rows: Vec<(i64, f64)> = dest_conn.exec_rows("SELECT id, value FROM floats ORDER BY id");
    assert_eq!(rows.len(), test_values.len());

    for (i, &expected) in test_values.iter().enumerate() {
        let actual = rows[i].1;
        assert!(
            (actual - expected).abs() < 1e-15 || actual == expected,
            "Float precision lost for value {}: expected {:.17}, got {:.17}",
            i + 1,
            expected,
            actual
        );
    }
    Ok(())
}

/// Test VACUUM INTO with column names containing special characters
/// Consolidates tests for: spaces, quotes, SQL keywords, unicode, numeric, dashes, dots,
/// mixed special chars, and indexes on special columns
#[turso_macros::test(mvcc)]
fn test_vacuum_into_special_column_names(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    // table with various special column names covering all edge cases
    conn.execute(
        r#"CREATE TABLE special_cols (
            "column with spaces" INTEGER,
            "column""with""quotes" TEXT,
            "from" INTEGER,
            "列名_données_🎉" TEXT,
            "123numeric" REAL,
            "col.with" INTEGER,
            "SELECT * FROM t; --" TEXT
        )"#,
    )?;

    // create index on column with special name
    conn.execute(r#"CREATE INDEX "idx on special" ON special_cols ("column with spaces")"#)?;
    conn.execute(r#"CREATE INDEX "idx""quoted" ON special_cols ("column""with""quotes")"#)?;

    conn.execute(
        r#"INSERT INTO special_cols VALUES (1, 'quotes', 10, 'unicode', 1.5, 100, 'injection')"#,
    )?;
    conn.execute(r#"INSERT INTO special_cols VALUES (2, 'work', 20, 'works', 2.5, 200, 'safe')"#)?;

    let source_hash = compute_dbhash(&tmp_db);
    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed_cols.db");
    let dest_path_str = dest_path.to_str().unwrap();
    conn.execute(format!("VACUUM INTO '{dest_path_str}'"))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();

    assert_eq!(
        run_integrity_check(&dest_conn),
        "ok",
        "Destination should pass integrity check"
    );
    if !tmp_db.enable_mvcc {
        assert_eq!(
            source_hash.hash,
            compute_dbhash(&dest_db).hash,
            "Source and destination databases should have the same content hash"
        );
    }

    // verify all column data was copied correctly
    let rows: Vec<(i64, String, i64, String, f64, i64, String)> = dest_conn.exec_rows(
        r#"SELECT "column with spaces", "column""with""quotes", "from", "列名_données_🎉", "123numeric", "col.with", "SELECT * FROM t; --" FROM special_cols ORDER BY "column with spaces""#,
    );
    assert_eq!(
        rows,
        vec![
            (
                1,
                "quotes".to_string(),
                10,
                "unicode".to_string(),
                1.5,
                100,
                "injection".to_string()
            ),
            (
                2,
                "work".to_string(),
                20,
                "works".to_string(),
                2.5,
                200,
                "safe".to_string()
            )
        ]
    );

    let indexes: Vec<(String,)> = dest_conn.exec_rows(
        r#"SELECT name FROM sqlite_schema WHERE type = 'index' AND name LIKE 'idx%' ORDER BY name"#,
    );
    assert_eq!(
        indexes,
        vec![
            ("idx on special".to_string(),),
            ("idx\"quoted".to_string(),)
        ]
    );

    Ok(())
}

/// Test VACUUM INTO with large blobs that trigger overflow pages
/// Each 8KiB blob exceeds the 4KiB page size, forcing overflow page usage
/// Note: page_count pragma doesn't work correctly with MVCC yet
#[turso_macros::test]
fn test_vacuum_into_large_data_multi_page(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    // Create table for large blob storage
    conn.execute("CREATE TABLE large_data (id INTEGER PRIMARY KEY, data BLOB)")?;

    // Insert 100 rows with 8KiB blobs each - larger than page_size (4096),
    // so each row requires overflow pages
    for i in 0..100 {
        conn.execute(format!(
            "INSERT INTO large_data VALUES ({i}, randomblob(8192))"
        ))?;
    }

    let source_hash = compute_dbhash(&tmp_db);
    let page_count: Vec<(i64,)> = conn.exec_rows("PRAGMA page_count");
    assert!(
        page_count[0].0 > 10,
        "Source should have multiple pages, got: {}",
        page_count[0].0
    );

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed_large.db");
    let dest_path_str = dest_path.to_str().unwrap();

    conn.execute(format!("VACUUM INTO '{dest_path_str}'"))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();

    assert_eq!(
        run_integrity_check(&dest_conn),
        "ok",
        "Large database should pass integrity check"
    );
    if !tmp_db.enable_mvcc {
        assert_eq!(
            source_hash.hash,
            compute_dbhash(&dest_db).hash,
            "Source and destination should have same content hash"
        );
    }

    // Verify row count
    let count: Vec<(i64,)> = dest_conn.exec_rows("SELECT COUNT(*) FROM large_data");
    assert_eq!(count[0].0, 100, "All 100 rows should be copied");

    // Verify blob sizes are preserved
    let sizes: Vec<(i64,)> =
        dest_conn.exec_rows("SELECT length(data) FROM large_data WHERE id IN (0, 50, 99)");
    assert_eq!(sizes.len(), 3);
    for (size,) in sizes {
        assert_eq!(size, 8192, "Blob size should be preserved");
    }

    Ok(())
}

/// VACUUM INTO must leave the main destination file self-contained, even when
/// the copied image is larger than the WAL auto-checkpoint threshold.
#[turso_macros::test]
fn test_vacuum_into_large_destination_survives_without_wal(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE large_data (id INTEGER PRIMARY KEY, data BLOB)")?;
    conn.execute(
        "INSERT INTO large_data \
         SELECT value, randomblob(4096) \
         FROM generate_series(1, 1200)",
    )?;

    let source_pages: Vec<(i64,)> = conn.exec_rows("PRAGMA page_count");
    assert!(
        source_pages[0].0 > 1000,
        "source should exceed the auto-checkpoint threshold, got {} pages",
        source_pages[0].0
    );
    let source_hash = compute_dbhash(&tmp_db);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed_large_no_wal.db");
    let dest_path_str = dest_path.to_str().unwrap();

    conn.execute(format!("VACUUM INTO '{dest_path_str}'"))?;

    let copied_dir = TempDir::new()?;
    let copied_path = copied_dir.path().join("copied.db");
    std::fs::copy(&dest_path, &copied_path)?;
    assert!(
        !copied_dir.path().join("copied.db-wal").exists(),
        "test must copy only the destination database file"
    );

    let copied_db = TempDatabase::new_with_existent(&copied_path);
    let copied_conn = copied_db.connect_limbo();

    assert_eq!(run_integrity_check(&copied_conn), "ok");
    assert_eq!(source_hash.hash, compute_dbhash(&copied_db).hash);

    let copied_pages: Vec<(i64,)> = copied_conn.exec_rows("PRAGMA page_count");
    assert!(
        copied_pages[0].0 > 1000,
        "copied destination should remain large, got {} pages",
        copied_pages[0].0
    );

    let stats: Vec<(i64, i64, i64)> = copied_conn
        .exec_rows("SELECT COUNT(*), MIN(length(data)), MAX(length(data)) FROM large_data");
    assert_eq!(stats, vec![(1200, 4096, 4096)]);

    Ok(())
}

#[turso_macros::test(mvcc)]
fn test_vacuum_into_with_foreign_keys(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE categories (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")?;
    conn.execute(
        "CREATE TABLE products (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            category_id INTEGER REFERENCES categories(id) ON DELETE CASCADE
        )",
    )?;
    conn.execute(
        "INSERT INTO categories VALUES (1, 'Electronics'), (2, 'Books'), (3, 'Clothing')",
    )?;
    conn.execute("INSERT INTO products VALUES (1, 'Laptop', 1), (2, 'Phone', 1), (3, 'Novel', 2)")?;

    let source_hash = compute_dbhash(&tmp_db);
    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed_fk.db");
    let dest_path_str = dest_path.to_str().unwrap();

    conn.execute(format!("VACUUM INTO '{dest_path_str}'"))?;
    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();

    assert_eq!(run_integrity_check(&dest_conn), "ok");
    if !tmp_db.enable_mvcc {
        assert_eq!(source_hash.hash, compute_dbhash(&dest_db).hash);
    }

    // verify schema includes foreign key
    let products_sql: Vec<(String,)> =
        dest_conn.exec_rows("SELECT sql FROM sqlite_schema WHERE name = 'products'");
    assert!(
        products_sql[0].0.contains("REFERENCES"),
        "Foreign key should be preserved in schema"
    );

    let categories: Vec<(i64, String)> =
        dest_conn.exec_rows("SELECT id, name FROM categories ORDER BY id");
    assert_eq!(
        categories,
        vec![
            (1, "Electronics".to_string()),
            (2, "Books".to_string()),
            (3, "Clothing".to_string())
        ]
    );

    let products: Vec<(i64, String, i64)> =
        dest_conn.exec_rows("SELECT id, name, category_id FROM products ORDER BY id");
    assert_eq!(
        products,
        vec![
            (1, "Laptop".to_string(), 1),
            (2, "Phone".to_string(), 1),
            (3, "Novel".to_string(), 2)
        ]
    );

    Ok(())
}

/// Test VACUUM INTO with composite primary keys
#[turso_macros::test(mvcc)]
fn test_vacuum_into_with_composite_primary_key(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute(
        "CREATE TABLE order_items (
            order_id INTEGER,
            item_id INTEGER,
            quantity INTEGER NOT NULL,
            price REAL NOT NULL,
            PRIMARY KEY (order_id, item_id)
        )",
    )?;

    // create a many-to-many relationship table
    conn.execute(
        "CREATE TABLE student_courses (
            student_id INTEGER,
            course_id INTEGER,
            enrollment_date TEXT,
            grade TEXT,
            PRIMARY KEY (student_id, course_id)
        )",
    )?;

    conn.execute(
        "INSERT INTO order_items VALUES (1, 1, 2, 10.0), (1, 2, 1, 20.0), (2, 1, 5, 10.0)",
    )?;
    conn.execute(
        "INSERT INTO student_courses VALUES (1, 101, '2024-01-15', 'A'), (1, 102, '2024-01-16', 'B'), (2, 101, '2024-01-15', 'A')",
    )?;

    let source_hash = compute_dbhash(&tmp_db);
    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed_composite.db");
    let dest_path_str = dest_path.to_str().unwrap();

    conn.execute(format!("VACUUM INTO '{dest_path_str}'"))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();

    assert_eq!(run_integrity_check(&dest_conn), "ok");
    if !tmp_db.enable_mvcc {
        assert_eq!(source_hash.hash, compute_dbhash(&dest_db).hash);
    }

    let order_items_sql: Vec<(String,)> =
        dest_conn.exec_rows("SELECT sql FROM sqlite_schema WHERE name = 'order_items'");
    assert!(
        order_items_sql[0].0.contains("PRIMARY KEY"),
        "PRIMARY KEY should be in schema"
    );

    let order_items: Vec<(i64, i64, i64, f64)> = dest_conn.exec_rows(
        "SELECT order_id, item_id, quantity, price FROM order_items ORDER BY order_id, item_id",
    );
    assert_eq!(
        order_items,
        vec![(1, 1, 2, 10.0), (1, 2, 1, 20.0), (2, 1, 5, 10.0)]
    );

    let student_courses: Vec<(i64, i64, String, String)> = dest_conn.exec_rows(
        "SELECT student_id, course_id, enrollment_date, grade FROM student_courses ORDER BY student_id, course_id",
    );
    assert_eq!(
        student_courses,
        vec![
            (1, 101, "2024-01-15".to_string(), "A".to_string()),
            (1, 102, "2024-01-16".to_string(), "B".to_string()),
            (2, 101, "2024-01-15".to_string(), "A".to_string())
        ]
    );

    // verify composite primary key constraint is enforced on dest db
    let duplicate = dest_conn.execute("INSERT INTO order_items VALUES (1, 1, 3, 15.0)");
    assert!(
        duplicate.is_err(),
        "Composite primary key should reject duplicate (order_id, item_id)"
    );

    Ok(())
}

/// Test VACUUM INTO with data populated using table-valued functions
/// (generate_series, json_each, json_tree)
#[turso_macros::test(mvcc)]
fn test_vacuum_into_with_table_valued_functions(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE numbers (n INTEGER PRIMARY KEY)")?;
    conn.execute("INSERT INTO numbers SELECT value FROM generate_series(1, 100)")?;

    conn.execute("CREATE TABLE json_data (id INTEGER PRIMARY KEY, data TEXT)")?;
    conn.execute(r#"INSERT INTO json_data VALUES (1, '{"a": 1, "b": 2, "c": 3}')"#)?;
    conn.execute(r#"INSERT INTO json_data VALUES (2, '{"x": 10, "y": 20}')"#)?;

    conn.execute("CREATE TABLE json_keys (id INTEGER, key TEXT)")?;
    conn.execute("INSERT INTO json_keys SELECT j.id, e.key FROM json_data j, json_each(j.data) e")?;

    conn.execute("CREATE TABLE nested_json (id INTEGER PRIMARY KEY, data TEXT)")?;
    conn.execute(r#"INSERT INTO nested_json VALUES (1, '{"root": {"child": [1, 2, 3]}}')"#)?;

    conn.execute("CREATE TABLE json_paths (id INTEGER, fullkey TEXT, type TEXT)")?;
    conn.execute(
        "INSERT INTO json_paths SELECT n.id, t.fullkey, t.type FROM nested_json n, json_tree(n.data) t",
    )?;

    let source_hash = compute_dbhash(&tmp_db);
    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed_tvf.db");

    conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;
    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();

    assert_eq!(run_integrity_check(&dest_conn), "ok");
    if !tmp_db.enable_mvcc {
        assert_eq!(source_hash.hash, compute_dbhash(&dest_db).hash);
    }

    // verify generate_series data
    let count: Vec<(i64,)> = dest_conn.exec_rows("SELECT COUNT(*) FROM numbers");
    assert_eq!(count[0].0, 100);
    let sum: Vec<(i64,)> = dest_conn.exec_rows("SELECT SUM(n) FROM numbers");
    assert_eq!(sum[0].0, 5050); // 1+2+...+100 = 5050

    // verify json_each data
    let json_keys: Vec<(i64, String)> =
        dest_conn.exec_rows("SELECT id, key FROM json_keys ORDER BY id, key");
    assert_eq!(
        json_keys,
        vec![
            (1, "a".to_string()),
            (1, "b".to_string()),
            (1, "c".to_string()),
            (2, "x".to_string()),
            (2, "y".to_string()),
        ]
    );

    // verify json_tree data
    let json_paths: Vec<(i64, String, String)> =
        dest_conn.exec_rows("SELECT id, fullkey, type FROM json_paths ORDER BY fullkey");
    assert!(!json_paths.is_empty(), "json_tree data should be copied");
    assert!(
        json_paths.iter().any(|(_, path, _)| path.contains("root")),
        "Should have root path"
    );

    Ok(())
}

/// VACUUM INTO must handle deferred index creation after a large
/// generate_series-backed data load.
#[turso_macros::test]
fn test_vacuum_into_large_generate_series_with_index(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t1(a INTEGER PRIMARY KEY, b TEXT)")?;
    conn.execute(
        "INSERT INTO t1 \
         SELECT value, 'padding_padding_padding_padding_' || value \
         FROM generate_series(1, 10000)",
    )?;
    conn.execute("CREATE INDEX idx ON t1(b)")?;

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed_generate_series_index.db");
    let (_dest_db, dest_conn) = run_vacuum_into_and_assert_round_trip(&tmp_db, &conn, &dest_path)?;

    let count: Vec<(i64,)> = dest_conn.exec_rows("SELECT COUNT(*) FROM t1");
    assert_eq!(count, vec![(10000,)]);

    let row: Vec<(i64, String)> = dest_conn.exec_rows(
        "SELECT a, b FROM t1 INDEXED BY idx \
         WHERE b = 'padding_padding_padding_padding_9999'",
    );
    assert_eq!(
        row,
        vec![(9999, "padding_padding_padding_padding_9999".to_string())]
    );

    Ok(())
}

/// Test VACUUM INTO preserves reserved_space bytes from source database.
/// Reserved space is used by encryption extensions and checksums.
#[turso_macros::test(mvcc)]
fn test_vacuum_into_preserves_reserved_space(tmp_db: TempDatabase) -> anyhow::Result<()> {
    use std::fs::File;
    use std::io::{Read, Seek, SeekFrom};

    const RESERVED_BYTES: u8 = 32;
    const RESERVED_SPACE_OFFSET: u64 = 20; // Offset in SQLite header

    let conn = tmp_db.connect_limbo();

    // set reserved_bytes BEFORE any table creation (must be done on uninitialized db)
    conn.set_reserved_bytes(RESERVED_BYTES)?;
    conn.execute("CREATE TABLE encrypted_data (id INTEGER PRIMARY KEY, secret TEXT)")?;
    conn.execute("INSERT INTO encrypted_data VALUES (1, 'confidential')")?;
    conn.execute("INSERT INTO encrypted_data VALUES (2, 'private')")?;

    // verify source has reserved_space set
    assert_eq!(
        conn.get_reserved_bytes(),
        Some(RESERVED_BYTES),
        "Source should have reserved_bytes={RESERVED_BYTES}"
    );

    let source_hash = compute_dbhash(&tmp_db);
    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed_reserved.db");
    let dest_path_str = dest_path.to_str().unwrap();
    conn.execute(format!("VACUUM INTO '{dest_path_str}'"))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();

    assert_eq!(run_integrity_check(&dest_conn), "ok");
    if !tmp_db.enable_mvcc {
        assert_eq!(
            source_hash.hash,
            compute_dbhash(&dest_db).hash,
            "Source and destination should have same content hash"
        );
    }

    assert_eq!(
        dest_conn.get_reserved_bytes(),
        Some(RESERVED_BYTES),
        "Destination should have reserved_bytes={RESERVED_BYTES}"
    );

    // verify reserved_space in destination file header
    {
        let mut file = File::open(&dest_path)?;
        file.seek(SeekFrom::Start(RESERVED_SPACE_OFFSET))?;
        let mut buf = [0u8; 1];
        file.read_exact(&mut buf)?;
        assert_eq!(
            buf[0], RESERVED_BYTES,
            "Destination file header should have reserved_space={RESERVED_BYTES}"
        );
    }

    let rows: Vec<(i64, String)> =
        dest_conn.exec_rows("SELECT id, secret FROM encrypted_data ORDER BY id");
    assert_eq!(
        rows,
        vec![(1, "confidential".to_string()), (2, "private".to_string())]
    );
    Ok(())
}

/// Test VACUUM INTO with partial indexes (CREATE INDEX ... WHERE)
/// Note: Partial indexes are not supported with MVCC
#[turso_macros::test]
fn test_vacuum_into_with_partial_indexes(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute(
        "CREATE TABLE orders (
            id INTEGER PRIMARY KEY,
            customer TEXT,
            status TEXT,
            amount REAL
        )",
    )?;
    conn.execute(
        "CREATE INDEX idx_pending_orders ON orders (customer, amount) WHERE status = 'pending'",
    )
    .unwrap();
    // create another partial index for variety
    conn.execute("CREATE INDEX idx_large_orders ON orders (customer) WHERE amount > 1000")?;

    // insert data (some matching the partial index conditions, some not)
    conn.execute("INSERT INTO orders VALUES (1, 'Alice', 'pending', 500.0)")?;
    conn.execute("INSERT INTO orders VALUES (2, 'Bob', 'completed', 200.0)")?;
    conn.execute("INSERT INTO orders VALUES (3, 'Alice', 'pending', 1500.0)")?;
    conn.execute("INSERT INTO orders VALUES (4, 'Charlie', 'shipped', 2000.0)")?;
    conn.execute("INSERT INTO orders VALUES (5, 'Bob', 'pending', 100.0)")?;

    assert_eq!(run_integrity_check(&conn), "ok");

    let source_hash = compute_dbhash(&tmp_db);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed_partial_idx.db");
    let dest_path_str = dest_path.to_str().unwrap();

    conn.execute(format!("VACUUM INTO '{dest_path_str}'"))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();

    assert_eq!(run_integrity_check(&dest_conn), "ok");

    if !tmp_db.enable_mvcc {
        assert_eq!(source_hash.hash, compute_dbhash(&dest_db).hash);
    }

    // verify partial indexes exist with WHERE clause in schema
    let indexes: Vec<(String, String)> = dest_conn.exec_rows(
                "SELECT name, sql FROM sqlite_schema WHERE type = 'index' AND name LIKE 'idx_%' ORDER BY name",
            );
    assert_eq!(indexes.len(), 2);

    // verify idx_large_orders has WHERE clause
    let large_idx = indexes.iter().find(|(name, _)| name == "idx_large_orders");
    assert!(large_idx.is_some(), "idx_large_orders should exist");
    assert!(
        large_idx.unwrap().1.contains("WHERE"),
        "Partial index should have WHERE clause"
    );

    // verify idx_pending_orders has WHERE clause
    let pending_idx = indexes
        .iter()
        .find(|(name, _)| name == "idx_pending_orders");
    assert!(pending_idx.is_some(), "idx_pending_orders should exist");
    assert!(
        pending_idx.unwrap().1.contains("WHERE"),
        "Partial index should have WHERE clause"
    );

    // verify data was copied (table data is correct even if indexes are not)
    let orders: Vec<(i64, String, String, f64)> =
        dest_conn.exec_rows("SELECT id, customer, status, amount FROM orders ORDER BY id");
    assert_eq!(
        orders,
        vec![
            (1, "Alice".to_string(), "pending".to_string(), 500.0),
            (2, "Bob".to_string(), "completed".to_string(), 200.0),
            (3, "Alice".to_string(), "pending".to_string(), 1500.0),
            (4, "Charlie".to_string(), "shipped".to_string(), 2000.0),
            (5, "Bob".to_string(), "pending".to_string(), 100.0)
        ]
    );
    Ok(())
}

/// Test VACUUM INTO with mixed index types: normal, unique, partial, expression.
/// Note: Partial indexes are not supported with MVCC.
#[turso_macros::test]
fn test_vacuum_into_with_mixed_index_types(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute(
        "CREATE TABLE products (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            category TEXT NOT NULL,
            price REAL NOT NULL,
            stock INTEGER NOT NULL,
            discontinued INTEGER NOT NULL DEFAULT 0
        )",
    )?;

    conn.execute("CREATE UNIQUE INDEX idx_products_name ON products(name)")?;
    conn.execute("CREATE INDEX idx_products_category_price ON products(category, price)")?;
    conn.execute(
        "CREATE INDEX idx_products_instock ON products(category) WHERE stock > 0 AND discontinued = 0",
    )?;
    conn.execute("CREATE INDEX idx_products_name_expr ON products(lower(name), abs(price))")?;

    conn.execute("INSERT INTO products VALUES (1, 'Widget A', 'tools', 10.5, 5, 0)")?;
    conn.execute("INSERT INTO products VALUES (2, 'Widget B', 'tools', 12.0, 0, 0)")?;
    conn.execute("INSERT INTO products VALUES (3, 'Gadget C', 'electronics', 99.9, 10, 0)")?;
    conn.execute("INSERT INTO products VALUES (4, 'Legacy D', 'electronics', 49.5, 3, 1)")?;
    conn.execute("INSERT INTO products VALUES (5, 'Spare E', 'parts', 4.25, 25, 0)")?;

    assert_eq!(run_integrity_check(&conn), "ok");
    let source_hash = compute_dbhash(&tmp_db);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed_mixed_indexes.db");
    conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();

    assert_eq!(run_integrity_check(&dest_conn), "ok");
    if !tmp_db.enable_mvcc {
        assert_eq!(source_hash.hash, compute_dbhash(&dest_db).hash);
    }

    let index_defs: Vec<(String, String)> = dest_conn.exec_rows(
        "SELECT name, sql FROM sqlite_schema
         WHERE type = 'index'
           AND name IN (
               'idx_products_name',
               'idx_products_category_price',
               'idx_products_instock',
               'idx_products_name_expr'
           )
         ORDER BY name",
    );
    assert_eq!(index_defs.len(), 4);

    let partial_idx_sql = &index_defs
        .iter()
        .find(|(name, _)| name == "idx_products_instock")
        .expect("partial index should exist")
        .1;
    let normalized_partial_sql = partial_idx_sql
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect::<String>()
        .to_lowercase();
    let has_expected_partial_predicate = normalized_partial_sql
        .contains("wherestock>0anddiscontinued=0")
        || normalized_partial_sql.contains("wherediscontinued=0andstock>0")
        || normalized_partial_sql.contains("where(stock>0)and(discontinued=0)")
        || normalized_partial_sql.contains("where(discontinued=0)and(stock>0)");
    assert!(
        has_expected_partial_predicate,
        "partial index WHERE predicate should be preserved"
    );

    let expr_idx_sql = &index_defs
        .iter()
        .find(|(name, _)| name == "idx_products_name_expr")
        .expect("expression index should exist")
        .1;
    let normalized_expr_sql = expr_idx_sql
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect::<String>()
        .to_lowercase();
    assert!(
        normalized_expr_sql.contains("lower(name)") && normalized_expr_sql.contains("abs(price)"),
        "expression index definition should be preserved"
    );

    let in_stock_products: Vec<(String,)> = dest_conn
        .exec_rows("SELECT name FROM products WHERE stock > 0 AND discontinued = 0 ORDER BY name");
    assert_eq!(
        in_stock_products,
        vec![
            ("Gadget C".to_string(),),
            ("Spare E".to_string(),),
            ("Widget A".to_string(),)
        ]
    );

    let expr_match: Vec<(i64,)> =
        dest_conn.exec_rows("SELECT id FROM products WHERE lower(name) = 'widget a'");
    assert_eq!(expr_match, vec![(1,)]);

    Ok(())
}

/// Test VACUUM INTO preserves MVCC journal mode from source database.
/// If source has mvcc enabled, destination should too.
#[turso_macros::test]
fn test_vacuum_into_preserves_mvcc_after_reopen(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("PRAGMA journal_mode = 'mvcc'")?;
    let source_mode: Vec<(String,)> = conn.exec_rows("PRAGMA journal_mode");
    assert_eq!(
        source_mode,
        vec![("mvcc".to_string(),)],
        "Source should have MVCC enabled"
    );

    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, data TEXT)")?;
    conn.execute("INSERT INTO t VALUES (1, 'hello')")?;
    conn.execute("INSERT INTO t VALUES (2, 'world')")?;
    let hash_opts = turso_dbhash::DbHashOptions {
        table_filter: Some("t".to_string()),
        ..Default::default()
    };
    let source_hash =
        compute_dbhash_with_options_and_database_opts(&tmp_db, &hash_opts, tmp_db.db_opts);

    let db_log = tmp_db.path.with_extension("db-log");
    let db_log_size = std::fs::metadata(&db_log).unwrap().len();
    assert!(
        db_log_size > 0,
        "MVCC log file should be non-empty at {db_log:?} before VACUUM INTO (size={db_log_size})"
    );

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed_mvcc.db");
    conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;
    let dest_db = TempDatabase::new_with_existent_with_opts(&dest_path, tmp_db.db_opts);
    let dest_conn = dest_db.connect_limbo();
    assert_eq!(run_integrity_check(&dest_conn), "ok");
    assert_eq!(
        source_hash.hash,
        compute_dbhash_with_options_and_database_opts(&dest_db, &hash_opts, tmp_db.db_opts).hash
    );
    let dest_mode: Vec<(String,)> = dest_conn.exec_rows("PRAGMA journal_mode");
    assert_eq!(
        dest_mode,
        vec![("mvcc".to_string(),)],
        "Destination should have MVCC enabled (inherited from source)"
    );

    // verify the .db-log file was created for destination
    let log_path = dest_dir.path().join("vacuumed_mvcc.db-log");
    assert!(
        log_path.exists(),
        "MVCC log file should exist at {log_path:?}"
    );

    // verify data was copied correctly
    let rows: Vec<(i64, String)> = dest_conn.exec_rows("SELECT id, data FROM t ORDER BY id");
    assert_eq!(
        rows,
        vec![(1, "hello".to_string()), (2, "world".to_string())]
    );

    drop(dest_conn);
    drop(dest_db);

    let reopened = TempDatabase::new_with_existent_with_opts(&dest_path, tmp_db.db_opts);
    let reopened_conn = reopened.connect_limbo();
    let reopened_mode: Vec<(String,)> = reopened_conn.exec_rows("PRAGMA journal_mode");
    assert_eq!(reopened_mode, vec![("mvcc".to_string(),)]);
    assert_eq!(run_integrity_check(&reopened_conn), "ok");
    let reopened_rows: Vec<(i64, String)> =
        reopened_conn.exec_rows("SELECT id, data FROM t ORDER BY id");
    assert_eq!(
        reopened_rows,
        vec![(1, "hello".to_string()), (2, "world".to_string())]
    );

    Ok(())
}

#[turso_macros::test]
fn test_plain_vacuum_preserves_mvcc_after_reopen(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("PRAGMA journal_mode = 'mvcc'")?;
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, data TEXT)")?;
    conn.execute("INSERT INTO t VALUES (1, 'hello'), (2, 'world')")?;
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;

    conn.execute("VACUUM")?;
    assert_eq!(run_integrity_check(&conn), "ok");
    let journal_mode: Vec<(String,)> = conn.exec_rows("PRAGMA journal_mode");
    assert_eq!(journal_mode, vec![("mvcc".to_string(),)]);

    let path = tmp_db.path.clone();
    let opts = tmp_db.db_opts;
    drop(conn);
    drop(tmp_db);

    let reopened = TempDatabase::new_with_existent_with_opts(&path, opts);
    let reopened_conn = reopened.connect_limbo();
    let journal_mode: Vec<(String,)> = reopened_conn.exec_rows("PRAGMA journal_mode");
    assert_eq!(journal_mode, vec![("mvcc".to_string(),)]);
    assert_eq!(run_integrity_check(&reopened_conn), "ok");
    assert_eq!(scalar_i64(&reopened_conn, "SELECT COUNT(*) FROM t"), 2);

    Ok(())
}

#[cfg(not(windows))]
#[turso_macros::test(mvcc)]
fn test_vacuum_into_file_targets_create_the_named_file(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t (a INTEGER)")?;
    conn.execute("INSERT INTO t VALUES (1)")?;

    let tag = if tmp_db.enable_mvcc {
        "vacuum_into_mvcc"
    } else {
        "vacuum_into_wal"
    };
    let targets = [
        (format!("':memory:{tag}'"), format!(":memory:{tag}")),
        (format!("' :memory:{tag}'"), format!(" :memory:{tag}")),
        (format!("'file:{tag}_uri.db'"), format!("{tag}_uri.db")),
        (
            format!("'file:{tag}%20space.db'"),
            format!("{tag} space.db"),
        ),
        (
            format!("'file:file::memory:{tag}'"),
            format!("file::memory:{tag}"),
        ),
        (format!("'''{tag}'''"), format!("'{tag}'")),
        (format!("'\"{tag}\"'"), format!("\"{tag}\"")),
    ];
    for (literal, file_name) in targets {
        let remove_files = || {
            let _ = std::fs::remove_file(&file_name);
            let _ = std::fs::remove_file(format!("{file_name}-wal"));
            let _ = std::fs::remove_file(Path::new(&file_name).with_extension("db-log"));
        };
        remove_files();

        let result = conn.execute(format!("VACUUM INTO {literal}"));
        let file_created = Path::new(&file_name).exists();
        remove_files();

        result?;
        assert!(
            file_created,
            "VACUUM INTO {literal} should create the file {file_name:?}"
        );
    }

    Ok(())
}

#[test]
fn test_vacuum_into_from_memory_database() -> anyhow::Result<()> {
    use std::sync::Arc;
    use turso_core::{Database, MemoryIO, OpenFlags};

    let _ = env_logger::try_init();

    // create an in-memory database
    let io = Arc::new(MemoryIO::new());
    let db = Database::open_file_with_flags(
        io,
        ":memory:",
        OpenFlags::Create,
        turso_core::DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;

    conn.execute("CREATE TABLE t (a INTEGER, b TEXT)")?;
    conn.execute("INSERT INTO t VALUES (1, 'hello')")?;
    conn.execute("INSERT INTO t VALUES (2, 'world')")?;
    conn.execute("INSERT INTO t VALUES (3, 'from memory')")?;

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed_from_memory.db");
    let dest_path_str = dest_path.to_str().unwrap();

    conn.execute(format!("VACUUM INTO '{dest_path_str}'"))?;
    assert!(
        dest_path.exists(),
        "Vacuumed file should exist on disk at {dest_path_str}"
    );

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();
    let integrity_result = run_integrity_check(&dest_conn);
    assert_eq!(
        integrity_result, "ok",
        "Destination database should pass integrity check"
    );

    // verify all data was copied correctly
    let rows: Vec<(i64, String)> = dest_conn.exec_rows("SELECT a, b FROM t ORDER BY a, b");
    assert_eq!(
        rows,
        vec![
            (1, "hello".to_string()),
            (2, "world".to_string()),
            (3, "from memory".to_string())
        ],
        "All data from in-memory database should be copied to disk"
    );

    Ok(())
}

// test for future stuff, as turso db does not support yet:
// 1. CHECK constraints
// 2. WITHOUT ROWID tables
// 3. table without any columns (which sqlite does kek)

/// Test VACUUM INTO with CHECK constraints.
#[turso_macros::test(mvcc)]
fn test_vacuum_into_with_check_constraints(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    create_employees_with_check_constraints(&conn)?;
    insert_valid_employee_rows(&conn)?;
    checkpoint_if_mvcc(&tmp_db, &conn)?;

    let source_hash = compute_dbhash(&tmp_db);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed_check.db");
    conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();

    assert_eq!(run_integrity_check(&dest_conn), "ok");
    if !tmp_db.enable_mvcc {
        assert_eq!(source_hash.hash, compute_dbhash(&dest_db).hash);
    }

    // Verify schema includes CHECK constraints
    let employees_sql: Vec<(String,)> =
        dest_conn.exec_rows("SELECT sql FROM sqlite_schema WHERE name = 'employees'");
    assert!(
        employees_sql[0].0.contains("CHECK"),
        "CHECK constraints should be preserved"
    );

    // Verify data was copied
    let rows: Vec<(i64, String, i64, f64, String)> =
        dest_conn.exec_rows("SELECT id, name, age, salary, status FROM employees ORDER BY id");
    assert_eq!(
        rows,
        vec![
            (1, "Alice".to_string(), 30, 50000.0, "active".to_string()),
            (2, "Bob".to_string(), 45, 75000.0, "inactive".to_string()),
            (3, "Charlie".to_string(), 18, 35000.0, "pending".to_string())
        ]
    );

    // Verify CHECK constraints are enforced in destination
    assert!(
        dest_conn
            .execute("INSERT INTO employees VALUES (4, 'Dan', 10, 40000.0, 'active')")
            .is_err(),
        "CHECK constraint on age should reject value < 18"
    );

    Ok(())
}

/// Plain VACUUM must preserve CHECK-constrained tables and keep those
/// constraints enforced after the rewrite.
#[turso_macros::test(mvcc)]
fn test_plain_vacuum_with_check_constraints(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    create_employees_with_check_constraints(&conn)?;
    insert_valid_employee_rows(&conn)?;
    checkpoint_if_mvcc(&tmp_db, &conn)?;
    let before_hash = compute_plain_vacuum_dbhash(&tmp_db);

    conn.execute("VACUUM")?;

    assert_plain_vacuum_integrity_and_hash(&tmp_db, &conn, &before_hash);

    let employees_sql: Vec<(String,)> =
        conn.exec_rows("SELECT sql FROM sqlite_schema WHERE name = 'employees'");
    assert!(
        employees_sql[0].0.contains("CHECK"),
        "CHECK constraints should be preserved"
    );

    assert_eq!(
        employee_rows(&conn),
        vec![
            (1, "Alice".to_string(), 30, 50000.0, "active".to_string()),
            (2, "Bob".to_string(), 45, 75000.0, "inactive".to_string()),
            (3, "Charlie".to_string(), 18, 35000.0, "pending".to_string()),
        ]
    );

    assert!(
        conn.execute("INSERT INTO employees VALUES (4, 'Dan', 10, 40000.0, 'active')")
            .is_err(),
        "CHECK constraint on age should reject value < 18"
    );

    Ok(())
}

/// Rows inserted while CHECK constraints are ignored must survive a plain
/// VACUUM unchanged. The rewrite should preserve the data as-is without
/// re-validating historical rows, while still keeping constraints enabled for
/// future writes.
#[turso_macros::test(mvcc)]
fn test_plain_vacuum_with_ignored_check_constraint_rows(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    create_employees_with_check_constraints(&conn)?;
    insert_valid_employee_rows(&conn)?;
    conn.execute("PRAGMA ignore_check_constraints = ON")?;
    conn.execute("INSERT INTO employees VALUES (4, '', 16, -10.0, 'ghost')")?;
    conn.execute("INSERT INTO employees VALUES (5, 'Eve', 130, 12345.0, 'active')")?;
    conn.execute("PRAGMA ignore_check_constraints = OFF")?;
    checkpoint_if_mvcc(&tmp_db, &conn)?;

    let (_before_db, before_conn) = connect_existing_with_opts(&tmp_db.path, tmp_db.db_opts);
    let before_integrity = run_integrity_check(&before_conn);
    let before_hash = compute_plain_vacuum_dbhash(&tmp_db);

    conn.execute("VACUUM")?;

    let (_after_db, after_conn) = connect_existing_with_opts(&tmp_db.path, tmp_db.db_opts);
    assert_eq!(
        run_integrity_check(&after_conn),
        before_integrity,
        "plain VACUUM must preserve the existing integrity_check result"
    );
    assert_eq!(
        normalized_schema_snapshot(&after_conn),
        before_hash.normalized_schema,
        "plain VACUUM must preserve normalized sqlite_schema entries for rows inserted with ignored CHECK constraints"
    );
    assert_eq!(
        compute_plain_vacuum_dbhash(&tmp_db).hash,
        before_hash.hash,
        "plain VACUUM must preserve logical content even for rows inserted with ignored CHECK constraints"
    );
    assert_eq!(
        employee_rows(&after_conn),
        vec![
            (1, "Alice".to_string(), 30, 50000.0, "active".to_string()),
            (2, "Bob".to_string(), 45, 75000.0, "inactive".to_string()),
            (3, "Charlie".to_string(), 18, 35000.0, "pending".to_string()),
            (4, "".to_string(), 16, -10.0, "ghost".to_string()),
            (5, "Eve".to_string(), 130, 12345.0, "active".to_string()),
        ]
    );
    assert!(
        after_conn
            .execute("INSERT INTO employees VALUES (6, '', 16, -10.0, 'ghost')")
            .is_err(),
        "future violating inserts should still fail once CHECK constraints are re-enabled"
    );

    Ok(())
}

/// VACUUM INTO must also preserve rows that were inserted while CHECK
/// constraints were ignored, without re-validating them during the copy.
#[turso_macros::test(mvcc)]
fn test_vacuum_into_with_ignored_check_constraint_rows(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    create_employees_with_check_constraints(&conn)?;
    insert_valid_employee_rows(&conn)?;
    conn.execute("PRAGMA ignore_check_constraints = ON")?;
    conn.execute("INSERT INTO employees VALUES (4, '', 16, -10.0, 'ghost')")?;
    conn.execute("INSERT INTO employees VALUES (5, 'Eve', 130, 12345.0, 'active')")?;
    conn.execute("PRAGMA ignore_check_constraints = OFF")?;
    checkpoint_if_mvcc(&tmp_db, &conn)?;

    let (_source_db, source_conn) = connect_existing_with_opts(&tmp_db.path, tmp_db.db_opts);
    let source_integrity = run_integrity_check(&source_conn);
    let source_hash = compute_dbhash(&tmp_db);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed_ignored_check.db");
    conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;

    let dest_db = TempDatabase::new_with_existent_with_opts(&dest_path, tmp_db.db_opts);
    let dest_conn = dest_db.connect_limbo();

    assert_eq!(
        run_integrity_check(&dest_conn),
        source_integrity,
        "VACUUM INTO must preserve the existing integrity_check result"
    );
    if !tmp_db.enable_mvcc {
        assert_eq!(
            source_hash.hash,
            compute_dbhash(&dest_db).hash,
            "VACUUM INTO must preserve logical content even for rows inserted with ignored CHECK constraints"
        );
    }

    let employees_sql: Vec<(String,)> =
        dest_conn.exec_rows("SELECT sql FROM sqlite_schema WHERE name = 'employees'");
    assert!(
        employees_sql[0].0.contains("CHECK"),
        "CHECK constraints should be preserved in the destination schema"
    );
    assert_eq!(
        employee_rows(&dest_conn),
        vec![
            (1, "Alice".to_string(), 30, 50000.0, "active".to_string()),
            (2, "Bob".to_string(), 45, 75000.0, "inactive".to_string()),
            (3, "Charlie".to_string(), 18, 35000.0, "pending".to_string()),
            (4, "".to_string(), 16, -10.0, "ghost".to_string()),
            (5, "Eve".to_string(), 130, 12345.0, "active".to_string()),
        ]
    );
    assert!(
        dest_conn
            .execute("INSERT INTO employees VALUES (6, '', 16, -10.0, 'ghost')")
            .is_err(),
        "future violating inserts should still fail in the destination"
    );

    Ok(())
}

/// Test VACUUM INTO with WITHOUT ROWID tables
/// Skips if WITHOUT ROWID is not supported.
#[turso_macros::test]
fn test_vacuum_into_with_without_rowid(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    // Skip if WITHOUT ROWID is not supported
    if conn
        .execute(
            "CREATE TABLE config (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL,
            updated_at TEXT
        ) WITHOUT ROWID",
        )
        .is_err()
    {
        return Ok(());
    }

    conn.execute("INSERT INTO config VALUES ('theme', 'dark', '2024-01-01')")?;
    conn.execute("INSERT INTO config VALUES ('language', 'en', '2024-01-02')")?;
    conn.execute("INSERT INTO config VALUES ('timezone', 'UTC', '2024-01-03')")?;

    // Also create a regular table
    conn.execute("CREATE TABLE regular (id INTEGER PRIMARY KEY, data TEXT)")?;
    conn.execute("INSERT INTO regular VALUES (1, 'test')")?;

    let source_hash = compute_dbhash(&tmp_db);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed_without_rowid.db");
    conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();

    assert_eq!(run_integrity_check(&dest_conn), "ok");
    assert_eq!(source_hash.hash, compute_dbhash(&dest_db).hash);

    // Verify schema includes WITHOUT ROWID
    let config_sql: Vec<(String,)> =
        dest_conn.exec_rows("SELECT sql FROM sqlite_schema WHERE name = 'config'");
    assert!(
        config_sql[0].0.contains("WITHOUT ROWID"),
        "WITHOUT ROWID should be preserved in schema"
    );

    // Verify data was copied
    let config: Vec<(String, String, String)> =
        dest_conn.exec_rows("SELECT key, value, updated_at FROM config ORDER BY key");
    assert_eq!(
        config,
        vec![
            (
                "language".to_string(),
                "en".to_string(),
                "2024-01-02".to_string()
            ),
            (
                "theme".to_string(),
                "dark".to_string(),
                "2024-01-01".to_string()
            ),
            (
                "timezone".to_string(),
                "UTC".to_string(),
                "2024-01-03".to_string()
            )
        ]
    );

    // Verify regular table also copied
    let regular: Vec<(i64, String)> = dest_conn.exec_rows("SELECT id, data FROM regular");
    assert_eq!(regular, vec![(1, "test".to_string())]);

    Ok(())
}

#[turso_macros::test(mvcc)]
fn test_vacuum_into_with_strict_table(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute(
        "CREATE TABLE users (
            id INTEGER PRIMARY KEY,
            email TEXT NOT NULL,
            username TEXT NOT NULL,
            score INTEGER
        ) STRICT",
    )?;
    conn.execute("CREATE UNIQUE INDEX idx_users_email ON users (email)")?;
    conn.execute("CREATE INDEX idx_users_username ON users (username)")?;
    conn.execute("CREATE INDEX idx_users_score ON users (score)")?;

    conn.execute("INSERT INTO users VALUES (1, 'alice@example.com', 'alice', 100)")?;
    conn.execute("INSERT INTO users VALUES (2, 'bob@example.com', 'bob', 200)")?;
    conn.execute("INSERT INTO users VALUES (3, 'charlie@example.com', 'charlie', 150)")?;

    let source_hash = compute_dbhash(&tmp_db);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed_strict.db");
    conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();

    assert_eq!(run_integrity_check(&dest_conn), "ok");
    if !tmp_db.enable_mvcc {
        assert_eq!(source_hash.hash, compute_dbhash(&dest_db).hash);
    }

    let rows: Vec<(i64, String, String, i64)> =
        dest_conn.exec_rows("SELECT id, email, username, score FROM users ORDER BY id");
    assert_eq!(
        rows,
        vec![
            (1, "alice@example.com".to_string(), "alice".to_string(), 100),
            (2, "bob@example.com".to_string(), "bob".to_string(), 200),
            (
                3,
                "charlie@example.com".to_string(),
                "charlie".to_string(),
                150
            )
        ]
    );

    let indexes: Vec<(String,)> = dest_conn.exec_rows(
        "SELECT name FROM sqlite_schema WHERE type = 'index' AND tbl_name = 'users' ORDER BY name",
    );
    assert_eq!(indexes.len(), 3);
    assert_eq!(indexes[0].0, "idx_users_email");
    assert_eq!(indexes[1].0, "idx_users_score");
    assert_eq!(indexes[2].0, "idx_users_username");

    assert!(
        dest_conn
            .execute("INSERT INTO users VALUES (4, 'alice@example.com', 'alice2', 50)")
            .is_err(),
        "Unique index should reject duplicate email"
    );

    Ok(())
}

#[turso_macros::test]
fn test_vacuum_into_with_strict_without_rowid(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute(
        "CREATE TABLE settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at INTEGER
            ) STRICT, WITHOUT ROWID",
    )?;

    conn.execute("INSERT INTO settings VALUES ('theme', 'dark', 1704067200)")?;
    conn.execute("INSERT INTO settings VALUES ('language', 'en', 1704153600)")?;
    conn.execute("INSERT INTO settings VALUES ('timezone', 'UTC', 1704240000)")?;

    let source_hash = compute_dbhash(&tmp_db);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed_strict_without_rowid.db");
    conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();

    assert_eq!(run_integrity_check(&dest_conn), "ok");
    if !tmp_db.enable_mvcc {
        assert_eq!(source_hash.hash, compute_dbhash(&dest_db).hash);
    }

    let settings_sql: Vec<(String,)> =
        dest_conn.exec_rows("SELECT sql FROM sqlite_schema WHERE name = 'settings'");
    assert!(
        settings_sql[0].0.contains("STRICT"),
        "STRICT should be preserved in schema"
    );
    assert!(
        settings_sql[0].0.contains("WITHOUT ROWID"),
        "WITHOUT ROWID should be preserved in schema"
    );

    let rows: Vec<(String, String, i64)> =
        dest_conn.exec_rows("SELECT key, value, updated_at FROM settings ORDER BY key");
    assert_eq!(
        rows,
        vec![
            ("language".to_string(), "en".to_string(), 1704153600),
            ("theme".to_string(), "dark".to_string(), 1704067200),
            ("timezone".to_string(), "UTC".to_string(), 1704240000)
        ]
    );

    assert!(
        dest_conn
            .execute("INSERT INTO settings VALUES ('test', 123, 'not_an_int')")
            .is_err(),
        "STRICT should reject wrong types"
    );

    Ok(())
}

#[turso_macros::test(mvcc)]
fn test_vacuum_into_with_multiple_strict_tables(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute(
        "CREATE TABLE orders (
            id INTEGER PRIMARY KEY,
            customer_id INTEGER NOT NULL,
            total REAL NOT NULL
        ) STRICT",
    )?;

    conn.execute(
        "CREATE TABLE order_items (
            id INTEGER PRIMARY KEY,
            order_id INTEGER NOT NULL,
            product_name TEXT NOT NULL,
            quantity INTEGER NOT NULL,
            price REAL NOT NULL
        ) STRICT",
    )?;

    conn.execute("CREATE TABLE logs (id INTEGER PRIMARY KEY, message TEXT)")?;

    conn.execute("INSERT INTO orders VALUES (1, 100, 59.97)")?;
    conn.execute("INSERT INTO orders VALUES (2, 101, 29.99)")?;

    conn.execute("INSERT INTO order_items VALUES (1, 1, 'Widget', 2, 19.99)")?;
    conn.execute("INSERT INTO order_items VALUES (2, 1, 'Gadget', 1, 19.99)")?;
    conn.execute("INSERT INTO order_items VALUES (3, 2, 'Gizmo', 3, 9.99)")?;

    conn.execute("INSERT INTO logs VALUES (1, 'Order 1 created')")?;

    let source_hash = compute_dbhash(&tmp_db);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed_multi_strict.db");
    conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();

    assert_eq!(run_integrity_check(&dest_conn), "ok");
    if !tmp_db.enable_mvcc {
        assert_eq!(source_hash.hash, compute_dbhash(&dest_db).hash);
    }

    let orders_sql: Vec<(String,)> =
        dest_conn.exec_rows("SELECT sql FROM sqlite_schema WHERE name = 'orders'");
    assert!(orders_sql[0].0.contains("STRICT"));

    let items_sql: Vec<(String,)> =
        dest_conn.exec_rows("SELECT sql FROM sqlite_schema WHERE name = 'order_items'");
    assert!(items_sql[0].0.contains("STRICT"));

    let logs_sql: Vec<(String,)> =
        dest_conn.exec_rows("SELECT sql FROM sqlite_schema WHERE name = 'logs'");
    assert!(!logs_sql[0].0.contains("STRICT"));

    let orders: Vec<(i64, i64, f64)> =
        dest_conn.exec_rows("SELECT id, customer_id, total FROM orders ORDER BY id");
    assert_eq!(orders, vec![(1, 100, 59.97), (2, 101, 29.99)]);

    let items: Vec<(i64, i64, String, i64, f64)> = dest_conn.exec_rows(
        "SELECT id, order_id, product_name, quantity, price FROM order_items ORDER BY id",
    );
    assert_eq!(
        items,
        vec![
            (1, 1, "Widget".to_string(), 2, 19.99),
            (2, 1, "Gadget".to_string(), 1, 19.99),
            (3, 2, "Gizmo".to_string(), 3, 9.99)
        ]
    );

    let logs: Vec<(i64, String)> = dest_conn.exec_rows("SELECT id, message FROM logs");
    assert_eq!(logs, vec![(1, "Order 1 created".to_string())]);

    Ok(())
}

#[turso_macros::test(mvcc)]
fn test_vacuum_into_compacts_fragmented_database(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE fragmented_data (id INTEGER PRIMARY KEY, data BLOB)")?;

    for i in 0..100 {
        conn.execute(format!(
            "INSERT INTO fragmented_data VALUES ({i}, randomblob(4096))",
        ))?;
    }

    conn.execute("DELETE FROM fragmented_data WHERE id < 60")?;

    for i in 60..100 {
        conn.execute(format!(
            "UPDATE fragmented_data SET data = randomblob(4096) WHERE id = {i}",
        ))?;

        conn.execute(format!(
            "UPDATE fragmented_data SET data = randomblob(8192) WHERE id = {i}",
        ))?;
    }

    let count: Vec<(i64,)> = conn.exec_rows("SELECT COUNT(*) FROM fragmented_data");
    assert_eq!(count[0].0, 40, "Expected 40 rows after deletes");

    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;

    let source_size = std::fs::metadata(&tmp_db.path)?.len();
    let source_hash = compute_dbhash(&tmp_db);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed.db");
    let dest_path_str = dest_path.to_str().unwrap();

    conn.execute(format!("VACUUM INTO '{dest_path_str}'"))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();

    assert_eq!(
        run_integrity_check(&dest_conn),
        "ok",
        "Vacuumed database should pass integrity check"
    );

    if !tmp_db.enable_mvcc {
        assert_eq!(
            source_hash.hash,
            compute_dbhash(&dest_db).hash,
            "Source and vacuumed database should have same content hash"
        );
    }

    if !tmp_db.enable_mvcc {
        let source_pages: Vec<(i64,)> = conn.exec_rows("PRAGMA page_count");
        let dest_pages: Vec<(i64,)> = dest_conn.exec_rows("PRAGMA page_count");

        assert!(
            dest_pages[0].0 < source_pages[0].0,
            "Page count should reduce from {} to {}",
            source_pages[0].0,
            dest_pages[0].0
        );
    }

    let dest_count: Vec<(i64,)> = dest_conn.exec_rows("SELECT COUNT(*) FROM fragmented_data");
    assert_eq!(dest_count[0].0, 40, "Vacuumed db should have 40 rows");

    if !tmp_db.enable_mvcc {
        let dest_size = std::fs::metadata(&dest_path)?.len();
        assert!(
            dest_size < source_size,
            "VACUUM INTO should reduce file size. Source: {source_size} bytes, Destination: {dest_size} bytes"
        );
    }

    Ok(())
}

#[turso_macros::test(init_sql = "CREATE TABLE main_t(x INTEGER);")]
fn test_vacuum_into_attached_database(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("INSERT INTO main_t VALUES (1), (2), (3)")?;

    let attached_path = tmp_db.path.with_file_name("attached.db");
    conn.execute(format!(
        "ATTACH DATABASE '{}' AS att",
        attached_path.display()
    ))?;
    conn.execute("CREATE TABLE att.att_t(y TEXT)")?;
    conn.execute("INSERT INTO att.att_t VALUES ('a'), ('b'), ('c')")?;

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("att_vacuumed.db");
    let dest_path_str = dest_path.to_str().unwrap();

    conn.execute(format!("VACUUM att INTO '{dest_path_str}'"))?;
    assert!(dest_path.exists(), "Destination file should exist");

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();

    let integrity = run_integrity_check(&dest_conn);
    assert_eq!(
        integrity, "ok",
        "Vacuumed attached database should pass integrity check"
    );

    let attached_db = TempDatabase::new_with_existent(&attached_path);
    let source_hash = compute_dbhash(&attached_db);
    let dest_hash = compute_dbhash(&dest_db);
    assert_eq!(
        source_hash.hash, dest_hash.hash,
        "Vacuumed database should have the same content hash as the attached source"
    );

    let rows: Vec<(String,)> = dest_conn.exec_rows("SELECT y FROM att_t ORDER BY y");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].0, "a");
    assert_eq!(rows[1].0, "b");
    assert_eq!(rows[2].0, "c");

    let result = dest_conn.execute("SELECT * FROM main_t");
    assert!(
        result.is_err(),
        "main_t should not exist in vacuumed attached database"
    );

    Ok(())
}

/// Column names containing commas must not confuse the
/// bind-parameter count in the generated INSERT statement.
#[turso_macros::test(mvcc)]
fn test_vacuum_into_column_name_with_comma(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t(\"a,b\" INTEGER, c TEXT)")?;
    conn.execute("INSERT INTO t VALUES (1, 'hello')")?;
    conn.execute("INSERT INTO t VALUES (2, 'world')")?;
    let source_hash = compute_dbhash(&tmp_db);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("comma_col.db");
    let dest_path_str = dest_path.to_str().unwrap();

    conn.execute(format!("VACUUM INTO '{dest_path_str}'"))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();
    if !tmp_db.enable_mvcc {
        assert_eq!(source_hash.hash, compute_dbhash(&dest_db).hash);
    }

    let rows: Vec<(i64, String)> = dest_conn.exec_rows("SELECT \"a,b\", c FROM t ORDER BY \"a,b\"");
    assert_eq!(
        rows,
        vec![(1, "hello".to_string()), (2, "world".to_string())]
    );

    Ok(())
}

#[turso_macros::test(init_sql = "CREATE TABLE main_t(x INTEGER);")]
fn test_vacuum_main_into(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("INSERT INTO main_t VALUES (10), (20), (30)")?;

    let attached_path = tmp_db.path.with_file_name("attached.db");
    conn.execute(format!(
        "ATTACH DATABASE '{}' AS att",
        attached_path.display()
    ))?;
    conn.execute("CREATE TABLE att.att_t(z INTEGER)")?;
    conn.execute("INSERT INTO att.att_t VALUES (100)")?;

    // Hash content only (without_schema) because
    // vacuumed target (main) is created by init_sql
    // which is executed by rusqlite and produces different
    // schema than turso's VACUUM INTO
    let hash_opts = turso_dbhash::DbHashOptions {
        without_schema: true,
        ..Default::default()
    };
    let source_hash = compute_dbhash_with_options(&tmp_db, &hash_opts);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("main_vacuumed.db");
    let dest_path_str = dest_path.to_str().unwrap();

    conn.execute(format!("VACUUM main INTO '{dest_path_str}'"))?;
    assert!(dest_path.exists(), "Destination file should exist");

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();

    let integrity = run_integrity_check(&dest_conn);
    assert_eq!(
        integrity, "ok",
        "Vacuumed main database should pass integrity check"
    );

    let dest_hash = compute_dbhash_with_options(&dest_db, &hash_opts);
    assert_eq!(
        source_hash.hash, dest_hash.hash,
        "Vacuumed database should have the same content hash as main"
    );

    let rows: Vec<(i64,)> = dest_conn.exec_rows("SELECT x FROM main_t ORDER BY x");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].0, 10);
    assert_eq!(rows[1].0, 20);
    assert_eq!(rows[2].0, 30);

    let result = dest_conn.execute("SELECT * FROM att_t");
    assert!(
        result.is_err(),
        "att_t should not exist in vacuumed main database"
    );

    Ok(())
}

#[turso_macros::test(mvcc)]
fn test_vacuum_into_temp_is_noop(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("temp_vacuum.db");
    let dest_path_str = dest_path.to_str().unwrap();

    conn.execute(format!("VACUUM temp INTO '{dest_path_str}'"))?;
    assert!(
        !dest_path.exists(),
        "VACUUM temp INTO should not create a file"
    );

    Ok(())
}

/// VACUUM INTO must correctly handle deferred index creation.
/// Indexes are created after data copy for performance. Verify that the
/// destination still has working indexes with correct data.
#[turso_macros::test(mvcc)]
fn test_vacuum_into_deferred_indexes(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b INTEGER)")?;
    conn.execute("CREATE INDEX idx_a ON t (a)")?;
    conn.execute("CREATE UNIQUE INDEX idx_b ON t (b)")?;

    for i in 0..30 {
        conn.execute(format!("INSERT INTO t VALUES ({i}, 'val_{i}', {i})"))?;
    }
    let source_hash = compute_dbhash(&tmp_db);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("deferred_idx.db");
    let dest_path_str = dest_path.to_str().unwrap();

    conn.execute(format!("VACUUM INTO '{dest_path_str}'"))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();

    assert_eq!(run_integrity_check(&dest_conn), "ok");
    if !tmp_db.enable_mvcc {
        assert_eq!(source_hash.hash, compute_dbhash(&dest_db).hash);
    }

    let indexes: Vec<(String,)> = dest_conn.exec_rows(
        "SELECT name FROM sqlite_schema WHERE type = 'index' AND sql IS NOT NULL ORDER BY name",
    );
    assert_eq!(indexes.len(), 2);
    assert_eq!(indexes[0].0, "idx_a");
    assert_eq!(indexes[1].0, "idx_b");

    let count: Vec<(i64,)> = dest_conn.exec_rows("SELECT COUNT(*) FROM t");
    assert_eq!(count[0].0, 30);

    let eqp_a: Vec<(i64, i64, i64, String)> =
        dest_conn.exec_rows("EXPLAIN QUERY PLAN SELECT id, a FROM t WHERE a = 'val_15'");
    assert_that!(eqp_a)
        .described_as("expected lookup by a to use idx_a")
        .uses_index("idx_a");
    let row: Vec<(i64, String)> = dest_conn.exec_rows("SELECT id, a FROM t WHERE a = 'val_15'");
    assert_eq!(row, vec![(15, "val_15".to_string())]);
    let row: Vec<(i64, String)> =
        dest_conn.exec_rows("SELECT id, a FROM t INDEXED BY idx_a WHERE a = 'val_15'");
    assert_eq!(row, vec![(15, "val_15".to_string())]);

    let eqp_b: Vec<(i64, i64, i64, String)> =
        dest_conn.exec_rows("EXPLAIN QUERY PLAN SELECT id, b FROM t WHERE b = 20");
    assert_that!(eqp_b)
        .described_as("expected lookup by b to use idx_b")
        .uses_index("idx_b");
    let row: Vec<(i64, i64)> = dest_conn.exec_rows("SELECT id, b FROM t WHERE b = 20");
    assert_eq!(row, vec![(20, 20)]);
    let row: Vec<(i64, i64)> =
        dest_conn.exec_rows("SELECT id, b FROM t INDEXED BY idx_b WHERE b = 20");
    assert_eq!(row, vec![(20, 20)]);

    Ok(())
}

/// VACUUM INTO must copy storage-backed internal tables such as sqlite_stat1.
#[turso_macros::test]
fn test_vacuum_into_preserves_sqlite_stat1(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, category TEXT, value INTEGER)")?;
    conn.execute("CREATE INDEX idx_t_category_value ON t(category, value)")?;
    for i in 0..50 {
        let category = if i % 2 == 0 { "even" } else { "odd" };
        conn.execute(format!(
            "INSERT INTO t VALUES ({i}, '{category}', {})",
            i * 10
        ))?;
    }
    conn.execute("ANALYZE")?;

    let source_stats: Vec<(String, String, String)> =
        conn.exec_rows("SELECT tbl, COALESCE(idx, ''), stat FROM sqlite_stat1 ORDER BY tbl, idx");
    assert!(
        !source_stats.is_empty(),
        "ANALYZE should populate sqlite_stat1"
    );
    let hash_opts = turso_dbhash::DbHashOptions {
        table_filter: Some("t".to_string()),
        ..Default::default()
    };
    let source_hash =
        compute_dbhash_with_options_and_database_opts(&tmp_db, &hash_opts, tmp_db.db_opts);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("sqlite_stat1.db");
    conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;
    let dest_db = TempDatabase::new_with_existent_with_opts(&dest_path, tmp_db.db_opts);
    let dest_conn = dest_db.connect_limbo();
    assert_eq!(run_integrity_check(&dest_conn), "ok");
    assert_eq!(
        source_hash.hash,
        compute_dbhash_with_options_and_database_opts(&dest_db, &hash_opts, tmp_db.db_opts).hash
    );
    let dest_stats: Vec<(String, String, String)> = dest_conn
        .exec_rows("SELECT tbl, COALESCE(idx, ''), stat FROM sqlite_stat1 ORDER BY tbl, idx");
    assert_eq!(dest_stats, source_stats);

    let count: Vec<(i64,)> = dest_conn.exec_rows("SELECT COUNT(*) FROM t WHERE category = 'even'");
    assert_eq!(count, vec![(25,)]);

    Ok(())
}

/// VACUUM INTO must preserve generated column values.
/// Generated columns are excluded from the data-copy column list (they're
/// computed, not stored), but the destination schema includes them and the
/// values should be recomputed correctly from the copied base columns.
#[test]
fn test_vacuum_into_preserves_generated_columns() -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let opts = turso_core::DatabaseOpts::new();
    let tmp_db = TempDatabase::builder().with_opts(opts).build();
    let conn = tmp_db.connect_limbo();

    conn.execute(
        "CREATE TABLE t (
            a INTEGER,
            b INTEGER,
            c INTEGER GENERATED ALWAYS AS (a + b) VIRTUAL
        )",
    )?;
    conn.execute("INSERT INTO t (a, b) VALUES (10, 20)")?;
    conn.execute("INSERT INTO t (a, b) VALUES (100, 200)")?;

    // Verify generated column works on source
    let source_rows: Vec<(i64, i64, i64)> = conn.exec_rows("SELECT a, b, c FROM t ORDER BY a");
    assert_eq!(source_rows, vec![(10, 20, 30), (100, 200, 300)]);
    let source_hash = compute_dbhash_with_database_opts(&tmp_db, opts);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("gencol.db");
    let dest_path_str = dest_path.to_str().unwrap();

    conn.execute(format!("VACUUM INTO '{dest_path_str}'"))?;

    let dest_db = TempDatabase::new_with_existent_with_opts(&dest_path, opts);
    let dest_conn = dest_db.connect_limbo();

    assert_eq!(run_integrity_check(&dest_conn), "ok");
    assert_eq!(
        source_hash.hash,
        compute_dbhash_with_database_opts(&dest_db, opts).hash
    );

    // Generated column values should be recomputed correctly on destination
    let dest_rows: Vec<(i64, i64, i64)> = dest_conn.exec_rows("SELECT a, b, c FROM t ORDER BY a");
    assert_eq!(dest_rows, vec![(10, 20, 30), (100, 200, 300)]);

    Ok(())
}

/// VACUUM INTO with generated columns that reference the rowid
/// alias, after deletes that create gaps. Verifies that rowid values are preserved
/// and the generated column recomputes correctly from the rowid on the destination.
#[test]
fn test_vacuum_into_generated_column_with_rowid_and_deletes() -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let opts = turso_core::DatabaseOpts::new();
    let tmp_db = TempDatabase::builder().with_opts(opts).build();
    let conn = tmp_db.connect_limbo();

    // id is INTEGER PRIMARY KEY (rowid alias), label is generated from id
    conn.execute(
        "CREATE TABLE t (
            id INTEGER PRIMARY KEY,
            name TEXT,
            label TEXT GENERATED ALWAYS AS ('item_' || id) VIRTUAL
        )",
    )?;
    conn.execute("INSERT INTO t (id, name) VALUES (1, 'a')")?;
    conn.execute("INSERT INTO t (id, name) VALUES (2, 'b')")?;
    conn.execute("INSERT INTO t (id, name) VALUES (3, 'c')")?;
    conn.execute("INSERT INTO t (id, name) VALUES (4, 'd')")?;
    conn.execute("INSERT INTO t (id, name) VALUES (5, 'e')")?;

    // Delete some rows to create gaps in rowid space
    conn.execute("DELETE FROM t WHERE id IN (2, 4)")?;

    // Source should have rows 1, 3, 5 with correct generated labels
    let source_rows: Vec<(i64, String, String)> =
        conn.exec_rows("SELECT id, name, label FROM t ORDER BY id");
    assert_eq!(
        source_rows,
        vec![
            (1, "a".to_string(), "item_1".to_string()),
            (3, "c".to_string(), "item_3".to_string()),
            (5, "e".to_string(), "item_5".to_string()),
        ]
    );
    let source_hash = compute_dbhash_with_database_opts(&tmp_db, opts);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("gencol_rowid.db");
    let dest_path_str = dest_path.to_str().unwrap();

    conn.execute(format!("VACUUM INTO '{dest_path_str}'"))?;

    let dest_db = TempDatabase::new_with_existent_with_opts(&dest_path, opts);
    let dest_conn = dest_db.connect_limbo();

    assert_eq!(run_integrity_check(&dest_conn), "ok");
    assert_eq!(
        source_hash.hash,
        compute_dbhash_with_database_opts(&dest_db, opts).hash
    );

    // Rowids must be preserved (not compacted), and generated labels must match
    let dest_rows: Vec<(i64, String, String)> =
        dest_conn.exec_rows("SELECT id, name, label FROM t ORDER BY id");
    assert_eq!(source_rows, dest_rows);

    Ok(())
}

/// VACUUM INTO must preserve AUTOINCREMENT counters so that new inserts
/// on both source and destination get the same next rowid, and the
/// destination's `sqlite_sequence` row mirrors the source watermark.
#[turso_macros::test(mvcc)]
fn test_vacuum_into_preserves_autoincrement_counter(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, val TEXT)")?;
    conn.execute("INSERT INTO t (val) VALUES ('a')")?;
    conn.execute("INSERT INTO t (val) VALUES ('b')")?;
    conn.execute("INSERT INTO t (val) VALUES ('c')")?;
    // Delete the newest rows so the counter is above max(id) - AUTOINCREMENT should never reuse rowids
    conn.execute("DELETE FROM t WHERE id >= 2")?;
    let source_seq: Vec<(String, i64)> =
        conn.exec_rows("SELECT name, seq FROM sqlite_sequence WHERE name = 't'");
    assert_eq!(source_seq, vec![("t".to_string(), 3)]);
    let source_hash = compute_dbhash(&tmp_db);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("autoincr.db");
    conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;

    let dest_db = TempDatabase::new_with_existent_with_opts(&dest_path, tmp_db.db_opts);
    let dest_conn = dest_db.connect_limbo();
    assert_eq!(run_integrity_check(&dest_conn), "ok");

    // Destination's sqlite_sequence carries the same watermark.
    let dest_seq: Vec<(String, i64)> =
        dest_conn.exec_rows("SELECT name, seq FROM sqlite_sequence WHERE name = 't'");
    assert_eq!(dest_seq, source_seq);
    if tmp_db.enable_mvcc {
        let dest_counter: Vec<(i64, i64)> = dest_conn.exec_rows(
            "SELECT value, is_called FROM __turso_internal_seq___turso_internal_autoincrement_t",
        );
        assert_eq!(dest_counter, vec![(3, 1)]);
    }

    // Insert a new row on the source - should get id=4 (not 2, because AUTOINCREMENT)
    conn.execute("INSERT INTO t (val) VALUES ('d')")?;
    let source_new: Vec<(i64, String)> = conn.exec_rows("SELECT id, val FROM t WHERE val = 'd'");
    assert_eq!(source_new, vec![(4, "d".to_string())]);

    // dbhash equivalence holds for non-MVCC; MVCC's version pages make
    // the file-level hash unstable but the logical contract above
    // (sqlite_sequence + next-rowid assignment) is what matters.
    if !tmp_db.enable_mvcc {
        assert_eq!(source_hash.hash, compute_dbhash(&dest_db).hash);
    }
    dest_conn.execute("INSERT INTO t (val) VALUES ('d')")?;
    let dest_new: Vec<(i64, String)> = dest_conn.exec_rows("SELECT id, val FROM t WHERE val = 'd'");
    assert_eq!(
        dest_new, source_new,
        "AUTOINCREMENT counter should produce the same next rowid on both databases"
    );

    Ok(())
}

/// Plain VACUUM must leave the AUTOINCREMENT counter exactly as it was. On an
/// MVCC database the counter's backing table must keep a single row.
#[turso_macros::test(mvcc)]
fn test_vacuum_preserves_autoincrement_counter(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, val TEXT)")?;
    conn.execute("INSERT INTO t (val) VALUES ('a'), ('b'), ('c')")?;
    conn.execute("DELETE FROM t WHERE id >= 2")?;
    checkpoint_if_mvcc(&tmp_db, &conn)?;

    conn.execute("VACUUM")?;
    assert_eq!(run_integrity_check(&conn), "ok");

    let seq: Vec<(String, i64)> = conn.exec_rows("SELECT name, seq FROM sqlite_sequence");
    assert_eq!(seq, vec![("t".to_string(), 3)]);
    if tmp_db.enable_mvcc {
        let counter: Vec<(i64, i64)> = conn.exec_rows(
            "SELECT value, is_called FROM __turso_internal_seq___turso_internal_autoincrement_t",
        );
        assert_eq!(counter, vec![(3, 1)]);
    }
    conn.execute("INSERT INTO t (val) VALUES ('d')")?;
    assert_eq!(scalar_i64(&conn, "SELECT id FROM t WHERE val = 'd'"), 4);

    Ok(())
}

/// VACUUM INTO preserves custom index-method indexes by replaying the
/// user-visible custom index after copying table data. The index method then
/// recreates and backfills its backing storage from destination rows.
#[turso_macros::test]
fn test_vacuum_into_preserves_custom_index_method(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE vectors (id INTEGER PRIMARY KEY, label TEXT, embedding BLOB)")?;
    conn.execute("CREATE INDEX vec_idx ON vectors USING toy_vector_sparse_ivf (embedding)")?;
    conn.execute("INSERT INTO vectors VALUES (1, 'cat', vector32_sparse('[1, 0, 0, 0]'))")?;
    conn.execute("INSERT INTO vectors VALUES (2, 'dog', vector32_sparse('[0, 1, 0, 0]'))")?;
    conn.execute("INSERT INTO vectors VALUES (3, 'fish', vector32_sparse('[0, 0, 1, 0]'))")?;
    let hash_opts = turso_dbhash::DbHashOptions {
        table_filter: Some("vectors".to_string()),
        ..Default::default()
    };
    let source_hash =
        compute_dbhash_with_options_and_database_opts(&tmp_db, &hash_opts, tmp_db.db_opts);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vectors.db");
    conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;
    let dest_db = TempDatabase::new_with_existent_with_opts(&dest_path, tmp_db.db_opts);
    let dest_conn = dest_db.connect_limbo();
    assert_eq!(
        source_hash.hash,
        compute_dbhash_with_options_and_database_opts(&dest_db, &hash_opts, tmp_db.db_opts).hash
    );

    let indexes: Vec<(String,)> = dest_conn.exec_rows(
        "SELECT name FROM sqlite_schema WHERE type = 'index' AND tbl_name = 'vectors' ORDER BY name",
    );
    assert_eq!(
        indexes,
        vec![
            ("vec_idx".to_string(),),
            ("vec_idx_inverted_index".to_string(),),
            ("vec_idx_stats".to_string(),),
        ],
    );

    let eqp: Vec<(i64, i64, i64, String)> = dest_conn.exec_rows(
        "EXPLAIN QUERY PLAN \
         SELECT id, label, vector_distance_jaccard(embedding, vector32_sparse('[1, 0, 0, 0]')) AS distance \
         FROM vectors ORDER BY distance LIMIT 1",
    );
    assert!(
        eqp.iter()
            .any(|(_, _, _, detail)| detail.contains("INDEX METHOD")),
        "nearest-neighbor query should use custom index method, got plan: {eqp:?}",
    );

    let nearest: Vec<(i64, String, f64)> = dest_conn.exec_rows(
        "SELECT id, label, vector_distance_jaccard(embedding, vector32_sparse('[1, 0, 0, 0]')) AS distance \
         FROM vectors ORDER BY distance LIMIT 1",
    );
    assert_eq!(nearest.len(), 1);
    assert_eq!(nearest[0].0, 1);
    assert_eq!(nearest[0].1, "cat");
    assert!(nearest[0].2.abs() < 1e-9);

    Ok(())
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_vacuum_into_preserves_fts_index(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE articles(id INTEGER PRIMARY KEY, title TEXT, body TEXT)")?;
    conn.execute("CREATE INDEX fts_articles ON articles USING fts (title, body)")?;
    conn.execute("INSERT INTO articles VALUES (1, 'Database Performance', 'Optimizing database queries is important for performance')")?;
    conn.execute("INSERT INTO articles VALUES (2, 'Web Development', 'Modern web applications use JavaScript and APIs')")?;
    conn.execute("INSERT INTO articles VALUES (3, 'Database Design', 'Good database design leads to better performance')")?;
    conn.execute("INSERT INTO articles VALUES (4, 'API Development', 'RESTful APIs are common in web services')")?;

    let source_database_matches: Vec<(i64,)> = conn
        .exec_rows("SELECT id FROM articles WHERE fts_match(title, body, 'database') ORDER BY id");
    assert_eq!(source_database_matches, vec![(1,), (3,)]);
    let hash_opts = turso_dbhash::DbHashOptions {
        table_filter: Some("articles".to_string()),
        ..Default::default()
    };
    let source_hash =
        compute_dbhash_with_options_and_database_opts(&tmp_db, &hash_opts, tmp_db.db_opts);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("fts_vacuumed.db");
    conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;
    let dest_db = TempDatabase::new_with_existent_with_opts(&dest_path, tmp_db.db_opts);
    let dest_conn = dest_db.connect_limbo();
    assert_eq!(
        source_hash.hash,
        compute_dbhash_with_options_and_database_opts(&dest_db, &hash_opts, tmp_db.db_opts).hash
    );

    let dest_database_matches: Vec<(i64,)> = dest_conn
        .exec_rows("SELECT id FROM articles WHERE fts_match(title, body, 'database') ORDER BY id");
    assert_eq!(dest_database_matches, source_database_matches);

    let dest_web_matches: Vec<(i64,)> = dest_conn
        .exec_rows("SELECT id FROM articles WHERE fts_match(title, body, 'web') ORDER BY id");
    assert_eq!(dest_web_matches, vec![(2,), (4,)]);

    let eqp: Vec<(i64, i64, i64, String)> = dest_conn.exec_rows(
        "EXPLAIN QUERY PLAN \
         SELECT id FROM articles WHERE fts_match(title, body, 'database')",
    );
    assert!(
        eqp.iter()
            .any(|(_, _, _, detail)| detail.contains("INDEX METHOD")),
        "FTS query should use an index method after VACUUM INTO, got plan: {eqp:?}",
    );

    dest_conn.execute(
        "INSERT INTO articles VALUES (5, 'Vacuum Export', 'Full text search stays usable after vacuum')",
    )?;
    let dest_vacuum_matches: Vec<(i64,)> = dest_conn
        .exec_rows("SELECT id FROM articles WHERE fts_match(title, body, 'vacuum') ORDER BY id");
    assert_eq!(dest_vacuum_matches, vec![(5,)]);

    Ok(())
}

/// Test VACUUM INTO preserves vector data stored as blobs (without a vector index).
/// Verifies that vector32() encoded blobs survive the vacuum round-trip
/// and produce the same distance calculations on the destination.
#[turso_macros::test]
fn test_vacuum_into_preserves_vector_blobs(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE vectors (id INTEGER PRIMARY KEY, label TEXT, embedding BLOB)")?;
    conn.execute("INSERT INTO vectors VALUES (1, 'cat', vector32('[1.0, 0.0, 0.0, 0.0]'))")?;
    conn.execute("INSERT INTO vectors VALUES (2, 'dog', vector32('[0.0, 1.0, 0.0, 0.0]'))")?;
    conn.execute("INSERT INTO vectors VALUES (3, 'fish', vector32('[0.0, 0.0, 1.0, 0.0]'))")?;
    let source_hash = compute_dbhash(&tmp_db);

    // Compute a distance on the source for comparison
    let source_dist: Vec<(f64,)> = conn.exec_rows(
        "SELECT vector_distance_cos(
            (SELECT embedding FROM vectors WHERE id = 1),
            (SELECT embedding FROM vectors WHERE id = 2)
        )",
    );

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vectors.db");
    let dest_path_str = dest_path.to_str().unwrap();

    conn.execute(format!("VACUUM INTO '{dest_path_str}'"))?;

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();

    assert_eq!(run_integrity_check(&dest_conn), "ok");
    assert_eq!(source_hash.hash, compute_dbhash(&dest_db).hash);

    let count: Vec<(i64,)> = dest_conn.exec_rows("SELECT COUNT(*) FROM vectors");
    assert_eq!(count[0].0, 3);

    // Verify vector distance matches source - confirms blobs survived intact
    let dest_dist: Vec<(f64,)> = dest_conn.exec_rows(
        "SELECT vector_distance_cos(
            (SELECT embedding FROM vectors WHERE id = 1),
            (SELECT embedding FROM vectors WHERE id = 2)
        )",
    );
    assert_eq!(source_dist, dest_dist);

    Ok(())
}

// ---------------------------------------------------------------------------
// Plain VACUUM tests
// ---------------------------------------------------------------------------

/// Plain VACUUM must preserve generated column values.
#[test]
fn test_plain_vacuum_preserves_generated_columns() -> anyhow::Result<()> {
    let tmp_db = TempDatabase::new_empty();
    let conn = tmp_db.connect_limbo();

    conn.execute(
        "CREATE TABLE t (
            a INTEGER,
            b INTEGER,
            c INTEGER GENERATED ALWAYS AS (a + b) VIRTUAL
        )",
    )?;
    conn.execute("INSERT INTO t (a, b) VALUES (10, 20), (100, 200), (7, 8)")?;
    conn.execute("DELETE FROM t WHERE a = 7")?;

    let before_rows: Vec<(i64, i64, i64)> = conn.exec_rows("SELECT a, b, c FROM t ORDER BY a");
    assert_eq!(before_rows, vec![(10, 20, 30), (100, 200, 300)]);

    assert_plain_vacuum_preserves_content_hash(&tmp_db, &conn)?;

    let after_rows: Vec<(i64, i64, i64)> = conn.exec_rows("SELECT a, b, c FROM t ORDER BY a");
    assert_eq!(after_rows, before_rows);
    assert_eq!(run_integrity_check(&conn), "ok");
    assert_plain_vacuum_folded_into_db_file(&tmp_db, &conn);

    Ok(())
}

/// CREATE TABLE rejects AUTOINCREMENT on a key not declared INTEGER PRIMARY KEY,
/// but a database written before that check can have one. VACUUM must keep such
/// a table.
#[test]
fn test_vacuum_keeps_a_table_with_autoincrement_on_int_primary_key() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let db_path = dir.path().join("autoincrement_on_int.db");
    let stored_sql = "CREATE TABLE t (id INT PRIMARY KEY AUTOINCREMENT, v)";
    {
        let sqlite_conn = SqliteConnection::open(&db_path)?;
        sqlite_conn.execute_batch(
            "CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, v);
             INSERT INTO t (v) VALUES (1);
             PRAGMA writable_schema = ON;",
        )?;
        sqlite_conn.execute(
            "UPDATE sqlite_schema SET sql = ?1 WHERE name = 't'",
            [stored_sql],
        )?;
    }
    let tmp_db = TempDatabase::new_with_existent(&db_path);
    let conn = tmp_db.connect_limbo();

    conn.execute("VACUUM")?;

    let rows: Vec<(i64,)> = conn.exec_rows("SELECT v FROM t");
    assert_eq!(rows, vec![(1,)]);
    let schema: Vec<(String,)> = conn.exec_rows("SELECT sql FROM sqlite_schema WHERE name = 't'");
    assert_eq!(schema, vec![(stored_sql.to_string(),)]);
    Ok(())
}

/// Plain VACUUM reparses the main schema only; an initialized temp schema on
/// the same connection must remain usable across the reload.
#[turso_macros::test]
fn test_plain_vacuum_keeps_temp_schema_on_same_connection(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE main_t(id INTEGER PRIMARY KEY, payload TEXT)")?;
    for id in 0..80 {
        conn.execute(format!(
            "INSERT INTO main_t VALUES({id}, '{}')",
            "m".repeat(180)
        ))?;
    }
    conn.execute("DELETE FROM main_t WHERE id >= 20")?;

    conn.execute("CREATE TEMP TABLE temp_ids(id INTEGER PRIMARY KEY, note TEXT)")?;
    conn.execute("INSERT INTO temp.temp_ids VALUES (1, 'one'), (2, 'two')")?;

    assert_plain_vacuum_preserves_content_hash(&tmp_db, &conn)?;

    let temp_rows: Vec<(i64, String)> =
        conn.exec_rows("SELECT id, note FROM temp.temp_ids ORDER BY id");
    assert_eq!(
        temp_rows,
        vec![(1, "one".to_string()), (2, "two".to_string())]
    );
    assert_eq!(scalar_i64(&conn, "SELECT COUNT(*) FROM main_t"), 20);
    assert_eq!(run_integrity_check(&conn), "ok");
    assert_plain_vacuum_folded_into_db_file(&tmp_db, &conn);

    conn.execute("INSERT INTO temp.temp_ids VALUES (3, 'three')")?;
    assert_eq!(scalar_i64(&conn, "SELECT COUNT(*) FROM temp.temp_ids"), 3);

    Ok(())
}

/// Plain VACUUM must preserve hidden rowid values for ordinary rowid tables.
#[turso_macros::test(mvcc)]
fn test_plain_vacuum_preserves_rowid_for_rowid_tables(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t (a TEXT)")?;
    conn.execute("INSERT INTO t(rowid, a) VALUES(5, 'x')")?;
    conn.execute("INSERT INTO t(rowid, a) VALUES(42, 'y')")?;

    run_plain_vacuum_and_assert_round_trip(&tmp_db, &conn)?;

    let rows: Vec<(i64, String)> = conn.exec_rows("SELECT rowid, a FROM t ORDER BY rowid");
    assert_eq!(rows, vec![(5, "x".to_string()), (42, "y".to_string())]);

    Ok(())
}

/// Plain VACUUM must preserve hidden rowid values when the visible `rowid`
/// column name is shadowed by a real column.
#[turso_macros::test(mvcc)]
fn test_plain_vacuum_preserves_rowid_when_rowid_alias_is_shadowed(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t (rowid TEXT, a TEXT)")?;
    conn.execute("INSERT INTO t(_rowid_, rowid, a) VALUES(77, 'visible', 'x')")?;

    run_plain_vacuum_and_assert_round_trip(&tmp_db, &conn)?;

    let rows: Vec<(i64, String, String)> =
        conn.exec_rows("SELECT _rowid_, rowid, a FROM t ORDER BY _rowid_");
    assert_eq!(rows, vec![(77, "visible".to_string(), "x".to_string())]);

    Ok(())
}

/// Plain VACUUM must succeed when all three hidden rowid aliases are shadowed
/// by user columns.
#[turso_macros::test(mvcc)]
fn test_plain_vacuum_when_all_rowid_aliases_are_shadowed(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t (rowid TEXT, _rowid_ TEXT, oid TEXT, a TEXT)")?;
    conn.execute("INSERT INTO t(rowid, _rowid_, oid, a) VALUES('r1', 'u1', 'o1', 'x')")?;
    conn.execute("INSERT INTO t(rowid, _rowid_, oid, a) VALUES('r2', 'u2', 'o2', 'y')")?;

    run_plain_vacuum_and_assert_round_trip(&tmp_db, &conn)?;

    let rows: Vec<(String, String, String, String)> =
        conn.exec_rows("SELECT rowid, _rowid_, oid, a FROM t ORDER BY a");
    assert_eq!(
        rows,
        vec![
            (
                "r1".to_string(),
                "u1".to_string(),
                "o1".to_string(),
                "x".to_string()
            ),
            (
                "r2".to_string(),
                "u2".to_string(),
                "o2".to_string(),
                "y".to_string()
            ),
        ]
    );

    Ok(())
}

/// Plain VACUUM must preserve WITHOUT ROWID tables and their data.
#[turso_macros::test]
fn test_plain_vacuum_with_without_rowid(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    if conn
        .execute(
            "CREATE TABLE config (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TEXT
            ) WITHOUT ROWID",
        )
        .is_err()
    {
        return Ok(());
    }

    conn.execute("INSERT INTO config VALUES ('theme', 'dark', '2024-01-01')")?;
    conn.execute("INSERT INTO config VALUES ('language', 'en', '2024-01-02')")?;
    conn.execute("INSERT INTO config VALUES ('timezone', 'UTC', '2024-01-03')")?;

    conn.execute("CREATE TABLE regular (id INTEGER PRIMARY KEY, data TEXT)")?;
    conn.execute("INSERT INTO regular VALUES (1, 'test')")?;

    run_plain_vacuum_and_assert_round_trip(&tmp_db, &conn)?;

    let config_sql: Vec<(String,)> =
        conn.exec_rows("SELECT sql FROM sqlite_schema WHERE name = 'config'");
    assert!(
        config_sql[0].0.contains("WITHOUT ROWID"),
        "WITHOUT ROWID should be preserved in schema"
    );

    let config: Vec<(String, String, String)> =
        conn.exec_rows("SELECT key, value, updated_at FROM config ORDER BY key");
    assert_eq!(
        config,
        vec![
            (
                "language".to_string(),
                "en".to_string(),
                "2024-01-02".to_string()
            ),
            (
                "theme".to_string(),
                "dark".to_string(),
                "2024-01-01".to_string()
            ),
            (
                "timezone".to_string(),
                "UTC".to_string(),
                "2024-01-03".to_string()
            ),
        ]
    );

    let regular: Vec<(i64, String)> = conn.exec_rows("SELECT id, data FROM regular");
    assert_eq!(regular, vec![(1, "test".to_string())]);

    Ok(())
}

#[turso_macros::test(mvcc)]
fn test_plain_vacuum_with_strict_table(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute(
        "CREATE TABLE users (
            id INTEGER PRIMARY KEY,
            email TEXT NOT NULL,
            username TEXT NOT NULL,
            score INTEGER
        ) STRICT",
    )?;
    conn.execute("CREATE UNIQUE INDEX idx_users_email ON users (email)")?;
    conn.execute("CREATE INDEX idx_users_username ON users (username)")?;
    conn.execute("CREATE INDEX idx_users_score ON users (score)")?;

    conn.execute("INSERT INTO users VALUES (1, 'alice@example.com', 'alice', 100)")?;
    conn.execute("INSERT INTO users VALUES (2, 'bob@example.com', 'bob', 200)")?;
    conn.execute("INSERT INTO users VALUES (3, 'charlie@example.com', 'charlie', 150)")?;

    run_plain_vacuum_and_assert_round_trip(&tmp_db, &conn)?;

    let rows: Vec<(i64, String, String, i64)> =
        conn.exec_rows("SELECT id, email, username, score FROM users ORDER BY id");
    assert_eq!(
        rows,
        vec![
            (1, "alice@example.com".to_string(), "alice".to_string(), 100),
            (2, "bob@example.com".to_string(), "bob".to_string(), 200),
            (
                3,
                "charlie@example.com".to_string(),
                "charlie".to_string(),
                150
            ),
        ]
    );

    let indexes: Vec<(String,)> = conn.exec_rows(
        "SELECT name FROM sqlite_schema WHERE type = 'index' AND tbl_name = 'users' ORDER BY name",
    );
    assert_eq!(indexes.len(), 3);
    assert_eq!(indexes[0].0, "idx_users_email");
    assert_eq!(indexes[1].0, "idx_users_score");
    assert_eq!(indexes[2].0, "idx_users_username");

    assert!(
        conn.execute("INSERT INTO users VALUES (4, 'alice@example.com', 'alice2', 50)")
            .is_err(),
        "Unique index should reject duplicate email"
    );

    Ok(())
}

#[turso_macros::test]
fn test_plain_vacuum_with_strict_without_rowid(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute(
        "CREATE TABLE settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at INTEGER
            ) STRICT, WITHOUT ROWID",
    )?;

    conn.execute("INSERT INTO settings VALUES ('theme', 'dark', 1704067200)")?;
    conn.execute("INSERT INTO settings VALUES ('language', 'en', 1704153600)")?;
    conn.execute("INSERT INTO settings VALUES ('timezone', 'UTC', 1704240000)")?;

    run_plain_vacuum_and_assert_round_trip(&tmp_db, &conn)?;

    let settings_sql: Vec<(String,)> =
        conn.exec_rows("SELECT sql FROM sqlite_schema WHERE name = 'settings'");
    assert!(
        settings_sql[0].0.contains("STRICT"),
        "STRICT should be preserved in schema"
    );
    assert!(
        settings_sql[0].0.contains("WITHOUT ROWID"),
        "WITHOUT ROWID should be preserved in schema"
    );

    let rows: Vec<(String, String, i64)> =
        conn.exec_rows("SELECT key, value, updated_at FROM settings ORDER BY key");
    assert_eq!(
        rows,
        vec![
            ("language".to_string(), "en".to_string(), 1704153600),
            ("theme".to_string(), "dark".to_string(), 1704067200),
            ("timezone".to_string(), "UTC".to_string(), 1704240000),
        ]
    );

    assert!(
        conn.execute("INSERT INTO settings VALUES ('test', 123, 'not_an_int')")
            .is_err(),
        "STRICT should reject wrong types"
    );

    Ok(())
}

#[turso_macros::test(mvcc)]
fn test_plain_vacuum_with_multiple_strict_tables(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute(
        "CREATE TABLE orders (
            id INTEGER PRIMARY KEY,
            customer_id INTEGER NOT NULL,
            total REAL NOT NULL
        ) STRICT",
    )?;

    conn.execute(
        "CREATE TABLE order_items (
            id INTEGER PRIMARY KEY,
            order_id INTEGER NOT NULL,
            product_name TEXT NOT NULL,
            quantity INTEGER NOT NULL,
            price REAL NOT NULL
        ) STRICT",
    )?;

    conn.execute("CREATE TABLE logs (id INTEGER PRIMARY KEY, message TEXT)")?;

    conn.execute("INSERT INTO orders VALUES (1, 100, 59.97)")?;
    conn.execute("INSERT INTO orders VALUES (2, 101, 29.99)")?;

    conn.execute("INSERT INTO order_items VALUES (1, 1, 'Widget', 2, 19.99)")?;
    conn.execute("INSERT INTO order_items VALUES (2, 1, 'Gadget', 1, 19.99)")?;
    conn.execute("INSERT INTO order_items VALUES (3, 2, 'Gizmo', 3, 9.99)")?;

    conn.execute("INSERT INTO logs VALUES (1, 'Order 1 created')")?;

    run_plain_vacuum_and_assert_round_trip(&tmp_db, &conn)?;

    let orders_sql: Vec<(String,)> =
        conn.exec_rows("SELECT sql FROM sqlite_schema WHERE name = 'orders'");
    assert!(orders_sql[0].0.contains("STRICT"));

    let order_items_sql: Vec<(String,)> =
        conn.exec_rows("SELECT sql FROM sqlite_schema WHERE name = 'order_items'");
    assert!(order_items_sql[0].0.contains("STRICT"));

    let order_rows: Vec<(i64, i64, f64)> =
        conn.exec_rows("SELECT id, customer_id, total FROM orders ORDER BY id");
    assert_eq!(order_rows, vec![(1, 100, 59.97), (2, 101, 29.99)]);

    let item_rows: Vec<(i64, i64, String, i64, f64)> = conn.exec_rows(
        "SELECT id, order_id, product_name, quantity, price FROM order_items ORDER BY id",
    );
    assert_eq!(
        item_rows,
        vec![
            (1, 1, "Widget".to_string(), 2, 19.99),
            (2, 1, "Gadget".to_string(), 1, 19.99),
            (3, 2, "Gizmo".to_string(), 3, 9.99),
        ]
    );

    let log_rows: Vec<(i64, String)> = conn.exec_rows("SELECT id, message FROM logs");
    assert_eq!(log_rows, vec![(1, "Order 1 created".to_string())]);

    assert!(
        conn.execute("INSERT INTO orders VALUES ('oops', 999, 1.0)")
            .is_err(),
        "STRICT tables should continue rejecting wrong types after plain VACUUM"
    );

    Ok(())
}

/// Plain VACUUM preserves indexes (queries using them still work).
#[turso_macros::test(init_sql = "CREATE TABLE t1(a INTEGER PRIMARY KEY, b TEXT);")]
fn test_plain_vacuum_preserves_indexes(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE INDEX idx_t1_b ON t1(b)")?;
    conn.execute("INSERT INTO t1 VALUES(1, 'alpha')")?;
    conn.execute("INSERT INTO t1 VALUES(2, 'beta')")?;
    conn.execute("INSERT INTO t1 VALUES(3, 'gamma')")?;
    conn.execute("DELETE FROM t1 WHERE a = 2")?;
    run_plain_vacuum_and_assert_round_trip(&tmp_db, &conn)?;

    let indexes: Vec<(String,)> = conn.exec_rows(
        "SELECT name FROM sqlite_schema WHERE type = 'index' AND tbl_name = 't1' ORDER BY name",
    );
    assert_eq!(indexes, vec![("idx_t1_b".to_string(),)]);

    let eqp: Vec<(i64, i64, i64, String)> = conn
        .exec_rows("EXPLAIN QUERY PLAN SELECT a, b FROM t1 INDEXED BY idx_t1_b WHERE b = 'gamma'");
    assert!(
        eqp.iter()
            .any(|(_, _, _, detail)| detail.contains("INDEX") && detail.contains("idx_t1_b")),
        "expected lookup to use idx_t1_b after plain VACUUM, got plan: {eqp:?}",
    );

    let rows: Vec<(i64, String)> =
        conn.exec_rows("SELECT a, b FROM t1 INDEXED BY idx_t1_b WHERE b = 'gamma'");
    assert_eq!(rows, vec![(3, "gamma".to_string())]);

    Ok(())
}

/// Earlier Turso versions accepted `CREATE INDEX i ON t(t.a + 1)`, which new
/// `CREATE INDEX` statements reject. VACUUM replays the stored index SQL, so it
/// must still copy such an index.
#[test]
fn test_vacuum_keeps_index_with_qualified_column() -> anyhow::Result<()> {
    let temp_dir = TempDir::new()?;
    let db_path = temp_dir.path().join("qualified-index.db");
    let sqlite_conn = SqliteConnection::open(&db_path)?;
    sqlite_conn.execute_batch(
        "CREATE TABLE t(a, b);
         CREATE INDEX i ON t(a + 1);
         INSERT INTO t VALUES (1, 2), (5, 6);
         PRAGMA writable_schema = ON;
         UPDATE sqlite_schema SET sql = 'CREATE INDEX i ON t(t.a + 1)' WHERE name = 'i';",
    )?;
    drop(sqlite_conn);
    let tmp_db = TempDatabase::new_with_existent(&db_path);
    let conn = tmp_db.connect_limbo();

    let dest_path = temp_dir.path().join("qualified-index-dest.db");
    conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;
    conn.execute("VACUUM")?;
    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();

    for conn in [&conn, &dest_conn] {
        assert_eq!(run_integrity_check(conn), "ok");
        let rows: Vec<(i64,)> = conn.exec_rows("SELECT b FROM t INDEXED BY i WHERE a + 1 = 6");
        assert_eq!(rows, vec![(6,)]);
    }
    Ok(())
}

/// Plain VACUUM must preserve `sqlite_stat1` rows produced by ANALYZE.
#[turso_macros::test(mvcc)]
fn test_plain_vacuum_preserves_sqlite_stat1(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, category TEXT, value INTEGER)")?;
    conn.execute("CREATE INDEX idx_t_category_value ON t(category, value)")?;
    for i in 0..50 {
        let category = if i % 2 == 0 { "even" } else { "odd" };
        conn.execute(format!(
            "INSERT INTO t VALUES ({i}, '{category}', {})",
            i * 10
        ))?;
    }
    conn.execute("ANALYZE")?;

    let source_stats: Vec<(String, String, String)> =
        conn.exec_rows("SELECT tbl, COALESCE(idx, ''), stat FROM sqlite_stat1 ORDER BY tbl, idx");
    assert!(
        !source_stats.is_empty(),
        "ANALYZE should populate sqlite_stat1"
    );

    run_plain_vacuum_and_assert_round_trip(&tmp_db, &conn)?;

    let dest_stats: Vec<(String, String, String)> =
        conn.exec_rows("SELECT tbl, COALESCE(idx, ''), stat FROM sqlite_stat1 ORDER BY tbl, idx");
    assert_eq!(dest_stats, source_stats);

    let count: Vec<(i64,)> = conn.exec_rows("SELECT COUNT(*) FROM t WHERE category = 'even'");
    assert_eq!(count, vec![(25,)]);

    Ok(())
}

/// Plain VACUUM must keep ANALYZE statistics loaded in the schema so the query
/// planner continues using them without running ANALYZE again.
#[turso_macros::test(mvcc)]
fn test_plain_vacuum_preserves_analyze_stats_for_planner(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    let conn2 = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t(a, b)")?;
    conn.execute("CREATE INDEX ia ON t(a)")?;
    conn.execute("CREATE INDEX ib ON t(b)")?;
    conn.execute(
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 2000) \
         INSERT INTO t SELECT 1, x FROM c",
    )?;
    conn.execute("ANALYZE")?;

    let plan_before: Vec<(i64, i64, i64, String)> =
        conn.exec_rows("EXPLAIN QUERY PLAN SELECT * FROM t WHERE a = 1 AND b > 5");
    assert!(
        plan_before
            .iter()
            .any(|(_, _, _, detail)| detail.contains("USING INDEX ib")),
        "expected planner to use ib before VACUUM, got: {plan_before:?}"
    );

    run_plain_vacuum_and_assert_round_trip(&tmp_db, &conn)?;

    assert!(
        conn.current_schema()
            .analyze_stats
            .table_stats(turso_core::namespace::NamespaceId::ROOT, "t")
            .is_some(),
        "expected connection schema to keep analyze_stats after VACUUM"
    );

    let plan_after: Vec<(i64, i64, i64, String)> =
        conn.exec_rows("EXPLAIN QUERY PLAN SELECT * FROM t WHERE a = 1 AND b > 5");
    assert!(
        plan_after
            .iter()
            .any(|(_, _, _, detail)| detail.contains("USING INDEX ib")),
        "expected planner to keep using ib after VACUUM, got: {plan_after:?}"
    );

    let plan_conn2: Vec<(i64, i64, i64, String)> =
        conn2.exec_rows("EXPLAIN QUERY PLAN SELECT * FROM t WHERE a = 1 AND b > 5");
    assert!(
        plan_conn2
            .iter()
            .any(|(_, _, _, detail)| detail.contains("USING INDEX ib")),
        "expected another connection to keep using ib after VACUUM, got: {plan_conn2:?}"
    );

    Ok(())
}

/// Plain VACUUM must stay best-effort when loading `sqlite_stat1`: a malformed
/// `sqlite_stat1` schema (for example created via `writable_schema`) must not
/// cause VACUUM to fail, matching SQLite.
#[turso_macros::test]
fn test_plain_vacuum_succeeds_with_malformed_sqlite_stat1(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let db_path = dir.path().join("malformed_stat1.db");
    {
        let sqlite = rusqlite::Connection::open(&db_path)?;
        sqlite.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE t(a);
             INSERT INTO t VALUES (1);
             ANALYZE;
             PRAGMA writable_schema = ON;
             UPDATE sqlite_schema
                SET sql = 'CREATE TABLE sqlite_stat1(only_one_col)'
              WHERE name = 'sqlite_stat1';
             PRAGMA writable_schema = OFF;",
        )?;
    }

    let db = TempDatabase::new_with_existent_with_opts(&db_path, tmp_db.db_opts);
    let conn = db.connect_limbo();
    conn.execute("VACUUM")?;
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT a FROM t");
    assert_eq!(rows, vec![(1,)]);

    Ok(())
}

/// Plain VACUUM must preserve custom index-method indexes on the source
/// connection after schema reload.
#[turso_macros::test]
fn test_plain_vacuum_preserves_custom_index_method(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE vectors (id INTEGER PRIMARY KEY, label TEXT, embedding BLOB)")?;
    conn.execute("CREATE INDEX vec_idx ON vectors USING toy_vector_sparse_ivf (embedding)")?;
    conn.execute("INSERT INTO vectors VALUES (1, 'cat', vector32_sparse('[1, 0, 0, 0]'))")?;
    conn.execute("INSERT INTO vectors VALUES (2, 'dog', vector32_sparse('[0, 1, 0, 0]'))")?;
    conn.execute("INSERT INTO vectors VALUES (3, 'fish', vector32_sparse('[0, 0, 1, 0]'))")?;
    let before_nearest: Vec<(i64, String, f64)> = conn.exec_rows(
        "SELECT id, label, vector_distance_jaccard(embedding, vector32_sparse('[1, 0, 0, 0]')) AS distance \
         FROM vectors ORDER BY distance LIMIT 1",
    );

    assert_plain_vacuum_preserves_content_hash(&tmp_db, &conn)?;

    let indexes: Vec<(String,)> = conn.exec_rows(
        "SELECT name FROM sqlite_schema WHERE type = 'index' AND tbl_name = 'vectors' ORDER BY name",
    );
    assert_eq!(
        indexes,
        vec![
            ("vec_idx".to_string(),),
            ("vec_idx_inverted_index".to_string(),),
            ("vec_idx_stats".to_string(),),
        ],
    );

    let eqp: Vec<(i64, i64, i64, String)> = conn.exec_rows(
        "EXPLAIN QUERY PLAN \
         SELECT id, label, vector_distance_jaccard(embedding, vector32_sparse('[1, 0, 0, 0]')) AS distance \
         FROM vectors ORDER BY distance LIMIT 1",
    );
    assert!(
        eqp.iter()
            .any(|(_, _, _, detail)| detail.contains("INDEX METHOD")),
        "nearest-neighbor query should use custom index method after plain VACUUM, got plan: {eqp:?}",
    );

    let nearest: Vec<(i64, String, f64)> = conn.exec_rows(
        "SELECT id, label, vector_distance_jaccard(embedding, vector32_sparse('[1, 0, 0, 0]')) AS distance \
         FROM vectors ORDER BY distance LIMIT 1",
    );
    assert_eq!(nearest, before_nearest);
    assert_plain_vacuum_folded_into_db_file(&tmp_db, &conn);

    Ok(())
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_plain_vacuum_preserves_fts_index(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE articles(id INTEGER PRIMARY KEY, title TEXT, body TEXT)")?;
    conn.execute("CREATE INDEX fts_articles ON articles USING fts (title, body)")?;
    conn.execute("INSERT INTO articles VALUES (1, 'Database Performance', 'Optimizing database queries is important for performance')")?;
    conn.execute("INSERT INTO articles VALUES (2, 'Web Development', 'Modern web applications use JavaScript and APIs')")?;
    conn.execute("INSERT INTO articles VALUES (3, 'Database Design', 'Good database design leads to better performance')")?;
    conn.execute("INSERT INTO articles VALUES (4, 'API Development', 'RESTful APIs are common in web services')")?;

    let before_database_matches: Vec<(i64,)> = conn
        .exec_rows("SELECT id FROM articles WHERE fts_match(title, body, 'database') ORDER BY id");

    assert_plain_vacuum_preserves_content_hash(&tmp_db, &conn)?;

    let after_database_matches: Vec<(i64,)> = conn
        .exec_rows("SELECT id FROM articles WHERE fts_match(title, body, 'database') ORDER BY id");
    assert_eq!(after_database_matches, before_database_matches);

    let web_matches: Vec<(i64,)> =
        conn.exec_rows("SELECT id FROM articles WHERE fts_match(title, body, 'web') ORDER BY id");
    assert_eq!(web_matches, vec![(2,), (4,)]);

    let eqp: Vec<(i64, i64, i64, String)> = conn.exec_rows(
        "EXPLAIN QUERY PLAN \
         SELECT id FROM articles WHERE fts_match(title, body, 'database')",
    );
    assert!(
        eqp.iter()
            .any(|(_, _, _, detail)| detail.contains("INDEX METHOD")),
        "FTS query should use an index method after plain VACUUM, got plan: {eqp:?}",
    );

    conn.execute(
        "INSERT INTO articles VALUES (5, 'Vacuum Export', 'Full text search stays usable after vacuum')",
    )?;
    let vacuum_matches: Vec<(i64,)> = conn
        .exec_rows("SELECT id FROM articles WHERE fts_match(title, body, 'vacuum') ORDER BY id");
    assert_eq!(vacuum_matches, vec![(5,)]);

    Ok(())
}

/// Plain VACUUM must preserve vector blobs stored as ordinary BLOB data.
#[turso_macros::test]
fn test_plain_vacuum_preserves_vector_blobs(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE vectors (id INTEGER PRIMARY KEY, label TEXT, embedding BLOB)")?;
    conn.execute("INSERT INTO vectors VALUES (1, 'cat', vector32('[1.0, 0.0, 0.0, 0.0]'))")?;
    conn.execute("INSERT INTO vectors VALUES (2, 'dog', vector32('[0.0, 1.0, 0.0, 0.0]'))")?;
    conn.execute("INSERT INTO vectors VALUES (3, 'fish', vector32('[0.0, 0.0, 1.0, 0.0]'))")?;

    let before_dist: Vec<(f64,)> = conn.exec_rows(
        "SELECT vector_distance_cos(
            (SELECT embedding FROM vectors WHERE id = 1),
            (SELECT embedding FROM vectors WHERE id = 2)
        )",
    );

    assert_plain_vacuum_preserves_content_hash(&tmp_db, &conn)?;

    let count: Vec<(i64,)> = conn.exec_rows("SELECT COUNT(*) FROM vectors");
    assert_eq!(count[0].0, 3);

    let after_dist: Vec<(f64,)> = conn.exec_rows(
        "SELECT vector_distance_cos(
            (SELECT embedding FROM vectors WHERE id = 1),
            (SELECT embedding FROM vectors WHERE id = 2)
        )",
    );
    assert_eq!(after_dist, before_dist);

    Ok(())
}

/// Plain VACUUM preserves views.
#[turso_macros::test(views, init_sql = "CREATE TABLE t1(a INTEGER PRIMARY KEY, b TEXT);")]
fn test_plain_vacuum_preserves_views(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE VIEW v1 AS SELECT * FROM t1 WHERE a > 1")?;
    conn.execute("INSERT INTO t1 VALUES(1, 'one')")?;
    conn.execute("INSERT INTO t1 VALUES(2, 'two')")?;
    conn.execute("INSERT INTO t1 VALUES(3, 'three')")?;
    conn.execute("DELETE FROM t1 WHERE a = 2")?;
    run_plain_vacuum_and_assert_round_trip(&tmp_db, &conn)?;

    let views: Vec<(String,)> =
        conn.exec_rows("SELECT name FROM sqlite_schema WHERE type = 'view' ORDER BY name");
    assert_eq!(views, vec![("v1".to_string(),)]);

    let rows: Vec<(i64, String)> = conn.exec_rows("SELECT a, b FROM v1 ORDER BY a");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0], (3, "three".into()));

    Ok(())
}

/// Each materialized view created by `create_materialized_view_fixture`,
/// with its defining query.
const MATERIALIZED_VIEW_FIXTURE: &[(&str, &str)] = &[
    ("v", "SELECT a, b FROM t WHERE b > 100"),
    (
        "vg",
        "SELECT g, count(*) AS n, sum(b) AS s, min(b) AS lo FROM t GROUP BY g",
    ),
    ("vj", "SELECT t.a, u.n FROM t JOIN u ON t.a = u.k"),
    ("vv", "SELECT g, n FROM vg WHERE n > 1"),
    ("vd", "SELECT DISTINCT g, b % 3 FROM t"),
];

/// Plain VACUUM keeps materialized views, their internal state tables, and
/// their maintenance working. VACUUM used to fail with "table
/// __turso_internal_dbsp_metadata_v2_v already exists", because it copied a
/// view's internal tables and then replayed the CREATE MATERIALIZED VIEW
/// that creates them.
///
/// VACUUM now rebuilds the views from the base tables, so the rowids of view
/// rows and internal state rows may change, as SQLite allows for tables
/// without an INTEGER PRIMARY KEY. The base tables must stay identical.
#[turso_macros::test(views)]
fn test_plain_vacuum_preserves_materialized_views(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    create_materialized_view_fixture(&conn)?;
    let base_tables_before = base_table_hashes(&tmp_db);
    let schema_before = normalized_schema_snapshot(&conn);
    conn.execute("VACUUM")?;
    assert_eq!(run_integrity_check(&conn), "ok");
    assert_eq!(base_table_hashes(&tmp_db), base_tables_before);
    assert_eq!(normalized_schema_snapshot(&conn), schema_before);
    assert_materialized_views_equal_their_queries(&conn);

    conn.execute("INSERT INTO t VALUES (1000, 2, 999)")?;
    conn.execute("DELETE FROM u WHERE k = 3")?;
    assert_materialized_views_equal_their_queries(&conn);
    drop(conn);

    let (_reopened, conn) = connect_existing_with_opts(&tmp_db.path, tmp_db.db_opts);
    assert_materialized_views_equal_their_queries(&conn);
    assert_eq!(run_integrity_check(&conn), "ok");
    Ok(())
}

/// VACUUM INTO writes a copy whose materialized views equal their queries and
/// keep being maintained.
#[turso_macros::test(views)]
fn test_vacuum_into_preserves_materialized_views(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    create_materialized_view_fixture(&conn)?;
    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuumed.db");
    conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;

    let (dest_db, dest_conn) = connect_existing_with_opts(&dest_path, tmp_db.db_opts);
    assert_eq!(run_integrity_check(&dest_conn), "ok");
    assert_eq!(base_table_hashes(&dest_db), base_table_hashes(&tmp_db));
    assert_eq!(
        normalized_schema_snapshot(&dest_conn),
        normalized_schema_snapshot(&conn)
    );
    assert_materialized_views_equal_their_queries(&dest_conn);

    dest_conn.execute("INSERT INTO t VALUES (1000, 2, 999)")?;
    assert_materialized_views_equal_their_queries(&dest_conn);
    assert_eq!(run_integrity_check(&dest_conn), "ok");
    Ok(())
}

fn create_materialized_view_fixture(conn: &Arc<Connection>) -> anyhow::Result<()> {
    conn.execute("CREATE TABLE t(a INTEGER PRIMARY KEY, g INTEGER, b INTEGER)")?;
    conn.execute("CREATE TABLE u(k INTEGER PRIMARY KEY, n INTEGER)")?;
    conn.execute("INSERT INTO t SELECT value, value % 5, value * 2 FROM generate_series(1, 300)")?;
    conn.execute("INSERT INTO u SELECT value, value * 10 FROM generate_series(1, 50)")?;
    for (name, query) in MATERIALIZED_VIEW_FIXTURE {
        conn.execute(format!("CREATE MATERIALIZED VIEW {name} AS {query}"))?;
    }
    conn.execute("DELETE FROM t WHERE a % 7 = 0")?;
    Ok(())
}

fn base_table_hashes(db: &TempDatabase) -> Vec<String> {
    ["t", "u"]
        .into_iter()
        .map(|table| {
            let options = turso_dbhash::DbHashOptions {
                table_filter: Some(table.to_string()),
                without_schema: true,
                ..Default::default()
            };
            compute_dbhash_with_options_and_database_opts(db, &options, db.db_opts).hash
        })
        .collect()
}

fn assert_materialized_views_equal_their_queries(conn: &Arc<Connection>) {
    for (name, query) in MATERIALIZED_VIEW_FIXTURE {
        let mut view = limbo_exec_rows(conn, &format!("SELECT * FROM {name}"));
        let mut fresh = limbo_exec_rows(conn, query);
        view.sort_by_key(|row| format!("{row:?}"));
        fresh.sort_by_key(|row| format!("{row:?}"));
        assert_eq!(view, fresh, "materialized view {name} differs from {query}");
    }
}

/// Plain VACUUM works on empty databases.
#[turso_macros::test(init_sql = "CREATE TABLE t(a INTEGER);")]
fn test_plain_vacuum_empty_table(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("PRAGMA user_version = 42")?;
    conn.execute("PRAGMA application_id = 99")?;
    let pre_schema_version: Vec<(i64,)> = conn.exec_rows("PRAGMA schema_version");

    run_plain_vacuum_and_assert_round_trip(&tmp_db, &conn)?;

    let tables: Vec<(String, String)> =
        conn.exec_rows("SELECT name, sql FROM sqlite_schema WHERE type = 'table' AND name = 't'");
    assert_eq!(
        tables
            .into_iter()
            .map(|(name, sql)| (name, canonicalize_schema_sql(&sql)))
            .collect::<Vec<_>>(),
        vec![("t".to_string(), "CREATE TABLE t (a INTEGER)".to_string())]
    );

    let user_version: Vec<(i64,)> = conn.exec_rows("PRAGMA user_version");
    assert_eq!(user_version[0].0, 42);

    let application_id: Vec<(i64,)> = conn.exec_rows("PRAGMA application_id");
    assert_eq!(application_id[0].0, 99);

    let post_schema_version: Vec<(i64,)> = conn.exec_rows("PRAGMA schema_version");
    assert_eq!(post_schema_version[0].0, pre_schema_version[0].0 + 1);

    let rows: Vec<(i64,)> = conn.exec_rows("SELECT COUNT(*) FROM t");
    assert_eq!(rows[0].0, 0);
    Ok(())
}

/// Plain VACUUM preserves an empty table after heavy insert/update/delete churn.
#[turso_macros::test(init_sql = "CREATE TABLE t(id INTEGER PRIMARY KEY, payload TEXT);")]
fn test_plain_vacuum_empty_table_after_updates(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    let initial_payload = "a".repeat(300);
    let updated_even_payload = "b".repeat(700);
    let updated_odd_payload = "c".repeat(900);

    for i in 0..240 {
        conn.execute(format!("INSERT INTO t VALUES({i}, '{initial_payload}')"))?;
    }

    conn.execute(format!(
        "UPDATE t SET payload = '{updated_even_payload}' WHERE id % 2 = 0"
    ))?;
    conn.execute(format!(
        "UPDATE t SET payload = '{updated_odd_payload}' WHERE id % 2 = 1"
    ))?;
    conn.execute("DELETE FROM t")?;

    let pre_vacuum_pages = scalar_i64(&conn, "PRAGMA page_count");
    assert!(
        pre_vacuum_pages > 10,
        "workload should span many pages before VACUUM, got page_count={pre_vacuum_pages}"
    );

    run_plain_vacuum_and_assert_round_trip(&tmp_db, &conn)?;

    let tables: Vec<(String, String)> =
        conn.exec_rows("SELECT name, sql FROM sqlite_schema WHERE type = 'table' AND name = 't'");
    assert_eq!(
        tables
            .into_iter()
            .map(|(name, sql)| (name, canonicalize_schema_sql(&sql)))
            .collect::<Vec<_>>(),
        vec![(
            "t".to_string(),
            "CREATE TABLE t (id INTEGER PRIMARY KEY, payload TEXT)".to_string()
        )]
    );

    let rows: Vec<(i64,)> = conn.exec_rows("SELECT COUNT(*) FROM t");
    assert_eq!(rows[0].0, 0);

    let post_vacuum_pages = scalar_i64(&conn, "PRAGMA page_count");
    assert_eq!(
        post_vacuum_pages, 2,
        "VACUUM should reduce an emptied table back to the header page plus the empty table root page: before={pre_vacuum_pages}, after={post_vacuum_pages}"
    );

    Ok(())
}

/// Multiple VACUUMs in a row work correctly.
#[turso_macros::test(init_sql = "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT);")]
fn test_plain_vacuum_repeated(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("INSERT INTO t VALUES(1, 'one')")?;
    conn.execute("INSERT INTO t VALUES(2, 'two')")?;
    conn.execute("INSERT INTO t VALUES(3, 'three')")?;
    conn.execute("DELETE FROM t WHERE a = 2")?;
    run_plain_vacuum_and_assert_round_trip(&tmp_db, &conn)?;
    run_plain_vacuum_and_assert_round_trip(&tmp_db, &conn)?;
    run_plain_vacuum_and_assert_round_trip(&tmp_db, &conn)?;

    let rows: Vec<(i64, String)> = conn.exec_rows("SELECT a, b FROM t ORDER BY a");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], (1, "one".into()));
    assert_eq!(rows[1], (3, "three".into()));

    Ok(())
}

/// Writes after VACUUM work correctly.
#[turso_macros::test(init_sql = "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT);")]
fn test_plain_vacuum_then_write(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("INSERT INTO t VALUES(1, 'one')")?;
    conn.execute("INSERT INTO t VALUES(2, 'two')")?;
    conn.execute("DELETE FROM t WHERE a = 1")?;
    run_plain_vacuum_and_assert_round_trip(&tmp_db, &conn)?;
    conn.execute("INSERT INTO t VALUES(3, 'three')")?;
    conn.execute("INSERT INTO t VALUES(4, 'four')")?;

    let rows: Vec<(i64, String)> = conn.exec_rows("SELECT a, b FROM t ORDER BY a");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], (2, "two".into()));
    assert_eq!(rows[1], (3, "three".into()));
    assert_eq!(rows[2], (4, "four".into()));

    Ok(())
}

/// Plain VACUUM rejects active statements on same connection.
#[turso_macros::test(init_sql = "CREATE TABLE t(a INTEGER);")]
fn test_plain_vacuum_rejects_active_statement(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("INSERT INTO t VALUES(1)")?;
    conn.execute("INSERT INTO t VALUES(2)")?;

    // Hold an active SELECT open
    let mut stmt = conn.prepare("SELECT * FROM t")?;
    let step_result = stmt.step()?;
    assert!(matches!(step_result, StepResult::Row));

    // VACUUM should fail while the SELECT is active
    let err = conn.execute("VACUUM").unwrap_err();
    assert_eq!(
        err.to_string(),
        "cannot VACUUM - SQL statements in progress",
        "unexpected error: {err}"
    );

    stmt.reset()?;
    Ok(())
}

/// Plain VACUUM reduces page_count when rows are deleted, and a subsequent
/// checkpoint truncates the .db file to the compacted size.
#[turso_macros::test(init_sql = "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT);")]
fn test_plain_vacuum_reduces_page_count(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    // Insert enough data to grow the database well past the minimum.
    for i in 0..200 {
        conn.execute(format!("INSERT INTO t VALUES({i}, '{}')", "x".repeat(100)))?;
    }

    let pre_pages: Vec<(i64,)> = conn.exec_rows("PRAGMA page_count");
    assert!(
        pre_pages[0].0 > 5,
        "source should have multiple pages, got: {}",
        pre_pages[0].0
    );

    // Delete most rows to create free pages.
    conn.execute("DELETE FROM t WHERE a >= 10")?;

    // page_count should not have decreased yet (deleted pages are on freelist).
    let after_delete_pages: Vec<(i64,)> = conn.exec_rows("PRAGMA page_count");
    assert_eq!(after_delete_pages[0].0, pre_pages[0].0);

    let before_hash = compute_plain_vacuum_dbhash(&tmp_db);
    conn.execute("VACUUM")?;

    // After VACUUM the compacted image should be smaller.
    let post_vacuum_pages: Vec<(i64,)> = conn.exec_rows("PRAGMA page_count");
    assert!(
        post_vacuum_pages[0].0 < pre_pages[0].0,
        "page_count should decrease after VACUUM: before={}, after={}",
        pre_pages[0].0,
        post_vacuum_pages[0].0
    );

    // VACUUM includes a TRUNCATE checkpoint, so the WAL should be empty.
    let wal_path = format!("{}-wal", tmp_db.path.display());
    let wal_size = std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
    assert_eq!(wal_size, 0, "WAL should be truncated to zero after VACUUM");

    // Data integrity: the 10 remaining rows should be intact.
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT COUNT(*) FROM t");
    assert_eq!(rows[0].0, 10);
    assert_plain_vacuum_integrity_and_hash(&tmp_db, &conn, &before_hash);
    Ok(())
}

/// Plain VACUUM should compact the same fragmented workload down to the same
/// final page count as SQLite.
#[test]
fn test_plain_vacuum_matches_sqlite_page_count_after_updates_and_deletes() -> anyhow::Result<()> {
    let tmp_db = TempDatabase::new_empty();
    let conn = tmp_db.connect_limbo();

    let sqlite_dir = TempDir::new()?;
    let sqlite_path = sqlite_dir.path().join("sqlite_vacuum_reference.db");
    let sqlite_conn = SqliteConnection::open(&sqlite_path)?;

    for sql in [
        "PRAGMA page_size = 1024",
        "CREATE TABLE t(id INTEGER PRIMARY KEY, payload TEXT NOT NULL)",
    ] {
        conn.execute(sql)?;
        sqlite_conn.execute_batch(sql)?;
    }

    conn.execute("BEGIN IMMEDIATE")?;
    sqlite_conn.execute_batch("BEGIN IMMEDIATE")?;

    for i in 0..3500_i64 {
        let payload = format!("seed-{i:04}-{}", "payload".repeat(35));
        conn.execute(format!(
            "INSERT INTO t VALUES({i}, '{}')",
            escape_sqlite_string_literal(&payload)
        ))?;
        sqlite_conn.execute(
            "INSERT INTO t VALUES(?1, ?2)",
            rusqlite::params![i, payload],
        )?;
    }

    for i in (0..3500_i64).step_by(3) {
        let payload = format!("wide-{i:04}-{}", "updated".repeat(55));
        conn.execute(format!(
            "UPDATE t SET payload = '{}' WHERE id = {i}",
            escape_sqlite_string_literal(&payload)
        ))?;
        sqlite_conn.execute(
            "UPDATE t SET payload = ?1 WHERE id = ?2",
            rusqlite::params![payload, i],
        )?;
    }

    conn.execute("DELETE FROM t WHERE id % 4 = 0")?;
    sqlite_conn.execute("DELETE FROM t WHERE id % 4 = 0", [])?;

    for i in (1..3500_i64).step_by(5) {
        let payload = format!("tail-{i:04}-{}", "rewrite".repeat(28));
        conn.execute(format!(
            "UPDATE t SET payload = '{}' WHERE id = {i} AND id % 4 != 0",
            escape_sqlite_string_literal(&payload)
        ))?;
        sqlite_conn.execute(
            "UPDATE t SET payload = ?1 WHERE id = ?2 AND id % 4 != 0",
            rusqlite::params![payload, i],
        )?;
    }

    conn.execute("COMMIT")?;
    sqlite_conn.execute_batch("COMMIT")?;

    let pre_pages = scalar_i64(&conn, "PRAGMA page_count");
    let pre_sqlite_pages = sqlite_scalar_i64(&sqlite_conn, "PRAGMA page_count");
    assert!(
        pre_pages > 100,
        "Turso reference workload should exceed 100 pages before VACUUM, got {pre_pages}"
    );
    assert!(
        pre_sqlite_pages > 100,
        "SQLite reference workload should exceed 100 pages before VACUUM, got {pre_sqlite_pages}"
    );

    let before_hash = compute_plain_vacuum_dbhash(&tmp_db);
    conn.execute("VACUUM")?;
    sqlite_conn.execute_batch("VACUUM")?;

    let post_pages = scalar_i64(&conn, "PRAGMA page_count");
    let post_sqlite_pages = sqlite_scalar_i64(&sqlite_conn, "PRAGMA page_count");
    assert_eq!(
        post_pages, post_sqlite_pages,
        "plain VACUUM should match SQLite final page count for the same fragmented workload"
    );
    assert_plain_vacuum_integrity_and_hash(&tmp_db, &conn, &before_hash);
    assert_plain_vacuum_folded_into_db_file(&tmp_db, &conn);

    Ok(())
}

/// Plain VACUUM copy-back batch boundaries. The core unit tests assert the
/// exact range math; this integration test builds compacted images around the
/// 64-page boundary so the read/write batch state machine crosses one-page,
/// exact-boundary, and one-over-boundary cases.
#[test]
fn test_plain_vacuum_copy_batch_page_count_boundaries() -> anyhow::Result<()> {
    for target_pages in [2_i64, 63, 64, 65, 128, 129] {
        let tmp_db = TempDatabase::new_empty();
        let conn = tmp_db.connect_limbo();
        conn.execute("PRAGMA page_size = 512")?;
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, payload TEXT)")?;

        let inserted = populate_until_page_count(&conn, target_pages, 350)?;
        assert!(
            inserted > 0 || target_pages == 2,
            "boundary workload should insert rows for target {target_pages}"
        );

        let before_hash = compute_plain_vacuum_dbhash(&tmp_db);
        conn.execute("VACUUM")?;

        assert_eq!(
            scalar_i64(&conn, "PRAGMA page_count"),
            target_pages,
            "VACUUM should preserve compacted page count for boundary target {target_pages}"
        );
        assert_eq!(
            scalar_i64(&conn, "SELECT COUNT(*) FROM t"),
            inserted,
            "row count should survive boundary VACUUM for target {target_pages}"
        );
        assert_plain_vacuum_integrity_and_hash(&tmp_db, &conn, &before_hash);
        assert_plain_vacuum_folded_into_db_file(&tmp_db, &conn);
    }

    Ok(())
}

/// Truly empty databases exercise the lower edge of the copy-back setup: there
/// may be no user schema pages to copy, but VACUUM still must leave the file
/// usable and folded.
#[test]
fn test_plain_vacuum_empty_schema_physical_contract() -> anyhow::Result<()> {
    let tmp_db = TempDatabase::new_empty();
    let conn = tmp_db.connect_limbo();

    // A truly empty DB (page 1 never allocated) is not a valid VACUUM target —
    // an existing database that "looks empty" indicates a problem, not a no-op.
    let err = conn
        .execute("VACUUM")
        .expect_err("VACUUM on an uninitialized database should return an error");
    assert_eq!(
        err.to_string(),
        "Internal error: begin_vacuum_blocking_tx can be done on an initialized database (page 1 must already be allocated)",
        "expected initialization error, got: {err}"
    );
    Ok(())
}

/// Initialized DB whose user schema has been fully torn down — page 1 exists,
/// but there are no user tables or indexes. VACUUM must succeed and leave the
/// DB queryable at the minimum page count.
#[test]
fn test_plain_vacuum_initialized_but_empty_schema() -> anyhow::Result<()> {
    let tmp_db = TempDatabase::new_empty();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE _scratch(i)")?;
    conn.execute("DROP TABLE _scratch")?;

    run_plain_vacuum_and_assert_round_trip(&tmp_db, &conn)?;

    assert!(
        scalar_i64(&conn, "PRAGMA page_count") <= 1,
        "empty schema should stay at the minimum page count"
    );
    let tables: Vec<(i64,)> =
        conn.exec_rows("SELECT COUNT(*) FROM sqlite_schema WHERE type = 'table'");
    assert_eq!(tables[0].0, 0, "no user tables should remain after DROP");
    Ok(())
}

/// Plain VACUUM on a workload with several tables and indexes, large enough
/// to span multiple copy-back batches and exercise a non-monotonic
/// page→frame map in the temp WAL. This is the path that drives
/// `coalesce_frame_runs` to build more than one run per batch.
#[test]
fn test_plain_vacuum_multi_table_multi_batch() -> anyhow::Result<()> {
    let tmp_db = TempDatabase::new_empty();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE a(id INTEGER PRIMARY KEY, v TEXT)")?;
    conn.execute("CREATE TABLE b(id INTEGER PRIMARY KEY, v TEXT)")?;
    conn.execute("CREATE TABLE c(id INTEGER PRIMARY KEY, v TEXT)")?;
    conn.execute("CREATE INDEX idx_a_v ON a(v)")?;
    conn.execute("CREATE INDEX idx_b_v ON b(v)")?;
    conn.execute("CREATE INDEX idx_c_v ON c(v)")?;

    // Enough rows to push total_pages past VACUUM_COPY_BATCH_SIZE (64) so the
    // batch path is hit more than once, and to grow each table's b-tree
    // across several pages so target-build interleaves table/index frames.
    for i in 0..800 {
        conn.execute(format!("INSERT INTO a VALUES({i}, '{}')", "a".repeat(200)))?;
        conn.execute(format!("INSERT INTO b VALUES({i}, '{}')", "b".repeat(200)))?;
        conn.execute(format!("INSERT INTO c VALUES({i}, '{}')", "c".repeat(200)))?;
    }
    // Delete half of each table so the pre-VACUUM image has freelist holes.
    conn.execute("DELETE FROM a WHERE id % 2 = 0")?;
    conn.execute("DELETE FROM b WHERE id % 2 = 0")?;
    conn.execute("DELETE FROM c WHERE id % 2 = 0")?;

    let pre_pages: Vec<(i64,)> = conn.exec_rows("PRAGMA page_count");
    assert!(
        pre_pages[0].0 > 64,
        "workload should span multiple copy-back batches, got page_count={}",
        pre_pages[0].0
    );

    let before_hash = compute_plain_vacuum_dbhash(&tmp_db);
    conn.execute("VACUUM")?;

    // Row counts preserved.
    let counts: Vec<(i64,)> = conn.exec_rows(
        "SELECT (SELECT COUNT(*) FROM a) + (SELECT COUNT(*) FROM b) + (SELECT COUNT(*) FROM c)",
    );
    assert_eq!(counts[0].0, 1200);

    // Index-covered reads still work.
    let via_idx_a: Vec<(i64,)> =
        conn.exec_rows("SELECT id FROM a WHERE v = 'aaaaaaaa' ORDER BY id");
    assert_eq!(via_idx_a.len(), 0); // sanity: no row matches short value
    let via_idx_b: Vec<(i64,)> = conn.exec_rows("SELECT COUNT(*) FROM b WHERE v LIKE 'b%'");
    assert_eq!(via_idx_b[0].0, 400);

    // Spot-check specific rows round-trip.
    let a_one: Vec<(i64, String)> = conn.exec_rows("SELECT id, v FROM a WHERE id = 1");
    assert_eq!(a_one.len(), 1);
    assert_eq!(a_one[0], (1, "a".repeat(200)));
    let c_last: Vec<(i64, String)> = conn.exec_rows("SELECT id, v FROM c WHERE id = 799");
    assert_eq!(c_last.len(), 1);
    assert_eq!(c_last[0], (799, "c".repeat(200)));

    assert_plain_vacuum_integrity_and_hash(&tmp_db, &conn, &before_hash);
    Ok(())
}

/// Page-size coverage for the batched read/write path. Small pages force many
/// frames; the large page checks that frame sizing and DB-file truncation do
/// not assume the default 4096-byte page size.
#[test]
fn test_plain_vacuum_page_size_variants_fold_and_integrity() -> anyhow::Result<()> {
    for page_size in [512_i64, 1024, 4096, 65536] {
        let tmp_db = TempDatabase::new_empty();
        let conn = tmp_db.connect_limbo();
        conn.execute(format!("PRAGMA page_size = {page_size}"))?;
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, payload BLOB, tag TEXT)")?;
        conn.execute("CREATE INDEX idx_t_tag ON t(tag)")?;

        let rows = if page_size <= 1024 { 180 } else { 40 };
        let blob_size = if page_size <= 1024 { 1800 } else { 9000 };
        for i in 0..rows {
            conn.execute(format!(
                "INSERT INTO t VALUES({i}, zeroblob({}), 'tag-{}')",
                blob_size + i % 17,
                i % 11
            ))?;
        }
        conn.execute("DELETE FROM t WHERE id % 3 = 0")?;

        let pre_pages = scalar_i64(&conn, "PRAGMA page_count");
        let before_hash = compute_plain_vacuum_dbhash(&tmp_db);
        conn.execute("VACUUM")?;

        assert_eq!(scalar_i64(&conn, "PRAGMA page_size"), page_size);
        assert!(
            scalar_i64(&conn, "PRAGMA page_count") <= pre_pages,
            "VACUUM should not grow page_count for page_size={page_size}"
        );
        assert_eq!(
            scalar_i64(&conn, "SELECT COUNT(*) FROM t"),
            rows - (rows + 2) / 3
        );
        assert_eq!(
            scalar_i64(&conn, "SELECT COUNT(*) FROM t WHERE tag = 'tag-5'"),
            scalar_i64(
                &conn,
                "SELECT COUNT(*) FROM t NOT INDEXED WHERE tag = 'tag-5'"
            )
        );
        assert_plain_vacuum_integrity_and_hash(&tmp_db, &conn, &before_hash);
        assert_plain_vacuum_folded_into_db_file(&tmp_db, &conn);
    }

    Ok(())
}

/// Stress the storage shapes that make batched VACUUM risky: overflow chains,
/// freelist pages, table and index b-trees, triggers, views, and a second
/// primary-key table all in one compacted image.
#[test]
fn test_plain_vacuum_complex_batched_storage_shapes() -> anyhow::Result<()> {
    let tmp_db = TempDatabase::builder().with_views(true).build();
    let conn = tmp_db.connect_limbo();

    conn.execute("PRAGMA page_size = 1024")?;
    conn.execute(
        "CREATE TABLE docs(
            id INTEGER PRIMARY KEY,
            category TEXT NOT NULL,
            payload BLOB NOT NULL,
            note TEXT
        )",
    )?;
    conn.execute("CREATE INDEX idx_docs_category_note ON docs(category, note)")?;
    conn.execute("CREATE INDEX idx_docs_note_partial ON docs(note) WHERE category = 'keep'")?;
    conn.execute("CREATE TABLE audit(doc_id INTEGER, payload_len INTEGER)")?;
    conn.execute(
        "CREATE TRIGGER docs_ai AFTER INSERT ON docs BEGIN
            INSERT INTO audit VALUES(new.id, length(new.payload));
        END",
    )?;
    conn.execute("CREATE TABLE kv(k TEXT PRIMARY KEY, v TEXT)")?;
    conn.execute("CREATE VIEW kept_docs AS SELECT id, note FROM docs WHERE category = 'keep'")?;

    for i in 0..180 {
        let category = if i % 4 == 0 { "drop" } else { "keep" };
        conn.execute(format!(
            "INSERT INTO docs VALUES({i}, '{category}', zeroblob({}), 'note-{}')",
            2500 + (i % 13),
            i % 23
        ))?;
        conn.execute(format!(
            "INSERT INTO kv VALUES('k-{i:03}', '{}')",
            "v".repeat(90)
        ))?;
    }
    conn.execute("DELETE FROM docs WHERE category = 'drop'")?;
    conn.execute("DELETE FROM kv WHERE k > 'k-120'")?;

    let pre_pages = scalar_i64(&conn, "PRAGMA page_count");
    assert!(
        pre_pages > 64,
        "complex workload should force multiple copy-back batches, got {pre_pages}"
    );

    let before_hash = compute_plain_vacuum_dbhash(&tmp_db);
    conn.execute("VACUUM")?;

    let indexes: Vec<(String,)> = conn.exec_rows(
        "SELECT name FROM sqlite_schema WHERE type = 'index' AND tbl_name = 'docs' ORDER BY name",
    );
    assert_eq!(
        indexes,
        vec![
            ("idx_docs_category_note".to_string(),),
            ("idx_docs_note_partial".to_string(),),
        ]
    );

    let views: Vec<(String,)> =
        conn.exec_rows("SELECT name FROM sqlite_schema WHERE type = 'view' ORDER BY name");
    assert_eq!(views, vec![("kept_docs".to_string(),)]);

    let eqp_composite: Vec<(i64, i64, i64, String)> = conn.exec_rows(
        "EXPLAIN QUERY PLAN \
         SELECT id, note FROM docs INDEXED BY idx_docs_category_note \
         WHERE category = 'keep' AND note = 'note-7' ORDER BY id",
    );
    assert_that!(eqp_composite)
        .described_as("expected lookup to use idx_docs_category_note after plain VACUUM")
        .uses_index("idx_docs_category_note");

    let eqp_partial: Vec<(i64, i64, i64, String)> = conn.exec_rows(
        "EXPLAIN QUERY PLAN \
         SELECT id, note FROM docs INDEXED BY idx_docs_note_partial \
         WHERE category = 'keep' AND note = 'note-7' ORDER BY id",
    );
    assert_that!(eqp_partial)
        .described_as("expected lookup to use idx_docs_note_partial after plain VACUUM")
        .uses_index("idx_docs_note_partial");

    let eqp_view: Vec<(i64, i64, i64, String)> = conn.exec_rows(
        "EXPLAIN QUERY PLAN \
         SELECT id, note FROM kept_docs WHERE note = 'note-7' ORDER BY id",
    );
    assert!(
        eqp_view.iter().any(|(_, _, _, detail)| {
            detail.contains("INDEX")
                && (detail.contains("idx_docs_category_note")
                    || detail.contains("idx_docs_note_partial"))
        }),
        "expected kept_docs query to remain plannable through a docs index after plain VACUUM, got plan: {eqp_view:?}",
    );

    assert_eq!(scalar_i64(&conn, "SELECT COUNT(*) FROM docs"), 135);
    assert_eq!(scalar_i64(&conn, "SELECT COUNT(*) FROM kept_docs"), 135);
    assert_eq!(scalar_i64(&conn, "SELECT COUNT(*) FROM kv"), 121);
    let kept_note_rows: Vec<(i64, String)> =
        conn.exec_rows("SELECT id, note FROM kept_docs WHERE note = 'note-7' ORDER BY id");
    assert_eq!(
        kept_note_rows,
        vec![
            (7, "note-7".to_string()),
            (30, "note-7".to_string()),
            (53, "note-7".to_string()),
            (99, "note-7".to_string()),
            (122, "note-7".to_string()),
            (145, "note-7".to_string()),
        ]
    );
    assert_eq!(
        scalar_i64(
            &conn,
            "SELECT COUNT(*) FROM docs WHERE category = 'keep' AND note = 'note-7'"
        ),
        scalar_i64(
            &conn,
            "SELECT COUNT(*) FROM docs NOT INDEXED WHERE category = 'keep' AND note = 'note-7'"
        )
    );
    assert_eq!(
        scalar_i64(
            &conn,
            "SELECT SUM(length(payload)) FROM docs WHERE id BETWEEN 1 AND 20"
        ),
        scalar_i64(
            &conn,
            "SELECT SUM(length(payload)) FROM docs NOT INDEXED WHERE id BETWEEN 1 AND 20"
        )
    );
    assert_plain_vacuum_integrity_and_hash(&tmp_db, &conn, &before_hash);
    assert_plain_vacuum_folded_into_db_file(&tmp_db, &conn);

    conn.execute("INSERT INTO docs VALUES(1000, 'keep', zeroblob(4097), 'after-vacuum')")?;
    assert_eq!(
        scalar_i64(&conn, "SELECT payload_len FROM audit WHERE doc_id = 1000"),
        4097
    );
    assert_eq!(run_integrity_check(&conn), "ok");
    Ok(())
}

/// Plain VACUUM on an encrypted source database. Exercises the per-frame
/// decrypt branch inside `Wal::read_frames_batch`: encryption is
/// propagated to the temp pager (see `vacuum_temp_db_encryption`), so the
/// batch read path decrypts each frame before feeding it into the source
/// WAL write batch.
#[test]
fn test_plain_vacuum_encrypted() -> anyhow::Result<()> {
    const HEXKEY: &str = "b1bbfda4f589dc9daaf004fe21111e00dc00c98237102f5c7002a5669fc76327";

    let tmp_db = crate::common::TempDatabaseBuilder::new()
        .with_encryption("aegis256", HEXKEY)
        .build();
    let conn = tmp_db.connect_limbo();

    let fill = |conn: &Arc<Connection>| -> anyhow::Result<()> {
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")?;
        for i in 0..150 {
            conn.execute(format!("INSERT INTO t VALUES({i}, '{}')", "z".repeat(80)))?;
        }
        conn.execute("DELETE FROM t WHERE id >= 30")?;
        Ok(())
    };
    fill(&conn)?;

    conn.execute("VACUUM")?;
    assert_eq!(run_integrity_check(&conn), "ok");

    // Data round-trips through encrypted temp WAL → encrypted source WAL.
    let count: Vec<(i64,)> = conn.exec_rows("SELECT COUNT(*) FROM t");
    assert_eq!(count[0].0, 30);
    let first: Vec<(i64, String)> = conn.exec_rows("SELECT id, v FROM t WHERE id = 0");
    assert_eq!(first.len(), 1);
    assert_eq!(first[0], (0, "z".repeat(80)));
    let last: Vec<(i64, String)> = conn.exec_rows("SELECT id, v FROM t WHERE id = 29");
    assert_eq!(last.len(), 1);
    assert_eq!(last[0], (29, "z".repeat(80)));

    // dbhash of the vacuumed database matches a plain database with the same rows. Close
    // the database first: it was encrypted with PRAGMAs, so its open `Database` has no
    // cipher set and cannot take a key from a new connection.
    let path = tmp_db.path.clone();
    drop(conn);
    drop(tmp_db);
    let vacuumed_hash = turso_dbhash::hash_database(
        path.to_str().unwrap(),
        &turso_dbhash::DbHashOptions {
            encryption: Some(EncryptionOpts {
                cipher: "aegis256".to_string(),
                hexkey: HEXKEY.to_string(),
            }),
            ..Default::default()
        },
    )?;
    assert_eq!(vacuumed_hash.rows_hashed, 30);
    let plain_db = TempDatabase::new_empty();
    fill(&plain_db.connect_limbo())?;
    assert_eq!(vacuumed_hash.hash, compute_dbhash(&plain_db).hash);

    Ok(())
}

/// Plain VACUUM on an existing encrypted database after the original
/// connection is closed. This exercises the restart path where a fresh
/// connection must reapply the key before reading the source image.
#[test]
fn test_plain_vacuum_encrypted_existing() -> anyhow::Result<()> {
    const HEXKEY: &str = "b1bbfda4f589dc9daaf004fe21111e00dc00c98237102f5c7002a5669fc76327";

    let tmp_db = crate::common::TempDatabaseBuilder::new()
        .with_encryption("aegis256", HEXKEY)
        .build();
    {
        let conn = tmp_db.connect_limbo();

        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")?;
        for i in 0..150 {
            conn.execute(format!("INSERT INTO t VALUES({i}, '{}')", "z".repeat(80)))?;
        }
        conn.execute("DELETE FROM t WHERE id >= 30")?;
        do_flush(&conn, &tmp_db)?;
    }

    let reopen = || -> anyhow::Result<Arc<Connection>> {
        let db = Database::open(
            tmp_db.io.clone(),
            tmp_db.path.to_str().unwrap(),
            turso_core::OpenOptions::new(Arc::new(SqliteDialect))
                .db_opts(tmp_db.db_opts)
                .encryption(EncryptionOpts {
                    cipher: "aegis256".to_string(),
                    hexkey: HEXKEY.to_string(),
                }),
        )?;
        Ok(db.connect(
            ConnectOpts::new(turso_core::SessionRole::Superuser)
                .with_encryption_key(Some(turso_core::EncryptionKey::from_hex_string(HEXKEY)?)),
        )?)
    };
    let reopened_conn = reopen()?;

    reopened_conn.execute("VACUUM")?;
    assert_eq!(run_integrity_check(&reopened_conn), "ok");

    let count: Vec<(i64,)> = reopened_conn.exec_rows("SELECT COUNT(*) FROM t");
    assert_eq!(count[0].0, 30);
    let first: Vec<(i64, String)> = reopened_conn.exec_rows("SELECT id, v FROM t WHERE id = 0");
    assert_eq!(first.len(), 1);
    assert_eq!(first[0], (0, "z".repeat(80)));
    let last: Vec<(i64, String)> = reopened_conn.exec_rows("SELECT id, v FROM t WHERE id = 29");
    assert_eq!(last.len(), 1);
    assert_eq!(last[0], (29, "z".repeat(80)));

    let post_vacuum_conn = reopen()?;
    assert_eq!(run_integrity_check(&post_vacuum_conn), "ok");
    assert_eq!(scalar_i64(&post_vacuum_conn, "SELECT COUNT(*) FROM t"), 30);

    Ok(())
}

#[test]
fn test_plain_vacuum_preserves_full_autovacuum() -> anyhow::Result<()> {
    assert_plain_vacuum_preserves_autovacuum_mode("full", 1)
}

#[test]
fn test_mvcc_plain_vacuum_preserves_full_autovacuum_after_reopen() -> anyhow::Result<()> {
    let opts = DatabaseOpts::new().with_autovacuum(true);
    let (_temp_dir, tmp_db) = open_sqlite_autovacuum_db("full", opts)?;
    let conn = tmp_db.connect_limbo();

    conn.execute("PRAGMA journal_mode = 'mvcc'")?;
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    assert_eq!(scalar_i64(&conn, "PRAGMA auto_vacuum"), 1);

    let before_hash = compute_plain_vacuum_dbhash(&tmp_db);
    conn.execute("VACUUM")?;
    let journal_mode: Vec<(String,)> = conn.exec_rows("PRAGMA journal_mode");
    assert_eq!(journal_mode, vec![("mvcc".to_string(),)]);
    assert_eq!(scalar_i64(&conn, "PRAGMA auto_vacuum"), 1);
    assert_eq!(scalar_i64(&conn, "SELECT COUNT(*) FROM t"), 120);
    assert_plain_vacuum_integrity_and_hash(&tmp_db, &conn, &before_hash);
    assert_plain_vacuum_folded_into_db_file(&tmp_db, &conn);

    let path = tmp_db.path.clone();
    drop(conn);
    drop(tmp_db);

    let reopened = TempDatabase::new_with_existent_with_opts(&path, opts);
    let reopened_conn = reopened.connect_limbo();
    let journal_mode: Vec<(String,)> = reopened_conn.exec_rows("PRAGMA journal_mode");
    assert_eq!(journal_mode, vec![("mvcc".to_string(),)]);
    assert_eq!(scalar_i64(&reopened_conn, "PRAGMA auto_vacuum"), 1);
    assert_eq!(run_integrity_check(&reopened_conn), "ok");
    assert_eq!(scalar_i64(&reopened_conn, "SELECT COUNT(*) FROM t"), 120);

    Ok(())
}

#[test]
fn test_vacuum_into_preserves_full_autovacuum() -> anyhow::Result<()> {
    assert_vacuum_into_preserves_autovacuum_mode("full", 1)
}

#[test]
fn test_mvcc_vacuum_into_preserves_full_autovacuum_after_reopen() -> anyhow::Result<()> {
    let opts = DatabaseOpts::new().with_autovacuum(true);
    let (_temp_dir, tmp_db) = open_sqlite_autovacuum_db("full", opts)?;
    let conn = tmp_db.connect_limbo();

    conn.execute("PRAGMA journal_mode = 'mvcc'")?;
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    assert_eq!(scalar_i64(&conn, "PRAGMA auto_vacuum"), 1);

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("mvcc-vacuum-into-full-autovacuum.db");
    conn.execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;

    let dest_db = TempDatabase::new_with_existent_with_opts(&dest_path, opts);
    let dest_conn = dest_db.connect_limbo();
    let journal_mode: Vec<(String,)> = dest_conn.exec_rows("PRAGMA journal_mode");
    assert_eq!(journal_mode, vec![("mvcc".to_string(),)]);
    assert_eq!(scalar_i64(&dest_conn, "PRAGMA auto_vacuum"), 1);
    assert_eq!(run_integrity_check(&dest_conn), "ok");
    assert_eq!(scalar_i64(&dest_conn, "SELECT COUNT(*) FROM t"), 120);

    drop(dest_conn);
    drop(dest_db);

    let reopened = TempDatabase::new_with_existent_with_opts(&dest_path, opts);
    let reopened_conn = reopened.connect_limbo();
    let journal_mode: Vec<(String,)> = reopened_conn.exec_rows("PRAGMA journal_mode");
    assert_eq!(journal_mode, vec![("mvcc".to_string(),)]);
    assert_eq!(scalar_i64(&reopened_conn, "PRAGMA auto_vacuum"), 1);
    assert_eq!(run_integrity_check(&reopened_conn), "ok");

    Ok(())
}

#[test]
fn test_plain_vacuum_incremental_autovacuum_still_unsupported() -> anyhow::Result<()> {
    let opts = DatabaseOpts::new()
        .with_encryption(true)
        .with_autovacuum(true);
    let (_temp_dir, tmp_db) = open_sqlite_autovacuum_db("incremental", opts)?;
    let conn = tmp_db.connect_limbo();

    let err = conn.execute("VACUUM").unwrap_err();
    assert_eq!(
        err.to_string(),
        "Internal error: Incremental auto-vacuum is not supported",
        "unexpected error: {err}"
    );

    Ok(())
}

#[test]
fn test_vacuum_into_incremental_autovacuum_still_unsupported() -> anyhow::Result<()> {
    let opts = DatabaseOpts::new()
        .with_encryption(true)
        .with_autovacuum(true);
    let (_temp_dir, tmp_db) = open_sqlite_autovacuum_db("incremental", opts)?;
    let conn = tmp_db.connect_limbo();
    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("vacuum-into.db");

    let err = conn
        .execute(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "Internal error: Incremental auto-vacuum is not supported",
        "unexpected error: {err}"
    );
    assert!(
        !dest_path.exists(),
        "unsupported VACUUM INTO should not leave an output file behind"
    );

    Ok(())
}

/// Keep one non-ignored plain VACUUM test under the checksum feature so
/// `read_frames_batch` verifies checksums while reading the temp WAL and
/// `prepare_frames` writes checksummed source-WAL frames.
#[cfg(feature = "checksum")]
#[test]
fn test_plain_vacuum_checksum_multi_batch() -> anyhow::Result<()> {
    let tmp_db = TempDatabase::new_empty();
    let conn = tmp_db.connect_limbo();

    conn.execute("PRAGMA page_size = 1024")?;
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, payload BLOB, tag TEXT)")?;
    conn.execute("CREATE INDEX idx_t_tag ON t(tag)")?;
    for i in 0..160 {
        conn.execute(format!(
            "INSERT INTO t VALUES({i}, zeroblob({}), 'tag-{}')",
            1400 + i % 19,
            i % 9
        ))?;
    }
    conn.execute("DELETE FROM t WHERE id % 4 = 0")?;

    let pre_pages = scalar_i64(&conn, "PRAGMA page_count");
    assert!(
        pre_pages > 64,
        "checksum workload should cross copy-back batch boundary, got {pre_pages}"
    );

    let before_hash = compute_plain_vacuum_dbhash(&tmp_db);
    conn.execute("VACUUM")?;

    assert_eq!(scalar_i64(&conn, "SELECT COUNT(*) FROM t"), 120);
    assert_eq!(
        scalar_i64(&conn, "SELECT COUNT(*) FROM t WHERE tag = 'tag-3'"),
        scalar_i64(
            &conn,
            "SELECT COUNT(*) FROM t NOT INDEXED WHERE tag = 'tag-3'"
        )
    );
    assert_plain_vacuum_integrity_and_hash(&tmp_db, &conn, &before_hash);
    assert_plain_vacuum_folded_into_db_file(&tmp_db, &conn);
    Ok(())
}

/// Active readers must make VACUUM fail before publishing a new WAL image. The
/// same operation must succeed after the reader releases its snapshot.
#[test]
fn test_plain_vacuum_active_reader_blocks_fold_contract() -> anyhow::Result<()> {
    let tmp_db = TempDatabase::new_empty();
    let writer = tmp_db.connect_limbo();
    let reader = tmp_db.connect_limbo();

    writer.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, payload TEXT)")?;
    for i in 0..120 {
        writer.execute(format!("INSERT INTO t VALUES({i}, '{}')", "x".repeat(300)))?;
    }
    writer.execute("DELETE FROM t WHERE id >= 20")?;

    reader.execute("BEGIN")?;
    assert_eq!(scalar_i64(&reader, "SELECT COUNT(*) FROM t"), 20);

    let result = writer.execute("VACUUM");
    assert!(
        result.is_err(),
        "VACUUM must fail while another connection holds a WAL read snapshot"
    );

    reader.execute("ROLLBACK")?;
    let final_writer = tmp_db.connect_limbo();
    let before_hash = compute_plain_vacuum_dbhash(&tmp_db);
    final_writer.execute("VACUUM")?;

    assert_eq!(scalar_i64(&final_writer, "SELECT COUNT(*) FROM t"), 20);
    assert_plain_vacuum_integrity_and_hash(&tmp_db, &final_writer, &before_hash);
    assert_plain_vacuum_folded_into_db_file(&tmp_db, &final_writer);
    Ok(())
}

fn populate_mvcc_vacuum_workload(conn: &Arc<Connection>) -> anyhow::Result<Vec<(i64, String)>> {
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, tag TEXT NOT NULL, payload TEXT)")?;
    conn.execute("CREATE INDEX idx_t_tag ON t(tag)")?;

    for id in 0..200 {
        conn.execute(format!(
            "INSERT INTO t VALUES({id}, 'tag-{}', '{}')",
            id % 5,
            "x".repeat(300)
        ))?;
    }
    conn.execute("DELETE FROM t WHERE id % 3 = 0")?;
    conn.execute(format!(
        "UPDATE t SET tag = 'hot', payload = '{}' WHERE id % 10 = 1",
        "y".repeat(350)
    ))?;

    Ok((0..200)
        .filter(|id| id % 3 != 0)
        .map(|id| {
            let tag = if id % 10 == 1 {
                "hot".to_string()
            } else {
                format!("tag-{}", id % 5)
            };
            (id, tag)
        })
        .collect())
}

fn assert_mvcc_vacuum_workload(
    conn: &Arc<Connection>,
    expected_rows: &[(i64, String)],
) -> anyhow::Result<()> {
    assert_eq!(run_integrity_check(conn), "ok");

    let rows: Vec<(i64, String)> = conn.exec_rows("SELECT id, tag FROM t ORDER BY id");
    assert_eq!(rows, expected_rows);

    let indexed_hot: Vec<(i64,)> = conn.exec_rows("SELECT id FROM t WHERE tag = 'hot' ORDER BY id");
    let table_scan_hot: Vec<(i64,)> =
        conn.exec_rows("SELECT id FROM t NOT INDEXED WHERE tag = 'hot' ORDER BY id");
    assert_eq!(indexed_hot, table_scan_hot);

    Ok(())
}

fn populate_mvcc_multi_object_vacuum_workload(conn: &Arc<Connection>) -> anyhow::Result<()> {
    for table in ["a", "b", "c"] {
        conn.execute(format!(
            "CREATE TABLE {table}(id INTEGER PRIMARY KEY, tag TEXT NOT NULL, payload TEXT)"
        ))?;
        conn.execute(format!("CREATE INDEX idx_{table}_tag ON {table}(tag)"))?;
    }

    for id in 0..90 {
        conn.execute(format!(
            "INSERT INTO a VALUES({id}, 'tag-{}', '{}')",
            id % 3,
            "a".repeat(120)
        ))?;
        conn.execute(format!(
            "INSERT INTO b VALUES({id}, 'tag-{}', '{}')",
            id % 4,
            "b".repeat(120)
        ))?;
        conn.execute(format!(
            "INSERT INTO c VALUES({id}, 'tag-{}', '{}')",
            id % 5,
            "c".repeat(120)
        ))?;
    }

    conn.execute("DELETE FROM a WHERE id % 4 = 0")?;
    conn.execute("DELETE FROM b WHERE id % 5 = 0")?;
    conn.execute("DELETE FROM c WHERE id % 6 = 0")?;
    conn.execute("UPDATE a SET tag = 'hot-a' WHERE id % 10 = 1")?;
    conn.execute("UPDATE b SET tag = 'hot-b' WHERE id % 9 = 2")?;
    conn.execute("UPDATE c SET tag = 'hot-c' WHERE id % 8 = 3")?;
    Ok(())
}

fn assert_mvcc_multi_object_vacuum_workload(conn: &Arc<Connection>) -> anyhow::Result<()> {
    assert_eq!(run_integrity_check(conn), "ok");

    assert_eq!(scalar_i64(conn, "SELECT COUNT(*) FROM a"), 67);
    assert_eq!(scalar_i64(conn, "SELECT COUNT(*) FROM b"), 72);
    assert_eq!(scalar_i64(conn, "SELECT COUNT(*) FROM c"), 75);

    let hot_a: Vec<(i64,)> = conn.exec_rows("SELECT id FROM a WHERE tag = 'hot-a' ORDER BY id");
    let hot_a_scan: Vec<(i64,)> =
        conn.exec_rows("SELECT id FROM a NOT INDEXED WHERE tag = 'hot-a' ORDER BY id");
    assert_eq!(hot_a, hot_a_scan);
    assert_eq!(
        hot_a,
        vec![(1,), (11,), (21,), (31,), (41,), (51,), (61,), (71,), (81,)]
    );

    let hot_b: Vec<(i64,)> = conn.exec_rows("SELECT id FROM b WHERE tag = 'hot-b' ORDER BY id");
    let hot_b_scan: Vec<(i64,)> =
        conn.exec_rows("SELECT id FROM b NOT INDEXED WHERE tag = 'hot-b' ORDER BY id");
    assert_eq!(hot_b, hot_b_scan);
    assert_eq!(
        hot_b,
        vec![(2,), (11,), (29,), (38,), (47,), (56,), (74,), (83,)]
    );

    let hot_c: Vec<(i64,)> = conn.exec_rows("SELECT id FROM c WHERE tag = 'hot-c' ORDER BY id");
    let hot_c_scan: Vec<(i64,)> =
        conn.exec_rows("SELECT id FROM c NOT INDEXED WHERE tag = 'hot-c' ORDER BY id");
    assert_eq!(hot_c, hot_c_scan);
    assert_eq!(
        hot_c,
        vec![
            (3,),
            (11,),
            (19,),
            (27,),
            (35,),
            (43,),
            (51,),
            (59,),
            (67,),
            (75,),
            (83,)
        ]
    );

    Ok(())
}

#[test]
fn test_mvcc_plain_vacuum_multi_object_rootpage_reset() -> anyhow::Result<()> {
    let tmp_db =
        TempDatabase::new_with_mvcc("test_mvcc_plain_vacuum_multi_object_rootpage_reset.db");
    let conn = tmp_db.connect_limbo();

    populate_mvcc_multi_object_vacuum_workload(&conn)?;
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    assert_eq!(mvcc_log_file_size(&tmp_db), 0);

    assert_plain_vacuum_preserves_content_hash(&tmp_db, &conn)?;
    assert_plain_vacuum_folded_into_db_file(&tmp_db, &conn);
    assert_mvcc_multi_object_vacuum_workload(&conn)?;

    conn.execute("INSERT INTO a VALUES(1000, 'after-a', 'payload-a')")?;
    conn.execute("UPDATE a SET tag = 'after-a-updated' WHERE id = 1")?;
    conn.execute("INSERT INTO b VALUES(1001, 'after-b', 'payload-b')")?;
    conn.execute("DELETE FROM b WHERE id = 3")?;
    conn.execute("INSERT INTO c VALUES(1002, 'after-c', 'payload-c')")?;
    conn.execute("UPDATE c SET tag = 'after-c-updated' WHERE id = 11")?;

    let after_a: Vec<(i64,)> = conn.exec_rows("SELECT id FROM a WHERE tag = 'after-a' ORDER BY id");
    assert_eq!(after_a, vec![(1000,)]);
    let after_a_updated: Vec<(i64,)> =
        conn.exec_rows("SELECT id FROM a WHERE tag = 'after-a-updated' ORDER BY id");
    assert_eq!(after_a_updated, vec![(1,)]);
    let after_b: Vec<(i64,)> = conn.exec_rows("SELECT id FROM b WHERE tag = 'after-b' ORDER BY id");
    assert_eq!(after_b, vec![(1001,)]);
    assert_eq!(scalar_i64(&conn, "SELECT COUNT(*) FROM b WHERE id = 3"), 0);
    let after_c: Vec<(i64,)> = conn.exec_rows("SELECT id FROM c WHERE tag = 'after-c' ORDER BY id");
    assert_eq!(after_c, vec![(1002,)]);
    let after_c_updated: Vec<(i64,)> =
        conn.exec_rows("SELECT id FROM c WHERE tag = 'after-c-updated' ORDER BY id");
    assert_eq!(after_c_updated, vec![(11,)]);
    assert_eq!(run_integrity_check(&conn), "ok");

    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    assert_eq!(mvcc_log_file_size(&tmp_db), 0);

    let reopened = TempDatabase::new_with_existent_with_opts(&tmp_db.path, tmp_db.db_opts);
    let reopened_conn = reopened.connect_limbo();
    assert_eq!(run_integrity_check(&reopened_conn), "ok");
    let reopened_a: Vec<(i64,)> =
        reopened_conn.exec_rows("SELECT id FROM a WHERE tag = 'after-a' ORDER BY id");
    assert_eq!(reopened_a, vec![(1000,)]);
    let reopened_b: Vec<(i64,)> =
        reopened_conn.exec_rows("SELECT id FROM b WHERE tag = 'after-b' ORDER BY id");
    assert_eq!(reopened_b, vec![(1001,)]);
    let reopened_c: Vec<(i64,)> =
        reopened_conn.exec_rows("SELECT id FROM c WHERE tag = 'after-c' ORDER BY id");
    assert_eq!(reopened_c, vec![(1002,)]);

    Ok(())
}

#[test]
fn test_mvcc_plain_vacuum_discards_reused_index_rootpage_state() -> anyhow::Result<()> {
    let tmp_db = TempDatabase::new_with_mvcc(
        "test_mvcc_plain_vacuum_discards_reused_index_rootpage_state.db",
    );
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")?;
    conn.execute("CREATE UNIQUE INDEX idx_old ON t(v COLLATE NOCASE)")?;
    conn.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b')")?;
    conn.execute("UPDATE t SET v = 'c' WHERE id = 1")?;
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    assert_eq!(mvcc_log_file_size(&tmp_db), 0);

    conn.execute("DROP INDEX idx_old")?;
    conn.execute("DROP TABLE t")?;
    conn.execute("CREATE TABLE u(id INTEGER PRIMARY KEY, v TEXT)")?;
    conn.execute("CREATE UNIQUE INDEX idx_new ON u(v COLLATE BINARY)")?;
    // Plain MVCC VACUUM is only legal after logical changes are checkpointed
    // into the B-tree image. The stale state being tested is the empty MVCC
    // index bucket that checkpoint GC leaves behind.
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    assert_eq!(mvcc_log_file_size(&tmp_db), 0);

    conn.execute("VACUUM")?;
    conn.execute("INSERT INTO u VALUES (1, 'a')")?;
    conn.execute("INSERT INTO u VALUES (2, 'A')")?;

    let indexed: Vec<(String,)> = conn.exec_rows("SELECT v FROM u INDEXED BY idx_new ORDER BY v");
    let scanned: Vec<(String,)> = conn.exec_rows("SELECT v FROM u NOT INDEXED ORDER BY v");
    assert_eq!(scanned, vec![("A".to_string(),), ("a".to_string(),)]);
    assert_eq!(
        indexed, scanned,
        "post-VACUUM MVCC index state must use idx_new's BINARY collation"
    );
    assert_eq!(run_integrity_check(&conn), "ok");

    Ok(())
}

#[test]
fn test_mvcc_plain_vacuum_after_checkpoint_of_rows_never_written() -> anyhow::Result<()> {
    let scenarios = [
        (
            "drop table with rows never written",
            "CREATE TABLE u(x); CREATE INDEX u_x ON u(x); INSERT INTO u VALUES (1); DROP TABLE u;",
            vec![(1, 1)],
        ),
        (
            "drop index with rows never written",
            "CREATE INDEX t_a ON t(a); INSERT INTO t VALUES (3, 3); DROP INDEX t_a;",
            vec![(1, 1), (3, 3)],
        ),
        (
            "delete rows never written",
            "CREATE INDEX t_a ON t(a); INSERT INTO t VALUES (2, 2); DELETE FROM t WHERE id = 2;",
            vec![(1, 1)],
        ),
    ];
    for passive_checkpoint in [false, true] {
        for (scenario, sql, expected_rows) in &scenarios {
            let opts =
                DatabaseOpts::new().with_experimental_mvcc_passive_checkpoint(passive_checkpoint);
            let tmp_db = TempDatabase::builder()
                .with_opts(opts)
                .with_mvcc(true)
                .build();
            let conn = tmp_db.connect_limbo();
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a INT)")?;
            conn.execute("INSERT INTO t VALUES (1, 1)")?;
            conn.execute(sql)?;
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;

            conn.execute("VACUUM")?;

            let rows: Vec<(i64, i64)> = conn.exec_rows("SELECT id, a FROM t ORDER BY id");
            assert_eq!(
                &rows, expected_rows,
                "{scenario}, passive_checkpoint={passive_checkpoint}"
            );
            assert_eq!(run_integrity_check(&conn), "ok");
        }
    }

    Ok(())
}

#[test]
fn test_mvcc_plain_vacuum_requires_checkpointed_image() -> anyhow::Result<()> {
    let tmp_db =
        TempDatabase::new_with_mvcc("test_mvcc_plain_vacuum_requires_checkpointed_image.db");
    let conn = tmp_db.connect_limbo();

    let expected_rows = populate_mvcc_vacuum_workload(&conn)?;

    let err = conn.execute("VACUUM").unwrap_err();
    assert_eq!(
        err.to_string(),
        "cannot VACUUM an MVCC database with uncheckpointed changes; run PRAGMA wal_checkpoint(TRUNCATE) first",
        "MVCC VACUUM must reject uncheckpointed logical changes"
    );

    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    assert_eq!(
        mvcc_log_file_size(&tmp_db),
        0,
        "MVCC log should be empty before plain VACUUM starts"
    );

    let before_hash = compute_plain_vacuum_dbhash(&tmp_db);
    conn.execute("VACUUM")?;
    assert_plain_vacuum_integrity_and_hash(&tmp_db, &conn, &before_hash);
    assert_plain_vacuum_folded_into_db_file(&tmp_db, &conn);
    assert_mvcc_vacuum_workload(&conn, &expected_rows)?;

    Ok(())
}

/// Size of the MVCC logical log header (`LOG_HDR_SIZE`): a log of this size has
/// no transaction frames.
const MVCC_LOG_HEADER_SIZE: u64 = 56;

#[test]
fn test_mvcc_plain_vacuum_accepts_header_only_log() -> anyhow::Result<()> {
    let tmp_db = TempDatabase::new_with_mvcc("test_mvcc_plain_vacuum_accepts_header_only_log.db");
    let conn = tmp_db.connect_limbo();
    assert_eq!(mvcc_log_file_size(&tmp_db), MVCC_LOG_HEADER_SIZE);
    conn.execute("VACUUM")?;
    assert_eq!(run_integrity_check(&conn), "ok");
    drop(conn);
    let path = tmp_db.path.clone();
    drop(tmp_db);

    let reopened = TempDatabase::new_with_existent(&path);
    let conn = reopened.connect_limbo();
    assert_eq!(mvcc_log_file_size(&reopened), MVCC_LOG_HEADER_SIZE);
    conn.execute("VACUUM")?;
    assert_eq!(run_integrity_check(&conn), "ok");

    Ok(())
}

#[test]
fn test_mvcc_plain_vacuum_after_switching_to_mvcc_with_existing_rows() -> anyhow::Result<()> {
    let tmp_db =
        TempDatabase::new("test_mvcc_plain_vacuum_after_switching_to_mvcc_with_existing_rows.db");
    let conn = tmp_db.connect_limbo();
    let mut expected_rows = populate_mvcc_vacuum_workload(&conn)?;
    conn.execute("PRAGMA journal_mode = 'mvcc'")?;
    assert_eq!(mvcc_log_file_size(&tmp_db), MVCC_LOG_HEADER_SIZE);
    // Reading the rows loads their versions into the MVCC store, which VACUUM
    // must drop before it rewrites the root pages.
    assert_mvcc_vacuum_workload(&conn, &expected_rows)?;

    let before_hash = compute_plain_vacuum_dbhash(&tmp_db);
    conn.execute("VACUUM")?;
    assert_plain_vacuum_integrity_and_hash(&tmp_db, &conn, &before_hash);
    assert_mvcc_vacuum_workload(&conn, &expected_rows)?;

    conn.execute("INSERT INTO t VALUES(1000, 'after-vacuum', 'z')")?;
    expected_rows.push((1000, "after-vacuum".to_string()));
    assert!(mvcc_log_file_size(&tmp_db) > MVCC_LOG_HEADER_SIZE);

    // One committed frame in the log must still block VACUUM, otherwise
    // recovery would replay it over the rewritten database file.
    let err = conn.execute("VACUUM").unwrap_err();
    assert_eq!(
        err.to_string(),
        "cannot VACUUM an MVCC database with uncheckpointed changes; run PRAGMA wal_checkpoint(TRUNCATE) first",
    );
    drop(conn);
    let path = tmp_db.path.clone();
    drop(tmp_db);

    // Recovery replays the frame written after VACUUM onto the vacuumed file.
    let reopened = TempDatabase::new_with_existent(&path);
    let conn = reopened.connect_limbo();
    assert_mvcc_vacuum_workload(&conn, &expected_rows)?;

    Ok(())
}

#[test]
fn test_mvcc_plain_vacuum_accepts_log_with_only_a_torn_frame() -> anyhow::Result<()> {
    let tmp_db = TempDatabase::new("test_mvcc_plain_vacuum_accepts_log_with_only_a_torn_frame.db");
    let conn = tmp_db.connect_limbo();
    let mut expected_rows = populate_mvcc_vacuum_workload(&conn)?;
    conn.execute("PRAGMA journal_mode = 'mvcc'")?;
    conn.execute("INSERT INTO t VALUES(1000, 'torn', 'z')")?;
    drop(conn);
    let path = tmp_db.path.clone();
    let log_path = tmp_db.path.with_extension("db-log");
    drop(tmp_db);

    // Cut the last byte off the only frame, as a crash during its commit
    // would leave it. Recovery drops the frame but leaves its bytes in the file.
    let log_size = std::fs::metadata(&log_path)?.len();
    assert!(log_size > MVCC_LOG_HEADER_SIZE);
    std::fs::OpenOptions::new()
        .write(true)
        .open(&log_path)?
        .set_len(log_size - 1)?;

    let reopened = TempDatabase::new_with_existent(&path);
    let conn = reopened.connect_limbo();
    assert_eq!(mvcc_log_file_size(&reopened), log_size - 1);
    assert_mvcc_vacuum_workload(&conn, &expected_rows)?;
    let before_hash = compute_plain_vacuum_dbhash(&reopened);
    conn.execute("VACUUM")?;
    assert_plain_vacuum_integrity_and_hash(&reopened, &conn, &before_hash);
    drop(conn);
    drop(reopened);

    // Recovery after VACUUM still drops the torn frame.
    let reopened = TempDatabase::new_with_existent(&path);
    let conn = reopened.connect_limbo();
    assert_mvcc_vacuum_workload(&conn, &expected_rows)?;

    // The next commit writes its frame over the torn bytes.
    conn.execute("INSERT INTO t VALUES(1001, 'after-vacuum', 'z')")?;
    expected_rows.push((1001, "after-vacuum".to_string()));
    drop(conn);
    drop(reopened);
    let reopened = TempDatabase::new_with_existent(&path);
    let conn = reopened.connect_limbo();
    assert_mvcc_vacuum_workload(&conn, &expected_rows)?;

    Ok(())
}

#[test]
fn test_mvcc_plain_vacuum_after_checkpoint_preserves_mvcc_state() -> anyhow::Result<()> {
    let tmp_db = TempDatabase::new_with_mvcc(
        "test_mvcc_plain_vacuum_after_checkpoint_preserves_mvcc_state.db",
    );
    let conn = tmp_db.connect_limbo();
    let mut expected_rows = populate_mvcc_vacuum_workload(&conn)?;

    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    assert_eq!(
        mvcc_log_file_size(&tmp_db),
        0,
        "MVCC log should be empty before plain VACUUM starts"
    );

    let before_hash = compute_plain_vacuum_dbhash(&tmp_db);
    conn.execute("VACUUM")?;
    assert_plain_vacuum_integrity_and_hash(&tmp_db, &conn, &before_hash);
    assert_plain_vacuum_folded_into_db_file(&tmp_db, &conn);
    assert_mvcc_vacuum_workload(&conn, &expected_rows)?;

    conn.execute("INSERT INTO t VALUES(1000, 'after-vacuum', 'z')")?;
    conn.execute("UPDATE t SET tag = 'after-update' WHERE id = 1")?;
    conn.execute("DELETE FROM t WHERE id = 2")?;

    expected_rows.retain(|(id, _)| *id != 2);
    if let Some((_, tag)) = expected_rows.iter_mut().find(|(id, _)| *id == 1) {
        *tag = "after-update".to_string();
    }
    expected_rows.push((1000, "after-vacuum".to_string()));
    expected_rows.sort_by_key(|(id, _)| *id);

    assert_mvcc_vacuum_workload(&conn, &expected_rows)?;
    assert!(
        mvcc_log_file_size(&tmp_db) > 0,
        "post-VACUUM MVCC writes should use the logical log"
    );

    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    assert_eq!(
        mvcc_log_file_size(&tmp_db),
        0,
        "checkpoint after post-VACUUM writes should truncate the MVCC log"
    );

    let path = tmp_db.path.clone();
    drop(conn);
    drop(tmp_db);

    let reopened = TempDatabase::new_with_existent(&path);
    let reopened_conn = reopened.connect_limbo();
    assert_mvcc_vacuum_workload(&reopened_conn, &expected_rows)?;

    Ok(())
}

#[test]
fn test_mvcc_plain_vacuum_active_tx_returns_busy() -> anyhow::Result<()> {
    for (scenario, db_name) in [
        (
            "read",
            "test_mvcc_plain_vacuum_active_read_tx_returns_busy.db",
        ),
        (
            "write",
            "test_mvcc_plain_vacuum_active_write_tx_returns_busy.db",
        ),
    ] {
        let tmp_db = TempDatabase::new_with_mvcc(db_name);
        let vacuum_conn = tmp_db.connect_limbo();
        let blocker = tmp_db.connect_limbo();

        let expected_rows = populate_mvcc_vacuum_workload(&vacuum_conn)?;
        vacuum_conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;

        match scenario {
            "read" => {
                blocker.execute("BEGIN")?;
                let rows: Vec<(i64,)> = blocker.exec_rows("SELECT COUNT(*) FROM t");
                assert_eq!(rows, vec![(expected_rows.len() as i64,)]);
            }
            "write" => {
                blocker.execute("BEGIN IMMEDIATE")?;
                blocker.execute("INSERT INTO t VALUES(1000, 'uncommitted', 'pending')")?;
            }
            other => unreachable!("unexpected MVCC VACUUM blocker scenario: {other}"),
        }

        let result = vacuum_conn.execute("VACUUM");
        assert!(
            matches!(result, Err(LimboError::Busy)),
            "active MVCC {scenario} transaction should make VACUUM return Busy, got {result:?}"
        );

        blocker.execute("ROLLBACK")?;
        let before_hash = compute_plain_vacuum_dbhash(&tmp_db);
        vacuum_conn.execute("VACUUM")?;
        assert_plain_vacuum_integrity_and_hash(&tmp_db, &vacuum_conn, &before_hash);
        assert_plain_vacuum_folded_into_db_file(&tmp_db, &vacuum_conn);
        assert_mvcc_vacuum_workload(&vacuum_conn, &expected_rows)?;
    }

    Ok(())
}

fn open_queued_db(io: Arc<QueuedIo>, path: &str) -> anyhow::Result<Arc<Database>> {
    Ok(Database::open_file_with_flags(
        io,
        path,
        Default::default(),
        DatabaseOpts::new().with_vacuum(true),
        None,
        Arc::new(SqliteDialect),
    )?)
}

fn populate_queued_multibatch(conn: &Arc<Connection>) -> anyhow::Result<()> {
    conn.execute("PRAGMA page_size = 512")?;
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, payload TEXT)")?;
    conn.execute("CREATE INDEX idx_t_payload ON t(payload)")?;
    for i in 0..220 {
        conn.execute(format!("INSERT INTO t VALUES({i}, '{}')", "q".repeat(350)))?;
    }
    conn.execute("DELETE FROM t WHERE id % 5 = 0")?;
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    Ok(())
}

#[test]
fn test_plain_vacuum_reset_during_checkpoint_io_cleans_up_checkpoint_and_vacuum_locks(
) -> anyhow::Result<()> {
    // Park plain VACUUM after copy-back has committed but while the final
    // TRUNCATE checkpoint is still yielding I/O. Resetting the statement from
    // that state exercises the fallback `AbortCheckpoint` cleanup path in
    // `vacuum_in_place_cleanup()`: it must tear down checkpoint state and
    // release the VACUUM gate so a fresh reader, checkpoint, and VACUUM can
    // all proceed on the same database afterward.
    let io = Arc::new(QueuedIo::new());
    let path = "queued-vacuum-reset-during-checkpoint.db";
    let source_wal_path = format!("{path}-wal");
    let db = open_queued_db(io.clone(), path)?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;

    populate_queued_multibatch(&conn)?;

    let mut stmt = conn.prepare("VACUUM")?;
    let mut saw_source_wal_batch_write = false;
    let mut reached_checkpoint_io = false;

    loop {
        match stmt.step()? {
            StepResult::Done => {
                anyhow::bail!("VACUUM finished before reaching checkpoint I/O")
            }
            StepResult::Row => continue,
            StepResult::Busy | StepResult::Interrupt => {
                anyhow::bail!("unexpected non-IO result while staging checkpoint cleanup test")
            }
            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                while let Some(event) = io.step_one()? {
                    if event.path == source_wal_path && event.kind == QueuedIoOpKind::Pwritev {
                        saw_source_wal_batch_write = true;
                    }

                    if saw_source_wal_batch_write
                        && event.path == path
                        && matches!(
                            event.kind,
                            QueuedIoOpKind::Pwrite
                                | QueuedIoOpKind::Sync
                                | QueuedIoOpKind::Truncate
                        )
                    {
                        reached_checkpoint_io = true;
                        break;
                    }
                }

                if reached_checkpoint_io {
                    break;
                }
            }
        }
    }

    stmt.reset()?;

    let reader = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    assert_eq!(scalar_i64(&reader, "SELECT COUNT(*) FROM t"), 176);
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    let before_schema = normalized_schema_snapshot(&conn);
    conn.execute("VACUUM")?;
    assert_eq!(run_integrity_check(&conn), "ok");
    assert_eq!(scalar_i64(&conn, "SELECT COUNT(*) FROM t"), 176);
    assert_eq!(
        normalized_schema_snapshot(&conn),
        before_schema,
        "plain VACUUM should preserve normalized sqlite_schema entries"
    );

    Ok(())
}

/// Regression test for #6358: VACUUM INTO must not panic with
/// "StepResult::IO returned but no completions available" when the destination
/// INSERT statement returns StepResult::IO with no I/O completions to hand off.
/// After the VACUUM INTO completes, the source database must still be usable
/// for subsequent reads and writes (including index-driven queries).
#[test]
fn test_vacuum_into_followed_by_writes_and_indexed_read() -> anyhow::Result<()> {
    let tmp_db = TempDatabase::new_empty();
    let conn = tmp_db.connect_limbo();

    conn.execute("PRAGMA page_size = 512")?;
    conn.execute("CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT UNIQUE, c TEXT)")?;
    conn.execute(
        "INSERT INTO t \
         SELECT value, 'b6_' || value, hex(zeroblob(20)) \
         FROM generate_series(1, 80)",
    )?;
    conn.execute("DELETE FROM t WHERE a % 3 = 0")?;
    conn.execute("CREATE INDEX i_c ON t(c, b)")?;

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("anything.db");
    let dest_path_str = dest_path.to_str().unwrap();
    conn.execute(format!("VACUUM INTO '{dest_path_str}'"))?;

    conn.execute("INSERT INTO t VALUES(100, 'b6_100', 'tail6')")?;
    conn.execute("UPDATE t SET c = 'changed6_' || a WHERE a BETWEEN 10 AND 20")?;

    assert_eq!(
        scalar_i64(&conn, "SELECT count(*) FROM t INDEXED BY i_c WHERE c >= ''"),
        55
    );

    Ok(())
}

/// test to check that vacuum into connection state is reset if it is
/// interrupted mid way
#[test]
fn test_vacuum_into_busy_after_source_begin_rolls_back_source_txn() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = Database::open_file_with_flags(
        io,
        ":memory:",
        OpenFlags::Create,
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t(x)").unwrap();
    conn.execute("INSERT INTO t VALUES (1)").unwrap();

    let source_txn_progress_calls = Arc::new(AtomicUsize::new(0));
    let did_interrupt = Arc::new(AtomicBool::new(false));
    let conn_for_progress = conn.clone();
    let source_txn_progress_calls_for_handler = source_txn_progress_calls.clone();
    let did_interrupt_for_handler = did_interrupt.clone();
    conn.set_progress_handler(
        1,
        Some(Box::new(move || {
            if !conn_for_progress.get_auto_commit() {
                let calls = source_txn_progress_calls_for_handler.fetch_add(1, Ordering::SeqCst);
                calls >= 10 && !did_interrupt_for_handler.swap(true, Ordering::SeqCst)
            } else {
                false
            }
        })),
    );

    let dest_dir = tempfile::TempDir::new().unwrap();
    let dest_path = dest_dir.path().join("busy_vacuum.db");
    let dest_path = dest_path.to_str().expect("temp path should be UTF-8");
    let mut stmt = conn.prepare(format!("VACUUM INTO '{dest_path}'")).unwrap();
    let step = stmt.step().unwrap();
    conn.set_progress_handler(0, None);

    assert!(
        matches!(step, StepResult::Busy),
        "progress interruption inside VACUUM INTO should surface as Busy, got {step:?}"
    );
    assert!(
        source_txn_progress_calls.load(Ordering::SeqCst) > 10,
        "test should interrupt after VACUUM INTO opens the source transaction"
    );
    assert!(
        did_interrupt.load(Ordering::SeqCst),
        "progress handler should have interrupted VACUUM INTO exactly once"
    );
    assert!(
        conn.get_auto_commit(),
        "Busy cleanup should roll back the source transaction before returning"
    );
}

/// same like `test_vacuum_into_busy_after_source_begin_rolls_back_source_txn`
/// but for attached dbs
#[test]
fn test_cleanup_vacuum_into_rolls_back_attached_only_source_txn() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let dir = tempfile::TempDir::new().unwrap();
    let main_path = dir.path().join("vacuum-into-cleanup-main.db");
    let attached_path = dir.path().join("vacuum-into-cleanup-attached.db");
    let dest_path = dir.path().join("vacuum-into-cleanup-dest.db");

    let io: Arc<dyn IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
    let db = Database::open_file_with_flags(
        io,
        main_path.to_str().unwrap(),
        OpenFlags::Create,
        DatabaseOpts::new().with_attach(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    conn.execute(format!(
        "ATTACH DATABASE '{}' AS att",
        attached_path.display()
    ))
    .unwrap();
    conn.execute("CREATE TABLE att.t(x)").unwrap();
    conn.execute("INSERT INTO att.t VALUES (1)").unwrap();

    let attached_db_id = conn.get_database_id_by_name("att").unwrap();
    let attached_pager = conn.get_pager_from_database_index(&attached_db_id).unwrap();

    let source_txn_progress_calls = Arc::new(AtomicUsize::new(0));
    let did_interrupt = Arc::new(AtomicBool::new(false));
    let main_held_read_lock = Arc::new(AtomicBool::new(false));
    let attached_held_read_lock = Arc::new(AtomicBool::new(false));
    let conn_for_progress = conn.clone();
    let attached_pager_for_progress = attached_pager.clone();
    let source_txn_progress_calls_for_handler = source_txn_progress_calls.clone();
    let did_interrupt_for_handler = did_interrupt.clone();
    let main_held_read_lock_for_handler = main_held_read_lock.clone();
    let attached_held_read_lock_for_handler = attached_held_read_lock.clone();
    conn.set_progress_handler(
        1,
        Some(Box::new(move || {
            if conn_for_progress.get_auto_commit() {
                return false;
            }
            let calls = source_txn_progress_calls_for_handler.fetch_add(1, Ordering::SeqCst);
            let interrupt = calls >= 10 && !did_interrupt_for_handler.swap(true, Ordering::SeqCst);
            if interrupt {
                main_held_read_lock_for_handler.store(
                    conn_for_progress.get_pager().holds_read_lock(),
                    Ordering::SeqCst,
                );
                attached_held_read_lock_for_handler.store(
                    attached_pager_for_progress.holds_read_lock(),
                    Ordering::SeqCst,
                );
            }
            interrupt
        })),
    );

    let mut stmt = conn
        .prepare(format!("VACUUM att INTO '{}'", dest_path.display()))
        .unwrap();
    let step = stmt.step().unwrap();
    conn.set_progress_handler(0, None);

    assert!(
        matches!(step, StepResult::Busy),
        "progress interruption inside VACUUM INTO should surface as Busy, got {step:?}"
    );
    assert!(
        did_interrupt.load(Ordering::SeqCst),
        "progress handler should have interrupted VACUUM INTO exactly once"
    );
    assert!(
        !main_held_read_lock.load(Ordering::SeqCst),
        "attached-only cleanup regression requires the main pager to stay lock-free"
    );
    assert!(
        attached_held_read_lock.load(Ordering::SeqCst),
        "attached source pager should hold the pinned read snapshot"
    );

    assert!(
        conn.get_auto_commit(),
        "cleanup should restore auto-commit without going through SQL ROLLBACK"
    );
    assert!(
        !attached_pager.holds_read_lock(),
        "cleanup should release the attached source read snapshot"
    );
    drop(stmt);

    conn.execute("INSERT INTO att.t VALUES (2)").unwrap();
    let mut stmt = conn.prepare("SELECT COUNT(*) FROM att.t").unwrap();
    let mut count = 0_i64;
    stmt.run_with_row_callback(|row| {
        count = row.get(0)?;
        Ok(())
    })
    .unwrap();
    assert_eq!(count, 2);
}

#[test]
fn test_in_place_vacuum_succeeds_and_releases_source_locks() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = Database::open_file_with_flags(
        io,
        "in-place-vacuum-design-b.db",
        OpenFlags::Create,
        DatabaseOpts::new().with_vacuum(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, value TEXT)")
        .unwrap();
    for i in 0..128 {
        conn.execute(format!("INSERT INTO t VALUES ({i}, 'value-{i}')"))
            .unwrap();
    }
    conn.execute("DELETE FROM t WHERE id % 2 = 0").unwrap();

    conn.execute("VACUUM").unwrap();

    let mut stmt = conn
        .prepare("SELECT count(*), coalesce(sum(id), 0) FROM t")
        .unwrap();
    let mut count = 0_i64;
    let mut sum = 0_i64;
    stmt.run_with_row_callback(|row| {
        count = row.get(0)?;
        sum = row.get(1)?;
        Ok(())
    })
    .unwrap();
    assert_eq!(count, 64);
    assert_eq!(sum, (1..128).step_by(2).sum::<i64>());
    assert!(conn.get_auto_commit());

    let pager = conn.get_pager();
    assert!(!pager.holds_read_lock());
    assert!(!pager.holds_write_lock());
}

#[test]
fn test_in_place_vacuum_busy_before_copyback_restores_source_txn() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = Database::open_file_with_flags(
        io,
        "in-place-vacuum-busy-before-copyback.db",
        OpenFlags::Create,
        DatabaseOpts::new().with_vacuum(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, value TEXT)")
        .unwrap();
    for i in 0..32 {
        conn.execute(format!("INSERT INTO t VALUES ({i}, 'value-{i}')"))
            .unwrap();
    }

    let did_interrupt = Arc::new(AtomicBool::new(false));
    let conn_for_progress = conn.clone();
    let did_interrupt_for_handler = did_interrupt.clone();
    conn.set_progress_handler(
        1,
        Some(Box::new(move || {
            !conn_for_progress.get_auto_commit()
                && !did_interrupt_for_handler.swap(true, Ordering::SeqCst)
        })),
    );

    let mut stmt = conn.prepare("VACUUM").unwrap();
    let step = stmt.step().unwrap();
    conn.set_progress_handler(0, None);

    assert!(
        matches!(step, StepResult::Busy),
        "progress interruption inside in-place VACUUM should surface as Busy, got {step:?}"
    );
    assert!(
        did_interrupt.load(Ordering::SeqCst),
        "test should interrupt after in-place VACUUM opens the source snapshot"
    );
    assert!(
        conn.get_auto_commit(),
        "Busy cleanup should restore auto-commit before returning"
    );
    let pager = conn.get_pager();
    assert!(!pager.holds_read_lock());
    assert!(!pager.holds_write_lock());
}

#[test]
fn in_place_vacuum_with_sync_off_syncs_source_db_once_and_wal_twice() -> turso_core::Result<()> {
    let io = Arc::new(SyncCountingIo::new("vacuum-source.db"));
    let io_dyn: Arc<dyn IO> = io.clone();
    let db = Database::open_file_with_flags(
        io_dyn,
        "vacuum-source.db",
        OpenFlags::Create,
        DatabaseOpts::new().with_vacuum(true),
        None,
        Arc::new(SqliteDialect),
    )?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    conn.set_sync_mode(turso_core::SyncMode::Off);

    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")?;
    conn.execute("INSERT INTO t VALUES (1, 'x')")?;
    conn.execute("INSERT INTO t VALUES (2, 'y')")?;

    let before = io.counts();
    assert_eq!(
        before.db, 1,
        "creating the database does exactly one source db fsync (page 1 must be \
         durable before the first WAL commit, even with synchronous=OFF); \
         ordinary writes must not add more"
    );

    conn.execute("VACUUM")?;

    let after = io.counts();
    assert_eq!(
        after.db - before.db,
        1,
        "in-place VACUUM must do exactly one source DB fsync before truncating WAL"
    );
    assert_eq!(
        after.wal - before.wal,
        2,
        "in-place VACUUM with synchronous=OFF must do one WAL fsync before backfill \
         (the checkpoint crash-atomicity barrier; VACUUM forces the checkpoint to \
         synchronous=FULL) and one after truncation"
    );

    Ok(())
}

#[test]
fn in_place_vacuum_with_sync_full_adds_pre_publish_wal_sync() -> turso_core::Result<()> {
    let io = Arc::new(SyncCountingIo::new("vacuum-source-full.db"));
    let io_dyn: Arc<dyn IO> = io.clone();
    let db = Database::open_file_with_flags(
        io_dyn,
        "vacuum-source-full.db",
        OpenFlags::Create,
        DatabaseOpts::new().with_vacuum(true),
        None,
        Arc::new(SqliteDialect),
    )?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    conn.set_sync_mode(turso_core::SyncMode::Off);
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")?;
    conn.execute("INSERT INTO t VALUES (1, 'x')")?;
    conn.execute("INSERT INTO t VALUES (2, 'y')")?;

    conn.set_sync_mode(turso_core::SyncMode::Full);
    let before = io.counts();

    conn.execute("VACUUM")?;

    let after = io.counts();
    assert_eq!(
        after.db - before.db,
        1,
        "in-place VACUUM must still do exactly one source DB fsync under synchronous=FULL"
    );
    assert_eq!(
        after.wal - before.wal,
        3,
        "in-place VACUUM with synchronous=FULL must do one WAL fsync before publish, \
         one before backfill (the checkpoint crash-atomicity barrier), and one after \
         truncation"
    );

    Ok(())
}

/// The statements that VACUUM INTO runs on the source connection, such as
/// the one that reads its schema, can yield before their transaction starts.
/// VACUUM INTO must pass such a yield on to its caller.
#[test]
fn vacuum_into_passes_on_yields_of_its_nested_statements() -> turso_core::Result<()> {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = Database::open_file_with_flags(
        io,
        "vacuum-yield-source.db",
        OpenFlags::Create,
        DatabaseOpts::new().with_vacuum(true),
        None,
        Arc::new(SqliteDialect),
    )?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, payload TEXT)")?;
    conn.execute("CREATE INDEX idx_t_payload ON t(payload)")?;
    for id in 1..=8 {
        conn.execute(format!("INSERT INTO t VALUES({id}, 'payload-{id}')"))?;
    }

    let injector = YieldOnEveryOtherTransactionStart::new();
    conn.set_yield_injector(Some(injector.clone()));
    let dest_dir = TempDir::new().unwrap();
    let dest_path = dest_dir.path().join("vacuum-yield-target.db");
    let mut stmt = conn.prepare(format!("VACUUM INTO '{}'", dest_path.to_str().unwrap()))?;
    loop {
        match stmt.step()? {
            StepResult::Done => break,
            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                stmt.get_pager().io.step()?
            }
            other => panic!("unexpected step result from VACUUM INTO: {other:?}"),
        }
    }
    drop(stmt);
    conn.set_yield_injector(None);
    assert!(
        injector.yields() > 1,
        "the statements nested in VACUUM INTO must yield too"
    );

    let dest_db = TempDatabase::new_with_existent(&dest_path);
    let dest_conn = dest_db.connect_limbo();
    assert_eq!(scalar_i64(&dest_conn, "SELECT COUNT(*) FROM t"), 8);
    Ok(())
}

/// When a VACUUM target build fails, its cleanup ends the open transaction
/// and drops the statement it holds, so the target connection holds no locks
/// and can run statements again.
#[test]
fn vacuum_target_build_cleanup_clears_target_connection_state() -> turso_core::Result<()> {
    let io: Arc<dyn IO> = Arc::new(turso_core::PlatformIO::new()?);
    let target_dir = TempDir::new().unwrap();
    let target_path = target_dir.path().join("target.db");
    let target_db = Database::open_file_with_flags(
        io,
        target_path.to_str().unwrap(),
        OpenFlags::Create,
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )?;
    let target_conn = target_db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    target_conn.execute("CREATE TABLE seed(x)")?;

    let helper_stmt = target_conn.prepare_internal("SELECT 1")?;
    target_conn.execute("BEGIN IMMEDIATE")?;
    target_conn.execute("INSERT INTO seed VALUES (1)")?;
    let pager = target_conn.get_pager();

    assert!(!target_conn.get_auto_commit());
    assert!(target_conn.is_nested_stmt());

    turso_core::vdbe::vacuum::clean_up_target_build_after_error(target_conn.clone(), helper_stmt)?;

    assert!(target_conn.get_auto_commit());
    assert_eq!(
        target_conn.get_tx_state(),
        turso_core::connection::TransactionState::None
    );
    assert!(!target_conn.is_nested_stmt());
    assert!(!pager.holds_read_lock());
    assert!(!pager.holds_write_lock());
    let rows: Vec<(i64,)> = target_conn.exec_rows("SELECT COUNT(*) FROM seed");
    assert_eq!(
        rows.len(),
        1,
        "target cleanup should leave the connection queryable"
    );

    Ok(())
}

/// In-place VACUUM installs the schema it reads back from the rebuilt
/// database. That schema must keep the tables, the indexes, and the
/// built-in table-valued functions.
#[turso_macros::test]
fn test_plain_vacuum_keeps_tables_indexes_and_table_valued_functions(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")?;
    conn.execute("CREATE INDEX idx_t_v ON t(v)")?;
    conn.execute("INSERT INTO t VALUES (1, 'x'), (2, 'y')")?;

    conn.execute("VACUUM")?;

    assert_eq!(
        scalar_i64(&conn, "SELECT id FROM t INDEXED BY idx_t_v WHERE v = 'y'"),
        2
    );
    assert_eq!(
        scalar_i64(&conn, "SELECT COUNT(*) FROM generate_series(1, 3)"),
        3
    );
    Ok(())
}

/// Yields at the start of every other transaction that the connection's
/// statements begin, so that each statement yields once and then goes on.
#[derive(Debug, Default)]
struct YieldOnEveryOtherTransactionStart {
    visits: AtomicUsize,
}

impl YieldOnEveryOtherTransactionStart {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn yields(&self) -> usize {
        self.visits.load(StdOrdering::SeqCst).div_ceil(2)
    }
}

impl YieldInjector for YieldOnEveryOtherTransactionStart {
    fn should_yield(&self, _instance_id: u64, _selection_key: u64, point: YieldPoint) -> bool {
        point == TransactionYieldPoint::BeforeStart.point()
            && self.visits.fetch_add(1, StdOrdering::SeqCst) % 2 == 0
    }
}

// ---------------------------------------------------------------------------
// Encrypted VACUUM tests
// ---------------------------------------------------------------------------

const VACUUM_ENC_CIPHER: &str = "aegis256";
const VACUUM_ENC_HEXKEY: &str = "b1bbfda4f589dc9daaf004fe21111e00dc00c98237102f5c7002a5669fc76327";

#[test]
fn test_vacuum_into_encryption_requires_opt_in() -> anyhow::Result<()> {
    let tmp_db = TempDatabase::builder()
        .with_opts(DatabaseOpts::new())
        .build();
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, value TEXT)")?;
    conn.execute("INSERT INTO t VALUES (1, 'secret')")?;

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("encrypted.db");
    let uri = format!(
        "file:{}?cipher={VACUUM_ENC_CIPHER}&hexkey={VACUUM_ENC_HEXKEY}",
        dest_path.display()
    );
    let err = conn
        .execute(format!("VACUUM INTO '{uri}'"))
        .expect_err("destination encryption should require the encryption feature");

    assert!(matches!(
        err,
        LimboError::InvalidArgument(ref message) if message == "encryption is an opt in feature"
    ));
    assert!(
        !dest_path.exists(),
        "invalid encryption options must not create a destination file"
    );
    Ok(())
}

/// Without the encryption opt-in, a destination with cipher and hexkey gets the opt-in error,
/// whichever parameter is wrong. With the opt-in, the error names the wrong parameter. No case
/// creates a file.
#[test]
fn test_vacuum_into_encryption_checks_opt_in_before_key() -> anyhow::Result<()> {
    let short_key = "00112233445566778899aabbccddeeff";
    let cases = [
        (
            format!("cipher=foo&hexkey={VACUUM_ENC_HEXKEY}"),
            "Unknown cipher name: foo",
        ),
        (
            "cipher=aegis256&hexkey=zz".to_string(),
            "Invalid hex string: Invalid character 'z' at position 0",
        ),
        (
            format!("cipher=aegis256&hexkey={short_key}"),
            "Invalid key size for Aegis256: expected 32 bytes, got 16",
        ),
    ];
    for enable_encryption in [false, true] {
        let tmp_db = TempDatabase::builder()
            .with_opts(DatabaseOpts::new().with_encryption(enable_encryption))
            .build();
        let conn = tmp_db.connect_limbo();
        conn.execute("CREATE TABLE t(x)")?;
        let dir = TempDir::new()?;
        for (params, message_with_opt_in) in &cases {
            let dest_path = dir.path().join("encrypted.db");
            let err = conn
                .execute(format!(
                    "VACUUM INTO 'file:{}?{params}'",
                    dest_path.display()
                ))
                .expect_err("invalid encryption parameters must be refused");
            let expected = if enable_encryption {
                *message_with_opt_in
            } else {
                "encryption is an opt in feature"
            };
            assert!(
                matches!(err, LimboError::InvalidArgument(ref message) if message == expected),
                "opt-in {enable_encryption}, {params}: {err}"
            );
            assert!(!dest_path.exists(), "{params}");
        }
    }
    Ok(())
}

/// An attached database uses the encryption opt-in of the main database, so VACUUM INTO can
/// write an encrypted copy of a plaintext attachment.
#[turso_macros::test]
fn test_vacuum_into_encrypts_plaintext_attached_source(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    let dir = TempDir::new()?;
    let aux_path = dir.path().join("aux.db");
    conn.execute(format!(
        "ATTACH '{}' AS aux",
        escape_sqlite_string_literal(aux_path.to_str().unwrap())
    ))?;
    let sentinel = "ATTACHED_PLAINTEXT_SENTINEL";
    conn.execute("CREATE TABLE aux.t(id INTEGER PRIMARY KEY, value TEXT)")?;
    conn.execute(format!("INSERT INTO aux.t VALUES (1, '{sentinel}')"))?;

    let dest_path = dir.path().join("encrypted.db");
    let uri = format!(
        "file:{}?cipher={VACUUM_ENC_CIPHER}&hexkey={VACUUM_ENC_HEXKEY}",
        dest_path.display()
    );
    conn.execute(format!("VACUUM aux INTO '{uri}'"))?;

    assert!(!file_contains(&dest_path, sentinel));
    let (_io, dest_conn) = Connection::from_uri(
        &uri,
        DatabaseOpts::new().with_encryption(true),
        Arc::new(SqliteDialect),
    )?;
    let rows: Vec<(i64, String)> = dest_conn.exec_rows("SELECT id, value FROM t");
    assert_eq!(rows, vec![(1, sentinel.to_string())]);
    assert_eq!(run_integrity_check(&dest_conn), "ok");
    Ok(())
}

/// Without the encryption opt-in, VACUUM INTO refuses an encrypted copy of a plaintext
/// attachment before it creates a file. An attachment opened with its own cipher and key can
/// still be copied with encryption, because ATTACH accepts URI credentials without the opt-in.
#[test]
fn test_vacuum_into_attached_source_without_opt_in() -> anyhow::Result<()> {
    let tmp_db = TempDatabase::builder()
        .with_opts(DatabaseOpts::new().with_attach(true))
        .build();
    let conn = tmp_db.connect_limbo();
    let dir = TempDir::new()?;
    let plain_path = dir.path().join("plain.db");
    conn.execute(format!(
        "ATTACH '{}' AS plain",
        escape_sqlite_string_literal(plain_path.to_str().unwrap())
    ))?;
    conn.execute("CREATE TABLE plain.t(x)")?;
    conn.execute("INSERT INTO plain.t VALUES ('plain row')")?;
    let enc_uri = format!(
        "file:{}?cipher={VACUUM_ENC_CIPHER}&hexkey={VACUUM_ENC_HEXKEY}",
        dir.path().join("enc.db").display()
    );
    conn.execute(format!("ATTACH '{enc_uri}' AS enc"))?;
    conn.execute("CREATE TABLE enc.t(x)")?;
    conn.execute("INSERT INTO enc.t VALUES ('encrypted row')")?;

    let plain_copy = dir.path().join("plain-copy.db");
    let err = conn
        .execute(format!(
            "VACUUM plain INTO 'file:{}?cipher={VACUUM_ENC_CIPHER}&hexkey={VACUUM_ENC_HEXKEY}'",
            plain_copy.display()
        ))
        .expect_err("a plaintext attachment needs the opt-in for an encrypted copy");
    assert!(matches!(
        err,
        LimboError::InvalidArgument(ref message) if message == "encryption is an opt in feature"
    ));
    assert!(!plain_copy.exists());

    let enc_copy = dir.path().join("enc-copy.db");
    let enc_copy_uri = format!(
        "file:{}?cipher={VACUUM_ENC_CIPHER}&hexkey={VACUUM_ENC_HEXKEY}",
        enc_copy.display()
    );
    conn.execute(format!("VACUUM enc INTO '{enc_copy_uri}'"))?;
    conn.execute(format!("ATTACH '{enc_copy_uri}' AS enc_copy"))?;
    let rows: Vec<(String,)> = conn.exec_rows("SELECT x FROM enc_copy.t");
    assert_eq!(rows, vec![("encrypted row".to_string(),)]);
    assert!(!file_contains(&enc_copy, "encrypted row"));
    Ok(())
}

/// The encryption opt-in for the copy of an attachment comes from the main database of the
/// connection that runs VACUUM INTO, also when another connection in this process opened the
/// attached file first.
#[test]
fn test_vacuum_into_attached_source_uses_opt_in_of_running_connection() -> anyhow::Result<()> {
    let with_opt_in = TempDatabase::builder()
        .with_opts(DatabaseOpts::new().with_attach(true).with_encryption(true))
        .build();
    let without_opt_in = TempDatabase::builder()
        .with_opts(DatabaseOpts::new().with_attach(true))
        .build();
    let dir = TempDir::new()?;
    let encrypted_uri = |path: &Path| {
        format!(
            "file:{}?cipher={VACUUM_ENC_CIPHER}&hexkey={VACUUM_ENC_HEXKEY}",
            path.display()
        )
    };

    let first_path = dir.path().join("first-opened-with-opt-in.db");
    let first_path_sql = escape_sqlite_string_literal(first_path.to_str().unwrap());
    let opted_in_opener = with_opt_in.connect_limbo();
    opted_in_opener.execute(format!("ATTACH '{first_path_sql}' AS aux"))?;
    opted_in_opener.execute("CREATE TABLE aux.t(x)")?;
    opted_in_opener.execute("INSERT INTO aux.t VALUES ('first row')")?;
    let plain_runner = without_opt_in.connect_limbo();
    plain_runner.execute(format!("ATTACH '{first_path_sql}' AS aux"))?;
    let refused_copy = dir.path().join("refused.db");
    let err = plain_runner
        .execute(format!(
            "VACUUM aux INTO '{}'",
            encrypted_uri(&refused_copy)
        ))
        .expect_err("the connection that runs VACUUM INTO did not opt in to encryption");
    assert!(
        matches!(
            err,
            LimboError::InvalidArgument(ref message) if message == "encryption is an opt in feature"
        ),
        "{err}"
    );
    assert!(!refused_copy.exists());

    let second_path = dir.path().join("first-opened-without-opt-in.db");
    let second_path_sql = escape_sqlite_string_literal(second_path.to_str().unwrap());
    let plain_opener = without_opt_in.connect_limbo();
    plain_opener.execute(format!("ATTACH '{second_path_sql}' AS aux"))?;
    plain_opener.execute("CREATE TABLE aux.t(x)")?;
    plain_opener.execute("INSERT INTO aux.t VALUES ('second row')")?;
    let opted_in_runner = with_opt_in.connect_limbo();
    opted_in_runner.execute(format!("ATTACH '{second_path_sql}' AS aux"))?;
    let encrypted_copy = dir.path().join("encrypted.db");
    opted_in_runner.execute(format!(
        "VACUUM aux INTO '{}'",
        encrypted_uri(&encrypted_copy)
    ))?;
    assert!(!file_contains(&encrypted_copy, "second row"));
    let (_io, copy_conn) = Connection::from_uri(
        &encrypted_uri(&encrypted_copy),
        DatabaseOpts::new().with_encryption(true),
        Arc::new(SqliteDialect),
    )?;
    let rows: Vec<(String,)> = copy_conn.exec_rows("SELECT x FROM t");
    assert_eq!(rows, vec![("second row".to_string(),)]);
    Ok(())
}

/// An empty destination that another connection in this process has open as plaintext cannot
/// become encrypted. The error names that cause, also when that connection did not opt in to
/// encryption.
#[turso_macros::test]
fn test_vacuum_into_encrypted_destination_open_as_plaintext(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(x)")?;
    conn.execute("INSERT INTO t VALUES (1)")?;

    let dir = TempDir::new()?;
    let dest_path = dir.path().join("open-plaintext.db");
    let (_plain_io, plain_conn) = Connection::from_uri(
        dest_path.to_str().unwrap(),
        DatabaseOpts::new(),
        Arc::new(SqliteDialect),
    )?;
    assert_eq!(std::fs::metadata(&dest_path)?.len(), 0);

    let err = conn
        .execute(format!(
            "VACUUM INTO 'file:{}?cipher={VACUUM_ENC_CIPHER}&hexkey={VACUUM_ENC_HEXKEY}'",
            dest_path.display()
        ))
        .expect_err("a database that is open as plaintext cannot become encrypted");
    assert!(
        matches!(
            err,
            LimboError::InvalidArgument(ref message)
                if message == "database is already open without encryption"
        ),
        "{err}"
    );
    assert_eq!(std::fs::metadata(&dest_path)?.len(), 0);
    drop(plain_conn);
    Ok(())
}

/// VACUUM INTO with cipher+hexkey produces an encrypted destination: the rows
/// can be read back with the matching key, and the on-disk bytes do not contain
/// the plaintext sentinel string.
#[turso_macros::test(mvcc)]
fn test_vacuum_into_encrypts_destination(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    // unique sentinel that should never appear in ciphertext
    let sentinel = "PLAINTEXT_SENTINEL_QWERTY_12345";
    conn.execute("CREATE TABLE secrets (id INTEGER PRIMARY KEY, value TEXT)")?;
    conn.execute("CREATE INDEX secrets_value ON secrets(value)")?;
    conn.execute(format!("INSERT INTO secrets (value) VALUES ('{sentinel}')"))?;
    conn.execute("INSERT INTO secrets (value) VALUES ('another secret')")?;
    conn.execute("PRAGMA page_size = 8192")?;

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("encrypted_vacuumed.db");
    let dest_path_str = dest_path.to_str().unwrap();

    conn.execute(format!(
        "VACUUM INTO 'file:{dest_path_str}?cipher={VACUUM_ENC_CIPHER}&hexkey={VACUUM_ENC_HEXKEY}'"
    ))?;
    assert!(dest_path.exists(), "destination file should exist");

    // open destination with matching encryption params and verify rows
    let uri = format!("file:{dest_path_str}?cipher={VACUUM_ENC_CIPHER}&hexkey={VACUUM_ENC_HEXKEY}");
    let (_io, dest_conn) = Connection::from_uri(
        &uri,
        turso_core::DatabaseOpts::new().with_encryption(true),
        Arc::new(SqliteDialect),
    )?;
    let page_size: Vec<(i64,)> = dest_conn.exec_rows("PRAGMA page_size");
    assert_eq!(page_size, vec![(8192,)]);
    let rows: Vec<(i64, String)> = dest_conn.exec_rows("SELECT id, value FROM secrets ORDER BY id");
    assert_eq!(
        rows,
        vec![(1, sentinel.to_string()), (2, "another secret".to_string()),]
    );
    let indexed: Vec<(i64,)> = dest_conn.exec_rows(
        "SELECT id FROM secrets INDEXED BY secrets_value WHERE value = 'another secret'",
    );
    assert_eq!(indexed, vec![(2,)]);

    // the raw on-disk bytes, which include the index pages, must not contain the plaintext
    // sentinel
    let bytes = std::fs::read(&dest_path)?;
    let needle = sentinel.as_bytes();
    let leaked = bytes.windows(needle.len()).any(|w| w == needle);
    assert!(
        !leaked,
        "encrypted VACUUM INTO destination leaked plaintext sentinel"
    );

    let integrity_result = run_integrity_check(&dest_conn);
    assert_eq!(
        integrity_result, "ok",
        "Destination database with index should pass integrity check"
    );

    Ok(())
}

/// VACUUM INTO destination encrypted with a given key cannot be decrypted with
/// a different key, and cannot be read at all without the cipher/hexkey params.
#[turso_macros::test]
fn test_vacuum_into_encrypted_destination_rejects_wrong_key(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE secrets (id INTEGER PRIMARY KEY, value TEXT)")?;
    conn.execute("INSERT INTO secrets (value) VALUES ('hidden')")?;

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("encrypted_vacuumed.db");
    let dest_path_str = dest_path.to_str().unwrap();

    conn.execute(format!(
        "VACUUM INTO 'file:{dest_path_str}?cipher={VACUUM_ENC_CIPHER}&hexkey={VACUUM_ENC_HEXKEY}'"
    ))?;

    // The open authenticates page 1, so it fails before any query runs.
    let open_error = |uri: &str| -> LimboError {
        match Connection::from_uri(
            uri,
            turso_core::DatabaseOpts::new().with_encryption(true),
            Arc::new(SqliteDialect),
        ) {
            Ok(_) => panic!("the encrypted destination opened with {uri}"),
            Err(err) => err,
        }
    };

    // wrong hexkey (last two hex digits flipped from `27` to `77`)
    let wrong_hexkey = "b1bbfda4f589dc9daaf004fe21111e00dc00c98237102f5c7002a5669fc76377";
    let wrong_uri =
        format!("file:{dest_path_str}?cipher={VACUUM_ENC_CIPHER}&hexkey={wrong_hexkey}");
    let err = open_error(&wrong_uri);
    assert!(
        matches!(
            err,
            LimboError::CompletionError(CompletionError::DecryptionError { page_idx: 1 })
        ),
        "a wrong hexkey must fail to decrypt page 1: {err}"
    );

    // no encryption params at all
    let bare_uri = format!("file:{dest_path_str}");
    let err = open_error(&bare_uri);
    assert!(
        matches!(err, LimboError::NotADB),
        "without a key the encrypted file is not a database: {err}"
    );

    Ok(())
}

/// VACUUM INTO writes an encrypted copy of an encrypted database with the cipher and key of the
/// source, with another key, and with another cipher. Each copy opens with its own key, has the
/// reserved bytes of its cipher, and does not hold a row as plaintext. A copy with another key
/// or cipher does not open with the cipher and key of the source.
#[test]
fn test_vacuum_into_encrypts_copy_of_encrypted_source() -> anyhow::Result<()> {
    let new_key = "2d7a30108d3eb3e45c90a732041fe54778bdcf707c76749fab7da335d1b39c1d";
    let key_128 = "00112233445566778899aabbccddeeff";
    let sentinel = "ENCRYPTED_SOURCE_SENTINEL";
    for mvcc in [false, true] {
        let tmp_db = TempDatabase::builder()
            .with_encryption(VACUUM_ENC_CIPHER, VACUUM_ENC_HEXKEY)
            .with_mvcc(mvcc)
            .build();
        let conn = tmp_db.connect_limbo();
        conn.execute("CREATE TABLE secrets(id INTEGER PRIMARY KEY, value TEXT)")?;
        conn.execute("CREATE INDEX secrets_value ON secrets(value)")?;
        conn.execute(format!(
            "INSERT INTO secrets SELECT value, '{sentinel}' || value FROM generate_series(1, 200)"
        ))?;

        let dir = TempDir::new()?;
        // AEGIS-256 reserves 48 bytes on each page, AES-128-GCM 28.
        for (name, cipher, hexkey, expected_reserved) in [
            ("same-key", VACUUM_ENC_CIPHER, VACUUM_ENC_HEXKEY, 48),
            ("new-key", VACUUM_ENC_CIPHER, new_key, 48),
            ("new-cipher", "aes128gcm", key_128, 28),
        ] {
            let case = format!("mvcc {mvcc}, {name}");
            let dest_path = dir.path().join(format!("{name}.db"));
            let uri = |cipher: &str, hexkey: &str| {
                format!(
                    "file:{}?cipher={cipher}&hexkey={hexkey}",
                    dest_path.display()
                )
            };
            conn.execute(format!("VACUUM INTO '{}'", uri(cipher, hexkey)))?;
            assert!(!file_contains(&dest_path, sentinel), "{case}");

            let (_io, dest_conn) = Connection::from_uri(
                &uri(cipher, hexkey),
                DatabaseOpts::new().with_encryption(true),
                Arc::new(SqliteDialect),
            )?;
            assert_eq!(
                dest_conn.get_reserved_bytes(),
                Some(expected_reserved),
                "{case}"
            );
            assert_eq!(
                scalar_i64(&dest_conn, "SELECT count(*) FROM secrets"),
                200,
                "{case}"
            );
            let indexed: Vec<(i64,)> = dest_conn.exec_rows(&format!(
                "SELECT id FROM secrets INDEXED BY secrets_value WHERE value = '{sentinel}7'"
            ));
            assert_eq!(indexed, vec![(7,)], "{case}");
            assert_eq!(run_integrity_check(&dest_conn), "ok", "{case}");
            drop(dest_conn);

            if hexkey != VACUUM_ENC_HEXKEY {
                let source_credentials = Connection::from_uri(
                    &uri(VACUUM_ENC_CIPHER, VACUUM_ENC_HEXKEY),
                    DatabaseOpts::new().with_encryption(true),
                    Arc::new(SqliteDialect),
                );
                assert!(source_credentials.is_err(), "{case}");
            }
        }
    }
    Ok(())
}

#[turso_macros::test]
fn test_vacuum_into_uri_only_cipher_errors(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("missing-key.db");
    let err = conn
        .execute(format!(
            "VACUUM INTO 'file:{}?cipher=aes256'",
            dest_path.display()
        ))
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "hexkey is required when cipher is provided"
    );
    assert!(matches!(err, LimboError::InvalidArgument(_)));
    Ok(())
}

#[turso_macros::test]
fn test_vacuum_into_uri_only_hexkey_errors(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("missing-cipher.db");
    let err = conn
        .execute(format!(
            "VACUUM INTO 'file:{}?hexkey=00112233'",
            dest_path.display()
        ))
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "cipher is required when hexkey is provided"
    );
    assert!(matches!(err, LimboError::InvalidArgument(_)));
    Ok(())
}

#[turso_macros::test]
fn test_vacuum_into_invalid_mode_does_not_expose_hexkey(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("read-only.db");
    let uri = format!(
        "file:{}?mode=ro&cipher={VACUUM_ENC_CIPHER}&hexkey={VACUUM_ENC_HEXKEY}",
        dest_path.display()
    );

    let err = conn.execute(format!("VACUUM INTO '{uri}'")).unwrap_err();

    assert_eq!(
        err.to_string(),
        format!("unable to open database: {}", dest_path.display())
    );
    assert!(!err.to_string().contains(VACUUM_ENC_HEXKEY));
    Ok(())
}

#[turso_macros::test(mvcc)]
fn test_vacuum_into_encryption_expands_512_byte_page(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, value TEXT)")?;
    conn.execute("INSERT INTO t VALUES (1, 'encrypted value')")?;
    conn.execute("PRAGMA page_size = 512")?;

    let dest_dir = TempDir::new()?;
    let dest_path = dest_dir.path().join("encrypted.db");
    let uri = format!(
        "file:{}?cipher={VACUUM_ENC_CIPHER}&hexkey={VACUUM_ENC_HEXKEY}",
        dest_path.display()
    );
    let mut stmt = conn.prepare("VACUUM INTO ?")?;
    stmt.bind_at(1.try_into()?, Value::build_text(uri.clone()))?;
    stmt.run_ignore_rows()?;
    drop(stmt);

    let (_io, dest_conn) = Connection::from_uri(
        &uri,
        turso_core::DatabaseOpts::new().with_encryption(true),
        Arc::new(SqliteDialect),
    )?;
    let page_size: Vec<(i64,)> = dest_conn.exec_rows("PRAGMA page_size");
    assert_eq!(page_size, vec![(1024,)]);
    let rows: Vec<(i64, String)> = dest_conn.exec_rows("SELECT id, value FROM t");
    assert_eq!(rows, vec![(1, "encrypted value".to_string())]);
    assert_eq!(run_integrity_check(&dest_conn), "ok");
    Ok(())
}

/// A 512-byte page size that is copied from the source, with no PRAGMA page_size request, also
/// becomes 1024 when the destination cipher needs more than 32 reserved bytes per page.
#[test]
fn test_vacuum_into_encryption_expands_512_byte_source_page() -> anyhow::Result<()> {
    let tmp_db = TempDatabase::builder()
        .with_opts(DatabaseOpts::new().with_encryption(true))
        .with_page_size(512)
        .build();
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, value TEXT)")?;
    conn.execute("INSERT INTO t VALUES (1, 'small page')")?;
    assert_eq!(scalar_i64(&conn, "PRAGMA page_size"), 512);

    let dir = TempDir::new()?;
    // 48, 28 and 32 reserved bytes.
    for (cipher, hexkey, expected_page_size) in [
        ("aegis256", VACUUM_ENC_HEXKEY, 1024),
        ("aes256gcm", VACUUM_ENC_HEXKEY, 512),
        ("aegis128l", "00112233445566778899aabbccddeeff", 512),
    ] {
        let uri = format!(
            "file:{}?cipher={cipher}&hexkey={hexkey}",
            dir.path().join(format!("{cipher}.db")).display()
        );
        conn.execute(format!("VACUUM INTO '{uri}'"))?;
        let (_io, dest_conn) = Connection::from_uri(
            &uri,
            DatabaseOpts::new().with_encryption(true),
            Arc::new(SqliteDialect),
        )?;
        let page_size: Vec<(i64,)> = dest_conn.exec_rows("PRAGMA page_size");
        assert_eq!(page_size, vec![(expected_page_size,)], "{cipher}");
        let rows: Vec<(i64, String)> = dest_conn.exec_rows("SELECT id, value FROM t");
        assert_eq!(rows, vec![(1, "small page".to_string())], "{cipher}");
        assert_eq!(run_integrity_check(&dest_conn), "ok", "{cipher}");
    }
    Ok(())
}

/// An encrypted destination reserves the bytes that its cipher needs, and keeps a requested page
/// size that leaves enough usable space: 512 for the 28- and 32-byte ciphers, and 65536.
#[turso_macros::test(mvcc)]
fn test_vacuum_into_encryption_page_layout_per_cipher(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, value TEXT)")?;
    conn.execute("CREATE INDEX t_value ON t(value)")?;
    conn.execute("INSERT INTO t SELECT value, 'row ' || value FROM generate_series(1, 200)")?;

    let dir = TempDir::new()?;
    let key_128 = "00112233445566778899aabbccddeeff";
    for (cipher, hexkey, requested_page_size, expected_page_size, expected_reserved) in [
        ("aes128gcm", key_128, 512, 512, 28),
        ("aegis128l", key_128, 512, 512, 32),
        ("aegis256x2", VACUUM_ENC_HEXKEY, 512, 1024, 48),
        ("aes256gcm", VACUUM_ENC_HEXKEY, 65536, 65536, 28),
        ("aegis128x4", key_128, 65536, 65536, 32),
    ] {
        conn.execute(format!("PRAGMA page_size = {requested_page_size}"))?;
        let uri = format!(
            "file:{}?cipher={cipher}&hexkey={hexkey}",
            dir.path()
                .join(format!("{cipher}-{requested_page_size}.db"))
                .display()
        );
        conn.execute(format!("VACUUM INTO '{uri}'"))?;

        let (_io, dest_conn) = Connection::from_uri(
            &uri,
            DatabaseOpts::new().with_encryption(true),
            Arc::new(SqliteDialect),
        )?;
        let page_size: Vec<(i64,)> = dest_conn.exec_rows("PRAGMA page_size");
        assert_eq!(page_size, vec![(expected_page_size,)], "{cipher}");
        assert_eq!(
            dest_conn.get_reserved_bytes(),
            Some(expected_reserved),
            "{cipher}"
        );
        let count: Vec<(i64,)> = dest_conn.exec_rows("SELECT count(*) FROM t");
        assert_eq!(count, vec![(200,)], "{cipher}");
        assert_eq!(run_integrity_check(&dest_conn), "ok", "{cipher}");
    }
    Ok(())
}

fn file_contains(path: &Path, needle: &str) -> bool {
    let bytes = std::fs::read(path).unwrap_or_default();
    bytes
        .windows(needle.len())
        .any(|window| window == needle.as_bytes())
}
