use crate::common::TempDatabase;
use tempfile::TempDir;
use turso_core::connection::*;
use turso_core::dialect::Dialect;
use turso_core::io::MemoryIO;
use turso_core::io::IO;
use turso_core::security::roles::SessionRole;
use turso_core::storage::database::DatabaseFile;
use turso_core::sync::Arc;
use turso_core::ConnectOpts;
use turso_core::Database;
use turso_core::DatabaseOpts;
use turso_core::LimboError;
use turso_core::OpenFlags;
use turso_core::OpenOptions;
use turso_core::Result;
use turso_core::Value;
use turso_core::MAIN_DB_ID;
use turso_sqlite::SqliteDialect;

fn open_connection_with_opts(path: &std::path::Path, opts: DatabaseOpts) -> Arc<Connection> {
    let io: Arc<dyn IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
    let db = Database::open_file_with_flags(
        io,
        path.to_str().unwrap(),
        OpenFlags::default(),
        opts,
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    db.connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap()
}

fn open_connection(path: &std::path::Path) -> Arc<Connection> {
    open_connection_with_opts(path, DatabaseOpts::new())
}

#[test]
fn test_the_sqlite_dialect_does_not_store_namespaces() {
    let temp_dir = TempDir::new().unwrap();
    let conn = open_connection(&temp_dir.path().join("main.db"));
    assert!(conn.prepare("CREATE SCHEMA app").is_err());
    assert!(conn.create_namespace("app").is_err());
    assert_eq!(conn.qualifier("app"), None);
}

fn query_single_i64(conn: &Arc<Connection>, sql: &str) -> i64 {
    let mut stmt = conn.prepare(sql).unwrap();
    match stmt.step().unwrap() {
        StepResult::Row => stmt.row().unwrap().get::<i64>(0).unwrap(),
        other => panic!("expected a row, got {other:?}"),
    }
}

fn text_value(value: &Value) -> &str {
    match value {
        Value::Text(text) => text.as_str(),
        other => panic!("expected text value, got {other:?}"),
    }
}

#[test]
fn test_named_memory_databases_on_same_io_are_distinct() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let draft_db =
        Database::open_file(io.clone(), ":memory:sync-draft", Arc::new(SqliteDialect)).unwrap();
    let synced_db =
        Database::open_file(io, ":memory:sync-synced", Arc::new(SqliteDialect)).unwrap();
    assert!(!Arc::ptr_eq(&draft_db, &synced_db));

    let draft = draft_db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let synced = synced_db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    for conn in [&draft, &synced] {
        assert_eq!(conn.get_database_canonical_path(), "");
        assert_eq!(
            conn.list_all_databases(),
            vec![(MAIN_DB_ID, "main".to_string(), String::new())]
        );
    }

    draft
        .execute("CREATE TABLE t(x INTEGER); INSERT INTO t VALUES(11)")
        .unwrap();
    synced
        .execute("CREATE TABLE t(x INTEGER); INSERT INTO t VALUES(22)")
        .unwrap();

    assert_eq!(query_single_i64(&draft, "SELECT x FROM t"), 11);
    assert_eq!(query_single_i64(&synced, "SELECT x FROM t"), 22);
}

#[test]
fn test_named_memory_database_reopened_on_same_io_sees_same_rows() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());

    let first_db =
        Database::open_file(io.clone(), ":memory:reopen", Arc::new(SqliteDialect)).unwrap();
    let first = first_db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    first
        .execute("CREATE TABLE t(x INTEGER); INSERT INTO t VALUES(99)")
        .unwrap();

    let second_db = Database::open_file(io, ":memory:reopen", Arc::new(SqliteDialect)).unwrap();
    let second = second_db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert_eq!(query_single_i64(&second, "SELECT x FROM t"), 99);
}

#[test]
fn test_attach_named_memory_database_reports_empty_path() {
    let temp_dir = TempDir::new().unwrap();
    let main_path = temp_dir.path().join("main.db");
    let conn = open_connection_with_opts(&main_path, DatabaseOpts::new().with_attach(true));

    conn.execute("ATTACH ':memory:aux' AS aux").unwrap();
    conn.execute("CREATE TABLE aux.t(x INTEGER); INSERT INTO aux.t VALUES(5)")
        .unwrap();

    assert_eq!(query_single_i64(&conn, "SELECT x FROM aux.t"), 5);
    let database_list = conn.pragma_query("database_list").unwrap();
    let aux = database_list
        .iter()
        .find(|row| text_value(&row[1]) == "aux")
        .expect("attached aux database must be listed");
    assert_eq!(text_value(&aux[2]), "");
}

#[test]
fn test_search_path_decides_where_names_are_looked_up_and_created() {
    let temp_dir = TempDir::new().unwrap();
    let main_path = temp_dir.path().join("main.db");
    let conn = open_connection_with_opts(&main_path, DatabaseOpts::new().with_attach(true));
    conn.execute("ATTACH ':memory:aux' AS aux").unwrap();
    conn.execute("CREATE TABLE aux.t(x INTEGER); INSERT INTO aux.t VALUES(5)")
        .unwrap();
    assert_eq!(query_single_i64(&conn, "SELECT x FROM t"), 5);

    conn.set_search_path(Some(vec!["main".to_string()]));
    assert!(conn.prepare("SELECT x FROM t").is_err());
    conn.execute("DROP TABLE IF EXISTS t").unwrap();
    assert_eq!(query_single_i64(&conn, "SELECT x FROM aux.t"), 5);

    conn.set_search_path(Some(vec!["missing".to_string(), "aux".to_string()]));
    assert_eq!(query_single_i64(&conn, "SELECT x FROM t"), 5);
    conn.execute("CREATE TABLE u(y INTEGER)").unwrap();
    assert_eq!(query_single_i64(&conn, "SELECT count(*) FROM aux.u"), 0);

    conn.set_search_path(Some(vec!["missing".to_string()]));
    let Err(LimboError::ParseError(message)) = conn.execute("CREATE TABLE v(z INTEGER)") else {
        panic!("CREATE without a namespace needs a database in the search path");
    };
    assert_eq!(message, "no schema has been selected to create in");
    conn.execute("DROP TABLE IF EXISTS t").unwrap();

    conn.set_search_path(None);
    assert_eq!(query_single_i64(&conn, "SELECT x FROM t"), 5);
    conn.execute("CREATE TABLE v(z INTEGER)").unwrap();
    assert_eq!(query_single_i64(&conn, "SELECT count(*) FROM main.v"), 0);
}

#[test]
fn test_a_database_that_does_not_store_namespaces_keeps_names_that_look_stored() {
    let temp_dir = TempDir::new().unwrap();
    let path = temp_dir.path().join("main.db");
    let conn = open_connection(&path);
    conn.execute(
        "CREATE TABLE __turso_ns1_t(x INTEGER); INSERT INTO __turso_ns1_t VALUES(7); \
         CREATE TABLE p(v INTEGER); CREATE INDEX __turso_ns2_i ON p(v); INSERT INTO p VALUES(1); \
         CREATE VIEW __turso_ns3_v AS SELECT x FROM __turso_ns1_t",
    )
    .unwrap();
    assert!(conn.create_namespace("app").is_err());
    drop(conn);

    let conn = open_connection(&path);
    assert_eq!(query_single_i64(&conn, "SELECT x FROM __turso_ns1_t"), 7);
    assert_eq!(query_single_i64(&conn, "SELECT x FROM __turso_ns3_v"), 7);
    assert!(conn.execute("DROP INDEX i").is_err());
    conn.execute("DROP INDEX __turso_ns2_i").unwrap();
    conn.execute("ALTER TABLE p RENAME TO __turso_ns4_p")
        .unwrap();
    assert_eq!(query_single_i64(&conn, "SELECT v FROM __turso_ns4_p"), 1);
    let mut stmt = conn.prepare("PRAGMA integrity_check").unwrap();
    assert!(matches!(stmt.step().unwrap(), StepResult::Row));
    assert_eq!(stmt.row().unwrap().get::<&str>(0).unwrap(), "ok");
}

#[test]
fn test_named_memory_parent_can_attach_real_file_database() {
    let temp_dir = TempDir::new().unwrap();
    let aux_path = temp_dir.path().join("aux.db");
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = Database::open_file_with_flags(
        io,
        ":memory:named-main",
        OpenFlags::default(),
        DatabaseOpts::new().with_attach(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    conn.execute(format!("ATTACH '{}' AS aux", aux_path.to_str().unwrap()))
        .unwrap();
    conn.execute("CREATE TABLE aux.t(x INTEGER); INSERT INTO aux.t VALUES(7)")
        .unwrap();
    conn.execute("DETACH aux").unwrap();

    let reopened = open_connection(&aux_path);
    assert_eq!(query_single_i64(&reopened, "SELECT x FROM t"), 7);
}

#[test]
fn test_temp_tables_are_connection_local_and_shadow_main() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("main.db");
    let conn1 = open_connection(&db_path);

    conn1.execute("CREATE TABLE t(x INTEGER)").unwrap();
    conn1.execute("INSERT INTO main.t VALUES(1)").unwrap();
    let conn2 = open_connection(&db_path);
    conn1.execute("CREATE TEMP TABLE t(x INTEGER)").unwrap();
    conn1.execute("INSERT INTO temp.t VALUES(2)").unwrap();

    assert_eq!(query_single_i64(&conn1, "SELECT x FROM t"), 2);
    assert_eq!(query_single_i64(&conn1, "SELECT x FROM main.t"), 1);
    assert_eq!(query_single_i64(&conn2, "SELECT x FROM t"), 1);

    let err = conn2
        .prepare("SELECT x FROM temp.t")
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("no such table"),
        "expected no such table error, got: {err}"
    );
}

#[test]
fn test_reprepare_after_temp_store_reset_does_not_panic() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("main.db");
    let conn = open_connection(&db_path);

    conn.execute("CREATE TEMP TABLE t(x INTEGER)").unwrap();
    let mut stmt = conn.prepare("SELECT x FROM t").unwrap();

    conn.execute("PRAGMA temp_store = MEMORY").unwrap();

    let err = stmt.step().unwrap_err().to_string();
    assert!(
        err.contains("no such table"),
        "expected no such table after temp reset, got: {err}"
    );
}

#[test]
fn test_prepared_statement_reprepares_after_automatic_index_pragma() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("main.db");
    let conn = open_connection(&db_path);

    conn.execute("CREATE TABLE t1(a)").unwrap();
    let mut stmt = conn.prepare("SELECT a FROM t1").unwrap();

    conn.execute("PRAGMA automatic_index = OFF").unwrap();
    stmt.run_collect_rows().unwrap();

    let reprepares = stmt.stmt_status(turso_core::StatementStatusCounter::Reprepare);
    assert_eq!(reprepares, 1);
}

#[test]
fn test_prepared_insert_checks_constraints_after_ignore_check_constraints_off() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("main.db");
    let conn = open_connection(&db_path);

    conn.execute("CREATE TABLE t1(a CHECK (a > 0))").unwrap();
    conn.execute("PRAGMA ignore_check_constraints = ON")
        .unwrap();
    let mut stmt = conn.prepare("INSERT INTO t1 VALUES (-1)").unwrap();
    conn.execute("PRAGMA ignore_check_constraints = OFF")
        .unwrap();

    let err = stmt.run_ignore_rows().unwrap_err().to_string();
    assert!(err.contains("CHECK constraint failed"), "got: {err}");
}

/// SQLite expires the prepared statements after a flag PRAGMA. An INSERT
/// prepared before `PRAGMA count_changes = ON` must return the number of
/// inserted rows, as an INSERT prepared after the PRAGMA does.
#[test]
fn test_prepared_insert_returns_change_count_after_count_changes_on() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("main.db");
    let conn = open_connection(&db_path);

    conn.execute("CREATE TABLE t1(a)").unwrap();
    let mut stmt = conn.prepare("INSERT INTO t1 VALUES (1)").unwrap();
    conn.execute("PRAGMA count_changes = ON").unwrap();

    let rows = stmt.run_collect_rows().unwrap();
    assert_eq!(rows, vec![vec![Value::from_i64(1)]]);
}

/// SQLite expires the prepared statements when a flag PRAGMA runs, not when
/// the PRAGMA is prepared. An INSERT prepared before `PRAGMA count_changes =
/// ON` keeps its program while the PRAGMA is only prepared. After the PRAGMA
/// runs, the INSERT prepares again and returns the count.
#[test]
fn test_prepared_insert_keeps_its_program_until_count_changes_pragma_runs() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("main.db");
    let conn = open_connection(&db_path);

    conn.execute("CREATE TABLE t1(a)").unwrap();
    let mut insert = conn.prepare("INSERT INTO t1 VALUES (1)").unwrap();
    let mut pragma = conn.prepare("PRAGMA count_changes = ON").unwrap();

    assert!(insert.run_collect_rows().unwrap().is_empty());

    pragma.run_ignore_rows().unwrap();
    insert.reset().unwrap();
    assert_eq!(
        insert.run_collect_rows().unwrap(),
        vec![vec![Value::from_i64(1)]]
    );
}

/// Creates the table `r` with a trigger that inserts the next number into
/// `r` until it inserts 5, and returns the connection.
fn connection_with_recursive_trigger(tmp_db: &TempDatabase) -> Arc<Connection> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE r(n)").unwrap();
    conn.execute(
        "CREATE TRIGGER rt AFTER INSERT ON r WHEN new.n < 5 BEGIN \
         INSERT INTO r VALUES (new.n + 1); END",
    )
    .unwrap();
    conn
}

/// The code of a trigger call depends on PRAGMA recursive_triggers, so
/// SQLite expires the prepared statements when the PRAGMA runs. An INSERT
/// prepared before `PRAGMA recursive_triggers = ON` must fire its trigger
/// again for each row that the trigger inserts, as an INSERT prepared after
/// the PRAGMA does.
#[turso_macros::test(mvcc)]
fn test_prepared_insert_fires_recursive_trigger_after_pragma_on(tmp_db: TempDatabase) {
    let conn = connection_with_recursive_trigger(&tmp_db);
    let mut insert = conn.prepare("INSERT INTO r VALUES (1)").unwrap();
    conn.execute("PRAGMA recursive_triggers = ON").unwrap();

    insert.run_ignore_rows().unwrap();
    assert_eq!(query_single_i64(&conn, "SELECT count(*) FROM r"), 5);
}

/// An INSERT prepared while PRAGMA recursive_triggers is ON must not fire its
/// trigger again after `PRAGMA recursive_triggers = OFF` runs.
#[turso_macros::test(mvcc)]
fn test_prepared_insert_fires_trigger_once_after_pragma_off(tmp_db: TempDatabase) {
    let conn = connection_with_recursive_trigger(&tmp_db);
    conn.execute("PRAGMA recursive_triggers = ON").unwrap();
    let mut insert = conn.prepare("INSERT INTO r VALUES (1)").unwrap();
    conn.execute("PRAGMA recursive_triggers = OFF").unwrap();

    insert.run_ignore_rows().unwrap();
    assert_eq!(query_single_i64(&conn, "SELECT count(*) FROM r"), 2);
}

/// As in SQLite, `PRAGMA recursive_triggers = ON` sets the flag when it is
/// prepared, and expires the prepared statements when it runs. An INSERT
/// prepared before the PRAGMA keeps its program while the PRAGMA is only
/// prepared. After the PRAGMA runs, the INSERT prepares again.
#[turso_macros::test(mvcc)]
fn test_prepared_insert_keeps_its_program_until_recursive_triggers_pragma_runs(
    tmp_db: TempDatabase,
) {
    let conn = connection_with_recursive_trigger(&tmp_db);
    let mut insert = conn.prepare("INSERT INTO r VALUES (1)").unwrap();
    let mut pragma = conn.prepare("PRAGMA recursive_triggers = ON").unwrap();

    insert.run_ignore_rows().unwrap();
    assert_eq!(query_single_i64(&conn, "SELECT count(*) FROM r"), 2);

    pragma.run_ignore_rows().unwrap();
    insert.reset().unwrap();
    insert.run_ignore_rows().unwrap();
    assert_eq!(query_single_i64(&conn, "SELECT count(*) FROM r"), 7);
}

/// The trigger depth limit of a connection, as SQLite's
/// SQLITE_LIMIT_TRIGGER_DEPTH: the setter returns the old limit and lowers a
/// limit above 1000 to 1000.
#[test]
fn test_trigger_depth_limit_is_capped_and_returns_old_value() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    assert_eq!(conn.trigger_depth_limit(), 1000);
    assert_eq!(conn.set_trigger_depth_limit(5), 1000);
    assert_eq!(conn.trigger_depth_limit(), 5);
    assert_eq!(conn.set_trigger_depth_limit(5000), 5);
    assert_eq!(conn.trigger_depth_limit(), 1000);
}

/// The trigger depth limit of a connection stops a chain of different
/// triggers. A statement that is already prepared uses the new limit. The
/// results are those of sqlite3 3.50.4 with `.limit trigger_depth N`.
#[turso_macros::test(mvcc)]
fn test_trigger_depth_limit_stops_chain_of_triggers(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    for sql in [
        "CREATE TABLE a(x)",
        "CREATE TABLE b(x)",
        "CREATE TABLE c(x)",
        "CREATE TRIGGER ta AFTER INSERT ON a BEGIN INSERT INTO b VALUES (new.x); END",
        "CREATE TRIGGER tb AFTER INSERT ON b BEGIN INSERT INTO c VALUES (new.x); END",
    ] {
        conn.execute(sql).unwrap();
    }
    let mut insert = conn.prepare("INSERT INTO a VALUES (1)").unwrap();
    // The trigger on b runs at level 2.
    conn.set_trigger_depth_limit(1);
    let err = insert.run_ignore_rows().unwrap_err().to_string();
    assert!(
        err.contains("too many levels of trigger recursion"),
        "{err}"
    );
    assert_eq!(query_single_i64(&conn, "SELECT count(*) FROM c"), 0);

    conn.set_trigger_depth_limit(2);
    insert.reset().unwrap();
    insert.run_ignore_rows().unwrap();
    assert_eq!(query_single_i64(&conn, "SELECT count(*) FROM c"), 1);
}

/// As in SQLite, a trigger program that would run past the limit fails also
/// when its WHEN condition is false: SQLite checks the depth before it
/// evaluates the condition in the program of the trigger. A statement that is
/// already prepared uses the new limit. The results are those of sqlite3
/// 3.50.4 with `.limit trigger_depth N`.
#[turso_macros::test(mvcc)]
fn test_trigger_depth_limit_counts_calls_whose_when_is_false(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute("PRAGMA recursive_triggers = ON").unwrap();
    conn.execute("CREATE TABLE t(x)").unwrap();
    conn.execute(
        "CREATE TRIGGER tr AFTER INSERT ON t WHEN new.x < 10 BEGIN \
         INSERT INTO t VALUES (new.x + 1); END",
    )
    .unwrap();
    let mut insert = conn.prepare("INSERT INTO t VALUES (?)").unwrap();
    // (limit, first value, rows after the INSERT, or None if it fails)
    let cases = [
        (1, 9, None),
        (1, 10, Some(1)),
        (2, 8, None),
        (2, 9, Some(2)),
        (3, 8, Some(3)),
    ];
    for (limit, first, rows) in cases {
        conn.set_trigger_depth_limit(limit);
        conn.execute("DELETE FROM t").unwrap();
        insert.reset().unwrap();
        insert
            .bind_at(std::num::NonZero::new(1).unwrap(), Value::from_i64(first))
            .unwrap();
        let result = insert.run_ignore_rows();
        match rows {
            Some(rows) => {
                result.unwrap();
                assert_eq!(query_single_i64(&conn, "SELECT count(*) FROM t"), rows);
            }
            None => {
                let err = result.unwrap_err().to_string();
                assert!(
                    err.contains("too many levels of trigger recursion"),
                    "limit {limit}, first value {first}: {err}"
                );
                assert_eq!(query_single_i64(&conn, "SELECT count(*) FROM t"), 0);
            }
        }
    }
}

/// A statement that a schema change makes prepare again keeps the changes()
/// of the statement before it, as in SQLite, where the expired statement does
/// not run before it prepares again (upstream changes2.test).
#[turso_macros::test(mvcc)]
fn test_statement_prepared_again_keeps_changes(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t1(a, b)").unwrap();
    conn.execute("CREATE TABLE log(t)").unwrap();
    let mut stmt = conn
        .prepare("INSERT INTO log VALUES (changes() || ' changes')")
        .unwrap();
    conn.execute("INSERT INTO t1 VALUES (1, 'v1'), (2, 'v2')")
        .unwrap();
    stmt.run_ignore_rows().unwrap();
    stmt.reset().unwrap();
    // The schema change makes the statement prepare again when it runs.
    conn.execute("CREATE TABLE t3(x)").unwrap();
    conn.execute("INSERT INTO t1 VALUES (3, 'v1'), (4, 'v2')")
        .unwrap();
    assert_eq!(conn.changes(), 2);
    stmt.run_ignore_rows().unwrap();
    let rows = conn
        .prepare("SELECT t FROM log ORDER BY rowid")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![Value::build_text("2 changes")],
            vec![Value::build_text("2 changes")],
        ]
    );
}

/// As in SQLite (sqlite3VdbeHalt), an INSERT, UPDATE or DELETE that fails
/// sets changes() to 0, also for an error that is not a constraint failure:
/// an error of a function, or the trigger depth limit, after a trigger
/// restored the count of the statement.
#[turso_macros::test(mvcc)]
fn test_failed_write_sets_changes_to_zero(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(a)").unwrap();
    conn.execute("INSERT INTO t VALUES (0)").unwrap();
    assert_eq!(conn.changes(), 1);
    let err = conn
        .execute("INSERT INTO t VALUES (abs(-9223372036854775808))")
        .unwrap_err();
    assert!(err.to_string().contains("integer overflow"), "{err}");
    assert_eq!(conn.changes(), 0);

    for sql in [
        "CREATE TABLE c1(a)",
        "CREATE TABLE c2(a)",
        "CREATE TABLE c3(a)",
        "CREATE TRIGGER tc1 BEFORE INSERT ON c1 BEGIN INSERT INTO c2 VALUES (NEW.a); END",
        "CREATE TRIGGER tc2 BEFORE INSERT ON c2 BEGIN INSERT INTO c3 VALUES (NEW.a); END",
    ] {
        conn.execute(sql).unwrap();
    }
    conn.execute("INSERT INTO c3 VALUES (0)").unwrap();
    assert_eq!(conn.changes(), 1);
    // The trigger on c2 runs at level 2.
    conn.set_trigger_depth_limit(1);
    let err = conn.execute("INSERT INTO c1 VALUES (1)").unwrap_err();
    assert!(
        err.to_string()
            .contains("too many levels of trigger recursion"),
        "{err}"
    );
    assert_eq!(conn.changes(), 0);
    conn.set_trigger_depth_limit(1000);

    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    assert_eq!(conn.changes(), 1);
    conn.execute(
        "CREATE TRIGGER tr BEFORE INSERT ON t BEGIN INSERT INTO t VALUES (NEW.a + 1); END",
    )
    .unwrap();
    conn.execute("PRAGMA recursive_triggers = ON").unwrap();
    // A low limit keeps the recursion within the stack of a test thread.
    conn.set_trigger_depth_limit(5);
    let err = conn.execute("INSERT INTO t VALUES (1)").unwrap_err();
    assert!(
        err.to_string()
            .contains("too many levels of trigger recursion"),
        "{err}"
    );
    assert_eq!(conn.changes(), 0);
}

/// SQLite adds the changes of a statement in a trigger, or in a foreign key
/// action, to total_changes() only when the statement ends. A statement that
/// fails adds nothing, also for the rows that it changed before the error. The
/// results are those of sqlite3 3.50.4.
#[turso_macros::test(mvcc)]
fn test_failed_trigger_statement_adds_no_total_changes(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    for sql in [
        "CREATE TABLE d(x)",
        "CREATE TABLE b(x)",
        "CREATE TABLE c(x NOT NULL)",
        "CREATE TRIGGER td AFTER INSERT ON d BEGIN INSERT INTO b VALUES (NULL); END",
        "CREATE TRIGGER tb AFTER INSERT ON b BEGIN INSERT INTO c VALUES (NEW.x); END",
    ] {
        conn.execute(sql).unwrap();
    }
    let total_changes = |conn: &Arc<Connection>| query_single_i64(conn, "SELECT total_changes()");
    let before = total_changes(&conn);
    // The INSERT into b changes a row, then the trigger on b fails.
    let err = conn.execute("INSERT INTO d VALUES (1)").unwrap_err();
    assert!(
        err.to_string().contains("NOT NULL constraint failed"),
        "{err}"
    );
    assert_eq!(total_changes(&conn), before);

    // The ON DELETE CASCADE action deletes a row of ch, then the trigger on
    // ch fails.
    for sql in [
        "PRAGMA foreign_keys = ON",
        "CREATE TABLE p(id INTEGER PRIMARY KEY)",
        "CREATE TABLE ch(pid REFERENCES p(id) ON DELETE CASCADE)",
        "CREATE TRIGGER chd AFTER DELETE ON ch BEGIN INSERT INTO c VALUES (NULL); END",
        "INSERT INTO p VALUES (1)",
        "INSERT INTO ch VALUES (1)",
    ] {
        conn.execute(sql).unwrap();
    }
    let before = total_changes(&conn);
    let err = conn.execute("DELETE FROM p").unwrap_err();
    assert!(
        err.to_string().contains("NOT NULL constraint failed"),
        "{err}"
    );
    assert_eq!(total_changes(&conn), before);

    // A trigger that ends, also with RAISE(IGNORE), adds its changes.
    for sql in [
        "CREATE TABLE a2(x)",
        "CREATE TABLE b2(x)",
        "CREATE TRIGGER ta AFTER INSERT ON a2 BEGIN \
         INSERT INTO b2 VALUES (1); SELECT RAISE(IGNORE); INSERT INTO b2 VALUES (2); END",
    ] {
        conn.execute(sql).unwrap();
    }
    let before = total_changes(&conn);
    conn.execute("INSERT INTO a2 VALUES (1), (2)").unwrap();
    assert_eq!(total_changes(&conn), before + 4);
}

/// A DELETE without WHERE that was prepared before `PRAGMA require_where =
/// ON` must fail as a DELETE prepared after the PRAGMA does, and it must not
/// delete rows.
#[test]
fn test_prepared_delete_without_where_fails_after_require_where_on() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("main.db");
    let conn = open_connection(&db_path);

    conn.execute("CREATE TABLE t1(a)").unwrap();
    conn.execute("INSERT INTO t1 VALUES (1)").unwrap();
    let mut stmt = conn.prepare("DELETE FROM t1").unwrap();
    conn.execute("PRAGMA require_where = ON").unwrap();

    let err = stmt.run_ignore_rows().unwrap_err().to_string();
    assert!(err.contains("DELETE without a WHERE clause"), "got: {err}");
    assert_eq!(query_single_i64(&conn, "SELECT COUNT(*) FROM t1"), 1);
}

#[test]
fn test_temp_trigger_abort_rolls_back_temp_writes_without_panicking() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("main.db");
    let conn = open_connection(&db_path);

    conn.execute("CREATE TEMP TABLE t(x INTEGER)").unwrap();
    conn.execute("CREATE TEMP TABLE u(y INTEGER)").unwrap();
    conn.execute(
        "CREATE TRIGGER tr BEFORE INSERT ON temp.t BEGIN \
         INSERT INTO u VALUES (NEW.x); \
         SELECT RAISE(ABORT, 'boom'); \
         END;",
    )
    .unwrap();

    let err = conn.execute("INSERT INTO temp.t VALUES(1)").unwrap_err();
    assert!(
        err.to_string().contains("boom"),
        "expected trigger abort error, got: {err}"
    );
    assert_eq!(query_single_i64(&conn, "SELECT COUNT(*) FROM temp.u"), 0);
    assert_eq!(query_single_i64(&conn, "SELECT COUNT(*) FROM temp.t"), 0);
}

#[test]
fn test_temp_trigger_abort_rolls_back_main_and_temp_writes() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("main.db");
    let conn = open_connection(&db_path);

    conn.execute("CREATE TABLE m(x INTEGER)").unwrap();
    conn.execute("CREATE TEMP TABLE t(x INTEGER)").unwrap();
    conn.execute("CREATE TEMP TABLE u(y INTEGER)").unwrap();
    conn.execute(
        "CREATE TRIGGER tr BEFORE INSERT ON temp.t BEGIN \
         INSERT INTO m VALUES (NEW.x); \
         INSERT INTO u VALUES (NEW.x); \
         SELECT RAISE(ABORT, 'boom'); \
         END;",
    )
    .unwrap();

    let err = conn.execute("INSERT INTO temp.t VALUES(1)").unwrap_err();
    assert!(
        err.to_string().contains("boom"),
        "expected trigger abort error, got: {err}"
    );
    assert_eq!(query_single_i64(&conn, "SELECT COUNT(*) FROM main.m"), 0);
    assert_eq!(query_single_i64(&conn, "SELECT COUNT(*) FROM temp.u"), 0);
    assert_eq!(query_single_i64(&conn, "SELECT COUNT(*) FROM temp.t"), 0);
}

#[test]
fn test_distinct_triggers_with_same_name_in_different_schemas_can_fire_nested() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("main.db");
    let conn = open_connection(&db_path);

    conn.execute("CREATE TABLE src(x INTEGER)").unwrap();
    conn.execute("CREATE TABLE dst(y INTEGER)").unwrap();
    conn.execute("CREATE TABLE audit(z INTEGER)").unwrap();
    conn.execute(
        "CREATE TRIGGER shared_name AFTER INSERT ON dst BEGIN \
         INSERT INTO audit VALUES (NEW.y); \
         END;",
    )
    .unwrap();
    conn.execute(
        "CREATE TEMP TRIGGER shared_name AFTER INSERT ON main.src BEGIN \
         INSERT INTO dst VALUES (NEW.x); \
         END;",
    )
    .unwrap();

    conn.execute("INSERT INTO src VALUES(7)").unwrap();

    assert_eq!(query_single_i64(&conn, "SELECT COUNT(*) FROM main.dst"), 1);
    assert_eq!(query_single_i64(&conn, "SELECT SUM(z) FROM main.audit"), 7);
}

/// A committed `setval(X, false)` stores an unconsumed sequence value.
/// After sequence initialization reloads persisted state, the in-memory
/// sequence must still represent that value as unconsumed, so the next
/// `nextval()` returns `X` rather than advancing past it.
/// Disk-only sequence design: setval(value, is_called=false) must be
/// observable as the next nextval() result. Previously this exercised
/// the in-memory-atomic reseeding path; that path no longer exists,
/// but the user-visible contract still holds because every nextval
/// reads the backing-table watermark and applies is_called semantics
/// in op_sequence_compute_next.
#[test]
fn test_setval_uncalled_emits_stored_value_as_next() -> Result<()> {
    let temp_dir = TempDir::new().unwrap();
    let path = temp_dir.path().join("seq_init.db");
    let conn = open_connection_with_opts(&path, DatabaseOpts::new());

    conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
    conn.execute("CREATE SEQUENCE s START 1 INCREMENT 3")?;
    conn.execute("SELECT setval('s', 13, 0)")?;

    let next_val = query_single_i64(&conn, "SELECT nextval('s')");
    assert_eq!(
        next_val, 13,
        "setval(13, false) committed: next nextval must return 13"
    );
    Ok(())
}

#[test]
fn consume_stmt_reports_parse_error() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = open_db(&io, "consume-stmt-parse-error.db", Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    assert!(conn.consume_stmt("SELECT * FROM").is_err());
    conn.close().unwrap();
}

fn open_db(io: &Arc<dyn IO>, path: &str, dialect: Arc<dyn Dialect>) -> Result<Arc<Database>> {
    let file = io.open_file(path, OpenFlags::Create, true)?;
    let db_file = Arc::new(DatabaseFile::new(file));
    Database::open(io.clone(), path, OpenOptions::new(dialect).storage(db_file))
}
