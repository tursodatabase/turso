use asserting::prelude::*;
use turso_core::namespace::NamespaceId;
use turso_core::schema::Schema;
use turso_core::security::roles::SessionRole;
use turso_core::sync::Arc;
use turso_core::ConnectOpts;
use turso_core::Database;
use turso_core::DatabaseOpts;
use turso_core::OpenFlags;
use turso_core::PlatformIO;
use turso_core::IO;
use turso_sqlite::SqliteDialect;

use crate::assertions::AssertQueryPlan;
use crate::common::limbo_exec_rows;

/// Regression test for #11581: once a database has `sqlite_stat1`, opening
/// a new connection must not deep-clone the whole schema just to install
/// the ANALYZE stats. Every connection keeps sharing the database schema.
#[test]
fn new_connections_share_schema_when_stat1_exists() {
    let (_dir, db) = open_db();
    create_table_and_analyze(&db);
    let mut connections = Vec::new();
    for _ in 0..5 {
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        assert!(
            Arc::ptr_eq(&conn.current_schema(), &db.clone_schema()),
            "new connection must share the database schema instead of deep-cloning it"
        );
        connections.push(conn);
    }
    assert_eq!(connections.len(), 5);
    assert_table_t_stats(&db.clone_schema());
}

/// An existing connection that runs ANALYZE itself ends up sharing the
/// database schema and carrying the correct stats (#11581).
#[test]
fn existing_connection_shares_schema_after_analyze() {
    let (_dir, db) = open_db();
    let setup = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    setup
        .execute(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT, c INTEGER);
             CREATE INDEX t_a ON t(a, c);
             CREATE INDEX t_b ON t(b);
             INSERT INTO t (a, b, c) VALUES ('x', 'y', 1), ('z', 'w', 2);",
        )
        .unwrap();
    drop(setup);
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("ANALYZE").unwrap();
    assert!(
        Arc::ptr_eq(&conn.current_schema(), &db.clone_schema()),
        "connection that ran ANALYZE must share the database schema"
    );
    assert_table_t_stats(&conn.current_schema());
    assert_table_t_stats(&db.clone_schema());
}

/// When the stats actually changed, the shared schema is updated and the
/// connection is pointed at the new shared schema (#11581).
#[test]
fn analyze_after_more_rows_updates_shared_stats() {
    let (_dir, db) = open_db();
    create_table_and_analyze(&db);
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute(
        "INSERT INTO t (a, b, c) VALUES ('p', 'q', 3), ('r', 's', 4), ('u', 'v', 5);
         ANALYZE",
    )
    .unwrap();
    assert!(
        Arc::ptr_eq(&conn.current_schema(), &db.clone_schema()),
        "connection must share the database schema after re-ANALYZE"
    );
    let shared = db.clone_schema();
    assert_eq!(
        shared
            .analyze_stats
            .table_stats(NamespaceId::ROOT, "t")
            .unwrap()
            .row_count,
        Some(5)
    );
    drop(shared);
    let conn2 = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert!(Arc::ptr_eq(&conn2.current_schema(), &db.clone_schema()));
    assert_eq!(
        conn2
            .current_schema()
            .analyze_stats
            .table_stats(NamespaceId::ROOT, "t")
            .unwrap()
            .row_count,
        Some(5)
    );
}

/// A connection holding a private copy of the schema at the same version
/// (installed here by a reparse without publishing, the shape a sync
/// checkpoint leaves behind) is not pointed at the shared schema by a
/// stats refresh: it keeps its own schema and still gets the stats
/// (#11581).
#[test]
fn private_same_version_schema_survives_analyze() {
    let (_dir, db) = open_db();
    create_table_and_analyze(&db);
    let a = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let other = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let shared_before = db.clone_schema();
    a.force_reparse_schema_without_publish().unwrap();
    assert!(
        !Arc::ptr_eq(&a.current_schema(), &db.clone_schema()),
        "test setup must leave a private schema on the connection"
    );
    assert!(
        Arc::ptr_eq(&shared_before, &db.clone_schema()),
        "force_reparse_schema_without_publish must not mutate or clone the shared schema"
    );
    assert!(
        Arc::ptr_eq(&other.current_schema(), &db.clone_schema()),
        "other connections must keep sharing the database schema"
    );
    assert_table_t_stats(&a.current_schema());
    a.execute("ANALYZE").unwrap();
    assert!(
        !Arc::ptr_eq(&a.current_schema(), &db.clone_schema()),
        "refresh must not discard a private same-version schema"
    );
    assert_table_t_stats(&a.current_schema());
}

/// Control case for #11581: without `sqlite_stat1` there is nothing to
/// install, so new connections trivially keep sharing the database schema.
#[test]
fn connections_share_schema_without_stat1() {
    let (_dir, db) = open_db();
    let setup = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    setup
        .execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .unwrap();
    drop(setup);
    let mut connections = Vec::new();
    for _ in 0..5 {
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        assert!(
            Arc::ptr_eq(&conn.current_schema(), &db.clone_schema()),
            "new connection must share the database schema"
        );
        connections.push(conn);
    }
    assert_eq!(connections.len(), 5);
}

/// Regression test for #12397: a NULL `tbl` row in `sqlite_stat1` must not
/// fail stats loading on reopen and discard valid statistics.
#[test]
fn reopen_loads_valid_stats_when_stat1_has_null_tbl_row() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stat1_null_tbl.db");
    let path_str = path.to_str().unwrap();

    {
        let db = open_db_at(path_str, DatabaseOpts::new());
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute(
            "CREATE TABLE t(a, b);
             CREATE INDEX ia ON t(a);
             CREATE INDEX ib ON t(b);
             ANALYZE;
             INSERT INTO sqlite_stat1 VALUES
                 ('t', 'ia', '2000 2000'),
                 ('t', 'ib', '2000 1'),
                 (NULL, NULL, NULL);",
        )
        .unwrap();
    }

    let db = open_db_at(path_str, DatabaseOpts::new());
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let schema = conn.current_schema();
    let t = schema
        .analyze_stats
        .table_stats(NamespaceId::ROOT, "t")
        .expect("valid stats for table t must survive a NULL tbl row");
    assert_eq!(t.row_count, Some(2000));
    assert_eq!(
        t.index_stats
            .get("ia")
            .unwrap()
            .avg_rows_per_distinct_prefix,
        vec![2000]
    );
    assert_eq!(
        t.index_stats
            .get("ib")
            .unwrap()
            .avg_rows_per_distinct_prefix,
        vec![1]
    );

    assert_that!(limbo_exec_rows(
        &conn,
        "EXPLAIN QUERY PLAN SELECT * FROM t WHERE a = 1 AND b > 5",
    ))
    .uses_index("ib");
}

/// Regression test for #12397: non-text `tbl` rows that do not match any table
/// must be skipped instead of failing stats loading on reopen.
#[test]
fn reopen_loads_valid_stats_when_stat1_has_non_text_tbl_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stat1_non_text_tbl.db");
    let path_str = path.to_str().unwrap();

    {
        let db = open_db_at(path_str, DatabaseOpts::new());
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute(
            "CREATE TABLE t(a, b);
             CREATE INDEX ia ON t(a);
             CREATE INDEX ib ON t(b);
             ANALYZE;
             INSERT INTO sqlite_stat1 VALUES
                 (123, 'x', '10 1'),
                 (1.5, 'x', '10 1'),
                 (X'fffe', 'x', '10 1'),
                 ('t', 'ia', '2000 2000'),
                 ('t', 'ib', '2000 1');",
        )
        .unwrap();
    }

    let db = open_db_at(path_str, DatabaseOpts::new());
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let schema = conn.current_schema();
    let t = schema
        .analyze_stats
        .table_stats(NamespaceId::ROOT, "t")
        .expect("valid stats for table t must survive non-text tbl rows");
    assert_eq!(
        t.index_stats
            .get("ib")
            .unwrap()
            .avg_rows_per_distinct_prefix,
        vec![1]
    );

    assert_that!(limbo_exec_rows(
        &conn,
        "EXPLAIN QUERY PLAN SELECT * FROM t WHERE a = 1 AND b > 5",
    ))
    .uses_index("ib");
}

/// Regression test for #12397: non-text `tbl`, `idx`, and `stat` values in
/// `sqlite_stat1` are coerced to text on reopen (like SQLite's analysisLoader).
#[test]
fn reopen_coerces_non_text_stat1_columns_to_text() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stat1_coerced.db");
    let path_str = path.to_str().unwrap();

    {
        let db = open_db_at(path_str, DatabaseOpts::new());
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute(
            "CREATE TABLE \"123\"(a, b);
             CREATE INDEX \"111\" ON \"123\"(a);
             CREATE INDEX \"222\" ON \"123\"(b);
             CREATE TABLE counts(x);
             CREATE TABLE blob_t(a, b);
             CREATE INDEX bia ON blob_t(a);
             CREATE INDEX bib ON blob_t(b);
             ANALYZE;
             INSERT INTO sqlite_stat1 VALUES
                 (123, 111, '2000 2000'),
                 (123, 222, '2000 1'),
                 ('counts', NULL, 50000),
                 (X'626c6f625f74', X'626961', X'323030302032303030'),
                 (X'626c6f625f74', X'626962', X'323030302031');",
        )
        .unwrap();
    }

    let db = open_db_at(path_str, DatabaseOpts::new());
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let schema = conn.current_schema();

    let t123 = schema
        .analyze_stats
        .table_stats(NamespaceId::ROOT, "123")
        .expect("integer tbl 123 must match table \"123\"");
    assert_eq!(
        t123.index_stats
            .get("111")
            .unwrap()
            .avg_rows_per_distinct_prefix,
        vec![2000]
    );
    assert_eq!(
        t123.index_stats
            .get("222")
            .unwrap()
            .avg_rows_per_distinct_prefix,
        vec![1]
    );

    let counts = schema
        .analyze_stats
        .table_stats(NamespaceId::ROOT, "counts")
        .expect("integer stat 50000 must populate row_count");
    assert_eq!(counts.row_count, Some(50000));

    let blob_t = schema
        .analyze_stats
        .table_stats(NamespaceId::ROOT, "blob_t")
        .expect("blob tbl/idx/stat must coerce to UTF-8 text");
    assert_eq!(
        blob_t
            .index_stats
            .get("bia")
            .unwrap()
            .avg_rows_per_distinct_prefix,
        vec![2000]
    );
    assert_eq!(
        blob_t
            .index_stats
            .get("bib")
            .unwrap()
            .avg_rows_per_distinct_prefix,
        vec![1]
    );
}

/// Regression test for #12397: matching SQLite's analysisLoader, a `sqlite_stat1`
/// row whose `idx` does not match any index on `tbl` (whether non-text or text)
/// sets the table's row count from the first number in `stat`.
#[test]
fn reopen_unmatched_idx_sets_table_row_count() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stat1_unmatched_idx.db");
    let path_str = path.to_str().unwrap();

    {
        let db = open_db_at(path_str, DatabaseOpts::new());
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute(
            "CREATE TABLE x(a);
             CREATE TABLE y(a);
             CREATE INDEX xa ON x(a);
             CREATE INDEX ya ON y(a);
             CREATE TABLE z(a);
             ANALYZE;
             DELETE FROM sqlite_stat1;
             INSERT INTO sqlite_stat1 VALUES
                 ('x', 1, '1000000'),
                 ('y', 1, '10'),
                 ('z', 'nosuchidx', '42');",
        )
        .unwrap();
    }

    let db = open_db_at(path_str, DatabaseOpts::new());
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let schema = conn.current_schema();
    assert_eq!(
        schema
            .analyze_stats
            .table_stats(NamespaceId::ROOT, "x")
            .unwrap()
            .row_count,
        Some(1_000_000)
    );
    assert_eq!(
        schema
            .analyze_stats
            .table_stats(NamespaceId::ROOT, "y")
            .unwrap()
            .row_count,
        Some(10)
    );
    assert_eq!(
        schema
            .analyze_stats
            .table_stats(NamespaceId::ROOT, "z")
            .unwrap()
            .row_count,
        Some(42)
    );

    assert_that!(limbo_exec_rows(
        &conn,
        "EXPLAIN QUERY PLAN SELECT * FROM x, y WHERE x.a = y.a",
    ))
    .has_table_access_order(["y", "x"])
    .uses_index("xa");
}

/// Regression test for #12397: VACUUM schema reparse also preserves valid
/// statistics when `sqlite_stat1` contains a NULL `tbl` row.
#[test]
fn vacuum_preserves_valid_stats_when_stat1_has_null_tbl_row() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stat1_vacuum.db");
    let db = open_db_at(
        path.to_str().unwrap(),
        DatabaseOpts::new().with_vacuum(true),
    );
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute(
        "CREATE TABLE t(a, b);
         CREATE INDEX ia ON t(a);
         CREATE INDEX ib ON t(b);
         ANALYZE;
         INSERT INTO sqlite_stat1 VALUES
             ('t', 'ia', '2000 2000'),
             ('t', 'ib', '2000 1'),
             (NULL, NULL, NULL);
         VACUUM;",
    )
    .unwrap();

    assert_that!(limbo_exec_rows(
        &conn,
        "EXPLAIN QUERY PLAN SELECT * FROM t WHERE a = 1 AND b > 5",
    ))
    .uses_index("ib");
}

/// A connection that opens after ANALYZE with the option
/// `column_stats_full_scan` has the column statistics, and it shares the
/// schema of the database as each other connection (#11581).
#[test]
fn new_connections_load_column_stats_and_share_schema() {
    let (_dir, db) = open_db();
    create_table_and_analyze_columns(&db);
    for _ in 0..3 {
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        assert!(
            Arc::ptr_eq(&conn.current_schema(), &db.clone_schema()),
            "a new connection must share the schema of the database"
        );
        assert_eq!(column_stats(&conn, "t"), T_COLUMN_STATS);
    }
}

/// The column statistics are in the database file.
#[test]
fn reopen_loads_column_stats() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("column_stats.db");
    let path = path.to_str().unwrap();
    create_table_and_analyze_columns(&open_db_at(path, DatabaseOpts::new()));

    let db = open_db_at(path, DatabaseOpts::new());
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert_eq!(column_stats(&conn, "t"), T_COLUMN_STATS);
}

/// The column statistics are derived data, and a different tool can change
/// their table. The load ignores each row that it cannot use, with no error,
/// and keeps the other rows.
#[test]
fn load_ignores_column_stats_rows_that_it_cannot_use() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("column_stats_rows.db");
    let path_str = path.to_str().unwrap();
    create_with_sqlite_and_analyze_columns(&path);

    {
        let sqlite = rusqlite::Connection::open(&path).unwrap();
        sqlite
            .execute_batch(
                "-- A value that is not statistics, for the column a.
                 UPDATE __turso_internal_stats SET stat = x'00ff00ff' WHERE name = 'a';
                 -- Statistics of a column and of a table that do not exist.
                 INSERT INTO __turso_internal_stats
                     SELECT 't', 'column', 'nosuch', 1, stat FROM __turso_internal_stats WHERE name = 'b';
                 INSERT INTO __turso_internal_stats
                     SELECT 'nosuch', 'column', 'b', 1, stat FROM __turso_internal_stats WHERE name = 'b';
                 -- Values of other types, a kind and a format of a later version.
                 INSERT INTO __turso_internal_stats VALUES
                     (NULL, NULL, NULL, NULL, NULL),
                     (1, 2, 3, 4, 5),
                     ('t', 'column', 'c', 1, 'text'),
                     ('t', 'future kind', 'c', 1, x'00'),
                     ('t', 'column', 'c', 2, x'00');
                 -- The statistics of the column b for the column id, which
                 -- has a different affinity.
                 UPDATE __turso_internal_stats SET stat =
                     (SELECT stat FROM __turso_internal_stats WHERE tbl = 't' AND name = 'b')
                     WHERE tbl = 't' AND name = 'id';",
            )
            .unwrap();
    }

    let db = open_db_at(path_str, DatabaseOpts::new());
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert_eq!(column_stats(&conn, "t"), &T_COLUMN_STATS[2..]);
    // A statement on the table has a plan.
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT count(*) FROM t WHERE a = 'x'"),
        vec![vec![rusqlite::types::Value::Integer(2)]]
    );
}

/// A table with the name of the statistics table and other columns comes
/// from a different tool or from a later version. ANALYZE with the option
/// refuses it and changes nothing, and the user can drop it.
#[test]
fn analyze_refuses_a_column_stats_table_of_another_shape() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("column_stats_shape.db");
    let path_str = path.to_str().unwrap();
    {
        let sqlite = rusqlite::Connection::open(&path).unwrap();
        sqlite
            .execute_batch(
                "PRAGMA journal_mode = WAL;
                 CREATE TABLE t(a);
                 INSERT INTO t VALUES (1), (2);
                 CREATE TABLE __turso_internal_stats(x, y);
                 INSERT INTO __turso_internal_stats VALUES ('t', 'a');",
            )
            .unwrap();
    }

    let db = open_db_at(path_str, DatabaseOpts::new());
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    // Plain ANALYZE does not read the table.
    conn.execute("ANALYZE").unwrap();
    assert!(column_stats(&conn, "t").is_empty());

    conn.execute("PRAGMA analyze_options = 'column_stats_full_scan'")
        .unwrap();
    let error = conn.execute("ANALYZE").unwrap_err().to_string();
    assert!(
        error.contains("__turso_internal_stats does not have the columns"),
        "{error}"
    );
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT * FROM __turso_internal_stats"),
        vec![vec![
            rusqlite::types::Value::Text("t".to_string()),
            rusqlite::types::Value::Text("a".to_string())
        ]]
    );

    conn.execute("DROP TABLE __turso_internal_stats").unwrap();
    conn.execute("ANALYZE").unwrap();
    assert_eq!(
        column_stats(&conn, "t"),
        ["a|2|0|0|2|1|1|1|2|||1, 2".to_string()]
    );
}

/// SQLite does not delete the rows of the column statistics when it drops a
/// table. CREATE TABLE deletes the rows of a table with the same name, so
/// that the new table does not get them.
#[test]
fn create_table_deletes_column_stats_that_another_tool_left() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("column_stats_stale.db");
    let path_str = path.to_str().unwrap();
    create_with_sqlite_and_analyze_columns(&path);
    {
        let sqlite = rusqlite::Connection::open(&path).unwrap();
        sqlite.execute_batch("DROP TABLE t;").unwrap();
        let rows: i64 = sqlite
            .query_row("SELECT count(*) FROM __turso_internal_stats", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(rows, 3, "SQLite keeps the rows of the dropped table");
    }

    let db = open_db_at(path_str, DatabaseOpts::new());
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT);
         INSERT INTO t (a, b) VALUES ('p', 'q');
         ANALYZE",
    )
    .unwrap();
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT count(*) FROM __turso_internal_stats"),
        vec![vec![rusqlite::types::Value::Integer(0)]]
    );
    assert!(column_stats(&conn, "t").is_empty());
}

/// VACUUM copies the table of the column statistics as each other table.
#[test]
fn vacuum_preserves_column_stats() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("column_stats_vacuum.db");
    let path_str = path.to_str().unwrap();
    {
        let db = open_db_at(path_str, DatabaseOpts::new().with_vacuum(true));
        create_table_and_analyze_columns(&db);
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute("VACUUM").unwrap();
        assert_eq!(column_stats(&conn, "t"), T_COLUMN_STATS);
        assert_eq!(
            limbo_exec_rows(&conn, "PRAGMA integrity_check"),
            vec![vec![rusqlite::types::Value::Text("ok".to_string())]]
        );
    }

    let db = open_db_at(path_str, DatabaseOpts::new());
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert_eq!(column_stats(&conn, "t"), T_COLUMN_STATS);
}

/// ANALYZE with the option changes the schema version. So a connection that
/// was open during the ANALYZE of a different connection gets the new
/// column statistics with the new schema.
#[test]
fn open_connection_gets_column_stats_after_analyze_of_another_connection() {
    let (_dir, db) = open_db();
    let open_connection = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert!(column_stats(&open_connection, "t").is_empty());
    create_table_and_analyze_columns(&db);
    assert_eq!(column_stats(&open_connection, "t"), T_COLUMN_STATS);
}

/// ANALYZE changes the column statistics in memory as it writes them. So
/// they follow the transaction of the statement: a rollback keeps the
/// statistics of before, and a commit gives the new statistics to each
/// connection, also to a new one, which does not read their table again.
#[test]
fn column_stats_follow_the_transaction_of_analyze() {
    let (_dir, db) = open_db();
    create_table_and_analyze_columns(&db);
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("PRAGMA analyze_options = 'column_stats_full_scan'")
        .unwrap();

    conn.execute("BEGIN; INSERT INTO t (a, b) VALUES ('x', 'y'); ANALYZE; ROLLBACK")
        .unwrap();
    assert_eq!(column_stats(&conn, "t"), T_COLUMN_STATS);
    let new_connection = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert_eq!(column_stats(&new_connection, "t"), T_COLUMN_STATS);

    conn.execute("BEGIN; INSERT INTO t (a, b) VALUES ('x', 'y'); ANALYZE; COMMIT")
        .unwrap();
    let with_four_rows = [
        "id|4|0|0|4|1|1|1|4|||1, 2, 3, 4",
        "a|4|0|0|2|1|1|x|z|'x'|0.75|",
        "b|4|0|0|2|1|1|w|y|'w', 'y'|0.5, 0.5|",
    ];
    assert_eq!(column_stats(&conn, "t"), with_four_rows);
    assert_eq!(column_stats(&new_connection, "t"), with_four_rows);
    let new_connection = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert_eq!(column_stats(&new_connection, "t"), with_four_rows);
    assert!(
        Arc::ptr_eq(&new_connection.current_schema(), &db.clone_schema()),
        "a new connection must share the schema of the database"
    );
}

/// A new connection does not read the table of the column statistics. So
/// the statistics in memory must be those that a load from the file gives,
/// after each statement that changes the table.
#[test]
fn column_stats_in_memory_are_those_of_a_load_from_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("column_stats_memory.db");
    let path_str = path.to_str().unwrap();
    let tables = ["t", "u", "u2", "v", "w"];
    let all_stats = |conn: &Arc<turso_core::Connection>| -> Vec<Vec<String>> {
        tables
            .iter()
            .map(|table| column_stats(conn, table))
            .collect()
    };

    let steps = [
        "CREATE TABLE t(a, b, c);
         INSERT INTO t VALUES (1, 'p', 1), (2, 'p', 1), (3, 'q', 2);
         CREATE TABLE u(x, y);
         INSERT INTO u VALUES (1, 1), (1, 2);
         CREATE TABLE w(z);
         INSERT INTO w VALUES (1), (1);
         PRAGMA analyze_options = 'column_stats_full_scan';
         ANALYZE",
        "ALTER TABLE t RENAME COLUMN b TO bb",
        "ALTER TABLE t DROP COLUMN c",
        "ALTER TABLE t ALTER COLUMN a TO a TEXT",
        "ALTER TABLE u RENAME TO u2",
        "DROP TABLE w",
        "CREATE TABLE w(z); INSERT INTO w VALUES (5)",
        "CREATE TABLE v(k); INSERT INTO v VALUES (7), (7), (8); ANALYZE v",
        "DELETE FROM t; ANALYZE t",
        "PRAGMA analyze_options = ''; ANALYZE",
        "DROP TABLE __turso_internal_stats",
        "PRAGMA analyze_options = 'column_stats_full_scan'; ANALYZE",
    ];
    for count in 1..=steps.len() {
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path_str}-wal"));
        let in_memory = {
            let db = open_db_at(path_str, DatabaseOpts::new());
            let conn = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            for step in &steps[..count] {
                conn.execute(step).unwrap();
            }
            all_stats(&conn)
        };
        let db = open_db_at(path_str, DatabaseOpts::new());
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        assert_eq!(
            in_memory,
            all_stats(&conn),
            "after the statements {:?}",
            &steps[..count]
        );
    }
}

/// SQLite does not delete the row of the column statistics when it drops a
/// column. ADD COLUMN deletes the row of a column with the same name, so
/// that the new column does not get it.
#[test]
fn add_column_deletes_column_stats_that_another_tool_left() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("column_stats_stale_column.db");
    let path_str = path.to_str().unwrap();
    create_with_sqlite_and_analyze_columns(&path);
    {
        let sqlite = rusqlite::Connection::open(&path).unwrap();
        sqlite
            .execute_batch("ALTER TABLE t DROP COLUMN b;")
            .unwrap();
    }

    let db = open_db_at(path_str, DatabaseOpts::new());
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert_eq!(column_stats(&conn, "t"), &T_COLUMN_STATS[..2]);
    conn.execute("ALTER TABLE t ADD COLUMN b TEXT").unwrap();
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT count(*) FROM __turso_internal_stats WHERE name = 'b'"
        ),
        vec![vec![rusqlite::types::Value::Integer(0)]]
    );
    drop(conn);
    drop(db);

    let db = open_db_at(path_str, DatabaseOpts::new());
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert_eq!(column_stats(&conn, "t"), &T_COLUMN_STATS[..2]);
}

/// A version of Turso reads the column statistics of format 1 that an
/// earlier version stored. The fixture is a database of Turso 0.9.0-pre.13:
/// SQLite made the file, and Turso collected the statistics. Its table `t`
/// has 400 rows. The columns `few`, `opt` and `bytes` have a list of the most
/// common values, `id`, `uniq` and `ratio` have a histogram, and `name` and
/// `mixed` have the two. The text file has the rows of the pragma.
///
/// If the output of `PRAGMA column_stats` changes, change the text file. Do
/// not make the database again: its value is that an old version wrote it.
#[test]
fn reads_column_stats_of_format_1_from_an_earlier_version() {
    let fixtures = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("integration/column_stats_compat/fixtures");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("column_stats_format_1.db");
    std::fs::copy(
        fixtures.join("column_stats_format_1_v0.9.0-pre.13.db"),
        &path,
    )
    .unwrap();
    let db = open_db_at(path.to_str().unwrap(), DatabaseOpts::new());
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT DISTINCT kind, format FROM __turso_internal_stats"
        ),
        vec![vec![
            rusqlite::types::Value::Text("column".to_string()),
            rusqlite::types::Value::Integer(1)
        ]]
    );
    let expected =
        std::fs::read_to_string(fixtures.join("column_stats_format_1_v0.9.0-pre.13.txt")).unwrap();
    assert_eq!(column_stats(&conn, "t").join("\n") + "\n", expected);
}

/// The statements that make a table `s` with 3 rows and a table `f` with
/// 2,000 rows, and collect the column statistics and the row samples. 1,980
/// rows of `f` have the key of the first row of `s`, and 20 rows have the key
/// of the second row.
const ROW_SAMPLE_SETUP: &str = "CREATE TABLE s (id INTEGER PRIMARY KEY, name TEXT);
     INSERT INTO s VALUES (1, 'common'), (2, 'rare'), (3, 'none');
     CREATE TABLE f (k INTEGER);
     INSERT INTO f SELECT CASE WHEN value % 100 = 0 THEN 2 ELSE 1 END FROM generate_series(1, 2000);
     PRAGMA analyze_options = 'column_stats_full_scan,row_sample_full_scan';
     ANALYZE";

/// The estimate of the rows of a join that depends on the row sample of
/// `s`: 20 rows with the sample, and more rows without it.
fn estimated_rows_of_rare_key(conn: &Arc<turso_core::Connection>) -> f64 {
    let rows = limbo_exec_rows(
        conn,
        "EXPLAIN QUERY PLAN FORMAT=JSON
         SELECT * FROM s JOIN f ON f.k = s.id WHERE s.name = 'rare'",
    );
    let rusqlite::types::Value::Text(plan) = &rows[0][0] else {
        panic!("a plan is a text: {rows:?}");
    };
    let plan: serde_json::Value = serde_json::from_str(plan).unwrap();
    plan["nodes"].as_array().unwrap().last().unwrap()["op"]["estimate"]["output_rows"]
        .as_f64()
        .unwrap()
}

/// The tables that have a row sample in the table of the statistics.
fn tables_with_row_sample(conn: &Arc<turso_core::Connection>) -> Vec<String> {
    limbo_exec_rows(
        conn,
        "SELECT tbl FROM __turso_internal_stats
         WHERE kind = 'row_sample' AND name = '' AND format = 1 ORDER BY tbl",
    )
    .into_iter()
    .map(|row| match &row[0] {
        rusqlite::types::Value::Text(table) => table.clone(),
        value => panic!("the name of a table is a text: {value:?}"),
    })
    .collect()
}

#[test]
fn analyze_stores_a_row_sample_of_each_table_with_rows() {
    let (_dir, db) = open_db();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute(
        "CREATE TABLE small (id INTEGER PRIMARY KEY, a TEXT);
         INSERT INTO small VALUES (1, 'x'), (2, NULL), (3, 'x');
         CREATE TABLE most_rows (a INTEGER);
         INSERT INTO most_rows SELECT value FROM generate_series(1, 1000);
         CREATE TABLE too_many_rows (a INTEGER);
         INSERT INTO too_many_rows SELECT value FROM generate_series(1, 1001);
         CREATE TABLE wide_value (a TEXT);
         INSERT INTO wide_value VALUES ('short'), (hex(zeroblob(513)));
         CREATE TABLE no_rows (a INTEGER);
         PRAGMA analyze_options = 'column_stats_full_scan,row_sample_full_scan';
         ANALYZE",
    )
    .unwrap();
    assert_eq!(
        tables_with_row_sample(&conn),
        ["most_rows", "small", "too_many_rows", "wide_value"]
    );
    let kinds = |conn: &Arc<turso_core::Connection>| {
        limbo_exec_rows(
            conn,
            "SELECT kind, count(*) FROM __turso_internal_stats GROUP BY kind ORDER BY kind",
        )
    };
    use rusqlite::types::Value::{Integer, Text};
    assert_eq!(
        kinds(&conn),
        [
            [Text("column".to_string()), Integer(5)],
            [Text("row_sample".to_string()), Integer(4)]
        ]
    );

    // Each option writes its rows, and ANALYZE deletes the older rows of
    // each kind for the tables that it reads.
    conn.execute("PRAGMA analyze_options = 'row_sample_full_scan'; ANALYZE")
        .unwrap();
    assert_eq!(kinds(&conn), [[Text("row_sample".to_string()), Integer(4)]]);
    conn.execute("PRAGMA analyze_options = 'column_stats_full_scan'; ANALYZE")
        .unwrap();
    assert_eq!(kinds(&conn), [[Text("column".to_string()), Integer(5)]]);
    assert!(tables_with_row_sample(&conn).is_empty());
}

#[test]
fn a_change_of_a_column_deletes_the_row_sample_of_its_table() {
    for change in [
        "ALTER TABLE s ADD COLUMN extra TEXT",
        "ALTER TABLE s DROP COLUMN name",
        "ALTER TABLE s RENAME COLUMN name TO title",
        "ALTER TABLE s ALTER COLUMN name TO name BLOB",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("row_sample_column.db");
        let path_str = path.to_str().unwrap();
        {
            let db = open_db_at(path_str, DatabaseOpts::new());
            let conn = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            conn.execute(ROW_SAMPLE_SETUP).unwrap();
            conn.execute(
                "CREATE TABLE other (a INTEGER); INSERT INTO other VALUES (1); ANALYZE other",
            )
            .unwrap();
            assert_eq!(
                tables_with_row_sample(&conn),
                ["f", "other", "s"],
                "{change}"
            );
            conn.execute(change).unwrap();
            assert_eq!(tables_with_row_sample(&conn), ["f", "other"], "{change}");
        }
        let db = open_db_at(path_str, DatabaseOpts::new());
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        assert_eq!(tables_with_row_sample(&conn), ["f", "other"], "{change}");
    }
}

#[test]
fn a_change_of_a_table_keeps_the_row_sample_with_the_table() {
    let (_dir, db) = open_db();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute(ROW_SAMPLE_SETUP).unwrap();
    assert_eq!(tables_with_row_sample(&conn), ["f", "s"]);
    conn.execute("ALTER TABLE s RENAME TO s2").unwrap();
    assert_eq!(tables_with_row_sample(&conn), ["f", "s2"]);
    conn.execute("DROP TABLE s2").unwrap();
    assert_eq!(tables_with_row_sample(&conn), ["f"]);
}

#[test]
fn row_sample_in_memory_is_that_of_a_load_from_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("row_sample_memory.db");
    let path_str = path.to_str().unwrap();
    let steps = [
        ROW_SAMPLE_SETUP,
        "ALTER TABLE s ADD COLUMN extra TEXT",
        "ANALYZE",
        "ALTER TABLE s RENAME COLUMN extra TO more",
        "ANALYZE s",
        "ALTER TABLE s DROP COLUMN more",
        "ANALYZE",
        "INSERT INTO s VALUES (9, 'new')",
        "PRAGMA analyze_options = ''; ANALYZE",
        "PRAGMA analyze_options = 'column_stats_full_scan,row_sample_full_scan'; ANALYZE",
        "PRAGMA analyze_options = 'column_stats_full_scan'; ANALYZE",
        "DROP TABLE __turso_internal_stats",
        "PRAGMA analyze_options = 'column_stats_full_scan,row_sample_full_scan'; ANALYZE",
    ];
    let mut estimates = Vec::new();
    for count in 1..=steps.len() {
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path_str}-wal"));
        let in_memory = {
            let db = open_db_at(path_str, DatabaseOpts::new());
            let conn = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            for step in &steps[..count] {
                conn.execute(step).unwrap();
            }
            estimated_rows_of_rare_key(&conn)
        };
        let db = open_db_at(path_str, DatabaseOpts::new());
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        assert_eq!(
            in_memory,
            estimated_rows_of_rare_key(&conn),
            "after the statements {:?}",
            &steps[..count]
        );
        estimates.push(in_memory);
    }
    // The optimizer has the row sample of `s` after each ANALYZE with the
    // option, until a statement changes a column of `s` or the number of
    // rows that `sqlite_stat1` has for `s`. A plain INSERT changes none of
    // them.
    let has_sample: Vec<bool> = estimates.iter().map(|rows| *rows == 20.0).collect();
    assert_eq!(
        has_sample,
        [true, false, true, false, true, false, true, true, false, true, false, false, true],
        "{estimates:?}"
    );
}

#[test]
fn load_ignores_a_row_sample_that_it_cannot_use() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("row_sample_unusable.db");
    let path_str = path.to_str().unwrap();
    // SQLite makes the file, because it changes the file later.
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch(
            "PRAGMA journal_mode = WAL; CREATE TABLE s (id INTEGER PRIMARY KEY, name TEXT);",
        )
        .unwrap();
    let (with_sample, without_sample) = {
        let db = open_db_at(path_str, DatabaseOpts::new());
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute(
            ROW_SAMPLE_SETUP
                .trim_start_matches("CREATE TABLE s (id INTEGER PRIMARY KEY, name TEXT);"),
        )
        .unwrap();
        let with_sample = estimated_rows_of_rare_key(&conn);
        conn.execute("PRAGMA analyze_options = 'column_stats_full_scan'; ANALYZE")
            .unwrap();
        let without_sample = estimated_rows_of_rare_key(&conn);
        conn.execute(
            "PRAGMA analyze_options = 'column_stats_full_scan,row_sample_full_scan'; ANALYZE",
        )
        .unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        (with_sample, without_sample)
    };
    assert_eq!(with_sample, 20.0);
    assert!(without_sample > 100.0, "{without_sample}");

    for damage in [
        // Bytes that are not a row sample.
        "UPDATE __turso_internal_stats SET stat = x'00ff00ff' WHERE kind = 'row_sample'",
        // A value of a wrong type.
        "UPDATE __turso_internal_stats SET stat = 'text' WHERE kind = 'row_sample'",
        // A format that this version does not know.
        "UPDATE __turso_internal_stats SET format = 2 WHERE kind = 'row_sample'",
        // The sample of a table that the database does not have.
        "UPDATE __turso_internal_stats SET tbl = 'nosuch' WHERE kind = 'row_sample'",
        // A row with a name, which this version does not write.
        "UPDATE __turso_internal_stats SET name = 'part' WHERE kind = 'row_sample'",
    ] {
        let copy = dir.path().join("row_sample_damaged.db");
        std::fs::copy(&path, &copy).unwrap();
        rusqlite::Connection::open(&copy)
            .unwrap()
            .execute_batch(damage)
            .unwrap();
        let db = open_db_at(copy.to_str().unwrap(), DatabaseOpts::new());
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        assert_eq!(
            estimated_rows_of_rare_key(&conn),
            without_sample,
            "{damage}"
        );
        drop(conn);
        drop(db);
        std::fs::remove_file(&copy).unwrap();
        let _ = std::fs::remove_file(format!("{}-wal", copy.to_str().unwrap()));
    }

    let db = open_db_at(path_str, DatabaseOpts::new());
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert_eq!(estimated_rows_of_rare_key(&conn), with_sample);
}

/// Create the table `t` with 3 rows and collect its column statistics, on
/// a connection that is dropped on return.
fn create_table_and_analyze_columns(db: &Arc<Database>) {
    let setup = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    setup
        .execute(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT);
             INSERT INTO t (a, b) VALUES ('x', 'y'), ('x', 'w'), ('z', 'w');
             PRAGMA analyze_options = 'column_stats_full_scan';
             ANALYZE",
        )
        .unwrap();
}

/// As [create_table_and_analyze_columns], in a database file that SQLite
/// made. A test that lets SQLite change the file later needs this: a file
/// that Turso makes can have page checksums, and SQLite does not write them.
fn create_with_sqlite_and_analyze_columns(path: &std::path::Path) {
    rusqlite::Connection::open(path)
        .unwrap()
        .execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT);",
        )
        .unwrap();
    let db = open_db_at(path.to_str().unwrap(), DatabaseOpts::new());
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute(
        "INSERT INTO t (a, b) VALUES ('x', 'y'), ('x', 'w'), ('z', 'w');
         PRAGMA analyze_options = 'column_stats_full_scan';
         ANALYZE",
    )
    .unwrap();
}

/// The rows of `PRAGMA column_stats('t')` after
/// [create_table_and_analyze_columns], with `|` between the columns.
const T_COLUMN_STATS: [&str; 3] = [
    "id|3|0|0|3|1|1|1|3|||1, 2, 3",
    "a|3|0|0|2|1|1|x|z|'x'|0.666667|",
    "b|3|0|0|2|1|1|w|y|'w'|0.666667|",
];

/// The rows of `PRAGMA column_stats` for a table, with `|` between the
/// columns.
fn column_stats(conn: &Arc<turso_core::Connection>, table: &str) -> Vec<String> {
    limbo_exec_rows(conn, &format!("PRAGMA column_stats('{table}')"))
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|value| match value {
                    rusqlite::types::Value::Null => String::new(),
                    rusqlite::types::Value::Integer(value) => value.to_string(),
                    rusqlite::types::Value::Real(value) => value.to_string(),
                    rusqlite::types::Value::Text(value) => value,
                    rusqlite::types::Value::Blob(value) => format!("{value:?}"),
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

/// Open a fresh temporary database for the stats tests above.
fn open_db() -> (tempfile::TempDir, Arc<Database>) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stats.db");
    let db = open_db_at(path.to_str().unwrap(), DatabaseOpts::new());
    (dir, db)
}

/// Open a database at the given path with the supplied options.
fn open_db_at(path: &str, opts: DatabaseOpts) -> Arc<Database> {
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    Database::open_file_with_flags(
        io,
        path,
        OpenFlags::default(),
        opts,
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap()
}

/// Create table `t` (2 rows, 2 indexes) and ANALYZE it on a fresh
/// connection, which is dropped on return.
fn create_table_and_analyze(db: &Arc<Database>) {
    let setup = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    setup
        .execute(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT, c INTEGER);
             CREATE INDEX t_a ON t(a, c);
             CREATE INDEX t_b ON t(b);
             INSERT INTO t (a, b, c) VALUES ('x', 'y', 1), ('z', 'w', 2);
             ANALYZE",
        )
        .unwrap();
}

/// The stats the tests expect for table `t` after ANALYZE on its 2 rows.
fn assert_table_t_stats(schema: &Schema) {
    let stats = &schema.analyze_stats;
    assert_eq!(stats.tables.len(), 1, "only table t should have stats");
    let t = stats
        .table_stats(NamespaceId::ROOT, "t")
        .expect("table t must have stats");
    assert_eq!(t.row_count, Some(2));
    let t_a = t.index_stats.get("t_a").expect("index t_a must have stats");
    assert_eq!(t_a.total_rows, Some(2));
    let t_b = t.index_stats.get("t_b").expect("index t_b must have stats");
    assert_eq!(t_b.total_rows, Some(2));
}
