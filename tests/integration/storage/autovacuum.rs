use crate::common::limbo_exec_rows;
use std::sync::Arc;
use tempfile::TempDir;
use turso_core::security::roles::SessionRole;
use turso_core::{ConnectOpts, Database, DatabaseOpts, OpenFlags, PlatformIO};
use turso_sqlite::SqliteDialect;

#[test]
fn test_autovacuum_readonly_behavior() {
    // (autovacuum_mode, enable_autovacuum_flag, expected_readonly)
    // TODO: Add encrypted case ("NONE", false, false) after fixing https://github.com/tursodatabase/turso/issues/4519
    let test_cases = [
        ("NONE", false, false),
        ("NONE", true, false),
        ("FULL", false, true),
        ("FULL", true, false),
        ("INCREMENTAL", false, true),
        ("INCREMENTAL", true, false),
    ];

    for (autovacuum_mode, enable_autovacuum_flag, expected_readonly) in test_cases {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("test.db");

        {
            let conn = rusqlite::Connection::open(&db_path).unwrap();
            conn.pragma_update(None, "auto_vacuum", autovacuum_mode)
                .unwrap();
        }

        let io = Arc::new(PlatformIO::new().unwrap()) as Arc<dyn turso_core::IO>;
        let opts = DatabaseOpts::new().with_autovacuum(enable_autovacuum_flag);
        let db = Database::open_file_with_flags(
            io,
            db_path.to_str().unwrap(),
            OpenFlags::default(),
            opts,
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();

        assert_eq!(
            db.is_readonly(),
            expected_readonly,
            "autovacuum={autovacuum_mode}, flag={enable_autovacuum_flag}: expected readonly={expected_readonly}"
        );
    }
}

/// Switching an INCREMENTAL auto-vacuum database to MVCC must fail before it
/// writes anything, so that page 1 still says WAL and the database still opens.
#[test]
fn test_incremental_autovacuum_refuses_mvcc() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test.db");
    let db_path_str = db_path.to_str().unwrap();
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "PRAGMA auto_vacuum=INCREMENTAL; PRAGMA journal_mode=WAL;
             CREATE TABLE u(x); INSERT INTO u VALUES (1), (2);",
        )
        .unwrap();
    }
    let open = |opts: DatabaseOpts| {
        Database::open_file_with_flags(
            Arc::new(PlatformIO::new().unwrap()),
            db_path_str,
            OpenFlags::default(),
            opts.with_autovacuum(true),
            None,
            Arc::new(SqliteDialect),
        )
    };
    let assert_still_wal = || {
        let header = std::fs::read(&db_path).unwrap();
        assert_eq!(&header[18..20], &[2, 2], "page 1 must still say WAL");
        assert!(!temp_dir.path().join("test.db-log").exists());
    };

    {
        let db = open(DatabaseOpts::new()).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let err = conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap_err();
        assert!(
            err.to_string()
                .contains("Incremental auto-vacuum is not supported"),
            "{err}"
        );
        conn.close().unwrap();
    }
    assert_still_wal();

    // DatabaseOpts::with_mvcc converts the database with the same pragma.
    assert!(open(DatabaseOpts::new().with_mvcc(true)).is_err());
    assert_still_wal();

    let db = open(DatabaseOpts::new()).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert_eq!(
        limbo_exec_rows(&conn, "PRAGMA journal_mode"),
        vec![vec![rusqlite::types::Value::Text("wal".to_string())]]
    );
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT count(*) FROM u"),
        vec![vec![rusqlite::types::Value::Integer(2)]]
    );
    conn.close().unwrap();
    drop(db);

    let conn = rusqlite::Connection::open(&db_path).unwrap();
    let count: i64 = conn
        .query_row("SELECT count(*) FROM u", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 2);
}

/// The same refusal applies to a new database whose INCREMENTAL mode exists
/// only in the pager because page 1 is not written yet.
#[test]
fn test_new_incremental_autovacuum_database_refuses_mvcc() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test.db");
    let db = Database::open_file_with_flags(
        Arc::new(PlatformIO::new().unwrap()),
        db_path.to_str().unwrap(),
        OpenFlags::default(),
        DatabaseOpts::new().with_autovacuum(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("PRAGMA auto_vacuum = incremental").unwrap();
    let err = conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap_err();
    assert!(
        err.to_string()
            .contains("Incremental auto-vacuum is not supported"),
        "{err}"
    );
    assert_eq!(
        limbo_exec_rows(&conn, "PRAGMA journal_mode"),
        vec![vec![rusqlite::types::Value::Text("wal".to_string())]]
    );
    assert!(!temp_dir.path().join("test.db-log").exists());
}
