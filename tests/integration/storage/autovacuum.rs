use std::sync::Arc;
use tempfile::TempDir;
use turso_core::{
    ConnectOpts, Connection, Database, DatabaseOpts, IOExt, OpenFlags, PlatformIO, SessionRole,
};
use turso_sqlite::SqliteDialect;

use crate::common::{limbo_exec_rows, TempDatabase};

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

/// Checks that the largest root page field of the database header (offset 52) on page 1
/// is the largest root page in sqlite_schema.
fn assert_header_has_largest_root_page(io: &dyn turso_core::IO, conn: &Arc<Connection>) {
    let pager = conn.get_pager();
    let in_header = io
        .block(|| pager.with_header(|header| header.vacuum_mode_largest_root_page.get()))
        .unwrap();
    assert_eq!(
        limbo_exec_rows(conn, "SELECT max(rootpage) FROM sqlite_schema"),
        vec![vec![rusqlite::types::Value::Integer(in_header.into())]]
    );
}

/// An MVCC checkpoint that gives a new table its root page must keep the largest root
/// page number that `Pager::btree_create` writes to page 1. SQLite reads this field in
/// `PRAGMA integrity_check` and when it creates or drops a table.
#[test]
fn test_mvcc_checkpoint_keeps_largest_root_page() {
    let tmp_db = TempDatabase::builder()
        .with_opts(DatabaseOpts::new().with_autovacuum(true))
        .build();
    let io = tmp_db.io.clone();
    let conn = tmp_db.connect_limbo();
    conn.execute("PRAGMA auto_vacuum = FULL").unwrap();
    conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
    conn.execute("CREATE TABLE t(a)").unwrap();
    conn.execute("CREATE TABLE u(b)").unwrap();
    let copy_path = tmp_db.path.with_extension("copy.db");
    conn.execute(format!("VACUUM INTO '{}'", copy_path.display()))
        .unwrap();
    // The switch back to WAL checkpoints the tables into the B-tree file.
    conn.execute("PRAGMA journal_mode = 'wal'").unwrap();

    assert_header_has_largest_root_page(&*io, &conn);
    let tmp_db_path = tmp_db.path.clone();
    conn.close().unwrap();
    drop(tmp_db);

    // The copy is in MVCC mode, which SQLite cannot open. Bytes 18 and 19 of the header
    // hold the file format versions; 2 is WAL.
    let mut copy = std::fs::read(&copy_path).unwrap();
    copy[18..20].copy_from_slice(&[2, 2]);
    std::fs::write(&copy_path, copy).unwrap();

    for path in [&tmp_db_path, &copy_path] {
        let sqlite_conn = rusqlite::Connection::open(path).unwrap();
        let result: String = sqlite_conn
            .query_row("PRAGMA integrity_check", [], |row| row.get(0))
            .unwrap();
        assert_eq!(result, "ok", "{}", path.display());
        sqlite_conn.execute("CREATE TABLE z(x)", []).unwrap();
        sqlite_conn.execute("DROP TABLE t", []).unwrap();
    }
}

/// In a new in-memory database, `PRAGMA auto_vacuum` can run after the switch to MVCC.
/// It writes the mode to page 1, and the checkpoint must keep it there.
#[test]
fn test_mvcc_checkpoint_keeps_auto_vacuum_mode_set_after_switch() {
    let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::MemoryIO::new());
    let db = Database::open_file_with_flags(
        io.clone(),
        ":memory:",
        OpenFlags::Create,
        DatabaseOpts::new().with_autovacuum(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
    conn.execute("PRAGMA auto_vacuum = FULL").unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
        .unwrap();
    // Enough rows for more than one pointer map page.
    conn.execute("INSERT INTO t(v) SELECT randomblob(3000) FROM generate_series(1, 900)")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert_header_has_largest_root_page(&*io, &conn);

    conn.execute("CREATE TABLE u(x)").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert_header_has_largest_root_page(&*io, &conn);
    assert_eq!(
        limbo_exec_rows(&conn, "PRAGMA integrity_check"),
        vec![vec![rusqlite::types::Value::Text("ok".to_string())]]
    );
}
