use crate::common::limbo_exec_rows;
use rusqlite::types::Value;
use std::sync::Arc;
use turso_core::{
    CheckpointMode, ConnectOpts, Database, DatabaseOpts, LimboError, OpenFlags, SessionRole,
};
use turso_sqlite::SqliteDialect;

fn open(
    io: &Arc<dyn turso_core::IO>,
    path: &str,
    flags: OpenFlags,
) -> turso_core::Result<Arc<Database>> {
    Database::open_file_with_flags(
        io.clone(),
        path,
        flags,
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )
}

fn create_db_with_table(io: &Arc<dyn turso_core::IO>, path: &str) {
    let db = open(io, path, OpenFlags::Create).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t(x)").unwrap();
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
}

#[test]
fn readonly_open_while_file_is_open_read_write_gives_readonly_connection() {
    let tmp_dir = tempfile::TempDir::new().unwrap();
    let path = tmp_dir.path().join("rw_then_ro.db");
    let path = path.to_str().unwrap();
    let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
    create_db_with_table(&io, path);

    let db_rw = open(&io, path, OpenFlags::default()).unwrap();
    let conn_rw = db_rw
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    let db_ro = open(&io, path, OpenFlags::ReadOnly).unwrap();
    assert!(Arc::ptr_eq(&db_rw, &db_ro));
    let conn_ro = db_ro
        .connect(ConnectOpts::new(SessionRole::Superuser).with_flags(OpenFlags::ReadOnly))
        .unwrap();
    assert!(conn_ro.is_readonly(turso_core::MAIN_DB_ID));
    assert!(!conn_rw.is_readonly(turso_core::MAIN_DB_ID));

    let err = conn_ro
        .execute("INSERT INTO t VALUES (2)")
        .expect_err("read-only connection wrote to the database");
    assert!(matches!(err, LimboError::ReadOnly), "{err:?}");

    conn_rw.execute("INSERT INTO t VALUES (3)").unwrap();
    assert_eq!(
        limbo_exec_rows(&conn_ro, "SELECT x FROM t ORDER BY x"),
        vec![vec![Value::Integer(1)], vec![Value::Integer(3)]]
    );
}

#[test]
fn closing_last_readonly_connection_does_not_checkpoint() {
    let tmp_dir = tempfile::TempDir::new().unwrap();
    let path = tmp_dir.path().join("ro_close.db");
    let path = path.to_str().unwrap();
    let wal_path = format!("{path}-wal");
    let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
    create_db_with_table(&io, path);

    let db = open(&io, path, OpenFlags::default()).unwrap();
    let conn_rw = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let conn_ro = db
        .connect(ConnectOpts::new(SessionRole::Superuser).with_flags(OpenFlags::ReadOnly))
        .unwrap();
    conn_rw.execute("INSERT INTO t VALUES (2)").unwrap();
    let wal_size_after_write = std::fs::metadata(&wal_path).unwrap().len();
    assert!(wal_size_after_write > 0);

    conn_rw.close().unwrap();
    conn_ro.close().unwrap();
    assert_eq!(
        std::fs::metadata(&wal_path).unwrap().len(),
        wal_size_after_write,
        "closing the last connection checkpointed the WAL through a read-only connection"
    );
}

#[test]
fn readonly_connection_cannot_checkpoint() {
    let tmp_dir = tempfile::TempDir::new().unwrap();
    let path = tmp_dir.path().join("ro_checkpoint.db");
    let path = path.to_str().unwrap();
    let wal_path = format!("{path}-wal");
    let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
    create_db_with_table(&io, path);

    let db_rw = open(&io, path, OpenFlags::default()).unwrap();
    let conn_rw = db_rw
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn_rw.execute("PRAGMA wal_autocheckpoint=0").unwrap();
    conn_rw.execute("INSERT INTO t VALUES (2)").unwrap();
    let wal_size_after_write = std::fs::metadata(&wal_path).unwrap().len();
    assert!(wal_size_after_write > 0);
    let db_file_after_write = std::fs::read(path).unwrap();

    let db_ro = open(&io, path, OpenFlags::ReadOnly).unwrap();
    let conn_ro = db_ro
        .connect(ConnectOpts::new(SessionRole::Superuser).with_flags(OpenFlags::ReadOnly))
        .unwrap();
    let err = conn_ro
        .execute("PRAGMA wal_checkpoint(TRUNCATE)")
        .expect_err("read-only connection checkpointed the database");
    assert!(matches!(err, LimboError::ReadOnly), "{err:?}");
    assert_eq!(
        std::fs::metadata(&wal_path).unwrap().len(),
        wal_size_after_write,
        "the refused checkpoint changed the WAL"
    );
    assert_eq!(
        std::fs::read(path).unwrap(),
        db_file_after_write,
        "the refused checkpoint wrote the database file"
    );

    conn_rw.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert_eq!(
        std::fs::metadata(&wal_path).unwrap().len(),
        0,
        "the read-write connection lost the ability to checkpoint"
    );
}

#[test]
fn readonly_connection_checkpoint_on_empty_wal_returns_the_normal_row() {
    let tmp_dir = tempfile::TempDir::new().unwrap();
    let path = tmp_dir.path().join("ro_empty_checkpoint.db");
    let path = path.to_str().unwrap();
    let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
    create_db_with_table(&io, path);

    let db = open(&io, path, OpenFlags::default()).unwrap();
    let conn_rw = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn_rw.execute("PRAGMA wal_autocheckpoint=0").unwrap();
    conn_rw.execute("INSERT INTO t VALUES (2)").unwrap();
    // TRUNCATE copies every frame and leaves an empty WAL behind.
    conn_rw.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let conn_ro = db
        .connect(ConnectOpts::new(SessionRole::Superuser).with_flags(OpenFlags::ReadOnly))
        .unwrap();
    for mode in ["", "(PASSIVE)", "(FULL)", "(RESTART)", "(TRUNCATE)"] {
        assert_eq!(
            limbo_exec_rows(&conn_ro, &format!("PRAGMA wal_checkpoint{mode}")),
            vec![vec![
                Value::Integer(0),
                Value::Integer(0),
                Value::Integer(0)
            ]],
            "mode {mode}"
        );
    }
    let result = conn_ro
        .checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })
        .unwrap();
    assert_eq!((result.wal_max_frame, result.wal_total_backfilled), (0, 0));
}

#[test]
fn readonly_connection_checkpoint_on_backfilled_wal_returns_the_normal_row() {
    let tmp_dir = tempfile::TempDir::new().unwrap();
    let path = tmp_dir.path().join("ro_backfilled_checkpoint.db");
    let path = path.to_str().unwrap();
    let wal_path = format!("{path}-wal");
    let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
    create_db_with_table(&io, path);

    let db = open(&io, path, OpenFlags::default()).unwrap();
    let conn_rw = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn_rw.execute("PRAGMA wal_autocheckpoint=0").unwrap();
    conn_rw.execute("INSERT INTO t VALUES (2)").unwrap();
    // PASSIVE copies every frame into the database file and leaves the WAL
    // in place.
    let rows = limbo_exec_rows(&conn_rw, "PRAGMA wal_checkpoint(PASSIVE)");
    let frames = match rows[0][1] {
        Value::Integer(frames) => frames,
        _ => panic!("wal_checkpoint returned a non-integer frame count"),
    };
    assert!(frames > 0);
    assert_eq!(rows[0][2], Value::Integer(frames));
    let wal_size = std::fs::metadata(&wal_path).unwrap().len();
    assert!(wal_size > 0);
    let db_file = std::fs::read(path).unwrap();

    let conn_ro = db
        .connect(ConnectOpts::new(SessionRole::Superuser).with_flags(OpenFlags::ReadOnly))
        .unwrap();
    for mode in ["", "(PASSIVE)", "(FULL)", "(RESTART)", "(TRUNCATE)"] {
        assert_eq!(
            limbo_exec_rows(&conn_ro, &format!("PRAGMA wal_checkpoint{mode}")),
            vec![vec![
                Value::Integer(0),
                Value::Integer(frames),
                Value::Integer(frames)
            ]],
            "mode {mode}"
        );
    }
    let result = conn_ro
        .checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })
        .unwrap();
    assert_eq!(
        (
            result.wal_max_frame as i64,
            result.wal_total_backfilled as i64
        ),
        (frames, frames)
    );
    assert_eq!(
        std::fs::metadata(&wal_path).unwrap().len(),
        wal_size,
        "a read-only checkpoint with nothing to copy changed the WAL"
    );
    assert_eq!(
        std::fs::read(path).unwrap(),
        db_file,
        "a read-only checkpoint with nothing to copy wrote the database file"
    );
}

#[test]
fn readonly_connection_allows_temp_writes_and_deferred_begin() {
    let tmp_dir = tempfile::TempDir::new().unwrap();
    let path = tmp_dir.path().join("ro_temp.db");
    let path = path.to_str().unwrap();
    let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
    create_db_with_table(&io, path);

    let db = open(&io, path, OpenFlags::default()).unwrap();
    let conn_rw = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn_rw.execute("INSERT INTO t VALUES (2)").unwrap();
    let conn_ro = db
        .connect(ConnectOpts::new(SessionRole::Superuser).with_flags(OpenFlags::ReadOnly))
        .unwrap();

    // TEMP objects and their rows live in the connection's private database,
    // which SQLite lets a read-only connection write.
    conn_ro.execute("CREATE TEMP TABLE tt(z)").unwrap();
    conn_ro.execute("INSERT INTO tt VALUES (1)").unwrap();
    assert_eq!(
        limbo_exec_rows(&conn_ro, "SELECT z FROM tt"),
        vec![vec![Value::Integer(1)]]
    );
    conn_ro
        .execute("CREATE TEMP VIEW tv AS SELECT z FROM tt")
        .unwrap();
    assert_eq!(
        limbo_exec_rows(&conn_ro, "SELECT z FROM tv"),
        vec![vec![Value::Integer(1)]]
    );
    conn_ro.execute("PRAGMA temp.user_version=3").unwrap();
    assert_eq!(
        limbo_exec_rows(&conn_ro, "PRAGMA temp.user_version"),
        vec![vec![Value::Integer(3)]]
    );
    conn_ro.execute("ANALYZE temp").unwrap();
    conn_ro
        .execute("CREATE TEMP TRIGGER tr AFTER INSERT ON tt BEGIN SELECT 1; END")
        .unwrap();
    conn_ro.execute("DROP TABLE tt").unwrap();

    // BEGIN IMMEDIATE and BEGIN EXCLUSIVE open a transaction without writing,
    // so they succeed; the first write to main fails.
    conn_ro.execute("BEGIN IMMEDIATE").unwrap();
    let err = conn_ro
        .execute("INSERT INTO t VALUES (3)")
        .expect_err("read-only connection wrote to main inside BEGIN IMMEDIATE");
    assert!(matches!(err, LimboError::ReadOnly), "{err:?}");
    conn_ro.execute("COMMIT").unwrap();
    conn_ro.execute("BEGIN EXCLUSIVE").unwrap();
    conn_ro.execute("COMMIT").unwrap();
    conn_ro.execute("SAVEPOINT s1").unwrap();
    conn_ro.execute("RELEASE s1").unwrap();

    let err = conn_ro
        .execute("INSERT INTO t VALUES (4)")
        .expect_err("read-only connection wrote to main");
    assert!(matches!(err, LimboError::ReadOnly), "{err:?}");
    let err = conn_ro
        .execute("ANALYZE")
        .expect_err("read-only connection analyzed the main database");
    assert!(matches!(err, LimboError::ReadOnly), "{err:?}");

    // VACUUM INTO reads main and writes a new file, which SQLite allows.
    let output = tmp_dir.path().join("vacuumed.db");
    conn_ro
        .execute(format!("VACUUM INTO '{}'", output.display()))
        .unwrap();
    assert!(output.exists());
}

#[test]
fn temp_trigger_writing_main_persists_and_readonly_refuses() {
    let tmp_dir = tempfile::TempDir::new().unwrap();
    let path = tmp_dir.path().join("temp_trigger.db");
    let path = path.to_str().unwrap();
    let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());

    {
        let db = open(&io, path, OpenFlags::default()).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute("CREATE TABLE m(x)").unwrap();
        conn.execute("CREATE TEMP TABLE t(x)").unwrap();
        conn.execute(
            "CREATE TEMP TRIGGER tr AFTER INSERT ON temp.t BEGIN              INSERT INTO m VALUES (NEW.x); END",
        )
        .unwrap();
        conn.execute("INSERT INTO t VALUES (1)").unwrap();
        conn.execute("INSERT INTO t VALUES (2)").unwrap();
    }

    // The rows the TEMP trigger wrote to main must be durable.
    let db = open(&io, path, OpenFlags::default()).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT x FROM m ORDER BY x"),
        vec![vec![Value::Integer(1)], vec![Value::Integer(2)]]
    );

    // A read-only connection can create the TEMP trigger but not run the
    // main write it performs.
    let conn_ro = db
        .connect(ConnectOpts::new(SessionRole::Superuser).with_flags(OpenFlags::ReadOnly))
        .unwrap();
    conn_ro.execute("CREATE TEMP TABLE t(x)").unwrap();
    conn_ro
        .execute(
            "CREATE TEMP TRIGGER tr AFTER INSERT ON temp.t BEGIN              INSERT INTO m VALUES (NEW.x); END",
        )
        .unwrap();
    let err = conn_ro
        .execute("INSERT INTO t VALUES (3)")
        .expect_err("read-only connection wrote to main through a TEMP trigger");
    assert!(matches!(err, LimboError::ReadOnly), "{err:?}");
}

#[test]
fn readonly_connection_attaches_databases_readonly() {
    let tmp_dir = tempfile::TempDir::new().unwrap();
    let path = tmp_dir.path().join("main.db");
    let path = path.to_str().unwrap();
    let other_path = tmp_dir.path().join("other.db");
    let other_path = other_path.to_str().unwrap();
    let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
    create_db_with_table(&io, path);
    create_db_with_table(&io, other_path);

    let db = Database::open_file_with_flags(
        io.clone(),
        path,
        OpenFlags::default(),
        DatabaseOpts::new().with_attach(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn_ro = db
        .connect(ConnectOpts::new(SessionRole::Superuser).with_flags(OpenFlags::ReadOnly))
        .unwrap();
    conn_ro
        .execute(format!("ATTACH '{other_path}' AS other"))
        .unwrap();
    let err = conn_ro
        .execute("INSERT INTO other.t VALUES (2)")
        .expect_err("read-only connection wrote to an attached database");
    assert!(matches!(err, LimboError::ReadOnly), "{err:?}");
}

#[test]
fn readonly_connection_attaches_read_write_file_readonly() {
    let tmp_dir = tempfile::TempDir::new().unwrap();
    let path = tmp_dir.path().join("ro_attach_main.db");
    let path = path.to_str().unwrap();
    let other_path = tmp_dir.path().join("ro_attach_other.db");
    let other_path = other_path.to_str().unwrap();
    let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
    create_db_with_table(&io, path);
    create_db_with_table(&io, other_path);

    // Keep other.db open read-write, so the registry hands the ATTACH below
    // the cached read-write Database.
    let other_db = open(&io, other_path, OpenFlags::default()).unwrap();
    let _other_conn = other_db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    let db = Database::open_file_with_flags(
        io.clone(),
        path,
        OpenFlags::default(),
        DatabaseOpts::new().with_attach(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn_ro = db
        .connect(ConnectOpts::new(SessionRole::Superuser).with_flags(OpenFlags::ReadOnly))
        .unwrap();
    conn_ro
        .execute(format!("ATTACH '{other_path}' AS other"))
        .unwrap();

    let err = conn_ro
        .execute("INSERT INTO other.t VALUES (2)")
        .expect_err("read-only connection wrote to an attached read-write file");
    assert!(matches!(err, LimboError::ReadOnly), "{err:?}");
    let err = conn_ro
        .execute("PRAGMA other.wal_checkpoint(TRUNCATE)")
        .expect_err("read-only connection checkpointed an attached read-write file");
    assert!(matches!(err, LimboError::ReadOnly), "{err:?}");
}

#[test]
fn attach_uri_read_only_is_read_only() {
    let tmp_dir = tempfile::TempDir::new().unwrap();
    let path = tmp_dir.path().join("uri_ro_main.db");
    let path = path.to_str().unwrap();
    let other_path = tmp_dir.path().join("uri_ro_other.db");
    let other_path = other_path.to_str().unwrap();
    let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
    create_db_with_table(&io, path);
    create_db_with_table(&io, other_path);

    // Keep other.db open read-write, so the registry hands the ATTACH below
    // the cached read-write Database.
    let other_db = open(&io, other_path, OpenFlags::default()).unwrap();
    let _other_conn = other_db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    let db = Database::open_file_with_flags(
        io.clone(),
        path,
        OpenFlags::default(),
        DatabaseOpts::new().with_attach(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute(format!("ATTACH 'file:{other_path}?mode=ro' AS other"))
        .unwrap();

    let err = conn
        .execute("INSERT INTO other.t VALUES (2)")
        .expect_err("mode=ro ATTACH of a read-write file accepted a write");
    assert!(matches!(err, LimboError::ReadOnly), "{err:?}");
    // Only the attached file is read-only; the main database still takes writes.
    conn.execute("INSERT INTO t VALUES (3)").unwrap();
}

#[test]
fn read_write_open_while_file_is_open_readonly_keeps_main_behavior() {
    let tmp_dir = tempfile::TempDir::new().unwrap();
    let path = tmp_dir.path().join("ro_then_rw.db");
    let path = path.to_str().unwrap();
    let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
    create_db_with_table(&io, path);

    let db_ro = open(&io, path, OpenFlags::ReadOnly).unwrap();
    let conn_ro = db_ro
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert!(db_ro.is_readonly());

    // The process-wide Database stays read-only while it is cached, so the
    // read-write open returns it, as before this change. A write through the
    // new connection still fails.
    let db_rw = open(&io, path, OpenFlags::default()).unwrap();
    assert!(Arc::ptr_eq(&db_rw, &db_ro));
    let conn_rw = db_rw
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let err = conn_rw
        .execute("INSERT INTO t VALUES (2)")
        .expect_err("read-write open of a cached read-only Database wrote to it");
    assert!(matches!(err, LimboError::ReadOnly), "{err:?}");

    // Once the read-only Database is gone, a read-write open works.
    drop(conn_rw);
    drop(conn_ro);
    drop(db_rw);
    drop(db_ro);
    let db_rw = open(&io, path, OpenFlags::default()).unwrap();
    assert!(!db_rw.is_readonly());
    db_rw
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap()
        .execute("INSERT INTO t VALUES (2)")
        .unwrap();
}

#[test]
fn opens_with_the_same_mode_share_one_database() {
    let tmp_dir = tempfile::TempDir::new().unwrap();
    let path = tmp_dir.path().join("same_mode.db");
    let path = path.to_str().unwrap();
    let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
    create_db_with_table(&io, path);

    let first_ro = open(&io, path, OpenFlags::ReadOnly).unwrap();
    let second_ro = open(&io, path, OpenFlags::ReadOnly).unwrap();
    assert!(Arc::ptr_eq(&first_ro, &second_ro));
    drop(first_ro);
    drop(second_ro);

    let first_rw = open(&io, path, OpenFlags::default()).unwrap();
    let second_rw = open(&io, path, OpenFlags::default()).unwrap();
    assert!(Arc::ptr_eq(&first_rw, &second_rw));
}

#[test]
fn readonly_open_cannot_write_after_disabling_query_only() {
    let tmp_dir = tempfile::TempDir::new().unwrap();
    let path = tmp_dir.path().join("ro_query_only_off.db");
    let path = path.to_str().unwrap();
    let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
    create_db_with_table(&io, path);

    let db_ro = open(&io, path, OpenFlags::ReadOnly).unwrap();
    let conn_ro = db_ro
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn_ro.execute("PRAGMA query_only = false").unwrap();
    assert!(!conn_ro.get_query_only());
    assert!(
        conn_ro.execute("INSERT INTO t VALUES (2)").is_err(),
        "read-only open allowed a write after PRAGMA query_only = false"
    );
}
