use crate::common::{ExecRows, TempDatabase};
use std::sync::Arc;
use tempfile::TempDir;
use turso_core::security::roles::SessionRole;
use turso_core::{CheckpointMode, ConnectOpts, Connection, DatabaseOpts, LimboError, OpenFlags};

/// BEGIN IMMEDIATE and BEGIN EXCLUSIVE start a transaction on a read-only
/// database, as in SQLite. Only a write in the transaction fails.
#[test]
fn begin_immediate_on_read_only_database_starts_a_read_transaction() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("read_only.db");
    {
        let db = TempDatabase::new_with_existent_with_flags(&path, OpenFlags::default());
        let conn = db.connect_limbo();
        conn.execute("CREATE TABLE t(a)").unwrap();
        conn.execute("INSERT INTO t VALUES (1)").unwrap();
        conn.close().unwrap();
    }
    let db = TempDatabase::new_with_existent_with_flags(&path, OpenFlags::ReadOnly);
    let conn = db.connect_limbo();
    for begin in ["BEGIN IMMEDIATE", "BEGIN EXCLUSIVE"] {
        conn.execute(begin).unwrap();
        let rows: Vec<(i64,)> = conn.exec_rows("SELECT a FROM t");
        assert_eq!(rows, vec![(1,)]);
        let err = conn.execute("INSERT INTO t VALUES (2)").unwrap_err();
        assert!(matches!(err, LimboError::ReadOnly), "{err:?}");
        conn.execute("COMMIT").unwrap();
    }
}

fn read_only_connection(db: &TempDatabase) -> Arc<Connection> {
    db.db
        .connect(ConnectOpts::new(SessionRole::Superuser).with_readonly(true))
        .unwrap()
}

/// A read-only connection to a database that a writable connection of the
/// same process also uses cannot write to it. It can read, use the temp
/// database and start BEGIN IMMEDIATE, as a read-only connection in SQLite.
#[test]
fn read_only_connection_cannot_write_to_a_shared_writable_database() {
    let db = TempDatabase::new_empty();
    let writer = db.connect_limbo();
    writer.execute("CREATE TABLE t(a)").unwrap();
    writer.execute("INSERT INTO t VALUES (1)").unwrap();

    let reader = read_only_connection(&db);
    let rows: Vec<(i64,)> = reader.exec_rows("SELECT a FROM t");
    assert_eq!(rows, vec![(1,)]);
    for sql in [
        "INSERT INTO t VALUES (2)",
        "CREATE TABLE u(a)",
        "PRAGMA user_version = 7",
    ] {
        let err = reader.execute(sql).unwrap_err();
        assert!(matches!(err, LimboError::ReadOnly), "{sql}: {err:?}");
    }

    reader.execute("CREATE TEMP TABLE z(a)").unwrap();
    reader.execute("INSERT INTO z VALUES (1)").unwrap();

    reader.execute("BEGIN IMMEDIATE").unwrap();
    let err = reader.execute("INSERT INTO t VALUES (2)").unwrap_err();
    assert!(matches!(err, LimboError::ReadOnly), "{err:?}");
    reader.execute("COMMIT").unwrap();

    writer.execute("INSERT INTO t VALUES (2)").unwrap();
    let rows: Vec<(i64,)> = reader.exec_rows("SELECT a FROM t ORDER BY a");
    assert_eq!(rows, vec![(1,), (2,)]);
}

/// A read-only connection opens attached databases read-only. It cannot
/// write to them, and it does not create a file that does not exist.
#[test]
fn read_only_connection_attaches_databases_read_only() {
    let db = TempDatabase::builder()
        .with_opts(DatabaseOpts::new().with_attach(true))
        .build();
    let aux_path = db.path.with_extension("aux.db");
    {
        let writer = db.connect_limbo();
        writer
            .execute(format!("ATTACH '{}' AS aux", aux_path.display()))
            .unwrap();
        writer.execute("CREATE TABLE aux.t(a)").unwrap();
        writer.close().unwrap();
    }

    let reader = read_only_connection(&db);
    reader
        .execute(format!("ATTACH '{}' AS aux", aux_path.display()))
        .unwrap();
    let rows: Vec<(i64,)> = reader.exec_rows("SELECT count(*) FROM aux.t");
    assert_eq!(rows, vec![(0,)]);
    let err = reader.execute("INSERT INTO aux.t VALUES (1)").unwrap_err();
    assert!(matches!(err, LimboError::ReadOnly), "{err:?}");

    let missing = db.path.with_extension("missing.db");
    reader
        .execute(format!("ATTACH '{}' AS missing", missing.display()))
        .unwrap_err();
    assert!(!missing.exists());

    // An in-memory database has no file to create. SQLite attaches it, and
    // it is read-only like the other databases of the connection.
    for (alias, path) in [("mem", ":memory:"), ("private", "")] {
        reader
            .execute(format!("ATTACH '{path}' AS {alias}"))
            .unwrap();
        let err = reader
            .execute(format!("CREATE TABLE {alias}.t(a)"))
            .unwrap_err();
        assert!(matches!(err, LimboError::ReadOnly), "{alias}: {err:?}");
    }
}

/// A checkpoint copies WAL frames into the database file. A read-only
/// connection cannot do that, as in SQLite, whether the checkpoint comes from
/// PRAGMA wal_checkpoint or from Connection::checkpoint.
#[test]
fn read_only_connection_cannot_checkpoint() {
    let db = TempDatabase::new_empty();
    let writer = db.connect_limbo();
    writer.execute("CREATE TABLE t(a)").unwrap();
    writer.execute("INSERT INTO t VALUES (1)").unwrap();
    let reader = read_only_connection(&db);
    let size_before = std::fs::metadata(&db.path).unwrap().len();

    let err = reader
        .execute("PRAGMA wal_checkpoint(TRUNCATE)")
        .unwrap_err();
    assert!(matches!(err, LimboError::ReadOnly), "{err:?}");
    let err = reader
        .checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })
        .unwrap_err();
    assert!(matches!(err, LimboError::ReadOnly), "{err:?}");
    assert_eq!(std::fs::metadata(&db.path).unwrap().len(), size_before);

    // With no frames left to copy, the checkpoint writes nothing and runs.
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    reader.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
}

/// When a read-only connection is the last one to close, it does not
/// checkpoint, because a checkpoint writes the database file.
#[test]
fn read_only_connection_does_not_checkpoint_on_close() {
    let db = TempDatabase::new_empty();
    let writer = db.connect_limbo();
    writer.execute("CREATE TABLE t(a)").unwrap();
    writer.execute("INSERT INTO t VALUES (1)").unwrap();
    let reader = read_only_connection(&db);
    let size_before = std::fs::metadata(&db.path).unwrap().len();

    writer.close().unwrap();
    reader.close().unwrap();

    assert_eq!(std::fs::metadata(&db.path).unwrap().len(), size_before);
}

/// Schema changes that write only to the temp database work when the main
/// database is read-only, as in SQLite, and they do not change the main file.
#[test]
fn temp_schema_changes_work_on_a_read_only_main_database() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("read_only.db");
    {
        let db = TempDatabase::new_with_existent_with_flags(&path, OpenFlags::default());
        let conn = db.connect_limbo();
        conn.execute("CREATE TABLE t(a)").unwrap();
        conn.close().unwrap();
    }
    let main_file = std::fs::read(&path).unwrap();
    let db = TempDatabase::new_with_existent_with_flags(&path, OpenFlags::ReadOnly);
    let conn = db.connect_limbo();
    for sql in [
        "CREATE TEMP TABLE z(a)",
        "INSERT INTO z VALUES (1)",
        "CREATE INDEX temp.zi ON z(a)",
        "CREATE TEMP VIEW v AS SELECT a FROM z",
        "CREATE TEMP TRIGGER g AFTER INSERT ON z BEGIN SELECT 1; END",
        "CREATE TEMP TRIGGER h AFTER INSERT ON main.t BEGIN SELECT 1; END",
        "ALTER TABLE z ADD COLUMN b",
        "ALTER TABLE z RENAME TO zz",
        "ANALYZE temp",
        "PRAGMA temp.user_version = 3",
        "DROP TRIGGER g",
        "DROP VIEW v",
        "DROP TABLE zz",
    ] {
        conn.execute(sql)
            .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    }
    let err = conn.execute("CREATE TABLE u(a)").unwrap_err();
    assert!(matches!(err, LimboError::ReadOnly), "{err:?}");
    drop(conn);
    drop(db);
    assert_eq!(std::fs::read(&path).unwrap(), main_file);
}
