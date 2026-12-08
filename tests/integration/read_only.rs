use crate::common::{ExecRows, TempDatabase};
use tempfile::TempDir;
use turso_core::{LimboError, OpenFlags};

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
