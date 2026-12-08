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
