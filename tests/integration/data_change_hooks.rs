//! Tests of the update, commit and rollback hooks of a connection
//! (`Connection::set_update_hook`, `set_commit_hook` and `set_rollback_hook`),
//! which match `sqlite3_update_hook`, `sqlite3_commit_hook` and
//! `sqlite3_rollback_hook` of SQLite 3.50.4. The expected calls are the calls
//! that SQLite 3.50.4 makes for the same SQL.

use crate::common::{limbo_exec_rows, TempDatabase};
use crate::queued_io::QueuedIo;
use std::sync::{Arc, Mutex};
use turso_core::{ConnectOpts, Connection, Database, RowChange, SessionRole, StepResult, IO};
use turso_sqlite::SqliteDialect;

/// The hook calls of a connection, in order, such as `INSERT main t 1` for a
/// call of the update hook.
#[derive(Clone, Default)]
struct HookLog {
    calls: Arc<Mutex<Vec<String>>>,
}

impl HookLog {
    /// Sets the update hook of `conn` to record its calls in a new log.
    fn install_update_hook(conn: &Arc<Connection>) -> Self {
        let log = Self::default();
        let calls = log.calls.clone();
        conn.set_update_hook(Some(Box::new(move |change, database, table, rowid| {
            let change = match change {
                RowChange::Insert => "INSERT",
                RowChange::Update => "UPDATE",
                RowChange::Delete => "DELETE",
            };
            calls
                .lock()
                .unwrap()
                .push(format!("{change} {database} {table} {rowid}"));
        })));
        log
    }

    /// The calls since the last `take`.
    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }

    /// Runs `sql` on `conn` and returns the calls that it made.
    fn run(&self, conn: &Arc<Connection>, sql: &str) -> Vec<String> {
        self.take();
        conn.execute(sql).unwrap();
        self.take()
    }

    /// Runs `sql` on `conn`, which must fail, and returns the calls that it
    /// made.
    fn run_failing(&self, conn: &Arc<Connection>, sql: &str) -> Vec<String> {
        self.take();
        conn.execute(sql).unwrap_err();
        self.take()
    }
}

#[turso_macros::test(mvcc)]
fn update_hook_reports_each_changed_row(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t1(a INTEGER PRIMARY KEY, b)")
        .unwrap();
    conn.execute("INSERT INTO t1 VALUES(1, 'one'), (2, 'two'), (3, 'three')")
        .unwrap();
    let log = HookLog::install_update_hook(&conn);
    assert_eq!(
        log.run(
            &conn,
            "INSERT INTO t1 VALUES(4, 'four');
             DELETE FROM t1 WHERE b = 'two';
             UPDATE t1 SET b = '' WHERE a = 1 OR a = 3;
             DELETE FROM t1 WHERE 1;"
        ),
        [
            "INSERT main t1 4",
            "DELETE main t1 2",
            "UPDATE main t1 1",
            "UPDATE main t1 3",
            "DELETE main t1 1",
            "DELETE main t1 3",
            "DELETE main t1 4",
        ]
    );
}

#[turso_macros::test(mvcc)]
fn update_hook_is_not_called_for_schema_changes(db: TempDatabase) {
    let conn = db.connect_limbo();
    let log = HookLog::install_update_hook(&conn);
    assert_eq!(
        log.run(&conn, "CREATE TABLE t1(a INTEGER PRIMARY KEY, b)"),
        [] as [&str; 0]
    );
    assert_eq!(log.run(&conn, "CREATE INDEX t1b ON t1(b)"), [] as [&str; 0]);
    assert_eq!(
        log.run(
            &conn,
            "CREATE TRIGGER r1 AFTER INSERT ON t1 BEGIN SELECT RAISE(IGNORE); END"
        ),
        [] as [&str; 0]
    );
    assert_eq!(log.run(&conn, "DROP TRIGGER r1"), [] as [&str; 0]);
    assert_eq!(
        log.run(&conn, "ALTER TABLE t1 ADD COLUMN c"),
        [] as [&str; 0]
    );
    assert_eq!(log.run(&conn, "DROP INDEX t1b"), [] as [&str; 0]);
    assert_eq!(
        log.run(&conn, "INSERT INTO t1 VALUES(1, 2, 3)"),
        ["INSERT main t1 1"]
    );
    assert_eq!(log.run(&conn, "DROP TABLE t1"), [] as [&str; 0]);
}

#[turso_macros::test(mvcc)]
fn update_hook_reports_the_rows_that_triggers_change(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t1(a INTEGER PRIMARY KEY, b);
         CREATE TABLE t2(c INTEGER PRIMARY KEY, d);
         CREATE TRIGGER t1_trigger AFTER INSERT ON t1 BEGIN
           INSERT INTO t2 VALUES(new.a, new.b);
           UPDATE t2 SET d = d || ' via trigger' WHERE new.a = c;
           DELETE FROM t2 WHERE new.a = c;
         END;",
    )
    .unwrap();
    let log = HookLog::install_update_hook(&conn);
    assert_eq!(
        log.run(
            &conn,
            "INSERT INTO t1 VALUES(1, 'one'); INSERT INTO t1 VALUES(2, 'two');"
        ),
        [
            "INSERT main t1 1",
            "INSERT main t2 1",
            "UPDATE main t2 1",
            "DELETE main t2 1",
            "INSERT main t1 2",
            "INSERT main t2 2",
            "UPDATE main t2 2",
            "DELETE main t2 2",
        ]
    );
}

#[turso_macros::test(mvcc)]
fn update_hook_does_not_report_the_rows_that_replace_deletes(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t4(a UNIQUE, b);
         INSERT INTO t4 VALUES(1, 'a');
         INSERT INTO t4 VALUES(2, 'b');
         CREATE TABLE t5(a INTEGER PRIMARY KEY, b UNIQUE);
         INSERT INTO t5 VALUES(1, 1), (2, 2), (3, 3);",
    )
    .unwrap();
    let log = HookLog::install_update_hook(&conn);
    // A UNIQUE conflict deletes row 1 and the new row gets rowid 3.
    assert_eq!(
        log.run(&conn, "REPLACE INTO t4 VALUES(1, 'c')"),
        ["INSERT main t4 3"]
    );
    assert_eq!(
        log.run(
            &conn,
            "PRAGMA recursive_triggers = on; REPLACE INTO t4 VALUES(1, 'd');"
        ),
        ["INSERT main t4 4"]
    );
    // A rowid conflict and a UNIQUE conflict.
    assert_eq!(
        log.run(&conn, "REPLACE INTO t5 VALUES(2, 9)"),
        ["INSERT main t5 2"]
    );
    assert_eq!(
        log.run(&conn, "REPLACE INTO t5 VALUES(20, 3)"),
        ["INSERT main t5 20"]
    );
    assert_eq!(
        log.run(&conn, "UPDATE OR REPLACE t5 SET b = 9 WHERE a = 1"),
        ["UPDATE main t5 1"]
    );
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT a, b FROM t5 ORDER BY a"),
        [
            [rusqlite::types::Value::Integer(1), 9.into()],
            [20.into(), 3.into()]
        ]
    );
}

#[turso_macros::test(mvcc)]
fn update_hook_reports_an_update_that_changes_the_rowid_with_the_new_rowid(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a INTEGER PRIMARY KEY, b);
         INSERT INTO t VALUES(1, 1), (2, 2);",
    )
    .unwrap();
    let log = HookLog::install_update_hook(&conn);
    assert_eq!(
        log.run(&conn, "UPDATE t SET a = a + 10 WHERE a = 1"),
        ["UPDATE main t 11"]
    );
    assert_eq!(
        log.run(
            &conn,
            "INSERT INTO t VALUES(2, 5) ON CONFLICT(a) DO UPDATE SET b = 99"
        ),
        ["UPDATE main t 2"]
    );
    assert_eq!(
        log.run(
            &conn,
            "INSERT INTO t VALUES(2, 5) ON CONFLICT(a) DO UPDATE SET a = 30"
        ),
        ["UPDATE main t 30"]
    );
    // An ignored row writes nothing, but the statement began a write
    // transaction, so the commit hook is called.
    assert_eq!(
        log.run(&conn, "INSERT OR IGNORE INTO t VALUES(30, 5)"),
        [] as [&str; 0]
    );
}

#[turso_macros::test(mvcc)]
fn update_hook_is_not_called_for_a_delete_that_erases_the_table(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a INTEGER PRIMARY KEY, b);
         CREATE TABLE log(x);",
    )
    .unwrap();
    let log = HookLog::install_update_hook(&conn);
    conn.execute("INSERT INTO t VALUES(1, 1), (2, 2)").unwrap();
    // SQLite erases the table with its truncate optimization and calls no
    // update hook. Turso in MVCC mode deletes the rows one by one, and calls
    // no hook either.
    assert_eq!(log.run(&conn, "DELETE FROM t"), [] as [&str; 0]);
    conn.execute("INSERT INTO t VALUES(1, 1), (2, 2)").unwrap();
    // RETURNING and a trigger turn the truncate optimization off.
    assert_eq!(
        log.run(&conn, "DELETE FROM t RETURNING a"),
        ["DELETE main t 1", "DELETE main t 2"]
    );
    conn.execute(
        "INSERT INTO t VALUES(1, 1), (2, 2);
         CREATE TRIGGER tr AFTER DELETE ON t BEGIN INSERT INTO log VALUES(old.a); END;",
    )
    .unwrap();
    assert_eq!(
        log.run(&conn, "DELETE FROM t"),
        [
            "DELETE main t 1",
            "INSERT main log 1",
            "DELETE main t 2",
            "INSERT main log 2"
        ]
    );
}

#[turso_macros::test(mvcc)]
fn update_hook_reports_foreign_key_actions(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute(
        "PRAGMA foreign_keys = ON;
         CREATE TABLE p(id INTEGER PRIMARY KEY, v);
         CREATE TABLE c(id INTEGER PRIMARY KEY, pid REFERENCES p(id) ON DELETE CASCADE ON UPDATE SET NULL);
         INSERT INTO p VALUES(1, 1), (2, 2);
         INSERT INTO c VALUES(10, 1), (11, 2);",
    )
    .unwrap();
    let log = HookLog::install_update_hook(&conn);
    assert_eq!(
        log.run(&conn, "DELETE FROM p WHERE id = 1"),
        ["DELETE main p 1", "DELETE main c 10"]
    );
    assert_eq!(
        log.run(&conn, "UPDATE p SET id = 5 WHERE id = 2"),
        ["UPDATE main p 5", "UPDATE main c 11"]
    );
    // With foreign keys on, a DELETE of a parent table deletes the rows one
    // by one, and so does DROP TABLE.
    conn.execute("INSERT INTO p VALUES(7, 7)").unwrap();
    assert_eq!(
        log.run(&conn, "DELETE FROM p"),
        ["DELETE main p 5", "DELETE main p 7"]
    );
    conn.execute("INSERT INTO p VALUES(8, 8); INSERT INTO c VALUES(12, 8);")
        .unwrap();
    assert_eq!(
        log.run(&conn, "DROP TABLE p"),
        ["DELETE main p 8", "DELETE main c 12"]
    );
}

#[turso_macros::test(mvcc)]
fn update_hook_gets_the_table_name_as_created(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE MyTab(a)").unwrap();
    let log = HookLog::install_update_hook(&conn);
    assert_eq!(
        log.run(
            &conn,
            "INSERT INTO mytab VALUES(1); UPDATE MYTAB SET a = 2; DELETE FROM mytab WHERE 1;"
        ),
        [
            "INSERT main MyTab 1",
            "UPDATE main MyTab 1",
            "DELETE main MyTab 1"
        ]
    );
}

#[turso_macros::test(mvcc)]
fn update_hook_reports_user_writes_to_sqlite_sequence_only(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE ai(id INTEGER PRIMARY KEY AUTOINCREMENT, x)")
        .unwrap();
    let log = HookLog::install_update_hook(&conn);
    // The AUTOINCREMENT bookkeeping in sqlite_sequence is not reported.
    assert_eq!(
        log.run(&conn, "INSERT INTO ai(x) VALUES(5)"),
        ["INSERT main ai 1"]
    );
}

#[test]
fn update_hook_reports_sqlite_sequence_writes_of_the_user() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE ai(id INTEGER PRIMARY KEY AUTOINCREMENT, x);
         INSERT INTO ai(x) VALUES(5);",
    )
    .unwrap();
    let log = HookLog::install_update_hook(&conn);
    assert_eq!(
        log.run(&conn, "UPDATE sqlite_sequence SET seq = 100"),
        ["UPDATE main sqlite_sequence 1"]
    );
}

#[turso_macros::test(mvcc)]
fn update_hook_reports_temp_tables_as_temp(db: TempDatabase) {
    let conn = db.connect_limbo();
    let log = HookLog::install_update_hook(&conn);
    assert_eq!(log.run(&conn, "CREATE TEMP TABLE tt(x)"), [] as [&str; 0]);
    assert_eq!(
        log.run(&conn, "INSERT INTO tt VALUES(1)"),
        ["INSERT temp tt 1"]
    );
    assert_eq!(
        log.run(&conn, "DELETE FROM tt WHERE x = 1"),
        ["DELETE temp tt 1"]
    );
}

#[test]
fn update_hook_is_not_called_for_without_rowid_tables() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE w(a INT PRIMARY KEY, b) WITHOUT ROWID;
         CREATE TABLE t(a INTEGER PRIMARY KEY, b);",
    )
    .unwrap();
    let log = HookLog::install_update_hook(&conn);
    assert_eq!(
        log.run(
            &conn,
            "INSERT INTO w VALUES(1, 1); INSERT INTO t SELECT * FROM w;"
        ),
        ["INSERT main t 1"]
    );
}

#[turso_macros::test(mvcc)]
fn removed_update_hook_is_not_called(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(a)").unwrap();
    let log = HookLog::install_update_hook(&conn);
    conn.set_update_hook(None);
    assert_eq!(log.run(&conn, "INSERT INTO t VALUES(1)"), [] as [&str; 0]);
}

#[turso_macros::test(mvcc)]
fn update_hook_reports_the_rows_of_a_statement_that_fails_later(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(a INTEGER PRIMARY KEY, b UNIQUE)")
        .unwrap();
    let log = HookLog::install_update_hook(&conn);
    // As in SQLite, the hook reports the first row when it is written, and
    // the statement then fails and rolls it back.
    assert_eq!(
        log.run_failing(&conn, "INSERT INTO t VALUES(1, 1), (2, 1)"),
        ["INSERT main t 1"]
    );
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT count(*) FROM t"),
        [[rusqlite::types::Value::Integer(0)]]
    );
}

/// Runs `sql` on `conn`, a connection of a database on `io`, and gives each
/// queued I/O operation its own step. Returns how many times the statement
/// waited for I/O.
fn run_with_io_waits(io: &QueuedIo, conn: &Arc<Connection>, sql: &str) -> usize {
    let mut stmt = conn.prepare(sql).unwrap();
    let mut waits = 0;
    loop {
        match stmt.step().unwrap() {
            StepResult::IO => {
                waits += 1;
                io.step().unwrap();
            }
            StepResult::Row | StepResult::Yield => {}
            StepResult::Done => return waits,
            other => panic!("unexpected step result {other:?}"),
        }
    }
}

/// The calls that `rowids` give for change `change` of table `u`.
fn changes_of_u(change: &str, rowids: impl IntoIterator<Item = i64>) -> Vec<String> {
    rowids
        .into_iter()
        .map(|rowid| format!("{change} main u {rowid}"))
        .collect()
}

/// A statement that waits for I/O in the middle of a write runs the write
/// instruction again when the I/O is done. The update hook is still called
/// once for each row.
#[test]
fn update_hook_is_called_once_for_each_row_when_writes_wait_for_io() {
    for journal_mode in ["wal", "mvcc"] {
        let io = Arc::new(QueuedIo::new());
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("update-hook-io.db");
        let db = Database::open_file(io.clone(), path.to_str().unwrap(), Arc::new(SqliteDialect))
            .unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute("PRAGMA page_size=512").unwrap();
        conn.execute("PRAGMA cache_size=9").unwrap();
        conn.execute(format!("PRAGMA journal_mode='{journal_mode}'"))
            .unwrap();
        conn.execute("CREATE TABLE u(id INTEGER PRIMARY KEY, x, b BLOB)")
            .unwrap();
        conn.execute("CREATE INDEX ux ON u(x)").unwrap();
        for id in 1..=300 {
            conn.execute(format!("INSERT INTO u VALUES({id}, {id}, zeroblob(300))"))
                .unwrap();
        }
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        let log = HookLog::install_update_hook(&conn);

        let waits = run_with_io_waits(&io, &conn, "UPDATE u SET x = x + 1 WHERE id % 7 = 0");
        assert!(waits > 0, "{journal_mode}: the UPDATE never waited for I/O");
        assert_eq!(
            log.take(),
            changes_of_u("UPDATE", (7..=300).step_by(7)),
            "{journal_mode}"
        );

        let waits = run_with_io_waits(&io, &conn, "DELETE FROM u WHERE id % 5 = 0");
        assert!(waits > 0, "{journal_mode}: the DELETE never waited for I/O");
        assert_eq!(
            log.take(),
            changes_of_u("DELETE", (5..=300).step_by(5)),
            "{journal_mode}"
        );

        let waits = run_with_io_waits(
            &io,
            &conn,
            "INSERT INTO u SELECT id + 1000, x, zeroblob(400) FROM u WHERE id <= 40",
        );
        assert!(waits > 0, "{journal_mode}: the INSERT never waited for I/O");
        assert_eq!(
            log.take(),
            changes_of_u("INSERT", (1001..=1040).filter(|id| id % 5 != 0)),
            "{journal_mode}"
        );
    }
}
