//! Tests of the update, commit, rollback and pre-update hooks of a connection
//! (`Connection::set_update_hook`, `set_commit_hook`, `set_rollback_hook` and
//! `set_preupdate_hook`), which match `sqlite3_update_hook`,
//! `sqlite3_commit_hook`, `sqlite3_rollback_hook` and `sqlite3_preupdate_hook`
//! of SQLite 3.50.4. The expected calls are the calls that SQLite 3.50.4
//! makes for the same SQL.

use crate::common::{limbo_exec_rows, TempDatabase};
use crate::queued_io::QueuedIo;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use turso_core::mvcc::yield_points::{YieldInjector, YieldPoint};
use turso_core::{
    ConnectOpts, Connection, Database, LimboError, Numeric, PreUpdate, PreUpdateValueError,
    RowChange, SessionRole, StepResult, Value, IO,
};
use turso_sqlite::SqliteDialect;

/// The hook calls of a connection, in order: `INSERT main t 1` for a call of
/// the update hook, `COMMIT` for the commit hook and `ROLLBACK` for the
/// rollback hook.
#[derive(Clone, Default)]
struct HookLog {
    calls: Arc<Mutex<Vec<String>>>,
    /// When true, the commit hook asks to roll back.
    refuse_commit: Arc<AtomicBool>,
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

    /// Sets the pre-update hook of `conn` to record its calls in a new log.
    fn install_preupdate_hook(conn: &Arc<Connection>) -> Self {
        let log = Self::default();
        log.record_preupdate_hook_calls(conn);
        log
    }

    /// Sets the pre-update hook of `conn` to record its calls in this log, in
    /// the form of [describe_preupdate].
    fn record_preupdate_hook_calls(&self, conn: &Arc<Connection>) {
        let calls = self.calls.clone();
        conn.set_preupdate_hook(Some(Box::new(move |change| {
            calls.lock().unwrap().push(describe_preupdate(change));
        })));
    }

    /// Sets the update, commit and rollback hooks of `conn` to record their
    /// calls in a new log.
    fn install(conn: &Arc<Connection>) -> Self {
        let log = Self::install_update_hook(conn);
        let calls = log.calls.clone();
        let refuse_commit = log.refuse_commit.clone();
        conn.set_commit_hook(Some(Box::new(move || {
            calls.lock().unwrap().push("COMMIT".to_string());
            refuse_commit.load(Ordering::SeqCst)
        })));
        let calls = log.calls.clone();
        conn.set_rollback_hook(Some(Box::new(move || {
            calls.lock().unwrap().push("ROLLBACK".to_string());
        })));
        log
    }

    /// Makes the commit hook refuse (true) or accept (false) the commits.
    fn refuse_commits(&self, refuse: bool) {
        self.refuse_commit.store(refuse, Ordering::SeqCst);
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
/// waited for I/O, and the error of the statement.
fn run_with_io_waits(
    io: &QueuedIo,
    conn: &Arc<Connection>,
    sql: &str,
) -> (usize, Option<LimboError>) {
    let mut stmt = conn.prepare(sql).unwrap();
    let mut waits = 0;
    loop {
        match stmt.step() {
            Ok(StepResult::IO) => {
                waits += 1;
                io.step().unwrap();
            }
            Ok(StepResult::Row | StepResult::Yield) => {}
            Ok(StepResult::Done) => return (waits, None),
            Ok(other) => panic!("unexpected step result {other:?}"),
            Err(err) => return (waits, Some(err)),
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

/// A statement that waits for I/O in the middle of a write or of a commit
/// runs the instruction again when the I/O is done. Each hook is still
/// called once for each row and for each transaction.
#[test]
fn hooks_are_called_once_when_statements_wait_for_io() {
    for journal_mode in ["wal", "mvcc"] {
        let io = Arc::new(QueuedIo::new());
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("hooks-io.db");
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
        let log = HookLog::install(&conn);
        let committed = |mut calls: Vec<String>| {
            calls.push("COMMIT".to_string());
            calls
        };

        let (waits, err) = run_with_io_waits(&io, &conn, "UPDATE u SET x = x + 1 WHERE id % 7 = 0");
        assert!(err.is_none(), "{journal_mode}: {err:?}");
        assert!(waits > 0, "{journal_mode}: the UPDATE never waited for I/O");
        assert_eq!(
            log.take(),
            committed(changes_of_u("UPDATE", (7..=300).step_by(7))),
            "{journal_mode}"
        );

        let (waits, err) = run_with_io_waits(&io, &conn, "DELETE FROM u WHERE id % 5 = 0");
        assert!(err.is_none(), "{journal_mode}: {err:?}");
        assert!(waits > 0, "{journal_mode}: the DELETE never waited for I/O");
        assert_eq!(
            log.take(),
            committed(changes_of_u("DELETE", (5..=300).step_by(5))),
            "{journal_mode}"
        );

        let (waits, err) = run_with_io_waits(
            &io,
            &conn,
            "INSERT INTO u SELECT id + 1000, x, zeroblob(400) FROM u WHERE id <= 40",
        );
        assert!(err.is_none(), "{journal_mode}: {err:?}");
        assert!(waits > 0, "{journal_mode}: the INSERT never waited for I/O");
        assert_eq!(
            log.take(),
            committed(changes_of_u(
                "INSERT",
                (1001..=1040).filter(|id| id % 5 != 0)
            )),
            "{journal_mode}"
        );

        // An explicit transaction: the COMMIT statement waits for I/O.
        for sql in [
            "BEGIN",
            "UPDATE u SET x = 0 WHERE id BETWEEN 1 AND 3",
            "COMMIT",
        ] {
            let (_, err) = run_with_io_waits(&io, &conn, sql);
            assert!(err.is_none(), "{journal_mode}: {sql}: {err:?}");
        }
        assert_eq!(
            log.take(),
            committed(changes_of_u("UPDATE", 1..=3)),
            "{journal_mode}"
        );

        // A statement that fails after it wrote rows rolls back once.
        let (_, err) = run_with_io_waits(
            &io,
            &conn,
            "INSERT INTO u SELECT id + 2000, x, b FROM u WHERE id <= 4 UNION ALL SELECT 1, 1, 1",
        );
        assert!(err.is_some(), "{journal_mode}: the INSERT did not fail");
        let mut rolled_back = changes_of_u("INSERT", 2001..=2004);
        rolled_back.push("ROLLBACK".to_string());
        assert_eq!(log.take(), rolled_back, "{journal_mode}");
    }
}

/// Whether `conn` is in autocommit mode, as `sqlite3_get_autocommit` says.
fn in_autocommit(conn: &Arc<Connection>) -> bool {
    conn.get_auto_commit()
}

fn count_rows(conn: &Arc<Connection>, table: &str) -> i64 {
    match limbo_exec_rows(conn, &format!("SELECT count(*) FROM {table}"))[0][0] {
        rusqlite::types::Value::Integer(count) => count,
        ref other => panic!("count(*) gave {other:?}"),
    }
}

#[turso_macros::test(mvcc)]
fn commit_hook_is_called_for_each_transaction_that_writes(db: TempDatabase) {
    let conn = db.connect_limbo();
    let log = HookLog::install(&conn);
    assert_eq!(log.run(&conn, "CREATE TABLE t2(a, b)"), ["COMMIT"]);
    assert_eq!(
        log.run(
            &conn,
            "INSERT INTO t2 VALUES(1, 2);
             INSERT INTO t2 SELECT a + 1, b + 1 FROM t2;
             INSERT INTO t2 SELECT a + 2, b + 2 FROM t2;"
        ),
        [
            "INSERT main t2 1",
            "COMMIT",
            "INSERT main t2 2",
            "COMMIT",
            "INSERT main t2 3",
            "INSERT main t2 4",
            "COMMIT"
        ]
    );
    // A transaction that only reads commits without the hook.
    assert_eq!(log.run(&conn, "SELECT * FROM t2"), [] as [&str; 0]);
    assert_eq!(
        log.run(&conn, "BEGIN; SELECT * FROM t2; COMMIT;"),
        [] as [&str; 0]
    );
    assert_eq!(log.run(&conn, "BEGIN; COMMIT;"), [] as [&str; 0]);
    // A write transaction calls the hook, also when it changed no row.
    assert_eq!(log.run(&conn, "BEGIN IMMEDIATE; COMMIT;"), ["COMMIT"]);
    assert_eq!(log.run(&conn, "DELETE FROM t2 WHERE 0"), ["COMMIT"]);
    assert_eq!(
        log.run(
            &conn,
            "BEGIN; INSERT INTO t2 VALUES(9, 9); UPDATE t2 SET b = 0 WHERE a = 9; COMMIT;"
        ),
        ["INSERT main t2 5", "UPDATE main t2 5", "COMMIT"]
    );
    // The hook is not called again once it is removed.
    conn.set_commit_hook(None);
    assert_eq!(
        log.run(&conn, "INSERT INTO t2 VALUES(7, 8)"),
        ["INSERT main t2 6"]
    );
}

#[turso_macros::test(mvcc)]
fn commit_hook_can_query_the_connection_and_sees_the_new_rows(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t2(a, b); INSERT INTO t2 VALUES(1, 2);")
        .unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let weak = Arc::downgrade(&conn);
    let hook_seen = seen.clone();
    conn.set_commit_hook(Some(Box::new(move || {
        let conn = weak.upgrade().unwrap();
        let rows = limbo_exec_rows(&conn, "SELECT a, b FROM t2 ORDER BY a");
        hook_seen.lock().unwrap().push(rows.len());
        false
    })));
    conn.execute("INSERT INTO t2 VALUES(5, 6)").unwrap();
    conn.execute("BEGIN; INSERT INTO t2 VALUES(7, 8); COMMIT;")
        .unwrap();
    assert_eq!(*seen.lock().unwrap(), [2, 3]);
    assert!(in_autocommit(&conn));
    assert_eq!(count_rows(&conn, "t2"), 3);
    // The queries of the hook left no transaction behind: another
    // connection can write.
    let other = db.connect_limbo();
    other.execute("INSERT INTO t2 VALUES(9, 9)").unwrap();
    assert_eq!(count_rows(&conn, "t2"), 4);
}

#[turso_macros::test(mvcc)]
fn commit_hook_that_refuses_rolls_back_the_transaction(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t2(a, b); INSERT INTO t2 VALUES(1, 2);")
        .unwrap();
    let log = HookLog::install(&conn);
    log.refuse_commits(true);

    log.take();
    let err = conn
        .execute("INSERT INTO t2(rowid, a, b) VALUES(2, 6, 7)")
        .unwrap_err();
    assert!(
        matches!(err, LimboError::CommitHookRollback),
        "unexpected error {err:?}"
    );
    assert_eq!(err.to_string(), "constraint failed");
    assert_eq!(err.sqlite_extended_result_code(), 531);
    assert_eq!(log.take(), ["INSERT main t2 2", "COMMIT", "ROLLBACK"]);
    assert!(in_autocommit(&conn));

    // An explicit COMMIT that the hook refuses rolls back the transaction
    // and leaves autocommit mode on.
    assert_eq!(
        log.run(&conn, "BEGIN; INSERT INTO t2(rowid, a, b) VALUES(3, 8, 9);"),
        ["INSERT main t2 3"]
    );
    assert!(matches!(
        conn.execute("COMMIT").unwrap_err(),
        LimboError::CommitHookRollback
    ));
    assert_eq!(log.take(), ["COMMIT", "ROLLBACK"]);
    assert!(in_autocommit(&conn));

    // So does the RELEASE that ends a transaction, but as in SQLite,
    // autocommit mode stays off. The open transaction has no changes.
    conn.execute("SAVEPOINT s; INSERT INTO t2(rowid, a, b) VALUES(4, 10, 11);")
        .unwrap();
    assert!(matches!(
        conn.execute("RELEASE s").unwrap_err(),
        LimboError::CommitHookRollback
    ));
    assert_eq!(log.take(), ["INSERT main t2 4", "COMMIT", "ROLLBACK"]);
    assert!(!in_autocommit(&conn));
    assert_eq!(log.run(&conn, "COMMIT"), [] as [&str; 0]);
    assert!(in_autocommit(&conn));

    log.refuse_commits(false);
    assert_eq!(count_rows(&conn, "t2"), 1);
    assert_eq!(
        log.run(&conn, "INSERT INTO t2(rowid, a, b) VALUES(5, 3, 4)"),
        ["INSERT main t2 5", "COMMIT"]
    );
    assert_eq!(count_rows(&conn, "t2"), 2);
}

/// When the commit hook refuses the commit of a RELEASE, SQLite's
/// OP_Savepoint rolls back the transaction but sets autocommit off again.
/// The expected calls and states are those of SQLite 3.50.4.
#[turso_macros::test(mvcc)]
fn a_refused_commit_of_release_leaves_autocommit_off(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(a INTEGER PRIMARY KEY)")
        .unwrap();
    let log = HookLog::install(&conn);
    log.refuse_commits(true);
    let refuse_release = |rowid: i64| {
        assert_eq!(
            log.run(
                &conn,
                &format!("SAVEPOINT s1; INSERT INTO t VALUES({rowid});")
            ),
            [format!("INSERT main t {rowid}")]
        );
        assert!(matches!(
            conn.execute("RELEASE s1").unwrap_err(),
            LimboError::CommitHookRollback
        ));
        assert_eq!(log.take(), ["COMMIT", "ROLLBACK"]);
        assert!(!in_autocommit(&conn));
        assert_eq!(count_rows(&conn, "t"), 0);
    };

    refuse_release(1);
    // The transaction is open, so BEGIN fails, and ROLLBACK calls the
    // rollback hook.
    assert_eq!(
        conn.execute("BEGIN").unwrap_err().to_string(),
        "cannot start a transaction within a transaction"
    );
    assert_eq!(log.run(&conn, "ROLLBACK"), ["ROLLBACK"]);
    assert!(in_autocommit(&conn));

    // The transaction wrote nothing, so COMMIT calls no commit hook.
    refuse_release(2);
    assert_eq!(log.run(&conn, "COMMIT"), [] as [&str; 0]);
    assert!(in_autocommit(&conn));

    // A write after the refused RELEASE is part of the open transaction.
    refuse_release(3);
    log.refuse_commits(false);
    assert_eq!(
        log.run(&conn, "INSERT INTO t VALUES(4)"),
        ["INSERT main t 4"]
    );
    assert!(!in_autocommit(&conn));
    assert_eq!(log.run(&conn, "COMMIT"), ["COMMIT"]);
    assert!(in_autocommit(&conn));
    assert_eq!(count_rows(&conn, "t"), 1);
}

#[turso_macros::test(mvcc)]
fn rollback_hook_is_called_when_a_transaction_rolls_back(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(a INTEGER PRIMARY KEY, b UNIQUE)")
        .unwrap();
    let log = HookLog::install(&conn);
    // A ROLLBACK calls the hook, also for a transaction that did nothing.
    assert_eq!(log.run(&conn, "BEGIN; ROLLBACK;"), ["ROLLBACK"]);
    assert_eq!(
        log.run(&conn, "BEGIN; INSERT INTO t VALUES(1, 1); ROLLBACK;"),
        ["INSERT main t 1", "ROLLBACK"]
    );
    // ROLLBACK TO does not end the transaction and does not call the hook.
    assert_eq!(
        log.run(
            &conn,
            "SAVEPOINT s1; INSERT INTO t VALUES(10, 10); ROLLBACK TO s1; RELEASE s1;"
        ),
        ["INSERT main t 10", "COMMIT"]
    );
    assert_eq!(
        log.run(&conn, "SAVEPOINT s2; ROLLBACK TO s2; RELEASE s2;"),
        [] as [&str; 0]
    );
    assert_eq!(log.run(&conn, "SAVEPOINT s3; ROLLBACK;"), ["ROLLBACK"]);
    assert_eq!(count_rows(&conn, "t"), 0);
}

#[turso_macros::test(mvcc)]
fn rollback_hook_is_called_when_an_error_rolls_back_the_transaction(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a INTEGER PRIMARY KEY, b UNIQUE);
         INSERT INTO t VALUES(1, 1);",
    )
    .unwrap();
    let log = HookLog::install(&conn);
    // A failing write statement in autocommit mode rolls back its
    // transaction.
    assert_eq!(
        log.run_failing(&conn, "INSERT INTO t VALUES(2, 1)"),
        ["ROLLBACK"]
    );
    assert_eq!(
        log.run_failing(&conn, "INSERT INTO t VALUES(3, 3), (4, 1)"),
        ["INSERT main t 3", "ROLLBACK"]
    );
    // A failing statement that only reads ends no write transaction.
    assert_eq!(
        log.run_failing(&conn, "SELECT abs(-9223372036854775808) FROM t"),
        [] as [&str; 0]
    );
    // In an explicit transaction, an error rolls back the statement only.
    assert_eq!(
        log.run(&conn, "BEGIN; INSERT INTO t VALUES(5, 5);"),
        ["INSERT main t 5"]
    );
    assert_eq!(
        log.run_failing(&conn, "INSERT INTO t VALUES(6, 1)"),
        [] as [&str; 0]
    );
    assert!(!in_autocommit(&conn));
    // OR ROLLBACK rolls back the whole transaction.
    assert_eq!(
        log.run_failing(&conn, "INSERT OR ROLLBACK INTO t VALUES(6, 1)"),
        ["ROLLBACK"]
    );
    assert!(in_autocommit(&conn));
    // So does RAISE(ROLLBACK) in a trigger.
    conn.execute(
        "CREATE TRIGGER tr BEFORE INSERT ON t WHEN new.a = 9 BEGIN SELECT RAISE(ROLLBACK, 'nope'); END",
    )
    .unwrap();
    assert_eq!(
        log.run(&conn, "BEGIN; INSERT INTO t VALUES(7, 7);"),
        ["INSERT main t 7"]
    );
    assert_eq!(
        log.run_failing(&conn, "INSERT INTO t VALUES(9, 9)"),
        ["ROLLBACK"]
    );
    assert!(in_autocommit(&conn));
    assert_eq!(count_rows(&conn, "t"), 1);
}

#[turso_macros::test(mvcc)]
fn rollback_hook_is_called_for_a_deferred_foreign_key_violation(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute(
        "PRAGMA foreign_keys = ON;
         CREATE TABLE p(id INTEGER PRIMARY KEY);
         CREATE TABLE c(id INTEGER PRIMARY KEY, pid REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED);",
    )
    .unwrap();
    let log = HookLog::install(&conn);
    // A COMMIT that a deferred violation stops calls no hook and leaves the
    // transaction open.
    assert_eq!(
        log.run(&conn, "BEGIN; INSERT INTO c VALUES(1, 5);"),
        ["INSERT main c 1"]
    );
    assert_eq!(log.run_failing(&conn, "COMMIT"), [] as [&str; 0]);
    assert!(!in_autocommit(&conn));
    assert_eq!(
        log.run(&conn, "INSERT INTO p VALUES(5); COMMIT;"),
        ["INSERT main p 5", "COMMIT"]
    );
    // In autocommit mode, the violation rolls back the statement's
    // transaction.
    assert_eq!(
        log.run_failing(&conn, "INSERT INTO c VALUES(2, 6)"),
        ["INSERT main c 2", "ROLLBACK"]
    );
    assert_eq!(count_rows(&conn, "c"), 1);
}

#[turso_macros::test(mvcc)]
fn rollback_hook_is_called_when_close_rolls_back_a_transaction(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(a)").unwrap();
    let log = HookLog::install(&conn);
    conn.execute("BEGIN; INSERT INTO t VALUES(1);").unwrap();
    log.take();
    conn.close().unwrap();
    assert_eq!(log.take(), ["ROLLBACK"]);

    // A BEGIN with no statement is a transaction too.
    let conn = db.connect_limbo();
    let log = HookLog::install(&conn);
    conn.execute("BEGIN").unwrap();
    conn.close().unwrap();
    assert_eq!(log.take(), ["ROLLBACK"]);

    // Without a transaction, close calls no hook.
    let conn = db.connect_limbo();
    let log = HookLog::install(&conn);
    conn.execute("SELECT * FROM t").unwrap();
    conn.close().unwrap();
    assert_eq!(log.take(), [] as [&str; 0]);
    assert_eq!(count_rows(&db.connect_limbo(), "t"), 0);
}

#[turso_macros::test(mvcc)]
fn commit_and_rollback_hooks_report_temp_table_writes(db: TempDatabase) {
    let conn = db.connect_limbo();
    let log = HookLog::install(&conn);
    assert_eq!(log.run(&conn, "CREATE TEMP TABLE x(a)"), ["COMMIT"]);
    assert_eq!(
        log.run(&conn, "INSERT INTO x VALUES(1)"),
        ["INSERT temp x 1", "COMMIT"]
    );
    assert_eq!(
        log.run(&conn, "BEGIN; INSERT INTO x VALUES(2); ROLLBACK;"),
        ["INSERT temp x 2", "ROLLBACK"]
    );
}

#[test]
fn commit_hook_is_called_once_for_a_concurrent_transaction() {
    let db = TempDatabase::new_with_mvcc("commit-hook-concurrent.db");
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(a INTEGER PRIMARY KEY, b)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES(1, 1)").unwrap();
    let log = HookLog::install(&conn);
    assert_eq!(
        log.run(&conn, "BEGIN CONCURRENT; SELECT * FROM t; COMMIT;"),
        [] as [&str; 0]
    );
    assert_eq!(
        log.run(
            &conn,
            "BEGIN CONCURRENT; INSERT INTO t VALUES(2, 2); UPDATE t SET b = 5 WHERE a = 1; COMMIT;"
        ),
        ["INSERT main t 2", "UPDATE main t 1", "COMMIT"]
    );

    // A concurrent transaction that loses a write-write conflict rolls back.
    let other = db.connect_limbo();
    let other_log = HookLog::install(&other);
    conn.execute("BEGIN CONCURRENT; UPDATE t SET b = 6 WHERE a = 1;")
        .unwrap();
    other.execute("BEGIN CONCURRENT").unwrap();
    let err = other.execute("UPDATE t SET b = 7 WHERE a = 1").unwrap_err();
    assert!(
        matches!(err, LimboError::WriteWriteConflict),
        "unexpected error {err:?}"
    );
    assert_eq!(other_log.take(), ["ROLLBACK"]);
    assert!(in_autocommit(&other));
    assert_eq!(log.run(&conn, "COMMIT"), ["COMMIT"]);
}

/// The statements that a hook cannot run on its own connection, with the
/// operation that the error names.
const REFUSED_IN_HOOK: [(&str, &str); 6] = [
    (
        "INSERT INTO t VALUES(100)",
        "cannot write to the database from a hook",
    ),
    (
        "CREATE TABLE u(a)",
        "cannot write to the database from a hook",
    ),
    ("BEGIN", "cannot begin or end a transaction from a hook"),
    ("COMMIT", "cannot begin or end a transaction from a hook"),
    ("ROLLBACK", "cannot begin or end a transaction from a hook"),
    ("SAVEPOINT s", "cannot use a savepoint from a hook"),
];

/// Runs the statements of [REFUSED_IN_HOOK] and close on `conn`, from a
/// hook, and records the errors.
fn try_to_change_the_connection(conn: &Arc<Connection>, errors: &Mutex<Vec<String>>) {
    let mut errors = errors.lock().unwrap();
    for (sql, _) in REFUSED_IN_HOOK {
        match conn.execute(sql) {
            Ok(()) => errors.push(format!("{sql}: no error")),
            Err(err) => errors.push(err.to_string()),
        }
    }
    match conn.close() {
        Ok(()) => errors.push("close: no error".to_string()),
        Err(err) => errors.push(err.to_string()),
    }
}

fn expected_refusals() -> Vec<String> {
    REFUSED_IN_HOOK
        .iter()
        .map(|(_, refused)| refused.to_string())
        .chain(std::iter::once(
            "cannot close the connection from a hook".to_string(),
        ))
        .map(|refused| format!("{refused} - SQL statements in progress"))
        .collect()
}

#[turso_macros::test(mvcc)]
fn a_hook_cannot_write_or_change_the_transaction_of_its_connection(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(a)").unwrap();
    let errors = Arc::new(Mutex::new(Vec::new()));

    let weak = Arc::downgrade(&conn);
    let hook_errors = errors.clone();
    conn.set_update_hook(Some(Box::new(move |_, _, _, _| {
        try_to_change_the_connection(&weak.upgrade().unwrap(), &hook_errors);
    })));
    conn.execute("INSERT INTO t VALUES(1)").unwrap();
    assert_eq!(
        std::mem::take(&mut *errors.lock().unwrap()),
        expected_refusals()
    );
    conn.set_update_hook(None);

    let weak = Arc::downgrade(&conn);
    let hook_errors = errors.clone();
    conn.set_commit_hook(Some(Box::new(move || {
        try_to_change_the_connection(&weak.upgrade().unwrap(), &hook_errors);
        false
    })));
    conn.execute("INSERT INTO t VALUES(2)").unwrap();
    assert_eq!(
        std::mem::take(&mut *errors.lock().unwrap()),
        expected_refusals()
    );
    conn.execute("BEGIN; INSERT INTO t VALUES(3); COMMIT;")
        .unwrap();
    assert_eq!(
        std::mem::take(&mut *errors.lock().unwrap()),
        expected_refusals()
    );
    conn.set_commit_hook(None);

    let weak = Arc::downgrade(&conn);
    let hook_errors = errors.clone();
    conn.set_rollback_hook(Some(Box::new(move || {
        try_to_change_the_connection(&weak.upgrade().unwrap(), &hook_errors);
    })));
    conn.execute("BEGIN; INSERT INTO t VALUES(4); ROLLBACK;")
        .unwrap();
    assert_eq!(
        std::mem::take(&mut *errors.lock().unwrap()),
        expected_refusals()
    );
    conn.set_rollback_hook(None);

    let weak = Arc::downgrade(&conn);
    let hook_errors = errors.clone();
    conn.set_preupdate_hook(Some(Box::new(move |_| {
        try_to_change_the_connection(&weak.upgrade().unwrap(), &hook_errors);
    })));
    conn.execute("INSERT INTO t VALUES(4)").unwrap();
    assert_eq!(
        std::mem::take(&mut *errors.lock().unwrap()),
        expected_refusals()
    );
    conn.set_preupdate_hook(None);

    // The statements that called the hooks were not disturbed.
    assert!(in_autocommit(&conn));
    assert_eq!(count_rows(&conn, "t"), 4);
    let other = db.connect_limbo();
    other.execute("INSERT INTO t VALUES(5)").unwrap();
    assert_eq!(count_rows(&conn, "t"), 5);
}

#[turso_macros::test(mvcc)]
fn a_query_of_the_rollback_hook_leaves_no_transaction_behind(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a INTEGER PRIMARY KEY, b UNIQUE);
         INSERT INTO t VALUES(1, 1);",
    )
    .unwrap();
    let counts = Arc::new(Mutex::new(Vec::new()));
    let weak = Arc::downgrade(&conn);
    let hook_counts = counts.clone();
    conn.set_rollback_hook(Some(Box::new(move || {
        let conn = weak.upgrade().unwrap();
        hook_counts.lock().unwrap().push(count_rows(&conn, "t"));
    })));
    // An autocommit statement that fails, and an explicit transaction.
    conn.execute("INSERT INTO t VALUES(2, 2), (3, 1)")
        .unwrap_err();
    conn.execute("BEGIN; INSERT INTO t VALUES(4, 4); ROLLBACK;")
        .unwrap();
    assert_eq!(*counts.lock().unwrap(), [1, 1]);
    // The query of the hook kept no snapshot: this connection sees the row
    // that another connection commits.
    let other = db.connect_limbo();
    other.execute("INSERT INTO t VALUES(5, 5)").unwrap();
    assert_eq!(count_rows(&conn, "t"), 2);
    conn.execute("INSERT INTO t VALUES(6, 6)").unwrap();
    assert_eq!(count_rows(&other, "t"), 3);
}

/// Yields the first time a state machine reaches each injection point, and
/// lets it go on when it comes back to the point after the yield. Every
/// point that the statements reach thus yields once for each visit.
#[derive(Debug, Default)]
struct YieldAtEveryPoint {
    waiting: Mutex<HashSet<(u64, YieldPoint)>>,
    yields: AtomicUsize,
}

impl YieldInjector for YieldAtEveryPoint {
    fn should_yield(&self, instance_id: u64, _selection_key: u64, point: YieldPoint) -> bool {
        let mut waiting = self.waiting.lock().unwrap();
        if waiting.remove(&(instance_id, point)) {
            return false;
        }
        waiting.insert((instance_id, point));
        self.yields.fetch_add(1, Ordering::SeqCst);
        true
    }
}

/// Runs `sql` on `conn` and steps the statement again after each yield.
fn run_through_yields(conn: &Arc<Connection>, sql: &str) -> Result<(), LimboError> {
    let mut stmt = conn.prepare(sql)?;
    loop {
        match stmt.step()? {
            StepResult::IO => stmt._io().step()?,
            StepResult::Row | StepResult::Yield => {}
            StepResult::Done => return Ok(()),
            other => panic!("unexpected step result {other:?}"),
        }
    }
}

/// The injected yields of the MVCC cursors and commit state machines, and of
/// the B-tree writes of overflow rows, make the write and commit
/// instructions run again. Each hook is still called once.
#[turso_macros::test(mvcc)]
fn hooks_are_called_once_when_state_machines_yield(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a INTEGER PRIMARY KEY, b);
         CREATE TABLE log(x);
         CREATE TRIGGER tr AFTER UPDATE ON t BEGIN INSERT INTO log VALUES(new.a); END;
         INSERT INTO t VALUES(1, 1), (2, 2), (3, 3);",
    )
    .unwrap();
    let log = HookLog::install(&conn);
    let injector = Arc::new(YieldAtEveryPoint::default());
    conn.set_yield_injector(Some(injector.clone()));
    let statements = [
        "INSERT INTO t VALUES(4, zeroblob(6000))",
        "UPDATE t SET b = zeroblob(7000) WHERE a <= 2",
        "DELETE FROM t WHERE a = 3",
        "BEGIN",
        "INSERT INTO t VALUES(5, 5)",
        "UPDATE t SET b = 0 WHERE a = 5",
        "COMMIT",
        "BEGIN",
        "DELETE FROM t WHERE a = 1",
        "ROLLBACK",
    ];
    for sql in statements {
        run_through_yields(&conn, sql).unwrap();
    }
    let failed = run_through_yields(&conn, "INSERT INTO t VALUES(6, 6), (4, 4)");
    conn.set_yield_injector(None);
    assert!(failed.is_err());
    assert!(injector.yields.load(Ordering::SeqCst) > 0);
    assert_eq!(
        log.take(),
        [
            "INSERT main t 4",
            "COMMIT",
            "UPDATE main t 1",
            "INSERT main log 1",
            "UPDATE main t 2",
            "INSERT main log 2",
            "COMMIT",
            "DELETE main t 3",
            "COMMIT",
            "INSERT main t 5",
            "UPDATE main t 5",
            "INSERT main log 3",
            "COMMIT",
            "DELETE main t 1",
            "ROLLBACK",
            "INSERT main t 6",
            "ROLLBACK",
        ]
    );
}

#[test]
fn hooks_report_the_writes_to_an_attached_database() {
    for mvcc in [false, true] {
        let db = TempDatabase::builder()
            .with_opts(turso_core::DatabaseOpts::new().with_attach(true))
            .with_mvcc(mvcc)
            .build();
        let dir = tempfile::TempDir::new().unwrap();
        let aux_path = dir.path().join("aux.db");
        let conn = db.connect_limbo();
        conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))
            .unwrap();
        conn.execute("CREATE TABLE main.p(a INTEGER PRIMARY KEY)")
            .unwrap();
        let log = HookLog::install(&conn);
        assert_eq!(
            log.run(&conn, "CREATE TABLE aux.x(a INTEGER PRIMARY KEY, b UNIQUE)"),
            ["COMMIT"],
            "mvcc={mvcc}"
        );
        assert_eq!(
            log.run(
                &conn,
                "INSERT INTO aux.x VALUES(7, 7); INSERT INTO x VALUES(8, 8);"
            ),
            ["INSERT aux x 7", "COMMIT", "INSERT aux x 8", "COMMIT"],
            "mvcc={mvcc}"
        );
        assert_eq!(
            log.run(
                &conn,
                "BEGIN; INSERT INTO x VALUES(9, 9); INSERT INTO p VALUES(100); COMMIT;"
            ),
            ["INSERT aux x 9", "INSERT main p 100", "COMMIT"],
            "mvcc={mvcc}"
        );
        assert_eq!(
            log.run(
                &conn,
                "UPDATE x SET b = 0 WHERE a = 7; DELETE FROM x WHERE a = 8;"
            ),
            ["UPDATE aux x 7", "COMMIT", "DELETE aux x 8", "COMMIT"],
            "mvcc={mvcc}"
        );
        // A statement that writes only to the attached database and fails
        // rolls back.
        assert_eq!(
            log.run_failing(&conn, "INSERT INTO x VALUES(10, 10), (11, 9)"),
            ["INSERT aux x 10", "ROLLBACK"],
            "mvcc={mvcc}"
        );
        assert_eq!(count_rows(&conn, "aux.x"), 2, "mvcc={mvcc}");
    }
}

#[test]
fn analyze_and_vacuum_call_no_update_hook() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t1(a, b);
         CREATE INDEX idx1 ON t1(a);
         INSERT INTO t1 VALUES(1, 2), (3, 4);",
    )
    .unwrap();
    let log = HookLog::install(&conn);
    // ANALYZE writes sqlite_stat1 for itself: the transaction writes, but
    // no row change is reported.
    assert_eq!(log.run(&conn, "ANALYZE"), ["COMMIT"]);
    // As in SQLite, VACUUM rebuilds the database without the hooks.
    assert_eq!(log.run(&conn, "VACUUM"), [] as [&str; 0]);
    // A write of the user to sqlite_stat1 is reported.
    assert_eq!(
        log.run(&conn, "INSERT INTO sqlite_stat1 VALUES('t1', 'x', '1')"),
        ["INSERT main sqlite_stat1 2", "COMMIT"]
    );
}

/// A call of the pre-update hook in the form
/// `UPDATE main t 1 2 depth=0 old: i:1 t:'x' new: i:2 t:'x'`: the change, the
/// database, the table, the rowids before and after the change, the trigger
/// depth, and the columns of the old row and of the new row. A column shows
/// its type (`i` integer, `r` real, `t` text, `b` blob, `n` NULL) and its
/// value, or `-` when it has no value (a virtual generated column).
fn describe_preupdate(change: &PreUpdate<'_>) -> String {
    let name = match change.change() {
        RowChange::Insert => "INSERT",
        RowChange::Update => "UPDATE",
        RowChange::Delete => "DELETE",
    };
    let mut call = format!(
        "{name} {} {} {} {} depth={}",
        change.database(),
        change.table(),
        change.old_rowid(),
        change.new_rowid(),
        change.depth()
    );
    if change.change() != RowChange::Insert {
        call.push_str(" old:");
        for column in 0..change.column_count() {
            call.push(' ');
            call.push_str(&describe_column(change.old_value(column)));
        }
    }
    if change.change() != RowChange::Delete {
        call.push_str(" new:");
        for column in 0..change.column_count() {
            call.push(' ');
            call.push_str(&describe_column(change.new_value(column)));
        }
    }
    call
}

/// A column of [describe_preupdate]. A blob of more than 8 bytes shows only
/// its length.
fn describe_column(value: Result<&Value, PreUpdateValueError>) -> String {
    match value {
        Ok(Value::Null) => "n".to_string(),
        Ok(Value::Numeric(Numeric::Integer(integer))) => format!("i:{integer}"),
        Ok(Value::Numeric(Numeric::Float(float))) => format!("r:{:?}", f64::from(*float)),
        Ok(Value::Text(text)) => format!("t:'{}'", text.as_str()),
        Ok(Value::Blob(blob)) if blob.len() > 8 => format!("b:{} bytes", blob.len()),
        Ok(Value::Blob(blob)) => {
            let hex: String = blob.iter().map(|byte| format!("{byte:02x}")).collect();
            format!("b:x'{hex}'")
        }
        Err(PreUpdateValueError::NoColumn) => "-".to_string(),
        Err(PreUpdateValueError::NoRow) => "no row".to_string(),
    }
}

#[turso_macros::test(mvcc)]
fn preupdate_hook_reports_the_rows_before_and_after_each_change(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(a INTEGER PRIMARY KEY, b REAL, c, d INT, e TEXT)")
        .unwrap();
    let log = HookLog::install_preupdate_hook(&conn);
    // The new row of an INSERT has the types that SQLite's record stores: a
    // whole number in a REAL column is an integer when it fits in 6 bytes.
    assert_eq!(
        log.run(&conn, "INSERT INTO t VALUES(1, 2, 'x', 3.0, 4)"),
        ["INSERT main t 1 1 depth=0 new: i:1 i:2 t:'x' i:3 t:'4'"]
    );
    assert_eq!(
        log.run(&conn, "INSERT INTO t VALUES(2, 2.5, x'0102', '8', NULL)"),
        ["INSERT main t 2 2 depth=0 new: i:2 r:2.5 b:x'0102' i:8 n"]
    );
    assert_eq!(
        log.run(
            &conn,
            "INSERT INTO t VALUES(3, 140737488355328, NULL, 1, 1)"
        ),
        ["INSERT main t 3 3 depth=0 new: i:3 r:140737488355328.0 n i:1 t:'1'"]
    );
    // The old row, and the new row of an UPDATE, have a REAL for each number
    // in a REAL column.
    assert_eq!(
        log.run(&conn, "UPDATE t SET c = 'u' WHERE a = 1"),
        ["UPDATE main t 1 1 depth=0 old: i:1 r:2.0 t:'x' i:3 t:'4' new: i:1 r:2.0 t:'u' i:3 t:'4'"]
    );
    assert_eq!(
        log.run(&conn, "UPDATE t SET b = b + 1 WHERE a = 2"),
        [
            "UPDATE main t 2 2 depth=0 old: i:2 r:2.5 b:x'0102' i:8 n new: i:2 r:3.5 b:x'0102' i:8 n"
        ]
    );
    assert_eq!(
        log.run(&conn, "DELETE FROM t WHERE a = 3"),
        ["DELETE main t 3 3 depth=0 old: i:3 r:140737488355328.0 n i:1 t:'1'"]
    );
    assert_eq!(
        log.run(&conn, "INSERT INTO t SELECT a + 10, b, c, d, e FROM t"),
        [
            "INSERT main t 11 11 depth=0 new: i:11 i:2 t:'u' i:3 t:'4'",
            "INSERT main t 12 12 depth=0 new: i:12 r:3.5 b:x'0102' i:8 n",
        ]
    );
}

#[turso_macros::test(mvcc)]
fn preupdate_hook_gives_the_errors_of_sqlite_for_missing_values(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(a, b)").unwrap();
    let errors = Arc::new(Mutex::new(Vec::new()));
    let hook_errors = errors.clone();
    conn.set_preupdate_hook(Some(Box::new(move |change| {
        let count = change.column_count();
        hook_errors.lock().unwrap().push([
            change.old_value(0).err(),
            change.new_value(0).err(),
            change.old_value(count).err(),
            change.new_value(count).err(),
        ]);
    })));
    conn.execute("INSERT INTO t VALUES(1, 2); UPDATE t SET b = 3; DELETE FROM t;")
        .unwrap();
    use PreUpdateValueError::{NoColumn, NoRow};
    // As in SQLite, a change without the row is an error before the column
    // is checked.
    assert_eq!(
        *errors.lock().unwrap(),
        [
            [Some(NoRow), None, Some(NoRow), Some(NoColumn)],
            [None, None, Some(NoColumn), Some(NoColumn)],
            [None, Some(NoRow), Some(NoColumn), Some(NoRow)],
        ]
    );
}

#[turso_macros::test(mvcc)]
fn preupdate_hook_reports_both_rowids_of_an_update_that_changes_the_rowid(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a INTEGER PRIMARY KEY, b);
         CREATE TABLE r(x);
         INSERT INTO t VALUES(1, 'x');
         INSERT INTO r VALUES('y');",
    )
    .unwrap();
    let log = HookLog::install_preupdate_hook(&conn);
    assert_eq!(
        log.run(&conn, "UPDATE t SET a = 5"),
        ["UPDATE main t 1 5 depth=0 old: i:1 t:'x' new: i:5 t:'x'"]
    );
    assert_eq!(
        log.run(&conn, "UPDATE r SET rowid = 7"),
        ["UPDATE main r 1 7 depth=0 old: t:'y' new: t:'y'"]
    );
}

#[turso_macros::test(mvcc)]
fn preupdate_hook_reports_the_rows_that_replace_deletes(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a INTEGER PRIMARY KEY, b UNIQUE, c);
         INSERT INTO t VALUES(1, 'x', 1), (2, 'y', 2), (3, 'z', 3);",
    )
    .unwrap();
    let log = HookLog::install_preupdate_hook(&conn);
    // Unlike the update hook, the pre-update hook reports the rows that a
    // conflict deletes: a rowid conflict, then a UNIQUE conflict.
    assert_eq!(
        log.run(&conn, "REPLACE INTO t VALUES(1, 'w', 4)"),
        [
            "DELETE main t 1 1 depth=0 old: i:1 t:'x' i:1",
            "INSERT main t 1 1 depth=0 new: i:1 t:'w' i:4",
        ]
    );
    assert_eq!(
        log.run(&conn, "REPLACE INTO t VALUES(5, 'y', 5)"),
        [
            "DELETE main t 2 2 depth=0 old: i:2 t:'y' i:2",
            "INSERT main t 5 5 depth=0 new: i:5 t:'y' i:5",
        ]
    );
    assert_eq!(
        log.run(&conn, "UPDATE OR REPLACE t SET b = 'z' WHERE a = 5"),
        [
            "DELETE main t 3 3 depth=0 old: i:3 t:'z' i:3",
            "UPDATE main t 5 5 depth=0 old: i:5 t:'y' i:5 new: i:5 t:'z' i:5",
        ]
    );
    assert_eq!(
        log.run(
            &conn,
            "INSERT INTO t VALUES(1, 'v', 0) ON CONFLICT(a) DO UPDATE SET c = excluded.c + 10"
        ),
        ["UPDATE main t 1 1 depth=0 old: i:1 t:'w' i:4 new: i:1 t:'w' i:10"]
    );
    assert_eq!(
        log.run(&conn, "INSERT OR IGNORE INTO t VALUES(1, 'q', 0)"),
        [] as [&str; 0]
    );
}

#[turso_macros::test(mvcc)]
fn preupdate_hook_makes_a_delete_of_all_rows_delete_each_row(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a INTEGER PRIMARY KEY, b);
         INSERT INTO t VALUES(1, 'x'), (2, 'y');",
    )
    .unwrap();
    let log = HookLog::install_update_hook(&conn);
    log.record_preupdate_hook_calls(&conn);
    // As in SQLite, a DELETE without WHERE does not erase the table at once
    // when a pre-update hook is set, so both hooks see each row.
    assert_eq!(
        log.run(&conn, "DELETE FROM t"),
        [
            "DELETE main t 1 1 depth=0 old: i:1 t:'x'",
            "DELETE main t 1",
            "DELETE main t 2 2 depth=0 old: i:2 t:'y'",
            "DELETE main t 2",
        ]
    );
    conn.set_preupdate_hook(None);
    assert_eq!(
        log.run(&conn, "INSERT INTO t VALUES(1, 'x'), (2, 'y')"),
        ["INSERT main t 1", "INSERT main t 2"]
    );
    assert_eq!(log.run(&conn, "DELETE FROM t"), [] as [&str; 0]);
}

#[turso_macros::test(mvcc)]
fn preupdate_hook_reports_the_depth_of_triggers_and_foreign_key_actions(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute(
        "PRAGMA foreign_keys = ON;
         CREATE TABLE p(id INTEGER PRIMARY KEY);
         CREATE TABLE c(id INTEGER PRIMARY KEY, pid REFERENCES p(id) ON DELETE CASCADE);
         CREATE TABLE log(x);
         CREATE TABLE log2(y);
         CREATE TRIGGER tr AFTER DELETE ON c BEGIN INSERT INTO log VALUES(old.id); END;
         CREATE TRIGGER tr2 AFTER INSERT ON log BEGIN INSERT INTO log2 VALUES(new.x); END;
         INSERT INTO p VALUES(1);
         INSERT INTO c VALUES(10, 1);",
    )
    .unwrap();
    let log = HookLog::install_preupdate_hook(&conn);
    // A foreign key action runs as a trigger, one level below its statement.
    assert_eq!(
        log.run(&conn, "DELETE FROM p"),
        [
            "DELETE main p 1 1 depth=0 old: i:1",
            "DELETE main c 10 10 depth=1 old: i:10 i:1",
            "INSERT main log 1 1 depth=2 new: i:10",
            "INSERT main log2 1 1 depth=3 new: i:10",
        ]
    );
}

#[turso_macros::test(mvcc)]
fn preupdate_hook_gives_the_default_values_of_columns_added_later(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a INTEGER PRIMARY KEY);
         INSERT INTO t VALUES(1);
         ALTER TABLE t ADD COLUMN b REAL DEFAULT 5;
         ALTER TABLE t ADD COLUMN c INT DEFAULT -2.0;
         ALTER TABLE t ADD COLUMN d TEXT DEFAULT 7;
         ALTER TABLE t ADD COLUMN e DEFAULT 2.0;
         ALTER TABLE t ADD COLUMN f;",
    )
    .unwrap();
    let log = HookLog::install_preupdate_hook(&conn);
    // The old row is older than the new columns. As in SQLite, it gets the
    // default values with the affinity of each column, but the integer
    // default of the REAL column does not become a REAL.
    assert_eq!(
        log.run(&conn, "UPDATE t SET f = 'f'"),
        [
            "UPDATE main t 1 1 depth=0 old: i:1 i:5 i:-2 t:'7' r:2.0 n new: i:1 r:5.0 i:-2 t:'7' r:2.0 t:'f'"
        ]
    );
    assert_eq!(
        log.run(&conn, "DELETE FROM t"),
        ["DELETE main t 1 1 depth=0 old: i:1 r:5.0 i:-2 t:'7' r:2.0 t:'f'"]
    );
}

#[turso_macros::test(mvcc)]
fn preupdate_hook_reports_analyze_but_not_schema_changes(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a INTEGER PRIMARY KEY, b);
         CREATE INDEX tb ON t(b);
         INSERT INTO t VALUES(1, 'x'), (2, 'y');",
    )
    .unwrap();
    let log = HookLog::install_update_hook(&conn);
    log.record_preupdate_hook_calls(&conn);
    // Unlike the update hook, the pre-update hook reports the rows of
    // sqlite_stat1 that ANALYZE writes.
    assert_eq!(
        log.run(&conn, "ANALYZE"),
        ["INSERT main sqlite_stat1 1 1 depth=0 new: t:'t' t:'tb' t:'2 1'"]
    );
    // MVCC does not give a new row the rowid of a row that the transaction
    // deleted.
    let new_rowid = if db.enable_mvcc { 2 } else { 1 };
    assert_eq!(
        log.run(&conn, "ANALYZE t"),
        [
            "DELETE main sqlite_stat1 1 1 depth=0 old: t:'t' t:'tb' t:'2 1'".to_string(),
            format!(
                "INSERT main sqlite_stat1 {new_rowid} {new_rowid} depth=0 new: t:'t' t:'tb' t:'2 1'"
            ),
        ]
    );
    // A change of the schema table calls no hook.
    for sql in [
        "CREATE TABLE u(x)",
        "ALTER TABLE u ADD COLUMN y",
        "ALTER TABLE u RENAME TO v",
        "CREATE TRIGGER tr AFTER INSERT ON v BEGIN SELECT 1; END",
        "DROP TRIGGER tr",
        "DROP TABLE v",
    ] {
        assert_eq!(log.run(&conn, sql), [] as [&str; 0], "{sql}");
    }
}

#[turso_macros::test(mvcc)]
fn preupdate_hook_gives_no_value_for_a_virtual_column(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a INTEGER PRIMARY KEY, b, c AS (b * 2) VIRTUAL, d AS (b + 1) STORED, e)",
    )
    .unwrap();
    let log = HookLog::install_preupdate_hook(&conn);
    assert_eq!(
        log.run(&conn, "INSERT INTO t(a, b, e) VALUES(1, 10, 'e')"),
        ["INSERT main t 1 1 depth=0 new: i:1 i:10 - i:11 t:'e'"]
    );
    assert_eq!(
        log.run(&conn, "UPDATE t SET b = 20"),
        ["UPDATE main t 1 1 depth=0 old: i:1 i:10 - i:11 t:'e' new: i:1 i:20 - i:21 t:'e'"]
    );
    assert_eq!(
        log.run(&conn, "DELETE FROM t WHERE a = 1"),
        ["DELETE main t 1 1 depth=0 old: i:1 i:20 - i:21 t:'e'"]
    );
}

#[test]
fn preupdate_hook_reports_without_rowid_tables_with_rowid_zero() {
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE w(k TEXT PRIMARY KEY, v) WITHOUT ROWID")
        .unwrap();
    let log = HookLog::install_preupdate_hook(&conn);
    assert_eq!(
        log.run(&conn, "INSERT INTO w VALUES('one', 1)"),
        ["INSERT main w 0 0 depth=0 new: t:'one' i:1"]
    );
}

#[test]
fn preupdate_hook_reports_temp_tables_and_attached_databases() {
    for mvcc in [false, true] {
        let db = TempDatabase::builder()
            .with_opts(turso_core::DatabaseOpts::new().with_attach(true))
            .with_mvcc(mvcc)
            .build();
        let dir = tempfile::TempDir::new().unwrap();
        let aux_path = dir.path().join("aux.db");
        let conn = db.connect_limbo();
        conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))
            .unwrap();
        conn.execute(
            "CREATE TABLE aux.x(a INTEGER PRIMARY KEY, b);
             CREATE TEMP TABLE tt(a INTEGER PRIMARY KEY, b);",
        )
        .unwrap();
        let log = HookLog::install_preupdate_hook(&conn);
        assert_eq!(
            log.run(
                &conn,
                "INSERT INTO x VALUES(1, 'x');
                 UPDATE x SET b = 'y';
                 DELETE FROM x WHERE a = 1;
                 INSERT INTO tt VALUES(1, 'x');
                 UPDATE tt SET b = 'y';
                 DELETE FROM tt WHERE a = 1;"
            ),
            [
                "INSERT aux x 1 1 depth=0 new: i:1 t:'x'",
                "UPDATE aux x 1 1 depth=0 old: i:1 t:'x' new: i:1 t:'y'",
                "DELETE aux x 1 1 depth=0 old: i:1 t:'y'",
                "INSERT temp tt 1 1 depth=0 new: i:1 t:'x'",
                "UPDATE temp tt 1 1 depth=0 old: i:1 t:'x' new: i:1 t:'y'",
                "DELETE temp tt 1 1 depth=0 old: i:1 t:'y'",
            ],
            "mvcc={mvcc}"
        );
    }
}

#[turso_macros::test(mvcc)]
fn setting_the_preupdate_hook_prepares_the_statements_again(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a INTEGER PRIMARY KEY, b);
         INSERT INTO t VALUES(1, 'x');",
    )
    .unwrap();
    let mut insert = conn.prepare("INSERT INTO t(b) VALUES('y')").unwrap();
    let mut delete_all = conn.prepare("DELETE FROM t").unwrap();
    insert.run_ignore_rows().unwrap();
    insert.reset().unwrap();
    let log = HookLog::install_preupdate_hook(&conn);
    insert.run_ignore_rows().unwrap();
    insert.reset().unwrap();
    assert_eq!(log.take(), ["INSERT main t 3 3 depth=0 new: i:3 t:'y'"]);
    // Unlike SQLite, where a DELETE without WHERE that was prepared before
    // the hook erases the table at once, the statement prepares again and
    // reports each row.
    delete_all.run_ignore_rows().unwrap();
    delete_all.reset().unwrap();
    assert_eq!(
        log.take(),
        [
            "DELETE main t 1 1 depth=0 old: i:1 t:'x'",
            "DELETE main t 2 2 depth=0 old: i:2 t:'y'",
            "DELETE main t 3 3 depth=0 old: i:3 t:'y'",
        ]
    );
    // A new hook in place of the old one gets the calls of the statements.
    let new_log = HookLog::install_preupdate_hook(&conn);
    insert.run_ignore_rows().unwrap();
    insert.reset().unwrap();
    // MVCC does not give a new row the rowid of a deleted row.
    let rowid = if db.enable_mvcc { 4 } else { 1 };
    assert_eq!(log.take(), [] as [&str; 0]);
    assert_eq!(
        new_log.take(),
        [format!(
            "INSERT main t {rowid} {rowid} depth=0 new: i:{rowid} t:'y'"
        )]
    );
    conn.set_preupdate_hook(None);
    insert.run_ignore_rows().unwrap();
    assert_eq!(new_log.take(), [] as [&str; 0]);
}

/// A statement that waits for I/O in the middle of the read of an old row
/// runs the instruction that calls the pre-update hook again. The hook is
/// still called once for each row, with the complete old row.
#[test]
fn preupdate_hook_is_called_once_when_statements_wait_for_io() {
    for journal_mode in ["wal", "mvcc"] {
        let io = Arc::new(QueuedIo::new());
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("preupdate-io.db");
        let db = Database::open_file(io.clone(), path.to_str().unwrap(), Arc::new(SqliteDialect))
            .unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute("PRAGMA page_size=512").unwrap();
        conn.execute("PRAGMA cache_size=9").unwrap();
        conn.execute(format!("PRAGMA journal_mode='{journal_mode}'"))
            .unwrap();
        // The blobs do not fit in a page, so a read of a row also reads
        // overflow pages, which the small cache does not keep.
        conn.execute("CREATE TABLE u(id INTEGER PRIMARY KEY, x, b BLOB)")
            .unwrap();
        for id in 1..=200 {
            conn.execute(format!("INSERT INTO u VALUES({id}, {id}, zeroblob(1000))"))
                .unwrap();
        }
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        let log = HookLog::install_preupdate_hook(&conn);

        let (waits, err) = run_with_io_waits(&io, &conn, "UPDATE u SET x = -x WHERE id % 7 = 0");
        assert!(err.is_none(), "{journal_mode}: {err:?}");
        assert!(waits > 0, "{journal_mode}: the UPDATE never waited for I/O");
        let expected: Vec<String> = (7..=200)
            .step_by(7)
            .map(|id| {
                format!(
                    "UPDATE main u {id} {id} depth=0 old: i:{id} i:{id} b:1000 bytes new: i:{id} i:-{id} b:1000 bytes"
                )
            })
            .collect();
        assert_eq!(log.take(), expected, "{journal_mode}");

        // The DELETE reads no column, so the pre-update hook is the first to
        // read the overflow pages of the rows.
        let (waits, err) =
            run_with_io_waits(&io, &conn, "DELETE FROM u WHERE id BETWEEN 100 AND 130");
        assert!(err.is_none(), "{journal_mode}: {err:?}");
        assert!(waits > 0, "{journal_mode}: the DELETE never waited for I/O");
        let expected: Vec<String> = (100..=130)
            .map(|id| {
                let x = if id % 7 == 0 { -id } else { id };
                format!("DELETE main u {id} {id} depth=0 old: i:{id} i:{x} b:1000 bytes")
            })
            .collect();
        assert_eq!(log.take(), expected, "{journal_mode}");

        let (waits, err) = run_with_io_waits(&io, &conn, "DELETE FROM u WHERE id % 5 = 0");
        assert!(err.is_none(), "{journal_mode}: {err:?}");
        assert!(waits > 0, "{journal_mode}: the DELETE never waited for I/O");
        let expected: Vec<String> = (5..=200)
            .step_by(5)
            .filter(|id| !(100..=130).contains(id))
            .map(|id| {
                let x = if id % 7 == 0 { -id } else { id };
                format!("DELETE main u {id} {id} depth=0 old: i:{id} i:{x} b:1000 bytes")
            })
            .collect();
        assert_eq!(log.take(), expected, "{journal_mode}");
    }
}

/// The injected yields of the MVCC cursors and commit state machines, and of
/// the B-tree writes of overflow rows, make the instructions run again. The
/// pre-update hook is still called once for each row.
#[turso_macros::test(mvcc)]
fn preupdate_hook_is_called_once_when_state_machines_yield(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(a INTEGER PRIMARY KEY, b);
         CREATE TABLE log(x);
         CREATE TRIGGER tr AFTER UPDATE ON t BEGIN INSERT INTO log VALUES(new.a); END;
         INSERT INTO t VALUES(1, 1), (2, zeroblob(5000));",
    )
    .unwrap();
    let log = HookLog::install_preupdate_hook(&conn);
    let injector = Arc::new(YieldAtEveryPoint::default());
    conn.set_yield_injector(Some(injector.clone()));
    for sql in [
        "INSERT INTO t VALUES(3, zeroblob(6000))",
        "UPDATE t SET b = zeroblob(7000) WHERE a <= 2",
        "BEGIN",
        "DELETE FROM t WHERE a = 3",
        "COMMIT",
    ] {
        run_through_yields(&conn, sql).unwrap();
    }
    conn.set_yield_injector(None);
    assert!(injector.yields.load(Ordering::SeqCst) > 0);
    assert_eq!(
        log.take(),
        [
            "INSERT main t 3 3 depth=0 new: i:3 b:6000 bytes",
            "UPDATE main t 1 1 depth=0 old: i:1 i:1 new: i:1 b:7000 bytes",
            "INSERT main log 1 1 depth=1 new: i:1",
            "UPDATE main t 2 2 depth=0 old: i:2 b:5000 bytes new: i:2 b:7000 bytes",
            "INSERT main log 2 2 depth=1 new: i:2",
            "DELETE main t 3 3 depth=0 old: i:3 b:6000 bytes",
        ]
    );
}
