//! Tests for how `PRAGMA journal_mode` reads and writes page 1 when an I/O
//! request fails, when the statement is dropped, and when another connection
//! changes page 1.

use std::sync::Arc;

use asserting::prelude::*;
use turso_core::{
    CipherMode, ConnectOpts, Connection, Database, DatabaseOpts, EncryptionKey, EncryptionOpts,
    LimboError, OpenFlags, OpenOptions, SessionRole, Statement, StepResult, IO,
};
use turso_sqlite::SqliteDialect;

use crate::common::limbo_exec_rows;
use crate::queued_io::{QueuedIo, QueuedIoOpKind};
use crate::row;

const NEW_DATABASE: &[&str] = &[];
const WAL_DATABASE: &[&str] = &["CREATE TABLE t(a)", "INSERT INTO t VALUES (1)"];
const MVCC_DATABASE: &[&str] = &[
    "PRAGMA journal_mode = 'mvcc'",
    "CREATE TABLE t(a)",
    "INSERT INTO t VALUES (1)",
];

#[test]
fn failed_page1_write_keeps_the_journal_mode() {
    for (name, encrypted, setup, old_mode, new_mode) in [
        ("fail-new", false, NEW_DATABASE, "wal", "mvcc"),
        ("fail-new-encrypted", true, NEW_DATABASE, "wal", "mvcc"),
        ("fail-wal", false, WAL_DATABASE, "wal", "mvcc"),
        ("fail-mvcc", false, MVCC_DATABASE, "mvcc", "wal"),
    ] {
        for successful_writes in 0..page1_writes_of_switch(encrypted) {
            let file = TestFile::new(format!("{name}-{successful_writes}"), encrypted);
            let db = file.open();
            let conn = file.connect(&db);
            let other = file.connect(&db);
            for sql in setup {
                conn.execute(*sql).unwrap();
            }

            file.io
                .fault_after(&file.path, QueuedIoOpKind::Pwrite, successful_writes);
            let error = conn
                .execute(format!("PRAGMA journal_mode = '{new_mode}'"))
                .unwrap_err()
                .to_string();
            assert!(
                error.contains("I/O error (queued_io)"),
                "{}: {error}",
                file.path
            );
            file.io.clear_fault();
            assert_eq!(journal_mode(&conn), old_mode, "{}", file.path);
            assert_eq!(journal_mode(&other), old_mode, "{}", file.path);

            assert_switch_works(&file, db, conn, other, new_mode);
        }
    }
}

/// The MV store is installed but not ready at each I/O request of the MVCC setup.
/// Other statements must be refused, and the setup must still succeed. The other
/// connection that is new has not prepared a statement before the setup.
#[test]
fn statements_are_refused_during_the_mvcc_setup() {
    let probe = TestFile::new("refused-probe", false);
    let conn = probe.connect(&probe.open());
    for sql in WAL_DATABASE {
        conn.execute(*sql).unwrap();
    }
    let start = probe.io.records().len();
    let new_version = probe.requests_before_new_version(&conn, "mvcc");
    let requests = probe.io.records().len() - start;

    for target in new_version + 1..requests {
        for (index, sql) in [
            "SELECT a FROM t",
            "INSERT INTO t VALUES (2)",
            "CREATE TABLE u(a)",
            "BEGIN IMMEDIATE",
            "PRAGMA user_version = 5",
            "PRAGMA wal_checkpoint(TRUNCATE)",
            "VACUUM",
        ]
        .into_iter()
        .enumerate()
        {
            let file = TestFile::new(format!("refused-{target}-{index}"), false);
            let db = file.open();
            let conn = file.connect(&db);
            let other = file.connect(&db);
            for sql in WAL_DATABASE {
                conn.execute(*sql).unwrap();
            }
            limbo_exec_rows(&other, "SELECT a FROM t");
            let attached = TestFile {
                io: file.io.clone(),
                path: format!("{}-attached", file.path),
                encrypted: false,
            };
            let attached = attached.connect(&attached.open());
            attached
                .execute(format!("ATTACH '{}' AS x", file.path))
                .unwrap();
            limbo_exec_rows(&attached, "SELECT a FROM x.t");

            let mut switch = conn.prepare("PRAGMA journal_mode = 'mvcc'").unwrap();
            file.step_to_request(&mut switch, target);
            let new = file.connect(&db);
            for conn in [&other, &new] {
                let result = conn.execute(sql);
                assert!(
                    matches!(result, Err(LimboError::Busy)),
                    "{} {sql}: {result:?}",
                    file.path
                );
            }
            let result = attached.execute("INSERT INTO x.t VALUES (2)");
            assert!(
                matches!(result, Err(LimboError::Busy)),
                "{} attached: {result:?}",
                file.path
            );
            let result = conn.execute(sql);
            assert!(
                matches!(result, Err(LimboError::StatementsInProgress(_))),
                "{} {sql}: {result:?}",
                file.path
            );
            assert_eq!(switch.run_collect_rows().unwrap()[0][0].to_string(), "mvcc");
            drop(switch);

            conn.execute("INSERT INTO t VALUES (2)").unwrap();
            other.execute("INSERT INTO t VALUES (3)").unwrap();
            new.execute("INSERT INTO t VALUES (4)").unwrap();
            let rows = vec![row![1], row![2], row![3], row![4]];
            assert_healthy(&other, rows.clone());
            drop((conn, other, new, attached, db));
            assert_healthy(&file.connect(&file.open()), rows);
        }
    }
}

/// A switch that is busy must not change the mode of the next checkpoint. The
/// passive checkpoint succeeds while there is a reader, but the `TRUNCATE`
/// checkpoint of the switch does not.
#[test]
fn checkpoint_after_a_busy_switch_uses_its_own_mode() {
    let file = TestFile::new("busy-checkpoint", false);
    let db = file.open();
    let conn = file.connect(&db);
    let other = file.connect(&db);
    for sql in WAL_DATABASE {
        conn.execute(*sql).unwrap();
    }
    other.execute("BEGIN").unwrap();
    assert_that!(limbo_exec_rows(&other, "SELECT a FROM t")).is_equal_to(vec![row![1]]);

    let error = conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap_err();
    assert!(matches!(error, LimboError::Busy), "{error}");
    let mut stmt = conn.prepare("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    assert_eq!(stmt.run_collect_rows().unwrap()[0][0].to_string(), "0");
}

/// Page 1 of a new database is only in memory. `PRAGMA page_size` on another
/// connection replaces it while the switch waits for its write.
#[test]
fn page_size_set_during_a_switch_is_kept() {
    let file = TestFile::new("page-size", false);
    let db = file.open();
    let conn = file.connect(&db);
    let other = file.connect(&db);

    let mut stmt = conn.prepare("PRAGMA journal_mode = 'mvcc'").unwrap();
    file.step_until_pwrite(&mut stmt);
    other.execute("PRAGMA page_size = 8192").unwrap();
    assert_eq!(stmt.run_collect_rows().unwrap()[0][0].to_string(), "mvcc");
    drop(stmt);

    assert_switch_works(&file, db, conn, other, "mvcc");
    let conn = file.connect(&file.open());
    assert_that!(limbo_exec_rows(&conn, "PRAGMA page_size")).is_equal_to(vec![row![8192]]);
}

/// SQLite also refuses the switch while another statement is active.
#[test]
fn switch_is_refused_while_another_statement_of_the_connection_is_active() {
    for (name, setup, new_mode) in [
        ("wal", WAL_DATABASE, "mvcc"),
        ("mvcc", MVCC_DATABASE, "wal"),
    ] {
        for in_checkpoint in [false, true] {
            let file = TestFile::new(format!("active-{name}-{in_checkpoint}"), false);
            let db = file.open();
            let conn = file.connect(&db);
            for sql in setup {
                conn.execute(*sql).unwrap();
            }
            if name == "mvcc" {
                conn.execute("PRAGMA mvcc_checkpoint_threshold = 1")
                    .unwrap();
            }

            let sql = if in_checkpoint {
                "INSERT INTO t VALUES (zeroblob(6000000))"
            } else {
                "INSERT INTO t VALUES (2)"
            };
            let mut insert = conn.prepare(sql).unwrap();
            assert!(matches!(insert.step().unwrap(), StepResult::IO));
            // Only the checkpoint writes to the database file.
            while in_checkpoint
                && !file.io.pending_events().iter().any(|event| {
                    event.path == file.path
                        && matches!(event.kind, QueuedIoOpKind::Pwrite | QueuedIoOpKind::Pwritev)
                })
            {
                file.io.step_one().unwrap();
                assert!(matches!(insert.step().unwrap(), StepResult::IO));
            }

            let mut switch = conn
                .prepare(format!("PRAGMA journal_mode = '{new_mode}'"))
                .unwrap();
            let result = switch.step();
            drop(switch);
            insert.run_collect_rows().unwrap();
            drop(insert);
            assert!(
                matches!(result, Err(LimboError::StatementsInProgress(_))),
                "{}: {result:?}",
                file.path
            );

            assert_switch_works(&file, db, conn.clone(), conn, new_mode);
        }
    }
}

/// A connection reads page 1 into its cache, and another connection then
/// changes the page. A switch on the first connection must not write the old
/// page over the new one.
#[test]
fn switch_does_not_write_an_old_page1() {
    let file = TestFile::new("old-page1", false);
    let db = file.open();
    let conn = file.connect(&db);
    let other = file.connect(&db);
    conn.execute("CREATE TABLE t(a)").unwrap();
    conn.execute("INSERT INTO t VALUES (1)").unwrap();

    other.execute("INSERT INTO t VALUES (2)").unwrap();
    other.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
    conn.execute("PRAGMA journal_mode = 'wal'").unwrap();

    for conn in [&conn, &other, &file.connect(&db)] {
        assert_healthy(conn, vec![row![1], row![2]]);
    }
}

#[test]
fn switch_is_refused_while_a_blob_of_the_connection_is_open() {
    let file = TestFile::new("open-blob", false);
    let db = file.open();
    let conn = file.connect(&db);
    conn.execute("CREATE TABLE t(a)").unwrap();
    conn.execute("INSERT INTO t VALUES (x'0102')").unwrap();

    let blob = conn.blob_open("t", "a", 1, false).unwrap();
    let error = conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap_err();
    assert!(
        matches!(error, LimboError::StatementsInProgress(_)),
        "{error}"
    );
    drop(blob);

    assert_switch_works(&file, db, conn.clone(), conn, "mvcc");
}

#[test]
fn journal_mode_is_not_read_from_an_old_page1() {
    let file = TestFile::new("old-mode", false);
    let db = file.open();
    let conn = file.connect(&db);
    let other = file.connect(&db);
    conn.execute("CREATE TABLE t(a)").unwrap();
    conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
    other.execute("PRAGMA journal_mode = 'wal'").unwrap();

    assert_eq!(journal_mode(&conn), "wal");
    conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
    assert_eq!(journal_mode(&other), "mvcc");
}

#[test]
fn create_table_writes_page1_again_after_a_failed_write() {
    for encrypted in [false, true] {
        let file = TestFile::new(format!("create-table-{encrypted}"), encrypted);
        let db = file.open();
        let conn = file.connect(&db);

        file.io.fail_next_request(QueuedIoOpKind::Pwrite);
        assert!(conn.execute("CREATE TABLE t(a)").is_err());
        conn.execute("CREATE TABLE t(a)").unwrap();

        let stored = file
            .io
            .open_file(&file.path, OpenFlags::None, false)
            .unwrap();
        assert_eq!(stored.size().unwrap(), 4096);
        assert_healthy(&file.connect(&db), vec![]);
    }
}

/// The checkpoint of the switch gives the table its root page. A connection that
/// used the table in MVCC mode must load it.
#[test]
fn other_connection_can_write_after_a_switch_to_wal() {
    let file = TestFile::new("other-after-switch", false);
    let db = file.open();
    let conn = file.connect(&db);
    let other = file.connect(&db);
    for sql in MVCC_DATABASE {
        conn.execute(*sql).unwrap();
    }
    let mut insert = other.prepare("INSERT INTO t VALUES (2)").unwrap();
    insert.run_collect_rows().unwrap();
    insert.reset().unwrap();

    conn.execute("PRAGMA journal_mode = 'wal'").unwrap();
    insert.run_collect_rows().unwrap();
    other.execute("INSERT INTO t VALUES (3)").unwrap();
    assert_healthy(&conn, vec![row![1], row![2], row![2], row![3]]);
}

/// Two statements of one connection need page 1 of a new database. The second
/// one must not continue while the write that the first one started can fail.
#[test]
fn statements_of_one_connection_wait_for_the_same_write_of_page1() {
    let file = TestFile::new("shared-write", false);
    let db = file.open();
    let conn = file.connect(&db);

    let mut stmt = conn.prepare("CREATE TABLE t(a)").unwrap();
    file.io.fail_next_request(QueuedIoOpKind::Pwrite);
    file.step_until_pwrite(&mut stmt);
    let error = conn.execute("CREATE TABLE u(a)").unwrap_err().to_string();
    assert!(error.contains("I/O error (queued_io)"), "{error}");
    drop(stmt);

    conn.execute("CREATE TABLE t(a)").unwrap();
    assert_healthy(&file.connect(&db), vec![]);
    drop((conn, db));
    assert_healthy(&file.connect(&file.open()), vec![]);
}

/// The number of `Pwrite` requests for page 1 until the switch has written the
/// new version. The first switch of an encrypted database also allocates page 1.
fn page1_writes_of_switch(encrypted: bool) -> usize {
    if encrypted {
        2
    } else {
        1
    }
}

/// Runs the switch, then uses and opens the database again.
fn assert_switch_works(
    file: &TestFile,
    db: Arc<Database>,
    conn: Arc<Connection>,
    other: Arc<Connection>,
    new_mode: &str,
) {
    conn.execute(format!("PRAGMA journal_mode = '{new_mode}'"))
        .unwrap();
    assert_eq!(journal_mode(&conn), new_mode, "{}", file.path);
    conn.execute("CREATE TABLE IF NOT EXISTS t(a)").unwrap();
    conn.execute("DELETE FROM t").unwrap();
    conn.execute("INSERT INTO t VALUES (2)").unwrap();
    assert_eq!(journal_mode(&other), new_mode, "{}", file.path);
    assert_healthy(&other, vec![row![2]]);
    drop((conn, other, db));

    let conn = file.connect(&file.open());
    assert_eq!(journal_mode(&conn), new_mode, "{}", file.path);
    assert_healthy(&conn, vec![row![2]]);
}

fn assert_healthy(conn: &Arc<Connection>, rows: Vec<Vec<crate::assertions::Cell>>) {
    assert_that!(limbo_exec_rows(conn, "SELECT a FROM t ORDER BY a")).is_equal_to(rows);
    assert_that!(limbo_exec_rows(conn, "PRAGMA integrity_check")).is_equal_to(vec![row!["ok"]]);
}

fn journal_mode(conn: &Arc<Connection>) -> String {
    let mut stmt = conn.prepare("PRAGMA journal_mode").unwrap();
    stmt.run_collect_rows().unwrap()[0][0].to_string()
}

struct TestFile {
    io: Arc<QueuedIo>,
    path: String,
    encrypted: bool,
}

impl TestFile {
    fn new(name: impl std::fmt::Display, encrypted: bool) -> Self {
        Self {
            io: Arc::new(QueuedIo::new()),
            path: format!("journal-mode-{name}.db"),
            encrypted,
        }
    }

    fn open(&self) -> Arc<Database> {
        let db_opts = DatabaseOpts::new().with_vacuum(true).with_attach(true);
        let mut options = OpenOptions::new(Arc::new(SqliteDialect)).db_opts(db_opts);
        if self.encrypted {
            options = options
                .db_opts(db_opts.with_encryption(true))
                .encryption(EncryptionOpts {
                    cipher: CipherMode::Aegis256.to_string(),
                    hexkey: "01".repeat(32),
                });
        }
        Database::open(self.io.clone(), &self.path, options).unwrap()
    }

    /// Completes `count` requests of the statement and stops at the next one.
    fn step_to_request(&self, stmt: &mut Statement, count: usize) {
        for request in 0..=count {
            while self.io.pending_events().is_empty() {
                assert!(matches!(stmt.step().unwrap(), StepResult::IO));
            }
            if request < count {
                self.io.step_one().unwrap();
            }
        }
    }

    /// Runs the switch and returns how many requests it completes before the
    /// write of the new version. That is its last write of page 1 before it
    /// sets up the MV store, which starts with the logical log.
    fn requests_before_new_version(&self, conn: &Arc<Connection>, new_mode: &str) -> usize {
        let start = self.io.records().len();
        conn.execute(format!("PRAGMA journal_mode = '{new_mode}'"))
            .unwrap();
        let records = &self.io.records()[start..];
        let setup = records
            .iter()
            .position(|record| new_mode == "mvcc" && record.event.path.ends_with("-log"))
            .unwrap_or(records.len());
        records[..setup]
            .iter()
            .rposition(|record| {
                let event = &record.event;
                event.path == self.path && event.kind == QueuedIoOpKind::Pwrite && event.offset == 0
            })
            .unwrap()
    }

    /// Steps the statement until its next I/O request is a `Pwrite`, which stays pending.
    fn step_until_pwrite(&self, stmt: &mut Statement) {
        loop {
            while self.io.pending_events().is_empty() {
                assert!(matches!(stmt.step().unwrap(), StepResult::IO));
            }
            if self.io.pending_events()[0].kind == QueuedIoOpKind::Pwrite {
                return;
            }
            self.io.step_one().unwrap();
        }
    }

    fn connect(&self, db: &Arc<Database>) -> Arc<Connection> {
        let key = self.encrypted.then(|| EncryptionKey::new_256([1; 32]));
        db.connect(ConnectOpts::new(SessionRole::Superuser).with_encryption_key(key))
            .unwrap()
    }
}
