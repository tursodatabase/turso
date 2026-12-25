//! Tests for how `PRAGMA journal_mode` reads and writes page 1 when an I/O
//! request fails, when the statement is dropped, and when another connection
//! changes page 1.

use std::sync::Arc;

use asserting::prelude::*;
use turso_core::{
    CipherMode, ConnectOpts, Connection, Database, DatabaseOpts, EncryptionKey, EncryptionOpts,
    OpenFlags, OpenOptions, SessionRole, IO,
};
use turso_sqlite::SqliteDialect;

use crate::common::limbo_exec_rows;
use crate::queued_io::{QueuedIo, QueuedIoOpKind};
use crate::row;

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

fn assert_healthy(conn: &Arc<Connection>, rows: Vec<Vec<crate::assertions::Cell>>) {
    assert_that!(limbo_exec_rows(conn, "SELECT a FROM t ORDER BY a")).is_equal_to(rows);
    assert_that!(limbo_exec_rows(conn, "PRAGMA integrity_check")).is_equal_to(vec![row!["ok"]]);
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
        let mut options = OpenOptions::new(Arc::new(SqliteDialect));
        if self.encrypted {
            options = options
                .db_opts(DatabaseOpts::new().with_encryption(true))
                .encryption(EncryptionOpts {
                    cipher: CipherMode::Aegis256.to_string(),
                    hexkey: "01".repeat(32),
                });
        }
        Database::open(self.io.clone(), &self.path, options).unwrap()
    }

    fn connect(&self, db: &Arc<Database>) -> Arc<Connection> {
        let key = self.encrypted.then(|| EncryptionKey::new_256([1; 32]));
        db.connect(ConnectOpts::new(SessionRole::Superuser).with_encryption_key(key))
            .unwrap()
    }
}
