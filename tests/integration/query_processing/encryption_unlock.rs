//! Tests for an existing encrypted database that is opened without a key.
//! The database and its connections are locked: they read and write nothing
//! until `PRAGMA hexkey`, or an open or a connection with the key, unlocks
//! them. See the "Unlock an encrypted database" section of the PRAGMA
//! documentation.

use super::encryption_pragma::{connect, key_sql, CIPHER, KEY, KEY_128, OTHER_KEY};
use crate::common::ExecRows;
use crate::queued_io::{QueuedIo, QueuedIoOpKind};
use std::collections::BTreeMap;
use std::sync::{Arc, Barrier};
use turso_core::connection::TransactionState;
use turso_core::storage::database::DatabaseFile;
use turso_core::sync::RwLock;
use turso_core::{
    CheckpointMode, ConnectAsyncState, ConnectOpts, Connection, Database, DatabaseOpts,
    EncryptionKey, EncryptionOpts, IOResult, InternalVirtualTable, InternalVirtualTableCursor,
    LimboError, NamespaceId, OpenDbAsyncState, OpenFlags, OpenOptions, PlatformIO, SessionRole,
    StepResult, VirtualTable, IO, MAIN_DB_ID,
};
use turso_sqlite::SqliteDialect;

const ROWS: [&str; 3] = ["first secret", "second secret", "third secret"];

struct Env {
    directory: tempfile::TempDir,
    io: Arc<dyn IO>,
    path: String,
}

impl Env {
    fn new() -> Self {
        Self::with_io(Arc::new(PlatformIO::new().unwrap()))
    }

    /// An empty directory whose files are read and written through `io`.
    fn with_io(io: Arc<dyn IO>) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("test.db");
        Self {
            path: path.to_str().unwrap().to_string(),
            directory,
            io,
        }
    }

    fn path_of(&self, name: &str) -> String {
        self.directory
            .path()
            .join(name)
            .to_str()
            .unwrap()
            .to_string()
    }

    /// Opens the database without a key, like `tursodb test.db`.
    fn open(&self) -> turso_core::Result<Arc<Database>> {
        Database::open(self.io.clone(), &self.path, options())
    }

    fn open_keyed(&self, hexkey: &str) -> turso_core::Result<Arc<Database>> {
        Database::open(
            self.io.clone(),
            &self.path,
            options().encryption(encryption(hexkey)),
        )
    }

    /// The content of each file of the database directory.
    fn files(&self) -> BTreeMap<String, Vec<u8>> {
        std::fs::read_dir(self.directory.path())
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                (
                    entry.file_name().to_string_lossy().into_owned(),
                    std::fs::read(entry.path()).unwrap(),
                )
            })
            .collect()
    }
}

fn options() -> OpenOptions {
    OpenOptions::new(Arc::new(SqliteDialect))
        .db_opts(DatabaseOpts::new().with_encryption(true).with_attach(true))
}

fn encryption(hexkey: &str) -> EncryptionOpts {
    EncryptionOpts {
        cipher: CIPHER.into(),
        hexkey: hexkey.into(),
    }
}

/// Creates the encrypted database with the rows of `ROWS` in table `t`.
/// With `checkpoint`, the rows are in the database file and the WAL is
/// empty. Without it, the rows stay in WAL frames.
fn create_encrypted(open: impl Fn() -> turso_core::Result<Arc<Database>>, checkpoint: bool) {
    let db = open().unwrap();
    let conn = connect(&db, Some(KEY)).unwrap();
    conn.execute("CREATE TABLE t(v TEXT)").unwrap();
    for row in ROWS {
        conn.execute(format!("INSERT INTO t VALUES ('{row}')"))
            .unwrap();
    }
    if checkpoint {
        conn.close().unwrap();
    }
    // A connection that is dropped without `close` does not checkpoint.
}

fn values(conn: &Arc<Connection>) -> Vec<String> {
    let rows: Vec<(String,)> = conn.exec_rows("SELECT v FROM t ORDER BY rowid");
    rows.into_iter().map(|(value,)| value).collect()
}

fn expected(extra: &[&str]) -> Vec<String> {
    ROWS.iter()
        .chain(extra)
        .map(|value| value.to_string())
        .collect()
}

/// A locked connection refuses statements of each kind with "file is not
/// a database", the error of SQLCipher for a missing key.
#[track_caller]
fn assert_locked(conn: &Arc<Connection>) {
    for sql in [
        "SELECT v FROM t",
        "SELECT 1",
        "INSERT INTO t VALUES ('plaintext')",
        "CREATE TABLE other(v TEXT)",
        "PRAGMA user_version",
        "PRAGMA journal_mode = 'wal'",
        "BEGIN",
        "VACUUM",
    ] {
        let error = conn.execute(sql).unwrap_err();
        assert!(matches!(error, LimboError::NotADB), "{sql}: {error}");
    }
}

#[test]
fn keyless_open_is_locked_until_pragma_hexkey() {
    let env = Env::new();
    create_encrypted(|| env.open_keyed(KEY), true);

    let db = env.open().unwrap();
    let conn = connect(&db, None).unwrap();
    assert_locked(&conn);
    // The read forms work: the cipher comes from the header.
    let cipher: Vec<(String,)> = conn.exec_rows("PRAGMA cipher");
    assert_eq!(cipher, [(CIPHER.to_string(),)]);
    let key_state: Vec<(String,)> = conn.exec_rows("PRAGMA hexkey");
    assert_eq!(key_state[0].0, "encryption key is not set for this session");

    conn.execute(key_sql(KEY)).unwrap();
    let key_state: Vec<(String,)> = conn.exec_rows("PRAGMA hexkey");
    assert_eq!(key_state[0].0, "encryption key is set for this session");
    assert_eq!(values(&conn), expected(&[]));
    conn.execute("INSERT INTO t VALUES ('after unlock')")
        .unwrap();
    assert_eq!(values(&conn), expected(&["after unlock"]));
    conn.close().unwrap();
    drop(db);

    let db = env.open_keyed(KEY).unwrap();
    let conn = connect(&db, Some(KEY)).unwrap();
    assert_eq!(values(&conn), expected(&["after unlock"]));
}

/// A wrong key gives the error of an open with that key and changes
/// nothing, and the right key then unlocks the connection for reads and
/// writes. SQLCipher keeps such a connection read-only.
#[test]
fn wrong_key_then_right_key() {
    let env = Env::new();
    create_encrypted(|| env.open_keyed(KEY), true);
    let open_error = env.open_keyed(OTHER_KEY).unwrap_err().to_string();
    assert!(
        open_error.contains("Decryption failed for page=1"),
        "{open_error}"
    );

    let db = env.open().unwrap();
    let conn = connect(&db, None).unwrap();
    let files = env.files();
    let error = conn.execute(key_sql(OTHER_KEY)).unwrap_err();
    assert_eq!(error.to_string(), open_error);
    // A key of another size than the cipher needs is refused before any I/O.
    let error = conn.execute(key_sql(KEY_128)).unwrap_err().to_string();
    assert!(error.contains("Invalid key size"), "{error}");
    assert_locked(&conn);
    assert_eq!(env.files(), files);

    conn.execute(key_sql(KEY)).unwrap();
    assert_eq!(values(&conn), expected(&[]));
    conn.execute("INSERT INTO t VALUES ('written')").unwrap();
    conn.execute("UPDATE t SET v = 'updated' WHERE v = 'first secret'")
        .unwrap();
    let rows: Vec<(String,)> = conn.exec_rows("SELECT v FROM t WHERE v = 'updated'");
    assert_eq!(rows.len(), 1);
    conn.close().unwrap();
}

#[test]
fn pragma_cipher_must_name_the_cipher_of_the_header() {
    let env = Env::new();
    create_encrypted(|| env.open_keyed(KEY), true);
    let db = env.open().unwrap();
    let conn = connect(&db, None).unwrap();

    let error = conn
        .execute("PRAGMA cipher = 'aes256gcm'")
        .unwrap_err()
        .to_string();
    assert!(error.contains("cipher does not match"), "{error}");
    assert_locked(&conn);
    // The right cipher changes nothing either: only the key unlocks.
    conn.execute(format!("PRAGMA cipher = '{CIPHER}'")).unwrap();
    assert_locked(&conn);
    conn.execute(key_sql(KEY)).unwrap();
    assert_eq!(values(&conn), expected(&[]));
    // After the unlock, the cipher of the database is accepted, and another
    // cipher is refused.
    conn.execute(format!("PRAGMA cipher = '{CIPHER}'")).unwrap();
    assert!(conn.execute("PRAGMA cipher = 'aes256gcm'").is_err());
    assert_eq!(values(&conn), expected(&[]));
}

/// The key is per connection, as in SQLCipher without shared cache: a
/// connection without a key is locked, also after another connection
/// unlocked the database.
#[test]
fn each_connection_gives_its_own_key() {
    let env = Env::new();
    create_encrypted(|| env.open_keyed(KEY), true);
    let db = env.open().unwrap();
    let early = connect(&db, None).unwrap();
    let first = connect(&db, None).unwrap();
    first.execute(key_sql(KEY)).unwrap();
    assert_eq!(values(&first), expected(&[]));

    assert_locked(&early);
    let late = connect(&db, None).unwrap();
    assert_locked(&late);
    // A locked connection does not see the schema that another connection
    // loaded.
    assert!(late
        .current_schema()
        .get_table(turso_core::NamespaceId::ROOT, "t")
        .is_none());

    let error = late.execute(key_sql(OTHER_KEY)).unwrap_err().to_string();
    assert!(error.contains("Decryption failed for page=1"), "{error}");
    assert_locked(&late);
    late.execute(key_sql(KEY)).unwrap();
    early.execute(key_sql(KEY)).unwrap();
    first.execute("INSERT INTO t VALUES ('shared')").unwrap();
    assert_eq!(values(&late), expected(&["shared"]));
    assert_eq!(values(&early), expected(&["shared"]));

    // The same key again changes nothing; another key is refused.
    late.execute(key_sql(KEY)).unwrap();
    let error = late.execute(key_sql(OTHER_KEY)).unwrap_err().to_string();
    assert!(error.contains("already encrypted"), "{error}");
    assert_eq!(values(&late), expected(&["shared"]));
}

/// An open or a connection with the key unlocks a database that an open
/// without a key left locked, and gets the same database.
#[test]
fn open_or_connect_with_the_key_unlocks_a_locked_database() {
    for open in [true, false] {
        let env = Env::new();
        create_encrypted(|| env.open_keyed(KEY), false);
        let locked = env.open().unwrap();
        let waiting = connect(&locked, None).unwrap();

        let error = if open {
            env.open_keyed(OTHER_KEY).unwrap_err()
        } else {
            connect(&locked, Some(OTHER_KEY)).err().unwrap()
        };
        assert!(
            error.to_string().contains("Decryption failed for page=1"),
            "{error}"
        );
        assert_locked(&waiting);

        let conn = if open {
            let db = env.open_keyed(KEY).unwrap();
            assert!(Arc::ptr_eq(&db, &locked));
            connect(&db, Some(KEY)).unwrap()
        } else {
            connect(&locked, Some(KEY)).unwrap()
        };
        assert_eq!(values(&conn), expected(&[]));
        conn.execute("INSERT INTO t VALUES ('keyed')").unwrap();
        // The other connection still needs its key.
        assert_locked(&waiting);
        waiting.execute(key_sql(KEY)).unwrap();
        assert_eq!(values(&waiting), expected(&["keyed"]));
    }
}

/// The open without a key does not recover the WAL: the frames are read
/// after the unlock, and the WAL is not changed while the database is
/// locked.
#[test]
fn wal_frames_are_read_after_the_unlock() {
    let env = Env::new();
    create_encrypted(|| env.open_keyed(KEY), false);
    let wal = std::fs::read(env.path_of("test.db-wal")).unwrap();
    assert!(wal.len() > 32, "the rows must be in WAL frames");

    let db = env.open().unwrap();
    let conn = connect(&db, None).unwrap();
    assert_locked(&conn);
    assert_eq!(std::fs::read(env.path_of("test.db-wal")).unwrap(), wal);
    conn.execute(key_sql(KEY)).unwrap();
    assert_eq!(values(&conn), expected(&[]));
}

#[test]
fn mvcc_database_unlocks_and_replays_its_log() {
    let env = Env::new();
    {
        let db = env.open_keyed(KEY).unwrap();
        let conn = connect(&db, Some(KEY)).unwrap();
        conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
        conn.execute("CREATE TABLE t(v TEXT)").unwrap();
        for row in ROWS {
            conn.execute(format!("INSERT INTO t VALUES ('{row}')"))
                .unwrap();
        }
        // Dropped without `close`: the rows stay in the logical log.
    }
    let log = std::fs::read(env.path_of("test.db-log")).unwrap();
    assert!(!log.is_empty(), "the rows must be in the logical log");

    let db = env.open().unwrap();
    let conn = connect(&db, None).unwrap();
    assert_locked(&conn);
    assert_eq!(std::fs::read(env.path_of("test.db-log")).unwrap(), log);
    conn.execute(key_sql(KEY)).unwrap();
    assert_eq!(values(&conn), expected(&[]));
    let mode: Vec<(String,)> = conn.exec_rows("PRAGMA journal_mode");
    assert_eq!(mode, [("mvcc".to_string(),)]);
    conn.execute("INSERT INTO t VALUES ('after unlock')")
        .unwrap();
    conn.close().unwrap();
    drop(db);

    let db = env.open_keyed(KEY).unwrap();
    let conn = connect(&db, Some(KEY)).unwrap();
    assert_eq!(values(&conn), expected(&["after unlock"]));
}

/// A locked connection reads and writes nothing: statements, a wrong key,
/// the read forms of the PRAGMAs and `close` leave each file as it was,
/// also when the WAL holds frames that are not checkpointed.
#[test]
fn a_locked_connection_changes_no_file() {
    let env = Env::new();
    create_encrypted(|| env.open_keyed(KEY), false);
    let files = env.files();
    {
        let db = env.open().unwrap();
        let conn = connect(&db, None).unwrap();
        assert_locked(&conn);
        assert!(conn.execute(key_sql(OTHER_KEY)).is_err());
        let _: Vec<(String,)> = conn.exec_rows("PRAGMA cipher");
        conn.close().unwrap();
        let dropped = connect(&db, None).unwrap();
        assert_locked(&dropped);
    }
    assert_eq!(env.files(), files);
}

/// The close of the last connection that has the key checkpoints the WAL,
/// also while a locked connection stays open: the locked connection cannot
/// checkpoint when it closes. A connection that `PRAGMA hexkey` unlocks
/// counts as a connection with the key.
#[test]
fn a_locked_connection_does_not_stop_the_last_close_checkpoint() {
    let env = Env::new();
    create_encrypted(|| env.open_keyed(KEY), false);
    let wal = env.path_of("test.db-wal");
    let wal_size = || std::fs::metadata(&wal).map_or(0, |metadata| metadata.len());
    assert!(wal_size() > 0);

    let db = env.open().unwrap();
    let locked = connect(&db, None).unwrap();
    let conn = connect(&db, Some(KEY)).unwrap();
    conn.execute("INSERT INTO t VALUES ('keyed')").unwrap();
    conn.close().unwrap();
    assert_eq!(wal_size(), 0, "the close of the keyed connection");

    locked.execute(key_sql(KEY)).unwrap();
    let still_locked = connect(&db, None).unwrap();
    locked.execute("INSERT INTO t VALUES ('unlocked')").unwrap();
    assert!(wal_size() > 0);
    locked.close().unwrap();
    assert_eq!(wal_size(), 0, "the close of the unlocked connection");
    assert_locked(&still_locked);
    still_locked.close().unwrap();
    drop(db);

    let db = env.open_keyed(KEY).unwrap();
    let conn = connect(&db, Some(KEY)).unwrap();
    assert_eq!(values(&conn), expected(&["keyed", "unlocked"]));
}

/// The methods that read or write pages or the WAL without SQL refuse a
/// locked connection, and so do statements that the engine prepares
/// itself.
#[test]
fn a_locked_connection_refuses_io_without_sql() {
    let env = Env::new();
    create_encrypted(|| env.open_keyed(KEY), false);
    let db = env.open().unwrap();
    let conn = connect(&db, None).unwrap();
    let refused = |result: turso_core::Result<()>| matches!(result, Err(LimboError::NotADB));
    assert!(refused(
        conn.checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: None
        })
        .map(|_| ())
    ));
    assert!(refused(conn.cacheflush().map(|_| ())));
    assert!(refused(conn.wal_state().map(|_| ())));
    assert!(refused(conn.wal_insert_begin()));
    assert!(refused(conn.read_schema_version().map(|_| ())));
    assert!(refused(conn.prepare_internal("SELECT 1").map(|_| ())));
    assert!(refused(conn.get_pager().begin_read_tx()));
    assert!(refused(conn.storage_stats().read().map(|_| ())));
    conn.execute(key_sql(KEY)).unwrap();
    assert_eq!(values(&conn), expected(&[]));
    conn.cacheflush().unwrap();
}

/// The methods of `Connection` give a locked connection neither the schema
/// nor the MVCC store of the database, also when another connection unlocked
/// the database and loaded them. The test checks a connection that opened
/// before the unlock and one that opened after it.
#[test]
fn a_locked_connection_gets_no_schema_or_mvcc_store() {
    for mvcc in [false, true] {
        let env = Env::new();
        {
            let db = env.open_keyed(KEY).unwrap();
            let conn = connect(&db, Some(KEY)).unwrap();
            if mvcc {
                conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
            }
            conn.execute("CREATE TABLE t(v TEXT)").unwrap();
            conn.close().unwrap();
        }
        let db = env.open().unwrap();
        let before = connect(&db, None).unwrap();
        let unlocked = connect(&db, None).unwrap();
        unlocked.execute(key_sql(KEY)).unwrap();
        assert_eq!(unlocked.mv_store_for_db(MAIN_DB_ID).is_some(), mvcc);
        let after = connect(&db, None).unwrap();
        for conn in [&before, &after] {
            assert!(conn.mv_store_for_db(MAIN_DB_ID).is_none(), "mvcc={mvcc}");
            let registered = conn.register_internal_vtab(UnreadTable("internal"));
            assert!(
                matches!(registered, Err(LimboError::NotADB)),
                "mvcc={mvcc}: {registered:?}"
            );
            let registered = conn.register_virtual_table(unread_virtual_table("virtual"));
            assert!(
                matches!(registered, Err(LimboError::NotADB)),
                "mvcc={mvcc}: {registered:?}"
            );
            assert!(!has_table(conn, "t"), "mvcc={mvcc}");
            assert_locked(conn);
        }

        // With the key, the connection gets the schema and the store.
        after.execute(key_sql(KEY)).unwrap();
        assert!(has_table(&after, "t"));
        assert_eq!(after.mv_store_for_db(MAIN_DB_ID).is_some(), mvcc);
        let registered = after.register_internal_vtab(UnreadTable("internal"));
        assert_eq!(registered.unwrap(), "internal");
        assert!(has_table(&after, "internal"));
        assert_locked(&before);
    }
}

fn has_table(conn: &Arc<Connection>, name: &str) -> bool {
    conn.current_schema()
        .get_table(NamespaceId::ROOT, name)
        .is_some()
}

/// A virtual table that the database of the test does not hold. The public
/// API builds a virtual table only in a schema, so the table comes from the
/// schema of an in-memory database.
fn unread_virtual_table(name: &'static str) -> Arc<VirtualTable> {
    let io: Arc<dyn IO> = Arc::new(turso_core::MemoryIO::new());
    let db = Database::open(io, ":memory:", OpenOptions::new(Arc::new(SqliteDialect))).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.register_internal_vtab(UnreadTable(name)).unwrap();
    let table = conn
        .current_schema()
        .get_table(NamespaceId::ROOT, name)
        .unwrap();
    match table.as_ref() {
        turso_core::schema::Table::Virtual(table) => table.clone(),
        _ => panic!("{name} is a virtual table"),
    }
}

/// A virtual table that the tests register but do not read.
#[derive(Debug)]
struct UnreadTable(&'static str);

impl InternalVirtualTable for UnreadTable {
    fn name(&self) -> String {
        self.0.to_string()
    }

    fn open(
        &self,
        _conn: Arc<Connection>,
    ) -> turso_core::Result<Arc<RwLock<dyn InternalVirtualTableCursor>>> {
        unreachable!("the tests do not read the table")
    }

    fn best_index(
        &self,
        _constraints: &[turso_ext::ConstraintInfo],
        _order_by: &[turso_ext::OrderByInfo],
    ) -> Result<turso_ext::IndexInfo, turso_ext::ResultCode> {
        unreachable!("the tests do not read the table")
    }

    fn columns(&self) -> Vec<turso_core::ast::ColumnDefinition> {
        vec![turso_core::vtab::column_definition("v", "TEXT")]
    }

    fn superuser_only(&self) -> bool {
        false
    }
}

/// Two locked connections set the key at the same time. The open steps that
/// need the key run once, and both connections work after. While one of
/// them runs the open steps, `PRAGMA hexkey` on the other returns busy, so
/// the busy timeout makes it wait.
#[test]
fn two_connections_unlock_at_the_same_time() {
    for round in 0..8 {
        let env = Env::new();
        create_encrypted(|| env.open_keyed(KEY), round % 2 == 0);
        let db = env.open().unwrap();
        let first = connect(&db, None).unwrap();
        let second = connect(&db, None).unwrap();
        let wrong = connect(&db, None).unwrap();
        first.set_busy_timeout(std::time::Duration::from_secs(60));
        second.set_busy_timeout(std::time::Duration::from_secs(60));
        let barrier = Barrier::new(3);
        std::thread::scope(|scope| {
            for (conn, hexkey) in [(&first, KEY), (&second, KEY), (&wrong, OTHER_KEY)] {
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    let result = conn.execute(key_sql(hexkey));
                    assert_eq!(result.is_ok(), hexkey == KEY, "{result:?}");
                });
            }
        });
        assert_eq!(values(&first), expected(&[]));
        second.execute("INSERT INTO t VALUES ('second')").unwrap();
        assert_eq!(values(&first), expected(&["second"]));
        assert_locked(&wrong);
    }
}

/// An I/O error at any read of the unlock fails the PRAGMA and leaves the
/// database and the connection locked, and the next `PRAGMA hexkey` with the
/// right key unlocks them.
#[test]
fn io_error_during_the_unlock_keeps_the_database_locked() {
    let io = Arc::new(QueuedIo::new_with_io(Arc::new(turso_core::MemoryIO::new())));
    let env = Env::with_io(io.clone());
    create_encrypted(|| env.open_keyed(KEY), false);

    let mut failures = 0;
    for allowed_reads in 0.. {
        assert!(allowed_reads < 500, "the unlock never finished");
        let db = env.open().unwrap();
        let conn = connect(&db, None).unwrap();
        io.fault_after("", QueuedIoOpKind::Pread, allowed_reads);
        let result = conn.execute(key_sql(KEY));
        io.clear_fault();
        if result.is_ok() {
            assert_eq!(values(&conn), expected(&[]));
            break;
        }
        failures += 1;
        assert_locked(&conn);
        assert_locked(&connect(&db, None).unwrap());
        conn.execute(key_sql(KEY)).unwrap();
        assert_eq!(values(&conn), expected(&[]));
    }
    // The faults hit the key check, the WAL recovery and the schema load.
    assert!(failures >= 3, "{failures}");
}

/// A `PRAGMA hexkey` that fails on a read error ends its unlock when it
/// fails, also when the host keeps the failed statement. Another
/// connection then unlocks the database, with `PRAGMA hexkey` or with a
/// keyed connect, and does not wait until the failed statement is dropped.
#[test]
fn a_kept_failed_unlock_does_not_block_other_unlocks() {
    let io = Arc::new(QueuedIo::new_with_io(Arc::new(turso_core::MemoryIO::new())));
    let env = Env::with_io(io.clone());
    create_encrypted(|| env.open_keyed(KEY), false);

    for by_connect in [false, true] {
        for allowed_reads in 0.. {
            assert!(allowed_reads < 500, "the unlock never finished");
            let case = format!("by_connect={by_connect} allowed_reads={allowed_reads}");
            let db = env.open().unwrap();
            let failed = connect(&db, None).unwrap();
            // A host keeps a failed statement until its next run, reset or
            // finalize. The read fails in its completion, not when it is
            // submitted.
            let mut kept = failed.prepare(key_sql(KEY)).unwrap();
            io.fault_after("", QueuedIoOpKind::Pread, allowed_reads);
            let result = kept.run_ignore_rows();
            io.clear_fault();
            if result.is_ok() {
                break;
            }
            // A fault after the unlock of the database leaves only the
            // connection locked.
            assert!(failed.is_locked(), "{case}");

            let conn = if by_connect {
                connect_bounded(&db, KEY)
            } else {
                let other = connect(&db, None).unwrap();
                execute_bounded(&other, &key_sql(KEY)).unwrap();
                other
            };
            assert_eq!(values(&conn), expected(&[]), "{case}");
            drop(kept);
            failed.execute(key_sql(KEY)).unwrap();
            assert_eq!(values(&failed), expected(&[]), "{case}");
        }
    }
}

/// A keyed open of the SDK kit that unlocks a locked database, and fails
/// on a read error, ends its unlock when it fails, also when the host keeps
/// the failed database handle. Another connection then unlocks the database.
#[test]
fn a_kept_failed_sdk_kit_open_does_not_block_other_unlocks() {
    let io = Arc::new(QueuedIo::new_with_io(Arc::new(turso_core::MemoryIO::new())));
    let env = Env::with_io(io.clone());
    create_encrypted(|| env.open_keyed(KEY), false);

    for allowed_reads in 0.. {
        assert!(allowed_reads < 500, "the unlock never finished");
        let case = format!("allowed_reads={allowed_reads}");
        let db = env.open().unwrap();
        let kept =
            turso_sdk_kit::rsapi::TursoDatabase::new(turso_sdk_kit::rsapi::TursoDatabaseConfig {
                path: env.path.clone(),
                experimental_features: Some("encryption".to_string()),
                async_io: false,
                encryption: Some(encryption(KEY)),
                vfs: turso_sdk_kit::IoBackend::Default,
                io: Some(io.clone()),
                db_file: None,
                page_codec: None,
                open_flags: OpenFlags::default(),
            });
        io.fault_after("", QueuedIoOpKind::Pread, allowed_reads);
        let result = kept.open();
        io.clear_fault();
        if result.is_ok() {
            break;
        }

        let other = connect(&db, None).unwrap();
        execute_bounded(&other, &key_sql(KEY)).unwrap();
        assert_eq!(values(&other), expected(&[]), "{case}");
        drop(kept);
    }
}

/// A `PRAGMA hexkey` that the host keeps, and does not step, while its
/// unlock runs the open steps holds those steps. `PRAGMA hexkey` on another
/// connection then returns busy, as a statement does when another
/// connection holds a lock, and does not wait for the kept statement. When
/// the kept statement ends or is dropped, the other connection unlocks.
#[test]
fn a_kept_paused_unlock_makes_other_unlocks_busy() {
    let io = Arc::new(QueuedIo::new_with_io(Arc::new(turso_core::MemoryIO::new())));
    let env = Env::with_io(io.clone());
    create_encrypted(|| env.open_keyed(KEY), false);

    let mut busy = 0;
    for steps in 1.. {
        assert!(steps < 500, "the unlock never finished");
        let mut finished = false;
        for drop_kept in [false, true] {
            let case = format!("steps={steps} drop_kept={drop_kept}");
            let db = env.open().unwrap();
            let paused = connect(&db, None).unwrap();
            let other = connect(&db, None).unwrap();
            // The host steps the statement, runs one I/O request after each
            // step, and then keeps it without a step, reset or finalize.
            let mut kept = paused.prepare(key_sql(KEY)).unwrap();
            for _ in 0..steps {
                match kept.step().unwrap() {
                    StepResult::Done => {
                        finished = true;
                        break;
                    }
                    StepResult::IO => kept._io().step().unwrap(),
                    other => panic!("{case}: {other:?}"),
                }
            }
            match execute_bounded(&other, &key_sql(KEY)) {
                Ok(()) => {}
                Err(LimboError::Busy) => {
                    busy += 1;
                    assert!(other.is_locked(), "{case}");
                }
                Err(err) => panic!("{case}: {err}"),
            }
            if drop_kept {
                drop(kept);
            } else {
                kept.run_ignore_rows().unwrap();
                assert_eq!(values(&paused), expected(&[]), "{case}");
            }
            execute_bounded(&other, &key_sql(KEY)).unwrap();
            assert_eq!(values(&other), expected(&[]), "{case}");
        }
        if finished {
            break;
        }
    }
    assert!(busy > 0, "no kept statement held the open steps");
}

/// The most steps that a statement or a connect of these tests takes. An
/// unlock that waits forever then fails the test, and does not hang it.
const MAX_STEPS: usize = 100_000;

/// Runs `sql` on `conn` to its end, as `Statement::run_ignore_rows` does,
/// in at most `MAX_STEPS` steps.
#[track_caller]
fn execute_bounded(conn: &Arc<Connection>, sql: &str) -> turso_core::Result<()> {
    let mut statement = conn.prepare(sql)?;
    for _ in 0..MAX_STEPS {
        match statement.step()? {
            StepResult::Done => return Ok(()),
            StepResult::Row => {}
            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                statement._io().step()?
            }
            StepResult::Interrupt | StepResult::Busy => return Err(LimboError::Busy),
        }
    }
    panic!("{sql} did not finish in {MAX_STEPS} steps");
}

/// Connects to `db` with `hexkey`, as `connect` does, in at most
/// `MAX_STEPS` steps.
#[track_caller]
fn connect_bounded(db: &Arc<Database>, hexkey: &str) -> Arc<Connection> {
    let mut state = ConnectAsyncState::new();
    for _ in 0..MAX_STEPS {
        let opts = ConnectOpts::new(SessionRole::Superuser)
            .with_encryption_key(Some(EncryptionKey::from_hex_string(hexkey).unwrap()));
        match db.connect_async(opts, &mut state).unwrap() {
            IOResult::Done(conn) => return conn,
            IOResult::IO(io) => io.wait(db.io.as_ref()).unwrap(),
        }
    }
    panic!("the connect did not finish in {MAX_STEPS} steps");
}

/// A keyed open that finds the locked database in the registry unlocks it
/// through the IO of the open that registered it. An open with another IO
/// object, as each handle of the SDK kit has, cannot run that I/O, so the
/// unlock waits on the IO of the database, and the open does not wait
/// forever.
#[test]
fn keyed_open_with_another_io_unlocks_the_database() {
    let platform: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let env = Env::with_io(Arc::new(QueuedIo::new_with_io(platform)));
    create_encrypted(|| env.open_keyed(KEY), true);
    let db = env.open().unwrap();
    assert!(db.is_locked());

    let platform: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let io: Arc<dyn IO> = Arc::new(QueuedIo::new_with_io(platform));
    let file = io.open_file(&env.path, OpenFlags::default(), true).unwrap();
    let options = options()
        .encryption(encryption(KEY))
        .storage(Arc::new(DatabaseFile::new(file)));
    let mut state = OpenDbAsyncState::new();
    let mut opened = None;
    for _ in 0..MAX_STEPS {
        match Database::open_async(&mut state, io.clone(), &env.path, &options).unwrap() {
            IOResult::Done(db) => {
                opened = Some(db);
                break;
            }
            IOResult::IO(completion) => {
                // Wait as `Database::open` does, with the IO of this open,
                // but for a bounded number of steps.
                for _ in 0..MAX_STEPS {
                    if completion.finished() {
                        break;
                    }
                    io.step().unwrap();
                }
                assert!(
                    completion.finished(),
                    "the open waits for I/O that its IO does not run"
                );
            }
        }
    }
    let opened = opened.expect("the open did not finish");
    assert!(Arc::ptr_eq(&opened, &db));
    assert!(!db.is_locked());
    let conn = connect(&db, Some(KEY)).unwrap();
    assert_eq!(values(&conn), expected(&[]));
}

/// ATTACH with the key in its URI unlocks a database that an open without a
/// key left locked, as an open with the key does, and the other connections
/// stay locked. ATTACH with a wrong key or without a key returns an error,
/// leaves no attachment, changes no file and keeps the database locked.
#[test]
fn attach_with_the_key_unlocks_a_locked_database() {
    for checkpoint in [true, false] {
        let env = Env::new();
        create_encrypted(|| env.open_keyed(KEY), checkpoint);
        let main = Database::open(env.io.clone(), &env.path_of("main.db"), options()).unwrap();
        let main = connect(&main, None).unwrap();
        let locked = env.open().unwrap();
        let waiting = connect(&locked, None).unwrap();
        let attach = |hexkey: &str| {
            format!(
                "ATTACH 'file:{}?cipher={CIPHER}&hexkey={hexkey}' AS enc",
                env.path
            )
        };
        let files = env.files();

        for (sql, message) in [
            (attach(OTHER_KEY), "Decryption failed for page=1"),
            (
                format!("ATTACH '{}' AS enc", env.path),
                "requires an encryption key",
            ),
        ] {
            let error = main.execute(&sql).unwrap_err().to_string();
            assert!(error.contains(message), "{sql}: {error}");
            assert!(locked.is_locked());
        }
        let databases: Vec<(i64, String, String)> = main.exec_rows("PRAGMA database_list");
        assert_eq!(databases.len(), 1, "{databases:?}");
        assert_eq!(env.files(), files);

        main.execute(attach(KEY)).unwrap();
        assert!(!locked.is_locked());
        let rows: Vec<(String,)> = main.exec_rows("SELECT v FROM enc.t ORDER BY rowid");
        let rows: Vec<String> = rows.into_iter().map(|(value,)| value).collect();
        assert_eq!(rows, expected(&[]));
        main.execute("INSERT INTO enc.t VALUES ('attached')")
            .unwrap();
        // The other connections still need their key.
        assert_locked(&waiting);
        assert_locked(&connect(&locked, None).unwrap());
        waiting.execute(key_sql(KEY)).unwrap();
        assert_eq!(values(&waiting), expected(&["attached"]));
    }
}

/// `EXPLAIN PRAGMA hexkey` and a prepared `PRAGMA hexkey` that does not run
/// do not unlock the connection. A statement prepared while the connection
/// was locked runs with the key after the unlock.
#[test]
fn only_a_pragma_hexkey_that_runs_unlocks() {
    let env = Env::new();
    create_encrypted(|| env.open_keyed(KEY), true);
    let db = env.open().unwrap();
    let conn = connect(&db, None).unwrap();
    conn.prepare(format!("EXPLAIN {}", key_sql(KEY)))
        .unwrap()
        .run_collect_rows()
        .unwrap();
    drop(conn.prepare(key_sql(KEY)).unwrap());
    assert_locked(&conn);

    let mut prepared = conn.prepare(key_sql(KEY)).unwrap();
    conn.execute(key_sql(KEY)).unwrap();
    prepared.run_ignore_rows().unwrap();
    assert_eq!(values(&conn), expected(&[]));
}

/// The unlock loads the ANALYZE stats, as a connection with the key does,
/// and leaves no transaction open, so a write after it is committed.
#[test]
fn unlock_with_analyze_stats() {
    unlock_with_analyze_stats_in(false);
}

/// In MVCC mode, a stats read that ran inside `PRAGMA hexkey` left its
/// transaction open: the writes after the unlock returned Ok and were lost
/// at close.
#[test]
fn mvcc_unlock_with_analyze_stats() {
    unlock_with_analyze_stats_in(true);
}

/// Unlocks a database that has ANALYZE stats, once with an I/O that
/// completes each request when it is submitted, and once with an I/O that
/// completes it later. The stats are read after `PRAGMA hexkey` ends, as
/// after ANALYZE.
fn unlock_with_analyze_stats_in(mvcc: bool) {
    for late_io in [false, true] {
        let platform: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
        let env = if late_io {
            Env::with_io(Arc::new(QueuedIo::new_with_io(platform)))
        } else {
            Env::with_io(platform)
        };
        {
            let db = env.open_keyed(KEY).unwrap();
            let conn = connect(&db, Some(KEY)).unwrap();
            if mvcc {
                conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
            }
            conn.execute("CREATE TABLE t(v TEXT)").unwrap();
            conn.execute("CREATE INDEX t_v ON t(v)").unwrap();
            for row in ROWS {
                conn.execute(format!("INSERT INTO t VALUES ('{row}')"))
                    .unwrap();
            }
            conn.execute("ANALYZE").unwrap();
            conn.close().unwrap();
        }
        let db = env.open().unwrap();
        let conn = connect(&db, None).unwrap();
        assert_locked(&conn);
        conn.execute(key_sql(KEY)).unwrap();
        let row_count = conn
            .current_schema()
            .analyze_stats
            .table_stats(NamespaceId::ROOT, "t")
            .and_then(|stats| stats.row_count);
        assert_eq!(row_count, Some(ROWS.len() as u64), "late_io={late_io}");

        conn.execute("INSERT INTO t VALUES ('after unlock')")
            .unwrap();
        let other = connect(&db, Some(KEY)).unwrap();
        assert_eq!(
            values(&other),
            expected(&["after unlock"]),
            "late_io={late_io}"
        );
        assert_eq!(
            conn.get_tx_state(),
            TransactionState::None,
            "late_io={late_io}"
        );
        let rows: Vec<(String,)> = conn.exec_rows("SELECT v FROM t WHERE v = 'second secret'");
        assert_eq!(rows, [("second secret".to_string(),)]);
        other.close().unwrap();
        conn.close().unwrap();
        drop(db);

        let db = env.open_keyed(KEY).unwrap();
        let conn = connect(&db, Some(KEY)).unwrap();
        assert_eq!(
            values(&conn),
            expected(&["after unlock"]),
            "late_io={late_io}"
        );
    }
}

/// A read-only open without a key unlocks, and stays read-only.
#[test]
fn read_only_open_unlocks_and_stays_read_only() {
    let env = Env::new();
    create_encrypted(|| env.open_keyed(KEY), true);
    let db = Database::open(
        env.io.clone(),
        &env.path,
        options().flags(OpenFlags::ReadOnly),
    )
    .unwrap();
    let conn = connect(&db, None).unwrap();
    assert_locked(&conn);
    conn.execute(key_sql(KEY)).unwrap();
    assert_eq!(values(&conn), expected(&[]));
    assert!(conn.execute("INSERT INTO t VALUES ('refused')").is_err());
}

/// Without the encryption feature, an open without a key fails as before.
#[test]
fn keyless_open_without_the_encryption_feature_fails() {
    let env = Env::new();
    create_encrypted(|| env.open_keyed(KEY), true);
    let error = Database::open(
        env.io.clone(),
        &env.path,
        OpenOptions::new(Arc::new(SqliteDialect)),
    )
    .err()
    .unwrap();
    assert!(matches!(error, LimboError::NotADB), "{error}");
}
