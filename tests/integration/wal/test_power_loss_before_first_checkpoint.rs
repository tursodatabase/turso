//! Regression test for https://github.com/tursodatabase/turso/issues/7995
//!
//! With `synchronous=FULL`, every committed transaction is fsync-acknowledged
//! to the `-wal` file before the commit returns. If the process crashes (power
//! loss) before the *first* checkpoint, the committed data exists only in the
//! `-wal`. Recovery must replay that durable `-wal` on reopen — otherwise the
//! whole first WAL epoch of committed transactions is silently lost.
//!
//! The fix keeps the invariant SQLite guarantees: a WAL only ever exists next
//! to a database file with at least one page, because page 1 is fsync'd to
//! the main file before the first WAL commit can fsync frames. So the crash
//! image always has a non-empty main file, and ordinary WAL replay recovers
//! the committed data. The flip side is that a WAL next to an
//! *empty* database file does not belong to it, and is thrown away on open
//! the way SQLite throws it away.
//!
//! The crash model is the shared [`crate::unreliable_io::UnreliableIo`]:
//! writes only become durable when the file is fsync'd. After the "crash",
//! only the fsync-acknowledged bytes of each file are materialized on disk,
//! and the database is reopened with the regular platform IO. All committed
//! rows must be recovered.

use asserting::prelude::*;
use std::sync::Arc;

use turso_core::storage::sqlite3_ondisk::{checksum_wal, WalHeader, WAL_HEADER_SIZE, WAL_MAGIC_LE};
use turso_core::{ConnectOpts, Database, DatabaseOpts, OpenFlags, PlatformIO, IO};
use turso_sqlite::SqliteDialect;

use super::test_checkpoint::shared_wal_test_io;
use crate::common::limbo_exec_rows;
use crate::unreliable_io::UnreliableIo;
use turso_core::SessionRole;

/// Committed (fsync-acknowledged) transactions must survive power loss even
/// when the crash happens before the first checkpoint, i.e. while the data
/// only exists in the `-wal` file.
#[test]
fn test_committed_wal_survives_power_loss_before_first_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("crash.db");
    let db_path_str = db_path.to_str().unwrap().to_string();

    let io = Arc::new(UnreliableIo::new());

    // Phase 1: commit 10 transactions with synchronous=FULL, never checkpoint.
    {
        let db = Database::open_file(io.clone(), &db_path_str, Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        limbo_exec_rows(&conn, "PRAGMA synchronous=FULL");
        limbo_exec_rows(&conn, "CREATE TABLE t(x)");
        for i in 0..10 {
            // Autocommit: each INSERT is its own committed transaction whose
            // WAL frames are fsync'd before the commit returns.
            limbo_exec_rows(&conn, &format!("INSERT INTO t VALUES ({i})"));
        }
        // Crash here: no clean shutdown, no checkpoint. The Database/Connection
        // are intentionally leaked so no close-time cleanup runs.
        std::mem::forget(conn);
        std::mem::forget(db);
    }

    // Phase 2: materialize only the fsync-acknowledged bytes of every file,
    // exactly what a power loss would leave on disk.
    let durable = io.durable_files();
    let wal_path = format!("{db_path_str}-wal");
    // synchronous=FULL commits must have fsync'd frames into the -wal.
    let durable_wal = durable.get(&wal_path).map(|bytes| bytes.len()).unwrap_or(0);
    assert_that!(durable_wal).is_greater_than(0);
    for (path, bytes) in &durable {
        std::fs::write(path, bytes).unwrap();
    }

    // Phase 3: reopen the crashed image with the regular platform IO and
    // verify that recovery replays the durable WAL.
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let db = Database::open_file(io, &db_path_str, Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    // All 10 committed, fsync-acknowledged transactions must come back from
    // the WAL after a crash before the first checkpoint.
    assert_that!(limbo_exec_rows(&conn, "SELECT count(*) FROM t")).is_equal_to(vec![row![10]]);
}

/// SQLite guarantees that a WAL never exists next to an empty main database
/// file: creating a database in WAL mode commits page 1 to the main file
/// before any WAL frame. SQLite relies on that invariant —
/// `pagerOpenWalIfPresent()` deletes a WAL it finds next to a zero-page
/// database — so if we ever left a pre-first-checkpoint crash image with a
/// 0-byte main file, stock SQLite would silently destroy all committed data.
///
/// Verify that we keep the same invariant: after a power loss before the
/// first checkpoint, the durable main database file already holds page 1, and
/// SQLite itself can open the crash image and read every committed row.
#[test]
fn test_page1_is_durable_in_main_file_before_first_wal_commit() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("crash.db");
    let db_path_str = db_path.to_str().unwrap().to_string();

    let io = Arc::new(UnreliableIo::new());

    // Commit transactions with synchronous=FULL, never checkpoint, "crash".
    {
        let db = Database::open_file(io.clone(), &db_path_str, Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        limbo_exec_rows(&conn, "PRAGMA synchronous=FULL");
        limbo_exec_rows(&conn, "CREATE TABLE t(x)");
        for i in 0..10 {
            limbo_exec_rows(&conn, &format!("INSERT INTO t VALUES ({i})"));
        }
        std::mem::forget(conn);
        std::mem::forget(db);
    }

    // Only fsync-acknowledged bytes survive the power loss.
    let durable = io.durable_files();
    let durable_db = durable
        .get(&db_path_str)
        .map(|bytes| bytes.len())
        .unwrap_or(0);
    // Page 1 must be durable in the main database file before the first WAL
    // commit. A WAL next to a 0-byte database file is a state SQLite deletes
    // the WAL for.
    assert_that!(durable_db).is_at_least(4096);
    for (path, bytes) in &durable {
        std::fs::write(path, bytes).unwrap();
    }

    // Stock SQLite must be able to open the crash image and recover every
    // committed transaction from the WAL.
    let sqlite = rusqlite::Connection::open(&db_path).unwrap();
    let count: i64 = sqlite
        .query_row("SELECT count(*) FROM t", [], |row| row.get(0))
        .unwrap();
    // SQLite must recover every committed transaction from the crash image.
    assert_that!(count).is_equal_to(10);
}

/// A WAL that holds frames next to a database file with zero pages does not
/// belong to it: page 1 is fsync'd to the main file before the first WAL
/// commit, so no crash can produce that state. It happens when a user deletes
/// the database file to reset it but forgets the `-wal`. Replaying such a WAL
/// would splice a dead database's pages into the new one once it grows past
/// zero pages, so the WAL is thrown away and the database opens empty —
/// exactly what SQLite's `pagerOpenWalIfPresent()` does, which the test
/// checks against stock SQLite on the same pair of files.
#[test]
fn test_orphan_wal_of_an_empty_database_is_discarded_like_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let source_path = dir.path().join("source.db");
    let source_path_str = source_path.to_str().unwrap().to_string();

    // Commit data that still sits in the WAL (no checkpoint: leak the
    // connection so no close-time cleanup runs) and materialize the files.
    let io = Arc::new(UnreliableIo::new());
    {
        let db =
            Database::open_file(io.clone(), &source_path_str, Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        limbo_exec_rows(&conn, "PRAGMA synchronous=FULL");
        limbo_exec_rows(&conn, "CREATE TABLE t(x)");
        limbo_exec_rows(&conn, "INSERT INTO t VALUES (1)");
        std::mem::forget(conn);
        std::mem::forget(db);
    }
    for (path, bytes) in &io.durable_files() {
        std::fs::write(path, bytes).unwrap();
    }
    // The committed data must sit in the -wal.
    let source_wal = std::fs::read(format!("{source_path_str}-wal")).unwrap();
    assert_that!(&source_wal).is_not_empty();

    // Copy the WAL next to a database file that does not exist, which is what
    // a user leaves behind by deleting the `.db` to reset the database and
    // forgetting the `-wal`. Copies keep the leaked handles of the phase above
    // away from the files under test.
    let orphan_wal = |name: &str| -> (String, std::path::PathBuf) {
        let db_path = dir.path().join(format!("{name}.db"));
        let wal_path = dir.path().join(format!("{name}.db-wal"));
        std::fs::write(&wal_path, &source_wal).unwrap();
        (db_path.to_str().unwrap().to_string(), wal_path)
    };

    // Turso discards the orphan WAL and opens the database empty.
    let (turso_db_path, turso_wal_path) = orphan_wal("turso_reset");
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let db = Database::open_file(io, &turso_db_path, Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let rows = limbo_exec_rows(&conn, "SELECT count(*) FROM sqlite_schema");
    assert_eq!(
        rows,
        vec![vec![rusqlite::types::Value::Integer(0)]],
        "the orphan WAL must not be replayed into the fresh database"
    );
    // The orphan frames are gone for good: the WAL file is deleted and
    // immediately recreated empty by the open that follows the deletion.
    assert_eq!(
        std::fs::metadata(&turso_wal_path).unwrap().len(),
        0,
        "the orphan frames must be gone so they cannot come back"
    );

    // A read-only open also refuses to replay the orphan WAL, but writes
    // nothing: it leaves both files exactly as they are.
    let (ro_db_path, ro_wal_path) = orphan_wal("turso_reset_readonly");
    std::fs::write(&ro_db_path, b"").unwrap();
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let db = Database::open_file_with_flags(
        io,
        &ro_db_path,
        OpenFlags::ReadOnly,
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let rows = limbo_exec_rows(&conn, "SELECT count(*) FROM sqlite_schema");
    assert_eq!(
        rows,
        vec![vec![rusqlite::types::Value::Integer(0)]],
        "a read-only open must not replay the orphan WAL either"
    );
    assert_eq!(
        std::fs::metadata(&ro_wal_path).unwrap().len(),
        source_wal.len() as u64,
        "a read-only open must leave the WAL file untouched"
    );

    // Stock SQLite, given the same files, behaves the same way.
    let (sqlite_db_path, sqlite_wal_path) = orphan_wal("sqlite_reset");
    let sqlite = rusqlite::Connection::open(&sqlite_db_path).unwrap();
    let count: i64 = sqlite
        .query_row("SELECT count(*) FROM sqlite_schema", [], |row| row.get(0))
        .unwrap();
    // SQLite also opens the database empty and deletes the orphan WAL.
    assert_that!(count).is_zero();
    assert_that!(sqlite_wal_path.exists()).is_false();
}

/// SQLite deletes a WAL next to a database file with zero pages and does not
/// look into it. Turso must also discard such a WAL if it has no valid frame.
/// A WAL that has only a header is important: if its page size stays in use,
/// the first write of the new database panics.
#[test]
fn test_invalid_wal_of_an_empty_database_is_discarded_like_sqlite() {
    let header_with_page_size_512 = wal_header_with_page_size(512);
    for (name, wal) in [
        ("header", &header_with_page_size_512[..]),
        ("garbage", &[0xab; 100][..]),
        ("short", &[0xab; 5][..]),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let files = |engine: &str| {
            let db_path = dir.path().join(format!("{engine}.db"));
            let wal_path = dir.path().join(format!("{engine}.db-wal"));
            std::fs::write(&db_path, b"").unwrap();
            std::fs::write(&wal_path, wal).unwrap();
            (db_path, wal_path)
        };

        let (sqlite_db_path, sqlite_wal_path) = files("sqlite");
        let sqlite = rusqlite::Connection::open(&sqlite_db_path).unwrap();
        let count: i64 = sqlite
            .query_row("SELECT count(*) FROM sqlite_schema", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 0, "{name}");
        assert!(!sqlite_wal_path.exists(), "{name}");

        let (db_path, wal_path) = files("turso");
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
        let db =
            Database::open_file(io, db_path.to_str().unwrap(), Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        assert_eq!(std::fs::metadata(&wal_path).unwrap().len(), 0, "{name}");

        limbo_exec_rows(&conn, "CREATE TABLE t(x)");
        limbo_exec_rows(&conn, "INSERT INTO t VALUES (1)");
        // SQLite must be able to read the new database and its new WAL.
        let copy = dir.path().join("copy.db");
        std::fs::copy(&db_path, &copy).unwrap();
        std::fs::copy(&wal_path, dir.path().join("copy.db-wal")).unwrap();
        let sqlite = rusqlite::Connection::open(&copy).unwrap();
        let count: i64 = sqlite
            .query_row("SELECT count(*) FROM t", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 1, "{name}");
    }
}

/// A WAL that has a valid header but no committed frame has no content. The
/// next write must start a new WAL with the page size of the database file and
/// not with the page size of the old header, as in SQLite.
#[test]
fn test_wal_without_committed_frames_does_not_set_the_page_size() {
    // The bytes after the header are not a valid frame.
    for trailing_bytes in [0, 9000] {
        for wal_page_size in [512, 4096, 8192] {
            for multiprocess in [false, true] {
                let io: Arc<dyn IO> = if multiprocess {
                    shared_wal_test_io()
                } else {
                    Arc::new(PlatformIO::new().unwrap())
                };
                // On Windows, only the IOCP backend supports multiprocess access.
                if multiprocess && !io.supports_shared_wal_coordination() {
                    continue;
                }
                let name = format!(
                    "page size {wal_page_size}, {trailing_bytes} bytes after the header, \
                     multiprocess {multiprocess}"
                );
                let dir = tempfile::tempdir().unwrap();
                let db_path = dir.path().join("test.db");
                let wal_path = dir.path().join("test.db-wal");
                let sqlite = rusqlite::Connection::open(&db_path).unwrap();
                sqlite
                    .execute_batch(
                        "PRAGMA page_size = 4096; PRAGMA journal_mode = WAL;
                         CREATE TABLE t(x); INSERT INTO t VALUES (1);",
                    )
                    .unwrap();
                drop(sqlite);
                let mut wal = wal_header_with_page_size(wal_page_size).to_vec();
                wal.resize(wal.len() + trailing_bytes, 0xab);
                std::fs::write(&wal_path, wal).unwrap();

                let db = Database::open_file_with_flags(
                    io,
                    db_path.to_str().unwrap(),
                    OpenFlags::default(),
                    DatabaseOpts::new().with_multiprocess_wal(multiprocess),
                    None,
                    Arc::new(SqliteDialect),
                )
                .unwrap();
                let conn = db
                    .connect(ConnectOpts::new(SessionRole::Superuser))
                    .unwrap();
                limbo_exec_rows(&conn, "CREATE TABLE z(y)");
                limbo_exec_rows(&conn, "INSERT INTO z SELECT x FROM t");

                let copy = dir.path().join("copy.db");
                std::fs::copy(&db_path, &copy).unwrap();
                std::fs::copy(&wal_path, dir.path().join("copy.db-wal")).unwrap();
                let sqlite = rusqlite::Connection::open(&copy).unwrap();
                let count: i64 = sqlite
                    .query_row("SELECT count(*) FROM z JOIN t ON x = y", [], |row| {
                        row.get(0)
                    })
                    .unwrap();
                assert_eq!(count, 1, "{name}");
            }
        }
    }
}

/// A valid WAL header without frames.
fn wal_header_with_page_size(page_size: u32) -> [u8; WAL_HEADER_SIZE] {
    let mut header = [0u8; WAL_HEADER_SIZE];
    header[0..4].copy_from_slice(&WAL_MAGIC_LE.to_be_bytes());
    header[4..8].copy_from_slice(&3007000u32.to_be_bytes());
    header[8..12].copy_from_slice(&page_size.to_be_bytes());
    header[16..24].copy_from_slice(b"saltsalt");
    let (c1, c2) = checksum_wal(
        &header[..24],
        &WalHeader::default(),
        (0, 0),
        cfg!(target_endian = "little"),
    );
    header[24..28].copy_from_slice(&c1.to_be_bytes());
    header[28..32].copy_from_slice(&c2.to_be_bytes());
    header
}
