use crate::common::{do_flush, limbo_exec_rows, sqlite_exec_rows, ExecRows, TempDatabase};
use crate::unreliable_io::UnreliableIo;
use anyhow::Context;
use asserting::prelude::*;
use rusqlite::params;
use rusqlite::Connection as RusqliteConnection;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;
use turso_core::{ConnectOpts, Database, DatabaseOpts, OpenFlags, SessionRole};
use turso_sqlite::SqliteDialect;

const PAGE_SIZE_OFFSET: u64 = 16;
const RESERVED_SPACE_OFFSET: u64 = 20;

fn attach_enabled_db(opts: DatabaseOpts) -> TempDatabase {
    TempDatabase::builder()
        .with_opts(opts.with_encryption(true).with_attach(true))
        .build()
}

fn read_header_page_size(path: &Path) -> anyhow::Result<u16> {
    let mut file = File::open(path)?;
    file.seek(SeekFrom::Start(PAGE_SIZE_OFFSET))?;
    let mut buf = [0u8; 2];
    file.read_exact(&mut buf)?;
    Ok(u16::from_be_bytes(buf))
}

fn read_header_reserved_space(path: &Path) -> anyhow::Result<u8> {
    let mut file = File::open(path)?;
    file.seek(SeekFrom::Start(RESERVED_SPACE_OFFSET))?;
    let mut buf = [0u8; 1];
    file.read_exact(&mut buf)?;
    Ok(buf[0])
}

fn checkpoint_attached_database(
    conn: &std::sync::Arc<turso_core::Connection>,
    db: &TempDatabase,
    alias: &str,
) -> anyhow::Result<()> {
    do_flush(conn, db)?;
    let pragma = format!("PRAGMA {alias}.wal_checkpoint(TRUNCATE)");
    let _ = limbo_exec_rows(conn, &pragma);
    do_flush(conn, db)?;
    Ok(())
}

#[test]
fn test_attached_wal_commit_uses_attached_synchronous_mode() -> anyhow::Result<()> {
    const MAIN_PATH: &str = "attached-wal-sync-main.db";
    const AUX_PATH: &str = "attached-wal-sync-aux.db";

    let io = Arc::new(UnreliableIo::new());
    let conn = open_unreliable_attached_database(io.clone(), MAIN_PATH)?;
    conn.execute("PRAGMA main.synchronous=OFF")?;
    conn.execute(format!("ATTACH '{AUX_PATH}' AS aux"))?;
    conn.execute("CREATE TABLE aux.t(id INTEGER PRIMARY KEY)")?;
    io.mark_all_durable();

    conn.execute("INSERT INTO aux.t VALUES (1)")?;

    assert!(
        !io.has_unsynced_writes(&format!("{AUX_PATH}-wal")),
        "an attached WAL commit must fsync using aux.synchronous=FULL"
    );

    io.mark_all_durable();
    conn.execute("PRAGMA main.synchronous=FULL")?;
    conn.execute("PRAGMA aux.synchronous=OFF")?;
    conn.execute("INSERT INTO aux.t VALUES (2)")?;
    assert!(
        io.has_unsynced_writes(&format!("{AUX_PATH}-wal")),
        "aux.synchronous=OFF must not inherit main's FULL fsync"
    );
    Ok(())
}

#[test]
fn test_attached_checkpoint_uses_attached_synchronous_mode() -> anyhow::Result<()> {
    const MAIN_PATH: &str = "attached-checkpoint-sync-main.db";
    const AUX_PATH: &str = "attached-checkpoint-sync-aux.db";

    let io = Arc::new(UnreliableIo::new());
    let conn = open_unreliable_attached_database(io.clone(), MAIN_PATH)?;
    conn.execute("PRAGMA main.synchronous=OFF")?;
    conn.execute(format!("ATTACH '{AUX_PATH}' AS aux"))?;
    conn.execute("CREATE TABLE aux.t(id INTEGER PRIMARY KEY)")?;
    conn.execute("INSERT INTO aux.t VALUES (1)")?;
    io.mark_all_durable();

    assert_that!(limbo_exec_rows(&conn, "PRAGMA aux.wal_checkpoint(PASSIVE)"))
        .described_as("the aux checkpoint must backfill WAL frames")
        .single_element()
        .satisfies(|row| {
            matches!(
                row.as_slice(),
                [
                    rusqlite::types::Value::Integer(0),
                    rusqlite::types::Value::Integer(_),
                    rusqlite::types::Value::Integer(backfilled),
                ] if *backfilled > 0
            )
        });
    assert!(
        !io.has_unsynced_writes(AUX_PATH),
        "the aux checkpoint must fsync using aux.synchronous=FULL"
    );
    Ok(())
}

#[test]
fn test_attached_mvcc_checkpoint_uses_attached_passive_setting() -> anyhow::Result<()> {
    let db = TempDatabase::builder()
        .with_opts(
            DatabaseOpts::new()
                .with_attach(true)
                .with_experimental_mvcc_passive_checkpoint(true),
        )
        .with_mvcc(true)
        .build();
    let conn = db.connect_limbo();
    conn.execute("PRAGMA main.wal_checkpoint(PASSIVE)")?;

    let aux_path = db.path.with_extension("attach_mvcc_checkpoint_mode.db");
    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;

    let error = conn
        .execute("PRAGMA aux.wal_checkpoint(PASSIVE)")
        .unwrap_err()
        .to_string();
    assert_eq!(
        error,
        "PASSIVE checkpoint requires experimental_mvcc_passive_checkpoint"
    );
    Ok(())
}

#[test]
fn test_attached_mvcc_auto_checkpoint_uses_attached_pager_and_sync_mode() -> anyhow::Result<()> {
    const MAIN_PATH: &str = "attached-mvcc-checkpoint-main.db";
    const AUX_PATH: &str = "attached-mvcc-checkpoint-aux.db";

    let io = Arc::new(UnreliableIo::new());
    let conn = open_unreliable_attached_database(io.clone(), MAIN_PATH)?;
    conn.execute("PRAGMA journal_mode=mvcc")?;
    conn.execute("PRAGMA main.synchronous=OFF")?;
    conn.execute(format!("ATTACH '{AUX_PATH}' AS aux"))?;
    conn.execute("CREATE TABLE aux.t(id INTEGER PRIMARY KEY)")?;
    conn.execute("PRAGMA aux.wal_checkpoint(TRUNCATE)")?;

    let aux_db = Database::open_file_with_flags(
        io.clone(),
        AUX_PATH,
        OpenFlags::default(),
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )
    .context("look up attached database")?;
    aux_db
        .get_mv_store()
        .as_ref()
        .expect("attached database must use MVCC")
        .set_checkpoint_threshold(0);
    io.mark_all_durable();
    let before = io.durable_files();

    conn.execute("INSERT INTO aux.t VALUES (1)")?;

    let after = io.durable_files();
    assert_eq!(
        after.get(MAIN_PATH),
        before.get(MAIN_PATH),
        "an attached MVCC checkpoint must not write the main database"
    );
    assert_ne!(
        after.get(AUX_PATH),
        before.get(AUX_PATH),
        "an attached MVCC checkpoint must write and fsync the attached database"
    );
    let aux_log_path = format!("{AUX_PATH}-log");
    assert_ne!(
        after.get(&aux_log_path),
        before.get(&aux_log_path),
        "an attached MVCC commit must fsync using aux.synchronous=FULL"
    );
    Ok(())
}

fn open_unreliable_attached_database(
    io: Arc<UnreliableIo>,
    path: &str,
) -> anyhow::Result<Arc<turso_core::Connection>> {
    let db = Database::open_file_with_flags(
        io,
        path,
        OpenFlags::default(),
        DatabaseOpts::new().with_attach(true),
        None,
        Arc::new(SqliteDialect),
    )?;
    Ok(db.connect(ConnectOpts::new(SessionRole::Superuser))?)
}

#[turso_macros::test]
fn test_attached_schema_refreshes_after_other_connection_create(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let aux_path = tmp_db
        .path
        .parent()
        .unwrap()
        .join("attach_schema_refresh.db")
        .to_string_lossy()
        .to_string();

    let conn1 = tmp_db.connect_limbo();
    let conn2 = tmp_db.connect_limbo();

    conn1.execute(format!("ATTACH '{aux_path}' AS aux"))?;
    conn2.execute(format!("ATTACH '{aux_path}' AS aux"))?;

    conn1.execute("CREATE TABLE aux.bootstrap (x INTEGER)")?;

    // Populate conn2's attached-schema cache before conn1 adds another table.
    let _ = limbo_exec_rows(&conn2, "SELECT * FROM aux.bootstrap");

    conn1.execute("CREATE TABLE aux.created_later (y INTEGER)")?;
    conn1.execute("INSERT INTO aux.created_later VALUES (1)")?;

    assert_that!(limbo_exec_rows(&conn2, "SELECT y FROM aux.created_later"))
        .described_as("conn2 should see the newly created attached table")
        .is_equal_to(vec![row![1]]);

    Ok(())
}

#[turso_macros::test]
fn test_attached_write_does_not_upgrade_stale_main_snapshot(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let aux_path = tmp_db.path.with_extension("attach_busy_snapshot.db");
    let conn1 = tmp_db.connect_limbo();
    let conn2 = tmp_db.connect_limbo();

    conn1.execute("CREATE TABLE main_t(x INTEGER)")?;
    conn1.execute("INSERT INTO main_t VALUES (1)")?;
    conn1.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn2.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn1.execute("CREATE TABLE aux.t(x INTEGER)")?;
    conn1.execute("CREATE INDEX aux.t_x ON t(x)")?;
    conn1.execute("INSERT INTO aux.t VALUES (1)")?;

    conn1.execute("BEGIN")?;
    assert_that!(limbo_exec_rows(&conn1, "SELECT x FROM main_t")).is_equal_to(vec![row![1]]);

    conn2
        .execute("UPDATE main_t SET x = 2")
        .context("update main")?;
    conn2
        .execute("UPDATE aux.t SET x = 2")
        .context("update aux")?;

    conn1
        .execute("DELETE FROM aux.t")
        .context("delete from aux")?;
    assert_that!(limbo_exec_rows(
        &conn1,
        "SELECT x FROM aux.t INDEXED BY t_x"
    ))
    .is_empty();
    assert_that!(limbo_exec_rows(&conn1, "SELECT x FROM main_t")).is_equal_to(vec![row![1]]);
    conn1.execute("ROLLBACK")?;
    assert_that!(limbo_exec_rows(
        &conn1,
        "SELECT x FROM aux.t INDEXED BY t_x"
    ))
    .is_equal_to(vec![row![2]]);
    Ok(())
}

/// VACUUM INTO an empty file that is attached on the same connection must
/// leave the attached schema usable, with or without tables in the copy.
#[turso_macros::test]
fn test_vacuum_into_attached_empty_file(_tmp_db: TempDatabase) -> anyhow::Result<()> {
    let db = attach_enabled_db(DatabaseOpts::new());
    let conn = db.connect_limbo();

    let empty_main_path = db.path.with_extension("vacuum_empty_main.db");
    conn.execute(format!(
        "ATTACH '{}' AS empty_copy",
        empty_main_path.display()
    ))?;
    conn.execute("PRAGMA user_version = 3")?;
    conn.execute(format!("VACUUM INTO '{}'", empty_main_path.display()))?;
    assert_that!(limbo_exec_rows(&conn, "PRAGMA empty_copy.user_version"))
        .is_equal_to(vec![row![3]]);
    conn.execute("CREATE TABLE empty_copy.u(y)")?;
    assert_that!(limbo_exec_rows(&conn, "SELECT count(*) FROM empty_copy.u"))
        .is_equal_to(vec![row![0]]);

    let aux_path = db.path.with_extension("vacuum_aux.db");
    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn.execute("CREATE TABLE t(x)")?;
    conn.execute("INSERT INTO t VALUES (5)")?;
    conn.execute(format!("VACUUM INTO '{}'", aux_path.display()))?;
    assert_that!(limbo_exec_rows(&conn, "SELECT x FROM aux.t")).is_equal_to(vec![row![5]]);
    conn.execute("INSERT INTO aux.t VALUES (6)")?;
    assert_that!(limbo_exec_rows(&conn, "SELECT x FROM aux.t ORDER BY x"))
        .is_equal_to(vec![row![5], row![6]]);
    assert_that!(limbo_exec_rows(&conn, "PRAGMA aux.integrity_check"))
        .is_equal_to(vec![row!["ok"]]);
    Ok(())
}

#[turso_macros::test]
fn test_fresh_attach_inherits_main_page_size(_tmp_db: TempDatabase) -> anyhow::Result<()> {
    let db = attach_enabled_db(DatabaseOpts::new());
    let conn = db.connect_limbo();
    conn.execute("PRAGMA page_size = 8192")?;

    let aux_path = db.path.with_extension("attach_page_size.db");
    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn.execute("CREATE TABLE aux.t(x INTEGER)")?;
    checkpoint_attached_database(&conn, &db, "aux")?;

    assert_eq!(read_header_page_size(&aux_path)?, 8192);
    Ok(())
}

#[turso_macros::test]
fn test_fresh_attach_inherits_main_reserved_space(_tmp_db: TempDatabase) -> anyhow::Result<()> {
    const RESERVED_BYTES: u8 = 48;

    let db = attach_enabled_db(DatabaseOpts::new());
    let conn = db.connect_limbo();
    conn.set_reserved_bytes(RESERVED_BYTES)?;

    let aux_path = db.path.with_extension("attach_reserved_space.db");
    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn.execute("CREATE TABLE aux.t(x INTEGER)")?;
    checkpoint_attached_database(&conn, &db, "aux")?;

    assert_eq!(read_header_reserved_space(&aux_path)?, RESERVED_BYTES);
    Ok(())
}

#[turso_macros::test]
fn test_fresh_attach_from_legacy_main_respects_attached_reserved_space_minimum(
    _tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let temp_dir = TempDir::new()?;
    let main_path = temp_dir.path().join("legacy_main.db");
    let aux_path = temp_dir.path().join("legacy_aux.db");

    {
        let sqlite = RusqliteConnection::open(&main_path)?;
        sqlite.execute("CREATE TABLE main_t(x INTEGER)", ())?;
    }

    let db = TempDatabase::builder()
        .with_db_path(&main_path)
        .with_opts(DatabaseOpts::new().with_encryption(true).with_attach(true))
        .build();
    let conn = db.connect_limbo();

    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn.execute("CREATE TABLE aux.t(x INTEGER)")?;
    checkpoint_attached_database(&conn, &db, "aux")?;

    #[cfg(feature = "checksum")]
    assert_eq!(read_header_reserved_space(&aux_path)?, 8);
    #[cfg(not(feature = "checksum"))]
    assert_eq!(read_header_reserved_space(&aux_path)?, 0);

    Ok(())
}

#[turso_macros::test]
fn test_fresh_attach_inherits_mvcc_before_first_write(_tmp_db: TempDatabase) -> anyhow::Result<()> {
    let db = attach_enabled_db(DatabaseOpts::new());
    let conn = db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;

    let aux_path = db.path.with_extension("attach_mvcc.db");
    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn.execute("CREATE TABLE aux.t(x INTEGER)")?;
    conn.execute("INSERT INTO aux.t VALUES(1)")?;
    checkpoint_attached_database(&conn, &db, "aux")?;

    let aux_db = Database::open_file_with_flags(
        db.io.clone(),
        aux_path.to_str().unwrap(),
        OpenFlags::default(),
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )?;
    let aux_conn = aux_db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    assert!(aux_conn.mvcc_enabled());

    Ok(())
}

/// A fresh database attached to an MVCC database is an MVCC database, and
/// its pager has a WAL before the database is first written.
#[test]
fn test_fresh_mvcc_attach_installs_wal_before_bootstrap() -> anyhow::Result<()> {
    let db = attach_enabled_db(DatabaseOpts::new());
    let conn = db.connect_limbo();
    conn.execute("PRAGMA journal_mode = 'mvcc'")?;

    let aux_path = db.path.with_extension("attach_mvcc_wal.db");
    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;

    let (attached_db, pager) = conn.attached_database("aux").unwrap();
    assert!(attached_db.get_mv_store().is_some());
    assert!(
        pager.wal_shared_ptr().is_some(),
        "the attached pager has no WAL"
    );

    conn.execute("CREATE TABLE aux.t(x INTEGER)")?;
    conn.execute("INSERT INTO aux.t VALUES(1)")?;
    conn.execute("PRAGMA aux.wal_checkpoint(TRUNCATE)")?;
    Ok(())
}

#[test]
fn test_fresh_mvcc_attach_reuses_database_shared_wal() -> anyhow::Result<()> {
    let db = attach_enabled_db(DatabaseOpts::new());
    let conn = db.connect_limbo();
    conn.execute("PRAGMA journal_mode = 'mvcc'")?;

    let aux_path = db.path.with_extension("attach_mvcc_shared_wal.db");
    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn.execute("CREATE TABLE aux.t(x INTEGER)")?;
    conn.execute("INSERT INTO aux.t VALUES(1)")?;

    let (attached_db, pager) = conn.attached_database("aux").unwrap();
    let pager_shared_ptr = pager
        .wal_shared_ptr()
        .expect("the attached pager has no WAL");
    assert_eq!(pager_shared_ptr, attached_db.shared_wal_ptr());
    Ok(())
}

#[test]
fn test_ddl_in_one_transaction_changes_the_schema_in_place() -> anyhow::Result<()> {
    let db = attach_enabled_db(DatabaseOpts::new());
    let conn = db.connect_limbo();
    let aux_path = db.path.with_extension("attach_ddl_in_place.db");
    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;

    for name in ["main", "temp", "aux"] {
        conn.execute("BEGIN")?;
        // The first DDL copies the schema, which the committed schema still shares.
        conn.execute(format!("CREATE TABLE {name}.a(x)"))?;
        let private_schema = conn.schema_address(name);
        conn.execute(format!("CREATE TABLE {name}.b(x UNIQUE)"))?;
        conn.execute(format!("CREATE INDEX {name}.b_x ON b(x)"))?;
        conn.execute(format!(
            "CREATE TRIGGER {name}.b_insert AFTER INSERT ON b BEGIN SELECT 1; END"
        ))?;
        assert_eq!(
            conn.schema_address(name),
            private_schema,
            "DDL on {name} copied a schema that only this transaction uses"
        );
        conn.execute(format!("INSERT INTO {name}.b VALUES (1)"))?;

        conn.execute("SAVEPOINT sp")?;
        conn.execute(format!("CREATE TABLE {name}.c(x)"))?;
        conn.execute(format!("CREATE TABLE {name}.d(x)"))?;
        conn.execute("ROLLBACK TO sp")?;
        assert!(conn.execute(format!("SELECT * FROM {name}.c")).is_err());
        assert!(conn.execute(format!("SELECT * FROM {name}.d")).is_err());
        conn.execute(format!("SELECT * FROM {name}.b"))?;

        conn.execute("ROLLBACK")?;
        for object in ["a", "b"] {
            assert!(
                conn.execute(format!("SELECT * FROM {name}.{object}"))
                    .is_err(),
                "{name}.{object} survived ROLLBACK"
            );
        }
    }
    Ok(())
}

/// DROP COLUMN fails after it changed the schema of temp or of an attached
/// database, because a view uses the column. Inside BEGIN only the statement
/// rolls back, and the connection loads that schema again from the pages: the
/// next statements work, and COMMIT keeps the INSERT from before the failed
/// statement, as in SQLite.
#[test]
fn failed_drop_column_in_transaction_reloads_temp_and_attached_schema() -> anyhow::Result<()> {
    let db = attach_enabled_db(DatabaseOpts::new());
    let conn = db.connect_limbo();
    let aux_path = db.path.with_extension("attach_failed_drop_column.db");
    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;

    for name in ["temp", "aux"] {
        conn.execute(format!("CREATE TABLE {name}.t(a, b)"))?;
        conn.execute(format!("CREATE VIEW {name}.v AS SELECT b FROM t"))?;
        conn.execute("BEGIN")?;
        conn.execute(format!("INSERT INTO {name}.t VALUES (1, 2)"))?;
        let err = conn
            .execute(format!("ALTER TABLE {name}.t DROP COLUMN b"))
            .unwrap_err();
        assert!(err.to_string().contains("cannot drop column"), "{err}");
        conn.execute(format!("CREATE TABLE {name}.u(x)"))
            .context(format!("{name} create"))?;
        conn.execute("COMMIT").context(format!("{name} commit"))?;
        assert_eq!(
            limbo_exec_rows(&conn, &format!("SELECT b FROM {name}.v")),
            vec![vec![rusqlite::types::Value::Integer(2)]]
        );
        assert_eq!(
            limbo_exec_rows(
                &conn,
                &format!("SELECT name FROM {name}.sqlite_schema ORDER BY name")
            ),
            vec![
                vec![rusqlite::types::Value::Text("t".into())],
                vec![rusqlite::types::Value::Text("u".into())],
                vec![rusqlite::types::Value::Text("v".into())]
            ]
        );
    }
    Ok(())
}

#[turso_macros::test]
fn test_attach_rejects_initialized_page_size_mismatch(_tmp_db: TempDatabase) -> anyhow::Result<()> {
    let db = attach_enabled_db(DatabaseOpts::new());
    let conn = db.connect_limbo();
    conn.execute("PRAGMA page_size = 8192")?;
    conn.execute("CREATE TABLE main_t(x INTEGER)")?;

    let aux_path = db.path.with_extension("attach_page_size_mismatch.db");
    let aux_db = Database::open_file_with_flags(
        db.io.clone(),
        aux_path.to_str().unwrap(),
        OpenFlags::default(),
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )?;
    let aux_conn = aux_db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    aux_conn.execute("CREATE TABLE t(x INTEGER)")?;

    let err = conn
        .execute(format!("ATTACH '{}' AS aux", aux_path.display()))
        .unwrap_err()
        .to_string();
    assert_eq!(
        err,
        "page size mismatch: requested 8192 bytes, database uses 4096 bytes"
    );

    Ok(())
}

#[turso_macros::test]
fn test_attach_rejects_fresh_read_only_database(_tmp_db: TempDatabase) -> anyhow::Result<()> {
    let db = attach_enabled_db(DatabaseOpts::new());
    let conn = db.connect_limbo();

    let aux_path = db.path.with_extension("attach_read_only.db");
    File::create(&aux_path)?;

    let err = conn
        .execute(format!(
            "ATTACH 'file:{}?mode=ro' AS aux",
            aux_path.display()
        ))
        .unwrap_err()
        .to_string();
    assert_eq!(
        err,
        "cannot attach database 'aux': fresh read-only databases cannot be initialized during attach"
    );

    Ok(())
}

/// A WAL holding frames next to a database file with zero pages does not
/// belong to it: page 1 reaches the main file before the first WAL commit, so
/// this pair only shows up when the database file was deleted or truncated
/// and the `-wal` was left behind. Attaching such a file discards the WAL and
/// attaches an empty database, the same thing SQLite's
/// `pagerOpenWalIfPresent()` does when it finds a WAL next to a zero-page
/// database.
#[turso_macros::test]
fn test_attach_discards_orphan_wal_of_zero_byte_database(
    _tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let temp_dir = TempDir::new()?;
    let source_path = temp_dir.path().join("wal_backed_source.db");
    let aux_path = temp_dir.path().join("wal_backed_aux.db");
    let wal_path = aux_path.with_extension("db-wal");

    // Build the pair with SQLite and copy it aside while the WAL is still hot
    // (SQLite checkpoints and removes the WAL when the connection closes), so
    // the files under test have no open handles.
    let sqlite = RusqliteConnection::open(&source_path)?;
    sqlite.pragma_update(None, "journal_mode", "WAL")?;
    sqlite.execute("CREATE TABLE t(x INTEGER)", ())?;
    sqlite.execute("INSERT INTO t VALUES (1)", ())?;
    std::fs::copy(&source_path, &aux_path)?;
    std::fs::copy(source_path.with_extension("db-wal"), &wal_path)?;
    drop(sqlite);

    assert_that!(std::fs::metadata(&wal_path)?.len()).is_greater_than(0);
    std::fs::OpenOptions::new()
        .write(true)
        .open(&aux_path)?
        .set_len(0)?;
    assert_that!(std::fs::metadata(&aux_path)?.len()).is_zero();

    let db = attach_enabled_db(DatabaseOpts::new());
    let conn = db.connect_limbo();

    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    assert_that!(limbo_exec_rows(
        &conn,
        "SELECT count(*) FROM aux.sqlite_schema"
    ))
    .described_as("the orphan WAL must not be replayed into the attached database")
    .is_equal_to(vec![row![0]]);
    // The orphan frames are gone for good: the WAL file is deleted and
    // immediately recreated empty by the open that follows the deletion.
    assert_that!(std::fs::metadata(&wal_path)?.len()).is_zero();

    Ok(())
}

#[turso_macros::test]
fn test_fresh_mvcc_attach_rejects_custom_durable_storage_without_attached_backend(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let db_path = tmp_db.path.with_extension("main_custom_durable_storage.db");
    let log_path = db_path.with_extension("db-log");
    let aux_path = tmp_db.path.with_extension("aux_custom_durable_storage.db");

    let file = tmp_db
        .io
        .open_file(log_path.to_str().unwrap(), OpenFlags::default(), false)?;
    let durable_storage = Arc::new(turso_core::mvcc::persistent_storage::Storage::new(
        file,
        tmp_db.io.clone(),
        None,
    ));

    let db = Database::open(
        tmp_db.io.clone(),
        db_path.to_str().unwrap(),
        turso_core::OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(DatabaseOpts::new().with_attach(true))
            .durable_storage(
                durable_storage as Arc<dyn turso_core::mvcc::persistent_storage::DurableStorage>,
            ),
    )?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    conn.pragma_update("journal_mode", "'mvcc'")?;

    let err = conn
        .execute(format!("ATTACH '{}' AS aux", aux_path.display()))
        .unwrap_err()
        .to_string();
    assert_eq!(
        err,
        "cannot attach database 'aux': fresh MVCC attach does not support inheriting custom durable storage"
    );

    Ok(())
}

#[turso_macros::test]
fn test_attach_supports_generated_columns_on_reattach(_tmp_db: TempDatabase) -> anyhow::Result<()> {
    let db = attach_enabled_db(DatabaseOpts::new());
    let conn = db.connect_limbo();

    let aux_path = db.path.with_extension("attach_generated_columns.db");
    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn.execute("CREATE TABLE aux.t(x INTEGER, y INTEGER GENERATED ALWAYS AS (x + 1) VIRTUAL)")?;
    conn.execute("INSERT INTO aux.t(x) VALUES (41)")?;
    conn.execute("DETACH aux")?;

    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    let rows: Vec<(i64, i64)> = conn.exec_rows("SELECT x, y FROM aux.t");
    assert_eq!(rows, vec![(41, 42)]);

    Ok(())
}

#[turso_macros::test]
fn test_attach_inherits_index_method_flag_on_reattach(_tmp_db: TempDatabase) -> anyhow::Result<()> {
    let db = attach_enabled_db(DatabaseOpts::new().with_index_method(true));
    let conn = db.connect_limbo();

    let aux_path = db.path.with_extension("attach_index_method.db");
    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn.execute("CREATE TABLE aux.docs(id INTEGER PRIMARY KEY, content TEXT)")?;
    conn.execute("CREATE INDEX aux.fts_docs ON docs USING fts (content)")?;
    conn.execute("INSERT INTO aux.docs(content) VALUES ('hello world')")?;
    conn.execute("DETACH aux")?;

    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    let rows: Vec<(i64,)> =
        conn.exec_rows("SELECT id FROM aux.docs WHERE fts_match(content, 'hello')");
    assert_eq!(rows, vec![(1,)]);

    Ok(())
}

/// Statements on an attached database never set the connection-level write
/// transaction state, so an attached FTS write can pick up the connection's
/// cached read state from an earlier query instead of loading writer state.
/// The write must still reach the backing B-tree: a document inserted after a
/// warm read has to be findable. The writing connection has no retained FTS
/// writer of its own (another connection did the earlier write), which is
/// what routes its open_write through the cached read state.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_attached_fts_insert_after_warm_read_is_searchable(
    _tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let db = attach_enabled_db(DatabaseOpts::new().with_index_method(true));
    let seeder = db.connect_limbo();

    let aux_path = db.path.with_extension("attached_fts_warm_read.db");
    seeder.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    seeder.execute("CREATE TABLE aux.docs(id INTEGER PRIMARY KEY, content TEXT)")?;
    seeder.execute("CREATE INDEX aux.docs_fts ON docs USING fts(content)")?;
    seeder.execute("INSERT INTO aux.docs VALUES (1, 'hello world')")?;

    let conn = db.connect_limbo();
    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;

    // Warm this connection's cached FTS read state for the attached index.
    let warm: Vec<(i64,)> =
        conn.exec_rows("SELECT id FROM aux.docs WHERE fts_match(content, 'hello')");
    assert_eq!(warm, vec![(1,)]);

    conn.execute("INSERT INTO aux.docs VALUES (2, 'fresh needle')")?;

    let fresh: Vec<(i64,)> =
        conn.exec_rows("SELECT id FROM aux.docs WHERE fts_match(content, 'needle')");
    assert_eq!(
        fresh,
        vec![(2,)],
        "a document inserted after a warm FTS read must be searchable"
    );
    let still_there: Vec<(i64,)> =
        conn.exec_rows("SELECT id FROM aux.docs WHERE fts_match(content, 'hello')");
    assert_eq!(still_there, vec![(1,)]);

    // The document must also have been persisted, not merely retained in
    // this connection's in-memory caches.
    conn.execute("DETACH aux")?;
    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    let reopened: Vec<(i64,)> =
        conn.exec_rows("SELECT id FROM aux.docs WHERE fts_match(content, 'needle')");
    assert_eq!(
        reopened,
        vec![(2,)],
        "the document inserted after a warm FTS read must survive reattach"
    );

    Ok(())
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_attached_mvcc_fts_uses_attached_store(_tmp_db: TempDatabase) -> anyhow::Result<()> {
    let db = attach_enabled_db(DatabaseOpts::new().with_index_method(true));
    let conn = db.connect_limbo();
    let aux_path = db.path.with_extension("attached_mvcc_fts.db");

    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn.execute("PRAGMA aux.journal_mode = 'experimental_mvcc'")?;
    conn.execute("CREATE TABLE aux.docs(id INTEGER PRIMARY KEY, content TEXT)")?;
    conn.execute("CREATE INDEX aux.docs_fts ON docs USING fts(content)")?;

    conn.execute("BEGIN")?;
    conn.execute("INSERT INTO aux.docs VALUES (1, 'attached committed')")?;
    conn.execute("COMMIT")?;
    conn.execute("BEGIN")?;
    conn.execute("INSERT INTO aux.docs VALUES (2, 'attached rolledback')")?;
    conn.execute("ROLLBACK")?;

    let committed: Vec<(i64,)> =
        conn.exec_rows("SELECT id FROM aux.docs WHERE fts_match(content, 'committed')");
    assert_eq!(committed, vec![(1,)]);
    // The MATCH operator spelling must plan against the attached database's
    // FTS index too (it used to be rejected because the planner resolved the
    // index against the main schema only).
    let committed_match: Vec<(i64,)> =
        conn.exec_rows("SELECT id FROM aux.docs WHERE content MATCH 'committed'");
    assert_eq!(committed_match, vec![(1,)]);
    let rolled_back: Vec<(i64,)> =
        conn.exec_rows("SELECT id FROM aux.docs WHERE fts_match(content, 'rolledback')");
    assert!(rolled_back.is_empty());

    conn.execute("DETACH aux")?;
    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    let recovered: Vec<(i64,)> =
        conn.exec_rows("SELECT id FROM aux.docs WHERE fts_match(content, 'attached')");
    assert_eq!(recovered, vec![(1,)]);
    Ok(())
}

#[test]
fn test_attach_create_stores_canonical_schema_sql() -> anyhow::Result<()> {
    let aux_db = TempDatabase::builder().build();
    let aux_conn = aux_db.connect_limbo();
    aux_conn.execute("CREATE TABLE t(name TEXT)")?;
    do_flush(&aux_conn, &aux_db)?;

    let db = attach_enabled_db(DatabaseOpts::new());
    let conn = db.connect_limbo();

    conn.execute(format!("ATTACH '{}' AS aux", aux_db.path.display()))?;
    conn.execute("CREATE TABLE aux.t2(col TEXT)")?;
    conn.execute("CREATE INDEX aux.idx_t_name ON t(name)")?;

    let rows: Vec<(String,)> =
        conn.exec_rows("SELECT sql FROM aux.sqlite_schema WHERE type = 'table' AND name = 't2'");
    assert_eq!(rows, vec![("CREATE TABLE t2 (col TEXT)".to_string(),)]);

    let rows: Vec<(String,)> = conn.exec_rows(
        "SELECT sql FROM aux.sqlite_schema WHERE type = 'index' AND name = 'idx_t_name'",
    );
    assert_eq!(
        rows,
        vec![("CREATE INDEX idx_t_name ON t (name)".to_string(),)]
    );

    Ok(())
}

/// this test is very much same like `test_attach_create_stores_canonical_schema_sql` except
/// we don't attach any db, rather access the main db as if it was attached
#[test]
fn test_attach_create_stores_canonical_schema_sql_on_main() -> anyhow::Result<()> {
    let db = TempDatabase::builder().build();
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(name TEXT)")?;
    do_flush(&conn, &db)?;

    conn.execute("CREATE TABLE main.t2(col TEXT)")?;
    conn.execute("CREATE INDEX main.idx_t_name ON t(name)")?;

    let rows: Vec<(String,)> =
        conn.exec_rows("SELECT sql FROM sqlite_schema WHERE type = 'table' AND name = 't2'");
    assert_eq!(rows, vec![("CREATE TABLE t2 (col TEXT)".to_string(),)]);

    let rows: Vec<(String,)> = conn
        .exec_rows("SELECT sql FROM sqlite_schema WHERE type = 'index' AND name = 'idx_t_name'");
    assert_eq!(
        rows,
        vec![("CREATE INDEX idx_t_name ON t (name)".to_string(),)]
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// Transaction-opcode emission tests
//
// SQLite emits `Transaction` for every open database (main, temp, each
// attached) on `BEGIN IMMEDIATE` and `BEGIN EXCLUSIVE`. Verify that turso
// emits the same number, covering the db-id set we expect.
// ---------------------------------------------------------------------------

/// Extract the set of `p1` (db index) values from `Transaction` opcodes
/// in an EXPLAIN result set. Column 1 = opcode name, column 2 = p1.
fn transaction_db_ids_from_explain(rows: &[Vec<rusqlite::types::Value>]) -> Vec<i64> {
    rows.iter()
        .filter_map(|row| {
            let opcode = match &row[1] {
                rusqlite::types::Value::Text(s) => s.as_str(),
                _ => return None,
            };
            if opcode != "Transaction" {
                return None;
            }
            match &row[2] {
                rusqlite::types::Value::Integer(db_id) => Some(*db_id),
                _ => None,
            }
        })
        .collect()
}

#[turso_macros::test]
fn test_begin_immediate_transaction_count_no_attached(_tmp_db: TempDatabase) -> anyhow::Result<()> {
    let db = attach_enabled_db(DatabaseOpts::new());
    let turso = db.connect_limbo();
    let sqlite = RusqliteConnection::open_in_memory()?;

    let turso_ids =
        transaction_db_ids_from_explain(&limbo_exec_rows(&turso, "EXPLAIN BEGIN IMMEDIATE"));
    let sqlite_ids =
        transaction_db_ids_from_explain(&sqlite_exec_rows(&sqlite, "EXPLAIN BEGIN IMMEDIATE"));

    assert_that!(&turso_ids).has_length(sqlite_ids.len());
    // Transaction for main, which is db 0.
    assert_that!(turso_ids).contains(0);
    Ok(())
}

#[turso_macros::test]
fn test_begin_immediate_transaction_count_one_attached(
    _tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let db = attach_enabled_db(DatabaseOpts::new());
    let turso = db.connect_limbo();
    let sqlite = RusqliteConnection::open_in_memory()?;

    turso.execute("ATTACH ':memory:' AS aux")?;
    sqlite.execute("ATTACH ':memory:' AS aux", params![])?;

    turso.execute("CREATE TABLE aux.t(x INTEGER)")?;
    sqlite.execute("CREATE TABLE aux.t(x INTEGER)", params![])?;

    let turso_ids =
        transaction_db_ids_from_explain(&limbo_exec_rows(&turso, "EXPLAIN BEGIN IMMEDIATE"));
    let sqlite_ids =
        transaction_db_ids_from_explain(&sqlite_exec_rows(&sqlite, "EXPLAIN BEGIN IMMEDIATE"));

    assert_that!(&turso_ids).has_length(sqlite_ids.len());
    // Transaction for main, then for the attached database, which gets
    // index 2 because slot 1 is always temp.
    assert_that!(turso_ids)
        .contains(0)
        .any_satisfies(|db_id| *db_id >= 2);
    Ok(())
}

#[turso_macros::test]
fn test_begin_immediate_transaction_count_two_attached(
    _tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let db = attach_enabled_db(DatabaseOpts::new());
    let turso = db.connect_limbo();
    let sqlite = RusqliteConnection::open_in_memory()?;

    for alias in ["aux1", "aux2"] {
        turso.execute(format!("ATTACH ':memory:' AS {alias}"))?;
        sqlite.execute(&format!("ATTACH ':memory:' AS {alias}"), params![])?;
        turso.execute(format!("CREATE TABLE {alias}.t(x INTEGER)"))?;
        sqlite.execute(&format!("CREATE TABLE {alias}.t(x INTEGER)"), params![])?;
    }

    let turso_ids =
        transaction_db_ids_from_explain(&limbo_exec_rows(&turso, "EXPLAIN BEGIN IMMEDIATE"));
    let sqlite_ids =
        transaction_db_ids_from_explain(&sqlite_exec_rows(&sqlite, "EXPLAIN BEGIN IMMEDIATE"));

    assert_that!(&turso_ids).has_length(sqlite_ids.len());
    // Transaction for main, then for both attached databases.
    assert_that!(&turso_ids).contains(&0);
    assert_that!(turso_ids)
        .filtered_on(|db_id| *db_id >= 2)
        .has_length(2);
    Ok(())
}

#[turso_macros::test]
fn test_begin_immediate_transaction_count_with_temp(_tmp_db: TempDatabase) -> anyhow::Result<()> {
    let db = attach_enabled_db(DatabaseOpts::new());
    let turso = db.connect_limbo();
    let sqlite = RusqliteConnection::open_in_memory()?;

    turso.execute("CREATE TEMP TABLE tt(v INTEGER)")?;
    sqlite.execute("CREATE TEMP TABLE tt(v INTEGER)", params![])?;

    let turso_ids =
        transaction_db_ids_from_explain(&limbo_exec_rows(&turso, "EXPLAIN BEGIN IMMEDIATE"));
    let sqlite_ids =
        transaction_db_ids_from_explain(&sqlite_exec_rows(&sqlite, "EXPLAIN BEGIN IMMEDIATE"));

    assert_that!(&turso_ids).has_length(sqlite_ids.len());
    // Transaction for main and for temp, which is db 1.
    assert_that!(turso_ids).contains(0).contains(1);
    Ok(())
}

#[turso_macros::test]
fn test_begin_deferred_emits_no_transaction_opcodes(_tmp_db: TempDatabase) -> anyhow::Result<()> {
    let db = attach_enabled_db(DatabaseOpts::new());
    let turso = db.connect_limbo();
    let sqlite = RusqliteConnection::open_in_memory()?;

    turso.execute("ATTACH ':memory:' AS aux")?;
    sqlite.execute("ATTACH ':memory:' AS aux", params![])?;
    turso.execute("CREATE TABLE aux.t(x INTEGER)")?;
    sqlite.execute("CREATE TABLE aux.t(x INTEGER)", params![])?;

    let turso_ids = transaction_db_ids_from_explain(&limbo_exec_rows(&turso, "EXPLAIN BEGIN"));
    let sqlite_ids = transaction_db_ids_from_explain(&sqlite_exec_rows(&sqlite, "EXPLAIN BEGIN"));

    // BEGIN is deferred, so it emits no Transaction opcode at all.
    assert_that!(turso_ids).is_empty();
    assert!(
        sqlite_ids.is_empty(),
        "SQLite BEGIN (deferred) should emit no Transaction opcodes, got: {sqlite_ids:?}"
    );
    Ok(())
}

/// Regression test: an I/O error while a write statement begins its
/// transaction on an attached database must roll the attached transaction
/// back. The attached Transaction opcode runs before the main-database one,
/// so when it fails nothing has marked the implicit transaction for rollback
/// on abort; without the attached-side marking the failed statement leaves
/// the attached WAL write lock held, and the next statement on the
/// connection — even one that never touches the attached database — tries to
/// commit that leftover transaction at halt and fails in its place.
#[test]
fn test_attached_write_txn_rolled_back_after_io_error() -> anyhow::Result<()> {
    use crate::queued_io::{QueuedIo, QueuedIoOpKind};

    let io = Arc::new(QueuedIo::new());
    let db = Database::open_file_with_flags(
        io.clone(),
        "queued-attach-lock.db",
        OpenFlags::default(),
        DatabaseOpts::new().with_attach(true),
        None,
        Arc::new(SqliteDialect),
    )?;

    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    conn.execute("ATTACH 'queued-attach-lock-aux.db' AS aux1")?;
    conn.execute("CREATE TABLE main_t (x INTEGER)")?;
    conn.execute("INSERT INTO main_t VALUES (1)")?;
    conn.execute("CREATE TABLE aux1.t (a INTEGER)")?;
    conn.execute("INSERT INTO aux1.t VALUES (1)")?;
    // Move the attached database's pages out of its WAL so the header read
    // below hits the database file, where the fault is targeted.
    conn.execute("PRAGMA aux1.wal_checkpoint(TRUNCATE)")?;

    // A write from another connection advances the attached WAL, so `conn`'s
    // next attached read transaction sees the database as changed, drops its
    // cached pages and cached schema cookie, and must re-read the header page
    // from disk inside its attached Transaction opcode.
    let conn2 = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    conn2.execute("ATTACH 'queued-attach-lock-aux.db' AS aux1")?;
    conn2.execute("INSERT INTO aux1.t VALUES (2)")?;

    // Fail every attached-database read from here on. The UPDATE dies inside
    // its attached Transaction opcode: after the write lock is taken, while
    // re-reading the header page for the schema-cookie check.
    io.fault_after("queued-attach-lock-aux.db", QueuedIoOpKind::Pread, 0);
    let result = conn.execute("UPDATE aux1.t SET a = a + 10");
    assert!(
        result.is_err(),
        "UPDATE should fail under the injected read fault"
    );

    // The failed statement must have rolled back the attached write
    // transaction. If it leaked, this main-only statement commits the
    // leftover transaction at halt, hits the still-failing attached read,
    // and errors even though it never touches the attached database.
    let rows = limbo_exec_rows(&conn, "SELECT count(*) FROM main_t");
    assert_eq!(rows, vec![vec![rusqlite::types::Value::Integer(1)]]);

    io.clear_fault();

    // The connection keeps working normally afterwards.
    conn.execute("UPDATE aux1.t SET a = a + 10")?;
    let rows = limbo_exec_rows(&conn, "SELECT a FROM aux1.t ORDER BY a");
    assert_eq!(
        rows,
        vec![
            vec![rusqlite::types::Value::Integer(11)],
            vec![rusqlite::types::Value::Integer(12)],
        ]
    );
    Ok(())
}

#[test]
fn test_savepoint_loads_evicted_attached_header_before_mirroring() {
    let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::MemoryIO::new());
    let db = Database::open_file_with_flags(
        io,
        "savepoint-main.db",
        OpenFlags::Create,
        DatabaseOpts::new().with_attach(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("ATTACH 'savepoint-aux.db' AS aux").unwrap();
    conn.execute("CREATE TABLE aux.t(x)").unwrap();

    let attached_db_id = conn.get_database_id_by_name("aux").unwrap();
    let attached_pager = conn.get_pager_from_database_index(&attached_db_id).unwrap();
    attached_pager.begin_read_tx().unwrap();
    attached_pager.clear_page_cache(false);

    conn.execute("SAVEPOINT s").unwrap();
    conn.execute("RELEASE s").unwrap();
}

/// Two `ATTACH ... AS aux` statements on one connection, where the first one
/// waits for I/O after its alias check and the second one runs to completion
/// in that window. The first one must fail with the same error as a plain
/// duplicate alias when it resumes, and the second database must stay
/// attached as `aux`. Before the fix, the first one panicked in
/// `Namespace::add` with "namespace name already exists".
#[test]
fn test_attach_same_alias_while_first_attach_waits_for_io() -> anyhow::Result<()> {
    use crate::queued_io::QueuedIo;
    use turso_core::{OpenOptions, PlatformIO, StepResult, IO};

    let dir = TempDir::new()?;
    let mut paths = Vec::new();
    for name in ["first", "second"] {
        let path = dir.path().join(format!("{name}.db"));
        let path = path.to_str().context("non-UTF-8 temp path")?.to_string();
        let db = Database::open_file(Arc::new(PlatformIO::new()?), &path, Arc::new(SqliteDialect))?;
        let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
        conn.execute("CREATE TABLE t (v TEXT)")?;
        conn.execute(format!("INSERT INTO t VALUES ('{name}')"))?;
        conn.close()?;
        paths.push(path);
    }

    let io = Arc::new(QueuedIo::new_with_io(Arc::new(PlatformIO::new()?)));
    let main_path = dir.path().join("main.db");
    let db = Database::open(
        io.clone(),
        main_path.to_str().context("non-UTF-8 temp path")?,
        OpenOptions::new(Arc::new(SqliteDialect)).db_opts(DatabaseOpts::new().with_attach(true)),
    )?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;

    // Step the first ATTACH until it waits for I/O. Its alias check has
    // already passed at this point.
    let mut first = conn.prepare(format!("ATTACH '{}' AS aux", paths[0]))?;
    loop {
        match first.step()? {
            StepResult::IO => break,
            StepResult::Done => panic!("the first ATTACH finished without waiting for I/O"),
            _ => {}
        }
    }

    // The second ATTACH takes the alias while the first one waits.
    conn.execute(format!("ATTACH '{}' AS aux", paths[1]))?;

    let err = loop {
        match first.step() {
            Ok(StepResult::IO) => io.step()?,
            Ok(StepResult::Done) => panic!("the first ATTACH took an alias that is in use"),
            Ok(_) => {}
            Err(err) => break err,
        }
    };
    assert_eq!(err.to_string(), "database aux is already in use");

    // `aux` still names the second database, and only once.
    let aux_rows: Vec<_> = limbo_exec_rows(&conn, "PRAGMA database_list")
        .into_iter()
        .filter(|row| row[1] == rusqlite::types::Value::Text("aux".to_string()))
        .collect();
    assert_eq!(aux_rows.len(), 1);
    let rows = limbo_exec_rows(&conn, "SELECT v FROM aux.t");
    assert_eq!(
        rows,
        vec![vec![rusqlite::types::Value::Text("second".to_string())]]
    );

    // The failed ATTACH left nothing behind, even while its statement is
    // still alive: the alias can be detached, and the first file can be
    // attached under it.
    conn.execute("DETACH aux")?;
    conn.execute(format!("ATTACH '{}' AS aux", paths[0]))?;
    let rows = limbo_exec_rows(&conn, "SELECT v FROM aux.t");
    assert_eq!(
        rows,
        vec![vec![rusqlite::types::Value::Text("first".to_string())]]
    );
    drop(first);
    Ok(())
}

/// A statement whose conflict resolution is ROLLBACK ends the transaction.
/// When it ends a transaction that wrote only to an attached database, the
/// main pager kept the savepoints of the ended transaction. A later
/// `SAVEPOINT b` that started a new transaction then sat above a stale
/// savepoint, so `RELEASE b` did not commit and a later ROLLBACK discarded
/// the writes made after the error. Each script runs on SQLite and on Turso,
/// and the result of every statement and the final rows must match.
#[turso_macros::test]
fn test_rollback_conflict_on_attached_db_closes_savepoints(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let dir = tmp_db.path.parent().unwrap();
    let scripts: &[&[&str]] = &[
        &[
            "CREATE TABLE aux.t(a INTEGER PRIMARY KEY ON CONFLICT ROLLBACK, b)",
            "INSERT INTO aux.t VALUES(1,1)",
            "SAVEPOINT a",
            "INSERT INTO aux.t VALUES(1,2)",
            "SAVEPOINT b",
            "INSERT INTO aux.t VALUES(2,2)",
            "RELEASE b",
            "ROLLBACK",
        ],
        &[
            "CREATE TABLE aux.t(a INTEGER PRIMARY KEY, b)",
            "INSERT INTO aux.t VALUES(1,1)",
            "BEGIN",
            "INSERT OR ROLLBACK INTO aux.t VALUES(1,2)",
            "SAVEPOINT b",
            "INSERT INTO aux.t VALUES(2,2)",
            "RELEASE b",
            "ROLLBACK",
        ],
        &[
            "CREATE TABLE aux.t(a INTEGER PRIMARY KEY, b)",
            "CREATE TRIGGER aux.tr BEFORE INSERT ON t WHEN new.b < 0 \
             BEGIN SELECT RAISE(ROLLBACK, 'negative'); END",
            "INSERT INTO aux.t VALUES(1,1)",
            "SAVEPOINT a",
            "INSERT INTO aux.t VALUES(5,-1)",
            "SAVEPOINT b",
            "INSERT INTO aux.t VALUES(2,2)",
            "RELEASE b",
            "ROLLBACK",
        ],
        &[
            "CREATE TABLE main.m(x)",
            "CREATE TABLE aux.t(a INTEGER PRIMARY KEY ON CONFLICT ROLLBACK, b)",
            "INSERT INTO aux.t VALUES(1,1)",
            "SAVEPOINT a",
            "INSERT INTO main.m VALUES(1)",
            "INSERT INTO aux.t VALUES(1,2)",
            "SAVEPOINT b",
            "INSERT INTO aux.t VALUES(2,2)",
            "RELEASE b",
            "ROLLBACK",
        ],
    ];
    for (i, script) in scripts.iter().enumerate() {
        for aux_name in [
            ":memory:".to_string(),
            format!("rollback_savepoints_{i}.db"),
        ] {
            let aux = if aux_name == ":memory:" {
                aux_name.clone()
            } else {
                dir.join(&aux_name).to_string_lossy().to_string()
            };
            let sqlite_dir = TempDir::new()?;
            let sqlite_aux = if aux_name == ":memory:" {
                aux_name.clone()
            } else {
                sqlite_dir
                    .path()
                    .join(&aux_name)
                    .to_string_lossy()
                    .to_string()
            };
            let limbo = tmp_db.connect_limbo();
            let sqlite = RusqliteConnection::open_in_memory()?;
            limbo.execute(format!("ATTACH '{aux}' AS aux"))?;
            sqlite.execute_batch(&format!("ATTACH '{sqlite_aux}' AS aux"))?;
            for sql in script.iter() {
                let limbo_ok = limbo.execute(sql).is_ok();
                let sqlite_ok = sqlite.execute_batch(sql).is_ok();
                assert_eq!(
                    limbo_ok, sqlite_ok,
                    "script {i}, aux {aux_name}: `{sql}` succeeded in only one engine"
                );
            }
            assert_eq!(
                limbo_exec_rows(&limbo, "SELECT * FROM aux.t ORDER BY a"),
                sqlite_exec_rows(&sqlite, "SELECT * FROM aux.t ORDER BY a"),
                "script {i}, aux {aux_name}"
            );
            limbo.execute("DETACH aux")?;
            if script[0].starts_with("CREATE TABLE main.m") {
                limbo.execute("DROP TABLE main.m")?;
            }
        }
    }
    Ok(())
}

/// SQLITE_FULL rolls back only the failing statement when the statement has a
/// statement savepoint, and the transaction and its savepoints stay open. A
/// statement that wrote only to an attached or temp database did not mark its
/// statement savepoint for error cleanup, so Turso rolled back the whole
/// transaction, a later `RELEASE b` committed the rows written after the
/// error, and the final ROLLBACK failed. Each script runs on SQLite and on
/// Turso, and the result of every statement and the rows after it must match.
#[test]
fn test_database_full_on_attached_db_rolls_back_only_the_statement() -> anyhow::Result<()> {
    let tail: &[&str] = &[
        "SAVEPOINT a",
        "INSERT INTO {db}.t VALUES(2,2)",
        "INSERT INTO {db}.t VALUES(11, zeroblob(5000)), (12, zeroblob(5000)), \
         (13, zeroblob(5000))",
        "SAVEPOINT b",
        "INSERT INTO {db}.t VALUES(3,3)",
        "ROLLBACK TO b",
        "INSERT INTO {db}.t VALUES(4,4)",
        "RELEASE b",
        "ROLLBACK TO a",
        "INSERT INTO {db}.t VALUES(5,5)",
        "INSERT INTO {db}.t VALUES(21, zeroblob(5000)), (22, zeroblob(5000)), \
         (23, zeroblob(5000))",
        "SAVEPOINT c",
        "INSERT INTO {db}.t VALUES(6,6)",
        "RELEASE c",
        "ROLLBACK",
        "BEGIN",
        "INSERT INTO {db}.t VALUES(7,7)",
        "INSERT INTO {db}.t VALUES(31, zeroblob(5000)), (32, zeroblob(5000)), \
         (33, zeroblob(5000))",
        "COMMIT",
    ];
    for (db_name, attach) in [
        ("aux", Some(true)),
        ("aux", Some(false)),
        ("temp", None),
        ("main", None),
    ] {
        let tmp_db = attach_enabled_db(DatabaseOpts::new());
        let sqlite_dir = TempDir::new()?;
        let limbo = tmp_db.connect_limbo();
        let sqlite = RusqliteConnection::open(sqlite_dir.path().join("main.db"))?;
        let label = format!("{db_name}, attach file: {attach:?}");
        if let Some(on_disk) = attach {
            let (limbo_aux, sqlite_aux) = if on_disk {
                (
                    tmp_db
                        .path
                        .parent()
                        .unwrap()
                        .join("full_aux.db")
                        .to_string_lossy()
                        .to_string(),
                    sqlite_dir
                        .path()
                        .join("full_aux.db")
                        .to_string_lossy()
                        .to_string(),
                )
            } else {
                (":memory:".to_string(), ":memory:".to_string())
            };
            limbo.execute(format!("ATTACH '{limbo_aux}' AS aux"))?;
            sqlite.execute_batch(&format!("ATTACH '{sqlite_aux}' AS aux"))?;
        }
        let setup = [
            "CREATE TABLE {db}.t(a INTEGER PRIMARY KEY, b)",
            "INSERT INTO {db}.t VALUES(1,1)",
        ];
        let rows_sql = format!("SELECT a FROM {db_name}.t ORDER BY a");
        let mut full_errors = 0;
        for sql in setup
            .iter()
            .chain(tail.iter())
            .map(|s| s.replace("{db}", db_name))
        {
            let limbo_result = limbo.execute(&sql).map_err(|e| e.to_string());
            let sqlite_result = sqlite.execute_batch(&sql).map_err(|e| e.to_string());
            if sqlite_result
                .as_ref()
                .is_err_and(|e| e.contains("database or disk is full"))
            {
                full_errors += 1;
            }
            assert_eq!(
                limbo_result.is_ok(),
                sqlite_result.is_ok(),
                "{label}: `{sql}`: turso {limbo_result:?}, sqlite {sqlite_result:?}"
            );
            assert_eq!(
                limbo_exec_rows(&limbo, &rows_sql),
                sqlite_exec_rows(&sqlite, &rows_sql),
                "{label}: rows after `{sql}`"
            );
            if sql.starts_with("INSERT INTO") && sql.contains("VALUES(1,1)") {
                // Leave room for the small rows only: the table and the
                // schema already use the pages below this limit.
                let page_count: i64 =
                    sqlite.query_row(&format!("PRAGMA {db_name}.page_count"), [], |r| r.get(0))?;
                let pragma = format!("PRAGMA {db_name}.max_page_count={}", page_count + 1);
                limbo_exec_rows(&limbo, &pragma);
                sqlite.query_row(&pragma, [], |_| Ok(()))?;
            }
        }
        assert_eq!(full_errors, 3, "{label}: every large insert must fail");
    }
    Ok(())
}

/// An autocommit INSERT into an attached MVCC database begins the transaction
/// on the attached database before the one on the main database. When the
/// begin on the main database fails with Busy, the abort must also roll back
/// the transaction on the attached database.
#[test]
fn test_busy_insert_into_attached_mvcc_db_rolls_back_attached_tx() -> anyhow::Result<()> {
    busy_insert_into_attached_mvcc_db(false)
}

/// As above, but first a SELECT on the attached database of the same
/// connection fails with Busy, and the application keeps it. The abort of the
/// INSERT cannot end the transaction while the SELECT is active. The SELECT is
/// then the last active statement, and must end the transaction when it is
/// dropped.
#[test]
fn test_busy_insert_next_to_pending_select_rolls_back_attached_mvcc_tx() -> anyhow::Result<()> {
    busy_insert_into_attached_mvcc_db(true)
}

/// Runs an INSERT into an attached MVCC database while a DDL statement on the
/// main database makes the begin on the main database fail with Busy. With
/// `pending_select`, a SELECT on the attached database fails with Busy first
/// and stays alive until after the INSERT.
fn busy_insert_into_attached_mvcc_db(pending_select: bool) -> anyhow::Result<()> {
    use crate::queued_io::QueuedIo;
    use rusqlite::types::Value;
    use turso_core::{LimboError, OpenOptions, PlatformIO, StepResult};

    let opts = || {
        OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(DatabaseOpts::new().with_mvcc(true).with_attach(true))
    };
    let dir = TempDir::new()?;
    let io = Arc::new(QueuedIo::new_with_io(Arc::new(PlatformIO::new()?)));
    let main_path = dir.path().join("main.db");
    let main_path = main_path.to_str().context("non-UTF-8 temp path")?;
    let aux_path = dir.path().join("aux.db");
    let aux_path = aux_path.to_str().context("non-UTF-8 temp path")?;
    let connect = |db: &Arc<Database>| db.connect(ConnectOpts::new(SessionRole::Superuser));

    let db = Database::open(io.clone(), main_path, opts())?;
    let owner = connect(&db)?;
    owner.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")?;
    for i in 0..100 {
        owner.execute(format!("INSERT INTO t VALUES ({i}, 'z')"))?;
    }
    {
        let aux = Database::open(io.clone(), aux_path, opts())?;
        let conn = connect(&aux)?;
        conn.execute("CREATE TABLE at(id INTEGER PRIMARY KEY, v TEXT)")?;
        conn.close()?;
    }
    let y = connect(&db)?;
    y.execute(format!("ATTACH '{aux_path}' AS aux"))?;
    let z = connect(&db)?;
    z.execute(format!("ATTACH '{aux_path}' AS aux"))?;

    // A DDL statement on the main database waits for I/O on another
    // connection, so the begin on the main database fails with Busy.
    let d = connect(&db)?;
    let mut ddl = d.prepare("CREATE INDEX ix ON t(v)")?;
    assert!(matches!(ddl.step()?, StepResult::IO));
    let select = if pending_select {
        let mut select = y.prepare("SELECT id FROM aux.at")?;
        let res = select.step();
        assert!(
            matches!(res, Ok(StepResult::Busy) | Err(LimboError::Busy)),
            "the SELECT must fail while the DDL runs: {res:?}"
        );
        Some(select)
    } else {
        None
    };
    let err = y
        .execute("INSERT INTO aux.at VALUES (1, 'a')")
        .expect_err("the INSERT must fail while the DDL runs");
    assert!(matches!(err, LimboError::Busy), "{err:?}");
    drop(select);
    loop {
        match ddl.step()? {
            StepResult::IO => {
                io.step_one()?;
            }
            StepResult::Done => break,
            _ => {}
        }
    }
    drop(ddl);

    // The failed INSERT left no transaction open on the attached database,
    // and its connection can still write to the main database.
    y.execute("DETACH aux")?;
    y.execute("INSERT INTO t VALUES (100, 'y')")?;
    z.execute("INSERT INTO aux.at VALUES (5, 'b')")?;
    let rows = limbo_exec_rows(&z, "SELECT id, v FROM aux.at");
    assert_eq!(
        rows,
        vec![vec![Value::Integer(5), Value::Text("b".to_string())]]
    );
    Ok(())
}

/// The load orders the views of an attached database by their dependencies
/// also when a view names another view with the name of its database, as
/// `aux.z`. Before, the load did not see such a dependency, so the view `a`,
/// whose name comes first, was built before the view `z` that it reads, and
/// got one column named `*`.
#[test]
fn attached_view_that_names_its_database_gets_the_columns_of_the_view_that_it_reads(
) -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let aux_path = dir.path().join("aux.db");
    let sqlite_path = dir.path().join("sqlite_main.db");
    RusqliteConnection::open(&sqlite_path)?.execute_batch(&format!(
        "ATTACH '{}' AS aux;
         CREATE TABLE aux.t(a INT);
         CREATE VIEW aux.z AS SELECT * FROM aux.t;
         CREATE VIEW aux.a AS SELECT * FROM aux.z;",
        aux_path.display()
    ))?;

    let db = attach_enabled_db(DatabaseOpts::new());
    let conn = db.connect_limbo();
    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    use rusqlite::types::Value;
    assert_eq!(
        limbo_exec_rows(&conn, "PRAGMA aux.table_info(a)"),
        vec![vec![
            Value::Integer(0),
            Value::Text("a".into()),
            Value::Text("INT".into()),
            Value::Integer(0),
            Value::Null,
            Value::Integer(0),
        ]]
    );
    Ok(())
}

/// A view of a file can name a table of the file as `main.t`. When the file
/// is attached as `aux`, the view still reads only its own database, so
/// RENAME TO of `aux.t` renames `main.t` in the view, and the view works
/// again when the file is the main database.
#[test]
fn rename_of_an_attached_table_renames_main_t_in_a_view_of_the_file() -> anyhow::Result<()> {
    use rusqlite::types::Value;
    let dir = TempDir::new()?;
    let aux_path = dir.path().join("aux.db");
    RusqliteConnection::open(&aux_path)?.execute_batch(
        "CREATE TABLE t(a, b);
         INSERT INTO t VALUES (1, 2);
         CREATE VIEW v AS SELECT b FROM main.t;",
    )?;

    let db = attach_enabled_db(DatabaseOpts::new());
    let conn = db.connect_limbo();
    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn.execute("ALTER TABLE aux.t RENAME TO u")?;
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT sql FROM aux.sqlite_schema WHERE name = 'v'"),
        vec![vec![Value::Text(
            "CREATE VIEW v AS SELECT b FROM main.u".into()
        )]]
    );
    checkpoint_attached_database(&conn, &db, "aux")?;
    conn.execute("DETACH aux")?;

    let sqlite = RusqliteConnection::open(&aux_path)?;
    assert_eq!(
        sqlite_exec_rows(&sqlite, "SELECT * FROM v"),
        vec![vec![Value::Integer(2)]]
    );
    Ok(())
}

/// A statement that creates or drops a sequence can stop at any step inside a
/// transaction. The statement then rolls back, and the sequences of its
/// database must be as before the statement: in the main, the temp and an
/// attached database, also for another connection after COMMIT.
#[test]
fn stopped_sequence_statement_keeps_the_sequences() {
    for (mvcc, database) in [false, true]
        .into_iter()
        .flat_map(|mvcc| ["main", "temp", "aux"].map(|database| (mvcc, database)))
    {
        for statement in [
            format!("DROP SEQUENCE {database}.s"),
            format!("CREATE SEQUENCE {database}.s2"),
        ] {
            let mut stopped = 0;
            for stop_at in 1u64.. {
                let db = attach_enabled_db(DatabaseOpts::new());
                let aux_path = db.path.with_extension("aux.db");
                let attach = format!("ATTACH '{}' AS aux", aux_path.display());
                let conn = db.connect_limbo();
                if mvcc {
                    conn.pragma_update("journal_mode", "'mvcc'").unwrap();
                }
                conn.execute(&attach).unwrap();
                conn.execute(format!("CREATE SEQUENCE {database}.s"))
                    .unwrap();
                assert_eq!(next_value(&conn, &format!("{database}.s")), Ok(1));
                conn.execute("BEGIN").unwrap();
                // The handler stops only the statement at that step. Unlike
                // `interrupt()`, it does not also stop the statements that
                // load the schema again after the rollback of the statement.
                let steps = std::sync::atomic::AtomicU64::new(0);
                conn.set_progress_handler(
                    1,
                    Some(Box::new(move || {
                        steps.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1 == stop_at
                    })),
                );
                let result = conn.execute(&statement);
                conn.set_progress_handler(0, None);
                if result.is_ok() {
                    break;
                }
                stopped += 1;
                let at = format!("{statement} (mvcc: {mvcc}): stop at step {stop_at}");
                if !conn.get_auto_commit() {
                    conn.execute("COMMIT").unwrap();
                }
                assert_eq!(next_value(&conn, &format!("{database}.s")), Ok(2), "{at}");
                // A temp database belongs to one connection.
                if database != "temp" {
                    let other = db.connect_limbo();
                    other.execute(&attach).unwrap();
                    assert_eq!(next_value(&other, &format!("{database}.s")), Ok(3), "{at}");
                }
                // The sequence that the statement created is gone.
                let created = conn.execute(format!("CREATE SEQUENCE {database}.s2"));
                assert!(created.is_ok(), "{at}: {created:?}");
                assert_eq!(next_value(&conn, &format!("{database}.s2")), Ok(1), "{at}");
            }
            assert!(stopped > 0, "{statement} (mvcc: {mvcc})");
        }
    }
}

/// The next value of the sequence `name`, or the error.
fn next_value(conn: &Arc<turso_core::Connection>, name: &str) -> Result<i64, String> {
    let mut value = None;
    conn.prepare(format!("SELECT nextval('{name}')"))
        .and_then(|mut stmt| {
            stmt.run_with_row_callback(|row| {
                value = Some(row.get::<i64>(0)?);
                Ok(())
            })
        })
        .map_err(|err| err.to_string())?;
    value.ok_or_else(|| "no row".to_string())
}
