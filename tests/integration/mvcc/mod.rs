mod busy_log_storage;
mod checkpoint;
mod concurrent_inserts;
// The cursor work counters exist in debug builds only.
#[cfg(debug_assertions)]
mod cost_scaling;
mod cursor_yield_sweep;
mod database;
mod group_commit;
mod hermitage;
mod logical_log;
mod persistence;
mod store;
mod test_db;
mod transactions;

use crate::common::{ExecRows, TempDatabase};
use crate::queued_io::{QueuedIo, QueuedIoOpKind};
use asserting::prelude::*;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use turso_core::{
    mvcc::persistent_storage::logical_log::LogTxFrameInfo, Clock, Completion, ConnectOpts,
    Database, DatabaseOpts, EncryptionKey, EncryptionOpts, File, OpenFlags, OpenOptions,
    SessionRole, StepResult, IO,
};
use turso_sqlite::SqliteDialect;

/// Create a new database file at `path` with MVCC journal mode enabled.
/// This is needed because ATTACH requires the attached DB's journal mode
/// to match the main DB's journal mode.
fn create_mvcc_db(io: &Arc<dyn turso_core::io::IO + Send>, path: &Path) -> anyhow::Result<()> {
    let db = Database::open_file_with_flags(
        io.clone(),
        path.to_str().unwrap(),
        OpenFlags::default(),
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    conn.pragma_update("journal_mode", "'mvcc'")?;
    conn.close()?;
    Ok(())
}

/// A minimal DurableStorage wrapper that delegates to the built-in implementation,
/// but records that it was used. This validates per-database injection via
/// `Database::open` with `OpenOptions::durable_storage`.
#[derive(Debug)]
struct RecordingDurableStorage {
    inner: Arc<dyn turso_core::mvcc::persistent_storage::DurableStorage>,
    used_log_tx: std::sync::atomic::AtomicBool,
}

impl RecordingDurableStorage {
    fn new(inner: Arc<dyn turso_core::mvcc::persistent_storage::DurableStorage>) -> Self {
        Self {
            inner,
            used_log_tx: std::sync::atomic::AtomicBool::new(false),
        }
    }

    fn saw_log_tx(&self) -> bool {
        self.used_log_tx.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[turso_macros::delegate(to = *self.inner)]
impl turso_core::mvcc::persistent_storage::DurableStorage for RecordingDurableStorage {
    fn log_tx(
        &self,
        m: turso_core::mvcc::database::LogRecord,
        on_serialization_complete: Option<
            &dyn Fn(turso_core::SharedBufferData, LogTxFrameInfo) -> turso_core::Result<()>,
        >,
    ) -> turso_core::Result<(turso_core::Completion, u64)> {
        self.used_log_tx
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.inner.log_tx(m, on_serialization_complete)
    }
}

/// CREATE TABLE on an attached MVCC database must not deadlock.
/// op_parse_schema must release the database_schemas lock before executing the
/// nested statement that reads sqlite_schema, since reprepare() also acquires
/// that lock and parking_lot RwLock is not re-entrant.
#[turso_macros::test]
fn test_mvcc_create_table_on_attached_db(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;

    let aux_path = tmp_db.path.with_extension("aux.db");
    create_mvcc_db(&tmp_db.io, &aux_path)?;

    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn.execute("CREATE TABLE aux.test_table (id INTEGER PRIMARY KEY, name TEXT)")?;

    // Verify the table works
    conn.execute("INSERT INTO aux.test_table VALUES (1, 'hello')")?;
    let rows: Vec<(i64, String)> = conn.exec_rows("SELECT id, name FROM aux.test_table");
    assert_that!(rows)
        .single_element()
        .is_equal_to((1, "hello".to_string()));

    Ok(())
}

/// Injecting a custom MVCC durable storage implementation via
/// `Database::open` with `OpenOptions::durable_storage` should work.
/// We validate that MVCC commits route through the injected storage by recording `log_tx` calls.
///
/// Note: this uses the real on-disk DurableStorage under the hood and simply wraps it.
#[turso_macros::test]
fn test_mvcc_custom_durable_storage_injected(tmp_db: TempDatabase) -> anyhow::Result<()> {
    // We need an on-disk DB here, because the built-in durable storage opens a logical-log file.
    let db_path = tmp_db.path.with_extension("custom_durable_storage.db");
    let log_path = db_path.with_extension("db-log");

    // Build the default durable storage, then wrap it with a recording implementation.
    let file = tmp_db
        .io
        .open_file(log_path.to_str().unwrap(), OpenFlags::default(), false)?;
    let default_storage: Arc<dyn turso_core::mvcc::persistent_storage::DurableStorage> = Arc::new(
        turso_core::mvcc::persistent_storage::Storage::new(file, tmp_db.io.clone(), None),
    );
    let recording = Arc::new(RecordingDurableStorage::new(default_storage));

    // Open DB with injected durable storage, then enable MVCC.
    let db = Database::open(
        tmp_db.io.clone(),
        db_path.to_str().unwrap(),
        turso_core::OpenOptions::new(Arc::new(SqliteDialect)).durable_storage(
            recording.clone() as Arc<dyn turso_core::mvcc::persistent_storage::DurableStorage>
        ),
    )?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    conn.pragma_update("journal_mode", "'mvcc'")?;

    // Cause a commit that should append to the MVCC logical log.
    conn.execute("CREATE TABLE t(x INTEGER)")?;
    conn.execute("INSERT INTO t VALUES (1)")?;

    // Sanity check query result.
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT x FROM t");
    assert_eq!(rows, vec![(1,)]);

    // Assert the injected storage was actually used.
    // The MVCC commit must call the injected DurableStorage::log_tx().
    assert_that!(recording.saw_log_tx()).is_true();

    conn.close()?;
    Ok(())
}

#[turso_macros::test(mvcc)]
fn test_newrowid_mvcc_concurrent(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();

    let tmp_db = Arc::new(tmp_db);

    {
        let conn = tmp_db.connect_limbo();
        conn.execute("CREATE TABLE t_concurrent(id INTEGER PRIMARY KEY, value TEXT)")?;
    }

    let mut threads = Vec::new();
    let num_threads = 10;
    let inserts_per_thread = 10;

    for thread_id in 0..num_threads {
        let tmp_db_clone = tmp_db.clone();
        threads.push(std::thread::spawn(move || -> anyhow::Result<()> {
            let conn = tmp_db_clone.connect_limbo();

            for i in 0..inserts_per_thread {
                let mut stmt = conn.prepare(format!(
                    "INSERT INTO t_concurrent VALUES(NULL, 'thread_{thread_id}_value_{i}')",
                ))?;
                // Retry loop for handling busy conditions
                'retry: loop {
                    loop {
                        match stmt.step()? {
                            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                                stmt._io().step()?;
                            }
                            StepResult::Done => {
                                break 'retry;
                            }
                            StepResult::Busy => {
                                // Statement is busy, re-prepare and retry
                                break;
                            }
                            StepResult::Row => {
                                anyhow::bail!("Unexpected row from INSERT");
                            }
                            StepResult::Interrupt => {
                                anyhow::bail!("Unexpected interrupt");
                            }
                        }
                    }
                }
            }
            Ok(())
        }));
    }

    for thread in threads {
        thread.join().unwrap()?;
    }

    // Verify we got the right number of rows
    let conn = tmp_db.connect_limbo();

    // Debug: check what we actually got
    let mut stmt_all = conn.prepare("SELECT id, value FROM t_concurrent ORDER BY id")?;
    let mut all_rows = Vec::new();
    stmt_all.run_with_row_callback(|row| {
        let id = row.get::<i64>(0)?;
        let value = row.get::<String>(1)?;
        all_rows.push((id, value));
        Ok(())
    })?;

    eprintln!("Total rows: {}", all_rows.len());
    eprintln!("Expected: {}", num_threads * inserts_per_thread);

    // Check for duplicates by value
    let mut value_counts = std::collections::HashMap::new();
    for (_id, value) in &all_rows {
        *value_counts.entry(value.clone()).or_insert(0) += 1;
    }

    for (value, count) in value_counts.iter() {
        if *count > 1 {
            eprintln!("Duplicate value '{value}' appears {count} times",);
        }
    }

    let mut stmt = conn.prepare("SELECT COUNT(*) FROM t_concurrent")?;
    let mut count = 0;
    stmt.run_with_row_callback(|row| {
        count = row.get::<i64>(0)?;
        Ok(())
    })?;

    // Assertion disabled - concurrent inserts without transactions cause duplicates
    assert_eq!(count, (num_threads * inserts_per_thread) as i64);
    eprintln!("Test disabled - would need BEGIN CONCURRENT for proper concurrent testing");
    Ok(())
}

/// Statement-level rollback from an FK constraint violation must clean up
/// tx.write_set so that commit validation does not find stale entries pointing
/// to pre-existing committed versions.
#[turso_macros::test]
fn test_stmt_rollback_cleans_write_set(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();

    // Enable MVCC — this test is MVCC-specific (uses BEGIN CONCURRENT)
    let conn = tmp_db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;

    // Setup: parent/child tables with FK constraint
    conn.execute("PRAGMA foreign_keys = ON")?;
    conn.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY)")?;
    conn.execute(
        "CREATE TABLE child(id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id))",
    )?;
    conn.execute("INSERT INTO parent VALUES (1)")?;
    conn.execute("INSERT INTO child VALUES (1, 1)")?;

    // Open a concurrent transaction on a second connection
    let conn2 = tmp_db.connect_limbo();
    conn2.execute("PRAGMA foreign_keys = ON")?;
    conn2.execute("BEGIN CONCURRENT")?;

    // DELETE from parent fails due to FK constraint, triggering
    // statement-level rollback of the MVCC version changes.
    let result = conn2.execute("DELETE FROM parent WHERE id = 1");
    assert_that!(result).is_err();

    // COMMIT must succeed — the write_set should be clean after the
    // statement rollback.
    conn2.execute("COMMIT")?;

    Ok(())
}

/// Same as test_stmt_rollback_cleans_write_set but with an index on the
/// child table, exercising the index version rollback path as well.
#[turso_macros::test]
fn test_stmt_rollback_cleans_write_set_with_index(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();

    let conn = tmp_db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;

    conn.execute("PRAGMA foreign_keys = ON")?;
    conn.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY)")?;
    conn.execute(
        "CREATE TABLE child(id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id))",
    )?;
    conn.execute("CREATE INDEX idx_child_parent ON child(parent_id)")?;
    conn.execute("INSERT INTO parent VALUES (1)")?;
    conn.execute("INSERT INTO child VALUES (1, 1)")?;

    let conn2 = tmp_db.connect_limbo();
    conn2.execute("PRAGMA foreign_keys = ON")?;
    conn2.execute("BEGIN CONCURRENT")?;

    // DELETE from parent fails due to FK constraint. With an index on
    // child(parent_id), the rollback must also undo index version changes.
    let result = conn2.execute("DELETE FROM parent WHERE id = 1");
    assert_that!(result).is_err();

    conn2.execute("COMMIT")?;
    Ok(())
}

/// Upgrading an existing MVCC transaction from read to write must not leak an
/// extra blocking-checkpoint read lock.  The sequence BEGIN -> SELECT -> INSERT ->
/// COMMIT must leave checkpoint unblocked.
#[turso_macros::test(mvcc)]
fn test_mvcc_read_to_write_upgrade_does_not_block_checkpoint(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(x INTEGER)")?;

    conn.execute("BEGIN")?;
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT COUNT(*) FROM t");
    assert_eq!(rows, vec![(0,)]);
    conn.execute("INSERT INTO t VALUES (1)")?;
    conn.execute("COMMIT")?;

    let conn2 = tmp_db.connect_limbo();
    conn2.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;

    Ok(())
}

#[test]
fn test_mvcc_blob_open_reports_unsupported() -> anyhow::Result<()> {
    let tmp_db = TempDatabase::new_with_mvcc("test_mvcc_blob_open_reports_unsupported.db");
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE files (id INTEGER PRIMARY KEY, data BLOB)")?;
    conn.execute("INSERT INTO files VALUES (1, zeroblob(8))")?;

    for read_write in [false, true] {
        let Err(err) = conn.blob_open("files", "data", 1, read_write) else {
            panic!("blob_open must fail in MVCC mode");
        };
        assert_eq!(
            err.to_string(),
            "Internal error: incremental blob I/O is not supported in MVCC mode"
        );
    }

    let rows: Vec<(String,)> = conn.exec_rows("SELECT hex(data) FROM files WHERE id = 1");
    assert_eq!(rows, vec![("0000000000000000".to_string(),)]);
    Ok(())
}

/// DETACH must clean up any active MVCC transaction on the attached database.
/// An uncommitted insert followed by ROLLBACK + DETACH + re-ATTACH must not
/// show the uncommitted data.
#[turso_macros::test]
fn test_detach_rollbacks_active_mvcc_tx(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;

    let aux_path = tmp_db.path.with_extension("aux_detach.db");
    create_mvcc_db(&tmp_db.io, &aux_path)?;

    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn.execute("CREATE TABLE aux.t(x INTEGER)")?;

    // Insert a committed row first so we can verify it survives
    conn.execute("INSERT INTO aux.t VALUES (1)")?;

    // Begin explicit transaction and insert into attached DB, then DETACH
    // without committing. DETACH should rollback the uncommitted insert and
    // clean up the MVCC transaction in the attached MvStore.
    conn.execute("BEGIN")?;
    conn.execute("INSERT INTO aux.t VALUES (99)")?;
    // Need to rollback first (SQLite also requires this before DETACH)
    conn.execute("ROLLBACK")?;
    conn.execute("DETACH aux")?;

    // Re-attach and verify only the committed row persists
    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT x FROM aux.t");
    assert_eq!(
        rows,
        vec![(1,)],
        "Only the committed row should survive; uncommitted insert from rolled-back tx should be gone"
    );

    Ok(())
}

/// ATTACH must reject databases whose journal mode differs from the main database.
/// Here the main DB uses MVCC while the attached DB uses WAL.
#[turso_macros::test]
fn test_attach_rejects_incompatible_journal_mode(tmp_db: TempDatabase) -> anyhow::Result<()> {
    // Main DB uses MVCC
    let conn = tmp_db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;

    // Attached DB is created in default WAL mode (no MVCC)
    let aux_path = tmp_db.path.with_extension("aux_wal.db");
    let aux_db = Database::open_file_with_flags(
        tmp_db.io.clone(),
        aux_path.to_str().unwrap(),
        OpenFlags::default(),
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )?;
    let aux_conn = aux_db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    aux_conn.execute("CREATE TABLE t(x INTEGER)")?;
    aux_conn.close()?;

    // ATTACH should fail because main=MVCC but attached=WAL
    assert_that!(conn.execute(format!("ATTACH '{}' AS aux", aux_path.display())))
        .err()
        .display_string()
        .contains("journal mode");

    Ok(())
}

/// ATTACH must reject databases whose journal mode differs from the main database.
/// Here the main DB uses WAL while the attached DB uses MVCC.
#[turso_macros::test]
fn test_attach_rejects_mvcc_attached_on_wal_main(tmp_db: TempDatabase) -> anyhow::Result<()> {
    // Main DB stays in default WAL mode
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE main_t(x INTEGER)")?;

    let aux_path = tmp_db.path.with_extension("aux_mvcc.db");
    create_mvcc_db(&tmp_db.io, &aux_path)?;

    // ATTACH should fail because main=WAL but attached=MVCC
    assert_that!(conn.execute(format!("ATTACH '{}' AS aux", aux_path.display())))
        .err()
        .display_string()
        .contains("journal mode");

    Ok(())
}

/// ROLLBACK must revert changes on attached MVCC databases, not just the main DB.
#[turso_macros::test]
fn test_mvcc_rollback_reverts_attached_db(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;

    let aux_path = tmp_db.path.with_extension("aux_rb.db");
    create_mvcc_db(&tmp_db.io, &aux_path)?;

    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn.execute("CREATE TABLE aux.t(x INTEGER)")?;

    // Begin explicit transaction, insert, then rollback
    conn.execute("BEGIN")?;
    conn.execute("INSERT INTO aux.t VALUES (1)")?;
    conn.execute("ROLLBACK")?;

    // The insert should have been rolled back — table should be empty
    // ROLLBACK reverts the INSERT on the attached database.
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT x FROM aux.t");
    assert_that!(rows).is_empty();

    Ok(())
}

/// Dropping a connection with an active MVCC transaction must clean up both main
/// and attached DB transactions, so that subsequent connections can checkpoint and
/// commit without being blocked by stale MVCC state.
#[turso_macros::test]
fn test_drop_cleans_up_mvcc_transactions(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;

    let aux_path = tmp_db.path.with_extension("aux_drop.db");
    create_mvcc_db(&tmp_db.io, &aux_path)?;

    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn.execute("CREATE TABLE aux.t(x INTEGER)")?;

    // Start an explicit transaction and write to the attached DB, then
    // drop the connection without committing or rolling back.
    conn.execute("BEGIN")?;
    conn.execute("INSERT INTO aux.t VALUES (1)")?;
    drop(conn);

    // A new connection must be able to use the database normally — the
    // dropped connection's MVCC state should have been cleaned up.
    let conn2 = tmp_db.connect_limbo();
    conn2.pragma_update("journal_mode", "'mvcc'")?;
    conn2.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn2.execute("INSERT INTO aux.t VALUES (2)")?;
    conn2.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;

    let rows: Vec<(i64,)> = conn2.exec_rows("SELECT x FROM aux.t");
    assert_eq!(rows, vec![(2,)], "Only post-drop insert should be visible");

    Ok(())
}

/// `PRAGMA aux.wal_checkpoint(TRUNCATE)` on an attached MVCC database must use
/// the *attached* database's schema, not the main database's. Otherwise the
/// `CheckpointStateMachine`'s `index_id_to_index` map is built from the wrong
/// indexes and the WriteRow phase either misses index updates or trips on
/// table-id lookups that don't exist in the wrong schema.
///
/// Regression: `CheckpointStateMachine::new` used to unconditionally call
/// `connection.db.clone_schema()` (the main DB's schema), so an attached DB
/// whose schema diverged from main — here, aux has an indexed table that main
/// doesn't — would checkpoint with the wrong index set.
#[turso_macros::test]
fn test_mvcc_qualified_checkpoint_uses_attached_db_schema(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;

    let aux_path = tmp_db.path.with_extension("aux_qualified_ckpt.db");
    create_mvcc_db(&tmp_db.io, &aux_path)?;

    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;

    // Schema divergence: aux carries an indexed table that main does not. If
    // checkpoint pulls the schema from main, this index is invisible and the
    // checkpoint either skips updating it or panics on a missing table id.
    conn.execute("CREATE TABLE aux.indexed_t(id INTEGER PRIMARY KEY, val INTEGER)")?;
    conn.execute("CREATE INDEX aux.idx_indexed_t_val ON indexed_t(val)")?;

    for i in 0..32 {
        conn.execute(format!(
            "INSERT INTO aux.indexed_t VALUES ({i}, {})",
            i * 10
        ))?;
    }

    // Should complete without panicking. The pre-fix panic was
    // "checkpoint index struct missing before BTreeCreateIndex" — the
    // CheckpointStateMachine built its index_id_to_index from the main DB's
    // schema, which doesn't contain aux's index, so a WriteRow phase referencing
    // aux's index tripped on the missing entry.
    let rows = conn.pragma_query("aux.wal_checkpoint(TRUNCATE)")?;
    assert_eq!(
        rows.len(),
        1,
        "wal_checkpoint(TRUNCATE) should return exactly one row"
    );

    Ok(())
}

/// A single transaction that writes to both the main DB and an attached MVCC
/// database must commit changes to both.  Note: WAL mode does not provide
/// cross-file transactionality — each DB commits independently.
#[turso_macros::test]
fn test_cross_database_transaction(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;

    let aux_path = tmp_db.path.with_extension("aux_cross.db");
    create_mvcc_db(&tmp_db.io, &aux_path)?;

    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn.execute("CREATE TABLE main_t(x INTEGER)")?;
    conn.execute("CREATE TABLE aux.aux_t(y INTEGER)")?;

    // Write to both databases in a single transaction
    conn.execute("BEGIN")?;
    conn.execute("INSERT INTO main_t VALUES (1)")?;
    conn.execute("INSERT INTO aux.aux_t VALUES (2)")?;
    conn.execute("COMMIT")?;

    // Both tables should have the committed data
    let main_rows: Vec<(i64,)> = conn.exec_rows("SELECT x FROM main_t");
    assert_eq!(main_rows, vec![(1,)]);
    let aux_rows: Vec<(i64,)> = conn.exec_rows("SELECT y FROM aux.aux_t");
    assert_eq!(aux_rows, vec![(2,)]);

    // A second connection should also see the committed data
    let conn2 = tmp_db.connect_limbo();
    conn2.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    let main_rows: Vec<(i64,)> = conn2.exec_rows("SELECT x FROM main_t");
    assert_eq!(main_rows, vec![(1,)]);
    let aux_rows: Vec<(i64,)> = conn2.exec_rows("SELECT y FROM aux.aux_t");
    assert_eq!(aux_rows, vec![(2,)]);

    Ok(())
}

/// Within an explicit transaction, a SELECT on an attached MVCC database followed
/// by an INSERT must upgrade the attached DB's MVCC transaction from read to
/// write mode so that the commit succeeds.
#[turso_macros::test]
fn test_attached_mvcc_read_to_write_upgrade(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;

    let aux_path = tmp_db.path.with_extension("aux_upgrade.db");
    create_mvcc_db(&tmp_db.io, &aux_path)?;

    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn.execute("CREATE TABLE aux.t(x INTEGER)")?;

    // Begin an explicit transaction, read first (starts Read tx on aux),
    // then write (must upgrade to Write tx on aux).
    conn.execute("BEGIN")?;
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT COUNT(*) FROM aux.t");
    assert_eq!(rows, vec![(0,)]);
    conn.execute("INSERT INTO aux.t VALUES (1)")?;
    conn.execute("COMMIT")?;

    // Verify the insert was committed
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT x FROM aux.t");
    assert_eq!(rows, vec![(1,)]);

    Ok(())
}

/// Statement-level rollback on an attached MVCC database must clean up the
/// MvStore write_set via the savepoint mechanism.  An FK constraint violation
/// triggers a statement rollback; the subsequent COMMIT must succeed because
/// the stale write_set entries were undone by the savepoint rollback.
#[turso_macros::test]
fn test_stmt_rollback_on_attached_mvcc_db(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();

    let conn = tmp_db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;

    let aux_path = tmp_db.path.with_extension("aux_savepoint.db");
    create_mvcc_db(&tmp_db.io, &aux_path)?;

    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn.execute("PRAGMA foreign_keys = ON")?;

    // Setup parent/child tables with FK constraint on the attached DB
    conn.execute("CREATE TABLE aux.parent(id INTEGER PRIMARY KEY)")?;
    conn.execute(
        "CREATE TABLE aux.child(id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id))",
    )?;
    conn.execute("INSERT INTO aux.parent VALUES (1)")?;
    conn.execute("INSERT INTO aux.child VALUES (1, 1)")?;

    // Open a concurrent transaction on a second connection
    let conn2 = tmp_db.connect_limbo();
    conn2.execute("PRAGMA foreign_keys = ON")?;
    conn2.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn2.execute("BEGIN CONCURRENT")?;

    // DELETE from parent fails due to FK constraint — triggers statement-level
    // rollback of the MVCC version changes on the attached DB's MvStore.
    let result = conn2.execute("DELETE FROM aux.parent WHERE id = 1");
    assert_that!(result).is_err();

    // COMMIT must succeed — the write_set should be clean after the
    // statement savepoint rollback on the attached MvStore.
    conn2.execute("COMMIT")?;

    // Verify original data is intact
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT id FROM aux.parent");
    assert_eq!(rows, vec![(1,)]);

    Ok(())
}

/// Same as test_stmt_rollback_on_attached_mvcc_db but with an index on the
/// child table, exercising the index version rollback path on the attached DB.
#[turso_macros::test]
fn test_stmt_rollback_on_attached_mvcc_db_with_index(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();

    let conn = tmp_db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;

    let aux_path = tmp_db.path.with_extension("aux_savepoint_idx.db");
    create_mvcc_db(&tmp_db.io, &aux_path)?;

    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn.execute("PRAGMA foreign_keys = ON")?;

    conn.execute("CREATE TABLE aux.parent(id INTEGER PRIMARY KEY)")?;
    conn.execute(
        "CREATE TABLE aux.child(id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id))",
    )?;
    conn.execute("CREATE INDEX aux.idx_child_parent ON child(parent_id)")?;
    conn.execute("INSERT INTO aux.parent VALUES (1)")?;
    conn.execute("INSERT INTO aux.child VALUES (1, 1)")?;

    let conn2 = tmp_db.connect_limbo();
    conn2.execute("PRAGMA foreign_keys = ON")?;
    conn2.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn2.execute("BEGIN CONCURRENT")?;

    // DELETE from parent fails due to FK constraint. With the index on
    // child(parent_id), the rollback must also undo index version changes
    // on the attached MvStore.
    let result = conn2.execute("DELETE FROM aux.parent WHERE id = 1");
    assert_that!(result).is_err();

    conn2.execute("COMMIT")?;

    let rows: Vec<(i64,)> = conn.exec_rows("SELECT id FROM aux.parent");
    assert_eq!(rows, vec![(1,)]);

    Ok(())
}

/// A UNIQUE failure on a TEMP table inside an explicit MVCC transaction must
/// undo that statement's TEMP writes. TEMP has no MvStore, so the pager
/// savepoint opened for it has to be rolled back with the statement.
#[turso_macros::test]
fn test_mvcc_temp_stmt_rollback_unique(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;

    conn.execute("CREATE TEMP TABLE t(x UNIQUE)")?;
    conn.execute("INSERT INTO t VALUES(1)")?;
    conn.execute("BEGIN")?;
    assert_that!(conn.execute("INSERT INTO t VALUES(2),(1)")).is_err();
    conn.execute("COMMIT")?;

    let rows: Vec<(i64,)> = conn.exec_rows("SELECT x FROM t ORDER BY x");
    assert_eq!(rows, vec![(1,)]);
    Ok(())
}

/// Same statement rollback when the UNIQUE failure is on a main table written
/// by a TEMP trigger. Both the TEMP rows and the trigger's main writes from
/// that statement must disappear.
#[turso_macros::test]
fn test_mvcc_temp_stmt_rollback_unique_via_trigger(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;

    conn.execute("CREATE TABLE m(x UNIQUE)")?;
    conn.execute("INSERT INTO m VALUES(1)")?;
    conn.execute("CREATE TEMP TABLE t(x)")?;
    conn.execute(
        "CREATE TEMP TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO m VALUES(new.x); END",
    )?;
    conn.execute("BEGIN")?;
    assert_that!(conn.execute("INSERT INTO t VALUES(2),(1)")).is_err();
    conn.execute("COMMIT")?;

    let temp_rows: Vec<(i64,)> = conn.exec_rows("SELECT x FROM t ORDER BY x");
    let main_rows: Vec<(i64,)> = conn.exec_rows("SELECT x FROM m ORDER BY x");
    assert_that!(temp_rows).is_empty();
    assert_eq!(main_rows, vec![(1,)]);
    Ok(())
}

/// A successful TEMP write in an explicit MVCC transaction must keep its row
/// when a later statement rolls back. That is the statement savepoint release
/// path: the first write is no longer undoable by the next statement abort.
#[turso_macros::test]
fn test_mvcc_temp_stmt_release_keeps_successful_write(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;

    conn.execute("CREATE TEMP TABLE t(x UNIQUE)")?;
    conn.execute("INSERT INTO t VALUES(1)")?;
    conn.execute("BEGIN")?;
    conn.execute("INSERT INTO t VALUES(2)")?;
    assert_that!(conn.execute("INSERT INTO t VALUES(3),(1)")).is_err();
    conn.execute("COMMIT")?;

    let rows: Vec<(i64,)> = conn.exec_rows("SELECT x FROM t ORDER BY x");
    assert_eq!(rows, vec![(1,), (2,)]);
    Ok(())
}

/// A deferred FK constraint violation detected at autocommit time must roll back
/// changes on attached MVCC databases, not just the main DB.  The attached DB
/// should be unchanged after the failed autocommit statement.
#[turso_macros::test]
fn test_deferred_fk_violation_rolls_back_attached_mvcc(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();

    let conn = tmp_db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;

    let aux_path = tmp_db.path.with_extension("aux_deferred_fk.db");
    create_mvcc_db(&tmp_db.io, &aux_path)?;

    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn.execute("PRAGMA foreign_keys = ON")?;

    // Both tables on the attached DB with a DEFERRED FK constraint.
    conn.execute("CREATE TABLE aux.parent(id INTEGER PRIMARY KEY)")?;
    conn.execute(
        "CREATE TABLE aux.child(id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)",
    )?;
    conn.execute("INSERT INTO aux.parent VALUES (1)")?;

    // In autocommit mode, insert a child row referencing a non-existent parent.
    // The deferred FK check fires at commit (halt) and must roll back the
    // insert on the attached DB.
    let result = conn.execute("INSERT INTO aux.child VALUES (1, 999)");
    assert_that!(result).is_err();

    // The attached DB must be empty — the deferred FK rollback should have
    // reverted the insert.
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT id FROM aux.child");
    assert_that!(rows).is_empty();

    // The connection should still be usable for subsequent operations.
    conn.execute("INSERT INTO aux.child VALUES (1, 1)")?;
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT id FROM aux.child");
    assert_eq!(rows, vec![(1,)]);

    Ok(())
}

/// ROLLBACK TO a named savepoint must revert changes on attached MVCC databases,
/// not just the main DB.
#[turso_macros::test]
fn test_named_savepoint_rollback_reverts_attached_mvcc(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();

    let conn = tmp_db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;

    let aux_path = tmp_db.path.with_extension("aux_named_sp.db");
    create_mvcc_db(&tmp_db.io, &aux_path)?;

    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn.execute("CREATE TABLE main_t(x INTEGER)")?;
    conn.execute("CREATE TABLE aux.aux_t(y INTEGER)")?;

    // Insert a baseline row before the savepoint
    conn.execute("BEGIN")?;
    conn.execute("INSERT INTO main_t VALUES (1)")?;
    conn.execute("INSERT INTO aux.aux_t VALUES (1)")?;

    // Open a named savepoint, insert more data, then rollback to it
    conn.execute("SAVEPOINT sp1")?;
    conn.execute("INSERT INTO main_t VALUES (2)")?;
    conn.execute("INSERT INTO aux.aux_t VALUES (2)")?;

    conn.execute("ROLLBACK TO sp1")?;

    // The rows inserted after the savepoint should be gone on both DBs
    conn.execute("RELEASE sp1")?;
    conn.execute("COMMIT")?;

    let main_rows: Vec<(i64,)> = conn.exec_rows("SELECT x FROM main_t ORDER BY x");
    assert_eq!(
        main_rows,
        vec![(1,)],
        "Main DB should only have pre-savepoint row"
    );

    let aux_rows: Vec<(i64,)> = conn.exec_rows("SELECT y FROM aux.aux_t ORDER BY y");
    assert_eq!(
        aux_rows,
        vec![(1,)],
        "Attached DB should only have pre-savepoint row"
    );

    Ok(())
}

/// RELEASE of a named savepoint that started a transaction must commit changes
/// on both main and attached MVCC databases.
#[turso_macros::test]
fn test_named_savepoint_release_commits_attached_mvcc(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let _ = env_logger::try_init();

    let conn = tmp_db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;

    let aux_path = tmp_db.path.with_extension("aux_named_sp_rel.db");
    create_mvcc_db(&tmp_db.io, &aux_path)?;

    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    conn.execute("CREATE TABLE main_t(x INTEGER)")?;
    conn.execute("CREATE TABLE aux.aux_t(y INTEGER)")?;

    // SAVEPOINT in autocommit mode starts a transaction; RELEASE commits it.
    conn.execute("SAVEPOINT sp1")?;
    conn.execute("INSERT INTO main_t VALUES (1)")?;
    conn.execute("INSERT INTO aux.aux_t VALUES (2)")?;
    conn.execute("RELEASE sp1")?;

    // Both databases should have the committed data
    let main_rows: Vec<(i64,)> = conn.exec_rows("SELECT x FROM main_t");
    assert_eq!(main_rows, vec![(1,)]);

    let aux_rows: Vec<(i64,)> = conn.exec_rows("SELECT y FROM aux.aux_t");
    assert_eq!(aux_rows, vec![(2,)]);

    // A second connection should also see the committed data
    let conn2 = tmp_db.connect_limbo();
    conn2.execute(format!("ATTACH '{}' AS aux", aux_path.display()))?;
    let main_rows: Vec<(i64,)> = conn2.exec_rows("SELECT x FROM main_t");
    assert_eq!(main_rows, vec![(1,)]);
    let aux_rows: Vec<(i64,)> = conn2.exec_rows("SELECT y FROM aux.aux_t");
    assert_eq!(aux_rows, vec![(2,)]);

    Ok(())
}

/// RELEASE that commits the transaction must not fail when the commit runs an
/// automatic checkpoint that waits on I/O.
#[turso_macros::test]
fn test_named_savepoint_release_with_checkpoint_on_commit(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;
    conn.execute("PRAGMA mvcc_checkpoint_threshold = 0")?;
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")?;

    conn.execute("SAVEPOINT sp1")?;
    conn.execute("INSERT INTO t(v) VALUES ('x')")?;
    conn.execute("RELEASE sp1")?;

    let rows: Vec<(i64,)> = conn.exec_rows("SELECT count(*) FROM t");
    assert_eq!(rows, vec![(1,)]);

    Ok(())
}

/// Attaching a :memory: database must succeed even when the main DB uses MVCC,
/// since in-memory databases do not have a journal mode to conflict with.
#[turso_macros::test(mvcc)]
fn test_attach_memory_db_always_allowed(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    // Main is MVCC (via test attribute), :memory: should still attach fine
    conn.execute("ATTACH ':memory:' AS mem_aux")?;
    conn.execute("CREATE TABLE mem_aux.t(x INTEGER)")?;
    conn.execute("INSERT INTO mem_aux.t VALUES (42)")?;
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT x FROM mem_aux.t");
    assert_eq!(rows, vec![(42,)]);
    Ok(())
}

/// The same attach-memory path must also work when the main database is both
/// encrypted and running in MVCC mode.
#[turso_macros::test]
fn test_attach_memory_db_allowed_on_encrypted_mvcc_main(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let db_path = tmp_db.path.with_extension("encrypted_mvcc_main.db");
    let hex_key = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
    let opts = DatabaseOpts::new().with_encryption(true).with_attach(true);
    let enc_opts = Some(EncryptionOpts {
        cipher: "aes256gcm".to_string(),
        hexkey: hex_key.to_string(),
    });
    let db = Database::open_file_with_flags(
        tmp_db.io.clone(),
        db_path.to_str().unwrap(),
        OpenFlags::default(),
        opts,
        enc_opts,
        Arc::new(SqliteDialect),
    )?;
    let key = EncryptionKey::from_hex_string(hex_key)?;
    let conn =
        db.connect(ConnectOpts::new(SessionRole::Superuser).with_encryption_key(Some(key)))?;

    conn.pragma_update("journal_mode", "'mvcc'")?;
    conn.execute("CREATE TABLE main_t(x INTEGER)")?;
    conn.execute("INSERT INTO main_t VALUES (7)")?;

    conn.execute("ATTACH ':memory:' AS mem_aux")?;
    conn.execute("CREATE TABLE mem_aux.t(x INTEGER)")?;
    conn.execute("INSERT INTO mem_aux.t VALUES (42)")?;

    let main_rows: Vec<(i64,)> = conn.exec_rows("SELECT x FROM main_t");
    assert_eq!(main_rows, vec![(7,)]);
    let aux_rows: Vec<(i64,)> = conn.exec_rows("SELECT x FROM mem_aux.t");
    assert_eq!(aux_rows, vec![(42,)]);
    Ok(())
}

#[turso_macros::test]
fn test_add_then_drop_table_in_same_tx_then_recover(db: TempDatabase) -> anyhow::Result<()> {
    let path = db.path.clone();
    let io = db.io.clone();

    {
        let conn = db.connect_limbo();
        [
            "pragma journal_mode = 'mvcc'",
            "begin",
            "create table t(a)",
            "drop table t",
            "commit",
        ]
        .iter()
        .try_for_each(|sql| conn.execute(sql))?;
    }
    drop(db);

    Database::open_file(io, path.to_str().unwrap(), Arc::new(SqliteDialect))?;

    Ok(())
}

/// Reproducer for #6207-like panic: create table, insert data, drop table across
/// transactions, checkpoint, then recover. The logical log may contain data row
/// inserts for a table whose schema entry was checkpointed and then dropped,
/// leaving the table_id absent from table_id_to_rootpage on recovery.
#[turso_macros::test]
fn test_create_insert_drop_checkpoint_recover(db: TempDatabase) -> anyhow::Result<()> {
    let path = db.path.clone();
    let io = db.io.clone();

    {
        let conn = db.connect_limbo();
        conn.execute("pragma journal_mode = 'mvcc'")?;

        // Tx1: create table and insert rows
        conn.execute("begin")?;
        conn.execute("create table t(a integer, b text)")?;
        for i in 0..100 {
            conn.execute(format!("insert into t values({i}, 'row_{i}')"))?;
        }
        conn.execute("commit")?;

        // Tx2: drop the table
        conn.execute("begin")?;
        conn.execute("drop table t")?;
        conn.execute("commit")?;

        // Checkpoint to flush to btree and advance persistent_tx_ts_max
        let conn2 = db.connect_limbo();
        conn2.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;

        // Tx3: create another table and insert (this will be above cutoff if
        // the pod is killed before next checkpoint)
        conn.execute("begin")?;
        conn.execute("create table t2(x integer)")?;
        for i in 0..50 {
            conn.execute(format!("insert into t2 values({i})"))?;
        }
        conn.execute("commit")?;
    }
    drop(db);

    // Reopen — triggers bootstrap / log replay
    Database::open_file(io.clone(), path.to_str().unwrap(), Arc::new(SqliteDialect))?;

    Ok(())
}

/// Reproducer for #7475: MVCC recovery detects virtual tables by
/// substring-matching the schema SQL for "create virtual", so a regular
/// table whose SQL merely contains that substring (e.g. in a column
/// DEFAULT literal) is misclassified as a virtual table and recovery
/// fails with "sqlite_schema root_page must be 0 for table".
#[turso_macros::test]
fn test_recover_table_with_create_virtual_substring_in_sql(db: TempDatabase) -> anyhow::Result<()> {
    let path = db.path.clone();
    let io = db.io.clone();

    {
        let conn = db.connect_limbo();
        conn.execute("pragma journal_mode = 'mvcc'")?;
        conn.execute("create table t(x text default 'create virtual')")?;
        conn.execute("insert into t default values")?;
    }
    drop(db);

    // Reopen — triggers bootstrap / log replay; must not report corruption.
    let db = Database::open_file(io, path.to_str().unwrap(), Arc::new(SqliteDialect))?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    let rows: Vec<(String,)> = conn.exec_rows("select x from t");
    assert_eq!(rows, vec![("create virtual".to_string(),)]);

    Ok(())
}

/// Same-tx CREATE INDEX + DROP INDEX: the index schema row is inserted and
/// deleted in the same transaction, producing an insert-delete cycle in
/// sqlite_schema that must not panic during log replay.
#[turso_macros::test]
fn test_create_drop_index_same_tx_recover(db: TempDatabase) -> anyhow::Result<()> {
    let path = db.path.clone();
    let io = db.io.clone();

    {
        let conn = db.connect_limbo();
        conn.execute("pragma journal_mode = 'mvcc'")?;
        conn.execute("create table t(id integer primary key, v text)")?;
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;

        conn.execute("begin")?;
        conn.execute("create index idx_t_v on t(v)")?;
        conn.execute("drop index idx_t_v")?;
        conn.execute("commit")?;
    }
    drop(db);

    Database::open_file(io, path.to_str().unwrap(), Arc::new(SqliteDialect))?;

    Ok(())
}

/// The transactions of the log change the order of the keys of an index and the table that
/// has it, between writes to the index. Replay reads the keys of each write in the order
/// that the index had at that time. The first rows are written before a checkpoint, so
/// the log also deletes entries that only the database file has.
#[turso_macros::test]
fn test_recover_index_whose_definition_changes_in_the_log(db: TempDatabase) -> anyhow::Result<()> {
    const LOG: &[&str] = &[
        "insert into t values (3, 'c', 3), (4, 'D', 4)",
        "drop index i",
        "create index i on t(v collate nocase desc, n)",
        "insert into t values (5, 'b', 5), (6, 'E', 6)",
        "delete from t where v = 'a'",
        // Another table with an index, which the log drops and creates again below.
        "create table other(v text unique, n)",
        "insert into other values ('x', 1), ('Y', 2)",
        "alter table t rename to u",
        "update u set v = v || 'z' where n = 3",
        "alter table u rename column v to w",
        "update u set w = 'F' where n = 4",
        // The entries that this transaction deletes are in the old order, and the entries
        // that it inserts are in the new order.
        "begin",
        "delete from u where n = 5",
        // The transaction writes to the old index and then drops it, so this entry is in no
        // index after the transaction.
        "insert into u values (9, 'old', 9)",
        "drop index i",
        "create index i on u(n desc, w)",
        "insert into u values (7, 'g', 7), (8, 'H', 8)",
        "delete from u where n = 9",
        "commit",
        "drop table other",
        "create table other(n, v text collate nocase unique)",
        "insert into other values (1, 'x'), (2, 'Y')",
        "delete from u where n = 8",
    ];
    let path = db.path.clone();
    let io = db.io.clone();
    let check = |conn: &Arc<turso_core::Connection>, when: &str| {
        let by_index: Vec<(i64, String)> =
            conn.exec_rows("select n, w from u indexed by i where n > 0 order by n desc");
        let expected = [(7, "g"), (6, "E"), (4, "F"), (3, "cz"), (2, "B")];
        assert_eq!(
            by_index,
            expected.map(|(n, w)| (n, w.to_string())).to_vec(),
            "{when}"
        );
        let other: Vec<(i64,)> = conn.exec_rows("select n from other where v = 'y'");
        assert_eq!(other, vec![(2,)], "{when}");
        let integrity: Vec<(String,)> = conn.exec_rows("pragma integrity_check");
        assert_eq!(integrity, vec![("ok".to_string(),)], "{when}");
    };

    {
        let conn = db.connect_limbo();
        conn.execute("pragma journal_mode = 'mvcc'")?;
        conn.execute("create table t(id integer primary key, v text, n)")?;
        conn.execute("create index i on t(v)")?;
        conn.execute("insert into t values (1, 'a', 1), (2, 'B', 2)")?;
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
        conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")?;
        for sql in LOG {
            conn.execute(sql)?;
        }
        check(&conn, "before the reopen");
    }
    drop(db);

    {
        let db = Database::open_file(io.clone(), path.to_str().unwrap(), Arc::new(SqliteDialect))?;
        let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
        check(&conn, "after the replay");
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
        check(&conn, "after the checkpoint");
    }
    let db = Database::open_file(io, path.to_str().unwrap(), Arc::new(SqliteDialect))?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    check(&conn, "after the second open");

    Ok(())
}

/// CREATE TABLE followed by RENAME in the same transaction creates and deletes
/// a schema row for a B-tree id that still survives under a new schema row.
/// Rows for the surviving table must remain durable after recovery.
#[turso_macros::test]
fn test_create_rename_insert_same_tx_recover_then_checkpoint(
    db: TempDatabase,
) -> anyhow::Result<()> {
    let path = db.path.clone();
    let io = db.io.clone();

    {
        let conn = db.connect_limbo();
        conn.execute("pragma journal_mode = 'mvcc'")?;

        conn.execute("begin")?;
        conn.execute("create table t(id integer primary key, v text)")?;
        conn.execute("alter table t rename to t2")?;
        conn.execute("insert into t2 values (1, 'one'), (2, 'two')")?;
        conn.execute("commit")?;
    }
    drop(db);

    {
        let db = Database::open_file(io.clone(), path.to_str().unwrap(), Arc::new(SqliteDialect))?;
        let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
        let rows: Vec<(i64, String)> = conn.exec_rows("select id, v from t2 order by id");
        assert_eq!(rows, vec![(1, "one".to_string()), (2, "two".to_string())]);
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    }

    let db = Database::open_file(io, path.to_str().unwrap(), Arc::new(SqliteDialect))?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    let rows: Vec<(i64, String)> = conn.exec_rows("select id, v from t2 order by id");
    assert_eq!(rows, vec![(1, "one".to_string()), (2, "two".to_string())]);

    Ok(())
}

#[derive(Clone, Copy)]
enum TransientIndexTiming {
    None,
    BeforeRowChanges,
    AfterTransientInserts,
    AfterDeletes,
}

impl TransientIndexTiming {
    fn suffix(self) -> &'static str {
        match self {
            Self::None => "no_idx",
            Self::BeforeRowChanges => "idx_before",
            Self::AfterTransientInserts => "idx_after_inserts",
            Self::AfterDeletes => "idx_after_deletes",
        }
    }
}

/// Deterministic matrix for same-transaction row and transient-index effects.
/// Each case is recovered and then checkpointed so logical-log replay and
/// B-tree persistence both see the same net state.
#[turso_macros::test]
fn test_mvcc_same_tx_row_and_index_lifecycle_matrix(db: TempDatabase) -> anyhow::Result<()> {
    let path = db.path.clone();
    let io = db.io.clone();

    {
        let conn = db.connect_limbo();
        conn.pragma_update("journal_mode", "'mvcc'")?;
    }
    drop(db);

    let index_timings = [
        TransientIndexTiming::None,
        TransientIndexTiming::BeforeRowChanges,
        TransientIndexTiming::AfterTransientInserts,
        TransientIndexTiming::AfterDeletes,
    ];
    let mut case_id = 0;

    for transient_rows in [false, true] {
        for update_delete_existing in [false, true] {
            for index_timing in index_timings {
                case_id += 1;
                let table = format!(
                    "mvcc_same_tx_{}_{}_{}",
                    if transient_rows {
                        "transient"
                    } else {
                        "stable"
                    },
                    if update_delete_existing {
                        "delete_existing"
                    } else {
                        "keep_existing"
                    },
                    index_timing.suffix()
                );
                let base_index = format!("{table}_base_idx");
                let transient_index = format!("{table}_tmp_idx");
                let label = format!(
                    "case {case_id}: transient_rows={transient_rows}, update_delete_existing={update_delete_existing}, index_timing={}",
                    index_timing.suffix()
                );

                {
                    let db = Database::open_file(
                        io.clone(),
                        path.to_str().unwrap(),
                        Arc::new(SqliteDialect),
                    )?;
                    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
                    conn.pragma_update("journal_mode", "'mvcc'")?;
                    conn.execute(format!(
                        "CREATE TABLE {table}(id INTEGER PRIMARY KEY, v TEXT)"
                    ))?;
                    conn.execute(format!(
                        "INSERT INTO {table} VALUES (1, 'original'), (2, 'keep')"
                    ))?;
                    conn.execute(format!("CREATE INDEX {base_index} ON {table}(v)"))?;
                    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
                }

                {
                    let db = Database::open_file(
                        io.clone(),
                        path.to_str().unwrap(),
                        Arc::new(SqliteDialect),
                    )?;
                    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
                    conn.pragma_update("journal_mode", "'mvcc'")?;

                    let create_drop_transient_index = || -> anyhow::Result<()> {
                        conn.execute(format!("CREATE INDEX {transient_index} ON {table}(v)"))?;
                        conn.execute(format!("DROP INDEX {transient_index}"))?;
                        Ok(())
                    };

                    conn.execute("BEGIN")?;
                    if matches!(index_timing, TransientIndexTiming::BeforeRowChanges) {
                        create_drop_transient_index()?;
                    }
                    if transient_rows {
                        conn.execute(format!(
                            "INSERT INTO {table} VALUES (10, 'temp_10'), (11, 'temp_11')"
                        ))?;
                    }
                    if matches!(index_timing, TransientIndexTiming::AfterTransientInserts) {
                        create_drop_transient_index()?;
                    }
                    if update_delete_existing {
                        conn.execute(format!("UPDATE {table} SET v = 'updated' WHERE id = 1"))?;
                        conn.execute(format!("DELETE FROM {table} WHERE id = 1"))?;
                    }
                    if transient_rows {
                        conn.execute(format!("DELETE FROM {table} WHERE id IN (10, 11)"))?;
                    }
                    if matches!(index_timing, TransientIndexTiming::AfterDeletes) {
                        create_drop_transient_index()?;
                    }
                    conn.execute("COMMIT")?;
                }

                for checkpoint_after_recovery in [true, false] {
                    let db = Database::open_file(
                        io.clone(),
                        path.to_str().unwrap(),
                        Arc::new(SqliteDialect),
                    )?;
                    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;

                    let rows_sql = format!("SELECT id, v FROM {table} ORDER BY id");
                    let rows: Vec<(i64, String)> = conn.exec_rows(&rows_sql);
                    let expected_rows = if update_delete_existing {
                        vec![(2, "keep".to_string())]
                    } else {
                        vec![(1, "original".to_string()), (2, "keep".to_string())]
                    };
                    assert_eq!(rows, expected_rows, "{label}");

                    let index_names_sql = format!(
                        "SELECT name FROM sqlite_schema \
                         WHERE type = 'index' AND tbl_name = '{table}' ORDER BY name"
                    );
                    let index_names: Vec<(String,)> = conn.exec_rows(&index_names_sql);
                    assert_eq!(index_names, vec![(base_index.clone(),)], "{label}");

                    let original_ids_sql = format!(
                        "SELECT id FROM {table} INDEXED BY {base_index} \
                         WHERE v = 'original' ORDER BY id"
                    );
                    let original_ids: Vec<(i64,)> = conn.exec_rows(&original_ids_sql);
                    let expected_original_ids = if update_delete_existing {
                        Vec::new()
                    } else {
                        vec![(1,)]
                    };
                    assert_eq!(original_ids, expected_original_ids, "{label}");

                    let updated_ids_sql = format!(
                        "SELECT id FROM {table} INDEXED BY {base_index} \
                         WHERE v = 'updated' ORDER BY id"
                    );
                    let updated_ids: Vec<(i64,)> = conn.exec_rows(&updated_ids_sql);
                    assert_eq!(updated_ids, Vec::<(i64,)>::new(), "{label}");

                    let transient_ids_sql = format!(
                        "SELECT id FROM {table} INDEXED BY {base_index} \
                         WHERE v IN ('temp_10', 'temp_11') ORDER BY id"
                    );
                    let transient_ids: Vec<(i64,)> = conn.exec_rows(&transient_ids_sql);
                    assert_eq!(transient_ids, Vec::<(i64,)>::new(), "{label}");

                    if checkpoint_after_recovery {
                        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
                    }
                }
            }
        }
    }

    Ok(())
}

/// Same-tx create + insert + drop: data rows reference a table_id whose schema
/// entry is created and destroyed in the same transaction.
#[turso_macros::test]
fn test_create_insert_drop_same_tx_recover(db: TempDatabase) -> anyhow::Result<()> {
    let path = db.path.clone();
    let io = db.io.clone();

    {
        let conn = db.connect_limbo();
        conn.execute("pragma journal_mode = 'mvcc'")?;

        conn.execute("begin")?;
        conn.execute("create table t(a integer)")?;
        for i in 0..100 {
            conn.execute(format!("insert into t values({i})"))?;
        }
        conn.execute("drop table t")?;
        conn.execute("commit")?;
    }
    drop(db);

    Database::open_file(io, path.to_str().unwrap(), Arc::new(SqliteDialect))?;

    Ok(())
}

/// Multiple create/drop cycles then recover: exercises the log replay path
/// with multiple table_ids that may or may not be in table_id_to_rootpage.
#[turso_macros::test]
fn test_multiple_create_drop_cycles_recover(db: TempDatabase) -> anyhow::Result<()> {
    let path = db.path.clone();
    let io = db.io.clone();

    {
        let conn = db.connect_limbo();
        conn.execute("pragma journal_mode = 'mvcc'")?;

        for cycle in 0..5 {
            conn.execute("begin")?;
            conn.execute("create table t(a integer, b text)")?;
            for i in 0..50 {
                conn.execute(format!(
                    "insert into t values({i}, 'cycle_{cycle}_row_{i}')"
                ))?;
            }
            conn.execute("commit")?;

            conn.execute("begin")?;
            conn.execute("drop table t")?;
            conn.execute("commit")?;
        }

        // Checkpoint midway
        let conn2 = db.connect_limbo();
        conn2.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;

        // One more cycle after checkpoint
        conn.execute("begin")?;
        conn.execute("create table t(a integer, b text)")?;
        for i in 0..50 {
            conn.execute(format!("insert into t values({i}, 'final_row_{i}')"))?;
        }
        conn.execute("commit")?;

        conn.execute("begin")?;
        conn.execute("drop table t")?;
        conn.execute("commit")?;
    }
    drop(db);

    Database::open_file(io, path.to_str().unwrap(), Arc::new(SqliteDialect))?;

    Ok(())
}

/// Regression test for tursodatabase/turso#5790:
/// "Btree cursor should have a record when deleting a row that only exists in the btree".
///
/// Under MVCC, an UPDATE compiles to a delete-then-insert sequence using a
/// DeferredSeek. When the row to be updated only lives in the btree (no MVCC
/// version cached in memory), the VDBE never calls Column on the table cursor,
/// so the cursor's record is not materialized before MvccLazyCursor::delete()
/// runs. The synchronous record fetch inside delete() was not IO-reentrant
/// w.r.t. delete_from_table_or_index's side effects and would return None,
/// tripping a corruption assertion. PR #6306 pre-fetches the record when the
/// cursor sits on a btree-only row to keep the synchronous path safe.
///
/// Recipe: insert a wide-enough row (a 4 KiB blob) under MVCC, run
/// wal_checkpoint(TRUNCATE) so the row is flushed to the btree and the WAL is
/// reset, close the database, reopen it, and UPDATE the row by primary key.
/// Without the fix, the UPDATE returns
/// `Corrupt database: Btree cursor should have a record when deleting a row
/// that only exists in the btree`.
#[turso_macros::test]
fn test_mvcc_update_btree_only_row_after_truncate_checkpoint(
    db: TempDatabase,
) -> anyhow::Result<()> {
    let path = db.path.clone();
    let io = db.io.clone();

    // Phase 1: enable MVCC, insert a row, then truncate-checkpoint so the row
    // ends up exclusively in the btree on the next open.
    {
        let conn = db.connect_limbo();
        conn.pragma_update("journal_mode", "'mvcc'")?;
        conn.execute("CREATE TABLE quint_corrupt (key TEXT PRIMARY KEY, value BLOB)")?;
        conn.execute("INSERT INTO quint_corrupt (key, value) VALUES ('k0', zeroblob(4096))")?;
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    }
    drop(db);

    // Phase 2: reopen and UPDATE the btree-only row. Pre-fix this raised
    // a corruption error from MvccLazyCursor::delete().
    let db = Database::open_file(io, path.to_str().unwrap(), Arc::new(SqliteDialect))?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    conn.pragma_update("journal_mode", "'mvcc'")?;
    conn.execute("UPDATE quint_corrupt SET value = zeroblob(32) WHERE key = 'k0'")?;

    let rows: Vec<(String, i64)> = conn.exec_rows("SELECT key, length(value) FROM quint_corrupt");
    assert_eq!(rows, vec![("k0".to_string(), 32)]);

    Ok(())
}

/// Regression test for https://github.com/tursodatabase/turso/issues/8067
///
/// Under MVCC, an UPSERT (`ON CONFLICT(v) DO UPDATE SET id = excluded.id`) on a
/// checkpointed row probes the new `INTEGER PRIMARY KEY` with `NotExists` on the
/// table cursor before re-seeking to the conflicting rowid and deleting it.
/// `MvccLazyCursor::exists` moved the underlying B-tree cursor during a miss
/// without clearing `current_pos`, causing the subsequent `SeekRowid` equality
/// fast-path to short-circuit and `Delete` to fail with a false corruption error.
#[turso_macros::test]
fn test_mvcc_checkpointed_upsert_changing_ipk(db: TempDatabase) -> anyhow::Result<()> {
    let conn = db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT UNIQUE)")?;
    conn.execute("INSERT INTO t VALUES (1, 'one'), (2, 'two')")?;
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;

    conn.execute("INSERT INTO t VALUES (3, 'one') ON CONFLICT(v) DO UPDATE SET id = excluded.id")?;
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;

    let integrity: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
    assert_eq!(integrity, vec![("ok".to_string(),)]);

    let by_pk: Vec<(i64, String)> = conn.exec_rows("SELECT id, v FROM t ORDER BY id");
    assert_eq!(by_pk, vec![(2, "two".to_string()), (3, "one".to_string())]);

    let by_idx: Vec<(i64, String)> =
        conn.exec_rows("SELECT id, v FROM t INDEXED BY sqlite_autoindex_t_1 ORDER BY v");
    assert_eq!(by_idx, vec![(3, "one".to_string()), (2, "two".to_string())]);

    Ok(())
}

/// Regression test for https://github.com/tursodatabase/turso/issues/7578
///
/// An active MVCC index scan must not return a row deleted after the scan
/// cursor was opened. Pre-fix, the scan panicked with
/// `index shadow scan diverged from query_btree_version_is_valid` in
/// core/mvcc/cursor.rs (or, without the assertion, returned the deleted row).
#[turso_macros::test]
fn test_mvcc_index_scan_does_not_return_row_deleted_mid_scan(
    db: TempDatabase,
) -> anyhow::Result<()> {
    fn next_pair(stmt: &mut turso_core::Statement) -> anyhow::Result<Option<(i64, i64)>> {
        loop {
            match stmt.step()? {
                StepResult::Row => {
                    let row = stmt.row().unwrap();
                    return Ok(Some((row.get::<i64>(0)?, row.get::<i64>(1)?)));
                }
                StepResult::Done => return Ok(None),
                StepResult::IO => {
                    stmt._io().step()?;
                }
                StepResult::Yield => {}
                other => anyhow::bail!("unexpected step result: {other:?}"),
            }
        }
    }

    let conn = db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, x)")?;
    conn.execute("CREATE INDEX t_x ON t(x)")?;

    conn.execute("INSERT INTO t VALUES (1,1),(2,3),(3,4),(4,5)")?;
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;

    // Creates an MVCC-only index entry (x=2,id=2) shadowing the durable
    // old index entry (x=3,id=2).
    conn.execute("UPDATE t SET x=2 WHERE id=2")?;

    let mut scan = conn.prepare("SELECT id,x FROM t INDEXED BY t_x WHERE x>=1 ORDER BY x")?;

    assert_eq!(next_pair(&mut scan)?, Some((1, 1)));
    assert_eq!(next_pair(&mut scan)?, Some((2, 2)));

    // Delete a later durable index key while the original index cursor is still open.
    conn.execute("DELETE FROM t WHERE id=4")?;

    let mut rest = Vec::new();
    while let Some(row) = next_pair(&mut scan)? {
        rest.push(row);
    }

    assert_eq!(rest, vec![(3, 4)]);
    Ok(())
}

// Regression coverage for issue #7638: an abandoned MVCC post-commit
// auto-checkpoint combined with GC resurrects a deleted row and corrupts the
// secondary index.

fn open_file_conn(path: &str) -> Arc<turso_core::Connection> {
    let io = Arc::new(turso_core::PlatformIO::new().unwrap());
    let db = Database::open_file_with_flags(
        io,
        path,
        OpenFlags::default(),
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    db.connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap()
}

fn collect(conn: &Arc<turso_core::Connection>, sql: &str) -> Vec<Vec<turso_core::Value>> {
    let mut stmt = conn.prepare(sql).unwrap();
    let mut rows = Vec::new();
    loop {
        match stmt.step().unwrap() {
            StepResult::Row => rows.push(stmt.row().unwrap().get_values().cloned().collect()),
            StepResult::Done => return rows,
            StepResult::IO => stmt._io().step().unwrap(),
            StepResult::Yield => {}
            other => panic!("unexpected step result for {sql}: {other:?}"),
        }
    }
}

/// Step `sql`, counting IO/Yield pauses, and abandon the statement (drop it
/// mid-flight) once `pause_target` pauses have been observed. Returns whether
/// the statement was abandoned before completing.
fn abandon_after_pause(conn: &Arc<turso_core::Connection>, sql: &str, pause_target: usize) -> bool {
    let mut stmt = conn.prepare(sql).unwrap();
    let mut pauses = 0usize;
    loop {
        match stmt.step().unwrap() {
            StepResult::IO => {
                pauses += 1;
                stmt._io().step().unwrap();
                if pauses == pause_target {
                    drop(stmt);
                    return true;
                }
            }
            StepResult::Yield => {
                pauses += 1;
                if pauses == pause_target {
                    drop(stmt);
                    return true;
                }
            }
            StepResult::Row => {}
            StepResult::Done => return false,
            other => panic!("unexpected step result for {sql}: {other:?}"),
        }
    }
}

/// Issue #7638: a post-commit auto-checkpoint abandoned after CommitPagerTxn
/// advanced the durable boundary (but before the checkpoint's own chain GC)
/// leaves superseded versions whose insert is durable but whose
/// `btree_resident` flag is unset. GC must retain them until the physical
/// delete/overwrite is checkpointed; dropping them makes a later DELETE skip
/// the B-tree write, resurrecting the stale table row while the sibling index
/// delete is still applied, corrupting the secondary index.
#[test]
fn test_issue_7638_gc_after_abandoned_checkpoint_does_not_resurrect_row() {
    const ROWS: i64 = 1_500;
    const TARGET: i64 = 1_500;
    let pause_target = 9;

    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("gc-witness-indexed.db");
    let path = path.to_str().unwrap();

    let conn = open_file_conn(path);
    conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn.execute("PRAGMA mvcc_gc_threshold = 1").unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX t_v ON t(v)").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();

    conn.execute("BEGIN CONCURRENT").unwrap();
    for id in 1..=ROWS {
        conn.execute(format!("INSERT INTO t VALUES({id}, 'old{id}')"))
            .unwrap();
    }

    // COMMIT triggers a post-commit auto-checkpoint (threshold 0); abandon it
    // after CommitPagerTxn has advanced the durable boundary but before the
    // checkpoint's own chain GC runs.
    assert!(abandon_after_pause(&conn, "COMMIT", pause_target));
    assert_eq!(
        collect(&conn, "SELECT count(*) FROM t")[0][0]
            .as_int()
            .unwrap(),
        ROWS
    );

    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    // The UPDATE supersedes the checkpointed insert version and (with
    // mvcc_gc_threshold=1) lets GC consider dropping it; the DELETE must then
    // still be written through to the B-tree.
    conn.execute(format!("UPDATE t SET v = 'mid' WHERE id = {TARGET}"))
        .unwrap();
    conn.execute(format!("DELETE FROM t WHERE id = {TARGET}"))
        .unwrap();

    assert_eq!(
        collect(&conn, &format!("SELECT id, v FROM t WHERE id = {TARGET}")),
        Vec::<Vec<turso_core::Value>>::new()
    );

    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let table_rows = collect(&conn, &format!("SELECT id, v FROM t WHERE id = {TARGET}"));
    let index_rows = collect(
        &conn,
        &format!("SELECT id, v FROM t INDEXED BY t_v WHERE v = 'old{TARGET}'"),
    );
    let integrity = collect(&conn, "PRAGMA integrity_check");

    assert_eq!(table_rows, Vec::<Vec<turso_core::Value>>::new());
    assert_eq!(index_rows, Vec::<Vec<turso_core::Value>>::new());
    assert_eq!(integrity, vec![vec![turso_core::Value::build_text("ok")]]);
}

/// Each insert and delete of one UNIQUE key leaves a dead index entry (key, rowid).
/// No checkpoint runs, so no entry is in the B-tree. GC must remove these entries.
/// If it does not, the uniqueness probe of each INSERT reads all earlier entries,
/// and the work of the churn is quadratic.
#[cfg(debug_assertions)]
#[test]
fn test_mvcc_gc_removes_uncheckpointed_unique_churn_entries() {
    const CYCLES: u64 = 2_000;
    let db = test_db::MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn.execute("PRAGMA mvcc_gc_threshold = 1").unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, k TEXT UNIQUE)")
        .unwrap();
    let mut insert = conn.prepare("INSERT INTO t(k) VALUES ('key')").unwrap();
    let mut examined_before = 0;
    let mut last_examined = 0;
    for _ in 0..CYCLES {
        insert.reset().unwrap();
        insert.run_with_row_callback(|_| Ok(())).unwrap();
        conn.execute("DELETE FROM t WHERE k = 'key'").unwrap();
        let examined = insert.metrics().cursor_work.mvcc_entries_examined;
        last_examined = examined - examined_before;
        examined_before = examined;
    }
    assert!(
        last_examined < 10,
        "the last INSERT examined {last_examined} MVCC entries after {CYCLES} cycles"
    );
}

/// The same churn as `test_mvcc_gc_removes_uncheckpointed_unique_churn_entries`, with the
/// default GC settings. The incremental GC runs too seldom to keep the dead index entries
/// few, so the index scans that meet them must remove them.
#[cfg(debug_assertions)]
#[test]
fn test_mvcc_index_scan_prunes_unique_churn_entries_with_default_gc() {
    const CYCLES: u64 = 2_000;
    let db = test_db::MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, k TEXT UNIQUE)")
        .unwrap();
    let mut insert = conn.prepare("INSERT INTO t(k) VALUES ('key')").unwrap();
    let mut examined_before = 0;
    let mut last_examined = 0;
    for _ in 0..CYCLES {
        insert.reset().unwrap();
        insert.run_with_row_callback(|_| Ok(())).unwrap();
        conn.execute("DELETE FROM t WHERE k = 'key'").unwrap();
        let examined = insert.metrics().cursor_work.mvcc_entries_examined;
        last_examined = examined - examined_before;
        examined_before = examined;
    }
    assert!(
        last_examined < 10,
        "the last INSERT examined {last_examined} MVCC entries after {CYCLES} cycles"
    );
}

/// A reader that began before a churn of one UNIQUE key must still see the row of its
/// snapshot when index scans of the churn prune dead index entries.
#[test]
fn test_mvcc_index_scan_pruning_keeps_rows_of_open_snapshot() {
    const CYCLES: usize = 200;
    let db = test_db::MvccTestDbNoConn::new_with_random_db();
    let writer = db.connect();
    let reader = db.connect();
    writer
        .execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    writer
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, k TEXT UNIQUE)")
        .unwrap();
    let churn = |writer: &Arc<turso_core::Connection>| {
        for _ in 0..CYCLES {
            writer.execute("DELETE FROM t WHERE k = 'key'").unwrap();
            writer.execute("INSERT INTO t(k) VALUES ('key')").unwrap();
        }
    };
    // Dead entries that end before the reader begins, so that the scans of the second
    // churn can prune them.
    churn(&writer);
    reader.execute("BEGIN").unwrap();
    let snapshot_rows = collect(&reader, "SELECT id, k FROM t WHERE k = 'key'");
    assert_eq!(snapshot_rows.len(), 1);
    churn(&writer);

    assert_eq!(
        collect(&reader, "SELECT id, k FROM t WHERE k = 'key'"),
        snapshot_rows
    );
    assert_eq!(collect(&reader, "SELECT id, k FROM t"), snapshot_rows);
    let latest_rows = collect(&writer, "SELECT id, k FROM t WHERE k = 'key'");
    assert_eq!(latest_rows.len(), 1);
    assert_ne!(latest_rows, snapshot_rows);

    reader.execute("COMMIT").unwrap();
    assert_eq!(
        collect(&reader, "SELECT id, k FROM t WHERE k = 'key'"),
        latest_rows
    );
    assert_eq!(collect(&reader, "SELECT id, k FROM t"), latest_rows);
    assert_eq!(
        collect(&reader, "SELECT count(*) FROM t")[0][0]
            .as_int()
            .unwrap(),
        1
    );
}

#[test]
fn mvcc_passive_checkpoint_must_not_leak_commits_into_pinned_snapshot() {
    let tmp_db = TempDatabase::builder()
        .with_opts(DatabaseOpts::new().with_experimental_mvcc_passive_checkpoint(true))
        .with_mvcc(true)
        .build();
    let setup = tmp_db.connect_limbo();
    setup
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, content TEXT)")
        .unwrap();
    setup
        .execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();
    setup
        .execute("INSERT INTO docs VALUES (2, 'first')")
        .unwrap();

    let writer = tmp_db.connect_limbo();
    let pinned = tmp_db.connect_limbo();

    pinned.execute("BEGIN CONCURRENT").unwrap();
    let before: Vec<(i64,)> = pinned.exec_rows("SELECT id FROM docs ORDER BY id");
    assert_eq!(before, vec![(2,)]);

    // Commits and is immediately checkpointed (threshold 0, passive mode).
    writer
        .execute("INSERT INTO docs VALUES (13, 'second')")
        .unwrap();

    let after: Vec<(i64,)> = pinned.exec_rows("SELECT id FROM docs ORDER BY id");
    assert_eq!(
        after,
        vec![(2,)],
        "a pinned BEGIN CONCURRENT snapshot must not see a commit that happened after it"
    );
}

#[test]
fn failed_table_commit_does_not_leave_checkpoint_work() {
    assert_eq!(
        checkpoint_yields_after_optional_failed_commit(false, true),
        checkpoint_yields_after_optional_failed_commit(false, false)
    );
}

#[test]
fn failed_index_commit_does_not_leave_checkpoint_work() {
    assert_eq!(
        checkpoint_yields_after_optional_failed_commit(true, true),
        checkpoint_yields_after_optional_failed_commit(true, false)
    );
}

#[test]
fn failed_update_keeps_committed_row_on_truncate_checkpoint() {
    let io = Arc::new(CheckpointYieldIo::new());
    static NEXT_PATH: AtomicUsize = AtomicUsize::new(0);
    let path = format!(
        "mvcc-dirty-key-failed-update-{}.db",
        NEXT_PATH.fetch_add(1, Ordering::SeqCst)
    );
    let open = || {
        Database::open(
            io.clone(),
            &path,
            OpenOptions::new(Arc::new(SqliteDialect)).db_opts(DatabaseOpts::new()),
        )
        .unwrap()
    };
    let db = open();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    conn.execute("INSERT INTO t VALUES (2, 'v')").unwrap();
    io.inner.fault_after(".db-log", QueuedIoOpKind::Pwrite, 0);
    assert!(conn.execute("UPDATE t SET v = 'u' WHERE id = 2").is_err());
    io.inner.clear_fault();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    drop(conn);
    drop(db);

    let db = open();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
    let rows: Vec<(i64, String)> = conn.exec_rows("SELECT id, v FROM t");
    assert_eq!(rows, vec![(2, "v".to_string())]);
}

fn checkpoint_yields_after_optional_failed_commit(indexed: bool, fail_commit: bool) -> usize {
    let io = Arc::new(CheckpointYieldIo::new());
    let db = open_checkpoint_yield_database(io.clone());
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    if indexed {
        conn.execute("CREATE INDEX t_id ON t(id)").unwrap();
    }
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();

    if fail_commit {
        conn.execute("BEGIN CONCURRENT").unwrap();
        for rowid in 0..=1024 {
            conn.execute(format!("INSERT INTO t VALUES ({rowid})"))
                .unwrap();
        }
        io.inner.fault_after(".db-log", QueuedIoOpKind::Pwrite, 0);
        assert!(conn.execute("COMMIT").is_err());
        io.inner.clear_fault();
        let rows = conn
            .prepare("SELECT count(*) FROM t")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0].as_int(), Some(0));
    }

    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    conn.execute("INSERT INTO t VALUES (2000000)").unwrap();
    io.start_counting();
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    io.finish_counting()
}

fn open_checkpoint_yield_database(io: Arc<CheckpointYieldIo>) -> Arc<Database> {
    static NEXT_PATH: AtomicUsize = AtomicUsize::new(0);
    let path = format!(
        "mvcc-dirty-key-api-{}.db",
        NEXT_PATH.fetch_add(1, Ordering::SeqCst)
    );
    let db = Database::open(
        io,
        &path,
        OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(DatabaseOpts::new().with_experimental_mvcc_passive_checkpoint(true)),
    )
    .unwrap();
    db.connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap()
        .execute("PRAGMA journal_mode = 'mvcc'")
        .unwrap();
    db
}

struct CheckpointYieldIo {
    inner: Arc<QueuedIo>,
    yields: AtomicUsize,
    armed: AtomicBool,
}

impl CheckpointYieldIo {
    fn new() -> Self {
        Self {
            inner: Arc::new(QueuedIo::new()),
            yields: AtomicUsize::new(0),
            armed: AtomicBool::new(false),
        }
    }

    fn start_counting(&self) {
        self.yields.store(0, Ordering::SeqCst);
        self.armed.store(true, Ordering::SeqCst);
    }

    fn finish_counting(&self) -> usize {
        self.armed.store(false, Ordering::SeqCst);
        self.yields.load(Ordering::SeqCst)
    }
}

#[turso_macros::delegate(to = *self.inner)]
impl Clock for CheckpointYieldIo {}

impl IO for CheckpointYieldIo {
    fn open_file(
        &self,
        path: &str,
        flags: OpenFlags,
        direct: bool,
    ) -> turso_core::Result<Arc<dyn File>> {
        self.inner.open_file(path, flags, direct)
    }

    fn remove_file(&self, path: &str) -> turso_core::Result<()> {
        self.inner.remove_file(path)
    }

    fn file_id(&self, path: &str) -> turso_core::Result<turso_core::io::FileId> {
        self.inner.file_id(path)
    }

    fn step(&self) -> turso_core::Result<()> {
        self.inner.step()
    }

    fn wait_for_completion(&self, completion: Completion) -> turso_core::Result<()> {
        if completion.is_explicit_yield() && self.armed.load(Ordering::SeqCst) {
            self.yields.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.wait_for_completion(completion)
    }
}

/// DDL inside BEGIN CONCURRENT upgrades the transaction to exclusive in
/// place. The upgraded transaction keeps its earlier concurrent writes and
/// commits everything together.
#[turso_macros::test]
fn test_ddl_in_concurrent_tx_upgrades_to_exclusive(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;
    conn.execute("CREATE TABLE t(x INTEGER)")?;

    conn.execute("BEGIN CONCURRENT")?;
    conn.execute("INSERT INTO t VALUES (1)")?;
    conn.execute("CREATE TABLE u(y INTEGER)")?;
    conn.execute("INSERT INTO u VALUES (2)")?;
    conn.execute("COMMIT")?;

    let conn2 = tmp_db.connect_limbo();
    let rows: Vec<(i64, i64)> = conn2.exec_rows("SELECT (SELECT x FROM t), (SELECT y FROM u)");
    assert_eq!(rows, vec![(1, 2)]);
    Ok(())
}

/// The upgrade to exclusive fails with Busy when another transaction
/// committed after the concurrent transaction began: the snapshot is stale,
/// so single-writer DDL semantics cannot be granted.
#[turso_macros::test]
fn test_ddl_in_concurrent_tx_busy_after_other_commit(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;
    conn.execute("CREATE TABLE t(x INTEGER)")?;

    let conn2 = tmp_db.connect_limbo();
    conn2.execute("BEGIN CONCURRENT")?;
    // BEGIN CONCURRENT is deferred; read to pin the snapshot before the
    // other connection commits.
    let _: Vec<(i64,)> = conn2.exec_rows("SELECT count(*) FROM t");

    conn.execute("INSERT INTO t VALUES (1)")?;

    let err = conn2
        .execute("CREATE TABLE u(y INTEGER)")
        .expect_err("DDL upgrade must fail after another commit")
        .to_string();
    assert!(err.contains("busy"), "expected Busy, got: {err}");

    conn2.execute("ROLLBACK")?;
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT count(*) FROM sqlite_schema WHERE name = 'u'");
    assert_eq!(rows, vec![(0,)]);
    Ok(())
}

/// While a DDL-upgraded transaction holds the exclusive slot, other
/// concurrent transactions abort on commit, matching the behavior of a
/// transaction that was exclusive from the start.
#[turso_macros::test]
fn test_ddl_upgraded_tx_aborts_other_concurrent_commit(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn1 = tmp_db.connect_limbo();
    conn1.pragma_update("journal_mode", "'mvcc'")?;
    conn1.execute("CREATE TABLE t(x INTEGER)")?;

    let conn2 = tmp_db.connect_limbo();
    conn1.execute("BEGIN CONCURRENT")?;
    conn2.execute("BEGIN CONCURRENT")?;
    conn2.execute("INSERT INTO t VALUES (1)")?;

    conn1.execute("CREATE TABLE u(y INTEGER)")?;

    let result = conn2.execute("COMMIT");
    assert_that!(result).is_err();

    conn1.execute("COMMIT")?;
    let rows: Vec<(i64,)> =
        conn1.exec_rows("SELECT (SELECT count(*) FROM t) + (SELECT count(*) FROM u)");
    assert_eq!(rows, vec![(0,)], "aborted concurrent insert must not land");
    Ok(())
}

/// PRAGMA statements that write header cookies follow the same upgrade rule
/// as DDL inside BEGIN CONCURRENT.
#[turso_macros::test]
fn test_header_write_in_concurrent_tx_upgrades_to_exclusive(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.pragma_update("journal_mode", "'mvcc'")?;
    conn.execute("BEGIN CONCURRENT")?;
    conn.execute("PRAGMA user_version = 7")?;
    conn.execute("COMMIT")?;

    let conn2 = tmp_db.connect_limbo();
    let rows: Vec<(i64,)> = conn2.exec_rows("PRAGMA user_version");
    assert_eq!(rows, vec![(7,)]);
    Ok(())
}

/// ROLLBACK TO a savepoint undoes the DDL but the transaction keeps the
/// exclusive slot it gained from the upgrade: other concurrent transactions
/// still abort on commit until the upgraded transaction ends.
#[turso_macros::test]
fn test_savepoint_rollback_after_ddl_upgrade_keeps_exclusivity(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn1 = tmp_db.connect_limbo();
    conn1.pragma_update("journal_mode", "'mvcc'")?;
    conn1.execute("CREATE TABLE t(x INTEGER)")?;

    let conn2 = tmp_db.connect_limbo();
    conn1.execute("BEGIN CONCURRENT")?;
    conn2.execute("BEGIN CONCURRENT")?;
    conn2.execute("INSERT INTO t VALUES (1)")?;

    conn1.execute("SAVEPOINT sp")?;
    conn1.execute("CREATE TABLE u(y INTEGER)")?;
    conn1.execute("ROLLBACK TO sp")?;

    let result = conn2.execute("COMMIT");
    assert_that!(result).is_err();

    conn1.execute("COMMIT")?;
    let rows: Vec<(i64, i64)> = conn1.exec_rows(
        "SELECT (SELECT count(*) FROM t),
                (SELECT count(*) FROM sqlite_schema WHERE name = 'u')",
    );
    assert_eq!(
        rows,
        vec![(0, 0)],
        "rolled-back DDL must not land and the aborted insert must not land"
    );

    conn2.execute("INSERT INTO t VALUES (2)")?;
    let rows: Vec<(i64,)> = conn1.exec_rows("SELECT count(*) FROM t");
    assert_eq!(
        rows,
        vec![(1,)],
        "writes proceed after the upgraded tx ends"
    );
    Ok(())
}

/// Regression test for https://github.com/tursodatabase/turso/issues/11163:
/// reopening an MVCC database whose `sqlite_sequence` contains a row with a
/// NULL name must succeed. A name that is not text names no table, so the
/// WAL→MVCC autoincrement watermark sync skips the row like WAL mode does.
/// The seq value is coerced to an integer the way the INSERT path does it.
#[test]
fn test_mvcc_open_tolerates_null_sqlite_sequence_name() -> anyhow::Result<()> {
    let tmp_db = TempDatabase::new("test_mvcc_null_sqlite_sequence_name.db");
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t1(i INTEGER PRIMARY KEY AUTOINCREMENT)")?;
    conn.execute("CREATE TABLE t2(i INTEGER PRIMARY KEY AUTOINCREMENT)")?;
    conn.execute("CREATE TABLE t3(i INTEGER PRIMARY KEY AUTOINCREMENT)")?;
    conn.execute("INSERT INTO t1 VALUES(NULL)")?;
    conn.execute("INSERT INTO t2 VALUES(NULL)")?;
    conn.execute("INSERT INTO t3 VALUES(NULL)")?;
    // A NULL name and a non-text name both make a row name no table.
    conn.execute("UPDATE sqlite_sequence SET name=NULL WHERE name='t1'")?;
    conn.execute("UPDATE sqlite_sequence SET name=5 WHERE name='t2'")?;
    // A text seq is coerced to its integer prefix like the INSERT path does.
    conn.execute("UPDATE sqlite_sequence SET seq='5abc' WHERE name='t3'")?;
    conn.pragma_update("journal_mode", "'mvcc'")?;

    // Drop the cached Database so the reopen below really runs MVCC
    // bootstrap: opening a still-live path returns the existing instance.
    let path = tmp_db.path.clone();
    conn.close()?;
    drop(conn);
    drop(tmp_db);
    let tmp_db = TempDatabase::new_with_existent(&path);
    let conn = tmp_db.connect_limbo();
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT count(*) FROM sqlite_sequence");
    assert_eq!(rows, vec![(3,)]);
    // The coerced text sequence still hands out the next watermark.
    conn.execute("INSERT INTO t3 VALUES(NULL)")?;
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT seq FROM sqlite_sequence WHERE name='t3'");
    assert_eq!(rows, vec![(6,)]);
    Ok(())
}
