//! Regression tests for issue #7952: checkpoint backfill must be crash-atomic
//! under `PRAGMA synchronous=NORMAL`, and the checkpoint's own WAL fsync must
//! not rob a following `synchronous=FULL` commit of its commit fsync.
//!
//! Under NORMAL, commits do not fsync the WAL. If a checkpoint then backfills
//! those committed-but-not-durable frames into the database file without first
//! forcing the WAL to stable storage, a power loss mid-backfill can persist
//! *some* of the backfilled DB pages while WAL recovery drops the unsynced
//! frames — recovering a torn database that matches no committed prefix, and
//! that `PRAGMA integrity_check` reports as "ok".
//!
//! Under FULL, every commit must be on stable storage by the time COMMIT
//! returns. The commit fsync used to be gated on the WAL dirty flag alone,
//! which is only raised after a commit finishes and which a checkpoint's WAL
//! fsync clears — so the first commit of a fresh WAL generation (a new
//! database, or right after a WAL-resetting checkpoint) was acknowledged
//! without any fsync covering its frames.
//!
//! The crash model is the shared [`crate::unreliable_io::UnreliableIo`]: every
//! write is volatile until the file it targets is fsynced; at the simulated
//! power-loss point the durable image plus an arbitrary (alternating) subset
//! of the unsynced DB-file writes survives, and all unsynced WAL writes are
//! lost. This is a legal power-loss outcome (the kernel may write back dirty
//! DB pages while the WAL tail never reaches the platter).

use std::sync::Arc;

use turso_core::{ConnectOpts, Database, DatabaseOpts, OpenFlags};
use turso_sqlite::SqliteDialect;

use crate::unreliable_io::{SyncFailure, UnreliableIo};
use turso_core::SessionRole;

fn query_rows(conn: &Arc<turso_core::Connection>, sql: &str) -> anyhow::Result<Vec<String>> {
    let mut stmt = conn.prepare(sql)?;
    let mut rows = Vec::new();
    stmt.run_with_row_callback(|row| {
        let values: Vec<String> = row.get_values().map(|value| format!("{value}")).collect();
        rows.push(values.join("|"));
        Ok(())
    })?;
    Ok(rows)
}

/// Runs the crash scenario under the given `PRAGMA synchronous` mode and
/// asserts the committed-prefix recovery contract.
fn run_checkpoint_crash_scenario(sync_pragma: &str) -> anyhow::Result<()> {
    // Unique per scenario: databases opened on the same path share state
    // process-wide, so parallel test runs must not collide.
    let db_path_owned = format!(
        "checkpoint-crash-atomicity-{}.db",
        sync_pragma.to_lowercase()
    );
    let db_path_sim: &str = &db_path_owned;
    const N_ROWS: usize = 256;
    let old = "A".repeat(120);
    let new = "B".repeat(120);

    let io = Arc::new(UnreliableIo::new());
    let db = Database::open_file_with_flags(
        io.clone(),
        db_path_sim,
        OpenFlags::default(),
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;

    // S0: a multi-page table, fully checkpointed and durable.
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")?;
    conn.execute("BEGIN")?;
    for i in 0..N_ROWS {
        conn.execute(format!("INSERT INTO t VALUES({i}, '{old}')"))?;
    }
    conn.execute("COMMIT")?;
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    io.mark_all_durable();

    // T: a committed transaction touching many pages.
    conn.execute(format!("PRAGMA synchronous={sync_pragma}"))?;
    conn.execute(format!("UPDATE t SET v = '{new}'"))?;

    // Checkpoint T's frames into the DB file; power loss strikes while the
    // backfilled pages are being forced to disk.
    io.arm_crash_on_sync(db_path_sim);
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)")?;

    let snapshot = io
        .take_crash_snapshot()
        .expect("checkpoint never issued the post-backfill DB fsync; crash point not reached");
    assert!(
        snapshot.writes_persisted >= 1 && snapshot.writes_dropped >= 1,
        "crash model must persist a strict subset of the backfill writes \
         (persisted={}, dropped={}); grow the workload if the backfill was a single write",
        snapshot.writes_persisted,
        snapshot.writes_dropped,
    );

    // Materialize the post-crash disk state and recover with a fresh database.
    let dir = tempfile::TempDir::new()?;
    let db_path = dir.path().join("recovered.db");
    let wal_path = dir.path().join("recovered.db-wal");
    std::fs::write(
        &db_path,
        snapshot
            .files
            .get(db_path_sim)
            .expect("db file missing from crash snapshot"),
    )?;
    if let Some(wal) = snapshot.files.get(&format!("{db_path_sim}-wal")) {
        std::fs::write(&wal_path, wal)?;
    }

    let recovered_db = Database::open_file(
        Arc::new(turso_core::PlatformIO::new()?),
        db_path.to_str().unwrap(),
        Arc::new(SqliteDialect),
    )?;
    let recovered = recovered_db.connect(ConnectOpts::new(SessionRole::Superuser))?;

    let integrity = query_rows(&recovered, "PRAGMA integrity_check")?;
    assert_eq!(
        integrity,
        vec!["ok".to_string()],
        "recovered database failed integrity_check"
    );
    let count = query_rows(&recovered, "SELECT COUNT(*) FROM t")?;
    assert_eq!(
        count,
        vec![N_ROWS.to_string()],
        "row count changed across crash recovery"
    );
    let distinct = query_rows(&recovered, "SELECT DISTINCT v FROM t ORDER BY v")?;
    let labels: Vec<String> = distinct
        .iter()
        .map(|v| format!("{}x{}", &v[..1], v.len()))
        .collect();
    assert!(
        distinct == vec![old.clone()] || distinct == vec![new.clone()],
        "torn recovery: database is neither S0 (all 'A') nor the committed \
         transaction T (all 'B'); distinct values: {labels:?}",
    );
    Ok(())
}

/// A crash during checkpoint backfill under `synchronous=NORMAL` (the WAL-mode
/// default durability) must recover to a committed prefix: the database equals
/// either the pre-transaction state S0 (all rows 'A...') or the committed
/// transaction T (all rows 'B...'), never a torn mix — and `integrity_check`
/// must be clean.
#[test]
fn checkpoint_backfill_crash_under_synchronous_normal_recovers_committed_prefix(
) -> anyhow::Result<()> {
    run_checkpoint_crash_scenario("NORMAL")
}

/// Control: the same crash point under `synchronous=FULL`, where the
/// commit-time WAL fsync already made T's frames durable, must heal — this
/// validates that the crash model itself is not the source of the tear.
#[test]
fn checkpoint_backfill_crash_under_synchronous_full_control() -> anyhow::Result<()> {
    run_checkpoint_crash_scenario("FULL")
}

/// Under `synchronous=FULL`, a commit that follows a WAL-resetting checkpoint
/// must fsync the WAL before COMMIT returns. The checkpoint's own WAL fsync
/// clears the WAL dirty flag, so a commit fsync gated on that flag alone is
/// silently skipped and a power loss right after the acknowledged COMMIT
/// loses it.
#[test]
fn full_commit_right_after_truncate_checkpoint_survives_power_loss() -> anyhow::Result<()> {
    let db_path_sim = "full-commit-after-truncate-checkpoint.db";
    let io = Arc::new(UnreliableIo::new());
    let db = Database::open_file_with_flags(
        io.clone(),
        db_path_sim,
        OpenFlags::default(),
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    conn.execute("PRAGMA synchronous=FULL")?;
    conn.execute("CREATE TABLE t(x)")?;
    conn.execute("INSERT INTO t VALUES (1)")?;
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;

    // The commit under test: the first commit into the reset WAL.
    conn.execute("INSERT INTO t VALUES (2)")?;

    let (_dir, recovered) = io.crash_now_and_recover(db_path_sim)?;
    let rows = query_rows(&recovered, "SELECT x FROM t ORDER BY x")?;
    assert_eq!(
        rows,
        vec!["1".to_string(), "2".to_string()],
        "a synchronous=FULL commit was acknowledged but did not survive a \
         power loss immediately after COMMIT returned"
    );
    Ok(())
}

/// Closing the last connection to an MVCC database does not fsync the WAL,
/// because the MVCC checkpoint has already synced or truncated everything it
/// wrote there. A power loss right after the close must keep every
/// `synchronous=FULL` commit.
#[test]
fn mvcc_full_commits_survive_power_loss_after_last_connection_closes() -> anyhow::Result<()> {
    let db_path_sim = "mvcc-power-loss-after-close.db";
    let io = Arc::new(UnreliableIo::new());
    let db = Database::open_file_with_flags(
        io.clone(),
        db_path_sim,
        OpenFlags::default(),
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    conn.execute("PRAGMA journal_mode = 'mvcc'")?;
    conn.execute("PRAGMA synchronous=FULL")?;
    conn.execute("CREATE TABLE t(x)")?;
    conn.execute("INSERT INTO t VALUES (1)")?;
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    conn.execute("INSERT INTO t VALUES (2)")?;
    conn.close()?;

    assert!(
        !io.has_unsynced_writes(&format!("{db_path_sim}-wal")),
        "the MVCC checkpoint left unsynced WAL writes"
    );
    let (_dir, recovered) = io.crash_now_and_recover(db_path_sim)?;
    let rows = query_rows(&recovered, "SELECT x FROM t ORDER BY x")?;
    assert_eq!(
        rows,
        vec!["1".to_string(), "2".to_string()],
        "a synchronous=FULL commit was lost by a power loss after close"
    );
    Ok(())
}

/// Frames copied into an MVCC database through the raw WAL API under
/// `synchronous=NORMAL` are not fsynced at commit and are not in the database
/// file, so closing the last connection must fsync the WAL.
#[test]
fn mvcc_raw_wal_frames_survive_power_loss_after_last_connection_closes() -> anyhow::Result<()> {
    let source_path = "mvcc-raw-wal-frames-source.db";
    let target_path = "mvcc-raw-wal-frames-target.db";
    let io = Arc::new(UnreliableIo::new());
    let open = |path: &str| {
        Database::open_file_with_flags(
            io.clone(),
            path,
            OpenFlags::default(),
            DatabaseOpts::new(),
            None,
            Arc::new(SqliteDialect),
        )
    };
    let source_db = open(source_path)?;
    let source = source_db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    source.execute("CREATE TABLE t(x)")?;
    source.execute("INSERT INTO t VALUES (1), (2)")?;

    let target_db = open(target_path)?;
    let target = target_db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    target.execute("PRAGMA journal_mode = 'mvcc'")?;
    target.execute("PRAGMA synchronous=NORMAL")?;
    let mut frame = vec![0; 24 + 4096];
    target.wal_insert_begin()?;
    for frame_no in 1..=source.wal_state()?.max_frame {
        source.wal_get_frame(frame_no, &mut frame)?;
        target.wal_insert_frame(frame_no, &frame)?;
    }
    target.wal_insert_end(true)?;
    target.close()?;

    assert!(
        !io.has_unsynced_writes(&format!("{target_path}-wal")),
        "closing the last connection left raw WAL frames unsynced"
    );
    let (_dir, recovered) = io.crash_now_and_recover(target_path)?;
    let rows = query_rows(&recovered, "SELECT x FROM t ORDER BY x")?;
    assert_eq!(
        rows,
        vec!["1".to_string(), "2".to_string()],
        "raw WAL frames were lost by a power loss after close"
    );
    Ok(())
}

#[test]
fn savepoint_spill_crash_image_matches_sqlite_recovery() -> anyhow::Result<()> {
    let db_path_sim = "savepoint-spill-sqlite-recovery.db";
    const N_ROWS: usize = 82;
    let old = "o".repeat(4096);
    let new = "n".repeat(4096);
    let io = Arc::new(UnreliableIo::new());
    let db = Database::open_file_with_flags(
        io.clone(),
        db_path_sim,
        OpenFlags::default(),
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    conn.execute("PRAGMA synchronous=FULL")?;
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")?;
    conn.execute("CREATE INDEX t_anchor_idx ON t(id, v)")?;
    conn.execute("BEGIN IMMEDIATE")?;
    for id in 1..=N_ROWS {
        conn.execute(format!(
            "INSERT INTO t VALUES ({id}, CAST('{old}' AS BLOB))"
        ))?;
    }
    conn.execute("COMMIT")?;
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    io.mark_all_durable();

    conn.execute("PRAGMA cache_size=200")?;
    conn.execute("BEGIN IMMEDIATE")?;
    conn.execute("SAVEPOINT rollback_spill")?;
    conn.execute("UPDATE t SET v = v || zeroblob(1024)")?;
    conn.execute("ROLLBACK TO rollback_spill")?;
    conn.execute("RELEASE rollback_spill")?;
    conn.execute(format!("UPDATE t SET v = CAST('{new}' AS BLOB)"))?;
    conn.execute("COMMIT")?;

    let durable = io.durable_files();
    let durable_db = durable
        .get(db_path_sim)
        .expect("the checkpointed main database must be durable");
    let wal_path_sim = format!("{db_path_sim}-wal");
    let durable_wal = durable
        .get(&wal_path_sim)
        .expect("the acknowledged FULL commit must leave a durable WAL");
    assert!(
        !durable_wal.is_empty(),
        "the acknowledged FULL commit must leave durable WAL frames"
    );

    let sqlite_dir = tempfile::TempDir::new()?;
    let sqlite_db_path = sqlite_dir.path().join("recovered.db");
    std::fs::write(&sqlite_db_path, durable_db)?;
    std::fs::write(sqlite_dir.path().join("recovered.db-wal"), durable_wal)?;

    let (_turso_dir, turso_recovered) = io.crash_now_and_recover(db_path_sim)?;
    let table_sql = format!("SELECT COUNT(*) FROM t NOT INDEXED WHERE v = CAST('{new}' AS BLOB)");
    let index_sql =
        format!("SELECT COUNT(*) FROM t INDEXED BY t_anchor_idx WHERE v = CAST('{new}' AS BLOB)");
    let turso_result = (
        query_rows(&turso_recovered, "PRAGMA integrity_check")?,
        query_rows(&turso_recovered, &table_sql)?,
        query_rows(&turso_recovered, &index_sql)?,
    );

    let sqlite = rusqlite::Connection::open(sqlite_db_path)?;
    let sqlite_result = (
        vec![sqlite.query_row("PRAGMA integrity_check", [], |row| row.get::<_, String>(0))?],
        vec![sqlite
            .query_row(&table_sql, [], |row| row.get::<_, i64>(0))?
            .to_string()],
        vec![sqlite
            .query_row(&index_sql, [], |row| row.get::<_, i64>(0))?
            .to_string()],
    );
    let expected = (
        vec!["ok".to_string()],
        vec![N_ROWS.to_string()],
        vec![N_ROWS.to_string()],
    );

    assert_eq!(
        turso_result, sqlite_result,
        "Turso and SQLite recovered different states from identical durable files"
    );
    assert_eq!(
        sqlite_result, expected,
        "SQLite rejected Turso's acknowledged commit from the durable WAL"
    );
    Ok(())
}

/// The same gate for the very first commit of a brand-new database: nothing
/// has raised the WAL dirty flag yet, so before the fix the commit returned
/// with all of its frames still unsynced.
///
/// This asserts WAL durability only; end-to-end crash recovery before the
/// first checkpoint (page 1 durable in the main file, committed data replayed
/// from the WAL) is covered by `wal::test_power_loss_before_first_checkpoint`.
/// This test pins down the commit fsync itself.
#[test]
fn first_full_commit_on_fresh_database_fsyncs_the_wal() -> anyhow::Result<()> {
    let db_path_sim = "first-full-commit-on-fresh-database.db";
    let io = Arc::new(UnreliableIo::new());
    let db = Database::open_file_with_flags(
        io.clone(),
        db_path_sim,
        OpenFlags::default(),
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    conn.execute("PRAGMA synchronous=FULL")?;
    conn.execute("CREATE TABLE t(x)")?;

    assert!(
        !io.has_unsynced_writes(&format!("{db_path_sim}-wal")),
        "the first synchronous=FULL commit of a fresh database returned \
         with unsynced WAL frames"
    );
    Ok(())
}

/// With `data_sync_retry` off, a failed WAL fsync in a commit stops the
/// process, however the I/O backend reports the failure. After a failed fsync
/// the kernel can drop the dirty pages of the WAL, so a later fsync that
/// succeeds does not make the earlier frames durable.
#[test]
fn failed_wal_fsync_in_commit_panics_with_data_sync_retry_off() {
    failed_wal_fsync_in_commit_panics("main");
}

/// An attached database rolls back through its own path, which must stop the
/// process on a failed WAL fsync too.
#[test]
fn failed_wal_fsync_in_attached_commit_panics_with_data_sync_retry_off() {
    failed_wal_fsync_in_commit_panics("aux");
}

fn failed_wal_fsync_in_commit_panics(schema: &str) {
    for failure in [
        SyncFailure::Completion,
        SyncFailure::Deferred,
        SyncFailure::Returned,
        SyncFailure::ReturnedByVfs,
    ] {
        let db_path_sim = format!("failed-wal-fsync-{schema}-{failure:?}.db");
        let aux_path_sim = format!("failed-wal-fsync-{schema}-{failure:?}-aux.db");
        let io = Arc::new(UnreliableIo::new());
        let db = Database::open_file_with_flags(
            io.clone(),
            &db_path_sim,
            OpenFlags::default(),
            DatabaseOpts::new().with_attach(true),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute(format!("ATTACH '{aux_path_sim}' AS aux"))
            .unwrap();
        conn.execute(format!("PRAGMA {schema}.synchronous=FULL"))
            .unwrap();
        conn.execute(format!("CREATE TABLE {schema}.t(x)")).unwrap();

        let path = if schema == "main" {
            &db_path_sim
        } else {
            &aux_path_sim
        };
        io.fail_next_sync(&format!("{path}-wal"), failure);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            conn.execute(format!("INSERT INTO {schema}.t VALUES (1)"))
        }));
        let Err(panic) = result else {
            panic!("{schema} {failure:?}: the commit did not panic: it returned {result:?}");
        };
        // The commit core panics with a literal message, so the payload is a &str and not a String.
        let message = panic
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| panic.downcast_ref::<&str>().copied())
            .unwrap_or_default();
        assert!(
            message.contains("fsync error (data_sync_retry=off)"),
            "{schema} {failure:?}: unexpected panic message: {message}"
        );
    }
}

/// An aborted WAL fsync, as after `IO::cancel`, reported no failure, so the
/// commit returns an error and the connection keeps working even with
/// `data_sync_retry` off.
#[test]
fn aborted_wal_fsync_in_commit_returns_error_with_data_sync_retry_off() {
    let db_path_sim = "aborted-wal-fsync.db";
    let io = Arc::new(UnreliableIo::new());
    let db = Database::open_file_with_flags(
        io.clone(),
        db_path_sim,
        OpenFlags::default(),
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("PRAGMA synchronous=FULL").unwrap();
    conn.execute("CREATE TABLE t(x)").unwrap();

    io.fail_next_sync(&format!("{db_path_sim}-wal"), SyncFailure::Aborted);
    let result = conn.execute("INSERT INTO t VALUES (1)");
    assert!(result.is_err(), "the commit returned {result:?}");

    conn.execute("INSERT INTO t VALUES (2)").unwrap();
    assert_eq!(query_rows(&conn, "SELECT x FROM t").unwrap(), vec!["2"]);
}

/// RESTART resets the WAL generation after it copies the frames to the
/// database file. If the database fsync after the copy fails, the copied pages
/// are not durable, so the old WAL frames are the only durable copy of the
/// committed data. The next commit must not write a new WAL generation over
/// them: a power loss then must keep every `synchronous=FULL` commit.
#[test]
fn restart_checkpoint_db_fsync_error_then_commit_survives_power_loss() -> anyhow::Result<()> {
    let db_path_sim = "restart-db-fsync-error-then-commit.db";
    let io = Arc::new(UnreliableIo::new());
    let db = Database::open_file_with_flags(
        io.clone(),
        db_path_sim,
        OpenFlags::default(),
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    conn.execute("PRAGMA synchronous=FULL")?;
    conn.execute("CREATE TABLE t(x)")?;
    conn.execute("INSERT INTO t VALUES (1)")?;
    conn.execute("INSERT INTO t VALUES (2)")?;

    io.fail_next_sync(db_path_sim, SyncFailure::Completion);
    let checkpoint = conn.execute("PRAGMA wal_checkpoint(RESTART)");
    assert!(
        io.has_unsynced_writes(db_path_sim),
        "the checkpoint must copy frames to the database file before its fsync fails \
         (checkpoint result: {checkpoint:?})"
    );

    conn.execute("INSERT INTO t VALUES (3)")?;

    let (_dir, recovered) = io.crash_now_and_recover(db_path_sim)?;
    let rows = query_rows(&recovered, "SELECT x FROM t ORDER BY x")?;
    assert_eq!(
        rows,
        vec!["1".to_string(), "2".to_string(), "3".to_string()],
        "synchronous=FULL commits were lost after a failed database fsync \
         during a RESTART checkpoint"
    );
    Ok(())
}
