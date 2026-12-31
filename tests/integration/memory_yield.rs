use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use turso_core::io::Clock;
use turso_core::io::File;
use turso_core::io::IO;
use turso_core::security::roles::SessionRole;
use turso_core::vdbe::StepResult;
use turso_core::ConnectOpts;
use turso_core::Database;
use turso_core::IOResult;
use turso_core::LimboError;
use turso_core::MemoryYieldIO;
use turso_core::OpenFlags;
use turso_core::Result;
use turso_sqlite::SqliteDialect;

struct StepGuardedIO {
    inner: MemoryYieldIO,
    step_allowed: AtomicBool,
}

impl StepGuardedIO {
    fn new() -> Self {
        Self {
            inner: MemoryYieldIO::new(),
            step_allowed: AtomicBool::new(true),
        }
    }

    fn set_step_allowed(&self, allowed: bool) {
        self.step_allowed.store(allowed, Ordering::SeqCst);
    }
}

#[turso_macros::delegate(to = self.inner)]
impl Clock for StepGuardedIO {}

impl IO for StepGuardedIO {
    fn open_file(&self, path: &str, flags: OpenFlags, direct: bool) -> Result<Arc<dyn File>> {
        self.inner.open_file(path, flags, direct)
    }

    fn remove_file(&self, path: &str) -> Result<()> {
        self.inner.remove_file(path)
    }

    fn file_id(&self, path: &str) -> Result<turso_core::io::FileId> {
        self.inner.file_id(path)
    }

    fn supports_shared_wal_coordination(&self) -> bool {
        self.inner.supports_shared_wal_coordination()
    }

    fn step(&self) -> Result<()> {
        assert!(
            self.step_allowed.load(Ordering::SeqCst),
            "IO::step must only be called by the test driver"
        );
        self.inner.step()
    }
}

fn drive_guarded_io<T>(
    io: &StepGuardedIO,
    mut action: impl FnMut() -> turso_core::types::IOResultOr<T>,
) -> (T, usize) {
    let mut io_yields = 0usize;
    loop {
        io.set_step_allowed(false);
        let step = action();
        io.set_step_allowed(true);

        match step.unwrap() {
            IOResult::Done(result) => return (result, io_yields),
            IOResult::IO(io_result) => {
                io_yields += 1;
                io_result.wait(io).unwrap();
            }
        }
    }
}

/// Driving real SQL through the engine on this backend must force at least
/// one `StepResult::IO` (i.e. a genuine yield + re-entry), which the
/// synchronous `MemoryIO` fast-paths away, while still producing correct
/// results.
#[test]
fn engine_yields_and_round_trips() {
    #[allow(clippy::arc_with_non_send_sync)]
    let io: Arc<dyn IO> = Arc::new(MemoryYieldIO::new());
    let db =
        Database::open_file(io.clone(), "memory_yield_test.db", Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    // Step statements manually so we can observe the cooperative-yield path.
    // Returns (rows, number of StepResult::IO yields).
    let run = |sql: &str| -> (Vec<turso_core::Value>, usize) {
        let mut stmt = conn.prepare(sql).unwrap();
        let mut io_yields = 0usize;
        let mut rows = Vec::new();
        loop {
            match stmt.step().unwrap() {
                StepResult::IO => {
                    io_yields += 1;
                    io.step().unwrap();
                }
                StepResult::Row => {
                    let v = stmt.row().unwrap().get_values().next().unwrap().clone();
                    rows.push(v);
                }
                StepResult::Done => break,
                other => panic!("unexpected step result: {other:?}"),
            }
        }
        (rows, io_yields)
    };

    // A write transaction must flush pages, so it is guaranteed to defer at
    // least one completion and surface a StepResult::IO. The synchronous
    // MemoryIO would fast-path right past this.
    let (_, create_yields) = run("CREATE TABLE t(x)");
    assert!(
        create_yields > 0,
        "memory_yield backend must force at least one StepResult::IO on a write"
    );
    run("INSERT INTO t VALUES (1), (2), (3)");

    // And the round trip still produces correct results.
    let (rows, _) = run("SELECT x FROM t ORDER BY x");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], turso_core::Value::from_i64(1));
    assert_eq!(rows[2], turso_core::Value::from_i64(3));
}

#[test]
fn journal_mode_mvcc_bootstrap_yields_without_internal_step() {
    #[allow(clippy::arc_with_non_send_sync)]
    let io = Arc::new(StepGuardedIO::new());
    let db = Database::open_file(
        io.clone(),
        "journal_mode_mvcc_yield.db",
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let mut stmt = conn.prepare("PRAGMA journal_mode = 'mvcc'").unwrap();

    let mut rows = Vec::new();
    let mut io_yields = 0usize;
    loop {
        io.set_step_allowed(false);
        let step = stmt.step();
        io.set_step_allowed(true);

        match step.unwrap() {
            StepResult::IO => {
                io_yields += 1;
                io.step().unwrap();
            }
            StepResult::Row => {
                let value = stmt.row().unwrap().get_values().next().unwrap().clone();
                rows.push(value);
            }
            StepResult::Done => break,
            other => panic!("unexpected step result: {other:?}"),
        }
    }

    assert!(
        io_yields > 0,
        "MemoryYieldIO should force PRAGMA journal_mode=mvcc through cooperative yields"
    );
    assert_eq!(rows, vec![turso_core::Value::build_text("mvcc")]);
    assert!(conn.mvcc_enabled());
}

#[test]
fn fresh_mvcc_attach_yields_without_internal_step() {
    #[allow(clippy::arc_with_non_send_sync)]
    let io = Arc::new(StepGuardedIO::new());
    let db = Database::open_file_with_flags(
        io.clone(),
        "attach_main_yield.db",
        OpenFlags::Create,
        turso_core::DatabaseOpts::new().with_attach(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    let run = |sql: &str| {
        let mut stmt = conn.prepare(sql).unwrap();
        let mut io_yields = 0usize;
        loop {
            io.set_step_allowed(false);
            let step = stmt.step();
            io.set_step_allowed(true);

            match step.unwrap() {
                StepResult::IO => {
                    io_yields += 1;
                    io.step().unwrap();
                }
                StepResult::Row => {}
                StepResult::Done => break,
                other => panic!("unexpected step result: {other:?}"),
            }
        }
        io_yields
    };

    run("PRAGMA journal_mode = 'mvcc'");
    let attach_yields = run("ATTACH 'attach_aux_yield.db' AS aux");

    assert!(
        attach_yields > 0,
        "MemoryYieldIO should force ATTACH through cooperative yields"
    );
    assert!(conn.get_database_id_by_name("aux").is_ok());
    assert!(conn
        .mv_store_for_db(conn.get_database_id_by_name("aux").unwrap())
        .is_some());
}

#[test]
fn pager_allocate_and_free_yield_for_header_reads_without_internal_step() {
    #[allow(clippy::arc_with_non_send_sync)]
    let io = Arc::new(StepGuardedIO::new());
    let db =
        Database::open_file(io.clone(), "pager_header_yield.db", Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t(x)").unwrap();

    let pager = conn.get_pager();
    conn.execute("BEGIN IMMEDIATE").unwrap();
    pager.clear_page_cache(false);
    let (_page, allocate_yields) = drive_guarded_io(io.as_ref(), || pager.allocate_page());
    assert!(
        allocate_yields > 0,
        "allocate_page should yield when reading page 1 from storage"
    );
    conn.execute("ROLLBACK").unwrap();

    conn.execute("BEGIN IMMEDIATE").unwrap();
    pager.clear_page_cache(false);
    let ((), free_yields) = drive_guarded_io(io.as_ref(), || pager.free_page(None, 2));
    assert!(
        free_yields > 0,
        "free_page should yield when reading page 1 from storage"
    );
    conn.execute("ROLLBACK").unwrap();
}

#[test]
fn overflow_delete_yields_for_header_validation_without_internal_step() {
    #[allow(clippy::arc_with_non_send_sync)]
    let io = Arc::new(StepGuardedIO::new());
    let db = Database::open_file(
        io.clone(),
        "overflow_delete_yield.db",
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t(x BLOB)").unwrap();
    conn.execute("INSERT INTO t VALUES (zeroblob(20000))")
        .unwrap();

    conn.get_pager().clear_page_cache(false);
    let mut stmt = conn.prepare("DELETE FROM t").unwrap();
    let mut io_yields = 0usize;
    loop {
        io.set_step_allowed(false);
        let step = stmt.step();
        io.set_step_allowed(true);

        match step.unwrap() {
            StepResult::IO => {
                io_yields += 1;
                io.step().unwrap();
            }
            StepResult::Done => break,
            other => panic!("unexpected step result: {other:?}"),
        }
    }

    assert!(
        io_yields > 0,
        "overflow DELETE should yield while clearing overflow pages"
    );
}

/// Local reproduction of the OPFS/WASM "insert hang" reported against
/// `@tursodatabase/database-wasm`: seeding a database stalls while adding
/// records, and a larger page size avoids it.
///
/// This needs no WASM build or browser — it models the exact browser
/// constraint. On the browser main thread OPFS completions are delivered
/// only when control returns to the JS event loop, and `IO::step()` is a
/// no-op there. `StepGuardedIO` enforces that: `io.step()` may run only from
/// the driver loop below (mirroring the JS `stepSync()`/`await io()` loop),
/// never from inside `stmt.step()`. If the engine drives IO internally, the
/// assertion in `StepGuardedIO::step` fires — that is the browser hang.
///
/// The trigger is mid-transaction cache spilling: a small page cache with
/// spilling enabled and a single transaction that dirties far more pages
/// than the cache can hold. The pager spills dirty pages to the WAL via
/// `WalFile::write_frames_before_commit`, which awaits the write with a blocking
/// `io.drain_completions(...)` (core/storage/wal.rs) instead of yielding
/// `StepResult::IO`. That blocking wait is the bug.
///
/// Run it with:
///   cargo test -p core_tester --test integration_tests --features io_memory_yield \
///       memory_yield::wasm_opfs_cache_spill_insert_hang
#[test]
fn wasm_opfs_cache_spill_insert_hang() {
    #[allow(clippy::arc_with_non_send_sync)]
    let io = Arc::new(StepGuardedIO::new());
    let db = Database::open_file(
        io.clone(),
        "wasm_opfs_spill_hang.db",
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    // Drive one statement to completion exactly like the WASM/OPFS JS
    // binding does: step, and on StepResult::IO hand control back to the
    // "event loop" (the driver's io.step()). The engine must only ever
    // *yield* IO here, never drive it itself.
    let run = |sql: &str| {
        let mut stmt = conn.prepare(sql).unwrap();
        loop {
            io.set_step_allowed(false);
            let step = stmt.step();
            io.set_step_allowed(true);
            match step.unwrap() {
                StepResult::IO => io.step().unwrap(),
                StepResult::Row => {}
                StepResult::Done => break,
                other => panic!("unexpected step result: {other:?}"),
            }
        }
    };

    // Small cache + spilling enabled (this is the WASM default for spill,
    // but we set it explicitly so the test is platform-independent).
    run("PRAGMA cache_size=200");
    run("PRAGMA cache_spill=ON");
    run("CREATE TABLE t(x)");

    // One transaction that dirties far more than 200 pages, forcing the
    // pager to spill dirty pages to the WAL before COMMIT.
    run("BEGIN");
    for _ in 0..500 {
        run("INSERT INTO t VALUES (randomblob(4000))");
    }
    run("COMMIT");

    let mut stmt = conn.prepare("SELECT count(*) FROM t").unwrap();
    io.set_step_allowed(false);
    loop {
        let step = stmt.step();
        match step.unwrap() {
            StepResult::IO => {
                io.set_step_allowed(true);
                io.step().unwrap();
                io.set_step_allowed(false);
            }
            StepResult::Row => {
                let n = stmt.row().unwrap().get_values().next().unwrap().clone();
                assert_eq!(n, turso_core::Value::from_i64(500));
            }
            StepResult::Done => break,
            other => panic!("unexpected step result: {other:?}"),
        }
    }
}

/// An explicit COMMIT that waits for IO ends the transaction in a second run
/// of its `AutoCommit` instruction. That run must reset the CDC transaction
/// id as the first run does, so that the next transaction gets a new id.
#[test]
fn commit_that_waits_for_io_resets_cdc_transaction_id() {
    #[allow(clippy::arc_with_non_send_sync)]
    let io: Arc<dyn IO> = Arc::new(MemoryYieldIO::new());
    let db = Database::open_file(
        io.clone(),
        "commit_resets_cdc_transaction_id.db",
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    run_to_end(&conn, io.as_ref(), "CREATE TABLE t(x)");
    run_to_end(&conn, io.as_ref(), "PRAGMA capture_data_changes_conn('id')");
    for x in [1, 2] {
        run_to_end(&conn, io.as_ref(), "BEGIN");
        run_to_end(&conn, io.as_ref(), &format!("INSERT INTO t VALUES ({x})"));
        let (_, io_yields) = run_to_end(&conn, io.as_ref(), "COMMIT");
        assert!(io_yields > 0, "COMMIT must wait for IO");
    }

    let (txn_ids, _) = run_to_end(
        &conn,
        io.as_ref(),
        "SELECT change_txn_id FROM turso_cdc WHERE change_type = 1 ORDER BY change_id",
    );
    assert_eq!(txn_ids.len(), 2);
    assert_ne!(
        txn_ids[0], txn_ids[1],
        "each transaction must get its own CDC transaction id"
    );
}

/// RELEASE of the savepoint that started a transaction commits it. When the
/// commit waits for IO, it must still remove the savepoint from the main
/// pager. The transaction writes only to an attached database, so the commit
/// of the main pager does not remove it. A stale savepoint makes the next
/// SAVEPOINT that starts a transaction a nested one, and the RELEASE of that
/// savepoint then does not commit.
#[test]
fn release_that_waits_for_io_removes_main_pager_savepoint() {
    #[allow(clippy::arc_with_non_send_sync)]
    let io: Arc<dyn IO> = Arc::new(MemoryYieldIO::new());
    let db = Database::open_file_with_flags(
        io.clone(),
        "release_removes_savepoint.db",
        OpenFlags::Create,
        turso_core::DatabaseOpts::new().with_attach(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    run_to_end(
        &conn,
        io.as_ref(),
        "ATTACH 'release_removes_savepoint_aux.db' AS aux",
    );
    run_to_end(&conn, io.as_ref(), "CREATE TABLE aux.t(x)");
    run_to_end(&conn, io.as_ref(), "SAVEPOINT a");
    run_to_end(&conn, io.as_ref(), "INSERT INTO aux.t VALUES (1)");
    let (_, io_yields) = run_to_end(&conn, io.as_ref(), "RELEASE a");
    assert!(io_yields > 0, "RELEASE must wait for IO");
    assert!(conn.get_auto_commit(), "RELEASE a must commit");

    run_to_end(&conn, io.as_ref(), "SAVEPOINT b");
    run_to_end(&conn, io.as_ref(), "INSERT INTO aux.t VALUES (2)");
    run_to_end(&conn, io.as_ref(), "RELEASE b");
    assert!(
        conn.get_auto_commit(),
        "RELEASE b must commit the transaction that SAVEPOINT b started"
    );
}

/// The build of a hash join waits for IO when its hash table writes rows to a
/// file. Another statement of the connection can delete the row that waits.
/// The table must still get the rowid and the values of the same row.
#[test]
fn hash_join_row_that_waits_for_io_keeps_its_rowid() {
    #[allow(clippy::arc_with_non_send_sync)]
    let io: Arc<dyn IO> = Arc::new(MemoryYieldIO::new());
    let db = Database::open_file(
        io.clone(),
        "hash_join_row_keeps_its_rowid.db",
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    // The rows of `a` need more memory than the hash table can use in a debug build.
    run_to_end(&conn, io.as_ref(), "CREATE TABLE a(k, v)");
    run_to_end(&conn, io.as_ref(), "CREATE TABLE b(k)");
    run_to_end(
        &conn,
        io.as_ref(),
        "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 1000)
         INSERT INTO a SELECT n, format('%0200d', n) FROM c",
    );
    run_to_end(&conn, io.as_ref(), "INSERT INTO b SELECT k FROM a");

    let mut join = conn
        .prepare("SELECT a.rowid, CAST(a.v AS INTEGER) FROM a JOIN b ON a.k = b.k")
        .unwrap();
    let mut deleted = false;
    loop {
        match join.step().unwrap() {
            StepResult::IO => {
                if !deleted {
                    run_to_end(&conn, io.as_ref(), "DELETE FROM a WHERE rowid <= 500");
                    deleted = true;
                }
                io.step().unwrap();
            }
            StepResult::Row => {
                let row = join.row().unwrap();
                let (rowid, v) = (row.get::<i64>(0).unwrap(), row.get::<i64>(1).unwrap());
                assert_eq!(rowid, v, "a row must keep its own rowid");
            }
            StepResult::Done => break,
            other => panic!("unexpected step result: {other:?}"),
        }
    }
    assert!(deleted, "the hash table must write rows to a file");
}

/// A commit writes the pages of a large transaction to the WAL one batch at a
/// time. Another statement of the connection can read while the commit waits for
/// a batch. If its pages do not fit in the page cache, it must not write the
/// dirty pages of the next batch to the WAL, because the commit already uses the
/// next frames.
#[test]
fn read_between_two_batches_of_a_commit_keeps_the_frames_of_the_commit() {
    #[allow(clippy::arc_with_non_send_sync)]
    let io: Arc<dyn IO> = Arc::new(MemoryYieldIO::new());
    let db = Database::open_file(
        io.clone(),
        "read_between_two_batches.db",
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let connect = || {
        db.connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap()
    };
    let conn = connect();
    // The other connection must read the pages from the WAL.
    conn.wal_auto_actions_disable();
    // Each row uses one page.
    let insert = |table: &str, rows: i64| {
        let sql = format!(
            "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < {rows})
             INSERT INTO {table} SELECT n, zeroblob(3000) FROM c"
        );
        run_to_end(&conn, io.as_ref(), &sql);
    };
    run_to_end(&conn, io.as_ref(), "CREATE TABLE small(n, x)");
    run_to_end(&conn, io.as_ref(), "CREATE TABLE large(n, x)");
    insert("small", 200);

    // The dirty pages of the transaction need two batches, and they fill most of
    // the cache. The cache does not write them to the WAL before the commit.
    run_to_end(&conn, io.as_ref(), "PRAGMA cache_size = 1200");
    run_to_end(&conn, io.as_ref(), "BEGIN");
    insert("large", 1030);

    let mut commit = conn.prepare("COMMIT").unwrap();
    assert!(matches!(commit.step().unwrap(), StepResult::IO));
    // Each of these statements keeps one page of `small` in the cache.
    let mut reads = Vec::new();
    for rowid in 1..=200 {
        let sql = format!("SELECT n FROM small WHERE rowid = {rowid}");
        let mut read = conn.prepare(sql).unwrap();
        while !matches!(read.step().unwrap(), StepResult::Row) {
            io.step().unwrap();
        }
        reads.push(read);
    }
    while !matches!(commit.step().unwrap(), StepResult::Done) {
        io.step().unwrap();
    }
    drop(reads);

    let other = connect();
    let (check, _) = run_to_end(&other, io.as_ref(), "PRAGMA integrity_check");
    assert_eq!(check, vec![turso_core::Value::build_text("ok")]);
    let (sum, _) = run_to_end(&other, io.as_ref(), "SELECT sum(n) FROM large");
    assert_eq!(sum, vec![turso_core::Value::from_i64(1030 * 1031 / 2)]);
}

/// Another statement of the connection can read while a commit waits for I/O. It
/// can remove pages from the cache, but not the pages that the commit needs.
#[test]
fn read_at_each_wait_of_a_commit_keeps_the_transaction_complete() {
    commit_with_action_at_each_wait("read_at_each_wait.db", |conn, io| {
        let mut read = conn.prepare("SELECT n FROM small WHERE rowid = 1").unwrap();
        while !matches!(read.step().unwrap(), StepResult::Row) {
            io.step().unwrap();
        }
        // The statement ends after the commit.
        Some(read)
    });
}

/// A statement that changes a page while a commit waits for I/O would get only a
/// part of its changes into the commit. Thus the connection refuses it, as it
/// refuses a second write statement at other times.
#[test]
fn write_at_each_wait_of_a_commit_is_refused() {
    commit_with_action_at_each_wait("write_at_each_wait.db", |conn, _| {
        let mut update = conn.prepare("UPDATE t SET n = -1 WHERE id > 1000").unwrap();
        let error = update.step().unwrap_err();
        assert!(
            matches!(error, LimboError::StatementsInProgress(_)),
            "{error:?}"
        );
        None
    });
}

/// A flush of the page cache writes to the frames that a commit uses. Thus it
/// must do nothing while a commit waits for I/O.
#[test]
fn cacheflush_at_each_wait_of_a_commit_keeps_the_transaction_complete() {
    commit_with_action_at_each_wait("cacheflush_at_each_wait.db", |conn, _| {
        conn.cacheflush().unwrap();
        None
    });
}

/// Commits transactions of 2,200 changed pages. A commit writes them to the WAL
/// in three batches, and it reads the pages again that are not in the cache.
/// Calls `action` at the first wait of the first commit, at the second wait of the
/// second commit, and so on, until a commit has no such wait. Each transaction
/// must be complete for a second connection.
fn commit_with_action_at_each_wait(
    path: &str,
    action: impl Fn(&Arc<turso_core::Connection>, &dyn IO) -> Option<turso_core::Statement>,
) {
    #[allow(clippy::arc_with_non_send_sync)]
    let io: Arc<dyn IO> = Arc::new(MemoryYieldIO::new());
    let db = Database::open_file(io.clone(), path, Arc::new(SqliteDialect)).unwrap();
    let connect = || {
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        // A checkpoint would repair the database from the page cache.
        conn.wal_auto_actions_disable();
        conn
    };
    let conn = connect();
    run_to_end(&conn, io.as_ref(), "PRAGMA cache_size = 1500");
    // Each row uses one page.
    for (table, rows) in [("t", 2200), ("small", 300)] {
        let create = format!("CREATE TABLE {table}(id INTEGER PRIMARY KEY, n, x)");
        run_to_end(&conn, io.as_ref(), &create);
        let insert = format!(
            "WITH RECURSIVE c(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM c WHERE id < {rows})
             INSERT INTO {table} SELECT id, 0, zeroblob(3000) FROM c"
        );
        run_to_end(&conn, io.as_ref(), &insert);
    }

    for wait in 1.. {
        run_to_end(&conn, io.as_ref(), "BEGIN");
        run_to_end(&conn, io.as_ref(), "UPDATE t SET n = n + 1");
        let mut commit = conn.prepare("COMMIT").unwrap();
        let mut waits = 0;
        let mut open_statement = None;
        while !matches!(commit.step().unwrap(), StepResult::Done) {
            waits += 1;
            if waits == wait {
                open_statement = action(&conn, io.as_ref());
            }
            io.step().unwrap();
        }
        drop(open_statement);

        let other = connect();
        let (check, _) = run_to_end(&other, io.as_ref(), "PRAGMA integrity_check");
        assert_eq!(
            check,
            vec![turso_core::Value::build_text("ok")],
            "wait {wait}"
        );
        let changed = format!("SELECT count(*) FROM t WHERE n = {wait}");
        let (rows, _) = run_to_end(&other, io.as_ref(), &changed);
        assert_eq!(rows, vec![turso_core::Value::from_i64(2200)], "wait {wait}");
        if waits < wait {
            assert!(waits >= 6, "the commit must read and write three batches");
            break;
        }
    }
}

/// Steps `sql` to the end. Returns the first column of each row and the
/// number of times that the statement waited for IO.
fn run_to_end(
    conn: &Arc<turso_core::Connection>,
    io: &dyn IO,
    sql: &str,
) -> (Vec<turso_core::Value>, usize) {
    let mut stmt = conn.prepare(sql).unwrap();
    let mut rows = Vec::new();
    let mut io_yields = 0;
    loop {
        match stmt.step().unwrap() {
            StepResult::IO => {
                io_yields += 1;
                io.step().unwrap();
            }
            StepResult::Row => {
                rows.push(stmt.row().unwrap().get_values().next().unwrap().clone());
            }
            StepResult::Done => return (rows, io_yields),
            other => panic!("unexpected step result: {other:?}"),
        }
    }
}
