//! Reads and writes on another connection while a pull or a checkpoint runs. MemoryYieldIO holds
//! every read and write until `IO::step`, so a test stops the sync operation partway through and
//! runs the app's statement at that point, every run.

#[allow(dead_code, unused_imports)]
#[path = "../../engine/tests/mvcc_logical_pull/harness/mod.rs"]
mod harness;

use std::sync::Arc;

use harness::{InProcessServer, Remote};
use turso_core::{MemoryYieldIO, OpenFlags, Value, IO};
use turso_sdk_kit::rsapi::{TursoConnection, TursoDatabaseConfig, TursoStatusCode};
use turso_sync_engine::database_sync_engine_io::{DataCompletion, DataPollResult, SyncEngineIo};
use turso_sync_sdk_kit::rsapi::{TursoDatabaseSync, TursoDatabaseSyncConfig};
use turso_sync_sdk_kit::sync_engine_io::SyncEngineIoRequest;
use turso_sync_sdk_kit::turso_async_operation::{
    TursoAsyncOperationResult, TursoDatabaseAsyncOperation,
};

#[test]
fn read_while_a_pull_applies_remote_pages() {
    let remote =
        Remote::new_wal(&["CREATE TABLE t(x TEXT)", "INSERT INTO t VALUES ('first')"]).unwrap();
    let server = InProcessServer::pages_only(remote.clone());
    let io = Arc::new(MemoryYieldIO::new());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("local.db").to_str().unwrap().to_string();
    let sync = open(&path, io.clone(), None);

    run(&sync, &server, &io, &sync.create());
    let conn = connect(&sync, &server, &io);
    assert_eq!(read(&conn, &io), Ok(vec!["first".to_string()]));

    remote
        .execute_transaction(&["INSERT INTO t VALUES ('second')"])
        .unwrap();
    let wait = sync.wait_changes();
    run(&sync, &server, &io, &wait);
    let TursoAsyncOperationResult::Changes { changes } = wait.take_result().unwrap() else {
        panic!("wait_changes returned no changes");
    };
    let apply = sync.apply_changes(changes);
    // The apply now waits on its first disk read or write, which MemoryYieldIO holds until
    // `io.step()`.
    assert_eq!(apply.resume().unwrap(), TursoStatusCode::Io);

    // The apply has not committed, so the read returns the rows from before the pull. With the
    // SDK's SyncBusyGate held, it fails with "database is locked" instead.
    assert_eq!(read(&conn, &io), Ok(vec!["first".to_string()]));

    run(&sync, &server, &io, &apply);
    assert_eq!(
        read(&conn, &io),
        Ok(vec!["first".to_string(), "second".to_string()])
    );
}

/// The app holds a write transaction when a pull starts. The pull waits for the lock and
/// returns to its caller meanwhile, so the app, on the same thread, can commit.
#[test]
fn pull_waits_while_the_app_holds_a_write_transaction() {
    let remote =
        Remote::new_wal(&["CREATE TABLE t(x TEXT)", "INSERT INTO t VALUES ('first')"]).unwrap();
    let server = InProcessServer::pages_only(remote.clone());
    let io = Arc::new(MemoryYieldIO::new());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("local.db").to_str().unwrap().to_string();
    let sync = open(&path, io.clone(), None);

    run(&sync, &server, &io, &sync.create());
    let conn = connect(&sync, &server, &io);
    execute(&conn, &io, "BEGIN IMMEDIATE");
    execute(&conn, &io, "INSERT INTO t VALUES ('app')");

    remote
        .execute_transaction(&["INSERT INTO t VALUES ('second')"])
        .unwrap();
    let wait = sync.wait_changes();
    run(&sync, &server, &io, &wait);
    let TursoAsyncOperationResult::Changes { changes } = wait.take_result().unwrap() else {
        panic!("wait_changes returned no changes");
    };
    let apply = sync.apply_changes(changes);

    // Without the wait, the pull fails with Busy on its first attempt to start a WAL transaction.
    for _ in 0..50 {
        assert_eq!(run_once(&sync, &server, &io, &apply), TursoStatusCode::Io);
    }

    execute(&conn, &io, "COMMIT");
    run(&sync, &server, &io, &apply);
    assert_eq!(
        read(&conn, &io),
        Ok(vec![
            "app".to_string(),
            "first".to_string(),
            "second".to_string()
        ])
    );
    assert_eq!(
        pending_cdc_operations(&sync, &server, &io),
        1,
        "the app's row must be waiting to be pushed"
    );
}

/// A read on another connection at each point where a checkpoint stops for IO returns the rows.
/// With the SDK's SyncBusyGate held for the checkpoint, it fails with "database is locked".
#[test]
fn read_at_each_checkpoint_stop() {
    at_each_checkpoint_stop(Some(20), |conn, io, rows| {
        assert_eq!(read(conn, io).as_deref(), Ok(rows));
        AppResult::default()
    });
}

/// An app write at each stop of a checkpoint. It commits, or fails with Busy while the
/// checkpoint holds the write lock. A later checkpoint and pull keep every committed row. An
/// app commit after the revert WAL write stops the final TRUNCATE until the next checkpoint, so
/// the checkpoint returns Busy at once, without waiting for its busy timeout.
#[test]
fn write_at_each_checkpoint_stop() {
    let committed = std::cell::Cell::new(0);
    let longest_wait = at_each_checkpoint_stop(Some(500), |conn, io, _| {
        let result = app_insert(conn, io, "app");
        if !result.rows.is_empty() {
            committed.set(committed.get() + 1);
        }
        result
    });
    assert!(
        committed.get() > 0,
        "no app write committed during a checkpoint"
    );
    assert!(
        longest_wait < std::time::Duration::from_millis(250),
        "a checkpoint waited {longest_wait:?} after an app write"
    );
}

/// The app runs a TRUNCATE checkpoint and then a write at each stop of a sync checkpoint. If no
/// WAL frames are after the revert watermark, the app's TRUNCATE empties the WAL, and its write
/// starts a new WAL. The frames of the new WAL are local changes, so the sync checkpoint must
/// not count them as synced. Without the check, the checkpoint panics in
/// `wal_changed_pages_after` ("frame_count must be not less than frame_watermark").
#[test]
fn truncate_and_write_at_each_checkpoint_stop() {
    at_each_checkpoint_stop(Some(20), |conn, io, _| {
        // The app's TRUNCATE returns Busy while the sync checkpoint holds a lock.
        let _ = try_execute(conn, io, "PRAGMA wal_checkpoint(TRUNCATE)");
        app_insert(conn, io, "app")
    });
}

/// The app runs a RESTART checkpoint, and nothing else, at each stop of a sync checkpoint.
/// RESTART empties the WAL in memory, but the salt in the WAL file header changes only at the
/// next write. Without the fix, every later checkpoint and pull fails with "unable to checkpoint
/// synced portion of WAL".
#[test]
fn restart_at_each_checkpoint_stop() {
    at_each_checkpoint_stop(Some(20), |conn, io, _| {
        // The app's RESTART returns Busy while the sync checkpoint holds a lock.
        let _ = try_execute(conn, io, "PRAGMA wal_checkpoint(RESTART)");
        AppResult::default()
    });
}

/// A checkpoint leaves the WAL because a reader uses it, so every WAL frame is synced. Then the
/// app runs a RESTART checkpoint and makes `writes` local inserts. Later checkpoints and pulls
/// must work and keep the local rows. Without the fix, with no write after the RESTART, every
/// checkpoint and pull fails with "unable to checkpoint synced portion of WAL".
#[test]
fn app_restart_after_a_checkpoint_left_the_wal() {
    for writes in [0, 1, 5] {
        let (remote, server, io, _dir, sync, conn) = replica(Prepare::LocalRow, Some(20));
        execute(&conn, &io, "BEGIN");
        assert_eq!(read(&conn, &io).map(|rows| rows.len()), Ok(3));
        run(&sync, &server, &io, &sync.checkpoint());
        execute(&conn, &io, "COMMIT");
        assert_ne!(wal_frames(&conn, &io), 0, "the reader must keep the WAL");
        try_execute(&conn, &io, "PRAGMA wal_checkpoint(RESTART)").unwrap();
        let mut local_rows = vec!["pre".to_string()];
        for i in 0..writes {
            let row = format!("app-{i}");
            execute(&conn, &io, &format!("INSERT INTO t VALUES ('{row}')"));
            local_rows.push(row);
        }
        let local_rows: Vec<&str> = local_rows.iter().map(String::as_str).collect();
        check_replica(&remote, &server, &io, &sync, &conn, &[], &local_rows);
    }
}

/// The app begins a read transaction at each stop of a checkpoint and keeps it open until the
/// checkpoint ends. The checkpoint succeeds or fails with Busy, and the data stays correct.
#[test]
fn read_transaction_open_from_each_checkpoint_stop() {
    at_each_checkpoint_stop(Some(20), |conn, io, rows| {
        execute(conn, io, "BEGIN");
        assert_eq!(read(conn, io).as_deref(), Ok(rows));
        AppResult {
            rows: Vec::new(),
            after_checkpoint: Some("COMMIT"),
        }
    });
}

/// The app holds a write transaction when a checkpoint starts. The checkpoint waits for the
/// lock and returns to its caller meanwhile, so the app, on the same thread, can commit.
#[test]
fn checkpoint_waits_while_the_app_holds_a_write_transaction() {
    let (remote, server, io, _dir, sync, conn) = replica(Prepare::LocalRow, None);
    execute(&conn, &io, "BEGIN IMMEDIATE");
    execute(&conn, &io, "INSERT INTO t VALUES ('app')");

    let checkpoint = sync.checkpoint();
    // Without the wait, the checkpoint fails with Busy when it starts its WAL session.
    for _ in 0..50 {
        assert_eq!(
            run_once(&sync, &server, &io, &checkpoint),
            TursoStatusCode::Io
        );
    }
    execute(&conn, &io, "COMMIT");
    run(&sync, &server, &io, &checkpoint);
    check_replica(&remote, &server, &io, &sync, &conn, &[], &["app", "pre"]);
}

/// A read transaction that started before a checkpoint stops its final TRUNCATE. The checkpoint
/// does not wait for the reader: it succeeds and leaves the WAL, and the next checkpoint empties
/// it. Without this, the checkpoint fails with Busy, or waits the whole busy timeout first.
#[test]
fn checkpoint_leaves_the_wal_while_a_reader_uses_it() {
    let (remote, server, io, _dir, sync, conn) = replica(Prepare::LocalRow, Some(20_000));
    execute(&conn, &io, "BEGIN");
    assert_eq!(read(&conn, &io).map(|rows| rows.len()), Ok(3));

    let started = std::time::Instant::now();
    run(&sync, &server, &io, &sync.checkpoint());
    assert!(
        started.elapsed() < std::time::Duration::from_secs(10),
        "the checkpoint waited {:?} for the reader",
        started.elapsed()
    );
    execute(&conn, &io, "COMMIT");
    assert_ne!(wal_frames(&conn, &io), 0, "the reader must keep the WAL");
    // check_replica runs a checkpoint without app activity, which must empty the WAL.
    check_replica(&remote, &server, &io, &sync, &conn, &[], &["pre"]);
}

/// The app runs a TRUNCATE checkpoint and then a write at each stop of a pull. As in
/// `truncate_and_write_at_each_checkpoint_stop`, the pull must not take the frames of a new WAL
/// as synced. Without the check, it panics ("frame_count must be not less than
/// frame_watermark").
#[test]
fn truncate_and_write_at_each_pull_stop() {
    for prepare in [
        Prepare::NoLocalRow,
        Prepare::LocalRow,
        Prepare::TruncateBlocked,
    ] {
        for stop in 0.. {
            let (remote, server, io, _dir, sync, conn) = replica(prepare, Some(20));
            let mut local_rows = prepare.local_rows();
            remote
                .execute_transaction(&["INSERT INTO t VALUES ('pulled')"])
                .unwrap();
            let apply = pull_changes(&sync, &server, &io);
            let mut stops = 0;
            let result = loop {
                match try_run_once(&sync, &server, &io, &apply) {
                    Ok(TursoStatusCode::Io) => {}
                    other => break other,
                }
                if stops == stop {
                    let _ = try_execute(&conn, &io, "PRAGMA wal_checkpoint(TRUNCATE)");
                    local_rows.extend(app_insert(&conn, &io, "app").rows);
                }
                stops += 1;
            };
            if stop >= stops {
                break;
            }
            if let Err(error) = result {
                assert!(
                    is_busy(&error),
                    "{prepare:?}, stop {stop}: pull failed: {error}"
                );
            }
            let local_rows: Vec<&str> = local_rows.iter().map(String::as_str).collect();
            check_replica(
                &remote,
                &server,
                &io,
                &sync,
                &conn,
                &["pulled"],
                &local_rows,
            );
        }
    }
}

/// What the app did at a stop of the checkpoint.
#[derive(Default)]
struct AppResult {
    /// Rows that the app committed.
    rows: Vec<String>,
    /// A statement that the app runs after the checkpoint ends.
    after_checkpoint: Option<&'static str>,
}

fn app_insert(conn: &TursoConnection, io: &MemoryYieldIO, value: &str) -> AppResult {
    match try_execute(conn, io, &format!("INSERT INTO t VALUES ('{value}')")) {
        Ok(()) => AppResult {
            rows: vec![value.to_string()],
            after_checkpoint: None,
        },
        Err(error) => {
            assert!(is_busy(&error), "unexpected error: {error}");
            AppResult::default()
        }
    }
}

fn is_busy(error: &str) -> bool {
    error.to_lowercase().contains("busy") || error.contains("locked")
}

/// For each state of `Prepare`, and for each point where a checkpoint stops for IO, runs `app`
/// on another connection at that point, on a new replica. `app` gets the rows from before the
/// checkpoint. After the checkpoint, the test checks that the checkpoint succeeded or failed
/// with Busy, and then runs `check_replica`. The sync engine waits for locks up to
/// `busy_timeout_ms`; the app's statements do not wait. Returns the longest time from the end
/// of `app` to the end of the checkpoint.
fn at_each_checkpoint_stop(
    busy_timeout_ms: Option<u32>,
    app: impl Fn(&TursoConnection, &MemoryYieldIO, &[String]) -> AppResult,
) -> std::time::Duration {
    let mut longest_wait = std::time::Duration::ZERO;
    for prepare in [
        Prepare::NoLocalRow,
        Prepare::LocalRow,
        Prepare::TruncateBlocked,
    ] {
        for stop in 0.. {
            let (remote, server, io, _dir, sync, conn) = replica(prepare, busy_timeout_ms);
            // The app and the checkpoint run on one thread, so a wait of the app for a lock that
            // the checkpoint holds can only end with Busy.
            conn.set_busy_timeout(std::time::Duration::ZERO);
            let rows_before = read(&conn, &io).unwrap();
            let mut local_rows = prepare.local_rows();

            let checkpoint = sync.checkpoint();
            let mut stops = 0;
            let mut after_checkpoint = None;
            let mut app_done = None;
            let result = loop {
                match try_run_once(&sync, &server, &io, &checkpoint) {
                    Ok(TursoStatusCode::Io) => {}
                    other => break other,
                }
                if stops == stop {
                    let app_result = app(&conn, &io, &rows_before);
                    local_rows.extend(app_result.rows);
                    after_checkpoint = app_result.after_checkpoint;
                    app_done = Some(std::time::Instant::now());
                }
                stops += 1;
            };
            if stop >= stops {
                assert!(stops > 0, "the checkpoint never stopped for IO");
                break;
            }
            longest_wait = longest_wait.max(app_done.unwrap().elapsed());
            if let Err(error) = result {
                assert!(
                    is_busy(&error),
                    "{prepare:?}, stop {stop}: checkpoint failed: {error}"
                );
            }
            if let Some(sql) = after_checkpoint {
                execute(&conn, &io, sql);
            }
            let local_rows: Vec<&str> = local_rows.iter().map(String::as_str).collect();
            check_replica(&remote, &server, &io, &sync, &conn, &[], &local_rows);
        }
    }
    longest_wait
}

/// A new replica with the remote rows 'first' and 'second'. The second comes from a pull, so the
/// WAL has synced frames. Then `prepare` runs.
#[allow(clippy::type_complexity)]
fn replica(
    prepare: Prepare,
    busy_timeout_ms: Option<u32>,
) -> (
    Arc<Remote>,
    InProcessServer,
    Arc<MemoryYieldIO>,
    tempfile::TempDir,
    Arc<TursoDatabaseSync<Vec<u8>>>,
    Arc<TursoConnection>,
) {
    let remote =
        Remote::new_wal(&["CREATE TABLE t(x TEXT)", "INSERT INTO t VALUES ('first')"]).unwrap();
    let server = InProcessServer::pages_only(remote.clone());
    let io = Arc::new(MemoryYieldIO::new());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("local.db").to_str().unwrap().to_string();
    let sync = open_with_busy_timeout(&path, io.clone(), None, busy_timeout_ms);
    run(&sync, &server, &io, &sync.create());
    let conn = connect(&sync, &server, &io);
    remote
        .execute_transaction(&["INSERT INTO t VALUES ('second')"])
        .unwrap();
    let apply = pull_changes(&sync, &server, &io);
    run(&sync, &server, &io, &apply);
    if !prepare.local_rows().is_empty() {
        execute(&conn, &io, "INSERT INTO t VALUES ('pre')");
    }
    if let Prepare::TruncateBlocked = prepare {
        execute(&conn, &io, "BEGIN");
        assert_eq!(read(&conn, &io).map(|rows| rows.len()), Ok(3));
        let checkpoint = sync.checkpoint();
        let mut result = Ok(TursoStatusCode::Io);
        while result == Ok(TursoStatusCode::Io) {
            result = try_run_once(&sync, &server, &io, &checkpoint);
        }
        assert_eq!(
            result,
            Ok(TursoStatusCode::Done),
            "the checkpoint must not fail"
        );
        execute(&conn, &io, "COMMIT");
        assert_ne!(
            wal_frames(&conn, &io),
            0,
            "the app's read must keep the WAL"
        );
    }
    (remote, server, io, dir, sync, conn)
}

/// Checks that a checkpoint without app activity empties the WAL, that a pull brings the remote
/// row 'third' and keeps `remote_rows` and `local_rows`, that `local_rows` are still waiting to
/// be pushed, and that integrity_check passes.
fn check_replica(
    remote: &Remote,
    server: &InProcessServer,
    io: &MemoryYieldIO,
    sync: &TursoDatabaseSync<Vec<u8>>,
    conn: &TursoConnection,
    remote_rows: &[&str],
    local_rows: &[&str],
) {
    let checkpoint = sync.checkpoint();
    run(sync, server, io, &checkpoint);
    assert_eq!(wal_frames(conn, io), 0, "WAL not empty");

    remote
        .execute_transaction(&["INSERT INTO t VALUES ('third')"])
        .unwrap();
    let apply = pull_changes(sync, server, io);
    run(sync, server, io, &apply);
    let mut expected: Vec<String> = ["first", "second", "third"]
        .iter()
        .chain(remote_rows)
        .chain(local_rows)
        .map(|row| row.to_string())
        .collect();
    expected.sort();
    assert_eq!(read(conn, io), Ok(expected));
    assert_eq!(
        pending_cdc_operations(sync, server, io),
        local_rows.len() as i64,
        "local rows must be waiting to be pushed"
    );
    assert_eq!(query_text(conn, io, "PRAGMA integrity_check"), "ok");
}

/// The state of the replica before the checkpoint under test.
#[derive(Clone, Copy, Debug)]
enum Prepare {
    /// No local rows.
    NoLocalRow,
    /// The local row 'pre'.
    LocalRow,
    /// The local row 'pre', and an earlier checkpoint that a read transaction stopped at its
    /// final TRUNCATE. So all WAL frames are before the revert watermark.
    TruncateBlocked,
}

impl Prepare {
    fn local_rows(self) -> Vec<String> {
        match self {
            Prepare::NoLocalRow => Vec::new(),
            Prepare::LocalRow | Prepare::TruncateBlocked => vec!["pre".to_string()],
        }
    }
}

/// Number of frames in the WAL, from the second column of `PRAGMA wal_checkpoint`.
fn wal_frames(conn: &TursoConnection, io: &MemoryYieldIO) -> i64 {
    let mut stmt = conn
        .prepare_single("PRAGMA wal_checkpoint(PASSIVE)")
        .unwrap();
    let mut frames = None;
    loop {
        match stmt.step(None).unwrap() {
            TursoStatusCode::Row => match stmt.row_value(1).unwrap() {
                Value::Numeric(turso_core::Numeric::Integer(value)) => frames = Some(value),
                other => panic!("unexpected value {other:?}"),
            },
            TursoStatusCode::Io => io.step().unwrap(),
            TursoStatusCode::Done => return frames.expect("no row"),
        }
    }
}

fn try_execute(conn: &TursoConnection, io: &MemoryYieldIO, sql: &str) -> Result<(), String> {
    let mut stmt = conn.prepare_single(sql).map_err(|e| e.to_string())?;
    loop {
        match stmt.step(None).map_err(|e| e.to_string())? {
            TursoStatusCode::Io => io.step().unwrap(),
            TursoStatusCode::Done => return Ok(()),
            TursoStatusCode::Row => {}
        }
    }
}

fn execute(conn: &TursoConnection, io: &MemoryYieldIO, sql: &str) {
    let mut stmt = conn.prepare_single(sql).unwrap();
    loop {
        match stmt.step(None).unwrap() {
            TursoStatusCode::Io => io.step().unwrap(),
            TursoStatusCode::Done => return,
            TursoStatusCode::Row => panic!("{sql} returned a row"),
        }
    }
}

fn open(
    path: &str,
    io: Arc<MemoryYieldIO>,
    logical_mvcc_pull: Option<bool>,
) -> Arc<TursoDatabaseSync<Vec<u8>>> {
    open_with_busy_timeout(path, io, logical_mvcc_pull, None)
}

fn open_with_busy_timeout(
    path: &str,
    io: Arc<MemoryYieldIO>,
    logical_mvcc_pull: Option<bool>,
    busy_timeout_ms: Option<u32>,
) -> Arc<TursoDatabaseSync<Vec<u8>>> {
    TursoDatabaseSync::new(
        TursoDatabaseConfig {
            path: path.to_string(),
            experimental_features: None,
            async_io: true,
            encryption: None,
            vfs: Default::default(),
            io: Some(io),
            db_file: None,
            page_codec: None,
            open_flags: OpenFlags::default(),
        },
        TursoDatabaseSyncConfig {
            cipher: None,
            remote_url: Some("http://in-process".to_string()),
            path: path.to_string(),
            client_name: "test".to_string(),
            long_poll_timeout_ms: None,
            bootstrap_if_empty: true,
            reserved_bytes: None,
            partial_sync_opts: None,
            remote_encryption_key: None,
            push_operations_threshold: None,
            pull_bytes_threshold: None,
            pull_parallel_requests: None,
            logical_mvcc_pull,
            busy_timeout_ms,
        },
    )
    .unwrap()
}

fn connect(
    sync: &TursoDatabaseSync<Vec<u8>>,
    server: &InProcessServer,
    io: &MemoryYieldIO,
) -> Arc<TursoConnection> {
    let operation = sync.connect();
    run(sync, server, io, &operation);
    match operation.take_result().unwrap() {
        TursoAsyncOperationResult::Connection { connection } => connection,
        _ => panic!("connect returned no connection"),
    }
}

/// Runs `operation` to the end. Its HTTP requests and metadata file reads and writes go to
/// `server`; its database reads and writes finish on `io.step()`.
fn run(
    sync: &TursoDatabaseSync<Vec<u8>>,
    server: &InProcessServer,
    io: &MemoryYieldIO,
    operation: &TursoDatabaseAsyncOperation,
) {
    while run_once(sync, server, io, operation) == TursoStatusCode::Io {}
}

/// Resumes `operation` once, then answers the IO it asked for.
fn run_once(
    sync: &TursoDatabaseSync<Vec<u8>>,
    server: &InProcessServer,
    io: &MemoryYieldIO,
    operation: &TursoDatabaseAsyncOperation,
) -> TursoStatusCode {
    try_run_once(sync, server, io, operation).unwrap()
}

/// Like `run_once`, but returns the operation's error instead of panicking.
fn try_run_once(
    sync: &TursoDatabaseSync<Vec<u8>>,
    server: &InProcessServer,
    io: &MemoryYieldIO,
    operation: &TursoDatabaseAsyncOperation,
) -> Result<TursoStatusCode, String> {
    let status = operation.resume().map_err(|error| error.to_string())?;
    if status == TursoStatusCode::Io {
        while let Some(item) = sync.take_io_item() {
            let (request, completion) = item.into_parts();
            let response = match request {
                SyncEngineIoRequest::Http {
                    url,
                    method,
                    path,
                    body,
                    headers,
                } => {
                    let headers: Vec<(&str, &str)> = headers
                        .iter()
                        .map(|(key, value)| (key.as_str(), value.as_str()))
                        .collect();
                    server.http(url.as_deref(), &method, &path, body, &headers)
                }
                SyncEngineIoRequest::FullRead { path } => server.full_read(&path),
                SyncEngineIoRequest::FullWrite { path, content } => {
                    server.full_write(&path, content)
                }
            }
            .unwrap();
            completion.status(200);
            while let Some(chunk) = response.poll_data().unwrap() {
                completion.push_buffer(chunk.data().to_vec());
            }
            completion.done();
        }
        sync.step_io_callbacks();
        io.step().unwrap();
    }
    Ok(status)
}

fn read(conn: &TursoConnection, io: &MemoryYieldIO) -> Result<Vec<String>, String> {
    let mut stmt = conn
        .prepare_single("SELECT x FROM t ORDER BY x")
        .map_err(|error| error.to_string())?;
    let mut rows = Vec::new();
    loop {
        match stmt.step(None).map_err(|error| error.to_string())? {
            TursoStatusCode::Row => match stmt.row_value(0).unwrap() {
                Value::Text(text) => rows.push(text.as_str().to_string()),
                other => panic!("unexpected value {other:?}"),
            },
            TursoStatusCode::Io => io.step().unwrap(),
            TursoStatusCode::Done => return Ok(rows),
        }
    }
}

/// The pull writes the last synced change id in the same commit as the remote pages. If it wrote
/// the id after the page commit, an app commit between the two would count as synced and never
/// be pushed. MemoryYieldIO stops the pull at each disk write, so the test looks at the database
/// at every stop: once the remote row is readable, the change id must already be its final value.
#[test]
fn pull_commits_the_change_id_together_with_the_pages() {
    let remote =
        Remote::new_wal(&["CREATE TABLE t(x TEXT)", "INSERT INTO t VALUES ('first')"]).unwrap();
    let server = InProcessServer::pages_only(remote.clone());
    let io = Arc::new(MemoryYieldIO::new());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("local.db").to_str().unwrap().to_string();
    let sync = open(&path, io.clone(), None);

    run(&sync, &server, &io, &sync.create());
    let conn = connect(&sync, &server, &io);
    // A local change makes the final change id non-zero.
    execute(&conn, &io, "INSERT INTO t VALUES ('app')");

    remote
        .execute_transaction(&["INSERT INTO t VALUES ('second')"])
        .unwrap();
    let wait = sync.wait_changes();
    run(&sync, &server, &io, &wait);
    let TursoAsyncOperationResult::Changes { changes } = wait.take_result().unwrap() else {
        panic!("wait_changes returned no changes");
    };
    let apply = sync.apply_changes(changes);

    let mut change_ids_with_new_pages = Vec::new();
    while run_once(&sync, &server, &io, &apply) == TursoStatusCode::Io {
        if read(&conn, &io).unwrap().contains(&"second".to_string()) {
            change_ids_with_new_pages.push(last_synced_change_id(&conn, &io));
        }
    }
    let final_change_id = last_synced_change_id(&conn, &io);
    assert_ne!(final_change_id, 0);
    assert!(
        !change_ids_with_new_pages.is_empty(),
        "the test never saw the remote pages"
    );
    assert!(
        change_ids_with_new_pages
            .iter()
            .all(|id| *id == final_change_id),
        "the remote pages were readable before the final change id: \
         {change_ids_with_new_pages:?}, final {final_change_id}"
    );
}

/// A logical MVCC pull runs behind the SDK's SyncBusyGate, which fails the app's COMMIT, so it
/// must not wait for the app's transaction. It fails with Busy at once, and the next pull, after
/// the app commits, applies the remote change and keeps the app's row waiting to be pushed.
#[test]
fn logical_pull_fails_at_once_while_the_app_holds_a_transaction() {
    let remote =
        Remote::new(&["CREATE TABLE t(x TEXT)", "INSERT INTO t VALUES ('first')"]).unwrap();
    let server = InProcessServer::new(remote.clone());
    let io = Arc::new(MemoryYieldIO::new());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("local.db").to_str().unwrap().to_string();
    let sync = open(&path, io.clone(), Some(true));

    run(&sync, &server, &io, &sync.create());
    let conn = connect(&sync, &server, &io);
    execute(&conn, &io, "BEGIN IMMEDIATE");
    execute(&conn, &io, "INSERT INTO t VALUES ('app')");

    remote
        .execute_transaction(&["INSERT INTO t VALUES ('second')"])
        .unwrap();
    let started = std::time::Instant::now();
    let apply = pull_changes(&sync, &server, &io);
    let mut result = Ok(TursoStatusCode::Io);
    while result == Ok(TursoStatusCode::Io) {
        result = try_run_once(&sync, &server, &io, &apply);
    }
    let error = result.expect_err("the pull must fail while the app holds its transaction");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(1),
        "the pull waited {:?} for the app: {error}",
        started.elapsed()
    );
    assert!(
        error.to_lowercase().contains("busy") || error.contains("locked"),
        "unexpected error: {error}"
    );

    execute(&conn, &io, "COMMIT");
    let apply = pull_changes(&sync, &server, &io);
    run(&sync, &server, &io, &apply);
    assert_eq!(
        read(&conn, &io),
        Ok(vec![
            "app".to_string(),
            "first".to_string(),
            "second".to_string()
        ])
    );

    assert_eq!(
        pending_cdc_operations(&sync, &server, &io),
        1,
        "the app's row must be waiting to be pushed"
    );
}

/// Number of local changes that are waiting to be pushed.
fn pending_cdc_operations(
    sync: &TursoDatabaseSync<Vec<u8>>,
    server: &InProcessServer,
    io: &MemoryYieldIO,
) -> i64 {
    let stats = sync.stats();
    run(sync, server, io, &stats);
    let TursoAsyncOperationResult::Stats { stats } = stats.take_result().unwrap() else {
        panic!("stats returned no stats");
    };
    stats.cdc_operations
}

/// Runs `wait_changes` and returns the `apply_changes` operation for what it found.
fn pull_changes(
    sync: &TursoDatabaseSync<Vec<u8>>,
    server: &InProcessServer,
    io: &MemoryYieldIO,
) -> Box<TursoDatabaseAsyncOperation> {
    let wait = sync.wait_changes();
    run(sync, server, io, &wait);
    let TursoAsyncOperationResult::Changes { changes } = wait.take_result().unwrap() else {
        panic!("wait_changes returned no changes");
    };
    sync.apply_changes(changes)
}

fn last_synced_change_id(conn: &TursoConnection, io: &MemoryYieldIO) -> i64 {
    query_integer(conn, io, "SELECT change_id FROM turso_sync_last_change_id")
}

fn query_integer(conn: &TursoConnection, io: &MemoryYieldIO, sql: &str) -> i64 {
    let mut stmt = conn.prepare_single(sql).unwrap();
    let mut result = None;
    loop {
        match stmt.step(None).unwrap() {
            TursoStatusCode::Row => match stmt.row_value(0).unwrap() {
                Value::Numeric(turso_core::Numeric::Integer(value)) => result = Some(value),
                other => panic!("unexpected value {other:?}"),
            },
            TursoStatusCode::Io => io.step().unwrap(),
            TursoStatusCode::Done => {
                return result.unwrap_or_else(|| panic!("{sql} returned no row"))
            }
        }
    }
}

/// A replica bootstrapped in WAL mode and reopened with `logical_mvcc_pull: Some(true)` pulls
/// logical streams without converting its database to MVCC. The apply still needs the
/// SDK's SyncBusyGate: it reads the local changes and then commits, and an app commit in between
/// would count as synced and never be pushed. So the app's write during the apply must fail with
/// "database is locked".
#[test]
fn logical_pull_on_a_wal_database_rejects_app_writes() {
    // The remote is in MVCC mode, but the bootstrap base is an empty WAL database, so the
    // replica starts in WAL mode. A fresh bootstrap with logical pulls would convert it to
    // MVCC, so it is bootstrapped without them and reopened with them.
    let remote =
        Remote::new(&["CREATE TABLE t(x TEXT)", "INSERT INTO t VALUES ('first')"]).unwrap();
    let bootstrap_base = Remote::new_wal(&[]).unwrap();
    let server = InProcessServer::with_bootstrap_base(remote.clone(), bootstrap_base);
    let io = Arc::new(MemoryYieldIO::new());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("local.db").to_str().unwrap().to_string();
    let sync = open(&path, io.clone(), None);
    run(&sync, &server, &io, &sync.create());
    drop(sync);
    let sync = open(&path, io.clone(), Some(true));
    run(&sync, &server, &io, &sync.create());
    let conn = connect(&sync, &server, &io);
    let apply = pull_changes(&sync, &server, &io);
    run(&sync, &server, &io, &apply);
    assert_eq!(read(&conn, &io), Ok(vec!["first".to_string()]));
    assert_eq!(
        query_text(&conn, &io, "PRAGMA journal_mode"),
        "wal",
        "the local database must stay in WAL mode"
    );

    remote
        .execute_transaction(&["INSERT INTO t VALUES ('second')"])
        .unwrap();
    let apply = pull_changes(&sync, &server, &io);

    let mut rejected_writes = 0;
    while run_once(&sync, &server, &io, &apply) == TursoStatusCode::Io {
        let error = try_execute(&conn, &io, "INSERT INTO t VALUES ('during pull')")
            .expect_err("an app write during the logical apply must fail");
        assert!(error.contains("database is locked"), "{error}");
        rejected_writes += 1;
    }
    assert!(rejected_writes > 0);
    assert_eq!(
        read(&conn, &io),
        Ok(vec!["first".to_string(), "second".to_string()])
    );
    // The gate is open again.
    execute(&conn, &io, "INSERT INTO t VALUES ('after')");
}

fn query_text(conn: &TursoConnection, io: &MemoryYieldIO, sql: &str) -> String {
    let mut stmt = conn.prepare_single(sql).unwrap();
    let mut result = None;
    loop {
        match stmt.step(None).unwrap() {
            TursoStatusCode::Row => match stmt.row_value(0).unwrap() {
                Value::Text(text) => result = Some(text.as_str().to_string()),
                other => panic!("unexpected value {other:?}"),
            },
            TursoStatusCode::Io => io.step().unwrap(),
            TursoStatusCode::Done => {
                return result.unwrap_or_else(|| panic!("{sql} returned no row"))
            }
        }
    }
}

/// The app inserts a row at each stop of a checkpoint on an MVCC replica that pulls logical
/// changes. Then a pull must keep every remote and local row, local rows must wait to be pushed,
/// and integrity_check must pass. The checkpoint keeps the SDK's sync busy gate on MVCC
/// databases, but this test also passes without it.
#[test]
fn mvcc_write_at_each_checkpoint_stop() {
    mvcc_write_at_each_stop(|sync, _server, _io| sync.checkpoint());
}

/// Like `mvcc_write_at_each_checkpoint_stop`, for a pull. Without the sync busy gate, the pull
/// replays the app's row a second time.
#[test]
fn mvcc_write_at_each_pull_stop() {
    mvcc_write_at_each_stop(pull_changes);
}

fn mvcc_write_at_each_stop(
    operation: impl Fn(
        &TursoDatabaseSync<Vec<u8>>,
        &InProcessServer,
        &MemoryYieldIO,
    ) -> Box<TursoDatabaseAsyncOperation>,
) {
    for stop in 0.. {
        let remote =
            Remote::new(&["CREATE TABLE t(x TEXT)", "INSERT INTO t VALUES ('first')"]).unwrap();
        let server = InProcessServer::new(remote.clone());
        let io = Arc::new(MemoryYieldIO::new());
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("local.db").to_str().unwrap().to_string();
        let sync = open(&path, io.clone(), Some(true));
        run(&sync, &server, &io, &sync.create());
        let conn = connect(&sync, &server, &io);
        conn.set_busy_timeout(std::time::Duration::ZERO);
        execute(&conn, &io, "INSERT INTO t VALUES ('pre')");
        remote
            .execute_transaction(&["INSERT INTO t VALUES ('second')"])
            .unwrap();
        let mut local_rows = vec!["pre".to_string()];

        let operation = operation(&sync, &server, &io);
        let mut stops = 0;
        let result = loop {
            match try_run_once(&sync, &server, &io, &operation) {
                Ok(TursoStatusCode::Io) => {}
                other => break other,
            }
            if stops == stop {
                local_rows.extend(app_insert(&conn, &io, "app").rows);
            }
            stops += 1;
        };
        if stop >= stops {
            assert!(stops > 0, "the operation never stopped for IO");
            break;
        }
        if let Err(error) = result {
            assert!(is_busy(&error), "stop {stop}: operation failed: {error}");
        }

        remote
            .execute_transaction(&["INSERT INTO t VALUES ('third')"])
            .unwrap();
        run(&sync, &server, &io, &pull_changes(&sync, &server, &io));
        run(&sync, &server, &io, &sync.checkpoint());
        let mut expected: Vec<String> = ["first", "second", "third"]
            .iter()
            .map(|row| row.to_string())
            .chain(local_rows.iter().cloned())
            .collect();
        expected.sort();
        assert_eq!(read(&conn, &io), Ok(expected), "stop {stop}");
        assert_eq!(
            pending_cdc_operations(&sync, &server, &io),
            local_rows.len() as i64,
            "stop {stop}: local rows must be waiting to be pushed"
        );
        assert_eq!(
            query_text(&conn, &io, "PRAGMA integrity_check"),
            "ok",
            "stop {stop}"
        );
    }
}
