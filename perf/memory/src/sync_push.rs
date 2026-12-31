//! A replica of a synced database that has changes for the remote. The peak
//! memory of a push shows how many copies of the changed rows the sync engine
//! keeps. The remote is a stub that gives the same answer to each request, so
//! a push uses no network.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::Result;
use genawaiter::GeneratorState;
use turso_core::{DatabaseOpts, IO, MemoryIO};
use turso_sync_engine::database_sync_engine::{
    DEFAULT_SYNC_BUSY_TIMEOUT, DatabaseSyncEngine, DatabaseSyncEngineOpts,
};
use turso_sync_engine::database_sync_engine_io::{DataCompletion, DataPollResult, SyncEngineIo};
use turso_sync_engine::database_sync_operations::SyncEngineIoStats;
use turso_sync_engine::types::{
    Coro, DatabaseRowMutation, DatabaseRowTransformResult, DatabaseSyncEngineProtocolVersion,
};

/// The answer to a batch of statements that returns no rows. Before a push,
/// the engine reads the number of the last change that the remote has. With
/// this answer the remote has no change, so the push sends all of them.
const EMPTY_BATCH: &str = r#"{"baton":null,"base_url":null,"results":[{"type":"ok","response":{"type":"batch","result":{"step_results":[{"cols":[],"rows":[],"affected_row_count":0,"last_insert_rowid":null}],"step_errors":[null]}}}]}"#;

/// A replica in memory with changes that it did not push.
pub struct SyncPushFixture {
    io: Arc<dyn IO>,
    engine: DatabaseSyncEngine<StubRemote>,
}

impl SyncPushFixture {
    /// Creates a replica with `count` new rows that have an id, a short text
    /// and a number.
    pub fn with_rows(count: usize) -> Result<Self> {
        Self::with_changes(&[
            "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT NOT NULL, value REAL)",
            &format!(
                "INSERT INTO t SELECT value, 'row-' || value, value * 0.5 \
                 FROM generate_series(1, {count})"
            ),
        ])
    }

    /// Creates a replica with one new row that has a BLOB of `size` bytes.
    pub fn with_blob(size: usize) -> Result<Self> {
        Self::with_changes(&[
            "CREATE TABLE blobs (id INTEGER PRIMARY KEY, data BLOB)",
            &format!("INSERT INTO blobs VALUES (1, zeroblob({size}))"),
        ])
    }

    fn with_changes(statements: &[&str]) -> Result<Self> {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let remote = SyncEngineIoStats::new(Arc::new(StubRemote));
        let engine = run(&io, async |coro| {
            DatabaseSyncEngine::create_db(coro, io.clone(), remote, ":memory:", replica_opts())
                .await
        })?;
        let conn = run(&io, async |coro| engine.connect_rw(coro).await)?;
        for sql in statements {
            conn.execute(sql)?;
        }
        Ok(Self { io, engine })
    }

    /// Sends all the changes to the remote in one request.
    pub fn push(&self) -> Result<()> {
        run(&self.io, async |coro| {
            self.engine.push_changes_to_remote(coro).await
        })
    }
}

fn replica_opts() -> DatabaseSyncEngineOpts {
    DatabaseSyncEngineOpts {
        encryption: None,
        remote_url: Some("http://remote".to_string()),
        client_name: "replica".to_string(),
        tables_ignore: Vec::new(),
        use_transform: false,
        wal_pull_batch_size: 0,
        long_poll_timeout: None,
        protocol_version_hint: DatabaseSyncEngineProtocolVersion::V1,
        bootstrap_if_empty: false,
        reserved_bytes: 0,
        db_opts: DatabaseOpts::new(),
        partial_sync_opts: None,
        push_operations_threshold: None,
        pull_bytes_threshold: None,
        pull_parallel_requests: None,
        logical_mvcc_pull: None,
        busy_timeout: DEFAULT_SYNC_BUSY_TIMEOUT,
    }
}

/// Runs a coroutine of the sync engine to its end.
fn run<T>(
    io: &Arc<dyn IO>,
    work: impl AsyncFnOnce(&Coro<()>) -> turso_sync_engine::Result<T>,
) -> Result<T> {
    let mut generator = genawaiter::sync::Gen::new(|co| async move {
        let coro: Coro<()> = co.into();
        work(&coro).await
    });
    loop {
        match generator.resume_with(Ok(())) {
            GeneratorState::Yielded(_) => io.step()?,
            GeneratorState::Complete(result) => return Ok(result?),
        }
    }
}

struct StubRemote;

impl SyncEngineIo for StubRemote {
    type DataCompletionBytes = Answer;
    type DataCompletionTransform = NoTransform;

    fn full_read(&self, _path: &str) -> turso_sync_engine::Result<Answer> {
        unreachable!("a replica in memory has no files")
    }

    fn full_write(&self, _path: &str, _content: Vec<u8>) -> turso_sync_engine::Result<Answer> {
        unreachable!("a replica in memory has no files")
    }

    fn transform(
        &self,
        _mutations: Vec<DatabaseRowMutation>,
    ) -> turso_sync_engine::Result<NoTransform> {
        unreachable!("the replica does not transform its changes")
    }

    fn http(
        &self,
        _url: Option<&str>,
        _method: &str,
        _path: &str,
        body: Option<Vec<u8>>,
        _headers: &[(&str, &str)],
    ) -> turso_sync_engine::Result<Answer> {
        Ok(Answer {
            _request: body,
            sent: AtomicBool::new(false),
        })
    }

    fn add_io_callback(&self, _callback: Box<dyn FnMut() -> bool + Send>) {}

    fn step_io_callbacks(&self) {}
}

/// The answer [EMPTY_BATCH] to a request.
struct Answer {
    /// The body of the request. An HTTP client also keeps it until the answer
    /// arrives.
    _request: Option<Vec<u8>>,
    sent: AtomicBool,
}

impl DataCompletion<u8> for Answer {
    type DataPollResult = AnswerBody;

    fn status(&self) -> turso_sync_engine::Result<Option<u16>> {
        Ok(Some(200))
    }

    fn poll_data(&self) -> turso_sync_engine::Result<Option<AnswerBody>> {
        let sent = self.sent.swap(true, Ordering::Relaxed);
        Ok((!sent).then_some(AnswerBody))
    }

    fn is_done(&self) -> turso_sync_engine::Result<bool> {
        Ok(self.sent.load(Ordering::Relaxed))
    }
}

struct AnswerBody;

impl DataPollResult<u8> for AnswerBody {
    fn data(&self) -> &[u8] {
        EMPTY_BATCH.as_bytes()
    }
}

enum NoTransform {}

impl DataCompletion<DatabaseRowTransformResult> for NoTransform {
    type DataPollResult = NoTransform;

    fn status(&self) -> turso_sync_engine::Result<Option<u16>> {
        match *self {}
    }

    fn poll_data(&self) -> turso_sync_engine::Result<Option<NoTransform>> {
        match *self {}
    }

    fn is_done(&self) -> turso_sync_engine::Result<bool> {
        match *self {}
    }
}

impl DataPollResult<DatabaseRowTransformResult> for NoTransform {
    fn data(&self) -> &[DatabaseRowTransformResult] {
        match *self {}
    }
}
