//! A blocking checkpoint must continue when a balance reads a sibling page again while the
//! first read of that page is still in flight.

use crate::common::ExecRows;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use turso_core::{
    io::{FileId, FileSyncType},
    Buffer, CheckpointMode, Clock, Completion, ConnectOpts, Database, File, MemoryIO, OpenFlags,
    OpenOptions, SessionRole, IO,
};
use turso_sqlite::SqliteDialect;

/// The checkpoint must delete rows, because an insert allocates pages before it balances, and
/// an allocation leaves room in the cache for all the siblings. The table has several interior
/// pages, so that the checkpoint balances an interior page whose siblings it wrote long ago:
/// they are in the WAL and no longer in the cache.
///
/// The first deleted row decides which page read fills the cache and starts a spill. The test
/// tries two rows, because the spill must start between the reads of two siblings.
#[test]
fn checkpoint_continues_when_a_balance_repeats_a_sibling_read_in_flight() {
    for first_deleted in [200, 240] {
        let io = Arc::new(FreezeDetector::new());
        let db = Database::open(
            io,
            &format!("checkpoint-sibling-reads-{first_deleted}.db"),
            OpenOptions::new(Arc::new(SqliteDialect)),
        )
        .unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        for sql in [
            "PRAGMA journal_mode = 'mvcc'",
            "PRAGMA mvcc_checkpoint_threshold = -1",
            "PRAGMA cache_size = 200",
            "CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)",
            "INSERT INTO t SELECT value, zeroblob(908) FROM generate_series(0, 8999)",
        ] {
            conn.execute(sql).unwrap();
        }
        let truncate = CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        };
        conn.checkpoint(truncate).unwrap();

        conn.execute(format!(
            "DELETE FROM t WHERE id % 8 != 0 AND id >= {first_deleted}"
        ))
        .unwrap();
        conn.checkpoint(truncate).unwrap();

        let integrity: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
        assert_eq!(integrity, [("ok".to_string(),)]);
    }
}

/// Panics when a caller waits for explicit yields only, and never for I/O. Without this, a
/// checkpoint that freezes would never return to the test.
struct FreezeDetector {
    inner: LateWalReadsIo,
    yields_in_a_row: AtomicUsize,
}

impl FreezeDetector {
    /// A checkpoint also yields on purpose, about 20 times in a row in this test.
    const MAX_YIELDS_IN_A_ROW: usize = 1000;

    fn new() -> Self {
        Self {
            inner: LateWalReadsIo {
                inner: MemoryIO::new(),
                queue: Arc::new(WalQueue::default()),
            },
            yields_in_a_row: AtomicUsize::new(0),
        }
    }
}

#[turso_macros::delegate(to = self.inner.inner)]
impl Clock for FreezeDetector {}

impl IO for FreezeDetector {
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

    fn file_id(&self, path: &str) -> turso_core::Result<FileId> {
        self.inner.file_id(path)
    }

    fn step(&self) -> turso_core::Result<()> {
        self.inner.step()
    }

    /// Counts, and then runs the default method of the trait on `inner`.
    fn wait_for_completion(&self, completion: Completion) -> turso_core::Result<()> {
        if completion.is_explicit_yield() {
            let yields = self.yields_in_a_row.fetch_add(1, Ordering::Relaxed) + 1;
            assert!(
                yields < Self::MAX_YIELDS_IN_A_ROW,
                "the checkpoint is frozen: it waited for {yields} explicit yields in a row, \
                 while {} WAL reads and {} WAL writes are in flight",
                self.inner.queue.reads.lock().unwrap().len(),
                self.inner.queue.writes.lock().unwrap().len(),
            );
        } else {
            self.yields_in_a_row.store(0, Ordering::Relaxed);
        }
        self.inner.wait_for_completion(completion)
    }
}

/// Completes reads and writes of the WAL only in `step`, and a read only when no write waits.
/// io_uring allows this order. All other operations complete at once.
struct LateWalReadsIo {
    inner: MemoryIO,
    queue: Arc<WalQueue>,
}

#[turso_macros::delegate(to = self.inner)]
impl Clock for LateWalReadsIo {}

impl IO for LateWalReadsIo {
    fn open_file(
        &self,
        path: &str,
        flags: OpenFlags,
        direct: bool,
    ) -> turso_core::Result<Arc<dyn File>> {
        let file = self.inner.open_file(path, flags, direct)?;
        if !path.ends_with("-wal") {
            return Ok(file);
        }
        Ok(Arc::new(LateReadsFile {
            inner: file,
            queue: self.queue.clone(),
        }))
    }

    fn remove_file(&self, path: &str) -> turso_core::Result<()> {
        self.inner.remove_file(path)
    }

    fn file_id(&self, path: &str) -> turso_core::Result<FileId> {
        self.inner.file_id(path)
    }

    fn step(&self) -> turso_core::Result<()> {
        let write = self.queue.writes.lock().unwrap().pop_front();
        match write.or_else(|| self.queue.reads.lock().unwrap().pop_front()) {
            Some(operation) => operation(),
            None => Ok(()),
        }
    }
}

type Operation = Box<dyn FnOnce() -> turso_core::Result<()> + Send>;

#[derive(Default)]
struct WalQueue {
    writes: Mutex<VecDeque<Operation>>,
    reads: Mutex<VecDeque<Operation>>,
}

struct LateReadsFile {
    inner: Arc<dyn File>,
    queue: Arc<WalQueue>,
}

impl File for LateReadsFile {
    fn lock_file(&self, exclusive: bool) -> turso_core::Result<()> {
        self.inner.lock_file(exclusive)
    }

    fn unlock_file(&self) -> turso_core::Result<()> {
        self.inner.unlock_file()
    }

    fn pread(&self, pos: u64, completion: Completion) -> turso_core::Result<Completion> {
        let file = self.inner.clone();
        let c = completion.clone();
        self.queue
            .reads
            .lock()
            .unwrap()
            .push_back(Box::new(move || file.pread(pos, c).map(drop)));
        Ok(completion)
    }

    fn pwrite(
        &self,
        pos: u64,
        buffer: Arc<Buffer>,
        completion: Completion,
    ) -> turso_core::Result<Completion> {
        let file = self.inner.clone();
        let c = completion.clone();
        self.queue
            .writes
            .lock()
            .unwrap()
            .push_back(Box::new(move || file.pwrite(pos, buffer, c).map(drop)));
        Ok(completion)
    }

    fn pwritev(
        &self,
        pos: u64,
        buffers: Vec<Arc<Buffer>>,
        completion: Completion,
    ) -> turso_core::Result<Completion> {
        let file = self.inner.clone();
        let c = completion.clone();
        self.queue
            .writes
            .lock()
            .unwrap()
            .push_back(Box::new(move || file.pwritev(pos, buffers, c).map(drop)));
        Ok(completion)
    }

    fn sync(
        &self,
        completion: Completion,
        sync_type: FileSyncType,
    ) -> turso_core::Result<Completion> {
        self.inner.sync(completion, sync_type)
    }

    fn size(&self) -> turso_core::Result<u64> {
        self.inner.size()
    }

    fn truncate(&self, len: u64, completion: Completion) -> turso_core::Result<Completion> {
        self.inner.truncate(len, completion)
    }
}
