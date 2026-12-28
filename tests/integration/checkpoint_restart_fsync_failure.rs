//! A `wal_checkpoint(RESTART)` whose database-file fsync fails.
//!
//! [`DurableIo`] keeps two images of each file: the live image in
//! [`turso_core::MemoryIO`], which reads see, and a durable image, which is
//! what survives a power loss. A write goes to the live image at once and to
//! the durable image only when a later fsync of the same file succeeds.
//!
//! The test can make one fsync of the database file fail. With `fsyncgate`
//! set, the failed fsync also discards the writes that were not yet synced, as
//! Linux can do: the kernel marks the dirty pages clean and never writes them.
//! Without it, the writes stay pending and a later successful fsync makes them
//! durable.
//!
//! A power loss writes the durable images to a directory and opens them again.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use turso_core::{
    io::FileSyncType, Buffer, Clock, Completion, CompletionError, ConnectOpts, Connection,
    Database, DatabaseOpts, File, MonotonicInstant, OpenFlags, SessionRole, WallClockInstant, IO,
};
use turso_sqlite::SqliteDialect;

enum PendingOp {
    Write { pos: u64, data: Vec<u8> },
    Truncate { len: u64 },
}

#[derive(Default)]
struct FileImage {
    durable: Vec<u8>,
    pending: Vec<PendingOp>,
}

impl FileImage {
    fn persist_pending(&mut self) {
        for op in self.pending.drain(..) {
            match op {
                PendingOp::Write { pos, data } => {
                    let end = pos as usize + data.len();
                    if self.durable.len() < end {
                        self.durable.resize(end, 0);
                    }
                    self.durable[pos as usize..end].copy_from_slice(&data);
                }
                PendingOp::Truncate { len } => self.durable.truncate(len as usize),
            }
        }
    }
}

#[derive(Default)]
struct DiskState {
    files: HashMap<String, FileImage>,
    /// The next fsync of this path fails.
    fail_next_sync: Option<String>,
    fsyncgate: bool,
    failed_syncs: usize,
}

struct DurableIo {
    inner: Arc<dyn IO>,
    state: Arc<Mutex<DiskState>>,
}

impl DurableIo {
    fn new(fsyncgate: bool) -> Self {
        Self {
            inner: Arc::new(turso_core::MemoryIO::new()),
            state: Arc::new(Mutex::new(DiskState {
                fsyncgate,
                ..Default::default()
            })),
        }
    }

    fn fail_next_sync(&self, path: &str) {
        self.state.lock().unwrap().fail_next_sync = Some(path.to_string());
    }

    fn failed_syncs(&self) -> usize {
        self.state.lock().unwrap().failed_syncs
    }

    /// Writes the durable images to a new directory and opens the database
    /// there.
    fn power_loss(&self, db_path: &str) -> anyhow::Result<(tempfile::TempDir, Arc<Connection>)> {
        let dir = tempfile::TempDir::new()?;
        let state = self.state.lock().unwrap();
        for suffix in ["", "-wal"] {
            if let Some(image) = state.files.get(&format!("{db_path}{suffix}")) {
                std::fs::write(
                    dir.path().join(format!("recovered.db{suffix}")),
                    &image.durable,
                )?;
            }
        }
        let db = Database::open_file(
            Arc::new(turso_core::PlatformIO::new()?),
            dir.path().join("recovered.db").to_str().unwrap(),
            Arc::new(SqliteDialect),
        )?;
        let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
        Ok((dir, conn))
    }
}

impl Clock for DurableIo {
    fn current_time_monotonic(&self) -> MonotonicInstant {
        self.inner.current_time_monotonic()
    }
    fn current_time_wall_clock(&self) -> WallClockInstant {
        self.inner.current_time_wall_clock()
    }
}

impl IO for DurableIo {
    fn open_file(
        &self,
        path: &str,
        flags: OpenFlags,
        direct: bool,
    ) -> turso_core::Result<Arc<dyn File>> {
        let inner = self.inner.open_file(path, flags, direct)?;
        self.state
            .lock()
            .unwrap()
            .files
            .entry(path.to_string())
            .or_default();
        Ok(Arc::new(DurableFile {
            inner,
            path: path.to_string(),
            state: self.state.clone(),
        }))
    }
    fn remove_file(&self, path: &str) -> turso_core::Result<()> {
        self.state.lock().unwrap().files.remove(path);
        self.inner.remove_file(path)
    }
    fn step(&self) -> turso_core::Result<()> {
        self.inner.step()
    }
    fn cancel(&self, completions: &[Completion]) -> turso_core::Result<()> {
        self.inner.cancel(completions)
    }
    fn drain_completions(&self, completions: &[Completion]) -> turso_core::Result<()> {
        self.inner.drain_completions(completions)
    }
    fn file_id(&self, path: &str) -> turso_core::Result<turso_core::io::FileId> {
        self.inner.file_id(path)
    }
    fn fill_bytes(&self, dest: &mut [u8]) {
        self.inner.fill_bytes(dest)
    }
    fn generate_random_number(&self) -> i64 {
        self.inner.generate_random_number()
    }
}

struct DurableFile {
    inner: Arc<dyn File>,
    path: String,
    state: Arc<Mutex<DiskState>>,
}

// `pwritev` is not implemented so that the default `File::pwritev` splits it
// into `pwrite` calls, which record each write.
impl File for DurableFile {
    fn lock_file(&self, exclusive: bool) -> turso_core::Result<()> {
        self.inner.lock_file(exclusive)
    }
    fn unlock_file(&self) -> turso_core::Result<()> {
        self.inner.unlock_file()
    }
    fn pread(&self, pos: u64, c: Completion) -> turso_core::Result<Completion> {
        self.inner.pread(pos, c)
    }
    fn pwrite(
        &self,
        pos: u64,
        buffer: Arc<Buffer>,
        c: Completion,
    ) -> turso_core::Result<Completion> {
        let data = buffer.as_slice().to_vec();
        self.state
            .lock()
            .unwrap()
            .files
            .get_mut(&self.path)
            .unwrap()
            .pending
            .push(PendingOp::Write { pos, data });
        self.inner.pwrite(pos, buffer, c)
    }
    fn sync(&self, c: Completion, sync_type: FileSyncType) -> turso_core::Result<Completion> {
        let mut state = self.state.lock().unwrap();
        if state.fail_next_sync.as_deref() == Some(self.path.as_str()) {
            state.fail_next_sync = None;
            state.failed_syncs += 1;
            if state.fsyncgate {
                state.files.get_mut(&self.path).unwrap().pending.clear();
            }
            drop(state);
            c.error(CompletionError::IOError(
                std::io::ErrorKind::Other,
                "injected fsync failure",
            ));
            return Ok(c);
        }
        state.files.get_mut(&self.path).unwrap().persist_pending();
        drop(state);
        self.inner.sync(c, sync_type)
    }
    fn truncate(&self, len: u64, c: Completion) -> turso_core::Result<Completion> {
        self.state
            .lock()
            .unwrap()
            .files
            .get_mut(&self.path)
            .unwrap()
            .pending
            .push(PendingOp::Truncate { len });
        self.inner.truncate(len, c)
    }
    fn size(&self) -> turso_core::Result<u64> {
        self.inner.size()
    }
}

#[derive(Clone, Copy, Debug)]
enum Fault {
    /// No fsync fails.
    None,
    /// The DB fsync of the RESTART checkpoint fails; the dirty data stays.
    FailKeepDirty,
    /// The DB fsync of the RESTART checkpoint fails; the dirty data is lost.
    FailFsyncgate,
}

const ROWS: i64 = 50;

/// Runs the scenario and returns the row count after the power loss, or the
/// error that reading the recovered database gave.
fn run_scenario(
    mode: &str,
    fault: Fault,
    later_db_sync: bool,
) -> anyhow::Result<Result<i64, String>> {
    // Databases opened on the same path share state in the process.
    let db_path = format!("checkpoint-restart-fsync-{mode}-{fault:?}-{later_db_sync}.db");
    let io = Arc::new(DurableIo::new(matches!(fault, Fault::FailFsyncgate)));
    let db = Database::open_file_with_flags(
        io.clone(),
        &db_path,
        OpenFlags::default(),
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    conn.execute("PRAGMA synchronous=FULL")?;
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")?;
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;

    // Many leaf pages, so that the last commit does not rewrite most of them.
    let value = "x".repeat(1000);
    conn.execute("BEGIN")?;
    for i in 0..ROWS {
        conn.execute(format!("INSERT INTO t VALUES({i}, '{value}')"))?;
    }
    conn.execute("COMMIT")?;

    if !matches!(fault, Fault::None) {
        io.fail_next_sync(&db_path);
    }
    let checkpoint = conn.execute(format!("PRAGMA wal_checkpoint({mode})"));
    if matches!(fault, Fault::None) {
        checkpoint?;
    } else {
        assert_eq!(io.failed_syncs(), 1, "the DB fsync was not reached");
        assert!(checkpoint.is_err(), "checkpoint hid the fsync failure");
    }

    conn.execute(format!("INSERT INTO t VALUES({ROWS}, 'last')"))?;
    if later_db_sync {
        conn.execute("PRAGMA wal_checkpoint(PASSIVE)")?;
    }

    let (_dir, recovered) = io.power_loss(&db_path)?;
    let mut count = None;
    let result = recovered
        .prepare("SELECT count(*) FROM t")
        .and_then(|mut stmt| {
            stmt.run_with_row_callback(|row| {
                count = Some(row.get::<i64>(0)?);
                Ok(())
            })
        });
    Ok(match result {
        Ok(()) => Ok(count.expect("count(*) returns a row")),
        Err(e) => Err(e.to_string()),
    })
}

#[test]
fn restart_checkpoint_no_fault_keeps_rows() -> anyhow::Result<()> {
    assert_eq!(run_scenario("RESTART", Fault::None, false)?, Ok(ROWS + 1));
    Ok(())
}

/// The DB fsync fails and the dirty pages stay; a later checkpoint fsyncs
/// them before the power loss.
#[test]
fn restart_checkpoint_fsync_failure_then_later_db_sync_keeps_rows() -> anyhow::Result<()> {
    assert_eq!(
        run_scenario("RESTART", Fault::FailKeepDirty, true)?,
        Ok(ROWS + 1)
    );
    Ok(())
}

/// The DB fsync fails and the dirty pages stay, but power is lost before any
/// later DB fsync. The rows committed before the checkpoint are only in the
/// WAL frames and the unsynced DB writes.
#[test]
fn restart_checkpoint_fsync_failure_then_power_loss_keeps_rows() -> anyhow::Result<()> {
    assert_eq!(
        run_scenario("RESTART", Fault::FailKeepDirty, false)?,
        Ok(ROWS + 1)
    );
    Ok(())
}

/// The DB fsync fails with fsyncgate semantics, so no later fsync can make
/// the backfilled pages durable.
#[test]
fn restart_checkpoint_fsyncgate_keeps_rows() -> anyhow::Result<()> {
    assert_eq!(
        run_scenario("RESTART", Fault::FailFsyncgate, true)?,
        Ok(ROWS + 1)
    );
    Ok(())
}

#[test]
fn truncate_checkpoint_fsyncgate_keeps_rows() -> anyhow::Result<()> {
    assert_eq!(
        run_scenario("TRUNCATE", Fault::FailFsyncgate, true)?,
        Ok(ROWS + 1)
    );
    Ok(())
}

/// A PASSIVE checkpoint does not restart the WAL, so the old frames stay
/// valid after the failed fsync.
#[test]
fn passive_checkpoint_fsyncgate_keeps_rows() -> anyhow::Result<()> {
    assert_eq!(
        run_scenario("PASSIVE", Fault::FailFsyncgate, true)?,
        Ok(ROWS + 1)
    );
    Ok(())
}
