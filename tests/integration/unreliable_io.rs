//! A test IO that simulates unreliable storage: the bytes actually on disk
//! can lag behind what the process has written.
//!
//! Real storage only guarantees a write after an fsync of its file; until
//! then the write sits in the OS page cache and may or may not reach the
//! platter. This module tracks that gap for every file: reads and the live
//! database always see all writes (the page-cache view), but each write
//! stays volatile until the next fsync of its file promotes it to durable.
//!
//! A test can then materialize the disk image each kind of failure leaves
//! behind:
//!
//! - Process crash: the OS and its page cache survive, so no write is lost.
//!   Just reopen the database on the same [`UnreliableIo`].
//! - Power loss or kernel crash, strictest outcome: only fsync-acknowledged
//!   bytes survive; every unsynced write is lost.
//!   [`UnreliableIo::durable_files`] returns that image for every file.
//! - Power loss during a specific file's fsync, with torn writeback: arm it
//!   with [`UnreliableIo::arm_crash_on_sync`] and collect
//!   [`UnreliableIo::take_crash_snapshot`]. An arbitrary (alternating)
//!   subset of the target file's unsynced writes survives and all other
//!   files keep only their durable bytes — also a legal outcome, because
//!   the kernel may write back some dirty pages while others never reach
//!   the platter. [`CrashSnapshot::image_keeping`] builds the image for any
//!   other subset.
//! - Power loss with writeback that differs per file: no fsync orders two
//!   files, so the OS may write back all unsynced writes of one file and
//!   none of another. [`UnreliableIo::crash_keeping_unsynced_and_recover`]
//!   opens that image.
//!
//! To reopen a database on a materialized post-crash image, write each
//! file's bytes to disk and open with the regular platform IO.
//! [`UnreliableIo::crash_now_and_recover`] does this for the strictest
//! outcome, and [`UnreliableIo::recover_image`] for any image.
//!
//! [`UnreliableIo::fail_next_sync`] and [`UnreliableIo::fail_next_read`]
//! inject fsync and read errors. Other kinds of storage misbehavior tests
//! need, such as injected write errors, belong in this module too.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use turso_core::{
    io::FileSyncType, Buffer, Clock, Completion, CompletionError, ConnectOpts, Connection,
    Database, DatabaseOpts, EncryptionKey, EncryptionOpts, File, LimboError, OpenFlags,
    OpenOptions, PlatformIO, SessionRole, IO,
};
use turso_sqlite::SqliteDialect;

/// A single not-yet-durable file mutation.
enum UnsyncedOp {
    Write { pos: usize, data: Vec<u8> },
    Truncate { len: usize },
}

impl UnsyncedOp {
    fn apply(&self, image: &mut Vec<u8>) {
        match self {
            UnsyncedOp::Write { pos, data } => write_at(image, *pos, data),
            UnsyncedOp::Truncate { len } => {
                image.resize(*len, 0);
            }
        }
    }
}

fn write_at(image: &mut Vec<u8>, pos: usize, data: &[u8]) {
    let end = pos + data.len();
    if image.len() < end {
        image.resize(end, 0);
    }
    image[pos..end].copy_from_slice(data);
}

#[derive(Default)]
struct FileShadow {
    /// Bytes guaranteed to be on stable storage (covered by an fsync).
    durable: Vec<u8>,
    /// Writes/truncates issued since the last fsync, in submission order.
    unsynced: Vec<UnsyncedOp>,
}

impl FileShadow {
    fn promote_all(&mut self) {
        for op in self.unsynced.drain(..) {
            op.apply(&mut self.durable);
        }
    }
}

/// The captured post-crash disk state.
pub(crate) struct CrashSnapshot {
    /// Per-file disk image at the crash point, with every second unsynced
    /// write to the crash-target file on disk.
    pub(crate) files: HashMap<String, Vec<u8>>,
    /// Unsynced writes to the crash-target file that made it to disk.
    pub(crate) writes_persisted: usize,
    /// Unsynced writes to the crash-target file that were lost.
    pub(crate) writes_dropped: usize,
    /// The durable bytes of each file at the crash point.
    durable: HashMap<String, Vec<u8>>,
    crash_path: String,
    /// The unsynced writes to the crash-target file, in submission order.
    unsynced_writes: Vec<UnsyncedWrite>,
}

/// An unsynced write to the crash-target file of a [CrashSnapshot].
pub(crate) struct UnsyncedWrite {
    pub(crate) pos: usize,
    pub(crate) data: Vec<u8>,
}

impl UnsyncedWrite {
    pub(crate) fn range(&self) -> std::ops::Range<usize> {
        self.pos..self.pos + self.data.len()
    }
}

impl CrashSnapshot {
    /// The unsynced writes to the crash-target file, in submission order.
    pub(crate) fn unsynced_writes(&self) -> &[UnsyncedWrite] {
        &self.unsynced_writes
    }

    /// Splits each unsynced write to the crash-target file at the file
    /// offsets `first_boundary + k * boundary_step`, for example at WAL frame
    /// boundaries, so that an image can keep a part of one write: storage can
    /// persist a part of a write and lose the rest. `files` and the write
    /// counts then describe the split writes.
    pub(crate) fn split_unsynced_writes(&mut self, first_boundary: usize, boundary_step: usize) {
        assert!(boundary_step > 0, "the boundary step must not be zero");
        let mut split = Vec::with_capacity(self.unsynced_writes.len());
        for UnsyncedWrite { pos, data } in std::mem::take(&mut self.unsynced_writes) {
            let mut start = 0;
            while start < data.len() {
                let piece_pos = pos + start;
                let next_boundary = if piece_pos < first_boundary {
                    first_boundary
                } else {
                    first_boundary
                        + ((piece_pos - first_boundary) / boundary_step + 1) * boundary_step
                };
                let end = (next_boundary - pos).min(data.len());
                split.push(UnsyncedWrite {
                    pos: piece_pos,
                    data: data[start..end].to_vec(),
                });
                start = end;
            }
        }
        self.unsynced_writes = split;
        self.keep_every_second_write();
    }

    /// The disk image when, of the unsynced writes to the crash-target file,
    /// exactly those whose index `keep` accepts reached the disk. Power loss
    /// during the fsync can leave any such subset, because the kernel writes
    /// back dirty pages in any order.
    pub(crate) fn image_keeping(
        &self,
        mut keep: impl FnMut(usize) -> bool,
    ) -> HashMap<String, Vec<u8>> {
        let mut images = self.durable.clone();
        let image = images.entry(self.crash_path.clone()).or_default();
        for (index, write) in self.unsynced_writes.iter().enumerate() {
            if keep(index) {
                write_at(image, write.pos, &write.data);
            }
        }
        images
    }

    fn keep_every_second_write(&mut self) {
        self.files = self.image_keeping(|index| index % 2 == 0);
        self.writes_persisted = self.unsynced_writes.len().div_ceil(2);
        self.writes_dropped = self.unsynced_writes.len() / 2;
    }
}

struct UnreliableIoState {
    files: Mutex<HashMap<String, Arc<Mutex<FileShadow>>>>,
    /// When set, the next fsync of this file (with pending writes) is the
    /// simulated power-loss point.
    armed_path: Mutex<Option<String>>,
    snapshot: Mutex<Option<CrashSnapshot>>,
    /// When set, the next fsync of this file fails or is aborted and makes
    /// none of its writes durable.
    failing_sync: Mutex<Option<(String, SyncFailure)>>,
    /// The fsync that the next `step` fails and its error, for
    /// [`SyncFailure::Deferred`] and [`SyncFailure::Aborted`].
    deferred_sync_failure: Mutex<Option<(Completion, CompletionError)>>,
    /// When set, the next read of this file fails when the read is issued.
    failing_read: Mutex<Option<String>>,
}

/// How an injected fsync failure reaches the caller.
#[derive(Clone, Copy, Debug)]
pub(crate) enum SyncFailure {
    /// The fsync fails its completion before `File::sync` returns.
    Completion,
    /// The fsync fails its completion at the next `IO::step`, as with io_uring.
    Deferred,
    /// The fsync completion is aborted at the next `IO::step`, as when
    /// `IO::cancel` runs before the fsync reports a result.
    Aborted,
    /// `File::sync` returns the error, as with UnixIO, WindowsIO and GenericIO.
    Returned,
    /// `File::sync` returns an error that is not an I/O error, as with a VFS
    /// extension.
    ReturnedByVfs,
}

impl UnreliableIoState {
    /// Builds the post-crash disk image: durable bytes everywhere, plus an
    /// alternating subset of the unsynced writes to the crash-target file
    /// (torn writeback), and none of the unsynced writes to any other file.
    /// Unsynced truncates of the crash-target file are lost too.
    fn build_crash_snapshot(&self, crash_path: &str) -> CrashSnapshot {
        let files = self.files.lock().unwrap();
        let mut durable = HashMap::new();
        let mut unsynced_writes = Vec::new();
        for (path, shadow) in files.iter() {
            let shadow = shadow.lock().unwrap();
            durable.insert(path.clone(), shadow.durable.clone());
            if path == crash_path {
                for op in &shadow.unsynced {
                    if let UnsyncedOp::Write { pos, data } = op {
                        unsynced_writes.push(UnsyncedWrite {
                            pos: *pos,
                            data: data.clone(),
                        });
                    }
                }
            }
        }
        let mut snapshot = CrashSnapshot {
            files: HashMap::new(),
            writes_persisted: 0,
            writes_dropped: 0,
            durable,
            crash_path: crash_path.to_string(),
            unsynced_writes,
        };
        snapshot.keep_every_second_write();
        snapshot
    }
}

pub struct UnreliableIo {
    inner: Arc<dyn IO>,
    state: Arc<UnreliableIoState>,
}

impl Default for UnreliableIo {
    fn default() -> Self {
        Self::new()
    }
}

impl UnreliableIo {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(turso_core::MemoryIO::new()),
            state: Arc::new(UnreliableIoState {
                files: Mutex::new(HashMap::new()),
                armed_path: Mutex::new(None),
                snapshot: Mutex::new(None),
                failing_sync: Mutex::new(None),
                deferred_sync_failure: Mutex::new(None),
                failing_read: Mutex::new(None),
            }),
        }
    }

    /// Settle: pretend everything written so far reached stable storage
    /// (baseline state before the scenario under test).
    pub(crate) fn mark_all_durable(&self) {
        for shadow in self.state.files.lock().unwrap().values() {
            shadow.lock().unwrap().promote_all();
        }
    }

    /// Arm the power-loss trigger: the next fsync of `path` that has
    /// pending (unsynced) writes captures the crash snapshot.
    pub(crate) fn arm_crash_on_sync(&self, path: &str) {
        *self.state.armed_path.lock().unwrap() = Some(path.to_string());
    }

    /// Makes the next fsync of `path` fail as `failure` says. The fsync makes
    /// none of the unsynced writes of the file durable.
    pub(crate) fn fail_next_sync(&self, path: &str, failure: SyncFailure) {
        *self.state.failing_sync.lock().unwrap() = Some((path.to_string(), failure));
    }

    /// Makes the next read of `path` fail: `File::pread` returns an I/O error.
    pub(crate) fn fail_next_read(&self, path: &str) {
        *self.state.failing_read.lock().unwrap() = Some(path.to_string());
    }

    /// Returns true when a read failure that [`Self::fail_next_read`] injected
    /// did not happen yet.
    pub(crate) fn read_failure_pending(&self) -> bool {
        self.state.failing_read.lock().unwrap().is_some()
    }

    pub(crate) fn take_crash_snapshot(&self) -> Option<CrashSnapshot> {
        self.state.snapshot.lock().unwrap().take()
    }

    /// Simulates a power loss at this exact moment (every unsynced write in every
    /// file is lost) and recovers the surviving image with a fresh database.
    /// The image has the database file, its WAL and its MVCC logical log.
    /// Returns the tempdir alongside the connection to keep the files alive.
    pub(crate) fn crash_now_and_recover(
        &self,
        db_path_sim: &str,
    ) -> anyhow::Result<(tempfile::TempDir, Arc<Connection>)> {
        Self::recover_image(
            &self.durable_files(),
            db_path_sim,
            DatabaseOpts::default(),
            None,
        )
    }

    /// Simulates a power loss in which the OS wrote back every unsynced write of
    /// the files whose path ends with one of `kept_suffixes`, and no unsynced
    /// write of the other files. Without an fsync, files have no write-back
    /// order between them, so this image is legal. Recovers the image with a
    /// fresh database that uses `db_opts`, the options the test wrote with.
    pub(crate) fn crash_keeping_unsynced_and_recover(
        &self,
        db_path_sim: &str,
        kept_suffixes: &[&str],
        db_opts: DatabaseOpts,
    ) -> anyhow::Result<(tempfile::TempDir, Arc<Connection>)> {
        Self::recover_image(
            &self.files_keeping_unsynced(kept_suffixes),
            db_path_sim,
            db_opts,
            None,
        )
    }

    /// Recovers the image `files` (for example [CrashSnapshot::files]) of the
    /// database at `db_path_sim` with a fresh database, as
    /// [Self::crash_now_and_recover] does, with the database options `db_opts`.
    /// `encryption` opens an encrypted database.
    pub(crate) fn recover_image(
        files: &HashMap<String, Vec<u8>>,
        db_path_sim: &str,
        mut db_opts: DatabaseOpts,
        encryption: Option<&EncryptionOpts>,
    ) -> anyhow::Result<(tempfile::TempDir, Arc<Connection>)> {
        let dir = tempfile::TempDir::new()?;
        let db_path = dir.path().join("recovered.db");
        std::fs::write(
            &db_path,
            files
                .get(db_path_sim)
                .map(Vec::as_slice)
                .unwrap_or_default(),
        )?;
        for suffix in ["-wal", "-log"] {
            if let Some(bytes) = files.get(&format!("{db_path_sim}{suffix}")) {
                std::fs::write(dir.path().join(format!("recovered.db{suffix}")), bytes)?;
            }
        }
        let mut options = OpenOptions::new(Arc::new(SqliteDialect));
        let mut key = None;
        if let Some(encryption) = encryption {
            db_opts = db_opts.with_encryption(true);
            options = options.encryption(Some(encryption.clone()));
            key = Some(EncryptionKey::from_hex_string(&encryption.hexkey)?);
        }
        let recovered_db = Database::open(
            Arc::new(PlatformIO::new()?),
            db_path.to_str().unwrap(),
            options.db_opts(db_opts),
        )?;
        let recovered = recovered_db
            .connect(ConnectOpts::new(SessionRole::Superuser).with_encryption_key(key))?;
        Ok((dir, recovered))
    }

    /// Simulate power loss right now: return, for each file, only the bytes
    /// that were fsync-acknowledged. Every unsynced write is lost.
    pub(crate) fn durable_files(&self) -> HashMap<String, Vec<u8>> {
        self.files_keeping_unsynced(&[])
    }

    /// The image of each file after a power loss: its durable bytes, plus all
    /// of its unsynced writes when its path ends with one of `kept_suffixes`.
    fn files_keeping_unsynced(&self, kept_suffixes: &[&str]) -> HashMap<String, Vec<u8>> {
        self.state
            .files
            .lock()
            .unwrap()
            .iter()
            .map(|(path, shadow)| {
                let shadow = shadow.lock().unwrap();
                let mut image = shadow.durable.clone();
                if kept_suffixes.iter().any(|suffix| path.ends_with(suffix)) {
                    for op in &shadow.unsynced {
                        op.apply(&mut image);
                    }
                }
                (path.clone(), image)
            })
            .collect()
    }

    /// True when `path` has writes not yet covered by a successful fsync.
    pub(crate) fn has_unsynced_writes(&self, path: &str) -> bool {
        self.state
            .files
            .lock()
            .unwrap()
            .get(path)
            .is_some_and(|shadow| !shadow.lock().unwrap().unsynced.is_empty())
    }
}

#[turso_macros::delegate(to = *self.inner)]
impl Clock for UnreliableIo {}

impl IO for UnreliableIo {
    fn open_file(
        &self,
        path: &str,
        flags: OpenFlags,
        direct: bool,
    ) -> turso_core::Result<Arc<dyn File>> {
        let inner = self.inner.open_file(path, flags, direct)?;
        let shadow = self
            .state
            .files
            .lock()
            .unwrap()
            .entry(path.to_string())
            .or_default()
            .clone();
        Ok(Arc::new(UnreliableFile {
            path: path.to_string(),
            inner,
            shadow,
            state: self.state.clone(),
        }))
    }

    fn remove_file(&self, path: &str) -> turso_core::Result<()> {
        self.state.files.lock().unwrap().remove(path);
        self.inner.remove_file(path)
    }

    fn step(&self) -> turso_core::Result<()> {
        if let Some((c, err)) = self.state.deferred_sync_failure.lock().unwrap().take() {
            c.error(err);
        }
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
        self.inner.fill_bytes(dest);
    }

    fn generate_random_number(&self) -> i64 {
        self.inner.generate_random_number()
    }
}

struct UnreliableFile {
    path: String,
    inner: Arc<dyn File>,
    shadow: Arc<Mutex<FileShadow>>,
    state: Arc<UnreliableIoState>,
}

impl File for UnreliableFile {
    fn lock_file(&self, exclusive: bool) -> turso_core::Result<()> {
        self.inner.lock_file(exclusive)
    }

    fn unlock_file(&self) -> turso_core::Result<()> {
        self.inner.unlock_file()
    }

    fn pread(&self, pos: u64, c: Completion) -> turso_core::Result<Completion> {
        if self
            .state
            .failing_read
            .lock()
            .unwrap()
            .take_if(|path| *path == self.path)
            .is_some()
        {
            return Err(LimboError::CompletionError(CompletionError::IOError(
                std::io::ErrorKind::Other,
                "injected read error",
            )));
        }
        self.inner.pread(pos, c)
    }

    fn pwrite(
        &self,
        pos: u64,
        buffer: Arc<Buffer>,
        c: Completion,
    ) -> turso_core::Result<Completion> {
        self.shadow
            .lock()
            .unwrap()
            .unsynced
            .push(UnsyncedOp::Write {
                pos: pos as usize,
                data: buffer.as_slice().to_vec(),
            });
        self.inner.pwrite(pos, buffer, c)
    }

    fn pwritev(
        &self,
        pos: u64,
        buffers: Vec<Arc<Buffer>>,
        c: Completion,
    ) -> turso_core::Result<Completion> {
        {
            let mut shadow = self.shadow.lock().unwrap();
            let mut off = pos as usize;
            for buffer in &buffers {
                shadow.unsynced.push(UnsyncedOp::Write {
                    pos: off,
                    data: buffer.as_slice().to_vec(),
                });
                off += buffer.len();
            }
        }
        self.inner.pwritev(pos, buffers, c)
    }

    fn sync(&self, c: Completion, sync_type: FileSyncType) -> turso_core::Result<Completion> {
        {
            let mut failing = self.state.failing_sync.lock().unwrap();
            if let Some((_, failure)) = failing.take_if(|(path, _)| *path == self.path) {
                let err =
                    CompletionError::IOError(std::io::ErrorKind::Other, "injected fsync error");
                return match failure {
                    SyncFailure::Completion => {
                        c.error(err);
                        Ok(c)
                    }
                    SyncFailure::Deferred => {
                        *self.state.deferred_sync_failure.lock().unwrap() = Some((c.clone(), err));
                        Ok(c)
                    }
                    SyncFailure::Aborted => {
                        *self.state.deferred_sync_failure.lock().unwrap() =
                            Some((c.clone(), CompletionError::Aborted));
                        Ok(c)
                    }
                    SyncFailure::Returned => Err(LimboError::CompletionError(err)),
                    SyncFailure::ReturnedByVfs => {
                        Err(LimboError::ExtensionError("sync failed".to_string()))
                    }
                };
            }
        }
        // Simulated power loss: crash while the armed file's fsync is in
        // flight, i.e. after its writes were submitted but before any of them
        // were made durable.
        let crash_here = {
            let armed = self.state.armed_path.lock().unwrap();
            armed.as_deref() == Some(self.path.as_str())
                && !self.shadow.lock().unwrap().unsynced.is_empty()
        };
        if crash_here {
            let mut snapshot = self.state.snapshot.lock().unwrap();
            if snapshot.is_none() {
                *snapshot = Some(self.state.build_crash_snapshot(&self.path));
            }
        }
        self.shadow.lock().unwrap().promote_all();
        self.inner.sync(c, sync_type)
    }

    fn truncate(&self, len: u64, c: Completion) -> turso_core::Result<Completion> {
        self.shadow
            .lock()
            .unwrap()
            .unsynced
            .push(UnsyncedOp::Truncate { len: len as usize });
        self.inner.truncate(len, c)
    }

    fn size(&self) -> turso_core::Result<u64> {
        self.inner.size()
    }
}
