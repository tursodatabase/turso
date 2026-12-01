use memmap2::{MmapMut, MmapOptions};
use rand::{Rng, RngCore};
use rand_chacha::ChaCha8Rng;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{File as StdFile, OpenOptions};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tracing::{debug, warn};
use turso_core::{
    Clock, Completion, CompletionError, File, IO, MonotonicInstant, OpenFlags, Result,
    WallClockInstant,
};

/// The message of the error that an injected fsync failure returns.
pub const INJECTED_FSYNC_FAILURE: &str = "injected fsync failure";

#[derive(Debug, Clone, Default)]
pub struct IOFaultConfig {
    /// Probability of a cosmic ray bit flip on write (0.0-1.0)
    pub cosmic_ray_probability: f64,
    /// Keep a durable image of each file under the unsynced writes, so that
    /// [`SimulatorIO::power_loss`] can drop the unsynced writes. A successful
    /// `sync` makes all writes and truncates of the file durable.
    pub track_durability: bool,
    /// Probability that a `sync` fails (0.0-1.0). Turns on `track_durability`.
    pub fsync_failure_probability: f64,
    /// Probability that a failed `sync` also drops the unsynced writes of the
    /// file, as Linux does after a writeback error ("fsyncgate"). Otherwise the
    /// writes stay dirty and a later `sync` can make them durable.
    pub fsyncgate_probability: f64,
}

impl IOFaultConfig {
    fn tracks_durability(&self) -> bool {
        self.track_durability || self.fsync_failure_probability > 0.0
    }
}

fn canonical_key(path: &str) -> String {
    std::fs::canonicalize(path)
        .map(|p| p.to_string_lossy().to_string())
        .unwrap_or_else(|_| path.to_string())
}

pub struct SimulatorIO {
    files: Mutex<Vec<(String, Arc<SimulatorFile>)>>,
    file_sizes: Arc<Mutex<HashMap<String, u64>>>,
    keep_files: bool,
    rng: Arc<Mutex<ChaCha8Rng>>,
    fault_config: IOFaultConfig,
    /// Inject fsync failures only when this is true. See
    /// [`SimulatorIO::set_fsync_faults_armed`].
    fsync_faults_armed: Arc<AtomicBool>,
    /// Simulated time in microseconds, incremented on each step
    time: AtomicU64,
    pending: PendingQueue,
}

impl SimulatorIO {
    pub fn new(keep_files: bool, rng: ChaCha8Rng, fault_config: IOFaultConfig) -> Self {
        debug!("SimulatorIO fault config: {:?}", fault_config);
        Self {
            files: Mutex::new(Vec::new()),
            file_sizes: Arc::new(Mutex::new(HashMap::new())),
            keep_files,
            rng: Arc::new(Mutex::new(rng)),
            fault_config,
            fsync_faults_armed: Arc::new(AtomicBool::new(true)),
            time: AtomicU64::new(0),
            pending: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub(crate) fn file_sizes(&self) -> Arc<Mutex<HashMap<String, u64>>> {
        self.file_sizes.clone()
    }

    /// Copy the bytes in each database file (`.db`, `-wal`, `-log`).
    /// Return `(suffix, bytes)` pairs sorted by suffix.
    pub(crate) fn db_file_bytes(&self) -> Vec<(String, Vec<u8>)> {
        let files = self.files.lock().unwrap();
        let mut file_bytes: Vec<(String, Vec<u8>)> = files
            .iter()
            .filter_map(|(path, file)| {
                let suffix = [".db", "-wal", "-log"]
                    .into_iter()
                    .find(|suffix| path.ends_with(suffix))?;
                let mmap = file.mmap.lock().unwrap();
                let actual_size = *file.size.lock().unwrap();
                Some((suffix.to_string(), mmap[..actual_size].to_vec()))
            })
            .collect();
        file_bytes.sort_by(|a, b| a.0.cmp(&b.0));
        file_bytes
    }

    /// Turn injected fsync failures on or off, for example while the
    /// simulator creates its schema.
    pub fn set_fsync_faults_armed(&self, armed: bool) {
        self.fsync_faults_armed.store(armed, Ordering::SeqCst);
    }

    /// Simulate a power loss: drop the pending completions and revert each file
    /// to its durable image. Each unsynced 512-byte sector survives with
    /// probability `keep_unsynced_probability` (torn writes). After the call,
    /// the result is the new durable image of each file.
    ///
    /// Drop all connections and the database before the call: their in-flight
    /// I/O never completes.
    pub fn power_loss(&self, keep_unsynced_probability: f64) {
        assert!(
            self.fault_config.tracks_durability(),
            "power loss needs IOFaultConfig::track_durability"
        );
        self.pending.lock().unwrap().clear();
        let files: Vec<_> = self
            .files
            .lock()
            .unwrap()
            .iter()
            .map(|(_, file)| file.clone())
            .collect();
        let mut rng = self.rng.lock().unwrap();
        for file in files {
            file.revert_to_durable(keep_unsynced_probability, &mut rng);
        }
    }

    /// Copy all database files to the output directory.
    /// Copy only the file bytes, not the unused space in the memory mapping.
    pub(crate) fn dump_files(&self, out_dir: &std::path::Path) -> anyhow::Result<()> {
        let files = self.files.lock().unwrap();

        for (path, file) in files.iter() {
            // Only dump database-related files
            if path.ends_with(".db") || path.ends_with("-wal") || path.ends_with("-log") {
                // Extract just the filename from the path
                let filename = std::path::Path::new(path)
                    .file_name()
                    .map(|s| s.to_string_lossy().to_string())
                    .unwrap_or_else(|| path.clone());

                let dest_path = out_dir.join(&filename);
                let mmap = file.mmap.lock().unwrap();
                let actual_size = *file.size.lock().unwrap();
                std::fs::write(&dest_path, &mmap[..actual_size])?;
                println!(
                    "Dumped {} ({} bytes) to {}",
                    path,
                    actual_size,
                    dest_path.display()
                );
            }
        }
        Ok(())
    }
}

impl Drop for SimulatorIO {
    fn drop(&mut self) {
        let files = self.files.lock().unwrap();
        let paths: HashSet<String> = files.iter().map(|(path, _)| path.clone()).collect();
        if !self.keep_files {
            for path in paths.iter() {
                let _ = std::fs::remove_file(path);
                {
                    let mut sizes = self.file_sizes.lock().unwrap();
                    sizes.remove(path);
                }
            }
        } else {
            for path in paths.iter() {
                println!("Keeping file: {path}");
            }
        }
    }
}

impl Clock for SimulatorIO {
    fn current_time_monotonic(&self) -> MonotonicInstant {
        MonotonicInstant::now()
    }

    fn current_time_wall_clock(&self) -> WallClockInstant {
        let micros = self.time.load(Ordering::Relaxed);
        WallClockInstant {
            secs: (micros / 1_000_000) as i64,
            micros: (micros % 1_000_000) as u32,
        }
    }
}

impl IO for SimulatorIO {
    fn sleep(&self, duration: std::time::Duration) {
        self.time
            .fetch_add(duration.as_micros() as u64, Ordering::SeqCst);
    }
    fn open_file(&self, path: &str, _flags: OpenFlags, _create_new: bool) -> Result<Arc<dyn File>> {
        let lookup_key = canonical_key(path);
        {
            let files = self.files.lock().unwrap();
            if let Some((_, file)) = files.iter().find(|f| f.0 == lookup_key) {
                return Ok(file.clone());
            }
        }

        let file = Arc::new(SimulatorFile::new(
            path,
            self.file_sizes.clone(),
            self.pending.clone(),
            self.fault_config.clone(),
            self.rng.clone(),
            self.fsync_faults_armed.clone(),
        ));
        let insert_key = canonical_key(path);

        let mut files = self.files.lock().unwrap();
        files.push((insert_key, file.clone()));

        Ok(file as Arc<dyn File>)
    }

    fn file_id(&self, path: &str) -> Result<turso_core::io::FileId> {
        Ok(turso_core::io::FileId::from_path_hash(path))
    }

    fn remove_file(&self, path: &str) -> Result<()> {
        let key = canonical_key(path);
        let mut files = self.files.lock().unwrap();
        files.retain(|(p, _)| p != &key);

        if !self.keep_files {
            let _ = std::fs::remove_file(path);
        }
        Ok(())
    }

    fn step(&self) -> Result<()> {
        // Complete any pending IO operations
        let mut pending = self.pending.lock().unwrap();
        for pc in pending.drain(..) {
            match pc.result {
                Ok(result) => pc.completion.complete(result),
                Err(error) => pc.completion.error(error),
            }
        }
        drop(pending);

        // Advance simulated time by 1ms per step
        self.time.fetch_add(1000, Ordering::Relaxed);

        // Inject cosmic ray faults with configured probability
        if self.fault_config.cosmic_ray_probability > 0.0 {
            let mut rng = self.rng.lock().unwrap();
            if rng.random::<f64>() < self.fault_config.cosmic_ray_probability {
                // Collect files that are still alive
                let open_files: Vec<_> = {
                    let files = self.files.lock().unwrap();
                    files
                        .iter()
                        .map(|(path, file)| (path.clone(), file.clone()))
                        .collect()
                };

                if !open_files.is_empty() {
                    let file_idx = rng.random_range(0..open_files.len());
                    let (path, file) = &open_files[file_idx];

                    // Get the actual file size (not the mmap size)
                    let file_size = *file.size.lock().unwrap();
                    if file_size > 0 {
                        // Pick a random offset within the actual file size
                        let byte_offset = rng.random_range(0..file_size);
                        let bit_idx = rng.random_range(0..8);

                        let mut mmap = file.mmap.lock().unwrap();
                        let old_byte = mmap[byte_offset];
                        mmap[byte_offset] ^= 1 << bit_idx;
                        println!(
                            "Cosmic ray! File: {} - Flipped bit {} at offset {} (0x{:02x} -> 0x{:02x})",
                            path, bit_idx, byte_offset, old_byte, mmap[byte_offset]
                        );
                    }
                }
            }
        }
        Ok(())
    }

    fn generate_random_number(&self) -> i64 {
        let mut rng = self.rng.lock().unwrap();
        rng.next_u64() as i64
    }

    fn fill_bytes(&self, dest: &mut [u8]) {
        let mut rng = self.rng.lock().unwrap();
        rng.fill_bytes(dest);
    }
}

struct PendingCompletion {
    completion: Completion,
    result: std::result::Result<i32, CompletionError>,
}
type PendingQueue = Arc<Mutex<Vec<PendingCompletion>>>;

const MAX_FILE_SIZE: usize = 1 << 33; // 8 GiB
/// A power loss keeps or drops unsynced data in units of this size.
const SECTOR_SIZE: usize = 512;
pub(crate) const FILE_SIZE_SOFT_LIMIT: u64 = 6 * (1 << 30); // 6 GiB (75% of MAX_FILE_SIZE)

#[cfg(windows)]
fn mark_sparse(file: &StdFile) -> std::io::Result<()> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::FALSE;
    use windows_sys::Win32::System::IO::DeviceIoControl;
    use windows_sys::Win32::System::Ioctl::FSCTL_SET_SPARSE;

    let mut bytes_returned = 0;
    // SAFETY: `file` owns a live handle, the optional input/output buffers are
    // null with zero lengths, and `bytes_returned` is writable for the call.
    let ok = unsafe {
        DeviceIoControl(
            file.as_raw_handle(),
            FSCTL_SET_SPARSE,
            std::ptr::null(),
            0,
            std::ptr::null_mut(),
            0,
            &mut bytes_returned,
            std::ptr::null_mut(),
        )
    };
    if ok == FALSE {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(())
    }
}

#[cfg(not(windows))]
fn mark_sparse(_file: &StdFile) -> std::io::Result<()> {
    Ok(())
}

/// The difference between the live image of a file and its durable image.
#[derive(Default)]
struct Durability {
    /// The durable bytes of each sector that changed after the last
    /// successful sync, keyed by sector index.
    undo: BTreeMap<usize, Box<[u8]>>,
    /// The file size at the last successful sync.
    durable_size: usize,
}

/// Lock order: `mmap`, then `size`, then `durability`.
struct SimulatorFile {
    mmap: Mutex<MmapMut>,
    size: Mutex<usize>,
    /// `Some` when the fault config tracks durability. Then the bytes of the
    /// mapping after `size` are zero.
    durability: Option<Mutex<Durability>>,
    fault_config: IOFaultConfig,
    rng: Arc<Mutex<ChaCha8Rng>>,
    fsync_faults_armed: Arc<AtomicBool>,
    file_sizes: Arc<Mutex<HashMap<String, u64>>>,
    path: String,
    _file: StdFile,
    pending: PendingQueue,
}

impl SimulatorFile {
    fn new(
        file_path: &str,
        file_sizes: Arc<Mutex<HashMap<String, u64>>>,
        pending: PendingQueue,
        fault_config: IOFaultConfig,
        rng: Arc<Mutex<ChaCha8Rng>>,
        fsync_faults_armed: Arc<AtomicBool>,
    ) -> Self {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(file_path)
            .unwrap_or_else(|e| panic!("Failed to create file {file_path}: {e}"));

        if let Err(error) = mark_sparse(&file) {
            warn!(%error, %file_path, "failed to mark simulator file as sparse");
        }
        file.set_len(MAX_FILE_SIZE as u64)
            .unwrap_or_else(|e| panic!("Failed to truncate file {file_path}: {e}"));

        let mmap = unsafe {
            MmapOptions::new()
                .len(MAX_FILE_SIZE)
                .map_mut(&file)
                .unwrap_or_else(|e| panic!("mmap failed for file {file_path}: {e}"))
        };

        {
            let mut sizes = file_sizes.lock().unwrap();
            sizes.insert(file_path.to_string(), 0);
        }

        Self {
            mmap: Mutex::new(mmap),
            size: Mutex::new(0),
            durability: fault_config
                .tracks_durability()
                .then(|| Mutex::new(Durability::default())),
            fault_config,
            rng,
            fsync_faults_armed,
            file_sizes,
            path: file_path.to_string(),
            _file: file,
            pending,
        }
    }
}

impl SimulatorFile {
    /// Save the durable bytes of each sector in `[start, end)` before the
    /// first change after the last successful sync.
    fn save_undo(&self, mmap: &MmapMut, start: usize, end: usize) {
        let Some(durability) = &self.durability else {
            return;
        };
        if start >= end {
            return;
        }
        let mut durability = durability.lock().unwrap();
        for sector in start / SECTOR_SIZE..end.div_ceil(SECTOR_SIZE) {
            let offset = sector * SECTOR_SIZE;
            durability
                .undo
                .entry(sector)
                .or_insert_with(|| mmap[offset..offset + SECTOR_SIZE].into());
        }
    }

    fn set_size(&self, size: &mut usize, new_size: usize) {
        *size = new_size;
        self.file_sizes
            .lock()
            .unwrap()
            .insert(self.path.clone(), new_size as u64);
    }

    /// Make the live image durable.
    fn mark_durable(&self) {
        let size = self.size.lock().unwrap();
        if let Some(durability) = &self.durability {
            let mut durability = durability.lock().unwrap();
            durability.undo.clear();
            durability.durable_size = *size;
        }
    }

    /// Revert the file to its durable image. Each unsynced sector survives
    /// with probability `keep_probability`; the RNG is used only when
    /// `keep_probability > 0`. The result becomes the new durable image.
    fn revert_to_durable(&self, keep_probability: f64, rng: &mut ChaCha8Rng) {
        let Some(durability) = &self.durability else {
            return;
        };
        let mut mmap = self.mmap.lock().unwrap();
        let mut size = self.size.lock().unwrap();
        let mut durability = durability.lock().unwrap();
        let live_size = *size;
        let mut new_size = durability.durable_size;
        let mut high = live_size.max(durability.durable_size);
        let undo = std::mem::take(&mut durability.undo);
        for (sector, bytes) in undo {
            let offset = sector * SECTOR_SIZE;
            high = high.max(offset + SECTOR_SIZE);
            let keep = keep_probability > 0.0 && rng.random_bool(keep_probability);
            if keep && offset < live_size {
                new_size = new_size.max((offset + SECTOR_SIZE).min(live_size));
            } else {
                mmap[offset..offset + SECTOR_SIZE].copy_from_slice(&bytes);
            }
        }
        // A kept sector can extend the file over a dropped sector. The dropped
        // sector gets its durable bytes back, which are zero after the
        // durable size, so the gap reads as zero, as on a real disk.
        if new_size < high {
            mmap[new_size..high].fill(0);
        }
        durability.durable_size = new_size;
        drop(durability);
        self.set_size(&mut size, new_size);
    }
}

impl SimulatorFile {
    /// Drop the unsynced bytes after a failed fsync (fsyncgate). The kernel
    /// keeps the file size in memory, so the live size does not change.
    fn drop_dirty_data(&self, rng: &mut ChaCha8Rng) {
        let live_size = *self.size.lock().unwrap();
        self.revert_to_durable(0.0, rng);
        let mut mmap = self.mmap.lock().unwrap();
        let mut size = self.size.lock().unwrap();
        if live_size < *size {
            // The truncate is not durable: a power loss restores these bytes.
            self.save_undo(&mmap, live_size, *size);
            mmap[live_size..*size].fill(0);
        }
        self.set_size(&mut size, live_size);
    }
}

impl Drop for SimulatorFile {
    fn drop(&mut self) {}
}

unsafe impl Send for SimulatorFile {}
unsafe impl Sync for SimulatorFile {}

impl File for SimulatorFile {
    fn pread(&self, pos: u64, c: Completion) -> Result<Completion> {
        let pos = pos as usize;
        let read_completion = c.as_read();
        let buffer = read_completion.buf_arc();
        let len = buffer.len();

        let result = if pos + len <= MAX_FILE_SIZE {
            let mmap = self.mmap.lock().unwrap();
            buffer.as_mut_slice().copy_from_slice(&mmap[pos..pos + len]);
            len as i32
        } else {
            0
        };
        self.pending.lock().unwrap().push(PendingCompletion {
            completion: c.clone(),
            result: Ok(result),
        });
        Ok(c)
    }

    fn pwrite(
        &self,
        pos: u64,
        buffer: Arc<turso_core::Buffer>,
        c: Completion,
    ) -> Result<Completion> {
        let pos = pos as usize;
        let len = buffer.len();

        let result = if pos + len <= MAX_FILE_SIZE {
            let mut mmap = self.mmap.lock().unwrap();
            self.save_undo(&mmap, pos, pos + len);
            mmap[pos..pos + len].copy_from_slice(buffer.as_slice());
            let mut size = self.size.lock().unwrap();
            if pos + len > *size {
                self.set_size(&mut size, pos + len);
            }
            len as i32
        } else {
            0
        };
        self.pending.lock().unwrap().push(PendingCompletion {
            completion: c.clone(),
            result: Ok(result),
        });
        Ok(c)
    }

    fn pwritev(
        &self,
        pos: u64,
        buffers: Vec<Arc<turso_core::Buffer>>,
        c: Completion,
    ) -> Result<Completion> {
        let mut offset = pos as usize;
        let mut total_written = 0;

        let mut mmap = self.mmap.lock().unwrap();
        {
            let total_len: usize = buffers.iter().map(|buffer| buffer.len()).sum();
            let end = (offset + total_len).min(MAX_FILE_SIZE);
            self.save_undo(&mmap, offset, end);
            for buffer in buffers {
                let len = buffer.len();
                if offset + len <= MAX_FILE_SIZE {
                    mmap[offset..offset + len].copy_from_slice(buffer.as_slice());
                    offset += len;
                    total_written += len;
                } else {
                    break;
                }
            }
        }

        // Update the file size if we wrote beyond the current size
        if total_written > 0 {
            let mut size = self.size.lock().unwrap();
            let end_pos = (pos as usize) + total_written;
            if end_pos > *size {
                self.set_size(&mut size, end_pos);
            }
        }
        drop(mmap);

        self.pending.lock().unwrap().push(PendingCompletion {
            completion: c.clone(),
            result: Ok(total_written as i32),
        });
        Ok(c)
    }

    fn sync(&self, c: Completion, _sync_type: turso_core::io::FileSyncType) -> Result<Completion> {
        let failure_probability = self.fault_config.fsync_failure_probability;
        let result =
            if failure_probability > 0.0 && self.fsync_faults_armed.load(Ordering::SeqCst) && {
                let mut rng = self.rng.lock().unwrap();
                rng.random_bool(failure_probability)
            } {
                let mut rng = self.rng.lock().unwrap();
                let gate_probability = self.fault_config.fsyncgate_probability;
                if gate_probability > 0.0 && rng.random_bool(gate_probability) {
                    println!("Injected fsync failure on {}: drop dirty data", self.path);
                    self.drop_dirty_data(&mut rng);
                } else {
                    println!("Injected fsync failure on {}: keep dirty data", self.path);
                }
                Err(CompletionError::IOError(
                    std::io::ErrorKind::Other,
                    INJECTED_FSYNC_FAILURE,
                ))
            } else {
                self.mark_durable();
                Ok(0)
            };
        self.pending.lock().unwrap().push(PendingCompletion {
            completion: c.clone(),
            result,
        });
        Ok(c)
    }

    fn truncate(&self, len: u64, c: Completion) -> Result<Completion> {
        let len = len as usize;
        let mut mmap = self.mmap.lock().unwrap();
        let mut size = self.size.lock().unwrap();
        if self.durability.is_some() && len < *size {
            self.save_undo(&mmap, len, *size);
            let end = *size;
            mmap[len..end].fill(0);
        }
        self.set_size(&mut size, len);
        drop(size);
        drop(mmap);
        self.pending.lock().unwrap().push(PendingCompletion {
            completion: c.clone(),
            result: Ok(0),
        });
        Ok(c)
    }

    fn lock_file(&self, _exclusive: bool) -> Result<()> {
        // No-op for memory files
        Ok(())
    }

    fn unlock_file(&self) -> Result<()> {
        // No-op for memory files
        Ok(())
    }

    fn size(&self) -> Result<u64> {
        Ok(*self.size.lock().unwrap() as u64)
    }
}

#[cfg(test)]
mod tests {
    use rand::SeedableRng;

    use super::*;

    fn durable_io(fault_config: IOFaultConfig) -> (tempfile::TempDir, SimulatorIO, Arc<dyn File>) {
        let directory = tempfile::tempdir().unwrap();
        let io = SimulatorIO::new(false, ChaCha8Rng::seed_from_u64(1), fault_config);
        let path = directory.path().join("durable.db");
        let file = io
            .open_file(path.to_str().unwrap(), OpenFlags::default(), false)
            .unwrap();
        (directory, io, file)
    }

    fn write(io: &SimulatorIO, file: &Arc<dyn File>, pos: u64, bytes: &[u8]) {
        let buffer = Arc::new(turso_core::Buffer::new_temporary(bytes.len()));
        buffer.as_mut_slice().copy_from_slice(bytes);
        let c = file
            .pwrite(pos, buffer, Completion::new_write(|_| {}))
            .unwrap();
        io.step().unwrap();
        assert!(c.succeeded());
    }

    fn sync(io: &SimulatorIO, file: &Arc<dyn File>) -> bool {
        let c = file
            .sync(
                Completion::new_sync(|_| {}),
                turso_core::io::FileSyncType::Fsync,
            )
            .unwrap();
        io.step().unwrap();
        c.succeeded()
    }

    fn read_all(io: &SimulatorIO) -> Vec<u8> {
        io.db_file_bytes().remove(0).1
    }

    fn tracking() -> IOFaultConfig {
        IOFaultConfig {
            track_durability: true,
            ..Default::default()
        }
    }

    #[test]
    fn power_loss_drops_writes_after_the_last_sync() {
        let (_dir, io, file) = durable_io(tracking());
        write(&io, &file, 0, &[1; 1024]);
        assert!(sync(&io, &file));
        write(&io, &file, 512, &[2; 1024]);
        io.power_loss(0.0);
        assert_eq!(read_all(&io), vec![1; 1024]);
        // A write after the power loss does not show the dropped bytes.
        write(&io, &file, 2048, &[3; 1]);
        let bytes = read_all(&io);
        assert_eq!(bytes.len(), 2049);
        assert!(bytes[1024..2048].iter().all(|b| *b == 0));
    }

    #[test]
    fn power_loss_reverts_an_unsynced_truncate() {
        let (_dir, io, file) = durable_io(tracking());
        write(&io, &file, 0, &[1; 2048]);
        assert!(sync(&io, &file));
        let c = file.truncate(100, Completion::new_trunc(|_| {})).unwrap();
        io.step().unwrap();
        assert!(c.succeeded());
        assert_eq!(read_all(&io).len(), 100);
        io.power_loss(0.0);
        assert_eq!(read_all(&io), vec![1; 2048]);
    }

    #[test]
    fn power_loss_keeps_all_unsynced_sectors_with_probability_one() {
        let (_dir, io, file) = durable_io(tracking());
        write(&io, &file, 0, &[1; 512]);
        assert!(sync(&io, &file));
        write(&io, &file, 0, &[2; 1500]);
        io.power_loss(1.0);
        assert_eq!(read_all(&io), vec![2; 1500]);
    }

    #[test]
    fn failed_fsync_keeps_or_drops_dirty_data() {
        for (gate, expected) in [(0.0, vec![2; 512]), (1.0, vec![1; 512])] {
            let (_dir, io, file) = durable_io(IOFaultConfig {
                fsync_failure_probability: 1.0,
                fsyncgate_probability: gate,
                ..Default::default()
            });
            io.set_fsync_faults_armed(false);
            write(&io, &file, 0, &[1; 512]);
            assert!(sync(&io, &file));
            io.set_fsync_faults_armed(true);
            write(&io, &file, 0, &[2; 512]);
            assert!(!sync(&io, &file));
            assert_eq!(read_all(&io), expected);
            // The live size does not change after a failed fsync.
            let c = file.truncate(0, Completion::new_trunc(|_| {})).unwrap();
            io.step().unwrap();
            assert!(c.succeeded());
            io.set_fsync_faults_armed(true);
            assert!(!sync(&io, &file));
            assert_eq!(file.size().unwrap(), 0);
            write(&io, &file, 0, &expected);
            // Without fsyncgate, a later successful sync makes the data durable.
            io.set_fsync_faults_armed(false);
            assert!(sync(&io, &file));
            io.power_loss(0.0);
            assert_eq!(read_all(&io), expected);
        }
    }

    #[test]
    fn file_copies_and_dumps_keep_bytes_when_paths_contain_dot() {
        let directory = tempfile::tempdir().unwrap();
        let output = tempfile::tempdir().unwrap();
        let io = SimulatorIO::new(
            false,
            ChaCha8Rng::seed_from_u64(1),
            IOFaultConfig::default(),
        );
        let expected = vec![
            ("-log".to_string(), vec![7, 8, 9]),
            ("-wal".to_string(), vec![4, 5]),
            (".db".to_string(), vec![1, 2, 3, 4]),
        ];
        for (suffix, bytes) in &expected {
            let name = if suffix == ".db" {
                "snapshot.db".to_string()
            } else {
                format!("snapshot.db{suffix}")
            };
            let path = directory.path().join(".").join(name);
            let path = path.to_str().unwrap();
            let file = io.open_file(path, OpenFlags::default(), false).unwrap();
            assert_ne!(canonical_key(path), path);
            let buffer = Arc::new(turso_core::Buffer::new_temporary(bytes.len()));
            buffer.as_mut_slice().copy_from_slice(bytes);
            let completion = file
                .pwrite(0, buffer, Completion::new_write(|_| {}))
                .unwrap();
            io.step().unwrap();
            assert!(completion.succeeded());
        }

        assert_eq!(io.db_file_bytes(), expected);
        io.dump_files(output.path()).unwrap();
        for (suffix, bytes) in expected {
            let name = if suffix == ".db" {
                "snapshot.db".to_string()
            } else {
                format!("snapshot.db{suffix}")
            };
            assert_eq!(std::fs::read(output.path().join(name)).unwrap(), bytes);
        }
    }
}
