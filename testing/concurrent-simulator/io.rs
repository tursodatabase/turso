use memmap2::{MmapMut, MmapOptions};
use rand::{Rng, RngCore};
use rand_chacha::ChaCha8Rng;
use std::collections::{HashMap, HashSet};
use std::fs::{File as StdFile, OpenOptions};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tracing::{debug, warn};
use turso_core::{
    Clock, Completion, CompletionError, File, IO, LimboError, MonotonicInstant, OpenFlags, Result,
    WallClockInstant,
};

#[derive(Debug, Clone, Default)]
pub struct IOFaultConfig {
    /// Probability of a cosmic ray bit flip on write (0.0-1.0)
    pub cosmic_ray_probability: f64,
    /// Injected read and write errors.
    pub(crate) io_errors: IOErrorConfig,
}

/// Probabilities of injected read and write errors.
#[derive(Debug, Clone)]
pub struct IOErrorConfig {
    /// Probability that a `pread` fails (0.0-1.0).
    pub read_error_probability: f64,
    /// Probability that a `pwrite` or `pwritev` fails (0.0-1.0). A failed write changes no bytes.
    pub write_error_probability: f64,
    /// Probability that a failed call returns `Err` when it is issued (0.0-1.0). Otherwise the
    /// call returns `Ok` and the error comes in the completion. The engine handles the two
    /// cases in different code.
    pub error_on_issue_probability: f64,
}

impl Default for IOErrorConfig {
    fn default() -> Self {
        Self {
            read_error_probability: 0.0,
            write_error_probability: 0.0,
            error_on_issue_probability: 0.5,
        }
    }
}

/// The `op` of an injected `CompletionError::IOError`. Whopper uses it to tell an injected
/// error from a real one.
const INJECTED_READ_ERROR: &str = "injected pread";
pub(crate) const INJECTED_WRITE_ERROR: &str = "injected pwrite";

/// True if `err` is an I/O error that `SimulatorIO` injected.
pub(crate) fn is_injected_io_error(err: &LimboError) -> bool {
    const INJECTED: [&str; 2] = [INJECTED_READ_ERROR, INJECTED_WRITE_ERROR];
    match err {
        LimboError::CompletionError(CompletionError::IOError(_, op)) => INJECTED.contains(op),
        // A checkpoint keeps only the text of the I/O error that stopped it.
        LimboError::CheckpointFailed(message) => INJECTED.iter().any(|op| message.contains(op)),
        _ => false,
    }
}

/// Decides which file calls fail. All files of one `SimulatorIO` share it, so one seed gives the
/// same faults.
struct IOErrorInjector {
    config: IOErrorConfig,
    rng: Mutex<ChaCha8Rng>,
    /// Whopper turns injection off while it creates the schema and while it reopens the database.
    enabled: AtomicBool,
    injected: AtomicU64,
}

/// How an injected error reaches the engine.
enum InjectedError {
    OnIssue(LimboError),
    InCompletion(CompletionError),
}

impl IOErrorInjector {
    /// Return the error to inject into a call, or `None` to let the call succeed.
    fn roll(&self, probability: f64, op: &'static str) -> Option<InjectedError> {
        if probability <= 0.0 || !self.enabled.load(Ordering::Relaxed) {
            return None;
        }
        let mut rng = self.rng.lock().unwrap();
        if !rng.random_bool(probability) {
            return None;
        }
        self.injected.fetch_add(1, Ordering::Relaxed);
        let error = CompletionError::IOError(std::io::ErrorKind::Other, op);
        if rng.random_bool(self.config.error_on_issue_probability) {
            debug!("inject {op} error on issue");
            Some(InjectedError::OnIssue(error.into()))
        } else {
            debug!("inject {op} error in completion");
            Some(InjectedError::InCompletion(error))
        }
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
    rng: Mutex<ChaCha8Rng>,
    fault_config: IOFaultConfig,
    errors: Arc<IOErrorInjector>,
    /// Simulated time in microseconds, incremented on each step
    time: AtomicU64,
    /// Number of cosmic ray bit flips since the last `take_cosmic_ray_flips`.
    cosmic_ray_flips: AtomicU64,
    pending: PendingQueue,
}

impl SimulatorIO {
    pub fn new(keep_files: bool, rng: ChaCha8Rng, fault_config: IOFaultConfig) -> Self {
        debug!("SimulatorIO fault config: {:?}", fault_config);
        // A separate stream keeps the other uses of `rng` the same when injection is on.
        let mut error_rng = rng.clone();
        error_rng.set_stream(1);
        let errors = Arc::new(IOErrorInjector {
            config: fault_config.io_errors.clone(),
            rng: Mutex::new(error_rng),
            enabled: AtomicBool::new(false),
            injected: AtomicU64::new(0),
        });
        Self {
            files: Mutex::new(Vec::new()),
            file_sizes: Arc::new(Mutex::new(HashMap::new())),
            keep_files,
            rng: Mutex::new(rng),
            fault_config,
            errors,
            time: AtomicU64::new(0),
            cosmic_ray_flips: AtomicU64::new(0),
            pending: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Turn I/O error injection on or off. It is off when `SimulatorIO` is created.
    pub(crate) fn set_io_errors_enabled(&self, enabled: bool) {
        self.errors.enabled.store(enabled, Ordering::Relaxed);
    }

    /// The number of I/O errors injected so far.
    pub(crate) fn injected_io_errors(&self) -> u64 {
        self.errors.injected.load(Ordering::Relaxed)
    }

    /// Return the number of cosmic ray bit flips since the last call, and set
    /// the count to zero.
    pub(crate) fn take_cosmic_ray_flips(&self) -> u64 {
        self.cosmic_ray_flips.swap(0, Ordering::Relaxed)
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
            self.errors.clone(),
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
                        self.cosmic_ray_flips.fetch_add(1, Ordering::Relaxed);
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

struct SimulatorFile {
    mmap: Mutex<MmapMut>,
    size: Mutex<usize>,
    file_sizes: Arc<Mutex<HashMap<String, u64>>>,
    path: String,
    _file: StdFile,
    pending: PendingQueue,
    errors: Arc<IOErrorInjector>,
}

impl SimulatorFile {
    fn new(
        file_path: &str,
        file_sizes: Arc<Mutex<HashMap<String, u64>>>,
        pending: PendingQueue,
        errors: Arc<IOErrorInjector>,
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
            file_sizes,
            path: file_path.to_string(),
            _file: file,
            pending,
            errors,
        }
    }
}

impl Drop for SimulatorFile {
    fn drop(&mut self) {}
}

unsafe impl Send for SimulatorFile {}
unsafe impl Sync for SimulatorFile {}

impl SimulatorFile {
    /// Queue the completion of a call. Return `Err` for an error that the call returns when it
    /// is issued.
    fn finish_call(
        &self,
        c: Completion,
        injected: Option<InjectedError>,
        result: i32,
    ) -> Result<Completion> {
        let result = match injected {
            None => Ok(result),
            Some(InjectedError::OnIssue(error)) => return Err(error),
            Some(InjectedError::InCompletion(error)) => Err(error),
        };
        self.pending.lock().unwrap().push(PendingCompletion {
            completion: c.clone(),
            result,
        });
        Ok(c)
    }

    fn roll_write_error(&self) -> Option<InjectedError> {
        self.errors.roll(
            self.errors.config.write_error_probability,
            INJECTED_WRITE_ERROR,
        )
    }
}

impl File for SimulatorFile {
    fn pread(&self, pos: u64, c: Completion) -> Result<Completion> {
        let injected = self.errors.roll(
            self.errors.config.read_error_probability,
            INJECTED_READ_ERROR,
        );
        if injected.is_some() {
            return self.finish_call(c, injected, 0);
        }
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
        self.finish_call(c, None, result)
    }

    fn pwrite(
        &self,
        pos: u64,
        buffer: Arc<turso_core::Buffer>,
        c: Completion,
    ) -> Result<Completion> {
        let injected = self.roll_write_error();
        if injected.is_some() {
            return self.finish_call(c, injected, 0);
        }
        let pos = pos as usize;
        let len = buffer.len();

        let result = if pos + len <= MAX_FILE_SIZE {
            let mut mmap = self.mmap.lock().unwrap();
            mmap[pos..pos + len].copy_from_slice(buffer.as_slice());
            let mut size = self.size.lock().unwrap();
            if pos + len > *size {
                *size = pos + len;
                {
                    let mut sizes = self.file_sizes.lock().unwrap();
                    sizes.insert(self.path.clone(), *size as u64);
                }
            }
            len as i32
        } else {
            0
        };
        self.finish_call(c, None, result)
    }

    fn pwritev(
        &self,
        pos: u64,
        buffers: Vec<Arc<turso_core::Buffer>>,
        c: Completion,
    ) -> Result<Completion> {
        let injected = self.roll_write_error();
        if injected.is_some() {
            return self.finish_call(c, injected, 0);
        }
        let mut offset = pos as usize;
        let mut total_written = 0;

        {
            let mut mmap = self.mmap.lock().unwrap();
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
                *size = end_pos;
                {
                    let mut sizes = self.file_sizes.lock().unwrap();
                    sizes.insert(self.path.clone(), *size as u64);
                }
            }
        }

        self.finish_call(c, None, total_written as i32)
    }

    fn sync(&self, c: Completion, _sync_type: turso_core::io::FileSyncType) -> Result<Completion> {
        // No-op for memory files. Whopper does not inject sync errors: a failed fsync
        // stops the process on purpose (`assert_sync_error_may_retry`).
        self.finish_call(c, None, 0)
    }

    fn truncate(&self, len: u64, c: Completion) -> Result<Completion> {
        let mut size = self.size.lock().unwrap();
        *size = len as usize;
        let mut sizes = self.file_sizes.lock().unwrap();
        sizes.insert(self.path.clone(), len);
        self.finish_call(c, None, 0)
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
