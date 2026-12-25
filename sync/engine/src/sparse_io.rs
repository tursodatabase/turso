use std::{
    os::{fd::AsRawFd, unix::fs::FileExt},
    sync::{Arc, RwLock},
};

use tracing::{instrument, Level};
use turso_core::{
    io::{clock::DefaultClock, FileSyncType, LockableFile},
    io_error, Buffer, Clock, Completion, File, MonotonicInstant, OpenFlags, Result,
    WallClockInstant, IO,
};

pub struct SparseLinuxIo {}

impl SparseLinuxIo {
    pub fn new() -> Result<Self> {
        Ok(Self {})
    }
}

impl IO for SparseLinuxIo {
    #[instrument(skip_all, level = Level::TRACE)]
    fn open_file(&self, path: &str, flags: OpenFlags, _direct: bool) -> Result<Arc<dyn File>> {
        Ok(Arc::new(SparseLinuxFile {
            file: RwLock::new(LockableFile::open(path, flags)?),
        }))
    }

    #[instrument(err, skip_all, level = Level::TRACE)]
    fn remove_file(&self, path: &str) -> Result<()> {
        std::fs::remove_file(path).map_err(|e| io_error(e, "remove_file"))?;
        Ok(())
    }

    #[instrument(err, skip_all, level = Level::TRACE)]
    fn step(&self) -> Result<()> {
        Ok(())
    }
}

impl Clock for SparseLinuxIo {
    fn current_time_monotonic(&self) -> MonotonicInstant {
        DefaultClock.current_time_monotonic()
    }

    fn current_time_wall_clock(&self) -> WallClockInstant {
        DefaultClock.current_time_wall_clock()
    }
}

struct SparseLinuxFile {
    file: RwLock<LockableFile>,
}

#[allow(clippy::readonly_write_lock)]
impl File for SparseLinuxFile {
    #[instrument(err, skip_all, level = Level::TRACE)]
    fn lock_file(&self, _exclusive: bool) -> Result<()> {
        Ok(())
    }

    #[instrument(err, skip_all, level = Level::TRACE)]
    fn unlock_file(&self) -> Result<()> {
        Ok(())
    }

    #[instrument(skip(self, c), level = Level::TRACE)]
    fn pread(&self, pos: u64, c: Completion) -> Result<Completion> {
        let file = self.file.read().unwrap();
        let nr = {
            let r = c.as_read();
            let buf = r.buf();
            let buf = buf.as_mut_slice();
            read_at_until_end_of_file(&file, pos, buf)?
        };
        c.complete(nr);
        Ok(c)
    }

    #[instrument(skip(self, c, buffer), level = Level::TRACE)]
    fn pwrite(&self, pos: u64, buffer: Arc<Buffer>, c: Completion) -> Result<Completion> {
        let file = self.file.write().unwrap();
        let buf = buffer.as_slice();
        file.write_all_at(buf, pos)
            .map_err(|e| io_error(e, "pwrite"))?;
        c.complete(buffer.len() as i32);
        Ok(c)
    }

    #[instrument(err, skip_all, level = Level::TRACE)]
    fn sync(&self, c: Completion, _sync_type: FileSyncType) -> Result<Completion> {
        let file = self.file.write().unwrap();
        file.sync_all().map_err(|e| io_error(e, "sync"))?;
        c.complete(0);
        Ok(c)
    }

    #[instrument(err, skip_all, level = Level::TRACE)]
    fn truncate(&self, len: u64, c: Completion) -> Result<Completion> {
        let file = self.file.write().unwrap();
        file.set_len(len).map_err(|e| io_error(e, "truncate"))?;
        c.complete(0);
        Ok(c)
    }

    fn size(&self) -> Result<u64> {
        let file = self.file.read().unwrap();
        Ok(file.metadata().map_err(|e| io_error(e, "metadata"))?.len())
    }

    fn has_hole(&self, pos: usize, len: usize) -> turso_core::Result<bool> {
        let file = self.file.read().unwrap();
        // SEEK_DATA: Adjust the file offset to the next location in the file
        // greater than or equal to offset containing data.  If offset
        // points to data, then the file offset is set to offset
        // (see https://man7.org/linux/man-pages/man2/lseek.2.html#DESCRIPTION)
        let res = unsafe { libc::lseek(file.as_raw_fd(), pos as i64, libc::SEEK_DATA) };
        if res == -1 {
            let errno = unsafe { *libc::__errno_location() };
            if errno == libc::ENXIO {
                // ENXIO: whence is SEEK_DATA or SEEK_HOLE, and offset is beyond the
                // end of the file, or whence is SEEK_DATA and offset is
                // within a hole at the end of the file.
                // (see https://man7.org/linux/man-pages/man2/lseek.2.html#ERRORS)
                return Ok(true);
            } else {
                return Err(turso_core::LimboError::CompletionError(
                    turso_core::CompletionError::IOError(
                        std::io::Error::from_raw_os_error(errno).kind(),
                        "lseek",
                    ),
                ));
            }
        }
        // lseek succeeded - the hole is here if next data is strictly before pos + len - 1 (the last byte of the checked region
        Ok(res as usize >= pos + len)
    }

    fn punch_hole(&self, pos: usize, len: usize) -> turso_core::Result<()> {
        let file = self.file.write().unwrap();
        let res = unsafe {
            libc::fallocate(
                file.as_raw_fd(),
                libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
                pos as i64,
                len as i64,
            )
        };
        if res == -1 {
            let errno = unsafe { *libc::__errno_location() };
            Err(turso_core::LimboError::CompletionError(
                turso_core::CompletionError::IOError(
                    std::io::Error::from_raw_os_error(errno).kind(),
                    "fallocate",
                ),
            ))
        } else {
            Ok(())
        }
    }
}

/// Reports a short read at end of file instead of failing, matching
/// `UnixFile::pread` (see core/io/unix.rs) — callers read fixed-size headers
/// from files that can be shorter than one header (an empty WAL file) and
/// treat the short read as "absent", so `read_exact_at` must not be used here.
/// The `Interrupted` retry is what `read_exact_at` did internally; `read_at`
/// alone does not retry.
fn read_at_until_end_of_file(file: &std::fs::File, pos: u64, buf: &mut [u8]) -> Result<i32> {
    let mut read = 0;
    while read < buf.len() {
        match file.read_at(&mut buf[read..], pos + read as u64) {
            Ok(0) => break,
            Ok(n) => read += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(io_error(e, "pread")),
        }
    }
    Ok(read as i32)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use turso_core::{io::SharedWalLockKind, Buffer, Completion, OpenFlags, PlatformIO, IO};

    use crate::sparse_io::SparseLinuxIo;

    #[test]
    fn sparse_io_test() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let tmp_path = tmp.into_temp_path();
        let tmp_path = tmp_path.as_os_str().to_str().unwrap();
        let io = SparseLinuxIo::new().unwrap();
        let file = io.open_file(tmp_path, OpenFlags::default(), false).unwrap();
        #[expect(clippy::let_underscore_future)]
        let _ = file
            .truncate(1024 * 1024, Completion::new_trunc(|_| {}))
            .unwrap();
        assert!(file.has_hole(0, 4096).unwrap());

        let buffer = Arc::new(Buffer::new_temporary(4096));
        buffer.as_mut_slice().fill(1);
        #[expect(clippy::let_underscore_future)]
        let _ = file
            .pwrite(0, buffer.clone(), Completion::new_write(|_| {}))
            .unwrap();
        assert!(!file.has_hole(0, 4096).unwrap());

        assert!(file.has_hole(4096, 4096).unwrap());
        assert!(file.has_hole(4096 * 2, 4096).unwrap());

        #[expect(clippy::let_underscore_future)]
        let _ = file
            .pwrite(4096 * 2, buffer.clone(), Completion::new_write(|_| {}))
            .unwrap();
        assert!(file.has_hole(4096, 4096).unwrap());
        assert!(!file.has_hole(4096 * 2, 4096).unwrap());

        assert!(!file.has_hole(4096, 4097).unwrap());

        file.punch_hole(2 * 4096, 4096).unwrap();
        assert!(file.has_hole(4096 * 2, 4096).unwrap());
        assert!(file.has_hole(4096, 4097).unwrap());
    }
    #[test]
    fn pread_reports_short_read_at_end_of_file() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let tmp_path = tmp.into_temp_path();
        let tmp_path = tmp_path.as_os_str().to_str().unwrap();
        let io = SparseLinuxIo::new().unwrap();
        let file = io.open_file(tmp_path, OpenFlags::default(), false).unwrap();

        for (file_len, expected_read) in [(0, 0), (10, 10), (32, 32)] {
            #[expect(clippy::let_underscore_future)]
            let _ = file
                .truncate(file_len, Completion::new_trunc(|_| {}))
                .unwrap();

            let buffer = Arc::new(Buffer::new_temporary(32));
            let read = Arc::new(std::sync::atomic::AtomicI32::new(-1));
            let c = file
                .pread(
                    0,
                    Completion::new_read(buffer.clone(), {
                        let read = read.clone();
                        move |result| {
                            read.store(
                                result.expect("read past end of file must not fail").1,
                                std::sync::atomic::Ordering::SeqCst,
                            );
                            None
                        }
                    }),
                )
                .unwrap();
            assert!(c.succeeded());
            assert_eq!(
                read.load(std::sync::atomic::Ordering::SeqCst),
                expected_read,
                "32 byte read of a {file_len} byte file"
            );
        }
    }

    /// `SparseLinuxIo` takes no locks, but it must not remove the lock of a database that the same
    /// process has open through the default backend. The probe uses an OFD lock, which conflicts
    /// with a POSIX lock of the same process.
    #[test]
    fn drop_of_a_sparse_file_keeps_the_lock_of_the_default_backend() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let path = tmp.path().to_str().unwrap();
        let platform_io = PlatformIO::new().unwrap();
        let sparse_io = SparseLinuxIo::new().unwrap();
        let probe = platform_io
            .open_file(path, OpenFlags::NoLock, false)
            .unwrap();
        let is_locked = || {
            !probe
                .shared_wal_probe_exclusive_byte(0, SharedWalLockKind::LinuxOfd)
                .unwrap()
        };
        let open_sparse = |flags| sparse_io.open_file(path, flags, false).unwrap();

        let opened_before_the_lock = open_sparse(OpenFlags::default());
        let first = platform_io
            .open_file(path, OpenFlags::default(), false)
            .unwrap();
        assert!(is_locked());

        drop(opened_before_the_lock);
        assert!(is_locked());
        for flags in [OpenFlags::default(), OpenFlags::ReadOnly, OpenFlags::NoLock] {
            drop(open_sparse(flags));
            assert!(is_locked(), "{flags:?}");
        }

        drop(first);
        assert!(!is_locked());
    }
}
