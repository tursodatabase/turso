use super::{Completion, File, OpenFlags, SharedWalLockKind, SharedWalMappedRegion, IO};
use crate::error::{io_error, CompletionError, LimboError};
use crate::io::clock::{Clock, DefaultClock, MonotonicInstant, WallClockInstant};
use crate::io::common;
use crate::io::FileSyncType;
use crate::sync::atomic::{AtomicBool, Ordering};
use crate::Result;
use rustix::{
    fd::{AsFd, AsRawFd},
    fs::{self, FlockOperation},
};
use std::os::fd::{OwnedFd, RawFd};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::ptr::NonNull;

use std::{io::ErrorKind, sync::Arc};
use tracing::{debug, instrument, trace, Level};

// Darwin fails pwrite() and pwritev() calls with buffer size larger than INT_MAX so let's treat
// that as maximum buffer size.
const MAX_PWRITE_LEN: usize = i32::MAX as usize;

const MAX_IOV: usize = 1024;

pub struct UnixIO {}

impl UnixIO {
    #[cfg(feature = "fs")]
    pub fn new() -> Result<Self> {
        debug!("Using IO backend 'syscall'");
        Ok(Self {})
    }
}

impl Clock for UnixIO {
    fn current_time_monotonic(&self) -> MonotonicInstant {
        DefaultClock.current_time_monotonic()
    }

    fn current_time_wall_clock(&self) -> WallClockInstant {
        DefaultClock.current_time_wall_clock()
    }
}

impl UnixIO {
    fn open_unix_file(&self, path: &str, flags: OpenFlags) -> Result<Arc<UnixFile>> {
        trace!("open_file(path = {})", path);
        let mut file = std::fs::File::options();
        file.read(true);

        if !flags.contains(OpenFlags::ReadOnly) {
            file.write(true);
            file.create(flags.contains(OpenFlags::Create));
        }

        let file = file.open(path).map_err(|e| io_error(e, "open"))?;
        let parent_dir = parent_dir_for_open(path, flags);
        let dir_needs_sync = parent_dir.is_some();

        #[allow(clippy::arc_with_non_send_sync)]
        let unix_file = Arc::new(UnixFile {
            file,
            path: path.to_string(),
            parent_dir,
            dir_needs_sync: AtomicBool::new(dir_needs_sync),
        });
        if std::env::var(common::ENV_DISABLE_FILE_LOCK).is_err()
            && !flags.intersects(OpenFlags::ReadOnly | OpenFlags::NoLock)
        {
            unix_file.lock_file(true)?;
        }
        Ok(unix_file)
    }
}

impl IO for UnixIO {
    fn supports_shared_wal_coordination(&self) -> bool {
        true
    }

    fn open_file(&self, path: &str, flags: OpenFlags, _direct: bool) -> Result<Arc<dyn File>> {
        Ok(self.open_unix_file(path, flags)?)
    }

    fn remove_file(&self, path: &str) -> Result<()> {
        std::fs::remove_file(path).map_err(|e| io_error(e, "remove_file"))?;
        Ok(())
    }

    #[instrument(err, skip_all, level = Level::TRACE)]
    fn step(&self) -> Result<()> {
        Ok(())
    }
}

struct UnixFile {
    file: std::fs::File,
    path: String,
    parent_dir: Option<PathBuf>,
    dir_needs_sync: AtomicBool,
}

fn resolve_parent_dir(path: &str) -> PathBuf {
    std::fs::canonicalize(path)
        .ok()
        .and_then(|p| p.parent().map(Path::to_path_buf))
        .unwrap_or_else(|| {
            let dir = Path::new(path)
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            if dir.is_relative() {
                std::env::current_dir()
                    .map(|cwd| cwd.join(dir))
                    .unwrap_or_else(|_| dir.to_path_buf())
            } else {
                dir.to_path_buf()
            }
        })
}

pub(super) fn parent_dir_for_open(path: &str, flags: OpenFlags) -> Option<PathBuf> {
    (flags.contains(OpenFlags::Create) && !flags.contains(OpenFlags::ReadOnly))
        .then(|| resolve_parent_dir(path))
}

pub(super) fn open_parent_dir(dir: &Path) -> Option<OwnedFd> {
    match std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY)
        .open(dir)
    {
        Ok(file) => Some(OwnedFd::from(file)),
        Err(err) => {
            debug!(
                "skipping parent directory sync for '{}': {}",
                dir.display(),
                err
            );
            None
        }
    }
}

#[cfg(test)]
thread_local! {
    static SYNCED_PARENT_DIRS: std::cell::RefCell<Vec<PathBuf>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

#[cfg(test)]
fn record_synced_parent_dir(dir: &Path) {
    SYNCED_PARENT_DIRS.with(|dirs| dirs.borrow_mut().push(dir.to_path_buf()));
}

fn sync_parent_dir(dir: &Path, sync_type: FileSyncType) {
    let Some(dir_fd) = open_parent_dir(dir) else {
        return;
    };

    #[cfg(target_vendor = "apple")]
    if sync_type == FileSyncType::FullFsync {
        loop {
            let rc = unsafe { libc::fcntl(dir_fd.as_raw_fd(), libc::F_FULLFSYNC) };
            if rc != -1 {
                #[cfg(test)]
                record_synced_parent_dir(dir);
                return;
            }
            let err = std::io::Error::last_os_error();
            if err.kind() == ErrorKind::Interrupted {
                continue;
            }
            break;
        }
    }
    #[cfg(not(target_vendor = "apple"))]
    let _ = sync_type;

    loop {
        let rc = unsafe { libc::fsync(dir_fd.as_raw_fd()) };
        if rc != -1 {
            #[cfg(test)]
            record_synced_parent_dir(dir);
            return;
        }
        let err = std::io::Error::last_os_error();
        if err.kind() == ErrorKind::Interrupted {
            continue;
        }
        debug!(
            "ignoring parent directory fsync error for '{}': {}",
            dir.display(),
            err
        );
        return;
    }
}

struct UnixSharedWalMapping {
    mapping_ptr: NonNull<u8>,
    mapping_len: usize,
    ptr: NonNull<u8>,
    len: usize,
}

unsafe impl Send for UnixSharedWalMapping {}
unsafe impl Sync for UnixSharedWalMapping {}

impl SharedWalMappedRegion for UnixSharedWalMapping {
    fn ptr(&self) -> NonNull<u8> {
        self.ptr
    }

    fn len(&self) -> usize {
        self.len
    }
}

impl Drop for UnixSharedWalMapping {
    fn drop(&mut self) {
        let rc = unsafe { libc::munmap(self.mapping_ptr.as_ptr().cast(), self.mapping_len) };
        if rc != 0 {
            // Log rather than panic — panicking in Drop aborts if we're already
            // unwinding (double panic).
            tracing::error!(
                "munmap failed for shared WAL coordination region: {}",
                std::io::Error::last_os_error()
            );
        }
    }
}

pub(super) fn unix_shared_wal_lock_byte(
    fd: RawFd,
    offset: u64,
    exclusive: bool,
    blocking: bool,
    kind: SharedWalLockKind,
) -> Result<bool> {
    let mut flock = libc::flock {
        l_type: if exclusive {
            libc::F_WRLCK as libc::c_short
        } else {
            libc::F_RDLCK as libc::c_short
        },
        l_whence: libc::SEEK_SET as libc::c_short,
        l_start: offset as libc::off_t,
        l_len: 1,
        l_pid: 0,
        #[cfg(target_os = "freebsd")]
        l_sysid: 0,
    };
    let cmd = match (kind, blocking) {
        #[cfg(target_os = "linux")]
        (SharedWalLockKind::LinuxOfd, true) => libc::F_OFD_SETLKW,
        #[cfg(target_os = "linux")]
        (SharedWalLockKind::LinuxOfd, false) => libc::F_OFD_SETLK,
        (SharedWalLockKind::ProcessScopedFcntl, true) => libc::F_SETLKW,
        (SharedWalLockKind::ProcessScopedFcntl, false) => libc::F_SETLK,
        #[cfg(not(target_os = "linux"))]
        (SharedWalLockKind::LinuxOfd, _) => {
            return Err(LimboError::InternalError(
                "linux OFD locks are not supported on this platform".into(),
            ))
        }
    };
    loop {
        let rc = unsafe { libc::fcntl(fd, cmd, &mut flock) };
        if rc == -1 {
            let error = std::io::Error::last_os_error();
            if blocking && error.kind() == ErrorKind::Interrupted {
                continue;
            }
            if !blocking && error.kind() == ErrorKind::WouldBlock {
                return Ok(false);
            }
            let message = match error.kind() {
                ErrorKind::WouldBlock => {
                    "Failed locking shared WAL coordination file. File is locked by another process"
                        .to_string()
                }
                _ => format!("Failed locking shared WAL coordination file, {error}"),
            };
            return Err(LimboError::LockingError(message));
        }
        return Ok(true);
    }
}

pub(super) fn unix_shared_wal_unlock_byte(
    fd: RawFd,
    offset: u64,
    kind: SharedWalLockKind,
) -> Result<()> {
    let mut flock = libc::flock {
        l_type: libc::F_UNLCK as libc::c_short,
        l_whence: libc::SEEK_SET as libc::c_short,
        l_start: offset as libc::off_t,
        l_len: 1,
        l_pid: 0,
        #[cfg(target_os = "freebsd")]
        l_sysid: 0,
    };
    let cmd = match kind {
        #[cfg(target_os = "linux")]
        SharedWalLockKind::LinuxOfd => libc::F_OFD_SETLK,
        SharedWalLockKind::ProcessScopedFcntl => libc::F_SETLK,
        #[cfg(not(target_os = "linux"))]
        SharedWalLockKind::LinuxOfd => {
            return Err(LimboError::InternalError(
                "linux OFD locks are not supported on this platform".into(),
            ))
        }
    };
    let rc = unsafe { libc::fcntl(fd, cmd, &mut flock) };
    if rc == -1 {
        Err(LimboError::LockingError(format!(
            "Failed to release shared WAL coordination lock: {}",
            std::io::Error::last_os_error()
        )))
    } else {
        Ok(())
    }
}

pub(super) fn unix_shared_wal_map(
    offset: u64,
    len: usize,
    fd: RawFd,
) -> Result<Box<dyn SharedWalMappedRegion>> {
    if len == 0 {
        return Err(LimboError::InternalError(
            "cannot mmap shared WAL coordination region with zero length".into(),
        ));
    }
    let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if page_size <= 0 {
        return Err(LimboError::LockingError(format!(
            "failed to determine shared WAL mmap page size: {}",
            std::io::Error::last_os_error()
        )));
    }
    let page_size = page_size as u64;
    let aligned_offset = offset / page_size * page_size;
    let prefix_len = (offset - aligned_offset) as usize;
    let mapping_len = prefix_len
        .checked_add(len)
        .ok_or_else(|| LimboError::InternalError("shared WAL mmap length overflow".into()))?;
    let mapping_ptr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            mapping_len,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED,
            fd,
            aligned_offset as libc::off_t,
        )
    };
    if mapping_ptr == libc::MAP_FAILED {
        let error = std::io::Error::last_os_error();
        let file_size = unsafe {
            let mut stat = std::mem::MaybeUninit::<libc::stat>::uninit();
            if libc::fstat(fd, stat.as_mut_ptr()) == 0 {
                stat.assume_init().st_size
            } else {
                -1
            }
        };
        return Err(LimboError::LockingError(format!(
            "mmap shared WAL coordination file failed: {error} (offset={offset}, aligned_offset={aligned_offset}, len={len}, mapping_len={mapping_len}, fd={fd}, file_size={file_size})"
        )));
    }
    let mapping_ptr =
        NonNull::new(mapping_ptr.cast::<u8>()).expect("mmap returned null for shared WAL map");
    let ptr = NonNull::new(unsafe { mapping_ptr.as_ptr().add(prefix_len) })
        .expect("aligned mmap base plus prefix_len returned null");
    Ok(Box::new(UnixSharedWalMapping {
        mapping_ptr,
        mapping_len,
        ptr,
        len,
    }))
}

impl File for UnixFile {
    fn lock_file(&self, exclusive: bool) -> Result<()> {
        let fd = self.file.as_fd();
        // F_SETLK is a non-blocking lock. The lock will be released when the file is closed
        // or the process exits or after an explicit unlock.
        fs::fcntl_lock(
            fd,
            if exclusive {
                FlockOperation::NonBlockingLockExclusive
            } else {
                FlockOperation::NonBlockingLockShared
            },
        )
        .map_err(|e| {
            let io_error = std::io::Error::from(e);
            let message = match io_error.kind() {
                ErrorKind::WouldBlock => format!(
                    "Failed locking file '{}'. File is locked by another process",
                    self.path
                ),
                _ => format!("Failed locking file '{}', {io_error}", self.path),
            };
            LimboError::LockingError(message)
        })?;

        Ok(())
    }

    fn unlock_file(&self) -> Result<()> {
        let fd = self.file.as_fd();
        fs::fcntl_lock(fd, FlockOperation::NonBlockingUnlock).map_err(|e| {
            LimboError::LockingError(format!(
                "Failed to release file lock: {}",
                std::io::Error::from(e)
            ))
        })?;
        Ok(())
    }

    #[instrument(err, skip_all, level = Level::TRACE)]
    fn pread(&self, pos: u64, c: Completion) -> Result<Completion> {
        let result = unsafe {
            let r = c.as_read();
            let buf = r.buf();
            let slice = buf.as_mut_slice();
            libc::pread(
                self.file.as_raw_fd(),
                slice.as_mut_ptr() as *mut libc::c_void,
                slice.len(),
                pos as libc::off_t,
            )
        };
        if result == -1 {
            let e = std::io::Error::last_os_error();
            Err(io_error(e, "pread"))
        } else {
            trace!("pread n: {}", result);
            // Read succeeded immediately
            c.complete(result as i32);
            Ok(c)
        }
    }

    #[instrument(err, skip_all, level = Level::TRACE)]
    fn pwrite(&self, pos: u64, buffer: Arc<crate::Buffer>, c: Completion) -> Result<Completion> {
        let buf_slice = buffer.as_slice();
        let total_size = buf_slice.len();

        let mut total_written = 0usize;
        let mut current_pos = pos;

        while total_written < total_size {
            let remaining_slice = &buf_slice[total_written..];
            let write_len = remaining_slice.len().min(MAX_PWRITE_LEN);
            let result = unsafe {
                libc::pwrite(
                    self.file.as_raw_fd(),
                    remaining_slice.as_ptr() as *const libc::c_void,
                    write_len,
                    current_pos as libc::off_t,
                )
            };
            if result == -1 {
                let e = std::io::Error::last_os_error();
                if e.kind() == ErrorKind::Interrupted {
                    // EINTR, retry without advancing
                    continue;
                }
                return Err(io_error(e, "pwrite"));
            }
            let written = result as usize;
            if written == 0 {
                // Unexpected EOF for regular files
                return Err(LimboError::CompletionError(CompletionError::IOError(
                    ErrorKind::UnexpectedEof,
                    "pwrite",
                )));
            }

            total_written += written;
            current_pos += written as u64;
            trace!("pwrite iteration: wrote {written}, total {total_written}/{total_size}");
        }
        trace!("pwrite complete: wrote {total_written} bytes");
        c.complete(total_written as i32);
        Ok(c)
    }

    #[instrument(err, skip_all, level = Level::TRACE)]
    fn pwritev(
        &self,
        pos: u64,
        buffers: Vec<Arc<crate::Buffer>>,
        c: Completion,
    ) -> Result<Completion> {
        if buffers.len().eq(&1) {
            // use `pwrite` for single buffer
            return self.pwrite(pos, buffers[0].clone(), c);
        }

        let total_size: usize = buffers.iter().map(|b| b.as_slice().len()).sum();
        // A buffer gives one iovec, unless it is longer than MAX_PWRITE_LEN.
        // Thus the list rarely needs more room than one iovec for each buffer,
        // and a write of a few pages does not allocate room for MAX_IOV iovecs.
        let mut iov: Vec<libc::iovec> = Vec::with_capacity(buffers.len().min(MAX_IOV));
        let mut buf_idx = 0;
        let mut buf_offset = 0;
        let mut total_written = 0usize;
        let mut current_pos = pos;

        // This loop converts buffers into MAX_IOV iovecs, submits them for I/O, and runs again.
        // If we we run out of iovecs before we convert a buffer in full, we keep track of buffer
        // offset, and resume conversion from there.
        loop {
            while buf_idx < buffers.len() {
                let buf = buffers[buf_idx].as_slice();
                buf_offset += buf_to_iovecs(&buf[buf_offset..], &mut iov, MAX_IOV);
                // If we ran out of iovecs, let's submit them for I/O.
                if buf_offset < buf.len() {
                    break;
                }
                // Buffer was fully conveted to iovec, move to next buffer.
                buf_idx += 1;
                buf_offset = 0;
            }
            if iov.is_empty() {
                break;
            }
            let n = unsafe {
                libc::pwritev(
                    self.file.as_raw_fd(),
                    iov.as_ptr(),
                    iov.len() as i32,
                    current_pos as libc::off_t,
                )
            };
            if n < 0 {
                let e = std::io::Error::last_os_error();
                if e.kind() == ErrorKind::Interrupted {
                    continue;
                }
                return Err(io_error(e, "pwritev"));
            }
            let written = n as usize;
            if written == 0 {
                return Err(LimboError::CompletionError(CompletionError::IOError(
                    ErrorKind::UnexpectedEof,
                    "pwritev",
                )));
            }
            total_written += written;
            current_pos += written as u64;
            trim_iovecs(&mut iov, written);
            trace!("pwritev iteration: wrote {written}, total {total_written}/{total_size}");
        }
        trace!("pwritev complete: wrote {total_written} bytes");
        c.complete(total_written as i32);
        Ok(c)
    }

    #[instrument(err, skip_all, level = Level::TRACE)]
    fn sync(&self, c: Completion, sync_type: FileSyncType) -> Result<Completion> {
        let result = unsafe {
            #[cfg(target_vendor = "apple")]
            {
                match sync_type {
                    FileSyncType::Fsync => libc::fsync(self.file.as_raw_fd()),
                    FileSyncType::FullFsync => {
                        libc::fcntl(self.file.as_raw_fd(), libc::F_FULLFSYNC)
                    }
                }
            }
            #[cfg(not(target_vendor = "apple"))]
            {
                // FullFsync has no effect on non-Apple platforms
                let _ = sync_type;
                libc::fsync(self.file.as_raw_fd())
            }
        };

        if result == -1 {
            let e = std::io::Error::last_os_error();
            Err(io_error(e, "sync"))
        } else {
            #[cfg(target_vendor = "apple")]
            match sync_type {
                FileSyncType::FullFsync => trace!("fcntl(F_FULLFSYNC)"),
                FileSyncType::Fsync => trace!("fsync"),
            }
            #[cfg(not(target_vendor = "apple"))]
            trace!("fsync");

            if let Some(parent_dir) = &self.parent_dir {
                if self.dir_needs_sync.load(Ordering::Acquire) {
                    sync_parent_dir(parent_dir, sync_type);
                    self.dir_needs_sync.store(false, Ordering::Release);
                }
            }

            c.complete(0);
            Ok(c)
        }
    }

    #[instrument(err, skip_all, level = Level::TRACE)]
    fn size(&self) -> Result<u64> {
        Ok(self
            .file
            .metadata()
            .map_err(|e| io_error(e, "metadata"))?
            .len())
    }

    #[instrument(err, skip_all, level = Level::DEBUG)]
    fn truncate(&self, len: u64, c: Completion) -> Result<Completion> {
        let result = self.file.set_len(len);
        match result {
            Ok(()) => {
                trace!("file truncated to len=({})", len);
                c.complete(0);
                Ok(c)
            }
            Err(e) => Err(io_error(e, "truncate")),
        }
    }

    fn shared_wal_lock_byte(
        &self,
        offset: u64,
        exclusive: bool,
        kind: SharedWalLockKind,
    ) -> Result<()> {
        unix_shared_wal_lock_byte(self.file.as_raw_fd(), offset, exclusive, true, kind).map(|_| ())
    }

    fn shared_wal_try_lock_byte(
        &self,
        offset: u64,
        exclusive: bool,
        kind: SharedWalLockKind,
    ) -> Result<bool> {
        unix_shared_wal_lock_byte(self.file.as_raw_fd(), offset, exclusive, false, kind)
    }

    fn shared_wal_unlock_byte(&self, offset: u64, kind: SharedWalLockKind) -> Result<()> {
        unix_shared_wal_unlock_byte(self.file.as_raw_fd(), offset, kind)
    }

    fn shared_wal_set_len(&self, len: u64) -> Result<()> {
        self.file
            .set_len(len)
            .map_err(|err| io_error(err, "resize shared WAL coordination file"))
    }

    fn shared_wal_map(&self, offset: u64, len: usize) -> Result<Box<dyn SharedWalMappedRegion>> {
        unix_shared_wal_map(offset, len, self.file.as_raw_fd())
    }
}

/// Append iovec entries for `buf` to `iovecs`, splitting `buf` into chunks of
/// at most `MAX_PWRITE_LEN` bytes. Stops once `iovecs.len()` reaches `max_iovecs`.
/// Returns the number of bytes consumed from `buf`.
#[turso_macros::spec(ensures: |out| *out <= buf.len()
    && iovecs.iter().all(|iovec| iovec.iov_len <= MAX_PWRITE_LEN))]
fn buf_to_iovecs(buf: &[u8], iovecs: &mut Vec<libc::iovec>, max_iovecs: usize) -> usize {
    let mut slice = buf;
    while !slice.is_empty() && iovecs.len() < max_iovecs {
        let chunk_len = slice.len().min(MAX_PWRITE_LEN);
        iovecs.push(libc::iovec {
            iov_base: slice.as_ptr() as *mut libc::c_void,
            iov_len: chunk_len,
        });
        slice = &slice[chunk_len..];
    }
    buf.len() - slice.len()
}

/// Drop the first `n` bytes from the front of `iov`, advancing the leading
/// entry's pointer if a partial iovec was consumed.
fn trim_iovecs(iov: &mut Vec<libc::iovec>, mut n: usize) {
    let mut idx = 0;
    while idx < iov.len() {
        if iov[idx].iov_len > n {
            break;
        }
        n -= iov[idx].iov_len;
        idx += 1;
    }
    iov.drain(..idx);
    if n > 0 {
        assert!(!iov.is_empty());
        let front = &mut iov[0];
        front.iov_base = unsafe { (front.iov_base as *mut u8).add(n) as *mut libc::c_void };
        front.iov_len -= n;
    }
}

impl Drop for UnixFile {
    fn drop(&mut self) {
        self.unlock_file().expect("Failed to unlock file");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn test_multiple_processes_cannot_open_file() {
        common::tests::test_multiple_processes_cannot_open_file(UnixIO::new);
    }

    #[test]
    fn hole_operations_return_an_error_on_a_file_without_hole_support() {
        let temp = tempfile::NamedTempFile::new().unwrap();
        let io = UnixIO::new().unwrap();
        let file = io
            .open_file(temp.path().to_str().unwrap(), OpenFlags::None, false)
            .unwrap();

        assert!(file.has_hole(0, 4096).is_err());
        assert!(file.punch_hole(0, 4096).is_err());
    }

    #[test]
    fn test_shared_wal_map_supports_unaligned_logical_offset() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let backing_len = 128 * 1024;
        let bytes: Vec<u8> = (0..backing_len).map(|i| (i % 251) as u8).collect();
        file.as_file().write_all(&bytes).unwrap();
        file.as_file().sync_all().unwrap();

        let mapped = unix_shared_wal_map(4096, 81920, file.as_file().as_raw_fd()).unwrap();
        assert_eq!(mapped.len(), 81920);
        let slice = unsafe { std::slice::from_raw_parts(mapped.ptr().as_ptr(), mapped.len()) };
        assert_eq!(&slice[..128], &bytes[4096..4096 + 128]);
        assert_eq!(&slice[mapped.len() - 128..], &bytes[4096 + 81920 - 128..4096 + 81920]);
    }

    #[test]
    fn test_parent_dir_for_open_flags() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("existing.db");
        std::fs::write(&db_path, b"seed").unwrap();
        let expected_parent = std::fs::canonicalize(&db_path)
            .unwrap()
            .parent()
            .unwrap()
            .to_path_buf();
        let path_str = db_path.to_str().unwrap();

        assert_eq!(parent_dir_for_open(path_str, OpenFlags::None), None);
        assert_eq!(parent_dir_for_open(path_str, OpenFlags::ReadOnly), None);
        assert_eq!(
            parent_dir_for_open(path_str, OpenFlags::Create | OpenFlags::ReadOnly),
            None
        );
        assert_eq!(
            parent_dir_for_open(path_str, OpenFlags::Create),
            Some(expected_parent)
        );
    }

    fn take_synced_parent_dirs() -> Vec<PathBuf> {
        SYNCED_PARENT_DIRS.with(|dirs| std::mem::take(&mut *dirs.borrow_mut()))
    }

    #[test]
    fn test_open_parent_dir_handles_errors() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        assert!(open_parent_dir(dir.path()).is_some());

        let missing = dir.path().join("does_not_exist");
        assert!(open_parent_dir(&missing).is_none());

        let regular_file = dir.path().join("regular.db");
        std::fs::write(&regular_file, b"seed").unwrap();
        assert!(open_parent_dir(&regular_file).is_none());

        let eloop = dir.path().join("eloop");
        std::os::unix::fs::symlink("eloop", &eloop).unwrap();
        assert!(open_parent_dir(&eloop).is_none());

        if unsafe { libc::geteuid() } != 0 {
            struct RestorePerms(PathBuf);
            impl Drop for RestorePerms {
                fn drop(&mut self) {
                    let _ =
                        std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
                }
            }
            let restricted = dir.path().join("restricted");
            std::fs::create_dir(&restricted).unwrap();
            std::fs::set_permissions(&restricted, std::fs::Permissions::from_mode(0o300)).unwrap();
            let _restore = RestorePerms(restricted.clone());

            assert!(open_parent_dir(&restricted).is_none());
        }
    }

    #[test]
    fn test_first_sync_executes_parent_dir_sync_and_clears_flag() {
        for sync_type in [FileSyncType::Fsync, FileSyncType::FullFsync] {
            let root = tempfile::tempdir().unwrap();
            let sub = root.path().join("sub");
            std::fs::create_dir(&sub).unwrap();
            let canonical_sub = std::fs::canonicalize(&sub).unwrap();
            let db_path = sub.join("test.db");

            let io = UnixIO::new().unwrap();
            let file = io
                .open_unix_file(db_path.to_str().unwrap(), OpenFlags::Create)
                .unwrap();
            let buf = Arc::new(crate::Buffer::new_temporary(4096));
            let w = file.pwrite(0, buf, Completion::new_write(|_| {})).unwrap();
            io.wait_for_completion(w).unwrap();
            assert!(file.dir_needs_sync.load(Ordering::SeqCst));

            let _ = take_synced_parent_dirs();
            let c1 = file
                .sync(Completion::new_sync(|_| {}), sync_type)
                .expect("first sync must succeed");
            io.wait_for_completion(c1).unwrap();
            assert_eq!(take_synced_parent_dirs(), vec![canonical_sub]);
            assert!(!file.dir_needs_sync.load(Ordering::SeqCst));

            let c2 = file
                .sync(Completion::new_sync(|_| {}), sync_type)
                .expect("subsequent sync must succeed");
            io.wait_for_completion(c2).unwrap();
            assert!(take_synced_parent_dirs().is_empty());
            drop(file);

            let existing = io
                .open_unix_file(db_path.to_str().unwrap(), OpenFlags::None)
                .unwrap();
            assert!(!existing.dir_needs_sync.load(Ordering::SeqCst));
            assert!(existing.parent_dir.is_none());

            let c3 = existing
                .sync(Completion::new_sync(|_| {}), sync_type)
                .expect("sync on non-Create open must succeed");
            io.wait_for_completion(c3).unwrap();
            assert!(take_synced_parent_dirs().is_empty());
            drop(existing);

            let sub_eloop = root.path().join("sub_eloop");
            let sub_eloop_moved = root.path().join("sub_eloop_moved");
            std::fs::create_dir(&sub_eloop).unwrap();
            let eloop_db_path = sub_eloop.join("eloop.db");
            let eloop_file = io
                .open_unix_file(eloop_db_path.to_str().unwrap(), OpenFlags::Create)
                .unwrap();
            let buf = Arc::new(crate::Buffer::new_temporary(4096));
            let w = eloop_file
                .pwrite(0, buf, Completion::new_write(|_| {}))
                .unwrap();
            io.wait_for_completion(w).unwrap();
            assert!(eloop_file.dir_needs_sync.load(Ordering::SeqCst));

            std::fs::rename(&sub_eloop, &sub_eloop_moved).unwrap();
            std::os::unix::fs::symlink("sub_eloop", &sub_eloop).unwrap();

            let _ = take_synced_parent_dirs();
            let c4 = eloop_file
                .sync(Completion::new_sync(|_| {}), sync_type)
                .expect("first sync must ignore parent dir ELOOP");
            io.wait_for_completion(c4).unwrap();
            assert!(!eloop_file.dir_needs_sync.load(Ordering::SeqCst));
            assert!(take_synced_parent_dirs().is_empty());
        }
    }

    #[test]
    fn test_sync_succeeds_after_parent_dir_renamed_while_open() {
        for sync_type in [FileSyncType::Fsync, FileSyncType::FullFsync] {
            let root = tempfile::tempdir().unwrap();
            let sub = root.path().join("sub");
            let sub_moved = root.path().join("sub_moved");
            std::fs::create_dir(&sub).unwrap();
            let db_path = sub.join("test.db");

            let io = UnixIO::new().unwrap();
            let file = io
                .open_unix_file(db_path.to_str().unwrap(), OpenFlags::Create)
                .unwrap();
            let buf = Arc::new(crate::Buffer::new_temporary(4096));
            let w = file.pwrite(0, buf, Completion::new_write(|_| {})).unwrap();
            io.wait_for_completion(w).unwrap();
            assert!(file.dir_needs_sync.load(Ordering::SeqCst));

            std::fs::rename(&sub, &sub_moved).unwrap();
            let c1 = file
                .sync(Completion::new_sync(|_| {}), sync_type)
                .expect("first sync must succeed after parent dir rename");
            io.wait_for_completion(c1).unwrap();
            assert!(!file.dir_needs_sync.load(Ordering::SeqCst));

            let c2 = file
                .sync(Completion::new_sync(|_| {}), sync_type)
                .expect("subsequent sync must succeed");
            io.wait_for_completion(c2).unwrap();
        }
    }

    #[test]
    fn test_sync_succeeds_after_parent_dir_renamed_and_recreated() {
        for sync_type in [FileSyncType::Fsync, FileSyncType::FullFsync] {
            let root = tempfile::tempdir().unwrap();
            let sub = root.path().join("sub");
            let sub_moved = root.path().join("sub_moved");
            std::fs::create_dir(&sub).unwrap();
            let db_path = sub.join("test.db");

            let io = UnixIO::new().unwrap();
            let file = io
                .open_unix_file(db_path.to_str().unwrap(), OpenFlags::Create)
                .unwrap();
            let buf = Arc::new(crate::Buffer::new_temporary(4096));
            let w = file.pwrite(0, buf, Completion::new_write(|_| {})).unwrap();
            io.wait_for_completion(w).unwrap();
            assert!(file.dir_needs_sync.load(Ordering::SeqCst));

            std::fs::rename(&sub, &sub_moved).unwrap();
            std::fs::create_dir(&sub).unwrap();
            let c1 = file
                .sync(Completion::new_sync(|_| {}), sync_type)
                .expect("first sync must succeed after parent dir rename and recreate");
            io.wait_for_completion(c1).unwrap();
            assert!(!file.dir_needs_sync.load(Ordering::SeqCst));

            let c2 = file
                .sync(Completion::new_sync(|_| {}), sync_type)
                .expect("subsequent sync must succeed");
            io.wait_for_completion(c2).unwrap();
        }
    }

    #[test]
    fn test_database_open_and_sync_succeeds_after_parent_dir_renamed_while_open() {
        let root = tempfile::tempdir().unwrap();
        let sub = root.path().join("sub");
        let sub_moved = root.path().join("sub_moved");
        std::fs::create_dir(&sub).unwrap();
        let db_path = sub.join("test.db");

        let io = Arc::new(UnixIO::new().unwrap());
        let db = crate::Database::open_file(
            io.clone(),
            db_path.to_str().unwrap(),
            Arc::new(crate::dialect::cannot_parse::DialectThatCannotParse),
        )
        .unwrap();
        let _conn = db
            .connect(crate::ConnectOpts::new(crate::SessionRole::Superuser))
            .unwrap();

        std::fs::rename(&sub, &sub_moved).unwrap();
        let c = db
            .db_file
            .sync(Completion::new_sync(|_| {}), FileSyncType::Fsync)
            .expect("database file sync must succeed after parent dir rename");
        io.wait_for_completion(c).unwrap();
    }
}
