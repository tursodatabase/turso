//! Locks on whole files for the Unix backends.
//!
//! A POSIX lock belongs to the process and the inode, not to the file descriptor. If the process
//! has two descriptors of one inode, then an unlock through one of them also removes the lock that
//! was taken through the other one. To close one of them does the same. Thus this module keeps one
//! record for each locked inode, as SQLite does with `unixInodeInfo` in `os_unix.c`.

use super::{FileId, OpenFlags};
use crate::error::io_error;
use crate::sync::LazyLock;
use crate::{LimboError, Result};
use parking_lot::Mutex;
use rustix::fs::{self, FlockOperation};
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::ErrorKind;
use std::ops::Deref;
use std::os::fd::{AsRawFd, RawFd};

/// The inodes that this process has locked. Keep this mutex locked while a descriptor closes:
/// otherwise another thread can lock the inode just before the close, and lose that lock.
static LOCKED_INODES: LazyLock<Mutex<HashMap<FileId, LockedInode>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// An inode that at least one `LockableFile` of this process has locked.
#[derive(Default)]
struct LockedInode {
    /// The descriptors of the files that hold a lock.
    holders: HashSet<RawFd>,
    /// The descriptors of dropped files. They stay open until the last lock is released, because
    /// a close removes the locks of all holders.
    unused: Vec<File>,
}

/// An open file and its lock on the whole file. Files of the same process do not exclude each
/// other. The process keeps its lock on the inode until the last file that holds one releases it.
pub(super) struct LockableFile {
    /// `None` only while the file is dropped.
    file: Option<File>,
    path: String,
    id: FileId,
}

impl LockableFile {
    pub(super) fn open(path: &str, flags: OpenFlags) -> Result<Self> {
        let mut file = File::options();
        file.read(true);

        if !flags.contains(OpenFlags::ReadOnly) {
            file.write(true);
            file.create(flags.contains(OpenFlags::Create));
        }

        let file = file.open(path).map_err(|e| io_error(e, "open"))?;
        let id = FileId::from(&file.metadata().map_err(|e| io_error(e, "metadata"))?);
        Ok(Self {
            file: Some(file),
            path: path.to_string(),
            id,
        })
    }

    pub(super) fn lock(&self, exclusive: bool) -> Result<()> {
        let mut inodes = LOCKED_INODES.lock();
        let fd = self.as_raw_fd();
        let locked_by_other_file = inodes
            .get(&self.id)
            .is_some_and(|inode| inode.holders.iter().any(|holder| *holder != fd));
        // The process has only one lock on the inode. If another file already holds it, then a
        // shared lock needs no system call, which could replace an exclusive lock.
        if exclusive || !locked_by_other_file {
            let operation = if exclusive {
                FlockOperation::NonBlockingLockExclusive
            } else {
                FlockOperation::NonBlockingLockShared
            };
            // F_SETLK is a non-blocking lock. When it fails, the process keeps the lock it had.
            fs::fcntl_lock(&**self, operation).map_err(|e| {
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
        }
        inodes.entry(self.id).or_default().holders.insert(fd);
        Ok(())
    }

    pub(super) fn unlock(&self) -> Result<()> {
        self.release_lock(&mut LOCKED_INODES.lock())
    }

    fn release_lock(&self, inodes: &mut HashMap<FileId, LockedInode>) -> Result<()> {
        let Some(inode) = inodes.get_mut(&self.id) else {
            return Ok(());
        };
        if !inode.holders.remove(&self.as_raw_fd()) {
            return Ok(());
        }
        if !inode.holders.is_empty() {
            // Do not change the lock of the process to a shared lock here. The process can have
            // lost its lock, for example because the application closed its own descriptor of the
            // file. Then a new lock can fail, but a release must not fail.
            return Ok(());
        }
        // This also closes the unused descriptors.
        inodes.remove(&self.id);
        fs::fcntl_lock(&**self, FlockOperation::NonBlockingUnlock).map_err(|e| {
            LimboError::LockingError(format!(
                "Failed to release file lock: {}",
                std::io::Error::from(e)
            ))
        })
    }
}

impl Deref for LockableFile {
    type Target = File;

    fn deref(&self) -> &File {
        self.file.as_ref().expect("file is open until it is dropped")
    }
}

impl Drop for LockableFile {
    fn drop(&mut self) {
        let mut inodes = LOCKED_INODES.lock();
        let released = self.release_lock(&mut inodes);
        let file = self.file.take().expect("file is dropped only once");
        match inodes.get_mut(&self.id) {
            Some(inode) => inode.unused.push(file),
            None => drop(file),
        }
        released.expect("Failed to unlock file");
    }
}

// An OFD lock conflicts with a POSIX lock of the same process. Thus these tests can see the lock
// of the process without a second process.
#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::io::unix::{unix_shared_wal_lock_byte, unix_shared_wal_unlock_byte};
    use crate::io::SharedWalLockKind;

    #[test]
    fn the_process_keeps_its_lock_until_the_last_file_releases_it() {
        let temp = tempfile::NamedTempFile::new().unwrap();
        let first = open(&temp, OpenFlags::None);
        let second = open(&temp, OpenFlags::None);

        first.lock(false).unwrap();
        assert!(other_can_lock(&temp, false), "shared");
        assert!(!other_can_lock(&temp, true), "shared");

        second.lock(true).unwrap();
        first.lock(false).unwrap();
        assert!(!other_can_lock(&temp, false), "exclusive and shared");

        second.unlock().unwrap();
        assert!(!other_can_lock(&temp, true), "one file holds a lock");

        first.unlock().unwrap();
        assert!(other_can_lock(&temp, true), "no lock");
    }

    /// The application can close its own descriptor of the file, for example after a copy. This
    /// removes the lock of the process, and another process can then lock the file.
    #[test]
    fn a_release_does_not_fail_when_the_process_lost_its_lock() {
        let temp = tempfile::NamedTempFile::new().unwrap();
        let files = [(); 3].map(|()| open(&temp, OpenFlags::None));
        for file in &files {
            file.lock(true).unwrap();
        }
        drop(File::open(temp.path()).unwrap());
        let fd = temp.as_file().as_raw_fd();
        assert!(
            unix_shared_wal_lock_byte(fd, 0, false, false, SharedWalLockKind::LinuxOfd).unwrap()
        );

        let [first, second, third] = files;
        first.unlock().unwrap();
        drop(first);
        drop(second);
        drop(third);
    }

    #[test]
    fn a_lock_that_fails_keeps_the_lock_of_another_file() {
        let temp = tempfile::NamedTempFile::new().unwrap();
        let first = open(&temp, OpenFlags::None);
        first.lock(false).unwrap();
        let fd = temp.as_file().as_raw_fd();
        assert!(
            unix_shared_wal_lock_byte(fd, 0, false, false, SharedWalLockKind::LinuxOfd).unwrap()
        );

        let second = open(&temp, OpenFlags::None);
        assert!(matches!(
            second.lock(true),
            Err(LimboError::LockingError(_))
        ));
        drop(second);

        unix_shared_wal_unlock_byte(fd, 0, SharedWalLockKind::LinuxOfd).unwrap();
        assert!(!other_can_lock(&temp, true));
        drop(first);
        assert!(other_can_lock(&temp, true));
    }

    fn open(temp: &tempfile::NamedTempFile, flags: OpenFlags) -> LockableFile {
        LockableFile::open(temp.path().to_str().unwrap(), flags).unwrap()
    }

    fn other_can_lock(temp: &tempfile::NamedTempFile, exclusive: bool) -> bool {
        let fd = temp.as_file().as_raw_fd();
        let kind = SharedWalLockKind::LinuxOfd;
        let locked = unix_shared_wal_lock_byte(fd, 0, exclusive, false, kind).unwrap();
        if locked {
            unix_shared_wal_unlock_byte(fd, 0, kind).unwrap();
        }
        locked
    }
}
