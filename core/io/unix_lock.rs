use super::OpenFlags;
use crate::error::io_error;
use crate::{LimboError, Result};
use rustix::fs::{self, FlockOperation};
use std::fs::File;
use std::io::ErrorKind;
use std::ops::Deref;

/// An open file and its lock on the whole file.
pub(super) struct LockableFile {
    file: File,
    path: String,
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
        Ok(Self {
            file,
            path: path.to_string(),
        })
    }

    pub(super) fn lock(&self, exclusive: bool) -> Result<()> {
        // F_SETLK is a non-blocking lock. The lock will be released when the file is closed
        // or the process exits or after an explicit unlock.
        fs::fcntl_lock(
            &self.file,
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
        })
    }

    pub(super) fn unlock(&self) -> Result<()> {
        fs::fcntl_lock(&self.file, FlockOperation::NonBlockingUnlock).map_err(|e| {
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
        &self.file
    }
}

impl Drop for LockableFile {
    fn drop(&mut self) {
        self.unlock().expect("Failed to unlock file");
    }
}
