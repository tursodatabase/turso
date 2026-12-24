pub const ENV_DISABLE_FILE_LOCK: &str = "LIMBO_DISABLE_FILE_LOCK";

#[cfg(test)]
pub mod tests {
    use crate::{Result, IO};
    use std::process::{Command, Stdio};
    use tempfile::NamedTempFile;

    fn run_test_parent_process<T: IO>(create_io: fn() -> Result<T>) {
        let temp_file: NamedTempFile = NamedTempFile::new().expect("Failed to create temp file");
        let path = temp_file.path().to_str().unwrap().to_string();

        // Parent process opens the file
        let io1 = create_io().expect("Failed to create IO");
        let _file1 = io1
            .open_file(&path, crate::io::OpenFlags::None, false)
            .expect("Failed to open file in parent process");

        let current_exe = std::env::current_exe().expect("Failed to get current executable path");

        // The child runs the whole test binary and then leaves through
        // `process::exit`, so its destructors never run and any temp file
        // another test had in flight is orphaned. Point it at a directory we
        // own so those files disappear with it.
        let child_temp_dir = tempfile::tempdir().expect("Failed to create child temp dir");

        // Spawn a child process and try to open the same file
        let child = Command::new(current_exe)
            .env("RUST_TEST_CHILD_PROCESS", "1")
            .env("RUST_TEST_FILE_PATH", &path)
            .env("TMPDIR", child_temp_dir.path())
            .env("TMP", child_temp_dir.path())
            .env("TEMP", child_temp_dir.path())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("Failed to spawn child process");

        let output = child.wait_with_output().expect("Failed to wait on child");
        assert!(
            !output.status.success(),
            "Child process should have failed to open the file"
        );
    }

    fn run_test_child_process<T: IO>(create_io: fn() -> Result<T>) -> Result<()> {
        if std::env::var("RUST_TEST_CHILD_PROCESS").is_ok() {
            let path = std::env::var("RUST_TEST_FILE_PATH")?;
            let io = create_io()?;
            match io.open_file(&path, crate::io::OpenFlags::None, false) {
                Ok(_) => std::process::exit(0),
                Err(_) => std::process::exit(1),
            }
        }
        Ok(())
    }

    pub fn test_multiple_processes_cannot_open_file<T: IO>(create_io: fn() -> Result<T>) {
        run_test_child_process(create_io).unwrap();
        run_test_parent_process(create_io);
    }

    /// The probe uses an OFD lock, which conflicts with a POSIX lock of the same process.
    #[cfg(target_os = "linux")]
    pub(in crate::io) fn test_drop_of_a_second_handle_keeps_the_file_lock<T: IO>(
        create_io: fn() -> Result<T>,
    ) {
        use crate::io::{OpenFlags, SharedWalLockKind};

        for second_flags in [OpenFlags::None, OpenFlags::ReadOnly, OpenFlags::NoLock] {
            let temp_file = NamedTempFile::new().unwrap();
            let path = temp_file.path().to_str().unwrap();
            let io = create_io().unwrap();
            let probe = io.open_file(path, OpenFlags::NoLock, false).unwrap();
            let is_locked = || {
                !probe
                    .shared_wal_probe_exclusive_byte(0, SharedWalLockKind::LinuxOfd)
                    .unwrap()
            };

            let first = io.open_file(path, OpenFlags::None, false).unwrap();
            assert!(is_locked(), "{second_flags:?}");

            drop(io.open_file(path, second_flags, false).unwrap());
            assert!(is_locked(), "{second_flags:?}");

            drop(first);
            assert!(!is_locked(), "{second_flags:?}");
        }
    }
}
