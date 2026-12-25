use std::sync::atomic::Ordering;
use std::sync::Arc;

use tempfile::TempDir;
use turso_core::{ConnectOpts, Database, LimboError, MemoryIO, SessionRole};
use turso_sqlite::SqliteDialect;

use crate::common::ExecRows;

#[test]
fn extension_vfs_locks_the_files_that_it_opens() {
    let memory_db = Database::open_file(
        Arc::new(MemoryIO::new()),
        ":memory:",
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let memory_conn = memory_db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    memory_conn.register_static_extension(|api| {
        let result = unsafe { locking_vfs::register_LockingVfs(api) };
        assert!(result.is_ok());
    });
    let open = |path: &std::path::Path| {
        memory_conn.open_new(
            path.to_str().unwrap(),
            locking_vfs::VFS_NAME,
            Arc::new(SqliteDialect),
        )
    };
    let dir = TempDir::new().unwrap();

    let (_io, db) = open(&dir.path().join("free.db")).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t(x)").unwrap();
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT x FROM t");
    assert_eq!(rows, vec![(1,)]);
    let unlocks_while_open = locking_vfs::UNLOCKS.load(Ordering::SeqCst);
    drop(conn);
    drop(db);

    assert_ne!(locking_vfs::CLOSES.load(Ordering::SeqCst), 0);
    assert_eq!(
        locking_vfs::CLOSES_WITH_WRONG_SELF.load(Ordering::SeqCst),
        0,
        "close must receive the VFS that opened the file"
    );
    let locks = locking_vfs::LOCKS.load(Ordering::SeqCst);
    assert_ne!(locks, 0, "opening a file must lock it");
    assert_eq!(unlocks_while_open, 0);
    assert_eq!(locking_vfs::UNLOCKS.load(Ordering::SeqCst), locks);

    locking_vfs::LOCKED_BY_OTHER_PROCESS.store(true, Ordering::SeqCst);
    let result = open(&dir.path().join("locked.db"));
    assert!(
        matches!(result, Err(LimboError::Busy)),
        "expected Busy, got {:?}",
        result.err()
    );
    assert_eq!(
        locking_vfs::UNLOCKS.load(Ordering::SeqCst),
        locks,
        "a refused lock must not be released"
    );
}

#[allow(
    dead_code,
    reason = "VfsDerive also generates the registration for static builds"
)]
mod locking_vfs {
    use std::fs::{File, OpenOptions};
    use std::io::{Read, Seek, SeekFrom, Write};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use turso_ext::{BufferRef, Callback, ExtResult, ResultCode, VfsDerive, VfsExtension, VfsFile};

    pub(super) const VFS_NAME: &str = "locking_test_vfs";
    pub(super) static LOCKED_BY_OTHER_PROCESS: AtomicBool = AtomicBool::new(false);
    pub(super) static LOCKS: AtomicUsize = AtomicUsize::new(0);
    pub(super) static UNLOCKS: AtomicUsize = AtomicUsize::new(0);
    pub(super) static CLOSES: AtomicUsize = AtomicUsize::new(0);
    pub(super) static CLOSES_WITH_WRONG_SELF: AtomicUsize = AtomicUsize::new(0);

    const MARKER: u64 = 0x7475_7273_6f5f_7666;

    #[derive(VfsDerive)]
    pub(super) struct LockingVfs {
        marker: u64,
    }

    impl Default for LockingVfs {
        fn default() -> Self {
            Self { marker: MARKER }
        }
    }

    // A panic in these functions aborts the process, so they count and the test asserts.
    impl VfsExtension for LockingVfs {
        const NAME: &'static str = VFS_NAME;
        type File = LockingFile;

        fn open_file(&self, path: &str, _flags: i32, _direct: bool) -> ExtResult<LockingFile> {
            OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(path)
                .map(LockingFile)
                .map_err(|_| ResultCode::Error)
        }

        fn remove_file(&self, path: &str) -> ExtResult<()> {
            std::fs::remove_file(path).map_err(|_| ResultCode::Error)
        }

        fn close(&self, _file: LockingFile) -> ExtResult<()> {
            CLOSES.fetch_add(1, Ordering::SeqCst);
            if self.marker != MARKER {
                CLOSES_WITH_WRONG_SELF.fetch_add(1, Ordering::SeqCst);
            }
            Ok(())
        }
    }

    pub(super) struct LockingFile(File);

    impl VfsFile for LockingFile {
        fn lock(&mut self, _exclusive: bool) -> ExtResult<()> {
            if LOCKED_BY_OTHER_PROCESS.load(Ordering::SeqCst) {
                return Err(ResultCode::Busy);
            }
            LOCKS.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn unlock(&self) -> ExtResult<()> {
            UNLOCKS.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn read(&mut self, mut buf: BufferRef, offset: i64, cb: Callback) -> ExtResult<()> {
            let read = self
                .0
                .seek(SeekFrom::Start(offset as u64))
                .and_then(|_| self.0.read(&mut buf))
                .map_err(|_| ResultCode::Error)?;
            cb(read as i32);
            Ok(())
        }

        fn write(&mut self, buf: BufferRef, offset: i64, cb: Callback) -> ExtResult<()> {
            self.0
                .seek(SeekFrom::Start(offset as u64))
                .and_then(|_| self.0.write_all(&buf))
                .map_err(|_| ResultCode::Error)?;
            cb(buf.len() as i32);
            Ok(())
        }

        fn sync(&self, cb: Callback) -> ExtResult<()> {
            self.0.sync_all().map_err(|_| ResultCode::Error)?;
            cb(0);
            Ok(())
        }

        fn truncate(&self, len: i64, cb: Callback) -> ExtResult<()> {
            self.0.set_len(len as u64).map_err(|_| ResultCode::Error)?;
            cb(0);
            Ok(())
        }

        fn size(&self) -> i64 {
            self.0.metadata().map_or(-1, |m| m.len() as i64)
        }
    }
}
