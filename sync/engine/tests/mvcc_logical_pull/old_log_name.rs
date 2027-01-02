//! A replica that an older version created. Its name does not end in `.db`, and its logical log has
//! the old name: `replica.db-log` for `replica.sqlite`.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use tempfile::TempDir;
use turso_core::{Buffer, Completion, MemoryIO, OpenFlags, PlatformIO, IO};

use crate::harness::{InProcessServer, Remote, Replica};

/// With page pulls, the checkpoint of the sync engine empties the old log and opens a second
/// `Database` of the replica. A commit after it must be in the log that the next open reads.
#[test]
fn commit_after_a_checkpoint_is_kept() {
    for in_memory in [false, true] {
        let old = OldReplica::new(
            in_memory,
            Some(false),
            &["INSERT INTO items VALUES (2, 'local')"],
        );
        let replica = old.open(InProcessServer::new(old.remote.clone()));
        replica.checkpoint().unwrap();
        replica
            .execute("INSERT INTO items VALUES (3, 'after checkpoint')")
            .unwrap();
        let expected = replica.snapshot().unwrap();
        assert_eq!(replica.pending_local_changes().unwrap(), 2);
        drop(replica);

        let replica = old.open(InProcessServer::new(old.remote.clone()));
        assert_eq!(replica.snapshot().unwrap(), expected, "{in_memory}");
        assert_eq!(replica.pending_local_changes().unwrap(), 2, "{in_memory}");
    }
}

/// A replace-base pull that fails after the snapshot must restore the log that the replica uses.
#[test]
fn failed_replacement_restores_the_replica() {
    for in_memory in [false, true] {
        let old = OldReplica::new(in_memory, None, &[LOCAL_INDEX]);
        old.remote.execute_transaction(&[REMOTE_DUPLICATE]).unwrap();
        let replica = old.open(InProcessServer::with_replacement(old.remote.clone()));
        let before = replica.snapshot().unwrap();
        assert!(replica.pull().is_err());
        assert_eq!(replica.snapshot().unwrap(), before, "{in_memory}");
        replica
            .execute("INSERT INTO items VALUES (4, 'after the pull')")
            .unwrap();
        let expected = replica.snapshot().unwrap();
        drop(replica);

        let replica = old.open(InProcessServer::new(old.remote.clone()));
        assert_eq!(replica.snapshot().unwrap(), expected, "{in_memory}");
    }
}

/// `replica.db-log` is also the log of `replica.db`, which can commit during the pull. So a replica
/// `replica.sqlite` that has its own log must not back up or restore that file. Here the file is a
/// directory, so a pull that copies it fails.
#[test]
fn replacement_does_not_use_the_log_of_another_database() {
    let dir = Arc::new(tempfile::tempdir().unwrap());
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let path = dir.path().join("replica.sqlite");
    let path = path.to_str().unwrap();
    let remote = remote();
    let server = InProcessServer::new(remote.clone());
    drop(Replica::open_at_path(&dir, server, None, io.clone(), path).unwrap());
    remote.execute_transaction(&[REMOTE_DUPLICATE]).unwrap();
    std::fs::create_dir(dir.path().join("replica.db-log")).unwrap();

    let server = InProcessServer::with_replacement(remote.clone());
    let replica = Replica::open_at_path(&dir, server, None, io, path).unwrap();
    replica.pull().unwrap();
    assert_eq!(replica.snapshot().unwrap(), remote.snapshot().unwrap());
}

/// The replay of this local index fails on the rows of [`REMOTE_DUPLICATE`].
const LOCAL_INDEX: &str = "CREATE UNIQUE INDEX local_unique ON items(value)";
const REMOTE_DUPLICATE: &str = "INSERT INTO items VALUES (9, 'base')";

fn remote() -> Arc<Remote> {
    Remote::new(&[
        "CREATE TABLE items(id INTEGER PRIMARY KEY, value TEXT)",
        "INSERT INTO items VALUES (1, 'base')",
    ])
    .unwrap()
}

struct OldReplica {
    remote: Arc<Remote>,
    logical_mvcc_pull: Option<bool>,
    dir: Arc<TempDir>,
    io: Arc<dyn IO>,
    path: PathBuf,
}

impl OldReplica {
    /// Runs `statements` in a replica, closes it, and gives its log the old name. With
    /// `in_memory`, moves its files to a `MemoryIO`, which the OS file system cannot see, like the
    /// storage of the browser.
    fn new(in_memory: bool, logical_mvcc_pull: Option<bool>, statements: &[&str]) -> Self {
        let dir = Arc::new(tempfile::tempdir().unwrap());
        let mut old = Self {
            remote: remote(),
            logical_mvcc_pull,
            io: Arc::new(PlatformIO::new().unwrap()),
            path: dir.path().join("replica.sqlite"),
            dir,
        };
        let replica = old.open(InProcessServer::new(old.remote.clone()));
        for statement in statements {
            replica.execute(statement).unwrap();
        }
        drop(replica);
        let log = old.dir.path().join("replica.sqlite-log");
        let old_log = old.dir.path().join("replica.db-log");
        assert!(std::fs::metadata(&log).unwrap().len() > 56, "no commits");
        std::fs::rename(log, old_log).unwrap();
        if in_memory {
            let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
            for entry in std::fs::read_dir(old.dir.path()).unwrap() {
                let path = entry.unwrap().path();
                // The engine keeps the metadata in the host storage.
                if !path.to_str().unwrap().ends_with("-info") {
                    move_into_io(&io, &path);
                }
            }
            old.io = io;
        }
        old
    }

    fn open(&self, server: InProcessServer) -> Replica {
        Replica::open_at_path(
            &self.dir,
            server,
            self.logical_mvcc_pull,
            self.io.clone(),
            self.path.to_str().unwrap(),
        )
        .unwrap()
    }
}

fn move_into_io(io: &Arc<dyn IO>, path: &Path) {
    let data = std::fs::read(path).unwrap();
    std::fs::remove_file(path).unwrap();
    let file = io
        .open_file(path.to_str().unwrap(), OpenFlags::Create, false)
        .unwrap();
    if !data.is_empty() {
        let written = Completion::new_write(|_| {});
        let written = file
            .pwrite(0, Arc::new(Buffer::new(data)), written)
            .unwrap();
        io.wait_for_completion(written).unwrap();
    }
}
