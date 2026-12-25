use std::sync::Arc;

use turso_sync_engine::Result;

use crate::harness::{database_opts, InProcessServer, Remote, Replica};

#[test]
fn retry_after_first_page_of_mvcc_download() -> Result<()> {
    retry_after_interrupted_download(Remote::new(&["CREATE TABLE items(value TEXT)"])?, None)
}

#[test]
fn retry_after_first_page_of_wal_download_with_large_schema() -> Result<()> {
    let sql = format!(
        "CREATE TABLE items(value TEXT DEFAULT '{}')",
        "x".repeat(8000)
    );
    retry_after_interrupted_download(Remote::new_wal(&[&sql])?, None)
}

#[test]
fn retry_after_truncated_first_page_of_legacy_download() -> Result<()> {
    let remote = Remote::new_wal(&["CREATE TABLE items(value TEXT)"])?;
    for len in [16, 18, 512, 4095] {
        retry_after_interrupted_download(remote.clone(), Some(len))?;
    }
    Ok(())
}

fn retry_after_interrupted_download(remote: Arc<Remote>, prefix_len: Option<u64>) -> Result<()> {
    let dir = Arc::new(tempfile::tempdir()?);
    let server = InProcessServer::new(remote.clone());
    server
        .bootstrap_failure
        .store(1, std::sync::atomic::Ordering::SeqCst);
    let err = Replica::open(&dir, server, database_opts())
        .err()
        .expect("injected failure");
    assert!(err.to_string().contains("interrupted bootstrap"), "{err}");
    // Legacy exports stream bytes and can stop anywhere in the first page.
    if let Some(len) = prefix_len {
        std::fs::File::options()
            .write(true)
            .open(dir.path().join("replica.db"))?
            .set_len(len)?;
    }
    let marker = dir.path().join("replica.db-bootstrap");
    let stale = std::fs::read(&marker)?;
    // Older clients did not mark interrupted downloads.
    std::fs::remove_file(&marker)?;
    let err = Replica::open(&dir, InProcessServer::new(remote.clone()), database_opts())
        .err()
        .expect("ambiguous database");
    assert!(err.to_string().contains("new path"), "{err}");
    std::fs::write(&marker, &stale)?;
    let replica = Replica::open(&dir, InProcessServer::new(remote.clone()), database_opts())?;
    assert_eq!(replica.snapshot()?, remote.snapshot()?);
    assert!(!marker.exists());
    drop(replica);

    // A crash after publishing metadata can leave the marker behind.
    std::fs::write(&marker, &stale)?;
    drop(Replica::open(
        &dir,
        InProcessServer::new(remote.clone()),
        database_opts(),
    )?);
    assert!(!marker.exists());

    // A stale marker cannot authorize replacing a database with captured changes.
    std::fs::write(marker, stale)?;
    std::fs::remove_file(dir.path().join("replica.db-info"))?;
    let err = Replica::open(&dir, InProcessServer::new(remote), database_opts())
        .err()
        .expect("existing replica");
    assert!(
        err.to_string().contains("missing or empty sync metadata"),
        "{err}"
    );
    Ok(())
}

#[test]
fn lost_metadata_does_not_bootstrap_over_an_existing_replica() -> Result<()> {
    let schema = ["CREATE TABLE items(value TEXT)"];
    for remote in [Remote::new(&schema)?, Remote::new_wal(&schema)?] {
        let dir = Arc::new(tempfile::tempdir()?);
        let open = || Replica::open(&dir, InProcessServer::new(remote.clone()), database_opts());
        let replica = open()?;
        replica.execute("INSERT INTO items VALUES ('not pushed')")?;
        let before = replica.snapshot()?;
        drop(replica);

        let info = dir.path().join("replica.db-info");
        let original = std::fs::read(&info)?;
        for empty in [true, false] {
            if empty {
                std::fs::write(&info, [])?;
            } else {
                std::fs::remove_file(&info)?;
            }
            let Err(err) = open() else {
                panic!("bootstrapped over an existing replica");
            };
            assert!(
                err.to_string().contains("missing or empty sync metadata"),
                "{err}"
            );
            assert_eq!(std::fs::read(&info).ok(), empty.then(Vec::new));
        }
        std::fs::write(info, original)?;
        assert_eq!(open()?.snapshot()?, before);
    }
    Ok(())
}

#[test]
fn checkpointed_mvcc_replica_without_log_still_needs_metadata() -> Result<()> {
    let remote = Remote::new(&["CREATE TABLE items(value TEXT)"])?;
    let dir = Arc::new(tempfile::tempdir()?);
    let open = || Replica::open(&dir, InProcessServer::new(remote.clone()), database_opts());
    let replica = open()?;
    replica.execute("INSERT INTO items VALUES ('not pushed')")?;
    replica.checkpoint()?;
    drop(replica);
    std::fs::remove_file(dir.path().join("replica.db-log"))?;
    std::fs::remove_file(dir.path().join("replica.db-info"))?;
    let err = open().err().expect("existing replica");
    assert!(
        err.to_string().contains("missing or empty sync metadata"),
        "{err}"
    );
    assert!(!dir.path().join("replica.db-log").exists());

    // Changing the application ID invalidates the first page's checksum.
    // A stale marker must not turn a damaged, full page into a missing page.
    let path = dir.path().join("replica.db");
    let mut bytes = std::fs::read(&path)?;
    bytes[68] ^= 1;
    std::fs::write(&path, &bytes)?;
    std::fs::write(
        dir.path().join("replica.db-bootstrap"),
        b"turso-bootstrap-v1",
    )?;
    assert!(open().is_err());
    assert_eq!(std::fs::read(&path)?, bytes);
    Ok(())
}

#[test]
fn plaintext_zero_page_generation_base_starts_in_mvcc_mode() -> Result<()> {
    let remote = Remote::new(&[
        "CREATE TABLE items(value TEXT)",
        "INSERT INTO items VALUES ('log-only value')",
    ])?;
    let dir = Arc::new(tempfile::tempdir()?);
    let replica = Replica::open(
        &dir,
        InProcessServer::with_empty_base(remote.clone()),
        database_opts(),
    )?;
    assert!(replica.is_mvcc());
    assert_eq!(replica.snapshot()?, remote.snapshot()?);
    Ok(())
}
