use std::sync::Arc;

use turso_sync_engine::Result;

use crate::harness::{database_opts, InProcessServer, Remote, Replica};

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
