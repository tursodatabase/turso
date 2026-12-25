use anyhow::{Context, Result};
use std::{fs, io::Write, path::Path};
use turso::{core::mvcc::replication::MvccLogRead, local, Builder, EncryptionOpts};

#[tokio::test]
async fn encrypted_checkpoint_and_log_restore_rows_and_receipts() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let source = temp.path().join("source.db");
    let db = local::open_for_replication(encrypted(&source)?).await?;
    let writer = local::connect(&db)?;
    assert_eq!(
        writer.pragma_query("journal_mode")?[0][0].to_text(),
        Some("mvcc")
    );
    for sql in [
        "PRAGMA fullfsync=1",
        "PRAGMA synchronous=FULL",
        "PRAGMA mvcc_checkpoint_threshold=-1",
        "CREATE TABLE orders(id INTEGER PRIMARY KEY, note TEXT)",
        "PRAGMA wal_checkpoint(TRUNCATE)",
    ] {
        writer.execute(sql)?;
    }

    let destination = temp.path().join("receiver");
    fs::create_dir(&destination)?;
    let image = destination.join("orders.db");
    let start = writer.with_mvcc_replication_snapshot(|cursor| {
        fs::copy(&source, &image)
            .map_err(|error| turso::core::LimboError::InternalError(error.to_string()))?;
        Ok(cursor.clone())
    })?;
    let mut log = fs::File::create_new(destination.join("orders.db-log"))?;
    assert_eq!(start.offset, start.header.len() as u64);
    log.write_all(&start.header)?;

    let observer = local::connect(&db)?;
    writer.execute("BEGIN CONCURRENT")?;
    writer.execute("INSERT INTO orders VALUES (1, 'paid private order')")?;
    writer.stage_mvcc_commit_receipt(1, [7; 16])?;
    assert_eq!(observer.mvcc_commit_receipt(1)?, None);
    writer.execute("COMMIT")?;
    writer.sync_mvcc_commit_log()?;
    let MvccLogRead::Batch { end, bytes } = writer.read_mvcc_replication_log(&start, 64 * 1024)?
    else {
        anyhow::bail!("expected a complete transaction after the checkpoint")
    };
    let plaintext = b"paid private order";
    assert!(!bytes.is_empty());
    assert!(!bytes.windows(plaintext.len()).any(|w| w == plaintext));
    assert_eq!(end.offset - start.offset, bytes.len() as u64);
    log.write_all(&bytes)?;
    log.sync_all()?;
    drop(log);
    fs::File::options().write(true).open(&image)?.sync_all()?;

    let restored = encrypted(&image)?.build().await?;
    let reader = local::connect(&restored)?;
    assert_eq!(reader.latest_mvcc_commit_receipt()?, Some((1, [7; 16])));
    let mut rows = restored
        .connect()?
        .query("SELECT id, note FROM orders", ())
        .await?;
    let row = rows.next().await?.context("missing restored order")?;
    assert_eq!(row.get::<i64>(0)?, 1);
    assert_eq!(row.get::<String>(1)?, "paid private order");
    assert!(rows.next().await?.is_none());
    assert!(matches!(
        writer.read_mvcc_replication_log(&end, 64 * 1024)?,
        MvccLogRead::Batch { end: tip, bytes } if tip == end && bytes.is_empty()
    ));
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    assert_eq!(
        writer.read_mvcc_replication_log(&end, 64 * 1024)?,
        MvccLogRead::SnapshotRequired
    );
    Ok(())
}

fn encrypted(path: &Path) -> Result<Builder> {
    Ok(Builder::new_local(path.to_str().context("invalid path")?)
        .experimental_encryption(true)
        .with_encryption(EncryptionOpts {
            cipher: "aes256gcm".into(),
            hexkey: "3f".repeat(32),
        }))
}
