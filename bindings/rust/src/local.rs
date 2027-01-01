//! Experimental native access to embedded databases and their MVCC replication logs.

use crate::{Builder, Database, Result};
use std::sync::Arc;

/// Open a writable database file in MVCC mode and enable its native log stream.
/// The database keeps this journal mode for the lifetime of the open handle.
pub async fn open_for_replication(mut builder: Builder) -> Result<Database> {
    builder.enable_mvcc_replication = true;
    builder.build().await
}

/// Open a separate core connection with the database's encryption settings.
///
/// Serialize operations on each returned connection. Use its synchronous SQL
/// methods and explicit transactions to stage receipts with application writes.
/// Each session has its own transaction state and can block on file I/O.
pub fn connect(db: &Database) -> Result<Arc<turso_core::Connection>> {
    Ok(db.inner.connect_core()?)
}
