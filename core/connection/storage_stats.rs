use super::Connection;
use crate::sync::Arc;
use crate::types::IOResult;
use crate::{LimboError, Result, Statement};

/// How much storage the main database uses, read by
/// [`Connection::storage_stats`].
///
/// The pages of the database are `file_bytes`, which is `used_bytes` plus
/// `free_bytes`. The MVCC logical log is not made of pages, so no other
/// size counts `logical_log_bytes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StorageStats {
    page_size: u32,
    page_count: u32,
    /// Less than `page_count`, or 0 in a database without pages:
    /// [`StorageStatsRead::read`] refuses a header that counts otherwise.
    freelist_count: u32,
    logical_log_bytes: u64,
}

impl StorageStats {
    /// The page size in bytes, as `PRAGMA page_size` returns it.
    pub fn page_size(&self) -> u32 {
        self.page_size
    }

    /// The pages in the database, as `PRAGMA page_count` returns it. Under
    /// MVCC this counts the pages as of the last checkpoint of the logical
    /// log: rows committed since then are only in the log.
    pub fn page_count(&self) -> u32 {
        self.page_count
    }

    /// The unused pages, as `PRAGMA freelist_count` returns it. Under MVCC,
    /// as of the last checkpoint, like `page_count`.
    pub fn freelist_count(&self) -> u32 {
        self.freelist_count
    }

    /// The bytes written to the MVCC logical log since its last checkpoint,
    /// which holds every change committed since then, deleted and replaced
    /// rows included. 0 without MVCC.
    pub fn logical_log_bytes(&self) -> u64 {
        self.logical_log_bytes
    }

    /// The bytes of all the pages of the database, used and free. After a
    /// `TRUNCATE` checkpoint that copies all of the WAL, the database file
    /// has this size. At other times the file can be smaller, because some
    /// pages are only in the WAL, or larger, because only that checkpoint
    /// makes the file shorter.
    pub fn file_bytes(&self) -> u64 {
        u64::from(self.page_size) * u64::from(self.page_count)
    }

    /// The bytes of the unused pages. They stay in the database file, and
    /// the database uses them again before it makes the file larger.
    pub fn free_bytes(&self) -> u64 {
        u64::from(self.page_size) * u64::from(self.freelist_count)
    }

    /// The bytes of the pages that are not free: `file_bytes` without
    /// `free_bytes`. These pages hold the schema, the tables and the
    /// indexes. Under MVCC, as of the last checkpoint, like `page_count`.
    #[turso_macros::spec(
        requires: self.freelist_count <= self.page_count,
        ensures: |out| *out + self.free_bytes() == self.file_bytes(),
    )]
    pub fn used_bytes(&self) -> u64 {
        u64::from(self.page_size) * u64::from(self.page_count - self.freelist_count)
    }
}

/// A read of [`StorageStats`], started by [`Connection::storage_stats`].
pub struct StorageStatsRead {
    connection: Arc<Connection>,
    statement: Option<Statement>,
    stats: Option<StorageStats>,
}

impl StorageStatsRead {
    /// Reads the counts with a query of the engine's own, which the role the
    /// connection's user set does not limit. It runs like a top-level
    /// statement, in its own read transaction when no transaction is open.
    /// Returns [`IOResult::IO`] when the query waits for storage: wait for
    /// the completions and call `read` again. Do not run other statements
    /// on the connection until it returns [`IOResult::Done`] or an error,
    /// or until this value is dropped. Returns [`LimboError::Corrupt`]
    /// when the header counts free pages, but not more pages than free
    /// pages. That error is about the read only: it does not undo a write
    /// that the caller made before the read.
    pub fn read(&mut self) -> Result<IOResult<StorageStats>> {
        let statement = match &mut self.statement {
            Some(statement) => statement,
            None => self
                .statement
                .insert(self.connection.prepare_engine_metadata_read(
                "SELECT * FROM pragma_page_size(), pragma_page_count(), pragma_freelist_count()",
            )?),
        };
        let stats = &mut self.stats;
        crate::return_if_io!(statement.run_with_row_callback_nonblock(|row| {
            let count = |idx| {
                u32::try_from(row.get::<i64>(idx)?)
                    .map_err(|_| LimboError::InternalError("negative storage count".to_string()))
            };
            *stats = Some(StorageStats {
                page_size: count(0)?,
                page_count: count(1)?,
                freelist_count: count(2)?,
                logical_log_bytes: 0,
            });
            Ok(())
        }));
        let mut stats = self.stats.ok_or_else(|| {
            LimboError::InternalError("storage stats query returned no row".to_string())
        })?;
        // Page 1 is never free, so the free pages are fewer than the pages.
        // A database without pages has no free pages. Only a damaged header
        // counts otherwise. Without this check the used pages would be 0
        // or a negative count.
        if stats.freelist_count != 0 && stats.freelist_count >= stats.page_count {
            return Err(LimboError::Corrupt(format!(
                "the header counts {} free pages, but only {} pages",
                stats.freelist_count, stats.page_count
            )));
        }
        if let Some(mv_store) = self.connection.mv_store().as_ref() {
            stats.logical_log_bytes = mv_store.logical_log_offset();
        }
        Ok(IOResult::Done(stats))
    }
}

impl Connection {
    /// Starts reading the page size, page count and freelist count of the
    /// main database, and the size of its MVCC logical log. An embedder uses
    /// it to measure the database on a user's connection, whatever role the
    /// user set.
    pub fn storage_stats(self: &Arc<Connection>) -> StorageStatsRead {
        StorageStatsRead {
            connection: self.clone(),
            statement: None,
            stats: None,
        }
    }
}
