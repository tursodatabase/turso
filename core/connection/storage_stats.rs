use super::{Connection, Row};
use crate::storage::sqlite3_ondisk::DatabaseHeader;
use crate::sync::Arc;
use crate::types::IOResult;
use crate::{LimboError, Result, Statement, MAIN_DB_ID};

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
    /// [`StorageStats::reject_impossible_free_count`] makes sure of it.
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
    state: StorageStatsReadState,
}

enum StorageStatsReadState {
    Start,
    Running {
        statement: Box<Statement>,
        /// The result for the row of the statement. An error stays here until
        /// the statement has ended its transaction.
        stats: Option<Result<StorageStats>>,
    },
    /// The statement and its transaction have ended. A read that pauses here
    /// does not run the statement again.
    Finished(StorageStats),
}

#[cfg(any(test, injected_yields))]
#[derive(Debug, Clone, Copy)]
pub enum StorageStatsYieldPoint {
    /// The transaction of the statement no longer keeps a checkpoint away.
    AfterStatement,
}

#[cfg(any(test, injected_yields))]
impl crate::mvcc::yield_hooks::YieldPointMarker for StorageStatsYieldPoint {
    const POINT_COUNT: u8 = 1;

    fn ordinal(self) -> u8 {
        match self {
            StorageStatsYieldPoint::AfterStatement => 0,
        }
    }
}

impl StorageStatsRead {
    /// Reads the counts in a read transaction, or in the open transaction of
    /// the connection, whatever role the user set.
    ///
    /// On [`IOResult::IO`], wait for the completions and call `read` again. Do
    /// not run other statements on the connection until the read has returned
    /// [`IOResult::Done`] or an error, or is dropped.
    ///
    /// # Errors
    ///
    /// No error undoes a write that the caller made before the read.
    ///
    /// - [`LimboError::Busy`]: a checkpoint ran for longer than the busy
    ///   handler of the connection waits.
    /// - [`LimboError::Corrupt`]: the header counts free pages, but not more
    ///   pages than free pages.
    pub fn read(&mut self) -> Result<IOResult<StorageStats>> {
        loop {
            match &mut self.state {
                StorageStatsReadState::Start => {
                    let statement = self.connection.prepare_engine_metadata_read(
                        "SELECT * FROM pragma_page_size(), pragma_page_count(), pragma_freelist_count()",
                    )?;
                    self.state = StorageStatsReadState::Running {
                        statement: Box::new(statement),
                        stats: None,
                    };
                }
                StorageStatsReadState::Running { statement, stats } => {
                    crate::return_if_io!(statement.run_with_row_callback_nonblock(|row| {
                        // Under MVCC the row is not used, but the statement is
                        // needed. It waits for a checkpoint with the busy
                        // handler, and its transaction holds off the next one
                        // until both counts are read. Otherwise a checkpoint
                        // could move rows from the log into pages between the
                        // two reads, and neither would count them.
                        *stats = Some(match self.connection.storage_stats_without_io() {
                            Ok(Some(stats)) => Ok(stats),
                            Ok(None) => StorageStats::from_pragma_row(row),
                            Err(error) => Err(error),
                        });
                        Ok(())
                    }));
                    let stats = stats.take();
                    // If the result is an error, the next call reads again.
                    self.state = StorageStatsReadState::Start;
                    let stats = stats.ok_or_else(|| {
                        LimboError::InternalError("storage stats query returned no row".to_string())
                    })??;
                    self.state = StorageStatsReadState::Finished(stats);

                    #[cfg(any(test, injected_yields))]
                    if let Some(result) = crate::mvcc::yield_hooks::maybe_inject_io_yield(
                        self.connection.yield_injector().as_ref(),
                        0,
                        0,
                        StorageStatsYieldPoint::AfterStatement,
                    ) {
                        return Ok(result);
                    }
                }
                StorageStatsReadState::Finished(stats) => {
                    let stats = *stats;
                    self.state = StorageStatsReadState::Start;

                    return Ok(IOResult::Done(stats));
                }
            }
        }
    }
}

impl StorageStats {
    /// The page counts from the row of the pragmas `page_size`, `page_count`
    /// and `freelist_count`, for a database without a logical log.
    fn from_pragma_row(row: &Row) -> Result<Self> {
        let count = |idx| {
            u32::try_from(row.get::<i64>(idx)?)
                .map_err(|_| LimboError::InternalError("negative storage count".to_string()))
        };

        Self {
            page_size: count(0)?,
            page_count: count(1)?,
            freelist_count: count(2)?,
            logical_log_bytes: 0,
        }
        .reject_impossible_free_count()
    }

    /// The page counts from `header`, for a database whose logical log has
    /// `logical_log_bytes`.
    fn from_header(header: &DatabaseHeader, logical_log_bytes: u64) -> Result<Self> {
        Self {
            page_size: header.page_size.get(),
            page_count: header.database_size.get(),
            freelist_count: header.freelist_pages.get(),
            logical_log_bytes,
        }
        .reject_impossible_free_count()
    }

    /// Returns [`LimboError::Corrupt`] when more pages are free than can be.
    /// Only a damaged header counts so many, and the used pages would then be 0
    /// or a negative count.
    fn reject_impossible_free_count(self) -> Result<Self> {
        // Page 1 holds the header, so it is never free.
        let max_free = self.page_count.saturating_sub(1);

        if self.freelist_count > max_free {
            return Err(LimboError::Corrupt(format!(
                "the header counts {} free pages, but only {} pages",
                self.freelist_count, self.page_count
            )));
        }

        Ok(self)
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
            state: StorageStatsReadState::Start,
        }
    }

    /// The storage counts of the main database, from the header that MVCC keeps
    /// in memory. Returns None without MVCC. This never waits for storage, so a
    /// function of a running statement can call it.
    ///
    /// With the experimental passive checkpoint the counts are not exact. Rows
    /// that the checkpoint left in the log count two times. A transaction that
    /// was open during the checkpoint can put the old page counts back when it
    /// commits.
    ///
    /// Public only because the PostgreSQL frontend is a separate crate. An
    /// embedder uses [`Connection::storage_stats`], which works in each mode.
    ///
    /// # Errors
    ///
    /// - [`LimboError::Busy`]: a blocking checkpoint runs. This cannot happen in
    ///   an open transaction.
    /// - [`LimboError::Corrupt`]: as for [`StorageStatsRead::read`].
    #[doc(hidden)]
    pub fn storage_stats_without_io(&self) -> Result<Option<StorageStats>> {
        let Some(mv_store) = self.mv_store_for_db(MAIN_DB_ID) else {
            return Ok(None);
        };

        // A blocking checkpoint counts its pages in the header before it
        // empties the log. Between these steps the same rows are in both.
        let _hold = mv_store.hold_off_blocking_checkpoint()?;

        // Read the log first. A passive checkpoint between the two reads
        // then cannot empty the log before its pages are counted.
        let logical_log_bytes = mv_store.logical_log_offset();

        // Not the header of the transaction: a passive checkpoint can have
        // copied rows out of the log after the transaction started.
        mv_store
            .with_header(
                |header| StorageStats::from_header(header, logical_log_bytes),
                None,
            )?
            .map(Some)
    }
}
