//! The poison flag of the WAL fsync (`sync_failed` of the WAL coordination).
//! A failed fsync can drop the dirty pages and mark them clean, and Linux
//! reports a writeback error to one fsync only. So after a WAL fsync fails, a
//! later fsync that returns Ok does not prove that the frames are on disk.
//!
//! `sync_wal_file` in `core/storage/wal.rs` calls [`on_submit`] before it
//! starts a WAL fsync, and calls [`on_complete`] when a WAL fsync ends.

/// What `sync_wal_file` does with a new WAL fsync.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SubmitDecision {
    /// Fail the fsync without a sync, because an earlier WAL fsync failed.
    Refuse,
    /// Start the fsync.
    Start,
}

/// The result of a WAL fsync.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncResult {
    Ok,
    /// The kernel or the I/O backend reported an error.
    Err,
    /// `IO::cancel` aborted the fsync. The kernel did not report an error.
    Aborted,
}

/// The decision for a new WAL fsync. `poisoned` is the value of `sync_failed`.
/// The WAL stays poisoned until the database is opened again and recovered
/// from the file.
pub fn on_submit(poisoned: bool) -> SubmitDecision {
    if poisoned {
        SubmitDecision::Refuse
    } else {
        SubmitDecision::Start
    }
}

/// Returns `true` when the WAL fsync that ended with `result` must set
/// `sync_failed`. An aborted fsync comes from `IO::cancel`, not from the
/// kernel, so it does not fail the later fsyncs.
pub fn on_complete(result: SyncResult) -> bool {
    match result {
        SyncResult::Err => true,
        SyncResult::Ok | SyncResult::Aborted => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn submit_decisions() {
        assert_eq!(on_submit(false), SubmitDecision::Start);
        assert_eq!(on_submit(true), SubmitDecision::Refuse);
    }

    #[test]
    fn complete_decisions() {
        assert!(!on_complete(SyncResult::Ok));
        assert!(on_complete(SyncResult::Err));
        assert!(!on_complete(SyncResult::Aborted));
    }
}
