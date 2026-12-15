//! Three durability decisions of MVCC. A checkpoint writes the committed
//! versions up to a snapshot timestamp to the B-tree and publishes the
//! snapshot as the durable boundary. Recovery replays only the log frames
//! above that boundary, and the logical log is truncated only when no frame
//! above the boundary is in it.
//!
//! - [`checkpoint_snapshot_ts`] picks the snapshot below each commit that is
//!   still `Preparing`.
//! - [`replay_frame`] is the recovery filter of a log frame.
//! - [`log_truncate_ok`] is the guard of the truncate of the logical log.

/// `MvStore::checkpoint_snapshot_ts` in `core/mvcc/database/mod.rs`: the
/// snapshot of a checkpoint. `last_committed` is `last_committed_tx_ts`.
/// `inflight_floor` is the smallest end timestamp of a `Preparing`
/// transaction, or `u64::MAX` when there is none. The snapshot is below
/// `inflight_floor`, because the checkpoint does not write a commit that is
/// not `Committed`, and recovery does not replay a frame at or below the
/// snapshot.
pub fn checkpoint_snapshot_ts(last_committed: u64, inflight_floor: u64) -> u64 {
    let below_floor = inflight_floor.saturating_sub(1);
    if last_committed < below_floor {
        last_committed
    } else {
        below_floor
    }
}

/// The recovery of the logical log in `core/mvcc/database/mod.rs`: the frame
/// with `commit_ts` is replayed. A frame at or below `replay_cutoff_ts` is
/// already in the B-tree.
pub fn replay_frame(commit_ts: u64, replay_cutoff_ts: u64) -> bool {
    commit_ts > replay_cutoff_ts
}

/// `LogicalLog::truncate` in `core/mvcc/persistent_storage/logical_log.rs`:
/// the log can be truncated, because each frame in it is at or below the
/// checkpointed `boundary`.
pub fn log_truncate_ok(max_appended_commit_ts: u64, boundary: u64) -> bool {
    max_appended_commit_ts <= boundary
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_without_inflight_is_last_committed() {
        assert_eq!(checkpoint_snapshot_ts(10, u64::MAX), 10);
        assert_eq!(checkpoint_snapshot_ts(0, u64::MAX), 0);
    }

    #[test]
    fn snapshot_is_below_inflight() {
        assert_eq!(checkpoint_snapshot_ts(1000, 500), 499);
        assert_eq!(checkpoint_snapshot_ts(10, 11), 10);
        assert_eq!(checkpoint_snapshot_ts(10, 10), 9);
        assert_eq!(checkpoint_snapshot_ts(10, 0), 0);
    }

    #[test]
    fn replay_only_above_cutoff() {
        assert!(!replay_frame(5, 5));
        assert!(!replay_frame(4, 5));
        assert!(replay_frame(6, 5));
    }

    #[test]
    fn truncate_only_at_or_below_boundary() {
        assert!(log_truncate_ok(5, 5));
        assert!(log_truncate_ok(5, u64::MAX));
        assert!(!log_truncate_ok(6, 5));
    }
}
