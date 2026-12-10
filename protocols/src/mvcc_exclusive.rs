//! The exclusive transaction of MVCC. An exclusive transaction is the only
//! writer: no other transaction commits writes between its begin timestamp and
//! its commit. `MvStore::exclusive_tx` holds the ID of the exclusive
//! transaction, or `NO_EXCLUSIVE_TX`.
//!
//! The acquire in `core/mvcc/database/mod.rs` does a compare-and-swap of
//! `exclusive_tx` under the clock lock. It then scans the transaction map with
//! [`blocks_acquire`] and reads `last_committed_tx_ts` with
//! [`committed_since_begin`]. A commit checks [`commit_conflict`] under the
//! clock lock before it stores `Preparing`.

use crate::mvcc_visibility::TxState;

/// The value of `exclusive_tx` when no transaction holds the exclusive lock.
/// Transaction IDs start at 1, so no transaction has this ID.
pub const NO_EXCLUSIVE_TX: u64 = 0;

/// `is_exclusive_tx`: `tx_id` holds the exclusive lock.
pub fn is_holder(holder: u64, tx_id: u64) -> bool {
    holder == tx_id
}

/// The check of `CommitState::Initial`: another transaction holds the
/// exclusive lock, so the commit of `tx_id` must not store `Preparing` when it
/// has writes.
pub fn commit_conflict(holder: u64, tx_id: u64) -> bool {
    holder != tx_id && holder != NO_EXCLUSIVE_TX
}

/// One entry of the scan of `has_committing_tx_other_than`: the transaction
/// `other_id` in the state `other` stops the acquire of `tx_id`. It stops the
/// acquire when it prepares, or when it committed after the begin timestamp
/// of `tx_id`. `begin_ts` is `None` when `tx_id` is not in the map.
pub fn blocks_acquire(tx_id: u64, begin_ts: Option<u64>, other_id: u64, other: TxState) -> bool {
    if other_id == tx_id {
        return false;
    }
    match other {
        TxState::Preparing(_) => true,
        TxState::Committed(end_ts) => match begin_ts {
            Some(b) => end_ts > b,
            None => false,
        },
        _ => false,
    }
}

/// The check of `last_committed_tx_ts`: a transaction committed after the
/// begin timestamp, so the acquire must fail.
pub fn committed_since_begin(begin_ts: u64, last_committed: u64) -> bool {
    begin_ts < last_committed
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commit_conflicts() {
        assert!(!commit_conflict(NO_EXCLUSIVE_TX, 5));
        assert!(!commit_conflict(5, 5));
        assert!(commit_conflict(6, 5));
    }

    #[test]
    fn acquire_blockers() {
        assert!(!blocks_acquire(5, Some(10), 5, TxState::Preparing(11)));
        assert!(blocks_acquire(5, Some(10), 6, TxState::Preparing(11)));
        assert!(blocks_acquire(5, Some(10), 6, TxState::Committed(11)));
        assert!(!blocks_acquire(5, Some(10), 6, TxState::Committed(9)));
        assert!(!blocks_acquire(5, None, 6, TxState::Committed(11)));
        assert!(!blocks_acquire(5, Some(10), 6, TxState::Active));
        assert!(!blocks_acquire(5, Some(10), 6, TxState::Aborted));
    }

    #[test]
    fn committed_since_begins() {
        assert!(committed_since_begin(10, 11));
        assert!(!committed_since_begin(10, 10));
    }
}
