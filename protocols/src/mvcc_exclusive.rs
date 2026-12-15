//! The exclusive transaction of MVCC. An exclusive transaction is the only
//! writer: no other transaction commits writes between its begin timestamp and
//! its commit. `MvStore::exclusive_tx` holds the ID of the exclusive
//! transaction, or `NO_EXCLUSIVE_TX`.
//!
//! `core/mvcc/database/mod.rs` calls these functions inside its atomic
//! actions. A function gets the values that the action reads and gives the
//! values that it writes. The acquire does a compare-and-swap of
//! `exclusive_tx` with [`acquire`] under the clock lock. It then scans the
//! transaction map with [`blocks_acquire`] and reads `last_committed_tx_ts`
//! with [`committed_since_begin`]. A commit checks [`commit_conflict`] and
//! stores the state that [`prepare_state`] gives under the clock lock. It
//! raises `last_committed_tx_ts` with [`publish`] and releases `exclusive_tx`
//! with [`release`].

/// The state of an MVCC transaction. `core/mvcc/database/mod.rs` re-exports it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransactionState {
    Active,
    /// The transaction prepares to commit at this end timestamp.
    Preparing(u64),
    Aborted,
    Terminated,
    Committed(u64),
}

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

/// The compare-and-swap of `acquire_exclusive_tx`: the new value of
/// `exclusive_tx` when `tx_id` gets the exclusive lock, or `None` when another
/// transaction holds it.
pub fn acquire(holder: u64, tx_id: u64) -> Option<u64> {
    if holder == NO_EXCLUSIVE_TX {
        Some(tx_id)
    } else {
        None
    }
}

/// `release_exclusive_tx`: the new value of `exclusive_tx` when `tx_id`
/// releases the exclusive lock, or `None` when `tx_id` does not hold it.
pub fn release(holder: u64, tx_id: u64) -> Option<u64> {
    if holder == tx_id {
        Some(NO_EXCLUSIVE_TX)
    } else {
        None
    }
}

/// The end of the closure of `CommitState::Initial`: the state to store, or
/// `None` when the commit fails. A commit with writes fails on a conflict with
/// the exclusive transaction or on a schema conflict. A read-only commit does
/// not fail.
pub fn prepare_state(
    exclusive_conflict: bool,
    schema_conflict: bool,
    read_only: bool,
    end_ts: u64,
) -> Option<TransactionState> {
    if !(exclusive_conflict || schema_conflict) || read_only {
        Some(TransactionState::Preparing(end_ts))
    } else {
        None
    }
}

/// `publish_committed_tx`: the new value of `last_committed_tx_ts` after a
/// commit at `end_ts`, or `None` when a later commit already raised it. The
/// value never goes down, because the checkpoint uses it as a watermark.
pub fn publish(last_committed: u64, end_ts: u64) -> Option<u64> {
    if last_committed < end_ts {
        Some(end_ts)
    } else {
        None
    }
}

/// One entry of the scan of `has_committing_tx_other_than`: the transaction
/// `other_id` in the state `other` stops the acquire of `tx_id`. It stops the
/// acquire when it prepares, or when it committed after the begin timestamp
/// of `tx_id`. `begin_ts` is `None` when `tx_id` is not in the map.
pub fn blocks_acquire(
    tx_id: u64,
    begin_ts: Option<u64>,
    other_id: u64,
    other: TransactionState,
) -> bool {
    if other_id == tx_id {
        return false;
    }
    match other {
        TransactionState::Preparing(_) => true,
        TransactionState::Committed(end_ts) => match begin_ts {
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
    fn acquires_and_releases() {
        assert_eq!(acquire(NO_EXCLUSIVE_TX, 5), Some(5));
        assert_eq!(acquire(6, 5), None);
        assert_eq!(release(5, 5), Some(NO_EXCLUSIVE_TX));
        assert_eq!(release(6, 5), None);
        assert_eq!(release(NO_EXCLUSIVE_TX, 5), None);
    }

    #[test]
    fn prepare_states() {
        let preparing = Some(TransactionState::Preparing(7));
        assert_eq!(prepare_state(false, false, false, 7), preparing);
        assert_eq!(prepare_state(true, false, false, 7), None);
        assert_eq!(prepare_state(false, true, false, 7), None);
        assert_eq!(prepare_state(true, true, true, 7), preparing);
    }

    #[test]
    fn publishes() {
        assert_eq!(publish(3, 5), Some(5));
        assert_eq!(publish(5, 5), None);
        assert_eq!(publish(6, 5), None);
    }

    #[test]
    fn commit_conflicts() {
        assert!(!commit_conflict(NO_EXCLUSIVE_TX, 5));
        assert!(!commit_conflict(5, 5));
        assert!(commit_conflict(6, 5));
    }

    #[test]
    fn acquire_blockers() {
        assert!(!blocks_acquire(
            5,
            Some(10),
            5,
            TransactionState::Preparing(11)
        ));
        assert!(blocks_acquire(
            5,
            Some(10),
            6,
            TransactionState::Preparing(11)
        ));
        assert!(blocks_acquire(
            5,
            Some(10),
            6,
            TransactionState::Committed(11)
        ));
        assert!(!blocks_acquire(
            5,
            Some(10),
            6,
            TransactionState::Committed(9)
        ));
        assert!(!blocks_acquire(5, None, 6, TransactionState::Committed(11)));
        assert!(!blocks_acquire(5, Some(10), 6, TransactionState::Active));
        assert!(!blocks_acquire(5, Some(10), 6, TransactionState::Aborted));
    }

    #[test]
    fn committed_since_begins() {
        assert!(committed_since_begin(10, 11));
        assert!(!committed_since_begin(10, 10));
    }
}
