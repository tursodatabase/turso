//! The protocol decisions of MVCC. For now, it has only the exclusive
//! transaction. An exclusive transaction is the only writer: no other
//! transaction commits writes between its begin timestamp and its commit.
//! `MvStore::exclusive_tx` holds the ID of the exclusive transaction, or
//! `NO_EXCLUSIVE_TX`.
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
//!
//! [`step`] is the state machine of one transaction that uses these
//! functions: it gives the events that a transaction can do in each [`Phase`]
//! and their effect on the [`Shared`] state. `core` does not call [`step`]
//! yet. The Lean model in `protocols/lean` runs it for each transaction.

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

/// The steps of one transaction in the protocol. Each step is one atomic
/// action of `core/mvcc/database/mod.rs`. `core` runs the actions with the
/// functions above. Debug builds of `core` also run [`step`] at each action
/// and check that the results agree. The Lean model runs [`step`] for each
/// transaction in each order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    /// The transaction did not begin. It is not in the transaction map.
    NotStarted,
    /// The transaction began. It reads and writes without exclusive access.
    Active,
    /// The CAS gave `exclusive_tx` to the transaction. The scan of the
    /// transaction map runs. The map is a `SkipMap` that the scan reads in the
    /// order of the IDs, so the next entry that it reads has an ID that is not
    /// less than `next`.
    AcquireScan { next: u64 },
    /// The acquire is done: the transaction holds `exclusive_tx`.
    Holding,
    /// The commit prepare holds the clock lock. The check of `exclusive_tx`
    /// gave `conflict`, and `end_ts` is the commit timestamp.
    Prepared { conflict: bool, end_ts: u64 },
    /// The state is `Preparing` at this end timestamp.
    Committing(u64),
    /// The state is `Committed` at this end timestamp. `last_committed_tx_ts`
    /// is not raised yet.
    Publishing(u64),
    /// The transaction committed or aborted. It releases `exclusive_tx` if it
    /// holds it.
    Releasing,
    /// The transaction is done. It is still in the transaction map.
    Finished,
    /// The transaction is not in the transaction map any more.
    Removed,
}

/// The state that the transactions share.
#[derive(Clone, Copy)]
pub struct Shared {
    /// The next timestamp of `MvccClock`.
    pub clock: u64,
    /// The transaction that holds the clock lock across two steps, if any.
    pub clock_lock: Option<u64>,
    /// `exclusive_tx`.
    pub exclusive_tx: u64,
    /// `last_committed_tx_ts`.
    pub last_committed: u64,
}

/// The shared state at the start.
pub const INITIAL_SHARED: Shared = Shared {
    clock: 0,
    clock_lock: None,
    exclusive_tx: NO_EXCLUSIVE_TX,
    last_committed: 0,
};

/// The state of one transaction.
#[derive(Clone, Copy)]
pub struct Tx {
    pub phase: Phase,
    pub state: TransactionState,
    pub begin_ts: u64,
    pub has_writes: bool,
}

/// A transaction before it begins.
pub const INITIAL_TX: Tx = Tx {
    phase: Phase::NotStarted,
    state: TransactionState::Active,
    begin_ts: 0,
    has_writes: false,
};

/// The next atomic action of a transaction, with the values that the action
/// reads from outside the shared state.
#[derive(Clone, Copy)]
pub enum Event {
    /// `begin_tx` takes the begin timestamp and inserts the transaction in the
    /// map.
    BeginTx,
    /// `acquire_exclusive_tx` does the CAS of `exclusive_tx` under the clock
    /// lock.
    CallAcquireExclusiveTx,
    /// The scan after the CAS reads the entry `other_id` of the transaction
    /// map. `other` is its state, or `None` when it is not in the map. The scan
    /// reads the IDs in increasing order.
    AcquireScanTx {
        other_id: u64,
        other: Option<TransactionState>,
    },
    /// The scan is done. The acquire reads `last_committed_tx_ts`.
    AcquireCheckLastCommit,
    /// `begin_exclusive_tx` does not get the pager commit lock and gives up
    /// `exclusive_tx`.
    GiveUpExclusiveTx,
    /// The commit prepare takes the commit timestamp and the clock lock, and
    /// checks `exclusive_tx`. `read_only` tells if the transaction has no
    /// writes. The commit decides it before it takes the timestamp.
    CommitTakeTimestamp { read_only: bool },
    /// The end of the closure of the commit prepare. `schema_conflict` is the
    /// result of the schema checks. When the commit fails, the transaction
    /// stays `Active` and keeps `exclusive_tx` if it holds it.
    CommitStoreState { schema_conflict: bool },
    /// The state goes to `Committed`.
    CommitMarkCommitted,
    /// `publish_committed_tx` raises `last_committed_tx_ts`.
    CommitPublishTimestamp,
    /// The end of a commit or of a rollback releases `exclusive_tx`.
    ReleaseExclusiveTx,
    /// `rollback_tx` stores `Aborted`. It also runs after `Preparing`, when a
    /// commit dependency aborts.
    RollbackTx,
    /// `remove_tx` removes the transaction from the map. A failed
    /// `begin_exclusive_tx` also removes an `Active` transaction.
    RemoveTx,
}

/// What `acquire_exclusive_tx` returns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AcquireResult {
    Ok,
    Busy,
}

/// `exclusive_tx` after `tx_id` releases it. It does not change when `tx_id`
/// does not hold it.
fn released(holder: u64, tx_id: u64) -> u64 {
    match release(holder, tx_id) {
        Some(next) => next,
        None => holder,
    }
}

/// One step of the transaction `tx_id` in the state `tx`: the new shared state,
/// the new state of the transaction and the result of `acquire_exclusive_tx`,
/// or `None` when the event cannot occur in this phase. The result is `Some`
/// only at the step where the call of `acquire_exclusive_tx` returns: a failed
/// CAS, a scan entry that stops the acquire, or the end of the scan.
pub fn step(
    shared: Shared,
    tx_id: u64,
    tx: Tx,
    event: Event,
) -> Option<(Shared, Tx, Option<AcquireResult>)> {
    let mut shared = shared;
    let mut tx = tx;
    let mut result = None;
    match event {
        Event::BeginTx => {
            if !matches!(tx.phase, Phase::NotStarted)
                || tx_id == NO_EXCLUSIVE_TX
                || shared.clock_lock.is_some()
            {
                return None;
            }
            tx = Tx {
                phase: Phase::Active,
                state: TransactionState::Active,
                begin_ts: shared.clock,
                has_writes: false,
            };
            shared.clock += 1;
        }
        Event::CallAcquireExclusiveTx => {
            if !matches!(tx.phase, Phase::Active) || shared.clock_lock.is_some() {
                return None;
            }
            shared.clock += 1;
            match acquire(shared.exclusive_tx, tx_id) {
                Some(next) => {
                    shared.exclusive_tx = next;
                    tx.phase = Phase::AcquireScan { next: 0 };
                }
                None => result = Some(AcquireResult::Busy),
            }
        }
        Event::AcquireScanTx { other_id, other } => {
            let Phase::AcquireScan { next } = tx.phase else {
                return None;
            };
            if other_id < next {
                return None;
            }
            let blocks = match other {
                Some(state) => blocks_acquire(tx_id, Some(tx.begin_ts), other_id, state),
                None => false,
            };
            if blocks {
                shared.exclusive_tx = released(shared.exclusive_tx, tx_id);
                tx.phase = Phase::Active;
                result = Some(AcquireResult::Busy);
            } else {
                tx.phase = Phase::AcquireScan { next: other_id + 1 };
            }
        }
        Event::AcquireCheckLastCommit => {
            if !matches!(tx.phase, Phase::AcquireScan { .. }) {
                return None;
            }
            if committed_since_begin(tx.begin_ts, shared.last_committed) {
                shared.exclusive_tx = released(shared.exclusive_tx, tx_id);
                tx.phase = Phase::Active;
                result = Some(AcquireResult::Busy);
            } else {
                tx.phase = Phase::Holding;
                result = Some(AcquireResult::Ok);
            }
        }
        Event::GiveUpExclusiveTx => {
            if !matches!(tx.phase, Phase::Holding) {
                return None;
            }
            shared.exclusive_tx = released(shared.exclusive_tx, tx_id);
            tx.phase = Phase::Active;
        }
        Event::CommitTakeTimestamp { read_only } => {
            if !matches!(tx.phase, Phase::Active | Phase::Holding) || shared.clock_lock.is_some() {
                return None;
            }
            tx.has_writes = !read_only;
            tx.phase = Phase::Prepared {
                conflict: commit_conflict(shared.exclusive_tx, tx_id),
                end_ts: shared.clock,
            };
            shared.clock += 1;
            shared.clock_lock = Some(tx_id);
        }
        Event::CommitStoreState { schema_conflict } => {
            let Phase::Prepared { conflict, end_ts } = tx.phase else {
                return None;
            };
            match prepare_state(conflict, schema_conflict, !tx.has_writes, end_ts) {
                Some(state) => {
                    tx.state = state;
                    tx.phase = Phase::Committing(end_ts);
                }
                None => {
                    tx.phase = if is_holder(shared.exclusive_tx, tx_id) {
                        Phase::Holding
                    } else {
                        Phase::Active
                    };
                }
            }
            shared.clock_lock = None;
        }
        Event::CommitMarkCommitted => {
            let Phase::Committing(end_ts) = tx.phase else {
                return None;
            };
            tx.state = TransactionState::Committed(end_ts);
            // A read-only commit does not raise `last_committed_tx_ts`.
            tx.phase = if tx.has_writes {
                Phase::Publishing(end_ts)
            } else {
                Phase::Releasing
            };
        }
        Event::CommitPublishTimestamp => {
            let Phase::Publishing(end_ts) = tx.phase else {
                return None;
            };
            if let Some(next) = publish(shared.last_committed, end_ts) {
                shared.last_committed = next;
            }
            tx.phase = Phase::Releasing;
        }
        Event::ReleaseExclusiveTx => {
            if !matches!(tx.phase, Phase::Releasing) {
                return None;
            }
            shared.exclusive_tx = released(shared.exclusive_tx, tx_id);
            tx.phase = Phase::Finished;
        }
        Event::RollbackTx => {
            if !matches!(
                tx.phase,
                Phase::Active | Phase::Holding | Phase::Committing(_)
            ) {
                return None;
            }
            tx.state = TransactionState::Aborted;
            tx.phase = Phase::Releasing;
        }
        Event::RemoveTx => {
            if !matches!(tx.phase, Phase::Active | Phase::Finished) {
                return None;
            }
            tx.phase = Phase::Removed;
        }
    }
    Some((shared, tx, result))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs the events of `tx_id` in order and gives the end states.
    fn run(shared: Shared, tx_id: u64, tx: Tx, events: &[Event]) -> (Shared, Tx) {
        events.iter().fold((shared, tx), |(shared, tx), event| {
            let (shared, tx, _) = step(shared, tx_id, tx, *event).expect("the event can occur");
            (shared, tx)
        })
    }

    /// The result of `acquire_exclusive_tx` that the event of `tx_id` gives.
    fn reply(shared: Shared, tx_id: u64, tx: Tx, event: Event) -> Option<AcquireResult> {
        step(shared, tx_id, tx, event)
            .expect("the event can occur")
            .2
    }

    #[test]
    fn exclusive_commit_runs() {
        let (shared, tx) = run(
            INITIAL_SHARED,
            1,
            INITIAL_TX,
            &[
                Event::BeginTx,
                Event::CallAcquireExclusiveTx,
                Event::AcquireScanTx {
                    other_id: 2,
                    other: None,
                },
                Event::AcquireCheckLastCommit,
                Event::CommitTakeTimestamp { read_only: false },
            ],
        );
        assert_eq!(shared.exclusive_tx, 1);
        assert_eq!(shared.clock_lock, Some(1));
        assert_eq!(
            tx.phase,
            Phase::Prepared {
                conflict: false,
                end_ts: 2
            }
        );
        // The clock lock stops the begin of another transaction.
        assert!(step(shared, 2, INITIAL_TX, Event::BeginTx).is_none());
        let (shared, tx) = run(
            shared,
            1,
            tx,
            &[
                Event::CommitStoreState {
                    schema_conflict: false,
                },
                Event::CommitMarkCommitted,
                Event::CommitPublishTimestamp,
                Event::ReleaseExclusiveTx,
                Event::RemoveTx,
            ],
        );
        assert_eq!(tx.state, TransactionState::Committed(2));
        assert_eq!(tx.phase, Phase::Removed);
        assert_eq!(shared.exclusive_tx, NO_EXCLUSIVE_TX);
        assert_eq!(shared.last_committed, 2);
        assert_eq!(shared.clock_lock, None);
    }

    #[test]
    fn acquire_stops_on_preparing_tx() {
        let (shared, tx) = run(
            INITIAL_SHARED,
            1,
            INITIAL_TX,
            &[Event::BeginTx, Event::CallAcquireExclusiveTx],
        );
        let preparing = Event::AcquireScanTx {
            other_id: 2,
            other: Some(TransactionState::Preparing(5)),
        };
        assert_eq!(reply(shared, 1, tx, preparing), Some(AcquireResult::Busy));
        let (shared, tx) = run(shared, 1, tx, &[preparing]);
        assert_eq!(tx.phase, Phase::Active);
        assert_eq!(shared.exclusive_tx, NO_EXCLUSIVE_TX);
        // A failed CAS moves the clock and keeps the phase.
        let held = Shared {
            exclusive_tx: 3,
            ..shared
        };
        assert_eq!(
            reply(held, 1, tx, Event::CallAcquireExclusiveTx),
            Some(AcquireResult::Busy)
        );
        let (after, tx) = run(held, 1, tx, &[Event::CallAcquireExclusiveTx]);
        assert_eq!(tx.phase, Phase::Active);
        assert_eq!(after.exclusive_tx, 3);
        assert_eq!(after.clock, held.clock + 1);
    }

    #[test]
    fn scan_reads_ids_in_order() {
        let (shared, tx) = run(
            INITIAL_SHARED,
            1,
            INITIAL_TX,
            &[Event::BeginTx, Event::CallAcquireExclusiveTx],
        );
        let entry = Event::AcquireScanTx {
            other_id: 3,
            other: None,
        };
        assert_eq!(reply(shared, 1, tx, entry), None);
        let (shared, tx) = run(shared, 1, tx, &[entry]);
        assert_eq!(tx.phase, Phase::AcquireScan { next: 4 });
        let back = Event::AcquireScanTx {
            other_id: 2,
            other: None,
        };
        assert!(step(shared, 1, tx, back).is_none());
        let again = Event::AcquireScanTx {
            other_id: 3,
            other: None,
        };
        assert!(step(shared, 1, tx, again).is_none());
        assert_eq!(
            reply(shared, 1, tx, Event::AcquireCheckLastCommit),
            Some(AcquireResult::Ok)
        );
        // A commit after the begin makes the acquire return `Busy`.
        let committed = Shared {
            last_committed: tx.begin_ts + 1,
            ..shared
        };
        assert_eq!(
            reply(committed, 1, tx, Event::AcquireCheckLastCommit),
            Some(AcquireResult::Busy)
        );
        let (_, tx) = run(shared, 1, tx, &[Event::AcquireCheckLastCommit]);
        assert_eq!(tx.phase, Phase::Holding);
    }

    #[test]
    fn writer_aborts_on_exclusive_conflict() {
        let held = Shared {
            exclusive_tx: 3,
            ..INITIAL_SHARED
        };
        let (shared, tx) = run(
            held,
            1,
            INITIAL_TX,
            &[
                Event::BeginTx,
                Event::CommitTakeTimestamp { read_only: false },
                Event::CommitStoreState {
                    schema_conflict: false,
                },
            ],
        );
        assert_eq!(tx.state, TransactionState::Active);
        assert_eq!(tx.phase, Phase::Active);
        assert_eq!(shared.clock_lock, None);
    }

    #[test]
    fn failed_commit_keeps_exclusive() {
        let (shared, tx) = run(
            INITIAL_SHARED,
            1,
            INITIAL_TX,
            &[
                Event::BeginTx,
                Event::CallAcquireExclusiveTx,
                Event::AcquireCheckLastCommit,
                Event::CommitTakeTimestamp { read_only: false },
                Event::CommitStoreState {
                    schema_conflict: true,
                },
            ],
        );
        assert_eq!(tx.state, TransactionState::Active);
        assert_eq!(tx.phase, Phase::Holding);
        assert_eq!(shared.exclusive_tx, 1);
        assert_eq!(shared.clock_lock, None);
        // A commit dependency aborts after `Preparing`: the rollback releases.
        let (shared, tx) = run(
            shared,
            1,
            tx,
            &[
                Event::CommitTakeTimestamp { read_only: false },
                Event::CommitStoreState {
                    schema_conflict: false,
                },
                Event::RollbackTx,
                Event::ReleaseExclusiveTx,
                Event::RemoveTx,
            ],
        );
        assert_eq!(tx.state, TransactionState::Aborted);
        assert_eq!(tx.phase, Phase::Removed);
        assert_eq!(shared.exclusive_tx, NO_EXCLUSIVE_TX);
    }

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
