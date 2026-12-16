//! The primitives of the exclusive transaction protocol of `turso_protocols::mvcc`. Each
//! primitive does one atomic action of core. Debug builds also take the matching step of
//! the protocol and check that the action has the result that the protocol has. Release
//! builds do only the action.

use super::{MvStore, RowVersionAllocator, Transaction, TransactionState, TxID};
use crate::alloc::ConcurrentAllocator;
use crate::mvcc::clock::{ClockLocked, LogicalClock};
use crate::skiplist::comparator::BasicComparator;
use crate::skiplist::SkipMap;
use crate::sync::atomic::{AtomicU64, Ordering};
#[cfg(debug_assertions)]
use crate::sync::Mutex;
use crate::turso_assert;
use std::fmt::Debug;
use turso_protocols::mvcc as excl;

type TxMap<A> = SkipMap<TxID, Transaction<A>, BasicComparator, A>;

/// The id of the exclusive transaction, or `excl::NO_EXCLUSIVE_TX`.
#[derive(Debug)]
pub(super) struct ExclusiveTx(AtomicU64);

impl ExclusiveTx {
    pub(super) fn new() -> Self {
        Self(AtomicU64::new(excl::NO_EXCLUSIVE_TX))
    }

    pub(super) fn holder(&self) -> TxID {
        self.0.load(Ordering::Acquire)
    }

    /// Makes `tx_id` the exclusive transaction if no transaction is. Returns the holder
    /// before the CAS. This is the step `CallAcquireExclusiveTx` at the timestamp `ts`.
    /// The protocol treats it as one atomic step with the commits that read `exclusive_tx`
    /// under the clock lock, so the CAS takes the `ClockLocked` token.
    #[cfg_attr(not(debug_assertions), allow(unused_variables))]
    pub(super) fn acquire<A: RowVersionAllocator>(
        &self,
        _locked: &ClockLocked,
        ts: u64,
        tx_id: TxID,
        txs: &TxMap<A>,
    ) -> Result<TxID, TxID> {
        let result = self
            .0
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |holder| {
                excl::acquire(holder, tx_id)
            });
        #[cfg(debug_assertions)]
        if let Some(entry) = txs.get(&tx_id) {
            let (Ok(holder) | Err(holder)) = result;
            let (observed, _, step_result) = entry.value().exclusive_protocol.step(
                tx_id,
                excl::Shared {
                    clock: ts,
                    exclusive_tx: holder,
                    ..excl::INITIAL_SHARED
                },
                excl::Event::CallAcquireExclusiveTx,
                "CallAcquireExclusiveTx",
            );
            debug_assert_eq!(step_result.is_none(), result.is_ok());
            debug_assert_eq!(
                excl::is_holder(observed.exclusive_tx, tx_id),
                result.is_ok()
            );
        }
        result
    }

    /// Reads `exclusive_tx` at the commit timestamp `ts` of `tx`, and returns true when
    /// another transaction holds it. This is the step `CommitTakeTimestamp`. It takes the
    /// `ClockLocked` token because the CAS of `acquire` must not come between this read
    /// and the store of `Transaction::prepare`.
    #[cfg_attr(not(debug_assertions), allow(unused_variables))]
    pub(super) fn commit_conflict<A: RowVersionAllocator>(
        &self,
        _locked: &ClockLocked,
        tx: &Transaction<A>,
        ts: u64,
        read_only: bool,
    ) -> bool {
        let holder = self.holder();
        let conflict = excl::commit_conflict(holder, tx.tx_id);
        #[cfg(debug_assertions)]
        {
            let (_, protocol_tx, _) = tx.exclusive_protocol.step(
                tx.tx_id,
                excl::Shared {
                    clock: ts,
                    exclusive_tx: holder,
                    ..excl::INITIAL_SHARED
                },
                excl::Event::CommitTakeTimestamp { read_only },
                "CommitTakeTimestamp",
            );
            debug_assert_eq!(
                protocol_tx.phase,
                excl::Phase::Prepared {
                    conflict,
                    end_ts: ts
                },
                "CommitTakeTimestamp of tx {} differs from core",
                tx.tx_id
            );
        }
        conflict
    }

    /// Releases `exclusive_tx` when `tx` holds it, and returns true when it held it. This
    /// is the step `ReleaseExclusiveTx` at the end of a commit or of a rollback.
    pub(super) fn release_if_held<A: RowVersionAllocator>(&self, tx: &Transaction<A>) -> bool {
        let holder = self.holder();
        let held = excl::is_holder(holder, tx.tx_id);
        if held {
            self.release(tx.tx_id);
        }
        // `cleanup_dropped_commit` releases again when the statement stops after the
        // commit released. That release changes nothing, so it is not a step of the
        // protocol.
        #[cfg(debug_assertions)]
        if tx.exclusive_protocol.phase() == excl::Phase::Finished {
            debug_assert!(!held);
        } else {
            tx.exclusive_protocol.step(
                tx.tx_id,
                excl::Shared {
                    exclusive_tx: holder,
                    ..excl::INITIAL_SHARED
                },
                excl::Event::ReleaseExclusiveTx,
                "ReleaseExclusiveTx",
            );
        }
        held
    }

    /// The step `ReleaseExclusiveTx` at the end of a group commit. Group commit has no
    /// exclusive transactions, so `tx` holds nothing to release, and release builds do
    /// nothing.
    #[cfg_attr(not(debug_assertions), allow(unused_variables))]
    pub(super) fn end_group_commit<A: RowVersionAllocator>(&self, tx: &Transaction<A>) {
        #[cfg(debug_assertions)]
        {
            let holder = self.holder();
            debug_assert!(!excl::is_holder(holder, tx.tx_id));
            tx.exclusive_protocol.step(
                tx.tx_id,
                excl::Shared {
                    exclusive_tx: holder,
                    ..excl::INITIAL_SHARED
                },
                excl::Event::ReleaseExclusiveTx,
                "ReleaseExclusiveTx",
            );
        }
    }

    /// Clears `exclusive_tx`, which `tx_id` must hold. The protocol step that this release
    /// belongs to is in the caller.
    pub(super) fn release(&self, tx_id: TxID) {
        tracing::trace!("release_exclusive_tx(tx_id={})", tx_id);
        let prev = self
            .0
            .fetch_update(Ordering::Release, Ordering::Acquire, |holder| {
                excl::release(holder, tx_id)
            });
        turso_assert!(prev.is_ok(), "exclusive lock released by wrong tx", { "expected_tx_id": tx_id, "actual_tx_id": prev.unwrap_or_else(|holder| holder) });
    }
}

/// The highest commit timestamp that a commit published.
#[derive(Debug)]
pub(super) struct LastCommittedTs(AtomicU64);

impl LastCommittedTs {
    pub(super) fn new() -> Self {
        Self(AtomicU64::new(0))
    }

    pub(super) fn load(&self, ordering: Ordering) -> u64 {
        self.0.load(ordering)
    }

    /// Sets the value without a step of the protocol. Only recovery and tests do this.
    pub(super) fn store(&self, ts: u64, ordering: Ordering) {
        self.0.store(ts, ordering)
    }

    /// Raises the value to `end_ts`, and returns the value before. This is the step
    /// `CommitPublishTimestamp` of `tx`.
    pub(super) fn publish<A: RowVersionAllocator>(&self, tx: &Transaction<A>, end_ts: u64) -> u64 {
        let (Ok(last_committed_ts) | Err(last_committed_ts)) =
            self.0
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |last| {
                    excl::publish(last, end_ts)
                });
        // `cleanup_dropped_commit` publishes again when the statement stops after the
        // commit published and released. That publish changes nothing, so it is not a
        // step of the protocol.
        #[cfg(debug_assertions)]
        if tx.exclusive_protocol.phase() == excl::Phase::Finished {
            debug_assert!(last_committed_ts >= end_ts);
        } else {
            debug_assert_eq!(
                tx.exclusive_protocol.phase(),
                excl::Phase::Publishing(end_ts),
                "CommitPublishTimestamp of tx {} differs from core",
                tx.tx_id
            );
            let (observed, _, _) = tx.exclusive_protocol.step(
                tx.tx_id,
                excl::Shared {
                    last_committed: last_committed_ts,
                    ..excl::INITIAL_SHARED
                },
                excl::Event::CommitPublishTimestamp,
                "CommitPublishTimestamp",
            );
            debug_assert_eq!(observed.last_committed, last_committed_ts.max(end_ts));
        }
        #[cfg(not(debug_assertions))]
        let _ = tx;
        last_committed_ts
    }

    /// Whether a transaction committed after `tx` began. `tx` holds `exclusive_tx`. This
    /// is the step `AcquireCheckLastCommit`.
    pub(super) fn committed_since_begin_of_holder<A: RowVersionAllocator>(
        &self,
        tx: &Transaction<A>,
    ) -> bool {
        let last_committed = self.load(Ordering::Acquire);
        let committed_since_begin = excl::committed_since_begin(tx.begin_ts, last_committed);
        #[cfg(debug_assertions)]
        {
            let (_, _, result) = tx.exclusive_protocol.step(
                tx.tx_id,
                excl::Shared {
                    exclusive_tx: tx.tx_id,
                    last_committed,
                    ..excl::INITIAL_SHARED
                },
                excl::Event::AcquireCheckLastCommit,
                "AcquireCheckLastCommit",
            );
            let expected = if committed_since_begin {
                excl::AcquireResult::Busy
            } else {
                excl::AcquireResult::Ok
            };
            debug_assert_eq!(result, Some(expected));
        }
        committed_since_begin
    }
}

impl<A: RowVersionAllocator> Transaction<A> {
    /// Stores the state that the commit at `ts` goes to. This is the step
    /// `CommitStoreState`. It takes the `ClockLocked` token because it must run under the
    /// clock lock that gave `ts`, after `ExclusiveTx::commit_conflict`.
    pub(super) fn prepare(
        &self,
        _locked: &ClockLocked,
        exclusive_conflict: bool,
        schema_conflict: bool,
        read_only: bool,
        ts: u64,
    ) {
        if let Some(state) = excl::prepare_state(exclusive_conflict, schema_conflict, read_only, ts)
        {
            self.state.store(state);
        }
        #[cfg(debug_assertions)]
        {
            let (_, protocol_tx, _) = self.exclusive_protocol.step(
                self.tx_id,
                self.exclusive_protocol.last_shared(),
                excl::Event::CommitStoreState { schema_conflict },
                "CommitStoreState",
            );
            debug_assert_eq!(protocol_tx.state, self.state.load());
        }
    }

    /// Stores `Committed(end_ts)`. This is the step `CommitMarkCommitted`.
    pub(super) fn mark_committed(&self, end_ts: u64) {
        self.state.store(TransactionState::Committed(end_ts));
        #[cfg(debug_assertions)]
        self.exclusive_protocol.step(
            self.tx_id,
            excl::INITIAL_SHARED,
            excl::Event::CommitMarkCommitted,
            "CommitMarkCommitted",
        );
    }

    /// Stores `Aborted`. This is the step `RollbackTx`.
    pub(super) fn mark_aborted(&self) {
        self.state.store(TransactionState::Aborted);
        #[cfg(debug_assertions)]
        self.exclusive_protocol.step(
            self.tx_id,
            excl::INITIAL_SHARED,
            excl::Event::RollbackTx,
            "RollbackTx",
        );
    }
}

impl<Clock: LogicalClock, A: ConcurrentAllocator> MvStore<Clock, A> {
    /// Whether a transaction other than `tx_id` is `Preparing` (it will eventually
    /// commit), or is `Committed` after `tx_id`'s begin timestamp but may not have
    /// raised `last_committed_tx_ts` yet.
    /// `holds_exclusive` is true for the scan after the CAS of `acquire_exclusive_tx`. Debug
    /// builds then take the step `AcquireScanTx` for each entry that the scan reads.
    #[cfg_attr(not(debug_assertions), allow(unused_variables))]
    pub(super) fn has_committing_tx_other_than(&self, tx_id: TxID, holds_exclusive: bool) -> bool {
        let tx_entry = self.txs.get(&tx_id);
        let begin_ts = tx_entry.as_ref().map(|tx| tx.value().begin_ts);
        self.txs.iter().any(|entry| {
            let other = entry.value().state.load();
            let blocks = excl::blocks_acquire(tx_id, begin_ts, *entry.key(), other);
            #[cfg(debug_assertions)]
            if let (true, Some(tx_entry)) = (holds_exclusive, &tx_entry) {
                let (_, _, result) = tx_entry.value().exclusive_protocol.step(
                    tx_id,
                    excl::Shared {
                        exclusive_tx: tx_id,
                        ..excl::INITIAL_SHARED
                    },
                    excl::Event::AcquireScanTx {
                        other_id: *entry.key(),
                        other: Some(other),
                    },
                    "AcquireScanTx",
                );
                debug_assert_eq!(result, blocks.then_some(excl::AcquireResult::Busy));
            }
            blocks
        })
    }

    /// Removes `tx_id` from `txs`. This is the step `RemoveTx`.
    pub(super) fn remove_tx_entry(&self, tx_id: TxID) {
        let removed_tx = self.txs.remove(&tx_id);
        #[cfg(debug_assertions)]
        if let Some(removed_tx) = removed_tx {
            removed_tx.value().exclusive_protocol.step(
                tx_id,
                excl::INITIAL_SHARED,
                excl::Event::RemoveTx,
                "RemoveTx",
            );
        }
        #[cfg(not(debug_assertions))]
        drop(removed_tx);
    }

    /// Undoes `begin_exclusive_tx` of `tx_id` when it cannot take `pager_commit_lock`:
    /// removes a fresh transaction from `txs` when `remove` is true, and gives up
    /// `exclusive_tx` when `release` is true. These are the steps `GiveUpExclusiveTx` and
    /// `RemoveTx`.
    pub(super) fn undo_exclusive_begin(&self, tx_id: TxID, remove: bool, release: bool) {
        let removed_tx = if remove {
            self.txs.remove(&tx_id)
        } else {
            None
        };
        if release {
            self.exclusive_tx.release(tx_id);
        }
        // A fresh transaction leaves the map before it gives up `exclusive_tx`, but the
        // protocol gives it up first. No other transaction sees the difference: only the
        // holder of `exclusive_tx` scans the map.
        #[cfg(debug_assertions)]
        {
            let tx_entry = removed_tx.or_else(|| self.txs.get(&tx_id));
            if let Some(tx_entry) = tx_entry {
                let protocol = &tx_entry.value().exclusive_protocol;
                if release {
                    protocol.step(
                        tx_id,
                        excl::Shared {
                            exclusive_tx: tx_id,
                            ..excl::INITIAL_SHARED
                        },
                        excl::Event::GiveUpExclusiveTx,
                        "GiveUpExclusiveTx",
                    );
                }
                if remove {
                    protocol.step(
                        tx_id,
                        excl::INITIAL_SHARED,
                        excl::Event::RemoveTx,
                        "RemoveTx",
                    );
                }
            }
        }
        #[cfg(not(debug_assertions))]
        drop(removed_tx);
    }
}

/// The state of a transaction in the protocol of `turso_protocols::mvcc`. Debug builds
/// step it at each event of the protocol and check that core does only what the
/// protocol allows. Each step reads the shared values that core read at that event,
/// not a global copy, because each step of the protocol is one atomic action of core.
/// Release builds keep nothing.
pub(super) struct ExclusiveProtocolTx {
    #[cfg(debug_assertions)]
    state: Mutex<ProtocolTx>,
}

#[cfg(debug_assertions)]
struct ProtocolTx {
    tx: excl::Tx,
    /// The shared values after the last step. `CommitStoreState` reads the values that
    /// `CommitTakeTimestamp` read under the same clock lock.
    shared: excl::Shared,
}

impl Debug for ExclusiveProtocolTx {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut tuple = f.debug_tuple("ExclusiveProtocolTx");
        #[cfg(debug_assertions)]
        tuple.field(&self.state.lock().tx.phase);
        tuple.finish()
    }
}

impl ExclusiveProtocolTx {
    /// The transaction `tx_id` after the step `BeginTx` at `begin_ts`.
    #[cfg_attr(not(debug_assertions), allow(unused_variables))]
    pub(super) fn begin(tx_id: TxID, begin_ts: u64) -> Self {
        let protocol_tx = Self {
            #[cfg(debug_assertions)]
            state: Mutex::new(ProtocolTx {
                tx: excl::INITIAL_TX,
                shared: excl::INITIAL_SHARED,
            }),
        };
        #[cfg(debug_assertions)]
        protocol_tx.step(
            tx_id,
            excl::Shared {
                clock: begin_ts,
                ..excl::INITIAL_SHARED
            },
            excl::Event::BeginTx,
            "BeginTx",
        );
        protocol_tx
    }

    /// Runs `event` of the transaction `tx_id` on the shared values `shared` and keeps the
    /// new state. Panics when the protocol does not allow `event` in the current phase.
    #[cfg(debug_assertions)]
    fn step(
        &self,
        tx_id: TxID,
        shared: excl::Shared,
        event: excl::Event,
        event_name: &str,
    ) -> (excl::Shared, excl::Tx, Option<excl::AcquireResult>) {
        let mut state = self.state.lock();
        let Some((shared, next_tx, result)) = excl::step(shared, tx_id, state.tx, event) else {
            panic!(
                "excl::step refused {event_name} of tx {tx_id} in phase {:?}",
                state.tx.phase
            );
        };
        state.tx = next_tx;
        state.shared = shared;
        (shared, next_tx, result)
    }

    #[cfg(debug_assertions)]
    fn phase(&self) -> excl::Phase {
        self.state.lock().tx.phase
    }

    #[cfg(debug_assertions)]
    fn last_shared(&self) -> excl::Shared {
        self.state.lock().shared
    }
}
