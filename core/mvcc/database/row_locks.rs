//! Row locks of the MVCC store.
//!
//! A transaction locks a row when its writes depend on the row and it does not
//! write the row itself. A foreign key check locks the parent row that it found,
//! because the child row that the transaction writes depends on the parent key.
//!
//! There is one kind of lock. It keeps the key of the row: a transaction that
//! deletes the row or changes its key conflicts with the lock, and a
//! transaction that changes other columns of the row does not. A lock covers
//! one table row or one index entry. The key of a table row is its rowid, and
//! the key of an index entry is the whole entry, rowid included. So a lock on
//! an entry of a unique index also conflicts with a change of the rowid of the
//! row. PostgreSQL counts only the columns of the unique index as the key.
//!
//! A lock never makes a transaction wait. A conflict between a lock and a write
//! fails one of the two transactions with [`LimboError::RowLockConflict`]:
//!
//! - A transaction cannot lock a row that another transaction removed, when
//!   that transaction committed after the snapshot of the locker, or is
//!   committing now. The statement that takes the lock fails at once. A
//!   transaction that has the lock already does not fail here: the next rule
//!   decides.
//! - In each other case, the commits of the two transactions decide. A
//!   transaction that removes a row does not fail at once when another open
//!   transaction has a lock on the row. A transaction that takes a lock does
//!   not fail at once when an open transaction that is not committing removed
//!   the row: an UPDATE ends the old version of a row and then adds the new
//!   one, so such a row can come back. At commit, a transaction fails when the
//!   other one has a commit timestamp that is after its snapshot and before
//!   its own commit timestamp. So of two open transactions, the one that
//!   commits first wins.
//!
//! The transaction that commits second always finds the locks and writes of
//! the other one, because each transaction takes its locks and writes before
//! it gets its commit timestamp.
//!
//! A lock stays after its holder commits, until every transaction that began
//! before that commit has ended. Such a transaction does not see the writes of
//! the holder, so its own checks cannot find them. For example, a transaction
//! with an older snapshot must not delete a parent row whose child row the holder
//! inserted. Garbage collection removes a lock when no such transaction is left.
//! The lock stays that long even if the child row is deleted in between, so
//! such a delete of the parent row can fail without need. A rollback removes
//! the locks of its transaction at once.
//!
//! The locks are in a map of their own, keyed by the [`RowID`] of the table row
//! or index entry, like the version chains. So a row that is only in the B-tree
//! can be locked, although it has no version chain.

use super::{
    lookup_tx_state, GcSample, MvStore, RowID, RowKey, RowVersion, RowVersions, Transaction,
    TransactionState, TxID, TxTimestampOrID,
};
use crate::alloc::{ConcurrentAllocator, TryReserveError};
use crate::mvcc::clock::LogicalClock;
use crate::skiplist::comparator::BasicComparator;
use crate::skiplist::map::Entry;
use crate::skiplist::SkipMap;
use crate::sync::{Arc, Mutex};
use crate::{turso_assert_eq, turso_assert_unreachable, LimboError, Result};
use std::ops::Bound;
use turso_macros::spec;

/// What a transaction did to a version chain that it wrote.
///
/// A lock covers one version chain, that is one row of a table or one entry of
/// an index. The key of a table row is its rowid, and the key of an index entry
/// is the whole entry, so a write that keeps the key leaves a version in the
/// same chain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ChainWrite {
    /// The transaction left a version of its own in the chain, for example an
    /// `UPDATE` that does not change the key.
    Replace,
    /// The transaction ended a version and left none, for example a `DELETE` or
    /// an `UPDATE` that changes the key.
    Remove,
}

/// The holders of the lock on one row.
///
/// A committed holder conflicts with a writer only when the snapshot of the
/// writer is older than the commit, so the newest commit decides for all
/// committed holders. Keeping only that timestamp bounds the size of an entry
/// by the number of open holders, also for a parent row that gets many child
/// rows while an old snapshot keeps the locks alive.
#[derive(Debug, Default)]
struct RowLockHolders {
    /// The holders that have not committed.
    uncommitted: Vec<TxID>,
    /// The newest commit timestamp of a holder.
    committed_ts: Option<u64>,
}

/// The lock on one row.
#[derive(Debug, Default)]
pub(super) struct RowLockEntry {
    holders: Mutex<RowLockHolders>,
}

pub(super) type RowLockMap<A> = SkipMap<RowID, Arc<RowLockEntry>, BasicComparator, A>;
type RowLockMapEntry<'a, A> = Entry<'a, RowID, Arc<RowLockEntry>, BasicComparator, A>;

/// A lock that a transaction took. The transaction keeps the entry, so that its
/// commit and its rollback reach the entry without a lookup in the map.
#[derive(Debug)]
pub(super) struct HeldRowLock {
    id: RowID,
    entry: Arc<RowLockEntry>,
}

impl<Clock: LogicalClock, A: ConcurrentAllocator> MvStore<Clock, A> {
    /// Locks the row `id` for transaction `tx_id`.
    ///
    /// Fails with [`LimboError::RowLockConflict`] when another transaction
    /// deleted the row or changed its key, and that transaction is committing
    /// or committed after the snapshot of `tx_id`. The cursor of `tx_id` calls
    /// it for the row that it is on, so `tx_id` sees the row. Commit checks
    /// the lock again, because a transaction can remove the row after `tx_id`
    /// locked it, and to decide against a transaction that was open at the
    /// time of the lock. So a lock that `tx_id` has already needs no check
    /// here.
    pub(in crate::mvcc) fn lock_row(&self, tx_id: TxID, id: RowID) -> Result<()> {
        let tx = self
            .txs
            .get(&tx_id)
            .ok_or_else(|| LimboError::NoSuchTransactionID(tx_id.to_string()))?;
        let tx = tx.value();
        turso_assert_eq!(tx.state, TransactionState::Active);
        // A statement that writes many child rows of one parent locks the same
        // row again and again. The last lock answers that without a lookup.
        let held_locks = {
            let held = tx.row_locks.lock();
            if held.last().is_some_and(|held| held.id == id) {
                return Ok(());
            }
            held.len()
        };
        // The transaction can have the lock from an earlier statement. Only a
        // transaction with a lock other than its last one needs the lookup.
        let mut found_entry = if held_locks > 1 {
            self.row_locks.get(&id)
        } else {
            None
        };
        if let Some(map_entry) = &found_entry {
            if map_entry
                .value()
                .holders
                .lock()
                .uncommitted
                .contains(&tx_id)
            {
                return Ok(());
            }
        }
        if let Some(versions) = self.version_chain_of(&id) {
            let versions = versions.read();
            // A row that the transaction wrote needs no lock. No other
            // transaction sees a row that it inserted, and a write of another
            // transaction to a row that it updated is a write-write conflict.
            if chain_write_of(&versions, TxTimestampOrID::TxID(tx_id)) == ChainWrite::Replace {
                return Ok(());
            }
            if self.lock_conflicts_with_chain(tx, &versions, None) {
                tracing::debug!(
                    "lock_row: tx {tx_id} cannot lock {id:?}: another transaction removed it"
                );
                return Err(LimboError::RowLockConflict);
            }
        }
        // Reserve room first, so that a failed allocation leaves the lock in
        // neither list. Only the connection of `tx` adds to its list, and only
        // while `tx` is active.
        tx.row_locks
            .lock()
            .try_reserve(1)
            .map_err(TryReserveError::from)?;
        // Retry if garbage collection removed the entry while we waited for its lock.
        loop {
            let map_entry = match found_entry.take() {
                Some(map_entry) => map_entry,
                None => self.get_or_create_row_lock_entry(id.clone())?,
            };
            let entry = map_entry.value().clone();
            let mut holders = entry.holders.lock();
            if map_entry.is_removed() {
                continue;
            }
            holders
                .uncommitted
                .try_reserve(1)
                .map_err(TryReserveError::from)?;
            holders.uncommitted.push(tx_id);
            drop(holders);
            tx.row_locks.lock().push(HeldRowLock { id, entry });
            return Ok(());
        }
    }

    #[turso_macros::allocation_site(crate::alloc::MvStoreAllocationSite::RowLockEntry)]
    fn get_or_create_row_lock_entry(
        &self,
        id: RowID,
    ) -> Result<RowLockMapEntry<'_, A>, TryReserveError> {
        // Commit skips the lock check for a table that is not in
        // `row_lock_tables`, so the table goes in before its first lock.
        self.row_lock_tables.try_get_or_insert(id.table_id)?;
        self.row_locks
            .try_get_or_insert_with(id, || Arc::new(RowLockEntry::default()))
    }

    /// Checks the locks of a transaction that is committing with `end_ts`
    /// against the writes of other transactions to the locked rows.
    #[spec(requires: tx.state == TransactionState::Preparing(end_ts))]
    pub(super) fn check_held_row_locks(&self, tx: &Transaction<A>, end_ts: u64) -> Result<()> {
        for lock in tx.row_locks.lock().iter() {
            let Some(versions) = self.version_chain_of(&lock.id) else {
                continue;
            };
            if self.lock_conflicts_with_chain(tx, &versions.read(), Some(end_ts)) {
                tracing::debug!(
                    "check_held_row_locks: tx {} holds a lock on {:?}, which a winning writer removed",
                    tx.tx_id,
                    lock.id
                );
                return Err(LimboError::RowLockConflict);
            }
        }
        Ok(())
    }

    /// The version chain of `id`, if the MvStore has one.
    fn version_chain_of(&self, id: &RowID) -> Option<RowVersions<A>> {
        match &id.row_id {
            RowKey::Int(_) => self.rows.get(id).map(|entry| entry.value().clone()),
            RowKey::Record(key) => {
                let index = self.index_rows.get(&id.table_id)?;
                let chain = index.value().get(&**key)?;
                Some(chain.value().clone())
            }
        }
    }

    /// Checks the chain `versions` of `id`, which a transaction committing with
    /// `end_ts` wrote, against the locks of other transactions on it.
    #[spec(requires: tx.state == TransactionState::Preparing(end_ts))]
    pub(super) fn check_row_locks_on_written_chain(
        &self,
        tx: &Transaction<A>,
        id: &RowID,
        versions: &RowVersions<A>,
        end_ts: u64,
    ) -> Result<()> {
        if !self.row_lock_tables.contains(&id.table_id) {
            return Ok(());
        }
        // A write that leaves a version keeps the key of the row, so it
        // conflicts with no lock.
        if chain_write_of(&versions.read(), TxTimestampOrID::TxID(tx.tx_id)) == ChainWrite::Replace
        {
            return Ok(());
        }
        let Some(map_entry) = self.row_locks.get(id) else {
            return Ok(());
        };
        let holders = map_entry.value().holders.lock();
        if holders
            .committed_ts
            .is_some_and(|commit_ts| commit_ts > tx.begin_ts)
        {
            tracing::debug!(
                "check_row_locks_on_written_chain: tx {} removed {id:?}, which a holder that committed after its snapshot locked",
                tx.tx_id
            );
            return Err(LimboError::RowLockConflict);
        }
        for &holder_id in &holders.uncommitted {
            if holder_id != tx.tx_id && self.other_tx_wins(tx, holder_id, Some(end_ts)) {
                tracing::debug!(
                    "check_row_locks_on_written_chain: tx {} removed {id:?}, which tx {holder_id} locked and wins",
                    tx.tx_id
                );
                return Err(LimboError::RowLockConflict);
            }
        }
        Ok(())
    }

    /// True if another transaction deleted the row of `versions` or changed its
    /// key, and wins over `tx`, which has a lock on the row. With `end_ts`,
    /// `tx` is committing; without it, `tx` is taking the lock.
    #[spec(requires: tx.state == end_ts.map_or(TransactionState::Active, TransactionState::Preparing))]
    fn lock_conflicts_with_chain(
        &self,
        tx: &Transaction<A>,
        versions: &[RowVersion],
        end_ts: Option<u64>,
    ) -> bool {
        // The marker of the last writer that the walk saw leave a version. A
        // writer puts its new version after the version that it ends, so a
        // walk from the newest version finds the new version first.
        let mut last_replacer = None;
        versions.iter().rev().any(|version| {
            let begin = version.begin();
            let end = version.end();
            let removed = end.is_some_and(|end| {
                let writer_wins = match end {
                    TxTimestampOrID::Timestamp(commit_ts) => commit_ts > tx.begin_ts,
                    TxTimestampOrID::TxID(writer_id) if writer_id == tx.tx_id => false,
                    TxTimestampOrID::TxID(writer_id) => self.other_tx_wins(tx, writer_id, end_ts),
                };
                writer_wins
                    && chain_write_of_with_hint(versions, end, last_replacer) == ChainWrite::Remove
            });
            if begin.is_some() && begin != end {
                last_replacer = begin;
            }
            removed
        })
    }

    /// True if the transaction `other_id` wins over `tx`. The caller found
    /// `other_id` as the writer of a version or as a lock holder, and it still
    /// has the lock of that version chain or of that lock entry. With `end_ts`,
    /// `tx` is committing; without it, `tx` is taking a lock.
    fn other_tx_wins(&self, tx: &Transaction<A>, other_id: TxID, end_ts: Option<u64>) -> bool {
        let Some(other_state) = lookup_tx_state(&self.txs, &self.finalized_tx_states, other_id)
        else {
            // Commit rewrites the markers and the locks of a transaction, and
            // rollback removes them, before the transaction leaves `txs`. Each
            // of them takes the lock that the caller has.
            turso_assert_unreachable!(
                "a version or a row lock names a transaction that left the store",
                { "tx_id": tx.tx_id, "other_id": other_id }
            )
        };
        match (other_state, end_ts) {
            (TransactionState::Committed(commit_ts), _) => commit_ts > tx.begin_ts,
            // `tx` wants a lock on a row that a committing transaction
            // removed. That transaction has the lower commit timestamp, so
            // `tx` fails now, and not at its commit.
            (TransactionState::Preparing(_), None) => true,
            // An active transaction can be in the middle of an UPDATE, which
            // ends the old version of the row and then adds the new one.
            // Until then the row looks removed. So the commits decide.
            (TransactionState::Active, None) => false,
            // A transaction preparing at or before `tx.begin_ts` is already in
            // `tx`'s snapshot via speculative reads/ignores and commit
            // dependencies. Otherwise the lower commit timestamp wins: `tx` is
            // preparing already, so a transaction with a higher one sees `tx`
            // when it validates.
            (TransactionState::Preparing(other_end_ts), Some(end_ts)) => {
                other_end_ts > tx.begin_ts && other_end_ts < end_ts
            }
            // An active transaction sees `tx` when it validates.
            (TransactionState::Active, Some(_)) => false,
            (TransactionState::Aborted | TransactionState::Terminated, _) => false,
        }
    }

    /// Moves at most `max` of the locks of `tx` from its id to its commit
    /// timestamp, and forgets them. Returns true when no lock is left. All
    /// locks are moved before `tx` leaves `txs`: `remove_tx` asserts it.
    #[spec(
        requires: tx.state == TransactionState::Committed(end_ts),
        ensures: |out| !*out || tx.row_locks.lock().is_empty(),
    )]
    pub(super) fn rewrite_row_locks_to_timestamp(
        &self,
        tx: &Transaction<A>,
        end_ts: u64,
        max: usize,
    ) -> bool {
        let mut held = tx.row_locks.lock();
        let rewrite_from = held.len().saturating_sub(max);
        for lock in held.drain(rewrite_from..) {
            let mut holders = lock.entry.holders.lock();
            holders.uncommitted.retain(|&holder| holder != tx.tx_id);
            holders.committed_ts = Some(holders.committed_ts.map_or(end_ts, |ts| ts.max(end_ts)));
        }
        held.is_empty()
    }

    /// Removes the locks that `tx` took after it had taken `keep` of them, and
    /// the entries that they leave without a holder. Rollback calls it with
    /// zero; a read-only commit calls it too, because no write of the
    /// transaction depends on its locks.
    #[spec(ensures: tx.row_locks.lock().len() <= keep)]
    pub(super) fn release_row_locks(&self, tx: &Transaction<A>, keep: usize) {
        let mut held = tx.row_locks.lock();
        if held.len() <= keep {
            return;
        }
        for lock in held.drain(keep..) {
            let mut holders = lock.entry.holders.lock();
            holders.uncommitted.retain(|&holder| holder != tx.tx_id);
            if !holders.is_empty() {
                continue;
            }
            // Only an entry without a holder leaves the map, and `tx` was a
            // holder until now.
            let Some(map_entry) = self.row_locks.get(&lock.id) else {
                turso_assert_unreachable!(
                    "a row lock entry left the map while it had a holder",
                    { "tx_id": tx.tx_id }
                )
            };
            // The lock of the entry is held, as in `gc_row_locks_from`.
            map_entry.remove();
        }
    }

    /// Removes the locks that no transaction can conflict with anymore, in at
    /// most `max_entries` entries, from where the previous call stopped.
    /// `horizon` is from [`GcSample::row_lock_horizon`]. Returns true when the
    /// pass reached the end of the map. `gc_incremental` runs single-flight,
    /// so two passes do not sweep the same entries.
    pub(super) fn gc_row_locks_incremental(&self, horizon: u64, max_entries: usize) -> bool {
        if max_entries == 0 {
            return false;
        }

        let start = match self.gc_row_locks_cursor.lock().take() {
            Some(id) => Bound::Excluded(id),
            None => Bound::Unbounded,
        };
        let resume_after = self.gc_row_locks_from(horizon, start, max_entries);
        let reached_end = resume_after.is_none();
        *self.gc_row_locks_cursor.lock() = resume_after;
        reached_end
    }

    /// Removes the locks that no transaction can conflict with anymore, in the
    /// whole map. `horizon` is from [`GcSample::row_lock_horizon`].
    pub(super) fn gc_all_row_locks(&self, horizon: u64) {
        self.gc_row_locks_from(horizon, Bound::Unbounded, usize::MAX);
    }

    /// Forgets the committed holders at or below `horizon` (see
    /// [`GcSample::row_lock_horizon`]) in at most `max_entries` entries from
    /// `start`, and removes the entries left without holders. Returns the key
    /// to resume after, or `None` when the pass reached the end of the map.
    #[spec(requires: horizon <= self.compute_lwm() && horizon < self.clock.peek() && max_entries > 0)]
    pub(super) fn gc_row_locks_from(
        &self,
        horizon: u64,
        start: Bound<RowID>,
        max_entries: usize,
    ) -> Option<RowID> {
        let mut last = None;
        for (processed, map_entry) in self.row_locks.range((start, Bound::Unbounded)).enumerate() {
            if processed == max_entries {
                return last;
            }
            let mut holders = map_entry.value().holders.lock();
            if holders
                .committed_ts
                .is_some_and(|commit_ts| commit_ts <= horizon)
            {
                holders.committed_ts = None;
            }
            if holders.is_empty() {
                // `lock_row` checks the removed mark after it gets the lock of
                // the entry, so it does not add a holder to a removed entry.
                map_entry.remove();
            }
            drop(holders);
            last = Some(map_entry.key().clone());
        }
        None
    }
}

impl GcSample {
    /// The commit timestamp at or below which garbage collection may forget a
    /// committed holder of a row lock: the lowest begin timestamp of the open
    /// transactions, but no higher than the clock at the sample.
    ///
    /// The clock bound matters when no transaction is open, where the low-water
    /// mark is `u64::MAX`. A transaction can begin, and a holder commit, while
    /// the pass runs. The holder then commits above the clock at the sample, so
    /// its lock stays. A holder that committed at or below the clock took its
    /// commit timestamp before the sample, so each transaction that began
    /// before it was in `txs` at the sample, and each one that begins later
    /// sees it.
    pub(super) fn row_lock_horizon(self) -> u64 {
        self.lwm.min(self.now)
    }
}

impl RowLockHolders {
    fn is_empty(&self) -> bool {
        self.uncommitted.is_empty() && self.committed_ts.is_none()
    }
}

/// The same as [`chain_write_of`], for a caller that walks the chain.
/// `last_replacer` is the marker of a writer that the caller saw leave a
/// version in `versions`. When it is `writer`, the answer needs no scan of the
/// chain. The result does not depend on the order of the chain.
#[spec(ensures: |out| *out == chain_write_of(versions, writer))]
fn chain_write_of_with_hint(
    versions: &[RowVersion],
    writer: TxTimestampOrID,
    last_replacer: Option<TxTimestampOrID>,
) -> ChainWrite {
    if last_replacer == Some(writer) {
        ChainWrite::Replace
    } else {
        chain_write_of(versions, writer)
    }
}

/// What the writer whose marker is `writer` did to the chain `versions`:
/// whether it left a version of its own in it.
///
/// It compares markers, not resolved states: the state of the writer can
/// change from preparing to committed during a check. Commit rewrites all the
/// markers of one writer in a chain under the write lock of the chain, so under
/// its read lock each writer has one marker in the chain.
fn chain_write_of(versions: &[RowVersion], writer: TxTimestampOrID) -> ChainWrite {
    let left_a_version = versions
        .iter()
        .any(|version| version.begin() == Some(writer) && version.end() != Some(writer));
    if left_a_version {
        ChainWrite::Replace
    } else {
        ChainWrite::Remove
    }
}
