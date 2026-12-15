//! Row locks of the MVCC store.
//!
//! A transaction locks a row when its writes depend on the row and it does not
//! write the row itself. A foreign key check locks the parent row that it found,
//! because the child row that the transaction writes depends on the parent key.
//!
//! A lock never makes a transaction wait. A conflict between a lock and a write
//! fails one of the two transactions with [`LimboError::RowLockConflict`]. The
//! rules are the same as for a write-write conflict. A transaction wins if it
//! committed after the snapshot of the other one. If both transactions are
//! preparing, the one with the lower commit timestamp wins. The transaction
//! that commits second always finds the locks and writes of the other one,
//! because each transaction takes its locks and writes before it gets its
//! commit timestamp.
//!
//! A lock stays after its holder commits, until every transaction that began
//! before that commit has ended. Such a transaction does not see the writes of
//! the holder, so its own checks cannot find them. For example, a transaction
//! with an older snapshot must not delete a parent row whose child row the holder
//! inserted. Garbage collection removes a lock when no such transaction is left.
//!
//! The locks are in a map of their own, keyed by the [`RowID`] of the table row
//! or index entry, like the version chains. So a row that is only in the B-tree
//! can be locked, although it has no version chain.

use super::{
    lookup_tx_state, MvStore, RowID, RowKey, RowVersion, RowVersions, Transaction,
    TransactionState, TxID, TxTimestampOrID,
};
use crate::alloc::{ConcurrentAllocator, TryReserveError};
use crate::mvcc::clock::LogicalClock;
use crate::skiplist::comparator::BasicComparator;
use crate::skiplist::map::Entry;
use crate::skiplist::SkipMap;
use crate::sync::{Arc, Mutex};
use crate::{turso_assert_eq, LimboError, Result};
use std::ops::Bound;
use turso_macros::spec;

/// The strength of a row lock. The names are the ones of the PostgreSQL row
/// lock modes, so that `SELECT ... FOR UPDATE` and the other locking clauses
/// can add the stronger modes. A lock covers one table row or one index entry.
/// So the key of a table row is its rowid, and the key of an index entry is the
/// whole entry, rowid included. PostgreSQL counts the columns of every unique
/// index as the key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowLockMode {
    /// Keeps the key of the row. Another transaction may change other columns
    /// of the row, but it may not delete the row or change its key. A foreign
    /// key check takes it on the parent row.
    KeyShare,
}

impl RowLockMode {
    fn conflicts_with(self, write: ChainWrite) -> bool {
        match (self, write) {
            (RowLockMode::KeyShare, ChainWrite::Replace) => false,
            (RowLockMode::KeyShare, ChainWrite::Remove) => true,
        }
    }
}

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

/// The writer of a `begin` or `end` field of a version, resolved through the
/// state of the transaction when it was read.
#[derive(Clone, Copy, Debug)]
enum Writer {
    /// A transaction that has not committed, with its id.
    Uncommitted(TxID),
    /// A committed transaction, with its commit timestamp.
    Committed(u64),
}

/// The holders of the locks on one row.
///
/// A committed holder conflicts with a writer only when the snapshot of the
/// writer is older than the commit, so the newest commit of each mode decides
/// for all committed holders of that mode. Keeping only that timestamp bounds
/// the size of an entry by the number of open holders, also for a parent row
/// that gets many child rows while an old snapshot keeps the locks alive.
#[derive(Debug, Default)]
struct RowLockHolders {
    /// The holders that have not committed, with their modes.
    uncommitted: Vec<(TxID, RowLockMode)>,
    /// The newest commit timestamp of a transaction that held a key-share lock.
    key_share_committed_ts: Option<u64>,
}

impl RowLockHolders {
    fn committed_ts_mut(&mut self, mode: RowLockMode) -> &mut Option<u64> {
        match mode {
            RowLockMode::KeyShare => &mut self.key_share_committed_ts,
        }
    }

    /// True if a committed holder whose lock conflicts with `write` committed
    /// after `begin_ts`.
    fn committed_holder_conflicts(&self, write: ChainWrite, begin_ts: u64) -> bool {
        RowLockMode::KeyShare.conflicts_with(write)
            && self
                .key_share_committed_ts
                .is_some_and(|commit_ts| commit_ts > begin_ts)
    }

    fn is_empty(&self) -> bool {
        self.uncommitted.is_empty() && self.key_share_committed_ts.is_none()
    }
}

/// The locks on one row.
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
    mode: RowLockMode,
    entry: Arc<RowLockEntry>,
}

impl<Clock: LogicalClock, A: ConcurrentAllocator> MvStore<Clock, A> {
    /// Locks the row `id` for transaction `tx_id`.
    ///
    /// Fails with [`LimboError::RowLockConflict`] when a transaction that
    /// committed after the snapshot of `tx_id` deleted the row or changed its
    /// key. The row must be visible to `tx_id`. Commit checks the lock again,
    /// because a transaction that has not committed yet can still conflict.
    pub(in crate::mvcc) fn lock_row(
        &self,
        tx_id: TxID,
        id: RowID,
        mode: RowLockMode,
    ) -> Result<()> {
        let tx = self
            .txs
            .get(&tx_id)
            .ok_or_else(|| LimboError::NoSuchTransactionID(tx_id.to_string()))?;
        let tx = tx.value();
        turso_assert_eq!(tx.state, TransactionState::Active);
        // A statement that writes many child rows of one parent locks the same
        // row again and again. Commit checks the held lock again, so a repeat
        // needs no check now.
        if tx
            .row_locks
            .lock()
            .last()
            .is_some_and(|held| held.id == id && held.mode == mode)
        {
            return Ok(());
        }
        if let Some(versions) = self.version_chain_of(&id) {
            let versions = versions.read();
            // A row that the transaction wrote needs no lock. No other
            // transaction sees a row that it inserted, and a write of another
            // transaction to a row that it updated is a write-write conflict.
            if chain_write_of(&versions, TxTimestampOrID::TxID(tx_id)) == ChainWrite::Replace {
                return Ok(());
            }
            if self.lock_conflicts_with_chain(tx, &versions, mode, None) {
                tracing::debug!(
                    "lock_row: tx {tx_id} cannot lock {id:?} in {mode:?}: a committed writer removed it"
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
            let map_entry = self.get_or_create_row_lock_entry(id.clone())?;
            let entry = map_entry.value().clone();
            let mut holders = entry.holders.lock();
            if map_entry.is_removed() {
                continue;
            }
            if holders
                .uncommitted
                .iter()
                .any(|&(holder, held_mode)| holder == tx_id && held_mode == mode)
            {
                return Ok(());
            }
            holders
                .uncommitted
                .try_reserve(1)
                .map_err(TryReserveError::from)?;
            holders.uncommitted.push((tx_id, mode));
            drop(holders);
            tx.row_locks.lock().push(HeldRowLock { id, mode, entry });
            return Ok(());
        }
    }

    #[turso_macros::allocation_site(crate::alloc::MvStoreAllocationSite::RowLockEntry)]
    fn get_or_create_row_lock_entry(
        &self,
        id: RowID,
    ) -> Result<RowLockMapEntry<'_, A>, TryReserveError> {
        self.row_locks
            .try_get_or_insert_with(id, || Arc::new(RowLockEntry::default()))
    }

    /// Checks the locks of a transaction that is committing with `end_ts`
    /// against the writes of other transactions to the locked rows.
    pub(super) fn check_held_row_locks(&self, tx: &Transaction<A>, end_ts: u64) -> Result<()> {
        for lock in tx.row_locks.lock().iter() {
            let Some(versions) = self.version_chain_of(&lock.id) else {
                continue;
            };
            if self.lock_conflicts_with_chain(tx, &versions.read(), lock.mode, Some(end_ts)) {
                tracing::debug!(
                    "check_held_row_locks: tx {} holds {:?} on {:?}, which a winning writer removed",
                    tx.tx_id,
                    lock.mode,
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
    pub(super) fn check_row_locks_on_written_chain(
        &self,
        tx: &Transaction<A>,
        id: &RowID,
        versions: &RowVersions<A>,
        end_ts: u64,
    ) -> Result<()> {
        let Some(map_entry) = self.row_locks.get(id) else {
            return Ok(());
        };
        let write = chain_write_of(&versions.read(), TxTimestampOrID::TxID(tx.tx_id));
        let holders = map_entry.value().holders.lock();
        if holders.committed_holder_conflicts(write, tx.begin_ts) {
            tracing::debug!(
                "check_row_locks_on_written_chain: tx {} removed {id:?}, which a holder that committed after its snapshot locked",
                tx.tx_id
            );
            return Err(LimboError::RowLockConflict);
        }
        for &(holder_id, mode) in &holders.uncommitted {
            if holder_id != tx.tx_id
                && mode.conflicts_with(write)
                && self.other_tx_wins(tx, holder_id, end_ts)
            {
                tracing::debug!(
                    "check_row_locks_on_written_chain: tx {} removed {id:?}, which tx {holder_id} locked in {mode:?} and wins",
                    tx.tx_id
                );
                return Err(LimboError::RowLockConflict);
            }
        }
        Ok(())
    }

    /// True if another transaction deleted or changed the row of `versions` in a
    /// way that conflicts with a lock of `tx` in `mode`, and wins over `tx`. With
    /// `end_ts`, `tx` is committing; without it, `tx` is taking the lock.
    fn lock_conflicts_with_chain(
        &self,
        tx: &Transaction<A>,
        versions: &[RowVersion],
        mode: RowLockMode,
        end_ts: Option<u64>,
    ) -> bool {
        versions.iter().any(|version| {
            let Some(end) = version.end() else {
                return false;
            };
            let writer_wins = match self.writer_of(end) {
                Writer::Uncommitted(writer_id) if writer_id == tx.tx_id => false,
                Writer::Uncommitted(writer_id) => match end_ts {
                    Some(end_ts) => self.other_tx_wins(tx, writer_id, end_ts),
                    // A writer that has not committed can still abort, so taking
                    // the lock leaves the decision to the commit of either.
                    None => false,
                },
                Writer::Committed(commit_ts) => commit_ts > tx.begin_ts,
            };
            writer_wins && mode.conflicts_with(chain_write_of(versions, end))
        })
    }

    /// True if the transaction `other_id`, which was not committed when the
    /// caller found it as the writer of a version or as a lock holder, wins
    /// over `tx`, which commits with `end_ts`.
    fn other_tx_wins(&self, tx: &Transaction<A>, other_id: TxID, end_ts: u64) -> bool {
        match lookup_tx_state(&self.txs, &self.finalized_tx_states, other_id) {
            Some(TransactionState::Committed(commit_ts)) => commit_ts > tx.begin_ts,
            // A transaction preparing at or before `tx.begin_ts` is already in
            // `tx`'s snapshot via speculative reads/ignores and commit
            // dependencies. Otherwise the lower commit timestamp wins: `tx` is
            // preparing already, so a transaction with a higher one sees `tx`
            // when it validates.
            Some(TransactionState::Preparing(other_end_ts)) => {
                other_end_ts > tx.begin_ts && other_end_ts < end_ts
            }
            // An active transaction sees `tx` when it validates.
            Some(TransactionState::Active) => false,
            Some(TransactionState::Aborted) | Some(TransactionState::Terminated) => false,
            // Commit rewrites the markers and the locks of a transaction, and
            // rollback removes them, before the transaction leaves `txs`. If that
            // ever fails, treat the other transaction as the winner.
            None => {
                tracing::debug!(
                    "other_tx_wins: tx {other_id} is in neither txs nor finalized_tx_states; treating it as the winner"
                );
                true
            }
        }
    }

    fn writer_of(&self, field: TxTimestampOrID) -> Writer {
        match field {
            TxTimestampOrID::Timestamp(commit_ts) => Writer::Committed(commit_ts),
            TxTimestampOrID::TxID(tx_id) => {
                match lookup_tx_state(&self.txs, &self.finalized_tx_states, tx_id) {
                    Some(TransactionState::Committed(commit_ts)) => Writer::Committed(commit_ts),
                    _ => Writer::Uncommitted(tx_id),
                }
            }
        }
    }

    /// Moves at most `max` of the locks of `tx` from its id to its commit
    /// timestamp, and forgets them. Returns true when no lock is left. All
    /// locks must be moved before `tx` leaves `txs`.
    #[spec(ensures: |out| !*out || tx.row_locks.lock().is_empty())]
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
            holders
                .uncommitted
                .retain(|&(holder, held_mode)| !(holder == tx.tx_id && held_mode == lock.mode));
            let committed_ts = holders.committed_ts_mut(lock.mode);
            *committed_ts = Some(committed_ts.map_or(end_ts, |ts| ts.max(end_ts)));
        }
        held.is_empty()
    }

    /// Removes the locks that `tx` took after it had taken `keep` of them.
    /// Rollback calls it with zero; a read-only commit calls it too, because
    /// no write of the transaction depends on its locks.
    #[spec(ensures: tx.row_locks.lock().len() <= keep)]
    pub(super) fn release_row_locks(&self, tx: &Transaction<A>, keep: usize) {
        let mut held = tx.row_locks.lock();
        if held.len() <= keep {
            return;
        }
        for lock in held.drain(keep..) {
            lock.entry
                .holders
                .lock()
                .uncommitted
                .retain(|&(holder, held_mode)| !(holder == tx.tx_id && held_mode == lock.mode));
        }
    }

    /// Removes the locks that no transaction can conflict with anymore, in at
    /// most `max_entries` entries, from where the previous call stopped.
    /// Returns true when the pass reached the end of the map. One caller at a
    /// time: `gc_incremental` runs single-flight.
    pub(super) fn gc_row_locks_incremental(&self, max_entries: usize) -> bool {
        if max_entries == 0 {
            return false;
        }

        let start = match self.gc_row_locks_cursor.lock().take() {
            Some(id) => Bound::Excluded(id),
            None => Bound::Unbounded,
        };
        let resume_after = self.gc_row_locks_from(self.row_lock_gc_horizon(), start, max_entries);
        let reached_end = resume_after.is_none();
        *self.gc_row_locks_cursor.lock() = resume_after;
        reached_end
    }

    /// Removes the locks that no transaction can conflict with anymore, in the
    /// whole map.
    pub(super) fn gc_all_row_locks(&self) {
        self.gc_row_locks_from(self.row_lock_gc_horizon(), Bound::Unbounded, usize::MAX);
    }

    /// The commit timestamp at or below which garbage collection may forget a
    /// committed holder: the lowest begin timestamp of the open transactions,
    /// but no higher than the clock at the sample.
    ///
    /// The clock bound matters when no transaction is open, where the low-water
    /// mark is `u64::MAX`. A transaction can begin, and a holder commit, while
    /// the pass runs. The holder then commits above the clock at the sample, so
    /// its lock stays. A holder that committed at or below the clock took its
    /// commit timestamp before the sample, so each transaction that began
    /// before it was in `txs` at the sample, and each one that begins later
    /// sees it.
    #[spec(ensures: |out| *out <= self.compute_lwm() && *out < self.clock.peek())]
    pub(super) fn row_lock_gc_horizon(&self) -> u64 {
        let mut horizon = 0;
        self.clock
            .get_timestamp(|now| horizon = self.compute_lwm().min(now));

        horizon
    }

    /// Forgets the committed holders at or below `horizon` (see
    /// [`Self::row_lock_gc_horizon`]) in at most `max_entries` entries from
    /// `start`, and removes the entries left without holders. Returns the key
    /// to resume after, or `None` when the pass reached the end of the map.
    #[spec(requires: horizon <= self.compute_lwm() && max_entries > 0)]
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
            let committed_ts = holders.committed_ts_mut(RowLockMode::KeyShare);
            if committed_ts.is_some_and(|commit_ts| commit_ts <= horizon) {
                *committed_ts = None;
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
