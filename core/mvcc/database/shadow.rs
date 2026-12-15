//! A debug-build checker of the properties that the Lean model of the version
//! store proves (protocols/lean/TursoProtocols/Trusted/MvccSysProps.lean).
//!
//! The Lean model is sequentially consistent. This checker sees the real
//! effects of the shell, so it also finds a violation that a weak memory
//! ordering causes. The `MvStore` calls it at each effect that a property
//! needs and it panics on a violation.
//!
//! - `timestamps_unique`: each begin and end timestamp is larger than all the
//!   timestamps before it. The calls are under the clock lock, so their order
//!   is the order of the clock.
//! - `first_committer_wins`: two committed transactions that wrote the same
//!   table row do not overlap.
//! - `speculative_commit`: each transaction that a committed transaction took a
//!   commit dependency on committed.
//! - `exclusive_serial`: no transaction with writes commits between the begin
//!   and the end of a transaction that held `exclusive_tx` at prepare.
//! - `commit_lock_single_holder`: at most one transaction holds
//!   `pager_commit_lock`. A transaction reports the acquire after the lock is
//!   taken and the release before the lock is released, so the reports are in
//!   the order of the lock.
//! - `checkpoint_below_preparing`: the snapshot of a checkpoint is below the
//!   end timestamp of each transaction that prepared and did not commit. The
//!   checkpoint does not write a `Preparing` transaction, and recovery does
//!   not replay a frame at or below the snapshot, so its commit would be lost.
//!
//! Each call is in the same critical section as its effect where possible:
//! begin and prepare are under the clock lock. A commit is reported after the
//! store of `Committed`, outside any lock that other transactions take, so
//! the commits of two transactions can arrive in either order. A dependent
//! transaction can see its dependency `Committed` and report its own commit
//! first. Thus a dependency that did not commit yet is kept as pending, and
//! the check fails only when the dependency ends without a commit. The other
//! checks do not depend on the order between threads: each transaction reports
//! its commit before its removal, in the same thread.
//!
//! The specs `version_chain_well_formed` and `gc_removed_only_dead_versions` in
//! `mod.rs` check `chain_well_formed` and `gc_safe`. `read_sees_snapshot` is not
//! checked here: a read returns a `Row`, not the version that it found, and
//! the end of the found version can resolve after the read, so the check needs
//! each read of the transaction kept until the transaction commits.

use super::{RowID, RowKey, TxID};
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// The memory of the checker. Each method is one effect of the shell.
#[derive(Debug, Default)]
pub(crate) struct Shadow {
    /// The last begin or end timestamp that the clock gave.
    last_ts: Option<u64>,
    /// The begin timestamp of each transaction that began and is not removed.
    begins: HashMap<TxID, u64>,
    /// The begin timestamps of `begins`, in order, to find the oldest one.
    live_begins: BTreeSet<u64>,
    /// The committed transactions that a live transaction can still conflict
    /// with or depend on.
    committed: HashMap<TxID, Committed>,
    /// The committed transactions of `committed` by the last timestamp of the
    /// clock when each commit was recorded. A transaction that began later did
    /// not overlap the commit and could not depend on it.
    by_seen: BTreeMap<u64, Vec<TxID>>,
    /// The committed transactions of `committed` that wrote each table row.
    writers: HashMap<TableRow, Vec<TxID>>,
    /// The committed transactions that depend on each transaction that did not
    /// report its commit yet.
    pending_deps: HashMap<TxID, Vec<TxID>>,
    /// The transactions that held `exclusive_tx` when they prepared.
    exclusive_at_prepare: BTreeSet<TxID>,
    /// The committed transactions of `committed` that held `exclusive_tx` when
    /// they prepared.
    exclusives: BTreeSet<TxID>,
    /// The transaction that holds `pager_commit_lock`.
    commit_lock_holder: Option<TxID>,
    /// The end timestamp of each transaction that prepared and did not report
    /// its commit or its removal.
    preparing: HashMap<TxID, u64>,
}

/// A table row: the table ID and the rowid.
type TableRow = (i64, i64);

#[derive(Debug)]
struct Committed {
    begin: u64,
    end: u64,
    rows: Vec<TableRow>,
    /// The write set is not empty.
    wrote: bool,
}

impl Shadow {
    pub(crate) fn on_begin(&mut self, tx_id: TxID, begin_ts: u64) {
        self.take_ts(tx_id, begin_ts, "begin");
        let old = self.begins.insert(tx_id, begin_ts);
        assert!(old.is_none(), "shadow: tx {tx_id} began two times");
        self.live_begins.insert(begin_ts);
    }

    /// `exclusive` is true when `tx_id` holds `exclusive_tx` at prepare.
    pub(crate) fn on_prepare(&mut self, tx_id: TxID, end_ts: u64, exclusive: bool) {
        self.take_ts(tx_id, end_ts, "end");
        self.preparing.insert(tx_id, end_ts);
        if exclusive {
            self.exclusive_at_prepare.insert(tx_id);
        }
    }

    /// `rows` are the keys of the write set, `deps` the transactions that
    /// `tx_id` took a commit dependency on.
    pub(crate) fn on_commit(&mut self, tx_id: TxID, end_ts: u64, rows: Vec<RowID>, deps: &[TxID]) {
        if self.committed.contains_key(&tx_id) {
            // An abandoned group waiter stores `Committed` a second time.
            return;
        }
        self.preparing.remove(&tx_id);
        let begin = *self
            .begins
            .get(&tx_id)
            .unwrap_or_else(|| panic!("shadow: tx {tx_id} committed but did not begin"));
        for dep in deps {
            if self.committed.contains_key(dep) {
                continue;
            }
            // A dependency stays in `committed` while a transaction that began
            // before its commit is live, so a removed dependency that is not in
            // `committed` ended without a commit.
            assert!(
                self.begins.contains_key(dep),
                "speculative_commit: tx {tx_id} committed, but tx {dep} that it depends on ended without a commit"
            );
            self.pending_deps.entry(*dep).or_default().push(tx_id);
        }
        self.pending_deps.remove(&tx_id);
        let wrote = !rows.is_empty();
        let exclusive = self.exclusive_at_prepare.remove(&tx_id);
        self.check_exclusive_serial(tx_id, begin, end_ts, wrote, exclusive);
        // Only table rows: the conflict check of an index key covers more keys
        // than the key itself, or none for a key that is not unique.
        let mut rows: Vec<TableRow> = rows
            .into_iter()
            .filter_map(|row| match row.row_id {
                RowKey::Int(rowid) => Some((row.table_id.into(), rowid)),
                RowKey::Record(_) => None,
            })
            .collect();
        rows.sort_unstable();
        rows.dedup();
        for row in &rows {
            let writers = self.writers.entry(*row).or_default();
            for other in writers.iter() {
                let y = &self.committed[other];
                assert!(
                    y.end < begin || end_ts < y.begin,
                    "first_committer_wins: tx {tx_id} [{begin}, {end_ts}] and tx {other} [{}, {}] both wrote {row:?}",
                    y.begin,
                    y.end
                );
            }
            writers.push(tx_id);
        }
        let seen = self.last_ts.map_or(end_ts, |ts| ts.max(end_ts));
        self.by_seen.entry(seen).or_default().push(tx_id);
        self.committed.insert(
            tx_id,
            Committed {
                begin,
                end: end_ts,
                rows,
                wrote,
            },
        );
        if exclusive {
            self.exclusives.insert(tx_id);
        }
    }

    /// A commit of a transaction with writes is not inside the lifetime of a
    /// committed exclusive transaction, and a committed exclusive transaction
    /// has no commit with writes inside its lifetime. A transaction that
    /// `prune` removed ended before each live transaction began, so it cannot
    /// break the check.
    fn check_exclusive_serial(
        &self,
        tx_id: TxID,
        begin: u64,
        end: u64,
        wrote: bool,
        exclusive: bool,
    ) {
        if wrote {
            for other in &self.exclusives {
                let x = &self.committed[other];
                assert!(
                    !(x.begin < end && end < x.end),
                    "exclusive_serial: tx {tx_id} with writes committed at {end}, inside the lifetime [{}, {}] of the exclusive tx {other}",
                    x.begin,
                    x.end
                );
            }
        }
        if exclusive {
            for (other, y) in &self.committed {
                assert!(
                    !(y.wrote && begin < y.end && y.end < end),
                    "exclusive_serial: tx {other} with writes committed at {}, inside the lifetime [{begin}, {end}] of the exclusive tx {tx_id}",
                    y.end
                );
            }
        }
    }

    pub(crate) fn on_commit_lock_acquire(&mut self, tx_id: TxID) {
        if let Some(holder) = self.commit_lock_holder {
            panic!(
                "commit_lock_single_holder: tx {tx_id} took pager_commit_lock, but tx {holder} holds it"
            );
        }
        self.commit_lock_holder = Some(tx_id);
    }

    pub(crate) fn on_commit_lock_release(&mut self, tx_id: TxID) {
        // A destructor releases the lock after a panic. A second panic there
        // aborts the process and hides the first one.
        if std::thread::panicking() {
            return;
        }
        assert_eq!(
            self.commit_lock_holder,
            Some(tx_id),
            "commit_lock_single_holder: tx {tx_id} released pager_commit_lock that it does not hold"
        );
        self.commit_lock_holder = None;
    }

    /// The checkpoint took `snapshot_ts`. A transaction stores `Committed` or
    /// `Aborted` before it reports its commit or its removal, so a transaction
    /// in `preparing` can already be past `Preparing`. `still_preparing` reads
    /// the state of the store, so that such a transaction does not fail the
    /// check.
    pub(crate) fn on_checkpoint_snapshot(
        &self,
        snapshot_ts: u64,
        still_preparing: impl Fn(TxID) -> bool,
    ) {
        for (tx_id, end_ts) in &self.preparing {
            assert!(
                *end_ts > snapshot_ts || !still_preparing(*tx_id),
                "checkpoint_below_preparing: the checkpoint snapshot {snapshot_ts} is not below the end timestamp {end_ts} of tx {tx_id} that is preparing"
            );
        }
    }

    pub(crate) fn on_remove(&mut self, tx_id: TxID) {
        if let Some(dependents) = self.pending_deps.remove(&tx_id) {
            panic!(
                "speculative_commit: txs {dependents:?} committed, but tx {tx_id} that they depend on ended without a commit"
            );
        }
        if let Some(begin) = self.begins.remove(&tx_id) {
            self.live_begins.remove(&begin);
        }
        self.exclusive_at_prepare.remove(&tx_id);
        self.preparing.remove(&tx_id);
        self.prune();
    }

    fn take_ts(&mut self, tx_id: TxID, ts: u64, what: &str) {
        if let Some(last) = self.last_ts {
            assert!(
                ts > last,
                "timestamps_unique: tx {tx_id} took the {what} timestamp {ts}, but the clock already gave {last}"
            );
        }
        self.last_ts = Some(ts);
    }

    /// Forgets the committed transactions that each live transaction began
    /// after. A transaction that begins later gets a larger timestamp, so it
    /// cannot overlap them or depend on them either.
    fn prune(&mut self) {
        let oldest = self.live_begins.first().copied().unwrap_or(u64::MAX);
        while let Some(entry) = self.by_seen.first_entry() {
            if *entry.key() >= oldest {
                break;
            }
            for tx_id in entry.remove() {
                let tx = self
                    .committed
                    .remove(&tx_id)
                    .expect("by_seen names a committed tx");
                self.exclusives.remove(&tx_id);
                for row in tx.rows {
                    let writers = self.writers.get_mut(&row).expect("a row of a committed tx");
                    writers.retain(|w| *w != tx_id);
                    if writers.is_empty() {
                        self.writers.remove(&row);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mvcc::database::MVTableId;

    fn row(id: i64) -> RowID {
        RowID::new(MVTableId::new(-2), RowKey::Int(id))
    }

    #[test]
    fn serial_writers_of_a_row_pass() {
        let mut s = Shadow::default();
        s.on_begin(1, 1);
        s.on_prepare(1, 2, false);
        s.on_commit(1, 2, vec![row(1)], &[]);
        s.on_remove(1);
        s.on_begin(2, 3);
        s.on_prepare(2, 4, false);
        s.on_commit(2, 4, vec![row(1)], &[]);
        s.on_remove(2);
    }

    #[test]
    #[should_panic(expected = "commit_lock_single_holder")]
    fn two_commit_lock_holders_fail() {
        let mut s = Shadow::default();
        s.on_commit_lock_acquire(1);
        s.on_commit_lock_acquire(2);
    }

    #[test]
    fn serial_commit_lock_holders_pass() {
        let mut s = Shadow::default();
        s.on_commit_lock_acquire(1);
        s.on_commit_lock_release(1);
        s.on_commit_lock_acquire(2);
        s.on_commit_lock_release(2);
    }

    #[test]
    #[should_panic(expected = "first_committer_wins")]
    fn overlapping_writers_of_a_row_fail() {
        let mut s = Shadow::default();
        s.on_begin(1, 1);
        s.on_begin(2, 2);
        s.on_prepare(1, 3, false);
        s.on_commit(1, 3, vec![row(1)], &[]);
        s.on_remove(1);
        s.on_prepare(2, 4, false);
        s.on_commit(2, 4, vec![row(1)], &[]);
    }

    #[test]
    #[should_panic(expected = "speculative_commit")]
    fn commit_with_a_dependency_that_did_not_commit_fails() {
        let mut s = Shadow::default();
        s.on_begin(1, 1);
        s.on_begin(2, 2);
        s.on_prepare(1, 3, false);
        s.on_prepare(2, 4, false);
        s.on_commit(2, 4, vec![], &[1]);
        s.on_remove(1);
    }

    #[test]
    #[should_panic(expected = "speculative_commit")]
    fn commit_with_a_dependency_that_was_removed_fails() {
        let mut s = Shadow::default();
        s.on_begin(1, 1);
        s.on_begin(2, 2);
        s.on_prepare(1, 3, false);
        s.on_remove(1);
        s.on_prepare(2, 4, false);
        s.on_commit(2, 4, vec![], &[1]);
    }

    #[test]
    fn dependent_that_reports_its_commit_first_passes() {
        let mut s = Shadow::default();
        s.on_begin(1, 1);
        s.on_begin(2, 2);
        s.on_prepare(1, 3, false);
        s.on_prepare(2, 4, false);
        s.on_commit(2, 4, vec![], &[1]);
        s.on_remove(2);
        s.on_commit(1, 3, vec![], &[]);
        s.on_remove(1);
    }

    #[test]
    #[should_panic(expected = "timestamps_unique")]
    fn a_repeated_timestamp_fails() {
        let mut s = Shadow::default();
        s.on_begin(1, 5);
        s.on_prepare(1, 5, false);
    }

    #[test]
    fn writer_after_the_exclusive_tx_passes() {
        let mut s = Shadow::default();
        s.on_begin(1, 1);
        s.on_begin(2, 2);
        s.on_prepare(1, 3, true);
        s.on_commit(1, 3, vec![], &[]);
        s.on_remove(1);
        s.on_prepare(2, 4, false);
        s.on_commit(2, 4, vec![row(1)], &[]);
    }

    #[test]
    #[should_panic(expected = "exclusive_serial")]
    fn writer_inside_the_exclusive_tx_fails() {
        let mut s = Shadow::default();
        s.on_begin(1, 1);
        s.on_begin(2, 2);
        s.on_prepare(2, 3, false);
        s.on_commit(2, 3, vec![row(2)], &[]);
        s.on_remove(2);
        s.on_prepare(1, 4, true);
        s.on_commit(1, 4, vec![row(1)], &[]);
    }

    #[test]
    #[should_panic(expected = "exclusive_serial")]
    fn writer_that_reports_its_commit_after_the_exclusive_tx_fails() {
        let mut s = Shadow::default();
        s.on_begin(1, 1);
        s.on_begin(2, 2);
        s.on_prepare(2, 3, false);
        s.on_prepare(1, 4, true);
        s.on_commit(1, 4, vec![row(1)], &[]);
        s.on_commit(2, 3, vec![row(2)], &[]);
    }
}
