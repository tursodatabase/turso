//! Decisions of the MVCC version store: the commit-time conflict check, the
//! delete of a visible version, the rollback of a version, the rewrite of
//! transaction IDs to a commit timestamp, the insert position of a version in
//! its chain, garbage collection of versions, and the prune of the cache of
//! final transaction states.
//!
//! The shell in `core/mvcc/database/mod.rs` holds the version chains and walks
//! them. For each version, it gives the fields of the version to the core, and
//! it looks up the state of a transaction only when the core needs it. The core
//! decides what the shell does with the version.

use crate::mvcc_visibility::{Mark, Owner, TxState, Violation};

/// The begin or end field of a row version, without the state of its
/// transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Field {
    Unset,
    /// The commit timestamp of a committed transaction.
    Ts(u64),
    /// The ID of a transaction that did not convert the field to a timestamp yet.
    Tx(u64),
}

/// Returns true when `f` holds the transaction ID `tx_id`.
fn is_tx(f: Field, tx_id: u64) -> bool {
    match f {
        Field::Tx(id) => id == tx_id,
        Field::Unset | Field::Ts(_) => false,
    }
}

/// The transaction that commits. It is in the preparing state with the end
/// timestamp `end_ts`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Committer {
    pub tx_id: u64,
    pub begin_ts: u64,
    pub end_ts: u64,
}

/// A row version of a chain, as the shell keeps it
/// (core/mvcc/database/mod.rs:760). `I` is the type of the version ID, and `F`
/// is the type of a set begin or end field. `None` is an unset field. The Lean
/// model holds its chains in this type.
pub struct Ver<I, F> {
    pub id: I,
    pub begin: Option<F>,
    pub end: Option<F>,
}

/// The memory of one transaction that the version store uses
/// (core/mvcc/database/mod.rs:1280, 1236-1238): the begin timestamp, the end
/// timestamp that prepare took, the state, and the write set `ws`. `K` is the
/// type of the write set: the keys that the transaction wrote, in the order of
/// the first write, each one time.
pub struct Tx<K> {
    pub begin: u64,
    pub end_ts: Option<u64>,
    pub state: TxState,
    pub ws: K,
}

/// The decision about the end field of a version that the committer wrote.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EndCheck {
    /// The commit fails with a write-write conflict.
    Conflict,
    /// The version does not conflict. The shell goes to the next version.
    Skip,
    /// The version does not conflict if the transaction with this ID commits.
    /// The shell registers a commit dependency on it and goes to the next
    /// version.
    SkipWithDependency(u64),
    /// The shell looks up the begin field and calls [`check_begin`].
    CheckBegin,
    Impossible(Violation),
}

/// Decides if the end field `end` of a version makes the commit of `c` fail.
/// `begin_unset` is true when the begin field of the version is unset.
///
/// The core skips the end field that `c` wrote before it reads the owner. Thus
/// the shell does not need to look up the state of `c` itself.
pub fn check_end(c: Committer, end: Mark, begin_unset: bool) -> EndCheck {
    match end {
        // Another transaction deleted or replaced the version and committed.
        Mark::Ts(ts) => committed_end(c, ts),
        Mark::Tx { id, owner } => {
            if id == c.tx_id {
                // The committer deleted the version itself.
                EndCheck::Skip
            } else {
                match owner {
                    Owner::Live(state) | Owner::Finalized(state) => match state {
                        TxState::Committed(ts) => committed_end(c, ts),
                        // Hekaton speculative ignore: the deletion is in the
                        // snapshot of the committer if the deleting transaction
                        // commits.
                        TxState::Preparing(other_end_ts) => {
                            if other_end_ts < c.begin_ts {
                                EndCheck::SkipWithDependency(id)
                            } else if begin_unset && other_end_ts < c.end_ts {
                                // A B-tree tombstone is a write lock on a row
                                // in the B-tree. The lower end timestamp wins.
                                EndCheck::Conflict
                            } else {
                                EndCheck::CheckBegin
                            }
                        }
                        // The deletion can fail, so the version can still be
                        // live.
                        TxState::Active | TxState::Aborted | TxState::Terminated => {
                            EndCheck::CheckBegin
                        }
                    },
                    Owner::Gone => EndCheck::CheckBegin,
                }
            }
        }
        Mark::Unset => EndCheck::CheckBegin,
    }
}

/// A deletion committed at `ts` conflicts with the committer when it is not in
/// the snapshot of the committer.
fn committed_end(c: Committer, ts: u64) -> EndCheck {
    if ts == c.begin_ts {
        EndCheck::Impossible(Violation::EqualTimestamps)
    } else if ts > c.begin_ts {
        EndCheck::Conflict
    } else {
        EndCheck::Skip
    }
}

/// The decision about the begin field of a version that the committer wrote.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BeginCheck {
    /// The commit fails with a write-write conflict.
    Conflict,
    /// The version does not conflict.
    Ok,
}

/// Decides if the begin field `begin` of a version makes the commit of `c`
/// fail. The shell calls it after [`check_end`] returns
/// [`EndCheck::CheckBegin`].
///
/// The core skips the begin field that `c` wrote before it reads the owner.
pub fn check_begin(c: Committer, begin: Mark) -> BeginCheck {
    match begin {
        Mark::Tx { id, owner } => {
            if id == c.tx_id {
                BeginCheck::Ok
            } else {
                match owner {
                    Owner::Live(state) | Owner::Finalized(state) => match state {
                        TxState::Committed(_) => BeginCheck::Conflict,
                        // Both transactions prepare. The lower end timestamp
                        // wins. The other transaction aborts when it checks.
                        TxState::Preparing(other_end_ts) => {
                            if other_end_ts < c.end_ts {
                                BeginCheck::Conflict
                            } else {
                                BeginCheck::Ok
                            }
                        }
                        // An active transaction sees the committer when it
                        // commits.
                        TxState::Active | TxState::Aborted | TxState::Terminated => BeginCheck::Ok,
                    },
                    // Treat a missing transaction as a conflict.
                    Owner::Gone => BeginCheck::Conflict,
                }
            }
        }
        // A committed version of the same row exists.
        Mark::Ts(_) => BeginCheck::Conflict,
        // A B-tree tombstone has no begin field to check.
        Mark::Unset => BeginCheck::Ok,
    }
}

/// The scan that walks a version chain from the newest version to the oldest:
/// the read of a row (core/mvcc/database/mod.rs:6202-6205, 6237-6240) or the
/// delete of a row (core/mvcc/database/mod.rs:6107-6127).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Walk {
    Read,
    Delete,
}

/// What the shell does next with the current version of a walk.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum WalkStep {
    /// Check if the end field of the current version is visible.
    CheckEnd,
    /// The read gives the current version.
    Found,
    /// Go to the next older version.
    Next,
    /// Give the current version to `delete_step`. The value tells if the
    /// version is visible.
    Decide(bool),
}

/// The step of `walk` after the check of the begin field of the current
/// version. A version with a begin field that is not visible is not visible, so
/// the walk does not check its end field.
pub fn walk_begin(walk: Walk, begin_visible: bool) -> WalkStep {
    match (walk, begin_visible) {
        (_, true) => WalkStep::CheckEnd,
        (Walk::Read, false) => WalkStep::Next,
        (Walk::Delete, false) => WalkStep::Decide(false),
    }
}

/// The step of `walk` after the check of the end field of the current version.
/// Only a version with a visible begin field gets this check.
pub fn walk_end(walk: Walk, end_visible: bool) -> WalkStep {
    match (walk, end_visible) {
        (Walk::Read, true) => WalkStep::Found,
        (Walk::Read, false) => WalkStep::Next,
        (Walk::Delete, visible) => WalkStep::Decide(visible),
    }
}

/// What the shell does with one version when a transaction deletes a row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeleteStep {
    /// The delete fails with a write-write conflict.
    Conflict,
    /// The shell sets the end field of the version to the ID of the
    /// transaction and stops.
    Mark,
    /// The shell goes to the next older version.
    Next,
}

/// Returns true when the delete must check the version for a write-write
/// conflict. A transaction deletes only a version that it sees. A B-tree
/// tombstone (begin field unset) is not visible, but its end field can show a
/// conflict.
pub fn delete_checks_conflict(visible: bool, begin_unset: bool) -> bool {
    visible || begin_unset
}

/// Decides what the delete does with a version. `conflict` is the result of the
/// write-write conflict check. The shell computes it only when
/// [`delete_checks_conflict`] is true. Else the core ignores it.
pub fn delete_step(visible: bool, begin_unset: bool, conflict: bool) -> DeleteStep {
    if delete_checks_conflict(visible, begin_unset) && conflict {
        DeleteStep::Conflict
    } else if visible {
        DeleteStep::Mark
    } else {
        DeleteStep::Next
    }
}

/// What the shell does with one version when transaction `tx_id` rolls back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RollbackAction {
    /// False when the transaction created the version. The shell removes it.
    pub keep: bool,
    /// True when the transaction deleted a version that it did not create. The
    /// shell unsets the end field.
    pub clear_end: bool,
    /// True when the rollback makes a deleted row live again.
    pub restores_rowid: bool,
}

/// Decides what the rollback of transaction `tx_id` does with a version that
/// has the fields `begin` and `end`. `btree_resident` is true when the row was
/// in the B-tree before MVCC.
pub fn rollback_action(
    tx_id: u64,
    begin: Field,
    end: Field,
    btree_resident: bool,
) -> RollbackAction {
    let created = is_tx(begin, tx_id);
    let deleted = is_tx(end, tx_id);
    RollbackAction {
        keep: !created,
        clear_end: !created && deleted,
        // An inserted row already advanced the row ID allocator. If the
        // transaction created and deleted the version, the rollback makes an
        // older row live only when the row is still in the B-tree.
        restores_rowid: deleted && (!created || btree_resident),
    }
}

/// Returns the field `f` after transaction `tx_id` commits at `end_ts`. The
/// commit converts its own ID to its commit timestamp.
pub fn rewrite_field(tx_id: u64, end_ts: u64, f: Field) -> Field {
    if is_tx(f, tx_id) {
        Field::Ts(end_ts)
    } else {
        f
    }
}

/// What the shell does at one version when it inserts a new version in a
/// chain. The shell walks the chain from newest to oldest.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InsertScan {
    /// The shell goes to the next older version.
    Next,
    /// The shell inserts the new version after this version and stops.
    InsertAfter,
    /// The shell replaces this version with the new version and stops.
    Replace,
}

/// Decides where the new version goes. `existing_begin` and `new_begin` are the
/// begin timestamps of the version in the chain and of the new version. The
/// shell resolves a transaction ID to the begin timestamp of the transaction,
/// and an unset field to 0. `existing` and `new` are the begin fields.
pub fn insert_scan(existing_begin: u64, new_begin: u64, existing: Field, new: Field) -> InsertScan {
    if existing_begin <= new_begin {
        // Recovery can replay several operations of one transaction on one row,
        // and they have the same begin timestamp. Keep only the latest version,
        // so that a reader does not see an old intermediate version. Do this
        // only when both begin fields are timestamps: an unset begin field
        // marks a committed tombstone over a B-tree row, and a later tombstone
        // of a statement must not replace it.
        match existing {
            Field::Ts(e) => match new {
                Field::Ts(n) => {
                    if e == n {
                        InsertScan::Replace
                    } else {
                        InsertScan::InsertAfter
                    }
                }
                Field::Unset | Field::Tx(_) => InsertScan::InsertAfter,
            },
            Field::Unset | Field::Tx(_) => InsertScan::InsertAfter,
        }
    } else {
        InsertScan::Next
    }
}

/// Decides if garbage collection keeps one version of a chain. Returns false
/// when the shell removes the version.
///
/// `lwm` is the low-water mark: the oldest timestamp that a reader can see.
/// `ckpt_max` is the largest timestamp that the checkpoint wrote to the B-tree.
/// `passive` is true for a passive checkpoint. `btree_resident` is true when
/// the row was in the B-tree before MVCC. `materialized_for_readers` is true
/// when the version is in the B-tree and no active reader reads below that
/// frame. `has_current` is true when the chain has a version with a begin
/// timestamp and no end field.
#[expect(clippy::too_many_arguments)]
pub fn gc_keep(
    lwm: u64,
    ckpt_max: u64,
    passive: bool,
    begin: Field,
    end: Field,
    btree_resident: bool,
    materialized_for_readers: bool,
    has_current: bool,
) -> bool {
    match end {
        // Rule 1: a version with no begin field and no end field is aborted
        // garbage.
        Field::Unset => !matches!(begin, Field::Unset),
        // Rule 2: no reader can see a version that a transaction deleted at
        // or before the low-water mark.
        Field::Ts(e) => {
            if e > lwm {
                true
            } else if passive {
                // Keep the version until its delete is in the B-tree and
                // every reader can see it there.
                !materialized_for_readers
            } else {
                // Keep the version until the checkpoint writes its delete.
                // Keep a tombstone with no current successor. Keep a version
                // that is in the B-tree: it is the only proof that the
                // checkpoint must write a later delete (#7638).
                let in_btree = btree_resident
                    || match begin {
                        Field::Ts(b) => b <= ckpt_max,
                        Field::Unset | Field::Tx(_) => false,
                    };
                e > ckpt_max && (in_btree || !has_current)
            }
        }
        Field::Tx(_) => true,
    }
}

/// Decides if garbage collection removes the last version of a chain. The
/// shell calls this only when the chain has one version after `gc_keep`.
/// The arguments have the same meaning as in `gc_keep`.
///
/// The removal occurs only when no transaction is active (`lwm` is
/// `u64::MAX`). A scan that reads the chain and the B-tree together can lose
/// the row if the chain becomes empty during the scan, while the B-tree side
/// already skipped the key.
pub fn gc_drop_last(
    lwm: u64,
    ckpt_max: u64,
    passive: bool,
    begin: Field,
    end: Field,
    materialized_for_readers: bool,
) -> bool {
    match end {
        Field::Unset => match begin {
            Field::Ts(b) => {
                lwm == u64::MAX && materialized_for_readers && (passive || b <= ckpt_max)
            }
            Field::Unset | Field::Tx(_) => false,
        },
        Field::Ts(_) | Field::Tx(_) => false,
    }
}

/// Decides if the cache keeps the final state of a transaction. `referenced`
/// is true when a version holds the ID of the transaction. `still_in_txs` is
/// true when the transaction is still in the transaction map.
pub fn prune_keep(referenced: bool, still_in_txs: bool) -> bool {
    referenced || still_in_txs
}

#[cfg(test)]
mod tests {
    use super::*;

    const C: Committer = Committer {
        tx_id: 7,
        begin_ts: 10,
        end_ts: 20,
    };

    fn tx(id: u64, state: TxState) -> Mark {
        Mark::Tx {
            id,
            owner: Owner::Live(state),
        }
    }

    #[test]
    fn check_end_timestamp() {
        assert_eq!(check_end(C, Mark::Ts(11), false), EndCheck::Conflict);
        assert_eq!(check_end(C, Mark::Ts(9), false), EndCheck::Skip);
        assert_eq!(
            check_end(C, Mark::Ts(10), false),
            EndCheck::Impossible(Violation::EqualTimestamps)
        );
    }

    #[test]
    fn check_end_own_id_skips_for_any_owner() {
        let own = |owner| Mark::Tx { id: 7, owner };
        for owner in [
            Owner::Gone,
            Owner::Live(TxState::Active),
            Owner::Live(TxState::Committed(15)),
            Owner::Finalized(TxState::Aborted),
        ] {
            assert_eq!(check_end(C, own(owner), true), EndCheck::Skip);
        }
    }

    #[test]
    fn check_end_committed_owner() {
        assert_eq!(
            check_end(C, tx(3, TxState::Committed(15)), false),
            EndCheck::Conflict
        );
        assert_eq!(
            check_end(C, tx(3, TxState::Committed(5)), false),
            EndCheck::Skip
        );
        assert_eq!(
            check_end(C, tx(3, TxState::Committed(10)), false),
            EndCheck::Impossible(Violation::EqualTimestamps)
        );
        let finalized = Mark::Tx {
            id: 3,
            owner: Owner::Finalized(TxState::Committed(15)),
        };
        assert_eq!(check_end(C, finalized, false), EndCheck::Conflict);
    }

    #[test]
    fn check_end_preparing_owner() {
        assert_eq!(
            check_end(C, tx(3, TxState::Preparing(9)), false),
            EndCheck::SkipWithDependency(3)
        );
        assert_eq!(
            check_end(C, tx(3, TxState::Preparing(15)), true),
            EndCheck::Conflict
        );
        assert_eq!(
            check_end(C, tx(3, TxState::Preparing(15)), false),
            EndCheck::CheckBegin
        );
        assert_eq!(
            check_end(C, tx(3, TxState::Preparing(25)), true),
            EndCheck::CheckBegin
        );
        // An end timestamp equal to the begin timestamp is not a speculative ignore.
        assert_eq!(
            check_end(C, tx(3, TxState::Preparing(10)), true),
            EndCheck::Conflict
        );
    }

    #[test]
    fn check_end_falls_through_to_begin() {
        for state in [TxState::Active, TxState::Aborted, TxState::Terminated] {
            assert_eq!(check_end(C, tx(3, state), true), EndCheck::CheckBegin);
        }
        let gone = Mark::Tx {
            id: 3,
            owner: Owner::Gone,
        };
        assert_eq!(check_end(C, gone, true), EndCheck::CheckBegin);
        assert_eq!(check_end(C, Mark::Unset, true), EndCheck::CheckBegin);
    }

    #[test]
    fn check_begin_arms() {
        let own = Mark::Tx {
            id: 7,
            owner: Owner::Gone,
        };
        assert_eq!(check_begin(C, own), BeginCheck::Ok);
        assert_eq!(
            check_begin(C, tx(3, TxState::Committed(15))),
            BeginCheck::Conflict
        );
        assert_eq!(
            check_begin(C, tx(3, TxState::Preparing(15))),
            BeginCheck::Conflict
        );
        assert_eq!(
            check_begin(C, tx(3, TxState::Preparing(25))),
            BeginCheck::Ok
        );
        for state in [TxState::Active, TxState::Aborted, TxState::Terminated] {
            assert_eq!(check_begin(C, tx(3, state)), BeginCheck::Ok);
        }
        let finalized = Mark::Tx {
            id: 3,
            owner: Owner::Finalized(TxState::Committed(15)),
        };
        assert_eq!(check_begin(C, finalized), BeginCheck::Conflict);
        let gone = Mark::Tx {
            id: 3,
            owner: Owner::Gone,
        };
        assert_eq!(check_begin(C, gone), BeginCheck::Conflict);
        assert_eq!(check_begin(C, Mark::Ts(5)), BeginCheck::Conflict);
        assert_eq!(check_begin(C, Mark::Ts(15)), BeginCheck::Conflict);
        assert_eq!(check_begin(C, Mark::Unset), BeginCheck::Ok);
    }

    #[test]
    fn walk_steps() {
        assert_eq!(walk_begin(Walk::Read, true), WalkStep::CheckEnd);
        assert_eq!(walk_begin(Walk::Read, false), WalkStep::Next);
        assert_eq!(walk_begin(Walk::Delete, true), WalkStep::CheckEnd);
        assert_eq!(walk_begin(Walk::Delete, false), WalkStep::Decide(false));
        assert_eq!(walk_end(Walk::Read, true), WalkStep::Found);
        assert_eq!(walk_end(Walk::Read, false), WalkStep::Next);
        assert_eq!(walk_end(Walk::Delete, true), WalkStep::Decide(true));
        assert_eq!(walk_end(Walk::Delete, false), WalkStep::Decide(false));
    }

    #[test]
    fn delete_steps() {
        assert!(!delete_checks_conflict(false, false));
        assert!(delete_checks_conflict(true, false));
        assert!(delete_checks_conflict(false, true));
        assert_eq!(delete_step(true, false, true), DeleteStep::Conflict);
        assert_eq!(delete_step(false, true, true), DeleteStep::Conflict);
        assert_eq!(delete_step(true, false, false), DeleteStep::Mark);
        assert_eq!(delete_step(true, true, false), DeleteStep::Mark);
        assert_eq!(delete_step(false, true, false), DeleteStep::Next);
        // The core ignores `conflict` when it does not check for a conflict.
        assert_eq!(delete_step(false, false, true), DeleteStep::Next);
    }

    #[test]
    fn rollback_actions() {
        let act = |keep, clear_end, restores_rowid| RollbackAction {
            keep,
            clear_end,
            restores_rowid,
        };
        // Created by the transaction: removed.
        assert_eq!(
            rollback_action(7, Field::Tx(7), Field::Unset, false),
            act(false, false, false)
        );
        // Created and deleted by the transaction.
        assert_eq!(
            rollback_action(7, Field::Tx(7), Field::Tx(7), false),
            act(false, false, false)
        );
        assert_eq!(
            rollback_action(7, Field::Tx(7), Field::Tx(7), true),
            act(false, false, true)
        );
        // Deleted by the transaction: the end field is cleared.
        assert_eq!(
            rollback_action(7, Field::Ts(3), Field::Tx(7), false),
            act(true, true, true)
        );
        assert_eq!(
            rollback_action(7, Field::Unset, Field::Tx(7), true),
            act(true, true, true)
        );
        // Another transaction owns the fields.
        assert_eq!(
            rollback_action(7, Field::Tx(8), Field::Tx(8), true),
            act(true, false, false)
        );
        assert_eq!(
            rollback_action(7, Field::Ts(7), Field::Ts(7), true),
            act(true, false, false)
        );
    }

    #[test]
    fn rewrite_fields() {
        assert_eq!(rewrite_field(7, 20, Field::Tx(7)), Field::Ts(20));
        assert_eq!(rewrite_field(7, 20, Field::Tx(8)), Field::Tx(8));
        assert_eq!(rewrite_field(7, 20, Field::Ts(7)), Field::Ts(7));
        assert_eq!(rewrite_field(7, 20, Field::Unset), Field::Unset);
    }

    #[test]
    fn insert_scans() {
        assert_eq!(
            insert_scan(5, 4, Field::Ts(5), Field::Ts(4)),
            InsertScan::Next
        );
        assert_eq!(
            insert_scan(5, 5, Field::Ts(5), Field::Ts(5)),
            InsertScan::Replace
        );
        assert_eq!(
            insert_scan(4, 5, Field::Ts(4), Field::Ts(5)),
            InsertScan::InsertAfter
        );
        // Equal resolved begins, but a begin field is not a timestamp.
        assert_eq!(
            insert_scan(5, 5, Field::Tx(2), Field::Ts(5)),
            InsertScan::InsertAfter
        );
        assert_eq!(
            insert_scan(5, 5, Field::Ts(5), Field::Tx(2)),
            InsertScan::InsertAfter
        );
        assert_eq!(
            insert_scan(0, 0, Field::Unset, Field::Unset),
            InsertScan::InsertAfter
        );
    }

    #[test]
    fn gc_keeps() {
        use Field::{Ts, Tx, Unset};
        // Rule 1: aborted garbage goes, a B-tree tombstone stays.
        assert!(!gc_keep(10, 5, false, Unset, Unset, false, false, false));
        assert!(gc_keep(10, 5, false, Ts(3), Unset, false, false, false));
        assert!(gc_keep(10, 5, false, Unset, Ts(20), false, false, false));
        // An end field above the low-water mark or not yet committed stays.
        assert!(gc_keep(10, 5, true, Ts(3), Ts(11), false, true, true));
        assert!(gc_keep(10, 5, true, Ts(3), Tx(4), false, true, true));
        // Rule 2, passive: removed only when materialized for readers.
        assert!(!gc_keep(10, 5, true, Ts(3), Ts(10), false, true, true));
        assert!(gc_keep(10, 5, true, Ts(3), Ts(10), false, false, true));
        // Rule 2, truncate: removed once the delete is checkpointed.
        assert!(!gc_keep(10, 8, false, Ts(3), Ts(8), true, false, false));
        // Not checkpointed, in the B-tree by begin or btree_resident: kept.
        assert!(gc_keep(10, 5, false, Ts(3), Ts(8), false, false, true));
        assert!(gc_keep(10, 5, false, Ts(7), Ts(8), true, false, true));
        assert!(gc_keep(10, 5, false, Unset, Ts(8), true, false, true));
        // Not checkpointed, not in the B-tree: kept only with no current.
        assert!(!gc_keep(10, 5, false, Ts(7), Ts(8), false, false, true));
        assert!(gc_keep(10, 5, false, Ts(7), Ts(8), false, false, false));
        assert!(!gc_keep(10, 5, false, Tx(7), Ts(8), false, false, true));
    }

    #[test]
    fn gc_drops_last() {
        use Field::{Ts, Tx, Unset};
        let idle = u64::MAX;
        assert!(gc_drop_last(idle, 5, false, Ts(5), Unset, true));
        assert!(gc_drop_last(idle, 5, true, Ts(9), Unset, true));
        assert!(!gc_drop_last(idle, 5, false, Ts(9), Unset, true));
        assert!(!gc_drop_last(10, 5, true, Ts(5), Unset, true));
        assert!(!gc_drop_last(idle, 5, true, Ts(5), Unset, false));
        assert!(!gc_drop_last(idle, 5, true, Tx(5), Unset, true));
        assert!(!gc_drop_last(idle, 5, true, Unset, Ts(3), true));
        assert!(!gc_drop_last(idle, 5, true, Ts(2), Ts(3), true));
    }

    #[test]
    fn prune_keeps() {
        assert!(!prune_keep(false, false));
        assert!(prune_keep(true, false));
        assert!(prune_keep(false, true));
        assert!(prune_keep(true, true));
    }
}
