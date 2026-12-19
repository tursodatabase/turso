//! The data change notification hooks of a connection: the update hook, the
//! commit hook, the rollback hook and the pre-update hook of SQLite
//! (`sqlite3_update_hook`, `sqlite3_commit_hook`, `sqlite3_rollback_hook` and
//! `sqlite3_preupdate_hook`).
//!
//! A hook is called while the statement that caused the call is in progress.
//! A hook can read the database with the connection that called it, but it
//! cannot write to the database or begin, end or close a transaction. Such a
//! statement fails with [`crate::LimboError::StatementsInProgress`].

use crate::sync::atomic::{AtomicBool, AtomicU32, AtomicU8, Ordering};
use crate::sync::{Arc, RwLock};
use crate::Value;

/// The change to a row that the update hook reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowChange {
    /// A row was inserted (`SQLITE_INSERT`).
    Insert,
    /// A row was updated (`SQLITE_UPDATE`). The rowid is the rowid after the
    /// update.
    Update,
    /// A row was deleted (`SQLITE_DELETE`).
    Delete,
}

/// The update hook gets the change, the name of the database (`main`, `temp`
/// or the name of an attached database), the name of the table and the rowid
/// of the row.
pub type UpdateHook = Box<dyn Fn(RowChange, &str, &str, i64) + Send + Sync>;

/// The commit hook is called before a transaction commits. When it returns
/// true, the transaction rolls back and the statement fails with
/// [`crate::LimboError::CommitHookRollback`].
pub type CommitHook = Box<dyn Fn() -> bool + Send + Sync>;

/// The rollback hook is called after a transaction rolls back.
pub type RollbackHook = Box<dyn Fn() + Send + Sync>;

/// The pre-update hook is called before a row of a table is inserted, updated
/// or deleted, with the change.
pub type PreUpdateHook = Box<dyn Fn(&PreUpdate<'_>) + Send + Sync>;

/// A change of a row that the pre-update hook reports, before it is made.
pub struct PreUpdate<'a> {
    pub(crate) change: RowChange,
    pub(crate) database: &'a str,
    pub(crate) table: &'a str,
    pub(crate) old_rowid: i64,
    pub(crate) new_rowid: i64,
    pub(crate) depth: usize,
    pub(crate) column_count: usize,
    /// The columns of the row before the change, for UPDATE and DELETE. A
    /// virtual generated column has no value.
    pub(crate) old: Option<&'a [Option<Value>]>,
    /// The columns of the row after the change, for INSERT and UPDATE.
    pub(crate) new: Option<&'a [Option<Value>]>,
}

/// Why [PreUpdate::old_value] or [PreUpdate::new_value] has no value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreUpdateValueError {
    /// The change has no such row: an INSERT has no old row, and a DELETE has
    /// no new row (`SQLITE_MISUSE`).
    NoRow,
    /// The row has no such column, or the column is a virtual generated
    /// column (`SQLITE_RANGE`).
    NoColumn,
}

impl<'a> PreUpdate<'a> {
    pub fn change(&self) -> RowChange {
        self.change
    }

    /// The name of the database: `main`, `temp` or the name of an attached
    /// database.
    pub fn database(&self) -> &'a str {
        self.database
    }

    pub fn table(&self) -> &'a str {
        self.table
    }

    /// The rowid of the row before the change, or 0 for a table without
    /// rowid.
    pub fn old_rowid(&self) -> i64 {
        self.old_rowid
    }

    /// The rowid of the row after the change. It differs from
    /// [Self::old_rowid] only for an UPDATE that changes the rowid.
    pub fn new_rowid(&self) -> i64 {
        self.new_rowid
    }

    /// 0 for a change that the statement makes, 1 for a change of a trigger
    /// or foreign key action that the statement runs, and so on
    /// (`sqlite3_preupdate_depth`).
    pub fn depth(&self) -> usize {
        self.depth
    }

    /// The number of columns of the table (`sqlite3_preupdate_count`).
    pub fn column_count(&self) -> usize {
        self.column_count
    }

    /// The value of column `column` before the change
    /// (`sqlite3_preupdate_old`).
    pub fn old_value(&self, column: usize) -> Result<&'a Value, PreUpdateValueError> {
        Self::value(self.old, column)
    }

    /// The value of column `column` after the change
    /// (`sqlite3_preupdate_new`).
    pub fn new_value(&self, column: usize) -> Result<&'a Value, PreUpdateValueError> {
        Self::value(self.new, column)
    }

    fn value(
        row: Option<&'a [Option<Value>]>,
        column: usize,
    ) -> Result<&'a Value, PreUpdateValueError> {
        let row = row.ok_or(PreUpdateValueError::NoRow)?;
        row.get(column)
            .and_then(Option::as_ref)
            .ok_or(PreUpdateValueError::NoColumn)
    }
}

type SharedUpdateHook = Arc<dyn Fn(RowChange, &str, &str, i64) + Send + Sync>;
type SharedCommitHook = Arc<dyn Fn() -> bool + Send + Sync>;
type SharedRollbackHook = Arc<dyn Fn() + Send + Sync>;
type SharedPreUpdateHook = Arc<dyn Fn(&PreUpdate<'_>) + Send + Sync>;

const UPDATE_HOOK: u8 = 1;
const COMMIT_HOOK: u8 = 1 << 1;
const ROLLBACK_HOOK: u8 = 1 << 2;
const PREUPDATE_HOOK: u8 = 1 << 3;

/// The hooks of one connection.
///
/// The hooks are kept as `Arc`s and a call clones the `Arc` before it calls
/// the hook, so no lock is held during the call. A hook can thus set or
/// remove a hook of its connection.
#[derive(Default)]
pub(crate) struct DataChangeHooks {
    /// One bit for each hook that is set. The code that writes a row tests
    /// only this atomic when no hook is set.
    set: AtomicU8,
    update: RwLock<Option<SharedUpdateHook>>,
    commit: RwLock<Option<SharedCommitHook>>,
    rollback: RwLock<Option<SharedRollbackHook>>,
    preupdate: RwLock<Option<SharedPreUpdateHook>>,
    /// The number of hook calls that run now.
    running: AtomicU32,
    /// A rollback happened and the rollback hook was not called for it yet.
    /// The statement that rolled back calls the hook when it has finished
    /// its own clean-up, so that a query of the hook runs as the only active
    /// statement (see `Connection::call_pending_rollback_hook`).
    rollback_pending: AtomicBool,
}

impl DataChangeHooks {
    pub(crate) fn set_update_hook(&self, hook: Option<UpdateHook>) {
        let mut slot = self.update.write();
        *slot = hook.map(SharedUpdateHook::from);
        self.mark(UPDATE_HOOK, slot.is_some());
    }

    pub(crate) fn set_commit_hook(&self, hook: Option<CommitHook>) {
        let mut slot = self.commit.write();
        *slot = hook.map(SharedCommitHook::from);
        self.mark(COMMIT_HOOK, slot.is_some());
    }

    pub(crate) fn set_rollback_hook(&self, hook: Option<RollbackHook>) {
        let mut slot = self.rollback.write();
        *slot = hook.map(SharedRollbackHook::from);
        self.mark(ROLLBACK_HOOK, slot.is_some());
    }

    pub(crate) fn set_preupdate_hook(&self, hook: Option<PreUpdateHook>) {
        let mut slot = self.preupdate.write();
        *slot = hook.map(SharedPreUpdateHook::from);
        self.mark(PREUPDATE_HOOK, slot.is_some());
    }

    /// Sets or clears the bit of a hook. The caller holds the write lock of
    /// the hook, so the bit and the slot change together.
    fn mark(&self, bit: u8, is_set: bool) {
        if is_set {
            self.set.fetch_or(bit, Ordering::Release);
        } else {
            self.set.fetch_and(!bit, Ordering::Release);
        }
    }

    #[inline(always)]
    pub(crate) fn has_update_hook(&self) -> bool {
        self.set.load(Ordering::Relaxed) & UPDATE_HOOK != 0
    }

    #[inline(always)]
    pub(crate) fn has_commit_hook(&self) -> bool {
        self.set.load(Ordering::Relaxed) & COMMIT_HOOK != 0
    }

    #[inline(always)]
    pub(crate) fn has_rollback_hook(&self) -> bool {
        self.set.load(Ordering::Relaxed) & ROLLBACK_HOOK != 0
    }

    #[inline(always)]
    pub(crate) fn has_preupdate_hook(&self) -> bool {
        self.set.load(Ordering::Relaxed) & PREUPDATE_HOOK != 0
    }

    /// Whether a hook call runs now.
    pub(crate) fn is_running(&self) -> bool {
        self.running.load(Ordering::Acquire) > 0
    }

    pub(crate) fn call_update_hook(
        &self,
        change: RowChange,
        database: &str,
        table: &str,
        rowid: i64,
    ) {
        let Some(hook) = self.update.read().clone() else {
            return;
        };
        let _running = RunningHook::enter(&self.running);
        hook(change, database, table, rowid);
    }

    pub(crate) fn call_preupdate_hook(&self, change: &PreUpdate<'_>) {
        let Some(hook) = self.preupdate.read().clone() else {
            return;
        };
        let _running = RunningHook::enter(&self.running);
        hook(change);
    }

    /// Calls the commit hook. Returns true when the hook asks to roll back
    /// the transaction.
    pub(crate) fn call_commit_hook(&self) -> bool {
        let Some(hook) = self.commit.read().clone() else {
            return false;
        };
        let _running = RunningHook::enter(&self.running);
        hook()
    }

    /// Records a rollback that the rollback hook must be told about.
    pub(crate) fn note_rollback(&self) {
        self.rollback_pending.store(true, Ordering::Release);
    }

    /// Calls the rollback hook if a rollback was recorded and not reported.
    pub(crate) fn call_pending_rollback_hook(&self) {
        if !self.rollback_pending.load(Ordering::Acquire)
            || !self.rollback_pending.swap(false, Ordering::AcqRel)
        {
            return;
        }
        self.call_rollback_hook();
    }

    fn call_rollback_hook(&self) {
        let Some(hook) = self.rollback.read().clone() else {
            return;
        };
        let _running = RunningHook::enter(&self.running);
        hook();
    }
}

/// Counts a hook call in `DataChangeHooks::running` while it lives. The
/// count goes down also when the hook panics.
struct RunningHook<'a>(&'a AtomicU32);

impl<'a> RunningHook<'a> {
    fn enter(running: &'a AtomicU32) -> Self {
        running.fetch_add(1, Ordering::AcqRel);
        Self(running)
    }
}

impl Drop for RunningHook<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn a_hook_sets_its_bit_and_clearing_it_clears_the_bit() {
        let hooks = DataChangeHooks::default();
        assert!(!hooks.has_update_hook());
        hooks.set_update_hook(Some(Box::new(|_, _, _, _| {})));
        assert!(hooks.has_update_hook());
        assert!(!hooks.has_commit_hook());
        assert!(!hooks.has_rollback_hook());
        hooks.set_update_hook(None);
        assert!(!hooks.has_update_hook());
    }

    #[test]
    fn a_hook_can_remove_itself_while_it_runs() {
        let hooks = Arc::new(DataChangeHooks::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let inner_hooks = hooks.clone();
        let inner_calls = calls.clone();
        hooks.set_update_hook(Some(Box::new(move |_, _, _, _| {
            inner_calls.fetch_add(1, Ordering::SeqCst);
            inner_hooks.set_update_hook(None);
        })));
        hooks.call_update_hook(RowChange::Insert, "main", "t", 1);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(!hooks.has_update_hook());
        hooks.call_update_hook(RowChange::Insert, "main", "t", 2);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_hook_can_replace_itself_while_it_runs() {
        let hooks = Arc::new(DataChangeHooks::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let inner_hooks = hooks.clone();
        let inner_calls = calls.clone();
        hooks.set_commit_hook(Some(Box::new(move || {
            inner_calls.fetch_add(1, Ordering::SeqCst);
            assert!(inner_hooks.is_running());
            inner_hooks.set_commit_hook(None);
            false
        })));
        assert!(!hooks.call_commit_hook());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(!hooks.is_running());
        assert!(!hooks.has_commit_hook());
        assert!(!hooks.call_commit_hook());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_noted_rollback_is_reported_once() {
        let hooks = DataChangeHooks::default();
        let calls = Arc::new(AtomicUsize::new(0));
        let hook_calls = calls.clone();
        hooks.set_rollback_hook(Some(Box::new(move || {
            hook_calls.fetch_add(1, Ordering::SeqCst);
        })));
        hooks.call_pending_rollback_hook();
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        hooks.note_rollback();
        hooks.call_pending_rollback_hook();
        hooks.call_pending_rollback_hook();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
