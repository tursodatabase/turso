//! The data change notification hooks of a connection: the update hook of
//! SQLite (`sqlite3_update_hook`).

use crate::sync::atomic::{AtomicU8, Ordering};
use crate::sync::{Arc, RwLock};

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

type SharedUpdateHook = Arc<dyn Fn(RowChange, &str, &str, i64) + Send + Sync>;

const UPDATE_HOOK: u8 = 1;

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
}

impl DataChangeHooks {
    pub(crate) fn set_update_hook(&self, hook: Option<UpdateHook>) {
        let mut slot = self.update.write();
        *slot = hook.map(SharedUpdateHook::from);
        self.mark(UPDATE_HOOK, slot.is_some());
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
        hook(change, database, table, rowid);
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
}
