//! The b-tree cursors that are open on one pager, and the allocations that
//! closed cursors leave for later cursors on the pager.

use crate::storage::btree::{BTreeCursor, CursorTrait};
use crate::storage::sqlite3_ondisk::PageSize;
use crate::sync::Mutex;
use crate::types::RecordBuf;
use crate::util::IOExt;
use crate::IO;

/// The b-tree cursors that are open on one pager, by root page, and the
/// allocations that closed cursors leave for later cursors on the pager.
pub(crate) struct CursorRegistry {
    /// Live BTreeCursors on this pager, bucketed by btree root page.
    /// Counterpart of SQLite's BtShared.pCursor list; bucketing per root
    /// supplies the BTCF_Multiple fast path (btree.c:9348). A root usually
    /// has one cursor at a time, so a bucket keeps one cursor inline and needs
    /// no allocation for it.
    cursors: Mutex<rustc_hash::FxHashMap<i64, smallvec::SmallVec<[RegisteredCursor; 1]>>>,
    /// Record buffers retired by closed cursors, kept for the next cursor so
    /// each statement execution does not allocate and free a page-sized
    /// buffer per cursor.
    record_pool: Mutex<Vec<RecordBuf>>,
    /// Heap allocations of closed b-tree cursors, kept for the next cursor so
    /// each statement execution does not allocate and free one per cursor.
    /// The boxes are the point: each one is a cursor-sized allocation.
    #[allow(clippy::vec_box)]
    cursor_allocations: Mutex<Vec<Box<std::mem::MaybeUninit<BTreeCursor>>>>,
}

impl CursorRegistry {
    pub(crate) fn new() -> Self {
        Self {
            cursors: Mutex::new(rustc_hash::FxHashMap::default()),
            record_pool: Mutex::new(Vec::new()),
            cursor_allocations: Mutex::new(Vec::new()),
        }
    }

    /// An allocation retired by an earlier b-tree cursor on this pager, if any.
    pub(crate) fn take_cursor_allocation(&self) -> Option<Box<std::mem::MaybeUninit<BTreeCursor>>> {
        self.cursor_allocations.lock().pop()
    }

    /// Keep the allocation of a closed b-tree cursor for the next cursor on
    /// this pager. Extra allocations beyond the pool size are freed.
    pub(crate) fn recycle_cursor_allocation(
        &self,
        allocation: Box<std::mem::MaybeUninit<BTreeCursor>>,
    ) {
        let mut pool = self.cursor_allocations.lock();
        if pool.len() < CURSOR_POOL_SIZE {
            pool.push(allocation);
        }
    }

    /// A record buffer retired by an earlier cursor on this pager, if any.
    pub(crate) fn take_record_buf(&self) -> Option<RecordBuf> {
        self.record_pool.lock().pop()
    }

    /// Capacities of the record buffers that later cursors on this pager can
    /// reuse.
    #[cfg(feature = "test_helper")]
    pub(crate) fn record_pool_capacities(&self) -> Vec<usize> {
        self.record_pool
            .lock()
            .iter()
            .map(|buf| buf.capacity())
            .collect()
    }

    /// Keep a retired record buffer for the next cursor on this pager. Extra
    /// buffers beyond the pool size or larger than the largest page are freed.
    pub(crate) fn recycle_record_buf(&self, buf: RecordBuf) {
        if buf.capacity() > PageSize::MAX as usize {
            return;
        }
        let mut pool = self.record_pool.lock();
        if pool.len() < RECORD_POOL_SIZE {
            pool.push(buf);
        }
    }

    /// Add a cursor to the registry. Called from Cursor::new_btree once the
    /// cursor lives in its final heap location; BTreeCursor::drop unregisters.
    pub(crate) fn register(&self, cursor: &dyn CursorTrait) {
        let root = cursor.root_page();
        let mut registry = self.cursors.lock();
        let bucket = registry.entry(root).or_default();
        bucket.push(RegisteredCursor::for_cursor(cursor));
        // Set BTCF_Multiple on every cursor in the bucket. Idempotent for
        // existing peers; we don't bother branching on the 1→2 transition.
        if bucket.len() >= 2 {
            for &peer in bucket.iter() {
                // SAFETY: see RegisteredCursor's invariant.
                unsafe { peer.as_mut().set_has_peers_for_external_writes(true) };
            }
        }
    }

    pub(crate) fn unregister(&self, cursor: &dyn CursorTrait) {
        let target = RegisteredCursor::for_cursor(cursor);
        let root = cursor.root_page();
        let mut registry = self.cursors.lock();
        if let Some(bucket) = registry.get_mut(&root) {
            if let Some(idx) = bucket.iter().position(|c| *c == target) {
                bucket.swap_remove(idx);
            }
            // 2→1: clear BTCF_Multiple on the survivor.
            if bucket.len() == 1 {
                let surviving = bucket[0];
                // SAFETY: see RegisteredCursor's invariant.
                unsafe { surviving.as_mut().set_has_peers_for_external_writes(false) };
            }
            // An empty bucket stays in the map with its capacity: the next
            // cursor on this root reuses it instead of inserting a new map
            // entry and growing a new Vec. Roots are few and bounded by the
            // schema of the pager, so the map does not grow without limit.
        }
    }

    /// Snapshot all peers of `except` on the same btree root. Snapshotting
    /// under the lock lets the caller iterate (and yield IO) without
    /// blocking concurrent cursor open/close on the registry.
    pub(crate) fn snapshot_peers(
        &self,
        except: &dyn CursorTrait,
    ) -> smallvec::SmallVec<[RegisteredCursor; 4]> {
        let except_handle = RegisteredCursor::for_cursor(except);
        let except_root = except.root_page();
        let registry = self.cursors.lock();
        let Some(bucket) = registry.get(&except_root) else {
            return smallvec::SmallVec::new();
        };
        if bucket.len() <= 1 {
            return smallvec::SmallVec::new();
        }
        bucket
            .iter()
            .copied()
            .filter(|c| *c != except_handle)
            .collect()
    }

    /// Save the position of every cursor, then drop its page stack. Called
    /// before the pages in the cache change under the cursors: a rollback, or
    /// a clear of the page cache. The next step of a cursor seeks to its saved
    /// position, so a scan that is open on the connection continues from its
    /// row. Like saveAllCursors in sqlite3BtreeRollback (btree.c:4485) and in
    /// sqlite3BtreeSavepoint (btree.c:4580).
    pub(crate) fn save_all_positions(&self, io: &dyn IO) {
        let snapshot: smallvec::SmallVec<[RegisteredCursor; 8]> = {
            let registry = self.cursors.lock();
            registry.values().flat_map(|b| b.iter().copied()).collect()
        };
        for peer in snapshot {
            // SAFETY: see RegisteredCursor's invariant.
            let cursor = unsafe { peer.as_mut() };
            // The callers are not resumable, so wait here for the overflow
            // pages of an index key. A cursor whose position cannot be saved,
            // or whose save fails, keeps no position: its next step finds no
            // row, as it did before positions were saved here.
            let _ = io.block(|| cursor.try_save_position_for_external_balance());
            // A saved position is a key, so the cursor does not need its
            // pages. They must not stay pinned or be read after this point.
            cursor.invalidate_btree_cache();
        }
    }

    /// Invalidate the page stacks of every peer on `except`'s btree. Used
    /// by clear_btree / btree_destroy where every page is freed; saving
    /// positions would just stash keys that no longer exist.
    pub(crate) fn invalidate_peers(&self, except: &dyn CursorTrait) {
        let peers = self.snapshot_peers(except);
        for peer in peers {
            // SAFETY: see RegisteredCursor's invariant.
            unsafe { peer.as_mut().invalidate_btree_cache() };
        }
    }
}

/// Retired record buffers kept per pager. Each holds a page-sized allocation.
const RECORD_POOL_SIZE: usize = 8;

/// Retired cursor allocations kept per pager.
const CURSOR_POOL_SIZE: usize = 8;

/// Raw fat pointer to a registered cursor.
///
/// # Safety
/// Dereferencing requires that no other reference to the referent cursor
/// is live at the same time. The registry Mutex serializes registry
/// mutation but not access to the cursors themselves; that exclusion comes
/// from the execution model — a Connection runs one statement at a time,
/// and a statement's cursors are touched only by its executor thread.
///
/// Identity compares the data half of the pointer only: codegen may emit
/// multiple vtable pointers for the same trait/type pair across
/// translation units, so vtable comparison can spuriously fail.
#[derive(Clone, Copy)]
pub(crate) struct RegisteredCursor(std::ptr::NonNull<dyn CursorTrait>);

impl RegisteredCursor {
    pub(crate) fn for_cursor(cursor: &dyn CursorTrait) -> Self {
        Self(std::ptr::NonNull::from(cursor))
    }

    /// # Safety
    /// See the type-level doc.
    #[allow(clippy::mut_from_ref)]
    pub(crate) unsafe fn as_mut(&self) -> &mut dyn CursorTrait {
        unsafe { self.0.as_ptr().as_mut().unwrap() }
    }
}

impl PartialEq for RegisteredCursor {
    fn eq(&self, other: &Self) -> bool {
        self.0.as_ptr() as *const () == other.0.as_ptr() as *const ()
    }
}

impl Eq for RegisteredCursor {}

unsafe impl Send for RegisteredCursor {}
unsafe impl Sync for RegisteredCursor {}
