use std::collections::BTreeMap;
use std::ops::{Bound, Deref, RangeBounds};
use std::sync::OnceLock;

#[cfg(not(nightly))]
use allocator_api2::vec::Vec as AllocVec;
#[cfg(nightly)]
use std::vec::Vec as AllocVec;
use arc_swap::{ArcSwap, ArcSwapOption};
use parking_lot::{
    MappedRwLockReadGuard, MappedRwLockWriteGuard, RwLock, RwLockReadGuard, RwLockWriteGuard,
};
use smallvec::SmallVec;

use crate::alloc::{ConcurrentAllocator, TryReserveError, TursoAllocator, TursoVecInExt};
use crate::mvcc::database::{
    MVTableId, RowID, RowKey, RowVersion, RowVersionAllocator, RowVersionChain, RowidAllocator,
};
use crate::sync::atomic::{AtomicUsize, Ordering};
use crate::sync::Arc;
use crate::translate::plan::IterationDirection;

/// Maximum number of distinct rowids held in a single leaf before splitting.
pub(crate) const ROW_LEAF_MAX_KEYS: usize = 128;
const ROW_LEAF_SPLIT_AT: usize = 64;

/// Contiguous leaf of sorted `i64` rowids and their inline version chains.
///
/// Lock ordering: never acquire `TableRowMap::dir` while holding `RowLeaf::inner`
/// except during a split. Lookups always drop `dir.read()` before locking
/// `leaf.inner`, so `leaf.inner -> dir` is a strict total lock order.
#[derive(Debug)]
pub(crate) struct RowLeaf<A: RowVersionAllocator = TursoAllocator> {
    /// Immutable inclusive lower bound of keys routed to this leaf (`i64::MIN` for leftmost).
    pub(crate) low_key: i64,
    inner: RwLock<RowLeafInner<A>>,
}

#[derive(Debug)]
pub(crate) struct RowLeafInner<A: RowVersionAllocator = TursoAllocator> {
    /// Exclusive upper bound (`None` means +infinity, i.e., the rightmost leaf).
    high_key: Option<i64>,
    /// Set when the parent table is cleared so cached leaf handles retry.
    cleared: bool,
    /// Sorted distinct rowids stored in this leaf.
    keys: AllocVec<i64, A>,
    /// Parallel version chains, always same length as `keys`.
    chains: AllocVec<RowVersionChain<A>, A>,
}

impl<A: ConcurrentAllocator> RowLeaf<A> {
    fn new_in(low_key: i64, high_key: Option<i64>, alloc: A) -> Self {
        Self {
            low_key,
            inner: RwLock::new(RowLeafInner {
                high_key,
                cleared: false,
                keys: AllocVec::new_in(alloc.clone()),
                chains: AllocVec::new_in(alloc),
            }),
        }
    }

    #[inline(always)]
    pub(crate) fn read_inner(&self) -> RwLockReadGuard<'_, RowLeafInner<A>> {
        self.inner.read()
    }

    #[inline(always)]
    pub(crate) fn write_inner(&self) -> RwLockWriteGuard<'_, RowLeafInner<A>> {
        self.inner.write()
    }

    #[inline(always)]
    pub(crate) fn covers(&self, inner: &RowLeafInner<A>, rowid: i64) -> bool {
        !inner.cleared && rowid >= self.low_key && inner.high_key.is_none_or(|hk| rowid < hk)
    }
}

impl<A: ConcurrentAllocator> RowLeafInner<A> {
    #[inline(always)]
    pub(crate) fn find_chain(&self, rowid: i64) -> Option<&RowVersionChain<A>> {
        let idx = self.keys.binary_search(&rowid).ok()?;
        Some(&self.chains[idx])
    }

    #[inline(always)]
    pub(crate) fn find_chain_hinted(
        &self,
        rowid: i64,
        pos_hint: &mut usize,
    ) -> Option<&RowVersionChain<A>> {
        let idx = if self.keys.get(*pos_hint) == Some(&rowid) {
            *pos_hint
        } else {
            self.keys.binary_search(&rowid).ok()?
        };
        *pos_hint = idx + 1;
        Some(&self.chains[idx])
    }

    #[inline(always)]
    pub(crate) fn find_chain_mut(&mut self, rowid: i64) -> Option<&mut RowVersionChain<A>> {
        let idx = self.keys.binary_search(&rowid).ok()?;
        Some(&mut self.chains[idx])
    }

    #[inline(always)]
    pub(crate) fn find_chain_mut_hinted(
        &mut self,
        rowid: i64,
        pos_hint: &mut usize,
    ) -> Option<&mut RowVersionChain<A>> {
        let idx = if self.keys.get(*pos_hint) == Some(&rowid) {
            *pos_hint
        } else {
            self.keys.binary_search(&rowid).ok()?
        };
        *pos_hint = idx + 1;
        Some(&mut self.chains[idx])
    }

    #[cfg(test)]
    #[inline(always)]
    pub(crate) fn remove_if_empty(&mut self, rowid: i64) -> bool {
        let Ok(idx) = self.keys.binary_search(&rowid) else {
            return false;
        };
        if !self.chains[idx].is_empty() {
            return false;
        }
        self.keys.remove(idx);
        self.chains.remove(idx);
        true
    }
}

/// Snapshot of a row leaf's keys for range iteration, plus the next boundary key.
type RowLeafKeySnapshot<A> = (
    Arc<RowLeaf<A>>,
    SmallVec<[i64; ROW_LEAF_MAX_KEYS]>,
    Option<i64>,
);

/// Per-table concurrent leaf-chunked B-tree keyed by `i64` rowid.
#[derive(Debug)]
pub(crate) struct TableRowMap<A: ConcurrentAllocator = TursoAllocator> {
    pub(crate) table_id: MVTableId,
    alloc: A,
    /// Directory mapping each leaf's immutable `low_key` to its `Arc<RowLeaf>`.
    /// Always contains at least the `i64::MIN` leaf.
    dir: RwLock<BTreeMap<i64, Arc<RowLeaf<A>>>>,
    /// Lock-free pointer to the rightmost leaf (`high_key == None`) for O(1) sequential appends.
    tail: ArcSwap<RowLeaf<A>>,
    /// Lazily cached per-table rowid allocator for lock-free updates on insert.
    rowid_allocator: OnceLock<Arc<RowidAllocator>>,
    /// Number of row slots in this table.
    len: AtomicUsize,
    /// Shared total row slot count across the entire `TableRowStore`.
    store_len: Arc<AtomicUsize>,
}

impl<A: ConcurrentAllocator> TableRowMap<A> {
    fn new_in(table_id: MVTableId, alloc: A, store_len: Arc<AtomicUsize>) -> Self {
        let initial_leaf = Arc::new(RowLeaf::new_in(i64::MIN, None, alloc.clone()));
        let mut dir = BTreeMap::new();
        dir.insert(i64::MIN, initial_leaf.clone());
        Self {
            table_id,
            alloc,
            dir: RwLock::new(dir),
            tail: ArcSwap::new(initial_leaf),
            rowid_allocator: OnceLock::new(),
            len: AtomicUsize::new(0),
            store_len,
        }
    }

    #[inline(always)]
    pub(crate) fn rowid_allocator_or_init(
        &self,
        init: impl FnOnce() -> Arc<RowidAllocator>,
    ) -> &RowidAllocator {
        self.rowid_allocator.get_or_init(init)
    }

    #[inline(always)]
    fn locate_leaf_from_dir(&self, rowid: i64) -> Arc<RowLeaf<A>> {
        let dir = self.dir.read();
        dir.range(..=rowid)
            .next_back()
            .expect("table directory always covers i64::MIN")
            .1
            .clone()
    }

    #[inline(always)]
    fn dec_len(&self) {
        self.len.fetch_sub(1, Ordering::Relaxed);
        self.store_len.fetch_sub(1, Ordering::Relaxed);
    }

    #[inline(always)]
    fn inc_len(&self) {
        self.len.fetch_add(1, Ordering::Relaxed);
        self.store_len.fetch_add(1, Ordering::Relaxed);
    }

    /// Reads the version chain for `rowid` under a shared leaf lock without allocating.
    #[inline]
    pub(crate) fn with_row_read<R>(
        &self,
        rowid: i64,
        f: impl FnOnce(&RowVersionChain<A>) -> R,
    ) -> Option<R> {
        let tail = self.tail.load();
        if rowid >= tail.low_key {
            let inner = tail.inner.read();
            if tail.covers(&inner, rowid) {
                if inner.keys.last().is_none_or(|&last| rowid > last) {
                    return None;
                }
                let idx = inner.keys.binary_search(&rowid).ok()?;
                return Some(f(&inner.chains[idx]));
            }
        }
        loop {
            let leaf = self.locate_leaf_from_dir(rowid);
            let inner = leaf.inner.read();
            if !leaf.covers(&inner, rowid) {
                continue;
            }
            let idx = inner.keys.binary_search(&rowid).ok()?;
            return Some(f(&inner.chains[idx]));
        }
    }

    /// Returns a `TableRowValue` for `rowid` if it exists and `pred` returns true under
    /// the leaf read lock. Avoids cloning `Arc`s on misses or invisible rows.
    #[inline]
    pub(crate) fn find_value_if(
        self: &Arc<Self>,
        rowid: i64,
        pred: impl FnOnce(&RowVersionChain<A>) -> bool,
    ) -> Option<TableRowValue<A>> {
        let tail = self.tail.load();
        if rowid >= tail.low_key {
            let inner = tail.inner.read();
            if tail.covers(&inner, rowid) {
                if inner.keys.last().is_none_or(|&last| rowid > last) {
                    return None;
                }
                let idx = inner.keys.binary_search(&rowid).ok()?;
                if pred(&inner.chains[idx]) {
                    return Some(TableRowValue {
                        table: self.clone(),
                        leaf: Arc::clone(&tail),
                        rowid,
                    });
                }
                return None;
            }
        }
        loop {
            let leaf = self.locate_leaf_from_dir(rowid);
            let inner = leaf.inner.read();
            if !leaf.covers(&inner, rowid) {
                continue;
            }
            let idx = inner.keys.binary_search(&rowid).ok()?;
            if pred(&inner.chains[idx]) {
                drop(inner);
                return Some(TableRowValue {
                    table: self.clone(),
                    leaf,
                    rowid,
                });
            }
            return None;
        }
    }

    /// Mutates the version chain for `rowid` if it exists, returning `(result, leaf)`.
    #[inline]
    pub(crate) fn with_row_write_if_exists<R>(
        &self,
        rowid: i64,
        leaf_hint: Option<&Arc<RowLeaf<A>>>,
        f: impl FnOnce(&mut RowVersionChain<A>) -> R,
    ) -> Option<(R, Arc<RowLeaf<A>>)> {
        if let Some(hint) = leaf_hint {
            if rowid >= hint.low_key {
                let mut inner = hint.inner.write();
                if hint.covers(&inner, rowid) {
                    let idx = inner.keys.binary_search(&rowid).ok()?;
                    let out = f(&mut inner.chains[idx]);
                    return Some((out, hint.clone()));
                }
            }
        }
        let tail = self.tail.load();
        if rowid >= tail.low_key {
            let mut inner = tail.inner.write();
            if tail.covers(&inner, rowid) {
                let idx = inner.keys.binary_search(&rowid).ok()?;
                let out = f(&mut inner.chains[idx]);
                return Some((out, Arc::clone(&tail)));
            }
        }
        loop {
            let leaf = self.locate_leaf_from_dir(rowid);
            let mut inner = leaf.inner.write();
            if !leaf.covers(&inner, rowid) {
                continue;
            }
            let idx = inner.keys.binary_search(&rowid).ok()?;
            let out = f(&mut inner.chains[idx]);
            drop(inner);
            return Some((out, leaf));
        }
    }

    /// Mutates or creates the version chain for `rowid`, splitting the leaf when full.
    /// If `f` returns an `Err` for a newly created slot, the empty slot is rolled back.
    #[inline]
    pub(crate) fn with_row_write_or_insert<R, E>(
        &self,
        rowid: i64,
        leaf_hint: Option<&Arc<RowLeaf<A>>>,
        f: impl FnMut(&mut RowVersionChain<A>, bool) -> Result<R, E>,
    ) -> Result<(R, Arc<RowLeaf<A>>), E>
    where
        E: From<TryReserveError>,
    {
        let mut owned_leaf = None;
        let out = self.with_row_write_or_insert_with(rowid, leaf_hint, f, |_, leaf| {
            owned_leaf = Some(leaf.clone())
        })?;
        Ok((out, owned_leaf.expect("on_leaf called on success")))
    }

    /// Like [`Self::with_row_write_or_insert`], but invokes `on_leaf` with references to the
    /// result and target leaf after unlocking it. Avoids cloning `Arc<RowLeaf>` on fast-path hits.
    #[inline]
    pub(crate) fn with_row_write_or_insert_with<R, E>(
        &self,
        rowid: i64,
        leaf_hint: Option<&Arc<RowLeaf<A>>>,
        mut f: impl FnMut(&mut RowVersionChain<A>, bool) -> Result<R, E>,
        on_leaf: impl FnOnce(&R, &Arc<RowLeaf<A>>),
    ) -> Result<R, E>
    where
        E: From<TryReserveError>,
    {
        // Fast path 1: borrow caller's cached leaf without cloning the Arc.
        if let Some(hint) = leaf_hint {
            if rowid >= hint.low_key {
                if let Some(out) = self.try_write_in_borrowed_leaf(hint, rowid, &mut f)? {
                    on_leaf(&out, hint);
                    return Ok(out);
                }
            }
        }

        // Fast path 2: borrow the lock-free tail leaf without cloning the Arc.
        let mut candidate: Option<Arc<RowLeaf<A>>> = None;
        {
            let tail = self.tail.load();
            if rowid >= tail.low_key {
                if let Some(out) = self.try_write_in_borrowed_leaf(&tail, rowid, &mut f)? {
                    on_leaf(&out, &tail);
                    return Ok(out);
                }
                candidate = Some(Arc::clone(&tail));
            }
        }

        loop {
            let leaf = match candidate.take() {
                Some(l) => l,
                None => self.locate_leaf_from_dir(rowid),
            };
            let mut inner = leaf.inner.write();
            if !leaf.covers(&inner, rowid) {
                continue;
            }

            // Fast path: sequential append strictly greater than the last key in this leaf.
            let is_append = inner.keys.last().is_none_or(|&last| rowid > last);
            if is_append {
                if inner.keys.len() >= ROW_LEAF_MAX_KEYS {
                    let right = if inner.high_key.is_none() {
                        // Right-edge append split: keep all existing keys in the left leaf
                        // so in-flight write-set leaf hints remain valid and fill stays 100%.
                        self.split_leaf_at_right_edge(&mut inner, rowid)
                    } else {
                        self.split_leaf(&mut inner)?
                    };
                    drop(inner);
                    candidate = Some(right);
                    continue;
                }
                reserve_leaf_one(&mut inner)?;
                let empty_chain = <RowVersionChain<A> as TursoVecInExt<RowVersion, A>>::new_in(
                    self.alloc.clone(),
                );
                inner.keys.push(rowid);
                inner.chains.push(empty_chain);
                let idx = inner.chains.len() - 1;
                match f(&mut inner.chains[idx], true) {
                    Ok(out) => {
                        self.inc_len();
                        drop(inner);
                        on_leaf(&out, &leaf);
                        return Ok(out);
                    }
                    Err(err) => {
                        inner.keys.pop();
                        inner.chains.pop();
                        return Err(err);
                    }
                }
            }

            match inner.keys.binary_search(&rowid) {
                Ok(idx) => {
                    let out = f(&mut inner.chains[idx], false)?;
                    drop(inner);
                    on_leaf(&out, &leaf);
                    return Ok(out);
                }
                Err(pos) => {
                    if inner.keys.len() >= ROW_LEAF_MAX_KEYS {
                        let right = self.split_leaf(&mut inner)?;
                        let split_key = right.low_key;
                        drop(inner);
                        candidate = if rowid >= split_key {
                            Some(right)
                        } else {
                            Some(leaf)
                        };
                        continue;
                    }
                    reserve_leaf_one(&mut inner)?;
                    let empty_chain = <RowVersionChain<A> as TursoVecInExt<RowVersion, A>>::new_in(
                        self.alloc.clone(),
                    );
                    inner.keys.insert(pos, rowid);
                    inner.chains.insert(pos, empty_chain);
                    match f(&mut inner.chains[pos], true) {
                        Ok(out) => {
                            self.inc_len();
                            drop(inner);
                            on_leaf(&out, &leaf);
                            return Ok(out);
                        }
                        Err(err) => {
                            inner.keys.remove(pos);
                            inner.chains.remove(pos);
                            return Err(err);
                        }
                    }
                }
            }
        }
    }

    /// Attempts to update or insert `rowid` inside a borrowed leaf when it covers `rowid`
    /// and has space without splitting. Returns `Ok(None)` if the caller must fall back to
    /// the split or directory lookup path.
    #[inline(always)]
    fn try_write_in_borrowed_leaf<R, E>(
        &self,
        leaf: &RowLeaf<A>,
        rowid: i64,
        f: &mut impl FnMut(&mut RowVersionChain<A>, bool) -> Result<R, E>,
    ) -> Result<Option<R>, E>
    where
        E: From<TryReserveError>,
    {
        let mut inner = leaf.inner.write();
        if !leaf.covers(&inner, rowid) {
            return Ok(None);
        }
        let is_append = inner.keys.last().is_none_or(|&last| rowid > last);
        if is_append {
            if inner.keys.len() >= ROW_LEAF_MAX_KEYS {
                return Ok(None);
            }
            reserve_leaf_one(&mut inner)?;
            let empty_chain =
                <RowVersionChain<A> as TursoVecInExt<RowVersion, A>>::new_in(self.alloc.clone());
            inner.keys.push(rowid);
            inner.chains.push(empty_chain);
            let idx = inner.chains.len() - 1;
            match f(&mut inner.chains[idx], true) {
                Ok(out) => {
                    self.inc_len();
                    return Ok(Some(out));
                }
                Err(err) => {
                    inner.keys.pop();
                    inner.chains.pop();
                    return Err(err);
                }
            }
        }
        match inner.keys.binary_search(&rowid) {
            Ok(idx) => Ok(Some(f(&mut inner.chains[idx], false)?)),
            Err(pos) => {
                if inner.keys.len() >= ROW_LEAF_MAX_KEYS {
                    return Ok(None);
                }
                reserve_leaf_one(&mut inner)?;
                let empty_chain = <RowVersionChain<A> as TursoVecInExt<RowVersion, A>>::new_in(
                    self.alloc.clone(),
                );
                inner.keys.insert(pos, rowid);
                inner.chains.insert(pos, empty_chain);
                match f(&mut inner.chains[pos], true) {
                    Ok(out) => {
                        self.inc_len();
                        Ok(Some(out))
                    }
                    Err(err) => {
                        inner.keys.remove(pos);
                        inner.chains.remove(pos);
                        Err(err)
                    }
                }
            }
        }
    }

    /// Mutates the version chain for `rowid` if it exists, and if `prune_if_empty` is true
    /// and the chain is empty after `f`, removes the key atomically under the same leaf lock.
    #[inline]
    pub(crate) fn with_row_write_and_prune<R>(
        &self,
        rowid: i64,
        leaf_hint: Option<&Arc<RowLeaf<A>>>,
        prune_if_empty: bool,
        f: impl FnOnce(&mut RowVersionChain<A>) -> R,
    ) -> Option<R> {
        if let Some(hint) = leaf_hint {
            if rowid >= hint.low_key {
                let mut inner = hint.inner.write();
                if hint.covers(&inner, rowid) {
                    let idx = inner.keys.binary_search(&rowid).ok()?;
                    let out = f(&mut inner.chains[idx]);
                    if prune_if_empty && inner.chains[idx].is_empty() {
                        inner.keys.remove(idx);
                        inner.chains.remove(idx);
                        self.dec_len();
                    }
                    return Some(out);
                }
            }
        }
        loop {
            let leaf = self.locate_leaf_from_dir(rowid);
            let mut inner = leaf.inner.write();
            if !leaf.covers(&inner, rowid) {
                continue;
            }
            let idx = inner.keys.binary_search(&rowid).ok()?;
            let out = f(&mut inner.chains[idx]);
            if prune_if_empty && inner.chains[idx].is_empty() {
                inner.keys.remove(idx);
                inner.chains.remove(idx);
                self.dec_len();
            }
            return Some(out);
        }
    }

    /// Unconditionally removes `rowid` from this table. Returns true if it existed.
    pub(crate) fn remove_key(&self, rowid: i64) -> bool {
        loop {
            let leaf = self.locate_leaf_from_dir(rowid);
            let mut inner = leaf.inner.write();
            if !leaf.covers(&inner, rowid) {
                continue;
            }
            let Ok(idx) = inner.keys.binary_search(&rowid) else {
                return false;
            };
            inner.keys.remove(idx);
            inner.chains.remove(idx);
            self.dec_len();
            return true;
        }
    }

    /// Right-edge append split: leaves all existing keys in `left` untouched and creates
    /// a new empty rightmost leaf starting at `split_key`.
    fn split_leaf_at_right_edge(
        &self,
        left: &mut RowLeafInner<A>,
        split_key: i64,
    ) -> Arc<RowLeaf<A>> {
        debug_assert!(left.high_key.is_none());
        left.high_key = Some(split_key);
        let right_leaf = Arc::new(RowLeaf::new_in(split_key, None, self.alloc.clone()));
        let mut dir = self.dir.write();
        dir.insert(split_key, right_leaf.clone());
        self.tail.store(right_leaf.clone());
        drop(dir);
        right_leaf
    }

    /// Splits a full leaf into left `[0..split_at)` and right `[split_at..len)` while
    /// holding the left leaf's write lock, publishing the new right leaf into `dir`.
    fn split_leaf(&self, left: &mut RowLeafInner<A>) -> Result<Arc<RowLeaf<A>>, TryReserveError> {
        let split_at = ROW_LEAF_SPLIT_AT.min(left.keys.len() / 2);
        let right_count = left.keys.len() - split_at;
        let mut right_keys = AllocVec::new_in(self.alloc.clone());
        let mut right_chains = AllocVec::new_in(self.alloc.clone());
        right_keys
            .try_reserve(right_count)
            .map_err(|_| TryReserveError)?;
        right_chains
            .try_reserve(right_count)
            .map_err(|_| TryReserveError)?;

        let split_key = left.keys[split_at];
        right_keys.extend(left.keys.drain(split_at..));
        right_chains.extend(left.chains.drain(split_at..));

        let old_high = left.high_key;
        left.high_key = Some(split_key);

        let right_leaf = Arc::new(RowLeaf {
            low_key: split_key,
            inner: RwLock::new(RowLeafInner {
                high_key: old_high,
                cleared: false,
                keys: right_keys,
                chains: right_chains,
            }),
        });

        let mut dir = self.dir.write();
        dir.insert(split_key, right_leaf.clone());
        if old_high.is_none() {
            self.tail.store(right_leaf.clone());
        }
        drop(dir);

        Ok(right_leaf)
    }

    pub(crate) fn get_entry(self: &Arc<Self>, rowid: i64) -> Option<TableRowEntry<A>> {
        let tail = self.tail.load();
        if rowid >= tail.low_key {
            let inner = tail.inner.read();
            if tail.covers(&inner, rowid) {
                inner.keys.binary_search(&rowid).ok()?;
                return Some(TableRowEntry {
                    key: RowID::new(self.table_id, RowKey::Int(rowid)),
                    value: TableRowValue {
                        table: self.clone(),
                        leaf: Arc::clone(&tail),
                        rowid,
                    },
                });
            }
        }
        loop {
            let leaf = self.locate_leaf_from_dir(rowid);
            let inner = leaf.inner.read();
            if !leaf.covers(&inner, rowid) {
                continue;
            }
            inner.keys.binary_search(&rowid).ok()?;
            drop(inner);
            return Some(TableRowEntry {
                key: RowID::new(self.table_id, RowKey::Int(rowid)),
                value: TableRowValue {
                    table: self.clone(),
                    leaf,
                    rowid,
                },
            });
        }
    }

    fn clear(&self) {
        let old_leaves: Vec<Arc<RowLeaf<A>>> = {
            let mut dir = self.dir.write();
            let leaves: Vec<_> = dir.values().cloned().collect();
            dir.clear();
            let initial = Arc::new(RowLeaf::new_in(i64::MIN, None, self.alloc.clone()));
            dir.insert(i64::MIN, initial.clone());
            self.tail.store(initial);
            leaves
        };
        for leaf in old_leaves {
            let mut inner = leaf.inner.write();
            inner.cleared = true;
            inner.keys.clear();
            inner.chains.clear();
        }
        let prev = self.len.swap(0, Ordering::Relaxed);
        self.store_len.fetch_sub(prev, Ordering::Relaxed);
    }

    /// Returns a snapshot of `(leaf, keys)` for the next leaf in `dir` matching `(start, end)`.
    fn load_leaf_keys_forward(
        &self,
        start: Bound<i64>,
        end: Bound<i64>,
    ) -> Option<RowLeafKeySnapshot<A>> {
        let mut search_from = match start {
            Bound::Included(k) => k,
            Bound::Excluded(k) => k.checked_add(1)?,
            Bound::Unbounded => i64::MIN,
        };
        loop {
            if !key_within_upper(search_from, end) {
                return None;
            }
            let leaf = self.locate_leaf_from_dir(search_from);
            let inner = leaf.inner.read();
            if !leaf.covers(&inner, search_from) {
                continue;
            }
            let high_key = inner.high_key;
            let start_idx = match inner.keys.binary_search(&search_from) {
                Ok(i) | Err(i) => i,
            };
            let mut keys: SmallVec<[i64; ROW_LEAF_MAX_KEYS]> = SmallVec::new();
            for &k in &inner.keys[start_idx..] {
                if !key_within_upper(k, end) {
                    break;
                }
                keys.push(k);
            }
            drop(inner);
            if !keys.is_empty() {
                return Some((leaf, keys, high_key));
            }
            match high_key {
                Some(next_low) => search_from = next_low,
                None => return None,
            }
        }
    }

    /// Returns a snapshot of `(leaf, keys)` in ascending order for the highest leaf <= `end`.
    fn load_leaf_keys_backward(
        &self,
        start: Bound<i64>,
        end: Bound<i64>,
    ) -> Option<RowLeafKeySnapshot<A>> {
        let mut search_at = match end {
            Bound::Included(k) => k,
            Bound::Excluded(k) => k.checked_sub(1)?,
            Bound::Unbounded => i64::MAX,
        };
        loop {
            if !key_within_lower(search_at, start) {
                return None;
            }
            let leaf = self.locate_leaf_from_dir(search_at);
            let inner = leaf.inner.read();
            if !leaf.covers(&inner, search_at) {
                continue;
            }
            let low_key = leaf.low_key;
            let end_idx = match inner.keys.binary_search(&search_at) {
                Ok(i) => i + 1,
                Err(i) => i,
            };
            let start_idx = match start {
                Bound::Included(k) => match inner.keys[..end_idx].binary_search(&k) {
                    Ok(i) | Err(i) => i,
                },
                Bound::Excluded(k) => match inner.keys[..end_idx].binary_search(&k) {
                    Ok(i) => i + 1,
                    Err(i) => i,
                },
                Bound::Unbounded => 0,
            };
            let mut keys: SmallVec<[i64; ROW_LEAF_MAX_KEYS]> = SmallVec::new();
            if start_idx < end_idx {
                keys.extend_from_slice(&inner.keys[start_idx..end_idx]);
            }
            drop(inner);
            if !keys.is_empty() {
                let prev_search = low_key.checked_sub(1);
                return Some((leaf, keys, prev_search));
            }
            match low_key.checked_sub(1) {
                Some(prev) => search_at = prev,
                None => return None,
            }
        }
    }
}

/// Multi-table row store replacing `SkipMap<RowID, RowVersions<A>>`.
#[derive(Debug)]
pub struct TableRowStore<A: ConcurrentAllocator = TursoAllocator> {
    tables: RwLock<BTreeMap<MVTableId, Arc<TableRowMap<A>>>>,
    last_table: ArcSwapOption<TableRowMap<A>>,
    total_len: Arc<AtomicUsize>,
    alloc: A,
}

impl<A: ConcurrentAllocator> TableRowStore<A> {
    pub fn new_in(alloc: A) -> Self {
        Self {
            tables: RwLock::new(BTreeMap::new()),
            last_table: ArcSwapOption::empty(),
            total_len: Arc::new(AtomicUsize::new(0)),
            alloc,
        }
    }

    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.total_len.load(Ordering::Acquire) == 0
    }

    #[inline(always)]
    pub fn len(&self) -> usize {
        self.total_len.load(Ordering::Acquire)
    }

    pub fn clear(&self) {
        let tables: Vec<Arc<TableRowMap<A>>> = {
            let mut map = self.tables.write();
            self.last_table.store(None);
            let vals = map.values().cloned().collect();
            map.clear();
            vals
        };
        for table in tables {
            table.clear();
        }
        self.total_len.store(0, Ordering::Release);
    }

    #[inline]
    pub(crate) fn get_table(&self, table_id: MVTableId) -> Option<Arc<TableRowMap<A>>> {
        let cached = self.last_table.load();
        if let Some(ref table) = *cached {
            if table.table_id == table_id {
                return Some(Arc::clone(table));
            }
        }
        let table = self.tables.read().get(&table_id).cloned()?;
        self.last_table.store(Some(table.clone()));
        Some(table)
    }

    #[inline]
    pub(crate) fn with_or_create_table<R>(
        &self,
        table_id: MVTableId,
        f: impl FnOnce(&TableRowMap<A>) -> R,
    ) -> R {
        let cached = self.last_table.load();
        if let Some(ref table) = *cached {
            if table.table_id == table_id {
                return f(table);
            }
        }
        let table = self.get_or_create_table_slow(table_id);
        f(&table)
    }

    #[inline]
    pub(crate) fn get_or_create_table(&self, table_id: MVTableId) -> Arc<TableRowMap<A>> {
        let cached = self.last_table.load();
        if let Some(ref table) = *cached {
            if table.table_id == table_id {
                return Arc::clone(table);
            }
        }
        self.get_or_create_table_slow(table_id)
    }

    #[cold]
    fn get_or_create_table_slow(&self, table_id: MVTableId) -> Arc<TableRowMap<A>> {
        if let Some(table) = self.tables.read().get(&table_id).cloned() {
            self.last_table.store(Some(table.clone()));
            return table;
        }
        let mut tables = self.tables.write();
        let table = tables
            .entry(table_id)
            .or_insert_with(|| {
                Arc::new(TableRowMap::new_in(
                    table_id,
                    self.alloc.clone(),
                    self.total_len.clone(),
                ))
            })
            .clone();
        drop(tables);
        self.last_table.store(Some(table.clone()));
        table
    }

    #[inline]
    pub(crate) fn with_row_read<R>(
        &self,
        table_id: MVTableId,
        rowid: i64,
        f: impl FnOnce(&RowVersionChain<A>) -> R,
    ) -> Option<R> {
        let cached = self.last_table.load();
        if let Some(ref table) = *cached {
            if table.table_id == table_id {
                return table.with_row_read(rowid, f);
            }
        }
        let table = self.tables.read().get(&table_id).cloned()?;
        self.last_table.store(Some(table.clone()));
        table.with_row_read(rowid, f)
    }

    #[inline]
    pub(crate) fn with_row_write_if_exists<R>(
        &self,
        table_id: MVTableId,
        rowid: i64,
        leaf_hint: Option<&Arc<RowLeaf<A>>>,
        f: impl FnOnce(&mut RowVersionChain<A>) -> R,
    ) -> Option<(R, Arc<RowLeaf<A>>)> {
        let table = self.get_table(table_id)?;
        table.with_row_write_if_exists(rowid, leaf_hint, f)
    }

    pub(crate) fn clear_table(&self, table_id: MVTableId) {
        if let Some(table) = self.get_table(table_id) {
            table.clear();
        }
    }

    pub fn get(&self, id: &RowID) -> Option<TableRowEntry<A>> {
        let RowKey::Int(rowid) = id.row_id else {
            return None;
        };
        let table = self.get_table(id.table_id)?;
        table.get_entry(rowid)
    }

    pub fn insert(&self, id: RowID, versions: crate::mvcc::database::RowVersions<A>) {
        let RowKey::Int(rowid) = id.row_id else {
            panic!("TableRowStore only stores integer table rowids");
        };
        let table = self.get_or_create_table(id.table_id);
        let chain = versions.read().clone();
        let _ = table.with_row_write_or_insert::<(), TryReserveError>(rowid, None, |slot, _| {
            *slot = chain.clone();
            Ok(())
        });
    }

    pub fn remove(&self, id: &RowID) -> Option<TableRowEntry<A>> {
        let RowKey::Int(rowid) = id.row_id else {
            return None;
        };
        let table = self.get_table(id.table_id)?;
        let entry = table.get_entry(rowid)?;
        table.remove_key(rowid);
        Some(entry)
    }

    pub fn front(&self) -> Option<TableRowEntry<A>> {
        self.iter().next()
    }

    pub fn iter(&self) -> TableRowRangeIter<A> {
        self.range(..)
    }

    pub fn range<R: RangeBounds<RowID>>(&self, range: R) -> TableRowRangeIter<A> {
        let start = bound_to_table_key(range.start_bound());
        let end = bound_to_table_key(range.end_bound());
        let table_start = match start {
            Bound::Included((tid, _)) | Bound::Excluded((tid, _)) => Bound::Included(tid),
            Bound::Unbounded => Bound::Unbounded,
        };
        let table_end = match end {
            Bound::Included((tid, _)) | Bound::Excluded((tid, _)) => Bound::Included(tid),
            Bound::Unbounded => Bound::Unbounded,
        };
        let tables: Vec<Arc<TableRowMap<A>>> = self
            .tables
            .read()
            .range((table_start, table_end))
            .map(|(_, t)| t.clone())
            .collect();
        TableRowRangeIter::new(tables, start, end)
    }

    pub(crate) fn single_table_range(
        table: Arc<TableRowMap<A>>,
        start: Bound<i64>,
        end: Bound<i64>,
        dir: IterationDirection,
    ) -> SingleTableRangeIter<A> {
        SingleTableRangeIter::new(table, start, end, dir)
    }
}

/// Handle to a table row entry returned by `TableRowStore::get` / `iter` / `range`.
#[derive(Clone, Debug)]
pub struct TableRowEntry<A: ConcurrentAllocator = TursoAllocator> {
    key: RowID,
    value: TableRowValue<A>,
}

impl<A: ConcurrentAllocator> TableRowEntry<A> {
    #[inline(always)]
    pub fn key(&self) -> &RowID {
        &self.key
    }

    #[inline(always)]
    pub fn value(&self) -> &TableRowValue<A> {
        &self.value
    }

    pub fn remove(&self) -> bool {
        self.value.table.remove_key(self.value.rowid)
    }
}

/// Value handle for a single table row inside a `RowLeaf`.
#[derive(Clone, Debug)]
pub struct TableRowValue<A: ConcurrentAllocator = TursoAllocator> {
    table: Arc<TableRowMap<A>>,
    leaf: Arc<RowLeaf<A>>,
    rowid: i64,
}

impl<A: ConcurrentAllocator> TableRowValue<A> {
    /// Acquires a read view of this row's version chain.
    #[inline]
    pub fn read(&self) -> TableRowReadGuard<'_, A> {
        let inner = self.leaf.inner.read();
        if self.leaf.covers(&inner, self.rowid) {
            if let Ok(idx) = inner.keys.binary_search(&self.rowid) {
                let mapped = RwLockReadGuard::map(inner, |i| &i.chains[idx]);
                return TableRowReadGuard::Borrowed(mapped);
            }
            return TableRowReadGuard::Owned(<RowVersionChain<A> as TursoVecInExt<
                RowVersion,
                A,
            >>::new_in(self.table.alloc.clone()));
        }
        drop(inner);
        let cloned = self
            .table
            .with_row_read(self.rowid, |chain| chain.clone())
            .unwrap_or_else(|| {
                <RowVersionChain<A> as TursoVecInExt<RowVersion, A>>::new_in(
                    self.table.alloc.clone(),
                )
            });
        TableRowReadGuard::Owned(cloned)
    }

    /// Acquires a write guard on this row's version chain directly in its leaf.
    /// Intended for tests that mutate an entry obtained from `TableRowStore::get` / `iter`.
    pub fn write(&self) -> MappedRwLockWriteGuard<'_, RowVersionChain<A>> {
        let inner = self.leaf.inner.write();
        assert!(
            self.leaf.covers(&inner, self.rowid),
            "TableRowValue::write called on a leaf that split concurrently"
        );
        let idx = inner
            .keys
            .binary_search(&self.rowid)
            .expect("TableRowValue::write rowid missing from leaf");
        RwLockWriteGuard::map(inner, |i| &mut i.chains[idx])
    }

    /// Runs `f` with a read reference to the live version chain under the leaf read lock.
    #[inline]
    pub(crate) fn with_read<R>(&self, f: impl FnOnce(&RowVersionChain<A>) -> R) -> Option<R> {
        let inner = self.leaf.inner.read();
        if self.leaf.covers(&inner, self.rowid) {
            let idx = inner.keys.binary_search(&self.rowid).ok()?;
            return Some(f(&inner.chains[idx]));
        }
        drop(inner);
        self.table.with_row_read(self.rowid, f)
    }

    /// Runs `f` with a write reference to the live version chain under the leaf write lock.
    #[cfg(test)]
    #[inline]
    pub(crate) fn with_write<R>(&self, f: impl FnOnce(&mut RowVersionChain<A>) -> R) -> Option<R> {
        self.table
            .with_row_write_if_exists(self.rowid, Some(&self.leaf), f)
            .map(|(out, _)| out)
    }

    /// Runs `f` under the leaf write lock and removes the row atomically if empty and `prune` is set.
    #[inline]
    pub(crate) fn with_write_and_prune<R>(
        &self,
        prune: bool,
        f: impl FnOnce(&mut RowVersionChain<A>) -> R,
    ) -> Option<R> {
        self.table
            .with_row_write_and_prune(self.rowid, Some(&self.leaf), prune, f)
    }
}

/// Read guard over a table row's version chain, dereferencing to `RowVersionChain<A>`.
pub enum TableRowReadGuard<'a, A: ConcurrentAllocator = TursoAllocator> {
    Borrowed(MappedRwLockReadGuard<'a, RowVersionChain<A>>),
    Owned(RowVersionChain<A>),
}

impl<A: ConcurrentAllocator> Deref for TableRowReadGuard<'_, A> {
    type Target = RowVersionChain<A>;

    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        match self {
            TableRowReadGuard::Borrowed(guard) => guard,
            TableRowReadGuard::Owned(chain) => chain,
        }
    }
}

impl<A: ConcurrentAllocator> std::fmt::Debug for TableRowReadGuard<'_, A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&**self, f)
    }
}

/// Fast single-table iterator used by `MvccLazyCursor` scans.
pub(crate) struct SingleTableRangeIter<A: ConcurrentAllocator = TursoAllocator> {
    table: Arc<TableRowMap<A>>,
    dir: IterationDirection,
    start: Bound<i64>,
    end: Bound<i64>,
    buf_leaf: Option<Arc<RowLeaf<A>>>,
    buf_keys: SmallVec<[i64; ROW_LEAF_MAX_KEYS]>,
    buf_pos: usize,
    exhausted: bool,
}

impl<A: ConcurrentAllocator> SingleTableRangeIter<A> {
    fn new(
        table: Arc<TableRowMap<A>>,
        start: Bound<i64>,
        end: Bound<i64>,
        dir: IterationDirection,
    ) -> Self {
        Self {
            table,
            dir,
            start,
            end,
            buf_leaf: None,
            buf_keys: SmallVec::new(),
            buf_pos: 0,
            exhausted: false,
        }
    }

    fn refill(&mut self) -> bool {
        if self.exhausted {
            return false;
        }
        match self.dir {
            IterationDirection::Forwards => {
                let Some((leaf, keys, next_low)) =
                    self.table.load_leaf_keys_forward(self.start, self.end)
                else {
                    self.exhausted = true;
                    return false;
                };
                self.buf_leaf = Some(leaf);
                self.buf_keys = keys;
                self.buf_pos = 0;
                match next_low {
                    Some(k) => self.start = Bound::Included(k),
                    None => self.exhausted = true,
                }
                true
            }
            IterationDirection::Backwards => {
                let Some((leaf, mut keys, prev_high)) =
                    self.table.load_leaf_keys_backward(self.start, self.end)
                else {
                    self.exhausted = true;
                    return false;
                };
                keys.reverse();
                self.buf_leaf = Some(leaf);
                self.buf_keys = keys;
                self.buf_pos = 0;
                match prev_high {
                    Some(k) => self.end = Bound::Included(k),
                    None => self.exhausted = true,
                }
                true
            }
        }
    }

    #[inline]
    pub(crate) fn next_row(&mut self) -> Option<(i64, TableRowValue<A>)> {
        if self.buf_pos >= self.buf_keys.len() && !self.refill() {
            return None;
        }
        let rowid = self.buf_keys[self.buf_pos];
        self.buf_pos += 1;
        let leaf = self.buf_leaf.as_ref().unwrap().clone();
        Some((
            rowid,
            TableRowValue {
                table: self.table.clone(),
                leaf,
                rowid,
            },
        ))
    }
}

/// Multi-table ordered range iterator implementing both `Iterator` and `DoubleEndedIterator`.
pub struct TableRowRangeIter<A: ConcurrentAllocator = TursoAllocator> {
    tables: Vec<Arc<TableRowMap<A>>>,
    front_table_idx: usize,
    back_table_idx: usize,
    start: Bound<(MVTableId, i64)>,
    end: Bound<(MVTableId, i64)>,
    front_iter: Option<SingleTableRangeIter<A>>,
    back_iter: Option<SingleTableRangeIter<A>>,
    last_front: Option<(MVTableId, i64)>,
    last_back: Option<(MVTableId, i64)>,
}

impl<A: ConcurrentAllocator> TableRowRangeIter<A> {
    fn new(
        tables: Vec<Arc<TableRowMap<A>>>,
        start: Bound<(MVTableId, i64)>,
        end: Bound<(MVTableId, i64)>,
    ) -> Self {
        let back_table_idx = tables.len();
        Self {
            tables,
            front_table_idx: 0,
            back_table_idx,
            start,
            end,
            front_iter: None,
            back_iter: None,
            last_front: None,
            last_back: None,
        }
    }

    fn bounds_for_table(&self, table_id: MVTableId) -> (Bound<i64>, Bound<i64>) {
        let lo = match self.start {
            Bound::Included((tid, k)) if tid == table_id => Bound::Included(k),
            Bound::Excluded((tid, k)) if tid == table_id => Bound::Excluded(k),
            _ => Bound::Unbounded,
        };
        let hi = match self.end {
            Bound::Included((tid, k)) if tid == table_id => Bound::Included(k),
            Bound::Excluded((tid, k)) if tid == table_id => Bound::Excluded(k),
            _ => Bound::Unbounded,
        };
        (lo, hi)
    }
}

impl<A: ConcurrentAllocator> Iterator for TableRowRangeIter<A> {
    type Item = TableRowEntry<A>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(ref mut iter) = self.front_iter {
                if let Some((rowid, value)) = iter.next_row() {
                    let key_pair = (iter.table.table_id, rowid);
                    if self.last_back.is_some_and(|b| key_pair >= b) {
                        self.front_iter = None;
                        self.front_table_idx = self.back_table_idx;
                        return None;
                    }
                    self.last_front = Some(key_pair);
                    return Some(TableRowEntry {
                        key: RowID::new(key_pair.0, RowKey::Int(rowid)),
                        value,
                    });
                }
                self.front_iter = None;
            }
            if self.front_table_idx >= self.back_table_idx {
                return None;
            }
            let table = self.tables[self.front_table_idx].clone();
            self.front_table_idx += 1;
            let (lo, hi) = self.bounds_for_table(table.table_id);
            self.front_iter = Some(SingleTableRangeIter::new(
                table,
                lo,
                hi,
                IterationDirection::Forwards,
            ));
        }
    }
}

impl<A: ConcurrentAllocator> DoubleEndedIterator for TableRowRangeIter<A> {
    fn next_back(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(ref mut iter) = self.back_iter {
                if let Some((rowid, value)) = iter.next_row() {
                    let key_pair = (iter.table.table_id, rowid);
                    if self.last_front.is_some_and(|f| key_pair <= f) {
                        self.back_iter = None;
                        self.back_table_idx = self.front_table_idx;
                        return None;
                    }
                    self.last_back = Some(key_pair);
                    return Some(TableRowEntry {
                        key: RowID::new(key_pair.0, RowKey::Int(rowid)),
                        value,
                    });
                }
                self.back_iter = None;
            }
            if self.back_table_idx <= self.front_table_idx {
                return None;
            }
            self.back_table_idx -= 1;
            let table = self.tables[self.back_table_idx].clone();
            let (lo, hi) = self.bounds_for_table(table.table_id);
            self.back_iter = Some(SingleTableRangeIter::new(
                table,
                lo,
                hi,
                IterationDirection::Backwards,
            ));
        }
    }
}

#[inline(always)]
fn reserve_leaf_one<A: ConcurrentAllocator>(
    inner: &mut RowLeafInner<A>,
) -> Result<(), TryReserveError> {
    inner.keys.try_reserve(1).map_err(|_| TryReserveError)?;
    inner.chains.try_reserve(1).map_err(|_| TryReserveError)?;
    Ok(())
}

#[inline(always)]
fn key_within_upper(k: i64, end: Bound<i64>) -> bool {
    match end {
        Bound::Included(hi) => k <= hi,
        Bound::Excluded(hi) => k < hi,
        Bound::Unbounded => true,
    }
}

#[inline(always)]
fn key_within_lower(k: i64, start: Bound<i64>) -> bool {
    match start {
        Bound::Included(lo) => k >= lo,
        Bound::Excluded(lo) => k > lo,
        Bound::Unbounded => true,
    }
}

fn bound_to_table_key(bound: Bound<&RowID>) -> Bound<(MVTableId, i64)> {
    match bound {
        Bound::Unbounded => Bound::Unbounded,
        Bound::Included(id) => match id.row_id {
            RowKey::Int(k) => Bound::Included((id.table_id, k)),
            RowKey::Record(_) => Bound::Included((id.table_id, i64::MAX)),
        },
        Bound::Excluded(id) => match id.row_id {
            RowKey::Int(k) => Bound::Excluded((id.table_id, k)),
            RowKey::Record(_) => Bound::Excluded((id.table_id, i64::MAX)),
        },
    }
}
