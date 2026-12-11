use std::borrow::Borrow;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::ops::{Bound, ControlFlow, Deref};

#[cfg(not(nightly))]
use allocator_api2::vec::Vec as AllocVec;
#[cfg(nightly)]
use std::vec::Vec as AllocVec;
use arc_swap::ArcSwap;
use parking_lot::{
    MappedRwLockReadGuard, MappedRwLockWriteGuard, RwLock, RwLockReadGuard, RwLockWriteGuard,
};
use smallvec::SmallVec;

use crate::alloc::{ConcurrentAllocator, TryReserveError, TursoAllocator, TursoVecInExt};
use crate::mvcc::database::{
    IndexKeyProbe, IndexPrefixProbe, RowVersion, RowVersionAllocator, RowVersionChain,
    SortableIndexKey,
};
use crate::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use crate::sync::Arc;
use crate::translate::plan::IterationDirection;

/// Maximum number of distinct keys held in a single index leaf before splitting.
pub(crate) const INDEX_LEAF_MAX_KEYS: usize = 128;
const INDEX_LEAF_SPLIT_AT: usize = 64;

/// Key wrapper stored in the per-index directory so `BTreeMap` supports zero-allocation
/// lookups with `&SortableIndexKey`, `&IndexKeyProbe`, and `&IndexPrefixProbe`.
#[derive(Clone, Debug)]
struct IndexDirKey(Arc<SortableIndexKey>);

trait IndexKeyOrd {
    fn cmp_sortable(&self, other: &SortableIndexKey) -> Ordering;
    fn as_sortable(&self) -> Option<&SortableIndexKey>;
}

impl IndexKeyOrd for IndexDirKey {
    #[inline(always)]
    fn cmp_sortable(&self, other: &SortableIndexKey) -> Ordering {
        self.0.as_ref().cmp(other)
    }

    #[inline(always)]
    fn as_sortable(&self) -> Option<&SortableIndexKey> {
        Some(self.0.as_ref())
    }
}

impl IndexKeyOrd for SortableIndexKey {
    #[inline(always)]
    fn cmp_sortable(&self, other: &SortableIndexKey) -> Ordering {
        self.cmp(other)
    }

    #[inline(always)]
    fn as_sortable(&self) -> Option<&SortableIndexKey> {
        Some(self)
    }
}

impl<K: Borrow<SortableIndexKey>> IndexKeyOrd for IndexKeyProbe<K> {
    #[inline(always)]
    fn cmp_sortable(&self, other: &SortableIndexKey) -> Ordering {
        self.cmp(other)
    }

    #[inline(always)]
    fn as_sortable(&self) -> Option<&SortableIndexKey> {
        None
    }
}

impl IndexKeyOrd for IndexPrefixProbe<'_> {
    #[inline(always)]
    fn cmp_sortable(&self, other: &SortableIndexKey) -> Ordering {
        self.cmp(other)
    }

    #[inline(always)]
    fn as_sortable(&self) -> Option<&SortableIndexKey> {
        None
    }
}

impl<'a> Borrow<dyn IndexKeyOrd + 'a> for IndexDirKey {
    #[inline(always)]
    fn borrow(&self) -> &(dyn IndexKeyOrd + 'a) {
        self
    }
}

impl PartialEq for dyn IndexKeyOrd + '_ {
    #[inline(always)]
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for dyn IndexKeyOrd + '_ {}

impl PartialOrd for dyn IndexKeyOrd + '_ {
    #[inline(always)]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for dyn IndexKeyOrd + '_ {
    #[inline(always)]
    fn cmp(&self, other: &Self) -> Ordering {
        match (self.as_sortable(), other.as_sortable()) {
            (Some(a), Some(b)) => a.cmp(b),
            (Some(a), None) => other.cmp_sortable(a).reverse(),
            (None, Some(b)) => self.cmp_sortable(b),
            (None, None) => Ordering::Equal,
        }
    }
}

impl PartialEq for IndexDirKey {
    #[inline(always)]
    fn eq(&self, other: &Self) -> bool {
        self.0.as_ref().cmp(other.0.as_ref()) == Ordering::Equal
    }
}

impl Eq for IndexDirKey {}

impl PartialOrd for IndexDirKey {
    #[inline(always)]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for IndexDirKey {
    #[inline(always)]
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.as_ref().cmp(other.0.as_ref())
    }
}

/// Contiguous leaf of sorted index keys and their inline version chains.
///
/// Lock ordering: never acquire `IndexRowsMap::dir` while holding `IndexLeaf::inner`
/// except during a split. Lookups drop `dir.read()` before locking `leaf.inner`, so
/// `leaf.inner -> dir` is a strict total lock order.
#[derive(Debug)]
pub(crate) struct IndexLeaf<A: RowVersionAllocator = TursoAllocator> {
    /// Immutable inclusive lower bound of keys routed to this leaf (`None` for leftmost).
    pub(crate) low_key: Option<Arc<SortableIndexKey>>,
    inner: RwLock<IndexLeafInner<A>>,
}

#[derive(Debug)]
pub(crate) struct IndexLeafInner<A: RowVersionAllocator = TursoAllocator> {
    /// Exclusive upper bound (`None` means +infinity, i.e., the rightmost leaf).
    pub(crate) high_key: Option<Arc<SortableIndexKey>>,
    /// Set when the parent index is cleared so cached leaf handles retry.
    cleared: bool,
    /// Sorted distinct index keys stored in this leaf.
    pub(crate) keys: AllocVec<Arc<SortableIndexKey>, A>,
    /// Parallel version chains, always same length as `keys`.
    pub(crate) chains: AllocVec<RowVersionChain<A>, A>,
}

impl<A: ConcurrentAllocator> IndexLeaf<A> {
    fn new_in(
        low_key: Option<Arc<SortableIndexKey>>,
        high_key: Option<Arc<SortableIndexKey>>,
        alloc: A,
    ) -> Self {
        Self {
            low_key,
            inner: RwLock::new(IndexLeafInner {
                high_key,
                cleared: false,
                keys: AllocVec::new_in(alloc.clone()),
                chains: AllocVec::new_in(alloc),
            }),
        }
    }

    #[inline(always)]
    pub(crate) fn read_inner(&self) -> RwLockReadGuard<'_, IndexLeafInner<A>> {
        self.inner.read()
    }

    #[inline(always)]
    pub(crate) fn write_inner(&self) -> RwLockWriteGuard<'_, IndexLeafInner<A>> {
        self.inner.write()
    }

    #[inline(always)]
    pub(crate) fn covers_key(&self, inner: &IndexLeafInner<A>, key: &SortableIndexKey) -> bool {
        !inner.cleared
            && self
                .low_key
                .as_ref()
                .is_none_or(|lk| key.cmp(lk.as_ref()) != Ordering::Less)
            && inner
                .high_key
                .as_ref()
                .is_none_or(|hk| key.cmp(hk.as_ref()) == Ordering::Less)
    }

    #[inline(always)]
    fn covers_probe<K: Borrow<SortableIndexKey>>(
        &self,
        inner: &IndexLeafInner<A>,
        probe: &IndexKeyProbe<K>,
    ) -> bool {
        !inner.cleared
            && self
                .low_key
                .as_ref()
                .is_none_or(|lk| probe.cmp(lk.as_ref()) != Ordering::Less)
            && inner
                .high_key
                .as_ref()
                .is_none_or(|hk| probe.cmp(hk.as_ref()) == Ordering::Less)
    }
}

impl<A: ConcurrentAllocator> IndexLeafInner<A> {
    #[inline]
    pub(crate) fn find_chain_arc_hinted(
        &self,
        key: &Arc<SortableIndexKey>,
        pos_hint: &mut usize,
    ) -> Option<&RowVersionChain<A>> {
        let idx = if self
            .keys
            .get(*pos_hint)
            .is_some_and(|k| Arc::ptr_eq(k, key))
        {
            *pos_hint
        } else {
            self.keys
                .binary_search_by(|k| {
                    if Arc::ptr_eq(k, key) {
                        Ordering::Equal
                    } else {
                        k.as_ref().cmp(key.as_ref())
                    }
                })
                .ok()?
        };
        *pos_hint = idx + 1;
        Some(&self.chains[idx])
    }

    #[inline]
    pub(crate) fn find_chain_mut_arc_hinted(
        &mut self,
        key: &Arc<SortableIndexKey>,
        pos_hint: &mut usize,
    ) -> Option<&mut RowVersionChain<A>> {
        let idx = if self
            .keys
            .get(*pos_hint)
            .is_some_and(|k| Arc::ptr_eq(k, key))
        {
            *pos_hint
        } else {
            self.keys
                .binary_search_by(|k| {
                    if Arc::ptr_eq(k, key) {
                        Ordering::Equal
                    } else {
                        k.as_ref().cmp(key.as_ref())
                    }
                })
                .ok()?
        };
        *pos_hint = idx + 1;
        Some(&mut self.chains[idx])
    }

    #[inline]
    pub(crate) fn find_chain(&self, key: &SortableIndexKey) -> Option<&RowVersionChain<A>> {
        let idx = self.keys.binary_search_by(|k| k.as_ref().cmp(key)).ok()?;
        Some(&self.chains[idx])
    }

    #[inline]
    pub(crate) fn find_chain_mut(
        &mut self,
        key: &SortableIndexKey,
    ) -> Option<&mut RowVersionChain<A>> {
        let idx = self.keys.binary_search_by(|k| k.as_ref().cmp(key)).ok()?;
        Some(&mut self.chains[idx])
    }

    #[inline]
    pub(crate) fn find_key_index(&self, key: &SortableIndexKey) -> Option<usize> {
        self.keys.binary_search_by(|k| k.as_ref().cmp(key)).ok()
    }
}

/// Return tuple of `IndexRowsMap::with_key_write_or_insert`.
pub(crate) type IndexWriteResult<R, A> = (R, Arc<SortableIndexKey>, Arc<IndexLeaf<A>>);

/// Return tuple of `IndexRowsMap::try_write_in_borrowed_leaf`.
type BorrowedIndexWriteOutcome<R> = Option<(R, Option<Arc<SortableIndexKey>>)>;

/// Per-index concurrent leaf-chunked B-tree replacing `SkipMap<Arc<SortableIndexKey>, RowVersions<A>>`.
#[derive(Debug)]
pub struct IndexRowsMap<A: ConcurrentAllocator = TursoAllocator> {
    alloc: A,
    /// Leftmost leaf covering keys before the first entry in `dir`.
    first_leaf: ArcSwap<IndexLeaf<A>>,
    /// Directory mapping each non-leftmost leaf's immutable `low_key` to its `Arc<IndexLeaf>`.
    dir: RwLock<BTreeMap<IndexDirKey, Arc<IndexLeaf<A>>>>,
    /// Lock-free pointer to the rightmost leaf (`high_key == None`) for O(1) sequential appends.
    tail: ArcSwap<IndexLeaf<A>>,
    /// Number of key slots in this index.
    len: AtomicUsize,
}

impl<A: ConcurrentAllocator> IndexRowsMap<A> {
    pub fn new_in(alloc: A) -> Self {
        let initial_leaf = Arc::new(IndexLeaf::new_in(None, None, alloc.clone()));
        Self {
            alloc,
            first_leaf: ArcSwap::new(initial_leaf.clone()),
            dir: RwLock::new(BTreeMap::new()),
            tail: ArcSwap::new(initial_leaf),
            len: AtomicUsize::new(0),
        }
    }

    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.len.load(AtomicOrdering::Acquire) == 0
    }

    #[inline(always)]
    pub fn len(&self) -> usize {
        self.len.load(AtomicOrdering::Acquire)
    }

    /// Locates the leaf whose `low_key` is the largest `low_key <= key`.
    #[inline]
    fn locate_leaf_at_or_before(&self, key: &dyn IndexKeyOrd) -> Arc<IndexLeaf<A>> {
        let dir = self.dir.read();
        if let Some((_, leaf)) = dir
            .range::<dyn IndexKeyOrd, _>((Bound::Unbounded, Bound::Included(key)))
            .next_back()
        {
            return leaf.clone();
        }
        drop(dir);
        self.first_leaf.load_full()
    }

    /// Locates the leaf whose `low_key` is the largest `low_key < key` (strictly less).
    /// Used for prefix lower bounds where multiple keys may compare Equal to `key`.
    #[inline]
    fn locate_leaf_strictly_before(&self, key: &dyn IndexKeyOrd) -> Arc<IndexLeaf<A>> {
        let dir = self.dir.read();
        if let Some((_, leaf)) = dir
            .range::<dyn IndexKeyOrd, _>((Bound::Unbounded, Bound::Excluded(key)))
            .next_back()
        {
            return leaf.clone();
        }
        drop(dir);
        self.first_leaf.load_full()
    }

    /// Reads the version chain for an exact key under a shared leaf lock without allocating.
    #[inline]
    pub(crate) fn with_key_read<K: Borrow<SortableIndexKey>, R>(
        &self,
        probe: &IndexKeyProbe<K>,
        f: impl FnOnce(&RowVersionChain<A>) -> R,
    ) -> Option<R> {
        let tail = self.tail.load();
        if tail
            .low_key
            .as_ref()
            .is_none_or(|lk| probe.cmp(lk.as_ref()) != Ordering::Less)
        {
            let inner = tail.inner.read();
            if tail.covers_probe(&inner, probe) {
                if inner
                    .keys
                    .last()
                    .is_none_or(|last| probe.cmp(last.as_ref()) == Ordering::Greater)
                {
                    return None;
                }
                let idx = inner
                    .keys
                    .binary_search_by(|k| probe.cmp(k.as_ref()).reverse())
                    .ok()?;
                return Some(f(&inner.chains[idx]));
            }
        }
        loop {
            let leaf = self.locate_leaf_at_or_before(probe);
            let inner = leaf.inner.read();
            if !leaf.covers_probe(&inner, probe) {
                continue;
            }
            let idx = inner
                .keys
                .binary_search_by(|k| probe.cmp(k.as_ref()).reverse())
                .ok()?;
            return Some(f(&inner.chains[idx]));
        }
    }

    /// Scans all keys matching `probe` (`probe.cmp(key) == Ordering::Equal`) in ascending
    /// order, invoking `f` under each leaf's read lock. Stops early when `f` returns
    /// `ControlFlow::Break(out)` or an error.
    ///
    /// Fast path: when `probe > tail.low_key` and `probe > tail.keys.last()`, returns
    /// immediately without touching `dir` or cloning any `Arc`.
    #[inline]
    pub(crate) fn scan_prefix<R, E>(
        self: &Arc<Self>,
        probe: &IndexPrefixProbe<'_>,
        leaf_hint: Option<&mut Option<Arc<IndexLeaf<A>>>>,
        mut f: impl FnMut(
            &Arc<SortableIndexKey>,
            &RowVersionChain<A>,
            &Arc<IndexLeaf<A>>,
        ) -> Result<ControlFlow<R>, E>,
    ) -> Result<Option<R>, E> {
        // Fast path 1: check rightmost leaf lock-free. Strictly greater than `tail.low_key`
        // (or `>=` for a full-key probe) guarantees no earlier leaf can hold any key matching
        // `probe`. Leave `leaf_hint` untouched so an older-leaf hint survives interleaved tail
        // uniqueness checks during UPDATE.
        let is_full_key = probe.is_full_key();
        let tail = self.tail.load();
        if tail.low_key.as_ref().is_none_or(|lk| {
            let cmp = probe.cmp(lk.as_ref());
            cmp == Ordering::Greater || (is_full_key && cmp == Ordering::Equal)
        }) {
            let inner = tail.inner.read();
            if !inner.cleared && inner.high_key.is_none() {
                if inner
                    .keys
                    .last()
                    .is_none_or(|last| probe.cmp(last.as_ref()) == Ordering::Greater)
                {
                    return Ok(None);
                }
                let start_idx = inner
                    .keys
                    .partition_point(|k| probe.cmp(k.as_ref()) == Ordering::Greater);
                for idx in start_idx..inner.keys.len() {
                    let cmp = probe.cmp(inner.keys[idx].as_ref());
                    if cmp == Ordering::Less {
                        break;
                    }
                    if let ControlFlow::Break(out) = f(&inner.keys[idx], &inner.chains[idx], &tail)?
                    {
                        return Ok(Some(out));
                    }
                }
                return Ok(None);
            }
        }

        // Fast path 2: check caller's cached leaf without touching `dir` when `probe` falls
        // strictly inside the leaf's bounds (or `>= low_key` for a full-key probe).
        if let Some(slot) = leaf_hint.as_deref() {
            if let Some(hint) = slot.as_ref() {
                if hint.low_key.as_ref().is_none_or(|lk| {
                    let cmp = probe.cmp(lk.as_ref());
                    cmp == Ordering::Greater || (is_full_key && cmp == Ordering::Equal)
                }) {
                    let inner = hint.inner.read();
                    if !inner.cleared
                        && inner
                            .high_key
                            .as_ref()
                            .is_none_or(|hk| probe.cmp(hk.as_ref()) == Ordering::Less)
                    {
                        let start_idx = inner
                            .keys
                            .partition_point(|k| probe.cmp(k.as_ref()) == Ordering::Greater);
                        for idx in start_idx..inner.keys.len() {
                            let cmp = probe.cmp(inner.keys[idx].as_ref());
                            if cmp == Ordering::Less {
                                break;
                            }
                            if let ControlFlow::Break(out) =
                                f(&inner.keys[idx], &inner.chains[idx], hint)?
                            {
                                return Ok(Some(out));
                            }
                        }
                        return Ok(None);
                    }
                }
            }
        }

        // General path: start at the last leaf with `low_key < probe` and walk right
        // until we see a key strictly greater than `probe`.
        let mut next_low: Option<Arc<SortableIndexKey>> = None;
        loop {
            let leaf = match &next_low {
                None => self.locate_leaf_strictly_before(probe),
                Some(lk) => self.locate_leaf_at_or_before(lk.as_ref()),
            };
            let inner = leaf.inner.read();
            if inner.cleared {
                next_low = None;
                continue;
            }
            if let Some(ref expected_low) = next_low {
                if !leaf.covers_key(&inner, expected_low.as_ref()) {
                    continue;
                }
            } else if inner
                .high_key
                .as_ref()
                .is_some_and(|hk| probe.cmp(hk.as_ref()) == Ordering::Greater)
            {
                // Leaf split while we unlocked `dir`; retry from `dir`.
                continue;
            }

            let start_idx = if next_low.is_none() {
                inner
                    .keys
                    .partition_point(|k| probe.cmp(k.as_ref()) == Ordering::Greater)
            } else {
                0
            };

            let mut past_prefix = false;
            for idx in start_idx..inner.keys.len() {
                let cmp = probe.cmp(inner.keys[idx].as_ref());
                if cmp == Ordering::Less {
                    past_prefix = true;
                    break;
                }
                if let ControlFlow::Break(out) = f(&inner.keys[idx], &inner.chains[idx], &leaf)? {
                    if let Some(slot) = leaf_hint {
                        if !slot.as_ref().is_some_and(|l| Arc::ptr_eq(l, &leaf)) {
                            *slot = Some(leaf.clone());
                        }
                    }
                    return Ok(Some(out));
                }
            }
            if past_prefix {
                if let Some(slot) = leaf_hint {
                    if !slot.as_ref().is_some_and(|l| Arc::ptr_eq(l, &leaf)) {
                        *slot = Some(leaf.clone());
                    }
                }
                return Ok(None);
            }
            match &inner.high_key {
                Some(hk) if probe.cmp(hk.as_ref()) != Ordering::Less => {
                    next_low = Some(hk.clone());
                }
                _ => {
                    if let Some(slot) = leaf_hint {
                        if !slot.as_ref().is_some_and(|l| Arc::ptr_eq(l, &leaf)) {
                            *slot = Some(leaf.clone());
                        }
                    }
                    return Ok(None);
                }
            }
        }
    }

    /// Mutates the version chain for an existing key, returning `(result, canonical_key, leaf)`.
    #[inline]
    pub(crate) fn with_key_write_if_exists<K: Borrow<SortableIndexKey>, R>(
        &self,
        probe: &IndexKeyProbe<K>,
        leaf_hint: Option<&Arc<IndexLeaf<A>>>,
        f: impl FnOnce(&mut RowVersionChain<A>) -> R,
    ) -> Option<(R, Arc<SortableIndexKey>, Arc<IndexLeaf<A>>)> {
        if let Some(hint) = leaf_hint {
            if hint
                .low_key
                .as_ref()
                .is_none_or(|lk| probe.cmp(lk.as_ref()) != Ordering::Less)
            {
                let mut inner = hint.inner.write();
                if hint.covers_probe(&inner, probe) {
                    let idx = inner
                        .keys
                        .binary_search_by(|k| probe.cmp(k.as_ref()).reverse())
                        .ok()?;
                    let key = inner.keys[idx].clone();
                    let out = f(&mut inner.chains[idx]);
                    drop(inner);
                    return Some((out, key, hint.clone()));
                }
            }
        }
        let tail = self.tail.load();
        if tail
            .low_key
            .as_ref()
            .is_none_or(|lk| probe.cmp(lk.as_ref()) != Ordering::Less)
        {
            let mut inner = tail.inner.write();
            if tail.covers_probe(&inner, probe) {
                let idx = inner
                    .keys
                    .binary_search_by(|k| probe.cmp(k.as_ref()).reverse())
                    .ok()?;
                let key = inner.keys[idx].clone();
                let out = f(&mut inner.chains[idx]);
                drop(inner);
                return Some((out, key, Arc::clone(&tail)));
            }
        }
        loop {
            let leaf = self.locate_leaf_at_or_before(probe);
            let mut inner = leaf.inner.write();
            if !leaf.covers_probe(&inner, probe) {
                continue;
            }
            let idx = inner
                .keys
                .binary_search_by(|k| probe.cmp(k.as_ref()).reverse())
                .ok()?;
            let key = inner.keys[idx].clone();
            let out = f(&mut inner.chains[idx]);
            drop(inner);
            return Some((out, key, leaf));
        }
    }

    /// Mutates or creates the version chain for `key`, splitting the leaf when full.
    /// If `f` returns an `Err` for a newly created slot, the empty slot is rolled back.
    /// Returns `(result, canonical_key, leaf)`.
    #[inline]
    pub(crate) fn with_key_write_or_insert<R, E>(
        &self,
        key: Arc<SortableIndexKey>,
        leaf_hint: Option<&Arc<IndexLeaf<A>>>,
        f: impl FnMut(&mut RowVersionChain<A>, bool) -> Result<R, E>,
    ) -> Result<IndexWriteResult<R, A>, E>
    where
        E: From<TryReserveError>,
    {
        let mut owned_leaf = None;
        let (out, canonical) =
            self.with_key_write_or_insert_with(key, leaf_hint, f, |_, _, leaf| {
                owned_leaf = Some(leaf.clone())
            })?;
        Ok((
            out,
            canonical,
            owned_leaf.expect("on_leaf called on success"),
        ))
    }

    /// Like [`Self::with_key_write_or_insert`], but invokes `on_leaf` with references to the
    /// result, canonical key, and target leaf after unlocking it. Avoids cloning `Arc<IndexLeaf>`
    /// on fast-path hits.
    #[inline]
    pub(crate) fn with_key_write_or_insert_with<R, E>(
        &self,
        key: Arc<SortableIndexKey>,
        leaf_hint: Option<&Arc<IndexLeaf<A>>>,
        mut f: impl FnMut(&mut RowVersionChain<A>, bool) -> Result<R, E>,
        on_leaf: impl FnOnce(&R, &Arc<SortableIndexKey>, &Arc<IndexLeaf<A>>),
    ) -> Result<(R, Arc<SortableIndexKey>), E>
    where
        E: From<TryReserveError>,
    {
        let probe = IndexKeyProbe::new(key.as_ref());

        // Fast path 1: borrow caller's cached leaf without cloning the Arc.
        if let Some(hint) = leaf_hint {
            if hint
                .low_key
                .as_ref()
                .is_none_or(|lk| probe.cmp(lk.as_ref()) != Ordering::Less)
            {
                if let Some((out, existing_key)) =
                    self.try_write_in_borrowed_leaf(hint, &probe, &key, &mut f)?
                {
                    let canonical = existing_key.unwrap_or(key);
                    on_leaf(&out, &canonical, hint);
                    return Ok((out, canonical));
                }
            }
        }

        // Fast path 2: borrow the lock-free tail leaf without cloning the Arc.
        let mut candidate: Option<Arc<IndexLeaf<A>>> = None;
        {
            let tail = self.tail.load();
            if tail
                .low_key
                .as_ref()
                .is_none_or(|lk| probe.cmp(lk.as_ref()) != Ordering::Less)
            {
                if let Some((out, existing_key)) =
                    self.try_write_in_borrowed_leaf(&tail, &probe, &key, &mut f)?
                {
                    let canonical = existing_key.unwrap_or(key);
                    on_leaf(&out, &canonical, &tail);
                    return Ok((out, canonical));
                }
                candidate = Some(Arc::clone(&tail));
            }
        }

        loop {
            let leaf = match candidate.take() {
                Some(l) => l,
                None => self.locate_leaf_at_or_before(&probe),
            };
            let mut inner = leaf.inner.write();
            if !leaf.covers_probe(&inner, &probe) {
                continue;
            }

            // Fast path: sequential append strictly greater than the last key in this leaf.
            let is_append = inner
                .keys
                .last()
                .is_none_or(|last| probe.cmp(last.as_ref()) == Ordering::Greater);
            if is_append {
                if inner.keys.len() >= INDEX_LEAF_MAX_KEYS {
                    let right = if inner.high_key.is_none() {
                        // Right-edge append split: keep all existing keys in the left leaf
                        // so in-flight write-set leaf hints remain valid and fill stays 100%.
                        self.split_leaf_at_right_edge(&mut inner, key.clone())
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
                let canonical = key.clone();
                inner.keys.push(key);
                inner.chains.push(empty_chain);
                let idx = inner.chains.len() - 1;
                match f(&mut inner.chains[idx], true) {
                    Ok(out) => {
                        self.len.fetch_add(1, AtomicOrdering::Relaxed);
                        drop(inner);
                        on_leaf(&out, &canonical, &leaf);
                        return Ok((out, canonical));
                    }
                    Err(err) => {
                        inner.keys.pop();
                        inner.chains.pop();
                        return Err(err);
                    }
                }
            }

            match inner
                .keys
                .binary_search_by(|k| probe.cmp(k.as_ref()).reverse())
            {
                Ok(idx) => {
                    let canonical = inner.keys[idx].clone();
                    let out = f(&mut inner.chains[idx], false)?;
                    drop(inner);
                    on_leaf(&out, &canonical, &leaf);
                    return Ok((out, canonical));
                }
                Err(pos) => {
                    if inner.keys.len() >= INDEX_LEAF_MAX_KEYS {
                        let right = self.split_leaf(&mut inner)?;
                        let go_right = right
                            .low_key
                            .as_ref()
                            .is_some_and(|lk| probe.cmp(lk.as_ref()) != Ordering::Less);
                        drop(inner);
                        candidate = if go_right { Some(right) } else { Some(leaf) };
                        continue;
                    }
                    reserve_leaf_one(&mut inner)?;
                    let empty_chain = <RowVersionChain<A> as TursoVecInExt<RowVersion, A>>::new_in(
                        self.alloc.clone(),
                    );
                    let canonical = key.clone();
                    inner.keys.insert(pos, key);
                    inner.chains.insert(pos, empty_chain);
                    match f(&mut inner.chains[pos], true) {
                        Ok(out) => {
                            self.len.fetch_add(1, AtomicOrdering::Relaxed);
                            drop(inner);
                            on_leaf(&out, &canonical, &leaf);
                            return Ok((out, canonical));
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

    /// Attempts to update or insert `key` inside a borrowed leaf when it covers `probe`
    /// and has space without splitting. Returns `Ok(Some((out, existing_key)))` on success,
    /// where `existing_key` is `None` when `key` itself was inserted as canonical.
    #[inline(always)]
    fn try_write_in_borrowed_leaf<R, E>(
        &self,
        leaf: &IndexLeaf<A>,
        probe: &IndexKeyProbe<&SortableIndexKey>,
        key: &Arc<SortableIndexKey>,
        f: &mut impl FnMut(&mut RowVersionChain<A>, bool) -> Result<R, E>,
    ) -> Result<BorrowedIndexWriteOutcome<R>, E>
    where
        E: From<TryReserveError>,
    {
        let mut inner = leaf.inner.write();
        if !leaf.covers_probe(&inner, probe) {
            return Ok(None);
        }
        let is_append = inner
            .keys
            .last()
            .is_none_or(|last| probe.cmp(last.as_ref()) == Ordering::Greater);
        if is_append {
            if inner.keys.len() >= INDEX_LEAF_MAX_KEYS {
                return Ok(None);
            }
            reserve_leaf_one(&mut inner)?;
            let empty_chain =
                <RowVersionChain<A> as TursoVecInExt<RowVersion, A>>::new_in(self.alloc.clone());
            inner.keys.push(key.clone());
            inner.chains.push(empty_chain);
            let idx = inner.chains.len() - 1;
            match f(&mut inner.chains[idx], true) {
                Ok(out) => {
                    self.len.fetch_add(1, AtomicOrdering::Relaxed);
                    return Ok(Some((out, None)));
                }
                Err(err) => {
                    inner.keys.pop();
                    inner.chains.pop();
                    return Err(err);
                }
            }
        }
        match inner
            .keys
            .binary_search_by(|k| probe.cmp(k.as_ref()).reverse())
        {
            Ok(idx) => {
                let canonical = inner.keys[idx].clone();
                let out = f(&mut inner.chains[idx], false)?;
                Ok(Some((out, Some(canonical))))
            }
            Err(pos) => {
                if inner.keys.len() >= INDEX_LEAF_MAX_KEYS {
                    return Ok(None);
                }
                reserve_leaf_one(&mut inner)?;
                let empty_chain = <RowVersionChain<A> as TursoVecInExt<RowVersion, A>>::new_in(
                    self.alloc.clone(),
                );
                inner.keys.insert(pos, key.clone());
                inner.chains.insert(pos, empty_chain);
                match f(&mut inner.chains[pos], true) {
                    Ok(out) => {
                        self.len.fetch_add(1, AtomicOrdering::Relaxed);
                        Ok(Some((out, None)))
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

    /// Mutates the version chain for `key` if it exists, and if `prune_if_empty` is true
    /// and the chain is empty after `f`, removes the key atomically under the same leaf lock.
    /// Returns `Some((result, was_pruned))` if the key existed.
    #[inline]
    pub(crate) fn with_key_write_and_prune<R>(
        &self,
        key: &SortableIndexKey,
        leaf_hint: Option<&Arc<IndexLeaf<A>>>,
        prune_if_empty: bool,
        f: impl FnOnce(&mut RowVersionChain<A>) -> R,
    ) -> Option<(R, bool)> {
        let probe = IndexKeyProbe::new(key);
        if let Some(hint) = leaf_hint {
            if hint
                .low_key
                .as_ref()
                .is_none_or(|lk| probe.cmp(lk.as_ref()) != Ordering::Less)
            {
                let mut inner = hint.inner.write();
                if hint.covers_probe(&inner, &probe) {
                    let idx = inner
                        .keys
                        .binary_search_by(|k| probe.cmp(k.as_ref()).reverse())
                        .ok()?;
                    let out = f(&mut inner.chains[idx]);
                    let pruned = if prune_if_empty && inner.chains[idx].is_empty() {
                        inner.keys.remove(idx);
                        inner.chains.remove(idx);
                        self.len.fetch_sub(1, AtomicOrdering::Relaxed);
                        true
                    } else {
                        false
                    };
                    return Some((out, pruned));
                }
            }
        }
        loop {
            let leaf = self.locate_leaf_at_or_before(&probe);
            let mut inner = leaf.inner.write();
            if !leaf.covers_probe(&inner, &probe) {
                continue;
            }
            let idx = inner
                .keys
                .binary_search_by(|k| probe.cmp(k.as_ref()).reverse())
                .ok()?;
            let out = f(&mut inner.chains[idx]);
            let pruned = if prune_if_empty && inner.chains[idx].is_empty() {
                inner.keys.remove(idx);
                inner.chains.remove(idx);
                self.len.fetch_sub(1, AtomicOrdering::Relaxed);
                true
            } else {
                false
            };
            return Some((out, pruned));
        }
    }

    pub(crate) fn remove_key(&self, key: &SortableIndexKey) -> bool {
        let probe = IndexKeyProbe::new(key);
        loop {
            let leaf = self.locate_leaf_at_or_before(&probe);
            let mut inner = leaf.inner.write();
            if !leaf.covers_probe(&inner, &probe) {
                continue;
            }
            let Ok(idx) = inner
                .keys
                .binary_search_by(|k| probe.cmp(k.as_ref()).reverse())
            else {
                return false;
            };
            inner.keys.remove(idx);
            inner.chains.remove(idx);
            self.len.fetch_sub(1, AtomicOrdering::Relaxed);
            return true;
        }
    }

    pub fn clear(&self) {
        let old_first;
        let old_leaves: Vec<Arc<IndexLeaf<A>>> = {
            let mut dir = self.dir.write();
            let leaves: Vec<_> = dir.values().cloned().collect();
            dir.clear();
            let initial = Arc::new(IndexLeaf::new_in(None, None, self.alloc.clone()));
            old_first = self.first_leaf.swap(initial.clone());
            self.tail.store(initial);
            leaves
        };
        {
            let mut inner = old_first.inner.write();
            inner.cleared = true;
            inner.keys.clear();
            inner.chains.clear();
        }
        for leaf in old_leaves {
            let mut inner = leaf.inner.write();
            inner.cleared = true;
            inner.keys.clear();
            inner.chains.clear();
        }
        self.len.store(0, AtomicOrdering::Relaxed);
    }

    /// Right-edge append split: leaves all existing keys in `left` untouched and creates
    /// a new empty rightmost leaf starting at `split_key`.
    fn split_leaf_at_right_edge(
        &self,
        left: &mut IndexLeafInner<A>,
        split_key: Arc<SortableIndexKey>,
    ) -> Arc<IndexLeaf<A>> {
        debug_assert!(left.high_key.is_none());
        left.high_key = Some(split_key.clone());
        let right_leaf = Arc::new(IndexLeaf::new_in(
            Some(split_key.clone()),
            None,
            self.alloc.clone(),
        ));
        let mut dir = self.dir.write();
        dir.insert(IndexDirKey(split_key), right_leaf.clone());
        self.tail.store(right_leaf.clone());
        drop(dir);
        right_leaf
    }

    fn split_leaf(
        &self,
        left: &mut IndexLeafInner<A>,
    ) -> Result<Arc<IndexLeaf<A>>, TryReserveError> {
        let split_at = INDEX_LEAF_SPLIT_AT.min(left.keys.len() / 2);
        let right_count = left.keys.len() - split_at;
        let mut right_keys = AllocVec::new_in(self.alloc.clone());
        let mut right_chains = AllocVec::new_in(self.alloc.clone());
        right_keys
            .try_reserve(right_count)
            .map_err(|_| TryReserveError)?;
        right_chains
            .try_reserve(right_count)
            .map_err(|_| TryReserveError)?;

        let split_key = left.keys[split_at].clone();
        right_keys.extend(left.keys.drain(split_at..));
        right_chains.extend(left.chains.drain(split_at..));

        let old_high = left.high_key.take();
        left.high_key = Some(split_key.clone());

        let right_leaf = Arc::new(IndexLeaf {
            low_key: Some(split_key.clone()),
            inner: RwLock::new(IndexLeafInner {
                high_key: old_high.clone(),
                cleared: false,
                keys: right_keys,
                chains: right_chains,
            }),
        });

        let mut dir = self.dir.write();
        dir.insert(IndexDirKey(split_key), right_leaf.clone());
        if old_high.is_none() {
            self.tail.store(right_leaf.clone());
        }
        drop(dir);

        Ok(right_leaf)
    }

    pub fn get(self: &Arc<Self>, key: &SortableIndexKey) -> Option<IndexRowEntry<A>> {
        let probe = IndexKeyProbe::new(key);
        let tail = self.tail.load();
        if tail
            .low_key
            .as_ref()
            .is_none_or(|lk| probe.cmp(lk.as_ref()) != Ordering::Less)
        {
            let inner = tail.inner.read();
            if tail.covers_probe(&inner, &probe) {
                let idx = inner
                    .keys
                    .binary_search_by(|k| probe.cmp(k.as_ref()).reverse())
                    .ok()?;
                let found_key = inner.keys[idx].clone();
                drop(inner);
                return Some(IndexRowEntry {
                    key: found_key.clone(),
                    value: IndexRowValue {
                        index: self.clone(),
                        leaf: Arc::clone(&tail),
                        key: found_key,
                    },
                });
            }
        }
        loop {
            let leaf = self.locate_leaf_at_or_before(&probe);
            let inner = leaf.inner.read();
            if !leaf.covers_probe(&inner, &probe) {
                continue;
            }
            let idx = inner
                .keys
                .binary_search_by(|k| probe.cmp(k.as_ref()).reverse())
                .ok()?;
            let found_key = inner.keys[idx].clone();
            drop(inner);
            return Some(IndexRowEntry {
                key: found_key.clone(),
                value: IndexRowValue {
                    index: self.clone(),
                    leaf,
                    key: found_key,
                },
            });
        }
    }

    pub fn insert(
        &self,
        key: Arc<SortableIndexKey>,
        versions: crate::mvcc::database::RowVersions<A>,
    ) {
        let chain = versions.read().clone();
        let _ = self.with_key_write_or_insert::<(), TryReserveError>(key, None, |slot, _| {
            *slot = chain.clone();
            Ok(())
        });
    }

    pub fn back(self: &Arc<Self>) -> Option<IndexRowEntry<A>> {
        self.range_directed(
            Bound::Unbounded,
            Bound::Unbounded,
            IterationDirection::Backwards,
        )
        .next()
    }

    pub fn iter(self: &Arc<Self>) -> IndexRangeIter<A> {
        self.range_directed(
            Bound::Unbounded,
            Bound::Unbounded,
            IterationDirection::Forwards,
        )
    }

    pub fn range_directed(
        self: &Arc<Self>,
        start: Bound<Arc<SortableIndexKey>>,
        end: Bound<Arc<SortableIndexKey>>,
        dir: IterationDirection,
    ) -> IndexRangeIter<A> {
        IndexRangeIter::new(self.clone(), start, end, dir)
    }

    /// Loads the next non-empty leaf's keys in ascending order within `(start, end)`.
    #[allow(clippy::type_complexity)]
    fn load_leaf_keys_forward(
        &self,
        start: &Bound<Arc<SortableIndexKey>>,
        end: &Bound<Arc<SortableIndexKey>>,
        next_leaf_low: Option<&Arc<SortableIndexKey>>,
    ) -> Option<(
        Arc<IndexLeaf<A>>,
        SmallVec<[Arc<SortableIndexKey>; INDEX_LEAF_MAX_KEYS]>,
        Option<Arc<SortableIndexKey>>,
    )> {
        let mut cursor_low: Option<Arc<SortableIndexKey>> = next_leaf_low.cloned();
        let mut started_from_bound = next_leaf_low.is_none();
        loop {
            if let Some(ref low) = cursor_low {
                if !key_within_upper(low.as_ref(), end) {
                    return None;
                }
            }
            let leaf = if let Some(ref low) = cursor_low {
                self.locate_leaf_at_or_before(low.as_ref())
            } else {
                match start {
                    Bound::Unbounded => self.first_leaf.load_full(),
                    Bound::Included(k) => self.locate_leaf_strictly_before(k.as_ref()),
                    Bound::Excluded(k) => self.locate_leaf_at_or_before(k.as_ref()),
                }
            };
            let inner = leaf.inner.read();
            if inner.cleared {
                cursor_low = None;
                started_from_bound = true;
                continue;
            }
            if let Some(ref low) = cursor_low {
                if !leaf.covers_key(&inner, low.as_ref()) {
                    continue;
                }
            } else if started_from_bound {
                match start {
                    Bound::Included(k)
                        if inner
                            .high_key
                            .as_ref()
                            .is_some_and(|hk| hk.as_ref().cmp(k.as_ref()) == Ordering::Less) =>
                    {
                        continue;
                    }
                    Bound::Excluded(k)
                        if inner
                            .high_key
                            .as_ref()
                            .is_some_and(|hk| hk.as_ref().cmp(k.as_ref()) != Ordering::Greater) =>
                    {
                        continue;
                    }
                    _ => {}
                }
            }
            let high_key = inner.high_key.clone();
            let start_idx = if started_from_bound {
                match start {
                    Bound::Unbounded => 0,
                    Bound::Included(k) => inner
                        .keys
                        .partition_point(|x| x.as_ref().cmp(k.as_ref()) == Ordering::Less),
                    Bound::Excluded(k) => inner
                        .keys
                        .partition_point(|x| x.as_ref().cmp(k.as_ref()) != Ordering::Greater),
                }
            } else {
                0
            };
            let mut keys: SmallVec<[Arc<SortableIndexKey>; INDEX_LEAF_MAX_KEYS]> = SmallVec::new();
            let mut hit_end = false;
            for k in &inner.keys[start_idx..] {
                if !key_within_upper(k.as_ref(), end) {
                    hit_end = true;
                    break;
                }
                keys.push(k.clone());
            }
            drop(inner);
            if !keys.is_empty() {
                let next_low = if hit_end { None } else { high_key };
                return Some((leaf, keys, next_low));
            }
            if hit_end {
                return None;
            }
            match high_key {
                Some(hk) => {
                    cursor_low = Some(hk);
                    started_from_bound = false;
                }
                None => return None,
            }
        }
    }

    /// Loads the previous non-empty leaf's keys in ascending order within `(start, end)`.
    #[allow(clippy::type_complexity)]
    fn load_leaf_keys_backward(
        &self,
        start: &Bound<Arc<SortableIndexKey>>,
        end: &Bound<Arc<SortableIndexKey>>,
        prev_upper_exclusive: Option<&Arc<SortableIndexKey>>,
    ) -> Option<(
        Arc<IndexLeaf<A>>,
        SmallVec<[Arc<SortableIndexKey>; INDEX_LEAF_MAX_KEYS]>,
        Option<Arc<SortableIndexKey>>,
    )> {
        let mut upper_excl: Option<Arc<SortableIndexKey>> = prev_upper_exclusive.cloned();
        loop {
            if let Some(ref hi) = upper_excl {
                // Every key in the leaf before `hi` is strictly `< hi`.
                match start {
                    Bound::Included(lo) if hi.as_ref().cmp(lo.as_ref()) == Ordering::Less => {
                        return None;
                    }
                    Bound::Excluded(lo) if hi.as_ref().cmp(lo.as_ref()) != Ordering::Greater => {
                        return None;
                    }
                    _ => {}
                }
            }
            let leaf = if let Some(ref hi) = upper_excl {
                self.locate_leaf_strictly_before(hi.as_ref())
            } else {
                match end {
                    Bound::Unbounded => self.tail.load_full(),
                    Bound::Included(k) => self.locate_leaf_at_or_before(k.as_ref()),
                    Bound::Excluded(k) => self.locate_leaf_strictly_before(k.as_ref()),
                }
            };
            let inner = leaf.inner.read();
            if inner.cleared {
                upper_excl = None;
                continue;
            }
            if let Some(ref hi) = upper_excl {
                // If this leaf split concurrently, its new `high_key` is `< hi`; retry to get the rightmost piece.
                if inner
                    .high_key
                    .as_ref()
                    .is_some_and(|hk| hk.as_ref().cmp(hi.as_ref()) == Ordering::Less)
                {
                    continue;
                }
            } else {
                match end {
                    Bound::Unbounded if inner.high_key.is_some() => continue,
                    Bound::Included(k)
                        if inner
                            .high_key
                            .as_ref()
                            .is_some_and(|hk| hk.as_ref().cmp(k.as_ref()) != Ordering::Greater) =>
                    {
                        continue;
                    }
                    Bound::Excluded(k)
                        if inner
                            .high_key
                            .as_ref()
                            .is_some_and(|hk| hk.as_ref().cmp(k.as_ref()) == Ordering::Less) =>
                    {
                        continue;
                    }
                    _ => {}
                }
            }

            let low_key = leaf.low_key.clone();
            let end_idx = if upper_excl.is_some() {
                inner.keys.len()
            } else {
                match end {
                    Bound::Unbounded => inner.keys.len(),
                    Bound::Included(k) => inner
                        .keys
                        .partition_point(|x| x.as_ref().cmp(k.as_ref()) != Ordering::Greater),
                    Bound::Excluded(k) => inner
                        .keys
                        .partition_point(|x| x.as_ref().cmp(k.as_ref()) == Ordering::Less),
                }
            };
            let start_idx = match start {
                Bound::Unbounded => 0,
                Bound::Included(k) => inner.keys[..end_idx]
                    .partition_point(|x| x.as_ref().cmp(k.as_ref()) == Ordering::Less),
                Bound::Excluded(k) => inner.keys[..end_idx]
                    .partition_point(|x| x.as_ref().cmp(k.as_ref()) != Ordering::Greater),
            };
            let mut keys: SmallVec<[Arc<SortableIndexKey>; INDEX_LEAF_MAX_KEYS]> = SmallVec::new();
            for k in &inner.keys[start_idx..end_idx] {
                keys.push(k.clone());
            }
            drop(inner);
            if !keys.is_empty() {
                let next_upper = if start_idx > 0 { None } else { low_key };
                return Some((leaf, keys, next_upper));
            }
            if start_idx > 0 {
                return None;
            }
            match low_key {
                Some(lk) => upper_excl = Some(lk),
                None => return None,
            }
        }
    }
}

/// Handle to an index entry returned by `IndexRowsMap::get` / `iter` / `range_directed`.
#[derive(Clone, Debug)]
pub struct IndexRowEntry<A: ConcurrentAllocator = TursoAllocator> {
    key: Arc<SortableIndexKey>,
    value: IndexRowValue<A>,
}

impl<A: ConcurrentAllocator> IndexRowEntry<A> {
    #[inline(always)]
    pub fn key(&self) -> &Arc<SortableIndexKey> {
        &self.key
    }

    #[inline(always)]
    pub fn value(&self) -> &IndexRowValue<A> {
        &self.value
    }

    pub fn remove(&self) -> bool {
        self.value.index.remove_key(self.key.as_ref())
    }
}

/// Value handle for a single index key inside an `IndexLeaf`.
#[derive(Clone, Debug)]
pub struct IndexRowValue<A: ConcurrentAllocator = TursoAllocator> {
    index: Arc<IndexRowsMap<A>>,
    leaf: Arc<IndexLeaf<A>>,
    key: Arc<SortableIndexKey>,
}

impl<A: ConcurrentAllocator> IndexRowValue<A> {
    #[inline(always)]
    pub(crate) fn from_leaf(
        index: Arc<IndexRowsMap<A>>,
        leaf: Arc<IndexLeaf<A>>,
        key: Arc<SortableIndexKey>,
    ) -> Self {
        Self { index, leaf, key }
    }

    /// Acquires a read view of this key's version chain.
    #[inline]
    pub fn read(&self) -> IndexRowReadGuard<'_, A> {
        let inner = self.leaf.inner.read();
        if self.leaf.covers_key(&inner, self.key.as_ref()) {
            if let Some(idx) = inner.find_key_index(self.key.as_ref()) {
                let mapped = RwLockReadGuard::map(inner, |i| &i.chains[idx]);
                return IndexRowReadGuard::Borrowed(mapped);
            }
            return IndexRowReadGuard::Owned(<RowVersionChain<A> as TursoVecInExt<
                RowVersion,
                A,
            >>::new_in(self.index.alloc.clone()));
        }
        drop(inner);
        let probe = IndexKeyProbe::new(self.key.as_ref());
        let cloned = self
            .index
            .with_key_read(&probe, |chain| chain.clone())
            .unwrap_or_else(|| {
                <RowVersionChain<A> as TursoVecInExt<RowVersion, A>>::new_in(
                    self.index.alloc.clone(),
                )
            });
        IndexRowReadGuard::Owned(cloned)
    }

    /// Acquires a write guard on this key's version chain directly in its leaf.
    /// Intended for tests that mutate an entry obtained from `IndexRowsMap::iter`.
    pub fn write(&self) -> MappedRwLockWriteGuard<'_, RowVersionChain<A>> {
        let inner = self.leaf.inner.write();
        assert!(
            self.leaf.covers_key(&inner, self.key.as_ref()),
            "IndexRowValue::write called on a leaf that split concurrently"
        );
        let idx = inner
            .find_key_index(self.key.as_ref())
            .expect("IndexRowValue::write key missing from leaf");
        RwLockWriteGuard::map(inner, |i| &mut i.chains[idx])
    }

    /// Runs `f` with a read reference to the live version chain under the leaf read lock.
    #[inline]
    pub(crate) fn with_read<R>(&self, f: impl FnOnce(&RowVersionChain<A>) -> R) -> Option<R> {
        let inner = self.leaf.inner.read();
        if self.leaf.covers_key(&inner, self.key.as_ref()) {
            let idx = inner.find_key_index(self.key.as_ref())?;
            return Some(f(&inner.chains[idx]));
        }
        drop(inner);
        let probe = IndexKeyProbe::new(self.key.as_ref());
        self.index.with_key_read(&probe, f)
    }

    /// Runs `f` under the leaf write lock and removes the key atomically if empty and `prune` is set.
    /// Returns `Some((result, was_pruned))` if the key existed.
    #[inline]
    pub(crate) fn with_write_and_prune<R>(
        &self,
        prune: bool,
        f: impl FnOnce(&mut RowVersionChain<A>) -> R,
    ) -> Option<(R, bool)> {
        self.index
            .with_key_write_and_prune(self.key.as_ref(), Some(&self.leaf), prune, f)
    }
}

/// Read guard over an index key's version chain, dereferencing to `RowVersionChain<A>`.
pub enum IndexRowReadGuard<'a, A: ConcurrentAllocator = TursoAllocator> {
    Borrowed(MappedRwLockReadGuard<'a, RowVersionChain<A>>),
    Owned(RowVersionChain<A>),
}

impl<A: ConcurrentAllocator> Deref for IndexRowReadGuard<'_, A> {
    type Target = RowVersionChain<A>;

    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        match self {
            IndexRowReadGuard::Borrowed(guard) => guard,
            IndexRowReadGuard::Owned(chain) => chain,
        }
    }
}

impl<A: ConcurrentAllocator> std::fmt::Debug for IndexRowReadGuard<'_, A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&**self, f)
    }
}

/// Fast single-index ordered iterator used by cursors, GC, and checkpointing.
pub struct IndexRangeIter<A: ConcurrentAllocator = TursoAllocator> {
    index: Arc<IndexRowsMap<A>>,
    dir: IterationDirection,
    start: Bound<Arc<SortableIndexKey>>,
    end: Bound<Arc<SortableIndexKey>>,
    next_cursor_key: Option<Arc<SortableIndexKey>>,
    buf_leaf: Option<Arc<IndexLeaf<A>>>,
    buf_keys: SmallVec<[Arc<SortableIndexKey>; INDEX_LEAF_MAX_KEYS]>,
    buf_pos: usize,
    exhausted: bool,
}

impl<A: ConcurrentAllocator> IndexRangeIter<A> {
    fn new(
        index: Arc<IndexRowsMap<A>>,
        start: Bound<Arc<SortableIndexKey>>,
        end: Bound<Arc<SortableIndexKey>>,
        dir: IterationDirection,
    ) -> Self {
        Self {
            index,
            dir,
            start,
            end,
            next_cursor_key: None,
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
                let Some((leaf, keys, next_low)) = self.index.load_leaf_keys_forward(
                    &self.start,
                    &self.end,
                    self.next_cursor_key.as_ref(),
                ) else {
                    self.exhausted = true;
                    return false;
                };
                self.buf_leaf = Some(leaf);
                self.buf_keys = keys;
                self.buf_pos = 0;
                match next_low {
                    Some(k) => self.next_cursor_key = Some(k),
                    None => self.exhausted = true,
                }
                true
            }
            IterationDirection::Backwards => {
                let Some((leaf, mut keys, prev_upper)) = self.index.load_leaf_keys_backward(
                    &self.start,
                    &self.end,
                    self.next_cursor_key.as_ref(),
                ) else {
                    self.exhausted = true;
                    return false;
                };
                keys.reverse();
                self.buf_leaf = Some(leaf);
                self.buf_keys = keys;
                self.buf_pos = 0;
                match prev_upper {
                    Some(k) => self.next_cursor_key = Some(k),
                    None => self.exhausted = true,
                }
                true
            }
        }
    }
}

impl<A: ConcurrentAllocator> Iterator for IndexRangeIter<A> {
    type Item = IndexRowEntry<A>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.buf_pos >= self.buf_keys.len() && !self.refill() {
            return None;
        }
        let key = self.buf_keys[self.buf_pos].clone();
        self.buf_pos += 1;
        let leaf = self.buf_leaf.as_ref().unwrap().clone();
        Some(IndexRowEntry {
            key: key.clone(),
            value: IndexRowValue {
                index: self.index.clone(),
                leaf,
                key,
            },
        })
    }
}

#[inline(always)]
fn reserve_leaf_one<A: ConcurrentAllocator>(
    inner: &mut IndexLeafInner<A>,
) -> Result<(), TryReserveError> {
    inner.keys.try_reserve(1).map_err(|_| TryReserveError)?;
    inner.chains.try_reserve(1).map_err(|_| TryReserveError)?;
    Ok(())
}

#[inline(always)]
fn key_within_upper(k: &SortableIndexKey, end: &Bound<Arc<SortableIndexKey>>) -> bool {
    match end {
        Bound::Included(hi) => k.cmp(hi.as_ref()) != Ordering::Greater,
        Bound::Excluded(hi) => k.cmp(hi.as_ref()) == Ordering::Less,
        Bound::Unbounded => true,
    }
}
