use super::{
    MVTableId, RowID, RowKey, RowVersion, RowVersionAllocator, RowVersionChain, RowVersions,
};
use crate::alloc::{ConcurrentAllocator, TryReserveError, TursoAllocator, TursoVecInExt};
use crate::skiplist::comparator::BasicComparator;
use crate::skiplist::SkipMap;
use crate::sync::atomic::{AtomicU64, Ordering};
use crate::sync::{Arc, ArcRwLockWriteGuard, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak};
use crate::translate::plan::IterationDirection;
use crossbeam_epoch::{self as epoch, Atomic, Owned};
use std::cell::Cell;
use std::marker::PhantomData;
use std::ops::{Bound, Deref, DerefMut};

#[cfg(not(nightly))]
use allocator_api2::vec::Vec as AllocVec;
#[cfg(nightly)]
use std::vec::Vec as AllocVec;

/// The most rows that one leaf holds.
const LEAF_MAX_ROWS: usize = 128;

crate::thread::thread_local! {
    /// The number of leaf read locks that this thread holds through a [`LeafRead`].
    static LEAF_READS: Cell<usize> = const { Cell::new(0) };
}

/// The version chains of all table rows, by table and then by rowid.
#[derive(Debug)]
pub struct TableRowStore<A: ConcurrentAllocator = TursoAllocator> {
    tables: SkipMap<MVTableId, Arc<TableRows<A>>, BasicComparator, A>,
    alloc: A,
}

impl<A: ConcurrentAllocator> TableRowStore<A> {
    pub fn new_in(alloc: A) -> Self {
        Self {
            tables: SkipMap::new_in(alloc.clone()),
            alloc,
        }
    }

    pub fn get(&self, id: &RowID) -> Option<TableRowEntry<A>> {
        self.range((Bound::Included(id.clone()), Bound::Included(id.clone())))
            .next()
    }

    /// Locks the version chain of the row `id` for reading.
    pub fn read(&self, id: &RowID) -> Option<TableChainRead<A>> {
        let rowid = id.row_id.to_int_or_panic();
        let pin = epoch::pin();
        let table: *const TableRows<A> = &**self.tables.get_in(&id.table_id, &pin)?;
        // Safety: the map drops a table only after the pins of the time when it removed the
        // table end, and the returned guard keeps `pin`.
        unsafe { (*table).read(rowid, Keep::Pin(pin)) }
    }

    /// Locks the version chain of the row `id` for writing.
    pub fn write(&self, id: &RowID) -> Option<TableChainWrite<A>> {
        let rowid = id.row_id.to_int_or_panic();
        let pin = epoch::pin();
        let table: *const TableRows<A> = &**self.tables.get_in(&id.table_id, &pin)?;
        // Safety: see `read`.
        unsafe { (*table).write(rowid, Keep::Pin(pin)) }.ok()
    }

    /// Locks the version chain of the row `id` for writing, and creates an empty chain if the
    /// row has none.
    #[turso_macros::allocation_site(crate::alloc::MvStoreAllocationSite::TableRowsEntry)]
    pub fn write_or_insert(&self, id: &RowID) -> Result<TableChainWrite<A>, TryReserveError> {
        let rowid = id.row_id.to_int_or_panic();
        let pin = epoch::pin();
        match self.tables.get_in(&id.table_id, &pin) {
            Some(table) => {
                let table: *const TableRows<A> = &**table;
                // Safety: see `read`.
                unsafe { (*table).write_or_insert(rowid, Keep::Pin(pin)) }
            }
            None => {
                drop(pin);
                let table = self.get_or_create_table(id.table_id)?;
                let rows: *const TableRows<A> = &*table;
                let keep = Keep::Table {
                    _table: table,
                    pin: epoch::pin(),
                };
                // Safety: the returned guard keeps the table.
                unsafe { (*rows).write_or_insert(rowid, keep) }
            }
        }
    }

    /// Removes the row `id` if its version chain is empty.
    #[cfg(test)]
    pub(super) fn remove_if_empty(&self, id: &RowID) {
        let rowid = id.row_id.to_int_or_panic();
        if let Some(table) = self.tables.get_in(&id.table_id, &epoch::pin()) {
            table.remove_if_empty(rowid, None);
        }
    }

    /// Removes the row of `entry` if its version chain is empty. It first tries the leaf where
    /// the scan found the row, so that it does not search the directory.
    pub(super) fn remove_entry_if_empty(&self, entry: &TableRowEntry<A>) {
        let ChainHandle::Table { leaf, rowid, .. } = &entry.value else {
            unreachable!("a table row has a table handle");
        };
        if let Some(table) = self.tables.get_in(&entry.key.table_id, &epoch::pin()) {
            table.remove_if_empty(*rowid, Some(leaf));
        }
    }

    pub(super) fn remove_table(&self, table_id: MVTableId) {
        self.tables.remove(&table_id);
    }

    pub fn clear(&self) {
        self.tables.clear();
    }

    pub fn len(&self) -> usize {
        self.tables.iter().map(|table| table.value().len()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.iter().next().is_none()
    }

    pub fn iter(&self) -> impl Iterator<Item = TableRowEntry<A>> {
        self.range((Bound::Unbounded, Bound::Unbounded))
    }

    pub fn range(
        &self,
        (start, end): (Bound<RowID>, Bound<RowID>),
    ) -> impl Iterator<Item = TableRowEntry<A>> {
        fn table_bound(bound: &Bound<RowID>) -> Bound<MVTableId> {
            match bound {
                Bound::Included(id) | Bound::Excluded(id) => Bound::Included(id.table_id),
                Bound::Unbounded => Bound::Unbounded,
            }
        }
        fn rowid_bound(bound: &Bound<RowID>, table_id: MVTableId) -> Bound<i64> {
            match bound {
                Bound::Included(id) if id.table_id == table_id => {
                    Bound::Included(id.row_id.to_int_or_panic())
                }
                Bound::Excluded(id) if id.table_id == table_id => {
                    Bound::Excluded(id.row_id.to_int_or_panic())
                }
                _ => Bound::Unbounded,
            }
        }
        let tables: Vec<_> = self
            .tables
            .range((table_bound(&start), table_bound(&end)))
            .map(|table| (*table.key(), table.value().clone()))
            .collect();
        tables.into_iter().flat_map(move |(table_id, table)| {
            let (start, end) = (rowid_bound(&start, table_id), rowid_bound(&end, table_id));
            TableRowIter::new(table_id, table, start, end, IterationDirection::Forwards)
        })
    }

    /// The rows of each table, from its last rowid to its first. When the caller removes each
    /// row that it gets, the row is the last one of its leaf, so no other row moves.
    pub(super) fn iter_backwards(&self) -> impl Iterator<Item = TableRowEntry<A>> {
        let tables: Vec<_> = self
            .tables
            .iter()
            .map(|table| (*table.key(), table.value().clone()))
            .collect();
        tables.into_iter().flat_map(|(table_id, table)| {
            TableRowIter::new(
                table_id,
                table,
                Bound::Unbounded,
                Bound::Unbounded,
                IterationDirection::Backwards,
            )
        })
    }

    /// The rows of one table, in `dir`. It also returns each row that is inserted ahead of it
    /// while it runs. For a table that has no rows in the store, it returns no rows and does
    /// not create the table, so that a read does not allocate.
    pub(in crate::mvcc) fn table_range(
        &self,
        table_id: MVTableId,
        start: Bound<i64>,
        end: Bound<i64>,
        dir: IterationDirection,
    ) -> impl Iterator<Item = TableRowEntry<A>> + Send + Sync {
        self.table(table_id)
            .into_iter()
            .flat_map(move |table| TableRowIter::new(table_id, table, start, end, dir))
    }

    /// The last key of the table of the first key in `bounds`.
    pub(super) fn last_key_of_first_table(
        &self,
        bounds: (Bound<RowID>, Bound<RowID>),
    ) -> Option<RowID> {
        let first = self.range(bounds).next()?;
        let Some(table) = self.table(first.key.table_id) else {
            return Some(first.key);
        };
        let last = TableRowIter::new(
            first.key.table_id,
            table,
            Bound::Unbounded,
            Bound::Unbounded,
            IterationDirection::Backwards,
        )
        .next();
        Some(last.map_or(first.key, |last| last.key))
    }

    fn table(&self, table_id: MVTableId) -> Option<Arc<TableRows<A>>> {
        self.tables.get_in(&table_id, &epoch::pin()).cloned()
    }

    fn get_or_create_table(
        &self,
        table_id: MVTableId,
    ) -> Result<Arc<TableRows<A>>, TryReserveError> {
        if let Some(table) = self.table(table_id) {
            return Ok(table);
        }
        let table = TableRows::try_new_in(self.alloc.clone())?;
        let table = self.tables.try_get_or_insert(table_id, table)?;
        Ok(table.value().clone())
    }
}

#[derive(Debug)]
pub struct TableRowEntry<A: ConcurrentAllocator = TursoAllocator> {
    key: RowID,
    value: ChainHandle<A>,
}

impl<A: ConcurrentAllocator> TableRowEntry<A> {
    pub fn key(&self) -> &RowID {
        &self.key
    }

    pub fn value(&self) -> &ChainHandle<A> {
        &self.value
    }

    pub(in crate::mvcc) fn into_parts(self) -> (RowID, ChainHandle<A>) {
        (self.key, self.value)
    }
}

/// Refers to the version chain of a table row or of an index entry.
#[derive(Clone, Debug)]
pub enum ChainHandle<A: ConcurrentAllocator = TursoAllocator> {
    Table {
        /// The leaf that held the row when this handle was made.
        leaf: LeafLock<A>,
        rowid: i64,
        /// The position of the row in `leaf` when this handle was made.
        index: usize,
    },
    Index(RowVersions<A>),
}

impl<A: ConcurrentAllocator> ChainHandle<A> {
    /// Locks the chain for reading. A row that GC removed has no versions.
    pub fn read(&self) -> ChainRead<'_, A> {
        match self {
            Self::Table { leaf, rowid, index } => TableRows::read_from(leaf, *rowid, *index)
                .map_or(ChainRead::Removed, ChainRead::Table),
            Self::Index(versions) => ChainRead::Index(versions.read()),
        }
    }

    /// Locks the chain for writing. It is None for a row that GC removed.
    pub fn write(&self) -> Option<ChainWrite<'_, A>> {
        match self {
            Self::Table { leaf, rowid, index } => {
                TableRows::write_from(leaf, *rowid, *index).map(ChainWrite::Table)
            }
            Self::Index(versions) => Some(ChainWrite::Index(versions.write())),
        }
    }
}

pub enum ChainRead<'a, A: ConcurrentAllocator = TursoAllocator> {
    Table(TableChainRead<'a, A>),
    Index(RwLockReadGuard<'a, RowVersionChain<A>>),
    Removed,
}

impl<A: ConcurrentAllocator> Deref for ChainRead<'_, A> {
    type Target = [RowVersion];

    fn deref(&self) -> &[RowVersion] {
        match self {
            Self::Table(versions) => versions,
            Self::Index(versions) => versions,
            Self::Removed => &[],
        }
    }
}

pub enum ChainWrite<'a, A: ConcurrentAllocator = TursoAllocator> {
    Table(TableChainWrite<'a, A>),
    Index(RwLockWriteGuard<'a, RowVersionChain<A>>),
}

impl<A: ConcurrentAllocator> Deref for ChainWrite<'_, A> {
    type Target = RowVersionChain<A>;

    fn deref(&self) -> &RowVersionChain<A> {
        match self {
            Self::Table(versions) => versions,
            Self::Index(versions) => versions,
        }
    }
}

impl<A: ConcurrentAllocator> DerefMut for ChainWrite<'_, A> {
    fn deref_mut(&mut self) -> &mut RowVersionChain<A> {
        match self {
            Self::Table(versions) => versions,
            Self::Index(versions) => versions,
        }
    }
}

/// The version chain of a table row, locked for reading. It holds the read lock of its leaf.
/// The thread that holds it can lock other rows, but must not add or remove a row, because
/// that waits for the write lock of a leaf.
pub struct TableChainRead<'a, A: ConcurrentAllocator = TursoAllocator> {
    // Rust drops the fields in order, so the row unlocks before its leaf.
    versions: RwLockReadGuard<'static, RowVersionChain<A>>,
    _leaf: LeafRead<'a, A>,
}

impl<'a, A: ConcurrentAllocator> TableChainRead<'a, A> {
    fn new(leaf: LeafRead<'a, A>, index: usize) -> Self {
        Self {
            versions: leaf.row_lock(index).read(),
            _leaf: leaf,
        }
    }
}

impl<A: ConcurrentAllocator> Deref for TableChainRead<'_, A> {
    type Target = RowVersionChain<A>;

    fn deref(&self) -> &RowVersionChain<A> {
        &self.versions
    }
}

/// The version chain of a table row, locked for writing. See [`TableChainRead`].
pub struct TableChainWrite<'a, A: ConcurrentAllocator = TursoAllocator> {
    // Rust drops the fields in order, so the row unlocks before its leaf.
    versions: RwLockWriteGuard<'static, RowVersionChain<A>>,
    leaf: LeafRead<'a, A>,
    index: usize,
}

impl<'a, A: ConcurrentAllocator> TableChainWrite<'a, A> {
    fn new(leaf: LeafRead<'a, A>, index: usize) -> Self {
        Self {
            versions: leaf.row_lock(index).write(),
            leaf,
            index,
        }
    }

    pub(crate) fn handle(&self) -> ChainHandle<A> {
        ChainHandle::Table {
            leaf: Arc::clone(self.leaf.lock),
            rowid: self.leaf.rowids[self.index],
            index: self.index,
        }
    }
}

impl<A: ConcurrentAllocator> Deref for TableChainWrite<'_, A> {
    type Target = RowVersionChain<A>;

    fn deref(&self) -> &RowVersionChain<A> {
        &self.versions
    }
}

impl<A: ConcurrentAllocator> DerefMut for TableChainWrite<'_, A> {
    fn deref_mut(&mut self) -> &mut RowVersionChain<A> {
        &mut self.versions
    }
}

/// A read lock of a leaf, which keeps its rows in place.
///
/// A parking_lot read lock waits for a writer that waits, so a thread that locks a leaf twice
/// while a split waits for it would wait for itself. A thread that already holds a leaf read
/// lock takes the next one recursively, which does not wait for writers that wait. Its first
/// one waits for them, so that writers do not starve. The count of the locks is per thread,
/// so the lock cannot go to another thread.
struct LeafRead<'a, A: ConcurrentAllocator> {
    // Rust drops the fields in order, so the leaf unlocks before `keep` lets go of it.
    guard: RwLockReadGuard<'a, Leaf<A>>,
    lock: &'a LeafLock<A>,
    _keep: Keep<A>,
    _not_send: PhantomData<*const ()>,
}

/// What keeps the leaf of a [`LeafRead`] in memory.
enum Keep<A: ConcurrentAllocator> {
    /// The caller holds the `Arc` of the leaf.
    Caller,
    /// The leaf was in the table when this pin began. The directory and `last_leaf` drop a
    /// leaf only after the pins of the time when they removed it end, so no thread writes to
    /// the counter of the `Arc` of the leaf. The table must stay in memory as long as the pin.
    Pin(epoch::Guard),
    /// As `Pin`, for a table that only this `Arc` can keep.
    Table {
        _table: Arc<TableRows<A>>,
        pin: epoch::Guard,
    },
}

impl<'a, A: ConcurrentAllocator> LeafRead<'a, A> {
    /// Read-locks the leaf `lock`, which `keep` keeps in memory.
    fn new(lock: &'a LeafLock<A>, keep: Keep<A>) -> Self {
        let held = LEAF_READS.with(|reads| reads.replace(reads.get() + 1));
        let guard = if held > 0 {
            lock.read_recursive()
        } else {
            lock.read()
        };
        Self {
            guard,
            lock,
            _keep: keep,
            _not_send: PhantomData,
        }
    }

    /// The lock of the row at `index`.
    fn row_lock(&self, index: usize) -> &'static RwLock<RowVersionChain<A>> {
        let lock: *const RwLock<RowVersionChain<A>> = &self.chains[index];
        // Safety: only a holder of the write lock of the leaf moves or drops its row locks.
        // The caller keeps this read lock until after it unlocks the row.
        unsafe { &*lock }
    }
}

impl<A: ConcurrentAllocator> Deref for LeafRead<'_, A> {
    type Target = Leaf<A>;

    fn deref(&self) -> &Leaf<A> {
        &self.guard
    }
}

impl<A: ConcurrentAllocator> Drop for LeafRead<'_, A> {
    fn drop(&mut self) {
        LEAF_READS.with(|reads| reads.set(reads.get() - 1));
    }
}

struct TableRowIter<A: ConcurrentAllocator> {
    table_id: MVTableId,
    table: Arc<TableRows<A>>,
    /// The leaf of the last row.
    leaf: Option<LeafLock<A>>,
    /// A copy of the rows of `leaf`, which the iterator makes at its second row in the leaf.
    copy: Option<LeafCopy>,
    /// The position of the last row in its leaf, and its rowid.
    last_row: Option<(usize, i64)>,
    /// The first and last rowid that are left, or None at the end.
    rest: Option<(i64, i64)>,
    dir: IterationDirection,
}

/// The rows of a leaf at one count of its changes. While the count stays the same, a step
/// of the iterator reads the copy and does not lock the leaf.
struct LeafCopy {
    changes: Arc<AtomicU64>,
    seen: u64,
    /// False if the leaf changed since the last copy, and so `rowids` is old.
    copied: bool,
    low: i64,
    high: Option<i64>,
    unlinked: bool,
    rowids: Vec<i64>,
}

/// The row that a step of the iterator found, and the bounds of the leaf where it looked.
struct Step {
    next: Option<(usize, i64)>,
    low: i64,
    high: Option<i64>,
}

impl<A: ConcurrentAllocator> TableRowIter<A> {
    fn new(
        table_id: MVTableId,
        table: Arc<TableRows<A>>,
        start: Bound<i64>,
        end: Bound<i64>,
        dir: IterationDirection,
    ) -> Self {
        let first = match start {
            Bound::Included(rowid) => Some(rowid),
            Bound::Excluded(rowid) => rowid.checked_add(1),
            Bound::Unbounded => Some(i64::MIN),
        };
        let last = match end {
            Bound::Included(rowid) => Some(rowid),
            Bound::Excluded(rowid) => rowid.checked_sub(1),
            Bound::Unbounded => Some(i64::MAX),
        };
        Self {
            table_id,
            table,
            leaf: None,
            copy: None,
            last_row: None,
            rest: first.zip(last),
            dir,
        }
    }

    /// A step in the copy of the leaf of the last row, if no thread changed the leaf since the
    /// copy and the leaf covers `from`.
    fn step_in_copy(&self, first: i64, last: i64, from: i64) -> Option<Step> {
        let copy = self.copy.as_ref().filter(|copy| copy.copied)?;
        let covers = !copy.unlinked && from >= copy.low && copy.high.is_none_or(|high| from < high);
        if !covers || copy.changes.load(Ordering::Acquire) != copy.seen {
            return None;
        }
        Some(Step {
            next: self.next_row(&copy.rowids, first, last),
            low: copy.low,
            high: copy.high,
        })
    }

    /// A step under the read lock of the leaf that `from` belongs to.
    fn step_in_leaf(&mut self, first: i64, last: i64, from: i64) -> Step {
        // The lock of the leaf of the last row goes before the lookup of another leaf, which
        // can be to the left of it.
        let same_leaf = self
            .leaf
            .as_ref()
            .map(|lock| LeafRead::new(lock, Keep::Caller))
            .filter(|leaf| leaf.covers(from));
        let moved = same_leaf.is_none();
        let leaf = same_leaf.unwrap_or_else(|| {
            // Safety: `self.table` keeps the table until after the leaf unlocks.
            unsafe { self.table.read_leaf(from, Keep::Pin(epoch::pin())) }
        });
        let step = Step {
            next: self.next_row(&leaf.rowids, first, last),
            low: leaf.low,
            high: leaf.high,
        };
        if moved {
            let lock = Arc::clone(leaf.lock);
            drop(leaf);
            self.leaf = Some(lock);
            self.copy = None;
        } else {
            let changes = leaf.changes.load(Ordering::Acquire);
            match &mut self.copy {
                // A leaf that changed since the last step, such as one where the caller
                // removes each row, would make a new copy at each step. The iterator copies it
                // again only after a step with no change.
                Some(copy) if copy.seen != changes => {
                    copy.seen = changes;
                    copy.copied = false;
                }
                copy => {
                    let copy = copy.get_or_insert_with(|| LeafCopy {
                        changes: Arc::clone(&leaf.changes),
                        seen: 0,
                        copied: false,
                        low: 0,
                        high: None,
                        unlinked: false,
                        rowids: Vec::new(),
                    });
                    copy.seen = changes;
                    copy.copied = true;
                    copy.low = leaf.low;
                    copy.high = leaf.high;
                    copy.unlinked = leaf.unlinked;
                    copy.rowids.clear();
                    copy.rowids.extend_from_slice(&leaf.rowids);
                }
            }
        }
        step
    }

    /// The next row in `rowids` from `first` up to `last`, in the direction of the iterator.
    fn next_row(&self, rowids: &[i64], first: i64, last: i64) -> Option<(usize, i64)> {
        // The row after the last one is next to it, if no row was added or removed before it.
        let last_row = self
            .last_row
            .filter(|(index, rowid)| rowids.get(*index) == Some(rowid));
        let index = match (self.dir, last_row) {
            (IterationDirection::Forwards, Some((index, _))) => Some(index + 1),
            (IterationDirection::Backwards, Some((index, _))) => index.checked_sub(1),
            (IterationDirection::Forwards, None) => {
                Some(rowids.partition_point(|rowid| *rowid < first))
            }
            (IterationDirection::Backwards, None) => rowids
                .partition_point(|rowid| *rowid <= last)
                .checked_sub(1),
        };
        index
            .and_then(|index| Some((index, *rowids.get(index)?)))
            .filter(|(_, rowid)| (first..=last).contains(rowid))
    }
}

impl<A: ConcurrentAllocator> Iterator for TableRowIter<A> {
    type Item = TableRowEntry<A>;

    fn next(&mut self) -> Option<TableRowEntry<A>> {
        loop {
            let (first, last) = self.rest.filter(|(first, last)| first <= last)?;
            let from = match self.dir {
                IterationDirection::Forwards => first,
                IterationDirection::Backwards => last,
            };
            let step = match self.step_in_copy(first, last, from) {
                Some(step) => step,
                None => self.step_in_leaf(first, last, from),
            };
            self.rest = match (self.dir, step.next) {
                (IterationDirection::Forwards, Some((_, rowid))) => {
                    rowid.checked_add(1).map(|first| (first, last))
                }
                (IterationDirection::Forwards, None) => step.high.map(|first| (first, last)),
                (IterationDirection::Backwards, Some((_, rowid))) => {
                    rowid.checked_sub(1).map(|last| (first, last))
                }
                (IterationDirection::Backwards, None) => {
                    step.low.checked_sub(1).map(|last| (first, last))
                }
            };
            self.last_row = step.next;
            if let Some((index, rowid)) = step.next {
                return Some(TableRowEntry {
                    key: RowID::new(self.table_id, RowKey::Int(rowid)),
                    value: ChainHandle::Table {
                        leaf: self.leaf.clone().expect("the iterator locked a leaf"),
                        rowid,
                        index,
                    },
                });
            }
        }
    }
}

/// The version chains of the rows of one table. It is a B-tree of two levels: a directory of
/// leaves, and leaves of up to [`LEAF_MAX_ROWS`] rows.
///
/// The leaves have no lock order. A thread that holds a row can read-lock any other leaf, and
/// its second leaf read lock is recursive (see [`LeafRead`]). A thread that holds a row must not
/// add or remove a row (see [`TableChainRead`]). The removal of an empty leaf write-locks the
/// leaf to its left and only tries to lock the empty leaf, so it does not wait for a leaf while
/// it holds another.
#[derive(Debug)]
struct TableRows<A: ConcurrentAllocator = TursoAllocator> {
    /// Each leaf, by its `low`. One leaf has `low` at `i64::MIN`, so each rowid has a leaf.
    directory: SkipMap<i64, LeafLock<A>, BasicComparator, A>,
    /// A copy of the last leaf of the directory, which an append finds with no search. It is
    /// never null.
    last_leaf: Atomic<LastLeaf<A>>,
    alloc: A,
}

#[derive(Debug)]
struct LastLeaf<A: ConcurrentAllocator> {
    low: i64,
    leaf: LeafLock<A>,
}

impl<A: ConcurrentAllocator> TableRows<A> {
    fn try_new_in(alloc: A) -> Result<Arc<Self>, TryReserveError> {
        let table = Arc::new_cyclic(|table| {
            let leaf = Arc::new(RwLock::new(Leaf {
                low: i64::MIN,
                high: None,
                unlinked: false,
                changes: Arc::new(AtomicU64::new(0)),
                table: table.clone(),
                rowids: AllocVec::new_in(alloc.clone()),
                chains: AllocVec::new_in(alloc.clone()),
            }));
            Self {
                directory: SkipMap::new_in(alloc.clone()),
                last_leaf: Atomic::new(LastLeaf {
                    low: i64::MIN,
                    leaf,
                }),
                alloc,
            }
        });
        let leaf = table.last_leaf(&epoch::pin()).leaf.clone();
        table.directory.try_insert(i64::MIN, leaf)?;
        Ok(table)
    }

    fn last_leaf<'g>(&self, pin: &'g epoch::Guard) -> &'g LastLeaf<A> {
        // Safety: `last_leaf` is never null, and drops a value only after the pins of the
        // time when it replaced the value end.
        unsafe { self.last_leaf.load(Ordering::Acquire, pin).deref() }
    }

    fn set_last_leaf(&self, low: i64, leaf: LeafLock<A>) {
        let pin = epoch::pin();
        let old = self
            .last_leaf
            .swap(Owned::new(LastLeaf { low, leaf }), Ordering::AcqRel, &pin);
        // Safety: no thread can load `old` from here on.
        unsafe { pin.defer_destroy(old) };
    }

    /// Locks the row `rowid` for reading, in the leaf `hint` if that leaf still holds it.
    fn read_from(hint: &LeafLock<A>, rowid: i64, index: usize) -> Option<TableChainRead<'_, A>> {
        let leaf = LeafRead::new(hint, Keep::Caller);
        if leaf.covers(rowid) {
            let index = leaf.position_near(rowid, index)?;
            return Some(TableChainRead::new(leaf, index));
        }
        let table = leaf.table.upgrade()?;
        drop(leaf);
        let rows: *const Self = &*table;
        let keep = Keep::Table {
            _table: table,
            pin: epoch::pin(),
        };
        // Safety: the returned guard keeps `table`.
        unsafe { (*rows).read(rowid, keep) }
    }

    /// Locks the row `rowid` for writing, in the leaf `hint` if that leaf still holds it.
    fn write_from(hint: &LeafLock<A>, rowid: i64, index: usize) -> Option<TableChainWrite<'_, A>> {
        let leaf = LeafRead::new(hint, Keep::Caller);
        if leaf.covers(rowid) {
            let index = leaf.position_near(rowid, index)?;
            return Some(TableChainWrite::new(leaf, index));
        }
        let table = leaf.table.upgrade()?;
        drop(leaf);
        let rows: *const Self = &*table;
        let keep = Keep::Table {
            _table: table,
            pin: epoch::pin(),
        };
        // Safety: the returned guard keeps `table`.
        unsafe { (*rows).write(rowid, keep) }.ok()
    }

    fn len(&self) -> usize {
        let leaves: Vec<_> = self
            .directory
            .iter()
            .map(|leaf| leaf.value().clone())
            .collect();
        leaves
            .iter()
            .map(|leaf| LeafRead::new(leaf, Keep::Caller).rowids.len())
            .sum()
    }

    /// # Safety
    ///
    /// `self` stays in memory as long as `keep`, which is `Keep::Pin` or `Keep::Table`.
    unsafe fn read(&self, rowid: i64, keep: Keep<A>) -> Option<TableChainRead<'static, A>> {
        // Safety: the caller keeps the contract of this function.
        let leaf = unsafe { self.read_leaf(rowid, keep) };
        let index = leaf.position(rowid).ok()?;
        Some(TableChainRead::new(leaf, index))
    }

    /// It gives `keep` back if the table has no row `rowid`.
    ///
    /// # Safety
    ///
    /// See [`TableRows::read`].
    unsafe fn write(
        &self,
        rowid: i64,
        keep: Keep<A>,
    ) -> Result<TableChainWrite<'static, A>, Keep<A>> {
        // Safety: the caller keeps the contract of this function.
        let mut leaf = unsafe { self.read_leaf(rowid, keep) };
        match leaf.position(rowid) {
            Ok(index) => Ok(TableChainWrite::new(leaf, index)),
            // The leaf unlocks before the caller gets `keep`, which keeps the leaf until then.
            Err(_) => Err(std::mem::replace(&mut leaf._keep, Keep::Caller)),
        }
    }

    /// To add a row, it takes the write lock of the leaf, and then locks the row through the
    /// read lock as `write` does. GC can remove the new empty row between the two, so it loops.
    ///
    /// # Safety
    ///
    /// See [`TableRows::read`].
    unsafe fn write_or_insert(
        &self,
        rowid: i64,
        mut keep: Keep<A>,
    ) -> Result<TableChainWrite<'static, A>, TryReserveError> {
        loop {
            // Safety: the caller keeps the contract of this function.
            keep = match unsafe { self.write(rowid, keep) } {
                Ok(versions) => return Ok(versions),
                Err(keep) => keep,
            };
            let mut leaf = self.write_leaf(rowid, None);
            match leaf.position(rowid) {
                Ok(_) => {}
                Err(_) if leaf.rowids.len() >= LEAF_MAX_ROWS => self.split(&mut leaf, rowid)?,
                Err(index) => leaf.insert(index, rowid, self.alloc.clone())?,
            }
        }
    }

    /// Removes the row `rowid` if its chain is empty. `hint` is a leaf that can hold the row.
    fn remove_if_empty(&self, rowid: i64, hint: Option<&LeafLock<A>>) {
        let mut leaf = self.write_leaf(rowid, hint);
        let Ok(index) = leaf.position(rowid) else {
            return;
        };
        if !leaf.chains[index].get_mut().is_empty() {
            return;
        }
        leaf.rowids.remove(index);
        leaf.chains.remove(index);
        if leaf.rowids.is_empty() {
            leaf.rowids.shrink_to_fit();
            leaf.chains.shrink_to_fit();
            let low = leaf.low;
            drop(leaf);
            self.unlink_if_empty(low);
        }
    }

    /// Gives the second half of the rows of a full leaf to a new leaf. If `rowid` goes after
    /// all rows of the table, the new leaf starts empty at `rowid` instead, so that appends
    /// leave full leaves behind.
    fn split(&self, leaf: &mut Leaf<A>, rowid: i64) -> Result<(), TryReserveError> {
        let is_append = leaf.high.is_none() && leaf.rowids.last().is_some_and(|last| rowid > *last);
        let keep = if is_append {
            leaf.rowids.len()
        } else {
            leaf.rowids.len() / 2
        };
        let low = leaf.rowids.get(keep).copied().unwrap_or(rowid);
        let mut right = Leaf {
            low,
            high: leaf.high,
            unlinked: false,
            changes: Arc::new(AtomicU64::new(0)),
            table: leaf.table.clone(),
            rowids: AllocVec::new_in(self.alloc.clone()),
            chains: AllocVec::new_in(self.alloc.clone()),
        };
        right.reserve(leaf.rowids.len() - keep)?;
        right.rowids.extend(leaf.rowids.drain(keep..));
        right.chains.extend(leaf.chains.drain(keep..));
        let is_last = right.high.is_none();
        let right = Arc::new(RwLock::new(right));

        // Lookups find the new leaf from here on, but none can lock `leaf` until it is done.
        if let Err(err) = self.directory.try_insert(low, right.clone()) {
            let mut right = right.write();
            leaf.rowids.extend(right.rowids.drain(..));
            leaf.chains.extend(right.chains.drain(..));
            return Err(err);
        }
        leaf.high = Some(low);
        if is_last {
            self.set_last_leaf(low, right);
        }
        Ok(())
    }

    /// Removes the leaf at `low` if it is empty. The leaf to its left takes its rowids.
    fn unlink_if_empty(&self, low: i64) {
        loop {
            let pin = epoch::pin();
            let Some(leaf) = self.directory.get_in(&low, &pin).cloned() else {
                return;
            };
            let Some(left) = self
                .directory
                .upper_bound_in(Bound::Excluded(&low), &pin)
                .cloned()
            else {
                return;
            };
            drop(pin);
            let mut left_rows = left.write();
            left_rows.changes.fetch_add(1, Ordering::Release);
            if left_rows.unlinked || left_rows.high != Some(low) {
                continue;
            }
            // A thread that holds a row of `leaf` can wait for a row of `left`, so this thread
            // does not wait for `leaf` while it holds `left`.
            let Some(mut rows) = leaf.try_write() else {
                drop(left_rows);
                if !LeafRead::new(&leaf, Keep::Caller).rowids.is_empty() {
                    return;
                }
                continue;
            };
            rows.changes.fetch_add(1, Ordering::Release);
            if rows.unlinked {
                continue;
            }
            if !rows.rowids.is_empty() {
                return;
            }
            rows.unlinked = true;
            left_rows.high = rows.high;
            self.directory.remove(&low);
            if rows.high.is_none() {
                self.set_last_leaf(left_rows.low, left.clone());
            }
            return;
        }
    }

    /// Read-locks the leaf that `rowid` belongs to.
    ///
    /// # Safety
    ///
    /// See [`TableRows::read`].
    unsafe fn read_leaf(&self, rowid: i64, keep: Keep<A>) -> LeafRead<'static, A> {
        let (Keep::Pin(pin) | Keep::Table { pin, .. }) = &keep else {
            unreachable!("a lookup in the table pins the epoch");
        };
        let mut leaf = self.lock_leaf(rowid, pin, |lock| {
            let lock: *const LeafLock<A> = lock;
            // Safety: `pin` keeps the leaf, and the returned `LeafRead` keeps `pin`.
            LeafRead::new(unsafe { &*lock }, Keep::Caller)
        });
        leaf._keep = keep;
        leaf
    }

    /// Write-locks the leaf that `rowid` belongs to. It tries `hint` first.
    fn write_leaf(&self, rowid: i64, hint: Option<&LeafLock<A>>) -> ArcRwLockWriteGuard<Leaf<A>> {
        // The write lock waits for all readers of the leaf, also for this thread.
        assert_eq!(
            LEAF_READS.with(Cell::get),
            0,
            "a thread that holds a row lock adds or removes a row"
        );
        let hinted = hint
            .map(|lock| lock.write_arc())
            .filter(|leaf| leaf.covers(rowid));
        let leaf =
            hinted.unwrap_or_else(|| self.lock_leaf(rowid, &epoch::pin(), |leaf| leaf.write_arc()));
        leaf.changes.fetch_add(1, Ordering::Release);
        leaf
    }

    /// Locks the leaf that `rowid` belongs to.
    fn lock_leaf<'g, G: Deref<Target = Leaf<A>>>(
        &'g self,
        rowid: i64,
        pin: &'g epoch::Guard,
        lock: impl Fn(&'g LeafLock<A>) -> G,
    ) -> G {
        let last = self.last_leaf(pin);
        if rowid >= last.low {
            let leaf = lock(&last.leaf);
            if leaf.covers(rowid) {
                return leaf;
            }
        }
        loop {
            let leaf = lock(
                self.directory
                    .upper_bound_in(Bound::Included(&rowid), pin)
                    .expect("the directory has a leaf at i64::MIN"),
            );
            // A split or an unlink can change the leaf before this thread locks it.
            if leaf.covers(rowid) {
                return leaf;
            }
        }
    }
}

impl<A: ConcurrentAllocator> Drop for TableRows<A> {
    fn drop(&mut self) {
        // Safety: no other thread holds `self`, so none can load `last_leaf`.
        unsafe {
            drop(
                self.last_leaf
                    .load(Ordering::Relaxed, epoch::unprotected())
                    .into_owned(),
            )
        };
    }
}

type LeafLock<A> = Arc<RwLock<Leaf<A>>>;

/// The rows of one table from rowid `low` up to `high`, in rowid order.
#[derive(Debug)]
pub struct Leaf<A: RowVersionAllocator = TursoAllocator> {
    low: i64,
    /// The first rowid after this leaf, or None in the last leaf.
    high: Option<i64>,
    /// True when the directory no longer has this leaf.
    unlinked: bool,
    /// The count of changes of the leaf. Each holder of the write lock adds one to it before
    /// it changes the leaf, so that a reader that copied the rows can tell if they changed.
    /// It has its own `Arc`, so that the reader reads it without the lock of the leaf.
    changes: Arc<AtomicU64>,
    /// The table of the leaf, for a handle whose row has moved to another leaf.
    table: Weak<TableRows<A>>,
    /// The rowid of each chain in `chains`. They are apart so that a search reads only rowids.
    rowids: AllocVec<i64, A>,
    /// Each row has its own lock, so that threads that write different rows of the leaf do
    /// not wait for each other. A thread that locks a row holds the read lock of the leaf.
    chains: AllocVec<RwLock<RowVersionChain<A>>, A>,
}

impl<A: ConcurrentAllocator> Leaf<A> {
    fn covers(&self, rowid: i64) -> bool {
        !self.unlinked && rowid >= self.low && self.high.is_none_or(|high| rowid < high)
    }

    /// The position of `rowid`, or the position to insert it at.
    fn position(&self, rowid: i64) -> Result<usize, usize> {
        match self.rowids.last() {
            Some(last) if rowid > *last => Err(self.rowids.len()),
            _ => self.rowids.binary_search(&rowid),
        }
    }

    /// The position of `rowid`, which was at `index` when the caller last saw it.
    fn position_near(&self, rowid: i64, index: usize) -> Option<usize> {
        if self.rowids.get(index) == Some(&rowid) {
            return Some(index);
        }
        self.position(rowid).ok()
    }

    fn insert(&mut self, index: usize, rowid: i64, alloc: A) -> Result<(), TryReserveError> {
        self.reserve(1)?;
        self.rowids.insert(index, rowid);
        let versions = <RowVersionChain<A> as TursoVecInExt<RowVersion, A>>::new_in(alloc);
        self.chains.insert(index, RwLock::new(versions));
        Ok(())
    }

    fn reserve(&mut self, rows: usize) -> Result<(), TryReserveError> {
        self.rowids.try_reserve(rows).map_err(|_| TryReserveError)?;
        self.chains.try_reserve(rows).map_err(|_| TryReserveError)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mvcc::database::{PackedTs, TxTimestampOrID, WalPos};

    const TABLE: i64 = -2;

    fn row(rowid: i64) -> RowID {
        RowID::new(MVTableId::from(TABLE), RowKey::Int(rowid))
    }

    fn insert(store: &TableRowStore, rowid: i64) {
        store
            .write_or_insert(&row(rowid))
            .unwrap()
            .push(RowVersion {
                id: rowid as u64,
                begin: PackedTs::pack(Some(TxTimestampOrID::Timestamp(1))),
                end: PackedTs::pack(None),
                data: None,
                btree_resident: false,
                materialized_at: WalPos::ORIGIN,
            });
    }

    fn remove(store: &TableRowStore, rowid: i64) {
        store.write(&row(rowid)).unwrap().clear();
        store.remove_if_empty(&row(rowid));
    }

    fn rowids(store: &TableRowStore, start: Bound<i64>, end: Bound<i64>) -> Vec<i64> {
        let table_id = MVTableId::from(TABLE);
        let walk = |dir| -> Vec<i64> {
            let rows = store.table_range(table_id, start, end, dir);
            rows.map(|entry| entry.key().row_id.to_int_or_panic())
                .collect()
        };
        let forwards = walk(IterationDirection::Forwards);
        let mut backwards = walk(IterationDirection::Backwards);
        backwards.reverse();
        assert_eq!(forwards, backwards);
        forwards
    }

    fn leaf_count(store: &TableRowStore) -> usize {
        store.table(MVTableId::from(TABLE)).unwrap().directory.len()
    }

    #[test]
    fn appends_fill_each_leaf() {
        let store = TableRowStore::new_in(TursoAllocator);
        (1..=300).for_each(|rowid| insert(&store, rowid));

        assert_eq!(store.len(), 300);
        assert_eq!(leaf_count(&store), 3);
        let all: Vec<i64> = (1..=300).collect();
        assert_eq!(rowids(&store, Bound::Unbounded, Bound::Unbounded), all);
        let some: Vec<i64> = (129..=256).collect();
        assert_eq!(
            rowids(&store, Bound::Excluded(128), Bound::Included(256)),
            some
        );
    }

    #[test]
    fn inserts_in_any_order_keep_rows_in_order() {
        let store = TableRowStore::new_in(TursoAllocator);
        // 389 and 1000 have no common factor, so this gives each rowid below 1000 once.
        (0..1000).for_each(|i| insert(&store, i * 389 % 1000 - 500));
        insert(&store, i64::MIN);
        insert(&store, i64::MAX);

        let mut all: Vec<i64> = (-500..500).collect();
        all.insert(0, i64::MIN);
        all.push(i64::MAX);
        assert_eq!(rowids(&store, Bound::Unbounded, Bound::Unbounded), all);
    }

    #[test]
    fn handle_finds_row_after_its_leaf_splits() {
        let store = TableRowStore::new_in(TursoAllocator);
        (1..=128).for_each(|i| insert(&store, i * 2));
        let handle = store.write(&row(256)).unwrap().handle();
        insert(&store, 3);

        assert_eq!(leaf_count(&store), 2);
        assert_eq!(handle.read()[0].id, 256);
        handle.write().unwrap().clear();
        assert!(store.read(&row(256)).unwrap().is_empty());
    }

    #[test]
    fn entry_of_a_row_that_moved_to_another_leaf_removes_the_row() {
        let store = TableRowStore::new_in(TursoAllocator);
        (1..=128).for_each(|i| insert(&store, i * 2));
        let entry = store.get(&row(256)).unwrap();
        insert(&store, 3);
        assert_eq!(leaf_count(&store), 2);

        entry.value().write().unwrap().clear();
        store.remove_entry_if_empty(&entry);
        assert!(store.read(&row(256)).is_none());
        assert_eq!(
            rowids(&store, Bound::Unbounded, Bound::Unbounded).len(),
            128
        );
    }

    #[test]
    fn scan_that_removes_each_row_returns_every_row() {
        for dir in [IterationDirection::Forwards, IterationDirection::Backwards] {
            let store = TableRowStore::new_in(TursoAllocator);
            (1..=300).for_each(|rowid| insert(&store, rowid));
            let mut seen = Vec::new();
            for entry in store.table_range(
                MVTableId::from(TABLE),
                Bound::Unbounded,
                Bound::Unbounded,
                dir,
            ) {
                seen.push(entry.key().row_id.to_int_or_panic());
                entry.value().write().unwrap().clear();
                store.remove_entry_if_empty(&entry);
            }

            let mut expected: Vec<i64> = (1..=300).collect();
            if dir == IterationDirection::Backwards {
                expected.reverse();
            }
            assert_eq!(seen, expected, "{dir:?}");
            assert!(store.is_empty());
            assert_eq!(leaf_count(&store), 1);
        }
    }

    #[test]
    fn handle_finds_row_after_rows_are_inserted_before_it() {
        let store = TableRowStore::new_in(TursoAllocator);
        insert(&store, 10);
        let handle = store.write(&row(10)).unwrap().handle();
        insert(&store, 5);

        assert_eq!(handle.read()[0].id, 10);
    }

    #[test]
    fn handle_of_removed_row_has_no_versions() {
        let store = TableRowStore::new_in(TursoAllocator);
        insert(&store, 1);
        let handle = store.write(&row(1)).unwrap().handle();
        remove(&store, 1);

        assert!(handle.read().is_empty());
        assert!(handle.write().is_none());
    }

    #[test]
    fn remove_if_empty_keeps_row_with_version() {
        let store = TableRowStore::new_in(TursoAllocator);
        insert(&store, 1);
        store.remove_if_empty(&row(1));

        assert_eq!(store.read(&row(1)).unwrap().len(), 1);
    }

    #[test]
    fn removing_all_rows_of_leaf_frees_the_leaf() {
        let store = TableRowStore::new_in(TursoAllocator);
        (1..=1000).for_each(|rowid| insert(&store, rowid));
        assert_eq!(leaf_count(&store), 8);

        (200..=600).for_each(|rowid| remove(&store, rowid));
        let rest: Vec<i64> = (1..200).chain(601..=1000).collect();
        assert_eq!(rowids(&store, Bound::Unbounded, Bound::Unbounded), rest);
        insert(&store, 400);
        assert_eq!(
            rowids(&store, Bound::Included(200), Bound::Included(600)),
            [400]
        );
        remove(&store, 400);

        rest.iter().for_each(|rowid| remove(&store, *rowid));
        assert!(store.is_empty());
        assert_eq!(leaf_count(&store), 1);
        insert(&store, 2000);
        assert_eq!(rowids(&store, Bound::Unbounded, Bound::Unbounded), [2000]);
    }

    #[test]
    fn writers_of_two_rows_of_one_leaf_do_not_wait() {
        let store = TableRowStore::new_in(TursoAllocator);
        insert(&store, 1);
        insert(&store, 2);
        let first = store.write(&row(1)).unwrap();
        std::thread::scope(|scope| {
            let (done, wait) = std::sync::mpsc::channel();
            let store = &store;
            scope.spawn(move || {
                let mut second = store.write(&row(2)).unwrap();
                second.clear();
                done.send(()).unwrap();
            });
            let second_waited = wait
                .recv_timeout(std::time::Duration::from_secs(10))
                .is_err();
            drop(first);
            assert!(
                !second_waited,
                "the writer of row 2 waited for the writer of row 1"
            );
        });

        assert!(store.read(&row(2)).unwrap().is_empty());
        assert_eq!(store.read(&row(1)).unwrap().len(), 1);
    }

    /// A row lock holds the read lock of its leaf. A second row lock of the same thread must not
    /// wait for an insert that waits to split that leaf, because the insert waits for the first.
    #[test]
    fn second_row_lock_does_not_wait_for_a_waiting_split() {
        use std::sync::mpsc::channel;
        use std::time::Duration;
        let store = std::sync::Arc::new(TableRowStore::new_in(TursoAllocator));
        (1..=LEAF_MAX_ROWS as i64).for_each(|i| insert(&store, i * 2));
        let (locked, wait_locked) = channel();
        let (go, wait_go) = channel();
        let (done, wait_done) = channel();
        let holder = store.clone();
        // Not scoped: if the two threads wait for each other, the test fails and leaves them.
        std::thread::spawn(move || {
            let first = holder.write(&row(2)).unwrap();
            locked.send(()).unwrap();
            wait_go.recv().unwrap();
            let second = holder.write(&row(4)).unwrap();
            drop((second, first));
            done.send(()).unwrap();
        });
        wait_locked.recv().unwrap();
        std::thread::spawn(move || insert(&store, 3));
        // The insert of rowid 3 waits for the write lock of the full leaf.
        std::thread::sleep(Duration::from_millis(100));
        go.send(()).unwrap();
        assert_eq!(
            wait_done.recv_timeout(Duration::from_secs(10)),
            Ok(()),
            "the second row lock waits for the split"
        );
    }

    /// An unlink locks the left leaf and then the leaf. A thread that holds a row of the leaf and
    /// then locks a row of the left leaf must not wait for an unlink that waits for it.
    #[test]
    fn unlink_does_not_wait_for_a_leaf_while_it_holds_the_left_leaf() {
        use std::sync::mpsc::channel;
        use std::time::Duration;
        let store = std::sync::Arc::new(TableRowStore::new_in(TursoAllocator));
        (1..=129).for_each(|i| insert(&store, i));
        assert_eq!(leaf_count(&store), 2);
        let table = store.table(MVTableId::from(TABLE)).unwrap();
        let (locked, wait_locked) = channel();
        let (go, wait_go) = channel();
        let (done, wait_done) = channel();
        let holder = store.clone();
        // Not scoped: if the two threads wait for each other, the test fails and leaves them.
        std::thread::spawn(move || {
            let right = holder.write(&row(129)).unwrap();
            locked.send(()).unwrap();
            wait_go.recv().unwrap();
            let left = holder.write(&row(1)).unwrap();
            drop((left, right));
            done.send(()).unwrap();
        });
        wait_locked.recv().unwrap();
        std::thread::spawn(move || table.unlink_if_empty(129));
        // The unlink holds the left leaf and tries to lock the right leaf.
        std::thread::sleep(Duration::from_millis(100));
        go.send(()).unwrap();
        assert_eq!(
            wait_done.recv_timeout(Duration::from_secs(10)),
            Ok(()),
            "the row lock and the unlink wait for each other"
        );
        assert_eq!(leaf_count(&store), 2);
    }

    #[test]
    #[should_panic(expected = "a thread that holds a row lock adds or removes a row")]
    fn thread_that_holds_a_row_cannot_add_a_row() {
        let store = TableRowStore::new_in(TursoAllocator);
        insert(&store, 1);
        let _first = store.write(&row(1)).unwrap();
        insert(&store, 2);
    }

    #[test]
    fn split_waits_for_the_reader_of_a_row_and_keeps_its_handle() {
        let store = TableRowStore::new_in(TursoAllocator);
        (1..=128).for_each(|i| insert(&store, i * 2));
        let handle = store.write(&row(256)).unwrap().handle();
        let reader = handle.read();
        std::thread::scope(|scope| {
            let (done, wait) = std::sync::mpsc::channel();
            let store = &store;
            scope.spawn(move || {
                insert(store, 3);
                done.send(()).unwrap();
            });
            // A split needs the write lock of the leaf, so it waits for the reader.
            assert!(wait
                .recv_timeout(std::time::Duration::from_millis(200))
                .is_err());
            assert_eq!(reader[0].id, 256);
            drop(reader);
            wait.recv().unwrap();
        });

        assert_eq!(leaf_count(&store), 2);
        assert_eq!(handle.read()[0].id, 256);
        assert_eq!(store.read(&row(3)).unwrap()[0].id, 3);
    }

    #[test]
    fn backward_scan_lets_go_of_its_leaf_before_it_locks_the_left_leaf() {
        use std::time::Duration;
        let store = TableRowStore::new_in(TursoAllocator);
        (1..=129).for_each(|i| insert(&store, i));
        assert_eq!(leaf_count(&store), 2);
        let table = store.table(MVTableId::from(TABLE)).unwrap();
        let mut scan = store.table_range(
            MVTableId::from(TABLE),
            Bound::Unbounded,
            Bound::Unbounded,
            IterationDirection::Backwards,
        );
        assert_eq!(*scan.next().unwrap().key(), row(129));
        // Empty the right leaf but keep it in the directory, as GC does before it unlinks it.
        {
            let mut right = table.write_leaf(129, None);
            right.rowids.clear();
            right.chains.clear();
        }
        let left = table.write_leaf(1, None);
        let unlinker = std::thread::spawn(move || table.unlink_if_empty(129));
        // The unlink waits for the left leaf, and then the scan locks the right leaf.
        std::thread::sleep(Duration::from_millis(100));
        let (done, wait) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let next = scan.next().map(|entry| entry.key().clone());
            done.send(next).unwrap();
        });
        std::thread::sleep(Duration::from_millis(100));
        drop(left);

        assert_eq!(
            wait.recv_timeout(Duration::from_secs(5)),
            Ok(Some(row(128))),
            "the scan and the unlink wait for each other"
        );
        unlinker.join().unwrap();
    }

    /// A scan of a table with no rows in the store, also of a dropped table, creates no table.
    #[test]
    fn scan_of_missing_table_creates_no_table() {
        let store = TableRowStore::new_in(TursoAllocator);
        let table_id = MVTableId::from(TABLE);
        let scan = |store: &TableRowStore| {
            store
                .table_range(
                    table_id,
                    Bound::Unbounded,
                    Bound::Unbounded,
                    IterationDirection::Forwards,
                )
                .count()
        };
        assert_eq!(scan(&store), 0);
        assert!(store.table(table_id).is_none());

        insert(&store, 1);
        store.remove_table(table_id);
        assert_eq!(scan(&store), 0);
        assert!(store.table(table_id).is_none());
    }

    #[test]
    fn scan_returns_row_inserted_ahead_of_it() {
        let store = TableRowStore::new_in(TursoAllocator);
        insert(&store, 1);
        insert(&store, 5);
        let mut rows = store.table_range(
            MVTableId::from(TABLE),
            Bound::Unbounded,
            Bound::Unbounded,
            IterationDirection::Forwards,
        );
        assert_eq!(*rows.next().unwrap().key(), row(1));
        insert(&store, 3);

        assert_eq!(*rows.next().unwrap().key(), row(3));
        assert_eq!(*rows.next().unwrap().key(), row(5));
        assert!(rows.next().is_none());
    }

    #[test]
    fn scan_sees_rows_added_and_removed_after_it_copied_the_leaf() {
        for dir in [IterationDirection::Forwards, IterationDirection::Backwards] {
            let store = TableRowStore::new_in(TursoAllocator);
            [10, 20, 40, 50, 60]
                .iter()
                .for_each(|rowid| insert(&store, *rowid));
            let mut rows = store.table_range(
                MVTableId::from(TABLE),
                Bound::Unbounded,
                Bound::Unbounded,
                dir,
            );
            let mut next = || {
                rows.next()
                    .map(|entry| entry.key().row_id.to_int_or_panic())
            };
            // The second row of the leaf makes the iterator copy the leaf.
            let seen: Vec<_> = (0..2).filter_map(|_| next()).collect();
            insert(&store, 30);
            let (added, removed) = match dir {
                IterationDirection::Forwards => (35, 50),
                IterationDirection::Backwards => (15, 20),
            };
            insert(&store, added);
            remove(&store, removed);
            let rest: Vec<_> = std::iter::from_fn(&mut next).collect();

            let mut expected = vec![10, 30, 40, 60, added];
            expected.sort_unstable();
            if dir == IterationDirection::Backwards {
                expected.reverse();
            }
            expected.retain(|rowid| !seen.contains(rowid));
            assert_eq!(rest, expected, "{dir:?}, after {seen:?}");
        }
    }

    #[test]
    fn concurrent_inserts_and_removes_lose_no_row() {
        let store = TableRowStore::new_in(TursoAllocator);
        std::thread::scope(|scope| {
            for thread in 0..4 {
                let store = &store;
                scope.spawn(move || {
                    for rowid in (thread..8000).step_by(4) {
                        insert(store, rowid);
                        if rowid >= 1000 {
                            remove(store, rowid);
                        }
                    }
                });
            }
        });

        let kept: Vec<i64> = (0..1000).collect();
        assert_eq!(rowids(&store, Bound::Unbounded, Bound::Unbounded), kept);
    }
}
