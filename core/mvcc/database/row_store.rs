use super::{
    MVTableId, RowID, RowKey, RowVersion, RowVersionAllocator, RowVersionChain, RowVersions,
};
use crate::alloc::{ConcurrentAllocator, TryReserveError, TursoAllocator, TursoVecInExt};
use crate::skiplist::comparator::BasicComparator;
use crate::skiplist::SkipMap;
use crate::sync::{
    Arc, ArcRwLockReadGuard, ArcRwLockWriteGuard, RwLock, RwLockReadGuard, RwLockWriteGuard,
};
use crate::translate::plan::IterationDirection;
use arc_swap::ArcSwap;
use std::collections::BTreeMap;
use std::ops::{Bound, Deref, DerefMut};

#[cfg(not(nightly))]
use allocator_api2::vec::Vec as AllocVec;
#[cfg(nightly)]
use std::vec::Vec as AllocVec;

/// The most rows that one leaf holds.
const LEAF_MAX_ROWS: usize = 128;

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
        self.table(id.table_id)?
            .read(id.row_id.to_int_or_panic(), None)
    }

    /// Locks the version chain of the row `id` for writing.
    pub fn write(&self, id: &RowID) -> Option<TableChainWrite<A>> {
        self.table(id.table_id)?
            .write(id.row_id.to_int_or_panic(), None)
    }

    /// Locks the version chain of the row `id` for writing, and creates an empty chain if the
    /// row has none.
    #[turso_macros::allocation_site(crate::alloc::MvStoreAllocationSite::TableRowsEntry)]
    pub fn write_or_insert(&self, id: &RowID) -> Result<TableChainWrite<A>, TryReserveError> {
        self.get_or_create_table(id.table_id)?
            .write_or_insert(id.row_id.to_int_or_panic())
    }

    /// Removes the row `id` if its version chain is empty.
    pub fn remove_if_empty(&self, id: &RowID) {
        if let Some(table) = self.table(id.table_id) {
            table.remove_if_empty(id.row_id.to_int_or_panic());
        }
    }

    pub fn remove_table(&self, table_id: MVTableId) {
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

    /// The rows of one table, in `dir`. It also returns each row that is inserted ahead of it
    /// while it runs.
    pub(crate) fn table_range(
        &self,
        table_id: MVTableId,
        start: Bound<i64>,
        end: Bound<i64>,
        dir: IterationDirection,
    ) -> Result<impl Iterator<Item = TableRowEntry<A>> + Send + Sync, TryReserveError> {
        let table = self.get_or_create_table(table_id)?;
        Ok(TableRowIter::new(table_id, table, start, end, dir))
    }

    /// The last key of the table of the first key in `bounds`.
    pub(crate) fn last_key_of_first_table(
        &self,
        bounds: (Bound<RowID>, Bound<RowID>),
    ) -> Option<RowID> {
        let first = self.range(bounds).next()?;
        let ChainHandle::Table { table, .. } = first.value else {
            unreachable!("the row store holds only table rows");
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
        Some(self.tables.get(&table_id)?.value().clone())
    }

    fn get_or_create_table(
        &self,
        table_id: MVTableId,
    ) -> Result<Arc<TableRows<A>>, TryReserveError> {
        let alloc = self.alloc.clone();
        let table = self
            .tables
            .try_get_or_insert_with(table_id, move || Arc::new(TableRows::new_in(alloc)))?;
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
}

/// Refers to the version chain of a table row or of an index entry.
#[derive(Clone, Debug)]
pub enum ChainHandle<A: ConcurrentAllocator = TursoAllocator> {
    Table {
        table: Arc<TableRows<A>>,
        /// The leaf that held the row when this handle was made.
        leaf: LeafLock<A>,
        rowid: i64,
    },
    Index(RowVersions<A>),
}

impl<A: ConcurrentAllocator> ChainHandle<A> {
    /// Locks the chain for reading. A row that GC removed has no versions.
    pub fn read(&self) -> ChainRead<'_, A> {
        match self {
            Self::Table { table, leaf, rowid } => table
                .read(*rowid, Some(leaf))
                .map_or(ChainRead::Removed, ChainRead::Table),
            Self::Index(versions) => ChainRead::Index(versions.read()),
        }
    }

    /// Locks the chain for writing. It is None for a row that GC removed.
    pub fn write(&self) -> Option<ChainWrite<'_, A>> {
        match self {
            Self::Table { table, leaf, rowid } => {
                table.write(*rowid, Some(leaf)).map(ChainWrite::Table)
            }
            Self::Index(versions) => Some(ChainWrite::Index(versions.write())),
        }
    }
}

pub enum ChainRead<'a, A: ConcurrentAllocator = TursoAllocator> {
    Table(TableChainRead<A>),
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
    Table(TableChainWrite<A>),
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

/// The version chain of a table row, locked for reading. It locks the whole leaf, so a thread
/// that holds one must not lock another row of the same table.
pub struct TableChainRead<A: ConcurrentAllocator = TursoAllocator> {
    leaf: ArcRwLockReadGuard<Leaf<A>>,
    index: usize,
}

impl<A: ConcurrentAllocator> Deref for TableChainRead<A> {
    type Target = RowVersionChain<A>;

    fn deref(&self) -> &RowVersionChain<A> {
        &self.leaf.chains[self.index]
    }
}

/// The version chain of a table row, locked for writing. See [`TableChainRead`].
pub struct TableChainWrite<A: ConcurrentAllocator = TursoAllocator> {
    table: Arc<TableRows<A>>,
    leaf: ArcRwLockWriteGuard<Leaf<A>>,
    index: usize,
}

impl<A: ConcurrentAllocator> TableChainWrite<A> {
    pub(crate) fn handle(&self) -> ChainHandle<A> {
        ChainHandle::Table {
            table: self.table.clone(),
            leaf: ArcRwLockWriteGuard::rwlock(&self.leaf).clone(),
            rowid: self.leaf.rowids[self.index],
        }
    }
}

impl<A: ConcurrentAllocator> Deref for TableChainWrite<A> {
    type Target = RowVersionChain<A>;

    fn deref(&self) -> &RowVersionChain<A> {
        &self.leaf.chains[self.index]
    }
}

impl<A: ConcurrentAllocator> DerefMut for TableChainWrite<A> {
    fn deref_mut(&mut self) -> &mut RowVersionChain<A> {
        &mut self.leaf.chains[self.index]
    }
}

struct TableRowIter<A: ConcurrentAllocator> {
    table_id: MVTableId,
    table: Arc<TableRows<A>>,
    /// The leaf of the last row.
    leaf: Option<LeafLock<A>>,
    /// The first and last rowid that are left, or None at the end.
    rest: Option<(i64, i64)>,
    dir: IterationDirection,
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
            rest: first.zip(last),
            dir,
        }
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
            let leaf = self.table.read_leaf(from, self.leaf.as_ref());
            let rowids = &leaf.rowids;
            let index = match self.dir {
                IterationDirection::Forwards => {
                    Some(rowids.partition_point(|rowid| *rowid < first))
                }
                IterationDirection::Backwards => rowids
                    .partition_point(|rowid| *rowid <= last)
                    .checked_sub(1),
            };
            let next = index
                .and_then(|index| rowids.get(index).copied())
                .filter(|rowid| (first..=last).contains(rowid));
            self.rest = match (self.dir, next) {
                (IterationDirection::Forwards, Some(rowid)) => {
                    rowid.checked_add(1).map(|first| (first, last))
                }
                (IterationDirection::Forwards, None) => leaf.high.map(|first| (first, last)),
                (IterationDirection::Backwards, Some(rowid)) => {
                    rowid.checked_sub(1).map(|last| (first, last))
                }
                (IterationDirection::Backwards, None) => {
                    leaf.low.checked_sub(1).map(|last| (first, last))
                }
            };
            let lock = ArcRwLockReadGuard::rwlock(&leaf).clone();
            self.leaf = Some(lock.clone());
            if let Some(rowid) = next {
                return Some(TableRowEntry {
                    key: RowID::new(self.table_id, RowKey::Int(rowid)),
                    value: ChainHandle::Table {
                        table: self.table.clone(),
                        leaf: lock,
                        rowid,
                    },
                });
            }
        }
    }
}

/// The version chains of the rows of one table. It is a B-tree of two levels: a directory of
/// leaves, and leaves of up to [`LEAF_MAX_ROWS`] rows.
///
/// A thread locks a leaf to the left before a leaf to the right, and a leaf before the
/// directory.
#[derive(Debug)]
pub struct TableRows<A: ConcurrentAllocator = TursoAllocator> {
    /// Each leaf, by its `low`. One leaf has `low` at `i64::MIN`, so each rowid has a leaf.
    directory: RwLock<BTreeMap<i64, LeafLock<A>>>,
    /// A copy of the last leaf of the directory, which an append finds with no search.
    last_leaf: ArcSwap<LastLeaf<A>>,
    alloc: A,
}

#[derive(Debug)]
struct LastLeaf<A: ConcurrentAllocator> {
    low: i64,
    leaf: LeafLock<A>,
}

impl<A: ConcurrentAllocator> TableRows<A> {
    fn new_in(alloc: A) -> Self {
        let leaf = Arc::new(RwLock::new(Leaf {
            low: i64::MIN,
            high: None,
            unlinked: false,
            rowids: AllocVec::new_in(alloc.clone()),
            chains: AllocVec::new_in(alloc.clone()),
        }));
        Self {
            directory: RwLock::new(BTreeMap::from([(i64::MIN, leaf.clone())])),
            last_leaf: ArcSwap::from_pointee(LastLeaf {
                low: i64::MIN,
                leaf,
            }),
            alloc,
        }
    }

    fn len(&self) -> usize {
        let leaves: Vec<_> = self.directory.read().values().cloned().collect();
        leaves.iter().map(|leaf| leaf.read().rowids.len()).sum()
    }

    fn read(&self, rowid: i64, hint: Option<&LeafLock<A>>) -> Option<TableChainRead<A>> {
        let leaf = self.read_leaf(rowid, hint);
        let index = leaf.position(rowid).ok()?;
        Some(TableChainRead { leaf, index })
    }

    fn write(
        self: &Arc<Self>,
        rowid: i64,
        hint: Option<&LeafLock<A>>,
    ) -> Option<TableChainWrite<A>> {
        let leaf = self.write_leaf(rowid, hint);
        let index = leaf.position(rowid).ok()?;
        Some(TableChainWrite {
            table: self.clone(),
            leaf,
            index,
        })
    }

    fn write_or_insert(
        self: &Arc<Self>,
        rowid: i64,
    ) -> Result<TableChainWrite<A>, TryReserveError> {
        loop {
            let mut leaf = self.write_leaf(rowid, None);
            let index = match leaf.position(rowid) {
                Ok(index) => index,
                Err(_) if leaf.rowids.len() >= LEAF_MAX_ROWS => {
                    self.split(&mut leaf, rowid)?;
                    continue;
                }
                Err(index) => {
                    leaf.insert(index, rowid, self.alloc.clone())?;
                    index
                }
            };
            return Ok(TableChainWrite {
                table: self.clone(),
                leaf,
                index,
            });
        }
    }

    fn remove_if_empty(&self, rowid: i64) {
        let mut leaf = self.write_leaf(rowid, None);
        let Ok(index) = leaf.position(rowid) else {
            return;
        };
        if !leaf.chains[index].is_empty() {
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
            rowids: AllocVec::new_in(self.alloc.clone()),
            chains: AllocVec::new_in(self.alloc.clone()),
        };
        right.reserve(leaf.rowids.len() - keep)?;
        right.rowids.extend(leaf.rowids.drain(keep..));
        right.chains.extend(leaf.chains.drain(keep..));
        let is_last = right.high.is_none();
        let right = Arc::new(RwLock::new(right));

        leaf.high = Some(low);
        let mut directory = self.directory.write();
        directory.insert(low, right.clone());
        if is_last {
            self.last_leaf
                .store(std::sync::Arc::new(LastLeaf { low, leaf: right }));
        }
        Ok(())
    }

    /// Removes the leaf at `low` if it is empty. The leaf to its left takes its rowids.
    fn unlink_if_empty(&self, low: i64) {
        loop {
            let (left, leaf) = {
                let directory = self.directory.read();
                let mut up_to_leaf = directory.range(..=low).rev();
                let Some((_, leaf)) = up_to_leaf.next().filter(|(key, _)| **key == low) else {
                    return;
                };
                let Some((_, left)) = up_to_leaf.next() else {
                    return;
                };
                (left.clone(), leaf.clone())
            };
            let mut left_rows = left.write();
            if left_rows.unlinked || left_rows.high != Some(low) {
                continue;
            }
            let mut rows = leaf.write();
            if rows.unlinked {
                continue;
            }
            if !rows.rowids.is_empty() {
                return;
            }
            rows.unlinked = true;
            left_rows.high = rows.high;
            let mut directory = self.directory.write();
            directory.remove(&low);
            if rows.high.is_none() {
                self.last_leaf.store(std::sync::Arc::new(LastLeaf {
                    low: left_rows.low,
                    leaf: left.clone(),
                }));
            }
            return;
        }
    }

    fn read_leaf(&self, rowid: i64, hint: Option<&LeafLock<A>>) -> ArcRwLockReadGuard<Leaf<A>> {
        self.lock_leaf(rowid, hint, |leaf| leaf.read_arc())
    }

    fn write_leaf(&self, rowid: i64, hint: Option<&LeafLock<A>>) -> ArcRwLockWriteGuard<Leaf<A>> {
        self.lock_leaf(rowid, hint, |leaf| leaf.write_arc())
    }

    /// Locks the leaf that `rowid` belongs to. It tries `hint` first.
    fn lock_leaf<G: Deref<Target = Leaf<A>>>(
        &self,
        rowid: i64,
        hint: Option<&LeafLock<A>>,
        lock: impl Fn(&LeafLock<A>) -> G,
    ) -> G {
        if let Some(hint) = hint {
            let leaf = lock(hint);
            if leaf.covers(rowid) {
                return leaf;
            }
        }
        let last = self.last_leaf.load();
        if rowid >= last.low {
            let leaf = lock(&last.leaf);
            if leaf.covers(rowid) {
                return leaf;
            }
        }
        drop(last);
        loop {
            let leaf = {
                let directory = self.directory.read();
                let (_, leaf) = directory
                    .range(..=rowid)
                    .next_back()
                    .expect("the directory has a leaf at i64::MIN");
                leaf.clone()
            };
            let leaf = lock(&leaf);
            // A split or an unlink can change the leaf before this thread locks it.
            if leaf.covers(rowid) {
                return leaf;
            }
        }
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
    /// The rowid of each chain in `chains`. They are apart so that a search reads only rowids.
    rowids: AllocVec<i64, A>,
    chains: AllocVec<RowVersionChain<A>, A>,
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

    fn insert(&mut self, index: usize, rowid: i64, alloc: A) -> Result<(), TryReserveError> {
        self.reserve(1)?;
        self.rowids.insert(index, rowid);
        let versions = <RowVersionChain<A> as TursoVecInExt<RowVersion, A>>::new_in(alloc);
        self.chains.insert(index, versions);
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
            let rows = store.table_range(table_id, start, end, dir).unwrap();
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
        let table = store.table(MVTableId::from(TABLE)).unwrap();
        let leaves = table.directory.read().len();
        leaves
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
    fn scan_returns_row_inserted_ahead_of_it() {
        let store = TableRowStore::new_in(TursoAllocator);
        insert(&store, 1);
        insert(&store, 5);
        let mut rows = store
            .table_range(
                MVTableId::from(TABLE),
                Bound::Unbounded,
                Bound::Unbounded,
                IterationDirection::Forwards,
            )
            .unwrap();
        assert_eq!(*rows.next().unwrap().key(), row(1));
        insert(&store, 3);

        assert_eq!(*rows.next().unwrap().key(), row(3));
        assert_eq!(*rows.next().unwrap().key(), row(5));
        assert!(rows.next().is_none());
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
