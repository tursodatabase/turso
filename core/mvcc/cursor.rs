use crate::alloc::{ConcurrentAllocator, TursoAllocator};
use crate::skiplist::{comparator::BasicComparator, map::Entry};
use crate::turso_assert;
use crate::types::IOResultOr;
use turso_macros::spec;

use crate::mvcc::clock::LogicalClock;
use crate::mvcc::database::read_set::{CursorMark, CursorReadRanges, NewRowCheckColumn, OpenRange};
use crate::mvcc::database::{
    create_seek_range, ChainView, IndexKeyProbe, MVTableId, MvStore, MvccReadSnapshot, Row, RowID,
    RowKey, RowVersions, SortableIndexKey, TransactionState, TxSharedState,
};
#[cfg(any(test, injected_yields))]
use crate::mvcc::yield_hooks::{ProvidesYieldContext, YieldContext, YieldPointMarker};
use crate::mvcc::yield_points::inject_io_yield;
use crate::schema::Index;
use crate::storage::btree::{BTreeCursor, BTreeKey, CursorTrait};
use crate::sync::atomic::Ordering as AtomicOrdering;
use crate::sync::Arc;
use crate::translate::plan::IterationDirection;
use crate::types::{
    compare_immutable, IOCompletions, IOResult, ImmutableRecord, IndexInfo, InlineValues, SeekKey,
    SeekOp, SeekResult, Value, ValueRef,
};
use crate::vdbe::metrics::{cursor_work, new_cursor_work_handle, CursorWorkHandle, CursorWorkRef};
use crate::vdbe::Register;
use crate::{return_if_io, Completion, Connection, LimboError, Pager, Result};
use std::any::Any;
use std::cmp::Ordering;
use std::fmt::Debug;
use std::ops::Bound;
#[cfg(any(test, injected_yields))]
use strum::EnumCount;

#[derive(Clone)]
enum CursorPosition<A: ConcurrentAllocator = TursoAllocator> {
    /// We haven't loaded any row yet.
    BeforeFirst,
    /// We have loaded a row. This position points to a rowid in either MVCC index or in BTree.
    Loaded {
        row_id: RowID,
        /// Indicates whether the rowid is pointing BTreeCursor or MVCC index.
        in_btree: bool,
        /// Resolved MVCC version chain for this row, captured from the range
        /// iterator so `read_mvcc_current_row` can skip a second `self.rows.get`.
        /// `Some` only for MVCC table rows reached via the scan path; `None`
        /// (btree rows, index rows, seek/insert positions) falls back to a lookup.
        versions: Option<RowVersions<A>>,
    },
    /// We have reached the end of the table.
    End,
}

impl<A: ConcurrentAllocator> Debug for CursorPosition<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BeforeFirst => f.write_str("BeforeFirst"),
            Self::Loaded {
                row_id, in_btree, ..
            } => f
                .debug_struct("Loaded")
                .field("row_id", row_id)
                .field("in_btree", in_btree)
                .finish_non_exhaustive(),
            Self::End => f.write_str("End"),
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum ExistsState {
    ExistsBtree,
}

#[derive(Debug, Clone, Copy)]
enum SeekState {
    /// The MvStore head is set. Seek the B-tree next.
    SeekBtree,
    /// Both heads are set. Walk them to the first visible row.
    Walk,
}

#[derive(Debug, Clone, Copy)]
enum CountState {
    Rewind,
    NextBtree { count: usize },
    CheckBtreeKey { count: usize },
}
#[derive(Debug, Clone)]
enum MvccLazyCursorState {
    /// `next`, `prev`, `rewind` or `last` walks the heads in this direction.
    Walk(IterationDirection),
    Exists(ExistsState),
    Seek(SeekState, IterationDirection),
}

#[cfg(any(test, injected_yields))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum_macros::EnumCount)]
#[repr(u8)]
pub enum CursorYieldPoint {
    NextStart,
    SeekStart,
    SeekBtreeProgress,
    ExistsBtreeFallback,
    CountProgress,
    AdvanceBtreeForwardProgress,
    AdvanceBtreeBackwardProgress,
}

#[cfg(any(test, injected_yields))]
impl YieldPointMarker for CursorYieldPoint {
    const POINT_COUNT: u8 = Self::COUNT as u8;

    fn ordinal(self) -> u8 {
        self as u8
    }
}

#[cfg(any(test, injected_yields))]
impl<Clock: LogicalClock + 'static, A: ConcurrentAllocator> ProvidesYieldContext
    for MvccLazyCursor<Clock, A>
{
    fn yield_context(&self) -> YieldContext {
        let connection = self
            .connection
            .upgrade()
            .expect("yield context requires a live connection");
        YieldContext::new(
            connection.yield_injector(),
            connection.failure_injector(),
            self.yield_instance_id,
            cursor_yield_key(self.tx_id, self.table_id),
        )
    }
}

fn current_pos_is_only_row_of_seek_key(
    current_row_id: &RowKey,
    seek_key: &SeekKey<'_>,
    mv_cursor_type: &MvccCursorType,
) -> Result<bool> {
    Ok(match (current_row_id, seek_key, mv_cursor_type) {
        (RowKey::Int(current), SeekKey::TableRowId(target), MvccCursorType::Table) => {
            *current == *target
        }
        (RowKey::Record(current), SeekKey::IndexKey(target), MvccCursorType::Index(index_info)) => {
            // This is the check of `seek_key_names_one_row`. The seek key is decoded once
            // for both checks, because each seek with an equality operator comes here.
            let mut target_values = InlineValues::new();
            target.get_values_inline(&mut target_values)?;
            index_key_matches_at_most_one_row(
                target_values.len(),
                || {
                    Ok(target_values
                        .iter()
                        .any(|value| matches!(value, ValueRef::Null)))
                },
                index_info,
            )? && {
                let mut current_values = InlineValues::new();
                current.key.get_values_inline(&mut current_values)?;
                compare_immutable(
                    target_values.iter(),
                    current_values.iter(),
                    &index_info.key_info[..target.column_count()],
                )?
                .is_eq()
            }
        }
        _ => false,
    })
}

/// Whether at most one row can match the equality seek key `seek_key`.
fn seek_key_names_one_row(seek_key: &SeekKey<'_>, mv_cursor_type: &MvccCursorType) -> Result<bool> {
    Ok(match (seek_key, mv_cursor_type) {
        (SeekKey::TableRowId(_), MvccCursorType::Table) => true,
        (SeekKey::IndexKey(key), MvccCursorType::Index(index_info)) => {
            // The record header gives the number of values and the NULL values, so the
            // values are not decoded.
            index_key_matches_at_most_one_row(
                key.column_count(),
                || key.contains_null(),
                index_info,
            )?
        }
        _ => false,
    })
}

/// Whether at most one row can match an equality seek key with `column_count`
/// values. `contains_null` tells whether a value of the key is NULL.
fn index_key_matches_at_most_one_row(
    column_count: usize,
    contains_null: impl FnOnce() -> Result<bool>,
    index_info: &IndexInfo,
) -> Result<bool> {
    // num_cols counts the rowid when the index stores one. So a key this long
    // ends with the rowid, and two rows never share a rowid. An index without
    // a rowid (an index method's backing B-tree) stores each whole key once.
    if column_count == index_info.num_cols {
        return Ok(true);
    }
    // In a UNIQUE index, the indexed columns alone also name one row, unless a
    // value is NULL: a UNIQUE index can hold any number of rows with NULL there.
    let indexed_columns = index_info.num_cols - usize::from(index_info.has_rowid);
    Ok(index_info.is_unique && column_count == indexed_columns && !contains_null()?)
}

#[cfg(any(test, injected_yields))]
fn cursor_yield_key(tx_id: u64, table_id: MVTableId) -> u64 {
    // ASCII-ish "CURSORCR"
    // any large number will do
    const CURSOR_SELECTION_TAG: u64 = 0x4355_5253_4F52_4352;
    // Mix tx/table identity and add a per-family tag (here Cursor tag), so that we get a nice
    // yield plans
    // 17 here is arbitrary, any number would do.
    tx_id ^ (i64::from(table_id) as u64).rotate_left(17) ^ CURSOR_SELECTION_TAG
}

/// The cursor merges the rows of the MvStore and of the B-tree in key order. Each source has
/// a head: its next physical entry in the walk direction. See [`MvccLazyCursor::walk`].
#[derive(Debug, Clone)]
struct DualCursorPeek<A: ConcurrentAllocator = TursoAllocator> {
    /// Head of the MvStore
    mvcc_peek: CursorPeek<RowVersions<A>>,
    /// Head of the B-tree
    btree_peek: CursorPeek<()>,
}

impl<A: ConcurrentAllocator> Default for DualCursorPeek<A> {
    fn default() -> Self {
        Self {
            mvcc_peek: CursorPeek::default(),
            btree_peek: CursorPeek::default(),
        }
    }
}

/// The bound of an equality seek.
#[derive(Debug, Clone)]
struct EqBound {
    /// The seek key. The walk returns no row past it, and leaves a source past it
    /// unpositioned (`CursorPeek::SeekPast`).
    key: RowKey,
    /// Whether at most one row has the key. The B-tree, which holds a committed state, then
    /// has at most one entry with the key.
    one_row: bool,
    /// Whether the bound also limits the steps after the seek. See
    /// [`MvccLazyCursor::keep_eq_bound`].
    kept: bool,
}

/// The bound of an `eq_only` seek that stayed on the already-loaded unique row
/// without replacing [`MvccLazyCursor::eq_bound`], promoted only when the
/// caller invokes [`MvccLazyCursor::keep_eq_bound`].
#[derive(Debug, Clone)]
enum StayedEqSeek {
    None,
    CurrentRowKey,
    PrefixKey(RowKey),
}

/// The key of an MvStore entry, borrowed from the entry. The walk compares it with the keys
/// of its heads without a copy of the key.
#[derive(Clone, Copy)]
enum EntryKey<'k> {
    /// The key of a table row.
    Row(&'k RowKey),
    /// The key of an index row.
    Index(&'k SortableIndexKey),
}

impl EntryKey<'_> {
    /// Compares the key with `other` as `RowKey::cmp` compares the `RowKey` of the entry.
    fn cmp(self, other: &RowKey) -> Ordering {
        match (self, other) {
            (EntryKey::Row(key), other) => key.cmp(other),
            (EntryKey::Index(key), RowKey::Record(other)) => key.cmp(other.as_ref()),
            // RowKey orders Int before Record.
            (EntryKey::Index(_), RowKey::Int(_)) => Ordering::Greater,
        }
    }
}

#[derive(Debug, Clone)]
enum CursorPeek<V> {
    /// The source is not positioned. The walk starts it at the edge it walks from.
    Uninitialized,
    /// The source is on an entry that the cursor returned or found hidden. The walk steps
    /// the source once.
    Stale,
    /// The next entry of the source. Its visibility is not checked yet.
    Raw {
        key: RowKey,
        /// The MvStore chain of the entry. `()` for the B-tree.
        versions: V,
    },
    /// The source has no more entries in the walk direction.
    Exhausted,
    /// The source is not positioned. The walk positions it at the first entry past this
    /// key in the walk direction. An equality seek leaves the B-tree like this when it does
    /// not need the B-tree, so that only a later step pays for the B-tree seek.
    SeekPast(RowKey),
}

impl<V> Default for CursorPeek<V> {
    fn default() -> Self {
        Self::Uninitialized
    }
}

impl<V> CursorPeek<V> {
    fn raw_key(&self) -> Option<&RowKey> {
        match self {
            CursorPeek::Raw { key, .. } => Some(key),
            _ => None,
        }
    }

    /// Marks the head stale if it is on `key`, so that the next walk steps past it.
    fn consume(&mut self, key: &RowKey) {
        if self.raw_key() == Some(key) {
            *self = CursorPeek::Stale;
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MvccCursorType {
    Table,
    Index(Arc<IndexInfo>),
}

pub(super) type MvccEntry<'l, T, A = TursoAllocator> =
    Entry<'l, T, RowVersions<A>, BasicComparator, A>;

pub(super) type MvccIterator<'l, T, A = TursoAllocator> =
    Box<dyn Iterator<Item = MvccEntry<'l, T, A>> + Send + Sync>;

/// Extends the lifetime of a SkipMap iterator to `'static`.
///
/// # Why a macro instead of a function?
///
/// Rust's `crate::skiplist::map::Entry<'a, K, V>` is *invariant* over `K`, meaning
/// the lifetime `'a` cannot be coerced through a function boundary. When we try to pass
/// `Box<dyn Iterator<Item = Entry<'_, K, V>>>` to a function expecting a generic lifetime,
/// the compiler cannot unify the lifetimes across the function call.
///
/// A macro expands inline at the call site, avoiding the function boundary entirely and
/// allowing the explicit transmute with both source and destination types specified.
///
/// # Safety
///
/// The caller must ensure that the underlying `SkipMap` from which the iterator was created
/// outlives the returned iterator. This is guaranteed when:
/// - For table iterators: The `MvStore.rows` SkipMap is held in an `Arc<MvStore>` that
///   outlives the cursor.
/// - For index iterators: The `MvStore.index_rows` SkipMap is held in an `Arc<MvStore>`
///   that outlives the cursor.
macro_rules! static_iterator_hack {
    ($iter:expr, $key_type:ty) => {
        static_iterator_hack!($iter, $key_type, crate::alloc::TursoAllocator)
    };
    ($iter:expr, $key_type:ty, $alloc:ty) => {
        // SAFETY: See macro documentation above.
        unsafe {
            std::mem::transmute::<
                Box<
                    dyn Iterator<Item = crate::mvcc::cursor::MvccEntry<'_, $key_type, $alloc>>
                        + Send
                        + Sync,
                >,
                Box<
                    dyn Iterator<Item = crate::mvcc::cursor::MvccEntry<'static, $key_type, $alloc>>
                        + Send
                        + Sync,
                >,
            >($iter)
        }
    };
}

pub(crate) use static_iterator_hack;

/// Counts the work of an MvStore iterator that a cursor uses: one seek when it is made,
/// and one examined entry for each entry that it returns. All MvStore iterators of
/// cursors go through this function, so the counts do not depend on each call site.
/// In release builds it returns `iter` unchanged.
pub(super) fn counted_mvcc_iterator<T: 'static, A: ConcurrentAllocator>(
    iter: MvccIterator<'static, T, A>,
    work: CursorWorkRef<'_>,
) -> MvccIterator<'static, T, A> {
    work.mvcc_seek();
    #[cfg(debug_assertions)]
    {
        Box::new(CountedMvccIterator {
            inner: iter,
            work: work.handle(),
        })
    }
    #[cfg(not(debug_assertions))]
    {
        iter
    }
}

/// See [`counted_mvcc_iterator`].
#[cfg(debug_assertions)]
struct CountedMvccIterator<I> {
    inner: I,
    work: CursorWorkHandle,
}

#[cfg(debug_assertions)]
impl<I: Iterator> Iterator for CountedMvccIterator<I> {
    type Item = I::Item;

    fn next(&mut self) -> Option<I::Item> {
        let item = self.inner.next();
        if item.is_some() {
            cursor_work(&self.work).mvcc_entry_examined();
        }
        item
    }
}

/// Forward scan over `index_rows`, co-advanced with the B-tree cursor so the
/// per-row "is this B-tree row shadowed by MVCC?" check is an amortized-O(1)
/// merge step instead of an `index_rows.get()` (O(log N)) per scanned row.
/// Forward index cursors only. Call [`reset`](Self::reset) on any reposition.
/// The scan is monotonic.
///
/// Owns the [`MvStore::index_rows_epoch`] snapshot used to detect keys created
/// mid-scan (#7578). A mismatch reseeds from the current B-tree key.
pub(super) struct IndexShadowScan<A: ConcurrentAllocator = TursoAllocator> {
    state: IndexShadowScanState<A>,
    epoch: u64,
}

impl<A: ConcurrentAllocator> Default for IndexShadowScan<A> {
    fn default() -> Self {
        Self {
            state: IndexShadowScanState::default(),
            epoch: 0,
        }
    }
}

#[derive(Default)]
enum IndexShadowScanState<A: ConcurrentAllocator = TursoAllocator> {
    /// Not yet created; built lazily on the next shadow check.
    #[default]
    Uninitialized,
    /// Positioned at `key`, holding its version chain. The shadow bit is resolved
    /// lazily (only when a B-tree row matches this key exactly).
    Peeked {
        iter: MvccIterator<'static, Arc<SortableIndexKey>, A>,
        key: Arc<SortableIndexKey>,
        versions: RowVersions<A>,
    },
    /// Ran past the last version; every remaining B-tree row is visible.
    Exhausted,
}

impl<A: ConcurrentAllocator> IndexShadowScan<A> {
    /// Drop the current position so the next shadow check reseeds. Required on
    /// any B-tree reposition (seek/rewind). A scan left ahead of the new
    /// position would report a shadowed row as valid.
    fn reset(&mut self) {
        self.state = IndexShadowScanState::Uninitialized;
    }

    /// Advance `iter` to its next entry, cloning the key and version-chain `Arc`
    /// (both cheap) so no borrowed skiplist `Entry` is held afterward. The shadow
    /// bit is deliberately not resolved here. See [`IndexShadowScanState::Peeked`].
    fn advance(
        mut iter: MvccIterator<'static, Arc<SortableIndexKey>, A>,
    ) -> IndexShadowScanState<A> {
        match iter.next() {
            Some(entry) => IndexShadowScanState::Peeked {
                key: entry.key().clone(),
                versions: entry.value().clone(),
                iter,
            },
            None => IndexShadowScanState::Exhausted,
        }
    }

    /// Whether the B-tree row `key` is visible (not shadowed by an MVCC version),
    /// served from this co-positioned scan. Forward equivalent of
    /// [`MvStore::query_btree_version_is_valid`] for index keys.
    pub(super) fn btree_row_is_valid<Clock: LogicalClock>(
        &mut self,
        db: &MvStore<Clock, A>,
        table_id: MVTableId,
        tx_id: u64,
        key: &Arc<SortableIndexKey>,
        work: CursorWorkRef<'_>,
    ) -> Result<bool> {
        // Read the epoch before (re)seeding. If a key insert races past this
        // load, the next shadow check observes the mismatch and reseeds.
        let epoch = db.index_rows_epoch();
        if self.epoch != epoch {
            self.reset();
            self.epoch = epoch;
        }
        if matches!(self.state, IndexShadowScanState::Uninitialized) {
            // Scoped so the skiplist guard drops before later `db` borrows.
            let iter = {
                // Avoid allocating skiplist here with `try_get_or_insert_with`
                let index_rows = db.index_rows.get(&table_id);
                // Seed at the first index key >= the B-tree key rather than at
                // the start of `index_rows`, so a seek-initiated scan does not
                // re-walk every preceding version on its first row check.
                let iter_box: Box<
                    dyn Iterator<Item = MvccEntry<'_, Arc<SortableIndexKey>, A>> + Send + Sync,
                > = match index_rows {
                    Some(index_rows) => {
                        Box::new(index_rows.value().range::<SortableIndexKey, _>((
                            std::ops::Bound::Included(key.as_ref()),
                            std::ops::Bound::Unbounded,
                        )))
                    }
                    None => Box::new(std::iter::empty()),
                };
                counted_mvcc_iterator(
                    static_iterator_hack!(iter_box, Arc<SortableIndexKey>, A),
                    work,
                )
            };
            self.state = Self::advance(iter);
        }
        loop {
            match &self.state {
                // No version at or after this key -> B-tree row is visible.
                IndexShadowScanState::Exhausted => return Ok(true),
                IndexShadowScanState::Uninitialized => unreachable!("created just above"),
                IndexShadowScanState::Peeked {
                    key: scan_key,
                    versions,
                    ..
                } => match scan_key.as_ref().cmp(key.as_ref()) {
                    // No version exactly at this key -> visible.
                    std::cmp::Ordering::Greater => return Ok(true),
                    // Version present at this key -> resolve the shadow bit now,
                    // on the one key that actually matches a B-tree row.
                    std::cmp::Ordering::Equal => {
                        return Ok(!db.index_chain_invalidates_btree(versions, table_id, tx_id)?);
                    }
                    // Scan is behind the B-tree (a version-only key). Catch up below.
                    std::cmp::Ordering::Less => {}
                },
            }
            // Step the scan forward. Only the `Less` arm above falls through here.
            let IndexShadowScanState::Peeked { iter, .. } =
                std::mem::replace(&mut self.state, IndexShadowScanState::Uninitialized)
            else {
                unreachable!("Less arm matched Peeked")
            };
            self.state = Self::advance(iter);
        }
    }
}

pub struct MvccLazyCursor<Clock: LogicalClock + 'static, A: ConcurrentAllocator = TursoAllocator> {
    pub db: Arc<MvStore<Clock, A>>,
    /// Weak so a cursor retained past its statement (an index-method cursor
    /// parked on its connection) cannot keep the connection alive.
    #[cfg(any(test, injected_yields))]
    connection: crate::sync::Weak<Connection>,
    #[cfg(any(test, injected_yields))]
    yield_instance_id: u64,
    current_pos: CursorPosition<A>,
    /// Stateful MVCC table iterator if this is a table cursor.
    table_iterator: Option<MvccIterator<'static, RowID, A>>,
    /// Stateful MVCC index iterator if this is an index cursor.
    index_iterator: Option<MvccIterator<'static, Arc<SortableIndexKey>, A>>,
    mv_cursor_type: MvccCursorType,
    table_id: MVTableId,
    tx_id: u64,
    snapshot: MvccReadSnapshot,
    /// Reusable immutable record, used to allow better allocation strategy.
    reusable_immutable_record: Option<ImmutableRecord>,
    /// Eq-only table seek copies the occupying payload under the version lock.
    /// Passive GC can empty the live chain before Column.
    eq_seek_row: Option<Row>,
    /// Set once the B-tree is readable at this cursor's snapshot. It stays
    /// readable for the cursor's lifetime.
    btree_readable: bool,
    /// `None` only after [CursorTrait::recycle] took it for the pool of its pager.
    btree_cursor: Option<Box<dyn CursorTrait>>,
    null_flag: bool,
    creating_new_rowid: bool,
    state: Option<MvccLazyCursorState>,
    // we keep count_state separate to be able to call other public functions like rewind and next
    count_state: Option<CountState>,
    /// The heads of the merge walk. See [`Self::walk`].
    dual_peek: DualCursorPeek<A>,
    /// The direction in which the heads are the entries next to `current_pos`. `None` when
    /// they are not: after an existence probe, after an insert at another key, and while a
    /// reposition has not walked yet. A step then seeks past the current row first.
    heads_dir: Option<IterationDirection>,
    /// The bound of the last equality seek. The seek ends with its bound in place, and the
    /// next step or seek drops it, unless [`Self::keep_eq_bound`] kept it.
    eq_bound: Option<EqBound>,

    /// Deferred equality bound when an `eq_only` seek stayed on the current
    /// row. Kept separate from [`Self::eq_bound`] so an unkept `IdxDelete`
    /// seek does not drop an outer kept prefix bound.
    stayed_eq_seek: StayedEqSeek,

    /// The last key of the bounded range of the MvStore iterator, if the range is bounded.
    /// The MvStore head is `SeekPast` this key when the range ends. The range can last
    /// longer than `eq_bound`.
    mvcc_range_end: Option<RowKey>,
    /// Forward scan over `index_rows`; see [`IndexShadowScan`].
    index_shadow_scan: IndexShadowScan<A>,
    /// [`MvStore::table_rows_epoch`] or [`MvStore::index_rows_epoch`], by cursor
    /// type, read before the MVCC peek was taken.
    /// See [`Self::mvcc_head_is_stale`].
    mvcc_peek_epoch: u64,
    /// The state, the write counter and the abort flag of the cursor's transaction. See
    /// [`Self::mvcc_head_is_stale`] and [`Self::tx_should_abort`].
    tx_shared: Arc<TxSharedState>,
    /// The value of the write counter before the MVCC peek was taken.
    mvcc_peek_tx_writes: u64,
    /// The work counters of the statement that opened the cursor.
    /// See [`crate::vdbe::metrics::CursorWork`].
    work: CursorWorkHandle,
    /// The keys that this cursor read, so that COMMIT can check if another
    /// transaction changed them. Only a cursor with a [`CommitCheck`] in a
    /// BEGIN CONCURRENT transaction has them. They move to the read set of the
    /// transaction when the statement is done or the cursor closes. In a box,
    /// because most cursors have none.
    read_ranges: Option<Box<CursorReadRanges>>,
}

pub(crate) enum NextRowidResult {
    /// We need to go to the last rowid and intialize allocator
    Uninitialized,
    /// It was initialized, so we get a new rowid
    Next {
        new_rowid: i64,
        prev_rowid: Option<i64>,
    },
    /// We reached end of available rowids (i64::MAX), so we will have to try and find a random rowid.
    FindRandom,
}

impl<Clock: LogicalClock + 'static, A: ConcurrentAllocator> MvccLazyCursor<Clock, A> {
    /// Opens a cursor of the transaction `tx_id`. Each opener passes `mark`, so
    /// that a new opener cannot leave out the reads that COMMIT must check.
    pub(crate) fn new(
        db: Arc<MvStore<Clock, A>>,
        connection: &Arc<Connection>,
        tx_id: u64,
        root_page_or_table_id: i64,
        mv_cursor_type: MvccCursorType,
        btree_cursor: Box<dyn CursorTrait>,
        mark: CursorMark,
    ) -> Result<MvccLazyCursor<Clock, A>> {
        Self::open(
            db,
            connection,
            tx_id,
            root_page_or_table_id,
            btree_cursor,
            mark,
            |db, table_id| {
                Ok(match mv_cursor_type {
                    MvccCursorType::Index(index_info) => MvccCursorType::Index(
                        db.shared_index_info(table_id, |shared| *shared == *index_info)
                            .unwrap_or(index_info),
                    ),
                    MvccCursorType::Table => MvccCursorType::Table,
                })
            },
        )
    }

    /// As [Self::new], for a cursor on the keys of `index`. When the keys of
    /// the index have an IndexInfo that describes `index`, the cursor shares
    /// it. Thus the open builds an IndexInfo only for an index with no keys.
    pub(crate) fn new_on_index(
        db: Arc<MvStore<Clock, A>>,
        connection: &Arc<Connection>,
        tx_id: u64,
        root_page_or_table_id: i64,
        index: &Index,
        btree_cursor: Box<dyn CursorTrait>,
        mark: CursorMark,
    ) -> Result<MvccLazyCursor<Clock, A>> {
        Self::open(
            db,
            connection,
            tx_id,
            root_page_or_table_id,
            btree_cursor,
            mark,
            |db, table_id| {
                let index_info =
                    match db.shared_index_info(table_id, |shared| shared.describes(index)) {
                        Some(shared) => shared,
                        None => Arc::new(IndexInfo::new_from_index_in(index, db.allocator())?),
                    };
                Ok(MvccCursorType::Index(index_info))
            },
        )
    }

    /// Opens the cursor. `mv_cursor_type` gives the type of the cursor from
    /// the id of the table or the index that the cursor reads.
    fn open(
        db: Arc<MvStore<Clock, A>>,
        connection: &Arc<Connection>,
        tx_id: u64,
        root_page_or_table_id: i64,
        btree_cursor: Box<dyn CursorTrait>,
        mark: CursorMark,
        mv_cursor_type: impl FnOnce(&MvStore<Clock, A>, MVTableId) -> Result<MvccCursorType>,
    ) -> Result<MvccLazyCursor<Clock, A>> {
        turso_assert!(
            (&*btree_cursor as &dyn Any).is::<BTreeCursor>(),
            "BTreeCursor expected for mvcc cursor"
        );
        // Resolve the root page against this reader's snapshot: a PASSIVE checkpoint may have
        // dropped (and possibly reused) the page during collection while we still reference it at an
        // older snapshot. The WAL read mark keeps the pages readable; this keeps the in-memory
        // root_page -> table_id reverse lookup snapshot-consistent. See `retired_rootpages`.
        let snapshot = db.read_snapshot(tx_id)?;
        let tx_shared = db.tx_shared_state(tx_id)?;
        let table_id = if connection.experimental_mvcc_passive_checkpoint_enabled() {
            // Under PASSIVE checkpointing a transaction can capture a schema cookie older than
            // the drop committed within its own snapshot (the drop publishes its cookie after
            // the transaction reads the header, even though the drop's commit ts precedes the
            // transaction's begin ts). The compiled cursor then points at a positive root page
            // its snapshot already sees dropped. That is a stale-schema read, not an invariant
            // violation: reprepare against the current schema instead of panicking.
            db.try_get_table_id_from_root_page_at(root_page_or_table_id, snapshot.begin_ts)
                .ok_or(LimboError::SchemaUpdated)?
        } else {
            db.get_table_id_from_root_page_at(root_page_or_table_id, snapshot.begin_ts)
        };
        let mv_cursor_type = mv_cursor_type(&db, table_id)?;
        let read_ranges = Self::new_read_ranges(&tx_shared, table_id, mark);

        Ok(Self {
            db,
            #[cfg(any(test, injected_yields))]
            yield_instance_id: connection.next_yield_instance_id(),
            #[cfg(any(test, injected_yields))]
            connection: Arc::downgrade(connection),
            tx_id,
            snapshot,
            table_iterator: None,
            index_iterator: None,
            mv_cursor_type,
            current_pos: CursorPosition::BeforeFirst,
            table_id,
            reusable_immutable_record: None,
            eq_seek_row: None,
            btree_readable: false,
            btree_cursor: Some(btree_cursor),
            null_flag: false,
            creating_new_rowid: false,
            state: None,
            count_state: None,
            dual_peek: DualCursorPeek::default(),
            heads_dir: None,
            eq_bound: None,
            stayed_eq_seek: StayedEqSeek::None,
            mvcc_range_end: None,
            index_shadow_scan: IndexShadowScan::default(),
            mvcc_peek_epoch: 0,
            tx_shared,
            mvcc_peek_tx_writes: 0,
            work: new_cursor_work_handle(),
            read_ranges,
        })
    }

    /// The ranges that a new cursor of the table `table_id` records, if its
    /// transaction records them. See [`ReadTracking::check_for`].
    fn new_read_ranges(
        tx_shared: &TxSharedState,
        table_id: MVTableId,
        mark: CursorMark,
    ) -> Option<Box<CursorReadRanges>> {
        let check = tx_shared.read_tracking.check_for(mark)?;
        tx_shared.read_set.lock().recording_started(table_id, check);
        Some(Box::new(CursorReadRanges::new(check)))
    }

    /// Counts the work of this cursor in `work`, the counters of the statement that opens it.
    pub(crate) fn with_work_counters(mut self, work: CursorWorkHandle) -> Self {
        self.work = work;
        self
    }

    /// Forward-direction shadow check: `IndexShadowScan` fast-path for index
    /// cursors, the authoritative per-row lookup for table cursors.
    fn btree_row_is_valid_forward(&mut self, key: &RowKey) -> Result<bool> {
        let RowKey::Record(rec) = key else {
            return self.query_btree_version_is_valid(key);
        };
        cursor_work(&self.work).visibility_check();
        let valid = self.index_shadow_scan.btree_row_is_valid(
            &self.db,
            self.table_id,
            self.tx_id,
            rec,
            cursor_work(&self.work),
        )?;
        // Debug-only cross-check: any scan divergence (e.g. a missed reset)
        // fails the test suite instead of shipping.
        #[cfg(debug_assertions)]
        debug_assert_eq!(
            valid,
            self.db.query_btree_version_is_valid(
                self.table_id,
                &RowKey::Record(rec.clone()),
                self.tx_id
            )?,
            "index shadow scan diverged from query_btree_version_is_valid"
        );
        Ok(valid)
    }

    /// Returns the current row as an immutable record.
    fn current_row(&mut self) -> IOResultOr<Option<&crate::types::ImmutableRecord>> {
        if self.tx_should_abort() {
            return Err(LimboError::CommitDependencyAborted.into());
        }
        if self.get_null_flag() {
            return Ok(IOResult::Done(None));
        }
        tracing::trace!("current_row({:?})", self.current_pos);
        match &self.current_pos {
            CursorPosition::Loaded { in_btree: true, .. } => self.btree_cursor_mut().record(),
            CursorPosition::Loaded {
                in_btree: false,
                row_id,
                versions,
            } => {
                // Each move of the cursor invalidates the record. While the cursor stays on
                // the row, only a write of the own transaction or its end can change what
                // the cursor sees.
                let has_current_record = self
                    .reusable_immutable_record
                    .as_ref()
                    .is_some_and(|record| !record.is_invalidated())
                    && self.tx_shared.writes.load(AtomicOrdering::SeqCst)
                        == self.mvcc_peek_tx_writes
                    && self.tx_shared.state == TransactionState::Active;
                if has_current_record {
                    return Ok(IOResult::Done(self.reusable_immutable_record.as_ref()));
                }
                if self.reusable_immutable_record.is_none() {
                    // Each read below reserves the size of its row, so an empty record
                    // gets the room of the first row, not a guess.
                    self.reusable_immutable_record = Some(ImmutableRecord::new(0)?);
                }
                let record = self.reusable_immutable_record.as_mut().unwrap();

                let found = if let Some(versions) = versions {
                    // Fast path: serialize the visible version straight into our
                    // reusable record — like the btree cursor does with a cell —
                    // instead of cloning a `Row` first.
                    self.db
                        .read_visible_into_record(self.snapshot, row_id, versions, record)?
                } else {
                    // Cold fallback (seek-positioned, no cached chain): point
                    // lookup, then serialize.
                    let maybe_index_id = match &self.mv_cursor_type {
                        MvccCursorType::Index(_) => Some(self.table_id),
                        MvccCursorType::Table => None,
                    };
                    match self
                        .db
                        .read_from_table_or_index(self.tx_id, row_id, maybe_index_id)?
                    {
                        Some(row) => {
                            record.invalidate();
                            record.start_serialization(row.payload())?;
                            true
                        }
                        None => false,
                    }
                };

                if !found {
                    let Some(row) = self.eq_seek_row.as_ref().filter(|row| row.id == *row_id)
                    else {
                        if self.db.tx_should_abort(self.tx_id) {
                            return Err(LimboError::CommitDependencyAborted.into());
                        }
                        return Ok(IOResult::Done(None));
                    };
                    record.invalidate();
                    record.start_serialization(row.payload())?;
                }
                Ok(IOResult::Done(Some(record)))
            }
            CursorPosition::BeforeFirst => {
                // Before first is not a valid position, so we return none.
                Ok(IOResult::Done(None))
            }
            CursorPosition::End => Ok(IOResult::Done(None)),
        }
    }

    /// [`MvStore::tx_should_abort`] for the transaction of the cursor. The flag of the
    /// transaction only goes from false to true, so a false flag gives the same answer
    /// without the lookup of the transaction. [`Self::current_row`] checks it for each row.
    fn tx_should_abort(&self) -> bool {
        self.tx_shared.abort_now.load(AtomicOrdering::Acquire)
            && self.db.tx_should_abort(self.tx_id)
    }

    /// Whether COMMIT checks what the transaction of the cursor read.
    pub(crate) fn checks_reads_at_commit(&self) -> bool {
        self.tx_shared.read_tracking.checks_reads_at_commit()
    }

    /// Makes COMMIT fail if another transaction gives a row of the table of the
    /// cursor `key` in `columns`, with an INSERT or an UPDATE.
    #[turso_macros::spec(requires: self.checks_reads_at_commit())]
    pub(crate) fn add_new_row_check(&mut self, columns: &[NewRowCheckColumn], key: Box<[Value]>) {
        self.tx_shared
            .read_set
            .lock()
            .add_new_row_check(self.table_id, columns, key);
    }

    pub fn read_mvcc_current_row(&self) -> Result<Option<Row>> {
        let (row_id, versions) = match &self.current_pos {
            CursorPosition::Loaded {
                row_id,
                in_btree,
                versions,
            } if !in_btree => (row_id, versions),
            _ => panic!("invalid position to read current mvcc row"),
        };
        // Scan path: the range iterator already resolved this row's version
        // chain, so read it directly instead of a second skiplist lookup.
        if let Some(versions) = versions {
            return self
                .db
                .read_visible_from_versions(self.snapshot, row_id, versions);
        }
        let maybe_index_id = match &self.mv_cursor_type {
            MvccCursorType::Index(_) => Some(self.table_id),
            MvccCursorType::Table => None,
        };
        self.db
            .read_from_table_or_index(self.tx_id, row_id, maybe_index_id)
    }

    pub fn close(self) -> Result<()> {
        Ok(())
    }

    #[spec(
        ensures: |out| match out {
            Ok(IOResult::Done(NextRowidResult::Next { new_rowid, .. })) => {
                !self.db.table_rowid_has_live_version(self.table_id, *new_rowid)
            }
            _ => true,
        },
    )]
    pub(crate) fn start_new_rowid(&mut self) -> IOResultOr<NextRowidResult> {
        tracing::trace!("start_new_rowid");

        let allocator = self.db.get_rowid_allocator(&self.table_id);
        let locked = allocator.lock();
        if !locked {
            // Yield, some other cursor is generating new rowid
            return Ok(IOResult::IO(IOCompletions(Completion::new_yield())));
        }

        self.creating_new_rowid = true;
        let res = if allocator.is_uninitialized() {
            NextRowidResult::Uninitialized
        } else if let Some((next_rowid, prev_max_rowid)) = allocator.get_next_rowid() {
            NextRowidResult::Next {
                new_rowid: next_rowid,
                prev_rowid: prev_max_rowid,
            }
        } else {
            NextRowidResult::FindRandom
        };
        Ok(IOResult::Done(res))
    }

    pub(crate) fn initialize_max_rowid(&mut self, max_rowid: Option<i64>) -> Result<()> {
        let allocator = self.db.get_rowid_allocator(&self.table_id);
        turso_assert!(
            self.creating_new_rowid,
            "cursor didn't start creating new rowid"
        );
        allocator.initialize(max_rowid);
        Ok(())
    }

    /// Keeps the bound of the equality seek that just ended for the steps after it, until
    /// the next reposition. The VDBE calls this after `SeekGE` and `SeekLE` with `eq_only`:
    /// the loop that follows ends at the first key past the seek key (as with
    /// `OPFLAG_SEEKEQ` in SQLite). So the cursor does not position a source past the key.
    /// Other equality seeks, such as the seek of IdxDelete, do not keep the bound, because a
    /// later step can continue past the key.
    pub(crate) fn keep_eq_bound(&mut self) {
        match std::mem::replace(&mut self.stayed_eq_seek, StayedEqSeek::None) {
            StayedEqSeek::CurrentRowKey => {
                if let CursorPosition::Loaded { row_id, .. } = &self.current_pos {
                    self.eq_bound = Some(EqBound {
                        key: row_id.row_id.clone(),
                        one_row: true,
                        kept: true,
                    });
                }
            }
            StayedEqSeek::PrefixKey(key) => {
                self.eq_bound = Some(EqBound {
                    key,
                    one_row: true,
                    kept: true,
                });
            }
            StayedEqSeek::None => {
                if let Some(bound) = &mut self.eq_bound {
                    bound.kept = true;
                }
            }
        }
    }

    /// Allocate the next rowid from the (already initialized) allocator.
    /// Must be called while holding the allocator lock.
    #[spec(
        ensures: |out| match out {
            Some((rowid, _)) => !self.db.table_rowid_has_live_version(self.table_id, *rowid),
            None => true,
        },
    )]
    pub(crate) fn allocate_next_rowid(&self) -> Option<(i64, Option<i64>)> {
        let allocator = self.db.get_rowid_allocator(&self.table_id);
        allocator.get_next_rowid()
    }

    pub(crate) fn end_new_rowid(&mut self) {
        tracing::trace!(
            "end_new_rowid creating_new_rowid={}",
            self.creating_new_rowid
        );
        // if we started creating a new rowid, we need to unlock the allocator
        // this might be false if there was an error during `op_new_rowid` before calling `start_new_rowid` so we can call this function
        // in any case
        if self.creating_new_rowid {
            let allocator = self.db.get_rowid_allocator(&self.table_id);
            allocator.unlock();
            self.creating_new_rowid = false;
        }
    }

    fn get_current_pos(&self) -> CursorPosition<A> {
        self.current_pos.clone()
    }

    fn is_btree_allocated(&mut self) -> bool {
        // Dual gate (logical base-validity AND physical visibility): a PASSIVE checkpoint may
        // materialize this object's btree during collection. This cursor may read it only if the binding
        // covers our snapshot AND its pages were already durable when we pinned our read mark
        // (`visible_from <= observed_boundary`). A cursor that opened before checkpoint publish
        // materialization therefore stays version-store-only for its whole life and never seeks
        // the page its read mark can't see. See `MvStore::is_btree_readable_at`.
        if self.btree_readable {
            return true;
        }
        if !self.db.is_btree_readable_at(
            &self.table_id,
            self.snapshot.begin_ts,
            self.snapshot.read_mark,
        ) {
            return false;
        }
        if self.btree_cursor().root_page() < 0 {
            let Some(root) = self.db.current_root_page(&self.table_id) else {
                return false;
            };
            self.btree_cursor_mut().set_root_page(root as i64);
        }
        self.btree_readable = true;
        true
    }

    fn query_btree_version_is_valid(&self, key: &RowKey) -> Result<bool> {
        cursor_work(&self.work).visibility_check();
        cursor_work(&self.work).mvcc_point_lookup();
        self.db
            .query_btree_version_is_valid(self.table_id, key, self.tx_id)
    }

    fn mvcc_rows_epoch(&self) -> u64 {
        match self.mv_cursor_type {
            MvccCursorType::Table => self.db.table_rows_epoch(),
            MvccCursorType::Index(_) => self.db.index_rows_epoch(),
        }
    }

    /// Records the state of the MvStore before the MvStore head is positioned.
    fn note_mvcc_head_positioned(&mut self) {
        self.mvcc_peek_epoch = self.mvcc_rows_epoch();
        self.mvcc_peek_tx_writes = self.tx_shared.writes.load(AtomicOrdering::SeqCst);
    }

    /// Whether the MvStore head can be stale: a write of the cursor's own transaction came
    /// after the head was positioned. Such a write can add a key between the current row
    /// and the head, or change the chain that the head holds, and the MvStore iterator
    /// sees neither. Writes of other transactions are not visible to this transaction, so
    /// they do not make the head stale. A head that each foreign write made stale would
    /// examine the same hidden entries again after each page read.
    fn mvcc_head_is_stale(&mut self) -> bool {
        let epoch = self.mvcc_rows_epoch();
        if epoch == self.mvcc_peek_epoch {
            // Each write of the own transaction also changes the epoch. The epoch is one
            // atomic load, so it is checked first.
            return false;
        }
        if self.tx_shared.writes.load(AtomicOrdering::SeqCst) != self.mvcc_peek_tx_writes {
            return true;
        }
        self.mvcc_peek_epoch = epoch;
        false
    }

    /// Moves the cursor one row in `dir`. This is the body of `next` and `prev`.
    fn step(&mut self, dir: IterationDirection) -> IOResultOr<()> {
        match &self.state {
            Some(MvccLazyCursorState::Seek(..)) => return self.seek_past_current_row(dir),
            Some(MvccLazyCursorState::Walk(walk_dir)) => {
                turso_assert!(
                    *walk_dir == dir,
                    "a step continues a walk in the other direction"
                );
            }
            Some(state) => panic!("invalid state for a step: {state:?}"),
            None => {
                self.stayed_eq_seek = StayedEqSeek::None;

                match &self.current_pos {
                    CursorPosition::End if dir == IterationDirection::Forwards => {
                        return Ok(IOResult::Done(()));
                    }
                    CursorPosition::BeforeFirst if dir == IterationDirection::Backwards => {
                        return Ok(IOResult::Done(()));
                    }
                    CursorPosition::Loaded { row_id, .. } => {
                        if self.heads_dir != Some(dir) {
                            self.drop_eq_bound_unless_kept();
                            return self.seek_past_current_row(dir);
                        }
                        let current = row_id.row_id.clone();
                        self.drop_eq_bound_unless_kept();
                        self.dual_peek.mvcc_peek.consume(&current);
                        self.dual_peek.btree_peek.consume(&current);
                    }
                    // A step from the other edge starts at the first row in
                    // `dir`. `start_at_edge` closes any open read range (which
                    // uses an unkept `eq_bound` from a missed equality probe)
                    // before resetting `eq_bound`.
                    _ => self.start_at_edge(dir)?,
                }
                self.state = Some(MvccLazyCursorState::Walk(dir));
                inject_io_yield!(self, CursorYieldPoint::NextStart);
            }
        }
        if self.mvcc_head_is_stale() {
            // The write can come before the step, or while the step waits on IO.
            let start = match &self.current_pos {
                CursorPosition::Loaded { row_id, .. } => Bound::Excluded(row_id.row_id.clone()),
                _ => Bound::Unbounded,
            };
            self.position_mvcc_head(start, dir, None)?;
        }
        return_if_io!(self.walk(dir));
        self.state = None;
        self.invalidate_record();
        Ok(IOResult::Done(()))
    }

    /// Drops the bound of the last equality seek, unless [`Self::keep_eq_bound`] kept it.
    fn drop_eq_bound_unless_kept(&mut self) {
        if self.eq_bound.as_ref().is_some_and(|bound| !bound.kept) {
            self.eq_bound = None;
        }
    }

    /// Lands on the MvStore head if it matches the equality seek in progress and is visible.
    /// Call it only when the seek key matches at most one row: the B-tree then has no other
    /// visible match, so the seek does not read the B-tree. A later step positions the B-tree
    /// past the row.
    #[spec(requires: self.eq_bound.as_ref().is_some_and(|bound| bound.one_row))]
    fn land_on_visible_mvcc_head(&mut self, dir: IterationDirection) -> Result<bool> {
        let Some(key) = self.walkable_key(&self.dual_peek.mvcc_peek).cloned() else {
            return Ok(false);
        };
        let row = match self.view_mvcc_head()? {
            ChainView::Visible(row) => row,
            // The B-tree check of the same key does not need this chain, so the walk need
            // not check it again.
            ChainView::Hidden => {
                self.dual_peek.mvcc_peek = CursorPeek::Stale;
                return Ok(false);
            }
            ChainView::BtreeCovers => return Ok(false),
        };
        self.land_on_mvcc_head(row, dir);
        self.dual_peek.btree_peek = CursorPeek::SeekPast(key);
        Ok(true)
    }

    /// Moves to the first visible row past the current row in `dir`, with a seek of both
    /// sources. A step does this when the heads are not the entries next to the current
    /// row: after an insert, an existence probe, an equality seek that missed the B-tree,
    /// or a change of direction.
    fn seek_past_current_row(&mut self, dir: IterationDirection) -> IOResultOr<()> {
        let CursorPosition::Loaded { row_id, .. } = &self.current_pos else {
            unreachable!("only a cursor on a row seeks past it");
        };
        // seek() sets current_pos only when it is done, so a call that continues the
        // seek after IO uses the same key.
        let key = row_id.row_id.clone();
        let reads_without_range = self
            .read_ranges
            .as_ref()
            .is_some_and(|ranges| !matches!(&ranges.open, Some(open) if open.dir == dir));

        if self.state.is_none() && reads_without_range {
            // The walk continues from a row where no range of this direction is
            // open: after an existence probe, after a write, or when the walk
            // turns.
            self.close_read_range();
            self.open_read_range(Bound::Included(key.clone()), dir);
        }

        let op = match dir {
            IterationDirection::Forwards => SeekOp::GT,
            IterationDirection::Backwards => SeekOp::LT,
        };
        return_if_io!(match &key {
            RowKey::Int(rowid) => {
                self.seek_inner(SeekKey::TableRowId(*rowid), op, SeekRange::Continue)
            }
            RowKey::Record(record) => self.seek_inner(
                SeekKey::IndexKey(record.key.clone()),
                op,
                SeekRange::Continue,
            ),
        });
        self.invalidate_record();
        Ok(IOResult::Done(()))
    }

    /// Moves the cursor to the first row in `dir`. This is the body of `rewind` and `last`.
    fn move_to_edge(&mut self, dir: IterationDirection) -> IOResultOr<()> {
        if self.state.is_none() {
            // A cursor may be NullRow'd during outer-join unmatched emission.
            // Repositioning to a real row must clear that synthetic NULL state.
            self.set_null_flag(false);
            self.start_at_edge(dir)?;
            self.state = Some(MvccLazyCursorState::Walk(dir));
        } else if self.mvcc_head_is_stale() {
            // A write of this cursor's own transaction while the walk waited on IO can add
            // an MvStore version of a row that the MvStore iterator already passed. The walk
            // returned no row yet, so it can start the MvStore at the edge again.
            self.position_mvcc_head(Bound::Unbounded, dir, None)?;
        }
        turso_assert!(
            matches!(self.state, Some(MvccLazyCursorState::Walk(walk_dir)) if walk_dir == dir),
            "invalid state to move to an edge",
            { "state": format!("{:?}", self.state) }
        );
        return_if_io!(self.walk(dir));
        self.state = None;
        self.invalidate_record();
        Ok(IOResult::Done(()))
    }

    /// Puts both heads before the first entry of their source in `dir`.
    fn start_at_edge(&mut self, dir: IterationDirection) -> Result<()> {
        if self.read_ranges.is_some() {
            self.close_read_range();
            self.open_read_range(Bound::Unbounded, dir);
        }

        self.reset_dual_peek();
        self.position_mvcc_head(Bound::Unbounded, dir, None)
    }

    /// Moves to the first visible row in `dir` from the heads, and sets `current_pos`.
    ///
    /// The walk checks the visibility of only the head that comes first. If that head is
    /// hidden, only its source steps, and the other source stays where it is. So a walk
    /// examines only the entries before its result, plus one entry for each source. A head
    /// past the bound of an equality seek ends its source for the walk. All the state of
    /// the walk is in the heads, so a call that returned IO continues where it stopped.
    fn walk(&mut self, dir: IterationDirection) -> IOResultOr<()> {
        loop {
            if matches!(self.dual_peek.mvcc_peek, CursorPeek::Stale) {
                self.step_mvcc_head();
            }
            // A head that is not positioned is past the bound of an equality seek, so a walk
            // under that bound does not need it. The step above can end a bounded range, so
            // this check comes after it.
            if let (CursorPeek::SeekPast(key), None) = (&self.dual_peek.mvcc_peek, &self.eq_bound) {
                let key = key.clone();
                self.position_mvcc_head(Bound::Excluded(key), dir, None)?;
            }
            let btree_past_bound = self.eq_bound.is_some()
                && matches!(self.dual_peek.btree_peek, CursorPeek::SeekPast(_));
            if !btree_past_bound {
                return_if_io!(self.step_btree_head(dir));
            }
            let order = {
                let mvcc_key = self.walkable_key(&self.dual_peek.mvcc_peek);
                let btree_key = self.walkable_key(&self.dual_peek.btree_peek);
                match (mvcc_key, btree_key) {
                    (None, None) => None,
                    (Some(_), None) => Some(Ordering::Less),
                    (None, Some(_)) => Some(Ordering::Greater),
                    (Some(mvcc_key), Some(btree_key)) => Some(match dir {
                        IterationDirection::Forwards => mvcc_key.cmp(btree_key),
                        IterationDirection::Backwards => btree_key.cmp(mvcc_key),
                    }),
                }
            };
            let Some(order) = order else {
                self.current_pos = match dir {
                    IterationDirection::Forwards => CursorPosition::End,
                    IterationDirection::Backwards => CursorPosition::BeforeFirst,
                };
                self.heads_dir = Some(dir);
                return Ok(IOResult::Done(()));
            };
            // A tie checks a B-tree row that has an MvStore chain. That needs the
            // transaction, so a read after the transaction ended stops here.
            if order.is_eq() {
                self.db.check_tx_exists(self.tx_id)?;
            }
            // When the heads tie, the MvStore chain decides which row the key has.
            let chain = if order.is_gt() {
                None
            } else {
                Some(self.view_mvcc_head()?)
            };
            match chain {
                Some(ChainView::Visible(row)) => {
                    self.land_on_mvcc_head(row, dir);
                    return Ok(IOResult::Done(()));
                }
                Some(ChainView::BtreeCovers) if order.is_eq() => {
                    let key = self.btree_head_key();
                    self.land(key, true, None, dir);
                    return Ok(IOResult::Done(()));
                }
                // Only the MvStore has this key, and no version of it is visible.
                Some(_) if order.is_lt() => {
                    if let Some(row) = self.skip_hidden_mvcc_entries(dir)? {
                        self.land_on_mvcc_head(row, dir);
                        return Ok(IOResult::Done(()));
                    }
                }
                _ => {
                    let key = self.btree_head_key();
                    let valid = if order.is_eq() {
                        self.tied_btree_head_is_valid()?
                    } else {
                        self.btree_head_is_valid(&key, dir)?
                    };
                    if valid {
                        self.land(key, true, None, dir);
                        return Ok(IOResult::Done(()));
                    }
                    // The B-tree has no other entry with a key that names one row.
                    self.dual_peek.btree_peek = match &self.eq_bound {
                        Some(bound) if bound.one_row => CursorPeek::SeekPast(bound.key.clone()),
                        _ => CursorPeek::Stale,
                    };
                    if order.is_eq() {
                        self.dual_peek.mvcc_peek = CursorPeek::Stale;
                    }
                }
            }
        }
    }

    /// Steps the MvStore head past the hidden entries that come before the B-tree head, in
    /// one loop over the MvStore iterator. The walk calls it when the MvStore head comes
    /// first and is hidden. It stops at the first entry that the walk must not skip: an
    /// entry past the bound of an equality seek, an entry that does not come before the
    /// B-tree head, or a visible entry. That entry becomes the MvStore head. When the
    /// iterator ends, the head ends as in [`Self::step_mvcc_head`].
    ///
    /// For each entry, the loop does the same checks and counts the same work as a turn of
    /// the walk. It makes a head only for the entry where it stops, because a turn of the
    /// walk for each hidden entry costs more than the check of the entry. The B-tree head
    /// does not move while the MvStore head steps, so the loop does not step it.
    ///
    /// Returns the copy of the row when the entry where it stops is visible and comes
    /// first. The walk then lands on the MvStore head.
    #[spec(ensures: |out| !matches!(out, Ok(Some(_)))
        || matches!(self.dual_peek.mvcc_peek, CursorPeek::Raw { .. }))]
    fn skip_hidden_mvcc_entries(&mut self, dir: IterationDirection) -> Result<Option<Option<Row>>> {
        let take_payload = self.take_eq_payload();
        let Self {
            db,
            dual_peek,
            eq_bound,
            table_iterator,
            index_iterator,
            mv_cursor_type,
            mvcc_range_end,
            work,
            snapshot,
            table_id,
            ..
        } = self;
        let (snapshot, table_id, work) = (*snapshot, *table_id, cursor_work(work));
        let eq_bound = eq_bound.as_ref();
        let btree_key = Self::key_under_bound(&dual_peek.btree_peek, eq_bound);
        let btree_probe = match btree_key {
            Some(RowKey::Record(key)) => Some(IndexKeyProbe::new(&**key)),
            _ => None,
        };
        // The order of the B-tree head relative to an entry that comes before it.
        let btree_after = match dir {
            IterationDirection::Forwards => Ordering::Greater,
            IterationDirection::Backwards => Ordering::Less,
        };
        // Whether the walk checks the chain of the entry `key` before the B-tree head. This
        // is the order that a turn of the walk computes for the heads. The loop compares
        // the B-tree key with the entry in both directions. `Ord` makes that the reverse of
        // the comparison of the entry with the B-tree key, which a forward turn does.
        let comes_first = |key: EntryKey<'_>| {
            if eq_bound.is_some_and(|bound| !key.cmp(&bound.key).is_eq()) {
                return false;
            }
            let Some(btree_key) = btree_key else {
                return true;
            };
            let btree_order = match (key, &btree_probe) {
                (EntryKey::Index(key), Some(probe)) => probe.cmp(key),
                _ => key.cmp(btree_key).reverse(),
            };
            btree_order == btree_after
        };
        let stop = match mv_cursor_type {
            MvccCursorType::Table => {
                let iter = table_iterator
                    .as_mut()
                    .expect("the MvStore iterator is positioned");
                match (eq_bound, btree_key) {
                    // A table scan has no bound and a B-tree head with a rowid. The loop
                    // compares each rowid with the rowid of the B-tree head as integers,
                    // because the comparison of two `RowKey` values costs more.
                    (None, Some(RowKey::Int(btree_rowid))) => {
                        let btree_rowid = *btree_rowid;
                        Self::skip_hidden_table_entries(
                            db,
                            iter,
                            snapshot,
                            table_id,
                            take_payload,
                            work,
                            |key| match (key, dir) {
                                (RowKey::Int(key), IterationDirection::Forwards) => {
                                    *key < btree_rowid
                                }
                                (RowKey::Int(key), IterationDirection::Backwards) => {
                                    *key > btree_rowid
                                }
                                (key, _) => comes_first(EntryKey::Row(key)),
                            },
                        )?
                    }
                    _ => Self::skip_hidden_table_entries(
                        db,
                        iter,
                        snapshot,
                        table_id,
                        take_payload,
                        work,
                        |key| comes_first(EntryKey::Row(key)),
                    )?,
                }
            }
            MvccCursorType::Index(_) => {
                turso_assert!(!take_payload, "an index cursor takes no copy of a row");
                let iter = index_iterator
                    .as_mut()
                    .expect("the MvStore iterator is positioned");
                match (eq_bound, &btree_probe) {
                    // An index scan has no bound and a B-tree head. The loop compares each
                    // key with the probe of the B-tree key only, so that it does not check
                    // the bound and the B-tree key of the other cases for each entry.
                    (None, Some(probe)) => {
                        Self::skip_hidden_index_entries(db, iter, snapshot, work, |key| {
                            probe.cmp(key) == btree_after
                        })?
                    }
                    _ => Self::skip_hidden_index_entries(db, iter, snapshot, work, |key| {
                        comes_first(EntryKey::Index(key))
                    })?,
                }
            }
        };
        let Some((key, versions, row)) = stop else {
            dual_peek.mvcc_peek = match mvcc_range_end {
                Some(key) => CursorPeek::SeekPast(key.clone()),
                None => CursorPeek::Exhausted,
            };
            return Ok(None);
        };
        dual_peek.mvcc_peek = CursorPeek::Raw { key, versions };
        Ok(row)
    }

    /// The loop of [`Self::skip_hidden_mvcc_entries`] over the entries of a table.
    /// `comes_first` tells if the walk checks the chain of the entry with a rowid before the
    /// B-tree head. The caller gives a closure that it made for its case, so that the loop
    /// does not do the checks of the other cases.
    ///
    /// Returns the entry where the loop stops, and the copy of its row if it is visible
    /// and comes first. Returns None when the iterator ends.
    #[allow(clippy::type_complexity)]
    #[inline(always)]
    fn skip_hidden_table_entries(
        db: &MvStore<Clock, A>,
        iter: &mut MvccIterator<'static, RowID, A>,
        snapshot: MvccReadSnapshot,
        table_id: MVTableId,
        take_payload: bool,
        work: CursorWorkRef<'_>,
        comes_first: impl Fn(&RowKey) -> bool,
    ) -> Result<Option<(RowKey, RowVersions<A>, Option<Option<Row>>)>> {
        for entry in iter {
            let RowID {
                table_id: entry_table_id,
                row_id: key,
            } = entry.key();
            // All tables share one map, so an entry of another table ends this one.
            if *entry_table_id != table_id {
                break;
            }
            let row = if comes_first(key) {
                work.visibility_check();
                let versions = entry.value().read();
                let ChainView::Visible(version) =
                    db.view_of_versions(snapshot, table_id, key, &versions)?
                else {
                    continue;
                };
                Some(take_payload.then(|| {
                    version.row(&RowID {
                        table_id,
                        row_id: key.clone(),
                    })
                }))
            } else {
                None
            };
            return Ok(Some((key.clone(), entry.value().clone(), row)));
        }
        Ok(None)
    }

    /// The loop of [`Self::skip_hidden_mvcc_entries`] over the entries of an index. See
    /// [`Self::skip_hidden_table_entries`]. An index cursor takes no copy of a row.
    #[allow(clippy::type_complexity)]
    #[inline(always)]
    fn skip_hidden_index_entries(
        db: &MvStore<Clock, A>,
        iter: &mut MvccIterator<'static, Arc<SortableIndexKey>, A>,
        snapshot: MvccReadSnapshot,
        work: CursorWorkRef<'_>,
        comes_first: impl Fn(&SortableIndexKey) -> bool,
    ) -> Result<Option<(RowKey, RowVersions<A>, Option<Option<Row>>)>> {
        for entry in iter {
            let key = entry.key();
            let row = if comes_first(key) {
                work.visibility_check();
                if db
                    .find_visible_version(snapshot, &entry.value().read())?
                    .is_none()
                {
                    continue;
                }
                Some(None)
            } else {
                None
            };
            return Ok(Some((
                RowKey::Record(key.clone()),
                entry.value().clone(),
                row,
            )));
        }
        Ok(None)
    }

    /// Lands on the MvStore head. `row` is the copy of the row from the view of its chain.
    fn land_on_mvcc_head(&mut self, row: Option<Row>, dir: IterationDirection) {
        if row.is_some() {
            self.eq_seek_row = row;
        }
        let CursorPeek::Raw { key, versions } = &self.dual_peek.mvcc_peek else {
            unreachable!("the MvStore head holds an entry");
        };
        let (key, versions) = (key.clone(), versions.clone());
        self.land(key, false, Some(versions), dir);
    }

    /// The key of the B-tree head.
    fn btree_head_key(&self) -> RowKey {
        self.dual_peek
            .btree_peek
            .raw_key()
            .cloned()
            .expect("the B-tree head holds an entry")
    }

    /// The key of a head that the walk can return: a head past the bound of an equality
    /// seek ends its source for the walk.
    fn walkable_key<'p, V>(&self, peek: &'p CursorPeek<V>) -> Option<&'p RowKey> {
        Self::key_under_bound(peek, self.eq_bound.as_ref())
    }

    /// See [`Self::walkable_key`].
    fn key_under_bound<'p, V>(
        peek: &'p CursorPeek<V>,
        eq_bound: Option<&EqBound>,
    ) -> Option<&'p RowKey> {
        let key = peek.raw_key()?;
        match eq_bound {
            // For an index, the bound can be a prefix of the key. The comparison of
            // SortableIndexKey compares only the columns that both keys have.
            Some(bound) if !key.cmp(&bound.key).is_eq() => None,
            _ => Some(key),
        }
    }

    /// What this cursor sees in the chain of the MvStore head.
    fn view_mvcc_head(&self) -> Result<ChainView> {
        let CursorPeek::Raw { key, versions } = &self.dual_peek.mvcc_peek else {
            unreachable!("the MvStore head holds an entry");
        };
        cursor_work(&self.work).visibility_check();
        self.db.cursor_view_of_chain(
            self.snapshot,
            self.table_id,
            key,
            versions,
            self.take_eq_payload(),
        )
    }

    /// Whether the walk copies the visible version of a table row into `eq_seek_row`: only
    /// under the bound of a rowid seek. Passive GC can empty the chain before Column reads it.
    fn take_eq_payload(&self) -> bool {
        matches!(
            self.eq_bound,
            Some(EqBound {
                key: RowKey::Int(_),
                ..
            })
        )
    }

    /// Whether the B-tree head is visible when the MvStore head has the same key. The
    /// MvStore head holds the chain of that key, so no skiplist search is necessary.
    fn tied_btree_head_is_valid(&self) -> Result<bool> {
        let CursorPeek::Raw { versions, .. } = &self.dual_peek.mvcc_peek else {
            unreachable!("the MvStore head holds an entry");
        };
        cursor_work(&self.work).visibility_check();
        self.db
            .chain_leaves_btree_row_valid(self.tx_id, self.table_id, &versions.read())
    }

    /// Whether the B-tree row `key` is visible: no MvStore version hides it.
    fn btree_head_is_valid(&mut self, key: &RowKey, dir: IterationDirection) -> Result<bool> {
        // A seek usually checks one or two B-tree rows. A point lookup is cheaper for them
        // than a new forward scan, which seeks the MvStore again.
        let seeking = matches!(self.state, Some(MvccLazyCursorState::Seek(..)));
        match dir {
            IterationDirection::Forwards if !seeking => self.btree_row_is_valid_forward(key),
            _ => self.query_btree_version_is_valid(key),
        }
    }

    fn land(
        &mut self,
        key: RowKey,
        in_btree: bool,
        versions: Option<RowVersions<A>>,
        dir: IterationDirection,
    ) {
        self.current_pos = CursorPosition::Loaded {
            row_id: RowID {
                table_id: self.table_id,
                row_id: key,
            },
            in_btree,
            versions,
        };
        self.heads_dir = Some(dir);
    }

    /// Positions the MvStore iterator at the first entry from `start` in `dir`, and sets the
    /// MvStore head to that entry. It does not check the visibility of the entry. With `end`,
    /// the iterator stops after the entries that are equal to `end`.
    fn position_mvcc_head(
        &mut self,
        start: Bound<RowKey>,
        dir: IterationDirection,
        end: Option<RowKey>,
    ) -> Result<()> {
        self.note_mvcc_head_positioned();
        self.table_iterator = None;
        self.index_iterator = None;
        self.mvcc_range_end.clone_from(&end);
        fn range<K>(
            start: Bound<K>,
            end: Option<K>,
            dir: IterationDirection,
        ) -> (Bound<K>, Bound<K>) {
            match (end, dir) {
                (Some(end), IterationDirection::Forwards) => (start, Bound::Included(end)),
                (Some(end), IterationDirection::Backwards) => (Bound::Included(end), start),
                (None, _) => create_seek_range(start, dir),
            }
        }
        match &self.mv_cursor_type {
            MvccCursorType::Table => {
                let table_id = self.table_id;
                let row_id = |row_id| RowID { table_id, row_id };
                let start = match start {
                    Bound::Included(key) => Bound::Included(row_id(key)),
                    Bound::Excluded(key) => Bound::Excluded(row_id(key)),
                    // All tables share one map, so the range starts at the edge of this table.
                    Bound::Unbounded => Bound::Included(row_id(RowKey::Int(match dir {
                        IterationDirection::Forwards => i64::MIN,
                        IterationDirection::Backwards => i64::MAX,
                    }))),
                };
                let range = range(start, end.map(row_id), dir);
                let iter_box: Box<dyn Iterator<Item = MvccEntry<'_, RowID, A>> + Send + Sync> =
                    match dir {
                        IterationDirection::Forwards => Box::new(self.db.rows.range(range)),
                        IterationDirection::Backwards => Box::new(self.db.rows.range(range).rev()),
                    };
                self.table_iterator = Some(counted_mvcc_iterator(
                    static_iterator_hack!(iter_box, RowID, A),
                    cursor_work(&self.work),
                ));
            }
            MvccCursorType::Index(_) => {
                // The skip list compares each key on the search path and each key of the
                // walk with a bound. A probe reads the first integer of the bound once.
                let start = match start {
                    Bound::Included(RowKey::Record(key)) => {
                        Bound::Included(IndexKeyProbe::new(key))
                    }
                    Bound::Excluded(RowKey::Record(key)) => {
                        Bound::Excluded(IndexKeyProbe::new(key))
                    }
                    Bound::Unbounded => Bound::Unbounded,
                    _ => unreachable!("index keys are records"),
                };
                let end = end.map(|key| match key {
                    RowKey::Record(key) => IndexKeyProbe::new(key),
                    RowKey::Int(_) => unreachable!("index keys are records"),
                });
                let range = range(start, end, dir);
                let index_rows = self.db.get_or_create_index_rows(self.table_id)?;
                let index_rows = index_rows.value();
                let iter_box: Box<
                    dyn Iterator<Item = MvccEntry<'_, Arc<SortableIndexKey>, A>> + Send + Sync,
                > = match (range, dir) {
                    // A walk from an edge of the index has no bound. The step of an iterator
                    // over the full map costs less than the step of a range, which checks
                    // the bounds.
                    ((Bound::Unbounded, Bound::Unbounded), IterationDirection::Forwards) => {
                        Box::new(index_rows.iter())
                    }
                    ((Bound::Unbounded, Bound::Unbounded), IterationDirection::Backwards) => {
                        Box::new(index_rows.iter().rev())
                    }
                    (range, IterationDirection::Forwards) => Box::new(index_rows.range(range)),
                    (range, IterationDirection::Backwards) => {
                        Box::new(index_rows.range(range).rev())
                    }
                };
                self.index_iterator = Some(counted_mvcc_iterator(
                    static_iterator_hack!(iter_box, Arc<SortableIndexKey>, A),
                    cursor_work(&self.work),
                ));
            }
        }
        self.step_mvcc_head();
        Ok(())
    }

    /// Sets the MvStore head to the next entry of the MvStore iterator.
    fn step_mvcc_head(&mut self) {
        let table_id = self.table_id;
        let end = match &self.mvcc_range_end {
            Some(key) => CursorPeek::SeekPast(key.clone()),
            None => CursorPeek::Exhausted,
        };
        self.dual_peek.mvcc_peek = match &self.mv_cursor_type {
            MvccCursorType::Table => {
                let iter = self
                    .table_iterator
                    .as_mut()
                    .expect("the MvStore iterator is positioned");
                match iter.next() {
                    // All tables share one map, so an entry of another table ends this one.
                    Some(entry) if entry.key().table_id == table_id => CursorPeek::Raw {
                        key: entry.key().row_id.clone(),
                        versions: entry.value().clone(),
                    },
                    _ => end,
                }
            }
            MvccCursorType::Index(_) => {
                let iter = self
                    .index_iterator
                    .as_mut()
                    .expect("the MvStore iterator is positioned");
                match iter.next() {
                    Some(entry) => CursorPeek::Raw {
                        key: RowKey::Record(entry.key().clone()),
                        versions: entry.value().clone(),
                    },
                    None => end,
                }
            }
        };
    }

    /// Moves the B-tree one entry in `dir` if its head is stale, or to its first entry in
    /// `dir` if its head is not positioned, and sets the B-tree head to that entry.
    fn step_btree_head(&mut self, dir: IterationDirection) -> IOResultOr<()> {
        loop {
            let from_edge = match &self.dual_peek.btree_peek {
                CursorPeek::Uninitialized => true,
                CursorPeek::Stale => false,
                CursorPeek::SeekPast(_) => {
                    return_if_io!(self.seek_btree_past_key(dir));
                    continue;
                }
                CursorPeek::Raw { .. } | CursorPeek::Exhausted => {
                    return Ok(IOResult::Done(()));
                }
            };
            if !self.is_btree_allocated() {
                self.dual_peek.btree_peek = CursorPeek::Exhausted;
                return Ok(IOResult::Done(()));
            }
            match (from_edge, dir) {
                (true, IterationDirection::Forwards) => {
                    return_if_io!(self.btree_cursor_mut().rewind())
                }
                (true, IterationDirection::Backwards) => {
                    return_if_io!(self.btree_cursor_mut().last())
                }
                (false, IterationDirection::Forwards) => {
                    return_if_io!(self.btree_cursor_mut().next())
                }
                (false, IterationDirection::Backwards) => {
                    return_if_io!(self.btree_cursor_mut().prev())
                }
            }
            if from_edge {
                cursor_work(&self.work).btree_seek();
            }
            self.set_btree_head_from_cursor()?;
            match dir {
                IterationDirection::Forwards => {
                    inject_io_yield!(self, CursorYieldPoint::AdvanceBtreeForwardProgress)
                }
                IterationDirection::Backwards => {
                    inject_io_yield!(self, CursorYieldPoint::AdvanceBtreeBackwardProgress)
                }
            }
        }
    }

    /// Positions the B-tree at the first entry past the key of a `SeekPast` head in `dir`.
    fn seek_btree_past_key(&mut self, dir: IterationDirection) -> IOResultOr<()> {
        let CursorPeek::SeekPast(key) = &self.dual_peek.btree_peek else {
            unreachable!("the B-tree head is not positioned");
        };
        let key = key.clone();
        if !self.is_btree_allocated() {
            self.dual_peek.btree_peek = CursorPeek::Exhausted;
            return Ok(IOResult::Done(()));
        }
        let op = match dir {
            IterationDirection::Forwards => SeekOp::GT,
            IterationDirection::Backwards => SeekOp::LT,
        };
        let result = return_if_io!(match &key {
            RowKey::Int(rowid) => self
                .btree_cursor_mut()
                .seek(SeekKey::TableRowId(*rowid), op),
            RowKey::Record(record) => self
                .btree_cursor_mut()
                .seek(SeekKey::IndexKey(record.key.clone()), op),
        });
        cursor_work(&self.work).btree_seek();
        match result {
            SeekResult::Found => self.set_btree_head_from_cursor()?,
            SeekResult::TryAdvance => self.dual_peek.btree_peek = CursorPeek::Stale,
            SeekResult::NotFound => self.dual_peek.btree_peek = CursorPeek::Exhausted,
        }
        Ok(IOResult::Done(()))
    }

    /// Sets the B-tree head to the entry that the B-tree cursor is on.
    fn set_btree_head_from_cursor(&mut self) -> Result<()> {
        let key = if self.btree_cursor().has_record() {
            self.get_btree_current_key()?
        } else {
            None
        };
        self.dual_peek.btree_peek = match key {
            Some(key) => CursorPeek::Raw { key, versions: () },
            None => CursorPeek::Exhausted,
        };
        Ok(())
    }

    /// Get the current key from btree cursor
    fn get_btree_current_key(&mut self) -> Result<Option<RowKey>> {
        cursor_work(&self.work).btree_row_examined();
        match &self.mv_cursor_type {
            MvccCursorType::Table => {
                let maybe_rowid = loop {
                    match self.btree_cursor_mut().rowid()? {
                        IOResult::Done(maybe_rowid) => {
                            break maybe_rowid.map(RowKey::Int);
                        }
                        IOResult::IO(c) => {
                            c.wait(self.btree_cursor().get_pager().io.as_ref())?;
                            // FIXME: sync IO hack
                        }
                    }
                };
                Ok(maybe_rowid)
            }
            MvccCursorType::Index(index_info) => {
                let maybe_record = loop {
                    // A borrow of the field, not of `self`: the record stays borrowed
                    // while `index_info` and `self.db` are read.
                    let btree_cursor = self
                        .btree_cursor
                        .as_deref_mut()
                        .expect("only recycle takes the b-tree cursor");
                    match btree_cursor.record()? {
                        IOResult::Done(maybe_record) => {
                            break maybe_record;
                        }
                        IOResult::IO(c) => {
                            c.wait(self.btree_cursor().get_pager().io.as_ref())?;
                            // FIXME: sync IO hack
                        }
                    }
                };
                let Some(record) = maybe_record else {
                    return Ok(None);
                };
                let key = SortableIndexKey::new_from_payload_in(
                    record,
                    index_info.clone(),
                    self.db.allocator(),
                )?;
                Ok(Some(RowKey::Record(Arc::new(key))))
            }
        }
    }

    /// The key of `seek_key` as the cursor compares it with its heads.
    fn seek_row_key(&self, seek_key: &SeekKey<'_>) -> Result<RowKey> {
        Ok(match seek_key {
            SeekKey::TableRowId(row_id) => RowKey::Int(*row_id),
            SeekKey::IndexKey(index_key) => {
                let MvccCursorType::Index(index_info) = &self.mv_cursor_type else {
                    panic!("SeekKey::IndexKey requires Index cursor type");
                };
                let num_cols = index_key.column_count();
                // A key with all the columns of the index, such as the key that IdxInsert
                // seeks with, has the same IndexInfo as the cursor, so the cursor shares its
                // own.
                let index_info = if num_cols == index_info.num_cols {
                    index_info.clone()
                } else {
                    Arc::new(IndexInfo::new_in(
                        index_info.key_info.iter().cloned(),
                        index_info.has_rowid,
                        num_cols,
                        index_info.is_unique,
                        self.db.allocator(),
                    )?)
                };
                RowKey::Record(Arc::new(SortableIndexKey::new_from_payload_in(
                    index_key,
                    index_info,
                    self.db.allocator(),
                )?))
            }
        })
    }

    /// Lands an equality seek on the B-tree head without a seek of either
    /// source, when the last walk ended at the bound of the last equality seek
    /// and the B-tree head that it left is the one row of `seek_key`. A loop
    /// that probes a UNIQUE index in key order does this: each `Next` stops at
    /// the bound, and the next probe asks for the key of the B-tree head. `key`
    /// is the [`Self::seek_row_key`] of `seek_key`.
    fn seek_parked_btree_head(
        &mut self,
        seek_key: &SeekKey<'_>,
        key: &RowKey,
        op: SeekOp,
    ) -> Result<bool> {
        let dir = op.iteration_direction();
        let walk_ended = match dir {
            IterationDirection::Forwards => matches!(self.current_pos, CursorPosition::End),
            IterationDirection::Backwards => {
                matches!(self.current_pos, CursorPosition::BeforeFirst)
            }
        };
        // Only a walk under a bound leaves a B-tree head at the end: without a bound, the
        // walk returns that head.
        if !walk_ended
            || self.eq_bound.is_none()
            || self.heads_dir != Some(dir)
            || self.mvcc_head_is_stale()
            || !matches!(self.dual_peek.btree_peek, CursorPeek::Raw { .. })
            || !seek_key_names_one_row(seek_key, &self.mv_cursor_type)?
        {
            return Ok(false);
        }

        let btree_key = self.btree_head_key();

        // For an index, the seek key can be a prefix of the B-tree key. The comparison of
        // SortableIndexKey compares only the columns that both keys have.
        if !btree_key.cmp(key).is_eq() || !self.query_btree_version_is_valid(&btree_key)? {
            return Ok(false);
        }
        self.set_null_flag(false);
        self.invalidate_record();
        self.eq_bound = Some(EqBound {
            key: key.clone(),
            one_row: true,
            kept: false,
        });
        // The MvStore has no visible row with this key, because the B-tree row is valid and
        // the key names one row. A step past the bound positions the MvStore after the key.
        self.dual_peek.mvcc_peek = CursorPeek::SeekPast(key.clone());
        self.land(btree_key, true, None, dir);
        Ok(true)
    }

    /// Positions the MvStore head at the first entry that `seek_key` and `op`
    /// select, and sets the bound of an equality seek. `key` is the
    /// [`Self::seek_row_key`] of `seek_key`.
    fn position_mvcc_head_at_seek_key(
        &mut self,
        key: RowKey,
        seek_key: &SeekKey<'_>,
        op: SeekOp,
    ) -> Result<()> {
        let mut end = None;
        if op.eq_only() {
            // An equality seek returns only rows with this key, so the walk stops at the
            // first entry past it in each source.
            self.eq_bound = Some(EqBound {
                key: key.clone(),
                one_row: seek_key_names_one_row(seek_key, &self.mv_cursor_type)?,
                kept: false,
            });
            end = Some(key.clone());
        }

        self.position_mvcc_head(first_key_of_seek(key, op), op.iteration_direction(), end)
    }

    /// Reset dual peek state (called on rewind/last/seek)
    fn reset_dual_peek(&mut self) {
        self.dual_peek = DualCursorPeek::default();
        self.table_iterator = None;
        self.index_iterator = None;
        self.heads_dir = None;
        self.eq_bound = None;
        self.stayed_eq_seek = StayedEqSeek::None;
        self.eq_seek_row = None;
        // The forward scan is monotonic; a reposition invalidates it.
        self.index_shadow_scan.reset();
    }

    /// The B-tree cursor that this cursor reads the rows of the B-tree with.
    fn btree_cursor(&self) -> &dyn CursorTrait {
        self.btree_cursor
            .as_deref()
            .expect("only recycle takes the b-tree cursor")
    }

    fn btree_cursor_mut(&mut self) -> &mut dyn CursorTrait {
        self.btree_cursor
            .as_deref_mut()
            .expect("only recycle takes the b-tree cursor")
    }
}

impl<Clock: LogicalClock + 'static, A: ConcurrentAllocator> Drop for MvccLazyCursor<Clock, A> {
    fn drop(&mut self) {
        // Release the per-table RowidAllocator lock if a Statement was dropped
        // while paused at an op_new_rowid IO yield. end_new_rowid is a no-op
        // when creating_new_rowid is false, so this is safe in every case.
        self.end_new_rowid();
        self.stop_recording_reads();
    }
}

impl<Clock: LogicalClock + 'static, A: ConcurrentAllocator> CursorTrait
    for MvccLazyCursor<Clock, A>
{
    fn last(&mut self) -> IOResultOr<()> {
        self.move_to_edge(IterationDirection::Backwards)
    }

    /// Move the cursor to the next row. Returns true if the cursor moved to the next row, false if the cursor is at the end of the table.
    fn next(&mut self) -> IOResultOr<()> {
        self.step(IterationDirection::Forwards)
    }

    /// Move the cursor to the previous row. Returns true if the cursor moved, false if at the beginning.
    fn prev(&mut self) -> IOResultOr<()> {
        self.step(IterationDirection::Backwards)
    }

    fn rowid(&mut self) -> IOResultOr<Option<i64>> {
        if self.get_null_flag() {
            return Ok(IOResult::Done(None));
        }
        let rowid = match &self.current_pos {
            CursorPosition::Loaded {
                row_id,
                in_btree: _,
                ..
            } => match &row_id.row_id {
                RowKey::Int(id) => Some(*id),
                RowKey::Record(sortable_key) => {
                    // For index cursors, the rowid is stored in the last column of the index record
                    let MvccCursorType::Index(index_info) = &self.mv_cursor_type else {
                        panic!("RowKey::Record requires Index cursor type");
                    };
                    if index_info.has_rowid {
                        Some(crate::types::index_rowid(sortable_key.key.get_payload())?)
                    } else {
                        crate::bail_parse_error!("Indexes without rowid are not supported in MVCC");
                    }
                }
            },
            CursorPosition::BeforeFirst => None,
            CursorPosition::End => None,
        };
        Ok(IOResult::Done(rowid))
    }

    fn record(&mut self) -> IOResultOr<Option<&crate::types::ImmutableRecord>> {
        self.current_row()
    }

    fn seek_unpacked(&mut self, registers: &[Register], op: SeekOp) -> IOResultOr<SeekResult> {
        let record = ImmutableRecord::from_registers(registers, registers.len())?;
        self.seek(SeekKey::IndexKey(record.as_record_ref()), op)
    }

    fn seek(&mut self, seek_key: SeekKey<'_>, op: SeekOp) -> IOResultOr<SeekResult> {
        self.seek_inner(seek_key, op, SeekRange::Start)
    }

    /// Insert a row into the table or index.
    /// Sets the cursor to the inserted row.
    fn insert(&mut self, key: &BTreeKey) -> IOResultOr<()> {
        let row_id = match key {
            BTreeKey::TableRowId((rowid, _)) => RowID::new(self.table_id, RowKey::Int(*rowid)),
            BTreeKey::IndexKey(record) | BTreeKey::NewIndexKey(record) => {
                let MvccCursorType::Index(index_info) = &self.mv_cursor_type else {
                    panic!("BTreeKey::IndexKey requires Index cursor type");
                };
                let sortable_key = Arc::new(SortableIndexKey::new_from_payload_in(
                    record,
                    index_info.clone(),
                    self.db.allocator(),
                )?);
                RowID::new(self.table_id, RowKey::Record(sortable_key))
            }
        };
        let row = match &self.mv_cursor_type {
            MvccCursorType::Table => {
                let BTreeKey::TableRowId((_, record)) = key else {
                    return Err(LimboError::InternalError(
                        "Table cursor requires a TableRowId key".to_string(),
                    )
                    .into());
                };
                let record = record.as_ref().ok_or_else(|| {
                    LimboError::InternalError("TableRowId should have a record".to_string())
                })?;
                crate::with_mv_store_allocation_site!(
                    RowPayload,
                    Row::new_table_row_in(row_id, record.get_payload(), self.db.allocator(),)
                )
            }
            MvccCursorType::Index(_) => {
                let (BTreeKey::IndexKey(_) | BTreeKey::NewIndexKey(_)) = key else {
                    return Err(LimboError::InternalError(
                        "Index cursor requires an IndexKey".to_string(),
                    )
                    .into());
                };
                Ok(Row::new_index_row(row_id))
            }
        }?;

        // Check if the cursor is currently positioned at a B-tree row that matches
        // the row we're inserting. This indicates we're updating a B-tree-resident row
        // that doesn't yet have an MVCC version.
        let was_btree_resident = match &self.current_pos {
            CursorPosition::Loaded {
                row_id: current_row_id,
                in_btree,
                ..
            } => *in_btree && *current_row_id == row.id,
            _ => false,
        };

        // An insert at another key moves the cursor away from the heads.
        let on_same_row =
            matches!(&self.current_pos, CursorPosition::Loaded { row_id, .. } if *row_id == row.id);
        if !on_same_row {
            self.heads_dir = None;
            self.close_read_range();
            self.eq_bound = None;
            self.stayed_eq_seek = StayedEqSeek::None;
        }
        self.current_pos = CursorPosition::Loaded {
            row_id: row.id.clone(),
            in_btree: was_btree_resident,
            versions: None,
        };
        let maybe_index_id = match &self.mv_cursor_type {
            MvccCursorType::Index(_) => Some(self.table_id),
            MvccCursorType::Table => None,
        };
        // FIXME: set btree to somewhere close to this rowid?
        if self
            .db
            .read_from_table_or_index(self.tx_id, &row.id, maybe_index_id)?
            .is_some()
        {
            let updated = self
                .db
                .update_to_table_or_index(self.tx_id, row, maybe_index_id)
                .inspect_err(|_| {
                    self.current_pos = CursorPosition::BeforeFirst;
                    self.eq_bound = None;
                    self.stayed_eq_seek = StayedEqSeek::None;
                })?;
            turso_assert!(
                updated,
                "read found a visible version but update could not supersede it"
            );
        } else if was_btree_resident {
            // The row exists in B-tree but not in MvStore - mark it as B-tree resident
            // so that checkpoint knows to write deletes to the B-tree file.
            self.db
                .insert_btree_resident_to_table_or_index(self.tx_id, row, maybe_index_id)
                .inspect_err(|_| {
                    self.current_pos = CursorPosition::BeforeFirst;
                    self.eq_bound = None;
                    self.stayed_eq_seek = StayedEqSeek::None;
                })?;
        } else {
            self.db
                .insert_to_table_or_index(self.tx_id, row, maybe_index_id)
                .inspect_err(|_| {
                    self.current_pos = CursorPosition::BeforeFirst;
                    self.eq_bound = None;
                    self.stayed_eq_seek = StayedEqSeek::None;
                })?;
        }
        self.invalidate_record();
        Ok(IOResult::Done(()))
    }

    fn delete(&mut self) -> IOResultOr<()> {
        let (rowid, in_btree) = match self.get_current_pos() {
            CursorPosition::Loaded {
                row_id, in_btree, ..
            } => (row_id, in_btree),
            _ => panic!("Cannot delete: no current row"),
        };
        if in_btree {
            turso_assert!(
                self.is_btree_allocated(),
                "MVCC cursor marked current row as B-tree resident without an allocated B-tree",
                { "row_id": &rowid }
            );
        }
        let maybe_index_id = match &self.mv_cursor_type {
            MvccCursorType::Index(_) => Some(self.table_id),
            MvccCursorType::Table => None,
        };
        // If the cursor is positioned at a btree-resident row, the VDBE may never
        // have materialized the row's record (e.g. UPDATE through a DeferredSeek
        // never calls Column on the table cursor). Pre-fetch it before
        // `delete_from_table_or_index` so no I/O can interrupt its side effects.
        let btree_record = if in_btree {
            let Some(record) = return_if_io!(self.record()) else {
                crate::bail_corrupt_error!(
                    "Btree cursor should have a record when deleting a row that only exists in the btree"
                );
            };
            // Clone the record so the store call does not borrow the cursor.
            Some(record.clone())
        } else {
            None
        };
        self.db.delete_from_table_or_index(
            self.tx_id,
            rowid,
            maybe_index_id,
            btree_record.as_ref(),
        )?;
        self.invalidate_record();
        Ok(IOResult::Done(()))
    }

    fn set_null_flag(&mut self, flag: bool) {
        self.null_flag = flag;
    }

    fn get_null_flag(&self) -> bool {
        self.null_flag
    }

    fn exists(&mut self, key: &Value) -> IOResultOr<bool> {
        if self.state.is_none() {
            let int_key = match key {
                Value::Numeric(crate::numeric::Numeric::Integer(i)) => i,
                _ => unreachable!("btree tables are indexed by integers!"),
            };

            if self.read_ranges.is_some() {
                // The probe reads one key, so it records a point and leaves no
                // range open. It clears the heads (reset_dual_peek below), so a
                // step after it seeks past the row, and that seek starts a
                // range.
                self.close_read_range();
                let point = RowKey::Int(*int_key);
                cursor_work(&self.work).read_range();
                self.add_read_range(
                    Bound::Included(point.clone()),
                    Bound::Included(point),
                    IterationDirection::Forwards,
                );
            }

            self.reset_dual_peek();
            self.invalidate_record();
            self.set_null_flag(false);
            let inclusive = true;

            // Check MVCC first. This is a point existence probe, so it is
            // eq-only: bound the skiplist walk to the single rowid instead of
            // scanning forward over invisible concurrent rows.
            let rowid = self.db.seek_rowid(
                RowID {
                    table_id: self.table_id,
                    row_id: RowKey::Int(*int_key),
                },
                inclusive,
                true,
                false,
                IterationDirection::Forwards,
                self.snapshot,
                &mut self.table_iterator,
                cursor_work(&self.work),
            );

            let mvcc_versions = match rowid {
                Some((rowid, versions, _)) => {
                    let RowKey::Int(rowid) = rowid.row_id else {
                        panic!("Rowid is not an integer in mvcc table cursor");
                    };
                    (rowid == *int_key).then_some(versions)
                }
                None => None,
            };

            tracing::trace!(
                "MVCC exists check: mvcc_exists={} find={int_key}",
                mvcc_versions.is_some()
            );

            // If found in MVCC, update dual_peek and return true
            if let Some(versions) = mvcc_versions {
                self.dual_peek.mvcc_peek = CursorPeek::Raw {
                    key: RowKey::Int(*int_key),
                    versions: versions.clone(),
                };
                self.current_pos = CursorPosition::Loaded {
                    row_id: RowID {
                        table_id: self.table_id,
                        row_id: RowKey::Int(*int_key),
                    },
                    in_btree: false,
                    versions: Some(versions),
                };
                self.state = None;
                return Ok(IOResult::Done(true));
            }

            // MVCC doesn't have it, but we need to check B-tree too
            if self.is_btree_allocated() {
                // Check if the B-tree version is valid (not shadowed/deleted by MVCC)
                let btree_is_valid = self.query_btree_version_is_valid(&RowKey::Int(*int_key))?;

                // If B-tree is invalid (row is deleted or shadowed), don't check B-tree
                if !btree_is_valid {
                    self.current_pos = CursorPosition::End;
                    self.state = None;
                    return Ok(IOResult::Done(false));
                }
                self.state
                    .replace(MvccLazyCursorState::Exists(ExistsState::ExistsBtree));
                inject_io_yield!(self, CursorYieldPoint::ExistsBtreeFallback);
            } else {
                // No B-tree allocated, row doesn't exist
                self.current_pos = CursorPosition::End;
                self.state = None;
                return Ok(IOResult::Done(false));
            }
        }

        let Some(MvccLazyCursorState::Exists(ExistsState::ExistsBtree)) = self.state.clone() else {
            panic!("Invalid state {:?}", self.state);
        };
        turso_assert!(
            self.is_btree_allocated(),
            "BTree should be allocated when we are in ExistsBtree state"
        );

        // Check if row exists in B-tree
        let found = return_if_io!(self.btree_cursor_mut().exists(key));
        cursor_work(&self.work).btree_seek();

        if found {
            // Found in B-tree, but need to verify it's not shadowed by MVCC tombstone
            let int_key = match key {
                Value::Numeric(crate::numeric::Numeric::Integer(i)) => *i,
                _ => unreachable!("btree tables are indexed by integers!"),
            };
            let row_key = RowKey::Int(int_key);

            // Check if this B-tree row is shadowed (deleted/updated) in MVCC
            let is_valid = self.query_btree_version_is_valid(&row_key)?;

            if is_valid {
                // B-tree row is visible (not shadowed), update dual_peek
                self.dual_peek.btree_peek = CursorPeek::Raw {
                    key: row_key.clone(),
                    versions: (),
                };
                self.current_pos = CursorPosition::Loaded {
                    row_id: RowID {
                        table_id: self.table_id,
                        row_id: row_key,
                    },
                    in_btree: true,
                    versions: None,
                };
                self.state = None;
                Ok(IOResult::Done(true))
            } else {
                // B-tree row is shadowed by MVCC (tombstone or update), so it doesn't exist
                tracing::trace!("B-tree row {int_key} is shadowed by MVCC");
                self.current_pos = CursorPosition::End;
                self.state = None;
                Ok(IOResult::Done(false))
            }
        } else {
            // Not found in B-tree either
            self.current_pos = CursorPosition::End;
            self.state = None;
            Ok(IOResult::Done(false))
        }
    }

    fn clear_btree(&mut self) -> IOResultOr<u64> {
        todo!()
    }

    fn btree_destroy(&mut self) -> IOResultOr<Option<usize>> {
        todo!()
    }

    fn count(&mut self) -> IOResultOr<usize> {
        loop {
            let state = self.count_state;
            match state {
                None => {
                    self.count_state.replace(CountState::Rewind);
                    inject_io_yield!(self, CursorYieldPoint::CountProgress);
                }
                Some(CountState::Rewind) => {
                    return_if_io!(self.rewind());
                    self.count_state
                        .replace(CountState::CheckBtreeKey { count: 0 });
                    inject_io_yield!(self, CursorYieldPoint::CountProgress);
                }
                Some(CountState::CheckBtreeKey { count }) => {
                    if let CursorPosition::Loaded {
                        row_id: _,
                        in_btree: _,
                        ..
                    } = &self.current_pos
                    {
                        self.count_state
                            .replace(CountState::NextBtree { count: count + 1 });
                        inject_io_yield!(self, CursorYieldPoint::CountProgress);
                    } else {
                        self.count_state = None;
                        return Ok(IOResult::Done(count));
                    }
                }
                Some(CountState::NextBtree { count }) => {
                    // advance the btree cursor skips non valid keys
                    return_if_io!(self.next());
                    self.count_state
                        .replace(CountState::CheckBtreeKey { count });
                    inject_io_yield!(self, CursorYieldPoint::CountProgress);
                }
            }
        }
    }

    /// Returns true if the is not pointing to any row.
    fn is_empty(&self) -> bool {
        // If we reached the end of the table, it means we traversed the whole table therefore there must be something in the table.
        // If we have loaded a row, it means there is something in the table.
        match &self.current_pos {
            CursorPosition::Loaded { .. } => false,
            CursorPosition::BeforeFirst => true,
            CursorPosition::End => true,
        }
    }

    fn root_page(&self) -> i64 {
        self.table_id.into()
    }

    fn rewind(&mut self) -> IOResultOr<()> {
        self.move_to_edge(IterationDirection::Forwards)
    }

    fn has_record(&self) -> bool {
        matches!(&self.current_pos, CursorPosition::Loaded { .. })
    }

    fn set_has_record(&mut self, _has_record: bool) {
        todo!()
    }

    fn clear_position(&mut self) {
        // The position ends the open range, so the range ends before the cursor
        // forgets it.
        self.close_read_range();
        // A seek and a rewind start from these values, as in a new cursor.
        self.state = None;
        self.count_state = None;
        self.reset_dual_peek();
        self.current_pos = CursorPosition::BeforeFirst;
        self.set_null_flag(false);
        self.invalidate_record();
        self.btree_cursor_mut().clear_position();
    }

    fn index_info(&self) -> Option<&Arc<crate::types::IndexInfo>> {
        match &self.mv_cursor_type {
            MvccCursorType::Index(index_info) => Some(index_info),
            MvccCursorType::Table => None,
        }
    }

    fn seek_end(&mut self) -> IOResultOr<()> {
        if self.is_btree_allocated() {
            // Defer to btree cursor's seek_end implementation
            self.btree_cursor_mut().seek_end()
        } else {
            // SkipMap inserts don't require cursor positioning because
            // SeekEnd instruction is only used for insertions.
            Ok(IOResult::Done(()))
        }
    }

    fn seek_to_last(&mut self) -> IOResultOr<()> {
        match self.seek(SeekKey::TableRowId(i64::MAX), SeekOp::LE { eq_only: false })? {
            IOResult::Done(_) => Ok(IOResult::Done(())),
            IOResult::IO(iocompletions) => Ok(IOResult::IO(iocompletions)),
        }
    }

    fn invalidate_record(&mut self) {
        if let Some(record) = self.reusable_immutable_record.as_mut() {
            record.invalidate();
        }
    }

    fn has_rowid(&self) -> bool {
        match &self.mv_cursor_type {
            MvccCursorType::Index(index_info) => index_info.has_rowid,
            MvccCursorType::Table => true, // currently we don't support WITHOUT ROWID tables
        }
    }

    fn get_pager(&self) -> Arc<Pager> {
        self.btree_cursor().get_pager()
    }

    /// Gives the allocation of the B-tree cursor to the pool of its pager, as a plain B-tree
    /// cursor does, so that the next statement does not allocate a new B-tree cursor.
    fn recycle(mut self: Box<Self>) {
        // Drop releases the rowid allocator before the B-tree cursor is dropped.
        self.end_new_rowid();
        if let Some(btree_cursor) = self.btree_cursor.take() {
            btree_cursor.recycle();
        }
    }

    fn get_skip_advance(&self) -> bool {
        todo!()
    }

    /// Returns true if this cursor operates in MVCC mode.
    fn is_mvcc(&self) -> bool {
        true
    }
}

impl<Clock: LogicalClock + 'static, A: ConcurrentAllocator> MvccLazyCursor<Clock, A> {
    /// The body of [`CursorTrait::seek`]. `range` tells what the seek does to
    /// the range that the cursor reads now, if the cursor records its reads.
    fn seek_inner(
        &mut self,
        seek_key: SeekKey<'_>,
        op: SeekOp,
        range: SeekRange,
    ) -> IOResultOr<SeekResult> {
        if self.state.is_none() {
            if let Some(result) = return_if_io!(self.start_seek(&seek_key, op, range)) {
                return Ok(IOResult::Done(result));
            }
        }

        loop {
            match self.state.clone() {
                Some(MvccLazyCursorState::Seek(_, _)) if self.mvcc_head_is_stale() => {
                    // A write of the own transaction came while the seek
                    // waited. The seek returned no row yet, so it can start the
                    // MvStore head again. The B-tree head stays: the
                    // transaction does not write to the B-tree.
                    let key = self.seek_row_key(&seek_key)?;
                    self.position_mvcc_head_at_seek_key(key, &seek_key, op)?;
                }
                Some(MvccLazyCursorState::Seek(SeekState::SeekBtree, direction)) => {
                    if op.eq_only()
                        && self.eq_bound.as_ref().is_some_and(|bound| bound.one_row)
                        && self.land_on_visible_mvcc_head(direction)?
                    {
                        self.state = None;
                        return Ok(IOResult::Done(SeekResult::Found));
                    }

                    if self.is_btree_allocated() {
                        let seek_result =
                            return_if_io!(self.btree_cursor_mut().seek(seek_key.clone(), op));
                        cursor_work(&self.work).btree_seek();

                        match seek_result {
                            SeekResult::Found => self.set_btree_head_from_cursor()?,
                            // The B-tree is on the entry before the first
                            // match.
                            SeekResult::TryAdvance => {
                                self.dual_peek.btree_peek = CursorPeek::Stale;
                            }
                            // No B-tree entry has the key of an equality seek,
                            // so the B-tree is past it.
                            SeekResult::NotFound => {
                                self.dual_peek.btree_peek =
                                    match self.eq_bound.as_ref().filter(|_| op.eq_only()) {
                                        Some(bound) => CursorPeek::SeekPast(bound.key.clone()),
                                        None => CursorPeek::Exhausted,
                                    };
                            }
                        }
                    } else {
                        self.dual_peek.btree_peek = CursorPeek::Exhausted;
                    }

                    self.state = Some(MvccLazyCursorState::Seek(SeekState::Walk, direction));
                    inject_io_yield!(self, CursorYieldPoint::SeekBtreeProgress);
                }
                Some(MvccLazyCursorState::Seek(SeekState::Walk, direction)) => {
                    return_if_io!(self.walk(direction));
                    self.state = None;
                    return Ok(IOResult::Done(match self.current_pos {
                        CursorPosition::Loaded { .. } => SeekResult::Found,
                        _ => SeekResult::NotFound,
                    }));
                }
                _ => {
                    panic!("Invalid state in seek: {:?}", self.state);
                }
            }
        }
    }

    /// The start of a seek. It returns the result when a fast path finds the
    /// row, and otherwise positions the MvStore head and sets the state of the
    /// seek.
    fn start_seek(
        &mut self,
        seek_key: &SeekKey<'_>,
        op: SeekOp,
        range: SeekRange,
    ) -> IOResultOr<Option<SeekResult>> {
        // The key of the seek. The seek makes it at most once, because an index
        // key is an allocation.
        let mut key = None;
        // The start of the range that the seek reads, if the cursor records its
        // reads.
        let mut range_start = None;

        if range == SeekRange::Start && self.read_ranges.is_some() {
            // The end of the open range can be the bound of the last equality
            // seek, so the range ends before the bound is dropped.
            self.close_read_range();
            let start_key = self.seek_row_key(seek_key)?;
            range_start = Some(first_key_of_seek(start_key.clone(), op));
            key = Some(start_key);
        }

        let stays_on_current_row = op.eq_only() && self.current_row_is_only_match(seek_key)?;

        self.stayed_eq_seek = StayedEqSeek::None;
        self.drop_eq_bound_unless_kept();
        // Skip the seek and short-circuit to SeekResult::Found if the following
        // are true:
        //
        // - the seek is eq_only
        // - the seek key matches at most one row (a table rowid, the whole
        //   index entry, or every column of a UNIQUE index with no NULL), so
        //   the current row is the first and only match
        // - the cursor is already correctly positioned on a visible version
        //
        // This is because in the situation where the following are true:
        //
        // - the loop's seek is a range seek (not eq_only, ex: `DELETE ... WHERE
        //   a > 1000`)
        // - the seek_key for the current iteration is in MvStore, but not in
        //   the b-tree
        // - some matching rows are b-tree-resident. This can happen if there
        //   are inserts, then a checkpoint (moving all previous rows to the
        //   b-tree), and then more inserts (only in MvStore).
        //
        // then the following problem could happen:
        //
        // 1. we seek to the first matching key using `SeekOp::GT { eq_only:
        //    false }`, so far so good.
        // 2. op_idx_delete forces a eq_only seek on the cursor. In the case of
        //    a delete using an index, this is redundant, because the delete
        //    loop works by seeking the index and then Insn::DeferredSeek'ing
        //    the table, so the index cursor is already correctly positioned.
        // 3. we seek the mvcc cursor (self) and find the row
        // 4. we seek btree_cursor, don't find the row, and set it to Exhausted
        //    immediately because it's an eq_only seek, EVEN THOUGH the seek
        //    from step 1 would still have matched rows in the b-tree.
        // 5. eventually, the mvcc cursor runs out. When this happens, since
        //    btree_cursor is already exhausted, current_pos becomes
        //    CursorPosition::End, and the next Insn::Next INCORRECTLY finds the
        //    index cursor exhausted and breaks out of the delete loop, even
        //    though there are still b-tree-resident rows to delete.
        let direction = op.iteration_direction();
        let found = if stays_on_current_row {
            let is_unique_prefix = match (seek_key, &self.mv_cursor_type) {
                (SeekKey::IndexKey(target), MvccCursorType::Index(index_info)) => {
                    target.column_count() < index_info.num_cols
                }
                _ => false,
            };
            self.stayed_eq_seek = if is_unique_prefix {
                let prefix_key = match key {
                    Some(key) => key,
                    None => self.seek_row_key(seek_key)?,
                };

                StayedEqSeek::PrefixKey(prefix_key)
            } else {
                StayedEqSeek::CurrentRowKey
            };
            // We need to clear the null flag for the table cursor before
            // seeking, because it might have been set to false by an unmatched
            // left-join row during the previous iteration on the outer loop.
            self.set_null_flag(false);
            true
        } else {
            let key = match key {
                Some(key) => key,
                None => self.seek_row_key(seek_key)?,
            };

            if op.eq_only() && self.seek_parked_btree_head(seek_key, &key, op)? {
                true
            } else {
                let kept_bound = (range == SeekRange::Continue)
                    .then(|| self.eq_bound.take())
                    .flatten();
                self.reset_dual_peek();
                self.eq_bound = kept_bound;
                self.invalidate_record();
                // We need to clear the null flag for the table cursor before
                // seeking, because it might have been set to false by an
                // unmatched left-join row during the previous iteration on the
                // outer loop.
                self.set_null_flag(false);
                self.position_mvcc_head_at_seek_key(key, seek_key, op)?;
                false
            }
        };

        // The range opens only after the calls that can fail. After an error,
        // the cursor is still at the row before the seek, and a range open from
        // the seek key could end at that row before it starts.
        //
        // A seek that stays on the current row keeps the heads, and the next
        // step in their direction goes on from them. The range has the
        // direction of that walk, which can be against the seek.
        if let Some(start) = range_start {
            self.open_read_range(start, self.heads_dir.unwrap_or(direction));
        }

        if found {
            return Ok(IOResult::Done(Some(SeekResult::Found)));
        }

        self.state = Some(MvccLazyCursorState::Seek(SeekState::SeekBtree, direction));
        inject_io_yield!(self, CursorYieldPoint::SeekStart);
        Ok(IOResult::Done(None))
    }

    /// Whether the cursor is on a visible row that is the only match of the
    /// equality seek key `seek_key`.
    fn current_row_is_only_match(&self, seek_key: &SeekKey<'_>) -> Result<bool> {
        let CursorPosition::Loaded {
            row_id, in_btree, ..
        } = &self.current_pos
        else {
            return Ok(false);
        };

        if !current_pos_is_only_row_of_seek_key(&row_id.row_id, seek_key, &self.mv_cursor_type)? {
            return Ok(false);
        }

        let maybe_index_id = match &self.mv_cursor_type {
            MvccCursorType::Index(_) => Some(self.table_id),
            MvccCursorType::Table => None,
        };

        // Prefer the B-tree copy when this cursor is already on it:
        // a stale SkipMap read here would hide later checkpointed
        // updates and change scan totals.
        Ok(if *in_btree {
            self.query_btree_version_is_valid(&row_id.row_id)?
        } else {
            self.db
                .read_from_table_or_index(self.tx_id, row_id, maybe_index_id)?
                .is_some()
        })
    }

    /// Ends the range that the cursor reads now, at the last key that it read.
    fn close_read_range(&mut self) {
        let Some(OpenRange { start, dir }) = self
            .read_ranges
            .as_deref_mut()
            .and_then(|ranges| ranges.open.take())
        else {
            return;
        };

        let end = self.last_key_read();
        self.add_read_range(start, end, dir);
    }

    /// The last key that the walk of the open range read. It is unbounded when
    /// the walk reached the edge, and when the cursor does not know the key: a
    /// range that is too long costs a retry, but COMMIT misses a conflict past
    /// the end of a range that is too short.
    fn last_key_read(&self) -> Bound<RowKey> {
        if self.state.is_some() {
            // A seek or a walk waited on IO, and the statement stopped it. The
            // walk could have passed any key.
            return Bound::Unbounded;
        }

        match &self.current_pos {
            CursorPosition::Loaded { row_id, .. } => Bound::Included(row_id.row_id.clone()),
            // The walk stopped at the bound of an equality seek, or at the
            // edge.
            CursorPosition::BeforeFirst | CursorPosition::End => match &self.eq_bound {
                Some(bound) => Bound::Included(bound.key.clone()),
                None => Bound::Unbounded,
            },
        }
    }

    /// Starts the range that a walk in `dir` from `start` reads. The caller
    /// ended the open range.
    #[spec(requires: self.read_ranges.as_deref().is_none_or(|ranges| ranges.open.is_none()))]
    fn open_read_range(&mut self, start: Bound<RowKey>, dir: IterationDirection) {
        if let Some(ranges) = self.read_ranges.as_deref_mut() {
            ranges.open = Some(OpenRange { start, dir });
            cursor_work(&self.work).read_range();
        }
    }

    /// Adds a range that the cursor read. A cursor with more ranges than it
    /// keeps moves them to its transaction and goes on.
    fn add_read_range(
        &mut self,
        start: Bound<RowKey>,
        end: Bound<RowKey>,
        dir: IterationDirection,
    ) {
        let Some(ranges) = self.read_ranges.as_deref_mut() else {
            return;
        };

        if !ranges.push(start, end, dir) {
            let moved = std::mem::take(&mut ranges.ranges);
            self.tx_shared
                .read_set
                .lock()
                .add_ranges(self.table_id, ranges.check, moved);
        }
    }

    /// Moves the ranges of the cursor to its transaction, and stops recording.
    /// A cursor that stays open after its statement is done must stop, because
    /// COMMIT counts a cursor that still records as a read of the whole table.
    pub(crate) fn stop_recording_reads(&mut self) {
        self.close_read_range();

        if let Some(ranges) = self.read_ranges.take() {
            self.tx_shared
                .read_set
                .lock()
                .recording_stopped(self.table_id, *ranges);
        }
    }
}

impl<Clock: LogicalClock, A: ConcurrentAllocator> Debug for MvccLazyCursor<Clock, A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MvccLazyCursor")
            .field("current_pos", &self.current_pos)
            .field("table_id", &self.table_id)
            .field("tx_id", &self.tx_id)
            .field("reusable_immutable_record", &self.reusable_immutable_record)
            .field("btree_cursor", &())
            .finish()
    }
}

/// How a seek changes the range of keys that the cursor is recording. It has no
/// effect on a cursor that does not record its reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SeekRange {
    /// End the current range, and start a new one at the seek key.
    Start,
    /// Keep the current range open. The seek is a step of the same walk.
    Continue,
}

/// The first key that a seek with `op` at `key` can return, as a bound in the
/// direction of the seek.
fn first_key_of_seek(key: RowKey, op: SeekOp) -> Bound<RowKey> {
    match op {
        SeekOp::GE { .. } | SeekOp::LE { .. } => Bound::Included(key),
        SeekOp::GT | SeekOp::LT => Bound::Excluded(key),
    }
}
