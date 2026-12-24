use crate::alloc::{
    ConcurrentAllocator, DynAllocator, DynVec, TryReserveError, TursoAllocator, TursoVecInExt,
    ALLOC_ERR_MSG,
};
use crate::ast::SortOrder;
use crate::connection::DeferredFkViolations;
use crate::mvcc::clock::LogicalClock;
use crate::mvcc::cursor::{counted_mvcc_iterator, static_iterator_hack, MvccIterator};
use crate::mvcc::sqlite_schema_row::{state_table_root_pages, SqliteSchemaRow};
#[cfg(any(test, injected_yields))]
use crate::mvcc::yield_hooks::{ProvidesYieldContext, YieldContext, YieldPointMarker};
use crate::mvcc::yield_points::{inject_transition_failure, inject_transition_yield};
use crate::namespace::NamespaceId;
use crate::schema::{Schema, Sequence, Table};
use crate::skiplist::comparator::BasicComparator;
use crate::skiplist::equivalent::{Comparable, Equivalent};
use crate::skiplist::map::Entry;
use crate::skiplist::SkipMap;
use crate::state_machine::StateMachine;
use crate::state_machine::StateTransition;
use crate::state_machine::TransitionResult;
use crate::statement::StatementOrigin;
use crate::storage::btree::BTreeCursor;
use crate::storage::btree::BTreeKey;
use crate::storage::btree::CursorTrait;
use crate::storage::btree::CursorValidState;
use crate::storage::pager::SavepointResult;
use crate::storage::sqlite3_ondisk::{read_varint, try_read_integer, DatabaseHeader};
use crate::storage::wal::{CheckpointMode, CheckpointResult, TursoRwLock};
use crate::sync::atomic::{fence, AtomicBool, AtomicI64};
use crate::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use crate::sync::Arc;
use crate::sync::{Mutex, RwLock};
use crate::translate::collate::CollationSeq;
use crate::translate::plan::IterationDirection;
use crate::types::compare_immutable;
use crate::types::try_cmp_in_column;
use crate::types::validate_utf8;
use crate::types::IOCompletions;
use crate::types::IOResult;
use crate::types::IOResultOr;
use crate::types::ImmutableRecord;
use crate::types::ImmutableRecordRef;
use crate::types::IndexInfo;
use crate::types::SeekResult;
use crate::vdbe::metrics::CursorWorkRef;
use crate::Completion;
use crate::File;
use crate::IOExt;
use crate::LimboError;
use crate::PageSize;
use crate::Result;
#[cfg(feature = "conn_raw_api")]
use crate::Value;
use crate::{io::FileSyncType, io_yield_one, return_if_io};
use crate::{turso_assert, turso_assert_eq, turso_assert_less_than, turso_assert_reachable};
use crate::{Connection, Pager, SyncMode};
use rustc_hash::FxHashMap as HashMap;
use rustc_hash::FxHashSet as HashSet;
use smallvec::SmallVec;
use std::borrow::Borrow;
use std::collections::HashMap as StdHashMap;
use std::fmt::Debug;
use std::marker::PhantomData;
use std::ops::Bound;
#[cfg(any(test, injected_yields))]
use strum::EnumCount;
use tracing::instrument;
use tracing::Level;
use turso_macros::spec;

pub mod checkpoint;
#[cfg(not(nightly))]
mod version_chain;
pub use checkpoint::{sqlite_schema_btree_identity, CheckpointState, CheckpointStateMachine};

mod group_commit;
pub(crate) use group_commit::{CommitCoordinator, GroupBatch, GroupWork};
pub(crate) mod read_set;
pub use read_set::RangeCheck;
use read_set::{KeyScan, ReadTracking, TxReadSet};

#[cfg(feature = "conn_raw_api")]
use super::persistent_storage::logical_log::{
    parse_ops_from_plaintext, LogSerializer, LOG_RECORD_PREFIX_SIZE,
};
use super::persistent_storage::logical_log::{
    HeaderReadResult, IndexOpKind, ParsedOp, StreamingLogicalLogReader, StreamingResult,
    LOG_HDR_SIZE,
};
#[cfg(feature = "conn_raw_api")]
use super::portable_logical::{
    is_portable_logical_name, is_portable_schema_row, is_portable_table_schema_row,
    PortableLogicalBuilder, PortableObjectMapEntry,
};

#[cfg(test)]
pub mod tests;

/// Sentinel value for `MvStore::exclusive_tx` indicating no exclusive transaction is active.
const NO_EXCLUSIVE_TX: u64 = 0;

/// Whether a caller already holds the blocking checkpoint read guard.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CheckpointReadLockState {
    NotHeld,
    Held,
}

impl CheckpointReadLockState {
    fn is_held(self) -> bool {
        matches!(self, Self::Held)
    }
}

/// Convert a sequence backing-table row into the exclusive upper bound used by
/// sync scans. This is intentionally tailored to ascending non-CYCLE sequences,
/// which is the shape used by AUTOINCREMENT CDC ids.
pub(crate) fn first_unsafe_sequence_watermark(seq: &Sequence, value: i64, is_called: bool) -> i64 {
    if !is_called {
        return value;
    }
    if seq.increment_by > 0 && !seq.cycle {
        value.checked_add(seq.increment_by).unwrap_or(value)
    } else {
        value
    }
}

#[cfg(not(any(test, injected_yields)))]
struct YieldContext;

/// A table ID for MVCC.
/// MVCC table IDs are always negative. Their corresponding rootpage entry in sqlite_schema
/// is the same negative value if the table has not been checkpointed yet. Otherwise, the root page
/// will be positive and corresponds to the actual physical page.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct MVTableId(i64);

/// The versions of a single row.
///
/// This associated type keeps `RowVersionChain<A>` allocator-shaped in MVCC
/// code without scattering `cfg(nightly)` branches. Stable Rust cannot define
/// a `Vec<T, A>` type alias that ignores `A`, so the stable implementation
/// maps every allocator to the allocator-free `VersionChain`, which keeps a
/// single version inline. The nightly build keeps a `Vec<RowVersion, A>`, so
/// that each chain allocates from its allocator.
pub trait RowVersionAllocator: ConcurrentAllocator {
    type RowVersionChain: std::fmt::Debug;
}

#[cfg(not(nightly))]
impl<A: ConcurrentAllocator> RowVersionAllocator for A {
    type RowVersionChain = version_chain::VersionChain;
}

#[cfg(nightly)]
impl<A: ConcurrentAllocator> RowVersionAllocator for A {
    type RowVersionChain = crate::alloc::Vec<RowVersion, A>;
}

pub type RowVersionChain<A = TursoAllocator> = <A as RowVersionAllocator>::RowVersionChain;
pub type RowVersions<A = TursoAllocator> = Arc<RwLock<RowVersionChain<A>>>;
type TableRowEntry<'a, A = TursoAllocator> = Entry<'a, RowID, RowVersions<A>, BasicComparator, A>;
type TxEntry<'a, A = TursoAllocator> = Entry<'a, TxID, Transaction<A>, BasicComparator, A>;
type IndexRowEntry<'a, A = TursoAllocator> =
    Entry<'a, Arc<SortableIndexKey>, RowVersions<A>, BasicComparator, A>;
type IndexRowsEntry<'a, A = TursoAllocator> =
    Entry<'a, MVTableId, IndexRowsMap<A>, BasicComparator, A>;
type TableRowIterator<'a, A = TursoAllocator> =
    Box<dyn Iterator<Item = TableRowEntry<'a, A>> + Send + Sync + 'a>;

/// Per-index map of sortable keys to their version chains, stored as the
/// values of [`MvStore::index_rows`].
type IndexRowsMap<A = TursoAllocator> =
    SkipMap<Arc<SortableIndexKey>, RowVersions<A>, BasicComparator, A>;

impl MVTableId {
    pub fn new(value: i64) -> Self {
        turso_assert_less_than!(value, 0, "MVCC table IDs are always negative");
        Self(value)
    }
}

impl From<i64> for MVTableId {
    fn from(value: i64) -> Self {
        turso_assert_less_than!(value, 0, "MVCC table IDs are always negative");
        Self(value)
    }
}

impl From<MVTableId> for i64 {
    fn from(value: MVTableId) -> Self {
        value.0
    }
}

impl std::fmt::Display for MVTableId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "MVTableId({})", self.0)
    }
}

/// Wrapper for index keys that implements collation-aware, ASC/DESC-aware ordering.
#[derive(Debug, Clone)]
pub struct SortableIndexKey {
    /// The key as bytes.
    pub key: ImmutableRecordRef<'static>,
    /// Index metadata containing sort orders and collations
    pub metadata: Arc<IndexInfo>,
}

impl SortableIndexKey {
    /// Fails for a key that holds a stored value its column type cannot order, so that
    /// the skip list never compares such a key.
    pub fn new_from_payload_in<A: ConcurrentAllocator>(
        payload: impl AsRef<[u8]>,
        metadata: Arc<IndexInfo>,
        alloc: A,
    ) -> Result<Self> {
        let key = Self {
            key: ImmutableRecordRef::from_shared_record(crate::alloc::try_arc_slice_from_slice_in(
                payload.as_ref(),
                alloc,
            )?),
            metadata,
        };
        key.reject_fallible_comparator()?;
        Ok(key)
    }

    fn reject_fallible_comparator(&self) -> Result<()> {
        for info in self.metadata.key_info.iter() {
            match &info.collation {
                CollationSeq::Text(_) => {}
                // FIXME(pg-opfamily): the index skip list compares keys with `Ord`, which cannot
                // fail. So it takes only typed keys with a total comparison. Other keys need a
                // list whose comparison can fail.
                CollationSeq::Dialect(ordering) if ordering.is_infallible() => {}
                CollationSeq::Dialect(_) => {
                    return Err(crate::translate::collate::no_native_comparison_error());
                }
            }
        }
        Ok(())
    }

    /// Always inlined, so that the skip list loops compare two keys whose
    /// first columns are different integers without a call.
    #[inline(always)]
    fn compare(&self, other: &Self) -> Result<std::cmp::Ordering> {
        if let Some(ordering) = self.compare_first_integers(other) {
            return Ok(ordering);
        }
        self.compare_columns(other)
    }

    /// The order of the two keys when their first columns are integers that
    /// differ, under a text collation. This is the result of
    /// [Self::compare_columns] for such keys. Else None.
    #[inline(always)]
    fn compare_first_integers(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Self::compare_first_integer_with(self.first_integer_and_order()?, other)
    }

    /// The first integer of the key and the sort order of its first column, when
    /// [Self::compare_first_integers] can use them: the key has columns and its first
    /// column has a text collation. Else None.
    #[inline(always)]
    fn first_integer_and_order(&self) -> Option<(i64, SortOrder)> {
        // The value comes before the metadata: for a key whose first value is not an
        // integer, as in an index on a TEXT column, this returns after a few instructions.
        let value = Self::first_integer(self.key.get_payload())?;
        let key_info = self.metadata.key_info.first()?;
        if self.metadata.num_cols == 0 || !matches!(key_info.collation, CollationSeq::Text(_)) {
            return None;
        }
        Some((value, key_info.sort_order))
    }

    /// The order of a key relative to `other`, when the first integers differ. `lhs` is the
    /// result of [Self::first_integer_and_order] for the key. Else None.
    #[inline(always)]
    fn compare_first_integer_with(
        (lhs, sort_order): (i64, SortOrder),
        other: &Self,
    ) -> Option<std::cmp::Ordering> {
        let rhs = Self::first_integer(other.key.get_payload())?;
        if other.metadata.num_cols == 0 {
            return None;
        }
        match lhs.cmp(&rhs) {
            std::cmp::Ordering::Equal => None,
            ordering => Some(match sort_order {
                SortOrder::Asc => ordering,
                SortOrder::Desc => ordering.reverse(),
            }),
        }
    }

    /// The first value of a record if it is an integer, and the header size
    /// and the first serial type take one byte each, as in most index keys.
    /// Else None, also for a record that is not valid: the general
    /// comparison then gives the order or the error. This function makes no
    /// error value, because an error value adds code to each inlined copy
    /// of [Self::compare].
    #[inline(always)]
    fn first_integer(payload: &[u8]) -> Option<i64> {
        let &[header_size, serial_type, ..] = payload else {
            return None;
        };
        // A header size of 0x80 or more takes more than one byte, and a
        // header of fewer than two bytes has no serial type.
        if !(2..0x80).contains(&header_size) {
            return None;
        }
        let data = payload.get(usize::from(header_size)..)?;
        try_read_integer(data, serial_type).map(|(value, _)| value)
    }

    #[inline(never)]
    fn compare_columns(&self, other: &Self) -> Result<std::cmp::Ordering> {
        // We sometimes need to compare a shorter key to a longer one,
        // for example when seeking with an index key that is a prefix of the full key.
        let num_cols = self.metadata.num_cols.min(other.metadata.num_cols);

        let mut lhs = self.key.iter()?;
        let mut rhs = other.key.iter()?;

        for i in 0..num_cols {
            // Two integers compare by value under every text collation, and
            // two texts compare byte by byte under BINARY, so they need no
            // ValueRef. The skip list compares keys many times for each
            // insert and seek. Other values, and a corrupt record, take the
            // general path below.
            if let Some(key_info) = self.metadata.key_info.get(i) {
                if matches!(key_info.collation, CollationSeq::Text(_)) {
                    if let (Some((lhs_int, lhs_size)), Some((rhs_int, rhs_size))) =
                        (lhs.peek_integer(), rhs.peek_integer())
                    {
                        lhs.skip_value(1, lhs_size);
                        rhs.skip_value(1, rhs_size);
                        let cmp = match key_info.sort_order {
                            SortOrder::Asc => lhs_int.cmp(&rhs_int),
                            SortOrder::Desc => lhs_int.cmp(&rhs_int).reverse(),
                        };
                        if cmp != std::cmp::Ordering::Equal {
                            return Ok(cmp);
                        }
                        continue;
                    }
                }
                if key_info.collation == CollationSeq::BINARY {
                    if let (
                        Some((lhs_text, lhs_header_len, lhs_size)),
                        Some((rhs_text, rhs_header_len, rhs_size)),
                    ) = (lhs.peek_text(), rhs.peek_text())
                    {
                        lhs.skip_value(lhs_header_len, lhs_size);
                        rhs.skip_value(rhs_header_len, rhs_size);
                        let cmp = match key_info.sort_order {
                            SortOrder::Asc => lhs_text.cmp(rhs_text),
                            SortOrder::Desc => lhs_text.cmp(rhs_text).reverse(),
                        };
                        if cmp != std::cmp::Ordering::Equal {
                            return Ok(cmp);
                        }
                        continue;
                    }
                }
            }

            let lhs_value = lhs.next().expect("we already checked length")?;
            let rhs_value = rhs.next().expect("we already checked length")?;

            let cmp = try_cmp_in_column(&lhs_value, &rhs_value, &self.metadata.key_info[i])?;

            if cmp != std::cmp::Ordering::Equal {
                return Ok(cmp);
            }
        }

        Ok(std::cmp::Ordering::Equal)
    }

    /// Check if the index key contains any NULL values (excluding the rowid column).
    /// In SQLite, NULLs don't violate UNIQUE constraints, so we skip conflict checks for NULL keys.
    fn contains_null(&self, num_indexed_cols: usize) -> Result<bool> {
        let mut iter = self.key.iter()?;
        // Only check the indexed columns, not the rowid at the end
        for _ in 0..num_indexed_cols {
            if let Some(value) = iter.next() {
                if matches!(value?, crate::types::ValueRef::Null) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Check if the first `num_cols` columns of this key match another key.
    /// Used for UNIQUE index conflict detection where we need to compare only
    /// the indexed columns, not the rowid suffix.
    fn matches_prefix(&self, other: &Self, num_cols: usize) -> Result<bool> {
        let mut lhs = self.key.iter()?;
        let mut rhs = other.key.iter()?;

        for i in 0..num_cols {
            let lhs_value = match lhs.next() {
                Some(v) => v?,
                None => return Ok(false),
            };
            let rhs_value = match rhs.next() {
                Some(v) => v?,
                None => return Ok(false),
            };

            let cmp = compare_immutable(
                std::iter::once(&lhs_value),
                std::iter::once(&rhs_value),
                &self.metadata.key_info[i..i + 1],
            )?;

            if cmp != std::cmp::Ordering::Equal {
                return Ok(false);
            }
        }

        Ok(true)
    }
}

impl PartialEq for SortableIndexKey {
    fn eq(&self, other: &Self) -> bool {
        if self.key.get_payload() == other.key.get_payload() {
            return true;
        }

        self.compare(other)
            .map(|ord| ord == std::cmp::Ordering::Equal)
            .unwrap_or(false)
    }
}

impl Eq for SortableIndexKey {}

impl PartialOrd for SortableIndexKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SortableIndexKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // [Self::new_from_payload_in] takes only keys whose comparison cannot fail.
        self.compare(other).expect("Failed to compare IndexKeys")
    }
}

/// An index key that a loop compares with many keys of the same index. A cursor that passes
/// many MvStore entries compares each of them with one B-tree key. A lookup in an
/// [`IndexRowsMap`] compares each key on its path with the key that it looks for, and a range
/// compares keys with its bounds.
///
/// [`SortableIndexKey::compare`] reads the first value and the metadata of the key that
/// comes first for each comparison. The probe reads them once, so that each comparison reads
/// only the first value and the number of columns of the other key.
///
/// `K` is `&SortableIndexKey` for a lookup, and an owned key for the bounds of a range.
pub(crate) struct IndexKeyProbe<K> {
    key: K,
    first: ProbeFirstValue,
}

impl<K: Borrow<SortableIndexKey>> IndexKeyProbe<K> {
    pub(crate) fn new(key: K) -> Self {
        let first = ProbeFirstValue::of(key.borrow());
        Self { key, first }
    }

    /// The order of the key relative to `other`. This is the result of `key.cmp(other)`.
    ///
    /// Only the comparison of two integers is inlined, so that the skip list loops stay small.
    #[inline(always)]
    #[turso_macros::spec(ensures: |out| *out == self.key.borrow().cmp(other))]
    pub(super) fn cmp(&self, other: &SortableIndexKey) -> std::cmp::Ordering {
        if let ProbeFirstValue::Integer(lhs, sort_order) = self.first {
            if let Some(ordering) =
                SortableIndexKey::compare_first_integer_with((lhs, sort_order), other)
            {
                return ordering;
            }
        }
        self.cmp_without_integers(other)
    }

    /// [`Self::cmp`] when the first values are not two integers that differ.
    #[inline(never)]
    fn cmp_without_integers(&self, other: &SortableIndexKey) -> std::cmp::Ordering {
        let key = self.key.borrow();
        if let ProbeFirstValue::Text(lhs, sort_order) = &self.first {
            let lhs = &key.key.get_payload()[lhs.clone()];
            let num_cols = key.metadata.num_cols.min(other.metadata.num_cols);
            if let Some(ordering) = compare_first_text_with(lhs, *sort_order, num_cols, other) {
                return ordering;
            }
        }
        key.compare_columns(other)
            .expect("Failed to compare IndexKeys")
    }
}

/// The first value of the key of an [`IndexKeyProbe`], when the probe can compare it with the
/// first value of another key without [`SortableIndexKey::compare_columns`].
enum ProbeFirstValue {
    /// [`SortableIndexKey::first_integer_and_order`] of the key.
    Integer(i64, SortOrder),
    /// The bytes of the first value in the payload of the key, and the sort order of the
    /// first column. The value is a TEXT of valid UTF-8, and the first column has the BINARY
    /// collation. A range, and not a `&str`, lets an owned probe keep it.
    Text(std::ops::Range<usize>, SortOrder),
    /// The probe uses [`SortableIndexKey::compare_columns`].
    Other,
}

impl ProbeFirstValue {
    fn of(key: &SortableIndexKey) -> Self {
        if let Some((value, sort_order)) = key.first_integer_and_order() {
            return Self::Integer(value, sort_order);
        }
        match key.metadata.key_info.first() {
            Some(key_info)
                if key.metadata.num_cols != 0 && key_info.collation == CollationSeq::BINARY =>
            {
                match first_text_range(key.key.get_payload()) {
                    Some(range) => Self::Text(range, key_info.sort_order),
                    None => Self::Other,
                }
            }
            _ => Self::Other,
        }
    }
}

/// The order of a key relative to `other`, when the first values are texts and the order
/// of the first texts gives the order of the keys: the texts differ, or the comparison
/// reads only the first column. `lhs` is the first text of the key, the first column has
/// the BINARY collation, and `num_cols` is the number of columns that the comparison
/// reads. This is the result of [`SortableIndexKey::compare_columns`] for such keys. Else
/// None.
#[inline(always)]
fn compare_first_text_with(
    lhs: &[u8],
    sort_order: SortOrder,
    num_cols: usize,
    other: &SortableIndexKey,
) -> Option<std::cmp::Ordering> {
    if num_cols == 0 {
        return None;
    }
    let payload = other.key.get_payload();
    let rhs = &payload[first_text_range(payload)?];
    match lhs.cmp(rhs) {
        std::cmp::Ordering::Equal if num_cols == 1 => Some(std::cmp::Ordering::Equal),
        std::cmp::Ordering::Equal => None,
        ordering => Some(match sort_order {
            SortOrder::Asc => ordering,
            SortOrder::Desc => ordering.reverse(),
        }),
    }
}

/// The bytes of the first value of a record if it is a TEXT of valid UTF-8, and the header
/// size takes one byte. Else None, also for a record that is not valid: the general
/// comparison then gives the order or the error.
#[inline(always)]
fn first_text_range(payload: &[u8]) -> Option<std::ops::Range<usize>> {
    let header_size = usize::from(*payload.first()?);
    // A header size of 0x80 or more takes more than one byte, and a header of fewer than
    // two bytes has no serial type.
    if !(2..0x80).contains(&header_size) {
        return None;
    }
    let (serial_type, _) = read_varint(payload.get(1..header_size)?).ok()?;
    if serial_type < 13 || serial_type % 2 == 0 {
        return None;
    }
    let size = usize::try_from((serial_type - 13) / 2).ok()?;
    let range = header_size..header_size.checked_add(size)?;
    validate_utf8(payload.get(range.clone())?)?;
    Some(range)
}

/// Lets an [`IndexRowsMap`] look up an index key with a probe. The result is the same as the
/// lookup with the key.
impl<K: Borrow<SortableIndexKey>> Equivalent<IndexKeyProbe<K>> for Arc<SortableIndexKey> {
    #[inline]
    fn equivalent(&self, probe: &IndexKeyProbe<K>) -> bool {
        **self == *probe.key.borrow()
    }
}

impl<K: Borrow<SortableIndexKey>> Comparable<IndexKeyProbe<K>> for Arc<SortableIndexKey> {
    /// `Ord` makes this the reverse of the order of the probe relative to the map key.
    #[inline]
    #[turso_macros::spec(ensures: |out| *out == (**self).cmp(probe.key.borrow()))]
    fn compare(&self, probe: &IndexKeyProbe<K>) -> std::cmp::Ordering {
        probe.cmp(self).reverse()
    }
}

/// What a cursor sees in one MvStore chain. See [`MvStore::cursor_view_of_chain`].
pub(super) enum ChainView<T = Option<Row>> {
    /// A version is visible. [`MvStore::cursor_view_of_chain`] gives a copy of the row when
    /// the caller asked for one. [`MvStore::view_of_versions`] gives the version.
    Visible(T),
    /// No version is visible.
    Hidden,
    /// The B-tree row at the same key is the row to read: the chain only buffers a
    /// version that the B-tree already holds.
    BtreeCovers,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum RowKey {
    Int(i64),
    Record(Arc<SortableIndexKey>),
}

impl RowKey {
    pub fn to_int_or_panic(&self) -> i64 {
        match self {
            RowKey::Int(row_id) => *row_id,
            _ => panic!("RowKey is not an integer"),
        }
    }

    fn is_int_key(&self) -> bool {
        matches!(self, RowKey::Int(_))
    }
}

impl std::fmt::Display for RowKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RowKey::Int(row_id) => write!(f, "{row_id}"),
            RowKey::Record(record) => write!(f, "{record:?}"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowID {
    /// The table ID. Analogous to table's root page number.
    pub table_id: MVTableId,
    pub row_id: RowKey,
}

impl RowID {
    pub fn new(table_id: MVTableId, row_id: RowKey) -> Self {
        Self { table_id, row_id }
    }
}

#[derive(Clone, Debug, PartialEq, PartialOrd)]

pub struct Row {
    pub id: RowID,
    /// Data is None for index rows because the key holds all the data.
    pub data: Option<crate::alloc::ArcSlice<u8>>,
}

impl Row {
    pub fn new_table_row(id: RowID, data: &[u8]) -> Result<Self, TryReserveError> {
        Self::new_table_row_in(id, data, TursoAllocator)
    }

    pub fn new_table_row_in<A: ConcurrentAllocator>(
        id: RowID,
        data: &[u8],
        alloc: A,
    ) -> Result<Self, TryReserveError> {
        Ok(Self {
            id,
            data: Some(crate::alloc::try_arc_slice_from_slice_in(data, alloc)?),
        })
    }

    pub(super) fn new_index_row(id: RowID) -> Self {
        Self { id, data: None }
    }

    fn is_index_row(&self) -> bool {
        self.data.is_none()
    }

    pub fn payload(&self) -> &[u8] {
        match self.id.row_id {
            RowKey::Int(_) => self.data.as_deref().expect("table rows should have data"),
            RowKey::Record(ref sortable_key) => sortable_key.key.get_payload(),
        }
    }
}

/// Packed representation of `Option<TxTimestampOrID>` in a single `u64`,
/// halving the size of the `begin`/`end` fields (16 bytes each → 8).
///
/// Layout (top two bits are the tag):
/// * `0`                  → `None`
/// * `(1 << 62) | value`  → `Some(Timestamp(value))`
/// * `(1 << 63) | value`  → `Some(TxID(value))`
///
/// `value` occupies the low 62 bits. Timestamps and transaction IDs are
/// monotonic counters that start near zero, so 62 bits (~4.6e18) is never
/// exhausted; `pack` asserts this invariant. The two distinct tag bits (rather
/// than a zero sentinel) are required because `Timestamp(0)` is a real value —
/// the logical clock hands out timestamp 0 to the first transaction.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct PackedTs(u64);

impl PackedTs {
    const TIMESTAMP_TAG: u64 = 1 << 62;
    const TXID_TAG: u64 = 1 << 63;
    const VALUE_MASK: u64 = (1 << 62) - 1;
    const NONE: PackedTs = PackedTs(0);

    #[inline]
    pub(super) fn pack(value: Option<TxTimestampOrID>) -> Self {
        match value {
            None => Self::NONE,
            Some(TxTimestampOrID::Timestamp(ts)) => {
                turso_assert!(ts <= Self::VALUE_MASK, "timestamp exceeds 62-bit range");
                PackedTs(Self::TIMESTAMP_TAG | ts)
            }
            Some(TxTimestampOrID::TxID(id)) => {
                turso_assert!(id <= Self::VALUE_MASK, "tx id exceeds 62-bit range");
                PackedTs(Self::TXID_TAG | id)
            }
        }
    }

    #[inline]
    fn unpack(self) -> Option<TxTimestampOrID> {
        if self.0 == 0 {
            None
        } else if self.0 & Self::TXID_TAG != 0 {
            Some(TxTimestampOrID::TxID(self.0 & Self::VALUE_MASK))
        } else {
            Some(TxTimestampOrID::Timestamp(self.0 & Self::VALUE_MASK))
        }
    }
}

impl std::fmt::Debug for PackedTs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.unpack(), f)
    }
}

/// A row version.
#[derive(Clone, Debug, PartialEq)]
pub struct RowVersion {
    /// Unique identifier for this version within the MvStore.
    /// Used for savepoint tracking to identify specific versions to rollback.
    pub id: u64,
    /// `begin`/`end` timestamps are bit-packed. Read them through the
    /// [`RowVersion::begin`]/[`RowVersion::end`] accessors and write them with
    /// [`RowVersion::set_begin`]/[`RowVersion::set_end`]; the raw `PackedTs`
    /// fields are `pub(crate)` only so they can be set in struct literals (via
    /// `PackedTs::pack`).
    pub(crate) begin: PackedTs,
    pub(crate) end: PackedTs,
    /// The record of a table row. `None` for an index row, because the key of
    /// its chain is the record. A version does not store its `RowID`: every
    /// version in a chain has the `RowID` of the chain.
    pub data: Option<crate::alloc::ArcSlice<u8>>,
    /// Indicates this version was created for a row that existed in B-tree before
    /// MVCC was enabled (e.g., after switching from WAL to MVCC journal mode).
    /// This flag helps the checkpoint logic determine if a delete should be
    /// checkpointed to the B-tree file.
    pub btree_resident: bool,
    /// The WAL position at which this version's *current* (begin, end) state was last
    /// materialized to the B-tree by a checkpoint. [`WalPos::ORIGIN`] means "not yet in the
    /// B-tree" — either never checkpointed, or its state changed (e.g. a delete set `end`) and
    /// the new state is not materialized yet. The version-store GC (`gc_version_chain` Rules 2/3)
    /// may only reclaim a version once its state is materialized (`!= ORIGIN`) AND every reader's
    /// read mark has reached that position — otherwise a reader pinned below it reads the stale
    /// B-tree and the version it needed is gone. Set by the checkpoint at materialization
    /// ([`MvStore::stamp_materialized`]); reset to ORIGIN when a delete supersedes the row.
    pub(super) materialized_at: WalPos,
}

#[derive(Debug)]
pub enum RowVersionState {
    LiveVersion,
    NotFound,
    Deleted,
}
pub type TxID = u64;

/// A log record contains all durable effects of a committed transaction,
/// pre-serialized into a frame buffer that the logical-log flush path
/// finalizes (backfills the TX header, appends the CRC trailer, optionally
/// chunk-encrypts the payload) and writes to disk.
#[derive(Debug)]
pub struct LogRecord {
    pub(super) tx_timestamp: TxID,
    /// Frame buffer that grows in place into the on-disk representation.
    /// The first `LOG_HDR_SIZE + TX_HEADER_SIZE` bytes are pre-reserved
    /// (zeros) so that op-entry appends land at the correct on-disk
    /// offset; the flush path backfills the framing prefix and appends
    /// the trailer.
    pub buf: DynVec<u8>,
    /// Number of op entries appended to `buf`. Includes any header op.
    pub op_count: u32,
    /// True once a `DatabaseHeader` op has been appended. At most one
    /// header op is allowed per transaction.
    pub(super) has_header: bool,
    /// Portable logical-change metadata stored alongside the MVCC recovery log.
    ///
    /// Recovery ignores this field. Raw-log consumers use it to resolve the
    /// recovery ops' MVCC table ids and read transaction-level metadata.
    #[cfg(feature = "conn_raw_api")]
    pub(super) portable_changes: crate::alloc::Vec<u8>,
    /// True when the committing connection requested portable logical-change
    /// frames, even if this transaction has no client-visible metadata.
    #[cfg(feature = "conn_raw_api")]
    pub portable_changes_enabled: bool,
    /// True when a frame must carry a portable transaction wrapper even if
    /// the wrapper metadata itself is empty.
    #[cfg(feature = "conn_raw_api")]
    pub(super) portable_changes_required: bool,
}

impl LogRecord {
    #[cfg_attr(
        feature = "aristo-instr",
        aristo::instrument::expose_pub(as = "new_for_test")
    )]
    pub(crate) fn new(tx_timestamp: TxID, alloc: DynAllocator) -> Result<Self> {
        let buf: DynVec<u8> = crate::alloc::try_vec![
            0;
            crate::mvcc::persistent_storage::logical_log::LOG_RECORD_PREFIX_SIZE;
            alloc
        ]?;
        Ok(Self {
            tx_timestamp,
            // Pre-reserve the framing prefix at the front of buf:
            //   [LOG_HDR slot (56B) | TX_HEADER slot (24B) | <ops here>]
            // The log-header slot is only filled on the very first write to
            // a log file; otherwise it stays zero and the flush path exposes
            // a shared view starting at `LOG_HDR_SIZE`, so those 56 bytes never
            // reach disk.
            buf,
            op_count: 0,
            has_header: false,
            #[cfg(feature = "conn_raw_api")]
            portable_changes: crate::alloc::vec![],
            #[cfg(feature = "conn_raw_api")]
            portable_changes_enabled: false,
            #[cfg(feature = "conn_raw_api")]
            portable_changes_required: false,
        })
    }

    fn empty(tx_timestamp: TxID, alloc: DynAllocator) -> Self {
        Self {
            tx_timestamp,
            buf: <DynVec<u8> as TursoVecInExt<u8, DynAllocator>>::new_in(alloc),
            op_count: 0,
            has_header: false,
            #[cfg(feature = "conn_raw_api")]
            portable_changes: crate::alloc::vec![],
            #[cfg(feature = "conn_raw_api")]
            portable_changes_enabled: false,
            #[cfg(feature = "conn_raw_api")]
            portable_changes_required: false,
        }
    }

    /// True iff no ops (row versions or header) have been appended.
    pub fn is_empty(&self) -> bool {
        let empty = self.op_count == 0;
        turso_assert!(
            !empty || !self.has_header,
            "header shouldn't have been written"
        );
        empty
    }

    /// Test-only constructor that eagerly serializes a list of row versions
    /// and an optional `DatabaseHeader` into the payload buffer using the
    /// production wire format. Production code uses
    /// [`DurableStorage::serialize_row_version`] and
    /// [`DurableStorage::serialize_database_header`] instead so the bytes are
    /// appended one op at a time.
    #[cfg(any(test, feature = "test_helper"))]
    pub fn for_test(
        tx_timestamp: TxID,
        row_versions: &[(RowID, RowVersion)],
        header: Option<DatabaseHeader>,
    ) -> Self {
        let mut record = Self::new(tx_timestamp, DynAllocator::default())
            .expect("failed to allocate logical log record in test");
        for (row_id, rv) in row_versions {
            record.push_row_version_for_test(row_id, rv);
        }
        if let Some(hdr) = header {
            record.set_header_for_test(&hdr);
        }
        record
    }

    /// Test-only: append one row-version op to the payload buffer.
    #[cfg(any(test, feature = "test_helper"))]
    pub(super) fn push_row_version_for_test(&mut self, row_id: &RowID, row_version: &RowVersion) {
        crate::mvcc::persistent_storage::logical_log::LogSerializer::new(&mut self.buf)
            .serialize_op_entry(row_id, row_version, None)
            .expect("failed to serialize row version in test");
        self.op_count += 1;
    }

    /// Test-only: append a `DatabaseHeader` op to the payload buffer.
    #[cfg(any(test, feature = "test_helper"))]
    fn set_header_for_test(&mut self, header: &DatabaseHeader) {
        assert!(!self.has_header, "header op appended twice in test");
        crate::mvcc::persistent_storage::logical_log::LogSerializer::new(&mut self.buf)
            .serialize_header_entry(header)
            .expect("failed to serialize database header in test");
        self.has_header = true;
        self.op_count += 1;
    }
}

#[cfg(feature = "conn_raw_api")]
fn portable_table_id_from_rootpage(rootpage: i64) -> MVTableId {
    if rootpage > 0 {
        MVTableId::from(-rootpage)
    } else {
        MVTableId::from(rootpage)
    }
}

#[derive(Clone, Debug)]
#[cfg(feature = "conn_raw_api")]
struct PortableTableRef {
    name: String,
}

#[cfg(feature = "conn_raw_api")]
fn rootpage_for_mv_table_id<Clock: LogicalClock, A: ConcurrentAllocator>(
    mvcc_store: &MvStore<Clock, A>,
    table_id: MVTableId,
) -> i64 {
    mvcc_store
        .table_id_to_rootpage
        .get(&table_id)
        .and_then(|entry| entry.value().root_page)
        .map(|rootpage| rootpage as i64)
        .unwrap_or_else(|| i64::from(table_id))
}

#[cfg(feature = "conn_raw_api")]
fn table_name_for_rootpage_in_schema(schema: &Schema, rootpage: i64) -> Option<String> {
    if rootpage == 0 {
        return None;
    }
    if let Some(name) = schema.table_name_for_root_page(rootpage) {
        return Some(name.to_string());
    }
    let alternate_rootpage = -rootpage;
    if alternate_rootpage == 0 {
        return None;
    }
    schema
        .table_name_for_root_page(alternate_rootpage)
        .map(ToString::to_string)
}

#[cfg(feature = "conn_raw_api")]
fn table_name_for_rootpage(connection: &Connection, rootpage: i64) -> Option<String> {
    {
        let schema = connection.schema.read();
        if let Some(name) = table_name_for_rootpage_in_schema(&schema, rootpage) {
            return Some(name);
        }
    }

    let schema = connection.db.schema.lock();
    table_name_for_rootpage_in_schema(&schema, rootpage)
}

#[cfg(feature = "conn_raw_api")]
fn table_name_for_rootpage_in_mvcc_schema<Clock: LogicalClock, A: ConcurrentAllocator>(
    mvcc_store: &MvStore<Clock, A>,
    rootpage: i64,
) -> Option<String> {
    if rootpage == 0 {
        return None;
    }
    let alternate_rootpage = -rootpage;
    for entry in mvcc_store.rows.iter() {
        if entry.key().table_id != SQLITE_SCHEMA_MVCC_TABLE_ID {
            continue;
        }
        let row_versions = entry.value().read();
        for row_version in row_versions.iter().rev() {
            if row_version.end().is_some() {
                continue;
            }
            let Ok(row) = SqliteSchemaRow::from_record_bytes(row_version.payload(entry.key()))
            else {
                continue;
            };
            if row.root_page == rootpage || row.root_page == alternate_rootpage {
                return Some(row.name.to_string());
            }
        }
    }
    None
}

#[cfg(feature = "conn_raw_api")]
fn portable_table_name_for_mv_table_id<Clock: LogicalClock, A: ConcurrentAllocator>(
    connection: &Connection,
    mvcc_store: &MvStore<Clock, A>,
    table_id: MVTableId,
) -> Option<String> {
    // `table_id` is the id as serialized into the log (see
    // `canonicalize_table_id`), so interpret it directly as a rootpage first;
    // `table_id_to_rootpage` is keyed by in-memory counter ids and a canonical
    // -(root_page) id can alias an unrelated object's counter id. The map is
    // only a fallback for a stale id serialized before a concurrent checkpoint
    // published new roots.
    let direct = i64::from(table_id);
    if let Some(name) = table_name_for_rootpage(connection, direct)
        .or_else(|| table_name_for_rootpage_in_mvcc_schema(mvcc_store, direct))
    {
        return Some(name);
    }
    let rootpage = rootpage_for_mv_table_id(mvcc_store, table_id);
    if rootpage == direct {
        return None;
    }
    table_name_for_rootpage(connection, rootpage)
        .or_else(|| table_name_for_rootpage_in_mvcc_schema(mvcc_store, rootpage))
}

#[cfg(feature = "conn_raw_api")]
fn portable_delete_op_extension_for_row_version<Clock: LogicalClock, A: ConcurrentAllocator>(
    connection: &Connection,
    mvcc_store: &MvStore<Clock, A>,
    id: &RowID,
    row_version: &RowVersion,
) -> Result<Option<Vec<u8>>> {
    if !connection.portable_logical_changes_enabled() {
        return Ok(None);
    }
    if !matches!(row_version.end(), Some(TxTimestampOrID::Timestamp(_))) {
        return Ok(None);
    }
    let RowKey::Int(rowid) = id.row_id else {
        return Ok(None);
    };

    if id.table_id == SQLITE_SCHEMA_MVCC_TABLE_ID {
        let extension = LogSerializer::encode_delete_portable_extension(
            Some(row_version.payload(id)),
            None,
            Some(rowid),
        )?;
        return Ok((!extension.is_empty()).then_some(extension));
    }

    let Some(table_name) = portable_table_name_for_mv_table_id(connection, mvcc_store, id.table_id)
    else {
        return Ok(None);
    };
    if !is_portable_logical_name(&table_name) {
        return Ok(None);
    }

    let schema = connection.schema.read();
    let Some(table) = schema.get_btree_table(NamespaceId::ROOT, &table_name) else {
        return Ok(None);
    };

    let mut record_values = None;
    let mut pk_values = Vec::with_capacity(table.primary_key_columns.len());
    for (pk_name, _) in &table.primary_key_columns {
        let Some((logical_column, column)) = table.get_column(pk_name) else {
            return Err(LimboError::InternalError(format!(
                "primary key column {pk_name} not found for table {table_name}"
            )));
        };
        if column.is_rowid_alias() {
            pk_values.push(Value::from_i64(rowid));
            continue;
        }
        let values = match &record_values {
            Some(values) => values,
            None => record_values.insert(
                ImmutableRecordRef::from_bin_record(row_version.payload(id)).get_values_owned()?,
            ),
        };
        let physical_column = table.logical_to_physical_column(logical_column);
        let Some(value) = values.get(physical_column).cloned() else {
            return Err(LimboError::Corrupt(format!(
                "DELETE_TABLE record for {table_name} missing primary key column {pk_name}"
            )));
        };
        pk_values.push(value);
    }

    let pk_record = if pk_values.is_empty() {
        crate::alloc::vec![]
    } else {
        ImmutableRecord::from_values(&pk_values, pk_values.len())?.into_payload()
    };
    let extension =
        LogSerializer::encode_delete_portable_extension(None, Some(&pk_record), Some(rowid))?;
    Ok((!extension.is_empty()).then_some(extension))
}

/// A transaction timestamp or ID.
///
/// Versions either track a timestamp or a transaction ID, depending on the
/// phase of the transaction. During the active phase, new versions track the
/// transaction ID in the `begin` and `end` fields. After a transaction commits,
/// versions switch to tracking timestamps.
#[derive(Clone, Copy, Debug, PartialEq, PartialOrd)]
pub enum TxTimestampOrID {
    /// A committed transaction's timestamp.
    Timestamp(u64),
    /// The ID of a non-committed transaction.
    TxID(TxID),
}

/// Tracks versions created/modified during a savepoint for rollback.
/// Used for statement-level savepoints in interactive transactions.
#[derive(Debug, Default)]
enum SavepointKind {
    /// Internal savepoint used for statement-level rollback.
    #[default]
    Statement,
    /// User-visible named savepoint.
    Named {
        name: String,
        starts_transaction: bool,
    },
}

/// Tracks row/index version deltas created inside a single savepoint scope.
#[derive(Debug, Default)]
struct Savepoint {
    kind: SavepointKind,
    deferred_fk_violations: DeferredFkViolations,
    header: DatabaseHeader,
    header_dirty: bool,
    /// Versions CREATED during this savepoint (insert operations).
    /// On rollback: these versions are removed from their chains.
    created_table_versions: Vec<(RowID, u64)>,
    created_index_versions: Vec<((MVTableId, Arc<SortableIndexKey>), u64)>,
    /// Versions DELETED during this savepoint (end timestamp set).
    /// On rollback: clear end timestamp to restore visibility.
    deleted_table_versions: Vec<(RowID, u64)>,
    deleted_index_versions: Vec<((MVTableId, Arc<SortableIndexKey>), u64)>,
    /// Length of the write set when this savepoint began. While the savepoint is
    /// open, the write set does not get shorter than this, so on rollback the
    /// entries from this index on are the chains that the savepoint added.
    write_set_len_at_begin: usize,
}

impl Savepoint {
    /// Creates an internal statement savepoint used for per-statement rollback.
    fn statement(
        header: DatabaseHeader,
        header_dirty: bool,
        write_set_len_at_begin: usize,
    ) -> Self {
        Self {
            header,
            header_dirty,
            write_set_len_at_begin,
            ..Default::default()
        }
    }

    /// Creates a user-visible named savepoint snapshot.
    fn named(
        name: String,
        starts_transaction: bool,
        deferred_fk_violations: DeferredFkViolations,
        header: DatabaseHeader,
        header_dirty: bool,
        write_set_len_at_begin: usize,
    ) -> Self {
        Self {
            kind: SavepointKind::Named {
                name,
                starts_transaction,
            },
            deferred_fk_violations,
            header,
            header_dirty,
            write_set_len_at_begin,
            ..Default::default()
        }
    }

    /// Merges child savepoint deltas into this savepoint.
    ///
    /// Called when releasing nested savepoints so outer rollback still has a full undo set.
    fn merge_from(&mut self, mut other: Savepoint) {
        self.created_table_versions
            .append(&mut other.created_table_versions);
        self.created_index_versions
            .append(&mut other.created_index_versions);
        self.deleted_table_versions
            .append(&mut other.deleted_table_versions);
        self.deleted_index_versions
            .append(&mut other.deleted_index_versions);
    }
}

struct SavepointRollbackResult {
    /// Savepoints that were rolled back, in the order they were created (oldest to newest).
    rolledback_savepoints: Vec<Savepoint>,
    /// Deferred FK counter snapshot captured at the target named savepoint.
    deferred_fk_violations: DeferredFkViolations,
}

/// For each table and index, the end_ts of the last writer of it that reached
/// Preparing. The COMMIT check of read ranges skips a table whose stamp is not
/// above the begin_ts of the transaction. A stamp that is too high only makes
/// the check walk the table. After the database opens, each stamp starts at 0,
/// because each new begin_ts is above each replayed commit.
#[derive(Debug, Default)]
struct CommitStamps(RwLock<HashMap<MVTableId, Arc<AtomicU64>>>);

impl CommitStamps {
    /// The commit stamps of the tables and indexes in `table_ids`, each once.
    fn get_all(
        &self,
        table_ids: impl Iterator<Item = MVTableId>,
    ) -> SmallVec<[(MVTableId, Arc<AtomicU64>); 2]> {
        let mut stamps: SmallVec<[(MVTableId, Arc<AtomicU64>); 2]> = SmallVec::new();

        for table_id in table_ids {
            // The writes of a row go to its table and then to its indexes, so a
            // stamp that is there already is one of the last ones.
            if !stamps.iter().rev().any(|(id, _)| *id == table_id) {
                stamps.push((table_id, self.get(table_id)));
            }
        }

        stamps
    }

    /// The commit stamp of `table_id`. A new stamp starts at 0.
    fn get(&self, table_id: MVTableId) -> Arc<AtomicU64> {
        // Each COMMIT comes through here, so the common case, a stamp that
        // exists, must not take the write lock of the map.
        if let Some(stamp) = self.0.read().get(&table_id) {
            return stamp.clone();
        }

        self.0
            .write()
            .entry(table_id)
            .or_insert_with(|| Arc::new(AtomicU64::new(0)))
            .clone()
    }

    /// The commit stamp of `table_id`, or 0 when no writer wrote it.
    fn load(&self, table_id: MVTableId) -> u64 {
        self.0
            .read()
            .get(&table_id)
            .map_or(0, |stamp| stamp.load(Ordering::Acquire))
    }

    /// Forgets the stamp of a table or index that no transaction can use any
    /// more.
    fn remove(&self, table_id: MVTableId) {
        self.0.write().remove(&table_id);
    }

    /// Forgets all stamps. No transaction may be open.
    fn clear(&self) {
        self.0.write().clear();
    }
}

/// The version chains that a transaction wrote, in the order of its first write
/// to each chain. A chain is in the write set exactly when it has a version that
/// the transaction created or deleted, so a writer adds a chain only when the
/// chain had no such version before the write. Thus each chain appears once.
#[derive(Debug)]
struct WriteSet<A: RowVersionAllocator = TursoAllocator> {
    entries: Vec<(RowID, RowVersions<A>)>,
}

impl<A: RowVersionAllocator> Default for WriteSet<A> {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
        }
    }
}

impl<A: RowVersionAllocator> WriteSet<A> {
    fn new() -> Self {
        Self::default()
    }

    #[spec(
        requires: self.entries.len() > 4096
            || !self.entries.iter().any(|(_, chain)| Arc::ptr_eq(chain, &row_versions)),
    )]
    fn push(&mut self, id: RowID, row_versions: RowVersions<A>) {
        self.entries.push((id, row_versions));
    }

    fn len(&self) -> usize {
        self.entries.len()
    }

    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn iter(&self) -> std::slice::Iter<'_, (RowID, RowVersions<A>)> {
        self.entries.iter()
    }

    fn take(&mut self) -> Self {
        std::mem::take(self)
    }
}

/// Transaction
#[derive(Debug)]
pub(crate) struct Transaction<A: RowVersionAllocator = TursoAllocator> {
    /// The state of the transaction.
    state: AtomicTransactionState,
    /// The transaction ID.
    tx_id: u64,
    /// The transaction begin timestamp.
    begin_ts: u64,
    /// The transaction write set. Only writer is the [Transaction]'s own connection.
    write_set: Mutex<WriteSet<A>>,
    /// The transaction header.
    header: RwLock<DatabaseHeader>,
    /// True when the transaction mutated its local database header snapshot.
    header_dirty: AtomicBool,
    /// Stack of savepoints for statement-level rollback.
    /// Each savepoint tracks versions created/deleted during that statement.
    savepoint_stack: RwLock<Vec<Savepoint>>,
    /// True when this transaction currently holds the serialized logical-log commit lock.
    pager_commit_lock_held: AtomicBool,
    /// True once this transaction's commit record is in the logical log.
    /// From then on the transaction commits whatever happens to the
    /// statement driving it: later records are chained after its record
    /// and recovery replays it.
    log_appended: AtomicBool,
    /// Number of unresolved commit dependencies (must reach 0 before commit).
    /// i.e the number of transactions this transaction is dependent on and waiting for
    /// commit or abort.
    /// Hekaton Section 2.7: "A transaction cannot commit until this counter is zero."
    commit_dep_counter: AtomicU64,
    /// Transaction IDs that depend on this transaction (notified on commit/abort).
    /// Hekaton Section 2.7: "CommitDepSet, that stores transaction IDs of the
    /// transactions that depend on T."
    commit_dep_set: Mutex<HashSet<TxID>>,
    /// True when this transaction holds `blocking_checkpoint_lock` in read mode
    /// (truncate / flag-off path only). Passive `begin_tx` does not pin the lock.
    holds_blocking_checkpoint_read: AtomicBool,
    /// This transaction's frozen WAL read mark `(checkpoint_seq, max_frame)`, captured when it
    /// pinned its read transaction at begin. A checkpoint-materialized B-tree is physically
    /// reachable by this transaction only if `materialized_at <= read_mark` — i.e. the
    /// materialization's frames are at-or-below this read mark (or in an earlier, backfilled WAL
    /// epoch). See [`MvStore::is_btree_readable_at`] / [`MvStore::compute_min_reader_mark`].
    read_mark: WalPos,
    /// Table and index ids this transaction allocated with `CreateBtree`. No other
    /// transaction can see these objects, so rollback drops their row maps whole.
    created_table_ids: Mutex<Vec<MVTableId>>,
    /// The portable logical-change setting of the connection when this transaction
    /// began.
    portable_logical_changes: bool,
    /// The write counter and the abort flag. The cursors of the transaction keep a clone.
    shared: Arc<TxSharedState>,
}

/// The state of a transaction that its cursors read. It is in one `Arc`, so that a cursor
/// keeps it and reads it without a lookup of the transaction.
#[derive(Debug)]
pub(crate) struct TxSharedState {
    /// Incremented after each write of this transaction to a version chain, and after
    /// each undo of such writes at `ROLLBACK TO`. Cursors compare it to find out whether
    /// their MvStore head can be stale. Writes of other transactions do not change it,
    /// because this transaction does not see them.
    pub(super) writes: AtomicU64,
    /// Flag: a depended-on transaction aborted; this transaction must abort too.
    /// Hekaton Section 2.7: "AbortNow that other transactions can set to tell T to abort."
    /// It only goes from false to true.
    pub(super) abort_now: AtomicBool,
    /// Which reads the cursors of this transaction record. It is fixed when the
    /// transaction begins.
    pub(super) read_tracking: ReadTracking,
    /// The key ranges that the closed cursors of this transaction read.
    /// `ROLLBACK TO` and a statement rollback keep them, because the reads
    /// before the savepoint can still have decided the writes that the
    /// transaction keeps.
    pub(super) read_set: Mutex<TxReadSet>,
}

impl TxSharedState {
    pub(crate) fn new(read_tracking: ReadTracking) -> Self {
        Self {
            writes: AtomicU64::new(0),
            abort_now: AtomicBool::new(false),
            read_tracking,
            read_set: Mutex::new(TxReadSet::default()),
        }
    }
}

impl<A: RowVersionAllocator> Transaction<A> {
    fn new(
        tx_id: u64,
        begin_ts: u64,
        header: DatabaseHeader,
        read_mark: WalPos,
        portable_logical_changes: bool,
        read_tracking: ReadTracking,
    ) -> Transaction<A> {
        Transaction {
            state: TransactionState::Active.into(),
            tx_id,
            begin_ts,
            read_mark,
            portable_logical_changes,
            write_set: Mutex::new(WriteSet::new()),
            header: RwLock::new(header),
            header_dirty: AtomicBool::new(false),
            savepoint_stack: RwLock::new(Vec::new()),
            pager_commit_lock_held: AtomicBool::new(false),
            log_appended: AtomicBool::new(false),
            commit_dep_counter: AtomicU64::new(0),
            commit_dep_set: Mutex::new(HashSet::default()),
            holds_blocking_checkpoint_read: AtomicBool::new(false),
            shared: Arc::new(TxSharedState::new(read_tracking)),
            created_table_ids: Mutex::new(Vec::new()),
        }
    }

    /// Adds a chain that this transaction just wrote for the first time. The caller
    /// must make sure that the chain had no version of this transaction before the
    /// write, because the write set does not check for duplicates.
    fn add_to_write_set(&self, id: RowID, row_versions: RowVersions<A>) {
        turso_assert_eq!(
            self.state,
            TransactionState::Active,
            "write set cannot be modified unless transaction is active"
        );
        self.write_set.lock().push(id, row_versions);
    }

    /// Begin a new savepoint for statement-level tracking.
    fn begin_savepoint(&self) {
        let depth = self.savepoint_stack.read().len();
        tracing::debug!("begin_savepoint(tx_id={}, depth={})", self.tx_id, depth);
        let header = *self.header.read();
        let header_dirty = self.header_dirty.load(Ordering::Acquire);
        let write_set_len = self.write_set.lock().len();
        self.savepoint_stack.write().push(Savepoint::statement(
            header,
            header_dirty,
            write_set_len,
        ));
    }

    /// Begin a new named savepoint. If `starts_transaction` is true, this savepoint represents the
    /// beginning of an interactive transaction and will be used to track deferred FK violations
    /// for that transaction.
    fn begin_named_savepoint(
        &self,
        name: String,
        starts_transaction: bool,
        deferred_fk_violations: DeferredFkViolations,
    ) {
        let depth = self.savepoint_stack.read().len();
        tracing::debug!(
            "begin_named_savepoint(tx_id={}, depth={}, name={})",
            self.tx_id,
            depth,
            name
        );
        let header = *self.header.read();
        let header_dirty = self.header_dirty.load(Ordering::Acquire);
        let write_set_len = self.write_set.lock().len();
        self.savepoint_stack.write().push(Savepoint::named(
            name,
            starts_transaction,
            deferred_fk_violations,
            header,
            header_dirty,
            write_set_len,
        ));
    }

    /// Release the newest savepoint (statement completed successfully).
    fn release_savepoint(&self) {
        let depth = self.savepoint_stack.read().len();
        tracing::debug!("release_savepoint(tx_id={}, depth={})", self.tx_id, depth);
        let mut savepoints = self.savepoint_stack.write();
        if !matches!(
            savepoints.last().map(|savepoint| &savepoint.kind),
            Some(SavepointKind::Statement)
        ) {
            return;
        }
        let savepoint = savepoints.pop().expect("savepoint must exist");
        if let Some(parent) = savepoints.last_mut() {
            parent.merge_from(savepoint);
        }
    }

    fn pop_statement_savepoint(&self) -> Option<Savepoint> {
        let mut savepoints = self.savepoint_stack.write();
        if !matches!(
            savepoints.last().map(|savepoint| &savepoint.kind),
            Some(SavepointKind::Statement)
        ) {
            return None;
        }
        savepoints.pop()
    }

    /// Release a named savepoint. If this savepoint starts a transaction, returns
    /// [SavepointResult::Commit] to indicate the transaction should be committed.
    #[spec(
        captures: self.savepoint_stack.read().len() as old_len,
        ensures: |out| matches!(out, SavepointResult::Release)
            || self.savepoint_stack.read().len() == old_len,
    )]
    fn release_named_savepoint(&self, name: &str) -> SavepointResult {
        let mut savepoints = self.savepoint_stack.write();
        let Some(target_idx) = savepoints.iter().rposition(|savepoint| {
            matches!(
                savepoint.kind,
                SavepointKind::Named {
                    name: ref savepoint_name,
                    ..
                } if savepoint_name == name
            )
        }) else {
            return SavepointResult::NotFound;
        };

        let commits_transaction = if matches!(
            savepoints[target_idx].kind,
            SavepointKind::Named {
                starts_transaction: true,
                ..
            }
        ) && target_idx == 0
        {
            SavepointResult::Commit
        } else {
            SavepointResult::Release
        };
        if matches!(commits_transaction, SavepointResult::Commit) {
            // Defer mutation until transaction commit succeeds. If commit fails
            // (e.g. deferred FK violation), savepoints must remain intact.
            return commits_transaction;
        }

        let drained: Vec<Savepoint> = savepoints.drain(target_idx..).collect();
        if let Some(parent) = savepoints.last_mut() {
            for savepoint in drained {
                parent.merge_from(savepoint);
            }
        }
        commits_transaction
    }

    /// Find the named savepoint to rollback to and pop all savepoints above it. Returns the rolled
    /// back savepoints and net change in deferred FK violations for undoing changes to transaction
    /// state.
    fn rollback_to_named_savepoint(&self, name: &str) -> Option<SavepointRollbackResult> {
        let mut savepoints = self.savepoint_stack.write();
        let target_idx = savepoints.iter().rposition(|savepoint| {
            matches!(
                savepoint.kind,
                SavepointKind::Named {
                    name: ref savepoint_name,
                    ..
                } if savepoint_name == name
            )
        })?;

        let target_name = match &savepoints[target_idx].kind {
            SavepointKind::Named { name, .. } => name.clone(),
            SavepointKind::Statement => unreachable!("target idx points to named savepoint"),
        };
        let starts_transaction = matches!(
            savepoints[target_idx].kind,
            SavepointKind::Named {
                starts_transaction: true,
                ..
            }
        );
        let deferred_fk_violations = savepoints[target_idx].deferred_fk_violations;
        let header = savepoints[target_idx].header;
        let header_dirty = savepoints[target_idx].header_dirty;
        // The rollback of the drained savepoints shortens the write set to this
        // length after this function returns.
        let write_set_len_at_begin = savepoints[target_idx].write_set_len_at_begin;

        let drained: Vec<Savepoint> = savepoints.drain(target_idx..).collect();
        savepoints.push(Savepoint::named(
            target_name,
            starts_transaction,
            deferred_fk_violations,
            header,
            header_dirty,
            write_set_len_at_begin,
        ));
        Some(SavepointRollbackResult {
            rolledback_savepoints: drained,
            deferred_fk_violations,
        })
    }

    /// Record a version that was created during the current savepoint.
    fn record_created_table_version(&self, rowid: RowID, version_id: u64) {
        self.note_write();
        if let Some(savepoint) = self.savepoint_stack.write().last_mut() {
            tracing::debug!(
                "record_created_table_version(tx_id={}, table_id={}, row_id={}, version_id={})",
                self.tx_id,
                rowid.table_id,
                rowid.row_id,
                version_id
            );
            savepoint.created_table_versions.push((rowid, version_id));
        }
    }

    /// Record an index version that was created during the current savepoint.
    fn record_created_index_version(
        &self,
        key: (MVTableId, Arc<SortableIndexKey>),
        version_id: u64,
    ) {
        self.note_write();
        if let Some(savepoint) = self.savepoint_stack.write().last_mut() {
            tracing::debug!(
                "record_created_index_version(tx_id={}, table_id={}, version_id={})",
                self.tx_id,
                key.0,
                version_id
            );
            savepoint.created_index_versions.push((key, version_id));
        }
    }

    /// Record a version that was deleted during the current savepoint.
    fn record_deleted_table_version(&self, rowid: RowID, version_id: u64) {
        self.note_write();
        if let Some(savepoint) = self.savepoint_stack.write().last_mut() {
            tracing::debug!(
                "record_deleted_table_version(tx_id={}, table_id={}, row_id={}, version_id={})",
                self.tx_id,
                rowid.table_id,
                rowid.row_id,
                version_id
            );
            savepoint.deleted_table_versions.push((rowid, version_id));
        }
    }

    /// Record an index version that was deleted during the current savepoint.
    fn record_deleted_index_version(
        &self,
        key: (MVTableId, Arc<SortableIndexKey>),
        version_id: u64,
    ) {
        self.note_write();
        if let Some(savepoint) = self.savepoint_stack.write().last_mut() {
            tracing::debug!(
                "record_deleted_index_version(tx_id={}, table_id={}, version_id={})",
                self.tx_id,
                key.0,
                version_id
            );
            savepoint.deleted_index_versions.push((key, version_id));
        }
    }

    /// Counts a write of this transaction. See [`Self::writes`].
    fn note_write(&self) {
        self.shared.writes.fetch_add(1, Ordering::SeqCst);
    }
}

impl<A: RowVersionAllocator> std::fmt::Display for Transaction<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::result::Result<(), std::fmt::Error> {
        write!(
            f,
            "{{ state: {}, id: {}, begin_ts: {}, write_set: ",
            self.state.load(),
            self.tx_id,
            self.begin_ts,
        )?;

        match self.write_set.try_lock() {
            Some(write_set) => {
                write!(f, "[")?;
                for (i, (id, _chain)) in write_set.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?
                    }
                    write!(f, "{id:?}")?;
                }
                write!(f, "]")?;
            }
            None => write!(f, "<locked>")?,
        }

        write!(f, " }}")
    }
}

/// Transaction state.
#[derive(Debug, Clone, PartialEq, Copy)]
pub enum TransactionState {
    Active,
    /// Preparing state includes the end_ts so other transactions can compare
    /// timestamps during validation to resolve races (first-committer-wins).
    Preparing(u64),
    Aborted,
    Terminated,
    Committed(u64),
}

impl TransactionState {
    // Bit patterns for encoding states with timestamps
    const PREPARING_BIT: u64 = 0x4000_0000_0000_0000;
    const COMMITTED_BIT: u64 = 0x8000_0000_0000_0000;
    const TIMESTAMP_MASK: u64 = 0x3fff_ffff_ffff_ffff;

    fn encode(&self) -> u64 {
        match self {
            TransactionState::Active => 0,
            TransactionState::Preparing(ts) => {
                // We only support 2^62 - 1 timestamps
                assert!(ts & !Self::TIMESTAMP_MASK == 0);
                Self::PREPARING_BIT | ts
            }
            TransactionState::Aborted => 1,
            TransactionState::Terminated => 2,
            TransactionState::Committed(ts) => {
                // We only support 2^62 - 1 timestamps
                turso_assert_eq!(ts & !Self::TIMESTAMP_MASK, 0);
                Self::COMMITTED_BIT | ts
            }
        }
    }

    fn decode(v: u64) -> Self {
        match v {
            0 => TransactionState::Active,
            1 => TransactionState::Aborted,
            2 => TransactionState::Terminated,
            v if v & Self::COMMITTED_BIT != 0 => {
                TransactionState::Committed(v & Self::TIMESTAMP_MASK)
            }
            v if v & Self::PREPARING_BIT != 0 => {
                TransactionState::Preparing(v & Self::TIMESTAMP_MASK)
            }
            _ => panic!("Invalid transaction state"),
        }
    }
}

// Transaction state encoded into a single 64-bit atomic.
#[derive(Debug)]
pub(crate) struct AtomicTransactionState {
    pub(crate) state: AtomicU64,
}

impl From<TransactionState> for AtomicTransactionState {
    fn from(state: TransactionState) -> Self {
        Self {
            state: AtomicU64::new(state.encode()),
        }
    }
}

impl From<AtomicTransactionState> for TransactionState {
    fn from(state: AtomicTransactionState) -> Self {
        let encoded = state.state.load(Ordering::Acquire);
        TransactionState::decode(encoded)
    }
}

impl std::cmp::PartialEq<TransactionState> for AtomicTransactionState {
    fn eq(&self, other: &TransactionState) -> bool {
        &self.load() == other
    }
}

impl std::fmt::Display for TransactionState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::result::Result<(), std::fmt::Error> {
        match self {
            TransactionState::Active => write!(f, "Active"),
            TransactionState::Preparing(ts) => write!(f, "Preparing({ts})"),
            TransactionState::Committed(ts) => write!(f, "Committed({ts})"),
            TransactionState::Aborted => write!(f, "Aborted"),
            TransactionState::Terminated => write!(f, "Terminated"),
        }
    }
}

impl AtomicTransactionState {
    #[spec(requires: transaction_state_transition_is_legal(self.load(), state))]
    fn store(&self, state: TransactionState) {
        self.state.store(state.encode(), Ordering::Release);
    }

    fn load(&self) -> TransactionState {
        TransactionState::decode(self.state.load(Ordering::Acquire))
    }
}

#[allow(clippy::large_enum_variant)]
enum CommitState<Clock: LogicalClock, A: ConcurrentAllocator = TursoAllocator> {
    Initial,
    Commit {
        end_ts: u64,
        /// For each table and index that the transaction wrote, its commit
        /// stamp before the transaction raised it: the end_ts of the last other
        /// writer.
        stamps_of_others: SmallVec<[(MVTableId, u64); 2]>,
    },
    /// Wait for unresolved commit dependencies before building the durable
    /// committed view for the logical log.
    /// Hekaton Section 3.2: "If T passes validation, it must wait for outstanding
    /// commit dependencies to be resolved."
    WaitForDependencies {
        end_ts: u64,
    },
    /// Build the committed log record incrementally, yielding every
    /// `MVCC_COMMIT_BATCH_SIZE` rowids so that very large write sets
    /// (e.g. CREATE INDEX on a multi-million row table) don't monopolize
    /// the executor.
    BuildLogRecord(BuildLogRecordCtx),
    BeginCommitLogicalLog {
        end_ts: u64,
        log_record: LogRecord,
    },
    /// Enqueued behind a group-commit leader, or waiting for
    /// `durable_through` to cover this ticket.
    AwaitGroupCommit {
        end_ts: u64,
        ticket: u64,
    },
    UpgradeLogicalLogHeader {
        end_ts: u64,
        log_record: LogRecord,
    },
    WriteLogicalLog {
        end_ts: u64,
        log_record: LogRecord,
    },
    FinishLogicalLogWrite {
        end_ts: u64,
    },
    /// Mark the record as written after extra durability work from
    /// `on_log_write_complete` finishes.
    MarkLogRecordWritten {
        end_ts: u64,
    },
    SyncLogicalLog {
        end_ts: u64,
    },
    /// Fsync the log through `written_through` after a leader dropped,
    /// then return to [`CommitState::AwaitGroupCommit`].
    SyncGroupPrefix {
        end_ts: u64,
        ticket: u64,
    },
    GroupPrefixSynced {
        end_ts: u64,
        ticket: u64,
    },
    EndCommitLogicalLog {
        end_ts: u64,
    },
    Checkpoint {
        // TODO: if and when we transform this code to async we won't be needing this explicit state machine nor
        // the mutex
        state_machine: Box<Mutex<StateMachine<CheckpointStateMachine<Clock, A>>>>,
    },
    MarkDirtyKeys {
        end_ts: u64,
        cursor: usize,
        log_record: Option<LogRecord>,
    },
    CommitEnd {
        end_ts: u64,
    },
    /// Publish committed timestamps into the live MVCC chains in chunks
    /// of `MVCC_COMMIT_BATCH_SIZE` rowids, yielding between chunks. The
    /// transaction is already in the Committed state at this point, so
    /// readers consult `txs[tx_id]` to resolve any TxID references that
    /// haven't been rewritten yet.
    RewriteLiveVersions(RewriteLiveVersionsCtx),
    /// Final post-rewrite cleanup: drain commit dependents, release the
    /// commit lock, update the global header and finish the tx.
    FinalizeCommit {
        end_ts: u64,
    },
    /// The transaction is committed and no longer in `txs`. Start the
    /// auto-checkpoint if it is due, or else collect old versions.
    PostCommit,
}

/// The stages of a commit. A COMMIT that has a transaction on more than one
/// database runs each stage on all of them before the next stage starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum CommitStage {
    /// Check the transaction for conflicts, wait for the transactions that it
    /// depends on, and build its log record. Another transaction can make this
    /// stage fail. The log does not have the record yet, so a failure rolls the
    /// transaction back.
    Prepare,
    /// Write and sync the log record, and make the transaction visible. No
    /// other transaction can make this stage fail. After an I/O error, a crash
    /// or a statement that is dropped here, the transaction is committed when
    /// the log has the record.
    Write,
    /// Run the auto-checkpoint if it is due. The transaction is committed.
    Checkpoint,
}

/// Iteration state for the chunked `BuildLogRecord` step.
#[derive(Debug)]
pub struct BuildLogRecordCtx {
    end_ts: u64,
    pub log_record: LogRecord,
    /// Index into `CommitStateMachine::write_set` for the current pass.
    pub cursor: usize,
    /// True while emitting schema rows (sqlite_schema), false during the
    /// data-row pass. Schema rows are emitted first so log replay sees
    /// CREATE TABLE before related INSERTs.
    schema_process: bool,
    /// Snapshot of `tx.header` taken when `header_dirty` was observed
    /// at the start of BuildLogRecord. Appended as an `OP_UPDATE_HEADER`
    /// op after both row-version passes complete (preserves on-disk
    /// order: ops first, header last).
    pending_header: Option<DatabaseHeader>,
    /// Indexes of the sqlite_schema entries in the write set, found by the
    /// first step of BuildLogRecord. The write set does not change after the
    /// transaction leaves the Active state, so the later steps read these
    /// entries instead of all the entries of the write set.
    schema_entries: Option<Vec<usize>>,
}

/// Iteration state for the chunked `RewriteLiveVersions` step.
#[derive(Debug)]
pub struct RewriteLiveVersionsCtx {
    end_ts: u64,
    /// Index into `CommitStateMachine::write_set`.
    pub cursor: usize,
}

/// How many rowids `BuildLogRecord` / `RewriteLiveVersions` process before
/// yielding to the executor. Picked to amortize state-machine overhead
/// while keeping a CREATE INDEX on a 2M-row table responsive.
pub const MVCC_COMMIT_BATCH_SIZE: usize = 1024;

#[derive(Debug)]
enum WriteRowState {
    Initial,
    Seek,
    /// After seek returns TryAdvance for an index key stored in an interior node,
    /// advance the cursor to that interior cell so insert overwrites it.
    Advance,
    Insert,
    /// Move to the next record in order to leave the cursor in the next position, this is used for inserting multiple rows for optimizations.
    Next,
}

#[cfg(any(test, injected_yields))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum_macros::EnumCount)]
#[repr(u8)]
pub enum CommitYieldPoint {
    CommitValidation,
    WaitForDependencies,
    /// Fires once on the first entry into `step_build_log_record` (cursor=0,
    /// schema_process=true), before any chunk processing. Pairs with
    /// `LogRecordPrepared` to bracket the BuildLogRecord chunked yields.
    BuildLogRecordStart,
    LogRecordPrepared,
    /// Fires after commit dependencies are released and the commit lock is
    /// dropped, but before publishing the cached global header / committed
    /// timestamp watermark.
    BeforeGlobalHeaderUpdate,
    BeforeFinishCommittedTx,
    /// Boundary right after `remove_tx` runs but before the connection cache
    /// is cleared by the caller at vdbe/mod.rs. Used for failure injection
    /// to reproduce divergence between `mv_store.txs` and `connection.mv_tx_id`.
    AfterRemoveTx,
    /// Fires after this transaction's logical-log record is marked written (offset
    /// advanced, `log_appended` set), including the last record of a group
    /// batch, and before the covering fsync.
    LogRecordMarkedWritten,
    /// Fires after `log_tx` is issued for another transaction's record and
    /// before the offset is advanced. Dropping the waiter here must not
    /// roll back a write the leader still owns.
    LogicalLogWriteIssued,
}

#[cfg(any(test, injected_yields))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum_macros::EnumCount)]
#[repr(u8)]
pub enum ExclusiveTxYieldPoint {
    AfterTimestampCheckBeforeCas,
}

#[cfg(any(test, injected_yields))]
impl YieldPointMarker for ExclusiveTxYieldPoint {
    const POINT_COUNT: u8 = Self::COUNT as u8;

    fn ordinal(self) -> u8 {
        self as u8
    }
}

#[cfg(any(test, injected_yields))]
impl YieldPointMarker for CommitYieldPoint {
    const POINT_COUNT: u8 = Self::COUNT as u8;

    fn ordinal(self) -> u8 {
        self as u8
    }
}

#[cfg(any(test, injected_yields))]
fn commit_yield_key(tx_id: u64) -> u64 {
    // any large number will do
    const COMMIT_SELECTION_TAG: u64 = 0xC011_C011_C011_C011;
    tx_id ^ COMMIT_SELECTION_TAG
}

#[cfg(any(test, injected_yields))]
impl<Clock: LogicalClock, A: ConcurrentAllocator> ProvidesYieldContext
    for CommitStateMachine<Clock, A>
{
    fn yield_context(&self) -> YieldContext {
        YieldContext::new(
            self.connection.yield_injector(),
            self.connection.failure_injector(),
            self.yield_instance_id,
            commit_yield_key(self.tx_id),
        )
    }
}

pub struct CommitStateMachine<Clock: LogicalClock, A: ConcurrentAllocator = TursoAllocator> {
    state: CommitState<Clock, A>,
    is_finalized: bool,
    #[cfg(any(test, injected_yields))]
    yield_instance_id: u64,
    did_commit_schema_change: bool,
    tx_id: TxID,
    /// This transaction's entry in `mvcc_store.txs`, taken once in `new` so the
    /// commit states read the transaction without searching the map. The
    /// `'static` lifetime is not real; see the SAFETY comment in `new`. Keep
    /// this field before `mvcc_store`, and never change it after `new`.
    tx_entry: Option<TxEntry<'static, A>>,
    mvcc_store: Arc<MvStore<Clock, A>>,
    connection: Arc<Connection>,
    /// Database index this commit is for (`MAIN_DB_ID` or an attached-db id).
    /// Threaded through so that `finish_committed_tx` can clear the matching
    /// connection-level mv_tx slot atomically with `remove_tx`.
    db_id: usize,
    commit_coordinator: Arc<CommitCoordinator>,
    header: Arc<RwLock<Option<DatabaseHeader>>>,
    pager: Arc<Pager>,
    /// Bytes from the in-flight logical-log write. Applied to the writer offset
    /// only after `on_log_write_complete` succeeds.
    pending_log_append_bytes: Option<u64>,
    group_batch: Option<GroupBatch>,
    /// This state machine issued at least one `log_tx` (leader or exclusive).
    wrote_logical_log: bool,
    /// The synchronous mode for fsync operations. When set to Off, fsync is skipped.
    sync_mode: SyncMode,
    _phantom: PhantomData<Clock>,
}

impl<Clock: LogicalClock, A: ConcurrentAllocator> Debug for CommitStateMachine<Clock, A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CommitStateMachine")
            .field("state", &self.state)
            .field("is_finalized", &self.is_finalized)
            .finish()
    }
}

impl<Clock: LogicalClock, A: ConcurrentAllocator> Drop for CommitStateMachine<Clock, A> {
    fn drop(&mut self) {
        self.cleanup_unfinished_commit();
        // `new` counted this commit in `n_active_mvcc_commits`. The count
        // stays up while the auto-checkpoint runs: the checkpoint runs on
        // this connection and its pager, which a statement run then would use
        // too, and the COMMIT may still have to commit the transactions of
        // attached databases, which such a statement would join or roll back.
        let previous = self
            .connection
            .n_active_mvcc_commits
            .fetch_sub(1, Ordering::SeqCst);
        turso_assert!(previous > 0, "n_active_mvcc_commits went below 0");
    }
}

struct WriteRowStateMachine {
    state: WriteRowState,
    is_finalized: bool,
    row: Row,
    record: Option<ImmutableRecord>,
    cursor: Arc<RwLock<BTreeCursor>>,
    requires_seek: bool,
}

#[derive(Debug)]
enum DeleteRowState {
    Initial,
    Seek,
    /// After seek returns TryAdvance (key found in interior node, not leaf),
    /// advance the cursor to position it on the interior cell.
    Advance,
    Delete,
}

struct DeleteRowStateMachine {
    state: DeleteRowState,
    is_finalized: bool,
    rowid: RowID,
    cursor: Arc<RwLock<BTreeCursor>>,
}

impl<Clock: LogicalClock, A: ConcurrentAllocator> CommitStateMachine<Clock, A> {
    /// The stage that the next step of the commit belongs to.
    pub(crate) fn stage(&self) -> CommitStage {
        match &self.state {
            CommitState::Initial
            | CommitState::Commit { .. }
            | CommitState::WaitForDependencies { .. }
            | CommitState::BuildLogRecord(_)
            | CommitState::MarkDirtyKeys { .. } => CommitStage::Prepare,
            CommitState::BeginCommitLogicalLog { .. }
            | CommitState::AwaitGroupCommit { .. }
            | CommitState::UpgradeLogicalLogHeader { .. }
            | CommitState::WriteLogicalLog { .. }
            | CommitState::FinishLogicalLogWrite { .. }
            | CommitState::MarkLogRecordWritten { .. }
            | CommitState::SyncLogicalLog { .. }
            | CommitState::SyncGroupPrefix { .. }
            | CommitState::GroupPrefixSynced { .. }
            | CommitState::EndCommitLogicalLog { .. }
            | CommitState::CommitEnd { .. }
            | CommitState::RewriteLiveVersions(_)
            | CommitState::FinalizeCommit { .. } => CommitStage::Write,
            CommitState::PostCommit | CommitState::Checkpoint { .. } => CommitStage::Checkpoint,
        }
    }

    /// Whether the log has the record of the transaction. The transaction is
    /// then committed, also when the commit fails or is dropped afterwards.
    pub(crate) fn log_has_record(&self) -> bool {
        self.tx_entry
            .as_ref()
            .is_some_and(|entry| entry.value().log_appended.load(Ordering::Acquire))
    }

    pub(crate) fn cleanup_mvcc_checkpoint_state(&mut self) {
        if let CommitState::Checkpoint { state_machine } = &mut self.state {
            let _ = state_machine
                .lock()
                .inner_mut()
                .cleanup_after_external_io_error(LimboError::InternalError(
                    "mvcc: cleanup_unfinished_commit".to_string(),
                ))
                .inspect_err(|e| tracing::error!("cleanup_after_external_io_error failed: {e}"));
        }
    }

    /// The state machine is large, so it is written into its box. A returned
    /// `Result<Self>` was copied out of this function, out of the `Result` and
    /// into the box.
    fn new_boxed(
        state: CommitState<Clock, A>,
        tx_id: TxID,
        mvcc_store: Arc<MvStore<Clock, A>>,
        connection: Arc<Connection>,
        db_id: usize,
        commit_coordinator: Arc<CommitCoordinator>,
        header: Arc<RwLock<Option<DatabaseHeader>>>,
    ) -> Result<Box<Self>> {
        let pager = connection.get_pager_from_database_index(&db_id)?;
        let sync_mode = connection.get_sync_mode_for_database(db_id)?;
        // Use the connection's tx-level schema_did_change flag as the
        // single source of truth.  This flag is set by SetCookie(SchemaVersion)
        // which every DDL emits, so it covers all schema-changing operations
        // including ones that don't write to sqlite_schema (e.g. a statement
        // that changes only the dialect's own tables).
        // The flag is about the main database. An attached database compares
        // the schema cookies in EndCommitLogicalLog, so a schema change of the
        // main database does not fail the transactions of the attached one.
        let schema_did_change_from_tx = db_id == crate::MAIN_DB_ID
            && matches!(
                connection.get_tx_state(),
                crate::connection::TransactionState::Write {
                    schema_did_change: true
                }
            );
        // SAFETY: only the lifetime changes. The entry really borrows
        // `mvcc_store.txs`, and the compiler no longer checks that. It stays
        // valid because:
        // - `self.mvcc_store` keeps the store alive, and `tx_entry` is declared
        //   before it, so it is dropped first. The order matters: dropping the
        //   last reference to a node reads `txs` to free it. `txs` is private
        //   and set only when the store is built, so it is never replaced.
        // - The entry holds a reference count on the node, so `value()` stays
        //   readable after the commit removes the transaction from `txs`.
        // - `tx_entry` never changes after this point. `committing_tx` depends
        //   on that, because its references are tied to the step's store
        //   borrow, not to `self`. Dropping or replacing `tx_entry` while such
        //   a reference is alive, or cloning the entry into something that
        //   outlives `self`, is a use-after-free the compiler will not catch.
        let tx_entry = mvcc_store.txs.get(&tx_id).map(|entry| unsafe {
            std::mem::transmute::<TxEntry<'_, A>, TxEntry<'static, A>>(entry)
        });
        connection
            .n_active_mvcc_commits
            .fetch_add(1, Ordering::SeqCst);
        Ok(Box::write(
            Box::new_uninit(),
            Self {
                state,
                is_finalized: false,
                #[cfg(any(test, injected_yields))]
                yield_instance_id: connection.next_yield_instance_id(),
                did_commit_schema_change: schema_did_change_from_tx,
                tx_id,
                tx_entry,
                mvcc_store,
                connection,
                db_id,
                commit_coordinator,
                pager,
                header,
                pending_log_append_bytes: None,
                group_batch: None,
                wrote_logical_log: false,
                sync_mode,
                _phantom: PhantomData,
            },
        ))
    }

    /// The committing transaction, or `None` if it is not (or no longer) in
    /// `txs`. The reference is tied to `mvcc_store`, not `self`, so a step can
    /// assign `self.state` while holding it. That is sound only because
    /// `tx_entry` never changes after `new`.
    fn committing_tx<'m>(
        &self,
        _mvcc_store: &'m Arc<MvStore<Clock, A>>,
    ) -> Option<&'m Transaction<A>> {
        self.tx_entry
            .as_ref()
            .filter(|entry| !entry.is_removed())
            .map(|entry| entry.value())
    }

    fn release_group_claim(&mut self) {
        if let Some(mut batch) = self.group_batch.take() {
            if let Some(advanced) = batch.advanced_through {
                self.commit_coordinator.note_written(advanced);
            }
            let marked_written = batch.advanced_through == Some(batch.writing.ticket);
            let submitted = self.pending_log_append_bytes.is_some();
            let before_log_tx = !submitted
                && matches!(
                    self.state,
                    CommitState::UpgradeLogicalLogHeader { .. }
                        | CommitState::WriteLogicalLog { .. }
                );
            if before_log_tx {
                if let CommitState::UpgradeLogicalLogHeader { log_record, .. }
                | CommitState::WriteLogicalLog { log_record, .. } = &mut self.state
                {
                    std::mem::swap(&mut batch.writing.log_record, log_record);
                }
                self.commit_coordinator
                    .requeue(std::iter::once(batch.writing).chain(batch.rest));
            } else if !marked_written
                && matches!(
                    self.state,
                    CommitState::WriteLogicalLog { .. }
                        | CommitState::FinishLogicalLogWrite { .. }
                        | CommitState::MarkLogRecordWritten { .. }
                )
            {
                self.commit_coordinator.clear_issued();
                let writer_is_another_tx = batch.writing.tx_id != self.tx_id;
                if writer_is_another_tx {
                    if self.commit_coordinator.take_abandoned(batch.writing.tx_id) {
                        if self.mvcc_store.txs.get(&batch.writing.tx_id).is_some() {
                            self.mvcc_store.rollback_tx_inner(
                                batch.writing.tx_id,
                                None,
                                self.db_id,
                            );
                        }
                    } else {
                        self.commit_coordinator.request_retry(batch.writing.ticket);
                    }
                }
                self.commit_coordinator.requeue(batch.rest.into_iter());
            } else {
                self.commit_coordinator.requeue(batch.rest.into_iter());
            }
        }
        if let CommitState::AwaitGroupCommit { ticket, .. } = self.state {
            let _ = self.commit_coordinator.drop_pending(ticket);
        }
    }

    fn cleanup_unfinished_commit(&mut self) {
        if !self.is_finalized {
            self.release_group_claim();
            self.cleanup_mvcc_checkpoint_state();
            if self.pending_log_append_bytes.take().is_some() {
                if let Err(err) = self.mvcc_store.storage.discard_pending_log_write() {
                    tracing::error!("failed to discard pending MVCC logical-log write: {err}");
                }
            }
            if !matches!(self.state, CommitState::Checkpoint { .. }) {
                self.mvcc_store.cleanup_dropped_commit(
                    self.tx_id,
                    self.connection.as_ref(),
                    self.db_id,
                );
            }
        }

        let tx_id = self.tx_id;
        let db_id = self.db_id;
        turso_assert!(
            self.mvcc_store.txs.get(&tx_id).is_none()
                || self.commit_coordinator.is_abandoned(tx_id),
            "MVCC tx should be removed from txs after a successful commit",
            { "tx_id": tx_id }
        );
        turso_assert!(
            !self.mvcc_store.is_exclusive_tx(&tx_id),
            "MVCC tx should not still hold the exclusive slot after a successful commit",
            { "tx_id": tx_id }
        );
        turso_assert!(
            self.connection.get_mv_tx_id_for_db(db_id) != Some(tx_id),
            "Connection should not still reference an MVCC tx after a successful commit",
            { "tx_id": tx_id, "db_id": db_id }
        );
    }

    fn take_next_group_record(&mut self) -> bool {
        let Some(batch) = self.group_batch.as_mut() else {
            return false;
        };
        let Some(next) = batch.rest.pop_front() else {
            return false;
        };
        batch.writing = next;
        true
    }

    fn mark_log_record_written(
        &mut self,
        mvcc_store: &Arc<MvStore<Clock, A>>,
        ticket: Option<u64>,
        owner_tx: TxID,
    ) -> Result<()> {
        let append_bytes = self.pending_log_append_bytes.take().ok_or_else(|| {
            LimboError::InternalError(
                "logical log record completed without pending byte count".to_string(),
            )
        })?;
        mvcc_store
            .storage
            .advance_logical_log_offset_after_success(append_bytes)?;
        if let Some(ticket) = ticket {
            self.commit_coordinator.note_written(ticket);
            if let Some(batch) = self.group_batch.as_mut() {
                batch.advanced_through = Some(ticket);
                if batch.writing.sync_mode == SyncMode::Full {
                    self.commit_coordinator.note_full_sync_written(ticket);
                }
            }
        }
        if owner_tx == self.tx_id {
            if let Some(tx) = self.committing_tx(mvcc_store) {
                tx.log_appended.store(true, Ordering::Release);
            }
        } else if let Some(tx) = mvcc_store.txs.get(&owner_tx) {
            tx.value().log_appended.store(true, Ordering::Release);
        }
        self.commit_coordinator.clear_issued();
        if owner_tx != self.tx_id && self.commit_coordinator.take_abandoned(owner_tx) {
            self.finish_abandoned_group_waiter(mvcc_store, owner_tx)?;
        }
        self.wrote_logical_log = true;
        Ok(())
    }

    fn finish_abandoned_group_waiter(
        &self,
        mvcc_store: &Arc<MvStore<Clock, A>>,
        owner_tx: TxID,
    ) -> Result<()> {
        let Some(tx) = mvcc_store.txs.get(&owner_tx) else {
            return Ok(());
        };
        let end_ts = match tx.value().state.load() {
            TransactionState::Preparing(end_ts) | TransactionState::Committed(end_ts) => end_ts,
            other => {
                return Err(LimboError::InternalError(format!(
                    "abandoned group waiter {owner_tx} in {other:?}"
                )));
            }
        };
        tx.value().state.store(TransactionState::Committed(end_ts));
        drop(tx);
        mvcc_store.rewrite_live_versions_for_committed_tx(owner_tx, end_ts);
        if let Some(tx) = mvcc_store.txs.get(&owner_tx) {
            // Release transactions that read this waiter speculatively while
            // it was Preparing, as `FinalizeCommit` and
            // `cleanup_dropped_commit` do. Without this, `remove_tx` drops a
            // non-empty `commit_dep_set` and its dependents wait forever.
            mvcc_store.notify_committed_dependents(tx.value());
            mvcc_store.unlock_commit_lock_if_held(tx.value());
            mvcc_store.publish_committed_tx(tx.value(), end_ts);
        }
        crate::without_allocation_faults!(mvcc_store.remove_tx(owner_tx));
        Ok(())
    }

    fn log_sync_required(&self) -> bool {
        self.sync_mode == SyncMode::Full || self.commit_coordinator.needs_full_sync()
    }

    fn take_writing_log_record(&mut self, end_ts: u64, alloc: DynAllocator) -> LogRecord {
        let batch = self
            .group_batch
            .as_mut()
            .expect("group batch holds the record being written");
        std::mem::replace(
            &mut batch.writing.log_record,
            LogRecord::empty(end_ts, alloc),
        )
    }

    fn advance_group_or_sync(&mut self, end_ts: u64, alloc: DynAllocator) -> CommitState<Clock, A> {
        if self.take_next_group_record() {
            let log_record = self.take_writing_log_record(end_ts, alloc);
            CommitState::UpgradeLogicalLogHeader { end_ts, log_record }
        } else {
            CommitState::SyncLogicalLog { end_ts }
        }
    }

    fn rebuild_log_record(
        &mut self,
        mvcc_store: &Arc<MvStore<Clock, A>>,
        end_ts: u64,
    ) -> Result<()> {
        let tx = mvcc_store
            .txs
            .get(&self.tx_id)
            .ok_or_else(|| LimboError::NoSuchTransactionID(self.tx_id.to_string()))?;
        let tx = tx.value();
        let pending_header = if tx.header_dirty.load(Ordering::Acquire) {
            Some(*tx.header.read())
        } else {
            None
        };
        self.state = CommitState::BuildLogRecord(BuildLogRecordCtx {
            end_ts,
            log_record: LogRecord::new(end_ts, mvcc_store.logical_log_allocator())?,
            cursor: 0,
            schema_process: true,
            pending_header,
            schema_entries: None,
        });
        Ok(())
    }

    fn step_await_group_commit(
        &mut self,
        mvcc_store: &Arc<MvStore<Clock, A>>,
        end_ts: u64,
        ticket: u64,
    ) -> Result<TransitionResult<()>> {
        if self.commit_coordinator.durable_through() >= ticket {
            self.state = CommitState::EndCommitLogicalLog { end_ts };
            return Ok(TransitionResult::Continue);
        }
        if self.commit_coordinator.take_retry(ticket) {
            self.rebuild_log_record(mvcc_store, end_ts)?;
            return Ok(TransitionResult::Continue);
        }
        if !self.commit_coordinator.pager_commit_lock.write() {
            return Ok(TransitionResult::Io(IOCompletions(
                self.commit_coordinator.park(ticket),
            )));
        }
        if self.commit_coordinator.take_retry(ticket) {
            self.commit_coordinator.unlock_pager_commit_lock();
            self.rebuild_log_record(mvcc_store, end_ts)?;
            return Ok(TransitionResult::Continue);
        }
        let tx = match mvcc_store.txs.get(&self.tx_id) {
            Some(tx) => tx,
            None => {
                self.commit_coordinator.unlock_pager_commit_lock();
                return Err(LimboError::NoSuchTransactionID(self.tx_id.to_string()));
            }
        };
        match self.commit_coordinator.take_work() {
            GroupWork::Lead { writing, rest } => {
                tx.value()
                    .pager_commit_lock_held
                    .store(true, Ordering::Release);
                self.group_batch = Some(GroupBatch::from_lead(writing, rest));
                let log_record =
                    self.take_writing_log_record(end_ts, mvcc_store.logical_log_allocator());
                self.state = CommitState::UpgradeLogicalLogHeader { end_ts, log_record };
                Ok(TransitionResult::Continue)
            }
            GroupWork::SyncPrefix => {
                tx.value()
                    .pager_commit_lock_held
                    .store(true, Ordering::Release);
                self.state = CommitState::SyncGroupPrefix { end_ts, ticket };
                Ok(TransitionResult::Continue)
            }
            GroupWork::None => {
                self.commit_coordinator.unlock_pager_commit_lock();
                Ok(TransitionResult::Io(IOCompletions(
                    self.commit_coordinator.park(ticket),
                )))
            }
        }
    }

    /// Validates commit-time write-write conflicts for one table row key.
    ///
    /// Returns [LimboError::WriteWriteConflict] when another transaction committed or is
    /// preparing a conflicting version according to first-committer-wins.
    fn check_rowid_for_conflicts(
        &self,
        rowid: &RowID,
        end_ts: u64,
        tx: &Transaction<A>,
        mvcc_store: &Arc<MvStore<Clock, A>>,
    ) -> Result<()> {
        let row_versions = mvcc_store.rows.get(rowid);
        if row_versions.is_none() {
            return Ok(());
        }

        let row_versions = row_versions.unwrap();
        let row_versions = row_versions.value();
        let row_versions = row_versions.read();

        self.check_version_conflicts(end_ts, tx, mvcc_store, &row_versions)?;
        Ok(())
    }

    /// Validates commit-time write-write conflicts for one index key.
    ///
    /// Returns [LimboError::WriteWriteConflict] when another transaction committed or is
    /// preparing a conflicting index version according to first-committer-wins.
    fn check_index_for_conflicts(
        &self,
        rowid: &RowID,
        end_ts: u64,
        tx: &Transaction<A>,
        mvcc_store: &Arc<MvStore<Clock, A>>,
    ) -> Result<()> {
        let RowKey::Record(record) = &rowid.row_id else {
            panic!("invalid index row_id type, should be Record")
        };
        if !record.metadata.is_unique {
            // Skip indexes which are not unique or not primary key
            return Ok(());
        }
        // A key without an appended rowid (an index method's backing B-tree)
        // is unique over the whole key; keys with a rowid are unique over
        // everything before it.
        let num_indexed_cols = if record.metadata.has_rowid {
            record.metadata.num_cols.saturating_sub(1) // exclude rowid column
        } else {
            record.metadata.num_cols
        };
        // In SQLite, NULLs don't violate UNIQUE constraints - skip conflict check for keys containing NULL
        if record.contains_null(num_indexed_cols)? {
            return Ok(());
        }

        // Create a prefix key over the indexed columns for range lookup.
        // Due to SortableIndexKey's Ord using min(num_cols), this key compares Equal
        // to all entries with the same indexed columns (regardless of rowid).
        let prefix_key = {
            let mut index_info = record.metadata.as_ref().clone();
            index_info.num_cols = num_indexed_cols;
            SortableIndexKey {
                key: record.key.clone(),
                metadata: Arc::new(index_info),
            }
        };

        let table_id = rowid.table_id;
        let index_rows = mvcc_store
            .index_rows
            .get(&table_id)
            .unwrap_or_else(|| panic!("expected index {table_id:?}"));
        let index_rows = index_rows.value();

        // Use range to efficiently find all entries that match the prefix.
        // Since entries are ordered by Ord, all entries with the same indexed columns
        // are contiguous. We start from the prefix_key and stop when prefix no longer matches.
        for entry in index_rows.range::<SortableIndexKey, _>(&prefix_key..) {
            let other_key = entry.key();
            // Check if prefix still matches - if not, we've passed all matching entries
            if !record.matches_prefix(other_key, num_indexed_cols)? {
                break;
            }
            let row_versions = entry.value();
            let row_versions = row_versions.read();
            self.check_version_conflicts(end_ts, tx, mvcc_store, &row_versions)?;
        }

        Ok(())
    }

    /// Validates a single version chain against the current transaction's commit timestamp.
    ///
    /// This enforces snapshot-isolation conflict checks for both:
    /// 1. versions ended by concurrent commits (`end > tx.begin_ts`), and
    /// 2. live versions owned by concurrent transactions (state/ts tie-breaking).
    fn check_version_conflicts(
        &self,
        end_ts: u64,
        tx: &Transaction<A>,
        mvcc_store: &Arc<MvStore<Clock, A>>,
        row_versions: &[RowVersion],
    ) -> Result<()> {
        // Check for conflicts - iterate in reverse for faster early termination
        for version in row_versions.iter().rev() {
            match version.end() {
                Some(TxTimestampOrID::Timestamp(version_end_ts)) => {
                    // A row that we are trying to commit was deleted/updated by another
                    // committed transaction after our begin timestamp. Even if that
                    // version is now "ended", this is still a write-write conflict.
                    // If the deletion predates our snapshot, the version is not live.
                    turso_assert!(
                        version_end_ts != tx.begin_ts,
                        "committed end_ts and begin_ts cannot be equal: txn timestamps are strictly monotonic"
                    );
                    if version_end_ts > tx.begin_ts {
                        return Err(LimboError::WriteWriteConflict);
                    }
                    continue;
                }
                Some(TxTimestampOrID::TxID(end_tx_id)) => {
                    if end_tx_id == self.tx_id {
                        // We deleted this version ourselves, so it cannot conflict with our commit.
                        continue;
                    }
                    // The deleting transaction may not have replaced its TxID with
                    // its end timestamp yet. Resolve it the same way as `is_end_visible`.
                    match lookup_tx_state(
                        &mvcc_store.txs,
                        &mvcc_store.finalized_tx_states,
                        end_tx_id,
                    ) {
                        Some(TransactionState::Committed(committed_end_ts)) => {
                            turso_assert!(
                                committed_end_ts != tx.begin_ts,
                                "committed end_ts and begin_ts cannot be equal: txn timestamps are strictly monotonic"
                            );
                            if committed_end_ts > tx.begin_ts {
                                return Err(LimboError::WriteWriteConflict);
                            }
                            continue;
                        }
                        // Hekaton speculative ignore: the deletion is in our snapshot
                        // if the deleting transaction commits, so we commit only if it does.
                        Some(TransactionState::Preparing(other_end_ts))
                            if other_end_ts < tx.begin_ts =>
                        {
                            register_commit_dependency(&mvcc_store.txs, tx, end_tx_id);
                            continue;
                        }
                        Some(TransactionState::Preparing(other_end_ts)) => {
                            // The deletion is not in our snapshot. A B-tree tombstone
                            // (begin: None) acts as a write lock on a B-tree-resident row,
                            // same as Hekaton's End field: lower end_ts wins. Other
                            // versions fall through to check begin for conflicts.
                            if version.begin().is_none() && other_end_ts < end_ts {
                                return Err(LimboError::WriteWriteConflict);
                            }
                        }
                        _ => {
                            // Deleting tx is Active, Aborted, or gone.
                            // The deletion may not stick, so this version may still be live.
                            // Fall through to check begin for conflicts.
                        }
                    }
                }
                None => {
                    // No end — version is live. Fall through to check begin.
                }
            }

            match version.begin() {
                Some(TxTimestampOrID::TxID(other_tx_id)) => {
                    // Skip our own version
                    if other_tx_id == self.tx_id {
                        continue;
                    }
                    // Another transaction's uncommitted version - check their state
                    match lookup_tx_state(
                        &mvcc_store.txs,
                        &mvcc_store.finalized_tx_states,
                        other_tx_id,
                    ) {
                        // Other tx already committed = conflict
                        Some(TransactionState::Committed(_)) => {
                            return Err(LimboError::WriteWriteConflict);
                        }
                        // Both preparing - compare end_ts (lower wins)
                        Some(TransactionState::Preparing(other_end_ts)) => {
                            if other_end_ts < end_ts {
                                // Other tx has lower end_ts, they win
                                return Err(LimboError::WriteWriteConflict);
                            }
                            // We have lower end_ts, we win - they'll abort when they validate
                        }
                        // Other tx still active - we're already Preparing so we're ahead
                        // They'll see us in Preparing/Committed when they try to commit
                        Some(TransactionState::Active) => {}
                        // Other tx aborted - no conflict
                        Some(TransactionState::Aborted) | Some(TransactionState::Terminated) => {}
                        None => {
                            // TODO: an aborted txn should not affect another one.. properly handle
                            // this case, but for now be conservative and treat as conflict to avoid
                            // potential correctness issues
                            tracing::debug!(
                                "check_version_conflicts: missing tx {} for row version {:?}; conservatively treating as conflict",
                                other_tx_id,
                                version
                            );
                            return Err(LimboError::WriteWriteConflict);
                        }
                    }
                }
                Some(TxTimestampOrID::Timestamp(begin_ts)) => {
                    // A live committed version with this rowid exists.
                    // begin_ts >= tx.begin_ts: a concurrent transaction committed a row
                    //   with this rowid after our snapshot — invisible to NotExists.
                    // begin_ts < tx.begin_ts: the row predates our snapshot. NotExists
                    //   should have seen it at INSERT time, so this is a defensive guard.
                    let _ = begin_ts;
                    return Err(LimboError::WriteWriteConflict);
                }
                None => {
                    // B-tree tombstone: no begin to check.
                }
            }
        }
        Ok(())
    }

    /// Run one chunked step of `BuildLogRecord`. Processes up to
    /// `MVCC_COMMIT_BATCH_SIZE` rowids per call, then yields. Schema rows
    /// (table_id == SQLITE_SCHEMA_MVCC_TABLE_ID) are emitted before data rows
    /// in two passes so that log replay sees CREATE TABLE before INSERTs.
    fn step_build_log_record(
        &mut self,
        mvcc_store: &Arc<MvStore<Clock, A>>,
    ) -> Result<TransitionResult<()>> {
        // First entry into BuildLogRecord (no chunk processed yet): a yield-
        // point to bracket the chunked yields so tests can count them exactly.
        // Must run before the `&mut self.state` re-bind below — the macro
        // calls `self.yield_context()` which needs `&self`.
        let is_first_entry = matches!(
            self.state,
            CommitState::BuildLogRecord(BuildLogRecordCtx {
                cursor: 0,
                schema_process: true,
                ..
            })
        );
        if is_first_entry {
            inject_transition_yield!(self, CommitYieldPoint::BuildLogRecordStart);
        }

        let tx_id = self.tx_id;
        let tx = self.committing_tx(mvcc_store).ok_or_else(|| {
            LimboError::NoSuchTransactionID(format!(
                "tx id {tx_id} not found in step_build_logical_record"
            ))
        })?;
        let write_set_len = tx.write_set.lock().entries.len();
        #[cfg(feature = "conn_raw_api")]
        let connection = Arc::clone(&self.connection);
        let CommitState::BuildLogRecord(ctx) = &mut self.state else {
            unreachable!("step_build_log_record requires BuildLogRecord state")
        };
        let end_ts = ctx.end_ts;

        // A sqlite_schema row that is inserted and deleted inside one
        // transaction does not always mean the underlying table or index was
        // inserted and deleted. ALTER TABLE can rewrite sqlite_schema several
        // times for an existing root page. We only treat a root page as
        // transaction-local when it has no schema row before the transaction and
        // no schema row after it.

        let is_our_begin = |row_version: &RowVersion| {
            matches!(
                row_version.begin(),
                Some(TxTimestampOrID::TxID(vid)) if vid == tx_id
            )
        };
        let is_our_end = |row_version: &RowVersion| {
            matches!(
                row_version.end(),
                Some(TxTimestampOrID::TxID(vid)) if vid == tx_id
            )
        };

        let mut btree_ids_created_and_dropped_in_tx: HashSet<MVTableId> = HashSet::default();
        let mut btree_ids_removed_from_schema_by_tx: HashSet<MVTableId> = HashSet::default();
        {
            let write_set = tx.write_set.lock();
            // Each step of BuildLogRecord processes MVCC_COMMIT_BATCH_SIZE
            // entries, and each step needs the sqlite_schema entries. A scan
            // of the whole write set in each step made a large commit
            // quadratic, so only the first step scans it.
            let schema_entries = ctx.schema_entries.get_or_insert_with(|| {
                write_set
                    .entries
                    .iter()
                    .enumerate()
                    .filter(|(_, (id, _))| id.table_id == SQLITE_SCHEMA_MVCC_TABLE_ID)
                    .map(|(index, _)| index)
                    .collect()
            });

            // Decoding sqlite_schema records is only needed for DDL frames.
            // Normal DML frames do not touch sqlite_schema, so avoid parsing
            // schema records while committing the common path.
            if !schema_entries.is_empty() {
                let mut schema_roots_created_and_deleted_in_tx: HashSet<i64> = HashSet::default();
                let mut schema_roots_deleted_by_tx: HashSet<i64> = HashSet::default();
                let mut schema_roots_present_before_tx: HashSet<i64> = HashSet::default();
                let mut schema_roots_present_after_tx: HashSet<i64> = HashSet::default();

                for &index in schema_entries.iter() {
                    // Only sqlite_schema entries can yield a btree identity.
                    let (id, row_versions) = &write_set.entries[index];
                    for row_version in row_versions.read().iter() {
                        let Some(identity) =
                            sqlite_schema_btree_identity(id.table_id, row_version)?
                        else {
                            continue;
                        };
                        let our_begin = is_our_begin(row_version);
                        let our_end = is_our_end(row_version);
                        if !our_begin {
                            schema_roots_present_before_tx.insert(identity.root_page);
                        }
                        if our_end {
                            schema_roots_deleted_by_tx.insert(identity.root_page);
                        }
                        if !our_end {
                            schema_roots_present_after_tx.insert(identity.root_page);
                        }
                        if our_begin && our_end && !row_version.btree_resident {
                            schema_roots_created_and_deleted_in_tx.insert(identity.root_page);
                        }
                    }
                }

                for root_page in schema_roots_deleted_by_tx {
                    if !schema_roots_present_after_tx.contains(&root_page) {
                        btree_ids_removed_from_schema_by_tx
                            .insert(mvcc_store.get_table_id_from_root_page(root_page));
                    }
                }

                for root_page in schema_roots_created_and_deleted_in_tx {
                    if !schema_roots_present_before_tx.contains(&root_page)
                        && !schema_roots_present_after_tx.contains(&root_page)
                    {
                        btree_ids_created_and_dropped_in_tx
                            .insert(mvcc_store.get_table_id_from_root_page(root_page));
                    }
                }
            }
        }

        // Remap a table_id to its canonical form for the log. After checkpoint,
        // a table's in-memory table_id (e.g. -53) may differ from -(root_page)
        // (e.g. -58). On recovery, bootstrap reconstructs the map using
        // -(root_page), so log records must use that canonical form to be found.
        let canonical_log_id = |id: &RowID| -> RowID {
            let mut log_id = id.clone();
            if log_id.table_id == SQLITE_SCHEMA_MVCC_TABLE_ID {
                return log_id;
            }
            if let Some(entry) = mvcc_store.table_id_to_rootpage.get(&log_id.table_id) {
                if let Some(root_page) = entry.value().root_page {
                    log_id.table_id = MVTableId::from(-(root_page as i64));
                }
            }
            log_id
        };

        // The closure clears and reuses this buffer for each write-set entry, so that a
        // large transaction does not allocate one vector for each entry.
        let mut entry_versions: Vec<RowVersion> = Vec::new();
        let mut collect_versions = |id: &RowID,
                                    row_versions: &RowVersions<A>,
                                    log_record: &mut LogRecord|
         -> Result<()> {
            // `log_record.row_versions` is the logical transaction log. Recovery
            // replays it in this order. `insert_version_raw` is for the versions
            // of one MVCC entry: one table row, one sqlite_schema row, or one
            // index entry. Its timestamp sort is correct for that one entry, but
            // it is not a rule for ordering the whole transaction.
            //
            // Example: the db file already has table t, index idx, and
            // t(rowid=1). One transaction runs `DELETE FROM t`, then
            // `ALTER TABLE t ADD COLUMN x`. ALTER TABLE records a DELETE for the
            // old sqlite_schema row for t and an UPSERT for the replacement row.
            // DELETE FROM t records a DELETE for t(rowid=1) and a DELETE_INDEX
            // for the idx entry that pointed at that row. The schema DELETE,
            // table-row DELETE, and DELETE_INDEX are all for entries already in
            // the db file, so their `begin` is None. Sorting the whole
            // transaction with `insert_version_raw` can put those three deletes
            // before the schema UPSERT:
            // `[DELETE schema(t), DELETE t(rowid=1), DELETE_INDEX idx(rowid=1),
            //   UPSERT schema(t)]`.
            //
            // Index log ops contain serialized index keys, not CREATE INDEX SQL.
            // Recovery now decodes every index op using schema snapshots for the
            // whole transaction frame, so it does not install a half-updated
            // schema while the frame is still being replayed. The writer still
            // must not scramble a sqlite_schema DELETE+UPSERT pair with unrelated
            // table/index entries; keeping each write-set entry together gives
            // recovery a frame whose final schema can be understood.
            //
            // The filtering below has four separate jobs:
            //
            // 1. Omit all entries for a table/index root page that had no
            //    sqlite_schema row before this transaction and has no
            //    sqlite_schema row after it. Example: CREATE INDEX followed by
            //    DROP INDEX in one transaction.
            // 2. Omit inserts and updates for a table/index root page that is
            //    removed from sqlite_schema by this transaction. Example:
            //    UPDATE writes a new entry into idx_old, then DROP INDEX
            //    idx_old runs before COMMIT. The old index-entry deletes still
            //    matter, but new entries for idx_old cannot survive the frame.
            // 3. Omit one version that was created and deleted by this
            //    transaction before it reached the database file. Such a version
            //    does not change durable state, and recovery may not have enough
            //    schema information to decode a delete for it.
            // 4. If this entry has a delete for the row that already existed in
            //    the database file, do not also log a same-transaction
            //    create/delete replacement for the same write-set entry. Example:
            //    ALTER TABLE rewrites an index sqlite_schema row, then DROP INDEX
            //    deletes that replacement in the same transaction. The durable
            //    change is one delete of the original sqlite_schema row.
            //
            // What the code below does after that filtering:
            // - look only at this one write-set entry (`row_versions`);
            // - copy the versions written or ended by the committing transaction;
            // - if this same entry appears twice with the same
            //   `begin=Timestamp(...)`, keep the later one, because recovery should
            //   not replay an intermediate value for the same table row,
            //   sqlite_schema row, or index entry;
            // - append those versions to `log_record.row_versions` without sorting
            //   them against versions from other write-set entries.

            entry_versions.clear();
            let row_versions = row_versions.read();

            // A tombstone over a row that was already in the B-tree before this
            // tx (begin=None, end=tx_id, btree_resident=true) is the canonical
            // log record for deleting that durable row. If the same entry also
            // contains a version this tx both began and ended over a B-tree row
            // (e.g. DELETE; INSERT; DELETE on a btree-resident rowid), the
            // tombstone already covers the durable delete and the begun+ended
            // version must be suppressed to avoid logging the same delete twice.
            let has_tombstone_for_btree_row = row_versions.iter().any(|row_version| {
                !is_our_begin(row_version) && is_our_end(row_version) && row_version.btree_resident
            });

            // Helper that returns Some(row_version) if our tx contributed to it and if we must therefore log it.
            let our_committed_image = |row_version: &RowVersion| -> Option<RowVersion> {
                let our_begin = is_our_begin(row_version);
                let our_end = is_our_end(row_version);
                if !our_begin && !our_end {
                    // row_version belongs to another tx
                    return None;
                }
                if btree_ids_created_and_dropped_in_tx.contains(&id.table_id) {
                    // This table or index has no sqlite_schema row before the
                    // transaction and no sqlite_schema row after it. It was created
                    // and dropped inside this commit, so its table/index entries do
                    // not change durable state.
                    return None;
                }
                if btree_ids_removed_from_schema_by_tx.contains(&id.table_id)
                    && our_begin
                    && !our_end
                {
                    // This transaction created or rewrote an entry for a table or
                    // index that is gone from sqlite_schema by COMMIT. Example:
                    // UPDATE writes a new entry into idx_old, then DROP INDEX
                    // idx_old runs before COMMIT. Keep deletes for entries that
                    // existed before the transaction, but do not log new entries
                    // that cannot exist after the transaction.
                    return None;
                }
                if our_begin && our_end {
                    // A begun+ended version is purely in-memory unless it
                    // shadows a B-tree row (insert_btree_resident_to_table_or_index
                    // then delete). For btree_resident=true we still need to log
                    // the delete of the durable row, UNLESS a sibling tombstone
                    // in this same entry already covers it.
                    if !row_version.btree_resident || has_tombstone_for_btree_row {
                        return None;
                    }
                }

                let mut committed = row_version.clone();
                if our_begin {
                    // New version is valid STARTING FROM the committing
                    // transaction's end timestamp. See Hekaton page 299.
                    committed.set_begin(Some(TxTimestampOrID::Timestamp(end_ts)));

                    if !our_end {
                        // A version row_version we inserted may have row_version.end() == tx_b.tx_id,
                        // where tx_b is a concurrent tx. This is because when a tx transitions to
                        // Preparing, its row_version becomes *speculatively updatable*, and a tx tx_b
                        // is allowed to change row_version.end() from None to tx_b.tx_id to delete it
                        // (see the Hekaton paper, §3.1, heading "check updatability").
                        //
                        // That deletion is tx_b's contribution, and tx_b will log it on its own commit.
                        // Our log record must capture our own contribution, but if the `end` field is
                        // set, it will be serialized as a OP_DELETE_* in the logical log, so we unset
                        // it so that it will be serialized as an OP_UPSERT_*. tx_b will take care of
                        // logging the deletion.
                        committed.set_end(None);
                    }
                }
                if our_end {
                    // Old version is valid UNTIL the committing
                    // transaction's end timestamp. See Hekaton page 299.
                    committed.set_end(Some(TxTimestampOrID::Timestamp(end_ts)));
                }
                Some(committed)
            };

            for row_version in row_versions.iter() {
                let Some(committed_version) = our_committed_image(row_version) else {
                    continue;
                };
                let is_btree_resident_delete_marker =
                    |version: &RowVersion| version.btree_resident && version.end().is_some();
                let replaces_last = entry_versions.last().is_some_and(|last| {
                    !is_btree_resident_delete_marker(last)
                        && matches!(
                            (&last.begin(), &committed_version.begin()),
                            (
                                Some(TxTimestampOrID::Timestamp(existing)),
                                Some(TxTimestampOrID::Timestamp(new))
                            ) if existing == new
                        )
                });
                if replaces_last {
                    *entry_versions
                        .last_mut()
                        .expect("last version checked above") = committed_version;
                    continue;
                }
                #[cfg(debug_assertions)]
                {
                    let same_row_and_begin = |existing: &RowVersion| {
                        !is_btree_resident_delete_marker(existing)
                            && !is_btree_resident_delete_marker(&committed_version)
                            && matches!(
                                (&existing.begin(), &committed_version.begin()),
                                (
                                    Some(TxTimestampOrID::Timestamp(existing)),
                                    Some(TxTimestampOrID::Timestamp(new))
                                ) if existing == new
                            )
                    };
                    turso_assert!(
                        !entry_versions.iter().any(same_row_and_begin),
                        "one write-set entry produced non-adjacent log versions with the same row id and commit timestamp"
                    );
                }
                entry_versions.push(committed_version);
            }
            let log_id = canonical_log_id(id);
            for committed_version in &entry_versions {
                #[cfg(feature = "conn_raw_api")]
                let portable_extension = portable_delete_op_extension_for_row_version(
                    &connection,
                    mvcc_store,
                    &log_id,
                    committed_version,
                )?;
                #[cfg(not(feature = "conn_raw_api"))]
                let portable_extension: Option<Vec<u8>> = None;
                mvcc_store.storage.serialize_row_version(
                    log_record,
                    &log_id,
                    committed_version,
                    portable_extension.as_deref(),
                )?;
            }
            Ok(())
        };

        // Process schema rows (sqlite_schema) before data/index rows so that
        // replay sees table_id_to_rootpage updates before row ops reference
        // those ids. `tx.write_set` preserves first-touch order, so mixed DDL
        // and DML in one transaction cannot rely on write-set order alone.
        let mut iterations = 0;

        let write_set = tx.write_set.lock();
        while ctx.cursor < write_set_len && iterations < MVCC_COMMIT_BATCH_SIZE {
            let (id, row_versions) = &write_set.entries[ctx.cursor];
            let is_schema = id.table_id == SQLITE_SCHEMA_MVCC_TABLE_ID;
            // schema_process=true: schema rows only, false: data rows only.
            let process = if ctx.schema_process {
                is_schema
            } else {
                !is_schema
            };
            if process {
                collect_versions(id, row_versions, &mut ctx.log_record)?;
            }
            ctx.cursor += 1;
            iterations += 1;
        }
        if ctx.cursor < write_set_len {
            // More work remains in the current pass: yield and resume.
            return Ok(TransitionResult::Io(IOCompletions(Completion::new_yield())));
        }

        if ctx.schema_process {
            // Schema pass done; start the data pass from the top.
            ctx.schema_process = false;
            ctx.cursor = 0;
            return Ok(TransitionResult::Continue);
        }

        if let Some(header) = ctx.pending_header.take() {
            mvcc_store
                .storage
                .serialize_database_header(&mut ctx.log_record, &header)?;
        }

        // Move the assembled log record out and transition to
        // BeginCommitLogicalLog (or directly to CommitEnd if there is nothing
        // to log).
        let mut log_record = std::mem::replace(
            &mut ctx.log_record,
            LogRecord::empty(end_ts, mvcc_store.logical_log_allocator()),
        );
        self.populate_portable_changes(mvcc_store, &mut log_record)?;
        tracing::trace!("prepared_log_record(tx_id={})", self.tx_id);

        self.state = CommitState::MarkDirtyKeys {
            end_ts,
            cursor: 0,
            log_record: Some(log_record),
        };
        inject_transition_yield!(self, CommitYieldPoint::LogRecordPrepared);
        Ok(TransitionResult::Continue)
    }

    fn step_mark_dirty_keys(
        &mut self,
        mvcc_store: &Arc<MvStore<Clock, A>>,
    ) -> Result<TransitionResult<()>> {
        let tx = mvcc_store
            .txs
            .get(&self.tx_id)
            .ok_or_else(|| LimboError::NoSuchTransactionID(self.tx_id.to_string()))?;
        let CommitState::MarkDirtyKeys {
            end_ts,
            cursor,
            log_record,
        } = &mut self.state
        else {
            unreachable!("step_mark_dirty_keys requires MarkDirtyKeys state")
        };
        // Only the passive checkpoint reads the dirty keys. A blocking checkpoint reads
        // every key of the MvStore, so recording them would only cost time.
        if mvcc_store.uses_passive_checkpoint() {
            let (next, total) = mvcc_store.mark_tx_write_set_dirty(
                tx.value(),
                *end_ts,
                *cursor,
                MVCC_COMMIT_BATCH_SIZE,
            )?;
            if next < total {
                *cursor = next;
                return Ok(TransitionResult::Io(IOCompletions(Completion::new_yield())));
            }
        }
        let end_ts = *end_ts;
        let log_record = log_record
            .take()
            .expect("MarkDirtyKeys owns the log record until it hands it on");
        if log_record.is_empty() {
            // Nothing to log. We still need to release the commit lock here
            // if this is an exclusive tx, mirroring the pre-chunk path
            // through WaitForDependencies.
            if mvcc_store.is_exclusive_tx(&self.tx_id) {
                mvcc_store.unlock_commit_lock_if_held(tx.value());
            }
            self.state = CommitState::CommitEnd { end_ts };
        } else {
            self.state = CommitState::BeginCommitLogicalLog { end_ts, log_record };
        }
        Ok(TransitionResult::Continue)
    }

    fn populate_portable_changes(
        &self,
        mvcc_store: &Arc<MvStore<Clock, A>>,
        log_record: &mut LogRecord,
    ) -> Result<()> {
        #[cfg(not(feature = "conn_raw_api"))]
        {
            let _ = mvcc_store;
            let _ = log_record;
            Ok(())
        }

        #[cfg(feature = "conn_raw_api")]
        {
            if !self.connection.portable_logical_changes_enabled() {
                return Ok(());
            }
            log_record.portable_changes_enabled = true;

            let mut builder = PortableLogicalBuilder::new();
            let mut metadata: Vec<_> = self
                .connection
                .mvcc_log_meta_snapshot()
                .into_iter()
                .collect();
            metadata.sort_by(|a, b| a.0.cmp(&b.0));
            for (key, value) in &metadata {
                builder.add_metadata(key, value)?;
            }

            // The recovery payload is the single durable operation stream.
            // The portable extension only adds the metadata required to interpret
            // recovery table ids outside this database instance.
            let mut table_refs_by_id = HashMap::default();
            let recovery_payload = &log_record.buf[LOG_RECORD_PREFIX_SIZE..];
            let parsed_ops = parse_ops_from_plaintext(
                recovery_payload,
                recovery_payload.len(),
                log_record.op_count,
                log_record.tx_timestamp,
            )?;

            let mut schema_upserts = HashMap::default();
            let mut schema_deletes = HashMap::default();
            let mut schema_rowids = Vec::new();
            let mut data_table_ids = HashSet::default();
            let mut has_portable_schema_changes = false;
            for op in &parsed_ops {
                match op {
                    ParsedOp::UpsertTable {
                        table_id,
                        rowid,
                        record_bytes,
                        ..
                    } if *table_id == SQLITE_SCHEMA_MVCC_TABLE_ID => {
                        let rowid = rowid.row_id.to_int_or_panic();
                        let row = SqliteSchemaRow::from_record_bytes(record_bytes)?;
                        has_portable_schema_changes |= is_portable_schema_row(&row);
                        schema_rowids.push(rowid);
                        schema_upserts.insert(rowid, row);
                    }
                    ParsedOp::DeleteTable {
                        rowid,
                        record_bytes,
                        ..
                    } if rowid.table_id == SQLITE_SCHEMA_MVCC_TABLE_ID => {
                        if record_bytes.is_empty() {
                            return Err(LimboError::Corrupt(
                                "sqlite_schema DELETE_TABLE missing old record".to_string(),
                            ));
                        }
                        let schema_rowid = rowid.row_id.to_int_or_panic();
                        let row = SqliteSchemaRow::from_record_bytes(record_bytes)?;
                        has_portable_schema_changes |= is_portable_schema_row(&row);
                        schema_rowids.push(schema_rowid);
                        schema_deletes.insert(schema_rowid, row);
                    }
                    ParsedOp::UpsertTable { table_id, .. } => {
                        data_table_ids.insert(*table_id);
                    }
                    ParsedOp::DeleteTable { rowid, .. } => {
                        if rowid.table_id != SQLITE_SCHEMA_MVCC_TABLE_ID {
                            data_table_ids.insert(rowid.table_id);
                        }
                    }
                    ParsedOp::UpsertIndex { .. }
                    | ParsedOp::DeleteIndex { .. }
                    | ParsedOp::UpdateHeader { .. } => {}
                }
            }

            schema_rowids.sort_unstable();
            schema_rowids.dedup();
            for rowid in schema_rowids {
                let old_row = schema_deletes.get(&rowid);
                let new_row = schema_upserts.get(&rowid);
                match (old_row, new_row) {
                    (Some(old_row), Some(new_row)) => {
                        if is_portable_table_schema_row(old_row) {
                            table_refs_by_id.insert(
                                portable_table_id_from_rootpage(old_row.root_page),
                                PortableTableRef {
                                    name: old_row.name.to_string(),
                                },
                            );
                        }
                        if is_portable_table_schema_row(new_row) {
                            table_refs_by_id.insert(
                                portable_table_id_from_rootpage(new_row.root_page),
                                PortableTableRef {
                                    name: new_row.name.to_string(),
                                },
                            );
                        }
                    }
                    (None, Some(new_row)) => {
                        if is_portable_table_schema_row(new_row) {
                            table_refs_by_id.insert(
                                portable_table_id_from_rootpage(new_row.root_page),
                                PortableTableRef {
                                    name: new_row.name.to_string(),
                                },
                            );
                        }
                    }
                    (Some(old_row), None) => {
                        if is_portable_table_schema_row(old_row) {
                            table_refs_by_id.insert(
                                portable_table_id_from_rootpage(old_row.root_page),
                                PortableTableRef {
                                    name: old_row.name.to_string(),
                                },
                            );
                        }
                    }
                    (None, None) => {}
                }
            }

            // A data table id parsed back out of the serialized payload is
            // already in its log form: either the schema's negative rootpage
            // placeholder (table not yet checkpointed) or the canonical
            // -(root_page) written by `canonicalize_table_id`. Interpret it
            // directly as a rootpage first. Consulting `table_id_to_rootpage`
            // first is wrong: its keys are the original in-memory counter ids,
            // so a canonical id like -159 can alias an unrelated object whose
            // counter id happened to be -159 (and now has a checkpointed root
            // page), sending resolution to the wrong rootpage. The map is only
            // a fallback for a payload id serialized before a concurrent
            // checkpoint published new roots.
            let rootpage_for_table_id = |table_id: MVTableId| -> i64 {
                let direct = i64::from(table_id);
                if table_name_for_rootpage(&self.connection, direct)
                    .or_else(|| table_name_for_rootpage_in_mvcc_schema(mvcc_store, direct))
                    .is_some()
                {
                    return direct;
                }
                mvcc_store
                    .table_id_to_rootpage
                    .get(&table_id)
                    .and_then(|entry| entry.value().root_page)
                    .map(|rootpage| rootpage as i64)
                    .unwrap_or(direct)
            };

            let mut unresolved_data_tables = Vec::new();
            let mut needed_rootpages = HashSet::default();
            for table_id in &data_table_ids {
                if table_refs_by_id.contains_key(table_id) {
                    continue;
                }
                let rootpage = rootpage_for_table_id(*table_id);
                if rootpage == 0 {
                    continue;
                }
                let root_table_id = portable_table_id_from_rootpage(rootpage);
                if let Some(table_ref) = table_refs_by_id.get(&root_table_id).cloned() {
                    table_refs_by_id.insert(*table_id, table_ref);
                    continue;
                }
                needed_rootpages.insert(rootpage);
                unresolved_data_tables.push((*table_id, root_table_id));
            }

            if !needed_rootpages.is_empty() {
                for rootpage in needed_rootpages {
                    let Some(name) = table_name_for_rootpage(&self.connection, rootpage)
                        .or_else(|| table_name_for_rootpage_in_mvcc_schema(mvcc_store, rootpage))
                    else {
                        continue;
                    };
                    let resolved_rootpage = if rootpage < 0 { -rootpage } else { rootpage };
                    let resolved_table_id = portable_table_id_from_rootpage(resolved_rootpage);
                    let table_ref = PortableTableRef { name };
                    table_refs_by_id.insert(resolved_table_id, table_ref);
                }

                for (table_id, root_table_id) in unresolved_data_tables {
                    if let Some(table_ref) = table_refs_by_id.get(&root_table_id).cloned() {
                        table_refs_by_id.insert(table_id, table_ref);
                    }
                }
            }

            for (table_id, table_ref) in &table_refs_by_id {
                if !is_portable_logical_name(&table_ref.name) {
                    continue;
                }
                let added = builder.add_object_map(PortableObjectMapEntry {
                    mv_table_id: i64::from(*table_id),
                    name: &table_ref.name,
                })?;
                turso_assert!(
                    added,
                    "portable object map unexpectedly rejected a user object"
                );
            }

            for table_id in data_table_ids {
                let Some(table_ref) = table_refs_by_id.get(&table_id) else {
                    return Err(LimboError::Corrupt(format!(
                        "portable changes cannot resolve user data table id {table_id}"
                    )));
                };
                if !is_portable_logical_name(&table_ref.name) {
                    continue;
                }
            }

            log_record.portable_changes = builder.finish()?;
            log_record.portable_changes_required = has_portable_schema_changes;
            Ok(())
        }
    }

    /// Run one chunked step of `RewriteLiveVersions`. Processes up to
    /// `MVCC_COMMIT_BATCH_SIZE` rowids per call, then yields. The transaction
    /// is already in the Committed state at this point; un-rewritten TxID
    /// references resolve via `txs[tx_id]` for visibility/conflict checks.
    #[spec(
        ensures: |out| !matches!(out, Ok(TransitionResult::Continue))
            || !mvcc_store.store_has_txid_ref(
                self.tx_id,
                &mvcc_store.spec_write_set_chains(self.tx_id),
            ),
    )]
    fn step_rewrite_live_versions(
        &mut self,
        mvcc_store: &Arc<MvStore<Clock, A>>,
    ) -> Result<TransitionResult<()>> {
        let tx_id = self.tx_id;
        let tx = self.committing_tx(mvcc_store).ok_or_else(|| {
            LimboError::NoSuchTransactionID(format!(
                "tx id {tx_id} not found in step_build_logical_record"
            ))
        })?;
        let write_set = tx.write_set.lock();
        let write_set_len = write_set.entries.len();
        let CommitState::RewriteLiveVersions(ctx) = &mut self.state else {
            unreachable!("step_rewrite_live_versions requires RewriteLiveVersions state")
        };
        let end_ts = ctx.end_ts;
        if ctx.cursor == 0 {
            turso_assert!(
                matches!(tx.state.load(), TransactionState::Committed(ts) if ts == end_ts),
                "RewriteLiveVersions requires a committed transaction state"
            );
        }
        let mut iterations = 0;
        while ctx.cursor < write_set_len && iterations < MVCC_COMMIT_BATCH_SIZE {
            let (_id, row_versions) = &write_set.entries[ctx.cursor];
            let mut row_versions = row_versions.write();
            for row_version in row_versions.iter_mut() {
                row_version.rewrite_txid_to_timestamp(tx_id, end_ts);
            }
            ctx.cursor += 1;
            iterations += 1;
        }
        if ctx.cursor < write_set_len {
            return Ok(TransitionResult::Io(IOCompletions(Completion::new_yield())));
        }
        self.state = CommitState::FinalizeCommit { end_ts };
        Ok(TransitionResult::Continue)
    }
}

impl WriteRowStateMachine {
    fn new(row: Row, cursor: Arc<RwLock<BTreeCursor>>, requires_seek: bool) -> Self {
        Self {
            state: WriteRowState::Initial,
            is_finalized: false,
            row,
            record: None,
            cursor,
            requires_seek,
        }
    }
}

impl<Clock: LogicalClock, A: ConcurrentAllocator> StateTransition for CommitStateMachine<Clock, A> {
    type Context = Arc<MvStore<Clock, A>>;
    type SMResult = ();

    #[aristo::intent(
        "An abandoned partial write never reaches disk.",
        verify = "full",
        id = "abandoned_partial_write_never_reaches_disk"
    )]
    #[tracing::instrument(fields(state = ?self.state), skip(self, mvcc_store), level = Level::DEBUG)]
    fn step(&mut self, mvcc_store: &Self::Context) -> Result<TransitionResult<Self::SMResult>> {
        tracing::trace!("step(state={:?})", self.state);
        match &self.state {
            CommitState::Initial => {
                let tx = self
                    .committing_tx(mvcc_store)
                    .ok_or(LimboError::TxTerminated)?;
                match tx.state.load() {
                    TransactionState::Terminated => {
                        return Err(LimboError::TxTerminated);
                    }
                    _ => {
                        turso_assert_eq!(tx.state, TransactionState::Active);
                    }
                }

                // Atomically generate end_ts and publish Preparing(end_ts) while the
                // clock lock is held. This closes the TOCTOU window
                // Consider the example:
                //
                // tx1 (Active): get_ts for end - 10
                // tx2 (Active): got begin_ts - 11
                // tx2 (Active): does queries but does not see changes by tx1
                // tx1 (Preparing): now stores `end_ts(10)`
                // tx2 (Active): queries again, but now it can see changes by tx1
                //
                // hence we want to guard the timestamp generation by a mutex, only allow next
                // ts to generate when the previous one is used / discarded

                // Found before the clock lock, which each BEGIN and COMMIT
                // takes.
                let (write_set_is_empty, commit_stamps) = {
                    let write_set = tx.write_set.lock();
                    let table_ids = write_set.iter().map(|(id, _)| id.table_id);

                    (
                        write_set.is_empty(),
                        mvcc_store.table_commit_stamps.get_all(table_ids),
                    )
                };
                let header_write = tx.header_dirty.load(Ordering::Acquire);
                // Read only is not only exclusive to empty write set, we could be writing the
                // database header here.
                let read_only = write_set_is_empty && !header_write;

                let mut schema_conflict = false;
                let mut exclusive_conflict = false;
                let mut stamps_of_others = SmallVec::new();

                let end_ts = mvcc_store.get_commit_timestamp(|ts| {
                    turso_assert!(
                        ts > tx.begin_ts,
                        "end_ts must be strictly greater than begin_ts"
                    );

                    // First we check if there is exclusive conflict, if there is then we won't
                    // commit txn.
                    if !mvcc_store.is_exclusive_tx(&self.tx_id) && mvcc_store.has_exclusive_tx() {
                        // A non-CONCURRENT transaction is holding the exclusive lock, we must abort.
                        turso_assert_reachable!("commit aborted due to exclusive tx conflict");
                        exclusive_conflict = true;
                    }
                    // Now check if we saw schema change which would require reprepare. Let's note
                    // that we check this right after exlusive tx because we update this before we release
                    // exclusive lock.
                    let schema_updated = mvcc_store
                        .last_committed_schema_change_ts
                        .load(Ordering::Acquire)
                        > tx.begin_ts;
                    // last_committed_schema_ts is not enough, we need to check schema cookie
                    // is the same because e.g:
                    // T1 CREATE INDEX
                    // T1 Yield somewhere in middle of commit
                    // T1 end_ts = x
                    // T2 BEGIN CONCURRENT; INSERT (same table); COMMIT
                    // T2 begin_ts = x+1
                    // T2 begin_ts > end_ts
                    //
                    // Therefore even if exclusive tx (T1) finishes right in time
                    // we will see schema was not updated because we see an younger timestamp and
                    // ours is older!
                    //
                    let our_cookie = tx.header.read().schema_cookie.get();
                    let global_cookie = {
                        let h = mvcc_store.global_header.read();
                        let h = h.as_ref();
                        turso_assert!(h.is_some(), "global_header should be initialized");
                        h.unwrap().schema_cookie.get()
                    };

                    let header_dirty = tx.header_dirty.load(Ordering::Acquire);
                    turso_assert!(!header_dirty || mvcc_store.is_exclusive_tx(&tx.tx_id), "header_dirty=true implies that tx is exclusive");
                    if our_cookie != global_cookie && !header_dirty {
                        tracing::debug!("cookie mismatch in CommitState::Initial tx({our_cookie}) != global(!{global_cookie})");
                        schema_conflict = true;
                    }

                    if schema_updated {
                        tracing::debug!("schema ts is older than our ts");
                        // Schema changes made after the transaction began always cause a [SchemaConflict] error and the tx must abort.
                        schema_conflict = true;
                    }

                    let can_commit_tx = !(exclusive_conflict || schema_conflict);
                    if can_commit_tx || read_only {
                        tx.state.store(TransactionState::Preparing(ts));
                    }

                    if can_commit_tx {
                        // A transaction that checks its read ranges takes its
                        // end_ts under this lock too. So each writer with a
                        // lower end_ts has raised its stamps before that check
                        // loads them, and a stamp only grows.
                        for (table_id, stamp) in &commit_stamps {
                            let stamp_of_others = stamp.swap(ts, Ordering::AcqRel);
                            stamps_of_others.push((*table_id, stamp_of_others));
                        }
                    }
                });
                // We allow reads from happening. Exlusive means there is a single writer.
                if exclusive_conflict && !read_only {
                    return Err(LimboError::WriteWriteConflict);
                }
                if schema_conflict && !read_only {
                    return Err(LimboError::SchemaConflict);
                }
                tracing::trace!("prepare_tx(tx_id={}, end_ts={})", self.tx_id, end_ts);
                /* In order to implement serializability, we need the following steps:
                **
                ** 1. Validate if all read versions are still visible by inspecting the read_set
                ** 2. Validate if there are no phantoms by walking the scans from scan_set (which we don't even have yet)
                **    - a phantom is a version that became visible in the middle of our transaction,
                **      but wasn't taken into account during one of the scans from the scan_set
                ** 3. Wait for commit dependencies, which we don't even track yet...
                **    Excerpt from what's a commit dependency and how it's tracked in the original paper:
                **    """
                        A transaction T1 has a commit dependency on another transaction
                        T2, if T1 is allowed to commit only if T2 commits. If T2 aborts,
                        T1 must also abort, so cascading aborts are possible. T1 acquires a
                        commit dependency either by speculatively reading or speculatively ignoring a version,
                        instead of waiting for T2 to commit.
                        We implement commit dependencies by a register-and-report
                        approach: T1 registers its dependency with T2 and T2 informs T1
                        when it has committed or aborted. Each transaction T contains a
                        counter, CommitDepCounter, that counts how many unresolved
                        commit dependencies it still has. A transaction cannot commit
                        until this counter is zero. In addition, T has a Boolean variable
                        AbortNow that other transactions can set to tell T to abort. Each
                        transaction T also has a set, CommitDepSet, that stores transaction IDs
                        of the transactions that depend on T.
                        To take a commit dependency on a transaction T2, T1 increments
                        its CommitDepCounter and adds its transaction ID to T2’s CommitDepSet.
                        When T2 has committed, it locates each transaction in
                        its CommitDepSet and decrements their CommitDepCounter. If
                        T2 aborted, it tells the dependent transactions to also abort by
                        setting their AbortNow flags. If a dependent transaction is not
                        found, this means that it has already aborted.
                        Note that a transaction with commit dependencies may not have to
                        wait at all - the dependencies may have been resolved before it is
                        ready to commit. Commit dependencies consolidate all waits into
                        a single wait and postpone the wait to just before commit.
                        Some transactions may have to wait before commit.
                        Waiting raises a concern of deadlocks.
                        However, deadlocks cannot occur because an older transaction never
                        waits on a younger transaction. In
                        a wait-for graph the direction of edges would always be from a
                        younger transaction (higher end timestamp) to an older transaction
                        (lower end timestamp) so cycles are impossible.
                    """
                **  If you're wondering when a speculative read happens, here you go:
                **  Case 1: speculative read of TB:
                    """If transaction TB is in the Preparing state, it has acquired an end
                        timestamp TS which will be V’s begin timestamp if TB commits.
                        A safe approach in this situation would be to have transaction T
                        wait until transaction TB commits. However, we want to avoid all
                        blocking during normal processing so instead we continue with
                        the visibility test and, if the test returns true, allow T to
                        speculatively read V. Transaction T acquires a commit dependency on
                        TB, restricting the serialization order of the two transactions. That
                        is, T is allowed to commit only if TB commits.
                    """
                **  Case 2: speculative ignore of TE:
                    """
                        If TE’s state is Preparing, it has an end timestamp TS that will become
                        the end timestamp of V if TE does commit. If TS is greater than the read
                        time RT, it is obvious that V will be visible if TE commits. If TE
                        aborts, V will still be visible, because any transaction that updates
                        V after TE has aborted will obtain an end timestamp greater than
                        TS. If TS is less than RT, we have a more complicated situation:
                        if TE commits, V will not be visible to T but if TE aborts, it will
                        be visible. We could handle this by forcing T to wait until TE
                        commits or aborts but we want to avoid all blocking during normal processing.
                        Instead we allow T to speculatively ignore V and
                        proceed with its processing. Transaction T acquires a commit
                        dependency (see Section 2.7) on TE, that is, T is allowed to commit
                        only if TE commits.
                    """
                */
                /* NOTE: Commit dependencies (Hekaton Section 2.7) are implemented via
                 ** the register-and-report protocol:
                 ** - Speculative reads/ignores call register_commit_dependency, which
                 **   increments CommitDepCounter and adds to CommitDepSet.
                 ** - WaitForDependencies checks AbortNow and waits for counter == 0.
                 ** - CommitEnd / rollback_tx drain CommitDepSet, notifying dependents.
                 **
                 ** Steps 1 and 2 above (reads and phantoms) are the check of read key
                 ** ranges in `CommitState::Commit` (`check_read_ranges`). It runs only
                 ** for the reads of foreign key checks.
                 **
                 ** TODO: For full serializability (beyond snapshot isolation), each
                 ** cursor must record its reads, not only the foreign key cursors.
                 */
                tracing::trace!("commit_tx(tx_id={})", self.tx_id);
                // Header-only writes must not take this fast path; they need durable log records.
                if read_only {
                    turso_assert!(
                        tx.commit_dep_set.lock().is_empty(),
                        "MVCC read only transaction should not have commit dependencies on other txns"
                    );
                    // Abort eagerly if requested
                    if tx.shared.abort_now.load(Ordering::Acquire) {
                        return Err(LimboError::CommitDependencyAborted);
                    }
                    // Even read-only transactions must honour commit dependencies.
                    // A SELECT during normal processing may have speculatively read
                    // from a Preparing transaction (Hekaton §2.7), incrementing our
                    // CommitDepCounter. We must wait for those to resolve.
                    if tx.commit_dep_counter.load(Ordering::Acquire) > 0 {
                        // Unresolved dependencies — skip validation (no writes)
                        // and go straight to WaitForDependencies.
                        self.state = CommitState::WaitForDependencies { end_ts };
                        return Ok(TransitionResult::Continue);
                    }
                    // Check abort_now AFTER counter: rollback_tx stores abort_now
                    // (Release) before fetch_sub (AcqRel). Once counter == 0, all
                    // decrements have completed and the abort_now flag is visible.
                    if tx.shared.abort_now.load(Ordering::Acquire) {
                        return Err(LimboError::CommitDependencyAborted);
                    }
                    tx.state.store(TransactionState::Committed(end_ts));
                    if mvcc_store.is_exclusive_tx(&self.tx_id) {
                        mvcc_store.release_exclusive_tx(&self.tx_id);
                    }
                    mvcc_store.unlock_commit_lock_if_held(tx);
                    mvcc_store.finish_committed_tx(self.tx_id, &self.connection, self.db_id);
                    inject_transition_failure!(self, CommitYieldPoint::AfterRemoveTx);
                    self.finalize(mvcc_store)?;
                    return Ok(TransitionResult::Done(()));
                }

                self.state = CommitState::Commit {
                    end_ts,
                    stamps_of_others,
                };
                inject_transition_yield!(self, CommitYieldPoint::CommitValidation);
                Ok(TransitionResult::Continue)
            }
            CommitState::Commit {
                end_ts,
                stamps_of_others,
            } => {
                // Check for rowid conflicts before committing (pure optimistic, first-committer-wins)
                // Ref: Hekaton paper Section 3.2 - validation uses end_ts comparison
                let tx = self
                    .committing_tx(mvcc_store)
                    .ok_or(LimboError::TxTerminated)?;

                for (id, _chain) in tx.write_set.lock().iter() {
                    if id.row_id.is_int_key() {
                        self.check_rowid_for_conflicts(id, *end_ts, tx, mvcc_store)?;
                    } else {
                        self.check_index_for_conflicts(id, *end_ts, tx, mvcc_store)?;
                    }
                }

                // A transaction that wrote no row and not the header took the
                // read-only path above, so it never checks its reads and never
                // fails here.
                if tx.shared.read_tracking != ReadTracking::Off {
                    mvcc_store
                        .check_read_ranges(tx, *end_ts, stamps_of_others)
                        .inspect_err(|error| {
                            tracing::debug!(db_id = self.db_id, tx_id = self.tx_id, "{error}");
                        })?;
                }

                // Validation passed. Wait for commit dependencies before building
                // the durable commit record. The live row versions must stay on
                // TxID references until CommitEnd so an abandoned commit can
                // still be rolled back by matching on TxID(self.tx_id).
                self.state = CommitState::WaitForDependencies { end_ts: *end_ts };
                inject_transition_yield!(self, CommitYieldPoint::WaitForDependencies);
                return Ok(TransitionResult::Continue);
            }
            CommitState::WaitForDependencies { end_ts } => {
                let end_ts = *end_ts;
                let tx = self
                    .committing_tx(mvcc_store)
                    .ok_or(LimboError::TxTerminated)?;

                // Eagarly check for abort_now
                if tx.shared.abort_now.load(Ordering::Acquire) {
                    return Err(LimboError::CommitDependencyAborted);
                }
                // Hekaton Section 2.7: "A transaction cannot commit until this
                // counter is zero." Deadlock impossible: edges always go from higher
                // end_ts to lower end_ts, so the wait graph is acyclic.
                if tx.commit_dep_counter.load(Ordering::Acquire) > 0 {
                    return Ok(TransitionResult::Io(IOCompletions(Completion::new_yield())));
                }

                // Check abort_now AFTER counter reaches 0. Memory ordering:
                // rollback_tx does abort_now.store(true, Release) BEFORE
                // counter.fetch_sub(1, AcqRel). Our Acquire load of counter==0
                // synchronizes-with that fetch_sub, making the abort_now store
                // visible. Checking in the opposite order (abort_now first) has a
                // TOCTOU race: an aborting dep can set abort_now and decrement
                // between our two reads, letting us see (false, 0) and commit.
                if tx.shared.abort_now.load(Ordering::Acquire) {
                    return Err(LimboError::CommitDependencyAborted);
                }

                // Read-only fast path: if write_set is empty and header was not mutated, commit without
                // going through CommitEnd. CommitEnd updates last_committed_tx_ts
                // which would make a read-only transaction look like a write,
                // causing spurious Busy errors from acquire_exclusive_tx.
                if tx.write_set.lock().is_empty() && !tx.header_dirty.load(Ordering::Acquire) {
                    turso_assert!(
                        tx.commit_dep_set.lock().is_empty(),
                        "MVCC read-only transaction should not have other transactions depending on it"
                    );
                    tx.state.store(TransactionState::Committed(end_ts));
                    if mvcc_store.is_exclusive_tx(&self.tx_id) {
                        mvcc_store.release_exclusive_tx(&self.tx_id);
                        self.commit_coordinator.unlock_pager_commit_lock();
                    }
                    mvcc_store.finish_committed_tx(self.tx_id, &self.connection, self.db_id);
                    inject_transition_failure!(self, CommitYieldPoint::AfterRemoveTx);
                    self.finalize(mvcc_store)?;
                    return Ok(TransitionResult::Done(()));
                }

                // All dependencies resolved. Initialize an empty log record
                // (`buf` is grown incrementally during BuildLogRecord) and
                // snapshot the dirty header for the tail of the payload.
                // Live row versions stay on TxID references until CommitEnd
                // so rollback of an abandoned commit can still match them.
                let pending_header = if tx.header_dirty.load(Ordering::Acquire) {
                    Some(*tx.header.read())
                } else {
                    None
                };
                self.state = CommitState::BuildLogRecord(BuildLogRecordCtx {
                    end_ts,
                    log_record: LogRecord::new(end_ts, mvcc_store.logical_log_allocator())?,
                    cursor: 0,
                    schema_process: true,
                    pending_header,
                    schema_entries: None,
                });
                return Ok(TransitionResult::Continue);
            }
            // Chunked: yields every MVCC_COMMIT_BATCH_SIZE rowids. Pulled out
            // to a helper because the arm body needs `&mut self` to mutate
            // the cursor / pass / log_record inside the variant, which
            // conflicts with the outer `&self.state` match borrow.
            CommitState::BuildLogRecord(_) => self.step_build_log_record(mvcc_store),
            CommitState::MarkDirtyKeys { .. } => self.step_mark_dirty_keys(mvcc_store),
            CommitState::BeginCommitLogicalLog { end_ts, .. } => {
                let is_exclusive = mvcc_store.is_exclusive_tx(&self.tx_id);
                if !is_exclusive && self.commit_coordinator.group_commit_enabled() {
                    let end_ts = *end_ts;
                    let log_record = match std::mem::replace(&mut self.state, CommitState::Initial)
                    {
                        CommitState::BeginCommitLogicalLog { log_record, .. } => log_record,
                        _ => unreachable!(),
                    };
                    let ticket =
                        self.commit_coordinator
                            .enqueue(self.tx_id, log_record, self.sync_mode);
                    self.state = CommitState::AwaitGroupCommit { end_ts, ticket };
                    return Ok(TransitionResult::Continue);
                }
                if !is_exclusive {
                    // logical log needs to be serialized.
                    let tx = self
                        .committing_tx(mvcc_store)
                        .ok_or_else(|| LimboError::NoSuchTransactionID(self.tx_id.to_string()))?;
                    let locked = self.commit_coordinator.pager_commit_lock.write();
                    if !locked {
                        return Ok(TransitionResult::Io(IOCompletions(Completion::new_yield())));
                    }
                    tx.pager_commit_lock_held.store(true, Ordering::Release);
                }
                let end_ts = *end_ts;
                let log_record = match std::mem::replace(
                    &mut self.state,
                    CommitState::UpgradeLogicalLogHeader {
                        end_ts,
                        log_record: LogRecord::empty(end_ts, mvcc_store.logical_log_allocator()),
                    },
                ) {
                    CommitState::BeginCommitLogicalLog { log_record, .. } => log_record,
                    _ => unreachable!(),
                };
                self.state = CommitState::UpgradeLogicalLogHeader { end_ts, log_record };
                Ok(TransitionResult::Continue)
            }
            CommitState::AwaitGroupCommit { end_ts, ticket } => {
                self.step_await_group_commit(mvcc_store, *end_ts, *ticket)
            }
            CommitState::UpgradeLogicalLogHeader { end_ts, log_record } => {
                let skip_dropped = self
                    .group_batch
                    .as_ref()
                    .is_some_and(|batch| mvcc_store.txs.get(&batch.writing.tx_id).is_none());
                if skip_dropped {
                    let end_ts = *end_ts;
                    self.state =
                        self.advance_group_or_sync(end_ts, mvcc_store.logical_log_allocator());
                    return Ok(TransitionResult::Continue);
                }
                let header_c = mvcc_store.storage.upgrade_header_for_log_tx(log_record)?;
                if let Some(c) = header_c {
                    return Ok(TransitionResult::Io(IOCompletions(c)));
                }
                let end_ts = *end_ts;
                let log_record = match std::mem::replace(
                    &mut self.state,
                    CommitState::WriteLogicalLog {
                        end_ts,
                        log_record: LogRecord::empty(end_ts, mvcc_store.logical_log_allocator()),
                    },
                ) {
                    CommitState::UpgradeLogicalLogHeader { log_record, .. } => log_record,
                    _ => unreachable!(),
                };
                self.state = CommitState::WriteLogicalLog { end_ts, log_record };
                Ok(TransitionResult::Continue)
            }
            CommitState::WriteLogicalLog { end_ts, .. } => {
                let end_ts = *end_ts;
                let log_record = match std::mem::replace(
                    &mut self.state,
                    CommitState::FinishLogicalLogWrite { end_ts },
                ) {
                    CommitState::WriteLogicalLog { log_record, .. } => log_record,
                    _ => unreachable!(),
                };
                if self
                    .group_batch
                    .as_ref()
                    .is_some_and(|batch| mvcc_store.txs.get(&batch.writing.tx_id).is_none())
                {
                    self.state =
                        self.advance_group_or_sync(end_ts, mvcc_store.logical_log_allocator());
                    return Ok(TransitionResult::Continue);
                }
                let (c, append_bytes) = mvcc_store.storage.log_tx(log_record, None)?;
                if let Some(batch) = self.group_batch.as_ref() {
                    self.commit_coordinator
                        .note_write_issued(batch.writing.tx_id);
                }
                self.pending_log_append_bytes = Some(append_bytes);
                if self
                    .group_batch
                    .as_ref()
                    .is_some_and(|batch| batch.writing.tx_id != self.tx_id)
                {
                    inject_transition_yield!(self, CommitYieldPoint::LogicalLogWriteIssued);
                }
                if c.succeeded() {
                    Ok(TransitionResult::Continue)
                } else {
                    Ok(TransitionResult::Io(IOCompletions(c)))
                }
            }

            CommitState::FinishLogicalLogWrite { end_ts } => {
                let end_ts = *end_ts;
                let c = mvcc_store.storage.on_log_write_complete()?;
                self.state = CommitState::MarkLogRecordWritten { end_ts };
                if c.succeeded() {
                    Ok(TransitionResult::Continue)
                } else {
                    Ok(TransitionResult::Io(IOCompletions(c)))
                }
            }
            CommitState::MarkLogRecordWritten { end_ts } => {
                let end_ts = *end_ts;
                let (ticket, owner_tx) = match self.group_batch.as_ref() {
                    Some(batch) => (Some(batch.writing.ticket), batch.writing.tx_id),
                    None => (None, self.tx_id),
                };
                self.mark_log_record_written(mvcc_store, ticket, owner_tx)?;
                self.state = self.advance_group_or_sync(end_ts, mvcc_store.logical_log_allocator());
                if owner_tx == self.tx_id {
                    inject_transition_yield!(self, CommitYieldPoint::LogRecordMarkedWritten);
                }
                Ok(TransitionResult::Continue)
            }

            CommitState::SyncLogicalLog { end_ts } => {
                // Skip fsync unless this transaction or a written group member uses FULL.
                // In NORMAL mode, the commit becomes durable when a checkpoint writes it to
                // the database file and fsyncs that file.
                if !self.log_sync_required() {
                    tracing::debug!("Skipping fsync of logical log (synchronous!=full)");
                    self.state = CommitState::EndCommitLogicalLog { end_ts: *end_ts };
                    return Ok(TransitionResult::Continue);
                }
                let c = mvcc_store.storage.sync(self.pager.get_sync_type())?;
                self.state = CommitState::EndCommitLogicalLog { end_ts: *end_ts };
                if c.succeeded() {
                    Ok(TransitionResult::Continue)
                } else {
                    Ok(TransitionResult::Io(IOCompletions(c)))
                }
            }
            CommitState::SyncGroupPrefix { end_ts, ticket } => {
                let (end_ts, ticket) = (*end_ts, *ticket);
                if !self.log_sync_required() {
                    self.state = CommitState::GroupPrefixSynced { end_ts, ticket };
                    return Ok(TransitionResult::Continue);
                }
                let c = mvcc_store.storage.sync(self.pager.get_sync_type())?;
                self.state = CommitState::GroupPrefixSynced { end_ts, ticket };
                if c.succeeded() {
                    Ok(TransitionResult::Continue)
                } else {
                    Ok(TransitionResult::Io(IOCompletions(c)))
                }
            }
            CommitState::GroupPrefixSynced { end_ts, ticket } => {
                self.commit_coordinator
                    .mark_durable(self.commit_coordinator.written_through());
                if let Some(tx) = self.committing_tx(mvcc_store) {
                    mvcc_store.unlock_commit_lock_if_held(tx);
                } else {
                    self.commit_coordinator.unlock_pager_commit_lock();
                }
                self.state = CommitState::AwaitGroupCommit {
                    end_ts: *end_ts,
                    ticket: *ticket,
                };
                Ok(TransitionResult::Continue)
            }
            CommitState::EndCommitLogicalLog { end_ts } => {
                let tx_unlocked = self
                    .committing_tx(mvcc_store)
                    .ok_or_else(|| LimboError::NoSuchTransactionID(self.tx_id.to_string()))?;
                if self.group_batch.take().is_some() {
                    self.commit_coordinator
                        .mark_durable(self.commit_coordinator.written_through());
                }
                let tx_header = *tx_unlocked.header.read();
                let schema_did_change = self.did_commit_schema_change
                    || self
                        .header
                        .read()
                        .as_ref()
                        .map(|header| header.schema_cookie.get())
                        != Some(tx_header.schema_cookie.get());
                self.did_commit_schema_change = schema_did_change;
                if schema_did_change {
                    if self.db_id == crate::MAIN_DB_ID {
                        let schema = self.connection.schema.read().clone();
                        self.connection.db.update_schema_if_newer(schema);
                    } else {
                        self.connection.publish_database_schema(self.db_id);
                    }
                }
                // Guard the global_header write against out-of-order
                // completion. An exclusive tx can bypass `pager_commit_lock`
                // (the conditional at the top of BeginCommitLogicalLog) and
                // race past us into EndCommitLogicalLog; if its end_ts is
                // higher, its header has already been published, and our
                // older write would regress `global_header.schema_cookie`
                // below the latest committed value. The same monotonicity
                // applies in FinalizeCommit below.
                let prev_hdr_ts = mvcc_store
                    .last_global_header_ts
                    .fetch_max(*end_ts, Ordering::AcqRel);
                if prev_hdr_ts <= *end_ts {
                    self.header.write().replace(tx_header);
                }
                tracing::trace!("end_commit_logical_log(tx_id={})", self.tx_id);
                self.state = CommitState::CommitEnd { end_ts: *end_ts };
                return Ok(TransitionResult::Continue);
            }
            CommitState::CommitEnd { end_ts } => {
                // The record is in the log and marked written since MarkLogRecordWritten.
                // Order of operations from here:
                // 1. Mark transaction Committed
                // 2. Rewrite live row versions from TxID to Timestamp (chunked
                //    in `RewriteLiveVersions` so 2M-row write sets don't stall)
                // 3. Notify dependents
                // 4. Release commit lock
                // 5. Update cached global header
                //
                // (1) must precede (2): rewriting before marking Committed would
                // publish the transaction's effects to readers before its fate is
                // decided, which breaks rollback of abandoned commits.
                let tx_unlocked = self
                    .committing_tx(mvcc_store)
                    .ok_or_else(|| LimboError::NoSuchTransactionID(self.tx_id.to_string()))?;
                tx_unlocked
                    .state
                    .store(TransactionState::Committed(*end_ts));

                // Hand off to the chunked rewriter. Between chunks readers
                // resolve any unwritten TxID refs via `txs[tx_id]` which now
                // reports Committed(end_ts).
                self.state = CommitState::RewriteLiveVersions(RewriteLiveVersionsCtx {
                    end_ts: *end_ts,
                    cursor: 0,
                });
                Ok(TransitionResult::Continue)
            }
            // Chunked: yields every MVCC_COMMIT_BATCH_SIZE rowids. Same
            // helper-dispatch reason as BuildLogRecord above.
            CommitState::RewriteLiveVersions(_) => self.step_rewrite_live_versions(mvcc_store),
            CommitState::FinalizeCommit { end_ts } => {
                let tx_unlocked = self
                    .committing_tx(mvcc_store)
                    .ok_or_else(|| LimboError::NoSuchTransactionID(self.tx_id.to_string()))?;

                // Hekaton Section 3.3: "The transaction then processes all outgoing
                // commit dependencies listed in its CommitDepSet. If it committed, it
                // decrements the target transaction's CommitDepCounter."
                // IOW since this txn committed, let's signal waiting transactions.
                mvcc_store.notify_committed_dependents(tx_unlocked);

                mvcc_store.unlock_commit_lock_if_held(tx_unlocked);

                inject_transition_yield!(self, CommitYieldPoint::BeforeGlobalHeaderUpdate);

                mvcc_store.publish_committed_tx(tx_unlocked, *end_ts);
                if self.did_commit_schema_change {
                    mvcc_store
                        .last_committed_schema_change_ts
                        .fetch_max(*end_ts, Ordering::AcqRel);
                }

                // We have now updated all the versions with a reference to the
                // transaction ID to a timestamp and can, therefore, remove the
                // transaction. Pair removal with the connection cache clear so
                // an IO yield + abandon during the upcoming checkpoint cannot
                // strand `conn.mv_tx_id` referencing a tx that's gone from `txs`.
                //
                // Release `exclusive_tx` BEFORE `finish_committed_tx` /
                // `inject_transition_failure!` so an Err at `AfterRemoveTx`
                // cannot strand the atomic — matches the ordering at the
                // two fast-path CommitEnd sites.
                if mvcc_store.is_exclusive_tx(&self.tx_id) {
                    mvcc_store.release_exclusive_tx(&self.tx_id);
                }
                inject_transition_yield!(self, CommitYieldPoint::BeforeFinishCommittedTx);
                mvcc_store.finish_committed_tx(self.tx_id, &self.connection, self.db_id);
                inject_transition_failure!(self, CommitYieldPoint::AfterRemoveTx);
                tracing::trace!("logged(tx_id={}, end_ts={})", self.tx_id, *end_ts);
                self.state = CommitState::PostCommit;
                Ok(TransitionResult::Continue)
            }
            CommitState::PostCommit => {
                if self.wrote_logical_log && mvcc_store.storage.should_checkpoint() {
                    let auto_checkpoint_mode = if mvcc_store.uses_passive_checkpoint() {
                        crate::storage::wal::CheckpointMode::Passive {
                            upper_bound_inclusive: None,
                        }
                    } else {
                        crate::storage::wal::CheckpointMode::Truncate {
                            upper_bound_inclusive: None,
                        }
                    };
                    let state_machine = StateMachine::new(CheckpointStateMachine::new(
                        self.pager.clone(),
                        mvcc_store.clone(),
                        self.connection.clone(),
                        false,
                        self.sync_mode,
                        self.db_id,
                        auto_checkpoint_mode,
                    ));
                    let state_machine = Box::new(Mutex::new(state_machine));
                    self.state = CommitState::Checkpoint { state_machine };
                    return Ok(TransitionResult::Continue);
                }
                // Not checkpointing this commit. Reclaim invisible versions
                // inline with a bounded, non-blocking GC pass so steady-state
                // memory stays flat between checkpoints (which only fire on
                // logical-log byte growth, not version accumulation). The pass
                // does no I/O and is capped at MAX_CHAINS_PER_GC chains, so it
                // doesn't meaningfully slow this committing connection. See
                // `gc_incremental`.
                if mvcc_store.should_gc() {
                    mvcc_store.gc_incremental(MvStore::<Clock>::MAX_CHAINS_PER_GC);
                }

                self.finalize(mvcc_store)?;
                Ok(TransitionResult::Done(()))
            }
            CommitState::Checkpoint { state_machine } => {
                let step_result = {
                    let mut sm = state_machine.lock();
                    // Step the checkpoint SM directly so a passive publish retry can return
                    // `Continue` and yield the commit executor (the `StateMachine` wrapper would
                    // spin on `Continue` internally and starve pinned readers on the same thread).
                    sm.inner_mut().step(&())
                };
                match step_result {
                    Ok(TransitionResult::Continue) => {
                        return Ok(TransitionResult::Continue);
                    }
                    Ok(TransitionResult::Io(iocompletions)) => {
                        return Ok(TransitionResult::Io(iocompletions));
                    }
                    Ok(TransitionResult::Done(_)) => {
                        state_machine.lock().finalize(&())?;
                    }
                    Err(err) => {
                        // Auto-checkpoint errors should not surface to the committed statement.
                        tracing::info!("MVCC auto-checkpoint failed: {err}");
                        self.finalize(mvcc_store)?;
                        return Ok(TransitionResult::Done(()));
                    }
                }
                self.finalize(mvcc_store)?;
                return Ok(TransitionResult::Done(()));
            }
        }
    }

    fn finalize(&mut self, _context: &Self::Context) -> Result<()> {
        self.is_finalized = true;
        Ok(())
    }

    fn is_finalized(&self) -> bool {
        self.is_finalized
    }
}

impl StateTransition for WriteRowStateMachine {
    type Context = ();
    type SMResult = ();

    #[tracing::instrument(fields(state = ?self.state), skip(self, _context), level = Level::DEBUG)]
    fn step(&mut self, _context: &Self::Context) -> Result<TransitionResult<Self::SMResult>> {
        use crate::types::{IOResult, SeekKey, SeekOp};

        match self.state {
            WriteRowState::Initial => {
                // Create the record and key
                self.record = if self.row.is_index_row() {
                    None
                } else {
                    let row_data = self.row.data.as_ref().expect("table rows should have data");
                    // The record takes a buffer from the record pool of the pager, and the
                    // insert gives it back, so the checkpoint of each row needs no new buffer.
                    let buf = self
                        .cursor
                        .read()
                        .pager
                        .cursors()
                        .take_record_buf()
                        .unwrap_or_else(crate::types::RecordBuf::alloc);
                    let mut record = ImmutableRecord::from_buf(buf);
                    record.start_serialization(row_data)?;
                    Some(record)
                };
                // `requires_seek == false` is a write_set-level *candidate* for the
                // sequential-write optimization (this row's key is exactly previous
                // row's key + 1, so the cursor — left on the previous row and advanced
                // by WriteRowState::Next — is usually already at the insert position).
                // It is only sound if the cursor is still PAST the start of its leaf:
                // if the previous row was the last cell of its leaf, next() crossed
                // into the following leaf (cell 0), and this row may belong on the
                // other side of the parent divider. Dividers keep their key when the
                // checkpoint deletes their row, so the divider can
                // be >= this row's key, meaning the row MUST go into the left leaf
                // even though the cursor is in the right one. Writing it at the
                // cursor would keep the leaf locally sorted but break the interior
                // ordering invariant, making the row invisible to point lookups
                // ("Rowid N out of order" under sqlite3 integrity_check). Fall back
                // to a real seek, which resolves the divider comparison correctly.
                //
                // The other sound position is the end of the rightmost leaf: when
                // the previous row was the last row of the table, next() ran off
                // the end and left the cursor one past it, with no divider to the
                // right. Every append-only workload sits here for every row, so
                // without this case each row would seek from the root.
                let positioned_for_next_key = {
                    let cursor = self.cursor.read();
                    cursor.is_positioned_past_page_start() || cursor.is_at_end_of_rightmost_leaf()
                };
                if self.requires_seek || !positioned_for_next_key {
                    self.state = WriteRowState::Seek;
                } else {
                    self.state = WriteRowState::Insert;
                }
                Ok(TransitionResult::Continue)
            }
            WriteRowState::Seek => {
                // Position the cursor by seeking to the row position
                let seek_key = match &self.row.id.row_id {
                    RowKey::Int(row_id) => SeekKey::TableRowId(*row_id),
                    RowKey::Record(record) => SeekKey::IndexKey(record.key.reborrow()),
                };

                match self
                    .cursor
                    .write()
                    .seek(seek_key, SeekOp::GE { eq_only: true })?
                {
                    IOResult::Done(seek_result) => {
                        if self.row.is_index_row() && matches!(seek_result, SeekResult::TryAdvance)
                        {
                            self.state = WriteRowState::Advance;
                            return Ok(TransitionResult::Continue);
                        }
                    }
                    IOResult::IO(io) => {
                        return Ok(TransitionResult::Io(io));
                    }
                }
                turso_assert_eq!(self.cursor.write().valid_state, CursorValidState::Valid);
                self.state = WriteRowState::Insert;
                Ok(TransitionResult::Continue)
            }
            WriteRowState::Advance => {
                match self.cursor.write().next()? {
                    IOResult::Done(_) => {}
                    IOResult::IO(io) => {
                        return Ok(TransitionResult::Io(io));
                    }
                }
                turso_assert!(
                    self.cursor.read().has_record(),
                    "MVCC checkpoint index insert did not land on the matched interior record"
                );
                self.state = WriteRowState::Insert;
                Ok(TransitionResult::Continue)
            }
            WriteRowState::Insert => {
                // Insert the record into the B-tree
                let key = match &self.row.id.row_id {
                    RowKey::Int(row_id) => BTreeKey::new_table_rowid(*row_id, self.record.as_ref()),
                    RowKey::Record(record) => BTreeKey::new_index_key(record.key.reborrow()),
                };

                match self.cursor.write().insert(&key)? {
                    IOResult::Done(()) => {}
                    IOResult::IO(io) => {
                        return Ok(TransitionResult::Io(io));
                    }
                }
                // The insert copied the record into the page.
                if let Some(record) = self.record.take() {
                    self.cursor
                        .read()
                        .pager
                        .cursors()
                        .recycle_record_buf(record.retire());
                }
                self.state = WriteRowState::Next;
                Ok(TransitionResult::Continue)
            }
            WriteRowState::Next => {
                match self.cursor.write().next()? {
                    IOResult::Done(_) => {}
                    IOResult::IO(io) => {
                        return Ok(TransitionResult::Io(io));
                    }
                }
                self.finalize(&())?;
                Ok(TransitionResult::Done(()))
            }
        }
    }

    fn finalize(&mut self, _context: &Self::Context) -> Result<()> {
        self.is_finalized = true;
        Ok(())
    }

    fn is_finalized(&self) -> bool {
        self.is_finalized
    }
}

impl StateTransition for DeleteRowStateMachine {
    type Context = ();
    type SMResult = ();

    #[tracing::instrument(fields(state = ?self.state), skip(self, _context), level = Level::TRACE)]
    fn step(&mut self, _context: &Self::Context) -> Result<TransitionResult<Self::SMResult>> {
        use crate::types::{IOResult, SeekKey, SeekOp};

        match self.state {
            DeleteRowState::Initial => {
                self.state = DeleteRowState::Seek;
                Ok(TransitionResult::Continue)
            }
            DeleteRowState::Seek => {
                let seek_key = match &self.rowid.row_id {
                    RowKey::Int(row_id) => SeekKey::TableRowId(*row_id),
                    RowKey::Record(record) => SeekKey::IndexKey(record.key.reborrow()),
                };

                match self
                    .cursor
                    .write()
                    .seek(seek_key, SeekOp::GE { eq_only: true })?
                {
                    IOResult::Done(seek_res) => {
                        match seek_res {
                            SeekResult::Found => {
                                self.state = DeleteRowState::Delete;
                            }
                            SeekResult::TryAdvance => {
                                // In index B-trees, the key can reside in an interior node
                                // rather than a leaf. The seek descends to the leaf but
                                // doesn't find it there, returning TryAdvance. Advancing
                                // the cursor will move up to the interior cell.
                                self.state = DeleteRowState::Advance;
                            }
                            SeekResult::NotFound => {
                                crate::bail_corrupt_error!(
                                    "MVCC delete: rowid {} not found",
                                    self.rowid.row_id
                                );
                            }
                        }
                        Ok(TransitionResult::Continue)
                    }
                    IOResult::IO(io) => {
                        return Ok(TransitionResult::Io(io));
                    }
                }
            }
            DeleteRowState::Advance => {
                let next_result = self.cursor.write().next()?;
                match next_result {
                    IOResult::Done(()) => {
                        if !self.cursor.read().has_record() {
                            crate::bail_corrupt_error!(
                                "MVCC delete: rowid {} not found after advance",
                                self.rowid.row_id
                            );
                        }
                        self.state = DeleteRowState::Delete;
                        Ok(TransitionResult::Continue)
                    }
                    IOResult::IO(io) => {
                        return Ok(TransitionResult::Io(io));
                    }
                }
            }
            DeleteRowState::Delete => {
                // Insert the record into the B-tree

                match self.cursor.write().delete()? {
                    IOResult::Done(()) => {}
                    IOResult::IO(io) => {
                        return Ok(TransitionResult::Io(io));
                    }
                }
                tracing::trace!(
                    "delete_row_from_pager(table_id={}, row_id={})",
                    self.rowid.table_id,
                    self.rowid.row_id
                );
                self.finalize(&())?;
                Ok(TransitionResult::Done(()))
            }
        }
    }

    fn finalize(&mut self, _context: &Self::Context) -> Result<()> {
        self.is_finalized = true;
        Ok(())
    }

    fn is_finalized(&self) -> bool {
        self.is_finalized
    }
}

impl DeleteRowStateMachine {
    fn new(rowid: RowID, cursor: Arc<RwLock<BTreeCursor>>) -> Self {
        Self {
            state: DeleteRowState::Initial,
            is_finalized: false,
            rowid,
            cursor,
        }
    }
}

pub const SQLITE_SCHEMA_MVCC_TABLE_ID: MVTableId = MVTableId(-1);
pub(crate) const MVCC_META_TABLE_NAME: &str = "__turso_internal_mvcc_meta";
/// Indicates the maximum transaction timestamp that has been made durable in the WAL.
/// Used to determine the replay boundary for recovery; only records with a higher timestamp
/// are replayed.
const MVCC_META_KEY_PERSISTENT_TX_TS_MAX: &str = "persistent_tx_ts_max";

#[derive(Debug)]
pub struct RowidAllocator {
    /// Exclusive lock serializing initialization (btree max read → store).
    /// Only held during the first NewRowid for a table; after that, the
    /// fast path is lock-free (atomic CAS on max_rowid).
    lock: TursoRwLock,
    /// Largest rowid seen so far. It only grows. When `has_rowid` is false, it is
    /// `NO_ROWID`. Updated via atomic CAS — no RwLock needed on the fast path.
    max_rowid: AtomicI64,
    /// True after a rowid is known. It is set before `max_rowid` changes, so a
    /// row with rowid `i64::MIN` is not taken as an empty table. Never reset.
    has_rowid: AtomicBool,
    /// True after the first btree-max scan. Never reset to false.
    initialized: AtomicBool,
}

/// Sub state machine for [`MvStore::bootstrap_nonblock`]. Carried by the
/// open state machine (`OpenDbAsyncPhase::BootstrapMvStore`) across the
/// metadata-bootstrap IO chain so opening an MVCC database does not block on
/// the log-header truncate / write / fsync sequence, the interrupted-checkpoint
/// reconciliation, the schema reparse, or the metadata-table reads/writes.
#[derive(Default)]
pub enum BootstrapState {
    #[default]
    Start,
    /// Pre-metadata: reconcile an interrupted checkpoint (non-blocking).
    PreCheckpoint {
        tvfs: Vec<Arc<crate::vtab::VirtualTable>>,
        checkpoint_st: CompleteCheckpointState,
    },
    /// Pre-metadata: reparse the schema (non-blocking).
    PreReparse {
        tvfs: Vec<Arc<crate::vtab::VirtualTable>>,
        reparse_st: crate::connection::ReparseSchemaState,
    },
    /// Reading the persistent tx-ts-max from the MVCC metadata table to decide
    /// whether the metadata-bootstrap IO chain is needed.
    BeginReadTxTs {
        read_st: ReadPersistentTxTsMaxState,
    },
    MetadataIo(MetadataIoInFlight),
    /// Finish: create/seed the MVCC metadata table (non-blocking).
    FinishInit {
        init_st: InitMetadataTableState,
    },
    /// Finish: reconcile the interrupted checkpoint again after metadata writes.
    FinishCheckpoint {
        checkpoint_st: CompleteCheckpointState,
    },
    /// Replay the logical log into the MVCC store (non-blocking), then promote
    /// the bootstrap connection to a regular MVCC connection.
    Recover {
        recover_st: RecoverLogicalLogState,
    },
    /// Recover sequence descriptors from each backing table (non-blocking).
    /// The pre-replay reparse missed backing tables created by committed-but-
    /// not-checkpointed CREATE SEQUENCE statements; this pass registers pure
    /// descriptors via the MVCC-aware SQL path. The runtime watermark is never
    /// read — every nextval queries disk on demand.
    LoadSequences {
        load_st: crate::connection::LoadSequenceDescriptorsState,
    },
    /// Compatibility sync for AUTOINCREMENT tables created in WAL mode (where
    /// the watermark lives in sqlite_sequence) and then reopened in MVCC mode
    /// (where the disk-only allocation path reads backing tables). Non-blocking.
    SyncAutoincrement {
        sync_st: crate::connection::SyncAutoincrementState,
    },
    AwaitingGlobalHeader,
}

#[doc(hidden)]
pub struct MetadataIoInFlight {
    pub completion: Completion,
    pub sync_type: FileSyncType,
    pub next: MetadataIoStep,
}

#[doc(hidden)]
#[derive(Clone, Copy)]
pub enum MetadataIoStep {
    /// `log_file.truncate(0)` just finished. If the log was <= header size we
    /// still need to write a fresh header (and maybe fsync). `log_size` is the
    /// original on-disk size; `sync_mode_off` records whether sync is disabled.
    AfterTruncate { log_size: u64, sync_mode_off: bool },
    /// `storage.update_header` just finished. Maybe issue `storage.sync`.
    AfterUpdateHeader { sync_mode_off: bool },
    /// `storage.sync` just finished — metadata IO chain done.
    AfterSync,
}

/// Sub state machine for
/// `MvStore::maybe_complete_interrupted_checkpoint_nonblock`. Tracks the
/// sequence of IO yields needed to reconcile an interrupted MVCC checkpoint
/// without blocking: read log header → optional early WAL truncate, or
/// WAL→DB backfill + db_file.sync + log-header rewrite (with a single-shot
/// CRC retry) + final WAL truncate.
#[derive(Default)]
pub enum CompleteCheckpointState {
    #[default]
    Start,
    /// Reading the log header via the streaming reader.
    ReadingHeader {
        reader: Box<StreamingLogicalLogReader>,
    },
    /// `wal_max_frame == 0` branch: driving the early `wal.truncate_wal`.
    /// `checkpoint_result` must persist across IO yields because
    /// `truncate_wal`/`truncate_log` tracks its truncate/sync progress through
    /// its `wal_truncate_sent` / `wal_sync_sent` flags; recreating it each
    /// re-entry would re-issue the truncate forever.
    DriveEarlyTruncate {
        header_result: HeaderReadResult,
        checkpoint_result: CheckpointResult,
    },
    /// Main path: driving `wal.checkpoint(Truncate)`. Reached from a Valid header (reused
    /// via `set_header`) or a `NoLog` log (the Passive steady state); the fresh header is
    /// (re)written later in `RetryHeader`.
    DriveCheckpoint,
    /// Awaiting the `db_file.sync` completion after a successful backfill.
    AwaitDbFileSync {
        completion: Completion,
        checkpoint_result: CheckpointResult,
    },
    /// Retry loop: rewriting the log header + verifying CRC. `retried_crc`
    /// allows a single retry on torn-tail mismatch before failing closed.
    RetryHeader {
        checkpoint_result: CheckpointResult,
        retried_crc: bool,
        phase: RetryHeaderPhase,
    },
    /// Driving the final `wal.truncate_wal`.
    DriveFinalTruncate { checkpoint_result: CheckpointResult },
}

#[doc(hidden)]
pub enum RetryHeaderPhase {
    /// Need to issue `storage.update_header`.
    NeedUpdateHeader,
    /// Awaiting the `storage.update_header` write.
    AwaitUpdateHeader(Completion),
    /// Awaiting `storage.sync` (only when `sync_mode != Off`).
    AwaitLogSync(Completion),
    /// Reading the log header to verify the CRC.
    AwaitCrcCheck {
        reader: Box<StreamingLogicalLogReader>,
    },
}

/// Sub state machine for `MvStore::try_read_persistent_tx_ts_max_nonblock`.
/// Holds the prepared metadata-read statement + accumulated value across IO
/// yields while the SELECT runs cooperatively.
#[derive(Default)]
pub enum ReadPersistentTxTsMaxState {
    #[default]
    Start,
    Running {
        stmt: Box<crate::Statement>,
        value: Option<i64>,
    },
}

/// Sub state machine for `MvStore::initialize_mvcc_metadata_table_nonblock`.
/// Sequences the CREATE TABLE then INSERT statements, holding each prepared
/// statement across IO yields.
#[derive(Default)]
pub enum InitMetadataTableState {
    #[default]
    Start,
    CreateTable {
        stmt: Box<crate::Statement>,
    },
    Insert {
        stmt: Box<crate::Statement>,
    },
}

/// Sub state machine for [`MvStore::maybe_recover_logical_log`]. The
/// setup phases (header read, persistent-tx-ts read, schema-cookie read,
/// sqlite_schema scan) each yield IO; the `Replay` phase carries the loop
/// accumulators in [`RecoverCtx`] across per-frame `next_frame` yields.
#[derive(Default)]
pub enum RecoverLogicalLogState {
    #[default]
    Start,
    ReadHeader {
        reader: Box<StreamingLogicalLogReader>,
        preserved_tvfs: Vec<Arc<crate::vtab::VirtualTable>>,
    },
    ReadTxTs {
        reader: Box<StreamingLogicalLogReader>,
        preserved_tvfs: Vec<Arc<crate::vtab::VirtualTable>>,
        header_present: bool,
        txts_st: ReadPersistentTxTsMaxState,
    },
    ReadCookie {
        reader: Box<StreamingLogicalLogReader>,
        preserved_tvfs: Vec<Arc<crate::vtab::VirtualTable>>,
        persistent_tx_ts_max: u64,
    },
    QuerySchema {
        reader: Box<StreamingLogicalLogReader>,
        preserved_tvfs: Vec<Arc<crate::vtab::VirtualTable>>,
        persistent_tx_ts_max: u64,
        cookie: u32,
        stmt: Option<Box<crate::Statement>>,
        schema_rows: HashMap<i64, ImmutableRecord>,
    },
    Replay {
        ctx: Box<RecoverCtx>,
    },
    Done,
}

/// Accumulated state of the logical-log replay loop, persisted across
/// `next_frame` IO yields. See [`MvStore::maybe_recover_logical_log`].
pub struct RecoverCtx {
    reader: Box<StreamingLogicalLogReader>,
    preserved_table_valued_functions: Vec<Arc<crate::vtab::VirtualTable>>,
    /// Schema cookie of the database file header, for when `global_header` is unset.
    cookie: u32,
    persistent_tx_ts_max: u64,
    replay_cutoff_ts: u64,
    max_commit_ts_seen: u64,
    schema_rows: HashMap<i64, ImmutableRecord>,
    /// The table ids of [`crate::dialect::SchemaFacts::state_tables`]. None before the first
    /// frame reads them.
    state_table_ids: Option<Vec<(MVTableId, &'static str)>>,
    dropped_root_pages: HashSet<i64>,
    current_schema: Arc<Schema>,
    index_infos: HashMap<(MVTableId, IndexOpKind), Arc<IndexInfo>>,
}

/// WAL position `(checkpoint_seq, frame)`. Ordered lexicographically for physical reachability.
/// Each row version stores one, so the fields are packed into 12 bytes instead of the 16 bytes
/// that the alignment of `frame` gives.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(C, packed(4))]
pub struct WalPos {
    pub checkpoint_seq: u32,
    pub frame: u64,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct MvccReadSnapshot {
    pub(crate) tx_id: TxID,
    pub(super) begin_ts: u64,
    pub(super) read_mark: WalPos,
}

impl<A: RowVersionAllocator> From<&Transaction<A>> for MvccReadSnapshot {
    fn from(tx: &Transaction<A>) -> Self {
        Self {
            tx_id: tx.tx_id,
            begin_ts: tx.begin_ts,
            read_mark: tx.read_mark,
        }
    }
}

impl WalPos {
    /// In the durable base from the very beginning — reachable by every reader.
    pub const ORIGIN: WalPos = WalPos {
        checkpoint_seq: 0,
        frame: 0,
    };
    /// Staged / not-yet-committed sentinel: greater than any real reader's mark, so unreachable.
    pub const STAGED: WalPos = WalPos {
        checkpoint_seq: u32::MAX,
        frame: u64::MAX,
    };

    fn from_pair((checkpoint_seq, frame): (u32, u64)) -> Self {
        Self {
            checkpoint_seq,
            frame,
        }
    }
}

/// Versioned `table_id -> root_page` binding (`begin`/`end` = snapshot lifetime).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RootEntry {
    root_page: Option<u64>,
    pub begin: u64,
    pub end: u64,
    /// When this binding's B-tree pages became durable in the WAL (`ORIGIN` = always in base).
    materialized_at: WalPos,
}

impl RootEntry {
    /// A live binding visible to every snapshot (bootstrap/recovery/uncheckpointed-create).
    fn live(root_page: Option<u64>) -> Self {
        Self {
            root_page,
            begin: 0,
            end: u64::MAX,
            materialized_at: WalPos::ORIGIN,
        }
    }

    /// Still live (not yet dropped).
    fn is_live(&self) -> bool {
        self.end == u64::MAX
    }

    /// Whether this binding is logically visible to a transaction at snapshot `ts`
    /// (`begin <= ts` and, unless live, `ts < end`). This is base-validity only; for a btree
    /// *read* also require physical reachability via [`Self::materialized_at`].
    fn covers(&self, ts: u64) -> bool {
        self.begin <= ts && (self.end == u64::MAX || ts < self.end)
    }
}

/// What a transaction looked like when [`MvStore::tx_snapshot`] read it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TxSnapshot {
    pub state: TransactionState,
    pub begin_ts: u64,
    /// Number of transactions this one waits for before it can commit.
    pub commit_dep_count: u64,
    /// Whether a transaction this one waited for aborted, so that this one has to abort too.
    pub abort_now: bool,
    /// Whether the commit record of this transaction is in the logical log.
    pub log_appended: bool,
}

/// Commit timestamps that say how far the commits and the checkpoints of a store have come.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Watermarks {
    /// Commit timestamp of the newest committed transaction.
    pub last_committed_tx_ts: u64,
    /// Highest commit timestamp that a checkpoint has made durable.
    pub durable_txid_max: u64,
}

/// SkipMap / GC counters for debugging (see [`MvStore::debug_gc_snapshot`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GcDebugSnapshot {
    pub rows_slots: usize,
    pub rows_empty_slots: usize,
    pub rows_versions: usize,
    pub index_slots: usize,
    pub index_empty_slots: usize,
    pub index_versions: usize,
    pub live_version_count_approx: usize,
    pub live_versions_at_last_gc: usize,
    pub lwm: u64,
    pub durable_txid_max: u64,
    pub logical_log_offset: u64,
    pub logical_log_size: u64,
    pub active_txs: usize,
    /// Number of removed transactions whose final state the store still remembers.
    pub finalized_tx_states: usize,
    /// Whether the incremental GC of table rows stopped part way, so that the next pass
    /// continues from there instead of from the first row.
    pub table_sweep_unfinished: bool,
    /// Like `table_sweep_unfinished`, for index rows.
    pub index_sweep_unfinished: bool,
    pub min_reader_mark: WalPos,
    pub backfill_floor: WalPos,
}

/// The rows of the dialect's state tables ([crate::dialect::SchemaFacts::state_tables])
/// that [MvStore::build_schema_from_rows] builds the dialect state from.
enum DialectStateRows<'a> {
    /// The rows that one transaction of the logical log changes. The connection's dialect
    /// state has the rows of the file and of earlier transactions.
    Changes(&'a [crate::dialect::SchemaStateRow]),
    /// All rows at a snapshot.
    All(&'a [crate::dialect::SchemaStateRow]),
}

/// A multi-version concurrency control database.
#[derive(Debug)]
pub struct MvStore<Clock: LogicalClock, A: ConcurrentAllocator = TursoAllocator> {
    pub rows: SkipMap<RowID, RowVersions<A>, BasicComparator, A>,
    /// Table ID is an opaque identifier that is only meaningful to the MV store.
    /// Each checkpointed MVCC table corresponds to a single B-tree on the pager,
    /// which naturally has a root page.
    /// We cannot use root page as the MVCC table ID directly because:
    /// - We assign table IDs during MVCC commit, but
    /// - we commit pages to the pager only during checkpoint
    ///
    /// which means the root page is not easily knowable ahead of time.
    /// Hence, we store the mapping here.
    /// The value is Option because tables created in an MVCC commit that have not
    /// been checkpointed yet have no real root page assigned yet.
    ///
    /// Versioned root bindings; passive checkpoints update these at publish, not during collection.
    pub table_id_to_rootpage: SkipMap<MVTableId, RootEntry, BasicComparator, A>,
    /// Unlike table rows which are stored in a single map, we have a separate map for every index
    /// because operations like last() on an index are much easier when we don't have to take the
    /// table identifier into account.
    pub index_rows: SkipMap<MVTableId, IndexRowsMap<A>, BasicComparator, A>,
    /// Bumped whenever an index version is inserted or deleted (including the
    /// undo at `ROLLBACK TO`), or a key is removed from `index_rows`. Index
    /// cursors compare it on each step to find out whether a key they already
    /// looked at may have changed: forward scans reseed
    /// [`crate::mvcc::cursor::IndexShadowScan`] on a mismatch (#7578), and
    /// `MvccLazyCursor` seeks its next MVCC index entry again.
    index_rows_epoch: AtomicU64,
    /// Bumped whenever a table version is inserted or deleted, including the
    /// undo at `ROLLBACK TO`. Table cursors compare it on each step and seek
    /// their next MVCC row again on a mismatch, like index cursors do with
    /// [`Self::index_rows_epoch`].
    table_rows_epoch: AtomicU64,
    txs: SkipMap<TxID, Transaction<A>, BasicComparator, A>,
    /// Final state for removed transactions. Readers may still race with stale TxID
    /// references in row versions after a transaction is removed from `txs`.
    finalized_tx_states: SkipMap<TxID, TransactionState, BasicComparator, A>,
    /// Allocator backing every skiplist in this store, including lazily
    /// created per-index maps in `index_rows`.
    alloc: A,
    /// Type-erased clone of `alloc` used by logical-log buffers that cross the
    /// durable-storage trait-object and I/O ownership boundaries.
    logical_log_alloc: DynAllocator,
    tx_ids: AtomicU64,
    version_id_counter: AtomicU64,
    next_table_id: AtomicI64,
    clock: Clock,

    /// MVCC durable storage (logical log writes, checkpoint thresholding, recovery state).
    ///
    /// Stored behind a trait object so callers can inject their own implementation
    /// per database (via `Database::durable_storage`) for testing or custom durability.
    storage: Arc<dyn crate::mvcc::persistent_storage::DurableStorage>,

    /// The transaction ID of a transaction that has acquired an exclusive write lock, if any.
    ///
    /// An exclusive MVCC transaction is one that has a write lock on the pager, which means
    /// every other MVCC transaction must wait for it to commit before they can commit. We have
    /// exclusive transactions to support single-writer semantics for compatibility with SQLite.
    ///
    /// If there is no exclusive transaction, the field is set to `NO_EXCLUSIVE_TX`.
    exclusive_tx: AtomicU64,
    commit_coordinator: Arc<CommitCoordinator>,
    global_header: Arc<RwLock<Option<DatabaseHeader>>>,
    /// Held by checkpoints only during the brief in-memory publish phase; the I/O-heavy
    /// MvStore → WAL write-out runs unlocked, so concurrent `BEGIN CONCURRENT`s aren't
    /// blocked. Phases: (unlocked) snapshot + collect + write + commit pager txn;
    /// (locked) publish durable_txid_max / global_header / schema roots; (unlocked) GC,
    /// CheckpointWal, truncate logical log, TruncateWal.
    blocking_checkpoint_lock: Arc<TursoRwLock>,
    /// Passive publish drain: set for the brief in-memory publish window so new `begin_tx`
    /// calls contend out instead of pinning a lifetime checkpoint read guard.
    checkpoint_publish_in_progress: AtomicBool,
    /// Bumped when a passive checkpoint publishes physical btree roots into the shared schema.
    /// Open transactions compare their captured value and get [`LimboError::SchemaUpdated`].
    schema_generation: AtomicU64,
    /// Single-orchestrator gate: set while a CheckpointStateMachine runs its unlocked
    /// write-out phase, cleared on completion/error. Commits racing `should_checkpoint()`
    /// contend on it; only one wins. Needed because the lock no longer guards the start
    /// of the checkpoint (it's acquired after the pager-write phase, not before).
    checkpoint_in_progress: AtomicBool,
    pub checkpoint_dirty_table_keys: SkipMap<RowID, AtomicU64, BasicComparator, A>,
    pub checkpoint_dirty_index_keys: SkipMap<RowID, AtomicU64, BasicComparator, A>,
    checkpoint_full_scan_generation: AtomicU64,
    /// Highest stamp that a failed `mark_checkpoint_dirty_key` left out of the dirty maps.
    /// A full scan only clears the request once its snapshot reaches this stamp, because a
    /// lower snapshot does not collect the version that carries it.
    checkpoint_full_scan_min_snapshot_ts: AtomicU64,
    /// The highest transaction ID that has been made durable in the WAL.
    /// Used to skip checkpointing transactions from mv store to WAL that have already been processed.
    durable_txid_max: AtomicU64,
    /// The WAL backfill boundary published by the most recent checkpoint: a version materialized at
    /// or below this `WalPos` is durably in the DB file, so reachable by EVERY snapshot (including
    /// a db-file reader pinned at the boundary). The passive checkpoint GC reclaims a materialized version
    /// only once its `materialized_at <= backfill_floor` — otherwise a low-frame reader that
    /// cannot reach the un-backfilled WAL frame still needs the version-store copy. See
    /// `gc_version_chain` / `gc_floor_reader_mark`. `RwLock<WalPos>` mirrors `global_header`.
    backfill_floor: Arc<RwLock<WalPos>>,
    /// The timestamp of the last committed schema change.
    /// Schema changes always cause a [SchemaUpdated] error.
    last_committed_schema_change_ts: AtomicU64,
    /// The timestamp of the last committed transaction.
    /// If there are two concurrent BEGIN (non-CONCURRENT) transactions, and one tries to promote
    /// to exclusive, it will abort if another transaction committed after its begin timestamp.
    last_committed_tx_ts: AtomicU64,
    /// `end_ts` of the most recent tx whose header was written into
    /// `global_header`. Used to gate header writes at both
    /// `EndCommitLogicalLog` and `FinalizeCommit` so an older commit
    /// finishing after a newer one cannot regress
    /// `global_header.schema_cookie` below the latest committed value
    /// — which would break `maybe_reparse_schema`'s cookie-mismatch
    /// early-exit and strand readers in a reparse-WaitForDependencies
    /// deadlock.
    last_global_header_ts: AtomicU64,
    table_id_to_last_rowid: RwLock<HashMap<MVTableId, Arc<RowidAllocator>>>,
    table_commit_stamps: CommitStamps,
    /// The number of version chains that COMMIT checks of read ranges walked.
    /// Tests read it to see that the check skips the tables that no writer
    /// changed.
    #[cfg(any(test, debug_assertions))]
    read_check_chains: AtomicU64,
    /// Per-sequence first value not guaranteed safe to read past based only on
    /// durable/current sequence state. Active allocations can lower this.
    sequence_watermarks: Mutex<HashMap<String, i64>>,
    /// Per-sequence minimum allocated value for each active transaction.
    ///
    /// This is in-memory and therefore only correct while all MVCC writers for a
    /// database live in one process. Multi-process MVCC will need a shared
    /// coordination mechanism before sync can rely on this watermark.
    sequence_allocations: Mutex<HashMap<String, StdHashMap<TxID, i64>>>,

    /// Approximate count of live row versions across `rows` + `index_rows`.
    /// Incremented on every inserted version, decremented when versions are
    /// reclaimed (GC) or physically removed (savepoint rollback, checkpoint
    /// purge). This is a *heuristic* used only to decide when to run an
    /// incremental GC pass (`should_gc`) — never a correctness input. Aborted
    /// versions are left counted until GC reclaims them (they still occupy
    /// memory). See [`Self::live_version_count_approx`].
    live_version_count_approx: AtomicUsize,
    /// Snapshot of `live_version_count_approx` taken at the end of the last
    /// `gc_incremental` pass. `should_gc` fires once growth since this snapshot
    /// crosses `gc_version_threshold`, giving a roughly fixed GC cadence per N
    /// new versions regardless of how many a single pass reclaims.
    live_versions_at_last_gc: AtomicUsize,
    /// Growth in `live_version_count_approx` (number of newly inserted versions since
    /// the last GC pass) that triggers an incremental GC pass on the commit
    /// path. Negative disables inline GC entirely. Configurable via the
    /// `mvcc_gc_threshold` PRAGMA; mirrors `checkpoint_threshold`.
    gc_version_threshold: AtomicI64,
    /// Resume cursor for the incremental table-row GC sweep: the last `RowID`
    /// processed by the previous `gc_incremental` pass. `None` restarts the
    /// sweep from the beginning of `rows` (and marks the point where index
    /// chains are swept — see `gc_incremental`).
    gc_table_cursor: Mutex<Option<RowID>>,
    /// Resume cursor for the incremental index-row GC sweep: the last
    /// `(index id, key)` processed by the previous `gc_incremental` pass.
    /// `None` restarts from the beginning of `index_rows`. Mirrors
    /// `gc_table_cursor` but over the nested `index_rows` maps, so a single
    /// huge index can't force an unbounded pass.
    gc_index_cursor: Mutex<Option<(MVTableId, Arc<SortableIndexKey>)>>,
    /// Single-flight gate for inline GC. Many connections commit concurrently
    /// (each shares this `MvStore`), and the commit path calls
    /// `gc_incremental` without holding any global lock — so without this gate
    /// several threads would run overlapping GC passes at once. That is *safe*
    /// (per-chain write locks + idempotent reclamation) but wasteful: redundant
    /// scans plus thrashing of `gc_table_cursor`. This flag ensures at most one
    /// inline pass runs at a time; a committer that loses the race simply skips
    /// GC for that commit.
    gc_in_progress: AtomicBool,
    /// LWM observed by the last inline GC pass that actually ran. When a
    /// long-running transaction pins the LWM, re-scanning at the same LWM
    /// reclaims nothing new — any version superseded since then has
    /// `end_ts > LWM` (the pinning txn is older) and stays visible. So an inline
    /// pass short-circuits when the LWM hasn't advanced, avoiding wasted scans
    /// while a long txn is open. `u64::MAX` means "no pass has run yet" and also
    /// the no-active-txn state, which never short-circuits (there is always
    /// potential garbage to reclaim then). Aborted garbage and redundant current
    /// versions that a skipped pass leaves behind are still collected by the
    /// checkpoint's full sweep.
    gc_last_lwm: AtomicU64,
    experimental_mvcc_passive_checkpoint: bool,
}

impl<Clock: LogicalClock> MvStore<Clock> {
    /// Creates a new database backed by the default [`TursoAllocator`].
    pub fn new(
        clock: Clock,
        storage: Arc<dyn crate::mvcc::persistent_storage::DurableStorage>,
        experimental_mvcc_passive_checkpoint: bool,
    ) -> Result<Self> {
        Self::new_in(
            clock,
            storage,
            TursoAllocator,
            experimental_mvcc_passive_checkpoint,
        )
    }
}

impl<Clock: LogicalClock, A: ConcurrentAllocator> MvStore<Clock, A> {
    pub(crate) fn allocator(&self) -> A {
        self.alloc.clone()
    }

    fn logical_log_allocator(&self) -> DynAllocator {
        self.logical_log_alloc.clone()
    }

    fn uses_durable_mvcc_metadata(&self, connection: &Arc<Connection>) -> bool {
        !connection.db.is_in_memory_db()
    }

    /// Captures table-valued functions (e.g. generate_series) from the schema before
    /// reparse_schema() drops them. Built-in TVFs are registered programmatically and
    /// don't survive schema re-parsing from sqlite_schema; we save and re-inject them.
    fn capture_table_valued_functions(schema: &Schema) -> Vec<Arc<crate::vtab::VirtualTable>> {
        schema
            .tables(NamespaceId::ROOT)
            .filter_map(|table| match table.as_ref() {
                Table::Virtual(vtab)
                    if matches!(vtab.kind, turso_ext::VTabKind::TableValuedFunction) =>
                {
                    Some(vtab.clone())
                }
                _ => None,
            })
            .collect()
    }

    fn rehydrate_table_valued_functions(
        schema: &mut Schema,
        table_valued_functions: &[Arc<crate::vtab::VirtualTable>],
    ) {
        for vtab in table_valued_functions {
            let normalized_name = crate::util::normalize_ident(schema.ident_rules(), &vtab.name);
            if !schema.has_table(NamespaceId::ROOT, &normalized_name) {
                schema.insert_table(
                    NamespaceId::ROOT,
                    normalized_name,
                    Arc::new(Table::Virtual(vtab.clone())),
                );
            }
        }
    }

    fn rehydrate_connection_table_valued_functions(
        &self,
        connection: &Arc<Connection>,
        table_valued_functions: &[Arc<crate::vtab::VirtualTable>],
    ) -> Result<()> {
        connection.with_schema_mut(|schema| {
            Self::rehydrate_table_valued_functions(schema, table_valued_functions);
        })?;
        *connection.db.schema.lock() = connection.schema.read().clone();
        Ok(())
    }

    /// Creates a new database whose skiplists allocate through `alloc`.
    pub fn new_in(
        clock: Clock,
        storage: Arc<dyn crate::mvcc::persistent_storage::DurableStorage>,
        alloc: A,
        experimental_mvcc_passive_checkpoint: bool,
    ) -> Result<Self> {
        let logical_log_alloc = DynAllocator::new(alloc.clone());
        let table_id_to_rootpage = SkipMap::new_in(alloc.clone());
        // table id 1 / root page 1 is always sqlite_schema.
        table_id_to_rootpage.try_insert(SQLITE_SCHEMA_MVCC_TABLE_ID, RootEntry::live(Some(1)))?;
        Ok(Self {
            rows: SkipMap::new_in(alloc.clone()),
            table_id_to_rootpage,
            index_rows: SkipMap::new_in(alloc.clone()),
            index_rows_epoch: AtomicU64::new(0),
            table_rows_epoch: AtomicU64::new(0),
            txs: SkipMap::new_in(alloc.clone()),
            finalized_tx_states: SkipMap::new_in(alloc.clone()),
            checkpoint_dirty_table_keys: SkipMap::new_in(alloc.clone()),
            checkpoint_dirty_index_keys: SkipMap::new_in(alloc.clone()),
            alloc,
            logical_log_alloc,
            tx_ids: AtomicU64::new(1), // let's reserve transaction 0 for special purposes
            version_id_counter: AtomicU64::new(1), // Reserve 0 for special purposes
            next_table_id: AtomicI64::new(-2), // table id -1 / root page 1 is always sqlite_schema.
            clock,
            storage,
            exclusive_tx: AtomicU64::new(NO_EXCLUSIVE_TX),
            commit_coordinator: Arc::new(CommitCoordinator::new()),
            global_header: Arc::new(RwLock::new(None)),
            backfill_floor: Arc::new(RwLock::new(WalPos::ORIGIN)),
            blocking_checkpoint_lock: Arc::new(TursoRwLock::new()),
            checkpoint_publish_in_progress: AtomicBool::new(false),
            schema_generation: AtomicU64::new(0),
            checkpoint_in_progress: AtomicBool::new(false),
            checkpoint_full_scan_generation: AtomicU64::new(1),
            checkpoint_full_scan_min_snapshot_ts: AtomicU64::new(0),
            durable_txid_max: AtomicU64::new(0),
            last_committed_schema_change_ts: AtomicU64::new(0),
            last_committed_tx_ts: AtomicU64::new(0),
            last_global_header_ts: AtomicU64::new(0),
            table_id_to_last_rowid: RwLock::new(HashMap::default()),
            table_commit_stamps: CommitStamps::default(),
            #[cfg(any(test, debug_assertions))]
            read_check_chains: AtomicU64::new(0),
            sequence_watermarks: Mutex::new(HashMap::default()),
            sequence_allocations: Mutex::new(HashMap::default()),
            live_version_count_approx: AtomicUsize::new(0),
            live_versions_at_last_gc: AtomicUsize::new(0),
            gc_version_threshold: AtomicI64::new(Self::DEFAULT_GC_VERSION_THRESHOLD),
            gc_table_cursor: Mutex::new(None),
            gc_index_cursor: Mutex::new(None),
            gc_in_progress: AtomicBool::new(false),
            gc_last_lwm: AtomicU64::new(u64::MAX),
            experimental_mvcc_passive_checkpoint,
        })
    }

    /// Get the table ID from the root page, resolving against the current (live) mapping.
    /// Equivalent to `get_table_id_from_root_page_at(root_page, u64::MAX)`.
    pub fn get_table_id_from_root_page(&self, root_page: i64) -> MVTableId {
        self.get_table_id_from_root_page_at(root_page, u64::MAX)
    }

    /// Get the table ID for `root_page` as seen by a transaction at `snapshot_ts`.
    ///
    /// Negative root pages are non-checkpointed objects whose table ID equals the root page;
    /// they are never reused or versioned, so the snapshot is irrelevant.
    ///
    /// For a positive (checkpointed) root page, a PASSIVE checkpoint may have dropped the
    /// object — and possibly reused the page for a new btree — while this transaction still
    /// references it at an older snapshot. Successive owners of a page hold disjoint,
    /// back-to-back lifetimes; we return the owner whose binding has not yet ended at the
    /// snapshot (smallest `end > ts`, live counting as `+inf`). We deliberately do NOT gate on
    /// `begin` here: a transaction's *physical* schema (root pages) can run ahead of its *data*
    /// snapshot, because a checkpoint allocating a root page is not a logical schema change.
    /// Whether the btree should actually be read at the snapshot is decided separately by
    /// `is_btree_allocated_at` / `resolve_root_page_at`, which do gate on
    /// `begin`. `u64::MAX` resolves the current live owner.
    pub fn get_table_id_from_root_page_at(&self, root_page: i64, snapshot_ts: u64) -> MVTableId {
        self.try_get_table_id_from_root_page_at(root_page, snapshot_ts)
            .unwrap_or_else(|| {
                panic!("Positive root page is not mapped to a table id: {root_page}")
            })
    }

    /// Fallible variant of [`Self::get_table_id_from_root_page_at`]: returns `None` when a
    /// positive root page has no binding that covers `snapshot_ts`. Under a PASSIVE checkpoint
    /// this is not an invariant violation but a stale-schema read: the transaction captured an
    /// older `schema_cookie` (the commit that dropped this object published its cookie after the
    /// transaction read the header, even though the drop's commit ts precedes the transaction's
    /// begin ts) and compiled a cursor against a table its own snapshot already sees dropped.
    /// The caller turns this into [`LimboError::SchemaUpdated`] so the statement reprepares
    /// against the current schema. See the begin/commit schema-coherence note in the passive
    /// checkpoint design.
    pub fn try_get_table_id_from_root_page_at(
        &self,
        root_page: i64,
        snapshot_ts: u64,
    ) -> Option<MVTableId> {
        if root_page < 0 {
            // Not checkpointed table - table ID and root_page are both the same negative value
            return Some(root_page.into());
        }
        let root_page = root_page as u64;
        self.table_id_to_rootpage
            .iter()
            .filter(|entry| {
                let e = entry.value();
                e.root_page == Some(root_page) && (e.is_live() || snapshot_ts < e.end)
            })
            .min_by_key(|entry| entry.value().end)
            .map(|entry| *entry.key())
    }

    /// Snapshot timestamp (`begin_ts`) of the given transaction, or `u64::MAX` if it is not
    /// tracked (resolving the live root-page binding). Used to make a transaction's root-page
    /// lookups snapshot-consistent.
    pub(crate) fn read_snapshot_ts(&self, tx_id: TxID) -> u64 {
        self.txs
            .get(&tx_id)
            .map(|tx| tx.value().begin_ts)
            .unwrap_or(u64::MAX)
    }

    pub(super) fn read_snapshot(&self, tx_id: TxID) -> Result<MvccReadSnapshot> {
        let tx = self
            .txs
            .get(&tx_id)
            .ok_or_else(|| LimboError::NoSuchTransactionID(tx_id.to_string()))?;
        let tx = tx.value();
        turso_assert_eq!(tx.state, TransactionState::Active);
        Ok(MvccReadSnapshot {
            tx_id,
            begin_ts: tx.begin_ts,
            read_mark: tx.read_mark,
        })
    }

    /// Bump `next_table_id` below `table_id` (and below `-root_page` for a checkpointed root) so
    /// recovery's `table_id = -root_page` assignment can never collide with an existing id.
    #[spec(ensures: {
        let next = self.next_table_id.load(Ordering::SeqCst);
        next < i64::from(table_id) && root_page.is_none_or(|root_page| next < -(root_page as i64))
    })]
    fn bump_next_table_id_below(&self, table_id: MVTableId, root_page: Option<u64>) {
        let minimum: i64 = if let Some(root_page) = root_page {
            let root_page_as_table_id = MVTableId::from(-(root_page as i64));
            table_id.min(root_page_as_table_id).into()
        } else {
            table_id.into()
        };
        // One atomic op: a passive checkpoint runs this while CREATE TABLE calls
        // `get_next_table_id`, and a load+store can move the counter up and give an id twice.
        self.next_table_id.fetch_min(minimum - 1, Ordering::SeqCst);
    }

    /// Insert a live `table_id -> root_page` binding (bootstrap/recovery, or an
    /// uncheckpointed-create with `None`). Visible to every snapshot. Checkpoint-time
    /// allocation of a real root page goes through [`Self::record_rootpage_alloc`] instead.
    pub fn insert_table_id_to_rootpage(&self, table_id: MVTableId, root_page: Option<u64>) {
        self.table_id_to_rootpage
            .insert(table_id, RootEntry::live(root_page));
        self.bump_next_table_id_below(table_id, root_page);
    }

    fn remove_table_id_to_rootpage(&self, table_id: &MVTableId) {
        self.table_id_to_rootpage.remove(table_id);
        self.table_id_to_last_rowid.write().remove(table_id);
        self.table_commit_stamps.remove(*table_id);
    }

    /// The current physical root page of `table_id`, if it is checkpointed and live.
    pub fn current_root_page(&self, table_id: &MVTableId) -> Option<u64> {
        self.table_id_to_rootpage
            .get(table_id)
            .and_then(|entry| entry.value().root_page)
    }

    /// Record that a PASSIVE checkpoint allocated `root_page` for `table_id`. `begin_ts` is the
    /// checkpoint's snapshot ts (base-validity lower bound); `materialized_at` is the WAL position
    /// the pages reach durability at — [`WalPos::STAGED`] at `btree_create` (pages not committed
    /// yet), lowered to the real position by [`Self::publish_rootpage_visible`] in the
    /// post-`CommitPagerTxn` publish window.
    pub fn record_rootpage_alloc(
        &self,
        table_id: MVTableId,
        root_page: u64,
        begin_ts: u64,
        materialized_at: WalPos,
    ) {
        self.table_id_to_rootpage.insert(
            table_id,
            RootEntry {
                root_page: Some(root_page),
                begin: begin_ts,
                end: u64::MAX,
                materialized_at,
            },
        );
        // A page has one live owner. Claiming this page means it was freed+reused; retire any
        // stale prior owner still marked live for it (drop-time retire raced collection),
        // else two live bindings resolve to one page (integrity_check: referenced twice).
        let stale: Vec<(MVTableId, RootEntry)> = self
            .table_id_to_rootpage
            .iter()
            .filter(|entry| {
                let e = entry.value();
                e.is_live() && e.root_page == Some(root_page) && *entry.key() != table_id
            })
            .map(|entry| (*entry.key(), *entry.value()))
            .collect();
        for (key, mut entry) in stale {
            entry.end = begin_ts;
            self.table_id_to_rootpage.insert(key, entry);
        }
        self.bump_next_table_id_below(table_id, Some(root_page));
    }

    /// Publish a staged root-page binding: set its `materialized_at` from [`WalPos::STAGED`] to the
    /// WAL position the pages were committed at, making the btree physically readable by any
    /// transaction whose read mark reaches that position. Called in the checkpoint's post-commit
    /// publish window. No-op if the entry is gone (e.g. dropped same checkpoint).
    pub fn publish_rootpage_visible(&self, table_id: MVTableId, materialized_at: WalPos) {
        if let Some(entry) = self.table_id_to_rootpage.get(&table_id) {
            let mut e = *entry.value();
            e.materialized_at = materialized_at;
            self.table_id_to_rootpage.insert(table_id, e);
        }
    }

    /// Close `table_id`'s binding at `end_ts` (the drop tombstone commit ts) but keep it, so a
    /// transaction whose snapshot predates the drop can still resolve the (read-mark-protected)
    /// root page. Reclaimed by [`Self::gc_rootpage_entries`] once `end_ts <= lwm`.
    pub fn retire_rootpage(&self, table_id: MVTableId, end_ts: u64) {
        if let Some(entry) = self.table_id_to_rootpage.get(&table_id) {
            let mut e = *entry.value();
            e.end = end_ts;
            self.table_id_to_rootpage.insert(table_id, e);
        }
    }

    /// Drop closed (retired) bindings no transaction can still see (dropped, with
    /// `end <= lwm`). Live bindings have `end == u64::MAX` and are never reclaimed — important
    /// because `compute_lwm()` is `u64::MAX` when no transactions are active. Returns count.
    pub fn gc_rootpage_entries(&self, lwm: u64) -> usize {
        let stale: Vec<MVTableId> = self
            .table_id_to_rootpage
            .iter()
            .filter(|entry| {
                let e = entry.value();
                !e.is_live() && e.end <= lwm
            })
            .map(|entry| *entry.key())
            .collect();
        for key in &stale {
            self.table_id_to_rootpage.remove(key);
            self.table_id_to_last_rowid.write().remove(key);
            self.table_commit_stamps.remove(*key);
        }
        stale.len()
    }

    /// Acquire MVCC's stop-the-world gate for VACUUM.
    ///
    /// This is the same lock used by MVCC checkpointing. All MVCC transactions
    /// hold it in read mode for their whole lifetime, so acquiring it in write
    /// mode proves there are no active MVCC transactions and prevents new ones
    /// from starting until VACUUM releases it.
    pub(crate) fn try_begin_vacuum_gate(&self) -> Result<()> {
        if !self.blocking_checkpoint_lock.write() {
            return Err(LimboError::Busy);
        }
        turso_assert!(
            self.txs.is_empty(),
            "MVCC vacuum gate acquired while transactions are still active"
        );
        Ok(())
    }

    /// Release the MVCC stop-the-world gate acquired by `try_begin_vacuum_gate`.
    pub(crate) fn release_vacuum_gate(&self) {
        self.blocking_checkpoint_lock.unlock();
    }

    /// Runs [`Self::reset_after_vacuum`] while holding the vacuum gate, as
    /// VACUUM does.
    #[cfg(feature = "test_helper")]
    pub fn reset_after_vacuum_for_testing(&self, header: DatabaseHeader, schema: &Schema) {
        self.try_begin_vacuum_gate()
            .expect("no transaction should be active");
        self.reset_after_vacuum(header, schema);
        self.release_vacuum_gate();
    }

    /// VACUUM copies the physical DB image, so any transaction frames in the
    /// MVCC logical log must be checkpointed first.
    ///
    /// This reads the log's write offset, not its file size: the offset ends
    /// after the last frame written or found by recovery. Bytes past it are a
    /// torn tail that recovery skips and the next commit overwrites.
    pub(crate) fn has_uncheckpointed_log(&self) -> bool {
        self.logical_log_offset() > LOG_HDR_SIZE as u64
    }

    /// Rebuild MVCC's physical root-page metadata after in-place VACUUM
    /// reparses the rewritten B-tree image and stages the committed page-1
    /// header that now owns the physical schema cookie.
    ///
    /// The caller must hold the MVCC vacuum gate and pass both the committed
    /// page-1 header and the schema parsed from the post-VACUUM physical
    /// database image.
    pub(crate) fn reset_after_vacuum(&self, header: DatabaseHeader, schema: &Schema) {
        turso_assert!(
            self.txs.is_empty(),
            "MVCC VACUUM reset requires no active transactions"
        );
        // see the test `test_mvcc_plain_vacuum_active_write_tx_returns_busy`
        self.drop_unused_row_versions();
        let has_table_versions = self
            .rows
            .iter()
            .any(|entry| !entry.value().read().is_empty());
        turso_assert!(
            !has_table_versions,
            "MVCC VACUUM reset requires checkpointed table versions to be cleared"
        );
        let has_index_versions = self.index_rows.iter().any(|index_entry| {
            index_entry
                .value()
                .iter()
                .any(|entry| !entry.value().read().is_empty())
        });
        turso_assert!(
            !has_index_versions,
            "MVCC VACUUM reset requires checkpointed index versions to be cleared"
        );
        turso_assert!(
            self.finalized_tx_states.is_empty(),
            "MVCC VACUUM reset requires finalized transaction cache to be cleared"
        );
        // Drop empty buckets left by checkpoint GC: their table_ids reference
        // pre-VACUUM root pages and can alias new objects after root-page
        // reuse, corrupting `index_rows` lookups and SkipMap ordering.
        self.rows.clear();
        self.index_rows.clear();
        self.checkpoint_dirty_table_keys.clear();
        self.checkpoint_dirty_index_keys.clear();
        let root_pages = schema
            .all_tables()
            .filter_map(|table| match table.as_ref() {
                Table::BTree(btree) => Some(btree.root_page),
                _ => None,
            })
            .chain(
                schema
                    .all_indexes()
                    .filter(|index| index.is_btree_backed())
                    .map(|index| index.root_page),
            )
            .collect::<Vec<_>>();
        for &root_page in &root_pages {
            turso_assert!(
                root_page > 0,
                "post-VACUUM B-tree root page must be positive"
            );
        }
        // Clears live and retired bindings alike: both reference pre-VACUUM root pages that
        // would alias new objects after root-page reuse.
        self.table_id_to_rootpage.clear();
        self.table_id_to_last_rowid.write().clear();
        self.table_commit_stamps.clear();
        // TODO: vacuum related code, not handling alloc errors for now
        self.insert_table_id_to_rootpage(SQLITE_SCHEMA_MVCC_TABLE_ID, Some(1));
        for root_page in root_pages {
            let table_id = MVTableId::from(-root_page);
            self.insert_table_id_to_rootpage(table_id, Some(root_page as u64));
        }
        self.global_header.write().replace(header);
    }

    /// Creates the `__turso_internal_mvcc_meta` table and seeds it with
    /// `persistent_tx_ts_max` (initialized to 0). This table stores the durable replay
    /// boundary: on recovery, only logical-log frames with `commit_ts > persistent_tx_ts_max`
    /// are replayed. Called once during first MVCC bootstrap.
    /// Creates and seeds the MVCC metadata table, driving the CREATE TABLE then
    /// INSERT statements cooperatively via the supplied [`InitMetadataTableState`]
    /// so bootstrap does not block on backends without a synchronous IO pump.
    fn initialize_mvcc_metadata_table_nonblock(
        &self,
        connection: &Arc<Connection>,
        st: &mut InitMetadataTableState,
    ) -> IOResultOr<()> {
        loop {
            match st {
                InitMetadataTableState::Start => {
                    let stmt = connection.prepare_with_origin(
                        format!(
                            "CREATE TABLE IF NOT EXISTS {MVCC_META_TABLE_NAME}(k TEXT, v INTEGER NOT NULL)"
                        ),
                        StatementOrigin::EngineSchemaWrite,
                    )?;
                    *st = InitMetadataTableState::CreateTable {
                        stmt: Box::new(stmt),
                    };
                }
                InitMetadataTableState::CreateTable { stmt } => {
                    return_if_io!(stmt.run_ignore_rows_nonblock());
                    let stmt = connection.prepare_with_origin(
                        format!(
                            "INSERT OR IGNORE INTO {MVCC_META_TABLE_NAME}(rowid, k, v) VALUES (1, '{MVCC_META_KEY_PERSISTENT_TX_TS_MAX}', 0)"
                        ),
                        StatementOrigin::EngineSchemaWrite,
                    )?;
                    *st = InitMetadataTableState::Insert {
                        stmt: Box::new(stmt),
                    };
                }
                InitMetadataTableState::Insert { stmt } => {
                    return_if_io!(stmt.run_ignore_rows_nonblock());
                    *st = InitMetadataTableState::Start;
                    return Ok(IOResult::Done(()));
                }
            }
        }
    }

    /// Shared validation/normalization for the persistent-tx-ts-max metadata
    /// value used by both the blocking and non-blocking readers.
    fn validate_persistent_tx_ts_max(value: Option<i64>) -> Result<Option<u64>> {
        let value = value.ok_or_else(|| {
            LimboError::Corrupt(format!(
                "Missing MVCC metadata row for key {MVCC_META_KEY_PERSISTENT_TX_TS_MAX}"
            ))
        })?;

        if value < 0 {
            return Err(LimboError::Corrupt(format!(
                "Invalid MVCC metadata value for {MVCC_META_KEY_PERSISTENT_TX_TS_MAX}: {value}"
            )));
        }
        Ok(Some(value as u64))
    }

    /// Non-blocking variant of [`Self::try_read_persistent_tx_ts_max`]: runs the
    /// metadata SELECT cooperatively via the supplied
    /// [`ReadPersistentTxTsMaxState`], yielding IO instead of pumping it. Returns
    /// `None` if the metadata table does not exist yet.
    fn try_read_persistent_tx_ts_max_nonblock(
        &self,
        connection: &Arc<Connection>,
        st: &mut ReadPersistentTxTsMaxState,
    ) -> IOResultOr<Option<u64>> {
        loop {
            match st {
                ReadPersistentTxTsMaxState::Start => {
                    let stmt = match connection.prepare_engine_metadata_read(&format!(
                        "SELECT v FROM {MVCC_META_TABLE_NAME}
                         WHERE k = '{MVCC_META_KEY_PERSISTENT_TX_TS_MAX}'"
                    )) {
                        Ok(stmt) => stmt,
                        Err(LimboError::UndefinedTable(_)) => {
                            return Ok(IOResult::Done(None));
                        }
                        Err(err) => {
                            return Err(LimboError::Corrupt(format!(
                                "Failed to read MVCC metadata table: {err}"
                            ))
                            .into());
                        }
                    };
                    *st = ReadPersistentTxTsMaxState::Running {
                        stmt: Box::new(stmt),
                        value: None,
                    };
                }
                ReadPersistentTxTsMaxState::Running { stmt, value } => {
                    return_if_io!(stmt.run_with_row_callback_nonblock(|row| {
                        *value = Some(row.get::<i64>(0)?);
                        Ok(())
                    }));
                    let value = *value;
                    *st = ReadPersistentTxTsMaxState::Start;
                    return Self::validate_persistent_tx_ts_max(value)
                        .map(IOResult::Done)
                        .map_err(Into::into);
                }
            }
        }
    }

    /// Bootstrap the MV store from the SQLite schema table and logical log.
    /// 1. Get all root pages from the already parsed schema object
    /// 2. Assign table IDs to the root pages (table_id = -1 * root_page)
    /// 3. Complete interrupted WAL/log checkpoint reconciliation, if needed
    /// 4. Promote the bootstrap connection to a regular connection so that it reads from the MV store again
    /// 5. Recover the logical log
    /// 6. Make sure schema changes reflected from deserialized logical log are captured in the schema
    ///
    /// Blocking shim retained for synchronous callers. The open, attach, and
    /// journal-mode state machines drive
    /// [`MvStore::bootstrap_nonblock`] directly.
    pub fn bootstrap(&self, bootstrap_conn: Arc<Connection>) -> Result<()> {
        let mut st = BootstrapState::default();
        let io = bootstrap_conn.db.io.clone();
        io.block(|| self.bootstrap_nonblock(&bootstrap_conn, &mut st))
    }

    #[doc(hidden)]
    pub(crate) fn bootstrap_nonblock(
        &self,
        bootstrap_conn: &Arc<Connection>,
        st: &mut BootstrapState,
    ) -> IOResultOr<()> {
        loop {
            match st {
                BootstrapState::Start => {
                    // Capture built-in table-valued functions before the schema
                    // reparse drops them (sync, no IO).
                    let tvfs = Self::capture_table_valued_functions(&bootstrap_conn.schema.read());
                    *st = BootstrapState::PreCheckpoint {
                        tvfs,
                        checkpoint_st: CompleteCheckpointState::default(),
                    };
                }
                BootstrapState::PreCheckpoint {
                    tvfs,
                    checkpoint_st,
                } => {
                    return_if_io!(self.maybe_complete_interrupted_checkpoint_nonblock(
                        bootstrap_conn,
                        checkpoint_st
                    ));
                    let tvfs = std::mem::take(tvfs);
                    *st = BootstrapState::PreReparse {
                        tvfs,
                        reparse_st: crate::connection::ReparseSchemaState::default(),
                    };
                }
                BootstrapState::PreReparse { tvfs, reparse_st } => {
                    return_if_io!(bootstrap_conn.reparse_schema_nonblock(reparse_st));
                    self.rehydrate_connection_table_valued_functions(bootstrap_conn, tvfs)?;
                    // pre_metadata done. Decide whether metadata bootstrap IO is needed.
                    if !self.uses_durable_mvcc_metadata(bootstrap_conn) {
                        self.bootstrap_map_root_pages(bootstrap_conn)?;
                        *st = BootstrapState::Recover {
                            recover_st: RecoverLogicalLogState::default(),
                        };
                    } else {
                        *st = BootstrapState::BeginReadTxTs {
                            read_st: ReadPersistentTxTsMaxState::default(),
                        };
                    }
                }
                BootstrapState::BeginReadTxTs { read_st } => {
                    let persistent_tx_ts = return_if_io!(
                        self.try_read_persistent_tx_ts_max_nonblock(bootstrap_conn, read_st)
                    );
                    if persistent_tx_ts.is_some() {
                        // Metadata already durable — no bootstrap IO chain needed.
                        self.bootstrap_map_root_pages(bootstrap_conn)?;
                        *st = BootstrapState::Recover {
                            recover_st: RecoverLogicalLogState::default(),
                        };
                    } else if let Some(next) = self.bootstrap_issue_metadata_io(bootstrap_conn)? {
                        *st = BootstrapState::MetadataIo(next);
                    } else {
                        self.bootstrap_map_root_pages(bootstrap_conn)?;
                        *st = BootstrapState::Recover {
                            recover_st: RecoverLogicalLogState::default(),
                        };
                    }
                }
                BootstrapState::MetadataIo(phase) => {
                    if !phase.completion.succeeded() {
                        let c = phase.completion.clone();
                        io_yield_one!(c);
                    }
                    let sync_type = phase.sync_type;
                    match phase.next {
                        MetadataIoStep::AfterTruncate {
                            log_size,
                            sync_mode_off,
                        } => {
                            // Truncate done. Maybe issue update_header next.
                            if log_size <= LOG_HDR_SIZE as u64 {
                                let c = self.storage.update_header()?;
                                *phase = MetadataIoInFlight {
                                    completion: c,
                                    sync_type,
                                    next: MetadataIoStep::AfterUpdateHeader { sync_mode_off },
                                };
                                // Loop to re-check succeeded immediately
                            } else {
                                *st = BootstrapState::FinishInit {
                                    init_st: InitMetadataTableState::default(),
                                };
                            }
                        }
                        MetadataIoStep::AfterUpdateHeader { sync_mode_off } => {
                            if !sync_mode_off {
                                let c = self.storage.sync(sync_type)?;
                                *phase = MetadataIoInFlight {
                                    completion: c,
                                    sync_type,
                                    next: MetadataIoStep::AfterSync,
                                };
                            } else {
                                *st = BootstrapState::FinishInit {
                                    init_st: InitMetadataTableState::default(),
                                };
                            }
                        }
                        MetadataIoStep::AfterSync => {
                            *st = BootstrapState::FinishInit {
                                init_st: InitMetadataTableState::default(),
                            };
                        }
                    }
                }
                BootstrapState::FinishInit { init_st } => {
                    return_if_io!(
                        self.initialize_mvcc_metadata_table_nonblock(bootstrap_conn, init_st)
                    );
                    *st = BootstrapState::FinishCheckpoint {
                        checkpoint_st: CompleteCheckpointState::default(),
                    };
                }
                BootstrapState::FinishCheckpoint { checkpoint_st } => {
                    return_if_io!(self.maybe_complete_interrupted_checkpoint_nonblock(
                        bootstrap_conn,
                        checkpoint_st
                    ));
                    self.bootstrap_map_root_pages(bootstrap_conn)?;
                    *st = BootstrapState::Recover {
                        recover_st: RecoverLogicalLogState::default(),
                    };
                }
                BootstrapState::Recover { recover_st } => {
                    // Recover the logical log while the bootstrap connection still
                    // reads from the pager-backed schema, so recovery can merge
                    // checkpointed sqlite_schema rows with non-checkpointed rows
                    // from log replay.
                    return_if_io!(self.maybe_recover_logical_log(bootstrap_conn, recover_st));
                    // Recovery done; switch back to regular MVCC reads.
                    bootstrap_conn.promote_to_regular_connection();
                    *st = BootstrapState::LoadSequences {
                        load_st: crate::connection::LoadSequenceDescriptorsState::default(),
                    };
                }
                BootstrapState::LoadSequences { load_st } => {
                    // After log replay, recover sequence descriptors from each
                    // backing table (non-blocking). A read failure on an internal
                    // backing table is on-disk corruption, surfaced as a hard
                    // bootstrap failure rather than a misleading "sequence does
                    // not exist" on the next nextval.
                    return_if_io!(
                        bootstrap_conn.load_sequence_descriptors_via_sql_nonblock(load_st)
                    );
                    *st = BootstrapState::SyncAutoincrement {
                        sync_st: crate::connection::SyncAutoincrementState::default(),
                    };
                }
                BootstrapState::SyncAutoincrement { sync_st } => {
                    // WAL→MVCC AUTOINCREMENT watermark compatibility sync (non-
                    // blocking). A failure here cannot be downgraded: it would
                    // leave the next AUTOINCREMENT INSERT able to re-emit a rowid
                    // already on disk, so it propagates as a bootstrap failure.
                    // Rows whose name is not text name no table and are logged
                    // and skipped inside the sync, as WAL mode does.
                    return_if_io!(bootstrap_conn
                        .sync_autoincrement_backing_tables_from_sqlite_sequence_nonblock(sync_st));
                    *bootstrap_conn.db.schema.lock() = bootstrap_conn.schema.read().clone();
                    *st = BootstrapState::AwaitingGlobalHeader;
                }
                BootstrapState::AwaitingGlobalHeader => {
                    if self.global_header.read().is_none() {
                        let pager = bootstrap_conn.pager.load();
                        let header = return_if_io!(pager.with_header(|header| *header));
                        self.global_header.write().replace(header);
                    }
                    return Ok(IOResult::Done(()));
                }
            }
        }
    }

    /// Issue the first completion of the metadata-bootstrap IO chain, if one is
    /// needed. Called from the bootstrap state machine only after it has already
    /// confirmed durable MVCC metadata is in use and the persistent tx-ts max is
    /// absent. Returns `Some(MetadataIoInFlight)` with the in-flight completion
    /// and next step, or `None` if the log is already in a clean state.
    fn bootstrap_issue_metadata_io(
        &self,
        bootstrap_conn: &Arc<Connection>,
    ) -> Result<Option<MetadataIoInFlight>> {
        let log_size = self.get_logical_log_file().size()?;
        let pager = bootstrap_conn.pager.load().clone();
        if bootstrap_conn.db.is_readonly() {
            return Err(LimboError::Corrupt(
                "Missing MVCC metadata table in read-only mode".to_string(),
            ));
        }
        if log_size > LOG_HDR_SIZE as u64 {
            return Err(LimboError::Corrupt(
                "Missing MVCC metadata table while logical log state exists".to_string(),
            ));
        }
        let sync_type = pager.get_sync_type();
        let sync_mode_off = bootstrap_conn.get_sync_mode() == SyncMode::Off;

        // First-time MVCC bootstrap: ensure a durable logical-log header exists
        // before any metadata-table writes can commit into WAL. If a previous
        // crash left a torn header tail (0 < size < LOG_HDR_SIZE), clear it
        // before rewriting the header.
        if log_size > 0 && log_size < LOG_HDR_SIZE as u64 {
            let log_file = self.get_logical_log_file();
            let completion = log_file.truncate(0, Completion::new_trunc(|_| {}))?;
            return Ok(Some(MetadataIoInFlight {
                completion,
                sync_type,
                next: MetadataIoStep::AfterTruncate {
                    log_size,
                    sync_mode_off,
                },
            }));
        }
        if log_size <= LOG_HDR_SIZE as u64 {
            let completion = self.storage.update_header()?;
            return Ok(Some(MetadataIoInFlight {
                completion,
                sync_type,
                next: MetadataIoStep::AfterUpdateHeader { sync_mode_off },
            }));
        }
        // Shouldn't reach here given the earlier error returns, but be safe.
        Ok(None)
    }

    /// Sync prelude to logical-log recovery: map all existing checkpointed
    /// sqlite_schema root pages to MVCC table ids (root_page=R → table_id=-R).
    /// Recovery itself (and the connection promotion) is driven separately by
    /// the bootstrap state machine's `Recover` phase so it can yield IO.
    fn bootstrap_map_root_pages(&self, bootstrap_conn: &Arc<Connection>) -> Result<()> {
        let schema = bootstrap_conn.schema.read();
        let sqlite_schema_root_pages = {
            schema
                .all_tables()
                .filter_map(|t| {
                    if let Table::BTree(btree) = t.as_ref() {
                        Some(btree.root_page)
                    } else {
                        None
                    }
                })
                .chain(
                    schema
                        .all_indexes()
                        .filter(|index| index.is_btree_backed())
                        .map(|index| index.root_page),
                )
        };
        for root_page in sqlite_schema_root_pages {
            turso_assert!(root_page > 0, "root_page={root_page} must be positive");
            let root_page_as_table_id = MVTableId::from(-(root_page));
            self.insert_table_id_to_rootpage(root_page_as_table_id, Some(root_page as u64));
        }
        Ok(())
    }

    /// MVCC does not use the pager/btree cursors to create pages until checkpoint.
    /// This method is used to assign root page numbers when Insn::CreateBtree is used.
    /// MVCC table ids are always negative. Their corresponding rootpage entry in sqlite_schema
    /// is the same negative value if the table has not been checkpointed yet. Otherwise, the root page
    /// will be positive and corresponds to the actual physical page.
    #[spec(ensures: |out| *out < -1)]
    pub fn get_next_table_id(&self) -> i64 {
        self.next_table_id.fetch_sub(1, Ordering::SeqCst)
    }

    /// Records that `tx_id` allocated `table_id` with `CreateBtree`, so rollback can drop
    /// everything stored under it.
    pub(crate) fn record_created_table_id(&self, tx_id: TxID, table_id: i64) {
        if let Some(tx) = self.txs.get(&tx_id) {
            tx.value()
                .created_table_ids
                .lock()
                .push(MVTableId::new(table_id));
        }
    }

    /// Inserts a new row into a table in the database.
    ///
    /// This function inserts a new `row` into the database within the context
    /// of the transaction `tx_id`.
    ///
    /// # Arguments
    ///
    /// * `tx_id` - the ID of the transaction in which to insert the new row.
    /// * `row` - the row object containing the values to be inserted.
    ///
    pub fn insert(&self, tx_id: TxID, row: Row) -> Result<()> {
        self.insert_to_table_or_index(tx_id, row, None)
    }

    /// Same as insert() but can insert to a table or an index, indicated by the `maybe_index_id` argument.
    pub(super) fn insert_to_table_or_index(
        &self,
        tx_id: TxID,
        row: Row,
        maybe_index_id: Option<MVTableId>,
    ) -> Result<()> {
        tracing::trace!("insert(tx_id={}, row.id={:?})", tx_id, row.id);
        self.insert_row_version(tx_id, row, maybe_index_id, false)
    }

    /// Inserts a row that was read from the B-tree (not in MvStore).
    /// This is used when updating a row that exists in B-tree but hasn't been
    /// modified in MVCC yet. The btree_resident flag helps the checkpoint logic
    /// determine if subsequent deletes should be checkpointed to the B-tree file.
    pub fn insert_btree_resident_to_table_or_index(
        &self,
        tx_id: TxID,
        row: Row,
        maybe_index_id: Option<MVTableId>,
    ) -> Result<()> {
        tracing::trace!(
            "insert_btree_resident(tx_id={}, row.id={:?})",
            tx_id,
            row.id
        );
        self.insert_row_version(tx_id, row, maybe_index_id, true)
    }

    fn insert_row_version(
        &self,
        tx_id: TxID,
        row: Row,
        maybe_index_id: Option<MVTableId>,
        btree_resident: bool,
    ) -> Result<()> {
        let tx = self
            .txs
            .get(&tx_id)
            .ok_or_else(|| LimboError::NoSuchTransactionID(tx_id.to_string()))?;
        let tx = tx.value();
        turso_assert_eq!(tx.state, TransactionState::Active);

        let id = row.id.clone();
        let version_id = self.get_version_id();
        let row_version = RowVersion::new(
            version_id,
            Some(TxTimestampOrID::TxID(tx.tx_id)),
            None,
            row.data,
            btree_resident,
        );
        match maybe_index_id {
            Some(index_id) => {
                let RowKey::Record(sortable_key) = row.id.row_id else {
                    panic!("Index writes must be to a record");
                };
                // Single SkipMap traversal: pass in a fresh Arc; the SkipMap
                // returns the canonical Arc (ours on miss, an existing one
                // on hit), which we hand to savepoint tracking.
                let (canonical_key, row_versions, chain_in_write_set) =
                    self.insert_index_version(index_id, sortable_key, row_version)?;
                if !chain_in_write_set {
                    tx.add_to_write_set(
                        RowID::new(id.table_id, RowKey::Record(canonical_key.clone())),
                        row_versions,
                    );
                }
                tx.record_created_index_version((index_id, canonical_key), version_id);
            }
            None => {
                // NOTE: We do NOT check for conflicts at insert time (pure optimistic).
                // Conflicts are detected at commit time using end_ts comparison.
                // This allows multiple transactions to insert the same rowid,
                // with first-committer-wins semantics.
                let (row_versions, chain_in_write_set) =
                    self.insert_version(id.clone(), row_version)?;
                if !btree_resident {
                    let allocator = self.get_rowid_allocator(&id.table_id);
                    allocator.insert_row_id_maybe_update(id.row_id.to_int_or_panic());
                }
                tx.record_created_table_version(id.clone(), version_id);
                if !chain_in_write_set {
                    tx.add_to_write_set(id, row_versions);
                }
            }
        }
        Ok(())
    }

    /// Updates a row in a table in the database with new values.
    ///
    /// This function updates an existing row in the database within the
    /// context of the transaction `tx_id`. The `row` argument identifies the
    /// row to be updated as `id` and contains the new values to be inserted.
    ///
    /// If the row identified by the `id` does not exist, this function does
    /// nothing and returns `false`. Otherwise, the function updates the row
    /// with the new values and returns `true`.
    ///
    /// # Arguments
    ///
    /// * `tx_id` - the ID of the transaction in which to update the new row.
    /// * `row` - the row object containing the values to be updated.
    ///
    /// # Returns
    ///
    /// Returns `true` if the row was successfully updated, and `false` otherwise.
    pub fn update(&self, tx_id: TxID, row: Row) -> Result<bool> {
        self.update_to_table_or_index(tx_id, row, None)
    }

    /// Same as update() but can update a table or an index, indicated by the `maybe_index_id` argument.
    pub(super) fn update_to_table_or_index(
        &self,
        tx_id: TxID,
        row: Row,
        maybe_index_id: Option<MVTableId>,
    ) -> Result<bool> {
        tracing::trace!("update(tx_id={}, row.id={:?})", tx_id, row.id);
        if !self.delete_from_table_or_index(tx_id, row.id.clone(), maybe_index_id, None)? {
            // The caller may have read a version created by a transaction that was
            // committing at the time and has aborted since, which removed the version.
            // This transaction depends on that one, so it must abort too.
            if self.tx_should_abort(tx_id) {
                return Err(LimboError::CommitDependencyAborted);
            }
            return Ok(false);
        }
        self.insert_to_table_or_index(tx_id, row, maybe_index_id)?;
        Ok(true)
    }

    /// Inserts a row into a table in the database with new values, previously deleting
    /// any old data if it existed. Bails on a delete error, e.g. write-write conflict.
    pub fn upsert(&self, tx_id: TxID, row: Row) -> Result<()> {
        self.upsert_to_table_or_index(tx_id, row, None)
    }

    /// Same as upsert() but can upsert to a table or an index, indicated by the `maybe_index_id` argument.
    fn upsert_to_table_or_index(
        &self,
        tx_id: TxID,
        row: Row,
        maybe_index_id: Option<MVTableId>,
    ) -> Result<()> {
        tracing::trace!("upsert(tx_id={}, row.id={:?})", tx_id, row.id);
        self.delete_from_table_or_index(tx_id, row.id.clone(), maybe_index_id, None)?;
        self.insert_to_table_or_index(tx_id, row, maybe_index_id)?;
        Ok(())
    }

    /// Deletes a row from the table with the given `id`.
    ///
    /// This function deletes an existing row `id` in the database within the
    /// context of the transaction `tx_id`.
    ///
    /// # Arguments
    ///
    /// * `tx_id` - the ID of the transaction in which to delete the new row.
    /// * `id` - the ID of the row to delete.
    ///
    /// # Returns
    ///
    /// Returns `true` if the row was successfully deleted, and `false` otherwise.
    ///
    pub fn delete(&self, tx_id: TxID, id: RowID) -> Result<bool> {
        self.delete_from_table_or_index(tx_id, id, None, None)
    }

    /// Same as delete() but can delete from a table or an index, indicated by the `maybe_index_id` argument.
    pub(super) fn delete_from_table_or_index(
        &self,
        tx_id: TxID,
        id: RowID,
        maybe_index_id: Option<MVTableId>,
        btree_record: Option<&ImmutableRecord>,
    ) -> Result<bool> {
        tracing::trace!("delete(tx_id={}, id={:?})", tx_id, id);
        let tx = self
            .txs
            .get(&tx_id)
            .ok_or_else(|| LimboError::NoSuchTransactionID(tx_id.to_string()))?;
        let tx = tx.value();
        turso_assert_eq!(tx.state, TransactionState::Active);
        match maybe_index_id {
            Some(index_id) => {
                let rows = self.get_or_create_index_rows(index_id)?;
                let rows = rows.value();
                let RowKey::Record(sortable_key) = id.row_id.clone() else {
                    panic!("Index deletes must have a record row_id");
                };
                let probe = IndexKeyProbe::new(&*sortable_key);
                loop {
                    let row_versions_entry = if let Some(entry) = rows.get(&probe) {
                        entry
                    } else if btree_record.is_some() {
                        self.get_or_create_index_key_entry(rows, sortable_key.clone())?
                    } else {
                        return Ok(false);
                    };
                    // Get the Arc key from the map entry for savepoint tracking
                    let arc_key = row_versions_entry.key().clone();
                    let row_versions = row_versions_entry.value().clone();
                    let mut locked_row_versions = row_versions.write();
                    // See `get_or_create_table_row_entry`.
                    if row_versions_entry.is_removed() {
                        continue;
                    }
                    let chain_in_write_set =
                        chain_has_version_written_by(&locked_row_versions, tx_id);
                    if let Some(version_id) =
                        self.end_visible_version(tx, &mut locked_row_versions)?
                    {
                        drop(locked_row_versions);
                        self.bump_index_rows_epoch();
                        if !chain_in_write_set {
                            tx.add_to_write_set(id, row_versions);
                        }
                        tx.record_deleted_index_version((index_id, arc_key), version_id);
                        return Ok(true);
                    }
                    if btree_record.is_none() {
                        return Ok(false);
                    }
                    let id = RowID::new(id.table_id, RowKey::Record(arc_key.clone()));
                    let version_id =
                        self.insert_tombstone(tx_id, None, &mut locked_row_versions)?;
                    drop(locked_row_versions);
                    self.bump_index_rows_epoch();
                    if !chain_in_write_set {
                        tx.add_to_write_set(id, row_versions);
                    }
                    tx.record_created_index_version((index_id, arc_key), version_id);
                    return Ok(true);
                }
            }
            None => loop {
                let entry = if let Some(entry) = self.rows.get(&id) {
                    entry
                } else if btree_record.is_some() {
                    self.get_or_create_table_row_entry(id.clone())?
                } else {
                    return Ok(false);
                };
                let row_versions = entry.value().clone();
                let mut locked_row_versions = row_versions.write();
                // See `get_or_create_table_row_entry`.
                if entry.is_removed() {
                    continue;
                }
                let chain_in_write_set = chain_has_version_written_by(&locked_row_versions, tx_id);
                if let Some(version_id) = self.end_visible_version(tx, &mut locked_row_versions)? {
                    drop(locked_row_versions);
                    self.bump_table_rows_epoch();
                    if !chain_in_write_set {
                        tx.add_to_write_set(id.clone(), row_versions);
                    }
                    tx.record_deleted_table_version(id, version_id);
                    return Ok(true);
                }
                let Some(record) = btree_record else {
                    return Ok(false);
                };
                let payload = if Self::tombstone_keeps_deleted_row(tx, id.table_id) {
                    record.get_payload()
                } else {
                    &[]
                };
                let data = crate::with_mv_store_allocation_site!(
                    RowPayload,
                    crate::alloc::try_arc_slice_from_slice_in(payload, self.allocator())
                )?;
                let version_id =
                    self.insert_tombstone(tx_id, Some(data), &mut locked_row_versions)?;
                drop(locked_row_versions);
                self.bump_table_rows_epoch();
                tx.record_created_table_version(id.clone(), version_id);
                if !chain_in_write_set {
                    tx.add_to_write_set(id, row_versions);
                }
                return Ok(true);
            },
        }
    }

    #[spec(
        requires: version_chain_well_formed(versions),
        captures: versions.iter().map(RowVersion::end).collect::<Vec<_>>() as old_ends,
        ensures: [
            |out| out.is_err() || version_chain_well_formed(versions),
            // Only `Ok(Some(id))` ends a version: the version `id`, which had no end.
            |out| {
                let changed: Vec<usize> = (0..versions.len())
                    .filter(|&i| versions[i].end() != old_ends[i])
                    .collect();
                match out {
                    Ok(Some(id)) => {
                        changed.len() == 1
                            && versions[changed[0]].id == *id
                            && old_ends[changed[0]].is_none()
                            && versions[changed[0]].end() == Some(TxTimestampOrID::TxID(tx.tx_id))
                    }
                    Ok(None) | Err(_) => changed.is_empty(),
                }
            },
        ],
    )]
    fn end_visible_version(
        &self,
        tx: &Transaction<A>,
        versions: &mut [RowVersion],
    ) -> Result<Option<u64>> {
        for rv in versions.iter_mut().rev() {
            // A transaction cannot delete a version that it cannot see.
            // B-tree deletion markers are not visible versions, but their
            // end fields can still indicate a write-write conflict.
            let visible = rv.is_visible_to(tx, &self.txs, &self.finalized_tx_states);
            if (visible || rv.begin().is_none())
                && is_write_write_conflict(&self.txs, &self.finalized_tx_states, tx, rv)
            {
                return Err(LimboError::WriteWriteConflict);
            }
            if visible {
                rv.set_end(Some(TxTimestampOrID::TxID(tx.tx_id)));
                return Ok(Some(rv.id));
            }
        }
        Ok(None)
    }

    /// Only two readers use the deleted row in a table tombstone: the checkpoint,
    /// to find the B-tree that a `sqlite_schema` row names, and the commit, to
    /// write the primary key into portable logical changes. Other tombstones
    /// keep an empty payload, just like tombstones created by recovery.
    fn tombstone_keeps_deleted_row(tx: &Transaction<A>, table_id: MVTableId) -> bool {
        table_id == SQLITE_SCHEMA_MVCC_TABLE_ID || tx.portable_logical_changes
    }

    fn insert_tombstone(
        &self,
        tx_id: TxID,
        data: Option<crate::alloc::ArcSlice<u8>>,
        versions: &mut RowVersionChain<A>,
    ) -> Result<u64, TryReserveError> {
        let version_id = self.get_version_id();
        // Tombstones over B-tree-resident rows have no MVCC creator begin.
        // They invalidate B-tree visibility via end timestamp only.
        let version = RowVersion::new(
            version_id,
            None,
            Some(TxTimestampOrID::TxID(tx_id)),
            data,
            true,
        );
        self.insert_version_raw(versions, version)?;
        Ok(version_id)
    }

    /// Retrieves a row from the table with the given `id`.
    ///
    /// This operation is performed within the scope of the transaction identified
    /// by `tx_id`.
    ///
    /// # Arguments
    ///
    /// * `tx_id` - The ID of the transaction to perform the read operation in.
    /// * `id` - The ID of the row to retrieve.
    ///
    /// # Returns
    ///
    /// Returns `Some(row)` with the row data if the row with the given `id` exists,
    /// and `None` otherwise.
    pub fn read(&self, tx_id: TxID, id: &RowID) -> Result<Option<Row>> {
        self.read_from_table_or_index(tx_id, id, None)
    }

    /// Same as read() but can read from a table or an index, indicated by the `maybe_index_id` argument.
    pub fn read_from_table_or_index(
        &self,
        tx_id: TxID,
        id: &RowID,
        maybe_index_id: Option<MVTableId>,
    ) -> Result<Option<Row>> {
        tracing::trace!("read(tx_id={}, id={:?})", tx_id, id);

        let tx = self
            .txs
            .get(&tx_id)
            .ok_or_else(|| LimboError::NoSuchTransactionID(tx_id.to_string()))?;
        let tx = tx.value();
        turso_assert_eq!(tx.state, TransactionState::Active);
        match maybe_index_id {
            Some(index_id) => {
                let rows = self.get_or_create_index_rows(index_id)?;
                let rows = rows.value();
                let RowKey::Record(sortable_key) = &id.row_id else {
                    panic!("Index reads must have a record row_id");
                };
                let row_versions_opt = rows.get(&IndexKeyProbe::new(&**sortable_key));
                if let Some(ref row_versions) = row_versions_opt {
                    let row_versions = row_versions.value().read();
                    if let Some(rv) = row_versions
                        .iter()
                        .rev()
                        .find(|rv| rv.is_visible_to(tx, &self.txs, &self.finalized_tx_states))
                    {
                        return Ok(Some(rv.row(id)));
                    }
                }
                Ok(None)
            }
            None => {
                if let Some(row_versions) = self.rows.get(id) {
                    let row_versions = row_versions.value().read();
                    if let Some(row) = self.skipmap_row_while_uncovered(tx, id, &row_versions) {
                        return Ok(Some(row));
                    }
                }
                Ok(None)
            }
        }
    }

    /// SkipMap payload for `tx` while B-tree fallthrough is not allowed.
    fn skipmap_row_while_uncovered(
        &self,
        tx: &Transaction<A>,
        id: &RowID,
        versions: &[RowVersion],
    ) -> Option<Row> {
        if versions.is_empty() {
            return None;
        }
        if self.btree_covers_chain_for_tx(tx, id.table_id, versions) {
            return None;
        }
        versions
            .iter()
            .rev()
            .find(|rv| rv.is_visible_to(tx, &self.txs, &self.finalized_tx_states))
            .map(|rv| rv.row(id))
    }

    /// Like the table branch of [`read_from_table_or_index`], but reads from an
    /// already-resolved version chain instead of looking the row up in
    /// `self.rows`. Used on the scan path where the cursor's range iterator
    /// already located the `Arc`, so the second skiplist traversal is avoided.
    pub(super) fn read_visible_from_versions(
        &self,
        snapshot: MvccReadSnapshot,
        id: &RowID,
        versions: &RowVersions<A>,
    ) -> Result<Option<Row>> {
        let versions = versions.read();
        if let Some(rv) = self.find_visible_version(snapshot, &versions)? {
            return Ok(Some(rv.row(id)));
        }
        Ok(None)
    }

    /// Like [`read_visible_from_versions`] but serializes the visible row's
    /// payload directly into `record` instead of cloning a `Row`. Mirrors the
    /// btree cursor, which serializes a cell straight into its reusable record.
    /// Returns true if a visible version was found. The version-chain read lock
    /// is held only for the serialization copy.
    pub(super) fn read_visible_into_record(
        &self,
        snapshot: MvccReadSnapshot,
        id: &RowID,
        versions: &RowVersions<A>,
        record: &mut ImmutableRecord,
    ) -> Result<bool> {
        let versions = versions.read();
        if let Some(rv) = self.find_visible_version(snapshot, &versions)? {
            record.invalidate();
            record.start_serialization(rv.payload(id))?;
            return Ok(true);
        }
        Ok(false)
    }

    /// Whether a SkipMap chain must still participate in MVCC merge/shadow for `tx`.
    ///
    /// False only for a sole materialized current inside the published durable
    /// boundary (Rule 3 shape). Longer chains, pending TxIDs, and unmaterialized
    /// versions stay on the SkipMap path.
    fn chain_is_write_buffer_for(
        &self,
        begin_ts: u64,
        versions: &[RowVersion],
        ckpt_max: u64,
        reader_mark: WalPos,
    ) -> bool {
        if versions.is_empty() {
            return false;
        }
        if versions.len() != 1 {
            return true;
        }
        let rv = &versions[0];
        let Some(TxTimestampOrID::Timestamp(version_begin_ts)) = rv.begin() else {
            return true;
        };
        if rv.end().is_some() || begin_ts <= version_begin_ts {
            return true;
        }
        // Passive may stamp materialized_at during write-out before publish.
        if version_begin_ts > ckpt_max {
            return true;
        }
        let mat = rv.materialized_at();
        if mat == WalPos::ORIGIN || reader_mark < mat {
            return true;
        }
        false
    }

    /// True when `tx` should ignore this SkipMap chain and read the key from B-tree.
    ///
    /// Passive never falls through: it reclaims a chain only when no snapshot
    /// is open, so a live passive reader always finds its row in the SkipMap.
    fn btree_covers_chain_for_tx(
        &self,
        tx: &Transaction<A>,
        table_id: MVTableId,
        versions: &[RowVersion],
    ) -> bool {
        self.btree_covers_chain_for_snapshot(MvccReadSnapshot::from(tx), table_id, versions)
    }

    fn btree_covers_chain_for_snapshot(
        &self,
        snapshot: MvccReadSnapshot,
        table_id: MVTableId,
        versions: &[RowVersion],
    ) -> bool {
        if self.experimental_mvcc_passive_checkpoint {
            return false;
        }
        let ckpt_max = self.durable_txid_max.load(Ordering::SeqCst);
        if self.chain_is_write_buffer_for(snapshot.begin_ts, versions, ckpt_max, snapshot.read_mark)
        {
            return false;
        }
        self.is_btree_readable_at(&table_id, snapshot.begin_ts, snapshot.read_mark)
    }

    /// Whether an already-resolved index version chain shadows (invalidates) the
    /// corresponding B-tree row for `tx_id`.
    ///
    /// This is exactly the predicate used by the `RowKey::Record` branch of
    /// [`Self::query_btree_version_is_valid`], but it takes the version chain
    /// directly instead of looking it up by key. A forward index scan keeps a
    /// skiplist position co-advanced with the B-tree and calls this on the
    /// chain that position already points at, replacing one `index_rows.get()`
    /// (O(log N)) per scanned row with an amortized-O(1) merge step.
    pub(super) fn index_chain_invalidates_btree(
        &self,
        versions: &RwLock<RowVersionChain<A>>,
        index_id: MVTableId,
        tx_id: TxID,
    ) -> Result<bool> {
        let tx = self
            .txs
            .get(&tx_id)
            .ok_or_else(|| LimboError::NoSuchTransactionID(tx_id.to_string()))?;
        let tx = tx.value();
        let versions = versions.read();
        if versions.is_empty() {
            return Ok(false);
        }
        if self.btree_covers_chain_for_tx(tx, index_id, &versions) {
            return Ok(false);
        }
        Ok(versions.iter().rev().any(|version| {
            version.is_btree_invalidating_version(tx, &self.txs, &self.finalized_tx_states)
        }))
    }

    /// Check if the B-tree version of a row should be shown to the given transaction.
    ///
    /// Returns true if the B-tree version is valid (should be shown).
    /// Returns false if the B-tree version is shadowed or deleted by MVCC.
    pub(super) fn query_btree_version_is_valid(
        &self,
        table_id: MVTableId,
        row_id: &RowKey,
        tx_id: TxID,
    ) -> Result<bool> {
        match row_id {
            RowKey::Int(_) => {
                let row_id_full = RowID {
                    table_id,
                    row_id: row_id.clone(),
                };
                let Some(versions) = self.rows.get(&row_id_full) else {
                    // No MVCC version -> B-tree is valid
                    return Ok(true);
                };
                let versions = versions.value().read();
                self.chain_leaves_btree_row_valid(tx_id, table_id, &versions)
            }
            RowKey::Record(record) => {
                // Dont allocate new SkipList here to avoid introducing concerns around error handling
                let Some(index_rows) = self.index_rows.get(&table_id) else {
                    return Ok(true);
                };
                let index_rows = index_rows.value();
                let Some(versions) = index_rows.get(&IndexKeyProbe::new(record.as_ref())) else {
                    // No MVCC version -> B-tree is valid
                    return Ok(true);
                };
                let versions = versions.value().read();
                self.chain_leaves_btree_row_valid(tx_id, table_id, &versions)
            }
        }
    }

    pub(super) fn chain_leaves_btree_row_valid(
        &self,
        tx_id: TxID,
        table_id: MVTableId,
        versions: &[RowVersion],
    ) -> Result<bool> {
        let tx = self
            .txs
            .get(&tx_id)
            .ok_or_else(|| LimboError::NoSuchTransactionID(tx_id.to_string()))?;
        let tx = tx.value();
        if self.btree_covers_chain_for_tx(tx, table_id, versions) {
            return Ok(true);
        }

        // Check if any version invalidates the B-tree row
        let btree_is_invalid = versions.iter().rev().any(|version| {
            version.is_btree_invalidating_version(tx, &self.txs, &self.finalized_tx_states)
        });

        Ok(!btree_is_invalid)
    }

    #[inline]
    pub(super) fn find_visible_version<'a>(
        &self,
        snapshot: MvccReadSnapshot,
        versions: &'a [RowVersion],
    ) -> Result<Option<&'a RowVersion>> {
        for version in versions.iter().rev() {
            match version.is_visible_at(snapshot.begin_ts) {
                Some(true) => return Ok(Some(version)),
                Some(false) => {}
                None => {
                    let tx = self.txs.get(&snapshot.tx_id).ok_or_else(|| {
                        LimboError::NoSuchTransactionID(snapshot.tx_id.to_string())
                    })?;
                    let tx = tx.value();
                    turso_assert_eq!(tx.state, TransactionState::Active);
                    return Ok(versions.iter().rev().find(|version| {
                        version.is_visible_to(tx, &self.txs, &self.finalized_tx_states)
                    }));
                }
            }
        }
        Ok(None)
    }

    fn find_last_visible_version(
        &self,
        snapshot: MvccReadSnapshot,
        row: &TableRowEntry<'_, A>,
        take_payload: bool,
    ) -> Option<(RowID, RowVersions<A>, Option<Row>)> {
        let view = self
            .cursor_view_of_chain(
                snapshot,
                row.key().table_id,
                &row.key().row_id,
                row.value(),
                take_payload,
            )
            .expect("transaction should exist while its cursor is active");
        match view {
            ChainView::Visible(payload) => Some((row.key().clone(), row.value().clone(), payload)),
            ChainView::Hidden | ChainView::BtreeCovers => None,
        }
    }

    /// What a cursor with `snapshot` sees in the MvStore chain `versions` of the row `key` of
    /// `table_id`. For a table row, `take_payload` copies the visible version under the chain
    /// lock, because passive GC can empty the chain before the cursor reads the row.
    ///
    /// It takes the key by reference, and makes a `RowID` only for a copy of the row: a
    /// cursor calls it for each MvStore entry that it passes.
    pub(super) fn cursor_view_of_chain(
        &self,
        snapshot: MvccReadSnapshot,
        table_id: MVTableId,
        key: &RowKey,
        versions: &RowVersions<A>,
        take_payload: bool,
    ) -> Result<ChainView> {
        let versions = versions.read();
        Ok(
            match self.view_of_versions(snapshot, table_id, key, &versions)? {
                ChainView::Visible(version) => ChainView::Visible(take_payload.then(|| {
                    version.row(&RowID {
                        table_id,
                        row_id: key.clone(),
                    })
                })),
                ChainView::Hidden => ChainView::Hidden,
                ChainView::BtreeCovers => ChainView::BtreeCovers,
            },
        )
    }

    /// See [`Self::cursor_view_of_chain`]. It takes the versions under the chain lock and
    /// gives the visible version instead of a copy of the row. The loops of the cursor that
    /// pass hidden entries call it for each entry, so it is inlined into them.
    #[inline(always)]
    pub(super) fn view_of_versions<'v>(
        &self,
        snapshot: MvccReadSnapshot,
        table_id: MVTableId,
        key: &RowKey,
        versions: &'v [RowVersion],
    ) -> Result<ChainView<&'v RowVersion>> {
        if matches!(key, RowKey::Int(_))
            && self.btree_covers_chain_for_snapshot(snapshot, table_id, versions)
        {
            return Ok(ChainView::BtreeCovers);
        }
        Ok(match self.find_visible_version(snapshot, versions)? {
            Some(version) => ChainView::Visible(version),
            None => ChainView::Hidden,
        })
    }

    fn find_next_visible_table_row<'a, I>(
        &self,
        snapshot: MvccReadSnapshot,
        mut rows: I,
        table_id: MVTableId,
        take_payload: bool,
        work: CursorWorkRef<'_>,
    ) -> Option<(RowID, RowVersions<A>, Option<Row>)>
    where
        I: Iterator<Item = TableRowEntry<'a, A>>,
    {
        loop {
            let row = rows.next()?;
            if row.key().table_id != table_id {
                return None;
            }
            work.visibility_check();
            if let Some(visible_row) = self.find_last_visible_version(snapshot, &row, take_payload)
            {
                return Some(visible_row);
            }
        }
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) fn seek_rowid(
        &self,
        start: RowID,
        inclusive: bool,
        eq_only: bool,
        take_payload: bool,
        direction: IterationDirection,
        snapshot: MvccReadSnapshot,
        table_iterator: &mut Option<MvccIterator<'static, RowID, A>>,
        work: CursorWorkRef<'_>,
    ) -> Option<(RowID, RowVersions<A>, Option<Row>)> {
        let table_id = start.table_id;
        let iter_box = {
            let range = if eq_only {
                // An eq-only rowid seek (point lookup, NotExists / rowid-uniqueness
                // probe) only cares about the single key `start`. Bound BOTH ends of
                // the range to that key so the skiplist walk stops immediately instead
                // of scanning forward over every invisible neighbor until it happens to
                // find the next visible row. Without this bound a single probe costs
                // O(pending invisible versions), which compounds into quadratic work
                // when each row of a concurrent batch insert pays it.
                (Bound::Included(start.clone()), Bound::Included(start))
            } else {
                let start = if inclusive {
                    Bound::Included(start)
                } else {
                    Bound::Excluded(start)
                };
                create_seek_range(start, direction)
            };
            match direction {
                IterationDirection::Forwards => {
                    Box::new(self.rows.range(range)) as TableRowIterator<'_, A>
                }
                IterationDirection::Backwards => {
                    Box::new(self.rows.range(range).rev()) as TableRowIterator<'_, A>
                }
            }
        };
        *table_iterator = Some(counted_mvcc_iterator(
            static_iterator_hack!(iter_box, RowID, A),
            work,
        ));

        let mv_store_iterator = table_iterator
            .as_mut()
            .expect("table_iterator was assigned above if it was None");

        self.find_next_visible_table_row(snapshot, mv_store_iterator, table_id, take_payload, work)
    }

    /// Begins an exclusive write transaction that prevents concurrent writes.
    ///
    /// This is used for IMMEDIATE and EXCLUSIVE transaction types where we need
    /// to ensure exclusive write access as per SQLite semantics.
    #[instrument(skip_all, level = Level::DEBUG)]
    pub(crate) fn begin_exclusive_tx(
        &self,
        pager: Arc<Pager>,
        maybe_existing_tx_id: Option<TxID>,
        connection: &Connection,
        expected_schema_generation: Option<u64>,
    ) -> Result<TxID> {
        self.begin_exclusive_tx_with_checkpoint_read_guard(
            pager,
            maybe_existing_tx_id,
            connection,
            expected_schema_generation,
            CheckpointReadLockState::NotHeld,
        )
    }

    /// Try to acquire the blocking checkpoint read guard for a fresh MVCC
    /// begin.
    ///
    /// Use this only for a fresh MVCC begin that must preserve this order:
    /// checkpoint gate, pager read mark, MVCC transaction. If this returns
    /// `CheckpointReadLockState::Held` and the caller fails before handing the
    /// guard to a `begin_*_with_checkpoint_read_guard` helper, call
    /// `release_unadopted_checkpoint_read_guard`.
    ///
    /// Do not use this for read-to-write upgrades. An existing MVCC
    /// transaction already owns its checkpoint guard.
    pub(crate) fn try_acquire_checkpoint_read_guard_for_fresh_mvcc_begin(
        &self,
    ) -> Result<CheckpointReadLockState> {
        if self.experimental_mvcc_passive_checkpoint {
            return Ok(CheckpointReadLockState::NotHeld);
        }
        if !self.blocking_checkpoint_lock.read() {
            return Err(LimboError::Busy);
        }
        Ok(CheckpointReadLockState::Held)
    }

    /// Release a checkpoint gate acquired by
    /// `try_acquire_checkpoint_read_guard_for_fresh_mvcc_begin` before MVCC
    /// has adopted it.
    ///
    /// Do not call this after a `begin_*_with_checkpoint_read_guard` helper
    /// succeeds. At that point the transaction owns the guard and the normal
    /// transaction finish path releases it.
    pub(crate) fn release_unadopted_checkpoint_read_guard(&self, guard: CheckpointReadLockState) {
        if guard.is_held() {
            self.blocking_checkpoint_lock.unlock();
        }
    }

    /// Begin or upgrade a write MVCC transaction, optionally adopting a
    /// checkpoint gate that the VDBE already acquired.
    ///
    /// Ordinary MvStore callers should use `begin_exclusive_tx`. Use this
    /// helper only when the caller is preserving the fresh-begin order itself:
    /// checkpoint gate, pager read mark, MVCC transaction. Pass
    /// `CheckpointReadLockState::NotHeld` for upgrades because the existing
    /// transaction already owns the gate.
    pub(crate) fn begin_exclusive_tx_with_checkpoint_read_guard(
        &self,
        pager: Arc<Pager>,
        maybe_existing_tx_id: Option<TxID>,
        connection: &Connection,
        expected_schema_generation: Option<u64>,
        checkpoint_read_guard: CheckpointReadLockState,
    ) -> Result<TxID> {
        let portable_logical_changes = connection.portable_logical_changes_enabled();
        turso_assert!(
            maybe_existing_tx_id.is_none() || !checkpoint_read_guard.is_held(),
            "checkpoint read guard is only passed for fresh MVCC begins"
        );
        turso_assert!(
            !checkpoint_read_guard.is_held() || !self.experimental_mvcc_passive_checkpoint,
            "passive MVCC begin must not hold the blocking checkpoint read guard"
        );
        turso_assert!(
            !checkpoint_read_guard.is_held() || pager.holds_read_lock(),
            "checkpoint read guard must be paired with a pager read mark before MVCC begin"
        );
        // Existing transactions already hold one blocking-checkpoint read guard
        // from begin_tx() (truncate path only). When upgrading read->write, do not acquire another one.
        let passive = self.experimental_mvcc_passive_checkpoint;
        let acquires_checkpoint_guard = maybe_existing_tx_id.is_none() && !passive;
        // Fresh write begins gate on the connection's prepared schema generation (same as
        // begin_tx); upgrades keep the original snapshot, so the caller passes None. See begin_tx
        // for why this closes the passive publish/begin race without a Busy.
        let expected_schema_generation = if maybe_existing_tx_id.is_none() {
            expected_schema_generation
        } else {
            None
        };
        if acquires_checkpoint_guard
            && !checkpoint_read_guard.is_held()
            && !self.blocking_checkpoint_lock.read()
        {
            // If there is a stop-the-world checkpoint in progress, we cannot begin any transaction at all.
            return Err(LimboError::Busy);
        }
        let unlock_checkpoint_guard = || {
            if acquires_checkpoint_guard {
                self.blocking_checkpoint_lock.unlock();
            }
        };
        let tx_id = maybe_existing_tx_id.unwrap_or_else(|| self.get_tx_id());
        let begin_ts = if let Some(tx_id) = maybe_existing_tx_id {
            // Upgrade path: the transaction is already published in `txs`
            // (from begin_tx), so it is already visible to compute_lwm().
            self.txs
                .get(&tx_id)
                .ok_or_else(|| LimboError::NoSuchTransactionID(tx_id.to_string()))?
                .value()
                .begin_ts
        } else {
            // Fresh path: publish the transaction into `txs` atomically with
            // begin_ts allocation, under the clock lock — same begin-publish
            // window fix as begin_tx(). Without this, inline GC on a concurrent
            // committer's commit path could compute an LWM above our begin_ts
            // and reclaim a version this snapshot still needs. The header read
            // (possibly blocking I/O) happens before the clock lock is taken;
            // the error paths below remove this tx if begin fails. The real
            // header is set here, so the tail only flips `pager_commit_lock_held`.
            // Ensure page 1 / global_header is initialized (pager I/O only on first init). The
            // header + schema_generation are re-read inside the clock callback below, not captured
            // here, so a passive publish (which swaps global_header + bumps schema_generation under
            // this same clock) cannot interleave between the capture and `txs.insert`.
            self.get_new_transaction_database_header(&pager);
            pager.mvcc_refresh_if_db_changed();
            let read_mark = WalPos::from_pair(pager.wal_pos());
            let mut schema_stale = false;
            let begin_ts = self.clock.get_timestamp(|ts| {
                let schema_generation = self.schema_generation();
                if expected_schema_generation.is_some_and(|exp| exp != schema_generation) {
                    schema_stale = true;
                    return;
                }
                let header = self
                    .global_header
                    .read()
                    .expect("global_header initialized above");
                self.insert_new_tx(tx_id, ts, || {
                    Transaction::new(
                        tx_id,
                        ts,
                        header,
                        read_mark,
                        portable_logical_changes,
                        // An exclusive transaction is serial, so no check reads
                        // its reads.
                        ReadTracking::Off,
                    )
                });
            });
            if schema_stale {
                unlock_checkpoint_guard();
                return Err(LimboError::SchemaUpdated);
            }
            if acquires_checkpoint_guard {
                if let Some(entry) = self.txs.get(&tx_id) {
                    entry
                        .value()
                        .holds_blocking_checkpoint_read
                        .store(true, Ordering::Release);
                }
            }
            begin_ts
        };
        #[cfg(any(test, injected_yields))]
        let exclusive_yield_context = YieldContext::new(
            connection.yield_injector(),
            None,
            connection.next_yield_instance_id(),
            tx_id,
        );
        #[cfg(any(test, injected_yields))]
        let exclusive_yield_context = Some(&exclusive_yield_context);
        #[cfg(not(any(test, injected_yields)))]
        let exclusive_yield_context: Option<&YieldContext> = None;

        let already_exclusive = self.is_exclusive_tx(&tx_id);
        if !already_exclusive {
            self.acquire_exclusive_tx(&tx_id, exclusive_yield_context)
                .inspect_err(|_| {
                    // Fresh txns were already published into `txs` above; undo
                    // that so a failed begin doesn't leave a phantom Active txn
                    // pinning the LWM forever.
                    if maybe_existing_tx_id.is_none() {
                        self.txs.remove(&tx_id);
                    }
                    unlock_checkpoint_guard();
                })?;
        }

        // Hoist: validate the existing tx still exists and snapshot the
        // `pager_commit_lock_held` flag BEFORE acquiring `pager_commit_lock`,
        // so a vanished tx cannot strand the lock (#6905).
        let already_holds_commit_lock = match maybe_existing_tx_id {
            Some(existing_tx_id) => {
                let tx = self.txs.get(&existing_tx_id).ok_or_else(|| {
                    if !already_exclusive {
                        self.release_exclusive_tx(&tx_id);
                    }
                    unlock_checkpoint_guard();
                    LimboError::NoSuchTransactionID(existing_tx_id.to_string())
                })?;
                tx.value().pager_commit_lock_held.load(Ordering::Acquire)
            }
            None => false,
        };

        if !already_holds_commit_lock {
            let locked = self.commit_coordinator.pager_commit_lock.write();
            if !locked {
                tracing::debug!(
                    "begin_exclusive_tx: tx_id={} failed with Busy on pager_commit_lock",
                    tx_id
                );
                if maybe_existing_tx_id.is_none() {
                    self.txs.remove(&tx_id);
                }
                if !already_exclusive {
                    self.release_exclusive_tx(&tx_id);
                }
                unlock_checkpoint_guard();
                return Err(LimboError::Busy);
            }
        }

        let handle_err = || {
            if !already_holds_commit_lock {
                self.commit_coordinator.unlock_pager_commit_lock();
            }
            if !already_exclusive {
                self.release_exclusive_tx(&tx_id);
            }
            unlock_checkpoint_guard();
        };

        if let Some(existing_tx_id) = maybe_existing_tx_id {
            // Upgrade path: read the (possibly blocking) header now that all
            // locks are held, then apply it to the already-published txn.
            let header = self.get_new_transaction_database_header(&pager);
            // Re-fetch the Ref now that all blocking I/O is done. If the tx
            // vanished between the earlier validation and now (extraordinarily
            // narrow window — only checkpoint can remove a tx and it cannot
            // race a commit-lock holder), release what we acquired and bail.
            let tx = self.txs.get(&existing_tx_id).ok_or_else(|| {
                handle_err();
                LimboError::NoSuchTransactionID(existing_tx_id.to_string())
            })?;
            tx.value()
                .pager_commit_lock_held
                .store(true, Ordering::Release);
            *tx.value().header.write() = header;
            tracing::trace!(
                "begin_exclusive_tx(tx_id={}, begin_ts={}) - upgraded existing transaction",
                tx_id,
                begin_ts
            );
            tracing::debug!("begin_exclusive_tx: tx_id={} succeeded", tx_id);
            return Ok(tx_id);
        }

        // Fresh path: the transaction (with its header) was already published
        // into `txs` under the clock lock during begin_ts allocation. Now that
        // we hold the commit lock, just record that.
        let tx = self
            .txs
            .get(&tx_id)
            .expect("fresh exclusive tx was published during begin_ts allocation");
        tx.value()
            .pager_commit_lock_held
            .store(true, Ordering::Release);
        tracing::trace!(
            "begin_exclusive_tx(tx_id={}, begin_ts={}) - exclusive write logical log transaction",
            tx_id,
            begin_ts
        );
        tracing::debug!("begin_exclusive_tx: tx_id={} succeeded", tx_id);
        Ok(tx_id)
    }

    /// Begins a new transaction in the database.
    ///
    /// This function starts a new transaction in the database and returns a `TxID` value
    /// that you can use to perform operations within the transaction. All changes made within the
    /// transaction are isolated from other transactions until you commit the transaction.
    pub fn begin_tx(&self, pager: Arc<Pager>) -> Result<TxID> {
        self.begin_tx_with_schema_generation(pager, None)
    }

    /// `begin_tx` with the connection's validated `schema_generation` gate (see
    /// `Connection::mvcc_begin_schema_generation`). With the gate, a passive checkpoint that
    /// republishes physical roots into the begin window forces a reprepare instead of a
    /// transaction beginning against stale roots.
    fn begin_tx_with_schema_generation(
        &self,
        pager: Arc<Pager>,
        expected_schema_generation: Option<u64>,
    ) -> Result<TxID> {
        self.begin_tx_with_schema_generation_and_checkpoint_read_guard(
            pager,
            expected_schema_generation,
            CheckpointReadLockState::NotHeld,
            false,
            ReadTracking::Off,
        )
    }

    /// Begin a read MVCC transaction, optionally adopting a checkpoint gate
    /// that the VDBE already acquired.
    ///
    /// Ordinary MvStore callers should use `begin_tx_with_schema_generation`.
    /// Use this helper only after
    /// `try_acquire_checkpoint_read_guard_for_fresh_mvcc_begin` succeeds and
    /// the caller has successfully pinned the pager read mark. On success, the
    /// MVCC transaction owns the checkpoint guard. On error, this helper
    /// releases the guard, but the caller still owns any pager read mark it
    /// opened.
    pub(crate) fn begin_tx_with_schema_generation_and_checkpoint_read_guard(
        &self,
        pager: Arc<Pager>,
        expected_schema_generation: Option<u64>,
        checkpoint_read_guard: CheckpointReadLockState,
        portable_logical_changes: bool,
        read_tracking: ReadTracking,
    ) -> Result<TxID> {
        turso_assert!(
            !checkpoint_read_guard.is_held() || !self.experimental_mvcc_passive_checkpoint,
            "passive MVCC begin must not hold the blocking checkpoint read guard"
        );
        turso_assert!(
            !checkpoint_read_guard.is_held() || pager.holds_read_lock(),
            "checkpoint read guard must be paired with a pager read mark before MVCC begin"
        );
        let passive = self.experimental_mvcc_passive_checkpoint;
        if !passive && !checkpoint_read_guard.is_held() && !self.blocking_checkpoint_lock.read() {
            // Stop-the-world truncate checkpoint in progress.
            return Err(LimboError::Busy);
        }
        let tx_id = self.get_tx_id();

        // Ensure page 1 / global_header is initialized. The (possibly blocking) init I/O
        // happens here, BEFORE the clock lock; the header value itself is re-read inside the
        // clock callback below so it pairs atomically with begin_ts + schema_generation.
        self.get_new_transaction_database_header(&pager);

        // Allocate begin_ts and publish the transaction into `txs` atomically
        // under the clock lock. This closes the "begin-publish window": between
        // allocating a snapshot timestamp and inserting into `txs`, the txn is
        // invisible to `compute_lwm`. Inline GC runs on the commit path holding
        // only `blocking_checkpoint_lock.read()` (truncate path), so a writer that
        // commits in that window could compute an LWM above our begin_ts and
        // reclaim a version this snapshot still needs — a snapshot-isolation
        // violation. Publishing under the clock lock orders us strictly before
        // or after any commit timestamp (commits also take the clock lock), so
        // any GC that runs after a later commit already sees our begin_ts.
        //
        // Truncate mode also holds `blocking_checkpoint_lock.read()` for the txn lifetime so
        // publish cannot interleave with read_mark capture. Passive mode relies on the clock:
        // its publish window runs under `get_timestamp` too, so begin and publish serialize on
        // the clock and never need to block each other — a begin that orders after a publish
        // simply observes the bumped `schema_generation` and reprepares (below).
        pager.mvcc_refresh_if_db_changed();
        let read_mark = WalPos::from_pair(pager.wal_pos());
        let mut schema_stale = false;
        let mut schema_change_unpublished = false;
        let begin_ts = self.clock.get_timestamp(|ts| {
            // Capture header (cookie) + schema_generation INSIDE the clock so they are
            // consistent with the root map at insert time: a passive publish runs under this
            // same clock, so it cannot interleave between this capture and the insert.
            let schema_generation = self.schema_generation();
            // A publish that ordered into our begin window bumped the generation past the value
            // the caller validated its prepared schema against: reprepare instead of beginning
            // with stale physical roots.
            if expected_schema_generation.is_some_and(|exp| exp != schema_generation) {
                schema_stale = true;
                return;
            }
            let header = self
                .global_header
                .read()
                .expect("global_header initialized above");
            // A schema change that already has its end_ts but has not published its schema
            // cookie yet would be visible in our row snapshot but not in our header, so the
            // statement would run its old schema against the new rows.
            if self.exclusive_tx_has_unpublished_schema_cookie(header.schema_cookie.get()) {
                schema_change_unpublished = true;
                return;
            }
            self.insert_new_tx(tx_id, ts, || {
                Transaction::new(
                    tx_id,
                    ts,
                    header,
                    read_mark,
                    portable_logical_changes,
                    read_tracking,
                )
            });
        });
        if schema_stale || schema_change_unpublished {
            if !passive {
                self.blocking_checkpoint_lock.unlock();
            }
            if schema_change_unpublished {
                return Err(LimboError::Busy);
            }
            return Err(LimboError::SchemaUpdated);
        }
        if !passive {
            if let Some(entry) = self.txs.get(&tx_id) {
                entry
                    .value()
                    .holds_blocking_checkpoint_read
                    .store(true, Ordering::Release);
            }
        }
        tracing::trace!("begin_tx(tx_id={}, begin_ts={})", tx_id, begin_ts);

        Ok(tx_id)
    }

    /// Inserts the new transaction `tx_id` that began at `begin_ts`. The map runs `new_tx`
    /// during the insert, so the large `Transaction` is not moved several times, as a value
    /// given to `SkipMap::insert` is.
    fn insert_new_tx(&self, tx_id: TxID, begin_ts: u64, new_tx: impl FnOnce() -> Transaction<A>) {
        let entry = self.txs.get_or_insert_with(tx_id, new_tx);
        // Unlike `insert`, `get_or_insert_with` keeps a transaction that has the same id.
        // The ids come from a counter, so no transaction has the id of a new one.
        turso_assert!(
            entry.value().begin_ts == begin_ts,
            "transaction id {tx_id} is already in use"
        );
    }

    pub fn remove_tx(&self, tx_id: TxID) {
        self.remove_sequence_allocations(tx_id);
        if let Some(entry) = self.txs.get(&tx_id) {
            let tx = entry.value();
            let held_checkpoint_read = tx.holds_blocking_checkpoint_read.load(Ordering::Acquire);
            if let TransactionState::Committed(commit_ts) = tx.state.load() {
                // Read-only transactions cannot leave row versions with stale TxID
                // references, so they do not need finalized-state caching.
                if !tx.write_set.lock().is_empty() {
                    crate::without_allocation_faults!(self
                        .insert_finalized_tx_state(tx_id, commit_ts)
                        .expect(ALLOC_ERR_MSG));
                }
            }
            let dep_set = std::mem::take(&mut *tx.commit_dep_set.lock());
            // Invariant: commit_dep_set must be drained before removing the transaction.
            // CommitEnd and rollback_tx both drain the commit_dep_set to notify dependencies.
            // If we remove a transaction with non-empty commit_dep_set, those dependencies will wait
            // forever (deadlock).
            turso_assert!(
                dep_set.is_empty(),
                "remove_tx({tx_id}): commit_dep_set is not empty"
            );
            // Invariant: a committed writer must be findable in
            // `finalized_tx_states` before it leaves `txs`. Other transactions'
            // commit validation (`check_version_conflicts`) and visibility
            // checks (`is_end_visible`) look a tombstone's TxID marker up in
            // `txs` first and `finalized_tx_states` second; a writer absent
            // from both is treated as "no conflict" / "visible", so reordering
            // the insert above after this remove would let a conflicting
            // commit through instead of returning WriteWriteConflict.
            turso_assert!(
                !matches!(tx.state.load(), TransactionState::Committed(_))
                    || tx.write_set.lock().is_empty()
                    || lookup_finalized_tx_state(&self.finalized_tx_states, tx_id).is_some(),
                "committed writer must be visible in finalized_tx_states before leaving txs",
                { "tx_id": tx_id }
            );
            self.txs.remove(&tx_id);
            // The epoch collector of `txs` frees the removed transaction later,
            // often many transactions later. The write set holds a reference to
            // each version chain that the transaction wrote, so free it now. No
            // lookup finds the transaction after the remove above, and only the
            // connection of the transaction reads its write set.
            drop(tx.write_set.lock().take());
            // The read set has a key for each key that the foreign key checks
            // of the transaction probed, so it can be as large.
            tx.shared.read_set.lock().release();
            // For the same reason, free the room of the savepoint stack now. Each
            // savepoint keeps a copy of the database header, so the room for the
            // savepoints of a statement is about 1 KiB.
            drop(std::mem::take(&mut *tx.savepoint_stack.write()));
            if held_checkpoint_read {
                self.blocking_checkpoint_lock.unlock();
            }
            return;
        }
        self.txs.remove(&tx_id);
    }

    #[turso_macros::allocation_site(crate::alloc::MvStoreAllocationSite::FinalizedTxStateInsert)]
    fn insert_finalized_tx_state(
        &self,
        tx_id: TxID,
        commit_ts: u64,
    ) -> Result<(), TryReserveError> {
        self.finalized_tx_states
            .try_insert(tx_id, TransactionState::Committed(commit_ts))?;
        Ok(())
    }

    pub fn register_sequence_allocation(
        &self,
        rules: &dyn crate::schema::ident::IdentRules,
        tx_id: TxID,
        sequence_name: &str,
        sequence_value: i64,
    ) -> Result<()> {
        let Some(tx) = self.txs.get(&tx_id) else {
            return Err(LimboError::NoSuchTransactionID(tx_id.to_string()));
        };
        turso_assert!(
            matches!(
                tx.value().state.load(),
                TransactionState::Active | TransactionState::Preparing(_)
            ),
            "sequence allocation must be registered while the transaction is active or preparing"
        );

        let sequence_name = crate::util::normalize_ident(rules, sequence_name);
        let mut allocations = self.sequence_allocations.lock();
        let tx_allocations = allocations.entry(sequence_name).or_default();
        tx_allocations
            .entry(tx_id)
            .and_modify(|value| *value = (*value).min(sequence_value))
            .or_insert(sequence_value);
        Ok(())
    }

    pub fn set_sequence_watermark(
        &self,
        rules: &dyn crate::schema::ident::IdentRules,
        sequence_name: &str,
        watermark: i64,
    ) {
        let sequence_name = crate::util::normalize_ident(rules, sequence_name);
        self.sequence_watermarks
            .lock()
            .insert(sequence_name, watermark);
    }

    /// Returns the first sequence value that is not safe for cursor scans to pass.
    ///
    /// Readers can safely consume rows with sequence values less than this
    /// watermark. The value is the minimum of the current sequence boundary and
    /// any lower value already allocated by an active transaction.
    pub fn sequence_watermark(
        &self,
        rules: &dyn crate::schema::ident::IdentRules,
        sequence_name: &str,
    ) -> Option<i64> {
        let sequence_name = crate::util::normalize_ident(rules, sequence_name);
        let mut allocations = self.sequence_allocations.lock();
        let mut remove_allocations = false;
        let active_watermark = {
            allocations
                .get_mut(&sequence_name)
                .and_then(|tx_allocations| {
                    tx_allocations.retain(|tx_id, _| {
                        self.txs.get(tx_id).is_some_and(|tx| {
                            matches!(
                                tx.value().state.load(),
                                TransactionState::Active | TransactionState::Preparing(_)
                            )
                        })
                    });
                    let watermark = tx_allocations.values().copied().min();
                    if tx_allocations.is_empty() {
                        remove_allocations = true;
                    }
                    watermark
                })
        };
        if remove_allocations {
            allocations.remove(&sequence_name);
        }
        let current_watermark = self.sequence_watermarks.lock().get(&sequence_name).copied();
        match (current_watermark, active_watermark) {
            (Some(current), Some(active)) => Some(current.min(active)),
            (Some(current), None) => Some(current),
            (None, active) => active,
        }
    }

    fn remove_sequence_allocations(&self, tx_id: TxID) {
        let mut allocations = self.sequence_allocations.lock();
        allocations.retain(|_, tx_allocations| {
            tx_allocations.remove(&tx_id);
            !tx_allocations.is_empty()
        });
    }

    /// Atomically retire a committed tx: clear the connection's mv_tx_id cache
    /// for `db_id`, then remove the tx from `txs`. Pairs the two mutations so
    /// no concurrent observer (or in-flight statement) can see the divergent
    /// `(cache=Some, txs=None)` state — the production-panic shape from
    /// `release_named_savepoint` and `NoSuchTransactionID` read-path errors.
    ///
    /// Order matches `rollback_tx` (cache cleared before `remove_tx`) so the
    /// commit and rollback paths are symmetric.
    ///
    /// Use this anywhere the commit state machine would otherwise call
    /// `remove_tx` directly. Other call sites that don't have a connection
    /// context (e.g. tests poking internal state) keep using `remove_tx`.
    #[spec(requires: self.txs.get(&tx_id).is_none_or(|entry| {
        let tx = entry.value();
        matches!(tx.state.load(), TransactionState::Committed(_))
            && tx.commit_dep_counter.load(Ordering::Acquire) == 0
    }))]
    fn finish_committed_tx(&self, tx_id: TxID, conn: &Connection, db_id: usize) {
        conn.set_mv_tx_for_db(db_id, None);
        self.remove_tx(tx_id);
    }

    fn get_new_transaction_database_header(&self, pager: &Arc<Pager>) -> DatabaseHeader {
        if self.global_header.read().is_none() {
            pager
                .io
                .block(|| pager.maybe_allocate_page1())
                .expect("failed to allocate page1");
            let header = pager
                .io
                .block(|| pager.with_header(|header| *header))
                .expect("failed to read database header");
            // TODO: We initialize header here, maybe this needs more careful handling
            self.global_header.write().replace(header);
            tracing::debug!(
                "get_transaction_database_header create: header={:?}",
                header
            );
            header
        } else {
            let header = self
                .global_header
                .read()
                .expect("global_header should be initialized");
            // The header could be stored, but not persisted yet
            pager
                .io
                .block(|| pager.maybe_allocate_page1())
                .expect("failed to allocate page1");
            tracing::debug!("get_transaction_database_header read: header={:?}", header);
            header
        }
    }

    pub fn get_transaction_database_header(&self, tx_id: &TxID) -> DatabaseHeader {
        let tx = self
            .txs
            .get(tx_id)
            .expect("transaction not found when trying to get header");
        let header = tx.value();
        let header = header.header.read();
        tracing::debug!("get_transaction_database_header read: header={:?}", header);
        *header
    }

    /// Update the cached global header's page size to match a fresh `PRAGMA page_size`.
    ///
    /// `global_header` is captured from the pager during MVCC bootstrap, before any PRAGMA
    /// can run, so it always starts at the default 4 KiB. Subsequent transactions copy from
    /// it, which means a `PRAGMA page_size = N` issued on the connection would otherwise be
    /// invisible to MVCC header lookups even though the pager itself honors `N` for on-disk
    /// page allocation. Only valid before any data has been written; matches the same
    /// precondition `Connection::reset_page_size` enforces via `db.initialized()`.
    pub(crate) fn set_global_page_size(&self, size: PageSize) {
        let mut header = self.global_header.write();
        if let Some(header) = header.as_mut() {
            header.page_size = size;
        }
    }

    pub fn with_header<T, F>(&self, f: F, tx_id: Option<&TxID>) -> Result<T>
    where
        F: Fn(&DatabaseHeader) -> T,
    {
        if let Some(tx_id) = tx_id {
            let tx = self
                .txs
                .get(tx_id)
                .ok_or_else(|| LimboError::NoSuchTransactionID(tx_id.to_string()))?;
            let header = tx.value();
            let header = header.header.read();
            tracing::debug!("with_header read: header={:?}", header);
            Ok(f(&header))
        } else {
            let header = self.global_header.read();
            tracing::debug!("with_header read: header={:?}", header);
            Ok(f(header.as_ref().ok_or_else(|| {
                LimboError::InternalError("global_header not initialized".to_string())
            })?))
        }
    }

    #[cfg(feature = "test_helper")]
    pub fn with_global_header_mut_for_testing<T>(
        &self,
        f: impl Fn(&mut DatabaseHeader) -> T,
    ) -> Result<T> {
        self.with_header_mut(f, None)
    }

    pub(crate) fn with_header_mut<T, F>(&self, f: F, tx_id: Option<&TxID>) -> Result<T>
    where
        F: Fn(&mut DatabaseHeader) -> T,
    {
        if let Some(tx_id) = tx_id {
            let tx = self
                .txs
                .get(tx_id)
                .ok_or_else(|| LimboError::NoSuchTransactionID(tx_id.to_string()))?;
            let header = tx.value();
            let mut header = header.header.write();
            tracing::debug!("with_header_mut read: header={:?}", header);
            let out = f(&mut header);
            // Commit path consults this flag to decide whether a header-only logical-log record
            // is required even when write_set stays empty.
            tx.value().header_dirty.store(true, Ordering::Release);
            Ok(out)
        } else {
            let mut header = self.global_header.write();
            let header = header.as_mut().ok_or_else(|| {
                LimboError::InternalError("global_header not initialized".to_string())
            })?;
            tracing::debug!("with_header_mut write: header={:?}", header);
            Ok(f(header))
        }
    }

    /// Commits a transaction with the specified transaction ID.
    ///
    /// This function commits the changes made within the specified transaction and finalizes the
    /// transaction. Once a transaction has been committed, all changes made within the transaction
    /// are visible to other transactions that access the same data.
    ///
    /// # Arguments
    ///
    /// * `tx_id` - The ID of the transaction to commit.
    pub fn commit_tx(
        self: &Arc<Self>,
        tx_id: TxID,
        connection: &Arc<Connection>,
        db_id: usize,
    ) -> Result<StateMachine<Box<CommitStateMachine<Clock, A>>>> {
        let state = CommitStateMachine::new_boxed(
            CommitState::Initial,
            tx_id,
            self.clone(),
            connection.clone(),
            db_id,
            self.commit_coordinator.clone(),
            self.global_header.clone(),
        )?;
        let state_machine = StateMachine::new(state);
        Ok(state_machine)
    }

    /// Returns true if the transaction can be rolled back (Active or Preparing).
    pub(crate) fn is_tx_rollbackable(&self, tx_id: TxID) -> bool {
        self.txs.get(&tx_id).is_some_and(|tx| {
            matches!(
                tx.value().state.load(),
                TransactionState::Active | TransactionState::Preparing(_)
            )
        })
    }

    /// Rolls back a transaction with the specified ID.
    ///
    /// This function rolls back a transaction with the specified `tx_id` by
    /// discarding any changes made by the transaction.
    ///
    /// # Arguments
    ///
    /// * `tx_id` - The ID of the transaction to abort.
    /// * `db` - The database index this transaction belongs to.
    pub fn rollback_tx(&self, tx_id: TxID, _pager: Arc<Pager>, connection: &Connection, db: usize) {
        self.rollback_tx_inner(tx_id, Some(connection), db);
    }

    #[aristo::intent(
        "Rollback freezes the transaction before transferring its complete write set; every \
         recorded row-version chain is then visited from the transferred storage without cloning \
         or allocating a snapshot.",
        verify = "test",
        id = "rollback_transfers_frozen_write_set"
    )]
    #[spec(
        captures: self.spec_write_set_chains(tx_id) as write_set,
        ensures: !self.store_has_txid_ref(tx_id, &write_set),
    )]
    fn rollback_tx_inner(&self, tx_id: TxID, connection: Option<&Connection>, db: usize) {
        let tx_unlocked = self
            .txs
            .get(&tx_id)
            .expect("transaction should exist in txs map");
        let tx = tx_unlocked.value();
        if let Some(connection) = connection {
            connection.set_mv_tx_for_db(db, None);
        }
        let dirty_stamp = match tx.state.load() {
            TransactionState::Active => None,
            // Commits record dirty keys only for the passive checkpoint.
            TransactionState::Preparing(end_ts) => {
                self.experimental_mvcc_passive_checkpoint.then_some(end_ts)
            }
            other => {
                unreachable!("rollback_tx requires Active or Preparing, got {other:?}")
            }
        };
        // Hekaton Section 3.3: "If it aborted, it forces the dependent transactions
        // to also abort by setting their AbortNow flags."
        let mut dep_set = tx.commit_dep_set.lock();
        let dependents = std::mem::take(&mut *dep_set);
        // a txn cannot depend on itself
        turso_assert!(
            !dependents.contains(&tx_id),
            "rollback_tx: transaction has itself in its own commit_dep_set"
        );
        for dep_tx_id in &dependents {
            if let Some(dep_tx_entry) = self.txs.get(dep_tx_id) {
                let dep_tx = dep_tx_entry.value();
                dep_tx.shared.abort_now.store(true, Ordering::Release);
            }
        }
        tx.state.store(TransactionState::Aborted);
        drop(dep_set);
        tracing::trace!("abort(tx_id={})", tx_id);
        self.unlock_commit_lock_if_held(tx);

        for dep_tx_id in dependents {
            if let Some(dep_tx_entry) = self.txs.get(&dep_tx_id) {
                let dep_tx = dep_tx_entry.value();
                dep_tx.commit_dep_counter.fetch_sub(1, Ordering::AcqRel);
            }
        }

        if self.is_exclusive_tx(&tx_id) {
            self.release_exclusive_tx(&tx_id);
        }

        // Transfer ownership under the lock so we can drop it before taking
        // row-version-chain locks.
        let write_set = tx.write_set.lock().take();
        let mut removed_versions = 0;
        for (rowid, row_versions) in write_set.entries {
            let mut versions = row_versions.write();
            let (removed, restores_rowid) = Self::rollback_version_chain(tx_id, &mut versions);
            removed_versions += removed;
            // Rollback made this row visible again. For example, if rowid 3 is restored,
            // the next INSERT without an explicit rowid must choose 4, not reuse 3.
            if restores_rowid {
                self.bump_rowid_allocator_for_restored_row(&rowid);
            }
            if let Some(end_ts) = dirty_stamp {
                if !versions
                    .iter()
                    .any(Self::version_keeps_checkpoint_dirty_key)
                {
                    self.unmark_checkpoint_dirty_key_if_stamp(&rowid, end_ts);
                }
            }
        }
        self.dec_live_version_count_approx(removed_versions);

        // The loop above emptied the chains but left their slots. A table or index this
        // transaction created never existed for anyone else, and its id is never reused,
        // so nothing would ever reclaim those slots. E.g. a CREATE INDEX that is retried
        // and rolled back over and over would leave one full set of keys per attempt.
        let created_table_ids = std::mem::take(&mut *tx.created_table_ids.lock());
        for table_id in created_table_ids {
            self.drop_created_btree(table_id);
        }

        if let Some(connection) = connection {
            if connection.schema.read().schema_version > connection.db.schema.lock().schema_version
            {
                // Connection made schema changes during tx and rolled back -> revert connection-local schema.
                *connection.schema.write() = connection.db.clone_schema();
                connection.bump_prepare_context_generation();
            }
        }

        let tx = tx_unlocked.value();
        tx.state.store(TransactionState::Terminated);
        tracing::trace!("terminate(tx_id={})", tx_id);
        // Safe to remove here: the rollback loop above acquired the write lock on
        // every row version chain in the write set, clearing all TxID references.
        // Any concurrent reader that held a read lock on one of those chains has
        // already completed its register_commit_dependency call (it runs under the
        // read lock), so no future txs.get() for this tx_id can come from a
        // speculative read path.
        crate::without_allocation_faults!(self.remove_tx(tx_id));
    }

    /// Removes the slots of a table or index created by a transaction that rolled back.
    /// Writers retry when their slot is unlinked, and no other transaction can write to an
    /// object that only existed in the aborted transaction's schema. The index's own map
    /// stays in `index_rows`: open cursors iterate it through `static_iterator_hack!`, which
    /// is only sound while that map lives as long as the store.
    fn drop_created_btree(&self, table_id: MVTableId) {
        if let Some(index) = self.index_rows.get(&table_id) {
            self.bump_index_rows_epoch();
            for entry in index.value().iter() {
                entry.remove();
            }
        }
        let start = RowID::new(table_id, RowKey::Int(i64::MIN));
        let end = RowID::new(table_id, RowKey::Int(i64::MAX));
        for entry in self.rows.range(start..=end) {
            entry.remove();
        }
    }

    #[spec(
        requires: version_chain_well_formed(versions),
        ensures: [
            !chain_has_version_written_by(versions, tx_id),
            version_chain_well_formed(versions),
        ],
    )]
    fn rollback_version_chain(tx_id: u64, versions: &mut RowVersionChain<A>) -> (usize, bool) {
        let before = versions.len();
        let mut restores_rowid = false;
        versions.retain_mut(|version| {
            restores_rowid |= rollback_restores_rowid(tx_id, version);
            if version.begin() == Some(TxTimestampOrID::TxID(tx_id)) {
                return false;
            }
            if version.end() == Some(TxTimestampOrID::TxID(tx_id)) {
                version.set_end(None);
            }
            true
        });
        (before - versions.len(), restores_rowid)
    }

    fn version_keeps_checkpoint_dirty_key(version: &RowVersion) -> bool {
        version.btree_resident
            || matches!(
                version.begin(),
                Some(TxTimestampOrID::Timestamp(_)) | Some(TxTimestampOrID::TxID(_))
            )
            || matches!(
                version.end(),
                Some(TxTimestampOrID::Timestamp(_)) | Some(TxTimestampOrID::TxID(_))
            )
    }

    fn cleanup_dropped_commit(&self, tx_id: TxID, connection: &Connection, db_id: usize) {
        let tx_state = self.txs.get(&tx_id).map(|tx| {
            let tx = tx.value();
            match tx.state.load() {
                TransactionState::Preparing(end_ts) if tx.log_appended.load(Ordering::Acquire) => {
                    tx.state.store(TransactionState::Committed(end_ts));
                    TransactionState::Committed(end_ts)
                }
                state => state,
            }
        });
        match tx_state {
            Some(TransactionState::Active | TransactionState::Preparing(_)) => {
                if self.commit_coordinator.abandon_if_issued(tx_id) {
                    if connection.get_mv_tx_id_for_db(db_id) == Some(tx_id) {
                        connection.set_mv_tx_for_db(db_id, None);
                    }
                    return;
                }
                self.rollback_tx_inner(tx_id, Some(connection), db_id);
            }
            Some(TransactionState::Committed(end_ts)) => {
                // The dropped statement may have been interrupted mid
                // `RewriteLiveVersions`, leaving live row versions (e.g. b-tree
                // tombstones) that still reference this TxID. Finish the rewrite
                // synchronously before removing the tx from `txs`, otherwise later
                // visibility/conflict checks would find versions pointing at a
                // removed TxID (https://github.com/tursodatabase/turso/issues/7477).
                self.rewrite_live_versions_for_committed_tx(tx_id, end_ts);
                if let Some(tx) = self.txs.get(&tx_id) {
                    self.notify_committed_dependents(tx.value());
                    self.unlock_commit_lock_if_held(tx.value());
                    self.publish_committed_tx(tx.value(), end_ts);
                }
                if self.is_exclusive_tx(&tx_id) {
                    self.release_exclusive_tx(&tx_id);
                }
                crate::without_allocation_faults!(
                    self.finish_committed_tx(tx_id, connection, db_id)
                );
            }
            Some(TransactionState::Aborted | TransactionState::Terminated) | None => {
                if connection.get_mv_tx_id_for_db(db_id) == Some(tx_id) {
                    connection.set_mv_tx_for_db(db_id, None);
                }
                if self.is_exclusive_tx(&tx_id) {
                    self.release_exclusive_tx(&tx_id);
                }
            }
        }
    }

    /// Raises `last_committed_tx_ts` to `end_ts` and publishes the transaction's
    /// header as the global header, unless a newer commit already did.
    fn publish_committed_tx(&self, tx: &Transaction<A>, end_ts: u64) {
        let tx_header = *tx.header.read();
        // Hold the header lock across the watermark update and header
        // publish so the guard decision and replacement are serialized.
        let mut global_header = self.global_header.write();
        // Since we assign a commit timestamp and then we drive the commit to completion,
        // it is totally possible for so an older transaction can finish after a newer one.
        // In such case, we should not let older commit to set lower value than previous.
        // This value is used in checkpointing as a watermark boundary, and an incorrect
        // lower value can cause data loss / corruption.
        let last_committed_ts = self
            .last_committed_tx_ts
            .fetch_max(end_ts, Ordering::AcqRel);
        if last_committed_ts <= end_ts {
            global_header.replace(tx_header);
        }
    }

    fn notify_committed_dependents(&self, tx: &Transaction<A>) {
        let dependents = std::mem::take(&mut *tx.commit_dep_set.lock());
        for dep_tx_id in dependents {
            if let Some(dep_tx_entry) = self.txs.get(&dep_tx_id) {
                dep_tx_entry
                    .value()
                    .commit_dep_counter
                    .fetch_sub(1, Ordering::AcqRel);
            }
        }
    }

    /// Rewrite every live row version in `tx_id`'s write set that still
    /// references the TxID to the committed timestamp `end_ts`.
    ///
    /// Synchronous (unchunked) counterpart of `step_rewrite_live_versions`:
    /// a commit statement dropped mid-`RewriteLiveVersions` must finish
    /// publishing its timestamps before the tx is removed from `txs`, so no
    /// row version is left referencing a TxID that no longer resolves.
    #[spec(ensures: !self.store_has_txid_ref(tx_id, &self.spec_write_set_chains(tx_id)))]
    fn rewrite_live_versions_for_committed_tx(&self, tx_id: TxID, end_ts: u64) {
        let Some(tx_entry) = self.txs.get(&tx_id) else {
            return;
        };
        turso_assert!(
            matches!(tx_entry.value().state.load(), TransactionState::Committed(ts) if ts == end_ts),
            "rewrite_live_versions_for_committed_tx requires a committed transaction state"
        );
        let write_set = tx_entry.value().write_set.lock();
        for (_id, row_versions) in write_set.iter() {
            let mut row_versions = row_versions.write();
            for row_version in row_versions.iter_mut() {
                row_version.rewrite_txid_to_timestamp(tx_id, end_ts);
            }
        }
    }

    fn unlock_commit_lock_if_held(&self, tx: &Transaction<A>) {
        if tx.pager_commit_lock_held.swap(false, Ordering::AcqRel) {
            self.commit_coordinator.unlock_pager_commit_lock();
        }
    }

    /// Begin a savepoint for the transaction.
    /// This should be called at the start of a statement in an interactive transaction.
    pub(crate) fn begin_savepoint(&self, tx_id: TxID) {
        let tx = self
            .txs
            .get(&tx_id)
            .unwrap_or_else(|| panic!("Transaction {tx_id} not found while beginning savepoint"));
        tx.value().begin_savepoint();
    }

    /// Begin a user-visible named savepoint inside an existing transaction.
    ///
    /// `starts_transaction` is true when the savepoint was opened in autocommit mode and therefore
    /// releasing the root savepoint should commit the transaction.
    pub(crate) fn begin_named_savepoint(
        &self,
        tx_id: TxID,
        name: String,
        starts_transaction: bool,
        deferred_fk_violations: DeferredFkViolations,
    ) {
        let tx = self.txs.get(&tx_id).unwrap_or_else(|| {
            panic!("Transaction {tx_id} not found while beginning named savepoint")
        });
        tx.value()
            .begin_named_savepoint(name, starts_transaction, deferred_fk_violations);
    }

    /// Release the newest savepoint for the transaction.
    /// This should be called when a statement completes successfully.
    /// Silently returns if the transaction doesn't exist (e.g., already committed).
    pub(crate) fn release_savepoint(&self, tx_id: TxID) {
        if let Some(tx) = self.txs.get(&tx_id) {
            tx.value().release_savepoint();
        }
        // If transaction doesn't exist, it was already committed - nothing to release
    }

    /// Releases a named savepoint and nested savepoints above it.
    ///
    /// Returns `SavepointResult::Commit` when releasing the root savepoint should commit the
    /// transaction.
    pub(crate) fn release_named_savepoint(
        &self,
        tx_id: TxID,
        name: &str,
    ) -> Result<SavepointResult> {
        let tx = self
            .txs
            .get(&tx_id)
            .unwrap_or_else(|| panic!("Transaction {tx_id} not found while releasing savepoint"));
        Ok(tx.value().release_named_savepoint(name))
    }

    /// Number of distinct rows in the transaction's write set, or None when
    /// the transaction no longer exists. Only the owning connection writes
    /// the set, so comparing two reads from that connection is race-free.
    pub(crate) fn tx_write_set_len(&self, tx_id: TxID) -> Option<usize> {
        Some(self.txs.get(&tx_id)?.value().write_set.lock().len())
    }

    /// What the transaction looks like now, or None when the store no longer tracks it.
    pub fn tx_snapshot(&self, tx_id: TxID) -> Option<TxSnapshot> {
        let tx = self.txs.get(&tx_id)?;
        let tx = tx.value();
        Some(TxSnapshot {
            state: tx.state.load(),
            begin_ts: tx.begin_ts,
            commit_dep_count: tx.commit_dep_counter.load(Ordering::Acquire),
            abort_now: tx.shared.abort_now.load(Ordering::Acquire),
            log_appended: tx.log_appended.load(Ordering::Acquire),
        })
    }

    /// How far commits and checkpoints of this store have come.
    pub fn watermarks(&self) -> Watermarks {
        Watermarks {
            last_committed_tx_ts: self.last_committed_tx_ts.load(Ordering::SeqCst),
            durable_txid_max: self.durable_txid_max.load(Ordering::SeqCst),
        }
    }

    /// Rolls back a savepoint within a transaction.
    /// Returns true if a savepoint was rolled back, false if no savepoint was active.
    pub(crate) fn rollback_first_savepoint(&self, tx_id: u64) -> Result<bool> {
        let tx = self.txs.get(&tx_id).unwrap_or_else(|| {
            panic!("Transaction {tx_id} not found while rolling back savepoint")
        });

        let tx = tx.value();
        let savepoint = tx.pop_statement_savepoint();

        if let Some(savepoint) = savepoint {
            self.rollback_savepoint_changes(tx_id, savepoint);
            Ok(true)
        } else {
            tracing::debug!(
                "rollback_savepoint(tx_id={}): no savepoint was active",
                tx_id
            );
            Ok(false)
        }
    }

    /// Rolls back to the newest matching named savepoint while keeping that savepoint active.
    ///
    /// Returns the deferred FK snapshot stored on the named savepoint, or `None` if no matching
    /// savepoint exists.
    pub(crate) fn rollback_to_named_savepoint(
        &self,
        tx_id: TxID,
        name: &str,
    ) -> Result<Option<DeferredFkViolations>> {
        let tx = self.txs.get(&tx_id).unwrap_or_else(|| {
            panic!("Transaction {tx_id} not found while rolling back named savepoint")
        });
        let Some(SavepointRollbackResult {
            rolledback_savepoints,
            deferred_fk_violations,
        }) = tx.value().rollback_to_named_savepoint(name)
        else {
            return Ok(None);
        };

        for savepoint in rolledback_savepoints.into_iter().rev() {
            self.rollback_savepoint_changes(tx_id, savepoint);
        }

        Ok(Some(deferred_fk_violations))
    }

    fn rollback_savepoint_changes(&self, tx_id: TxID, savepoint: Savepoint) {
        let Savepoint {
            header,
            header_dirty,
            created_table_versions,
            created_index_versions,
            deleted_table_versions,
            deleted_index_versions,
            write_set_len_at_begin,
            ..
        } = savepoint;

        tracing::debug!(
            "rollback_savepoint(tx_id={}, created_table={}, created_index={}, deleted_table={}, deleted_index={})",
            tx_id,
            created_table_versions.len(),
            created_index_versions.len(),
            deleted_table_versions.len(),
            deleted_index_versions.len()
        );

        let undoes_table_versions =
            !created_table_versions.is_empty() || !deleted_table_versions.is_empty();
        let undoes_index_versions =
            !created_index_versions.is_empty() || !deleted_index_versions.is_empty();

        for (rowid, version_id) in created_table_versions {
            let mut restored_rowid = false;
            if let Some(entry) = self.rows.get(&rowid) {
                let mut versions = entry.value().write();
                let before = versions.len();
                restored_rowid = versions
                    .iter()
                    .any(|rv| rv.id == version_id && rollback_restores_rowid(tx_id, rv));
                versions.retain(|rv| rv.id != version_id);
                self.dec_live_version_count_approx(before - versions.len());
                tracing::debug!(
                    "rollback_savepoint: removed table version(table_id={}, row_id={}, version_id={})",
                    rowid.table_id,
                    rowid.row_id,
                    version_id
                );
            }
            if restored_rowid {
                self.bump_rowid_allocator_for_restored_row(&rowid);
            }
        }

        for ((table_id, key), version_id) in created_index_versions {
            if let Some(index) = self.index_rows.get(&table_id) {
                if let Some(entry) = index.value().get(&key) {
                    let mut versions = entry.value().write();
                    let before = versions.len();
                    versions.retain(|rv| rv.id != version_id);
                    self.dec_live_version_count_approx(before - versions.len());
                    tracing::debug!(
                        "rollback_savepoint: removed index version(table_id={}, version_id={})",
                        table_id,
                        version_id
                    );
                }
            }
        }

        for (rowid, version_id) in deleted_table_versions {
            let mut restored_rowid = false;
            if let Some(entry) = self.rows.get(&rowid) {
                let mut versions = entry.value().write();
                for rv in versions.iter_mut() {
                    if rv.id == version_id {
                        restored_rowid = rollback_restores_rowid(tx_id, rv);
                        rv.set_end(None);
                        tracing::debug!(
                            "rollback_savepoint: restored table version(table_id={}, row_id={}, version_id={})",
                            rowid.table_id,
                            rowid.row_id,
                            version_id
                        );
                        break;
                    }
                }
            }
            if restored_rowid {
                self.bump_rowid_allocator_for_restored_row(&rowid);
            }
        }

        for ((table_id, key), version_id) in deleted_index_versions {
            if let Some(index) = self.index_rows.get(&table_id) {
                if let Some(entry) = index.value().get(&key) {
                    let mut versions = entry.value().write();
                    for rv in versions.iter_mut() {
                        if rv.id == version_id {
                            rv.set_end(None);
                            tracing::debug!(
                                "rollback_savepoint: restored index version(table_id={}, version_id={})",
                                table_id,
                                version_id
                            );
                            break;
                        }
                    }
                }
            }
        }
        if undoes_table_versions {
            self.bump_table_rows_epoch();
        }
        if undoes_index_versions {
            self.bump_index_rows_epoch();
        }

        let tx = self
            .txs
            .get(&tx_id)
            .unwrap_or_else(|| panic!("Transaction {tx_id} not found while restoring savepoint"));
        if undoes_table_versions || undoes_index_versions {
            tx.value().note_write();
        }
        let tx = tx.value();
        Self::remove_rolled_back_chains_from_write_set(tx, write_set_len_at_begin);
        *tx.header.write() = header;
        tx.header_dirty.store(header_dirty, Ordering::Release);
    }

    // Rollback can make an old integer rowid visible again without going through INSERT.
    // For example, rowid 3 may exist in the B-tree, then a transaction deletes it.
    // Until rollback, that transaction sees rowid 3 as gone and may initialize the
    // allocator from rowid 2. Bump the allocator so the next automatic rowid allocation
    // returns 4, not 3.
    fn bump_rowid_allocator_for_restored_row(&self, rowid: &RowID) {
        if let RowKey::Int(restored_rowid) = &rowid.row_id {
            self.get_rowid_allocator(&rowid.table_id)
                .insert_row_id_maybe_update(*restored_rowid);
        }
    }

    /// Removes the chains that a rolled-back savepoint added to the write set. The
    /// rollback removed the versions that the savepoint created and restored the
    /// versions that it deleted, so these chains no longer have a version of the
    /// transaction. Chains that the transaction wrote before the savepoint began
    /// stay in the write set, even if the savepoint wrote to them again.
    fn remove_rolled_back_chains_from_write_set(
        tx: &Transaction<A>,
        write_set_len_at_begin: usize,
    ) {
        let mut write_set = tx.write_set.lock();
        turso_assert!(
            write_set.len() >= write_set_len_at_begin,
            "write set is shorter than when the rolled-back savepoint began",
            {
                "tx_id": tx.tx_id,
                "write_set_len": write_set.len(),
                "write_set_len_at_begin": write_set_len_at_begin
            }
        );
        for (id, row_versions) in &write_set.entries[write_set_len_at_begin..] {
            turso_assert!(
                !chain_has_version_written_by(&row_versions.read(), tx.tx_id),
                "savepoint rollback left a version of the transaction in a chain that the savepoint added",
                { "tx_id": tx.tx_id, "table_id": id.table_id }
            );
        }
        write_set.entries.truncate(write_set_len_at_begin);
    }

    /// Returns true if the given transaction is the exclusive transaction.
    #[inline]
    pub fn is_exclusive_tx(&self, tx_id: &TxID) -> bool {
        self.exclusive_tx.load(Ordering::Acquire) == *tx_id
    }

    /// Returns true if there is an exclusive transaction ongoing.
    #[inline]
    fn has_exclusive_tx(&self) -> bool {
        self.exclusive_tx.load(Ordering::Acquire) != NO_EXCLUSIVE_TX
    }

    /// Returns true if the exclusive transaction is committing a schema cookie other than
    /// `global_schema_cookie`, and has already taken its commit timestamp.
    fn exclusive_tx_has_unpublished_schema_cookie(&self, global_schema_cookie: u32) -> bool {
        let Some(entry) = self.txs.get(&self.exclusive_tx.load(Ordering::Acquire)) else {
            return false;
        };
        let tx = entry.value();
        matches!(tx.state.load(), TransactionState::Preparing(_))
            && tx.header_dirty.load(Ordering::Acquire)
            && tx.header.read().schema_cookie.get() != global_schema_cookie
    }

    /// Whether a transaction other than `tx_id` is `Preparing` (it will eventually
    /// commit), or is `Committed` after `tx_id`'s begin timestamp but may not have
    /// raised `last_committed_tx_ts` yet.
    fn has_committing_tx_other_than(&self, tx_id: TxID) -> bool {
        let begin_ts = self.txs.get(&tx_id).map(|tx| tx.value().begin_ts);
        self.txs.iter().any(|entry| {
            *entry.key() != tx_id
                && match entry.value().state.load() {
                    TransactionState::Preparing(_) => true,
                    TransactionState::Committed(end_ts) => {
                        begin_ts.is_some_and(|begin_ts| end_ts > begin_ts)
                    }
                    _ => false,
                }
        })
    }

    /// Acquires the exclusive transaction lock to the given transaction ID.
    fn acquire_exclusive_tx(
        &self,
        tx_id: &TxID,
        yield_context: Option<&YieldContext>,
    ) -> Result<()> {
        #[cfg(not(any(test, injected_yields)))]
        let _ = yield_context;
        if self.exclusive_tx.load(Ordering::Acquire) == *tx_id {
            // Re-entrant upgrade attempt for the same transaction.
            return Ok(());
        }
        // if some other transaction is preparing, or committed after our begin_ts, then we
        // cannot let this tx continue
        if self.has_committing_tx_other_than(*tx_id) {
            return Err(LimboError::Busy);
        }
        // after we acquired begin_ts, we will check if some other txn committed in the meantime.
        // If so, no point in letting this txn to progress as it's begin_ts is less than
        // other txn's commit ts.
        // do note that this is an optimistic / early check. We need to check this again after this
        // txn gets exclusive txn status. check below after the CAS
        if let Some(tx) = self.txs.get(tx_id) {
            let tx = tx.value();
            if tx.begin_ts < self.last_committed_tx_ts.load(Ordering::Acquire) {
                // Another transaction committed after this transaction's begin timestamp, do not allow exclusive lock.
                // This mimics regular (non-CONCURRENT) sqlite transaction behavior.
                return Err(LimboError::Busy);
            }
        }
        #[cfg(any(test, injected_yields))]
        if let Some(yield_context) = yield_context {
            if yield_context.injector.as_ref().is_some_and(|injector| {
                injector.should_yield(
                    yield_context.instance_id,
                    yield_context.selection_key,
                    ExclusiveTxYieldPoint::AfterTimestampCheckBeforeCas.point(),
                )
            }) {
                tracing::debug!(
                    tx_id,
                    "injected exclusive acquisition interleaving before CAS"
                );
            }
        }
        match self.exclusive_tx.compare_exchange(
            NO_EXCLUSIVE_TX,
            *tx_id,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => {
                // A COMMIT looks for an exclusive transaction and becomes
                // Preparing while it holds the clock lock. It can have looked
                // before the CAS, and still be Active. Take the lock once: that
                // COMMIT is then Preparing, so the check below sees it, and
                // each later COMMIT sees this exclusive transaction.
                self.clock.get_timestamp(|_| {});

                if self.has_committing_tx_other_than(*tx_id) {
                    self.release_exclusive_tx(tx_id);
                    return Err(LimboError::Busy);
                }
                // we will check again, if some other txn committed in the meantime.
                // we did this check previously too, but we will have to do this again.
                // consider this timeline of events:
                //
                // t0 - no txn is preparing, and last_committed_ts is smaller than begin_ts
                //      we proceed to do CAS
                // t1 - we are yet to do CAS, but another txn comes in, goes into
                //      preparing state, and commits with commit_ts greater than our begin_ts
                // t3 - we proceed with CAS and get exclusive txn status
                //
                // at this point, we have got exclusive txn but last_committed_tx_ts is greater than
                // our begin_ts, violating the isolation guarantee.
                //
                // we want to prevent this. so we acquire the exclusive txn and then check again.
                // we can also be sure that once we get the exclusive txn status, no other txn can sneak in and commit,
                // because to commit, we make sure that there is no other exclusive txn. Check
                // `CommitState::Initial`.
                if let Some(tx) = self.txs.get(tx_id) {
                    let tx = tx.value();
                    if tx.begin_ts < self.last_committed_tx_ts.load(Ordering::Acquire) {
                        self.release_exclusive_tx(tx_id);
                        return Err(LimboError::Busy);
                    }
                }
                Ok(())
            }
            Err(_) => {
                // Another transaction already holds the exclusive lock
                Err(LimboError::Busy)
            }
        }
    }

    /// Release the exclusive transaction lock if held by the this transaction.
    fn release_exclusive_tx(&self, tx_id: &TxID) {
        tracing::trace!("release_exclusive_tx(tx_id={})", tx_id);
        let prev = self.exclusive_tx.swap(NO_EXCLUSIVE_TX, Ordering::Release);
        turso_assert_eq!(prev, *tx_id, "exclusive lock released by wrong tx", { "expected_tx_id": *tx_id, "actual_tx_id": prev });
    }

    /// Generates next unique transaction id
    fn get_tx_id(&self) -> u64 {
        self.tx_ids.fetch_add(1, Ordering::SeqCst)
    }

    /// Generates next unique version ID for RowVersion tracking.
    fn get_version_id(&self) -> u64 {
        self.version_id_counter.fetch_add(1, Ordering::SeqCst)
    }

    /// Generate a commit timestamp and call `f` with it while the clock
    /// lock is held, atomically publishing the timestamp before release.
    /// See [`crate::mvcc::clock::MvccClock`] for the full explanation.
    fn get_commit_timestamp<F: FnOnce(u64)>(&self, f: F) -> u64 {
        self.clock.get_timestamp(f)
    }

    /// Snapshot timestamp for a checkpoint, clamped below any in-flight (`Preparing`)
    /// commit. The published durable boundary (`durable_txid_max_new`) derives from this.
    /// `last_committed_tx_ts` is a `fetch_max` high-water mark, so a transaction that
    /// already assigned a *lower* `end_ts` and is still `Preparing` can sit below it; the
    /// checkpoint would skip that transaction (not yet `Committed`) yet publish a boundary
    /// above its `end_ts`, and a crash after it finalizes would discard its log frame
    /// (`commit_ts <= boundary`) even though it was never written to the B-tree — silent
    /// data loss. Clamping below the lowest `Preparing` end_ts prevents the straddle.
    ///
    /// Computed while holding the clock lock (via `get_timestamp`) so a transaction
    /// mid-(end_ts assignment + `Preparing` publish, which happen together under that
    /// lock) cannot be missed by the scan. Active transactions need no clamp: their future
    /// `end_ts` is drawn from the monotonic clock and is therefore `> snapshot_ts`.
    pub fn checkpoint_snapshot_ts(&self) -> u64 {
        let mut snapshot_ts = 0;
        self.clock.get_timestamp(|_now| {
            let last_committed = self.last_committed_tx_ts.load(Ordering::Acquire);
            let inflight_floor = self
                .txs
                .iter()
                .filter_map(|entry| match entry.value().state.load() {
                    TransactionState::Preparing(ts) => Some(ts),
                    _ => None,
                })
                .min()
                .unwrap_or(u64::MAX);
            snapshot_ts = last_committed.min(inflight_floor.saturating_sub(1));
        });
        snapshot_ts
    }

    fn mark_checkpoint_dirty_key(&self, key: &RowID, stamp: u64) -> Result<(), TryReserveError> {
        let dirty_keys = self.checkpoint_dirty_keys_for(key);
        loop {
            let entry = dirty_keys.try_get_or_insert(key.clone(), AtomicU64::new(stamp))?;
            entry.value().fetch_max(stamp, Ordering::AcqRel);
            fence(Ordering::SeqCst);
            if !entry.is_removed() {
                return Ok(());
            }
        }
    }

    fn unmark_checkpoint_dirty_key(&self, key: &RowID) -> Option<u64> {
        let entry = self.checkpoint_dirty_keys_for(key).remove(key)?;
        fence(Ordering::SeqCst);
        Some(entry.value().load(Ordering::Acquire))
    }

    fn unmark_checkpoint_dirty_key_if_stamp(&self, key: &RowID, stamp: u64) {
        let Some(actual) = self.unmark_checkpoint_dirty_key(key) else {
            return;
        };
        if actual == stamp {
            return;
        }
        if self.mark_checkpoint_dirty_key(key, actual).is_err() {
            self.require_checkpoint_full_scan(actual);
        }
    }

    fn checkpoint_dirty_keys_for(
        &self,
        key: &RowID,
    ) -> &SkipMap<RowID, AtomicU64, BasicComparator, A> {
        match key.row_id {
            RowKey::Int(_) => &self.checkpoint_dirty_table_keys,
            RowKey::Record(_) => &self.checkpoint_dirty_index_keys,
        }
    }

    fn mark_tx_write_set_dirty(
        &self,
        tx: &Transaction<A>,
        stamp: u64,
        from: usize,
        limit: usize,
    ) -> Result<(usize, usize), TryReserveError> {
        let write_set = tx.write_set.lock();
        let total = write_set.entries.len();
        let end = total.min(from.saturating_add(limit));
        for (key, _) in &write_set.entries[from..end] {
            self.mark_checkpoint_dirty_key(key, stamp)?;
        }
        Ok((end, total))
    }

    fn checkpoint_full_scan_generation(&self) -> Option<std::num::NonZeroU64> {
        std::num::NonZeroU64::new(self.checkpoint_full_scan_generation.load(Ordering::Acquire))
    }

    fn require_checkpoint_full_scan(&self, lost_stamp: u64) {
        self.checkpoint_full_scan_min_snapshot_ts
            .fetch_max(lost_stamp, Ordering::AcqRel);
        self.checkpoint_full_scan_generation
            .fetch_add(1, Ordering::AcqRel);
    }

    fn clear_checkpoint_full_scan(&self, generation: std::num::NonZeroU64, snapshot_ts: u64) {
        if snapshot_ts
            < self
                .checkpoint_full_scan_min_snapshot_ts
                .load(Ordering::Acquire)
        {
            return;
        }
        let _ = self.checkpoint_full_scan_generation.compare_exchange(
            generation.get(),
            0,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    pub(crate) fn uses_passive_checkpoint(&self) -> bool {
        self.experimental_mvcc_passive_checkpoint
    }

    /// Try to enter the passive publish window. Returns false if another publish is in flight.
    fn try_begin_passive_publish_window(&self) -> bool {
        debug_assert!(self.experimental_mvcc_passive_checkpoint);
        self.checkpoint_publish_in_progress
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// Release the passive publish drain bit after a successful or failed publish attempt.
    fn end_passive_publish_window(&self) {
        self.checkpoint_publish_in_progress
            .store(false, Ordering::Release);
    }

    pub(crate) fn schema_generation(&self) -> u64 {
        self.schema_generation.load(Ordering::Acquire)
    }

    fn bump_schema_generation(&self) {
        self.schema_generation.fetch_add(1, Ordering::Release);
    }

    /// Compute the low-water mark: the minimum begin_ts of all active or
    /// preparing transactions. Returns u64::MAX if no transactions are active.
    /// Used by GC to determine which row versions are safe to reclaim.
    pub fn compute_lwm(&self) -> u64 {
        self.txs
            .iter()
            .filter_map(|entry| {
                let tx = entry.value();
                match tx.state.load() {
                    TransactionState::Active | TransactionState::Preparing(_) => Some(tx.begin_ts),
                    _ => None,
                }
            })
            .min()
            .unwrap_or(u64::MAX)
    }

    /// Default `mvcc_gc_threshold`: run an incremental GC pass roughly every
    /// this many newly inserted versions. Small enough that steady-state
    /// memory stays bounded under heavy short-txn concurrency, large enough
    /// that small workloads (and most unit tests) never trigger a pass.
    pub const DEFAULT_GC_VERSION_THRESHOLD: i64 = 16 * 1024;

    /// Upper bound on table-row chains scanned by one inline `gc_incremental`
    /// pass on the commit path. Keeps a pass cheap (sub-millisecond) so it
    /// doesn't noticeably slow the committing connection; steady state relies
    /// on frequent passes resuming via `gc_table_cursor`.
    pub const MAX_CHAINS_PER_GC: usize = 4096;

    /// Current approximate live row-version count. Heuristic only (see the
    /// `live_version_count_approx` field) — never use for correctness decisions.
    pub fn live_version_count_approx(&self) -> usize {
        self.live_version_count_approx.load(Ordering::Relaxed)
    }

    /// Debug SkipMap / GC counters. Walks every chain; not for hot paths.
    pub fn debug_gc_snapshot(&self) -> GcDebugSnapshot {
        let mut rows_empty_slots = 0;
        let mut rows_versions = 0;
        for entry in self.rows.iter() {
            let n = entry.value().read().len();
            rows_versions += n;
            if n == 0 {
                rows_empty_slots += 1;
            }
        }

        let mut index_slots = 0;
        let mut index_empty_slots = 0;
        let mut index_versions = 0;
        for index in self.index_rows.iter() {
            for entry in index.value().iter() {
                index_slots += 1;
                let n = entry.value().read().len();
                index_versions += n;
                if n == 0 {
                    index_empty_slots += 1;
                }
            }
        }

        GcDebugSnapshot {
            rows_slots: self.rows.len(),
            rows_empty_slots,
            rows_versions,
            index_slots,
            index_empty_slots,
            index_versions,
            live_version_count_approx: self.live_version_count_approx(),
            live_versions_at_last_gc: self.live_versions_at_last_gc.load(Ordering::Relaxed),
            lwm: self.compute_lwm(),
            durable_txid_max: self.durable_txid_max.load(Ordering::SeqCst),
            logical_log_offset: self.logical_log_offset(),
            logical_log_size: self.get_logical_log_file().size().unwrap_or(0),
            active_txs: self.txs.len(),
            finalized_tx_states: self.finalized_tx_states.len(),
            table_sweep_unfinished: self.gc_table_cursor.lock().is_some(),
            index_sweep_unfinished: self.gc_index_cursor.lock().is_some(),
            min_reader_mark: self.compute_min_reader_mark(),
            backfill_floor: *self.backfill_floor.read(),
        }
    }

    /// Saturating decrement of the live-version heuristic. The counter is
    /// approximate, so clamp at zero rather than risk an underflow wrap that
    /// would make `should_gc` fire on every commit.
    fn dec_live_version_count_approx(&self, n: usize) {
        if n == 0 {
            return;
        }
        let mut current = self.live_version_count_approx.load(Ordering::Relaxed);
        loop {
            let next = current.saturating_sub(n);
            match self.live_version_count_approx.compare_exchange_weak(
                current,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => current = actual,
            }
        }
    }

    /// Set the inline-GC trigger threshold (growth in live versions since the
    /// last GC pass). Negative disables inline GC. Mirrors
    /// `set_checkpoint_threshold`; wired to the `mvcc_gc_threshold` PRAGMA.
    pub fn set_gc_threshold(&self, threshold: i64) {
        self.gc_version_threshold
            .store(threshold, Ordering::Relaxed);
    }

    pub fn gc_threshold(&self) -> i64 {
        self.gc_version_threshold.load(Ordering::Relaxed)
    }

    pub(crate) fn set_group_commit_enabled(&self, enabled: bool) {
        self.commit_coordinator.set_group_commit_enabled(enabled);
    }

    pub(crate) fn group_commit_enabled(&self) -> bool {
        self.commit_coordinator.group_commit_enabled()
    }

    /// Number of commit records that the last group commit wrote together.
    #[cfg(any(test, feature = "test_helper"))]
    pub fn last_group_commit_size(&self) -> usize {
        self.commit_coordinator.last_group_size()
    }

    /// Takes the lock that a commit holds while it writes the logical log, so
    /// that commits started meanwhile wait for it. Returns false if it is
    /// already held.
    #[cfg(any(test, feature = "test_helper"))]
    pub fn lock_commits_for_testing(&self) -> bool {
        self.commit_coordinator.pager_commit_lock.write()
    }

    /// Releases the lock taken by [`Self::lock_commits_for_testing`] and wakes
    /// the commits that wait for it.
    #[cfg(any(test, feature = "test_helper"))]
    pub fn unlock_commits_for_testing(&self) {
        self.commit_coordinator.unlock_pager_commit_lock();
    }

    /// Number of commits that wait for the commit lock.
    #[cfg(any(test, feature = "test_helper"))]
    pub fn waiting_commit_count_for_testing(&self) -> usize {
        self.commit_coordinator.parked_tickets().len()
    }

    /// Number of times commits ran the step that waits for the commit lock.
    #[cfg(any(test, feature = "test_helper"))]
    pub fn commit_wait_count_for_testing(&self) -> usize {
        self.commit_coordinator.park_calls()
    }

    /// Makes GC treat every transaction up to `tx_id` as written to the WAL by
    /// a checkpoint, whether a checkpoint wrote it or not.
    #[cfg(feature = "test_helper")]
    pub fn set_durable_txid_max_for_testing(&self, tx_id: u64) {
        self.durable_txid_max.store(tx_id, Ordering::SeqCst);
    }

    /// Moves `tx_id` to Preparing with a new commit timestamp, as if its
    /// commit had started and not finished.
    #[cfg(feature = "test_helper")]
    pub fn start_commit_for_testing(&self, tx_id: TxID) {
        self.get_commit_timestamp(|ts| {
            self.txs
                .get(&tx_id)
                .expect("the transaction is active")
                .value()
                .state
                .store(TransactionState::Preparing(ts));
        });
    }

    /// The number of entries in the write set of transaction `tx_id`, and the
    /// number of distinct version chains that they point to.
    #[cfg(feature = "test_helper")]
    pub fn write_set_counts_for_testing(&self, tx_id: TxID) -> (usize, usize) {
        let tx = self.txs.get(&tx_id).expect("transaction should exist");
        let write_set = tx.value().write_set.lock();
        let distinct_chains: HashSet<usize> = write_set
            .iter()
            .map(|(_, row_versions)| Arc::as_ptr(row_versions) as usize)
            .collect();
        (write_set.len(), distinct_chains.len())
    }

    /// Whether an incremental GC pass should run now: inline GC is enabled
    /// (threshold >= 0) and `live_version_count_approx` has grown past the threshold
    /// since the last pass. Heuristic — drift only changes GC frequency.
    pub fn should_gc(&self) -> bool {
        let threshold = self.gc_version_threshold.load(Ordering::Relaxed);
        if threshold < 0 {
            return false;
        }
        let current = self.live_version_count_approx.load(Ordering::Relaxed);
        let at_last = self.live_versions_at_last_gc.load(Ordering::Relaxed);
        current.saturating_sub(at_last) >= threshold as usize
    }

    /// Sample the GC low-water mark under the clock lock.
    ///
    /// `begin_tx` publishes into `txs` under that same lock, so a sample taken
    /// here cannot miss a transaction mid-publish. Call this *before* taking
    /// any version-chain write lock. Taking the clock while holding a chain
    /// lock deadlocks against Passive publish (`clock` then `versions.write()`).
    fn sample_gc_lwm(&self) -> u64 {
        let mut lwm = u64::MAX;
        self.clock.get_timestamp(|_| {
            lwm = self.compute_lwm();
        });
        lwm
    }

    /// Apply the chain rules with a previously sampled LWM.
    ///
    /// Caller must already hold the chain write lock and must have sampled
    /// `lwm` via [`Self::sample_gc_lwm`] (or an equivalent clock-ordered read)
    /// without holding that lock. An `lwm` of `u64::MAX` is checked again
    /// against the open transactions, because a reader may have begun after
    /// the sample.
    #[spec(requires: lwm == u64::MAX || lwm <= self.compute_lwm())]
    fn gc_chain_now(
        &self,
        versions: &mut RowVersionChain<A>,
        lwm: u64,
        ckpt_max: u64,
        min_reader_mark: WalPos,
    ) -> usize {
        let lwm = if lwm == u64::MAX {
            self.compute_lwm()
        } else {
            lwm
        };
        Self::gc_version_chain(
            versions,
            lwm,
            ckpt_max,
            self.experimental_mvcc_passive_checkpoint,
            min_reader_mark,
        )
    }

    /// Garbage-collects row versions that are invisible to all active transactions.
    /// Uses the low-water mark (LWM) to determine reclaimability in O(1) per version.
    /// Covers both table rows (`self.rows`) and index rows (`self.index_rows`).
    /// Returns the number of removed versions.
    pub fn drop_unused_row_versions(&self) -> usize {
        self.drop_unused_row_versions_inner(false, WalPos::STAGED)
    }

    /// Drop old versions and empty SkipMap slots, including the latest copy of each
    /// row once the B-tree has it (Rule 3). Passive Finalize uses this.
    /// `reader_mark_floor` should include pager-held readers, not only `txs`.
    pub fn drop_unused_row_versions_unlink_empty_at(&self, reader_mark_floor: WalPos) -> usize {
        self.drop_unused_row_versions_inner(true, reader_mark_floor)
    }

    /// Incremental GC on the commit path: reclaim up to `max_chains` table chains
    /// (resuming via `gc_table_cursor`). Truncate mode unlinks empty SkipMap slots;
    /// Passive leaves them for Finalize `unlink_empty`. Skips `finalized_tx_states`
    /// pruning (checkpoint still does that).
    pub fn gc_incremental(&self, max_chains: usize) -> usize {
        // Truncate checkpoints hold the write side for the whole pass; pin a read
        // guard so inline GC cannot race them. Passive checkpoints use the publish
        // drain bit instead, so skip the lifetime-style pin here.
        let _ckpt_guard = if self.experimental_mvcc_passive_checkpoint {
            None
        } else if self.blocking_checkpoint_lock.read() {
            struct CheckpointReadGuard<'a>(&'a TursoRwLock);
            impl Drop for CheckpointReadGuard<'_> {
                fn drop(&mut self) {
                    self.0.unlock();
                }
            }
            Some(CheckpointReadGuard(&self.blocking_checkpoint_lock))
        } else {
            return 0;
        };

        // Single-flight: only one inline GC pass runs at a time across all
        // connections (see `gc_in_progress`). Losing the race is a no-op — the
        // growth that triggered this commit's `should_gc` will retrigger soon,
        // or the in-flight pass already covers the same chains. The RAII guard
        // releases the gate even if the body panics, so a stuck flag can never
        // wedge GC for the lifetime of the store.
        if self
            .gc_in_progress
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return 0;
        }
        struct GcGate<'a>(&'a AtomicBool);
        impl Drop for GcGate<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _gate = GcGate(&self.gc_in_progress);

        let passive = self.experimental_mvcc_passive_checkpoint;
        let lwm = self.sample_gc_lwm();

        // Short-circuit when a long-running transaction has pinned the LWM at
        // the same value since the last pass: nothing newly reclaimable can
        // exist below it (any version superseded since then ends above the
        // pinning txn's begin_ts). `u64::MAX` (no active txns) never
        // short-circuits — that is exactly when the most is reclaimable. Reset
        // the trigger baseline so `should_gc` doesn't spin on every commit
        // while the LWM is stuck.
        if lwm != u64::MAX && lwm == self.gc_last_lwm.load(Ordering::Relaxed) {
            self.live_versions_at_last_gc.store(
                self.live_version_count_approx.load(Ordering::Relaxed),
                Ordering::Relaxed,
            );
            return 0;
        }

        let ckpt_max = self.durable_txid_max.load(Ordering::SeqCst);
        // Bound by the backfill boundary: never reclaim a version materialized in un-backfilled
        // WAL frames — a db-file reader (present or future) needs the version-store copy.
        let min_reader_mark = self
            .compute_min_reader_mark()
            .min(*self.backfill_floor.read());

        let mut dropped = 0;
        let mut processed = 0;
        let mut last_key: Option<RowID> = None;

        // Resume strictly after the last key processed by the previous pass.
        let start_bound = match self.gc_table_cursor.lock().clone() {
            Some(k) => Bound::Excluded(k),
            None => Bound::Unbounded,
        };
        for entry in self.rows.range((start_bound, Bound::Unbounded)) {
            if processed >= max_chains {
                break;
            }
            // GC floor: retain rows of a freshly-materialized btree not yet visible to all readers.
            if !self.rootpage_gc_protected(&entry.key().table_id, min_reader_mark) {
                let mut versions = entry.value().write();
                dropped += self.gc_chain_now(&mut versions, lwm, ckpt_max, min_reader_mark);
                if !passive && versions.is_empty() {
                    entry.remove();
                }
            }
            last_key = Some(entry.key().clone());
            processed += 1;
        }

        // If we processed fewer chains than the budget, the range was
        // exhausted — wrap the cursor to the start for the next pass.
        let table_wrapped = processed < max_chains;
        *self.gc_table_cursor.lock() = if table_wrapped { None } else { last_key };

        // Sweep index chains with their own bounded, resumable budget (see
        // `gc_index_incremental`). Each map has an independent cursor so a
        // single huge index can't force an unbounded pass.
        dropped += self.gc_index_incremental(lwm, ckpt_max, max_chains);

        self.dec_live_version_count_approx(dropped);
        // Reset the trigger baseline so `should_gc` measures growth from here.
        self.live_versions_at_last_gc.store(
            self.live_version_count_approx.load(Ordering::Relaxed),
            Ordering::Relaxed,
        );

        // Record the LWM only once a full cycle (both cursors wrapped back to
        // the start) has completed at this LWM, so the short-circuit above
        // never skips chains we haven't yet swept at the current LWM. Until the
        // cycle finishes, leave `gc_last_lwm` unchanged so subsequent passes
        // keep scanning.
        let full_cycle =
            self.gc_table_cursor.lock().is_none() && self.gc_index_cursor.lock().is_none();
        if full_cycle {
            self.gc_last_lwm.store(lwm, Ordering::Relaxed);
        }

        if dropped > 0 {
            tracing::trace!(
                "gc_incremental: reclaimed {dropped} versions ({processed} table chains, table_wrapped={table_wrapped}), live~{}",
                self.live_version_count_approx.load(Ordering::Relaxed)
            );
        }
        dropped
    }

    /// Resumable index-chain GC: the index-map counterpart to the table sweep
    /// in [`Self::gc_incremental`]. Applies `gc_version_chain` to up to
    /// `max_chains` index version chains, resuming strictly after the
    /// `(index id, key)` the previous pass stopped at (`gc_index_cursor`) and
    /// wrapping to the start when the nested maps are exhausted. Truncate mode
    /// unlinks empty slots; Passive leaves them for Finalize `unlink_empty`.
    /// Returns the number of versions reclaimed.
    ///
    /// `index_rows` is nested (`MVTableId -> key -> chain`), so the cursor is a
    /// `(MVTableId, key)` pair: the outer scan resumes at the saved index id
    /// (inclusive, to finish its remaining keys) and the inner scan resumes
    /// after the saved key; later indexes start from their first key.
    fn gc_index_incremental(&self, lwm: u64, ckpt_max: u64, max_chains: usize) -> usize {
        let passive = self.experimental_mvcc_passive_checkpoint;
        let mut dropped = 0;
        let mut processed = 0;
        let mut last: Option<(MVTableId, Arc<SortableIndexKey>)> = None;
        // Bound by the backfill boundary: never reclaim a version materialized in un-backfilled
        // WAL frames — a db-file reader (present or future) needs the version-store copy.
        let min_reader_mark = self
            .compute_min_reader_mark()
            .min(*self.backfill_floor.read());

        let cursor = self.gc_index_cursor.lock().clone();
        let outer_start = match &cursor {
            Some((index_id, _)) => Bound::Included(*index_id),
            None => Bound::Unbounded,
        };
        'outer: for outer in self.index_rows.range((outer_start, Bound::Unbounded)) {
            if processed >= max_chains {
                break;
            }
            let index_id = *outer.key();
            // GC floor: retain a freshly-materialized index not yet visible to all readers.
            if self.rootpage_gc_protected(&index_id, min_reader_mark) {
                continue;
            }
            let inner = outer.value();
            // Resume after the saved key only within the index that the cursor
            // pointed into; every later index starts from its first key.
            let inner_start = match &cursor {
                Some((cursor_id, key)) if *cursor_id == index_id => Bound::Excluded(key.clone()),
                _ => Bound::Unbounded,
            };
            for inner_entry in inner.range((inner_start, Bound::Unbounded)) {
                if processed >= max_chains {
                    break 'outer;
                }
                let mut versions = inner_entry.value().write();
                dropped += self.gc_chain_now(&mut versions, lwm, ckpt_max, min_reader_mark);
                if !passive && versions.is_empty() {
                    self.bump_index_rows_epoch();
                    inner_entry.remove();
                }
                last = Some((index_id, inner_entry.key().clone()));
                processed += 1;
            }
        }

        // Fewer chains than the budget => nested maps exhausted; wrap to start.
        let wrapped = processed < max_chains;
        *self.gc_index_cursor.lock() = if wrapped { None } else { last };
        dropped
    }

    fn drop_unused_row_versions_inner(
        &self,
        remove_empty_slots: bool,
        reader_mark_floor: WalPos,
    ) -> usize {
        let ckpt_max = self.durable_txid_max.load(Ordering::SeqCst);
        let lwm = self.sample_gc_lwm();
        let mut referenced_tx_ids = HashSet::default();

        let dropped = self.gc_table_row_versions(
            lwm,
            ckpt_max,
            &mut referenced_tx_ids,
            remove_empty_slots,
            reader_mark_floor,
        ) + self.gc_index_row_versions(
            lwm,
            ckpt_max,
            &mut referenced_tx_ids,
            remove_empty_slots,
            reader_mark_floor,
        );
        self.dec_live_version_count_approx(dropped);
        let pruned_finalized = self.prune_finalized_tx_states(&referenced_tx_ids);

        tracing::trace!(
            "drop_unused_row_versions() -> dropped {dropped}, pruned_finalized={pruned_finalized}, txs: {}, finalized_tx_states: {}, rows: {}",
            self.txs.len(),
            self.finalized_tx_states.len(),
            self.rows.len()
        );
        dropped
    }

    fn gc_table_row_versions(
        &self,
        lwm: u64,
        ckpt_max: u64,
        referenced_tx_ids: &mut HashSet<TxID>,
        remove_empty_slots: bool,
        reader_mark_floor: WalPos,
    ) -> usize {
        let mut dropped = 0;
        // Bound by the backfill boundary: never reclaim a version materialized in un-backfilled
        // WAL frames — a db-file reader (present or future) needs the version-store copy.
        // `reader_mark_floor` additionally covers pager-pinned readers not yet published as
        // MVCC transactions (see `drop_unused_row_versions_unlink_empty_at`).
        let min_reader_mark = self
            .compute_min_reader_mark()
            .min(*self.backfill_floor.read())
            .min(reader_mark_floor);

        let mut next_entry = self.rows.front();
        while let Some(entry) = next_entry {
            // The next entry is read before `entry` can be unlinked below: the
            // next entry of an unlinked entry takes a search from the head of
            // the list, and this loop unlinks most entries in a checkpoint.
            next_entry = entry.next();
            // GC floor: retain rows of a freshly-materialized btree not yet visible to all readers.
            if self.rootpage_gc_protected(&entry.key().table_id, min_reader_mark) {
                continue;
            }
            let mut versions = entry.value().write();
            dropped += self.gc_chain_now(&mut versions, lwm, ckpt_max, min_reader_mark);
            Self::collect_referenced_txids(&versions, referenced_tx_ids);
            if remove_empty_slots && versions.is_empty() {
                entry.remove();
            }
        }
        dropped
    }

    fn gc_index_row_versions(
        &self,
        lwm: u64,
        ckpt_max: u64,
        referenced_tx_ids: &mut HashSet<TxID>,
        remove_empty_slots: bool,
        reader_mark_floor: WalPos,
    ) -> usize {
        let mut dropped = 0;
        // Bound by the backfill boundary: never reclaim a version materialized in un-backfilled
        // WAL frames — a db-file reader (present or future) needs the version-store copy.
        // `reader_mark_floor` additionally covers pager-pinned readers not yet published as
        // MVCC transactions (see `drop_unused_row_versions_unlink_empty_at`).
        let min_reader_mark = self
            .compute_min_reader_mark()
            .min(*self.backfill_floor.read())
            .min(reader_mark_floor);

        for outer_entry in self.index_rows.iter() {
            // GC floor: retain a freshly-materialized index not yet visible to all readers.
            if self.rootpage_gc_protected(outer_entry.key(), min_reader_mark) {
                continue;
            }
            let inner_map = outer_entry.value();

            let mut next_inner_entry = inner_map.front();
            while let Some(inner_entry) = next_inner_entry {
                // See gc_table_row_versions: the next entry is read before
                // `inner_entry` can be unlinked.
                next_inner_entry = inner_entry.next();
                let mut versions = inner_entry.value().write();
                dropped += self.gc_chain_now(&mut versions, lwm, ckpt_max, min_reader_mark);
                Self::collect_referenced_txids(&versions, referenced_tx_ids);
                if remove_empty_slots && versions.is_empty() {
                    self.bump_index_rows_epoch();
                    // Inner key only — the outer per-index map stays (bounded by index count).
                    inner_entry.remove();
                }
            }
        }
        dropped
    }

    fn collect_referenced_txids(versions: &[RowVersion], referenced_tx_ids: &mut HashSet<TxID>) {
        for version in versions {
            if let Some(TxTimestampOrID::TxID(tx_id)) = version.begin() {
                referenced_tx_ids.insert(tx_id);
            }
            if let Some(TxTimestampOrID::TxID(tx_id)) = version.end() {
                referenced_tx_ids.insert(tx_id);
            }
        }
    }

    fn prune_finalized_tx_states(&self, referenced_tx_ids: &HashSet<TxID>) -> usize {
        if self.finalized_tx_states.is_empty() {
            return 0;
        }

        let to_remove: Vec<TxID> = self
            .finalized_tx_states
            .iter()
            .filter_map(|entry| {
                let tx_id = *entry.key();
                let still_retiring = self.txs.contains_key(&tx_id);
                (!referenced_tx_ids.contains(&tx_id) && !still_retiring).then_some(tx_id)
            })
            .collect();

        for tx_id in &to_remove {
            self.finalized_tx_states.remove(tx_id);
        }

        to_remove.len()
    }

    /// Apply GC rules to a single version chain. Returns the number removed.
    ///
    /// Rule 1: aborted garbage (begin=None, end=None) — always remove.
    /// Rule 2: superseded (end=Timestamp(e)) — remove once no reader can see it,
    ///         unless it's a tombstone (no committed current) whose delete isn't
    ///         checkpointed yet, or a B-tree-resident version whose physical
    ///         delete/overwrite hasn't been checkpointed.
    /// Rule 3: last remaining current (end unpacks as None) — drop it when
    ///         the B-tree already has it
    ///         (stamped, and for Truncate inside `ckpt_max`), and
    ///         `lwm == u64::MAX`. Idle-only on both Passive and Truncate: a
    ///         dual-cursor can lose the row if the SkipMap empties mid-scan.
    ///
    /// Passive gates Rule 2 on `materialized_at` + `min_reader_mark`. Blocking
    /// Truncate uses `ckpt_max` instead. Both require `materialized_at` before
    /// dropping a live copy: a `ckpt_max` above this version's begin says a
    /// checkpoint ran, not that this row reached a B-tree leaf.
    #[spec(
        captures: versions.to_vec() as old_versions,
        ensures: gc_removed_only_dead_versions(&old_versions, versions, lwm),
    )]
    fn gc_version_chain(
        versions: &mut RowVersionChain<A>,
        lwm: u64,
        ckpt_max: u64,
        passive: bool,
        min_reader_mark: WalPos,
    ) -> usize {
        let before = versions.len();

        // Rule 1: aborted garbage
        versions.retain(|rv| !matches!((&rv.begin(), &rv.end()), (None, None)));

        let has_current = versions.iter().any(|rv| {
            matches!(rv.begin(), Some(TxTimestampOrID::Timestamp(_))) && rv.end().is_none()
        });

        // A version's current state is reclaimable iff it is materialized in the B-tree and no
        // active reader is pinned below that materialization frame.
        let materialized_for_readers = |rv: &RowVersion| {
            rv.materialized_at() != WalPos::ORIGIN && min_reader_mark >= rv.materialized_at()
        };

        // Rule 2: superseded version (end=Timestamp(e)) no reader can see (e <= lwm).
        versions.retain(|rv| match &rv.end() {
            Some(TxTimestampOrID::Timestamp(e)) if *e <= lwm => {
                if passive {
                    // Keep until this delete is in the B-tree and reachable by every reader.
                    !materialized_for_readers(rv)
                } else {
                    // Keep until the delete is checkpointed. Tombstones without a committed
                    // current successor must survive, as must versions already in the B-tree
                    // (btree_resident, or begin <= ckpt_max). Dropping the latter erases the
                    // only evidence that a later delete must be written (#7638).
                    let in_btree = rv.btree_resident
                        || matches!(&rv.begin(), Some(TxTimestampOrID::Timestamp(b)) if *b <= ckpt_max);
                    *e > ckpt_max && (in_btree || !has_current)
                }
            }
            _ => true,
        });

        // Rule 3: drop the last current when the B-tree already has it.
        // Idle-only for both Passive and Truncate: a dual-cursor scan can lose
        // the row if the SkipMap empties mid-scan while the B-tree side has
        // already skipped the key as shadowed. `lwm == MAX` is the proof that
        // no snapshot (hence no dual-cursor) is open. Under load, Rule 2 still
        // reclaims superseded history; last currents wait for quiescence.
        if versions.len() == 1 {
            if let (Some(TxTimestampOrID::Timestamp(b)), None) =
                (&versions[0].begin(), &versions[0].end())
            {
                let stamped_for_readers = materialized_for_readers(&versions[0]);
                let in_durable_bound = passive || *b <= ckpt_max;
                let removable = lwm == u64::MAX && stamped_for_readers && in_durable_bound;
                if removable {
                    versions.clear();
                }
            }
        }

        Self::shrink_version_chain_allocation(versions);

        before - versions.len()
    }

    /// Stamp each version this checkpoint materialized with the WAL `frame` it became durable at.
    /// A version's current state is in the B-tree iff its terminal event (delete `end`, else
    /// insert `begin`) committed at or before `snapshot_ts`. `gc_version_chain` then reclaims it
    /// only once every reader's mark reaches `frame`.
    fn stamp_chain_materialized(
        &self,
        versions: &mut [RowVersion],
        frame: WalPos,
        snapshot_ts: u64,
    ) {
        let resolve = |t: Option<TxTimestampOrID>| -> Option<u64> {
            match t {
                Some(TxTimestampOrID::Timestamp(ts)) => Some(ts),
                Some(TxTimestampOrID::TxID(id)) => {
                    match lookup_tx_state(&self.txs, &self.finalized_tx_states, id) {
                        Some(TransactionState::Committed(ts)) => Some(ts),
                        _ => None,
                    }
                }
                None => None,
            }
        };
        for v in versions.iter_mut() {
            let terminal = if v.end().is_some() {
                resolve(v.end())
            } else {
                resolve(v.begin())
            };
            if terminal.is_some_and(|t| t <= snapshot_ts) {
                v.set_materialized_at(frame);
            }
        }
    }

    /// Chains with capacity at or below this are never shrunk — the
    /// allocation is too small to be worth a realloc.
    const CHAIN_SHRINK_MIN_CAPACITY: usize = 16;

    /// Release excess version-chain capacity after GC trimmed the chain.
    /// `retain`/`clear` keep the Vec's allocation, so a one-off burst of
    /// versions (e.g. a hot row between checkpoints) would otherwise pin its
    /// peak allocation forever. Capacity drops to a quarter of its current
    /// value — deliberately not to fit — when the survivors occupy less than
    /// a quarter of it, so steady-state chains keep slack for new versions.
    fn shrink_version_chain_allocation(versions: &mut RowVersionChain<A>) {
        let capacity = versions.capacity();
        if capacity > Self::CHAIN_SHRINK_MIN_CAPACITY && versions.len() < capacity / 4 {
            versions.shrink_to(capacity / 4);
        }
    }

    // Extracts the begin timestamp from a transaction
    #[inline]
    fn resolve_begin_timestamp(&self, ts_or_id: &Option<TxTimestampOrID>) -> u64 {
        match ts_or_id {
            Some(TxTimestampOrID::Timestamp(ts)) => *ts,
            Some(TxTimestampOrID::TxID(tx_id)) => {
                self.txs
                    .get(tx_id)
                    .expect("transaction should exist in txs map")
                    .value()
                    .begin_ts
            }
            // This function is intended to be used in the ordering of row versions within the row version chain in `insert_version_raw`.
            //
            // The row version chain should be append-only (aside from garbage collection),
            // so the specific ordering handled by this function may not be critical. We might
            // be able to append directly to the row version chain in the future.
            //
            // The value 0 is used here to represent an infinite timestamp value. This is a deliberate
            // choice for a planned future bitpacking optimization, reserving 0 for this purpose,
            // while actual timestamps will start from 1.
            None => 0,
        }
    }

    /// Inserts a new row version into the database, while making sure that the row version
    /// is inserted in the correct order. Returns a reference to the modified version chain,
    /// and whether the chain was already in the write set of the transaction that created
    /// `row_version`.
    fn insert_version(
        &self,
        id: RowID,
        row_version: RowVersion,
    ) -> Result<(RowVersions<A>, bool), TryReserveError> {
        // Retry if GC unlinked this slot while we waited for the write lock.
        loop {
            let entry = self.get_or_create_table_row_entry(id.clone())?;
            let row_versions = entry.value().clone();
            let mut versions = row_versions.write();
            if entry.is_removed() {
                continue;
            }
            let chain_in_write_set = chain_in_write_set_of_creator(&versions, &row_version);
            self.insert_version_raw(&mut versions, row_version)?;
            drop(versions);
            self.bump_table_rows_epoch();
            return Ok((row_versions, chain_in_write_set));
        }
    }

    /// Returns the entry of the version chain of `id`, and creates an empty chain if `id` has
    /// none.
    ///
    /// A writer that locks the chain must then retry if [`TableRowEntry::is_removed`] is true.
    /// GC unlinks an empty chain only while it holds the write lock of the chain, so after the
    /// writer gets the lock, the removed mark of the entry tells whether GC unlinked it. This
    /// check needs no second search of the map.
    #[turso_macros::allocation_site(crate::alloc::MvStoreAllocationSite::TableRowsEntry)]
    fn get_or_create_table_row_entry(
        &self,
        id: RowID,
    ) -> Result<TableRowEntry<'_, A>, TryReserveError> {
        let alloc = self.alloc.clone();
        self.rows.try_get_or_insert_with(id, move || {
            Arc::new(RwLock::new(<RowVersionChain<A> as TursoVecInExt<
                RowVersion,
                A,
            >>::new_in(alloc)))
        })
    }

    /// Gets an existing Arc<SortableIndexKey> from the index if the key exists,
    /// otherwise creates a new Arc. This ensures we reuse Arc instances for the same key.
    fn get_or_create_index_key_arc(
        &self,
        index_id: MVTableId,
        key: Arc<SortableIndexKey>,
    ) -> Result<Arc<SortableIndexKey>> {
        let index = self.get_or_create_index_rows(index_id)?;
        let index = index.value();
        let existing = index.get(&*key).map(|entry| entry.key().clone());
        Ok(existing.unwrap_or(key))
    }

    /// Inserts (or appends to) the version chain for an index entry and returns
    /// the id and versions of the modified row, and whether the chain was already in
    /// the write set of the transaction that created `row_version`.
    fn insert_index_version(
        &self,
        index_id: MVTableId,
        key: Arc<SortableIndexKey>,
        row_version: RowVersion,
    ) -> Result<(Arc<SortableIndexKey>, RowVersions<A>, bool)> {
        let index = self.get_or_create_index_rows(index_id)?;
        let index = index.value();
        // Same drain-retry as `insert_version`.
        loop {
            let entry = self.get_or_create_index_key_entry(index, key.clone())?;
            // SkipMap may keep our Arc (miss) or a pre-existing one (hit); return that
            // canonical Arc so savepoint tracking and the map stay in sync.
            let canonical_key = entry.key().clone();
            let row_versions = entry.value().clone();
            let mut versions = row_versions.write();
            // See `get_or_create_table_row_entry`: GC unlinks an index chain only while it
            // holds the write lock of the chain.
            if entry.is_removed() {
                continue;
            }
            let chain_in_write_set = chain_in_write_set_of_creator(&versions, &row_version);
            self.insert_version_raw(&mut versions, row_version)?;
            drop(versions);
            return Ok((canonical_key, row_versions, chain_in_write_set));
        }
    }

    /// Current epoch of `index_rows` key-set mutations; see the field docs.
    pub(super) fn index_rows_epoch(&self) -> u64 {
        self.index_rows_epoch.load(Ordering::SeqCst)
    }

    /// Returns the IndexInfo of the first key of the index when `is_usable`
    /// accepts it. Each key keeps the IndexInfo of the cursor that inserted
    /// it. Thus a cursor that shares this IndexInfo does not keep a copy alive
    /// with each key that it inserts.
    pub(super) fn shared_index_info(
        &self,
        index_id: MVTableId,
        is_usable: impl FnOnce(&IndexInfo) -> bool,
    ) -> Option<Arc<IndexInfo>> {
        let rows = self.index_rows.get(&index_id)?;
        let first = rows.value().front()?;
        let metadata = &first.key().metadata;
        is_usable(metadata).then(|| Arc::clone(metadata))
    }

    /// An index version was inserted, deleted or rolled back, or a key removed; see field docs.
    fn bump_index_rows_epoch(&self) {
        self.index_rows_epoch.fetch_add(1, Ordering::SeqCst);
        #[cfg(shuttle)]
        crate::thread::yield_now();
    }

    /// The number of key ranges with `check` that the closed cursors of
    /// transaction `tx_id` recorded for its COMMIT check. A table that the
    /// transaction read whole counts as one.
    #[cfg(any(test, debug_assertions))]
    pub fn tx_read_range_count(&self, tx_id: TxID, check: RangeCheck) -> Result<usize> {
        Ok(self
            .tx_shared_state(tx_id)?
            .read_set
            .lock()
            .range_count(check))
    }

    /// The number of keys of which transaction `tx_id` read the child rows with
    /// a scan, for its COMMIT check.
    #[cfg(any(test, debug_assertions))]
    pub fn tx_key_scan_count(&self, tx_id: TxID) -> Result<usize> {
        Ok(self
            .tx_shared_state(tx_id)?
            .read_set
            .lock()
            .key_scan_count())
    }

    /// The write counter and the abort flag of transaction `tx_id`. See [`TxSharedState`].
    pub(super) fn tx_shared_state(&self, tx_id: TxID) -> Result<Arc<TxSharedState>> {
        self.txs
            .get(&tx_id)
            .map(|tx| tx.value().shared.clone())
            .ok_or_else(|| LimboError::NoSuchTransactionID(tx_id.to_string()))
    }

    /// Current epoch of table version changes; see the field docs.
    pub(super) fn table_rows_epoch(&self) -> u64 {
        self.table_rows_epoch.load(Ordering::SeqCst)
    }

    /// A table version was inserted, deleted or rolled back; see field docs.
    fn bump_table_rows_epoch(&self) {
        self.table_rows_epoch.fetch_add(1, Ordering::SeqCst);
    }

    #[turso_macros::allocation_site(crate::alloc::MvStoreAllocationSite::IndexRowsEntry)]
    pub(super) fn get_or_create_index_rows(
        &self,
        index_id: MVTableId,
    ) -> Result<IndexRowsEntry<'_, A>, TryReserveError> {
        let alloc = self.alloc.clone();
        let index = self
            .index_rows
            .try_get_or_insert_with(index_id, move || SkipMap::new_in(alloc))?;
        Ok(index)
    }

    #[turso_macros::allocation_site(crate::alloc::MvStoreAllocationSite::IndexKeyEntry)]
    fn get_or_create_index_key_entry<'a>(
        &self,
        index: &'a IndexRowsMap<A>,
        key: Arc<SortableIndexKey>,
    ) -> Result<IndexRowEntry<'a, A>, TryReserveError> {
        // Publish the key-set mutation *before* the key becomes visible in the
        // map: a concurrent shadow scan that races with this insert may then
        // reseed spuriously, but can never miss the new key (#7578).
        self.bump_index_rows_epoch();
        let alloc = self.alloc.clone();
        let entry = index.try_get_or_insert_with(key, move || {
            Arc::new(RwLock::new(<RowVersionChain<A> as TursoVecInExt<
                RowVersion,
                A,
            >>::new_in(alloc)))
        })?;
        Ok(entry)
    }

    /// Inserts a new row version into the internal data structure for versions,
    /// while making sure that the row version is inserted in the correct order.
    #[turso_macros::allocation_site(crate::alloc::MvStoreAllocationSite::RowVersionReserve)]
    #[spec(
        requires: version_chain_well_formed(versions),
        ensures: |out| out.is_err() || version_chain_well_formed(versions),
    )]
    pub fn insert_version_raw(
        &self,
        versions: &mut RowVersionChain<A>,
        row_version: RowVersion,
    ) -> Result<(), TryReserveError> {
        // NOTICE: this is an insert a'la insertion sort, with pessimistic linear complexity.
        // However, we expect the number of versions to be nearly sorted, so we deem it worthy
        // to search linearly for the insertion point instead of paying the price of using
        // another data structure, e.g. a BTreeSet. If it proves to be too quadratic empirically,
        // we can either switch to a tree-like structure, or at least use partition_point()
        // which performs a binary search for the insertion point.
        Self::reserve_space_for_one_version(versions)?;
        let mut position = 0_usize;
        for (i, v) in versions.iter().enumerate().rev() {
            let existing_begin = self.resolve_begin_timestamp(&v.begin());
            let new_begin = self.resolve_begin_timestamp(&row_version.begin());
            if existing_begin <= new_begin {
                // Recovery can replay multiple operations for the same row from one transaction
                // (e.g. insert then delete), which share the same begin timestamp.
                // Keep only the latest version for that begin timestamp so visibility checks don't
                // surface a stale intermediate version.
                // Only collapse duplicate "begin" values when both are concrete begins.
                // `begin=None` is used for committed tombstones over B-tree-resident rows and
                // must never be conflated with a later statement's transient tombstone.
                if matches!(
                    (&versions[i].begin(), &row_version.begin()),
                    (
                        Some(TxTimestampOrID::Timestamp(existing)),
                        Some(TxTimestampOrID::Timestamp(new))
                    ) if existing == new
                ) {
                    versions[i] = row_version;
                    return Ok(());
                }
                position = i + 1;
                break;
            }
        }
        // Memory pre allocated already
        versions.insert(position, row_version);
        // A genuine insert (the collapse branch above `return`s without
        // reaching here). Track it for the GC trigger heuristic.
        self.live_version_count_approx
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Chains with fewer versions than this grow by exactly one slot.
    const CHAIN_EXACT_GROWTH_MAX_LEN: usize = 4;

    /// Most chains hold one or two versions. Amortized `Vec` growth gives an
    /// empty chain four slots, so a short chain grows by one slot at a time and
    /// a long chain doubles as before.
    fn reserve_space_for_one_version(
        versions: &mut RowVersionChain<A>,
    ) -> Result<(), TryReserveError> {
        if versions.len() < Self::CHAIN_EXACT_GROWTH_MAX_LEN {
            versions.try_reserve_exact(1)?;
        } else {
            versions.try_reserve(1)?;
        }
        Ok(())
    }

    fn write_row_to_pager(
        &self,
        row: &Row,
        cursor: Arc<RwLock<BTreeCursor>>,
        requires_seek: bool,
    ) -> Result<StateMachine<WriteRowStateMachine>> {
        let state_machine: StateMachine<WriteRowStateMachine> =
            StateMachine::<WriteRowStateMachine>::new(WriteRowStateMachine::new(
                row.clone(),
                cursor,
                requires_seek,
            ));

        Ok(state_machine)
    }

    fn delete_row_from_pager(
        &self,
        rowid: RowID,
        cursor: Arc<RwLock<BTreeCursor>>,
    ) -> Result<StateMachine<DeleteRowStateMachine>> {
        let state_machine: StateMachine<DeleteRowStateMachine> =
            StateMachine::<DeleteRowStateMachine>::new(DeleteRowStateMachine::new(rowid, cursor));

        Ok(state_machine)
    }

    /// Clear every version-chain entry for `rowid`. Used by checkpoint-time
    /// compaction that deletes the corresponding B-tree row outside the
    /// normal MVCC delete path (e.g. `SeqCompactDriver` for sequence
    /// backing tables) so the two layers stay in sync — without this the
    /// version chain would keep `RowVersion { begin: Timestamp(T), end:
    /// None, btree_resident: true }` entries pointing at B-tree rows that
    /// no longer exist, until `drop_unused_row_versions` Rule 3 caught up.
    ///
    /// **Caller contract** — the caller must hold a guarantee that no
    /// concurrent reader can observe mid-purge state. Today the only
    /// caller is `SeqCompactDriver`, which runs inside the checkpoint
    /// while the `pager_commit_lock` is held; nextval allocators serialize
    /// through that same lock, so they cannot see the chain in a partially
    /// purged state. Callers without that guarantee must add proper
    /// tombstones via the normal write path instead.
    ///
    /// Clears the chain but keeps the empty SkipMap slot (write-set GC still looks it up).
    fn purge_row_versions_during_checkpoint(&self, rowid: RowID) {
        if let Some(entry) = self.rows.get(&rowid) {
            let mut versions = entry.value().write();
            self.dec_live_version_count_approx(versions.len());
            versions.clear();
            Self::shrink_version_chain_allocation(&mut versions);
        }
    }

    /// Passive sequence compaction: record end-stamped deletes instead of inline B-tree purge.
    pub fn seqcompact_commit_delete(&self, rowid: RowID, end_ts: u64) {
        if !self.seqcompact_stamp_delete(&rowid, end_ts) {
            return;
        }
        if self.mark_checkpoint_dirty_key(&rowid, end_ts).is_err() {
            self.require_checkpoint_full_scan(end_ts);
        }
    }

    fn seqcompact_stamp_delete(&self, rowid: &RowID, end_ts: u64) -> bool {
        loop {
            let Ok(entry) = self.get_or_create_table_row_entry(rowid.clone()) else {
                return false;
            };
            let mut versions = entry.value().write();
            // See `get_or_create_table_row_entry`.
            if entry.is_removed() {
                continue;
            }
            // End-stamp the live committed version, if any — collection then
            // materializes the B-tree delete (begin <= durable_max => exists_in_db_file).
            if let Some(rv) = versions.iter_mut().find(|rv| {
                matches!(rv.begin(), Some(TxTimestampOrID::Timestamp(_))) && rv.end().is_none()
            }) {
                rv.set_end(Some(TxTimestampOrID::Timestamp(end_ts)));
                return true;
            }
            // Already tombstoned / no live version: nothing to delete again.
            if versions.iter().any(|rv| rv.end().is_some()) {
                return false;
            }
            // B-tree-only row: btree-resident tombstone so collection materializes the delete.
            let version_id = self.get_version_id();
            let data = crate::alloc::try_arc_slice_from_slice_in(&[], self.alloc.clone())
                .expect("empty tombstone row");
            let _ = self.insert_version_raw(
                &mut versions,
                RowVersion {
                    id: version_id,
                    begin: PackedTs::pack(None),
                    end: PackedTs::pack(Some(TxTimestampOrID::Timestamp(end_ts))),
                    data: Some(data),
                    btree_resident: true,
                    materialized_at: WalPos::ORIGIN,
                },
            );
            return true;
        }
    }

    pub fn get_logical_log_file(&self) -> Arc<dyn File> {
        self.storage.get_logical_log_file()
    }

    pub fn logical_log_offset(&self) -> u64 {
        self.storage.logical_log_offset()
    }

    /// Replace the logical log with a fresh valid header after the database
    /// file was restored outside MVCC.
    ///
    /// The returned completion must finish before reopening/recovering MVCC
    /// state. Otherwise recovery could replay stale local logical-log frames on
    /// top of the restored database image. To make the reset durable, call
    /// `sync_logical_log` after the completion finishes.
    pub fn reset_logical_log_after_external_restore(&self) -> Result<Completion> {
        self.storage.reset_to_fresh_header()
    }

    /// Fsync the logical log and return the completion. When `synchronous` is OFF on
    /// `connection`, do nothing and return `None`.
    pub fn sync_logical_log(&self, connection: &Arc<Connection>) -> Result<Option<Completion>> {
        if connection.get_sync_mode() != SyncMode::Off {
            let pager = connection.pager.load().clone();
            return Ok(Some(self.storage.sync(pager.get_sync_type())?));
        }
        Ok(None)
    }

    /// Reconcile WAL state left by a prior crash or incomplete checkpoint.
    /// Classifies startup state by WAL frame count and logical-log header
    /// validity, then either completes the interrupted checkpoint
    /// (backfill WAL → DB, sync, truncate) or fails closed on corrupt /
    /// inconsistent artifacts. Non-blocking: all IO yields through the
    /// supplied [`CompleteCheckpointState`].
    /// See RECOVERY_SEMANTICS.md "Startup Case Classification" for the full case table.
    fn maybe_complete_interrupted_checkpoint_nonblock(
        &self,
        connection: &Arc<Connection>,
        st: &mut CompleteCheckpointState,
    ) -> IOResultOr<()> {
        let pager = connection.pager.load().clone();
        let Some(wal) = &pager.wal else {
            return Ok(IOResult::Done(()));
        };
        loop {
            match st {
                CompleteCheckpointState::Start => {
                    // The bootstrap connection may have acquired a WAL read lock during
                    // earlier bootstrap steps (e.g. schema parsing). Drop it so the
                    // TRUNCATE checkpoint below isn't blocked by our own read lock.
                    // Idempotent across re-entry (holds_read_lock is checked first).
                    if wal.holds_read_lock() {
                        wal.end_read_tx();
                    }
                    let file = self.get_logical_log_file();
                    // Header is never encrypted; no EncryptionContext needed.
                    *st = CompleteCheckpointState::ReadingHeader {
                        reader: Box::new(StreamingLogicalLogReader::new(file, None)),
                    };
                }
                CompleteCheckpointState::ReadingHeader { reader } => {
                    let header_result = return_if_io!(reader.try_read_header_nonblock());
                    let wal_max_frame = wal.get_max_frame_in_wal();
                    let is_readonly = connection.db.is_readonly();
                    if wal_max_frame == 0 {
                        if is_readonly {
                            // Nothing to reconcile in read-only mode with no committed frames.
                            *st = CompleteCheckpointState::Start;
                            return Ok(IOResult::Done(()));
                        }
                        *st = CompleteCheckpointState::DriveEarlyTruncate {
                            header_result,
                            checkpoint_result: CheckpointResult::new(0, 0, 0),
                        };
                        continue;
                    }
                    if is_readonly && !matches!(header_result, HeaderReadResult::Invalid) {
                        // A read-only open cannot backfill the WAL, so it reads the
                        // committed WAL frames in place, as WAL mode does. The pager
                        // sees the same pages and `persistent_tx_ts_max` row that a
                        // completed checkpoint would leave in the database file, so
                        // logical-log recovery applies the same replay boundary.
                        *st = CompleteCheckpointState::Start;
                        return Ok(IOResult::Done(()));
                    }
                    match header_result {
                        HeaderReadResult::Valid(header) => {
                            // Interrupted checkpoint with the logical log still
                            // present: reuse its header so the fresh-header write in
                            // RetryHeader keeps the existing salt chain.
                            self.storage.set_header(header);
                        }
                        HeaderReadResult::NoLog => {
                            // Committed WAL + empty/absent log. Passive checkpoints leave
                            // this as their steady state. A TRUNCATE checkpoint leaves it
                            // too when the process dies between truncating the logical log
                            // (step 8) and truncating the WAL (step 10): the log is only
                            // truncated to 0 once every frame in it is at or below the
                            // boundary committed to the WAL, so the WAL holds everything
                            // the log did. Completing the checkpoint loses nothing; failing
                            // closed made the database permanently unopenable (#7480).
                        }
                        HeaderReadResult::Invalid => {
                            // Present but undecodable: a torn header write / genuine
                            // corruption, not a clean truncation — fail closed.
                            return Err(LimboError::Corrupt(
                                "WAL has committed frames but logical log header is invalid"
                                    .to_string(),
                            )
                            .into());
                        }
                    }
                    // Enter the checkpoint lifecycle before any WAL→DB backfill so
                    // that `DurableStorage` implementations observing the
                    // start/end pairing (e.g. the diskless server, which arms its
                    // next-generation metadata here) see a checkpoint in progress
                    // when `wal.checkpoint` writes pages into the DB file. Called
                    // exactly once at this transition (never on `DriveCheckpoint`
                    // re-entry) since `on_checkpoint_start` is not idempotent.
                    self.storage.on_checkpoint_start()?;
                    *st = CompleteCheckpointState::DriveCheckpoint;
                }
                CompleteCheckpointState::DriveEarlyTruncate {
                    header_result,
                    checkpoint_result,
                } => {
                    return_if_io!(wal.truncate_wal(checkpoint_result, pager.get_sync_type()));
                    if let HeaderReadResult::Valid(header) = header_result {
                        self.storage.set_header(header.clone());
                    }
                    *st = CompleteCheckpointState::Start;
                    return Ok(IOResult::Done(()));
                }
                CompleteCheckpointState::DriveCheckpoint => {
                    // NOTE: uses `CheckpointMode::Truncate` to drive WAL backfill
                    // only; we still truncate the WAL explicitly below to preserve
                    // WAL-last ordering in recovery.
                    let checkpoint_result = return_if_io!(wal.checkpoint(
                        &pager,
                        CheckpointMode::Truncate {
                            upper_bound_inclusive: None,
                        },
                        connection.get_sync_mode(),
                    ));
                    if !checkpoint_result.everything_backfilled() {
                        let err = LimboError::Corrupt(
                            "Unable to fully backfill committed WAL frames during MVCC recovery"
                                .to_string(),
                        );
                        // Close out the lifecycle opened in `ReadingHeader` so the
                        // start/end pairing stays balanced on this error path.
                        self.storage.on_checkpoint_end(Err(err.clone()))?;
                        return Err(err.into());
                    }
                    let need_db_sync = connection.get_sync_mode() != SyncMode::Off
                        && checkpoint_result.wal_checkpoint_backfilled > 0;
                    if need_db_sync {
                        let c = match pager
                            .db_file
                            .sync(Completion::new_sync(|_| {}), pager.get_sync_type())
                        {
                            Ok(c) => c,
                            Err(err) => {
                                self.storage.on_checkpoint_end(Err(err.clone()))?;
                                return Err(err.into());
                            }
                        };
                        *st = CompleteCheckpointState::AwaitDbFileSync {
                            completion: c,
                            checkpoint_result,
                        };
                    } else {
                        *st = CompleteCheckpointState::RetryHeader {
                            checkpoint_result,
                            retried_crc: false,
                            phase: RetryHeaderPhase::NeedUpdateHeader,
                        };
                    }
                }
                CompleteCheckpointState::AwaitDbFileSync {
                    completion,
                    checkpoint_result,
                } => {
                    if !completion.succeeded() {
                        let c = completion.clone();
                        io_yield_one!(c);
                    }
                    let checkpoint_result =
                        std::mem::replace(checkpoint_result, CheckpointResult::new(0, 0, 0));
                    *st = CompleteCheckpointState::RetryHeader {
                        checkpoint_result,
                        retried_crc: false,
                        phase: RetryHeaderPhase::NeedUpdateHeader,
                    };
                }
                CompleteCheckpointState::RetryHeader {
                    checkpoint_result,
                    retried_crc,
                    phase,
                } => match phase {
                    RetryHeaderPhase::NeedUpdateHeader => {
                        let c = match self.storage.update_header() {
                            Ok(c) => c,
                            Err(err) => {
                                self.storage.on_checkpoint_end(Err(err.clone()))?;
                                return Err(err.into());
                            }
                        };
                        *phase = RetryHeaderPhase::AwaitUpdateHeader(c);
                    }
                    RetryHeaderPhase::AwaitUpdateHeader(completion) => {
                        if !completion.succeeded() {
                            let c = completion.clone();
                            io_yield_one!(c);
                        }
                        if connection.get_sync_mode() != SyncMode::Off {
                            let c = match self.storage.sync(pager.get_sync_type()) {
                                Ok(c) => c,
                                Err(err) => {
                                    self.storage.on_checkpoint_end(Err(err.clone()))?;
                                    return Err(err.into());
                                }
                            };
                            *phase = RetryHeaderPhase::AwaitLogSync(c);
                        } else {
                            let file = self.get_logical_log_file();
                            *phase = RetryHeaderPhase::AwaitCrcCheck {
                                reader: Box::new(StreamingLogicalLogReader::new(file, None)),
                            };
                        }
                    }
                    RetryHeaderPhase::AwaitLogSync(completion) => {
                        if !completion.succeeded() {
                            let c = completion.clone();
                            io_yield_one!(c);
                        }
                        let file = self.get_logical_log_file();
                        *phase = RetryHeaderPhase::AwaitCrcCheck {
                            reader: Box::new(StreamingLogicalLogReader::new(file, None)),
                        };
                    }
                    RetryHeaderPhase::AwaitCrcCheck { reader } => {
                        let header_result = return_if_io!(reader.try_read_header_nonblock());
                        let crc_valid = matches!(header_result, HeaderReadResult::Valid(_));
                        if crc_valid {
                            let checkpoint_result = std::mem::replace(
                                checkpoint_result,
                                CheckpointResult::new(0, 0, 0),
                            );
                            *st = CompleteCheckpointState::DriveFinalTruncate { checkpoint_result };
                        } else {
                            if *retried_crc {
                                let err = LimboError::Corrupt(
                                    "Logical log header CRC mismatch after retry".to_string(),
                                );
                                self.storage.on_checkpoint_end(Err(err.clone()))?;
                                return Err(err.into());
                            }
                            *retried_crc = true;
                            *phase = RetryHeaderPhase::NeedUpdateHeader;
                        }
                    }
                },
                CompleteCheckpointState::DriveFinalTruncate { checkpoint_result } => {
                    match wal.truncate_wal(checkpoint_result, pager.get_sync_type()) {
                        Ok(IOResult::Done(())) => {
                            self.storage.on_checkpoint_end(Ok(checkpoint_result))?;
                        }
                        Ok(IOResult::IO(c)) => {
                            return Ok(IOResult::IO(c));
                        }
                        Err(err) => {
                            self.storage.on_checkpoint_end(Err((*err).clone()))?;
                            return Err(err);
                        }
                    }
                    *st = CompleteCheckpointState::Start;
                    return Ok(IOResult::Done(()));
                }
            }
        }
    }

    /// Rewrite placeholder (negative) root pages in `schema` to the real positive roots a
    /// checkpoint has since materialized. A negative root whose `table_id_to_rootpage` entry
    /// resolves to a positive page means the object's btree is durable; pointing the schema at
    /// it keeps consumers that ignore negative roots (e.g. `integrity_check`, which skips them)
    /// from treating the live page as orphaned. Objects not yet materialized stay negative.
    pub(crate) fn resolve_schema_negative_roots(&self, schema: &mut crate::schema::Schema) {
        let resolve = |root_page: i64| -> Option<i64> {
            if root_page >= 0 {
                return None;
            }
            self.table_id_to_rootpage
                .get(&MVTableId::from(root_page))
                .filter(|e| e.value().is_live())
                .and_then(|e| e.value().root_page)
                .map(|r| r as i64)
        };
        for (_, _, table) in schema.all_tables_mut() {
            let needs = table
                .btree()
                .is_some_and(|b| resolve(b.root_page).is_some());
            if !needs {
                continue;
            }
            let table = Arc::make_mut(table);
            if let Some(btree_table) = table.btree_mut() {
                let btree_table = Arc::make_mut(btree_table);
                if let Some(rp) = resolve(btree_table.root_page) {
                    btree_table.root_page = rp;
                }
            }
        }
        for index in schema.all_indexes_mut() {
            if let Some(rp) = resolve(index.root_page) {
                Arc::make_mut(index).root_page = rp;
            }
        }
    }

    /// Resolve a single (possibly placeholder/negative) root page to the real positive page a
    /// checkpoint has materialized for it, or return it unchanged if not yet materialized.
    pub(crate) fn resolve_root_page(&self, root_page: i64) -> i64 {
        if root_page >= 0 {
            return root_page;
        }
        self.table_id_to_rootpage
            .get(&MVTableId::from(root_page))
            .filter(|e| e.value().is_live())
            .and_then(|e| e.value().root_page)
            .map(|r| r as i64)
            .unwrap_or(root_page)
    }

    /// Replays committed logical-log frames into the in-memory MVCC store.
    /// Only frames with `commit_ts > persistent_tx_ts_max` (the durable replay
    /// boundary from the metadata table) are applied; earlier frames were
    /// already checkpointed. On success, reseeds the MVCC clock and sets the log
    /// writer offset so torn-tail bytes are overwritten. Returns true if any
    /// frames were replayed.
    #[spec(
        ensures: [
            |out| !matches!(out, Ok(IOResult::Done(_))) || !self.has_open_transaction(),
            |out| !matches!(out, Ok(IOResult::Done(_))) || self.store_version_chains_well_formed(),
            |out| !matches!(out, Ok(IOResult::Done(_)))
                || self.clock.peek() > self.store_max_timestamp(),
            |out| !matches!(out, Ok(IOResult::Done(_)))
                || self.last_committed_tx_ts.load(Ordering::SeqCst) >= self.store_max_timestamp(),
            |out| !matches!(out, Ok(IOResult::Done(_))) || self.store_rowids_below_allocators(),
        ],
    )]
    pub fn maybe_recover_logical_log(
        &self,
        connection: &Arc<Connection>,
        st: &mut RecoverLogicalLogState,
    ) -> IOResultOr<bool> {
        loop {
            match st {
                RecoverLogicalLogState::Start => {
                    let file = self.get_logical_log_file();
                    let enc_ctx = self.storage.encryption_ctx();
                    let reader = Box::new(StreamingLogicalLogReader::new(file, enc_ctx));
                    let preserved_tvfs =
                        Self::capture_table_valued_functions(&connection.schema.read());
                    *st = RecoverLogicalLogState::ReadHeader {
                        reader,
                        preserved_tvfs,
                    };
                }
                RecoverLogicalLogState::ReadHeader { reader, .. } => {
                    let header = match return_if_io!(reader.try_read_header_nonblock()) {
                        HeaderReadResult::Valid(header) => Some(header),
                        HeaderReadResult::NoLog => None,
                        HeaderReadResult::Invalid => {
                            return Err(LimboError::Corrupt(
                                "Logical log header corrupt and no WAL recovery available"
                                    .to_string(),
                            )
                            .into());
                        }
                    };
                    if let Some(header) = &header {
                        self.storage.set_header(header.clone());
                    }
                    let header_present = header.is_some();
                    let RecoverLogicalLogState::ReadHeader {
                        reader,
                        preserved_tvfs,
                    } = std::mem::take(st)
                    else {
                        unreachable!("state is ReadHeader");
                    };
                    *st = RecoverLogicalLogState::ReadTxTs {
                        reader,
                        preserved_tvfs,
                        header_present,
                        txts_st: ReadPersistentTxTsMaxState::default(),
                    };
                }
                RecoverLogicalLogState::ReadTxTs {
                    header_present,
                    txts_st,
                    ..
                } => {
                    let header_present = *header_present;
                    let persistent_tx_ts_max = if self.uses_durable_mvcc_metadata(connection) {
                        match return_if_io!(
                            self.try_read_persistent_tx_ts_max_nonblock(connection, txts_st)
                        ) {
                            Some(ts) => ts,
                            None if !header_present => 0,
                            None => {
                                return Err(LimboError::Corrupt(
                                    "Missing MVCC metadata table".to_string(),
                                )
                                .into());
                            }
                        }
                    } else {
                        0
                    };
                    self.durable_txid_max
                        .store(persistent_tx_ts_max, Ordering::SeqCst);
                    self.clock.reset(persistent_tx_ts_max + 1);

                    if !header_present || self.get_logical_log_file().size()? <= LOG_HDR_SIZE as u64
                    {
                        *st = RecoverLogicalLogState::Done;
                        return Ok(IOResult::Done(false));
                    }
                    let RecoverLogicalLogState::ReadTxTs {
                        reader,
                        preserved_tvfs,
                        ..
                    } = std::mem::take(st)
                    else {
                        unreachable!("state is ReadTxTs");
                    };
                    *st = RecoverLogicalLogState::ReadCookie {
                        reader,
                        preserved_tvfs,
                        persistent_tx_ts_max,
                    };
                }
                RecoverLogicalLogState::ReadCookie { .. } => {
                    let fallback_cookie = if self.global_header.read().is_some() {
                        0
                    } else {
                        let pager = connection.pager.load().clone();
                        return_if_io!(pager.with_header(|header| header.schema_cookie)).get()
                    };
                    let RecoverLogicalLogState::ReadCookie {
                        reader,
                        preserved_tvfs,
                        persistent_tx_ts_max,
                    } = std::mem::take(st)
                    else {
                        unreachable!("state is ReadCookie");
                    };
                    let stmt = connection.prepare_engine_metadata_read(
                        "SELECT rowid, type, name, tbl_name, rootpage, sql FROM sqlite_schema",
                    )?;
                    let stmt = Some(Box::new(stmt));
                    *st = RecoverLogicalLogState::QuerySchema {
                        reader,
                        preserved_tvfs,
                        persistent_tx_ts_max,
                        cookie: fallback_cookie,
                        stmt,
                        schema_rows: HashMap::default(),
                    };
                }
                RecoverLogicalLogState::QuerySchema {
                    stmt, schema_rows, ..
                } => {
                    if let Some(stmt) = stmt {
                        return_if_io!(stmt.run_with_row_callback_nonblock(|row| {
                            let rowid = row.get::<i64>(0)?;
                            let values = (1..=5)
                                .map(|i| row.get_value(i).clone())
                                .collect::<Vec<_>>();
                            schema_rows.insert(
                                rowid,
                                ImmutableRecord::from_values(&values, values.len())?,
                            );
                            Ok(())
                        }));
                    }
                    let RecoverLogicalLogState::QuerySchema {
                        reader,
                        preserved_tvfs,
                        persistent_tx_ts_max,
                        cookie,
                        schema_rows,
                        ..
                    } = std::mem::take(st)
                    else {
                        unreachable!("state is QuerySchema");
                    };
                    let current_schema = connection.schema.read().clone();
                    *st = RecoverLogicalLogState::Replay {
                        ctx: Box::new(RecoverCtx {
                            reader,
                            preserved_table_valued_functions: preserved_tvfs,
                            cookie,
                            persistent_tx_ts_max,
                            replay_cutoff_ts: persistent_tx_ts_max,
                            max_commit_ts_seen: persistent_tx_ts_max,
                            schema_rows,
                            state_table_ids: None,
                            dropped_root_pages: HashSet::default(),
                            current_schema,
                            index_infos: HashMap::default(),
                        }),
                    };
                }
                RecoverLogicalLogState::Replay { ctx } => {
                    turso_assert_reachable!("MVCC recovery (replaying a frame)");
                    loop {
                        let Some(frame) = return_if_io!(ctx.reader.next_frame()) else {
                            let recovered_offset = ctx.reader.last_valid_offset() as u64;
                            let recovered_running_crc = ctx.reader.running_crc();
                            self.storage.restore_logical_log_state_after_recovery(
                                recovered_offset,
                                recovered_running_crc,
                            );
                            break;
                        };
                        self.recover_process_frame(connection, ctx, frame)?;
                    }
                    let max_commit_ts_seen = ctx.max_commit_ts_seen;
                    let persistent_tx_ts_max = ctx.persistent_tx_ts_max;
                    let dropped_root_pages = std::mem::take(&mut ctx.dropped_root_pages);
                    assert!(
                        max_commit_ts_seen >= persistent_tx_ts_max,
                        "replay clock would rewind below metadata boundary: max_commit_ts_seen={max_commit_ts_seen} persistent_tx_ts_max={persistent_tx_ts_max}"
                    );
                    connection.with_schema_mut(|schema| {
                        schema.dropped_root_pages = dropped_root_pages;
                    })?;
                    if let Some(header) = self.global_header.read().as_ref() {
                        connection.with_schema_mut(|schema| {
                            schema.schema_version = header.schema_cookie.get();
                        })?;
                    }
                    *connection.db.schema.lock() = connection.schema.read().clone();
                    self.clock.reset(max_commit_ts_seen + 1);
                    self.last_committed_tx_ts
                        .store(max_commit_ts_seen, Ordering::SeqCst);
                    *st = RecoverLogicalLogState::Done;
                    return Ok(IOResult::Done(true));
                }
                RecoverLogicalLogState::Done => {
                    return Ok(IOResult::Done(false));
                }
            }
        }
    }

    /// Replay a single committed logical-log transaction frame into the MVCC
    /// store. Fully synchronous (the only recovery IO is reading the next frame,
    /// driven by the caller); operates on accumulators borrowed from `ctx`.
    ///
    /// A same-transaction create-then-drop leaves a delete of a sqlite_schema rowid absent from
    /// the merged state; replay treats that as a legal no-op, not corruption.
    #[aristo::intent(
        "Replaying a committed logical-log transaction never aborts with a corruption error",
        id = "mvcc_recovery_total_on_committed_log",
        verify = "full"
    )]
    #[spec(
        // Commit timestamps do not increase along the log: a transaction gets
        // its timestamp before it takes the commit lock or joins a group
        // commit batch. Thus the spec does not require an order of frames, and
        // checks each version chain that the frame changes instead.
        requires: frame
            .first()
            .is_some_and(|first| frame.iter().all(|op| op.commit_ts() == first.commit_ts())),
        captures: [
            ctx.max_commit_ts_seen.max(frame.first().map_or(0, ParsedOp::commit_ts))
                as expected_max_commit_ts,
            frame.first().is_some_and(|op| op.commit_ts() > ctx.replay_cutoff_ts) as replayed,
            frame
                .iter()
                .filter_map(|op| match op {
                    ParsedOp::UpsertTable { rowid, .. } | ParsedOp::DeleteTable { rowid, .. } => {
                        Some(rowid.clone())
                    }
                    _ => None,
                })
                .collect::<Vec<_>>() as table_rowids,
            frame
                .iter()
                .filter_map(|op| match op {
                    ParsedOp::UpsertTable { rowid, .. } => Some(rowid.clone()),
                    _ => None,
                })
                .collect::<Vec<_>>() as upserted_rowids,
        ],
        ensures: [
            |out| out.is_err() || ctx.max_commit_ts_seen == expected_max_commit_ts,
            |out| out.is_err()
                || !replayed
                || upserted_rowids.iter().all(|rowid| self.rowid_below_allocator(rowid)),
            |out| out.is_err()
                || !replayed
                || table_rowids.iter().all(|rowid| {
                    self.rows
                        .get(rowid)
                        .is_none_or(|entry| version_chain_well_formed(&entry.value().read()))
                }),
        ],
    )]
    fn recover_process_frame(
        &self,
        connection: &Arc<Connection>,
        ctx: &mut RecoverCtx,
        frame: Vec<ParsedOp>,
    ) -> Result<()> {
        let mut max_commit_ts_seen = ctx.max_commit_ts_seen;
        let replay_cutoff_ts = ctx.replay_cutoff_ts;
        let cookie = ctx.cookie;
        let mut schema_rows = std::mem::take(&mut ctx.schema_rows);
        let mut dropped_root_pages = std::mem::take(&mut ctx.dropped_root_pages);
        let mut current_schema = ctx.current_schema.clone();
        let mut index_infos = std::mem::take(&mut ctx.index_infos);

        let install_schema = |schema: Arc<Schema>| {
            *connection.schema.write() = schema.clone();
            *connection.db.schema.lock() = schema;
        };

        let root_page_for_index = |index_id: MVTableId| -> i64 {
            self.current_root_page(&index_id)
                .map(|value| value as i64)
                .unwrap_or_else(|| i64::from(index_id))
        };

        let find_index_info =
            |schema: &Schema, root_page: i64| -> Result<Option<Arc<IndexInfo>>, TryReserveError> {
                schema
                    .all_indexes()
                    .find(|idx| idx.root_page == root_page)
                    .map(|idx| {
                        IndexInfo::new_from_index_in(idx.as_ref(), self.alloc.clone()).map(Arc::new)
                    })
                    .transpose()
            };

        let schema_has_index_root = |schema: &Schema, root_page: i64| -> bool {
            schema.all_indexes().any(|idx| idx.root_page == root_page)
        };

        let parsed_op_commit_ts = |op: &ParsedOp| match op {
            ParsedOp::UpsertTable { commit_ts, .. }
            | ParsedOp::DeleteTable { commit_ts, .. }
            | ParsedOp::UpsertIndex { commit_ts, .. }
            | ParsedOp::DeleteIndex { commit_ts, .. }
            | ParsedOp::UpdateHeader { commit_ts, .. } => *commit_ts,
        };
        'frame: {
            let frame_commit_ts = parsed_op_commit_ts(
                frame
                    .first()
                    .expect("next_frame should not return an empty frame"),
            );
            max_commit_ts_seen = max_commit_ts_seen.max(frame_commit_ts);
            if frame_commit_ts <= replay_cutoff_ts {
                break 'frame;
            }

            // Work out what sqlite_schema will look like after this transaction,
            // before applying any row/index changes from the transaction.
            //
            // Why this is necessary:
            // - CREATE INDEX can log index-entry inserts in the same frame as the
            //   sqlite_schema insert for the new index. Those index-entry inserts
            //   need the post-frame schema.
            // - DROP INDEX can log DELETE_INDEX entries for b-tree index entries
            //   that existed before the transaction. Those deletes still need the
            //   pre-frame schema, because the final schema no longer has idx.
            // - ALTER TABLE can delete and reinsert the same table's sqlite_schema
            //   row while also logging table/index DML. Installing the schema after
            //   only the delete would create an impossible in-between schema:
            //   sqlite_schema may still contain idx while the table row for t is
            //   temporarily absent.
            //
            // So recovery stages sqlite_schema into `schema_rows_after`, builds a
            // post-frame Schema from that staged map, and keeps the installed
            // `current_schema` unchanged until every op in the frame has replayed.
            // Most transaction frames do not change sqlite_schema, so clone the
            // schema row map only if this frame actually writes sqlite_schema.
            let mut schema_rows_after: Option<HashMap<i64, ImmutableRecord>> = None;
            for parsed_op in &frame {
                match parsed_op {
                    ParsedOp::UpsertTable {
                        rowid,
                        record_bytes,
                        ..
                    } if rowid.table_id == SQLITE_SCHEMA_MVCC_TABLE_ID => {
                        let schema_rows_after =
                            schema_rows_after.get_or_insert_with(|| schema_rows.clone());
                        // Reject a malformed row before staging it.
                        SqliteSchemaRow::from_record_bytes(record_bytes)?;
                        crate::with_mv_store_allocation_site!(SchemaRowPayload, {
                            schema_rows_after.insert(
                                rowid.row_id.to_int_or_panic(),
                                ImmutableRecord::from_bin_record(
                                    crate::types::value_blob_from_slice(record_bytes)?,
                                ),
                            );
                        });
                    }
                    ParsedOp::DeleteTable { rowid, .. }
                        if rowid.table_id == SQLITE_SCHEMA_MVCC_TABLE_ID =>
                    {
                        let schema_rows_after =
                            schema_rows_after.get_or_insert_with(|| schema_rows.clone());
                        schema_rows_after.remove(&rowid.row_id.to_int_or_panic());
                    }
                    _ => {}
                }
            }
            // A frame can write a `CREATE TYPE` and a table with a column of that type, so
            // the frame's schema gets the state rows that the frame writes.
            let state_tables = connection.dialect().facts().schema.state_tables;
            let mut state_rows = Vec::new();
            if !state_tables.is_empty() {
                if ctx.state_table_ids.is_none() || schema_rows_after.is_some() {
                    let records = schema_rows_after
                        .as_ref()
                        .unwrap_or(&schema_rows)
                        .values()
                        .map(|record| record.get_payload());
                    let ids = state_table_root_pages(state_tables, records)?
                        .into_iter()
                        .map(|(table, root_page)| {
                            (self.get_table_id_from_root_page(root_page), table)
                        })
                        .collect();
                    ctx.state_table_ids = Some(ids);
                }
                let ids = ctx
                    .state_table_ids
                    .as_deref()
                    .expect("the ids of the state tables are set before this");
                for parsed_op in &frame {
                    let (rowid, record) = match parsed_op {
                        ParsedOp::UpsertTable {
                            rowid,
                            record_bytes,
                            ..
                        } => (rowid, Some(record_bytes)),
                        ParsedOp::DeleteTable { rowid, .. } => (rowid, None),
                        _ => continue,
                    };
                    let Some((_, table)) = ids.iter().find(|(id, _)| *id == rowid.table_id) else {
                        continue;
                    };
                    state_rows.push(crate::dialect::SchemaStateRow {
                        table,
                        rowid: rowid.row_id.to_int_or_panic(),
                        values: record
                            .map(|record| {
                                ImmutableRecordRef::from_bin_record(record).get_values_owned()
                            })
                            .transpose()?
                            // The dialect API takes a std Vec and the record gives a Vec of
                            // core's allocator. On stable they are the same type.
                            .map(|values| values.into_iter().collect()),
                    });
                }
                if !state_rows.is_empty() && schema_rows_after.is_none() {
                    schema_rows_after = Some(schema_rows.clone());
                }
            }
            // schema_rows_after is Some if the frame changes the schema
            let schema_rows_after = schema_rows_after;

            let schema_after = match schema_rows_after.as_ref() {
                Some(schema_rows_after) => Some(
                    self.build_schema_from_rows(
                        connection,
                        schema_rows_after
                            .iter()
                            .map(|(rowid, record)| (*rowid, record.get_payload())),
                        DialectStateRows::Changes(&state_rows),
                        self.global_schema_cookie().unwrap_or(cookie),
                        &ctx.preserved_table_valued_functions,
                    )?,
                ),
                None => None,
            };

            if schema_rows_after.is_some() {
                // Cached IndexInfo values are tied to a specific schema. Clear
                // before decoding a schema-changing frame so this frame chooses
                // from its own before/after schema pair.
                index_infos.clear();
            }

            {
                let should_skip_index_op = |parsed_op: &ParsedOp| -> bool {
                    let Some(schema_after) = schema_after.as_ref() else {
                        return false;
                    };

                    match parsed_op {
                        ParsedOp::UpsertIndex { table_id, .. } => {
                            let root_page = root_page_for_index(*table_id);
                            !schema_has_index_root(schema_after, root_page)
                        }
                        ParsedOp::DeleteIndex { table_id, .. } => {
                            let root_page = root_page_for_index(*table_id);
                            !schema_has_index_root(&current_schema, root_page)
                        }
                        _ => false,
                    }
                };

                let mut get_index_info = |index_id: MVTableId,
                                          op_kind: IndexOpKind|
                 -> Result<Arc<IndexInfo>> {
                    if let Some(index_info) = index_infos.get(&(index_id, op_kind)) {
                        return Ok(index_info.clone());
                    }

                    let root_page = root_page_for_index(index_id);
                    let before = find_index_info(&current_schema, root_page)?;
                    let after = schema_after
                        .as_ref()
                        .map(|schema| find_index_info(schema, root_page))
                        .transpose()?
                        .flatten();

                    // The logical log tells us whether an index entry is being
                    // inserted or deleted, but it stores only encoded key bytes
                    // plus the index root page. The recovery loop below skips
                    // index ops that cannot affect the final state of this
                    // frame before those bytes are decoded. For the remaining
                    // ops, pick the schema view that owns the entry at the
                    // frame boundary:
                    //
                    // - UPSERT_INDEX writes an entry that survives after the
                    //   transaction. In a schema-changing frame, the index must
                    //   exist in the post-frame schema.
                    // - DELETE_INDEX removes an entry that existed before the
                    //   transaction. In a schema-changing frame, the index must
                    //   exist in the pre-frame schema.
                    // - If the frame does not change schema, `current_schema` is
                    //   both the before and after schema.
                    let index_info = match op_kind {
                        IndexOpKind::Upsert if schema_after.is_some() => after,
                        IndexOpKind::Delete if schema_after.is_some() => before,
                        IndexOpKind::Upsert | IndexOpKind::Delete => before,
                    }
                    .ok_or_else(|| {
                        let expected_schema = match op_kind {
                            IndexOpKind::Upsert if schema_after.is_some() => "post-frame",
                            IndexOpKind::Delete if schema_after.is_some() => "pre-frame",
                            IndexOpKind::Upsert | IndexOpKind::Delete => "current",
                        };
                        LimboError::InternalError(format!(
                            "Index with root page {root_page} not found in {expected_schema} schema while recovering logical log",
                        ))
                    })?;
                    index_infos.insert((index_id, op_kind), index_info.clone());
                    Ok(index_info)
                };

                for parsed_op in frame {
                    // Some index writes are real while the transaction is
                    // running, but have no meaning at either durable boundary.
                    //
                    // Example: UPDATE a row so it writes a new entry into
                    // idx_old, then DROP INDEX idx_old before COMMIT. The
                    // UPSERT_INDEX for idx_old is not part of the database
                    // after the transaction, and the post-frame schema no
                    // longer has CREATE INDEX text for idx_old. Decoding it
                    // against the pre-frame schema would preserve an index
                    // entry for an index that was dropped. Decoding it against
                    // the post-frame schema is impossible. The correct action
                    // is to skip it.
                    //
                    // The opposite case is a DELETE_INDEX for an index created
                    // earlier in the same frame. There was no pre-frame index
                    // entry in the database file, so that delete also has no
                    // durable work to do.
                    if should_skip_index_op(&parsed_op) {
                        continue;
                    }

                    let next_rec = ctx.reader.parsed_op_to_streaming_in(
                        parsed_op,
                        &mut get_index_info,
                        self.alloc.clone(),
                    )?;

                    tracing::trace!("next_rec {next_rec:?}");

                    match next_rec {
                        StreamingResult::UpsertTableRow {
                            row,
                            rowid,
                            commit_ts,
                            btree_resident,
                        } => {
                            max_commit_ts_seen = max_commit_ts_seen.max(commit_ts);
                            if commit_ts <= replay_cutoff_ts {
                                continue;
                            }
                            let is_schema_row = rowid.table_id == SQLITE_SCHEMA_MVCC_TABLE_ID;
                            if is_schema_row {
                                let SqliteSchemaRow {
                                    row_type,
                                    root_page,
                                    sql,
                                    ..
                                } = SqliteSchemaRow::from_record_bytes(row.payload())?;
                                let has_btree = match row_type {
                                    "index" => root_page != 0,
                                    "table" => !sql.is_some_and(|sql| {
                                        crate::dialect::sql_is_create_virtual_table(
                                            connection.dialect().as_ref(),
                                            sql,
                                        )
                                    }),
                                    _ => false,
                                };
                                if has_btree {
                                    if root_page == 0 {
                                        return Err(LimboError::Corrupt(format!(
                                            "sqlite_schema root_page=0 for btree {row_type}"
                                        )));
                                    }
                                    if root_page < 0 {
                                        let table_id = self.get_table_id_from_root_page(root_page);
                                        if let Some(entry) =
                                            self.table_id_to_rootpage.get(&table_id)
                                        {
                                            if let Some(value) = entry.value().root_page {
                                                panic!(
                                                    "Logical log contains an insertion of a sqlite_schema record that has both a negative root page and a positive root page: {root_page} & {value}"
                                                );
                                            }
                                        }
                                        self.insert_table_id_to_rootpage(table_id, None);
                                    } else {
                                        dropped_root_pages.remove(&root_page);
                                        let table_id = self.get_table_id_from_root_page(root_page);
                                        let Some(entry) = self.table_id_to_rootpage.get(&table_id)
                                        else {
                                            panic!(
                                                "Logical log contains root page reference {root_page} that does not exist in the table_id_to_rootpage map"
                                            );
                                        };
                                        let Some(value) = entry.value().root_page else {
                                            panic!(
                                                "Logical log contains root page reference {root_page} that does not have a root page in the table_id_to_rootpage map"
                                            );
                                        };
                                        turso_assert_eq!(value, root_page as u64, "logical log root page does not match table_id_to_rootpage map", { "root_page": root_page, "map_value": value });
                                    }
                                } else if root_page != 0 {
                                    return Err(LimboError::Corrupt(format!(
                                        "sqlite_schema root_page must be 0 for {row_type}, got {root_page}"
                                    )));
                                }
                                let rowid_int = rowid.row_id.to_int_or_panic();
                                crate::with_mv_store_allocation_site!(SchemaRowPayload, {
                                    schema_rows.insert(
                                        rowid_int,
                                        ImmutableRecord::from_bin_record(
                                            crate::types::value_blob_from_slice(row.payload())?,
                                        ),
                                    );
                                });
                            } else if self.table_id_to_rootpage.get(&rowid.table_id).is_none() {
                                // Data row references a table_id not yet in the map. This can happen
                                // with logs written before the schema-first serialization fix: in a
                                // same-transaction CREATE TABLE + INSERT + DROP TABLE, data rows were
                                // serialized before the schema INSERT that registers the table_id.
                                // The schema INSERT (or DELETE) for this table will follow later in
                                // this transaction frame, so we register the table_id now.
                                self.insert_table_id_to_rootpage(rowid.table_id, None);
                            }

                            let version_id = self.get_version_id();
                            let row_version = RowVersion {
                                id: version_id,
                                begin: crate::mvcc::database::PackedTs::pack(Some(
                                    TxTimestampOrID::Timestamp(commit_ts),
                                )),
                                end: crate::mvcc::database::PackedTs::pack(None),
                                data: row.data.clone(),
                                btree_resident,
                                materialized_at: crate::mvcc::database::WalPos::ORIGIN,
                            };
                            {
                                let entry = self.get_or_create_table_row_entry(rowid.clone())?;
                                let mut versions = entry.value().write();
                                self.insert_version_raw(&mut versions, row_version)?;
                            }
                            let allocator = self.get_rowid_allocator(&rowid.table_id);
                            allocator.insert_row_id_maybe_update(rowid.row_id.to_int_or_panic());
                        }
                        StreamingResult::DeleteTableRow {
                            rowid, commit_ts, ..
                        } => {
                            max_commit_ts_seen = max_commit_ts_seen.max(commit_ts);
                            if commit_ts <= replay_cutoff_ts {
                                continue;
                            }
                            if self.table_id_to_rootpage.get(&rowid.table_id).is_none() {
                                // See comment in UpsertTableRow: old logs may have data rows
                                // serialized before the schema INSERT that registers the table_id.
                                self.insert_table_id_to_rootpage(rowid.table_id, None);
                            }
                            let tombstone_row = crate::with_mv_store_allocation_site!(
                                RowPayload,
                                if rowid.table_id == SQLITE_SCHEMA_MVCC_TABLE_ID {
                                    let rowid_int = rowid.row_id.to_int_or_panic();
                                    if let Some(record) = schema_rows.get(&rowid_int) {
                                        // Preserve the pre-delete sqlite_schema record in recovered
                                        // tombstones so checkpoint can still recover B-tree identity.
                                        Row::new_table_row_in(
                                            rowid.clone(),
                                            record.as_blob(),
                                            self.alloc.clone(),
                                        )?
                                    } else {
                                        Row::new_table_row_in(
                                            rowid.clone(),
                                            &[],
                                            self.alloc.clone(),
                                        )?
                                    }
                                } else {
                                    Row::new_table_row_in(rowid.clone(), &[], self.alloc.clone())?
                                }
                            );
                            if let Some(versions) = self.rows.get(&rowid) {
                                // Row exists in memory — try to find the current (non-ended) version
                                // that was committed before this delete, and mark it as ended. If no
                                // such version exists (e.g. it was already GC'd or this is a B-tree
                                // resident row not yet in memory), insert a tombstone instead.
                                let mut versions = versions.value().write();
                                if let Some(existing) = versions.iter_mut().rev().find(|rv| {
                                    rv.end().is_none()
                                        && matches!(rv.begin(), Some(TxTimestampOrID::Timestamp(b)) if b < commit_ts)
                                }) {
                                    existing.set_end(Some(TxTimestampOrID::Timestamp(commit_ts)));
                                } else {
                                    let version_id = self.get_version_id();
                                    let row_version = RowVersion {
                                        id: version_id,
                                        begin: crate::mvcc::database::PackedTs::pack(None),
                                        end: crate::mvcc::database::PackedTs::pack(Some(
                                            TxTimestampOrID::Timestamp(commit_ts),
                                        )),
                                        data: tombstone_row.data.clone(),
                                        // The version this delete ends was not replayed, so its
                                        // frame is at or below the durable replay boundary: the
                                        // deleted row is in the DB file. Mark the tombstone
                                        // btree-resident so checkpoint applies the delete even
                                        // though the logged flag predates the row becoming durable.
                                        btree_resident: true,
                                        materialized_at: crate::mvcc::database::WalPos::ORIGIN,
                                    };
                                    self.insert_version_raw(&mut versions, row_version)?;
                                }
                            } else {
                                let version_id = self.get_version_id();
                                let row_version = RowVersion {
                                    id: version_id,
                                    begin: crate::mvcc::database::PackedTs::pack(None),
                                    end: crate::mvcc::database::PackedTs::pack(Some(
                                        TxTimestampOrID::Timestamp(commit_ts),
                                    )),
                                    data: tombstone_row.data,
                                    // Same invariant as above: no replayed version means the
                                    // deleted row is already durable in the DB file.
                                    btree_resident: true,
                                    materialized_at: crate::mvcc::database::WalPos::ORIGIN,
                                };
                                let entry = self.get_or_create_table_row_entry(rowid.clone())?;
                                let mut versions = entry.value().write();
                                self.insert_version_raw(&mut versions, row_version)?;
                            }
                            if rowid.table_id == SQLITE_SCHEMA_MVCC_TABLE_ID {
                                let rowid_int = rowid.row_id.to_int_or_panic();
                                let Some(record) = schema_rows.get(&rowid_int) else {
                                    // this can happen if a row in sqlite_schema was inserted and then
                                    // deleted in the same transaction (ex: a CREATE TABLE followed by a DROP TABLE)
                                    continue;
                                };
                                let SqliteSchemaRow {
                                    row_type,
                                    root_page,
                                    ..
                                } = SqliteSchemaRow::from_record_bytes(record.get_payload())?;
                                if (row_type == "table" || row_type == "index") && root_page > 0 {
                                    dropped_root_pages.insert(root_page);
                                }
                                schema_rows.remove(&rowid_int);
                            }
                        }
                        StreamingResult::UpsertIndexRow {
                            row,
                            rowid,
                            commit_ts,
                            btree_resident,
                        } => {
                            max_commit_ts_seen = max_commit_ts_seen.max(commit_ts);
                            if commit_ts <= replay_cutoff_ts {
                                continue;
                            }
                            let version_id = self.get_version_id();
                            let row_version = RowVersion {
                                id: version_id,
                                begin: crate::mvcc::database::PackedTs::pack(Some(
                                    TxTimestampOrID::Timestamp(commit_ts),
                                )),
                                end: crate::mvcc::database::PackedTs::pack(None),
                                data: row.data.clone(),
                                btree_resident,
                                materialized_at: crate::mvcc::database::WalPos::ORIGIN,
                            };
                            let RowKey::Record(sortable_key) = rowid.row_id.clone() else {
                                panic!("Index writes must be to a record");
                            };
                            self.insert_index_version(rowid.table_id, sortable_key, row_version)?;
                        }
                        StreamingResult::DeleteIndexRow {
                            row,
                            rowid,
                            commit_ts,
                            ..
                        } => {
                            max_commit_ts_seen = max_commit_ts_seen.max(commit_ts);
                            if commit_ts <= replay_cutoff_ts {
                                continue;
                            }
                            let RowKey::Record(sortable_key) = rowid.row_id.clone() else {
                                panic!("Index writes must be to a record");
                            };
                            let sortable_key =
                                self.get_or_create_index_key_arc(rowid.table_id, sortable_key)?;
                            if let Some(index_map) = self.index_rows.get(&rowid.table_id) {
                                if let Some(versions) = index_map.value().get(&sortable_key) {
                                    let mut versions = versions.value().write();
                                    if let Some(existing) = versions.iter_mut().rev().find(|rv| {
                                rv.end().is_none()
                                    && matches!(rv.begin(), Some(TxTimestampOrID::Timestamp(b)) if b < commit_ts)
                            }) {
                                existing.set_end(Some(TxTimestampOrID::Timestamp(commit_ts)));
                                continue;
                            }
                                }
                            }
                            let version_id = self.get_version_id();
                            let row_version = RowVersion {
                                id: version_id,
                                begin: crate::mvcc::database::PackedTs::pack(None),
                                end: crate::mvcc::database::PackedTs::pack(Some(
                                    TxTimestampOrID::Timestamp(commit_ts),
                                )),
                                data: row.data.clone(),
                                // The index entry this delete ends was not replayed, so its
                                // frame is at or below the durable replay boundary: the entry
                                // is in the DB file. Mark the tombstone btree-resident so
                                // checkpoint applies the delete even though the logged flag
                                // predates the entry becoming durable (e.g. a checkpoint that
                                // failed after its pager commit).
                                btree_resident: true,
                                materialized_at: crate::mvcc::database::WalPos::ORIGIN,
                            };
                            self.insert_index_version(rowid.table_id, sortable_key, row_version)?;
                        }
                        StreamingResult::UpdateHeader { header, commit_ts } => {
                            max_commit_ts_seen = max_commit_ts_seen.max(commit_ts);
                            if commit_ts <= replay_cutoff_ts {
                                continue;
                            }
                            // Recovery applies only post-boundary header ops; the same value is later
                            // staged to pager page-1 during checkpoint.
                            self.global_header.write().replace(header);
                        }
                    }
                }
            }

            if schema_rows_after.is_some() {
                // Now that all table and index ops from this transaction have
                // been replayed, publish the frame's final schema. No later index
                // op from this frame can observe a half-applied sqlite_schema.
                let schema_rows_after =
                    schema_rows_after.expect("schema_rows_after must exist when schema changed");
                let schema_after = schema_after
                    .expect("schema_after must exist when frame_changes_schema is true");
                schema_rows = schema_rows_after;
                install_schema(schema_after.clone());
                current_schema = schema_after;
                // The frame may have decoded DROP INDEX entries using the
                // pre-frame schema. Do not carry those IndexInfo values into
                // later frames after current_schema has changed.
                index_infos.clear();
            }
        }

        ctx.max_commit_ts_seen = max_commit_ts_seen;
        ctx.schema_rows = schema_rows;
        ctx.dropped_root_pages = dropped_root_pages;
        ctx.current_schema = current_schema;
        ctx.index_infos = index_infos;
        Ok(())
    }

    /// The schema cookie in `global_header`, if a header has been loaded.
    fn global_schema_cookie(&self) -> Option<u32> {
        self.global_header
            .read()
            .as_ref()
            .map(|header| header.schema_cookie.get())
    }

    /// Build a `Schema` from `sqlite_schema` records, given as (rowid, record).
    /// The dialect state comes from `state_rows`.
    fn build_schema_from_rows<'r>(
        &self,
        connection: &Arc<Connection>,
        schema_rows: impl IntoIterator<Item = (i64, &'r [u8])>,
        state_rows: DialectStateRows<'_>,
        schema_cookie: u32,
        preserved_table_valued_functions: &[Arc<crate::vtab::VirtualTable>],
    ) -> Result<Arc<Schema>> {
        let mut fresh = connection.db.new_schema()?;
        fresh.schema_version = schema_cookie;
        Self::rehydrate_table_valued_functions(&mut fresh, preserved_table_valued_functions);
        // The dialect state comes before the tables, because a table can have a column of
        // a type that only the dialect state has.
        let dialect = connection.dialect();
        match state_rows {
            DialectStateRows::Changes(rows) => {
                fresh
                    .dialect_schema
                    .clone_from(&connection.schema.read().dialect_schema);
                if !rows.is_empty() {
                    dialect.apply_schema_state_rows(&mut fresh, rows)?;
                }
            }
            // A dialect without state tables has no state that rows give.
            DialectStateRows::All(rows) if dialect.facts().schema.state_tables.is_empty() => {
                turso_assert!(
                    rows.is_empty(),
                    "a dialect without state tables has no state rows"
                );
                fresh
                    .dialect_schema
                    .clone_from(&connection.schema.read().dialect_schema);
            }
            DialectStateRows::All(rows) => dialect.apply_schema_state_rows(&mut fresh, rows)?,
        }
        let mut unbuilt = crate::schema::UnbuiltViewsAndIndexes::default();
        let syms = connection.syms.read();
        let mv_store = connection.db.get_mv_store().clone();

        let mut schema_rows: Vec<(i64, &[u8])> = schema_rows.into_iter().collect();
        schema_rows.sort_unstable_by_key(|(rowid, _)| *rowid);
        for (_, record) in schema_rows {
            let row = SqliteSchemaRow::from_record_bytes(record)?;
            // A negative root is a not-yet-materialized placeholder. If a (passive) checkpoint
            // has since materialized this object, resolve to its real positive root so the
            // rebuilt schema reflects the btree page — otherwise integrity_check skips the
            // negative root and reports its materialized page as orphaned ("never used").
            let root_page = self.resolve_root_page(row.root_page);
            let attached_resolver = |alias: &str| -> Option<usize> {
                connection
                    .current_qualifiers()
                    .database_id(&crate::util::normalize_ident(
                        connection.ident_rules(),
                        alias,
                    ))
            };
            fresh.handle_schema_row(
                row.row_type,
                row.name,
                row.table_name,
                root_page,
                row.sql,
                &syms,
                &mut unbuilt,
                &attached_resolver,
                connection.dialect().as_ref(),
            )?;
        }
        fresh.populate_views_then_indices(
            &connection.dialect(),
            &syms,
            unbuilt,
            mv_store.is_some(),
            // Recovery is part of an open, and the open's load steps run after it.
            crate::schema::StoredBindFailure::of_load(connection.dialect().as_ref()),
        )?;

        Ok(Arc::new(fresh))
    }

    pub fn set_checkpoint_threshold(&self, threshold: i64) {
        self.storage.set_checkpoint_threshold(threshold)
    }

    pub(crate) fn checkpoint_threshold(&self) -> i64 {
        self.storage.checkpoint_threshold()
    }

    /// Returns an error if the transaction `tx_id` ended. A statement can still read after
    /// its transaction ends, for example after a failed INSERT OR ROLLBACK.
    pub(super) fn check_tx_exists(&self, tx_id: TxID) -> Result<()> {
        if self.txs.get(&tx_id).is_none() {
            return Err(LimboError::NoSuchTransactionID(tx_id.to_string()));
        }
        Ok(())
    }

    /// Whether the logical log has reached the checkpoint threshold, so that the next commit
    /// starts a checkpoint.
    pub fn should_checkpoint(&self) -> bool {
        self.storage.should_checkpoint()
    }

    pub(crate) fn get_real_table_id(&self, table_id: i64) -> i64 {
        self.current_root_page(&MVTableId::from(table_id))
            .map_or(table_id, |root_page| root_page as i64)
    }

    /// Spec helper: true when a version chain still has a `TxID` stamp of
    /// `tx_id`. It looks at each chain of `write_set`, and at most at
    /// `SPEC_TXID_SCAN_LIMIT` other chains of the store. It takes each chain
    /// lock for reading, one at a time.
    ///
    /// Commits and rollbacks change only the chains of the write set, so the
    /// write set must be free of stamps. The scan of the store also finds a
    /// stamp in a chain that is missing from the write set. The specs run this
    /// on each commit and rollback, so a larger scan limit makes the tests that
    /// commit many times on a big store quadratic.
    #[cfg(anodized_panic)]
    fn store_has_txid_ref(&self, tx_id: TxID, write_set: &[RowVersions<A>]) -> bool {
        const SPEC_TXID_SCAN_LIMIT: usize = 1024;
        let table_chains = self.rows.iter().map(|entry| entry.value().clone());
        let index_chains = self.index_rows.iter().flat_map(|index| {
            index
                .value()
                .iter()
                .take(SPEC_TXID_SCAN_LIMIT)
                .map(|entry| entry.value().clone())
                .collect::<Vec<_>>()
        });
        let store_chains = table_chains.chain(index_chains).take(SPEC_TXID_SCAN_LIMIT);
        write_set
            .iter()
            .cloned()
            .chain(store_chains)
            .any(|chain| chain_has_version_written_by(&chain.read(), tx_id))
    }

    /// Spec helper: the version chains in the write set of `tx_id`, or none
    /// when the transaction is not in the store.
    #[cfg(anodized_panic)]
    fn spec_write_set_chains(&self, tx_id: TxID) -> Vec<RowVersions<A>> {
        self.txs.get(&tx_id).map_or_else(Vec::new, |tx| {
            tx.value()
                .write_set
                .lock()
                .iter()
                .map(|(_, chain)| chain.clone())
                .collect()
        })
    }

    /// Spec helper: up to `SPEC_STORE_SCAN_LIMIT` version chains of the store.
    /// The row id is `Some` for a table row and `None` for an index entry.
    #[cfg(anodized_panic)]
    fn spec_store_chains(&self) -> Vec<(Option<RowID>, RowVersions<A>)> {
        const SPEC_STORE_SCAN_LIMIT: usize = 100_000;
        let table_chains = self
            .rows
            .iter()
            .map(|entry| (Some(entry.key().clone()), entry.value().clone()));
        let index_chains = self.index_rows.iter().flat_map(|index| {
            index
                .value()
                .iter()
                .map(|entry| (None, entry.value().clone()))
                .collect::<Vec<_>>()
        });
        table_chains
            .chain(index_chains)
            .take(SPEC_STORE_SCAN_LIMIT)
            .collect()
    }

    /// Spec helper: true when a transaction is active or preparing.
    #[cfg(anodized_panic)]
    fn has_open_transaction(&self) -> bool {
        self.txs.iter().any(|entry| {
            matches!(
                entry.value().state.load(),
                TransactionState::Active | TransactionState::Preparing(_)
            )
        })
    }

    /// Spec helper: true when the committed lifetimes of each version chain
    /// are well formed.
    #[cfg(anodized_panic)]
    fn store_version_chains_well_formed(&self) -> bool {
        self.spec_store_chains()
            .iter()
            .all(|(_, chain)| version_chain_well_formed(&chain.read()))
    }

    /// Spec helper: the largest commit timestamp in a begin or end of a version
    /// in the store, or 0 if there is none.
    #[cfg(anodized_panic)]
    fn store_max_timestamp(&self) -> u64 {
        let timestamp = |ts: Option<TxTimestampOrID>| match ts {
            Some(TxTimestampOrID::Timestamp(ts)) => ts,
            _ => 0,
        };
        self.spec_store_chains()
            .iter()
            .flat_map(|(_, chain)| {
                chain
                    .read()
                    .iter()
                    .map(|rv| timestamp(rv.begin()).max(timestamp(rv.end())))
                    .collect::<Vec<_>>()
            })
            .max()
            .unwrap_or(0)
    }

    /// Spec helper: true when the rowid allocator of each table is at or above
    /// the rowid of each table row that has a committed begin.
    #[cfg(anodized_panic)]
    fn store_rowids_below_allocators(&self) -> bool {
        self.spec_store_chains().iter().all(|(rowid, chain)| {
            let Some(rowid) = rowid else {
                return true;
            };
            let committed = chain
                .read()
                .iter()
                .any(|rv| matches!(rv.begin(), Some(TxTimestampOrID::Timestamp(_))));
            !committed || self.rowid_below_allocator(rowid)
        })
    }

    /// Spec helper: true when the rowid allocator of the table of `rowid`
    /// exists and is at or above `rowid`. It does not create an allocator.
    #[cfg(anodized_panic)]
    fn rowid_below_allocator(&self, rowid: &RowID) -> bool {
        let RowKey::Int(row_id) = rowid.row_id else {
            return true;
        };
        self.table_id_to_last_rowid
            .read()
            .get(&rowid.table_id)
            .is_some_and(|allocator| allocator.max_rowid.load(Ordering::SeqCst) >= row_id)
    }

    /// Spec helper: true when the table row `rowid` has a version in memory
    /// that has a begin and no end, committed or not.
    #[cfg(anodized_panic)]
    pub(crate) fn table_rowid_has_live_version(&self, table_id: MVTableId, rowid: i64) -> bool {
        self.rows
            .get(&RowID::new(table_id, RowKey::Int(rowid)))
            .is_some_and(|entry| {
                entry
                    .value()
                    .read()
                    .iter()
                    .any(|rv| rv.begin().is_some() && rv.end().is_none())
            })
    }

    /// Checks the key ranges that transaction `tx` read, the COMMIT check of
    /// the reads of foreign key checks (see [`RangeCheck`]). Returns
    /// [`LimboError::ReadWriteConflict`] when another transaction changed a
    /// range after `tx.begin_ts` and before `end_ts`, the end_ts of `tx`. A
    /// writer that is Preparing with an end_ts in that window can commit before
    /// `tx` does, or abort, so the check looks at both outcomes. It also fails
    /// when another transaction added a row that a key scan of `tx` would read
    /// (see [`KeyScan`]). `stamps_of_others` has the commit stamps of the
    /// tables that `tx` wrote (see [`CommitState::Commit`]).
    ///
    /// It reads only the versions in memory: while `tx` is Preparing, the
    /// low-water mark is at or below `tx.begin_ts`, and GC keeps each version
    /// that began or ended above it (see `gc_version_chain`). It has no side
    /// effects: it registers no commit dependency.
    #[spec(
        requires: matches!(tx.state.load(), TransactionState::Preparing(ts) if ts == end_ts),
        requires: tx.begin_ts >= self.compute_lwm(),
    )]
    fn check_read_ranges(
        &self,
        tx: &Transaction<A>,
        end_ts: u64,
        stamps_of_others: &[(MVTableId, u64)],
    ) -> Result<()> {
        // Whether another writer of the table reached Preparing after the
        // snapshot. A writer that reaches it later gets an end_ts above
        // `end_ts`.
        let has_new_writer = |table_id: MVTableId| {
            let stamp = stamps_of_others
                .iter()
                .find(|(id, _)| *id == table_id)
                .map_or_else(
                    || self.table_commit_stamps.load(table_id),
                    |(_, stamp)| *stamp,
                );

            stamp > tx.begin_ts
        };
        let read_set = tx.shared.read_set.lock();

        for (table_id, check, ranges) in read_set.tables() {
            if has_new_writer(table_id)
                && ranges
                    .bounds()
                    .any(|(lo, hi)| self.range_changed(tx, end_ts, table_id, check, lo, hi))
            {
                return Err(LimboError::ReadWriteConflict);
            }
        }

        for (table_id, scans) in read_set.key_scans() {
            if has_new_writer(table_id) && self.key_scans_have_new_row(tx, end_ts, table_id, scans)
            {
                return Err(LimboError::ReadWriteConflict);
            }
        }

        Ok(())
    }

    /// Whether another transaction changed a key from `lo` to `hi` of
    /// `table_id` in the window of `tx`, as `check` sees it. A range with no
    /// key bound can be of a table or of an index, so it walks both maps: a
    /// table has no entry in `index_rows`, and an index has no rows in `rows`.
    fn range_changed(
        &self,
        tx: &Transaction<A>,
        end_ts: u64,
        table_id: MVTableId,
        check: RangeCheck,
        lo: Bound<&RowKey>,
        hi: Bound<&RowKey>,
    ) -> bool {
        let is_changed = |key: &dyn Debug, versions: &RowVersions<A>| {
            #[cfg(any(test, debug_assertions))]
            self.read_check_chains.fetch_add(1, Ordering::Relaxed);
            let is_changed = self.chain_changed(tx, end_ts, check, &versions.read());

            if is_changed {
                tracing::debug!(
                    tx_id = tx.tx_id,
                    ?table_id,
                    ?key,
                    ?check,
                    "another transaction changed a key that a foreign key check read"
                );
            }

            is_changed
        };
        let key_kind = [lo, hi].into_iter().find_map(|bound| match bound {
            Bound::Included(key) | Bound::Excluded(key) => Some(key.is_int_key()),
            Bound::Unbounded => None,
        });

        if key_kind != Some(false) {
            let row_id = |bound: Bound<&RowKey>, edge: i64| match bound {
                Bound::Included(key) => Bound::Included(RowID::new(table_id, key.clone())),
                Bound::Excluded(key) => Bound::Excluded(RowID::new(table_id, key.clone())),
                // All tables share one map, so the range stops at the edge of
                // this table.
                Bound::Unbounded => Bound::Included(RowID::new(table_id, RowKey::Int(edge))),
            };
            let rows = (row_id(lo, i64::MIN), row_id(hi, i64::MAX));

            if self
                .rows
                .range(rows)
                .any(|entry| is_changed(&entry.key().row_id, entry.value()))
            {
                return true;
            }
        }

        if key_kind != Some(true) {
            let Some(index_rows) = self.index_rows.get(&table_id) else {
                return false;
            };

            fn index_key(bound: Bound<&RowKey>) -> Bound<&SortableIndexKey> {
                match bound {
                    Bound::Included(RowKey::Record(key)) => Bound::Included(key.as_ref()),
                    Bound::Excluded(RowKey::Record(key)) => Bound::Excluded(key.as_ref()),
                    Bound::Unbounded => Bound::Unbounded,
                    Bound::Included(RowKey::Int(_)) | Bound::Excluded(RowKey::Int(_)) => {
                        unreachable!("the bounds of an index range are records")
                    }
                }
            }
            let keys = (index_key(lo), index_key(hi));
            return index_rows
                .value()
                .range::<SortableIndexKey, _>(keys)
                .any(|entry| is_changed(entry.key(), entry.value()));
        }

        false
    }

    /// Whether another transaction added, in the window of `tx`, a row of
    /// `table_id` that can have a key of one of `scans` and that is still there
    /// when `tx` commits. Only a new version of a row can give the row such a
    /// key. A row that lost the key, or that went away, leaves no child row
    /// without its parent row.
    fn key_scans_have_new_row(
        &self,
        tx: &Transaction<A>,
        end_ts: u64,
        table_id: MVTableId,
        scans: &[KeyScan],
    ) -> bool {
        let effect = |ts_or_id: Option<TxTimestampOrID>| {
            ts_or_id.map(|ts_or_id| self.version_effect(ts_or_id, tx.tx_id))
        };
        // All tables share one map, so the range is the rows of this table.
        let rows = (
            Bound::Included(RowID::new(table_id, RowKey::Int(i64::MIN))),
            Bound::Included(RowID::new(table_id, RowKey::Int(i64::MAX))),
        );

        self.rows.range(rows).any(|entry| {
            #[cfg(any(test, debug_assertions))]
            self.read_check_chains.fetch_add(1, Ordering::Relaxed);
            let row_id = entry.key();
            let rowid = row_id.row_id.to_int_or_panic();
            let is_new_child = |version: &RowVersion| {
                if !in_window(tx.begin_ts, end_ts, effect(version.begin())) {
                    return false;
                }

                // A version that a committed transaction ended before `end_ts`
                // is not a row when `tx` commits. Each other end can still not
                // take effect.
                if matches!(effect(version.end()), Some(VersionEffect::At(ts)) if ts < end_ts) {
                    return false;
                }

                let record = ImmutableRecordRef::from_bin_record(version.payload(row_id));
                scans.iter().any(|scan| scan.may_match(rowid, &record))
            };
            let has_new_child = entry.value().read().iter().any(is_new_child);

            if has_new_child {
                tracing::debug!(
                    tx_id = tx.tx_id,
                    ?table_id,
                    rowid,
                    "another transaction added a child row of a key that a foreign key check read"
                );
            }

            has_new_child
        })
    }

    /// Whether another transaction changed the key of the version chain
    /// `versions` in the window of `tx`, as `check` sees it. A begin or an end
    /// that cannot be resolved is a change, because the check cannot prove that
    /// it is not one.
    fn chain_changed(
        &self,
        tx: &Transaction<A>,
        end_ts: u64,
        check: RangeCheck,
        versions: &[RowVersion],
    ) -> bool {
        let effect = |ts_or_id: Option<TxTimestampOrID>| {
            ts_or_id.map(|ts_or_id| self.version_effect(ts_or_id, tx.tx_id))
        };
        let in_window = |effect| in_window(tx.begin_ts, end_ts, effect);

        // Most chains have no change in the window.
        if !versions
            .iter()
            .any(|version| in_window(effect(version.begin())) || in_window(effect(version.end())))
        {
            return false;
        }

        match check {
            RangeCheck::Versions => true,
            RangeCheck::Existence => {
                let effects: SmallVec<[KeyVersion; 4]> = versions
                    .iter()
                    .map(|version| KeyVersion {
                        begin: effect(version.begin()),
                        end: effect(version.end()),
                        btree_resident: version.btree_resident,
                    })
                    .collect();
                let is_unknown = |effect| matches!(effect, Some(VersionEffect::Unknown));

                if effects
                    .iter()
                    .any(|version| is_unknown(version.begin) || is_unknown(version.end))
                {
                    return true;
                }

                // A Preparing writer in the window can still abort, so the key
                // must keep its existence whether the writer commits or not. A
                // writer outside the window has the same effect at both ends.
                // Two writers in the window give more outcomes, and the check
                // counts them as a conflict, because a false abort is safe and
                // an orphan row is not.
                let mut preparing = effects
                    .iter()
                    .flat_map(|version| [version.begin, version.end])
                    .filter_map(|effect| match effect {
                        Some(VersionEffect::Preparing { end_ts: at, writer })
                            if tx.begin_ts < at && at < end_ts =>
                        {
                            Some(writer)
                        }
                        _ => None,
                    });
                let changed = |preparing_commits| {
                    key_exists_at(&effects, tx.begin_ts, preparing_commits)
                        != key_exists_at(&effects, end_ts - 1, preparing_commits)
                };

                match preparing.next() {
                    None => changed(true),
                    Some(writer) => {
                        preparing.any(|other| other != writer) || changed(true) || changed(false)
                    }
                }
            }
        }
    }

    /// When the begin or the end `ts_or_id` of a version takes effect for the
    /// transaction `tx_id`, which checks its reads.
    fn version_effect(&self, ts_or_id: TxTimestampOrID, tx_id: TxID) -> VersionEffect {
        match ts_or_id {
            TxTimestampOrID::Timestamp(ts) => VersionEffect::At(ts),
            TxTimestampOrID::TxID(id) if id == tx_id => VersionEffect::Own,
            TxTimestampOrID::TxID(id) => {
                match lookup_tx_state(&self.txs, &self.finalized_tx_states, id) {
                    Some(TransactionState::Committed(ts)) => VersionEffect::At(ts),
                    Some(TransactionState::Preparing(end_ts)) => {
                        VersionEffect::Preparing { end_ts, writer: id }
                    }
                    // An active writer gets an end_ts above the end_ts of the
                    // checking transaction, which is already Preparing.
                    Some(
                        TransactionState::Active
                        | TransactionState::Aborted
                        | TransactionState::Terminated,
                    ) => VersionEffect::Never,
                    None => VersionEffect::Unknown,
                }
            }
        }
    }

    /// The number of version chains that COMMIT checks of read ranges walked,
    /// since the store opened.
    #[cfg(any(test, debug_assertions))]
    pub fn read_check_chains(&self) -> u64 {
        self.read_check_chains.load(Ordering::Relaxed)
    }

    pub(super) fn get_rowid_allocator(&self, table_id: &MVTableId) -> Arc<RowidAllocator> {
        // Every insert comes through here, so the common case, an allocator
        // that exists, must not take the map's write lock.
        if let Some(allocator) = self.table_id_to_last_rowid.read().get(table_id) {
            return allocator.clone();
        }
        let mut map = self.table_id_to_last_rowid.write();
        map.entry(*table_id)
            .or_insert_with(|| {
                Arc::new(RowidAllocator {
                    lock: TursoRwLock::new(),
                    max_rowid: AtomicI64::new(RowidAllocator::NO_ROWID),
                    has_rowid: AtomicBool::new(false),
                    initialized: AtomicBool::new(false),
                })
            })
            .clone()
    }

    /// Whether `table_id` has a *currently live* checkpointed B-tree. Snapshot-agnostic; for
    /// transaction reads use [`Self::is_btree_readable_at`].
    pub fn is_btree_allocated(&self, table_id: &MVTableId) -> bool {
        self.table_id_to_rootpage
            .get(table_id)
            .is_some_and(|entry| entry.value().root_page.is_some() && entry.value().is_live())
    }

    /// Whether a transaction may **read** `table_id`'s B-tree, given its logical snapshot
    /// `begin_ts` and its frozen WAL `read_mark`. Requires BOTH:
    /// - **logical (base validity):** the binding `covers(begin_ts)` — `begin <= begin_ts < end`; and
    /// - **physical reachability:** `materialized_at <= read_mark` — the btree's pages are at-or-below
    ///   this transaction's read mark (same WAL epoch and frame ≤ mark, or an earlier backfilled
    ///   epoch). Without this a transaction that opened before an checkpoint materialization would
    ///   seek a page its read mark cannot reach (a torn/foreign/zeroed-page read).
    ///
    /// When this is false the transaction stays version-store-only; the GC floor
    /// ([`Self::compute_min_reader_mark`]) guarantees the version-store copy is still present.
    pub fn is_btree_readable_at(
        &self,
        table_id: &MVTableId,
        begin_ts: u64,
        read_mark: WalPos,
    ) -> bool {
        self.table_id_to_rootpage
            .get(table_id)
            .is_some_and(|entry| {
                let e = entry.value();
                // A not-yet-committed binding (materialized_at == STAGED) is never readable, even
                // by an untracked/no-WAL reader whose mark is also STAGED.
                e.root_page.is_some()
                    && e.materialized_at != WalPos::STAGED
                    && e.covers(begin_ts)
                    && e.materialized_at <= read_mark
            })
    }

    /// Lexicographic minimum WAL read mark over all active/preparing transactions
    /// ([`WalPos::STAGED`] if none). A freshly-materialized object's version-store rows may be GC'd
    /// only once `materialized_at <= this`, i.e. every live reader can now physically reach it —
    /// otherwise a reader whose read mark predates the materialization would lose the rows.
    fn compute_min_reader_mark(&self) -> WalPos {
        self.txs
            .iter()
            .filter_map(|entry| {
                let tx = entry.value();
                match tx.state.load() {
                    TransactionState::Active | TransactionState::Preparing(_) => Some(tx.read_mark),
                    _ => None,
                }
            })
            .min()
            .unwrap_or(WalPos::STAGED)
    }

    /// GC floor for a freshly *created* btree: while a reader's read mark predates the binding's
    /// `materialized_at` (the creation frame) it cannot reach the btree and relies on the version
    /// store. Incremental re-materialization of existing rows is handled precisely per-version via
    /// [`RowVersion::materialized_at`] in [`Self::gc_version_chain`], not here.
    fn rootpage_gc_protected(&self, table_id: &MVTableId, min_reader_mark: WalPos) -> bool {
        self.table_id_to_rootpage
            .get(table_id)
            .is_some_and(|e| e.value().materialized_at > min_reader_mark)
    }

    pub(crate) fn tx_should_abort(&self, tx_id: u64) -> bool {
        if let Some(tx) = self.txs.get(&tx_id) {
            tx.value().shared.abort_now.load(Ordering::Acquire)
        } else {
            false
        }
    }
}

fn rollback_restores_rowid(tx_id: u64, rv: &RowVersion) -> bool {
    let created_by_tx = rv.begin() == Some(TxTimestampOrID::TxID(tx_id));
    let deleted_by_tx = rv.end() == Some(TxTimestampOrID::TxID(tx_id));
    // An inserted row already advanced the allocator. If this transaction both created and
    // deleted the version, rollback restores an older row only when it still exists in the B-tree.
    deleted_by_tx && (!created_by_tx || rv.btree_resident)
}

/// True if the transaction that created `new_version` already created or deleted a
/// version in this chain. Recovery inserts versions with a commit timestamp
/// instead of a transaction, and these have no write set.
fn chain_in_write_set_of_creator(versions: &[RowVersion], new_version: &RowVersion) -> bool {
    match new_version.begin() {
        Some(TxTimestampOrID::TxID(tx_id)) => chain_has_version_written_by(versions, tx_id),
        _ => false,
    }
}

/// True if transaction `tx_id` created or deleted a version in this chain, that
/// is, if the chain is in the write set of `tx_id`.
fn chain_has_version_written_by(versions: &[RowVersion], tx_id: TxID) -> bool {
    versions.iter().any(|rv| {
        rv.begin() == Some(TxTimestampOrID::TxID(tx_id))
            || rv.end() == Some(TxTimestampOrID::TxID(tx_id))
    })
}

/// Spec helper: true when the committed lifetimes in `versions` are well formed.
/// A version with a `Timestamp` begin has the lifetime `[begin, end)`, where an
/// end that is not a `Timestamp` is infinite. Each lifetime has `begin <= end`
/// (one transaction that inserts and deletes a row gives `begin == end`), and no
/// two non-empty lifetimes overlap.
#[cfg(anodized_panic)]
fn version_chain_well_formed(versions: &[RowVersion]) -> bool {
    let mut lifetimes = Vec::new();
    for rv in versions {
        let Some(TxTimestampOrID::Timestamp(begin)) = rv.begin() else {
            continue;
        };
        let end = match rv.end() {
            Some(TxTimestampOrID::Timestamp(end)) => end,
            None | Some(TxTimestampOrID::TxID(_)) => u64::MAX,
        };
        if begin > end {
            return false;
        }
        lifetimes.push((begin, end));
    }
    lifetimes.sort_unstable();
    let mut covered_until = 0;
    for (begin, end) in lifetimes {
        if begin == end {
            continue;
        }
        if begin < covered_until {
            return false;
        }
        covered_until = end;
    }
    true
}

/// Spec helper: true when garbage collection removed only versions that no
/// transaction can see. `before` is the chain before GC, `after` is the chain
/// after GC. A removed version has no `TxID` stamp, and it is aborted garbage
/// (no begin and no end), or it ended at or below `lwm`, or it was the last
/// current version of an idle store (`lwm == u64::MAX`).
#[cfg(anodized_panic)]
fn gc_removed_only_dead_versions(before: &[RowVersion], after: &[RowVersion], lwm: u64) -> bool {
    before
        .iter()
        .filter(|old| !after.iter().any(|new| new.id == old.id))
        .all(|removed| match (removed.begin(), removed.end()) {
            (Some(TxTimestampOrID::TxID(_)), _) | (_, Some(TxTimestampOrID::TxID(_))) => false,
            (None, None) => true,
            (_, Some(TxTimestampOrID::Timestamp(end))) => end <= lwm,
            (Some(TxTimestampOrID::Timestamp(_)), None) => lwm == u64::MAX && after.is_empty(),
        })
}

/// Spec helper: true when the change from `old` to `new` is a legal transaction
/// state transition, or no change.
#[cfg(anodized_panic)]
fn transaction_state_transition_is_legal(old: TransactionState, new: TransactionState) -> bool {
    use TransactionState::*;
    match (old, new) {
        (Active, Preparing(_)) => true,
        (Preparing(old_ts), Committed(new_ts)) | (Committed(old_ts), Committed(new_ts)) => {
            old_ts == new_ts
        }
        (Active | Preparing(_), Aborted) => true,
        (Aborted, Terminated) => true,
        _ => false,
    }
}

impl RowidAllocator {
    /// The value of `max_rowid` when no rowid is known. It is not 0, because an
    /// explicit rowid can be 0 or negative, and such a rowid must raise `max_rowid`
    /// too. `has_rowid` tells this value apart from a row with rowid `i64::MIN`.
    const NO_ROWID: i64 = i64::MIN;

    /// Lock-free rowid allocation via atomic CAS.
    /// Returns None only when at i64::MAX (triggers random fallback).
    /// Returns Some((new_rowid, prev_rowid)) where prev_rowid is None if table was empty.
    #[spec(
        captures: self.max_rowid.load(Ordering::SeqCst) as old_max,
        ensures: |out| self.max_rowid.load(Ordering::SeqCst) >= old_max
            && out.is_none_or(|(next, prev)| {
                self.has_rowid.load(Ordering::SeqCst) && prev.is_none_or(|prev| next > prev)
            }),
    )]
    pub(super) fn get_next_rowid(&self) -> Option<(i64, Option<i64>)> {
        loop {
            let cur = self.max_rowid.load(Ordering::SeqCst);
            if cur == i64::MAX {
                tracing::trace!("get_next_rowid(max)");
                return None;
            }
            let empty = cur == Self::NO_ROWID && !self.has_rowid.load(Ordering::SeqCst);
            let next = if empty { 1 } else { cur + 1 };
            self.has_rowid.store(true, Ordering::SeqCst);
            if self
                .max_rowid
                .compare_exchange(cur, next, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                let prev = (!empty).then_some(cur);
                tracing::trace!("get_next_rowid({next})");
                return Some((next, prev));
            }
        }
    }

    /// Bump the counter to at least `rowid`. Used for user-specified rowids
    /// (e.g. INSERT INTO t(rowid,...) VALUES(1000,...)).
    #[spec(ensures: self.has_rowid.load(Ordering::SeqCst)
        && self.max_rowid.load(Ordering::SeqCst) >= rowid)]
    fn insert_row_id_maybe_update(&self, rowid: i64) {
        self.has_rowid.store(true, Ordering::SeqCst);
        loop {
            let cur = self.max_rowid.load(Ordering::SeqCst);
            if rowid <= cur {
                return;
            }
            if self
                .max_rowid
                .compare_exchange(cur, rowid, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return;
            }
        }
    }

    pub(super) fn is_uninitialized(&self) -> bool {
        !self.initialized.load(Ordering::SeqCst)
    }

    /// Initialize from btree max. Called once per table, under lock.
    #[spec(
        captures: self.max_rowid.load(Ordering::SeqCst) as old_max,
        ensures: self.initialized.load(Ordering::SeqCst)
            && self.max_rowid.load(Ordering::SeqCst) >= old_max
            && rowid.is_none_or(|rowid| {
                self.has_rowid.load(Ordering::SeqCst)
                    && self.max_rowid.load(Ordering::SeqCst) >= rowid
            }),
    )]
    pub(super) fn initialize(&self, rowid: Option<i64>) {
        tracing::trace!("initialize({rowid:?})");
        if rowid.is_some() {
            self.has_rowid.store(true, Ordering::SeqCst);
        }
        let _ = self
            .max_rowid
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |cur| {
                let next = rowid.map_or(cur, |rowid| cur.max(rowid));
                (next != cur).then_some(next)
            });
        self.initialized.store(true, Ordering::SeqCst);
    }

    pub fn lock(&self) -> bool {
        self.lock.write()
    }

    pub(super) fn unlock(&self) {
        self.lock.unlock()
    }
}

pub(super) fn create_seek_range<K>(
    limit_boundary: Bound<K>,
    direction: IterationDirection,
) -> (Bound<K>, Bound<K>) {
    if direction == IterationDirection::Forwards {
        (limit_boundary, Bound::Unbounded)
    } else {
        (Bound::Unbounded, limit_boundary)
    }
}

/// A write-write conflict happens when transaction T_current attempts to update a
/// row version that is:
/// a) currently being updated by an active transaction T_previous, or
/// b) was updated by an ended transaction T_previous that committed AFTER T_current started
/// but BEFORE T_previous commits.
///
/// "Suppose transaction T wants to update a version V. V is updatable
/// only if it is the latest version, that is, it has an end timestamp equal
/// to infinity or its End field contains the ID of a transaction TE and
/// TE’s state is Aborted"
/// Ref: https://www.cs.cmu.edu/~15721-f24/papers/Hekaton.pdf , page 301,
/// 2.6. Updating a Version.
fn is_write_write_conflict<A: ConcurrentAllocator>(
    txs: &SkipMap<TxID, Transaction<A>, BasicComparator, A>,
    finalized_tx_states: &SkipMap<TxID, TransactionState, BasicComparator, A>,
    tx: &Transaction<A>,
    rv: &RowVersion,
) -> bool {
    match rv.end() {
        Some(TxTimestampOrID::TxID(rv_end)) => {
            if rv_end == tx.tx_id {
                return false;
            }
            match lookup_tx_state(txs, finalized_tx_states, rv_end) {
                Some(TransactionState::Aborted) | Some(TransactionState::Terminated) => false,
                Some(TransactionState::Active)
                | Some(TransactionState::Preparing(_))
                | Some(TransactionState::Committed(_)) => true,
                None => {
                    tracing::debug!(
                        "is_write_write_conflict: missing tx {} for row version {:?}; treating as conflict",
                        rv_end,
                        rv
                    );
                    true
                }
            }
        }
        // A non-"infinity" end timestamp (here modeled by Some(ts)) functions as a write lock
        // on the row version, so it cannot be updated by another transaction that still sees it.
        // Ref: https://www.cs.cmu.edu/~15721-f24/papers/Hekaton.pdf , page 301,
        // 2.6. Updating a Version.
        // B-tree deletion markers also reach this check. A deletion committed before
        // our snapshot does not conflict; one committed after our snapshot does.
        Some(TxTimestampOrID::Timestamp(end_ts)) => end_ts > tx.begin_ts,
        None => false,
    }
}

/// When the begin or the end of a version takes effect, for the COMMIT check of
/// read ranges of one transaction.
#[derive(Debug, Clone, Copy)]
enum VersionEffect {
    /// The checking transaction itself wrote it.
    Own,
    /// At this timestamp: the writer committed.
    At(u64),
    /// At `end_ts` if the writer commits, or never if it aborts.
    Preparing { end_ts: u64, writer: TxID },
    /// Never: the writer is active, so it commits after the checking
    /// transaction, or it aborted.
    Never,
    /// The state of the writer is not known.
    Unknown,
}

/// Whether `effect`, the begin or the end of a version, is after `begin_ts` and
/// before `end_ts`, the window of the checking transaction, or can be. An
/// effect that is not known can be in the window.
fn in_window(begin_ts: u64, end_ts: u64, effect: Option<VersionEffect>) -> bool {
    match effect {
        Some(VersionEffect::At(ts) | VersionEffect::Preparing { end_ts: ts, .. }) => {
            begin_ts < ts && ts < end_ts
        }
        Some(VersionEffect::Unknown) => true,
        Some(VersionEffect::Own | VersionEffect::Never) | None => false,
    }
}

/// A version of a key, for the COMMIT check of read ranges of one transaction.
/// A version with neither a begin nor an end is garbage of a rollback.
struct KeyVersion {
    begin: Option<VersionEffect>,
    end: Option<VersionEffect>,
    btree_resident: bool,
}

impl KeyVersion {
    /// When this version ended the row of the B-tree that has the key, if it
    /// did. A version with no begin is the delete of that row. A version with a
    /// begin replaced it: the DO UPDATE of an UPSERT writes no delete.
    fn end_of_btree_row(&self) -> Option<VersionEffect> {
        match self.begin {
            None => self.end,
            Some(begin) => self.btree_resident.then_some(begin),
        }
    }
}

/// Whether another transaction's version of a key exists at `ts`. No begin and
/// no end in `versions` is [`VersionEffect::Unknown`]. A version that the
/// checking transaction wrote does not exist for the others, and a version that
/// it deleted still does. `preparing_commits` tells whether a Preparing writer
/// commits or aborts.
fn key_exists_at(versions: &[KeyVersion], ts: u64, preparing_commits: bool) -> bool {
    let at_or_before = |effect: VersionEffect| match effect {
        VersionEffect::At(at) => at <= ts,
        VersionEffect::Preparing { end_ts, .. } => preparing_commits && end_ts <= ts,
        VersionEffect::Own | VersionEffect::Never | VersionEffect::Unknown => false,
    };
    // The B-tree has a row with the key when a version ended that row. The row
    // exists until the first such end.
    let mut ends_of_btree_row = versions
        .iter()
        .filter_map(KeyVersion::end_of_btree_row)
        .peekable();
    let btree_row_exists =
        ends_of_btree_row.peek().is_some() && !ends_of_btree_row.any(at_or_before);

    btree_row_exists
        || versions.iter().any(|version| {
            version.begin.is_some_and(at_or_before) && !version.end.is_some_and(at_or_before)
        })
}

impl RowVersion {
    /// Construct a row version. `begin`/`end` are bit-packed internally.
    pub fn new(
        id: u64,
        begin: Option<TxTimestampOrID>,
        end: Option<TxTimestampOrID>,
        data: Option<crate::alloc::ArcSlice<u8>>,
        btree_resident: bool,
    ) -> Self {
        Self {
            id,
            begin: crate::mvcc::database::PackedTs::pack(begin),
            end: crate::mvcc::database::PackedTs::pack(end),
            data,
            btree_resident,
            materialized_at: WalPos::ORIGIN,
        }
    }

    /// The record of this version. `id` is the `RowID` of its chain, because the
    /// key of an index row is its record.
    pub fn payload<'a>(&'a self, id: &'a RowID) -> &'a [u8] {
        match &id.row_id {
            RowKey::Int(_) => self.data.as_deref().expect("table rows should have data"),
            RowKey::Record(sortable_key) => sortable_key.key.get_payload(),
        }
    }

    /// The number of columns in the record of this version. A tombstone with an
    /// empty payload has none. A version stores its record, so it does not also
    /// store this number.
    pub fn column_count(&self, id: &RowID) -> usize {
        ImmutableRecordRef::from_bin_record(self.payload(id)).column_count()
    }

    /// The row of this version in the chain of `id`.
    pub fn row(&self, id: &RowID) -> Row {
        Row {
            id: id.clone(),
            data: self.data.clone(),
        }
    }

    /// WAL position at which this version's current state is materialized in the B-tree
    /// ([`WalPos::ORIGIN`] = not materialized). See the field doc.
    #[inline]
    fn materialized_at(&self) -> WalPos {
        self.materialized_at
    }

    /// [`Self::materialized_at`] for integration tests.
    #[cfg(feature = "test_helper")]
    pub fn materialized_at_for_testing(&self) -> WalPos {
        self.materialized_at
    }

    #[inline]
    fn set_materialized_at(&mut self, pos: WalPos) {
        self.materialized_at = pos;
    }

    /// The begin timestamp/tx-id, or `None`.
    #[inline]
    pub fn begin(&self) -> Option<TxTimestampOrID> {
        self.begin.unpack()
    }

    /// The end timestamp/tx-id, or `None`.
    #[inline]
    pub fn end(&self) -> Option<TxTimestampOrID> {
        self.end.unpack()
    }

    #[inline]
    fn set_begin(&mut self, value: Option<TxTimestampOrID>) {
        self.begin = crate::mvcc::database::PackedTs::pack(value);
        // The version's state changed, so any prior B-tree materialization no longer reflects
        // it (over-resetting to ORIGIN is safe: it only delays GC, never reclaims early).
        self.materialized_at = WalPos::ORIGIN;
    }

    #[inline]
    fn set_end(&mut self, value: Option<TxTimestampOrID>) {
        self.end = crate::mvcc::database::PackedTs::pack(value);
        // A delete (or any end change) means the B-tree no longer reflects this version's current
        // state until a checkpoint re-materializes it; the GC must not reclaim it before then.
        self.materialized_at = WalPos::ORIGIN;
    }

    /// Replace `begin`/`end` references to `tx_id` with the committed
    /// timestamp `end_ts`. Shared by the chunked commit step
    /// (`step_rewrite_live_versions`) and the dropped-statement cleanup path
    /// (`rewrite_live_versions_for_committed_tx`) so the two cannot drift.
    ///
    /// Keeps `materialized_at`. `tx_id` is already `Committed(end_ts)`, and
    /// `stamp_chain_materialized` resolves a `TxID` through that state, so the
    /// rewrite does not change the state a checkpoint wrote to the B-tree. A
    /// checkpoint pass that ran before the rewrite already removed the key from
    /// the dirty set, so a reset stamp is never set again and GC never drops
    /// the version.
    #[inline]
    #[spec(ensures: ![self.begin(), self.end()]
        .contains(&Some(TxTimestampOrID::TxID(tx_id))))]
    fn rewrite_txid_to_timestamp(&mut self, tx_id: TxID, end_ts: u64) {
        if let Some(TxTimestampOrID::TxID(rv_id)) = self.begin() {
            if rv_id == tx_id {
                self.begin =
                    crate::mvcc::database::PackedTs::pack(Some(TxTimestampOrID::Timestamp(end_ts)));
            }
        }
        if let Some(TxTimestampOrID::TxID(rv_id)) = self.end() {
            if rv_id == tx_id {
                self.end =
                    crate::mvcc::database::PackedTs::pack(Some(TxTimestampOrID::Timestamp(end_ts)));
            }
        }
    }

    /// A row is visible to a transaction if:
    /// * Begin is visible to the transaction
    /// * End timestamp is not applicable yet, meaning deletion of row is not visible to this transaction
    fn is_visible_to<A: ConcurrentAllocator>(
        &self,
        tx: &Transaction<A>,
        txs: &SkipMap<TxID, Transaction<A>, BasicComparator, A>,
        finalized_tx_states: &SkipMap<TxID, TransactionState, BasicComparator, A>,
    ) -> bool {
        is_begin_visible(txs, finalized_tx_states, tx, self)
            && is_end_visible(txs, finalized_tx_states, tx, self)
    }

    fn is_visible_at(&self, begin_ts: u64) -> Option<bool> {
        let begin_visible = match self.begin() {
            Some(TxTimestampOrID::Timestamp(version_begin_ts)) => {
                turso_assert!(
                    begin_ts != version_begin_ts,
                    "begin_ts and committed rv_begin_ts cannot be equal: txn timestamps are strictly monotonic"
                );
                begin_ts > version_begin_ts
            }
            Some(TxTimestampOrID::TxID(_)) => return None,
            None => false,
        };
        if !begin_visible {
            return Some(false);
        }
        match self.end() {
            Some(TxTimestampOrID::Timestamp(version_end_ts)) => Some(begin_ts < version_end_ts),
            Some(TxTimestampOrID::TxID(_)) => None,
            None => Some(true),
        }
    }

    /// Check if this version indicates the B-tree row has been modified (updated or deleted).
    ///
    /// A version is "relevant" to a transaction if:
    /// 1. The version is fully visible (begin visible AND end visible), OR
    /// 2. The version has an end timestamp that indicates the row was deleted before/at the transaction's begin, OR
    /// 3. The current transaction itself has deleted/updated this row (end = current tx_id)
    ///
    /// This is used by dual-cursor to determine if a B-tree row should be shown or hidden.
    fn is_btree_invalidating_version<A: ConcurrentAllocator>(
        &self,
        tx: &Transaction<A>,
        txs: &SkipMap<TxID, Transaction<A>, BasicComparator, A>,
        finalized_tx_states: &SkipMap<TxID, TransactionState, BasicComparator, A>,
    ) -> bool {
        // If the version is fully visible, it invalidates the B-tree
        if self.is_visible_to(tx, txs, finalized_tx_states) {
            return true;
        }

        // Check if this version represents a deletion/update that affects us
        match self.end() {
            Some(TxTimestampOrID::Timestamp(end_ts)) => {
                // Row was deleted at end_ts. If we started after end_ts, we shouldn't see it
                turso_assert!(
                    tx.begin_ts != end_ts,
                    "begin_ts and committed end_ts cannot be equal: txn timestamps are strictly monotonic"
                );
                tx.begin_ts > end_ts
            }
            Some(TxTimestampOrID::TxID(end_tx_id)) => {
                // Row is being deleted/updated by another transaction.
                // Consult the deleting tx's state so we don't race with the
                // post-commit rewrite that turns TxID(W) into Timestamp(W.end_ts).
                if end_tx_id == tx.tx_id {
                    return true;
                }
                match lookup_tx_state(txs, finalized_tx_states, end_tx_id) {
                    Some(TransactionState::Committed(committed_ts)) => {
                        // Same predicate as the Timestamp arm above.
                        tx.begin_ts > committed_ts
                    }
                    Some(TransactionState::Preparing(end_ts)) => {
                        // Hekaton speculative read: treat as if W will commit at
                        // its prepared end_ts. When we speculatively invalidate
                        // the B-tree row, register a commit dependency on W —
                        // for tombstones (begin=None) we are the only place that
                        // decides this, since `is_visible_to` short-circuits at
                        // `is_begin_visible` and never calls `is_end_visible`.
                        // If W aborts, we must cascade-abort to avoid letting
                        // the reader observe the row reappear.
                        let speculatively_invalidated = tx.begin_ts > end_ts;
                        if speculatively_invalidated {
                            register_commit_dependency(txs, tx, end_tx_id);
                        }
                        speculatively_invalidated
                    }
                    Some(TransactionState::Active) => false,
                    Some(TransactionState::Aborted) | Some(TransactionState::Terminated) => false,
                    None => false,
                }
            }
            None => false,
        }
    }
}

/// Hekaton Section 2.7 — register-and-report protocol:
/// "To take a commit dependency on a transaction T2, T1 increments its
/// CommitDepCounter and adds its transaction ID to T2's CommitDepSet."
///
/// The lock on `commit_dep_set` serializes with the drain in commit/abort
/// resolution, preventing the race where we push an entry after the drain.
fn register_commit_dependency<A: ConcurrentAllocator>(
    txs: &SkipMap<TxID, Transaction<A>, BasicComparator, A>,
    dependent_tx: &Transaction<A>,
    depended_on_tx_id: TxID,
) {
    turso_assert!(
        dependent_tx.tx_id != depended_on_tx_id,
        "transaction cannot depend on itself"
    );
    let Some(depended_on) = txs.get(&depended_on_tx_id) else {
        // Transaction was already committed and removed from the map
        // (CommitEnd calls remove_tx after setting Committed and draining
        // CommitDepSet). Dependency is trivially resolved.
        return;
    };
    let depended_on = depended_on.value();

    // Hold lock while checking state to serialize with the drain in
    // commit/abort postprocessing.
    let mut dep_set = depended_on.commit_dep_set.lock();
    match depended_on.state.load() {
        TransactionState::Preparing(_) => {
            // Increment counter BEFORE inserting into dep_set and BEFORE dropping
            // the lock. This prevents underflow: if we inserted first and
            // released the lock, the depended-on tx could drain the dep_set
            // and call fetch_sub before we increment, wrapping the counter
            // from 0 to u64::MAX. Only increment on first insertion (dedup).
            if dep_set.insert(dependent_tx.tx_id) {
                dependent_tx
                    .commit_dep_counter
                    .fetch_add(1, Ordering::AcqRel);
            }
            drop(dep_set);
            tracing::trace!(
                "register_commit_dependency: tx {} depends on tx {}",
                dependent_tx.tx_id,
                depended_on_tx_id
            );
        }
        TransactionState::Active => {
            turso_assert!(false, "a txn found dependent on active txn");
        }
        TransactionState::Committed(_) => {
            // Already committed — dependency trivially resolved.
        }
        TransactionState::Aborted | TransactionState::Terminated => {
            // Already aborted — cascade abort to dependent.
            drop(dep_set);
            dependent_tx.shared.abort_now.store(true, Ordering::Release);
            tracing::trace!(
                "register_commit_dependency: tx {} must abort (dep tx {} aborted)",
                dependent_tx.tx_id,
                depended_on_tx_id
            );
        }
    }
}

fn lookup_tx_state<A: ConcurrentAllocator>(
    txs: &SkipMap<TxID, Transaction<A>, BasicComparator, A>,
    finalized_tx_states: &SkipMap<TxID, TransactionState, BasicComparator, A>,
    tx_id: TxID,
) -> Option<TransactionState> {
    txs.get(&tx_id)
        .map(|entry| entry.value().state.load())
        .or_else(|| finalized_tx_states.get(&tx_id).map(|entry| *entry.value()))
}

fn lookup_finalized_tx_state<A: ConcurrentAllocator>(
    finalized_tx_states: &SkipMap<TxID, TransactionState, BasicComparator, A>,
    tx_id: TxID,
) -> Option<TransactionState> {
    finalized_tx_states.get(&tx_id).map(|entry| {
        let state = *entry.value();
        turso_assert!(
            !matches!(
                state,
                TransactionState::Active | TransactionState::Preparing(_)
            ),
            "finalized_tx_states contains non-final state for tx {tx_id}: {state:?}"
        );
        state
    })
}

fn is_begin_visible<A: ConcurrentAllocator>(
    txs: &SkipMap<TxID, Transaction<A>, BasicComparator, A>,
    finalized_tx_states: &SkipMap<TxID, TransactionState, BasicComparator, A>,
    tx: &Transaction<A>,
    rv: &RowVersion,
) -> bool {
    match rv.begin() {
        Some(TxTimestampOrID::Timestamp(rv_begin_ts)) => {
            turso_assert!(
                tx.begin_ts != rv_begin_ts,
                "begin_ts and committed rv_begin_ts cannot be equal: txn timestamps are strictly monotonic"
            );
            tx.begin_ts > rv_begin_ts
        }
        Some(TxTimestampOrID::TxID(rv_begin)) => {
            let visible = match txs.get(&rv_begin) {
                Some(tb_entry) => {
                    let tb = tb_entry.value();
                    let visible = match tb.state.load() {
                        TransactionState::Active => tx.tx_id == tb.tx_id && rv.end().is_none(),
                        TransactionState::Preparing(end_ts) => {
                            // Hekaton Table 1 / Section 2.5: speculative read of TB.
                            // If begin_ts > end_ts, the version would be visible once TB
                            // commits. Speculatively return true and register a dependency.
                            // Fixes partial commit visibility (Bug #8).
                            turso_assert!(
                                tx.tx_id != tb.tx_id,
                                "a txn cannot read its own row versions during prepare"
                            );
                            turso_assert!(
                                tx.begin_ts != end_ts,
                                "begin_ts and preparing end_ts cannot be equal: txn timestamps are strictly monotonic"
                            );
                            if tx.begin_ts > end_ts {
                                register_commit_dependency(txs, tx, rv_begin);
                                true
                            } else {
                                false
                            }
                        }
                        TransactionState::Committed(committed_ts) => {
                            turso_assert!(
                                tx.begin_ts != committed_ts,
                                "begin_ts and committed_ts cannot be equal: txn timestamps are strictly monotonic"
                            );
                            tx.begin_ts > committed_ts
                        }
                        TransactionState::Aborted => false,
                        TransactionState::Terminated => {
                            tracing::debug!(
                                "TODO: should reread rv's end field - it should have updated the timestamp in the row version by now"
                            );
                            false
                        }
                    };
                    tracing::trace!(
                        "is_begin_visible: tx={tx}, tb={tb} rv = {:?}-{:?} visible = {visible}",
                        rv.begin(),
                        rv.end()
                    );
                    visible
                }
                None => match lookup_finalized_tx_state(finalized_tx_states, rv_begin) {
                    Some(TransactionState::Committed(committed_ts)) => {
                        turso_assert!(
                            tx.begin_ts != committed_ts,
                            "begin_ts and committed_ts cannot be equal: txn timestamps are strictly monotonic"
                        );
                        tx.begin_ts > committed_ts
                    }
                    Some(TransactionState::Aborted) | Some(TransactionState::Terminated) => false,
                    Some(TransactionState::Active) | Some(TransactionState::Preparing(_)) => {
                        unreachable!(
                            "is_begin_visible: live tx {} missing from txs but present in finalized cache",
                            rv_begin
                        );
                    }
                    None => {
                        // Transaction was removed from the map after converting its TxID refs
                        // to Timestamps. The begin field should have been updated but we still
                        // see the stale TxID. Conservative fallback.
                        false
                    }
                },
            };
            visible
        }
        None => false,
    }
}

fn is_end_visible<A: ConcurrentAllocator>(
    txs: &SkipMap<TxID, Transaction<A>, BasicComparator, A>,
    finalized_tx_states: &SkipMap<TxID, TransactionState, BasicComparator, A>,
    current_tx: &Transaction<A>,
    row_version: &RowVersion,
) -> bool {
    match row_version.end() {
        Some(TxTimestampOrID::Timestamp(rv_end_ts)) => current_tx.begin_ts < rv_end_ts,
        Some(TxTimestampOrID::TxID(rv_end)) => {
            let visible = match txs.get(&rv_end) {
                Some(other_tx_entry) => {
                    let other_tx = other_tx_entry.value();
                    let visible = match other_tx.state.load() {
                        // V's sharp mind discovered an issue with the hekaton paper which basically states that a
                        // transaction can see a row version if the end is a TXId only if it isn't the same transaction.
                        // Source: https://avi.im/blag/2023/hekaton-paper-typo/
                        TransactionState::Active => current_tx.tx_id != other_tx.tx_id,
                        // Hekaton Table 2: speculative ignore of TE. If end_ts < begin_ts,
                        // we speculatively ignore V (treat deletion as committed). Register a
                        // dependency in case TE aborts (then V should have been visible).
                        TransactionState::Preparing(end_ts) => {
                            turso_assert!(
                                current_tx.tx_id != other_tx.tx_id,
                                "a txn is reading itself while preparing"
                            );
                            let visible = current_tx.begin_ts < end_ts;
                            if !visible {
                                register_commit_dependency(txs, current_tx, rv_end);
                            }
                            visible
                        }
                        TransactionState::Committed(committed_ts) => {
                            current_tx.begin_ts < committed_ts
                        }
                        TransactionState::Aborted => true,
                        // Table 2 (Hekaton): Reread V's End field. In this codebase Terminated is only
                        // reachable from Aborted, and abort rollback resets end to None → visible.
                        TransactionState::Terminated => true,
                    };
                    tracing::trace!(
                        "is_end_visible: tx={current_tx}, te={other_tx} rv = {:?}-{:?}  visible = {visible}",
                        row_version.begin(),
                        row_version.end()
                    );
                    visible
                }
                None => match lookup_finalized_tx_state(finalized_tx_states, rv_end) {
                    Some(TransactionState::Committed(committed_ts)) => {
                        current_tx.begin_ts < committed_ts
                    }
                    Some(TransactionState::Aborted) | Some(TransactionState::Terminated) => true,
                    Some(TransactionState::Active) | Some(TransactionState::Preparing(_)) => {
                        unreachable!(
                            "is_end_visible: live tx {rv_end} missing from txs but present in finalized cache"
                        );
                    }
                    None => {
                        // Transaction was removed after converting its TxID refs to Timestamps.
                        // The end field should have been updated. Conservative fallback.
                        true
                    }
                },
            };
            visible
        }
        None => true,
    }
}

impl<Clock: LogicalClock, A: ConcurrentAllocator> Debug for CommitState<Clock, A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Initial => write!(f, "Initial"),
            Self::Commit {
                end_ts,
                stamps_of_others,
            } => f
                .debug_struct("Commit")
                .field("end_ts", end_ts)
                .field("stamps_of_others", stamps_of_others)
                .finish(),
            Self::WaitForDependencies { end_ts } => f
                .debug_struct("WaitForDependencies")
                .field("end_ts", end_ts)
                .finish(),
            Self::BuildLogRecord(ctx) => f.debug_tuple("BuildLogRecord").field(ctx).finish(),
            Self::MarkDirtyKeys {
                end_ts,
                cursor,
                log_record,
            } => f
                .debug_struct("MarkDirtyKeys")
                .field("end_ts", end_ts)
                .field("cursor", cursor)
                .field("log_record", log_record)
                .finish(),
            Self::BeginCommitLogicalLog { end_ts, log_record } => f
                .debug_struct("BeginCommitLogicalLog")
                .field("end_ts", end_ts)
                .field("log_record", log_record)
                .finish(),
            Self::AwaitGroupCommit { end_ts, ticket } => f
                .debug_struct("AwaitGroupCommit")
                .field("end_ts", end_ts)
                .field("ticket", ticket)
                .finish(),
            Self::UpgradeLogicalLogHeader { end_ts, log_record } => f
                .debug_struct("UpgradeLogicalLogHeader")
                .field("end_ts", end_ts)
                .field("log_record", log_record)
                .finish(),
            Self::WriteLogicalLog { end_ts, log_record } => f
                .debug_struct("WriteLogicalLog")
                .field("end_ts", end_ts)
                .field("log_record", log_record)
                .finish(),
            Self::FinishLogicalLogWrite { end_ts } => f
                .debug_struct("FinishLogicalLogWrite")
                .field("end_ts", end_ts)
                .finish(),
            Self::MarkLogRecordWritten { end_ts } => f
                .debug_struct("MarkLogRecordWritten")
                .field("end_ts", end_ts)
                .finish(),
            Self::SyncLogicalLog { end_ts } => f
                .debug_struct("SyncLogicalLog")
                .field("end_ts", end_ts)
                .finish(),
            Self::SyncGroupPrefix { end_ts, ticket } => f
                .debug_struct("SyncGroupPrefix")
                .field("end_ts", end_ts)
                .field("ticket", ticket)
                .finish(),
            Self::GroupPrefixSynced { end_ts, ticket } => f
                .debug_struct("GroupPrefixSynced")
                .field("end_ts", end_ts)
                .field("ticket", ticket)
                .finish(),
            Self::EndCommitLogicalLog { end_ts } => f
                .debug_struct("EndCommitLogicalLog")
                .field("end_ts", end_ts)
                .finish(),
            Self::Checkpoint { state_machine: _ } => f.debug_struct("Checkpoint").finish(),
            Self::CommitEnd { end_ts } => {
                f.debug_struct("CommitEnd").field("end_ts", end_ts).finish()
            }
            Self::RewriteLiveVersions(ctx) => {
                f.debug_tuple("RewriteLiveVersions").field(ctx).finish()
            }
            Self::FinalizeCommit { end_ts } => f
                .debug_struct("FinalizeCommit")
                .field("end_ts", end_ts)
                .finish(),
            Self::PostCommit => write!(f, "PostCommit"),
        }
    }
}

impl PartialOrd for RowID {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RowID {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // Make sure table id is first comparison so that we sort first by table_id and then by
        // rowid. Due to order of the struct, table_id is first which is fine but if we were to
        // change it we would bring chaos.
        match self.table_id.cmp(&other.table_id) {
            std::cmp::Ordering::Equal => self.row_id.cmp(&other.row_id),
            ord => ord,
        }
    }
}
