//! The reads of an MVCC transaction, as key ranges of its tables and indexes.
//!
//! A cursor records its reads only when its transaction needs them at COMMIT. It records
//! one range for each seek, rewind or existence probe, from the start of the walk to the
//! key where the walk stopped, and nothing for each step. It keeps its ranges and moves
//! them to the [`TxReadSet`] of its transaction once, when it closes.

use crate::mvcc::database::{MVTableId, RowKey};
use crate::translate::plan::IterationDirection;
use crate::{turso_assert, IsolationLevel, TransactionMode};
use rustc_hash::FxHashMap as HashMap;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::ops::Bound;

/// The most ranges that a cursor keeps. Past it, the cursor records the whole table.
pub(super) const MAX_RANGES_PER_CURSOR: usize = 128;
/// The most ranges that a transaction keeps for one table or index and check. Past it,
/// the ranges join, and when more than half of this number stay, the transaction records
/// the whole table.
const MAX_RANGES_PER_TABLE: usize = 1024;

/// Which reads the cursors of a transaction record. The transaction decides it once,
/// when it begins.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadTracking {
    /// No cursor records its reads.
    Off,
    /// Only the cursors of foreign key checks and foreign key actions record their reads.
    FkOnly,
    /// All cursors record their reads.
    All,
}

impl ReadTracking {
    /// Only a BEGIN CONCURRENT transaction checks its reads at COMMIT. An exclusive
    /// transaction is already serial, and an autocommit read never runs in concurrent
    /// mode. A READ ONLY transaction records its reads too, because the PostgreSQL
    /// frontend can change it to READ WRITE after it began.
    pub(crate) fn at_begin(mode: TransactionMode, isolation: IsolationLevel) -> Self {
        match mode {
            TransactionMode::Concurrent => match isolation {
                IsolationLevel::Serializable => Self::All,
                IsolationLevel::Snapshot => Self::FkOnly,
            },
            TransactionMode::None | TransactionMode::Read | TransactionMode::Write => Self::Off,
        }
    }

    /// The check of the ranges that a cursor records, or None when the cursor records
    /// nothing. `fk_read` is how the cursor reads for a foreign key check or action, or
    /// None when it does not read for one.
    pub(in crate::mvcc) fn range_check(self, fk_read: Option<FkRead>) -> Option<RangeCheck> {
        match (self, fk_read) {
            (Self::Off, _) | (Self::FkOnly, None) => None,
            (Self::FkOnly | Self::All, Some(FkRead::Probe)) => Some(RangeCheck::Existence),
            (Self::FkOnly | Self::All, Some(FkRead::Scan)) | (Self::All, None) => {
                Some(RangeCheck::Versions)
            }
        }
    }
}

/// How a cursor reads for a foreign key check or a foreign key action.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FkRead {
    /// The cursor reads keys that hold the values of the foreign key columns: the rowid of
    /// a parent, or a probe of a parent UNIQUE index or of a child index. A change of such
    /// a value removes a key and adds another, so a check of the existence of keys finds
    /// it.
    Probe,
    /// The cursor reads rows and compares the values of their foreign key columns, as a
    /// scan of a child table without an index on those columns does. A change of such a
    /// value keeps the key of the row, so only a check of its versions finds it.
    Scan,
}

/// What a transaction records of the reads of a cursor, if it records reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CursorReads {
    /// The key ranges that the cursor reads. `Some` is how the cursor reads for a foreign
    /// key check or action.
    Ranges(Option<FkRead>),
    /// All of the table of the cursor, recorded when the cursor opens. The cursor itself
    /// records nothing. An index method opens its cursors so: it keeps them until the
    /// transaction ends, so they could not move their ranges to the transaction when they
    /// close. An index method also opens such cursors to write, so at SERIALIZABLE a
    /// transaction that only inserts into a table with an index method index (such as FTS
    /// or a vector index) conflicts with each concurrent write to it.
    WholeTable,
}

/// What COMMIT checks in a recorded range.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RangeCheck {
    /// A SERIALIZABLE read, or an [`FkRead::Scan`]: each version in the range that began
    /// or ended after the transaction began is a conflict.
    Versions,
    /// An [`FkRead::Probe`]: a key of the range is a conflict only if it exists at the end
    /// of the transaction and not at its begin, or the opposite.
    Existence,
}

/// A range of keys of one table or index. `lo` is not above `hi` in key order, whatever
/// the direction of the walk. An index key with fewer columns than the index is a prefix:
/// it compares equal to each key that starts with it, so `Included` covers all of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::mvcc) struct KeyRange {
    pub(super) lo: Bound<RowKey>,
    pub(super) hi: Bound<RowKey>,
}

/// The ranges that one cursor read.
#[derive(Debug)]
pub(crate) struct CursorReadRanges {
    pub(crate) check: RangeCheck,
    /// The ranges that ended, in the order that the cursor read them.
    pub(in crate::mvcc) ranges: Vec<KeyRange>,
    /// The range that the cursor reads now. The position of the cursor ends it.
    pub(crate) open: Option<OpenRange>,
    /// The transaction counts the cursor in its open cursors. A cursor whose statement
    /// ended gave its ranges to the transaction and is not counted until it reads again.
    pub(in crate::mvcc) counted: bool,
}

/// A range that a cursor reads now.
#[derive(Debug)]
pub(crate) struct OpenRange {
    /// The first key of the walk.
    pub(crate) start: Bound<RowKey>,
    /// The direction of the walk.
    pub(crate) dir: IterationDirection,
}

impl CursorReadRanges {
    /// The ranges of a cursor that the transaction counts in its open cursors.
    pub(crate) fn new(check: RangeCheck) -> Self {
        Self {
            check,
            ranges: Vec::new(),
            open: None,
            counted: true,
        }
    }

    /// Adds the range from `start` to `end` that a walk in `dir` read. The range joins
    /// the last range when it starts in it or right after it. Returns false when the
    /// cursor has more ranges than [`MAX_RANGES_PER_CURSOR`].
    pub(crate) fn push(
        &mut self,
        start: Bound<RowKey>,
        end: Bound<RowKey>,
        dir: IterationDirection,
    ) -> bool {
        let (lo, hi) = match dir {
            IterationDirection::Forwards => (start, end),
            IterationDirection::Backwards => (end, start),
        };
        turso_assert!(
            !upper_is_below_lower(&hi, &lo),
            "a read range ends before it starts"
        );
        push_joined(&mut self.ranges, KeyRange { lo, hi });
        self.ranges.len() <= MAX_RANGES_PER_CURSOR
    }

    /// The key of the last range, if that range is one key.
    pub(in crate::mvcc) fn last_point(&self) -> Option<&RowKey> {
        match self.ranges.last().map(|last| (&last.lo, &last.hi)) {
            Some((Bound::Included(lo), Bound::Included(hi))) if lo == hi => Some(lo),
            _ => None,
        }
    }

    /// Removes the last range, which is one key, and returns its key.
    #[turso_macros::spec(requires: self.last_point().is_some())]
    pub(in crate::mvcc) fn pop_point(&mut self) -> RowKey {
        let last = self.ranges.pop().expect("the cursor has a last range");
        match (last.lo, last.hi) {
            (Bound::Included(lo), Bound::Included(hi)) if lo == hi => lo,
            (lo, hi) => panic!("the last range is not one key: {lo:?} to {hi:?}"),
        }
    }
}

/// Adds `range` to `ranges`. The range joins the last range when it starts in it or right
/// after it, because the joined range then covers both.
fn push_joined(ranges: &mut Vec<KeyRange>, range: KeyRange) {
    if let Some(last) = ranges.last_mut() {
        if !lower_is_below(&range.lo, &last.lo) && upper_reaches(&last.hi, &range.lo) {
            if upper_is_below(&last.hi, &range.hi) {
                last.hi = range.hi;
            }
            return;
        }
    }
    ranges.push(range);
}

/// The side of the keys equal to the key of a bound where the bound cuts the key order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Side {
    Before,
    After,
}

/// Where the lower bound `bound` cuts the key order. None for no bound.
fn lower_cut(bound: &Bound<RowKey>) -> Option<(&RowKey, Side)> {
    match bound {
        Bound::Included(key) => Some((key, Side::Before)),
        Bound::Excluded(key) => Some((key, Side::After)),
        Bound::Unbounded => None,
    }
}

/// Where the upper bound `bound` cuts the key order. None for no bound.
fn upper_cut(bound: &Bound<RowKey>) -> Option<(&RowKey, Side)> {
    match bound {
        Bound::Included(key) => Some((key, Side::After)),
        Bound::Excluded(key) => Some((key, Side::Before)),
        Bound::Unbounded => None,
    }
}

/// The order of two cuts of the key order. A prefix key compares equal to each key that
/// starts with it, so its cuts are outside the cuts of such a key: before or after all
/// of them. Where the prefix holds no key past the longer key, this order puts the cuts
/// of the prefix outside anyway, which only makes a range wider.
fn cut_order((a, a_side): (&RowKey, Side), (b, b_side): (&RowKey, Side)) -> Ordering {
    let order = a.cmp(b);
    if order != Ordering::Equal {
        return order;
    }
    match num_cols(a).cmp(&num_cols(b)) {
        Ordering::Equal => a_side.cmp(&b_side),
        Ordering::Less => match a_side {
            Side::Before => Ordering::Less,
            Side::After => Ordering::Greater,
        },
        Ordering::Greater => match b_side {
            Side::Before => Ordering::Greater,
            Side::After => Ordering::Less,
        },
    }
}

/// A total order of lower bounds to sort ranges by. A prefix key comes before the longer
/// keys that start with it, because a prefix compares equal to them.
fn lower_bound_order(a: &Bound<RowKey>, b: &Bound<RowKey>) -> Ordering {
    match (a, b) {
        (Bound::Unbounded, Bound::Unbounded) => Ordering::Equal,
        (Bound::Unbounded, _) => Ordering::Less,
        (_, Bound::Unbounded) => Ordering::Greater,
        (
            Bound::Included(a_key) | Bound::Excluded(a_key),
            Bound::Included(b_key) | Bound::Excluded(b_key),
        ) => a_key
            .cmp(b_key)
            .then_with(|| num_cols(a_key).cmp(&num_cols(b_key)))
            .then_with(|| matches!(a, Bound::Excluded(_)).cmp(&matches!(b, Bound::Excluded(_)))),
    }
}

/// The number of columns of an index key, or 0 for a rowid.
fn num_cols(key: &RowKey) -> usize {
    match key {
        RowKey::Int(_) => 0,
        RowKey::Record(key) => key.metadata.num_cols,
    }
}

/// Whether the lower bound `a` starts before the lower bound `b`.
fn lower_is_below(a: &Bound<RowKey>, b: &Bound<RowKey>) -> bool {
    match (lower_cut(a), lower_cut(b)) {
        (_, None) => false,
        (None, _) => true,
        (Some(a), Some(b)) => cut_order(a, b).is_lt(),
    }
}

/// Whether the upper bound `a` ends before the upper bound `b`.
fn upper_is_below(a: &Bound<RowKey>, b: &Bound<RowKey>) -> bool {
    match (upper_cut(a), upper_cut(b)) {
        (None, _) => false,
        (_, None) => true,
        (Some(a), Some(b)) => cut_order(a, b).is_lt(),
    }
}

/// Whether the upper bound `hi` ends before the lower bound `lo` starts.
fn upper_is_below_lower(hi: &Bound<RowKey>, lo: &Bound<RowKey>) -> bool {
    match (upper_cut(hi), lower_cut(lo)) {
        (Some(hi), Some(lo)) => cut_order(hi, lo).is_lt(),
        _ => false,
    }
}

/// Whether a range that ends at `hi` and a range that starts at `lo` leave no key
/// between them. Two rowids that follow each other leave no key between them.
fn upper_reaches(hi: &Bound<RowKey>, lo: &Bound<RowKey>) -> bool {
    if let (Bound::Included(RowKey::Int(hi)), Bound::Included(RowKey::Int(lo))) = (hi, lo) {
        return *lo <= hi.saturating_add(1);
    }
    match (upper_cut(hi), lower_cut(lo)) {
        (None, _) => true,
        (_, None) => false,
        (Some(hi), Some(lo)) => cut_order(lo, hi).is_le(),
    }
}

/// The ranges that the cursors of a transaction read, for each table or index and check.
#[derive(Debug, Default)]
pub(in crate::mvcc) struct TxReadSet {
    tables: HashMap<(MVTableId, RangeCheck), TableRanges>,
    /// The points that cursors removed from their ranges because the transaction wrote
    /// a key that the point matches, by the table or index, the written key and the
    /// check. The value is the key of the point: the written key, or a prefix of it.
    /// While the write is in the write set, the check of the write set at COMMIT covers
    /// the point. A rollback that removes the write puts the point back. The map gets
    /// one entry for each insert after a probe of its key, and only from a cursor that
    /// records: at SERIALIZABLE, or of a foreign key check or action. An empty map does
    /// not allocate.
    covered_points: BTreeMap<(MVTableId, RowKey, RangeCheck), RowKey>,
}

/// The ranges of one table or index and check.
#[derive(Debug, Default)]
struct TableRanges {
    ranges: Vec<KeyRange>,
    /// The transaction read the whole table. `ranges` is then empty.
    whole_table: bool,
    /// The cursors that record ranges of the table and are not closed yet. Their ranges
    /// are not in `ranges`.
    open_cursors: u32,
}

impl TxReadSet {
    /// Counts a cursor that starts to record the ranges of `table_id`.
    pub(in crate::mvcc) fn cursor_opened(&mut self, table_id: MVTableId, check: RangeCheck) {
        self.tables
            .entry((table_id, check))
            .or_default()
            .open_cursors += 1;
    }

    /// Takes the ranges of a cursor that closes, or of a cursor whose statement ended.
    #[turso_macros::spec(requires: cursor.counted)]
    pub(in crate::mvcc) fn cursor_closed(&mut self, table_id: MVTableId, cursor: CursorReadRanges) {
        let table = self
            .tables
            .get_mut(&(table_id, cursor.check))
            .expect("a cursor that records ranges counted itself when it opened");
        turso_assert!(
            table.open_cursors > 0,
            "more cursors closed than opened for a table"
        );
        table.open_cursors -= 1;
        table.add(cursor.ranges.into_iter());
    }

    /// Keeps the point `point` with `check`, which a cursor removed from its ranges
    /// because the transaction wrote `written` to `table_id` (see
    /// `close_read_range_before_insert`), until a rollback removes that write. When
    /// two points of the same write and check come, the point with fewer columns
    /// stays: it matches each key that the other point matches.
    pub(in crate::mvcc) fn point_covered_by_write(
        &mut self,
        table_id: MVTableId,
        written: RowKey,
        check: RangeCheck,
        point: RowKey,
    ) {
        match self.covered_points.entry((table_id, written, check)) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(point);
            }
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                if num_cols(&point) < num_cols(entry.get()) {
                    entry.insert(point);
                }
            }
        }
    }

    /// Records again the points that the write of `written` to `table_id` covered,
    /// because a savepoint rollback or a statement rollback removed that write. Each
    /// point keeps the key and the check that its cursor recorded.
    pub(super) fn write_removed(&mut self, table_id: MVTableId, written: &RowKey) {
        if self.covered_points.is_empty() {
            return;
        }
        for check in [RangeCheck::Versions, RangeCheck::Existence] {
            let Some(point) = self
                .covered_points
                .remove(&(table_id, written.clone(), check))
            else {
                continue;
            };
            let range = KeyRange {
                lo: Bound::Included(point.clone()),
                hi: Bound::Included(point),
            };
            self.tables
                .entry((table_id, check))
                .or_default()
                .add(std::iter::once(range));
        }
    }

    /// Records that the transaction read all of `table_id`.
    pub(in crate::mvcc) fn read_whole_table(&mut self, table_id: MVTableId, check: RangeCheck) {
        self.tables
            .entry((table_id, check))
            .or_default()
            .read_whole();
    }

    /// The number of ranges with `check` that closed cursors recorded. A whole table
    /// counts as one.
    #[cfg(any(test, debug_assertions))]
    pub(super) fn range_count(&self, check: RangeCheck) -> usize {
        self.tables
            .iter()
            .filter(|((_, table_check), _)| *table_check == check)
            .map(|(_, table)| {
                if table.whole_table {
                    1
                } else {
                    table.ranges.len()
                }
            })
            .sum()
    }

    /// The ranges of `table_id`, whether they are the whole table, and the count of the
    /// cursors that still record it.
    #[cfg(test)]
    pub(super) fn table_ranges(
        &self,
        table_id: MVTableId,
        check: RangeCheck,
    ) -> Option<(&[KeyRange], bool, u32)> {
        self.tables
            .get(&(table_id, check))
            .map(|table| (&table.ranges[..], table.whole_table, table.open_cursors))
    }
}

impl TableRanges {
    /// Adds `ranges`. A range joins the last range when it starts in it or right after it.
    /// Past [`MAX_RANGES_PER_TABLE`] ranges, all ranges join. When more than half of that
    /// number stay, the table is read whole. Thus a join of all ranges comes at most once
    /// for each half of the cap of added ranges.
    fn add(&mut self, ranges: impl Iterator<Item = KeyRange>) {
        if self.whole_table {
            return;
        }
        for range in ranges {
            push_joined(&mut self.ranges, range);
        }
        if self.ranges.len() > MAX_RANGES_PER_TABLE {
            self.join_ranges();
            if self.ranges.len() > MAX_RANGES_PER_TABLE / 2 {
                self.read_whole();
            }
        }
    }

    /// Sorts the ranges by their lower bound, and joins each range into the range before
    /// it when it starts in that range or right after it. Equal ranges become one, such
    /// as the probes of one parent key by the foreign key checks of many child rows.
    fn join_ranges(&mut self) {
        // The order only decides which ranges join. `push_joined` joins a range only
        // when the result covers it, whatever the order.
        self.ranges
            .sort_unstable_by(|a, b| lower_bound_order(&a.lo, &b.lo));
        let mut joined = Vec::with_capacity(self.ranges.len());
        for range in self.ranges.drain(..) {
            push_joined(&mut joined, range);
        }
        self.ranges = joined;
    }

    /// Records the whole table, which covers each range.
    fn read_whole(&mut self) {
        self.whole_table = true;
        self.ranges = Vec::new();
    }
}
