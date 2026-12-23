//! The reads of an MVCC transaction, as key ranges of its tables and indexes.
//!
//! A cursor records its reads only when its transaction needs them at COMMIT.
//! It records one range for each seek, rewind or existence probe, from the
//! start of the walk to the key where the walk stopped, and nothing for each
//! step. It keeps its ranges and moves them to the [`TxReadSet`] of its
//! transaction when it closes.
//!
//! A probe reads the keys that are equal to one key. The transaction keeps each
//! probed key once and never makes it wider. A transaction probes a few keys
//! for each row that it writes, so the probed keys grow with its write set and
//! need no limit: COMMIT looks up each of them. The limits below are for the
//! other ranges, the walks of more than one key, and for the keys of key scans,
//! which COMMIT compares with each new row.

use crate::mvcc::database::{MVTableId, RowKey};
use crate::numeric::Numeric;
use crate::translate::collate::{CollationSeq, TextCollation};
use crate::translate::plan::IterationDirection;
use crate::types::{AsValueRef, ImmutableRecordRef, Value, ValueRef};
use crate::vdbe::affinity::Affinity;
use crate::{turso_assert, TransactionMode};
use rustc_hash::FxHashMap as HashMap;
use smallvec::SmallVec;
use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::ops::Bound;

/// The most ranges that a cursor keeps. Past it, the cursor moves its ranges to
/// its transaction.
const MAX_RANGES_PER_CURSOR: usize = 128;
/// The most ranges of more than one key that a transaction keeps for one table
/// or index and check. Past it, the transaction records the whole table.
pub(super) const MAX_RANGES_PER_TABLE: usize = 1024;
/// The most keys that a transaction keeps for the key scans of one table.
/// COMMIT compares each new row with each key. Past the limit, each new row
/// matches.
const MAX_SCANNED_KEYS_PER_TABLE: usize = 1024;

/// Which reads the cursors of a transaction record. The transaction decides it
/// once, when it begins.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadTracking {
    /// No cursor records its reads.
    Off,
    /// Only the cursors of foreign key checks record their reads.
    FkOnly,
}

impl ReadTracking {
    /// Only a BEGIN CONCURRENT transaction checks its reads at COMMIT. An
    /// exclusive transaction is already serial, and an autocommit read never
    /// runs in concurrent mode. A READ ONLY transaction records its reads too,
    /// because the PostgreSQL frontend can change it to READ WRITE after it
    /// began.
    pub(crate) fn at_begin(mode: TransactionMode) -> Self {
        match mode {
            TransactionMode::Concurrent => Self::FkOnly,
            TransactionMode::None | TransactionMode::Read | TransactionMode::Write => Self::Off,
        }
    }

    /// The check of the ranges that a cursor records, or None when the cursor
    /// records nothing. `fk_read` is how the cursor reads for a foreign key
    /// check, or None when it does not read for one.
    pub(in crate::mvcc) fn range_check(self, fk_read: Option<FkRead>) -> Option<RangeCheck> {
        match (self, fk_read) {
            (Self::Off, _) | (Self::FkOnly, None) => None,
            (Self::FkOnly, Some(FkRead::Probe)) => Some(RangeCheck::Existence),
            (Self::FkOnly, Some(FkRead::Scan)) => Some(RangeCheck::Versions),
        }
    }
}

/// How a cursor reads for a foreign key check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FkRead {
    /// The cursor reads keys that hold the values of the foreign key columns:
    /// the rowid of a parent, or a probe of a parent UNIQUE index or of a child
    /// index. A change of such a value removes a key and adds another, so a
    /// check of the existence of keys finds it.
    Probe,
    /// The cursor reads rows and compares the values of their foreign key
    /// columns, as a scan of a child table without an index on those columns
    /// does. A change of such a value keeps the key of the row, so only a check
    /// of its versions finds it.
    Scan,
}

/// What COMMIT checks in a recorded range.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RangeCheck {
    /// An [`FkRead::Scan`]: each version in the range that began or ended after
    /// the transaction began is a conflict.
    Versions,
    /// An [`FkRead::Probe`]: a key of the range is a conflict only if it exists
    /// at the end of the transaction and not at its begin, or the opposite.
    Existence,
}

/// A range of keys of one table or index. `lo` is not above `hi` in key order,
/// whatever the direction of the walk. An index key with fewer columns than the
/// index is a prefix: it compares equal to each key that starts with it, so
/// `Included` covers all of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::mvcc) struct KeyRange {
    pub(super) lo: Bound<RowKey>,
    pub(super) hi: Bound<RowKey>,
}

impl KeyRange {
    /// The key of the range, when the range holds only keys that are equal to
    /// one key. An index key with fewer columns is equal to each key that
    /// starts with it, so the key is the bound with fewer columns: it covers
    /// both bounds.
    fn probed_key(&self) -> Option<&RowKey> {
        match (&self.lo, &self.hi) {
            (Bound::Included(lo), Bound::Included(hi)) if lo == hi => {
                Some(if num_cols(hi) < num_cols(lo) { hi } else { lo })
            }
            _ => None,
        }
    }

    fn is_whole_table(&self) -> bool {
        matches!((&self.lo, &self.hi), (Bound::Unbounded, Bound::Unbounded))
    }
}

/// A key that a probe read. Keys with different numbers of columns are
/// different here, so that the keys have a total order: a prefix of an index
/// key compares equal to each key that starts with it, and two such keys are
/// not equal to each other.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct ProbedKey {
    num_cols: usize,
    key: RowKey,
}

/// The ranges that one cursor read.
#[derive(Debug)]
pub(crate) struct CursorReadRanges {
    pub(crate) check: RangeCheck,
    /// The ranges that ended, in the order that the cursor read them.
    pub(in crate::mvcc) ranges: Vec<KeyRange>,
    /// The range that the cursor reads now. The position of the cursor ends it.
    pub(crate) open: Option<OpenRange>,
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
    pub(crate) fn new(check: RangeCheck) -> Self {
        Self {
            check,
            ranges: Vec::new(),
            open: None,
        }
    }

    /// Adds the range from `start` to `end` that a walk in `dir` read. The
    /// range joins the last range when it starts in it or right after it.
    /// Returns false when the cursor has more ranges than
    /// [`MAX_RANGES_PER_CURSOR`]. The cursor then moves its ranges to its
    /// transaction.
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

        if let Some(last) = self.ranges.last_mut() {
            if !lower_is_below(&lo, &last.lo) && upper_reaches(&last.hi, &lo) {
                if upper_is_below(&last.hi, &hi) {
                    last.hi = hi;
                }

                return true;
            }
        }

        self.ranges.push(KeyRange { lo, hi });
        self.ranges.len() <= MAX_RANGES_PER_CURSOR
    }
}

/// The side of the keys equal to the key of a bound where the bound cuts the
/// key order.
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

/// The order of two cuts of the key order. A prefix key compares equal to each
/// key that starts with it, so its cuts are outside the cuts of such a key:
/// before or after all of them. Where the prefix holds no key past the longer
/// key, this order puts the cuts of the prefix outside anyway, which only makes
/// a range wider.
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

/// Whether a range that ends at `hi` and a range that starts at `lo` leave no
/// key between them. Two rowids that follow each other leave no key between
/// them.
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

/// The ranges that the cursors of a transaction read, for each table or index
/// and check.
#[derive(Debug, Default)]
pub(in crate::mvcc) struct TxReadSet {
    tables: HashMap<(MVTableId, RangeCheck), TableRanges>,
    /// The reads of the child rows of parent keys, for each child table that
    /// has no index on the columns of the foreign key.
    key_scans: HashMap<MVTableId, Vec<KeyScan>>,
}

/// A read of the rows of a table whose foreign key columns are equal to a key:
/// the child rows of a parent key. The check of a write to a parent row reads
/// them so when the child table has no index on the columns, with a scan of the
/// table. COMMIT fails when another transaction added a row that can have one
/// of the keys and that is still there, and not for each change of the table. A
/// scan with no columns has one empty key, which each row matches: the TRUNCATE
/// of a parent table reads so.
#[derive(Debug)]
pub(super) struct KeyScan {
    columns: Box<[KeyScanColumn]>,
    /// The keys, each with one value for each column. The set keeps one of the
    /// values 1 and 1.0, which is enough: [`KeyScanColumn::may_be_equal`]
    /// decides the same for both, or it does not decide.
    keys: BTreeSet<Box<[Value]>>,
}

impl KeyScan {
    /// The scan that each row matches.
    fn of_each_row() -> Self {
        Self {
            columns: Box::default(),
            keys: BTreeSet::from([Box::default()]),
        }
    }

    /// Whether the row `rowid` with the record `record` can have one of the
    /// keys in the columns.
    pub(super) fn may_match(&self, rowid: i64, record: &ImmutableRecordRef<'_>) -> bool {
        // Reads each column of the row once, and not once for each key.
        let row: SmallVec<[Option<ValueRef<'_>>; 4]> = self
            .columns
            .iter()
            .map(|column| column.value(rowid, record))
            .collect();

        self.keys.iter().any(|key| {
            self.columns
                .iter()
                .zip(&row)
                .zip(key.iter())
                .all(|((column, value), key)| column.may_be_equal(*value, key))
        })
    }
}

/// A foreign key column of a child table in a [`KeyScan`]. The comparison of
/// the foreign key has the SQLite order of values (`CollationSeq::Text`).
#[derive(Debug, Clone, PartialEq)]
pub struct KeyScanColumn {
    /// Where a row has its value of the column.
    pub(crate) source: KeyScanSource,
    /// The affinity that the comparison applies to the two values.
    pub(crate) affinity: Affinity,
    /// The collation of two texts in the comparison.
    pub(crate) collation: TextCollation,
}

/// Where a row has its value of a [`KeyScanColumn`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeyScanSource {
    /// The rowid: the column is the INTEGER PRIMARY KEY.
    Rowid,
    /// The field with this index of the record.
    Field(usize),
}

impl KeyScanColumn {
    /// The value of the column in the row `rowid` with the record `record`, or
    /// None when the record does not hold it: a row from before ALTER TABLE ADD
    /// COLUMN has the default of the column.
    fn value<'a>(&self, rowid: i64, record: &'a ImmutableRecordRef<'_>) -> Option<ValueRef<'a>> {
        match self.source {
            KeyScanSource::Rowid => Some(ValueRef::Numeric(Numeric::Integer(rowid))),
            KeyScanSource::Field(index) => record.get_value_opt(index),
        }
    }

    /// Whether `value`, the value of the column in a row (see [`Self::value`]),
    /// can be equal to `key`, as the comparison of the foreign key sees them.
    /// It decides the pairs that the comparison opcodes compare without a
    /// conversion: two integers, two numbers when the affinity does not convert
    /// them to texts, two texts when the affinity does not convert them to
    /// numbers, and two blobs. Each other pair of values can be equal.
    fn may_be_equal(&self, value: Option<ValueRef<'_>>, key: &Value) -> bool {
        let Some(value) = value else {
            return true;
        };

        let decides = match (value, key) {
            // A NULL child key references no parent row, and no value is equal
            // to NULL.
            (ValueRef::Null, _) | (_, Value::Null) => return false,
            (ValueRef::Numeric(Numeric::Integer(_)), Value::Numeric(Numeric::Integer(_)))
            | (ValueRef::Blob(_), Value::Blob(_)) => true,
            (ValueRef::Numeric(_), Value::Numeric(_)) => self.affinity != Affinity::Text,
            // A custom collation can be unregistered before COMMIT.
            (ValueRef::Text(_), Value::Text(_)) => {
                !self.affinity.is_numeric() && !self.collation.is_custom()
            }
            (ValueRef::Numeric(_) | ValueRef::Text(_) | ValueRef::Blob(_), _) => false,
        };

        !decides
            || CollationSeq::Text(self.collation)
                .compare(value, key.as_value_ref())
                .is_eq()
    }
}

/// The ranges of one table or index and check.
#[derive(Debug, Default)]
pub(super) struct TableRanges {
    /// The keys that probes read, each key once.
    probed_keys: BTreeSet<ProbedKey>,
    /// The ranges that are not the read of a probe.
    ranges: Vec<KeyRange>,
    /// The transaction read the whole table. `probed_keys` and `ranges` are
    /// then empty.
    whole_table: bool,
    /// The cursors that record ranges of the table and are not closed yet. The
    /// ranges that they keep are not in `probed_keys` and `ranges`.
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

    /// Takes the ranges of a cursor that closes.
    pub(in crate::mvcc) fn cursor_closed(&mut self, table_id: MVTableId, cursor: CursorReadRanges) {
        let table = self.recorded_table(table_id, cursor.check);
        turso_assert!(
            table.open_cursors > 0,
            "more cursors closed than opened for a table"
        );
        table.open_cursors -= 1;
        table.add(cursor.ranges);
    }

    /// Takes `ranges`, which a cursor of `table_id` that stays open recorded
    /// with `check`.
    pub(in crate::mvcc) fn cursor_moved_ranges(
        &mut self,
        table_id: MVTableId,
        check: RangeCheck,
        ranges: Vec<KeyRange>,
    ) {
        self.recorded_table(table_id, check).add(ranges);
    }

    /// Frees the ranges, when the transaction ends. A cursor can close after
    /// that, so the tables stay, and they take no more ranges.
    pub(super) fn release(&mut self) {
        for table in self.tables.values_mut() {
            table.read_whole();
        }

        self.key_scans = HashMap::default();
    }

    /// The ranges of `table_id` with `check`, which an open cursor records.
    fn recorded_table(&mut self, table_id: MVTableId, check: RangeCheck) -> &mut TableRanges {
        self.tables
            .get_mut(&(table_id, check))
            .expect("a cursor that records ranges counted itself when it opened")
    }

    /// Each table or index and check that the transaction read, with its
    /// ranges.
    pub(super) fn tables(
        &self,
    ) -> impl Iterator<Item = (MVTableId, RangeCheck, &TableRanges)> + '_ {
        self.tables
            .iter()
            .map(|(&(table_id, check), table)| (table_id, check, table))
    }

    /// Records that the transaction read the rows of `table_id` whose `columns`
    /// are equal to `key`. Past [`MAX_SCANNED_KEYS_PER_TABLE`] keys, it read
    /// each row of the table.
    pub(in crate::mvcc) fn record_key_scan(
        &mut self,
        table_id: MVTableId,
        columns: &[KeyScanColumn],
        key: Box<[Value]>,
    ) {
        let scans = self.key_scans.entry(table_id).or_default();

        if scans.iter().any(|scan| scan.columns.is_empty()) {
            return;
        }

        match scans.iter_mut().find(|scan| *scan.columns == *columns) {
            Some(scan) => {
                scan.keys.insert(key);
            }
            None => scans.push(KeyScan {
                columns: columns.into(),
                keys: BTreeSet::from([key]),
            }),
        }

        let keys: usize = scans.iter().map(|scan| scan.keys.len()).sum();

        if keys > MAX_SCANNED_KEYS_PER_TABLE {
            *scans = vec![KeyScan::of_each_row()];
        }
    }

    /// Each table of which the transaction read the child rows of keys, with
    /// these reads.
    pub(super) fn key_scans(&self) -> impl Iterator<Item = (MVTableId, &[KeyScan])> + '_ {
        self.key_scans
            .iter()
            .map(|(&table_id, scans)| (table_id, scans.as_slice()))
    }

    /// The number of keys of which the transaction read the child rows with a
    /// scan.
    #[cfg(any(test, debug_assertions))]
    pub(super) fn key_scan_count(&self) -> usize {
        self.key_scans
            .values()
            .flatten()
            .map(|scan| scan.keys.len())
            .sum()
    }

    /// The number of probed keys and ranges with `check` that closed cursors
    /// recorded. A whole table counts as one.
    #[cfg(any(test, debug_assertions))]
    pub(super) fn range_count(&self, check: RangeCheck) -> usize {
        self.tables
            .iter()
            .filter(|((_, table_check), _)| *table_check == check)
            .map(|(_, table)| {
                if table.whole_table {
                    1
                } else {
                    table.probed_keys.len() + table.ranges.len()
                }
            })
            .sum()
    }

    /// The probed keys of `table_id` as ranges of one key, in key order, and
    /// then its other ranges. Also whether the ranges are the whole table, and
    /// the count of the cursors that still record it.
    #[cfg(test)]
    pub(super) fn table_ranges(
        &self,
        table_id: MVTableId,
        check: RangeCheck,
    ) -> Option<(Vec<KeyRange>, bool, u32)> {
        self.tables.get(&(table_id, check)).map(|table| {
            let ranges = table
                .probed_keys
                .iter()
                .map(|probed| KeyRange {
                    lo: Bound::Included(probed.key.clone()),
                    hi: Bound::Included(probed.key.clone()),
                })
                .chain(table.ranges.iter().cloned())
                .collect();

            (ranges, table.whole_table, table.open_cursors)
        })
    }
}

impl TableRanges {
    /// The bounds of each range that COMMIT checks.
    pub(super) fn bounds(&self) -> impl Iterator<Item = (Bound<&RowKey>, Bound<&RowKey>)> + '_ {
        // The ranges of a cursor that is still open are not here yet. A
        // statement that failed can leave a cursor open until its reset.
        let whole_table = (self.whole_table || self.open_cursors > 0)
            .then_some((Bound::Unbounded, Bound::Unbounded));
        let probed_keys = self
            .probed_keys
            .iter()
            .map(|probed| (Bound::Included(&probed.key), Bound::Included(&probed.key)));
        let ranges = self
            .ranges
            .iter()
            .map(|range| (range.lo.as_ref(), range.hi.as_ref()));

        whole_table.into_iter().chain(probed_keys).chain(ranges)
    }

    /// Adds `ranges`. A probed key is kept once. Past [`MAX_RANGES_PER_TABLE`]
    /// other ranges, the table is read whole.
    fn add(&mut self, ranges: Vec<KeyRange>) {
        if self.whole_table {
            return;
        }

        for range in ranges {
            if let Some(key) = range.probed_key() {
                self.probed_keys.insert(ProbedKey {
                    num_cols: num_cols(key),
                    key: key.clone(),
                });
            } else if !range.is_whole_table() && self.ranges.len() < MAX_RANGES_PER_TABLE {
                self.ranges.push(range);
            } else {
                self.read_whole();
                return;
            }
        }
    }

    /// Records the whole table, which covers each key and range.
    fn read_whole(&mut self) {
        self.whole_table = true;
        self.probed_keys = BTreeSet::new();
        self.ranges = Vec::new();
    }
}
