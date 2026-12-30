//! The reads of an MVCC transaction, as key ranges of its tables and indexes.
//!
//! A cursor records its reads only when its transaction needs them at COMMIT.
//! It records one range for each seek, rewind or existence probe, from the
//! start of the walk to the key where the walk stopped, and nothing for each
//! step. It keeps its ranges and moves them to the [`TxReadSet`] of its
//! transaction when its statement is done or when it closes.
//!
//! A probe reads the keys that are equal to one key. The transaction keeps each
//! probed key once and never makes it wider. The limits below are for the other
//! ranges, the walks of more than one key, and for the keys of new-row checks,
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
/// The most keys that a transaction keeps for the new-row checks of one table.
/// COMMIT compares each new row with each key. Past the limit, each new row
/// matches.
const MAX_NEW_ROW_KEYS_PER_TABLE: usize = 1024;

/// Which reads the cursors of a transaction record. The transaction decides it
/// once, when it begins.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadTracking {
    /// No cursor records its reads.
    Off,
    /// Only the cursors with a [`CursorMark::Check`] record their reads. Only
    /// foreign key checks open such cursors.
    MarkedOnly,
}

impl ReadTracking {
    /// Only a BEGIN CONCURRENT transaction checks its reads at COMMIT. An
    /// exclusive transaction is already serial, and an autocommit read never
    /// runs in concurrent mode. A READ ONLY transaction records its reads too,
    /// because the PostgreSQL frontend can change it to READ WRITE after it
    /// began.
    pub(crate) fn at_begin(mode: TransactionMode) -> Self {
        match mode {
            TransactionMode::Concurrent => Self::MarkedOnly,
            TransactionMode::None | TransactionMode::Read | TransactionMode::Write => Self::Off,
        }
    }

    /// Whether COMMIT checks what the transaction read.
    pub(in crate::mvcc) fn checks_reads_at_commit(self) -> bool {
        self != Self::Off
    }

    /// What COMMIT checks for the reads of a cursor with `mark`, or None when
    /// the cursor records nothing.
    pub(in crate::mvcc) fn check_for(self, mark: CursorMark) -> Option<CommitCheck> {
        match (self, mark) {
            (Self::Off, _) | (Self::MarkedOnly, CursorMark::TransactionDefault) => None,
            (Self::MarkedOnly, CursorMark::Check(check)) => Some(check),
        }
    }
}

/// Whether the code that opens a cursor asks for a check of its reads at
/// COMMIT.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CursorMark {
    /// No. The [`ReadTracking`] of the transaction decides alone, and no
    /// current mode records the reads of such a cursor.
    TransactionDefault,
    /// Yes: COMMIT must make this check.
    Check(CommitCheck),
}

/// What COMMIT checks again for the keys that a cursor read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CommitCheck {
    /// Fails if a key that was read appeared or disappeared. A change of the
    /// row that keeps its key passes. For a reader that asks only whether a key
    /// exists, and uses no other value of the row.
    KeyExistence,
    /// Fails if any row in the range changed. For a reader that uses values
    /// outside the key: a change of such a value keeps the key of the row, so
    /// [`Self::KeyExistence`] would not find it.
    AnyChange,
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
    pub(crate) check: CommitCheck,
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
    pub(crate) fn new(check: CommitCheck) -> Self {
        Self {
            check,
            ranges: Vec::new(),
            open: None,
        }
    }

    /// Adds the range from `start` to `end` that a walk in `dir` read. The
    /// range joins the last range when it starts in it. Two different probed
    /// keys do not join, because a transaction keeps probed keys without a
    /// limit, but not ranges of more than one key. Returns false when the
    /// cursor has more ranges than [`MAX_RANGES_PER_CURSOR`]. The cursor then
    /// moves its ranges to its transaction.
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
            RangeEdge::lower(&lo) <= RangeEdge::upper(&hi),
            "a read range ends before it starts"
        );
        let range = KeyRange { lo, hi };

        if let Some(last) = self.ranges.last_mut() {
            let are_two_keys = matches!(
                (last.probed_key(), range.probed_key()),
                (Some(last), Some(key)) if last != key
            );

            let start = RangeEdge::lower(&range.lo);
            let starts_in_last =
                RangeEdge::lower(&last.lo) <= start && start <= RangeEdge::upper(&last.hi);

            if starts_in_last && !are_two_keys {
                if RangeEdge::upper(&last.hi) < RangeEdge::upper(&range.hi) {
                    last.hi = range.hi;
                }

                return true;
            }
        }

        self.ranges.push(range);
        self.ranges.len() <= MAX_RANGES_PER_CURSOR
    }
}

/// Where a range starts or ends: a place between the keys of one table or
/// index.
#[derive(Debug, Clone, Copy)]
enum RangeEdge<'a> {
    /// Before each key.
    Start,
    /// Next to the keys that are equal to this key, on this side of them.
    At(&'a RowKey, Side),
    /// After each key.
    End,
}

/// The side of a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Side {
    Before,
    After,
}

impl<'a> RangeEdge<'a> {
    /// The edge where a range with the lower bound `lo` starts.
    fn lower(lo: &'a Bound<RowKey>) -> Self {
        match lo {
            Bound::Included(key) => Self::At(key, Side::Before),
            Bound::Excluded(key) => Self::At(key, Side::After),
            Bound::Unbounded => Self::Start,
        }
    }

    /// The edge where a range with the upper bound `hi` ends.
    fn upper(hi: &'a Bound<RowKey>) -> Self {
        match hi {
            Bound::Included(key) => Self::At(key, Side::After),
            Bound::Excluded(key) => Self::At(key, Side::Before),
            Bound::Unbounded => Self::End,
        }
    }
}

impl Ord for RangeEdge<'_> {
    /// An index key with fewer columns is equal to each key that starts with
    /// it, so its edges are outside the edges of all these keys: (3) before,
    /// (3, 7) before, (3, 7) after, (3) after. If no key is between two of
    /// these edges, this order can make a range wider than necessary, which is
    /// safe.
    fn cmp(&self, other: &Self) -> Ordering {
        let ((a, a_side), (b, b_side)) = match (*self, *other) {
            (Self::Start, Self::Start) | (Self::End, Self::End) => return Ordering::Equal,
            (Self::Start, _) | (_, Self::End) => return Ordering::Less,
            (_, Self::Start) | (Self::End, _) => return Ordering::Greater,
            (Self::At(a, a_side), Self::At(b, b_side)) => ((a, a_side), (b, b_side)),
        };

        a.cmp(b).then_with(|| match num_cols(a).cmp(&num_cols(b)) {
            Ordering::Equal => a_side.cmp(&b_side),
            Ordering::Less => match a_side {
                Side::Before => Ordering::Less,
                Side::After => Ordering::Greater,
            },
            Ordering::Greater => match b_side {
                Side::Before => Ordering::Greater,
                Side::After => Ordering::Less,
            },
        })
    }
}

impl PartialOrd for RangeEdge<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

// Not derived: `==` of two keys ignores the columns that only one of them has,
// and the order of the edges does not.
impl PartialEq for RangeEdge<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for RangeEdge<'_> {}

/// The number of columns of an index key, or 0 for a rowid.
fn num_cols(key: &RowKey) -> usize {
    match key {
        RowKey::Int(_) => 0,
        RowKey::Record(key) => key.metadata.num_cols,
    }
}

/// The ranges that the cursors of a transaction read, for each table or index
/// and check.
#[derive(Debug, Default)]
pub(in crate::mvcc) struct TxReadSet {
    tables: HashMap<(MVTableId, CommitCheck), TableReads>,
    /// The checks for new rows, for each table.
    new_row_checks: HashMap<MVTableId, Vec<NewRowCheck>>,
}

/// Makes COMMIT fail when another transaction gave a row one of `keys` in
/// `columns`, with an INSERT or an UPDATE, and the row is still there. For a
/// reader that scanned a table without an index for rows with a key.
///
/// For example, a reader finds no row with `parent_id = 2`. A new row with
/// `parent_id = 3` then does not matter, but with a record of the whole scan it
/// would make COMMIT fail. With no columns, each new row matches.
#[derive(Debug)]
pub(super) struct NewRowCheck {
    columns: Box<[NewRowCheckColumn]>,
    /// The keys, each with one value for each column. The set keeps one of the
    /// values 1 and 1.0. That is enough: if a row can have the other one,
    /// [`NewRowCheckColumn::may_be_equal`] is true for the one that it keeps.
    keys: BTreeSet<Box<[Value]>>,
}

impl NewRowCheck {
    /// The check that each new row matches.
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

/// A column that a [`NewRowCheck`] compares, with the comparison that the
/// reader used. It has the SQLite order of values (`CollationSeq::Text`).
#[derive(Debug, Clone, PartialEq)]
pub struct NewRowCheckColumn {
    /// Where a row has its value of the column.
    pub(crate) source: ColumnSource,
    /// The affinity that the comparison applies to the two values.
    pub(crate) affinity: Affinity,
    /// The collation of two texts in the comparison.
    pub(crate) collation: TextCollation,
}

/// Where a row has its value of a [`NewRowCheckColumn`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ColumnSource {
    /// The rowid: the column is the INTEGER PRIMARY KEY.
    Rowid,
    /// The field with this index of the record.
    Field(usize),
}

impl NewRowCheckColumn {
    /// The value of the column in the row `rowid` with the record `record`, or
    /// None when the record does not hold it: a row from before ALTER TABLE ADD
    /// COLUMN has the default of the column.
    fn value<'a>(&self, rowid: i64, record: &'a ImmutableRecordRef<'_>) -> Option<ValueRef<'a>> {
        match self.source {
            ColumnSource::Rowid => Some(ValueRef::Numeric(Numeric::Integer(rowid))),
            ColumnSource::Field(index) => record.get_value_opt(index),
        }
    }

    /// Whether `value`, the value of the column in a row (see [`Self::value`]),
    /// can be equal to `key`, as the comparison of the reader sees them.
    /// It compares only the pairs that the comparison opcodes compare without a
    /// conversion. Each other pair can be equal: a wrong true makes COMMIT fail
    /// without a reason, but a wrong false hides a conflict.
    fn may_be_equal(&self, value: Option<ValueRef<'_>>, key: &Value) -> bool {
        let Some(value) = value else {
            return true;
        };

        let is_equal = || {
            CollationSeq::Text(self.collation)
                .compare(value, key.as_value_ref())
                .is_eq()
        };

        match (value, key) {
            // No value is equal to NULL.
            (ValueRef::Null, _) | (_, Value::Null) => false,
            (ValueRef::Numeric(Numeric::Integer(_)), Value::Numeric(Numeric::Integer(_)))
            | (ValueRef::Blob(_), Value::Blob(_)) => is_equal(),
            (ValueRef::Numeric(_), Value::Numeric(_)) if self.affinity != Affinity::Text => {
                is_equal()
            }
            // A custom collation can be unregistered before COMMIT.
            (ValueRef::Text(_), Value::Text(_))
                if !self.affinity.is_numeric() && !self.collation.is_custom() =>
            {
                is_equal()
            }
            (ValueRef::Numeric(_) | ValueRef::Text(_) | ValueRef::Blob(_), _) => true,
        }
    }
}

/// What a transaction read of one table or index, for one check.
#[derive(Debug, Default)]
pub(super) struct TableReads {
    reads: Reads,
    /// The cursors that still record reads of the table. The ranges that they
    /// keep are not in `reads`.
    recording_cursors: u32,
}

#[derive(Debug)]
enum Reads {
    Details {
        /// The keys that probes read, each key once. They have no limit: the
        /// transaction probes only a few keys for each row that it writes, and
        /// it keeps these rows in memory too. With a limit, a large transaction
        /// would fail each time that another one adds or removes any key of the
        /// table.
        probed_keys: BTreeSet<ProbedKey>,
        /// The ranges that are not the read of a probe, at most
        /// [`MAX_RANGES_PER_TABLE`].
        ranges: Vec<KeyRange>,
    },
    /// The transaction read the whole table, or more ranges than it keeps.
    WholeTable,
}

impl Default for Reads {
    fn default() -> Self {
        Self::Details {
            probed_keys: BTreeSet::new(),
            ranges: Vec::new(),
        }
    }
}

impl TxReadSet {
    /// Counts a cursor that starts to record the ranges of `table_id`.
    pub(in crate::mvcc) fn recording_started(&mut self, table_id: MVTableId, check: CommitCheck) {
        self.tables
            .entry((table_id, check))
            .or_default()
            .recording_cursors += 1;
    }

    /// Takes the ranges of a cursor that records no more.
    pub(in crate::mvcc) fn recording_stopped(
        &mut self,
        table_id: MVTableId,
        cursor: CursorReadRanges,
    ) {
        let table = self.recorded_table(table_id, cursor.check);
        turso_assert!(
            table.recording_cursors > 0,
            "more cursors stopped to record a table than started"
        );
        table.recording_cursors -= 1;
        table.add(cursor.ranges);
    }

    /// Takes `ranges`, which a cursor of `table_id` that stays open recorded
    /// with `check`.
    pub(in crate::mvcc) fn add_ranges(
        &mut self,
        table_id: MVTableId,
        check: CommitCheck,
        ranges: Vec<KeyRange>,
    ) {
        self.recorded_table(table_id, check).add(ranges);
    }

    /// Frees the ranges, when the transaction ends. A cursor can close after
    /// that, so the tables stay, and they take no more ranges.
    pub(super) fn release(&mut self) {
        for table in self.tables.values_mut() {
            table.forget_details();
        }

        self.new_row_checks = HashMap::default();
    }

    /// The ranges of `table_id` with `check`, which an open cursor records.
    fn recorded_table(&mut self, table_id: MVTableId, check: CommitCheck) -> &mut TableReads {
        self.tables
            .get_mut(&(table_id, check))
            .expect("a cursor that records ranges counted itself when it opened")
    }

    /// Each table or index and check that the transaction read, with its
    /// ranges.
    pub(super) fn tables(
        &self,
    ) -> impl Iterator<Item = (MVTableId, CommitCheck, &TableReads)> + '_ {
        self.tables
            .iter()
            .map(|(&(table_id, check), table)| (table_id, check, table))
    }

    /// Makes COMMIT check that no other transaction added a row of `table_id`
    /// with `key` in `columns`. Past [`MAX_NEW_ROW_KEYS_PER_TABLE`] keys, each
    /// new row of the table matches.
    pub(in crate::mvcc) fn add_new_row_check(
        &mut self,
        table_id: MVTableId,
        columns: &[NewRowCheckColumn],
        key: Box<[Value]>,
    ) {
        let checks = self.new_row_checks.entry(table_id).or_default();

        if checks.iter().any(|check| check.columns.is_empty()) {
            return;
        }

        match checks.iter_mut().find(|check| *check.columns == *columns) {
            Some(check) => {
                check.keys.insert(key);
            }
            None => checks.push(NewRowCheck {
                columns: columns.into(),
                keys: BTreeSet::from([key]),
            }),
        }

        let keys: usize = checks.iter().map(|check| check.keys.len()).sum();

        if keys > MAX_NEW_ROW_KEYS_PER_TABLE {
            *checks = vec![NewRowCheck::of_each_row()];
        }
    }

    /// Each table that has checks for new rows, with these checks.
    pub(super) fn new_row_checks(&self) -> impl Iterator<Item = (MVTableId, &[NewRowCheck])> + '_ {
        self.new_row_checks
            .iter()
            .map(|(&table_id, checks)| (table_id, checks.as_slice()))
    }

    /// The number of probed keys and ranges with `check` that closed cursors
    /// recorded. A whole table counts as one.
    #[cfg(any(test, debug_assertions))]
    pub(super) fn range_count(&self, check: CommitCheck) -> usize {
        self.tables
            .iter()
            .filter(|((_, table_check), _)| *table_check == check)
            .map(|(_, table)| match &table.reads {
                Reads::Details {
                    probed_keys,
                    ranges,
                } => probed_keys.len() + ranges.len(),
                Reads::WholeTable => 1,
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
        check: CommitCheck,
    ) -> Option<(Vec<KeyRange>, bool, u32)> {
        self.tables.get(&(table_id, check)).map(|table| {
            let (ranges, is_whole_table) = match &table.reads {
                Reads::Details {
                    probed_keys,
                    ranges,
                } => {
                    let probed_keys = probed_keys.iter().map(|probed| KeyRange {
                        lo: Bound::Included(probed.key.clone()),
                        hi: Bound::Included(probed.key.clone()),
                    });

                    (probed_keys.chain(ranges.iter().cloned()).collect(), false)
                }
                Reads::WholeTable => (Vec::new(), true),
            };

            (ranges, is_whole_table, table.recording_cursors)
        })
    }
}

impl TableReads {
    /// The bounds of each range that COMMIT checks.
    pub(super) fn bounds(&self) -> impl Iterator<Item = (Bound<&RowKey>, Bound<&RowKey>)> + '_ {
        let details = match &self.reads {
            // The ranges of a cursor that still records are not here yet. The
            // cursors of a statement that failed can record until its reset.
            Reads::Details { .. } if self.recording_cursors > 0 => None,
            Reads::Details {
                probed_keys,
                ranges,
            } => Some((probed_keys, ranges)),
            Reads::WholeTable => None,
        };
        let whole_table = details
            .is_none()
            .then_some((Bound::Unbounded, Bound::Unbounded));
        let details = details.into_iter().flat_map(|(probed_keys, ranges)| {
            let probed_keys = probed_keys
                .iter()
                .map(|probed| (Bound::Included(&probed.key), Bound::Included(&probed.key)));
            let ranges = ranges
                .iter()
                .map(|range| (range.lo.as_ref(), range.hi.as_ref()));

            probed_keys.chain(ranges)
        });

        whole_table.into_iter().chain(details)
    }

    /// Adds `new_ranges`. A probed key is kept once. Past
    /// [`MAX_RANGES_PER_TABLE`] other ranges, it forgets the details.
    fn add(&mut self, new_ranges: Vec<KeyRange>) {
        let Reads::Details {
            probed_keys,
            ranges,
        } = &mut self.reads
        else {
            return;
        };

        for range in new_ranges {
            if let Some(key) = range.probed_key() {
                probed_keys.insert(ProbedKey {
                    num_cols: num_cols(key),
                    key: key.clone(),
                });
            } else if !range.is_whole_table() && ranges.len() < MAX_RANGES_PER_TABLE {
                ranges.push(range);
            } else {
                self.forget_details();
                return;
            }
        }
    }

    /// Frees the keys and ranges, and takes no more. COMMIT then checks the
    /// whole table, which covers them.
    fn forget_details(&mut self) {
        self.reads = Reads::WholeTable;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mvcc::database::SortableIndexKey;
    use crate::sync::Arc;
    use crate::translate::collate::CollationSeq;
    use crate::types::{ImmutableRecord, IndexInfo, KeyInfo};

    fn index_key(values: &[i64]) -> RowKey {
        let index_info = IndexInfo::new(
            std::array::from_fn::<_, 2, _>(|_| KeyInfo {
                sort_order: crate::ast::SortOrder::Asc,
                collation: CollationSeq::BINARY,
                nulls_order: None,
            }),
            true,
            values.len(),
            false,
        )
        .unwrap();
        let values: Vec<Value> = values.iter().map(|value| Value::from_i64(*value)).collect();
        let record = ImmutableRecord::from_values(&values, values.len()).unwrap();

        RowKey::Record(Arc::new(
            SortableIndexKey::new_from_payload_in(
                record.get_payload(),
                Arc::new(index_info),
                crate::alloc::TursoAllocator,
            )
            .unwrap(),
        ))
    }

    #[test]
    fn edges_of_a_key_are_outside_the_edges_of_the_keys_that_start_with_it() {
        let [two_nine, three, three_seven, three_nine, four] =
            [&[2, 9][..], &[3], &[3, 7], &[3, 9], &[4]].map(index_key);
        let in_order = [
            RangeEdge::Start,
            RangeEdge::At(&two_nine, Side::After),
            RangeEdge::At(&three, Side::Before),
            RangeEdge::At(&three_seven, Side::Before),
            RangeEdge::At(&three_seven, Side::After),
            RangeEdge::At(&three_nine, Side::Before),
            RangeEdge::At(&three_nine, Side::After),
            RangeEdge::At(&three, Side::After),
            RangeEdge::At(&four, Side::Before),
            RangeEdge::End,
        ];

        for (i, a) in in_order.iter().enumerate() {
            for (j, b) in in_order.iter().enumerate() {
                assert_eq!(a.cmp(b), i.cmp(&j), "{a:?}, {b:?}");
                assert_eq!(a == b, i == j, "{a:?}, {b:?}");
            }
        }
    }
}
