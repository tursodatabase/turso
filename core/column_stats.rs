//! The column statistics of ANALYZE: what one scan of a table collects for
//! each column, and the value that the table `__turso_internal_stats` stores
//! for a column.
//!
//! ANALYZE gives each row of a table to a [TableScan]. After the scan,
//! [TableScan::finish] makes a [ColumnStats] for each column, and
//! [ColumnStats::encode] makes the stored value. [ColumnStats::decode] reads
//! a stored value, and returns `None` for a value that it cannot use.
//!
//! # What the scan keeps
//!
//! For each column:
//!
//! - The number of NULL values, and the number of wide values. A value of
//!   more than [WIDE_VALUE_BYTES] bytes is wide. The scan does not keep it,
//!   and it counts as one distinct value. PostgreSQL has the same rule and
//!   the same number (`WIDTH_THRESHOLD` in `analyze.c`): "a wide value is
//!   unlikely to be duplicated at all, much less be a most-common value".
//! - The count of each value, while the column has at most
//!   [EXACT_DISTINCT_VALUES] different values. This number is a decision of
//!   this implementation.
//! - A HyperLogLog sketch of the values, for the number of different values
//!   of a column with more values than that.
//! - The smallest and the largest value.
//!
//! For the table, the scan keeps a uniform sample of [SAMPLE_ROWS] rows.
//!
//! # What the statistics have
//!
//! The list of the most common values and the histogram have the rules of
//! `compute_scalar_stats()` and `analyze_mcv_list()` of PostgreSQL
//! (`src/backend/commands/analyze.c`). The functions of this module name the
//! parts that they port. The numbers [MOST_COMMON_VALUES], [HISTOGRAM_BUCKETS]
//! and [SAMPLE_ROWS] are the defaults of PostgreSQL: `default_statistics_target`
//! is 100, and `std_typanalyze()` asks for 300 rows for each bucket.
//!
//! These things are different from PostgreSQL, because the scan reads each
//! row:
//!
//! - The numbers of rows, of NULL values and of wide values are exact.
//! - The number of different values is exact if the column has at most
//!   [EXACT_DISTINCT_VALUES] of them, or if the sample has each row of the
//!   table. If not, it comes from the sketch. PostgreSQL estimates it from
//!   the sample, with the estimator of Haas and Stokes.
//! - When the scan has the count of each value, the list and the histogram
//!   come from these counts, as if the sample of PostgreSQL had each row.
//! - The part of a common value is its part of the values that are not NULL
//!   in the sample, times the exact part of the rows that are not NULL.
//!   Thus the parts of the list and the part of NULL values add up to 1 at
//!   most.
//! - The smallest and the largest value are stored. PostgreSQL reads them
//!   from an index at planning time (`get_actual_variable_range()`).
//!
//! PostgreSQL also stores the average width and the correlation of a column
//! with the row order. This module does not.

use std::hash::Hasher;
use std::sync::OnceLock;

use rapidhash::quality::RapidHasher;
use rustc_hash::FxHashMap as HashMap;

use crate::schema::{BTreeTable, Column};
use crate::storage::sqlite3_ondisk::{read_varint, write_varint_to_vec};
use crate::translate::collate::{CollationSeq, TextCollation};
use crate::types::{AsValueRef, ImmutableRecord, ImmutableRecordRef, Value, ValueRef};
use crate::vdbe::affinity::Affinity;
use crate::vdbe::hash_table::value_budget_size;
use crate::Result;

/// The largest number of values in the list of the most common values of a
/// column. `default_statistics_target` of PostgreSQL.
const MOST_COMMON_VALUES: usize = 100;

/// The largest number of buckets of the histogram of a column.
/// `default_statistics_target` of PostgreSQL.
const HISTOGRAM_BUCKETS: usize = 100;

/// The number of rows of the sample of a table. `std_typanalyze()` of
/// PostgreSQL asks for 300 rows for each bucket of a histogram, from Corollary
/// 1 to Theorem 5 of "Random sampling for histogram construction: how much is
/// enough?" (Chaudhuri, Motwani and Narasayya, SIGMOD 1998), as its comment
/// says.
const SAMPLE_ROWS: usize = 300 * HISTOGRAM_BUCKETS;

/// The scan counts each value of a column while the column has at most this
/// many different values. A decision of this implementation.
const EXACT_DISTINCT_VALUES: usize = 1_000;

/// A value of more bytes than this number is not kept. `WIDTH_THRESHOLD` of
/// PostgreSQL.
const WIDE_VALUE_BYTES: usize = 1_024;

/// The sketch of a column has 2^12 = 4,096 registers. The standard error of
/// its estimate is 1.04 / sqrt(4096) = 1.6% ("Every Row Counts: Combining
/// Sketches and Sampling for Accurate Group-By Result Estimates", Freitag and
/// Neumann, CIDR 2019, section 2.1). The number of registers is a decision of
/// this implementation.
const SKETCH_BITS: u32 = 12;

/// The sample of a table has at most this many bytes of values. This is the
/// memory limit of a hash join in Turso. A decision of this implementation.
const SAMPLE_BYTES: usize = 64 * 1024 * 1024;

/// The seed of the random numbers of the sample. With a fixed seed, the same
/// rows give the same statistics. SQLite also has a fixed seed for the samples
/// of `sqlite_stat4` (`analyze.c`: "iPrn = 0x689e962d*(u32)nCol ^
/// 0xd0944565*(u32)sqlite3_value_int(argv[2])"). PostgreSQL has a random seed.
const SAMPLE_SEED: u64 = 0x689e_962d_d094_4565;

/// The seed of the hash of the values of the sketch.
const SKETCH_HASH_SEED: u64 = 0x5eed_c01a_57a7_0001;

/// The number of the format of the value that [ColumnStats::encode] makes.
/// The row of `__turso_internal_stats` has this number in its column
/// `format`. A reader uses a row only if it knows the number.
pub(crate) const COLUMN_STATS_FORMAT: i64 = 1;

/// The table that stores the statistics: one row for each column, with the
/// name of the table in `tbl`, [KIND_COLUMN] in `kind`, the name of the
/// column in `name`, [COLUMN_STATS_FORMAT] in `format` and the value of
/// [ColumnStats::encode] in `stat`. The column `kind` leaves space for other
/// statistics, for example of an index or of a group of columns.
///
/// The statistics are derived data. A reader uses a row only if it knows the
/// shape of the table and the kind and the format of the row, and it ignores
/// each other row with no error.
pub(crate) const COLUMN_STATS_TABLE: &str = "__turso_internal_stats";

/// The value of the column `kind` for the statistics of one column.
pub(crate) const KIND_COLUMN: &str = "column";

/// The value of the column `kind` for the row sample of a table: a row with
/// the name of the table in `tbl`, an empty text in `name`,
/// [ROW_SAMPLE_FORMAT] in `format` and the value of [RowSample::encode] in
/// `stat`.
pub(crate) const KIND_ROW_SAMPLE: &str = "row_sample";

/// The number of the format of the value that [RowSample::encode] makes.
pub(crate) const ROW_SAMPLE_FORMAT: i64 = 1;

/// The largest number of rows of a stored row sample. "HyPer uses a random
/// sample of 1000 rows per table and applies the predicates on that sample"
/// (Leis et al., "How Good Are Query Optimizers, Really?", VLDB 2015,
/// section 3.1). Index-based join sampling has the same number: "By default,
/// cardinalities are estimated using index-based sampling and a sample size
/// of 1,000" (Leis et al., CIDR 2017, section 4.1).
///
/// The sample of a table with at most this many rows has each row of the
/// table. The sample of a larger table has this many rows, and each row of
/// the table is in it with the same probability.
const ROW_SAMPLE_ROWS: usize = 1_000;

/// A stored row sample has at most this many bytes. A table with rows of
/// more bytes gets no row sample. Each connection of a process shares one
/// copy of the statistics, and the optimizer reads each row of a sample for
/// each condition of its table. A decision of this implementation.
const ROW_SAMPLE_BYTES: usize = 1024 * 1024;

/// Whether `table` is [COLUMN_STATS_TABLE] with the columns that this version
/// makes. A different tool, or a later version of Turso, can make a table
/// with this name and other columns.
pub(crate) fn has_known_shape(table: &BTreeTable) -> bool {
    table.has_rowid
        && table
            .columns()
            .iter()
            .map(|column| column.name.as_str())
            .eq(["tbl", "kind", "name", "format", "stat"])
}

/// How ANALYZE reads the values of one column.
#[derive(Clone, Copy, Debug, PartialEq)]
#[turso_macros::keep_visibility("the instruction ColumnStatsInit of the public type Insn has it")]
pub struct ColumnSpec {
    /// The collation of the column. Two values are the same value if the
    /// comparison of SQLite with this collation says so.
    pub(crate) collation: TextCollation,
    /// The affinity of the column. The scan gets the values after the
    /// affinity changed them.
    affinity: Affinity,
}

impl ColumnSpec {
    /// How ANALYZE reads `column`, or `None` if the column gets no statistics:
    ///
    /// - A column of a typed dialect, whose comparisons are those of the type.
    /// - A virtual generated column, which the table does not store.
    /// - A column with a collation of an application or of a locale. The
    ///   order of such a collation can change between two opens of the
    ///   database, and then the stored histogram is not in order.
    pub(crate) fn of(column: &Column) -> Option<Self> {
        if column.value_type().is_some() || column.is_virtual_generated() {
            return None;
        }
        let CollationSeq::Text(
            collation @ (TextCollation::Binary | TextCollation::NoCase | TextCollation::Rtrim),
        ) = column.collation()
        else {
            return None;
        };
        Some(Self {
            collation,
            affinity: column.affinity(),
        })
    }
}

/// The statistics of one column.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ColumnStats {
    /// ANALYZE read each row of the table. If not, the numbers of rows, of
    /// NULL values and of wide values are those of the rows that it read.
    pub(crate) full_scan: bool,
    /// `distinct` is an exact count. If not, it comes from the sketch.
    pub(crate) exact_distinct: bool,
    /// The number of rows that ANALYZE read.
    pub(crate) rows: u64,
    /// The number of these rows with a NULL value.
    pub(crate) nulls: u64,
    /// The number of these rows with a wide value.
    pub(crate) wide: u64,
    /// The number of different values that are not NULL. Each wide value is
    /// one different value.
    pub(crate) distinct: u64,
    pub(crate) collation: TextCollation,
    affinity: Affinity,
    /// The most common values with their counts, in the order of the counts,
    /// the largest count first. A count is the number of the values of
    /// `most_common_base` that are equal to the value.
    pub(crate) most_common: Vec<(Value, u64)>,
    /// The number of values that are not NULL, in which `most_common` counts.
    /// It is `rows - nulls` if the counts come from each row, and the number
    /// of such values of the sample if not.
    most_common_base: u64,
    /// The bounds of the buckets of the histogram, in ascending order: the
    /// values that are not in `most_common`, cut into buckets with equal
    /// numbers of rows. Empty, or two bounds or more. Two bounds can be the
    /// same value, when that value has the rows of a complete bucket.
    pub(crate) histogram: Vec<Value>,
    /// The smallest and the largest value that is not NULL and not wide.
    pub(crate) min_max: Option<(Value, Value)>,
}

/// A bit of the first number of a stored value.
const FLAG_FULL_SCAN: u64 = 1;
const FLAG_EXACT_DISTINCT: u64 = 2;

impl ColumnStats {
    /// The part of the rows that have the most common value at `position`.
    pub(crate) fn most_common_part(&self, position: usize) -> f64 {
        if self.most_common_base == 0 || self.rows == 0 {
            return 0.0;
        }
        let part_of_values = self.most_common[position].1 as f64 / self.most_common_base as f64;
        part_of_values * (self.rows - self.nulls) as f64 / self.rows as f64
    }

    /// The mean number of bytes of a value of the column, as the memory
    /// budget of a hash table counts them ([value_budget_size]). `None` if
    /// the statistics have no row.
    ///
    /// A most common value counts with its part of the values. The bounds of
    /// the histogram cut the other values into buckets with equal numbers of
    /// rows, so each bound counts the same. A wide value counts with the
    /// smallest size of a wide value, because the statistics do not keep it.
    pub(crate) fn mean_budget_bytes(&self) -> Option<f64> {
        if self.rows == 0 {
            return None;
        }
        let bytes = |value: &Value| value_budget_size(value.as_value_ref()) as f64;
        let rows = self.rows as f64;
        let null_part = self.nulls as f64 / rows;
        let wide_part = self.wide as f64 / rows;
        let other_part = (1.0 - null_part - wide_part).max(0.0);
        let (common_part, common_bytes) = if self.most_common_base == 0 {
            (0.0, 0.0)
        } else {
            let base = self.most_common_base as f64;
            self.most_common
                .iter()
                .fold((0.0, 0.0), |(part, sum), (value, count)| {
                    let part_of_value = *count as f64 / base;
                    (part + part_of_value, sum + part_of_value * bytes(value))
                })
        };
        let mean_of = |values: &mut dyn Iterator<Item = &Value>| {
            let (count, sum) = values.fold((0.0, 0.0), |(count, sum), value| {
                (count + 1.0, sum + bytes(value))
            });
            (count > 0.0).then(|| sum / count)
        };
        // The values that are not most common: the histogram has them. Without
        // a histogram, the smallest and the largest value are the only others
        // that the statistics keep.
        let rest_mean = mean_of(&mut self.histogram.iter()).or_else(|| {
            self.min_max
                .as_ref()
                .and_then(|(min, max)| mean_of(&mut [min, max].into_iter()))
        });
        let mean_of_other = match rest_mean {
            Some(rest_mean) => common_bytes + (1.0 - common_part).max(0.0) * rest_mean,
            None if common_part > 0.0 => common_bytes / common_part,
            None => 0.0,
        };
        Some(
            null_part * value_budget_size(ValueRef::Null) as f64
                + wide_part * WIDE_VALUE_BYTES as f64
                + other_part * mean_of_other,
        )
    }

    /// The value that the column `stat` of `__turso_internal_stats` stores:
    /// numbers as varints of SQLite, and then one record of SQLite with the
    /// values.
    ///
    /// ```text
    /// flags                  FLAG_FULL_SCAN | FLAG_EXACT_DISTINCT
    /// rows, nulls, wide, distinct
    /// collation              0 = BINARY, 1 = NOCASE, 2 = RTRIM
    /// affinity               the affinity character of SQLite
    /// most_common_base
    /// n                      the number of most common values
    /// n counts
    /// h                      the number of histogram bounds
    /// m                      1 if the record has the smallest and the largest value
    /// length of the record
    /// record                 n most common values, h bounds, smallest, largest
    /// ```
    fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        let mut flags = 0;
        if self.full_scan {
            flags |= FLAG_FULL_SCAN;
        }
        if self.exact_distinct {
            flags |= FLAG_EXACT_DISTINCT;
        }
        for number in [flags, self.rows, self.nulls, self.wide, self.distinct] {
            write_varint_to_vec(number, &mut out);
        }
        write_varint_to_vec(collation_code(self.collation), &mut out);
        write_varint_to_vec(self.affinity.aff_mask() as u64, &mut out);
        write_varint_to_vec(self.most_common_base, &mut out);
        write_varint_to_vec(self.most_common.len() as u64, &mut out);
        for (_, count) in &self.most_common {
            write_varint_to_vec(*count, &mut out);
        }
        write_varint_to_vec(self.histogram.len() as u64, &mut out);
        write_varint_to_vec(u64::from(self.min_max.is_some()), &mut out);
        let values = self
            .most_common
            .iter()
            .map(|(value, _)| value)
            .chain(&self.histogram)
            .chain(self.min_max.iter().flat_map(|(min, max)| [min, max]));
        let count =
            self.most_common.len() + self.histogram.len() + 2 * usize::from(self.min_max.is_some());
        let record = ImmutableRecord::from_values(values, count)?;
        write_varint_to_vec(record.get_payload().len() as u64, &mut out);
        out.extend_from_slice(record.get_payload());
        Ok(out)
    }

    /// The statistics of a stored value of the format [COLUMN_STATS_FORMAT].
    /// `None` if the bytes are not such a value, or if a number in it is not
    /// possible. The statistics are derived data, and the bytes can come from
    /// a different tool or from a damaged file, so the reader ignores such a
    /// value with no error.
    fn decode(bytes: &[u8]) -> Option<Self> {
        let mut rest = bytes;
        let mut number = || -> Option<u64> {
            let (value, length) = read_varint(rest).ok()?;
            rest = rest.get(length..)?;
            Some(value)
        };
        let flags = number()?;
        if flags & !(FLAG_FULL_SCAN | FLAG_EXACT_DISTINCT) != 0 {
            return None;
        }
        let rows = number()?;
        let nulls = number()?;
        let wide = number()?;
        let distinct = number()?;
        let collation = collation_of_code(number()?)?;
        let affinity = affinity_of_character(number()?)?;
        let most_common_base = number()?;
        let most_common_count = usize::try_from(number()?).ok()?;

        let not_null = rows.checked_sub(nulls)?;
        // Each wide value is one different value, and a column has at most
        // one value for each row.
        if wide > not_null || distinct > not_null || distinct < wide.min(1) {
            return None;
        }
        if (distinct == 0) != (not_null == 0) || most_common_base > not_null {
            return None;
        }
        if most_common_count as u64 > distinct {
            return None;
        }
        let mut counts = Vec::new();
        counts.try_reserve(most_common_count).ok()?;
        let mut sum_of_counts: u64 = 0;
        for _ in 0..most_common_count {
            let count = number()?;
            // The list has the largest count first.
            if count == 0 || counts.last().is_some_and(|previous| count > *previous) {
                return None;
            }
            sum_of_counts = sum_of_counts.checked_add(count)?;
            counts.push(count);
        }
        if sum_of_counts > most_common_base {
            return None;
        }
        let histogram_count = usize::try_from(number()?).ok()?;
        if histogram_count == 1 || histogram_count as u64 > distinct {
            return None;
        }
        let has_min_max = match number()? {
            0 => false,
            1 => true,
            _ => return None,
        };
        // The record has the smallest and the largest value if and only if
        // the scan kept a value.
        if has_min_max != (not_null > wide) {
            return None;
        }
        if !has_min_max && (most_common_count > 0 || histogram_count > 0) {
            return None;
        }
        let record_length = usize::try_from(number()?).ok()?;
        if rest.len() != record_length {
            return None;
        }

        let value_count = most_common_count + histogram_count + 2 * usize::from(has_min_max);
        let mut values = Vec::new();
        values.try_reserve(value_count).ok()?;
        if value_count > 0 {
            let record = ImmutableRecordRef::from_bin_record(rest);
            for value in record.iter().ok()? {
                let value = value.ok()?;
                if matches!(value, ValueRef::Null) || values.len() == value_count {
                    return None;
                }
                values.push(value.to_owned().ok()?);
            }
        }
        if values.len() != value_count {
            return None;
        }

        let order = CollationSeq::Text(collation);
        let compare = |a: &Value, b: &Value| order.compare(a.as_value_ref(), b.as_value_ref());
        let min_max = if has_min_max {
            let max = values.pop()?;
            let min = values.pop()?;
            if compare(&min, &max).is_gt() {
                return None;
            }
            Some((min, max))
        } else {
            None
        };
        let histogram = values.split_off(most_common_count);
        if let Some((min, max)) = &min_max {
            let is_in_range =
                |value: &Value| compare(min, value).is_le() && compare(value, max).is_le();
            if !values.iter().chain(&histogram).all(is_in_range) {
                return None;
            }
        }
        if !histogram
            .windows(2)
            .all(|pair| compare(&pair[0], &pair[1]).is_le())
        {
            return None;
        }
        Some(Self {
            full_scan: flags & FLAG_FULL_SCAN != 0,
            exact_distinct: flags & FLAG_EXACT_DISTINCT != 0,
            rows,
            nulls,
            wide,
            distinct,
            collation,
            affinity,
            most_common: values.into_iter().zip(counts).collect(),
            most_common_base,
            histogram,
            min_max,
        })
    }
}

/// What the instruction ColumnStatsInit has: the table that ANALYZE reads, and
/// the name and the reading rules of each of its columns that get statistics.
#[derive(Clone, Debug)]
pub struct ColumnStatsScanSpec {
    pub(crate) table: String,
    pub(crate) columns: Vec<(String, ColumnSpec)>,
}

/// The column statistics of the table that a statement of ANALYZE reads: the
/// state of the instructions ColumnStatsInit, ColumnStatsStep and
/// ColumnStatsGet.
pub(crate) struct ColumnStatsScan {
    spec: ColumnStatsScanSpec,
    state: ScanState,
}

enum ScanState {
    /// The scan gets the rows of the table.
    Rows(TableScan),
    /// After the scan: the stored value of each column (`None` if the scan
    /// got no row), and the stored row sample of the table (`None` if the
    /// table gets none).
    Values(Option<Vec<Vec<u8>>>, Option<Vec<u8>>),
}

/// The statistics of one column of a scan, as ANALYZE stores them.
pub(crate) struct StoredValue<'a> {
    pub(crate) table: &'a str,
    pub(crate) column: &'a str,
    /// The value of [ColumnStats::encode].
    pub(crate) stat: &'a [u8],
}

impl ColumnStatsScan {
    pub(crate) fn new(spec: &ColumnStatsScanSpec) -> Self {
        let columns: Vec<ColumnSpec> = spec.columns.iter().map(|(_, column)| *column).collect();
        Self {
            spec: spec.clone(),
            state: ScanState::Rows(TableScan::new(&columns)),
        }
    }

    /// The number of columns of the scan.
    pub(crate) fn column_count(&self) -> usize {
        self.spec.columns.len()
    }

    /// Give the scan the next row of the table: one value for each column
    /// of the scan, as SQL reads the column.
    pub(crate) fn push_row<V: AsValueRef>(&mut self, values: &[V]) -> Result<()> {
        let ScanState::Rows(scan) = &mut self.state else {
            unreachable!("ColumnStatsStep comes before ColumnStatsGet");
        };
        scan.push_row(values)
    }

    /// The statistics of the column at `position` as ANALYZE stores them, or
    /// `None` if the scan got no row. The first call after the scan makes
    /// the statistics of each column.
    pub(crate) fn stored_value(&mut self, position: usize) -> Result<Option<StoredValue<'_>>> {
        self.finish_scan()?;
        let ScanState::Values(values, _) = &self.state else {
            unreachable!("the scan has its values");
        };
        Ok(values.as_ref().map(|values| StoredValue {
            table: &self.spec.table,
            column: &self.spec.columns[position].0,
            stat: &values[position],
        }))
    }

    /// The row sample of the table as ANALYZE stores it: the name of the
    /// table and the value of [RowSample::encode]. `None` if the table gets
    /// no row sample: it has no row, or the sample has more than
    /// [ROW_SAMPLE_BYTES] bytes.
    pub(crate) fn stored_row_sample(&mut self) -> Result<Option<(&str, &[u8])>> {
        self.finish_scan()?;
        let ScanState::Values(_, row_sample) = &self.state else {
            unreachable!("the scan has its values");
        };
        Ok(row_sample
            .as_deref()
            .map(|row_sample| (self.spec.table.as_str(), row_sample)))
    }

    /// Make the stored values from the rows of the scan, if the scan did
    /// not make them before.
    fn finish_scan(&mut self) -> Result<()> {
        if let ScanState::Values(..) = self.state {
            return Ok(());
        }
        let ScanState::Rows(scan) =
            std::mem::replace(&mut self.state, ScanState::Values(None, None))
        else {
            unreachable!("the scan has rows");
        };
        let Some(ScanResult {
            stats,
            table_rows,
            rows,
            wide,
        }) = scan.finish_with_rows()?
        else {
            return Ok(());
        };
        let mut values = Vec::new();
        values.try_reserve_exact(stats.len())?;
        for column in &stats {
            values.push(column.encode()?);
        }
        let row_sample = RowSample {
            columns: self.spec.columns.clone(),
            table_rows,
            rows,
            wide,
        }
        .encode()?;
        let row_sample = (row_sample.len() <= ROW_SAMPLE_BYTES).then_some(row_sample);
        self.state = ScanState::Values(Some(values), row_sample);
        Ok(())
    }
}

/// The stored statistics of one column, as the load of the statistics read
/// them. The load keeps the bytes, and the first use decodes them, because a
/// connection loads the statistics of each column of the database and uses
/// those of a few columns.
pub(crate) struct StoredColumnStats {
    bytes: Box<[u8]>,
    /// `None` inside for bytes that [ColumnStats::decode] refuses.
    decoded: OnceLock<Option<ColumnStats>>,
}

impl StoredColumnStats {
    pub(crate) fn new(bytes: &[u8]) -> Self {
        Self {
            bytes: bytes.into(),
            decoded: OnceLock::new(),
        }
    }

    /// The statistics, if they are statistics of `column` as it is at this
    /// time. `None` for a value that the reader refuses, and for a column
    /// that has a different collation or affinity than at the time of
    /// ANALYZE: the counts and the order of the values are those of the
    /// comparison of that time.
    pub(crate) fn get(&self, column: &Column) -> Option<&ColumnStats> {
        let stats = self
            .decoded
            .get_or_init(|| ColumnStats::decode(&self.bytes))
            .as_ref()?;
        let spec = ColumnSpec::of(column)?;
        (stats.collation == spec.collation && stats.affinity == spec.affinity).then_some(stats)
    }
}

impl PartialEq for StoredColumnStats {
    fn eq(&self, other: &Self) -> bool {
        self.bytes == other.bytes
    }
}

// With `Eq`, two `Arc`s of the same value compare equal with no read of the
// bytes.
impl Eq for StoredColumnStats {}

impl std::fmt::Debug for StoredColumnStats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoredColumnStats")
            .field("bytes", &self.bytes.len())
            .finish()
    }
}

/// The scan of one table by ANALYZE.
pub(crate) struct TableScan {
    columns: Vec<ColumnScan>,
    /// The number of rows that the scan got.
    rows: u64,
    /// The sample: each row is in it with the same probability.
    sample: Vec<Vec<SampleValue>>,
    /// The largest number of rows of `sample`.
    sample_capacity: usize,
    /// The bytes of the values of `sample`.
    sample_bytes: usize,
    /// The bytes that `sample` can have.
    sample_byte_limit: usize,
    reservoir: Reservoir,
    /// The number of rows that the sample skips before it takes a row.
    /// Negative when the number is not known.
    rows_to_skip: f64,
}

/// A value of a row of the sample.
#[derive(Clone, Debug)]
enum SampleValue {
    Null,
    /// A value of more than [WIDE_VALUE_BYTES] bytes.
    Wide,
    Value(Value),
}

/// The row sample of a table, as ANALYZE stores it with the option
/// `row_sample_full_scan`: rows of the table with the values as SQL reads
/// the columns. For a table with at most [ROW_SAMPLE_ROWS] rows, the sample
/// has each row. For a larger table, it has [ROW_SAMPLE_ROWS] rows, and each
/// row of the table is in it with the same probability.
///
/// The optimizer applies the conditions of the table to these rows
/// (`SampleFilter` in the optimizer), as HyPer does with its samples: it
/// "applies the predicates on that sample" (Leis et al., VLDB 2015, section
/// 3.1).
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct RowSample {
    /// The name of each column of the sample and how ANALYZE read it.
    columns: Vec<(String, ColumnSpec)>,
    /// The number of rows of the table at the time of ANALYZE.
    table_rows: u64,
    /// The rows: one value for each column of the sample.
    rows: Vec<Vec<Value>>,
    /// For each column, the positions in `rows` of the rows with a value of
    /// more than [WIDE_VALUE_BYTES] bytes, in ascending order. The sample
    /// does not keep such a value: it has NULL in `rows`.
    wide: Vec<Vec<u32>>,
}

impl RowSample {
    /// The rows: one value for each column of the sample.
    pub(crate) fn rows(&self) -> &[Vec<Value>] {
        &self.rows
    }

    /// The number of rows of the table at the time of ANALYZE.
    pub(crate) fn table_rows(&self) -> u64 {
        self.table_rows
    }

    /// Whether the sample has each row of the table.
    pub(crate) fn has_each_row(&self) -> bool {
        self.rows.len() as u64 == self.table_rows
    }

    /// The position of `column` in a row of the sample. `None` if the sample
    /// does not have the column, or if the column has a different collation
    /// or affinity than at the time of ANALYZE: the values are then not the
    /// values that a statement reads and compares.
    pub(crate) fn position_of(&self, column: &Column) -> Option<usize> {
        let spec = ColumnSpec::of(column)?;
        self.columns.iter().position(|(name, stored_spec)| {
            name.eq_ignore_ascii_case(column.name.as_str()) && *stored_spec == spec
        })
    }

    /// The positions in [Self::rows] of the rows whose value of the column
    /// at `position` the sample does not have, in ascending order.
    pub(crate) fn rows_without_value(&self, position: usize) -> &[u32] {
        &self.wide[position]
    }

    /// The value that ANALYZE stores. All numbers are varints of SQLite, and
    /// a record has the record format of SQLite:
    ///
    /// ```text
    /// c                      number of columns
    /// c times:
    ///   length of the name, name, collation, affinity
    /// number of rows of the table
    /// r                      number of rows of the sample
    /// r times:
    ///   length of the record, record with c values
    /// c times:
    ///   w                    number of rows without the value of the column
    ///   w times: position of the row
    /// ```
    fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        write_varint_to_vec(self.columns.len() as u64, &mut out);
        for (name, spec) in &self.columns {
            write_varint_to_vec(name.len() as u64, &mut out);
            out.extend_from_slice(name.as_bytes());
            write_varint_to_vec(collation_code(spec.collation), &mut out);
            write_varint_to_vec(spec.affinity.aff_mask() as u64, &mut out);
        }
        write_varint_to_vec(self.table_rows, &mut out);
        write_varint_to_vec(self.rows.len() as u64, &mut out);
        for row in &self.rows {
            let record = ImmutableRecord::from_values(row.iter(), row.len())?;
            write_varint_to_vec(record.get_payload().len() as u64, &mut out);
            out.extend_from_slice(record.get_payload());
        }
        for rows in &self.wide {
            write_varint_to_vec(rows.len() as u64, &mut out);
            for row in rows {
                write_varint_to_vec(u64::from(*row), &mut out);
            }
        }
        Ok(out)
    }

    /// The row sample of a stored value of the format [ROW_SAMPLE_FORMAT].
    /// `None` if the bytes are not such a value. The statistics are derived
    /// data, and the bytes can come from a different tool or from a damaged
    /// file, so the reader ignores such a value with no error.
    fn decode(bytes: &[u8]) -> Option<Self> {
        let mut rest = bytes;
        fn number(rest: &mut &[u8]) -> Option<u64> {
            let (value, length) = read_varint(rest).ok()?;
            *rest = rest.get(length..)?;
            Some(value)
        }
        fn take<'b>(rest: &mut &'b [u8], length: u64) -> Option<&'b [u8]> {
            let length = usize::try_from(length).ok()?;
            let bytes = rest.get(..length)?;
            *rest = &rest[length..];
            Some(bytes)
        }
        let column_count = usize::try_from(number(&mut rest)?).ok()?;
        // A column has a name of one byte or more and three numbers.
        if column_count == 0 || column_count > bytes.len() / 4 {
            return None;
        }
        let mut columns = Vec::new();
        columns.try_reserve_exact(column_count).ok()?;
        for _ in 0..column_count {
            let length = number(&mut rest)?;
            let name = std::str::from_utf8(take(&mut rest, length)?).ok()?;
            if name.is_empty() {
                return None;
            }
            let collation = collation_of_code(number(&mut rest)?)?;
            let affinity = affinity_of_character(number(&mut rest)?)?;
            columns.push((
                name.to_string(),
                ColumnSpec {
                    collation,
                    affinity,
                },
            ));
        }
        let table_rows = number(&mut rest)?;
        let row_count = usize::try_from(number(&mut rest)?).ok()?;
        if row_count == 0 || row_count > ROW_SAMPLE_ROWS || row_count as u64 > table_rows {
            return None;
        }
        let mut rows = Vec::new();
        rows.try_reserve_exact(row_count).ok()?;
        for _ in 0..row_count {
            let length = number(&mut rest)?;
            let record = ImmutableRecordRef::from_bin_record(take(&mut rest, length)?);
            let mut row = Vec::new();
            row.try_reserve_exact(column_count).ok()?;
            for value in record.iter().ok()? {
                let value = value.ok()?;
                if row.len() == column_count || is_wide(value) {
                    return None;
                }
                row.push(value.to_owned().ok()?);
            }
            if row.len() != column_count {
                return None;
            }
            rows.push(row);
        }
        let mut wide = Vec::new();
        wide.try_reserve_exact(column_count).ok()?;
        for column in 0..column_count {
            let count = usize::try_from(number(&mut rest)?).ok()?;
            if count > row_count {
                return None;
            }
            let mut positions: Vec<u32> = Vec::new();
            positions.try_reserve_exact(count).ok()?;
            for _ in 0..count {
                let position = u32::try_from(number(&mut rest)?).ok()?;
                let is_ascending = positions.last().is_none_or(|last| *last < position);
                let row = rows.get(position as usize)?;
                if !is_ascending || !matches!(row[column], Value::Null) {
                    return None;
                }
                positions.push(position);
            }
            wide.push(positions);
        }
        rest.is_empty().then_some(Self {
            columns,
            table_rows,
            rows,
            wide,
        })
    }
}

/// The stored row sample of a table, as the load of the statistics read it.
/// The load keeps the bytes, and the first use decodes them.
pub(crate) struct StoredRowSample {
    bytes: Box<[u8]>,
    /// `None` inside for bytes that [RowSample::decode] refuses.
    decoded: OnceLock<Option<RowSample>>,
}

impl StoredRowSample {
    pub(crate) fn new(bytes: &[u8]) -> Self {
        Self {
            bytes: bytes.into(),
            decoded: OnceLock::new(),
        }
    }

    /// The row sample, or `None` for a value that the reader refuses.
    pub(crate) fn get(&self) -> Option<&RowSample> {
        self.decoded
            .get_or_init(|| RowSample::decode(&self.bytes))
            .as_ref()
    }
}

impl PartialEq for StoredRowSample {
    fn eq(&self, other: &Self) -> bool {
        self.bytes == other.bytes
    }
}

impl Eq for StoredRowSample {}

impl std::fmt::Debug for StoredRowSample {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoredRowSample")
            .field("bytes", &self.bytes.len())
            .finish()
    }
}

impl TableScan {
    pub(crate) fn new(columns: &[ColumnSpec]) -> Self {
        Self::with_sample(columns, SAMPLE_ROWS, SAMPLE_BYTES)
    }

    fn with_sample(
        columns: &[ColumnSpec],
        sample_capacity: usize,
        sample_byte_limit: usize,
    ) -> Self {
        Self {
            columns: columns
                .iter()
                .map(|column| ColumnScan::new(*column))
                .collect(),
            rows: 0,
            sample: Vec::new(),
            sample_capacity,
            sample_bytes: 0,
            sample_byte_limit,
            reservoir: Reservoir::new(SAMPLE_SEED, sample_capacity),
            rows_to_skip: -1.0,
        }
    }

    /// Give the scan the next row of the table: one value for each column,
    /// as SQL reads the column.
    fn push_row<V: AsValueRef>(&mut self, values: &[V]) -> Result<()> {
        crate::turso_assert_eq!(values.len(), self.columns.len());
        for (column, value) in self.columns.iter_mut().zip(values) {
            column.push(value.as_value_ref())?;
        }
        // The loop of acquire_sample_rows() of PostgreSQL (analyze.c): "The
        // first targrows sample rows are simply copied into the reservoir.
        // Then we start replacing tuples in the sample until we reach the end
        // of the relation."
        if self.sample.len() < self.sample_capacity {
            let row = self.sample_row(values)?;
            self.sample.push(row);
        } else {
            if self.rows_to_skip < 0.0 {
                self.rows_to_skip = self
                    .reservoir
                    .rows_to_skip(self.rows as f64, self.sample_capacity);
            }
            if self.rows_to_skip <= 0.0 {
                // "Found a suitable tuple, so save it, replacing one old
                // tuple at random".
                let position =
                    (self.sample_capacity as f64 * self.reservoir.random.fraction()) as usize;
                let row = self.sample_row(values)?;
                self.sample_bytes -= bytes_of_row(&self.sample[position]);
                self.sample[position] = row;
            }
            self.rows_to_skip -= 1.0;
        }
        self.rows += 1;
        if self.sample_bytes > self.sample_byte_limit {
            self.make_sample_smaller();
        }
        Ok(())
    }

    fn sample_row<V: AsValueRef>(&mut self, values: &[V]) -> Result<Vec<SampleValue>> {
        let mut row = Vec::new();
        row.try_reserve_exact(values.len())?;
        for value in values {
            row.push(match value.as_value_ref() {
                ValueRef::Null => SampleValue::Null,
                value if is_wide(value) => SampleValue::Wide,
                value => SampleValue::Value(value.to_owned()?),
            });
        }
        self.sample_bytes += bytes_of_row(&row);
        Ok(row)
    }

    /// Keep one half of the rows of the sample, so that the sample has less
    /// memory. Each row of the sample stays with the same probability, so the
    /// rows that stay are a uniform sample of the rows of the scan, and the
    /// reservoir continues with the smaller number of rows. PostgreSQL has no
    /// such rule: its sample has no memory limit.
    fn make_sample_smaller(&mut self) {
        let keep = (self.sample.len() / 2).max(1);
        // The first `keep` rows of a random order of the rows.
        for position in 0..keep {
            let other = position
                + (self.reservoir.random.fraction() * (self.sample.len() - position) as f64)
                    as usize;
            self.sample.swap(position, other);
        }
        self.sample.truncate(keep);
        self.sample_capacity = keep;
        self.sample_bytes = self.sample.iter().map(|row| bytes_of_row(row)).sum();
        self.reservoir.set_sample_rows(keep);
        self.rows_to_skip = -1.0;
    }

    /// The statistics of each column, in the order of the columns. `None` if
    /// the scan got no row.
    #[cfg(test)]
    pub(crate) fn finish(self) -> Result<Option<Vec<ColumnStats>>> {
        Ok(self.finish_with_rows()?.map(|result| result.stats))
    }

    /// The result of the scan, or `None` if the scan got no row.
    fn finish_with_rows(self) -> Result<Option<ScanResult>> {
        if self.rows == 0 {
            return Ok(None);
        }
        let mut stats = Vec::new();
        stats.try_reserve_exact(self.columns.len())?;
        for (position, column) in self.columns.into_iter().enumerate() {
            let sample = self.sample.iter().map(|row| &row[position]);
            stats.push(column.finish(self.rows, sample)?);
        }
        // The sample of the statistics has each row of the table, or each row
        // of the table is in it with the same probability. The rows of the
        // row sample are the first rows of a random order of that sample, so
        // they have the same property. A table with no more rows than a row
        // sample holds keeps the order of the scan.
        let mut sample = self.sample;
        let has_each_row = sample.len() as u64 == self.rows;
        if !(has_each_row && sample.len() <= ROW_SAMPLE_ROWS) {
            let keep = sample.len().min(ROW_SAMPLE_ROWS);
            let mut random = self.reservoir.random;
            let last = sample.len() - 1;
            for position in 0..keep {
                let other = position + (random.fraction() * (last + 1 - position) as f64) as usize;
                sample.swap(position, other.min(last));
            }
            sample.truncate(keep);
        }
        let mut wide: Vec<Vec<u32>> = Vec::new();
        wide.try_reserve_exact(stats.len())?;
        wide.resize(stats.len(), Vec::new());
        let mut rows = Vec::new();
        rows.try_reserve_exact(sample.len())?;
        for (position, row) in sample.into_iter().enumerate() {
            let mut values = Vec::new();
            values.try_reserve_exact(row.len())?;
            for (column, value) in row.into_iter().enumerate() {
                values.push(match value {
                    SampleValue::Value(value) => value,
                    SampleValue::Null => Value::Null,
                    SampleValue::Wide => {
                        wide[column].push(position as u32);
                        Value::Null
                    }
                });
            }
            rows.push(values);
        }
        Ok(Some(ScanResult {
            stats,
            table_rows: self.rows,
            rows,
            wide,
        }))
    }
}

/// What a [TableScan] gives for a table with one row or more.
struct ScanResult {
    /// The statistics of each column, in the order of the columns.
    stats: Vec<ColumnStats>,
    /// The number of rows of the table.
    table_rows: u64,
    /// The rows of the row sample ([RowSample::rows]).
    rows: Vec<Vec<Value>>,
    /// The rows of the row sample without the value of a column, for each
    /// column ([RowSample::rows_without_value]).
    wide: Vec<Vec<u32>>,
}

fn is_wide(value: ValueRef) -> bool {
    match value {
        ValueRef::Text(text) => text.as_str().len() > WIDE_VALUE_BYTES,
        ValueRef::Blob(blob) => blob.len() > WIDE_VALUE_BYTES,
        ValueRef::Null | ValueRef::Numeric(_) => false,
    }
}

fn bytes_of_row(row: &[SampleValue]) -> usize {
    row.iter()
        .map(|value| {
            std::mem::size_of::<SampleValue>()
                + match value {
                    SampleValue::Value(Value::Text(text)) => text.as_str().len(),
                    SampleValue::Value(Value::Blob(blob)) => blob.len(),
                    _ => 0,
                }
        })
        .sum()
}

/// What the scan keeps for one column.
struct ColumnScan {
    spec: ColumnSpec,
    order: CollationSeq,
    nulls: u64,
    wide: u64,
    /// The count of each value, in the order in which the scan found the
    /// values. `None` after the column had more than [EXACT_DISTINCT_VALUES]
    /// different values.
    exact: Option<ExactCounts>,
    sketch: HyperLogLog,
    min_max: Option<(Value, Value)>,
}

#[derive(Default)]
struct ExactCounts {
    values: Vec<(Value, u64)>,
    /// The positions in `values` of the values with a hash.
    positions: HashMap<u64, smallvec::SmallVec<[u32; 1]>>,
}

impl ColumnScan {
    fn new(spec: ColumnSpec) -> Self {
        Self {
            spec,
            order: CollationSeq::Text(spec.collation),
            nulls: 0,
            wide: 0,
            exact: Some(ExactCounts::default()),
            sketch: HyperLogLog::new(),
            min_max: None,
        }
    }

    fn push(&mut self, value: ValueRef) -> Result<()> {
        if matches!(value, ValueRef::Null) {
            self.nulls += 1;
            return Ok(());
        }
        if is_wide(value) {
            self.wide += 1;
            return Ok(());
        }
        // Values that the comparison calls equal have the same hash
        // (CollationSeq::hash_value). The sketch needs "a uniform
        // distribution of bits in hash values" (addHyperLogLog() of
        // PostgreSQL), so the hasher is the one that mixes each bit of its
        // result. With the faster hasher of the hash join, the integers
        // 0 to 999 set 1,000 different registers, and the estimate was 1,146.
        let mut hasher = RapidHasher::new(SKETCH_HASH_SEED);
        self.order.hash_value(value, &mut hasher);
        let hash = hasher.finish();
        self.sketch.add(hash);

        match &mut self.min_max {
            None => self.min_max = Some((value.to_owned()?, value.to_owned()?)),
            Some((min, max)) => {
                if self.order.compare(value, min.as_value_ref()).is_lt() {
                    *min = value.to_owned()?;
                } else if self.order.compare(value, max.as_value_ref()).is_gt() {
                    *max = value.to_owned()?;
                }
            }
        }

        let Some(exact) = &mut self.exact else {
            return Ok(());
        };
        let positions = exact.positions.entry(hash).or_default();
        let known = positions.iter().find(|position| {
            self.order
                .compare(value, exact.values[**position as usize].0.as_value_ref())
                .is_eq()
        });
        match known {
            Some(position) => exact.values[*position as usize].1 += 1,
            None if exact.values.len() == EXACT_DISTINCT_VALUES => self.exact = None,
            None => {
                positions.push(exact.values.len() as u32);
                exact.values.push((value.to_owned()?, 1));
            }
        }
        Ok(())
    }

    /// The statistics of the column after a scan of `rows` rows. `sample` has
    /// the value of the column in each row of the sample.
    fn finish<'a>(
        self,
        rows: u64,
        sample: impl Iterator<Item = &'a SampleValue>,
    ) -> Result<ColumnStats> {
        let order = self.order;
        let compare = |a: &Value, b: &Value| order.compare(a.as_value_ref(), b.as_value_ref());
        let not_null = rows - self.nulls;
        let null_part = self.nulls as f64 / rows as f64;

        // The values with their counts, in ascending order, and the numbers
        // of compute_scalar_stats() for them.
        let (groups, input) = match self.exact {
            // The scan has the count of each value: these are the numbers of
            // a sample that has each row.
            Some(exact) => {
                let mut groups = exact.values;
                groups.sort_by(|a, b| compare(&a.0, &b.0));
                let input = SampleNumbers {
                    sample_rows: rows,
                    wide: self.wide,
                    base: not_null,
                    total_rows: rows as f64,
                    null_part,
                    distinct: groups.len() as u64 + self.wide,
                    exact_distinct: true,
                };
                (groups, input)
            }
            None => {
                let mut values = Vec::new();
                let (mut sample_rows, mut sample_wide, mut sample_nulls) = (0u64, 0u64, 0u64);
                for value in sample {
                    sample_rows += 1;
                    match value {
                        SampleValue::Null => sample_nulls += 1,
                        SampleValue::Wide => sample_wide += 1,
                        SampleValue::Value(value) => values.push(value),
                    }
                }
                values.sort_by(|a, b| compare(a, b));
                let mut groups: Vec<(Value, u64)> = Vec::new();
                for value in values {
                    match groups.last_mut() {
                        Some((last, count)) if compare(last, value).is_eq() => *count += 1,
                        _ => groups.push((value.clone(), 1)),
                    }
                }
                // A sample that has each row of the table has each value.
                // If not, the number comes from the sketch. The sketch has
                // an error, and the column has more values than the scan
                // counted exactly, and at least the values of the sample.
                let exact_distinct = sample_rows == rows;
                let kept_distinct = if exact_distinct {
                    groups.len() as u64
                } else {
                    let estimate = self.sketch.estimate().round() as u64;
                    let least = (EXACT_DISTINCT_VALUES as u64 + 1).max(groups.len() as u64);
                    let most = not_null - self.wide;
                    estimate.clamp(least.min(most), most)
                };
                let input = SampleNumbers {
                    sample_rows,
                    wide: sample_wide,
                    base: sample_rows - sample_nulls,
                    total_rows: rows as f64,
                    null_part,
                    distinct: kept_distinct + self.wide,
                    exact_distinct,
                };
                (groups, input)
            }
        };

        let (most_common, histogram) = most_common_values_and_histogram(&groups, &input);
        Ok(ColumnStats {
            full_scan: true,
            exact_distinct: input.exact_distinct,
            rows,
            nulls: self.nulls,
            wide: self.wide,
            distinct: input.distinct,
            collation: self.spec.collation,
            affinity: self.spec.affinity,
            most_common: most_common
                .into_iter()
                .map(|group| groups[group].clone())
                .collect(),
            most_common_base: input.base,
            histogram: histogram
                .into_iter()
                .map(|group| groups[group].0.clone())
                .collect(),
            min_max: self.min_max,
        })
    }
}

/// The numbers that compute_scalar_stats() of PostgreSQL has for the sample
/// of a column.
struct SampleNumbers {
    /// `samplerows`: the rows of the sample, also the rows with NULL and with
    /// a wide value.
    sample_rows: u64,
    /// `toowide_cnt`: the wide values of the sample.
    wide: u64,
    /// The values of the sample that are not NULL.
    base: u64,
    /// `totalrows`: the rows of the table.
    total_rows: f64,
    /// `stanullfrac`: the part of the rows of the table with NULL.
    null_part: f64,
    /// `stadistinct`, as a count: the different values of the table.
    distinct: u64,
    exact_distinct: bool,
}

/// The most common values and the bounds of the histogram of a column, as
/// positions in `groups`. `groups` has the different values of the sample in
/// ascending order, each with the number of its rows in the sample.
///
/// A port of the part of compute_scalar_stats() of PostgreSQL (analyze.c)
/// after its sort. That function reads an array with one entry for each row
/// of the sample. Here a group stands for the entries of one value.
fn most_common_values_and_histogram(
    groups: &[(Value, u64)],
    input: &SampleNumbers,
) -> (Vec<usize>, Vec<usize>) {
    // "Now scan the values in order, find the most common ones". `track` has
    // at most `num_mcv` values that are in the sample two times or more, the
    // largest count first. Between two values with the same count, the
    // smaller value is first, because a later value moves up only past a
    // lower count.
    let mut track: Vec<usize> = Vec::new();
    for (group, (_, count)) in groups.iter().enumerate() {
        if *count < 2 {
            continue;
        }
        let is_full = track.len() == MOST_COMMON_VALUES;
        if is_full && *count <= groups[track[track.len() - 1]].1 {
            continue;
        }
        if is_full {
            track.pop();
        }
        let position = track.partition_point(|other| groups[*other].1 >= *count);
        track.insert(position, group);
    }

    // "Decide how many values are worth storing as most-common values."
    // PostgreSQL keeps each value of `track` when the list has each value of
    // the sample and it estimates that the table has no other values. This
    // function has the true number of different values for that test. If the
    // list is not complete, analyze_mcv_list() decides.
    let has_each_value = input.exact_distinct && input.wide == 0 && track.len() == groups.len();
    let most_common_count = if has_each_value || track.is_empty() {
        track.len()
    } else {
        let counts: Vec<u64> = track.iter().map(|group| groups[*group].1).collect();
        analyze_mcv_list(&counts, input)
    };
    track.truncate(most_common_count);

    // "Generate a histogram slot entry if there are at least two distinct
    // values not accounted for in the MCV list."
    let mut histogram = Vec::new();
    let mut bound_count = groups.len() - most_common_count;
    if bound_count > HISTOGRAM_BUCKETS {
        bound_count = HISTOGRAM_BUCKETS + 1;
    }
    if bound_count >= 2 {
        // "Collapse out the MCV items from the values[] array." `rest` has
        // the other groups, each with the position after its last entry in
        // the array of PostgreSQL.
        let mut in_list = vec![false; groups.len()];
        for group in &track {
            in_list[*group] = true;
        }
        let mut rest: Vec<(usize, u64)> = Vec::new();
        let mut entries: u64 = 0;
        for (group, (_, count)) in groups.iter().enumerate() {
            if !in_list[group] {
                entries += count;
                rest.push((group, entries));
            }
        }
        // "The object of this loop is to copy the first and last values[]
        // entries along with evenly-spaced values in between. So the i'th
        // value is values[(i * (nvals - 1)) / (num_hist - 1)]."
        let steps = bound_count as u64 - 1;
        let delta = (entries - 1) / steps;
        let delta_fraction = (entries - 1) % steps;
        let (mut position, mut position_fraction) = (0u64, 0u64);
        let mut next = 0;
        for _ in 0..bound_count {
            while rest[next].1 <= position {
                next += 1;
            }
            histogram.push(rest[next].0);
            position += delta;
            position_fraction += delta_fraction;
            if position_fraction >= steps {
                position += 1;
                position_fraction -= steps;
            }
        }
    }
    (track, histogram)
}

/// The number of values at the start of `counts` that are in the list of the
/// most common values. `counts` has the counts of the most common values of
/// the sample, the largest first.
///
/// A port of analyze_mcv_list() of PostgreSQL (analyze.c): a value is in the
/// list if it is significantly more common than the values that are not in
/// the list.
fn analyze_mcv_list(counts: &[u64], input: &SampleNumbers) -> usize {
    let sample_rows = input.sample_rows as f64;
    let total_rows = input.total_rows;
    let mut most_common_count = counts.len();
    // "If the entire table was sampled, keep the whole list. This also
    // protects us against division by zero in the code below."
    if sample_rows == total_rows || total_rows <= 1.0 {
        return most_common_count;
    }
    let distinct_of_table = input.distinct as f64;
    // "sumcount tracks the total count of all but the last (least common)
    // value in the MCV list".
    let mut sum_of_counts: f64 = counts[..most_common_count - 1]
        .iter()
        .map(|count| *count as f64)
        .sum();
    while most_common_count > 0 {
        // "Estimated selectivity the least common value would have if it
        // wasn't in the MCV list (c.f. eqsel())."
        let mut selectivity = (1.0 - sum_of_counts / sample_rows - input.null_part).clamp(0.0, 1.0);
        let other_distinct = distinct_of_table - (most_common_count - 1) as f64;
        if other_distinct > 1.0 {
            selectivity /= other_distinct;
        }
        // "We use the lower end of a textbook continuity-corrected Wald-type
        // confidence interval ... Since we are sampling without replacement,
        // this is a hypergeometric distribution."
        let last = counts[most_common_count - 1] as f64;
        let population = total_rows;
        let in_population = population * last / sample_rows;
        let variance =
            sample_rows * in_population * (population - in_population) * (population - sample_rows)
                / (population * population * (population - 1.0));
        if last > selectivity * sample_rows + 2.0 * variance.sqrt() + 0.5 {
            // "The value is significantly more common than the non-MCV
            // selectivity would suggest. Keep it, and all the other more
            // common values in the list."
            break;
        }
        // "Discard this value and consider the next least common value".
        most_common_count -= 1;
        if most_common_count == 0 {
            break;
        }
        sum_of_counts -= counts[most_common_count - 1] as f64;
    }
    most_common_count
}

/// The numbers of rows that a reservoir sample skips. A port of
/// reservoir_init_selection_state() and reservoir_get_next_S() of PostgreSQL
/// (`src/backend/utils/misc/sampling.c`), which "embody Algorithm Z from
/// 'Random sampling with a reservoir' by Jeffrey S. Vitter, in ACM Trans.
/// Math. Softw. 11, 1 (Mar. 1985), Pages 37-57".
struct Reservoir {
    random: RandomNumbers,
    /// `W` of PostgreSQL: "a random state variable".
    w: f64,
}

impl Reservoir {
    fn new(seed: u64, sample_rows: usize) -> Self {
        let mut reservoir = Self {
            random: RandomNumbers::new(seed),
            w: 0.0,
        };
        reservoir.set_sample_rows(sample_rows);
        reservoir
    }

    /// "Initial value of W (for use when Algorithm Z is first applied)".
    fn set_sample_rows(&mut self, sample_rows: usize) {
        self.w = (-self.random.fraction().ln() / sample_rows as f64).exp();
    }

    /// "Given that we've already read t records (t >= n), reservoir_get_next_S
    /// determines the number of records to skip before the next record is
    /// processed." `t` is `rows` and `n` is `sample_rows`.
    fn rows_to_skip(&mut self, rows: f64, sample_rows: usize) -> f64 {
        let n = sample_rows as f64;
        let mut t = rows;
        let mut skip;
        // "The magic constant here is T from Vitter's paper".
        if t <= 22.0 * n {
            // "Process records using Algorithm X until t is large enough".
            let v = self.random.fraction();
            skip = 0.0;
            t += 1.0;
            let mut quotient = (t - n) / t;
            // "Find min S satisfying (4.1)".
            while quotient > v {
                skip += 1.0;
                t += 1.0;
                quotient *= (t - n) / t;
            }
        } else {
            // "Now apply Algorithm Z".
            let mut w = self.w;
            let term = t - n + 1.0;
            loop {
                // "Generate U and X".
                let u = self.random.fraction();
                let x = t * (w - 1.0);
                // "S is tentatively set to floor(X)".
                skip = x.floor();
                // "Test if U <= h(S)/cg(X) in the manner of (6.3)".
                let tmp = (t + 1.0) / term;
                let lhs = ((((u * tmp * tmp) * (term + skip)) / (t + x)).ln() / n).exp();
                let rhs = (((t + x) / (term + skip)) * term) / t;
                if lhs <= rhs {
                    w = rhs / lhs;
                    break;
                }
                // "Test if U <= f(S)/cg(X)".
                let mut y = (((u * (t + 1.0)) / term) * (t + skip + 1.0)) / (t + x);
                let (mut denominator, numerator_limit) = if n < skip {
                    (t, term + skip)
                } else {
                    (t - n + skip, t + 1.0)
                };
                let mut numerator = t + skip;
                while numerator >= numerator_limit {
                    y *= numerator / denominator;
                    denominator -= 1.0;
                    numerator -= 1.0;
                }
                // "Generate W in advance".
                w = (-self.random.fraction().ln() / n).exp();
                if (y.ln() / n).exp() <= (t + x) / t {
                    break;
                }
            }
            self.w = w;
        }
        skip
    }
}

/// Random numbers with a seed: the generator xoroshiro128** of Blackman and
/// Vigna, as `src/common/pg_prng.c` of PostgreSQL has it. The sampler of
/// PostgreSQL uses that generator.
///
/// The statistics of the same rows must be the same in each version of
/// Turso. A generator of the `rand` crate does not give this: a later
/// version of that crate can replace its algorithm. The PostgreSQL frontend
/// has a complete port of `pg_prng.c` for its SQL functions. Its crate
/// depends on this crate, so this module has the part that the sample needs.
struct RandomNumbers {
    s0: u64,
    s1: u64,
}

impl RandomNumbers {
    /// pg_prng_seed().
    fn new(seed: u64) -> Self {
        let mut state = seed;
        let mut splitmix64 = || {
            state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut value = state;
            value = (value ^ (value >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            value = (value ^ (value >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            value ^ (value >> 31)
        };
        let s0 = splitmix64();
        let s1 = splitmix64();
        if s0 == 0 && s1 == 0 {
            // "If the seeding mechanism chanced to produce all-zeroes, insert
            // something nonzero."
            return Self {
                s0: 0x5851_F42D_4C95_7F2D,
                s1: 0x1405_7B7E_F767_814F,
            };
        }
        Self { s0, s1 }
    }

    /// xoroshiro128ss().
    fn next(&mut self) -> u64 {
        let s0 = self.s0;
        let sx = self.s1 ^ s0;
        let value = s0.wrapping_mul(5).rotate_left(7).wrapping_mul(9);
        self.s0 = s0.rotate_left(24) ^ sx ^ (sx << 16);
        self.s1 = sx.rotate_left(37);
        value
    }

    /// A number above 0 and below 1: sampler_random_fract() of sampling.c,
    /// which takes pg_prng_double() and refuses 0.
    fn fraction(&mut self) -> f64 {
        loop {
            // pg_prng_double(): "assume there's 52 mantissa bits in a double".
            let value = (self.next() >> (64 - 52)) as f64 * (-52f64).exp2();
            if value != 0.0 {
                return value;
            }
        }
    }
}

/// A HyperLogLog sketch: an estimate of the number of different values of a
/// column from the hash of each value.
///
/// A port of `src/backend/lib/hyperloglog.c` of PostgreSQL, with one
/// difference: the hash has 64 bits, and PostgreSQL has a hash of 32 bits.
/// "Every Row Counts" (Freitag and Neumann, CIDR 2019, section 2.1) has the
/// sketch with a hash of 64 bits: the first bits of the hash select a
/// register, and the register keeps the largest number of leading zeros of
/// the other bits.
struct HyperLogLog {
    registers: Box<[u8]>,
}

impl HyperLogLog {
    const REGISTERS: usize = 1 << SKETCH_BITS;

    fn new() -> Self {
        Self {
            registers: vec![0; Self::REGISTERS].into_boxed_slice(),
        }
    }

    /// addHyperLogLog(): "Use the first 'k' (registerWidth) bits as a zero
    /// based index", and "Compute the rank of the remaining" bits.
    fn add(&mut self, hash: u64) {
        let register = (hash >> (u64::BITS - SKETCH_BITS)) as usize;
        // rho(): the position of the first bit that is set in the other
        // bits, and one more than their number if no bit is set.
        let other_bits = u64::BITS - SKETCH_BITS;
        let rank = ((hash << SKETCH_BITS).leading_zeros() + 1).min(other_bits + 1) as u8;
        self.registers[register] = self.registers[register].max(rank);
    }

    /// estimateHyperLogLog().
    fn estimate(&self) -> f64 {
        let registers = Self::REGISTERS as f64;
        // initHyperLogLog(): "alpha" corrects "a systematic multiplicative
        // bias". This is its value for more than 64 registers.
        let alpha = 0.7213 / (1.0 + 1.079 / registers);
        let sum: f64 = self
            .registers
            .iter()
            .map(|rank| (-f64::from(*rank)).exp2())
            .sum();
        // "result set to 'raw' HyperLogLog estimate (E in the HyperLogLog
        // paper)".
        let mut result = alpha * registers * registers / sum;
        if result <= 2.5 * registers {
            // "Small range correction".
            let zero_registers: usize = self
                .registers
                .iter()
                .map(|rank| usize::from(*rank == 0))
                .sum();
            if zero_registers != 0 {
                result = registers * (registers / zero_registers as f64).ln();
            }
        }
        // PostgreSQL has a "Large range correction" for an estimate above
        // 2^32 / 30, because its hash has 32 bits. For a hash of 64 bits, the
        // same formula has an effect only above 2^64 / 30 values, which no
        // table has.
        result
    }
}

fn collation_code(collation: TextCollation) -> u64 {
    match collation {
        TextCollation::Binary => 0,
        TextCollation::NoCase => 1,
        TextCollation::Rtrim => 2,
        TextCollation::Locale(_) | TextCollation::Custom(_) => {
            unreachable!("ANALYZE collects no statistics for a column with this collation")
        }
    }
}

fn collation_of_code(code: u64) -> Option<TextCollation> {
    match code {
        0 => Some(TextCollation::Binary),
        1 => Some(TextCollation::NoCase),
        2 => Some(TextCollation::Rtrim),
        _ => None,
    }
}

fn affinity_of_character(character: u64) -> Option<Affinity> {
    [
        Affinity::Blob,
        Affinity::Text,
        Affinity::Numeric,
        Affinity::Integer,
        Affinity::Real,
        Affinity::None,
    ]
    .into_iter()
    .find(|affinity| affinity.aff_mask() as u64 == character)
}

pub(crate) mod selectivity;

#[cfg(test)]
mod tests;
