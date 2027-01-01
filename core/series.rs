use crate::numeric::{str_to_i64, Numeric};
use crate::sync::Arc;

use turso_ext::{
    Connection, ConstraintInfo, ConstraintOp, ConstraintUsage, ExtensionApi, IndexInfo,
    OrderByInfo, ResultCode, VTabCursor, VTabKind, VTabModule, VTabModuleDerive, VTable, Value,
    ValueType,
};

pub(crate) fn register_extension(ext_api: &mut ExtensionApi) {
    // FIXME: Add macro magic to register functions automatically.
    unsafe {
        GenerateSeriesVTabModule::register_GenerateSeriesVTabModule(ext_api);
    }
}

macro_rules! extract_arg_integer {
    ($args:expr, $idx:expr) => {
        $args.get($idx).and_then(|v| v.to_integer())
    };
}

// Bits of `idx_num` for the constraints on the value column. They are the bits that
// SQLite's series.c uses.
const VALUE_EQ: i32 = 0x0080;
const VALUE_GE: i32 = 0x0100;
const VALUE_GT: i32 = 0x0200;
const VALUE_LE: i32 = 0x1000;
const VALUE_LT: i32 = 0x2000;
const VALUE_BOUND_MASK: i32 = VALUE_GE | VALUE_GT | VALUE_LE | VALUE_LT;

/// A virtual table that generates a sequence of integers
#[derive(Debug, VTabModuleDerive, Default)]
struct GenerateSeriesVTabModule;

impl VTabModule for GenerateSeriesVTabModule {
    type Table = GenerateSeriesTable;
    const NAME: &'static str = "generate_series";
    const VTAB_KIND: VTabKind = VTabKind::TableValuedFunction;

    fn create(_args: &[Value]) -> Result<(String, Self::Table), ResultCode> {
        let schema = "CREATE TABLE generate_series (
            value INTEGER,
            start INTEGER HIDDEN,
            stop INTEGER HIDDEN,
            step INTEGER HIDDEN
        )"
        .into();
        Ok((schema, GenerateSeriesTable {}))
    }
}

struct GenerateSeriesTable {}

impl VTable for GenerateSeriesTable {
    type Cursor = GenerateSeriesCursor;
    type Error = ResultCode;

    fn open(&self, _conn: Option<Arc<Connection>>) -> Result<Self::Cursor, Self::Error> {
        Ok(GenerateSeriesCursor {
            start: 0,
            stop: 0,
            start_arg: 0,
            stop_arg: 0,
            step: 0,
            current: 0,
        })
    }

    fn best_index(
        constraints: &[ConstraintInfo],
        _order_by: &[OrderByInfo],
    ) -> Result<IndexInfo, ResultCode> {
        const VALUE_COLUMN_INDEX: u32 = 0;
        const START_COLUMN_INDEX: u32 = 1;
        const STEP_COLUMN_INDEX: u32 = 3;

        // The bits of `idx_num` tell the filter method which arguments it gets, in this order.
        // They are the bits that SQLite's series.c uses.
        let mut idx_num = 0;
        // The constraint position of each argument: start, stop, step, then the lower
        // and the upper bound of the value column.
        let mut positions = [None; 5];
        let mut start_exists = false;
        let mut usable = true;

        for (i, c) in constraints.iter().enumerate() {
            if c.column_index == START_COLUMN_INDEX && c.op == ConstraintOp::Eq {
                start_exists = true;
            }
            if c.column_index >= START_COLUMN_INDEX && c.column_index <= STEP_COLUMN_INDEX {
                if !c.usable {
                    usable = false;
                } else if c.op == ConstraintOp::Eq {
                    let bit = 1 << (c.column_index - 1);
                    idx_num |= bit;
                    positions[c.column_index as usize - 1] = Some(i);
                }
            } else if c.column_index == VALUE_COLUMN_INDEX && c.usable {
                // Like SQLite, use one lower and one upper bound, and prefer `=`.
                if idx_num & VALUE_EQ != 0 {
                    continue;
                }
                match c.op {
                    ConstraintOp::Eq => {
                        idx_num = (idx_num & !VALUE_BOUND_MASK) | VALUE_EQ;
                        positions[3] = Some(i);
                        positions[4] = None;
                    }
                    ConstraintOp::Ge | ConstraintOp::Gt => {
                        let bit = if c.op == ConstraintOp::Ge {
                            VALUE_GE
                        } else {
                            VALUE_GT
                        };
                        idx_num = (idx_num & !(VALUE_GE | VALUE_GT)) | bit;
                        positions[3] = Some(i);
                    }
                    ConstraintOp::Le | ConstraintOp::Lt => {
                        let bit = if c.op == ConstraintOp::Le {
                            VALUE_LE
                        } else {
                            VALUE_LT
                        };
                        idx_num = (idx_num & !(VALUE_LE | VALUE_LT)) | bit;
                        positions[4] = Some(i);
                    }
                    _ => {}
                }
            }
        }

        // Like SQLite's seriesBestIndex, a `=`, `>=`, or `>` constraint on the value
        // column counts as the start argument.
        if !start_exists && idx_num & (VALUE_EQ | VALUE_GE | VALUE_GT) == 0 {
            return Err(ResultCode::InvalidArgs);
        }
        if !usable {
            return Err(ResultCode::ConstraintViolation);
        }

        let mut constraint_usages = vec![
            ConstraintUsage {
                argv_index: None,
                omit: false,
            };
            constraints.len()
        ];
        for (argv_index, &pos) in (1..).zip(positions.iter().flatten()) {
            // Like series.c, the scan returns only the values inside the bounds of the
            // value column, so the WHERE clause does not test them again. This also
            // gives SQLite's rows for a bound that is text or a blob, such as
            // `value >= '12abc'`, which SQLite reads as the integer 12.
            constraint_usages[pos] = ConstraintUsage {
                argv_index: Some(argv_index),
                omit: true,
            };
        }

        Ok(IndexInfo {
            idx_num,
            idx_str: Some(idx_num.to_string()),
            constraint_usages,
            ..Default::default()
        })
    }
}

/// The cursor for iterating over the generated sequence
#[derive(Debug)]
struct GenerateSeriesCursor {
    /// The first value of the scan.
    start: i64,
    /// The last value that the scan can return.
    stop: i64,
    /// The start argument. The scan can begin later than it, because of the bounds on
    /// the value column.
    start_arg: i64,
    /// The stop argument. The scan can end earlier than it, because of the bounds on
    /// the value column.
    stop_arg: i64,
    step: i64,
    current: i64,
}

impl GenerateSeriesCursor {
    /// Returns true if this is an ascending series (positive step) but start > stop
    fn is_invalid_ascending_series(&self) -> bool {
        self.step > 0 && self.start > self.stop
    }

    /// Returns true if this is a descending series (negative step) but start < stop
    fn is_invalid_descending_series(&self) -> bool {
        self.step < 0 && self.start < self.stop
    }

    /// Returns true if this is an invalid range that should produce an empty series
    fn is_invalid_range(&self) -> bool {
        self.is_invalid_ascending_series() || self.is_invalid_descending_series()
    }

    /// Returns true if we would exceed the stop value in the current direction
    fn would_exceed(&self) -> bool {
        (self.step > 0 && self.current.saturating_add(self.step) > self.stop)
            || (self.step < 0 && self.current.saturating_add(self.step) < self.stop)
    }
}

impl VTabCursor for GenerateSeriesCursor {
    type Error = ResultCode;

    fn filter(&mut self, args: &[Value], idx_info: Option<(&str, i32)>) -> ResultCode {
        // SQLite returns no rows when any selected constraint has a NULL value.
        if args.iter().any(|arg| arg.value_type() == ValueType::Null) {
            return ResultCode::EOF;
        }
        let mut start: Option<i64> = None;
        let mut stop: Option<i64> = None;
        let mut step = 1;
        let mut value_bounds = Some((i64::MIN, i64::MAX));
        // SQLite default for stop when it is omitted
        const DEFAULT_STOP_OMITTED: Option<i64> = Some(u32::MAX as i64);

        if let Some((_, idx_num)) = idx_info {
            let mut arg_idx = 0;
            // For the semantics of `idx_num`, see the comment in the `best_index` method.
            if idx_num & 1 != 0 {
                start = extract_arg_integer!(args, arg_idx);
                arg_idx += 1;
            } else if idx_num & (VALUE_EQ | VALUE_GE | VALUE_GT) != 0 {
                // Like SQLite, start defaults to i64::MIN when there is no start and no
                // step argument, and to 0 when step is given.
                start = Some(if idx_num & 4 == 0 { i64::MIN } else { 0 });
            }
            if idx_num & 2 != 0 {
                stop = extract_arg_integer!(args, arg_idx);
                arg_idx += 1;
            } else {
                stop = DEFAULT_STOP_OMITTED;
            }
            if idx_num & 4 != 0 {
                step = args
                    .get(arg_idx)
                    .map(|v| v.to_integer().unwrap_or(1))
                    .unwrap_or(1);
                arg_idx += 1;
            }
            // Like SQLite, an upper bound on the value column replaces the default stop
            // when there is no stop and no step argument.
            if idx_num & 6 == 0 && idx_num & (VALUE_EQ | VALUE_LE | VALUE_LT) != 0 {
                stop = Some(i64::MAX);
            }
            value_bounds = value_bounds_from_args(&args[arg_idx.min(args.len())..], idx_num);
        }

        if start.is_none() {
            return ResultCode::InvalidArgs;
        }
        if stop.is_none() {
            return ResultCode::EOF; // Sqlite returns an empty series for wacky args
        }

        // Convert zero step to 1, matching SQLite behavior
        if step == 0 {
            step = 1;
        }

        self.start = start.unwrap();
        self.step = step;
        self.stop = stop.unwrap();
        self.start_arg = self.start;
        self.stop_arg = self.stop;
        // Scan only the values that can match the bounds on the value column.
        // Without this, `generate_series(3) WHERE value < 6` reads every value up to
        // the default stop.
        if !self.restrict_to(value_bounds) {
            return ResultCode::EOF;
        }

        // Set initial value based on range validity
        // For invalid input SQLite returns an empty series
        self.current = if self.is_invalid_range() {
            return ResultCode::EOF;
        } else {
            self.start
        };

        ResultCode::OK
    }

    fn next(&mut self) -> ResultCode {
        if self.eof() {
            return ResultCode::EOF;
        }

        self.current = match self.current.checked_add(self.step) {
            Some(val) => val,
            None => {
                return ResultCode::EOF;
            }
        };

        ResultCode::OK
    }

    fn eof(&self) -> bool {
        // Check for invalid ranges (empty series) first
        if self.is_invalid_range() {
            return true;
        }

        // Check if we would exceed the stop value in the current direction
        if self.would_exceed() {
            return true;
        }

        if self.current == i64::MAX && self.step > 0 {
            return true;
        }

        if self.current == i64::MIN && self.step < 0 {
            return true;
        }

        false
    }

    fn column(&self, idx: u32) -> Result<Value, Self::Error> {
        Ok(match idx {
            0 => Value::from_integer(self.current),
            1 => Value::from_integer(self.start_arg),
            2 => Value::from_integer(self.stop_arg),
            3 => Value::from_integer(self.step),
            _ => Value::null(),
        })
    }

    fn rowid(&self) -> i64 {
        // SQLite uses each generated value as its rowid. Thus, a value keeps
        // the same identity across scans that use different arguments.
        self.current
    }
}

impl GenerateSeriesCursor {
    /// Moves `start` to the first series value inside `bounds`, and `stop` to the
    /// last value inside `bounds` that the scan can reach. Returns false when no
    /// series value is inside `bounds`.
    fn restrict_to(&mut self, bounds: Option<(i64, i64)>) -> bool {
        let Some((min, max)) = bounds else {
            return false;
        };
        let start = i128::from(self.start);
        let step = i128::from(self.step);
        if self.step > 0 {
            if start < i128::from(min) {
                let steps = (i128::from(min) - start + step - 1) / step;
                let Ok(new_start) = i64::try_from(start + steps * step) else {
                    return false;
                };
                self.start = new_start;
            }
            self.stop = self.stop.min(max);
        } else {
            if start > i128::from(max) {
                let steps = (start - i128::from(max) - step - 1) / -step;
                let Ok(new_start) = i64::try_from(start + steps * step) else {
                    return false;
                };
                self.start = new_start;
            }
            self.stop = self.stop.max(min);
        }
        true
    }
}

/// Reads the bounds on the value column that `best_index` selected. `args` holds
/// the arguments that follow start, stop and step. Returns the inclusive range of
/// 64-bit integers that can satisfy the bounds, or `None` when no integer can.
/// A bound that is not a number, such as a NaN, matches no integer.
fn value_bounds_from_args(args: &[Value], idx_num: i32) -> Option<(i64, i64)> {
    let mut min = i128::from(i64::MIN);
    let mut max = i128::from(i64::MAX);
    let mut args = args.iter();
    if idx_num & (VALUE_EQ | VALUE_GE | VALUE_GT) != 0 {
        let (floor, ceil) = integer_floor_and_ceil(args.next()?)?;
        min = if idx_num & VALUE_GT != 0 {
            floor.saturating_add(1)
        } else {
            ceil
        };
        if idx_num & VALUE_EQ != 0 {
            max = floor;
        }
    }
    if idx_num & (VALUE_LE | VALUE_LT) != 0 {
        let (floor, ceil) = integer_floor_and_ceil(args.next()?)?;
        max = if idx_num & VALUE_LT != 0 {
            ceil.saturating_sub(1)
        } else {
            floor
        };
    }
    let min = min.max(i128::from(i64::MIN));
    let max = max.min(i128::from(i64::MAX));
    if min > max {
        return None;
    }
    Some((i64::try_from(min).ok()?, i64::try_from(max).ok()?))
}

/// Returns the largest integer that is not more than `value`, and the smallest
/// integer that is not less than `value`. Like SQLite's series.c, use the number
/// that text holds, and read other text and blobs as integers, so that 'abc' is 0.
/// Returns `None` for a NaN.
fn integer_floor_and_ceil(value: &Value) -> Option<(i128, i128)> {
    let integer = |i: i64| Some((i128::from(i), i128::from(i)));
    let float = |f: f64| {
        if f.is_nan() {
            return None;
        }
        // `as` saturates. A float that is out of the range of i128 is also out of
        // the range of i64, so the result is still correct.
        Some((f.floor() as i128, f.ceil() as i128))
    };
    match value.value_type() {
        ValueType::Integer => integer(value.to_integer()?),
        ValueType::Float => float(value.to_float()?),
        ValueType::Text => {
            let text = value.to_text()?;
            match crate::util::checked_cast_text_to_numeric(text, true) {
                Ok(crate::Value::Numeric(Numeric::Integer(i))) => integer(i),
                Ok(crate::Value::Numeric(Numeric::Float(f))) => float(f64::from(f)),
                _ => integer(str_to_i64(text).unwrap_or(0)),
            }
        }
        ValueType::Blob => {
            let blob = value.to_blob()?;
            integer(str_to_i64(String::from_utf8_lossy(&blob)).unwrap_or(0))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use quickcheck::{Arbitrary, Gen};
    use quickcheck_macros::quickcheck;

    #[derive(Debug, Clone)]
    struct Series {
        start: i64,
        stop: i64,
        step: i64,
    }

    impl Arbitrary for Series {
        fn arbitrary(g: &mut Gen) -> Self {
            let mut start = i64::arbitrary(g);
            let mut stop = i64::arbitrary(g);
            let mut iters = 0;
            while stop.checked_sub(start).is_none() {
                start = i64::arbitrary(g);
                stop = i64::arbitrary(g);
                iters += 1;
                if iters > 1000 {
                    panic!("Failed to generate valid range after 1000 attempts");
                }
            }
            // step should be a reasonable value proportional to the range
            let mut divisor = i8::arbitrary(g);
            if divisor == 0 {
                divisor = 1;
            }
            let step = (stop - start).saturating_abs() / divisor as i64;
            Series { start, stop, step }
        }
    }
    // Helper function to collect all values from a cursor, returns Result with error code
    fn collect_series(series: Series) -> Result<Vec<i64>, ResultCode> {
        let tbl = GenerateSeriesTable {};
        let mut cursor = tbl.open(None)?;

        // Create args array for filter
        let args = vec![
            Value::from_integer(series.start),
            Value::from_integer(series.stop),
            Value::from_integer(series.step),
        ];

        // Initialize cursor through filter
        match cursor.filter(&args, Some(("idx", 1 | 2 | 4))) {
            ResultCode::OK => (),
            ResultCode::EOF => return Ok(vec![]),
            err => return Err(err),
        }

        let mut values = Vec::new();
        loop {
            values.push(cursor.column(0)?.to_integer().unwrap());
            if values.len() > 1000 {
                panic!(
                    "Generated more than 1000 values, expected this many: {:?}",
                    (series.stop - series.start) / series.step + 1
                );
            }
            match cursor.next() {
                ResultCode::OK => (),
                ResultCode::EOF => break,
                err => return Err(err),
            }
        }
        Ok(values)
    }

    #[quickcheck]
    /// Test that the series length is correct
    /// Example:
    /// start = 1, stop = 10, step = 1
    /// expected length = 10
    fn prop_series_length(series: Series) {
        let start = series.start;
        let stop = series.stop;
        let step = series.step;
        let values = collect_series(series.clone()).unwrap_or_else(|e| {
            panic!("Failed to generate series for start={start}, stop={stop}, step={step}: {e:?}")
        });

        if series_is_invalid_or_empty(&series) {
            assert!(
                values.is_empty(),
                "Series should be empty for invalid range: start={start}, stop={stop}, step={step}, got {values:?}"
            );
        } else {
            let expected_len = series_expected_length(&series);
            assert_eq!(
                values.len(),
                expected_len,
                "Series length mismatch for start={}, stop={}, step={}: expected {}, got {}, values: {:?}",
                start,
                stop,
                step,
                expected_len,
                values.len(),
                values
            );
        }
    }

    #[quickcheck]
    /// Test that the series is monotonically increasing
    /// Example:
    /// start = 1, stop = 10, step = 1
    /// expected series = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
    fn prop_series_monotonic_increasing_or_decreasing(series: Series) {
        let start = series.start;
        let stop = series.stop;
        let step = series.step;

        let values = collect_series(series.clone()).unwrap_or_else(|e| {
            panic!("Failed to generate series for start={start}, stop={stop}, step={step}: {e:?}")
        });

        if series_is_invalid_or_empty(&series) {
            assert!(
                values.is_empty(),
                "Series should be empty for invalid range: start={start}, stop={stop}, step={step}"
            );
        } else {
            assert!(
                values
                    .windows(2)
                    .all(|w| if step > 0 { w[0] < w[1] } else { w[0] > w[1] }),
                "Series not monotonically {}: {:?} (start={}, stop={}, step={})",
                if step > 0 { "increasing" } else { "decreasing" },
                values,
                start,
                stop,
                step
            );
        }
    }

    #[quickcheck]
    /// Test that the series step size is consistent
    /// Example:
    /// start = 1, stop = 10, step = 1
    /// expected step size = 1
    fn prop_series_step_size(series: Series) {
        let start = series.start;
        let stop = series.stop;
        let step = series.step;

        let values = collect_series(series.clone()).unwrap_or_else(|e| {
            panic!("Failed to generate series for start={start}, stop={stop}, step={step}: {e:?}")
        });

        if series_is_invalid_or_empty(&series) {
            assert!(
                values.is_empty(),
                "Series should be empty for invalid range: start={start}, stop={stop}, step={step}"
            );
        } else if !values.is_empty() {
            assert!(
                values
                    .windows(2)
                    .all(|w| (w[1].saturating_sub(w[0])).abs() == step.abs()),
                "Step size not consistent: {:?} (expected step size: {})",
                values
                    .windows(2)
                    .map(|w| w[1].saturating_sub(w[0]))
                    .collect::<Vec<_>>(),
                step.abs()
            );
        }
    }

    #[quickcheck]
    /// Test that the series bounds are correct
    /// Example:
    /// start = 1, stop = 10, step = 1
    /// expected bounds = [1, 10]
    fn prop_series_bounds(series: Series) {
        let start = series.start;
        let stop = series.stop;
        let step = series.step;

        let values = collect_series(series.clone()).unwrap_or_else(|e| {
            panic!("Failed to generate series for start={start}, stop={stop}, step={step}: {e:?}")
        });

        if series_is_invalid_or_empty(&series) {
            assert!(
                values.is_empty(),
                "Series should be empty for invalid range: start={start}, stop={stop}, step={step}"
            );
        } else if !values.is_empty() {
            assert_eq!(
                values.first(),
                Some(&start),
                "Series doesn't start with start value: {values:?} (expected start: {start})"
            );
            assert!(
                values.last().is_none_or(|&last| if step > 0 {
                    last <= stop
                } else {
                    last >= stop
                }),
                "Series exceeds stop value: {values:?} (stop: {stop})"
            );
        }
    }

    #[test]

    fn test_series_empty_positive_step() {
        let values = collect_series(Series {
            start: 10,
            stop: 5,
            step: 1,
        })
        .expect("Failed to generate series");
        assert!(
            values.is_empty(),
            "Series should be empty when start > stop with positive step"
        );
    }

    #[test]
    fn test_series_empty_negative_step() {
        let values = collect_series(Series {
            start: 5,
            stop: 10,
            step: -1,
        })
        .expect("Failed to generate series");
        assert!(
            values.is_empty(),
            "Series should be empty when start < stop with negative step"
        );
    }

    #[test]
    fn test_series_single_element() {
        let values = collect_series(Series {
            start: 5,
            stop: 5,
            step: 1,
        })
        .expect("Failed to generate single element series");
        assert_eq!(
            values,
            vec![5],
            "Single element series should contain only the start value"
        );
    }

    #[test]
    fn test_zero_step_is_interpreted_as_1() {
        let values = collect_series(Series {
            start: 1,
            stop: 10,
            step: 0,
        })
        .expect("Failed to generate series");
        assert_eq!(
            values,
            vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
            "Zero step should be interpreted as 1"
        );
    }

    #[test]
    fn test_invalid_inputs() {
        // Test that invalid ranges return empty series instead of errors
        let values = collect_series(Series {
            start: 10,
            stop: 1,
            step: 1,
        })
        .expect("Failed to generate series");
        assert!(
            values.is_empty(),
            "Invalid positive range should return empty series, got {values:?}"
        );

        let values = collect_series(Series {
            start: 1,
            stop: 10,
            step: -1,
        })
        .expect("Failed to generate series");
        assert!(
            values.is_empty(),
            "Invalid negative range should return empty series"
        );

        // Test that extreme ranges return empty series
        let values = collect_series(Series {
            start: i64::MAX,
            stop: i64::MIN,
            step: 1,
        })
        .expect("Failed to generate series");
        assert!(
            values.is_empty(),
            "Extreme range (MAX to MIN) should return empty series"
        );

        let values = collect_series(Series {
            start: i64::MIN,
            stop: i64::MAX,
            step: -1,
        })
        .expect("Failed to generate series");
        assert!(
            values.is_empty(),
            "Extreme range (MIN to MAX) should return empty series"
        );
    }

    #[quickcheck]
    /// Test that each rowid is the generated value.
    fn prop_series_rowid_is_value(series: Series) {
        let start = series.start;
        let stop = series.stop;
        let step = series.step;
        let tbl = GenerateSeriesTable {};
        let mut cursor = tbl.open(None).unwrap();

        let args = vec![
            Value::from_integer(start),
            Value::from_integer(stop),
            Value::from_integer(step),
        ];

        // Initialize cursor through filter
        cursor.filter(&args, Some(("idx", 1 | 2 | 4)));

        while !cursor.eof() {
            assert_eq!(
                cursor.rowid(),
                cursor.current,
                "rowid differs from value for start={start}, stop={stop}, step={step}"
            );
            match cursor.next() {
                ResultCode::OK => {}
                ResultCode::EOF => break,
                err => {
                    panic!("Unexpected error {err:?} for start={start}, stop={stop}, step={step}")
                }
            }
        }
    }

    #[quickcheck]
    /// Test that empty series are handled consistently
    fn prop_series_empty(series: Series) {
        let start = series.start;
        let stop = series.stop;
        let step = series.step;

        let values = collect_series(series.clone()).unwrap_or_else(|e| {
            panic!("Failed to generate series for start={start}, stop={stop}, step={step}: {e:?}")
        });

        if series_is_invalid_or_empty(&series) {
            assert!(
                values.is_empty(),
                "Series should be empty for invalid range: start={start}, stop={stop}, step={step}"
            );
        } else if start == stop {
            assert_eq!(
                values,
                vec![start],
                "Series with start==stop should contain exactly one element"
            );
        }
    }

    fn series_is_invalid_or_empty(series: &Series) -> bool {
        let start = series.start;
        let stop = series.stop;
        let step = series.step;
        (start > stop && step > 0) || (start < stop && step < 0) || (step == 0 && start != stop)
    }

    fn series_expected_length(series: &Series) -> usize {
        let start = series.start;
        let stop = series.stop;
        let step = series.step;
        if step == 0 {
            if start == stop {
                1
            } else {
                0
            }
        } else {
            ((stop.saturating_sub(start)).saturating_div(step)).saturating_add(1) as usize
        }
    }

    #[test]
    fn test_best_index_argv_order_all_constraints() {
        // Test when start, stop, and step constraints are present
        let constraints = vec![
            usable_constraint(1), // start
            usable_constraint(2), // stop
            usable_constraint(3), // step
        ];

        let index_info = GenerateSeriesTable::best_index(&constraints, &[]).unwrap();

        // Verify start gets argv_index 1, stop gets 2, step gets 3
        assert_eq!(index_info.constraint_usages[0].argv_index, Some(1)); // start
        assert_eq!(index_info.constraint_usages[1].argv_index, Some(2)); // stop
        assert_eq!(index_info.constraint_usages[2].argv_index, Some(3)); // step
        assert_eq!(index_info.idx_num, 7); // All bits set (1 | 2 | 4)
    }

    #[test]
    fn test_best_index_argv_order_start_stop_only() {
        let constraints = vec![
            usable_constraint(1), // start
            usable_constraint(2), // stop
        ];

        let index_info = GenerateSeriesTable::best_index(&constraints, &[]).unwrap();

        // Verify start gets argv_index 1, stop gets 2
        assert_eq!(index_info.constraint_usages[0].argv_index, Some(1)); // start
        assert_eq!(index_info.constraint_usages[1].argv_index, Some(2)); // stop
        assert_eq!(index_info.idx_num, 3); // Bits 0 and 1 set (1 | 2)
    }

    #[test]
    fn test_best_index_argv_order_only_start() {
        let constraints = vec![
            usable_constraint(1), // start
        ];

        let index_info = GenerateSeriesTable::best_index(&constraints, &[]).unwrap();

        // Verify start gets argv_index 1
        assert_eq!(index_info.constraint_usages[0].argv_index, Some(1)); // start
        assert_eq!(index_info.idx_num, 1); // Only bit 0 set
    }

    #[test]
    fn test_best_index_argv_order_reverse_constraint_order() {
        // Test when constraints are provided in reverse order (step, stop, start)
        let constraints = vec![
            usable_constraint(3), // step
            usable_constraint(2), // stop
            usable_constraint(1), // start
        ];

        let index_info = GenerateSeriesTable::best_index(&constraints, &[]).unwrap();

        // Verify start still gets argv_index 1, stop gets 2, step gets 3 regardless of constraint order
        assert_eq!(index_info.constraint_usages[0].argv_index, Some(3)); // step
        assert_eq!(index_info.constraint_usages[1].argv_index, Some(2)); // stop
        assert_eq!(index_info.constraint_usages[2].argv_index, Some(1)); // start
        assert_eq!(index_info.idx_num, 7); // All bits set (1 | 2 | 4)
    }

    #[test]
    fn test_best_index_argv_order_missing_start() {
        // Test when start constraint is missing but stop and step are present
        let constraints = vec![
            usable_constraint(2), // stop
            usable_constraint(3), // step
        ];

        let result = GenerateSeriesTable::best_index(&constraints, &[]);

        assert!(matches!(result, Err(ResultCode::InvalidArgs)));
    }

    #[test]
    fn test_best_index_no_usable_constraints() {
        let constraints = vec![ConstraintInfo {
            column_index: 1,
            op: ConstraintOp::Eq,
            usable: false,
            index: 0,
        }];

        let result = GenerateSeriesTable::best_index(&constraints, &[]);

        assert!(matches!(result, Err(ResultCode::ConstraintViolation)));
    }

    fn usable_constraint(column_index: u32) -> ConstraintInfo {
        ConstraintInfo {
            column_index,
            op: ConstraintOp::Eq,
            usable: true,
            index: 0,
        }
    }
}
