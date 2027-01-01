//! What the optimizer reads from the statistics of a column: the part of the
//! rows of the table that pass a condition on the column.
//!
//! Each rule is a port of a function of PostgreSQL
//! (`src/backend/utils/adt/selfuncs.c`), and the comment of each function
//! names it. The statistics of this module have the same parts as those of
//! PostgreSQL, so the rules apply as they are:
//!
//! - `stanullfrac` is the part of the rows with NULL.
//! - `stadistinct` is the number of different values. PostgreSQL stores it as
//!   a part of the rows when it is more than 10% of them, so that it grows
//!   with the table. [ColumnStats::distinct_for] has this rule.
//! - The frequency of a common value is [ColumnStats::most_common_part].
//!
//! Two things are different from PostgreSQL:
//!
//! - In one bucket of the histogram, PostgreSQL finds the place of a number
//!   and of a text with a conversion to a number (`convert_to_scalar()`).
//!   This module does it for numbers. For a text or a blob it takes the
//!   middle of the bucket, which is what PostgreSQL does for a type that it
//!   cannot convert.
//! - PostgreSQL can read the smallest and the largest value of a column from
//!   an index at planning time (`get_actual_variable_range()`). This module
//!   does not, so the estimate of a histogram is never 0 and never 1.

use super::ColumnStats;
use crate::numeric::Numeric;
use crate::translate::collate::CollationSeq;
use crate::types::{AsValueRef, Value};

/// A comparison of a column with a constant, `column OP constant`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Inequality {
    Less,
    LessOrEqual,
    Greater,
    GreaterOrEqual,
}

impl ColumnStats {
    /// The part of the rows with NULL in the column.
    fn null_part(&self) -> f64 {
        if self.rows == 0 {
            return 0.0;
        }
        self.nulls as f64 / self.rows as f64
    }

    /// The number of different values of the column in a table that has
    /// `table_rows` rows at this time. get_variable_numdistinct(), with the
    /// rule of compute_scalar_stats() of analyze.c for a number that grows
    /// with the table: "If we estimated the number of distinct values at
    /// more than 10% of the total row count (a very arbitrary limit), then
    /// assume that stadistinct should scale with the row count rather than
    /// be a fixed value."
    fn distinct_for(&self, table_rows: f64) -> f64 {
        let distinct = self.distinct as f64;
        let rows = self.rows as f64;
        if distinct > 0.1 * rows {
            clamp_row_est(distinct / rows * table_rows)
        } else {
            clamp_row_est(distinct)
        }
    }

    /// The part of the rows that have a common value.
    fn common_part(&self) -> f64 {
        (0..self.most_common.len())
            .map(|position| self.most_common_part(position))
            .sum()
    }

    /// The part of the rows that pass `column = constant`, or
    /// `column <> constant` with `negate`. var_eq_const().
    pub(crate) fn equal_selectivity(&self, constant: &Value, negate: bool, table_rows: f64) -> f64 {
        // "If the constant is NULL, assume operator is strict and return
        // zero, ie, operator will never return TRUE. (It's zero even for a
        // negator op.)"
        if matches!(constant, Value::Null) {
            return 0.0;
        }
        let null_part = self.null_part();
        let order = CollationSeq::Text(self.collation);
        let matched = self.most_common.iter().position(|(value, _)| {
            order
                .compare(value.as_value_ref(), constant.as_value_ref())
                .is_eq()
        });
        let mut selectivity = match matched {
            // "Constant is "=" to this common value. We know selectivity
            // exactly (or as exactly as ANALYZE could calculate it, anyway)."
            Some(position) => self.most_common_part(position),
            None => {
                // "Comparison is against a constant that is neither NULL nor
                // any of the common values. Its selectivity cannot be more
                // than this:"
                let mut selectivity = (1.0 - self.common_part() - null_part).clamp(0.0, 1.0);
                // "and in fact it's probably a good deal less. We approximate
                // that all the not-common values share this remaining
                // fraction equally, so we divide by the number of other
                // distinct values."
                let other_distinct = self.distinct_for(table_rows) - self.most_common.len() as f64;
                if other_distinct > 1.0 {
                    selectivity /= other_distinct;
                }
                // "Another cross-check: selectivity shouldn't be estimated as
                // more than the least common "most common value"."
                if let Some(last) = self.most_common.len().checked_sub(1) {
                    selectivity = selectivity.min(self.most_common_part(last));
                }
                selectivity
            }
        };
        // "now adjust if we wanted <> rather than ="
        if negate {
            selectivity = 1.0 - selectivity - null_part;
        }
        selectivity.clamp(0.0, 1.0)
    }

    /// The part of the rows that pass `column = value` for a value that is
    /// not known at planning time, for example a parameter, or
    /// `column <> value` with `negate`. var_eq_non_const().
    pub(crate) fn equal_unknown_selectivity(&self, negate: bool, table_rows: f64) -> f64 {
        let null_part = self.null_part();
        // "Search is for a value that we do not know a priori, but we will
        // assume it is not NULL. Estimate the selectivity as non-null
        // fraction divided by number of distinct values, so that we get a
        // result averaged over all possible values whether common or
        // uncommon."
        let mut selectivity = 1.0 - null_part;
        let distinct = self.distinct_for(table_rows);
        if distinct > 1.0 {
            selectivity /= distinct;
        }
        // "Cross-check: selectivity should never be estimated as more than
        // the most common value's."
        if !self.most_common.is_empty() {
            selectivity = selectivity.min(self.most_common_part(0));
        }
        if negate {
            selectivity = 1.0 - selectivity - null_part;
        }
        selectivity.clamp(0.0, 1.0)
    }

    /// The part of the rows that pass `column OP constant` for `<`, `<=`,
    /// `>` and `>=`. scalarineqsel().
    pub(crate) fn comparison_selectivity(
        &self,
        comparison: Inequality,
        constant: &Value,
        table_rows: f64,
    ) -> f64 {
        // scalarineqsel_wrapper(): "If the constant is NULL, assume operator
        // is strict and return zero, ie, operator will never return TRUE."
        if matches!(constant, Value::Null) {
            return 0.0;
        }
        let order = CollationSeq::Text(self.collation);
        let passes = |value: &Value| {
            let ordering = order.compare(value.as_value_ref(), constant.as_value_ref());
            match comparison {
                Inequality::Less => ordering.is_lt(),
                Inequality::LessOrEqual => ordering.is_le(),
                Inequality::Greater => ordering.is_gt(),
                Inequality::GreaterOrEqual => ordering.is_ge(),
            }
        };
        // mcv_selectivity(): "add up the fractions of the MCV entries that
        // satisfy MCV OP CONST. These fractions contribute directly to the
        // result selectivity. Also add up the total fraction represented by
        // MCV entries."
        let (mut common, mut common_that_pass) = (0.0, 0.0);
        for (position, (value, _)) in self.most_common.iter().enumerate() {
            let part = self.most_common_part(position);
            if passes(value) {
                common_that_pass += part;
            }
            common += part;
        }
        // "Now merge the results from the MCV and histogram calculations,
        // realizing that the histogram covers only the non-null values that
        // are not listed in MCV."
        let mut selectivity = 1.0 - self.null_part() - common;
        selectivity *= match self.histogram_selectivity(comparison, constant, &passes, table_rows) {
            Some(histogram_part) => histogram_part,
            // "If no histogram but there are values not accounted for by
            // MCV, arbitrarily assume half of them will match."
            None => 0.5,
        };
        (selectivity + common_that_pass).clamp(0.0, 1.0)
    }

    /// The part of the values of the histogram that pass
    /// `column OP constant`, or `None` if the column has no histogram.
    /// `passes` says if a value passes. ineq_histogram_selectivity().
    fn histogram_selectivity(
        &self,
        comparison: Inequality,
        constant: &Value,
        passes: &impl Fn(&Value) -> bool,
        table_rows: f64,
    ) -> Option<f64> {
        let bounds = &self.histogram;
        if bounds.len() < 2 {
            return None;
        }
        let is_greater = matches!(comparison, Inequality::Greater | Inequality::GreaterOrEqual);
        let with_equal = matches!(
            comparison,
            Inequality::LessOrEqual | Inequality::GreaterOrEqual
        );
        // "Use binary search to find the desired location, namely the right
        // end of the histogram bin containing the comparison value, which is
        // the leftmost entry for which the comparison operator succeeds (if
        // isgt) or fails (if !isgt)."
        let (mut low_bound, mut high_bound) = (0, bounds.len());
        while low_bound < high_bound {
            let probe = (low_bound + high_bound) / 2;
            if passes(&bounds[probe]) != is_greater {
                low_bound = probe + 1;
            } else {
                high_bound = probe;
            }
        }
        let fraction = if low_bound == 0 {
            // "Constant is below lower histogram boundary."
            0.0
        } else if low_bound >= bounds.len() {
            // "Inverse case: constant is above upper histogram boundary."
            1.0
        } else {
            // "We have values[i-1] <= constant <= values[i]."
            let bin = low_bound;
            // "obtain an estimate of the selectivity of "x = constval". We
            // use a calculation similar to what var_eq_const() does for a
            // non-MCV constant, ie, estimate that all distinct non-MCV
            // values occur equally often."
            let mut equal_selectivity = 0.0;
            if bin == 1 || is_greater == with_equal {
                let other_distinct = self.distinct_for(table_rows) - self.most_common.len() as f64;
                if other_distinct > 1.0 {
                    equal_selectivity = 1.0 / other_distinct;
                }
            }
            // "Convert the constant and the two nearest bin boundary values
            // to a uniform comparison scale, and do a linear interpolation
            // within this bin."
            let bin_fraction = match (
                as_number(constant),
                as_number(&bounds[bin - 1]),
                as_number(&bounds[bin]),
            ) {
                (Some(value), Some(low), Some(high)) => {
                    if high <= low {
                        // "cope if bin boundaries appear identical"
                        0.5
                    } else if value <= low {
                        0.0
                    } else if value >= high {
                        1.0
                    } else {
                        let fraction = (value - low) / (high - low);
                        // "Watch out for the possibility that we got a NaN
                        // or Infinity from the division."
                        if fraction.is_nan() || !(0.0..=1.0).contains(&fraction) {
                            0.5
                        } else {
                            fraction
                        }
                    }
                }
                // A text or a blob: the middle of the bucket.
                _ => 0.5,
            };
            // "We have i-1 full bins and binfrac partial bin below the
            // constant."
            let mut fraction = ((bin - 1) as f64 + bin_fraction) / (bounds.len() - 1) as f64;
            // "the first histogram bin is slightly narrower than the rest,
            // by an amount equal to eq_selec. ... if we're dealing with the
            // first bin (i==1), rescale to make that true while adjusting
            // the rest of that bin linearly."
            if bin == 1 {
                fraction += equal_selectivity * (1.0 - bin_fraction);
            }
            // ""x <= constval" is good if we want an estimate for "<=" or
            // ">", but if we are estimating for "<" or ">=", we now need to
            // decrease the estimate by eq_selec."
            if is_greater == with_equal {
                fraction -= equal_selectivity;
            }
            fraction
        };
        let selectivity = if is_greater { 1.0 - fraction } else { fraction };
        // "The histogram boundaries are only approximate to begin with, and
        // may well be out of date anyway. Therefore, don't believe extremely
        // small or large selectivity estimates ... we set the cutoff for
        // other cases at a hundredth of the histogram resolution."
        let cutoff = 0.01 / (bounds.len() - 1) as f64;
        Some(selectivity.clamp(cutoff, 1.0 - cutoff))
    }

    /// The part of the rows that pass `column IS NULL`, or
    /// `column IS NOT NULL` with `negate`. nulltestsel().
    pub(crate) fn null_selectivity(&self, negate: bool) -> f64 {
        if negate {
            1.0 - self.null_part()
        } else {
            self.null_part()
        }
    }

    /// The part of the rows that pass `column IN (values)`, or
    /// `column NOT IN (values)` with `negate`. `equal` has the estimate of
    /// `column = value` for each value of the list, and `has_null` says that
    /// a value of the list is NULL. scalararraysel().
    ///
    /// For NOT IN, PostgreSQL multiplies the estimates of `<>` for each
    /// value, or adds them when the sum is possible, and each of them has
    /// the part of the rows with NULL removed. So it removes that part one
    /// time for each value. This function removes it one time: a row with
    /// NULL fails NOT IN one time.
    pub(crate) fn in_list_selectivity(
        &self,
        equal: impl IntoIterator<Item = f64>,
        has_null: bool,
        negate: bool,
    ) -> f64 {
        // "if (!useOr && array_contains_nulls(arrayval))": no row passes NOT
        // IN of a list with NULL.
        if negate && has_null {
            return 0.0;
        }
        let (mut selectivity, mut disjoint) = (0.0, 0.0);
        for equal in equal {
            selectivity = selectivity + equal - selectivity * equal;
            disjoint += equal;
        }
        // The values of a list are different values, so their rows are
        // different rows, and the estimates add up. "if ((useOr ? isEquality
        // : isInequality) && s1disjoint >= 0.0 && s1disjoint <= 1.0)
        //     s1 = s1disjoint;"
        if (0.0..=1.0).contains(&disjoint) {
            selectivity = disjoint;
        }
        if negate {
            selectivity = 1.0 - selectivity - self.null_part();
        }
        selectivity.clamp(0.0, 1.0)
    }

    /// The part of the rows that pass two bounds on the column, for example
    /// `column >= a AND column < b`. `low` and `high` are the estimates of
    /// the two bounds. The rule for a pair of range clauses of
    /// clauselist_selectivity() (`src/backend/optimizer/path/clausesel.c`).
    pub(crate) fn range_pair_selectivity(&self, low: f64, high: f64) -> f64 {
        // DEFAULT_RANGE_INEQ_SEL of PostgreSQL.
        const DEFAULT_RANGE: f64 = 0.005;
        // "s2 = rqlist->hibound + rqlist->lobound - 1.0;
        //  /* Adjust for double-exclusion of NULLs */
        //  s2 += nulltestsel(root, IS_NULL, rqlist->var, ...);"
        let selectivity = high + low - 1.0 + self.null_part();
        if selectivity > 0.0 {
            selectivity
        } else if selectivity < -0.01 {
            // "No data available --- use a default estimate that is small,
            // but not real small."
            DEFAULT_RANGE
        } else {
            // "It's just roundoff error; use a small positive value"
            1.0e-10
        }
    }

    /// The part of the rows whose value matches a pattern, or does not
    /// match it with `negate`. `matches` says if a value matches.
    /// patternsel_common() of `src/backend/utils/adt/like_support.c`, for a
    /// pattern that is not an exact value.
    ///
    /// Two things are different from PostgreSQL. With a histogram of 10 to
    /// 99 bounds, PostgreSQL mixes the part of the bounds that match with an
    /// estimate from the text of the pattern, and this function uses the
    /// bounds alone. With fewer than 10 bounds, PostgreSQL uses the estimate
    /// from the text alone, and this function uses `without_histogram`, the
    /// fixed number that the optimizer uses for a column with no statistics.
    pub(crate) fn pattern_selectivity(
        &self,
        matches: impl Fn(&Value) -> bool,
        negate: bool,
        without_histogram: f64,
    ) -> f64 {
        // histogram_selectivity() with min_hist_size 10 and n_skip 1: "we
        // ignore the first and last n_skip histogram elements, on the
        // grounds that they are outliers and hence not very representative."
        const MIN_BOUNDS: usize = 10;
        let bounds = &self.histogram;
        let mut selectivity = if bounds.len() >= MIN_BOUNDS {
            let inner = &bounds[1..bounds.len() - 1];
            inner.iter().filter(|bound| matches(bound)).count() as f64 / inner.len() as f64
        } else {
            without_histogram
        };
        // "In any case, don't believe extremely small or large estimates."
        selectivity = selectivity.clamp(0.0001, 0.9999);
        // "If we have most-common-values info, add up the fractions of the
        // MCV entries that satisfy MCV OP PATTERN. These fractions
        // contribute directly to the result selectivity."
        let (mut common, mut common_that_match) = (0.0, 0.0);
        for (position, (value, _)) in self.most_common.iter().enumerate() {
            let part = self.most_common_part(position);
            if matches(value) {
                common_that_match += part;
            }
            common += part;
        }
        let null_part = self.null_part();
        // "Now merge the results from the MCV and histogram calculations,
        // realizing that the histogram covers only the non-null values that
        // are not listed in MCV."
        selectivity = selectivity * (1.0 - null_part - common) + common_that_match;
        // "now adjust if we wanted not-match rather than match"
        if negate {
            selectivity = 1.0 - selectivity - null_part;
        }
        selectivity.clamp(0.0, 1.0)
    }
}

/// The value as a number, for the place of a constant in a bucket of a
/// histogram. `None` for a text or a blob.
fn as_number(value: &Value) -> Option<f64> {
    match value {
        Value::Numeric(Numeric::Integer(value)) => Some(*value as f64),
        Value::Numeric(Numeric::Float(value)) => Some(f64::from(*value)),
        Value::Null | Value::Text(_) | Value::Blob(_) => None,
    }
}

/// A number of rows as an estimate: a whole number that is 1 or more.
/// clamp_row_est() of `src/backend/optimizer/path/costsize.c`.
pub(crate) fn clamp_row_est(rows: f64) -> f64 {
    // MAXIMUM_ROWCOUNT of PostgreSQL.
    const MAXIMUM_ROWS: f64 = 1e100;
    if rows > MAXIMUM_ROWS || rows.is_nan() {
        MAXIMUM_ROWS
    } else if rows <= 1.0 {
        1.0
    } else {
        // rint() of C: a half goes to the even number.
        rows.round_ties_even()
    }
}

#[cfg(test)]
mod tests;
