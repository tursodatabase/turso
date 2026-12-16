//! The limits of `numeric(precision, scale)`. The code follows PostgreSQL's
//! numeric.c (see licenses/postgres-license.md).

use super::value::{Decimal, Sign, DEC_DIGITS};
use crate::LimboError;

const MAX_PRECISION: i64 = 1000;
const MIN_SCALE: i64 = -1000;
const MAX_SCALE: i64 = 1000;

impl Decimal {
    /// The value rounded half away from zero to `scale` decimal digits, or an
    /// error when it then has more than `precision - scale` digits before the
    /// point. NaN fits every precision and scale, and an infinity fits none.
    pub(crate) fn fit(mut self, precision: i64, scale: i64) -> crate::Result<Self> {
        if let Some(message) = numeric_typmod_error(precision, scale) {
            return Err(LimboError::Constraint(message));
        }
        match self.sign {
            Sign::NaN => return Ok(self),
            Sign::PositiveInfinity | Sign::NegativeInfinity => return Err(field_overflow()),
            Sign::Positive | Sign::Negative => {}
        }
        self.round(scale as i32);
        self.dscale = self.dscale.max(0);
        self.strip();
        if let Some(first) = self.digits.first() {
            let leading_zeros = match first {
                0..10 => 3,
                10..100 => 2,
                100..1000 => 1,
                _ => 0,
            };
            let digits_before_point = (self.weight + 1) * DEC_DIGITS - leading_zeros;
            if i64::from(digits_before_point) > precision - scale {
                return Err(field_overflow());
            }
        }
        self.checked()
    }
}

/// The message of the error for a precision or a scale that
/// `numeric(precision, scale)` does not allow, or `None` when it allows them.
pub fn numeric_typmod_error(precision: i64, scale: i64) -> Option<String> {
    if !(1..=MAX_PRECISION).contains(&precision) {
        return Some(format!(
            "NUMERIC precision {precision} must be between 1 and {MAX_PRECISION}"
        ));
    }
    if !(MIN_SCALE..=MAX_SCALE).contains(&scale) {
        return Some(format!(
            "NUMERIC scale {scale} must be between {MIN_SCALE} and {MAX_SCALE}"
        ));
    }
    None
}

fn field_overflow() -> LimboError {
    LimboError::NumberOutOfRange("numeric field overflow".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fit(text: &str, precision: i64, scale: i64) -> String {
        match Decimal::parse(text, true).unwrap().fit(precision, scale) {
            Ok(value) => value.to_string(),
            Err(error) => format!("error: {error}"),
        }
    }

    #[test]
    fn a_value_is_fitted_as_postgres_fits_it() {
        for (text, precision, scale, expected) in [
            ("123.456", 5, 2, "123.46"),
            ("999.994", 5, 2, "999.99"),
            ("999.995", 5, 2, "error: numeric field overflow"),
            ("-999.995", 5, 2, "error: numeric field overflow"),
            ("0.015", 10, 2, "0.02"),
            ("-0.015", 10, 2, "-0.02"),
            ("0", 5, 2, "0.00"),
            ("0.004", 3, 3, "0.004"),
            ("9.999", 3, 2, "error: numeric field overflow"),
            ("12.5", 5, 0, "13"),
            ("-0.5", 1, 0, "-1"),
            ("9.5", 1, 0, "error: numeric field overflow"),
            ("0.5", 1, 0, "1"),
            ("NaN", 5, 2, "NaN"),
            ("Infinity", 5, 2, "error: numeric field overflow"),
            ("-Infinity", 5, 2, "error: numeric field overflow"),
        ] {
            assert_eq!(
                fit(text, precision, scale),
                expected,
                "{text} {precision} {scale}"
            );
        }
    }

    #[test]
    fn a_negative_scale_rounds_before_the_point() {
        for (text, precision, scale, expected) in [
            ("12345.678", 5, -2, "12300"),
            ("12345.678", 3, -2, "12300"),
            ("99950", 3, -2, "error: numeric field overflow"),
            ("99949", 3, -2, "99900"),
            ("49", 3, -2, "0"),
            ("50", 3, -2, "100"),
            ("-12355", 5, -1, "-12360"),
            ("NaN", 3, -2, "NaN"),
        ] {
            assert_eq!(
                fit(text, precision, scale),
                expected,
                "{text} {precision} {scale}"
            );
        }
    }

    #[test]
    fn a_scale_above_the_precision_holds_small_fractions() {
        for (text, precision, scale, expected) in [
            ("0.00123", 2, 5, "error: numeric field overflow"),
            ("0.012", 2, 5, "error: numeric field overflow"),
            ("0.00999", 2, 5, "error: numeric field overflow"),
            ("0.009995", 2, 5, "error: numeric field overflow"),
            ("0.0099949", 2, 5, "error: numeric field overflow"),
            ("0.00099", 2, 5, "0.00099"),
            ("0.000994", 2, 5, "0.00099"),
            ("1", 2, 5, "error: numeric field overflow"),
            ("0", 2, 5, "0.00000"),
        ] {
            assert_eq!(
                fit(text, precision, scale),
                expected,
                "{text} {precision} {scale}"
            );
        }
    }

    #[test]
    fn the_largest_precision_and_scales_work() {
        assert_eq!(fit("1e999", 1000, 0), format!("1{}", "0".repeat(999)));
        assert_eq!(fit("1e1000", 1000, 0), "error: numeric field overflow");
        assert_eq!(fit("1.5", 1000, 1000), "error: numeric field overflow");
        assert_eq!(fit("0.1", 1000, 1000), format!("0.1{}", "0".repeat(999)));
        assert_eq!(fit("1e-1000", 1, 1000), format!("0.{}1", "0".repeat(999)));
        assert_eq!(fit("5e-1001", 1, 1000), format!("0.{}1", "0".repeat(999)));
        assert_eq!(fit("4e-1001", 1, 1000), format!("0.{}", "0".repeat(1000)));
        assert_eq!(fit("1e1999", 1000, -1000), format!("1{}", "0".repeat(1999)));
        assert_eq!(fit("1e2000", 1000, -1000), "error: numeric field overflow");
    }

    #[test]
    fn a_precision_or_scale_out_of_range_is_an_error() {
        for (precision, scale, expected) in [
            (
                0,
                0,
                "error: NUMERIC precision 0 must be between 1 and 1000",
            ),
            (
                1001,
                0,
                "error: NUMERIC precision 1001 must be between 1 and 1000",
            ),
            (
                -1,
                0,
                "error: NUMERIC precision -1 must be between 1 and 1000",
            ),
            (
                5,
                -1001,
                "error: NUMERIC scale -1001 must be between -1000 and 1000",
            ),
            (
                5,
                1001,
                "error: NUMERIC scale 1001 must be between -1000 and 1000",
            ),
        ] {
            assert_eq!(fit("1", precision, scale), expected);
            assert_eq!(fit("NaN", precision, scale), expected);
        }
    }
}
