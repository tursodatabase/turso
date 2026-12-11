//! The arithmetic and the comparisons of money in cash.c.

use super::{money_out_of_range, Cash};
use crate::error::division_by_zero;
use crate::pg_type::float_operators::{float8_div, float8_mul};
use turso_core::Result;

pub(crate) fn cash_eq(c1: Cash, c2: Cash) -> bool {
    c1 == c2
}

pub(crate) fn cash_ne(c1: Cash, c2: Cash) -> bool {
    c1 != c2
}

pub(crate) fn cash_lt(c1: Cash, c2: Cash) -> bool {
    c1 < c2
}

pub(crate) fn cash_le(c1: Cash, c2: Cash) -> bool {
    c1 <= c2
}

pub(crate) fn cash_gt(c1: Cash, c2: Cash) -> bool {
    c1 > c2
}

pub(crate) fn cash_ge(c1: Cash, c2: Cash) -> bool {
    c1 >= c2
}

pub(crate) fn cash_cmp(c1: Cash, c2: Cash) -> i32 {
    match c1.cmp(&c2) {
        std::cmp::Ordering::Less => -1,
        std::cmp::Ordering::Equal => 0,
        std::cmp::Ordering::Greater => 1,
    }
}

fn cash_pl_cash(c1: Cash, c2: Cash) -> Result<Cash> {
    c1.checked_add(c2).ok_or_else(money_out_of_range)
}

fn cash_mi_cash(c1: Cash, c2: Cash) -> Result<Cash> {
    c1.checked_sub(c2).ok_or_else(money_out_of_range)
}

fn float8_fits_in_int64(number: f64) -> bool {
    number >= i64::MIN as f64 && number < -(i64::MIN as f64)
}

fn cash_of_float8(number: f64) -> Result<Cash> {
    let rounded = number.round_ties_even();
    if rounded.is_nan() || !float8_fits_in_int64(rounded) {
        return Err(money_out_of_range());
    }
    Ok(rounded as Cash)
}

fn cash_mul_float8(c: Cash, f: f64) -> Result<Cash> {
    cash_of_float8(float8_mul(c as f64, f)?)
}

fn cash_div_float8(c: Cash, f: f64) -> Result<Cash> {
    cash_of_float8(float8_div(c as f64, f)?)
}

fn cash_mul_int64(c: Cash, i: i64) -> Result<Cash> {
    c.checked_mul(i).ok_or_else(money_out_of_range)
}

fn cash_div_int64(c: Cash, i: i64) -> Result<Cash> {
    if i == 0 {
        return Err(division_by_zero());
    }
    if i == -1 {
        return c.checked_neg().ok_or_else(money_out_of_range);
    }
    Ok(c / i)
}

pub(crate) fn cash_pl(c1: Cash, c2: Cash) -> Result<Cash> {
    cash_pl_cash(c1, c2)
}

pub(crate) fn cash_mi(c1: Cash, c2: Cash) -> Result<Cash> {
    cash_mi_cash(c1, c2)
}

pub(crate) fn cash_div_cash(dividend: Cash, divisor: Cash) -> Result<f64> {
    if divisor == 0 {
        return Err(division_by_zero());
    }
    Ok(dividend as f64 / divisor as f64)
}

pub(crate) fn cash_mul_flt8(c: Cash, f: f64) -> Result<Cash> {
    cash_mul_float8(c, f)
}

pub(crate) fn flt8_mul_cash(f: f64, c: Cash) -> Result<Cash> {
    cash_mul_float8(c, f)
}

pub(crate) fn cash_div_flt8(c: Cash, f: f64) -> Result<Cash> {
    cash_div_float8(c, f)
}

pub(crate) fn cash_mul_flt4(c: Cash, f: f32) -> Result<Cash> {
    cash_mul_float8(c, f64::from(f))
}

pub(crate) fn flt4_mul_cash(f: f32, c: Cash) -> Result<Cash> {
    cash_mul_float8(c, f64::from(f))
}

pub(crate) fn cash_div_flt4(c: Cash, f: f32) -> Result<Cash> {
    cash_div_float8(c, f64::from(f))
}

pub(crate) fn cash_mul_int8(c: Cash, i: i64) -> Result<Cash> {
    cash_mul_int64(c, i)
}

pub(crate) fn int8_mul_cash(i: i64, c: Cash) -> Result<Cash> {
    cash_mul_int64(c, i)
}

pub(crate) fn cash_div_int8(c: Cash, i: i64) -> Result<Cash> {
    cash_div_int64(c, i)
}

pub(crate) fn cash_mul_int4(c: Cash, i: i32) -> Result<Cash> {
    cash_mul_int64(c, i64::from(i))
}

pub(crate) fn int4_mul_cash(i: i32, c: Cash) -> Result<Cash> {
    cash_mul_int64(c, i64::from(i))
}

pub(crate) fn cash_div_int4(c: Cash, i: i32) -> Result<Cash> {
    cash_div_int64(c, i64::from(i))
}

pub(crate) fn cash_mul_int2(c: Cash, s: i16) -> Result<Cash> {
    cash_mul_int64(c, i64::from(s))
}

pub(crate) fn int2_mul_cash(s: i16, c: Cash) -> Result<Cash> {
    cash_mul_int64(c, i64::from(s))
}

pub(crate) fn cash_div_int2(c: Cash, s: i16) -> Result<Cash> {
    cash_div_int64(c, i64::from(s))
}

pub(crate) fn cashlarger(c1: Cash, c2: Cash) -> Cash {
    if c1 > c2 {
        c1
    } else {
        c2
    }
}

pub(crate) fn cashsmaller(c1: Cash, c2: Cash) -> Cash {
    if c1 < c2 {
        c1
    } else {
        c2
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn division_by_minus_one_is_negation() {
        assert_eq!(cash_div_int64(100, -1).unwrap(), -100);
        assert!(cash_div_int64(i64::MIN, -1).is_err());
        assert!(cash_div_int64(1, 0).is_err());
    }

    #[test]
    fn a_product_with_a_float_rounds_half_to_even() {
        assert_eq!(cash_mul_float8(5, 0.5).unwrap(), 2);
        assert_eq!(cash_mul_float8(7, 0.5).unwrap(), 4);
        assert!(cash_mul_float8(i64::MAX, 2.0).is_err());
        assert!(cash_mul_float8(1, f64::NAN).is_err());
    }

    #[test]
    fn the_integer_operators_widen_to_int8() {
        assert_eq!(cash_mul_int4(150, 3).unwrap(), 450);
        assert_eq!(int2_mul_cash(-2, 150).unwrap(), -300);
        assert_eq!(cash_div_int2(100, 3).unwrap(), 33);
        assert!(cash_mul_int8(i64::MAX, 2).is_err());
    }

    #[test]
    fn a_sum_past_the_range_fails() {
        assert!(cash_pl(i64::MAX, 1).is_err());
        assert!(cash_mi(i64::MIN, 1).is_err());
        assert_eq!(cashlarger(1, 2), 2);
        assert_eq!(cashsmaller(1, 2), 1);
        assert_eq!(cash_cmp(3, 2), 1);
    }
}
