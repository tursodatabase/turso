//! Arithmetic of the `numeric` type. The code follows PostgreSQL's numeric.c
//! (see licenses/postgres-license.md).

use std::cmp::Ordering;

use super::value::{Decimal, Sign, DEC_DIGITS, DSCALE_MAX, NBASE};
use crate::LimboError;

const HALF_NBASE: i32 = NBASE / 2;
const ROUND_POWERS: [i32; 4] = [0, 1000, 100, 10];

/// A quotient has at least this many significant digits.
const MIN_SIGNIFICANT_DIGITS: i32 = 16;
const MAX_DISPLAY_SCALE: i32 = 1000;

impl Decimal {
    /// The difference, with the larger dscale of the two.
    pub(crate) fn sub(&self, other: &Self) -> crate::Result<Self> {
        self.add(&other.neg())
    }

    /// The sum, with the larger dscale of the two.
    pub(crate) fn add(&self, other: &Self) -> crate::Result<Self> {
        use Sign::{NaN, NegativeInfinity, PositiveInfinity};
        if self.sign.is_special() || other.sign.is_special() {
            return Ok(Self::special(match (self.sign, other.sign) {
                (NaN, _) | (_, NaN) => NaN,
                (PositiveInfinity, NegativeInfinity) | (NegativeInfinity, PositiveInfinity) => NaN,
                (PositiveInfinity, _) | (_, PositiveInfinity) => PositiveInfinity,
                _ => NegativeInfinity,
            }));
        }
        add_signed(self, other, other.sign).checked()
    }

    /// The product, with the sum of the two dscales, at most 16383.
    pub(crate) fn mul(&self, other: &Self) -> crate::Result<Self> {
        if self.sign.is_special() || other.sign.is_special() {
            if self.sign == Sign::NaN || other.sign == Sign::NaN {
                return Ok(Self::special(Sign::NaN));
            }
            return Ok(Self::special(match self.signum() * other.signum() {
                0 => Sign::NaN,
                1 => Sign::PositiveInfinity,
                _ => Sign::NegativeInfinity,
            }));
        }
        let mut product = mul_var(self, other, self.dscale + other.dscale);
        if product.dscale > DSCALE_MAX {
            product.round(DSCALE_MAX);
        }
        product.checked()
    }

    /// The quotient, rounded half away from zero to the scale that
    /// [`select_div_scale`] gives.
    pub(crate) fn div(&self, other: &Self) -> crate::Result<Self> {
        if self.sign.is_special() || other.sign.is_special() {
            if self.sign == Sign::NaN || other.sign == Sign::NaN {
                return Ok(Self::special(Sign::NaN));
            }
            if !self.sign.is_special() {
                return Ok(Self::zero());
            }
            if other.sign.is_special() {
                return Ok(Self::special(Sign::NaN));
            }
            return match self.signum() * other.signum() {
                0 => Err(LimboError::DivisionByZero),
                1 => Ok(Self::special(Sign::PositiveInfinity)),
                _ => Ok(Self::special(Sign::NegativeInfinity)),
            };
        }
        if other.is_zero() {
            return Err(LimboError::DivisionByZero);
        }
        div_var(self, other, select_div_scale(self, other), true).checked()
    }

    /// The remainder of the division truncated toward zero. It has the sign
    /// of `self` and the larger dscale of the two.
    pub(crate) fn rem(&self, other: &Self) -> crate::Result<Self> {
        if self.sign.is_special() || other.sign.is_special() {
            if self.sign == Sign::NaN || other.sign == Sign::NaN {
                return Ok(Self::special(Sign::NaN));
            }
            if !self.sign.is_special() {
                return Ok(self.clone());
            }
            if other.is_zero() {
                return Err(LimboError::DivisionByZero);
            }
            return Ok(Self::special(Sign::NaN));
        }
        if other.is_zero() {
            return Err(LimboError::DivisionByZero);
        }
        let quotient = div_var(self, other, 0, false);
        let product = mul_var(other, &quotient, other.dscale);
        add_signed(self, &product, product.sign.negated()).checked()
    }

    /// The value with the opposite sign and the same dscale.
    pub(crate) fn neg(&self) -> Self {
        let mut negated = self.clone();
        if !self.is_zero() {
            negated.sign = self.sign.negated();
        }
        negated
    }

    pub(super) fn is_zero(&self) -> bool {
        !self.sign.is_special() && self.digits.is_empty()
    }

    /// -1, 0 or 1 for a value below, at or above zero. NaN has no sign.
    fn signum(&self) -> i32 {
        match self.sign {
            Sign::NaN => unreachable!("NaN has no sign"),
            Sign::NegativeInfinity | Sign::Negative => -1,
            Sign::Positive if self.digits.is_empty() => 0,
            Sign::Positive | Sign::PositiveInfinity => 1,
        }
    }
}

impl Sign {
    fn negated(self) -> Self {
        match self {
            Self::NegativeInfinity => Self::PositiveInfinity,
            Self::Negative => Self::Positive,
            Self::Positive => Self::Negative,
            Self::PositiveInfinity => Self::NegativeInfinity,
            Self::NaN => Self::NaN,
        }
    }
}

/// The sum of the finite `left` and of `right` taken with the sign
/// `right_sign`.
fn add_signed(left: &Decimal, right: &Decimal, right_sign: Sign) -> Decimal {
    let mut sum = if left.sign == right_sign {
        add_abs(left, right)
    } else {
        match left.cmp_abs(right) {
            Ordering::Equal => Decimal::zero(),
            Ordering::Greater => sub_abs(left, right),
            Ordering::Less => {
                let mut difference = sub_abs(right, left);
                difference.sign = right_sign;
                difference
            }
        }
    };
    sum.dscale = left.dscale.max(right.dscale);
    sum.strip();
    sum
}

/// The sum of the absolute values, with the sign of `left`.
fn add_abs(left: &Decimal, right: &Decimal) -> Decimal {
    let weight = left.weight.max(right.weight) + 1;
    let digits = combine_digits(left, right, weight, |left, right| left + right);
    Decimal {
        sign: left.sign,
        weight,
        dscale: 0,
        digits,
    }
}

/// The difference of the absolute values, with the sign of `left`. The
/// absolute value of `left` is not less than that of `right`.
fn sub_abs(left: &Decimal, right: &Decimal) -> Decimal {
    let digits = combine_digits(left, right, left.weight, |left, right| left - right);
    Decimal {
        sign: left.sign,
        weight: left.weight,
        dscale: 0,
        digits,
    }
}

/// Applies `combine` to the digits of the two values at each position, from
/// the last digit of either to the digit of weight `weight`, and carries or
/// borrows between positions.
fn combine_digits(
    left: &Decimal,
    right: &Decimal,
    weight: i32,
    combine: fn(i32, i32) -> i32,
) -> Vec<i16> {
    let digits_after_point = |value: &Decimal| value.digits.len() as i32 - value.weight - 1;
    let rscale = digits_after_point(left).max(digits_after_point(right));
    let ndigits = (rscale + weight + 1).max(1);
    let digit_at = |value: &Decimal, position: i32| {
        usize::try_from(position - (weight - value.weight))
            .ok()
            .and_then(|index| value.digits.get(index))
            .map_or(0, |digit| i32::from(*digit))
    };
    let mut digits = vec![0i16; ndigits as usize];
    let mut carry = 0;
    for position in (0..ndigits).rev() {
        let digit = combine(digit_at(left, position), digit_at(right, position)) + carry;
        carry = digit.div_euclid(NBASE);
        digits[position as usize] = digit.rem_euclid(NBASE) as i16;
    }
    assert_eq!(carry, 0, "the first digit has room for the carry");
    digits
}

/// The product of two finite values, rounded to `rscale` decimal digits.
fn mul_var(left: &Decimal, right: &Decimal, rscale: i32) -> Decimal {
    let mut cells = vec![0i64; left.digits.len() + right.digits.len() + 1];
    for (i, left_digit) in left.digits.iter().enumerate() {
        for (j, right_digit) in right.digits.iter().enumerate() {
            cells[i + j + 2] += i64::from(*left_digit) * i64::from(*right_digit);
        }
    }
    let mut carry = 0;
    let mut digits = vec![0i16; cells.len()];
    for (digit, cell) in digits.iter_mut().zip(&cells).rev() {
        let value = cell + carry;
        *digit = (value % i64::from(NBASE)) as i16;
        carry = value / i64::from(NBASE);
    }
    assert_eq!(carry, 0, "the first digit has room for the carry");
    let mut product = Decimal {
        sign: if left.sign == right.sign {
            Sign::Positive
        } else {
            Sign::Negative
        },
        weight: left.weight + right.weight + 2,
        dscale: 0,
        digits,
    };
    product.round(rscale);
    product.strip();
    product
}

/// The scale of a quotient: enough for 16 significant digits, not less than
/// the dscale of either input, and at most 1000.
fn select_div_scale(dividend: &Decimal, divisor: &Decimal) -> i32 {
    let first_digit = |value: &Decimal| value.digits.first().copied().unwrap_or(0);
    let mut quotient_weight = dividend.weight - divisor.weight;
    if first_digit(dividend) <= first_digit(divisor) {
        quotient_weight -= 1;
    }
    (MIN_SIGNIFICANT_DIGITS - quotient_weight * DEC_DIGITS)
        .max(dividend.dscale)
        .max(divisor.dscale)
        .clamp(0, MAX_DISPLAY_SCALE)
}

/// The quotient of two finite values at `rscale` decimal digits, rounded half
/// away from zero when `round` is set and truncated toward zero otherwise.
fn div_var(dividend: &Decimal, divisor: &Decimal, rscale: i32, round: bool) -> Decimal {
    assert!(!divisor.digits.is_empty(), "the caller checks for zero");
    if dividend.digits.is_empty() {
        return Decimal {
            dscale: rscale,
            ..Decimal::zero()
        };
    }
    let weight = dividend.weight - divisor.weight;
    let quotient_len =
        (weight + 1 + (rscale + DEC_DIGITS - 1) / DEC_DIGITS).max(1) as usize + usize::from(round);
    let divisor_len = divisor.digits.len();
    let dividend_len = dividend.digits.len();

    let mut rest = vec![0i32; (quotient_len + divisor_len).max(dividend_len) + 1];
    for (cell, digit) in rest[1..].iter_mut().zip(&dividend.digits) {
        *cell = i32::from(*digit);
    }
    let mut by: Vec<i32> = std::iter::once(0)
        .chain(divisor.digits.iter().map(|digit| i32::from(*digit)))
        .collect();
    let mut quotient = vec![0i16; quotient_len];

    if divisor_len == 1 {
        let mut carry = 0;
        for (digit, cell) in quotient.iter_mut().zip(&rest[1..]) {
            carry = carry * NBASE + cell;
            *digit = (carry / by[1]) as i16;
            carry %= by[1];
        }
    } else {
        // Knuth's estimate of a quotient digit needs a first divisor digit of
        // at least half the base.
        if by[1] < HALF_NBASE {
            let factor = NBASE / (by[1] + 1);
            multiply_in_place(&mut by, factor);
            multiply_in_place(&mut rest[..=dividend_len], factor);
        }
        for position in 0..quotient_len {
            let next_two = rest[position] * NBASE + rest[position + 1];
            if next_two == 0 {
                continue;
            }
            let mut estimate = if rest[position] == by[1] {
                NBASE - 1
            } else {
                next_two / by[1]
            };
            let mut remainder = next_two - estimate * by[1];
            while remainder < NBASE && by[2] * estimate > remainder * NBASE + rest[position + 2] {
                estimate -= 1;
                remainder += by[1];
            }
            if estimate > 0 && !subtract_multiple(&mut rest[position..], &by, estimate) {
                estimate -= 1;
                add_back(&mut rest[position..], &by);
            }
            quotient[position] = estimate as i16;
        }
    }

    let mut result = Decimal {
        sign: if dividend.sign == divisor.sign {
            Sign::Positive
        } else {
            Sign::Negative
        },
        weight,
        dscale: 0,
        digits: quotient,
    };
    if round {
        result.round(rscale);
    } else {
        result.trunc(rscale);
    }
    result.strip();
    result
}

/// Multiplies the base-10000 number in `digits` by `factor`. The first digit
/// has room for the carry.
fn multiply_in_place(digits: &mut [i32], factor: i32) {
    let mut carry = 0;
    for digit in digits.iter_mut().rev() {
        carry += *digit * factor;
        *digit = carry % NBASE;
        carry /= NBASE;
    }
    assert_eq!(carry, 0, "the first digit has room for the carry");
}

/// Subtracts `by * factor` from the first digits of `rest`. Returns false
/// when the product was greater, which leaves `rest` one base power too high.
fn subtract_multiple(rest: &mut [i32], by: &[i32], factor: i32) -> bool {
    let mut carry = 0;
    let mut borrow = 0;
    for (cell, digit) in rest[..by.len()].iter_mut().zip(by).rev() {
        carry += digit * factor;
        borrow += *cell - carry % NBASE;
        carry /= NBASE;
        *cell = borrow.rem_euclid(NBASE);
        borrow = borrow.div_euclid(NBASE);
    }
    assert_eq!(carry, 0, "the first divisor digit is zero");
    borrow == 0
}

/// Adds `by` to the first digits of `rest`, and drops the carry out of them.
fn add_back(rest: &mut [i32], by: &[i32]) {
    let mut carry = 0;
    for (cell, digit) in rest[..by.len()].iter_mut().zip(by).rev() {
        carry += *cell + digit;
        *cell = carry % NBASE;
        carry /= NBASE;
    }
    assert_eq!(carry, 1, "the carry cancels the borrow of the subtraction");
}

impl Decimal {
    /// Rounds a finite value half away from zero to `rscale` decimal digits
    /// after the point. A negative `rscale` rounds before the point.
    pub(super) fn round(&mut self, rscale: i32) {
        self.dscale = rscale;
        let decimal_digits = (self.weight + 1) * DEC_DIGITS + rscale;
        if decimal_digits < 0 {
            self.digits.clear();
            self.strip();
            return;
        }
        let mut ndigits = ((decimal_digits + DEC_DIGITS - 1) / DEC_DIGITS) as usize;
        let kept_in_last_digit = (decimal_digits % DEC_DIGITS) as usize;
        if ndigits > self.digits.len() || (ndigits == self.digits.len() && kept_in_last_digit == 0)
        {
            return;
        }
        let mut carry = if kept_in_last_digit == 0 {
            let carry = i32::from(self.digits[ndigits]) >= HALF_NBASE;
            self.digits.truncate(ndigits);
            carry
        } else {
            self.digits.truncate(ndigits);
            ndigits -= 1;
            let pow10 = ROUND_POWERS[kept_in_last_digit];
            let digit = i32::from(self.digits[ndigits]);
            let extra = digit % pow10;
            let mut rounded = digit - extra;
            if extra >= pow10 / 2 {
                rounded += pow10;
            }
            self.digits[ndigits] = (rounded % NBASE) as i16;
            rounded >= NBASE
        };
        while carry {
            if ndigits == 0 {
                self.digits.insert(0, 1);
                self.weight += 1;
                break;
            }
            ndigits -= 1;
            let digit = i32::from(self.digits[ndigits]) + 1;
            self.digits[ndigits] = (digit % NBASE) as i16;
            carry = digit >= NBASE;
        }
    }

    /// Truncates a finite value toward zero to `rscale` decimal digits after
    /// the point.
    pub(super) fn trunc(&mut self, rscale: i32) {
        self.dscale = rscale;
        let decimal_digits = (self.weight + 1) * DEC_DIGITS + rscale;
        if decimal_digits <= 0 {
            self.digits.clear();
            self.strip();
            return;
        }
        let ndigits = ((decimal_digits + DEC_DIGITS - 1) / DEC_DIGITS) as usize;
        if ndigits > self.digits.len() {
            return;
        }
        self.digits.truncate(ndigits);
        let kept_in_last_digit = (decimal_digits % DEC_DIGITS) as usize;
        if kept_in_last_digit > 0 {
            let pow10 = ROUND_POWERS[kept_in_last_digit] as i16;
            self.digits[ndigits - 1] -= self.digits[ndigits - 1] % pow10;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type Operation = fn(&Decimal, &Decimal) -> crate::Result<Decimal>;

    const OPERATIONS: [(&str, Operation); 5] = [
        ("+", Decimal::add),
        ("-", Decimal::sub),
        ("*", Decimal::mul),
        ("/", Decimal::div),
        ("%", Decimal::rem),
    ];

    /// Two operands and what PostgreSQL 18 gives for `+ - * / %` on them.
    type Case = (&'static str, &'static str, [&'static str; 5]);

    fn decimal(text: &str) -> Decimal {
        Decimal::parse(text, true).unwrap()
    }

    fn result_text(result: crate::Result<Decimal>) -> String {
        match result {
            Ok(value) => value.to_string(),
            Err(error) => format!("error: {error}"),
        }
    }

    fn assert_cases(cases: &[Case]) {
        for (left, right, expected) in cases {
            for ((symbol, operation), expected) in OPERATIONS.iter().zip(expected) {
                assert_eq!(
                    result_text(operation(&decimal(left), &decimal(right))),
                    *expected,
                    "{left} {symbol} {right}"
                );
            }
        }
    }

    #[test]
    fn finite_arithmetic_is_that_of_postgres() {
        assert_cases(FINITE_CASES);
    }

    #[test]
    fn special_value_arithmetic_is_that_of_postgres() {
        assert_cases(SPECIAL_CASES);
    }

    #[test]
    fn long_division_is_that_of_postgres() {
        for (left, right, quotient, remainder) in LONG_DIVISION_CASES {
            let (left, right) = (decimal(left), decimal(right));
            assert_eq!(left.div(&right).unwrap().to_string(), *quotient);
            assert_eq!(left.rem(&right).unwrap().to_string(), *remainder);
        }
    }

    #[test]
    fn negation_keeps_the_scale() {
        for (input, output) in [
            ("0", "0"),
            ("0.00", "0.00"),
            ("4.50", "-4.50"),
            ("-4.50", "4.50"),
            ("NaN", "NaN"),
            ("Infinity", "-Infinity"),
            ("-Infinity", "Infinity"),
        ] {
            assert_eq!(decimal(input).neg().to_string(), output);
        }
    }

    #[test]
    fn a_product_has_at_most_16383_decimal_digits() {
        let small = decimal("1e-10000");
        let product = small.mul(&decimal("5e-6383")).unwrap();
        assert_eq!(product.to_string(), format!("0.{}5", "0".repeat(16_382)));
        let rounded = small.mul(&decimal("5e-6384")).unwrap();
        assert_eq!(rounded.to_string(), format!("0.{}1", "0".repeat(16_382)));
        let zero = small.mul(&decimal("4e-6384")).unwrap();
        assert_eq!(zero.to_string(), format!("0.{}", "0".repeat(16_383)));
    }

    #[test]
    fn a_result_with_too_many_digits_is_an_error() {
        let huge = decimal("1e131071");
        for result in [huge.mul(&decimal("10")), huge.div(&decimal("0.1")), {
            let nines = decimal(&"9".repeat(131_072));
            nines.add(&decimal("1"))
        }] {
            assert_eq!(result_text(result), "error: value overflows numeric format");
        }
    }

    #[test]
    fn rounding_is_half_away_from_zero() {
        for (input, scale, output) in [
            ("0.015", 2, "0.02"),
            ("-0.015", 2, "-0.02"),
            ("0.0149", 2, "0.01"),
            ("9.999", 2, "10.00"),
            ("9999.5", 0, "10000"),
            ("0.5", 0, "1"),
            ("0.4", 0, "0"),
            ("-0.5", 0, "-1"),
            ("0.00004", 4, "0.0000"),
            ("0.00005", 4, "0.0001"),
            ("1234.5678", -2, "1200"),
            ("1250", -2, "1300"),
            ("49", -2, "0"),
            ("50", -2, "100"),
            ("99999999.99999", 3, "100000000.000"),
            ("1.5", 4, "1.5000"),
        ] {
            let mut value = decimal(input);
            value.round(scale);
            value.dscale = scale.max(0);
            value.strip();
            assert_eq!(value.to_string(), output, "round({input}, {scale})");
        }
    }

    #[derive(Clone, Debug)]
    struct LongNumber(String);

    impl quickcheck::Arbitrary for LongNumber {
        fn arbitrary(g: &mut quickcheck::Gen) -> Self {
            let len = usize::arbitrary(g) % 40 + 1;
            let mut text: String = (0..len)
                .map(|_| char::from(b'0' + u8::arbitrary(g) % 10))
                .collect();
            text.insert(usize::arbitrary(g) % len + 1, '.');
            if bool::arbitrary(g) {
                text.insert(0, '-');
            }
            Self(text)
        }
    }

    #[quickcheck_macros::quickcheck]
    fn a_dividend_is_the_truncated_quotient_times_the_divisor_plus_the_remainder(
        dividend: LongNumber,
        divisor: LongNumber,
    ) -> bool {
        let (dividend, divisor) = (decimal(&dividend.0), decimal(&divisor.0));
        if divisor.is_zero() {
            return true;
        }
        let quotient = div_var(&dividend, &divisor, 0, false);
        let remainder = dividend.rem(&divisor).unwrap();
        let sum = quotient.mul(&divisor).unwrap().add(&remainder).unwrap();
        sum == dividend
            && remainder.cmp_abs(&divisor) == Ordering::Less
            && (remainder.is_zero() || remainder.sign == dividend.sign)
            && quotient.dscale == 0
    }

    #[rustfmt::skip]
    const FINITE_CASES: &[Case] = &[
        ("0", "0", ["0", "0", "0", "error: division by zero", "error: division by zero"]),
        ("0", "0.00", ["0.00", "0.00", "0.00", "error: division by zero", "error: division by zero"]),
        ("0", "1", ["1", "-1", "0", "0.00000000000000000000", "0"]),
        ("0", "-3", ["-3", "3", "0", "0.00000000000000000000", "0"]),
        ("0", "7.5", ["7.5", "-7.5", "0.0", "0.00000000000000000000", "0.0"]),
        ("0", "-7.50", ["-7.50", "7.50", "0.00", "0.00000000000000000000", "0.00"]),
        ("0", "0.001", ["0.001", "-0.001", "0.000", "0.0000000000000000", "0.000"]),
        ("0", "10000", ["10000", "-10000", "0", "0.000000000000000000000000", "0"]),
        ("0", "9999.9999", ["9999.9999", "-9999.9999", "0.0000", "0.00000000000000000000", "0.0000"]),
        ("0", "123456789.123456789", ["123456789.123456789", "-123456789.123456789", "0.000000000", "0.0000000000000000000000000000", "0.000000000"]),
        ("0", "-99999999999999999999.9999", ["-99999999999999999999.9999", "99999999999999999999.9999", "0.0000", "0.000000000000000000000000000000000000", "0.0000"]),
        ("0", "1e-20", ["0.00000000000000000001", "-0.00000000000000000001", "0.00000000000000000000", "0.00000000000000000000", "0.00000000000000000000"]),
        ("0", "1e30", ["1000000000000000000000000000000", "-1000000000000000000000000000000", "0", "0.000000000000000000000000000000000000000000000000", "0"]),
        ("0", "0.3333333333333333", ["0.3333333333333333", "-0.3333333333333333", "0.0000000000000000", "0.0000000000000000", "0.0000000000000000"]),
        ("0", "98765432109876543210987654321", ["98765432109876543210987654321", "-98765432109876543210987654321", "0", "0.000000000000000000000000000000000000000000000000", "0"]),
        ("0.00", "0", ["0.00", "0.00", "0.00", "error: division by zero", "error: division by zero"]),
        ("0.00", "0.00", ["0.00", "0.00", "0.0000", "error: division by zero", "error: division by zero"]),
        ("0.00", "1", ["1.00", "-1.00", "0.00", "0.00000000000000000000", "0.00"]),
        ("0.00", "-3", ["-3.00", "3.00", "0.00", "0.00000000000000000000", "0.00"]),
        ("0.00", "7.5", ["7.50", "-7.50", "0.000", "0.00000000000000000000", "0.00"]),
        ("0.00", "-7.50", ["-7.50", "7.50", "0.0000", "0.00000000000000000000", "0.00"]),
        ("0.00", "0.001", ["0.001", "-0.001", "0.00000", "0.0000000000000000", "0.000"]),
        ("0.00", "10000", ["10000.00", "-10000.00", "0.00", "0.000000000000000000000000", "0.00"]),
        ("0.00", "9999.9999", ["9999.9999", "-9999.9999", "0.000000", "0.00000000000000000000", "0.0000"]),
        ("0.00", "123456789.123456789", ["123456789.123456789", "-123456789.123456789", "0.00000000000", "0.0000000000000000000000000000", "0.000000000"]),
        ("0.00", "-99999999999999999999.9999", ["-99999999999999999999.9999", "99999999999999999999.9999", "0.000000", "0.000000000000000000000000000000000000", "0.0000"]),
        ("0.00", "1e-20", ["0.00000000000000000001", "-0.00000000000000000001", "0.0000000000000000000000", "0.00000000000000000000", "0.00000000000000000000"]),
        ("0.00", "1e30", ["1000000000000000000000000000000.00", "-1000000000000000000000000000000.00", "0.00", "0.000000000000000000000000000000000000000000000000", "0.00"]),
        ("0.00", "0.3333333333333333", ["0.3333333333333333", "-0.3333333333333333", "0.000000000000000000", "0.0000000000000000", "0.0000000000000000"]),
        ("0.00", "98765432109876543210987654321", ["98765432109876543210987654321.00", "-98765432109876543210987654321.00", "0.00", "0.000000000000000000000000000000000000000000000000", "0.00"]),
        ("1", "0", ["1", "1", "0", "error: division by zero", "error: division by zero"]),
        ("1", "0.00", ["1.00", "1.00", "0.00", "error: division by zero", "error: division by zero"]),
        ("1", "1", ["2", "0", "1", "1.00000000000000000000", "0"]),
        ("1", "-3", ["-2", "4", "-3", "-0.33333333333333333333", "1"]),
        ("1", "7.5", ["8.5", "-6.5", "7.5", "0.13333333333333333333", "1.0"]),
        ("1", "-7.50", ["-6.50", "8.50", "-7.50", "-0.13333333333333333333", "1.00"]),
        ("1", "0.001", ["1.001", "0.999", "0.001", "1000.0000000000000000", "0.000"]),
        ("1", "10000", ["10001", "-9999", "10000", "0.000100000000000000000000", "1"]),
        ("1", "9999.9999", ["10000.9999", "-9998.9999", "9999.9999", "0.00010000000100000001", "1.0000"]),
        ("1", "123456789.123456789", ["123456790.123456789", "-123456788.123456789", "123456789.123456789", "0.0000000081000000656100006052", "1.000000000"]),
        ("1", "-99999999999999999999.9999", ["-99999999999999999998.9999", "100000000000000000000.9999", "-99999999999999999999.9999", "-0.000000000000000000010000000000000000", "1.0000"]),
        ("1", "1e-20", ["1.00000000000000000001", "0.99999999999999999999", "0.00000000000000000001", "100000000000000000000.00000000000000000000", "0.00000000000000000000"]),
        ("1", "1e30", ["1000000000000000000000000000001", "-999999999999999999999999999999", "1000000000000000000000000000000", "0.000000000000000000000000000001000000000000000000", "1"]),
        ("1", "0.3333333333333333", ["1.3333333333333333", "0.6666666666666667", "0.3333333333333333", "3.0000000000000003", "0.0000000000000001"]),
        ("1", "98765432109876543210987654321", ["98765432109876543210987654322", "-98765432109876543210987654320", "98765432109876543210987654321", "0.000000000000000000000000000010124999998860937500", "1"]),
        ("-3", "0", ["-3", "-3", "0", "error: division by zero", "error: division by zero"]),
        ("-3", "0.00", ["-3.00", "-3.00", "0.00", "error: division by zero", "error: division by zero"]),
        ("-3", "1", ["-2", "-4", "-3", "-3.0000000000000000", "0"]),
        ("-3", "-3", ["-6", "0", "9", "1.00000000000000000000", "0"]),
        ("-3", "7.5", ["4.5", "-10.5", "-22.5", "-0.40000000000000000000", "-3.0"]),
        ("-3", "-7.50", ["-10.50", "4.50", "22.50", "0.40000000000000000000", "-3.00"]),
        ("-3", "0.001", ["-2.999", "-3.001", "-0.003", "-3000.0000000000000000", "0.000"]),
        ("-3", "10000", ["9997", "-10003", "-30000", "-0.00030000000000000000", "-3"]),
        ("-3", "9999.9999", ["9996.9999", "-10002.9999", "-29999.9997", "-0.00030000000300000003", "-3.0000"]),
        ("-3", "123456789.123456789", ["123456786.123456789", "-123456792.123456789", "-370370367.370370367", "-0.000000024300000196830002", "-3.000000000"]),
        ("-3", "-99999999999999999999.9999", ["-100000000000000000002.9999", "99999999999999999996.9999", "299999999999999999999.9997", "0.000000000000000000030000000000000000", "-3.0000"]),
        ("-3", "1e-20", ["-2.99999999999999999999", "-3.00000000000000000001", "-0.00000000000000000003", "-300000000000000000000.00000000000000000000", "0.00000000000000000000"]),
        ("-3", "1e30", ["999999999999999999999999999997", "-1000000000000000000000000000003", "-3000000000000000000000000000000", "-0.000000000000000000000000000003000000000000000000", "-3"]),
        ("-3", "0.3333333333333333", ["-2.6666666666666667", "-3.3333333333333333", "-0.9999999999999999", "-9.0000000000000009", "-0.0000000000000003"]),
        ("-3", "98765432109876543210987654321", ["98765432109876543210987654318", "-98765432109876543210987654324", "-296296296329629629632962962963", "-0.000000000000000000000000000030374999996582812500", "-3"]),
        ("7.5", "0", ["7.5", "7.5", "0.0", "error: division by zero", "error: division by zero"]),
        ("7.5", "0.00", ["7.50", "7.50", "0.000", "error: division by zero", "error: division by zero"]),
        ("7.5", "1", ["8.5", "6.5", "7.5", "7.5000000000000000", "0.5"]),
        ("7.5", "-3", ["4.5", "10.5", "-22.5", "-2.5000000000000000", "1.5"]),
        ("7.5", "7.5", ["15.0", "0.0", "56.25", "1.00000000000000000000", "0.0"]),
        ("7.5", "-7.50", ["0.00", "15.00", "-56.250", "-1.00000000000000000000", "0.00"]),
        ("7.5", "0.001", ["7.501", "7.499", "0.0075", "7500.0000000000000000", "0.000"]),
        ("7.5", "10000", ["10007.5", "-9992.5", "75000.0", "0.00075000000000000000", "7.5"]),
        ("7.5", "9999.9999", ["10007.4999", "-9992.4999", "74999.99925", "0.00075000000750000008", "7.5000"]),
        ("7.5", "123456789.123456789", ["123456796.623456789", "-123456781.623456789", "925925918.4259259175", "0.000000060750000492075005", "7.500000000"]),
        ("7.5", "-99999999999999999999.9999", ["-99999999999999999992.4999", "100000000000000000007.4999", "-749999999999999999999.99925", "-0.000000000000000000075000000000000000", "7.5000"]),
        ("7.5", "1e-20", ["7.50000000000000000001", "7.49999999999999999999", "0.000000000000000000075", "750000000000000000000.00000000000000000000", "0.00000000000000000000"]),
        ("7.5", "1e30", ["1000000000000000000000000000007.5", "-999999999999999999999999999992.5", "7500000000000000000000000000000.0", "0.000000000000000000000000000007500000000000000000", "7.5"]),
        ("7.5", "0.3333333333333333", ["7.8333333333333333", "7.1666666666666667", "2.49999999999999975", "22.5000000000000023", "0.1666666666666674"]),
        ("7.5", "98765432109876543210987654321", ["98765432109876543210987654328.5", "-98765432109876543210987654313.5", "740740740824074074082407407407.5", "0.000000000000000000000000000075937499991457031250", "7.5"]),
        ("-7.50", "0", ["-7.50", "-7.50", "0.00", "error: division by zero", "error: division by zero"]),
        ("-7.50", "0.00", ["-7.50", "-7.50", "0.0000", "error: division by zero", "error: division by zero"]),
        ("-7.50", "1", ["-6.50", "-8.50", "-7.50", "-7.5000000000000000", "-0.50"]),
        ("-7.50", "-3", ["-10.50", "-4.50", "22.50", "2.5000000000000000", "-1.50"]),
        ("-7.50", "7.5", ["0.00", "-15.00", "-56.250", "-1.00000000000000000000", "0.00"]),
        ("-7.50", "-7.50", ["-15.00", "0.00", "56.2500", "1.00000000000000000000", "0.00"]),
        ("-7.50", "0.001", ["-7.499", "-7.501", "-0.00750", "-7500.0000000000000000", "0.000"]),
        ("-7.50", "10000", ["9992.50", "-10007.50", "-75000.00", "-0.00075000000000000000", "-7.50"]),
        ("-7.50", "9999.9999", ["9992.4999", "-10007.4999", "-74999.999250", "-0.00075000000750000008", "-7.5000"]),
        ("-7.50", "123456789.123456789", ["123456781.623456789", "-123456796.623456789", "-925925918.42592591750", "-0.000000060750000492075005", "-7.500000000"]),
        ("-7.50", "-99999999999999999999.9999", ["-100000000000000000007.4999", "99999999999999999992.4999", "749999999999999999999.999250", "0.000000000000000000075000000000000000", "-7.5000"]),
        ("-7.50", "1e-20", ["-7.49999999999999999999", "-7.50000000000000000001", "-0.0000000000000000000750", "-750000000000000000000.00000000000000000000", "0.00000000000000000000"]),
        ("-7.50", "1e30", ["999999999999999999999999999992.50", "-1000000000000000000000000000007.50", "-7500000000000000000000000000000.00", "-0.000000000000000000000000000007500000000000000000", "-7.50"]),
        ("-7.50", "0.3333333333333333", ["-7.1666666666666667", "-7.8333333333333333", "-2.499999999999999750", "-22.5000000000000023", "-0.1666666666666674"]),
        ("-7.50", "98765432109876543210987654321", ["98765432109876543210987654313.50", "-98765432109876543210987654328.50", "-740740740824074074082407407407.50", "-0.000000000000000000000000000075937499991457031250", "-7.50"]),
        ("0.001", "0", ["0.001", "0.001", "0.000", "error: division by zero", "error: division by zero"]),
        ("0.001", "0.00", ["0.001", "0.001", "0.00000", "error: division by zero", "error: division by zero"]),
        ("0.001", "1", ["1.001", "-0.999", "0.001", "0.00100000000000000000", "0.001"]),
        ("0.001", "-3", ["-2.999", "3.001", "-0.003", "-0.00033333333333333333", "0.001"]),
        ("0.001", "7.5", ["7.501", "-7.499", "0.0075", "0.00013333333333333333", "0.001"]),
        ("0.001", "-7.50", ["-7.499", "7.501", "-0.00750", "-0.00013333333333333333", "0.001"]),
        ("0.001", "0.001", ["0.002", "0.000", "0.000001", "1.00000000000000000000", "0.000"]),
        ("0.001", "10000", ["10000.001", "-9999.999", "10.000", "0.000000100000000000000000", "0.001"]),
        ("0.001", "9999.9999", ["10000.0009", "-9999.9989", "9.9999999", "0.000000100000001000000010", "0.0010"]),
        ("0.001", "123456789.123456789", ["123456789.124456789", "-123456789.122456789", "123456.789123456789", "0.0000000000081000000656100006", "0.001000000"]),
        ("0.001", "-99999999999999999999.9999", ["-99999999999999999999.9989", "100000000000000000000.0009", "-99999999999999999.9999999", "-0.0000000000000000000000100000000000000000", "0.0010"]),
        ("0.001", "1e-20", ["0.00100000000000000001", "0.00099999999999999999", "0.00000000000000000000001", "100000000000000000.00000000000000000000", "0.00000000000000000000"]),
        ("0.001", "1e30", ["1000000000000000000000000000000.001", "-999999999999999999999999999999.999", "1000000000000000000000000000.000", "0.0000000000000000000000000000000010000000000000000000", "0.001"]),
        ("0.001", "0.3333333333333333", ["0.3343333333333333", "-0.3323333333333333", "0.0003333333333333333", "0.00300000000000000030", "0.0010000000000000"]),
        ("0.001", "98765432109876543210987654321", ["98765432109876543210987654321.001", "-98765432109876543210987654320.999", "98765432109876543210987654.321", "0.000000000000000000000000000000010124999998860938", "0.001"]),
        ("10000", "0", ["10000", "10000", "0", "error: division by zero", "error: division by zero"]),
        ("10000", "0.00", ["10000.00", "10000.00", "0.00", "error: division by zero", "error: division by zero"]),
        ("10000", "1", ["10001", "9999", "10000", "10000.0000000000000000", "0"]),
        ("10000", "-3", ["9997", "10003", "-30000", "-3333.3333333333333333", "1"]),
        ("10000", "7.5", ["10007.5", "9992.5", "75000.0", "1333.3333333333333333", "2.5"]),
        ("10000", "-7.50", ["9992.50", "10007.50", "-75000.00", "-1333.3333333333333333", "2.50"]),
        ("10000", "0.001", ["10000.001", "9999.999", "10.000", "10000000.000000000000", "0.000"]),
        ("10000", "10000", ["20000", "0", "100000000", "1.00000000000000000000", "0"]),
        ("10000", "9999.9999", ["19999.9999", "0.0001", "99999999.0000", "1.0000000100000001", "0.0001"]),
        ("10000", "123456789.123456789", ["123466789.123456789", "-123446789.123456789", "1234567891234.567890000", "0.000081000000656100006052", "10000.000000000"]),
        ("10000", "-99999999999999999999.9999", ["-99999999999999989999.9999", "100000000000000009999.9999", "-999999999999999999999999.0000", "-0.00000000000000010000000000000000", "10000.0000"]),
        ("10000", "1e-20", ["10000.00000000000000000001", "9999.99999999999999999999", "0.00000000000000010000", "1000000000000000000000000.00000000000000000000", "0.00000000000000000000"]),
        ("10000", "1e30", ["1000000000000000000000000010000", "-999999999999999999999999990000", "10000000000000000000000000000000000", "0.00000000000000000000000001000000000000000000", "10000"]),
        ("10000", "0.3333333333333333", ["10000.3333333333333333", "9999.6666666666666667", "3333.3333333333330000", "30000.0000000000030000", "0.0000000000010000"]),
        ("10000", "98765432109876543210987654321", ["98765432109876543210987664321", "-98765432109876543210987644321", "987654321098765432109876543210000", "0.00000000000000000000000010124999998860937500", "10000"]),
        ("9999.9999", "0", ["9999.9999", "9999.9999", "0.0000", "error: division by zero", "error: division by zero"]),
        ("9999.9999", "0.00", ["9999.9999", "9999.9999", "0.000000", "error: division by zero", "error: division by zero"]),
        ("9999.9999", "1", ["10000.9999", "9998.9999", "9999.9999", "9999.9999000000000000", "0.9999"]),
        ("9999.9999", "-3", ["9996.9999", "10002.9999", "-29999.9997", "-3333.3333000000000000", "0.9999"]),
        ("9999.9999", "7.5", ["10007.4999", "9992.4999", "74999.99925", "1333.3333200000000000", "2.4999"]),
        ("9999.9999", "-7.50", ["9992.4999", "10007.4999", "-74999.999250", "-1333.3333200000000000", "2.4999"]),
        ("9999.9999", "0.001", ["10000.0009", "9999.9989", "9.9999999", "9999999.900000000000", "0.0009"]),
        ("9999.9999", "10000", ["19999.9999", "-0.0001", "99999999.0000", "0.99999999000000000000", "9999.9999"]),
        ("9999.9999", "9999.9999", ["19999.9998", "0.0000", "99999998.00000001", "1.00000000000000000000", "0.0000"]),
        ("9999.9999", "123456789.123456789", ["123466789.123356789", "-123446789.123556789", "1234567878888.8889776543211", "0.000080999999846099999491", "9999.999900000"]),
        ("9999.9999", "-99999999999999999999.9999", ["-99999999999999990000.0000", "100000000000000009999.9998", "-999999989999999999999999.00000001", "-0.000000000000000099999999000000000000", "9999.9999"]),
        ("9999.9999", "1e-20", ["9999.99990000000000000001", "9999.99989999999999999999", "0.000000000000000099999999", "999999990000000000000000.00000000000000000000", "0.00000000000000000000"]),
        ("9999.9999", "1e30", ["1000000000000000000000000009999.9999", "-999999999999999999999999990000.0001", "9999999900000000000000000000000000.0000", "0.00000000000000000000000000999999990000000000", "9999.9999"]),
        ("9999.9999", "0.3333333333333333", ["10000.3332333333333333", "9999.6665666666666667", "3333.33329999999966666667", "29999.9997000000030000", "0.3332333333343333"]),
        ("9999.9999", "98765432109876543210987654321", ["98765432109876543210987664320.9999", "-98765432109876543210987644321.0001", "987654311222222221122222222111234.5679", "0.00000000000000000000000010124999897610937511", "9999.9999"]),
        ("123456789.123456789", "0", ["123456789.123456789", "123456789.123456789", "0.000000000", "error: division by zero", "error: division by zero"]),
        ("123456789.123456789", "0.00", ["123456789.123456789", "123456789.123456789", "0.00000000000", "error: division by zero", "error: division by zero"]),
        ("123456789.123456789", "1", ["123456790.123456789", "123456788.123456789", "123456789.123456789", "123456789.123456789000", "0.123456789"]),
        ("123456789.123456789", "-3", ["123456786.123456789", "123456792.123456789", "-370370367.370370367", "-41152263.041152263000", "0.123456789"]),
        ("123456789.123456789", "7.5", ["123456796.623456789", "123456781.623456789", "925925918.4259259175", "16460905.216460905200", "1.623456789"]),
        ("123456789.123456789", "-7.50", ["123456781.623456789", "123456796.623456789", "-925925918.42592591750", "-16460905.216460905200", "1.623456789"]),
        ("123456789.123456789", "0.001", ["123456789.124456789", "123456789.122456789", "123456.789123456789", "123456789123.456789000", "0.000456789"]),
        ("123456789.123456789", "10000", ["123466789.123456789", "123446789.123456789", "1234567891234.567890000", "12345.6789123456789000", "6789.123456789"]),
        ("123456789.123456789", "9999.9999", ["123466789.123356789", "123446789.123556789", "1234567878888.8889776543211", "12345.679035802469", "6790.357956789"]),
        ("123456789.123456789", "123456789.123456789", ["246913578.246913578", "0.000000000", "15241578780673678.515622620750190521", "1.00000000000000000000", "0.000000000"]),
        ("123456789.123456789", "-99999999999999999999.9999", ["-99999999999876543210.876443211", "100000000000123456789.123356789", "-12345678912345678899999987654.3210876543211", "-0.0000000000012345678912345679", "123456789.123456789"]),
        ("123456789.123456789", "1e-20", ["123456789.12345678900000000001", "123456789.12345678899999999999", "0.00000000000123456789123456789", "12345678912345678900000000000.00000000000000000000", "0.00000000000000000000"]),
        ("123456789.123456789", "1e30", ["1000000000000000000000123456789.123456789", "-999999999999999999999876543210.876543211", "123456789123456789000000000000000000000.000000000", "0.0000000000000000000001234567891234567890", "123456789.123456789"]),
        ("123456789.123456789", "0.3333333333333333", ["123456789.4567901223333333", "123456788.7901234556666667", "41152263.0411522588847736958847737", "370370367.3703704040370367", "0.1234568013456789"]),
        ("123456789.123456789", "98765432109876543210987654321", ["98765432109876543211111111110.123456789", "-98765432109876543210864197531.876543211", "12193263124676116323731138532360920590.112635269", "0.0000000000000000000012499999897343749898", "123456789.123456789"]),
        ("-99999999999999999999.9999", "0", ["-99999999999999999999.9999", "-99999999999999999999.9999", "0.0000", "error: division by zero", "error: division by zero"]),
        ("-99999999999999999999.9999", "0.00", ["-99999999999999999999.9999", "-99999999999999999999.9999", "0.000000", "error: division by zero", "error: division by zero"]),
        ("-99999999999999999999.9999", "1", ["-99999999999999999998.9999", "-100000000000000000000.9999", "-99999999999999999999.9999", "-99999999999999999999.9999", "-0.9999"]),
        ("-99999999999999999999.9999", "-3", ["-100000000000000000002.9999", "-99999999999999999996.9999", "299999999999999999999.9997", "33333333333333333333.3333", "-0.9999"]),
        ("-99999999999999999999.9999", "7.5", ["-99999999999999999992.4999", "-100000000000000000007.4999", "-749999999999999999999.99925", "-13333333333333333333.3333", "-2.4999"]),
        ("-99999999999999999999.9999", "-7.50", ["-100000000000000000007.4999", "-99999999999999999992.4999", "749999999999999999999.999250", "13333333333333333333.3333", "-2.4999"]),
        ("-99999999999999999999.9999", "0.001", ["-99999999999999999999.9989", "-100000000000000000000.0009", "-99999999999999999.9999999", "-99999999999999999999999.9000", "-0.0009"]),
        ("-99999999999999999999.9999", "10000", ["-99999999999999989999.9999", "-100000000000000009999.9999", "-999999999999999999999999.0000", "-10000000000000000.0000", "-9999.9999"]),
        ("-99999999999999999999.9999", "9999.9999", ["-99999999999999990000.0000", "-100000000000000009999.9998", "-999999989999999999999999.00000001", "-10000000100000001.0000", "0.0000"]),
        ("-99999999999999999999.9999", "123456789.123456789", ["-99999999999876543210.876443211", "-100000000000123456789.123356789", "-12345678912345678899999987654.3210876543211", "-810000006561.000060515", "-7470.999907371"]),
        ("-99999999999999999999.9999", "-99999999999999999999.9999", ["-199999999999999999999.9998", "0.0000", "9999999999999999999999980000000000000000.00000001", "1.00000000000000000000", "0.0000"]),
        ("-99999999999999999999.9999", "1e-20", ["-99999999999999999999.99989999999999999999", "-99999999999999999999.99990000000000000001", "-0.999999999999999999999999", "-9999999999999999999999990000000000000000.00000000000000000000", "0.00000000000000000000"]),
        ("-99999999999999999999.9999", "1e30", ["999999999900000000000000000000.0001", "-1000000000099999999999999999999.9999", "-99999999999999999999999900000000000000000000000000.0000", "-0.0000000001000000000000000000", "-99999999999999999999.9999"]),
        ("-99999999999999999999.9999", "0.3333333333333333", ["-99999999999999999999.6665666666666667", "-100000000000000000000.3332333333333333", "-33333333333333329999.99996666666666666667", "-300000000000000029999.9997000000030000", "-0.3332333333343333"]),
        ("-99999999999999999999.9999", "98765432109876543210987654321", ["98765432009876543210987654321.0001", "-98765432209876543210987654320.9999", "-9876543210987654321098755555556789012345678901234.5679", "-0.0000000010124999998860937500", "-99999999999999999999.9999"]),
        ("1e-20", "0", ["0.00000000000000000001", "0.00000000000000000001", "0.00000000000000000000", "error: division by zero", "error: division by zero"]),
        ("1e-20", "0.00", ["0.00000000000000000001", "0.00000000000000000001", "0.0000000000000000000000", "error: division by zero", "error: division by zero"]),
        ("1e-20", "1", ["1.00000000000000000001", "-0.99999999999999999999", "0.00000000000000000001", "0.0000000000000000000100000000000000000000", "0.00000000000000000001"]),
        ("1e-20", "-3", ["-2.99999999999999999999", "3.00000000000000000001", "-0.00000000000000000003", "-0.0000000000000000000033333333333333333333", "0.00000000000000000001"]),
        ("1e-20", "7.5", ["7.50000000000000000001", "-7.49999999999999999999", "0.000000000000000000075", "0.0000000000000000000013333333333333333333", "0.00000000000000000001"]),
        ("1e-20", "-7.50", ["-7.49999999999999999999", "7.50000000000000000001", "-0.0000000000000000000750", "-0.0000000000000000000013333333333333333333", "0.00000000000000000001"]),
        ("1e-20", "0.001", ["0.00100000000000000001", "-0.00099999999999999999", "0.00000000000000000000001", "0.000000000000000010000000000000000000", "0.00000000000000000001"]),
        ("1e-20", "10000", ["10000.00000000000000000001", "-9999.99999999999999999999", "0.00000000000000010000", "0.00000000000000000000000100000000000000000000", "0.00000000000000000001"]),
        ("1e-20", "9999.9999", ["9999.99990000000000000001", "-9999.99989999999999999999", "0.000000000000000099999999", "0.0000000000000000000000010000000100000001", "0.00000000000000000001"]),
        ("1e-20", "123456789.123456789", ["123456789.12345678900000000001", "-123456789.12345678899999999999", "0.00000000000123456789123456789", "0.000000000000000000000000000081000000656100006052", "0.00000000000000000001"]),
        ("1e-20", "-99999999999999999999.9999", ["-99999999999999999999.99989999999999999999", "99999999999999999999.99990000000000000001", "-0.999999999999999999999999", "-0.00000000000000000000000000000000000000010000000000000000", "0.00000000000000000001"]),
        ("1e-20", "1e-20", ["0.00000000000000000002", "0.00000000000000000000", "0.0000000000000000000000000000000000000001", "1.00000000000000000000", "0.00000000000000000000"]),
        ("1e-20", "1e30", ["1000000000000000000000000000000.00000000000000000001", "-999999999999999999999999999999.99999999999999999999", "10000000000.00000000000000000000", "0.00000000000000000000000000000000000000000000000001000000000000000000", "0.00000000000000000001"]),
        ("1e-20", "0.3333333333333333", ["0.33333333333333330001", "-0.33333333333333329999", "0.000000000000000000003333333333333333", "0.000000000000000000030000000000000003", "0.00000000000000000001"]),
        ("1e-20", "98765432109876543210987654321", ["98765432109876543210987654321.00000000000000000001", "-98765432109876543210987654320.99999999999999999999", "987654321.09876543210987654321", "0.00000000000000000000000000000000000000000000000010124999998860937500", "0.00000000000000000001"]),
        ("1e30", "0", ["1000000000000000000000000000000", "1000000000000000000000000000000", "0", "error: division by zero", "error: division by zero"]),
        ("1e30", "0.00", ["1000000000000000000000000000000.00", "1000000000000000000000000000000.00", "0.00", "error: division by zero", "error: division by zero"]),
        ("1e30", "1", ["1000000000000000000000000000001", "999999999999999999999999999999", "1000000000000000000000000000000", "1000000000000000000000000000000", "0"]),
        ("1e30", "-3", ["999999999999999999999999999997", "1000000000000000000000000000003", "-3000000000000000000000000000000", "-333333333333333333333333333333", "1"]),
        ("1e30", "7.5", ["1000000000000000000000000000007.5", "999999999999999999999999999992.5", "7500000000000000000000000000000.0", "133333333333333333333333333333.3", "2.5"]),
        ("1e30", "-7.50", ["999999999999999999999999999992.50", "1000000000000000000000000000007.50", "-7500000000000000000000000000000.00", "-133333333333333333333333333333.33", "2.50"]),
        ("1e30", "0.001", ["1000000000000000000000000000000.001", "999999999999999999999999999999.999", "1000000000000000000000000000.000", "1000000000000000000000000000000000.000", "0.000"]),
        ("1e30", "10000", ["1000000000000000000000000010000", "999999999999999999999999990000", "10000000000000000000000000000000000", "100000000000000000000000000", "0"]),
        ("1e30", "9999.9999", ["1000000000000000000000000009999.9999", "999999999999999999999999990000.0001", "9999999900000000000000000000000000.0000", "100000001000000010000000100.0000", "0.0100"]),
        ("1e30", "123456789.123456789", ["1000000000000000000000123456789.123456789", "999999999999999999999876543210.876543211", "123456789123456789000000000000000000000.000000000", "8100000065610000605151.005498774", "678861.000679861"]),
        ("1e30", "-99999999999999999999.9999", ["999999999900000000000000000000.0001", "1000000000099999999999999999999.9999", "-99999999999999999999999900000000000000000000000000.0000", "-10000000000.00000000", "1000000.0000"]),
        ("1e30", "1e-20", ["1000000000000000000000000000000.00000000000000000001", "999999999999999999999999999999.99999999999999999999", "10000000000.00000000000000000000", "100000000000000000000000000000000000000000000000000.00000000000000000000", "0.00000000000000000000"]),
        ("1e30", "1e30", ["2000000000000000000000000000000", "0", "1000000000000000000000000000000000000000000000000000000000000", "1.00000000000000000000", "0"]),
        ("1e30", "0.3333333333333333", ["1000000000000000000000000000000.3333333333333333", "999999999999999999999999999999.6666666666666667", "333333333333333300000000000000.0000000000000000", "3000000000000000300000000000000.0300000000000000", "0.0100000000000000"]),
        ("1e30", "98765432109876543210987654321", ["1098765432109876543210987654321", "901234567890123456789012345679", "98765432109876543210987654321000000000000000000000000000000", "10.1249999988609375", "12345678901234567890123456790"]),
        ("0.3333333333333333", "0", ["0.3333333333333333", "0.3333333333333333", "0.0000000000000000", "error: division by zero", "error: division by zero"]),
        ("0.3333333333333333", "0.00", ["0.3333333333333333", "0.3333333333333333", "0.000000000000000000", "error: division by zero", "error: division by zero"]),
        ("0.3333333333333333", "1", ["1.3333333333333333", "-0.6666666666666667", "0.3333333333333333", "0.33333333333333330000", "0.3333333333333333"]),
        ("0.3333333333333333", "-3", ["-2.6666666666666667", "3.3333333333333333", "-0.9999999999999999", "-0.11111111111111110000", "0.3333333333333333"]),
        ("0.3333333333333333", "7.5", ["7.8333333333333333", "-7.1666666666666667", "2.49999999999999975", "0.04444444444444444000", "0.3333333333333333"]),
        ("0.3333333333333333", "-7.50", ["-7.1666666666666667", "7.8333333333333333", "-2.499999999999999750", "-0.04444444444444444000", "0.3333333333333333"]),
        ("0.3333333333333333", "0.001", ["0.3343333333333333", "0.3323333333333333", "0.0003333333333333333", "333.3333333333333000", "0.0003333333333333"]),
        ("0.3333333333333333", "10000", ["10000.3333333333333333", "-9999.6666666666666667", "3333.3333333333330000", "0.000033333333333333330000", "0.3333333333333333"]),
        ("0.3333333333333333", "9999.9999", ["10000.3332333333333333", "-9999.6665666666666667", "3333.33329999999966666667", "0.000033333333666666666667", "0.3333333333333333"]),
        ("0.3333333333333333", "123456789.123456789", ["123456789.4567901223333333", "-123456788.7901234556666667", "41152263.0411522588847736958847737", "0.0000000027000000218699999317", "0.3333333333333333"]),
        ("0.3333333333333333", "-99999999999999999999.9999", ["-99999999999999999999.6665666666666667", "100000000000000000000.3332333333333333", "-33333333333333329999.99996666666666666667", "-0.0000000000000000000033333333333333330000", "0.3333333333333333"]),
        ("0.3333333333333333", "1e-20", ["0.33333333333333330001", "0.33333333333333329999", "0.000000000000000000003333333333333333", "33333333333333330000.00000000000000000000", "0.00000000000000000000"]),
        ("0.3333333333333333", "1e30", ["1000000000000000000000000000000.3333333333333333", "-999999999999999999999999999999.6666666666666667", "333333333333333300000000000000.0000000000000000", "0.000000000000000000000000000000333333333333333300", "0.3333333333333333"]),
        ("0.3333333333333333", "0.3333333333333333", ["0.6666666666666666", "0.0000000000000000", "0.11111111111111108888888888888889", "1.00000000000000000000", "0.0000000000000000"]),
        ("0.3333333333333333", "98765432109876543210987654321", ["98765432109876543210987654321.3333333333333333", "-98765432109876543210987654320.6666666666666667", "32921810703292177778148147777.7818929670781893", "0.000000000000000000000000000003374999999620312163", "0.3333333333333333"]),
        ("98765432109876543210987654321", "0", ["98765432109876543210987654321", "98765432109876543210987654321", "0", "error: division by zero", "error: division by zero"]),
        ("98765432109876543210987654321", "0.00", ["98765432109876543210987654321.00", "98765432109876543210987654321.00", "0.00", "error: division by zero", "error: division by zero"]),
        ("98765432109876543210987654321", "1", ["98765432109876543210987654322", "98765432109876543210987654320", "98765432109876543210987654321", "98765432109876543210987654321", "0"]),
        ("98765432109876543210987654321", "-3", ["98765432109876543210987654318", "98765432109876543210987654324", "-296296296329629629632962962963", "-32921810703292181070329218107", "0"]),
        ("98765432109876543210987654321", "7.5", ["98765432109876543210987654328.5", "98765432109876543210987654313.5", "740740740824074074082407407407.5", "13168724281316872428131687242.8", "6.0"]),
        ("98765432109876543210987654321", "-7.50", ["98765432109876543210987654313.50", "98765432109876543210987654328.50", "-740740740824074074082407407407.50", "-13168724281316872428131687242.80", "6.00"]),
        ("98765432109876543210987654321", "0.001", ["98765432109876543210987654321.001", "98765432109876543210987654320.999", "98765432109876543210987654.321", "98765432109876543210987654321000.000", "0.000"]),
        ("98765432109876543210987654321", "10000", ["98765432109876543210987664321", "98765432109876543210987644321", "987654321098765432109876543210000", "9876543210987654321098765", "4321"]),
        ("98765432109876543210987654321", "9999.9999", ["98765432109876543210987664320.9999", "98765432109876543210987644321.0001", "987654311222222221122222222111234.5679", "9876543309753087418629639.6184", "6183.9639"]),
        ("98765432109876543210987654321", "123456789.123456789", ["98765432109876543211111111110.123456789", "98765432109876543210864197531.876543211", "12193263124676116323731138532360920590.112635269", "800000006570000060506.000549886", "67887.123524766"]),
        ("98765432109876543210987654321", "-99999999999999999999.9999", ["98765432009876543210987654321.0001", "98765432209876543210987654320.9999", "-9876543210987654321098755555556789012345678901234.5679", "-987654321.09876543", "9876543210987753086.4321"]),
        ("98765432109876543210987654321", "1e-20", ["98765432109876543210987654321.00000000000000000001", "98765432109876543210987654320.99999999999999999999", "987654321.09876543210987654321", "9876543210987654321098765432100000000000000000000.00000000000000000000", "0.00000000000000000000"]),
        ("98765432109876543210987654321", "1e30", ["1098765432109876543210987654321", "-901234567890123456789012345679", "98765432109876543210987654321000000000000000000000000000000", "0.09876543210987654321", "98765432109876543210987654321"]),
        ("98765432109876543210987654321", "0.3333333333333333", ["98765432109876543210987654321.3333333333333333", "98765432109876543210987654320.6666666666666667", "32921810703292177778148147777.7818929670781893", "296296296329629659262592595925.9659262592595926", "0.3219754197531975"]),
        ("98765432109876543210987654321", "98765432109876543210987654321", ["197530864219753086421975308642", "0", "9754610579850632525872580399356500533456774881877789971041", "1.00000000000000000000", "0"]),
    ];

    #[rustfmt::skip]
    const SPECIAL_CASES: &[Case] = &[
        ("NaN", "NaN", ["NaN", "NaN", "NaN", "NaN", "NaN"]),
        ("NaN", "Infinity", ["NaN", "NaN", "NaN", "NaN", "NaN"]),
        ("NaN", "-Infinity", ["NaN", "NaN", "NaN", "NaN", "NaN"]),
        ("NaN", "0", ["NaN", "NaN", "NaN", "NaN", "NaN"]),
        ("NaN", "2.5", ["NaN", "NaN", "NaN", "NaN", "NaN"]),
        ("NaN", "-2.5", ["NaN", "NaN", "NaN", "NaN", "NaN"]),
        ("Infinity", "NaN", ["NaN", "NaN", "NaN", "NaN", "NaN"]),
        ("Infinity", "Infinity", ["Infinity", "NaN", "Infinity", "NaN", "NaN"]),
        ("Infinity", "-Infinity", ["NaN", "Infinity", "-Infinity", "NaN", "NaN"]),
        ("Infinity", "0", ["Infinity", "Infinity", "NaN", "error: division by zero", "error: division by zero"]),
        ("Infinity", "2.5", ["Infinity", "Infinity", "Infinity", "Infinity", "NaN"]),
        ("Infinity", "-2.5", ["Infinity", "Infinity", "-Infinity", "-Infinity", "NaN"]),
        ("-Infinity", "NaN", ["NaN", "NaN", "NaN", "NaN", "NaN"]),
        ("-Infinity", "Infinity", ["NaN", "-Infinity", "-Infinity", "NaN", "NaN"]),
        ("-Infinity", "-Infinity", ["-Infinity", "NaN", "Infinity", "NaN", "NaN"]),
        ("-Infinity", "0", ["-Infinity", "-Infinity", "NaN", "error: division by zero", "error: division by zero"]),
        ("-Infinity", "2.5", ["-Infinity", "-Infinity", "-Infinity", "-Infinity", "NaN"]),
        ("-Infinity", "-2.5", ["-Infinity", "-Infinity", "Infinity", "Infinity", "NaN"]),
        ("0", "NaN", ["NaN", "NaN", "NaN", "NaN", "NaN"]),
        ("0", "Infinity", ["Infinity", "-Infinity", "NaN", "0", "0"]),
        ("0", "-Infinity", ["-Infinity", "Infinity", "NaN", "0", "0"]),
        ("2.5", "NaN", ["NaN", "NaN", "NaN", "NaN", "NaN"]),
        ("2.5", "Infinity", ["Infinity", "-Infinity", "Infinity", "0", "2.5"]),
        ("2.5", "-Infinity", ["-Infinity", "Infinity", "-Infinity", "0", "2.5"]),
        ("-2.5", "NaN", ["NaN", "NaN", "NaN", "NaN", "NaN"]),
        ("-2.5", "Infinity", ["Infinity", "-Infinity", "-Infinity", "0", "-2.5"]),
        ("-2.5", "-Infinity", ["-Infinity", "Infinity", "Infinity", "0", "-2.5"]),
    ];

    /// Two operands and what PostgreSQL 18 gives for `/` and `%` on them. In
    /// the first three, an estimate of a quotient digit is one too high.
    #[rustfmt::skip]
    const LONG_DIVISION_CASES: &[(&str, &str, &str, &str)] = &[
        ("351201658545808343433939", "1258651970080190", "279029999.47112698", "592984897814129"),
        ("968751016883157859098123", "5759423270913413", "168202781.99999689", "5759405382296570"),
        ("760983589622786382432580", "9400431149669386", "80951987.999991919838", "9400355192662598"),
        ("-260181590830166131.860", "909960308.246281", "-285926307.41400197", "-376725359.045733"),
        ("-219935181909378657975432319487574911862527.60", "9555979711.47104974650752917034236671", "-23015450906134435979689493804330.55968007165695104733511463", "-5348291409.66848751633387854615414570"),
        ("4268465632122330792440268.59952890786", "-76.03137", "-56140848601338247521256.93117891875", "70.79880890786"),
        ("010928159.013962459571177774121547280385", "08414852538885393363387500474.395755131373537990751163726516", "0.0000000000000000000012986750467061626486", "10928159.013962459571177774121547280385"),
        ("222.029", "-9975288200", "-0.000000022257903285440916", "222.029"),
        ("-263.304348395486205798682828807290222791805888718", "018780175989834.788", "-0.000000000014020334449368625607524560699346278", "-263.304348395486205798682828807290222791805888718"),
        ("848372616.7513613", "252427316723268656355150587706589481131144024264628.8975140", "0.000000000000000000000000000000000000000003360858990080761838", "848372616.7513613"),
        ("140141931.4170586492083124023", "-34782450.40008838737167868433532650", "-4.02909886465913073650014062", "1012129.81670509972159766495869400"),
        ("4620168493407224.7045585304352056174833801", "69060443.19", "66900359.7427858427353155020377682", "51297119.4945585304352056174833801"),
        ("9657249208", "828890931002516780083740718818174143337.761740", "0.000000000000000000000000000011650808142296682310", "9657249208.000000"),
        ("1925.449920707", "3748477", "0.00051366192741932257", "1925.449920707"),
        ("834170471874633191284529.8415377602077642656515055613044516", "-156404104234685356.06883106792470822765", "-5333430.8326267134093939597009033890945994", "130226235272666344.1589360836051689261515055613044516"),
        ("-46347861221387837576283.3125815354930666836450749", "-83.1436676402067970168773132281718", "557443068568397351644.9560420101919709733703127456705", "-79.4888391454764338421456630555608"),
        ("-3.90424861", "93.64390084745378383064003761436537", "-0.04169250292509742373775718879653", "-3.90424861000000000000000000000000"),
        ("-656304813734.3373441979237609260309260026751125", "8704655721014156183654610735873557063606071043195545904544.09", "-0.0000000000000000000000000000000000000000000000753969869422788640", "-656304813734.3373441979237609260309260026751125"),
        ("031.77", "-672720429355759.18362361078852611491316772326793814449454437", "-0.00000000000004722615608749241843617696982660", "31.77000000000000000000000000000000000000000000"),
        ("0.2493516438831701", "375043103.99315827940199530552034093056529413078716168", "0.00000000066486129521719960812372007944079965", "0.24935164388317010000000000000000000000000000"),
        ("264.644", "-95660.536630626116957", "-0.00276649085737276878", "264.644000000000000"),
        ("8261", "82254282116734207509.6192", "0.00000000000000010043246123376405", "8261.0000"),
        ("-9693.72930682651", "30805.169784649366578720097737972761125651788002", "-0.314678652141596915804960442276551401969067", "-9693.729306826510000000000000000000000000000000"),
        ("8108620191.32742315942", "72487394.9835503262", "111.8624857903574071", "62519348.15333695122"),
        ("624180578891486546592551732904844.9500324966850273900009541", "-694.923597220327", "-898200293367774026754929988241.5872122316095409810010605", "408.0676363218780273900009541"),
        ("464008599.7", "732000806232010983263.89869284140780667172314301", "0.00000000000063389083147120245781", "464008599.70000000000000000000000000"),
        ("404868443180.243325365936877800639436991922001192520002010195", "-816133310014.71213455640544055987490606815708931942608", "-0.496081262965415430812740794690861885595719959713", "404868443180.243325365936877800639436991922001192520002010195"),
        ("0057172795849243372117815516616053446.882637289905", "78527.74932", "728058505997219533170437191590.880130456250", "69114.663837289905"),
        ("-383449223598523534121362244643114367006638470249603699.639", "1765416.36246", "-217200447300834140769665382703113460190761661560.86262", "-1522890.60140"),
        ("-6825067104832385197837805.856732681950446", "-0.66594", "10248771818530776342970546.680981292534532", "-0.453492681950446"),
        ("68367322.1378325674827534646270453457769152460195", "900314491923275236829.91", "0.0000000000000759371561283929969245841772", "68367322.1378325674827534646270453457769152460195"),
        ("437381718146327780772737289.025797475", "1250090.5187720362515578834656480445765848537", "349880037947946188469.9095784984423723166475574530462359694", "1137055.4569817149769019023877940701290080147"),
        ("42910686890641003.7908", "29130721206105248442605069907980169671.06", "0.0000000000000000000014730389469948219151", "42910686890641003.7908"),
        ("2768117320600113127.049372052148774000009164", "79055.977221", "35014649339693.513913275722053436129519", "40627.916219052148774000009164"),
        ("6767495440.9", "95902.949636669374054462904292487581887633490673490678", "70566.082341980292241646496493937821809559014012193233", "7896.838788950472770695696321296517255097134456816252"),
        ("1369848578933331.2459956", "-075.1571259054890", "-18226463058951.0899626487376", "6.7613341179610"),
        ("-979.93446179924053261000857719611459318627253320450800487", "03499717554615.7627320", "-0.00000000028000387074288583694968497582701498943068016", "-979.93446179924053261000857719611459318627253320450800487"),
        ("02319.52716017", "-7152530278272.46", "-0.0000000003242946300019343567", "2319.52716017"),
        ("4.9", "47157712.803", "0.000000103906650868959871", "4.900"),
        ("1435643316.462042078", "084256063492228323.91197423293", "0.000000017039050448807925", "1435643316.46204207800"),
        ("1", "0.8554710672432950259905878115356904177808820313922144800134", "1.1689466053158769252427146446254056973047792569820774128935", "0.1445289327567049740094121884643095822191179686077855199866"),
        ("978371512041779841116.28933297620669980605", "56956805825360518215638032667000949480.9141806304145210", "0.000000000000000017177429419789396431", "978371512041779841116.28933297620669980605"),
        ("8417982718.2469443184799363857849774035338869605235857443400", "5708675.18326552399481742610689176926499", "1474.5947961662831250745689376538678169213317403810723", "3395498.1135619501190503042265095069386269605235857443400"),
    ];
}
