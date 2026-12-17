//! Rounding of the `numeric` type. The code follows PostgreSQL's numeric.c
//! (see licenses/postgres-license.md).

use super::value::{Decimal, DEC_DIGITS, NBASE};

const HALF_NBASE: i32 = NBASE / 2;
const ROUND_POWERS: [i32; 4] = [0, 1000, 100, 10];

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
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decimal(text: &str) -> Decimal {
        Decimal::parse(text, true).unwrap()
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
}
