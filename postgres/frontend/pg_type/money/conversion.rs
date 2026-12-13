//! `cash_numeric`, `numeric_cash`, `int4_cash` and `int8_cash` of cash.c.

use super::input_output::FRACTION_DIGITS;
use super::{Cash, SCALE};
use crate::casts::{numeric_text_to_i64, CastType};
use crate::pg_type::IntegerType;
use turso_core::{
    numeric_arithmetic, numeric_function, stored_numeric_from_text, stored_numeric_text,
    NumericFunction, NumericOperator, Result, Value,
};

fn int64_to_numeric(number: i64) -> Result<Value> {
    stored_numeric_from_text(&number.to_string())
}

fn numeric_round(number: &Value, scale: i64) -> Result<Value> {
    numeric_function(
        NumericFunction::Round,
        number,
        Some(&Value::from_i64(scale)),
    )
}

/// `numeric_int8`: the number rounded to a whole one, half away from zero.
fn numeric_int8(number: &Value) -> Result<i64> {
    let text = match number {
        Value::Blob(stored) => stored_numeric_text(stored)?,
        other => other.to_string(),
    };
    numeric_text_to_i64(&text, CastType::Int8)
}

fn int8mul(left: i64, right: i64) -> Result<i64> {
    left.checked_mul(right)
        .ok_or_else(|| IntegerType::Int8.out_of_range())
}

/// `cash_numeric`: the amount as a numeric, in its stored form.
pub(crate) fn cash_numeric(money: Cash) -> Result<Value> {
    let mut result = int64_to_numeric(money)?;
    if FRACTION_DIGITS > 0 {
        let numeric_scale = numeric_round(&int64_to_numeric(SCALE)?, i64::from(FRACTION_DIGITS))?;
        let quotient = numeric_arithmetic(NumericOperator::Divide, &result, Some(&numeric_scale))?;
        result = numeric_round(&quotient, i64::from(FRACTION_DIGITS))?;
    }
    Ok(result)
}

/// `numeric_cash`: the stored numeric `amount` as cents, rounded half away
/// from zero.
pub(crate) fn numeric_cash(amount: &Value) -> Result<Cash> {
    let numeric_scale = int64_to_numeric(SCALE)?;
    let amount = numeric_arithmetic(NumericOperator::Multiply, amount, Some(&numeric_scale))?;
    numeric_int8(&amount)
}

pub(crate) fn int4_cash(amount: i32) -> Result<Cash> {
    int8mul(i64::from(amount), SCALE)
}

pub(crate) fn int8_cash(amount: i64) -> Result<Cash> {
    int8mul(amount, SCALE)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(value: &Value) -> String {
        match value {
            Value::Blob(stored) => stored_numeric_text(stored).unwrap(),
            other => other.to_string(),
        }
    }

    #[test]
    fn money_converts_to_a_numeric_with_two_fraction_digits() {
        assert_eq!(text(&cash_numeric(1234).unwrap()), "12.34");
        assert_eq!(text(&cash_numeric(-5).unwrap()), "-0.05");
        assert_eq!(text(&cash_numeric(0).unwrap()), "0.00");
        assert_eq!(
            text(&cash_numeric(i64::MIN).unwrap()),
            "-92233720368547758.08"
        );
    }

    #[test]
    fn a_numeric_converts_to_money_rounded_to_the_cent() {
        let cents = |text: &str| numeric_cash(&stored_numeric_from_text(text).unwrap());
        assert_eq!(cents("1.5").unwrap(), 150);
        assert_eq!(cents("-0.005").unwrap(), -1);
        assert_eq!(cents("1.235").unwrap(), 124);
        assert!(cents("NaN").is_err());
        assert!(cents("92233720368547758.075").is_err());
    }

    #[test]
    fn an_integer_converts_to_money_in_units() {
        assert_eq!(int4_cash(5).unwrap(), 500);
        assert_eq!(int8_cash(-5).unwrap(), -500);
        assert!(int8_cash(92_233_720_368_547_759).is_err());
    }
}
