//! The functions of numeric that PostgreSQL has for rounding and sign. The
//! code follows PostgreSQL's numeric.c (see licenses/postgres-license.md).

use super::value::{Decimal, Sign};
use crate::{LimboError, Value};
use std::cmp::Ordering;

/// A function of one numeric, and for `Round` and `Truncate` a scale.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NumericFunction {
    Absolute,
    Sign,
    Ceiling,
    Floor,
    Truncate,
    Round,
}

const MAX_RESULT_SCALE: i64 = 16_383;

/// `function(value, scale)` as PostgreSQL's numeric computes it, in the stored
/// form. `scale` is only for `Round` and `Truncate`, and is 0 when it is
/// `None`. A NULL gives NULL.
pub fn numeric_function(
    function: NumericFunction,
    value: &Value,
    scale: Option<&Value>,
) -> crate::Result<Value> {
    if matches!(value, Value::Null) || matches!(scale, Some(Value::Null)) {
        return Ok(Value::Null);
    }
    let number = Decimal::from_value_with(value, true)?;
    let scale = match scale {
        None => 0,
        Some(Value::Numeric(crate::Numeric::Integer(scale))) => {
            (*scale).clamp(-MAX_RESULT_SCALE, MAX_RESULT_SCALE) as i32
        }
        Some(other) => {
            return Err(LimboError::InvalidArgument(format!(
                "the scale of a numeric must be an integer, got {other}"
            )))
        }
    };
    let result = number.apply(function, scale)?;
    Ok(Value::from_blob(result.to_blob()))
}

impl Decimal {
    fn apply(&self, function: NumericFunction, scale: i32) -> crate::Result<Self> {
        if self.sign.is_special() {
            return Ok(match function {
                NumericFunction::Absolute if self.sign == Sign::NegativeInfinity => {
                    Self::special(Sign::PositiveInfinity)
                }
                NumericFunction::Sign if self.sign != Sign::NaN => {
                    let one = Self::from_i64(1);
                    if self.sign == Sign::NegativeInfinity {
                        one.neg()
                    } else {
                        one
                    }
                }
                _ => self.clone(),
            });
        }
        match function {
            NumericFunction::Absolute => {
                let mut result = self.clone();
                if result.sign == Sign::Negative {
                    result.sign = Sign::Positive;
                }
                Ok(result)
            }
            NumericFunction::Sign => Ok(match self.signum_of_finite() {
                0 => Self::from_i64(0),
                1 => Self::from_i64(1),
                _ => Self::from_i64(-1),
            }),
            NumericFunction::Ceiling => self.to_integer(true),
            NumericFunction::Floor => self.to_integer(false),
            NumericFunction::Truncate => {
                let mut result = self.clone();
                result.trunc(scale);
                result.dscale = result.dscale.max(0);
                result.checked()
            }
            NumericFunction::Round => {
                let mut result = self.clone();
                result.round(scale);
                result.dscale = result.dscale.max(0);
                result.checked()
            }
        }
    }

    fn signum_of_finite(&self) -> i32 {
        if self.is_zero() {
            0
        } else if self.sign == Sign::Negative {
            -1
        } else {
            1
        }
    }

    /// The smallest integer not below the value, or with `up` false the
    /// largest integer not above it.
    fn to_integer(&self, up: bool) -> crate::Result<Self> {
        let mut whole = self.clone();
        whole.trunc(0);
        whole.dscale = 0;
        if self.cmp(&whole) == Ordering::Equal {
            return whole.checked();
        }
        let one = Self::from_i64(1);
        if up && self.sign == Sign::Positive {
            whole.add(&one)
        } else if !up && self.sign == Sign::Negative {
            whole.sub(&one)
        } else {
            whole.checked()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(function: NumericFunction, text: &str, scale: Option<i64>) -> String {
        let value = Value::from_blob(Decimal::parse(text, true).unwrap().to_blob());
        let scale = scale.map(Value::from_i64);
        let result = numeric_function(function, &value, scale.as_ref()).unwrap();
        let Value::Blob(blob) = result else {
            panic!("a numeric function gives a stored numeric")
        };
        Decimal::from_blob(&blob).unwrap().to_string()
    }

    #[test]
    fn rounding_and_sign_are_those_of_postgres() {
        use NumericFunction::*;
        for (function, text, scale, expected) in [
            (Round, "2.5", None, "3"),
            (Round, "-2.5", None, "-3"),
            (Round, "1234.5678", Some(2), "1234.57"),
            (Round, "1234.5678", Some(-2), "1200"),
            (Round, "1.5", Some(3), "1.500"),
            (Truncate, "2.9", None, "2"),
            (Truncate, "-2.9", None, "-2"),
            (Truncate, "1234.5678", Some(3), "1234.567"),
            (Ceiling, "2.1", None, "3"),
            (Ceiling, "-2.1", None, "-2"),
            (Ceiling, "2", None, "2"),
            (Floor, "2.9", None, "2"),
            (Floor, "-2.1", None, "-3"),
            (Floor, "-2", None, "-2"),
            (Absolute, "-2.50", None, "2.50"),
            (Absolute, "-Infinity", None, "Infinity"),
            (Sign, "-2.5", None, "-1"),
            (Sign, "0.00", None, "0"),
            (Sign, "7", None, "1"),
            (Sign, "NaN", None, "NaN"),
            (Round, "NaN", None, "NaN"),
            (Ceiling, "Infinity", None, "Infinity"),
        ] {
            assert_eq!(run(function, text, scale), expected, "{function:?} {text}");
        }
    }
}
