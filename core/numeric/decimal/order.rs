//! The total order of the `numeric` type: NULL, numbers by value with NaN
//! last, other text by bytes, other blobs by bytes.

use std::cmp::Ordering;
use std::hash::{Hash, Hasher};

use super::value::{Decimal, Sign, StoredNumeric};
use crate::{Numeric, ValueRef};

pub fn numeric_compare(left: ValueRef, right: ValueRef) -> Ordering {
    NumericSortKey::of(left, false).cmp(&NumericSortKey::of(right, false))
}

/// [numeric_compare] for the two sides of a comparison operator, such as
/// `n = 'abc'`. A text may be `NaN` or an infinity. A text that is not a
/// number, or a blob that is not a stored numeric, is an error.
pub fn numeric_compare_operands(left: ValueRef, right: ValueRef) -> crate::Result<Ordering> {
    compare_operands(left, right, true)
}

fn compare_operands(
    left: ValueRef,
    right: ValueRef,
    special_values: bool,
) -> crate::Result<Ordering> {
    let (left, right) = (
        NumericSortKey::of(left, special_values),
        NumericSortKey::of(right, special_values),
    );
    left.check_is_number(special_values)?;
    right.check_is_number(special_values)?;
    Ok(left.cmp(&right))
}

/// Fails for a numeric that a version before the base-10000 form stored.
pub fn numeric_check_stored(value: ValueRef) -> crate::Result<()> {
    match value {
        ValueRef::Blob(blob) if is_version_1(blob) => StoredNumeric::parse(blob).map(|_| ()),
        _ => Ok(()),
    }
}

/// Hashes `value` so that values `numeric_compare` finds equal hash alike.
pub fn numeric_hash<H: Hasher>(value: ValueRef, state: &mut H) {
    let key = NumericSortKey::of(value, false);
    key.rank().hash(state);
    match &key {
        NumericSortKey::Null => {}
        NumericSortKey::Stored(_) | NumericSortKey::Converted(_) => {
            let number = key.number().expect("the key is a number");
            (number.sign as u8).hash(state);
            number.weight.hash(state);
            number.digit_bytes.hash(state);
        }
        NumericSortKey::Text(text) => text.hash(state),
        NumericSortKey::Blob(blob) => blob.hash(state),
    }
}

/// Where a value falls in the numeric type's order.
enum NumericSortKey<'a> {
    Null,
    Stored(StoredNumeric<'a>),
    Converted(Converted),
    Text(&'a str),
    Blob(&'a [u8]),
}

impl<'a> NumericSortKey<'a> {
    fn of(value: ValueRef<'a>, special_values: bool) -> Self {
        match value {
            ValueRef::Null => Self::Null,
            ValueRef::Numeric(Numeric::Integer(i)) => {
                Self::Converted(Converted::of(&Decimal::from_i64(i)))
            }
            ValueRef::Numeric(Numeric::Float(f)) => {
                let real = f64::from(f);
                let number = if real.is_nan() {
                    Decimal::special(Sign::NaN)
                } else if real == f64::INFINITY {
                    Decimal::special(Sign::PositiveInfinity)
                } else if real == f64::NEG_INFINITY {
                    Decimal::special(Sign::NegativeInfinity)
                } else {
                    Decimal::from_f64(real).expect("a finite real is within the limits of numeric")
                };
                Self::Converted(Converted::of(&number))
            }
            ValueRef::Text(text) => {
                let text = text.as_str();
                match Decimal::parse(text, special_values) {
                    Ok(number) => Self::Converted(Converted::of(&number)),
                    Err(_) => Self::Text(text),
                }
            }
            ValueRef::Blob(blob) => match StoredNumeric::parse(blob) {
                Ok(stored) => Self::Stored(stored),
                Err(_) => Self::Blob(blob),
            },
        }
    }

    /// The error reading the value as a numeric gives, if it is not one.
    fn check_is_number(&self, special_values: bool) -> crate::Result<()> {
        match self {
            Self::Text(text) => {
                Decimal::parse(text, special_values)?;
                unreachable!("a text that reads as a numeric is a number")
            }
            Self::Blob(blob) => {
                StoredNumeric::parse(blob)?;
                unreachable!("a blob that reads as a numeric is a number")
            }
            _ => Ok(()),
        }
    }

    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Text(left), Self::Text(right)) => left.cmp(right),
            (Self::Blob(left), Self::Blob(right)) => left.cmp(right),
            _ => match (self.number(), other.number()) {
                (Some(left), Some(right)) => compare_numbers(left, right),
                _ => self.rank().cmp(&other.rank()),
            },
        }
    }

    fn number(&self) -> Option<Number<'_>> {
        match self {
            Self::Stored(stored) => Some(Number {
                sign: stored.sign,
                weight: stored.weight,
                digit_bytes: stored.digit_bytes,
            }),
            Self::Converted(converted) => Some(Number {
                sign: converted.sign,
                weight: converted.weight,
                digit_bytes: &converted.digit_bytes,
            }),
            _ => None,
        }
    }

    fn rank(&self) -> u8 {
        match self {
            Self::Null => 0,
            Self::Stored(_) | Self::Converted(_) => 1,
            Self::Text(_) => 2,
            Self::Blob(_) => 3,
        }
    }
}

/// Whether `blob` has the layout of version 1: the version byte, a sign byte,
/// an i64 scale, a u32 count of limbs and that many u32 limbs.
fn is_version_1(blob: &[u8]) -> bool {
    const HEADER_LEN: usize = 14;
    blob.len() >= HEADER_LEN
        && blob[0] == 1
        && blob[1] <= 1
        && u32::from_le_bytes([blob[10], blob[11], blob[12], blob[13]]) as usize
            == (blob.len() - HEADER_LEN) / 4
        && (blob.len() - HEADER_LEN) % 4 == 0
}

/// A number that is not a stored numeric, with its digits as the stored form
/// has them.
struct Converted {
    sign: Sign,
    weight: i16,
    digit_bytes: Vec<u8>,
}

impl Converted {
    fn of(number: &Decimal) -> Self {
        Self {
            sign: number.sign,
            weight: i16::try_from(number.weight).expect("a checked numeric has an i16 weight"),
            digit_bytes: number
                .digits
                .iter()
                .flat_map(|digit| (*digit as u16).to_be_bytes())
                .collect(),
        }
    }
}

/// The parts of a number that decide its place: the display scale is not one.
#[derive(Clone, Copy)]
struct Number<'a> {
    sign: Sign,
    weight: i16,
    digit_bytes: &'a [u8],
}

fn compare_numbers(left: Number, right: Number) -> Ordering {
    left.sign.cmp(&right.sign).then_with(|| match left.sign {
        Sign::Positive => compare_magnitudes(left, right),
        Sign::Negative => compare_magnitudes(right, left),
        _ => Ordering::Equal,
    })
}

fn compare_magnitudes(left: Number, right: Number) -> Ordering {
    match (left.digit_bytes.is_empty(), right.digit_bytes.is_empty()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Less,
        (false, true) => Ordering::Greater,
        (false, false) => left
            .weight
            .cmp(&right.weight)
            .then_with(|| left.digit_bytes.cmp(right.digit_bytes)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::AsValueRef;
    use crate::Value;

    fn stored(text: &str) -> Value {
        Value::from_blob(Decimal::parse(text, true).unwrap().to_blob())
    }

    /// Groups of equal values, in the numeric type's order.
    fn ordered_groups() -> Vec<Vec<Value>> {
        vec![
            vec![Value::Null],
            vec![Value::from_f64(f64::NEG_INFINITY), stored("-Infinity")],
            vec![Value::from_text("-1e131071"), stored("-1e131071")],
            vec![Value::from_i64(-10000), stored("-10000.0")],
            vec![stored("-9999.5")],
            vec![Value::from_i64(-2), stored("-2")],
            vec![
                Value::from_text("-1.5"),
                Value::from_f64(-1.5),
                stored("-1.50"),
            ],
            vec![Value::from_text("-1e-16383"), stored("-1e-16383")],
            vec![
                Value::from_i64(0),
                Value::from_f64(-0.0),
                Value::from_text("0.000"),
                Value::from_text("-0"),
                stored("0"),
                stored("0.00"),
            ],
            vec![Value::from_text("1e-16383"), stored("1e-16383")],
            vec![stored("0.0001")],
            vec![stored("0.00011")],
            vec![
                Value::from_text("1.5"),
                Value::from_text("1.50"),
                Value::from_text(" 15e-1\n"),
                Value::from_f64(1.5),
                stored("1.5"),
                stored("1.500"),
            ],
            vec![Value::from_f64(2.5), stored("2.5")],
            vec![Value::from_text("10"), Value::from_i64(10), stored("10")],
            vec![stored("9999.5")],
            vec![stored("10000"), Value::from_text("1e4")],
            vec![stored("10000.0001")],
            vec![Value::from_text("1e131071"), stored("1e131071")],
            vec![Value::from_f64(f64::INFINITY), stored("inf")],
            vec![stored("NaN")],
            vec![Value::from_text("1e131072")],
            vec![Value::from_text("abc")],
            vec![Value::from_text("abd")],
            vec![Value::from_blob(crate::alloc::vec![0x00])],
            vec![Value::from_blob(crate::alloc::vec![0x01, 0x00])],
            vec![Value::from_blob(crate::alloc::vec![
                0x02, 0x02, 0, 0, 0, 0, 0, 0
            ])],
        ]
    }

    #[test]
    fn numeric_compare_orders_every_kind_of_value() {
        let groups = ordered_groups();
        for (i, left_group) in groups.iter().enumerate() {
            for (j, right_group) in groups.iter().enumerate() {
                for left in left_group {
                    for right in right_group {
                        assert_eq!(
                            numeric_compare(left.as_value_ref(), right.as_value_ref()),
                            i.cmp(&j),
                            "{left:?} vs {right:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn equal_values_hash_alike() {
        for group in ordered_groups() {
            for value in &group {
                assert_eq!(hash_of(value), hash_of(&group[0]), "{value:?}");
            }
        }
        assert_ne!(hash_of(&stored("1.5")), hash_of(&stored("-1.5")));
        assert_ne!(hash_of(&stored("1")), hash_of(&stored("10000")));
    }

    #[test]
    fn an_operand_that_is_not_a_number_is_an_error() {
        let one = stored("1");
        let compare = |value: &Value| {
            numeric_compare_operands(one.as_value_ref(), value.as_value_ref())
                .map_err(|error| error.to_string())
        };
        assert_eq!(compare(&Value::from_text("1.0")), Ok(Ordering::Equal));
        assert_eq!(compare(&Value::from_f64(f64::INFINITY)), Ok(Ordering::Less));
        assert_eq!(compare(&stored("NaN")), Ok(Ordering::Less));
        assert_eq!(compare(&Value::from_text("NaN")), Ok(Ordering::Less));
        assert_eq!(compare(&Value::Null), Ok(Ordering::Greater));
        assert_eq!(
            compare(&Value::from_text("abc")),
            Err("invalid input syntax for type numeric: \"abc\"".to_string())
        );
        assert_eq!(
            compare(&Value::from_text("1e131072")),
            Err("value overflows numeric format".to_string())
        );
        assert_eq!(
            compare(&Value::from_blob(crate::alloc::vec![0x01, 0x00])),
            Err("Corrupt database: unsupported numeric blob version: 1".to_string())
        );
    }

    #[test]
    fn a_stored_numeric_of_version_1_fails_the_check() {
        let one_point_five =
            crate::alloc::vec![1, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 15, 0, 0, 0];
        let zero = crate::alloc::vec![1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        for blob in [one_point_five, zero] {
            let error = numeric_check_stored(Value::from_blob(blob).as_value_ref()).unwrap_err();
            assert!(matches!(&error, crate::LimboError::Corrupt(_)), "{error:?}");
            assert_eq!(
                error.to_string(),
                "Corrupt database: unsupported numeric blob version: 1"
            );
        }
        for value in [
            Value::Null,
            Value::from_text("abc"),
            Value::from_i64(1),
            stored("1.5"),
            stored("NaN"),
            Value::from_blob(crate::alloc::vec![1, 0]),
            Value::from_blob(crate::alloc::vec![
                1, 0, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 15, 0, 0, 0
            ]),
            Value::from_blob(crate::alloc::vec![0xff; 18]),
        ] {
            assert!(
                numeric_check_stored(value.as_value_ref()).is_ok(),
                "{value:?}"
            );
        }
    }

    fn hash_of(value: &Value) -> u64 {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        numeric_hash(value.as_value_ref(), &mut hasher);
        hasher.finish()
    }
}
