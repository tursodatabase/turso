//! The value of the `numeric` type, its text form and its stored form. The
//! code follows PostgreSQL's numeric.c (see licenses/postgres-license.md).

use std::cmp::Ordering;
use std::fmt::{self, Write};

use crate::alloc::TursoVecExt;
use crate::{LimboError, Numeric, Value, ValueBlob};

pub(super) const NBASE: i32 = 10_000;
pub(super) const DEC_DIGITS: i32 = 4;
pub(super) const DSCALE_MAX: i32 = 16_383;
const WEIGHT_MAX: i32 = i16::MAX as i32;
const WEIGHT_MIN: i32 = i16::MIN as i32;

const BLOB_VERSION: u8 = 0x02;
const BLOB_HEADER_LEN: usize = 6;

/// The class of a numeric value. The number of each class is the class byte
/// of the stored form, and the classes sort in the order of their numbers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub(super) enum Sign {
    NegativeInfinity = 0,
    Negative = 1,
    /// Zero is positive.
    Positive = 2,
    PositiveInfinity = 3,
    NaN = 4,
}

/// An exact decimal number, `NaN`, `Infinity` or `-Infinity`, compared by value.
#[derive(Debug, Clone)]
pub struct Decimal {
    pub(super) sign: Sign,
    /// The power of 10000 of the first digit.
    pub(super) weight: i32,
    /// The number of decimal digits that the text form shows after the point.
    pub(super) dscale: i32,
    /// Base-10000 digits, with no zero digit at either end.
    pub(super) digits: Vec<i16>,
}

impl std::str::FromStr for Decimal {
    type Err = LimboError;

    /// Reads a finite number, such as `-1.50`, `1e2`, `0xff` or `1_000`.
    fn from_str(text: &str) -> crate::Result<Self> {
        Self::parse(text, false)
    }
}

impl Decimal {
    /// Reads the text of a number. With `allow_special`, also `NaN`,
    /// `Infinity` and `-Infinity`.
    pub(crate) fn parse(text: &str, allow_special: bool) -> crate::Result<Self> {
        let invalid = || LimboError::InvalidTextRepresentation(text.to_string());
        let bytes = text.as_bytes();
        let start = skip_spaces(bytes, 0);
        let (sign, mut pos) = match bytes.get(start) {
            Some(b'+') => (Sign::Positive, start + 1),
            Some(b'-') => (Sign::Negative, start + 1),
            _ => (Sign::Positive, start),
        };
        let first = bytes.get(pos).copied();
        let value = if first.is_some_and(|c| c.is_ascii_digit() || c == b'.') {
            let base = match (first, bytes.get(pos + 1)) {
                (Some(b'0'), Some(b'x' | b'X')) => 16,
                (Some(b'0'), Some(b'o' | b'O')) => 8,
                (Some(b'0'), Some(b'b' | b'B')) => 2,
                _ => 10,
            };
            let parsed = if base == 10 {
                parse_decimal(bytes, pos)
            } else {
                parse_non_decimal_integer(bytes, pos + 2, base)
            };
            let (mut value, end) = parsed.map_err(|error| match error {
                ParseError::InvalidSyntax => invalid(),
                ParseError::OutOfRange => numeric_overflow(),
            })?;
            pos = end;
            if !value.digits.is_empty() {
                value.sign = sign;
            }
            value
        } else if !allow_special {
            return Err(invalid());
        } else if starts_with_ignore_case(&bytes[start..], b"nan") {
            pos = start + 3;
            Self::special(Sign::NaN)
        } else {
            let word = [b"infinity".as_slice(), b"inf"]
                .into_iter()
                .find(|word| starts_with_ignore_case(&bytes[pos..], word))
                .ok_or_else(invalid)?;
            pos += word.len();
            Self::special(match sign {
                Sign::Negative => Sign::NegativeInfinity,
                _ => Sign::PositiveInfinity,
            })
        };
        if skip_spaces(bytes, pos) != bytes.len() {
            return Err(invalid());
        }
        value.checked()
    }
}

impl fmt::Display for Decimal {
    /// Writes the text that PostgreSQL's numeric type writes: all the digits,
    /// with `dscale` digits after the point and no exponent.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.sign {
            Sign::NaN => return f.write_str("NaN"),
            Sign::PositiveInfinity => return f.write_str("Infinity"),
            Sign::NegativeInfinity => return f.write_str("-Infinity"),
            Sign::Negative => f.write_char('-')?,
            Sign::Positive => {}
        }
        let digit = |position: i32| {
            usize::try_from(position)
                .ok()
                .and_then(|position| self.digits.get(position))
                .copied()
                .unwrap_or(0)
        };
        let mut position = if self.weight < 0 {
            f.write_char('0')?;
            self.weight + 1
        } else {
            write!(f, "{}", digit(0))?;
            for position in 1..=self.weight {
                f.write_str(decimal_group(digit(position), &mut [0; 4]))?;
            }
            self.weight + 1
        };
        if self.dscale > 0 {
            f.write_char('.')?;
            let mut remaining = self.dscale as usize;
            while remaining > 0 {
                let shown = remaining.min(DEC_DIGITS as usize);
                f.write_str(&decimal_group(digit(position), &mut [0; 4])[..shown])?;
                remaining -= shown;
                position += 1;
            }
        }
        Ok(())
    }
}

/// The four decimal digits of a base-10000 digit, written into `buffer`.
fn decimal_group(digit: i16, buffer: &mut [u8; 4]) -> &str {
    let mut rest = digit;
    for byte in buffer.iter_mut().rev() {
        *byte = b'0' + (rest % 10) as u8;
        rest /= 10;
    }
    std::str::from_utf8(buffer).expect("decimal digits are ASCII")
}

impl PartialEq for Decimal {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Decimal {}

impl PartialOrd for Decimal {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Decimal {
    fn cmp(&self, other: &Self) -> Ordering {
        self.sign.cmp(&other.sign).then_with(|| match self.sign {
            Sign::Positive => self.cmp_abs(other),
            Sign::Negative => other.cmp_abs(self),
            _ => Ordering::Equal,
        })
    }
}

impl Decimal {
    /// The numeric value of an integer, a real, text such as `1.5`, or a
    /// stored numeric. With `postgres`, text may be `NaN` or an infinity, and a
    /// blob is a stored numeric.
    pub(crate) fn from_value_with(value: &Value, postgres: bool) -> crate::Result<Self> {
        let (allow_special, stored_form) = (postgres, postgres);
        match value {
            Value::Numeric(Numeric::Integer(i)) => Ok(Self::from_i64(*i)),
            Value::Numeric(Numeric::Float(f)) => Self::from_f64(f64::from(*f)),
            Value::Text(text) => Self::parse(text.as_str(), allow_special),
            Value::Blob(blob) if stored_form => Self::from_blob(blob),
            Value::Blob(_) => Err(LimboError::Constraint(
                "invalid input syntax for type numeric: a blob is not a number".to_string(),
            )),
            Value::Null => unreachable!("the caller handles NULL"),
        }
    }

    pub(super) fn zero() -> Self {
        Self {
            sign: Sign::Positive,
            weight: 0,
            dscale: 0,
            digits: Vec::new(),
        }
    }

    pub(super) fn special(sign: Sign) -> Self {
        assert!(sign.is_special());
        Self {
            sign,
            ..Self::zero()
        }
    }

    pub(super) fn from_f64(value: f64) -> crate::Result<Self> {
        value.to_string().parse()
    }

    pub(super) fn from_i64(value: i64) -> Self {
        let mut rest = value.unsigned_abs();
        let mut digits = Vec::new();
        while rest > 0 {
            digits.push((rest % NBASE as u64) as i16);
            rest /= NBASE as u64;
        }
        digits.reverse();
        let mut decimal = Self {
            sign: if value < 0 {
                Sign::Negative
            } else {
                Sign::Positive
            },
            weight: digits.len() as i32 - 1,
            dscale: 0,
            digits,
        };
        decimal.strip();
        decimal
    }

    /// Compares the absolute values of two finite numbers.
    pub(super) fn cmp_abs(&self, other: &Self) -> Ordering {
        match (self.digits.is_empty(), other.digits.is_empty()) {
            (true, true) => Ordering::Equal,
            (true, false) => Ordering::Less,
            (false, true) => Ordering::Greater,
            (false, false) => self
                .weight
                .cmp(&other.weight)
                .then_with(|| self.digits.cmp(&other.digits)),
        }
    }

    /// The value, or an error when it has more digits than the stored form
    /// holds.
    pub(super) fn checked(mut self) -> crate::Result<Self> {
        if self.sign.is_special() {
            return Ok(self);
        }
        self.strip();
        if !(WEIGHT_MIN..=WEIGHT_MAX).contains(&self.weight)
            || !(0..=DSCALE_MAX).contains(&self.dscale)
        {
            return Err(numeric_overflow());
        }
        Ok(self)
    }

    /// Removes zero digits at both ends. Zero has no digits, weight 0 and a
    /// positive sign.
    pub(super) fn strip(&mut self) {
        let leading = self.digits.iter().take_while(|digit| **digit == 0).count();
        self.digits.drain(..leading);
        self.weight -= leading as i32;
        while self.digits.last() == Some(&0) {
            self.digits.pop();
        }
        if self.digits.is_empty() {
            self.sign = Sign::Positive;
            self.weight = 0;
        }
    }

    /// The stored form: the version byte 2, the class byte, the weight as a
    /// big-endian i16, the dscale as a big-endian u16, then each digit as a
    /// big-endian u16.
    pub(crate) fn to_blob(&self) -> ValueBlob {
        let weight = i16::try_from(self.weight).expect("a checked numeric has an i16 weight");
        let dscale = u16::try_from(self.dscale).expect("a checked numeric has a u16 dscale");
        let mut blob =
            <ValueBlob as TursoVecExt<u8>>::with_capacity(BLOB_HEADER_LEN + self.digits.len() * 2);
        blob.push(BLOB_VERSION);
        blob.push(self.sign as u8);
        blob.extend_from_slice(&weight.to_be_bytes());
        blob.extend_from_slice(&dscale.to_be_bytes());
        for digit in &self.digits {
            blob.extend_from_slice(&(*digit as u16).to_be_bytes());
        }
        blob
    }

    pub(crate) fn from_blob(blob: &[u8]) -> crate::Result<Self> {
        let stored = StoredNumeric::parse(blob)?;
        Ok(Self {
            sign: stored.sign,
            weight: i32::from(stored.weight),
            dscale: i32::from(stored.dscale),
            digits: stored.digits().map(|digit| digit as i16).collect(),
        })
    }
}

/// A stored numeric, read in place.
#[derive(Clone, Copy)]
pub(super) struct StoredNumeric<'a> {
    pub(super) sign: Sign,
    pub(super) weight: i16,
    pub(super) dscale: u16,
    /// The digits, each a big-endian u16, with no zero digit at either end.
    pub(super) digit_bytes: &'a [u8],
}

impl<'a> StoredNumeric<'a> {
    /// Fails for a blob that [`Decimal::to_blob`] cannot have written.
    pub(super) fn parse(blob: &'a [u8]) -> crate::Result<Self> {
        let invalid =
            |reason: &str| LimboError::Constraint(format!("invalid numeric blob: {reason}"));
        let Some(version) = blob.first() else {
            return Err(invalid("too short"));
        };
        if *version != BLOB_VERSION {
            return Err(LimboError::Corrupt(format!(
                "unsupported numeric blob version: {version}"
            )));
        }
        if blob.len() < BLOB_HEADER_LEN {
            return Err(invalid("too short"));
        }
        let sign = Sign::from_class_byte(blob[1]).ok_or_else(|| invalid("unknown class"))?;
        let stored = Self {
            sign,
            weight: i16::from_be_bytes([blob[2], blob[3]]),
            dscale: u16::from_be_bytes([blob[4], blob[5]]),
            digit_bytes: &blob[BLOB_HEADER_LEN..],
        };
        if stored.digit_bytes.len() % 2 != 0 {
            return Err(invalid("odd digit length"));
        }
        let no_digits = stored.digit_bytes.is_empty();
        if sign.is_special() && (!no_digits || stored.weight != 0 || stored.dscale != 0) {
            return Err(invalid("a special value has digits"));
        }
        if i32::from(stored.dscale) > DSCALE_MAX {
            return Err(invalid("scale out of range"));
        }
        if no_digits && (stored.weight != 0 || sign == Sign::Negative) {
            return Err(invalid("zero is not in its one form"));
        }
        if stored.digits().any(|digit| i32::from(digit) >= NBASE) {
            return Err(invalid("digit out of range"));
        }
        if stored.digits().next() == Some(0) || stored.digits().next_back() == Some(0) {
            return Err(invalid("zero digit at an end"));
        }
        if let Some(last) = stored.digits().next_back() {
            let trailing_zeros = match last {
                digit if digit % 1000 == 0 => 3,
                digit if digit % 100 == 0 => 2,
                digit if digit % 10 == 0 => 1,
                _ => 0,
            };
            let digit_count = (stored.digit_bytes.len() / 2) as i32;
            let fraction_digits =
                (digit_count - i32::from(stored.weight) - 1) * DEC_DIGITS - trailing_zeros;
            if fraction_digits > i32::from(stored.dscale) {
                return Err(invalid("more fraction digits than the scale"));
            }
        }
        Ok(stored)
    }

    pub(super) fn digits(&self) -> impl DoubleEndedIterator<Item = u16> + 'a {
        self.digit_bytes
            .chunks_exact(2)
            .map(|pair| u16::from_be_bytes([pair[0], pair[1]]))
    }
}

impl Sign {
    fn from_class_byte(byte: u8) -> Option<Self> {
        Some(match byte {
            0 => Self::NegativeInfinity,
            1 => Self::Negative,
            2 => Self::Positive,
            3 => Self::PositiveInfinity,
            4 => Self::NaN,
            _ => return None,
        })
    }

    pub(super) fn is_special(self) -> bool {
        !matches!(self, Self::Negative | Self::Positive)
    }
}

pub(super) fn numeric_overflow() -> LimboError {
    LimboError::NumberOutOfRange("value overflows numeric format".to_string())
}

enum ParseError {
    InvalidSyntax,
    OutOfRange,
}

/// Reads an unsigned decimal number that starts at `pos`, such as `1_000.50`
/// or `.5e-3`. Returns the number and the position after it.
fn parse_decimal(bytes: &[u8], mut pos: usize) -> Result<(Decimal, usize), ParseError> {
    let is_digit_at = |pos: usize| bytes.get(pos).is_some_and(u8::is_ascii_digit);
    let mut have_point = false;
    if bytes.get(pos) == Some(&b'.') {
        have_point = true;
        pos += 1;
    }
    if !is_digit_at(pos) {
        return Err(ParseError::InvalidSyntax);
    }
    // Zeros at both ends line the decimal digits up with the base-10000 digits.
    let mut decimal_digits = vec![0u8; DEC_DIGITS as usize];
    let mut dweight: i64 = -1;
    let mut dscale: i64 = 0;
    loop {
        match bytes.get(pos) {
            Some(digit) if digit.is_ascii_digit() => {
                decimal_digits.push(digit - b'0');
                pos += 1;
                if have_point {
                    dscale += 1;
                } else {
                    dweight += 1;
                }
            }
            Some(b'.') => {
                if have_point || bytes.get(pos + 1) == Some(&b'_') {
                    return Err(ParseError::InvalidSyntax);
                }
                have_point = true;
                pos += 1;
            }
            Some(b'_') => {
                pos += 1;
                if !is_digit_at(pos) {
                    return Err(ParseError::InvalidSyntax);
                }
            }
            _ => break,
        }
    }
    let digit_count = decimal_digits.len() as i64 - i64::from(DEC_DIGITS);
    decimal_digits.extend_from_slice(&[0; DEC_DIGITS as usize - 1]);

    if matches!(bytes.get(pos), Some(b'e' | b'E')) {
        pos += 1;
        let negative = match bytes.get(pos) {
            Some(b'+') => {
                pos += 1;
                false
            }
            Some(b'-') => {
                pos += 1;
                true
            }
            _ => false,
        };
        if !is_digit_at(pos) {
            return Err(ParseError::InvalidSyntax);
        }
        let mut exponent: i64 = 0;
        loop {
            match bytes.get(pos) {
                Some(digit) if digit.is_ascii_digit() => {
                    exponent = exponent * 10 + i64::from(digit - b'0');
                    pos += 1;
                    if exponent > i64::from(i32::MAX / 2) {
                        return Err(ParseError::OutOfRange);
                    }
                }
                Some(b'_') => {
                    pos += 1;
                    if !is_digit_at(pos) {
                        return Err(ParseError::InvalidSyntax);
                    }
                }
                _ => break,
            }
        }
        if negative {
            exponent = -exponent;
        }
        dweight += exponent;
        dscale = (dscale - exponent).max(0);
    }

    let group = i64::from(DEC_DIGITS);
    let weight = if dweight >= 0 {
        (dweight + group) / group - 1
    } else {
        -((-dweight - 1) / group + 1)
    };
    let offset = (weight + 1) * group - (dweight + 1);
    let ndigits = (digit_count + offset + group - 1) / group;
    let first = (group - offset) as usize;
    let digits = decimal_digits[first..]
        .chunks_exact(DEC_DIGITS as usize)
        .take(ndigits as usize)
        .map(|group| {
            group
                .iter()
                .fold(0i16, |digit, decimal| digit * 10 + i16::from(*decimal))
        })
        .collect();
    let mut value = Decimal {
        sign: Sign::Positive,
        weight: i32::try_from(weight).map_err(|_| ParseError::OutOfRange)?,
        dscale: i32::try_from(dscale).map_err(|_| ParseError::OutOfRange)?,
        digits,
    };
    value.strip();
    Ok((value, pos))
}

/// Reads an unsigned integer in base 2, 8 or 16 that starts at `pos`, after
/// its `0b`, `0o` or `0x`. Returns the number and the position after it.
fn parse_non_decimal_integer(
    bytes: &[u8],
    mut pos: usize,
    base: u32,
) -> Result<(Decimal, usize), ParseError> {
    let digit_at = |pos: usize| bytes.get(pos).and_then(|c| char::from(*c).to_digit(base));
    let first_digit = pos;
    let mut digits_least_first: Vec<u16> = Vec::new();
    let mut pending: u64 = 0;
    let mut pending_scale: u64 = 1;
    loop {
        if let Some(digit) = digit_at(pos) {
            if pending_scale > u64::MAX / u64::from(base) {
                multiply_and_add(&mut digits_least_first, pending_scale, pending);
                if digits_least_first.len() as i32 > WEIGHT_MAX + 1 {
                    return Err(ParseError::OutOfRange);
                }
                pending = 0;
                pending_scale = 1;
            }
            pending = pending * u64::from(base) + u64::from(digit);
            pending_scale *= u64::from(base);
            pos += 1;
        } else if bytes.get(pos) == Some(&b'_') {
            pos += 1;
            if digit_at(pos).is_none() {
                return Err(ParseError::InvalidSyntax);
            }
        } else {
            break;
        }
    }
    if pos == first_digit {
        return Err(ParseError::InvalidSyntax);
    }
    multiply_and_add(&mut digits_least_first, pending_scale, pending);
    if digits_least_first.len() as i32 > WEIGHT_MAX + 1 {
        return Err(ParseError::OutOfRange);
    }
    let mut value = Decimal {
        sign: Sign::Positive,
        weight: digits_least_first.len() as i32 - 1,
        dscale: 0,
        digits: digits_least_first
            .iter()
            .rev()
            .map(|digit| *digit as i16)
            .collect(),
    };
    value.strip();
    Ok((value, pos))
}

/// Sets the base-10000 number in `digits_least_first` to itself times `factor`
/// plus `addend`.
fn multiply_and_add(digits_least_first: &mut Vec<u16>, factor: u64, addend: u64) {
    let digits = digits_least_first;
    let mut carry = u128::from(addend);
    for digit in digits.iter_mut() {
        carry += u128::from(*digit) * u128::from(factor);
        *digit = (carry % NBASE as u128) as u16;
        carry /= NBASE as u128;
    }
    while carry > 0 {
        digits.push((carry % NBASE as u128) as u16);
        carry /= NBASE as u128;
    }
}

/// The position of the first byte at or after `pos` that C's isspace() does
/// not match.
fn skip_spaces(bytes: &[u8], pos: usize) -> usize {
    bytes[pos..]
        .iter()
        .position(|c| !matches!(c, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c))
        .map_or(bytes.len(), |offset| pos + offset)
}

fn starts_with_ignore_case(bytes: &[u8], word: &[u8]) -> bool {
    bytes
        .get(..word.len())
        .is_some_and(|start| start.eq_ignore_ascii_case(word))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn decimal(text: &str) -> Decimal {
        Decimal::parse(text, true).unwrap()
    }

    #[test]
    fn text_is_read_and_written_as_postgres_does() {
        for (input, output) in [
            ("0", "0"),
            ("-0", "0"),
            ("0.000", "0.000"),
            ("-0.00", "0.00"),
            ("1", "1"),
            ("-1", "-1"),
            ("10000", "10000"),
            ("100000000", "100000000"),
            ("12345678.9", "12345678.9"),
            ("0.0001", "0.0001"),
            ("0.00001", "0.00001"),
            (".5", "0.5"),
            ("5.", "5"),
            ("-.5e1", "-5"),
            ("1e5", "100000"),
            ("1E-5", "0.00001"),
            ("1.5e+3", "1500"),
            ("0e5", "0"),
            ("1_000.5_5", "1000.55"),
            ("  12.50  ", "12.50"),
            ("\t\n12.50\r\x0b\x0c", "12.50"),
            ("00012.3400", "12.3400"),
            ("0x_ff", "255"),
            ("-0X10", "-16"),
            ("0o17", "15"),
            ("0b101", "5"),
            (
                "0xffffffffffffffffffffffffffffffff",
                "340282366920938463463374607431768211455",
            ),
            ("NaN", "NaN"),
            (" nan ", "NaN"),
            ("-inf", "-Infinity"),
            ("+Infinity", "Infinity"),
            ("INF", "Infinity"),
            ("9999.9999", "9999.9999"),
            ("10000.0001", "10000.0001"),
            (
                "123456789012345678901234567890.123456789012345678901234567890",
                "123456789012345678901234567890.123456789012345678901234567890",
            ),
        ] {
            assert_eq!(decimal(input).to_string(), output, "{input:?}");
        }
    }

    #[test]
    fn text_that_postgres_refuses_is_refused() {
        for input in [
            "abc", "", " ", "1e", "1.2.3", "1_", "_1", "1._5", "+-5", "-nan", "+nan", "nanx",
            "infinit", "1 2", "0x", "0xg", "0b2", "--1", ".", "e5", "1__0", "0x__1",
        ] {
            let error = Decimal::parse(input, true).unwrap_err();
            assert!(
                matches!(&error, LimboError::InvalidTextRepresentation(text) if text == input),
                "{input:?}: {error:?}"
            );
        }
    }

    #[test]
    fn nan_and_infinity_are_read_only_when_allowed() {
        for input in [
            "NaN",
            " nan ",
            "Infinity",
            "-Infinity",
            "inf",
            "+inf",
            "-INF",
        ] {
            assert!(Decimal::parse(input, true).is_ok(), "{input:?}");
            for error in [
                Decimal::from_str(input).unwrap_err(),
                Decimal::from_value_with(&Value::from_text(input), false).unwrap_err(),
            ] {
                assert!(
                    matches!(&error, LimboError::InvalidTextRepresentation(text) if text == input),
                    "{input:?}: {error:?}"
                );
            }
        }
        for (real, text) in [(f64::INFINITY, "inf"), (f64::NEG_INFINITY, "-inf")] {
            let error = Decimal::from_value_with(&Value::from_f64(real), false).unwrap_err();
            assert_eq!(
                error.to_string(),
                format!("invalid input syntax for type numeric: \"{text}\"")
            );
        }
    }

    #[test]
    fn text_has_the_limits_of_postgres() {
        assert_eq!(
            decimal("1e131071").to_string(),
            format!("1{}", "0".repeat(131_071))
        );
        assert_eq!(
            decimal("1e-16383").to_string(),
            format!("0.{}1", "0".repeat(16_382))
        );
        assert!(Decimal::from_str(&format!("0.{}1", "0".repeat(16_382))).is_ok());
        for input in [
            "1e131072".to_string(),
            "1e-16384".to_string(),
            "1e1073741824".to_string(),
            format!("0.{}1", "0".repeat(16_383)),
            format!("0x{}", "f".repeat(110_000)),
        ] {
            let error = Decimal::from_str(&input).unwrap_err();
            assert_eq!(error.to_string(), "value overflows numeric format");
            assert!(matches!(error, LimboError::NumberOutOfRange(_)));
        }
    }

    #[test]
    fn decimals_compare_by_value() {
        assert_eq!(decimal("1.5"), decimal("1.50"));
        assert_eq!(decimal("1e2"), decimal("100"));
        assert_eq!(decimal("-0"), decimal("0"));
        assert_eq!(decimal("0.1"), decimal("1e-1"));
        assert_ne!(
            decimal("12345678901234567890"),
            decimal("12345678901234567891")
        );
        assert_ne!(decimal("0.1"), decimal("0.10000000000000001"));
        assert!(decimal("1e131071") > decimal("1e-16383"));
        let ascending = [
            "-Infinity",
            "-1e131071",
            "-10000",
            "-9999.5",
            "-2",
            "-1.5",
            "-0.0001",
            "-1e-16383",
            "0",
            "1e-16383",
            "0.0001",
            "0.00011",
            "1.5",
            "2",
            "9999.5",
            "10000",
            "1e131071",
            "Infinity",
            "NaN",
        ];
        for (i, left) in ascending.iter().enumerate() {
            for (j, right) in ascending.iter().enumerate() {
                assert_eq!(
                    decimal(left).cmp(&decimal(right)),
                    i.cmp(&j),
                    "{left} {right}"
                );
            }
        }
    }

    #[test]
    fn integers_become_decimals() {
        for value in [
            0,
            1,
            -1,
            9999,
            10000,
            -10000,
            123_456_789,
            i64::MAX,
            i64::MIN,
        ] {
            assert_eq!(Decimal::from_i64(value).to_string(), value.to_string());
            assert_eq!(Decimal::from_i64(value), decimal(&value.to_string()));
        }
    }

    #[test]
    fn stored_form_is_the_documented_one() {
        for (text, blob) in [
            ("0", vec![2, 2, 0, 0, 0, 0]),
            ("0.00", vec![2, 2, 0, 0, 0, 2]),
            ("1", vec![2, 2, 0, 0, 0, 0, 0, 1]),
            ("-1.50", vec![2, 1, 0, 0, 0, 2, 0, 1, 0x13, 0x88]),
            ("10000", vec![2, 2, 0, 1, 0, 0, 0, 1]),
            ("0.0001", vec![2, 2, 0xff, 0xff, 0, 4, 0, 1]),
            (
                "12345678.9",
                vec![2, 2, 0, 1, 0, 1, 0x04, 0xd2, 0x16, 0x2e, 0x23, 0x28],
            ),
            ("NaN", vec![2, 4, 0, 0, 0, 0]),
            ("Infinity", vec![2, 3, 0, 0, 0, 0]),
            ("-Infinity", vec![2, 0, 0, 0, 0, 0]),
        ] {
            let value = decimal(text);
            assert_eq!(value.to_blob().to_vec(), blob, "{text}");
            let read = Decimal::from_blob(&blob).unwrap();
            assert_eq!(read.to_string(), text);
        }
    }

    #[test]
    fn stored_form_round_trips() {
        for text in [
            "0",
            "0.000",
            "-987.654",
            "123.45",
            "1e131071",
            "1e-16383",
            "-0.000100",
            "12345678901234567890123456789012345678901234567890.99",
        ] {
            let value = decimal(text);
            let read = Decimal::from_blob(&value.to_blob()).unwrap();
            assert_eq!(read.to_string(), value.to_string());
        }
    }

    #[test]
    fn a_blob_that_is_not_a_stored_numeric_is_refused() {
        let version_1 = [1, 0, 2, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0x39, 0x30, 0, 0];
        assert_eq!(
            Decimal::from_blob(&version_1).unwrap_err().to_string(),
            "Corrupt database: unsupported numeric blob version: 1"
        );
        for blob in [
            vec![],
            vec![2],
            vec![2, 2, 0, 0, 0],
            vec![2, 5, 0, 0, 0, 0],
            vec![2, 2, 0, 0, 0, 0, 1],
            vec![2, 4, 0, 0, 0, 0, 0, 1],
            vec![2, 3, 0, 1, 0, 0],
            vec![2, 2, 0, 0, 0x40, 0],
            vec![2, 2, 0, 1, 0, 0],
            vec![2, 1, 0, 0, 0, 0],
            vec![2, 2, 0, 0, 0, 0, 0x27, 0x10],
            vec![2, 2, 0, 0, 0, 0, 0, 0, 0, 1],
            vec![2, 2, 0, 0, 0, 0, 0, 1, 0, 0],
            vec![2, 2, 0, 0, 0, 0, 0, 1, 0x13, 0x88],
            vec![2, 2, 0xff, 0xff, 0, 3, 0, 1],
        ] {
            let error = Decimal::from_blob(&blob).unwrap_err().to_string();
            assert!(
                error.starts_with("invalid numeric blob"),
                "{blob:?}: {error}"
            );
        }
    }

    #[quickcheck_macros::quickcheck]
    fn reading_a_blob_never_panics(blob: Vec<u8>) -> bool {
        let _ = Decimal::from_blob(&blob);
        true
    }

    #[quickcheck_macros::quickcheck]
    fn text_round_trips_through_the_stored_form(
        unscaled: i64,
        scale: u8,
        negative_exponent: bool,
    ) -> bool {
        let exponent = i32::from(scale % 60) * if negative_exponent { -1 } else { 1 };
        let value = decimal(&format!("{unscaled}e{exponent}"));
        let read = Decimal::from_blob(&value.to_blob()).unwrap();
        read.to_string() == value.to_string() && decimal(&value.to_string()) == value
    }
}
