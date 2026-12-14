//! `cash_in`, `cash_out`, `cash_recv` and `cash_send` of cash.c.

use super::Cash;
use crate::error::sqlstate_error;
use crate::pg_type::is_c_space;
use turso_core::Result;
use turso_pg_parser::sqlstate::{
    SQLSTATE_INVALID_BINARY_REPRESENTATION, SQLSTATE_INVALID_TEXT_REPRESENTATION,
    SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE, SQLSTATE_PROTOCOL_VIOLATION,
};

pub(super) const FRACTION_DIGITS: i32 = 2;
const DECIMAL_POINT: u8 = b'.';
const THOUSANDS_SEPARATOR: u8 = b',';
const GROUP_SIZE: i32 = 3;
const CURRENCY_SYMBOL: &[u8] = b"$";
const POSITIVE_SIGN: &[u8] = b"+";
const NEGATIVE_SIGN: &[u8] = b"-";

fn value_out_of_range(text: &str) -> turso_core::LimboError {
    sqlstate_error(
        SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
        format!("value \"{text}\" is out of range for type money"),
        None,
    )
}

fn skip_spaces(bytes: &[u8], mut index: usize) -> usize {
    while bytes.get(index).copied().is_some_and(is_c_space) {
        index += 1;
    }
    index
}

fn skip_prefix(bytes: &[u8], index: usize, prefix: &[u8]) -> usize {
    if bytes[index..].starts_with(prefix) {
        index + prefix.len()
    } else {
        index
    }
}

/// `cash_in`: reads `[$]###[,]###[.##]` with an optional sign, parentheses
/// for a negative amount, and a trailing sign or currency symbol.
pub(crate) fn cash_in(text: &str) -> Result<Cash> {
    let bytes = text.as_bytes();
    let mut index = skip_spaces(bytes, 0);
    index = skip_prefix(bytes, index, CURRENCY_SYMBOL);
    index = skip_spaces(bytes, index);

    let mut negative = false;
    if bytes[index..].starts_with(NEGATIVE_SIGN) {
        negative = true;
        index += NEGATIVE_SIGN.len();
    } else if bytes.get(index) == Some(&b'(') {
        negative = true;
        index += 1;
    } else if bytes[index..].starts_with(POSITIVE_SIGN) {
        index += POSITIVE_SIGN.len();
    }

    index = skip_spaces(bytes, index);
    index = skip_prefix(bytes, index, CURRENCY_SYMBOL);
    index = skip_spaces(bytes, index);

    let mut value: i64 = 0;
    let mut decimals = 0;
    let mut seen_point = false;
    while let Some(&byte) = bytes.get(index) {
        if byte.is_ascii_digit() && (!seen_point || decimals < FRACTION_DIGITS) {
            let digit = i64::from(byte - b'0');
            value = value
                .checked_mul(10)
                .and_then(|value| value.checked_sub(digit))
                .ok_or_else(|| value_out_of_range(text))?;
            if seen_point {
                decimals += 1;
            }
        } else if byte == DECIMAL_POINT && !seen_point {
            seen_point = true;
        } else if byte != THOUSANDS_SEPARATOR {
            break;
        }
        index += 1;
    }

    if bytes
        .get(index)
        .is_some_and(|byte| *byte >= b'5' && byte.is_ascii_digit())
    {
        value = value
            .checked_sub(1)
            .ok_or_else(|| value_out_of_range(text))?;
    }

    while decimals < FRACTION_DIGITS {
        value = value
            .checked_mul(10)
            .ok_or_else(|| value_out_of_range(text))?;
        decimals += 1;
    }

    while bytes.get(index).is_some_and(u8::is_ascii_digit) {
        index += 1;
    }

    while index < bytes.len() {
        if is_c_space(bytes[index]) || bytes[index] == b')' {
            index += 1;
        } else if bytes[index..].starts_with(NEGATIVE_SIGN) {
            negative = true;
            index += NEGATIVE_SIGN.len();
        } else if bytes[index..].starts_with(POSITIVE_SIGN) {
            index += POSITIVE_SIGN.len();
        } else if bytes[index..].starts_with(CURRENCY_SYMBOL) {
            index += CURRENCY_SYMBOL.len();
        } else {
            return Err(sqlstate_error(
                SQLSTATE_INVALID_TEXT_REPRESENTATION,
                format!("invalid input syntax for type money: \"{text}\""),
                None,
            ));
        }
    }

    if negative {
        Ok(value)
    } else {
        value.checked_neg().ok_or_else(|| value_out_of_range(text))
    }
}

/// `cash_out`: the amount with the currency symbol, groups of three digits
/// and two fraction digits, as `-$1,234.56`.
pub(crate) fn cash_out(cents: Cash) -> String {
    let mut remaining = cents.unsigned_abs();
    let mut reversed = Vec::new();
    let mut position = FRACTION_DIGITS;
    loop {
        if position == 0 {
            reversed.push(DECIMAL_POINT);
        } else if position < 0 && position % GROUP_SIZE == 0 {
            reversed.push(THOUSANDS_SEPARATOR);
        }
        reversed.push(b'0' + (remaining % 10) as u8);
        remaining /= 10;
        position -= 1;
        if remaining == 0 && position < 0 {
            break;
        }
    }
    let mut text = String::with_capacity(reversed.len() + 2);
    if cents < 0 {
        text.push_str(std::str::from_utf8(NEGATIVE_SIGN).expect("the sign is ASCII"));
    }
    text.push_str(std::str::from_utf8(CURRENCY_SYMBOL).expect("the symbol is ASCII"));
    text.extend(reversed.iter().rev().map(|byte| char::from(*byte)));
    text
}

/// `cash_recv`: the amount in the binary format, eight bytes in network order.
#[allow(dead_code)]
pub(crate) fn cash_recv(message: &[u8]) -> Result<Cash> {
    if message.len() < 8 {
        return Err(sqlstate_error(
            SQLSTATE_PROTOCOL_VIOLATION,
            "insufficient data left in message",
            None,
        ));
    }
    let bytes: [u8; 8] = message.try_into().map_err(|_| {
        sqlstate_error(
            SQLSTATE_INVALID_BINARY_REPRESENTATION,
            "incorrect binary data format",
            None,
        )
    })?;
    Ok(Cash::from_be_bytes(bytes))
}

/// `cash_send`: the amount in the binary format.
pub(crate) fn cash_send(amount: Cash) -> [u8; 8] {
    amount.to_be_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(text: &str) -> Result<Cash, String> {
        cash_in(text).map_err(|error| error.to_string())
    }

    #[test]
    fn input_reads_the_forms_of_cash_in() {
        assert_eq!(read("$1,234.56"), Ok(123_456));
        assert_eq!(read("  $ 12 "), Ok(1_200));
        assert_eq!(read("-$1.5"), Ok(-150));
        assert_eq!(read("($1.50)"), Ok(-150));
        assert_eq!(read("$1.50-"), Ok(-150));
        assert_eq!(read("+1"), Ok(100));
        assert_eq!(read("1.005"), Ok(101));
        assert_eq!(read("1.004"), Ok(100));
        assert_eq!(read(".5"), Ok(50));
    }

    #[test]
    fn input_refuses_text_and_overflow() {
        assert!(read("abc").unwrap_err().contains("invalid input syntax"));
        assert!(read("1x").unwrap_err().contains("invalid input syntax"));
        assert!(read("92233720368547758.08")
            .unwrap_err()
            .contains("out of range"));
        assert_eq!(read("92233720368547758.07"), Ok(i64::MAX));
        assert_eq!(read("-92233720368547758.08"), Ok(i64::MIN));
    }

    #[test]
    fn output_groups_the_digits() {
        assert_eq!(cash_out(0), "$0.00");
        assert_eq!(cash_out(5), "$0.05");
        assert_eq!(cash_out(123_456), "$1,234.56");
        assert_eq!(cash_out(-100_000_000), "-$1,000,000.00");
        assert_eq!(cash_out(i64::MIN), "-$92,233,720,368,547,758.08");
    }

    #[test]
    fn the_binary_format_is_eight_bytes_in_network_order() {
        assert_eq!(
            cash_send(-2),
            [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe]
        );
        assert_eq!(cash_recv(&cash_send(123_456)).unwrap(), 123_456);
        assert!(cash_recv(&[0; 7]).is_err());
        assert!(cash_recv(&[0; 9]).is_err());
    }
}
