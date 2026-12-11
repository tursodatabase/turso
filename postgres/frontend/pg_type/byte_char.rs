//! PostgreSQL's `"char"` type: one byte, stored as a number from 0 to 255 so
//! that a stored value sorts as the bytes do.

use super::{type_param, FormatName, RegisteredType};
use crate::error::sqlstate_error;
use turso_core::ast;
use turso_core::types::{Conversion, Order, TextInput, TextOutput, Type};
use turso_core::{Numeric, Result, Value};
use turso_pg_parser::sqlstate::{SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE};

/// The type of one byte of text, which PostgreSQL's catalogs use for the
/// codes of its enumerations, such as `relkind`.
#[derive(Debug)]
pub(super) struct ByteChar;

impl Type for ByteChar {
    fn name(&self) -> &str {
        "char"
    }

    fn params(&self) -> Vec<ast::TypeParam> {
        vec![type_param("value", "any")]
    }

    fn base(&self) -> &str {
        "integer"
    }

    fn input(&self) -> Option<TextInput> {
        Some(|_, text| Ok(Value::from_i64(i64::from(char_input(text)))))
    }

    fn output(&self) -> Option<TextOutput> {
        Some(TextOutput::from_fn(char_output))
    }

    fn encode(&self) -> Option<Conversion> {
        Some(Conversion::Function(encode_char))
    }

    fn order(&self) -> Order {
        Order::Stored
    }
}

impl RegisteredType for ByteChar {
    fn format_name(&self) -> FormatName {
        FormatName::Plain("\"char\"")
    }
}

/// The byte that `text` is, as `charin` reads it: the number of a backslash
/// and three octal digits, otherwise the first byte, and 0 for no text.
pub(crate) fn char_input(text: &str) -> u8 {
    let bytes = text.as_bytes();
    if let [b'\\', first, second, third] = bytes {
        if [first, second, third]
            .iter()
            .all(|digit| (b'0'..=b'7').contains(*digit))
        {
            let number = u32::from(first - b'0') * 64
                + u32::from(second - b'0') * 8
                + u32::from(third - b'0');
            return (number & 0xff) as u8;
        }
    }
    bytes.first().copied().unwrap_or(0)
}

/// The text of a byte, as `charout` writes it: nothing for 0, the character
/// for an ASCII byte and a backslash with three octal digits for any other.
pub(crate) fn char_text(byte: u8) -> String {
    match byte {
        0 => String::new(),
        1..=127 => char::from(byte).to_string(),
        _ => format!("\\{byte:03o}"),
    }
}

/// The byte that a stored value holds, `None` when it is not a number from 0
/// to 255.
fn stored_byte(value: &Value) -> Option<u8> {
    match value {
        Value::Numeric(Numeric::Integer(number)) => u8::try_from(*number).ok(),
        _ => None,
    }
}

fn char_output(value: &Value) -> Result<String> {
    stored_byte(value)
        .map(char_text)
        .ok_or_else(|| not_a_char(value))
}

/// Text is read with the INPUT, and a number is the stored form.
fn encode_char(value: &Value, _params: &[Value]) -> Result<Value> {
    match value {
        Value::Null => Ok(Value::Null),
        Value::Text(text) => Ok(Value::from_i64(i64::from(char_input(text.as_str())))),
        Value::Numeric(Numeric::Integer(_)) if stored_byte(value).is_some() => Ok(value.clone()),
        other => Err(not_a_char(other)),
    }
}

fn not_a_char(value: &Value) -> turso_core::LimboError {
    sqlstate_error(
        SQLSTATE_DATATYPE_MISMATCH,
        format!("the value {value} is not of type \"char\""),
        None,
    )
}

/// The stored form of the number `number` that a cast of an int4 to `"char"`
/// gives: the byte of a number from -128 to 127.
pub(crate) fn char_from_int4(number: i64) -> Result<Value> {
    i8::try_from(number)
        .map(|byte| Value::from_i64(i64::from(byte as u8)))
        .map_err(|_| {
            sqlstate_error(
                SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
                "\"char\" out of range".to_string(),
                None,
            )
        })
}

/// The int4 that a cast of a stored `"char"` gives: the byte as a number
/// from -128 to 127.
pub(crate) fn char_to_int4(value: &Value) -> Result<Value> {
    match stored_byte(value) {
        Some(byte) => Ok(Value::from_i64(i64::from(byte as i8))),
        None => Ok(value.clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_is_read_as_charin_reads_it() {
        assert_eq!(char_input("a"), b'a');
        assert_eq!(char_input("ab"), b'a');
        assert_eq!(char_input(""), 0);
        assert_eq!(char_input("\\101"), b'A');
        assert_eq!(char_input("\\377"), 255);
        assert_eq!(char_input("\\400"), 0);
        assert_eq!(char_input("\\18a"), b'\\');
        assert_eq!(char_input("\\1011"), b'\\');
        assert_eq!(char_input("é"), 0xc3);
    }

    #[test]
    fn a_byte_is_written_as_charout_writes_it() {
        assert_eq!(char_text(0), "");
        assert_eq!(char_text(b'a'), "a");
        assert_eq!(char_text(0xc3), "\\303");
        assert_eq!(char_text(255), "\\377");
    }

    #[test]
    fn an_int4_casts_to_a_byte_between_minus_128_and_127() {
        assert_eq!(char_from_int4(65).unwrap(), Value::from_i64(65));
        assert_eq!(char_from_int4(-1).unwrap(), Value::from_i64(255));
        assert!(char_from_int4(128).is_err());
        assert!(char_from_int4(-129).is_err());
        assert_eq!(
            char_to_int4(&Value::from_i64(255)).unwrap(),
            Value::from_i64(-1)
        );
    }
}
