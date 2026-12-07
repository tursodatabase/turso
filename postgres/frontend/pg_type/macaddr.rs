//! PostgreSQL's macaddr and macaddr8 types.

use super::{is_c_space, FormatName, RegisteredType};
use crate::error::sqlstate_error;
use turso_core::ast;
use turso_core::types::{Conversion, Order, StrictType, TextInput, TextOutput, Type};
use turso_core::{Result, Value};
use turso_pg_parser::sqlstate::{
    SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_INVALID_TEXT_REPRESENTATION,
    SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
};

/// A MAC address with 6 bytes (macaddr) or 8 bytes (macaddr8). A value is
/// stored as its bytes, which sort as the values do.
#[derive(Debug, Clone, Copy)]
pub(super) enum MacAddress {
    Six,
    Eight,
}

impl MacAddress {
    fn type_name(self) -> &'static str {
        match self {
            MacAddress::Six => "macaddr",
            MacAddress::Eight => "macaddr8",
        }
    }

    fn length(self) -> usize {
        match self {
            MacAddress::Six => 6,
            MacAddress::Eight => 8,
        }
    }

    fn read(self, text: &str) -> Result<Value> {
        match self {
            MacAddress::Six => macaddr_input(text),
            MacAddress::Eight => macaddr8_input(text),
        }
    }
}

impl Type for MacAddress {
    fn name(&self) -> &str {
        self.type_name()
    }

    fn params(&self) -> Vec<ast::TypeParam> {
        vec![ast::TypeParam {
            name: "value".to_string(),
            ty: Some("any".to_string()),
        }]
    }

    fn stored_as(&self) -> StrictType {
        StrictType::BLOB
    }

    fn input(&self) -> Option<TextInput> {
        let input: TextInput = match self {
            MacAddress::Six => |_, text| macaddr_input(text),
            MacAddress::Eight => |_, text| macaddr8_input(text),
        };
        Some(input)
    }

    fn output(&self) -> Option<TextOutput> {
        Some(TextOutput::from_fn(mac_address_output))
    }

    fn encode(&self) -> Option<Conversion> {
        Some(Conversion::Function(match self {
            MacAddress::Six => encode_macaddr,
            MacAddress::Eight => encode_macaddr8,
        }))
    }

    fn order(&self) -> Order {
        Order::Stored
    }
}

impl RegisteredType for MacAddress {
    fn format_name(&self) -> FormatName {
        FormatName::Plain(self.type_name())
    }
}

fn macaddr_input(text: &str) -> Result<Value> {
    let Some(octets) = scan_macaddr(text.as_bytes()) else {
        return Err(invalid_syntax("macaddr", text));
    };
    let mut bytes = [0u8; 6];
    for (byte, octet) in bytes.iter_mut().zip(octets) {
        *byte = u8::try_from(octet).map_err(|_| {
            sqlstate_error(
                SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
                format!("invalid octet value in \"macaddr\" value: \"{text}\""),
                None,
            )
        })?;
    }
    Ok(Value::from_slice(&bytes)?)
}

fn macaddr8_input(text: &str) -> Result<Value> {
    match scan_macaddr8(text.as_bytes()) {
        Some(bytes) => Ok(Value::from_slice(&bytes)?),
        None => Err(invalid_syntax("macaddr8", text)),
    }
}

/// Text is read with the INPUT, and the bytes of an address are stored as
/// they are.
fn encode_address(kind: MacAddress, value: &Value) -> Result<Value> {
    match value {
        Value::Null => Ok(Value::Null),
        Value::Text(text) => kind.read(text.as_str()),
        Value::Blob(bytes) if bytes.len() == kind.length() => Ok(value.clone()),
        other => Err(sqlstate_error(
            SQLSTATE_DATATYPE_MISMATCH,
            format!("the value {other} is not of type {}", kind.type_name()),
            None,
        )),
    }
}

fn encode_macaddr(value: &Value, _params: &[Value]) -> Result<Value> {
    encode_address(MacAddress::Six, value)
}

fn encode_macaddr8(value: &Value, _params: &[Value]) -> Result<Value> {
    encode_address(MacAddress::Eight, value)
}

/// The text `08:00:2b:01:02:03` of the bytes of a MAC address, as
/// macaddr_out and macaddr8_out write it.
pub(crate) fn mac_address_text(bytes: &[u8]) -> String {
    let groups: Vec<String> = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    groups.join(":")
}

fn mac_address_output(value: &Value) -> Result<String> {
    match value {
        Value::Blob(bytes) if matches!(bytes.len(), 6 | 8) => Ok(mac_address_text(bytes)),
        other => Err(sqlstate_error(
            SQLSTATE_DATATYPE_MISMATCH,
            format!("the value {other} is not a MAC address"),
            None,
        )),
    }
}

fn invalid_syntax(type_name: &str, text: &str) -> turso_core::LimboError {
    sqlstate_error(
        SQLSTATE_INVALID_TEXT_REPRESENTATION,
        format!("invalid input syntax for type {type_name}: \"{text}\""),
        None,
    )
}

fn hex_digit(byte: Option<&u8>) -> Option<u8> {
    byte.and_then(|byte| char::from(*byte).to_digit(16))
        .map(|digit| digit as u8)
}

/// One way macaddr_in of PostgreSQL calls sscanf: the width of each `%x`, how
/// many `%x` are in each group, and the byte between groups.
struct ScanFormat {
    width: Option<usize>,
    groups: &'static [usize],
    separator: u8,
}

const MACADDR_FORMATS: [ScanFormat; 7] = [
    ScanFormat {
        width: None,
        groups: &[1, 1, 1, 1, 1, 1],
        separator: b':',
    },
    ScanFormat {
        width: None,
        groups: &[1, 1, 1, 1, 1, 1],
        separator: b'-',
    },
    ScanFormat {
        width: Some(2),
        groups: &[3, 3],
        separator: b':',
    },
    ScanFormat {
        width: Some(2),
        groups: &[3, 3],
        separator: b'-',
    },
    ScanFormat {
        width: Some(2),
        groups: &[2, 2, 2],
        separator: b'.',
    },
    ScanFormat {
        width: Some(2),
        groups: &[2, 2, 2],
        separator: b'-',
    },
    ScanFormat {
        width: Some(2),
        groups: &[6],
        separator: 0,
    },
];

/// The six numbers that the first of the formats of macaddr_in reads, which
/// are not yet checked to be bytes.
fn scan_macaddr(input: &[u8]) -> Option<[i32; 6]> {
    MACADDR_FORMATS
        .iter()
        .find_map(|format| scan_format(format, input))
}

fn scan_format(format: &ScanFormat, input: &[u8]) -> Option<[i32; 6]> {
    let mut position = 0;
    let mut values = [0; 6];
    let mut read = 0;
    for (index, count) in format.groups.iter().enumerate() {
        if index > 0 {
            if input.get(position) != Some(&format.separator) {
                return None;
            }
            position += 1;
        }
        for _ in 0..*count {
            values[read] = scan_hex(input, &mut position, format.width)?;
            read += 1;
        }
    }
    while input.get(position).is_some_and(|byte| is_c_space(*byte)) {
        position += 1;
    }
    (position == input.len()).then_some(values)
}

/// What `%x` or `%2x` of sscanf reads: white space, an optional sign, an
/// optional `0x`, and hex digits, within the width. The value wraps as a C
/// `unsigned int` stored in an `int` does.
fn scan_hex(input: &[u8], position: &mut usize, width: Option<usize>) -> Option<i32> {
    while input.get(*position).is_some_and(|byte| is_c_space(*byte)) {
        *position += 1;
    }
    let mut left = width.unwrap_or(usize::MAX);
    let mut negative = false;
    if left > 0 {
        if let Some(sign @ (b'+' | b'-')) = input.get(*position) {
            negative = *sign == b'-';
            *position += 1;
            left -= 1;
        }
    }
    if left >= 2
        && input.get(*position) == Some(&b'0')
        && matches!(input.get(*position + 1), Some(b'x' | b'X'))
    {
        *position += 2;
        left -= 2;
    }
    let mut digits = 0;
    let mut magnitude: u64 = 0;
    while left > 0 {
        let Some(digit) = hex_digit(input.get(*position)) else {
            break;
        };
        magnitude = magnitude
            .checked_mul(16)
            .and_then(|magnitude| magnitude.checked_add(u64::from(digit)))
            .unwrap_or(u64::MAX);
        *position += 1;
        left -= 1;
        digits += 1;
    }
    if digits == 0 {
        return None;
    }
    let value = if negative {
        magnitude.wrapping_neg()
    } else {
        magnitude
    };
    Some(value as u32 as i32)
}

/// The 8 bytes of a macaddr8, as macaddr8_in reads them: pairs of hex digits,
/// with one kind of separator after any pair, and 6 bytes get `ff:fe` after
/// the third. After the last pair, one more separator and one more byte, or
/// white space, are ignored.
fn scan_macaddr8(input: &[u8]) -> Option<[u8; 8]> {
    let mut position = 0;
    while input.get(position).is_some_and(|byte| is_c_space(*byte)) {
        position += 1;
    }
    let mut octets = Vec::with_capacity(8);
    let mut separator = None;
    while let (Some(high), Some(low)) = (
        hex_digit(input.get(position)),
        hex_digit(input.get(position + 1)),
    ) {
        if octets.len() == 8 {
            return None;
        }
        octets.push(high << 4 | low);
        position += 2;
        if let Some(found @ (b':' | b'-' | b'.')) = input.get(position) {
            if *separator.get_or_insert(*found) != *found {
                return None;
            }
            position += 1;
        }
    }
    let rest = &input[position..];
    if rest.len() > 1 && !rest.iter().all(|byte| is_c_space(*byte)) {
        return None;
    }
    match octets.as_slice() {
        [a, b, c, d, e, f, g, h] => Some([*a, *b, *c, *d, *e, *f, *g, *h]),
        [a, b, c, d, e, f] => Some([*a, *b, *c, 0xff, 0xfe, *d, *e, *f]),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(value: Result<Value>) -> String {
        match value {
            Ok(value) => mac_address_output(&value).unwrap(),
            Err(error) => error.to_string(),
        }
    }

    #[test]
    fn macaddr_reads_the_forms_of_postgresql() {
        for input in [
            "08:00:2b:01:02:03",
            "08-00-2b-01-02-03",
            "08002b:010203",
            "08002b-010203",
            "0800.2b01.0203",
            "0800-2b01-0203",
            "08002b010203",
            "08002B010203",
            " 08:00:2b:01:02:03 ",
            "8:0:2b:1:2:3",
            "08 00 2b 01 02 03",
            "0x8:0:2b:1:2:3",
            "+8:0:2b:1:2:3",
        ] {
            assert_eq!(text(macaddr_input(input)), "08:00:2b:01:02:03", "{input}");
        }
        assert_eq!(text(macaddr_input("08002b01020")), "08:00:2b:01:02:00");
        assert_eq!(
            text(macaddr_input("100000000:0:0:0:0:0")),
            "00:00:00:00:00:00"
        );
    }

    #[test]
    fn macaddr_refuses_what_postgresql_refuses() {
        for input in [
            "",
            "x",
            "08:00:2b:01:02",
            "08:00:2b:01:02:03:04",
            "08:00:2b:01:02:03x",
            "08:00:2b-01:02:03",
            "08.00.2b.01.02.03",
            "08:00:2b:01:02:03:",
            "08:00:2b:01:02:0g",
            "08002b0102030",
        ] {
            assert_eq!(
                text(macaddr_input(input)),
                format!("invalid input syntax for type macaddr: \"{input}\""),
                "{input}"
            );
        }
        for input in ["100:0:0:0:0:0", "-1:0:0:0:0:0", "00800:2b:01:02:03:04"] {
            assert_eq!(
                text(macaddr_input(input)),
                format!("invalid octet value in \"macaddr\" value: \"{input}\""),
                "{input}"
            );
        }
    }

    #[test]
    fn macaddr8_reads_the_forms_of_postgresql() {
        for input in [
            "08:00:2b:01:02:03:04:05",
            "08-00-2b-01-02-03-04-05",
            "08002b:0102030405",
            "08002b-0102030405",
            "0800.2b01.0203.0405",
            "0800-2b01-0203-0405",
            "08002b01:02030405",
            "08002b0102030405",
            "08002B0102030405",
            "  08:00:2b:01:02:03:04:05 ",
            "0800:2b:01:020304:05",
            "08:00:2b:01:02:03:04:05x",
            "08:00:2b:01:02:03:04:05:",
            "08:00:2b:01:02:03:04:05:0",
        ] {
            assert_eq!(
                text(macaddr8_input(input)),
                "08:00:2b:01:02:03:04:05",
                "{input}"
            );
        }
        for input in [
            "08002b010203",
            "08:00:2b:01:02:03",
            "08002b0102030",
            "08002b:010203x",
        ] {
            assert_eq!(
                text(macaddr8_input(input)),
                "08:00:2b:ff:fe:01:02:03",
                "{input}"
            );
        }
    }

    #[test]
    fn macaddr8_refuses_what_postgresql_refuses() {
        for input in [
            "",
            "x",
            "08",
            "8:0:2b:1:2:3:4:5",
            "08:00:2b:01:02:03:04",
            "08:00:2b:01:02:03:04:05:06",
            "08:00:2b-01:02:03:04:05",
            "08:00:2b:01:02:03:04:05-",
            "0800 2b01 0203 0405",
            "08:00:2b:01:02:03:04:05 x",
            "08002b0102030405zz",
            "08002b010203040",
            "0x08002b010203",
        ] {
            assert_eq!(
                text(macaddr8_input(input)),
                format!("invalid input syntax for type macaddr8: \"{input}\""),
                "{input}"
            );
        }
    }

    #[test]
    fn a_value_is_stored_as_its_bytes() {
        let six = Value::from_slice(&[0x08, 0x00, 0x2b, 0x01, 0x02, 0x03]).unwrap();
        assert_eq!(macaddr_input("08-00-2B-01-02-03").unwrap(), six);
        let eight = Value::from_slice(&[0x08, 0x00, 0x2b, 0xff, 0xfe, 0x01, 0x02, 0x03]).unwrap();
        assert_eq!(macaddr8_input("08002b010203").unwrap(), eight);
    }

    #[test]
    fn encode_reads_text_and_keeps_the_bytes_of_an_address() {
        let six = Value::from_slice(&[0x08, 0x00, 0x2b, 0x01, 0x02, 0x03]).unwrap();
        assert_eq!(
            encode_macaddr(&Value::from_text("08002b010203".to_owned()), &[]).unwrap(),
            six
        );
        assert_eq!(encode_macaddr(&six, &[]).unwrap(), six);
        assert!(encode_macaddr8(&six, &[]).is_err());
        assert!(encode_macaddr(&Value::from_i64(5), &[]).is_err());
        assert_eq!(encode_macaddr(&Value::Null, &[]).unwrap(), Value::Null);
    }

    #[test]
    fn output_writes_the_canonical_text_of_the_bytes() {
        let eight = Value::from_slice(&[0x08, 0x00, 0x2b, 0xff, 0xfe, 0x01, 0x02, 0x03]).unwrap();
        assert_eq!(
            mac_address_output(&eight).unwrap(),
            "08:00:2b:ff:fe:01:02:03"
        );
        assert!(mac_address_output(&Value::from_slice(&[1, 2, 3]).unwrap()).is_err());
        assert!(mac_address_output(&Value::from_text("08:00:2b:01:02:03".to_owned())).is_err());
    }
}
