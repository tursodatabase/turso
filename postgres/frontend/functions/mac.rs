//! Ports of `src/backend/utils/adt/mac.c`: the functions of `macaddr`.
//!
//! # The stored form
//!
//! A `macaddr` is a blob of 6 bytes: the bytes of the address, the first
//! byte first (the fields `a` to `f` of the C struct `macaddr`).
//! [get_macaddr] reads it and [macaddr] writes it.
//!
//! Not here:
//! - `macaddr_sortsupport`: sort support. The engine orders values with
//!   `macaddr_cmp`.

use std::cmp::Ordering;

use turso_core::{Result, Value};

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{
    ereport, ERRCODE_INVALID_TEXT_REPRESENTATION, ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
};
use crate::functions::hashfn::{hash_any, hash_any_extended};
use crate::functions::numutils::isspace;
use crate::functions::pqformat::Message;
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![
    macaddr_in,
    macaddr_out,
    macaddr_recv,
    macaddr_send,
    macaddr_cmp,
    macaddr_lt,
    macaddr_le,
    macaddr_eq,
    macaddr_ge,
    macaddr_gt,
    macaddr_ne,
    hashmacaddr,
    hashmacaddrextended,
    macaddr_not,
    macaddr_and,
    macaddr_or,
    macaddr_trunc,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// The count of bytes of a `macaddr`.
const MACADDR_LEN: usize = 6;

/// `DatumGetMacaddrP`.
pub(super) fn get_macaddr(value: &Value) -> &[u8; MACADDR_LEN] {
    match value {
        Value::Blob(blob) => blob
            .as_slice()
            .try_into()
            .unwrap_or_else(|_| panic!("{blob:?} is not a macaddr datum")),
        other => panic!("{other:?} is not a macaddr datum"),
    }
}

/// `MacaddrPGetDatum`.
pub(super) fn macaddr(addr: [u8; MACADDR_LEN]) -> Value {
    datum::blob(addr.to_vec())
}

/// The seven forms that `macaddr_in` accepts, in the order in which it
/// tries them. Each is one `sscanf` format of the C function: six `%x` (or
/// `%2x` when the width is 2), with a separator after some of the first
/// five.
const FORMATS: [Format; 7] = [
    // "%x:%x:%x:%x:%x:%x%1s"
    Format::new(None, [Some(b':'); 5]),
    // "%x-%x-%x-%x-%x-%x%1s"
    Format::new(None, [Some(b'-'); 5]),
    // "%2x%2x%2x:%2x%2x%2x%1s"
    Format::new(Some(2), [None, None, Some(b':'), None, None]),
    // "%2x%2x%2x-%2x%2x%2x%1s"
    Format::new(Some(2), [None, None, Some(b'-'), None, None]),
    // "%2x%2x.%2x%2x.%2x%2x%1s"
    Format::new(Some(2), [None, Some(b'.'), None, Some(b'.'), None]),
    // "%2x%2x-%2x%2x-%2x%2x%1s"
    Format::new(Some(2), [None, Some(b'-'), None, Some(b'-'), None]),
    // "%2x%2x%2x%2x%2x%2x%1s"
    Format::new(Some(2), [None; 5]),
];

/// The MAC address reader. Accepts several common notations.
fn macaddr_in(call: &Call<'_>) -> Result<Value> {
    let str = call.cstring(0);
    let fields = FORMATS
        .iter()
        .find_map(|format| format.scan(str.as_bytes()));
    let Some(fields) = fields else {
        return Err(ereport(
            ERRCODE_INVALID_TEXT_REPRESENTATION,
            format!("invalid input syntax for type macaddr: \"{str}\""),
        ));
    };
    let mut result = [0u8; MACADDR_LEN];
    for (byte, field) in result.iter_mut().zip(fields) {
        *byte = u8::try_from(field).map_err(|_| {
            ereport(
                ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
                format!("invalid octet value in \"macaddr\" value: \"{str}\""),
            )
        })?;
    }
    Ok(macaddr(result))
}

/// The MAC address output function. Fixed format.
fn macaddr_out(call: &Call<'_>) -> Result<Value> {
    let [a, b, c, d, e, f] = *get_macaddr(call.datum(0));
    Ok(datum::cstring(format!(
        "{a:02x}:{b:02x}:{c:02x}:{d:02x}:{e:02x}:{f:02x}"
    )))
}

/// Converts the external binary format to `macaddr`: the six bytes, the
/// first byte first.
fn macaddr_recv(call: &Call<'_>) -> Result<Value> {
    let mut buf = Message::new(call.bytea(0));
    let mut addr = [0u8; MACADDR_LEN];
    for byte in &mut addr {
        *byte = buf.pq_getmsgbyte()?;
    }
    Ok(macaddr(addr))
}

fn macaddr_send(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(get_macaddr(call.datum(0)).to_vec()))
}

fn macaddr_cmp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(macaddr_cmp_internal(call) as i32))
}

fn macaddr_lt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(macaddr_cmp_internal(call).is_lt()))
}

fn macaddr_le(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(macaddr_cmp_internal(call).is_le()))
}

fn macaddr_eq(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(macaddr_cmp_internal(call).is_eq()))
}

fn macaddr_ge(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(macaddr_cmp_internal(call).is_ge()))
}

fn macaddr_gt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(macaddr_cmp_internal(call).is_gt()))
}

fn macaddr_ne(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(macaddr_cmp_internal(call).is_ne()))
}

/// The support function for hash indexes on `macaddr`.
fn hashmacaddr(call: &Call<'_>) -> Result<Value> {
    Ok(hash_any(get_macaddr(call.datum(0))))
}

fn hashmacaddrextended(call: &Call<'_>) -> Result<Value> {
    Ok(hash_any_extended(get_macaddr(call.datum(0)), call.int64(1)))
}

fn macaddr_not(call: &Call<'_>) -> Result<Value> {
    Ok(macaddr(get_macaddr(call.datum(0)).map(|byte| !byte)))
}

fn macaddr_and(call: &Call<'_>) -> Result<Value> {
    let addr1 = get_macaddr(call.datum(0));
    let addr2 = get_macaddr(call.datum(1));
    Ok(macaddr(std::array::from_fn(|i| addr1[i] & addr2[i])))
}

fn macaddr_or(call: &Call<'_>) -> Result<Value> {
    let addr1 = get_macaddr(call.datum(0));
    let addr2 = get_macaddr(call.datum(1));
    Ok(macaddr(std::array::from_fn(|i| addr1[i] | addr2[i])))
}

/// Keeps the first three bytes, which name the manufacturer, so that a
/// comparison can be of manufacturers.
fn macaddr_trunc(call: &Call<'_>) -> Result<Value> {
    let [a, b, c, ..] = *get_macaddr(call.datum(0));
    Ok(macaddr([a, b, c, 0, 0, 0]))
}

/// `macaddr_cmp_internal` on the two arguments of `call`. The C function
/// compares the first three bytes as a number, then the last three. That is
/// the order of the bytes.
fn macaddr_cmp_internal(call: &Call<'_>) -> Ordering {
    get_macaddr(call.datum(0)).cmp(get_macaddr(call.datum(1)))
}

/// One `sscanf` format of `macaddr_in`.
struct Format {
    /// The field width of each `%x`: None for `%x`, 2 for `%2x`.
    width: Option<u32>,
    /// The character that the format has after each of the first five
    /// conversions, if any.
    separators: [Option<u8>; 5],
}

impl Format {
    const fn new(width: Option<u32>, separators: [Option<u8>; 5]) -> Self {
        Self { width, separators }
    }

    /// `sscanf(str, format, &a, &b, &c, &d, &e, &f, junk)`: the six
    /// integers when the result of `sscanf` is 6, or None. The result is 6
    /// when each `%x` converts a number and the last directive, `%1s`,
    /// finds nothing: only spaces follow the sixth number.
    fn scan(&self, str: &[u8]) -> Option<[i32; MACADDR_LEN]> {
        let mut pos = 0;
        let mut fields = [0i32; MACADDR_LEN];
        for (n, field) in fields.iter_mut().enumerate() {
            *field = scan_hex(str, &mut pos, self.width)?;
            // A character of the format that is not a space matches that
            // character only: no spaces are skipped before it.
            if let Some(separator) = self.separators.get(n).copied().flatten() {
                if str.get(pos) != Some(&separator) {
                    return None;
                }
                pos += 1;
            }
        }
        str[pos..]
            .iter()
            .all(|&byte| isspace(byte))
            .then_some(fields)
    }
}

/// The directive `%x` of `sscanf`, with a field width when `width` is not
/// None: reads a hexadecimal number at `pos`, moves `pos` after it, and
/// gives the value that C stores in the `int`. None when no number is
/// there (a matching failure or the end of the input).
///
/// The C standard leaves part of this to the C library. This is what the
/// GNU C library does, which is what a PostgreSQL on Linux does:
/// - Spaces before the number are skipped.
/// - A sign can stand before the digits. A negative number is stored as
///   the `unsigned int` that C converts it to, so `-0` is 0 and every other
///   negative number is not an octet.
/// - `0x` or `0X` before the digits is skipped, also when no digit follows.
///   The number is then 0.
/// - The sign and the prefix count for the field width.
/// - The digits are converted as `strtoul` does, to 64 bits, and the low 32
///   bits are stored. A number that 64 bits cannot hold is `ULONG_MAX`,
///   which is stored as -1.
// FIXME(pg-libc): PostgreSQL calls `sscanf` of the C library of its
// platform, and the libraries differ in the cases above (a number of more
// than 32 bits, `0x` with no digit). This hand-codes the GNU C library. No
// PostgreSQL facility replaces it: the rule is the platform's.
fn scan_hex(str: &[u8], pos: &mut usize, width: Option<u32>) -> Option<i32> {
    // The byte at `pos`, or None for the end of the input.
    let at = |pos: usize| str.get(pos).copied();
    // None is a field with no limit.
    let mut width = width;
    let consume = |pos: &mut usize, width: &mut Option<u32>| {
        *pos += 1;
        if let Some(width) = width {
            *width -= 1;
        }
    };
    while at(*pos).is_some_and(isspace) {
        *pos += 1;
    }
    at(*pos)?;

    let mut negative = false;
    if let Some(sign @ (b'-' | b'+')) = at(*pos) {
        negative = sign == b'-';
        consume(pos, &mut width);
    }
    // The count of digits that the conversion has, with the zero of a
    // prefix.
    let mut digits = 0;
    // None after an overflow of 64 bits.
    let mut value = Some(0u64);
    if width != Some(0) && at(*pos) == Some(b'0') {
        digits += 1;
        consume(pos, &mut width);
        if width != Some(0) && matches!(at(*pos), Some(b'x' | b'X')) {
            consume(pos, &mut width);
        }
    }
    while width != Some(0) {
        let Some(digit) = at(*pos).and_then(|byte| char::from(byte).to_digit(16)) else {
            break;
        };
        value = value
            .and_then(|value| value.checked_mul(16))
            .and_then(|value| value.checked_add(u64::from(digit)));
        digits += 1;
        consume(pos, &mut width);
    }
    if digits == 0 {
        return None;
    }
    let value = match value {
        None => u64::MAX,
        Some(value) if negative => value.wrapping_neg(),
        Some(value) => value,
    };
    Some(value as u32 as i32)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::functions::tests::{error_of, i, int32, run};

    fn mac(text: &str) -> Value {
        run("macaddr_in", &[datum::cstring(text)])
    }

    fn out(value: Value) -> String {
        datum::get_text(&run("macaddr_out", &[value])).to_string()
    }

    fn in_out(text: &str) -> String {
        out(mac(text))
    }

    fn in_error(text: &str) -> (&'static str, String) {
        error_of("macaddr_in", &[datum::cstring(text)])
    }

    #[test]
    fn input_accepts_seven_notations() {
        for text in [
            "08:00:2b:01:02:03",
            "08-00-2b-01-02-03",
            "08002b:010203",
            "08002b-010203",
            "0800.2b01.0203",
            "0800-2b01-0203",
            "08002b010203",
            "8:0:2b:1:2:3",
            "08:00:2B:01:02:03",
            " 08:00:2b:01:02:03 ",
            "08: 00:2b:01:02:03",
            "+8:+0:2b:1:2:3",
            "0x08:0x00:2b:01:02:03",
        ] {
            assert_eq!(in_out(text), "08:00:2b:01:02:03", "{text:?}");
        }
    }

    #[test]
    fn input_follows_sscanf_of_the_gnu_c_library() {
        // The low 32 bits of a long number are the octet.
        assert_eq!(in_out("100000001:2:3:4:5:6"), "01:02:03:04:05:06");
        assert_eq!(in_out("-0:1:2:3:4:5"), "00:01:02:03:04:05");
        // `0x` with no digit is 0.
        assert_eq!(in_out("0x:0x00:2b:01:02:03"), "00:00:2b:01:02:03");
        // `0x` is a whole field of the width 2.
        assert_eq!(in_out("0x802b:010203"), "00:80:2b:01:02:03");
        // The last field can have one digit.
        assert_eq!(in_out("08002b:01020"), "08:00:2b:01:02:00");
    }

    #[test]
    fn input_errors() {
        for text in [
            "0800:2b01:0203",
            "08:00:2b:01:02:03:04",
            "08:00:2b:01:02:03x",
            "08:00:2b:01:02",
            "0x8002b010203",
            "8 :0:2b:1:2:3",
            "08002b:0102030",
            "",
            "not even close",
        ] {
            assert_eq!(
                in_error(text),
                (
                    "22P02",
                    format!("invalid input syntax for type macaddr: \"{text}\"")
                ),
            );
        }
        for text in [
            "-1:1:2:3:4:5",
            "100:0:2b:1:2:3",
            "ffffffffffffffff01:0:2b:1:2:3",
            "fffffffffffffffff01:0:2b:1:2:3",
            "08:00:2b:01:02:100",
        ] {
            assert_eq!(
                in_error(text),
                (
                    "22003",
                    format!("invalid octet value in \"macaddr\" value: \"{text}\"")
                ),
            );
        }
    }

    #[test]
    fn comparison_is_of_the_bytes_in_order() {
        let cmp = |a: &str, b: &str| int32(run("macaddr_cmp", &[mac(a), mac(b)]));
        assert_eq!(cmp("00:00:00:00:00:00", "ff:00:00:00:00:00"), -1);
        assert_eq!(cmp("00:00:00:00:00:09", "00:00:00:00:00:01"), 1);
        assert_eq!(cmp("08:00:2b:01:02:03", "08:00:2b:01:02:03"), 0);
        let a = || mac("08:00:2b:01:02:03");
        let b = || mac("08:00:2b:01:02:04");
        let yes = datum::bool(true);
        let no = datum::bool(false);
        assert_eq!(run("macaddr_lt", &[a(), b()]), yes);
        assert_eq!(run("macaddr_le", &[a(), a()]), yes);
        assert_eq!(run("macaddr_eq", &[a(), b()]), no);
        assert_eq!(run("macaddr_ge", &[a(), b()]), no);
        assert_eq!(run("macaddr_gt", &[b(), a()]), yes);
        assert_eq!(run("macaddr_ne", &[a(), b()]), yes);
    }

    #[test]
    fn hashes_are_those_of_postgresql() {
        let a = || mac("08:00:2b:01:02:03");
        assert_eq!(run("hashmacaddr", &[a()]), i(294987870));
        assert_eq!(
            run("hashmacaddr", &[mac("ff:ff:ff:ff:ff:ff")]),
            i(-1450118175)
        );
        assert_eq!(
            run("hashmacaddrextended", &[a(), i(0)]),
            i(6688292454251440222i64)
        );
        assert_eq!(
            run("hashmacaddrextended", &[a(), i(1)]),
            i(2635082552597223121i64)
        );
        assert_eq!(
            run("hashmacaddrextended", &[a(), i(-1234567890123i64)]),
            i(6401574973794004393i64)
        );
    }

    #[test]
    fn bitwise_functions_and_trunc() {
        let a = || mac("08:00:2b:01:02:03");
        assert_eq!(out(run("macaddr_not", &[a()])), "f7:ff:d4:fe:fd:fc");
        assert_eq!(
            out(run("macaddr_and", &[a(), mac("ff:ff:ff:00:00:00")])),
            "08:00:2b:00:00:00"
        );
        assert_eq!(
            out(run("macaddr_or", &[a(), mac("01:02:03:04:05:06")])),
            "09:02:2b:05:07:07"
        );
        assert_eq!(out(run("macaddr_trunc", &[a()])), "08:00:2b:00:00:00");
    }

    #[test]
    fn binary_form_is_the_six_bytes() {
        let bytes = vec![0x08, 0x00, 0x2b, 0x01, 0x02, 0x03];
        assert_eq!(
            run("macaddr_send", &[mac("08:00:2b:01:02:03")]),
            datum::bytea(bytes.clone())
        );
        assert_eq!(
            out(run("macaddr_recv", &[datum::bytea(bytes)])),
            "08:00:2b:01:02:03"
        );
        assert_eq!(
            error_of("macaddr_recv", &[datum::bytea(vec![1, 2, 3, 4, 5])]),
            ("08P01", "no data left in message".to_string())
        );
    }
}
