//! Ports of `src/backend/utils/adt/mac8.c`: the functions of `macaddr8`.
//!
//! # The stored form
//!
//! A `macaddr8` is a blob of 8 bytes: the bytes of the EUI-64 address, the
//! first byte first (the fields `a` to `h` of the C struct `macaddr8`).
//! [get_macaddr8] reads it and [macaddr8] writes it.
//!
//! An EUI-48 address (6 bytes) is accepted as input and is stored as an
//! EUI-64 address whose 4th and 5th bytes are FF and FE.

use std::cmp::Ordering;

use turso_core::{LimboError, Result, Value};

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{
    ereport, Report, ERRCODE_INVALID_TEXT_REPRESENTATION, ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
};
use crate::functions::hashfn::{hash_any, hash_any_extended};
use crate::functions::mac::{get_macaddr, macaddr};
use crate::functions::numutils::isspace;
use crate::functions::pqformat::Message;
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![
    macaddr8_in,
    macaddr8_out,
    macaddr8_recv,
    macaddr8_send,
    macaddr8_cmp,
    macaddr8_lt,
    macaddr8_le,
    macaddr8_eq,
    macaddr8_ge,
    macaddr8_gt,
    macaddr8_ne,
    hashmacaddr8,
    hashmacaddr8extended,
    macaddr8_not,
    macaddr8_and,
    macaddr8_or,
    macaddr8_trunc,
    macaddr8_set7bit,
    macaddrtomacaddr8,
    macaddr8tomacaddr,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// The count of bytes of a `macaddr8`.
const MACADDR8_LEN: usize = 8;

/// `DatumGetMacaddr8P`.
fn get_macaddr8(value: &Value) -> &[u8; MACADDR8_LEN] {
    match value {
        Value::Blob(blob) => blob
            .as_slice()
            .try_into()
            .unwrap_or_else(|_| panic!("{blob:?} is not a macaddr8 datum")),
        other => panic!("{other:?} is not a macaddr8 datum"),
    }
}

/// `Macaddr8PGetDatum`.
fn macaddr8(addr: [u8; MACADDR8_LEN]) -> Value {
    datum::blob(addr.to_vec())
}

/// The MAC address (EUI-48 and EUI-64) reader. Accepts several common
/// notations.
fn macaddr8_in(call: &Call<'_>) -> Result<Value> {
    let str = call.cstring(0);
    let fail = || -> LimboError {
        ereport(
            ERRCODE_INVALID_TEXT_REPRESENTATION,
            format!("invalid input syntax for type macaddr8: \"{str}\""),
        )
    };
    let bytes = str.as_bytes();
    // The byte at `ptr`, or the NUL that ends a C string.
    let at = |ptr: usize| bytes.get(ptr).copied().unwrap_or(0);
    let mut ptr = 0;
    let mut addr = [0u8; MACADDR8_LEN];
    let mut count = 0;
    let mut spacer = 0u8;

    // Skip leading spaces.
    while isspace(at(ptr)) {
        ptr += 1;
    }

    // Digits must always come in pairs.
    while at(ptr) != 0 && at(ptr + 1) != 0 {
        // A ninth byte is trailing garbage.
        let Some(byte) = addr.get_mut(count) else {
            return Err(fail());
        };
        *byte = hex2_to_uchar(at(ptr), at(ptr + 1)).ok_or_else(fail)?;
        count += 1;
        // Move forward to where the next byte should be.
        ptr += 2;

        // A spacer is valid here, and it must be the same one each time.
        if matches!(at(ptr), b':' | b'-' | b'.') {
            if spacer == 0 {
                spacer = at(ptr);
            } else if spacer != at(ptr) {
                return Err(fail());
            }
            ptr += 1;
        }

        // Trailing spaces are valid after 6 or 8 bytes, and nothing after
        // them.
        if (count == 6 || count == 8) && isspace(at(ptr)) {
            while isspace(at(ptr)) {
                ptr += 1;
            }
            if at(ptr) != 0 {
                return Err(fail());
            }
        }
    }

    // Convert a 6 byte MAC address to macaddr8.
    if count == 6 {
        let [a, b, c, d, e, f, ..] = addr;
        addr = [a, b, c, 0xFF, 0xFE, d, e, f];
    } else if count != 8 {
        return Err(fail());
    }
    Ok(macaddr8(addr))
}

/// The MAC8 address (EUI-64) output function. Fixed format.
fn macaddr8_out(call: &Call<'_>) -> Result<Value> {
    let [a, b, c, d, e, f, g, h] = *get_macaddr8(call.datum(0));
    Ok(datum::cstring(format!(
        "{a:02x}:{b:02x}:{c:02x}:{d:02x}:{e:02x}:{f:02x}:{g:02x}:{h:02x}"
    )))
}

/// Converts the external binary format (EUI-48 and EUI-64) to `macaddr8`:
/// the eight bytes, the first byte first, or six bytes of an EUI-48.
fn macaddr8_recv(call: &Call<'_>) -> Result<Value> {
    let mut buf = Message::new(call.bytea(0));
    let len = buf.remaining();
    let mut addr = [0u8; MACADDR8_LEN];
    addr[0] = buf.pq_getmsgbyte()?;
    addr[1] = buf.pq_getmsgbyte()?;
    addr[2] = buf.pq_getmsgbyte()?;
    if len == 6 {
        addr[3] = 0xFF;
        addr[4] = 0xFE;
    } else {
        addr[3] = buf.pq_getmsgbyte()?;
        addr[4] = buf.pq_getmsgbyte()?;
    }
    addr[5] = buf.pq_getmsgbyte()?;
    addr[6] = buf.pq_getmsgbyte()?;
    addr[7] = buf.pq_getmsgbyte()?;
    Ok(macaddr8(addr))
}

fn macaddr8_send(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(get_macaddr8(call.datum(0)).to_vec()))
}

fn macaddr8_cmp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(macaddr8_cmp_internal(call) as i32))
}

fn macaddr8_lt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(macaddr8_cmp_internal(call).is_lt()))
}

fn macaddr8_le(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(macaddr8_cmp_internal(call).is_le()))
}

fn macaddr8_eq(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(macaddr8_cmp_internal(call).is_eq()))
}

fn macaddr8_ge(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(macaddr8_cmp_internal(call).is_ge()))
}

fn macaddr8_gt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(macaddr8_cmp_internal(call).is_gt()))
}

fn macaddr8_ne(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(macaddr8_cmp_internal(call).is_ne()))
}

/// The support function for hash indexes on `macaddr8`.
fn hashmacaddr8(call: &Call<'_>) -> Result<Value> {
    Ok(hash_any(get_macaddr8(call.datum(0))))
}

fn hashmacaddr8extended(call: &Call<'_>) -> Result<Value> {
    Ok(hash_any_extended(
        get_macaddr8(call.datum(0)),
        call.int64(1),
    ))
}

fn macaddr8_not(call: &Call<'_>) -> Result<Value> {
    Ok(macaddr8(get_macaddr8(call.datum(0)).map(|byte| !byte)))
}

fn macaddr8_and(call: &Call<'_>) -> Result<Value> {
    let addr1 = get_macaddr8(call.datum(0));
    let addr2 = get_macaddr8(call.datum(1));
    Ok(macaddr8(std::array::from_fn(|i| addr1[i] & addr2[i])))
}

fn macaddr8_or(call: &Call<'_>) -> Result<Value> {
    let addr1 = get_macaddr8(call.datum(0));
    let addr2 = get_macaddr8(call.datum(1));
    Ok(macaddr8(std::array::from_fn(|i| addr1[i] | addr2[i])))
}

/// Keeps the first three bytes, which name the manufacturer, so that a
/// comparison can be of manufacturers.
fn macaddr8_trunc(call: &Call<'_>) -> Result<Value> {
    let [a, b, c, ..] = *get_macaddr8(call.datum(0));
    Ok(macaddr8([a, b, c, 0, 0, 0, 0, 0]))
}

/// Sets the 7th bit, for the modified EUI-64 that IPv6 uses.
fn macaddr8_set7bit(call: &Call<'_>) -> Result<Value> {
    let mut result = *get_macaddr8(call.datum(0));
    result[0] |= 0x02;
    Ok(macaddr8(result))
}

/// The cast from `macaddr` to `macaddr8`.
fn macaddrtomacaddr8(call: &Call<'_>) -> Result<Value> {
    let [a, b, c, d, e, f] = *get_macaddr(call.datum(0));
    Ok(macaddr8([a, b, c, 0xFF, 0xFE, d, e, f]))
}

/// The cast from `macaddr8` to `macaddr`.
fn macaddr8tomacaddr(call: &Call<'_>) -> Result<Value> {
    let [a, b, c, d, e, f, g, h] = *get_macaddr8(call.datum(0));
    if d != 0xFF || e != 0xFE {
        return Err(Report::new(
            ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
            "macaddr8 data out of range to convert to macaddr",
        )
        .hint(
            "Only addresses that have FF and FE as values in the \
             4th and 5th bytes from the left, for example \
             xx:xx:xx:ff:fe:xx:xx:xx, are eligible to be converted \
             from macaddr8 to macaddr.",
        )
        .into());
    }
    Ok(macaddr([a, b, c, f, g, h]))
}

/// `macaddr8_cmp_internal` on the two arguments of `call`. The C function
/// compares the first four bytes as a number, then the last four. That is
/// the order of the bytes.
fn macaddr8_cmp_internal(call: &Call<'_>) -> Ordering {
    get_macaddr8(call.datum(0)).cmp(get_macaddr8(call.datum(1)))
}

/// `hex2_to_uchar`: the byte that the two hexadecimal digits `hi` and `lo`
/// are, or None when one of them is not a hexadecimal digit (C sets
/// `*badhex`).
fn hex2_to_uchar(hi: u8, lo: u8) -> Option<u8> {
    let hi = char::from(hi).to_digit(16)?;
    let lo = char::from(lo).to_digit(16)?;
    Some((hi << 4 | lo) as u8)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::functions::tests::{call, error_of, i, int32, run};

    fn mac8(text: &str) -> Value {
        run("macaddr8_in", &[datum::cstring(text)])
    }

    fn out(value: Value) -> String {
        datum::get_text(&run("macaddr8_out", &[value])).to_string()
    }

    fn in_out(text: &str) -> String {
        out(mac8(text))
    }

    #[test]
    fn input_accepts_eight_bytes_in_many_groupings() {
        for text in [
            "08:00:2b:01:02:03:04:05",
            "08-00-2b-01-02-03-04-05",
            "08002b:0102030405",
            "08002b-0102030405",
            "0800.2b01.0203.0405",
            "0800-2b01-0203-0405",
            "08002b01:02030405",
            "08002b0102030405",
            "  08:00:2b:01:02:03:04:05  ",
            "08002B0102030405",
            "0800:2b01:0203:0405",
            "08.00.2b.01.02.03.04.05",
            "08:00:2b:01:02:03:04:05:",
            "08:00:2b:01:02:03:04:05 ",
            // One character after the eighth byte is not read.
            "08:00:2b:01:02:03:04:055",
        ] {
            assert_eq!(in_out(text), "08:00:2b:01:02:03:04:05", "{text:?}");
        }
    }

    #[test]
    fn input_of_six_bytes_gets_ff_fe_in_the_middle() {
        for text in [
            "08:00:2b:01:02:03",
            "\t08002b010203\n",
            "08:00:2b:01:02:03:",
            "08002b010203:",
            "08002b010203:   ",
        ] {
            assert_eq!(in_out(text), "08:00:2b:ff:fe:01:02:03", "{text:?}");
        }
    }

    #[test]
    fn input_errors() {
        for text in [
            "08:00:2b:01:02:03:04",
            "08:00:2b:01:02:03:04:05:06",
            "08:00:2b:01:02:03:04:0",
            "08:00:2b:01:02:03 :04:05",
            "08:00:2b:01:02:03 04:05",
            "08:00-2b:01:02:03:04:05",
            "8:0:2b:1:2:3:4:5",
            "08:00:2b:01:02:03:04:0g",
            "",
            "08:00:2b:01:02:03 x",
            "08::00:2b:01:02:03",
            "08:00:2b:01:02:03:04:05 6",
            "08:00:2b:01:02:03:04:05  66",
            "08:00:2b:01:02:03 04",
            "08:00:2b:01:02:03é",
        ] {
            assert_eq!(
                error_of("macaddr8_in", &[datum::cstring(text)]),
                (
                    "22P02",
                    format!("invalid input syntax for type macaddr8: \"{text}\"")
                ),
            );
        }
    }

    #[test]
    fn comparison_is_of_the_bytes_in_order() {
        let cmp = |a: &str, b: &str| int32(run("macaddr8_cmp", &[mac8(a), mac8(b)]));
        assert_eq!(
            cmp("08:00:2b:01:02:03:04:05", "08:00:2b:01:02:03:04:06"),
            -1
        );
        assert_eq!(cmp("08:00:2b:01:02:03:04:05", "08:00:2b:01:02:03:04:05"), 0);
        assert_eq!(cmp("09:00:2b:01:02:03:04:05", "08:00:2b:01:02:03:04:06"), 1);
        assert_eq!(
            cmp("00:00:00:00:00:00:00:00", "ff:00:00:00:00:00:00:00"),
            -1
        );
        assert_eq!(cmp("80:00:00:00:00:00:00:00", "7f:00:00:00:00:00:00:00"), 1);
        assert_eq!(cmp("00:00:00:00:80:00:00:00", "00:00:00:00:7f:00:00:00"), 1);
        let a = || mac8("08:00:2b:01:02:03:04:05");
        let b = || mac8("08:00:2b:01:02:03:04:06");
        let yes = datum::bool(true);
        let no = datum::bool(false);
        assert_eq!(run("macaddr8_lt", &[a(), b()]), yes);
        assert_eq!(run("macaddr8_le", &[a(), a()]), yes);
        assert_eq!(run("macaddr8_eq", &[a(), b()]), no);
        assert_eq!(run("macaddr8_ge", &[a(), b()]), no);
        assert_eq!(run("macaddr8_gt", &[b(), a()]), yes);
        assert_eq!(run("macaddr8_ne", &[a(), b()]), yes);
    }

    #[test]
    fn hashes_are_those_of_postgresql() {
        let a = || mac8("08:00:2b:01:02:03:04:05");
        assert_eq!(run("hashmacaddr8", &[a()]), i(-445665214));
        assert_eq!(
            run("hashmacaddr8extended", &[a(), i(0)]),
            i(-5218702474190278590i64)
        );
        assert_eq!(
            run("hashmacaddr8extended", &[a(), i(42)]),
            i(8634656933364565039i64)
        );
    }

    #[test]
    fn bitwise_functions_trunc_and_set7bit() {
        let a = || mac8("08:00:2b:01:02:03:04:05");
        assert_eq!(out(run("macaddr8_not", &[a()])), "f7:ff:d4:fe:fd:fc:fb:fa");
        assert_eq!(
            out(run("macaddr8_and", &[a(), mac8("ff:ff:ff:00:00:00:ff:00")])),
            "08:00:2b:00:00:00:04:00"
        );
        assert_eq!(
            out(run("macaddr8_or", &[a(), mac8("01:02:03:04:05:06:07:08")])),
            "09:02:2b:05:07:07:07:0d"
        );
        assert_eq!(
            out(run("macaddr8_trunc", &[a()])),
            "08:00:2b:00:00:00:00:00"
        );
        assert_eq!(
            out(run("macaddr8_set7bit", &[a()])),
            "0a:00:2b:01:02:03:04:05"
        );
        assert_eq!(
            out(run("macaddr8_set7bit", &[mac8("00:00:2b:01:02:03:04:05")])),
            "02:00:2b:01:02:03:04:05"
        );
    }

    #[test]
    fn casts_between_macaddr_and_macaddr8() {
        let mac = run("macaddr_in", &[Value::build_text("08:00:2b:01:02:03")]);
        assert_eq!(
            out(run("macaddrtomacaddr8", &[mac])),
            "08:00:2b:ff:fe:01:02:03"
        );
        let mac = run("macaddr8tomacaddr", &[mac8("08:00:2b:ff:fe:02:03:04")]);
        assert_eq!(
            run("macaddr_out", &[mac]),
            Value::build_text("08:00:2b:02:03:04")
        );
        let error = match call("macaddr8tomacaddr", &[mac8("08:00:2b:01:02:03:04:05")]) {
            Err(LimboError::Dialect(error)) => error,
            other => panic!("{other:?}"),
        };
        assert_eq!(error.code, "22003");
        assert_eq!(
            error.message,
            "macaddr8 data out of range to convert to macaddr"
        );
        assert_eq!(
            error.hint.as_deref(),
            Some(
                "Only addresses that have FF and FE as values in the 4th and 5th bytes \
                 from the left, for example xx:xx:xx:ff:fe:xx:xx:xx, are eligible to be \
                 converted from macaddr8 to macaddr."
            )
        );
    }

    #[test]
    fn binary_form_is_the_bytes() {
        let bytes = vec![0x08, 0x00, 0x2b, 0x01, 0x02, 0x03, 0x04, 0x05];
        assert_eq!(
            run("macaddr8_send", &[mac8("08:00:2b:01:02:03:04:05")]),
            datum::bytea(bytes.clone())
        );
        assert_eq!(
            out(run("macaddr8_recv", &[datum::bytea(bytes)])),
            "08:00:2b:01:02:03:04:05"
        );
        // Six bytes are an EUI-48.
        assert_eq!(
            out(run(
                "macaddr8_recv",
                &[datum::bytea(vec![0x08, 0x00, 0x2b, 0x01, 0x02, 0x03])]
            )),
            "08:00:2b:ff:fe:01:02:03"
        );
        assert_eq!(
            error_of("macaddr8_recv", &[datum::bytea(vec![1, 2, 3, 4, 5, 6, 7])]),
            ("08P01", "no data left in message".to_string())
        );
    }
}
