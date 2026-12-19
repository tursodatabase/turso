//! Ports of `src/backend/utils/adt/uuid.c`: the functions of `uuid`.
//!
//! # The stored form
//!
//! A `uuid` is a blob of 16 bytes: the bytes of the UUID in the order in
//! which its text has them (the field `data` of the C struct `pg_uuid_t`).
//! [get_uuid] reads it and [uuid] writes it.
//!
//! Not here:
//! - `uuid_sortsupport` and `uuid_skipsupport`: support of sorts and of
//!   skip scans. The engine orders values with `uuid_cmp`.

use std::cmp::Ordering;
use std::sync::atomic::{self, AtomicI64};
use std::time::{SystemTime, UNIX_EPOCH};

use turso_core::{LimboError, Result, Value};
use turso_pg_catalog::Oid;

use crate::functions::call::{Call, INVALID_OID};
use crate::functions::datum;
use crate::functions::error::{
    ereport, ERRCODE_INTERNAL_ERROR, ERRCODE_INVALID_TEXT_REPRESENTATION,
};
use crate::functions::hashfn::{hash_any, hash_any_extended};
use crate::functions::pg_strong_random::pg_strong_random;
use crate::functions::pqformat::Message;
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![
    uuid_in,
    uuid_out,
    uuid_recv,
    uuid_send,
    uuid_lt,
    uuid_le,
    uuid_eq,
    uuid_ge,
    uuid_gt,
    uuid_ne,
    uuid_cmp,
    uuid_hash,
    uuid_hash_extended,
    gen_random_uuid,
    uuidv7,
    uuidv7_interval,
    uuid_extract_timestamp,
    uuid_extract_version,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// The count of bytes of a `uuid`.
const UUID_LEN: usize = 16;

/// `DatumGetUUIDP`.
fn get_uuid(value: &Value) -> &[u8; UUID_LEN] {
    match value {
        Value::Blob(blob) => blob
            .as_slice()
            .try_into()
            .unwrap_or_else(|_| panic!("{blob:?} is not a uuid datum")),
        other => panic!("{other:?} is not a uuid datum"),
    }
}

/// `UUIDPGetDatum`.
pub(crate) fn uuid(data: [u8; UUID_LEN]) -> Value {
    datum::blob(data.to_vec())
}

const NS_PER_S: i64 = 1_000_000_000;
const NS_PER_MS: i64 = 1_000_000;
const NS_PER_US: i64 = 1000;
const US_PER_MS: i64 = 1000;

/// The count of bits of the fraction of a millisecond that the clock of
/// the platform gives. The real time of macOS is cut to microseconds, and
/// the C code for Windows reads microseconds.
const SUBMS_MINIMAL_STEP_BITS: u32 = if cfg!(any(target_os = "macos", target_env = "msvc")) {
    10
} else {
    12
};

/// The count of bits of the fraction of a millisecond in a UUID of version
/// 7: the 12 bits of the field `rand_a`.
const SUBMS_BITS: u32 = 12;

/// The least count of nanoseconds that makes the clock part of a UUID of
/// version 7 greater.
const SUBMS_MINIMAL_STEP_NS: i64 = (NS_PER_MS / (1 << SUBMS_MINIMAL_STEP_BITS)) + 1;

/// The microseconds from 1970-01-01 to 2000-01-01:
/// `(POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE) * SECS_PER_DAY * USECS_PER_SEC`.
const UNIX_TO_POSTGRES_EPOCH_USECS: i64 = (2451545 - 2440588) * 86400 * 1_000_000;

/// The microseconds from 1582-10-15, the start of the Gregorian calendar
/// (`GREGORIAN_EPOCH_JDATE`), to 2000-01-01.
const GREGORIAN_TO_POSTGRES_EPOCH_USECS: u64 = (2451545 - 2299161) * 86400 * 1_000_000;

/// `F_TIMESTAMPTZ_PL_INTERVAL`: the pg_proc row of
/// `timestamptz_pl_interval`.
const F_TIMESTAMPTZ_PL_INTERVAL: Oid = 1189;

fn uuid_in(call: &Call<'_>) -> Result<Value> {
    Ok(uuid(string_to_uuid(call.cstring(0))?))
}

fn uuid_out(call: &Call<'_>) -> Result<Value> {
    const HEX_CHARS: &[u8; 16] = b"0123456789abcdef";
    let data = get_uuid(call.datum(0));
    // The four hyphens are in the count.
    let mut buf = String::with_capacity(2 * UUID_LEN + 4);
    for (i, &byte) in data.iter().enumerate() {
        // The text is 8, 4, 4, 4 and then 12 hexadecimal digits, with a
        // hyphen between two groups.
        if matches!(i, 4 | 6 | 8 | 10) {
            buf.push('-');
        }
        buf.push(char::from(HEX_CHARS[usize::from(byte >> 4)]));
        buf.push(char::from(HEX_CHARS[usize::from(byte & 0x0F)]));
    }
    Ok(datum::cstring(buf))
}

fn uuid_recv(call: &Call<'_>) -> Result<Value> {
    let mut buffer = Message::new(call.bytea(0));
    let data = buffer.pq_getmsgbytes(UUID_LEN)?;
    Ok(uuid(data.try_into().expect("the count of bytes asked for")))
}

fn uuid_send(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(get_uuid(call.datum(0)).to_vec()))
}

fn uuid_lt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(uuid_internal_cmp(call).is_lt()))
}

fn uuid_le(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(uuid_internal_cmp(call).is_le()))
}

fn uuid_eq(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(uuid_internal_cmp(call).is_eq()))
}

fn uuid_ge(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(uuid_internal_cmp(call).is_ge()))
}

fn uuid_gt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(uuid_internal_cmp(call).is_gt()))
}

fn uuid_ne(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(uuid_internal_cmp(call).is_ne()))
}

/// The comparison function of the B-tree operator class.
///
/// The C function gives the result of `memcmp`, whose sign only is defined.
/// This gives -1, 0 or 1, which is also what `memcmp` of the GNU C library
/// gives for 16 bytes.
fn uuid_cmp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(uuid_internal_cmp(call) as i32))
}

/// The support function for hash indexes on `uuid`.
fn uuid_hash(call: &Call<'_>) -> Result<Value> {
    Ok(hash_any(get_uuid(call.datum(0))))
}

fn uuid_hash_extended(call: &Call<'_>) -> Result<Value> {
    Ok(hash_any_extended(get_uuid(call.datum(0)), call.int64(1)))
}

/// Generates a UUID of version 4: all bytes are random except the bits of
/// the version and of the variant.
fn gen_random_uuid(_call: &Call<'_>) -> Result<Value> {
    let mut data = [0u8; UUID_LEN];
    if !pg_strong_random(&mut data) {
        return Err(could_not_generate_random_values());
    }
    uuid_set_version(&mut data, 4);
    Ok(uuid(data))
}

/// Generates a UUID of version 7 with the current timestamp.
fn uuidv7(_call: &Call<'_>) -> Result<Value> {
    let ns = get_real_time_ns_ascending();
    // C converts both arguments to unsigned types.
    let data = generate_uuidv7(
        (ns / NS_PER_MS) as u64,
        (ns % NS_PER_MS) as u32,
        pg_strong_random,
    )?;
    Ok(uuid(data))
}

/// Like `uuidv7`, with the timestamp moved by the interval of argument 0.
fn uuidv7_interval(call: &Call<'_>) -> Result<Value> {
    let shift = call.datum(0);
    let ns = get_real_time_ns_ascending();

    // Shift the current timestamp by the interval. The shift is right when
    // `timestamptz_pl_interval` computes it, so convert the time of the
    // Unix epoch to a `timestamptz`. This computation is in microseconds.
    let ts = (ns / NS_PER_US).wrapping_sub(UNIX_TO_POSTGRES_EPOCH_USECS);
    let ts = call.oid_function_call(
        F_TIMESTAMPTZ_PL_INTERVAL,
        INVALID_OID,
        &[datum::int64(ts), shift.clone()],
    )?;
    let ts = datum::get_int64(&ts);

    // Convert the `timestamptz` back to a time of the Unix epoch.
    let us = ts.wrapping_add(UNIX_TO_POSTGRES_EPOCH_USECS);

    // C converts both arguments to unsigned types.
    let data = generate_uuidv7(
        (us / US_PER_MS) as u64,
        ((us % US_PER_MS) * NS_PER_US + ns % NS_PER_US) as u32,
        pg_strong_random,
    )?;
    Ok(uuid(data))
}

/// Extracts the timestamp from a UUID: a `timestamptz`.
///
/// NULL when the UUID is not of the variant of RFC 9562, or when its
/// version has no timestamp.
fn uuid_extract_timestamp(call: &Call<'_>) -> Result<Value> {
    let data = get_uuid(call.datum(0));
    let byte = |n: usize| u64::from(data[n]);

    if (data[8] & 0xc0) != 0x80 {
        return Ok(Value::Null);
    }

    match data[6] >> 4 {
        1 => {
            let tms = (byte(0) << 24)
                + (byte(1) << 16)
                + (byte(2) << 8)
                + byte(3)
                + (byte(4) << 40)
                + (byte(5) << 32)
                + ((byte(6) & 0xf) << 56)
                + (byte(7) << 48);
            // Convert the intervals of 100 ns to microseconds, then adjust.
            // C computes the difference in `uint64`.
            let ts = (tms / 10).wrapping_sub(GREGORIAN_TO_POSTGRES_EPOCH_USECS) as i64;
            Ok(datum::int64(ts))
        }
        7 => {
            let tms = byte(5)
                + (byte(4) << 8)
                + (byte(3) << 16)
                + (byte(2) << 24)
                + (byte(1) << 32)
                + (byte(0) << 40);
            // Convert the milliseconds to microseconds, then adjust. 48 bits
            // of milliseconds are less than 63 bits of microseconds.
            let ts = (tms * US_PER_MS as u64) as i64 - UNIX_TO_POSTGRES_EPOCH_USECS;
            Ok(datum::int64(ts))
        }
        // Not a version that has a timestamp.
        _ => Ok(Value::Null),
    }
}

/// Extracts the version of a UUID: an `int2`.
///
/// NULL when the UUID is not of the variant of RFC 9562.
fn uuid_extract_version(call: &Call<'_>) -> Result<Value> {
    let data = get_uuid(call.datum(0));
    if (data[8] & 0xc0) != 0x80 {
        return Ok(Value::Null);
    }
    Ok(datum::int16(i16::from(data[6] >> 4)))
}

/// `string_to_uuid`: the UUID that `source` is the text of.
///
/// The text is 32 hexadecimal digits. A hyphen can stand after each group
/// of 4 digits, and `{` and `}` can stand around the whole. (The output has
/// one form only: 8, 4, 4, 4 and 12 digits.)
fn string_to_uuid(source: &str) -> Result<[u8; UUID_LEN]> {
    let syntax_error = || {
        ereport(
            ERRCODE_INVALID_TEXT_REPRESENTATION,
            format!("invalid input syntax for type uuid: \"{source}\""),
        )
    };
    let bytes = source.as_bytes();
    // The byte at `src`, or the NUL that ends a C string.
    let at = |src: usize| bytes.get(src).copied().unwrap_or(0);
    let mut src = 0;
    let mut braces = false;
    let mut data = [0u8; UUID_LEN];

    if at(src) == b'{' {
        src += 1;
        braces = true;
    }

    for (i, byte) in data.iter_mut().enumerate() {
        let hi = char::from(at(src)).to_digit(16);
        let lo = char::from(at(src + 1)).to_digit(16);
        let (Some(hi), Some(lo)) = (hi, lo) else {
            return Err(syntax_error());
        };
        *byte = (hi << 4 | lo) as u8;
        src += 2;
        if at(src) == b'-' && i % 2 == 1 && i < UUID_LEN - 1 {
            src += 1;
        }
    }

    if braces {
        if at(src) != b'}' {
            return Err(syntax_error());
        }
        src += 1;
    }

    if at(src) != 0 {
        return Err(syntax_error());
    }
    Ok(data)
}

/// `uuid_internal_cmp` on the two arguments of `call`: `memcmp` of the
/// bytes.
fn uuid_internal_cmp(call: &Call<'_>) -> Ordering {
    get_uuid(call.datum(0)).cmp(get_uuid(call.datum(1)))
}

/// Generates a UUID of version 7 (RFC 9562) with the given timestamp.
///
/// The UUID has the Unix time in milliseconds (48 bits) and 74 random
/// bits, with the bits of the version and of the variant between them. To
/// keep the values ascending when many are generated in one millisecond,
/// the 12 bits of `rand_a` hold the fraction of the millisecond in units of
/// 1/4096 (method 3 of the RFC: more clock precision in place of the
/// leftmost random bits).
///
/// `unix_ts_ms` is the count of milliseconds since the Unix epoch, and
/// `sub_ms` is the count of nanoseconds in the millisecond. Both are
/// unsigned: the RFC has no time before the epoch.
///
/// `strong_random` is [pg_strong_random], which the C function calls. It is
/// an argument so that a test can give the random bytes.
fn generate_uuidv7(
    unix_ts_ms: u64,
    sub_ms: u32,
    strong_random: fn(&mut [u8]) -> bool,
) -> Result<[u8; UUID_LEN]> {
    let mut data = [0u8; UUID_LEN];

    // Fill in the time part.
    data[0] = (unix_ts_ms >> 40) as u8;
    data[1] = (unix_ts_ms >> 32) as u8;
    data[2] = (unix_ts_ms >> 24) as u8;
    data[3] = (unix_ts_ms >> 16) as u8;
    data[4] = (unix_ts_ms >> 8) as u8;
    data[5] = unix_ts_ms as u8;

    // The fraction of the millisecond, in `SUBMS_BITS` bits. C multiplies
    // in `uint32` and divides in `int64`.
    let increased_clock_precision =
        (i64::from(sub_ms.wrapping_mul(1 << SUBMS_BITS)) / NS_PER_MS) as u32;

    // Put the increased clock precision in the bits of `rand_a`.
    data[6] = (increased_clock_precision >> 8) as u8;
    data[7] = increased_clock_precision as u8;

    // Everything after the increased clock precision is random.
    if !strong_random(&mut data[8..]) {
        return Err(could_not_generate_random_values());
    }

    // With 10 bits of clock precision the 2 lowest bits of the 12 depend on
    // the other bits of the time and add nothing to uniqueness. Mix two
    // random bits into them. `SUBMS_MINIMAL_STEP_NS` is such that the
    // values still ascend.
    if SUBMS_MINIMAL_STEP_BITS == 10 {
        data[7] ^= data[8] >> 6;
    }

    uuid_set_version(&mut data, 7);
    Ok(data)
}

/// The current real time in nanoseconds since the Unix epoch. Each result
/// is at least `SUBMS_MINIMAL_STEP_NS` more than the result before.
///
/// PostgreSQL keeps the time of the result before in each backend. Here one
/// process has it for all its sessions, which also keeps the results of
/// each session ascending.
fn get_real_time_ns_ascending() -> i64 {
    static PREVIOUS_NS: AtomicI64 = AtomicI64::new(0);

    // The real time, in the precision of the clock of the platform.
    let ns = |time: std::time::Duration| {
        time.as_secs() as i64 * NS_PER_S + i64::from(time.subsec_nanos())
    };
    let now = match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(since) => ns(since),
        Err(before) => -ns(before.duration()),
    };

    // Make the time advance by the minimal step.
    let advance = |previous_ns: i64| {
        if previous_ns + SUBMS_MINIMAL_STEP_NS >= now {
            previous_ns + SUBMS_MINIMAL_STEP_NS
        } else {
            now
        }
    };
    let order = atomic::Ordering::SeqCst;
    let previous_ns = PREVIOUS_NS
        .fetch_update(order, order, |previous_ns| Some(advance(previous_ns)))
        .expect("the update always gives a value");
    advance(previous_ns)
}

/// Sets the version of `data` and the bits of its variant.
fn uuid_set_version(data: &mut [u8; UUID_LEN], version: u8) {
    // The version field is the top four bits.
    data[6] = (data[6] & 0x0f) | (version << 4);
    // The variant field: the top two bits are 1, 0.
    data[8] = (data[8] & 0x3f) | 0x80;
}

fn could_not_generate_random_values() -> LimboError {
    ereport(ERRCODE_INTERNAL_ERROR, "could not generate random values")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::functions::tests::{error_of, i, int32, run};

    fn id(text: &str) -> Value {
        run("uuid_in", &[datum::cstring(text)])
    }

    fn out(value: Value) -> String {
        datum::get_text(&run("uuid_out", &[value])).to_string()
    }

    #[test]
    fn input_accepts_hyphens_after_groups_of_four_and_braces() {
        for text in [
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11",
            "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}",
            "a0eebc999c0b4ef8bb6d6bb9bd380a11",
            "a0ee-bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11",
            "{a0eebc99-9c0b4ef8-bb6d6bb9-bd380a11}",
        ] {
            assert_eq!(
                out(id(text)),
                "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
                "{text:?}"
            );
        }
    }

    #[test]
    fn input_errors() {
        for text in [
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11-",
            "a0e-ebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}",
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1",
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a111",
            "a0eebc99--9c0b-4ef8-bb6d-6bb9bd380a11",
            "g0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            " a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "",
            "{}",
        ] {
            assert_eq!(
                error_of("uuid_in", &[datum::cstring(text)]),
                (
                    "22P02",
                    format!("invalid input syntax for type uuid: \"{text}\"")
                ),
            );
        }
    }

    #[test]
    fn comparison_is_of_the_bytes_in_order() {
        let cmp = |a: &str, b: &str| int32(run("uuid_cmp", &[id(a), id(b)]));
        let zero = "00000000-0000-0000-0000-000000000000";
        assert_eq!(cmp(zero, "ff000000-0000-0000-0000-000000000000"), -1);
        assert_eq!(
            cmp(
                "00000000-0000-0000-0000-000000000005",
                "00000000-0000-0000-0000-000000000002"
            ),
            1
        );
        assert_eq!(
            cmp(
                "00000000-0000-0000-0100-000000000000",
                "00000000-0000-0000-0000-00000000ffff"
            ),
            1
        );
        assert_eq!(cmp(zero, zero), 0);
        let a = || id("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
        let b = || id("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12");
        let yes = datum::bool(true);
        let no = datum::bool(false);
        assert_eq!(run("uuid_lt", &[a(), b()]), yes);
        assert_eq!(run("uuid_le", &[a(), a()]), yes);
        assert_eq!(run("uuid_eq", &[a(), b()]), no);
        assert_eq!(run("uuid_ge", &[a(), b()]), no);
        assert_eq!(run("uuid_gt", &[b(), a()]), yes);
        assert_eq!(run("uuid_ne", &[a(), b()]), yes);
    }

    #[test]
    fn hashes_are_those_of_postgresql() {
        let a = || id("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
        assert_eq!(run("uuid_hash", &[a()]), i(1154666245));
        assert_eq!(
            run("uuid_hash_extended", &[a(), i(0)]),
            i(7543054272012930821i64)
        );
        assert_eq!(
            run("uuid_hash_extended", &[a(), i(7)]),
            i(-7831945923156934305i64)
        );
    }

    #[test]
    fn binary_form_is_the_bytes() {
        let bytes = vec![
            0xa0, 0xee, 0xbc, 0x99, 0x9c, 0x0b, 0x4e, 0xf8, 0xbb, 0x6d, 0x6b, 0xb9, 0xbd, 0x38,
            0x0a, 0x11,
        ];
        assert_eq!(
            run("uuid_send", &[id("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")]),
            datum::bytea(bytes.clone())
        );
        assert_eq!(
            out(run("uuid_recv", &[datum::bytea(bytes)])),
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"
        );
        assert_eq!(
            error_of("uuid_recv", &[datum::bytea(vec![0; 15])]),
            ("08P01", "insufficient data left in message".to_string())
        );
    }

    #[test]
    fn extract_version() {
        let version = |text: &str| run("uuid_extract_version", &[id(text)]);
        assert_eq!(version("11111111-1111-5111-8111-111111111111"), i(5));
        assert_eq!(version("00000000-0000-f000-b000-000000000000"), i(15));
        // Not the variant of RFC 9562.
        assert_eq!(version("11111111-1111-1111-1111-111111111111"), Value::Null);
    }

    #[test]
    fn extract_timestamp() {
        let timestamp = |text: &str| run("uuid_extract_timestamp", &[id(text)]);
        // Version 1: 2022-02-22 19:22:22+00.
        assert_eq!(
            timestamp("C232AB00-9414-11EC-B3C8-9F6BDECED846"),
            i(698872942000000i64)
        );
        // Version 7: the same time.
        assert_eq!(
            timestamp("017F22E2-79B0-7CC3-98C4-DC0C0C07398F"),
            i(698872942000000i64)
        );
        // The least and the greatest timestamp of each version.
        assert_eq!(
            timestamp("00000000-0000-1000-8000-000000000000"),
            i(-13165977600000000i64)
        );
        assert_eq!(
            timestamp("ffffffff-ffff-1fff-bfff-ffffffffffff"),
            i(102126172860684697i64)
        );
        assert_eq!(
            timestamp("00000000-0000-7000-8000-000000000000"),
            i(-946684800000000i64)
        );
        assert_eq!(
            timestamp("ffffffff-ffff-7fff-bfff-ffffffffffff"),
            i(280528291910655000i64)
        );
        // Version 4 has no timestamp.
        assert_eq!(
            timestamp("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
            Value::Null
        );
        // Not the variant of RFC 9562.
        assert_eq!(
            timestamp("11111111-1111-1111-1111-111111111111"),
            Value::Null
        );
    }

    #[test]
    fn generators_set_the_version_and_the_variant() {
        for (symbol, version) in [("gen_random_uuid", 4), ("uuidv7", 7)] {
            let first = run(symbol, &[]);
            let second = run(symbol, &[]);
            assert_ne!(first, second, "{symbol}");
            for value in [first, second] {
                assert_eq!(get_uuid(&value)[8] & 0xc0, 0x80, "{symbol}");
                assert_eq!(run("uuid_extract_version", &[value]), i(version));
            }
        }
    }

    #[test]
    fn version_7_values_ascend() {
        let first = run("uuidv7", &[]);
        let second = run("uuidv7", &[]);
        assert_eq!(run("uuid_lt", &[first, second]), i(1));
    }

    #[test]
    fn version_7_has_the_time_then_the_random_bytes() {
        fn random(buf: &mut [u8]) -> bool {
            buf.fill(0xff);
            true
        }
        // 2022-02-22 19:22:22.000 UTC and half a millisecond.
        let data = generate_uuidv7(0x017F22E279B0, 500_000, random).unwrap();
        let rand_a = (u16::from(data[6] & 0x0f) << 8) | u16::from(data[7]);
        // Half of 4096. On a platform with 10 bits of precision, two
        // random bits are mixed into the lowest bits.
        let mixed = if SUBMS_MINIMAL_STEP_BITS == 10 { 3 } else { 0 };
        assert_eq!(rand_a, 2048 ^ mixed);
        assert_eq!(data[..6], [0x01, 0x7F, 0x22, 0xE2, 0x79, 0xB0]);
        assert_eq!(data[6] >> 4, 7);
        assert_eq!(data[8], 0xbf);
        assert_eq!(data[9..], [0xff; 7]);
        assert_eq!(
            run("uuid_extract_timestamp", &[uuid(data)]),
            i(698872942000000i64)
        );
        assert_eq!(run("uuid_extract_version", &[uuid(data)]), i(7));
    }

    #[test]
    fn real_time_ascends_by_the_minimal_step() {
        let first = get_real_time_ns_ascending();
        let second = get_real_time_ns_ascending();
        assert!(second >= first + SUBMS_MINIMAL_STEP_NS);
        // The time is the real time, in nanoseconds since 1970.
        assert!(first > 1_700_000_000 * NS_PER_S);
    }
}
