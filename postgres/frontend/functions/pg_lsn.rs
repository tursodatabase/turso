//! Ports of `src/backend/utils/adt/pg_lsn.c`: the functions of `pg_lsn`,
//! a position in the write-ahead log.
//!
//! # The stored form
//!
//! A `pg_lsn` is PostgreSQL's `XLogRecPtr`, an unsigned 64-bit number. Its
//! datum is the `int8` with the same 64 bits, as `LSNGetDatum` makes it.
//! [get_lsn] reads it and [lsn] writes it. The order of the type is the
//! order of the unsigned numbers, so a position from 80000000/0 up is a
//! negative `int8` that is larger than each positive one.
//!
//! # The arithmetic with `numeric`
//!
//! `pg_lsn_mi`, `pg_lsn_pli` and `pg_lsn_mii` call functions of `numeric.c`.
//! The ports call those functions by their pg_proc oid, because `numeric`
//! is the type of another family.

use turso_core::{Result, Value};
use turso_pg_catalog::Oid;

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{
    ereport, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INVALID_TEXT_REPRESENTATION,
};
use crate::functions::numeric::F_NUMERIC_IN;
use crate::functions::pqformat::pq_copymsgbytes;
use crate::functions::pseudotypes::same_call;
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![
    pg_lsn_in,
    pg_lsn_out,
    pg_lsn_recv,
    pg_lsn_send,
    pg_lsn_eq,
    pg_lsn_ne,
    pg_lsn_lt,
    pg_lsn_gt,
    pg_lsn_le,
    pg_lsn_ge,
    pg_lsn_larger,
    pg_lsn_smaller,
    pg_lsn_cmp,
    pg_lsn_hash,
    pg_lsn_hash_extended,
    pg_lsn_mi,
    pg_lsn_pli,
    pg_lsn_mii,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// `DatumGetLSN`.
fn get_lsn(value: &Value) -> u64 {
    datum::get_int64(value) as u64
}

/// `LSNGetDatum` and `PG_RETURN_LSN`.
fn lsn(value: u64) -> Value {
    datum::int64(value as i64)
}

// The pg_proc rows of the functions of other files that the C code calls.
const F_HASHINT8EXTENDED: Oid = 442;
const F_HASHINT8: Oid = 949;
const F_NUMERIC_OUT: Oid = 1702;
const F_NUMERIC_ADD: Oid = 1724;
const F_NUMERIC_SUB: Oid = 1725;
const F_NUMERIC_PG_LSN: Oid = 6103;

/// `MAXPG_LSNCOMPONENT`: the most hexadecimal digits of one half.
const MAXPG_LSNCOMPONENT: usize = 8;

fn pg_lsn_in(call: &Call<'_>) -> Result<Value> {
    let str = call.cstring(0);
    let result = pg_lsn_in_internal(str).ok_or_else(|| {
        ereport(
            ERRCODE_INVALID_TEXT_REPRESENTATION,
            format!("invalid input syntax for type pg_lsn: \"{str}\""),
        )
    })?;
    Ok(lsn(result))
}

/// The position that `str` is the text of: two hexadecimal numbers of one
/// to eight digits with a `/` between them. None is `*have_error = true`
/// of C.
fn pg_lsn_in_internal(str: &str) -> Option<u64> {
    let bytes = str.as_bytes();
    let len1 = hex_span(bytes);
    if !(1..=MAXPG_LSNCOMPONENT).contains(&len1) || bytes.get(len1) != Some(&b'/') {
        return None;
    }
    let rest = &bytes[len1 + 1..];
    let len2 = hex_span(rest);
    if !(1..=MAXPG_LSNCOMPONENT).contains(&len2) || len2 != rest.len() {
        return None;
    }
    let id = hex_value(&bytes[..len1]);
    let off = hex_value(rest);
    Some((u64::from(id) << 32) | u64::from(off))
}

/// `strspn(s, "0123456789abcdefABCDEF")`.
fn hex_span(s: &[u8]) -> usize {
    s.iter()
        .position(|byte| !byte.is_ascii_hexdigit())
        .unwrap_or(s.len())
}

/// `strtoul(s, NULL, 16)` of one to eight hexadecimal digits.
fn hex_value(digits: &[u8]) -> u32 {
    digits.iter().fold(0, |value, &digit| {
        let digit = char::from(digit).to_digit(16).expect("a hexadecimal digit");
        (value << 4) | digit
    })
}

fn pg_lsn_out(call: &Call<'_>) -> Result<Value> {
    let lsn = get_lsn(call.datum(0));
    Ok(datum::cstring(format!(
        "{:X}/{:X}",
        (lsn >> 32) as u32,
        lsn as u32
    )))
}

fn pg_lsn_recv(call: &Call<'_>) -> Result<Value> {
    let bytes = pq_copymsgbytes::<8>(call.bytea(0))?;
    Ok(lsn(u64::from_be_bytes(bytes)))
}

fn pg_lsn_send(call: &Call<'_>) -> Result<Value> {
    let lsn = get_lsn(call.datum(0));
    Ok(datum::bytea(lsn.to_be_bytes().to_vec()))
}

fn pg_lsn_eq(call: &Call<'_>) -> Result<Value> {
    let (lsn1, lsn2) = lsn_args(call);
    Ok(datum::bool(lsn1 == lsn2))
}

fn pg_lsn_ne(call: &Call<'_>) -> Result<Value> {
    let (lsn1, lsn2) = lsn_args(call);
    Ok(datum::bool(lsn1 != lsn2))
}

fn pg_lsn_lt(call: &Call<'_>) -> Result<Value> {
    let (lsn1, lsn2) = lsn_args(call);
    Ok(datum::bool(lsn1 < lsn2))
}

fn pg_lsn_gt(call: &Call<'_>) -> Result<Value> {
    let (lsn1, lsn2) = lsn_args(call);
    Ok(datum::bool(lsn1 > lsn2))
}

fn pg_lsn_le(call: &Call<'_>) -> Result<Value> {
    let (lsn1, lsn2) = lsn_args(call);
    Ok(datum::bool(lsn1 <= lsn2))
}

fn pg_lsn_ge(call: &Call<'_>) -> Result<Value> {
    let (lsn1, lsn2) = lsn_args(call);
    Ok(datum::bool(lsn1 >= lsn2))
}

fn pg_lsn_larger(call: &Call<'_>) -> Result<Value> {
    let (lsn1, lsn2) = lsn_args(call);
    Ok(lsn(if lsn1 > lsn2 { lsn1 } else { lsn2 }))
}

fn pg_lsn_smaller(call: &Call<'_>) -> Result<Value> {
    let (lsn1, lsn2) = lsn_args(call);
    Ok(lsn(if lsn1 < lsn2 { lsn1 } else { lsn2 }))
}

/// The comparison function of the B-tree operator class.
fn pg_lsn_cmp(call: &Call<'_>) -> Result<Value> {
    let (a, b) = lsn_args(call);
    Ok(datum::int32(a.cmp(&b) as i32))
}

/// The hash function of the hash operator class. The datum of a `pg_lsn`
/// has the bits of an `int8`, so `hashint8` is the hash.
fn pg_lsn_hash(call: &Call<'_>) -> Result<Value> {
    same_call(F_HASHINT8, call)
}

fn pg_lsn_hash_extended(call: &Call<'_>) -> Result<Value> {
    same_call(F_HASHINT8EXTENDED, call)
}

/// The count of bytes between two positions, as a `numeric`. The result is
/// from -(2^64 - 1) to 2^64 - 1, so no integer type holds it.
fn pg_lsn_mi(call: &Call<'_>) -> Result<Value> {
    let (lsn1, lsn2) = lsn_args(call);
    let buf = if lsn1 < lsn2 {
        format!("-{}", lsn2 - lsn1)
    } else {
        (lsn1 - lsn2).to_string()
    };
    numeric_in(call, buf)
}

/// Adds a count of bytes to a position. The count can be negative.
fn pg_lsn_pli(call: &Call<'_>) -> Result<Value> {
    let lsn = get_lsn(call.datum(0));
    let nbytes = call.datum(1);
    if numeric_is_nan(call, nbytes)? {
        return Err(ereport(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "cannot add NaN to pg_lsn",
        ));
    }
    let num = numeric_in(call, lsn.to_string())?;
    let res = call.oid_function_call(F_NUMERIC_ADD, 0, &[num, nbytes.clone()])?;
    call.oid_function_call(F_NUMERIC_PG_LSN, 0, &[res])
}

/// Subtracts a count of bytes from a position. The count can be negative.
fn pg_lsn_mii(call: &Call<'_>) -> Result<Value> {
    let lsn = get_lsn(call.datum(0));
    let nbytes = call.datum(1);
    if numeric_is_nan(call, nbytes)? {
        return Err(ereport(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "cannot subtract NaN from pg_lsn",
        ));
    }
    let num = numeric_in(call, lsn.to_string())?;
    let res = call.oid_function_call(F_NUMERIC_SUB, 0, &[num, nbytes.clone()])?;
    call.oid_function_call(F_NUMERIC_PG_LSN, 0, &[res])
}

/// `PG_GETARG_LSN` of the two arguments of an operator.
fn lsn_args(call: &Call<'_>) -> (u64, u64) {
    (get_lsn(call.datum(0)), get_lsn(call.datum(1)))
}

/// `DirectFunctionCall3(numeric_in, buf, 0, -1)`: the `numeric` that `buf`
/// is the text of.
fn numeric_in(call: &Call<'_>, buf: String) -> Result<Value> {
    call.oid_function_call(
        F_NUMERIC_IN,
        0,
        &[datum::cstring(buf), datum::oid(0), datum::int32(-1)],
    )
}

/// `numeric_is_nan` of `numeric.c`. That function is not a function of
/// pg_proc, so no call by oid reaches it. Only a NaN has the text `NaN`,
/// so the output function answers the same question. A call of the Rust
/// port of `numeric_is_nan` replaces this function.
fn numeric_is_nan(call: &Call<'_>, num: &Value) -> Result<bool> {
    let text = call.oid_function_call(F_NUMERIC_OUT, 0, std::slice::from_ref(num))?;
    Ok(datum::get_text(&text) == "NaN")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::functions::call::{oid_function_call, Site};
    use crate::functions::session::FixedSession;
    use crate::functions::tests::{error_of, i, run};
    use turso_pg_catalog::PgProc;

    fn lsn_of(text: &str) -> Value {
        run("pg_lsn_in", &[datum::cstring(text)])
    }

    fn text_of(value: Value) -> String {
        datum::get_text(&run("pg_lsn_out", &[value])).to_string()
    }

    fn flag(column: &str) -> Value {
        datum::bool(column == "t")
    }

    #[test]
    fn the_functions_of_other_files() {
        for (oid, symbol) in [
            (F_HASHINT8EXTENDED, "hashint8extended"),
            (F_HASHINT8, "hashint8"),
            (F_NUMERIC_IN, "numeric_in"),
            (F_NUMERIC_OUT, "numeric_out"),
            (F_NUMERIC_ADD, "numeric_add"),
            (F_NUMERIC_SUB, "numeric_sub"),
            (F_NUMERIC_PG_LSN, "numeric_pg_lsn"),
        ] {
            assert_eq!(PgProc::by_oid(oid).unwrap().prosrc, symbol);
        }
    }

    /// `select (s::pg_lsn - '0/0')::text, s::pg_lsn::text`.
    #[test]
    fn input_and_output() {
        for (input, number, output) in [
            ("0/0", 0_u64, "0/0"),
            (
                "FFFFFFFF/FFFFFFFF",
                18446744073709551615,
                "FFFFFFFF/FFFFFFFF",
            ),
            ("16/B374D848", 97500059720, "16/B374D848"),
            ("abc/def", 11802570132975, "ABC/DEF"),
            (
                "ABCDEF01/23456789",
                12379813738877118345,
                "ABCDEF01/23456789",
            ),
            (
                "7FFFFFFF/FFFFFFFF",
                9223372036854775807,
                "7FFFFFFF/FFFFFFFF",
            ),
            ("80000000/0", 9223372036854775808, "80000000/0"),
            ("00000001/00000010", 4294967312, "1/10"),
        ] {
            let value = lsn_of(input);
            assert_eq!(get_lsn(&value), number, "{input}");
            assert_eq!(value, lsn(number), "{input}");
            assert_eq!(text_of(value), output, "{input}");
        }
    }

    #[test]
    fn input_refuses() {
        for input in [
            "",
            "/",
            "0/",
            "/0",
            "G/0",
            "0/G",
            "123456789/0",
            "0/123456789",
            " 0/0",
            "0/0 ",
            "0x1/0",
            "-1/0",
            "+1/0",
            "0/0/0",
            "0-0",
            "0",
        ] {
            assert_eq!(
                error_of("pg_lsn_in", &[datum::cstring(input)]),
                (
                    "22P02",
                    format!("invalid input syntax for type pg_lsn: \"{input}\"")
                ),
                "{input}"
            );
        }
    }

    /// `select pg_lsn_send(s::pg_lsn)`. No statement can call
    /// `pg_lsn_recv`, so its test reads the bytes that `pg_lsn_send` gives.
    #[test]
    fn binary_form() {
        for (input, wire) in [
            ("0/0", [0_u8, 0, 0, 0, 0, 0, 0, 0]),
            (
                "FFFFFFFF/FFFFFFFF",
                [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff],
            ),
            ("16/B374D848", [0, 0, 0, 0x16, 0xb3, 0x74, 0xd8, 0x48]),
            ("80000000/1", [0x80, 0, 0, 0, 0, 0, 0, 1]),
        ] {
            let value = lsn_of(input);
            assert_eq!(
                run("pg_lsn_send", &[value.clone()]),
                datum::bytea(wire.to_vec())
            );
            assert_eq!(run("pg_lsn_recv", &[datum::bytea(wire.to_vec())]), value);
        }
        assert_eq!(
            error_of("pg_lsn_recv", &[datum::bytea(vec![0; 7])]),
            ("08P01", "insufficient data left in message".to_string())
        );
    }

    /// The columns: a, b, `=`, `<>`, `<`, `<=`, `>`, `>=`, `pg_lsn_cmp`,
    /// `pg_lsn_larger`, `pg_lsn_smaller`, `a - b`.
    const COMPARISONS: &str = "\
0/0|0/0|t|f|f|t|f|t|0|0/0|0/0|0
0/0|0/1|f|t|t|t|f|f|-1|0/1|0/0|-1
0/0|1/0|f|t|t|t|f|f|-1|1/0|0/0|-4294967296
0/0|7FFFFFFF/FFFFFFFF|f|t|t|t|f|f|-1|7FFFFFFF/FFFFFFFF|0/0|-9223372036854775807
0/0|80000000/0|f|t|t|t|f|f|-1|80000000/0|0/0|-9223372036854775808
0/0|FFFFFFFF/FFFFFFFF|f|t|t|t|f|f|-1|FFFFFFFF/FFFFFFFF|0/0|-18446744073709551615
0/1|0/0|f|t|f|f|t|t|1|0/1|0/0|1
0/1|0/1|t|f|f|t|f|t|0|0/1|0/1|0
0/1|1/0|f|t|t|t|f|f|-1|1/0|0/1|-4294967295
0/1|7FFFFFFF/FFFFFFFF|f|t|t|t|f|f|-1|7FFFFFFF/FFFFFFFF|0/1|-9223372036854775806
0/1|80000000/0|f|t|t|t|f|f|-1|80000000/0|0/1|-9223372036854775807
0/1|FFFFFFFF/FFFFFFFF|f|t|t|t|f|f|-1|FFFFFFFF/FFFFFFFF|0/1|-18446744073709551614
1/0|0/0|f|t|f|f|t|t|1|1/0|0/0|4294967296
1/0|0/1|f|t|f|f|t|t|1|1/0|0/1|4294967295
1/0|1/0|t|f|f|t|f|t|0|1/0|1/0|0
1/0|7FFFFFFF/FFFFFFFF|f|t|t|t|f|f|-1|7FFFFFFF/FFFFFFFF|1/0|-9223372032559808511
1/0|80000000/0|f|t|t|t|f|f|-1|80000000/0|1/0|-9223372032559808512
1/0|FFFFFFFF/FFFFFFFF|f|t|t|t|f|f|-1|FFFFFFFF/FFFFFFFF|1/0|-18446744069414584319
7FFFFFFF/FFFFFFFF|0/0|f|t|f|f|t|t|1|7FFFFFFF/FFFFFFFF|0/0|9223372036854775807
7FFFFFFF/FFFFFFFF|0/1|f|t|f|f|t|t|1|7FFFFFFF/FFFFFFFF|0/1|9223372036854775806
7FFFFFFF/FFFFFFFF|1/0|f|t|f|f|t|t|1|7FFFFFFF/FFFFFFFF|1/0|9223372032559808511
7FFFFFFF/FFFFFFFF|7FFFFFFF/FFFFFFFF|t|f|f|t|f|t|0|7FFFFFFF/FFFFFFFF|7FFFFFFF/FFFFFFFF|0
7FFFFFFF/FFFFFFFF|80000000/0|f|t|t|t|f|f|-1|80000000/0|7FFFFFFF/FFFFFFFF|-1
7FFFFFFF/FFFFFFFF|FFFFFFFF/FFFFFFFF|f|t|t|t|f|f|-1|FFFFFFFF/FFFFFFFF|7FFFFFFF/FFFFFFFF|-9223372036854775808
80000000/0|0/0|f|t|f|f|t|t|1|80000000/0|0/0|9223372036854775808
80000000/0|0/1|f|t|f|f|t|t|1|80000000/0|0/1|9223372036854775807
80000000/0|1/0|f|t|f|f|t|t|1|80000000/0|1/0|9223372032559808512
80000000/0|7FFFFFFF/FFFFFFFF|f|t|f|f|t|t|1|80000000/0|7FFFFFFF/FFFFFFFF|1
80000000/0|80000000/0|t|f|f|t|f|t|0|80000000/0|80000000/0|0
80000000/0|FFFFFFFF/FFFFFFFF|f|t|t|t|f|f|-1|FFFFFFFF/FFFFFFFF|80000000/0|-9223372036854775807
FFFFFFFF/FFFFFFFF|0/0|f|t|f|f|t|t|1|FFFFFFFF/FFFFFFFF|0/0|18446744073709551615
FFFFFFFF/FFFFFFFF|0/1|f|t|f|f|t|t|1|FFFFFFFF/FFFFFFFF|0/1|18446744073709551614
FFFFFFFF/FFFFFFFF|1/0|f|t|f|f|t|t|1|FFFFFFFF/FFFFFFFF|1/0|18446744069414584319
FFFFFFFF/FFFFFFFF|7FFFFFFF/FFFFFFFF|f|t|f|f|t|t|1|FFFFFFFF/FFFFFFFF|7FFFFFFF/FFFFFFFF|9223372036854775808
FFFFFFFF/FFFFFFFF|80000000/0|f|t|f|f|t|t|1|FFFFFFFF/FFFFFFFF|80000000/0|9223372036854775807
FFFFFFFF/FFFFFFFF|FFFFFFFF/FFFFFFFF|t|f|f|t|f|t|0|FFFFFFFF/FFFFFFFF|FFFFFFFF/FFFFFFFF|0";

    #[test]
    fn comparisons() {
        for line in COMPARISONS.lines() {
            let columns: Vec<&str> = line.split('|').collect();
            let args = [lsn_of(columns[0]), lsn_of(columns[1])];
            for (symbol, column) in [
                ("pg_lsn_eq", 2),
                ("pg_lsn_ne", 3),
                ("pg_lsn_lt", 4),
                ("pg_lsn_le", 5),
                ("pg_lsn_gt", 6),
                ("pg_lsn_ge", 7),
            ] {
                assert_eq!(run(symbol, &args), flag(columns[column]), "{symbol} {line}");
            }
            assert_eq!(
                run("pg_lsn_cmp", &args),
                i(columns[8].parse::<i32>().unwrap()),
                "{line}"
            );
            assert_eq!(text_of(run("pg_lsn_larger", &args)), columns[9], "{line}");
            assert_eq!(text_of(run("pg_lsn_smaller", &args)), columns[10], "{line}");
        }
    }

    /// `select pg_lsn_hash(s), pg_lsn_hash_extended(s, 0)`, then the seeds 1
    /// and -7046029254386353131.
    #[test]
    fn hash() {
        for (input, hash, seed0, seed1, seed2) in [
            (
                "0/0",
                -272711505_i32,
                4154612158245552303_i64,
                434346878670890809_i64,
                6040081407837759822_i64,
            ),
            (
                "0/1",
                -1905060026,
                -3670598878359251130,
                -7620678293940249823,
                3847178503053974423,
            ),
            (
                "1/0",
                -1905060026,
                -3670598878359251130,
                -7620678293940249823,
                3847178503053974423,
            ),
            (
                "16/B374D848",
                -570699069,
                -8559041382436842813,
                -5759728050867993672,
                2321192078920696329,
            ),
            (
                "7FFFFFFF/FFFFFFFF",
                -1524351049,
                1977219185673256887,
                3044001184559810835,
                -1722867377629226331,
            ),
            (
                "80000000/0",
                -96758253,
                -9109110466470504941,
                2560836655869490746,
                -2725116279677566641,
            ),
            (
                "FFFFFFFF/FFFFFFFF",
                385747274,
                -1888257769727981238,
                3987656643895367148,
                5595689452492215845,
            ),
        ] {
            let value = lsn_of(input);
            assert_eq!(run("pg_lsn_hash", &[value.clone()]), i(hash), "{input}");
            for (seed, expected) in [(0, seed0), (1, seed1), (-7046029254386353131_i64, seed2)] {
                assert_eq!(
                    run("pg_lsn_hash_extended", &[value.clone(), i(seed)]),
                    i(expected),
                    "{input} {seed}"
                );
            }
        }
    }

    const OUT_OF_RANGE: &str = "22023 pg_lsn out of range";
    const ADD_NAN: &str = "0A000 cannot add NaN to pg_lsn";
    const SUBTRACT_NAN: &str = "0A000 cannot subtract NaN from pg_lsn";
    const INFINITY: &str = "0A000 cannot convert infinity to pg_lsn";

    /// The columns: the position, the count of bytes, the result of `+`,
    /// the result of `-`. A result is `OK` and the text of the position, or
    /// the SQLSTATE and the message.
    const PLUS_AND_MINUS: &[(&str, &str, &str, &str)] = &[
        ("0/0", "0", "OK 0/0", "OK 0/0"),
        ("0/0", "1", "OK 0/1", OUT_OF_RANGE),
        ("0/0", "-1", OUT_OF_RANGE, "OK 0/1"),
        ("0/0", "16", "OK 0/10", OUT_OF_RANGE),
        ("0/0", "0.4", "OK 0/0", "OK 0/0"),
        ("0/0", "0.5", "OK 0/1", OUT_OF_RANGE),
        ("0/0", "-0.5", OUT_OF_RANGE, "OK 0/1"),
        ("0/0", "1.5", "OK 0/2", OUT_OF_RANGE),
        (
            "0/0",
            "18446744073709551615",
            "OK FFFFFFFF/FFFFFFFF",
            OUT_OF_RANGE,
        ),
        (
            "0/0",
            "-18446744073709551615",
            OUT_OF_RANGE,
            "OK FFFFFFFF/FFFFFFFF",
        ),
        ("0/0", "18446744073709551616", OUT_OF_RANGE, OUT_OF_RANGE),
        ("0/0", "NaN", ADD_NAN, SUBTRACT_NAN),
        ("0/0", "Infinity", INFINITY, INFINITY),
        ("0/0", "-Infinity", INFINITY, INFINITY),
        ("0/0", "1e30", OUT_OF_RANGE, OUT_OF_RANGE),
        ("0/1", "0", "OK 0/1", "OK 0/1"),
        ("0/1", "1", "OK 0/2", "OK 0/0"),
        ("0/1", "-1", "OK 0/0", "OK 0/2"),
        ("0/1", "16", "OK 0/11", OUT_OF_RANGE),
        ("0/1", "0.4", "OK 0/1", "OK 0/1"),
        ("0/1", "0.5", "OK 0/2", "OK 0/1"),
        ("0/1", "-0.5", "OK 0/1", "OK 0/2"),
        ("0/1", "1.5", "OK 0/3", OUT_OF_RANGE),
        ("0/1", "18446744073709551615", OUT_OF_RANGE, OUT_OF_RANGE),
        ("0/1", "-18446744073709551615", OUT_OF_RANGE, OUT_OF_RANGE),
        ("0/1", "NaN", ADD_NAN, SUBTRACT_NAN),
        ("16/B374D848", "0", "OK 16/B374D848", "OK 16/B374D848"),
        ("16/B374D848", "1", "OK 16/B374D849", "OK 16/B374D847"),
        ("16/B374D848", "-1", "OK 16/B374D847", "OK 16/B374D849"),
        ("16/B374D848", "16", "OK 16/B374D858", "OK 16/B374D838"),
        ("16/B374D848", "0.4", "OK 16/B374D848", "OK 16/B374D848"),
        ("16/B374D848", "0.5", "OK 16/B374D849", "OK 16/B374D848"),
        ("16/B374D848", "-0.5", "OK 16/B374D848", "OK 16/B374D849"),
        ("16/B374D848", "1.5", "OK 16/B374D84A", "OK 16/B374D847"),
        (
            "16/B374D848",
            "18446744073709551615",
            OUT_OF_RANGE,
            OUT_OF_RANGE,
        ),
        ("16/B374D848", "Infinity", INFINITY, INFINITY),
        ("16/B374D848", "1e30", OUT_OF_RANGE, OUT_OF_RANGE),
        (
            "FFFFFFFF/FFFFFFFF",
            "0",
            "OK FFFFFFFF/FFFFFFFF",
            "OK FFFFFFFF/FFFFFFFF",
        ),
        (
            "FFFFFFFF/FFFFFFFF",
            "1",
            OUT_OF_RANGE,
            "OK FFFFFFFF/FFFFFFFE",
        ),
        (
            "FFFFFFFF/FFFFFFFF",
            "-1",
            "OK FFFFFFFF/FFFFFFFE",
            OUT_OF_RANGE,
        ),
        (
            "FFFFFFFF/FFFFFFFF",
            "16",
            OUT_OF_RANGE,
            "OK FFFFFFFF/FFFFFFEF",
        ),
        (
            "FFFFFFFF/FFFFFFFF",
            "0.4",
            "OK FFFFFFFF/FFFFFFFF",
            "OK FFFFFFFF/FFFFFFFF",
        ),
        (
            "FFFFFFFF/FFFFFFFF",
            "0.5",
            OUT_OF_RANGE,
            "OK FFFFFFFF/FFFFFFFF",
        ),
        (
            "FFFFFFFF/FFFFFFFF",
            "-0.5",
            "OK FFFFFFFF/FFFFFFFF",
            OUT_OF_RANGE,
        ),
        (
            "FFFFFFFF/FFFFFFFF",
            "1.5",
            OUT_OF_RANGE,
            "OK FFFFFFFF/FFFFFFFE",
        ),
        (
            "FFFFFFFF/FFFFFFFF",
            "18446744073709551615",
            OUT_OF_RANGE,
            "OK 0/0",
        ),
        (
            "FFFFFFFF/FFFFFFFF",
            "-18446744073709551615",
            "OK 0/0",
            OUT_OF_RANGE,
        ),
        (
            "FFFFFFFF/FFFFFFFF",
            "18446744073709551616",
            OUT_OF_RANGE,
            OUT_OF_RANGE,
        ),
        ("FFFFFFFF/FFFFFFFF", "NaN", ADD_NAN, SUBTRACT_NAN),
        ("FFFFFFFF/FFFFFFFF", "-Infinity", INFINITY, INFINITY),
        ("80000000/0", "0", "OK 80000000/0", "OK 80000000/0"),
        ("80000000/0", "1", "OK 80000000/1", "OK 7FFFFFFF/FFFFFFFF"),
        ("80000000/0", "-1", "OK 7FFFFFFF/FFFFFFFF", "OK 80000000/1"),
        ("80000000/0", "16", "OK 80000000/10", "OK 7FFFFFFF/FFFFFFF0"),
        ("80000000/0", "0.5", "OK 80000000/1", "OK 80000000/0"),
        ("80000000/0", "-0.5", "OK 80000000/0", "OK 80000000/1"),
        ("80000000/0", "1.5", "OK 80000000/2", "OK 7FFFFFFF/FFFFFFFF"),
        (
            "80000000/0",
            "18446744073709551615",
            OUT_OF_RANGE,
            OUT_OF_RANGE,
        ),
    ];

    /// The arithmetic calls the functions of `numeric` by oid. While those
    /// functions have no port, the arithmetic fails with 0A000. When they
    /// have ports, this test compares the arithmetic with the server.
    #[test]
    fn arithmetic_with_numeric() {
        let session = FixedSession::default();
        let call_function = |function: Oid, args: &[Value]| {
            oid_function_call(function, &Site::DIRECT, &session, args)
        };
        let numeric_is_ported = [
            F_NUMERIC_IN,
            F_NUMERIC_OUT,
            F_NUMERIC_ADD,
            F_NUMERIC_SUB,
            F_NUMERIC_PG_LSN,
        ]
        .into_iter()
        .all(|function| crate::functions::implementation(function).is_some());
        if !numeric_is_ported {
            for symbol in ["pg_lsn_mi", "pg_lsn_pli", "pg_lsn_mii"] {
                let (code, _) = error_of(symbol, &[lsn(1), lsn(0)]);
                assert_eq!(code, "0A000", "{symbol}");
            }
            return;
        }
        for line in COMPARISONS.lines() {
            let columns: Vec<&str> = line.split('|').collect();
            let difference = run("pg_lsn_mi", &[lsn_of(columns[0]), lsn_of(columns[1])]);
            assert_eq!(
                call_function(F_NUMERIC_OUT, &[difference]).unwrap(),
                datum::cstring(columns[11]),
                "{line}"
            );
        }
        for (position, nbytes, plus, minus) in PLUS_AND_MINUS {
            let numeric =
                call_function(F_NUMERIC_IN, &[datum::cstring(*nbytes), i(0), i(-1)]).unwrap();
            for (symbol, expected) in [("pg_lsn_pli", plus), ("pg_lsn_mii", minus)] {
                let args = [lsn_of(position), numeric.clone()];
                let actual = match crate::functions::tests::call(symbol, &args) {
                    Ok(value) => format!("OK {}", text_of(value)),
                    Err(_) => {
                        let (code, message) = error_of(symbol, &args);
                        format!("{code} {message}")
                    }
                };
                assert_eq!(&actual, expected, "{symbol} {position} {nbytes}");
            }
        }
    }
}
