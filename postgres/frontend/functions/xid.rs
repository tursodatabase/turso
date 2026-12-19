//! Ports of `src/backend/utils/adt/xid.c`: the functions of `xid`, `xid8`
//! and `cid`.
//!
//! # The stored form
//!
//! An `xid` (a `TransactionId`) and a `cid` (a `CommandId`) are an integer
//! from 0 to 4294967295, as [crate::functions::datum] says: [crate::functions::datum::get_oid]
//! reads one and [crate::functions::datum::oid] writes one.
//!
//! An `xid8` is PostgreSQL's `FullTransactionId`, an unsigned 64-bit
//! number. Its datum is the `int8` with the same 64 bits, as
//! `FullTransactionIdGetDatum` makes it. [get_xid8] reads it and [xid8]
//! writes it. The order of the type is the order of the unsigned numbers.
//!
//! Not done:
//! - `xid_age`: it reads the latest transaction id of the transaction
//!   system (`GetStableLatestTransactionId`).
//! - `mxid_age`: it reads the next multixact id of the transaction system
//!   (`ReadNextMultiXactId`).
//!
//! Not here: `xidComparator` and `xidLogicalComparator`. They are not
//! functions of pg_proc, and no port calls them.

use turso_core::{Result, Value};
use turso_pg_catalog::Oid;

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{
    ereport, ERRCODE_INVALID_TEXT_REPRESENTATION, ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
};
use crate::functions::hashfn::{
    hash_bytes_uint32, hash_bytes_uint32_extended, hash_datum, hash_extended_datum,
};
use crate::functions::numutils::isspace;
use crate::functions::numutils::uint32in;
use crate::functions::pqformat::pq_copymsgbytes;
use crate::functions::pseudotypes::same_call;
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![
    xidin,
    xidout,
    xidrecv,
    xidsend,
    xideq,
    xidneq,
    hashxid,
    hashxidextended,
    xid8toxid,
    xid8in,
    xid8out,
    xid8recv,
    xid8send,
    xid8eq,
    xid8ne,
    xid8lt,
    xid8gt,
    xid8le,
    xid8ge,
    xid8cmp,
    hashxid8,
    hashxid8extended,
    xid8_larger,
    xid8_smaller,
    cidin,
    cidout,
    cidrecv,
    cidsend,
    cideq,
    hashcid,
    hashcidextended,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// `DatumGetFullTransactionId`, as the number of `U64FromFullTransactionId`.
fn get_xid8(value: &Value) -> u64 {
    datum::get_int64(value) as u64
}

/// `FullTransactionIdGetDatum` of `FullTransactionIdFromU64(value)`.
fn xid8(value: u64) -> Value {
    datum::int64(value as i64)
}

// The pg_proc rows of the functions of `hashfunc.c` that the C code runs
// in place of a hash function of `xid8`.
const F_HASHINT8EXTENDED: Oid = 442;
const F_HASHINT8: Oid = 949;

fn xidin(call: &Call<'_>) -> Result<Value> {
    Ok(datum::oid(uint32in(call.cstring(0), "xid")?))
}

fn xidout(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(call.oid(0).to_string()))
}

fn xidrecv(call: &Call<'_>) -> Result<Value> {
    let bytes = pq_copymsgbytes::<4>(call.bytea(0))?;
    Ok(datum::oid(u32::from_be_bytes(bytes)))
}

fn xidsend(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(call.oid(0).to_be_bytes().to_vec()))
}

/// `xideq` is also the function of `xideqint4(xid, int4)`.
fn xideq(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(
        transaction_id(call, 0) == transaction_id(call, 1),
    ))
}

/// `xidneq` is also the function of `xidneqint4(xid, int4)`.
fn xidneq(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(
        transaction_id(call, 0) != transaction_id(call, 1),
    ))
}

/// `PG_GETARG_TRANSACTIONID`: the 32 bits of the argument as an unsigned
/// number. The argument can be an `xid` or an `int4`: the rows
/// `xideqint4` and `xidneqint4` of pg_proc give an `int4` to `xideq` and
/// `xidneq`, and PostgreSQL reads the same 32 bits of the Datum, so that
/// -1 is 4294967295.
fn transaction_id(call: &Call<'_>, n: usize) -> u32 {
    datum::get_oid(&datum::relabel_int32(
        call.datum(n),
        datum::Int32Form::Unsigned,
    ))
}

fn hashxid(call: &Call<'_>) -> Result<Value> {
    Ok(hash_datum(hash_bytes_uint32(call.oid(0))))
}

fn hashxidextended(call: &Call<'_>) -> Result<Value> {
    Ok(hash_extended_datum(hash_bytes_uint32_extended(
        call.oid(0),
        call.int64(1) as u64,
    )))
}

/// The cast from `xid8` to `xid`: the low 32 bits.
fn xid8toxid(call: &Call<'_>) -> Result<Value> {
    Ok(datum::oid(get_xid8(call.datum(0)) as u32))
}

fn xid8in(call: &Call<'_>) -> Result<Value> {
    Ok(xid8(uint64in_subr(call.cstring(0), "xid8")?))
}

fn xid8out(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(get_xid8(call.datum(0)).to_string()))
}

fn xid8recv(call: &Call<'_>) -> Result<Value> {
    let bytes = pq_copymsgbytes::<8>(call.bytea(0))?;
    Ok(xid8(u64::from_be_bytes(bytes)))
}

fn xid8send(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(get_xid8(call.datum(0)).to_be_bytes().to_vec()))
}

fn xid8eq(call: &Call<'_>) -> Result<Value> {
    let (fxid1, fxid2) = xid8_args(call);
    Ok(datum::bool(fxid1 == fxid2))
}

fn xid8ne(call: &Call<'_>) -> Result<Value> {
    let (fxid1, fxid2) = xid8_args(call);
    Ok(datum::bool(fxid1 != fxid2))
}

fn xid8lt(call: &Call<'_>) -> Result<Value> {
    let (fxid1, fxid2) = xid8_args(call);
    Ok(datum::bool(fxid1 < fxid2))
}

fn xid8gt(call: &Call<'_>) -> Result<Value> {
    let (fxid1, fxid2) = xid8_args(call);
    Ok(datum::bool(fxid1 > fxid2))
}

fn xid8le(call: &Call<'_>) -> Result<Value> {
    let (fxid1, fxid2) = xid8_args(call);
    Ok(datum::bool(fxid1 <= fxid2))
}

fn xid8ge(call: &Call<'_>) -> Result<Value> {
    let (fxid1, fxid2) = xid8_args(call);
    Ok(datum::bool(fxid1 >= fxid2))
}

fn xid8cmp(call: &Call<'_>) -> Result<Value> {
    let (fxid1, fxid2) = xid8_args(call);
    Ok(datum::int32(fxid1.cmp(&fxid2) as i32))
}

/// The datum of an `xid8` has the bits of an `int8`, so `hashint8` is the
/// hash.
fn hashxid8(call: &Call<'_>) -> Result<Value> {
    same_call(F_HASHINT8, call)
}

fn hashxid8extended(call: &Call<'_>) -> Result<Value> {
    same_call(F_HASHINT8EXTENDED, call)
}

fn xid8_larger(call: &Call<'_>) -> Result<Value> {
    let (fxid1, fxid2) = xid8_args(call);
    Ok(xid8(if fxid1 > fxid2 { fxid1 } else { fxid2 }))
}

fn xid8_smaller(call: &Call<'_>) -> Result<Value> {
    let (fxid1, fxid2) = xid8_args(call);
    Ok(xid8(if fxid1 < fxid2 { fxid1 } else { fxid2 }))
}

fn cidin(call: &Call<'_>) -> Result<Value> {
    Ok(datum::oid(uint32in(call.cstring(0), "cid")?))
}

fn cidout(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(call.oid(0).to_string()))
}

fn cidrecv(call: &Call<'_>) -> Result<Value> {
    let bytes = pq_copymsgbytes::<4>(call.bytea(0))?;
    Ok(datum::oid(u32::from_be_bytes(bytes)))
}

fn cidsend(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(call.oid(0).to_be_bytes().to_vec()))
}

fn cideq(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.oid(0) == call.oid(1)))
}

fn hashcid(call: &Call<'_>) -> Result<Value> {
    Ok(hash_datum(hash_bytes_uint32(call.oid(0))))
}

fn hashcidextended(call: &Call<'_>) -> Result<Value> {
    Ok(hash_extended_datum(hash_bytes_uint32_extended(
        call.oid(0),
        call.int64(1) as u64,
    )))
}

/// `PG_GETARG_FULLTRANSACTIONID` of the two arguments of an operator.
fn xid8_args(call: &Call<'_>) -> (u64, u64) {
    (get_xid8(call.datum(0)), get_xid8(call.datum(1)))
}

/// `uint64in_subr` of `numutils.c` with a NULL `endloc`: the unsigned
/// 64-bit number that all of `s` is the text of. Only spaces can follow the
/// number. `typname` is the name of the type in the messages.
///
/// The text is what C's `strtoull` reads with the base 0, as
/// [crate::functions::numutils::uint32in_subr] says. A number with a minus sign is the
/// two's complement of its digits, so `-1` is 18446744073709551615.
fn uint64in_subr(s: &str, typname: &str) -> Result<u64> {
    let invalid_syntax = || {
        ereport(
            ERRCODE_INVALID_TEXT_REPRESENTATION,
            format!("invalid input syntax for type {typname}: \"{s}\""),
        )
    };
    let Some((result, overflow, end)) = strtoul(s.as_bytes(), 0) else {
        return Err(invalid_syntax());
    };
    if overflow {
        return Err(ereport(
            ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
            format!("value \"{s}\" is out of range for type {typname}"),
        ));
    }
    if s.as_bytes()[end..].iter().any(|&byte| !isspace(byte)) {
        return Err(invalid_syntax());
    }
    Ok(result)
}

/// glibc's `strtoul(s, &endptr, base)` for a 64-bit `unsigned long`, with
/// the base 0 or 10: the value, whether the digits are more than the type
/// holds (`ERANGE`), and the offset of the first byte after the number.
/// None when `s` has no number at its start (`endptr == s`).
///
/// With the base 0 the prefix of the digits gives the base: `0x` for 16,
/// `0b` for 2, `0` for 8.
// FIXME(pg-libc): PostgreSQL calls the `strtoul` of the C library. This is
// the `strtoul` of glibc 2.38 and later, which reads the binary prefix `0b`
// of C23 with the base 0. An older glibc and other C libraries refuse
// `0b11`. This function is a copy of the private `strtoul` of `numutils.rs` with
// a base argument: one function in `numutils.rs` replaces both.
pub(super) fn strtoul(s: &[u8], base: u64) -> Option<(u64, bool, usize)> {
    assert!(base == 0 || base == 10, "the base {base} has no caller");
    // The byte at `ptr`, or the NUL that ends a C string.
    let at = |ptr: usize| s.get(ptr).copied().unwrap_or(0);
    let mut ptr = 0;
    while isspace(at(ptr)) {
        ptr += 1;
    }
    let negative = at(ptr) == b'-';
    if negative || at(ptr) == b'+' {
        ptr += 1;
    }
    let base = match (base, at(ptr), at(ptr + 1)) {
        (10, _, _) => 10,
        (_, b'0', b'x' | b'X') => 16,
        (_, b'0', b'b' | b'B') => 2,
        (_, b'0', _) => 8,
        _ => 10,
    };
    if base == 16 || base == 2 {
        ptr += 2;
    }
    let save = ptr;
    let mut value: u64 = 0;
    let mut overflow = false;
    while let Some(digit) = char::from(at(ptr))
        .to_digit(16)
        .filter(|&digit| u64::from(digit) < base)
    {
        match value
            .checked_mul(base)
            .and_then(|value| value.checked_add(u64::from(digit)))
        {
            Some(next) => value = next,
            None => overflow = true,
        }
        ptr += 1;
    }
    if ptr == save {
        // `0x` or `0b` with no digit after it is the number 0, and the
        // letter follows the number. Any other text has no number.
        return (base == 16 || base == 2).then(|| (0, false, save - 1));
    }
    if overflow {
        return Some((u64::MAX, true, ptr));
    }
    Some((
        if negative {
            value.wrapping_neg()
        } else {
            value
        },
        false,
        ptr,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::functions::tests::{error_of, i, run};
    use turso_pg_catalog::PgProc;

    /// `xideqint4` and `xidneqint4` read the `int4` as the unsigned number
    /// with the same 32 bits, as PostgreSQL does.
    #[test]
    fn xideq_reads_an_int4_as_an_unsigned_number() {
        let xid = |n: u32| datum::oid(n);
        let eq = |a, b| run("xideq", &[a, b]);
        let neq = |a, b| run("xidneq", &[a, b]);
        assert_eq!(eq(xid(4294967295), i(-1)), datum::bool(true));
        assert_eq!(eq(xid(1), i(-7)), datum::bool(false));
        assert_eq!(eq(xid(2147483648), i(-2147483648)), datum::bool(true));
        assert_eq!(neq(xid(4294967289), i(-7)), datum::bool(false));
        assert_eq!(neq(xid(1), i(-2147483648)), datum::bool(true));
    }

    #[test]
    fn the_functions_of_other_files() {
        assert_eq!(PgProc::by_oid(F_HASHINT8).unwrap().prosrc, "hashint8");
        assert_eq!(
            PgProc::by_oid(F_HASHINT8EXTENDED).unwrap().prosrc,
            "hashint8extended"
        );
    }

    /// The columns: the input, then the result of the input function of
    /// `xid` and `cid`, then that of `xid8`. A result is the number, or
    /// `range` for SQLSTATE 22003, or `syntax` for SQLSTATE 22P02.
    const INPUT: &[(&str, &str, &str)] = &[
        ("0", "0", "0"),
        ("1", "1", "1"),
        ("4294967295", "4294967295", "4294967295"),
        ("4294967296", "range", "4294967296"),
        ("-1", "4294967295", "18446744073709551615"),
        ("-2147483648", "2147483648", "18446744071562067968"),
        ("-2147483649", "range", "18446744071562067967"),
        ("0x10", "16", "16"),
        ("010", "8", "8"),
        ("0b11", "3", "3"),
        (" 12 ", "12", "12"),
        ("12x", "syntax", "syntax"),
        ("", "syntax", "syntax"),
        ("x", "syntax", "syntax"),
        ("+5", "5", "5"),
        ("18446744073709551615", "4294967295", "18446744073709551615"),
        ("18446744073709551616", "range", "range"),
        ("-18446744073709551615", "1", "1"),
        ("-18446744073709551616", "range", "range"),
        ("9223372036854775808", "range", "9223372036854775808"),
        ("0xFFFFFFFFFFFFFFFF", "4294967295", "18446744073709551615"),
        ("1 2", "syntax", "syntax"),
        ("0x", "syntax", "syntax"),
        ("- 1", "syntax", "syntax"),
        ("\t7\n", "7", "7"),
    ];

    #[test]
    fn input_and_output() {
        for (input, narrow, wide) in INPUT {
            for (typname, input_function, output_function, expected) in [
                ("xid", "xidin", "xidout", narrow),
                ("cid", "cidin", "cidout", narrow),
                ("xid8", "xid8in", "xid8out", wide),
            ] {
                let args = [datum::cstring(*input)];
                match *expected {
                    "range" => assert_eq!(
                        error_of(input_function, &args),
                        (
                            "22003",
                            format!("value \"{input}\" is out of range for type {typname}")
                        )
                    ),
                    "syntax" => assert_eq!(
                        error_of(input_function, &args),
                        (
                            "22P02",
                            format!("invalid input syntax for type {typname}: \"{input}\"")
                        )
                    ),
                    number => {
                        let value = run(input_function, &args);
                        assert_eq!(
                            run(output_function, &[value]),
                            datum::cstring(number),
                            "{typname} {input:?}"
                        );
                    }
                }
            }
        }
    }

    /// `select xidsend('305419896'), cidsend('4294967295'),
    /// xid8send('18446744073709551615'), xid8send('1311768467463790320')`.
    /// No statement can call a `recv` function, so those tests read the
    /// bytes that the `send` functions give.
    #[test]
    fn binary_form() {
        let wire = vec![0x12, 0x34, 0x56, 0x78];
        assert_eq!(run("xidsend", &[i(305419896)]), datum::bytea(wire.clone()));
        assert_eq!(run("xidrecv", &[datum::bytea(wire)]), i(305419896));
        let wire = vec![0xff; 4];
        assert_eq!(
            run("cidsend", &[i(4294967295_i64)]),
            datum::bytea(wire.clone())
        );
        assert_eq!(run("cidrecv", &[datum::bytea(wire)]), i(4294967295_i64));
        let wire = vec![0xff; 8];
        assert_eq!(
            run("xid8send", &[xid8(u64::MAX)]),
            datum::bytea(wire.clone())
        );
        assert_eq!(run("xid8recv", &[datum::bytea(wire)]), xid8(u64::MAX));
        let wire = vec![0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0];
        assert_eq!(
            run("xid8send", &[xid8(1311768467463790320)]),
            datum::bytea(wire.clone())
        );
        assert_eq!(
            run("xid8recv", &[datum::bytea(wire)]),
            xid8(1311768467463790320)
        );
        for symbol in ["xidrecv", "cidrecv", "xid8recv"] {
            assert_eq!(
                error_of(symbol, &[datum::bytea(vec![0; 3])]),
                ("08P01", "insufficient data left in message".to_string())
            );
        }
    }

    #[test]
    fn xid_and_cid_are_equal_or_not() {
        let values = [0_i64, 1, 4294967295];
        for a in values {
            for b in values {
                let args = [i(a), i(b)];
                assert_eq!(run("xideq", &args), datum::bool(a == b));
                assert_eq!(run("xidneq", &args), datum::bool(a != b));
                assert_eq!(run("cideq", &args), datum::bool(a == b));
            }
        }
    }

    /// `select hashxid(s), hashxidextended(s, 0)`, then the seeds 1 and
    /// -7046029254386353131. The server gave the same numbers for `cid`.
    #[test]
    fn hash_of_xid_and_cid() {
        for (value, hash, seed0, seed1, seed2) in [
            (
                0_i64,
                -272711505_i32,
                4154612158245552303_i64,
                434346878670890809_i64,
                6040081407837759822_i64,
            ),
            (
                1,
                -1905060026,
                -3670598878359251130,
                -7620678293940249823,
                3847178503053974423,
            ),
            (
                305419896,
                2056029207,
                -8562654465213299689,
                -229909693224922051,
                -8649448488653229766,
            ),
            (
                2147483648,
                -1524351049,
                1977219185673256887,
                3044001184559810835,
                -1722867377629226331,
            ),
            (
                4294967295,
                385747274,
                -1888257769727981238,
                3987656643895367148,
                5595689452492215845,
            ),
        ] {
            for (function, extended) in [
                ("hashxid", "hashxidextended"),
                ("hashcid", "hashcidextended"),
            ] {
                assert_eq!(run(function, &[i(value)]), i(hash), "{value}");
                for (seed, expected) in [(0, seed0), (1, seed1), (-7046029254386353131_i64, seed2)]
                {
                    assert_eq!(
                        run(extended, &[i(value), i(seed)]),
                        i(expected),
                        "{value} {seed}"
                    );
                }
            }
        }
    }

    /// The columns: a, b, `=`, `<>`, `<`, `<=`, `>`, `>=`, `xid8cmp`,
    /// `xid8_larger`, `xid8_smaller`.
    const COMPARISONS: &str = "\
0|0|t|f|f|t|f|t|0|0|0
0|1|f|t|t|t|f|f|-1|1|0
0|4294967296|f|t|t|t|f|f|-1|4294967296|0
0|9223372036854775807|f|t|t|t|f|f|-1|9223372036854775807|0
0|9223372036854775808|f|t|t|t|f|f|-1|9223372036854775808|0
0|18446744073709551615|f|t|t|t|f|f|-1|18446744073709551615|0
1|0|f|t|f|f|t|t|1|1|0
1|1|t|f|f|t|f|t|0|1|1
1|4294967296|f|t|t|t|f|f|-1|4294967296|1
1|9223372036854775807|f|t|t|t|f|f|-1|9223372036854775807|1
1|9223372036854775808|f|t|t|t|f|f|-1|9223372036854775808|1
1|18446744073709551615|f|t|t|t|f|f|-1|18446744073709551615|1
4294967296|0|f|t|f|f|t|t|1|4294967296|0
4294967296|1|f|t|f|f|t|t|1|4294967296|1
4294967296|4294967296|t|f|f|t|f|t|0|4294967296|4294967296
4294967296|9223372036854775807|f|t|t|t|f|f|-1|9223372036854775807|4294967296
4294967296|9223372036854775808|f|t|t|t|f|f|-1|9223372036854775808|4294967296
4294967296|18446744073709551615|f|t|t|t|f|f|-1|18446744073709551615|4294967296
9223372036854775807|0|f|t|f|f|t|t|1|9223372036854775807|0
9223372036854775807|1|f|t|f|f|t|t|1|9223372036854775807|1
9223372036854775807|4294967296|f|t|f|f|t|t|1|9223372036854775807|4294967296
9223372036854775807|9223372036854775807|t|f|f|t|f|t|0|9223372036854775807|9223372036854775807
9223372036854775807|9223372036854775808|f|t|t|t|f|f|-1|9223372036854775808|9223372036854775807
9223372036854775807|18446744073709551615|f|t|t|t|f|f|-1|18446744073709551615|9223372036854775807
9223372036854775808|0|f|t|f|f|t|t|1|9223372036854775808|0
9223372036854775808|1|f|t|f|f|t|t|1|9223372036854775808|1
9223372036854775808|4294967296|f|t|f|f|t|t|1|9223372036854775808|4294967296
9223372036854775808|9223372036854775807|f|t|f|f|t|t|1|9223372036854775808|9223372036854775807
9223372036854775808|9223372036854775808|t|f|f|t|f|t|0|9223372036854775808|9223372036854775808
9223372036854775808|18446744073709551615|f|t|t|t|f|f|-1|18446744073709551615|9223372036854775808
18446744073709551615|0|f|t|f|f|t|t|1|18446744073709551615|0
18446744073709551615|1|f|t|f|f|t|t|1|18446744073709551615|1
18446744073709551615|4294967296|f|t|f|f|t|t|1|18446744073709551615|4294967296
18446744073709551615|9223372036854775807|f|t|f|f|t|t|1|18446744073709551615|9223372036854775807
18446744073709551615|9223372036854775808|f|t|f|f|t|t|1|18446744073709551615|9223372036854775808
18446744073709551615|18446744073709551615|t|f|f|t|f|t|0|18446744073709551615|18446744073709551615";

    #[test]
    fn comparisons_of_xid8() {
        let number = |column: &str| xid8(column.parse().unwrap());
        for line in COMPARISONS.lines() {
            let columns: Vec<&str> = line.split('|').collect();
            let args = [number(columns[0]), number(columns[1])];
            for (symbol, column) in [
                ("xid8eq", 2),
                ("xid8ne", 3),
                ("xid8lt", 4),
                ("xid8le", 5),
                ("xid8gt", 6),
                ("xid8ge", 7),
            ] {
                assert_eq!(
                    run(symbol, &args),
                    datum::bool(columns[column] == "t"),
                    "{symbol} {line}"
                );
            }
            assert_eq!(
                run("xid8cmp", &args),
                i(columns[8].parse::<i32>().unwrap()),
                "{line}"
            );
            assert_eq!(run("xid8_larger", &args), number(columns[9]), "{line}");
            assert_eq!(run("xid8_smaller", &args), number(columns[10]), "{line}");
        }
    }

    /// `select hashxid8(s), hashxid8extended(s, 0)`, then the seeds 1 and
    /// -7046029254386353131, then `s::xid`.
    #[test]
    fn hash_and_cast_of_xid8() {
        for (value, hash, seed0, seed1, seed2, xid) in [
            (
                0_u64,
                -272711505_i32,
                4154612158245552303_i64,
                434346878670890809_i64,
                6040081407837759822_i64,
                0_i64,
            ),
            (
                1,
                -1905060026,
                -3670598878359251130,
                -7620678293940249823,
                3847178503053974423,
                1,
            ),
            (
                4294967296,
                -1905060026,
                -3670598878359251130,
                -7620678293940249823,
                3847178503053974423,
                0,
            ),
            (
                1311768467463790320,
                -325855130,
                1258511144949373030,
                1651811169021605230,
                -313995354554542689,
                2596069104,
            ),
            (
                9223372036854775807,
                -1524351049,
                1977219185673256887,
                3044001184559810835,
                -1722867377629226331,
                4294967295,
            ),
            (
                9223372036854775808,
                -96758253,
                -9109110466470504941,
                2560836655869490746,
                -2725116279677566641,
                0,
            ),
            (
                18446744073709551615,
                385747274,
                -1888257769727981238,
                3987656643895367148,
                5595689452492215845,
                4294967295,
            ),
        ] {
            assert_eq!(run("hashxid8", &[xid8(value)]), i(hash), "{value}");
            for (seed, expected) in [(0, seed0), (1, seed1), (-7046029254386353131_i64, seed2)] {
                assert_eq!(
                    run("hashxid8extended", &[xid8(value), i(seed)]),
                    i(expected),
                    "{value} {seed}"
                );
            }
            assert_eq!(run("xid8toxid", &[xid8(value)]), i(xid), "{value}");
        }
    }
}
