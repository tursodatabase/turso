//! Ports of `src/backend/access/nbtree/nbtcompare.c`: the comparison
//! functions of the B-tree operator classes of `bool`, the integers, `oid`
//! and `"char"`.
//!
//! A comparison function returns a negative number, zero or a positive
//! number. Some C functions return the difference of the operands and the
//! others return -1 or 1. The ports return the same numbers.
//!
//! Not here:
//! - `btint2sortsupport`, `btint4sortsupport`, `btint8sortsupport`,
//!   `btoidsortsupport`: sort support, which gives PostgreSQL's sort a C
//!   comparator. The engine sorts with the comparison functions.
//! - `btboolskipsupport`, `btint2skipsupport`, `btint4skipsupport`,
//!   `btint8skipsupport`, `btoidskipsupport`, `btcharskipsupport`: skip
//!   support of PostgreSQL's B-tree scans.
//! - `btoidvectorcmp`: `oidvector` is an array, so its port is in
//!   [crate::functions::arrayfuncs].

use std::cmp::Ordering;

use turso_core::{Result, Value};

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![
    btboolcmp, btint2cmp, btint4cmp, btint8cmp, btint48cmp, btint84cmp, btint24cmp, btint42cmp,
    btint28cmp, btint82cmp, btoidcmp, btcharcmp,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

fn btboolcmp(call: &Call<'_>) -> Result<Value> {
    let a = call.bool(0);
    let b = call.bool(1);
    Ok(datum::int32(i32::from(a) - i32::from(b)))
}

fn btint2cmp(call: &Call<'_>) -> Result<Value> {
    let a = call.int16(0);
    let b = call.int16(1);
    Ok(datum::int32(i32::from(a) - i32::from(b)))
}

/// A comparison whose result is `A_LESS_THAN_B` (-1), 0 or
/// `A_GREATER_THAN_B` (1). C converts both operands to the wider type first.
/// `i64` holds each value of every type here.
macro_rules! comparison {
    ($($name:ident($left:ident, $right:ident);)*) => {$(
        fn $name(call: &Call<'_>) -> Result<Value> {
            let a = i64::from(call.$left(0));
            let b = i64::from(call.$right(1));
            Ok(datum::int32(match a.cmp(&b) {
                Ordering::Greater => 1,
                Ordering::Equal => 0,
                Ordering::Less => -1,
            }))
        }
    )*};
}

comparison! {
    btint4cmp(int32, int32);
    btint8cmp(int64, int64);
    btint48cmp(int32, int64);
    btint84cmp(int64, int32);
    btint24cmp(int16, int32);
    btint42cmp(int32, int16);
    btint28cmp(int16, int64);
    btint82cmp(int64, int16);
    btoidcmp(oid, oid);
}

/// Compares the bytes as unsigned numbers.
fn btcharcmp(call: &Call<'_>) -> Result<Value> {
    let a = call.char(0);
    let b = call.char(1);
    Ok(datum::int32(i32::from(a) - i32::from(b)))
}

#[cfg(test)]
mod tests {
    use crate::functions::tests::{i, int32, run};

    #[test]
    fn some_functions_return_the_difference() {
        assert_eq!(int32(run("btboolcmp", &[i(1), i(0)])), 1);
        assert_eq!(int32(run("btboolcmp", &[i(0), i(1)])), -1);
        assert_eq!(int32(run("btboolcmp", &[i(1), i(1)])), 0);
        assert_eq!(int32(run("btint2cmp", &[i(3), i(10)])), -7);
        assert_eq!(int32(run("btint2cmp", &[i(i16::MAX), i(i16::MIN)])), 65535);
        assert_eq!(int32(run("btint2cmp", &[i(i16::MIN), i(i16::MAX)])), -65535);
        assert_eq!(int32(run("btcharcmp", &[i(0x61), i(0x62)])), -1);
        assert_eq!(int32(run("btcharcmp", &[i(0xff), i(0x61)])), 158);
        assert_eq!(int32(run("btcharcmp", &[i(0x61), i(0xff)])), -158);
        assert_eq!(int32(run("btcharcmp", &[i(0x61), i(0x61)])), 0);
        assert_eq!(int32(run("btcharcmp", &[i(0), i(0xff)])), -255);
    }

    #[test]
    fn the_other_functions_return_a_sign() {
        let large = 3000000000_i64;
        for (symbol, a, b, result) in [
            ("btint4cmp", 1, 2, -1),
            ("btint4cmp", 2, 1, 1),
            ("btint4cmp", 2, 2, 0),
            ("btint4cmp", i64::from(i32::MAX), i64::from(i32::MIN), 1),
            ("btint8cmp", 1, 2, -1),
            ("btint8cmp", i64::MAX, i64::MIN, 1),
            ("btint8cmp", 5, 5, 0),
            ("btint48cmp", 1, large, -1),
            ("btint48cmp", 1, -large, 1),
            ("btint48cmp", 7, 7, 0),
            ("btint84cmp", large, 1, 1),
            ("btint84cmp", -large, 1, -1),
            ("btint84cmp", 7, 7, 0),
            ("btint24cmp", 1, 70000, -1),
            ("btint24cmp", 1, -70000, 1),
            ("btint24cmp", 3, 3, 0),
            ("btint42cmp", 70000, 1, 1),
            ("btint42cmp", -70000, 1, -1),
            ("btint42cmp", 3, 3, 0),
            ("btint28cmp", 1, large, -1),
            ("btint28cmp", 1, -large, 1),
            ("btint28cmp", 3, 3, 0),
            ("btint82cmp", large, 1, 1),
            ("btint82cmp", -large, 1, -1),
            ("btint82cmp", 3, 3, 0),
            // An oid is unsigned.
            ("btoidcmp", 1, 4294967295, -1),
            ("btoidcmp", 4294967295, 1, 1),
            ("btoidcmp", 7, 7, 0),
        ] {
            assert_eq!(int32(run(symbol, &[i(a), i(b)])), result, "{symbol}");
        }
    }
}
