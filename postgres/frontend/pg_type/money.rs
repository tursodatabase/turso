//! The functions of PostgreSQL's cash.c, translated to Rust. A value of money is
//! the number of cents.
//!
//! FIXME(pg-locale): PostgreSQL reads and writes money by the `lc_monetary`
//! setting. tursopg has no locale settings, so every function here uses the
//! values of the C locale: two fraction digits, `.` before them, `,` between
//! groups of three digits, `$` before the amount and `-` before the symbol.
//! The `localeconv()` of the session replaces these constants.
#![allow(dead_code)]

pub(crate) mod arithmetic;
pub(crate) mod conversion;
pub(crate) mod input_output;
pub(crate) mod words;

use crate::error::sqlstate_error;
use input_output::FRACTION_DIGITS;
use turso_core::LimboError;
use turso_pg_parser::sqlstate::SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE;

/// The `Cash` of PostgreSQL: an amount of money in cents.
pub(crate) type Cash = i64;

/// The number of cents in a unit of money.
const SCALE: i64 = 10_i64.pow(FRACTION_DIGITS as u32);

fn money_out_of_range() -> LimboError {
    sqlstate_error(
        SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
        "money out of range",
        None,
    )
}
