//! Ports of `src/backend/utils/adt/cash.c`: the functions of `money`.
//!
//! # The stored form
//!
//! A `money` is the integer that PostgreSQL stores: the amount in the
//! smallest unit of the currency (cents, when the locale has two
//! fractional digits). [get_cash] reads it and [cash] writes it.
//!
//! # The locale
//!
//! The text of a `money` depends on the setting `lc_monetary`. The C code
//! reads the conventions of that locale from `PGLC_localeconv`. Here
//! [pglc_localeconv] gives them for the locale `C` only, and refuses every
//! other locale.
//!
//! The division of the least `money` by -1 is an error, as in PostgreSQL
//! 18.7. The C code of the release 18.4 does not test for it.

#[cfg(test)]
mod tests;

use turso_core::{LimboError, Result, Value};
use turso_pg_catalog::Oid;

use crate::functions::call::{Call, INVALID_OID};
use crate::functions::datum;
use crate::functions::error::{
    ereport, ERRCODE_DIVISION_BY_ZERO, ERRCODE_FEATURE_NOT_SUPPORTED,
    ERRCODE_INVALID_TEXT_REPRESENTATION, ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
};
use crate::functions::float::{float8_div, float8_mul};
use crate::functions::numutils::isspace;
use crate::functions::pqformat::pq_copymsgbytes;
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![
    cash_in,
    cash_out,
    cash_recv,
    cash_send,
    cash_eq,
    cash_ne,
    cash_lt,
    cash_le,
    cash_gt,
    cash_ge,
    cash_cmp,
    cash_pl,
    cash_mi,
    cash_div_cash,
    cash_mul_flt8,
    flt8_mul_cash,
    cash_div_flt8,
    cash_mul_flt4,
    flt4_mul_cash,
    cash_div_flt4,
    cash_mul_int8,
    int8_mul_cash,
    cash_div_int8,
    cash_mul_int4,
    int4_mul_cash,
    cash_div_int4,
    cash_mul_int2,
    int2_mul_cash,
    cash_div_int2,
    cashlarger,
    cashsmaller,
    cash_words,
    cash_numeric,
    numeric_cash,
    int4_cash,
    int8_cash,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// `DatumGetCash`.
fn get_cash(value: &Value) -> i64 {
    datum::get_int64(value)
}

/// `CashGetDatum`.
fn cash(value: i64) -> Value {
    datum::int64(value)
}

// The pg_proc rows of the functions of other files that the casts call.
const F_INT8MUL: Oid = 465;
const F_NUMERIC_ROUND: Oid = 1707;
const F_NUMERIC_MUL: Oid = 1726;
const F_NUMERIC_DIV: Oid = 1727;
const F_NUMERIC_INT8: Oid = 1779;
const F_INT8_NUMERIC: Oid = 1781;

/// `CHAR_MAX` of C on a platform whose `char` is signed. It is 255 where
/// `char` is unsigned. The C code tests ranges, so both give the same
/// results.
const CHAR_MAX: i32 = 127;

/// The fields of the `struct lconv` of C that the functions of `money`
/// read: the monetary conventions of a locale.
struct Lconv {
    mon_decimal_point: &'static str,
    mon_thousands_sep: &'static str,
    /// The sizes of the groups of digits, as bytes.
    mon_grouping: &'static [u8],
    positive_sign: &'static str,
    negative_sign: &'static str,
    currency_symbol: &'static str,
    frac_digits: i32,
    p_cs_precedes: i32,
    p_sep_by_space: i32,
    n_cs_precedes: i32,
    n_sep_by_space: i32,
    p_sign_posn: i32,
    n_sign_posn: i32,
}

/// What `localeconv` of the C library gives for the locale `C`: empty
/// texts, and `CHAR_MAX` for a number that is not available.
const C_LCONV: Lconv = Lconv {
    mon_decimal_point: "",
    mon_thousands_sep: "",
    mon_grouping: b"",
    positive_sign: "",
    negative_sign: "",
    currency_symbol: "",
    frac_digits: CHAR_MAX,
    p_cs_precedes: CHAR_MAX,
    p_sep_by_space: CHAR_MAX,
    n_cs_precedes: CHAR_MAX,
    n_sep_by_space: CHAR_MAX,
    p_sign_posn: CHAR_MAX,
    n_sign_posn: CHAR_MAX,
};

/// `PGLC_localeconv`: the monetary conventions of the locale that the
/// setting `lc_monetary` names.
// FIXME(pg-locale): PostgreSQL reads the conventions of any locale of the
// operating system with `localeconv`. This module has no locale data, so
// only the locale `C` and its other name `POSIX` have a result. An `Lconv`
// for each locale that tursopg accepts for `lc_monetary` replaces the
// refusal.
fn pglc_localeconv(call: &Call<'_>) -> Result<&'static Lconv> {
    // `C` is the value that PostgreSQL starts with.
    let lc_monetary = call.session().setting("lc_monetary");
    match lc_monetary.as_deref() {
        None | Some("C" | "POSIX") => Ok(&C_LCONV),
        Some(locale) => Err(ereport(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!("the lc_monetary locale \"{locale}\" is not supported"),
        )),
    }
}

/// The count of fractional digits of the currency. `frac_digits` is
/// `CHAR_MAX` in some locales, such as `C`. The C code does not test for
/// `CHAR_MAX`, whose value depends on the compiler. It tests for a
/// plausible range.
fn frac_digits(lconvert: &Lconv) -> i32 {
    let fpoint = lconvert.frac_digits;
    if !(0..=10).contains(&fpoint) {
        // The best guess.
        2
    } else {
        fpoint
    }
}

/// The decimal point, which is one byte, and the separator of the groups
/// of digits, which is not the decimal point.
fn decimal_point_and_separator(lconvert: &Lconv) -> (u8, &'static str) {
    let dsymbol = match lconvert.mon_decimal_point.as_bytes() {
        [byte] => *byte,
        _ => b'.',
    };
    let ssymbol = if !lconvert.mon_thousands_sep.is_empty() {
        lconvert.mon_thousands_sep
    } else if dsymbol != b',' {
        ","
    } else {
        "."
    };
    (dsymbol, ssymbol)
}

/// `text` if it is not empty, else `default`.
fn or_default(text: &'static str, default: &'static str) -> &'static str {
    if text.is_empty() {
        default
    } else {
        text
    }
}

/// The factor between an amount and its `money`: 10 to the power of the
/// count of fractional digits.
fn scale_factor(fpoint: i32) -> i64 {
    let mut scale = 1;
    for _ in 0..fpoint {
        scale *= 10;
    }
    scale
}

/// Converts a text to a `money`. The form is `[$]###[,]###[.##]`, for
/// example `123.45`, `$123.45` and `$123,456.78`.
fn cash_in(call: &Call<'_>) -> Result<Value> {
    let lconvert = pglc_localeconv(call)?;
    Ok(cash(cash_in_internal(call.cstring(0), lconvert)?))
}

/// Converts a `money` to its text, in the form of the locale of
/// `lc_monetary`.
fn cash_out(call: &Call<'_>) -> Result<Value> {
    let lconvert = pglc_localeconv(call)?;
    Ok(datum::cstring(cash_out_internal(
        get_cash(call.datum(0)),
        lconvert,
    )))
}

/// Converts the binary form of the wire protocol to a `money`.
fn cash_recv(call: &Call<'_>) -> Result<Value> {
    // `pq_getmsgint64`.
    let bytes = pq_copymsgbytes::<8>(call.bytea(0))?;
    Ok(cash(i64::from_be_bytes(bytes)))
}

/// Converts a `money` to the binary form of the wire protocol.
fn cash_send(call: &Call<'_>) -> Result<Value> {
    let arg1 = get_cash(call.datum(0));
    Ok(datum::bytea(arg1.to_be_bytes().to_vec()))
}

macro_rules! comparison {
    ($($name:ident $operator:tt;)*) => {$(
        fn $name(call: &Call<'_>) -> Result<Value> {
            let c1 = get_cash(call.datum(0));
            let c2 = get_cash(call.datum(1));
            Ok(datum::bool(c1 $operator c2))
        }
    )*};
}

comparison! {
    cash_eq ==;
    cash_ne !=;
    cash_lt <;
    cash_le <=;
    cash_gt >;
    cash_ge >=;
}

/// The comparison function of the B-tree operator class.
fn cash_cmp(call: &Call<'_>) -> Result<Value> {
    let c1 = get_cash(call.datum(0));
    let c2 = get_cash(call.datum(1));
    Ok(datum::int32(c1.cmp(&c2) as i32))
}

/// Adds two `money` values.
fn cash_pl(call: &Call<'_>) -> Result<Value> {
    let c1 = get_cash(call.datum(0));
    let c2 = get_cash(call.datum(1));
    // `cash_pl_cash`.
    Ok(cash(c1.checked_add(c2).ok_or_else(money_out_of_range)?))
}

/// Subtracts two `money` values.
fn cash_mi(call: &Call<'_>) -> Result<Value> {
    let c1 = get_cash(call.datum(0));
    let c2 = get_cash(call.datum(1));
    // `cash_mi_cash`.
    Ok(cash(c1.checked_sub(c2).ok_or_else(money_out_of_range)?))
}

/// Divides a `money` by a `money`. The result is a `float8`.
fn cash_div_cash(call: &Call<'_>) -> Result<Value> {
    let dividend = get_cash(call.datum(0));
    let divisor = get_cash(call.datum(1));

    if divisor == 0 {
        return Err(division_by_zero());
    }

    let quotient = dividend as f64 / divisor as f64;
    Ok(datum::float8(quotient))
}

fn cash_mul_flt8(call: &Call<'_>) -> Result<Value> {
    let c = get_cash(call.datum(0));
    let f = call.float8(1);
    Ok(cash(cash_mul_float8(c, f)?))
}

fn flt8_mul_cash(call: &Call<'_>) -> Result<Value> {
    let f = call.float8(0);
    let c = get_cash(call.datum(1));
    Ok(cash(cash_mul_float8(c, f)?))
}

fn cash_div_flt8(call: &Call<'_>) -> Result<Value> {
    let c = get_cash(call.datum(0));
    let f = call.float8(1);
    Ok(cash(cash_div_float8(c, f)?))
}

fn cash_mul_flt4(call: &Call<'_>) -> Result<Value> {
    let c = get_cash(call.datum(0));
    let f = call.float4(1);
    Ok(cash(cash_mul_float8(c, f64::from(f))?))
}

fn flt4_mul_cash(call: &Call<'_>) -> Result<Value> {
    let f = call.float4(0);
    let c = get_cash(call.datum(1));
    Ok(cash(cash_mul_float8(c, f64::from(f))?))
}

fn cash_div_flt4(call: &Call<'_>) -> Result<Value> {
    let c = get_cash(call.datum(0));
    let f = call.float4(1);
    Ok(cash(cash_div_float8(c, f64::from(f))?))
}

fn cash_mul_int8(call: &Call<'_>) -> Result<Value> {
    let c = get_cash(call.datum(0));
    let i = call.int64(1);
    Ok(cash(cash_mul_int64(c, i)?))
}

fn int8_mul_cash(call: &Call<'_>) -> Result<Value> {
    let i = call.int64(0);
    let c = get_cash(call.datum(1));
    Ok(cash(cash_mul_int64(c, i)?))
}

fn cash_div_int8(call: &Call<'_>) -> Result<Value> {
    let c = get_cash(call.datum(0));
    let i = call.int64(1);
    Ok(cash(cash_div_int64(c, i)?))
}

fn cash_mul_int4(call: &Call<'_>) -> Result<Value> {
    let c = get_cash(call.datum(0));
    let i = call.int32(1);
    Ok(cash(cash_mul_int64(c, i64::from(i))?))
}

fn int4_mul_cash(call: &Call<'_>) -> Result<Value> {
    let i = call.int32(0);
    let c = get_cash(call.datum(1));
    Ok(cash(cash_mul_int64(c, i64::from(i))?))
}

fn cash_div_int4(call: &Call<'_>) -> Result<Value> {
    let c = get_cash(call.datum(0));
    let i = call.int32(1);
    Ok(cash(cash_div_int64(c, i64::from(i))?))
}

fn cash_mul_int2(call: &Call<'_>) -> Result<Value> {
    let c = get_cash(call.datum(0));
    let s = call.int16(1);
    Ok(cash(cash_mul_int64(c, i64::from(s))?))
}

fn int2_mul_cash(call: &Call<'_>) -> Result<Value> {
    let s = call.int16(0);
    let c = get_cash(call.datum(1));
    Ok(cash(cash_mul_int64(c, i64::from(s))?))
}

fn cash_div_int2(call: &Call<'_>) -> Result<Value> {
    let c = get_cash(call.datum(0));
    let s = call.int16(1);
    Ok(cash(cash_div_int64(c, i64::from(s))?))
}

/// The larger of two `money` values.
fn cashlarger(call: &Call<'_>) -> Result<Value> {
    let c1 = get_cash(call.datum(0));
    let c2 = get_cash(call.datum(1));
    Ok(cash(if c1 > c2 { c1 } else { c2 }))
}

/// The smaller of two `money` values.
fn cashsmaller(call: &Call<'_>) -> Result<Value> {
    let c1 = get_cash(call.datum(0));
    let c2 = get_cash(call.datum(1));
    Ok(cash(if c1 < c2 { c1 } else { c2 }))
}

/// The amount in English words, in dollars and cents.
fn cash_words(call: &Call<'_>) -> Result<Value> {
    let mut value = get_cash(call.datum(0));
    let mut buf = String::new();

    // Work with positive numbers.
    if value < 0 {
        // The least value stays negative. The unsigned value below is
        // then its absolute value.
        value = value.wrapping_neg();
        buf.push_str("minus ");
    }

    // An unsigned value has no trouble at the least value.
    let val = value as u64;

    let dollars = val / 100;
    let part = |divisor: u64| ((val / divisor) % 1000) as usize;
    let m0 = (val % 100) as usize; // cents
    let m1 = part(100); // hundreds
    let m2 = part(100_000); // thousands
    let m3 = part(100_000_000); // millions
    let m4 = part(100_000_000_000); // billions
    let m5 = part(100_000_000_000_000); // trillions
    let m6 = part(100_000_000_000_000_000); // quadrillions

    for (group, name) in [
        (m6, " quadrillion "),
        (m5, " trillion "),
        (m4, " billion "),
        (m3, " million "),
        (m2, " thousand "),
    ] {
        if group != 0 {
            append_num_word(&mut buf, group);
            buf.push_str(name);
        }
    }

    if m1 != 0 {
        append_num_word(&mut buf, m1);
    }

    if dollars == 0 {
        buf.push_str("zero");
    }

    buf.push_str(if dollars == 1 {
        " dollar and "
    } else {
        " dollars and "
    });
    append_num_word(&mut buf, m0);
    buf.push_str(if m0 == 1 { " cent" } else { " cents" });

    // Capitalize the output. The first character is an ASCII letter.
    if let Some(first) = buf.get_mut(0..1) {
        first.make_ascii_uppercase();
    }

    Ok(datum::text(buf))
}

/// Converts a `money` to a `numeric`.
fn cash_numeric(call: &Call<'_>) -> Result<Value> {
    let money = get_cash(call.datum(0));
    let fpoint = frac_digits(pglc_localeconv(call)?);
    let call_function =
        |function: Oid, args: &[Value]| call.oid_function_call(function, INVALID_OID, args);

    // Convert the integer of the money to a numeric.
    let mut result = call_function(F_INT8_NUMERIC, &[datum::int64(money)])?;

    // Scale it, if needed.
    if fpoint > 0 {
        // Compute the scale factor.
        let scale = scale_factor(fpoint);
        let numeric_scale = call_function(F_INT8_NUMERIC, &[datum::int64(scale)])?;

        // For an integer near the greatest `int8`, the division could
        // choose a result scale of zero and lose the fractional digits. A
        // display scale of the divisor that is not less than the result
        // scale makes the result exact. `numeric_round` sets it.
        let numeric_scale = call_function(F_NUMERIC_ROUND, &[numeric_scale, datum::int32(fpoint)])?;

        // Now the division is safe.
        let quotient = call_function(F_NUMERIC_DIV, &[result, numeric_scale])?;

        // Round to exactly the intended count of digits.
        result = call_function(F_NUMERIC_ROUND, &[quotient, datum::int32(fpoint)])?;
    }

    Ok(result)
}

/// Converts a `numeric` to a `money`.
fn numeric_cash(call: &Call<'_>) -> Result<Value> {
    let amount = call.datum(0);
    let fpoint = frac_digits(pglc_localeconv(call)?);
    let call_function =
        |function: Oid, args: &[Value]| call.oid_function_call(function, INVALID_OID, args);

    // Compute the scale factor.
    let scale = scale_factor(fpoint);

    // Multiply the amount by the scale factor.
    let numeric_scale = call_function(F_INT8_NUMERIC, &[datum::int64(scale)])?;
    let amount = call_function(F_NUMERIC_MUL, &[amount.clone(), numeric_scale])?;

    // `numeric_int8` rounds to the nearest integer.
    let result = datum::get_int64(&call_function(F_NUMERIC_INT8, &[amount])?);

    Ok(cash(result))
}

/// Converts an `int4` to a `money`.
fn int4_cash(call: &Call<'_>) -> Result<Value> {
    let amount = call.int32(0);
    int_cash(call, i64::from(amount))
}

/// Converts an `int8` to a `money`.
fn int8_cash(call: &Call<'_>) -> Result<Value> {
    let amount = call.int64(0);
    int_cash(call, amount)
}

/// The common part of `int4_cash` and `int8_cash`.
fn int_cash(call: &Call<'_>, amount: i64) -> Result<Value> {
    let fpoint = frac_digits(pglc_localeconv(call)?);

    // Compute the scale factor.
    let scale = scale_factor(fpoint);

    // Compute amount * scale with `int8mul`, which tests for an overflow.
    let result = call.oid_function_call(
        F_INT8MUL,
        INVALID_OID,
        &[datum::int64(amount), datum::int64(scale)],
    )?;

    Ok(cash(datum::get_int64(&result)))
}

/// The code of `cash_in` after `PGLC_localeconv`.
fn cash_in_internal(str: &str, lconvert: &Lconv) -> Result<i64> {
    let out_of_range = || {
        ereport(
            ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
            format!("value \"{str}\" is out of range for type money"),
        )
    };
    let bytes = str.as_bytes();
    // The byte at `s`, or the NUL that ends a C string.
    let at = |s: usize| bytes.get(s).copied().unwrap_or(0);
    // `strncmp(s, symbol, strlen(symbol)) == 0`.
    let starts_with = |s: usize, symbol: &str| bytes[s..].starts_with(symbol.as_bytes());
    let skip_spaces = |mut s: usize| {
        while isspace(at(s)) {
            s += 1;
        }
        s
    };

    let mut value: i64 = 0;
    let mut dec = 0;
    let mut sgn = 1;
    let mut seen_dot = false;
    let mut s = 0;

    let fpoint = frac_digits(lconvert);
    let (dsymbol, ssymbol) = decimal_point_and_separator(lconvert);
    let csymbol = or_default(lconvert.currency_symbol, "$");
    let psymbol = or_default(lconvert.positive_sign, "+");
    let nsymbol = or_default(lconvert.negative_sign, "-");

    // Strip the leading white space and a leading currency symbol.
    s = skip_spaces(s);
    if starts_with(s, csymbol) {
        s += csymbol.len();
    }
    s = skip_spaces(s);

    // A leading minus or a parenthesis means a negative number. The code
    // does not test that the parentheses are balanced.
    if starts_with(s, nsymbol) {
        sgn = -1;
        s += nsymbol.len();
    } else if at(s) == b'(' {
        sgn = -1;
        s += 1;
    } else if starts_with(s, psymbol) {
        s += psymbol.len();
    }

    // White space and a currency symbol can follow the sign too.
    s = skip_spaces(s);
    if starts_with(s, csymbol) {
        s += csymbol.len();
    }
    s = skip_spaces(s);

    // The absolute amount accumulates in `value`, and the sign is applied
    // at the end, because the sign can be before or after the digits. The
    // range of the negative integers is larger, so `value` is built in the
    // negative and its sign is changed at the end.
    while at(s) != 0 {
        let byte = at(s);
        // Read digits until the count of decimal places is reached.
        if byte.is_ascii_digit() && (!seen_dot || dec < fpoint) {
            let digit = i64::from(byte - b'0');

            value = value
                .checked_mul(10)
                .and_then(|value| value.checked_sub(digit))
                .ok_or_else(out_of_range)?;

            if seen_dot {
                dec += 1;
            }
        } else if byte == dsymbol && !seen_dot {
            // The decimal point: start to count the fraction.
            seen_dot = true;
        } else if starts_with(s, ssymbol) {
            // Ignore a separator of groups.
            s += ssymbol.len() - 1;
        } else {
            break;
        }
        s += 1;
    }

    // Round off if there is another digit.
    if at(s).is_ascii_digit() && at(s) >= b'5' {
        // The value is built in the negative.
        value = value.checked_sub(1).ok_or_else(out_of_range)?;
    }

    // Adjust for less than the required count of decimal places.
    while dec < fpoint {
        value = value.checked_mul(10).ok_or_else(out_of_range)?;
        dec += 1;
    }

    // Only digits, then white space, a right parenthesis, a sign or a
    // currency symbol can follow.
    while at(s).is_ascii_digit() {
        s += 1;
    }

    while at(s) != 0 {
        if isspace(at(s)) || at(s) == b')' {
            s += 1;
        } else if starts_with(s, nsymbol) {
            sgn = -1;
            s += nsymbol.len();
        } else if starts_with(s, psymbol) {
            s += psymbol.len();
        } else if starts_with(s, csymbol) {
            s += csymbol.len();
        } else {
            return Err(ereport(
                ERRCODE_INVALID_TEXT_REPRESENTATION,
                format!("invalid input syntax for type money: \"{str}\""),
            ));
        }
    }

    // If the value is positive, change the sign. The most negative number
    // has no positive.
    if sgn > 0 {
        value.checked_neg().ok_or_else(out_of_range)
    } else {
        Ok(value)
    }
}

/// The code of `cash_out` after `PGLC_localeconv`.
fn cash_out_internal(value: i64, lconvert: &Lconv) -> String {
    let points = frac_digits(lconvert);

    // As for `frac_digits`, a range test and not a test for `CHAR_MAX`.
    let mut mon_group = lconvert
        .mon_grouping
        .first()
        .map_or(0, |&byte| i32::from(byte));
    if mon_group <= 0 || mon_group > 6 {
        mon_group = 3;
    }

    let (dsymbol, ssymbol) = decimal_point_and_separator(lconvert);
    let csymbol = or_default(lconvert.currency_symbol, "$");

    let (signsymbol, sign_posn, cs_precedes, sep_by_space) = if value < 0 {
        (
            or_default(lconvert.negative_sign, "-"),
            lconvert.n_sign_posn,
            lconvert.n_cs_precedes,
            lconvert.n_sep_by_space,
        )
    } else {
        (
            lconvert.positive_sign,
            lconvert.p_sign_posn,
            lconvert.p_cs_precedes,
            lconvert.p_sep_by_space,
        )
    };

    // Make the amount positive for the loop that makes the digits.
    let mut uvalue = value.unsigned_abs();

    // The digits, the decimal point and the separators are built from
    // right to left in `buf`.
    let mut buf = [0u8; 128];
    let mut bufptr = buf.len();

    // Make digits until no digit that is not zero is left, and at least
    // one digit is to the left of the decimal point. `digit_pos` is the
    // position of the current digit: zero is the digit just left of the
    // decimal point, and it increases to the right.
    let mut digit_pos = points;
    loop {
        if points != 0 && digit_pos == 0 {
            // The decimal point, but not if the value has no fraction.
            bufptr -= 1;
            buf[bufptr] = dsymbol;
        } else if digit_pos < 0 && (digit_pos % mon_group) == 0 {
            // A separator of groups, only to the left of the decimal
            // point.
            bufptr -= ssymbol.len();
            buf[bufptr..bufptr + ssymbol.len()].copy_from_slice(ssymbol.as_bytes());
        }

        bufptr -= 1;
        buf[bufptr] = (uvalue % 10) as u8 + b'0';
        uvalue /= 10;
        digit_pos -= 1;
        if uvalue == 0 && digit_pos < 0 {
            break;
        }
    }
    let digits = std::str::from_utf8(&buf[bufptr..]).expect("digits and the symbols of the locale");

    // Now attach the currency symbol and the sign symbol in the correct
    // order. POSIX defines the values:
    //
    // p/n_sign_posn:
    //   0  Parentheses enclose the quantity and the currency symbol.
    //   1  The sign precedes the quantity and the currency symbol.
    //   2  The sign succeeds the quantity and the currency symbol.
    //   3  The sign precedes the currency symbol.
    //   4  The sign succeeds the currency symbol.
    //
    // p/n_cs_precedes: 0 means the currency symbol is after the value,
    // else before it.
    //
    // p/n_sep_by_space:
    //   0  No space separates the currency symbol and the value.
    //   1  If the currency symbol and the sign are adjacent, a space
    //      separates them from the value. Otherwise, a space separates
    //      the currency symbol from the value.
    //   2  If the currency symbol and the sign are adjacent, a space
    //      separates them. Otherwise, a space separates the sign from the
    //      value.
    let cs_precedes = cs_precedes != 0;
    let space_if = |n: i32| if sep_by_space == n { " " } else { "" };
    match sign_posn {
        0 => {
            if cs_precedes {
                ["(", csymbol, space_if(1), digits, ")"].concat()
            } else {
                ["(", digits, space_if(1), csymbol, ")"].concat()
            }
        }
        2 => {
            if cs_precedes {
                [csymbol, space_if(1), digits, space_if(2), signsymbol].concat()
            } else {
                [digits, space_if(1), csymbol, space_if(2), signsymbol].concat()
            }
        }
        3 => {
            if cs_precedes {
                [signsymbol, space_if(2), csymbol, space_if(1), digits].concat()
            } else {
                [digits, space_if(1), signsymbol, space_if(2), csymbol].concat()
            }
        }
        4 => {
            if cs_precedes {
                [csymbol, space_if(2), signsymbol, space_if(1), digits].concat()
            } else {
                [digits, space_if(1), csymbol, space_if(2), signsymbol].concat()
            }
        }
        // 1 and every other value.
        _ => {
            if cs_precedes {
                [signsymbol, space_if(2), csymbol, space_if(1), digits].concat()
            } else {
                [signsymbol, space_if(2), digits, space_if(1), csymbol].concat()
            }
        }
    }
}

/// Appends the English words of `value`, which is less than 1000.
fn append_num_word(buf: &mut String, value: usize) {
    const SMALL: [&str; 28] = [
        "zero",
        "one",
        "two",
        "three",
        "four",
        "five",
        "six",
        "seven",
        "eight",
        "nine",
        "ten",
        "eleven",
        "twelve",
        "thirteen",
        "fourteen",
        "fifteen",
        "sixteen",
        "seventeen",
        "eighteen",
        "nineteen",
        "twenty",
        "thirty",
        "forty",
        "fifty",
        "sixty",
        "seventy",
        "eighty",
        "ninety",
    ];
    // The words of the tens: `big(2)` is "twenty".
    let big = |tens: usize| SMALL[18 + tens];
    let tu = value % 100;

    // The simple cases first.
    if value <= 20 {
        buf.push_str(SMALL[value]);
        return;
    }

    // A multiple of 100.
    if tu == 0 {
        buf.push_str(SMALL[value / 100]);
        buf.push_str(" hundred");
        return;
    }

    // More than 99.
    if value > 99 {
        buf.push_str(SMALL[value / 100]);
        if value % 10 == 0 && tu > 10 {
            // A multiple of 10 other than 10.
            buf.push_str(" hundred ");
            buf.push_str(big(tu / 10));
        } else if tu < 20 {
            buf.push_str(" hundred and ");
            buf.push_str(SMALL[tu]);
        } else {
            buf.push_str(" hundred ");
            buf.push_str(big(tu / 10));
            buf.push(' ');
            buf.push_str(SMALL[tu % 10]);
        }
    } else if value % 10 == 0 && tu > 10 {
        // A multiple of 10 other than 10.
        buf.push_str(big(tu / 10));
    } else if tu < 20 {
        buf.push_str(SMALL[tu]);
    } else {
        buf.push_str(big(tu / 10));
        buf.push(' ');
        buf.push_str(SMALL[tu % 10]);
    }
}

fn cash_mul_float8(c: i64, f: f64) -> Result<i64> {
    // `rint`.
    let res = float8_mul(c as f64, f)?.round_ties_even();
    float8_to_cash(res)
}

fn cash_div_float8(c: i64, f: f64) -> Result<i64> {
    // `rint`.
    let res = float8_div(c as f64, f)?.round_ties_even();
    float8_to_cash(res)
}

/// The `money` of a `float8` that has no fraction, or the error of a NaN
/// and of a value out of the range of `int8`.
fn float8_to_cash(res: f64) -> Result<i64> {
    // `FLOAT8_FITS_IN_INT64`. The least `int8` is a `float8`. The greatest
    // is not, so the test is against the negation of the least.
    const MIN: f64 = i64::MIN as f64;
    if res.is_nan() || !(MIN..-MIN).contains(&res) {
        return Err(money_out_of_range());
    }
    Ok(res as i64)
}

fn cash_mul_int64(c: i64, i: i64) -> Result<i64> {
    c.checked_mul(i).ok_or_else(money_out_of_range)
}

fn cash_div_int64(c: i64, i: i64) -> Result<i64> {
    if i == 0 {
        return Err(division_by_zero());
    }

    // A division by -1 is a negation. The least value has no negation.
    // PostgreSQL 18.7 has this test. The release 18.4 does not.
    if i == -1 {
        return c.checked_neg().ok_or_else(money_out_of_range);
    }

    // No overflow is possible.
    Ok(c / i)
}

fn money_out_of_range() -> LimboError {
    ereport(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE, "money out of range")
}

fn division_by_zero() -> LimboError {
    ereport(ERRCODE_DIVISION_BY_ZERO, "division by zero")
}
