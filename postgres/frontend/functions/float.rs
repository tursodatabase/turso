//! Ports of `src/backend/utils/adt/float.c`: the functions of `float4` and
//! `float8`.
//!
//! The input functions call `strtod` of the C library in PostgreSQL. The
//! submodule `strtod` has the rules of glibc. The output functions are ports
//! of PostgreSQL's own Ryu code (`d2s.c`, `f2s.c`) and of `pg_strfromd`.
//!
//! The mathematical functions call the C library in PostgreSQL. Here they
//! call the methods of `f64` that call the C library of the platform, and
//! the C library itself where `f64` has no such method (see `libm`). The
//! last digit of a result can differ between two C libraries, as it does
//! between two platforms of PostgreSQL.
//!
//! The transition state of the aggregates is a `float8[]` of three or of
//! six numbers. It starts as the array that `array_in` reads from
//! `pg_aggregate.agginitval`.
//!
//! Not here:
//! - `btfloat4sortsupport` and `btfloat8sortsupport`, which give the sort
//!   code of PostgreSQL a C comparator.
//! - `float8_combine` and `float8_regr_combine`, which combine the states of
//!   a parallel aggregate.

mod d2s;
mod d2s_full_table;
mod f2s;
mod ryu_common;
pub(super) mod snprintf;
mod strtod;
#[cfg(test)]
mod tests;

use std::sync::OnceLock;

use turso_core::{LimboError, Result, Value};

use crate::functions::arrayfuncs::{construct_array, getarg_arraytype, ArrayType};
use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{
    ereport, ERRCODE_DIVISION_BY_ZERO, ERRCODE_INTERNAL_ERROR, ERRCODE_INVALID_ARGUMENT_FOR_LOG,
    ERRCODE_INVALID_ARGUMENT_FOR_POWER_FUNCTION,
    ERRCODE_INVALID_ARGUMENT_FOR_WIDTH_BUCKET_FUNCTION,
    ERRCODE_INVALID_PRECEDING_OR_FOLLOWING_SIZE, ERRCODE_INVALID_TEXT_REPRESENTATION,
    ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
};
use crate::functions::lsyscache::FLOAT8OID;
use crate::functions::numutils::isspace;
use crate::functions::pqformat::pq_copymsgbytes;
use crate::functions::{ports, Port};

pub(super) const PORTS: &[Port] = ports![
    float4in,
    float4out,
    float4recv,
    float4send,
    float8in,
    float8out,
    float8recv,
    float8send,
    float4abs,
    float4um,
    float4up,
    float4larger,
    float4smaller,
    float8abs,
    float8um,
    float8up,
    float8larger,
    float8smaller,
    float4pl,
    float4mi,
    float4mul,
    float4div,
    float8pl,
    float8mi,
    float8mul,
    float8div,
    float4eq,
    float4ne,
    float4lt,
    float4le,
    float4gt,
    float4ge,
    btfloat4cmp,
    float8eq,
    float8ne,
    float8lt,
    float8le,
    float8gt,
    float8ge,
    btfloat8cmp,
    btfloat48cmp,
    btfloat84cmp,
    in_range_float8_float8,
    in_range_float4_float8,
    ftod,
    dtof,
    dtoi4,
    dtoi2,
    i4tod,
    i2tod,
    ftoi4,
    ftoi2,
    i4tof,
    i2tof,
    dround,
    dceil,
    dfloor,
    dsign,
    dtrunc,
    dsqrt,
    dcbrt,
    dpow,
    dexp,
    dlog1,
    dlog10,
    dacos,
    dasin,
    datan,
    datan2,
    dcos,
    dcot,
    dsin,
    dtan,
    dacosd,
    dasind,
    datand,
    datan2d,
    dcosd,
    dcotd,
    dsind,
    dtand,
    degrees,
    dpi,
    radians,
    dsinh,
    dcosh,
    dtanh,
    dasinh,
    dacosh,
    datanh,
    derf,
    derfc,
    dgamma,
    dlgamma,
    float8_accum,
    float4_accum,
    float8_avg,
    float8_var_pop,
    float8_var_samp,
    float8_stddev_pop,
    float8_stddev_samp,
    float8_regr_accum,
    float8_regr_sxx,
    float8_regr_syy,
    float8_regr_sxy,
    float8_regr_avgx,
    float8_regr_avgy,
    float8_covar_pop,
    float8_covar_samp,
    float8_corr,
    float8_regr_r2,
    float8_regr_slope,
    float8_regr_intercept,
    float48pl,
    float48mi,
    float48mul,
    float48div,
    float84pl,
    float84mi,
    float84mul,
    float84div,
    float48eq,
    float48ne,
    float48lt,
    float48le,
    float48gt,
    float48ge,
    float84eq,
    float84ne,
    float84lt,
    float84le,
    float84gt,
    float84ge,
    width_bucket_float8,
];

/// `FLT_DIG` of C: the decimal digits that a `float4` always keeps.
const FLT_DIG: i32 = 6;
/// `DBL_DIG` of C: the decimal digits that a `float8` always keeps.
const DBL_DIG: i32 = 15;

/// `RADIANS_PER_DEGREE` of `utils/float.h`.
#[allow(clippy::excessive_precision, reason = "the digits of the C macro")]
const RADIANS_PER_DEGREE: f64 = 0.0174532925199432957692;

fn float4in(call: &Call<'_>) -> Result<Value> {
    let num = call.cstring(0);
    Ok(datum::float4(float4in_internal(num, None, "real", num)?))
}

fn float4out(call: &Call<'_>) -> Result<Value> {
    let num = call.float4(0);
    let mut ascii = String::with_capacity(32);
    let extra_float_digits = extra_float_digits(call);
    if extra_float_digits > 0 {
        f2s::float_to_shortest_decimal(num, &mut ascii);
    } else {
        snprintf::pg_strfromd(&mut ascii, FLT_DIG + extra_float_digits, f64::from(num));
    }
    Ok(datum::cstring(ascii))
}

fn float4recv(call: &Call<'_>) -> Result<Value> {
    let bytes = pq_copymsgbytes::<4>(call.bytea(0))?;
    Ok(datum::float4(f32::from_bits(u32::from_be_bytes(bytes))))
}

fn float4send(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(
        call.float4(0).to_bits().to_be_bytes().to_vec(),
    ))
}

fn float8in(call: &Call<'_>) -> Result<Value> {
    let num = call.cstring(0);
    Ok(datum::float8(float8in_internal(
        num,
        None,
        "double precision",
        num,
    )?))
}

fn float8out(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(float8out_internal(
        call.float8(0),
        extra_float_digits(call),
    )))
}

fn float8recv(call: &Call<'_>) -> Result<Value> {
    let bytes = pq_copymsgbytes::<8>(call.bytea(0))?;
    Ok(datum::float8(f64::from_bits(u64::from_be_bytes(bytes))))
}

fn float8send(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(
        call.float8(0).to_bits().to_be_bytes().to_vec(),
    ))
}

/// The setting `extra_float_digits`, which is a global variable in C.
fn extra_float_digits(call: &Call<'_>) -> i32 {
    match call.session().setting("extra_float_digits") {
        Some(value) => value
            .parse()
            .expect("extra_float_digits is an integer setting"),
        // The value that PostgreSQL starts with.
        None => 1,
    }
}

/// `float4in_internal`: reads a `float4` from the start of `num`.
///
/// With `endptr_p`, the text after the number and after the white space
/// that follows it goes there. Without it, such text is an error. An error
/// of syntax names `type_name` and shows `orig_string`.
pub(super) fn float4in_internal<'a>(
    num: &'a str,
    endptr_p: Option<&mut &'a str>,
    type_name: &str,
    orig_string: &str,
) -> Result<f32> {
    float_in_internal(num, endptr_p, type_name, orig_string, "real")
}

/// `float8in_internal`: reads a `float8` from the start of `num`. See
/// [float4in_internal].
pub(super) fn float8in_internal<'a>(
    num: &'a str,
    endptr_p: Option<&mut &'a str>,
    type_name: &str,
    orig_string: &str,
) -> Result<f64> {
    float_in_internal(num, endptr_p, type_name, orig_string, "double precision")
}

/// The code that `float4in_internal` and `float8in_internal` share. An
/// error of range names `range_type_name`, not `type_name`, and shows only
/// the text of the number, as in C.
fn float_in_internal<'a, F: strtod::Float>(
    num: &'a str,
    endptr_p: Option<&mut &'a str>,
    type_name: &str,
    orig_string: &str,
    range_type_name: &str,
) -> Result<F> {
    let invalid_syntax = || {
        ereport(
            ERRCODE_INVALID_TEXT_REPRESENTATION,
            format!("invalid input syntax for type {type_name}: \"{orig_string}\""),
        )
    };

    let num = skip_whitespace(num);
    if num.is_empty() {
        return Err(invalid_syntax());
    }

    let parsed = strtod::strtod::<F>(num);
    // The C function tests for NaN and the infinities by hand here, for a
    // C library whose strtod() does not read them. The strtod() of glibc
    // reads them, so that code never runs on the reference platform.
    if parsed.end == 0 {
        return Err(invalid_syntax());
    }
    if parsed.out_of_range {
        return Err(ereport(
            ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
            format!(
                "\"{}\" is out of range for type {range_type_name}",
                &num[..parsed.end]
            ),
        ));
    }

    let endptr = skip_whitespace(&num[parsed.end..]);
    match endptr_p {
        Some(endptr_p) => *endptr_p = endptr,
        None if !endptr.is_empty() => return Err(invalid_syntax()),
        None => {}
    }
    Ok(parsed.value)
}

/// `text` without the white space of C's `isspace` at its start.
fn skip_whitespace(text: &str) -> &str {
    let spaces = text.bytes().take_while(|byte| isspace(*byte)).count();
    &text[spaces..]
}

/// `float8out_internal`: the text of a `float8`. `extra_float_digits` is
/// the setting of that name.
pub(crate) fn float8out_internal(num: f64, extra_float_digits: i32) -> String {
    let mut ascii = String::with_capacity(32);
    if extra_float_digits > 0 {
        d2s::double_to_shortest_decimal(num, &mut ascii);
    } else {
        snprintf::pg_strfromd(&mut ascii, DBL_DIG + extra_float_digits, num);
    }
    ascii
}

/// `value` as the conversion `%g` of PostgreSQL's `snprintf` writes it: 6
/// significant digits, `NaN` and `Infinity`. [float8out_internal] writes
/// `DBL_DIG + extra_float_digits` significant digits with the same code
/// when `extra_float_digits` is not positive.
pub(super) fn percent_g(value: f64) -> String {
    float8out_internal(value, 6 - DBL_DIG)
}

fn float4abs(call: &Call<'_>) -> Result<Value> {
    Ok(datum::float4(call.float4(0).abs()))
}

fn float4um(call: &Call<'_>) -> Result<Value> {
    Ok(datum::float4(-call.float4(0)))
}

fn float4up(call: &Call<'_>) -> Result<Value> {
    Ok(datum::float4(call.float4(0)))
}

fn float4larger(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float4(0);
    let arg2 = call.float4(1);
    Ok(datum::float4(if float4_gt(arg1, arg2) {
        arg1
    } else {
        arg2
    }))
}

fn float4smaller(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float4(0);
    let arg2 = call.float4(1);
    Ok(datum::float4(if float4_lt(arg1, arg2) {
        arg1
    } else {
        arg2
    }))
}

fn float8abs(call: &Call<'_>) -> Result<Value> {
    Ok(datum::float8(call.float8(0).abs()))
}

fn float8um(call: &Call<'_>) -> Result<Value> {
    Ok(datum::float8(-call.float8(0)))
}

fn float8up(call: &Call<'_>) -> Result<Value> {
    Ok(datum::float8(call.float8(0)))
}

fn float8larger(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    let arg2 = call.float8(1);
    Ok(datum::float8(if float8_gt(arg1, arg2) {
        arg1
    } else {
        arg2
    }))
}

fn float8smaller(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    let arg2 = call.float8(1);
    Ok(datum::float8(if float8_lt(arg1, arg2) {
        arg1
    } else {
        arg2
    }))
}

/// An arithmetic operator. A `float4` operand of an operator that has a
/// `float8` operand is widened first, and the result is a `float8`.
macro_rules! arithmetic {
    ($($name:ident($left:ident, $right:ident) -> $result:ident = $operation:ident;)*) => {$(
        fn $name(call: &Call<'_>) -> Result<Value> {
            let arg1 = call.$left(0).into();
            let arg2 = call.$right(1).into();
            Ok(datum::$result($operation(arg1, arg2)?))
        }
    )*};
}

arithmetic! {
    float4pl(float4, float4) -> float4 = float4_pl;
    float4mi(float4, float4) -> float4 = float4_mi;
    float4mul(float4, float4) -> float4 = float4_mul;
    float4div(float4, float4) -> float4 = float4_div;
    float8pl(float8, float8) -> float8 = float8_pl;
    float8mi(float8, float8) -> float8 = float8_mi;
    float8mul(float8, float8) -> float8 = float8_mul;
    float8div(float8, float8) -> float8 = float8_div;
    float48pl(float4, float8) -> float8 = float8_pl;
    float48mi(float4, float8) -> float8 = float8_mi;
    float48mul(float4, float8) -> float8 = float8_mul;
    float48div(float4, float8) -> float8 = float8_div;
    float84pl(float8, float4) -> float8 = float8_pl;
    float84mi(float8, float4) -> float8 = float8_mi;
    float84mul(float8, float4) -> float8 = float8_mul;
    float84div(float8, float4) -> float8 = float8_div;
}

/// A comparison operator. A `float4` operand of an operator that has a
/// `float8` operand is widened first.
macro_rules! comparison {
    ($($name:ident($left:ident, $right:ident) = $operation:ident;)*) => {$(
        fn $name(call: &Call<'_>) -> Result<Value> {
            let arg1 = call.$left(0).into();
            let arg2 = call.$right(1).into();
            Ok(datum::bool($operation(arg1, arg2)))
        }
    )*};
}

comparison! {
    float4eq(float4, float4) = float4_eq;
    float4ne(float4, float4) = float4_ne;
    float4lt(float4, float4) = float4_lt;
    float4le(float4, float4) = float4_le;
    float4gt(float4, float4) = float4_gt;
    float4ge(float4, float4) = float4_ge;
    float8eq(float8, float8) = float8_eq;
    float8ne(float8, float8) = float8_ne;
    float8lt(float8, float8) = float8_lt;
    float8le(float8, float8) = float8_le;
    float8gt(float8, float8) = float8_gt;
    float8ge(float8, float8) = float8_ge;
    float48eq(float4, float8) = float8_eq;
    float48ne(float4, float8) = float8_ne;
    float48lt(float4, float8) = float8_lt;
    float48le(float4, float8) = float8_le;
    float48gt(float4, float8) = float8_gt;
    float48ge(float4, float8) = float8_ge;
    float84eq(float8, float4) = float8_eq;
    float84ne(float8, float4) = float8_ne;
    float84lt(float8, float4) = float8_lt;
    float84le(float8, float4) = float8_le;
    float84gt(float8, float4) = float8_gt;
    float84ge(float8, float4) = float8_ge;
}

fn btfloat4cmp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(float4_cmp_internal(
        call.float4(0),
        call.float4(1),
    )))
}

fn btfloat8cmp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(float8_cmp_internal(
        call.float8(0),
        call.float8(1),
    )))
}

fn btfloat48cmp(call: &Call<'_>) -> Result<Value> {
    // Widen the float4 to float8 and then compare.
    Ok(datum::int32(float8_cmp_internal(
        f64::from(call.float4(0)),
        call.float8(1),
    )))
}

fn btfloat84cmp(call: &Call<'_>) -> Result<Value> {
    // Widen the float4 to float8 and then compare.
    Ok(datum::int32(float8_cmp_internal(
        call.float8(0),
        f64::from(call.float4(1)),
    )))
}

fn in_range_float8_float8(call: &Call<'_>) -> Result<Value> {
    in_range(
        call.float8(0),
        call.float8(1),
        call.float8(2),
        call.bool(3),
        call.bool(4),
    )
}

fn in_range_float4_float8(call: &Call<'_>) -> Result<Value> {
    // C keeps `val` and `base` as float4 and computes the sum as a float8.
    // The widening is exact, so the comparisons give the same answers.
    in_range(
        f64::from(call.float4(0)),
        f64::from(call.float4(1)),
        call.float8(2),
        call.bool(3),
        call.bool(4),
    )
}

/// The code that `in_range_float8_float8` and `in_range_float4_float8`
/// have each a copy of: whether `val` is before (`less`) or after the sum
/// of `base` and `offset`, or their difference when `sub` is true.
fn in_range(val: f64, base: f64, offset: f64, sub: bool, less: bool) -> Result<Value> {
    // The SQL standard refuses a negative offset. A NaN offset has no
    // obvious meaning.
    if offset.is_nan() || offset < 0.0 {
        return Err(ereport(
            ERRCODE_INVALID_PRECEDING_OR_FOLLOWING_SIZE,
            "invalid preceding or following size in window function",
        ));
    }

    // A NaN sorts after every other value, as in float8_cmp_internal. The
    // offset cannot change the answer.
    if val.is_nan() {
        return Ok(datum::bool(if base.is_nan() { true } else { !less }));
    } else if base.is_nan() {
        return Ok(datum::bool(less));
    }

    // When both are infinite, base +/- offset can be NaN. PostgreSQL takes
    // +inf to be infinitely before +inf and -inf to be infinitely after
    // -inf, so every value is in such a frame.
    if offset.is_infinite() && base.is_infinite() && (if sub { base > 0.0 } else { base < 0.0 }) {
        return Ok(datum::bool(true));
    }

    // An overflow of the sum gives an infinity with the right sign, which
    // compares correctly.
    let sum = if sub { base - offset } else { base + offset };
    Ok(datum::bool(if less { val <= sum } else { val >= sum }))
}

fn ftod(call: &Call<'_>) -> Result<Value> {
    Ok(datum::float8(f64::from(call.float4(0))))
}

fn dtof(call: &Call<'_>) -> Result<Value> {
    let num = call.float8(0);
    let result = num as f32;
    if result.is_infinite() && !num.is_infinite() {
        return Err(float_overflow_error());
    }
    if result == 0.0 && num != 0.0 {
        return Err(float_underflow_error());
    }
    Ok(datum::float4(result))
}

fn dtoi4(call: &Call<'_>) -> Result<Value> {
    // Round first, so that a value a little out of range that rounds into
    // the range is not an error. A NaN or an infinity stays as it is.
    let num = call.float8(0).round_ties_even();
    if num.is_nan() || !(-2147483648.0..2147483648.0).contains(&num) {
        return Err(ereport(
            ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
            "integer out of range",
        ));
    }
    Ok(datum::int32(num as i32))
}

fn dtoi2(call: &Call<'_>) -> Result<Value> {
    let num = call.float8(0).round_ties_even();
    if num.is_nan() || !(-32768.0..32768.0).contains(&num) {
        return Err(ereport(
            ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
            "smallint out of range",
        ));
    }
    Ok(datum::int16(num as i16))
}

fn i4tod(call: &Call<'_>) -> Result<Value> {
    Ok(datum::float8(f64::from(call.int32(0))))
}

fn i2tod(call: &Call<'_>) -> Result<Value> {
    Ok(datum::float8(f64::from(call.int16(0))))
}

fn ftoi4(call: &Call<'_>) -> Result<Value> {
    let num = call.float4(0).round_ties_even();
    if num.is_nan() || !(-2147483648.0_f32..2147483648.0_f32).contains(&num) {
        return Err(ereport(
            ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
            "integer out of range",
        ));
    }
    Ok(datum::int32(num as i32))
}

fn ftoi2(call: &Call<'_>) -> Result<Value> {
    let num = call.float4(0).round_ties_even();
    if num.is_nan() || !(-32768.0_f32..32768.0_f32).contains(&num) {
        return Err(ereport(
            ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
            "smallint out of range",
        ));
    }
    Ok(datum::int16(num as i16))
}

fn i4tof(call: &Call<'_>) -> Result<Value> {
    // The nearest float4, as the cast of C.
    Ok(datum::float4(call.int32(0) as f32))
}

fn i2tof(call: &Call<'_>) -> Result<Value> {
    Ok(datum::float4(f32::from(call.int16(0))))
}

fn dround(call: &Call<'_>) -> Result<Value> {
    // C's rint(): a tie goes to the even integer.
    Ok(datum::float8(call.float8(0).round_ties_even()))
}

fn dceil(call: &Call<'_>) -> Result<Value> {
    Ok(datum::float8(call.float8(0).ceil()))
}

fn dfloor(call: &Call<'_>) -> Result<Value> {
    Ok(datum::float8(call.float8(0).floor()))
}

fn dsign(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    let result = if arg1 > 0.0 {
        1.0
    } else if arg1 < 0.0 {
        -1.0
    } else {
        // A NaN is here too, as in C.
        0.0
    };
    Ok(datum::float8(result))
}

fn dtrunc(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    let result = if arg1 >= 0.0 {
        arg1.floor()
    } else {
        -(-arg1).floor()
    };
    Ok(datum::float8(result))
}

fn dsqrt(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    if arg1 < 0.0 {
        return Err(ereport(
            ERRCODE_INVALID_ARGUMENT_FOR_POWER_FUNCTION,
            "cannot take square root of a negative number",
        ));
    }
    let result = arg1.sqrt();
    if result.is_infinite() && !arg1.is_infinite() {
        return Err(float_overflow_error());
    }
    if result == 0.0 && arg1 != 0.0 {
        return Err(float_underflow_error());
    }
    Ok(datum::float8(result))
}

fn dcbrt(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    let result = arg1.cbrt();
    if result.is_infinite() && !arg1.is_infinite() {
        return Err(float_overflow_error());
    }
    if result == 0.0 && arg1 != 0.0 {
        return Err(float_underflow_error());
    }
    Ok(datum::float8(result))
}

fn dpow(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    let arg2 = call.float8(1);

    // POSIX says that NaN ^ 0 = 1 and 1 ^ NaN = 1, and that every other
    // case with a NaN gives NaN.
    if arg1.is_nan() {
        return Ok(datum::float8(if arg2.is_nan() || arg2 != 0.0 {
            f64::NAN
        } else {
            1.0
        }));
    }
    if arg2.is_nan() {
        return Ok(datum::float8(if arg1 != 1.0 { f64::NAN } else { 1.0 }));
    }

    // The SQL standard gives these errors their own SQLSTATE.
    if arg1 == 0.0 && arg2 < 0.0 {
        return Err(ereport(
            ERRCODE_INVALID_ARGUMENT_FOR_POWER_FUNCTION,
            "zero raised to a negative power is undefined",
        ));
    }
    if arg1 < 0.0 && arg2.floor() != arg2 {
        return Err(ereport(
            ERRCODE_INVALID_ARGUMENT_FOR_POWER_FUNCTION,
            "a negative number raised to a non-integer power yields a complex result",
        ));
    }

    // PostgreSQL does not trust pow() with an infinity, and decides those
    // cases by the rules of POSIX. An infinite y comes first, so that an
    // infinite x with it needs no rule.
    let result = if arg2.is_infinite() {
        let absx = arg1.abs();
        if absx == 1.0 {
            1.0
        } else if arg2 > 0.0 {
            // y = +Inf
            if absx > 1.0 {
                arg2
            } else {
                0.0
            }
        } else {
            // y = -Inf
            if absx > 1.0 {
                0.0
            } else {
                -arg2
            }
        }
    } else if arg1.is_infinite() {
        if arg2 == 0.0 {
            1.0
        } else if arg1 > 0.0 {
            // x = +Inf
            if arg2 > 0.0 {
                arg1
            } else {
                0.0
            }
        } else {
            // x = -Inf. The sign of the result depends on whether y is an
            // odd integer. y is an integer because of the test above. It is
            // odd when y/2 is not an integer.
            let halfy = arg2 / 2.0;
            let yisoddinteger = halfy.floor() != halfy;
            if arg2 > 0.0 {
                if yisoddinteger {
                    arg1
                } else {
                    -arg1
                }
            } else if yisoddinteger {
                -0.0
            } else {
                0.0
            }
        }
    } else {
        let result = arg1.powf(arg2);
        if result.is_nan() {
            // The tests above leave no domain error. C has this code for an
            // old pow() that fails when abs(y) is more than 2^63.
            if arg1 == 0.0 {
                0.0
            } else {
                let absx = arg1.abs();
                let grows = if arg2 >= 0.0 { absx > 1.0 } else { absx < 1.0 };
                if absx == 1.0 {
                    1.0
                } else if grows {
                    return Err(float_overflow_error());
                } else {
                    return Err(float_underflow_error());
                }
            }
        } else {
            // C also reads errno. A pow() that sets ERANGE returns an
            // infinity for an overflow and zero for an underflow, so these
            // two tests find the same cases.
            if result.is_infinite() {
                return Err(float_overflow_error());
            }
            if result == 0.0 && arg1 != 0.0 {
                return Err(float_underflow_error());
            }
            result
        }
    };
    Ok(datum::float8(result))
}

fn dexp(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    let result = if arg1.is_nan() {
        arg1
    } else if arg1.is_infinite() {
        // exp(-Inf) is 0.
        if arg1 > 0.0 {
            arg1
        } else {
            0.0
        }
    } else {
        // C also reads errno. An exp() that sets ERANGE returns an infinity
        // or zero, so these two tests find the same cases.
        let result = arg1.exp();
        if result.is_infinite() {
            return Err(float_overflow_error());
        } else if result == 0.0 {
            return Err(float_underflow_error());
        }
        result
    };
    Ok(datum::float8(result))
}

fn dlog1(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    check_argument_of_logarithm(arg1)?;
    let result = arg1.ln();
    if result.is_infinite() && !arg1.is_infinite() {
        return Err(float_overflow_error());
    }
    if result == 0.0 && arg1 != 1.0 {
        return Err(float_underflow_error());
    }
    Ok(datum::float8(result))
}

fn dlog10(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    check_argument_of_logarithm(arg1)?;
    let result = arg1.log10();
    if result.is_infinite() && !arg1.is_infinite() {
        return Err(float_overflow_error());
    }
    if result == 0.0 && arg1 != 1.0 {
        return Err(float_underflow_error());
    }
    Ok(datum::float8(result))
}

/// The errors of `dlog1` and `dlog10` for an argument that has no
/// logarithm. The SQL standard gives them their own SQLSTATE.
fn check_argument_of_logarithm(arg1: f64) -> Result<()> {
    if arg1 == 0.0 {
        return Err(ereport(
            ERRCODE_INVALID_ARGUMENT_FOR_LOG,
            "cannot take logarithm of zero",
        ));
    }
    if arg1 < 0.0 {
        return Err(ereport(
            ERRCODE_INVALID_ARGUMENT_FOR_LOG,
            "cannot take logarithm of a negative number",
        ));
    }
    Ok(())
}

fn dacos(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    if arg1.is_nan() {
        return Ok(datum::float8(f64::NAN));
    }
    if !(-1.0..=1.0).contains(&arg1) {
        return Err(input_is_out_of_range());
    }
    let result = arg1.acos();
    if result.is_infinite() {
        return Err(float_overflow_error());
    }
    Ok(datum::float8(result))
}

fn dasin(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    if arg1.is_nan() {
        return Ok(datum::float8(f64::NAN));
    }
    if !(-1.0..=1.0).contains(&arg1) {
        return Err(input_is_out_of_range());
    }
    let result = arg1.asin();
    if result.is_infinite() {
        return Err(float_overflow_error());
    }
    Ok(datum::float8(result))
}

fn datan(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    if arg1.is_nan() {
        return Ok(datum::float8(f64::NAN));
    }
    let result = arg1.atan();
    if result.is_infinite() {
        return Err(float_overflow_error());
    }
    Ok(datum::float8(result))
}

fn datan2(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    let arg2 = call.float8(1);
    if arg1.is_nan() || arg2.is_nan() {
        return Ok(datum::float8(f64::NAN));
    }
    let result = arg1.atan2(arg2);
    if result.is_infinite() {
        return Err(float_overflow_error());
    }
    Ok(datum::float8(result))
}

fn dcos(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    if arg1.is_nan() {
        return Ok(datum::float8(f64::NAN));
    }
    // C also reads errno after cos(). The C library sets it only for an
    // infinite input, which this test finds.
    if arg1.is_infinite() {
        return Err(input_is_out_of_range());
    }
    let result = arg1.cos();
    if result.is_infinite() {
        return Err(float_overflow_error());
    }
    Ok(datum::float8(result))
}

fn dcot(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    if arg1.is_nan() {
        return Ok(datum::float8(f64::NAN));
    }
    if arg1.is_infinite() {
        return Err(input_is_out_of_range());
    }
    // No test for an overflow, because cot(0) is an infinity.
    Ok(datum::float8(1.0 / arg1.tan()))
}

fn dsin(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    if arg1.is_nan() {
        return Ok(datum::float8(f64::NAN));
    }
    if arg1.is_infinite() {
        return Err(input_is_out_of_range());
    }
    let result = arg1.sin();
    if result.is_infinite() {
        return Err(float_overflow_error());
    }
    Ok(datum::float8(result))
}

fn dtan(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    if arg1.is_nan() {
        return Ok(datum::float8(f64::NAN));
    }
    if arg1.is_infinite() {
        return Err(input_is_out_of_range());
    }
    // No test for an overflow, because tan(pi/2) is an infinity.
    Ok(datum::float8(arg1.tan()))
}

fn dacosd(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    if arg1.is_nan() {
        return Ok(datum::float8(f64::NAN));
    }
    let constants = degree_constants();
    if !(-1.0..=1.0).contains(&arg1) {
        return Err(input_is_out_of_range());
    }
    let result = if arg1 >= 0.0 {
        constants.acosd_q1(arg1)
    } else {
        90.0 + constants.asind_q1(-arg1)
    };
    if result.is_infinite() {
        return Err(float_overflow_error());
    }
    Ok(datum::float8(result))
}

fn dasind(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    if arg1.is_nan() {
        return Ok(datum::float8(f64::NAN));
    }
    let constants = degree_constants();
    if !(-1.0..=1.0).contains(&arg1) {
        return Err(input_is_out_of_range());
    }
    let result = if arg1 >= 0.0 {
        constants.asind_q1(arg1)
    } else {
        -constants.asind_q1(-arg1)
    };
    if result.is_infinite() {
        return Err(float_overflow_error());
    }
    Ok(datum::float8(result))
}

fn datand(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    if arg1.is_nan() {
        return Ok(datum::float8(f64::NAN));
    }
    let constants = degree_constants();
    // The division makes the result exactly 45 when arg1 is 1.
    let atan_arg1 = arg1.atan();
    let result = (atan_arg1 / constants.atan_1_0) * 45.0;
    if result.is_infinite() {
        return Err(float_overflow_error());
    }
    Ok(datum::float8(result))
}

fn datan2d(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    let arg2 = call.float8(1);
    if arg1.is_nan() || arg2.is_nan() {
        return Ok(datum::float8(f64::NAN));
    }
    let constants = degree_constants();
    let atan2_arg1_arg2 = arg1.atan2(arg2);
    let result = (atan2_arg1_arg2 / constants.atan_1_0) * 45.0;
    if result.is_infinite() {
        return Err(float_overflow_error());
    }
    Ok(datum::float8(result))
}

fn dcosd(call: &Call<'_>) -> Result<Value> {
    let mut arg1 = call.float8(0);
    let mut sign = 1.0;
    if arg1.is_nan() {
        return Ok(datum::float8(f64::NAN));
    }
    if arg1.is_infinite() {
        return Err(input_is_out_of_range());
    }
    let constants = degree_constants();

    // Reduce the input to the range [0,90] degrees. `%` is C's fmod().
    arg1 %= 360.0;
    if arg1 < 0.0 {
        // cosd(-x) = cosd(x)
        arg1 = -arg1;
    }
    if arg1 > 180.0 {
        // cosd(360-x) = cosd(x)
        arg1 = 360.0 - arg1;
    }
    if arg1 > 90.0 {
        // cosd(180-x) = -cosd(x)
        arg1 = 180.0 - arg1;
        sign = -sign;
    }

    let result = sign * constants.cosd_q1(arg1);
    if result.is_infinite() {
        return Err(float_overflow_error());
    }
    Ok(datum::float8(result))
}

fn dcotd(call: &Call<'_>) -> Result<Value> {
    let mut arg1 = call.float8(0);
    let mut sign = 1.0;
    if arg1.is_nan() {
        return Ok(datum::float8(f64::NAN));
    }
    if arg1.is_infinite() {
        return Err(input_is_out_of_range());
    }
    let constants = degree_constants();

    // Reduce the input to the range [0,90] degrees.
    arg1 %= 360.0;
    if arg1 < 0.0 {
        // cotd(-x) = -cotd(x)
        arg1 = -arg1;
        sign = -sign;
    }
    if arg1 > 180.0 {
        // cotd(360-x) = -cotd(x)
        arg1 = 360.0 - arg1;
        sign = -sign;
    }
    if arg1 > 90.0 {
        // cotd(180-x) = -cotd(x)
        arg1 = 180.0 - arg1;
        sign = -sign;
    }

    let cot_arg1 = constants.cosd_q1(arg1) / constants.sind_q1(arg1);
    let mut result = sign * (cot_arg1 / constants.cot_45);

    // cotd(270) is minus zero on some machines. PostgreSQL makes it a plain
    // zero.
    if result == 0.0 {
        result = 0.0;
    }
    // No test for an overflow, because cotd(0) is an infinity.
    Ok(datum::float8(result))
}

fn dsind(call: &Call<'_>) -> Result<Value> {
    let mut arg1 = call.float8(0);
    let mut sign = 1.0;
    if arg1.is_nan() {
        return Ok(datum::float8(f64::NAN));
    }
    if arg1.is_infinite() {
        return Err(input_is_out_of_range());
    }
    let constants = degree_constants();

    // Reduce the input to the range [0,90] degrees.
    arg1 %= 360.0;
    if arg1 < 0.0 {
        // sind(-x) = -sind(x)
        arg1 = -arg1;
        sign = -sign;
    }
    if arg1 > 180.0 {
        // sind(360-x) = -sind(x)
        arg1 = 360.0 - arg1;
        sign = -sign;
    }
    if arg1 > 90.0 {
        // sind(180-x) = sind(x)
        arg1 = 180.0 - arg1;
    }

    let result = sign * constants.sind_q1(arg1);
    if result.is_infinite() {
        return Err(float_overflow_error());
    }
    Ok(datum::float8(result))
}

fn dtand(call: &Call<'_>) -> Result<Value> {
    let mut arg1 = call.float8(0);
    let mut sign = 1.0;
    if arg1.is_nan() {
        return Ok(datum::float8(f64::NAN));
    }
    if arg1.is_infinite() {
        return Err(input_is_out_of_range());
    }
    let constants = degree_constants();

    // Reduce the input to the range [0,90] degrees.
    arg1 %= 360.0;
    if arg1 < 0.0 {
        // tand(-x) = -tand(x)
        arg1 = -arg1;
        sign = -sign;
    }
    if arg1 > 180.0 {
        // tand(360-x) = -tand(x)
        arg1 = 360.0 - arg1;
        sign = -sign;
    }
    if arg1 > 90.0 {
        // tand(180-x) = -tand(x)
        arg1 = 180.0 - arg1;
        sign = -sign;
    }

    let tan_arg1 = constants.sind_q1(arg1) / constants.cosd_q1(arg1);
    let mut result = sign * (tan_arg1 / constants.tan_45);

    // tand(180) is minus zero on some machines. PostgreSQL makes it a plain
    // zero.
    if result == 0.0 {
        result = 0.0;
    }
    // No test for an overflow, because tand(90) is an infinity.
    Ok(datum::float8(result))
}

/// The constants that make the functions in degrees exact at some angles:
/// the static variables `sin_30` and so on of the C file.
struct DegreeConstants {
    sin_30: f64,
    one_minus_cos_60: f64,
    asin_0_5: f64,
    acos_0_5: f64,
    atan_1_0: f64,
    tan_45: f64,
    cot_45: f64,
}

/// `INIT_DEGREE_CONSTANTS`.
fn degree_constants() -> &'static DegreeConstants {
    static CONSTANTS: OnceLock<DegreeConstants> = OnceLock::new();
    CONSTANTS.get_or_init(init_degree_constants)
}

/// `init_degree_constants`.
///
/// The constants must come from the same sin() and so on that the
/// functions call later. A compiler can compute sin() of a constant with
/// another sin(). C hides the constants in variables for that reason, and
/// `black_box` hides them here.
fn init_degree_constants() -> DegreeConstants {
    use std::hint::black_box;

    let mut constants = DegreeConstants {
        sin_30: (black_box(30.0) * RADIANS_PER_DEGREE).sin(),
        one_minus_cos_60: 1.0 - (black_box(60.0) * RADIANS_PER_DEGREE).cos(),
        asin_0_5: black_box(0.5_f64).asin(),
        acos_0_5: black_box(0.5_f64).acos(),
        atan_1_0: black_box(1.0_f64).atan(),
        // The next two need the first two.
        tan_45: 0.0,
        cot_45: 0.0,
    };
    let forty_five = black_box(45.0);
    constants.tan_45 = constants.sind_q1(forty_five) / constants.cosd_q1(forty_five);
    constants.cot_45 = constants.cosd_q1(forty_five) / constants.sind_q1(forty_five);
    constants
}

impl DegreeConstants {
    /// `asind_q1`: the inverse sine of `x` in degrees, for `x` in [0, 1].
    /// The result is exact for 0, 0.5 and 1.
    fn asind_q1(&self, x: f64) -> f64 {
        // Each expression gives exactly 30 for x = 0.5, so the two parts
        // join.
        if x <= 0.5 {
            let asin_x = x.asin();
            (asin_x / self.asin_0_5) * 30.0
        } else {
            let acos_x = x.acos();
            // 90.0 - (acos_x / acos_0_5) * 60.0 in C.
            fused_multiply_add(-(acos_x / self.acos_0_5), 60.0, 90.0)
        }
    }

    /// `acosd_q1`: the inverse cosine of `x` in degrees, for `x` in [0, 1].
    /// The result is exact for 0, 0.5 and 1.
    fn acosd_q1(&self, x: f64) -> f64 {
        if x <= 0.5 {
            let asin_x = x.asin();
            // 90.0 - (asin_x / asin_0_5) * 30.0 in C.
            fused_multiply_add(-(asin_x / self.asin_0_5), 30.0, 90.0)
        } else {
            let acos_x = x.acos();
            (acos_x / self.acos_0_5) * 60.0
        }
    }

    /// `sind_q1`: the sine of an angle of 0 to 90 degrees. The result is
    /// exact for 0, 30 and 90 degrees.
    fn sind_q1(&self, x: f64) -> f64 {
        if x <= 30.0 {
            self.sind_0_to_30(x)
        } else {
            self.cosd_0_to_60(90.0 - x)
        }
    }

    /// `cosd_q1`: the cosine of an angle of 0 to 90 degrees. The result is
    /// exact for 0, 60 and 90 degrees.
    fn cosd_q1(&self, x: f64) -> f64 {
        if x <= 60.0 {
            self.cosd_0_to_60(x)
        } else {
            self.sind_0_to_30(90.0 - x)
        }
    }

    /// `sind_0_to_30`: the sine of an angle of 0 to 30 degrees: exactly 0
    /// for 0 and exactly 0.5 for 30.
    fn sind_0_to_30(&self, x: f64) -> f64 {
        let sin_x = (x * RADIANS_PER_DEGREE).sin();
        (sin_x / self.sin_30) / 2.0
    }

    /// `cosd_0_to_60`: the cosine of an angle of 0 to 60 degrees: exactly 1
    /// for 0 and exactly 0.5 for 60.
    fn cosd_0_to_60(&self, x: f64) -> f64 {
        let one_minus_cos_x = 1.0 - (x * RADIANS_PER_DEGREE).cos();
        1.0 - (one_minus_cos_x / self.one_minus_cos_60) / 2.0
    }
}

/// `a` * `b` + `c` with one rounding.
///
/// FIXME(pg-fp-contract): C lets a compiler compute a * b + c with one
/// fused instruction, which rounds once, or with two instructions, which
/// round twice. So the last bit of some results of PostgreSQL depends on
/// the compiler and on the processor. gcc on aarch64, which built the
/// reference server, fuses each multiplication whose only use is an
/// addition or a subtraction. gcc on x86-64 does not by default. The ports
/// call this function where the reference server fuses, so that they give
/// its results on every platform. A rule that says which behavior Turso
/// wants would replace this choice.
pub(super) fn fused_multiply_add(a: f64, b: f64, c: f64) -> f64 {
    a.mul_add(b, c)
}

fn degrees(call: &Call<'_>) -> Result<Value> {
    Ok(datum::float8(float8_div(
        call.float8(0),
        RADIANS_PER_DEGREE,
    )?))
}

fn dpi(_call: &Call<'_>) -> Result<Value> {
    Ok(datum::float8(std::f64::consts::PI))
}

fn radians(call: &Call<'_>) -> Result<Value> {
    Ok(datum::float8(float8_mul(
        call.float8(0),
        RADIANS_PER_DEGREE,
    )?))
}

fn dsinh(call: &Call<'_>) -> Result<Value> {
    // After an overflow C sets the result to the infinity with the sign of
    // the argument. sinh() already returns that infinity.
    Ok(datum::float8(call.float8(0).sinh()))
}

fn dcosh(call: &Call<'_>) -> Result<Value> {
    // After an overflow C sets the result to +Inf, which cosh() already
    // returns.
    let result = call.float8(0).cosh();
    if result == 0.0 {
        return Err(float_underflow_error());
    }
    Ok(datum::float8(result))
}

fn dtanh(call: &Call<'_>) -> Result<Value> {
    let result = call.float8(0).tanh();
    if result.is_infinite() {
        return Err(float_overflow_error());
    }
    Ok(datum::float8(result))
}

fn dasinh(call: &Call<'_>) -> Result<Value> {
    Ok(datum::float8(libm::asinh(call.float8(0))))
}

fn dacosh(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    // acosh() has no value for an input below 1. A NaN passes this test.
    if arg1 < 1.0 {
        return Err(input_is_out_of_range());
    }
    Ok(datum::float8(libm::acosh(arg1)))
}

fn datanh(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    // atanh() has no value for an input outside [-1, 1]. A NaN passes this
    // test.
    #[allow(clippy::manual_range_contains, reason = "a NaN must pass")]
    if arg1 < -1.0 || arg1 > 1.0 {
        return Err(input_is_out_of_range());
    }
    let result = if arg1 == -1.0 {
        f64::NEG_INFINITY
    } else if arg1 == 1.0 {
        f64::INFINITY
    } else {
        libm::atanh(arg1)
    };
    Ok(datum::float8(result))
}

fn derf(call: &Call<'_>) -> Result<Value> {
    let result = libm::erf(call.float8(0));
    if result.is_infinite() {
        return Err(float_overflow_error());
    }
    Ok(datum::float8(result))
}

fn derfc(call: &Call<'_>) -> Result<Value> {
    let result = libm::erfc(call.float8(0));
    if result.is_infinite() {
        return Err(float_overflow_error());
    }
    Ok(datum::float8(result))
}

fn dgamma(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    let result = if arg1.is_nan() {
        arg1
    } else if arg1.is_infinite() {
        // POSIX says that -Inf is a domain error.
        if arg1 < 0.0 {
            return Err(float_overflow_error());
        }
        arg1
    } else {
        // C also reads errno. tgamma() sets it only when the result is an
        // infinity, a NaN or zero, which these tests find. The gamma
        // function has no zeros, so a zero is an underflow.
        let result = libm::tgamma(arg1);
        if result.is_infinite() || result.is_nan() {
            return Err(float_overflow_error());
        } else if result == 0.0 {
            return Err(float_underflow_error());
        }
        result
    };
    Ok(datum::float8(result))
}

fn dlgamma(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.float8(0);
    let result = libm::lgamma(arg1);
    // C also reads errno. lgamma() sets ERANGE for an overflow and for a
    // pole (zero and the negative integers), and returns an infinity then.
    if result.is_infinite() && !arg1.is_infinite() {
        return Err(float_overflow_error());
    }
    Ok(datum::float8(result))
}

/// The functions of the C library that the standard library of Rust has no
/// stable method for, or computes in another way.
///
/// FIXME(pg-libc): PostgreSQL calls erf(), erfc(), tgamma() and lgamma() of
/// the C library. Rust has `f64::erf`, `f64::erfc`, `f64::gamma` and
/// `f64::ln_gamma`, which call the same C functions, but they are not
/// stable. When they are stable, they replace these declarations.
/// `f64::asinh`, `f64::acosh` and `f64::atanh` do not call the C library.
/// They use formulas that lose accuracy: `f64::asinh` gives an infinity for
/// 1.7e308 and `f64::acosh` has 9 correct digits near 1. So the ports call
/// asinh(), acosh() and atanh() of the C library, as PostgreSQL does.
#[allow(unsafe_code)]
mod libm {
    use std::ffi::c_int;

    extern "C" {
        #[link_name = "asinh"]
        fn c_asinh(x: f64) -> f64;
        #[link_name = "acosh"]
        fn c_acosh(x: f64) -> f64;
        #[link_name = "atanh"]
        fn c_atanh(x: f64) -> f64;
        #[link_name = "erf"]
        fn c_erf(x: f64) -> f64;
        #[link_name = "erfc"]
        fn c_erfc(x: f64) -> f64;
        #[link_name = "tgamma"]
        fn c_tgamma(x: f64) -> f64;
        #[link_name = "lgamma_r"]
        fn c_lgamma_r(x: f64, sign: *mut c_int) -> f64;
    }

    pub(super) fn erf(x: f64) -> f64 {
        // SAFETY: erf() of the C library takes a double by value and reads
        // no other memory.
        unsafe { c_erf(x) }
    }

    pub(super) fn asinh(x: f64) -> f64 {
        // SAFETY: as for erf().
        unsafe { c_asinh(x) }
    }

    pub(super) fn acosh(x: f64) -> f64 {
        // SAFETY: as for erf().
        unsafe { c_acosh(x) }
    }

    pub(super) fn atanh(x: f64) -> f64 {
        // SAFETY: as for erf().
        unsafe { c_atanh(x) }
    }

    pub(super) fn erfc(x: f64) -> f64 {
        // SAFETY: as for erf().
        unsafe { c_erfc(x) }
    }

    pub(super) fn tgamma(x: f64) -> f64 {
        // SAFETY: as for erf().
        unsafe { c_tgamma(x) }
    }

    /// lgamma() of C writes the sign of the gamma function to a global
    /// variable, which is not safe with threads. lgamma_r() writes it to
    /// its second argument and returns the same number.
    pub(super) fn lgamma(x: f64) -> f64 {
        let mut sign: c_int = 0;
        // SAFETY: lgamma_r() takes a double by value and writes one int
        // through the pointer, which points to a live int.
        unsafe { c_lgamma_r(x, &mut sign) }
    }
}

fn float8_accum(call: &Call<'_>) -> Result<Value> {
    let transvalues = check_float8_array::<3>(getarg_arraytype(call, 0), "float8_accum")?;
    accum(transvalues, call.float8(1))
}

fn float4_accum(call: &Call<'_>) -> Result<Value> {
    let transvalues = check_float8_array::<3>(getarg_arraytype(call, 0), "float4_accum")?;
    // The computations are in float8.
    accum(transvalues, f64::from(call.float4(1)))
}

/// The code that `float8_accum` and `float4_accum` have each a copy of:
/// adds `newval` to the state N, Sx = sum(X), Sxx = sum((X-Sx/N)^2) with
/// the Youngs-Cramer algorithm.
fn accum(transvalues: [f64; 3], newval: f64) -> Result<Value> {
    let [mut n, mut sx, mut sxx] = transvalues;

    n += 1.0;
    sx += newval;
    if transvalues[0] > 0.0 {
        // One fused operation: see [fused_multiply_add].
        let tmp = fused_multiply_add(newval, n, -sx);
        sxx += tmp * tmp / (n * transvalues[0]);

        // An overflow is an error only when finite inputs give an infinite
        // result. Sxx must be NaN when an input is infinite, so it never
        // becomes infinite.
        if sx.is_infinite() || sxx.is_infinite() {
            if !transvalues[1].is_infinite() && !newval.is_infinite() {
                return Err(float_overflow_error());
            }
            sxx = f64::NAN;
        }
    } else {
        // Sxx stays 0 at the first input. But when the first input is Inf
        // or NaN, Sxx must be NaN: else the variance of that one input
        // would be zero.
        if newval.is_nan() || newval.is_infinite() {
            sxx = f64::NAN;
        }
    }

    // In an aggregate C changes the array in place. The state of an
    // aggregate has the lower bound 1, so the new array is the same.
    construct_array(&[n, sx, sxx].map(datum::float8), FLOAT8OID)
}

fn float8_avg(call: &Call<'_>) -> Result<Value> {
    let [n, sx, _] = check_float8_array::<3>(getarg_arraytype(call, 0), "float8_avg")?;
    // SQL defines AVG of no values to be NULL.
    if n == 0.0 {
        return Ok(Value::Null);
    }
    Ok(datum::float8(sx / n))
}

fn float8_var_pop(call: &Call<'_>) -> Result<Value> {
    let [n, _, sxx] = check_float8_array::<3>(getarg_arraytype(call, 0), "float8_var_pop")?;
    // The population variance of no values is NULL.
    if n == 0.0 {
        return Ok(Value::Null);
    }
    Ok(datum::float8(sxx / n))
}

fn float8_var_samp(call: &Call<'_>) -> Result<Value> {
    let [n, _, sxx] = check_float8_array::<3>(getarg_arraytype(call, 0), "float8_var_samp")?;
    // The sample variance of no values or of one value is NULL.
    if n <= 1.0 {
        return Ok(Value::Null);
    }
    Ok(datum::float8(sxx / (n - 1.0)))
}

fn float8_stddev_pop(call: &Call<'_>) -> Result<Value> {
    let [n, _, sxx] = check_float8_array::<3>(getarg_arraytype(call, 0), "float8_stddev_pop")?;
    if n == 0.0 {
        return Ok(Value::Null);
    }
    Ok(datum::float8((sxx / n).sqrt()))
}

fn float8_stddev_samp(call: &Call<'_>) -> Result<Value> {
    let [n, _, sxx] = check_float8_array::<3>(getarg_arraytype(call, 0), "float8_stddev_samp")?;
    if n <= 1.0 {
        return Ok(Value::Null);
    }
    Ok(datum::float8((sxx / (n - 1.0)).sqrt()))
}

fn float8_regr_accum(call: &Call<'_>) -> Result<Value> {
    let transvalues = check_float8_array::<6>(getarg_arraytype(call, 0), "float8_regr_accum")?;
    // Y is the first argument of these aggregates.
    let newval_y = call.float8(1);
    let newval_x = call.float8(2);
    let [mut n, mut sx, mut sxx, mut sy, mut syy, mut sxy] = transvalues;

    // The Youngs-Cramer algorithm, as in float8_accum.
    n += 1.0;
    sx += newval_x;
    sy += newval_y;
    if transvalues[0] > 0.0 {
        // Fused operations: see [fused_multiply_add].
        let tmp_x = fused_multiply_add(newval_x, n, -sx);
        let tmp_y = fused_multiply_add(newval_y, n, -sy);
        let scale = 1.0 / (n * transvalues[0]);
        sxx = fused_multiply_add(tmp_x * tmp_x, scale, sxx);
        syy = fused_multiply_add(tmp_y * tmp_y, scale, syy);
        sxy = fused_multiply_add(tmp_x * tmp_y, scale, sxy);

        // An overflow is an error only when finite inputs give an infinite
        // result. Sxx, Syy and Sxy must be NaN when one of their inputs is
        // infinite, so they never become infinite.
        if sx.is_infinite()
            || sxx.is_infinite()
            || sy.is_infinite()
            || syy.is_infinite()
            || sxy.is_infinite()
        {
            if ((sx.is_infinite() || sxx.is_infinite())
                && !transvalues[1].is_infinite()
                && !newval_x.is_infinite())
                || ((sy.is_infinite() || syy.is_infinite())
                    && !transvalues[3].is_infinite()
                    && !newval_y.is_infinite())
                || (sxy.is_infinite()
                    && !transvalues[1].is_infinite()
                    && !newval_x.is_infinite()
                    && !transvalues[3].is_infinite()
                    && !newval_y.is_infinite())
            {
                return Err(float_overflow_error());
            }

            if sxx.is_infinite() {
                sxx = f64::NAN;
            }
            if syy.is_infinite() {
                syy = f64::NAN;
            }
            if sxy.is_infinite() {
                sxy = f64::NAN;
            }
        }
    } else {
        // The sums of squares stay 0 at the first input. But when the first
        // input is Inf or NaN, the sums that depend on it must be NaN.
        if newval_x.is_nan() || newval_x.is_infinite() {
            sxx = f64::NAN;
            sxy = f64::NAN;
        }
        if newval_y.is_nan() || newval_y.is_infinite() {
            syy = f64::NAN;
            sxy = f64::NAN;
        }
    }

    construct_array(&[n, sx, sxx, sy, syy, sxy].map(datum::float8), FLOAT8OID)
}

fn float8_regr_sxx(call: &Call<'_>) -> Result<Value> {
    let [n, _, sxx, _, _, _] =
        check_float8_array::<6>(getarg_arraytype(call, 0), "float8_regr_sxx")?;
    // NULL when N is 0.
    if n < 1.0 {
        return Ok(Value::Null);
    }
    Ok(datum::float8(sxx))
}

fn float8_regr_syy(call: &Call<'_>) -> Result<Value> {
    let [n, _, _, _, syy, _] =
        check_float8_array::<6>(getarg_arraytype(call, 0), "float8_regr_syy")?;
    if n < 1.0 {
        return Ok(Value::Null);
    }
    Ok(datum::float8(syy))
}

fn float8_regr_sxy(call: &Call<'_>) -> Result<Value> {
    let [n, _, _, _, _, sxy] =
        check_float8_array::<6>(getarg_arraytype(call, 0), "float8_regr_sxy")?;
    if n < 1.0 {
        return Ok(Value::Null);
    }
    Ok(datum::float8(sxy))
}

fn float8_regr_avgx(call: &Call<'_>) -> Result<Value> {
    let [n, sx, _, _, _, _] =
        check_float8_array::<6>(getarg_arraytype(call, 0), "float8_regr_avgx")?;
    if n < 1.0 {
        return Ok(Value::Null);
    }
    Ok(datum::float8(sx / n))
}

fn float8_regr_avgy(call: &Call<'_>) -> Result<Value> {
    let [n, _, _, sy, _, _] =
        check_float8_array::<6>(getarg_arraytype(call, 0), "float8_regr_avgy")?;
    if n < 1.0 {
        return Ok(Value::Null);
    }
    Ok(datum::float8(sy / n))
}

fn float8_covar_pop(call: &Call<'_>) -> Result<Value> {
    let [n, _, _, _, _, sxy] =
        check_float8_array::<6>(getarg_arraytype(call, 0), "float8_covar_pop")?;
    if n < 1.0 {
        return Ok(Value::Null);
    }
    Ok(datum::float8(sxy / n))
}

fn float8_covar_samp(call: &Call<'_>) -> Result<Value> {
    let [n, _, _, _, _, sxy] =
        check_float8_array::<6>(getarg_arraytype(call, 0), "float8_covar_samp")?;
    // NULL when N is 0 or 1.
    if n < 2.0 {
        return Ok(Value::Null);
    }
    Ok(datum::float8(sxy / (n - 1.0)))
}

fn float8_corr(call: &Call<'_>) -> Result<Value> {
    let [n, _, sxx, _, syy, sxy] =
        check_float8_array::<6>(getarg_arraytype(call, 0), "float8_corr")?;
    if n < 1.0 {
        return Ok(Value::Null);
    }
    // The SQL standard gives NULL for a horizontal and for a vertical line.
    if sxx == 0.0 || syy == 0.0 {
        return Ok(Value::Null);
    }
    Ok(datum::float8(sxy / (sxx * syy).sqrt()))
}

fn float8_regr_r2(call: &Call<'_>) -> Result<Value> {
    let [n, _, sxx, _, syy, sxy] =
        check_float8_array::<6>(getarg_arraytype(call, 0), "float8_regr_r2")?;
    if n < 1.0 {
        return Ok(Value::Null);
    }
    // The SQL standard gives NULL for a vertical line.
    if sxx == 0.0 {
        return Ok(Value::Null);
    }
    // The SQL standard gives 1.0 for a horizontal line.
    if syy == 0.0 {
        return Ok(datum::float8(1.0));
    }
    Ok(datum::float8((sxy * sxy) / (sxx * syy)))
}

fn float8_regr_slope(call: &Call<'_>) -> Result<Value> {
    let [n, _, sxx, _, _, sxy] =
        check_float8_array::<6>(getarg_arraytype(call, 0), "float8_regr_slope")?;
    if n < 1.0 {
        return Ok(Value::Null);
    }
    // The SQL standard gives NULL for a vertical line.
    if sxx == 0.0 {
        return Ok(Value::Null);
    }
    Ok(datum::float8(sxy / sxx))
}

fn float8_regr_intercept(call: &Call<'_>) -> Result<Value> {
    let [n, sx, sxx, sy, _, sxy] =
        check_float8_array::<6>(getarg_arraytype(call, 0), "float8_regr_intercept")?;
    if n < 1.0 {
        return Ok(Value::Null);
    }
    // The SQL standard gives NULL for a vertical line.
    if sxx == 0.0 {
        return Ok(Value::Null);
    }
    Ok(datum::float8((sy - sx * sxy / sxx) / n))
}

/// `check_float8_array`: the `N` numbers of the `float8[]` state of an
/// aggregate. A user can call a transition function with another array,
/// and gets the error of C.
fn check_float8_array<const N: usize>(transarray: ArrayType<'_>, caller: &str) -> Result<[f64; N]> {
    if transarray.dims() != [N as i32] || transarray.hasnull() || transarray.elemtype() != FLOAT8OID
    {
        // elog(ERROR) in C.
        return Err(ereport(
            ERRCODE_INTERNAL_ERROR,
            format!("{caller}: expected {N}-element float8 array"),
        ));
    }
    Ok(std::array::from_fn(|i| transarray.get(i).float()))
}

fn width_bucket_float8(call: &Call<'_>) -> Result<Value> {
    let operand = call.float8(0);
    let bound1 = call.float8(1);
    let bound2 = call.float8(2);
    let count = call.int32(3);

    if count <= 0 {
        return Err(ereport(
            ERRCODE_INVALID_ARGUMENT_FOR_WIDTH_BUCKET_FUNCTION,
            "count must be greater than zero",
        ));
    }
    if operand.is_nan() || bound1.is_nan() || bound2.is_nan() {
        return Err(ereport(
            ERRCODE_INVALID_ARGUMENT_FOR_WIDTH_BUCKET_FUNCTION,
            "operand, lower bound, and upper bound cannot be NaN",
        ));
    }
    // The operand can be infinite.
    if bound1.is_infinite() || bound2.is_infinite() {
        return Err(ereport(
            ERRCODE_INVALID_ARGUMENT_FOR_WIDTH_BUCKET_FUNCTION,
            "lower and upper bounds must be finite",
        ));
    }

    let integer_out_of_range =
        || ereport(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE, "integer out of range");
    // The bucket of an operand that is inside the bounds. The quotient is
    // in [0,1]. It can round to 1.0, which would be the bucket after the
    // last one, so the result is limited to `count`.
    let inside = |quotient: f64| {
        let result = (f64::from(count) * quotient) as i32;
        result.min(count - 1) + 1
    };

    let result = if bound1 < bound2 {
        if operand < bound1 {
            0
        } else if operand >= bound2 {
            count.checked_add(1).ok_or_else(integer_out_of_range)?
        } else if !(bound2 - bound1).is_infinite() {
            inside((operand - bound1) / (bound2 - bound1))
        } else {
            // bound2 - bound1 overflows. Half of each value is exact and
            // the difference of the halves does not overflow.
            inside((operand / 2.0 - bound1 / 2.0) / (bound2 / 2.0 - bound1 / 2.0))
        }
    } else if bound1 > bound2 {
        if operand > bound1 {
            0
        } else if operand <= bound2 {
            count.checked_add(1).ok_or_else(integer_out_of_range)?
        } else if !(bound1 - bound2).is_infinite() {
            inside((bound1 - operand) / (bound1 - bound2))
        } else {
            inside((bound1 / 2.0 - operand / 2.0) / (bound1 / 2.0 - bound2 / 2.0))
        }
    } else {
        return Err(ereport(
            ERRCODE_INVALID_ARGUMENT_FOR_WIDTH_BUCKET_FUNCTION,
            "lower bound cannot equal upper bound",
        ));
    };
    Ok(datum::int32(result))
}

/// The functions of `utils/float.h` that add, subtract, multiply and
/// divide with tests for an overflow, an underflow and a division by zero.
macro_rules! float_h_arithmetic {
    ($type:ty, $pl:ident, $mi:ident, $mul:ident, $div:ident) => {
        pub(crate) fn $pl(val1: $type, val2: $type) -> Result<$type> {
            let result = val1 + val2;
            if result.is_infinite() && !val1.is_infinite() && !val2.is_infinite() {
                return Err(float_overflow_error());
            }
            Ok(result)
        }

        pub(crate) fn $mi(val1: $type, val2: $type) -> Result<$type> {
            let result = val1 - val2;
            if result.is_infinite() && !val1.is_infinite() && !val2.is_infinite() {
                return Err(float_overflow_error());
            }
            Ok(result)
        }

        pub(crate) fn $mul(val1: $type, val2: $type) -> Result<$type> {
            let result = val1 * val2;
            if result.is_infinite() && !val1.is_infinite() && !val2.is_infinite() {
                return Err(float_overflow_error());
            }
            if result == 0.0 && val1 != 0.0 && val2 != 0.0 {
                return Err(float_underflow_error());
            }
            Ok(result)
        }

        pub(crate) fn $div(val1: $type, val2: $type) -> Result<$type> {
            if val2 == 0.0 && !val1.is_nan() {
                return Err(float_zero_divide_error());
            }
            let result = val1 / val2;
            if result.is_infinite() && !val1.is_infinite() {
                return Err(float_overflow_error());
            }
            if result == 0.0 && val1 != 0.0 && !val2.is_infinite() {
                return Err(float_underflow_error());
            }
            Ok(result)
        }
    };
}

float_h_arithmetic!(f32, float4_pl, float4_mi, float4_mul, float4_div);
float_h_arithmetic!(f64, float8_pl, float8_mi, float8_mul, float8_div);

/// The comparisons of `utils/float.h`, in which a NaN is equal to a NaN and
/// greater than every other value, and `float4_cmp_internal` and
/// `float8_cmp_internal` of `float.c`.
macro_rules! float_h_comparisons {
    (
        $type:ty, $eq:ident, $ne:ident, $lt:ident, $le:ident, $gt:ident, $ge:ident,
        $cmp_internal:ident
    ) => {
        pub(crate) fn $eq(val1: $type, val2: $type) -> bool {
            if val1.is_nan() {
                val2.is_nan()
            } else {
                !val2.is_nan() && val1 == val2
            }
        }

        pub(crate) fn $ne(val1: $type, val2: $type) -> bool {
            if val1.is_nan() {
                !val2.is_nan()
            } else {
                val2.is_nan() || val1 != val2
            }
        }

        pub(crate) fn $lt(val1: $type, val2: $type) -> bool {
            !val1.is_nan() && (val2.is_nan() || val1 < val2)
        }

        pub(crate) fn $le(val1: $type, val2: $type) -> bool {
            val2.is_nan() || (!val1.is_nan() && val1 <= val2)
        }

        pub(crate) fn $gt(val1: $type, val2: $type) -> bool {
            !val2.is_nan() && (val1.is_nan() || val1 > val2)
        }

        pub(crate) fn $ge(val1: $type, val2: $type) -> bool {
            val1.is_nan() || (!val2.is_nan() && val1 >= val2)
        }

        pub(crate) fn $cmp_internal(a: $type, b: $type) -> i32 {
            if $gt(a, b) {
                1
            } else if $lt(a, b) {
                -1
            } else {
                0
            }
        }
    };
}

float_h_comparisons!(
    f32,
    float4_eq,
    float4_ne,
    float4_lt,
    float4_le,
    float4_gt,
    float4_ge,
    float4_cmp_internal
);
float_h_comparisons!(
    f64,
    float8_eq,
    float8_ne,
    float8_lt,
    float8_le,
    float8_gt,
    float8_ge,
    float8_cmp_internal
);

/// `float_overflow_error`.
pub(super) fn float_overflow_error() -> LimboError {
    ereport(
        ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
        "value out of range: overflow",
    )
}

/// `float_underflow_error`.
pub(super) fn float_underflow_error() -> LimboError {
    ereport(
        ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
        "value out of range: underflow",
    )
}

/// `float_zero_divide_error`.
fn float_zero_divide_error() -> LimboError {
    ereport(ERRCODE_DIVISION_BY_ZERO, "division by zero")
}

/// The error of the trigonometric functions for an input that has no
/// result.
fn input_is_out_of_range() -> LimboError {
    ereport(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE, "input is out of range")
}
