//! Ports of `src/backend/utils/adt/int8.c`: the functions of `int8`.
//!
//! Not here:
//! - `int8inc_support` and `generate_series_int8_support`, which only
//!   PostgreSQL's planner calls.

use turso_core::{LimboError, Result, Value};

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{
    ereport, ERRCODE_DIVISION_BY_ZERO, ERRCODE_INVALID_PARAMETER_VALUE,
    ERRCODE_INVALID_PRECEDING_OR_FOLLOWING_SIZE, ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
};
use crate::functions::numutils::{pg_lltoa, pg_strtoint64};
use crate::functions::pqformat::pq_copymsgbytes;
use crate::functions::{ports, set_ports, Port, Rows, SetPort};

pub(super) const PORTS: &[Port] = ports![
    int8in,
    int8out,
    int8recv,
    int8send,
    int8eq,
    int8ne,
    int8lt,
    int8gt,
    int8le,
    int8ge,
    int84eq,
    int84ne,
    int84lt,
    int84gt,
    int84le,
    int84ge,
    int48eq,
    int48ne,
    int48lt,
    int48gt,
    int48le,
    int48ge,
    int82eq,
    int82ne,
    int82lt,
    int82gt,
    int82le,
    int82ge,
    int28eq,
    int28ne,
    int28lt,
    int28gt,
    int28le,
    int28ge,
    in_range_int8_int8,
    int8um,
    int8up,
    int8pl,
    int8mi,
    int8mul,
    int8div,
    int8abs,
    int8mod,
    int8gcd,
    int8lcm,
    int8inc,
    int8dec,
    int8inc_any,
    int8inc_float8_float8,
    int8dec_any,
    int8larger,
    int8smaller,
    int84pl,
    int84mi,
    int84mul,
    int84div,
    int48pl,
    int48mi,
    int48mul,
    int48div,
    int82pl,
    int82mi,
    int82mul,
    int82div,
    int28pl,
    int28mi,
    int28mul,
    int28div,
    int8and,
    int8or,
    int8xor,
    int8not,
    int8shl,
    int8shr,
    int48,
    int84,
    int28,
    int82,
    i8tod,
    dtoi8,
    i8tof,
    ftoi8,
    i8tooid,
    oidtoi8,
];

pub(super) const SET_PORTS: &[SetPort] =
    set_ports![generate_series_int8, generate_series_step_int8];

fn int8in(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int64(pg_strtoint64(call.cstring(0))?))
}

fn int8out(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(pg_lltoa(call.int64(0))))
}

fn int8recv(call: &Call<'_>) -> Result<Value> {
    let bytes = pq_copymsgbytes::<8>(call.bytea(0))?;
    Ok(datum::int64(i64::from_be_bytes(bytes)))
}

fn int8send(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(call.int64(0).to_be_bytes().to_vec()))
}

/// A comparison of an `int8` and an integer. C converts the narrow operand
/// to `int8` first.
macro_rules! comparison {
    ($($name:ident($left:ident, $right:ident) $operator:tt;)*) => {$(
        fn $name(call: &Call<'_>) -> Result<Value> {
            let val1 = i64::from(call.$left(0));
            let val2 = i64::from(call.$right(1));
            Ok(datum::bool(val1 $operator val2))
        }
    )*};
}

comparison! {
    int8eq(int64, int64) ==;
    int8ne(int64, int64) !=;
    int8lt(int64, int64) <;
    int8gt(int64, int64) >;
    int8le(int64, int64) <=;
    int8ge(int64, int64) >=;
    int84eq(int64, int32) ==;
    int84ne(int64, int32) !=;
    int84lt(int64, int32) <;
    int84gt(int64, int32) >;
    int84le(int64, int32) <=;
    int84ge(int64, int32) >=;
    int48eq(int32, int64) ==;
    int48ne(int32, int64) !=;
    int48lt(int32, int64) <;
    int48gt(int32, int64) >;
    int48le(int32, int64) <=;
    int48ge(int32, int64) >=;
    int82eq(int64, int16) ==;
    int82ne(int64, int16) !=;
    int82lt(int64, int16) <;
    int82gt(int64, int16) >;
    int82le(int64, int16) <=;
    int82ge(int64, int16) >=;
    int28eq(int16, int64) ==;
    int28ne(int16, int64) !=;
    int28lt(int16, int64) <;
    int28gt(int16, int64) >;
    int28le(int16, int64) <=;
    int28ge(int16, int64) >=;
}

fn in_range_int8_int8(call: &Call<'_>) -> Result<Value> {
    let val = call.int64(0);
    let base = call.int64(1);
    let offset = call.int64(2);
    let sub = call.bool(3);
    let less = call.bool(4);
    if offset < 0 {
        return Err(ereport(
            ERRCODE_INVALID_PRECEDING_OR_FOLLOWING_SIZE,
            "invalid preceding or following size in window function",
        ));
    }
    // The offset is not negative, so its negation does not overflow.
    let offset = if sub { -offset } else { offset };
    let Some(sum) = base.checked_add(offset) else {
        // With `sub` false the true sum is more than `val`, so the answer is
        // `less`. With `sub` true the true sum is less than `val`, so the
        // answer is `!less`.
        return Ok(datum::bool(if sub { !less } else { less }));
    };
    Ok(datum::bool(if less { val <= sum } else { val >= sum }))
}

fn int8um(call: &Call<'_>) -> Result<Value> {
    let result = call
        .int64(0)
        .checked_neg()
        .ok_or_else(bigint_out_of_range)?;
    Ok(datum::int64(result))
}

fn int8up(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int64(call.int64(0)))
}

/// An addition, a subtraction or a multiplication in `int8`. An `int2` or
/// `int4` operand is converted to `int8` first.
macro_rules! arithmetic {
    ($($name:ident($left:ident, $right:ident) $method:ident;)*) => {$(
        fn $name(call: &Call<'_>) -> Result<Value> {
            let arg1 = i64::from(call.$left(0));
            let arg2 = i64::from(call.$right(1));
            let result = arg1.$method(arg2).ok_or_else(bigint_out_of_range)?;
            Ok(datum::int64(result))
        }
    )*};
}

arithmetic! {
    int8pl(int64, int64) checked_add;
    int8mi(int64, int64) checked_sub;
    int8mul(int64, int64) checked_mul;
    int84pl(int64, int32) checked_add;
    int84mi(int64, int32) checked_sub;
    int84mul(int64, int32) checked_mul;
    int48pl(int32, int64) checked_add;
    int48mi(int32, int64) checked_sub;
    int48mul(int32, int64) checked_mul;
    int82pl(int64, int16) checked_add;
    int82mi(int64, int16) checked_sub;
    int82mul(int64, int16) checked_mul;
    int28pl(int16, int64) checked_add;
    int28mi(int16, int64) checked_sub;
    int28mul(int16, int64) checked_mul;
}

/// A division in `int8`, toward zero. The C functions whose first operand
/// is an `int2` or an `int4` have no test for the overflow, because that
/// operand is never the least `int8`. The test here is never true for them.
macro_rules! division {
    ($($name:ident($left:ident, $right:ident);)*) => {$(
        fn $name(call: &Call<'_>) -> Result<Value> {
            let arg1 = i64::from(call.$left(0));
            let arg2 = i64::from(call.$right(1));
            if arg2 == 0 {
                return Err(division_by_zero());
            }
            // The least value divided by -1 has no result in the type.
            // Rust's division tells that case, as the C function does by
            // hand.
            let result = arg1.checked_div(arg2).ok_or_else(bigint_out_of_range)?;
            Ok(datum::int64(result))
        }
    )*};
}

division! {
    int8div(int64, int64);
    int84div(int64, int32);
    int48div(int32, int64);
    int82div(int64, int16);
    int28div(int16, int64);
}

fn int8abs(call: &Call<'_>) -> Result<Value> {
    let result = call
        .int64(0)
        .checked_abs()
        .ok_or_else(bigint_out_of_range)?;
    Ok(datum::int64(result))
}

fn int8mod(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.int64(0);
    let arg2 = call.int64(1);
    if arg2 == 0 {
        return Err(division_by_zero());
    }
    // The remainder of a division by -1 is 0, also for the least value,
    // which `%` cannot divide.
    Ok(datum::int64(arg1.wrapping_rem(arg2)))
}

fn int8gcd(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int64(int8gcd_internal(
        call.int64(0),
        call.int64(1),
    )?))
}

fn int8lcm(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.int64(0);
    let arg2 = call.int64(1);
    // lcm(x, 0) = lcm(0, x) = 0. This case has no division by zero below,
    // and no overflow of the gcd when x is the least value.
    if arg1 == 0 || arg2 == 0 {
        return Ok(datum::int64(0));
    }
    // lcm(x, y) = abs(x / gcd(x, y) * y)
    let gcd = int8gcd_internal(arg1, arg2)?;
    let result = (arg1 / gcd)
        .checked_mul(arg2)
        .and_then(i64::checked_abs)
        .ok_or_else(bigint_out_of_range)?;
    Ok(datum::int64(result))
}

/// The transition function of `count(*)`.
fn int8inc(call: &Call<'_>) -> Result<Value> {
    let result = call
        .int64(0)
        .checked_add(1)
        .ok_or_else(bigint_out_of_range)?;
    Ok(datum::int64(result))
}

/// The inverse transition function of `count(*)`.
fn int8dec(call: &Call<'_>) -> Result<Value> {
    let result = call
        .int64(0)
        .checked_sub(1)
        .ok_or_else(bigint_out_of_range)?;
    Ok(datum::int64(result))
}

/// The transition function of `count(x)`. It is strict, so the caller
/// counts only the values that are not NULL.
fn int8inc_any(call: &Call<'_>) -> Result<Value> {
    int8inc(call)
}

/// The transition function of `regr_count(y, x)`.
fn int8inc_float8_float8(call: &Call<'_>) -> Result<Value> {
    int8inc(call)
}

/// The inverse transition function of `count(x)`.
fn int8dec_any(call: &Call<'_>) -> Result<Value> {
    int8dec(call)
}

fn int8larger(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int64(call.int64(0).max(call.int64(1))))
}

fn int8smaller(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int64(call.int64(0).min(call.int64(1))))
}

fn int8and(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int64(call.int64(0) & call.int64(1)))
}

fn int8or(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int64(call.int64(0) | call.int64(1)))
}

fn int8xor(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int64(call.int64(0) ^ call.int64(1)))
}

fn int8not(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int64(!call.int64(0)))
}

/// C's `arg1 << arg2` for an `int64` and an `int` count, as the processors
/// that PostgreSQL supports compute it: the shift count is `arg2` modulo 64.
// FIXME(pg-undefined-behavior): C does not define a shift by a negative
// count or by 64 or more, and PostgreSQL does not test for one. x86-64 and
// AArch64 both use the low 6 bits of the count, and `SELECT 1::int8 << 65`
// gives 2 on them. This is that result.
fn int8shl(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int64(
        call.int64(0).wrapping_shl(call.int32(1) as u32),
    ))
}

/// C's `arg1 >> arg2`: the sign bit fills the high bits, and the shift
/// count is `arg2` modulo 64, as for [int8shl].
fn int8shr(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int64(
        call.int64(0).wrapping_shr(call.int32(1) as u32),
    ))
}

/// The cast from `int4` to `int8`.
fn int48(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int64(i64::from(call.int32(0))))
}

/// The cast from `int8` to `int4`.
fn int84(call: &Call<'_>) -> Result<Value> {
    let result = i32::try_from(call.int64(0))
        .map_err(|_| ereport(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE, "integer out of range"))?;
    Ok(datum::int32(result))
}

/// The cast from `int2` to `int8`.
fn int28(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int64(i64::from(call.int16(0))))
}

/// The cast from `int8` to `int2`.
fn int82(call: &Call<'_>) -> Result<Value> {
    let result = i16::try_from(call.int64(0))
        .map_err(|_| ereport(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE, "smallint out of range"))?;
    Ok(datum::int16(result))
}

/// The cast from `int8` to `float8`, to the nearest `float8`.
fn i8tod(call: &Call<'_>) -> Result<Value> {
    Ok(datum::float8(call.int64(0) as f64))
}

/// The cast from `float8` to `int8`.
fn dtoi8(call: &Call<'_>) -> Result<Value> {
    // Round first, so that a value just out of range that rounds into the
    // range is accepted. `rint` returns NaN and the infinities unchanged.
    let num = call.float8(0).round_ties_even();
    // `FLOAT8_FITS_IN_INT64`. The least `int8` is a `float8`. The greatest
    // is not, so the test is against the negation of the least.
    const MIN: f64 = i64::MIN as f64;
    if num.is_nan() || !(MIN..-MIN).contains(&num) {
        return Err(bigint_out_of_range());
    }
    Ok(datum::int64(num as i64))
}

/// The cast from `int8` to `float4`, to the nearest `float4`.
fn i8tof(call: &Call<'_>) -> Result<Value> {
    Ok(datum::float4(call.int64(0) as f32))
}

/// The cast from `float4` to `int8`.
fn ftoi8(call: &Call<'_>) -> Result<Value> {
    let num = call.float4(0).round_ties_even();
    // `FLOAT4_FITS_IN_INT64`.
    const MIN: f32 = i64::MIN as f32;
    if num.is_nan() || !(MIN..-MIN).contains(&num) {
        return Err(bigint_out_of_range());
    }
    Ok(datum::int64(num as i64))
}

/// The cast from `int8` to `oid`.
fn i8tooid(call: &Call<'_>) -> Result<Value> {
    let result = u32::try_from(call.int64(0))
        .map_err(|_| ereport(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE, "OID out of range"))?;
    Ok(datum::oid(result))
}

/// The cast from `oid` to `int8`.
fn oidtoi8(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int64(i64::from(call.oid(0))))
}

fn generate_series_int8(call: &Call<'_>) -> Result<Rows> {
    generate_series_step_int8(call)
}

fn generate_series_step_int8(call: &Call<'_>) -> Result<Rows> {
    let start = call.int64(0);
    let finish = call.int64(1);
    let step = if call.nargs() == 3 { call.int64(2) } else { 1 };
    if step == 0 {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "step size cannot equal zero",
        ));
    }
    // None after the value whose successor is not an `int8`: that value is
    // the last one.
    let mut current = Some(start);
    Ok(Box::new(std::iter::from_fn(move || {
        let result = current?;
        let more = if step > 0 {
            result <= finish
        } else {
            result >= finish
        };
        if !more {
            current = None;
            return None;
        }
        current = result.checked_add(step);
        Some(Ok(vec![datum::int64(result)]))
    })))
}

/// `int8gcd_internal`: the largest positive integer that divides both
/// arguments. gcd(x, 0) = gcd(0, x) = abs(x), and gcd(0, 0) = 0.
fn int8gcd_internal(mut arg1: i64, mut arg2: i64) -> Result<i64> {
    // Put the greater absolute value in `arg1`. The comparison is of the
    // negative values, because the least value has no positive one.
    let a1 = if arg1 < 0 { arg1 } else { -arg1 };
    let a2 = if arg2 < 0 { arg2 } else { -arg2 };
    if a1 > a2 {
        std::mem::swap(&mut arg1, &mut arg2);
    }
    if arg1 == i64::MIN {
        // The result would be abs of the least value.
        if arg2 == 0 || arg2 == i64::MIN {
            return Err(bigint_out_of_range());
        }
        // `%` cannot divide the least value by -1.
        if arg2 == -1 {
            return Ok(1);
        }
    }
    // The Euclidean algorithm.
    while arg2 != 0 {
        let swap = arg2;
        arg2 = arg1 % arg2;
        arg1 = swap;
    }
    // `arg1` is not the least value here.
    Ok(arg1.abs())
}

fn bigint_out_of_range() -> LimboError {
    ereport(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE, "bigint out of range")
}

fn division_by_zero() -> LimboError {
    ereport(ERRCODE_DIVISION_BY_ZERO, "division by zero")
}

#[cfg(test)]
mod tests {
    use crate::functions::datum;
    use crate::functions::tests::{error_of, i, run, run_set, set_error_of};
    use turso_core::Value;

    fn text(value: &str) -> Value {
        Value::build_text(value.to_string())
    }

    fn f8(value: f64) -> Value {
        Value::from_f64(value)
    }

    fn f4(value: f32) -> Value {
        Value::from_f64(f64::from(value))
    }

    const TRUE: Value = Value::from_i64(1);
    const FALSE: Value = Value::from_i64(0);
    const MAX: i64 = i64::MAX;
    const MIN: i64 = i64::MIN;

    fn out_of_range(type_name: &str) -> (&'static str, String) {
        ("22003", format!("{type_name} out of range"))
    }

    fn division_by_zero() -> (&'static str, String) {
        ("22012", "division by zero".to_string())
    }

    #[test]
    fn input_and_output() {
        assert_eq!(run("int8in", &[text(" 123 ")]), i(123));
        assert_eq!(run("int8in", &[text("-9223372036854775808")]), i(MIN));
        assert_eq!(run("int8in", &[text("0x7fffffffffffffff")]), i(MAX));
        assert_eq!(run("int8in", &[text("1_000")]), i(1000));
        assert_eq!(run("int8out", &[i(-42)]), text("-42"));
        assert_eq!(
            error_of("int8in", &[text("9223372036854775808")]),
            (
                "22003",
                "value \"9223372036854775808\" is out of range for type bigint".to_string()
            )
        );
        assert_eq!(
            error_of("int8in", &[text("abc")]),
            (
                "22P02",
                "invalid input syntax for type bigint: \"abc\"".to_string()
            )
        );
    }

    #[test]
    fn binary_form_is_eight_bytes() {
        assert_eq!(
            run("int8send", &[i(1)]),
            datum::blob(vec![0, 0, 0, 0, 0, 0, 0, 1])
        );
        assert_eq!(
            run("int8send", &[i(-2)]),
            datum::blob(vec![0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe])
        );
        assert_eq!(
            run(
                "int8recv",
                &[datum::blob(vec![
                    0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe
                ])]
            ),
            i(-2)
        );
        assert_eq!(
            error_of("int8recv", &[datum::blob(vec![0; 7])]),
            ("08P01", "insufficient data left in message".to_string())
        );
    }

    #[test]
    fn arithmetic_refuses_a_result_out_of_range() {
        let bigint = out_of_range("bigint");
        assert_eq!(error_of("int8pl", &[i(MAX), i(1)]), bigint);
        assert_eq!(error_of("int8mi", &[i(MIN), i(1)]), bigint);
        assert_eq!(error_of("int8mul", &[i(1_i64 << 62), i(2)]), bigint);
        assert_eq!(error_of("int8um", &[i(MIN)]), bigint);
        assert_eq!(error_of("int8abs", &[i(MIN)]), bigint);
        assert_eq!(error_of("int84pl", &[i(MAX), i(1)]), bigint);
        assert_eq!(error_of("int82pl", &[i(MAX), i(1)]), bigint);
        assert_eq!(error_of("int48pl", &[i(1), i(MAX)]), bigint);
        assert_eq!(error_of("int28pl", &[i(1), i(MAX)]), bigint);
        assert_eq!(error_of("int84mi", &[i(-MAX), i(2)]), bigint);
        assert_eq!(error_of("int48mi", &[i(-2), i(MAX)]), bigint);
        assert_eq!(error_of("int84mul", &[i(1_i64 << 62), i(2)]), bigint);
        assert_eq!(error_of("int28mul", &[i(2), i(1_i64 << 62)]), bigint);
        assert_eq!(run("int84pl", &[i(5), i(3)]), i(8));
        assert_eq!(run("int82mi", &[i(5), i(3)]), i(2));
        assert_eq!(run("int48mul", &[i(5), i(3)]), i(15));
        assert_eq!(run("int28mi", &[i(5), i(3)]), i(2));
        assert_eq!(run("int82mul", &[i(5), i(3)]), i(15));
        assert_eq!(run("int48mi", &[i(2), i(5)]), i(-3));
        assert_eq!(run("int8up", &[i(-5)]), i(-5));
        assert_eq!(run("int8um", &[i(-5)]), i(5));
        assert_eq!(run("int8abs", &[i(-5)]), i(5));
    }

    #[test]
    fn division_is_toward_zero() {
        assert_eq!(run("int8div", &[i(7), i(2)]), i(3));
        assert_eq!(run("int8div", &[i(-7), i(2)]), i(-3));
        assert_eq!(run("int8mod", &[i(7), i(-2)]), i(1));
        assert_eq!(run("int8mod", &[i(-7), i(2)]), i(-1));
        assert_eq!(run("int8mod", &[i(MIN), i(-1)]), i(0));
        assert_eq!(run("int84div", &[i(7), i(2)]), i(3));
        assert_eq!(run("int48div", &[i(-7), i(2)]), i(-3));
        assert_eq!(run("int82div", &[i(7), i(-2)]), i(-3));
        assert_eq!(run("int28div", &[i(-7), i(2)]), i(-3));
        assert_eq!(run("int48div", &[i(i32::MIN), i(-1)]), i(2147483648_i64));
        assert_eq!(run("int28div", &[i(i16::MIN), i(-1)]), i(32768));
        for symbol in ["int8div", "int84div", "int82div"] {
            assert_eq!(error_of(symbol, &[i(MIN), i(-1)]), out_of_range("bigint"));
        }
        for symbol in [
            "int8div", "int84div", "int82div", "int48div", "int28div", "int8mod",
        ] {
            assert_eq!(error_of(symbol, &[i(1), i(0)]), division_by_zero());
        }
    }

    #[test]
    fn gcd_and_lcm() {
        assert_eq!(run("int8gcd", &[i(12), i(18)]), i(6));
        assert_eq!(run("int8gcd", &[i(-12), i(18)]), i(6));
        assert_eq!(run("int8gcd", &[i(0), i(0)]), i(0));
        assert_eq!(run("int8gcd", &[i(0), i(-5)]), i(5));
        assert_eq!(run("int8gcd", &[i(MIN), i(-1)]), i(1));
        assert_eq!(run("int8gcd", &[i(MIN), i(6)]), i(2));
        assert_eq!(run("int8gcd", &[i(6), i(MIN)]), i(2));
        let bigint = out_of_range("bigint");
        assert_eq!(error_of("int8gcd", &[i(MIN), i(0)]), bigint);
        assert_eq!(error_of("int8gcd", &[i(MIN), i(MIN)]), bigint);
        assert_eq!(run("int8lcm", &[i(4), i(6)]), i(12));
        assert_eq!(run("int8lcm", &[i(-4), i(6)]), i(12));
        assert_eq!(run("int8lcm", &[i(MIN), i(0)]), i(0));
        assert_eq!(run("int8lcm", &[i(0), i(5)]), i(0));
        assert_eq!(error_of("int8lcm", &[i(MIN), i(1)]), bigint);
        assert_eq!(error_of("int8lcm", &[i(MAX), i(2)]), bigint);
    }

    #[test]
    fn counters_of_count() {
        assert_eq!(run("int8inc", &[i(5)]), i(6));
        assert_eq!(run("int8dec", &[i(5)]), i(4));
        assert_eq!(run("int8inc_any", &[i(5), text("x")]), i(6));
        assert_eq!(run("int8dec_any", &[i(5), i(1)]), i(4));
        assert_eq!(
            run("int8inc_float8_float8", &[i(5), f8(1.0), f8(2.0)]),
            i(6)
        );
        assert_eq!(error_of("int8inc", &[i(MAX)]), out_of_range("bigint"));
        assert_eq!(error_of("int8dec", &[i(MIN)]), out_of_range("bigint"));
    }

    #[test]
    fn bits_and_shifts() {
        assert_eq!(run("int8larger", &[i(1), i(2)]), i(2));
        assert_eq!(run("int8smaller", &[i(1), i(2)]), i(1));
        assert_eq!(run("int8and", &[i(12), i(10)]), i(8));
        assert_eq!(run("int8or", &[i(12), i(10)]), i(14));
        assert_eq!(run("int8xor", &[i(12), i(10)]), i(6));
        assert_eq!(run("int8not", &[i(12)]), i(-13));
        // The shift count is used modulo 64.
        assert_eq!(run("int8shl", &[i(1), i(3)]), i(8));
        assert_eq!(run("int8shl", &[i(1), i(63)]), i(MIN));
        assert_eq!(run("int8shl", &[i(1), i(64)]), i(1));
        assert_eq!(run("int8shl", &[i(1), i(65)]), i(2));
        assert_eq!(run("int8shr", &[i(-8), i(1)]), i(-4));
        assert_eq!(run("int8shr", &[i(8), i(-63)]), i(4));
        assert_eq!(run("int8shl", &[i(1), i(-1)]), i(MIN));
        assert_eq!(run("int8shr", &[i(-1), i(70)]), i(-1));
    }

    #[test]
    fn casts_between_integers() {
        assert_eq!(run("int48", &[i(5)]), i(5));
        assert_eq!(run("int28", &[i(5)]), i(5));
        assert_eq!(run("int84", &[i(i32::MAX)]), i(i32::MAX));
        assert_eq!(run("int84", &[i(i32::MIN)]), i(i32::MIN));
        assert_eq!(run("int82", &[i(i16::MAX)]), i(i16::MAX));
        assert_eq!(run("int82", &[i(i16::MIN)]), i(i16::MIN));
        let integer = out_of_range("integer");
        assert_eq!(error_of("int84", &[i(2147483648_i64)]), integer);
        assert_eq!(error_of("int84", &[i(-2147483649_i64)]), integer);
        let smallint = out_of_range("smallint");
        assert_eq!(error_of("int82", &[i(32768)]), smallint);
        assert_eq!(error_of("int82", &[i(-32769)]), smallint);
        assert_eq!(run("i8tooid", &[i(4294967295_i64)]), i(4294967295_i64));
        assert_eq!(run("i8tooid", &[i(0)]), i(0));
        assert_eq!(run("oidtoi8", &[i(4294967295_i64)]), i(4294967295_i64));
        let oid = ("22003", "OID out of range".to_string());
        assert_eq!(error_of("i8tooid", &[i(4294967296_i64)]), oid);
        assert_eq!(error_of("i8tooid", &[i(-1)]), oid);
    }

    #[test]
    fn casts_to_floats_round_to_the_nearest() {
        assert_eq!(run("i8tod", &[i(MAX)]), f8(9.223372036854776e18));
        assert_eq!(
            run("i8tod", &[i(9007199254740993_i64)]),
            f8(9.007199254740992e15)
        );
        assert_eq!(
            run("i8tod", &[i(-9007199254740993_i64)]),
            f8(-9.007199254740992e15)
        );
        assert_eq!(run("i8tof", &[i(MAX)]), f4(9.223372e18));
        assert_eq!(run("i8tof", &[i(16777217)]), f4(1.6777216e7));
        assert_eq!(run("i8tof", &[i(16777219)]), f4(1.677722e7));
    }

    #[test]
    fn casts_from_floats_round_half_to_even() {
        for (float, integer) in [
            (1.5, 2),
            (2.5, 2),
            (-1.5, -2),
            (-2.5, -2),
            (0.5, 0),
            (-0.5, 0),
            (-0.0, 0),
            (9223372036854774784.0, 9223372036854774784_i64),
            (-9223372036854775808.0, MIN),
        ] {
            assert_eq!(run("dtoi8", &[f8(float)]), i(integer), "{float}");
        }
        for float in [
            9223372036854775807.0,
            -9223372036854777856.0,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ] {
            assert_eq!(error_of("dtoi8", &[f8(float)]), out_of_range("bigint"));
        }
        for (float, integer) in [
            (1.5, 2),
            (2.5, 2),
            (-3.5, -4),
            (9223371487098961920.0, 9223371487098961920_i64),
            (-9223372036854775808.0, MIN),
        ] {
            assert_eq!(run("ftoi8", &[f4(float)]), i(integer), "{float}");
        }
        for float in [
            9223372036854775807.0,
            -9223373136366403584.0,
            f32::NAN,
            f32::INFINITY,
        ] {
            assert_eq!(error_of("ftoi8", &[f4(float)]), out_of_range("bigint"));
        }
    }

    #[test]
    fn generate_series_stops_at_the_last_value_of_the_type() {
        let series = |args: &[Value]| -> Vec<Value> {
            run_set("generate_series_step_int8", args)
                .into_iter()
                .map(|mut row| row.remove(0))
                .collect()
        };
        assert_eq!(series(&[i(1), i(3)]), [i(1), i(2), i(3)]);
        assert_eq!(series(&[i(5), i(1), i(-2)]), [i(5), i(3), i(1)]);
        assert_eq!(series(&[i(3), i(1)]), [] as [Value; 0]);
        assert_eq!(series(&[i(MAX - 1), i(MAX)]), [i(MAX - 1), i(MAX)]);
        assert_eq!(series(&[i(MIN + 1), i(MIN), i(-5)]), [i(MIN + 1)]);
        assert_eq!(
            run_set("generate_series_int8", &[i(1), i(2)]),
            [[i(1)], [i(2)]]
        );
        assert_eq!(
            set_error_of("generate_series_step_int8", &[i(1), i(3), i(0)]),
            ("22023", "step size cannot equal zero".to_string())
        );
    }

    #[test]
    fn in_range_decides_a_sum_out_of_range() {
        let call = |val: i64, base: i64, offset: i64, sub: bool, less: bool| {
            run(
                "in_range_int8_int8",
                &[i(val), i(base), i(offset), i(sub), i(less)],
            ) == TRUE
        };
        assert!(call(5, 3, 2, false, true));
        assert!(!call(6, 3, 2, false, true));
        assert!(call(1, 3, 2, true, false));
        assert!(call(5, MAX, 1, false, true));
        assert!(!call(5, MAX, 1, false, false));
        assert!(call(5, MIN, 1, true, false));
        assert!(!call(5, MIN, 1, true, true));
        assert_eq!(
            error_of("in_range_int8_int8", &[i(1), i(1), i(-1), i(0), i(0)]),
            (
                "22013",
                "invalid preceding or following size in window function".to_string()
            )
        );
    }

    #[test]
    fn comparisons_of_two_widths() {
        let large = 3000000000_i64;
        for (symbol, left, right, result) in [
            ("int84lt", 1, 2, TRUE),
            ("int84gt", 1, 2, FALSE),
            ("int84le", 2, 2, TRUE),
            ("int84ge", 2, 3, FALSE),
            ("int84eq", 2, 2, TRUE),
            ("int84ne", 2, 2, FALSE),
            ("int48lt", 1, 2, TRUE),
            ("int84gt", large, 1, TRUE),
            ("int48gt", 1, large, FALSE),
            ("int28lt", 1, 100000, TRUE),
            ("int82gt", 100000, 1, TRUE),
            ("int82eq", 5, 5, TRUE),
            ("int28ne", 5, 5, FALSE),
            ("int28le", 5, 4, FALSE),
            ("int82ge", 5, 6, FALSE),
            ("int8lt", 3, 4, TRUE),
            ("int8gt", 3, 4, FALSE),
            ("int8le", 3, 3, TRUE),
            ("int8ge", 3, 4, FALSE),
            ("int8eq", 3, 3, TRUE),
            ("int8ne", 3, 3, FALSE),
            ("int48eq", 3, 3, TRUE),
            ("int48ne", 3, 3, FALSE),
            ("int48le", 3, 3, TRUE),
            ("int48ge", 3, 4, FALSE),
            ("int28eq", 3, 3, TRUE),
            ("int28gt", 3, 4, FALSE),
            ("int28ge", 3, 3, TRUE),
            ("int82ne", 3, 4, TRUE),
            ("int82lt", 3, 4, TRUE),
            ("int82le", 5, 4, FALSE),
        ] {
            assert_eq!(run(symbol, &[i(left), i(right)]), result, "{symbol}");
        }
    }
}
