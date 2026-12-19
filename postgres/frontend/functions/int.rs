//! Ports of `src/backend/utils/adt/int.c`: the functions of `int2` and
//! `int4`.
//!
//! Not here:
//! - `int2vectorin`, `int2vectorout`, `int2vectorrecv`, `int2vectorsend`:
//!   `int2vector` is an array, so its functions are with the ports of the
//!   arrays, in [crate::functions::arrayfuncs].
//! - `generate_series_int4_support`, which only PostgreSQL's planner calls.

use turso_core::{LimboError, Result, Value};

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{
    ereport, ERRCODE_DIVISION_BY_ZERO, ERRCODE_INVALID_PARAMETER_VALUE,
    ERRCODE_INVALID_PRECEDING_OR_FOLLOWING_SIZE, ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
};
use crate::functions::numutils::{pg_lltoa, pg_strtoint16, pg_strtoint32};
use crate::functions::pqformat::pq_copymsgbytes;
use crate::functions::{ports, set_ports, Port, Rows, SetPort};

pub(super) const PORTS: &[Port] = ports![
    int2in,
    int2out,
    int2recv,
    int2send,
    int4in,
    int4out,
    int4recv,
    int4send,
    i2toi4,
    i4toi2,
    int4_bool,
    bool_int4,
    int4eq,
    int4ne,
    int4lt,
    int4le,
    int4gt,
    int4ge,
    int2eq,
    int2ne,
    int2lt,
    int2le,
    int2gt,
    int2ge,
    int24eq,
    int24ne,
    int24lt,
    int24le,
    int24gt,
    int24ge,
    int42eq,
    int42ne,
    int42lt,
    int42le,
    int42gt,
    int42ge,
    in_range_int4_int4,
    in_range_int4_int2,
    in_range_int4_int8,
    in_range_int2_int4,
    in_range_int2_int2,
    in_range_int2_int8,
    int4um,
    int4up,
    int4pl,
    int4mi,
    int4mul,
    int4div,
    int4inc,
    int2um,
    int2up,
    int2pl,
    int2mi,
    int2mul,
    int2div,
    int24pl,
    int24mi,
    int24mul,
    int24div,
    int42pl,
    int42mi,
    int42mul,
    int42div,
    int4mod,
    int2mod,
    int4abs,
    int2abs,
    int4gcd,
    int4lcm,
    int2larger,
    int2smaller,
    int4larger,
    int4smaller,
    int4and,
    int4or,
    int4xor,
    int4shl,
    int4shr,
    int4not,
    int2and,
    int2or,
    int2xor,
    int2not,
    int2shl,
    int2shr,
];

pub(super) const SET_PORTS: &[SetPort] =
    set_ports![generate_series_int4, generate_series_step_int4];

fn int2in(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int16(pg_strtoint16(call.cstring(0))?))
}

fn int2out(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(pg_lltoa(i64::from(call.int16(0)))))
}

fn int2recv(call: &Call<'_>) -> Result<Value> {
    let bytes = pq_copymsgbytes::<2>(call.bytea(0))?;
    Ok(datum::int16(i16::from_be_bytes(bytes)))
}

fn int2send(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(call.int16(0).to_be_bytes().to_vec()))
}

fn int4in(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(pg_strtoint32(call.cstring(0))?))
}

fn int4out(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(pg_lltoa(i64::from(call.int32(0)))))
}

fn int4recv(call: &Call<'_>) -> Result<Value> {
    let bytes = pq_copymsgbytes::<4>(call.bytea(0))?;
    Ok(datum::int32(i32::from_be_bytes(bytes)))
}

fn int4send(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(call.int32(0).to_be_bytes().to_vec()))
}

fn i2toi4(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(i32::from(call.int16(0))))
}

fn i4toi2(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.int32(0);
    let result = i16::try_from(arg1).map_err(|_| smallint_out_of_range())?;
    Ok(datum::int16(result))
}

/// The cast from `int4` to `bool`.
fn int4_bool(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.int32(0) != 0))
}

/// The cast from `bool` to `int4`.
fn bool_int4(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(i32::from(call.bool(0))))
}

/// A comparison of two integers. C converts both operands to the wider
/// type first. `i64` holds each value of both types.
macro_rules! comparison {
    ($($name:ident($left:ident, $right:ident) $operator:tt;)*) => {$(
        fn $name(call: &Call<'_>) -> Result<Value> {
            let arg1 = i64::from(call.$left(0));
            let arg2 = i64::from(call.$right(1));
            Ok(datum::bool(arg1 $operator arg2))
        }
    )*};
}

comparison! {
    int4eq(int32, int32) ==;
    int4ne(int32, int32) !=;
    int4lt(int32, int32) <;
    int4le(int32, int32) <=;
    int4gt(int32, int32) >;
    int4ge(int32, int32) >=;
    int2eq(int16, int16) ==;
    int2ne(int16, int16) !=;
    int2lt(int16, int16) <;
    int2le(int16, int16) <=;
    int2gt(int16, int16) >;
    int2ge(int16, int16) >=;
    int24eq(int16, int32) ==;
    int24ne(int16, int32) !=;
    int24lt(int16, int32) <;
    int24le(int16, int32) <=;
    int24gt(int16, int32) >;
    int24ge(int16, int32) >=;
    int42eq(int32, int16) ==;
    int42ne(int32, int16) !=;
    int42lt(int32, int16) <;
    int42le(int32, int16) <=;
    int42gt(int32, int16) >;
    int42ge(int32, int16) >=;
}

fn in_range_int4_int4(call: &Call<'_>) -> Result<Value> {
    in_range(
        i64::from(call.int32(0)),
        i64::from(call.int32(1)),
        i64::from(call.int32(2)),
        call.bool(3),
        call.bool(4),
        i64::from(i32::MIN)..=i64::from(i32::MAX),
    )
}

fn in_range_int4_int2(call: &Call<'_>) -> Result<Value> {
    in_range(
        i64::from(call.int32(0)),
        i64::from(call.int32(1)),
        i64::from(call.int16(2)),
        call.bool(3),
        call.bool(4),
        i64::from(i32::MIN)..=i64::from(i32::MAX),
    )
}

fn in_range_int4_int8(call: &Call<'_>) -> Result<Value> {
    in_range(
        i64::from(call.int32(0)),
        i64::from(call.int32(1)),
        call.int64(2),
        call.bool(3),
        call.bool(4),
        i64::MIN..=i64::MAX,
    )
}

fn in_range_int2_int4(call: &Call<'_>) -> Result<Value> {
    in_range(
        i64::from(call.int16(0)),
        i64::from(call.int16(1)),
        i64::from(call.int32(2)),
        call.bool(3),
        call.bool(4),
        i64::from(i32::MIN)..=i64::from(i32::MAX),
    )
}

fn in_range_int2_int2(call: &Call<'_>) -> Result<Value> {
    in_range(
        i64::from(call.int16(0)),
        i64::from(call.int16(1)),
        i64::from(call.int16(2)),
        call.bool(3),
        call.bool(4),
        i64::from(i32::MIN)..=i64::from(i32::MAX),
    )
}

fn in_range_int2_int8(call: &Call<'_>) -> Result<Value> {
    in_range(
        i64::from(call.int16(0)),
        i64::from(call.int16(1)),
        call.int64(2),
        call.bool(3),
        call.bool(4),
        i64::MIN..=i64::MAX,
    )
}

fn int4um(call: &Call<'_>) -> Result<Value> {
    let result = call
        .int32(0)
        .checked_neg()
        .ok_or_else(integer_out_of_range)?;
    Ok(datum::int32(result))
}

fn int4up(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(call.int32(0)))
}

/// An addition, a subtraction or a multiplication in `int4`. An `int2`
/// operand is converted to `int4` first.
macro_rules! int4_arithmetic {
    ($($name:ident($left:ident, $right:ident) $method:ident;)*) => {$(
        fn $name(call: &Call<'_>) -> Result<Value> {
            let arg1 = i32::from(call.$left(0));
            let arg2 = i32::from(call.$right(1));
            let result = arg1.$method(arg2).ok_or_else(integer_out_of_range)?;
            Ok(datum::int32(result))
        }
    )*};
}

int4_arithmetic! {
    int4pl(int32, int32) checked_add;
    int4mi(int32, int32) checked_sub;
    int4mul(int32, int32) checked_mul;
    int24pl(int16, int32) checked_add;
    int24mi(int16, int32) checked_sub;
    int24mul(int16, int32) checked_mul;
    int42pl(int32, int16) checked_add;
    int42mi(int32, int16) checked_sub;
    int42mul(int32, int16) checked_mul;
}

fn int4div(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(divide_int4(call.int32(0), call.int32(1))?))
}

fn int4inc(call: &Call<'_>) -> Result<Value> {
    let result = call
        .int32(0)
        .checked_add(1)
        .ok_or_else(integer_out_of_range)?;
    Ok(datum::int32(result))
}

fn int2um(call: &Call<'_>) -> Result<Value> {
    let result = call
        .int16(0)
        .checked_neg()
        .ok_or_else(smallint_out_of_range)?;
    Ok(datum::int16(result))
}

fn int2up(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int16(call.int16(0)))
}

fn int2pl(call: &Call<'_>) -> Result<Value> {
    let result = call.int16(0).checked_add(call.int16(1));
    Ok(datum::int16(result.ok_or_else(smallint_out_of_range)?))
}

fn int2mi(call: &Call<'_>) -> Result<Value> {
    let result = call.int16(0).checked_sub(call.int16(1));
    Ok(datum::int16(result.ok_or_else(smallint_out_of_range)?))
}

fn int2mul(call: &Call<'_>) -> Result<Value> {
    let result = call.int16(0).checked_mul(call.int16(1));
    Ok(datum::int16(result.ok_or_else(smallint_out_of_range)?))
}

fn int2div(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.int16(0);
    let arg2 = call.int16(1);
    if arg2 == 0 {
        return Err(division_by_zero());
    }
    // The least value divided by -1 has no result in the type. Rust's
    // division tells that case, as the C function does by hand.
    let result = arg1.checked_div(arg2).ok_or_else(smallint_out_of_range)?;
    Ok(datum::int16(result))
}

fn int24div(call: &Call<'_>) -> Result<Value> {
    let arg1 = i32::from(call.int16(0));
    let arg2 = call.int32(1);
    if arg2 == 0 {
        return Err(division_by_zero());
    }
    // No overflow is possible: `arg1` is not the least `int4`.
    Ok(datum::int32(arg1 / arg2))
}

fn int42div(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(divide_int4(
        call.int32(0),
        i32::from(call.int16(1)),
    )?))
}

fn int4mod(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.int32(0);
    let arg2 = call.int32(1);
    if arg2 == 0 {
        return Err(division_by_zero());
    }
    // The remainder of a division by -1 is 0, also for the least value,
    // which `%` cannot divide.
    Ok(datum::int32(arg1.wrapping_rem(arg2)))
}

fn int2mod(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.int16(0);
    let arg2 = call.int16(1);
    if arg2 == 0 {
        return Err(division_by_zero());
    }
    Ok(datum::int16(arg1.wrapping_rem(arg2)))
}

fn int4abs(call: &Call<'_>) -> Result<Value> {
    let result = call
        .int32(0)
        .checked_abs()
        .ok_or_else(integer_out_of_range)?;
    Ok(datum::int32(result))
}

fn int2abs(call: &Call<'_>) -> Result<Value> {
    let result = call
        .int16(0)
        .checked_abs()
        .ok_or_else(smallint_out_of_range)?;
    Ok(datum::int16(result))
}

fn int4gcd(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(int4gcd_internal(
        call.int32(0),
        call.int32(1),
    )?))
}

fn int4lcm(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.int32(0);
    let arg2 = call.int32(1);
    // lcm(x, 0) = lcm(0, x) = 0. This case has no division by zero below,
    // and no overflow of the gcd when x is the least value.
    if arg1 == 0 || arg2 == 0 {
        return Ok(datum::int32(0));
    }
    // lcm(x, y) = abs(x / gcd(x, y) * y)
    let gcd = int4gcd_internal(arg1, arg2)?;
    let result = (arg1 / gcd)
        .checked_mul(arg2)
        .and_then(i32::checked_abs)
        .ok_or_else(integer_out_of_range)?;
    Ok(datum::int32(result))
}

fn int2larger(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int16(call.int16(0).max(call.int16(1))))
}

fn int2smaller(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int16(call.int16(0).min(call.int16(1))))
}

fn int4larger(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(call.int32(0).max(call.int32(1))))
}

fn int4smaller(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(call.int32(0).min(call.int32(1))))
}

fn int4and(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(call.int32(0) & call.int32(1)))
}

fn int4or(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(call.int32(0) | call.int32(1)))
}

fn int4xor(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(call.int32(0) ^ call.int32(1)))
}

fn int4shl(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(shift_left(call.int32(0), call.int32(1))))
}

fn int4shr(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(shift_right(call.int32(0), call.int32(1))))
}

fn int4not(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(!call.int32(0)))
}

fn int2and(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int16(call.int16(0) & call.int16(1)))
}

fn int2or(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int16(call.int16(0) | call.int16(1)))
}

fn int2xor(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int16(call.int16(0) ^ call.int16(1)))
}

fn int2not(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int16(!call.int16(0)))
}

// C computes in `int` and then keeps the low 16 bits of the result.
fn int2shl(call: &Call<'_>) -> Result<Value> {
    let result = shift_left(i32::from(call.int16(0)), call.int32(1));
    Ok(datum::int16(result as i16))
}

fn int2shr(call: &Call<'_>) -> Result<Value> {
    let result = shift_right(i32::from(call.int16(0)), call.int32(1));
    Ok(datum::int16(result as i16))
}

fn generate_series_int4(call: &Call<'_>) -> Result<Rows> {
    generate_series_step_int4(call)
}

fn generate_series_step_int4(call: &Call<'_>) -> Result<Rows> {
    let start = call.int32(0);
    let finish = call.int32(1);
    let step = if call.nargs() == 3 { call.int32(2) } else { 1 };
    if step == 0 {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "step size cannot equal zero",
        ));
    }
    // None after the value whose successor is not an `int4`: that value is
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
        Some(Ok(vec![datum::int32(result)]))
    })))
}

/// The body of the `in_range` functions: whether `val` is at or before
/// (`less`) or at or after `base` plus `offset` (`base` minus `offset` when
/// `sub`). The C functions compute in the type whose values are `range`, and
/// decide a sum outside it without the sum.
fn in_range(
    val: i64,
    base: i64,
    offset: i64,
    sub: bool,
    less: bool,
    range: std::ops::RangeInclusive<i64>,
) -> Result<Value> {
    if offset < 0 {
        return Err(ereport(
            ERRCODE_INVALID_PRECEDING_OR_FOLLOWING_SIZE,
            "invalid preceding or following size in window function",
        ));
    }
    // The offset is not negative, so its negation does not overflow.
    let offset = if sub { -offset } else { offset };
    let sum = base.checked_add(offset).filter(|sum| range.contains(sum));
    let Some(sum) = sum else {
        // With `sub` false the true sum is more than `val`, so the answer is
        // `less`. With `sub` true the true sum is less than `val`, so the
        // answer is `!less`.
        return Ok(datum::bool(if sub { !less } else { less }));
    };
    Ok(datum::bool(if less { val <= sum } else { val >= sum }))
}

/// `int4div`: `arg1 / arg2`, toward zero.
fn divide_int4(arg1: i32, arg2: i32) -> Result<i32> {
    if arg2 == 0 {
        return Err(division_by_zero());
    }
    // The least value divided by -1 has no result in the type. Rust's
    // division tells that case, as the C function does by hand.
    arg1.checked_div(arg2).ok_or_else(integer_out_of_range)
}

/// `int4gcd_internal`: the largest positive integer that divides both
/// arguments. gcd(x, 0) = gcd(0, x) = abs(x), and gcd(0, 0) = 0.
fn int4gcd_internal(mut arg1: i32, mut arg2: i32) -> Result<i32> {
    // Put the greater absolute value in `arg1`. The comparison is of the
    // negative values, because the least value has no positive one.
    let a1 = if arg1 < 0 { arg1 } else { -arg1 };
    let a2 = if arg2 < 0 { arg2 } else { -arg2 };
    if a1 > a2 {
        std::mem::swap(&mut arg1, &mut arg2);
    }
    if arg1 == i32::MIN {
        // The result would be abs of the least value.
        if arg2 == 0 || arg2 == i32::MIN {
            return Err(integer_out_of_range());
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

/// C's `arg1 << arg2` for two `int` operands, as the processors that
/// PostgreSQL supports compute it: the shift count is `arg2` modulo 32.
// FIXME(pg-undefined-behavior): C does not define a shift by a negative
// count or by 32 or more, and PostgreSQL does not test for one. x86-64 and
// AArch64 both use the low 5 bits of the count, and `SELECT 1 << 33` gives 2
// on them. This is that result.
fn shift_left(arg1: i32, arg2: i32) -> i32 {
    arg1.wrapping_shl(arg2 as u32)
}

/// C's `arg1 >> arg2` for two `int` operands: the sign bit fills the high
/// bits, and the shift count is `arg2` modulo 32, as for [shift_left].
fn shift_right(arg1: i32, arg2: i32) -> i32 {
    arg1.wrapping_shr(arg2 as u32)
}

fn integer_out_of_range() -> LimboError {
    ereport(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE, "integer out of range")
}

fn smallint_out_of_range() -> LimboError {
    ereport(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE, "smallint out of range")
}

fn division_by_zero() -> LimboError {
    ereport(ERRCODE_DIVISION_BY_ZERO, "division by zero")
}

#[cfg(test)]
mod tests {
    use crate::functions::datum;
    use crate::functions::tests::{error_of, i, int16, int32, run, run_set, set_error_of};
    use turso_core::Value;

    // `select int4send(1), int4send(-2), int4send(2147483647),
    // int4send(-2147483648)` and the same for `int2send`. The receive
    // functions read the same bytes: `COPY ... (FORMAT binary)` shows that.
    #[test]
    fn binary_form_is_two_and_four_bytes() {
        for (value, bytes) in [
            (1, [0, 0, 0, 1]),
            (-2, [0xff, 0xff, 0xff, 0xfe]),
            (i32::MAX, [0x7f, 0xff, 0xff, 0xff]),
            (i32::MIN, [0x80, 0, 0, 0]),
        ] {
            let bytes = datum::blob(bytes.to_vec());
            assert_eq!(run("int4send", &[i(value)]), bytes);
            assert_eq!(run("int4recv", &[bytes]), i(value));
        }
        for (value, bytes) in [
            (1, [0, 1]),
            (-2, [0xff, 0xfe]),
            (i16::MAX, [0x7f, 0xff]),
            (i16::MIN, [0x80, 0]),
        ] {
            let bytes = datum::blob(bytes.to_vec());
            assert_eq!(run("int2send", &[i(value)]), bytes);
            assert_eq!(run("int2recv", &[bytes]), i(value));
        }
        let short = ("08P01", "insufficient data left in message".to_string());
        assert_eq!(error_of("int4recv", &[datum::blob(vec![0; 3])]), short);
        assert_eq!(error_of("int2recv", &[datum::blob(vec![0; 1])]), short);
        assert_eq!(error_of("int2recv", &[datum::blob(vec![])]), short);
    }

    #[test]
    fn arithmetic_refuses_a_result_out_of_range() {
        let out_of_range = ("22003", "integer out of range".to_string());
        assert_eq!(int32(run("int4pl", &[i(2), i(3)])), 5);
        assert_eq!(error_of("int4pl", &[i(i32::MAX), i(1)]), out_of_range);
        assert_eq!(error_of("int4mi", &[i(i32::MIN), i(1)]), out_of_range);
        assert_eq!(error_of("int4mul", &[i(65536), i(32768)]), out_of_range);
        assert_eq!(error_of("int4um", &[i(i32::MIN)]), out_of_range);
        assert_eq!(error_of("int4abs", &[i(i32::MIN)]), out_of_range);
        assert_eq!(
            error_of("int2pl", &[i(i16::MAX), i(1)]),
            ("22003", "smallint out of range".to_string())
        );
        // An `int2` operand and an `int4` operand give an `int4`.
        assert_eq!(
            int32(run("int24pl", &[i(i16::MAX), i(1)])),
            i32::from(i16::MAX) + 1
        );
    }

    #[test]
    fn division_is_toward_zero() {
        assert_eq!(int32(run("int4div", &[i(7), i(2)])), 3);
        assert_eq!(int32(run("int4div", &[i(-7), i(2)])), -3);
        assert_eq!(int32(run("int4mod", &[i(-7), i(2)])), -1);
        assert_eq!(int32(run("int4mod", &[i(7), i(-2)])), 1);
        assert_eq!(int32(run("int4mod", &[i(i32::MIN), i(-1)])), 0);
        assert_eq!(
            error_of("int4div", &[i(1), i(0)]),
            ("22012", "division by zero".to_string())
        );
        assert_eq!(error_of("int4mod", &[i(1), i(0)]).0, "22012");
        assert_eq!(error_of("int4div", &[i(i32::MIN), i(-1)]).0, "22003");
        assert_eq!(
            error_of("int2div", &[i(i16::MIN), i(-1)]),
            ("22003", "smallint out of range".to_string())
        );
        assert_eq!(int32(run("int24div", &[i(i16::MIN), i(-1)])), 32768);
    }

    #[test]
    fn gcd_and_lcm() {
        assert_eq!(int32(run("int4gcd", &[i(12), i(18)])), 6);
        assert_eq!(int32(run("int4gcd", &[i(-12), i(18)])), 6);
        assert_eq!(int32(run("int4gcd", &[i(0), i(0)])), 0);
        assert_eq!(int32(run("int4gcd", &[i(0), i(-5)])), 5);
        assert_eq!(int32(run("int4gcd", &[i(i32::MIN), i(-1)])), 1);
        assert_eq!(int32(run("int4gcd", &[i(i32::MIN), i(6)])), 2);
        assert_eq!(error_of("int4gcd", &[i(i32::MIN), i(0)]).0, "22003");
        assert_eq!(error_of("int4gcd", &[i(i32::MIN), i(i32::MIN)]).0, "22003");
        assert_eq!(int32(run("int4lcm", &[i(4), i(6)])), 12);
        assert_eq!(int32(run("int4lcm", &[i(-4), i(6)])), 12);
        assert_eq!(int32(run("int4lcm", &[i(i32::MIN), i(0)])), 0);
        assert_eq!(error_of("int4lcm", &[i(i32::MIN), i(1)]).0, "22003");
        assert_eq!(error_of("int4lcm", &[i(i32::MAX), i(2)]).0, "22003");
    }

    #[test]
    fn shifts_use_the_count_modulo_32() {
        assert_eq!(int32(run("int4shl", &[i(1), i(33)])), 2);
        assert_eq!(int32(run("int4shl", &[i(1), i(31)])), i32::MIN);
        assert_eq!(int32(run("int4shr", &[i(-8), i(1)])), -4);
        assert_eq!(int32(run("int4shr", &[i(8), i(-31)])), 4);
        // The result of the `int` shift is cut to 16 bits.
        assert_eq!(int16(run("int2shl", &[i(1), i(15)])), i16::MIN);
        assert_eq!(int16(run("int2shl", &[i(1), i(16)])), 0);
        assert_eq!(int16(run("int2shr", &[i(-8), i(1)])), -4);
    }

    #[test]
    fn comparisons_of_two_widths() {
        assert_eq!(run("int24lt", &[i(1), i(70000)]), Value::from_i64(1));
        assert_eq!(run("int42ge", &[i(70000), i(1)]), Value::from_i64(1));
        assert_eq!(run("int4eq", &[i(1), i(2)]), Value::from_i64(0));
    }

    #[test]
    fn conversions() {
        assert_eq!(int32(run("i2toi4", &[i(-3)])), -3);
        assert_eq!(int16(run("i4toi2", &[i(-32768)])), i16::MIN);
        assert_eq!(
            error_of("i4toi2", &[i(32768)]),
            ("22003", "smallint out of range".to_string())
        );
        assert_eq!(run("int4_bool", &[i(-5)]), Value::from_i64(1));
        assert_eq!(int32(run("bool_int4", &[i(1)])), 1);
        assert_eq!(int32(run("int4in", &[Value::build_text(" 42 ")])), 42);
        assert_eq!(run("int4out", &[i(-42)]), Value::build_text("-42"));
        assert_eq!(
            error_of("int2in", &[Value::build_text("40000")]),
            (
                "22003",
                "value \"40000\" is out of range for type smallint".to_string()
            )
        );
    }

    #[test]
    fn generate_series_stops_at_the_last_value_of_the_type() {
        let series = |args: &[Value]| -> Vec<i32> {
            run_set("generate_series_step_int4", args)
                .into_iter()
                .map(|mut row| int32(row.remove(0)))
                .collect()
        };
        assert_eq!(series(&[i(1), i(3)]), [1, 2, 3]);
        assert_eq!(series(&[i(5), i(1), i(-2)]), [5, 3, 1]);
        assert_eq!(series(&[i(3), i(1)]), [0i32; 0]);
        assert_eq!(
            series(&[i(i32::MAX - 1), i(i32::MAX)]),
            [i32::MAX - 1, i32::MAX]
        );
        assert_eq!(
            series(&[i(i32::MIN + 1), i(i32::MIN), i(-5)]),
            [i32::MIN + 1]
        );
        assert_eq!(
            set_error_of("generate_series_step_int4", &[i(1), i(3), i(0)]),
            ("22023", "step size cannot equal zero".to_string())
        );
    }

    #[test]
    fn in_range_decides_a_sum_out_of_range() {
        let call = |val: i32, base: i32, offset: i32, sub: bool, less: bool| {
            run(
                "in_range_int4_int4",
                &[
                    i(val),
                    i(base),
                    i(offset),
                    i(i32::from(sub)),
                    i(i32::from(less)),
                ],
            ) == Value::from_i64(1)
        };
        assert!(call(5, 3, 2, false, true));
        assert!(!call(6, 3, 2, false, true));
        assert!(call(1, 3, 2, true, false));
        // The sum is more than every `int4`.
        assert!(call(5, i32::MAX, 1, false, true));
        assert!(!call(5, i32::MAX, 1, false, false));
        // The sum is less than every `int4`.
        assert!(call(5, i32::MIN, 1, true, false));
        assert_eq!(
            error_of("in_range_int4_int4", &[i(1), i(1), i(-1), i(0), i(0)]),
            (
                "22013",
                "invalid preceding or following size in window function".to_string()
            )
        );
        // An `int8` offset keeps the sum in range.
        assert_eq!(
            run("in_range_int4_int8", &[i(5), i(i32::MAX), i(1), i(0), i(1)]),
            Value::from_i64(1)
        );
    }
}
