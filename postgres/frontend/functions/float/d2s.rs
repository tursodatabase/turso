//! Port of `src/common/d2s.c`: the shortest decimal text that reads back as
//! the same `float8` (the Ryu algorithm, with PostgreSQL's changes).
//!
//! PostgreSQL compiles Ryu with `STRICTLY_SHORTEST` 0: the text is never the
//! exact midpoint of two floats. So `acceptBounds` of the C code is always
//! false and `vmIsTrailingZeros` is never true. This port leaves both out.

use super::d2s_full_table::{DOUBLE_POW5_INV_SPLIT, DOUBLE_POW5_SPLIT};
use super::ryu_common::{copy_special_str, log10_pow2, log10_pow5, pow5bits, to_chars};

const DOUBLE_MANTISSA_BITS: u32 = 52;
const DOUBLE_EXPONENT_BITS: u32 = 11;
const DOUBLE_BIAS: i32 = 1023;

const DOUBLE_POW5_INV_BITCOUNT: i32 = 122;
const DOUBLE_POW5_BITCOUNT: i32 = 121;

/// A decimal number: `mantissa` * 10^`exponent`.
struct FloatingDecimal64 {
    mantissa: u64,
    exponent: i32,
}

/// `double_to_shortest_decimal_bufn`: appends the text of `f` to `result`.
pub(super) fn double_to_shortest_decimal(f: f64, result: &mut String) {
    let bits = f.to_bits();
    let ieee_sign = (bits >> (DOUBLE_MANTISSA_BITS + DOUBLE_EXPONENT_BITS)) & 1 != 0;
    let ieee_mantissa = bits & ((1 << DOUBLE_MANTISSA_BITS) - 1);
    let ieee_exponent = ((bits >> DOUBLE_MANTISSA_BITS) & ((1 << DOUBLE_EXPONENT_BITS) - 1)) as u32;

    if ieee_exponent == (1 << DOUBLE_EXPONENT_BITS) - 1
        || (ieee_exponent == 0 && ieee_mantissa == 0)
    {
        copy_special_str(result, ieee_sign, ieee_exponent != 0, ieee_mantissa != 0);
        return;
    }

    let v = d2d_small_int(ieee_mantissa, ieee_exponent)
        .unwrap_or_else(|| d2d(ieee_mantissa, ieee_exponent));
    to_chars(result, v.mantissa, v.exponent, ieee_sign, 15);
}

/// `d2d_small_int`: the decimal number of an integer below 2^53. Its
/// mantissa can end in zeros.
fn d2d_small_int(ieee_mantissa: u64, ieee_exponent: u32) -> Option<FloatingDecimal64> {
    let e2 = ieee_exponent as i32 - DOUBLE_BIAS - DOUBLE_MANTISSA_BITS as i32;
    if !(-(DOUBLE_MANTISSA_BITS as i32)..=0).contains(&e2) {
        return None;
    }
    // The value is an integer when the low -e2 bits of the mantissa are 0.
    let mask = (1u64 << -e2) - 1;
    if ieee_mantissa & mask != 0 {
        return None;
    }
    let m2 = (1u64 << DOUBLE_MANTISSA_BITS) | ieee_mantissa;
    Some(FloatingDecimal64 {
        mantissa: m2 >> -e2,
        exponent: 0,
    })
}

/// `d2d`: the shortest decimal number in the interval of the numbers that
/// round to the float.
fn d2d(ieee_mantissa: u64, ieee_exponent: u32) -> FloatingDecimal64 {
    // Step 1: decode. The exponent is 2 less, so that the bounds of the
    // interval have 2 more bits.
    let (e2, m2) = if ieee_exponent == 0 {
        (
            1 - DOUBLE_BIAS - DOUBLE_MANTISSA_BITS as i32 - 2,
            ieee_mantissa,
        )
    } else {
        (
            ieee_exponent as i32 - DOUBLE_BIAS - DOUBLE_MANTISSA_BITS as i32 - 2,
            (1u64 << DOUBLE_MANTISSA_BITS) | ieee_mantissa,
        )
    };

    // Step 2: the interval of the legal decimal numbers.
    let mv = 4 * m2;
    let mm_shift = u32::from(ieee_mantissa != 0 || ieee_exponent <= 1);

    // Step 3: convert to a power of 10 with 128-bit arithmetic.
    let (mut vr, mut vp, mut vm);
    let e10;
    let mut vr_is_trailing_zeros = false;

    if e2 >= 0 {
        let q = (log10_pow2(e2) - i32::from(e2 > 3)) as u32;
        let k = DOUBLE_POW5_INV_BITCOUNT + pow5bits(q as i32) as i32 - 1;
        let i = -e2 + q as i32 + k;

        e10 = q as i32;
        (vr, vp, vm) = mul_shift_all(m2, &DOUBLE_POW5_INV_SPLIT[q as usize], i, mm_shift);

        if q <= 21 {
            // Only one of mp, mv and mm can be a multiple of 5, if any.
            if mv % 5 == 0 {
                vr_is_trailing_zeros = multiple_of_power_of_5(mv, q);
            } else {
                vp -= u64::from(multiple_of_power_of_5(mv + 2, q));
            }
        }
    } else {
        let q = (log10_pow5(-e2) - i32::from(-e2 > 1)) as u32;
        let i = -e2 - q as i32;
        let k = pow5bits(i) as i32 - DOUBLE_POW5_BITCOUNT;
        let j = q as i32 - k;

        e10 = q as i32 + e2;
        (vr, vp, vm) = mul_shift_all(m2, &DOUBLE_POW5_SPLIT[i as usize], j, mm_shift);

        if q <= 1 {
            // mv = 4 * m2 has two trailing zero bits or more, and mp = mv + 2
            // has one or more.
            vr_is_trailing_zeros = true;
            vp -= 1;
        } else if q < 63 {
            vr_is_trailing_zeros = multiple_of_power_of_2(mv, q - 1);
        }
    }

    // Step 4: the shortest decimal number in the interval.
    let mut removed = 0;
    let output;

    if vr_is_trailing_zeros {
        // The general case, which is rare.
        let mut last_removed_digit = 0;
        while vp / 10 > vm / 10 {
            vr_is_trailing_zeros &= last_removed_digit == 0;
            last_removed_digit = (vr % 10) as u8;
            vr /= 10;
            vp /= 10;
            vm /= 10;
            removed += 1;
        }
        if vr_is_trailing_zeros && last_removed_digit == 5 && vr % 2 == 0 {
            // Round to even when the exact number is .....50..0.
            last_removed_digit = 4;
        }
        // Take vr + 1 when vr is outside the bounds or the digit rounds up.
        output = vr + u64::from(vr == vm || last_removed_digit >= 5);
    } else {
        // The common case.
        let mut round_up = false;
        if vp / 100 > vm / 100 {
            round_up = vr % 100 >= 50;
            vr /= 100;
            vp /= 100;
            vm /= 100;
            removed += 2;
        }
        while vp / 10 > vm / 10 {
            round_up = vr % 10 >= 5;
            vr /= 10;
            vp /= 10;
            vm /= 10;
            removed += 1;
        }
        output = vr + u64::from(vr == vm || round_up);
    }

    FloatingDecimal64 {
        mantissa: output,
        exponent: e10 + removed,
    }
}

/// `mulShiftAll`: `mulShift` of 4m, of 4m + 2 and of 4m - 1 - `mm_shift`.
/// Returns (vr, vp, vm).
fn mul_shift_all(m: u64, mul: &[u64; 2], j: i32, mm_shift: u32) -> (u64, u64, u64) {
    (
        mul_shift(4 * m, mul, j),
        mul_shift(4 * m + 2, mul, j),
        mul_shift(4 * m - 1 - u64::from(mm_shift), mul, j),
    )
}

/// `mulShift`: `m` times the 128-bit number `mul`, shifted right by `j`
/// bits. The result fits in 64 bits.
fn mul_shift(m: u64, mul: &[u64; 2], j: i32) -> u64 {
    let b0 = u128::from(m) * u128::from(mul[0]);
    let b2 = u128::from(m) * u128::from(mul[1]);
    (((b0 >> 64) + b2) >> (j - 64)) as u64
}

/// `multipleOfPowerOf5`: whether 5^p divides `value`.
fn multiple_of_power_of_5(value: u64, p: u32) -> bool {
    pow5_factor(value) >= p
}

/// `pow5Factor`: how many times 5 divides `value`.
fn pow5_factor(mut value: u64) -> u32 {
    debug_assert!(value != 0);
    let mut count = 0;
    while value % 5 == 0 {
        value /= 5;
        count += 1;
    }
    count
}

/// `multipleOfPowerOf2`: whether 2^p divides `value`.
fn multiple_of_power_of_2(value: u64, p: u32) -> bool {
    value & ((1u64 << p) - 1) == 0
}
