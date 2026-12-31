//! Port of `src/common/f2s.c`: the shortest decimal text that reads back as
//! the same `float4` (the Ryu algorithm, with PostgreSQL's changes).
//!
//! As in the port of `d2s.c`, `acceptBounds` is always false and
//! `vmIsTrailingZeros` is never true, so this port leaves both out.

use super::ryu_common::{copy_special_str, log10_pow2, log10_pow5, pow5bits, to_chars};

const FLOAT_MANTISSA_BITS: u32 = 23;
const FLOAT_EXPONENT_BITS: u32 = 8;
const FLOAT_BIAS: i32 = 127;

const FLOAT_POW5_INV_BITCOUNT: i32 = 59;
#[rustfmt::skip]
static FLOAT_POW5_INV_SPLIT: [u64; 31] = [
    576460752303423489, 461168601842738791, 368934881474191033, 295147905179352826,
    472236648286964522, 377789318629571618, 302231454903657294, 483570327845851670,
    386856262276681336, 309485009821345069, 495176015714152110, 396140812571321688,
    316912650057057351, 507060240091291761, 405648192073033409, 324518553658426727,
    519229685853482763, 415383748682786211, 332306998946228969, 531691198313966350,
    425352958651173080, 340282366920938464, 544451787073501542, 435561429658801234,
    348449143727040987, 557518629963265579, 446014903970612463, 356811923176489971,
    570899077082383953, 456719261665907162, 365375409332725730,
];
const FLOAT_POW5_BITCOUNT: i32 = 61;
#[rustfmt::skip]
static FLOAT_POW5_SPLIT: [u64; 47] = [
    1152921504606846976, 1441151880758558720, 1801439850948198400, 2251799813685248000,
    1407374883553280000, 1759218604441600000, 2199023255552000000, 1374389534720000000,
    1717986918400000000, 2147483648000000000, 1342177280000000000, 1677721600000000000,
    2097152000000000000, 1310720000000000000, 1638400000000000000, 2048000000000000000,
    1280000000000000000, 1600000000000000000, 2000000000000000000, 1250000000000000000,
    1562500000000000000, 1953125000000000000, 1220703125000000000, 1525878906250000000,
    1907348632812500000, 1192092895507812500, 1490116119384765625, 1862645149230957031,
    1164153218269348144, 1455191522836685180, 1818989403545856475, 2273736754432320594,
    1421085471520200371, 1776356839400250464, 2220446049250313080, 1387778780781445675,
    1734723475976807094, 2168404344971008868, 1355252715606880542, 1694065894508600678,
    2117582368135750847, 1323488980084844279, 1654361225106055349, 2067951531382569187,
    1292469707114105741, 1615587133892632177, 2019483917365790221,
];

/// A decimal number: `mantissa` * 10^`exponent`.
struct FloatingDecimal32 {
    mantissa: u32,
    exponent: i32,
}

/// `float_to_shortest_decimal_bufn`: appends the text of `f` to `result`.
pub(super) fn float_to_shortest_decimal(f: f32, result: &mut String) {
    let bits = f.to_bits();
    let ieee_sign = (bits >> (FLOAT_MANTISSA_BITS + FLOAT_EXPONENT_BITS)) & 1 != 0;
    let ieee_mantissa = bits & ((1 << FLOAT_MANTISSA_BITS) - 1);
    let ieee_exponent = (bits >> FLOAT_MANTISSA_BITS) & ((1 << FLOAT_EXPONENT_BITS) - 1);

    if ieee_exponent == (1 << FLOAT_EXPONENT_BITS) - 1 || (ieee_exponent == 0 && ieee_mantissa == 0)
    {
        copy_special_str(result, ieee_sign, ieee_exponent != 0, ieee_mantissa != 0);
        return;
    }

    let v = f2d_small_int(ieee_mantissa, ieee_exponent)
        .unwrap_or_else(|| f2d(ieee_mantissa, ieee_exponent));
    to_chars(result, u64::from(v.mantissa), v.exponent, ieee_sign, 6);
}

/// `f2d_small_int`: the decimal number of an integer below 2^24. Its
/// mantissa can end in zeros.
fn f2d_small_int(ieee_mantissa: u32, ieee_exponent: u32) -> Option<FloatingDecimal32> {
    let e2 = ieee_exponent as i32 - FLOAT_BIAS - FLOAT_MANTISSA_BITS as i32;
    if !(-(FLOAT_MANTISSA_BITS as i32)..=0).contains(&e2) {
        return None;
    }
    // The value is an integer when the low -e2 bits of the mantissa are 0.
    let mask = (1u32 << -e2) - 1;
    if ieee_mantissa & mask != 0 {
        return None;
    }
    let m2 = (1u32 << FLOAT_MANTISSA_BITS) | ieee_mantissa;
    Some(FloatingDecimal32 {
        mantissa: m2 >> -e2,
        exponent: 0,
    })
}

/// `f2d`: the shortest decimal number in the interval of the numbers that
/// round to the float.
fn f2d(ieee_mantissa: u32, ieee_exponent: u32) -> FloatingDecimal32 {
    // Step 1: decode. The exponent is 2 less, so that the bounds of the
    // interval have 2 more bits.
    let (e2, m2) = if ieee_exponent == 0 {
        (
            1 - FLOAT_BIAS - FLOAT_MANTISSA_BITS as i32 - 2,
            ieee_mantissa,
        )
    } else {
        (
            ieee_exponent as i32 - FLOAT_BIAS - FLOAT_MANTISSA_BITS as i32 - 2,
            (1u32 << FLOAT_MANTISSA_BITS) | ieee_mantissa,
        )
    };

    // Step 2: the interval of the legal decimal numbers.
    let mv = 4 * m2;
    let mp = 4 * m2 + 2;
    let mm_shift = u32::from(ieee_mantissa != 0 || ieee_exponent <= 1);
    let mm = 4 * m2 - 1 - mm_shift;

    // Step 3: convert to a power of 10 with 64-bit arithmetic.
    let (mut vr, mut vp, mut vm);
    let e10;
    let mut vr_is_trailing_zeros = false;
    let mut last_removed_digit = 0u8;

    if e2 >= 0 {
        let q = log10_pow2(e2) as u32;
        e10 = q as i32;

        let k = FLOAT_POW5_INV_BITCOUNT + pow5bits(q as i32) as i32 - 1;
        let i = -e2 + q as i32 + k;

        vr = mul_pow5_inv_div_pow2(mv, q, i);
        vp = mul_pow5_inv_div_pow2(mp, q, i);
        vm = mul_pow5_inv_div_pow2(mm, q, i);

        if q != 0 && (vp - 1) / 10 <= vm / 10 {
            // The code below needs one removed digit even when its loop
            // removes none.
            let l = FLOAT_POW5_INV_BITCOUNT + pow5bits(q as i32 - 1) as i32 - 1;
            last_removed_digit =
                (mul_pow5_inv_div_pow2(mv, q - 1, -e2 + q as i32 - 1 + l) % 10) as u8;
        }
        if q <= 9 {
            // Only one of mp, mv and mm can be a multiple of 5, if any.
            if mv % 5 == 0 {
                vr_is_trailing_zeros = multiple_of_power_of_5(mv, q);
            } else {
                vp -= u32::from(multiple_of_power_of_5(mp, q));
            }
        }
    } else {
        let q = log10_pow5(-e2) as u32;
        e10 = q as i32 + e2;

        let i = -e2 - q as i32;
        let k = pow5bits(i) as i32 - FLOAT_POW5_BITCOUNT;
        let mut j = q as i32 - k;

        vr = mul_pow5_div_pow2(mv, i as u32, j);
        vp = mul_pow5_div_pow2(mp, i as u32, j);
        vm = mul_pow5_div_pow2(mm, i as u32, j);

        if q != 0 && (vp - 1) / 10 <= vm / 10 {
            j = q as i32 - 1 - (pow5bits(i + 1) as i32 - FLOAT_POW5_BITCOUNT);
            last_removed_digit = (mul_pow5_div_pow2(mv, i as u32 + 1, j) % 10) as u8;
        }
        if q <= 1 {
            // mv = 4 * m2 has two trailing zero bits or more, and mp = mv + 2
            // has one or more.
            vr_is_trailing_zeros = true;
            vp -= 1;
        } else if q < 31 {
            vr_is_trailing_zeros = multiple_of_power_of_2(mv, q - 1);
        }
    }

    // Step 4: the shortest decimal number in the interval.
    let mut removed = 0;

    if vr_is_trailing_zeros {
        // The general case, which is rare.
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
    } else {
        // The common case.
        while vp / 10 > vm / 10 {
            last_removed_digit = (vr % 10) as u8;
            vr /= 10;
            vp /= 10;
            vm /= 10;
            removed += 1;
        }
    }
    // Take vr + 1 when vr is outside the bounds or the digit rounds up.
    let output = vr + u32::from(vr == vm || last_removed_digit >= 5);

    FloatingDecimal32 {
        mantissa: output,
        exponent: e10 + removed,
    }
}

/// `mulPow5InvDivPow2`.
fn mul_pow5_inv_div_pow2(m: u32, q: u32, j: i32) -> u32 {
    mul_shift(m, FLOAT_POW5_INV_SPLIT[q as usize], j)
}

/// `mulPow5divPow2`.
fn mul_pow5_div_pow2(m: u32, i: u32, j: i32) -> u32 {
    mul_shift(m, FLOAT_POW5_SPLIT[i as usize], j)
}

/// `mulShift`: `m` times `factor`, shifted right by `shift` bits. The result
/// fits in 32 bits.
fn mul_shift(m: u32, factor: u64, shift: i32) -> u32 {
    debug_assert!(shift > 32);
    let factor_lo = factor & 0xffff_ffff;
    let factor_hi = factor >> 32;
    let bits0 = u64::from(m) * factor_lo;
    let bits1 = u64::from(m) * factor_hi;
    let sum = (bits0 >> 32) + bits1;
    let shifted_sum = sum >> (shift - 32);
    debug_assert!(shifted_sum <= u64::from(u32::MAX));
    shifted_sum as u32
}

/// `multipleOfPowerOf5`: whether 5^p divides `value`.
fn multiple_of_power_of_5(value: u32, p: u32) -> bool {
    pow5_factor(value) >= p
}

/// `pow5Factor`: how many times 5 divides `value`.
fn pow5_factor(mut value: u32) -> u32 {
    debug_assert!(value != 0);
    let mut count = 0;
    while value % 5 == 0 {
        value /= 5;
        count += 1;
    }
    count
}

/// `multipleOfPowerOf2`: whether 2^p divides `value`.
fn multiple_of_power_of_2(value: u32, p: u32) -> bool {
    value & ((1u32 << p) - 1) == 0
}
