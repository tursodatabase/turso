//! Ports of `src/common/ryu_common.h`, and the code that prints a decimal
//! number, which `d2s.c` and `f2s.c` each have a copy of.

/// `pow5bits`: 1 when `e` is 0, else the number of bits of 5^e.
pub(super) fn pow5bits(e: i32) -> u32 {
    debug_assert!((0..=3528).contains(&e));
    ((e as u32 * 1217359) >> 19) + 1
}

/// `log10Pow2`: the integer part of the base 10 logarithm of 2^e.
pub(super) fn log10_pow2(e: i32) -> i32 {
    debug_assert!((0..=1650).contains(&e));
    ((e as u32 * 78913) >> 18) as i32
}

/// `log10Pow5`: the integer part of the base 10 logarithm of 5^e.
pub(super) fn log10_pow5(e: i32) -> i32 {
    debug_assert!((0..=2620).contains(&e));
    ((e as u32 * 732923) >> 20) as i32
}

/// `copy_special_str`: the text of a zero, an infinity or a NaN. A NaN has
/// no sign.
pub(super) fn copy_special_str(result: &mut String, sign: bool, exponent: bool, mantissa: bool) {
    if mantissa {
        result.push_str("NaN");
        return;
    }
    if sign {
        result.push('-');
    }
    result.push_str(if exponent { "Infinity" } else { "0" });
}

/// `to_chars` of `d2s.c` and of `f2s.c`: prints `mantissa` * 10^`exponent`.
///
/// The number is in fixed notation when its exponent in scientific notation
/// is at least -4 and less than `fixed_limit`, which is 15 for a `float8`
/// and 6 for a `float4`. The C functions write pairs of digits from a table
/// for speed. This port writes one digit at a time and gives the same text.
pub(super) fn to_chars(
    result: &mut String,
    mantissa: u64,
    exponent: i32,
    sign: bool,
    fixed_limit: i32,
) {
    // A mantissa has 17 digits or fewer.
    let mut buffer = [0u8; 20];
    let mut start = buffer.len();
    let mut output = mantissa;
    loop {
        start -= 1;
        buffer[start] = b'0' + (output % 10) as u8;
        output /= 10;
        if output == 0 {
            break;
        }
    }
    let mut digits = &buffer[start..];
    let olength = digits.len() as i32;
    let exp = exponent + olength - 1;

    if sign {
        result.push('-');
    }

    if (-4..fixed_limit).contains(&exp) {
        // `to_chars_df` and `to_chars_f`.
        let nexp = exponent + olength;
        if nexp <= 0 {
            // 0.000ddddd
            result.push_str("0.");
            for _ in 0..-nexp {
                result.push('0');
            }
            push_digits(result, digits);
        } else if exponent < 0 {
            // dddd.dddd
            let (whole, fraction) = digits.split_at(nexp as usize);
            push_digits(result, whole);
            result.push('.');
            push_digits(result, fraction);
        } else {
            // ddddd000
            push_digits(result, digits);
            for _ in 0..exponent {
                result.push('0');
            }
        }
        return;
    }

    // The mantissa of a small integer can end in zeros. In scientific
    // notation they belong to the exponent. `exp` already counts them.
    if exponent == 0 {
        while let [rest @ .., b'0'] = digits {
            digits = rest;
        }
    }

    push_digits(result, &digits[..1]);
    if digits.len() > 1 {
        result.push('.');
        push_digits(result, &digits[1..]);
    }
    result.push('e');
    result.push(if exp < 0 { '-' } else { '+' });
    let exp = exp.unsigned_abs();
    if exp >= 100 {
        result.push(char::from(b'0' + (exp / 100) as u8));
    }
    result.push(char::from(b'0' + (exp / 10 % 10) as u8));
    result.push(char::from(b'0' + (exp % 10) as u8));
}

fn push_digits(result: &mut String, digits: &[u8]) {
    for digit in digits {
        result.push(char::from(*digit));
    }
}
