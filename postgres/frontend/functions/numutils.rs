//! Ports of `src/backend/utils/adt/numutils.c`: the conversion of integers
//! from and to text.

use turso_core::{LimboError, Result};

use crate::functions::error::{
    ereport, ERRCODE_INVALID_TEXT_REPRESENTATION, ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
};

/// `pg_strtoint16_safe`.
pub(super) fn pg_strtoint16(s: &str) -> Result<i16> {
    let value = strtoint(s, 1 << 15, "smallint")?;
    Ok(i16::try_from(value).expect("strtoint keeps the range"))
}

/// `pg_strtoint32_safe`.
pub(super) fn pg_strtoint32(s: &str) -> Result<i32> {
    let value = strtoint(s, 1 << 31, "integer")?;
    Ok(i32::try_from(value).expect("strtoint keeps the range"))
}

/// `pg_strtoint64_safe`.
pub(super) fn pg_strtoint64(s: &str) -> Result<i64> {
    strtoint(s, 1 << 63, "bigint")
}

/// `uint32in_subr` of `numutils.c` with a NULL `endloc`: the unsigned 32-bit
/// number that all of `s` is the text of. Only spaces can follow the number.
/// `typname` is the name of the type in the messages.
pub(super) fn uint32in(s: &str, typname: &str) -> Result<u32> {
    let (result, end) = uint32in_subr(s, typname)?;
    if s.as_bytes()[end..].iter().any(|&byte| !isspace(byte)) {
        return Err(invalid_syntax(s, typname));
    }
    Ok(result)
}

/// `uint32in_subr` of `numutils.c` with an `endloc`: the unsigned 32-bit
/// number at the start of `s`, and the offset in `s` of the first byte after
/// the number.
///
/// The text is what C's `strtoul` reads with the base 0: spaces, a sign,
/// then decimal digits, or `0x` and hexadecimal digits, or `0b` and binary
/// digits, or `0` and octal digits. A number with a minus sign is accepted
/// when its value as an `int4` has the same bits, so `-1` is 4294967295.
// FIXME(pg-libc): PostgreSQL calls the `strtoul` of the C library. This is
// the `strtoul` of glibc 2.38 and later, which reads the binary prefix `0b`
// of C23. An older glibc and other C libraries refuse `0b11`.
pub(super) fn uint32in_subr(s: &str, typname: &str) -> Result<(u32, usize)> {
    let Some((cvt, overflow, end)) = strtoul(s.as_bytes()) else {
        return Err(invalid_syntax(s, typname));
    };
    let out_of_range = || {
        ereport(
            ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
            format!("value \"{s}\" is out of range for type {typname}"),
        )
    };
    if overflow {
        return Err(out_of_range());
    }
    // `unsigned long` has 64 bits. A value is in range when it is the
    // unsigned or the signed extension of its low 32 bits.
    let result = cvt as u32;
    if cvt != u64::from(result) && cvt != (result as i32) as u64 {
        return Err(out_of_range());
    }
    Ok((result, end))
}

/// `pg_itoa`, `pg_ltoa` and `pg_lltoa`: the decimal digits of `value`, with
/// `-` before them when it is negative.
pub(super) fn pg_lltoa(value: i64) -> String {
    value.to_string()
}

/// C's `isspace` in the C locale. `u8::is_ascii_whitespace` does not have
/// the vertical tab.
pub(super) fn isspace(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r')
}

/// The integer that `s` is the text of, for the type with the name
/// `type_name` whose least value is `-limit`.
///
/// The three functions of PostgreSQL are one text three times, with the
/// limits and the name of each type. Each has a fast path for decimal digits
/// only and a slow path for every form. This is the slow path: the fast path
/// accepts a subset of what it accepts, with the same result and the same
/// error.
///
/// The forms are: spaces, a sign, then decimal digits, or `0x`, `0o` or `0b`
/// and digits of that base, then spaces. An underscore can stand between two
/// digits, and after the prefix of a base.
fn strtoint(s: &str, limit: u64, type_name: &str) -> Result<i64> {
    let out_of_range = || {
        ereport(
            ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
            format!("value \"{s}\" is out of range for type {type_name}"),
        )
    };
    let invalid_syntax = || {
        ereport(
            ERRCODE_INVALID_TEXT_REPRESENTATION,
            format!("invalid input syntax for type {type_name}: \"{s}\""),
        )
    };
    let bytes = s.as_bytes();
    // The byte at `ptr`, or the NUL that ends a C string.
    let at = |ptr: usize| bytes.get(ptr).copied().unwrap_or(0);
    let mut ptr = 0;
    let mut tmp: u64 = 0;
    let mut neg = false;

    while isspace(at(ptr)) {
        ptr += 1;
    }
    if at(ptr) == b'-' {
        ptr += 1;
        neg = true;
    } else if at(ptr) == b'+' {
        ptr += 1;
    }

    let (base, digits_start): (u64, usize) = match (at(ptr), at(ptr + 1)) {
        (b'0', b'x' | b'X') => (16, ptr + 2),
        (b'0', b'o' | b'O') => (8, ptr + 2),
        (b'0', b'b' | b'B') => (2, ptr + 2),
        _ => (10, ptr),
    };
    let digit = |byte: u8| {
        char::from(byte)
            .to_digit(16)
            .filter(|&d| u64::from(d) < base)
    };
    ptr = digits_start;
    loop {
        if let Some(d) = digit(at(ptr)) {
            if tmp > limit / base {
                return Err(out_of_range());
            }
            tmp = tmp * base + u64::from(d);
            ptr += 1;
        } else if at(ptr) == b'_' {
            // An underscore is not the first character of a decimal number.
            if base == 10 && ptr == digits_start {
                return Err(invalid_syntax());
            }
            // More digits follow an underscore.
            ptr += 1;
            if digit(at(ptr)).is_none() {
                return Err(invalid_syntax());
            }
        } else {
            break;
        }
    }
    // At least one digit.
    if ptr == digits_start {
        return Err(invalid_syntax());
    }
    while isspace(at(ptr)) {
        ptr += 1;
    }
    if ptr != bytes.len() {
        return Err(invalid_syntax());
    }

    if neg {
        if tmp > limit {
            return Err(out_of_range());
        }
        // `tmp` is at most 2^63, so the difference does not overflow.
        Ok(0i64.wrapping_sub_unsigned(tmp))
    } else {
        if tmp > limit - 1 {
            return Err(out_of_range());
        }
        Ok(i64::try_from(tmp).expect("less than the limit"))
    }
}

fn invalid_syntax(s: &str, typname: &str) -> LimboError {
    ereport(
        ERRCODE_INVALID_TEXT_REPRESENTATION,
        format!("invalid input syntax for type {typname}: \"{s}\""),
    )
}

/// glibc's `strtoul(s, &endptr, 0)` for a 64-bit `unsigned long`: the
/// value, whether the digits are more than the type holds (`ERANGE`), and
/// the offset of the first byte after the number. None when `s` has no
/// number at its start (`endptr == s`).
fn strtoul(s: &[u8]) -> Option<(u64, bool, usize)> {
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
    let base: u64 = match (at(ptr), at(ptr + 1)) {
        (b'0', b'x' | b'X') => 16,
        (b'0', b'b' | b'B') => 2,
        (b'0', _) => 8,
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

    fn code<T: std::fmt::Debug>(result: Result<T>) -> (&'static str, String) {
        match result.unwrap_err() {
            LimboError::Dialect(error) => (error.code, error.message),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn decimal() {
        assert_eq!(pg_strtoint32("0").unwrap(), 0);
        assert_eq!(pg_strtoint32("  -42 \t").unwrap(), -42);
        assert_eq!(pg_strtoint32("+7").unwrap(), 7);
        assert_eq!(pg_strtoint32("2147483647").unwrap(), i32::MAX);
        assert_eq!(pg_strtoint32("-2147483648").unwrap(), i32::MIN);
        assert_eq!(pg_strtoint32("1_000_000").unwrap(), 1_000_000);
        assert_eq!(pg_strtoint16("-32768").unwrap(), i16::MIN);
        assert_eq!(pg_strtoint64("9223372036854775807").unwrap(), i64::MAX);
        assert_eq!(pg_strtoint64("-9223372036854775808").unwrap(), i64::MIN);
    }

    #[test]
    fn other_bases() {
        assert_eq!(pg_strtoint32("0x7fffffff").unwrap(), i32::MAX);
        assert_eq!(pg_strtoint32("-0X80000000").unwrap(), i32::MIN);
        assert_eq!(pg_strtoint32("0o17").unwrap(), 15);
        assert_eq!(pg_strtoint32("0b101").unwrap(), 5);
        assert_eq!(pg_strtoint32("0x_ff").unwrap(), 255);
        assert_eq!(pg_strtoint64("-0x8000000000000000").unwrap(), i64::MIN);
    }

    #[test]
    fn out_of_range() {
        let error = (
            "22003",
            "value \"2147483648\" is out of range for type integer".to_string(),
        );
        assert_eq!(code(pg_strtoint32("2147483648")), error);
        assert_eq!(code(pg_strtoint32("-2147483649")).0, "22003");
        assert_eq!(code(pg_strtoint16("32768")).0, "22003");
        assert_eq!(code(pg_strtoint64("9223372036854775808")).0, "22003");
        assert_eq!(code(pg_strtoint64("-9223372036854775809")).0, "22003");
        assert_eq!(code(pg_strtoint32("0x80000000")).0, "22003");
        // The digits are out of range before the character that is not a
        // digit is read.
        assert_eq!(code(pg_strtoint32("99999999999x")).0, "22003");
    }

    #[test]
    fn invalid_syntax() {
        let error = (
            "22P02",
            "invalid input syntax for type integer: \"\"".to_string(),
        );
        assert_eq!(code(pg_strtoint32("")), error);
        for text in [
            " ", "-", "+", "1 2", "1x", "_1", "1_", "1__2", "0x", "0x_", "0b2", "0o8", "--1",
            "1.0", "1e3", "١",
        ] {
            assert_eq!(code(pg_strtoint32(text)).0, "22P02", "{text:?}");
        }
        // The vertical tab is a space of C.
        assert_eq!(pg_strtoint32("\u{b}1\u{b}").unwrap(), 1);
    }
}
