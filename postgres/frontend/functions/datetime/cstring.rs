//! The functions of the C library that `datetime.c` calls on its strings.
//!
//! The parser of `datetime.c` walks C strings with pointers, cuts them in
//! place and reads numbers with `strtol` and `strtod`. These functions do the
//! same on bytes: a string is a slice and a position in it, and the byte
//! after the end of the slice is the NUL that ends a C string.

pub(super) use crate::functions::numutils::isspace;

/// The byte at `i`, or the NUL that ends a C string.
pub(super) fn at(s: &[u8], i: usize) -> u8 {
    s.get(i).copied().unwrap_or(0)
}

/// `strlen(s + start)`.
pub(super) fn strlen(s: &[u8], start: usize) -> usize {
    let rest = s.get(start..).unwrap_or(&[]);
    rest.iter().position(|&b| b == 0).unwrap_or(rest.len())
}

/// The C string at `start`, without its NUL.
pub(super) fn cstr(s: &[u8], start: usize) -> &[u8] {
    &s[start..start + strlen(s, start)]
}

/// `strchr(s + start, c)`: the position of the first `c` in the C string at
/// `start`.
pub(super) fn strchr(s: &[u8], start: usize, c: u8) -> Option<usize> {
    cstr(s, start)
        .iter()
        .position(|&b| b == c)
        .map(|found| start + found)
}

/// `strspn(s + start, "0123456789")` when `point` is false, and
/// `strspn(s + start, "0123456789.")` when it is true.
pub(super) fn strspn_digits(s: &[u8], start: usize, point: bool) -> usize {
    cstr(s, start)
        .iter()
        .take_while(|&&b| b.is_ascii_digit() || (point && b == b'.'))
        .count()
}

/// `strtol(s + start, &end, 10)` and `strtoll`: the value, `end`, and
/// whether `errno` is `ERANGE`. `end` is `start` when the string has no
/// number.
pub(in crate::functions) fn strtol(s: &[u8], start: usize) -> (i64, usize, bool) {
    let mut i = start;
    while isspace(at(s, i)) {
        i += 1;
    }
    let negative = match at(s, i) {
        b'-' => {
            i += 1;
            true
        }
        b'+' => {
            i += 1;
            false
        }
        _ => false,
    };
    let digits = i;
    // The sum is negative so that it can hold the least value.
    let mut sum: i64 = 0;
    let mut overflow = false;
    while at(s, i).is_ascii_digit() {
        let digit = i64::from(at(s, i) - b'0');
        match sum.checked_mul(10).and_then(|sum| sum.checked_sub(digit)) {
            Some(next) => sum = next,
            None => overflow = true,
        }
        i += 1;
    }
    if i == digits {
        return (0, start, false);
    }
    if negative {
        if overflow {
            (i64::MIN, i, true)
        } else {
            (sum, i, false)
        }
    } else if overflow || sum == i64::MIN {
        (i64::MAX, i, true)
    } else {
        (-sum, i, false)
    }
}

/// PostgreSQL's `strtoint`: `strtol` whose value must be an `int`.
pub(super) fn strtoint(s: &[u8], start: usize) -> (i32, usize, bool) {
    let (value, end, erange) = strtol(s, start);
    let narrow = value as i32;
    (narrow, end, erange || i64::from(narrow) != value)
}

/// `atoi(s + start)` as glibc computes it: `(int) strtol(s, NULL, 10)`.
pub(super) fn atoi(s: &[u8], start: usize) -> i32 {
    strtol(s, start).0 as i32
}

/// `strtod(s + start, &end)` of glibc: the value, `end`, and whether
/// `errno` is `ERANGE`. `end` is `start` when the string has no number.
pub(super) fn strtod(s: &[u8], start: usize) -> (f64, usize, bool) {
    let mut i = start;
    while isspace(at(s, i)) {
        i += 1;
    }
    let negative = match at(s, i) {
        b'-' => {
            i += 1;
            true
        }
        b'+' => {
            i += 1;
            false
        }
        _ => false,
    };
    let sign = |value: f64| if negative { -value } else { value };
    let word = |i: usize, word: &[u8]| {
        word.iter()
            .enumerate()
            .all(|(n, &c)| at(s, i + n).eq_ignore_ascii_case(&c))
    };

    if word(i, b"inf") {
        let end = if word(i, b"infinity") { i + 8 } else { i + 3 };
        return (sign(f64::INFINITY), end, false);
    }
    if word(i, b"nan") {
        let mut end = i + 3;
        // An optional `(n-char-sequence)`.
        if at(s, end) == b'(' {
            let mut close = end + 1;
            while at(s, close).is_ascii_alphanumeric() || at(s, close) == b'_' {
                close += 1;
            }
            if at(s, close) == b')' {
                end = close + 1;
            }
        }
        return (sign(f64::NAN), end, false);
    }
    if at(s, i) == b'0' && matches!(at(s, i + 1), b'x' | b'X') {
        if let Some((value, end, erange)) = hexadecimal(s, i + 2) {
            return (sign(value), end, erange);
        }
        // `0x` with no hexadecimal digit is the number 0 and then `x`.
        return (sign(0.0), i + 1, false);
    }

    // The longest text of the form digits [. digits] [e [sign] digits].
    let mantissa = i;
    let mut seen_digit = false;
    let mut nonzero = false;
    while at(s, i).is_ascii_digit() {
        seen_digit = true;
        nonzero |= at(s, i) != b'0';
        i += 1;
    }
    if at(s, i) == b'.' {
        let mut j = i + 1;
        while at(s, j).is_ascii_digit() {
            nonzero |= at(s, j) != b'0';
            j += 1;
        }
        if seen_digit || j > i + 1 {
            seen_digit = true;
            i = j;
        }
    }
    if !seen_digit {
        return (0.0, start, false);
    }
    if matches!(at(s, i), b'e' | b'E') {
        let mut j = i + 1;
        if matches!(at(s, j), b'+' | b'-') {
            j += 1;
        }
        if at(s, j).is_ascii_digit() {
            while at(s, j).is_ascii_digit() {
                j += 1;
            }
            i = j;
        }
    }
    let text = std::str::from_utf8(&s[mantissa..i]).expect("digits are ASCII");
    let value: f64 = text
        .parse()
        .expect("Rust reads each decimal number of this form");
    // glibc reports a result that is too large, and a result that lost
    // precision because it is too small.
    let erange = value.is_infinite() || (nonzero && value.abs() < f64::MIN_POSITIVE);
    (sign(value), i, erange)
}

/// The hexadecimal form of `strtod`, after `0x`: None when no hexadecimal
/// digit follows.
fn hexadecimal(s: &[u8], start: usize) -> Option<(f64, usize, bool)> {
    let digit = |i: usize| char::from(at(s, i)).to_digit(16);
    let mut i = start;
    // The first 64 bits of the digits. The lowest bit also records that a
    // later digit was not zero, so that the conversion to `f64` rounds as
    // it does for the full number.
    let mut bits: u64 = 0;
    let mut exponent: i64 = 0;
    let mut seen_digit = false;
    let mut after_point = false;
    loop {
        if let Some(d) = digit(i) {
            seen_digit = true;
            if bits >> 60 == 0 {
                bits = (bits << 4) | u64::from(d);
                if after_point {
                    exponent -= 4;
                }
            } else {
                if d != 0 {
                    bits |= 1;
                }
                if !after_point {
                    exponent += 4;
                }
            }
            i += 1;
        } else if at(s, i) == b'.' && !after_point {
            after_point = true;
            i += 1;
        } else {
            break;
        }
    }
    if !seen_digit {
        return None;
    }
    if matches!(at(s, i), b'p' | b'P') {
        let mut j = i + 1;
        let negative = match at(s, j) {
            b'-' => {
                j += 1;
                true
            }
            b'+' => {
                j += 1;
                false
            }
            _ => false,
        };
        if at(s, j).is_ascii_digit() {
            let mut power: i64 = 0;
            while at(s, j).is_ascii_digit() {
                power = power
                    .saturating_mul(10)
                    .saturating_add(i64::from(at(s, j) - b'0'));
                j += 1;
            }
            exponent = exponent.saturating_add(if negative { -power } else { power });
            i = j;
        }
    }
    let mut value = bits as f64;
    // Two steps keep each power of two in the range of `f64`.
    let exponent = exponent.clamp(-4400, 4400) as i32;
    let half = exponent / 2;
    value *= 2f64.powi(half);
    value *= 2f64.powi(exponent - half);
    let erange = value.is_infinite() || (bits != 0 && value.abs() < f64::MIN_POSITIVE);
    Some((value, i, erange))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strtol_reads_as_c_does() {
        assert_eq!(strtol(b"123x", 0), (123, 3, false));
        assert_eq!(strtol(b"  -42", 0), (-42, 5, false));
        assert_eq!(strtol(b"+7:", 0), (7, 2, false));
        assert_eq!(strtol(b"x", 0), (0, 0, false));
        assert_eq!(strtol(b"-", 0), (0, 0, false));
        assert_eq!(strtol(b"9223372036854775807", 0), (i64::MAX, 19, false));
        assert_eq!(strtol(b"9223372036854775808", 0), (i64::MAX, 19, true));
        assert_eq!(strtol(b"-9223372036854775808", 0), (i64::MIN, 20, false));
        assert_eq!(strtol(b"-9223372036854775809", 0), (i64::MIN, 20, true));
        assert_eq!(strtoint(b"2147483648", 0), (i32::MIN, 10, true));
        assert_eq!(strtoint(b"-2147483648", 0), (i32::MIN, 11, false));
        assert_eq!(atoi(b"99999999999999999999", 0), -1);
        assert_eq!(atoi(b"4294967297", 0), 1);
    }

    #[test]
    fn strtod_reads_as_glibc_does() {
        assert_eq!(strtod(b"1.5Y", 0), (1.5, 3, false));
        assert_eq!(strtod(b".5", 0), (0.5, 2, false));
        assert_eq!(strtod(b"5.", 0), (5.0, 2, false));
        assert_eq!(strtod(b".", 0), (0.0, 0, false));
        assert_eq!(strtod(b"1e3M", 0), (1000.0, 3, false));
        assert_eq!(strtod(b"1e+M", 0), (1.0, 1, false));
        assert_eq!(strtod(b"-2.25", 0), (-2.25, 5, false));
        assert_eq!(strtod(b"1e400", 0), (f64::INFINITY, 5, true));
        assert_eq!(strtod(b"1e-400", 0), (0.0, 6, true));
        assert_eq!(strtod(b"0e-400", 0), (0.0, 6, false));
        assert_eq!(strtod(b"-inf", 0), (f64::NEG_INFINITY, 4, false));
        assert_eq!(strtod(b"-InFiNiTyY", 0), (f64::NEG_INFINITY, 9, false));
        let (nan, end, erange) = strtod(b"-nan(1)x", 0);
        assert!(nan.is_nan() && end == 7 && !erange);
        assert_eq!(strtod(b"0x10Y", 0), (16.0, 4, false));
        assert_eq!(strtod(b"0x1.8p1", 0), (3.0, 7, false));
        assert_eq!(strtod(b"0xY", 0), (0.0, 1, false));
    }
}
