//! `strtod` and `strtof` of the C library, as `float8in_internal` and
//! `float4in_internal` use them.
//!
//! FIXME(pg-libc): PostgreSQL calls the `strtod` of the platform, so the
//! texts that it accepts differ by platform. This code has the rules of
//! glibc, which the reference server uses: a decimal number, a hexadecimal
//! number (`0x1.8p3`), `inf`, `infinity`, and `nan` with an optional
//! `(payload)`. A C library that Turso can call on every platform would
//! replace it.
//!
//! A decimal number is correctly rounded, as in glibc: Rust's `str::parse`
//! does that part.

/// What `strtod` reports besides the number.
pub(super) struct Parsed<F> {
    /// The number. An infinity after an overflow, as `HUGE_VAL` in C.
    pub(super) value: F,
    /// How many bytes of the input the number has. 0 when the input does
    /// not start with a number.
    pub(super) end: usize,
    /// `errno == ERANGE`: the number is too large for the type, or it is
    /// not zero and the nearest value of the type is zero. glibc also sets
    /// `ERANGE` for a result that is denormal and not exact, but
    /// `float8in_internal` accepts such a result, so this flag leaves that
    /// case out.
    pub(super) out_of_range: bool,
}

/// The parts of a float type that the conversion needs.
pub(super) trait Float: Copy + std::str::FromStr {
    /// The bits of the mantissa, with the implicit bit: 53 or 24.
    const PRECISION: u32;
    /// The least exponent of a normal number: -1022 or -126.
    const MIN_EXPONENT: i64;
    /// The greatest exponent of a finite number: 1023 or 127.
    const MAX_EXPONENT: i64;
    /// The bits of the payload of a NaN, without the bit that makes the NaN
    /// quiet: 51 or 22.
    const PAYLOAD_BITS: u32;
    const INFINITY: Self;
    const NAN: Self;

    fn from_bits64(bits: u64) -> Self;
    fn bits64(self) -> u64;
    fn negated(self) -> Self;
    fn is_zero(self) -> bool;
    fn is_infinite(self) -> bool;
}

impl Float for f64 {
    const PRECISION: u32 = 53;
    const MIN_EXPONENT: i64 = -1022;
    const MAX_EXPONENT: i64 = 1023;
    const PAYLOAD_BITS: u32 = 51;
    const INFINITY: Self = f64::INFINITY;
    const NAN: Self = f64::NAN;

    fn from_bits64(bits: u64) -> Self {
        f64::from_bits(bits)
    }
    fn bits64(self) -> u64 {
        self.to_bits()
    }
    fn negated(self) -> Self {
        -self
    }
    fn is_zero(self) -> bool {
        self == 0.0
    }
    fn is_infinite(self) -> bool {
        f64::is_infinite(self)
    }
}

impl Float for f32 {
    const PRECISION: u32 = 24;
    const MIN_EXPONENT: i64 = -126;
    const MAX_EXPONENT: i64 = 127;
    const PAYLOAD_BITS: u32 = 22;
    const INFINITY: Self = f32::INFINITY;
    const NAN: Self = f32::NAN;

    fn from_bits64(bits: u64) -> Self {
        f32::from_bits(u32::try_from(bits).expect("the bits of a float4"))
    }
    fn bits64(self) -> u64 {
        u64::from(self.to_bits())
    }
    fn negated(self) -> Self {
        -self
    }
    fn is_zero(self) -> bool {
        self == 0.0
    }
    fn is_infinite(self) -> bool {
        f32::is_infinite(self)
    }
}

/// `strtod` for `f64` and `strtof` for `f32`. The caller has removed the
/// white space before the number.
pub(super) fn strtod<F: Float>(input: &str) -> Parsed<F> {
    let bytes = input.as_bytes();
    let negative = bytes.first() == Some(&b'-');
    let start = usize::from(matches!(bytes.first(), Some(b'-' | b'+')));
    let rest = &bytes[start..];

    let (value, length, out_of_range) = if let Some(length) = infinity(rest) {
        (F::INFINITY, length, false)
    } else if starts_with_ignore_case(rest, b"nan") {
        let (value, length) = nan::<F>(rest);
        (value, length, false)
    } else if rest.len() > 2 && rest[0] == b'0' && rest[1] | 0x20 == b'x' {
        match hexadecimal::<F>(&rest[2..]) {
            Some((value, length, out_of_range)) => (value, 2 + length, out_of_range),
            // "0x" without a hexadecimal digit after it is the number 0 and
            // the letter x.
            None => (F::from_bits64(0), 1, false),
        }
    } else {
        let Some(length) = decimal_length(rest) else {
            return Parsed {
                value: F::from_bits64(0),
                end: 0,
                out_of_range: false,
            };
        };
        // The text is ASCII, so the cut is at a character boundary.
        let text = &input[start..start + length];
        let Ok(value) = text.parse::<F>() else {
            unreachable!("a decimal number is a float of Rust: {text}")
        };
        // An overflow gives an infinity. A zero from digits that are not
        // all zeros is an underflow.
        let out_of_range = value.is_infinite() || (value.is_zero() && !mantissa_is_zero(text));
        (value, length, out_of_range)
    };

    Parsed {
        value: if negative { value.negated() } else { value },
        end: start + length,
        out_of_range,
    }
}

/// The length of `inf` or `infinity` at the start of `text`, in any case.
fn infinity(text: &[u8]) -> Option<usize> {
    if starts_with_ignore_case(text, b"infinity") {
        Some(8)
    } else if starts_with_ignore_case(text, b"inf") {
        Some(3)
    } else {
        None
    }
}

fn starts_with_ignore_case(text: &[u8], prefix: &[u8]) -> bool {
    text.len() >= prefix.len() && text[..prefix.len()].eq_ignore_ascii_case(prefix)
}

/// A NaN: `nan`, or `nan(` letters, digits and underscores `)`. glibc reads
/// the text in the parentheses as an integer with `strtoull` in base 0.
/// When all of it is an integer, its low bits are the payload of the NaN.
/// Returns the NaN and the length of its text.
fn nan<F: Float>(text: &[u8]) -> (F, usize) {
    let Some(sequence) = text.get(3..).and_then(|rest| rest.strip_prefix(b"(")) else {
        return (F::NAN, 3);
    };
    let length = sequence
        .iter()
        .take_while(|byte| byte.is_ascii_alphanumeric() || **byte == b'_')
        .count();
    if sequence.get(length) != Some(&b')') {
        // Without the closing parenthesis the number is only "nan".
        return (F::NAN, 3);
    }
    let payload = strtoull(&sequence[..length]).unwrap_or(0) & ((1u64 << F::PAYLOAD_BITS) - 1);
    // A payload of zero leaves the default NaN, as in glibc.
    (
        F::from_bits64(F::NAN.bits64() | payload),
        3 + 1 + length + 1,
    )
}

/// `strtoull(text, &end, 0)` for a text of letters, digits and underscores:
/// the integer when all of the text is one, else None. A number that does
/// not fit is the greatest `u64`, as in C.
fn strtoull(text: &[u8]) -> Option<u64> {
    let (radix, digits) = match text {
        [b'0', b'x' | b'X', digits @ ..] if !digits.is_empty() => (16, digits),
        // glibc does not read the binary prefix `0b` of C23 here, although
        // its strtoull() does: `nan(0b101)` has no payload on the reference
        // server.
        [b'0', ..] => (8, text),
        _ => (10, text),
    };
    if digits.is_empty() {
        return None;
    }
    let mut value = 0u64;
    for byte in digits {
        let digit = char::from(*byte).to_digit(radix)?;
        value = value
            .checked_mul(u64::from(radix))
            .and_then(|value| value.checked_add(u64::from(digit)))
            .unwrap_or(u64::MAX);
    }
    Some(value)
}

/// The length of the decimal number at the start of `text`: digits with an
/// optional point, then an optional exponent. None when no digit is there.
/// The letter `e` belongs to the number only when an exponent follows it.
fn decimal_length(text: &[u8]) -> Option<usize> {
    let whole = count_digits(text);
    let mut length = whole;
    let mut fraction = 0;
    if text.get(length) == Some(&b'.') {
        fraction = count_digits(&text[length + 1..]);
        length += 1 + fraction;
    }
    if whole + fraction == 0 {
        return None;
    }
    Some(length + exponent_length(&text[length..], b'e'))
}

fn count_digits(text: &[u8]) -> usize {
    text.iter().take_while(|byte| byte.is_ascii_digit()).count()
}

/// The length of the exponent at the start of `text`: the letter `marker`
/// in either case, an optional sign and digits. 0 when no digit is there.
fn exponent_length(text: &[u8], marker: u8) -> usize {
    if text.first().map(|byte| byte | 0x20) != Some(marker) {
        return 0;
    }
    let sign = usize::from(matches!(text.get(1), Some(b'-' | b'+')));
    match count_digits(&text[1 + sign..]) {
        0 => 0,
        digits => 1 + sign + digits,
    }
}

/// Whether all the digits before the exponent of a decimal number are 0.
fn mantissa_is_zero(text: &str) -> bool {
    text.bytes()
        .take_while(|byte| byte | 0x20 != b'e')
        .all(|byte| byte == b'0' || byte == b'.')
}

/// The hexadecimal number at the start of `text`, which is the text after
/// `0x`: hexadecimal digits with an optional point, then an optional
/// exponent of 2 after the letter `p`. Returns the number, its length and
/// whether it is out of range. None when no digit is there.
fn hexadecimal<F: Float>(text: &[u8]) -> Option<(F, usize, bool)> {
    // The number is `mantissa` * 2^`exponent`. `sticky` tells that digits
    // which do not fit in `mantissa` are not all zeros.
    let mut mantissa = 0u64;
    let mut exponent = 0i64;
    let mut sticky = false;
    let mut digits = 0;
    let mut seen_point = false;
    let mut length = 0;
    for byte in text {
        let digit = match char::from(*byte).to_digit(16) {
            Some(digit) => u64::from(digit),
            None if *byte == b'.' && !seen_point => {
                seen_point = true;
                length += 1;
                continue;
            }
            None => break,
        };
        length += 1;
        digits += 1;
        if mantissa >> 60 == 0 {
            mantissa = mantissa << 4 | digit;
            if seen_point {
                exponent -= 4;
            }
        } else {
            sticky |= digit != 0;
            if !seen_point {
                exponent += 4;
            }
        }
    }
    if digits == 0 {
        return None;
    }
    // A point alone after the digits belongs to the number, as in "0x1.".

    let exponent_text = &text[length..];
    let exponent_length = exponent_length(exponent_text, b'p');
    if exponent_length > 0 {
        let negative = exponent_text[1] == b'-';
        let first_digit = 1 + usize::from(matches!(exponent_text[1], b'-' | b'+'));
        let mut written = 0i64;
        for byte in &exponent_text[first_digit..exponent_length] {
            // Any exponent this large gives an overflow or an underflow.
            written = (written * 10 + i64::from(byte - b'0')).min(1 << 40);
        }
        exponent += if negative { -written } else { written };
        length += exponent_length;
    }

    let (value, out_of_range) = round_binary::<F>(mantissa, sticky, exponent);
    Some((value, length, out_of_range))
}

/// The float nearest to `mantissa` * 2^`exponent`, and whether the number
/// is out of range. A tie goes to the even mantissa. `sticky` tells that
/// the true number is a little more than `mantissa` * 2^`exponent`.
fn round_binary<F: Float>(mantissa: u64, sticky: bool, exponent: i64) -> (F, bool) {
    if mantissa == 0 {
        return (F::from_bits64(0), false);
    }
    // Put the first 1 bit at bit 63. The number is then in
    // [2^`top`, 2^(`top` + 1)).
    let leading_zeros = mantissa.leading_zeros();
    let mantissa = mantissa << leading_zeros;
    let top = exponent - i64::from(leading_zeros) + 63;
    if top > F::MAX_EXPONENT {
        return (F::INFINITY, true);
    }

    // How many low bits the float cannot keep. A denormal keeps fewer bits.
    let mut shift = i64::from(64 - F::PRECISION);
    if top < F::MIN_EXPONENT {
        shift += F::MIN_EXPONENT - top;
    }
    if shift > 64 {
        // Less than half of the least denormal.
        return (F::from_bits64(0), true);
    }
    let (kept, removed, half) = if shift == 64 {
        (0, mantissa, 1u64 << 63)
    } else {
        (
            mantissa >> shift,
            mantissa & ((1u64 << shift) - 1),
            1u64 << (shift - 1),
        )
    };
    let round_up = removed > half || (removed == half && (sticky || kept & 1 == 1));
    let kept = kept + u64::from(round_up);

    // `kept` has the implicit bit of a normal number, so the sum below
    // gives the biased exponent, and a carry out of the mantissa adds 1 to
    // it. For a denormal the exponent field is 0.
    let exponent_field = if top < F::MIN_EXPONENT {
        0
    } else {
        u64::try_from(top - F::MIN_EXPONENT).expect("a normal number")
    };
    let bits = (exponent_field << (F::PRECISION - 1)) + kept;
    let value = F::from_bits64(bits);
    (value, value.is_infinite() || value.is_zero())
}
