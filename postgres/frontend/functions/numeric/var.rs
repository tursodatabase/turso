//! `NumericVar`, the form of a numeric for arithmetic, and the functions of
//! `numeric.c` that work on it ("Local functions follow").
//!
//! A function here has the name of its C function. Where the C function
//! writes its result through a pointer that can also be an operand, the Rust
//! function returns the result.

use std::cmp::{max, min};
use std::sync::LazyLock;

use turso_core::{LimboError, Result};

use crate::functions::error::{
    ereport, ERRCODE_DIVISION_BY_ZERO, ERRCODE_INVALID_TEXT_REPRESENTATION,
    ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
};

/// One digit of base [NBASE].
pub(crate) type NumericDigit = i16;

pub(super) const NBASE: i32 = 10000;
const HALF_NBASE: i32 = 5000;
/// The number of decimal digits in one digit of base [NBASE].
pub(super) const DEC_DIGITS: i32 = 4;
/// Guard digits of [mul_var] and [div_var], in digits of base [NBASE].
const MUL_GUARD_DIGITS: i32 = 2;
const DIV_GUARD_DIGITS: i32 = 4;
const NBASE_SQR: i32 = NBASE * NBASE;

/// The largest weight of a stored numeric: its weight is an `int16`.
pub(super) const NUMERIC_WEIGHT_MAX: i32 = i16::MAX as i32;

/// The limits of the display scale that a calculation chooses.
pub(super) const NUMERIC_MAX_DISPLAY_SCALE: i32 = 1000;
pub(super) const NUMERIC_MIN_DISPLAY_SCALE: i32 = 0;
/// An inexact calculation gives at least this many significant digits.
pub(super) const NUMERIC_MIN_SIG_DIGITS: i32 = 16;

/// `round_powers`: 10 to the power of 4 minus the index.
const ROUND_POWERS: [i32; 4] = [0, 1000, 100, 10];

/// The sign of a numeric, or which special value it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Sign {
    /// `NUMERIC_POS`.
    Pos,
    /// `NUMERIC_NEG`.
    Neg,
    /// `NUMERIC_NAN`.
    NaN,
    /// `NUMERIC_PINF`.
    PInf,
    /// `NUMERIC_NINF`.
    NInf,
}

/// The form of a numeric for arithmetic: PostgreSQL's `NumericVar`.
///
/// The value is `sign` times the digits, where the first digit has the
/// weight `NBASE` to the power of `weight`. `dscale` is the number of decimal
/// digits to show after the decimal point. A special value has only a sign.
#[derive(Debug, Clone)]
pub(crate) struct NumericVar {
    /// The number of digits in use. It can be 0.
    pub(super) ndigits: i32,
    /// The weight of the first digit.
    pub(super) weight: i32,
    pub(super) sign: Sign,
    /// The display scale.
    pub(super) dscale: i32,
    /// The digits, with unused digits before `start` and after the digits in
    /// use. C's `buf`.
    buf: DigitBuf,
    /// The index in `buf` of the first digit in use. C's `digits - buf`. A
    /// digit before it holds the carry of a rounding.
    start: usize,
}

pub(super) static CONST_ZERO: LazyLock<NumericVar> =
    LazyLock::new(|| NumericVar::from_digits(&[], 0, Sign::Pos, 0));
pub(super) static CONST_ONE: LazyLock<NumericVar> =
    LazyLock::new(|| NumericVar::from_digits(&[1], 0, Sign::Pos, 0));
pub(super) static CONST_MINUS_ONE: LazyLock<NumericVar> =
    LazyLock::new(|| NumericVar::from_digits(&[1], 0, Sign::Neg, 0));
pub(super) static CONST_TWO: LazyLock<NumericVar> =
    LazyLock::new(|| NumericVar::from_digits(&[2], 0, Sign::Pos, 0));
pub(super) static CONST_ZERO_POINT_NINE: LazyLock<NumericVar> =
    LazyLock::new(|| NumericVar::from_digits(&[9000], -1, Sign::Pos, 1));
pub(super) static CONST_ONE_POINT_ONE: LazyLock<NumericVar> =
    LazyLock::new(|| NumericVar::from_digits(&[1, 1000], 0, Sign::Pos, 1));

/// The digits of a [NumericVar]. A value of few digits has them in place:
/// most values are short, and reading one from its stored form must not
/// allocate.
#[derive(Debug, Clone)]
enum DigitBuf {
    Inline {
        len: u8,
        digits: [NumericDigit; INLINE_DIGITS],
    },
    Heap(Vec<NumericDigit>),
}

/// The digits that a [DigitBuf] holds in place: 60 decimal digits and the
/// spare digit.
const INLINE_DIGITS: usize = 16;

impl DigitBuf {
    /// `len` digits that are 0.
    fn zeros(len: usize) -> DigitBuf {
        if len <= INLINE_DIGITS {
            DigitBuf::Inline {
                len: len as u8,
                digits: [0; INLINE_DIGITS],
            }
        } else {
            DigitBuf::Heap(vec![0; len])
        }
    }

    /// Puts a digit that is 0 before the digits.
    fn insert_zero_before(&mut self) {
        match self {
            DigitBuf::Inline { len, digits } if usize::from(*len) < INLINE_DIGITS => {
                digits.copy_within(0..usize::from(*len), 1);
                digits[0] = 0;
                *len += 1;
            }
            DigitBuf::Inline { .. } => {
                let mut heap = Vec::with_capacity(INLINE_DIGITS + 1);
                heap.push(0);
                heap.extend_from_slice(self);
                *self = DigitBuf::Heap(heap);
            }
            DigitBuf::Heap(heap) => heap.insert(0, 0),
        }
    }
}

impl std::ops::Deref for DigitBuf {
    type Target = [NumericDigit];

    fn deref(&self) -> &[NumericDigit] {
        match self {
            DigitBuf::Inline { len, digits } => &digits[..usize::from(*len)],
            DigitBuf::Heap(heap) => heap,
        }
    }
}

impl std::ops::DerefMut for DigitBuf {
    fn deref_mut(&mut self) -> &mut [NumericDigit] {
        match self {
            DigitBuf::Inline { len, digits } => &mut digits[..usize::from(*len)],
            DigitBuf::Heap(heap) => heap,
        }
    }
}

impl NumericVar {
    /// `alloc_var`: a positive value with `ndigits` digits that are 0, and a
    /// spare digit before them for the carry of a rounding.
    pub(super) fn alloc(ndigits: i32) -> NumericVar {
        NumericVar {
            ndigits,
            weight: 0,
            sign: Sign::Pos,
            dscale: 0,
            buf: DigitBuf::zeros(to_index(ndigits) + 1),
            start: 1,
        }
    }

    /// `zero_var`, with the display scale `dscale`.
    pub(super) fn zero(dscale: i32) -> NumericVar {
        NumericVar {
            ndigits: 0,
            weight: 0,
            sign: Sign::Pos,
            dscale,
            buf: DigitBuf::zeros(0),
            start: 0,
        }
    }

    /// A special value: `const_nan`, `const_pinf` or `const_ninf`.
    pub(super) fn special(sign: Sign) -> NumericVar {
        assert!(matches!(sign, Sign::NaN | Sign::PInf | Sign::NInf));
        NumericVar {
            sign,
            ..NumericVar::zero(0)
        }
    }

    /// The value with the digits `digits` of base 10000.
    pub(super) fn from_digits(
        digits: &[NumericDigit],
        weight: i32,
        sign: Sign,
        dscale: i32,
    ) -> NumericVar {
        let mut var = NumericVar::alloc(digits.len() as i32);
        var.digits_mut().copy_from_slice(digits);
        var.weight = weight;
        var.sign = sign;
        var.dscale = dscale;
        var
    }

    /// The digits in use.
    pub(super) fn digits(&self) -> &[NumericDigit] {
        &self.buf[self.start..self.start + to_index(self.ndigits)]
    }

    pub(super) fn digits_mut(&mut self) -> &mut [NumericDigit] {
        let end = self.start + to_index(self.ndigits);
        &mut self.buf[self.start..end]
    }

    /// Whether the value has no digit after the decimal point.
    pub(super) fn is_integral(&self) -> bool {
        self.ndigits == 0 || self.ndigits <= self.weight + 1
    }
}

/// `set_var_from_str`: parses the decimal number at `str[cp..]`. The number
/// has no spaces around it. Returns the value and the index after the number.
/// `str` is the text of the error.
pub(super) fn set_var_from_str(str: &str, mut cp: usize) -> Result<(NumericVar, usize)> {
    let bytes = str.as_bytes();
    // The byte at `ptr`, or the NUL that ends a C string.
    let at = |ptr: usize| bytes.get(ptr).copied().unwrap_or(0);
    let mut have_dp = false;
    let mut sign = Sign::Pos;
    let mut dweight: i32 = -1;
    let mut dscale: i32 = 0;

    // First get the decimal digits and the decimal weight. Then convert to
    // base NBASE.
    match at(cp) {
        b'+' => cp += 1,
        b'-' => {
            sign = Sign::Neg;
            cp += 1;
        }
        _ => {}
    }
    if at(cp) == b'.' {
        have_dp = true;
        cp += 1;
    }
    if !at(cp).is_ascii_digit() {
        return Err(invalid_syntax(str));
    }

    // Zeros before the digits align the first digit of base NBASE later.
    let mut decdigits: Vec<u8> = Vec::with_capacity(bytes.len() - cp + 2 * DEC_DIGITS as usize);
    decdigits.resize(DEC_DIGITS as usize, 0);
    while at(cp) != 0 {
        if at(cp).is_ascii_digit() {
            decdigits.push(at(cp) - b'0');
            cp += 1;
            if !have_dp {
                dweight += 1;
            } else {
                dscale += 1;
            }
        } else if at(cp) == b'.' {
            if have_dp {
                return Err(invalid_syntax(str));
            }
            have_dp = true;
            cp += 1;
            // An underscore does not follow the decimal point.
            if at(cp) == b'_' {
                return Err(invalid_syntax(str));
            }
        } else if at(cp) == b'_' {
            // More digits follow an underscore.
            cp += 1;
            if !at(cp).is_ascii_digit() {
                return Err(invalid_syntax(str));
            }
        } else {
            break;
        }
    }
    let ddigits = decdigits.len() as i32 - DEC_DIGITS;
    // Zeros after the digits align the last digit of base NBASE.
    decdigits.resize(decdigits.len() + DEC_DIGITS as usize - 1, 0);

    if at(cp) == b'e' || at(cp) == b'E' {
        let mut exponent: i64 = 0;
        let mut neg = false;
        // The limit on the exponent keeps the weight and the scale in an
        // `int`. A value that the stored form cannot hold fails later, in
        // `make_result`, with the same error.
        cp += 1;
        if at(cp) == b'+' {
            cp += 1;
        } else if at(cp) == b'-' {
            neg = true;
            cp += 1;
        }
        if !at(cp).is_ascii_digit() {
            return Err(invalid_syntax(str));
        }
        while at(cp) != 0 {
            if at(cp).is_ascii_digit() {
                exponent = exponent * 10 + i64::from(at(cp) - b'0');
                cp += 1;
                if exponent > i64::from(i32::MAX / 2) {
                    return Err(value_overflows_numeric_format());
                }
            } else if at(cp) == b'_' {
                cp += 1;
                if !at(cp).is_ascii_digit() {
                    return Err(invalid_syntax(str));
                }
            } else {
                break;
            }
        }
        if neg {
            exponent = -exponent;
        }
        // C adds in `int`, where a sum out of range wraps on the processors
        // that PostgreSQL supports. Only a text of more than a gigabyte
        // reaches such a sum.
        dweight = dweight.wrapping_add(exponent as i32);
        dscale = dscale.wrapping_sub(exponent as i32);
        if dscale < 0 {
            dscale = 0;
        }
    }

    // `offset` is the number of decimal zeros before the first digit that
    // make the first digit of base NBASE whole.
    let weight = if dweight >= 0 {
        (dweight + 1 + DEC_DIGITS - 1) / DEC_DIGITS - 1
    } else {
        -((-dweight - 1) / DEC_DIGITS + 1)
    };
    let offset = (weight + 1) * DEC_DIGITS - (dweight + 1);
    let ndigits = (ddigits + offset + DEC_DIGITS - 1) / DEC_DIGITS;

    let mut dest = NumericVar::alloc(ndigits);
    dest.sign = sign;
    dest.weight = weight;
    dest.dscale = dscale;
    let mut i = to_index(DEC_DIGITS - offset);
    for digit in dest.digits_mut() {
        *digit = ((NumericDigit::from(decdigits[i]) * 10 + NumericDigit::from(decdigits[i + 1]))
            * 10
            + NumericDigit::from(decdigits[i + 2]))
            * 10
            + NumericDigit::from(decdigits[i + 3]);
        i += DEC_DIGITS as usize;
    }
    strip_var(&mut dest);
    Ok((dest, cp))
}

/// `set_var_from_non_decimal_integer_str`: parses the integer of the base
/// `base` (2, 8 or 16) at `str[cp..]`, after its sign and its prefix.
/// Returns the value and the index after the number.
pub(super) fn set_var_from_non_decimal_integer_str(
    str: &str,
    mut cp: usize,
    sign: Sign,
    base: i64,
) -> Result<(NumericVar, usize)> {
    let bytes = str.as_bytes();
    let at = |ptr: usize| bytes.get(ptr).copied().unwrap_or(0);
    let digit_value = |byte: u8| -> Option<i64> {
        char::from(byte)
            .to_digit(16)
            .map(i64::from)
            .filter(|&digit| digit < base)
    };
    assert!(matches!(base, 2 | 8 | 16));
    let firstdigit = cp;
    let mut dest = NumericVar::zero(0);

    // The digits are read in groups that fit in an `int64`. `tmp` is the
    // value of the digits of the group and `mul` is `base` to the power of
    // their count.
    let mut tmp: i64 = 0;
    let mut mul: i64 = 1;
    let add_group = |dest: &NumericVar, mul: i64, tmp: i64| -> Result<NumericVar> {
        let product = mul_var(dest, &int64_to_numericvar(mul), 0);
        let sum = add_var(&product, &int64_to_numericvar(tmp));
        // The result overflows when the weight is not an `int16`.
        if sum.weight > NUMERIC_WEIGHT_MAX {
            return Err(value_overflows_numeric_format());
        }
        Ok(sum)
    };
    while at(cp) != 0 {
        if let Some(digit) = digit_value(at(cp)) {
            if mul > i64::MAX / base {
                dest = add_group(&dest, mul, tmp)?;
                tmp = 0;
                mul = 1;
            }
            tmp = tmp * base + digit;
            mul *= base;
            cp += 1;
        } else if at(cp) == b'_' {
            // More digits follow an underscore.
            cp += 1;
            if digit_value(at(cp)).is_none() {
                return Err(invalid_syntax(str));
            }
        } else {
            break;
        }
    }
    // At least one digit.
    if cp == firstdigit {
        return Err(invalid_syntax(str));
    }
    dest = add_group(&dest, mul, tmp)?;
    dest.sign = sign;
    Ok((dest, cp))
}

/// `get_str_from_var_sci`: the text of a finite value in scientific
/// notation, with `rscale` digits after the decimal point of the
/// significand and an exponent of two digits or more.
pub(super) fn get_str_from_var_sci(var: &NumericVar, rscale: i32) -> Result<String> {
    let rscale = max(rscale, 0);

    // The exponent that leaves one digit before the decimal point. Zero has
    // the exponent 0.
    let exponent = if var.ndigits > 0 {
        // The decimal zeros before the first digit lower the exponent.
        (var.weight + 1) * DEC_DIGITS - (DEC_DIGITS - decimal_weight(var.digits()[0]))
    } else {
        0
    };

    // The significand is the value divided by 10 to the power of the
    // exponent, rounded to `rscale` digits.
    let significand = div_var(var, &power_ten_int(exponent), rscale, true, true)?;
    let sig_out = get_str_from_var(&significand);
    Ok(format!("{sig_out}e{exponent:+03}"))
}

/// C's `(int) log10(digit)` for a digit that is not 0: the number of
/// decimal digits of `digit`, minus one. Comparisons give the result that
/// `log10` gives, and do not depend on the mathematical library.
pub(super) fn decimal_weight(digit: NumericDigit) -> i32 {
    assert!(digit > 0);
    match digit {
        1..=9 => 0,
        10..=99 => 1,
        100..=999 => 2,
        _ => 3,
    }
}

/// `numericvar_to_int32`.
pub(super) fn numericvar_to_int32(var: &NumericVar) -> Option<i32> {
    i32::try_from(numericvar_to_int64(var)?).ok()
}

/// `numericvar_to_int64`: the value, rounded to an integer, or None when
/// it is out of the range of `int8`.
pub(super) fn numericvar_to_int64(var: &NumericVar) -> Option<i64> {
    let mut rounded = var.clone();
    round_var(&mut rounded, 0);
    strip_var(&mut rounded);
    let ndigits = rounded.ndigits;
    if ndigits == 0 {
        return Some(0);
    }

    // There are `weight + 1` digits before the decimal point. The digits
    // that `strip_var` removed at the end are zeros of the value.
    let weight = rounded.weight;
    assert!(weight >= 0 && ndigits <= weight + 1);

    // The value is built as a negative number, because the least `int8` has
    // no positive value.
    let digits = rounded.digits();
    let neg = rounded.sign == Sign::Neg;
    let mut val: i64 = -i64::from(digits[0]);
    for i in 1..=weight {
        val = val.checked_mul(i64::from(NBASE))?;
        if i < ndigits {
            val = val.checked_sub(i64::from(digits[i as usize]))?;
        }
    }
    if neg {
        Some(val)
    } else {
        val.checked_neg()
    }
}

/// `numericvar_to_uint64`: the value, rounded to an integer, or None when
/// it is negative or out of the range of 64 bits.
pub(super) fn numericvar_to_uint64(var: &NumericVar) -> Option<u64> {
    let mut rounded = var.clone();
    round_var(&mut rounded, 0);
    strip_var(&mut rounded);
    let ndigits = rounded.ndigits;
    if ndigits == 0 {
        return Some(0);
    }
    if rounded.sign == Sign::Neg {
        return None;
    }
    let weight = rounded.weight;
    assert!(weight >= 0 && ndigits <= weight + 1);

    let digits = rounded.digits();
    let mut val = digits[0] as u64;
    for i in 1..=weight {
        val = val.checked_mul(NBASE as u64)?;
        if i < ndigits {
            val = val.checked_add(digits[i as usize] as u64)?;
        }
    }
    Some(val)
}

/// `int64_to_numericvar`.
pub(super) fn int64_to_numericvar(val: i64) -> NumericVar {
    uint128_to_numericvar(u128::from(val.unsigned_abs()), val < 0)
}

/// `int128_to_numericvar`.
pub(super) fn int128_to_numericvar(val: i128) -> NumericVar {
    uint128_to_numericvar(val.unsigned_abs(), val < 0)
}

/// The body of `int64_to_numericvar` and of `int128_to_numericvar`, which
/// are one text for two widths.
fn uint128_to_numericvar(mut uval: u128, neg: bool) -> NumericVar {
    // 128 bits need at most 39 decimal digits.
    let mut reversed: [NumericDigit; 10] = [0; 10];
    let mut ndigits = 0;
    while uval != 0 {
        let newuval = uval / NBASE as u128;
        reversed[ndigits] = (uval - newuval * NBASE as u128) as NumericDigit;
        ndigits += 1;
        uval = newuval;
    }
    let mut var = NumericVar::alloc(ndigits as i32);
    for (digit, &source) in var
        .digits_mut()
        .iter_mut()
        .zip(reversed[..ndigits].iter().rev())
    {
        *digit = source;
    }
    var.weight = if ndigits == 0 { 0 } else { ndigits as i32 - 1 };
    var.sign = if neg { Sign::Neg } else { Sign::Pos };
    var
}

/// `numericvar_to_double_no_overflow`: the `float8` nearest to a finite
/// value, or an infinity when the value is out of range.
pub(super) fn numericvar_to_double_no_overflow(var: &NumericVar) -> f64 {
    // C's `strtod` and Rust's parser both give the `float8` nearest to the
    // decimal number, and an infinity for a number out of range.
    get_str_from_var(var)
        .parse()
        .expect("a decimal number is the text of a float")
}

/// `get_str_from_var`: the decimal text of a finite value, with `dscale`
/// digits after the decimal point.
pub(super) fn get_str_from_var(var: &NumericVar) -> String {
    let dscale = var.dscale;
    let digits = var.digits();
    let before = max((var.weight + 1) * DEC_DIGITS, 1);
    let mut str: Vec<u8> = Vec::with_capacity(to_index(before + dscale + DEC_DIGITS + 2));

    if var.sign == Sign::Neg {
        str.push(b'-');
    }

    // The digits before the decimal point.
    let mut d: i32;
    if var.weight < 0 {
        d = var.weight + 1;
        str.push(b'0');
    } else {
        d = 0;
        while d <= var.weight {
            let mut dig = if d < var.ndigits {
                digits[d as usize]
            } else {
                0
            };
            // The first digit has no decimal zeros before it.
            let mut putit = d > 0;
            for pow10 in [1000, 100, 10] {
                let d1 = dig / pow10;
                dig -= d1 * pow10;
                putit |= d1 > 0;
                if putit {
                    str.push(d1 as u8 + b'0');
                }
            }
            str.push(dig as u8 + b'0');
            d += 1;
        }
    }

    // The decimal point and the digits after it: a multiple of DEC_DIGITS
    // digits, cut to `dscale` digits.
    if dscale > 0 {
        str.push(b'.');
        let end = str.len() + dscale as usize;
        let mut i = 0;
        while i < dscale {
            let mut dig = if d >= 0 && d < var.ndigits {
                digits[d as usize]
            } else {
                0
            };
            for pow10 in [1000, 100, 10] {
                let d1 = dig / pow10;
                dig -= d1 * pow10;
                str.push(d1 as u8 + b'0');
            }
            str.push(dig as u8 + b'0');
            d += 1;
            i += DEC_DIGITS;
        }
        str.truncate(end);
    }
    String::from_utf8(str).expect("digits are ASCII")
}

/// `cmp_var`: compares two finite values whose zeros are stripped. The
/// result is -1, 0 or 1.
pub(super) fn cmp_var(var1: &NumericVar, var2: &NumericVar) -> i32 {
    cmp_var_common(
        var1.digits(),
        var1.weight,
        var1.sign,
        var2.digits(),
        var2.weight,
        var2.sign,
    )
}

/// `cmp_var_common`.
pub(super) fn cmp_var_common(
    var1digits: impl Digits,
    var1weight: i32,
    var1sign: Sign,
    var2digits: impl Digits,
    var2weight: i32,
    var2sign: Sign,
) -> i32 {
    if var1digits.ndigits() == 0 {
        if var2digits.ndigits() == 0 {
            return 0;
        }
        if var2sign == Sign::Neg {
            return 1;
        }
        return -1;
    }
    if var2digits.ndigits() == 0 {
        if var1sign == Sign::Pos {
            return 1;
        }
        return -1;
    }
    if var1sign == Sign::Pos {
        if var2sign == Sign::Neg {
            return 1;
        }
        return cmp_abs_common(var1digits, var1weight, var2digits, var2weight);
    }
    if var2sign == Sign::Pos {
        return -1;
    }
    cmp_abs_common(var2digits, var2weight, var1digits, var1weight)
}

/// The digits of a finite numeric, in a `NumericVar` or in the stored form.
pub(super) trait Digits: Copy {
    fn ndigits(self) -> usize;
    fn digit(self, i: usize) -> NumericDigit;
}

impl Digits for &[NumericDigit] {
    fn ndigits(self) -> usize {
        self.len()
    }

    fn digit(self, i: usize) -> NumericDigit {
        self[i]
    }
}

/// `select_div_scale`: the scale of the result of a division. It gives at
/// least [NUMERIC_MIN_SIG_DIGITS] significant digits, and is not less than
/// the display scale of an operand.
pub(super) fn select_div_scale(var1: &NumericVar, var2: &NumericVar) -> i32 {
    // The weight and the first digit of each operand without the zeros
    // before its digits. Both are 0 for the value zero.
    let first = |var: &NumericVar| -> (i32, NumericDigit) {
        for (i, &digit) in var.digits().iter().enumerate() {
            if digit != 0 {
                return (var.weight - i as i32, digit);
            }
        }
        (0, 0)
    };
    let (weight1, firstdigit1) = first(var1);
    let (weight2, firstdigit2) = first(var2);

    // An estimate of the weight of the quotient. When the first digits are
    // equal, it takes `var1` to be less than `var2`.
    let mut qweight = weight1 - weight2;
    if firstdigit1 <= firstdigit2 {
        qweight -= 1;
    }

    let mut rscale = NUMERIC_MIN_SIG_DIGITS - qweight * DEC_DIGITS;
    rscale = max(rscale, var1.dscale);
    rscale = max(rscale, var2.dscale);
    rscale = max(rscale, NUMERIC_MIN_DISPLAY_SCALE);
    rscale = min(rscale, NUMERIC_MAX_DISPLAY_SCALE);
    rscale
}

/// `mod_var`: mod(x, y) = x - trunc(x / y) * y.
pub(super) fn mod_var(var1: &NumericVar, var2: &NumericVar) -> Result<NumericVar> {
    let tmp = div_var(var1, var2, 0, false, true)?;
    let tmp = mul_var(var2, &tmp, var2.dscale);
    Ok(sub_var(var1, &tmp))
}

/// `div_mod_var`: the integer quotient, truncated toward zero, and the
/// remainder, which has the display scale of `var2`.
pub(super) fn div_mod_var(
    var1: &NumericVar,
    var2: &NumericVar,
) -> Result<(NumericVar, NumericVar)> {
    // The approximate quotient can be off by a little. It is corrected
    // below.
    let mut q = div_var(var1, var2, 0, false, false)?;
    let mut r = mul_var(var2, &q, var2.dscale);
    r = sub_var(var1, &r);

    // The remainder has the sign of `var1`, and its absolute value is less
    // than the absolute value of `var2`.
    while r.ndigits != 0 && r.sign != var1.sign {
        // The absolute value of the quotient is too large.
        if var1.sign == var2.sign {
            q = sub_var(&q, &CONST_ONE);
            r = add_var(&r, var2);
        } else {
            q = add_var(&q, &CONST_ONE);
            r = sub_var(&r, var2);
        }
    }
    while cmp_abs(&r, var2) >= 0 {
        // The absolute value of the quotient is too small.
        if var1.sign == var2.sign {
            q = add_var(&q, &CONST_ONE);
            r = sub_var(&r, var2);
        } else {
            q = sub_var(&q, &CONST_ONE);
            r = add_var(&r, var2);
        }
    }
    Ok((q, r))
}

/// `add_var`: the sum, with the signs of the operands.
pub(super) fn add_var(var1: &NumericVar, var2: &NumericVar) -> NumericVar {
    if var1.sign == var2.sign {
        // Both positive or both negative: the sum of the absolute values,
        // with that sign.
        let mut result = add_abs(var1, var2);
        result.sign = var1.sign;
        result
    } else {
        // The signs differ: the difference of the absolute values, with the
        // sign of the larger one.
        sub_abs_signed(var1, var2, var1.sign)
    }
}

/// `sub_var`: the difference, with the signs of the operands.
pub(super) fn sub_var(var1: &NumericVar, var2: &NumericVar) -> NumericVar {
    if var1.sign != var2.sign {
        let mut result = add_abs(var1, var2);
        result.sign = var1.sign;
        result
    } else {
        sub_abs_signed(var1, var2, var1.sign)
    }
}

/// The branches of `add_var` and of `sub_var` that subtract the absolute
/// values: `sign1` times (abs(var1) - abs(var2)).
fn sub_abs_signed(var1: &NumericVar, var2: &NumericVar, sign1: Sign) -> NumericVar {
    assert!(matches!(sign1, Sign::Pos | Sign::Neg));
    let opposite = if sign1 == Sign::Pos {
        Sign::Neg
    } else {
        Sign::Pos
    };
    match cmp_abs(var1, var2) {
        0 => NumericVar::zero(max(var1.dscale, var2.dscale)),
        1 => {
            let mut result = sub_abs(var1, var2);
            result.sign = sign1;
            result
        }
        _ => {
            let mut result = sub_abs(var2, var1);
            result.sign = opposite;
            result
        }
    }
}

/// `mul_var`: the product, rounded to no more than `rscale` digits after
/// the decimal point.
pub(super) fn mul_var(var1: &NumericVar, var2: &NumericVar, rscale: i32) -> NumericVar {
    // `var1` is the shorter number: the outer loop is the slow one.
    let (var1, var2) = if var1.ndigits > var2.ndigits {
        (var2, var1)
    } else {
        (var1, var2)
    };
    let var1ndigits = var1.ndigits;
    let var2ndigits = var2.ndigits;
    let var1digits = var1.digits();
    let var2digits = var2.digits();

    if var1ndigits == 0 {
        // One operand or both are zero.
        return NumericVar::zero(rscale);
    }

    // The exact product of a number of 1 to 6 digits has a faster
    // algorithm.
    if var1ndigits <= 6 && rscale == var1.dscale + var2.dscale {
        return mul_var_short(var1, var2);
    }

    let res_sign = if var1.sign == var2.sign {
        Sign::Pos
    } else {
        Sign::Neg
    };

    // The number of digits to compute and the largest possible weight. When
    // the exact product has more than `rscale` digits after the decimal
    // point, the digits of the operands that only add to the right of
    // MUL_GUARD_DIGITS guard digits are ignored.
    //
    // The arithmetic is in base NBASE^2: the digits are taken in pairs.
    let mut var1ndigitpairs = (var1ndigits + 1) / 2;
    let mut var2ndigitpairs = (var2ndigits + 1) / 2;
    // The digits of the exact product.
    let mut res_ndigits = var1ndigits + var2ndigits;
    // The pairs of the exact product, with one digit more or two.
    let mut res_ndigitpairs = res_ndigits / 2 + 1;
    // The offset that puts the product at the end of `dig`.
    let pair_offset = res_ndigitpairs - var1ndigitpairs - var2ndigitpairs + 1;
    // An operand with an odd number of digits is shifted up below.
    let res_weight = var1.weight + var2.weight + 1 + 2 * res_ndigitpairs
        - res_ndigits
        - (var1ndigits & 1)
        - (var2ndigits & 1);
    let maxdigits = res_weight + 1 + (rscale + DEC_DIGITS - 1) / DEC_DIGITS + MUL_GUARD_DIGITS;
    let maxdigitpairs = maxdigits / 2 + 1;
    res_ndigitpairs = min(res_ndigitpairs, maxdigitpairs);
    res_ndigits = 2 * res_ndigitpairs;

    // Pair i1 of `var1` times pair i2 of `var2` goes to pair
    // i1 + i2 + pair_offset of `dig`. The pairs with an index of
    // res_ndigitpairs - pair_offset or more add nothing.
    if res_ndigitpairs <= pair_offset {
        return NumericVar::zero(rscale);
    }
    var1ndigitpairs = min(var1ndigitpairs, res_ndigitpairs - pair_offset);
    var2ndigitpairs = min(var2ndigitpairs, res_ndigitpairs - pair_offset);
    let res_ndigitpairs = to_index(res_ndigitpairs);
    let pair_offset = to_index(pair_offset);
    let var1ndigitpairs = to_index(var1ndigitpairs);
    let var2ndigitpairs = to_index(var2ndigitpairs);

    // `dig` holds sums of products without their carries. `maxdig` is the
    // largest possible value of an entry, divided by NBASE^2 - 1. The
    // carries are propagated before an entry can overflow.
    let mut dig: Vec<u64> = vec![0; res_ndigitpairs];
    let pair = |digits: &[NumericDigit], i: usize| -> u32 {
        let high = digits[2 * i] as u32 * NBASE as u32;
        match digits.get(2 * i + 1) {
            Some(&low) => high + low as u32,
            // The last pair of an odd number of digits is shifted up.
            None => high,
        }
    };
    let var2digitpairs: Vec<u32> = (0..var2ndigitpairs)
        .map(|i2| pair(var2digits, i2))
        .collect();

    // The least significant pair of `var1` that adds to the result sets
    // the entries. The other pairs add to them.
    let mut i1 = var1ndigitpairs - 1;
    let mut var1digitpair = pair(var1digits, i1);
    let mut maxdig = u64::from(var1digitpair);
    let i2limit = min(var2ndigitpairs, res_ndigitpairs - i1 - pair_offset);
    for i2 in 0..i2limit {
        dig[i1 + pair_offset + i2] = u64::from(var1digitpair) * u64::from(var2digitpairs[i2]);
    }

    while i1 > 0 {
        i1 -= 1;
        var1digitpair = pair(var1digits, i1);
        if var1digitpair == 0 {
            continue;
        }

        maxdig += u64::from(var1digitpair);
        if maxdig > (u64::MAX - u64::MAX / NBASE_SQR as u64) / (NBASE_SQR as u64 - 1) {
            // Propagate the carries, to base NBASE^2.
            let mut carry: u64 = 0;
            for entry in dig.iter_mut().rev() {
                let mut newdig = *entry + carry;
                if newdig >= NBASE_SQR as u64 {
                    carry = newdig / NBASE_SQR as u64;
                    newdig -= carry * NBASE_SQR as u64;
                } else {
                    carry = 0;
                }
                *entry = newdig;
            }
            assert_eq!(carry, 0);
            maxdig = 1 + u64::from(var1digitpair);
        }

        let i2limit = min(var2ndigitpairs, res_ndigitpairs - i1 - pair_offset);
        for i2 in 0..i2limit {
            dig[i1 + pair_offset + i2] += u64::from(var1digitpair) * u64::from(var2digitpairs[i2]);
        }
    }

    // The last propagation of carries gives the digits of base NBASE, at
    // full precision with the guard digits.
    let mut result = NumericVar::alloc(res_ndigits);
    let res_digits = result.digits_mut();
    let mut carry: u64 = 0;
    for i in (0..res_ndigitpairs).rev() {
        let mut newdig = dig[i] + carry;
        if newdig >= NBASE_SQR as u64 {
            carry = newdig / NBASE_SQR as u64;
            newdig -= carry * NBASE_SQR as u64;
        } else {
            carry = 0;
        }
        res_digits[2 * i + 1] = (newdig as u32 % NBASE as u32) as NumericDigit;
        res_digits[2 * i] = (newdig as u32 / NBASE as u32) as NumericDigit;
    }
    assert_eq!(carry, 0);

    result.weight = res_weight;
    result.sign = res_sign;
    round_var(&mut result, rscale);
    strip_var(&mut result);
    result
}

/// `mul_var_short`: the exact product, when `var1` has 1 to 6 digits and
/// `var2` has at least as many.
///
/// The C function has one unrolled loop for each count of digits of `var1`.
/// This is the same sum of products for each digit of the result, in one
/// loop.
fn mul_var_short(var1: &NumericVar, var2: &NumericVar) -> NumericVar {
    let var1digits = var1.digits();
    let var2digits = var2.digits();
    let var1ndigits = var1digits.len();
    let var2ndigits = var2digits.len();
    assert!((1..=6).contains(&var1ndigits));
    assert!(var2ndigits >= var1ndigits);

    // The weight is right when the product has no zero digit before it.
    // `strip_var` corrects it.
    let res_sign = if var1.sign == var2.sign {
        Sign::Pos
    } else {
        Sign::Neg
    };
    let res_weight = var1.weight + var2.weight + 1;
    let res_ndigits = var1ndigits + var2ndigits;
    let mut result = NumericVar::alloc(res_ndigits as i32);
    let res_digits = result.digits_mut();

    // Digit i of the result is the sum of the products of digit i1 of
    // `var1` and digit i2 of `var2` with i = i1 + i2 + 1, plus the carry.
    // Six products and a carry fit in 32 bits.
    let mut carry: u32 = 0;
    for i in (1..res_ndigits).rev() {
        let mut term = carry;
        let first = (i - 1).saturating_sub(var2ndigits - 1);
        let last = min(i - 1, var1ndigits - 1);
        for i1 in first..=last {
            term += var1digits[i1] as u32 * var2digits[i - 1 - i1] as u32;
        }
        res_digits[i] = (term % NBASE as u32) as NumericDigit;
        carry = term / NBASE as u32;
    }
    res_digits[0] = carry as NumericDigit;

    result.weight = res_weight;
    result.sign = res_sign;
    result.dscale = var1.dscale + var2.dscale;
    strip_var(&mut result);
    result
}

/// `div_var`: the quotient `var1 / var2` to `rscale` digits after the
/// decimal point, rounded at that digit when `round`, otherwise truncated
/// toward zero.
///
/// When `exact` is false, the quotient is computed to `rscale` plus
/// DIV_GUARD_DIGITS digits and the digits of the operands to the right of
/// that are ignored. Its last digit can then be off by one.
pub(super) fn div_var(
    var1: &NumericVar,
    var2: &NumericVar,
    rscale: i32,
    round: bool,
    mut exact: bool,
) -> Result<NumericVar> {
    let var1ndigits = var1.ndigits;
    let var2ndigits = var2.ndigits;
    let var1digits = var1.digits();
    let var2digits = var2.digits();

    // The divisor has no zero before its digits.
    if var2ndigits == 0 || var2digits[0] == 0 {
        return Err(division_by_zero());
    }

    // A divisor of one or two digits has a fast short division, and one of
    // three or four digits has the same with 128 bits.
    if var2ndigits <= 2 {
        let mut idivisor = i32::from(var2digits[0]);
        let mut idivisor_weight = var2.weight;
        if var2ndigits == 2 {
            idivisor = idivisor * NBASE + i32::from(var2digits[1]);
            idivisor_weight -= 1;
        }
        if var2.sign == Sign::Neg {
            idivisor = -idivisor;
        }
        return div_var_int(var1, idivisor, idivisor_weight, rscale, round);
    }
    if var2ndigits <= 4 {
        let mut idivisor = i64::from(var2digits[0]);
        let mut idivisor_weight = var2.weight;
        for &digit in &var2digits[1..] {
            idivisor = idivisor * i64::from(NBASE) + i64::from(digit);
            idivisor_weight -= 1;
        }
        if var2.sign == Sign::Neg {
            idivisor = -idivisor;
        }
        return div_var_int64(var1, idivisor, idivisor_weight, rscale, round);
    }

    // Otherwise, the full long division.
    if var1ndigits == 0 {
        return Ok(NumericVar::zero(rscale));
    }

    // The approximate computation is faster only for a long divisor.
    if var2ndigits <= 2 * (DIV_GUARD_DIGITS + 2) {
        exact = true;
    }

    // The weight is right when the quotient has no zero digit before it.
    // `strip_var` corrects it.
    let res_sign = if var1.sign == var2.sign {
        Sign::Pos
    } else {
        Sign::Neg
    };
    let res_weight = var1.weight - var2.weight + 1;
    // The number of accurate digits to produce, at least 1.
    let mut res_ndigits = res_weight + 1 + (rscale + DEC_DIGITS - 1) / DEC_DIGITS;
    res_ndigits = max(res_ndigits, 1);
    // One more digit for a correct rounding.
    if round {
        res_ndigits += 1;
    }
    // Guard digits for the error of the approximate computation.
    if !exact {
        res_ndigits += DIV_GUARD_DIGITS;
    }

    // The arithmetic is in base NBASE^2: the digits are taken in pairs.
    let mut var1ndigitpairs = (var1ndigits + 1) / 2;
    let mut var2ndigitpairs = (var2ndigits + 1) / 2;
    let res_ndigitpairs = (res_ndigits + 1) / 2;
    res_ndigits = 2 * res_ndigitpairs;

    // The exact computation needs res_ndigitpairs + var2ndigitpairs pairs
    // of the dividend, and the approximate one res_ndigitpairs pairs. More
    // digits of the operands are ignored.
    let div_ndigitpairs;
    if exact {
        div_ndigitpairs = res_ndigitpairs + var2ndigitpairs;
        var1ndigitpairs = min(var1ndigitpairs, div_ndigitpairs);
    } else {
        div_ndigitpairs = res_ndigitpairs;
        var1ndigitpairs = min(var1ndigitpairs, div_ndigitpairs);
        var2ndigitpairs = min(var2ndigitpairs, div_ndigitpairs);
    }
    let res_ndigitpairs = to_index(res_ndigitpairs);
    let div_ndigitpairs = to_index(div_ndigitpairs);
    let var1ndigitpairs = to_index(var1ndigitpairs);
    let var2ndigitpairs = to_index(var2ndigitpairs);

    // One more entry of the dividend, which is 0, lets the main loop read
    // and write entry qi + 1 in the approximate case.
    let pair = |digits: &[NumericDigit], i: usize| -> i32 {
        let high = i32::from(digits[2 * i]) * NBASE;
        match digits.get(2 * i + 1) {
            Some(&low) => high + i32::from(low),
            None => high,
        }
    };
    let mut dividend: Vec<i64> = vec![0; div_ndigitpairs + 1];
    for (i, entry) in dividend[..var1ndigitpairs].iter_mut().enumerate() {
        *entry = i64::from(pair(var1digits, i));
    }
    let divisor: Vec<i32> = (0..var2ndigitpairs).map(|i| pair(var2digits, i)).collect();

    // Each digit of the quotient is estimated in floating point from the
    // first two entries of the dividend and of the divisor. The estimate
    // is not off by more than one.
    let mut fdivisor = f64::from(divisor[0]) * f64::from(NBASE_SQR);
    if var2ndigitpairs > 1 {
        fdivisor += f64::from(divisor[1]);
    }
    let fdivisorinverse = 1.0 / fdivisor;
    let estimate = |dividend: &[i64], qi: usize| -> i32 {
        let mut fdividend = dividend[qi] as f64 * f64::from(NBASE_SQR);
        fdividend += dividend[qi + 1] as f64;
        let fquotient = fdividend * fdivisorinverse;
        // Truncate toward minus infinity.
        if fquotient >= 0.0 {
            fquotient as i32
        } else {
            fquotient as i32 - 1
        }
    };

    // `maxdiv` is the largest possible absolute value of an entry of the
    // dividend after entry qi, divided by NBASE^2 - 1. The carries are
    // propagated before an entry can overflow.
    let mut maxdiv: i64 = 1;
    let nbase_sqr = i64::from(NBASE_SQR);

    // Each turn computes the digit of the quotient that goes in entry qi.
    for qi in 0..res_ndigitpairs {
        let mut qdigit = estimate(&dividend, qi);

        if qdigit != 0 {
            maxdiv += i64::from(qdigit.abs());
            if maxdiv > (i64::MAX - i64::MAX / nbase_sqr - 1) / (nbase_sqr - 1) {
                // Propagate the carries of the entries that the earlier
                // turns changed.
                let mut carry: i64 = 0;
                let top = min(qi + var2ndigitpairs, div_ndigitpairs + 1);
                // C's loop is from min(qi + var2ndigitpairs - 2,
                // div_ndigitpairs - 1) down to qi + 1.
                for i in (qi + 1..top.saturating_sub(1)).rev() {
                    let mut newdig = dividend[i] + carry;
                    if newdig < 0 {
                        carry = -((-newdig - 1) / nbase_sqr) - 1;
                        newdig -= carry * nbase_sqr;
                    } else if newdig >= nbase_sqr {
                        carry = newdig / nbase_sqr;
                        newdig -= carry * nbase_sqr;
                    } else {
                        carry = 0;
                    }
                    dividend[i] = newdig;
                }
                dividend[qi] += carry;

                // Every entry but entry qi is now in 0..NBASE^2.
                maxdiv = 1;

                // The carries can have changed the first two entries.
                qdigit = estimate(&dividend, qi);
                maxdiv += i64::from(qdigit.abs());
            }

            // Subtract the multiple of the divisor.
            if qdigit != 0 {
                let istop = min(var2ndigitpairs, div_ndigitpairs - qi);
                for i in 0..istop {
                    dividend[qi + i] -= i64::from(qdigit) * i64::from(divisor[i]);
                }
            }
        }

        // Entry qi can still be nonzero. It is folded into the next entry.
        // The product can overflow. The sum then overflows back, so the
        // result is right.
        dividend[qi + 1] = dividend[qi + 1].wrapping_add(dividend[qi].wrapping_mul(nbase_sqr));
        dividend[qi] = i64::from(qdigit);
    }

    // For an exact result, the remainder corrects the quotient. The
    // remainder is in the dividend after the digits of the quotient, in
    // var2ndigitpairs - 1 entries. It moves down by one entry while its
    // carries are propagated.
    if exact {
        let qi = res_ndigitpairs;
        let mut carry: i64 = 0;
        for i in (0..var2ndigitpairs - 1).rev() {
            let mut newdig = dividend[qi + i] + carry;
            if newdig < 0 {
                carry = -((-newdig - 1) / nbase_sqr) - 1;
                newdig -= carry * nbase_sqr;
            } else if newdig >= nbase_sqr {
                carry = newdig / nbase_sqr;
                newdig -= carry * nbase_sqr;
            } else {
                carry = 0;
            }
            dividend[qi + i + 1] = newdig;
        }
        dividend[qi] = carry;

        if dividend[qi] < 0 {
            // The quotient is too large. Lower it by one and add the
            // divisor to the remainder until the remainder is not negative.
            loop {
                let mut carry: i64 = 0;
                for i in (1..var2ndigitpairs).rev() {
                    let newdig = dividend[qi + i] + i64::from(divisor[i]) + carry;
                    if newdig >= nbase_sqr {
                        dividend[qi + i] = newdig - nbase_sqr;
                        carry = 1;
                    } else {
                        dividend[qi + i] = newdig;
                        carry = 0;
                    }
                }
                dividend[qi] += i64::from(divisor[0]) + carry;
                // The carries of the quotient are propagated later.
                dividend[qi - 1] -= 1;
                if dividend[qi] >= 0 {
                    break;
                }
            }
        } else {
            // The quotient is too small while the remainder is not less
            // than the divisor.
            loop {
                let mut less = false;
                for i in 0..var2ndigitpairs {
                    if dividend[qi + i] < i64::from(divisor[i]) {
                        less = true;
                        break;
                    }
                    if dividend[qi + i] > i64::from(divisor[i]) {
                        break;
                    }
                }
                if less {
                    break;
                }
                let mut carry: i64 = 0;
                for i in (1..var2ndigitpairs).rev() {
                    let newdig = dividend[qi + i] - i64::from(divisor[i]) + carry;
                    if newdig < 0 {
                        dividend[qi + i] = newdig + nbase_sqr;
                        carry = -1;
                    } else {
                        dividend[qi + i] = newdig;
                        carry = 0;
                    }
                }
                dividend[qi] = dividend[qi] - i64::from(divisor[0]) + carry;
                dividend[qi - 1] += 1;
            }
        }
    }

    // The digits of the quotient were estimates, so some can be out of
    // range. The last propagation of carries gives the digits of base
    // NBASE, at full precision with the guard digits.
    let mut result = NumericVar::alloc(res_ndigits);
    let res_digits = result.digits_mut();
    let mut carry: i64 = 0;
    for i in (0..res_ndigitpairs).rev() {
        let mut newdig = dividend[i] + carry;
        if newdig < 0 {
            carry = -((-newdig - 1) / nbase_sqr) - 1;
            newdig -= carry * nbase_sqr;
        } else if newdig >= nbase_sqr {
            carry = newdig / nbase_sqr;
            newdig -= carry * nbase_sqr;
        } else {
            carry = 0;
        }
        res_digits[2 * i + 1] = (newdig as u32 % NBASE as u32) as NumericDigit;
        res_digits[2 * i] = (newdig as u32 / NBASE as u32) as NumericDigit;
    }
    assert_eq!(carry, 0);

    result.weight = res_weight;
    result.sign = res_sign;
    if round {
        round_var(&mut result, rscale);
    } else {
        trunc_var(&mut result, rscale);
    }
    strip_var(&mut result);
    Ok(result)
}

/// A count or an index that C holds in an `int` and that is not negative.
fn to_index(value: i32) -> usize {
    usize::try_from(value).expect("a count is not negative")
}

/// `div_var_int`: the quotient of `var` and `ival` times NBASE to the
/// power of `ival_weight`.
pub(super) fn div_var_int(
    var: &NumericVar,
    ival: i32,
    ival_weight: i32,
    rscale: i32,
    round: bool,
) -> Result<NumericVar> {
    div_var_int64(var, i64::from(ival), ival_weight, rscale, round)
}

/// `div_var_int64`: [div_var_int] for a divisor of 64 bits.
///
/// The two C functions are one text for two widths of the divisor. The
/// width of the carry does not change a digit of the quotient.
fn div_var_int64(
    var: &NumericVar,
    ival: i64,
    ival_weight: i32,
    rscale: i32,
    round: bool,
) -> Result<NumericVar> {
    let var_digits = var.digits();

    if ival == 0 {
        return Err(division_by_zero());
    }
    if var_digits.is_empty() {
        return Ok(NumericVar::zero(rscale));
    }

    // The weight is right when the quotient has no zero digit before it.
    // `strip_var` corrects it.
    let res_sign = if (var.sign == Sign::Pos) == (ival > 0) {
        Sign::Pos
    } else {
        Sign::Neg
    };
    let res_weight = var.weight - ival_weight;
    // The number of accurate digits to produce, at least 1.
    let mut res_ndigits = res_weight + 1 + (rscale + DEC_DIGITS - 1) / DEC_DIGITS;
    res_ndigits = max(res_ndigits, 1);
    // One more digit for a correct rounding.
    if round {
        res_ndigits += 1;
    }
    let mut result = NumericVar::alloc(res_ndigits);
    let res_digits = result.digits_mut();

    // The short division of Knuth volume 2, section 4.3.1, exercise 16,
    // with a divisor that can be more than the base. The carry is at most
    // divisor * NBASE - 1.
    let divisor = ival.unsigned_abs();
    let source = |i: usize| var_digits.get(i).map_or(0, |&digit| digit as u64);
    if divisor <= u64::MAX / NBASE as u64 {
        let mut carry: u64 = 0;
        for (i, digit) in res_digits.iter_mut().enumerate() {
            carry = carry * NBASE as u64 + source(i);
            *digit = (carry / divisor) as NumericDigit;
            carry %= divisor;
        }
    } else {
        let divisor = u128::from(divisor);
        let mut carry: u128 = 0;
        for (i, digit) in res_digits.iter_mut().enumerate() {
            carry = carry * NBASE as u128 + u128::from(source(i));
            *digit = (carry / divisor) as NumericDigit;
            carry %= divisor;
        }
    }

    result.weight = res_weight;
    result.sign = res_sign;
    if round {
        round_var(&mut result, rscale);
    } else {
        trunc_var(&mut result, rscale);
    }
    strip_var(&mut result);
    Ok(result)
}

/// `power_ten_int`: 10 to the power of `exp`, with no test for overflow
/// and no rounding.
fn power_ten_int(mut exp: i32) -> NumericVar {
    let mut result = NumericVar::from_digits(&[1], 0, Sign::Pos, 0);
    // The scale that holds the result exactly.
    result.dscale = if exp < 0 { -exp } else { 0 };
    result.weight = if exp >= 0 {
        exp / DEC_DIGITS
    } else {
        (exp + 1) / DEC_DIGITS - 1
    };
    exp -= result.weight * DEC_DIGITS;
    while exp > 0 {
        result.digits_mut()[0] *= 10;
        exp -= 1;
    }
    result
}

/// `cmp_abs`: compares the absolute values. The result is -1, 0 or 1.
pub(super) fn cmp_abs(var1: &NumericVar, var2: &NumericVar) -> i32 {
    cmp_abs_common(var1.digits(), var1.weight, var2.digits(), var2.weight)
}

/// `cmp_abs_common`.
fn cmp_abs_common(
    var1digits: impl Digits,
    mut var1weight: i32,
    var2digits: impl Digits,
    mut var2weight: i32,
) -> i32 {
    let var1ndigits = var1digits.ndigits();
    let var2ndigits = var2digits.ndigits();
    let mut i1 = 0;
    let mut i2 = 0;

    // The digits before the first digit that both have.
    while var1weight > var2weight && i1 < var1ndigits {
        if var1digits.digit(i1) != 0 {
            return 1;
        }
        i1 += 1;
        var1weight -= 1;
    }
    while var2weight > var1weight && i2 < var2ndigits {
        if var2digits.digit(i2) != 0 {
            return -1;
        }
        i2 += 1;
        var2weight -= 1;
    }

    // Here the weights are equal, or one side has no more digits.
    if var1weight == var2weight {
        while i1 < var1ndigits && i2 < var2ndigits {
            let stat = var1digits.digit(i1) - var2digits.digit(i2);
            i1 += 1;
            i2 += 1;
            if stat != 0 {
                return if stat > 0 { 1 } else { -1 };
            }
        }
    }

    // One side has no more digits. A nonzero digit that is left makes its
    // side the larger one.
    while i1 < var1ndigits {
        if var1digits.digit(i1) != 0 {
            return 1;
        }
        i1 += 1;
    }
    while i2 < var2ndigits {
        if var2digits.digit(i2) != 0 {
            return -1;
        }
        i2 += 1;
    }
    0
}

/// `add_abs`: the sum of the absolute values. The sign of the result is
/// positive.
fn add_abs(var1: &NumericVar, var2: &NumericVar) -> NumericVar {
    let var1ndigits = var1.ndigits;
    let var2ndigits = var2.ndigits;
    let var1digits = var1.digits();
    let var2digits = var2.digits();

    let res_weight = max(var1.weight, var2.weight) + 1;
    let res_dscale = max(var1.dscale, var2.dscale);
    // The scales here are in digits of base NBASE.
    let rscale1 = var1.ndigits - var1.weight - 1;
    let rscale2 = var2.ndigits - var2.weight - 1;
    let res_rscale = max(rscale1, rscale2);
    let mut res_ndigits = res_rscale + res_weight + 1;
    if res_ndigits <= 0 {
        res_ndigits = 1;
    }
    let mut result = NumericVar::alloc(res_ndigits);
    let res_digits = result.digits_mut();

    let mut i1 = res_rscale + var1.weight + 1;
    let mut i2 = res_rscale + var2.weight + 1;
    let mut carry: i32 = 0;
    for digit in res_digits.iter_mut().rev() {
        i1 -= 1;
        i2 -= 1;
        if i1 >= 0 && i1 < var1ndigits {
            carry += i32::from(var1digits[i1 as usize]);
        }
        if i2 >= 0 && i2 < var2ndigits {
            carry += i32::from(var2digits[i2 as usize]);
        }
        if carry >= NBASE {
            *digit = (carry - NBASE) as NumericDigit;
            carry = 1;
        } else {
            *digit = carry as NumericDigit;
            carry = 0;
        }
    }
    assert_eq!(carry, 0);

    result.weight = res_weight;
    result.dscale = res_dscale;
    strip_var(&mut result);
    result
}

/// `sub_abs`: abs(var1) - abs(var2). abs(var1) is not less than abs(var2).
/// The sign of the result is positive.
fn sub_abs(var1: &NumericVar, var2: &NumericVar) -> NumericVar {
    let var1ndigits = var1.ndigits;
    let var2ndigits = var2.ndigits;
    let var1digits = var1.digits();
    let var2digits = var2.digits();

    let res_weight = var1.weight;
    let res_dscale = max(var1.dscale, var2.dscale);
    // The scales here are in digits of base NBASE.
    let rscale1 = var1.ndigits - var1.weight - 1;
    let rscale2 = var2.ndigits - var2.weight - 1;
    let res_rscale = max(rscale1, rscale2);
    let mut res_ndigits = res_rscale + res_weight + 1;
    if res_ndigits <= 0 {
        res_ndigits = 1;
    }
    let mut result = NumericVar::alloc(res_ndigits);
    let res_digits = result.digits_mut();

    let mut i1 = res_rscale + var1.weight + 1;
    let mut i2 = res_rscale + var2.weight + 1;
    let mut borrow: i32 = 0;
    for digit in res_digits.iter_mut().rev() {
        i1 -= 1;
        i2 -= 1;
        if i1 >= 0 && i1 < var1ndigits {
            borrow += i32::from(var1digits[i1 as usize]);
        }
        if i2 >= 0 && i2 < var2ndigits {
            borrow -= i32::from(var2digits[i2 as usize]);
        }
        if borrow < 0 {
            *digit = (borrow + NBASE) as NumericDigit;
            borrow = -1;
        } else {
            *digit = borrow as NumericDigit;
            borrow = 0;
        }
    }
    assert_eq!(borrow, 0, "abs(var1) is less than abs(var2)");

    result.weight = res_weight;
    result.dscale = res_dscale;
    strip_var(&mut result);
    result
}

/// `round_var`: rounds to no more than `rscale` decimal digits after the
/// decimal point. A negative `rscale` rounds before the decimal point.
pub(super) fn round_var(var: &mut NumericVar, rscale: i32) {
    var.dscale = rscale;

    // The decimal digits wanted.
    let mut di = (var.weight + 1) * DEC_DIGITS + rscale;

    // With di = 0 the value loses all its digits, but rounds up to 1 when
    // its first digit is 5 or more. With di < 0 the result is 0.
    if di < 0 {
        var.ndigits = 0;
        var.weight = 0;
        var.sign = Sign::Pos;
        return;
    }

    // The digits of base NBASE wanted.
    let mut ndigits = (di + DEC_DIGITS - 1) / DEC_DIGITS;
    // 0, or the number of decimal digits to keep in the last digit.
    di %= DEC_DIGITS;

    if ndigits < var.ndigits || (ndigits == var.ndigits && di > 0) {
        var.ndigits = ndigits;
        // The digit with the index -1 is the spare digit before the digits.
        // A value that was read with no spare digit gets one here.
        if var.start == 0 {
            var.buf.insert_zero_before();
            var.start = 1;
        }
        let start = var.start;
        let digits: &mut [NumericDigit] = &mut var.buf;
        let at = |index: i32| (start as i32 + index) as usize;

        let mut carry: i32;
        if di == 0 {
            carry = i32::from(i32::from(digits[at(ndigits)]) >= HALF_NBASE);
        } else {
            // Round inside the last digit.
            let mut pow10 = ROUND_POWERS[di as usize];
            ndigits -= 1;
            let extra = i32::from(digits[at(ndigits)]) % pow10;
            digits[at(ndigits)] -= extra as NumericDigit;
            carry = 0;
            if extra >= pow10 / 2 {
                pow10 += i32::from(digits[at(ndigits)]);
                if pow10 >= NBASE {
                    pow10 -= NBASE;
                    carry = 1;
                }
                digits[at(ndigits)] = pow10 as NumericDigit;
            }
        }

        while carry != 0 {
            ndigits -= 1;
            carry += i32::from(digits[at(ndigits)]);
            if carry >= NBASE {
                digits[at(ndigits)] = (carry - NBASE) as NumericDigit;
                carry = 1;
            } else {
                digits[at(ndigits)] = carry as NumericDigit;
                carry = 0;
            }
        }

        if ndigits < 0 {
            // The carry went into the spare digit.
            assert_eq!(ndigits, -1);
            var.start -= 1;
            var.ndigits += 1;
            var.weight += 1;
        }
    }
}

/// `trunc_var`: truncates toward zero at `rscale` decimal digits after the
/// decimal point. A negative `rscale` truncates before the decimal point.
pub(super) fn trunc_var(var: &mut NumericVar, rscale: i32) {
    var.dscale = rscale;

    // The decimal digits wanted.
    let mut di = (var.weight + 1) * DEC_DIGITS + rscale;

    if di <= 0 {
        // The value loses all its digits.
        var.ndigits = 0;
        var.weight = 0;
        var.sign = Sign::Pos;
        return;
    }

    // The digits of base NBASE wanted.
    let ndigits = (di + DEC_DIGITS - 1) / DEC_DIGITS;
    if ndigits <= var.ndigits {
        var.ndigits = ndigits;
        // 0, or the number of decimal digits to keep in the last digit.
        di %= DEC_DIGITS;
        if di > 0 {
            let pow10 = ROUND_POWERS[di as usize] as NumericDigit;
            let last = &mut var.digits_mut()[ndigits as usize - 1];
            *last -= *last % pow10;
        }
    }
}

/// `strip_var`: removes the zero digits before and after the digits. The
/// value zero gets the positive sign and the weight 0.
pub(super) fn strip_var(var: &mut NumericVar) {
    let digits = var.digits();
    let leading = digits.iter().take_while(|&&digit| digit == 0).count();
    let trailing = digits[leading..]
        .iter()
        .rev()
        .take_while(|&&digit| digit == 0)
        .count();
    let ndigits = digits.len() - leading - trailing;
    var.start += leading;
    var.weight -= leading as i32;
    var.ndigits = ndigits as i32;
    if ndigits == 0 {
        var.sign = Sign::Pos;
        var.weight = 0;
    }
}

pub(super) fn invalid_syntax(str: &str) -> LimboError {
    ereport(
        ERRCODE_INVALID_TEXT_REPRESENTATION,
        format!("invalid input syntax for type numeric: \"{str}\""),
    )
}

pub(super) fn value_overflows_numeric_format() -> LimboError {
    ereport(
        ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
        "value overflows numeric format",
    )
}

pub(super) fn division_by_zero() -> LimboError {
    ereport(ERRCODE_DIVISION_BY_ZERO, "division by zero")
}
