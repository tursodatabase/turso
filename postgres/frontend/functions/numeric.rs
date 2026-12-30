//! Ports of `src/backend/utils/adt/numeric.c`: the type `numeric`.
//!
//! # The stored form of `numeric`
//!
//! A `numeric` is a blob with the bytes that PostgreSQL has after the varlena
//! header, in little-endian byte order. Most values have the short form
//! (`NumericShort`):
//!
//! | Bytes | Content |
//! |-------|---------|
//! | 0..2 | `0x8000`, the sign (`0x2000` for negative), the display scale (6 bits from bit 7) and the weight (7 low bits, two's complement) |
//! | 2.. | the digits, as below |
//!
//! A value whose display scale is more than 63 or whose weight is not in
//! -64 to 63 has the long form (`NumericLong`):
//!
//! | Bytes | Content |
//! |-------|---------|
//! | 0..2 | `n_sign_dscale`: the sign in the two high bits (`0x0000` positive, `0x4000` negative) and the display scale in the low 14 bits |
//! | 2..4 | `n_weight`: the weight of the first digit, an `int16` |
//! | 4.. | the digits of base 10000, an `int16` each, with no zero digit before or after them |
//!
//! NaN and the infinities are the two bytes of their header only: `0xC000`
//! for NaN, `0xD000` for Infinity and `0xF000` for -Infinity. The value zero
//! has no digits, the weight 0 and the positive sign.
//!
//! [get_numeric] reads a value of this form and [make_result] writes one.
//! (The writer does not have the name `numeric`, because the port of the C
//! function `numeric` has it.) The comparison and the hash functions read
//! the bytes in place. Arithmetic reads them into a [NumericVar].
//!
//! # The state of the aggregates
//!
//! A transition function keeps its state in the `internal` value of the
//! call and returns NULL. An inverse transition function returns NULL when
//! it cannot remove the value, as in PostgreSQL, and a value that is not
//! NULL when it removed the value.
//!
//! # Not here
//!
//! - `numeric_support` and `generate_series_numeric_support`, which only
//!   PostgreSQL's planner calls, and `numeric_sortsupport`.
//! - The combine, serialize and deserialize functions of the aggregates,
//!   which only parallel queries use: `numeric_combine`,
//!   `numeric_avg_combine`, `numeric_poly_combine`, `int8_avg_combine`,
//!   `int4_avg_combine`, `numeric_serialize`, `numeric_deserialize`,
//!   `numeric_avg_serialize`, `numeric_avg_deserialize`,
//!   `numeric_poly_serialize`, `numeric_poly_deserialize`,
//!   `int8_avg_serialize` and `int8_avg_deserialize`.
//! - `numeric_float8_no_overflow`: no pg_proc row runs it. Other files of
//!   PostgreSQL call it directly. [numeric_float8_no_overflow] is that
//!   function.

mod accum;
mod aggregate;
mod math;
mod var;

use std::cmp::{max, min};

use turso_core::{LimboError, Result, Value};
use turso_pg_catalog::Oid;

use crate::functions::arrayfuncs::getarg_arraytype;
use crate::functions::arrayutils::array_get_integer_typmods;
use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{
    ereport, Report, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INVALID_ARGUMENT_FOR_LOG,
    ERRCODE_INVALID_ARGUMENT_FOR_POWER_FUNCTION,
    ERRCODE_INVALID_ARGUMENT_FOR_WIDTH_BUCKET_FUNCTION, ERRCODE_INVALID_BINARY_REPRESENTATION,
    ERRCODE_INVALID_PARAMETER_VALUE, ERRCODE_INVALID_PRECEDING_OR_FOLLOWING_SIZE,
    ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
};
use crate::functions::numutils::isspace;
use crate::functions::{ports, Port, Rows};

use crate::functions::float::snprintf::pg_strfromd;
use crate::functions::float::{float4in_internal, float8in_internal};
use crate::functions::hashfn::{hash_bytes, hash_bytes_extended};
use crate::functions::pqformat::Message;
use aggregate::{
    int2_accum, int2_accum_inv, int2_avg_accum, int2_avg_accum_inv, int2_sum, int2int4_sum,
    int4_accum, int4_accum_inv, int4_avg_accum, int4_avg_accum_inv, int4_sum, int8_accum,
    int8_accum_inv, int8_avg, int8_avg_accum, int8_avg_accum_inv, int8_sum, numeric_accum,
    numeric_accum_inv, numeric_avg, numeric_avg_accum, numeric_poly_avg, numeric_poly_stddev_pop,
    numeric_poly_stddev_samp, numeric_poly_sum, numeric_poly_var_pop, numeric_poly_var_samp,
    numeric_stddev_pop, numeric_stddev_samp, numeric_sum, numeric_var_pop, numeric_var_samp,
};
use math::{
    ceil_var, estimate_ln_dweight, exp_var, floor_var, gcd_var, ln_var, log_var, power_var,
    sqrt_var, LOG10_E, NUMERIC_MAX_RESULT_SCALE,
};
use var::{
    add_var, cmp_var, cmp_var_common, div_var, division_by_zero, get_str_from_var,
    get_str_from_var_sci, int128_to_numericvar, int64_to_numericvar, invalid_syntax, mod_var,
    mul_var, numericvar_to_double_no_overflow, numericvar_to_int32, numericvar_to_int64,
    numericvar_to_uint64, round_var, select_div_scale, set_var_from_non_decimal_integer_str,
    set_var_from_str, sub_var, trunc_var, value_overflows_numeric_format, Digits, CONST_MINUS_ONE,
    CONST_ONE, CONST_ZERO, DEC_DIGITS, NBASE, NUMERIC_MAX_DISPLAY_SCALE, NUMERIC_MIN_DISPLAY_SCALE,
    NUMERIC_MIN_SIG_DIGITS, NUMERIC_WEIGHT_MAX,
};

pub(crate) use var::{NumericDigit, NumericVar, Sign};

pub(super) const PORTS: &[Port] = ports![
    numeric_in,
    numeric_out,
    numeric_recv,
    numeric_send,
    numerictypmodin,
    numerictypmodout,
    numeric,
    numeric_abs,
    numeric_uminus,
    numeric_uplus,
    numeric_sign,
    numeric_round,
    numeric_trunc,
    numeric_ceil,
    numeric_floor,
    width_bucket_numeric,
    numeric_cmp,
    numeric_eq,
    numeric_ne,
    numeric_gt,
    numeric_ge,
    numeric_lt,
    numeric_le,
    in_range_numeric_numeric,
    hash_numeric,
    hash_numeric_extended,
    numeric_add,
    numeric_sub,
    numeric_mul,
    numeric_div,
    numeric_div_trunc,
    numeric_mod,
    numeric_inc,
    numeric_smaller,
    numeric_larger,
    numeric_gcd,
    numeric_lcm,
    numeric_fac,
    numeric_sqrt,
    numeric_exp,
    numeric_ln,
    numeric_log,
    numeric_power,
    numeric_scale,
    numeric_min_scale,
    numeric_trim_scale,
    int4_numeric,
    numeric_int4,
    int8_numeric,
    numeric_int8,
    int2_numeric,
    numeric_int2,
    float8_numeric,
    numeric_float8,
    float4_numeric,
    numeric_float4,
    numeric_pg_lsn,
    numeric_accum,
    numeric_avg_accum,
    numeric_accum_inv,
    int2_accum,
    int4_accum,
    int8_accum,
    int8_avg_accum,
    int2_accum_inv,
    int4_accum_inv,
    int8_accum_inv,
    int8_avg_accum_inv,
    numeric_poly_sum,
    numeric_poly_avg,
    numeric_avg,
    numeric_sum,
    numeric_var_samp,
    numeric_stddev_samp,
    numeric_var_pop,
    numeric_stddev_pop,
    numeric_poly_var_samp,
    numeric_poly_stddev_samp,
    numeric_poly_var_pop,
    numeric_poly_stddev_pop,
    int2_sum,
    int4_sum,
    int8_sum,
    int2_avg_accum,
    int4_avg_accum,
    int2_avg_accum_inv,
    int4_avg_accum_inv,
    int8_avg,
    int2int4_sum,
    ; set:
    generate_series_numeric,
    generate_series_step_numeric,
];

/// The limits of the precision and of the scale of a typmod of `numeric`.
/// The pg_proc row of `numeric_in`.
pub(crate) const F_NUMERIC_IN: Oid = 1701;

const NUMERIC_MAX_PRECISION: i32 = 1000;
const NUMERIC_MIN_SCALE: i32 = -1000;
const NUMERIC_MAX_SCALE: i32 = 1000;

/// The bits of the header of the stored form.
const NUMERIC_SIGN_MASK: u16 = 0xC000;
const NUMERIC_POS: u16 = 0x0000;
const NUMERIC_NEG: u16 = 0x4000;
const NUMERIC_SHORT: u16 = 0x8000;
const NUMERIC_SPECIAL: u16 = 0xC000;
const NUMERIC_NAN: u16 = 0xC000;
const NUMERIC_PINF: u16 = 0xD000;
const NUMERIC_NINF: u16 = 0xF000;
const NUMERIC_INF_SIGN_MASK: u16 = 0x2000;
const NUMERIC_DSCALE_MASK: u16 = 0x3FFF;

/// The fields in the header of the short form.
const NUMERIC_SHORT_SIGN_MASK: u16 = 0x2000;
const NUMERIC_SHORT_DSCALE_MASK: u16 = 0x1F80;
const NUMERIC_SHORT_DSCALE_SHIFT: u16 = 7;
const NUMERIC_SHORT_DSCALE_MAX: i32 =
    (NUMERIC_SHORT_DSCALE_MASK >> NUMERIC_SHORT_DSCALE_SHIFT) as i32;
const NUMERIC_SHORT_WEIGHT_SIGN_MASK: u16 = 0x0040;
const NUMERIC_SHORT_WEIGHT_MASK: u16 = 0x003F;
const NUMERIC_SHORT_WEIGHT_MAX: i32 = NUMERIC_SHORT_WEIGHT_MASK as i32;
const NUMERIC_SHORT_WEIGHT_MIN: i32 = -(NUMERIC_SHORT_WEIGHT_MAX + 1);
/// The largest display scale of a stored value.
const NUMERIC_DSCALE_MAX: i32 = NUMERIC_DSCALE_MASK as i32;
/// The bytes of the stored form before the digits.
const NUMERIC_HDRSZ: usize = 4;
/// The bytes of the stored form of a special value.
const NUMERIC_HDRSZ_SHORT: usize = 2;

/// PostgreSQL adds the size of a varlena header to a typmod.
const VARHDRSZ: i32 = 4;

/// A value of the type `numeric` in its stored form: PostgreSQL's
/// `Numeric`.
#[derive(Debug, Clone, Copy)]
pub(super) struct Numeric<'a> {
    bytes: &'a [u8],
}

/// The digits of a finite [Numeric]: two bytes each.
#[derive(Clone, Copy)]
struct StoredDigits<'a>(&'a [u8]);

impl Digits for StoredDigits<'_> {
    fn ndigits(self) -> usize {
        self.0.len() / 2
    }

    fn digit(self, i: usize) -> NumericDigit {
        NumericDigit::from_le_bytes([self.0[2 * i], self.0[2 * i + 1]])
    }
}

impl<'a> Numeric<'a> {
    fn header(self) -> u16 {
        u16::from_le_bytes([self.bytes[0], self.bytes[1]])
    }

    /// `NUMERIC_IS_SPECIAL`: NaN or an infinity.
    fn is_special(self) -> bool {
        self.header() & NUMERIC_SIGN_MASK == NUMERIC_SPECIAL
    }

    /// `NUMERIC_IS_SHORT`: a finite value in the short form.
    fn is_short(self) -> bool {
        self.header() & NUMERIC_SIGN_MASK == NUMERIC_SHORT
    }

    /// `NUMERIC_IS_NAN` (`numeric_is_nan`).
    fn is_nan(self) -> bool {
        self.header() == NUMERIC_NAN
    }

    /// `NUMERIC_IS_PINF`.
    fn is_pinf(self) -> bool {
        self.header() == NUMERIC_PINF
    }

    /// `NUMERIC_IS_NINF`.
    fn is_ninf(self) -> bool {
        self.header() == NUMERIC_NINF
    }

    /// `NUMERIC_IS_INF` (`numeric_is_inf`).
    fn is_inf(self) -> bool {
        self.header() & !NUMERIC_INF_SIGN_MASK == NUMERIC_PINF
    }

    /// `NUMERIC_HEADER_SIZE`, without the varlena header.
    fn header_size(self) -> usize {
        if self.header() & NUMERIC_SHORT != 0 {
            NUMERIC_HDRSZ_SHORT
        } else {
            NUMERIC_HDRSZ
        }
    }

    /// `NUMERIC_SIGN`.
    fn sign(self) -> Sign {
        match self.header() {
            NUMERIC_NAN => Sign::NaN,
            NUMERIC_PINF => Sign::PInf,
            NUMERIC_NINF => Sign::NInf,
            header if self.is_short() && header & NUMERIC_SHORT_SIGN_MASK != 0 => Sign::Neg,
            header if header & NUMERIC_SIGN_MASK == NUMERIC_NEG => Sign::Neg,
            _ => Sign::Pos,
        }
    }

    /// `NUMERIC_DSCALE` of a finite value.
    fn dscale(self) -> i32 {
        assert!(!self.is_special());
        let header = self.header();
        i32::from(if self.is_short() {
            (header & NUMERIC_SHORT_DSCALE_MASK) >> NUMERIC_SHORT_DSCALE_SHIFT
        } else {
            header & NUMERIC_DSCALE_MASK
        })
    }

    /// `NUMERIC_WEIGHT` of a finite value.
    fn weight(self) -> i32 {
        assert!(!self.is_special());
        if self.is_short() {
            let header = self.header();
            let weight = i32::from(header & NUMERIC_SHORT_WEIGHT_MASK);
            if header & NUMERIC_SHORT_WEIGHT_SIGN_MASK != 0 {
                weight + NUMERIC_SHORT_WEIGHT_MIN
            } else {
                weight
            }
        } else {
            i32::from(i16::from_le_bytes([self.bytes[2], self.bytes[3]]))
        }
    }

    /// `NUMERIC_DIGITS` of a finite value.
    fn digits(self) -> StoredDigits<'a> {
        assert!(!self.is_special());
        StoredDigits(&self.bytes[self.header_size()..])
    }

    /// `NUMERIC_NDIGITS` of a finite value.
    fn ndigits(self) -> usize {
        self.digits().ndigits()
    }

    /// `init_var_from_num` and `set_var_from_num`: a finite value in the
    /// form for arithmetic.
    fn to_var(self) -> NumericVar {
        let digits = self.digits();
        let mut var = NumericVar::alloc(digits.ndigits() as i32);
        for (i, digit) in var.digits_mut().iter_mut().enumerate() {
            *digit = digits.digit(i);
        }
        var.weight = self.weight();
        var.sign = self.sign();
        var.dscale = self.dscale();
        var
    }

    /// `duplicate_numeric`.
    fn duplicate(self) -> Value {
        datum::blob(self.bytes.to_vec())
    }

    /// A copy of the value with the header `header`.
    fn with_header(self, header: u16) -> Value {
        let mut bytes = self.bytes.to_vec();
        bytes[..2].copy_from_slice(&header.to_le_bytes());
        datum::blob(bytes)
    }
}

/// The input function. Argument 2 is the typmod of the result.
fn numeric_in(call: &Call<'_>) -> Result<Value> {
    numeric_in_internal(call.cstring(0), call.int32(2))
}

/// The body of `numeric_in`: the numeric that `str` is the text of, with
/// the typmod `typmod` applied (-1 for none).
pub(super) fn numeric_in_internal(str: &str, typmod: i32) -> Result<Value> {
    let bytes = str.as_bytes();
    // The byte at `ptr`, or the NUL that ends a C string.
    let at = |ptr: usize| bytes.get(ptr).copied().unwrap_or(0);
    // `pg_strncasecmp` with a word of ASCII letters.
    let has_word = |ptr: usize, word: &str| {
        bytes
            .get(ptr..ptr + word.len())
            .is_some_and(|found| found.eq_ignore_ascii_case(word.as_bytes()))
    };

    let mut cp = 0;
    while isspace(at(cp)) {
        cp += 1;
    }

    // The sign is read here, and again in `set_var_from_str`. Here it
    // makes the infinities and the integers of other bases simple.
    let numstart = cp;
    let mut sign = Sign::Pos;
    if at(cp) == b'+' {
        cp += 1;
    } else if at(cp) == b'-' {
        sign = Sign::Neg;
        cp += 1;
    }

    // Every other number has a digit or a decimal point after the sign, so
    // only then can the text be NaN or an infinity. The words are those
    // that `float8in` accepts.
    if !at(cp).is_ascii_digit() && at(cp) != b'.' {
        // NaN has no sign.
        let res;
        if has_word(numstart, "NaN") {
            res = make_nan();
            cp = numstart + 3;
        } else if has_word(cp, "Infinity") {
            res = if sign == Sign::Pos {
                make_pinf()
            } else {
                make_ninf()
            };
            cp += 8;
        } else if has_word(cp, "inf") {
            res = if sign == Sign::Pos {
                make_pinf()
            } else {
                make_ninf()
            };
            cp += 3;
        } else {
            return Err(invalid_syntax(str));
        }

        // Only spaces are left. An error of syntax comes before an error
        // of the typmod.
        while at(cp) != 0 {
            if !isspace(at(cp)) {
                return Err(invalid_syntax(str));
            }
            cp += 1;
        }
        apply_typmod_special(get_numeric(&res), typmod)?;
        Ok(res)
    } else {
        // A finite number: a decimal number, or an integer of another base
        // with the prefix `0x`, `0o` or `0b`.
        let base = if at(cp) == b'0' {
            match at(cp + 1) {
                b'x' | b'X' => 16,
                b'o' | b'O' => 8,
                b'b' | b'B' => 2,
                _ => 10,
            }
        } else {
            10
        };

        let mut value;
        if base == 10 {
            (value, cp) = set_var_from_str(str, cp)?;
            value.sign = sign;
        } else {
            (value, cp) = set_var_from_non_decimal_integer_str(str, cp + 2, sign, base)?;
        }

        while at(cp) != 0 {
            if !isspace(at(cp)) {
                return Err(invalid_syntax(str));
            }
            cp += 1;
        }
        apply_typmod(&mut value, typmod)?;
        make_result(&value)
    }
}

/// The output function.
fn numeric_out(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(numeric_out_internal(getarg_numeric(
        call, 0,
    ))))
}

/// The body of `numeric_out`: the text of a numeric.
pub(super) fn numeric_out_internal(num: Numeric<'_>) -> String {
    match special_text(num) {
        Some(text) => text.to_string(),
        None => get_str_from_var(&num.to_var()),
    }
}

/// `numeric_out_sci`: the text of a numeric in scientific notation, with
/// `scale` digits after the decimal point of the significand.
pub(super) fn numeric_out_sci(num: Numeric<'_>, scale: i32) -> Result<String> {
    match special_text(num) {
        Some(text) => Ok(text.to_string()),
        None => get_str_from_var_sci(&num.to_var(), scale),
    }
}

/// The binary input function. Argument 0 is the bytes of the value:
/// `int16` numbers in network byte order, which are the number of digits,
/// the weight, the sign, the display scale and the digits.
fn numeric_recv(call: &Call<'_>) -> Result<Value> {
    let mut buf = Message::new(call.bytea(0));
    let typmod = call.int32(2);
    let mut getmsgint = || buf.pq_getmsgint16();

    let len = getmsgint()?;
    let mut value = NumericVar::alloc(i32::from(len));
    value.weight = i32::from(getmsgint()? as i16);
    value.sign = match getmsgint()? {
        NUMERIC_POS => Sign::Pos,
        NUMERIC_NEG => Sign::Neg,
        NUMERIC_NAN => Sign::NaN,
        NUMERIC_PINF => Sign::PInf,
        NUMERIC_NINF => Sign::NInf,
        _ => {
            return Err(ereport(
                ERRCODE_INVALID_BINARY_REPRESENTATION,
                "invalid sign in external \"numeric\" value",
            ))
        }
    };
    let dscale = getmsgint()?;
    if dscale & NUMERIC_DSCALE_MASK != dscale {
        return Err(ereport(
            ERRCODE_INVALID_BINARY_REPRESENTATION,
            "invalid scale in external \"numeric\" value",
        ));
    }
    value.dscale = i32::from(dscale);
    for digit in value.digits_mut() {
        let d = getmsgint()? as NumericDigit;
        if d < 0 || i32::from(d) >= NBASE {
            return Err(ereport(
                ERRCODE_INVALID_BINARY_REPRESENTATION,
                "invalid digit in external \"numeric\" value",
            ));
        }
        *digit = d;
    }

    // Digits that the display scale hides are cut off. A special value
    // has only its sign.
    if matches!(value.sign, Sign::Pos | Sign::Neg) {
        let dscale = value.dscale;
        trunc_var(&mut value, dscale);
        apply_typmod(&mut value, typmod)?;
        make_result(&value)
    } else {
        let res = make_result(&NumericVar::special(value.sign))?;
        apply_typmod_special(get_numeric(&res), typmod)?;
        Ok(res)
    }
}

/// The binary output function: the bytes that [numeric_recv] reads.
fn numeric_send(call: &Call<'_>) -> Result<Value> {
    let num = getarg_numeric(call, 0);
    let mut buf: Vec<u8> = Vec::new();
    let mut sendint16 = |value: u16| buf.extend_from_slice(&value.to_be_bytes());
    if num.is_special() {
        // PostgreSQL reads the weight and the display scale of a special
        // value from the bits of its header where its short form has
        // them. That gives the weight 0 and, for an infinity, the display
        // scale 32.
        let header = num.header();
        sendint16(0);
        sendint16(0);
        sendint16(header);
        sendint16((header & NUMERIC_SHORT_DSCALE_MASK) >> NUMERIC_SHORT_DSCALE_SHIFT);
    } else {
        let digits = num.digits();
        sendint16(digits.ndigits() as u16);
        sendint16(num.weight() as u16);
        sendint16(finite_sign(num));
        sendint16(num.dscale() as u16);
        for i in 0..digits.ndigits() {
            sendint16(digits.digit(i) as u16);
        }
    }
    Ok(datum::bytea(buf))
}

/// The cast of a numeric to a typmod: rounds the value to the scale of the
/// typmod and checks its precision.
fn numeric(call: &Call<'_>) -> Result<Value> {
    let num = getarg_numeric(call, 0);
    let typmod = call.int32(1);

    if num.is_special() {
        apply_typmod_special(num, typmod)?;
        return Ok(num.duplicate());
    }
    if !is_valid_numeric_typmod(typmod) {
        return Ok(num.duplicate());
    }

    let precision = numeric_typmod_precision(typmod);
    let scale = numeric_typmod_scale(typmod);
    let maxdigits = precision - scale;
    // The display scale is not negative.
    let dscale = max(scale, 0);

    // When the value is in range for sure and the scale needs no rounding,
    // only the display scale changes.
    let ddigits = (num.weight() + 1) * DEC_DIGITS;
    if ddigits <= maxdigits
        && scale >= num.dscale()
        && (can_be_short(dscale, num.weight()) || !num.is_short())
    {
        let header = if num.is_short() {
            (num.header() & !NUMERIC_SHORT_DSCALE_MASK)
                | (dscale as u16) << NUMERIC_SHORT_DSCALE_SHIFT
        } else {
            finite_sign(num) | dscale as u16
        };
        return Ok(num.with_header(header));
    }

    let mut var = num.to_var();
    apply_typmod(&mut var, typmod)?;
    make_result(&var)
}

/// The typmod of `numeric(p, s)` or of `numeric(p)`, from the `cstring[]`
/// of the numbers in the parentheses.
fn numerictypmodin(call: &Call<'_>) -> Result<Value> {
    let tl = array_get_integer_typmods(getarg_arraytype(call, 0))?;
    let check_precision = |precision: i32| -> Result<()> {
        if !(1..=NUMERIC_MAX_PRECISION).contains(&precision) {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                format!(
                    "NUMERIC precision {precision} must be between 1 and {NUMERIC_MAX_PRECISION}"
                ),
            ));
        }
        Ok(())
    };
    let typmod = match *tl {
        [precision, scale] => {
            check_precision(precision)?;
            if !(NUMERIC_MIN_SCALE..=NUMERIC_MAX_SCALE).contains(&scale) {
                return Err(ereport(
                    ERRCODE_INVALID_PARAMETER_VALUE,
                    format!(
                        "NUMERIC scale {scale} must be between {NUMERIC_MIN_SCALE} and {NUMERIC_MAX_SCALE}"
                    ),
                ));
            }
            make_numeric_typmod(precision, scale)
        }
        [precision] => {
            check_precision(precision)?;
            // The scale is 0.
            make_numeric_typmod(precision, 0)
        }
        _ => {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                "invalid NUMERIC type modifier",
            ))
        }
    };
    Ok(datum::int32(typmod))
}

fn numerictypmodout(call: &Call<'_>) -> Result<Value> {
    let typmod = call.int32(0);
    let res = if is_valid_numeric_typmod(typmod) {
        format!(
            "({},{})",
            numeric_typmod_precision(typmod),
            numeric_typmod_scale(typmod)
        )
    } else {
        String::new()
    };
    Ok(datum::cstring(res))
}

fn numeric_abs(call: &Call<'_>) -> Result<Value> {
    Ok(numeric_abs_internal(getarg_numeric(call, 0)))
}

/// The absolute value: the work of `numeric_abs`, for a port that calls it
/// with `DirectFunctionCall`.
pub(super) fn numeric_abs_internal(num: Numeric<'_>) -> Value {
    let header = num.header();
    let header = if num.is_short() {
        header & !NUMERIC_SHORT_SIGN_MASK
    } else if num.is_special() {
        // -Infinity becomes Infinity. NaN does not change.
        header & !NUMERIC_INF_SIGN_MASK
    } else {
        NUMERIC_POS | (header & NUMERIC_DSCALE_MASK)
    };
    num.with_header(header)
}

fn numeric_uminus(call: &Call<'_>) -> Result<Value> {
    let num = getarg_numeric(call, 0);
    let header = num.header();
    let header = if num.is_special() {
        if num.is_nan() {
            header
        } else {
            header ^ NUMERIC_INF_SIGN_MASK
        }
    } else if num.ndigits() != 0 {
        // The stored form has no zero digits around its digits, so only
        // zero has no digits. Zero does not change.
        if num.is_short() {
            header ^ NUMERIC_SHORT_SIGN_MASK
        } else {
            header ^ NUMERIC_NEG
        }
    } else {
        header
    };
    Ok(num.with_header(header))
}

fn numeric_uplus(call: &Call<'_>) -> Result<Value> {
    Ok(getarg_numeric(call, 0).duplicate())
}

/// -1, 0 or 1 as the argument is less than, equal to or greater than
/// zero, and NaN for NaN.
fn numeric_sign(call: &Call<'_>) -> Result<Value> {
    let num = getarg_numeric(call, 0);
    if num.is_nan() {
        return Ok(make_nan());
    }
    match numeric_sign_internal(num) {
        0 => make_result(&CONST_ZERO),
        1 => make_result(&CONST_ONE),
        _ => make_result(&CONST_MINUS_ONE),
    }
}

/// Rounds a value to `scale` digits after the decimal point. A negative
/// `scale` rounds before the decimal point.
fn numeric_round(call: &Call<'_>) -> Result<Value> {
    let num = getarg_numeric(call, 0);
    let mut scale = call.int32(1);
    if num.is_special() {
        return Ok(num.duplicate());
    }

    // The limits are the largest numbers of digits of a numeric before and
    // after the decimal point, with one more digit before it, for a first
    // digit that rounds up.
    scale = max(scale, -(NUMERIC_WEIGHT_MAX + 1) * DEC_DIGITS - 1);
    scale = min(scale, NUMERIC_DSCALE_MAX);

    let mut arg = num.to_var();
    round_var(&mut arg, scale);
    // The display scale of the result is not negative.
    if scale < 0 {
        arg.dscale = 0;
    }
    make_result(&arg)
}

/// Truncates a value to `scale` digits after the decimal point. A negative
/// `scale` truncates before the decimal point.
fn numeric_trunc(call: &Call<'_>) -> Result<Value> {
    let num = getarg_numeric(call, 0);
    let mut scale = call.int32(1);
    if num.is_special() {
        return Ok(num.duplicate());
    }

    scale = max(scale, -(NUMERIC_WEIGHT_MAX + 1) * DEC_DIGITS);
    scale = min(scale, NUMERIC_DSCALE_MAX);

    let mut arg = num.to_var();
    trunc_var(&mut arg, scale);
    if scale < 0 {
        arg.dscale = 0;
    }
    make_result(&arg)
}

fn numeric_ceil(call: &Call<'_>) -> Result<Value> {
    let num = getarg_numeric(call, 0);
    if num.is_special() {
        return Ok(num.duplicate());
    }
    make_result(&ceil_var(&num.to_var()))
}

fn numeric_floor(call: &Call<'_>) -> Result<Value> {
    let num = getarg_numeric(call, 0);
    if num.is_special() {
        return Ok(num.duplicate());
    }
    make_result(&floor_var(&num.to_var()))
}

fn generate_series_numeric(call: &Call<'_>) -> Result<Rows> {
    generate_series_step_numeric(call)
}

fn generate_series_step_numeric(call: &Call<'_>) -> Result<Rows> {
    let start_num = getarg_numeric(call, 0);
    let stop_num = getarg_numeric(call, 1);

    // NaN and the infinities are not a start, a stop or a step.
    let refuse_special = |num: Numeric<'_>, what: &str| -> Result<()> {
        if num.is_special() {
            let which = if num.is_nan() { "NaN" } else { "infinity" };
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                format!("{what} cannot be {which}"),
            ));
        }
        Ok(())
    };
    refuse_special(start_num, "start value")?;
    refuse_special(stop_num, "stop value")?;

    // The step is 1 when the call has no step.
    let step = if call.nargs() == 3 {
        let step_num = getarg_numeric(call, 2);
        refuse_special(step_num, "step size")?;
        let step = step_num.to_var();
        if cmp_var(&step, &CONST_ZERO) == 0 {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                "step size cannot equal zero",
            ));
        }
        step
    } else {
        CONST_ONE.clone()
    };

    let mut current = start_num.to_var();
    let stop = stop_num.to_var();
    let mut done = false;
    Ok(Box::new(std::iter::from_fn(move || {
        if done {
            return None;
        }
        let more = (step.sign == Sign::Pos && cmp_var(&current, &stop) <= 0)
            || (step.sign == Sign::Neg && cmp_var(&current, &stop) >= 0);
        if !more {
            done = true;
            return None;
        }
        let result = make_result(&current);
        // An error ends the rows.
        done = result.is_err();
        current = add_var(&current, &step);
        Some(result.map(|value| vec![value]))
    })))
}

/// The function `width_bucket` of SQL2003: the number of the bucket of
/// `operand` in a histogram of `count` buckets of the same width from
/// `bound1` to `bound2`. A value before the range has the bucket 0, and a
/// value at or after its end the bucket `count + 1`.
fn width_bucket_numeric(call: &Call<'_>) -> Result<Value> {
    let operand = getarg_numeric(call, 0);
    let bound1 = getarg_numeric(call, 1);
    let bound2 = getarg_numeric(call, 2);
    let count = call.int32(3);
    let width_bucket_error =
        |message: &str| ereport(ERRCODE_INVALID_ARGUMENT_FOR_WIDTH_BUCKET_FUNCTION, message);

    if count <= 0 {
        return Err(width_bucket_error("count must be greater than zero"));
    }
    if operand.is_special() || bound1.is_special() || bound2.is_special() {
        if operand.is_nan() || bound1.is_nan() || bound2.is_nan() {
            return Err(width_bucket_error(
                "operand, lower bound, and upper bound cannot be NaN",
            ));
        }
        // The operand can be an infinity: `cmp_numerics` compares it.
        if bound1.is_inf() || bound2.is_inf() {
            return Err(width_bucket_error("lower and upper bounds must be finite"));
        }
    }

    let count_var = int64_to_numericvar(i64::from(count));
    let result_var = match cmp_numerics(bound1, bound2) {
        0 => return Err(width_bucket_error("lower bound cannot equal upper bound")),
        // bound1 < bound2
        -1 => {
            if cmp_numerics(operand, bound1) < 0 {
                CONST_ZERO.clone()
            } else if cmp_numerics(operand, bound2) >= 0 {
                add_var(&count_var, &CONST_ONE)
            } else {
                compute_bucket(operand, bound1, bound2, &count_var)?
            }
        }
        // bound1 > bound2
        _ => {
            if cmp_numerics(operand, bound1) > 0 {
                CONST_ZERO.clone()
            } else if cmp_numerics(operand, bound2) <= 0 {
                add_var(&count_var, &CONST_ONE)
            } else {
                compute_bucket(operand, bound1, bound2, &count_var)?
            }
        }
    };

    let result = numericvar_to_int32(&result_var).ok_or_else(integer_out_of_range)?;
    Ok(datum::int32(result))
}

fn numeric_cmp(call: &Call<'_>) -> Result<Value> {
    let result = cmp_numerics(getarg_numeric(call, 0), getarg_numeric(call, 1));
    Ok(datum::int32(result))
}

/// The `in_range` support function: whether `val` is at or before (`less`)
/// or at or after `base` plus `offset` (`base` minus `offset` when `sub`).
fn in_range_numeric_numeric(call: &Call<'_>) -> Result<Value> {
    let val = getarg_numeric(call, 0);
    let base = getarg_numeric(call, 1);
    let offset = getarg_numeric(call, 2);
    let sub = call.bool(3);
    let less = call.bool(4);

    // An offset that is negative, -Infinity or NaN is an error. The
    // standard says so for a negative one.
    if offset.is_nan() || offset.is_ninf() || offset.sign() == Sign::Neg {
        return Err(ereport(
            ERRCODE_INVALID_PRECEDING_OR_FOLLOWING_SIZE,
            "invalid preceding or following size in window function",
        ));
    }

    let result = if val.is_nan() {
        // NaN sorts after every other value (see `cmp_numerics`). The
        // offset does not change that.
        if base.is_nan() {
            true
        } else {
            !less
        }
    } else if base.is_nan() {
        less
    } else if offset.is_special() {
        // The offset is Infinity.
        if if sub { base.is_pinf() } else { base.is_ninf() } {
            // base +/- offset would be NaN, so every value is in range
            // (see `in_range_float8_float8` for the reason).
            true
        } else if sub {
            // base - offset is -Infinity.
            if less {
                val.is_ninf()
            } else {
                true
            }
        } else {
            // base + offset is Infinity.
            if less {
                true
            } else {
                val.is_pinf()
            }
        }
    } else if val.is_special() {
        // The offset is finite here, and does not change the result.
        if val.is_pinf() {
            if base.is_pinf() {
                true
            } else {
                !less
            }
        } else if base.is_ninf() {
            true
        } else {
            less
        }
    } else if base.is_special() {
        if base.is_ninf() {
            !less
        } else {
            less
        }
    } else {
        // The sum can overflow the numeric format. That is not probable,
        // and nothing prevents it.
        let valv = val.to_var();
        let basev = base.to_var();
        let offsetv = offset.to_var();
        let sum = if sub {
            sub_var(&basev, &offsetv)
        } else {
            add_var(&basev, &offsetv)
        };
        if less {
            cmp_var(&valv, &sum) <= 0
        } else {
            cmp_var(&valv, &sum) >= 0
        }
    };
    Ok(datum::bool(result))
}

fn hash_numeric(call: &Call<'_>) -> Result<Value> {
    let key = getarg_numeric(call, 0);
    // NaN and the infinities have the hash 0.
    if key.is_special() {
        return Ok(datum::int32(0));
    }
    let Some((digits, weight)) = hash_key(key) else {
        // The value zero, with any other fields.
        return Ok(datum::int32(-1));
    };
    // The display scale is not in the hash: two numerics with different
    // scales can be equal. The weight is mixed in with XOR.
    let result = hash_bytes(digits) ^ weight as u32;
    Ok(datum::int32(result as i32))
}

/// The hash of 64 bits of a numeric, with the seed of argument 1.
fn hash_numeric_extended(call: &Call<'_>) -> Result<Value> {
    let key = getarg_numeric(call, 0);
    let seed = call.int64(1) as u64;
    if key.is_special() {
        return Ok(datum::int64(seed as i64));
    }
    let Some((digits, weight)) = hash_key(key) else {
        return Ok(datum::int64(seed.wrapping_sub(1) as i64));
    };
    let result = hash_bytes_extended(digits, seed) ^ i64::from(weight) as u64;
    Ok(datum::int64(result as i64))
}

fn numeric_add(call: &Call<'_>) -> Result<Value> {
    numeric_add_opt_error(getarg_numeric(call, 0), getarg_numeric(call, 1))
}

/// `numeric_add_opt_error`: the sum. A caller that passes `have_error` in
/// C reads the `Err` here.
pub(super) fn numeric_add_opt_error(num1: Numeric<'_>, num2: Numeric<'_>) -> Result<Value> {
    if num1.is_special() || num2.is_special() {
        if num1.is_nan() || num2.is_nan() {
            return Ok(make_nan());
        }
        if num1.is_pinf() {
            // Inf + -Inf is NaN.
            return Ok(if num2.is_ninf() {
                make_nan()
            } else {
                make_pinf()
            });
        }
        if num1.is_ninf() {
            return Ok(if num2.is_pinf() {
                make_nan()
            } else {
                make_ninf()
            });
        }
        // `num1` is finite, so `num2` is not.
        return Ok(num2.duplicate());
    }
    make_result(&add_var(&num1.to_var(), &num2.to_var()))
}

fn numeric_sub(call: &Call<'_>) -> Result<Value> {
    numeric_sub_opt_error(getarg_numeric(call, 0), getarg_numeric(call, 1))
}

/// `numeric_sub_opt_error`: the difference.
pub(super) fn numeric_sub_opt_error(num1: Numeric<'_>, num2: Numeric<'_>) -> Result<Value> {
    if num1.is_special() || num2.is_special() {
        if num1.is_nan() || num2.is_nan() {
            return Ok(make_nan());
        }
        if num1.is_pinf() {
            // Inf - Inf is NaN.
            return Ok(if num2.is_pinf() {
                make_nan()
            } else {
                make_pinf()
            });
        }
        if num1.is_ninf() {
            return Ok(if num2.is_ninf() {
                make_nan()
            } else {
                make_ninf()
            });
        }
        // `num1` is finite, so `num2` is not.
        return Ok(if num2.is_pinf() {
            make_ninf()
        } else {
            make_pinf()
        });
    }
    make_result(&sub_var(&num1.to_var(), &num2.to_var()))
}

/// The comparison operators of two numerics.
macro_rules! comparison {
    ($($name:ident $operator:tt;)*) => {$(
        fn $name(call: &Call<'_>) -> Result<Value> {
            let result = cmp_numerics(getarg_numeric(call, 0), getarg_numeric(call, 1));
            Ok(datum::bool(result $operator 0))
        }
    )*};
}

comparison! {
    numeric_eq ==;
    numeric_ne !=;
    numeric_gt >;
    numeric_ge >=;
    numeric_lt <;
    numeric_le <=;
}

fn numeric_mul(call: &Call<'_>) -> Result<Value> {
    numeric_mul_opt_error(getarg_numeric(call, 0), getarg_numeric(call, 1))
}

/// `numeric_mul_opt_error`: the product.
pub(super) fn numeric_mul_opt_error(num1: Numeric<'_>, num2: Numeric<'_>) -> Result<Value> {
    if num1.is_special() || num2.is_special() {
        if num1.is_nan() || num2.is_nan() {
            return Ok(make_nan());
        }
        // One operand is an infinity. The result has the sign of the
        // product of the signs, and an infinity times zero is NaN.
        let sign = numeric_sign_internal(num1) * numeric_sign_internal(num2);
        return Ok(match sign {
            0 => make_nan(),
            1 => make_pinf(),
            _ => make_ninf(),
        });
    }

    // The product is exact: its scale is the sum of the display scales of
    // the operands. When it has more digits after the decimal point than a
    // numeric can store, it is rounded after the exact product, so that the
    // rounding is correct.
    let arg1 = num1.to_var();
    let arg2 = num2.to_var();
    let mut result = mul_var(&arg1, &arg2, arg1.dscale + arg2.dscale);
    if result.dscale > NUMERIC_DSCALE_MAX {
        round_var(&mut result, NUMERIC_DSCALE_MAX);
    }
    make_result(&result)
}

fn numeric_div(call: &Call<'_>) -> Result<Value> {
    numeric_div_opt_error(getarg_numeric(call, 0), getarg_numeric(call, 1))
}

/// `numeric_div_opt_error`: the quotient.
pub(super) fn numeric_div_opt_error(num1: Numeric<'_>, num2: Numeric<'_>) -> Result<Value> {
    if let Some(result) = divide_special(num1, num2)? {
        return Ok(result);
    }
    let arg1 = num1.to_var();
    let arg2 = num2.to_var();
    let rscale = select_div_scale(&arg1, &arg2);
    make_result(&div_var(&arg1, &arg2, rscale, true, true)?)
}

/// The quotient, truncated to an integer.
fn numeric_div_trunc(call: &Call<'_>) -> Result<Value> {
    numeric_div_trunc_opt_error(getarg_numeric(call, 0), getarg_numeric(call, 1))
}

/// The quotient, truncated to an integer: the work of `numeric_div_trunc`,
/// for a port that calls it with `DirectFunctionCall`.
pub(super) fn numeric_div_trunc_opt_error(num1: Numeric<'_>, num2: Numeric<'_>) -> Result<Value> {
    if let Some(result) = divide_special(num1, num2)? {
        return Ok(result);
    }
    make_result(&div_var(&num1.to_var(), &num2.to_var(), 0, false, true)?)
}

fn numeric_mod(call: &Call<'_>) -> Result<Value> {
    numeric_mod_opt_error(getarg_numeric(call, 0), getarg_numeric(call, 1))
}

/// `numeric_mod_opt_error`: the remainder of the division.
fn numeric_mod_opt_error(num1: Numeric<'_>, num2: Numeric<'_>) -> Result<Value> {
    // NaN and the infinities are as for POSIX's fmod(), but only a divisor
    // that is zero is an error.
    if num1.is_special() || num2.is_special() {
        if num1.is_nan() || num2.is_nan() {
            return Ok(make_nan());
        }
        if num1.is_inf() {
            if numeric_sign_internal(num2) == 0 {
                return Err(division_by_zero());
            }
            // Inf % a value that is not zero is NaN.
            return Ok(make_nan());
        }
        // `num2` is an infinity. The result is `num1`.
        return Ok(num1.duplicate());
    }
    make_result(&mod_var(&num1.to_var(), &num2.to_var())?)
}

/// Adds one.
fn numeric_inc(call: &Call<'_>) -> Result<Value> {
    let num = getarg_numeric(call, 0);
    if num.is_special() {
        return Ok(num.duplicate());
    }
    make_result(&add_var(&num.to_var(), &CONST_ONE))
}

fn numeric_smaller(call: &Call<'_>) -> Result<Value> {
    // `cmp_numerics` makes this agree with the comparison operators, also
    // for NaN.
    let smaller = if cmp_numerics(getarg_numeric(call, 0), getarg_numeric(call, 1)) < 0 {
        0
    } else {
        1
    };
    Ok(call.datum(smaller).clone())
}

fn numeric_larger(call: &Call<'_>) -> Result<Value> {
    let larger = if cmp_numerics(getarg_numeric(call, 0), getarg_numeric(call, 1)) > 0 {
        0
    } else {
        1
    };
    Ok(call.datum(larger).clone())
}

/// The greatest common divisor.
fn numeric_gcd(call: &Call<'_>) -> Result<Value> {
    let num1 = getarg_numeric(call, 0);
    let num2 = getarg_numeric(call, 1);
    // NaN and the infinities give NaN.
    if num1.is_special() || num2.is_special() {
        return Ok(make_nan());
    }
    make_result(&gcd_var(&num1.to_var(), &num2.to_var())?)
}

/// The least common multiple.
fn numeric_lcm(call: &Call<'_>) -> Result<Value> {
    let num1 = getarg_numeric(call, 0);
    let num2 = getarg_numeric(call, 1);
    if num1.is_special() || num2.is_special() {
        return Ok(make_nan());
    }
    let arg1 = num1.to_var();
    let arg2 = num2.to_var();

    // lcm(x, y) = abs(x / gcd(x, y) * y), and zero when an operand is
    // zero. The division is exact. The display scale of the result is not
    // less than that of an operand, as for other functions.
    let mut result = if arg1.ndigits == 0 || arg2.ndigits == 0 {
        CONST_ZERO.clone()
    } else {
        let gcd = gcd_var(&arg1, &arg2)?;
        let quotient = div_var(&arg1, &gcd, 0, false, true)?;
        let mut product = mul_var(&arg2, &quotient, arg2.dscale);
        product.sign = Sign::Pos;
        product
    };
    result.dscale = max(arg1.dscale, arg2.dscale);
    make_result(&result)
}

/// The factorial.
fn numeric_fac(call: &Call<'_>) -> Result<Value> {
    let num = call.int64(0);
    if num < 0 {
        return Err(ereport(
            ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
            "factorial of a negative number is undefined",
        ));
    }
    if num <= 1 {
        return make_result(&CONST_ONE);
    }
    // The result would overflow.
    if num > 32177 {
        return Err(value_overflows_numeric_format());
    }
    let mut result = int64_to_numericvar(num);
    for factor in (2..num).rev() {
        result = mul_var(&result, &int64_to_numericvar(factor), 0);
    }
    make_result(&result)
}

fn numeric_sqrt(call: &Call<'_>) -> Result<Value> {
    let num = getarg_numeric(call, 0);
    if num.is_special() {
        // The error is that of `sqrt_var`.
        if num.is_ninf() {
            return Err(ereport(
                ERRCODE_INVALID_ARGUMENT_FOR_POWER_FUNCTION,
                "cannot take square root of a negative number",
            ));
        }
        return Ok(num.duplicate());
    }

    // The scale gives at least NUMERIC_MIN_SIG_DIGITS significant digits,
    // and is not less than the display scale of the argument. The result
    // has at least `sweight` digits before the decimal point.
    let arg = num.to_var();
    let sweight = arg.weight * DEC_DIGITS / 2 + 1;
    let mut rscale = NUMERIC_MIN_SIG_DIGITS - sweight;
    rscale = max(rscale, arg.dscale);
    rscale = max(rscale, NUMERIC_MIN_DISPLAY_SCALE);
    rscale = min(rscale, NUMERIC_MAX_DISPLAY_SCALE);

    make_result(&sqrt_var(&arg, rscale)?)
}

/// e to the power of the argument.
fn numeric_exp(call: &Call<'_>) -> Result<Value> {
    let num = getarg_numeric(call, 0);
    if num.is_special() {
        // POSIX gives zero for exp(-Inf).
        if num.is_ninf() {
            return make_result(&CONST_ZERO);
        }
        return Ok(num.duplicate());
    }
    let arg = num.to_var();

    // log10(result) = num * log10(e) is about the decimal weight of the
    // result. The limits keep it in an `int`.
    let mut val = numericvar_to_double_no_overflow(&arg);
    val *= LOG10_E;
    val = val.max(f64::from(-NUMERIC_MAX_RESULT_SCALE));
    val = val.min(f64::from(NUMERIC_MAX_RESULT_SCALE));

    let mut rscale = NUMERIC_MIN_SIG_DIGITS - val as i32;
    rscale = max(rscale, arg.dscale);
    rscale = max(rscale, NUMERIC_MIN_DISPLAY_SCALE);
    rscale = min(rscale, NUMERIC_MAX_DISPLAY_SCALE);

    make_result(&exp_var(&arg, rscale)?)
}

/// The natural logarithm.
fn numeric_ln(call: &Call<'_>) -> Result<Value> {
    let num = getarg_numeric(call, 0);
    if num.is_special() {
        if num.is_ninf() {
            return Err(ereport(
                ERRCODE_INVALID_ARGUMENT_FOR_LOG,
                "cannot take logarithm of a negative number",
            ));
        }
        return Ok(num.duplicate());
    }
    let arg = num.to_var();

    let ln_dweight = estimate_ln_dweight(&arg);
    let mut rscale = NUMERIC_MIN_SIG_DIGITS - ln_dweight;
    rscale = max(rscale, arg.dscale);
    rscale = max(rscale, NUMERIC_MIN_DISPLAY_SCALE);
    rscale = min(rscale, NUMERIC_MAX_DISPLAY_SCALE);

    make_result(&ln_var(&arg, rscale)?)
}

/// The logarithm of argument 1 in the base of argument 0.
fn numeric_log(call: &Call<'_>) -> Result<Value> {
    let num1 = getarg_numeric(call, 0);
    let num2 = getarg_numeric(call, 1);

    if num1.is_special() || num2.is_special() {
        if num1.is_nan() || num2.is_nan() {
            return Ok(make_nan());
        }
        // The errors are those of `log_var`.
        let sign1 = numeric_sign_internal(num1);
        let sign2 = numeric_sign_internal(num2);
        if sign1 < 0 || sign2 < 0 {
            return Err(ereport(
                ERRCODE_INVALID_ARGUMENT_FOR_LOG,
                "cannot take logarithm of a negative number",
            ));
        }
        if sign1 == 0 || sign2 == 0 {
            return Err(ereport(
                ERRCODE_INVALID_ARGUMENT_FOR_LOG,
                "cannot take logarithm of zero",
            ));
        }
        if num1.is_pinf() {
            // log(Inf, Inf) is Inf/Inf, which is NaN. log(Inf, a finite
            // positive value) is zero.
            if num2.is_pinf() {
                return Ok(make_nan());
            }
            return make_result(&CONST_ZERO);
        }
        // log(a finite positive value, Inf) is Inf.
        return Ok(make_pinf());
    }

    // `log_var` chooses the scale.
    make_result(&log_var(&num1.to_var(), &num2.to_var())?)
}

/// Argument 0 to the power of argument 1.
fn numeric_power(call: &Call<'_>) -> Result<Value> {
    let num1 = getarg_numeric(call, 0);
    let num2 = getarg_numeric(call, 1);
    let zero_to_negative = || {
        ereport(
            ERRCODE_INVALID_ARGUMENT_FOR_POWER_FUNCTION,
            "zero raised to a negative power is undefined",
        )
    };

    if num1.is_special() || num2.is_special() {
        // As POSIX's pow(3): NaN ^ 0 = 1 and 1 ^ NaN = 1, and every other
        // case with NaN gives NaN.
        if num1.is_nan() {
            if !num2.is_special() && cmp_var(&num2.to_var(), &CONST_ZERO) == 0 {
                return make_result(&CONST_ONE);
            }
            return Ok(make_nan());
        }
        if num2.is_nan() {
            if !num1.is_special() && cmp_var(&num1.to_var(), &CONST_ONE) == 0 {
                return make_result(&CONST_ONE);
            }
            return Ok(make_nan());
        }
        // One operand is an infinity. The rules for errors still apply.
        let sign1 = numeric_sign_internal(num1);
        let sign2 = numeric_sign_internal(num2);
        if sign1 == 0 && sign2 < 0 {
            return Err(zero_to_negative());
        }
        if sign1 < 0 && !numeric_is_integral(num2) {
            return Err(ereport(
                ERRCODE_INVALID_ARGUMENT_FOR_POWER_FUNCTION,
                "a negative number raised to a non-integer power yields a complex result",
            ));
        }

        // POSIX's rules for pow(3) with an infinity. If x is 1, the result
        // is 1 for every y.
        if !num1.is_special() && cmp_var(&num1.to_var(), &CONST_ONE) == 0 {
            return make_result(&CONST_ONE);
        }
        // If y is 0, the result is 1 for every x.
        if sign2 == 0 {
            return make_result(&CONST_ONE);
        }
        // If x is 0 and y > 0, the result is 0.
        if sign1 == 0 && sign2 > 0 {
            return make_result(&CONST_ZERO);
        }
        // If y is an infinity: 1 for x = -1. Otherwise Inf when abs(x) > 1
        // and y is Inf, or abs(x) < 1 and y is -Inf, and 0 in the other two
        // cases.
        if num2.is_inf() {
            let abs_x_gt_one = if num1.is_special() {
                true
            } else {
                let mut arg1 = num1.to_var();
                if cmp_var(&arg1, &CONST_MINUS_ONE) == 0 {
                    return make_result(&CONST_ONE);
                }
                arg1.sign = Sign::Pos;
                cmp_var(&arg1, &CONST_ONE) > 0
            };
            if abs_x_gt_one == (sign2 > 0) {
                return Ok(make_pinf());
            }
            return make_result(&CONST_ZERO);
        }
        // If x is Inf: Inf for y > 0 and 0 for y < 0.
        if num1.is_pinf() {
            if sign2 > 0 {
                return Ok(make_pinf());
            }
            return make_result(&CONST_ZERO);
        }
        // x is -Inf. For y < 0 the result is 0.
        if sign2 < 0 {
            return make_result(&CONST_ZERO);
        }
        // For y > 0 the result is -Inf when y is an odd integer, and Inf
        // otherwise.
        let arg2 = num2.to_var();
        let odd = arg2.ndigits > 0
            && arg2.ndigits == arg2.weight + 1
            && (arg2.digits()[arg2.ndigits as usize - 1] & 1) != 0;
        return Ok(if odd { make_ninf() } else { make_pinf() });
    }

    // The SQL standard has an error code for 0 to a negative power that is
    // not that of a division by zero. `power_var` raises the error for a
    // negative number to a power that is not an integer.
    let sign1 = numeric_sign_internal(num1);
    let sign2 = numeric_sign_internal(num2);
    if sign1 == 0 && sign2 < 0 {
        return Err(zero_to_negative());
    }

    // `power_var` chooses the scale.
    make_result(&power_var(&num1.to_var(), &num2.to_var())?)
}

/// The display scale: the number of decimal digits after the decimal
/// point. NULL for NaN and the infinities.
fn numeric_scale(call: &Call<'_>) -> Result<Value> {
    let num = getarg_numeric(call, 0);
    if num.is_special() {
        return Ok(Value::Null);
    }
    Ok(datum::int32(num.dscale()))
}

/// The least scale that holds the value with no loss.
fn numeric_min_scale(call: &Call<'_>) -> Result<Value> {
    let num = getarg_numeric(call, 0);
    if num.is_special() {
        return Ok(Value::Null);
    }
    Ok(datum::int32(get_min_scale(&num.to_var())))
}

/// The value with the least display scale that holds it with no loss.
fn numeric_trim_scale(call: &Call<'_>) -> Result<Value> {
    let num = getarg_numeric(call, 0);
    if num.is_special() {
        return Ok(num.duplicate());
    }
    let mut result = num.to_var();
    result.dscale = get_min_scale(&result);
    make_result(&result)
}

fn int4_numeric(call: &Call<'_>) -> Result<Value> {
    Ok(int64_to_numeric(i64::from(call.int32(0))))
}

fn numeric_int4(call: &Call<'_>) -> Result<Value> {
    numeric_int4_opt_error(getarg_numeric(call, 0)).map(datum::int32)
}

/// `numeric_int4_opt_error`: the value rounded to an `int4`.
pub(super) fn numeric_int4_opt_error(num: Numeric<'_>) -> Result<i32> {
    if num.is_special() {
        return Err(cannot_convert_special(num, "integer"));
    }
    numericvar_to_int32(&num.to_var()).ok_or_else(integer_out_of_range)
}

fn int8_numeric(call: &Call<'_>) -> Result<Value> {
    Ok(int64_to_numeric(call.int64(0)))
}

fn numeric_int8(call: &Call<'_>) -> Result<Value> {
    numeric_int8_opt_error(getarg_numeric(call, 0)).map(datum::int64)
}

/// `numeric_int8_opt_error`: the value rounded to an `int8`.
pub(super) fn numeric_int8_opt_error(num: Numeric<'_>) -> Result<i64> {
    if num.is_special() {
        return Err(cannot_convert_special(num, "bigint"));
    }
    numericvar_to_int64(&num.to_var())
        .ok_or_else(|| ereport(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE, "bigint out of range"))
}

fn int2_numeric(call: &Call<'_>) -> Result<Value> {
    Ok(int64_to_numeric(i64::from(call.int16(0))))
}

fn numeric_int2(call: &Call<'_>) -> Result<Value> {
    let num = getarg_numeric(call, 0);
    if num.is_special() {
        return Err(cannot_convert_special(num, "smallint"));
    }
    let result = numericvar_to_int64(&num.to_var())
        .and_then(|val| i16::try_from(val).ok())
        .ok_or_else(|| ereport(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE, "smallint out of range"))?;
    Ok(datum::int16(result))
}

fn float8_numeric(call: &Call<'_>) -> Result<Value> {
    /// C's `DBL_DIG`.
    const DBL_DIG: i32 = 15;
    float_to_numeric(call.float8(0), DBL_DIG)
}

fn numeric_float8(call: &Call<'_>) -> Result<Value> {
    let num = getarg_numeric(call, 0);
    let result = match num.sign() {
        Sign::PInf => f64::INFINITY,
        Sign::NInf => f64::NEG_INFINITY,
        Sign::NaN => f64::NAN,
        // Through the text of the numeric, as `float8in` reads it.
        Sign::Pos | Sign::Neg => {
            let tmp = get_str_from_var(&num.to_var());
            float8in_internal(&tmp, None, "double precision", &tmp)?
        }
    };
    Ok(datum::float8(result))
}

fn float4_numeric(call: &Call<'_>) -> Result<Value> {
    /// C's `FLT_DIG`.
    const FLT_DIG: i32 = 6;
    float_to_numeric(f64::from(call.float4(0)), FLT_DIG)
}

fn numeric_float4(call: &Call<'_>) -> Result<Value> {
    let num = getarg_numeric(call, 0);
    let result = match num.sign() {
        Sign::PInf => f32::INFINITY,
        Sign::NInf => f32::NEG_INFINITY,
        Sign::NaN => f32::NAN,
        Sign::Pos | Sign::Neg => {
            let tmp = get_str_from_var(&num.to_var());
            float4in_internal(&tmp, None, "real", &tmp)?
        }
    };
    Ok(datum::float4(result))
}

/// The cast to `pg_lsn`, which is an unsigned integer of 64 bits.
// FIXME(pg-lsn-form): no module defines the stored form of `pg_lsn` yet.
// The result here is the integer that has the 64 bits of the location. It
// is negative for a location of 2^63 or more. The module of `pg_lsn.c`
// decides the form and replaces the last line.
fn numeric_pg_lsn(call: &Call<'_>) -> Result<Value> {
    let num = getarg_numeric(call, 0);
    if num.is_special() {
        return Err(cannot_convert_special(num, "pg_lsn"));
    }
    let result = numericvar_to_uint64(&num.to_var())
        .ok_or_else(|| ereport(ERRCODE_INVALID_PARAMETER_VALUE, "pg_lsn out of range"))?;
    Ok(datum::int64(result as i64))
}

/// `PG_GETARG_NUMERIC`.
fn getarg_numeric<'a>(call: &Call<'a>, n: usize) -> Numeric<'a> {
    get_numeric(call.datum(n))
}

/// `DatumGetNumeric`: reads a value of the type `numeric`.
pub(super) fn get_numeric(value: &Value) -> Numeric<'_> {
    numeric_from_bytes(datum::get_bytea(value))
}

/// Reads a `numeric` from the bytes of its stored form.
pub(super) fn numeric_from_bytes(bytes: &[u8]) -> Numeric<'_> {
    assert!(
        bytes.len() >= NUMERIC_HDRSZ_SHORT && bytes.len() % 2 == 0,
        "{bytes:?} is not a numeric"
    );
    let numeric = Numeric { bytes };
    // A special value has only its header.
    let valid = if numeric.is_special() {
        bytes.len() == NUMERIC_HDRSZ_SHORT
    } else {
        bytes.len() >= numeric.header_size()
    };
    assert!(valid, "{bytes:?} is not a numeric");
    numeric
}

/// `int64_to_numeric`.
pub(super) fn int64_to_numeric(val: i64) -> Value {
    make_result(&int64_to_numericvar(val)).expect("an int8 is in the range of numeric")
}

/// `int64_div_fast_to_numeric`: `val1` divided by 10 to the power of
/// `log10val2`. This is much faster than a division of numerics.
pub(super) fn int64_div_fast_to_numeric(val1: i64, log10val2: i32) -> Result<Value> {
    const POW10: [i64; 4] = [1, 10, 100, 1000];
    let rscale = max(log10val2, 0);

    // How much the weight goes down, and how much is left to divide by.
    let mut w = log10val2 / DEC_DIGITS;
    let mut m = log10val2 % DEC_DIGITS;
    if m < 0 {
        m += DEC_DIGITS;
        w -= 1;
    }

    // To divide by 10^m with 0 < m < DEC_DIGITS, multiply by
    // 10^(DEC_DIGITS - m) and lower the weight by one more.
    let mut result = if m > 0 {
        let factor = POW10[(DEC_DIGITS - m) as usize];
        w += 1;
        match val1.checked_mul(factor) {
            Some(new_val1) => int64_to_numericvar(new_val1),
            None => int128_to_numericvar(i128::from(val1) * i128::from(factor)),
        }
    } else {
        int64_to_numericvar(val1)
    };
    result.weight -= w;
    result.dscale = rscale;
    make_result(&result)
}

/// `cmp_numerics`: compares two numerics. The result is -1, 0 or 1. All
/// NaN are equal, and are greater than every other value.
pub(super) fn cmp_numerics(num1: Numeric<'_>, num2: Numeric<'_>) -> i32 {
    if num1.is_special() {
        if num1.is_nan() {
            i32::from(!num2.is_nan())
        } else if num1.is_pinf() {
            if num2.is_nan() {
                -1
            } else {
                i32::from(!num2.is_pinf())
            }
        } else if num2.is_ninf() {
            0
        } else {
            -1
        }
    } else if num2.is_special() {
        if num2.is_ninf() {
            1
        } else {
            -1
        }
    } else {
        cmp_var_common(
            num1.digits(),
            num1.weight(),
            num1.sign(),
            num2.digits(),
            num2.weight(),
            num2.sign(),
        )
    }
}

/// `apply_typmod`: rounds a finite value to the scale of the typmod, and
/// checks that it fits in the precision.
fn apply_typmod(var: &mut NumericVar, typmod: i32) -> Result<()> {
    // No typmod: nothing to do.
    if !is_valid_numeric_typmod(typmod) {
        return Ok(());
    }
    let precision = numeric_typmod_precision(typmod);
    let scale = numeric_typmod_scale(typmod);
    let maxdigits = precision - scale;

    // Round to the scale. The display scale is not negative.
    round_var(var, scale);
    if var.dscale < 0 {
        var.dscale = 0;
    }

    // The test for overflow comes after the rounding, which can raise the
    // weight. Zero digits before the digits can make the weight too large,
    // and the weight of zero means nothing.
    let mut ddigits = (var.weight + 1) * DEC_DIGITS;
    if ddigits > maxdigits {
        // Find the true weight, and whether the value is zero.
        for &dig in var.digits() {
            if dig != 0 {
                // The decimal zeros before the first digit do not count.
                if dig < 10 {
                    ddigits -= 3;
                } else if dig < 100 {
                    ddigits -= 2;
                } else if dig < 1000 {
                    ddigits -= 1;
                }
                if ddigits > maxdigits {
                    // 10^0 is shown as 1.
                    let limit = if maxdigits != 0 {
                        format!("10^{maxdigits}")
                    } else {
                        "1".to_string()
                    };
                    return Err(Report::new(
                        ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
                        "numeric field overflow",
                    )
                    .detail(format!(
                        "A field with precision {precision}, scale {scale} must round to an absolute value less than {limit}."
                    ))
                    .into());
                }
                break;
            }
            ddigits -= DEC_DIGITS;
        }
    }
    Ok(())
}

/// `apply_typmod_special`: checks NaN or an infinity against the typmod.
/// NaN fits in every typmod. An infinity fits only when there is none.
fn apply_typmod_special(num: Numeric<'_>, typmod: i32) -> Result<()> {
    assert!(num.is_special());
    if num.is_nan() || !is_valid_numeric_typmod(typmod) {
        return Ok(());
    }
    let precision = numeric_typmod_precision(typmod);
    let scale = numeric_typmod_scale(typmod);
    Err(
        Report::new(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE, "numeric field overflow")
            .detail(format!(
                "A field with precision {precision}, scale {scale} cannot hold an infinite value."
            ))
            .into(),
    )
}

/// `make_numeric_typmod`: the precision in the high 16 bits and the scale
/// in the low 11 bits, plus `VARHDRSZ`.
fn make_numeric_typmod(precision: i32, scale: i32) -> i32 {
    ((precision << 16) | (scale & 0x7ff)) + VARHDRSZ
}

/// `is_valid_numeric_typmod`.
fn is_valid_numeric_typmod(typmod: i32) -> bool {
    typmod >= VARHDRSZ
}

/// `numeric_typmod_precision`.
fn numeric_typmod_precision(typmod: i32) -> i32 {
    ((typmod - VARHDRSZ) >> 16) & 0xffff
}

/// `numeric_typmod_scale`. The scale can be negative: the 11 bits are a
/// number in two's complement.
fn numeric_typmod_scale(typmod: i32) -> i32 {
    (((typmod - VARHDRSZ) & 0x7ff) ^ 1024) - 1024
}

/// `numeric_is_integral`: whether the value has no digit after the decimal
/// point. NaN is not an integer, and an infinity is one.
fn numeric_is_integral(num: Numeric<'_>) -> bool {
    if num.is_special() {
        return !num.is_nan();
    }
    num.ndigits() == 0 || num.ndigits() as i32 <= num.weight() + 1
}

/// `compute_bucket`: the bucket of an operand that is in the range of the
/// histogram.
fn compute_bucket(
    operand: Numeric<'_>,
    bound1: Numeric<'_>,
    bound2: Numeric<'_>,
    count_var: &NumericVar,
) -> Result<NumericVar> {
    let bound1_var = bound1.to_var();
    let bound2_var = bound2.to_var();
    let operand_var = operand.to_var();

    // bound1 is in the range and bound2 is not. The result is
    // ((operand - bound1) * count) / (bound2 - bound1) + 1, with a division
    // that truncates to an integer, so it is in 1..=count. The product
    // comes before the division, which keeps the error small.
    let operand_var = sub_var(&operand_var, &bound1_var);
    let bound2_var = sub_var(&bound2_var, &bound1_var);
    let operand_var = mul_var(
        &operand_var,
        count_var,
        operand_var.dscale + count_var.dscale,
    );
    let result_var = div_var(&operand_var, &bound2_var, 0, false, true)?;
    Ok(add_var(&result_var, &CONST_ONE))
}

/// The bytes of the digits to hash and the weight of the first of them,
/// or None for the value zero. The zero digits before and after the digits
/// are not in the hash. The stored form has none, but the C function does
/// not rely on that.
fn hash_key(key: Numeric<'_>) -> Option<(&[u8], i32)> {
    let digits = key.digits();
    let ndigits = digits.ndigits();
    let start_offset = (0..ndigits).take_while(|&i| digits.digit(i) == 0).count();
    if start_offset == ndigits {
        return None;
    }
    let end_offset = (0..ndigits)
        .rev()
        .take_while(|&i| digits.digit(i) == 0)
        .count();
    // Each digit that is skipped at the start lowers the weight.
    let weight = key.weight() - start_offset as i32;
    Some((
        &digits.0[2 * start_offset..2 * (ndigits - end_offset)],
        weight,
    ))
}

/// The cases of a division with NaN or an infinity, for `numeric_div` and
/// `numeric_div_trunc`: the result, or None when both operands are finite.
fn divide_special(num1: Numeric<'_>, num2: Numeric<'_>) -> Result<Option<Value>> {
    if !num1.is_special() && !num2.is_special() {
        return Ok(None);
    }
    if num1.is_nan() || num2.is_nan() {
        return Ok(Some(make_nan()));
    }
    if num1.is_inf() {
        // Inf / [-]Inf is NaN.
        if num2.is_special() {
            return Ok(Some(make_nan()));
        }
        let sign = numeric_sign_internal(num1) * numeric_sign_internal(num2);
        return match sign {
            0 => Err(division_by_zero()),
            1 => Ok(Some(make_pinf())),
            _ => Ok(Some(make_ninf())),
        };
    }
    // `num1` is finite, so `num2` is an infinity. POSIX would raise an
    // underflow error when `num1` is not zero. A numeric does not
    // underflow, so the result is zero.
    make_result(&CONST_ZERO).map(Some)
}

/// `numeric_sign_internal`: -1, 0 or 1 as the value is less than, equal to
/// or greater than zero. The value is not NaN.
fn numeric_sign_internal(num: Numeric<'_>) -> i32 {
    match num.sign() {
        Sign::NaN => panic!("the caller handles NaN"),
        Sign::PInf => 1,
        Sign::NInf => -1,
        // The stored form has no zero digits around its digits, so only
        // zero has no digits.
        _ if num.ndigits() == 0 => 0,
        Sign::Neg => -1,
        Sign::Pos => 1,
    }
}

/// `get_min_scale`: the least scale that holds the value with no loss.
fn get_min_scale(var: &NumericVar) -> i32 {
    // The last digit that is not zero. The value is stripped as a rule,
    // but the C function does not rely on that.
    let digits = var.digits();
    let Some(last_digit_pos) = digits.iter().rposition(|&digit| digit != 0) else {
        // The value zero.
        return 0;
    };
    // The scale when the last digit has no zeros at its end.
    let mut min_scale = (last_digit_pos as i32 - var.weight) * DEC_DIGITS;
    // No digits after the decimal point: the scale is 0.
    if min_scale <= 0 {
        return 0;
    }
    let mut last_digit = digits[last_digit_pos];
    while last_digit % 10 == 0 {
        min_scale -= 1;
        last_digit /= 10;
    }
    min_scale
}

/// The body of `float8_numeric` and of `float4_numeric`: the numeric that
/// has the `digits` significant digits of `val`.
fn float_to_numeric(val: f64, digits: i32) -> Result<Value> {
    if val.is_nan() {
        return Ok(make_nan());
    }
    if val.is_infinite() {
        return Ok(if val < 0.0 { make_ninf() } else { make_pinf() });
    }
    // C calls `snprintf` with `%.*g`, which is what `pg_strfromd` writes
    // for a finite number.
    let mut buf = String::new();
    pg_strfromd(&mut buf, digits, val);
    let (result, _) = set_var_from_str(&buf, 0)?;
    make_result(&result)
}

/// `make_result`: writes a value of the type `numeric`. Fails when the
/// stored form cannot hold the weight or the display scale of the value.
fn make_result(var: &NumericVar) -> Result<Value> {
    let header = match var.sign {
        Sign::NaN => return Ok(special(NUMERIC_NAN)),
        Sign::PInf => return Ok(special(NUMERIC_PINF)),
        Sign::NInf => return Ok(special(NUMERIC_NINF)),
        Sign::Pos => NUMERIC_POS,
        Sign::Neg => NUMERIC_NEG,
    };

    // Remove the zero digits before and after the digits.
    let mut digits = var.digits();
    let mut weight = var.weight;
    while let [0, rest @ ..] = digits {
        digits = rest;
        weight -= 1;
    }
    while let [rest @ .., 0] = digits {
        digits = rest;
    }
    // Zero has the weight 0 and the positive sign.
    let header = if digits.is_empty() {
        weight = 0;
        NUMERIC_POS
    } else {
        header
    };

    // The weight is an `int16` and the display scale has 14 bits.
    let (Ok(weight), true) = (
        i16::try_from(weight),
        (0..=NUMERIC_DSCALE_MAX).contains(&var.dscale),
    ) else {
        return Err(value_overflows_numeric_format());
    };

    let mut bytes = Vec::with_capacity(NUMERIC_HDRSZ + 2 * digits.len());
    if can_be_short(var.dscale, i32::from(weight)) {
        let sign = match header {
            NUMERIC_NEG => NUMERIC_SHORT_SIGN_MASK,
            _ => 0,
        };
        // The 7 low bits of a weight in this range are its sign and value.
        let weight_bits =
            weight as u16 & (NUMERIC_SHORT_WEIGHT_SIGN_MASK | NUMERIC_SHORT_WEIGHT_MASK);
        let dscale = (var.dscale as u16) << NUMERIC_SHORT_DSCALE_SHIFT;
        bytes.extend_from_slice(&(NUMERIC_SHORT | sign | dscale | weight_bits).to_le_bytes());
    } else {
        bytes.extend_from_slice(&(header | var.dscale as u16).to_le_bytes());
        bytes.extend_from_slice(&weight.to_le_bytes());
    }
    for digit in digits {
        bytes.extend_from_slice(&digit.to_le_bytes());
    }
    Ok(datum::blob(bytes))
}

/// `NUMERIC_CAN_BE_SHORT`: whether the short form has room for a display
/// scale and a weight.
fn can_be_short(dscale: i32, weight: i32) -> bool {
    dscale <= NUMERIC_SHORT_DSCALE_MAX
        && (NUMERIC_SHORT_WEIGHT_MIN..=NUMERIC_SHORT_WEIGHT_MAX).contains(&weight)
}

/// `NUMERIC_SIGN` of a finite value, as its bits in the long form.
fn finite_sign(num: Numeric<'_>) -> u16 {
    match num.sign() {
        Sign::Neg => NUMERIC_NEG,
        Sign::Pos => NUMERIC_POS,
        other => panic!("{other:?} is not the sign of a finite numeric"),
    }
}

fn make_nan() -> Value {
    special(NUMERIC_NAN)
}

fn make_pinf() -> Value {
    special(NUMERIC_PINF)
}

fn make_ninf() -> Value {
    special(NUMERIC_NINF)
}

/// The stored form of the special value with the header `header`.
fn special(header: u16) -> Value {
    datum::blob(header.to_le_bytes().to_vec())
}

/// The text of NaN or of an infinity, or None for a finite value.
fn special_text(num: Numeric<'_>) -> Option<&'static str> {
    match num.sign() {
        Sign::PInf => Some("Infinity"),
        Sign::NInf => Some("-Infinity"),
        Sign::NaN => Some("NaN"),
        Sign::Pos | Sign::Neg => None,
    }
}

fn cannot_convert_special(num: Numeric<'_>, type_name: &str) -> LimboError {
    let which = if num.is_nan() { "NaN" } else { "infinity" };
    ereport(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        format!("cannot convert {which} to {type_name}"),
    )
}

fn integer_out_of_range() -> LimboError {
    ereport(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE, "integer out of range")
}

#[cfg(test)]
mod tests;
