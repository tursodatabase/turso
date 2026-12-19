use std::borrow::Cow;
use std::fmt::Write;
use std::iter::Peekable;
use std::str;
use std::str::Chars;

use crate::numeric::{decode_float, format_float, str_to_i64, DecimalDigits, Numeric};
use crate::types::Value;
use crate::vdbe::value::{
    lossy_utf8_len, lossy_utf8_string, sqlite_bytes_prefix, sqlite_text_prefix, TextBuilder,
};
#[cfg(any(test, feature = "fuzz"))]
use crate::vdbe::Register;
use crate::SqlLimits;

#[derive(Default, Clone)]
struct FormatFlags {
    left_justify: bool,
    force_sign: bool,
    space_sign: bool,
    zero_pad: bool,
    alternate: bool,
    comma_sep: bool,
    alt_form_2: bool,
}

struct FormatSpec {
    flags: FormatFlags,
    width: Option<usize>,
    precision: Option<usize>,
    spec_type: char,
}

/// Consume flag characters after '%', returning the FormatFlags.
/// In SQLite, later flags override earlier ones for +/space conflicts.
fn parse_flags(chars: &mut Peekable<Chars>) -> FormatFlags {
    let mut flags = FormatFlags::default();
    while let Some(&c) = chars.peek() {
        match c {
            '-' => {
                flags.left_justify = true;
            }
            '+' => {
                flags.force_sign = true;
                flags.space_sign = false;
            }
            ' ' => {
                flags.space_sign = true;
                flags.force_sign = false;
            }
            '0' => {
                flags.zero_pad = true;
            }
            '#' => {
                flags.alternate = true;
            }
            ',' => {
                flags.comma_sep = true;
            }
            '!' => {
                flags.alt_form_2 = true;
            }
            _ => break,
        }
        chars.next();
    }
    flags
}

/// Parse a decimal integer from the character stream.
fn parse_number(chars: &mut Peekable<Chars>) -> Option<usize> {
    let mut n: usize = 0;
    let mut found = false;
    while let Some(&c) = chars.peek() {
        if let Some(d) = c.to_digit(10) {
            n = n.saturating_mul(10).saturating_add(d as usize);
            found = true;
            chars.next();
        } else {
            break;
        }
    }
    if found {
        Some(n)
    } else {
        None
    }
}

/// Maximum width/precision to prevent OOM from adversarial format strings.
/// SQLite uses int for width and caps output at SQLITE_MAX_LENGTH (1 billion),
/// but we use a tighter limit since f64 only has ~17 meaningful digits anyway.
const MAX_WIDTH: usize = 1_000_000;

/// Parse a full format specifier after the initial '%'.
/// May consume arguments from `values` for `*` width/precision.
fn parse_format_spec(
    chars: &mut Peekable<Chars>,
    values: &[&Value],
    args_index: &mut usize,
) -> FormatSpec {
    let mut flags = parse_flags(chars);

    // Width — SQLite casts * width to C int (int32)
    let width = if chars.peek() == Some(&'*') {
        chars.next();
        let w = get_arg_i64(values, args_index) as i32;
        if w < 0 {
            // Negative width means left-justify
            flags.left_justify = true;
            // SQLite: width = width >= -2147483647 ? -width : 0
            if w > i32::MIN {
                Some(((-w) as usize).min(MAX_WIDTH))
            } else {
                Some(0)
            }
        } else {
            Some((w as usize).min(MAX_WIDTH))
        }
    } else {
        parse_number(chars).map(|w| w.min(MAX_WIDTH))
    };

    // Precision — SQLite casts * precision to C int (int32), then negates if negative.
    // For i32::MIN, negation wraps back to i32::MIN (still negative), treated as 0.
    let precision = if chars.peek() == Some(&'.') {
        chars.next();
        if chars.peek() == Some(&'*') {
            chars.next();
            let p = get_arg_i64(values, args_index) as i32;
            let p = if p < 0 { p.wrapping_neg() } else { p };
            Some((p.max(0) as usize).min(MAX_WIDTH))
        } else {
            Some(parse_number(chars).unwrap_or(0).min(MAX_WIDTH))
        }
    } else {
        None
    };

    // Skip length modifiers (l, ll, h, hh) - ignored in SQL context
    while matches!(chars.peek(), Some(&'l') | Some(&'h')) {
        chars.next();
    }

    // Type character
    let spec_type = chars.next().unwrap_or('\0');

    FormatSpec {
        flags,
        width,
        precision,
        spec_type,
    }
}

// ── Coercion helpers ────────────────────────────────────────────

/// Get the next argument as i64 (for * width/precision), advancing args_index.
fn get_arg_i64(args: &[&Value], args_index: &mut usize) -> i64 {
    if *args_index >= args.len() {
        return 0;
    }
    let val = coerce_to_i64(args[*args_index]);
    *args_index += 1;
    val
}

/// Coerce a Value to i64 for integer specifiers.
fn coerce_to_i64(value: &Value) -> i64 {
    match value {
        Value::Numeric(Numeric::Integer(i)) => *i,
        Value::Numeric(Numeric::Float(f)) => f64::from(*f) as i64,
        Value::Text(t) => str_to_i64(t.as_str()).unwrap_or(0),
        Value::Blob(b) => {
            let s = String::from_utf8_lossy(b);
            str_to_i64(s.as_ref()).unwrap_or(0)
        }
        Value::Null => 0,
    }
}

/// Coerce a Value to f64 for float specifiers.
fn coerce_to_f64(value: &Value) -> f64 {
    match value {
        Value::Numeric(Numeric::Float(f)) => f64::from(*f),
        _ => match Option::<Numeric>::from(value) {
            Some(Numeric::Integer(i)) => i as f64,
            Some(Numeric::Float(f)) => f.into(),
            None => 0.0,
        },
    }
}

/// Coerce a Value to String for string specifiers.
fn coerce_to_string(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::Numeric(Numeric::Integer(i)) => i.to_string(),
        Value::Numeric(Numeric::Float(f)) => format_float(f64::from(*f)),
        // SQLite reads a string argument as a C string, so the string ends at
        // the first NUL.
        Value::Text(t) => sqlite_text_prefix(t.as_str()).to_string(),
        Value::Blob(b) => sqlite_text_prefix(&String::from_utf8_lossy(b)).to_string(),
    }
}

// ── Formatting helpers ──────────────────────────────────────────

/// Insert comma separators into a digit string (e.g. "1234567" → "1,234,567").
fn insert_commas(digits: &str) -> String {
    let bytes = digits.as_bytes();
    let len = bytes.len();
    if len <= 3 {
        return digits.to_string();
    }
    let mut result = String::with_capacity(len + len / 3);
    let first_group = len % 3;
    if first_group > 0 {
        result.push_str(&digits[..first_group]);
    }
    for chunk in digits.as_bytes()[first_group..].chunks(3) {
        if !result.is_empty() {
            result.push(',');
        }
        // digits is always ASCII [0-9], guaranteed valid UTF-8
        result.push_str(str::from_utf8(chunk).expect("digit string is ASCII"));
    }
    result
}

impl FormatFlags {
    /// Compute sign prefix for a numeric value.
    fn sign_prefix(&self, negative: bool) -> &'static str {
        if negative {
            "-"
        } else if self.force_sign {
            "+"
        } else if self.space_sign {
            " "
        } else {
            ""
        }
    }

    /// The most significant digits of a float: SQLite's sqlite3FpDecode uses
    /// 16 significant digits, or 26 with the ! flag.
    fn max_significant_digits(&self) -> usize {
        if self.alt_form_2 {
            26
        } else {
            16
        }
    }
}

/// Strip trailing zeros from a decimal number string, but always keep at least
/// one digit after the decimal point. E.g. "3.140000" → "3.14", "1.000000" → "1.0".
/// If there is no decimal point, appends ".0".
fn ensure_decimal_strip_zeros(s: &str) -> String {
    if s.contains('.') {
        let trimmed = s.trim_end_matches('0');
        // Keep at least one digit after '.'
        if trimmed.ends_with('.') {
            format!("{trimmed}0")
        } else {
            trimmed.to_string()
        }
    } else {
        format!("{s}.0")
    }
}

/// Build exponential mantissa from decoded digits: first digit, optional '.',
/// then `precision` more digits (sqlite3.c:32581-32602 in etEXP path).
/// Returns (mantissa_string, flag_dp).
// Inlined: a call here made printf('%e') slower.
#[inline(always)]
fn build_exp_mantissa(digits: &[u8], precision: usize, flags: &FormatFlags) -> (String, bool) {
    // The first digit, the point, the digits after the point, and the
    // exponent that the callers append: "e", a sign and at most 4 digits.
    let mut mantissa = String::with_capacity(precision + 8);
    let flag_dp = precision > 0 || flags.alternate || flags.alt_form_2;
    push_fixed_digits(&mut mantissa, digits, 1, precision, flag_dp);
    (mantissa, flag_dp)
}

/// SQLite RTZ (Remove Trailing Zeros) — strip trailing zeros after the decimal
/// point. If `keep_dot_zero` is true (alt_form_2 / `!` flag), a bare "." becomes
/// ".0"; otherwise the dot is also removed. (sqlite3.c:32604-32613)
fn strip_trailing_zeros(s: &mut String, keep_dot_zero: bool) {
    s.truncate(s.trim_end_matches('0').len());
    if s.ends_with('.') {
        if keep_dot_zero {
            s.push('0');
        } else {
            s.truncate(s.trim_end_matches('.').len());
        }
    }
}

/// Pad a digit string to at least `min_digits` characters with leading zeros.
fn pad_with_zeros(digits: String, min_digits: usize) -> String {
    if digits.len() < min_digits {
        "0".repeat(min_digits - digits.len()) + &digits
    } else {
        digits
    }
}

/// Decode the float `r >= 0` as SQLite's `sqlite3FpDecode` does, with
/// [decode_float] for a finite non-zero `r`. Returns the significant digits as
/// ASCII bytes and the number of digits before the decimal point.
///
/// * `i_round` – for `%f` pass `-(precision as i32)`, for `%e` pass
///   `precision + 1`, for `%g` pass `precision`.
/// * `max_round` – typically 16 (or 26 with `!` flag).
fn fp_decode(r: f64, i_round: i32, max_round: usize) -> (DecimalDigits, i32) {
    debug_assert!(r >= 0.0);

    if r == 0.0 {
        return (DecimalDigits::new(0), 1);
    }

    // SQLite (sqlite3.c:32502-32505): infinity with zero-pad is represented
    // as digit '9' at decimal position 1000 (i.e. 9 * 10^999).
    if r.is_infinite() {
        return (DecimalDigits::new(9), 1000);
    }
    decode_float(r, i_round, max_round)
}

/// Build a fixed-point decimal string from a positive float, extracting
/// significant digits via `fp_decode` (a faithful port of SQLite's
/// `sqlite3FpDecode`) then placing them according to the `etFLOAT` layout.
fn format_fixed_from_digits(abs_f: f64, precision: usize, max_sig: usize) -> String {
    let (digits, dp) = fp_decode(abs_f, -(precision as i32), max_sig);
    let mut result = String::with_capacity(dp.max(1) as usize + 1 + precision);
    push_fixed_digits(&mut result, &digits, dp, precision, precision > 0);
    result
}

/// Append the number whose significant digits are `digits` (ASCII), with `dp`
/// digits before the decimal point, in the etFLOAT layout of SQLite
/// (sqlite3.c:32581-32602): the integer digits, or "0" when `dp <= 0`, then a
/// point when `point` is true, then `frac_digits` digits after the point.
// Inlined: a call here made printf('%f') and printf('%g') slower.
#[inline(always)]
fn push_fixed_digits(out: &mut String, digits: &[u8], dp: i32, frac_digits: usize, point: bool) {
    // The index of the next digit; a zero goes out for each digit past the end.
    let mut j: usize = 0;
    if dp <= 0 {
        out.push('0');
    } else {
        for _ in 0..dp {
            if j < digits.len() {
                out.push(digits[j] as char);
                j += 1;
            } else {
                out.push('0');
            }
        }
    }
    if point {
        out.push('.');
    }
    // Zeros between the point and the first significant digit of a number < 1.
    let mut e2 = dp;
    let mut frac_remaining = frac_digits;
    while e2 < 0 && frac_remaining > 0 {
        out.push('0');
        frac_remaining -= 1;
        e2 += 1;
    }
    while frac_remaining > 0 {
        if j < digits.len() {
            out.push(digits[j] as char);
            j += 1;
        } else {
            out.push('0');
        }
        frac_remaining -= 1;
    }
}

// ── Per-specifier formatters ────────────────────────────────────

impl FormatSpec {
    fn format_signed_int(&self, output: &mut TextBuilder, value: &Value) {
        let i = coerce_to_i64(value);
        self.write_decimal(output, self.flags.sign_prefix(i < 0), i.unsigned_abs());
    }

    fn format_unsigned_int(&self, output: &mut TextBuilder, value: &Value) {
        self.write_decimal(output, "", coerce_to_i64(value) as u64);
    }

    fn format_hex(&self, output: &mut TextBuilder, value: &Value) {
        let u = coerce_to_i64(value) as u64;
        let digits = if self.uppercase() {
            format!("{u:X}")
        } else {
            format!("{u:x}")
        };
        // SQLite: %p always uses lowercase "0x" prefix even with uppercase digits.
        // %X uses "0X". Both from aPrefix[] in sqlite3.c:32037.
        let prefix = if self.spec_type == 'X' { "0X" } else { "0x" };
        self.write_radix_digits(output, u, digits, prefix);
    }

    fn format_octal(&self, output: &mut TextBuilder, value: &Value) {
        let u = coerce_to_i64(value) as u64;
        self.write_radix_digits(output, u, format!("{u:o}"), "0");
    }

    fn format_float_decimal(&self, output: &mut TextBuilder, value: &Value) {
        let f = coerce_to_f64(value);
        if self.format_special_float(output, f) {
            return;
        }

        // Cap precision to avoid extreme allocations
        let precision = self.precision.unwrap_or(6).min(1000);
        let negative = f < 0.0;
        let abs_f = f.abs();
        let max_sig = self.flags.max_significant_digits();

        // Build the base decimal string using digit extraction (matches SQLite's
        // sqlite3FpDecode + etFLOAT formatting).
        let formatted = if self.flags.alt_form_2 && precision == 0 {
            // %!.0f: force decimal point with one zero, e.g. "3.0"
            let mut s = format_fixed_from_digits(abs_f, 0, max_sig);
            s.push_str(".0");
            s
        } else if precision == 0 {
            let mut s = format_fixed_from_digits(abs_f, 0, max_sig);
            if self.flags.alternate {
                s.push('.');
            }
            s
        } else {
            let s = format_fixed_from_digits(abs_f, precision, max_sig);
            if self.flags.alt_form_2 {
                ensure_decimal_strip_zeros(&s)
            } else {
                s
            }
        };
        let content = self.add_float_commas(formatted);

        // SQLite 3.51+ (sqlite3.c:32520-32532): Suppress minus sign for %f with #
        // when displayed value is zero and no +/space flag is set.
        let flags = &self.flags;
        let negative = if negative && flags.alternate && !flags.force_sign && !flags.space_sign {
            !content.bytes().all(|b| b == b'0' || b == b'.' || b == b',')
        } else {
            negative
        };

        self.write_float(output, flags.sign_prefix(negative), &content);
    }

    fn format_exponential(&self, output: &mut TextBuilder, value: &Value) {
        let f = coerce_to_f64(value);
        if self.format_special_float(output, f) {
            return;
        }

        let precision = self.precision.unwrap_or(6).min(1000);
        let negative = f < 0.0;
        let abs_f = f.abs();
        let max_sig = self.flags.max_significant_digits();

        // Use fp_decode with iRound = precision+1 (total significant digits for %e)
        let i_round = (precision + 1) as i32;
        let (digits, dp) = fp_decode(abs_f, i_round, max_sig);
        let exp = dp - 1;

        let (mut mantissa, flag_dp) = build_exp_mantissa(&digits, precision, &self.flags);

        // RTZ (remove trailing zeros): only with ! flag for %e (sqlite3.c:32557)
        if self.flags.alt_form_2 && flag_dp {
            strip_trailing_zeros(&mut mantissa, true);
        }

        self.push_exponent(&mut mantissa, exp);
        self.write_float(output, self.flags.sign_prefix(negative), &mantissa);
    }

    fn format_general(&self, output: &mut TextBuilder, value: &Value) {
        let f = coerce_to_f64(value);
        if self.format_special_float(output, f) {
            return;
        }

        // SQLite: if precision == 0, set to 1 (line 32491)
        let precision = self.precision.unwrap_or(6).clamp(1, 1000);
        let negative = f < 0.0;
        let abs_f = f.abs();
        let max_sig = self.flags.max_significant_digits();

        // Call fp_decode with iRound = precision (significant digits for %g)
        let (digits, dp) = fp_decode(abs_f, precision as i32, max_sig);
        let exp = dp - 1;

        // SQLite: precision-- then check (lines 32547-32555)
        let precision = precision - 1;
        // flag_rtz for generic: ON unless # flag (line 32549)
        let flag_rtz = !self.flags.alternate;

        let use_exp = exp < -4 || exp > precision as i32;

        let content = if use_exp {
            // ── Exponential notation ──────────────────────────────────
            let (mut mantissa, flag_dp) = build_exp_mantissa(&digits, precision, &self.flags);
            if flag_rtz && flag_dp {
                strip_trailing_zeros(&mut mantissa, self.flags.alt_form_2);
            }
            self.push_exponent(&mut mantissa, exp);
            mantissa
        } else {
            // ── Fixed-point notation ──────────────────────────────────
            // SQLite: precision = precision - exp (line 32553), giving digits after decimal
            let frac_precision = if precision as i32 > exp {
                (precision as i32 - exp) as usize
            } else {
                0
            };

            let flag_dp = frac_precision > 0 || self.flags.alternate || self.flags.alt_form_2;
            let mut s = String::with_capacity(dp.max(1) as usize + 1 + frac_precision);
            push_fixed_digits(&mut s, &digits, dp, frac_precision, flag_dp);

            if flag_rtz && flag_dp {
                strip_trailing_zeros(&mut s, self.flags.alt_form_2);
            }

            s
        };
        let content = self.add_float_commas(content);

        self.write_float(output, self.flags.sign_prefix(negative), &content);
    }

    fn format_string(&self, output: &mut TextBuilder, value: &Value) -> crate::Result<()> {
        // For blobs, truncate at the first NUL byte (SQLite behavior) before
        // the lossy conversion, so a large suffix cannot reject a short text.
        let Some(text) = text_prefix_for_printf(
            value,
            output.remaining(),
            self.precision,
            self.flags.alt_form_2,
        )?
        else {
            // SQLite prints NULL as an empty string, so width still pads it.
            self.write_text(output, "");
            return Ok(());
        };
        self.write_text(output, self.truncate_to_precision(&text));
        Ok(())
    }

    fn format_char(&self, output: &mut TextBuilder, value: &Value) {
        // In SQLite SQL context, %c takes the first character of the string representation
        let c = match value {
            Value::Text(t) => t.value.chars().next().unwrap_or('\0'),
            Value::Blob(b) => first_lossy_char(b.as_slice()),
            _ => {
                let s = coerce_to_string(value);
                s.chars().next().unwrap_or('\0')
            }
        };

        // Precision on %c repeats the character that many times (default 1).
        // Width for %c counts characters, not UTF-8 bytes.
        let repeat = self.precision.unwrap_or(1).max(1);
        let width = self.width.unwrap_or(0);
        let pad_len = width.saturating_sub(repeat);
        let Some(content_bytes) = c.len_utf8().checked_mul(repeat) else {
            output.fail_too_big();
            return;
        };
        let Some(total_bytes) = content_bytes.checked_add(pad_len) else {
            output.fail_too_big();
            return;
        };
        if total_bytes > output.remaining() {
            output.fail_too_big();
            return;
        }
        if self.flags.left_justify {
            for _ in 0..repeat {
                output.push(c);
            }
            for _ in 0..pad_len {
                output.push(' ');
            }
        } else {
            for _ in 0..pad_len {
                output.push(' ');
            }
            for _ in 0..repeat {
                output.push(c);
            }
        }
    }

    fn format_sql_quote(&self, output: &mut TextBuilder, value: &Value) -> crate::Result<()> {
        // %q: double single quotes; NULL → (NULL). Supports width/precision.
        // %#q: also escape control characters as \uXXXX.
        match value {
            Value::Null => self.write_text(output, self.truncate_to_precision("(NULL)")),
            _ => {
                let Some(s) = text_prefix_for_printf(
                    value,
                    output.remaining(),
                    self.precision,
                    self.flags.alt_form_2,
                )?
                else {
                    return Ok(());
                };
                let s = self.truncate_to_precision(&s);
                if sql_quote_len(s, self.flags.alternate) > output.remaining() {
                    output.fail_too_big();
                    return Ok(());
                }
                let mut escaped = s.replace('\'', "''");
                if self.flags.alternate {
                    escaped = escape_control_chars(&escaped);
                }
                self.write_text(output, &escaped);
            }
        }
        Ok(())
    }

    fn format_sql_quote_wrap(&self, output: &mut TextBuilder, value: &Value) -> crate::Result<()> {
        // %Q: like %q but wrapped in quotes; NULL → unquoted NULL. Supports width/precision.
        // %#Q: also escape control characters as \uXXXX.
        match value {
            Value::Null => self.write_text(output, self.truncate_to_precision("NULL")),
            _ => {
                let Some(s) = text_prefix_for_printf(
                    value,
                    output.remaining(),
                    self.precision,
                    self.flags.alt_form_2,
                )?
                else {
                    return Ok(());
                };
                let s = self.truncate_to_precision(&s);
                let use_unistr = self.flags.alternate && s.bytes().any(|b| b <= 0x1f);
                let quoted_len = sql_quote_len(s, self.flags.alternate)
                    .saturating_add(if use_unistr { 10 } else { 2 });
                if quoted_len > output.remaining() {
                    output.fail_too_big();
                    return Ok(());
                }
                let mut escaped = s.replace('\'', "''");
                if self.flags.alternate {
                    escaped = escape_control_chars(&escaped);
                }
                let mut quoted = String::new();
                quoted
                    .try_reserve_exact(quoted_len)
                    .map_err(|_| crate::LimboError::OutOfMemory)?;
                if use_unistr {
                    quoted.push_str("unistr('");
                } else {
                    quoted.push('\'');
                }
                quoted.push_str(&escaped);
                if use_unistr {
                    quoted.push_str("')");
                } else {
                    quoted.push('\'');
                }
                self.write_text(output, &quoted);
            }
        }
        Ok(())
    }

    fn format_sql_identifier(&self, output: &mut TextBuilder, value: &Value) -> crate::Result<()> {
        // %w: double double-quotes (no wrapping quotes in SQL context); NULL → (NULL).
        match value {
            Value::Null => self.write_text(output, self.truncate_to_precision("(NULL)")),
            _ => {
                let Some(s) = text_prefix_for_printf(
                    value,
                    output.remaining(),
                    self.precision,
                    self.flags.alt_form_2,
                )?
                else {
                    return Ok(());
                };
                let s = self.truncate_to_precision(&s);
                let escaped_len = s
                    .bytes()
                    .filter(|byte| *byte == b'"')
                    .count()
                    .saturating_add(s.len());
                if escaped_len > output.remaining() {
                    output.fail_too_big();
                    return Ok(());
                }
                let escaped = s.replace('"', "\"\"");
                self.write_text(output, &escaped);
            }
        }
        Ok(())
    }

    fn format_ordinal(&self, output: &mut TextBuilder, value: &Value) {
        // %r: format integer as ordinal (1st, 2nd, 3rd, 4th, ...)
        let i = coerce_to_i64(value);
        let abs = i.unsigned_abs();
        let suffix = match (abs % 100, abs % 10) {
            (11..=13, _) => "th",
            (_, 1) => "st",
            (_, 2) => "nd",
            (_, 3) => "rd",
            _ => "th",
        };
        // Precision is the total width of digits+suffix, not just digits.
        let digit_prec = self.precision.map_or(1, |p| p.saturating_sub(suffix.len()));
        let digits = pad_with_zeros(abs.to_string(), digit_prec);
        // Zero-pad: pad the digit portion to fill width (0 overrides - like integers)
        let content = format!("{digits}{suffix}");
        self.write_integer(output, self.flags.sign_prefix(i < 0), &content);
    }

    /// Append the decimal digits of `n` after `prefix`, with the precision,
    /// the comma flag and the width of an integer specifier.
    fn write_decimal(&self, output: &mut TextBuilder, prefix: &str, n: u64) {
        let digits = pad_with_zeros(n.to_string(), self.precision.unwrap_or(1));
        if self.flags.comma_sep && self.flags.zero_pad {
            // SQLite: zero-pad digits to (width - prefix.len()), then insert commas.
            // Commas are not counted in the width. Left-justify is ignored when
            // both comma and zero-pad are set.
            let digit_target = self.width.unwrap_or(0).saturating_sub(prefix.len());
            output.push_str(prefix);
            output.push_str(&insert_commas(&pad_with_zeros(digits, digit_target)));
        } else if self.flags.comma_sep {
            self.write_integer(output, prefix, &insert_commas(&digits));
        } else {
            self.write_integer(output, prefix, &digits);
        }
    }

    /// Append `digits`, the hexadecimal or octal digits of `u`, with the
    /// precision and the width. With the # flag, `alternate_prefix` goes
    /// before the digits of a value that is not zero.
    fn write_radix_digits(
        &self,
        output: &mut TextBuilder,
        u: u64,
        digits: String,
        alternate_prefix: &str,
    ) {
        let padded = pad_with_zeros(digits, self.precision.unwrap_or(1));

        // SQLite always adds the prefix with # flag when value is non-zero,
        // even if precision padding already added leading zeros.
        let prefix = if self.flags.alternate && u != 0 {
            alternate_prefix
        } else {
            ""
        };

        // In SQLite, when # and 0 flags are both set, width applies to digits only
        // and the prefix is added on top (not counted in width).
        if self.flags.zero_pad && !prefix.is_empty() {
            output.push_str(prefix);
            output.push_str(&pad_with_zeros(padded, self.width.unwrap_or(0)));
        } else {
            self.write_integer(output, prefix, &padded);
        }
    }

    /// Handle NaN and non-zero_pad Infinity for float specifiers, and return
    /// whether `f` is one of them (sqlite3.c:32497-32518).
    /// NaN: zero_pad → "null", otherwise → "NaN"
    /// Infinity (non-zero_pad): "Inf"/"-Inf"/"+Inf"
    /// Infinity with zero_pad is NOT handled here — it falls through to normal
    /// formatting where fp_decode returns digits=[9], dp=1000 (sqlite3.c:32502-32505).
    fn format_special_float(&self, output: &mut TextBuilder, f: f64) -> bool {
        if f.is_nan() {
            let text = if self.flags.zero_pad { "null" } else { "NaN" };
            self.write_text(output, text);
            return true;
        }
        if !f.is_infinite() || self.flags.zero_pad {
            return false;
        }
        // Width padding uses spaces only (SQLite breaks out before zero-pad code).
        self.apply_width(output, self.flags.sign_prefix(f < 0.0), "Inf", false);
        true
    }

    /// Apply the comma flag to the integer part of the text of a float. A
    /// text in exponential notation without a decimal point does not change.
    fn add_float_commas(&self, text: String) -> String {
        if !self.flags.comma_sep {
            return text;
        }
        if let Some(dot_pos) = text.find('.') {
            let int_part = &text[..dot_pos];
            let frac_part = &text[dot_pos..];
            insert_commas(int_part) + frac_part
        } else if !text.contains('e') && !text.contains('E') {
            insert_commas(&text)
        } else {
            text
        }
    }

    /// Append the exponent of a float: 'e' ('E' for %E and %G), the sign and
    /// at least two digits.
    fn push_exponent(&self, mantissa: &mut String, exp: i32) {
        mantissa.push(if self.uppercase() { 'E' } else { 'e' });
        write!(mantissa, "{exp:+03}").unwrap();
    }

    /// Whether the specifier writes uppercase letters: the digits of %X and
    /// %p, and the exponent of %E and %G.
    fn uppercase(&self) -> bool {
        matches!(self.spec_type, 'X' | 'p' | 'E' | 'G')
    }

    /// Truncate a string to at most `precision` units: bytes by default,
    /// characters with the ! flag, as SQLite counts them. Byte truncation
    /// floors to a character boundary — Text values are UTF-8 strings, so the
    /// partial code point SQLite emits when precision splits one cannot be
    /// represented.
    fn truncate_to_precision<'a>(&self, s: &'a str) -> &'a str {
        let Some(prec) = self.precision else {
            return s;
        };
        if self.flags.alt_form_2 {
            if let Some((byte_idx, _)) = s.char_indices().nth(prec) {
                &s[..byte_idx]
            } else {
                s
            }
        } else if prec >= s.len() {
            s
        } else {
            let mut end = prec;
            while end > 0 && !s.is_char_boundary(end) {
                end -= 1;
            }
            &s[..end]
        }
    }

    /// Apply width padding to the integer `digits` after `sign_prefix`. The
    /// `0` flag takes priority over `-`, as for the SQLite integer specifiers
    /// %d/%u/%x/%o.
    fn write_integer(&self, output: &mut TextBuilder, sign_prefix: &str, digits: &str) {
        self.apply_width(output, sign_prefix, digits, self.flags.zero_pad);
    }

    /// Apply width padding to the text of a float after `sign_prefix`. The `-`
    /// flag takes priority over `0`, per standard C behavior.
    fn write_float(&self, output: &mut TextBuilder, sign_prefix: &str, content: &str) {
        let zeros = self.flags.zero_pad && !self.flags.left_justify;
        self.apply_width(output, sign_prefix, content, zeros);
    }

    /// Apply width padding to `text`. The zero-pad flag is ignored for text.
    fn write_text(&self, output: &mut TextBuilder, text: &str) {
        self.apply_width(output, "", text, false);
    }

    /// Apply width padding to content. `sign_prefix` is prepended before content
    /// and is part of the total width calculation. When `zeros` is true, zeros
    /// go between `sign_prefix` and content. Else spaces go after content with
    /// the `-` flag, or before `sign_prefix` without it.
    fn apply_width(&self, output: &mut TextBuilder, sign_prefix: &str, content: &str, zeros: bool) {
        // Width counts bytes by default and characters with the ! flag, as
        // SQLite measures it.
        let measure = |t: &str| {
            if self.flags.alt_form_2 {
                t.chars().count()
            } else {
                t.len()
            }
        };
        let total_len = measure(sign_prefix) + measure(content);
        let w = self.width.unwrap_or(0);
        if total_len >= w {
            output.push_str(sign_prefix);
            output.push_str(content);
            return;
        }
        let pad_len = w - total_len;
        if zeros {
            output.push_str(sign_prefix);
            for _ in 0..pad_len {
                output.push('0');
            }
            output.push_str(content);
        } else if self.flags.left_justify {
            output.push_str(sign_prefix);
            output.push_str(content);
            for _ in 0..pad_len {
                output.push(' ');
            }
        } else {
            for _ in 0..pad_len {
                output.push(' ');
            }
            output.push_str(sign_prefix);
            output.push_str(content);
        }
    }
}

/// The first character of the lossy UTF-8 conversion of `bytes`, inspecting
/// at most one UTF-8 sequence.
fn first_lossy_char(bytes: &[u8]) -> char {
    let Some(&first) = bytes.first() else {
        return '\0';
    };
    if first < 0x80 {
        return first as char;
    }
    let width = match first {
        0xC2..=0xDF => 2,
        0xE0..=0xEF => 3,
        0xF0..=0xF4 => 4,
        _ => 1,
    };
    let end = bytes.len().min(width);
    std::str::from_utf8(&bytes[..end])
        .ok()
        .and_then(|text| text.chars().next())
        .unwrap_or('\u{FFFD}')
}

/// The text prefix that printf reads for a value, truncated to `precision`
/// bytes or characters before it is materialized. A BLOB is converted chunk
/// by chunk, so a precision-limited result never converts the whole value and
/// a valid truncated result is not rejected because the source is larger.
fn text_prefix_for_printf<'a>(
    value: &'a Value,
    max_bytes: usize,
    precision: Option<usize>,
    char_precision: bool,
) -> crate::Result<Option<Cow<'a, str>>> {
    match value {
        Value::Null => Ok(None),
        Value::Text(text) => Ok(Some(Cow::Borrowed(sqlite_text_prefix(text.as_str())))),
        Value::Blob(blob) => {
            let bytes = printf_blob_scan(blob, max_bytes, precision, char_precision);
            let Some(precision) = precision else {
                if lossy_utf8_len(bytes) > max_bytes {
                    return Err(crate::LimboError::TooBig);
                }
                return Ok(Some(Cow::Owned(lossy_utf8_string(bytes)?)));
            };
            let mut out = String::new();
            if char_precision {
                let mut chars = 0usize;
                'chars: for chunk in bytes.utf8_chunks() {
                    for ch in chunk.valid().chars() {
                        if chars >= precision {
                            break 'chars;
                        }
                        out.try_reserve(ch.len_utf8())
                            .map_err(|_| crate::LimboError::OutOfMemory)?;
                        out.push(ch);
                        chars += 1;
                        if out.len() > max_bytes {
                            return Err(crate::LimboError::TooBig);
                        }
                        if chars >= precision {
                            break 'chars;
                        }
                    }
                    if !chunk.invalid().is_empty() && chars < precision {
                        out.try_reserve(3)
                            .map_err(|_| crate::LimboError::OutOfMemory)?;
                        out.push('\u{FFFD}');
                        chars += 1;
                        if out.len() > max_bytes {
                            return Err(crate::LimboError::TooBig);
                        }
                        if chars >= precision {
                            break 'chars;
                        }
                    }
                }
            } else {
                'bytes: for chunk in bytes.utf8_chunks() {
                    for ch in chunk.valid().chars() {
                        if out.len().saturating_add(ch.len_utf8()) > precision {
                            break 'bytes;
                        }
                        out.try_reserve(ch.len_utf8())
                            .map_err(|_| crate::LimboError::OutOfMemory)?;
                        out.push(ch);
                        if out.len() > max_bytes {
                            return Err(crate::LimboError::TooBig);
                        }
                    }
                    if !chunk.invalid().is_empty() {
                        if out.len().saturating_add(3) > precision {
                            break 'bytes;
                        }
                        out.try_reserve(3)
                            .map_err(|_| crate::LimboError::OutOfMemory)?;
                        out.push('\u{FFFD}');
                        if out.len() > max_bytes {
                            return Err(crate::LimboError::TooBig);
                        }
                    }
                }
            }
            Ok(Some(Cow::Owned(out)))
        }
        other => Ok(other.cast_text_ref()),
    }
}

/// The leading part of a BLOB that printf inspects for `precision`, cut to
/// the most bytes that can affect the converted prefix or prove the result
/// too big, and then ended at the first NUL byte.
fn printf_blob_scan(
    blob: &[u8],
    max_bytes: usize,
    precision: Option<usize>,
    char_precision: bool,
) -> &[u8] {
    let bound = match (precision, char_precision) {
        // Without precision, a prefix longer than the limit is too big.
        (None, _) => max_bytes.saturating_add(1),
        // Each output character consumes at most 4 input bytes.
        (Some(precision), true) => precision
            .min(max_bytes.saturating_add(1))
            .saturating_mul(4)
            .saturating_add(4),
        (Some(precision), false) => {
            if precision > max_bytes.saturating_add(3) {
                max_bytes.saturating_add(4)
            } else {
                precision.saturating_add(4)
            }
        }
    };
    sqlite_bytes_prefix(&blob[..blob.len().min(bound)])
}

/// The length of `s` after %q/%Q quote doubling and, with `alternate`,
/// control-character escaping.
fn sql_quote_len(s: &str, alternate: bool) -> usize {
    s.bytes().fold(0usize, |len, byte| {
        len.saturating_add(match byte {
            b'\'' => 2,
            1..=0x1f | 0x7f if alternate => 6,
            b'\\' if alternate => 2,
            _ => 1,
        })
    })
}

/// Escape control characters (0x00-0x1f, 0x7f) as \uXXXX for %#q/%#Q.
fn escape_control_chars(s: &str) -> String {
    let mut result = String::with_capacity(s.len());
    for c in s.chars() {
        if c.is_ascii_control() {
            write!(result, "\\u{:04x}", c as u32).unwrap();
        } else if c == '\\' {
            result.push_str("\\\\");
        } else {
            result.push(c);
        }
    }
    result
}

// ── Main entry point ────────────────────────────────────────────

#[cfg(any(test, feature = "fuzz"))]
pub fn exec_printf(values: &[Register]) -> crate::Result<Value> {
    if values.is_empty() {
        return Ok(Value::Null);
    }
    let args: Vec<&Value> = values[1..].iter().map(|r| r.get_value()).collect();
    exec_printf_values(values[0].get_value(), &args)
}

/// The C type a sqlite3_mprintf-style caller passes for one argument slot,
/// in order. Derived from the same specifier grammar the engine formats
/// with, so the C API's va_list walk cannot drift from the formatter:
/// varargs.c pulls exactly these types and the bridge feeds the values back
/// into exec_printf_values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrintfCArg {
    Int32,
    /// u/o/x/X without a length modifier: an unsigned int, zero-extended.
    Uint32,
    Int64,
    Double,
    Text,
    /// %z: text whose pointer the caller yields; freed after use.
    OwnedText,
    /// %c: a character code in the C API, rendered as that character.
    CharCode,
}

/// The sequence of C argument types `format` consumes: for each conversion,
/// an Int32 for a `*` width, an Int32 for a `.*` precision, then the
/// conversion's own argument. Stops at an unknown conversion, where the
/// engine stops formatting too.
pub fn printf_c_arg_plan(format: &str) -> Vec<PrintfCArg> {
    let mut plan = Vec::new();
    let mut chars = format.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '%' {
            continue;
        }
        if chars.peek() == Some(&'%') {
            chars.next();
            continue;
        }
        parse_flags(&mut chars);
        if chars.peek() == Some(&'*') {
            chars.next();
            plan.push(PrintfCArg::Int32);
        } else {
            parse_number(&mut chars);
        }
        if chars.peek() == Some(&'.') {
            chars.next();
            if chars.peek() == Some(&'*') {
                chars.next();
                plan.push(PrintfCArg::Int32);
            } else {
                parse_number(&mut chars);
            }
        }
        let mut longs = 0;
        while matches!(chars.peek(), Some(&'l') | Some(&'h')) {
            if chars.peek() == Some(&'l') {
                longs += 1;
            }
            chars.next();
        }
        match chars.next() {
            Some('d' | 'i' | 'r') => plan.push(if longs >= 1 {
                PrintfCArg::Int64
            } else {
                PrintfCArg::Int32
            }),
            Some('u' | 'o' | 'x' | 'X') => plan.push(if longs >= 1 {
                PrintfCArg::Int64
            } else {
                PrintfCArg::Uint32
            }),
            Some('f' | 'e' | 'E' | 'g' | 'G') => plan.push(PrintfCArg::Double),
            Some('s' | 'q' | 'Q' | 'w') => plan.push(PrintfCArg::Text),
            Some('z') => plan.push(PrintfCArg::OwnedText),
            Some('c') => plan.push(PrintfCArg::CharCode),
            Some('p') => plan.push(PrintfCArg::Int64),
            Some('n') | None => {}
            _ => break,
        }
    }
    plan
}

/// Value-level entry point, shared by the SQL printf()/format() functions
/// and the C API's sqlite3_mprintf/sqlite3_snprintf bridge so there is a
/// single formatting implementation.
pub fn exec_printf_values(format: &Value, args: &[&Value]) -> crate::Result<Value> {
    exec_printf_values_with_limit(format, args, SqlLimits::new().value_bytes())
}

/// [exec_printf_values] with an explicit value limit. Every temporary that the
/// format can grow is checked before it allocates.
pub(super) fn exec_printf_values_with_limit(
    format: &Value,
    args: &[&Value],
    limit: usize,
) -> crate::Result<Value> {
    // SQLite converts the format argument to text if not already text, and
    // reads it as a C string, so it ends at the first NUL.
    let Some(format_str) = format.try_text_prefix(limit)? else {
        return Ok(Value::Null);
    };

    let mut result = TextBuilder::with_limit(limit);
    let mut args_index = 0;
    let mut chars = format_str.chars().peekable();
    if format_str.is_empty() {
        return Ok(Value::Null);
    }

    // Track whether any output or specifier processing happened. SQLite's
    // internal StrAccum buffer stays NULL until something triggers allocation
    // (any literal text, %%, trailing %, or any specifier including %n).
    // When an unknown specifier triggers early return before any allocation,
    // the result is NULL. Otherwise it's the accumulated text (possibly "").
    let mut touched = false;

    while let Some(c) = chars.next() {
        if c != '%' {
            touched = true;
            result.push(c);
            continue;
        }

        // Check for %%
        if chars.peek() == Some(&'%') {
            touched = true;
            chars.next();
            result.push('%');
            continue;
        }

        // Trailing '%' at end of format string is preserved
        if chars.peek().is_none() {
            result.push('%');
            break;
        }

        // Parse the full format specifier
        let spec = parse_format_spec(&mut chars, args, &mut args_index);

        // Width is a lower bound on the output of every specifier that writes
        // anything, and precision is a lower bound for these types. Check
        // them before a temporary of that size is built.
        if !matches!(spec.spec_type, 'n' | '\0') && spec.width.unwrap_or(0) > result.remaining() {
            return Err(crate::LimboError::TooBig);
        }
        if matches!(spec.spec_type, 'c' | 'd' | 'i' | 'u' | 'x' | 'X' | 'o')
            && spec.precision.unwrap_or(0) > result.remaining()
        {
            return Err(crate::LimboError::TooBig);
        }
        // Get the argument value (or use NULL if missing)
        let needs_arg = !matches!(spec.spec_type, 'n' | '\0');
        let null_val = Value::Null;
        let arg = if needs_arg {
            if args_index < args.len() {
                let v = args[args_index];
                args_index += 1;
                v
            } else {
                &null_val
            }
        } else {
            &null_val
        };

        match spec.spec_type {
            'd' | 'i' => spec.format_signed_int(&mut result, arg),
            'u' => spec.format_unsigned_int(&mut result, arg),
            'f' => spec.format_float_decimal(&mut result, arg),
            'e' | 'E' => spec.format_exponential(&mut result, arg),
            'g' | 'G' => spec.format_general(&mut result, arg),
            'x' | 'X' | 'p' => spec.format_hex(&mut result, arg),
            'o' => spec.format_octal(&mut result, arg),
            's' | 'z' => spec.format_string(&mut result, arg)?,
            'c' => spec.format_char(&mut result, arg),
            'q' => spec.format_sql_quote(&mut result, arg)?,
            'Q' => spec.format_sql_quote_wrap(&mut result, arg)?,
            'w' => spec.format_sql_identifier(&mut result, arg)?,
            'r' => spec.format_ordinal(&mut result, arg),
            'n' => { /* silently ignored, no arg consumed */ }
            _ => {
                // Unknown specifier: return NULL if nothing was processed
                // before this point, otherwise return accumulated text.
                // This matches SQLite where the internal buffer (zText) stays
                // NULL until any append is attempted.
                if !touched {
                    return Ok(Value::Null);
                }
                break;
            }
        }
        touched = true;
    }

    result.finish()
}

/// Append `value` as `printf('%.<precision>g', value)` writes it.
pub(super) fn push_general_format(output: &mut String, value: &Value, precision: usize) {
    let spec = FormatSpec {
        flags: FormatFlags::default(),
        width: None,
        precision: Some(precision),
        spec_type: 'g',
    };
    let mut builder = TextBuilder::with_limit(SqlLimits::new().value_bytes());
    spec.format_general(&mut builder, value);
    output.push_str(builder.as_str());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn push_general_format_writes_the_text_of_printf() {
        for f in [
            0.0,
            -0.0,
            2460513.1046875,
            2460513.104687512,
            -123.456,
            1e-300,
            1.5e300,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ] {
            let value = Value::from_f64(f);
            let mut text = String::new();
            push_general_format(&mut text, &value, 16);
            let printf = exec_printf_values(&Value::build_text("%.16g"), &[&value]).unwrap();
            assert_eq!(Value::build_text(text), printf);
        }
    }

    fn text(value: &str) -> Register {
        Register::Value(Value::build_text(value.to_string()))
    }

    fn integer(value: i64) -> Register {
        Register::Value(Value::from_i64(value))
    }

    fn float(value: f64) -> Register {
        Register::Value(Value::from_f64(value))
    }

    #[test]
    fn test_printf_no_args() {
        assert_eq!(exec_printf(&[]).unwrap(), Value::Null);
    }

    #[test]
    fn test_printf_basic_string() {
        assert_eq!(
            exec_printf(&[text("Hello World")]).unwrap(),
            *text("Hello World").get_value()
        );
    }

    #[test]
    fn test_printf_string_formatting() {
        let test_cases = vec![
            (
                vec![text("Hello, %s!"), text("World")],
                text("Hello, World!"),
            ),
            (
                vec![text("%s %s!"), text("Hello"), text("World")],
                text("Hello World!"),
            ),
            (
                vec![text("Hello, %s!"), Register::Value(Value::Null)],
                text("Hello, !"),
            ),
            (
                vec![text("%-10s|%10s|"), Register::Value(Value::Null)],
                text("          |          |"),
            ),
            (vec![text("Value: %s"), integer(42)], text("Value: 42")),
            (vec![text("100%% complete")], text("100% complete")),
        ];
        for (input, output) in test_cases {
            assert_eq!(exec_printf(&input).unwrap(), *output.get_value());
        }
    }

    #[test]
    fn test_printf_integer_formatting() {
        let test_cases = vec![
            (vec![text("Number: %d"), integer(42)], text("Number: 42")),
            (vec![text("Number: %d"), integer(-42)], text("Number: -42")),
            (
                vec![text("%d + %d = %d"), integer(2), integer(3), integer(5)],
                text("2 + 3 = 5"),
            ),
            (
                vec![text("Number: %d"), text("not a number")],
                text("Number: 0"),
            ),
            (
                vec![text("Truncated float: %d"), float(3.9)],
                text("Truncated float: 3"),
            ),
            (vec![text("Number: %i"), integer(42)], text("Number: 42")),
        ];
        for (input, output) in test_cases {
            assert_eq!(exec_printf(&input).unwrap(), *output.get_value());
        }
    }

    #[test]
    fn test_printf_unsigned_integer_formatting() {
        let test_cases = vec![
            (vec![text("Number: %u"), integer(42)], text("Number: 42")),
            (
                vec![text("Negative: %u"), integer(-1)],
                text("Negative: 18446744073709551615"),
            ),
            (vec![text("NaN: %u"), text("not a number")], text("NaN: 0")),
        ];
        for (input, output) in test_cases {
            assert_eq!(exec_printf(&input).unwrap(), *output.get_value());
        }
    }

    #[test]
    fn test_printf_float_formatting() {
        let test_cases = vec![
            (
                vec![text("Number: %f"), float(42.5)],
                text("Number: 42.500000"),
            ),
            (
                vec![text("Number: %f"), float(-42.5)],
                text("Number: -42.500000"),
            ),
            (
                vec![text("Number: %f"), integer(42)],
                text("Number: 42.000000"),
            ),
            (
                vec![text("Number: %f"), text("not a number")],
                text("Number: 0.000000"),
            ),
        ];

        // Huge finite float must not overflow rounding to produce "inf"
        let huge = exec_printf(&[text("%f"), float(1e308)]).unwrap();
        let huge_str = match &huge {
            Value::Text(t) => t.as_str().to_string(),
            _ => panic!("expected text"),
        };
        assert!(huge_str.starts_with("9999999999999999"));
        assert!(huge_str.ends_with(".000000"));
        assert!(!huge_str.contains("inf"));
        for (input, expected) in test_cases {
            assert_eq!(exec_printf(&input).unwrap(), *expected.get_value());
        }
    }

    #[test]
    fn test_printf_width_precision() {
        let test_cases = vec![
            (vec![text("%.2f"), float(4.002)], text("4.00")),
            (vec![text("%05d"), integer(42)], text("00042")),
            (vec![text("%.5d"), integer(42)], text("00042")),
            (vec![text("%+d"), integer(42)], text("+42")),
            (vec![text("%.3s"), text("hello")], text("hel")),
            (vec![text("%08x"), integer(255)], text("000000ff")),
            (vec![text("%#x"), integer(255)], text("0xff")),
        ];
        for (input, expected) in test_cases {
            assert_eq!(exec_printf(&input).unwrap(), *expected.get_value());
        }
    }

    #[test]
    fn test_printf_dynamic_width() {
        assert_eq!(
            exec_printf(&[text("%.*f"), integer(2), float(3.14258)]).unwrap(),
            *text("3.14").get_value()
        );
    }

    #[test]
    fn test_printf_character_formatting() {
        let test_cases = vec![
            (vec![text("character: %c"), text("a")], text("character: a")),
            (
                vec![text("character: %c"), text("this is a test")],
                text("character: t"),
            ),
            (
                vec![text("character: %c"), integer(123)],
                text("character: 1"),
            ),
            (
                vec![text("character: %c"), float(42.5)],
                text("character: 4"),
            ),
            // Empty strings and NULL produce a NUL character.
            (vec![text("character: %c"), text("")], text("character: \0")),
            (
                vec![text("character: %c"), Register::Value(Value::Null)],
                text("character: \0"),
            ),
        ];
        for (input, expected) in test_cases {
            assert_eq!(exec_printf(&input).unwrap(), *expected.get_value());
        }
    }

    #[test]
    fn test_printf_exponential_formatting() {
        let test_cases = vec![
            (
                vec![text("Exp: %e"), float(23000000.0)],
                text("Exp: 2.300000e+07"),
            ),
            (
                vec![text("Exp: %e"), float(-23000000.0)],
                text("Exp: -2.300000e+07"),
            ),
            (vec![text("Exp: %e"), float(0.0)], text("Exp: 0.000000e+00")),
        ];
        for (input, expected) in test_cases {
            assert_eq!(exec_printf(&input).unwrap(), *expected.get_value());
        }
    }

    #[test]
    fn test_printf_general_formatting() {
        let test_cases = vec![
            (vec![text("%g"), float(100.0)], text("100")),
            (vec![text("%g"), float(0.00123)], text("0.00123")),
            (vec![text("%g"), float(1.0)], text("1")),
            (vec![text("%g"), float(1.5)], text("1.5")),
            (vec![text("%g"), float(0.0)], text("0")),
            (vec![text("%g"), integer(42)], text("42")),
            // Comma separator applies to %G decimal notation
            (vec![text("%,G"), integer(1000)], text("1,000")),
            (
                vec![text("%,.20G"), float(1234567.89)],
                text("1,234,567.89"),
            ),
        ];
        for (input, expected) in test_cases {
            assert_eq!(exec_printf(&input).unwrap(), *expected.get_value());
        }
    }

    #[test]
    fn test_printf_sql_quoting() {
        assert_eq!(
            exec_printf(&[text("%q"), text("it's")]).unwrap(),
            *text("it''s").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%Q"), text("it's")]).unwrap(),
            *text("'it''s'").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%Q"), Register::Value(Value::Null)]).unwrap(),
            *text("NULL").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%q"), Register::Value(Value::Null)]).unwrap(),
            *text("(NULL)").get_value()
        );
    }

    #[test]
    fn test_printf_comma_separator() {
        assert_eq!(
            exec_printf(&[text("%,d"), integer(1234567)]).unwrap(),
            *text("1,234,567").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%,d"), integer(-1234567)]).unwrap(),
            *text("-1,234,567").get_value()
        );
    }

    #[test]
    fn test_printf_edge_cases() {
        let test_cases = vec![
            (vec![text("%%%%")], text("%%")),
            (vec![text("No substitutions")], text("No substitutions")),
            (
                vec![text("%d%d%d"), integer(1), integer(2), integer(3)],
                text("123"),
            ),
            // Trailing % is preserved
            (vec![text("test%")], text("test%")),
            // Unknown specifier: NULL if nothing processed before, else accumulated text
            (vec![text("%d%j"), integer(42)], text("42")),
            (vec![text("hello%j")], text("hello")),
            // Negative zero should not show minus sign
            (vec![text("%f"), float(-0.0)], text("0.000000")),
        ];
        for (input, expected) in test_cases {
            assert_eq!(exec_printf(&input).unwrap(), *expected.get_value());
        }
        assert_eq!(exec_printf(&[text("")]).unwrap(), Value::Null);
        assert_eq!(
            exec_printf(&[text("%s"), text("")]).unwrap(),
            *text("").get_value()
        );
    }

    #[test]
    fn test_printf_hexadecimal_formatting() {
        let test_cases = vec![
            (vec![text("hex: %x"), integer(4)], text("hex: 4")),
            (
                vec![text("hex: %X"), integer(15565303546)],
                text("hex: 39FC3AEFA"),
            ),
            (
                vec![text("hex: %x"), integer(-15565303546)],
                text("hex: fffffffc603c5106"),
            ),
            (vec![text("hex: %x"), float(42.5)], text("hex: 2a")),
            (vec![text("hex: %x"), text("42")], text("hex: 2a")),
            (vec![text("hex: %x"), text("")], text("hex: 0")),
        ];
        for (input, expected) in test_cases {
            assert_eq!(exec_printf(&input).unwrap(), *expected.get_value());
        }
    }

    #[test]
    fn test_printf_octal_formatting() {
        let test_cases = vec![
            (vec![text("octal: %o"), integer(4)], text("octal: 4")),
            (vec![text("octal: %o"), float(42.5)], text("octal: 52")),
            (vec![text("octal: %o"), text("42")], text("octal: 52")),
            // # flag always adds "0" prefix when value is non-zero
            (vec![text("%#o"), integer(8)], text("010")),
            (vec![text("%#o"), integer(0)], text("0")),
            // # flag with precision: "0" prefix added even if precision pads with zeros
            (vec![text("%#.5o"), integer(8)], text("000010")),
            (
                vec![text("%#.20o"), integer(1000)],
                text("000000000000000001750"),
            ),
        ];
        for (input, expected) in test_cases {
            assert_eq!(exec_printf(&input).unwrap(), *expected.get_value());
        }
    }

    // ── Bug fix regression tests ────────────────────────────────────

    #[test]
    fn test_rounding_half_away_from_zero() {
        // Bug 1: SQLite uses half-away-from-zero, not half-to-even
        assert_eq!(
            exec_printf(&[text("%.0f"), float(0.5)]).unwrap(),
            *text("1").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%.0f"), float(2.5)]).unwrap(),
            *text("3").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%.0f"), float(-0.5)]).unwrap(),
            *text("-1").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%.0e"), float(2.5)]).unwrap(),
            *text("3e+00").get_value()
        );
    }

    #[test]
    fn test_alt_hex_zero_pad_width() {
        // Bug 2: # flag with 0 flag - prefix not counted in width
        assert_eq!(
            exec_printf(&[text("%#08x"), integer(255)]).unwrap(),
            *text("0x000000ff").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%#04x"), integer(255)]).unwrap(),
            *text("0x00ff").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%#08o"), integer(8)]).unwrap(),
            *text("000000010").get_value()
        );
    }

    #[test]
    fn test_alt_flag_forces_decimal_point() {
        // Bug 3: # flag forces decimal point on %e and %g
        assert_eq!(
            exec_printf(&[text("%#.0e"), float(1.0)]).unwrap(),
            *text("1.e+00").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%#.0g"), float(1.0)]).unwrap(),
            *text("1.").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%#g"), float(100000.0)]).unwrap(),
            *text("100000.").get_value()
        );
    }

    #[test]
    fn test_g_threshold_rounding() {
        // Bug 4: %g pre-rounding changes the exponent threshold
        assert_eq!(
            exec_printf(&[text("%g"), float(999999.5)]).unwrap(),
            *text("1e+06").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%.1g"), float(9.5)]).unwrap(),
            *text("1e+01").get_value()
        );
    }

    #[test]
    fn test_zero_pad_ignored_for_strings() {
        // Bug 5: 0 flag should be ignored for %s and %c
        assert_eq!(
            exec_printf(&[text("%05s"), text("hi")]).unwrap(),
            *text("   hi").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%05c"), text("A")]).unwrap(),
            *text("    A").get_value()
        );
    }

    #[test]
    fn test_q_width_precision() {
        // Bug 6: %q/%Q/%w should respect width and precision
        assert_eq!(
            exec_printf(&[text("%.2q"), text("hello")]).unwrap(),
            *text("he").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%10q"), text("hi")]).unwrap(),
            *text("        hi").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%10Q"), text("hi")]).unwrap(),
            *text("      'hi'").get_value()
        );
    }

    #[test]
    fn test_infinity_handling() {
        // SQLite source (sqlite3.c:32502): infinity + flag_zeropad → 9-fill
        // infinity without flag_zeropad → "Inf"
        let inf_f = exec_printf(&[text("%020f"), float(f64::INFINITY)]).unwrap();
        let inf_str = match &inf_f {
            Value::Text(t) => t.as_str().to_string(),
            _ => panic!("expected text"),
        };
        assert!(inf_str.starts_with("9000"));
        assert_eq!(inf_str.len(), 1007); // 9 + 999 zeros + ".000000"

        assert_eq!(
            exec_printf(&[text("%020e"), float(f64::INFINITY)]).unwrap(),
            *text("00000009.000000e+999").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%020g"), float(f64::INFINITY)]).unwrap(),
            *text("000000000000009e+999").get_value()
        );
        // Without zero-pad → "Inf" (not 9-fill)
        assert_eq!(
            exec_printf(&[text("%e"), float(f64::INFINITY)]).unwrap(),
            *text("Inf").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%G"), float(f64::INFINITY)]).unwrap(),
            *text("Inf").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%f"), float(f64::INFINITY)]).unwrap(),
            *text("Inf").get_value()
        );
        // With zero-pad but no width still triggers 9-fill
        assert_eq!(
            exec_printf(&[text("%0G"), float(f64::INFINITY)]).unwrap(),
            *text("9E+999").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%0,G"), float(f64::INFINITY)]).unwrap(),
            *text("9E+999").get_value()
        );
        // Negative infinity
        assert_eq!(
            exec_printf(&[text("%e"), float(f64::NEG_INFINITY)]).unwrap(),
            *text("-Inf").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%020e"), float(f64::NEG_INFINITY)]).unwrap(),
            *text("-0000009.000000e+999").get_value()
        );
        // # flag with %g infinity: RTZ disabled, so trailing zeros remain
        assert_eq!(
            exec_printf(&[text("%#0g"), float(f64::INFINITY)]).unwrap(),
            *text("9.00000e+999").get_value()
        );
        // ! flag with %e infinity: RTZ enabled, strips to .0
        assert_eq!(
            exec_printf(&[text("%!0e"), float(f64::INFINITY)]).unwrap(),
            *text("9.0e+999").get_value()
        );
        // ! flag with %f infinity: strips trailing fractional zeros
        let inf_bang_f = exec_printf(&[text("%!0f"), float(f64::INFINITY)]).unwrap();
        let inf_bang_str = match &inf_bang_f {
            Value::Text(t) => t.as_str().to_string(),
            _ => panic!("expected text"),
        };
        assert!(
            inf_bang_str.ends_with(".0"),
            "Infinity with %!0f should end with .0, got: ...{}",
            &inf_bang_str[inf_bang_str.len().saturating_sub(10)..]
        );
    }

    #[test]
    fn test_significant_digits_limiting() {
        // Default: 16 significant digits (hide IEEE noise)
        assert_eq!(
            exec_printf(&[text("%.20f"), float(1.0 / 3.0)]).unwrap(),
            *text("0.33333333333333330000").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%.20e"), float(1.0 / 3.0)]).unwrap(),
            *text("3.33333333333333300000e-01").get_value()
        );
        // ! flag: 26 significant digits max, trailing zeros stripped (sqlite3.c:32496).
        // fp_decode extracts 19 digits from the u64; the ! flag's RTZ then strips
        // the trailing '0', yielding 19 fractional characters.
        assert_eq!(
            exec_printf(&[text("%!.20f"), float(1.0 / 3.0)]).unwrap(),
            *text("0.3333333333333333148").get_value()
        );
    }

    #[test]
    fn test_nan_handling() {
        // The formatter handles a raw numeric NaN. SQLite normalizes SQL inputs
        // before this function runs; float-special-values.sqltest checks that.
        for format in ["%f", "%e", "%g"] {
            assert_eq!(
                exec_printf(&[text(format), float(f64::NAN)]).unwrap(),
                *text("NaN").get_value()
            );
        }
    }

    #[test]
    fn test_blob_nul_truncation() {
        // Bug 9: %s on blobs truncates at first NUL byte
        let blob_val = Register::Value(
            Value::from_slice(&[0x48, 0x00, 0x4C]).expect(crate::alloc::ALLOC_ERR_MSG),
        ); // H\0L
        let result = exec_printf(&[text("%s"), blob_val]).unwrap();
        assert_eq!(result, *text("H").get_value());

        let blob_hello =
            Register::Value(Value::from_slice(b"Hello").expect(crate::alloc::ALLOC_ERR_MSG));
        assert_eq!(
            exec_printf(&[text("%s"), blob_hello]).unwrap(),
            *text("Hello").get_value()
        );
    }

    #[test]
    fn test_i32_star_precision_wrapping() {
        // i32::MIN as * precision wraps back to itself after negation → treated as 0
        assert_eq!(
            exec_printf(&[text("%.*d"), integer(-2147483648), integer(42)]).unwrap(),
            *text("42").get_value()
        );
        // 4294967295 as i64 → -1 as i32 → wrapping_neg → 1
        assert_eq!(
            exec_printf(&[text("%.*d"), integer(4294967295), integer(42)]).unwrap(),
            *text("42").get_value()
        );
    }

    #[test]
    fn test_comma_zero_pad_interaction() {
        // When comma + zero_pad: zero-pad digits to width, then insert commas
        // Width 15 = 15 digit positions, commas added on top
        assert_eq!(
            exec_printf(&[text("%0,15d"), integer(42)]).unwrap(),
            *text("000,000,000,000,042").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%0,15u"), integer(42)]).unwrap(),
            *text("000,000,000,000,042").get_value()
        );
        // Left-justify is ignored when comma + zero-pad are both set
        assert_eq!(
            exec_printf(&[text("%-0,15d"), integer(42)]).unwrap(),
            *text("000,000,000,000,042").get_value()
        );
    }

    #[test]
    fn test_ordinal_format() {
        assert_eq!(
            exec_printf(&[text("%r"), integer(1)]).unwrap(),
            *text("1st").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%r"), integer(2)]).unwrap(),
            *text("2nd").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%r"), integer(3)]).unwrap(),
            *text("3rd").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%r"), integer(11)]).unwrap(),
            *text("11th").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%r"), integer(112)]).unwrap(),
            *text("112th").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%.5r"), integer(-39)]).unwrap(),
            *text("-039th").get_value()
        );
        assert_eq!(
            exec_printf(&[text("% r"), integer(42)]).unwrap(),
            *text(" 42nd").get_value()
        );
        // Zero-pad pads the digits before the suffix
        assert_eq!(
            exec_printf(&[text("%010r"), integer(0)]).unwrap(),
            *text("00000000th").get_value()
        );
    }

    #[test]
    fn test_q_null_precision_truncation() {
        // Precision truncates the NULL literal representation
        assert_eq!(
            exec_printf(&[text("%.0q"), Register::Value(Value::Null)]).unwrap(),
            *text("").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%.3q"), Register::Value(Value::Null)]).unwrap(),
            *text("(NU").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%.0Q"), Register::Value(Value::Null)]).unwrap(),
            *text("").get_value()
        );
    }

    #[test]
    fn test_q_null_width_padding() {
        // Width applies to the NULL representation
        assert_eq!(
            exec_printf(&[text("%-10q"), Register::Value(Value::Null)]).unwrap(),
            *text("(NULL)    ").get_value()
        );
    }

    #[test]
    fn test_unknown_specifier_returns_early() {
        // Unknown specifier as first thing → NULL (SQLite's StrAccum never allocated)
        assert_eq!(
            exec_printf(&[text("%b"), integer(42)]).unwrap(),
            Value::Null,
        );
        // Unknown specifier after literal text → accumulated text
        assert_eq!(
            exec_printf(&[text("hello%b"), integer(42)]).unwrap(),
            *text("hello").get_value()
        );
        // Unknown specifier after %n → "" (StrAccum was allocated by %n processing)
        assert_eq!(
            exec_printf(&[text("%n%b"), integer(42)]).unwrap(),
            *text("").get_value(),
        );
    }

    #[test]
    fn test_control_char_escaping_with_hash_q() {
        // %#q escapes control characters as \uXXXX and doubles backslashes
        assert_eq!(
            exec_printf(&[text("%#q"), text("a\nb")]).unwrap(),
            *text("a\\u000ab").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%#q"), text("a\tb")]).unwrap(),
            *text("a\\u0009b").get_value()
        );
        // Backslash is doubled in escape mode
        assert_eq!(
            exec_printf(&[text("%#q"), text("a\\b")]).unwrap(),
            *text("a\\\\b").get_value()
        );
    }

    #[test]
    fn test_hash_q_upper_unistr_wrapping() {
        // %#Q wraps with unistr('...') when control chars are present
        assert_eq!(
            exec_printf(&[text("%#Q"), text("a\nb")]).unwrap(),
            *text("unistr('a\\u000ab')").get_value()
        );
        // %#Q without control chars — no unistr wrapping
        assert_eq!(
            exec_printf(&[text("%#Q"), text("hello")]).unwrap(),
            *text("'hello'").get_value()
        );
        // %Q without # — no unistr wrapping even with control chars
        assert_eq!(
            exec_printf(&[text("%Q"), text("a\nb")]).unwrap(),
            *text("'a\nb'").get_value()
        );
    }

    #[test]
    fn test_nul_ends_format_and_string_args() {
        // SQLite stops the format string and string arguments at the first NUL.
        assert_eq!(
            exec_printf(&[text("a\0b%d"), integer(5)]).unwrap(),
            *text("a").get_value()
        );
        assert_eq!(
            exec_printf(&[text("%s-%d"), text("a\0b"), integer(1)]).unwrap(),
            *text("a-1").get_value()
        );
        assert_eq!(
            exec_printf(&[
                text("%5s|%q|%Q|%w"),
                text("a\0b"),
                text("c\0d"),
                text("e\0f"),
                text("g\0h")
            ])
            .unwrap(),
            *text("    a|c|'e'|g").get_value()
        );
        // A format string that is empty up to the NUL gives NULL, like ''.
        assert_eq!(exec_printf(&[text("\0x")]).unwrap(), Value::Null);
    }

    #[test]
    fn test_printf_blob_precision_is_truncated_before_the_limit() {
        let blob = Value::from_slice(&[b'a'; 40]).unwrap();
        let format = Value::build_text("%.5s");
        let result = exec_printf_values_with_limit(&format, &[&blob], 10).unwrap();
        assert_eq!(result, Value::build_text("aaaaa"));

        let invalid = Value::from_slice(&[0xff; 40]).unwrap();
        let format = Value::build_text("%c");
        let result = exec_printf_values_with_limit(&format, &[&invalid], 4).unwrap();
        assert_eq!(result, Value::build_text("\u{FFFD}"));

        let format = Value::build_text("%!.2s");
        let result = exec_printf_values_with_limit(&format, &[&invalid], 20).unwrap();
        assert_eq!(result, Value::build_text("\u{FFFD}\u{FFFD}"));

        let format = Value::build_text("%s");
        let nul_after_limit = Value::from_slice(&[b'a', b'a', 0, b'b']).unwrap();
        let result = exec_printf_values_with_limit(&format, &[&nul_after_limit], 2).unwrap();
        assert_eq!(result, Value::build_text("aa"));
        let too_long = Value::from_slice(&[b'a', b'a', b'a']).unwrap();
        let result = exec_printf_values_with_limit(&format, &[&too_long], 2);
        assert!(matches!(result, Err(crate::LimboError::TooBig)));
    }

    #[test]
    fn printf_blob_scan_is_bounded_by_precision_and_limit() {
        let blob = [0xff; 1000];
        // Byte precision below the budget bound inspects precision + 4 bytes;
        // a larger precision is capped at max_bytes + 4.
        assert_eq!(printf_blob_scan(&blob, 4, Some(6), false).len(), 10);
        assert_eq!(printf_blob_scan(&blob, 4, Some(100), false).len(), 8);
        // Character precision inspects min(precision, max_bytes + 1) * 4 + 4.
        assert_eq!(printf_blob_scan(&blob, 4, Some(2), true).len(), 12);
        assert_eq!(printf_blob_scan(&blob, 4, Some(100), true).len(), 24);
        // Without precision, a prefix of max_bytes + 1 bytes can prove a result
        // too big.
        assert_eq!(printf_blob_scan(&blob, 4, None, true).len(), 5);

        // A NUL inside the bound still ends the prefix.
        let mut with_nul = blob;
        with_nul[7] = 0;
        assert_eq!(printf_blob_scan(&with_nul, 4, Some(100), false).len(), 7);
    }

    #[test]
    fn test_printf_character_width_counts_characters() {
        assert_eq!(
            exec_printf(&[text("%4c"), text("é")]).unwrap(),
            *text("   é").get_value()
        );
    }

    #[test]
    fn test_very_small_float_no_nan() {
        // 1e-300 with %G should not produce NaN — round_half_away_e must handle
        // subnormal scale values from 10^(-309+) without dividing by ~0.
        let result = exec_printf(&[text("%.*G"), integer(10), float(1e-300)]).unwrap();
        assert_eq!(result, *text("1E-300").get_value());

        // Also test with %e
        let result = exec_printf(&[text("%.10e"), float(1e-300)]).unwrap();
        assert!(
            !result.to_string().contains("NaN"),
            "1e-300 with %e should not produce NaN"
        );

        // And %g
        let result = exec_printf(&[text("%.10g"), float(1e-300)]).unwrap();
        assert!(
            !result.to_string().contains("NaN"),
            "1e-300 with %g should not produce NaN"
        );
    }

    #[test]
    fn test_large_float_f_format() {
        // 1e308 with %f must produce leading digits "9999..." (matching SQLite's
        // sqlite3FpDecode), NOT "1000..." (which Rust's format! produces).
        let result = exec_printf(&[text("%.0f"), float(1e308)]).unwrap();
        let s = result.to_string();
        assert!(
            s.starts_with("99999999999999990"),
            "1e308 with %.0f should start with 9999..., got: {}",
            &s[..s.len().min(40)]
        );

        // With commas too
        let result = exec_printf(&[text("%,f"), float(1e308)]).unwrap();
        let s = result.to_string();
        assert!(
            s.starts_with("99,999,999,999,999,990"),
            "1e308 with %,f should start with 99,999..., got: {}",
            &s[..s.len().min(40)]
        );
    }

    #[test]
    fn test_negative_zero_suppression() {
        // SQLite 3.51+ (sqlite3.c:32520-32532): With # flag (no + or space),
        // %f suppresses minus sign when displayed value rounds to zero.

        // -0.0000001 with %#f displays as 0.000000 — suppress minus
        let result = exec_printf(&[text("%#f"), float(-0.0000001)]).unwrap();
        assert_eq!(result.to_string(), "0.000000");

        // Same without # flag — keep minus
        let result = exec_printf(&[text("%f"), float(-0.0000001)]).unwrap();
        assert_eq!(result.to_string(), "-0.000000");

        // With + flag, # doesn't suppress (flag_prefix is set)
        let result = exec_printf(&[text("%#+f"), float(-0.0000001)]).unwrap();
        assert_eq!(result.to_string(), "-0.000000");

        // -0.5 rounds to -1, not zero — keep minus
        let result = exec_printf(&[text("%#.0f"), float(-0.5)]).unwrap();
        assert_eq!(result.to_string(), "-1.");

        // -0.4 rounds to 0 — suppress
        let result = exec_printf(&[text("%#.0f"), float(-0.4)]).unwrap();
        assert_eq!(result.to_string(), "0.");

        // -0.0000001 with comma separator
        let result = exec_printf(&[text("%#,f"), float(-0.0000001)]).unwrap();
        assert_eq!(result.to_string(), "0.000000");
    }
}
