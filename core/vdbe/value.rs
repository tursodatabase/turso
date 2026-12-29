use crate::types::TextSubtype;
use crate::{
    function::MathFunc,
    numeric::{format_float, format_float_for_quote, IntegerText, NullableInteger, Numeric},
    translate::collate::CollationSeq,
    turso_assert,
    types::{AsValueRef, SeekOp, Text},
    vdbe::affinity::{real_to_i64, Affinity},
    LimboError, Result, Value,
};
use branches::mark_unlikely;
use smallvec::SmallVec;
use std::borrow::Cow;
use std::fmt::Write as _;

use crate::SqlLimits;

use super::execute::extract_int_value;

#[inline]
pub(crate) fn check_length(bytes: usize, limit: usize) -> Result<()> {
    if bytes > limit {
        return Err(LimboError::TooBig);
    }
    Ok(())
}

/// The length of the text that `String::from_utf8_lossy` makes from `bytes`:
/// the valid bytes stay, and each invalid sequence becomes one U+FFFD.
pub(crate) fn lossy_utf8_len(bytes: &[u8]) -> usize {
    if bytes.len().saturating_mul(3) <= Value::MAX_BLOB_LENGTH as usize && bytes.is_ascii() {
        return bytes.len();
    }
    let mut len = 0usize;
    for chunk in bytes.utf8_chunks() {
        len = len
            .saturating_add(chunk.valid().len())
            .saturating_add(3 * usize::from(!chunk.invalid().is_empty()));
    }
    len
}

/// A text buffer that refuses to grow past a byte limit. A failed append
/// records the error and leaves the buffer as it was, so a formatter can
/// finish its work and the caller reports the error one time.
pub(crate) struct TextBuilder {
    text: String,
    limit: usize,
    error: Option<LimboError>,
}

impl TextBuilder {
    pub(crate) fn with_limit(limit: usize) -> Self {
        Self {
            text: String::new(),
            limit,
            error: None,
        }
    }

    pub(crate) fn remaining(&self) -> usize {
        self.limit.saturating_sub(self.text.len())
    }

    pub(crate) fn push_str(&mut self, s: &str) {
        if self.error.is_some() {
            return;
        }
        if s.len() > self.remaining() {
            self.error = Some(LimboError::TooBig);
            return;
        }
        if self.text.try_reserve(s.len()).is_err() {
            self.error = Some(LimboError::OutOfMemory);
            return;
        }
        self.text.push_str(s);
    }

    pub(crate) fn push(&mut self, c: char) {
        if self.error.is_some() {
            return;
        }
        if c.len_utf8() > self.remaining() {
            self.error = Some(LimboError::TooBig);
            return;
        }
        if self.text.try_reserve(c.len_utf8()).is_err() {
            self.error = Some(LimboError::OutOfMemory);
            return;
        }
        self.text.push(c);
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.text
    }

    pub(crate) fn fail_too_big(&mut self) {
        if self.error.is_none() {
            self.error = Some(LimboError::TooBig);
        }
    }

    pub(crate) fn finish(self) -> Result<Value> {
        match self.error {
            Some(error) => Err(error),
            None => Ok(Value::build_text(self.text)),
        }
    }
}

impl std::fmt::Write for TextBuilder {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        self.push_str(s);
        Ok(())
    }
}

/// Materializes the lossy UTF-8 text of `bytes` into a buffer reserved for
/// its measured length. An allocation failure returns `OutOfMemory`.
pub(crate) fn lossy_utf8_string(bytes: &[u8]) -> Result<String> {
    let mut out = String::new();
    out.try_reserve_exact(lossy_utf8_len(bytes))
        .map_err(|_| LimboError::OutOfMemory)?;
    push_lossy_utf8(&mut out, bytes);
    Ok(out)
}

/// Appends the lossy UTF-8 text of `bytes` to a buffer that already has room
/// for `lossy_utf8_len(bytes)` more bytes.
#[turso_macros::spec(requires: out.capacity() - out.len() >= lossy_utf8_len(bytes))]
fn push_lossy_utf8(out: &mut String, bytes: &[u8]) {
    for chunk in bytes.utf8_chunks() {
        out.push_str(chunk.valid());
        if !chunk.invalid().is_empty() {
            out.push('\u{FFFD}');
        }
    }
}

impl Value {
    pub(crate) fn payload_bytes(&self) -> usize {
        match self {
            Self::Text(t) => t.as_str().len(),
            Self::Blob(b) => b.len(),
            _ => 0,
        }
    }

    /// The text of this value, converted as `CAST(value AS TEXT)` converts it.
    /// A lossy BLOB conversion is measured before it allocates, so a result
    /// over `limit` returns `TooBig` without a large allocation.
    #[inline]
    fn try_text_ref(&self, limit: usize) -> Result<Option<Cow<'_, str>>> {
        match self {
            Self::Null => Ok(None),
            Self::Text(text) => {
                check_length(text.as_str().len(), limit)?;
                Ok(Some(Cow::Borrowed(text.as_str())))
            }
            Self::Blob(blob) => {
                let len = lossy_utf8_len(blob);
                check_length(len, limit)?;
                Ok(Some(Cow::Owned(lossy_utf8_string(blob)?)))
            }
            value => Ok(value.cast_text_ref()),
        }
    }

    /// The text of this value up to its first NUL, as the C API and printf
    /// read it. A lossy BLOB conversion is checked before it allocates.
    pub(crate) fn try_text_prefix(&self, limit: usize) -> Result<Option<Cow<'_, str>>> {
        match self {
            Self::Null => Ok(None),
            Self::Text(text) => Ok(Some(Cow::Borrowed(sqlite_text_prefix(text.as_str())))),
            Self::Blob(blob) => {
                let raw = &blob[..blob.len().min(limit.saturating_add(1))];
                let bytes = sqlite_bytes_prefix(raw);
                check_length(lossy_utf8_len(bytes), limit)?;
                Ok(Some(Cow::Owned(lossy_utf8_string(bytes)?)))
            }
            value => Ok(value.cast_text_ref()),
        }
    }

    pub(super) fn check_value_limit(&self, limits: &SqlLimits) -> Result<()> {
        limits.check_value(self)
    }
}

// we use math functions from Rust stdlib in order to be as portable as possible for the production version of the tursodb
#[cfg(not(test))]
mod cmath {
    pub(super) fn exp(x: f64) -> f64 {
        x.exp()
    }
    pub(super) fn log(x: f64) -> f64 {
        x.ln()
    }
    // Use log10/log2 directly rather than log(x, base): the latter computes
    // ln(x)/ln(base), which can be 1 ulp off from the dedicated functions
    // SQLite calls, and e.g. mod() amplifies that into visible divergence.
    pub(super) fn log10(x: f64) -> f64 {
        x.log10()
    }
    pub(super) fn log2(x: f64) -> f64 {
        x.log2()
    }
    pub(super) fn pow(x: f64, y: f64) -> f64 {
        x.powf(y)
    }
    pub(super) fn sin(x: f64) -> f64 {
        x.sin()
    }
    pub(super) fn sinh(x: f64) -> f64 {
        x.sinh()
    }
    pub(super) fn asin(x: f64) -> f64 {
        x.asin()
    }
    pub(super) fn asinh(x: f64) -> f64 {
        x.asinh()
    }
    pub(super) fn cos(x: f64) -> f64 {
        x.cos()
    }
    pub(super) fn cosh(x: f64) -> f64 {
        x.cosh()
    }
    pub(super) fn acos(x: f64) -> f64 {
        x.acos()
    }
    pub(super) fn acosh(x: f64) -> f64 {
        x.acosh()
    }
    pub(super) fn tan(x: f64) -> f64 {
        x.tan()
    }
    pub(super) fn tanh(x: f64) -> f64 {
        x.tanh()
    }
    pub(super) fn atan(x: f64) -> f64 {
        x.atan()
    }
    pub(super) fn atanh(x: f64) -> f64 {
        x.atanh()
    }
    pub(super) fn atan2(x: f64, y: f64) -> f64 {
        x.atan2(y)
    }
    pub(super) fn degrees(x: f64) -> f64 {
        x.to_degrees()
    }
    pub(super) fn radians(x: f64) -> f64 {
        x.to_radians()
    }
}

// we use exactly same math function as SQLite in tests in order to avoid mismatch in the differential tests due to floating-point precision issues
#[cfg(test)]
mod cmath {
    extern "C" {
        pub(super) fn exp(x: f64) -> f64;
        pub(super) fn log(x: f64) -> f64;
        pub(super) fn log10(x: f64) -> f64;
        pub(super) fn log2(x: f64) -> f64;
        pub(super) fn pow(x: f64, y: f64) -> f64;

        pub(super) fn sin(x: f64) -> f64;
        pub(super) fn sinh(x: f64) -> f64;
        pub(super) fn asin(x: f64) -> f64;
        pub(super) fn asinh(x: f64) -> f64;

        pub(super) fn cos(x: f64) -> f64;
        pub(super) fn cosh(x: f64) -> f64;
        pub(super) fn acos(x: f64) -> f64;
        pub(super) fn acosh(x: f64) -> f64;

        pub(super) fn tan(x: f64) -> f64;
        pub(super) fn tanh(x: f64) -> f64;
        pub(super) fn atan(x: f64) -> f64;
        pub(super) fn atanh(x: f64) -> f64;
        pub(super) fn atan2(x: f64, y: f64) -> f64;
    }

    // SQLite's M_PI constant (same value as SQLite's func.c)
    #[allow(clippy::excessive_precision)]
    const M_PI: f64 = 3.141592653589793238462643383279502884;

    pub(super) fn degrees(x: f64) -> f64 {
        x * 180.0 / M_PI
    }
    pub(super) fn radians(x: f64) -> f64 {
        x * M_PI / 180.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum ComparisonOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl ComparisonOp {
    pub(super) fn compare<V1: AsValueRef, V2: AsValueRef>(
        &self,
        lhs: V1,
        rhs: V2,
        collation: &CollationSeq,
    ) -> crate::Result<bool> {
        let order = collation.try_compare(lhs.as_value_ref(), rhs.as_value_ref())?;
        Ok(match self {
            ComparisonOp::Eq => order.is_eq(),
            ComparisonOp::Ne => order.is_ne(),
            ComparisonOp::Lt => order.is_lt(),
            ComparisonOp::Le => order.is_le(),
            ComparisonOp::Gt => order.is_gt(),
            ComparisonOp::Ge => order.is_ge(),
        })
    }
}

impl From<SeekOp> for ComparisonOp {
    fn from(value: SeekOp) -> Self {
        match value {
            SeekOp::GE { eq_only: true } | SeekOp::LE { eq_only: true } => ComparisonOp::Eq,
            SeekOp::GE { eq_only: false } => ComparisonOp::Ge,
            SeekOp::GT => ComparisonOp::Gt,
            SeekOp::LE { eq_only: false } => ComparisonOp::Le,
            SeekOp::LT => ComparisonOp::Lt,
        }
    }
}

#[inline]
pub(crate) fn sqlite_text_prefix(s: &str) -> &str {
    match first_nul(s.as_bytes()) {
        // A NUL is ASCII, so the cut is always on a character boundary.
        Some(idx) => &s[..idx],
        None => s,
    }
}

/// The offset of the first NUL byte. LIKE and GLOB ask this of their pattern
/// and their text on every row, and a byte-at-a-time scan of a short value
/// costs more than the match that follows it, so short values are tested a
/// machine word at a time. Long values go through `memchr`, which tests
/// wider vectors at a time.
#[inline(always)]
pub(crate) fn first_nul(bytes: &[u8]) -> Option<usize> {
    if bytes.len() > FIRST_NUL_SHORT_BYTES {
        return memchr::memchr(0, bytes);
    }
    const WORD_BYTES: usize = size_of::<usize>();
    const LOW_BITS: usize = usize::from_ne_bytes([0x01; WORD_BYTES]);
    const HIGH_BITS: usize = usize::from_ne_bytes([0x80; WORD_BYTES]);
    let mut words = bytes.chunks_exact(WORD_BYTES);
    let mut base = 0;
    for word_bytes in words.by_ref() {
        let word = usize::from_ne_bytes(word_bytes.try_into().unwrap());
        // Subtracting LOW_BITS sets the high bit of each zero byte.
        // Masking with !word removes high bits set in the original word.
        // HIGH_BITS keeps only high bits; any bit left means a byte was zero.
        if word.wrapping_sub(LOW_BITS) & !word & HIGH_BITS != 0 {
            return word_bytes.iter().position(|&b| b == 0).map(|i| base + i);
        }
        base += WORD_BYTES;
    }
    words
        .remainder()
        .iter()
        .position(|&b| b == 0)
        .map(|i| base + i)
}

/// A mask with 0x80 in each byte of `word` that is zero, and no other bits.
/// Adding 0x7F to each 7-bit field cannot carry into the next byte, so each
/// byte is decided on its own: a zero byte gives 0x7F there, and any other
/// byte gives a value with the high bit set, from its low bits or its own
/// high bit.
fn zero_byte_mask(word: u64) -> u64 {
    !(((word & 0x7F7F_7F7F_7F7F_7F7F).wrapping_add(0x7F7F_7F7F_7F7F_7F7F)) | word)
        & 0x8080_8080_8080_8080
}

/// The number of characters in `s`. `s` is valid UTF-8, so each character
/// starts at a byte that is not a continuation byte (top two bits 10), and
/// ASCII text has one character per byte.
fn sqlite_char_count(s: &str) -> usize {
    let bytes = s.as_bytes();
    if crate::types::is_ascii(bytes) {
        return bytes.len();
    }
    let mut count = 0usize;
    let mut chunks = bytes.chunks_exact(size_of::<u64>());
    for chunk in &mut chunks {
        let word = u64::from_ne_bytes(chunk.try_into().unwrap());
        let continuation = (word & 0xC0C0_C0C0_C0C0_C0C0) ^ 0x8080_8080_8080_8080;
        count += 8 - zero_byte_mask(continuation).count_ones() as usize;
    }
    for &b in chunks.remainder() {
        if b & 0xC0 != 0x80 {
            count += 1;
        }
    }
    count
}

enum TrimType {
    All,
    Left,
    Right,
}

impl Value {
    pub(crate) fn exec_lower_with_limit(&self, limit: usize) -> Result<Option<Self>> {
        Ok(self.try_text_ref(limit)?.map(Self::lower_text))
    }

    pub fn exec_lower(&self) -> Option<Self> {
        self.cast_text_ref().map(Self::lower_text)
    }

    fn lower_text(text: Cow<'_, str>) -> Self {
        let mut text = text.into_owned();
        text.make_ascii_lowercase();
        Value::build_text(text)
    }

    pub fn exec_length(&self) -> Self {
        match self {
            Value::Text(t) => {
                Value::from_i64(sqlite_char_count(sqlite_text_prefix(t.as_str())) as i64)
            }
            // The text of a number is ASCII, so it has one character for each byte.
            Value::Numeric(Numeric::Integer(i)) => {
                Value::from_i64(IntegerText::new(*i).as_str().len() as i64)
            }
            Value::Numeric(Numeric::Float(f)) => {
                Value::from_i64(format_float(f64::from(*f)).len() as i64)
            }
            Value::Blob(blob) => Value::from_i64(blob.len() as i64),
            _ => self.to_owned(),
        }
    }

    pub fn exec_octet_length(&self) -> Self {
        match self {
            Value::Text(s) => Value::from_i64(s.as_str().len() as i64),
            Value::Blob(blob) => Value::from_i64(blob.len() as i64),
            Value::Numeric(Numeric::Integer(i)) => {
                Value::from_i64(IntegerText::new(*i).as_str().len() as i64)
            }
            Value::Numeric(Numeric::Float(f)) => {
                Value::from_i64(format_float(f64::from(*f)).len() as i64)
            }
            _ => self.to_owned(),
        }
    }

    pub(crate) fn exec_upper_with_limit(&self, limit: usize) -> Result<Option<Self>> {
        Ok(self.try_text_ref(limit)?.map(Self::upper_text))
    }

    pub fn exec_upper(&self) -> Option<Self> {
        self.cast_text_ref().map(Self::upper_text)
    }

    fn upper_text(text: Cow<'_, str>) -> Self {
        let mut text = text.into_owned();
        text.make_ascii_uppercase();
        Value::build_text(text)
    }

    pub fn exec_sign(&self) -> Option<Value> {
        let v = Numeric::from_value_strict(self).map(|value| value.to_f64())?;

        Some(Value::from_i64(if v > 0.0 {
            1
        } else if v < 0.0 {
            -1
        } else {
            0
        }))
    }

    /// Generates the Soundex code for a given word
    pub fn exec_soundex(&self) -> Value {
        let value_bytes = self.byte_view().unwrap_or_default();
        let text = &value_bytes[..first_nul(&value_bytes).unwrap_or(value_bytes.len())];
        let mut bytes = text
            .iter()
            .copied()
            .skip_while(|b| !b.is_ascii_alphabetic());
        let Some(first_char) = bytes.next() else {
            return Value::build_text("?000");
        };

        let first_upper = first_char.to_ascii_uppercase();
        let mut result = String::with_capacity(4);
        result.push(first_upper as char);
        let get_code = |b: u8| -> Option<char> {
            match (b & 0x7f).to_ascii_lowercase() {
                b'b' | b'f' | b'p' | b'v' => Some('1'),
                b'c' | b'g' | b'j' | b'k' | b'q' | b's' | b'x' | b'z' => Some('2'),
                b'd' | b't' => Some('3'),
                b'l' => Some('4'),
                b'm' | b'n' => Some('5'),
                b'r' => Some('6'),
                _ => None, // a, e, i, o, u, y, h, w
            }
        };

        let mut prev_code = get_code(first_char);

        for b in bytes {
            if result.len() >= 4 {
                break;
            }

            let code = get_code(b);
            if code.is_some() && code != prev_code {
                result.push(code.unwrap());
                prev_code = code;
            } else if code.is_none() {
                // Reset previous code for vowels/separators (a,e,i,o,u,y)
                prev_code = None;
            }
        }

        while result.len() < 4 {
            result.push('0');
        }

        Value::build_text(result)
    }

    pub fn exec_abs(&self) -> Result<Self> {
        Ok(match self {
            Value::Null => Value::Null,
            Value::Numeric(Numeric::Integer(v)) => {
                // `ok_or` would add code that drops the error when there is no overflow.
                Value::from_i64(v.checked_abs().ok_or_else(|| LimboError::IntegerOverflow)?)
            }
            Value::Numeric(Numeric::Float(float)) => Value::from_f64(f64::from(*float).abs()),
            _ => {
                let s = match self {
                    Value::Text(text) => std::borrow::Cow::Borrowed(text.as_str()),
                    Value::Blob(blob) => String::from_utf8_lossy(blob),
                    _ => unreachable!(),
                };

                crate::numeric::str_to_f64(s)
                    .map(|v| Value::from_f64(f64::from(v).abs()))
                    .unwrap_or_else(|| Value::from_f64(0.0))
            }
        })
    }

    pub fn exec_random<F>(generate_random_number: F) -> Self
    where
        F: Fn() -> i64,
    {
        Value::from_i64(generate_random_number())
    }

    /// SQLite default max blob/string size (1GB)
    pub(crate) const MAX_BLOB_LENGTH: i64 = 1_000_000_000;

    pub(super) fn check_length_limit(&self) -> Result<()> {
        self.check_value_limit(&SqlLimits::new())
    }

    pub(crate) fn exec_randomblob_with_limit<F>(&self, fill_bytes: F, limit: usize) -> Result<Value>
    where
        F: Fn(&mut [u8]),
    {
        let length = extract_int_value(self).max(1);

        if length > limit as i64 {
            return Err(LimboError::TooBig);
        }

        let mut blob = crate::alloc::try_vec![0; length as usize]?;
        fill_bytes(&mut blob);
        Ok(Value::Blob(blob))
    }

    pub fn exec_randomblob<F>(&self, fill_bytes: F) -> Result<Value>
    where
        F: Fn(&mut [u8]),
    {
        self.exec_randomblob_with_limit(fill_bytes, SqlLimits::new().value_bytes())
    }

    pub(crate) fn exec_quote_with_limit(&self, limit: usize) -> Result<Self> {
        Ok(match self {
            Value::Null => Value::build_text("NULL"),
            Value::Numeric(Numeric::Integer(i)) => {
                Value::build_text(IntegerText::new(*i).as_str().to_owned())
            }
            Value::Numeric(Numeric::Float(f)) => {
                Value::build_text(format_float_for_quote(f64::from(*f)))
            }
            Value::Blob(b) => {
                // SQLite returns X'hexdigits' for blobs
                let len = 3usize
                    .checked_add(b.len().saturating_mul(2))
                    .ok_or(LimboError::TooBig)?;
                check_length(len, limit)?;
                let mut quoted = String::with_capacity(len);
                quoted.push_str("X'");
                push_hex_upper(&mut quoted, b);
                quoted.push('\'');
                Value::build_text(quoted)
            }
            Value::Text(s) => {
                // The text ends at the first NUL, and each quote is doubled.
                let text = sqlite_text_prefix(s.as_str());
                let quotes = memchr::arch::all::memchr::One::new(b'\'').count(text.as_bytes());
                let len = text
                    .len()
                    .checked_add(quotes)
                    .and_then(|len| len.checked_add(2))
                    .ok_or(LimboError::TooBig)?;
                check_length(len, limit)?;
                let mut quoted = String::with_capacity(len);
                quoted.push('\'');
                if quotes == 0 {
                    quoted.push_str(text);
                } else {
                    push_doubling_quotes(&mut quoted, text);
                }
                quoted.push('\'');
                Value::build_text(quoted)
            }
        })
    }

    pub fn exec_quote(&self) -> Self {
        self.exec_quote_with_limit(SqlLimits::new().value_bytes())
            .expect("the default limit is the engine ceiling")
    }

    pub(crate) fn exec_unistr_quote_with_limit(&self, limit: usize) -> Result<Self> {
        const HEX: &[u8; 16] = b"0123456789abcdef";

        match self {
            Value::Text(s) => {
                let s = s.as_str();
                let mut end = s.len();
                let mut has_ctrl = false;

                for (i, &b) in s.as_bytes().iter().enumerate() {
                    match b {
                        0 => {
                            end = i;
                            break;
                        }
                        1..=0x1f => has_ctrl = true,
                        _ => {}
                    }
                }

                if !has_ctrl {
                    return self.exec_quote_with_limit(limit);
                }

                let prefix = &s[..end];
                let mut extra = 0usize;
                for &b in prefix.as_bytes() {
                    extra = extra.saturating_add(match b {
                        1..=0x1f => 5, // \u00xx is 6 output bytes, replacing 1 input byte.
                        b'\\' | b'\'' => 1,
                        _ => 0,
                    });
                }
                let len = prefix
                    .len()
                    .checked_add(extra)
                    .and_then(|len| len.checked_add("unistr('')".len()))
                    .ok_or(LimboError::TooBig)?;
                check_length(len, limit)?;

                let mut out = String::with_capacity(len);
                out.push_str("unistr('");
                for c in prefix.chars() {
                    match c {
                        '\x01'..='\x1f' => {
                            let b = c as u8;
                            out.push('\\');
                            out.push('u');
                            out.push('0');
                            out.push('0');
                            out.push(HEX[(b >> 4) as usize] as char);
                            out.push(HEX[(b & 0x0f) as usize] as char);
                        }
                        '\\' => out.push_str("\\\\"),
                        '\'' => out.push_str("''"),
                        _ => out.push(c),
                    }
                }
                out.push_str("')");
                Ok(Value::build_text(out))
            }
            _ => self.exec_quote_with_limit(limit),
        }
    }

    #[turso_macros::keep_visibility("public API for Value operations")]
    pub fn exec_unistr_quote(&self) -> Self {
        self.exec_unistr_quote_with_limit(SqlLimits::new().value_bytes())
            .expect("the default limit is the engine ceiling")
    }

    /// `compare` orders two values with the collation of the call.
    pub fn exec_nullif(
        &self,
        second_value: &Self,
        compare: impl FnOnce(&Value, &Value) -> crate::Result<std::cmp::Ordering>,
    ) -> crate::Result<Self> {
        Ok(if compare(self, second_value)?.is_eq() {
            Value::Null
        } else {
            self.clone()
        })
    }

    pub(crate) fn exec_substring_with_limit(
        value: &Value,
        start_value: &Value,
        length_value: Option<&Value>,
        limit: usize,
    ) -> Result<Value> {
        /// Function is stabilized but not released for version 1.88 \
        /// https://doc.rust-lang.org/src/core/str/mod.rs.html#453
        const fn ceil_char_boundary(s: &str, index: usize) -> usize {
            const fn is_utf8_char_boundary(c: u8) -> bool {
                // This is bit magic equivalent to: b < 128 || b >= 192
                (c as i8) >= -0x40
            }

            if index >= s.len() {
                s.len()
            } else {
                let mut i = index;
                while i < s.len() {
                    if is_utf8_char_boundary(s.as_bytes()[i]) {
                        break;
                    }
                    i += 1;
                }

                //  The character boundary will be within four bytes of the index
                debug_assert!(i <= index + 3);

                i
            }
        }

        // Match SQLite's substr algorithm exactly (func.c substrFunc)
        // Uses wrapping arithmetic to match C overflow behavior
        fn calculate_postions(
            mut p1: i64,
            len: usize,
            length_value: Option<&Value>,
        ) -> (usize, usize) {
            let len = len as i64;
            let mut p2 = match length_value {
                Some(Value::Numeric(Numeric::Integer(length))) => *length,
                // SQLite uses SQLITE_LIMIT_LENGTH (default 1 billion) when no explicit length.
                // Using len causes wrong results when p1 is large negative number.
                _ => Value::MAX_BLOB_LENGTH,
            };

            // Track if length was explicitly provided
            let explicit_length = length_value.is_some();

            // Handle negative start position (count from end)
            if p1 < 0 {
                p1 = p1.wrapping_add(len);
                if p1 < 0 {
                    if p2 < 0 {
                        p2 = 0;
                    } else {
                        p2 += p1;
                    }
                    p1 = 0;
                }
            } else if p1 > 0 {
                p1 -= 1; // Convert 1-indexed to 0-indexed
            } else if p2 > 0 && explicit_length {
                // SQLite quirk: when p1==0, p2>0, and explicit length, decrement p2
                // This means substr('x', 0, 3) returns 2 chars, not 3
                // But substr('x', 0) with no length returns whole string
                p2 -= 1;
            }

            // Handle negative length (characters preceding position)
            if p2 < 0 {
                if p2 < -p1 {
                    p2 = p1;
                } else {
                    p2 = -p2;
                }
                p1 -= p2;
            }

            // Clamp to valid range
            let start = p1.max(0).min(len) as usize;
            let end = p1.saturating_add(p2).max(0).min(len) as usize;
            (start, end)
        }

        /// `CAST(value AS INT)`. The arguments are usually integers already, and
        /// for them this skips the general cast.
        fn cast_to_int(value: &Value, limit: usize) -> Result<Value> {
            match value {
                Value::Numeric(Numeric::Integer(i)) => Ok(Value::from_i64(*i)),
                value => value.exec_cast_with_limit("INT", limit),
            }
        }

        let start_value = cast_to_int(start_value, limit)?;
        let length_value = length_value
            .map(|value| cast_to_int(value, limit))
            .transpose()?;

        // If length is explicitly NULL, return NULL (SQLite behavior)
        if matches!(length_value, Some(Value::Null)) {
            return Ok(Value::Null);
        }

        Ok(match (value, start_value) {
            (Value::Blob(b), Value::Numeric(Numeric::Integer(start))) => {
                // sqlite3_value_blob() is NULL for a zero-length blob, so substrFunc returns NULL
                if b.is_empty() {
                    return Ok(Value::Null);
                }
                let (start, end) = calculate_postions(start, b.len(), length_value.as_ref());
                return Ok(Value::from_slice(&b[start..end])?);
            }
            (value, Value::Numeric(Numeric::Integer(start))) => {
                if let Some(text) = value.try_text_ref(limit)? {
                    let s = sqlite_text_prefix(&text);
                    // Use character count to accurately resolve negative offsets in UTF-8 strings
                    let char_count = sqlite_char_count(s);
                    let (mut start, mut end) =
                        calculate_postions(start, char_count, length_value.as_ref());
                    if char_count == s.len() {
                        // Each character is one byte, so the character positions are
                        // the byte positions.
                        return Ok(Value::build_text(s[start..end].to_string()));
                    }

                    // https://github.com/sqlite/sqlite/blob/a248d84f/src/func.c#L417
                    let mut start_byte_idx = 0;
                    end -= start;
                    while start > 0 {
                        start_byte_idx = ceil_char_boundary(s, start_byte_idx + 1);
                        start -= 1;
                    }
                    let mut end_byte_idx = start_byte_idx;
                    while end > 0 {
                        end_byte_idx = ceil_char_boundary(s, end_byte_idx + 1);
                        end -= 1;
                    }
                    Value::build_text(s[start_byte_idx..end_byte_idx].to_string())
                } else {
                    Value::Null
                }
            }
            _ => Value::Null,
        })
    }

    /// `substr` with the engine default value limit.
    pub fn exec_substring(
        value: &Value,
        start_value: &Value,
        length_value: Option<&Value>,
    ) -> Result<Value> {
        Self::exec_substring_with_limit(
            value,
            start_value,
            length_value,
            SqlLimits::new().value_bytes(),
        )
    }

    pub(crate) fn exec_instr_with_limit(&self, pattern: &Value, limit: usize) -> Result<Value> {
        if let (Value::Text(text), Value::Text(pattern)) = (self, pattern) {
            let text = text.as_str();
            let pattern = pattern.as_str();
            check_length(text.len().max(pattern.len()), limit)?;
            return Ok(instr_text(text, pattern));
        }
        if matches!(self, Value::Null) || matches!(pattern, Value::Null) {
            return Ok(Value::Null);
        }

        if let (Value::Blob(reg), Value::Blob(pattern)) = (self, pattern) {
            // SQLite returns 1 for empty pattern (found at position 1)
            if pattern.is_empty() {
                return Ok(Value::from_i64(1));
            }
            let result = if reg.len() <= SHORT_TEXT_BYTES {
                reg.windows(pattern.len())
                    .position(|window| window == *pattern)
                    .map_or(0, |i| i + 1)
            } else {
                memchr::memmem::find(reg, pattern).map_or(0, |i| i + 1)
            };
            return Ok(Value::from_i64(result as i64));
        }

        let reg = self
            .try_text_ref(limit)?
            .expect("a NULL value returns above");
        let pattern = pattern
            .try_text_ref(limit)?
            .expect("a NULL value returns above");

        Ok(instr_text(&reg, &pattern))
    }

    pub fn exec_instr(&self, pattern: &Value) -> Value {
        self.exec_instr_with_limit(pattern, SqlLimits::new().value_bytes())
            .expect("the default limit is the engine ceiling")
    }

    pub(crate) fn exec_subtype(&self) -> Value {
        match self {
            Value::Text(t) => Value::from_i64(i64::from(t.subtype)),
            _ => Value::from_i64(i64::from(TextSubtype::Text)),
        }
    }

    pub fn exec_typeof(&self) -> Value {
        match self {
            Value::Null => Value::build_text("null"),
            Value::Numeric(Numeric::Integer(_)) => Value::build_text("integer"),
            Value::Numeric(Numeric::Float(_)) => Value::build_text("real"),
            Value::Text(_) => Value::build_text("text"),
            Value::Blob(_) => Value::build_text("blob"),
        }
    }

    pub(crate) fn exec_hex_with_limit(&self, limit: usize) -> Result<Value> {
        let integer;
        let real;
        let bytes = match self {
            Value::Text(text) => text.as_str().as_bytes(),
            Value::Numeric(Numeric::Integer(i)) => {
                integer = IntegerText::new(*i);
                integer.as_str().as_bytes()
            }
            Value::Numeric(Numeric::Float(f)) => {
                real = format_float(f64::from(*f));
                real.as_bytes()
            }
            Value::Blob(blob) => blob.as_slice(),
            Value::Null => return Ok(Value::build_text("")),
        };
        check_length(bytes.len(), limit / 2)?;
        Ok(Value::build_text(hex_upper(bytes)))
    }

    pub fn exec_hex(&self) -> Value {
        self.exec_hex_with_limit(SqlLimits::new().value_bytes())
            .expect("the default limit is the engine ceiling")
    }

    pub fn exec_unhex(&self, ignored_chars: Option<&Value>) -> Value {
        match self {
            Value::Null => Value::Null,
            _ => match ignored_chars {
                None => match self.cast_text_ref() {
                    Some(text) => {
                        let input = sqlite_text_prefix(&text);
                        let mut bytes = crate::alloc::vec![0; input.len() / 2];
                        match hex::decode_to_slice(input, &mut bytes) {
                            Ok(()) => Value::from_blob(bytes),
                            Err(_) => Value::Null,
                        }
                    }
                    None => Value::Null,
                },
                Some(ignore) => match ignore.cast_text_ref() {
                    Some(ignore) => {
                        let raw_input_text =
                            self.cast_text_ref().expect("a NULL value returns above");
                        let input = sqlite_text_prefix(&raw_input_text);
                        let mut chars = input.chars().peekable();
                        let mut out =
                            <crate::ValueBlob as crate::alloc::TursoVecExt<u8>>::with_capacity(
                                input.len() / 2,
                            );

                        let is_sep = |c: char| ignore.contains(c) && !c.is_ascii_hexdigit();

                        loop {
                            while let Some(&c) = chars.peek() {
                                if is_sep(c) {
                                    chars.next();
                                } else {
                                    break;
                                }
                            }

                            let Some(c1) = chars.next() else {
                                return Value::Blob(out);
                            };
                            let Some(hi) = c1.to_digit(16) else {
                                return Value::Null;
                            };

                            let Some(c2) = chars.next() else {
                                return Value::Null;
                            };
                            let Some(lo) = c2.to_digit(16) else {
                                return Value::Null;
                            };

                            out.push(((hi << 4) | lo) as u8);
                        }
                    }
                    None => Value::Null,
                },
            },
        }
    }

    /// Returns the raw bytes backing this value for the byte-manipulation
    /// functions (`get_byte`/`set_byte`) and `soundex()`. Blobs are used verbatim; text is
    /// interpreted as its UTF-8 bytes; numbers use their textual form (matching
    /// how `hex()` coerces). `NULL` has no byte view.
    fn byte_view(&self) -> Option<std::borrow::Cow<'_, [u8]>> {
        match self {
            Value::Null => None,
            Value::Blob(b) => Some(std::borrow::Cow::Borrowed(b)),
            Value::Text(t) => Some(std::borrow::Cow::Borrowed(t.as_str().as_bytes())),
            Value::Numeric(_) => Some(std::borrow::Cow::Owned(self.to_string().into_bytes())),
        }
    }

    /// PostgreSQL `get_byte(bytea, offset)`: returns the byte at the 0-based
    /// `offset` as an integer in the range 0..=255. Raises an error when the
    /// offset falls outside `0..length-1`, matching PostgreSQL exactly. A `NULL`
    /// input or offset yields `NULL`.
    pub(crate) fn exec_get_byte(&self, offset: &Value) -> Result<Value> {
        let Value::Numeric(Numeric::Integer(offset)) = offset.exec_cast("INT")? else {
            return Ok(Value::Null);
        };
        let Some(bytes) = self.byte_view() else {
            return Ok(Value::Null);
        };
        let len = bytes.len() as i64;
        if offset < 0 || offset >= len {
            return Err(LimboError::InvalidArgument(format!(
                "index {offset} out of valid range, 0..{}",
                len - 1
            )));
        }
        Ok(Value::from_i64(i64::from(bytes[offset as usize])))
    }

    /// PostgreSQL `set_byte(bytea, offset, newvalue)`: returns a blob with the
    /// byte at the 0-based `offset` replaced by the low 8 bits of `newvalue`.
    /// Raises an error when the offset falls outside `0..length-1`, matching
    /// PostgreSQL exactly. A `NULL` input, offset, or value yields `NULL`.
    pub(crate) fn exec_set_byte(&self, offset: &Value, new_value: &Value) -> Result<Value> {
        let Value::Numeric(Numeric::Integer(offset)) = offset.exec_cast("INT")? else {
            return Ok(Value::Null);
        };
        let Value::Numeric(Numeric::Integer(new_value)) = new_value.exec_cast("INT")? else {
            return Ok(Value::Null);
        };
        let Some(bytes) = self.byte_view() else {
            return Ok(Value::Null);
        };
        let len = bytes.len() as i64;
        if offset < 0 || offset >= len {
            return Err(LimboError::InvalidArgument(format!(
                "index {offset} out of valid range, 0..{}",
                len - 1
            )));
        }
        // Copy into a Turso-allocated blob, then overwrite the target byte in place.
        let mut result = Value::from_slice(&bytes)?;
        if let Value::Blob(out) = &mut result {
            // PostgreSQL truncates the new value to its low 8 bits (int32 stored
            // into an unsigned char), so e.g. 6555 becomes 155 and -1 becomes 255.
            out[offset as usize] = new_value as u8;
        }
        Ok(result)
    }

    pub fn exec_unicode(&self) -> Value {
        let Some(text) = self.cast_text_ref() else {
            return Value::Null;
        };
        match text.chars().next() {
            None | Some('\0') => Value::Null,
            Some(first_char) => Value::from_i64(first_char as u32 as i64),
        }
    }

    pub(crate) fn exec_unistr(&self) -> Result<Value> {
        let text = match self {
            Value::Text(t) => std::borrow::Cow::Borrowed(t.as_str()),
            Value::Numeric(_) | Value::Blob(_) => std::borrow::Cow::Owned(self.to_string()),
            _ => return Ok(Value::Null),
        };
        let bytes = text.as_bytes();
        let len = bytes.len();
        let mut out = String::with_capacity(len);
        let mut i = 0;

        while i < len {
            if bytes[i] != b'\\' {
                let start = i;
                while i < len && bytes[i] != b'\\' {
                    i += 1;
                }
                out.push_str(&text[start..i]);
                continue;
            }

            let v = match bytes.get(i + 1) {
                Some(b'\\') => {
                    out.push('\\');
                    i += 2;
                    continue;
                }
                Some(b) if b.is_ascii_hexdigit() => {
                    let v = parse_n_hex(&bytes[i + 1..], 4)?;
                    i += 5;
                    v
                }
                Some(b'+') => {
                    let v = parse_n_hex(&bytes[i + 2..], 6)?;
                    i += 8;
                    v
                }
                Some(b'u') => {
                    let v = parse_n_hex(&bytes[i + 2..], 4)?;
                    i += 6;
                    v
                }
                Some(b'U') => {
                    let v = parse_n_hex(&bytes[i + 2..], 8)?;
                    i += 10;
                    v
                }
                _ => return Err(LimboError::ParseError("invalid Unicode escape".to_string())),
            };

            // Reject surrogates and values above U+10FFFF. SQLite encodes
            // these as raw bytes, but Value::Text requires valid UTF-8.
            let ch = char::from_u32(v)
                .ok_or_else(|| LimboError::ParseError("invalid Unicode escape".to_string()))?;
            out.push(ch);
        }

        Ok(Value::build_text(out))
    }

    pub fn exec_round(&self, precision: Option<&Value>) -> Value {
        let Some(f) = Numeric::from_value(self).map(|v| v.to_f64()) else {
            return Value::Null;
        };

        let precision = match precision.map(|v| Numeric::from_value(v).map(|v| v.to_f64())) {
            None => 0.0,
            Some(Some(v)) => v,
            Some(None) => return Value::Null,
        };

        if !(-4503599627370496.0..=4503599627370496.0).contains(&f) {
            return Value::from_f64(f);
        }

        let precision = if precision < 1.0 { 0.0 } else { precision };
        let precision = precision.clamp(0.0, 30.0) as usize;

        if precision == 0 {
            return Value::from_f64(((f + if f < 0.0 { -0.5 } else { 0.5 }) as i64) as f64);
        }

        let f: f64 =
            crate::numeric::round_half_away_from_zero_tie(f, precision).unwrap_or_else(|| {
                // A sign, at most 16 integer digits, a point and at most 30 decimals.
                let mut text = StackText::<64>::new();
                write!(text, "{f:.precision$}").expect("the rounded float fits in 64 bytes");
                crate::numeric::str_to_f64(text.as_str())
                    .expect("formatted float should always parse successfully")
                    .into()
            });

        Value::from_f64(f)
    }

    fn exec_trim_with_limit(
        &self,
        pattern: Option<&Value>,
        trim_type: TrimType,
        limit: usize,
    ) -> Result<Value> {
        let Some(text_cow) = self.try_text_ref(limit)? else {
            return Ok(Value::Null);
        };
        let trimmed = match pattern {
            Some(p) => {
                let Some(pat_cow) = p.try_text_ref(limit)? else {
                    return Ok(Value::Null);
                };
                let p_str = pat_cow.as_ref();
                match trim_type {
                    TrimType::All => text_cow.trim_matches(|c| p_str.contains(c)),
                    TrimType::Left => text_cow.trim_start_matches(|c| p_str.contains(c)),
                    TrimType::Right => text_cow.trim_end_matches(|c| p_str.contains(c)),
                }
            }
            None => match trim_type {
                TrimType::All => trim_spaces(&text_cow, true, true),
                TrimType::Left => trim_spaces(&text_cow, true, false),
                TrimType::Right => trim_spaces(&text_cow, false, true),
            },
        };
        Ok(Value::build_text(trimmed.to_string()))
    }

    // Implements TRIM pattern matching.
    pub fn exec_trim(&self, pattern: Option<&Value>) -> Value {
        self.exec_trim_with_limit(pattern, TrimType::All, SqlLimits::new().value_bytes())
            .expect("the default limit is the engine ceiling")
    }

    pub(crate) fn exec_trim_checked(&self, pattern: Option<&Value>, limit: usize) -> Result<Value> {
        self.exec_trim_with_limit(pattern, TrimType::All, limit)
    }

    // Implements RTRIM pattern matching.
    pub fn exec_rtrim(&self, pattern: Option<&Value>) -> Value {
        self.exec_trim_with_limit(pattern, TrimType::Right, SqlLimits::new().value_bytes())
            .expect("the default limit is the engine ceiling")
    }

    pub(crate) fn exec_rtrim_checked(
        &self,
        pattern: Option<&Value>,
        limit: usize,
    ) -> Result<Value> {
        self.exec_trim_with_limit(pattern, TrimType::Right, limit)
    }

    // Implements LTRIM pattern matching.
    pub fn exec_ltrim(&self, pattern: Option<&Value>) -> Value {
        self.exec_trim_with_limit(pattern, TrimType::Left, SqlLimits::new().value_bytes())
            .expect("the default limit is the engine ceiling")
    }

    pub(crate) fn exec_ltrim_checked(
        &self,
        pattern: Option<&Value>,
        limit: usize,
    ) -> Result<Value> {
        self.exec_trim_with_limit(pattern, TrimType::Left, limit)
    }

    pub(crate) fn exec_zeroblob_with_limit(&self, limit: usize) -> Result<Value> {
        let length = extract_int_value(self).max(0);

        if length > limit as i64 {
            return Err(LimboError::TooBig);
        }

        Ok(Value::Blob(crate::alloc::try_vec![0; length as usize]?))
    }

    pub fn exec_zeroblob(&self) -> Result<Value> {
        self.exec_zeroblob_with_limit(SqlLimits::new().value_bytes())
    }

    // exec_if returns whether you should jump
    #[inline(always)]
    pub fn exec_if(&self, jump_if_null: bool, not: bool) -> bool {
        return if let Value::Numeric(Numeric::Integer(i)) = self {
            (*i != 0) != not
        } else {
            exec_if_converted(self, jump_if_null, not)
        };

        // Less common cases kept out of line to keep stack frames small
        #[inline(never)]
        fn exec_if_converted(value: &Value, jump_if_null: bool, not: bool) -> bool {
            match Numeric::from_value(value) {
                Some(v) => v.to_bool() != not,
                None => jump_if_null,
            }
        }
    }

    pub(crate) fn exec_cast_with_limit(&self, datatype: &str, limit: usize) -> Result<Value> {
        if matches!(self, Value::Null) {
            return Ok(Value::Null);
        }
        Ok(match Affinity::affinity(datatype) {
            // NONE	Casting a value to a type-name with no affinity causes the value to be converted into a BLOB. Casting to a BLOB consists of first casting the value to TEXT in the encoding of the database connection, then interpreting the resulting byte sequence as a BLOB instead of as TEXT.
            Affinity::Blob | Affinity::None => {
                if let Value::Blob(blob) = self {
                    return Ok(Value::from_slice(blob)?);
                }
                // Convert to TEXT first, then interpret as BLOB
                // TODO: handle encoding
                let text = self
                    .try_text_ref(limit)?
                    .expect("a NULL value returns before the match");
                return Ok(Value::from_slice(text.as_bytes())?);
            }
            // TEXT To cast a BLOB value to TEXT, the sequence of bytes that make up the BLOB is interpreted as text encoded using the database encoding.
            // Casting an INTEGER or REAL value into TEXT renders the value as if via sqlite3_snprintf() except that the resulting TEXT uses the encoding of the database connection.
            Affinity::Text => {
                // Convert everything to text representation
                // TODO: handle encoding and whatever sqlite3_snprintf does
                let text = self.try_text_ref(limit)?.expect("NULL returned before");
                Value::build_text(text.into_owned())
            }
            Affinity::Real => match self {
                Value::Blob(_) => {
                    let text = self.try_text_ref(limit)?.expect("NULL returned before");
                    Value::from_f64(
                        crate::numeric::str_to_f64(&text)
                            .map(f64::from)
                            .unwrap_or(0.0),
                    )
                }
                Value::Text(t) => {
                    Value::from_f64(crate::numeric::str_to_f64(t).map(f64::from).unwrap_or(0.0))
                }
                Value::Numeric(Numeric::Integer(i)) => Value::from_f64(*i as f64),
                Value::Numeric(Numeric::Float(f)) => Value::Numeric(Numeric::Float(*f)),
                _ => Value::from_f64(0.0),
            },
            Affinity::Integer => match self {
                Value::Blob(_) => {
                    // Convert BLOB to TEXT first
                    let text = self.try_text_ref(limit)?.expect("NULL returned before");
                    Value::from_i64(crate::numeric::str_to_i64(&text).unwrap_or(0))
                }
                Value::Text(t) => Value::from_i64(crate::numeric::str_to_i64(t).unwrap_or(0)),
                Value::Numeric(Numeric::Integer(i)) => Value::from_i64(*i),
                // A cast of a REAL value into an INTEGER follows SQLite's sqlite3RealToI64:
                // truncate toward zero and clamp to i64::MIN/MAX if outside the safe range.
                Value::Numeric(Numeric::Float(f)) => Value::from_i64(real_to_i64(f64::from(*f))),
                _ => Value::from_i64(0),
            },
            Affinity::Numeric => match self {
                Value::Null => Value::Null,
                Value::Numeric(Numeric::Integer(v)) => Value::from_i64(*v),
                Value::Numeric(Numeric::Float(v)) => Value::Numeric(Numeric::Float(*v)),
                _ => {
                    let s = self.try_text_ref(limit)?.expect("NULL returned before");
                    crate::util::checked_cast_text_to_numeric(&s, false)
                        .ok()
                        .unwrap_or_else(|| Value::from_i64(0))
                }
            },
        })
    }

    pub fn exec_cast(&self, datatype: &str) -> Result<Value> {
        self.exec_cast_with_limit(datatype, SqlLimits::new().value_bytes())
    }

    pub(crate) fn exec_replace_with_limit(
        source: &Value,
        pattern: &Value,
        replacement: &Value,
        limit: usize,
    ) -> Result<Value> {
        if let (Value::Text(source), Value::Text(pattern), Value::Text(replacement)) =
            (source, pattern, replacement)
        {
            let source = source.as_str();
            let pattern = pattern.as_str();
            check_length(source.len().max(pattern.len()), limit)?;
            if pattern.is_empty() || pattern.starts_with('\0') {
                return Ok(Value::build_text(source.to_owned()));
            }
            let replacement = replacement.as_str();
            check_length(replacement.len(), limit)?;
            return replace_text(source, pattern, replacement, limit);
        }

        // The replace(X,Y,Z) function returns a string formed by substituting string Z for every occurrence of
        // string Y in string X. The BINARY collating sequence is used for comparisons. If Y is an empty string
        // then return X unchanged. If Z is not initially a string, it is cast to a UTF-8 string prior to processing.

        // A NULL X or Y gives NULL. Like SQLite, Z is only checked after an empty Y has
        // returned X, so replace(X, '', NULL) is X.
        if matches!(source, Value::Null) || matches!(pattern, Value::Null) {
            return Ok(Value::Null);
        }

        // A lossy BLOB-to-TEXT conversion can be up to three times the
        // payload, so check the text that replace() reads and returns.
        let source = source
            .try_text_ref(limit)?
            .expect("a NULL value returns above");
        let pattern = pattern
            .try_text_ref(limit)?
            .expect("a NULL value returns above");
        if pattern.is_empty() || pattern.starts_with('\0') {
            return Ok(Value::build_text(source.into_owned()));
        }

        if matches!(replacement, Value::Null) {
            return Ok(Value::Null);
        }
        let replacement = replacement
            .try_text_ref(limit)?
            .expect("a NULL value returns above");
        replace_text(&source, &pattern, &replacement, limit)
    }

    pub fn exec_replace(source: &Value, pattern: &Value, replacement: &Value) -> Result<Value> {
        Self::exec_replace_with_limit(source, pattern, replacement, SqlLimits::new().value_bytes())
    }

    pub fn exec_math_unary(&self, function: &MathFunc) -> Value {
        let v = Numeric::from_value_strict(self);

        // In case of some functions and integer input, return the input as is
        if let Some(Numeric::Integer(i)) = v {
            if matches! { function, MathFunc::Ceil | MathFunc::Ceiling | MathFunc::Floor | MathFunc::Trunc }
            {
                return Value::from_i64(i);
            }
        }

        let Some(f) = v.map(|v| v.to_f64()) else {
            return Value::Null;
        };

        if matches! { function, MathFunc::Ln | MathFunc::Log10 | MathFunc::Log2 } && f <= 0.0 {
            return Value::Null;
        }

        #[allow(unused_unsafe)]
        let result = match function {
            MathFunc::Acos => unsafe { cmath::acos(f) },
            MathFunc::Acosh => unsafe { cmath::acosh(f) },
            MathFunc::Asin => unsafe { cmath::asin(f) },
            MathFunc::Asinh => unsafe { cmath::asinh(f) },
            MathFunc::Atan => unsafe { cmath::atan(f) },
            MathFunc::Atanh => unsafe { cmath::atanh(f) },
            MathFunc::Ceil | MathFunc::Ceiling => libm::ceil(f),
            MathFunc::Cos => unsafe { cmath::cos(f) },
            MathFunc::Cosh => unsafe { cmath::cosh(f) },
            MathFunc::Degrees => cmath::degrees(f),
            MathFunc::Exp => unsafe { cmath::exp(f) },
            MathFunc::Floor => libm::floor(f),
            MathFunc::Ln => unsafe { cmath::log(f) },
            MathFunc::Log10 => unsafe { cmath::log10(f) },
            MathFunc::Log2 => unsafe { cmath::log2(f) },
            MathFunc::Radians => cmath::radians(f),
            MathFunc::Sin => unsafe { cmath::sin(f) },
            MathFunc::Sinh => unsafe { cmath::sinh(f) },
            MathFunc::Sqrt => libm::sqrt(f),
            MathFunc::Tan => unsafe { cmath::tan(f) },
            MathFunc::Tanh => unsafe { cmath::tanh(f) },
            MathFunc::Trunc => libm::trunc(f),
            _ => unreachable!("Unexpected mathematical unary function {:?}", function),
        };

        Value::from_f64(result)
    }

    pub fn exec_math_binary(&self, rhs: &Value, function: &MathFunc) -> Value {
        let Some(lhs) = Numeric::from_value_strict(self).map(|v| v.to_f64()) else {
            return Value::Null;
        };

        let Some(rhs) = Numeric::from_value_strict(rhs).map(|v| v.to_f64()) else {
            return Value::Null;
        };

        #[allow(unused_unsafe)]
        let result = match function {
            MathFunc::Atan2 => unsafe { cmath::atan2(lhs, rhs) },
            MathFunc::Mod => libm::fmod(lhs, rhs),
            MathFunc::Pow | MathFunc::Power => unsafe { cmath::pow(lhs, rhs) },
            _ => unreachable!("Unexpected mathematical binary function {:?}", function),
        };

        Value::from_f64(result)
    }

    /// Mirrors SQLite's logFunc: log(X) calls log10 directly, and log(B,X)
    /// always computes log(X)/log(B). Special-casing base 2 or 10 to call
    /// their dedicated logarithm functions looks more accurate but shifts
    /// the result by 1 ulp relative to SQLite's ratio.
    #[allow(unused_unsafe)]
    pub fn exec_math_log(&self, base: Option<&Value>) -> Value {
        // SQLite's logFunc type-checks the base, but reads X of log(B, X) with
        // sqlite3_value_double(), so log(10, '100abc') and log(10, x'313030') are 2.0.
        let f = if base.is_some() {
            Numeric::from_value(self)
        } else {
            Numeric::from_value_strict(self)
        };
        let Some(f) = f.map(|v| v.to_f64()) else {
            return Value::Null;
        };

        if f <= 0.0 {
            return Value::Null;
        }

        let base = match base.map(|value| Numeric::from_value_strict(value).map(|v| v.to_f64())) {
            Some(Some(base)) => base,
            Some(None) => return Value::Null,
            None => return Value::from_f64(unsafe { cmath::log10(f) }),
        };

        if base <= 0.0 {
            return Value::Null;
        }

        let log_base = unsafe { cmath::log(base) };
        if log_base <= 0.0 {
            return Value::Null;
        }

        Value::from_f64(unsafe { cmath::log(f) } / log_base)
    }

    pub fn exec_add(&self, rhs: &Value) -> Value {
        (|| Numeric::from_value(self)?.checked_add(Numeric::from_value(rhs)?))().into()
    }

    pub fn exec_subtract(&self, rhs: &Value) -> Value {
        (|| Numeric::from_value(self)?.checked_sub(Numeric::from_value(rhs)?))().into()
    }

    pub fn exec_multiply(&self, rhs: &Value) -> Value {
        (|| Numeric::from_value(self)?.checked_mul(Numeric::from_value(rhs)?))().into()
    }

    pub fn exec_divide(&self, rhs: &Value) -> Value {
        (|| Numeric::from_value(self)?.checked_div(Numeric::from_value(rhs)?))().into()
    }

    pub fn exec_bit_and(&self, rhs: &Value) -> Value {
        (NullableInteger::from(self) & NullableInteger::from(rhs)).into()
    }

    pub fn exec_bit_or(&self, rhs: &Value) -> Value {
        (NullableInteger::from(self) | NullableInteger::from(rhs)).into()
    }

    pub fn exec_remainder(&self, rhs: &Value) -> Value {
        let convert_to_float = matches!(Numeric::from_value(self), Some(Numeric::Float(_)))
            || matches!(Numeric::from_value(rhs), Some(Numeric::Float(_)));

        match NullableInteger::from(self) % NullableInteger::from(rhs) {
            NullableInteger::Null => Value::Null,
            NullableInteger::Integer(v) => {
                if convert_to_float {
                    Value::from_f64(v as f64)
                } else {
                    Value::from_i64(v)
                }
            }
        }
    }

    pub fn exec_bit_not(&self) -> Value {
        (!NullableInteger::from(self)).into()
    }

    pub fn exec_shift_left(&self, rhs: &Value) -> Value {
        (NullableInteger::from(self) << NullableInteger::from(rhs)).into()
    }

    pub fn exec_shift_right(&self, rhs: &Value) -> Value {
        (NullableInteger::from(self) >> NullableInteger::from(rhs)).into()
    }

    pub fn exec_boolean_not(&self) -> Value {
        match Numeric::from_value(self).map(|v| v.to_bool()) {
            None => Value::Null,
            Some(v) => Value::from_i64(!v as i64),
        }
    }

    #[turso_macros::allocation_site(crate::alloc::ValueBlobAllocationSite::Concat)]
    pub(crate) fn exec_concat_with_limit(&self, rhs: &Value, limit: usize) -> Result<Value> {
        match (self, rhs) {
            (Value::Text(lhs), Value::Text(rhs)) => {
                return join_text(lhs.as_str(), rhs.as_str(), limit);
            }
            (Value::Text(lhs), Value::Numeric(Numeric::Integer(rhs))) => {
                return join_text(lhs.as_str(), IntegerText::new(*rhs).as_str(), limit);
            }
            (Value::Numeric(Numeric::Integer(lhs)), Value::Text(rhs)) => {
                return join_text(IntegerText::new(*lhs).as_str(), rhs.as_str(), limit);
            }
            _ => {}
        }

        if let (Value::Blob(lhs), Value::Blob(rhs)) = (self, rhs) {
            let len = lhs.len().checked_add(rhs.len()).ok_or(LimboError::TooBig)?;
            check_length(len, limit)?;
            let mut blob =
                <crate::ValueBlob as crate::alloc::TursoTryWithCapacityExt>::try_with_capacity_ext(
                    len,
                )?;
            blob.extend_from_slice(lhs);
            blob.extend_from_slice(rhs);
            return Ok(Value::Blob(blob));
        }

        let mut lhs_integer = None;
        let mut rhs_integer = None;
        let Some((lhs, rhs)) =
            self.concat_text_operands(rhs, &mut lhs_integer, &mut rhs_integer, limit)?
        else {
            return Ok(Value::Null);
        };
        join_text(&lhs, &rhs, limit)
    }

    pub fn exec_concat(&self, rhs: &Value) -> Result<Value> {
        self.exec_concat_with_limit(rhs, SqlLimits::new().value_bytes())
    }

    /// The TEXT result of `self || rhs`, written into `dest`, which keeps its
    /// buffer when the buffer is large enough. Returns false, and leaves
    /// `dest` as it was, when the result is not TEXT: two BLOBs give a BLOB,
    /// and a NULL operand gives NULL.
    #[turso_macros::allocation_site(crate::alloc::ValueBlobAllocationSite::Concat)]
    pub(crate) fn exec_concat_into_with_limit(
        &self,
        rhs: &Value,
        dest: &mut Text,
        limit: usize,
    ) -> Result<bool> {
        let mut lhs_integer = None;
        let mut rhs_integer = None;
        let Some((lhs, rhs)) =
            self.concat_text_operands(rhs, &mut lhs_integer, &mut rhs_integer, limit)?
        else {
            return Ok(false);
        };
        concat_length(&lhs, &rhs, limit)?;
        dest.replace_with_concat(&lhs, &rhs)?;
        Ok(true)
    }

    #[turso_macros::keep_visibility("public API for Value operations")]
    pub fn exec_concat_into(&self, rhs: &Value, dest: &mut Text) -> Result<bool> {
        self.exec_concat_into_with_limit(rhs, dest, SqlLimits::new().value_bytes())
    }

    /// The operands of `self || rhs` as text, or `None` when the result is
    /// not TEXT: two BLOBs give a BLOB, and a NULL operand gives NULL. The
    /// text of an integer operand goes into `lhs_integer` or `rhs_integer`.
    /// [Self::exec_concat] and [Self::exec_concat_into] get their operands
    /// from this function, so the rules for the operands of `||` are here.
    #[inline(always)]
    fn concat_text_operands<'a>(
        &'a self,
        rhs: &'a Value,
        lhs_integer: &'a mut Option<IntegerText>,
        rhs_integer: &'a mut Option<IntegerText>,
        limit: usize,
    ) -> Result<Option<(Cow<'a, str>, Cow<'a, str>)>> {
        if let (Value::Blob(_), Value::Blob(_)) = (self, rhs) {
            return Ok(None);
        }
        let Some(lhs) = text_of_operand(self, lhs_integer, limit)? else {
            return Ok(None);
        };
        let Some(rhs) = text_of_operand(rhs, rhs_integer, limit)? else {
            return Ok(None);
        };
        Ok(Some((lhs, rhs)))
    }

    pub fn exec_and(&self, rhs: &Value) -> Value {
        match (
            Numeric::from_value(self).map(|v| v.to_bool()),
            Numeric::from_value(rhs).map(|v| v.to_bool()),
        ) {
            (Some(false), _) | (_, Some(false)) => Value::from_i64(0),
            (None, _) | (_, None) => Value::Null,
            _ => Value::from_i64(1),
        }
    }

    pub fn exec_or(&self, rhs: &Value) -> Value {
        match (
            Numeric::from_value(self).map(|v| v.to_bool()),
            Numeric::from_value(rhs).map(|v| v.to_bool()),
        ) {
            (Some(true), _) | (_, Some(true)) => Value::from_i64(1),
            (None, _) | (_, None) => Value::Null,
            _ => Value::from_i64(0),
        }
    }

    pub fn exec_like(pattern: &str, text: &str, escape: Option<char>) -> Result<bool, LimboError> {
        check_like_pattern_length(pattern.as_bytes())?;
        let pattern = sqlite_text_prefix(pattern);
        let text = sqlite_text_prefix(text);

        // An escape character that is not in the pattern has no effect.
        let has_escape = escape.is_some_and(|e| pattern.contains(e));

        // ASCII pattern and text without an escape character, the usual
        // case: match the bytes directly. This comes before the wildcard
        // scans below, which cost more per row than the match itself.
        if !has_escape
            && crate::types::is_ascii(pattern.as_bytes())
            && crate::types::is_ascii(text.as_bytes())
        {
            if text.len() >= SHORT_TEXT_BYTES {
                if let Some(matched) =
                    contains_segments::<b'%', true>(pattern.as_bytes(), text.as_bytes())
                {
                    return Ok(matched);
                }
            }
            return Ok(like_ascii(pattern.as_bytes(), text.as_bytes()));
        }

        // The same with an escape character in the pattern. An escape
        // character that is a wildcard is not a wildcard any more, and the
        // general matcher handles that case.
        if let Some(escape) = escape
            .filter(|&e| has_escape && e.is_ascii() && e != '%' && e != '_')
            .and_then(|e| u8::try_from(e).ok())
        {
            if crate::types::is_ascii(pattern.as_bytes()) && crate::types::is_ascii(text.as_bytes())
            {
                return Ok(like_ascii_escaped(
                    pattern.as_bytes(),
                    text.as_bytes(),
                    escape,
                ));
            }
        }

        // SQLite reads U+FFFE and U+FFFF as U+FFFD. The byte comparisons of
        // the fast paths below keep them, so a fast path is taken only when
        // neither operand has them. The scan for them runs only when a fast
        // path applies, so a pattern that needs pattern_compare does not pay
        // for it.
        let no_noncharacter = || !has_noncharacter(pattern) && !has_noncharacter(text);

        // 1. Exact match (no wildcards)
        if !has_escape && !pattern.contains(['%', '_']) && no_noncharacter() {
            return Ok(pattern.eq_ignore_ascii_case(text));
        }

        // 2. Fast Path: 'abc%' (Prefix)
        if !has_escape
            && pattern.ends_with('%')
            && !pattern[..pattern.len() - 1].contains(['%', '_'])
            && no_noncharacter()
        {
            let prefix = &pattern[..pattern.len() - 1];
            if text.len() >= prefix.len() && text.is_char_boundary(prefix.len()) {
                return Ok(text[..prefix.len()].eq_ignore_ascii_case(prefix));
            }
            // Fall through to pattern_compare if boundary check fails (multi-byte UTF-8)
        }

        // 3. Fast Path: '%abc' (Suffix)
        if !has_escape
            && pattern.starts_with('%')
            && !pattern[1..].contains(['%', '_'])
            && no_noncharacter()
        {
            let suffix = &pattern[1..];
            let start = text.len().wrapping_sub(suffix.len());
            if text.len() >= suffix.len() && text.is_char_boundary(start) {
                return Ok(text[start..].eq_ignore_ascii_case(suffix));
            }
            // Fall through to pattern_compare if boundary check fails (multi-byte UTF-8)
        }

        // 4. Fast Path: '%a%b%...' (contains). The segments are valid UTF-8
        // and cannot match inside a character, as in `find_ascii_case_insensitive`.
        if !has_escape && text.len() >= SHORT_TEXT_BYTES && no_noncharacter() {
            if let Some(matched) =
                contains_segments::<b'%', true>(pattern.as_bytes(), text.as_bytes())
            {
                return Ok(matched);
            }
        }

        // For valid UTF-8, SqliteUtf8Chars gives the characters of str::chars,
        // except that it reads U+FFFE and U+FFFF as U+FFFD, as SQLite does.
        Ok(pattern_compare(
            SqliteUtf8Chars::new(pattern.as_bytes()),
            SqliteUtf8Chars::new(text.as_bytes()),
            &LIKE_INFO,
            escape.map(u32::from),
        ) == CompareResult::Match)
    }

    /// LIKE with a pattern or text that is not valid UTF-8 (a BLOB operand).
    /// The bytes are read as SQLite's sqlite3Utf8Read reads them (see
    /// `SqliteUtf8Chars`), so a character can be any `u32`, also one above
    /// U+10FFFF, and `escape` is such a character. There are no fast paths
    /// that compare bytes, because different invalid byte sequences can be
    /// the same character.
    pub(crate) fn exec_like_bytes(
        pattern: &[u8],
        text: &[u8],
        escape: Option<u32>,
    ) -> Result<bool, LimboError> {
        check_like_pattern_length(pattern)?;
        Ok(pattern_compare(
            SqliteUtf8Chars::new(sqlite_bytes_prefix(pattern)),
            SqliteUtf8Chars::new(sqlite_bytes_prefix(text)),
            &LIKE_INFO,
            escape,
        ) == CompareResult::Match)
    }

    /// GLOB with a pattern or text that is not valid UTF-8, read as
    /// `exec_like_bytes` reads it.
    pub(crate) fn exec_glob_bytes(pattern: &[u8], text: &[u8]) -> Result<bool, LimboError> {
        check_like_pattern_length(pattern)?;
        Ok(pattern_compare(
            SqliteUtf8Chars::new(sqlite_bytes_prefix(pattern)),
            SqliteUtf8Chars::new(sqlite_bytes_prefix(text)),
            &GLOB_INFO,
            None,
        ) == CompareResult::Match)
    }

    pub fn exec_glob(pattern: &str, text: &str) -> Result<bool, LimboError> {
        const GLOB_CHARS: [char; 3] = ['*', '?', '['];

        check_like_pattern_length(pattern.as_bytes())?;
        let pattern = sqlite_text_prefix(pattern);
        let text = sqlite_text_prefix(text);

        // ASCII pattern and text, the usual case: match the bytes directly,
        // as LIKE does.
        if crate::types::is_ascii(pattern.as_bytes()) && crate::types::is_ascii(text.as_bytes()) {
            if text.len() >= SHORT_TEXT_BYTES {
                if let Some(matched) =
                    contains_segments::<b'*', false>(pattern.as_bytes(), text.as_bytes())
                {
                    return Ok(matched);
                }
            }
            return Ok(if pattern.contains('[') {
                glob_ascii_with_sets(pattern.as_bytes(), text.as_bytes())
            } else {
                glob_ascii(pattern.as_bytes(), text.as_bytes())
            });
        }

        // The fast paths below compare bytes, so they are taken only when
        // neither operand has U+FFFE or U+FFFF (see exec_like).
        let no_noncharacter = || !has_noncharacter(pattern) && !has_noncharacter(text);

        // 1. Exact match (no wildcards)
        if !pattern.contains(GLOB_CHARS) && no_noncharacter() {
            return Ok(pattern == text);
        }

        // 2. Fast Path: 'abc*' (Prefix)
        if pattern.ends_with('*')
            && !pattern[..pattern.len() - 1].contains(GLOB_CHARS)
            && no_noncharacter()
        {
            let prefix = &pattern[..pattern.len() - 1];
            if text.len() >= prefix.len() && text.is_char_boundary(prefix.len()) {
                return Ok(&text[..prefix.len()] == prefix);
            }
            // Fall through to pattern_compare if boundary check fails (multi-byte UTF-8)
        }

        // 3. Fast Path: '*abc' (Suffix)
        if pattern.starts_with('*') && !pattern[1..].contains(GLOB_CHARS) && no_noncharacter() {
            let suffix = &pattern[1..];
            let start = text.len().wrapping_sub(suffix.len());
            if text.len() >= suffix.len() && text.is_char_boundary(start) {
                return Ok(&text[start..] == suffix);
            }
            // Fall through to pattern_compare if boundary check fails (multi-byte UTF-8)
        }

        // 4. Fast Path: '*a*b*...' (contains), as in exec_like.
        if text.len() >= SHORT_TEXT_BYTES && no_noncharacter() {
            if let Some(matched) =
                contains_segments::<b'*', false>(pattern.as_bytes(), text.as_bytes())
            {
                return Ok(matched);
            }
        }

        // See the end of exec_like.
        Ok(pattern_compare(
            SqliteUtf8Chars::new(pattern.as_bytes()),
            SqliteUtf8Chars::new(text.as_bytes()),
            &GLOB_INFO,
            None,
        ) == CompareResult::Match)
    }

    /// `compare` orders two values with the collation of the call.
    pub fn exec_min<'a>(
        regs: impl Iterator<Item = &'a Value>,
        compare: impl FnMut(&Value, &Value) -> crate::Result<std::cmp::Ordering>,
    ) -> crate::Result<Value> {
        // Like SQLite, a later argument equal to the minimum replaces it.
        Self::extreme(regs, std::cmp::Ordering::is_le, compare)
    }

    /// `compare` orders two values with the collation of the call.
    pub fn exec_max<'a>(
        regs: impl Iterator<Item = &'a Value>,
        compare: impl FnMut(&Value, &Value) -> crate::Result<std::cmp::Ordering>,
    ) -> crate::Result<Value> {
        Self::extreme(regs, std::cmp::Ordering::is_gt, compare)
    }

    /// Walks the arguments and keeps the current best, replacing it with an
    /// argument `v` when `replaces(compare(v, best))`. SQLite: a
    /// multi-argument min() or max() returns NULL if any argument is NULL.
    fn extreme<'a>(
        regs: impl Iterator<Item = &'a Value>,
        replaces: fn(std::cmp::Ordering) -> bool,
        mut compare: impl FnMut(&Value, &Value) -> crate::Result<std::cmp::Ordering>,
    ) -> crate::Result<Value> {
        let mut result: Option<&Value> = None;
        for v in regs {
            if matches!(v, Value::Null) {
                return Ok(Value::Null);
            }
            result = Some(match result {
                Some(best) if !replaces(compare(v, best)?) => best,
                _ => v,
            });
        }
        Ok(result.cloned().unwrap_or(Value::Null))
    }

    /// Fallibly concatenate another value onto this Text value, converting it to a string.
    /// Panics if self is not a Text value.
    pub(super) fn exec_group_concat_with_limit(
        &mut self,
        other: &Value,
        limit: usize,
    ) -> Result<()> {
        let Value::Text(text) = self else {
            panic!("group_concat accumulator must be a Text value");
        };
        let acc = match &mut text.value {
            std::borrow::Cow::Owned(s) => s,
            borrowed => {
                let mut s = String::new();
                s.try_reserve(borrowed.len())?;
                s.push_str(borrowed);
                *borrowed = std::borrow::Cow::Owned(s);
                let std::borrow::Cow::Owned(s) = borrowed else {
                    unreachable!("accumulator was just converted to Owned");
                };
                s
            }
        };
        let rendered = match other {
            Value::Text(text) => Cow::Borrowed(text.as_str()),
            Value::Null => Cow::Borrowed(""),
            other => other
                .try_text_ref(limit)?
                .expect("only NULL converts to text without a value"),
        };
        let len = acc
            .len()
            .checked_add(rendered.len())
            .ok_or(LimboError::TooBig)?;
        check_length(len, limit)?;
        acc.try_reserve(rendered.len())?;
        acc.push_str(&rendered);
        Ok(())
    }

    pub(super) fn exec_group_concat(&mut self, other: &Value) -> Result<()> {
        self.exec_group_concat_with_limit(other, SqlLimits::new().value_bytes())
    }

    pub(crate) fn exec_concat_strings_with_limit<'a, T: Iterator<Item = &'a Self> + Clone>(
        registers: T,
        limit: usize,
    ) -> Result<Self> {
        // Reserve the exact length, including the rendered bytes of numbers.
        let capacity = registers.clone().try_fold(0usize, |sum, val| {
            sum.checked_add(concat_part_len(val))
                .ok_or(LimboError::TooBig)
        })?;
        check_length(capacity, limit)?;
        let mut result = String::new();
        result
            .try_reserve_exact(capacity)
            .map_err(|_| LimboError::OutOfMemory)?;
        for val in registers {
            append_concat_part(&mut result, val);
        }
        Ok(Value::build_text(result))
    }

    pub fn exec_concat_strings<'a, T: Iterator<Item = &'a Self> + Clone>(
        registers: T,
    ) -> Result<Self> {
        Self::exec_concat_strings_with_limit(registers, SqlLimits::new().value_bytes())
    }

    pub(crate) fn exec_concat_ws_with_limit<'a, T: ExactSizeIterator<Item = &'a Self>>(
        mut registers: T,
        limit: usize,
    ) -> Result<Self> {
        if registers.len() == 0 {
            return Ok(Value::Null);
        }

        let separator_value = registers
            .next()
            .expect("registers should have at least one element after length check");
        if matches!(separator_value, Value::Null) {
            return Ok(Value::Null);
        }
        // SQLite inserts the separator only after at least one byte of an
        // earlier argument, so an empty leading argument does not start the
        // result but an empty later one still gets a separator.
        // Measure every part first, without converting a BLOB to text, so the
        // total limit rejects the result before any part is materialized.
        let mut parts: SmallVec<[&Self; 8]> = SmallVec::new();
        let mut result_len = 0usize;
        let mut separator_len = None;
        for value in registers {
            if matches!(value, Value::Null) {
                continue;
            }
            let len = concat_part_len(value);
            if parts.is_empty() {
                if len == 0 {
                    continue;
                }
            } else {
                let len = *separator_len.get_or_insert_with(|| concat_part_len(separator_value));
                result_len = result_len.checked_add(len).ok_or(LimboError::TooBig)?;
            }
            result_len = result_len.checked_add(len).ok_or(LimboError::TooBig)?;
            parts.push(value);
        }
        check_length(result_len, limit)?;
        let separator = match separator_len {
            Some(_) => separator_value
                .try_text_ref(limit)?
                .expect("non-NULL concat_ws separator converts to text"),
            None => Cow::Borrowed(""),
        };
        let mut result = String::new();
        result
            .try_reserve_exact(result_len)
            .map_err(|_| LimboError::OutOfMemory)?;
        for (index, value) in parts.into_iter().enumerate() {
            if index > 0 {
                result.push_str(&separator);
            }
            append_concat_part(&mut result, value);
        }
        Ok(Value::build_text(result))
    }

    pub fn exec_concat_ws<'a, T: ExactSizeIterator<Item = &'a Self>>(registers: T) -> Result<Self> {
        Self::exec_concat_ws_with_limit(registers, SqlLimits::new().value_bytes())
    }

    pub fn exec_char<'a, T: Iterator<Item = &'a Self>>(values: T) -> Self {
        let result: String = values
            .map(|x| {
                // char() coerces every argument to an integer codepoint, the
                // same way sqlite3_value_int64 / CAST(... AS INTEGER) does:
                // text and blobs by their numeric prefix (0 if none), floats by
                // truncation, NULL as 0. Turso previously accepted only integer
                // arguments and dropped the rest.
                let codepoint = match x {
                    Value::Numeric(Numeric::Integer(i)) => *i,
                    Value::Numeric(Numeric::Float(f)) => real_to_i64(f64::from(*f)),
                    Value::Text(t) => crate::numeric::str_to_i64(t.as_str()).unwrap_or(0),
                    Value::Blob(b) => {
                        crate::numeric::str_to_i64(String::from_utf8_lossy(b).as_ref()).unwrap_or(0)
                    }
                    Value::Null => 0,
                };
                // Invalid codepoints (negative, surrogates, or > U+10FFFF)
                // become U+FFFD, matching SQLite. Range-check the i64 before
                // narrowing, or 4294967296 would wrap to U+0000.
                u32::try_from(codepoint)
                    .ok()
                    .and_then(char::from_u32)
                    .unwrap_or('\u{FFFD}')
            })
            .collect();
        Value::build_text(result)
    }
}

#[inline]
fn concat_part_len(value: &Value) -> usize {
    match value {
        Value::Null => 0,
        Value::Text(text) => text.as_str().len(),
        Value::Blob(blob) => lossy_utf8_len(blob),
        Value::Numeric(Numeric::Integer(i)) => IntegerText::new(*i).as_str().len(),
        Value::Numeric(Numeric::Float(f)) => format_float(f64::from(*f)).len(),
    }
}

#[inline]
fn append_concat_part(out: &mut String, value: &Value) {
    match value {
        Value::Null => {}
        Value::Text(text) => out.push_str(text.as_str()),
        Value::Blob(blob) => push_lossy_utf8(out, blob),
        Value::Numeric(Numeric::Integer(i)) => out.push_str(IntegerText::new(*i).as_str()),
        Value::Numeric(Numeric::Float(f)) => out.push_str(&format_float(f64::from(*f))),
    }
}

/// Append `text` to `out`, with each quote doubled.
///
/// Not inlined: `exec_quote` calls it only for text that has a quote, and
/// the loop inlined into `exec_quote` made the quote of other text slower.
#[inline(never)]
fn push_doubling_quotes(out: &mut String, text: &str) {
    // On long text, jump from quote to quote. A quote is ASCII, so each
    // part ends on a character boundary.
    if text.len() > SHORT_TEXT_BYTES {
        let mut start = 0;
        for i in memchr::memchr_iter(b'\'', text.as_bytes()) {
            out.push_str(&text[start..=i]);
            out.push('\'');
            start = i + 1;
        }
        out.push_str(&text[start..]);
        return;
    }
    // Each part ends with a quote, and the push after it adds the second
    // quote. On short text, this loop costs less than `split('\'')`, which
    // searches for a char.
    let mut start = 0;
    for (i, byte) in text.bytes().enumerate() {
        if byte == b'\'' {
            out.push_str(&text[start..=i]);
            out.push('\'');
            start = i + 1;
        }
    }
    out.push_str(&text[start..]);
}

/// `bytes` as upper-case hex digits, two for each byte, as `hex::encode_upper`
/// writes them.
fn hex_upper(bytes: &[u8]) -> String {
    let mut hex = String::with_capacity(bytes.len() * 2);
    push_hex_upper(&mut hex, bytes);
    hex
}

/// Appends the upper-case hex digits of `bytes` to `out`.
pub fn push_hex_upper(out: &mut String, bytes: &[u8]) {
    const HEX_DIGITS: &[u8; 16] = b"0123456789ABCDEF";
    out.reserve(bytes.len() * 2);
    let start = out.len();
    // SAFETY: only ASCII hex digits are written, so `out` stays valid UTF-8.
    let out_bytes = unsafe { out.as_mut_vec() };
    // The reserve above fits two digits per byte in the spare capacity.
    let spare = &mut out_bytes.spare_capacity_mut()[..bytes.len() * 2];
    for (pair, &byte) in spare.chunks_exact_mut(2).zip(bytes.iter()) {
        pair[0].write(HEX_DIGITS[usize::from(byte >> 4)]);
        pair[1].write(HEX_DIGITS[usize::from(byte & 0x0F)]);
    }
    // SAFETY: every byte of the spare capacity above was written.
    unsafe { out_bytes.set_len(start + bytes.len() * 2) };
}

/// `text` without the spaces at its start when `left` is true and at its end
/// when `right` is true, as `trim_start_matches(' ')` and
/// `trim_end_matches(' ')` give it. A space is one byte, so the bytes are
/// compared directly, and the cuts are at character boundaries.
fn trim_spaces(text: &str, left: bool, right: bool) -> &str {
    let bytes = text.as_bytes();
    let start = if left {
        bytes.iter().position(|&b| b != b' ').unwrap_or(bytes.len())
    } else {
        0
    };
    let end = if right {
        bytes[start..]
            .iter()
            .rposition(|&b| b != b' ')
            .map_or(start, |i| start + i + 1)
    } else {
        bytes.len()
    };
    &text[start..end]
}

/// Text of at most `N` bytes in a stack buffer, written with `write!`.
struct StackText<const N: usize> {
    buf: [u8; N],
    len: usize,
}

impl<const N: usize> StackText<N> {
    fn new() -> Self {
        Self {
            buf: [0; N],
            len: 0,
        }
    }

    fn as_str(&self) -> &str {
        std::str::from_utf8(&self.buf[..self.len]).expect("only whole strings are written")
    }
}

impl<const N: usize> std::fmt::Write for StackText<N> {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        let end = self.len + s.len();
        let dst = self.buf.get_mut(self.len..end).ok_or(std::fmt::Error)?;
        dst.copy_from_slice(s.as_bytes());
        self.len = end;
        Ok(())
    }
}

#[inline]
fn replace_text(source: &str, pattern: &str, replacement: &str, limit: usize) -> Result<Value> {
    let capacity = if replacement.len() == pattern.len()
        || (source.len() <= SHORT_TEXT_BYTES && replacement.len() < pattern.len())
    {
        // The result fits in the input length. For short inputs, the
        // small amount of spare capacity costs less than a second search.
        source.len()
    } else {
        let matches = source.matches(pattern).count();
        if replacement.len() > pattern.len() {
            let growth = (replacement.len() - pattern.len())
                .checked_mul(matches)
                .ok_or(LimboError::TooBig)?;
            source.len().checked_add(growth).ok_or(LimboError::TooBig)?
        } else {
            source.len() - (pattern.len() - replacement.len()) * matches
        }
    };
    check_length(capacity, limit)?;
    Ok(Value::build_text(replace_all(
        source,
        pattern,
        replacement,
        capacity,
    )?))
}

/// `source.replace(pattern, replacement)`, after reserving enough room for
/// the result. A short source is searched with `find_text`, which costs less
/// than the setup of the general search.
// Not inlined: when the compiler inlines this loop into `exec_replace`, its
// one caller, it can stop inlining the `push_str` calls of the loop, and the
// function then makes a call to grow the string for each part it copies.
#[inline(never)]
fn replace_all(source: &str, pattern: &str, replacement: &str, capacity: usize) -> Result<String> {
    turso_assert!(
        !pattern.is_empty(),
        "replace() returns before the search for an empty pattern"
    );
    let mut result = String::new();
    result
        .try_reserve_exact(capacity)
        .map_err(|_| LimboError::OutOfMemory)?;
    let mut last_end = 0;
    if source.len() <= SHORT_TEXT_BYTES {
        while let Some(offset) = find_text(&source[last_end..], pattern) {
            let start = last_end + offset;
            result.push_str(&source[last_end..start]);
            result.push_str(replacement);
            last_end = start + pattern.len();
        }
    } else {
        for (start, part) in source.match_indices(pattern) {
            result.push_str(&source[last_end..start]);
            result.push_str(replacement);
            last_end = start + part.len();
        }
    }
    result.push_str(&source[last_end..]);
    Ok(result)
}

#[inline]
fn instr_text(text: &str, pattern: &str) -> Value {
    match find_text(text, pattern) {
        Some(byte_pos) => Value::from_i64((sqlite_char_count(&text[..byte_pos]) + 1) as i64),
        None => Value::from_i64(0),
    }
}

/// The byte offset of the first `needle` in `haystack`, as `haystack.find(needle)`
/// gives it. In a text of at most 64 bytes, the needle is compared at each
/// byte, which costs less than the setup of the general search. A UTF-8
/// needle can only match at the start of a character, so the offset is the
/// same.
#[turso_macros::spec(ensures: |out| *out == haystack.find(needle))]
fn find_text(haystack: &str, needle: &str) -> Option<usize> {
    let needle_bytes = needle.as_bytes();
    match needle_bytes {
        [first, ..] if haystack.len() <= SHORT_TEXT_BYTES => haystack
            .as_bytes()
            .windows(needle_bytes.len())
            .position(|window| window[0] == *first && window == needle_bytes),
        _ => haystack.find(needle),
    }
}

/// The longest text that `find_text` searches byte by byte.
const SHORT_TEXT_BYTES: usize = 64;

/// The longest value that `first_nul` tests a machine word at a time before
/// it switches to `memchr`.
const FIRST_NUL_SHORT_BYTES: usize = 64;

/// `lhs` followed by `rhs`, as a TEXT value.
#[inline]
fn join_text(lhs: &str, rhs: &str, limit: usize) -> Result<Value> {
    let len = concat_length(lhs, rhs, limit)?;
    let mut joined = String::new();
    joined
        .try_reserve_exact(len)
        .map_err(|_| LimboError::OutOfMemory)?;
    joined.push_str(lhs);
    joined.push_str(rhs);
    Ok(Value::build_text(joined))
}

/// Gives the length of `lhs || rhs`, or `TooBig` if it exceeds the limit.
#[inline(always)]
fn concat_length(lhs: &str, rhs: &str, limit: usize) -> Result<usize> {
    let len = lhs.len().checked_add(rhs.len()).ok_or(LimboError::TooBig)?;
    check_length(len, limit)?;
    Ok(len)
}

/// The text of `value` as `try_text_ref` gives it, but the text of an
/// integer goes into `integer`, on the stack of the caller, and not into a
/// new `String`.
fn text_of_operand<'a>(
    value: &'a Value,
    integer: &'a mut Option<IntegerText>,
    limit: usize,
) -> Result<Option<Cow<'a, str>>> {
    match value {
        Value::Numeric(Numeric::Integer(i)) => {
            let text = integer.insert(IntegerText::new(*i));
            check_length(text.as_str().len(), limit)?;
            Ok(Some(Cow::Borrowed(text.as_str())))
        }
        value => value.try_text_ref(limit),
    }
}

/// Parse exactly `n` hex digits into a u32. Mirrors SQLite's isNHex().
fn parse_n_hex(bytes: &[u8], n: usize) -> Result<u32> {
    if bytes.len() < n {
        return Err(LimboError::ParseError("invalid Unicode escape".to_string()));
    }
    let mut v: u32 = 0;
    for &b in &bytes[..n] {
        let digit = match b {
            b'0'..=b'9' => b - b'0',
            b'a'..=b'f' => b - b'a' + 10,
            b'A'..=b'F' => b - b'A' + 10,
            _ => return Err(LimboError::ParseError("invalid Unicode escape".to_string())),
        };
        v = (v << 4) | digit as u32;
    }
    Ok(v)
}

/// Whether `s` has U+FFFE or U+FFFF, which SQLite's LIKE and GLOB read as
/// U+FFFD (see `SqliteUtf8Chars`).
fn has_noncharacter(s: &str) -> bool {
    // U+FFFE and U+FFFF are the bytes EF BF BE and EF BF BF. The search for
    // EF alone is fast and is enough for most text.
    let bytes = s.as_bytes();
    bytes.contains(&0xEF)
        && bytes
            .windows(3)
            .any(|w| w[0] == 0xEF && w[1] == 0xBF && w[2] & 0xFE == 0xBE)
}

/// The bytes before the first NUL, which ends a LIKE or GLOB operand in SQLite.
pub(crate) fn sqlite_bytes_prefix(bytes: &[u8]) -> &[u8] {
    &bytes[..first_nul(bytes).unwrap_or(bytes.len())]
}

/// SQLite's limit on the length in bytes of a LIKE or GLOB pattern
/// (SQLITE_LIMIT_LIKE_PATTERN_LENGTH).
fn check_like_pattern_length(pattern: &[u8]) -> Result<(), LimboError> {
    const MAX_LIKE_PATTERN_LENGTH: usize = 50000;
    if pattern.len() > MAX_LIKE_PATTERN_LENGTH {
        return Err(LimboError::SqlError(
            "LIKE or GLOB pattern too complex".to_string(),
        ));
    }
    Ok(())
}

/// Result of LIKE pattern comparison.
/// `NoWildcardMatch` signals an early abort when a literal after `%` cannot be found,
/// allowing the algorithm to skip unnecessary backtracking.
#[derive(PartialEq)]
enum CompareResult {
    Match,
    NoMatch,
    NoWildcardMatch,
}

struct PatternInfo {
    match_all: u32,
    match_one: u32,
    match_set: Option<u32>,
    no_case: bool,
}

const LIKE_INFO: PatternInfo = PatternInfo {
    match_all: '%' as u32,
    match_one: '_' as u32,
    match_set: None,
    no_case: true,
};

/// LIKE without an escape character over ASCII bytes: `_` matches one byte,
/// `%` any run of bytes, letters compare without case. Same answers as
/// `pattern_compare` with `LIKE_INFO` for every ASCII input (see the tests).
fn like_ascii(pattern: &[u8], text: &[u8]) -> bool {
    wildcard_ascii::<b'%', b'_', true, false, false>(pattern, text, 0)
}

/// LIKE over ASCII bytes with the escape character `escape`, which is not `%`
/// or `_`. Same answers as `pattern_compare` with `LIKE_INFO` for every ASCII
/// input (see the tests). Out of line, so that the usual matcher without an
/// escape character stays small.
#[inline(never)]
fn like_ascii_escaped(pattern: &[u8], text: &[u8], escape: u8) -> bool {
    wildcard_ascii::<b'%', b'_', true, true, false>(pattern, text, escape)
}

/// GLOB without a set over ASCII bytes: `?` matches one byte, `*` any run of
/// bytes, letters compare with case. Same answers as `pattern_compare` with
/// `GLOB_INFO` for every ASCII input (see the tests).
fn glob_ascii(pattern: &[u8], text: &[u8]) -> bool {
    wildcard_ascii::<b'*', b'?', false, false, false>(pattern, text, 0)
}

/// GLOB with a set, such as `[^0-9]`, over ASCII bytes. Same answers as
/// `pattern_compare` with `GLOB_INFO` for every ASCII input (see the tests).
/// Out of line, so that the usual matcher without a set stays small.
#[inline(never)]
fn glob_ascii_with_sets(pattern: &[u8], text: &[u8]) -> bool {
    wildcard_ascii::<b'*', b'?', false, false, true>(pattern, text, 0)
}

/// The offset of `needle` in `haystack`, with ASCII letters compared
/// without case, as LIKE compares them. Both case variants of the needle's
/// first byte are searched at once; the bytes of a multi-byte UTF-8
/// character are all at least 0x80, so a match cannot start inside one.
#[turso_macros::spec(
    requires: !needle.is_empty(),
    ensures: |out| *out == haystack
        .windows(needle.len())
        .position(|window| window.eq_ignore_ascii_case(needle)),
)]
fn find_ascii_case_insensitive(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.len() == 1 {
        return memchr::memchr2(
            needle[0].to_ascii_lowercase(),
            needle[0].to_ascii_uppercase(),
            haystack,
        );
    }
    let (first_lower, first_upper) = (
        needle[0].to_ascii_lowercase(),
        needle[0].to_ascii_uppercase(),
    );
    let mut start = 0;
    while let Some(found) = memchr::memchr2(first_lower, first_upper, &haystack[start..]) {
        let candidate = start + found;
        if candidate + needle.len() <= haystack.len()
            && haystack[candidate..candidate + needle.len()].eq_ignore_ascii_case(needle)
        {
            return Some(candidate);
        }
        start = candidate + 1;
    }
    None
}

/// `Some(matched)` when `pattern` has the shape `ANY a ANY b ANY ... ANY`
/// over literal segments and `text` contains the segments in order, `None`
/// when the pattern has another shape. `ANY` is `%` for LIKE and `*` for
/// GLOB. With `NO_CASE`, letters compare without case as LIKE compares them
/// and `_` is not a literal; without it, `?` and `[` are not literals.
/// Taking each segment at its leftmost match cannot rule out a later match,
/// so the greedy scan gives the same answer as `pattern_compare` for this
/// shape. Out of line so that building the search does not slow the short
/// patterns that never reach it.
#[inline(never)]
fn contains_segments<const ANY: u8, const NO_CASE: bool>(
    pattern: &[u8],
    text: &[u8],
) -> Option<bool> {
    if pattern.len() < 2 || pattern[0] != ANY || pattern[pattern.len() - 1] != ANY {
        return None;
    }
    let mut pos = 0;
    for segment in pattern[1..pattern.len() - 1].split(|&b| b == ANY) {
        if segment.is_empty() {
            continue;
        }
        if NO_CASE {
            if segment.contains(&b'_') {
                return None;
            }
        } else if segment.contains(&b'?') || segment.contains(&b'[') {
            return None;
        }
        let found = if NO_CASE {
            find_ascii_case_insensitive(&text[pos..], segment)
        } else {
            memchr::memmem::find(&text[pos..], segment)
        };
        match found {
            Some(found) => pos += found + segment.len(),
            None => return Some(false),
        }
    }
    Some(true)
}

/// Match ASCII bytes with a pattern in which `ANY` matches any run of bytes
/// and `ONE` matches one byte. With `NO_CASE`, letters compare without case.
/// With `HAS_ESCAPE`, the byte `escape`, which is not `ANY` or `ONE`, makes
/// the next pattern byte a literal, and a pattern that ends with it matches
/// nothing. With `HAS_SET`, `[` starts a set of GLOB. The last `ANY` seen is
/// the only backtrack point, as in the classic wildcard match: when the bytes
/// after it stop matching, the run it covers grows by one and the match
/// resumes after it.
fn wildcard_ascii<
    const ANY: u8,
    const ONE: u8,
    const NO_CASE: bool,
    const HAS_ESCAPE: bool,
    const HAS_SET: bool,
>(
    pattern: &[u8],
    text: &[u8],
    escape: u8,
) -> bool {
    let (mut p, mut t) = (0, 0);
    let mut backtrack: Option<(usize, usize)> = None;
    while let Some(&byte) = text.get(t) {
        let same = |c: u8| c == byte || (NO_CASE && c.eq_ignore_ascii_case(&byte));
        // The number of pattern bytes that match this byte of the text.
        let matched_len = match pattern.get(p) {
            Some(&c) if c == ANY => {
                p += 1;
                match pattern.get(p) {
                    None => return true,
                    // The rest can only match where the text has this literal.
                    Some(&literal) if HAS_SET && ![ANY, ONE, b'['].contains(&literal) => {
                        match memchr::memchr(literal, &text[t..]) {
                            Some(offset) => t += offset,
                            None => return false,
                        }
                    }
                    Some(_) => {}
                }
                backtrack = Some((p, t));
                continue;
            }
            Some(b'[') if HAS_SET => {
                let set = pattern[p + 1..].iter().map(|&c| u32::from(c));
                pattern_after_set(set, u32::from(byte))
                    .map_or(0, |after_set| pattern.len() - p - after_set.len())
            }
            Some(&c) if HAS_ESCAPE && c == escape => match pattern.get(p + 1) {
                Some(&literal) => 2 * usize::from(same(literal)),
                None => return false,
            },
            // The equal-bytes test comes first: most pattern bytes match the
            // text exactly, and folding both sides costs four times as much.
            Some(&c) => usize::from(c == byte || c == ONE || same(c)),
            None => 0,
        };
        if matched_len > 0 {
            p += matched_len;
            t += 1;
        } else if let Some((after_any, start)) = backtrack {
            (p, t) = (after_any, start + 1);
            backtrack = Some((p, t));
        } else {
            return false;
        }
    }
    pattern[p..].iter().all(|&c| c == ANY)
}

const GLOB_INFO: PatternInfo = PatternInfo {
    match_all: '*' as u32,
    match_one: '?' as u32,
    match_set: Some('[' as u32),
    no_case: false,
};

/// LIKE and GLOB pattern matching based on SQLite's patternCompare algorithm (src/func.c).
/// Uses recursive descent with early termination via `NoWildcardMatch` to avoid
/// exponential backtracking on patterns like `%a%a%a%...%b`.
/// Ref: https://github.com/sqlite/sqlite/blob/master/src/func.c#L728
fn pattern_compare<P, T>(
    pattern: P,
    text: T,
    info: &PatternInfo,
    escape: Option<u32>,
) -> CompareResult
where
    P: Iterator<Item = u32> + Clone,
    T: Iterator<Item = u32> + Clone,
{
    let mut p_indices = pattern;
    let mut t_indices = text;

    let mut p_curr = p_indices.next();
    let mut t_curr = t_indices.next();

    // Checkpoints for backtracking
    let mut wildcard_p_iter: Option<P> = None;
    let mut wildcard_t_iter: Option<T> = None;

    loop {
        match (p_curr, t_curr) {
            (Some(p_char), Some(t_char)) => {
                if p_char == info.match_all && Some(p_char) != escape {
                    // Consume consecutive match_alls
                    let mut next_p = p_indices.clone();
                    while let Some(c) = next_p.clone().next() {
                        if c == info.match_all && Some(c) != escape {
                            next_p.next();
                        } else {
                            break;
                        }
                    }

                    let mut lookahead_p = next_p.clone();
                    if let Some(next_char) = lookahead_p.next() {
                        let is_wildcard = (next_char == info.match_all
                            && Some(next_char) != escape)
                            || (next_char == info.match_one && Some(next_char) != escape)
                            || (info.match_set == Some(next_char));

                        let is_escaped_next = Some(next_char) == escape;

                        if !is_wildcard && !is_escaped_next {
                            let mut found = false;

                            // Check current text char
                            if compare_chars(next_char, t_char, info.no_case) {
                                found = true;
                            } else {
                                // Scan remaining text
                                let lookahead_t = t_indices.clone();
                                for t_c in lookahead_t {
                                    if compare_chars(next_char, t_c, info.no_case) {
                                        found = true;
                                        break;
                                    }
                                }
                            }

                            if !found {
                                return CompareResult::NoWildcardMatch;
                            }
                        }
                    }

                    p_indices = next_p;
                    wildcard_p_iter = Some(p_indices.clone());
                    p_curr = p_indices.next();

                    if p_curr.is_none() {
                        return CompareResult::Match;
                    }

                    wildcard_t_iter = Some(t_indices.clone());
                    continue;
                }

                if p_char == info.match_one && Some(p_char) != escape {
                    p_curr = p_indices.next();
                    t_curr = t_indices.next();
                    continue;
                }

                // Handle Set (GLOB only)
                if info.match_set == Some(p_char) {
                    // Without this, the code of the set slows down patterns that have no set.
                    mark_unlikely();
                    if let Some(after_set) = pattern_after_set(p_indices.clone(), t_char) {
                        p_indices = after_set;
                        p_curr = p_indices.next();
                        t_curr = t_indices.next();
                        continue;
                    }
                } else {
                    let (expected_char, next_p_iter) = if Some(p_char) == escape {
                        if let Some(literal) = p_indices.next() {
                            (literal, p_indices.clone())
                        } else {
                            return CompareResult::NoMatch;
                        }
                    } else {
                        (p_char, p_indices.clone())
                    };

                    if compare_chars(expected_char, t_char, info.no_case) {
                        p_indices = next_p_iter;
                        p_curr = p_indices.next();
                        t_curr = t_indices.next();
                        continue;
                    }
                }
            }
            (None, None) => return CompareResult::Match,
            (Some(p_char), None) if p_char == info.match_all && Some(p_char) != escape => {
                let mut temp = p_indices.clone();
                loop {
                    match temp.next() {
                        Some(c) if c == info.match_all && Some(c) != escape => continue,
                        None => return CompareResult::Match,
                        _ => break,
                    }
                }
            }
            _ => {}
        }

        // Backtracking
        if let (Some(wp), Some(wt)) = (wildcard_p_iter.clone(), wildcard_t_iter.clone()) {
            p_indices = wp;
            p_curr = p_indices.next();
            t_indices = wt.clone();
            t_curr = t_indices.next();

            if t_curr.is_some() {
                wildcard_t_iter = Some(t_indices.clone());
                continue;
            }
        }

        return CompareResult::NoMatch;
    }
}

/// The pattern after a GLOB set if the set matches `c`, else `None`. `set` is the
/// pattern after the `[`. As in patternCompare of SQLite, a `]` that is the first
/// member does not end the set, a range such as `z-a` matches only its first
/// character, and a set without an end matches nothing.
fn pattern_after_set<P: Iterator<Item = u32> + Clone>(mut set: P, c: u32) -> Option<P> {
    const END: u32 = ']' as u32;
    let mut member = set.next()?;
    let invert = member == u32::from('^');
    if invert {
        member = set.next()?;
    }
    let mut is_member = false;
    if member == END {
        is_member = c == END;
        member = set.next()?;
    }
    while member != END {
        is_member |= c == member;
        let mut range = set.clone();
        if range.next() == Some(u32::from('-')) {
            if let Some(last) = range.next().filter(|&last| last != END) {
                is_member |= (member..=last).contains(&c);
                set = range;
            }
        }
        member = set.next()?;
    }
    (is_member != invert).then_some(set)
}

/// Whether the pattern character `p` matches the text character `t`. Like
/// SQLite, LIKE folds the case of ASCII letters only.
fn compare_chars(p: u32, t: u32, no_case: bool) -> bool {
    p == t || (no_case && p < 0x80 && t < 0x80 && (p as u8).eq_ignore_ascii_case(&(t as u8)))
}

/// The characters of LIKE and GLOB operand bytes, read as SQLite's
/// sqlite3Utf8Read reads them:
/// - a byte below 0xC0 is one character with that code point, so a lone
///   continuation byte 0x80..0xBF is U+0080..U+00BF;
/// - a byte at or above 0xC0 starts a character that takes every
///   continuation byte after it, and the character is U+FFFD when the value
///   is below 0x80, a surrogate, or U+FFFE/U+FFFF.
///
/// A value above U+10FFFF stays as it is, so it is not equal to U+FFFD or to
/// another such value. That is why a character is a `u32` and not a `char`.
#[derive(Clone)]
pub(crate) struct SqliteUtf8Chars<'a> {
    bytes: std::slice::Iter<'a, u8>,
}

impl<'a> SqliteUtf8Chars<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self {
            bytes: bytes.iter(),
        }
    }
}

impl Iterator for SqliteUtf8Chars<'_> {
    type Item = u32;

    fn next(&mut self) -> Option<u32> {
        /// The value bits of a lead byte at or above 0xC0 (SQLite's
        /// sqlite3Utf8Trans1).
        const LEAD_BITS: [u8; 64] = [
            0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d,
            0x0e, 0x0f, 0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b,
            0x1c, 0x1d, 0x1e, 0x1f, 0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09,
            0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
            0x00, 0x01, 0x02, 0x03, 0x00, 0x01, 0x00, 0x00,
        ];
        let lead = *self.bytes.next()?;
        if lead < 0xC0 {
            return Some(u32::from(lead));
        }
        let mut c = u32::from(LEAD_BITS[usize::from(lead - 0xC0)]);
        while let Some(&byte) = self.bytes.as_slice().first() {
            if byte & 0xC0 != 0x80 {
                break;
            }
            // SQLite's u32 drops the high bits of a long run of continuation
            // bytes too.
            c = (c << 6).wrapping_add(u32::from(byte & 0x3F));
            self.bytes.next();
        }
        if c < 0x80 || c & 0xFFFF_F800 == 0xD800 || c & 0xFFFF_FFFE == 0xFFFE {
            c = 0xFFFD;
        }
        Some(c)
    }
}

#[cfg(test)]
mod tests {
    use crate::numeric::Numeric;
    use crate::types::Value;
    use crate::vdbe::Register;

    use rand::{Rng, RngCore};

    fn blob(bytes: &[u8]) -> Value {
        Value::from_slice(bytes).expect(crate::alloc::ALLOC_ERR_MSG)
    }

    fn binary(lhs: &Value, rhs: &Value) -> crate::Result<std::cmp::Ordering> {
        Ok(crate::translate::collate::CollationSeq::BINARY.compare(lhs.as_ref(), rhs.as_ref()))
    }

    fn allocated(result: std::result::Result<Value, impl std::fmt::Debug>) -> Value {
        result.expect(crate::alloc::ALLOC_ERR_MSG)
    }

    #[test]
    fn exec_concat_builds_blob_fallibly() {
        let lhs = blob(&[1, 2]);
        let rhs = blob(&[3, 4]);

        assert_eq!(lhs.exec_concat(&rhs).unwrap(), blob(&[1, 2, 3, 4]));
    }

    #[test]
    fn trim_spaces_gives_the_result_of_trim_matches() {
        for text in [
            "",
            " ",
            "   ",
            "a",
            " a ",
            "  hello world  ",
            "\u{e9} ",
            " \u{e9}",
            "\t a \t",
            "a  b",
        ] {
            assert_eq!(super::trim_spaces(text, true, true), text.trim_matches(' '));
            assert_eq!(
                super::trim_spaces(text, true, false),
                text.trim_start_matches(' ')
            );
            assert_eq!(
                super::trim_spaces(text, false, true),
                text.trim_end_matches(' ')
            );
        }
    }

    #[test]
    fn find_text_finds_what_str_find_finds() {
        fn texts(max_chars: usize) -> Vec<String> {
            let mut all = vec![String::new()];
            let mut last = vec![String::new()];
            for _ in 0..max_chars {
                let mut next = Vec::new();
                for text in &last {
                    for c in ['a', 'b', '\u{e9}'] {
                        let mut longer = text.clone();
                        longer.push(c);
                        next.push(longer);
                    }
                }
                all.extend(next.iter().cloned());
                last = next;
            }
            all
        }
        let needles = texts(3);
        // The long texts take the general search.
        let long = ["ab".repeat(40), format!("{}\u{e9}a", "a".repeat(70))];
        for haystack in texts(6).into_iter().chain(long) {
            for needle in &needles {
                assert_eq!(
                    super::find_text(&haystack, needle),
                    haystack.find(needle.as_str()),
                    "{haystack:?} {needle:?}"
                );
            }
        }
    }

    #[test]
    fn concat_joins_the_text_of_both_operands() {
        let values = [
            Value::build_text("id="),
            Value::from_i64(-42),
            Value::from_i64(i64::MIN),
            Value::from_f64(2.5),
            blob(b"ab"),
            Value::Null,
        ];
        for lhs in &values {
            for rhs in &values {
                let expected = match (lhs, rhs) {
                    (Value::Null, _) | (_, Value::Null) => Value::Null,
                    (Value::Blob(l), Value::Blob(r)) => blob(&[&l[..], &r[..]].concat()),
                    _ => Value::build_text(format!("{lhs}{rhs}")),
                };
                assert_eq!(
                    lhs.exec_concat(rhs).unwrap(),
                    expected,
                    "{lhs:?} || {rhs:?}"
                );
            }
        }
    }

    #[test]
    fn test_exec_add() {
        let inputs = vec![
            (Value::from_i64(3), Value::from_i64(1)),
            (Value::from_f64(3.0), Value::from_f64(1.0)),
            (Value::from_f64(3.0), Value::from_i64(1)),
            (Value::from_i64(3), Value::from_f64(1.0)),
            (Value::Null, Value::Null),
            (Value::Null, Value::from_i64(1)),
            (Value::Null, Value::from_f64(1.0)),
            (Value::Null, Value::Text("2".into())),
            (Value::from_i64(1), Value::Null),
            (Value::from_f64(1.0), Value::Null),
            (Value::Text("1".into()), Value::Null),
            (Value::Text("1".into()), Value::Text("3".into())),
            (Value::Text("1.0".into()), Value::Text("3.0".into())),
            (Value::Text("1.0".into()), Value::from_f64(3.0)),
            (Value::Text("1.0".into()), Value::from_i64(3)),
            (Value::from_f64(1.0), Value::Text("3.0".into())),
            (Value::from_i64(1), Value::Text("3".into())),
        ];

        let outputs = [
            Value::from_i64(4),
            Value::from_f64(4.0),
            Value::from_f64(4.0),
            Value::from_f64(4.0),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::from_i64(4),
            Value::from_f64(4.0),
            Value::from_f64(4.0),
            Value::from_f64(4.0),
            Value::from_f64(4.0),
            Value::from_f64(4.0),
        ];

        assert_eq!(
            inputs.len(),
            outputs.len(),
            "Inputs and Outputs should have same size"
        );
        for (i, (lhs, rhs)) in inputs.iter().enumerate() {
            assert_eq!(
                lhs.exec_add(rhs),
                outputs[i],
                "Wrong ADD for lhs: {lhs}, rhs: {rhs}"
            );
        }
    }

    #[test]
    fn test_exec_subtract() {
        let inputs = vec![
            (Value::from_i64(3), Value::from_i64(1)),
            (Value::from_f64(3.0), Value::from_f64(1.0)),
            (Value::from_f64(3.0), Value::from_i64(1)),
            (Value::from_i64(3), Value::from_f64(1.0)),
            (Value::Null, Value::Null),
            (Value::Null, Value::from_i64(1)),
            (Value::Null, Value::from_f64(1.0)),
            (Value::Null, Value::Text("1".into())),
            (Value::from_i64(1), Value::Null),
            (Value::from_f64(1.0), Value::Null),
            (Value::Text("4".into()), Value::Null),
            (Value::Text("1".into()), Value::Text("3".into())),
            (Value::Text("1.0".into()), Value::Text("3.0".into())),
            (Value::Text("1.0".into()), Value::from_f64(3.0)),
            (Value::Text("1.0".into()), Value::from_i64(3)),
            (Value::from_f64(1.0), Value::Text("3.0".into())),
            (Value::from_i64(1), Value::Text("3".into())),
        ];

        let outputs = [
            Value::from_i64(2),
            Value::from_f64(2.0),
            Value::from_f64(2.0),
            Value::from_f64(2.0),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::from_i64(-2),
            Value::from_f64(-2.0),
            Value::from_f64(-2.0),
            Value::from_f64(-2.0),
            Value::from_f64(-2.0),
            Value::from_f64(-2.0),
        ];

        assert_eq!(
            inputs.len(),
            outputs.len(),
            "Inputs and Outputs should have same size"
        );
        for (i, (lhs, rhs)) in inputs.iter().enumerate() {
            assert_eq!(
                lhs.exec_subtract(rhs),
                outputs[i],
                "Wrong subtract for lhs: {lhs}, rhs: {rhs}"
            );
        }
    }

    #[test]
    fn test_exec_get_byte() {
        // PostgreSQL: get_byte('\x1234567890'::bytea, 4) = 144.
        let input = blob(&[0x12, 0x34, 0x56, 0x78, 0x90]);
        assert_eq!(
            input.exec_get_byte(&Value::from_i64(4)).unwrap(),
            Value::from_i64(144)
        );
        assert_eq!(
            input.exec_get_byte(&Value::from_i64(0)).unwrap(),
            Value::from_i64(0x12)
        );
        // Text is read as its UTF-8 bytes ('A' == 65).
        assert_eq!(
            Value::build_text("ABC")
                .exec_get_byte(&Value::from_i64(0))
                .unwrap(),
            Value::from_i64(65)
        );
        // A text offset that casts to an integer is accepted.
        assert_eq!(
            input.exec_get_byte(&Value::build_text("4")).unwrap(),
            Value::from_i64(144)
        );
        // NULL input or offset yields NULL.
        assert_eq!(
            Value::Null.exec_get_byte(&Value::from_i64(0)).unwrap(),
            Value::Null
        );
        assert_eq!(input.exec_get_byte(&Value::Null).unwrap(), Value::Null);
        // Out-of-range and negative offsets raise an error, as does an empty blob.
        assert!(input.exec_get_byte(&Value::from_i64(5)).is_err());
        assert!(input.exec_get_byte(&Value::from_i64(-1)).is_err());
        assert!(blob(&[]).exec_get_byte(&Value::from_i64(0)).is_err());
    }

    #[test]
    fn test_exec_set_byte() {
        let input = blob(&[0x12, 0x34, 0x56, 0x78, 0x90]);
        // PostgreSQL: set_byte('\x1234567890'::bytea, 4, 64) = '\x1234567840'.
        assert_eq!(
            input
                .exec_set_byte(&Value::from_i64(4), &Value::from_i64(64))
                .unwrap(),
            blob(&[0x12, 0x34, 0x56, 0x78, 0x40])
        );
        // Values wrap to their low 8 bits: 6555 & 0xff == 0x9b.
        assert_eq!(
            input
                .exec_set_byte(&Value::from_i64(4), &Value::from_i64(6555))
                .unwrap(),
            blob(&[0x12, 0x34, 0x56, 0x78, 0x9b])
        );
        // Negative values wrap too: -1 -> 0xff.
        assert_eq!(
            input
                .exec_set_byte(&Value::from_i64(4), &Value::from_i64(-1))
                .unwrap(),
            blob(&[0x12, 0x34, 0x56, 0x78, 0xff])
        );
        // NULL in any argument yields NULL.
        assert_eq!(
            Value::Null
                .exec_set_byte(&Value::from_i64(0), &Value::from_i64(1))
                .unwrap(),
            Value::Null
        );
        assert_eq!(
            input
                .exec_set_byte(&Value::Null, &Value::from_i64(1))
                .unwrap(),
            Value::Null
        );
        assert_eq!(
            input
                .exec_set_byte(&Value::from_i64(0), &Value::Null)
                .unwrap(),
            Value::Null
        );
        // Out-of-range and negative offsets raise an error.
        assert!(input
            .exec_set_byte(&Value::from_i64(5), &Value::from_i64(0))
            .is_err());
        assert!(input
            .exec_set_byte(&Value::from_i64(-1), &Value::from_i64(0))
            .is_err());
    }

    #[test]
    fn test_exec_multiply() {
        let inputs = vec![
            (Value::from_i64(3), Value::from_i64(2)),
            (Value::from_f64(3.0), Value::from_f64(2.0)),
            (Value::from_f64(3.0), Value::from_i64(2)),
            (Value::from_i64(3), Value::from_f64(2.0)),
            (Value::Null, Value::Null),
            (Value::Null, Value::from_i64(1)),
            (Value::Null, Value::from_f64(1.0)),
            (Value::Null, Value::Text("1".into())),
            (Value::from_i64(1), Value::Null),
            (Value::from_f64(1.0), Value::Null),
            (Value::Text("4".into()), Value::Null),
            (Value::Text("2".into()), Value::Text("3".into())),
            (Value::Text("2.0".into()), Value::Text("3.0".into())),
            (Value::Text("2.0".into()), Value::from_f64(3.0)),
            (Value::Text("2.0".into()), Value::from_i64(3)),
            (Value::from_f64(2.0), Value::Text("3.0".into())),
            (Value::from_i64(2), Value::Text("3.0".into())),
        ];

        let outputs = [
            Value::from_i64(6),
            Value::from_f64(6.0),
            Value::from_f64(6.0),
            Value::from_f64(6.0),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::from_i64(6),
            Value::from_f64(6.0),
            Value::from_f64(6.0),
            Value::from_f64(6.0),
            Value::from_f64(6.0),
            Value::from_f64(6.0),
        ];

        assert_eq!(
            inputs.len(),
            outputs.len(),
            "Inputs and Outputs should have same size"
        );
        for (i, (lhs, rhs)) in inputs.iter().enumerate() {
            assert_eq!(
                lhs.exec_multiply(rhs),
                outputs[i],
                "Wrong multiply for lhs: {lhs}, rhs: {rhs}"
            );
        }
    }

    #[test]
    fn test_exec_divide() {
        let inputs = vec![
            (Value::from_i64(1), Value::from_i64(0)),
            (Value::from_f64(1.0), Value::from_f64(0.0)),
            (Value::from_i64(i64::MIN), Value::from_i64(-1)),
            (Value::from_f64(6.0), Value::from_f64(2.0)),
            (Value::from_f64(6.0), Value::from_i64(2)),
            (Value::from_i64(6), Value::from_i64(2)),
            (Value::Null, Value::from_i64(2)),
            (Value::from_i64(2), Value::Null),
            (Value::Null, Value::Null),
            (Value::Text("6".into()), Value::Text("2".into())),
            (Value::Text("6".into()), Value::from_i64(2)),
        ];

        let outputs = [
            Value::Null,
            Value::Null,
            Value::from_f64(9.223372036854776e18),
            Value::from_f64(3.0),
            Value::from_f64(3.0),
            Value::from_f64(3.0),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::from_f64(3.0),
            Value::from_f64(3.0),
        ];

        assert_eq!(
            inputs.len(),
            outputs.len(),
            "Inputs and Outputs should have same size"
        );
        for (i, (lhs, rhs)) in inputs.iter().enumerate() {
            assert_eq!(
                lhs.exec_divide(rhs),
                outputs[i],
                "Wrong divide for lhs: {lhs}, rhs: {rhs}"
            );
        }
    }

    #[test]
    fn test_exec_remainder() {
        let inputs = vec![
            (Value::Null, Value::Null),
            (Value::Null, Value::from_f64(1.0)),
            (Value::Null, Value::from_i64(1)),
            (Value::Null, Value::Text("1".into())),
            (Value::from_f64(1.0), Value::Null),
            (Value::from_i64(1), Value::Null),
            (Value::from_i64(12), Value::from_i64(0)),
            (Value::from_f64(12.0), Value::from_f64(0.0)),
            (Value::from_f64(12.0), Value::from_i64(0)),
            (Value::from_i64(12), Value::from_f64(0.0)),
            (Value::from_i64(i64::MIN), Value::from_i64(-1)),
            (Value::from_i64(12), Value::from_i64(3)),
            (Value::from_f64(12.0), Value::from_f64(3.0)),
            (Value::from_f64(12.0), Value::from_i64(3)),
            (Value::from_i64(12), Value::from_f64(3.0)),
            (Value::from_i64(12), Value::from_i64(-3)),
            (Value::from_f64(12.0), Value::from_f64(-3.0)),
            (Value::from_f64(12.0), Value::from_i64(-3)),
            (Value::from_i64(12), Value::from_f64(-3.0)),
            (Value::Text("12.0".into()), Value::Text("3.0".into())),
            (Value::Text("12.0".into()), Value::from_f64(3.0)),
            (Value::from_f64(12.0), Value::Text("3.0".into())),
        ];
        let outputs = vec![
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::from_f64(0.0),
            Value::from_i64(0),
            Value::from_f64(0.0),
            Value::from_f64(0.0),
            Value::from_f64(0.0),
            Value::from_i64(0),
            Value::from_f64(0.0),
            Value::from_f64(0.0),
            Value::from_f64(0.0),
            Value::from_f64(0.0),
            Value::from_f64(0.0),
            Value::from_f64(0.0),
        ];

        assert_eq!(
            inputs.len(),
            outputs.len(),
            "Inputs and Outputs should have same size"
        );

        for (i, (lhs, rhs)) in inputs.iter().enumerate() {
            assert_eq!(
                lhs.exec_remainder(rhs),
                outputs[i],
                "Wrong remainder for lhs: {lhs}, rhs: {rhs}"
            );
        }
    }

    #[test]
    fn test_exec_and() {
        let inputs = vec![
            (Value::from_i64(0), Value::Null),
            (Value::Null, Value::from_i64(1)),
            (Value::Null, Value::Null),
            (Value::from_f64(0.0), Value::Null),
            (Value::from_i64(1), Value::from_f64(2.2)),
            (Value::from_i64(0), Value::Text("string".into())),
            (Value::from_i64(0), Value::Text("1".into())),
            (Value::from_i64(1), Value::Text("1".into())),
        ];
        let outputs = [
            Value::from_i64(0),
            Value::Null,
            Value::Null,
            Value::from_i64(0),
            Value::from_i64(1),
            Value::from_i64(0),
            Value::from_i64(0),
            Value::from_i64(1),
        ];

        assert_eq!(
            inputs.len(),
            outputs.len(),
            "Inputs and Outputs should have same size"
        );
        for (i, (lhs, rhs)) in inputs.iter().enumerate() {
            assert_eq!(
                lhs.exec_and(rhs),
                outputs[i],
                "Wrong AND for lhs: {lhs}, rhs: {rhs}"
            );
        }
    }

    #[test]
    fn test_exec_or() {
        let inputs = vec![
            (Value::from_i64(0), Value::Null),
            (Value::Null, Value::from_i64(1)),
            (Value::Null, Value::Null),
            (Value::from_f64(0.0), Value::Null),
            (Value::from_i64(1), Value::from_f64(2.2)),
            (Value::from_f64(0.0), Value::from_i64(0)),
            (Value::from_i64(0), Value::Text("string".into())),
            (Value::from_i64(0), Value::Text("1".into())),
            (Value::from_i64(0), Value::Text("".into())),
        ];
        let outputs = [
            Value::Null,
            Value::from_i64(1),
            Value::Null,
            Value::Null,
            Value::from_i64(1),
            Value::from_i64(0),
            Value::from_i64(0),
            Value::from_i64(1),
            Value::from_i64(0),
        ];

        assert_eq!(
            inputs.len(),
            outputs.len(),
            "Inputs and Outputs should have same size"
        );
        for (i, (lhs, rhs)) in inputs.iter().enumerate() {
            assert_eq!(
                lhs.exec_or(rhs),
                outputs[i],
                "Wrong OR for lhs: {lhs}, rhs: {rhs}"
            );
        }
    }

    #[test]
    fn test_length() {
        let input_str = Value::build_text("bob");
        let expected_len = Value::from_i64(3);
        assert_eq!(input_str.exec_length(), expected_len);

        let input_integer = Value::from_i64(123);
        let expected_len = Value::from_i64(3);
        assert_eq!(input_integer.exec_length(), expected_len);

        let input_float = Value::from_f64(123.456);
        let expected_len = Value::from_i64(7);
        assert_eq!(input_float.exec_length(), expected_len);

        let expected_blob = blob(b"example");
        let expected_len = Value::from_i64(7);
        assert_eq!(expected_blob.exec_length(), expected_len);
    }

    #[test]
    fn replace_all_gives_the_result_of_str_replace() {
        for (source, pattern, replacement) in [
            ("banana banana banana", "banana", "apple"),
            ("banana", "an", "ANANA"),
            ("aaaa", "aa", "b"),
            ("aaa", "aa", ""),
            ("abc", "x", "y"),
            ("", "a", "b"),
            ("é'üé", "é", "e"),
        ] {
            assert_eq!(
                super::replace_all(source, pattern, replacement, source.len()).unwrap(),
                source.replace(pattern, replacement),
                "{source:?} {pattern:?} {replacement:?}"
            );
        }
        // Sources of more than 64 bytes take the general search.
        let long = "ab".repeat(40) + "\u{e9}a";
        let sources = [long.as_str(), &long[..64], &long[..63], "abababa\u{e9}"];
        for source in sources {
            for pattern in ["a", "ab", "ba", "aba", "\u{e9}", "b\u{e9}a", "x"] {
                assert_eq!(
                    super::replace_all(source, pattern, "-", source.len()).unwrap(),
                    source.replace(pattern, "-"),
                    "{source:?} {pattern:?}"
                );
            }
        }
    }

    #[test]
    fn quote_doubles_each_quote_before_the_first_nul() {
        for (text, expected) in [
            ("", "''"),
            ("'", "''''"),
            ("''", "''''''"),
            ("'a'", "'''a'''"),
            ("é'ü", "'é''ü'"),
            ("a'\0'b", "'a'''"),
            ("\0'", "''"),
        ] {
            assert_eq!(
                Value::build_text(text).exec_quote(),
                Value::build_text(expected),
                "{text:?}"
            );
        }
    }

    #[test]
    fn test_quote() {
        let input = Value::Null;
        let expected = Value::build_text("NULL");
        assert_eq!(input.exec_quote(), expected);

        let input = Value::build_text("abc\0edf");
        let expected = Value::build_text("'abc'");
        assert_eq!(input.exec_quote(), expected);

        let input = Value::from_i64(123);
        let expected = Value::build_text("123");
        assert_eq!(input.exec_quote(), expected);

        let input = Value::from_f64(12.34);
        let expected = Value::build_text("12.34");
        assert_eq!(input.exec_quote(), expected);

        let input = Value::from_f64(f64::INFINITY);
        let expected = Value::build_text("9.0e+999");
        assert_eq!(input.exec_quote(), expected);

        let input = Value::from_f64(f64::NEG_INFINITY);
        let expected = Value::build_text("-9.0e+999");
        assert_eq!(input.exec_quote(), expected);

        let input = Value::build_text("hello''world");
        let expected = Value::build_text("'hello''''world'");
        assert_eq!(input.exec_quote(), expected);

        let input = Value::from_f64(std::f64::consts::PI);
        let expected = Value::build_text("3.141592653589793116e+00");
        assert_eq!(input.exec_quote(), expected);

        let input = Value::from_f64(
            crate::numeric::str_to_f64("2.042747795102219097e+05")
                .map(f64::from)
                .unwrap(),
        );
        let expected = Value::build_text("2.042747795102219097e+05");
        assert_eq!(input.exec_quote(), expected);

        let input = blob(&[0xDE, 0xAD, 0xBE, 0xEF]);
        let expected = Value::build_text("X'DEADBEEF'");
        assert_eq!(input.exec_quote(), expected);
    }

    #[test]
    fn test_typeof() {
        let input = Value::Null;
        let expected: Value = Value::build_text("null");
        assert_eq!(input.exec_typeof(), expected);

        let input = Value::from_i64(123);
        let expected: Value = Value::build_text("integer");
        assert_eq!(input.exec_typeof(), expected);

        let input = Value::from_f64(123.456);
        let expected: Value = Value::build_text("real");
        assert_eq!(input.exec_typeof(), expected);

        let input = Value::build_text("hello");
        let expected: Value = Value::build_text("text");
        assert_eq!(input.exec_typeof(), expected);

        let input = blob(b"limbo");
        let expected: Value = Value::build_text("blob");
        assert_eq!(input.exec_typeof(), expected);
    }

    #[test]
    fn test_unicode() {
        assert_eq!(Value::build_text("a").exec_unicode(), Value::from_i64(97));
        assert_eq!(
            Value::build_text("😊").exec_unicode(),
            Value::from_i64(128522)
        );
        assert_eq!(Value::build_text("").exec_unicode(), Value::Null);
        assert_eq!(Value::build_text("\0").exec_unicode(), Value::Null);
        assert_eq!(Value::from_i64(23).exec_unicode(), Value::from_i64(50));
        assert_eq!(Value::from_i64(0).exec_unicode(), Value::from_i64(48));
        assert_eq!(Value::from_f64(0.0).exec_unicode(), Value::from_i64(48));
        assert_eq!(Value::from_f64(23.45).exec_unicode(), Value::from_i64(50));
        assert_eq!(Value::Null.exec_unicode(), Value::Null);
        assert_eq!(blob(b"example").exec_unicode(), Value::from_i64(101));
    }

    #[test]
    fn test_unistr() {
        // Each escape form individually
        assert_eq!(
            Value::build_text(r"\u0041").exec_unistr().unwrap(),
            Value::build_text("A")
        );
        assert_eq!(
            Value::build_text(r"\0041").exec_unistr().unwrap(),
            Value::build_text("A")
        );
        assert_eq!(
            Value::build_text(r"\+01F600").exec_unistr().unwrap(),
            Value::build_text("😀")
        );
        assert_eq!(
            Value::build_text(r"\U0001F600").exec_unistr().unwrap(),
            Value::build_text("😀")
        );
        // Escaped backslash
        assert_eq!(
            Value::build_text(r"a\\b").exec_unistr().unwrap(),
            Value::build_text(r"a\b")
        );
        // Hex is case-insensitive
        assert_eq!(
            Value::build_text(r"\u00E4").exec_unistr().unwrap(),
            Value::build_text("ä")
        );
        assert_eq!(
            Value::build_text(r"\u00e4").exec_unistr().unwrap(),
            Value::build_text("ä")
        );
        // Multiple escapes in one string
        assert_eq!(
            Value::build_text(r"\u0048\u0065\u006C\u006C\u006F")
                .exec_unistr()
                .unwrap(),
            Value::build_text("Hello")
        );
        // Mixed literal and escape forms
        assert_eq!(
            Value::build_text(r"hi \u0041 \U0001F600")
                .exec_unistr()
                .unwrap(),
            Value::build_text("hi A 😀")
        );
        // No escapes
        assert_eq!(
            Value::build_text("hello").exec_unistr().unwrap(),
            Value::build_text("hello")
        );
        // Empty string
        assert_eq!(
            Value::build_text("").exec_unistr().unwrap(),
            Value::build_text("")
        );
        // NULL input
        assert_eq!(Value::Null.exec_unistr().unwrap(), Value::Null);
        // NUL codepoint accepted (matches SQLite, which carries NUL via explicit length)
        assert_eq!(
            Value::build_text(r"\u0000").exec_unistr().unwrap(),
            Value::build_text("\0")
        );
        // Surrogate rejected (Value::Text requires valid UTF-8)
        assert!(Value::build_text(r"\uD83D").exec_unistr().is_err());
        // Above U+10FFFF rejected
        assert!(Value::build_text(r"\U00110000").exec_unistr().is_err());
        // Malformed escapes
        assert!(Value::build_text(r"\q").exec_unistr().is_err());
        assert!(Value::build_text(r"\u00").exec_unistr().is_err());
        assert!(Value::build_text("abc\\").exec_unistr().is_err());
        // Non-hex in fixed-width span
        assert!(Value::build_text(r"\u00GG").exec_unistr().is_err());
        assert!(Value::build_text(r"\+01FG00").exec_unistr().is_err());
        assert!(Value::build_text(r"\U0001F6GG").exec_unistr().is_err());
    }

    #[test]
    fn test_unistr_quote() {
        assert_eq!(Value::Null.exec_unistr_quote(), Value::build_text("NULL"));
        assert_eq!(
            Value::from_i64(42).exec_unistr_quote(),
            Value::build_text("42")
        );
        assert_eq!(
            Value::from_f64(1.5).exec_unistr_quote(),
            Value::build_text("1.5")
        );
        assert_eq!(
            blob(&[0xDE, 0xAD]).exec_unistr_quote(),
            Value::build_text("X'DEAD'")
        );
        assert_eq!(
            Value::build_text("hello").exec_unistr_quote(),
            Value::build_text("'hello'")
        );
        // Backslash is NOT doubled when no control chars are present
        assert_eq!(
            Value::build_text("a\\b").exec_unistr_quote(),
            Value::build_text("'a\\b'")
        );
        assert_eq!(
            Value::build_text("it's").exec_unistr_quote(),
            Value::build_text("'it''s'")
        );
        assert_eq!(
            Value::build_text("a\tb").exec_unistr_quote(),
            Value::build_text("unistr('a\\u0009b')")
        );
        assert_eq!(
            Value::build_text("a\t\\b").exec_unistr_quote(),
            Value::build_text("unistr('a\\u0009\\\\b')")
        );
        assert_eq!(
            Value::build_text("a\tb'c").exec_unistr_quote(),
            Value::build_text("unistr('a\\u0009b''c')")
        );
        assert_eq!(
            Value::build_text("\x01abc'\\\t\n\r\x1fXYZ\0\x01tail").exec_unistr_quote(),
            Value::build_text(r"unistr('\u0001abc''\\\u0009\u000a\u000d\u001fXYZ')")
        );
        assert_eq!(
            Value::build_text("a\x01b\0c").exec_unistr_quote(),
            Value::build_text("unistr('a\\u0001b')")
        );
        assert_eq!(
            Value::build_text("\x01").exec_unistr_quote(),
            Value::build_text("unistr('\\u0001')")
        );
        assert_eq!(
            Value::build_text("\x01\x1f").exec_unistr_quote(),
            Value::build_text("unistr('\\u0001\\u001f')")
        );
        assert_eq!(
            Value::build_text("\x10").exec_unistr_quote(),
            Value::build_text("unistr('\\u0010')")
        );
        assert_eq!(
            Value::build_text("\x1f").exec_unistr_quote(),
            Value::build_text("unistr('\\u001f')")
        );
        // 0x20 is the first char outside the control range
        assert_eq!(
            Value::build_text(" ").exec_unistr_quote(),
            Value::build_text("' '")
        );
        assert_eq!(
            Value::build_text("\0abc").exec_unistr_quote(),
            Value::build_text("''")
        );
        assert_eq!(
            Value::build_text("").exec_unistr_quote(),
            Value::build_text("''")
        );
        assert_eq!(
            Value::build_text("a\nb").exec_unistr_quote(),
            Value::build_text("unistr('a\\u000ab')")
        );
        assert_eq!(
            Value::build_text("a\rb").exec_unistr_quote(),
            Value::build_text("unistr('a\\u000db')")
        );
        assert_eq!(
            Value::build_text("a\0\t").exec_unistr_quote(),
            Value::build_text("'a'")
        );
    }

    #[test]
    fn test_min_max() {
        let input_int_vec = [
            Register::Value(Value::from_i64(-1)),
            Register::Value(Value::from_i64(10)),
        ];
        assert_eq!(
            Value::exec_min(input_int_vec.iter().map(|v| v.get_value()), binary).unwrap(),
            Value::from_i64(-1)
        );
        assert_eq!(
            Value::exec_max(input_int_vec.iter().map(|v| v.get_value()), binary).unwrap(),
            Value::from_i64(10)
        );

        let str1 = Register::Value(Value::build_text("A"));
        let str2 = Register::Value(Value::build_text("z"));
        let input_str_vec = [&str2, &str1];
        assert_eq!(
            Value::exec_min(input_str_vec.iter().map(|v| v.get_value()), binary).unwrap(),
            Value::build_text("A")
        );
        assert_eq!(
            Value::exec_max(input_str_vec.iter().map(|v| v.get_value()), binary).unwrap(),
            Value::build_text("z")
        );

        let input_null_vec = [Register::Value(Value::Null), Register::Value(Value::Null)];
        assert_eq!(
            Value::exec_min(input_null_vec.iter().map(|v| v.get_value()), binary).unwrap(),
            Value::Null
        );
        assert_eq!(
            Value::exec_max(input_null_vec.iter().map(|v| v.get_value()), binary).unwrap(),
            Value::Null
        );

        let input_mixed_vec = [Register::Value(Value::from_i64(10)), str1];
        assert_eq!(
            Value::exec_min(input_mixed_vec.iter().map(|v| v.get_value()), binary).unwrap(),
            Value::from_i64(10)
        );
        assert_eq!(
            Value::exec_max(input_mixed_vec.iter().map(|v| v.get_value()), binary).unwrap(),
            Value::build_text("A")
        );

        // SQLite: multi-arg min/max returns NULL if ANY argument is NULL
        let input_with_null = [
            Register::Value(Value::from_i64(1)),
            Register::Value(Value::Null),
        ];
        assert_eq!(
            Value::exec_min(input_with_null.iter().map(|v| v.get_value()), binary).unwrap(),
            Value::Null
        );
        assert_eq!(
            Value::exec_max(input_with_null.iter().map(|v| v.get_value()), binary).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn test_trim() {
        let input_str = Value::build_text("     Bob and Alice     ");
        let expected_str = Value::build_text("Bob and Alice");
        assert_eq!(input_str.exec_trim(None), expected_str);

        let input_str = Value::build_text("     Bob and Alice     ");
        let pattern_str = Value::build_text("Bob and");
        let expected_str = Value::build_text("Alice");
        assert_eq!(input_str.exec_trim(Some(&pattern_str)), expected_str);

        let input_str = Value::build_text("\ta");
        let expected_str = Value::build_text("\ta");
        assert_eq!(input_str.exec_trim(None), expected_str);

        let input_str = Value::build_text("\na");
        let expected_str = Value::build_text("\na");
        assert_eq!(input_str.exec_trim(None), expected_str);

        // TRIM on Integer should return TEXT (SQLite compatibility)
        let input_int = Value::from_i64(12345);
        let expected_text = Value::build_text("12345");
        assert_eq!(input_int.exec_trim(None), expected_text);

        // TRIM on Float should return TEXT (SQLite compatibility)
        let input_float = Value::from_f64(123.5);
        let expected_text = Value::build_text("123.5");
        assert_eq!(input_float.exec_trim(None), expected_text);
    }

    #[test]
    fn test_ltrim() {
        let input_str = Value::build_text("     Bob and Alice     ");
        let expected_str = Value::build_text("Bob and Alice     ");
        assert_eq!(input_str.exec_ltrim(None), expected_str);

        let input_str = Value::build_text("     Bob and Alice     ");
        let pattern_str = Value::build_text("Bob and");
        let expected_str = Value::build_text("Alice     ");
        assert_eq!(input_str.exec_ltrim(Some(&pattern_str)), expected_str);
    }

    #[test]
    fn test_rtrim() {
        let input_str = Value::build_text("     Bob and Alice     ");
        let expected_str = Value::build_text("     Bob and Alice");
        assert_eq!(input_str.exec_rtrim(None), expected_str);

        let input_str = Value::build_text("     Bob and Alice     ");
        let pattern_str = Value::build_text("Bob and");
        let expected_str = Value::build_text("     Bob and Alice");
        assert_eq!(input_str.exec_rtrim(Some(&pattern_str)), expected_str);

        let input_str = Value::build_text("     Bob and Alice     ");
        let pattern_str = Value::build_text("and Alice");
        let expected_str = Value::build_text("     Bob");
        assert_eq!(input_str.exec_rtrim(Some(&pattern_str)), expected_str);
    }

    #[test]
    fn test_soundex() {
        let input_str = Value::build_text("Pfister");
        let expected_str = Value::build_text("P236");
        assert_eq!(input_str.exec_soundex(), expected_str);

        let input_str = Value::build_text("husobee");
        let expected_str = Value::build_text("H210");
        assert_eq!(input_str.exec_soundex(), expected_str);

        let input_str = Value::build_text("Tymczak");
        let expected_str = Value::build_text("T522");
        assert_eq!(input_str.exec_soundex(), expected_str);

        let input_str = Value::build_text("Ashcraft");
        let expected_str = Value::build_text("A226");
        assert_eq!(input_str.exec_soundex(), expected_str);

        let input_str = Value::build_text("Robert");
        let expected_str = Value::build_text("R163");
        assert_eq!(input_str.exec_soundex(), expected_str);

        let input_str = Value::build_text("Rupert");
        let expected_str = Value::build_text("R163");
        assert_eq!(input_str.exec_soundex(), expected_str);

        let input_str = Value::build_text("Rubin");
        let expected_str = Value::build_text("R150");
        assert_eq!(input_str.exec_soundex(), expected_str);

        let input_str = Value::build_text("Kant");
        let expected_str = Value::build_text("K530");
        assert_eq!(input_str.exec_soundex(), expected_str);

        let input_str = Value::build_text("Knuth");
        let expected_str = Value::build_text("K530");
        assert_eq!(input_str.exec_soundex(), expected_str);

        let input_str = Value::build_text("x");
        let expected_str = Value::build_text("X000");
        assert_eq!(input_str.exec_soundex(), expected_str);

        let input_str = Value::build_text("闪电五连鞭");
        let expected_str = Value::build_text("?000");
        assert_eq!(input_str.exec_soundex(), expected_str);
    }

    #[test]
    fn test_upper_case() {
        let input_str = Value::build_text("Limbo");
        let expected_str = Value::build_text("LIMBO");
        assert_eq!(input_str.exec_upper().unwrap(), expected_str);

        let input_int = Value::from_i64(10);
        assert_eq!(input_int.exec_upper().unwrap(), Value::build_text("10"));
        assert_eq!(Value::Null.exec_upper(), None)
    }

    #[test]
    fn test_lower_case() {
        let input_str = Value::build_text("Limbo");
        let expected_str = Value::build_text("limbo");
        assert_eq!(input_str.exec_lower().unwrap(), expected_str);

        let input_int = Value::from_i64(10);
        assert_eq!(input_int.exec_lower().unwrap(), Value::build_text("10"));
        assert_eq!(Value::Null.exec_lower(), None)
    }

    #[test]
    fn test_hex() {
        let input_str = Value::build_text("limbo");
        let expected_val = Value::build_text("6C696D626F");
        assert_eq!(input_str.exec_hex(), expected_val);

        let input_int = Value::from_i64(100);
        let expected_val = Value::build_text("313030");
        assert_eq!(input_int.exec_hex(), expected_val);

        let input_float = Value::from_f64(12.34);
        let expected_val = Value::build_text("31322E3334");
        assert_eq!(input_float.exec_hex(), expected_val);

        let input_blob = blob(&[0xff]);
        let expected_val = Value::build_text("FF");
        assert_eq!(input_blob.exec_hex(), expected_val);
    }

    #[test]
    fn text_functions_of_a_number_use_the_text_of_to_string() {
        let numbers = [
            Value::from_i64(0),
            Value::from_i64(-42),
            Value::from_i64(i64::MIN),
            Value::from_i64(i64::MAX),
            Value::from_f64(0.0),
            Value::from_f64(-0.0),
            Value::from_f64(123.456),
            Value::from_f64(-1.5e-7),
            Value::from_f64(1e100),
            Value::from_f64(f64::INFINITY),
            Value::from_f64(f64::NEG_INFINITY),
        ];
        for value in numbers {
            let text = value.to_string();
            assert_eq!(value.cast_text_ref().as_deref(), Some(text.as_str()));
            assert_eq!(
                value.exec_length(),
                Value::from_i64(text.chars().count() as i64)
            );
            assert_eq!(
                value.exec_octet_length(),
                Value::from_i64(text.len() as i64)
            );
            assert_eq!(
                value.exec_hex(),
                Value::build_text(super::hex_upper(text.as_bytes()))
            );
            assert_eq!(
                value.exec_upper(),
                Some(Value::build_text(text.to_ascii_uppercase()))
            );
            assert_eq!(
                value.exec_lower(),
                Some(Value::build_text(text.to_ascii_lowercase()))
            );
        }
    }

    #[test]
    fn test_cast_blob_preserves_blob_bytes() {
        let input_blob = blob(&[0xd2, 0x64, 0xc0, 0x07, 0xf6, 0x44, 0xe4, 0x59]);
        let expected = input_blob.clone();

        assert_eq!(allocated(input_blob.exec_cast("BLOB")), expected);
    }

    #[test]
    fn test_unhex() {
        let input = Value::build_text("6f");
        let expected = blob(&[0x6f]);
        assert_eq!(input.exec_unhex(None), expected);

        let input = Value::build_text("6f");
        let expected = blob(&[0x6f]);
        assert_eq!(input.exec_unhex(None), expected);

        let input = Value::build_text("611");
        let expected = Value::Null;
        assert_eq!(input.exec_unhex(None), expected);

        let input = Value::build_text("");
        let expected = blob(&[]);
        assert_eq!(input.exec_unhex(None), expected);

        let input = Value::build_text("61x");
        let expected = Value::Null;
        assert_eq!(input.exec_unhex(None), expected);

        let input = Value::Null;
        let expected = Value::Null;
        assert_eq!(input.exec_unhex(None), expected);

        let input = Value::build_text("aa-bb");
        let expected = blob(&[0xaa, 0xbb]);
        assert_eq!(input.exec_unhex(Some(&Value::build_text("-"))), expected);

        let input = Value::build_text("aa--bb");
        let expected = blob(&[0xaa, 0xbb]);
        assert_eq!(input.exec_unhex(Some(&Value::build_text("-"))), expected);

        let input = Value::build_text("aa-bb-cc");
        let expected = blob(&[0xaa, 0xbb, 0xcc]);
        assert_eq!(input.exec_unhex(Some(&Value::build_text("-"))), expected);

        let input = Value::build_text("aa bb");
        let expected = blob(&[0xaa, 0xbb]);
        assert_eq!(input.exec_unhex(Some(&Value::build_text(" "))), expected);

        let input = Value::build_text("A BCD");
        let expected = Value::Null;
        assert_eq!(input.exec_unhex(Some(&Value::build_text(" "))), expected);

        let input = Value::build_text("yx2xEzyx");
        let expected = Value::Null;
        assert_eq!(input.exec_unhex(Some(&Value::build_text("xyz"))), expected);

        let input = Value::build_text("aa?bb");
        let expected = Value::Null;
        assert_eq!(input.exec_unhex(Some(&Value::build_text("-"))), expected);

        let input = Value::build_text("aabb");
        let expected = Value::Null;
        assert_eq!(input.exec_unhex(Some(&Value::Null)), expected);

        let input = Value::from_i64(1234);
        let expected = blob(&[0x12, 0x34]);
        assert_eq!(input.exec_unhex(Some(&Value::build_text(" "))), expected);
    }

    #[test]
    fn test_abs() {
        let int_positive_reg = Value::from_i64(10);
        let int_negative_reg = Value::from_i64(-10);
        assert_eq!(int_positive_reg.exec_abs().unwrap(), int_positive_reg);
        assert_eq!(int_negative_reg.exec_abs().unwrap(), int_positive_reg);

        let float_positive_reg = Value::from_i64(10);
        let float_negative_reg = Value::from_i64(-10);
        assert_eq!(float_positive_reg.exec_abs().unwrap(), float_positive_reg);
        assert_eq!(float_negative_reg.exec_abs().unwrap(), float_positive_reg);

        assert_eq!(
            Value::build_text("a").exec_abs().unwrap(),
            Value::from_f64(0.0)
        );
        assert_eq!(Value::Null.exec_abs().unwrap(), Value::Null);

        // ABS(i64::MIN) should return RuntimeError
        assert!(Value::from_i64(i64::MIN).exec_abs().is_err());
    }

    #[test]
    fn test_char() {
        assert_eq!(
            Value::exec_char(
                [
                    Register::Value(Value::from_i64(108)),
                    Register::Value(Value::from_i64(105))
                ]
                .iter()
                .map(|reg| reg.get_value())
            ),
            Value::build_text("li")
        );
        assert_eq!(Value::exec_char(std::iter::empty()), Value::build_text(""));
        assert_eq!(
            Value::exec_char(
                [Register::Value(Value::Null)]
                    .iter()
                    .map(|reg| reg.get_value())
            ),
            Value::build_text("\0")
        );
        // Non-numeric text coerces to integer 0, so char('a') is a NUL byte,
        // the same as SQLite (it feeds every argument through integer coercion).
        assert_eq!(
            Value::exec_char(
                [Register::Value(Value::build_text("a"))]
                    .iter()
                    .map(|reg| reg.get_value())
            ),
            Value::build_text("\0")
        );
    }

    #[test]
    fn test_like_with_escape_or_regexmeta_chars() {
        assert!(Value::exec_like(r#"\%A"#, r#"\A"#, None).unwrap());
        assert!(Value::exec_like("%a%a", "aaaa", None).unwrap());
    }

    #[test]
    fn first_nul_finds_each_position_across_word_boundaries() {
        // Lengths on both sides of the switch from the word loop to memchr.
        for len in [
            2 * std::mem::size_of::<usize>() + 3,
            super::FIRST_NUL_SHORT_BYTES,
            super::FIRST_NUL_SHORT_BYTES + 1,
            200,
        ] {
            let mut bytes = vec![0x80; len];
            assert_eq!(super::first_nul(&bytes), None, "len {len}");
            for index in 0..len {
                bytes[index] = 0;
                assert_eq!(super::first_nul(&bytes), Some(index), "len {len}");
                bytes[index] = 0x80;
            }
        }
        assert_eq!(super::sqlite_text_prefix("é🙂\0tail"), "é🙂");
    }

    #[test]
    fn like_ascii_agrees_with_pattern_compare() {
        for pattern in words(b"ab%_", 4) {
            for text in words(b"abA", 4) {
                let pattern_str = std::str::from_utf8(&pattern).unwrap();
                let text_str = std::str::from_utf8(&text).unwrap();
                let expected = super::pattern_compare(
                    pattern_str.chars().map(u32::from),
                    text_str.chars().map(u32::from),
                    &super::LIKE_INFO,
                    None,
                ) == super::CompareResult::Match;
                assert_eq!(
                    super::like_ascii(&pattern, &text),
                    expected,
                    "pattern {pattern_str:?}, text {text_str:?}"
                );
                assert_eq!(
                    Value::exec_like(pattern_str, text_str, None).unwrap(),
                    expected,
                    "exec_like: pattern {pattern_str:?}, text {text_str:?}"
                );
                // The patterns do not contain the escape character.
                assert_eq!(
                    super::pattern_compare(
                        pattern_str.chars().map(u32::from),
                        text_str.chars().map(u32::from),
                        &super::LIKE_INFO,
                        Some(u32::from('\\')),
                    ) == super::CompareResult::Match,
                    expected,
                    "pattern_compare with escape: pattern {pattern_str:?}, text {text_str:?}"
                );
                assert_eq!(
                    Value::exec_like(pattern_str, text_str, Some('\\')).unwrap(),
                    expected,
                    "exec_like with escape: pattern {pattern_str:?}, text {text_str:?}"
                );
            }
        }
    }

    #[test]
    fn like_ascii_escaped_agrees_with_pattern_compare() {
        for pattern in words(b"a%_\\", 5) {
            for text in words(b"aA%\\", 4) {
                let pattern_str = std::str::from_utf8(&pattern).unwrap();
                let text_str = std::str::from_utf8(&text).unwrap();
                let expected = super::pattern_compare(
                    pattern_str.chars().map(u32::from),
                    text_str.chars().map(u32::from),
                    &super::LIKE_INFO,
                    Some(u32::from('\\')),
                ) == super::CompareResult::Match;
                assert_eq!(
                    super::like_ascii_escaped(&pattern, &text, b'\\'),
                    expected,
                    "pattern {pattern_str:?}, text {text_str:?}"
                );
                assert_eq!(
                    Value::exec_like(pattern_str, text_str, Some('\\')).unwrap(),
                    expected,
                    "exec_like: pattern {pattern_str:?}, text {text_str:?}"
                );
            }
        }
    }

    #[test]
    fn glob_ascii_agrees_with_pattern_compare() {
        for pattern in words(b"ab*?", 4) {
            for text in words(b"abA", 4) {
                let pattern_str = std::str::from_utf8(&pattern).unwrap();
                let text_str = std::str::from_utf8(&text).unwrap();
                let expected = super::pattern_compare(
                    pattern_str.chars().map(u32::from),
                    text_str.chars().map(u32::from),
                    &super::GLOB_INFO,
                    None,
                ) == super::CompareResult::Match;
                assert_eq!(
                    super::glob_ascii(&pattern, &text),
                    expected,
                    "pattern {pattern_str:?}, text {text_str:?}"
                );
                assert_eq!(
                    Value::exec_glob(pattern_str, text_str).unwrap(),
                    expected,
                    "exec_glob: pattern {pattern_str:?}, text {text_str:?}"
                );
            }
        }
    }

    #[test]
    fn glob_ascii_with_sets_agrees_with_pattern_compare() {
        const TOKENS: [&str; 10] = ["a", "b", "*", "?", "[", "]", "^", "-", "[^", "[a-c]"];
        for tokens in words(&[0, 1, 2, 3, 4, 5, 6, 7, 8, 9], 4) {
            let pattern: String = tokens.iter().map(|&i| TOKENS[usize::from(i)]).collect();
            for text in words(b"ab]-^", 2).into_iter().chain([b"aab-b]".to_vec()]) {
                let text = std::str::from_utf8(&text).unwrap();
                let expected = super::pattern_compare(
                    pattern.chars().map(u32::from),
                    text.chars().map(u32::from),
                    &super::GLOB_INFO,
                    None,
                ) == super::CompareResult::Match;
                assert_eq!(
                    Value::exec_glob(&pattern, text).unwrap(),
                    expected,
                    "pattern {pattern:?}, text {text:?}"
                );
            }
        }
    }

    #[test]
    fn sqlite_char_count_agrees_with_chars_count() {
        let texts = [
            String::new(),
            "a".to_string(),
            "é".to_string(),
            "é🙂hello".to_string(),
            "日本語テスト日本語".to_string(),
            "𝄞𝄞𝄞abc".to_string(),
            "é".repeat(100),
            "aé🙂".repeat(37),
            "x".repeat(1000),
        ];
        for text in &texts {
            assert_eq!(
                super::sqlite_char_count(text),
                text.chars().count(),
                "text {text:?}"
            );
            assert_eq!(
                Value::exec_length(&Value::build_text(text.clone())),
                Value::from_i64(text.chars().count() as i64),
                "length of {text:?}"
            );
        }
    }

    #[test]
    fn like_glob_contains_agrees_with_pattern_compare_on_long_text() {
        // Long enough to take the segment search paths, which short texts
        // in the tests above do not reach.
        let long_text = "aB".repeat(60) + "xYz" + &"ab".repeat(60);
        let patterns = [
            "%ab%", "%AB%", "%aB%", "%ab%ab%", "%ba%ab%", "%zz%", "%%ab%%", "%", "%%", "%a_b%",
            "%ab", "ab%", "%é%",
        ];
        for pattern in patterns {
            let expected = super::pattern_compare(
                pattern.chars().map(u32::from),
                long_text.chars().map(u32::from),
                &super::LIKE_INFO,
                None,
            ) == super::CompareResult::Match;
            assert_eq!(
                Value::exec_like(pattern, &long_text, None).unwrap(),
                expected,
                "like {pattern:?}"
            );
            assert_eq!(
                Value::exec_like(pattern, &long_text, Some('\\')).unwrap(),
                expected,
                "like with escape {pattern:?}"
            );
        }
        assert!(!Value::exec_like("%É%", &"é".repeat(100), None).unwrap());
        assert!(Value::exec_like("%é%", &"é".repeat(100), None).unwrap());
        assert!(Value::exec_like("%aé%", &("é".repeat(40) + "aé"), None).unwrap());
        // An escape in the pattern turns the next '%' into a literal, so
        // the contains search must not take the pattern.
        let escaped_text = "x".repeat(100) + "a%b" + &"y".repeat(100);
        let expected = super::pattern_compare(
            "%a\\%b%".chars().map(u32::from),
            escaped_text.chars().map(u32::from),
            &super::LIKE_INFO,
            Some(u32::from('\\')),
        ) == super::CompareResult::Match;
        assert_eq!(
            Value::exec_like("%a\\%b%", &escaped_text, Some('\\')).unwrap(),
            expected
        );
        assert!(Value::exec_like("%a\\%b%", &escaped_text, Some('\\')).unwrap());

        let glob_patterns = [
            "*ab*", "*AB*", "*ab*ab*", "*ba*ab*", "*zz*", "**", "*a?b*", "*",
        ];
        for pattern in glob_patterns {
            let expected = super::pattern_compare(
                pattern.chars().map(u32::from),
                long_text.chars().map(u32::from),
                &super::GLOB_INFO,
                None,
            ) == super::CompareResult::Match;
            assert_eq!(
                Value::exec_glob(pattern, &long_text).unwrap(),
                expected,
                "glob {pattern:?}"
            );
        }
        // A set in the pattern is not a literal segment, on long text either.
        let set_text = "é".repeat(60) + "ab";
        let expected = super::pattern_compare(
            "*é[ab]*".chars().map(u32::from),
            set_text.chars().map(u32::from),
            &super::GLOB_INFO,
            None,
        ) == super::CompareResult::Match;
        assert_eq!(Value::exec_glob("*é[ab]*", &set_text).unwrap(), expected);
        assert!(Value::exec_glob("*é[ab]*", &set_text).unwrap());
    }

    #[test]
    fn instr_blob_long_search_agrees_with_windows() {
        let mut haystack = crate::alloc::vec![b'x'; 5000];
        haystack[4990..4996].copy_from_slice(b"needle");
        let value = Value::from_blob(haystack);
        assert_eq!(
            value.exec_instr(&Value::from_blob(crate::alloc::vec![
                b'n', b'e', b'e', b'd', b'l', b'e'
            ])),
            Value::from_i64(4991)
        );
        assert_eq!(
            value.exec_instr(&Value::from_blob(crate::alloc::vec![
                b'a', b'b', b's', b'e', b'n', b't', b'!'
            ])),
            Value::from_i64(0)
        );
        assert_eq!(
            value.exec_instr(&Value::from_blob(crate::alloc::vec![b'x'])),
            Value::from_i64(1)
        );
    }

    /// All words of at most `max_len` bytes of `alphabet`, with the empty word.
    fn words(alphabet: &[u8], max_len: usize) -> Vec<Vec<u8>> {
        let mut all = vec![Vec::new()];
        let mut last = vec![Vec::new()];
        for _ in 0..max_len {
            let mut next = Vec::new();
            for word in &last {
                for &c in alphabet {
                    let mut longer = word.clone();
                    longer.push(c);
                    next.push(longer);
                }
            }
            all.extend(next.iter().cloned());
            last = next;
        }
        all
    }

    #[test]
    fn test_like_without_escape() {
        assert!(Value::exec_like("a%", "aaaa", None).unwrap());
        assert!(Value::exec_like("%a%a", "aaaa", None).unwrap());
        assert!(!Value::exec_like("%a.a", "aaaa", None).unwrap());
        assert!(!Value::exec_like("a.a%", "aaaa", None).unwrap());
        assert!(!Value::exec_like("%a.ab", "aaaa", None).unwrap());
    }

    #[test]
    fn test_exec_like_with_escape() {
        assert!(Value::exec_like("abcX%", "abc%", Some('X')).unwrap());
        assert!(!Value::exec_like("abcX%", "abc5", Some('X')).unwrap());
        assert!(!Value::exec_like("abcX%", "abc", Some('X')).unwrap());
        assert!(!Value::exec_like("abcX%", "abcX%", Some('X')).unwrap());
        assert!(!Value::exec_like("abcX%", "abc%%", Some('X')).unwrap());

        assert!(Value::exec_like("abcX_", "abc_", Some('X')).unwrap());
        assert!(!Value::exec_like("abcX_", "abc5", Some('X')).unwrap());
        assert!(!Value::exec_like("abcX_", "abc", Some('X')).unwrap());
        assert!(!Value::exec_like("abcX_", "abcX_", Some('X')).unwrap());
        assert!(!Value::exec_like("abcX_", "abc__", Some('X')).unwrap());

        assert!(Value::exec_like("abcXX", "abcX", Some('X')).unwrap());
        assert!(!Value::exec_like("abcXX", "abc5", Some('X')).unwrap());
        assert!(!Value::exec_like("abcXX", "abc", Some('X')).unwrap());
        assert!(!Value::exec_like("abcXX", "abcXX", Some('X')).unwrap());
    }

    #[test]
    fn test_glob() {
        assert!(Value::exec_glob(r#"?*/abc/?*"#, r#"x//a/ab/abc/y"#).unwrap());
        assert!(Value::exec_glob(r#"a[1^]"#, r#"a1"#).unwrap());
        assert!(Value::exec_glob(r#"a[1^]*"#, r#"a^"#).unwrap());
        assert!(!Value::exec_glob(r#"a[a*"#, r#"a["#).unwrap());
        assert!(!Value::exec_glob(r#"a[a"#, r#"a[a"#).unwrap());
        assert!(Value::exec_glob(r#"a[[]"#, r#"a["#).unwrap());
        assert!(Value::exec_glob(r#"abc[^][*?]efg"#, r#"abcdefg"#).unwrap());
        assert!(!Value::exec_glob(r#"abc[^][*?]efg"#, r#"abc]efg"#).unwrap());
    }

    #[test]
    fn test_random() {
        match Value::exec_random(|| rand::rng().random()) {
            Value::Numeric(Numeric::Integer(value)) => {
                // Check that the value is within the range of i64
                assert!(
                    (i64::MIN..=i64::MAX).contains(&value),
                    "Random number out of range"
                );
            }
            _ => panic!("exec_random did not return an Integer variant"),
        }
    }

    #[test]
    fn size_limit_precedes_random_fill() {
        assert!(matches!(
            Value::from_i64(65).exec_randomblob_with_limit(|_| panic!("oversized allocation"), 64),
            Err(crate::LimboError::TooBig)
        ));
    }

    #[test]
    fn test_exec_randomblob() {
        struct TestCase {
            input: Value,
            expected_len: usize,
        }

        let test_cases = vec![
            TestCase {
                input: Value::from_i64(5),
                expected_len: 5,
            },
            TestCase {
                input: Value::from_i64(0),
                expected_len: 1,
            },
            TestCase {
                input: Value::from_i64(-1),
                expected_len: 1,
            },
            TestCase {
                input: Value::build_text(""),
                expected_len: 1,
            },
            TestCase {
                input: Value::build_text("5"),
                expected_len: 5,
            },
            TestCase {
                input: Value::build_text("0"),
                expected_len: 1,
            },
            TestCase {
                input: Value::build_text("-1"),
                expected_len: 1,
            },
            TestCase {
                input: Value::from_f64(2.9),
                expected_len: 2,
            },
            TestCase {
                input: Value::from_f64(-3.15),
                expected_len: 1,
            },
            TestCase {
                input: Value::Null,
                expected_len: 1,
            },
        ];

        for test_case in &test_cases {
            let result = test_case
                .input
                .exec_randomblob(|dest| {
                    rand::rng().fill_bytes(dest);
                })
                .unwrap();
            match result {
                Value::Blob(blob) => {
                    assert_eq!(blob.len(), test_case.expected_len);
                }
                _ => panic!("exec_randomblob did not return a Blob variant"),
            }
        }

        // Test TooBig error
        let input = Value::from_i64(Value::MAX_BLOB_LENGTH + 1);
        assert!(input.exec_randomblob(|_| {}).is_err());
    }

    #[test]
    fn test_exec_round() {
        let input_val = Value::from_f64(123.456);
        let expected_val = Value::from_f64(123.0);
        assert_eq!(input_val.exec_round(None), expected_val);

        let input_val = Value::from_f64(123.456);
        let precision_val = Value::from_i64(2);
        let expected_val = Value::from_f64(123.46);
        assert_eq!(input_val.exec_round(Some(&precision_val)), expected_val);

        let input_val = Value::from_f64(123.456);
        let precision_val = Value::build_text("1");
        let expected_val = Value::from_f64(123.5);
        assert_eq!(input_val.exec_round(Some(&precision_val)), expected_val);

        let input_val = Value::build_text("123.456");
        let precision_val = Value::from_i64(2);
        let expected_val = Value::from_f64(123.46);
        assert_eq!(input_val.exec_round(Some(&precision_val)), expected_val);

        let input_val = Value::from_i64(123);
        let precision_val = Value::from_i64(1);
        let expected_val = Value::from_f64(123.0);
        assert_eq!(input_val.exec_round(Some(&precision_val)), expected_val);

        let input_val = Value::from_f64(100.123);
        let expected_val = Value::from_f64(100.0);
        assert_eq!(input_val.exec_round(None), expected_val);

        let input_val = Value::from_f64(100.123);
        let expected_val = Value::Null;
        assert_eq!(input_val.exec_round(Some(&Value::Null)), expected_val);
    }

    #[test]
    fn round_gives_the_float_of_the_text_with_precision_decimals() {
        // The first two values have the longest text that round() formats.
        let floats = [
            -4503599627370496.0,
            4503599627370496.0,
            123.456789,
            -0.000123456,
            std::f64::consts::PI,
            -2.675,
            1e-300,
        ];
        for f in floats {
            for precision in 1..=30 {
                let expected = crate::numeric::round_half_away_from_zero_tie(f, precision)
                    .unwrap_or_else(|| {
                        crate::numeric::str_to_f64(format!("{f:.precision$}"))
                            .unwrap()
                            .into()
                    });
                let precision = Value::from_i64(precision as i64);
                assert_eq!(
                    Value::from_f64(f).exec_round(Some(&precision)),
                    Value::from_f64(expected)
                );
            }
        }
    }

    #[test]
    fn test_exec_if() {
        let reg = Value::from_i64(0);
        assert!(!reg.exec_if(false, false));
        assert!(reg.exec_if(false, true));

        let reg = Value::from_i64(1);
        assert!(reg.exec_if(false, false));
        assert!(!reg.exec_if(false, true));

        let reg = Value::Null;
        assert!(!reg.exec_if(false, false));
        assert!(!reg.exec_if(false, true));

        let reg = Value::Null;
        assert!(reg.exec_if(true, false));
        assert!(reg.exec_if(true, true));

        let reg = Value::Null;
        assert!(!reg.exec_if(false, false));
        assert!(!reg.exec_if(false, true));
    }

    #[test]
    fn test_nullif() {
        assert_eq!(
            Value::from_i64(1)
                .exec_nullif(&Value::from_i64(1), binary)
                .unwrap(),
            Value::Null
        );
        assert_eq!(
            Value::from_f64(1.1)
                .exec_nullif(&Value::from_f64(1.1), binary)
                .unwrap(),
            Value::Null
        );
        assert_eq!(
            Value::build_text("limbo")
                .exec_nullif(&Value::build_text("limbo"), binary)
                .unwrap(),
            Value::Null
        );

        assert_eq!(
            Value::from_i64(1)
                .exec_nullif(&Value::from_i64(2), binary)
                .unwrap(),
            Value::from_i64(1)
        );
        assert_eq!(
            Value::from_f64(1.1)
                .exec_nullif(&Value::from_f64(1.2), binary)
                .unwrap(),
            Value::from_f64(1.1)
        );
        assert_eq!(
            Value::build_text("limbo")
                .exec_nullif(&Value::build_text("limb"), binary)
                .unwrap(),
            Value::build_text("limbo")
        );
    }

    #[test]
    fn substring_of_ascii_text_takes_the_same_characters_as_of_utf8_text() {
        let ascii = Value::build_text("hello");
        let utf8 = Value::build_text("h\u{e9}llo");
        let lengths = std::iter::once(None).chain((-7..=7).map(|l| Some(Value::from_i64(l))));
        for length in lengths {
            for start in -7..=7 {
                let start = Value::from_i64(start);
                let of_ascii = allocated(Value::exec_substring(&ascii, &start, length.as_ref()));
                let of_utf8 = allocated(Value::exec_substring(&utf8, &start, length.as_ref()));
                let expected = match of_ascii {
                    Value::Text(text) => Value::build_text(text.as_str().replace('e', "\u{e9}")),
                    other => other,
                };
                assert_eq!(expected, of_utf8, "start {start:?}, length {length:?}");
            }
        }
    }

    #[test]
    fn test_substring() {
        let str_value = Value::build_text("limbo");
        let start_value = Value::from_i64(1);
        let length_value = Value::from_i64(3);
        let expected_val = Value::build_text("lim");
        assert_eq!(
            allocated(Value::exec_substring(
                &str_value,
                &start_value,
                Some(&length_value),
            )),
            expected_val
        );

        let str_value = Value::build_text("limbo");
        let start_value = Value::from_i64(1);
        let length_value = Value::from_i64(10);
        let expected_val = Value::build_text("limbo");
        assert_eq!(
            allocated(Value::exec_substring(
                &str_value,
                &start_value,
                Some(&length_value),
            )),
            expected_val
        );

        let str_value = Value::build_text("limbo");
        let start_value = Value::from_i64(10);
        let length_value = Value::from_i64(3);
        let expected_val = Value::build_text("");
        assert_eq!(
            allocated(Value::exec_substring(
                &str_value,
                &start_value,
                Some(&length_value),
            )),
            expected_val
        );

        let str_value = Value::build_text("limbo");
        let start_value = Value::from_i64(3);
        let length_value = Value::Null;
        let expected_val = Value::Null;
        assert_eq!(
            allocated(Value::exec_substring(
                &str_value,
                &start_value,
                Some(&length_value),
            )),
            expected_val
        );

        let str_value = Value::build_text("limbo");
        let start_value = Value::from_i64(10);
        let length_value = Value::Null;
        let expected_val = Value::Null;
        assert_eq!(
            allocated(Value::exec_substring(
                &str_value,
                &start_value,
                Some(&length_value),
            )),
            expected_val
        );

        let str_value = Value::build_text("limbo");
        let start_value = Value::from_i64(-7_096_519_388_852_014_892);
        let length_value = Value::from_i64(-4_829_175_794_346_763_833);
        let expected_val = Value::build_text("");
        assert_eq!(
            allocated(Value::exec_substring(
                &str_value,
                &start_value,
                Some(&length_value),
            )),
            expected_val
        );

        let blob_value = Value::Blob(crate::alloc::vec![]);
        let start_value = Value::from_i64(1);
        let length_value = Value::from_i64(10);
        assert_eq!(
            allocated(Value::exec_substring(
                &blob_value,
                &start_value,
                Some(&length_value),
            )),
            Value::Null
        );
        assert_eq!(
            allocated(Value::exec_substring(&blob_value, &start_value, None)),
            Value::Null
        );

        let blob_value = Value::Blob(crate::alloc::vec![0]);
        let start_value = Value::from_i64(2);
        assert_eq!(
            allocated(Value::exec_substring(&blob_value, &start_value, None)),
            Value::Blob(crate::alloc::vec![])
        );
    }

    #[test]
    fn test_exec_instr() {
        let input = Value::build_text("limbo");
        let pattern = Value::build_text("im");
        let expected = Value::from_i64(2);
        assert_eq!(input.exec_instr(&pattern), expected);

        let input = Value::build_text("limbo");
        let pattern = Value::build_text("limbo");
        let expected = Value::from_i64(1);
        assert_eq!(input.exec_instr(&pattern), expected);

        let input = Value::build_text("limbo");
        let pattern = Value::build_text("o");
        let expected = Value::from_i64(5);
        assert_eq!(input.exec_instr(&pattern), expected);

        let input = Value::build_text("liiiiimbo");
        let pattern = Value::build_text("ii");
        let expected = Value::from_i64(2);
        assert_eq!(input.exec_instr(&pattern), expected);

        let input = Value::build_text("limbo");
        let pattern = Value::build_text("limboX");
        let expected = Value::from_i64(0);
        assert_eq!(input.exec_instr(&pattern), expected);

        let input = Value::build_text("limbo");
        let pattern = Value::build_text("");
        let expected = Value::from_i64(1);
        assert_eq!(input.exec_instr(&pattern), expected);

        let input = Value::build_text("");
        let pattern = Value::build_text("limbo");
        let expected = Value::from_i64(0);
        assert_eq!(input.exec_instr(&pattern), expected);

        let input = Value::build_text("");
        let pattern = Value::build_text("");
        let expected = Value::from_i64(1);
        assert_eq!(input.exec_instr(&pattern), expected);

        let input = Value::Null;
        let pattern = Value::Null;
        let expected = Value::Null;
        assert_eq!(input.exec_instr(&pattern), expected);

        let input = Value::build_text("limbo");
        let pattern = Value::Null;
        let expected = Value::Null;
        assert_eq!(input.exec_instr(&pattern), expected);

        let input = Value::Null;
        let pattern = Value::build_text("limbo");
        let expected = Value::Null;
        assert_eq!(input.exec_instr(&pattern), expected);

        let input = Value::from_i64(123);
        let pattern = Value::from_i64(2);
        let expected = Value::from_i64(2);
        assert_eq!(input.exec_instr(&pattern), expected);

        let input = Value::from_i64(123);
        let pattern = Value::from_i64(5);
        let expected = Value::from_i64(0);
        assert_eq!(input.exec_instr(&pattern), expected);

        let input = Value::from_f64(12.34);
        let pattern = Value::from_f64(2.3);
        let expected = Value::from_i64(2);
        assert_eq!(input.exec_instr(&pattern), expected);

        let input = Value::from_f64(12.34);
        let pattern = Value::from_f64(5.6);
        let expected = Value::from_i64(0);
        assert_eq!(input.exec_instr(&pattern), expected);

        let input = Value::from_f64(12.34);
        let pattern = Value::build_text(".");
        let expected = Value::from_i64(3);
        assert_eq!(input.exec_instr(&pattern), expected);

        let input = blob(&[1, 2, 3, 4, 5]);
        let pattern = blob(&[3, 4]);
        let expected = Value::from_i64(3);
        assert_eq!(input.exec_instr(&pattern), expected);

        let input = blob(&[1, 2, 3, 4, 5]);
        let pattern = blob(&[3, 2]);
        let expected = Value::from_i64(0);
        assert_eq!(input.exec_instr(&pattern), expected);

        let input = blob(&[0x61, 0x62, 0x63, 0x64, 0x65]);
        let pattern = Value::build_text("cd");
        let expected = Value::from_i64(3);
        assert_eq!(input.exec_instr(&pattern), expected);

        let input = Value::build_text("abcde");
        let pattern = blob(&[0x63, 0x64]);
        let expected = Value::from_i64(3);
        assert_eq!(input.exec_instr(&pattern), expected);

        let input = Value::build_text("abcde");
        let pattern = Value::build_text("");
        let expected = Value::from_i64(1);
        assert_eq!(input.exec_instr(&pattern), expected);
    }

    #[test]
    fn test_exec_sign() {
        let input = Value::from_i64(42);
        let expected = Some(Value::from_i64(1));
        assert_eq!(input.exec_sign(), expected);

        let input = Value::from_i64(-42);
        let expected = Some(Value::from_i64(-1));
        assert_eq!(input.exec_sign(), expected);

        let input = Value::from_i64(0);
        let expected = Some(Value::from_i64(0));
        assert_eq!(input.exec_sign(), expected);

        let input = Value::from_f64(0.0);
        let expected = Some(Value::from_i64(0));
        assert_eq!(input.exec_sign(), expected);

        let input = Value::from_f64(0.1);
        let expected = Some(Value::from_i64(1));
        assert_eq!(input.exec_sign(), expected);

        let input = Value::from_f64(42.0);
        let expected = Some(Value::from_i64(1));
        assert_eq!(input.exec_sign(), expected);

        let input = Value::from_f64(-42.0);
        let expected = Some(Value::from_i64(-1));
        assert_eq!(input.exec_sign(), expected);

        let input = Value::build_text("abc");
        let expected = None;
        assert_eq!(input.exec_sign(), expected);

        let input = Value::build_text("42");
        let expected = Some(Value::from_i64(1));
        assert_eq!(input.exec_sign(), expected);

        let input = Value::build_text("-42");
        let expected = Some(Value::from_i64(-1));
        assert_eq!(input.exec_sign(), expected);

        let input = Value::build_text("0");
        let expected = Some(Value::from_i64(0));
        assert_eq!(input.exec_sign(), expected);

        let input = blob(b"abc");
        let expected = None;
        assert_eq!(input.exec_sign(), expected);

        let input = blob(b"42");
        let expected = None;
        assert_eq!(input.exec_sign(), expected);

        let input = blob(b"-42");
        let expected = None;
        assert_eq!(input.exec_sign(), expected);

        let input = blob(b"0");
        let expected = None;
        assert_eq!(input.exec_sign(), expected);

        let input = Value::Null;
        let expected = None;
        assert_eq!(input.exec_sign(), expected);
    }

    #[test]
    fn test_exec_zeroblob() {
        let input = Value::from_i64(0);
        let expected = blob(&[]);
        assert_eq!(input.exec_zeroblob().unwrap(), expected);

        let input = Value::Null;
        let expected = blob(&[]);
        assert_eq!(input.exec_zeroblob().unwrap(), expected);

        let input = Value::from_i64(4);
        let expected = Value::Blob(crate::alloc::vec![0; 4]);
        assert_eq!(input.exec_zeroblob().unwrap(), expected);

        let input = Value::from_i64(-1);
        let expected = blob(&[]);
        assert_eq!(input.exec_zeroblob().unwrap(), expected);

        let input = Value::build_text("5");
        let expected = Value::Blob(crate::alloc::vec![0; 5]);
        assert_eq!(input.exec_zeroblob().unwrap(), expected);

        let input = Value::build_text("-5");
        let expected = blob(&[]);
        assert_eq!(input.exec_zeroblob().unwrap(), expected);

        let input = Value::build_text("text");
        let expected = blob(&[]);
        assert_eq!(input.exec_zeroblob().unwrap(), expected);

        let input = Value::from_f64(2.6);
        let expected = Value::Blob(crate::alloc::vec![0; 2]);
        assert_eq!(input.exec_zeroblob().unwrap(), expected);

        let input = blob(&[1]);
        let expected = blob(&[]);
        assert_eq!(input.exec_zeroblob().unwrap(), expected);

        // Test TooBig error
        let input = Value::from_i64(Value::MAX_BLOB_LENGTH + 1);
        assert!(input.exec_zeroblob().is_err());
    }

    #[test]
    fn hex_upper_matches_hex_crate() {
        let bytes: Vec<u8> = (0..=255).collect();
        assert_eq!(super::hex_upper(&bytes), hex::encode_upper(&bytes));
    }

    #[test]
    fn replace_reads_numbers_and_blobs_as_their_text() {
        let cases = [
            (
                Value::from_i64(12345),
                Value::from_i64(3),
                Value::from_i64(9),
                Value::build_text("12945"),
            ),
            (
                Value::from_f64(2.5),
                Value::build_text("."),
                Value::build_text(","),
                Value::build_text("2,5"),
            ),
            (
                blob(b"abc"),
                Value::build_text("b"),
                blob(b"x"),
                Value::build_text("axc"),
            ),
            (
                Value::build_text("abc"),
                Value::build_text(""),
                Value::Null,
                Value::build_text("abc"),
            ),
            (
                Value::Null,
                Value::build_text("a"),
                Value::build_text("b"),
                Value::Null,
            ),
            (
                Value::build_text("abc"),
                Value::build_text("a"),
                Value::Null,
                Value::Null,
            ),
        ];
        for (source, pattern, replacement, expected) in cases {
            assert_eq!(
                allocated(Value::exec_replace(&source, &pattern, &replacement)),
                expected,
                "{source:?} {pattern:?} {replacement:?}"
            );
        }
    }

    #[test]
    fn test_replace() {
        let input_str = Value::build_text("bob");
        let pattern_str = Value::build_text("b");
        let replace_str = Value::build_text("a");
        let expected_str = Value::build_text("aoa");
        assert_eq!(
            allocated(Value::exec_replace(&input_str, &pattern_str, &replace_str,)),
            expected_str
        );

        let input_str = Value::build_text("bob");
        let pattern_str = Value::build_text("b");
        let replace_str = Value::build_text("");
        let expected_str = Value::build_text("o");
        assert_eq!(
            allocated(Value::exec_replace(&input_str, &pattern_str, &replace_str,)),
            expected_str
        );

        let input_str = Value::build_text("bob");
        let pattern_str = Value::build_text("b");
        let replace_str = Value::build_text("abc");
        let expected_str = Value::build_text("abcoabc");
        assert_eq!(
            allocated(Value::exec_replace(&input_str, &pattern_str, &replace_str,)),
            expected_str
        );

        let input_str = Value::build_text("bob");
        let pattern_str = Value::build_text("a");
        let replace_str = Value::build_text("b");
        let expected_str = Value::build_text("bob");
        assert_eq!(
            allocated(Value::exec_replace(&input_str, &pattern_str, &replace_str,)),
            expected_str
        );

        let input_str = Value::build_text("bob");
        let pattern_str = Value::build_text("");
        let replace_str = Value::build_text("a");
        let expected_str = Value::build_text("bob");
        assert_eq!(
            allocated(Value::exec_replace(&input_str, &pattern_str, &replace_str,)),
            expected_str
        );

        let input_str = Value::build_text("bob");
        let pattern_str = Value::Null;
        let replace_str = Value::build_text("a");
        let expected_str = Value::Null;
        assert_eq!(
            allocated(Value::exec_replace(&input_str, &pattern_str, &replace_str,)),
            expected_str
        );

        let input_str = Value::build_text("bo5");
        let pattern_str = Value::from_i64(5);
        let replace_str = Value::build_text("a");
        let expected_str = Value::build_text("boa");
        assert_eq!(
            allocated(Value::exec_replace(&input_str, &pattern_str, &replace_str,)),
            expected_str
        );

        let input_str = Value::build_text("bo5.0");
        let pattern_str = Value::from_f64(5.0);
        let replace_str = Value::build_text("a");
        let expected_str = Value::build_text("boa");
        assert_eq!(
            allocated(Value::exec_replace(&input_str, &pattern_str, &replace_str,)),
            expected_str
        );

        let input_str = Value::build_text("bo5");
        let pattern_str = Value::from_f64(5.0);
        let replace_str = Value::build_text("a");
        let expected_str = Value::build_text("bo5");
        assert_eq!(
            allocated(Value::exec_replace(&input_str, &pattern_str, &replace_str,)),
            expected_str
        );

        let input_str = Value::build_text("bo5.0");
        let pattern_str = Value::from_f64(5.0);
        let replace_str = Value::from_f64(6.0);
        let expected_str = Value::build_text("bo6.0");
        assert_eq!(
            allocated(Value::exec_replace(&input_str, &pattern_str, &replace_str,)),
            expected_str
        );

        // todo: change this test to use (0.1 + 0.2) instead of 0.3 when decimals are implemented.
        let input_str = Value::build_text("tes3");
        let pattern_str = Value::from_i64(3);
        let replace_str = Value::from_f64(0.3);
        let expected_str = Value::build_text("tes0.3");
        assert_eq!(
            allocated(Value::exec_replace(&input_str, &pattern_str, &replace_str,)),
            expected_str
        );
    }

    fn nan() -> Value {
        Value::from_f64(f64::NAN)
    }

    #[test]
    fn a_function_passes_on_a_nan_it_is_given() {
        use crate::function::MathFunc;
        assert!(nan().exec_abs().unwrap().is_nan());
        assert!(nan().exec_round(None).is_nan());
        for function in [
            MathFunc::Sqrt,
            MathFunc::Exp,
            MathFunc::Ln,
            MathFunc::Trunc,
            MathFunc::Floor,
            MathFunc::Sin,
        ] {
            assert!(nan().exec_math_unary(&function).is_nan(), "{function:?}");
        }
        assert!(nan().exec_math_log(None).is_nan());
        assert!(nan()
            .exec_math_binary(&Value::from_f64(2.0), &MathFunc::Pow)
            .is_nan());
        assert!(Value::from_f64(2.0)
            .exec_math_binary(&nan(), &MathFunc::Pow)
            .is_nan());
    }

    #[test]
    fn a_function_that_makes_a_nan_leaves_dialect_rules_to_the_caller() {
        use crate::function::MathFunc;
        assert!(Value::from_f64(-1.0)
            .exec_math_unary(&MathFunc::Sqrt)
            .is_nan());
        assert!(Value::from_f64(2.0)
            .exec_math_unary(&MathFunc::Acos)
            .is_nan());
        assert!(Value::from_f64(-1.0)
            .exec_math_binary(&Value::from_f64(0.5), &MathFunc::Pow)
            .is_nan());
    }
}
