//! Common SQL string functions not in SQLite's built-in set.
//!
//! `repeat`, `lpad`, `rpad` are present in PostgreSQL, MySQL and Oracle. All
//! three operate on the character count of the input string (not byte length),
//! matching the PG contract.

use crate::types::Value;
use crate::{LimboError, Result};

/// `repeat(string, n)` — return `string` concatenated `n` times. Returns NULL
/// for NULL input or NULL count. `n <= 0` produces an empty string (matches
/// PG; SQLite's analogue isn't built-in).
#[cfg(test)]
pub(super) fn exec_repeat(input: &Value, count: &Value) -> Result<Value> {
    exec_repeat_with_limit(input, count, Value::MAX_BLOB_LENGTH as usize)
}

pub(super) fn exec_repeat_with_limit(input: &Value, count: &Value, limit: usize) -> Result<Value> {
    let s = match input {
        Value::Null => return Ok(Value::Null),
        Value::Text(t) => t.as_str().to_owned(),
        v => v.to_string(),
    };
    let n = match count {
        Value::Null => return Ok(Value::Null),
        Value::Numeric(crate::Numeric::Integer(i)) => *i,
        Value::Numeric(crate::Numeric::Float(f)) => {
            let f: f64 = (*f).into();
            f as i64
        }
        Value::Text(t) => t.as_str().parse::<i64>().unwrap_or(0),
        _ => return Ok(Value::Null),
    };
    if n <= 0 {
        return Ok(Value::build_text(String::new()));
    }
    // Check before allocating: the allocator aborts the process on failure.
    let total = (s.len() as i64).checked_mul(n).ok_or(LimboError::TooBig)?;
    crate::vdbe::value::check_length(
        usize::try_from(total).map_err(|_| LimboError::TooBig)?,
        limit,
    )?;
    Ok(Value::build_text(s.repeat(n as usize)))
}

/// `lpad(string, length [, fill])` — left-pad `string` with `fill` (default
/// space) so the result is exactly `length` characters. If `string` already
/// has `length` or more characters, it is truncated from the right.
#[cfg(test)]
pub(super) fn exec_lpad(input: &Value, length: &Value, fill: Option<&Value>) -> Result<Value> {
    pad(
        input,
        length,
        fill,
        /* on_left */ true,
        Value::MAX_BLOB_LENGTH as usize,
    )
}

pub(super) fn exec_lpad_with_limit(
    input: &Value,
    length: &Value,
    fill: Option<&Value>,
    limit: usize,
) -> Result<Value> {
    pad(input, length, fill, /* on_left */ true, limit)
}

/// `rpad(string, length [, fill])` — right-pad `string` with `fill` (default
/// space) to exactly `length` characters. Same truncation behaviour as
/// [`exec_lpad`].
#[cfg(test)]
pub(super) fn exec_rpad(input: &Value, length: &Value, fill: Option<&Value>) -> Result<Value> {
    pad(
        input,
        length,
        fill,
        /* on_left */ false,
        Value::MAX_BLOB_LENGTH as usize,
    )
}

pub(super) fn exec_rpad_with_limit(
    input: &Value,
    length: &Value,
    fill: Option<&Value>,
    limit: usize,
) -> Result<Value> {
    pad(input, length, fill, /* on_left */ false, limit)
}

/// Shared body for [`exec_lpad`] / [`exec_rpad`]. The only difference between
/// the two is which side the padding goes on, so we route by a boolean to
/// avoid duplicating the truncation, count, and fill-cycling logic.
fn pad(
    input: &Value,
    length: &Value,
    fill: Option<&Value>,
    on_left: bool,
    limit: usize,
) -> Result<Value> {
    let s = match input {
        Value::Null => return Ok(Value::Null),
        Value::Text(t) => t.as_str().to_owned(),
        v => v.to_string(),
    };
    let target_len = match length {
        Value::Null => return Ok(Value::Null),
        Value::Numeric(crate::Numeric::Integer(i)) => *i,
        Value::Numeric(crate::Numeric::Float(f)) => {
            let f: f64 = (*f).into();
            f as i64
        }
        Value::Text(t) => t.as_str().parse::<i64>().unwrap_or(0),
        _ => return Ok(Value::Null),
    };
    if target_len <= 0 {
        return Ok(Value::build_text(String::new()));
    }
    // Check before allocating: the allocator aborts the process on failure.
    if target_len > limit as i64 {
        return Err(LimboError::TooBig);
    }
    let target_len = target_len as usize;
    let char_count = s.chars().count();
    if char_count >= target_len {
        // Truncate. lpad/rpad both trim from the right when over-length, per PG.
        return Ok(Value::build_text(
            s.chars().take(target_len).collect::<String>(),
        ));
    }
    // Pull the fill string (default space) and bail if it's empty: there's
    // nothing to repeat, so just return the input as-is.
    let fill_str = match fill {
        None => " ".to_string(),
        Some(Value::Null) => return Ok(Value::Null),
        Some(Value::Text(t)) => t.as_str().to_owned(),
        Some(v) => v.to_string(),
    };
    let fill_char_count = fill_str.chars().count();
    if fill_char_count == 0 {
        return Ok(Value::build_text(s));
    }
    // The check above bounds the result in CHARACTERS, but the limit is on
    // bytes, so a multi-byte fill could still build a multi-gigabyte string
    // and abort before the downstream byte check ran: a 4-byte fill at a
    // length of 1e9 reached about 12 GB. The padding is whole copies of the
    // fill followed by a prefix of it, so its byte length is exact arithmetic.
    let pad_chars = target_len - char_count;
    let partial_fill = match fill_str.char_indices().nth(pad_chars % fill_char_count) {
        Some((end, _)) => &fill_str[..end],
        None => fill_str.as_str(),
    };
    let whole_fill_bytes = (pad_chars / fill_char_count).checked_mul(fill_str.len());
    let result_bytes = whole_fill_bytes
        .and_then(|bytes| bytes.checked_add(partial_fill.len()))
        .and_then(|bytes| bytes.checked_add(s.len()));
    let (Some(whole_fill_bytes), Some(result_bytes)) = (whole_fill_bytes, result_bytes) else {
        return Err(LimboError::TooBig);
    };
    crate::vdbe::value::check_length(result_bytes, limit)?;
    let mut result = String::with_capacity(result_bytes);
    if !on_left {
        result.push_str(&s);
    }
    // Copy the fill once, then keep doubling the copied part, like
    // `str::repeat`, so a long padding takes a few large copies instead of
    // one copy per fill.
    let pad_start = result.len();
    if whole_fill_bytes > 0 {
        result.push_str(&fill_str);
    }
    while result.len() - pad_start < whole_fill_bytes {
        let copied = result.len() - pad_start;
        result.extend_from_within(pad_start..pad_start + copied.min(whole_fill_bytes - copied));
    }
    result.push_str(partial_fill);
    if on_left {
        result.push_str(&s);
    }
    Ok(Value::build_text(result))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(s: &str) -> Value {
        Value::build_text(s.to_string())
    }
    fn i(n: i64) -> Value {
        Value::from_i64(n)
    }

    #[test]
    fn repeat_basic() {
        assert_eq!(exec_repeat(&t("ab"), &i(3)).unwrap(), t("ababab"));
        assert_eq!(exec_repeat(&t("x"), &i(0)).unwrap(), t(""));
        assert_eq!(exec_repeat(&t("x"), &i(-1)).unwrap(), t(""));
        assert_eq!(exec_repeat(&t(""), &i(5)).unwrap(), t(""));
    }

    #[test]
    fn repeat_null() {
        assert!(matches!(
            exec_repeat(&Value::Null, &i(3)).unwrap(),
            Value::Null
        ));
        assert!(matches!(
            exec_repeat(&t("x"), &Value::Null).unwrap(),
            Value::Null
        ));
    }

    #[test]
    fn lpad_basic() {
        assert_eq!(exec_lpad(&t("abc"), &i(6), None).unwrap(), t("   abc"));
        assert_eq!(
            exec_lpad(&t("abc"), &i(6), Some(&t("xy"))).unwrap(),
            t("xyxabc")
        );
        // Already long enough — truncate from the right.
        assert_eq!(exec_lpad(&t("abcdef"), &i(3), None).unwrap(), t("abc"));
        // Equal length — pass through.
        assert_eq!(
            exec_lpad(&t("abc"), &i(3), Some(&t("x"))).unwrap(),
            t("abc")
        );
    }

    #[test]
    fn rpad_basic() {
        assert_eq!(exec_rpad(&t("abc"), &i(6), None).unwrap(), t("abc   "));
        assert_eq!(
            exec_rpad(&t("abc"), &i(6), Some(&t("xy"))).unwrap(),
            t("abcxyx")
        );
        assert_eq!(exec_rpad(&t("abcdef"), &i(3), None).unwrap(), t("abc"));
    }

    #[test]
    fn pad_matches_a_cycle_of_the_fill_at_every_length() {
        for fill in ["x", "ab", "a\u{e9}\u{1F600}"] {
            for len in 0..40 {
                let pad: String = fill.chars().cycle().take(len).collect();
                assert_eq!(
                    exec_lpad(&t("q\u{e9}"), &i(len as i64 + 2), Some(&t(fill))).unwrap(),
                    t(&format!("{pad}q\u{e9}")),
                    "lpad fill {fill:?} length {len}"
                );
                assert_eq!(
                    exec_rpad(&t("q\u{e9}"), &i(len as i64 + 2), Some(&t(fill))).unwrap(),
                    t(&format!("q\u{e9}{pad}")),
                    "rpad fill {fill:?} length {len}"
                );
            }
        }
    }

    #[test]
    fn pad_null() {
        assert!(matches!(
            exec_lpad(&Value::Null, &i(3), None).unwrap(),
            Value::Null
        ));
        assert!(matches!(
            exec_lpad(&t("x"), &Value::Null, None).unwrap(),
            Value::Null
        ));
        assert!(matches!(
            exec_lpad(&t("x"), &i(3), Some(&Value::Null)).unwrap(),
            Value::Null
        ));
    }

    #[test]
    fn pad_empty_fill_returns_input() {
        // PG: if fill is empty the result is the input unchanged.
        assert_eq!(
            exec_lpad(&t("abc"), &i(10), Some(&t(""))).unwrap(),
            t("abc")
        );
        assert_eq!(
            exec_rpad(&t("abc"), &i(10), Some(&t(""))).unwrap(),
            t("abc")
        );
    }

    #[test]
    fn pad_unicode_counts_characters_not_bytes() {
        // 'é' is 2 bytes in UTF-8 but one char. lpad/rpad pad to character
        // count, so a 3-char input needs 1 more char to reach length 4.
        assert_eq!(exec_lpad(&t("aéc"), &i(4), None).unwrap(), t(" aéc"));
        assert_eq!(exec_rpad(&t("aéc"), &i(4), None).unwrap(), t("aéc "));
    }

    /// Regression tests for the allocator abort reported in #11219.
    ///
    /// Before the length check, `lpad`/`rpad`/`repeat` sized the result from
    /// the caller's argument and allocated it directly, so a length near
    /// `i64::MAX` aborted the whole process with "memory allocation of
    /// 9223372036854775806 bytes failed" instead of raising an error. Without
    /// the fix these tests do not fail — they abort the test runner.
    #[test]
    fn pad_rejects_a_length_over_the_limit() {
        for n in [i64::MAX, Value::MAX_BLOB_LENGTH + 1, 4_294_967_296] {
            assert!(
                matches!(
                    exec_lpad(&t("a"), &i(n), Some(&t("b"))),
                    Err(LimboError::TooBig)
                ),
                "lpad should refuse length {n}"
            );
            assert!(
                matches!(
                    exec_rpad(&t("a"), &i(n), Some(&t("b"))),
                    Err(LimboError::TooBig)
                ),
                "rpad should refuse length {n}"
            );
        }
    }

    #[test]
    fn pad_rejects_a_multi_byte_fill_over_the_byte_limit() {
        // Inside the limit in CHARACTERS, about 4 GB in bytes. Before this
        // check the whole string was built and only then rejected, or the
        // allocation aborted the process outright.
        let emoji = "\u{1F600}";
        assert!(matches!(
            exec_lpad(&t("a"), &i(Value::MAX_BLOB_LENGTH), Some(&t(emoji))),
            Err(LimboError::TooBig)
        ));
        assert!(matches!(
            exec_rpad(&t("a"), &i(Value::MAX_BLOB_LENGTH), Some(&t(emoji))),
            Err(LimboError::TooBig)
        ));
        // The arithmetic is exact rather than conservative, so a multi-byte
        // fill that stays inside the limit must still work. A
        // target_len * max_char_width estimate would wrongly refuse these.
        assert_eq!(
            exec_lpad(&t("a"), &i(3), Some(&t(emoji))).unwrap(),
            t("\u{1F600}\u{1F600}a")
        );
        assert_eq!(
            exec_rpad(&t("a"), &i(3), Some(&t(emoji))).unwrap(),
            t("a\u{1F600}\u{1F600}")
        );
        // A mixed-width fill exercises the remainder term: the cycle stops
        // part-way through fill_chars, so those characters are measured
        // individually rather than assumed to be the widest.
        assert_eq!(
            exec_lpad(&t("a"), &i(4), Some(&t("a\u{1F600}"))).unwrap(),
            t("a\u{1F600}aa")
        );
    }

    #[test]
    fn repeat_rejects_a_count_that_overflows_the_limit() {
        assert!(matches!(
            exec_repeat(&t("a"), &i(i64::MAX)),
            Err(LimboError::TooBig)
        ));
        assert!(matches!(
            exec_repeat(&t("ab"), &i(Value::MAX_BLOB_LENGTH)),
            Err(LimboError::TooBig)
        ));
    }

    #[test]
    fn pad_and_repeat_still_accept_lengths_the_limit_allows() {
        // The guard must not be a blanket refusal of large-but-legal arguments.
        assert_eq!(
            exec_lpad(&t("a"), &i(5), Some(&t("b"))).unwrap(),
            t("bbbba")
        );
        assert_eq!(
            exec_rpad(&t("a"), &i(5), Some(&t("b"))).unwrap(),
            t("abbbb")
        );
        assert_eq!(exec_repeat(&t("ab"), &i(3)).unwrap(), t("ababab"));
        // The check is `>`, so MAX_BLOB_LENGTH itself must be admitted. An
        // empty fill returns the input before any padding is built, so this
        // pins that off-by-one without the ~1 GB allocation and ~26 s that
        // asserting it through the padding path would cost a parallel CI job.
        assert_eq!(
            exec_lpad(&t("a"), &i(Value::MAX_BLOB_LENGTH), Some(&t(""))).unwrap(),
            t("a")
        );
    }
}
