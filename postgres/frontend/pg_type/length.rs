//! PostgreSQL's length-coercion functions of varchar and bpchar, which the
//! rows of pg_cast from varchar to varchar and from bpchar to bpchar name:
//! `varchar(varchar, int4, bool)` and `bpchar(bpchar, int4, bool)`. Both are
//! ports of `varchar` and `bpchar` in varchar.c.
//!
//! The type modifier is the length and the 4 bytes of the header of a value, so
//! `varchar(5)` has the modifier 9. A text that is longer than the length is
//! cut, and when the cast is not explicit the cut is refused with 22001 unless
//! only spaces are cut. A bpchar shorter than the length is padded with
//! spaces.

use super::VARHDRSZ;
use crate::error::sqlstate_error;
use turso_core::{Register, Result, Value};
use turso_pg_parser::sqlstate::SQLSTATE_STRING_DATA_RIGHT_TRUNCATION;

/// `varchar(varchar, int4, bool)`: `value` as a varchar with the length that
/// `typmod` holds.
pub(crate) fn varchar_length_coercion(
    value: &Value,
    typmod: i64,
    is_explicit: bool,
) -> Result<Value> {
    let (Value::Text(text), Ok(maxlen)) = (value, usize::try_from(typmod - VARHDRSZ)) else {
        return Ok(value.clone());
    };
    let text = text.as_str();
    if text.chars().count() <= maxlen {
        return Ok(value.clone());
    }
    let kept = clip(text, maxlen, is_explicit, "character varying")?;
    Ok(Value::build_text(kept.to_string()))
}

/// `bpchar(bpchar, int4, bool)`: `value` as a bpchar with the length that
/// `typmod` holds.
pub(crate) fn bpchar_length_coercion(
    value: &Value,
    typmod: i64,
    is_explicit: bool,
) -> Result<Value> {
    let (Value::Text(text), Ok(maxlen)) = (value, usize::try_from(typmod - VARHDRSZ)) else {
        return Ok(value.clone());
    };
    let text = text.as_str();
    let length = text.chars().count();
    if length == maxlen {
        return Ok(value.clone());
    }
    if length > maxlen {
        let kept = clip(text, maxlen, is_explicit, "character")?;
        return Ok(Value::build_text(kept.to_string()));
    }
    Ok(Value::build_text(format!(
        "{text}{}",
        " ".repeat(maxlen - length)
    )))
}

/// The first `maxlen` characters of `text`, which is longer. When the cast is
/// not explicit, the rest has to be spaces.
fn clip<'a>(text: &'a str, maxlen: usize, is_explicit: bool, type_name: &str) -> Result<&'a str> {
    let end = text
        .char_indices()
        .nth(maxlen)
        .map_or(text.len(), |(end, _)| end);
    let (kept, cut) = text.split_at(end);
    if !is_explicit && cut.chars().any(|character| character != ' ') {
        return Err(sqlstate_error(
            SQLSTATE_STRING_DATA_RIGHT_TRUNCATION,
            format!("value too long for type {type_name}({maxlen})"),
            None,
        ));
    }
    Ok(kept)
}

/// The SQL function `varchar(value, typmod, is_explicit)` or
/// `bpchar(value, typmod, is_explicit)`. A NULL argument gives NULL, as the
/// function is strict.
pub(crate) fn length_coercion_function(
    coerce: fn(&Value, i64, bool) -> Result<Value>,
    args: &[Register],
) -> Result<Value> {
    let [value, typmod, is_explicit] = args else {
        unreachable!("the function takes three arguments");
    };
    match (
        value.get_value(),
        typmod.get_value().as_int(),
        is_explicit.get_value().as_int(),
    ) {
        (Value::Null, _, _) | (_, None, _) | (_, _, None) => Ok(Value::Null),
        (value, Some(typmod), Some(is_explicit)) => coerce(value, typmod, is_explicit != 0),
    }
}
