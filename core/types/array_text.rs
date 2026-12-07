use std::fmt::Write;

use crate::dialect::Dialect;
use crate::numeric::Numeric;
use crate::types::{TextOutput, Value};
use crate::vdbe::array_value::{inner_array, ArrayValue, ArrayView, DEFAULT_LOWER_BOUND};
use crate::Result;

/// Parse a text array literal in PG format `{1, hello, NULL}` into a Vec<Value>.
/// Handles integers, floats, strings (quoted and unquoted), and NULL.
pub(crate) fn parse_text_array(text: &str) -> Option<Vec<Value>> {
    parse_text_array_value(text).map(|array| array.elements)
}

/// [parse_text_array] with the lower bound that the text gives.
pub(crate) fn parse_text_array_value(text: &str) -> Option<ArrayValue> {
    parse_text_array_as(text, UnquotedElements::Numbers)
}

/// [parse_text_array] for an array whose elements are texts, such as a
/// `text[]`: an unquoted `1.0` stays the text `1.0`.
pub fn parse_text_array_of_texts(text: &str) -> Option<Vec<Value>> {
    parse_text_array_of_texts_value(text).map(|array| array.elements)
}

/// [parse_text_array_of_texts] with the lower bound that the text gives.
pub(crate) fn parse_text_array_of_texts_value(text: &str) -> Option<ArrayValue> {
    parse_text_array_as(text, UnquotedElements::Texts)
}

/// How an unquoted element other than NULL is read.
#[derive(Clone, Copy, PartialEq, Eq)]
enum UnquotedElements {
    /// As an integer, then a float, then a text.
    Numbers,
    Texts,
}

fn parse_text_array_as(text: &str, unquoted: UnquotedElements) -> Option<ArrayValue> {
    let (bounds, body) = split_bounds(text.trim())?;
    if !(body.starts_with('{') && body.ends_with('}')) {
        return None;
    }
    let elements = parse_pg_text_array(body, unquoted)?;
    let Some((lower_bound, upper_bound)) = bounds else {
        return Some(ArrayValue::new(elements));
    };
    let length = i64::from(upper_bound) - i64::from(lower_bound) + 1;
    if upper_bound < lower_bound || upper_bound == i32::MAX || length != elements.len() as i64 {
        return None;
    }
    Some(ArrayValue {
        dimensions: 1,
        lower_bound,
        elements,
    })
}

/// Splits the bounds of `[0:1]={1,2}` from its braces, where `[2]` stands for `[1:2]`.
fn split_bounds(text: &str) -> Option<(Option<(i32, i32)>, &str)> {
    let Some(rest) = text.strip_prefix('[') else {
        return Some((None, text));
    };
    let (range, body) = rest.split_once(']')?;
    let (lower, upper) = match range.split_once(':') {
        Some((lower, upper)) => (lower.parse().ok()?, upper.parse().ok()?),
        None => (DEFAULT_LOWER_BOUND, range.parse().ok()?),
    };
    let body = body.trim_start().strip_prefix('=')?.trim_start();
    Some((Some((lower, upper)), body))
}

/// Parse a PG-style text array like `{1, hello, NULL, 3.14}` into a Vec<Value>.
/// Unquoted `NULL` (case-insensitive) → Value::Null.
/// Quoted strings use `"..."` with `\"` and `\\` escapes.
/// Unquoted tokens are read as `unquoted` says.
fn parse_pg_text_array(text: &str, unquoted: UnquotedElements) -> Option<Vec<Value>> {
    let inner = text[1..text.len() - 1].trim();
    if inner.is_empty() {
        return Some(Vec::new());
    }
    let bytes = inner.as_bytes();
    let mut pos = 0;
    let mut elements = Vec::new();

    loop {
        // Skip whitespace
        while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
            pos += 1;
        }
        if pos >= bytes.len() {
            break;
        }

        if bytes[pos] == b'"' {
            // Quoted string
            pos += 1;
            let mut s = String::new();
            loop {
                if pos >= bytes.len() {
                    return None;
                }
                match bytes[pos] {
                    b'\\' => {
                        pos += 1;
                        if pos >= bytes.len() {
                            return None;
                        }
                        match bytes[pos] {
                            b'n' => s.push('\n'),
                            b't' => s.push('\t'),
                            b'r' => s.push('\r'),
                            other => s.push(other as char),
                        }
                    }
                    b'"' => {
                        pos += 1;
                        break;
                    }
                    _ => {
                        let remaining = &inner[pos..];
                        let ch = remaining.chars().next().unwrap_or('\u{FFFD}');
                        s.push(ch);
                        pos += ch.len_utf8();
                        continue;
                    }
                }
                pos += 1;
            }
            elements.push(Value::build_text(s));
        } else {
            // Unquoted token: read until comma, whitespace, or end
            let start = pos;
            while pos < bytes.len() && bytes[pos] != b',' && !bytes[pos].is_ascii_whitespace() {
                pos += 1;
            }
            let token = &inner[start..pos];
            if token.eq_ignore_ascii_case("null") {
                elements.push(Value::Null);
            } else if unquoted == UnquotedElements::Texts {
                elements.push(Value::build_text(token.to_string()));
            } else if let Ok(i) = token.parse::<i64>() {
                elements.push(Value::from_i64(i));
            } else if let Ok(f) = token.parse::<f64>() {
                if !f.is_finite() {
                    return None; // reject Infinity and NaN
                }
                elements.push(Value::from_f64(f));
            } else {
                elements.push(Value::build_text(token.to_string()));
            }
        }

        // Skip whitespace
        while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
            pos += 1;
        }
        if pos >= bytes.len() {
            break;
        }
        if bytes[pos] == b',' {
            pos += 1;
            // Reject trailing commas: after consuming ',' there must be another element
            let mut peek = pos;
            while peek < bytes.len() && bytes[peek].is_ascii_whitespace() {
                peek += 1;
            }
            if peek >= bytes.len() {
                return None; // trailing comma
            }
        } else if pos < bytes.len() {
            return None;
        }
    }

    Some(elements)
}

/// Serialize a record-format array blob to PostgreSQL text representation.
/// Uses `{...}` delimiters and PG quoting rules:
/// - NULL elements → uppercase `NULL` (unquoted)
/// - Text elements → double-quoted if they contain special chars, unquoted otherwise
/// - Numeric elements → unquoted
/// - Blob elements → as `dialect` writes them
/// - Other elements → as `element_output` writes them, when there is one
pub(crate) fn serialize_array_from_blob(
    blob: &[u8],
    dialect: &dyn Dialect,
    element_output: Option<TextOutput>,
) -> Result<String> {
    let view = ArrayView::parse(blob)?;
    let mut result = String::new();
    let mut bounds = Vec::new();
    collect_bounds(&view, &mut bounds)?;
    if bounds
        .iter()
        .any(|(lower, _)| *lower != i64::from(DEFAULT_LOWER_BOUND))
    {
        for (lower, upper) in bounds {
            let _ = write!(result, "[{lower}:{upper}]");
        }
        result.push('=');
    }
    write_braces(&mut result, &view, dialect, element_output.as_ref())?;
    Ok(result)
}

/// The lower and upper bound of each dimension of `view`, outermost first. The inner dimensions are
/// read from the first element, as all elements have the same shape.
fn collect_bounds(view: &ArrayView<'_>, bounds: &mut Vec<(i64, i64)>) -> Result<()> {
    let count = view.elements().count() as i64;
    let lower = i64::from(view.lower_bound());
    bounds.push((lower, lower + count - 1));
    if view.dimensions() > 1 {
        if let Some(first) = view.elements().next() {
            collect_bounds(&ArrayView::parse(inner_array(&first?)?)?, bounds)?;
        }
    }
    Ok(())
}

fn write_braces(
    result: &mut String,
    view: &ArrayView<'_>,
    dialect: &dyn Dialect,
    element_output: Option<&TextOutput>,
) -> Result<()> {
    result.push('{');
    let mut first = true;
    for vref in view.elements() {
        let vref = vref?;
        if !first {
            result.push(',');
        }
        first = false;
        match (view.dimensions(), vref) {
            (2.., crate::ValueRef::Null) => result.push_str("NULL"),
            (2.., inner) => write_braces(
                result,
                &ArrayView::parse(inner_array(&inner)?)?,
                dialect,
                element_output,
            )?,
            (_, vref) => write_value_ref_pg(result, &vref, dialect, element_output)?,
        }
    }
    result.push('}');
    Ok(())
}

/// The PostgreSQL text of the array `array`, as `array_out` writes it, with
/// each element written by `element_output` when there is one. None when
/// `array` is not an array.
pub fn array_text(
    array: &Value,
    dialect: &dyn Dialect,
    element_output: Option<TextOutput>,
) -> Option<Result<String>> {
    match array {
        Value::Blob(blob) if blob.is_empty() => Some(Ok("{}".to_string())),
        Value::Blob(blob) => Some(serialize_array_from_blob(blob, dialect, element_output)),
        _ => None,
    }
}

/// Formats texts as an array literal in the same format, such as
/// `{a,"b c"}`.
pub fn text_array_literal<'a>(elements: impl IntoIterator<Item = &'a str>) -> String {
    let mut result = String::from("{");
    for (i, element) in elements.into_iter().enumerate() {
        if i > 0 {
            result.push(',');
        }
        write_pg_text_element(&mut result, element);
    }
    result.push('}');
    result
}

fn write_value_ref_pg(
    result: &mut String,
    val: &crate::ValueRef<'_>,
    dialect: &dyn Dialect,
    element_output: Option<&TextOutput>,
) -> Result<()> {
    if let (Some(output), false) = (element_output, matches!(val, crate::ValueRef::Null)) {
        let text = output.write(&Value::try_from(*val)?)?;
        write_pg_text_element(result, &text);
        return Ok(());
    }
    match val {
        crate::ValueRef::Null => result.push_str("NULL"),
        crate::ValueRef::Numeric(Numeric::Integer(n)) => {
            let _ = write!(result, "{n}");
        }
        crate::ValueRef::Numeric(Numeric::Float(f)) => {
            let fval: f64 = (*f).into();
            // Normalize -0.0 to 0.0 for display
            let fval = if fval == 0.0 { 0.0 } else { fval };
            if fval.fract() == 0.0 && fval.is_finite() {
                let _ = write!(result, "{fval:.1}");
            } else {
                let _ = write!(result, "{fval}");
            }
        }
        crate::ValueRef::Text(t) => {
            write_pg_text_element(result, t.as_str());
        }
        crate::ValueRef::Blob(b) => dialect.write_array_blob_element(result, b),
    }
    Ok(())
}

/// Write a text element in PG array format.
/// Simple values are unquoted; values with special chars are double-quoted.
fn write_pg_text_element(result: &mut String, s: &str) {
    let needs_quoting = s.is_empty()
        || s.eq_ignore_ascii_case("null")
        || s.contains(|c: char| {
            c == ','
                || c == '{'
                || c == '}'
                || c == '"'
                || c == '\\'
                || c.is_whitespace()
                || c.is_control()
        });
    if needs_quoting {
        result.push('"');
        for ch in s.chars() {
            match ch {
                '"' => result.push_str("\\\""),
                '\\' => result.push_str("\\\\"),
                '\n' => result.push_str("\\n"),
                '\r' => result.push_str("\\r"),
                '\t' => result.push_str("\\t"),
                c if c.is_control() => {
                    let _ = write!(result, "\\u{:04x}", c as u32);
                }
                c => result.push(c),
            }
        }
        result.push('"');
    } else {
        result.push_str(s);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vdbe::array_value::encode_array;

    #[test]
    fn test_parse_text_array_multibyte_utf8() {
        let input = r#"{"café","naïve","über"}"#;
        let result = parse_text_array(input).unwrap();
        assert_eq!(result.len(), 3);
        assert_eq!(result[0], Value::build_text("café"));
        assert_eq!(result[1], Value::build_text("naïve"));
        assert_eq!(result[2], Value::build_text("über"));
    }

    #[test]
    fn test_parse_text_array_emoji() {
        let input = r#"{"hello 🌍","test 🚀"}"#;
        let result = parse_text_array(input).unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result[0], Value::build_text("hello 🌍"));
        assert_eq!(result[1], Value::build_text("test 🚀"));
    }

    #[test]
    fn test_parse_text_array_cjk() {
        let input = r#"{"你好","世界"}"#;
        let result = parse_text_array(input).unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result[0], Value::build_text("你好"));
        assert_eq!(result[1], Value::build_text("世界"));
    }

    #[test]
    fn test_parse_text_array_rejects_json_format() {
        // JSON [1,2,3] format is no longer accepted — only PG {1,2,3}
        assert!(parse_text_array("[1,2,3]").is_none());
        assert!(parse_text_array(r#"["hello"]"#).is_none());
    }

    #[test]
    fn test_parse_text_array_rejects_trailing_comma() {
        assert!(parse_text_array("{1,2,}").is_none());
        assert!(parse_text_array("{1, 2, }").is_none());
    }

    #[test]
    fn test_parse_text_array_rejects_infinity() {
        assert!(parse_text_array("{1e309}").is_none());
        assert!(parse_text_array("{-1e309}").is_none());
    }

    fn bounded_blob(lower_bound: i32, elements: &[Value]) -> Vec<u8> {
        match encode_array(lower_bound, elements).unwrap() {
            Value::Blob(blob) => blob.to_vec(),
            other => panic!("expected a blob, got {other:?}"),
        }
    }

    #[test]
    fn serialize_prints_the_bounds_of_an_array_that_does_not_start_at_one() {
        let elements = [Value::from_i64(1), Value::from_i64(2)];
        let dialect = crate::dialect::cannot_parse::DialectThatCannotParse;
        for (lower_bound, expected) in [(1, "{1,2}"), (0, "[0:1]={1,2}"), (-3, "[-3:-2]={1,2}")] {
            let blob = bounded_blob(lower_bound, &elements);
            assert_eq!(
                serialize_array_from_blob(&blob, &dialect, None).unwrap(),
                expected
            );
        }
    }

    #[test]
    fn parse_reads_the_bounds_of_an_array_text() {
        for (text, lower_bound, count) in [
            ("{1,2}", 1, 2),
            ("[1:2]={1,2}", 1, 2),
            ("[2]={1,2}", 1, 2),
            ("[0:1]={1,2}", 0, 2),
            (" [-2:0] = {1,2,3} ", -2, 3),
            ("[2147483646:2147483646]={1}", 2147483646, 1),
        ] {
            let array = parse_text_array_value(text).unwrap();
            assert_eq!(
                (array.lower_bound, array.elements.len()),
                (lower_bound, count)
            );
        }
    }

    #[test]
    fn parse_refuses_bounds_that_do_not_fit_the_elements() {
        for text in [
            "[0:3]={1,2}",
            "[0:1]={1,2,3}",
            "[1:0]={}",
            "[0:-1]={}",
            "[2147483647:2147483647]={1}",
            "[2147483647:2147483648]={1,2}",
            "[x:1]={1,2}",
            "[ 0:1]={1,2}",
            "[0 :1]={1,2}",
            "[0: 1]={1,2}",
            "[0:1 ]={1,2}",
            "[0:1]",
            "[0:1]{1,2}",
            "[2]={1}",
            "[0]={}",
            "[]={}",
            "[1:2][0:1]={{1,2},{3,4}}",
        ] {
            assert!(parse_text_array_value(text).is_none(), "{text}");
        }
    }

    #[test]
    fn test_serialize_array_from_blob() {
        let arr = encode_array(
            DEFAULT_LOWER_BOUND,
            &[
                Value::from_i64(1),
                Value::build_text("hello"),
                Value::Null,
                Value::Blob(crate::alloc::vec![b'a', b'b']),
            ],
        )
        .unwrap();
        let Value::Blob(blob) = &arr else {
            panic!("Expected Blob");
        };
        let text = serialize_array_from_blob(
            blob,
            &crate::dialect::cannot_parse::DialectThatCannotParse,
            None,
        )
        .unwrap();
        assert_eq!(text, r#"{1,hello,NULL,"X'6162'"}"#);
    }

    #[test]
    fn serialize_writes_elements_with_the_output_of_their_type() {
        fn yes_no(value: &Value) -> Result<String> {
            Ok(if value.exec_if(false, false) {
                "yes"
            } else {
                "no"
            }
            .to_string())
        }
        let arr = encode_array(
            DEFAULT_LOWER_BOUND,
            &[Value::from_i64(1), Value::Null, Value::from_i64(0)],
        )
        .unwrap();
        let Value::Blob(blob) = &arr else {
            panic!("Expected Blob");
        };
        let dialect = crate::dialect::cannot_parse::DialectThatCannotParse;
        let text = serialize_array_from_blob(
            blob,
            &dialect,
            Some(crate::types::TextOutput::from_fn(yes_no)),
        )
        .unwrap();
        assert_eq!(text, "{yes,NULL,no}");
    }
}
